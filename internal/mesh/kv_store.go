package mesh

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

var _ spi.KVStore = (*NATSKVStore)(nil)

// NATSKVStore 基于 NATS JetStream KeyValue 实现带版本号 CAS 语义的 spi.KVStore。
// 支撑每客户端 seen、grant_epoch、节点登记与 Wave 2 UserPreferenceDoc，使 M6 严格零本地存储。
type NATSKVStore struct {
	js      jetstream.JetStream
	mu      sync.RWMutex
	buckets map[string]jetstream.KeyValue
}

// NewNATSKVStore 创建 JetStream KVStore 后端。
func NewNATSKVStore(js jetstream.JetStream) *NATSKVStore {
	return &NATSKVStore{
		js:      js,
		buckets: make(map[string]jetstream.KeyValue),
	}
}

func (s *NATSKVStore) ensureBucket(ctx context.Context, bucket string) (jetstream.KeyValue, error) {
	if bucket == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV bucket 不能为空")
	}
	s.mu.RLock()
	kv, ok := s.buckets[bucket]
	s.mu.RUnlock()
	if ok {
		return kv, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if kv, ok = s.buckets[bucket]; ok {
		return kv, nil
	}
	kv, err := s.js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  bucket,
		Storage: jetstream.FileStorage,
		History: 1,
	})
	if err != nil {
		return nil, mapKVErr(err)
	}
	s.buckets[bucket] = kv
	return kv, nil
}

func (s *NATSKVStore) Get(ctx context.Context, bucket, key string) (spi.KVEntry, error) {
	if key == "" {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV key 不能为空")
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return spi.KVEntry{}, err
	}
	entry, err := kv.Get(ctx, key)
	if err != nil {
		return spi.KVEntry{}, mapKVErr(err)
	}
	return spi.KVEntry{
		Bucket:    bucket,
		Key:       entry.Key(),
		Value:     bytes.Clone(entry.Value()),
		Revision:  entry.Revision(),
		UpdatedAt: entry.Created(),
	}, nil
}

func (s *NATSKVStore) Create(ctx context.Context, bucket, key string, value []byte) (uint64, error) {
	if key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV key 不能为空")
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return 0, err
	}
	rev, err := kv.Create(ctx, key, value)
	if err != nil {
		return 0, mapKVErr(err)
	}
	return rev, nil
}

func (s *NATSKVStore) Update(ctx context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	if key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV key 不能为空")
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return 0, err
	}
	rev, err := kv.Update(ctx, key, value, expectedRev)
	if err != nil {
		return 0, mapKVErr(err)
	}
	return rev, nil
}

func (s *NATSKVStore) Put(ctx context.Context, bucket, key string, value []byte) (uint64, error) {
	if key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV key 不能为空")
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return 0, err
	}
	rev, err := kv.Put(ctx, key, value)
	if err != nil {
		return 0, mapKVErr(err)
	}
	return rev, nil
}

func (s *NATSKVStore) Delete(ctx context.Context, bucket, key string, expectedRev uint64) error {
	if key == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "KV key 不能为空")
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return err
	}
	if expectedRev > 0 {
		if err := kv.Delete(ctx, key, jetstream.LastRevision(expectedRev)); err != nil {
			return mapKVErr(err)
		}
		return nil
	}
	if err := kv.Delete(ctx, key); err != nil {
		return mapKVErr(err)
	}
	return nil
}

func (s *NATSKVStore) Watch(ctx context.Context, bucket, keyPattern string) (<-chan spi.KVWatchEvent, error) {
	if keyPattern == "" {
		keyPattern = ">"
	}
	kv, err := s.ensureBucket(ctx, bucket)
	if err != nil {
		return nil, err
	}
	watcher, err := kv.Watch(ctx, keyPattern)
	if err != nil {
		return nil, mapKVErr(err)
	}

	ch := make(chan spi.KVWatchEvent, 32)
	go func() {
		defer close(ch)
		defer func() { _ = watcher.Stop() }()
		for {
			select {
			case <-ctx.Done():
				return
			case entry, ok := <-watcher.Updates():
				if !ok {
					return
				}
				if entry == nil {
					// JetStream Watch 发送 nil 标志初始快照结束
					continue
				}
				ev := spi.KVWatchEvent{
					Entry: spi.KVEntry{
						Bucket:    bucket,
						Key:       entry.Key(),
						Value:     bytes.Clone(entry.Value()),
						Revision:  entry.Revision(),
						UpdatedAt: entry.Created(),
					},
					Deleted: entry.Operation() == jetstream.KeyValueDelete || entry.Operation() == jetstream.KeyValuePurge,
				}
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch, nil
}

func mapKVErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrBucketNotFound) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "%v", err)
	}
	if errors.Is(err, jetstream.ErrKeyExists) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "%v", err)
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode == 10071 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "%s", apiErr.Error())
	}
	return err
}
