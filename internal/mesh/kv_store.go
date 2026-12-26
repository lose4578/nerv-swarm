package mesh

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

var _ spi.KVStore = (*NATSKVStore)(nil)

// NATSKVStore 基于 NATS JetStream KeyValue 实现带版本号 CAS 语义的 spi.KVStore。
// 支撑每客户端 seen、grant_epoch、节点登记与 Wave 2 UserPreferenceDoc，使 M6 严格零本地存储。
type NATSKVStore struct {
	js          jetstream.JetStream
	mu          sync.RWMutex
	buckets     map[string]jetstream.KeyValue
	bucketLocks map[string]*sync.Mutex
}

// NewNATSKVStore 创建 JetStream KVStore 后端。
func NewNATSKVStore(js jetstream.JetStream) *NATSKVStore {
	return &NATSKVStore{
		js:          js,
		buckets:     make(map[string]jetstream.KeyValue),
		bucketLocks: make(map[string]*sync.Mutex),
	}
}

// bucketLock 返回单个桶专属互斥锁，避免不同桶并发初始化经高 RTT 广域网互相阻塞（#307）。
func (s *NATSKVStore) bucketLock(bucket string) *sync.Mutex {
	s.mu.RLock()
	lk, ok := s.bucketLocks[bucket]
	s.mu.RUnlock()
	if ok {
		return lk
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if lk, ok = s.bucketLocks[bucket]; ok {
		return lk
	}
	lk = &sync.Mutex{}
	s.bucketLocks[bucket] = lk
	return lk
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

	lk := s.bucketLock(bucket)
	lk.Lock()
	defer lk.Unlock()

	s.mu.RLock()
	kv, ok = s.buckets[bucket]
	s.mu.RUnlock()
	if ok {
		return kv, nil
	}

	kvCfg := jetstream.KeyValueConfig{
		Bucket:  bucket,
		Storage: jetstream.FileStorage,
		History: 1,
	}
	kv, err := retryIdempotentControlSetup(ctx, func(attemptCtx context.Context) (jetstream.KeyValue, error) {
		return s.js.CreateOrUpdateKeyValue(attemptCtx, kvCfg)
	})
	if err != nil {
		return nil, mapKVErr(err)
	}
	s.mu.Lock()
	s.buckets[bucket] = kv
	s.mu.Unlock()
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
	// Get 为 100% 幂等只读操作：仅在瞬态传输超时/无响应时短退避重试，ErrKeyNotFound 1 次即返回。
	entry, err := retryIdempotentControlSetup(ctx, func(attemptCtx context.Context) (jetstream.KeyValueEntry, error) {
		return kv.Get(attemptCtx, key)
	})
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
	// 注意：kv.Watch 会将传入 ctx 绑定至推送订阅生命周期，严禁传入返回即 cancel 的短 attemptCtx；
	// 仅在建链阶段遇瞬态传输错误且父 ctx 未取消时用父 ctx 重试。
	var watcher jetstream.KeyWatcher
	for attempt := 0; attempt < 4; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		watcher, err = kv.Watch(ctx, keyPattern)
		if err == nil {
			break
		}
		if ctx.Err() != nil || !isTransientControlSetupErr(err) || attempt == 3 {
			return nil, mapKVErr(err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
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
