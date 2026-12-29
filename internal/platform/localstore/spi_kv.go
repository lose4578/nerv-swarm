package localstore

import (
	"bytes"
	"context"
	"errors"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// 编译期断言：确保 SPIKVAdapter 严格零偏差实现 pkg/spi.KVStore 接口。
var _ spi.KVStore = (*SPIKVAdapter)(nil)

// SPIKVAdapter 将 LocalStateDB 的通用 KV 原语无损适配为 pkg/spi.KVStore。
type SPIKVAdapter struct {
	db *LocalStateDB
}

// AsSPIKVStore 返回严格实现 spi.KVStore 接口的薄适配器。
func (s *LocalStateDB) AsSPIKVStore() spi.KVStore {
	return &SPIKVAdapter{db: s}
}

func (a *SPIKVAdapter) Get(ctx context.Context, bucket, key string) (spi.KVEntry, error) {
	if bucket == "" || key == "" {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	e, err := a.db.KV(bucket).Get(ctx, key)
	if err != nil {
		return spi.KVEntry{}, mapKVError(err)
	}
	return spi.KVEntry{
		Bucket:    bucket,
		Key:       e.Key,
		Value:     e.Value,
		Revision:  e.Revision,
		UpdatedAt: e.UpdatedAt,
	}, nil
}

func (a *SPIKVAdapter) Create(ctx context.Context, bucket, key string, value []byte) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	rev, err := a.db.KV(bucket).Create(ctx, key, value)
	if err != nil {
		return 0, mapKVError(err)
	}
	return rev, nil
}

func (a *SPIKVAdapter) Update(ctx context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	rev, err := a.db.KV(bucket).Update(ctx, key, value, expectedRev)
	if err != nil {
		return 0, mapKVError(err)
	}
	return rev, nil
}

func (a *SPIKVAdapter) Put(ctx context.Context, bucket, key string, value []byte) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	rev, err := a.db.KV(bucket).Put(ctx, key, value)
	if err != nil {
		return 0, mapKVError(err)
	}
	return rev, nil
}

func (a *SPIKVAdapter) Delete(ctx context.Context, bucket, key string, expectedRev uint64) error {
	if bucket == "" || key == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	if err := a.db.KV(bucket).Delete(ctx, key, expectedRev); err != nil {
		return mapKVError(err)
	}
	return nil
}

// Watch 严格对齐 JetStream 精确键 / NATS 通配语义（绝不将尾斜杠自动扩展为前缀），拒绝非法通配模式并在退出时零泄漏清理（P1-11）。
func (a *SPIKVAdapter) Watch(ctx context.Context, bucket, keyPattern string) (<-chan spi.KVWatchEvent, error) {
	if bucket == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 不能为空")
	}
	if err := ValidateSPIWatchPattern(keyPattern); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "%s", err.Error())
	}
	subCtx, subCancel := context.WithCancel(ctx)
	rawCh := a.db.KV(bucket).watchSPI(subCtx, keyPattern)
	closeCh := a.db.closeCh
	out := make(chan spi.KVWatchEvent, 64)
	go func() {
		defer subCancel()
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case <-closeCh:
				return
			case ev, ok := <-rawCh:
				if !ok {
					return
				}
				if ev.Op == "OVERFLOW" {
					return
				}
				we := spi.KVWatchEvent{
					Entry: spi.KVEntry{
						Bucket:   bucket,
						Key:      ev.Key,
						Value:    bytes.Clone(ev.Value),
						Revision: ev.Revision,
					},
					Deleted: ev.Op == "DELETE",
				}
				select {
				case out <- we:
				case <-ctx.Done():
					return
				case <-closeCh:
					return
				}
			}
		}
	}()
	return out, nil
}

func mapKVError(err error) error {
	switch {
	case errors.Is(err, ErrNotFound):
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "%s", err.Error())
	case errors.Is(err, ErrKeyExists), errors.Is(err, ErrRevisionConflict):
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "%s", err.Error())
	case errors.Is(err, ErrAdmissionClosed):
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "%s", err.Error())
	case errors.Is(err, ErrLocalStateLost):
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_STATE_LOST, "%s", err.Error())
	default:
		return err
	}
}
