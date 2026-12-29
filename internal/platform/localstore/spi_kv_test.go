package localstore

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestLocalStateSPIKVStoreCompliance(t *testing.T) {
	runKVStoreComplianceSuite(t, func(t *testing.T) spi.KVStore {
		t.Helper()
		db, err := OpenLocalState(context.Background(), LocalStateConfig{
			Path: filepath.Join(t.TempDir(), "local-state.db"),
		})
		if err != nil {
			t.Fatalf("OpenLocalState 失败: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db.AsSPIKVStore()
	})
}

// runKVStoreComplianceSuite 校验 spi.KVStore 实现的桶隔离、CAS 修订号、删除与 Watch 语义。
func runKVStoreComplianceSuite(t *testing.T, newKV func(t *testing.T) spi.KVStore) {
	t.Helper()

	t.Run("CRUDAndRevisionCAS", func(t *testing.T) {
		ctx := context.Background()
		kv := newKV(t)

		if _, err := kv.Get(ctx, "seen", "missing"); err == nil {
			t.Fatal("读取不存在的 key 必须报错")
		}

		rev1, err := kv.Create(ctx, "seen", "client-a/item-1", []byte("1"))
		if err != nil || rev1 == 0 {
			t.Fatalf("Create 失败: rev=%d err=%v", rev1, err)
		}
		if _, err := kv.Create(ctx, "seen", "client-a/item-1", []byte("dup")); err == nil {
			t.Fatal("重复 Create 已存在 key 必须报错")
		}

		if _, err := kv.Get(ctx, "prefs", "client-a/item-1"); err == nil {
			t.Fatal("不同桶的同名 key 不得互相可见")
		}

		entry, err := kv.Get(ctx, "seen", "client-a/item-1")
		if err != nil {
			t.Fatalf("Get 失败: %v", err)
		}
		if !bytes.Equal(entry.Value, []byte("1")) || entry.Revision != rev1 {
			t.Fatalf("Get 返回不匹配: got=(%q, rev=%d), want=(\"1\", rev=%d)", entry.Value, entry.Revision, rev1)
		}

		rev2, err := kv.Update(ctx, "seen", "client-a/item-1", []byte("2"), rev1)
		if err != nil || rev2 <= rev1 {
			t.Fatalf("合法 Update 失败: rev2=%d err=%v", rev2, err)
		}
		if _, err := kv.Update(ctx, "seen", "client-a/item-1", []byte("stale"), rev1); err == nil {
			t.Fatal("携带过期 expectedRev 的 Update 必须失败")
		}

		rev3, err := kv.Put(ctx, "seen", "client-a/item-1", []byte("3"))
		if err != nil || rev3 <= rev2 {
			t.Fatalf("Put 失败: rev3=%d err=%v", rev3, err)
		}

		if err := kv.Delete(ctx, "seen", "client-a/item-1", rev2); err == nil {
			t.Fatal("携带过期 expectedRev 的 Delete 必须失败")
		}
		if err := kv.Delete(ctx, "seen", "client-a/item-1", rev3); err != nil {
			t.Fatalf("合法 Delete 失败: %v", err)
		}
		if _, err := kv.Get(ctx, "seen", "client-a/item-1"); err == nil {
			t.Fatal("Delete 后 Get 必须返回不存在错误")
		}
	})

	t.Run("WatchNotifications", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		kv := newKV(t)

		ch, err := kv.Watch(ctx, "grants", "repo.*")
		if err != nil {
			t.Fatalf("Watch 失败: %v", err)
		}

		rev, err := kv.Put(ctx, "grants", "repo.main", []byte("epoch=1"))
		if err != nil {
			t.Fatalf("Put 失败: %v", err)
		}

		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("Watch 通道提前关闭")
			}
			if ev.Deleted || ev.Entry.Key != "repo.main" || ev.Entry.Revision != rev || !bytes.Equal(ev.Entry.Value, []byte("epoch=1")) {
				t.Fatalf("Watch 收到不匹配事件: %+v", ev)
			}
		case <-ctx.Done():
			t.Fatal("等待 KV Watch 通知超时")
		}
	})
}
