package localstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLocalStatePragmasAndIntegrity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path:   dbPath,
		Anchor: anchor,
	})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}

	pragmas, err := db.VerifyPragmas(ctx)
	if err != nil {
		t.Fatalf("VerifyPragmas failed: %v", err)
	}
	if pragmas.JournalMode != "wal" {
		t.Fatalf("expected journal_mode=wal, got %q", pragmas.JournalMode)
	}
	// SQLite PRAGMA synchronous: 2 == FULL
	if pragmas.Synchronous != 2 {
		t.Fatalf("expected synchronous=2(FULL), got %d", pragmas.Synchronous)
	}
	if pragmas.BusyTimeout != 5000 {
		t.Fatalf("expected busy_timeout=5000, got %d", pragmas.BusyTimeout)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 场景 ①（T2）：外锚存在但删除 local-state.db，绝不可静默建空库。
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	_, err = OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("expected ErrLocalStateLost + ErrRecoveryRequired on missing DB, got: %v", err)
	}
	if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected missing DB not to be silently recreated, statErr=%v", statErr)
	}

	// 场景 ②（T2）：向 local-state.db 头部写入随机破坏字节，必须报错 LOCAL_STATE_LOST。
	if err := os.WriteFile(dbPath, bytes.Repeat([]byte{0xDE, 0xAD, 0xBE, 0xEF}, 1024), 0o600); err != nil {
		t.Fatalf("corrupt write failed: %v", err)
	}
	_, err = OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if !errors.Is(err, ErrLocalStateLost) {
		t.Fatalf("expected ErrLocalStateLost on corrupted header, got: %v", err)
	}
}

func TestLocalStateOldBackupRollbackGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	backupPath := filepath.Join(dir, "backup-epoch1.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "initial stop"); err != nil {
		t.Fatalf("TriggerStop 1 failed: %v", err)
	}
	manifest, err := db.Backup(ctx, backupPath)
	if err != nil {
		t.Fatalf("Backup failed: %v", err)
	}
	if manifest.StopEpoch != 1 {
		t.Fatalf("expected backup stop_epoch=1, got %d", manifest.StopEpoch)
	}

	// 继续推进到 stop_epoch = 3 并更新外锚。
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop 2"); err != nil {
		t.Fatalf("TriggerStop 2 failed: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop 3"); err != nil {
		t.Fatalf("TriggerStop 3 failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 场景 ④（T2）：用完全合法的 stop_epoch=1 旧备份覆盖当前 local-state.db。
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	rawBackup, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("read backup failed: %v", err)
	}
	if err := os.WriteFile(dbPath, rawBackup, 0o600); err != nil {
		t.Fatalf("overwrite db with old backup failed: %v", err)
	}

	// 默认重启必须直接捕获旧备份回滚并拒绝开放准入。
	_, err = OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("expected rollback detection error, got: %v", err)
	}

	// 以 RestoreMode 打开：准入必须关闭，阻断普通写入，允许高优 STOP，对账后才重开准入。
	restored, err := OpenLocalState(ctx, LocalStateConfig{
		Path:        dbPath,
		Anchor:      anchor,
		RestoreMode: true,
	})
	if err != nil {
		t.Fatalf("OpenLocalState RestoreMode failed: %v", err)
	}
	defer restored.Close()

	if !restored.AdmissionClosed() {
		t.Fatalf("expected AdmissionClosed() == true in RestoreMode")
	}
	if _, err := restored.KV("test").Create(ctx, "k1", []byte("v1")); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("expected ErrAdmissionClosed on KV Create, got: %v", err)
	}
	if _, err := restored.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op1", []byte("d1"), []byte("p1")); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("expected ErrAdmissionClosed on EnqueueOutbox, got: %v", err)
	}
	// 准入关闭期间，急停写锁依然必须可用。
	if _, err := restored.TriggerStop(ctx, "swarm:s2", "emergency during restore"); err != nil {
		t.Fatalf("TriggerStop should succeed even when admission closed: %v", err)
	}

	// 核对外部逐作用域控制态、stop_epoch / auth_epoch 与未决操作后开放准入并推进 state_generation。
	newGen, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    2,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "swarm:s1", StopEpoch: 3, DesiredState: "stopped", Reason: "reconciled stop"},
		},
	})
	if err != nil {
		t.Fatalf("ReconcileAndOpenAdmission failed: %v", err)
	}
	if newGen <= manifest.StateGeneration {
		t.Fatalf("expected new state_generation > %d, got %d", manifest.StateGeneration, newGen)
	}
	if restored.AdmissionClosed() {
		t.Fatalf("expected admission open after reconcile")
	}
	if _, err := restored.KV("test").Create(ctx, "k1", []byte("v1")); err != nil {
		t.Fatalf("KV Create after reopen failed: %v", err)
	}
}

func TestLocalStateKVStoreCASAndWatch(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	defer db.Close()

	kv := db.KV("prefs")
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := kv.Watch(watchCtx, "owner/")

	rev, err := kv.Create(ctx, "owner/alice", []byte(`{"theme":"dark"}`))
	if err != nil || rev == 0 {
		t.Fatalf("Create failed: rev=%d err=%v", rev, err)
	}
	if _, err := kv.Create(ctx, "owner/alice", []byte("dup")); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("expected ErrKeyExists, got: %v", err)
	}
	if _, err := kv.Update(ctx, "owner/alice", []byte("bad"), 99); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict, got: %v", err)
	}
	rev2, err := kv.Update(ctx, "owner/alice", []byte(`{"theme":"light"}`), rev)
	if err != nil || rev2 <= rev {
		t.Fatalf("Update failed: rev2=%d err=%v", rev2, err)
	}
	entry, err := kv.Get(ctx, "owner/alice")
	if err != nil || entry.Revision != rev2 || string(entry.Value) != `{"theme":"light"}` {
		t.Fatalf("unexpected Get result: %+v err=%v", entry, err)
	}
	if err := kv.Delete(ctx, "owner/alice", rev); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict on stale Delete, got: %v", err)
	}
	// 验证 List 前缀中包含 '_' 通配符时不会误匹配。
	if _, err := kv.Put(ctx, "owner_1/a", []byte("1")); err != nil {
		t.Fatalf("Put owner_1/a failed: %v", err)
	}
	if _, err := kv.Put(ctx, "ownerX1/b", []byte("2")); err != nil {
		t.Fatalf("Put ownerX1/b failed: %v", err)
	}
	listed, err := kv.List(ctx, "owner_1/")
	if err != nil || len(listed) != 1 || listed[0].Key != "owner_1/a" {
		t.Fatalf("expected exact prefix match for owner_1/, got %+v err=%v", listed, err)
	}

	if err := kv.Delete(ctx, "owner/alice", rev2); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// 验证 Watch 收到全部 3 条已提交事件（PUT rev1, PUT rev2, DELETE rev2）。
	for i, wantOp := range []string{"PUT", "PUT", "DELETE"} {
		select {
		case ev := <-events:
			if ev.Op != wantOp || ev.Key != "owner/alice" {
				t.Fatalf("event[%d] mismatch: got %+v wantOp=%s", i, ev, wantOp)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for watch event %d", i)
		}
	}
}

func TestLocalStateStopAndDispatchLocks(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	defer db.Close()

	rec := DispatchRecord{
		CardID:            "card-1",
		CardRev:           1,
		OpKey:             "iss:sub:scope:op1",
		ScopeKey:          "swarm:alpha",
		ExpectedStopEpoch: 0,
		RequestKeyJSON:    []byte(`{"native_request_id":"42"}`),
	}
	if err := db.BeginDispatch(ctx, rec); err != nil {
		t.Fatalf("BeginDispatch failed: %v", err)
	}
	if err := db.BeginDispatch(ctx, rec); !errors.Is(err, ErrKeyExists) {
		t.Fatalf("expected ErrKeyExists on duplicate BeginDispatch, got: %v", err)
	}
	pending, err := db.ListPendingDispatches(ctx)
	if err != nil || len(pending) != 1 || pending[0].CardID != "card-1" {
		t.Fatalf("unexpected pending dispatches: %+v err=%v", pending, err)
	}
	if err := db.CompleteDispatch(ctx, "card-1", 1, DispatchApplied); err != nil {
		t.Fatalf("CompleteDispatch failed: %v", err)
	}

	// 触发 STOP 锁后，必须阻止新派发。
	st, err := db.TriggerStop(ctx, "swarm:alpha", "operator emergency stop")
	if err != nil || st.StopEpoch != 1 || st.DesiredState != "stopped" {
		t.Fatalf("unexpected stop state: %+v err=%v", st, err)
	}
	rec2 := rec
	rec2.CardID = "card-2"
	if err := db.BeginDispatch(ctx, rec2); !errors.Is(err, ErrStopped) {
		t.Fatalf("expected ErrStopped while stopped, got: %v", err)
	}

	// 按 CAS 解除 STOP 后，stop_epoch 保持单调不回退，旧 stop_epoch 派发被拒，新 stop_epoch 允许。
	if err := db.ClearStop(ctx, "swarm:alpha", 99); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict on stale ClearStop, got: %v", err)
	}
	if err := db.ClearStop(ctx, "swarm:alpha", 1); err != nil {
		t.Fatalf("ClearStop failed: %v", err)
	}
	if err := db.BeginDispatch(ctx, rec2); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict for stale ExpectedStopEpoch=0, got: %v", err)
	}
	rec2.ExpectedStopEpoch = 1
	if err := db.BeginDispatch(ctx, rec2); err != nil {
		t.Fatalf("BeginDispatch with matching stop_epoch=1 failed: %v", err)
	}
}

func TestLocalStateFIFOOutboxSemantics(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	defer db.Close()

	e1, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "op-1", []byte("digest-1"), []byte("body-1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox e1 failed: %v", err)
	}
	// 同键同摘要幂等返回原条目；同键异摘要必须返 ErrIdempotencyConflict。
	e1Dup, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "op-1", []byte("digest-1"), []byte("body-1"))
	if err != nil || e1Dup.Seq != e1.Seq {
		t.Fatalf("idempotent EnqueueOutbox mismatch: %+v vs %+v err=%v", e1Dup, e1, err)
	}
	if _, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "op-1", []byte("digest-DIFF"), []byte("body-1")); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got: %v", err)
	}

	e2, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "op-2", []byte("digest-2"), []byte("body-2"))
	if err != nil {
		t.Fatalf("EnqueueOutbox e2 failed: %v", err)
	}
	e3, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "op-3", []byte("digest-3"), []byte("body-3"))
	if err != nil {
		t.Fatalf("EnqueueOutbox e3 failed: %v", err)
	}
	// 另一作用域队列独立互不干扰。
	other, err := db.EnqueueOutbox(ctx, "agent-a", "room://h/r1/1", "op-r1", []byte("digest-r1"), []byte("body-r1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox other failed: %v", err)
	}

	// e1 标记 REJECTED（终态）后，绝不阻塞同队列后续独立项 e2。
	if err := db.MarkOutboxRejected(ctx, e1.Seq, "policy_denied"); err != nil {
		t.Fatalf("MarkOutboxRejected failed: %v", err)
	}
	head, err := db.PeekOutboxHead(ctx, "agent-a", "board://h/s1/1")
	if err != nil || head.Seq != e2.Seq {
		t.Fatalf("expected head=e2(%d) after e1 rejected, got %+v err=%v", e2.Seq, head, err)
	}

	// e2 标记 UNKNOWN 后，本队列必须暂停（阻止 e3 越过），但不影响另一作用域队列。
	if err := db.MarkOutboxUnknown(ctx, e2.Seq, "puback lost"); err != nil {
		t.Fatalf("MarkOutboxUnknown failed: %v", err)
	}
	if blocked, err := db.PeekOutboxHead(ctx, "agent-a", "board://h/s1/1"); !errors.Is(err, ErrOutboxBlocked) || blocked.Seq != e2.Seq {
		t.Fatalf("expected ErrOutboxBlocked at e2, got %+v err=%v", blocked, err)
	}
	otherHead, err := db.PeekOutboxHead(ctx, "agent-a", "room://h/r1/1")
	if err != nil || otherHead.Seq != other.Seq {
		t.Fatalf("other queue should remain unblocked, got %+v err=%v", otherHead, err)
	}

	// 对账确认 e2 ACCEPTED 后，队列继续放出 e3。
	if err := db.MarkOutboxAccepted(ctx, e2.Seq, "board://h/s1/1/10"); err != nil {
		t.Fatalf("MarkOutboxAccepted failed: %v", err)
	}
	head, err = db.PeekOutboxHead(ctx, "agent-a", "board://h/s1/1")
	if err != nil || head.Seq != e3.Seq {
		t.Fatalf("expected head=e3(%d), got %+v err=%v", e3.Seq, head, err)
	}
}

func TestLocalStateMonotonicScopedTxAndConcurrency(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(t.TempDir(), "local-state.db"),
		Migrations: []Migration{
			{
				Scope:   "runtime",
				Version: 1,
				SQL:     `CREATE TABLE IF NOT EXISTS runtime_delivery (id TEXT PRIMARY KEY, state TEXT NOT NULL);`,
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	defer db.Close()

	// 验证单调运行态防回退。
	if err := db.AdvanceMonotonic(ctx, "runtime", "wait_gen:a1", 5, []byte("armed")); err != nil {
		t.Fatalf("AdvanceMonotonic 5 failed: %v", err)
	}
	if err := db.AdvanceMonotonic(ctx, "runtime", "wait_gen:a1", 5, []byte("dup")); !errors.Is(err, ErrMonotonicRegression) {
		t.Fatalf("expected ErrMonotonicRegression for 5<=5, got: %v", err)
	}
	if err := db.AdvanceMonotonic(ctx, "runtime", "wait_gen:a1", 3, []byte("old")); !errors.Is(err, ErrMonotonicRegression) {
		t.Fatalf("expected ErrMonotonicRegression for 3<=5, got: %v", err)
	}
	val, payload, err := db.GetMonotonic(ctx, "runtime", "wait_gen:a1")
	if err != nil || val != 5 || string(payload) != "armed" {
		t.Fatalf("unexpected GetMonotonic: val=%d payload=%q err=%v", val, payload, err)
	}

	// 验证 ScopedTx 禁止越界修改 _localstore_ 保留表。
	sc, err := db.Scope("runtime")
	if err != nil {
		t.Fatalf("Scope failed: %v", err)
	}
	if err := sc.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "DELETE FROM _localstore_meta")
		return err
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("expected ErrScopeViolation accessing _localstore_meta, got: %v", err)
	}
	if err := sc.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "PRAGMA synchronous = OFF")
		return err
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("expected ErrScopeViolation on PRAGMA inside ScopedTx, got: %v", err)
	}

	// 16 并发协程混合写入（KV + Monotonic + Outbox + ScopedTx），在 -race 下零锁冲突。
	const workers = 16
	const iters = 20
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iters)
	kv := db.KV("concurrent")

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if _, err := db.NextMonotonic(ctx, "test", "counter"); err != nil {
					errCh <- err
					return
				}
				if _, err := kv.Put(ctx, fmt.Sprintf("k-%d-%d", id, i), []byte("ok")); err != nil {
					errCh <- err
					return
				}
				if err := sc.InTx(ctx, func(tx *ScopedTx) error {
					_, err := tx.Exec(ctx,
						"INSERT OR REPLACE INTO runtime_delivery (id, state) VALUES (?, ?)",
						fmt.Sprintf("d-%d-%d", id, i), "WAITING",
					)
					return err
				}); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent write error: %v", err)
	}

	gotCount, _, err := db.GetMonotonic(ctx, "test", "counter")
	if err != nil || gotCount != workers*iters {
		t.Fatalf("expected monotonic counter=%d, got %d err=%v", workers*iters, gotCount, err)
	}
}

func TestProjectionDBRebuildCJKFTS5AndDualStreamSameSeq(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	projPath := filepath.Join(dir, "projection.db")

	migrations := []Migration{
		{
			Scope:   "collab",
			Version: 1,
			SQL: `CREATE TABLE IF NOT EXISTS collab_events (
				stream_key TEXT NOT NULL,
				seq INTEGER NOT NULL,
				body TEXT NOT NULL,
				PRIMARY KEY (stream_key, seq)
			);`,
		},
	}

	proj, err := OpenProjection(ctx, ProjectionConfig{
		Path:       projPath,
		Migrations: migrations,
	})
	if err != nil {
		t.Fatalf("OpenProjection failed: %v", err)
	}
	defer proj.Close()

	pragmas, err := proj.VerifyPragmas(ctx)
	if err != nil {
		t.Fatalf("VerifyPragmas failed: %v", err)
	}
	if pragmas.JournalMode != "wal" || pragmas.Synchronous != 1 {
		t.Fatalf("expected projection WAL + NORMAL(1), got %+v", pragmas)
	}

	type testEvent struct {
		stream string
		seq    uint64
		digest []byte
		title  string
		body   string
	}
	// T1 核心场景：两条独立权威流均包含同一序号 #42，零覆盖且支持 CJK + 英文 trigram 检索。
	events := []testEvent{
		{
			stream: "board://auth1/s1/1",
			seq:    42,
			digest: []byte("digest-board-42"),
			title:  "权限审批卡设计",
			body:   "跨进程权限审批卡 RequestKey 绑定十元组防错位",
		},
		{
			stream: "room://auth1/r1/1",
			seq:    42,
			digest: []byte("digest-room-42"),
			title:  "双模型盲评会议室",
			body:   "分布式跨机 blind_round 私有托管与原子揭晓协议",
		},
	}

	applyAll := func(tx *ProjectionTx) error {
		for _, ev := range events {
			if _, err := tx.Exec(ctx,
				"INSERT OR REPLACE INTO collab_events (stream_key, seq, body) VALUES (?, ?, ?)",
				ev.stream, ev.seq, ev.body,
			); err != nil {
				return err
			}
			if err := tx.IndexDocument(ctx, ev.stream, ev.seq, ev.title, ev.body); err != nil {
				return err
			}
			if err := tx.SetFilteredCheckpoint(ctx, ev.stream, ev.seq, ev.digest); err != nil {
				return err
			}
		}
		return nil
	}

	if err := proj.ApplyBatch(ctx, applyAll); err != nil {
		t.Fatalf("ApplyBatch failed: %v", err)
	}

	verifyState := func(phase string) {
		t.Helper()
		cps, err := proj.ListCheckpoints(ctx)
		if err != nil || len(cps) != 2 {
			t.Fatalf("[%s] expected 2 independent stream checkpoints, got %+v err=%v", phase, cps, err)
		}
		// P1-09：过滤流检查点严禁满足普通完整前缀 CheckReadBarrier，必须显式走 CheckFilteredReadBarrier。
		if err := proj.CheckReadBarrier(ctx, "board://auth1/s1/1", 42); !errors.Is(err, ErrProjectionLagging) {
			t.Fatalf("[%s] filtered checkpoint must NOT satisfy full-prefix CheckReadBarrier, got: %v", phase, err)
		}
		if err := proj.CheckFilteredReadBarrier(ctx, "board://auth1/s1/1", 42); err != nil {
			t.Fatalf("[%s] CheckFilteredReadBarrier(42) should pass: %v", phase, err)
		}
		if err := proj.CheckFilteredReadBarrier(ctx, "board://auth1/s1/1", 43); !errors.Is(err, ErrProjectionLagging) {
			t.Fatalf("[%s] expected ErrProjectionLagging for minSeq=43, got: %v", phase, err)
		}
		// CJK trigram 子串搜索（>= 3 字符）与英文关键词搜索。
		cjkHits, err := proj.SearchFTS(ctx, "原子揭晓", 10)
		if err != nil || len(cjkHits) != 1 || cjkHits[0].StreamKey != "room://auth1/r1/1" || cjkHits[0].Seq != 42 {
			t.Fatalf("[%s] CJK FTS5 search mismatch: %+v err=%v", phase, cjkHits, err)
		}
		enHits, err := proj.SearchFTS(ctx, "RequestKey", 10)
		if err != nil || len(enHits) != 1 || enHits[0].StreamKey != "board://auth1/s1/1" || enHits[0].Seq != 42 {
			t.Fatalf("[%s] English FTS5 search mismatch: %+v err=%v", phase, enHits, err)
		}
	}

	verifyState("before-rebuild")

	// 一键删库重建并确定性重放。
	if err := proj.Rebuild(ctx, applyAll); err != nil {
		t.Fatalf("Rebuild failed: %v", err)
	}
	verifyState("after-rebuild")
}

func TestS1P102_TriggerStopAtEpochAtomicMonotonicAlignment(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	backupPath := filepath.Join(dir, "backup-epoch1.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}

	// 1. 首次 STOP 对齐 Hub 下发 epoch=1，并验证按 epoch=1 正常解停。
	st1, applied, err := db.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "stop-1", 1, "", nil)
	if err != nil || !applied || st1.StopEpoch != 1 {
		t.Fatalf("stop-1 期望 applied=true epoch=1，实际 st=%+v applied=%v err=%v", st1, applied, err)
	}
	if _, err := db.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup failed: %v", err)
	}
	if err := db.ClearStop(ctx, "node:worker-c", 1); err != nil {
		t.Fatalf("ClearStop(1) 失败: %v", err)
	}

	// 2. 模拟 Hub 下发 epoch=2 投递丢失，随后 Hub 下发 epoch=3 到达节点：
	// 本地必须单调持久化为 3，而非 2，从而按 Hub 回执 epoch=3 解停成功！
	st3, applied, err := db.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "stop-3-after-miss", 3, "", nil)
	if err != nil || !applied || st3.StopEpoch != 3 {
		t.Fatalf("S1-P1-02 违背：跳过缺失的 epoch=2 后应持久化 epoch=3，实际 st=%+v applied=%v err=%v", st3, applied, err)
	}
	got, ok, err := db.GetStopState(ctx, "node:worker-c")
	if err != nil || !ok || got.StopEpoch != 3 || got.DesiredState != "stopped" {
		t.Fatalf("GetStopState 期望 stopped@3，实际 %+v ok=%v err=%v", got, ok, err)
	}
	if err := db.ClearStop(ctx, "node:worker-c", 3); err != nil {
		t.Fatalf("按 Hub 回执 epoch=3 解停必须成功，实际 err=%v", err)
	}

	// 3. S1-P1-02 晚到旧 STOP 幂等忽略守卫：当前已恢复为 running@3，晚到的 late@2 / late@3 必须直接忽略（applied=false），
	// 绝不重新落锁、绝不抬高代次、绝不执行回调！
	callbackRan := false
	stLate, applied, err := db.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "late-stop-2", 2, "runtime", func(*ScopedTx, StopState) error {
		callbackRan = true
		return nil
	})
	if err != nil || applied || callbackRan || stLate.StopEpoch != 3 || stLate.DesiredState != "running" {
		t.Fatalf("S1-P1-02 违背：晚到 late@2 必须被幂等忽略并保持 running@3，实际 st=%+v applied=%v cb=%v err=%v", stLate, applied, callbackRan, err)
	}
	gotAfterLate, ok, err := db.GetStopState(ctx, "node:worker-c")
	if err != nil || !ok || gotAfterLate.StopEpoch != 3 || gotAfterLate.DesiredState != "running" {
		t.Fatalf("晚到旧 STOP 后本地状态必须仍为 running@3，实际 %+v ok=%v err=%v", gotAfterLate, ok, err)
	}

	// 随后新下发 incomingEpoch=4 正常推进至 stopped@4，本地无代次 incomingEpoch=0 推进至 stopped@5。
	st4, applied, err := db.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "stop-4", 4, "", nil)
	if err != nil || !applied || st4.StopEpoch != 4 {
		t.Fatalf("incomingEpoch=4 应正常落锁为 4，实际 st=%+v applied=%v err=%v", st4, applied, err)
	}
	st5, applied, err := db.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "zero-incoming", 0, "", nil)
	if err != nil || !applied || st5.StopEpoch != 5 {
		t.Fatalf("收到 incomingEpoch=0 时必须单调递增为 5，实际 st=%+v applied=%v err=%v", st5, applied, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 4. 恢复期外锚水位守卫（P0-01 + S1-P1-02）：覆盖为 epoch=1 旧备并以 RestoreMode 打开（外锚 ScopeStopFloors=5, MinStopEpoch=5）：
	// 收到旧 incomingEpoch=3 <= ScopeStopFloors(5) 应幂等忽略；收到本地 incomingEpoch=0 推进至 6；收到更高 incomingEpoch=9 推进至 9！
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	rawBackup, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("read backup failed: %v", err)
	}
	if err := os.WriteFile(dbPath, rawBackup, 0o600); err != nil {
		t.Fatalf("overwrite db failed: %v", err)
	}
	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("OpenLocalState(RestoreMode) failed: %v", err)
	}
	defer restored.Close()

	stRecStale, applied, err := restored.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "restore-stale-3", 3, "", nil)
	if err != nil || applied || stRecStale.StopEpoch != 5 {
		t.Fatalf("恢复期晚到 incomingEpoch=3(<=ScopeStopFloors=5) 应幂等忽略，实际 st=%+v applied=%v err=%v", stRecStale, applied, err)
	}
	stRecLocal, applied, err := restored.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "restore-local-0", 0, "", nil)
	if err != nil || !applied || stRecLocal.StopEpoch != 6 {
		t.Fatalf("恢复期本地 incomingEpoch=0 应推进至外锚水位+1(6)，实际 st=%+v applied=%v err=%v", stRecLocal, applied, err)
	}
	stRecHigh, applied, err := restored.TriggerStopAtEpochAtomic(ctx, "node:worker-c", "restore-high", 9, "", nil)
	if err != nil || !applied || stRecHigh.StopEpoch != 9 {
		t.Fatalf("恢复期高 incomingEpoch=9 应推进至 9，实际 st=%+v applied=%v err=%v", stRecHigh, applied, err)
	}
}

func TestZeroBusinessImports(t *testing.T) {
	// Rule G6 静态守卫：internal/platform/localstore 严禁导入任何业务模块。
	forbidden := []string{
		"internal/mesh",
		"internal/policy",
		"internal/collab",
		"internal/runtime",
		"internal/drivers",
		"internal/gateway",
		"internal/app",
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile %s failed: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbidden {
				if strings.Contains(p, bad) {
					t.Fatalf("Rule G6 violation in %s: forbidden import %q", name, p)
				}
			}
		}
	}
}
