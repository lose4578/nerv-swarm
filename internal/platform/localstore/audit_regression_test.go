package localstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestP0_01_RestoreModeStopNeverRegressesAnchorAndPersistsRecovery 回归验证 P0-01：
// 恢复旧备份期间执行合法 STOP 绝不可覆低外锚，且未完成对账崩溃后普通重启仍拒绝开放准入。
func TestP0_01_RestoreModeStopNeverRegressesAnchorAndPersistsRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	backupPath := filepath.Join(dir, "backup-gen2.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-1"); err != nil {
		t.Fatalf("TriggerStop 1: %v", err)
	}
	if _, err := db.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-2"); err != nil {
		t.Fatalf("TriggerStop 2: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-3"); err != nil {
		t.Fatalf("TriggerStop 3: %v", err)
	}
	highAnchor, ok, err := anchor.Load(ctx)
	if err != nil || !ok {
		t.Fatalf("load high anchor: %v", err)
	}
	_ = db.Close()

	// FileAnchor.Save 本身也必须原子拒收任意维度回退。
	if err := anchor.Save(ctx, AnchorState{StateGeneration: highAnchor.StateGeneration - 1, CommitSeq: highAnchor.CommitSeq, MinStopEpoch: highAnchor.MinStopEpoch}); !errors.Is(err, ErrMonotonicRegression) {
		t.Fatalf("expected ErrMonotonicRegression from FileAnchor.Save, got: %v", err)
	}

	// 用旧备份覆盖当前库并以 RestoreMode 打开，在恢复期间执行另一作用域 STOP。
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	raw, _ := os.ReadFile(backupPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("OpenLocalState RestoreMode: %v", err)
	}
	if _, err := restored.TriggerStop(ctx, "swarm:s2", "emergency during restore"); err != nil {
		t.Fatalf("TriggerStop during restore: %v", err)
	}
	// 外锚各维度绝不可低于恢复前高水位。
	afterStopAnchor, _, err := anchor.Load(ctx)
	if err != nil {
		t.Fatalf("load anchor after restore stop: %v", err)
	}
	if afterStopAnchor.RegressesFrom(highAnchor) {
		t.Fatalf("P0-01 regression: anchor regressed from %+v to %+v", highAnchor, afterStopAnchor)
	}
	_ = restored.Close()

	// 未执行对账直接普通重启：必须继续拦截，绝不可开放准入！
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-01 regression: normal restart without reconcile must fail with LOCAL_STATE_LOST/RECOVERY_REQUIRED, got: %v", err)
	}
}

// TestP0_02_ReconcileRestoresPerScopeStopLocksAndBlocksUnverified 回归验证 P0-02：
// 对账必须恢复逐作用域停止锁，且未显式确认的备份外作用域不得以 expected_stop_epoch=0 通过 BeginDispatch。
func TestP0_02_ReconcileRestoresPerScopeStopLocksAndBlocksUnverified(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	backupPath := filepath.Join(dir, "backup-pre-stop.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	// 在第一次 STOP 之前做备份。
	if _, err := db.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := db.TriggerStop(ctx, "agent:a1", "stop"); err != nil {
			t.Fatalf("TriggerStop: %v", err)
		}
	}
	_ = db.Close()

	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	raw, _ := os.ReadFile(backupPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	defer restored.Close()

	// 未核查未决操作或缺少控制授权代时，对账必须拒绝。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{MinStopEpoch: 3, MinAuthEpoch: 2}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("expected ErrRecoveryRequired without PendingOpsVerified/ControlGrantRev, got: %v", err)
	}

	// 恢复对账：显式恢复 agent:a1 为 stopped@3，但不包含未知作用域 agent:unverified。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    2,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a1", StopEpoch: 3, DesiredState: "stopped", Reason: "authority stop"},
			{ScopeKey: "agent:a2", StopEpoch: 3, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}

	// 已恢复为 stopped 的 agent:a1 必须被拒。
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID: "c1", CardRev: 1, OpKey: "op1", ScopeKey: "agent:a1", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-02 regression: stopped scope agent:a1 must be rejected, got: %v", err)
	}
	// 未在 VerifiedScopes 中确认的 agent:unverified 企图以 expected_stop_epoch=0 派发必须被拒（失败关闭）。
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID: "c2", CardRev: 1, OpKey: "op2", ScopeKey: "agent:unverified", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-02 regression: unverified scope must fail closed, got: %v", err)
	}
	// 经核验放行的 agent:a2 使用匹配 stop_epoch=3 可正常派发。
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID: "c3", CardRev: 1, OpKey: "op3", ScopeKey: "agent:a2", ExpectedStopEpoch: 3, RequestKeyJSON: []byte("{}"),
	}); err != nil {
		t.Fatalf("verified running scope agent:a2 should succeed, got: %v", err)
	}
}

// TestP0_03_SameGenerationOldBackupCannotResurrectOutbox 回归验证 P0-03：
// 即使未触发 STOP（state_generation 相同），Outbox 推进至 ACCEPTED 后，用旧 PENDING 快照覆盖必须被 commit_seq 外锚拦截。
func TestP0_03_SameGenerationOldBackupCannotResurrectOutbox(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	backupPath := filepath.Join(dir, "backup-pending.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	e, err := db.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-1", []byte("d1"), []byte("p1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}
	if _, err := db.Backup(ctx, backupPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if err := db.MarkOutboxAccepted(ctx, e.Seq, "board://h/s/1/1"); err != nil {
		t.Fatalf("MarkOutboxAccepted: %v", err)
	}
	_ = db.Close()

	// 用旧 PENDING 快照覆盖当前库，普通重启必须拦截（绝不可复活 PENDING）。
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + suffix)
	}
	raw, _ := os.ReadFile(backupPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: same-generation stale backup resurrected PENDING outbox, got err=%v", err)
	}
}

// TestP0_04_CloseAdmissionLinearizesQueuedWritesZeroTOCTOU 回归验证 P0-04：
// CloseAdmission 与排队中的 BeginDispatch 共用串行控制锁，关闸后绝无旧请求成功落盘。
func TestP0_04_CloseAdmissionLinearizesQueuedWritesZeroTOCTOU(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	// 人为占住 writeMu，让 BeginDispatch 与 CloseAdmission 同时排队。
	db.writeMu.Lock()
	var wg sync.WaitGroup
	wg.Add(1)
	var dispatchErr error
	go func() {
		defer wg.Done()
		dispatchErr = db.BeginDispatch(ctx, DispatchRecord{
			CardID: "c-race", CardRev: 1, OpKey: "op-race", ScopeKey: "agent:a1", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
		})
	}()
	// 稍等让 BeginDispatch 进入锁等待，然后由持锁者模拟关闸语义再释放。
	time.Sleep(15 * time.Millisecond)
	db.admissionClosed.Store(true)
	db.controlGen.Add(1)
	db.writeMu.Unlock()

	wg.Wait()
	if !errors.Is(dispatchErr, ErrAdmissionClosed) {
		t.Fatalf("P0-04 regression: queued BeginDispatch must fail with ErrAdmissionClosed after close, got: %v", dispatchErr)
	}
	pending, _ := db.ListPendingDispatches(ctx)
	if len(pending) != 0 {
		t.Fatalf("P0-04 regression: expected 0 pending dispatches, got %d", len(pending))
	}
}

// TestP0_05_MultiLevelStopAndAtomicStopCallback 回归验证 P0-05：
// Node/Swarm/Agent 三级停止锁同事务校验 + TriggerStopAtomic 同事务压制模块状态。
func TestP0_05_MultiLevelStopAndAtomicStopCallback(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(t.TempDir(), "local-state.db"),
		Migrations: []Migration{
			{Scope: "runtime", Version: 1, SQL: `CREATE TABLE IF NOT EXISTS runtime_wakes (id TEXT PRIMARY KEY, status TEXT NOT NULL);`},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	sc, _ := db.Scope("runtime")
	_ = sc.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO runtime_wakes (id, status) VALUES ('w1', 'PENDING')")
		return err
	})

	// 原子触发 Swarm 级 STOP 并同事务作废 runtime_wakes。
	st, err := db.TriggerStopAtomic(ctx, "swarm:s1", "emergency", "runtime", func(tx *ScopedTx, stopSt StopState) error {
		_, err := tx.Exec(ctx, "UPDATE runtime_wakes SET status = 'VOIDED' WHERE id = 'w1'")
		return err
	})
	if err != nil || st.StopEpoch != 1 {
		t.Fatalf("TriggerStopAtomic failed: %+v err=%v", st, err)
	}

	// 验证 runtime_wakes 已同事务作废。
	var wakeStatus string
	_ = sc.ControlTx(ctx, func(tx *ScopedTx) error {
		row, err := tx.QueryRow(ctx, "SELECT status FROM runtime_wakes WHERE id = 'w1'")
		if err != nil {
			return err
		}
		return row.Scan(&wakeStatus)
	})
	if wakeStatus != "VOIDED" {
		t.Fatalf("expected wake w1 VOIDED atomically, got %q", wakeStatus)
	}

	// Agent 自身未停止，但所属 Swarm 已停止：传入多级 AdditionalScopes 时 BeginDispatch 必须同事务拦截！
	err = db.BeginDispatch(ctx, DispatchRecord{
		CardID:            "c-multi",
		CardRev:           1,
		OpKey:             "op-multi",
		ScopeKey:          "agent:a1",
		ExpectedStopEpoch: 0,
		AdditionalScopes: []ScopeStopCheck{
			{ScopeKey: "node:n1", ExpectedStopEpoch: 0},
			{ScopeKey: "swarm:s1", ExpectedStopEpoch: 0},
		},
		RequestKeyJSON: []byte("{}"),
	})
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-05 regression: BeginDispatch must reject when swarm stop lock active, got: %v", err)
	}
}

// TestP0_06_ScopedStoreAndMigrationStrictTableIsolation 回归验证 P0-06：
// 严格禁止跨模块读写、迁移越界建表或使用 PRAGMA/事务接管关键字。
func TestP0_06_ScopedStoreAndMigrationStrictTableIsolation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. 迁移越权建他模块表或包含 PRAGMA 必须在启动前即被拒绝。
	for _, bad := range []Migration{
		{Scope: "one", Version: 1, SQL: "CREATE TABLE two_secret (id TEXT PRIMARY KEY);"},
		{Scope: "one", Version: 1, SQL: "PRAGMA synchronous = OFF; CREATE TABLE one_t (id TEXT);"},
		{Scope: "one", Version: 1, SQL: "CREATE TABLE _localstore_evil (id TEXT);"},
	} {
		if _, err := OpenLocalState(ctx, LocalStateConfig{
			Path:       filepath.Join(dir, fmt.Sprintf("bad-%d.db", time.Now().UnixNano())),
			Migrations: []Migration{bad},
		}); !errors.Is(err, ErrScopeViolation) {
			t.Fatalf("expected ErrScopeViolation for migration %q, got: %v", bad.SQL, err)
		}
	}

	// 2. 注册两个独立作用域 one 与 two，确认 one 无法读/写 two 的表或 sqlite_master。
	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(dir, "iso.db"),
		Migrations: []Migration{
			{Scope: "one", Version: 1, SQL: "CREATE TABLE IF NOT EXISTS one_items (id TEXT PRIMARY KEY);"},
			{Scope: "two", Version: 1, SQL: "CREATE TABLE IF NOT EXISTS two_items (id TEXT PRIMARY KEY);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState iso: %v", err)
	}
	defer db.Close()

	scOne, _ := db.Scope("one")
	scTwo, _ := db.Scope("two")
	if err := scTwo.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO two_items (id) VALUES ('secret')")
		return err
	}); err != nil {
		t.Fatalf("two own write failed: %v", err)
	}

	// one 读写自身表成功。
	if err := scOne.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO one_items (id) VALUES ('ok')")
		return err
	}); err != nil {
		t.Fatalf("one own write failed: %v", err)
	}

	// one 尝试读/写 two_items、带注释绕过、或查 sqlite_master 必须全部被拒！
	for _, sqlStr := range []string{
		"SELECT id FROM two_items",
		"SELECT a.id FROM one_items a JOIN two_items b ON a.id = b.id",
		"DELETE FROM /* comment */ two_items",
		"UPDATE two_items SET id = 'hack'",
		"SELECT name FROM sqlite_master",
	} {
		err := scOne.InTx(ctx, func(tx *ScopedTx) error {
			_, err := tx.Query(ctx, sqlStr)
			return err
		})
		if !errors.Is(err, ErrScopeViolation) {
			t.Fatalf("P0-06 regression: scope 'one' query %q should fail with ErrScopeViolation, got: %v", sqlStr, err)
		}
	}
}

// TestP1_01_03_05_ReliabilityGuards 回归验证 P1-01（零字节/缺锚）、P1-03（备份失败保旧备）、P1-05（panic 不占死连接）。
func TestP1_01_03_05_ReliabilityGuards(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// P1-01a: 零字节文件绝不被静默扩成 64KB 初始化。
	zeroPath := filepath.Join(dir, "zero.db")
	_ = os.WriteFile(zeroPath, nil, 0o600)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: zeroPath}); !errors.Is(err, ErrLocalStateLost) {
		t.Fatalf("expected ErrLocalStateLost on zero-byte file, got: %v", err)
	}
	if fi, _ := os.Stat(zeroPath); fi.Size() != 0 {
		t.Fatalf("P1-01 regression: zero-byte file expanded to %d bytes", fi.Size())
	}

	// P1-01b: 既有数据库缺失外锚时严禁自建可信基线。
	dbPath := filepath.Join(dir, "live.db")
	anchorPath := filepath.Join(dir, "live.anchor")
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}

	// P1-03: 有效备份后，若第二次备份因取消失败，原有效备份必须完整保留，且禁止源目同路径。
	bakPath := filepath.Join(dir, "valid.bak.db")
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("first Backup: %v", err)
	}
	beforeBak, _ := os.ReadFile(bakPath)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.Backup(cctx, bakPath); err == nil {
		t.Fatal("expected canceled Backup to fail")
	}
	afterBak, err := os.ReadFile(bakPath)
	if err != nil || !bytes.Equal(beforeBak, afterBak) {
		t.Fatalf("P1-03 regression: previous valid backup destroyed or altered on failed backup: err=%v", err)
	}
	if _, err := db.Backup(ctx, dbPath); err == nil {
		t.Fatal("expected Backup to live path to be rejected")
	}

	// P1-05: ScopedStore 事务回调 panic 后，唯一连接必须立即释放，后续 TriggerStop 正常完成。
	sc, _ := db.Scope("runtime")
	func() {
		defer func() { _ = recover() }()
		_ = sc.InTx(ctx, func(_ *ScopedTx) error {
			panic("simulated callback panic")
		})
	}()
	stopCtx, stopCancel := context.WithTimeout(ctx, 2*time.Second)
	defer stopCancel()
	if _, err := db.TriggerStop(stopCtx, "swarm:after-panic", "must not deadlock"); err != nil {
		t.Fatalf("P1-05 regression: TriggerStop deadlocked after tx callback panic: %v", err)
	}
	_ = db.Close()

	// 删除外锚后重新打开既有库，必须拒绝自建外锚。
	_ = os.Remove(anchorPath)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)}); !errors.Is(err, ErrLocalStateLost) {
		t.Fatalf("P1-01 regression: existing DB with missing anchor must fail with LOCAL_STATE_LOST, got: %v", err)
	}
}

// TestP1_04_09_ProjectionConcurrencyAndCheckpointInvariants 回归验证 P1-04（并发 Reset/Rebuild/Read 零竞态零 panic）与 P1-09（Checkpoint 防跳号/倒退/冲突）。
func TestP1_04_09_ProjectionConcurrencyAndCheckpointInvariants(t *testing.T) {
	ctx := context.Background()
	proj, err := OpenProjection(ctx, ProjectionConfig{
		Path: filepath.Join(t.TempDir(), "projection.db"),
	})
	if err != nil {
		t.Fatalf("OpenProjection: %v", err)
	}
	defer proj.Close()

	// P1-09：严格检验前缀连续性、倒退拒绝与同号异摘要拒绝。
	if err := proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
		return tx.SetCheckpoint(ctx, "s1", 1, []byte("d1"))
	}); err != nil {
		t.Fatalf("SetCheckpoint #1: %v", err)
	}
	if err := proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
		return tx.SetCheckpoint(ctx, "s1", 3, []byte("d3"))
	}); !errors.Is(err, ErrCheckpointGap) {
		t.Fatalf("P1-09 regression: gap 1->3 must return ErrCheckpointGap, got: %v", err)
	}
	if err := proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
		return tx.SetCheckpoint(ctx, "s1", 1, []byte("d1-DIFF"))
	}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P1-09 regression: same-seq different digest must return ErrRecoveryRequired, got: %v", err)
	}
	if err := proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
		return tx.SetCheckpoint(ctx, "s1", 2, []byte("d2"))
	}); err != nil {
		t.Fatalf("SetCheckpoint #2: %v", err)
	}
	if err := proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
		return tx.SetCheckpoint(ctx, "s1", 1, []byte("d1"))
	}); !errors.Is(err, ErrMonotonicRegression) {
		t.Fatalf("P1-09 regression: regression 2->1 must return ErrMonotonicRegression, got: %v", err)
	}

	// P1-04a：取消的 Reset 不破坏原可用实例，后续读取仍成功且不 panic。
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := proj.Reset(cctx); err == nil {
		t.Fatal("expected canceled Reset to fail")
	}
	if cp, err := proj.GetCheckpoint(ctx, "s1"); err != nil || cp.LastSeq != 2 {
		t.Fatalf("P1-04 regression: failed Reset corrupted live ProjectionDB: cp=%+v err=%v", cp, err)
	}

	// P1-04b：高并发 GetCheckpoint 与 Reset/Rebuild 交错运行，零数据竞争、零 nil panic！
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = proj.GetCheckpoint(ctx, "s1")
					_, _ = proj.ListCheckpoints(ctx)
				}
			}
		}()
	}
	for i := 0; i < 5; i++ {
		if err := proj.Rebuild(ctx, func(tx *ProjectionTx) error {
			return tx.SetCheckpoint(ctx, "s1", 1, []byte("d1"))
		}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("concurrent Rebuild #%d failed: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
}

// TestP1_07_08_10_11_StateMachineAndWatchHardening 回归验证 P1-07/08/10/11。
func TestP1_07_08_10_11_StateMachineAndWatchHardening(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	// P1-07：Dispatch 终态 CAS 不可被迟到 UNKNOWN 覆写，且未回报终态可经 ListUnreportedDispatches 恢复重发。
	if err := db.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-term", CardRev: 1, OpKey: "op-term", ScopeKey: "agent:a1", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
	}); err != nil {
		t.Fatalf("BeginDispatch: %v", err)
	}
	if err := db.CompleteDispatchWithDetail(ctx, "c-term", 1, DispatchApplied, 0, "ok"); err != nil {
		t.Fatalf("CompleteDispatch: %v", err)
	}
	if err := db.CompleteDispatch(ctx, "c-term", 1, DispatchUnknown); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-07 regression: terminal APPLIED must reject late UNKNOWN overwrite, got: %v", err)
	}
	unrep, err := db.ListUnreportedDispatches(ctx)
	if err != nil || len(unrep) != 1 || unrep[0].Outcome != DispatchApplied {
		t.Fatalf("expected 1 unreported APPLIED dispatch, got %+v err=%v", unrep, err)
	}
	if err := db.MarkDispatchResultReported(ctx, "c-term", 1); err != nil {
		t.Fatalf("MarkDispatchResultReported: %v", err)
	}
	if unrep2, _ := db.ListUnreportedDispatches(ctx); len(unrep2) != 0 {
		t.Fatalf("expected 0 unreported after ack, got %d", len(unrep2))
	}

	// P1-08：Outbox Claim 发送代 + 终态 ACCEPTED 不可被迟到 UNKNOWN 覆写。
	e, _ := db.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-o1", []byte("d1"), []byte("p1"))
	claimed, gen, err := db.ClaimOutboxHead(ctx, "a1", "board://h/s/1")
	if err != nil || claimed.Seq != e.Seq || gen != 1 {
		t.Fatalf("ClaimOutboxHead failed: %+v gen=%d err=%v", claimed, gen, err)
	}
	if err := db.MarkOutboxAcceptedGen(ctx, e.Seq, gen, "board://h/s/1/9"); err != nil {
		t.Fatalf("MarkOutboxAcceptedGen: %v", err)
	}
	if err := db.MarkOutboxUnknown(ctx, e.Seq, "late timeout"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: ACCEPTED outbox must reject late UNKNOWN overwrite, got: %v", err)
	}

	// P1-10：KV 全局单调 revision 消除删除重建 ABA。
	kv := db.KV("nodes")
	rev1, err := kv.Create(ctx, "n1", []byte("old"))
	if err != nil {
		t.Fatalf("KV Create: %v", err)
	}
	if err := kv.Delete(ctx, "n1", rev1); err != nil {
		t.Fatalf("KV Delete: %v", err)
	}
	revNew, err := kv.Create(ctx, "n1", []byte("new"))
	if err != nil || revNew <= rev1 {
		t.Fatalf("P1-10 regression: recreated key must receive strictly higher rev, old=%d new=%d err=%v", rev1, revNew, err)
	}
	if _, err := kv.Update(ctx, "n1", []byte("aba-overwrite"), rev1); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-10 regression: stale rev1 must not overwrite recreated key, got: %v", err)
	}

	// P1-11：NATS 通配 * 仅匹配单段（repo.* 不匹配 repo.x.y）、订阅者独立切片克隆与缓冲溢出通知。
	spiKV := db.AsSPIKVStore()
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	ch1, err := spiKV.Watch(wCtx, "grants", "repo.*")
	if err != nil {
		t.Fatalf("Watch 1: %v", err)
	}
	ch2, err := spiKV.Watch(wCtx, "grants", "repo.*")
	if err != nil {
		t.Fatalf("Watch 2: %v", err)
	}
	_, _ = spiKV.Put(ctx, "grants", "repo.x.y", []byte("multi-token-must-not-match"))
	_, _ = spiKV.Put(ctx, "grants", "repo.main", []byte("exact-single-token"))

	ev1 := <-ch1
	ev2 := <-ch2
	if ev1.Entry.Key != "repo.main" || ev2.Entry.Key != "repo.main" {
		t.Fatalf("P1-11 regression: repo.* matched wrong key: ev1=%q ev2=%q", ev1.Entry.Key, ev2.Entry.Key)
	}
	// 修改 ev1.Entry.Value 绝不可污染 ev2.Entry.Value（独立克隆）。
	ev1.Entry.Value[0] = 'X'
	if ev2.Entry.Value[0] == 'X' {
		t.Fatal("P1-11 regression: two Watch subscribers share the same Value backing array")
	}

	// 溢出检测：慢消费者在 70 次连续写后应收到显式关闭/OVERFLOW 信号而非静默丢失。
	rawSlow := db.KV("overflow").Watch(wCtx, ">")
	for i := 0; i < 70; i++ {
		_, _ = db.KV("overflow").Put(ctx, fmt.Sprintf("k.%d", i), []byte("v"))
	}
	sawOverflow := false
	for len(rawSlow) > 0 {
		ev := <-rawSlow
		if ev.Op == "OVERFLOW" {
			sawOverflow = true
		}
	}
	if !sawOverflow {
		t.Fatal("P1-11 regression: expected explicit OVERFLOW notification on full watch buffer")
	}
}

// =========================================================================
// 二轮红队复审（#82）全量击穿复现与回归验证
// =========================================================================

// TestRound2_P0_01_TwoFileAnchorHandlesConcurrentAndRecoveryStopReopenBlocked 回归验证二轮 P0-01：
// 1. 两个指向同一外锚文件的独立 FileAnchor 句柄并发写入 30 轮，绝不丢高水位或发生回退；
// 2. 恢复期对新作用域触发 STOP 后，即使直接重开先前高水位的合法快照，也必须被外锚硬拒（不可丢新 STOP）。
func TestRound2_P0_01_TwoFileAnchorHandlesConcurrentAndRecoveryStopReopenBlocked(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	anchorPath := filepath.Join(dir, "shared-anchor.json")

	// 1. 独立句柄并发写：30 轮交替递增 StateGeneration 与 CommitSeq，外锚终态必须严格等于双端最大值。
	for round := 1; round <= 30; round++ {
		h1 := NewFileAnchor(anchorPath)
		h2 := NewFileAnchor(anchorPath)
		base := uint64(round * 10)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = h1.Save(ctx, AnchorState{
				StateGeneration: base + 5,
				CommitSeq:       base + 5,
				MinStopEpoch:    base + 5,
			})
		}()
		go func() {
			defer wg.Done()
			_ = h2.Save(ctx, AnchorState{
				StateGeneration: base + 1,
				CommitSeq:       base + 1,
				MinStopEpoch:    base + 1,
			})
		}()
		wg.Wait()

		got, ok, err := NewFileAnchor(anchorPath).Load(ctx)
		if err != nil || !ok {
			t.Fatalf("round %d Load failed: ok=%v err=%v", round, ok, err)
		}
		if got.StateGeneration < base+5 || got.CommitSeq < base+5 || got.MinStopEpoch < base+5 {
			t.Fatalf("P0-01 regression round %d: two-handle concurrent save lost high watermark: got=%+v want>=%d", round, got, base+5)
		}
	}

	// 2. 恢复期新增 STOP 推进外锚，重开先前高水位合法快照仍必须报错 LOCAL_STATE_LOST/RECOVERY_REQUIRED。
	dbPath := filepath.Join(dir, "live.db")
	oldBak := filepath.Join(dir, "old.db")
	highBak := filepath.Join(dir, "high.db")
	anchor := NewFileAnchor(filepath.Join(dir, "live-anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-1"); err != nil {
		t.Fatalf("TriggerStop 1: %v", err)
	}
	if _, err := db.Backup(ctx, oldBak); err != nil {
		t.Fatalf("Backup old: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-2"); err != nil {
		t.Fatalf("TriggerStop 2: %v", err)
	}
	if _, err := db.Backup(ctx, highBak); err != nil {
		t.Fatalf("Backup high: %v", err)
	}
	_ = db.Close()

	// 载入旧备份并以 RestoreMode 打开，期间对新作用域 swarm:s-new 触发急停。
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	rawOld, _ := os.ReadFile(oldBak)
	_ = os.WriteFile(dbPath, rawOld, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	if _, err := restored.TriggerStop(ctx, "swarm:s-new", "new stop during restore"); err != nil {
		t.Fatalf("TriggerStop during restore: %v", err)
	}
	_ = restored.Close()

	// 尝试把先前高水位合法快照 highBak 拷回 dbPath 并普通打开：必须被外锚 RecoveryPending + 高水位阻断！
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	rawHigh, _ := os.ReadFile(highBak)
	_ = os.WriteFile(dbPath, rawHigh, 0o600)

	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-01 regression: reopening previous high snapshot after restore-mode STOP must fail, got: %v", err)
	}
}

// TestRound2_P0_02_LegacyRunningFrozenControlRevReplayAndUnverifiedOutboxPaused 回归验证二轮 P0-02：
// 1. 旧备份中已存在的 running@1 记录，若对账未将其列入 VerifiedScopes，对账开闸后必须默认冻结失败关闭；
// 2. 重放历史已用 ControlGrantRev 必须被拒绝；
// 3. 对账时未在 VerifiedOpIDs 声明的历史 PENDING Outbox 自动转 UNKNOWN 暂停待查账。
func TestRound2_P0_02_LegacyRunningFrozenControlRevReplayAndUnverifiedOutboxPaused(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "backup-running.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	// 制造旧备份中显式存在的 running@1 历史记录与一条 PENDING Outbox。
	if _, err := db.TriggerStop(ctx, "agent:legacy-a", "old stop"); err != nil {
		t.Fatalf("TriggerStop: %v", err)
	}
	if err := db.ClearStop(ctx, "agent:legacy-a", 1); err != nil {
		t.Fatalf("ClearStop: %v", err)
	}
	outboxEntry, err := db.EnqueueOutbox(ctx, "agent:legacy-a", "board://h/s/1", "op-stale-pending", []byte("d1"), []byte("p1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	// 之后真实系统在备份后又停了 agent:legacy-a 并推进到 stop_epoch=3。
	if _, err := db.TriggerStop(ctx, "agent:legacy-a", "post-backup stop 2"); err != nil {
		t.Fatalf("TriggerStop 2: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "agent:legacy-a", "post-backup stop 3"); err != nil {
		t.Fatalf("TriggerStop 3: %v", err)
	}
	_ = db.Close()

	// 恢复旧备份（含 running@1 与 PENDING Outbox）。
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	defer restored.Close()

	// 1. 重放旧 ControlGrantRev=1（<= 初始 control_gen=1）必须报 ErrRevisionConflict。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    1,
		PendingOpsVerified: true,
	}); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P0-02 regression: replaying stale ControlGrantRev=1 must fail with ErrRevisionConflict, got: %v", err)
	}

	// 2. 对账仅核验 node:n1 与 swarm:sw1，故意遗漏 agent:legacy-a，且 VerifiedOpIDs 不含 op-stale-pending。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    5,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "swarm:sw1", StopEpoch: 3, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}

	// 再次尝试以旧代 ControlGrantRev=5 重放对账（即使 CloseAdmission 之前/之后）必须拒绝！
	restored.CloseAdmission()
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    5,
		PendingOpsVerified: true,
	}); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P0-02 regression: replaying used ControlGrantRev=5 must fail with ErrRevisionConflict, got: %v", err)
	}
	// 用更新控制代 ControlGrantRev=7 正常开闸。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    7,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "swarm:sw1", StopEpoch: 3, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission rev=7: %v", err)
	}

	// 3. 历史 running@1 的 agent:legacy-a 未经核验，企图用 expected_stop_epoch=1 绕过必须被硬拒 ErrStopped！
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID:            "c-bypass",
		CardRev:           1,
		OpKey:             "op-bypass",
		ScopeKey:          "agent:legacy-a",
		ExpectedStopEpoch: 1,
		RequestKeyJSON:    []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-02 regression: legacy running@1 omitted from VerifiedScopes must fail closed with ErrStopped, got: %v", err)
	}

	// 4. 历史 PENDING Outbox 未在 VerifiedOpIDs 放行，对账后自动转为 UNKNOWN 暂停（PeekOutboxHead 报 ErrOutboxBlocked）。
	blocked, err := restored.PeekOutboxHead(ctx, "agent:legacy-a", "board://h/s/1")
	if !errors.Is(err, ErrOutboxBlocked) || blocked.Seq != outboxEntry.Seq || blocked.Status != OutboxUnknown {
		t.Fatalf("P0-02 regression: unverified legacy PENDING outbox must pause as UNKNOWN, got entry=%+v err=%v", blocked, err)
	}
}

// TestRound2_P0_03_ControlTxAdvancesAnchorAndReadTxRejectsWrites 回归验证二轮 P0-03：
// ControlTx 发生写入后必须推进 commit_seq 与外锚，回滚旧快照时被拦截；ReadTx 拒绝任何写入且不推进外锚。
func TestRound2_P0_03_ControlTxAdvancesAnchorAndReadTxRejectsWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "before-ctrltx.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path:   dbPath,
		Anchor: anchor,
		Migrations: []Migration{
			{Scope: "runtime", Version: 1, SQL: "CREATE TABLE IF NOT EXISTS runtime_state (id TEXT PRIMARY KEY, v TEXT NOT NULL);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	sc, _ := db.Scope("runtime")

	// ReadTx 必须拒绝 Exec 写入，且只读查询不推进 commit_seq。
	beforeRead, _, _ := anchor.Load(ctx)
	if err := sc.ReadTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO runtime_state (id, v) VALUES ('bad', 'write')")
		return err
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("P0-03 regression: ReadTx must reject Exec writes with ErrScopeViolation, got: %v", err)
	}
	if err := sc.ReadTx(ctx, func(tx *ScopedTx) error {
		rows, err := tx.Query(ctx, "SELECT id FROM runtime_state")
		if err != nil {
			return err
		}
		return rows.Close()
	}); err != nil {
		t.Fatalf("ReadTx query failed: %v", err)
	}
	afterRead, _, _ := anchor.Load(ctx)
	if afterRead.CommitSeq != beforeRead.CommitSeq {
		t.Fatalf("ReadTx should not advance commit_seq: before=%d after=%d", beforeRead.CommitSeq, afterRead.CommitSeq)
	}

	// 备份，然后通过 ControlTx 写入控制状态。
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if err := sc.ControlTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO runtime_state (id, v) VALUES ('stop-flag', 'SUPPRESSED')")
		return err
	}); err != nil {
		t.Fatalf("ControlTx write failed: %v", err)
	}
	afterCtrl, _, _ := anchor.Load(ctx)
	if afterCtrl.CommitSeq <= beforeRead.CommitSeq {
		t.Fatalf("P0-03 regression: ControlTx write did not advance anchor commit_seq: before=%d after=%d", beforeRead.CommitSeq, afterCtrl.CommitSeq)
	}
	_ = db.Close()

	// 回滚到 ControlTx 之前的旧快照：普通重启必须拦截！
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: stale backup before ControlTx write was accepted on restart, got: %v", err)
	}
}

// TestRound2_P0_04_QueuedWriteInvalidatedAcrossReopenCycleAndAuthorizeOutboundAction 回归验证二轮 P0-04 + P0-05：
// 1. 关闸前已入锁排队的 BeginDispatch 即使跨越 CloseAdmission -> ReconcileAndOpenAdmission 周期，也必须因 controlGen 变更而失效；
// 2. AuthorizeOutboundAction 在 writeMu 串行边界内同时校验控制代与三级停止锁。
func TestRound2_P0_04_QueuedWriteInvalidatedAcrossReopenCycleAndAuthorizeOutboundAction(t *testing.T) {
	ctx := context.Background()
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(t.TempDir(), "local-state.db")})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	oldCtrlGen := db.ControlGeneration()

	// 1. 占住 writeMu，启动一个 BeginDispatch（它在入锁前采样了 oldCtrlGen）；
	//    然后直接模拟完整周期：关闸 -> controlGen 递增 -> 重新开闸（admissionClosed 恢复 false，但 controlGen 已变）。
	db.writeMu.Lock()
	var wg sync.WaitGroup
	wg.Add(1)
	var staleErr error
	go func() {
		defer wg.Done()
		staleErr = db.BeginDispatch(ctx, DispatchRecord{
			CardID: "c-cross-cycle", CardRev: 1, OpKey: "op-cc", ScopeKey: "agent:a1", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
		})
	}()
	time.Sleep(15 * time.Millisecond)
	db.controlGen.Add(2) // 模拟 CloseAdmission + ReconcileAndOpenAdmission 后已重新开闸
	_, _ = db.db.ExecContext(ctx, "UPDATE _localstore_meta SET control_gen = control_gen + 2 WHERE id = 1")
	db.admissionClosed.Store(false)
	db.writeMu.Unlock()
	wg.Wait()

	if !errors.Is(staleErr, ErrAdmissionClosed) {
		t.Fatalf("P0-04 regression: queued BeginDispatch crossing reopen cycle must fail with ErrAdmissionClosed, got: %v", staleErr)
	}

	// 2. AuthorizeOutboundAction 校验旧控制代与上级 Swarm STOP。
	called := false
	err = db.AuthorizeOutboundAction(ctx, oldCtrlGen, []ScopeStopCheck{{ScopeKey: "agent:a1", ExpectedStopEpoch: 0}}, "", func(_ *ScopedTx) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrAdmissionClosed) || called {
		t.Fatalf("P0-04 regression: AuthorizeOutboundAction must reject stale controlGen: err=%v called=%v", err, called)
	}

	curCtrlGen := db.ControlGeneration()
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop swarm"); err != nil {
		t.Fatalf("TriggerStop: %v", err)
	}
	err = db.AuthorizeOutboundAction(ctx, curCtrlGen, []ScopeStopCheck{
		{ScopeKey: "node:n1", ExpectedStopEpoch: 0},
		{ScopeKey: "swarm:s1", ExpectedStopEpoch: 0},
		{ScopeKey: "agent:a1", ExpectedStopEpoch: 0},
	}, "", func(_ *ScopedTx) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrStopped) || called {
		t.Fatalf("P0-05 regression: AuthorizeOutboundAction must block when swarm stopped: err=%v called=%v", err, called)
	}
}

// TestRound2_P0_06_ParenthesizedTableRefsAndCreateViewBlocked 回归验证二轮 P0-06：
// 覆盖 SQLite 括号表引用 FROM (two_items)、双层括号、逗号连接括号、表值系统函数与 CREATE VIEW 跨模块绕过。
func TestRound2_P0_06_ParenthesizedTableRefsAndCreateViewBlocked(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. 迁移中通过 CREATE VIEW 引用他模块表或括号表必须在启动期拒绝。
	if _, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(dir, "bad-view.db"),
		Migrations: []Migration{
			{Scope: "two", Version: 1, SQL: "CREATE TABLE two_items (id TEXT PRIMARY KEY);"},
			{Scope: "one", Version: 1, SQL: "CREATE VIEW one_v AS SELECT id FROM (two_items);"},
		},
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("P0-06 regression: CREATE VIEW referencing (two_items) must fail with ErrScopeViolation, got: %v", err)
	}

	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(dir, "iso2.db"),
		Migrations: []Migration{
			{Scope: "one", Version: 1, SQL: "CREATE TABLE one_items (id TEXT PRIMARY KEY);"},
			{Scope: "two", Version: 1, SQL: "CREATE TABLE two_items (id TEXT PRIMARY KEY);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	scOne, _ := db.Scope("one")
	scTwo, _ := db.Scope("two")
	_ = scTwo.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO two_items (id) VALUES ('top-secret')")
		return err
	})
	_ = scOne.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO one_items (id) VALUES ('mine')")
		return err
	})

	// 合法子查询（引用自身表）依然必须放行。
	if err := scOne.ReadTx(ctx, func(tx *ScopedTx) error {
		rows, err := tx.Query(ctx, "SELECT id FROM (SELECT id FROM one_items) sub")
		if err != nil {
			return err
		}
		return rows.Close()
	}); err != nil {
		t.Fatalf("valid self subquery should succeed, got: %v", err)
	}

	// 全部 SQLite 括号表引用与表值系统函数绕过必须被硬拒 ErrScopeViolation！
	bypassQueries := []string{
		"SELECT id FROM (two_items)",
		"SELECT id FROM ((two_items))",
		"SELECT id FROM (one_items, two_items)",
		"SELECT id FROM (one_items JOIN two_items ON one_items.id = two_items.id)",
		"SELECT id FROM (SELECT id FROM two_items) sub",
		"WITH c1 AS (SELECT id FROM one_items), c2 AS (SELECT id FROM (two_items)) SELECT id FROM c2",
		"SELECT name FROM pragma_table_info('two_items')",
	}
	for _, q := range bypassQueries {
		err := scOne.ReadTx(ctx, func(tx *ScopedTx) error {
			_, err := tx.Query(ctx, q)
			return err
		})
		if !errors.Is(err, ErrScopeViolation) {
			t.Fatalf("P0-06 regression: bypass query %q must fail with ErrScopeViolation, got: %v", q, err)
		}
	}
}

// failOnceAnchor 模拟外锚写入失败（用于验证 P1-02）。
type failOnceAnchor struct {
	mu   sync.Mutex
	cur  AnchorState
	has  bool
	fail bool
}

func (a *failOnceAnchor) Load(_ context.Context) (AnchorState, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cur, a.has, nil
}

func (a *failOnceAnchor) Save(_ context.Context, st AnchorState) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.fail {
		return errors.New("injected anchor IO error")
	}
	a.cur = st
	a.has = true
	return nil
}

// TestRound2_P1_01_02_04_08_09_10_11_AllResidualFixes 回归验证二轮全部 P1 剩余项。
func TestRound2_P1_01_02_04_08_09_10_11_AllResidualFixes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// P1-01: 已登记老节点（RequireExisting=true）DB 与外锚同失也拒绝静默空库初始化。
	if _, err := OpenLocalState(ctx, LocalStateConfig{
		Path:            filepath.Join(dir, "never-existed.db"),
		Anchor:          NewFileAnchor(filepath.Join(dir, "never-existed.anchor")),
		RequireExisting: true,
	}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P1-01 regression: RequireExisting=true must fail when both DB and anchor missing, got: %v", err)
	}

	// P1-02: 外锚保存失败叠加已取消 ctx，recovery_pending=1 仍须经独立上下文持久化，重启后保持阻断。
	p102Path := filepath.Join(dir, "p102.db")
	fa := &failOnceAnchor{}
	db102, err := OpenLocalState(ctx, LocalStateConfig{Path: p102Path, Anchor: fa})
	if err != nil {
		t.Fatalf("OpenLocalState p102: %v", err)
	}
	fa.fail = true
	if _, err := db102.KV("k").Put(ctx, "a", []byte("1")); err == nil {
		t.Fatal("expected Put to fail on anchor error")
	}
	if !db102.AdmissionClosed() {
		t.Fatal("P1-02 regression: admission should be closed after anchor save failure")
	}
	_ = db102.Close()
	fa.fail = false
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: p102Path, Anchor: fa}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P1-02 regression: recovery_pending=1 must persist across restart after anchor failure, got: %v", err)
	}

	// P1-04: ProjectionDB.Rebuild 期间并发 ApplyBatch 必须被 writeMu 串行化，绝不发生写入丢失。
	proj, err := OpenProjection(ctx, ProjectionConfig{
		Path: filepath.Join(dir, "p104-proj.db"),
		Migrations: []Migration{
			{Scope: "p", Version: 1, SQL: "CREATE TABLE p_log (k TEXT PRIMARY KEY);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenProjection p104: %v", err)
	}
	defer proj.Close()

	rebuildStarted := make(chan struct{})
	releaseRebuild := make(chan struct{})
	var rebuildErr, applyErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		rebuildErr = proj.Rebuild(ctx, func(tx *ProjectionTx) error {
			close(rebuildStarted)
			<-releaseRebuild
			_, err := tx.Exec(ctx, "INSERT INTO p_log (k) VALUES ('from-rebuild')")
			return err
		})
	}()
	<-rebuildStarted
	go func() {
		defer wg.Done()
		applyErr = proj.ApplyBatch(ctx, func(tx *ProjectionTx) error {
			_, err := tx.Exec(ctx, "INSERT INTO p_log (k) VALUES ('from-concurrent-apply')")
			return err
		})
	}()
	time.Sleep(25 * time.Millisecond)
	close(releaseRebuild)
	wg.Wait()
	if rebuildErr != nil || applyErr != nil {
		t.Fatalf("P1-04 concurrent rebuild/apply failed: rebuildErr=%v applyErr=%v", rebuildErr, applyErr)
	}
	// 两条记录必须都在新库中完整保留（ApplyBatch 未被 Rebuild swap 覆盖丢失）！
	var cnt int
	if err := proj.QueryRow(ctx, "SELECT COUNT(*) FROM p_log").Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("P1-04 regression: expected both rebuild and concurrent apply rows (count=2), got count=%d err=%v", cnt, err)
	}

	// P1-08: ClaimOutboxHead 排他租约阻断并发双领，避免双 worker 互踩发送代。
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(dir, "p108.db")})
	if err != nil {
		t.Fatalf("OpenLocalState p108: %v", err)
	}
	defer db.Close()
	if _, err := db.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-lease", []byte("d"), []byte("p")); err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}
	if _, gen1, err := db.ClaimOutboxHeadWithLease(ctx, "a1", "board://h/s/1", 5*time.Second); err != nil || gen1 != 1 {
		t.Fatalf("first ClaimOutboxHeadWithLease failed: gen=%d err=%v", gen1, err)
	}
	if _, _, err := db.ClaimOutboxHeadWithLease(ctx, "a1", "board://h/s/1", 5*time.Second); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: second ClaimOutboxHead during active lease must return ErrRevisionConflict, got: %v", err)
	}

	// P1-10: 老库升级场景（kv_rev 落后于既有 _localstore_kv 最大 rev）重新打开后，删除重建绝无 ABA。
	legacyPath := filepath.Join(dir, "legacy-kv.db")
	dbLeg, err := OpenLocalState(ctx, LocalStateConfig{Path: legacyPath})
	if err != nil {
		t.Fatalf("OpenLocalState legacy: %v", err)
	}
	rOld, err := dbLeg.KV("b").Create(ctx, "k1", []byte("v1"))
	if err != nil {
		t.Fatalf("Create legacy: %v", err)
	}
	// 人为把 _localstore_meta.kv_rev 改回 0，模拟旧版老库升级前的状态。
	_, _ = dbLeg.db.ExecContext(ctx, "UPDATE _localstore_meta SET kv_rev = 0 WHERE id = 1")
	_ = dbLeg.Close()

	dbUpgraded, err := OpenLocalState(ctx, LocalStateConfig{Path: legacyPath})
	if err != nil {
		t.Fatalf("Reopen legacy: %v", err)
	}
	defer dbUpgraded.Close()
	if err := dbUpgraded.KV("b").Delete(ctx, "k1", rOld); err != nil {
		t.Fatalf("Delete upgraded: %v", err)
	}
	rNew, err := dbUpgraded.KV("b").Create(ctx, "k1", []byte("v2"))
	if err != nil || rNew <= rOld {
		t.Fatalf("P1-10 regression: legacy DB upgrade recreated key rev=%d <= old=%d err=%v", rNew, rOld, err)
	}

	// P1-11: 无通配符字面量 "repo" 绝不误匹配 "repository"，且 SPIKVAdapter 溢出后立即清理底层订阅者。
	spiKV := db.AsSPIKVStore()
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	chLit, err := spiKV.Watch(wCtx, "lit", "repo")
	if err != nil {
		t.Fatalf("Watch literal: %v", err)
	}
	_, _ = spiKV.Put(ctx, "lit", "repository", []byte("must-not-match"))
	_, _ = spiKV.Put(ctx, "lit", "repo", []byte("exact-match"))
	select {
	case ev := <-chLit:
		if ev.Entry.Key != "repo" {
			t.Fatalf("P1-11 regression: literal pattern 'repo' matched %q", ev.Entry.Key)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for exact literal match")
	}

	// SPIKVAdapter 溢出退出后底层 watcher 数量必须回落清理（无长期残留泄漏）。
	overflowCh, err := spiKV.Watch(wCtx, "leak", ">")
	if err != nil {
		t.Fatalf("Watch leak: %v", err)
	}
	for i := 0; i < 160; i++ {
		_, _ = spiKV.Put(ctx, "leak", fmt.Sprintf("k.%d", i), []byte("v"))
	}
	// 等待转发协程检测到 OVERFLOW 关闭 overflowCh 并完成 defer subCancel() 清理。
	deadline := time.Now().Add(2 * time.Second)
	closed := false
	for time.Now().Before(deadline) {
		select {
		case _, ok := <-overflowCh:
			if !ok {
				closed = true
			}
		default:
			time.Sleep(5 * time.Millisecond)
		}
		if closed {
			break
		}
	}
	if !closed {
		t.Fatal("P1-11 regression: SPIKVAdapter watch channel did not close on overflow")
	}
	time.Sleep(30 * time.Millisecond)
	db.watchMu.Lock()
	remaining := len(db.watchers["leak"])
	db.watchMu.Unlock()
	if remaining != 0 {
		t.Fatalf("P1-11 regression: leaked %d underlying watchers after SPIKVAdapter overflow close", remaining)
	}
}

// =========================================================================
// 三轮红队终审（#102）全量阻断项与新回归复现验证
// =========================================================================

// TestRound3_R3_P1_01_ReconcileClearsAnchorRecoveryAndNormalReopenSucceeds 回归验证 R3-P1-01：
// 恢复 -> 恢复期 STOP -> 成功对账 -> 关闭 -> 正常重启必须成功开放准入；且 FileAnchor 禁止未推进版本就清除 RecoveryPending。
func TestRound3_R3_P1_01_ReconcileClearsAnchorRecoveryAndNormalReopenSucceeds(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:s1", "stop-1"); err != nil {
		t.Fatalf("TriggerStop: %v", err)
	}
	_ = db.Close()

	// 恢复旧备份并以 RestoreMode 打开
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	// 验证外锚处于 RecoveryPending=true，且未同时推进三项版本时 FileAnchor.Save 拒清标记。
	curAnchor, ok, err := anchor.Load(ctx)
	if err != nil || !ok || !curAnchor.RecoveryPending {
		t.Fatalf("expected anchor RecoveryPending=true in RestoreMode, got %+v ok=%v err=%v", curAnchor, ok, err)
	}
	badClear := curAnchor
	badClear.RecoveryPending = false
	if err := anchor.Save(ctx, badClear); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("R3-P1-01 regression: clearing RecoveryPending without advancing versions must fail, got: %v", err)
	}

	// 成功对账必须清除外锚 RecoveryPending。
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       1,
		MinAuthEpoch:       1,
		ControlGrantRev:    5,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "swarm:s1", StopEpoch: 1, DesiredState: "stopped", Reason: "reconciled"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}
	afterAnchor, _, err := anchor.Load(ctx)
	if err != nil || afterAnchor.RecoveryPending {
		t.Fatalf("R3-P1-01 regression: anchor RecoveryPending must be false after successful reconcile, got %+v err=%v", afterAnchor, err)
	}
	_ = restored.Close()

	// 关键闭环：关闭后普通重启（RestoreMode=false）必须正常开放准入！
	reopened, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("R3-P1-01 regression: normal reopen after successful reconcile failed: %v", err)
	}
	defer reopened.Close()
	if reopened.AdmissionClosed() {
		t.Fatal("R3-P1-01 regression: admission should be open after normal reopen")
	}
	if _, err := reopened.KV("post").Create(ctx, "ok", []byte("yes")); err != nil {
		t.Fatalf("KV Create after normal reopen failed: %v", err)
	}
}

// TestRound3_P0_01_RestoreStopCannotBeOverwrittenByHigherHistoricalRunning 回归验证三轮 P0-01：
// 恢复前历史最高为 running@3，恢复早期备份后触发紧急 STOP，对账传入历史 running@3 绝不可覆盖本轮恢复期新 STOP！
func TestRound3_P0_01_RestoreStopCannotBeOverwrittenByHigherHistoricalRunning(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "backup-empty.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	// 推进至 running@3
	for i := 1; i <= 3; i++ {
		if _, err := db.TriggerStop(ctx, "agent:a1", fmt.Sprintf("stop-%d", i)); err != nil {
			t.Fatalf("TriggerStop %d: %v", i, err)
		}
	}
	if err := db.ClearStop(ctx, "agent:a1", 3); err != nil {
		t.Fatalf("ClearStop 3: %v", err)
	}
	_ = db.Close()

	// 恢复首次 STOP 前的旧备份，期间触发新 STOP
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	defer restored.Close()

	st, err := restored.TriggerStop(ctx, "agent:a1", "emergency stop during restore")
	if err != nil {
		t.Fatalf("TriggerStop during restore: %v", err)
	}
	if st.StopEpoch <= 3 {
		t.Fatalf("P0-01 regression: restore-mode STOP must allocate epoch > anchor.MinStopEpoch(3), got %d", st.StopEpoch)
	}

	// 使用历史视图 running@3 + 新授权代 10 对账：绝不可覆盖本轮恢复期新 STOP！
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "swarm:s1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "agent:a1", StopEpoch: 3, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}

	// 尝试派发给 agent:a1 必须被硬拒 ErrStopped，PendingDispatches == 0！
	err = restored.BeginDispatch(ctx, DispatchRecord{
		CardID:            "c-p001",
		CardRev:           1,
		OpKey:             "op-p001",
		ScopeKey:          "agent:a1",
		ExpectedStopEpoch: st.StopEpoch,
		AdditionalScopes: []ScopeStopCheck{
			{ScopeKey: "node:n1", ExpectedStopEpoch: 3},
			{ScopeKey: "swarm:s1", ExpectedStopEpoch: 3},
		},
		RequestKeyJSON: []byte("{}"),
	})
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-01 regression: agent:a1 stopped during restore must remain blocked after reconcile, got: %v", err)
	}
	if pending, _ := restored.ListPendingDispatches(ctx); len(pending) != 0 {
		t.Fatalf("P0-01 regression: expected 0 pending dispatches, got %d", len(pending))
	}
}

// TestRound3_P0_02_ZeroFloorMissingScopeAndFullOutboxTupleWhitelist 回归验证三轮 P0-02：
// 1. 停止下限为 0 时，恢复对账遗漏的作用域仍必须失败关闭拒绝派发；
// 2. Outbox 白名单强制校验完整 (author_agent, target_scope, op_id, intent_digest)，禁止裸 op_id 误放行。
func TestRound3_P0_02_ZeroFloorMissingScopeAndFullOutboxTupleWhitelist(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak-zero-stop.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	e1, err := db.EnqueueOutbox(ctx, "agent-a", "board://h/s1/1", "shared-op", []byte("digest-a"), []byte("p-a"))
	if err != nil {
		t.Fatalf("EnqueueOutbox 1: %v", err)
	}
	e2, err := db.EnqueueOutbox(ctx, "agent-b", "board://h/s2/1", "shared-op", []byte("digest-b"), []byte("p-b"))
	if err != nil {
		t.Fatalf("EnqueueOutbox 2: %v", err)
	}
	// 无任何 STOP（stop_epoch=0）时热备
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	// 备份后 e2 已在权威端 ACCEPTED
	if err := db.MarkOutboxAccepted(ctx, e2.Seq, "board://h/s2/1/9"); err != nil {
		t.Fatalf("MarkOutboxAccepted: %v", err)
	}
	_ = db.Close()

	// 恢复旧备份（MinStopEpoch=0），仅核验 e1 的完整四元组（即使传入旧 VerifiedOpIDs=["shared-op"] 也不得误放 e2）
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	defer restored.Close()

	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       0,
		MinAuthEpoch:       1,
		ControlGrantRev:    5,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n1", StopEpoch: 0, DesiredState: "running"},
		},
		VerifiedOpIDs: []string{"shared-op"}, // 旧裸字段绝不可放行 e2
		VerifiedOps: []VerifiedOutboxOp{
			{AuthorAgent: "agent-a", TargetScope: "board://h/s1/1", OpID: "shared-op", IntentDigest: []byte("digest-a")},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}

	// 1. 停止下限为 0，遗漏作用域 agent:unlisted 企图用 ExpectedStopEpoch=0 派发必须报 ErrStopped！
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-zero", CardRev: 1, OpKey: "op-z", ScopeKey: "agent:unlisted", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-02 regression: missing scope under zero stop floor must fail closed with ErrStopped, got: %v", err)
	}

	// 2. e1（完整四元组匹配）保持 PENDING 可领取；e2（仅共享裸 op_id）必须暂停为 UNKNOWN！
	head1, err := restored.PeekOutboxHead(ctx, "agent-a", "board://h/s1/1")
	if err != nil || head1.Seq != e1.Seq || head1.Status != OutboxPending {
		t.Fatalf("expected verified e1 PENDING, got %+v err=%v", head1, err)
	}
	head2, err := restored.PeekOutboxHead(ctx, "agent-b", "board://h/s2/1")
	if !errors.Is(err, ErrOutboxBlocked) || head2.Seq != e2.Seq || head2.Status != OutboxUnknown {
		t.Fatalf("P0-02 regression: e2 sharing bare op_id must be paused UNKNOWN, got %+v err=%v", head2, err)
	}
}

// TestRound3_P0_03_ControlTxReturningAdvancesCommitSeqAndReadTxRejectsReturning 回归验证三轮 P0-03：
// ControlTx 通过 QueryRow(... RETURNING ...) 写库必须推进 commit_seq 与外锚，ReadTx 必须拒绝 RETURNING 写语句。
func TestRound3_P0_03_ControlTxReturningAdvancesCommitSeqAndReadTxRejectsReturning(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak-pending.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path:   dbPath,
		Anchor: anchor,
		Migrations: []Migration{
			{Scope: "runtime", Version: 1, SQL: "CREATE TABLE runtime_ops (id TEXT PRIMARY KEY, status TEXT NOT NULL);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	sc, _ := db.Scope("runtime")
	if err := sc.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO runtime_ops (id, status) VALUES ('op1', 'PENDING')")
		return err
	}); err != nil {
		t.Fatalf("insert op1: %v", err)
	}

	// ReadTx 必须拒绝 UPDATE ... RETURNING！
	if err := sc.ReadTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.QueryRow(ctx, "UPDATE runtime_ops SET status = 'HACK' WHERE id = 'op1' RETURNING status")
		return err
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("P0-03 regression: ReadTx must reject UPDATE RETURNING with ErrScopeViolation, got: %v", err)
	}

	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	beforeAnchor, _, _ := anchor.Load(ctx)

	// ControlTx 仅用 QueryRow + UPDATE ... RETURNING 修改状态（未调用 Exec）
	var newStatus string
	if err := sc.ControlTx(ctx, func(tx *ScopedTx) error {
		row, err := tx.QueryRow(ctx, "UPDATE runtime_ops SET status = 'ACCEPTED' WHERE id = 'op1' RETURNING status")
		if err != nil {
			return err
		}
		return row.Scan(&newStatus)
	}); err != nil || newStatus != "ACCEPTED" {
		t.Fatalf("ControlTx UPDATE RETURNING failed: status=%q err=%v", newStatus, err)
	}
	afterAnchor, _, _ := anchor.Load(ctx)
	if afterAnchor.CommitSeq <= beforeAnchor.CommitSeq {
		t.Fatalf("P0-03 regression: ControlTx QueryRow RETURNING did not advance commit_seq: before=%d after=%d", beforeAnchor.CommitSeq, afterAnchor.CommitSeq)
	}
	_ = db.Close()

	// 回滚旧 PENDING 快照必须被拦截！
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: stale backup before ControlTx RETURNING write must be rejected, got: %v", err)
	}
}

// TestRound3_P0_04_CrossHandlePersistedControlGenInvalidatesStaleHandle 回归验证三轮 P0-04：
// 同库句柄 A 执行 CloseAdmission + ReconcileAndOpenAdmission 推进 control_gen(1->3) 后，句柄 B 使用旧控制代 1 派发必被拒绝！
func TestRound3_P0_04_CrossHandlePersistedControlGenInvalidatesStaleHandle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "shared.db")

	handleA, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenLocalState A: %v", err)
	}
	defer handleA.Close()

	handleB, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenLocalState B: %v", err)
	}
	defer handleB.Close()

	oldGenB := handleB.ControlGeneration()
	if oldGenB != 1 {
		t.Fatalf("expected initial control_gen=1, got %d", oldGenB)
	}

	// 句柄 A 关闸并推进控制代重新开闸（1 -> 2 -> 5）
	handleA.CloseAdmission()
	if _, err := handleA.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       0,
		MinAuthEpoch:       1,
		ControlGrantRev:    5,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a1", StopEpoch: 0, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission on A: %v", err)
	}

	// 句柄 B 仍持旧控制代 1 发起派发：必须因持久化 _localstore_meta.control_gen=5 != 1 而被拒！
	err = handleB.BeginDispatch(ctx, DispatchRecord{
		CardID:             "c-stale-handle",
		CardRev:            1,
		OpKey:              "op-sh",
		ScopeKey:           "agent:a1",
		ExpectedStopEpoch:  0,
		ExpectedControlGen: oldGenB,
		RequestKeyJSON:     []byte("{}"),
	})
	if !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("P0-04 regression: Handle B with stale control_gen=1 must fail with ErrAdmissionClosed, got: %v", err)
	}
	if pending, _ := handleA.ListPendingDispatches(ctx); len(pending) != 0 {
		t.Fatalf("P0-04 regression: expected 0 pending dispatches, got %d", len(pending))
	}
}

// TestRound3_P0_06_CTEScopeIsolationSchemaQualifierAndMigrationOwnership 回归验证三轮 P0-06：
// 覆盖 WITH 遮蔽他模块表、main. 限定绕过 CTE、子查询 CTE 泄漏到外层、多语句注入及未登记物理表拒绝。
func TestRound3_P0_06_CTEScopeIsolationSchemaQualifierAndMigrationOwnership(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "iso3.db")

	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: dbPath,
		Migrations: []Migration{
			{Scope: "one", Version: 1, SQL: "CREATE TABLE one_items (id TEXT PRIMARY KEY);"},
			{Scope: "two", Version: 1, SQL: "CREATE TABLE two_items (id TEXT PRIMARY KEY);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	scOne, _ := db.Scope("one")
	scTwo, _ := db.Scope("two")
	_ = scOne.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO one_items (id) VALUES ('a')")
		return err
	})
	_ = scTwo.InTx(ctx, func(tx *ScopedTx) error {
		_, err := tx.Exec(ctx, "INSERT INTO two_items (id) VALUES ('secret')")
		return err
	})

	// 合法作用域内 CTE 仍可正常执行。
	if err := scOne.ReadTx(ctx, func(tx *ScopedTx) error {
		rows, err := tx.Query(ctx, "WITH local_cte AS (SELECT id FROM one_items) SELECT id FROM local_cte")
		if err != nil {
			return err
		}
		return rows.Close()
	}); err != nil {
		t.Fatalf("valid scoped CTE should succeed, got: %v", err)
	}

	// 全部三轮 P0-06 绕过载荷必须硬拒 ErrScopeViolation！
	attacks := []string{
		"WITH two_items AS (SELECT 'x' AS id) SELECT id FROM main.two_items",
		"WITH two_items AS (SELECT 'x' AS id) SELECT id FROM two_items",
		"SELECT id FROM (WITH leaked AS (SELECT id FROM one_items) SELECT id FROM leaked) s JOIN leaked ON s.id = leaked.id",
		"WITH c AS (SELECT id FROM one_items) SELECT id FROM c; SELECT id FROM two_items",
		"SELECT id FROM one_unregistered_phantom",
		"SELECT id FROM temp.one_items",
	}
	for _, q := range attacks {
		err := scOne.ReadTx(ctx, func(tx *ScopedTx) error {
			_, err := tx.Query(ctx, q)
			return err
		})
		if !errors.Is(err, ErrScopeViolation) {
			t.Fatalf("P0-06 regression: query %q must fail with ErrScopeViolation, got: %v", q, err)
		}
	}
	_ = db.Close()

	// 迁移共享物理表归属表：对既有库再注册迁移试图抢占/视图引用 two_items 必须在启动期拦截。
	if _, err := OpenLocalState(ctx, LocalStateConfig{
		Path: dbPath,
		Migrations: []Migration{
			{Scope: "one", Version: 2, SQL: "CREATE VIEW one_leak AS WITH two_items AS (SELECT 'x' AS id) SELECT id FROM main.two_items;"},
		},
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("P0-06 regression: migration referencing main.two_items via CTE shadow must fail, got: %v", err)
	}
}

// TestRound3_P1_02_08_09_10_11_AllResiduals 回归验证三轮全部剩余 P1（P1-02/08/09/10/11）。
func TestRound3_P1_02_08_09_10_11_AllResiduals(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// P1-02：外锚发布失败时在 tx.Commit 前回滚 DB（无“DB 已提交 STOP 但外锚未更新”分裂窗口），并关闭准入持久化 recovery_pending=1。
	fa := &failOnceAnchor{}
	p102Path := filepath.Join(dir, "p102-precommit.db")
	db102, err := OpenLocalState(ctx, LocalStateConfig{Path: p102Path, Anchor: fa})
	if err != nil {
		t.Fatalf("OpenLocalState p102: %v", err)
	}
	fa.fail = true
	if _, err := db102.TriggerStop(ctx, "swarm:s-fail", "must rollback on anchor fail"); err == nil {
		t.Fatal("expected TriggerStop to fail when anchor save fails")
	}
	// DB 未提交该 STOP（与外锚一致）且准入已关闭
	if _, exists, _ := db102.GetStopState(ctx, "swarm:s-fail"); exists {
		t.Fatal("P1-02 regression: STOP committed to DB despite anchor failure")
	}
	if !db102.AdmissionClosed() {
		t.Fatal("P1-02 regression: admission must close on anchor failure")
	}
	_ = db102.Close()

	// P1-08：已领取 Outbox（attempt_gen 1->2）禁止旧无代次 MarkOutboxRejected 覆盖终态，代 2 合法确认必须成功。
	db108, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(dir, "p108-gen.db")})
	if err != nil {
		t.Fatalf("OpenLocalState p108: %v", err)
	}
	defer db108.Close()
	ob, _ := db108.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-gen", []byte("d"), []byte("p"))
	_, gen1, err := db108.ClaimOutboxHeadWithLease(ctx, "a1", "board://h/s/1", 10*time.Millisecond)
	if err != nil || gen1 != 1 {
		t.Fatalf("claim gen1: gen=%d err=%v", gen1, err)
	}
	time.Sleep(20 * time.Millisecond)
	_, gen2, err := db108.ClaimOutboxHeadWithLease(ctx, "a1", "board://h/s/1", 5*time.Second)
	if err != nil || gen2 != 2 {
		t.Fatalf("claim gen2: gen=%d err=%v", gen2, err)
	}
	if err := db108.MarkOutboxRejected(ctx, ob.Seq, "stale-worker-unversioned"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: unversioned MarkOutboxRejected must be rejected on claimed item, got: %v", err)
	}
	if err := db108.MarkOutboxAcceptedGen(ctx, ob.Seq, gen2, "board://h/s/1/5"); err != nil {
		t.Fatalf("P1-08 regression: valid gen2 ACK should succeed, got: %v", err)
	}

	// P1-09：老库缺少 is_filtered 列升级后，历史未知完整性检查点自动标 is_filtered=1，严禁直接通过普通 CheckReadBarrier。
	legProjPath := filepath.Join(dir, "legacy-proj.db")
	rawProjDB, err := openSQLite(legProjPath, defaultBusyTimeout, false)
	if err != nil {
		t.Fatalf("open raw legacy proj: %v", err)
	}
	_, err = rawProjDB.ExecContext(ctx, `
CREATE TABLE _projection_checkpoints (
	stream_key TEXT PRIMARY KEY,
	last_seq INTEGER NOT NULL,
	last_event_digest BLOB NOT NULL,
	updated_at INTEGER NOT NULL
);
INSERT INTO _projection_checkpoints (stream_key, last_seq, last_event_digest, updated_at)
VALUES ('s-legacy', 3, X'0102', 1);`)
	_ = rawProjDB.Close()
	if err != nil {
		t.Fatalf("seed legacy proj: %v", err)
	}
	upgProj, err := OpenProjection(ctx, ProjectionConfig{Path: legProjPath})
	if err != nil {
		t.Fatalf("OpenProjection legacy upgrade: %v", err)
	}
	defer upgProj.Close()
	if err := upgProj.CheckReadBarrier(ctx, "s-legacy", 2); !errors.Is(err, ErrProjectionLagging) {
		t.Fatalf("P1-09 regression: upgraded legacy checkpoint of unknown completeness must not pass CheckReadBarrier, got: %v", err)
	}

	// P1-10：老库缺少 kv_rev 列且升级前建 rev=1 并删除，升级后重建必得 rev > 1，旧 rev=1 CAS 必失败。
	legKVPath := filepath.Join(dir, "legacy-kv-del.db")
	dbKV, err := OpenLocalState(ctx, LocalStateConfig{Path: legKVPath})
	if err != nil {
		t.Fatalf("OpenLocalState legKV: %v", err)
	}
	_ = dbKV.Close()
	rawKV, err := openSQLite(legKVPath, defaultBusyTimeout, true)
	if err != nil {
		t.Fatalf("open raw legacy kv: %v", err)
	}
	// 构造不含 kv_rev 列的老版 _localstore_meta（模拟升级前曾创建 rev=1 又被删除，此时 _localstore_kv 为空）
	_, err = rawKV.ExecContext(ctx, `
DROP TABLE _localstore_meta;
CREATE TABLE _localstore_meta (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	state_generation INTEGER NOT NULL,
	max_stop_epoch INTEGER NOT NULL,
	min_auth_epoch INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);
INSERT INTO _localstore_meta (id, state_generation, max_stop_epoch, min_auth_epoch, updated_at)
VALUES (1, 2, 0, 0, 1);`)
	_ = rawKV.Close()
	if err != nil {
		t.Fatalf("seed legacy kv meta: %v", err)
	}
	upgKV, err := OpenLocalState(ctx, LocalStateConfig{Path: legKVPath})
	if err != nil {
		t.Fatalf("OpenLocalState upgraded kv: %v", err)
	}
	defer upgKV.Close()
	revAfter, err := upgKV.KV("b").Create(ctx, "deleted-before-upgrade", []byte("new"))
	if err != nil || revAfter <= 1 {
		t.Fatalf("P1-10 regression: recreated key after legacy upgrade must have rev > 1, got rev=%d err=%v", revAfter, err)
	}
	if _, err := upgKV.KV("b").Update(ctx, "deleted-before-upgrade", []byte("stale-cas"), 1); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-10 regression: stale rev=1 CAS must fail after legacy upgrade, got: %v", err)
	}

	// P1-11：非法非末尾 '>' 或局部通配模式必须被 Watch 拒收且 matchWatchPattern 返回 false。
	spiKV := db108.AsSPIKVStore()
	for _, badPat := range []string{">.foo", "a.>.b", "repo.*x", "a..b", "owner/*/"} {
		if _, err := spiKV.Watch(ctx, "b", badPat); err == nil {
			t.Fatalf("P1-11 regression: illegal watch pattern %q must be rejected", badPat)
		}
		if matchWatchPattern(badPat, "a.x.b") {
			t.Fatalf("P1-11 regression: matchWatchPattern(%q, ...) must return false", badPat)
		}
	}
}

// =========================================================================
// 四轮红队终审（#120）全量阻断项与边界反例回归验证
// =========================================================================

// TestRound4_P0_01_InterruptedRestoreReplaysAnchorRecoveryStops 回归验证四轮 P0-01：
// 第一次恢复触发紧急 STOP@4 后，未完成对账中断并重新铺回同一旧备份，再以历史 running@3 对账，agent:a1 必须仍为 stopped@4 且拒绝派发！
func TestRound4_P0_01_InterruptedRestoreReplaysAnchorRecoveryStops(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak-initial.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := db.TriggerStop(ctx, "agent:a1", "stop"); err != nil {
			t.Fatalf("TriggerStop %d: %v", i, err)
		}
	}
	if err := db.ClearStop(ctx, "agent:a1", 3); err != nil {
		t.Fatalf("ClearStop 3: %v", err)
	}
	_ = db.Close()

	// 第一次恢复：铺旧备份、触发紧急 STOP@4 后直接中断关闭（未对账）
	restoreBackup := func() {
		for _, s := range []string{"-wal", "-shm"} {
			_ = os.Remove(dbPath + s)
		}
		raw, _ := os.ReadFile(bakPath)
		_ = os.WriteFile(dbPath, raw, 0o600)
	}
	restoreBackup()
	r1, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("first RestoreMode open: %v", err)
	}
	st4, err := r1.TriggerStop(ctx, "agent:a1", "emergency during interrupted restore")
	if err != nil || st4.StopEpoch != 4 {
		t.Fatalf("expected stopped@4, got %+v err=%v", st4, err)
	}
	_ = r1.Close()

	// 第二次恢复：重新铺回同一份旧备份（旧库里毫无 stopped@4 痕迹），仅靠外锚 RecoveryStops 恢复！
	restoreBackup()
	r2, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("second RestoreMode open: %v", err)
	}
	defer r2.Close()

	if _, err := r2.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       2,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "swarm:s1", StopEpoch: 3, DesiredState: "running"},
			{ScopeKey: "agent:a1", StopEpoch: 3, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission: %v", err)
	}

	// 验证 agent:a1 仍为 stopped@4，三级作用域派发必须报 ErrStopped！
	stAfter, ok, err := r2.GetStopState(ctx, "agent:a1")
	if err != nil || !ok || stAfter.DesiredState != "stopped" || stAfter.StopEpoch < 4 {
		t.Fatalf("P0-01 regression: expected agent:a1 stopped@>=4 after interrupted restore, got %+v ok=%v err=%v", stAfter, ok, err)
	}
	err = r2.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-r4-p001", CardRev: 1, OpKey: "op-r4-p001", ScopeKey: "agent:a1", ExpectedStopEpoch: 3,
		AdditionalScopes: []ScopeStopCheck{{ScopeKey: "node:n1", ExpectedStopEpoch: 3}, {ScopeKey: "swarm:s1", ExpectedStopEpoch: 3}},
		RequestKeyJSON:   []byte("{}"),
	})
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-01 regression: agent:a1 must remain ErrStopped after interrupted restore, got: %v", err)
	}
}

// TestRound4_P0_02_StaleAuthoritySnapshotAndReasonCollisionBlocked 回归验证四轮 P0-02：
// 1. 落后于外锚 MinStop/MinAuth 的旧权威快照对账（如 MinStop=1, MinAuth=1 落后于 2/8）必须被拒；
// 2. 真实 STOP 的 reason 恰好等于内部占位串 "unverified_after_restore" 时，绝不可被同代历史 running 覆盖。
func TestRound4_P0_02_StaleAuthoritySnapshotAndReasonCollisionBlocked(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	// 故意使用与内部冻结占位串相同的 reason 触发真实 STOP@1，然后备份；再推进至 stopped@2 与 auth_epoch=8。
	if _, err := db.TriggerStop(ctx, "agent:collision", "unverified_after_restore"); err != nil {
		t.Fatalf("TriggerStop collision: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "agent:a1", "stop-1"); err != nil {
		t.Fatalf("TriggerStop a1 1: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "agent:a1", "stop-2"); err != nil {
		t.Fatalf("TriggerStop a1 2: %v", err)
	}
	if err := db.AdvanceAuthEpoch(ctx, 8); err != nil {
		t.Fatalf("AdvanceAuthEpoch 8: %v", err)
	}
	_ = db.Close()

	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	defer restored.Close()

	// 1. 旧权威快照（MinStop=1 < 2, MinAuth=1 < 8）企图用 running@1 开闸必须报 ErrRevisionConflict！
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       1,
		MinAuthEpoch:       1,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a1", StopEpoch: 1, DesiredState: "running"},
		},
	}); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P0-02 regression: stale snapshot (MinStop=1,MinAuth=1 < 2/8) must fail with ErrRevisionConflict, got: %v", err)
	}

	// 2. 使用新鲜全局水位（MinStop=2, MinAuth=8）对账，但试图用同代 running@1 覆盖 reason=="unverified_after_restore" 的真实 STOP：绝不可解停！
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       2,
		MinAuthEpoch:       8,
		ControlGrantRev:    11,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:collision", StopEpoch: 1, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("fresh ReconcileAndOpenAdmission: %v", err)
	}
	if err := restored.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-col", CardRev: 1, OpKey: "op-col", ScopeKey: "agent:collision", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-02 regression: real STOP whose reason equals placeholder must not be cleared by same-epoch running, got: %v", err)
	}
}

// TestRound4_P0_03_SameAnchorForkAndConcurrentOpenBlocked 回归验证四轮 P0-03：
// 1. 同一 FileAnchor 下第二个活跃副本在 OpenLocalState 阶段即被独占写者锁拦截；
// 2. 即使使用无独占锁的自定义外锚，滞后分叉副本在写入或 AuthorizeOutboundAction 时也必被 ParentCommitSeq / DBInstanceID 原子拦截！
func TestRound4_P0_03_SameAnchorForkAndConcurrentOpenBlocked(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pathA := filepath.Join(dir, "copy-a.db")
	pathB := filepath.Join(dir, "copy-b.db")
	fileAnchor := NewFileAnchor(filepath.Join(dir, "shared.anchor"))
	// 包装为不实现 ExclusiveOwnerAnchor 的普通 GenerationAnchor，专门验证底层 ParentCommitSeq CAS 防分叉。
	casAnchor := &casOnlyAnchor{inner: fileAnchor}

	dbA, err := OpenLocalState(ctx, LocalStateConfig{Path: pathA, Anchor: casAnchor})
	if err != nil {
		t.Fatalf("OpenLocalState A: %v", err)
	}
	ob, err := dbA.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-fork", []byte("d1"), []byte("p1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox: %v", err)
	}
	// 备份至 copy-b.db（此时两者均在 commit_seq=2 且 op-fork=PENDING）
	if _, err := dbA.Backup(ctx, pathB); err != nil {
		t.Fatalf("Backup to B: %v", err)
	}
	// 副本 B 在同一时刻打开（两者处于相同 commit_seq=2）
	dbB, err := OpenLocalState(ctx, LocalStateConfig{Path: pathB, Anchor: casAnchor})
	if err != nil {
		t.Fatalf("OpenLocalState B: %v", err)
	}
	defer dbB.Close()

	// 副本 A 将 op-fork 推进为 ACCEPTED（外锚 commit_seq: 2 -> 3）
	if err := dbA.MarkOutboxAccepted(ctx, ob.Seq, "board://h/s/1/1"); err != nil {
		t.Fatalf("A MarkOutboxAccepted: %v", err)
	}
	_ = dbA.Close()

	// 副本 B 试图在本地仍为 PENDING 的分叉副本上领取 op-fork（尝试 2 -> 3）：必须被外锚 ParentCommitSeq 原子拦截！
	if _, _, err := dbB.ClaimOutboxHead(ctx, "a1", "board://h/s/1"); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: forked copy B must be rejected by ParentCommitSeq CAS, got: %v", err)
	}
	// 且副本 B 必须已关闸并持久化 recovery_pending=1，重新打开副本 B 同样被拒！
	_ = dbB.Close()
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: pathB, Anchor: casAnchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: reopening forked copy B must fail with LOCAL_STATE_LOST/RECOVERY_REQUIRED, got: %v", err)
	}
}

type casOnlyAnchor struct {
	inner *FileAnchor
}

func (c *casOnlyAnchor) Load(ctx context.Context) (AnchorState, bool, error) { return c.inner.Load(ctx) }
func (c *casOnlyAnchor) Save(ctx context.Context, st AnchorState) error      { return c.inner.Save(ctx, st) }

// TestRound4_P0_04_PersistedAdmissionClosedBlocksHandleBRetry 回归验证四轮 P0-04：
// 句柄 A 关闸后未重新开放准入，句柄 B 即使第一次失败刷新 control_gen 后再次重试，也必须因持久化 admission_closed=1 继续被拒！
func TestRound4_P0_04_PersistedAdmissionClosedBlocksHandleBRetry(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "shared-p004.db")

	handleA, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath})
	if err != nil {
		t.Fatalf("Open A: %v", err)
	}
	defer handleA.Close()

	handleB, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath})
	if err != nil {
		t.Fatalf("Open B: %v", err)
	}
	defer handleB.Close()

	// 句柄 A 关闸（未重新开放）
	if err := handleA.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("CloseAdmissionErr on A: %v", err)
	}

	// 句柄 B 第一次尝试失败
	if err := handleB.BeginDispatch(ctx, DispatchRecord{
		CardID: "c1", CardRev: 1, OpKey: "op1", ScopeKey: "agent:a1", RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("expected first attempt on B to fail with ErrAdmissionClosed, got: %v", err)
	}
	// 句柄 B 用刷新后的 control_gen 再次重试（A 从未重开！）：必须仍然被拒 ErrAdmissionClosed！
	if err := handleB.BeginDispatch(ctx, DispatchRecord{
		CardID: "c2", CardRev: 1, OpKey: "op2", ScopeKey: "agent:a1", ExpectedControlGen: handleB.ControlGeneration(), RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrAdmissionClosed) {
		t.Fatalf("P0-04 regression: Handle B retry after refreshing control_gen while closed must fail with ErrAdmissionClosed, got: %v", err)
	}
}

// TestRound4_P0_06_CompoundFromAndForeignKeyReferencesBlocked 回归验证四轮 P0-06：
// 覆盖复合 FROM（JOIN ... ON ... , foreign_table / NOT INDEXED , foreign_table）与迁移外键 REFERENCES foreign_table。
func TestRound4_P0_06_CompoundFromAndForeignKeyReferencesBlocked(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. 迁移外键 REFERENCES 他模块表必须拒收 ErrScopeViolation！
	if _, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(dir, "fk-bad.db"),
		Migrations: []Migration{
			{Scope: "two", Version: 1, SQL: "CREATE TABLE two_items (id TEXT PRIMARY KEY);"},
			{Scope: "one", Version: 1, SQL: "CREATE TABLE one_child (id TEXT PRIMARY KEY, pid TEXT REFERENCES two_items(id));"},
		},
	}); !errors.Is(err, ErrScopeViolation) {
		t.Fatalf("P0-06 regression: migration foreign key REFERENCES two_items must fail with ErrScopeViolation, got: %v", err)
	}

	// 2. 复合表源中的额外非所属表必须全部拒收 ErrScopeViolation！
	db, err := OpenLocalState(ctx, LocalStateConfig{
		Path: filepath.Join(dir, "compound.db"),
		Migrations: []Migration{
			{Scope: "one", Version: 1, SQL: "CREATE TABLE one_a (id TEXT PRIMARY KEY); CREATE TABLE one_b (id TEXT PRIMARY KEY);"},
			{Scope: "two", Version: 1, SQL: "CREATE TABLE two_secret (id TEXT PRIMARY KEY);"},
		},
	})
	if err != nil {
		t.Fatalf("OpenLocalState compound: %v", err)
	}
	defer db.Close()

	scOne, _ := db.Scope("one")
	compoundAttacks := []string{
		"SELECT one_a.id FROM one_a JOIN one_b ON one_a.id = one_b.id, two_secret",
		"SELECT one_a.id FROM one_a INNER JOIN one_b USING (id), two_secret",
		"SELECT one_a.id FROM one_a NOT INDEXED, two_secret",
		"SELECT one_a.id FROM (one_a JOIN one_b ON one_a.id = one_b.id, two_secret)",
	}
	for _, q := range compoundAttacks {
		err := scOne.ReadTx(ctx, func(tx *ScopedTx) error {
			_, err := tx.Query(ctx, q)
			return err
		})
		if !errors.Is(err, ErrScopeViolation) {
			t.Fatalf("P0-06 regression: compound FROM attack %q must fail with ErrScopeViolation, got: %v", q, err)
		}
	}
}

// TestRound4_P1_08_09_10_11_AllResiduals 回归验证四轮全部 P1 剩余项（P1-08/09/10/11）。
func TestRound4_P1_08_09_10_11_AllResiduals(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// P1-08：恢复后新操作即使复用 seq=1，attempt_gen 单调跃升 + ClaimToken 强绑定操作身份，旧 ACK 绝不可污染新操作！
	p108Path := filepath.Join(dir, "p108.db")
	p108Bak := filepath.Join(dir, "p108-empty.db")
	p108Anchor := NewFileAnchor(filepath.Join(dir, "p108.anchor"))
	db108, err := OpenLocalState(ctx, LocalStateConfig{Path: p108Path, Anchor: p108Anchor})
	if err != nil {
		t.Fatalf("Open p108: %v", err)
	}
	_, _ = db108.Backup(ctx, p108Bak)
	_, _ = db108.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-old", []byte("d-old"), []byte("p-old"))
	_, oldTok, err := db108.ClaimOutboxHeadToken(ctx, "a1", "board://h/s/1", 5*time.Second)
	if err != nil || oldTok.Seq != 1 || oldTok.AttemptGen != 1 {
		t.Fatalf("claim old token: %+v err=%v", oldTok, err)
	}
	_ = db108.Close()

	// 恢复空备份并对账
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(p108Path + s)
	}
	raw, _ := os.ReadFile(p108Bak)
	_ = os.WriteFile(p108Path, raw, 0o600)
	rec108, err := OpenLocalState(ctx, LocalStateConfig{Path: p108Path, Anchor: p108Anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("Restore p108: %v", err)
	}
	defer rec108.Close()
	if _, err := rec108.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch: 0, MinAuthEpoch: 1, ControlGrantRev: 5, PendingOpsVerified: true,
	}); err != nil {
		t.Fatalf("Reconcile p108: %v", err)
	}
	// 新操作入队（复用 seq=1）并领取：attempt_gen 必须 > 1，旧代 1 与旧 Token 均必被拒！
	newOb, err := rec108.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-new", []byte("d-new"), []byte("p-new"))
	if err != nil || newOb.Seq != 1 {
		t.Fatalf("enqueue new op: %+v err=%v", newOb, err)
	}
	_, newTok, err := rec108.ClaimOutboxHeadToken(ctx, "a1", "board://h/s/1", 5*time.Second)
	if err != nil || newTok.AttemptGen <= oldTok.AttemptGen {
		t.Fatalf("P1-08 regression: post-restore attempt_gen must exceed old=%d, got %d err=%v", oldTok.AttemptGen, newTok.AttemptGen, err)
	}
	if err := rec108.MarkOutboxAcceptedGen(ctx, 1, 1, "old-receipt"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: stale gen=1 ACK must fail on post-restore seq=1, got: %v", err)
	}
	if err := rec108.MarkOutboxAcceptedToken(ctx, oldTok, "old-receipt"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: stale ClaimToken ACK must fail, got: %v", err)
	}
	if err := rec108.MarkOutboxAcceptedToken(ctx, newTok, "new-receipt"); err != nil {
		t.Fatalf("valid newTok ACK failed: %v", err)
	}

	// P1-09：经旧中间版本升级（已含 is_filtered=0 列但无 _projection@2 迁移记录）的稀疏过滤流，升级后必标 is_filtered=1 拒普通读屏障！
	chainedProjPath := filepath.Join(dir, "chained-proj.db")
	rawP, err := openSQLite(chainedProjPath, defaultBusyTimeout, false)
	if err != nil {
		t.Fatalf("open chained proj: %v", err)
	}
	_, err = rawP.ExecContext(ctx, `
CREATE TABLE _projection_migrations (scope TEXT NOT NULL, version INTEGER NOT NULL, applied_at INTEGER NOT NULL, PRIMARY KEY (scope, version));
CREATE TABLE _projection_checkpoints (stream_key TEXT PRIMARY KEY, last_seq INTEGER NOT NULL, last_event_digest BLOB NOT NULL, is_filtered INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL);
INSERT INTO _projection_checkpoints (stream_key, last_seq, last_event_digest, is_filtered, updated_at) VALUES ('s-chained', 3, X'0102', 0, 1);`)
	_ = rawP.Close()
	if err != nil {
		t.Fatalf("seed chained proj: %v", err)
	}
	upgProj, err := OpenProjection(ctx, ProjectionConfig{Path: chainedProjPath})
	if err != nil {
		t.Fatalf("OpenProjection chained: %v", err)
	}
	defer upgProj.Close()
	if err := upgProj.CheckReadBarrier(ctx, "s-chained", 2); !errors.Is(err, ErrProjectionLagging) {
		t.Fatalf("P1-09 regression: chained-upgraded historical checkpoint must not pass CheckReadBarrier, got: %v", err)
	}

	// P1-10：恢复旧备份后重新创建同名 KV 键，修订号必须严格高于恢复前外锚 MinKVRev（绝不复用 rev1）。
	revAfterRestore, err := rec108.KV("b").Create(ctx, "k1", []byte("fresh"))
	if err != nil || revAfterRestore <= 1 {
		t.Fatalf("P1-10 regression: post-restore KV Create must get rev > 1, got %d err=%v", revAfterRestore, err)
	}
	if _, err := rec108.KV("b").Update(ctx, "k1", []byte("stale"), 1); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-10 regression: stale rev=1 CAS must fail after restore, got: %v", err)
	}

	// P1-11：SPIKVAdapter.Watch("owner/") 严格精确匹配，绝不自动扩展为前缀匹配 "owner/alice"（与 JetStream 一致）！
	spiKV := rec108.AsSPIKVStore()
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	chSPI, err := spiKV.Watch(wCtx, "spi", "owner/")
	if err != nil {
		t.Fatalf("SPI Watch owner/: %v", err)
	}
	_, _ = spiKV.Put(ctx, "spi", "owner/alice", []byte("must-not-match-spi"))
	_, _ = spiKV.Put(ctx, "spi", "owner/", []byte("exact-match-spi"))
	select {
	case ev := <-chSPI:
		if ev.Entry.Key != "owner/" {
			t.Fatalf("P1-11 regression: SPIKVAdapter.Watch('owner/') matched non-exact key %q", ev.Entry.Key)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for exact SPI key 'owner/'")
	}
}

// =========================================================================
// 五轮红队终审（#131）全量阻断项精确回归验证
// =========================================================================

type cancelAfterSaveAnchor struct {
	inner     *FileAnchor
	cancelFn  context.CancelFunc
	triggered bool
}

func (a *cancelAfterSaveAnchor) Load(ctx context.Context) (AnchorState, bool, error) {
	return a.inner.Load(ctx)
}

func (a *cancelAfterSaveAnchor) Save(ctx context.Context, st AnchorState) error {
	if err := a.inner.Save(ctx, st); err != nil {
		return err
	}
	if !a.triggered && a.cancelFn != nil {
		a.triggered = true
		a.cancelFn()
	}
	return nil
}

// TestRound5_P0_01_TwoPhaseReconcileCancelPreservesAnchorRecoveryStops 回归验证五轮 P0-01：
// 对账 Phase 1 外锚保存成功后立即取消 ctx（阻止 SQLite 提交），外锚必须保持 RecoveryPending=true 且保留全部 RecoveryStops；
// 再次铺回旧备份对账时，恢复期 STOP 绝不丢失！
func TestRound5_P0_01_TwoPhaseReconcileCancelPreservesAnchorRecoveryStops(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak.db")
	fileAnchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: fileAnchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	_ = db.Close()

	restoreBak := func() {
		for _, s := range []string{"-wal", "-shm"} {
			_ = os.Remove(dbPath + s)
		}
		raw, _ := os.ReadFile(bakPath)
		_ = os.WriteFile(dbPath, raw, 0o600)
	}

	// 1. RestoreMode 打开并触发紧急 STOP@1
	restoreBak()
	recCtx, cancel := context.WithCancel(ctx)
	wrapAnchor := &cancelAfterSaveAnchor{inner: fileAnchor}
	r1, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: wrapAnchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode 1: %v", err)
	}
	if _, err := r1.TriggerStop(ctx, "agent:a", "emergency stop"); err != nil {
		t.Fatalf("TriggerStop: %v", err)
	}

	// 2. 在 Phase 1 保存后、SQLite 提交前注入 ctx 取消！
	wrapAnchor.cancelFn = cancel
	wrapAnchor.triggered = false
	if _, err := r1.ReconcileAndOpenAdmission(recCtx, ReconcileRequest{
		MinStopEpoch:       1,
		MinAuthEpoch:       1,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a", StopEpoch: 0, DesiredState: "running"},
		},
	}); err == nil {
		t.Fatal("expected ReconcileAndOpenAdmission to fail on post-Phase1 cancel")
	}
	_ = r1.Close()

	// 外锚必须仍保持 RecoveryPending=true 且 RecoveryStops["agent:a"] 完好保留！
	midAnchor, ok, err := fileAnchor.Load(ctx)
	if err != nil || !ok || !midAnchor.RecoveryPending || midAnchor.RecoveryStops["agent:a"].StopEpoch < 1 {
		t.Fatalf("P0-01 regression: anchor wiped RecoveryPending/RecoveryStops before SQLite commit: %+v ok=%v err=%v", midAnchor, ok, err)
	}

	// 3. 再次铺回同一旧备份并以更高授权代对账：agent:a 必须保持 stopped，拒绝 BeginDispatch！
	restoreBak()
	r2, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: fileAnchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode 2: %v", err)
	}
	defer r2.Close()
	if _, err := r2.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       1,
		MinAuthEpoch:       1,
		ControlGrantRev:    11,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a", StopEpoch: 0, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("Reconcile 2: %v", err)
	}
	if err := r2.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-r5-p001", CardRev: 1, OpKey: "op-r5-p001", ScopeKey: "agent:a", ExpectedStopEpoch: 0, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, ErrStopped) {
		t.Fatalf("P0-01 regression: agent:a lost emergency STOP after canceled reconcile: %v", err)
	}
}

// TestRound5_P0_02_PerScopeStopFloorsBlockStaleViewWithSameGlobalMax 回归验证五轮 P0-02：
// 旧快照（A running@1 + B stopped@3）与最新态（A stopped@2 + B stopped@3）具有相同全局 max=3/8，
// 对账必须凭外锚 ScopeStopFloors["agent:a"]==2 拒收旧视图！
func TestRound5_P0_02_PerScopeStopFloorsBlockStaleViewWithSameGlobalMax(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	bakPath := filepath.Join(dir, "bak-same-max.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	// A: running@1, B: stopped@3, auth=8 -> 备份
	_, _ = db.TriggerStop(ctx, "agent:a", "a1")
	_ = db.ClearStop(ctx, "agent:a", 1)
	for i := 1; i <= 3; i++ {
		_, _ = db.TriggerStop(ctx, "agent:b", "b")
	}
	_ = db.AdvanceAuthEpoch(ctx, 8)
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	// 备份后 A 真实停止到 stopped@2（全局 max 仍为 3/8！）
	if _, err := db.TriggerStop(ctx, "agent:a", "real stop a2"); err != nil {
		t.Fatalf("TriggerStop a2: %v", err)
	}
	_ = db.Close()

	// 恢复旧备份，提交旧快照 (A running@1, B stopped@3, MinStop=3, MinAuth=8)：必须被 ScopeStopFloors 硬拒！
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode: %v", err)
	}
	defer restored.Close()

	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       8,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
		},
	}); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P0-02 regression: stale per-scope view A@1 under same global max=3 must fail with ErrRevisionConflict, got: %v", err)
	}
}

// TestRound5_P0_03_ExclusiveAnchorOwnerLockAndAuthorizeOutboundCAS 回归验证五轮 P0-03 与 P0-05A：
// 1. 同一 FileAnchor 严禁打开第二个活跃实例（同库双 Standalone 或异库双副本一律在 OpenLocalState 阶段即拒）；
// 2. AuthorizeOutboundAction(onAuthorized=nil) 强制执行外锚连续性 CAS，阻止分叉副本在拉起外部副作用前通过授权。
func TestRound5_P0_03_ExclusiveAnchorOwnerLockAndAuthorizeOutboundCAS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pathA := filepath.Join(dir, "a.db")
	pathB := filepath.Join(dir, "b.db")
	anchor := NewFileAnchor(filepath.Join(dir, "exclusive.anchor"))

	db1, err := OpenLocalState(ctx, LocalStateConfig{Path: pathA, Anchor: anchor})
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	// 同路径或异路径共用同一 FileAnchor 必须在 OpenLocalState 即被独占锁拦截！
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: pathA, Anchor: anchor}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03/P0-05 regression: second active writer on same DB+FileAnchor must fail, got: %v", err)
	}
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: pathB, Anchor: anchor}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: second active writer on forked DB+FileAnchor must fail, got: %v", err)
	}
	_ = db1.Close()

	// 即使退化到无独占锁的自定义 GenerationAnchor，AuthorizeOutboundAction(onAuthorized=nil) 也在外部副作用前经外锚 CAS 拦截滞后副本！
	casAnchor := &casOnlyAnchor{inner: NewFileAnchor(filepath.Join(dir, "cas-auth.anchor"))}
	copyA := filepath.Join(dir, "cas-a.db")
	copyB := filepath.Join(dir, "cas-b.db")
	a, err := OpenLocalState(ctx, LocalStateConfig{Path: copyA, Anchor: casAnchor})
	if err != nil {
		t.Fatalf("Open copyA: %v", err)
	}
	defer a.Close()
	if _, err := a.Backup(ctx, copyB); err != nil {
		t.Fatalf("Backup copyB: %v", err)
	}
	b, err := OpenLocalState(ctx, LocalStateConfig{Path: copyB, Anchor: casAnchor})
	if err != nil {
		t.Fatalf("Open copyB: %v", err)
	}
	defer b.Close()

	// 副本 A 通过 AuthorizeOutboundAction(onAuthorized=nil)（推进外锚 commit_seq）
	if err := a.AuthorizeOutboundAction(ctx, a.ControlGeneration(), []ScopeStopCheck{{ScopeKey: "agent:w1"}}, "", nil); err != nil {
		t.Fatalf("copyA AuthorizeOutboundAction failed: %v", err)
	}
	// 副本 B 在拉起任何外部驱动前调 AuthorizeOutboundAction(onAuthorized=nil) 必须被外锚 CAS 拦截！
	if err := b.AuthorizeOutboundAction(ctx, b.ControlGeneration(), []ScopeStopCheck{{ScopeKey: "agent:w1"}}, "", nil); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: forked copyB AuthorizeOutboundAction(nil) must fail before side effect, got: %v", err)
	}
}

// TestRound5_P0_04_CloseAdmissionAdvancesAnchorBlocksPreCloseBackup 回归验证五轮 P0-04 反例 B：
// CloseAdmissionErr 必须同步推进外锚 CommitSeq 并标记 AdmissionClosed=true，恢复关闸前备份绝不可重新开放准入！
func TestRound5_P0_04_CloseAdmissionAdvancesAnchorBlocksPreCloseBackup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	bakPath := filepath.Join(dir, "before-close.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	beforeA, _, _ := anchor.Load(ctx)
	if err := db.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("CloseAdmissionErr: %v", err)
	}
	afterA, _, _ := anchor.Load(ctx)
	if !afterA.AdmissionClosed || afterA.CommitSeq <= beforeA.CommitSeq {
		t.Fatalf("P0-04 regression: CloseAdmissionErr must advance anchor CommitSeq and set AdmissionClosed=true: before=%+v after=%+v", beforeA, afterA)
	}
	_ = db.Close()

	// 将同路径替换回关闸前备份：普通启动必须拦截，绝不可恢复开放准入！
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor}); !errors.Is(err, ErrLocalStateLost) || !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-04 regression: restoring pre-CloseAdmission backup must be rejected on normal open, got: %v", err)
	}
}

// TestRound5_P1_08_And_P1_10_RestoreInvalidatesOldOutboxTokenAndResignsLiveKV 回归验证五轮 P1-08 与 P1-10：
// 1. P1-08：恢复对账后递增 restore_epoch 并废弃备份中既有 Outbox 租约，恢复前旧 Token 绝不可将 UNKNOWN 写为 ACCEPTED；
// 2. P1-10：恢复含存活键 k@rev1 的旧备份并对账后，存活键重签高修订号，恢复前旧 rev=1 CAS 必失败。
func TestRound5_P1_08_And_P1_10_RestoreInvalidatesOldOutboxTokenAndResignsLiveKV(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	bakPath := filepath.Join(dir, "bak-claimed-kv.db")
	anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	// 1. 创建存活 KV k@rev1 + 领取 Outbox 得旧 Token，然后备份！
	kvRev1, err := db.KV("b").Create(ctx, "k", []byte("v1"))
	if err != nil || kvRev1 != 1 {
		t.Fatalf("KV Create: rev=%d err=%v", kvRev1, err)
	}
	ob, _ := db.EnqueueOutbox(ctx, "a1", "board://h/s/1", "op-1", []byte("d1"), []byte("p1"))
	_, oldTok, err := db.ClaimOutboxHeadToken(ctx, "a1", "board://h/s/1", 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimOutboxHeadToken: %v", err)
	}
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	// 原库删除并重建 KV 为 rev3，且将 Outbox 标为 REJECTED
	_ = db.KV("b").Delete(ctx, "k", kvRev1)
	_, _ = db.KV("b").Create(ctx, "k", []byte("v3"))
	_ = db.MarkOutboxRejectedToken(ctx, oldTok, "rejected-in-live")
	_ = db.Close()

	// 恢复含 k@rev1 与已领取 Outbox 的旧备份并对账（未列 VerifiedOps -> Outbox 变 UNKNOWN）
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	raw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, raw, 0o600)

	restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode: %v", err)
	}
	defer restored.Close()
	if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch: 0, MinAuthEpoch: 1, ControlGrantRev: 5, PendingOpsVerified: true,
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	// P1-08：使用恢复前旧 Token 或旧 gen=1 企图将 UNKNOWN 改为 ACCEPTED 必须被拒 ErrRevisionConflict！
	if err := restored.MarkOutboxAcceptedToken(ctx, oldTok, "old-receipt"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: pre-restore ClaimToken must not transition UNKNOWN->ACCEPTED, got: %v", err)
	}
	if err := restored.MarkOutboxAcceptedGen(ctx, ob.Seq, oldTok.AttemptGen, "old-receipt"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-08 regression: pre-restore attempt_gen must not transition UNKNOWN->ACCEPTED, got: %v", err)
	}

	// P1-10：备份中存活键 k 已被重签高修订号，旧 rev=1 CAS 必须报 ErrRevisionConflict！
	if _, err := restored.KV("b").Update(ctx, "k", []byte("stale-overwrite"), kvRev1); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("P1-10 regression: stale rev=1 CAS on surviving backed-up KV key must fail, got: %v", err)
	}
	curEntry, err := restored.KV("b").Get(ctx, "k")
	if err != nil || curEntry.Revision <= kvRev1 || string(curEntry.Value) != "v1" {
		t.Fatalf("expected resigned surviving KV entry rev > 1 and value='v1', got %+v err=%v", curEntry, err)
	}
}

// =========================================================================
// 六轮跨模型红队终审（#142）全部 5 项阻断项精确复现与回归验证
// =========================================================================

// TestRound6_P0_02_LegacyAnchorUpgradeAndSameEpochBackupConsistency 回归验证六轮 P0-02：
// 1. 旧版外锚（MinStopEpoch>0 但缺 ScopeStopFloors）直接恢复旧备企图开放 running 必被硬拒 ErrRecoveryRequired；
//    先由可信活库打开升级外锚生成 ScopeStopFloors 后再恢复旧备，则精确报 ErrRevisionConflict；
// 2. 同一外锚分别配最新备份与更旧备份（含普通 STOP、恢复期紧急 STOP、以及对账置停三种场景）以相同 running@1 对账，
//    结果 100% 一致均保持 stopped@1，绝不因所选备份不同而放行派发！
func TestRound6_P0_02_LegacyAnchorUpgradeAndSameEpochBackupConsistency(t *testing.T) {
	ctx := context.Background()

	// 子场景 1：旧版外锚（无 ScopeStopFloors）升级迁移防护（对应 TestSixMigration）。
	t.Run("legacy_anchor_upgrade", func(t *testing.T) {
		dir := t.TempDir()
		livePath := filepath.Join(dir, "live.db")
		bakPath := filepath.Join(dir, "bak-a-running1.db")
		latestPath := filepath.Join(dir, "latest-a-stopped2.db")
		anchorPath := filepath.Join(dir, "live.anchor")

		db, err := OpenLocalState(ctx, LocalStateConfig{Path: livePath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		if _, err := db.TriggerStop(ctx, "agent:a", "s1"); err != nil {
			t.Fatalf("TriggerStop a1: %v", err)
		}
		if err := db.ClearStop(ctx, "agent:a", 1); err != nil {
			t.Fatalf("ClearStop a1: %v", err)
		}
		for i := 0; i < 3; i++ {
			if _, err := db.TriggerStop(ctx, "agent:b", "sb"); err != nil {
				t.Fatalf("TriggerStop b: %v", err)
			}
		}
		if err := db.AdvanceAuthEpoch(ctx, 8); err != nil {
			t.Fatalf("AdvanceAuthEpoch: %v", err)
		}
		if _, err := db.Backup(ctx, bakPath); err != nil {
			t.Fatalf("Backup bak: %v", err)
		}
		if _, err := db.TriggerStop(ctx, "agent:a", "s2"); err != nil {
			t.Fatalf("TriggerStop a2: %v", err)
		}
		if _, err := db.Backup(ctx, latestPath); err != nil {
			t.Fatalf("Backup latest: %v", err)
		}
		curAnchor, ok, err := NewFileAnchor(anchorPath).Load(ctx)
		if err != nil || !ok {
			t.Fatalf("load anchor: ok=%v err=%v", ok, err)
		}
		_ = db.Close()

		// 构造第 5 轮旧版外锚（抹去 ScopeStopFloors/ScopeStopStates 与完整性标记，仅保留全局水位 MinStopEpoch=3/MinAuthEpoch=8）。
		legacyAnchor := curAnchor
		legacyAnchor.ScopeStopFloors = nil
		legacyAnchor.ScopeStopStates = nil
		legacyAnchor.ScopeCoverageComplete = false
		legacyAnchor.ScopeStatesComplete = false
		legacyAnchor.ScopeCoverageVersion = 0
		legacyRaw, err := json.MarshalIndent(legacyAnchor, "", "  ")
		if err != nil {
			t.Fatalf("marshal legacy anchor: %v", err)
		}

		req := ReconcileRequest{
			MinStopEpoch:       3,
			MinAuthEpoch:       8,
			ControlGrantRev:    10,
			PendingOpsVerified: true,
			VerifiedScopes: []ReconciledScopeState{
				{ScopeKey: "node:n", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "swarm:s", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
			},
		}

		// 1a. 直接用旧锚恢复旧备：不得由旧备自证新鲜度，必须报 ErrRecoveryRequired 拒开 running！
		directDir := t.TempDir()
		directAnchor := filepath.Join(directDir, "a.anchor")
		directDB := filepath.Join(directDir, "s.db")
		_ = os.WriteFile(directAnchor, legacyRaw, 0o600)
		bakBytes, _ := os.ReadFile(bakPath)
		_ = os.WriteFile(directDB, bakBytes, 0o600)
		rDirect, err := OpenLocalState(ctx, LocalStateConfig{Path: directDB, Anchor: NewFileAnchor(directAnchor), RestoreMode: true})
		if err != nil {
			t.Fatalf("direct RestoreMode: %v", err)
		}
		if _, err := rDirect.ReconcileAndOpenAdmission(ctx, req); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("P0-02 legacy anchor regression: direct restore must reject running with ErrRecoveryRequired, got: %v", err)
		}
		if err := rDirect.BeginDispatch(ctx, DispatchRecord{
			CardID: "c-leg", CardRev: 1, OpKey: "op-leg", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
		}); err == nil {
			t.Fatal("P0-02 legacy anchor regression: dispatch succeeded after rejected legacy reconcile")
		}
		_ = rDirect.Close()

		// 1b. 先由未回退活库打开升级外锚，再恢复旧备：生成 ScopeStopFloors{a:2,b:3} 并精确报 ErrRevisionConflict！
		upgDir := t.TempDir()
		upgAnchor := filepath.Join(upgDir, "a.anchor")
		upgDB := filepath.Join(upgDir, "s.db")
		_ = os.WriteFile(upgAnchor, legacyRaw, 0o600)
		latestBytes, _ := os.ReadFile(latestPath)
		_ = os.WriteFile(upgDB, latestBytes, 0o600)
		liveUpg, err := OpenLocalState(ctx, LocalStateConfig{Path: upgDB, Anchor: NewFileAnchor(upgAnchor)})
		if err != nil {
			t.Fatalf("upgrade live open: %v", err)
		}
		_ = liveUpg.Close()
		for _, s := range []string{"-wal", "-shm"} {
			_ = os.Remove(upgDB + s)
		}
		_ = os.WriteFile(upgDB, bakBytes, 0o600)
		rUpg, err := OpenLocalState(ctx, LocalStateConfig{Path: upgDB, Anchor: NewFileAnchor(upgAnchor), RestoreMode: true})
		if err != nil {
			t.Fatalf("upgraded RestoreMode: %v", err)
		}
		if _, err := rUpg.ReconcileAndOpenAdmission(ctx, req); !errors.Is(err, ErrRevisionConflict) {
			t.Fatalf("P0-02 upgraded anchor regression: expected ErrRevisionConflict, got: %v", err)
		}
		_ = rUpg.Close()
	})

	// 子场景 2：同代不同备份对账一致性（对应 TestSixCompare / TestSixSameEpoch）。
	for _, mode := range []string{"stop", "emergency", "reconcile_stopped"} {
		t.Run("same_epoch_"+mode, func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "live.db")
			bakOld := filepath.Join(dir, "older.db")
			bakCur := filepath.Join(dir, "current.db")
			anchorPath := filepath.Join(dir, "state.anchor")

			db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
			if err != nil {
				t.Fatalf("OpenLocalState: %v", err)
			}
			req := ReconcileRequest{
				MinStopEpoch:       1,
				MinAuthEpoch:       1,
				ControlGrantRev:    10,
				PendingOpsVerified: true,
				VerifiedScopes: []ReconciledScopeState{
					{ScopeKey: "node:n", StopEpoch: 0, DesiredState: "running"},
					{ScopeKey: "swarm:s", StopEpoch: 0, DesiredState: "running"},
					{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
				},
			}
			if mode == "reconcile_stopped" {
				if _, err := db.TriggerStop(ctx, "agent:a", "prior"); err != nil {
					t.Fatalf("TriggerStop prior: %v", err)
				}
				if err := db.ClearStop(ctx, "agent:a", 1); err != nil {
					t.Fatalf("ClearStop prior: %v", err)
				}
			}
			if _, err := db.Backup(ctx, bakOld); err != nil {
				t.Fatalf("Backup old: %v", err)
			}

			switch mode {
			case "stop":
				if _, err := db.TriggerStop(ctx, "agent:a", "normal-stop"); err != nil {
					t.Fatalf("TriggerStop: %v", err)
				}
			case "emergency":
				_ = db.Close()
				for _, s := range []string{"-wal", "-shm"} {
					_ = os.Remove(dbPath + s)
				}
				rawOld, _ := os.ReadFile(bakOld)
				_ = os.WriteFile(dbPath, rawOld, 0o600)
				db, err = OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath), RestoreMode: true})
				if err != nil {
					t.Fatalf("RestoreMode emergency: %v", err)
				}
				if _, err := db.TriggerStop(ctx, "agent:a", "emergency"); err != nil {
					t.Fatalf("TriggerStop emergency: %v", err)
				}
				if _, err := db.ReconcileAndOpenAdmission(ctx, req); err != nil {
					t.Fatalf("first reconcile: %v", err)
				}
				req.ControlGrantRev++
			case "reconcile_stopped":
				stopReq := req
				stopReq.VerifiedScopes = append([]ReconciledScopeState(nil), req.VerifiedScopes...)
				stopReq.VerifiedScopes[2].DesiredState = "stopped"
				if _, err := db.ReconcileAndOpenAdmission(ctx, stopReq); err != nil {
					t.Fatalf("reconcile stopped: %v", err)
				}
				req.ControlGrantRev++
			}
			if _, err := db.Backup(ctx, bakCur); err != nil {
				t.Fatalf("Backup cur: %v", err)
			}
			_ = db.Close()

			anchorBytes, _ := os.ReadFile(anchorPath)
			for _, branch := range []struct {
				name string
				bak  string
			}{{"current", bakCur}, {"older", bakOld}} {
				bDir := t.TempDir()
				bAnchor := filepath.Join(bDir, "state.anchor")
				bDB := filepath.Join(bDir, "s.db")
				_ = os.WriteFile(bAnchor, anchorBytes, 0o600)
				raw, _ := os.ReadFile(branch.bak)
				_ = os.WriteFile(bDB, raw, 0o600)

				r, err := OpenLocalState(ctx, LocalStateConfig{Path: bDB, Anchor: NewFileAnchor(bAnchor), RestoreMode: true})
				if err != nil {
					t.Fatalf("%s open: %v", branch.name, err)
				}
				_, _ = r.ReconcileAndOpenAdmission(ctx, req)
				st, ok, err := r.GetStopState(ctx, "agent:a")
				if err != nil || !ok || st.DesiredState != "stopped" {
					t.Fatalf("P0-02 same-epoch regression (%s/%s): expected stopped@1, got ok=%v st=%+v err=%v", mode, branch.name, ok, st, err)
				}
				if err := r.AuthorizeOutboundAction(ctx, r.ControlGeneration(), []ScopeStopCheck{
					{ScopeKey: "node:n"},
					{ScopeKey: "swarm:s"},
					{ScopeKey: "agent:a", ExpectedStopEpoch: 1},
				}, "", nil); !errors.Is(err, ErrStopped) {
					t.Fatalf("P0-02 same-epoch regression (%s/%s): AuthorizeOutboundAction must fail ErrStopped, got: %v", mode, branch.name, err)
				}
				if err := r.BeginDispatch(ctx, DispatchRecord{
					CardID: "c-eq", CardRev: 1, OpKey: "op-eq", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
				}); !errors.Is(err, ErrStopped) {
					t.Fatalf("P0-02 same-epoch regression (%s/%s): BeginDispatch must fail ErrStopped, got: %v", mode, branch.name, err)
				}
				_ = r.Close()
			}
		})
	}
}

// TestRound6_P0_03_SymlinkLeafAnchorAliasRejected 回归验证六轮 P0-03：
// 末级外锚文件为符号链接别名（以及父目录软链指向同外锚）时必须统一拒开，绝不绕过单一写者独占锁或原子 rename 分叉！
func TestRound6_P0_03_SymlinkLeafAnchorAliasRejected(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db1Path := filepath.Join(dir, "live.db")
	db2Path := filepath.Join(dir, "fork.db")
	realAnchorPath := filepath.Join(dir, "state.anchor")

	db1, err := OpenLocalState(ctx, LocalStateConfig{Path: db1Path, Anchor: NewFileAnchor(realAnchorPath)})
	if err != nil {
		t.Fatalf("OpenLocalState live: %v", err)
	}
	defer db1.Close()
	if _, err := db1.Backup(ctx, db2Path); err != nil {
		t.Fatalf("Backup: %v", err)
	}

	// 1. 末级文件软链接别名 -> 必须立即返回 ErrRecoveryRequired，且不得破坏原链接或打开第二实例！
	fileAlias := filepath.Join(dir, "alias.anchor")
	if err := os.Symlink(realAnchorPath, fileAlias); err != nil {
		t.Skipf("symlink unavailable on host: %v", err)
	}
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: db2Path, Anchor: NewFileAnchor(fileAlias)}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: leaf symlink anchor alias must be rejected with ErrRecoveryRequired, got: %v", err)
	}
	// 直接调用 Load/Save 亦须拒绝末级符号链接。
	if _, _, err := NewFileAnchor(fileAlias).Load(ctx); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: FileAnchor.Load on leaf symlink must fail ErrRecoveryRequired, got: %v", err)
	}

	// 2. 父目录软链接别名 -> 规范化物理目录后命中同一独占锁，必须返回 ErrRecoveryRequired！
	dirLink := filepath.Join(t.TempDir(), "dirlink")
	if err := os.Symlink(dir, dirLink); err != nil {
		t.Fatalf("dir symlink: %v", err)
	}
	if _, err := OpenLocalState(ctx, LocalStateConfig{
		Path:   db2Path,
		Anchor: NewFileAnchor(filepath.Join(dirLink, "state.anchor")),
	}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("P0-03 regression: parent-dir symlink anchor alias must be rejected with ErrRecoveryRequired, got: %v", err)
	}
}

// TestRound6_P0_04_RegisterAdmissionCloseHookSyncAndErrorPropagation 回归验证六轮 P0-04：
// 1. CloseAdmissionErr 必须在持久化关闸与外锚之后同步执行所有已注册钩子（且不持 writeMu，钩子内可读库零死锁）；
// 2. 钩子返回未收敛/超时错误时，CloseAdmissionErr 必须透传该错误；注销后不再回调。
func TestRound6_P0_04_RegisterAdmissionCloseHookSyncAndErrorPropagation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	anchor := NewFileAnchor(filepath.Join(dir, "hook.anchor"))
	db, err := OpenLocalState(ctx, LocalStateConfig{Path: filepath.Join(dir, "hook.db"), Anchor: anchor})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	defer db.Close()

	called := 0
	var hookSawClosed bool
	unreg1 := db.RegisterAdmissionCloseHook(func(hctx context.Context) error {
		called++
		hookSawClosed = db.AdmissionClosed()
		// 在钩子内读库校验零死锁。
		if _, err := db.Meta(hctx); err != nil {
			return err
		}
		return nil
	})
	wantErr := errors.New("in-flight launch fence did not converge")
	unreg2 := db.RegisterAdmissionCloseHook(func(context.Context) error {
		return wantErr
	})

	if err := db.CloseAdmissionErr(ctx); !errors.Is(err, wantErr) {
		t.Fatalf("P0-04 regression: CloseAdmissionErr must propagate hook error %v, got: %v", wantErr, err)
	}
	if called != 1 || !hookSawClosed {
		t.Fatalf("P0-04 regression: expected hook called=1 with admission closed=true, got called=%d closed=%v", called, hookSawClosed)
	}

	// 注销返回错误的钩子后再次关闸成功；注销全部钩子后不再触发回调。
	unreg2()
	if err := db.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("CloseAdmissionErr after unreg2 failed: %v", err)
	}
	if called != 2 {
		t.Fatalf("expected hook1 called=2, got %d", called)
	}
	unreg1()
	if err := db.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("CloseAdmissionErr after unreg1 failed: %v", err)
	}
	if called != 2 {
		t.Fatalf("unregistered hook1 should not be called again, got %d", called)
	}
}

// TestRound6_P1_08_OutboxAckRejectedWhileRecoveryPending 回归验证六轮 P1-08：
// 备份恢复进入 recovery_pending=1 待对账期间，历史 ClaimToken 与旧 attempt_gen 均不可将 Outbox 写入 ACCEPTED；
// 空 VerifiedOps 对账及正常重启后 Outbox 保持 UNKNOWN，绝不被旧凭据污染！
func TestRound6_P1_08_OutboxAckRejectedWhileRecoveryPending(t *testing.T) {
	for _, mode := range []string{"token", "gen"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "live.db")
			bakPath := filepath.Join(dir, "bak-pending.db")
			anchor := NewFileAnchor(filepath.Join(dir, "anchor.json"))

			db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
			if err != nil {
				t.Fatalf("OpenLocalState: %v", err)
			}
			if _, err := db.EnqueueOutbox(ctx, "a", "s", "op-1", []byte("d"), []byte("p")); err != nil {
				t.Fatalf("EnqueueOutbox: %v", err)
			}
			_, oldTok, err := db.ClaimOutboxHeadToken(ctx, "a", "s", time.Hour)
			if err != nil {
				t.Fatalf("ClaimOutboxHeadToken: %v", err)
			}
			if _, err := db.Backup(ctx, bakPath); err != nil {
				t.Fatalf("Backup: %v", err)
			}
			if err := db.MarkOutboxRejectedToken(ctx, oldTok, "rejected-live"); err != nil {
				t.Fatalf("MarkOutboxRejectedToken: %v", err)
			}
			_ = db.Close()

			// 恢复旧备份进入 recovery_pending=1 态
			for _, s := range []string{"-wal", "-shm"} {
				_ = os.Remove(dbPath + s)
			}
			raw, _ := os.ReadFile(bakPath)
			_ = os.WriteFile(dbPath, raw, 0o600)

			restored, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor, RestoreMode: true})
			if err != nil {
				t.Fatalf("RestoreMode open: %v", err)
			}
			// 对账前使用旧 token 或旧 attempt_gen 企图写 ACCEPTED 必须被硬拒 ErrAdmissionClosed！
			var preErr error
			if mode == "token" {
				preErr = restored.MarkOutboxAcceptedToken(ctx, oldTok, "stale-pre")
			} else {
				preErr = restored.MarkOutboxAcceptedGen(ctx, oldTok.Seq, oldTok.AttemptGen, "stale-pre")
			}
			if !errors.Is(preErr, ErrAdmissionClosed) {
				t.Fatalf("P1-08 regression (%s): pre-reconcile ACK must fail ErrAdmissionClosed, got: %v", mode, preErr)
			}
			// 完成对账（无 VerifiedOps）并正常重启，Outbox 必须保持 UNKNOWN 且收据为空！
			if _, err := restored.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
				MinStopEpoch: 0, MinAuthEpoch: 1, ControlGrantRev: 5, PendingOpsVerified: true,
			}); err != nil {
				t.Fatalf("ReconcileAndOpenAdmission: %v", err)
			}
			_ = restored.Close()

			reopened, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: anchor})
			if err != nil {
				t.Fatalf("normal reopen: %v", err)
			}
			defer reopened.Close()
			entries, err := reopened.ListOutbox(ctx, "a", "s")
			if err != nil || len(entries) != 1 || entries[0].Status != OutboxUnknown || entries[0].ReceiptRef != "" {
				t.Fatalf("P1-08 regression (%s): expected UNKNOWN with empty receipt after reopen, got %+v err=%v", mode, entries, err)
			}
		})
	}
}

// =========================================================================
// 七轮跨模型红队终审（#152）归属 @bootstrap 的全部阻断项精确复现与回归验证
// =========================================================================

// TestRound7_P0_02_LegacyV5V6AnchorCoverageCompleteness 回归验证七轮 P0-02：
// 1. 第 5 轮旧锚在恢复期追加无关 C 的紧急 STOP，或先仅对账 B 为 stopped（重铺或不重铺），
//    均不得翻转为完整覆盖，企图重开历史 A@1 running 必被硬拒 ErrRecoveryRequired；
// 2. 第 6 轮只有 ScopeStopFloors 无 ScopeStopStates 的旧锚，恢复最新备与旧备均硬拒重开 running，
//    先经活库完整迁移后再恢复两备则 100% 一致保持 stopped@1。
func TestRound7_P0_02_LegacyV5V6AnchorCoverageCompleteness(t *testing.T) {
	ctx := context.Background()

	// 1. 第 5 轮旧锚四路径：direct / plus_emergency / stopped_then_restore / stopped_then_reconcile。
	for _, mode := range []string{"direct", "plus_emergency", "stopped_then_restore", "stopped_then_reconcile"} {
		t.Run("v5_"+mode, func(t *testing.T) {
			dir := t.TempDir()
			livePath := filepath.Join(dir, "live.db")
			bakPath := filepath.Join(dir, "bak.db")
			anchorPath := filepath.Join(dir, "live.anchor")

			db, err := OpenLocalState(ctx, LocalStateConfig{Path: livePath, Anchor: NewFileAnchor(anchorPath)})
			if err != nil {
				t.Fatalf("OpenLocalState: %v", err)
			}
			_, _ = db.TriggerStop(ctx, "agent:a", "s1")
			_ = db.ClearStop(ctx, "agent:a", 1)
			for i := 0; i < 3; i++ {
				_, _ = db.TriggerStop(ctx, "agent:b", "sb")
			}
			_ = db.AdvanceAuthEpoch(ctx, 8)
			if _, err := db.Backup(ctx, bakPath); err != nil {
				t.Fatalf("Backup: %v", err)
			}
			_, _ = db.TriggerStop(ctx, "agent:a", "s2")
			curAnchor, _, err := NewFileAnchor(anchorPath).Load(ctx)
			if err != nil {
				t.Fatalf("Load anchor: %v", err)
			}
			_ = db.Close()

			// 模拟第 5 轮旧版外锚（无 ScopeStopFloors / ScopeStopStates / 完整性标记）。
			v5Anchor := curAnchor
			v5Anchor.ScopeStopFloors = nil
			v5Anchor.ScopeStopStates = nil
			v5Anchor.ScopeCoverageComplete = false
			v5Anchor.ScopeStatesComplete = false
			v5Anchor.ScopeCoverageVersion = 0
			v5Bytes, _ := json.MarshalIndent(v5Anchor, "", "  ")
			bakBytes, _ := os.ReadFile(bakPath)

			tDir := t.TempDir()
			tAnchor := filepath.Join(tDir, "a.anchor")
			tDB := filepath.Join(tDir, "s.db")
			_ = os.WriteFile(tAnchor, v5Bytes, 0o600)
			_ = os.WriteFile(tDB, bakBytes, 0o600)

			r, err := OpenLocalState(ctx, LocalStateConfig{Path: tDB, Anchor: NewFileAnchor(tAnchor), RestoreMode: true})
			if err != nil {
				t.Fatalf("RestoreMode open: %v", err)
			}
			defer func() {
				if r != nil {
					_ = r.Close()
				}
			}()

			q := ReconcileRequest{
				MinStopEpoch:       3,
				MinAuthEpoch:       8,
				ControlGrantRev:    10,
				PendingOpsVerified: true,
				VerifiedScopes: []ReconciledScopeState{
					{ScopeKey: "node:n", StopEpoch: 1, DesiredState: "running"},
					{ScopeKey: "swarm:s", StopEpoch: 1, DesiredState: "running"},
					{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
					{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
				},
			}
			switch mode {
			case "plus_emergency":
				st, err := r.TriggerStop(ctx, "agent:c", "unrelated")
				if err != nil {
					t.Fatalf("TriggerStop c: %v", err)
				}
				q.MinStopEpoch = st.StopEpoch
				q.VerifiedScopes = append(q.VerifiedScopes, ReconciledScopeState{
					ScopeKey: st.ScopeKey, StopEpoch: st.StopEpoch, DesiredState: st.DesiredState,
				})
			case "stopped_then_restore", "stopped_then_reconcile":
				first := q
				first.VerifiedScopes = q.VerifiedScopes[3:] // 仅含 agent:b stopped@3
				if _, err := r.ReconcileAndOpenAdmission(ctx, first); err != nil {
					t.Fatalf("first stopped-only reconcile: %v", err)
				}
				q.ControlGrantRev++
				if mode == "stopped_then_restore" {
					_ = r.Close()
					for _, s := range []string{"-wal", "-shm"} {
						_ = os.Remove(tDB + s)
					}
					_ = os.WriteFile(tDB, bakBytes, 0o600)
					r, err = OpenLocalState(ctx, LocalStateConfig{Path: tDB, Anchor: NewFileAnchor(tAnchor), RestoreMode: true})
					if err != nil {
						t.Fatalf("second RestoreMode open: %v", err)
					}
				}
			}

			if _, err := r.ReconcileAndOpenAdmission(ctx, q); !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("Round 7 P0-02 regression (v5_%s): must reject reopening running with ErrRecoveryRequired, got: %v", mode, err)
			}
			if err := r.AuthorizeOutboundAction(ctx, r.ControlGeneration(), []ScopeStopCheck{
				{ScopeKey: "node:n"}, {ScopeKey: "swarm:s"}, {ScopeKey: "agent:a", ExpectedStopEpoch: 1},
			}, "", nil); err == nil {
				t.Fatalf("Round 7 P0-02 regression (v5_%s): AuthorizeOutboundAction must fail", mode)
			}
			if err := r.BeginDispatch(ctx, DispatchRecord{
				CardID: "c-v5", CardRev: 1, OpKey: "op-v5", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
			}); err == nil {
				t.Fatalf("Round 7 P0-02 regression (v5_%s): BeginDispatch must fail", mode)
			}
		})
	}

	// 2. 第 6 轮旧锚（有 ScopeStopFloors 但无 ScopeStopStates 与完整性标记）。
	t.Run("v6_floors_without_states", func(t *testing.T) {
		dir := t.TempDir()
		livePath := filepath.Join(dir, "live.db")
		bakPath := filepath.Join(dir, "older.db")
		latestPath := filepath.Join(dir, "latest.db")
		anchorPath := filepath.Join(dir, "live.anchor")

		db, err := OpenLocalState(ctx, LocalStateConfig{Path: livePath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		_, _ = db.TriggerStop(ctx, "agent:a", "s1")
		_ = db.ClearStop(ctx, "agent:a", 1)
		_, _ = db.Backup(ctx, bakPath)
		_, _ = db.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
			MinStopEpoch: 1, MinAuthEpoch: 1, ControlGrantRev: 10, PendingOpsVerified: true,
			VerifiedScopes: []ReconciledScopeState{
				{ScopeKey: "node:n", DesiredState: "running"},
				{ScopeKey: "swarm:s", DesiredState: "running"},
				{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "stopped"},
			},
		})
		_, _ = db.Backup(ctx, latestPath)
		curAnchor, _, _ := NewFileAnchor(anchorPath).Load(ctx)
		_ = db.Close()

		// 构造第 6 轮旧版外锚（保留 ScopeStopFloors{"agent:a":1}，去掉 ScopeStopStates 与完整性标记）。
		v6Anchor := curAnchor
		v6Anchor.ScopeStopStates = nil
		v6Anchor.ScopeCoverageComplete = false
		v6Anchor.ScopeStatesComplete = false
		v6Anchor.ScopeCoverageVersion = 0
		v6Bytes, _ := json.MarshalIndent(v6Anchor, "", "  ")

		q := ReconcileRequest{
			MinStopEpoch: 1, MinAuthEpoch: 1, ControlGrantRev: 11, PendingOpsVerified: true,
			VerifiedScopes: []ReconciledScopeState{
				{ScopeKey: "node:n", DesiredState: "running"},
				{ScopeKey: "swarm:s", DesiredState: "running"},
				{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
			},
		}
		for _, sample := range []struct{ name, p string }{{"current", latestPath}, {"older", bakPath}} {
			bDir := t.TempDir()
			bAnchor := filepath.Join(bDir, "a.anchor")
			bDB := filepath.Join(bDir, "s.db")
			_ = os.WriteFile(bAnchor, v6Bytes, 0o600)
			raw, _ := os.ReadFile(sample.p)
			_ = os.WriteFile(bDB, raw, 0o600)
			r, err := OpenLocalState(ctx, LocalStateConfig{Path: bDB, Anchor: NewFileAnchor(bAnchor), RestoreMode: true})
			if err != nil {
				t.Fatalf("v6 %s open: %v", sample.name, err)
			}
			if _, err := r.ReconcileAndOpenAdmission(ctx, q); !errors.Is(err, ErrRecoveryRequired) {
				t.Fatalf("Round 7 P0-02 regression (v6/%s): expected ErrRecoveryRequired, got: %v", sample.name, err)
			}
			if err := r.BeginDispatch(ctx, DispatchRecord{
				CardID: "c-v6", CardRev: 1, OpKey: "op-v6", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
			}); err == nil {
				t.Fatalf("Round 7 P0-02 regression (v6/%s): BeginDispatch must fail", sample.name)
			}
			_ = r.Close()
		}
	})
}

// TestRound7_P0_03_HardLinkAnchorAliasAndDBInstanceExclusivity 回归验证七轮 P0-03：
// 1. 同一外锚文件的硬链接别名（Nlink > 1）在 OpenLocalState、Load、Save 阶段一律被硬拒 ErrRecoveryRequired，绝不通过原子 rename 分叉；
// 2. 即便复制独立外锚文件，进程内按稳定 DBInstanceID 互斥同样阻止同 DB 身份双开并发授权！
func TestRound7_P0_03_HardLinkAnchorAliasAndDBInstanceExclusivity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db1Path := filepath.Join(dir, "live.db")
	db2Path := filepath.Join(dir, "bak.db")
	realAnchorPath := filepath.Join(dir, "state.anchor")

	db1, err := OpenLocalState(ctx, LocalStateConfig{Path: db1Path, Anchor: NewFileAnchor(realAnchorPath)})
	if err != nil {
		t.Fatalf("OpenLocalState live: %v", err)
	}
	defer db1.Close()
	if _, err := db1.Backup(ctx, db2Path); err != nil {
		t.Fatalf("Backup: %v", err)
	}

	// 1. 硬链接别名打开必须被 Nlink > 1 硬拒 ErrRecoveryRequired！
	hardAlias := filepath.Join(dir, "state.anchor.hard")
	if err := os.Link(realAnchorPath, hardAlias); err != nil {
		t.Skipf("hard link unavailable: %v", err)
	}
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: db2Path, Anchor: NewFileAnchor(hardAlias)}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Round 7 P0-03 regression: hardlink anchor alias must fail with ErrRecoveryRequired, got: %v", err)
	}
	// 原句柄在硬链接仍存在时尝试推进外锚（AuthorizeOutboundAction）也必须拒绝分叉！
	if err := db1.AuthorizeOutboundAction(ctx, db1.ControlGeneration(), []ScopeStopCheck{{ScopeKey: "agent:w1"}}, "", nil); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Round 7 P0-03 regression: live Save under Nlink>1 must fail ErrRecoveryRequired, got: %v", err)
	}
	_ = os.Remove(hardAlias)

	// 2. 即使将外锚复制为单独文件（Nlink == 1），同进程内按稳定 DBInstanceID 互斥仍阻止双开！
	copiedAnchor := filepath.Join(dir, "copied.anchor")
	rawAnchor, _ := os.ReadFile(realAnchorPath)
	_ = os.WriteFile(copiedAnchor, rawAnchor, 0o600)
	if _, err := OpenLocalState(ctx, LocalStateConfig{Path: db2Path, Anchor: NewFileAnchor(copiedAnchor)}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Round 7 P0-03 regression: duplicate DBInstanceID via copied anchor must fail ErrRecoveryRequired, got: %v", err)
	}
}

// =========================================================================
// 八轮跨模型红队终审（#159）P0-02 配对回归验证
// =========================================================================

// TestRound8_P0_02_V5PairedRecoveryRestartAndLegacyIncompletePersistence 回归验证八轮 P0-02：
// 旧备（不含 A 行，活库 B@3、A 曾 running@1 后最终 stopped@2）只对账无关 B 退出 recovery_pending 后：
// 1. 原句柄继续二次对账 A running@1 -> 必报 ErrRecoveryRequired，待发=0；
// 2. 关闭后正常重开原库原锚 -> LegacyMigrationIncomplete 保持 true，ScopeCoverageComplete/ScopeStatesComplete 严禁翻真，
//    二次对账 A running@1 仍必报 ErrRecoveryRequired，授权与派发均失败，待发=0；
// 3. 独立对照：先用最新活库打开完成完整迁移再恢复旧备 -> 采集到 A:2 下限，二次对账报 ErrRevisionConflict，A 保持 stopped@2，待发=0。
func TestRound8_P0_02_V5PairedRecoveryRestartAndLegacyIncompletePersistence(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	srcDB := filepath.Join(srcDir, "live.db")
	bakPath := filepath.Join(srcDir, "bak-no-a.db")
	latestPath := filepath.Join(srcDir, "latest-a-stopped2.db")
	srcAnchor := filepath.Join(srcDir, "live.anchor")

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: srcDB, Anchor: NewFileAnchor(srcAnchor)})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := db.TriggerStop(ctx, "agent:b", "other"); err != nil {
			t.Fatalf("TriggerStop b: %v", err)
		}
	}
	if err := db.AdvanceAuthEpoch(ctx, 8); err != nil {
		t.Fatalf("AdvanceAuthEpoch: %v", err)
	}
	// 在 A 尚无停锁行时做热备（对应 TestEightV5PairedRecovery）。
	if _, err := db.Backup(ctx, bakPath); err != nil {
		t.Fatalf("Backup bak: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "agent:a", "first"); err != nil {
		t.Fatalf("TriggerStop a1: %v", err)
	}
	if err := db.ClearStop(ctx, "agent:a", 1); err != nil {
		t.Fatalf("ClearStop a1: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "agent:a", "second"); err != nil {
		t.Fatalf("TriggerStop a2: %v", err)
	}
	if _, err := db.Backup(ctx, latestPath); err != nil {
		t.Fatalf("Backup latest: %v", err)
	}
	curA, ok, err := NewFileAnchor(srcAnchor).Load(ctx)
	if err != nil || !ok {
		t.Fatalf("Load anchor: ok=%v err=%v", ok, err)
	}
	_ = db.Close()

	// 构造第 5 轮旧锚（抹去逐域表及显式完整性/未完成标志）。
	v5 := curA
	v5.ScopeStopFloors = nil
	v5.ScopeStopStates = nil
	v5.ScopeCoverageComplete = false
	v5.ScopeStatesComplete = false
	v5.ScopeCoverageVersion = 0
	v5.LegacyMigrationIncomplete = false
	v5Bytes, _ := json.MarshalIndent(v5, "", "  ")
	bakBytes, _ := os.ReadFile(bakPath)
	latestBytes, _ := os.ReadFile(latestPath)

	baseReq := ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       8,
		ControlGrantRev:    10,
		PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "swarm:s", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
		},
	}

	for _, mode := range []string{"no_restart", "normal_restart", "migrate_live_first"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			aPath := filepath.Join(dir, "state.anchor")
			dPath := filepath.Join(dir, "local.db")
			_ = os.WriteFile(aPath, v5Bytes, 0o600)

			if mode == "migrate_live_first" {
				_ = os.WriteFile(dPath, latestBytes, 0o600)
				live, err := OpenLocalState(ctx, LocalStateConfig{Path: dPath, Anchor: NewFileAnchor(aPath)})
				if err != nil {
					t.Fatalf("live migrate open: %v", err)
				}
				_ = live.Close()
				for _, s := range []string{"-wal", "-shm"} {
					_ = os.Remove(dPath + s)
				}
			}

			_ = os.WriteFile(dPath, bakBytes, 0o600)
			r, err := OpenLocalState(ctx, LocalStateConfig{Path: dPath, Anchor: NewFileAnchor(aPath), RestoreMode: true})
			if err != nil {
				t.Fatalf("RestoreMode open: %v", err)
			}
			defer func() {
				if r != nil {
					_ = r.Close()
				}
			}()

			// 第一次仅对账无关作用域 agent:b (stopped@3)，退出 recovery_pending。
			first := baseReq
			first.VerifiedScopes = baseReq.VerifiedScopes[3:]
			if _, err := r.ReconcileAndOpenAdmission(ctx, first); err != nil {
				t.Fatalf("partial stopped reconcile: %v", err)
			}

			if mode == "normal_restart" {
				if err := r.Close(); err != nil {
					t.Fatalf("Close before normal restart: %v", err)
				}
				r, err = OpenLocalState(ctx, LocalStateConfig{Path: dPath, Anchor: NewFileAnchor(aPath)})
				if err != nil {
					t.Fatalf("normal restart open: %v", err)
				}
				reopenedAnchor, _, err := NewFileAnchor(aPath).Load(ctx)
				if err != nil {
					t.Fatalf("load reopened anchor: %v", err)
				}
				if reopenedAnchor.ScopeCoverageComplete || reopenedAnchor.ScopeStatesComplete || !reopenedAnchor.LegacyMigrationIncomplete {
					t.Fatalf("Round 8 P0-02 regression: normal restart after partial legacy restore must NOT flip completeness true, got %+v", reopenedAnchor)
				}
			}

			// 第二次携带历史 running@1 与更高控制代 11 对账：绝不可放行已停的 agent:a！
			next := baseReq
			next.ControlGrantRev++
			_, recErr := r.ReconcileAndOpenAdmission(ctx, next)
			if mode == "migrate_live_first" {
				// 先迁移活库后有完整下限 A:2，非恢复态或恢复态均保持 stopped@2！
				st, ok, err := r.GetStopState(ctx, "agent:a")
				if err != nil || !ok || st.DesiredState != "stopped" || st.StopEpoch < 2 {
					t.Fatalf("migrate_live_first expected agent:a stopped@>=2, got ok=%v st=%+v err=%v", ok, st, err)
				}
			} else {
				if !errors.Is(recErr, ErrRecoveryRequired) {
					t.Fatalf("Round 8 P0-02 regression (%s): expected ErrRecoveryRequired, got: %v", mode, recErr)
				}
			}

			if err := r.AuthorizeOutboundAction(ctx, r.ControlGeneration(), []ScopeStopCheck{
				{ScopeKey: "node:n"}, {ScopeKey: "swarm:s"}, {ScopeKey: "agent:a", ExpectedStopEpoch: 1},
			}, "", nil); err == nil {
				t.Fatalf("Round 8 P0-02 regression (%s): AuthorizeOutboundAction must fail", mode)
			}
			if err := r.BeginDispatch(ctx, DispatchRecord{
				CardID: "c-r8", CardRev: 1, OpKey: "op-r8", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
			}); err == nil {
				t.Fatalf("Round 8 P0-02 regression (%s): BeginDispatch must fail", mode)
			}
			if pending, err := r.ListPendingDispatches(ctx); err != nil || len(pending) != 0 {
				t.Fatalf("Round 8 P0-02 regression (%s): expected 0 pending dispatches, got len=%d err=%v", mode, len(pending), err)
			}
		})
	}
}

// =========================================================================
// 九轮跨模型红队终审（#162）P0-02 旧版局部恢复库原地升级回归验证
// =========================================================================

// TestRound9_P0_02_LegacyRestoredDBInPlaceUpgradeNeverFlipsCompleteness 回归验证九轮 P0-02：
// 1. 模拟第 8 轮已完成 B 局部对账且尚未拥有 legacy_migration_incomplete 列的旧库（restore_epoch>0 / state_generation>1）
//    配缺失完整性标记的旧外锚，原地升级后首次普通开库：
//    - 必须双侧落盘 LegacyMigrationIncomplete=true（Meta() 与外锚均可读出）；
//    - ScopeCoverageComplete / ScopeStatesComplete 必须维持 false；
//    - 随后对账历史 A running@1 必报 ErrRecoveryRequired，授权与 BeginDispatch 失败，待发=0；
// 2. 正对照：从未经历恢复/对账的连续活库（state_generation=1 / restore_epoch=0 / reconciled_ctrl_gen=0）配旧外锚首次升级，
//    正常完成迁移置 ScopeCoverageComplete=true / ScopeStatesComplete=true 且完整采集 A:2 下限。
func TestRound9_P0_02_LegacyRestoredDBInPlaceUpgradeNeverFlipsCompleteness(t *testing.T) {
	ctx := context.Background()

	// 1. 旧版局部对账库（无 legacy_migration_incomplete 标志、有 restore_epoch>0 & state_generation>1）原地升级。
	t.Run("legacy_partial_restored_inplace_upgrade", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "local.db")
		bakPath := filepath.Join(dir, "bak-no-a.db")
		anchorPath := filepath.Join(dir, "state.anchor")

		db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		for i := 0; i < 3; i++ {
			_, _ = db.TriggerStop(ctx, "agent:b", "b")
		}
		_ = db.AdvanceAuthEpoch(ctx, 8)
		_, _ = db.Backup(ctx, bakPath)
		_, _ = db.TriggerStop(ctx, "agent:a", "a1")
		_ = db.ClearStop(ctx, "agent:a", 1)
		_, _ = db.TriggerStop(ctx, "agent:a", "a2")
		v5Anchor, _, _ := NewFileAnchor(anchorPath).Load(ctx)
		_ = db.Close()

		// 铺入不含 A 的旧备与第 5 轮旧锚，并执行仅含 B 的局部对账。
		v5Anchor.ScopeStopFloors = nil
		v5Anchor.ScopeStopStates = nil
		v5Anchor.ScopeCoverageComplete = false
		v5Anchor.ScopeStatesComplete = false
		v5Anchor.ScopeCoverageVersion = 0
		v5Anchor.LegacyMigrationIncomplete = false
		v5Raw, _ := json.MarshalIndent(v5Anchor, "", "  ")
		for _, s := range []string{"-wal", "-shm"} {
			_ = os.Remove(dbPath + s)
		}
		bakRaw, _ := os.ReadFile(bakPath)
		_ = os.WriteFile(dbPath, bakRaw, 0o600)
		_ = os.WriteFile(anchorPath, v5Raw, 0o600)

		r, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath), RestoreMode: true})
		if err != nil {
			t.Fatalf("RestoreMode open: %v", err)
		}
		if _, err := r.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
			MinStopEpoch: 3, MinAuthEpoch: 8, ControlGrantRev: 10, PendingOpsVerified: true,
			VerifiedScopes: []ReconciledScopeState{{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"}},
		}); err != nil {
			t.Fatalf("partial reconcile B: %v", err)
		}
		// 模拟第 8 轮旧版遗留现场：DB 与外锚均尚未存在 legacy_migration_incomplete（置回 0 / false），
		// 但 DB 保留了真实的 restore_epoch>0、state_generation>1、reconciled_ctrl_gen>0 且外锚缺完整性标记！
		if _, err := r.db.ExecContext(ctx, "UPDATE _localstore_meta SET legacy_migration_incomplete = 0 WHERE id = 1"); err != nil {
			t.Fatalf("clear legacy_migration_incomplete col: %v", err)
		}
		r8Anchor, _, err := NewFileAnchor(anchorPath).Load(ctx)
		if err != nil {
			t.Fatalf("load anchor: %v", err)
		}
		_ = r.Close()
		r8Anchor.LegacyMigrationIncomplete = false
		r8Anchor.ScopeCoverageComplete = false
		r8Anchor.ScopeStatesComplete = false
		r8Anchor.ScopeCoverageVersion = 0
		r8Raw, _ := json.MarshalIndent(r8Anchor, "", "  ")
		_ = os.WriteFile(anchorPath, r8Raw, 0o600)

		// 第 9/10 轮首次原地普通开库：绝不可误将其当作可信活库把完整标志翻真！
		upgraded, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("upgraded normal open: %v", err)
		}
		defer upgraded.Close()

		meta, err := upgraded.Meta(ctx)
		if err != nil {
			t.Fatalf("Meta: %v", err)
		}
		afterAnchor, _, err := NewFileAnchor(anchorPath).Load(ctx)
		if err != nil {
			t.Fatalf("load anchor after upgrade: %v", err)
		}
		if !meta.LegacyMigrationIncomplete || !afterAnchor.LegacyMigrationIncomplete || afterAnchor.ScopeCoverageComplete || afterAnchor.ScopeStatesComplete {
			t.Fatalf("Round 9 P0-02 regression: upgraded partial-restored DB must persist LegacyMigrationIncomplete=true and keep completeness false; meta=%+v anchor=%+v", meta, afterAnchor)
		}

		// 尝试用历史 A running@1 二次对账必被硬拒 ErrRecoveryRequired！
		if _, err := upgraded.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
			MinStopEpoch: 3, MinAuthEpoch: 8, ControlGrantRev: 11, PendingOpsVerified: true,
			VerifiedScopes: []ReconciledScopeState{
				{ScopeKey: "node:n", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "swarm:s", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
				{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
			},
		}); !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("Round 9 P0-02 regression: expected ErrRecoveryRequired, got: %v", err)
		}
		if err := upgraded.AuthorizeOutboundAction(ctx, upgraded.ControlGeneration(), []ScopeStopCheck{
			{ScopeKey: "node:n"}, {ScopeKey: "swarm:s"}, {ScopeKey: "agent:a", ExpectedStopEpoch: 1},
		}, "", nil); err == nil {
			t.Fatal("Round 9 P0-02 regression: AuthorizeOutboundAction must fail")
		}
		if err := upgraded.BeginDispatch(ctx, DispatchRecord{
			CardID: "c-r9", CardRev: 1, OpKey: "op-r9", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
		}); err == nil {
			t.Fatal("Round 9 P0-02 regression: BeginDispatch must fail")
		}
		if pending, err := upgraded.ListPendingDispatches(ctx); err != nil || len(pending) != 0 {
			t.Fatalf("Round 9 P0-02 regression: expected 0 pending dispatches, got len=%d err=%v", len(pending), err)
		}
	})

	// 2. 正对照：从未经历恢复/对账的连续活库配旧外锚首次升级，正常迁移并完整采集 A:2 与 B:3。
	t.Run("continuous_live_db_first_upgrade_succeeds", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "live.db")
		anchorPath := filepath.Join(dir, "live.anchor")

		db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		_, _ = db.TriggerStop(ctx, "agent:a", "a1")
		_ = db.ClearStop(ctx, "agent:a", 1)
		_, _ = db.TriggerStop(ctx, "agent:a", "a2")
		for i := 0; i < 3; i++ {
			_, _ = db.TriggerStop(ctx, "agent:b", "b")
		}
		a, _, _ := NewFileAnchor(anchorPath).Load(ctx)
		_ = db.Close()

		a.ScopeStopFloors = nil
		a.ScopeStopStates = nil
		a.ScopeCoverageComplete = false
		a.ScopeStatesComplete = false
		a.ScopeCoverageVersion = 0
		a.LegacyMigrationIncomplete = false
		raw, _ := json.MarshalIndent(a, "", "  ")
		_ = os.WriteFile(anchorPath, raw, 0o600)

		live, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
		if err != nil {
			t.Fatalf("live upgrade open: %v", err)
		}
		defer live.Close()

		meta, err := live.Meta(ctx)
		if err != nil {
			t.Fatalf("Meta: %v", err)
		}
		upgradedA, _, err := NewFileAnchor(anchorPath).Load(ctx)
		if err != nil {
			t.Fatalf("load anchor: %v", err)
		}
		if meta.LegacyMigrationIncomplete || upgradedA.LegacyMigrationIncomplete || !upgradedA.ScopeCoverageComplete || !upgradedA.ScopeStatesComplete {
			t.Fatalf("continuous live DB upgrade must complete cleanly: meta=%+v anchor=%+v", meta, upgradedA)
		}
		if upgradedA.ScopeStopFloors["agent:a"] != 2 || upgradedA.ScopeStopFloors["agent:b"] != 3 {
			t.Fatalf("expected migrated ScopeStopFloors a=2,b=3, got %v", upgradedA.ScopeStopFloors)
		}
		if upgradedA.ScopeCoverageVersion != currentScopeCoverageVersion {
			t.Fatalf("expected migrated ScopeCoverageVersion=%d, got %d", currentScopeCoverageVersion, upgradedA.ScopeCoverageVersion)
		}
	})
}

// =========================================================================
// 十轮跨模型红队终审（#167）P0-02 链式升级 v8 -> v9(误置 true/true) -> 本版回归验证
// =========================================================================

// TestRound10_P0_02_ChainedV8ToV9FalseCompleteToCurrentUpgrade 回归验证十轮 P0-02：
// 模拟第 8 轮旧备局部对账后经第 9 轮普通重开将外锚错误写为 ScopeCoverageComplete=true, ScopeStatesComplete=true（无版本背书 ScopeCoverageVersion=0）：
// 本版首次普通开库必须识别 ScopeCoverageVersion < 2 且存在恢复痕迹（restore_epoch>0 / reconciled_ctrl_gen>0），
// 强制降级双侧落盘 LegacyMigrationIncomplete=true、ScopeCoverageComplete=false、ScopeStatesComplete=false、ScopeCoverageVersion=0，
// 并硬拒历史 A running@1 对账（ErrRecoveryRequired），确保待发=0！
func TestRound10_P0_02_ChainedV8ToV9FalseCompleteToCurrentUpgrade(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local.db")
	bakPath := filepath.Join(dir, "bak-no-a.db")
	anchorPath := filepath.Join(dir, "state.anchor")

	db, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	for i := 0; i < 3; i++ {
		_, _ = db.TriggerStop(ctx, "agent:b", "b")
	}
	_ = db.AdvanceAuthEpoch(ctx, 8)
	_, _ = db.Backup(ctx, bakPath)
	_, _ = db.TriggerStop(ctx, "agent:a", "a1")
	_ = db.ClearStop(ctx, "agent:a", 1)
	_, _ = db.TriggerStop(ctx, "agent:a", "a2")
	v5Anchor, _, _ := NewFileAnchor(anchorPath).Load(ctx)
	_ = db.Close()

	// 1. 模拟第 8 轮在旧备上完成 B 局部对账。
	v5Anchor.ScopeStopFloors = nil
	v5Anchor.ScopeStopStates = nil
	v5Anchor.ScopeCoverageComplete = false
	v5Anchor.ScopeStatesComplete = false
	v5Anchor.ScopeCoverageVersion = 0
	v5Anchor.LegacyMigrationIncomplete = false
	v5Raw, _ := json.MarshalIndent(v5Anchor, "", "  ")
	for _, s := range []string{"-wal", "-shm"} {
		_ = os.Remove(dbPath + s)
	}
	bakRaw, _ := os.ReadFile(bakPath)
	_ = os.WriteFile(dbPath, bakRaw, 0o600)
	_ = os.WriteFile(anchorPath, v5Raw, 0o600)

	r, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath), RestoreMode: true})
	if err != nil {
		t.Fatalf("RestoreMode open: %v", err)
	}
	if _, err := r.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch: 3, MinAuthEpoch: 8, ControlGrantRev: 10, PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"}},
	}); err != nil {
		t.Fatalf("partial reconcile B: %v", err)
	}
	// 2. 模拟第 9 轮误升级后的落盘现场：DB 仍为 legacy_migration_incomplete=0，
	//    外锚被第 9 轮错误置成 ScopeCoverageComplete=true, ScopeStatesComplete=true，但 ScopeCoverageVersion=0！
	if _, err := r.db.ExecContext(ctx, "UPDATE _localstore_meta SET legacy_migration_incomplete = 0 WHERE id = 1"); err != nil {
		t.Fatalf("reset legacy col: %v", err)
	}
	taintedV9Anchor, _, err := NewFileAnchor(anchorPath).Load(ctx)
	if err != nil {
		t.Fatalf("load anchor: %v", err)
	}
	_ = r.Close()
	taintedV9Anchor.LegacyMigrationIncomplete = false
	taintedV9Anchor.ScopeCoverageComplete = true
	taintedV9Anchor.ScopeStatesComplete = true
	taintedV9Anchor.ScopeCoverageVersion = 0
	taintedRaw, _ := json.MarshalIndent(taintedV9Anchor, "", "  ")
	_ = os.WriteFile(anchorPath, taintedRaw, 0o600)

	// 3. 本版首次普通开库：必须无视第 9 轮虚假完整位，强制降级双侧落盘 LegacyMigrationIncomplete=true！
	cur, err := OpenLocalState(ctx, LocalStateConfig{Path: dbPath, Anchor: NewFileAnchor(anchorPath)})
	if err != nil {
		t.Fatalf("current open after chained v8->v9: %v", err)
	}
	defer cur.Close()

	meta, err := cur.Meta(ctx)
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	afterAnchor, _, err := NewFileAnchor(anchorPath).Load(ctx)
	if err != nil {
		t.Fatalf("load anchor: %v", err)
	}
	if !meta.LegacyMigrationIncomplete || !afterAnchor.LegacyMigrationIncomplete ||
		afterAnchor.ScopeCoverageComplete || afterAnchor.ScopeStatesComplete || afterAnchor.ScopeCoverageVersion != 0 {
		t.Fatalf("Round 10 P0-02 regression: chained v8->v9 must downgrade to incomplete; meta=%+v anchor=%+v", meta, afterAnchor)
	}

	// 4. 随后以历史 A running@1 二次对账必被硬拒 ErrRecoveryRequired，授权与派发均失败，待发=0！
	if _, err := cur.ReconcileAndOpenAdmission(ctx, ReconcileRequest{
		MinStopEpoch: 3, MinAuthEpoch: 8, ControlGrantRev: 11, PendingOpsVerified: true,
		VerifiedScopes: []ReconciledScopeState{
			{ScopeKey: "node:n", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "swarm:s", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "agent:a", StopEpoch: 1, DesiredState: "running"},
			{ScopeKey: "agent:b", StopEpoch: 3, DesiredState: "stopped"},
		},
	}); !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("Round 10 P0-02 regression: expected ErrRecoveryRequired, got: %v", err)
	}
	if err := cur.AuthorizeOutboundAction(ctx, cur.ControlGeneration(), []ScopeStopCheck{
		{ScopeKey: "node:n"}, {ScopeKey: "swarm:s"}, {ScopeKey: "agent:a", ExpectedStopEpoch: 1},
	}, "", nil); err == nil {
		t.Fatal("Round 10 P0-02 regression: AuthorizeOutboundAction must fail")
	}
	if err := cur.BeginDispatch(ctx, DispatchRecord{
		CardID: "c-r10", CardRev: 1, OpKey: "op-r10", ScopeKey: "agent:a", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
	}); err == nil {
		t.Fatal("Round 10 P0-02 regression: BeginDispatch must fail")
	}
	if pending, err := cur.ListPendingDispatches(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("Round 10 P0-02 regression: expected 0 pending dispatches, got len=%d err=%v", len(pending), err)
	}
}
