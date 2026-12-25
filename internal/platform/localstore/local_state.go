package localstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const defaultBusyTimeout = 5 * time.Second

// Migration 表示由业务模块注册到自身命名空间的 Schema 迁移。
type Migration struct {
	Scope   string
	Version int
	SQL     string
}

// PragmaStatus 记录 SQLite 连接实际生效的持久性与锁参数。
type PragmaStatus struct {
	JournalMode string
	Synchronous int
	BusyTimeout int
}

// BackupManifest 记录一次一致性热备的代次快照清单。
type BackupManifest struct {
	Path            string `json:"path"`
	StateGeneration uint64 `json:"state_generation"`
	StopEpoch       uint64 `json:"stop_epoch"`
	AuthEpoch       uint64 `json:"auth_epoch"`
}

// LocalStateConfig 配置不可重建节点执行态库 local-state.db。
type LocalStateConfig struct {
	Path        string
	BusyTimeout time.Duration
	Anchor      GenerationAnchor
	Migrations  []Migration
	// RestoreMode 为 true 时表示显式从备份恢复启动，强制先关闭本地准入直到完成代次对账。
	RestoreMode bool
}

// LocalStateDB 统一管理 local-state.db 生命周期、事务串行化、外锚校验与恢复闸门。
// 零业务逻辑，对外绝不暴露原始 *sql.DB 或 *sql.Tx。
type LocalStateDB struct {
	path            string
	db              *sql.DB
	anchor          GenerationAnchor
	admissionClosed atomic.Bool
	writeMu         sync.Mutex
	watchMu         sync.RWMutex
	closed          bool
	watchers        map[string]map[uint64]*kvWatcher
	nextWatchID     uint64
}

type kvWatcher struct {
	prefix string
	ch     chan KVEvent
}

// OpenLocalState 打开并校验 local-state.db；遇到缺库、损坏或旧备回滚时绝不静默归零。
func OpenLocalState(ctx context.Context, cfg LocalStateConfig) (*LocalStateDB, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("%w: empty local-state.db path", ErrLocalStateLost)
	}
	if cfg.BusyTimeout <= 0 {
		cfg.BusyTimeout = defaultBusyTimeout
	}

	var anchored AnchorState
	var hasAnchor bool
	if cfg.Anchor != nil {
		var err error
		anchored, hasAnchor, err = cfg.Anchor.Load(ctx)
		if err != nil {
			return nil, &LocalStateLostError{
				Reason:            "failed to read external state_generation anchor",
				DamagedCategories: DefaultDamagedCategories,
				Hint:              "check external anchor path permissions and integrity before restarting",
				RecoveryRequired:  true,
				Cause:             err,
			}
		}
	}

	_, statErr := os.Stat(cfg.Path)
	dbExists := statErr == nil
	if !dbExists && !errors.Is(statErr, os.ErrNotExist) {
		return nil, &LocalStateLostError{
			Reason:            "failed to stat local-state.db",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "inspect filesystem permissions and disk health",
			Cause:             statErr,
		}
	}
	// 外锚存在且大于 0，但本地库文件被删除：严禁静默建空库冒充恢复成功。
	if !dbExists && hasAnchor && anchored.StateGeneration > 0 {
		return nil, &LocalStateLostError{
			Reason:             "local-state.db missing while external state_generation anchor exists",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			ActualGeneration:   0,
			Hint:               "restore from verified backup with RestoreMode and reconcile stop_epoch/auth_epoch",
			RecoveryRequired:   true,
		}
	}

	if err := os.MkdirAll(filepath.Dir(cfg.Path), 0o700); err != nil {
		return nil, err
	}

	db, err := openSQLite(cfg.Path, cfg.BusyTimeout, true)
	if err != nil {
		return nil, &LocalStateLostError{
			Reason:            "failed to open local-state.db",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "verify local-state.db is not corrupted or read-only",
			Cause:             err,
		}
	}

	// 启动即运行完整性自检，拦截头部随机破坏或损坏页。
	if err := verifySQLiteIntegrity(ctx, db); err != nil {
		_ = db.Close()
		return nil, &LocalStateLostError{
			Reason:             "local-state.db integrity check failed",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			Hint:               "local-state.db is corrupted; keep copy for forensics and recover manually",
			RecoveryRequired:   true,
			Cause:              err,
		}
	}

	store := &LocalStateDB{
		path:     cfg.Path,
		db:       db,
		anchor:   cfg.Anchor,
		watchers: make(map[string]map[uint64]*kvWatcher),
	}
	if cfg.RestoreMode {
		store.admissionClosed.Store(true)
	}

	if err := store.applyCoreSchema(ctx); err != nil {
		_ = db.Close()
		return nil, &LocalStateLostError{
			Reason:            "failed to initialize local-state.db core schema",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "check disk space, write permissions, and file integrity",
			Cause:             err,
		}
	}

	if err := store.applyMigrations(ctx, cfg.Migrations); err != nil {
		_ = db.Close()
		return nil, err
	}

	if err := store.verifyAndSyncAnchor(ctx, anchored, hasAnchor, cfg.RestoreMode); err != nil {
		_ = db.Close()
		return nil, err
	}

	return store, nil
}

func openSQLite(path string, busyTimeout time.Duration, fullSync bool) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// 单连接串行写者：消除同进程内 SQLITE_BUSY 锁竞争，保证原子事务严格线性化。
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	syncMode := "NORMAL"
	if fullSync {
		syncMode = "FULL"
	}
	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d;", busyTimeout.Milliseconds()),
		"PRAGMA journal_mode = WAL;",
		fmt.Sprintf("PRAGMA synchronous = %s;", syncMode),
		"PRAGMA foreign_keys = ON;",
	}
	for _, stmt := range pragmas {
		if _, err := db.Exec(stmt); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func verifySQLiteIntegrity(ctx context.Context, db *sql.DB) error {
	var result string
	if err := db.QueryRowContext(ctx, "PRAGMA quick_check;").Scan(&result); err != nil {
		return err
	}
	if strings.ToLower(strings.TrimSpace(result)) != "ok" {
		return fmt.Errorf("sqlite quick_check returned: %s", result)
	}
	return nil
}

func (s *LocalStateDB) applyCoreSchema(ctx context.Context) error {
	const coreDDL = `
CREATE TABLE IF NOT EXISTS _localstore_meta (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	state_generation INTEGER NOT NULL,
	max_stop_epoch INTEGER NOT NULL,
	min_auth_epoch INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS _localstore_migrations (
	scope TEXT NOT NULL,
	version INTEGER NOT NULL,
	applied_at INTEGER NOT NULL,
	PRIMARY KEY (scope, version)
);

CREATE TABLE IF NOT EXISTS _localstore_kv (
	bucket TEXT NOT NULL,
	key TEXT NOT NULL,
	value BLOB NOT NULL,
	rev INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (bucket, key)
);

CREATE TABLE IF NOT EXISTS _localstore_stop_locks (
	scope_key TEXT PRIMARY KEY,
	stop_epoch INTEGER NOT NULL,
	desired_state TEXT NOT NULL,
	reason TEXT NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS _localstore_dispatch_locks (
	card_id TEXT NOT NULL,
	card_rev INTEGER NOT NULL,
	op_key TEXT NOT NULL,
	scope_key TEXT NOT NULL,
	expected_stop_epoch INTEGER NOT NULL,
	request_key_json BLOB NOT NULL,
	outcome TEXT NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (card_id, card_rev)
);

CREATE TABLE IF NOT EXISTS _localstore_outbox (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	author_agent TEXT NOT NULL,
	target_scope TEXT NOT NULL,
	op_id TEXT NOT NULL,
	intent_digest BLOB NOT NULL,
	payload BLOB NOT NULL,
	status TEXT NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	receipt_ref TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	UNIQUE (author_agent, target_scope, op_id)
);

CREATE INDEX IF NOT EXISTS _idx_localstore_outbox_queue
	ON _localstore_outbox (author_agent, target_scope, seq);

CREATE TABLE IF NOT EXISTS _localstore_monotonic (
	namespace TEXT NOT NULL,
	key TEXT NOT NULL,
	value INTEGER NOT NULL,
	payload BLOB,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (namespace, key)
);
`
	_, err := s.db.ExecContext(ctx, coreDDL)
	return err
}

func (s *LocalStateDB) applyMigrations(ctx context.Context, migrations []Migration) error {
	if len(migrations) == 0 {
		return nil
	}
	sorted := append([]Migration(nil), migrations...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Scope != sorted[j].Scope {
			return sorted[i].Scope < sorted[j].Scope
		}
		return sorted[i].Version < sorted[j].Version
	})

	for _, m := range sorted {
		if m.Scope == "" || strings.HasPrefix(m.Scope, "_") || m.Version <= 0 {
			return fmt.Errorf("%w: invalid migration scope=%q version=%d", ErrScopeViolation, m.Scope, m.Version)
		}
		var exists int
		err := s.db.QueryRowContext(ctx,
			"SELECT 1 FROM _localstore_migrations WHERE scope = ? AND version = ?",
			m.Scope, m.Version,
		).Scan(&exists)
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply migration %s@%d: %w", m.Scope, m.Version, err)
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO _localstore_migrations (scope, version, applied_at) VALUES (?, ?, ?)",
			m.Scope, m.Version, time.Now().UnixNano(),
		); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (s *LocalStateDB) verifyAndSyncAnchor(ctx context.Context, anchored AnchorState, hasAnchor bool, restoreMode bool) error {
	var gen, stopEpoch, authEpoch uint64
	err := s.db.QueryRowContext(ctx,
		"SELECT state_generation, max_stop_epoch, min_auth_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&gen, &stopEpoch, &authEpoch)

	now := time.Now().UnixNano()
	if errors.Is(err, sql.ErrNoRows) {
		if hasAnchor && anchored.StateGeneration > 0 {
			return &LocalStateLostError{
				Reason:             "local-state.db metadata missing while external anchor exists",
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				ActualGeneration:   0,
				Hint:               "do not re-initialize empty local-state.db; recover manually",
				RecoveryRequired:   true,
			}
		}
		gen, stopEpoch, authEpoch = 1, 0, 0
		if _, err := s.db.ExecContext(ctx,
			"INSERT INTO _localstore_meta (id, state_generation, max_stop_epoch, min_auth_epoch, updated_at) VALUES (1, ?, ?, ?, ?)",
			gen, stopEpoch, authEpoch, now,
		); err != nil {
			return err
		}
		if s.anchor != nil {
			return s.anchor.Save(ctx, AnchorState{
				StateGeneration: gen,
				MinStopEpoch:    stopEpoch,
				MinAuthEpoch:    authEpoch,
			})
		}
		return nil
	}
	if err != nil {
		return err
	}

	if hasAnchor {
		rolledBack := gen < anchored.StateGeneration ||
			stopEpoch < anchored.MinStopEpoch ||
			authEpoch < anchored.MinAuthEpoch
		if rolledBack && !restoreMode {
			s.admissionClosed.Store(true)
			return &LocalStateLostError{
				Reason:             "old backup rollback detected via external state_generation/epoch anchor",
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				ActualGeneration:   gen,
				Hint:               "admission closed; reopen in RestoreMode and reconcile stop_epoch/auth_epoch with authority",
				RecoveryRequired:   true,
			}
		}
		// 显式恢复模式下同样保持准入关闭，直到调用方核对最新停止代与授权代并推进 state_generation。
		if rolledBack && restoreMode {
			s.admissionClosed.Store(true)
			return nil
		}
	}

	// 数据库自身代次领先外锚（例如上次落库成功但写外锚前崩溃）：同步推进外锚。
	if s.anchor != nil && (!hasAnchor || gen > anchored.StateGeneration || stopEpoch > anchored.MinStopEpoch || authEpoch > anchored.MinAuthEpoch) {
		return s.anchor.Save(ctx, AnchorState{
			StateGeneration: gen,
			MinStopEpoch:    stopEpoch,
			MinAuthEpoch:    authEpoch,
		})
	}
	return nil
}

// VerifyPragmas 返回并核验当前 local-state.db 的真实 PRAGMA 状态。
func (s *LocalStateDB) VerifyPragmas(ctx context.Context) (PragmaStatus, error) {
	var st PragmaStatus
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&st.JournalMode); err != nil {
		return st, err
	}
	if err := s.db.QueryRowContext(ctx, "PRAGMA synchronous;").Scan(&st.Synchronous); err != nil {
		return st, err
	}
	if err := s.db.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&st.BusyTimeout); err != nil {
		return st, err
	}
	st.JournalMode = strings.ToLower(strings.TrimSpace(st.JournalMode))
	return st, nil
}

// AdmissionClosed 返回当前节点本地准入闸门是否处于关闭态。
func (s *LocalStateDB) AdmissionClosed() bool {
	return s.admissionClosed.Load()
}

// CloseAdmission 显式关闭本地准入（例如进入恢复模式或检测到上层异常时）。
func (s *LocalStateDB) CloseAdmission() {
	s.admissionClosed.Store(true)
}

// ReconcileAndOpenAdmission 在备份恢复核对完权威 stop_epoch 与 auth_epoch 后，推进新代次并重开本地准入。
func (s *LocalStateDB) ReconcileAndOpenAdmission(ctx context.Context, minStopEpoch, minAuthEpoch uint64) (uint64, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var curGen, curStop, curAuth uint64
	if err := s.db.QueryRowContext(ctx,
		"SELECT state_generation, max_stop_epoch, min_auth_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&curGen, &curStop, &curAuth); err != nil {
		return 0, err
	}

	nextGen := curGen + 1
	if s.anchor != nil {
		if anchored, ok, err := s.anchor.Load(ctx); err != nil {
			return 0, err
		} else if ok {
			if anchored.StateGeneration >= nextGen {
				nextGen = anchored.StateGeneration + 1
			}
			if anchored.MinStopEpoch > minStopEpoch {
				minStopEpoch = anchored.MinStopEpoch
			}
			if anchored.MinAuthEpoch > minAuthEpoch {
				minAuthEpoch = anchored.MinAuthEpoch
			}
		}
	}
	if curStop > minStopEpoch {
		minStopEpoch = curStop
	}
	if curAuth > minAuthEpoch {
		minAuthEpoch = curAuth
	}

	if _, err := s.db.ExecContext(ctx,
		"UPDATE _localstore_meta SET state_generation = ?, max_stop_epoch = ?, min_auth_epoch = ?, updated_at = ? WHERE id = 1",
		nextGen, minStopEpoch, minAuthEpoch, time.Now().UnixNano(),
	); err != nil {
		return 0, err
	}
	if s.anchor != nil {
		if err := s.anchor.Save(ctx, AnchorState{
			StateGeneration: nextGen,
			MinStopEpoch:    minStopEpoch,
			MinAuthEpoch:    minAuthEpoch,
		}); err != nil {
			return 0, err
		}
	}
	s.admissionClosed.Store(false)
	return nextGen, nil
}

// Meta 返回当前库内记录的 (state_generation, max_stop_epoch, min_auth_epoch)。
func (s *LocalStateDB) Meta(ctx context.Context) (AnchorState, error) {
	var st AnchorState
	err := s.db.QueryRowContext(ctx,
		"SELECT state_generation, max_stop_epoch, min_auth_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&st.StateGeneration, &st.MinStopEpoch, &st.MinAuthEpoch)
	return st, err
}

// AdvanceAuthEpoch 持久化推进已观测到的最小授权/撤权代次并同步外锚。
func (s *LocalStateDB) AdvanceAuthEpoch(ctx context.Context, authEpoch uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	st, err := s.bumpMetaInTx(ctx, tx, 0, authEpoch)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if s.anchor != nil {
		return s.anchor.Save(ctx, st)
	}
	return nil
}

func (s *LocalStateDB) bumpMetaInTx(ctx context.Context, tx *sql.Tx, stopEpoch, authEpoch uint64) (AnchorState, error) {
	var st AnchorState
	if err := tx.QueryRowContext(ctx,
		"SELECT state_generation, max_stop_epoch, min_auth_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&st.StateGeneration, &st.MinStopEpoch, &st.MinAuthEpoch); err != nil {
		return st, err
	}
	st.StateGeneration++
	if stopEpoch > st.MinStopEpoch {
		st.MinStopEpoch = stopEpoch
	}
	if authEpoch > st.MinAuthEpoch {
		st.MinAuthEpoch = authEpoch
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_meta SET state_generation = ?, max_stop_epoch = ?, min_auth_epoch = ?, updated_at = ? WHERE id = 1",
		st.StateGeneration, st.MinStopEpoch, st.MinAuthEpoch, time.Now().UnixNano(),
	); err != nil {
		return st, err
	}
	return st, nil
}

// Backup 执行 SQLite 在线一致性热备（VACUUM INTO），返回代次清单。
func (s *LocalStateDB) Backup(ctx context.Context, destPath string) (BackupManifest, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
		return BackupManifest{}, err
	}
	_ = os.Remove(destPath)

	st, err := s.Meta(ctx)
	if err != nil {
		return BackupManifest{}, err
	}
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", destPath); err != nil {
		return BackupManifest{}, err
	}
	return BackupManifest{
		Path:            destPath,
		StateGeneration: st.StateGeneration,
		StopEpoch:       st.MinStopEpoch,
		AuthEpoch:       st.MinAuthEpoch,
	}, nil
}

// Close 关闭底层数据库连接并关闭所有 KV Watch 通道。
func (s *LocalStateDB) Close() error {
	s.watchMu.Lock()
	s.closed = true
	for bucket, subs := range s.watchers {
		for id, w := range subs {
			close(w.ch)
			delete(subs, id)
		}
		delete(s.watchers, bucket)
	}
	s.watchMu.Unlock()
	return s.db.Close()
}

// ScopedStore 为单一业务模块（如 M3 collab 或 M4 runtime）提供受限事务入口，严禁暴露通用 *sql.Tx。
type ScopedStore struct {
	parent *LocalStateDB
	scope  string
}

// ScopedTx 封装受限 SQL 执行能力，模块仅可在注册作用域内读写自有表。
type ScopedTx struct {
	tx    *sql.Tx
	scope string
}

// Scope 返回绑定到指定模块作用域的受限存储句柄。
func (s *LocalStateDB) Scope(module string) (*ScopedStore, error) {
	if module == "" || strings.HasPrefix(module, "_") {
		return nil, fmt.Errorf("%w: invalid scope %q", ErrScopeViolation, module)
	}
	return &ScopedStore{parent: s, scope: module}, nil
}

// InTx 在本地准入开放时以单写者事务执行模块自有读写；准入关闭时直接拒绝。
func (sc *ScopedStore) InTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	if sc.parent.AdmissionClosed() {
		return ErrAdmissionClosed
	}
	return sc.runTx(ctx, fn)
}

// ControlTx 用于 STOP/清理/对账等高优控制事务，即使准入关闭也允许执行。
func (sc *ScopedStore) ControlTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	return sc.runTx(ctx, fn)
}

func (sc *ScopedStore) runTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	sc.parent.writeMu.Lock()
	defer sc.parent.writeMu.Unlock()

	tx, err := sc.parent.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	stx := &ScopedTx{tx: tx, scope: sc.scope}
	if err := fn(stx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (t *ScopedTx) guardInternalTable(query string) error {
	// 防止业务模块通过受限事务越界篡改保留表或通过 PRAGMA/ATTACH 破坏同步模式与隔离。
	low := strings.ToLower(query)
	if strings.Contains(low, "_localstore_") ||
		strings.Contains(low, "pragma") ||
		strings.Contains(low, "attach") ||
		strings.Contains(low, "detach") {
		return fmt.Errorf("%w: scope %q cannot access reserved _localstore_ tables or pragma/attach", ErrScopeViolation, t.scope)
	}
	return nil
}

func (t *ScopedTx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if err := t.guardInternalTable(query); err != nil {
		return nil, err
	}
	return t.tx.ExecContext(ctx, query, args...)
}

func (t *ScopedTx) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if err := t.guardInternalTable(query); err != nil {
		return nil, err
	}
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *ScopedTx) QueryRow(ctx context.Context, query string, args ...any) (*sql.Row, error) {
	if err := t.guardInternalTable(query); err != nil {
		return nil, err
	}
	return t.tx.QueryRowContext(ctx, query, args...), nil
}
