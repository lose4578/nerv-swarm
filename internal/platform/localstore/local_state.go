package localstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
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

// coreLocalStateTables 列出既有 local-state.db 必须存在的核心保留表（缺表即判定损坏，绝不静默补空表）。
var coreLocalStateTables = []string{
	"_localstore_meta",
	"_localstore_migrations",
	"_localstore_kv",
	"_localstore_stop_locks",
	"_localstore_dispatch_locks",
	"_localstore_outbox",
	"_localstore_monotonic",
}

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
	CommitSeq       uint64 `json:"commit_seq"`
	StopEpoch       uint64 `json:"stop_epoch"`
	AuthEpoch       uint64 `json:"auth_epoch"`
}

// ReconciledScopeState 描述经权威核验后需在恢复对账时同步还原的逐作用域控制态。
type ReconciledScopeState struct {
	ScopeKey     string
	StopEpoch    uint64
	DesiredState string // "stopped" 或 "running"；空值或其他值一律按 "stopped" 失败关闭
	Reason       string
}

// VerifiedOutboxOp 表示恢复对账时经权威核查仍允许保留为 PENDING 的单条 Outbox 完整四元组凭据（P0-02）。
type VerifiedOutboxOp struct {
	AuthorAgent  string
	TargetScope  string
	OpID         string
	IntentDigest []byte
}

// ReconcileRequest 承载恢复对账所需的逐作用域控制态与未决操作核查确认（P0-02）。
type ReconcileRequest struct {
	MinStopEpoch       uint64
	MinAuthEpoch       uint64
	ControlGrantRev    uint64
	VerifiedScopes     []ReconciledScopeState
	VerifiedOps        []VerifiedOutboxOp // 完整 (author_agent, target_scope, op_id, intent_digest) 核验白名单
	VerifiedOpIDs      []string           // 已废弃，不再凭裸 op_id 放行历史 PENDING（保留字段避免破坏外部编译）
	PendingOpsVerified bool
}

// LocalStateConfig 配置不可重建节点执行态库 local-state.db。
type LocalStateConfig struct {
	Path        string
	BusyTimeout time.Duration
	Anchor      GenerationAnchor
	Migrations  []Migration
	// RestoreMode 为 true 时表示显式从备份恢复启动，强制持久化 recovery_pending=1 并关闭本地准入直到完成对账。
	RestoreMode bool
	// RequireExisting 为 true 时（已登记老节点）若数据库与外锚同时缺失则拒绝自动初始化（P1-01）。
	RequireExisting bool
}

// LocalStateDB 统一管理 local-state.db 生命周期、事务串行化、外锚校验、模块表隔离与恢复闸门。
// 零业务逻辑，对外绝不暴露原始 *sql.DB 或 *sql.Tx。
type LocalStateDB struct {
	path            string
	db              *sql.DB
	anchor            GenerationAnchor
	ownerRelease      func() error
	dbInstanceRelease func()
	dbInstanceID      string
	admissionClosed atomic.Bool
	recoveryPending atomic.Bool
	controlGen      atomic.Uint64
	writeMu         sync.Mutex
	tableOwners     map[string]string
	watchMu         sync.RWMutex
	closed          bool
	closeCh         chan struct{}
	watchers        map[string]map[uint64]*kvWatcher
	nextWatchID     uint64
	closeHooksMu    sync.Mutex
	closeHooks      map[uint64]func(context.Context) error
	nextCloseHookID uint64
}

type kvWatcher struct {
	pattern   string
	strictSPI bool
	prefix    bool
	ch        chan KVEvent
}

var (
	activeDBInstancesMu sync.Mutex
	activeDBInstances   = make(map[string]bool)
)

func acquireActiveDBInstance(instID string) (func(), error) {
	if instID == "" {
		return nil, nil
	}
	activeDBInstancesMu.Lock()
	if activeDBInstances[instID] {
		activeDBInstancesMu.Unlock()
		return nil, fmt.Errorf("%w: db_instance_id %s is already owned by another active handle in this process", ErrRecoveryRequired, instID)
	}
	activeDBInstances[instID] = true
	activeDBInstancesMu.Unlock()

	curID := instID
	var once sync.Once
	return func() {
		once.Do(func() {
			activeDBInstancesMu.Lock()
			delete(activeDBInstances, curID)
			activeDBInstancesMu.Unlock()
		})
	}, nil
}

func generateDBInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("db-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// OpenLocalState 打开并校验 local-state.db；先只读预检完整性、核心表与外锚，遇缺库/损坏/缺锚/旧备回滚绝不静默归零。
func OpenLocalState(ctx context.Context, cfg LocalStateConfig) (*LocalStateDB, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("%w: empty local-state.db path", ErrLocalStateLost)
	}
	if cfg.BusyTimeout <= 0 {
		cfg.BusyTimeout = defaultBusyTimeout
	}

	// P0-03 + P0-05 根治：按外锚路径获取同进程+跨进程独占活跃写者锁（<anchor>.owner.lock，持有至 Close()），
	// 从根源禁止同外锚双副本或双 Standalone 实例并发执行真实外部副作用！
	var ownerRelease func() error
	if exclusive, ok := cfg.Anchor.(ExclusiveOwnerAnchor); ok {
		var err error
		ownerRelease, err = exclusive.AcquireOwner()
		if err != nil {
			return nil, &LocalStateLostError{
				Reason:            "external anchor already owned by another active writer",
				DamagedCategories: DefaultDamagedCategories,
				Hint:              "ensure only one active nervd/LocalStateDB instance owns this anchor at a time",
				RecoveryRequired:  true,
				Cause:             err,
			}
		}
	}
	openSucceeded := false
	defer func() {
		if !openSucceeded && ownerRelease != nil {
			_ = ownerRelease()
		}
	}()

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

	fi, statErr := os.Stat(cfg.Path)
	dbExists := statErr == nil
	if !dbExists && !errors.Is(statErr, os.ErrNotExist) {
		return nil, &LocalStateLostError{
			Reason:            "failed to stat local-state.db",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "inspect filesystem permissions and disk health",
			Cause:             statErr,
		}
	}

	// P1-01：已登记老节点（RequireExisting=true）即使数据库与外锚同时被删，也绝不允许静默重新初始化。
	if !dbExists && !hasAnchor && cfg.RequireExisting && !cfg.RestoreMode {
		return nil, &LocalStateLostError{
			Reason:            "both local-state.db and external anchor missing on enrolled node",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "re-provision node or restore verified backup with RestoreMode",
			RecoveryRequired:  true,
		}
	}

	// 外锚存在且大于 0，但本地库文件被删除：严禁静默建空库。
	if !dbExists && hasAnchor && (anchored.StateGeneration > 0 || anchored.CommitSeq > 0) {
		return nil, &LocalStateLostError{
			Reason:             "local-state.db missing while external state_generation anchor exists",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			ActualGeneration:   0,
			Hint:               "restore from verified backup with RestoreMode and reconcile scopes/epochs",
			RecoveryRequired:   true,
		}
	}

	// P0-01：若外锚已标记 RecoveryPending=true，在完成权威对账前严禁任何快照以非 RestoreMode 开放准入！
	if hasAnchor && anchored.RecoveryPending && !cfg.RestoreMode {
		return nil, &LocalStateLostError{
			Reason:             "external anchor marks unfinished recovery (recovery_pending=true); refusing any snapshot until reconciled",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			Hint:               "reopen with RestoreMode and complete ReconcileAndOpenAdmission",
			RecoveryRequired:   true,
		}
	}

	// P1-01：既有文件只读预检（在任何写入/DDL 前执行，绝不把 0 字节损坏文件扩成 64KB 或从既有库自建外锚）。
	var preflightMeta localMetaRow
	existingOwners := make(map[string]string)
	if dbExists {
		if fi.Size() == 0 {
			return nil, &LocalStateLostError{
				Reason:             "existing local-state.db is zero bytes (truncated/corrupted)",
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				ActualGeneration:   0,
				Hint:               "do not initialize over zero-byte local-state.db; recover manually",
				RecoveryRequired:   true,
			}
		}
		if cfg.Anchor != nil && !hasAnchor && !cfg.RestoreMode {
			return nil, &LocalStateLostError{
				Reason:            "external state_generation anchor missing for existing local-state.db",
				DamagedCategories: DefaultDamagedCategories,
				Hint:              "restore external anchor or reopen explicitly in RestoreMode and reconcile with authority",
				RecoveryRequired:  true,
			}
		}
		var err error
		preflightMeta, existingOwners, err = preflightExistingLocalStateRO(ctx, cfg.Path, cfg.BusyTimeout, anchored, hasAnchor, cfg.RestoreMode)
		if err != nil {
			return nil, err
		}
	}

	if err := os.MkdirAll(filepath.Dir(cfg.Path), 0o700); err != nil {
		return nil, err
	}

	// 先静态校验所有业务迁移（P0-06）：与库内既有物理表归属表统一校验，不合规直接拒绝启动。
	migrationOwners := make(map[string]string)
	combinedOwners := make(map[string]string, len(existingOwners))
	for k, v := range existingOwners {
		combinedOwners[k] = v
	}
	for _, m := range cfg.Migrations {
		if m.Scope == "" || strings.HasPrefix(m.Scope, "_") || m.Version <= 0 {
			return nil, fmt.Errorf("%w: invalid migration scope=%q version=%d", ErrScopeViolation, m.Scope, m.Version)
		}
		tbls, err := validateMigrationSQL(m.Scope, m.SQL, combinedOwners)
		if err != nil {
			return nil, err
		}
		scopeLow := strings.ToLower(m.Scope)
		for _, t := range tbls {
			if prev, ok := combinedOwners[t]; ok && prev != scopeLow {
				return nil, fmt.Errorf("%w: table %q claimed by both %q and %q", ErrScopeViolation, t, prev, scopeLow)
			}
			combinedOwners[t] = scopeLow
			migrationOwners[t] = scopeLow
		}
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

	store := &LocalStateDB{
		path:         cfg.Path,
		db:           db,
		anchor:       cfg.Anchor,
		ownerRelease: ownerRelease,
		tableOwners:  make(map[string]string),
		closeCh:      make(chan struct{}),
		watchers:     make(map[string]map[uint64]*kvWatcher),
	}
	store.controlGen.Store(1)

	if err := store.applyCoreSchema(ctx); err != nil {
		_ = db.Close()
		return nil, &LocalStateLostError{
			Reason:            "failed to initialize local-state.db core schema",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "check disk space, write permissions, and file integrity",
			Cause:             err,
		}
	}
	if err := store.ensureCoreColumns(ctx, dbExists); err != nil {
		_ = db.Close()
		return nil, err
	}

	if err := store.loadAndRegisterTableOwners(ctx, migrationOwners); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := store.applyMigrations(ctx, cfg.Migrations); err != nil {
		_ = db.Close()
		return nil, err
	}

	if err := store.finalizeBootstrapOrRestore(ctx, dbExists, preflightMeta, anchored, hasAnchor, cfg.RestoreMode); err != nil {
		_ = db.Close()
		return nil, err
	}

	// P0-03：当使用独占外锚（FileAnchor）时，在进程内进一步绑定稳定 DBInstanceID 互斥，杜绝任何路径别名双开同 DB 身份！
	if _, isExclusive := cfg.Anchor.(ExclusiveOwnerAnchor); isExclusive && store.dbInstanceID != "" {
		rel, err := acquireActiveDBInstance(store.dbInstanceID)
		if err != nil {
			_ = db.Close()
			return nil, &LocalStateLostError{
				Reason:            "db_instance_id already owned by another active LocalStateDB instance",
				DamagedCategories: DefaultDamagedCategories,
				RecoveryRequired:  true,
				Cause:             err,
			}
		}
		store.dbInstanceRelease = rel
	}

	openSucceeded = true
	return store, nil
}

type localMetaRow struct {
	dbInstanceID              string
	stateGen                  uint64
	commitSeq                 uint64
	maxStopEpoch              uint64
	minAuthEpoch              uint64
	recoveryPending           bool
	admissionClosed           bool
	legacyMigrationIncomplete bool
	reconciledStopFloor       uint64
	reconciledCtrlGen         uint64
	kvRev                     uint64
	minOutboxGen              uint64
	restoreEpoch              uint64
	controlGen                uint64
}

func preflightExistingLocalStateRO(ctx context.Context, path string, busyTimeout time.Duration, anchored AnchorState, hasAnchor bool, restoreMode bool) (localMetaRow, map[string]string, error) {
	dsn := buildSQLiteDSN(path, busyTimeout, true, true)
	roDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return localMetaRow{}, nil, &LocalStateLostError{
			Reason:            "failed to open existing local-state.db read-only",
			DamagedCategories: DefaultDamagedCategories,
			Hint:              "local-state.db may be corrupted; keep copy for forensics",
			RecoveryRequired:  true,
			Cause:             err,
		}
	}
	defer roDB.Close()

	if err := verifySQLiteIntegrity(ctx, roDB); err != nil {
		return localMetaRow{}, nil, &LocalStateLostError{
			Reason:             "local-state.db integrity check failed",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			Hint:               "local-state.db is corrupted; keep copy for forensics and recover manually",
			RecoveryRequired:   true,
			Cause:              err,
		}
	}

	for _, tbl := range coreLocalStateTables {
		var name string
		err := roDB.QueryRowContext(ctx,
			"SELECT name FROM sqlite_master WHERE type='table' AND name = ?", tbl,
		).Scan(&name)
		if err != nil {
			return localMetaRow{}, nil, &LocalStateLostError{
				Reason:             fmt.Sprintf("required core table %q missing in existing local-state.db", tbl),
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				Hint:               "existing database is incomplete or tampered; do not auto-recreate empty tables",
				RecoveryRequired:   true,
				Cause:              err,
			}
		}
	}

	meta, err := readMetaRowCompat(ctx, roDB)
	if err != nil {
		return localMetaRow{}, nil, &LocalStateLostError{
			Reason:             "local-state.db metadata row missing or unreadable",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			Hint:               "metadata missing in existing DB; recover manually",
			RecoveryRequired:   true,
			Cause:              err,
		}
	}

	if meta.recoveryPending && !restoreMode {
		return localMetaRow{}, nil, &LocalStateLostError{
			Reason:             "unfinished backup recovery pending (recovery_pending=1)",
			DamagedCategories:  DefaultDamagedCategories,
			ExpectedGeneration: anchored.StateGeneration,
			ActualGeneration:   meta.stateGen,
			Hint:               "reopen with RestoreMode and complete ReconcileAndOpenAdmission before resuming",
			RecoveryRequired:   true,
		}
	}

	if hasAnchor {
		if anchored.DBInstanceID != "" && meta.dbInstanceID != "" && anchored.DBInstanceID != meta.dbInstanceID && !restoreMode {
			return localMetaRow{}, nil, &LocalStateLostError{
				Reason:             fmt.Sprintf("db_instance_id mismatch (db=%s != anchor=%s)", meta.dbInstanceID, anchored.DBInstanceID),
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				ActualGeneration:   meta.stateGen,
				Hint:               "refusing foreign/forked database copy under existing external anchor; reopen in RestoreMode if intended",
				RecoveryRequired:   true,
			}
		}
		preFloors, _ := readScopeStopFloorsCompat(ctx, roDB)
		dbAnchor := AnchorState{
			StateGeneration:     meta.stateGen,
			CommitSeq:           meta.commitSeq,
			MinStopEpoch:        meta.maxStopEpoch,
			MinAuthEpoch:        meta.minAuthEpoch,
			MinControlGrantRev:  meta.controlGen,
			MinKVRev:            meta.kvRev,
			MinOutboxAttemptGen: meta.minOutboxGen,
			ScopeStopFloors:     preFloors,
		}
		if dbAnchor.RegressesFrom(anchored) && !restoreMode {
			return localMetaRow{}, nil, &LocalStateLostError{
				Reason:             fmt.Sprintf("old backup rollback detected (db=%+v < anchor=%+v)", dbAnchor, anchored),
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: anchored.StateGeneration,
				ActualGeneration:   meta.stateGen,
				Hint:               "admission closed; reopen in RestoreMode and reconcile scopes/epochs with authority",
				RecoveryRequired:   true,
			}
		}
	}

	owners := make(map[string]string)
	if rows, oerr := roDB.QueryContext(ctx, "SELECT table_name, scope FROM _localstore_table_owners"); oerr == nil {
		for rows.Next() {
			var tbl, sc string
			if rows.Scan(&tbl, &sc) == nil {
				owners[strings.ToLower(tbl)] = strings.ToLower(sc)
			}
		}
		_ = rows.Close()
	}
	return meta, owners, nil
}

func readMetaRowCompat(ctx context.Context, db *sql.DB) (localMetaRow, error) {
	cols := make(map[string]bool)
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(_localstore_meta);")
	if err != nil {
		return localMetaRow{}, err
	}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return localMetaRow{}, err
		}
		cols[strings.ToLower(name)] = true
	}
	_ = rows.Close()

	var m localMetaRow
	if cols["db_instance_id"] && cols["admission_closed"] && cols["min_outbox_gen"] && cols["legacy_migration_incomplete"] && cols["restore_epoch"] {
		var recPending, admClosed, legacyInc int
		err = db.QueryRowContext(ctx, `
SELECT db_instance_id, state_generation, commit_seq, max_stop_epoch, min_auth_epoch,
       recovery_pending, admission_closed, legacy_migration_incomplete, reconciled_stop_floor, reconciled_ctrl_gen, kv_rev, min_outbox_gen, restore_epoch, control_gen
FROM _localstore_meta WHERE id = 1`).Scan(
			&m.dbInstanceID, &m.stateGen, &m.commitSeq, &m.maxStopEpoch, &m.minAuthEpoch,
			&recPending, &admClosed, &legacyInc, &m.reconciledStopFloor, &m.reconciledCtrlGen, &m.kvRev, &m.minOutboxGen, &m.restoreEpoch, &m.controlGen,
		)
		m.recoveryPending = recPending != 0
		m.admissionClosed = admClosed != 0
		m.legacyMigrationIncomplete = legacyInc != 0
		return m, err
	}
	if cols["db_instance_id"] && cols["admission_closed"] && cols["min_outbox_gen"] {
		var recPending, admClosed int
		err = db.QueryRowContext(ctx, `
SELECT db_instance_id, state_generation, commit_seq, max_stop_epoch, min_auth_epoch,
       recovery_pending, admission_closed, reconciled_stop_floor, reconciled_ctrl_gen, kv_rev, min_outbox_gen, control_gen
FROM _localstore_meta WHERE id = 1`).Scan(
			&m.dbInstanceID, &m.stateGen, &m.commitSeq, &m.maxStopEpoch, &m.minAuthEpoch,
			&recPending, &admClosed, &m.reconciledStopFloor, &m.reconciledCtrlGen, &m.kvRev, &m.minOutboxGen, &m.controlGen,
		)
		m.recoveryPending = recPending != 0
		m.admissionClosed = admClosed != 0
		return m, err
	}
	if cols["commit_seq"] && cols["recovery_pending"] && cols["reconciled_ctrl_gen"] {
		var recPending int
		err = db.QueryRowContext(ctx, `
SELECT state_generation, commit_seq, max_stop_epoch, min_auth_epoch,
       recovery_pending, reconciled_stop_floor, reconciled_ctrl_gen, kv_rev, control_gen
FROM _localstore_meta WHERE id = 1`).Scan(
			&m.stateGen, &m.commitSeq, &m.maxStopEpoch, &m.minAuthEpoch,
			&recPending, &m.reconciledStopFloor, &m.reconciledCtrlGen, &m.kvRev, &m.controlGen,
		)
		m.recoveryPending = recPending != 0
		return m, err
	}
	if cols["commit_seq"] && cols["recovery_pending"] {
		var recPending int
		err = db.QueryRowContext(ctx, `
SELECT state_generation, commit_seq, max_stop_epoch, min_auth_epoch,
       recovery_pending, reconciled_stop_floor, kv_rev, control_gen
FROM _localstore_meta WHERE id = 1`).Scan(
			&m.stateGen, &m.commitSeq, &m.maxStopEpoch, &m.minAuthEpoch,
			&recPending, &m.reconciledStopFloor, &m.kvRev, &m.controlGen,
		)
		m.recoveryPending = recPending != 0
		return m, err
	}
	err = db.QueryRowContext(ctx,
		"SELECT state_generation, max_stop_epoch, min_auth_epoch FROM _localstore_meta WHERE id = 1",
	).Scan(&m.stateGen, &m.maxStopEpoch, &m.minAuthEpoch)
	return m, err
}

func buildSQLiteDSN(path string, busyTimeout time.Duration, fullSync bool, readOnly bool) string {
	syncMode := "NORMAL"
	if fullSync {
		syncMode = "FULL"
	}
	q := url.Values{}
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()))
	q.Add("_pragma", "foreign_keys(ON)")
	if readOnly {
		q.Set("mode", "ro")
	} else {
		q.Add("_pragma", "journal_mode(WAL)")
		q.Add("_pragma", fmt.Sprintf("synchronous(%s)", syncMode))
	}
	return "file:" + path + "?" + q.Encode()
}

func openSQLite(path string, busyTimeout time.Duration, fullSync bool) (*sql.DB, error) {
	db, err := sql.Open("sqlite", buildSQLiteDSN(path, busyTimeout, fullSync, false))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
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
	db_instance_id TEXT NOT NULL DEFAULT '',
	state_generation INTEGER NOT NULL,
	commit_seq INTEGER NOT NULL DEFAULT 0,
	max_stop_epoch INTEGER NOT NULL,
	min_auth_epoch INTEGER NOT NULL,
	recovery_pending INTEGER NOT NULL DEFAULT 0,
	admission_closed INTEGER NOT NULL DEFAULT 0,
	legacy_migration_incomplete INTEGER NOT NULL DEFAULT 0,
	reconciled_stop_floor INTEGER NOT NULL DEFAULT 0,
	reconciled_ctrl_gen INTEGER NOT NULL DEFAULT 0,
	kv_rev INTEGER NOT NULL DEFAULT 0,
	min_outbox_gen INTEGER NOT NULL DEFAULT 0,
	restore_epoch INTEGER NOT NULL DEFAULT 0,
	control_gen INTEGER NOT NULL DEFAULT 1,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS _localstore_migrations (
	scope TEXT NOT NULL,
	version INTEGER NOT NULL,
	applied_at INTEGER NOT NULL,
	PRIMARY KEY (scope, version)
);

CREATE TABLE IF NOT EXISTS _localstore_table_owners (
	table_name TEXT PRIMARY KEY,
	scope TEXT NOT NULL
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
	reconciled_ctrl_gen INTEGER NOT NULL DEFAULT 0,
	recovery_locked INTEGER NOT NULL DEFAULT 0,
	restore_frozen INTEGER NOT NULL DEFAULT 0,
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
	result_reported INTEGER NOT NULL DEFAULT 0,
	result_error_code INTEGER NOT NULL DEFAULT 0,
	result_detail TEXT NOT NULL DEFAULT '',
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
	attempt_gen INTEGER NOT NULL DEFAULT 0,
	claimed_state_gen INTEGER NOT NULL DEFAULT 0,
	claimed_restore_epoch INTEGER NOT NULL DEFAULT 0,
	claimed_at INTEGER NOT NULL DEFAULT 0,
	lease_until INTEGER NOT NULL DEFAULT 0,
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

// ensureCoreColumns 平滑兼容旧库与链式版本升级，并通过版本化迁移彻底消除历史已删 KV 键 ABA（P1-10）。
func (s *LocalStateDB) ensureCoreColumns(ctx context.Context, dbExists bool) error {
	alterStmts := []struct {
		table string
		col   string
		ddl   string
	}{
		{"_localstore_meta", "db_instance_id", "ALTER TABLE _localstore_meta ADD COLUMN db_instance_id TEXT NOT NULL DEFAULT ''"},
		{"_localstore_meta", "commit_seq", "ALTER TABLE _localstore_meta ADD COLUMN commit_seq INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "recovery_pending", "ALTER TABLE _localstore_meta ADD COLUMN recovery_pending INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "admission_closed", "ALTER TABLE _localstore_meta ADD COLUMN admission_closed INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "legacy_migration_incomplete", "ALTER TABLE _localstore_meta ADD COLUMN legacy_migration_incomplete INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "reconciled_stop_floor", "ALTER TABLE _localstore_meta ADD COLUMN reconciled_stop_floor INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "reconciled_ctrl_gen", "ALTER TABLE _localstore_meta ADD COLUMN reconciled_ctrl_gen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "kv_rev", "ALTER TABLE _localstore_meta ADD COLUMN kv_rev INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "min_outbox_gen", "ALTER TABLE _localstore_meta ADD COLUMN min_outbox_gen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "restore_epoch", "ALTER TABLE _localstore_meta ADD COLUMN restore_epoch INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_meta", "control_gen", "ALTER TABLE _localstore_meta ADD COLUMN control_gen INTEGER NOT NULL DEFAULT 1"},
		{"_localstore_stop_locks", "reconciled_ctrl_gen", "ALTER TABLE _localstore_stop_locks ADD COLUMN reconciled_ctrl_gen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_stop_locks", "recovery_locked", "ALTER TABLE _localstore_stop_locks ADD COLUMN recovery_locked INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_stop_locks", "restore_frozen", "ALTER TABLE _localstore_stop_locks ADD COLUMN restore_frozen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_dispatch_locks", "result_reported", "ALTER TABLE _localstore_dispatch_locks ADD COLUMN result_reported INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_dispatch_locks", "result_error_code", "ALTER TABLE _localstore_dispatch_locks ADD COLUMN result_error_code INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_dispatch_locks", "result_detail", "ALTER TABLE _localstore_dispatch_locks ADD COLUMN result_detail TEXT NOT NULL DEFAULT ''"},
		{"_localstore_outbox", "attempt_gen", "ALTER TABLE _localstore_outbox ADD COLUMN attempt_gen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_outbox", "claimed_state_gen", "ALTER TABLE _localstore_outbox ADD COLUMN claimed_state_gen INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_outbox", "claimed_restore_epoch", "ALTER TABLE _localstore_outbox ADD COLUMN claimed_restore_epoch INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_outbox", "claimed_at", "ALTER TABLE _localstore_outbox ADD COLUMN claimed_at INTEGER NOT NULL DEFAULT 0"},
		{"_localstore_outbox", "lease_until", "ALTER TABLE _localstore_outbox ADD COLUMN lease_until INTEGER NOT NULL DEFAULT 0"},
	}
	colCache := make(map[string]map[string]bool)
	hadKVRevCol := false
	for _, item := range alterStmts {
		if colCache[item.table] == nil {
			colCache[item.table] = make(map[string]bool)
			rows, err := s.db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s);", item.table))
			if err != nil {
				return err
			}
			for rows.Next() {
				var cid int
				var name, ctype string
				var notnull, pk int
				var dflt sql.NullString
				if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
					_ = rows.Close()
					return err
				}
				colCache[item.table][strings.ToLower(name)] = true
			}
			_ = rows.Close()
			if item.table == "_localstore_meta" {
				hadKVRevCol = colCache["_localstore_meta"]["kv_rev"]
			}
		}
		if !colCache[item.table][item.col] {
			if _, err := s.db.ExecContext(ctx, item.ddl); err != nil {
				return err
			}
			colCache[item.table][item.col] = true
		}
	}

	// P1-10 根治：采用版本化内部迁移 _localstore@2 与缺列双条件，无论直接升级老库还是经旧中间版本链式升级，
	// 只要未完成 v2 修订号纪元升级或首次补齐 kv_rev 列，就强制将 kv_rev 跃升至新纪元，彻底杜绝历史已删键复用 rev1！
	var hasV2 int
	err := s.db.QueryRowContext(ctx,
		"SELECT 1 FROM _localstore_migrations WHERE scope = '_localstore' AND version = 2",
	).Scan(&hasV2)
	needV2Bump := errors.Is(err, sql.ErrNoRows) || !hadKVRevCol
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if needV2Bump {
		if dbExists {
			floorRev := uint64(time.Now().UnixMicro())
			if _, err := s.db.ExecContext(ctx, `
UPDATE _localstore_meta
SET kv_rev = MAX(kv_rev, COALESCE((SELECT MAX(rev) FROM _localstore_kv), 0), commit_seq, state_generation, ?),
    min_outbox_gen = MAX(min_outbox_gen, COALESCE((SELECT MAX(attempt_gen) FROM _localstore_outbox), 0))
WHERE id = 1`, floorRev); err != nil {
				return err
			}
		}
		if _, err := s.db.ExecContext(ctx,
			"INSERT OR IGNORE INTO _localstore_migrations (scope, version, applied_at) VALUES ('_localstore', 2, ?)",
			time.Now().UnixNano(),
		); err != nil {
			return err
		}
	}

	_, err = s.db.ExecContext(ctx, `
UPDATE _localstore_meta
SET kv_rev = MAX(kv_rev, COALESCE((SELECT MAX(rev) FROM _localstore_kv), 0)),
    min_outbox_gen = MAX(min_outbox_gen, COALESCE((SELECT MAX(attempt_gen) FROM _localstore_outbox), 0))
WHERE id = 1`)
	return err
}

func (s *LocalStateDB) loadAndRegisterTableOwners(ctx context.Context, declared map[string]string) error {
	rows, err := s.db.QueryContext(ctx, "SELECT table_name, scope FROM _localstore_table_owners")
	if err != nil {
		return err
	}
	for rows.Next() {
		var tbl, sc string
		if err := rows.Scan(&tbl, &sc); err != nil {
			_ = rows.Close()
			return err
		}
		s.tableOwners[strings.ToLower(tbl)] = strings.ToLower(sc)
	}
	_ = rows.Close()

	for tbl, sc := range declared {
		if prev, ok := s.tableOwners[tbl]; ok && prev != sc {
			return fmt.Errorf("%w: table %q already owned by scope %q, cannot register to %q", ErrScopeViolation, tbl, prev, sc)
		}
		if _, err := s.db.ExecContext(ctx,
			"INSERT OR IGNORE INTO _localstore_table_owners (table_name, scope) VALUES (?, ?)",
			tbl, sc,
		); err != nil {
			return err
		}
		s.tableOwners[tbl] = sc
	}
	return nil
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
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
			return fmt.Errorf("apply migration %s@%d: %w", m.Scope, m.Version, err)
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO _localstore_migrations (scope, version, applied_at) VALUES (?, ?, ?)",
			m.Scope, m.Version, time.Now().UnixNano(),
		); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
	}
	return nil
}

func (s *LocalStateDB) finalizeBootstrapOrRestore(ctx context.Context, dbExists bool, preflight localMetaRow, anchored AnchorState, hasAnchor bool, restoreMode bool) error {
	now := time.Now().UnixNano()
	if !dbExists {
		instID := generateDBInstanceID()
		s.dbInstanceID = instID
		recFlag := 0
		if restoreMode {
			recFlag = 1
			s.recoveryPending.Store(true)
			s.admissionClosed.Store(true)
		}
		if _, err := s.db.ExecContext(ctx, `
INSERT INTO _localstore_meta
	(id, db_instance_id, state_generation, commit_seq, max_stop_epoch, min_auth_epoch, recovery_pending, admission_closed, reconciled_stop_floor, reconciled_ctrl_gen, kv_rev, min_outbox_gen, control_gen, updated_at)
VALUES (1, ?, 1, 1, 0, 0, ?, ?, 0, 0, 0, 0, 1, ?)`, instID, recFlag, recFlag, now,
		); err != nil {
			return err
		}
		if s.anchor != nil && !restoreMode {
			return s.anchor.Save(ctx, AnchorState{
				DBInstanceID:          instID,
				StateGeneration:       1,
				CommitSeq:             1,
				MinControlGrantRev:    1,
				ScopeCoverageComplete: true,
				ScopeStatesComplete:   true,
				ScopeCoverageVersion:  currentScopeCoverageVersion,
			})
		}
		return nil
	}

	// 读取最新库内元数据（含 db_instance_id / admission_closed），兼容老库首次补发 db_instance_id。
	freshMeta, err := readMetaRowCompat(ctx, s.db)
	if err != nil {
		return err
	}
	instID := freshMeta.dbInstanceID
	if instID == "" {
		if hasAnchor && anchored.DBInstanceID != "" && !restoreMode {
			instID = anchored.DBInstanceID
		} else {
			instID = generateDBInstanceID()
		}
		if _, err := s.db.ExecContext(ctx, "UPDATE _localstore_meta SET db_instance_id = ? WHERE id = 1", instID); err != nil {
			return err
		}
		freshMeta.dbInstanceID = instID
	}
	s.dbInstanceID = instID
	if freshMeta.controlGen > 0 {
		s.controlGen.Store(freshMeta.controlGen)
	}
	if freshMeta.admissionClosed {
		s.admissionClosed.Store(true)
	}

	// P0-03：重新加载最新外锚，彻底封闭“预检读外锚与最终开库之间另一副本已推进水位”的重叠窗口！
	freshAnchor := anchored
	hasFreshAnchor := hasAnchor
	if s.anchor != nil {
		var lerr error
		freshAnchor, hasFreshAnchor, lerr = s.anchor.Load(ctx)
		if lerr != nil {
			return &LocalStateLostError{
				Reason:            "failed to re-read external anchor during finalize",
				DamagedCategories: DefaultDamagedCategories,
				RecoveryRequired:  true,
				Cause:             lerr,
			}
		}
	}

	// P0-01 + P1-08：进入 RestoreMode 或库内已标记 recovery_pending=1 时，双侧持久化恢复态、
	// 立即废止备份中全部历史 Outbox 租约，并重放外锚逐作用域 RecoveryStops。
	if restoreMode || freshMeta.recoveryPending {
		s.recoveryPending.Store(true)
		s.admissionClosed.Store(true)
		legacyIncomplete := freshMeta.legacyMigrationIncomplete ||
			(hasFreshAnchor && (freshAnchor.LegacyMigrationIncomplete ||
				((freshAnchor.MinStopEpoch > 0 || freshMeta.maxStopEpoch > 0) &&
					(!freshAnchor.ScopeCoverageComplete || !freshAnchor.ScopeStatesComplete || freshAnchor.ScopeCoverageVersion < currentScopeCoverageVersion))))
		legacyFlag := 0
		if legacyIncomplete {
			legacyFlag = 1
		}
		if _, err := s.db.ExecContext(ctx,
			"UPDATE _localstore_meta SET recovery_pending = 1, admission_closed = 1, legacy_migration_incomplete = MAX(legacy_migration_incomplete, ?), updated_at = ? WHERE id = 1",
			legacyFlag, now,
		); err != nil {
			return err
		}
		// P1-08：一进入恢复待对账态即清零历史 Outbox 租约，防止旧凭据在对账前写入 ACCEPTED！
		if _, err := s.db.ExecContext(ctx,
			"UPDATE _localstore_outbox SET lease_until = 0, updated_at = ? WHERE status IN ('PENDING', 'UNKNOWN')", now,
		); err != nil {
			return err
		}
		// P0-01：将外锚记录的恢复期紧急 STOP 重放回本地库（即使本次重铺的是同一旧备份，恢复期 STOP 绝不丢失！）。
		if len(freshAnchor.RecoveryStops) > 0 {
			for scopeKey, rec := range freshAnchor.RecoveryStops {
				if err := replayRecoveryStopOnDB(ctx, s.db, scopeKey, rec, now); err != nil {
					return err
				}
			}
		}
		if s.anchor != nil {
			baseStop := freshAnchor.RecoveryBaseStopEpoch
			if baseStop == 0 && len(freshAnchor.RecoveryStops) == 0 {
				baseStop = freshAnchor.MinStopEpoch
			}
			nextAnchor := freshAnchor.MergeMax(AnchorState{
				DBInstanceID:              freshAnchor.DBInstanceID,
				StateGeneration:           freshMeta.stateGen,
				CommitSeq:                 freshMeta.commitSeq,
				MinStopEpoch:              freshMeta.maxStopEpoch,
				RecoveryBaseStopEpoch:     baseStop,
				MinAuthEpoch:              freshMeta.minAuthEpoch,
				MinControlGrantRev:        freshMeta.controlGen,
				MinKVRev:                  freshMeta.kvRev,
				MinOutboxAttemptGen:       freshMeta.minOutboxGen,
				LegacyMigrationIncomplete: legacyIncomplete,
			})
			nextAnchor.RecoveryPending = true
			if err := s.anchor.Save(ctx, nextAnchor); err != nil {
				return err
			}
		}
		return nil
	}

	if s.anchor != nil {
		if hasFreshAnchor {
			if freshAnchor.RecoveryPending {
				return &LocalStateLostError{
					Reason:             "external anchor entered recovery_pending during open",
					DamagedCategories:  DefaultDamagedCategories,
					ExpectedGeneration: freshAnchor.StateGeneration,
					ActualGeneration:   freshMeta.stateGen,
					RecoveryRequired:   true,
				}
			}
			if freshAnchor.DBInstanceID != "" && s.dbInstanceID != "" && freshAnchor.DBInstanceID != s.dbInstanceID {
				return &LocalStateLostError{
					Reason:             fmt.Sprintf("db_instance_id mismatch on finalize (db=%s != anchor=%s)", s.dbInstanceID, freshAnchor.DBInstanceID),
					DamagedCategories:  DefaultDamagedCategories,
					ExpectedGeneration: freshAnchor.StateGeneration,
					ActualGeneration:   freshMeta.stateGen,
					RecoveryRequired:   true,
				}
			}
		}
		// P0-02 根治（封死一切历史版本链式升级，含 v8 -> v9 误置 true/true -> 本版）：
		// 1. 若本库或外锚已标记 LegacyMigrationIncomplete=true，普通重开严禁抬升完整性或签发 ScopeCoverageVersion；
		// 2. 若历史外锚存在停锁水位（MinStopEpoch > 0 || maxStopEpoch > 0）且版本未达可信认证版（ScopeCoverageVersion < 2，
		//    或任一完整位为 false）——无论旧版 v9 是否曾将两个完整位误置为 true——一律核验恢复/对账痕迹
		//    （restore_epoch > 0 || reconciled_ctrl_gen > 0 || reconciled_stop_floor > 0）：
		//    - 有任意恢复/对账痕迹 → 立即强制降级并在 DB 与外锚双侧落盘 LegacyMigrationIncomplete=true、完整位=false、Version=0；
		//    - 仅无任何恢复痕迹的连续可信活库完整读完停锁表时，方可签发 ScopeCoverageVersion=2 与完整位=true！
		legacyAnchorUnverified := hasFreshAnchor &&
			(freshAnchor.MinStopEpoch > 0 || freshMeta.maxStopEpoch > 0) &&
			(!freshAnchor.ScopeCoverageComplete || !freshAnchor.ScopeStatesComplete || freshAnchor.ScopeCoverageVersion < currentScopeCoverageVersion)
		hasPriorRestoreOrReconcile := freshMeta.restoreEpoch > 0 ||
			freshMeta.reconciledCtrlGen > 0 ||
			freshMeta.reconciledStopFloor > 0
		legacyIncomplete := freshMeta.legacyMigrationIncomplete ||
			(hasFreshAnchor && freshAnchor.LegacyMigrationIncomplete) ||
			(legacyAnchorUnverified && hasPriorRestoreOrReconcile)
		if legacyIncomplete && !freshMeta.legacyMigrationIncomplete {
			if _, err := s.db.ExecContext(ctx,
				"UPDATE _localstore_meta SET legacy_migration_incomplete = 1, updated_at = ? WHERE id = 1", now,
			); err != nil {
				return err
			}
		}
		floors, floorsOK := readScopeStopFloorsCompat(ctx, s.db)
		states, statesOK := readScopeStopStatesCompat(ctx, s.db, freshMeta.commitSeq)
		scopeCovVer := uint32(0)
		if !legacyIncomplete && floorsOK && statesOK {
			scopeCovVer = currentScopeCoverageVersion
		}
		dbAnchor := AnchorState{
			DBInstanceID:              s.dbInstanceID,
			StateGeneration:           freshMeta.stateGen,
			CommitSeq:                 freshMeta.commitSeq,
			MinStopEpoch:              freshMeta.maxStopEpoch,
			RecoveryBaseStopEpoch:     freshMeta.maxStopEpoch,
			MinAuthEpoch:              freshMeta.minAuthEpoch,
			MinControlGrantRev:        freshMeta.controlGen,
			MinKVRev:                  freshMeta.kvRev,
			MinOutboxAttemptGen:       freshMeta.minOutboxGen,
			AdmissionClosed:           freshMeta.admissionClosed,
			ScopeStopFloors:           floors,
			ScopeStopStates:           states,
			ScopeCoverageComplete:     !legacyIncomplete && floorsOK,
			ScopeStatesComplete:       !legacyIncomplete && statesOK,
			ScopeCoverageVersion:      scopeCovVer,
			LegacyMigrationIncomplete: legacyIncomplete,
		}
		if hasFreshAnchor && dbAnchor.RegressesFrom(freshAnchor) {
			return &LocalStateLostError{
				Reason:             fmt.Sprintf("concurrent rollback/fork detected on finalize (db=%+v < anchor=%+v)", dbAnchor, freshAnchor),
				DamagedCategories:  DefaultDamagedCategories,
				ExpectedGeneration: freshAnchor.StateGeneration,
				ActualGeneration:   freshMeta.stateGen,
				RecoveryRequired:   true,
			}
		}
		// P0-04 反例 B：外锚已标明关闸（AdmissionClosed=true）时，绝不因重新打开而恢复准入开放！
		if hasFreshAnchor && freshAnchor.AdmissionClosed {
			s.admissionClosed.Store(true)
			_, _ = s.db.ExecContext(ctx, "UPDATE _localstore_meta SET admission_closed = 1, updated_at = ? WHERE id = 1", now)
		}
		// 若外锚 MinKVRev 高于本地（例如升级或同步），同步拉高本地 kv_rev 防 ABA。
		if hasFreshAnchor && freshAnchor.MinKVRev > freshMeta.kvRev {
			_, _ = s.db.ExecContext(ctx, "UPDATE _localstore_meta SET kv_rev = MAX(kv_rev, ?) WHERE id = 1", freshAnchor.MinKVRev)
		}
		merged := freshAnchor.MergeMax(dbAnchor)
		merged.DBInstanceID = s.dbInstanceID
		merged.RecoveryPending = false
		if !hasFreshAnchor || !merged.EqualWatermarks(freshAnchor) {
			if err := s.anchor.Save(ctx, merged); err != nil {
				s.closeAdmissionOnAnchorFailLocked()
				return err
			}
		}
	}
	return nil
}

func readScopeStopFloorsCompat(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) (map[string]uint64, bool) {
	rows, err := db.QueryContext(ctx, "SELECT scope_key, stop_epoch FROM _localstore_stop_locks WHERE stop_epoch > 0")
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	out := make(map[string]uint64)
	for rows.Next() {
		var scope string
		var ep uint64
		if err := rows.Scan(&scope, &ep); err != nil {
			return nil, false
		}
		if scope != "" && ep > 0 && ep > out[scope] {
			out[scope] = ep
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false
	}
	return out, true
}

func readScopeStopStatesCompat(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, commitSeq uint64) (map[string]AnchorScopeStopState, bool) {
	rows, err := db.QueryContext(ctx, "SELECT scope_key, stop_epoch, desired_state FROM _localstore_stop_locks WHERE stop_epoch > 0")
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	out := make(map[string]AnchorScopeStopState)
	for rows.Next() {
		var scope, desired string
		var ep uint64
		if err := rows.Scan(&scope, &ep, &desired); err != nil {
			return nil, false
		}
		if scope != "" && ep > 0 {
			out[scope] = AnchorScopeStopState{
				StopEpoch:        ep,
				DesiredState:     desired,
				UpdatedCommitSeq: commitSeq,
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false
	}
	return out, true
}

func replayRecoveryStopOnDB(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, scopeKey string, rec RecoveryStopRecord, now int64) error {
	if scopeKey == "" || rec.StopEpoch == 0 {
		return nil
	}
	var existingEpoch uint64
	err := db.QueryRowContext(ctx, "SELECT stop_epoch FROM _localstore_stop_locks WHERE scope_key = ?", scopeKey).Scan(&existingEpoch)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	epoch := rec.StopEpoch
	if existingEpoch > epoch {
		epoch = existingEpoch
	}
	reason := rec.Reason
	if reason == "" {
		reason = "recovery_emergency_stop"
	}
	_, err = db.ExecContext(ctx, `
INSERT INTO _localstore_stop_locks (scope_key, stop_epoch, desired_state, reason, reconciled_ctrl_gen, recovery_locked, restore_frozen, updated_at)
VALUES (?, ?, 'stopped', ?, 0, 1, 0, ?)
ON CONFLICT(scope_key) DO UPDATE SET
	stop_epoch = MAX(_localstore_stop_locks.stop_epoch, excluded.stop_epoch),
	desired_state = 'stopped',
	reason = excluded.reason,
	recovery_locked = 1,
	restore_frozen = 0,
	updated_at = excluded.updated_at`,
		scopeKey, epoch, reason, now,
	)
	return err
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

// ControlGeneration 返回当前准入控制代（每次 CloseAdmission / ReconcileAndOpenAdmission 严格递增）。
func (s *LocalStateDB) ControlGeneration() uint64 {
	return s.controlGen.Load()
}

// RegisterAdmissionCloseHook 注册同步关闸回调（供 M4 Runner 在直接调用 CloseAdmission/CloseAdmissionErr 时
// 立即同步撤销并等待全部在途起发与权限回复收敛，消除轮询窗口，P0-04）。返回注销函数。
func (s *LocalStateDB) RegisterAdmissionCloseHook(fn func(context.Context) error) func() {
	if fn == nil {
		return func() {}
	}
	s.closeHooksMu.Lock()
	if s.closeHooks == nil {
		s.closeHooks = make(map[uint64]func(context.Context) error)
	}
	s.nextCloseHookID++
	id := s.nextCloseHookID
	s.closeHooks[id] = fn
	s.closeHooksMu.Unlock()

	return func() {
		s.closeHooksMu.Lock()
		delete(s.closeHooks, id)
		s.closeHooksMu.Unlock()
	}
}

func (s *LocalStateDB) runAdmissionCloseHooks(ctx context.Context) error {
	s.closeHooksMu.Lock()
	hooks := make([]func(context.Context) error, 0, len(s.closeHooks))
	for _, fn := range s.closeHooks {
		hooks = append(hooks, fn)
	}
	s.closeHooksMu.Unlock()

	var firstErr error
	for _, fn := range hooks {
		if err := fn(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// CloseAdmission 在串行写锁内原子关闭本地准入并持久化 admission_closed=1 与递增 control_gen（P0-04）。
func (s *LocalStateDB) CloseAdmission() {
	bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.CloseAdmissionErr(bgCtx)
}

// CloseAdmissionErr 持久化关闭本地准入、推进外锚 CommitSeq 并标记外锚 AdmissionClosed=true（P0-04 反例 B），
// 随后同步执行全部已注册的关闸回调等待在途起发/派发收敛（P0-04 同步栅栏）。
func (s *LocalStateDB) CloseAdmissionErr(ctx context.Context) error {
	persistErr := func() error {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		s.admissionClosed.Store(true)

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			s.failClosedOnCloseAdmissionLocked(ctx)
			return err
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		var dbCtrl uint64
		if err := tx.QueryRowContext(ctx, "SELECT control_gen FROM _localstore_meta WHERE id = 1").Scan(&dbCtrl); err != nil {
			s.failClosedOnCloseAdmissionLocked(ctx)
			return err
		}
		cur := s.controlGen.Load()
		if dbCtrl > cur {
			cur = dbCtrl
		}
		nextCtrl := cur + 1
		if _, err := tx.ExecContext(ctx,
			"UPDATE _localstore_meta SET admission_closed = 1, control_gen = MAX(control_gen, ?), updated_at = ? WHERE id = 1",
			nextCtrl, time.Now().UnixNano(),
		); err != nil {
			s.failClosedOnCloseAdmissionLocked(ctx)
			return err
		}
		anchorSt, err := s.bumpMetaInTx(ctx, tx, false, 0, 0)
		if err != nil {
			s.failClosedOnCloseAdmissionLocked(ctx)
			return err
		}
		anchorSt.MinControlGrantRev = nextCtrl
		anchorSt.AdmissionClosed = true
		if err := s.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, true, false); err != nil {
			return err
		}
		s.controlGen.Store(nextCtrl)
		return nil
	}()

	// 释放 writeMu 后同步通知所有已注册关闸钩子（如 Runner 撤销并等待在途起发/权限回复收敛）。
	hookErr := s.runAdmissionCloseHooks(ctx)
	if persistErr != nil {
		return persistErr
	}
	return hookErr
}

func (s *LocalStateDB) failClosedOnCloseAdmissionLocked(ctx context.Context) {
	s.recoveryPending.Store(true)
	s.controlGen.Add(1)
	if s.anchor != nil {
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if cur, ok, err := s.anchor.Load(bgCtx); err == nil && ok {
			cur.RecoveryPending = true
			cur.AdmissionClosed = true
			cur.CommitSeq++
			cur.MinControlGrantRev++
			_ = s.anchor.Save(bgCtx, cur)
		}
	}
}

func (s *LocalStateDB) checkAdmissionAndControlGenLocked(expectedGen uint64) error {
	if s.admissionClosed.Load() || s.recoveryPending.Load() {
		return ErrAdmissionClosed
	}
	if cur := s.controlGen.Load(); cur != expectedGen {
		return fmt.Errorf("%w: control_gen advanced from %d to %d across admission cycle", ErrAdmissionClosed, expectedGen, cur)
	}
	return nil
}

// checkAdmissionAndControlGenInTx 在同一 SQLite 事务内复核持久化 admission_closed、recovery_pending 与 control_gen，
// 彻底封闭同库多句柄“刷新 control_gen 后在关闸期间重试成功”窗口（P0-04）。
func (s *LocalStateDB) checkAdmissionAndControlGenInTx(ctx context.Context, tx *sql.Tx, expectedGen uint64) error {
	if err := s.checkAdmissionAndControlGenLocked(expectedGen); err != nil {
		return err
	}
	var dbCtrl uint64
	var recPending, admClosed int
	if err := tx.QueryRowContext(ctx,
		"SELECT control_gen, recovery_pending, admission_closed FROM _localstore_meta WHERE id = 1",
	).Scan(&dbCtrl, &recPending, &admClosed); err != nil {
		return err
	}
	if recPending != 0 {
		s.recoveryPending.Store(true)
		s.admissionClosed.Store(true)
		return ErrAdmissionClosed
	}
	if admClosed != 0 {
		s.admissionClosed.Store(true)
		if dbCtrl > s.controlGen.Load() {
			s.controlGen.Store(dbCtrl)
		}
		return fmt.Errorf("%w: persisted admission_closed=1", ErrAdmissionClosed)
	}
	if dbCtrl != expectedGen {
		if dbCtrl > s.controlGen.Load() {
			s.controlGen.Store(dbCtrl)
		}
		return fmt.Errorf("%w: persisted control_gen=%d != expected=%d", ErrAdmissionClosed, dbCtrl, expectedGen)
	}
	return nil
}

// closeAdmissionOnAnchorFailLocked 绝不复用已取消的调用 ctx，使用独立短超时上下文持久化 recovery_pending=1 与 admission_closed=1（根治 P1-02）。
func (s *LocalStateDB) closeAdmissionOnAnchorFailLocked() {
	s.admissionClosed.Store(true)
	s.recoveryPending.Store(true)
	s.controlGen.Add(1)
	bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.db.ExecContext(bgCtx, "UPDATE _localstore_meta SET recovery_pending = 1, admission_closed = 1, control_gen = control_gen + 1, updated_at = ? WHERE id = 1", time.Now().UnixNano())
}

// publishAnchorPreCommitLocked 在数据库事务提交前将单调外锚落盘（P0-01/P0-03/P0-04/P1-02/R3-P1-01），
// 校验 DBInstanceID 与 ParentCommitSeq 防同外锚双副本分叉；绝不在持 tx 时访问 s.db。
func (s *LocalStateDB) publishAnchorPreCommitLocked(ctx context.Context, candidate AnchorState, forceAdvanceOnRecovery bool, clearRecovery bool) error {
	if s.anchor == nil {
		return nil
	}
	target := candidate.Clone()
	if target.DBInstanceID == "" {
		target.DBInstanceID = s.dbInstanceID
	}
	if cur, ok, err := s.anchor.Load(ctx); err != nil {
		return err
	} else if ok {
		// P0-04：非恢复态若检测到外锚已被另一句柄置为 RecoveryPending=true，直接拒写！
		if !s.recoveryPending.Load() && !clearRecovery && cur.RecoveryPending {
			return fmt.Errorf("%w: external anchor is recovery_pending", ErrAdmissionClosed)
		}
		// P0-03：非恢复态校验实例一致与父提交连续性（双副本分叉在 OS 锁内亦会二次原子检验）。
		if !s.recoveryPending.Load() && !clearRecovery && target.ParentCommitSeq > 0 {
			if cur.CommitSeq != target.ParentCommitSeq {
				return fmt.Errorf("%w: anchor commit_seq=%d != expected_parent=%d (fork/stale copy)",
					ErrRecoveryRequired, cur.CommitSeq, target.ParentCommitSeq)
			}
			if cur.DBInstanceID != "" && target.DBInstanceID != "" && cur.DBInstanceID != target.DBInstanceID {
				return fmt.Errorf("%w: anchor db_instance_id=%s != local=%s",
					ErrRecoveryRequired, cur.DBInstanceID, target.DBInstanceID)
			}
		}

		parentSeq := target.ParentCommitSeq
		newInst := target.DBInstanceID
		target = cur.MergeMax(target)
		if clearRecovery {
			// R3-P1-01 + P0-03：成功对账采用全新 DBInstanceID、清空已重放完的 RecoveryStops，并受版本保护清除 RecoveryPending 与 AdmissionClosed。
			target.DBInstanceID = newInst
			target.ParentCommitSeq = 0
			target.RecoveryStops = nil
			target.AdmissionClosed = false
			if target.StateGeneration <= cur.StateGeneration {
				target.StateGeneration = cur.StateGeneration + 1
			}
			if target.CommitSeq <= cur.CommitSeq {
				target.CommitSeq = cur.CommitSeq + 1
			}
			if target.MinControlGrantRev <= cur.MinControlGrantRev {
				target.MinControlGrantRev = cur.MinControlGrantRev + 1
			}
			target.RecoveryPending = false
		} else if forceAdvanceOnRecovery && s.recoveryPending.Load() {
			target.ParentCommitSeq = 0
			if target.CommitSeq <= cur.CommitSeq {
				target.CommitSeq = cur.CommitSeq + 1
			}
			if target.StateGeneration <= cur.StateGeneration {
				target.StateGeneration = cur.StateGeneration + 1
			}
		} else {
			target.ParentCommitSeq = parentSeq
		}
	} else if clearRecovery {
		target.RecoveryPending = false
		target.RecoveryStops = nil
		target.ParentCommitSeq = 0
	}
	if !clearRecovery && s.recoveryPending.Load() {
		target.RecoveryPending = true
		target.ParentCommitSeq = 0
	}
	return s.anchor.Save(ctx, target)
}

// commitWithAnchorLocked 先推进外锚再提交 DB（P1-02）：外锚失败立即回滚 DB 并持久化 recovery_pending=1；
// DB 提交失败时外锚已推进至更高水位，旧备份同样被硬拦截。
func (s *LocalStateDB) commitWithAnchorLocked(ctx context.Context, tx *sql.Tx, committed *bool, anchorSt AnchorState, forceAdvanceOnRecovery, clearRecovery bool) error {
	if err := s.publishAnchorPreCommitLocked(ctx, anchorSt, forceAdvanceOnRecovery, clearRecovery); err != nil {
		_ = tx.Rollback()
		*committed = true
		s.closeAdmissionOnAnchorFailLocked()
		return err
	}
	if err := tx.Commit(); err != nil {
		*committed = true
		s.closeAdmissionOnAnchorFailLocked()
		return err
	}
	*committed = true
	return nil
}

// ReconcileAndOpenAdmission 在备份恢复核对完权威逐作用域控制态、停止代、授权代与未决操作后，
// 同事务冻结所有未核验历史 running 记录、保护本轮恢复期新 STOP、按完整四元组核验 Outbox 并受版本保护清除外锚恢复标记（P0-01 + P0-02 + R3-P1-01）。
func (s *LocalStateDB) ReconcileAndOpenAdmission(ctx context.Context, req ReconcileRequest) (uint64, error) {
	if !req.PendingOpsVerified {
		return 0, fmt.Errorf("%w: pending outbox/dispatch operations must be verified before opening admission", ErrRecoveryRequired)
	}
	if req.ControlGrantRev == 0 {
		return 0, fmt.Errorf("%w: control_grant_rev must be >= 1", ErrRecoveryRequired)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var curGen, curCommit, curStop, curAuth, curCtrl, curKVRev, curMinOutboxGen, curRestoreEpoch uint64
	var curRecPending, curLegacyIncomplete int
	if err := tx.QueryRowContext(ctx,
		"SELECT state_generation, commit_seq, max_stop_epoch, min_auth_epoch, control_gen, kv_rev, min_outbox_gen, restore_epoch, recovery_pending, legacy_migration_incomplete FROM _localstore_meta WHERE id = 1",
	).Scan(&curGen, &curCommit, &curStop, &curAuth, &curCtrl, &curKVRev, &curMinOutboxGen, &curRestoreEpoch, &curRecPending, &curLegacyIncomplete); err != nil {
		return 0, err
	}
	if memCtrl := s.controlGen.Load(); memCtrl > curCtrl {
		curCtrl = memCtrl
	}

	nextGen := curGen + 1
	nextCommit := curCommit + 1
	minStop := req.MinStopEpoch
	minAuth := req.MinAuthEpoch
	minCtrlFloor := curCtrl
	var requiredStopFloor, requiredAuthFloor uint64
	nextKVRev := curKVRev
	nextMinOutboxGen := curMinOutboxGen
	var anchored AnchorState
	var hasAnchored bool

	if s.anchor != nil {
		var aerr error
		anchored, hasAnchored, aerr = s.anchor.Load(ctx)
		if aerr != nil {
			return 0, aerr
		}
		if hasAnchored {
			if anchored.StateGeneration >= nextGen {
				nextGen = anchored.StateGeneration + 1
			}
			if anchored.CommitSeq >= nextCommit {
				nextCommit = anchored.CommitSeq + 1
			}
			if anchored.MinStopEpoch > minStop {
				minStop = anchored.MinStopEpoch
			}
			if anchored.MinAuthEpoch > minAuth {
				minAuth = anchored.MinAuthEpoch
			}
			if anchored.MinControlGrantRev > minCtrlFloor {
				minCtrlFloor = anchored.MinControlGrantRev
			}
			if anchored.MinKVRev > nextKVRev {
				nextKVRev = anchored.MinKVRev
			}
			if anchored.MinOutboxAttemptGen > nextMinOutboxGen {
				nextMinOutboxGen = anchored.MinOutboxAttemptGen
			}
			preRecStop := anchored.RecoveryBaseStopEpoch
			if preRecStop == 0 && len(anchored.RecoveryStops) == 0 {
				preRecStop = anchored.MinStopEpoch
			}
			if preRecStop > requiredStopFloor {
				requiredStopFloor = preRecStop
			}
			if anchored.MinAuthEpoch > requiredAuthFloor {
				requiredAuthFloor = anchored.MinAuthEpoch
			}
		}
	}
	// P0-02 根治（旧版第 5–9 轮外锚迁移完整性与版本背书保护）：
	// 凡库或外锚处于 LegacyMigrationIncomplete=true，或外锚记录过历史停锁水位（MinStopEpoch > 0 || requiredStopFloor > 0）
	// 却未达可信认证版（ScopeCoverageVersion < 2）或缺失 ScopeCoverageComplete / ScopeStatesComplete，
	// 无论是否仍在 recovery_pending 或经旧版链式升级，均严禁开放任何 running 作用域！
	legacyIncomplete := curLegacyIncomplete != 0 || (hasAnchored && anchored.LegacyMigrationIncomplete)
	if (legacyIncomplete && (curStop > 0 || anchored.MinStopEpoch > 0 || requiredStopFloor > 0)) ||
		(hasAnchored && (anchored.MinStopEpoch > 0 || requiredStopFloor > 0) &&
			(!anchored.ScopeCoverageComplete || !anchored.ScopeStatesComplete || anchored.ScopeCoverageVersion < currentScopeCoverageVersion)) {
		for _, sc := range req.VerifiedScopes {
			if sc.ScopeKey != "" && sc.DesiredState == "running" {
				floor := requiredStopFloor
				if anchored.MinStopEpoch > floor {
					floor = anchored.MinStopEpoch
				}
				return 0, fmt.Errorf("%w: legacy external anchor lacks verified per-scope coverage/state proof (min_stop_epoch=%d, coverage_complete=%v, states_complete=%v, coverage_version=%d, legacy_incomplete=%v); refusing to reopen running scope %s",
					ErrRecoveryRequired, floor, anchored.ScopeCoverageComplete, anchored.ScopeStatesComplete, anchored.ScopeCoverageVersion, legacyIncomplete, sc.ScopeKey)
			}
		}
	}
	// P0-02：在备份恢复态下，强验全局及逐作用域停止下限新鲜度！
	inRecovery := s.recoveryPending.Load() || curRecPending != 0 || (hasAnchored && anchored.RecoveryPending)
	if inRecovery {
		if req.MinStopEpoch < requiredStopFloor {
			return 0, fmt.Errorf("%w: stale reconcile snapshot min_stop_epoch=%d < required_floor=%d",
				ErrRevisionConflict, req.MinStopEpoch, requiredStopFloor)
		}
		if req.MinAuthEpoch < requiredAuthFloor {
			return 0, fmt.Errorf("%w: stale reconcile snapshot min_auth_epoch=%d < required_floor=%d",
				ErrRevisionConflict, req.MinAuthEpoch, requiredAuthFloor)
		}
		if hasAnchored && len(anchored.ScopeStopFloors) > 0 {
			for _, sc := range req.VerifiedScopes {
				if sc.ScopeKey == "" {
					continue
				}
				if _, isRecStop := anchored.RecoveryStops[sc.ScopeKey]; isRecStop {
					continue
				}
				if floor, ok := anchored.ScopeStopFloors[sc.ScopeKey]; ok && sc.StopEpoch < floor {
					return 0, fmt.Errorf("%w: stale scope %s stop_epoch=%d < anchored scope_stop_floor=%d",
						ErrRevisionConflict, sc.ScopeKey, sc.StopEpoch, floor)
				}
			}
		}
	}
	// P0-02：ControlGrantRev 必须严格大于历史已用控制授权代，禁止重放旧控制代开闸！
	if req.ControlGrantRev <= minCtrlFloor {
		return 0, fmt.Errorf("%w: stale control_grant_rev=%d <= historical=%d", ErrRevisionConflict, req.ControlGrantRev, minCtrlFloor)
	}
	if curStop > minStop {
		minStop = curStop
	}
	if curAuth > minAuth {
		minAuth = curAuth
	}

	now := time.Now().UnixNano()
	nextCtrl := req.ControlGrantRev

	// P0-01 根治：先将外锚持久化的恢复期逐作用域紧急 STOP 重放进本事务（防恢复中断重铺旧备丢失 STOP）！
	if hasAnchored && len(anchored.RecoveryStops) > 0 {
		for scopeKey, rec := range anchored.RecoveryStops {
			if err := replayRecoveryStopOnDB(ctx, tx, scopeKey, rec, now); err != nil {
				return 0, err
			}
			if rec.StopEpoch > minStop {
				minStop = rec.StopEpoch
			}
		}
	}

	// P0-02 关键根治：先把旧备份中所有既有历史 running 作用域置为 stopped 并标记独立整型列 restore_frozen=1。
	if _, err := tx.ExecContext(ctx, `
UPDATE _localstore_stop_locks
SET desired_state = 'stopped', restore_frozen = 1, reason = 'unverified_after_restore', updated_at = ?
WHERE desired_state = 'running'`, now,
	); err != nil {
		return 0, err
	}

	mergedScopeFloors := make(map[string]uint64)
	mergedScopeStates := make(map[string]AnchorScopeStopState)
	if hasAnchored {
		for k, v := range anchored.ScopeStopFloors {
			mergedScopeFloors[k] = v
		}
		for k, v := range anchored.ScopeStopStates {
			mergedScopeStates[k] = v
		}
	}
	verifiedScopeSet := make(map[string]bool, len(req.VerifiedScopes))

	// 同事务还原每一个在 VerifiedScopes 中经权威明确核验的作用域控制态。
	for _, sc := range req.VerifiedScopes {
		if sc.ScopeKey == "" {
			continue
		}
		verifiedScopeSet[sc.ScopeKey] = true
		desired := sc.DesiredState
		if desired != "running" {
			desired = "stopped"
		}
		reason := sc.Reason
		var existingEpoch uint64
		var existingDesired, existingReason string
		var existingRecoveryLocked, existingRestoreFrozen int
		err := tx.QueryRowContext(ctx,
			"SELECT stop_epoch, desired_state, reason, recovery_locked, restore_frozen FROM _localstore_stop_locks WHERE scope_key = ?", sc.ScopeKey,
		).Scan(&existingEpoch, &existingDesired, &existingReason, &existingRecoveryLocked, &existingRestoreFrozen)
		epoch := sc.StopEpoch
		keepRecoveryLocked := 0
		if err == nil {
			if existingEpoch > epoch {
				epoch = existingEpoch
			}
			if existingRecoveryLocked != 0 {
				desired = "stopped"
				keepRecoveryLocked = 1
				if existingReason != "" {
					reason = existingReason
				}
			} else if existingDesired == "stopped" && existingRestoreFrozen == 0 && existingEpoch >= sc.StopEpoch {
				desired = "stopped"
				if existingReason != "" {
					reason = existingReason
				}
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
		// P0-02 根治（消除同代不同备份对账分歧）：若外锚最新提交记录该作用域在 >= sc.StopEpoch 代处于未解停的 stopped 状态，
		// 无论当前所选备份中是否存有该行，均统一保持 stopped，绝不因备份选择不同而放行！
		if aState, ok := mergedScopeStates[sc.ScopeKey]; ok {
			if aState.StopEpoch > epoch {
				epoch = aState.StopEpoch
			}
			if aState.DesiredState == "stopped" && aState.StopEpoch >= sc.StopEpoch {
				desired = "stopped"
				if reason == "" {
					reason = "anchored_active_stop"
				}
			}
		}
		if epoch > minStop {
			minStop = epoch
		}
		if epoch > mergedScopeFloors[sc.ScopeKey] {
			mergedScopeFloors[sc.ScopeKey] = epoch
		}
		nextAnchorState := AnchorScopeStopState{
			StopEpoch:        epoch,
			DesiredState:     desired,
			UpdatedCommitSeq: nextCommit,
		}
		if prevState, ok := mergedScopeStates[sc.ScopeKey]; ok {
			mergedScopeStates[sc.ScopeKey] = mergeAnchorScopeStopState(prevState, nextAnchorState)
		} else {
			mergedScopeStates[sc.ScopeKey] = nextAnchorState
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_stop_locks (scope_key, stop_epoch, desired_state, reason, reconciled_ctrl_gen, recovery_locked, restore_frozen, updated_at)
VALUES (?, ?, ?, ?, ?, ?, 0, ?)
ON CONFLICT(scope_key) DO UPDATE SET
	stop_epoch = excluded.stop_epoch,
	desired_state = excluded.desired_state,
	reason = excluded.reason,
	reconciled_ctrl_gen = excluded.reconciled_ctrl_gen,
	recovery_locked = excluded.recovery_locked,
	restore_frozen = 0,
	updated_at = excluded.updated_at`,
			sc.ScopeKey, epoch, desired, reason, nextCtrl, keepRecoveryLocked, now,
		); err != nil {
			return 0, err
		}
	}

	// P0-02：外锚 ScopeStopFloors 中未出现在 VerifiedScopes 的作用域也必须在本地固化为 stopped@floor。
	for scopeKey, floor := range mergedScopeFloors {
		if verifiedScopeSet[scopeKey] || floor == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO _localstore_stop_locks (scope_key, stop_epoch, desired_state, reason, reconciled_ctrl_gen, recovery_locked, restore_frozen, updated_at)
VALUES (?, ?, 'stopped', 'anchored_stop_floor_unverified', 0, 0, 0, ?)
ON CONFLICT(scope_key) DO UPDATE SET
	stop_epoch = MAX(_localstore_stop_locks.stop_epoch, excluded.stop_epoch),
	desired_state = 'stopped',
	restore_frozen = 0,
	updated_at = excluded.updated_at`,
			scopeKey, floor, now,
		); err != nil {
			return 0, err
		}
	}

	// P0-02 根治：仅按完整 (author_agent, target_scope, op_id, intent_digest) 四元组放行历史 PENDING Outbox。
	verifiedMap := make(map[string][][]byte, len(req.VerifiedOps))
	for _, op := range req.VerifiedOps {
		if op.AuthorAgent == "" || op.TargetScope == "" || op.OpID == "" || len(op.IntentDigest) == 0 {
			continue
		}
		k := op.AuthorAgent + "\x00" + op.TargetScope + "\x00" + op.OpID
		verifiedMap[k] = append(verifiedMap[k], op.IntentDigest)
	}
	if len(verifiedMap) == 0 {
		if _, err := tx.ExecContext(ctx, `
UPDATE _localstore_outbox
SET status = 'UNKNOWN', reason = 'unverified_after_restore', updated_at = ?
WHERE status = 'PENDING'`, now,
		); err != nil {
			return 0, err
		}
	} else {
		rows, err := tx.QueryContext(ctx, "SELECT seq, author_agent, target_scope, op_id, intent_digest FROM _localstore_outbox WHERE status = 'PENDING'")
		if err != nil {
			return 0, err
		}
		var toPause []int64
		for rows.Next() {
			var seq int64
			var author, scope, opID string
			var digest []byte
			if err := rows.Scan(&seq, &author, &scope, &opID, &digest); err != nil {
				_ = rows.Close()
				return 0, err
			}
			k := author + "\x00" + scope + "\x00" + opID
			matched := false
			for _, want := range verifiedMap[k] {
				if bytes.Equal(digest, want) {
					matched = true
					break
				}
			}
			if !matched {
				toPause = append(toPause, seq)
			}
		}
		_ = rows.Close()
		for _, seq := range toPause {
			if _, err := tx.ExecContext(ctx,
				"UPDATE _localstore_outbox SET status = 'UNKNOWN', reason = 'unverified_after_restore', updated_at = ? WHERE seq = ?",
				now, seq,
			); err != nil {
				return 0, err
			}
		}
	}

	// P1-08 & P1-10：
	// 1. 递增 restore_epoch 并彻底废弃备份中全部历史 Outbox 租约（清 lease_until、抬升 attempt_gen）；
	// 2. 跃升 kv_rev 并对备份中全部存活 KV 行逐行重签严格高于 MinKVRev 的新修订号，彻底失效历史 rev1 CAS！
	var maxTableKVRev, maxTableOutboxGen uint64
	_ = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(rev), 0) FROM _localstore_kv").Scan(&maxTableKVRev)
	_ = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(attempt_gen), 0) FROM _localstore_outbox").Scan(&maxTableOutboxGen)
	if maxTableKVRev > nextKVRev {
		nextKVRev = maxTableKVRev
	}
	if u := uint64(time.Now().UnixMicro()); u > nextKVRev {
		nextKVRev = u
	}
	nextKVRev++

	type bucketKey struct {
		bucket string
		key    string
	}
	kvRows, err := tx.QueryContext(ctx, "SELECT bucket, key FROM _localstore_kv ORDER BY bucket ASC, key ASC")
	if err != nil {
		return 0, err
	}
	var liveKeys []bucketKey
	for kvRows.Next() {
		var bk bucketKey
		if err := kvRows.Scan(&bk.bucket, &bk.key); err != nil {
			_ = kvRows.Close()
			return 0, err
		}
		liveKeys = append(liveKeys, bk)
	}
	_ = kvRows.Close()
	for _, bk := range liveKeys {
		nextKVRev++
		if _, err := tx.ExecContext(ctx,
			"UPDATE _localstore_kv SET rev = ?, updated_at = ? WHERE bucket = ? AND key = ?",
			nextKVRev, now, bk.bucket, bk.key,
		); err != nil {
			return 0, err
		}
	}

	if maxTableOutboxGen > nextMinOutboxGen {
		nextMinOutboxGen = maxTableOutboxGen
	}
	nextMinOutboxGen++
	nextRestoreEpoch := curRestoreEpoch + 1
	if _, err := tx.ExecContext(ctx, `
UPDATE _localstore_outbox
SET lease_until = 0, attempt_gen = MAX(attempt_gen, ?), updated_at = ?
WHERE status IN ('PENDING', 'UNKNOWN')`,
		nextMinOutboxGen, now,
	); err != nil {
		return 0, err
	}

	// P0-01 两阶段提交 + P0-03 新实例签发：
	// Phase 1（SQLite 提交前）推进外锚至准备态，仍保持 RecoveryPending=true 且保留全部 RecoveryStops；
	// SQLite 提交落盘最终态 (finalGen, finalCommit, newInstID, recovery_pending=0)；
	// Phase 2（SQLite 提交明确成功后！）再清除外锚 RecoveryPending 与 RecoveryStops！
	prepGen := nextGen
	prepCommit := nextCommit
	finalGen := prepGen + 1
	finalCommit := prepCommit + 1
	newInstID := generateDBInstanceID()

	if _, err := tx.ExecContext(ctx, `
UPDATE _localstore_meta
SET db_instance_id = ?, state_generation = ?, commit_seq = ?, max_stop_epoch = ?, min_auth_epoch = ?,
    recovery_pending = 0, admission_closed = 0, reconciled_stop_floor = ?, reconciled_ctrl_gen = ?,
    kv_rev = ?, min_outbox_gen = ?, restore_epoch = ?, control_gen = ?, updated_at = ?
WHERE id = 1`,
		newInstID, finalGen, finalCommit, minStop, minAuth, minStop, nextCtrl, nextKVRev, nextMinOutboxGen, nextRestoreEpoch, nextCtrl, now,
	); err != nil {
		return 0, err
	}

	scopeCoverageComplete := !legacyIncomplete && (!hasAnchored || anchored.ScopeCoverageComplete)
	scopeStatesComplete := !legacyIncomplete && (!hasAnchored || anchored.ScopeStatesComplete)
	scopeCoverageVersion := currentScopeCoverageVersion
	if legacyIncomplete {
		scopeCoverageVersion = 0
	} else if hasAnchored && anchored.ScopeCoverageVersion < currentScopeCoverageVersion {
		scopeCoverageVersion = anchored.ScopeCoverageVersion
	}
	if s.anchor != nil {
		prepAnchor := AnchorState{
			DBInstanceID:              anchored.DBInstanceID,
			StateGeneration:           prepGen,
			CommitSeq:                 prepCommit,
			MinStopEpoch:              minStop,
			RecoveryBaseStopEpoch:     requiredStopFloor,
			MinAuthEpoch:              minAuth,
			MinControlGrantRev:        minCtrlFloor,
			MinKVRev:                  nextKVRev,
			MinOutboxAttemptGen:       nextMinOutboxGen,
			AdmissionClosed:           true,
			RecoveryPending:           true,
			RecoveryStops:             anchored.RecoveryStops,
			ScopeStopFloors:           mergedScopeFloors,
			ScopeStopStates:           mergedScopeStates,
			ScopeCoverageComplete:     scopeCoverageComplete,
			ScopeStatesComplete:       scopeStatesComplete,
			ScopeCoverageVersion:      scopeCoverageVersion,
			LegacyMigrationIncomplete: legacyIncomplete,
		}
		if err := s.publishAnchorPreCommitLocked(ctx, prepAnchor, false, false); err != nil {
			_ = tx.Rollback()
			committed = true
			s.closeAdmissionOnAnchorFailLocked()
			return 0, err
		}
	}

	if err := ctx.Err(); err != nil {
		_ = tx.Rollback()
		committed = true
		s.closeAdmissionOnAnchorFailLocked()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		committed = true
		s.closeAdmissionOnAnchorFailLocked()
		return 0, err
	}
	committed = true

	if s.anchor != nil {
		finalAnchor := AnchorState{
			DBInstanceID:          newInstID,
			StateGeneration:       finalGen,
			CommitSeq:             finalCommit,
			MinStopEpoch:          minStop,
			RecoveryBaseStopEpoch: minStop,
			MinAuthEpoch:          minAuth,
			MinControlGrantRev:    nextCtrl,
			MinKVRev:              nextKVRev,
			MinOutboxAttemptGen:   nextMinOutboxGen,
			AdmissionClosed:           false,
			RecoveryPending:           false,
			ScopeStopFloors:           mergedScopeFloors,
			ScopeStopStates:           mergedScopeStates,
			ScopeCoverageComplete:     scopeCoverageComplete,
			ScopeStatesComplete:       scopeStatesComplete,
			ScopeCoverageVersion:      scopeCoverageVersion,
			LegacyMigrationIncomplete: legacyIncomplete,
		}
		if err := s.publishAnchorPreCommitLocked(ctx, finalAnchor, false, true); err != nil {
			s.closeAdmissionOnAnchorFailLocked()
			return 0, err
		}
	}

	if s.dbInstanceRelease != nil && newInstID != s.dbInstanceID {
		if nextRel, err := acquireActiveDBInstance(newInstID); err == nil {
			s.dbInstanceRelease()
			s.dbInstanceRelease = nextRel
		}
	}
	s.dbInstanceID = newInstID
	s.recoveryPending.Store(false)
	s.controlGen.Store(nextCtrl)
	s.admissionClosed.Store(false)
	return finalGen, nil
}

// Meta 返回当前库内记录的完整外锚水位（含 recovery_pending、admission_closed 与 legacy_migration_incomplete）。
func (s *LocalStateDB) Meta(ctx context.Context) (AnchorState, error) {
	var st AnchorState
	var rec, adm, legacyInc int
	err := s.db.QueryRowContext(ctx,
		"SELECT db_instance_id, state_generation, commit_seq, max_stop_epoch, min_auth_epoch, control_gen, kv_rev, min_outbox_gen, recovery_pending, admission_closed, legacy_migration_incomplete FROM _localstore_meta WHERE id = 1",
	).Scan(&st.DBInstanceID, &st.StateGeneration, &st.CommitSeq, &st.MinStopEpoch, &st.MinAuthEpoch, &st.MinControlGrantRev, &st.MinKVRev, &st.MinOutboxAttemptGen, &rec, &adm, &legacyInc)
	st.RecoveryPending = rec != 0
	st.AdmissionClosed = adm != 0
	st.LegacyMigrationIncomplete = legacyInc != 0
	return st, err
}

// AdvanceAuthEpoch 持久化推进已观测到的最小授权/撤权代次并单调同步外锚。
func (s *LocalStateDB) AdvanceAuthEpoch(ctx context.Context, authEpoch uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	st, err := s.bumpMetaInTx(ctx, tx, true, 0, authEpoch)
	if err != nil {
		return err
	}
	return s.commitWithAnchorLocked(ctx, tx, &committed, st, true, false)
}

func (s *LocalStateDB) bumpMetaInTx(ctx context.Context, tx *sql.Tx, bumpGen bool, stopEpoch, authEpoch uint64) (AnchorState, error) {
	var st AnchorState
	var rec int
	if err := tx.QueryRowContext(ctx,
		"SELECT db_instance_id, state_generation, commit_seq, max_stop_epoch, min_auth_epoch, control_gen, kv_rev, min_outbox_gen, recovery_pending FROM _localstore_meta WHERE id = 1",
	).Scan(&st.DBInstanceID, &st.StateGeneration, &st.CommitSeq, &st.MinStopEpoch, &st.MinAuthEpoch, &st.MinControlGrantRev, &st.MinKVRev, &st.MinOutboxAttemptGen, &rec); err != nil {
		return st, err
	}
	st.RecoveryPending = rec != 0
	prevCommit := st.CommitSeq
	st.CommitSeq++
	if !st.RecoveryPending && !s.recoveryPending.Load() {
		st.ParentCommitSeq = prevCommit
	}
	if bumpGen {
		st.StateGeneration++
	}
	if stopEpoch > st.MinStopEpoch {
		st.MinStopEpoch = stopEpoch
	}
	if !st.RecoveryPending && !s.recoveryPending.Load() {
		st.RecoveryBaseStopEpoch = st.MinStopEpoch
	}
	if authEpoch > st.MinAuthEpoch {
		st.MinAuthEpoch = authEpoch
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE _localstore_meta SET state_generation = ?, commit_seq = ?, max_stop_epoch = ?, min_auth_epoch = ?, updated_at = ? WHERE id = 1",
		st.StateGeneration, st.CommitSeq, st.MinStopEpoch, st.MinAuthEpoch, time.Now().UnixNano(),
	); err != nil {
		return st, err
	}
	return st, nil
}

// Backup 执行 SQLite 在线一致性热备（P1-03）：先写临时文件校验并 fsync 后再原子替换，失败绝不删除旧备。
func (s *LocalStateDB) Backup(ctx context.Context, destPath string) (BackupManifest, error) {
	if destPath == "" {
		return BackupManifest{}, fmt.Errorf("empty backup destination path")
	}
	srcAbs, err := filepath.Abs(s.path)
	if err != nil {
		return BackupManifest{}, err
	}
	dstAbs, err := filepath.Abs(destPath)
	if err != nil {
		return BackupManifest{}, err
	}
	if srcAbs == dstAbs {
		return BackupManifest{}, fmt.Errorf("backup destination must not equal live database path")
	}
	if sInfo, err1 := os.Stat(srcAbs); err1 == nil {
		if dInfo, err2 := os.Stat(dstAbs); err2 == nil && os.SameFile(sInfo, dInfo) {
			return BackupManifest{}, fmt.Errorf("backup destination refers to the same file as live database")
		}
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	dir := filepath.Dir(dstAbs)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return BackupManifest{}, err
	}

	st, err := s.Meta(ctx)
	if err != nil {
		return BackupManifest{}, err
	}

	tmpPath := filepath.Join(dir, fmt.Sprintf(".%s.bak.%d.tmp", filepath.Base(dstAbs), time.Now().UnixNano()))
	defer func() { _ = os.Remove(tmpPath) }()

	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", tmpPath); err != nil {
		return BackupManifest{}, err
	}
	ro, err := sql.Open("sqlite", buildSQLiteDSN(tmpPath, defaultBusyTimeout, true, true))
	if err != nil {
		return BackupManifest{}, err
	}
	checkErr := verifySQLiteIntegrity(ctx, ro)
	_ = ro.Close()
	if checkErr != nil {
		return BackupManifest{}, fmt.Errorf("backup integrity verification failed: %w", checkErr)
	}
	f, err := os.OpenFile(tmpPath, os.O_RDONLY, 0)
	if err != nil {
		return BackupManifest{}, err
	}
	syncErr := f.Sync()
	_ = f.Close()
	if syncErr != nil {
		return BackupManifest{}, syncErr
	}

	if err := os.Rename(tmpPath, dstAbs); err != nil {
		return BackupManifest{}, err
	}
	if err := syncDir(dir); err != nil {
		return BackupManifest{}, err
	}

	return BackupManifest{
		Path:            destPath,
		StateGeneration: st.StateGeneration,
		CommitSeq:       st.CommitSeq,
		StopEpoch:       st.MinStopEpoch,
		AuthEpoch:       st.MinAuthEpoch,
	}, nil
}

// Close 关闭底层数据库连接并通知所有 Watch 协程干净退出（零泄漏）。
func (s *LocalStateDB) Close() error {
	s.watchMu.Lock()
	if !s.closed {
		s.closed = true
		close(s.closeCh)
	}
	for bucket, subs := range s.watchers {
		for id, w := range subs {
			close(w.ch)
			delete(subs, id)
		}
		delete(s.watchers, bucket)
	}
	s.watchMu.Unlock()
	err := s.db.Close()
	if s.dbInstanceRelease != nil {
		s.dbInstanceRelease()
		s.dbInstanceRelease = nil
	}
	if s.ownerRelease != nil {
		if rerr := s.ownerRelease(); err == nil {
			err = rerr
		}
		s.ownerRelease = nil
	}
	return err
}

// ScopedStore 为单一业务模块（如 M3 collab 或 M4 runtime）提供严格表归属隔离的受限事务入口。
type ScopedStore struct {
	parent *LocalStateDB
	scope  string
}

// ScopedTx 封装受限 SQL 执行能力，模块仅可在注册作用域内读写自有表，严禁暴露 *sql.Tx。
type ScopedTx struct {
	tx          *sql.Tx
	scope       string
	tableOwners map[string]string
	readOnly    bool
	mutated     bool
}

// Scope 返回绑定到指定模块作用域的受限存储句柄。
func (s *LocalStateDB) Scope(module string) (*ScopedStore, error) {
	if module == "" || strings.HasPrefix(module, "_") {
		return nil, fmt.Errorf("%w: invalid scope %q", ErrScopeViolation, module)
	}
	return &ScopedStore{parent: s, scope: strings.ToLower(module)}, nil
}

// InTx 在持写锁后核验准入与控制代次，执行模块自有读写并推进 commit_seq 外锚水位（P0-04）。
func (sc *ScopedStore) InTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	return sc.InTxWithControlGen(ctx, sc.parent.controlGen.Load(), fn)
}

// InTxWithControlGen 显式绑定排队前的控制代次执行普通模块事务，跨关闸周期旧请求一律失效（P0-04）。
func (sc *ScopedStore) InTxWithControlGen(ctx context.Context, expectedControlGen uint64, fn func(tx *ScopedTx) error) error {
	return sc.runTx(ctx, true, expectedControlGen, false, fn)
}

// ControlTx 用于 STOP/结果落盘/清理/对账等紧急控制事务：豁免普通准入检查，但凡有数据写入必推进 commit_seq 外锚（根治 P0-03）！
func (sc *ScopedStore) ControlTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	return sc.runTx(ctx, false, 0, false, fn)
}

// ReadTx 执行纯只读模块查询事务（不修改数据、不推进外锚）。
func (sc *ScopedStore) ReadTx(ctx context.Context, fn func(tx *ScopedTx) error) error {
	return sc.runTx(ctx, false, 0, true, fn)
}

func (sc *ScopedStore) runTx(ctx context.Context, requireAdmission bool, expectedControlGen uint64, readOnly bool, fn func(tx *ScopedTx) error) error {
	sc.parent.writeMu.Lock()
	defer sc.parent.writeMu.Unlock()

	if requireAdmission {
		if err := sc.parent.checkAdmissionAndControlGenLocked(expectedControlGen); err != nil {
			return err
		}
	}

	tx, err := sc.parent.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly})
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if requireAdmission {
		if err := sc.parent.checkAdmissionAndControlGenInTx(ctx, tx, expectedControlGen); err != nil {
			return err
		}
	}

	stx := &ScopedTx{
		tx:          tx,
		scope:       sc.scope,
		tableOwners: sc.parent.tableOwners,
		readOnly:    readOnly,
	}
	if err := fn(stx); err != nil {
		return err
	}

	// P0-03 根治：一切非只读事务（包括 InTx 与 ControlTx，无论通过 Exec 还是 QueryRow RETURNING 写库）
	// 一律推进 commit_seq 并落盘外锚，彻底杜绝方法名误判写入导致漏推外锚！仅 ReadTx 强制只读拒写。
	if !readOnly {
		anchorSt, err := sc.parent.bumpMetaInTx(ctx, tx, false, 0, 0)
		if err != nil {
			return err
		}
		return sc.parent.commitWithAnchorLocked(ctx, tx, &committed, anchorSt, !requireAdmission, false)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

func (t *ScopedTx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if t.readOnly {
		return nil, fmt.Errorf("%w: Exec not allowed in ReadTx", ErrScopeViolation)
	}
	if err := validateScopedQuery(t.scope, query, t.tableOwners); err != nil {
		return nil, err
	}
	res, err := t.tx.ExecContext(ctx, query, args...)
	if err == nil {
		t.mutated = true
	}
	return res, err
}

func (t *ScopedTx) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if t.readOnly {
		if err := validateReadOnlyQuery(t.scope, query, t.tableOwners); err != nil {
			return nil, err
		}
	} else if err := validateScopedQuery(t.scope, query, t.tableOwners); err != nil {
		return nil, err
	}
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *ScopedTx) QueryRow(ctx context.Context, query string, args ...any) (*sql.Row, error) {
	if t.readOnly {
		if err := validateReadOnlyQuery(t.scope, query, t.tableOwners); err != nil {
			return nil, err
		}
	} else if err := validateScopedQuery(t.scope, query, t.tableOwners); err != nil {
		return nil, err
	}
	return t.tx.QueryRowContext(ctx, query, args...), nil
}
