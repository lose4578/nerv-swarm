package localstore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ProjectionConfig 配置独立纯净可重建的派生读模型库 projection.db。
type ProjectionConfig struct {
	Path        string
	BusyTimeout time.Duration
	Migrations  []Migration
}

// StreamCheckpoint 记录单条权威流的投影消费水位（区分完整前缀与稀疏过滤流，P1-09）。
type StreamCheckpoint struct {
	StreamKey       string
	LastSeq         uint64
	LastEventDigest []byte
	Filtered        bool
	UpdatedAt       time.Time
}

// FTSHit 表示 CJK FTS5 trigram 全文检索命中结果。
type FTSHit struct {
	StreamKey string
	Seq       uint64
	Title     string
	Body      string
}

// ProjectionDB 管理 100% 可删除、可确定性重建的 projection.db 生命周期（零外部副作用句柄）。
// writeMu 串行化 ApplyBatch / Reset / Rebuild 防止重建丢失线上并发写（P1-04）；
// mu 保护读端与原子切换零数据竞争。
type ProjectionDB struct {
	cfg     ProjectionConfig
	writeMu sync.Mutex
	mu      sync.RWMutex
	db      *sql.DB
	closed  bool
}

// OpenProjection 打开或创建 projection.db（WAL + synchronous=NORMAL + FTS5 trigram）。
func OpenProjection(ctx context.Context, cfg ProjectionConfig) (*ProjectionDB, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("empty projection.db path")
	}
	if cfg.BusyTimeout <= 0 {
		cfg.BusyTimeout = defaultBusyTimeout
	}
	projOwners := make(map[string]string)
	for _, m := range cfg.Migrations {
		if m.Scope == "" || strings.HasPrefix(m.Scope, "_") || m.Version <= 0 {
			return nil, fmt.Errorf("%w: invalid projection migration scope=%q version=%d", ErrScopeViolation, m.Scope, m.Version)
		}
		tbls, err := validateMigrationSQL(m.Scope, m.SQL, projOwners)
		if err != nil {
			return nil, err
		}
		scopeLow := strings.ToLower(m.Scope)
		for _, t := range tbls {
			projOwners[t] = scopeLow
		}
	}
	db, err := openAndInitProjectionSQLite(ctx, cfg.Path, cfg.BusyTimeout, cfg.Migrations)
	if err != nil {
		return nil, err
	}
	return &ProjectionDB{cfg: cfg, db: db}, nil
}

func openAndInitProjectionSQLite(ctx context.Context, path string, busyTimeout time.Duration, migrations []Migration) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	db, err := openSQLite(path, busyTimeout, false)
	if err != nil {
		return nil, err
	}
	const ddl = `
CREATE TABLE IF NOT EXISTS _projection_migrations (
	scope TEXT NOT NULL,
	version INTEGER NOT NULL,
	applied_at INTEGER NOT NULL,
	PRIMARY KEY (scope, version)
);

CREATE TABLE IF NOT EXISTS _projection_checkpoints (
	stream_key TEXT PRIMARY KEY,
	last_seq INTEGER NOT NULL,
	last_event_digest BLOB NOT NULL,
	is_filtered INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS _projection_fts USING fts5(
	stream_key UNINDEXED,
	seq UNINDEXED,
	title,
	body,
	tokenize = 'trigram'
);
`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		_ = db.Close()
		return nil, err
	}
	// 兼容已有 projection.db 补列 is_filtered。
	var hasCol bool
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(_projection_checkpoints);")
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err == nil && strings.EqualFold(name, "is_filtered") {
			hasCol = true
		}
	}
	_ = rows.Close()
	if !hasCol {
		// P1-09 根治：历史老库缺少 is_filtered 列时，既有检查点完整前缀属性未知，保守标记 is_filtered=1。
		if _, err := db.ExecContext(ctx, "ALTER TABLE _projection_checkpoints ADD COLUMN is_filtered INTEGER NOT NULL DEFAULT 1"); err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	// P1-09 版本化迁移（_projection@2）：无论直接从旧版升级还是经中间版本（曾以 DEFAULT 0 补列）链式升级，
	// 只要未落盘 _projection@2 标记，全部既有历史检查点一律保守置 is_filtered=1，须重建或重放 SetCheckpoint 方可满足普通读屏障。
	var hasProjV2 int
	v2Err := db.QueryRowContext(ctx,
		"SELECT 1 FROM _projection_migrations WHERE scope = '_projection' AND version = 2",
	).Scan(&hasProjV2)
	if errors.Is(v2Err, sql.ErrNoRows) {
		if _, err := db.ExecContext(ctx, "UPDATE _projection_checkpoints SET is_filtered = 1"); err != nil {
			_ = db.Close()
			return nil, err
		}
		if _, err := db.ExecContext(ctx,
			"INSERT OR IGNORE INTO _projection_migrations (scope, version, applied_at) VALUES ('_projection', 2, ?)",
			time.Now().UnixNano(),
		); err != nil {
			_ = db.Close()
			return nil, err
		}
	} else if v2Err != nil {
		_ = db.Close()
		return nil, v2Err
	}

	if err := applyProjectionMigrations(ctx, db, migrations); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func applyProjectionMigrations(ctx context.Context, db *sql.DB, migrations []Migration) error {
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
		err := db.QueryRowContext(ctx,
			"SELECT 1 FROM _projection_migrations WHERE scope = ? AND version = ?",
			m.Scope, m.Version,
		).Scan(&exists)
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		tx, err := db.BeginTx(ctx, nil)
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
			return fmt.Errorf("apply projection migration %s@%d: %w", m.Scope, m.Version, err)
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO _projection_migrations (scope, version, applied_at) VALUES (?, ?, ?)",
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

func (p *ProjectionDB) acquireReadDB() (*sql.DB, error) {
	p.mu.RLock()
	if p.closed || p.db == nil {
		p.mu.RUnlock()
		return nil, ErrProjectionClosed
	}
	return p.db, nil
}

// VerifyPragmas 核验 projection.db 当前生效的 WAL / NORMAL / busy_timeout 参数。
func (p *ProjectionDB) VerifyPragmas(ctx context.Context) (PragmaStatus, error) {
	db, err := p.acquireReadDB()
	if err != nil {
		return PragmaStatus{}, err
	}
	defer p.mu.RUnlock()

	var st PragmaStatus
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&st.JournalMode); err != nil {
		return st, err
	}
	if err := db.QueryRowContext(ctx, "PRAGMA synchronous;").Scan(&st.Synchronous); err != nil {
		return st, err
	}
	if err := db.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&st.BusyTimeout); err != nil {
		return st, err
	}
	st.JournalMode = strings.ToLower(strings.TrimSpace(st.JournalMode))
	return st, nil
}

// ProjectionTx 封装单批次投影原子写入（投影表 + FTS5 + 分作用域 applied_through 同一事务提交），不泄露 *sql.Tx。
type ProjectionTx struct {
	tx *sql.Tx
}

func (t *ProjectionTx) Exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, query, args...)
}

func (t *ProjectionTx) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return t.tx.QueryContext(ctx, query, args...)
}

func (t *ProjectionTx) QueryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, query, args...)
}

// SetCheckpoint 按 StreamKey 严格校验完整流前缀连续性与摘要一致后更新 applied_through（is_filtered=0）。
func (t *ProjectionTx) SetCheckpoint(ctx context.Context, streamKey string, seq uint64, eventDigest []byte) error {
	return t.setCheckpoint(ctx, streamKey, seq, eventDigest, false)
}

// SetFilteredCheckpoint 用于稀疏过滤流（标记 is_filtered=1，严禁满足普通完整前缀读屏障，P1-09）。
func (t *ProjectionTx) SetFilteredCheckpoint(ctx context.Context, streamKey string, seq uint64, eventDigest []byte) error {
	return t.setCheckpoint(ctx, streamKey, seq, eventDigest, true)
}

func (t *ProjectionTx) setCheckpoint(ctx context.Context, streamKey string, seq uint64, eventDigest []byte, filtered bool) error {
	var curSeq uint64
	var curDigest []byte
	var curFiltered int
	err := t.tx.QueryRowContext(ctx,
		"SELECT last_seq, last_event_digest, is_filtered FROM _projection_checkpoints WHERE stream_key = ?",
		streamKey,
	).Scan(&curSeq, &curDigest, &curFiltered)
	if err == nil {
		if seq < curSeq {
			return fmt.Errorf("%w: stream=%s checkpoint regression cur=%d next=%d", ErrMonotonicRegression, streamKey, curSeq, seq)
		}
		if seq == curSeq {
			if !bytes.Equal(curDigest, eventDigest) {
				return fmt.Errorf("%w: stream=%s seq=%d event_digest conflict", ErrRecoveryRequired, streamKey, seq)
			}
			return nil
		}
		if !filtered && (curFiltered != 0 || seq > curSeq+1) {
			return fmt.Errorf("%w: stream=%s expected_next=%d got=%d", ErrCheckpointGap, streamKey, curSeq+1, seq)
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		if !filtered && seq > 1 {
			return fmt.Errorf("%w: stream=%s initial checkpoint must start at 1, got=%d", ErrCheckpointGap, streamKey, seq)
		}
	} else {
		return err
	}

	filteredFlag := 0
	if filtered || curFiltered != 0 {
		filteredFlag = 1
	}
	_, err = t.tx.ExecContext(ctx, `
INSERT INTO _projection_checkpoints (stream_key, last_seq, last_event_digest, is_filtered, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(stream_key) DO UPDATE SET
	last_seq = excluded.last_seq,
	last_event_digest = excluded.last_event_digest,
	is_filtered = excluded.is_filtered,
	updated_at = excluded.updated_at`,
		streamKey, seq, eventDigest, filteredFlag, time.Now().UnixNano(),
	)
	return err
}

// IndexDocument 幂等写入或替换 (stream_key, seq) 对应的 CJK FTS5 trigram 全文检索文档。
func (t *ProjectionTx) IndexDocument(ctx context.Context, streamKey string, seq uint64, title, body string) error {
	if _, err := t.tx.ExecContext(ctx,
		"DELETE FROM _projection_fts WHERE stream_key = ? AND seq = ?",
		streamKey, seq,
	); err != nil {
		return err
	}
	_, err := t.tx.ExecContext(ctx,
		"INSERT INTO _projection_fts (stream_key, seq, title, body) VALUES (?, ?, ?, ?)",
		streamKey, seq, title, body,
	)
	return err
}

// ApplyBatch 在单写者锁与单事务内提交一批投影更新，与 Rebuild 严格互斥防丢失线上写入（P1-04）。
func (p *ProjectionDB) ApplyBatch(ctx context.Context, fn func(tx *ProjectionTx) error) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	p.mu.RLock()
	if p.closed || p.db == nil {
		p.mu.RUnlock()
		return ErrProjectionClosed
	}
	db := p.db
	p.mu.RUnlock()

	return runProjectionTx(ctx, db, fn)
}

func runProjectionTx(ctx context.Context, db *sql.DB, fn func(tx *ProjectionTx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := fn(&ProjectionTx{tx: tx}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

// Query 只读查询投影视图（受 RLock 保护避免 Reset/Close 竞争）。
func (p *ProjectionDB) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	db, err := p.acquireReadDB()
	if err != nil {
		return nil, err
	}
	defer p.mu.RUnlock()
	return db.QueryContext(ctx, query, args...)
}

// QueryRow 只读查询单行投影视图（已关闭时返回安全 error row，不 nil panic）。
func (p *ProjectionDB) QueryRow(ctx context.Context, query string, args ...any) *sql.Row {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.db == nil {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		tmp, _ := sql.Open("sqlite", ":memory:")
		_ = tmp.Close()
		return tmp.QueryRowContext(cctx, query, args...)
	}
	return p.db.QueryRowContext(ctx, query, args...)
}

// GetCheckpoint 返回指定 StreamKey 当前的投影水位。
func (p *ProjectionDB) GetCheckpoint(ctx context.Context, streamKey string) (StreamCheckpoint, error) {
	db, err := p.acquireReadDB()
	if err != nil {
		return StreamCheckpoint{}, err
	}
	defer p.mu.RUnlock()

	var cp StreamCheckpoint
	var ts int64
	var filtered int
	err = db.QueryRowContext(ctx,
		"SELECT stream_key, last_seq, last_event_digest, is_filtered, updated_at FROM _projection_checkpoints WHERE stream_key = ?",
		streamKey,
	).Scan(&cp.StreamKey, &cp.LastSeq, &cp.LastEventDigest, &filtered, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return StreamCheckpoint{}, ErrNotFound
	}
	if err != nil {
		return StreamCheckpoint{}, err
	}
	cp.Filtered = filtered != 0
	cp.UpdatedAt = time.Unix(0, ts)
	return cp, nil
}

// ListCheckpoints 返回全部流的 applied_through 向量。
func (p *ProjectionDB) ListCheckpoints(ctx context.Context) ([]StreamCheckpoint, error) {
	db, err := p.acquireReadDB()
	if err != nil {
		return nil, err
	}
	defer p.mu.RUnlock()

	rows, err := db.QueryContext(ctx,
		"SELECT stream_key, last_seq, last_event_digest, is_filtered, updated_at FROM _projection_checkpoints ORDER BY stream_key ASC",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []StreamCheckpoint
	for rows.Next() {
		var cp StreamCheckpoint
		var ts int64
		var filtered int
		if err := rows.Scan(&cp.StreamKey, &cp.LastSeq, &cp.LastEventDigest, &filtered, &ts); err != nil {
			return nil, err
		}
		cp.Filtered = filtered != 0
		cp.UpdatedAt = time.Unix(0, ts)
		out = append(out, cp)
	}
	return out, rows.Err()
}

// CheckReadBarrier 校验完整前缀流投影水位是否已追平 minSeq；
// 稀疏过滤流（Filtered=true）严禁满足普通完整前缀读屏障（P1-09）。
func (p *ProjectionDB) CheckReadBarrier(ctx context.Context, streamKey string, minSeq uint64) error {
	if minSeq == 0 {
		return nil
	}
	cp, err := p.GetCheckpoint(ctx, streamKey)
	if errors.Is(err, ErrNotFound) || (err == nil && (cp.Filtered || cp.LastSeq < minSeq)) {
		return ErrProjectionLagging
	}
	return err
}

// CheckFilteredReadBarrier 显式用于过滤流场景检查水位是否达到 minSeq。
func (p *ProjectionDB) CheckFilteredReadBarrier(ctx context.Context, streamKey string, minSeq uint64) error {
	if minSeq == 0 {
		return nil
	}
	cp, err := p.GetCheckpoint(ctx, streamKey)
	if errors.Is(err, ErrNotFound) || (err == nil && cp.LastSeq < minSeq) {
		return ErrProjectionLagging
	}
	return err
}

// SearchFTS 使用 FTS5 trigram 分词器执行 CJK 与英文混合子串检索。
func (p *ProjectionDB) SearchFTS(ctx context.Context, query string, limit int) ([]FTSHit, error) {
	db, err := p.acquireReadDB()
	if err != nil {
		return nil, err
	}
	defer p.mu.RUnlock()

	if limit <= 0 {
		limit = 20
	}
	quoted := `"` + strings.ReplaceAll(query, `"`, `""`) + `"`
	rows, err := db.QueryContext(ctx, `
SELECT stream_key, seq, title, body
FROM _projection_fts
WHERE _projection_fts MATCH ?
ORDER BY bm25(_projection_fts)
LIMIT ?`,
		quoted, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hits []FTSHit
	for rows.Next() {
		var h FTSHit
		if err := rows.Scan(&h.StreamKey, &h.Seq, &h.Title, &h.Body); err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	return hits, rows.Err()
}

// Reset 在独立临时库完成初始化后再原子切换（持 writeMu 防并发写丢失，失败保留原库，P1-04）。
func (p *ProjectionDB) Reset(ctx context.Context) error {
	return p.rebuildInternal(ctx, nil)
}

// Rebuild 在独立临时库执行确定性重放并校验通过后再原子切换（持 writeMu 冻结并发写防回退丢失，P1-04）。
func (p *ProjectionDB) Rebuild(ctx context.Context, replay func(tx *ProjectionTx) error) error {
	return p.rebuildInternal(ctx, replay)
}

func (p *ProjectionDB) rebuildInternal(ctx context.Context, replay func(tx *ProjectionTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// 持 writeMu 冻结并发 ApplyBatch，杜绝“重建期间线上成功提交被切换覆盖回退”（P1-04）。
	// 读端仍可通过 mu.RLock 无阻塞并发查询旧库，仅最终原子切换时短持 mu.Lock。
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	dir := filepath.Dir(p.cfg.Path)
	tmpPath := filepath.Join(dir, fmt.Sprintf(".%s.rebuild.%d.db", filepath.Base(p.cfg.Path), time.Now().UnixNano()))
	cleanupTmp := func() {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			_ = os.Remove(tmpPath + suffix)
		}
	}

	tmpDB, err := openAndInitProjectionSQLite(ctx, tmpPath, p.cfg.BusyTimeout, p.cfg.Migrations)
	if err != nil {
		cleanupTmp()
		return err
	}
	if replay != nil {
		if err := runProjectionTx(ctx, tmpDB, replay); err != nil {
			_ = tmpDB.Close()
			cleanupTmp()
			return err
		}
	}
	_, _ = tmpDB.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);")
	if err := tmpDB.Close(); err != nil {
		cleanupTmp()
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		cleanupTmp()
		return ErrProjectionClosed
	}

	oldDB := p.db
	if oldDB != nil {
		_ = oldDB.Close()
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(p.cfg.Path + suffix)
	}
	if err := os.Rename(tmpPath, p.cfg.Path); err != nil {
		cleanupTmp()
		if reopened, rerr := openAndInitProjectionSQLite(context.Background(), p.cfg.Path, p.cfg.BusyTimeout, p.cfg.Migrations); rerr == nil {
			p.db = reopened
		} else {
			p.db = nil
		}
		return err
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		_ = os.Remove(tmpPath + suffix)
	}
	newDB, err := openAndInitProjectionSQLite(context.Background(), p.cfg.Path, p.cfg.BusyTimeout, p.cfg.Migrations)
	if err != nil {
		p.db = nil
		return err
	}
	p.db = newDB
	return nil
}

// Close 关闭 projection.db 连接（受写锁保护，零并发竞态）。
func (p *ProjectionDB) Close() error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.db == nil {
		return nil
	}
	err := p.db.Close()
	p.db = nil
	return err
}
