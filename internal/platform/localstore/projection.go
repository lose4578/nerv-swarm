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
	"time"
)

// ProjectionConfig 配置独立纯净可重建的派生读模型库 projection.db。
type ProjectionConfig struct {
	Path        string
	BusyTimeout time.Duration
	Migrations  []Migration
}

// StreamCheckpoint 记录单条权威流的投影消费水位（按 StreamKey 分作用域隔离，绝不用全局单标量）。
type StreamCheckpoint struct {
	StreamKey       string
	LastSeq         uint64
	LastEventDigest []byte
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
type ProjectionDB struct {
	cfg     ProjectionConfig
	db      *sql.DB
	writeMu sync.Mutex
}

// OpenProjection 打开或创建 projection.db（WAL + synchronous=NORMAL + FTS5 trigram）。
func OpenProjection(ctx context.Context, cfg ProjectionConfig) (*ProjectionDB, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("empty projection.db path")
	}
	if cfg.BusyTimeout <= 0 {
		cfg.BusyTimeout = defaultBusyTimeout
	}
	p := &ProjectionDB{cfg: cfg}
	if err := p.openLocked(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *ProjectionDB) openLocked(ctx context.Context) error {
	if err := os.MkdirAll(filepath.Dir(p.cfg.Path), 0o700); err != nil {
		return err
	}
	db, err := openSQLite(p.cfg.Path, p.cfg.BusyTimeout, false)
	if err != nil {
		return err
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
		return err
	}
	if err := applyProjectionMigrations(ctx, db, p.cfg.Migrations); err != nil {
		_ = db.Close()
		return err
	}
	p.db = db
	return nil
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
		if m.Scope == "" || strings.HasPrefix(m.Scope, "_") || m.Version <= 0 {
			return fmt.Errorf("%w: invalid projection migration scope=%q version=%d", ErrScopeViolation, m.Scope, m.Version)
		}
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
		if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("apply projection migration %s@%d: %w", m.Scope, m.Version, err)
		}
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO _projection_migrations (scope, version, applied_at) VALUES (?, ?, ?)",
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

// VerifyPragmas 核验 projection.db 当前生效的 WAL / NORMAL / busy_timeout 参数。
func (p *ProjectionDB) VerifyPragmas(ctx context.Context) (PragmaStatus, error) {
	var st PragmaStatus
	if err := p.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&st.JournalMode); err != nil {
		return st, err
	}
	if err := p.db.QueryRowContext(ctx, "PRAGMA synchronous;").Scan(&st.Synchronous); err != nil {
		return st, err
	}
	if err := p.db.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&st.BusyTimeout); err != nil {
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

// SetCheckpoint 按 StreamKey 幂等更新该流的 applied_through 投影水位。
func (t *ProjectionTx) SetCheckpoint(ctx context.Context, streamKey string, seq uint64, eventDigest []byte) error {
	_, err := t.tx.ExecContext(ctx, `
INSERT INTO _projection_checkpoints (stream_key, last_seq, last_event_digest, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT(stream_key) DO UPDATE SET
	last_seq = excluded.last_seq,
	last_event_digest = excluded.last_event_digest,
	updated_at = excluded.updated_at`,
		streamKey, seq, eventDigest, time.Now().UnixNano(),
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

// ApplyBatch 在单事务内提交一批投影更新、FTS5 索引与分作用域水位。
func (p *ProjectionDB) ApplyBatch(ctx context.Context, fn func(tx *ProjectionTx) error) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	ptx := &ProjectionTx{tx: tx}
	if err := fn(ptx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// Query 只读查询投影视图。
func (p *ProjectionDB) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return p.db.QueryContext(ctx, query, args...)
}

// QueryRow 只读查询单行投影视图。
func (p *ProjectionDB) QueryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return p.db.QueryRowContext(ctx, query, args...)
}

// GetCheckpoint 返回指定 StreamKey 当前的投影水位。
func (p *ProjectionDB) GetCheckpoint(ctx context.Context, streamKey string) (StreamCheckpoint, error) {
	var cp StreamCheckpoint
	var ts int64
	err := p.db.QueryRowContext(ctx,
		"SELECT stream_key, last_seq, last_event_digest, updated_at FROM _projection_checkpoints WHERE stream_key = ?",
		streamKey,
	).Scan(&cp.StreamKey, &cp.LastSeq, &cp.LastEventDigest, &ts)
	if errors.Is(err, sql.ErrNoRows) {
		return StreamCheckpoint{}, ErrNotFound
	}
	if err != nil {
		return StreamCheckpoint{}, err
	}
	cp.UpdatedAt = time.Unix(0, ts)
	return cp, nil
}

// ListCheckpoints 返回全部流的 applied_through 向量（支撑写后读屏障与 EventRef 屏障重同步）。
func (p *ProjectionDB) ListCheckpoints(ctx context.Context) ([]StreamCheckpoint, error) {
	rows, err := p.db.QueryContext(ctx,
		"SELECT stream_key, last_seq, last_event_digest, updated_at FROM _projection_checkpoints ORDER BY stream_key ASC",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []StreamCheckpoint
	for rows.Next() {
		var cp StreamCheckpoint
		var ts int64
		if err := rows.Scan(&cp.StreamKey, &cp.LastSeq, &cp.LastEventDigest, &ts); err != nil {
			return nil, err
		}
		cp.UpdatedAt = time.Unix(0, ts)
		out = append(out, cp)
	}
	return out, rows.Err()
}

// CheckReadBarrier 校验指定流投影水位是否已追平 minSeq；落后则返回 ErrProjectionLagging。
func (p *ProjectionDB) CheckReadBarrier(ctx context.Context, streamKey string, minSeq uint64) error {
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
	if limit <= 0 {
		limit = 20
	}
	// 对用户检索词用双引号包裹并转义内部引号，防止 FTS5 语法注入。
	quoted := `"` + strings.ReplaceAll(query, `"`, `""`) + `"`
	rows, err := p.db.QueryContext(ctx, `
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

// Reset 一键彻底删除 projection.db（含 WAL/SHM 文件）并以原始迁移配置纯净重建空库。
func (p *ProjectionDB) Reset(ctx context.Context) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()

	if p.db != nil {
		_ = p.db.Close()
		p.db = nil
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(p.cfg.Path + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return p.openLocked(ctx)
}

// Rebuild 一键删库重建并执行确定性重放器回调（严禁携带任何外部副作用句柄）。
func (p *ProjectionDB) Rebuild(ctx context.Context, replay func(tx *ProjectionTx) error) error {
	if err := p.Reset(ctx); err != nil {
		return err
	}
	return p.ApplyBatch(ctx, replay)
}

// Close 关闭 projection.db 连接。
func (p *ProjectionDB) Close() error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.db == nil {
		return nil
	}
	err := p.db.Close()
	p.db = nil
	return err
}
