// Package storage 是 vNext 唯一允许桥接 internal/platform/localstore 的存储窄桥，
// 提供基于 SQLite WAL + CJK FTS5 trigram 与内容寻址对象柜的 core.Store 实现。
package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	dbFilename               = "vnext.db"
	artifactsDirName         = "artifacts"
	defaultMemorySearchLimit = 20
	defaultForumSearchLimit  = 20
)

// ErrArtifactCorrupted 表示对象柜落盘文件与预期 SHA-256 或大小不一致。
var ErrArtifactCorrupted = errors.New("artifact 内容完整性校验失败")

// SQLiteStore 零修改复用 localstore.ProjectionDB，完整实现 vnext/core.Store 契约。
type SQLiteStore struct {
	dataDir      string
	artifactsDir string
	proj         *localstore.ProjectionDB
	artifactMu   sync.Mutex
	closed       atomic.Bool
}

var _ core.Store = (*SQLiteStore)(nil)

// OpenSQLiteStore 在 dataDir 下初始化并打开 SQLiteStore（自动建表、WAL 与 CJK FTS5 虚拟表）。
func OpenSQLiteStore(ctx context.Context, dataDir string) (*SQLiteStore, error) {
	trimmed := strings.TrimSpace(dataDir)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: dataDir 不能为空", core.ErrInvalidArgument)
	}
	root := filepath.Clean(trimmed)
	artifactsDir := filepath.Join(root, artifactsDirName)
	if err := os.MkdirAll(artifactsDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建对象柜目录失败: %w", err)
	}

	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(root, dbFilename),
		Migrations: storageMigrations(),
	})
	if err != nil {
		return nil, fmt.Errorf("打开 SQLite 存储底座失败: %w", err)
	}

	return &SQLiteStore{
		dataDir:      root,
		artifactsDir: artifactsDir,
		proj:         proj,
	}, nil
}

// DataDir 返回当前存储实例绑定的根目录路径。
func (s *SQLiteStore) DataDir() string {
	return s.dataDir
}

// Close 干净关闭底层 SQLite 连接（幂等）。
func (s *SQLiteStore) Close() error {
	if s == nil || s.proj == nil {
		return nil
	}
	s.closed.Store(true)
	return s.proj.Close()
}

func storageMigrations() []localstore.Migration {
	return []localstore.Migration{
		{
			Scope:   "vnext",
			Version: 1,
			SQL: `
CREATE TABLE IF NOT EXISTS vnext_messages (
	swarm_id TEXT NOT NULL,
	seq INTEGER NOT NULL,
	channel TEXT NOT NULL DEFAULT '',
	sender_name TEXT NOT NULL,
	actor_id TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	mentions_json TEXT NOT NULL DEFAULT '[]',
	text TEXT NOT NULL,
	summary TEXT NOT NULL DEFAULT '',
	spilled_uri TEXT NOT NULL DEFAULT '',
	links_json TEXT NOT NULL DEFAULT '[]',
	refs_json TEXT NOT NULL DEFAULT '[]',
	done INTEGER NOT NULL DEFAULT 0,
	memory_note TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_vnext_messages_swarm_channel_seq
	ON vnext_messages (swarm_id, channel, seq);

CREATE TABLE IF NOT EXISTS vnext_artifacts (
	sha256 TEXT PRIMARY KEY,
	uri TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	content_type TEXT NOT NULL DEFAULT '',
	filename TEXT NOT NULL DEFAULT '',
	size INTEGER NOT NULL,
	preview TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS vnext_memories (
	id TEXT PRIMARY KEY,
	uri TEXT NOT NULL,
	project_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	actor_id TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	author TEXT NOT NULL DEFAULT '',
	note TEXT NOT NULL,
	source_refs_json TEXT NOT NULL DEFAULT '[]',
	created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_memories_project_created
	ON vnext_memories (project_id, created_at DESC, id DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS vnext_memories_fts USING fts5(
	memory_id UNINDEXED,
	project_id UNINDEXED,
	author,
	note,
	source_refs,
	tokenize = 'trigram'
);

CREATE TABLE IF NOT EXISTS vnext_swarms (
	id TEXT PRIMARY KEY,
	title TEXT NOT NULL DEFAULT '',
	work_dir TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_swarms_updated
	ON vnext_swarms (updated_at DESC, id ASC);

CREATE TABLE IF NOT EXISTS vnext_agents (
	swarm_id TEXT NOT NULL,
	name TEXT NOT NULL,
	id TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL DEFAULT '',
	state TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	data_json TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, name)
);

CREATE INDEX IF NOT EXISTS idx_vnext_agents_swarm_created
	ON vnext_agents (swarm_id, created_at ASC, name ASC);

CREATE TABLE IF NOT EXISTS vnext_debates (
	id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	owner_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT '',
	data_json TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_debates_swarm_created
	ON vnext_debates (swarm_id, created_at DESC, id ASC);
`,
		},
		{
			Scope:   "vnext",
			Version: 2,
			SQL: `
CREATE TABLE IF NOT EXISTS vnext_arbiter_records (
	id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	slice_id TEXT NOT NULL DEFAULT '',
	target_agent TEXT NOT NULL,
	arbiter_name TEXT NOT NULL DEFAULT '',
	arbiter_harness TEXT NOT NULL DEFAULT '',
	trigger_layer TEXT NOT NULL DEFAULT '',
	trigger_kind TEXT NOT NULL DEFAULT '',
	trigger_reason TEXT NOT NULL DEFAULT '',
	decision TEXT NOT NULL DEFAULT '',
	reason TEXT NOT NULL DEFAULT '',
	replace_base TEXT NOT NULL DEFAULT '',
	snapshot_commit TEXT NOT NULL DEFAULT '',
	snapshot_artifact TEXT NOT NULL DEFAULT '',
	replacement_agent TEXT NOT NULL DEFAULT '',
	replacement_branch TEXT NOT NULL DEFAULT '',
	escalated_to TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	error TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_arbiter_records_swarm_created
	ON vnext_arbiter_records (swarm_id, created_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS vnext_escalations (
	id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	slice_id TEXT NOT NULL DEFAULT '',
	target_agent TEXT NOT NULL,
	escalated_to TEXT NOT NULL DEFAULT '',
	question TEXT NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	artifact_refs_json TEXT NOT NULL DEFAULT '[]',
	resolved INTEGER NOT NULL DEFAULT 0,
	resolved_at INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_escalations_swarm_resolved_created
	ON vnext_escalations (swarm_id, resolved, created_at ASC, id ASC);
`,
		},
		{
			Scope:   "vnext",
			Version: 3,
			SQL: `
CREATE TABLE IF NOT EXISTS vnext_rooms (
	id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	owner_id TEXT NOT NULL DEFAULT '',
	topic TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT 'open',
	status TEXT NOT NULL DEFAULT 'open',
	created_by TEXT NOT NULL DEFAULT '',
	author_type TEXT NOT NULL DEFAULT '',
	debate_id TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	result_uri TEXT NOT NULL DEFAULT '',
	message_count INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	closed_at INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_vnext_rooms_swarm_updated
	ON vnext_rooms (swarm_id, updated_at DESC, id ASC);

CREATE INDEX IF NOT EXISTS idx_vnext_rooms_updated
	ON vnext_rooms (updated_at DESC, id ASC);

CREATE TABLE IF NOT EXISTS vnext_room_messages (
	id TEXT PRIMARY KEY,
	room_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL,
	seq INTEGER NOT NULL,
	author TEXT NOT NULL,
	author_type TEXT NOT NULL DEFAULT '',
	harness TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	round INTEGER NOT NULL DEFAULT 0,
	body TEXT NOT NULL,
	artifact_uri TEXT NOT NULL DEFAULT '',
	refs_json TEXT NOT NULL DEFAULT '[]',
	mentions_json TEXT NOT NULL DEFAULT '[]',
	reply_to_seq INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	UNIQUE (room_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_vnext_room_messages_room_seq
	ON vnext_room_messages (room_id, seq ASC);

CREATE TABLE IF NOT EXISTS vnext_forum_threads (
	id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	owner_id TEXT NOT NULL DEFAULT '',
	category TEXT NOT NULL DEFAULT 'discussion',
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	artifact_uri TEXT NOT NULL DEFAULT '',
	author TEXT NOT NULL,
	author_type TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'open',
	tags_json TEXT NOT NULL DEFAULT '[]',
	refs_json TEXT NOT NULL DEFAULT '[]',
	reply_count INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vnext_forum_threads_project_updated
	ON vnext_forum_threads (project_id, updated_at DESC, id ASC);

CREATE INDEX IF NOT EXISTS idx_vnext_forum_threads_updated
	ON vnext_forum_threads (updated_at DESC, id ASC);

CREATE TABLE IF NOT EXISTS vnext_forum_replies (
	id TEXT PRIMARY KEY,
	thread_id TEXT NOT NULL,
	seq INTEGER NOT NULL,
	author TEXT NOT NULL,
	author_type TEXT NOT NULL DEFAULT '',
	body TEXT NOT NULL,
	artifact_uri TEXT NOT NULL DEFAULT '',
	refs_json TEXT NOT NULL DEFAULT '[]',
	mentions_json TEXT NOT NULL DEFAULT '[]',
	created_at INTEGER NOT NULL,
	UNIQUE (thread_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_vnext_forum_replies_thread_seq
	ON vnext_forum_replies (thread_id, seq ASC);

CREATE VIRTUAL TABLE IF NOT EXISTS vnext_forum_fts USING fts5(
	thread_id UNINDEXED,
	project_id UNINDEXED,
	title,
	body,
	tags,
	replies,
	author,
	tokenize = 'trigram'
);
`,
		},
		{
			Scope:   "vnext",
			Version: 4,
			SQL: `
CREATE TABLE IF NOT EXISTS vnext_usage_ledger (
	swarm_id TEXT NOT NULL,
	agent_name TEXT NOT NULL,
	agent_id TEXT NOT NULL DEFAULT '',
	turn_id TEXT NOT NULL,
	harness TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	usage_reported INTEGER NOT NULL DEFAULT 0,
	billable_input_tokens INTEGER NOT NULL DEFAULT 0,
	billable_output_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	cache_write_tokens INTEGER NOT NULL DEFAULT 0,
	cost_known INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_source TEXT NOT NULL DEFAULT '',
	duration_ms INTEGER NOT NULL DEFAULT 0,
	failed INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, agent_name, turn_id)
);

CREATE INDEX IF NOT EXISTS idx_vnext_usage_ledger_swarm_agent
	ON vnext_usage_ledger (swarm_id, agent_name, created_at ASC);
`,
		},
	}
}

func (s *SQLiteStore) queryOne(ctx context.Context, query string, args []any, scan func(*sql.Rows) error) (bool, error) {
	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return false, err
		}
		return false, nil
	}
	if err := scan(rows); err != nil {
		return false, err
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return true, nil
}

func marshalStringSlice(items []string) (string, error) {
	if len(items) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalStringSlice(raw string) ([]string, error) {
	if raw == "" || raw == "[]" || raw == "null" {
		return nil, nil
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func cloneStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	return append([]string(nil), items...)
}

func nanoToUTC(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}
