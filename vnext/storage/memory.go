package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// AddMemory 新增项目隔离的活记忆条目，持久化 source_refs、actor_id/owner_id 溯源并同步写入 CJK FTS5 trigram 索引。
func (s *SQLiteStore) AddMemory(ctx context.Context, entry core.MemoryEntry) (core.MemoryEntry, error) {
	entry.ProjectID = strings.TrimSpace(entry.ProjectID)
	if entry.ProjectID == "" {
		return core.MemoryEntry{}, fmt.Errorf("%w: memory.project_id 不能为空", core.ErrInvalidArgument)
	}
	entry.Note = strings.TrimSpace(entry.Note)
	if entry.Note == "" {
		return core.MemoryEntry{}, fmt.Errorf("%w: memory.note 不能为空", core.ErrInvalidArgument)
	}

	actor, hasActor := core.ActorFromContext(ctx)
	actorID := ""
	if hasActor && strings.TrimSpace(actor.ID) != "" {
		actorID = strings.TrimSpace(actor.ID)
	} else if strings.TrimSpace(entry.Author) != "" {
		actorID = strings.TrimSpace(entry.Author)
	}
	if strings.TrimSpace(entry.OwnerID) == "" && hasActor && strings.TrimSpace(actor.OwnerID) != "" {
		entry.OwnerID = strings.TrimSpace(actor.OwnerID)
	}
	if strings.TrimSpace(entry.Author) == "" && hasActor {
		if strings.TrimSpace(actor.Name) != "" {
			entry.Author = strings.TrimSpace(actor.Name)
		} else {
			entry.Author = strings.TrimSpace(actor.ID)
		}
	}

	entry.ID = strings.TrimPrefix(strings.TrimSpace(entry.ID), "mem://")
	if entry.ID == "" {
		id, err := generateMemoryID()
		if err != nil {
			return core.MemoryEntry{}, err
		}
		entry.ID = id
	}
	entry.URI = core.MemoryURI(entry.ID)
	entry.SourceRefs = cloneStrings(entry.SourceRefs)
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now().UTC()
	} else {
		entry.CreatedAt = entry.CreatedAt.UTC()
	}

	sourceRefsJSON, err := marshalStringSlice(entry.SourceRefs)
	if err != nil {
		return core.MemoryEntry{}, fmt.Errorf("序列化 memory.source_refs 失败: %w", err)
	}
	sourceRefsIndex := strings.Join(entry.SourceRefs, " ")

	err = s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var exists int
		err := tx.QueryRow(ctx, "SELECT 1 FROM vnext_memories WHERE id = ?", entry.ID).Scan(&exists)
		if err == nil {
			return fmt.Errorf("%w: memory %s", core.ErrAlreadyExists, entry.ID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO vnext_memories (
	id, uri, project_id, swarm_id, actor_id, owner_id, author, note, source_refs_json, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			entry.ID, entry.URI, entry.ProjectID, entry.SwarmID, actorID,
			entry.OwnerID, entry.Author, entry.Note, sourceRefsJSON, entry.CreatedAt.UnixNano(),
		); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_memories_fts (memory_id, project_id, author, note, source_refs)
VALUES (?, ?, ?, ?, ?)`,
			entry.ID, entry.ProjectID, entry.Author, entry.Note, sourceRefsIndex,
		)
		return err
	})
	if err != nil {
		return core.MemoryEntry{}, err
	}
	return entry, nil
}

// GetMemory 按记忆 ID 或 mem://<id> 精确读取单条项目活记忆。
func (s *SQLiteStore) GetMemory(ctx context.Context, id string) (core.MemoryEntry, error) {
	id = strings.TrimPrefix(strings.TrimSpace(id), "mem://")
	if id == "" {
		return core.MemoryEntry{}, fmt.Errorf("%w: memory.id 不能为空", core.ErrInvalidArgument)
	}

	var entry core.MemoryEntry
	found, err := s.queryOne(ctx, `
SELECT id, uri, project_id, swarm_id, owner_id, author, note, source_refs_json, created_at
FROM vnext_memories
WHERE id = ?`,
		[]any{id},
		func(rows *sql.Rows) error {
			var scanErr error
			entry, scanErr = scanMemoryRow(rows)
			return scanErr
		},
	)
	if err != nil {
		return core.MemoryEntry{}, err
	}
	if !found {
		return core.MemoryEntry{}, fmt.Errorf("%w: memory %s", core.ErrNotFound, id)
	}
	return entry, nil
}

// SearchMemory 在指定 projectID 隔离范围内执行 CJK + 英文混合检索（空查询按时间倒序返回最近记忆）。
func (s *SQLiteStore) SearchMemory(ctx context.Context, projectID, query string, limit int) ([]core.MemoryEntry, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id 不能为空", core.ErrInvalidArgument)
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: search limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}
	if limit == 0 {
		limit = defaultMemorySearchLimit
	}

	tokens := strings.Fields(strings.TrimSpace(query))
	if len(tokens) == 0 {
		return s.queryMemories(ctx, `
SELECT id, uri, project_id, swarm_id, owner_id, author, note, source_refs_json, created_at
FROM vnext_memories
WHERE project_id = ?
ORDER BY created_at DESC, id DESC
LIMIT ?`, projectID, limit)
	}

	// FTS5 trigram 分词器要求单个检索词长度 >= 3 个 Unicode 字符；短词（1~2 字）同步施加精确子串过滤。
	var ftsTerms []string
	var shortTerms []string
	for _, tok := range tokens {
		if utf8.RuneCountInString(tok) >= 3 {
			ftsTerms = append(ftsTerms, `"`+strings.ReplaceAll(tok, `"`, `""`)+`"`)
		} else {
			shortTerms = append(shortTerms, tok)
		}
	}

	var sb strings.Builder
	args := make([]any, 0, len(shortTerms)*3+4)
	if len(ftsTerms) > 0 {
		sb.WriteString(`
SELECT m.id, m.uri, m.project_id, m.swarm_id, m.owner_id, m.author, m.note, m.source_refs_json, m.created_at
FROM vnext_memories_fts
JOIN vnext_memories AS m ON m.id = vnext_memories_fts.memory_id
WHERE vnext_memories_fts MATCH ? AND m.project_id = ?`)
		args = append(args, strings.Join(ftsTerms, " "), projectID)
		appendShortTokenFilters(&sb, &args, "m.", shortTerms)
		sb.WriteString(" ORDER BY bm25(vnext_memories_fts) ASC, m.created_at DESC, m.id DESC LIMIT ?")
		args = append(args, limit)
	} else {
		sb.WriteString(`
SELECT id, uri, project_id, swarm_id, owner_id, author, note, source_refs_json, created_at
FROM vnext_memories
WHERE project_id = ?`)
		args = append(args, projectID)
		appendShortTokenFilters(&sb, &args, "", shortTerms)
		sb.WriteString(" ORDER BY created_at DESC, id DESC LIMIT ?")
		args = append(args, limit)
	}

	return s.queryMemories(ctx, sb.String(), args...)
}

func appendShortTokenFilters(sb *strings.Builder, args *[]any, prefix string, terms []string) {
	for _, tok := range terms {
		pattern := "%" + escapeLikePattern(strings.ToLower(tok)) + "%"
		fmt.Fprintf(sb, " AND (lower(%snote) LIKE ? ESCAPE '\\' OR lower(%sauthor) LIKE ? ESCAPE '\\' OR lower(%ssource_refs_json) LIKE ? ESCAPE '\\')",
			prefix, prefix, prefix)
		*args = append(*args, pattern, pattern, pattern)
	}
}

func escapeLikePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(s)
}

func (s *SQLiteStore) queryMemories(ctx context.Context, query string, args ...any) ([]core.MemoryEntry, error) {
	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.MemoryEntry
	for rows.Next() {
		entry, err := scanMemoryRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func scanMemoryRow(rows *sql.Rows) (core.MemoryEntry, error) {
	var (
		entry          core.MemoryEntry
		sourceRefsJSON string
		createdNS      int64
	)
	if err := rows.Scan(
		&entry.ID, &entry.URI, &entry.ProjectID, &entry.SwarmID,
		&entry.OwnerID, &entry.Author, &entry.Note, &sourceRefsJSON, &createdNS,
	); err != nil {
		return core.MemoryEntry{}, err
	}
	refs, err := unmarshalStringSlice(sourceRefsJSON)
	if err != nil {
		return core.MemoryEntry{}, fmt.Errorf("解析 memory.source_refs 失败 (id=%s): %w", entry.ID, err)
	}
	entry.SourceRefs = refs
	entry.CreatedAt = nanoToUTC(createdNS)
	return entry, nil
}

func generateMemoryID() (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("生成记忆随机标识失败: %w", err)
	}
	return fmt.Sprintf("mem-%d-%s", time.Now().UTC().UnixNano(), hex.EncodeToString(buf[:])), nil
}
