package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// SaveRoom 幂等写入或更新异步会议室元数据（未提供 CreatedAt/MessageCount 时保留既有值）。
func (s *SQLiteStore) SaveRoom(ctx context.Context, room core.Room) error {
	room.ID = strings.TrimSpace(room.ID)
	if room.ID == "" {
		return fmt.Errorf("%w: room.id 不能为空", core.ErrInvalidArgument)
	}
	room.SwarmID = strings.TrimSpace(room.SwarmID)
	if room.SwarmID == "" {
		return fmt.Errorf("%w: room.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	room.Topic = strings.TrimSpace(room.Topic)
	if room.Topic == "" {
		return fmt.Errorf("%w: room.topic 不能为空", core.ErrInvalidArgument)
	}
	if room.Mode == "" {
		room.Mode = core.RoomModeOpen
	} else if !room.Mode.Valid() {
		return fmt.Errorf("%w: 非法 room.mode %q", core.ErrInvalidArgument, room.Mode)
	}
	if room.Status == "" {
		room.Status = core.RoomStatusOpen
	} else if !room.Status.Valid() {
		return fmt.Errorf("%w: 非法 room.status %q", core.ErrInvalidArgument, room.Status)
	}
	if room.AuthorType != "" && !room.AuthorType.Valid() {
		return fmt.Errorf("%w: 非法 room.author_type %q", core.ErrInvalidArgument, room.AuthorType)
	}
	if room.MessageCount < 0 {
		return fmt.Errorf("%w: room.message_count 不能为负数 (%d)", core.ErrInvalidArgument, room.MessageCount)
	}

	now := time.Now().UTC()
	if room.UpdatedAt.IsZero() {
		room.UpdatedAt = now
	} else {
		room.UpdatedAt = room.UpdatedAt.UTC()
	}

	var closedNS int64
	if room.Status == core.RoomStatusClosed {
		if room.ClosedAt != nil && !room.ClosedAt.IsZero() {
			closedNS = room.ClosedAt.UTC().UnixNano()
		} else {
			closedNS = room.UpdatedAt.UnixNano()
		}
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var existingCreatedNS int64
		var existingCount int
		err := tx.QueryRow(ctx,
			"SELECT created_at, message_count FROM vnext_rooms WHERE id = ?",
			room.ID,
		).Scan(&existingCreatedNS, &existingCount)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var createdNS int64
		switch {
		case !room.CreatedAt.IsZero():
			createdNS = room.CreatedAt.UTC().UnixNano()
		case err == nil && existingCreatedNS > 0:
			createdNS = existingCreatedNS
		default:
			createdNS = now.UnixNano()
		}

		msgCount := room.MessageCount
		if err == nil && msgCount == 0 && existingCount > 0 {
			msgCount = existingCount
		}

		_, execErr := tx.Exec(ctx, `
INSERT INTO vnext_rooms (
	id, swarm_id, owner_id, topic, mode, status, created_by, author_type,
	debate_id, summary, result_uri, message_count, created_at, updated_at, closed_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	swarm_id = excluded.swarm_id,
	owner_id = excluded.owner_id,
	topic = excluded.topic,
	mode = excluded.mode,
	status = excluded.status,
	created_by = excluded.created_by,
	author_type = excluded.author_type,
	debate_id = excluded.debate_id,
	summary = excluded.summary,
	result_uri = excluded.result_uri,
	message_count = excluded.message_count,
	created_at = excluded.created_at,
	updated_at = excluded.updated_at,
	closed_at = excluded.closed_at`,
			room.ID, room.SwarmID, room.OwnerID, room.Topic, string(room.Mode), string(room.Status),
			room.CreatedBy, string(room.AuthorType), room.DebateID, room.Summary, room.ResultURI,
			msgCount, createdNS, room.UpdatedAt.UnixNano(), closedNS,
		)
		return execErr
	})
}

// GetRoom 按 roomID 读取会议室元数据，不存在时返回 core.ErrNotFound。
func (s *SQLiteStore) GetRoom(ctx context.Context, roomID string) (core.Room, error) {
	roomID = strings.TrimSpace(roomID)
	if roomID == "" {
		return core.Room{}, fmt.Errorf("%w: room_id 不能为空", core.ErrInvalidArgument)
	}

	var room core.Room
	found, err := s.queryOne(ctx, `
SELECT id, swarm_id, owner_id, topic, mode, status, created_by, author_type,
       debate_id, summary, result_uri, message_count, created_at, updated_at, closed_at
FROM vnext_rooms
WHERE id = ?`,
		[]any{roomID},
		func(rows *sql.Rows) error {
			var scanErr error
			room, scanErr = scanRoomRow(rows)
			return scanErr
		},
	)
	if err != nil {
		return core.Room{}, err
	}
	if !found {
		return core.Room{}, fmt.Errorf("%w: room %s", core.ErrNotFound, roomID)
	}
	return room, nil
}

// ListRooms 按最近更新时间倒序返回会议室列表；swarmID 为空时列出全部会议室。
func (s *SQLiteStore) ListRooms(ctx context.Context, swarmID string) ([]core.Room, error) {
	swarmID = strings.TrimSpace(swarmID)

	var (
		query string
		args  []any
	)
	if swarmID == "" {
		query = `
SELECT id, swarm_id, owner_id, topic, mode, status, created_by, author_type,
       debate_id, summary, result_uri, message_count, created_at, updated_at, closed_at
FROM vnext_rooms
ORDER BY updated_at DESC, id ASC`
	} else {
		query = `
SELECT id, swarm_id, owner_id, topic, mode, status, created_by, author_type,
       debate_id, summary, result_uri, message_count, created_at, updated_at, closed_at
FROM vnext_rooms
WHERE swarm_id = ?
ORDER BY updated_at DESC, id ASC`
		args = []any{swarmID}
	}

	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.Room
	for rows.Next() {
		room, err := scanRoomRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, room)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// AppendRoomMessage 在事务内为指定会议室分配严格单调 Seq，写入消息并同步更新 message_count 与 updated_at。
func (s *SQLiteStore) AppendRoomMessage(ctx context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	msg.RoomID = strings.TrimSpace(msg.RoomID)
	if msg.RoomID == "" {
		return core.RoomMessage{}, fmt.Errorf("%w: room_message.room_id 不能为空", core.ErrInvalidArgument)
	}
	msg.Author = strings.TrimSpace(msg.Author)
	if msg.Author == "" {
		return core.RoomMessage{}, fmt.Errorf("%w: room_message.author 不能为空", core.ErrInvalidArgument)
	}
	if msg.AuthorType != "" && !msg.AuthorType.Valid() {
		return core.RoomMessage{}, fmt.Errorf("%w: 非法 room_message.author_type %q", core.ErrInvalidArgument, msg.AuthorType)
	}
	if msg.Round < 0 {
		return core.RoomMessage{}, fmt.Errorf("%w: room_message.round 不能为负数 (%d)", core.ErrInvalidArgument, msg.Round)
	}
	if msg.ReplyToSeq > math.MaxInt64 {
		return core.RoomMessage{}, fmt.Errorf("%w: room_message.reply_to_seq 超出有效范围 (%d)", core.ErrInvalidArgument, msg.ReplyToSeq)
	}
	if strings.TrimSpace(msg.Body) == "" && strings.TrimSpace(msg.ArtifactURI) == "" {
		return core.RoomMessage{}, fmt.Errorf("%w: room_message.body 与 artifact_uri 不能同时为空", core.ErrInvalidArgument)
	}

	msg.ID = strings.TrimSpace(msg.ID)
	if msg.ID == "" {
		id, err := generateCollabID("rmsg")
		if err != nil {
			return core.RoomMessage{}, err
		}
		msg.ID = id
	}
	msg.SwarmID = strings.TrimSpace(msg.SwarmID)
	msg.Refs = cloneStrings(msg.Refs)
	msg.Mentions = cloneStrings(msg.Mentions)
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	} else {
		msg.CreatedAt = msg.CreatedAt.UTC()
	}

	refsJSON, err := marshalStringSlice(msg.Refs)
	if err != nil {
		return core.RoomMessage{}, fmt.Errorf("序列化 room_message.refs 失败: %w", err)
	}
	mentionsJSON, err := marshalStringSlice(msg.Mentions)
	if err != nil {
		return core.RoomMessage{}, fmt.Errorf("序列化 room_message.mentions 失败: %w", err)
	}

	err = s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var roomSwarmID string
		var roomUpdatedNS int64
		if err := tx.QueryRow(ctx,
			"SELECT swarm_id, updated_at FROM vnext_rooms WHERE id = ?",
			msg.RoomID,
		).Scan(&roomSwarmID, &roomUpdatedNS); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: room %s", core.ErrNotFound, msg.RoomID)
			}
			return err
		}
		if msg.SwarmID == "" {
			msg.SwarmID = roomSwarmID
		} else if msg.SwarmID != roomSwarmID {
			return fmt.Errorf("%w: room_message.swarm_id %q 与 room 所属 %q 不一致", core.ErrInvalidArgument, msg.SwarmID, roomSwarmID)
		}

		var exists int
		if err := tx.QueryRow(ctx, "SELECT 1 FROM vnext_room_messages WHERE id = ?", msg.ID).Scan(&exists); err == nil {
			return fmt.Errorf("%w: room_message %s", core.ErrAlreadyExists, msg.ID)
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var curSeq int64
		if err := tx.QueryRow(ctx,
			"SELECT COALESCE(MAX(seq), 0) FROM vnext_room_messages WHERE room_id = ?",
			msg.RoomID,
		).Scan(&curSeq); err != nil {
			return err
		}
		nextSeq := curSeq + 1
		msg.Seq = uint64(nextSeq)

		createdNS := msg.CreatedAt.UnixNano()
		if _, err := tx.Exec(ctx, `
INSERT INTO vnext_room_messages (
	id, room_id, swarm_id, seq, author, author_type, harness, model, round,
	body, artifact_uri, refs_json, mentions_json, reply_to_seq, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			msg.ID, msg.RoomID, msg.SwarmID, nextSeq, msg.Author, string(msg.AuthorType),
			msg.Harness, msg.Model, msg.Round, msg.Body, msg.ArtifactURI,
			refsJSON, mentionsJSON, int64(msg.ReplyToSeq), createdNS,
		); err != nil {
			return err
		}

		newUpdatedNS := roomUpdatedNS
		if createdNS > newUpdatedNS {
			newUpdatedNS = createdNS
		}
		_, err = tx.Exec(ctx, `
UPDATE vnext_rooms
SET message_count = (SELECT COUNT(*) FROM vnext_room_messages WHERE room_id = ?),
    updated_at = ?
WHERE id = ?`,
			msg.RoomID, newUpdatedNS, msg.RoomID,
		)
		return err
	})
	if err != nil {
		return core.RoomMessage{}, err
	}
	return msg, nil
}

// ListRoomMessages 按单调 Seq 升序增量读取会议室消息，始终以一致快照边界返回权威 head 游标。
func (s *SQLiteStore) ListRoomMessages(ctx context.Context, roomID string, sinceSeq uint64, limit int) ([]core.RoomMessage, uint64, error) {
	roomID = strings.TrimSpace(roomID)
	if roomID == "" {
		return nil, 0, fmt.Errorf("%w: room_id 不能为空", core.ErrInvalidArgument)
	}
	if limit < 0 {
		return nil, 0, fmt.Errorf("%w: limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}

	var headSigned int64
	_, err := s.queryOne(ctx,
		"SELECT COALESCE(MAX(seq), 0) FROM vnext_room_messages WHERE room_id = ?",
		[]any{roomID},
		func(rows *sql.Rows) error {
			return rows.Scan(&headSigned)
		},
	)
	if err != nil {
		return nil, 0, err
	}
	head := uint64(headSigned)
	if head == 0 || sinceSeq >= head || sinceSeq > math.MaxInt64 {
		return nil, head, nil
	}

	var sb strings.Builder
	args := make([]any, 0, 4)
	sb.WriteString(`
SELECT id, room_id, swarm_id, seq, author, author_type, harness, model, round,
       body, artifact_uri, refs_json, mentions_json, reply_to_seq, created_at
FROM vnext_room_messages
WHERE room_id = ? AND seq <= ? AND seq > ?
ORDER BY seq ASC`)
	args = append(args, roomID, headSigned, int64(sinceSeq))
	if limit > 0 {
		sb.WriteString(" LIMIT ?")
		args = append(args, limit)
	}

	rows, err := s.proj.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var out []core.RoomMessage
	for rows.Next() {
		m, err := scanRoomMessageRow(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, head, nil
}

// SaveForumThread 幂等写入或更新论坛主题帖，并在同一事务内刷新 CJK FTS5 全文索引（保留已有回复索引）。
func (s *SQLiteStore) SaveForumThread(ctx context.Context, thread core.ForumThread) error {
	thread.ID = strings.TrimSpace(thread.ID)
	if thread.ID == "" {
		return fmt.Errorf("%w: forum_thread.id 不能为空", core.ErrInvalidArgument)
	}
	thread.ProjectID = strings.TrimSpace(thread.ProjectID)
	if thread.ProjectID == "" {
		thread.ProjectID = core.GlobalForumProjectID
	}
	thread.Title = strings.TrimSpace(thread.Title)
	if thread.Title == "" {
		return fmt.Errorf("%w: forum_thread.title 不能为空", core.ErrInvalidArgument)
	}
	thread.Author = strings.TrimSpace(thread.Author)
	if thread.Author == "" {
		return fmt.Errorf("%w: forum_thread.author 不能为空", core.ErrInvalidArgument)
	}
	category, err := core.NormalizeForumCategory(thread.Category)
	if err != nil {
		return err
	}
	thread.Category = category
	if thread.Status == "" {
		thread.Status = core.ForumStatusOpen
	} else if !thread.Status.Valid() {
		return fmt.Errorf("%w: 非法 forum_thread.status %q", core.ErrInvalidArgument, thread.Status)
	}
	if thread.AuthorType != "" && !thread.AuthorType.Valid() {
		return fmt.Errorf("%w: 非法 forum_thread.author_type %q", core.ErrInvalidArgument, thread.AuthorType)
	}
	if thread.ReplyCount < 0 {
		return fmt.Errorf("%w: forum_thread.reply_count 不能为负数 (%d)", core.ErrInvalidArgument, thread.ReplyCount)
	}

	tags := cloneStrings(thread.Tags)
	refs := cloneStrings(thread.Refs)
	tagsJSON, err := marshalStringSlice(tags)
	if err != nil {
		return fmt.Errorf("序列化 forum_thread.tags 失败: %w", err)
	}
	refsJSON, err := marshalStringSlice(refs)
	if err != nil {
		return fmt.Errorf("序列化 forum_thread.refs 失败: %w", err)
	}
	tagsIndex := strings.Join(tags, " ")

	now := time.Now().UTC()
	if thread.UpdatedAt.IsZero() {
		thread.UpdatedAt = now
	} else {
		thread.UpdatedAt = thread.UpdatedAt.UTC()
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var existingCreatedNS int64
		var existingReplyCount int
		err := tx.QueryRow(ctx,
			"SELECT created_at, reply_count FROM vnext_forum_threads WHERE id = ?",
			thread.ID,
		).Scan(&existingCreatedNS, &existingReplyCount)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var createdNS int64
		switch {
		case !thread.CreatedAt.IsZero():
			createdNS = thread.CreatedAt.UTC().UnixNano()
		case err == nil && existingCreatedNS > 0:
			createdNS = existingCreatedNS
		default:
			createdNS = now.UnixNano()
		}

		replyCount := thread.ReplyCount
		if err == nil && replyCount == 0 && existingReplyCount > 0 {
			replyCount = existingReplyCount
		}

		if _, err := tx.Exec(ctx, `
INSERT INTO vnext_forum_threads (
	id, project_id, swarm_id, owner_id, category, title, body, artifact_uri,
	author, author_type, status, tags_json, refs_json, reply_count, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	project_id = excluded.project_id,
	swarm_id = excluded.swarm_id,
	owner_id = excluded.owner_id,
	category = excluded.category,
	title = excluded.title,
	body = excluded.body,
	artifact_uri = excluded.artifact_uri,
	author = excluded.author,
	author_type = excluded.author_type,
	status = excluded.status,
	tags_json = excluded.tags_json,
	refs_json = excluded.refs_json,
	reply_count = excluded.reply_count,
	created_at = excluded.created_at,
	updated_at = excluded.updated_at`,
			thread.ID, thread.ProjectID, thread.SwarmID, thread.OwnerID, thread.Category,
			thread.Title, thread.Body, thread.ArtifactURI, thread.Author, string(thread.AuthorType),
			string(thread.Status), tagsJSON, refsJSON, replyCount, createdNS, thread.UpdatedAt.UnixNano(),
		); err != nil {
			return err
		}

		return syncForumThreadFTS(ctx, tx, thread.ID, thread.ProjectID, thread.Title, thread.Body, tagsIndex, thread.Author)
	})
}

// GetForumThread 按 threadID 读取论坛主题帖，不存在时返回 core.ErrNotFound。
func (s *SQLiteStore) GetForumThread(ctx context.Context, threadID string) (core.ForumThread, error) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return core.ForumThread{}, fmt.Errorf("%w: thread_id 不能为空", core.ErrInvalidArgument)
	}

	var thread core.ForumThread
	found, err := s.queryOne(ctx, `
SELECT id, project_id, swarm_id, owner_id, category, title, body, artifact_uri,
       author, author_type, status, tags_json, refs_json, reply_count, created_at, updated_at
FROM vnext_forum_threads
WHERE id = ?`,
		[]any{threadID},
		func(rows *sql.Rows) error {
			var scanErr error
			thread, scanErr = scanForumThreadRow(rows)
			return scanErr
		},
	)
	if err != nil {
		return core.ForumThread{}, err
	}
	if !found {
		return core.ForumThread{}, fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, threadID)
	}
	return thread, nil
}

// ListForumThreads 按 pinned 置顶优先、updated_at DESC 排序列出论坛主题帖：
//   - projectID 为空列出全部项目；为 "global" 仅列全局空间；指定项目则列出该项目 + "global"。
func (s *SQLiteStore) ListForumThreads(ctx context.Context, projectID, category, status string, limit int) ([]core.ForumThread, error) {
	projectID = strings.TrimSpace(projectID)
	category = strings.TrimSpace(category)
	status = strings.TrimSpace(status)
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}
	if category != "" {
		normCat, err := core.NormalizeForumCategory(category)
		if err != nil {
			return nil, err
		}
		category = normCat
	}
	if status != "" && !core.ForumThreadStatus(status).Valid() {
		return nil, fmt.Errorf("%w: 非法 forum_thread.status %q", core.ErrInvalidArgument, status)
	}

	var sb strings.Builder
	args := make([]any, 0, 5)
	sb.WriteString(`
SELECT id, project_id, swarm_id, owner_id, category, title, body, artifact_uri,
       author, author_type, status, tags_json, refs_json, reply_count, created_at, updated_at
FROM vnext_forum_threads`)

	hasWhere := appendForumProjectFilter(&sb, &args, "", projectID, false)
	if category != "" {
		if hasWhere {
			sb.WriteString(" AND category = ?")
		} else {
			sb.WriteString(" WHERE category = ?")
			hasWhere = true
		}
		args = append(args, category)
	}
	if status != "" {
		if hasWhere {
			sb.WriteString(" AND status = ?")
		} else {
			sb.WriteString(" WHERE status = ?")
		}
		args = append(args, status)
	}
	sb.WriteString(" ORDER BY CASE WHEN status = 'pinned' THEN 0 ELSE 1 END ASC, updated_at DESC, id ASC")
	if limit > 0 {
		sb.WriteString(" LIMIT ?")
		args = append(args, limit)
	}

	return s.queryForumThreads(ctx, sb.String(), args...)
}

// SearchForumThreads 使用 CJK FTS5 trigram + 短词子串回退策略，跨标题/正文/标签及回复全文检索论坛主题帖：
//   - projectID 为空搜索全部项目；为 "global" 仅搜全局空间；指定项目则搜该项目 + "global"。
func (s *SQLiteStore) SearchForumThreads(ctx context.Context, projectID, query string, limit int) ([]core.ForumThread, error) {
	projectID = strings.TrimSpace(projectID)
	if limit < 0 {
		return nil, fmt.Errorf("%w: search limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}
	if limit == 0 {
		limit = defaultForumSearchLimit
	}

	tokens := strings.Fields(strings.TrimSpace(query))
	if len(tokens) == 0 {
		return s.ListForumThreads(ctx, projectID, "", "", limit)
	}

	// 复用 memory.go 的 trigram 长短词切分策略：>=3 字符走 FTS5 trigram，1~2 字短词同步执行跨帖与回复子串过滤。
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
	args := make([]any, 0, len(shortTerms)*6+4)
	if len(ftsTerms) > 0 {
		sb.WriteString(`
SELECT t.id, t.project_id, t.swarm_id, t.owner_id, t.category, t.title, t.body, t.artifact_uri,
       t.author, t.author_type, t.status, t.tags_json, t.refs_json, t.reply_count, t.created_at, t.updated_at
FROM vnext_forum_fts
JOIN vnext_forum_threads AS t ON t.id = vnext_forum_fts.thread_id
WHERE vnext_forum_fts MATCH ?`)
		args = append(args, strings.Join(ftsTerms, " "))
		appendForumProjectFilter(&sb, &args, "t.", projectID, true)
		appendForumShortTokenFilters(&sb, &args, "t.", shortTerms, true)
		sb.WriteString(" ORDER BY bm25(vnext_forum_fts) ASC, CASE WHEN t.status = 'pinned' THEN 0 ELSE 1 END ASC, t.updated_at DESC, t.id ASC LIMIT ?")
		args = append(args, limit)
	} else {
		sb.WriteString(`
SELECT t.id, t.project_id, t.swarm_id, t.owner_id, t.category, t.title, t.body, t.artifact_uri,
       t.author, t.author_type, t.status, t.tags_json, t.refs_json, t.reply_count, t.created_at, t.updated_at
FROM vnext_forum_threads AS t`)
		hasWhere := appendForumProjectFilter(&sb, &args, "t.", projectID, false)
		appendForumShortTokenFilters(&sb, &args, "t.", shortTerms, hasWhere)
		sb.WriteString(" ORDER BY CASE WHEN t.status = 'pinned' THEN 0 ELSE 1 END ASC, t.updated_at DESC, t.id ASC LIMIT ?")
		args = append(args, limit)
	}

	return s.queryForumThreads(ctx, sb.String(), args...)
}

// AppendForumReply 在事务内分配严格单调 Seq、写入回复、更新主题帖 reply_count 与 updated_at 并同步刷新 FTS5 索引。
func (s *SQLiteStore) AppendForumReply(ctx context.Context, reply core.ForumReply) (core.ForumReply, error) {
	reply.ThreadID = strings.TrimSpace(reply.ThreadID)
	if reply.ThreadID == "" {
		return core.ForumReply{}, fmt.Errorf("%w: forum_reply.thread_id 不能为空", core.ErrInvalidArgument)
	}
	reply.Author = strings.TrimSpace(reply.Author)
	if reply.Author == "" {
		return core.ForumReply{}, fmt.Errorf("%w: forum_reply.author 不能为空", core.ErrInvalidArgument)
	}
	if reply.AuthorType != "" && !reply.AuthorType.Valid() {
		return core.ForumReply{}, fmt.Errorf("%w: 非法 forum_reply.author_type %q", core.ErrInvalidArgument, reply.AuthorType)
	}
	if strings.TrimSpace(reply.Body) == "" && strings.TrimSpace(reply.ArtifactURI) == "" {
		return core.ForumReply{}, fmt.Errorf("%w: forum_reply.body 与 artifact_uri 不能同时为空", core.ErrInvalidArgument)
	}

	reply.ID = strings.TrimSpace(reply.ID)
	if reply.ID == "" {
		id, err := generateCollabID("freply")
		if err != nil {
			return core.ForumReply{}, err
		}
		reply.ID = id
	}
	reply.Refs = cloneStrings(reply.Refs)
	reply.Mentions = cloneStrings(reply.Mentions)
	if reply.CreatedAt.IsZero() {
		reply.CreatedAt = time.Now().UTC()
	} else {
		reply.CreatedAt = reply.CreatedAt.UTC()
	}

	refsJSON, err := marshalStringSlice(reply.Refs)
	if err != nil {
		return core.ForumReply{}, fmt.Errorf("序列化 forum_reply.refs 失败: %w", err)
	}
	mentionsJSON, err := marshalStringSlice(reply.Mentions)
	if err != nil {
		return core.ForumReply{}, fmt.Errorf("序列化 forum_reply.mentions 失败: %w", err)
	}

	err = s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var (
			projectID       string
			title           string
			body            string
			tagsJSON        string
			threadAuthor    string
			threadUpdatedNS int64
		)
		if err := tx.QueryRow(ctx, `
SELECT project_id, title, body, tags_json, author, updated_at
FROM vnext_forum_threads
WHERE id = ?`,
			reply.ThreadID,
		).Scan(&projectID, &title, &body, &tagsJSON, &threadAuthor, &threadUpdatedNS); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: forum_thread %s", core.ErrNotFound, reply.ThreadID)
			}
			return err
		}

		var exists int
		if err := tx.QueryRow(ctx, "SELECT 1 FROM vnext_forum_replies WHERE id = ?", reply.ID).Scan(&exists); err == nil {
			return fmt.Errorf("%w: forum_reply %s", core.ErrAlreadyExists, reply.ID)
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var curSeq int64
		if err := tx.QueryRow(ctx,
			"SELECT COALESCE(MAX(seq), 0) FROM vnext_forum_replies WHERE thread_id = ?",
			reply.ThreadID,
		).Scan(&curSeq); err != nil {
			return err
		}
		nextSeq := curSeq + 1
		reply.Seq = uint64(nextSeq)

		createdNS := reply.CreatedAt.UnixNano()
		if _, err := tx.Exec(ctx, `
INSERT INTO vnext_forum_replies (
	id, thread_id, seq, author, author_type, body, artifact_uri, refs_json, mentions_json, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			reply.ID, reply.ThreadID, nextSeq, reply.Author, string(reply.AuthorType),
			reply.Body, reply.ArtifactURI, refsJSON, mentionsJSON, createdNS,
		); err != nil {
			return err
		}

		newUpdatedNS := threadUpdatedNS
		if createdNS > newUpdatedNS {
			newUpdatedNS = createdNS
		}
		if _, err := tx.Exec(ctx, `
UPDATE vnext_forum_threads
SET reply_count = (SELECT COUNT(*) FROM vnext_forum_replies WHERE thread_id = ?),
    updated_at = ?
WHERE id = ?`,
			reply.ThreadID, newUpdatedNS, reply.ThreadID,
		); err != nil {
			return err
		}

		tags, err := unmarshalStringSlice(tagsJSON)
		if err != nil {
			return fmt.Errorf("解析 forum_thread.tags 失败 (id=%s): %w", reply.ThreadID, err)
		}
		return syncForumThreadFTS(ctx, tx, reply.ThreadID, projectID, title, body, strings.Join(tags, " "), threadAuthor)
	})
	if err != nil {
		return core.ForumReply{}, err
	}
	return reply, nil
}

// ListForumReplies 按单调 Seq 升序增量读取论坛回复，始终以一致快照边界返回权威 head 游标。
func (s *SQLiteStore) ListForumReplies(ctx context.Context, threadID string, sinceSeq uint64, limit int) ([]core.ForumReply, uint64, error) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" {
		return nil, 0, fmt.Errorf("%w: thread_id 不能为空", core.ErrInvalidArgument)
	}
	if limit < 0 {
		return nil, 0, fmt.Errorf("%w: limit 不能为负数 (%d)", core.ErrInvalidArgument, limit)
	}

	var headSigned int64
	_, err := s.queryOne(ctx,
		"SELECT COALESCE(MAX(seq), 0) FROM vnext_forum_replies WHERE thread_id = ?",
		[]any{threadID},
		func(rows *sql.Rows) error {
			return rows.Scan(&headSigned)
		},
	)
	if err != nil {
		return nil, 0, err
	}
	head := uint64(headSigned)
	if head == 0 || sinceSeq >= head || sinceSeq > math.MaxInt64 {
		return nil, head, nil
	}

	var sb strings.Builder
	args := make([]any, 0, 4)
	sb.WriteString(`
SELECT id, thread_id, seq, author, author_type, body, artifact_uri, refs_json, mentions_json, created_at
FROM vnext_forum_replies
WHERE thread_id = ? AND seq <= ? AND seq > ?
ORDER BY seq ASC`)
	args = append(args, threadID, headSigned, int64(sinceSeq))
	if limit > 0 {
		sb.WriteString(" LIMIT ?")
		args = append(args, limit)
	}

	rows, err := s.proj.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var out []core.ForumReply
	for rows.Next() {
		r, err := scanForumReplyRow(rows)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, head, nil
}

func syncForumThreadFTS(ctx context.Context, tx *localstore.ProjectionTx, threadID, projectID, title, body, tagsText, author string) error {
	rows, err := tx.Query(ctx,
		"SELECT author, body FROM vnext_forum_replies WHERE thread_id = ? ORDER BY seq ASC",
		threadID,
	)
	if err != nil {
		return err
	}
	var replyParts []string
	for rows.Next() {
		var rAuthor, rBody string
		if err := rows.Scan(&rAuthor, &rBody); err != nil {
			_ = rows.Close()
			return err
		}
		if rAuthor != "" {
			replyParts = append(replyParts, rAuthor)
		}
		if rBody != "" {
			replyParts = append(replyParts, rBody)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, "DELETE FROM vnext_forum_fts WHERE thread_id = ?", threadID); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO vnext_forum_fts (thread_id, project_id, title, body, tags, replies, author)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
		threadID, projectID, title, body, tagsText, strings.Join(replyParts, "\n"), author,
	)
	return err
}

func appendForumProjectFilter(sb *strings.Builder, args *[]any, prefix, projectID string, hasWhere bool) bool {
	if projectID == "" {
		return hasWhere
	}
	if hasWhere {
		sb.WriteString(" AND ")
	} else {
		sb.WriteString(" WHERE ")
	}
	if projectID == core.GlobalForumProjectID {
		fmt.Fprintf(sb, "%sproject_id = ?", prefix)
		*args = append(*args, core.GlobalForumProjectID)
	} else {
		fmt.Fprintf(sb, "%sproject_id IN (?, ?)", prefix)
		*args = append(*args, projectID, core.GlobalForumProjectID)
	}
	return true
}

func appendForumShortTokenFilters(sb *strings.Builder, args *[]any, prefix string, terms []string, hasWhere bool) bool {
	for _, tok := range terms {
		if hasWhere {
			sb.WriteString(" AND ")
		} else {
			sb.WriteString(" WHERE ")
			hasWhere = true
		}
		pattern := "%" + escapeLikePattern(strings.ToLower(tok)) + "%"
		fmt.Fprintf(sb, `(lower(%stitle) LIKE ? ESCAPE '\' OR lower(%sbody) LIKE ? ESCAPE '\' OR lower(%stags_json) LIKE ? ESCAPE '\' OR lower(%sauthor) LIKE ? ESCAPE '\' OR EXISTS (SELECT 1 FROM vnext_forum_replies AS r WHERE r.thread_id = %sid AND (lower(r.body) LIKE ? ESCAPE '\' OR lower(r.author) LIKE ? ESCAPE '\')))`,
			prefix, prefix, prefix, prefix, prefix)
		*args = append(*args, pattern, pattern, pattern, pattern, pattern, pattern)
	}
	return hasWhere
}

func (s *SQLiteStore) queryForumThreads(ctx context.Context, query string, args ...any) ([]core.ForumThread, error) {
	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.ForumThread
	for rows.Next() {
		thread, err := scanForumThreadRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, thread)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func scanRoomRow(rows *sql.Rows) (core.Room, error) {
	var (
		room       core.Room
		mode       string
		status     string
		authorType string
		createdNS  int64
		updatedNS  int64
		closedNS   int64
	)
	if err := rows.Scan(
		&room.ID, &room.SwarmID, &room.OwnerID, &room.Topic, &mode, &status,
		&room.CreatedBy, &authorType, &room.DebateID, &room.Summary, &room.ResultURI,
		&room.MessageCount, &createdNS, &updatedNS, &closedNS,
	); err != nil {
		return core.Room{}, err
	}
	room.Mode = core.RoomMode(mode)
	room.Status = core.RoomStatus(status)
	room.AuthorType = core.AuthorType(authorType)
	room.CreatedAt = nanoToUTC(createdNS)
	room.UpdatedAt = nanoToUTC(updatedNS)
	if closedNS > 0 {
		t := nanoToUTC(closedNS)
		room.ClosedAt = &t
	}
	return room, nil
}

func scanRoomMessageRow(rows *sql.Rows) (core.RoomMessage, error) {
	var (
		m            core.RoomMessage
		seq          int64
		authorType   string
		refsJSON     string
		mentionsJSON string
		replyToSeq   int64
		createdNS    int64
	)
	if err := rows.Scan(
		&m.ID, &m.RoomID, &m.SwarmID, &seq, &m.Author, &authorType,
		&m.Harness, &m.Model, &m.Round, &m.Body, &m.ArtifactURI,
		&refsJSON, &mentionsJSON, &replyToSeq, &createdNS,
	); err != nil {
		return core.RoomMessage{}, err
	}
	var err error
	if m.Refs, err = unmarshalStringSlice(refsJSON); err != nil {
		return core.RoomMessage{}, fmt.Errorf("解析 room_message.refs 失败 (id=%s): %w", m.ID, err)
	}
	if m.Mentions, err = unmarshalStringSlice(mentionsJSON); err != nil {
		return core.RoomMessage{}, fmt.Errorf("解析 room_message.mentions 失败 (id=%s): %w", m.ID, err)
	}
	m.Seq = uint64(seq)
	m.AuthorType = core.AuthorType(authorType)
	m.ReplyToSeq = uint64(replyToSeq)
	m.CreatedAt = nanoToUTC(createdNS)
	return m, nil
}

func scanForumThreadRow(rows *sql.Rows) (core.ForumThread, error) {
	var (
		thread     core.ForumThread
		authorType string
		status     string
		tagsJSON   string
		refsJSON   string
		createdNS  int64
		updatedNS  int64
	)
	if err := rows.Scan(
		&thread.ID, &thread.ProjectID, &thread.SwarmID, &thread.OwnerID,
		&thread.Category, &thread.Title, &thread.Body, &thread.ArtifactURI,
		&thread.Author, &authorType, &status, &tagsJSON, &refsJSON,
		&thread.ReplyCount, &createdNS, &updatedNS,
	); err != nil {
		return core.ForumThread{}, err
	}
	var err error
	if thread.Tags, err = unmarshalStringSlice(tagsJSON); err != nil {
		return core.ForumThread{}, fmt.Errorf("解析 forum_thread.tags 失败 (id=%s): %w", thread.ID, err)
	}
	if thread.Refs, err = unmarshalStringSlice(refsJSON); err != nil {
		return core.ForumThread{}, fmt.Errorf("解析 forum_thread.refs 失败 (id=%s): %w", thread.ID, err)
	}
	thread.AuthorType = core.AuthorType(authorType)
	thread.Status = core.ForumThreadStatus(status)
	thread.CreatedAt = nanoToUTC(createdNS)
	thread.UpdatedAt = nanoToUTC(updatedNS)
	return thread, nil
}

func scanForumReplyRow(rows *sql.Rows) (core.ForumReply, error) {
	var (
		r            core.ForumReply
		seq          int64
		authorType   string
		refsJSON     string
		mentionsJSON string
		createdNS    int64
	)
	if err := rows.Scan(
		&r.ID, &r.ThreadID, &seq, &r.Author, &authorType, &r.Body,
		&r.ArtifactURI, &refsJSON, &mentionsJSON, &createdNS,
	); err != nil {
		return core.ForumReply{}, err
	}
	var err error
	if r.Refs, err = unmarshalStringSlice(refsJSON); err != nil {
		return core.ForumReply{}, fmt.Errorf("解析 forum_reply.refs 失败 (id=%s): %w", r.ID, err)
	}
	if r.Mentions, err = unmarshalStringSlice(mentionsJSON); err != nil {
		return core.ForumReply{}, fmt.Errorf("解析 forum_reply.mentions 失败 (id=%s): %w", r.ID, err)
	}
	r.Seq = uint64(seq)
	r.AuthorType = core.AuthorType(authorType)
	r.CreatedAt = nanoToUTC(createdNS)
	return r, nil
}

func generateCollabID(prefix string) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("生成 %s 随机标识失败: %w", prefix, err)
	}
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixNano(), hex.EncodeToString(buf[:])), nil
}
