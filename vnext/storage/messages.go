package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// AppendMessage 在事务内按 swarm_id 分配严格单调递增 seq 并持久化完整消息记录。
func (s *SQLiteStore) AppendMessage(ctx context.Context, msg core.Message) (core.Message, error) {
	msg.SwarmID = strings.TrimSpace(msg.SwarmID)
	if msg.SwarmID == "" {
		return core.Message{}, fmt.Errorf("%w: message.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	msg.SenderName = strings.TrimSpace(msg.SenderName)
	if msg.SenderName == "" {
		return core.Message{}, fmt.Errorf("%w: message.sender_name 不能为空", core.ErrInvalidArgument)
	}

	msg.Mentions = cloneStrings(msg.Mentions)
	msg.Links = cloneStrings(msg.Links)
	msg.Refs = cloneStrings(msg.Refs)
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	} else {
		msg.CreatedAt = msg.CreatedAt.UTC()
	}

	mentionsJSON, err := marshalStringSlice(msg.Mentions)
	if err != nil {
		return core.Message{}, fmt.Errorf("序列化 mentions 失败: %w", err)
	}
	linksJSON, err := marshalStringSlice(msg.Links)
	if err != nil {
		return core.Message{}, fmt.Errorf("序列化 links 失败: %w", err)
	}
	refsJSON, err := marshalStringSlice(msg.Refs)
	if err != nil {
		return core.Message{}, fmt.Errorf("序列化 refs 失败: %w", err)
	}

	doneFlag := 0
	if msg.Done {
		doneFlag = 1
	}

	err = s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var (
			curSeq        int64
			prevCreatedNS int64
		)
		rowErr := tx.QueryRow(ctx,
			"SELECT seq, created_at FROM vnext_messages WHERE swarm_id = ? ORDER BY seq DESC LIMIT 1",
			msg.SwarmID,
		).Scan(&curSeq, &prevCreatedNS)
		if rowErr != nil && !errors.Is(rowErr, sql.ErrNoRows) {
			return rowErr
		}
		if rowErr == nil && prevCreatedNS > msg.CreatedAt.UnixNano() {
			msg.CreatedAt = nanoToUTC(prevCreatedNS)
		}
		msg.Seq = curSeq + 1

		_, err := tx.Exec(ctx, `
INSERT INTO vnext_messages (
	swarm_id, seq, channel, sender_name, actor_id, owner_id,
	mentions_json, text, summary, spilled_uri, links_json, refs_json,
	done, memory_note, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			msg.SwarmID, msg.Seq, msg.Channel, msg.SenderName, msg.ActorID, msg.OwnerID,
			mentionsJSON, msg.Text, msg.Summary, msg.SpilledURI, linksJSON, refsJSON,
			doneFlag, msg.MemoryNote, msg.CreatedAt.UnixNano(),
		)
		return err
	})
	if err != nil {
		return core.Message{}, err
	}
	return msg, nil
}

// HeadSeq 返回指定 swarm_id 当前权威最大 seq（无消息时返回 0）。
func (s *SQLiteStore) HeadSeq(ctx context.Context, swarmID string) (int64, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return 0, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}

	var head int64
	_, err := s.queryOne(ctx,
		"SELECT COALESCE(MAX(seq), 0) FROM vnext_messages WHERE swarm_id = ?",
		[]any{swarmID},
		func(rows *sql.Rows) error {
			return rows.Scan(&head)
		},
	)
	if err != nil {
		return 0, err
	}
	return head, nil
}

// ReadMessages 按 since / seqs / tail / channel / limit 精确读取顺序消息流，
// 始终以一致快照边界返回权威 Head 游标与准确 Truncated 标记。
func (s *SQLiteStore) ReadMessages(ctx context.Context, q core.ReadMessagesQuery) (core.ReadMessagesResult, error) {
	q.SwarmID = strings.TrimSpace(q.SwarmID)
	if q.SwarmID == "" {
		return core.ReadMessagesResult{}, fmt.Errorf("%w: query.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	if q.Since < 0 {
		return core.ReadMessagesResult{}, fmt.Errorf("%w: query.since 不能为负数 (%d)", core.ErrInvalidArgument, q.Since)
	}
	if q.Tail < 0 {
		return core.ReadMessagesResult{}, fmt.Errorf("%w: query.tail 不能为负数 (%d)", core.ErrInvalidArgument, q.Tail)
	}
	if q.Limit < 0 {
		return core.ReadMessagesResult{}, fmt.Errorf("%w: query.limit 不能为负数 (%d)", core.ErrInvalidArgument, q.Limit)
	}

	uniqueSeqs, err := normalizeSeqFilter(q.Seqs)
	if err != nil {
		return core.ReadMessagesResult{}, err
	}

	// 先读取权威 Head 并用 seq <= head 锚定本次读取快照，确保并发追加下 (Messages, Head) 严格线性一致。
	head, err := s.HeadSeq(ctx, q.SwarmID)
	if err != nil {
		return core.ReadMessagesResult{}, err
	}
	if head == 0 {
		return core.ReadMessagesResult{Head: 0}, nil
	}

	channel := strings.TrimSpace(q.Channel)
	viewer := strings.ToLower(strings.TrimSpace(q.ViewerName))

	var sb strings.Builder
	args := make([]any, 0, len(uniqueSeqs)+10)
	sb.WriteString(`
SELECT swarm_id, seq, channel, sender_name, actor_id, owner_id,
       mentions_json, text, summary, spilled_uri, links_json, refs_json,
       done, memory_note, created_at
FROM vnext_messages
WHERE swarm_id = ? AND seq <= ?`)
	args = append(args, q.SwarmID, head)

	if channel != "" {
		if a, b, canonical := core.ParseDMChannel(channel); canonical {
			if !q.IncludeAllChannels && viewer != "" && viewer != a && viewer != b {
				return core.ReadMessagesResult{Head: head}, nil
			}
			canon := core.CanonicalDMChannel(a, b)
			sb.WriteString(` AND (lower(channel) = ? OR (lower(channel) = ? AND lower(sender_name) = ?) OR (lower(channel) = ? AND lower(sender_name) = ?))`)
			args = append(args, canon, "dm:"+a, b, "dm:"+b, a)
		} else if core.IsDMChannel(channel) {
			peer, _, _ := core.ParseDMChannel(channel)
			if !q.IncludeAllChannels && viewer != "" {
				if peer == "" {
					return core.ReadMessagesResult{Head: head}, nil
				}
				if viewer != peer {
					sb.WriteString(" AND lower(channel) = ? AND lower(sender_name) = ?")
					args = append(args, "dm:"+peer, viewer)
				} else {
					sb.WriteString(" AND lower(channel) = ?")
					args = append(args, "dm:"+peer)
				}
			} else {
				sb.WriteString(" AND channel = ?")
				args = append(args, channel)
			}
		} else {
			sb.WriteString(" AND channel = ?")
			args = append(args, channel)
		}
	} else if !q.IncludeAllChannels && viewer != "" {
		// 仅隔离第三方私聊，保持主板与所有非 DM 公共频道跨区可见；
		// 精确拆段匹配避免 SQLite LIKE 通配符（_/%）与前缀碰撞。
		sb.WriteString(` AND (
			substr(lower(channel), 1, 3) != 'dm:'
			OR (
				instr(substr(lower(channel), 4), ':') = 0
				AND length(channel) > 3
				AND (substr(lower(channel), 4) = ? OR lower(sender_name) = ?)
			)
			OR (
				instr(substr(lower(channel), 4), ':') > 0
				AND substr(substr(lower(channel), 4), 1, instr(substr(lower(channel), 4), ':') - 1) != ''
				AND substr(substr(lower(channel), 4), instr(substr(lower(channel), 4), ':') + 1) != ''
				AND instr(substr(substr(lower(channel), 4), instr(substr(lower(channel), 4), ':') + 1), ':') = 0
				AND (
					substr(substr(lower(channel), 4), 1, instr(substr(lower(channel), 4), ':') - 1) = ?
					OR substr(substr(lower(channel), 4), instr(substr(lower(channel), 4), ':') + 1) = ?
				)
			)
		)`)
		args = append(args, viewer, viewer, viewer, viewer)
	}
	if q.Since > 0 {
		sb.WriteString(" AND seq > ?")
		args = append(args, q.Since)
	}
	if len(uniqueSeqs) > 0 {
		sb.WriteString(" AND seq IN (")
		for i, seq := range uniqueSeqs {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteByte('?')
			args = append(args, seq)
		}
		sb.WriteByte(')')
	}

	descending := q.Tail > 0
	capLimit := 0
	if descending {
		capLimit = q.Tail
		if q.Limit > 0 && q.Limit < capLimit {
			capLimit = q.Limit
		}
		sb.WriteString(" ORDER BY seq DESC LIMIT ?")
		args = append(args, capLimit+1)
	} else {
		sb.WriteString(" ORDER BY seq ASC")
		if q.Limit > 0 {
			capLimit = q.Limit
			sb.WriteString(" LIMIT ?")
			args = append(args, capLimit+1)
		}
	}

	rows, err := s.proj.Query(ctx, sb.String(), args...)
	if err != nil {
		return core.ReadMessagesResult{}, err
	}
	defer rows.Close()

	var msgs []core.Message
	for rows.Next() {
		m, err := scanMessageRow(rows)
		if err != nil {
			return core.ReadMessagesResult{}, err
		}
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return core.ReadMessagesResult{}, err
	}

	truncated := false
	if capLimit > 0 && len(msgs) > capLimit {
		truncated = true
		msgs = msgs[:capLimit]
	}
	if descending {
		slices.Reverse(msgs)
	}

	return core.ReadMessagesResult{
		Messages:  msgs,
		Head:      head,
		Truncated: truncated,
	}, nil
}

func normalizeSeqFilter(seqs []int64) ([]int64, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	seen := make(map[int64]struct{}, len(seqs))
	out := make([]int64, 0, len(seqs))
	for _, seq := range seqs {
		if seq <= 0 {
			return nil, fmt.Errorf("%w: query.seqs 中的序号必须大于 0 (%d)", core.ErrInvalidArgument, seq)
		}
		if _, ok := seen[seq]; ok {
			continue
		}
		seen[seq] = struct{}{}
		out = append(out, seq)
	}
	slices.Sort(out)
	return out, nil
}

func scanMessageRow(rows *sql.Rows) (core.Message, error) {
	var (
		m            core.Message
		mentionsJSON string
		linksJSON    string
		refsJSON     string
		doneFlag     int
		createdNS    int64
	)
	if err := rows.Scan(
		&m.SwarmID, &m.Seq, &m.Channel, &m.SenderName, &m.ActorID, &m.OwnerID,
		&mentionsJSON, &m.Text, &m.Summary, &m.SpilledURI, &linksJSON, &refsJSON,
		&doneFlag, &m.MemoryNote, &createdNS,
	); err != nil {
		return core.Message{}, err
	}
	var err error
	if m.Mentions, err = unmarshalStringSlice(mentionsJSON); err != nil {
		return core.Message{}, fmt.Errorf("解析 message.mentions 失败 (seq=%d): %w", m.Seq, err)
	}
	if m.Links, err = unmarshalStringSlice(linksJSON); err != nil {
		return core.Message{}, fmt.Errorf("解析 message.links 失败 (seq=%d): %w", m.Seq, err)
	}
	if m.Refs, err = unmarshalStringSlice(refsJSON); err != nil {
		return core.Message{}, fmt.Errorf("解析 message.refs 失败 (seq=%d): %w", m.Seq, err)
	}
	m.Done = doneFlag != 0
	m.CreatedAt = nanoToUTC(createdNS)
	return m, nil
}
