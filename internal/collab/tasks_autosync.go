package collab

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const maxTaskTitleRunes = 60

// swarmMessageRecord 统一表达实时投影与存量回填所需的 Swarm 公开消息字段，确保两路径 100% 同构确定性。
type swarmMessageRecord struct {
	streamKey        string
	swarmID          string
	seq              uint64
	scopeRef         string
	eventURI         string
	channel          string
	subpath          string
	sender           string
	ownerID          string
	principalKind    nervv1.PrincipalKind
	intent           nervv1.IntentKind
	title            string
	body             string
	explicitMentions []string
	resolvedMentions []string
	parentURIs       []string
	tsNs             int64
}

func swarmMessageFromEnvelope(
	skID, swarmID, scopeRef, eventURI string,
	ev *nervv1.CanonicalEnvelope,
	msg *nervv1.MessagePostedEvent,
	tsNs int64,
) swarmMessageRecord {
	parentURIs := make([]string, 0, len(ev.GetParents()))
	for _, p := range ev.GetParents() {
		if u, err := spi.FormatEventRefURI(p); err == nil && u != "" {
			parentURIs = append(parentURIs, u)
		}
	}
	sender := strings.TrimSpace(ev.GetFrom())
	if sender == "" && ev.GetPrincipal() != nil {
		sender = strings.TrimSpace(ev.GetPrincipal().GetSubjectId())
	}
	return swarmMessageRecord{
		streamKey:        skID,
		swarmID:          strings.TrimSpace(swarmID),
		seq:              ev.GetRef().GetSeq(),
		scopeRef:         scopeRef,
		eventURI:         eventURI,
		channel:          ev.GetChannel(),
		subpath:          ev.GetSubjectSubpath(),
		sender:           sender,
		ownerID:          ev.GetPrincipal().GetOwnerId(),
		principalKind:    ev.GetPrincipal().GetKind(),
		intent:           msg.GetIntent(),
		title:            msg.GetTitle(),
		body:             msg.GetBody(),
		explicitMentions: ev.GetExplicitMentions(),
		resolvedMentions: ev.GetResolvedMentions(),
		parentURIs:       parentURIs,
		tsNs:             tsNs,
	}
}

// ExtractTaskTitle 从任务正文或交付摘要提取干净首行标题：
// 剥离 Markdown 标题/列表/引用装饰与 [DONE]/[task:...] 等方括号标签，最长保留 60 字符。
func ExtractTaskTitle(body string) string {
	for _, rawLine := range strings.Split(body, "\n") {
		if cleaned := cleanTaskTitleLine(rawLine); cleaned != "" {
			return truncateTaskTitle(cleaned, maxTaskTitleRunes)
		}
	}
	fallback := collapseSpaces(strings.TrimSpace(body))
	if fallback == "" {
		return ""
	}
	return truncateTaskTitle(fallback, maxTaskTitleRunes)
}

func cleanTaskTitleLine(line string) string {
	s := strings.TrimSpace(taskMarkerPattern.ReplaceAllString(line, " "))
	if s == "" {
		return ""
	}
	for {
		prev := s
		s = strings.TrimSpace(s)
		// 剥离 Markdown 标题前缀（# / ## / ...）与闭合 #
		if strings.HasPrefix(s, "#") {
			s = strings.TrimLeft(s, "#")
			s = strings.TrimSpace(s)
		}
		if strings.HasSuffix(s, "#") {
			trimmed := strings.TrimRight(s, "#")
			if trimmed == "" || strings.HasSuffix(trimmed, " ") || strings.HasSuffix(trimmed, "\t") {
				s = strings.TrimSpace(trimmed)
			}
		}
		// 剥离引用与无序列表前缀
		for _, prefix := range []string{">", "- ", "* ", "+ "} {
			if strings.HasPrefix(s, prefix) {
				s = strings.TrimSpace(s[len(prefix):])
			}
		}
		// 剥离行首方括号装饰标签（保留 Markdown 链接 [text](url)）
		if strings.HasPrefix(s, "[") {
			if idx := strings.IndexByte(s, ']'); idx > 0 {
				if !(idx+1 < len(s) && s[idx+1] == '(') {
					s = strings.TrimSpace(s[idx+1:])
					s = strings.TrimLeft(s, ":：-—· \t")
				}
			}
		}
		// 剥离首尾对称粗体/行内代码包裹
		for _, wrap := range []string{"**", "__", "`"} {
			if len(s) >= len(wrap)*2 && strings.HasPrefix(s, wrap) && strings.HasSuffix(s, wrap) {
				s = strings.TrimSpace(s[len(wrap) : len(s)-len(wrap)])
			}
		}
		if s == prev {
			break
		}
	}
	s = collapseSpaces(s)
	if isDecorativeSeparator(s) {
		return ""
	}
	return s
}

func collapseSpaces(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func isDecorativeSeparator(s string) bool {
	if s == "" {
		return true
	}
	for _, r := range s {
		switch r {
		case '-', '=', '*', '_', '~', '#', ' ', '\t':
			continue
		default:
			return false
		}
	}
	return true
}

func truncateTaskTitle(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if maxRunes == 1 {
		return string(runes[:1])
	}
	return string(runes[:maxRunes-1]) + "…"
}

func isDoneMessage(intent nervv1.IntentKind, body string) bool {
	if intent == nervv1.IntentKind_INTENT_KIND_DONE {
		return true
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(body)), "[done]")
}

func isAgentSender(kind nervv1.PrincipalKind, sender, ownerID string) bool {
	if kind == nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT {
		return true
	}
	if kind == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN ||
		kind == nervv1.PrincipalKind_PRINCIPAL_KIND_NODE ||
		kind == nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE {
		return false
	}
	// 兼容存量历史消息（principal_kind=0 且未重放 AuthorityLog）：排除已知非 Agent 主体标识。
	s := strings.TrimSpace(sender)
	if s == "" {
		return false
	}
	if owner := strings.TrimSpace(ownerID); owner != "" && s == owner {
		return false
	}
	low := strings.ToLower(s)
	for _, prefix := range []string{"human:", "owner_", "node:", "user:", "system:"} {
		if strings.HasPrefix(low, prefix) {
			return false
		}
	}
	return true
}

func isAgentTarget(target, ownerID string) bool {
	t := strings.TrimSpace(target)
	if t == "" {
		return false
	}
	if owner := strings.TrimSpace(ownerID); owner != "" && t == owner {
		return false
	}
	low := strings.ToLower(t)
	switch low {
	case "all", "everyone", "here", "channel":
		return false
	}
	for _, prefix := range []string{"human:", "owner_", "node:", "user:", "system:"} {
		if strings.HasPrefix(low, prefix) {
			return false
		}
	}
	return true
}

func collectMentionTargets(rec swarmMessageRecord) []string {
	seen := make(map[string]struct{})
	var out []string
	appendFrom := func(list []string) {
		for _, raw := range list {
			t := strings.TrimPrefix(strings.TrimSpace(raw), "@")
			if t == "" {
				continue
			}
			if _, ok := seen[t]; ok {
				continue
			}
			seen[t] = struct{}{}
			out = append(out, t)
		}
	}
	appendFrom(rec.explicitMentions)
	appendFrom(rec.resolvedMentions)
	return out
}

// applySwarmMessageToTasksTx 统一落地规则 2（@worker 派单自动派生任务卡）与规则 3（DONE 自动推进或派生交付卡）。
// backfillMode=true 用于存量历史消息回填，额外保护更新时间晚于历史消息的权威任务不被回退。
func applySwarmMessageToTasksTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	rec swarmMessageRecord,
	backfillMode bool,
) error {
	if !strings.HasPrefix(rec.scopeRef, "board://") || rec.swarmID == "" {
		return nil
	}
	if strings.HasPrefix(rec.channel, "dm.") || rec.subpath == "dm" {
		return nil
	}
	channel := strings.TrimSpace(rec.channel)
	if channel == "" {
		channel = "main"
	}
	sender := strings.TrimSpace(rec.sender)

	// StartAgent 投递的初始任务消息：权威卡已由规则 1 创建，此处仅回填 source_event_uri，绝不重复派生 auto_msg 卡。
	if rec.subpath == SubpathInitialTask {
		if rec.eventURI == "" {
			return nil
		}
		for _, target := range collectMentionTargets(rec) {
			if _, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET source_event_uri = ?
WHERE stream_key = ? AND task_id = (
	SELECT task_id FROM collab_tasks
	WHERE stream_key = ? AND assignee_agent_id = ? AND source_event_uri = ''
	ORDER BY created_at_unix_ns DESC, rowid DESC
	LIMIT 1
)`,
				rec.eventURI, rec.streamKey, rec.streamKey, target,
			); err != nil {
				return err
			}
		}
		return nil
	}

	if isDoneMessage(rec.intent, rec.body) {
		return applyDoneToTasksTx(ctx, tx, rec, channel, sender, backfillMode)
	}
	return applyMentionDispatchToTasksTx(ctx, tx, rec, channel, sender)
}

func applyMentionDispatchToTasksTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	rec swarmMessageRecord,
	channel, sender string,
) error {
	// 已显式携带 [task:<id>]（人工 PublishTask 唤醒帖）不重复派生。
	if len(extractTaskMarkerIDs(rec.title, rec.body)) > 0 {
		return nil
	}
	if !isAgentSender(rec.principalKind, sender, rec.ownerID) {
		return nil
	}

	targets := collectMentionTargets(rec)
	var agentTargets []string
	for _, target := range targets {
		if target == sender || !isAgentTarget(target, rec.ownerID) {
			continue
		}
		agentTargets = append(agentTargets, target)
	}
	if len(agentTargets) == 0 {
		return nil
	}

	title := ExtractTaskTitle(rec.body)
	if title == "" {
		title = ExtractTaskTitle(rec.title)
	}
	if title == "" {
		title = "自动派生任务"
	}
	statusInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS)
	prioInt := int32(nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL)

	for _, targetAgentID := range agentTargets {
		if rec.eventURI != "" {
			var authExists int
			err := tx.QueryRow(ctx, `
SELECT 1 FROM collab_tasks
WHERE stream_key = ? AND source_event_uri = ? AND assignee_agent_id = ? AND origin = 'authority'
LIMIT 1`,
				rec.streamKey, rec.eventURI, targetAgentID,
			).Scan(&authExists)
			if err == nil {
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		taskID := fmt.Sprintf("auto_msg_%s_%d_%s", rec.swarmID, rec.seq, targetAgentID)
		// 使用 INSERT OR IGNORE 严禁覆盖用户或权威事件已修改的卡片。
		if _, err := tx.Exec(ctx, `
INSERT OR IGNORE INTO collab_tasks (
	stream_key, task_id, swarm_id, title, body, status, priority, workstream,
	assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
	created_by, created_at_unix_ns, updated_at_unix_ns, origin
) VALUES (?, ?, ?, ?, ?, ?, ?, 'auto', ?, ?, ?, '', '', ?, ?, ?, 'auto_msg')`,
			rec.streamKey, taskID, rec.swarmID, title, rec.body, statusInt, prioInt,
			targetAgentID, channel, rec.eventURI, sender, rec.tsNs, rec.tsNs,
		); err != nil {
			return err
		}
	}
	return nil
}

func applyDoneToTasksTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	rec swarmMessageRecord,
	channel, sender string,
	backfillMode bool,
) error {
	doneInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE)
	cancelledInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED)
	taskIDs := extractTaskMarkerIDs(rec.title, rec.body)

	// 1. 显式关联优先：parents 命中 source_event_uri 或正文/标题携带 [task:<id>]。
	explicitMatched := false
	explicitMarkerExisted := false
	for _, uri := range rec.parentURIs {
		var res sql.Result
		var err error
		if backfillMode {
			res, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND source_event_uri = ? AND status NOT IN (?, ?) AND updated_at_unix_ns <= ?`,
				doneInt, rec.eventURI, rec.tsNs, rec.streamKey, uri, doneInt, cancelledInt, rec.tsNs,
			)
		} else {
			res, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND source_event_uri = ? AND status NOT IN (?, ?)`,
				doneInt, rec.eventURI, rec.tsNs, rec.streamKey, uri, doneInt, cancelledInt,
			)
		}
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			explicitMatched = true
		}
	}
	for _, tid := range taskIDs {
		var existed int
		if err := tx.QueryRow(ctx,
			"SELECT 1 FROM collab_tasks WHERE stream_key = ? AND task_id = ?",
			rec.streamKey, tid,
		).Scan(&existed); err == nil {
			explicitMarkerExisted = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var res sql.Result
		var err error
		if backfillMode {
			res, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?) AND updated_at_unix_ns <= ?`,
				doneInt, rec.eventURI, rec.tsNs, rec.streamKey, tid, doneInt, cancelledInt, rec.tsNs,
			)
		} else {
			res, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?)`,
				doneInt, rec.eventURI, rec.tsNs, rec.streamKey, tid, doneInt, cancelledInt,
			)
		}
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			explicitMatched = true
		}
	}
	if explicitMatched || explicitMarkerExisted {
		return nil
	}

	// 幂等防重复：若本 DONE 消息已被关联为某张任务卡的 result_event_uri，直接跳过。
	if rec.eventURI != "" {
		var linked int
		err := tx.QueryRow(ctx,
			"SELECT 1 FROM collab_tasks WHERE stream_key = ? AND result_event_uri = ? LIMIT 1",
			rec.streamKey, rec.eventURI,
		).Scan(&linked)
		if err == nil {
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	// 2. 未命中显式关联：自动查找同一 Swarm 下分配给 sender 的最近一条未终态任务卡并推进至 DONE。
	if sender != "" {
		var targetTaskID string
		var qErr error
		if backfillMode {
			qErr = tx.QueryRow(ctx, `
SELECT task_id FROM collab_tasks
WHERE stream_key = ? AND assignee_agent_id = ? AND status NOT IN (?, ?) AND updated_at_unix_ns <= ?
ORDER BY updated_at_unix_ns DESC, created_at_unix_ns DESC, rowid DESC
LIMIT 1`,
				rec.streamKey, sender, doneInt, cancelledInt, rec.tsNs,
			).Scan(&targetTaskID)
		} else {
			qErr = tx.QueryRow(ctx, `
SELECT task_id FROM collab_tasks
WHERE stream_key = ? AND assignee_agent_id = ? AND status NOT IN (?, ?)
ORDER BY updated_at_unix_ns DESC, created_at_unix_ns DESC, rowid DESC
LIMIT 1`,
				rec.streamKey, sender, doneInt, cancelledInt,
			).Scan(&targetTaskID)
		}
		if qErr == nil && targetTaskID != "" {
			_, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?)`,
				doneInt, rec.eventURI, rec.tsNs, rec.streamKey, targetTaskID, doneInt, cancelledInt,
			)
			return err
		}
		if qErr != nil && !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
	}

	// 3. 仍无前置任务卡且 sender 为 Agent：派生确定性已完成交付任务卡（不覆盖已有卡片）。
	if !isAgentSender(rec.principalKind, sender, rec.ownerID) {
		return nil
	}
	taskID := fmt.Sprintf("auto_done_%s_%d", rec.swarmID, rec.seq)
	title := ExtractTaskTitle(rec.body)
	if title == "" {
		title = ExtractTaskTitle(rec.title)
	}
	if title == "" {
		title = "任务交付完成"
	}
	prioInt := int32(nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL)
	_, err := tx.Exec(ctx, `
INSERT OR IGNORE INTO collab_tasks (
	stream_key, task_id, swarm_id, title, body, status, priority, workstream,
	assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
	created_by, created_at_unix_ns, updated_at_unix_ns, origin
) VALUES (?, ?, ?, ?, ?, ?, ?, 'deliverable', ?, ?, ?, ?, '', ?, ?, ?, 'auto_done')`,
		rec.streamKey, taskID, rec.swarmID, title, rec.body, doneInt, prioInt,
		sender, channel, rec.eventURI, rec.eventURI, sender, rec.tsNs, rec.tsNs,
	)
	return err
}

func markTaskBackfillProgressTx(ctx context.Context, tx *localstore.ProjectionTx, skID string, seq uint64) error {
	_, err := tx.Exec(ctx, `
INSERT INTO collab_task_backfill (stream_key, backfilled_through)
VALUES (?, ?)
ON CONFLICT(stream_key) DO UPDATE SET
	backfilled_through = CASE
		WHEN excluded.backfilled_through > collab_task_backfill.backfilled_through THEN excluded.backfilled_through
		ELSE collab_task_backfill.backfilled_through
	END`,
		skID, seq,
	)
	return err
}

// syncLegacySwarmTasksLocked 在温重启恢复已投影前缀时，先从 AuthorityLog 补齐存量消息的精确 principal_kind，
// 再按 seq ASC 幂等回放规则 2 与规则 3（已覆盖至 projectedSeq 时 O(1) 跳过）。
func (e *Engine) syncLegacySwarmTasksLocked(ctx context.Context, skID string, events []*nervv1.CanonicalEnvelope, projectedSeq uint64) error {
	var doneThrough uint64
	err := e.cfg.Projection.QueryRow(ctx,
		"SELECT backfilled_through FROM collab_task_backfill WHERE stream_key = ?",
		skID,
	).Scan(&doneThrough)
	if err == nil && doneThrough >= projectedSeq {
		return nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	return e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		for _, ev := range events {
			if ev == nil || ev.GetRef() == nil || ev.GetPayloadType() != PayloadMessagePosted {
				continue
			}
			kind := int(ev.GetPrincipal().GetKind())
			if kind == 0 {
				continue
			}
			if _, err := tx.Exec(ctx,
				"UPDATE collab_messages SET principal_kind = ? WHERE stream_key = ? AND seq = ? AND principal_kind = 0",
				kind, skID, ev.GetRef().GetSeq(),
			); err != nil {
				return err
			}
		}
		if err := ensureDerivedTasksInTx(ctx, tx, skID); err != nil {
			return err
		}
		return markTaskBackfillProgressTx(ctx, tx, skID, projectedSeq)
	})
}

// EnsureDerivedTasks 幂等扫描 projection.db 中现有 board:// 公开消息并按 seq ASC 回放规则 2 与规则 3，
// 使存量蜂群（如升级前已产生交付消息的蜂群）升级重启后立即在任务看板可见，且绝不覆盖既有权威卡。
func (e *Engine) EnsureDerivedTasks(ctx context.Context) error {
	return e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		return ensureDerivedTasksInTx(ctx, tx, "")
	})
}

func ensureDerivedTasksInTx(ctx context.Context, tx *localstore.ProjectionTx, onlyStreamKey string) error {
	query := `
SELECT stream_key, seq, scope_ref, event_uri, channel, subpath, sender, owner_id,
       principal_kind, intent, title, body, explicit_mentions_json, resolved_mentions_json,
       parents_json, created_at_ns
FROM collab_messages
WHERE scope_ref LIKE 'board://%'`
	var args []any
	if onlyStreamKey != "" {
		query += " AND stream_key = ?"
		args = append(args, onlyStreamKey)
	}
	query += " ORDER BY stream_key ASC, seq ASC"

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	var records []swarmMessageRecord
	maxSeqByStream := make(map[string]uint64)
	for rows.Next() {
		var skID, scopeRef, eventURI, channel, subpath, sender, ownerID, title, body string
		var expJSON, resJSON, parJSON string
		var seq uint64
		var pKind, intent int
		var tsNs int64
		if err := rows.Scan(
			&skID, &seq, &scopeRef, &eventURI, &channel, &subpath, &sender, &ownerID,
			&pKind, &intent, &title, &body, &expJSON, &resJSON, &parJSON, &tsNs,
		); err != nil {
			_ = rows.Close()
			return err
		}
		parsed, pErr := spi.ParseScopeRef(scopeRef)
		if pErr != nil || parsed.StreamKey == nil || parsed.StreamKey.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
			continue
		}
		var expMentions, resMentions []string
		_ = json.Unmarshal([]byte(expJSON), &expMentions)
		_ = json.Unmarshal([]byte(resJSON), &resMentions)
		var parentURIs []string
		for _, pref := range unmarshalEventRefs(parJSON) {
			if u, uErr := spi.FormatEventRefURI(pref); uErr == nil && u != "" {
				parentURIs = append(parentURIs, u)
			}
		}
		records = append(records, swarmMessageRecord{
			streamKey:        skID,
			swarmID:          parsed.StreamKey.GetScopeId(),
			seq:              seq,
			scopeRef:         scopeRef,
			eventURI:         eventURI,
			channel:          channel,
			subpath:          subpath,
			sender:           sender,
			ownerID:          ownerID,
			principalKind:    nervv1.PrincipalKind(pKind),
			intent:           nervv1.IntentKind(intent),
			title:            title,
			body:             body,
			explicitMentions: expMentions,
			resolvedMentions: resMentions,
			parentURIs:       parentURIs,
			tsNs:             tsNs,
		})
		if seq > maxSeqByStream[skID] {
			maxSeqByStream[skID] = seq
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	for _, rec := range records {
		if err := applySwarmMessageToTasksTx(ctx, tx, rec, true); err != nil {
			return err
		}
	}
	for skID, maxSeq := range maxSeqByStream {
		if err := markTaskBackfillProgressTx(ctx, tx, skID, maxSeq); err != nil {
			return err
		}
	}
	return nil
}
