package collab

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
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
	resolvedMentions := ev.GetResolvedMentions()
	if len(resolvedMentions) == 0 && msg.GetFanoutDecision() != nil {
		// 当 Swarm 扇出预算耗尽导致 env.ResolvedMentions（获准唤醒集）为空时，
		// 仍优先采用定序器已规范化解析的 FanoutDecision.ResolvedMentions，避免回退至未解析的原始 @name。
		resolvedMentions = msg.GetFanoutDecision().GetResolvedMentions()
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
		resolvedMentions: resolvedMentions,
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
		// 仅剥离标准 Markdown ATX 标题前缀（若干 '#' 后紧跟空白或整行皆 '#'），
		// 严禁误削 "#1" / "#34" / "#36" 等消息序号引用。
		if strings.HasPrefix(s, "#") {
			rest := strings.TrimLeft(s, "#")
			if rest == "" {
				s = ""
			} else if r, _ := utf8.DecodeRuneInString(rest); unicode.IsSpace(r) {
				s = strings.TrimSpace(rest)
			}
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

func normalizeMentionTargets(list []string) []string {
	seen := make(map[string]struct{}, len(list))
	var out []string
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
	return out
}

// collectMentionTargets 优先消费定序器规范化后的 resolvedMentions，仅当其为空时才回退 explicitMentions，
// 严禁两表合并叠加导致规范化后同时派生名字卡与 ID 卡。
func collectMentionTargets(rec swarmMessageRecord) []string {
	if resolved := normalizeMentionTargets(rec.resolvedMentions); len(resolved) > 0 {
		return resolved
	}
	return normalizeMentionTargets(rec.explicitMentions)
}

// resolveTaskMentionTargets 在任务同步中提取目标成员：
// 优先直接消费定序器规范化后的 resolvedMentions；仅当其为空（历史存量行或扇出预算耗尽回填）时，
// 回退 explicitMentions，并在已配置 MentionResolver 时将其规范解析为 agent_id，绝不两表叠加。
func (e *Engine) resolveTaskMentionTargets(ctx context.Context, rec swarmMessageRecord) []string {
	if resolved := normalizeMentionTargets(rec.resolvedMentions); len(resolved) > 0 {
		return resolved
	}
	fallback := normalizeMentionTargets(rec.explicitMentions)
	if len(fallback) == 0 {
		return nil
	}
	resolver := e.mentionResolverFunc()
	if resolver == nil {
		return fallback
	}
	var sk *nervv1.StreamKey
	if parsed, err := spi.ParseScopeRef(rec.scopeRef); err == nil {
		sk = parsed.StreamKey
	}
	resolveScope := MentionResolveContext{
		Stream:   sk,
		ScopeRef: rec.scopeRef,
		OwnerID:  strings.TrimSpace(rec.ownerID),
	}
	mapped := make([]string, 0, len(fallback))
	for _, raw := range fallback {
		if id, ok := resolver(ctx, resolveScope, raw); ok {
			if norm := strings.TrimPrefix(strings.TrimSpace(id), "@"); norm != "" {
				mapped = append(mapped, norm)
				continue
			}
		}
		mapped = append(mapped, raw)
	}
	return normalizeMentionTargets(mapped)
}

func isCoordinatorRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "coordinator", "operator":
		return true
	default:
		return false
	}
}

func isMentionTargetParentTaskCreatorTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	streamKey string,
	parentURIs []string,
	targetAgentID string,
) (bool, error) {
	if targetAgentID == "" || len(parentURIs) == 0 {
		return false, nil
	}
	for _, uri := range parentURIs {
		if uri == "" {
			continue
		}
		var exists int
		err := tx.QueryRow(ctx, `
SELECT 1 FROM collab_tasks
WHERE stream_key = ? AND source_event_uri = ? AND created_by = ?
LIMIT 1`,
			streamKey, uri, targetAgentID,
		).Scan(&exists)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	return false, nil
}

// applySwarmMessageToTasksTx 统一落地规则 2（@worker 派单自动派生任务卡）与规则 3（DONE 自动推进或派生交付卡）。
// backfillMode=true 用于存量历史消息回填，额外保护更新时间晚于历史消息的权威任务不被回退。
func (e *Engine) applySwarmMessageToTasksTx(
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
		for _, target := range e.resolveTaskMentionTargets(ctx, rec) {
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
	return e.applyMentionDispatchToTasksTx(ctx, tx, rec, channel, sender)
}

func (e *Engine) applyMentionDispatchToTasksTx(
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

	targets := e.resolveTaskMentionTargets(ctx, rec)
	roleFn := e.agentRoleResolverFunc()
	var senderIsCoord bool
	if roleFn != nil && sender != "" {
		senderIsCoord = isCoordinatorRole(roleFn(ctx, rec.swarmID, sender))
	}

	var agentTargets []string
	for _, target := range targets {
		if target == sender || !isAgentTarget(target, rec.ownerID) {
			continue
		}
		// 非协调员 Worker 向协调员汇报待命/进展/异常时，绝不为协调员误建永久 IN_PROGRESS 任务卡。
		if roleFn != nil && !senderIsCoord && isCoordinatorRole(roleFn(ctx, rec.swarmID, target)) {
			continue
		}
		// 消息通过 parents 回复已有任务且 mention 目标正是该父任务的创建者/派发者时，属于确认/汇报而非新派单。
		replyToCreator, err := isMentionTargetParentTaskCreatorTx(ctx, tx, rec.streamKey, rec.parentURIs, target)
		if err != nil {
			return err
		}
		if replyToCreator {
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

func isHumanTaskCloser(kind nervv1.PrincipalKind, sender, ownerID string) bool {
	if kind == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return true
	}
	if kind != nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED {
		return false
	}
	s := strings.TrimSpace(sender)
	if s == "" {
		return false
	}
	if owner := strings.TrimSpace(ownerID); owner != "" && s == owner {
		return true
	}
	low := strings.ToLower(s)
	return strings.HasPrefix(low, "human:") || strings.HasPrefix(low, "owner_")
}

// targetSwarmOwnerMatchesTx 通过目标 Swarm 投影消息严格校验跨作用域发件人与目标 Swarm/源消息的 owner_id 一致性；
// 无法证明同 Owner 时一律失败关闭（fail-closed），杜绝跨 Owner 误关或越权关任务。
func targetSwarmOwnerMatchesTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	targetStreamKey, sourceEventURI, expectedOwnerID string,
) (bool, error) {
	owner := strings.TrimSpace(expectedOwnerID)
	if targetStreamKey == "" || owner == "" {
		return false, nil
	}
	if sourceEventURI != "" {
		var msgOwner string
		err := tx.QueryRow(ctx, `
SELECT owner_id FROM collab_messages
WHERE stream_key = ? AND event_uri = ?
LIMIT 1`,
			targetStreamKey, sourceEventURI,
		).Scan(&msgOwner)
		if err == nil {
			return strings.TrimSpace(msgOwner) == owner, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	var streamOwner string
	err := tx.QueryRow(ctx, `
SELECT owner_id FROM collab_messages
WHERE stream_key = ? AND owner_id != ''
ORDER BY seq ASC
LIMIT 1`,
		targetStreamKey,
	).Scan(&streamOwner)
	if err == nil {
		return strings.TrimSpace(streamOwner) == owner, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return false, err
}

// closeTasksBySourceEventURITx 按 (stream_key, source_event_uri) 推进对应任务卡至 DONE：
// 1. 若同源消息存在分配给 sender 的专属卡，仅推进 sender 自己的任务卡，避免多人同源派单误关他人任务；
// 2. 否则仅允许同 Owner 人类主控者、任务创建者（created_by == sender）或未指派任务收口，
//    严禁非负责人 Agent 跨人兜底关掉其他 Agent 负责的未终态卡。
func closeTasksBySourceEventURITx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	targetStreamKey, sourceURI, sender string,
	humanCloser bool,
	resultEventURI string,
	tsNs int64,
	doneInt, cancelledInt int32,
	backfillMode bool,
) (bool, error) {
	if sender != "" {
		var hasOwn int
		err := tx.QueryRow(ctx, `
SELECT 1 FROM collab_tasks
WHERE stream_key = ? AND source_event_uri = ? AND assignee_agent_id = ?
LIMIT 1`,
			targetStreamKey, sourceURI, sender,
		).Scan(&hasOwn)
		if err == nil {
			if backfillMode {
				_, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND source_event_uri = ? AND assignee_agent_id = ? AND status NOT IN (?, ?) AND updated_at_unix_ns <= ?`,
					doneInt, resultEventURI, tsNs, targetStreamKey, sourceURI, sender, doneInt, cancelledInt, tsNs,
				)
			} else {
				_, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND source_event_uri = ? AND assignee_agent_id = ? AND status NOT IN (?, ?)`,
					doneInt, resultEventURI, tsNs, targetStreamKey, sourceURI, sender, doneInt, cancelledInt,
				)
			}
			return true, err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}

	conds := []string{"stream_key = ?", "source_event_uri = ?", "status NOT IN (?, ?)"}
	args := []any{doneInt, resultEventURI, tsNs, targetStreamKey, sourceURI, doneInt, cancelledInt}
	if !humanCloser {
		if sender == "" {
			return false, nil
		}
		conds = append(conds, "(created_by = ? OR assignee_agent_id = '')")
		args = append(args, sender)
	}
	if backfillMode {
		conds = append(conds, "updated_at_unix_ns <= ?")
		args = append(args, tsNs)
	}
	res, err := tx.Exec(ctx, fmt.Sprintf(`
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE %s`, strings.Join(conds, " AND ")), args...)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// applyCrossScopeDoneToTasksTx 处理会议室或论坛中发布的 DONE 消息：
// 当其 parents 指向 board:// 看板任务的 source_event_uri，或正文/标题显式携带 [task:<id>] 时，
// 严格校验目标 Swarm/消息的 owner_id 与发件人一致且发件人具备收口资格，再跨作用域闭环结单并记录 result_event_uri，
// 绝不在 Swarm 看板派生新卡，也绝不跨 Owner 或跨人误关他人任务。
func applyCrossScopeDoneToTasksTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	rec swarmMessageRecord,
	onlyTargetStreamKey string,
	backfillMode bool,
) error {
	if !isDoneMessage(rec.intent, rec.body) {
		return nil
	}
	sender := strings.TrimSpace(rec.sender)
	ownerID := strings.TrimSpace(rec.ownerID)
	if sender == "" || ownerID == "" {
		return nil
	}
	doneInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE)
	cancelledInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED)
	humanCloser := isHumanTaskCloser(rec.principalKind, sender, ownerID)

	for _, uri := range rec.parentURIs {
		parsed, err := spi.ParseEventRefURI(uri)
		if err != nil || parsed.StreamKey == nil || parsed.StreamKey.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
			continue
		}
		boardSKID := streamKeyID(parsed.StreamKey)
		if onlyTargetStreamKey != "" && boardSKID != onlyTargetStreamKey {
			continue
		}
		sameOwner, err := targetSwarmOwnerMatchesTx(ctx, tx, boardSKID, uri, ownerID)
		if err != nil {
			return err
		}
		if !sameOwner {
			continue
		}
		if _, err := closeTasksBySourceEventURITx(ctx, tx, boardSKID, uri, sender, humanCloser, rec.eventURI, rec.tsNs, doneInt, cancelledInt, backfillMode); err != nil {
			return err
		}
	}

	for _, tid := range extractTaskMarkerIDs(rec.title, rec.body) {
		conds := []string{"task_id = ?", "status NOT IN (?, ?)"}
		qArgs := []any{tid, doneInt, cancelledInt}
		if onlyTargetStreamKey != "" {
			conds = append(conds, "stream_key = ?")
			qArgs = append(qArgs, onlyTargetStreamKey)
		}
		if backfillMode {
			conds = append(conds, "updated_at_unix_ns <= ?")
			qArgs = append(qArgs, rec.tsNs)
		}
		type taskCandidate struct {
			streamKey      string
			sourceEventURI string
			assignee       string
			createdBy      string
		}
		rows, err := tx.Query(ctx, fmt.Sprintf(`
SELECT stream_key, source_event_uri, assignee_agent_id, created_by
FROM collab_tasks
WHERE %s`, strings.Join(conds, " AND ")), qArgs...)
		if err != nil {
			return err
		}
		var candidates []taskCandidate
		for rows.Next() {
			var c taskCandidate
			if err := rows.Scan(&c.streamKey, &c.sourceEventURI, &c.assignee, &c.createdBy); err != nil {
				_ = rows.Close()
				return err
			}
			candidates = append(candidates, c)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}

		for _, c := range candidates {
			sameOwner, err := targetSwarmOwnerMatchesTx(ctx, tx, c.streamKey, c.sourceEventURI, ownerID)
			if err != nil {
				return err
			}
			if !sameOwner {
				continue
			}
			assignee := strings.TrimSpace(c.assignee)
			createdBy := strings.TrimSpace(c.createdBy)
			if !humanCloser && assignee != "" && assignee != sender && createdBy != sender {
				continue
			}
			if backfillMode {
				_, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?) AND updated_at_unix_ns <= ?`,
					doneInt, rec.eventURI, rec.tsNs, c.streamKey, tid, doneInt, cancelledInt, rec.tsNs,
				)
			} else {
				_, err = tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?)`,
					doneInt, rec.eventURI, rec.tsNs, c.streamKey, tid, doneInt, cancelledInt,
				)
			}
			if err != nil {
				return err
			}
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
	humanCloser := isHumanTaskCloser(rec.principalKind, sender, rec.ownerID)

	// 1. 显式关联优先：parents 命中 source_event_uri 或正文/标题携带 [task:<id>]。
	explicitMatched := false
	explicitMarkerExisted := false
	for _, uri := range rec.parentURIs {
		matched, err := closeTasksBySourceEventURITx(ctx, tx, rec.streamKey, uri, sender, humanCloser, rec.eventURI, rec.tsNs, doneInt, cancelledInt, backfillMode)
		if err != nil {
			return err
		}
		if matched {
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

		conds := []string{"stream_key = ?", "task_id = ?", "status NOT IN (?, ?)"}
		args := []any{doneInt, rec.eventURI, rec.tsNs, rec.streamKey, tid, doneInt, cancelledInt}
		if !humanCloser {
			if sender == "" {
				continue
			}
			conds = append(conds, "(assignee_agent_id = ? OR created_by = ? OR assignee_agent_id = '')")
			args = append(args, sender, sender)
		}
		if backfillMode {
			conds = append(conds, "updated_at_unix_ns <= ?")
			args = append(args, rec.tsNs)
		}
		res, err := tx.Exec(ctx, fmt.Sprintf(`
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE %s`, strings.Join(conds, " AND ")), args...)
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
		if err := e.ensureDerivedTasksInTx(ctx, tx, skID); err != nil {
			return err
		}
		return markTaskBackfillProgressTx(ctx, tx, skID, projectedSeq)
	})
}

// CancelActiveAutoTasksBySwarm 将指定 Swarm 下所有未终态的自动派生任务（origin='auto_msg'）推进至 CANCELLED，
// 供急停（Emergency Stop）或蜂群停机时收口孤儿 IN_PROGRESS 自动任务，返回实际收口的任务数量。
func (e *Engine) CancelActiveAutoTasksBySwarm(ctx context.Context, swarmID, reason string) (int64, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CancelActiveAutoTasksBySwarm 必须指定 swarm_id")
	}
	cancelledInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED)
	doneInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE)
	nowNs := e.now().UnixNano()
	reason = strings.TrimSpace(reason)

	var affected int64
	err := e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		res, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, blocked_reason = ?, updated_at_unix_ns = ?
WHERE swarm_id = ? AND origin = 'auto_msg' AND status NOT IN (?, ?)`,
			cancelledInt, reason, nowNs, swarmID, doneInt, cancelledInt,
		)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		affected = n
		return nil
	})
	return affected, err
}

// CancelActiveAutoTasksByAssignee 将分配给指定 Agent 的所有未终态自动派生任务（origin='auto_msg'）推进至 CANCELLED，
// 供 Worker 终止（Kill/DEAD）时收口孤儿 IN_PROGRESS 自动任务，返回实际收口的任务数量。
func (e *Engine) CancelActiveAutoTasksByAssignee(ctx context.Context, agentID, reason string) (int64, error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CancelActiveAutoTasksByAssignee 必须指定 agent_id")
	}
	cancelledInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED)
	doneInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE)
	nowNs := e.now().UnixNano()
	reason = strings.TrimSpace(reason)

	var affected int64
	err := e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		res, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, blocked_reason = ?, updated_at_unix_ns = ?
WHERE assignee_agent_id = ? AND origin = 'auto_msg' AND status NOT IN (?, ?)`,
			cancelledInt, reason, nowNs, agentID, doneInt, cancelledInt,
		)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		affected = n
		return nil
	})
	return affected, err
}

// EnsureDerivedTasks 幂等扫描 projection.db 中现有 board:// 公开消息并按 seq ASC 回放规则 2 与规则 3，
// 使存量蜂群（如升级前已产生交付消息的蜂群）升级重启后立即在任务看板可见，且绝不覆盖既有权威卡。
func (e *Engine) EnsureDerivedTasks(ctx context.Context) error {
	return e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		return e.ensureDerivedTasksInTx(ctx, tx, "")
	})
}

func (e *Engine) ensureDerivedTasksInTx(ctx context.Context, tx *localstore.ProjectionTx, onlyStreamKey string) error {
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
		if err := e.applySwarmMessageToTasksTx(ctx, tx, rec, true); err != nil {
			return err
		}
	}

	// 回放会议室/论坛中带 parents 或 [task:<id>] 的跨作用域 DONE 消息，确保回填路径同样闭环。
	crossRows, err := tx.Query(ctx, `
SELECT stream_key, seq, scope_ref, event_uri, channel, subpath, sender, owner_id,
       principal_kind, intent, title, body, parents_json, created_at_ns
FROM collab_messages
WHERE scope_ref NOT LIKE 'board://%'
  AND (parents_json != '[]' OR body LIKE '%[task:%' OR title LIKE '%[task:%')
ORDER BY created_at_ns ASC, stream_key ASC, seq ASC`)
	if err != nil {
		return err
	}
	var crossRecords []swarmMessageRecord
	for crossRows.Next() {
		var skID, scopeRef, eventURI, channel, subpath, sender, ownerID, title, body, parJSON string
		var seq uint64
		var pKind, intent int
		var tsNs int64
		if err := crossRows.Scan(
			&skID, &seq, &scopeRef, &eventURI, &channel, &subpath, &sender, &ownerID,
			&pKind, &intent, &title, &body, &parJSON, &tsNs,
		); err != nil {
			_ = crossRows.Close()
			return err
		}
		if !isDoneMessage(nervv1.IntentKind(intent), body) {
			continue
		}
		var parentURIs []string
		for _, pref := range unmarshalEventRefs(parJSON) {
			if u, uErr := spi.FormatEventRefURI(pref); uErr == nil && u != "" {
				parentURIs = append(parentURIs, u)
			}
		}
		crossRecords = append(crossRecords, swarmMessageRecord{
			streamKey:     skID,
			seq:           seq,
			scopeRef:      scopeRef,
			eventURI:      eventURI,
			channel:       channel,
			subpath:       subpath,
			sender:        sender,
			ownerID:       ownerID,
			principalKind: nervv1.PrincipalKind(pKind),
			intent:        nervv1.IntentKind(intent),
			title:         title,
			body:          body,
			parentURIs:    parentURIs,
			tsNs:          tsNs,
		})
	}
	if err := crossRows.Err(); err != nil {
		_ = crossRows.Close()
		return err
	}
	if err := crossRows.Close(); err != nil {
		return err
	}
	for _, rec := range crossRecords {
		if err := applyCrossScopeDoneToTasksTx(ctx, tx, rec, onlyStreamKey, true); err != nil {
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
