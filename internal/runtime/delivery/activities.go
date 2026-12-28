package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// MaxAgentActivities 单个 Agent 在 local-state.db 中有界保留的最近活动条数上限。
	MaxAgentActivities = 2000
	// DefaultActivityListLimit ListAgentActivities 未传 limit 时的默认返回条数。
	DefaultActivityListLimit = 100
	// activityDeltaFlushThreshold 流式增量（token_delta / reasoning_delta / pty_viewport）单段聚合刷盘阈值。
	activityDeltaFlushThreshold = 8 * 1024
	maxActivityTitleBytes       = 256
	maxActivitySummaryBytes     = 1024
	maxActivityDetailBytes      = 16 * 1024
	// CallActivitySourceRefPrefix 为同一工具/命令调用在 running -> 终态间就地合并的统一 SourceRef 前缀。
	CallActivitySourceRefPrefix = "call:"
)

type agentActivityAgg struct {
	turnID               string
	recordedDispatchTask bool
	reasoningBuf         strings.Builder
	reasoningAt          time.Time
	outputBuf            strings.Builder
	outputAt             time.Time
	ptyBuf               strings.Builder
	ptyAt                time.Time
}

// SurfaceChunkKindFromString 将文本口径 chunk_kind 映射为标准化 SurfaceChunkKind 枚举。
func SurfaceChunkKindFromString(s string) nervv1alpha1.SurfaceChunkKind {
	switch strings.TrimSpace(s) {
	case "token_delta":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOKEN_DELTA
	case "reasoning_delta":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_REASONING_DELTA
	case "tool_diff":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_DIFF
	case "pty_viewport":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_PTY_VIEWPORT
	case "transient_gap":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TRANSIENT_GAP
	case "tool_call":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_CALL
	case "tool_result":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_RESULT
	case "turn_event":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TURN_EVENT
	case "error":
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_ERROR
	default:
		return nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_UNSPECIFIED
	}
}

// RecordActivity 向指定 Agent 的有界活动表追加单条或多条结构化活动记录（自动按 MaxAgentActivities 上限淘汰最旧记录；
// 携带 call:<id> 的同调用活动若已存在 running 记录则就地合并更新）。
func (r *Runner) RecordActivity(ctx context.Context, agentID string, items ...*nervv1alpha1.AgentActivityItem) error {
	if agentID == "" || len(items) == 0 {
		return nil
	}
	nowNs := r.now().UnixNano()
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return appendActivitiesTx(ctx, tx, agentID, items, nowNs)
	})
}

// RecordBoardPostActivity 在 Agent 成功发布公开板面消息（MCP board_post 或回合自动回板）后记入一条 BOARD_POST 活动。
func (r *Runner) RecordBoardPostActivity(ctx context.Context, agentID, turnID, channel, body, sourceRef string) {
	if agentID == "" {
		return
	}
	if turnID == "" {
		r.turnMu.RLock()
		if st := r.turnStates[agentID]; st != nil {
			turnID = st.activeTurnID
		}
		r.turnMu.RUnlock()
	}
	title := "公开发言"
	if ch := strings.TrimSpace(channel); ch != "" && ch != "main" {
		title = "公开发言 #" + ch
	}
	trimmed := strings.TrimSpace(body)
	_ = r.RecordActivity(ctx, agentID, &nervv1alpha1.AgentActivityItem{
		AgentId:         agentID,
		TurnId:          turnID,
		Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST,
		Title:           title,
		Summary:         truncateActivityUTF8(singleLineActivity(trimmed), 240),
		Detail:          trimmed,
		Status:          "ok",
		SourceRef:       strings.TrimSpace(sourceRef),
		CreatedAtUnixNs: r.now().UnixNano(),
	})
}

// ListAgentActivities 从节点 local-state.db 查询指定 Agent 的结构化活动历史（若为空则尝试从 holder ring/*.seg 冷启动回捞）。
func (r *Runner) ListAgentActivities(
	ctx context.Context,
	agentID string,
	afterSeq uint64,
	limit uint32,
	turnID string,
) (items []*nervv1alpha1.AgentActivityItem, latestSeq uint64, hasMore bool, source string, err error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return nil, 0, false, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 不能为空")
	}
	rec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return nil, 0, false, "", err
	}

	source = "node_store"
	if afterSeq == 0 {
		// 若该 Agent 尚未有任何活动持久化（如老版本升级后遗留的存活/已停 holder），尝试一次性从 ring/*.seg 冷启动回捞。
		if n, bErr := r.BackfillActivitiesFromHolderRing(ctx, rec, ""); bErr == nil && n > 0 {
			source = "holder_ring"
		}
	}

	lim := int(limit)
	if lim <= 0 {
		lim = DefaultActivityListLimit
	}
	if lim > MaxAgentActivities {
		lim = MaxAgentActivities
	}
	turnID = strings.TrimSpace(turnID)

	err = r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		row, qErr := tx.QueryRow(ctx,
			"SELECT COALESCE(MAX(activity_seq), 0) FROM runtime_agent_activities WHERE agent_id = ?",
			agentID,
		)
		if qErr != nil {
			return qErr
		}
		if sErr := row.Scan(&latestSeq); sErr != nil {
			return sErr
		}

		var conds []string
		var args []any
		conds = append(conds, "agent_id = ?")
		args = append(args, agentID)
		if turnID != "" {
			conds = append(conds, "turn_id = ?")
			args = append(args, turnID)
		}
		orderDir := "DESC"
		if afterSeq > 0 {
			conds = append(conds, "activity_seq > ?")
			args = append(args, afterSeq)
			orderDir = "ASC"
		}
		query := fmt.Sprintf(`
SELECT activity_seq, agent_id, turn_id, kind, title, summary, detail, status, source_ref, created_at_unix_ns
FROM runtime_agent_activities
WHERE %s
ORDER BY activity_seq %s
LIMIT ?`, strings.Join(conds, " AND "), orderDir)
		args = append(args, lim+1)

		rows, rErr := tx.Query(ctx, query, args...)
		if rErr != nil {
			return rErr
		}
		defer rows.Close()

		for rows.Next() {
			var it nervv1alpha1.AgentActivityItem
			var kindInt int32
			if sErr := rows.Scan(
				&it.ActivitySeq, &it.AgentId, &it.TurnId, &kindInt,
				&it.Title, &it.Summary, &it.Detail, &it.Status, &it.SourceRef, &it.CreatedAtUnixNs,
			); sErr != nil {
				return sErr
			}
			it.Kind = nervv1alpha1.AgentActivityKind(kindInt)
			items = append(items, &it)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, 0, false, "", err
	}

	if len(items) > lim {
		hasMore = true
		items = items[:lim]
	}
	if afterSeq == 0 {
		// 最近窗口按 DESC 取出，返回前反转为严格时间升序（activity_seq ASC）。
		slices.Reverse(items)
	}
	return items, latestSeq, hasMore, source, nil
}

func appendActivitiesTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, items []*nervv1alpha1.AgentActivityItem, fallbackNowNs int64) error {
	if agentID == "" || len(items) == 0 {
		return nil
	}
	var maxSeq uint64
	row, err := tx.QueryRow(ctx,
		"SELECT COALESCE(MAX(activity_seq), 0) FROM runtime_agent_activities WHERE agent_id = ?",
		agentID,
	)
	if err != nil {
		return err
	}
	if err := row.Scan(&maxSeq); err != nil {
		return err
	}

	nextSeq := maxSeq
	for _, it := range items {
		if it == nil || it.GetKind() == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_UNSPECIFIED {
			continue
		}
		ts := it.GetCreatedAtUnixNs()
		if ts <= 0 {
			ts = fallbackNowNs
		}
		turnID := strings.TrimSpace(it.GetTurnId())
		title := truncateActivityUTF8(strings.TrimSpace(it.GetTitle()), maxActivityTitleBytes)
		summary := truncateActivityUTF8(strings.TrimSpace(it.GetSummary()), maxActivitySummaryBytes)
		detail := truncateActivityUTF8(strings.TrimSpace(it.GetDetail()), maxActivityDetailBytes)
		status := strings.TrimSpace(it.GetStatus())
		if status == "" {
			status = "ok"
		}
		sourceRef := strings.TrimSpace(it.GetSourceRef())

		// 同一 call:<id> 已有 running 记录时，后续更新或终态记录就地合并更新而非追加重复行。
		if isMergeableCallActivity(it.GetKind(), sourceRef) {
			merged, mErr := mergeRunningCallActivityTx(ctx, tx, agentID, sourceRef, turnID, it.GetKind(), title, summary, detail, status)
			if mErr != nil {
				return mErr
			}
			if merged {
				continue
			}
		}

		nextSeq++
		if _, err := tx.Exec(ctx, `
INSERT INTO runtime_agent_activities (
	agent_id, activity_seq, turn_id, kind, title, summary, detail, status, source_ref, created_at_unix_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			agentID, nextSeq, turnID, int32(it.GetKind()),
			title, summary, detail, status, sourceRef, ts,
		); err != nil {
			return err
		}
	}

	// 单语句有界淘汰：仅保留最新 MaxAgentActivities 条（activity_seq < 第 MaxAgentActivities 新记录即删除）。
	_, err = tx.Exec(ctx, `
DELETE FROM runtime_agent_activities
WHERE agent_id = ? AND activity_seq < (
	SELECT activity_seq FROM runtime_agent_activities
	WHERE agent_id = ?
	ORDER BY activity_seq DESC
	LIMIT 1 OFFSET ?
)`, agentID, agentID, MaxAgentActivities-1)
	return err
}

func formatCallSourceRef(callID string) string {
	id := strings.TrimSpace(callID)
	if id == "" {
		return ""
	}
	if strings.HasPrefix(id, CallActivitySourceRefPrefix) {
		return id
	}
	return CallActivitySourceRefPrefix + id
}

func isMergeableCallActivity(kind nervv1alpha1.AgentActivityKind, sourceRef string) bool {
	if !strings.HasPrefix(sourceRef, CallActivitySourceRefPrefix) || len(sourceRef) <= len(CallActivitySourceRefPrefix) {
		return false
	}
	switch kind {
	case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
		nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
		nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
		nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE:
		return true
	default:
		return false
	}
}

func mergeRunningCallActivityTx(
	ctx context.Context,
	tx *localstore.ScopedTx,
	agentID, sourceRef, turnID string,
	kind nervv1alpha1.AgentActivityKind,
	title, summary, detail, status string,
) (bool, error) {
	row, err := tx.QueryRow(ctx, `
SELECT activity_seq, turn_id, title, summary, detail
FROM runtime_agent_activities
WHERE agent_id = ? AND source_ref = ? AND status = 'running'
  AND kind IN (?, ?, ?, ?)
ORDER BY activity_seq DESC
LIMIT 1`,
		agentID, sourceRef,
		int32(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL),
		int32(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT),
		int32(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND),
		int32(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE),
	)
	if err != nil {
		return false, err
	}
	var seq uint64
	var prevTurnID, prevTitle, prevSummary, prevDetail string
	if err := row.Scan(&seq, &prevTurnID, &prevTitle, &prevSummary, &prevDetail); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	if turnID == "" {
		turnID = prevTurnID
	}
	if title == "" {
		title = prevTitle
	}
	if summary == "" {
		summary = prevSummary
	}
	if detail == "" {
		detail = prevDetail
	}
	if _, err := tx.Exec(ctx, `
UPDATE runtime_agent_activities
SET turn_id = ?, kind = ?, title = ?, summary = ?, detail = ?, status = ?
WHERE agent_id = ? AND activity_seq = ?`,
		turnID, int32(kind), title, summary, detail, status, agentID, seq,
	); err != nil {
		return false, err
	}
	return true, nil
}

func (r *Runner) ensureActivityAggLocked(agentID string) *agentActivityAgg {
	agg := r.actAgg[agentID]
	if agg == nil {
		agg = &agentActivityAgg{}
		r.actAgg[agentID] = agg
	}
	return agg
}

func (r *Runner) takeBufferedActivitiesLocked(agentID string, flushReasoning, flushPty, flushOutput bool) []*nervv1alpha1.AgentActivityItem {
	agg := r.actAgg[agentID]
	if agg == nil {
		return nil
	}
	var out []*nervv1alpha1.AgentActivityItem
	if flushReasoning && agg.reasoningBuf.Len() > 0 {
		txt := strings.TrimSpace(agg.reasoningBuf.String())
		ts := agg.reasoningAt
		agg.reasoningBuf.Reset()
		agg.reasoningAt = time.Time{}
		if txt != "" {
			if ts.IsZero() {
				ts = r.now()
			}
			out = append(out, &nervv1alpha1.AgentActivityItem{
				AgentId:         agentID,
				TurnId:          agg.turnID,
				Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING,
				Title:           "思考推理",
				Summary:         truncateActivityUTF8(singleLineActivity(txt), 240),
				Detail:          txt,
				Status:          "ok",
				CreatedAtUnixNs: ts.UnixNano(),
			})
		}
	}
	if flushPty && agg.ptyBuf.Len() > 0 {
		txt := strings.TrimSpace(agg.ptyBuf.String())
		ts := agg.ptyAt
		agg.ptyBuf.Reset()
		agg.ptyAt = time.Time{}
		if txt != "" {
			if ts.IsZero() {
				ts = r.now()
			}
			out = append(out, &nervv1alpha1.AgentActivityItem{
				AgentId:         agentID,
				TurnId:          agg.turnID,
				Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
				Title:           "终端输出",
				Summary:         truncateActivityUTF8(singleLineActivity(txt), 240),
				Detail:          txt,
				Status:          "ok",
				CreatedAtUnixNs: ts.UnixNano(),
			})
		}
	}
	if flushOutput && agg.outputBuf.Len() > 0 {
		txt := strings.TrimSpace(agg.outputBuf.String())
		ts := agg.outputAt
		agg.outputBuf.Reset()
		agg.outputAt = time.Time{}
		if txt != "" {
			if ts.IsZero() {
				ts = r.now()
			}
			out = append(out, &nervv1alpha1.AgentActivityItem{
				AgentId:         agentID,
				TurnId:          agg.turnID,
				Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT,
				Title:           "助手输出",
				Summary:         truncateActivityUTF8(singleLineActivity(txt), 240),
				Detail:          txt,
				Status:          "ok",
				CreatedAtUnixNs: ts.UnixNano(),
			})
		}
	}
	return out
}

// flushAndRecordActivities 刷出内存聚合段并与附加离散活动条目同事务落库，保证时间线严格有序。
func (r *Runner) flushAndRecordActivities(ctx context.Context, agentID string, extra ...*nervv1alpha1.AgentActivityItem) {
	if agentID == "" {
		return
	}
	r.actMu.Lock()
	flushed := r.takeBufferedActivitiesLocked(agentID, true, true, true)
	r.actMu.Unlock()
	if len(flushed) == 0 && len(extra) == 0 {
		return
	}
	all := append(flushed, extra...)
	_ = r.RecordActivity(ctx, agentID, all...)
}

// recordDispatchTaskActivity 在向驱动 SubmitTurn 派发任务批次时记录一条 TASK_RECEIVED 活动。
func (r *Runner) recordDispatchTaskActivity(ctx context.Context, agentID string, target turnTarget, frame *nervv1.DeliveryFrame) {
	if agentID == "" || frame == nil {
		return
	}
	raw := strings.TrimSpace(string(frame.GetPayload()))
	if raw == "" {
		return
	}
	clean := stripNervMessageHeader(raw)
	title := "收到任务"
	if from := strings.TrimSpace(target.triggerFrom); from != "" {
		title = "收到任务 (" + from + ")"
	}
	sourceRef := strings.TrimSpace(frame.GetEventUri())
	if sourceRef == "" {
		sourceRef = strings.TrimSpace(target.scopeRef)
	}

	r.actMu.Lock()
	agg := r.ensureActivityAggLocked(agentID)
	agg.recordedDispatchTask = true
	r.actMu.Unlock()

	_ = r.RecordActivity(ctx, agentID, &nervv1alpha1.AgentActivityItem{
		AgentId:         agentID,
		Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED,
		Title:           title,
		Summary:         truncateActivityUTF8(singleLineActivity(clean), 240),
		Detail:          clean,
		Status:          "ok",
		SourceRef:       sourceRef,
		CreatedAtUnixNs: r.now().UnixNano(),
	})
}

// recordSurfaceChunkActivity 消费驱动发射的 FactSurfaceChunk：
// 流式增量（token_delta/reasoning_delta/pty_viewport）走零 SQLite 内存段聚合，
// 离散结构化事件（tool_call/tool_result/command/file_change/error）刷出前序段后落盘。
func (r *Runner) recordSurfaceChunkActivity(ctx context.Context, agentID string, fact spi.DriverFact) {
	if agentID == "" {
		return
	}
	ts := fact.ObservedAt
	if ts.IsZero() {
		ts = r.now()
	}
	turnID := strings.TrimSpace(string(fact.TurnID))
	kind := strings.TrimSpace(fact.SurfaceChunkKind)

	r.actMu.Lock()
	agg := r.ensureActivityAggLocked(agentID)
	if turnID != "" {
		agg.turnID = turnID
	} else {
		turnID = agg.turnID
	}

	// 1. 优先处理驱动已提取的结构化 Activity 元数据
	if fact.Activity != nil && fact.Activity.Kind != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_UNSPECIFIED {
		// 实时运行期 SubmitTurn 已记录 TASK_RECEIVED 时，跳过同回合 Codex userMessage 重复记录。
		if fact.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED && agg.recordedDispatchTask {
			agg.recordedDispatchTask = false
			r.actMu.Unlock()
			return
		}
		detail := fact.Activity.Detail
		flushPty := true
		if fact.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND && fact.Activity.Status != "running" {
			// 命令完成事件已带完整输出或可直接吸纳内存 ptyBuf，避免重复写两条命令记录。
			if strings.TrimSpace(detail) == "" && agg.ptyBuf.Len() > 0 {
				detail = strings.TrimSpace(agg.ptyBuf.String())
			}
			agg.ptyBuf.Reset()
			agg.ptyAt = time.Time{}
			flushPty = false
		}
		flushed := r.takeBufferedActivitiesLocked(agentID, true, flushPty, true)
		r.actMu.Unlock()

		item := &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			TurnId:          turnID,
			Kind:            fact.Activity.Kind,
			Title:           fact.Activity.Title,
			Summary:         fact.Activity.Summary,
			Detail:          detail,
			Status:          fact.Activity.Status,
			SourceRef:       fact.Activity.SourceRef,
			CreatedAtUnixNs: ts.UnixNano(),
		}
		_ = r.RecordActivity(ctx, agentID, append(flushed, item)...)
		return
	}

	// 2. 流式增量按阶段聚合，严禁将单字符 delta 直接写入 SQLite 冲爆 500 条上限。
	switch kind {
	case "token_delta":
		txt := extractAssistantChunkText(fact.SurfacePayload)
		if txt == "" {
			r.actMu.Unlock()
			return
		}
		flushed := r.takeBufferedActivitiesLocked(agentID, true, true, false)
		if agg.outputAt.IsZero() {
			agg.outputAt = ts
		}
		appendBoundedUTF8(&agg.outputBuf, txt, maxActivityDetailBytes)
		if agg.outputBuf.Len() >= activityDeltaFlushThreshold {
			flushed = append(flushed, r.takeBufferedActivitiesLocked(agentID, false, false, true)...)
		}
		r.actMu.Unlock()
		if len(flushed) > 0 {
			_ = r.RecordActivity(ctx, agentID, flushed...)
		}
		return

	case "reasoning_delta":
		txt := string(fact.SurfacePayload)
		if txt == "" {
			r.actMu.Unlock()
			return
		}
		flushed := r.takeBufferedActivitiesLocked(agentID, false, true, true)
		if agg.reasoningAt.IsZero() {
			agg.reasoningAt = ts
		}
		appendBoundedUTF8(&agg.reasoningBuf, txt, maxActivityDetailBytes)
		if agg.reasoningBuf.Len() >= activityDeltaFlushThreshold {
			flushed = append(flushed, r.takeBufferedActivitiesLocked(agentID, true, false, false)...)
		}
		r.actMu.Unlock()
		if len(flushed) > 0 {
			_ = r.RecordActivity(ctx, agentID, flushed...)
		}
		return

	case "pty_viewport":
		txt := string(fact.SurfacePayload)
		if txt == "" {
			r.actMu.Unlock()
			return
		}
		flushed := r.takeBufferedActivitiesLocked(agentID, true, false, true)
		if agg.ptyAt.IsZero() {
			agg.ptyAt = ts
		}
		appendBoundedUTF8(&agg.ptyBuf, txt, maxActivityDetailBytes)
		if agg.ptyBuf.Len() >= activityDeltaFlushThreshold {
			flushed = append(flushed, r.takeBufferedActivitiesLocked(agentID, false, true, false)...)
		}
		r.actMu.Unlock()
		if len(flushed) > 0 {
			_ = r.RecordActivity(ctx, agentID, flushed...)
		}
		return
	}

	// 3. 未附带 Activity 元数据的离散块（如 SDK emit_surface / 场景驱动）自动映射为标准化活动记录。
	item := synthesizeActivityFromChunk(agentID, turnID, kind, fact.SurfacePayload, ts)
	if item == nil {
		r.actMu.Unlock()
		return
	}
	flushed := r.takeBufferedActivitiesLocked(agentID, true, true, true)
	r.actMu.Unlock()
	_ = r.RecordActivity(ctx, agentID, append(flushed, item)...)
}

func synthesizeActivityFromChunk(agentID, turnID, chunkKind string, payload []byte, ts time.Time) *nervv1alpha1.AgentActivityItem {
	raw := strings.TrimSpace(string(payload))
	if raw == "" {
		return nil
	}
	var actKind nervv1alpha1.AgentActivityKind
	title := ""
	status := "ok"
	switch chunkKind {
	case "tool_call":
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
		title = "工具调用"
		status = "running"
	case "tool_result":
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
		title = "工具结果"
	case "tool_diff":
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE
		title = "文件变更"
	case "error":
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR
		title = "执行错误"
		status = "error"
	case "turn_event":
		actKind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START
		title = "回合事件"
	default:
		return nil
	}

	summary := truncateActivityUTF8(singleLineActivity(raw), 240)
	sourceRef := ""
	// 若 payload 是规范 JSON 对象，尝试提取 tool / command / title / summary / call_id 以提高可读性与合并能力。
	if strings.HasPrefix(raw, "{") {
		var obj struct {
			Tool       string `json:"tool"`
			Command    string `json:"command"`
			Title      string `json:"title"`
			Summary    string `json:"summary"`
			Status     string `json:"status"`
			CallID     string `json:"call_id"`
			ToolCallID string `json:"tool_call_id"`
			ToolUseID  string `json:"tool_use_id"`
		}
		if json.Unmarshal(payload, &obj) == nil {
			if obj.Tool != "" {
				title = obj.Tool
			} else if obj.Command != "" {
				title = truncateActivityUTF8(obj.Command, 120)
			} else if obj.Title != "" {
				title = obj.Title
			}
			if obj.Summary != "" {
				summary = obj.Summary
			}
			if obj.Status != "" {
				status = obj.Status
			}
			if obj.CallID != "" {
				sourceRef = formatCallSourceRef(obj.CallID)
			} else if obj.ToolCallID != "" {
				sourceRef = formatCallSourceRef(obj.ToolCallID)
			} else if obj.ToolUseID != "" {
				sourceRef = formatCallSourceRef(obj.ToolUseID)
			}
		}
	}
	return &nervv1alpha1.AgentActivityItem{
		AgentId:         agentID,
		TurnId:          turnID,
		Kind:            actKind,
		Title:           title,
		Summary:         summary,
		Detail:          raw,
		Status:          status,
		SourceRef:       sourceRef,
		CreatedAtUnixNs: ts.UnixNano(),
	}
}

func stripNervMessageHeader(s string) string {
	trimmed := strings.TrimSpace(s)
	// 兼容与 Turn-0 [nerv.role_card ...] 合批投递场景，仅提取最后一个 [nerv.message ...] 后的真实任务正文。
	if idx := strings.LastIndex(trimmed, "[nerv.message "); idx >= 0 {
		if _, rest, ok := strings.Cut(trimmed[idx:], "\n"); ok {
			return strings.TrimSpace(rest)
		}
	}
	return trimmed
}

func singleLineActivity(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncateActivityUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
