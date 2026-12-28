package collab

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	// PayloadTaskPublished 为 Swarm 结构化任务创建的权威事件类型（载荷为 nerv.v1alpha1.SwarmTask）。
	PayloadTaskPublished = "nerv.v1alpha1.TaskPublishedEvent"
	// PayloadTaskUpdated 为 Swarm 结构化任务更新的权威事件类型（载荷为 nerv.v1alpha1.UpdateTaskRequest）。
	PayloadTaskUpdated = "nerv.v1alpha1.TaskUpdatedEvent"

	metaCommittedAtNs = "committed_at_ns"
)

var taskMarkerPattern = regexp.MustCompile(`\[task:([A-Za-z0-9._-]+)\]`)

func stampCommittedAtMeta(env *nervv1.CanonicalEnvelope, nowNs int64) {
	if env == nil {
		return
	}
	if env.Meta == nil {
		env.Meta = make(map[string]string)
	}
	if strings.TrimSpace(env.Meta[metaCommittedAtNs]) == "" {
		env.Meta[metaCommittedAtNs] = strconv.FormatInt(nowNs, 10)
	}
}

func committedAtNsOf(env *nervv1.CanonicalEnvelope, fallback int64) int64 {
	if env != nil && env.Meta != nil {
		if raw := strings.TrimSpace(env.Meta[metaCommittedAtNs]); raw != "" {
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v > 0 {
				return v
			}
		}
	}
	return fallback
}

func (e *Engine) decideTaskPublishedLocked(env *nervv1.CanonicalEnvelope) ([]*nervv1.CanonicalEnvelope, nervv1.ErrorCode, string, error) {
	sk := env.GetTargetStream()
	if sk == nil || sk.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "任务事件仅允许提交至 Swarm 权威流", nil
	}
	task := &nervv1alpha1.SwarmTask{}
	if err := unmarshalPayload(env.GetPayload(), task); err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SwarmTask 载荷失败", nil
	}
	task.TaskId = strings.TrimSpace(task.GetTaskId())
	task.SwarmId = strings.TrimSpace(task.GetSwarmId())
	if task.SwarmId == "" {
		task.SwarmId = sk.GetScopeId()
	}
	if task.TaskId == "" || strings.TrimSpace(task.GetTitle()) == "" {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "任务 task_id 与 title 均不能为空", nil
	}
	if task.SwarmId != sk.GetScopeId() {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "任务 swarm_id 与目标权威流不一致", nil
	}
	skID := streamKeyID(sk)
	if e.tasks[skID] != nil && e.tasks[skID][task.TaskId] {
		return nil, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED, "任务已存在: " + task.TaskId, nil
	}

	if strings.TrimSpace(task.GetChannel()) == "" {
		task.Channel = "main"
	}
	if task.GetPriority() == nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_UNSPECIFIED {
		task.Priority = nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL
	}
	if task.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_UNSPECIFIED {
		if strings.TrimSpace(task.GetAssigneeAgentId()) != "" {
			task.Status = nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS
		} else {
			task.Status = nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_OPEN
		}
	}
	nowNs := e.now().UnixNano()
	if task.GetCreatedAtUnixNs() <= 0 {
		task.CreatedAtUnixNs = nowNs
	}
	if task.GetUpdatedAtUnixNs() <= 0 {
		task.UpdatedAtUnixNs = task.CreatedAtUnixNs
	}
	if strings.TrimSpace(task.GetCreatedBy()) == "" && env.GetPrincipal() != nil {
		task.CreatedBy = env.GetPrincipal().GetSubjectId()
	}

	encoded, err := proto.Marshal(task)
	if err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
	}
	decided := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	decided.Payload = encoded
	stampCommittedAtMeta(decided, task.UpdatedAtUnixNs)
	return []*nervv1.CanonicalEnvelope{decided}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil
}

func (e *Engine) decideTaskUpdatedLocked(env *nervv1.CanonicalEnvelope) ([]*nervv1.CanonicalEnvelope, nervv1.ErrorCode, string, error) {
	sk := env.GetTargetStream()
	if sk == nil || sk.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "任务更新仅允许提交至 Swarm 权威流", nil
	}
	upd := &nervv1alpha1.UpdateTaskRequest{}
	if err := unmarshalPayload(env.GetPayload(), upd); err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 UpdateTaskRequest 载荷失败", nil
	}
	taskID := strings.TrimSpace(upd.GetTaskId())
	if taskID == "" {
		return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateTask 必须指定 task_id", nil
	}
	skID := streamKeyID(sk)
	if e.tasks[skID] == nil || !e.tasks[skID][taskID] {
		return nil, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "任务不存在: " + taskID, nil
	}

	decided := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	stampCommittedAtMeta(decided, e.now().UnixNano())
	return []*nervv1.CanonicalEnvelope{decided}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil
}

func (e *Engine) foldTaskMemoryLocked(ev *nervv1.CanonicalEnvelope) {
	if ev == nil || ev.GetRef() == nil || ev.GetRef().GetStreamKey() == nil {
		return
	}
	if ev.GetPayloadType() != PayloadTaskPublished {
		return
	}
	task := &nervv1alpha1.SwarmTask{}
	if unmarshalPayload(ev.GetPayload(), task) != nil || strings.TrimSpace(task.GetTaskId()) == "" {
		return
	}
	skID := streamKeyID(ev.GetRef().GetStreamKey())
	if e.tasks[skID] == nil {
		e.tasks[skID] = make(map[string]bool)
	}
	e.tasks[skID][strings.TrimSpace(task.GetTaskId())] = true
}

func projectTaskPublishedTx(ctx context.Context, tx *localstore.ProjectionTx, skID string, ev *nervv1.CanonicalEnvelope, fallbackNs int64) error {
	task := &nervv1alpha1.SwarmTask{}
	if err := unmarshalPayload(ev.GetPayload(), task); err != nil {
		return err
	}
	createdNs := task.GetCreatedAtUnixNs()
	if createdNs <= 0 {
		createdNs = committedAtNsOf(ev, fallbackNs)
	}
	updatedNs := task.GetUpdatedAtUnixNs()
	if updatedNs <= 0 {
		updatedNs = createdNs
	}
	channel := strings.TrimSpace(task.GetChannel())
	if channel == "" {
		channel = "main"
	}
	_, err := tx.Exec(ctx, `
INSERT OR REPLACE INTO collab_tasks (
	stream_key, task_id, swarm_id, title, body, status, priority, workstream,
	assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
	created_by, created_at_unix_ns, updated_at_unix_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		skID, strings.TrimSpace(task.GetTaskId()), strings.TrimSpace(task.GetSwarmId()),
		task.GetTitle(), task.GetBody(), int32(task.GetStatus()), int32(task.GetPriority()),
		task.GetWorkstream(), strings.TrimSpace(task.GetAssigneeAgentId()), channel,
		strings.TrimSpace(task.GetSourceEventUri()), strings.TrimSpace(task.GetResultEventUri()),
		task.GetBlockedReason(), task.GetCreatedBy(), createdNs, updatedNs,
	)
	return err
}

func projectTaskUpdatedTx(ctx context.Context, tx *localstore.ProjectionTx, skID string, ev *nervv1.CanonicalEnvelope, fallbackNs int64) error {
	upd := &nervv1alpha1.UpdateTaskRequest{}
	if err := unmarshalPayload(ev.GetPayload(), upd); err != nil {
		return err
	}
	taskID := strings.TrimSpace(upd.GetTaskId())
	if taskID == "" {
		return nil
	}

	var sets []string
	var args []any
	if upd.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_UNSPECIFIED {
		sets = append(sets, "status = ?")
		args = append(args, int32(upd.GetStatus()))
		// 脱离 BLOCKED 且未显式提供新阻塞原因时自动清空 blocked_reason。
		if upd.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED && strings.TrimSpace(upd.GetBlockedReason()) == "" {
			sets = append(sets, "blocked_reason = ''")
		}
	}
	if upd.GetPriority() != nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_UNSPECIFIED {
		sets = append(sets, "priority = ?")
		args = append(args, int32(upd.GetPriority()))
	}
	if ws := strings.TrimSpace(upd.GetWorkstream()); ws != "" {
		sets = append(sets, "workstream = ?")
		args = append(args, ws)
	}
	if upd.GetClearAssignee() {
		sets = append(sets, "assignee_agent_id = ''")
	} else if assignee := strings.TrimSpace(upd.GetAssigneeAgentId()); assignee != "" {
		sets = append(sets, "assignee_agent_id = ?")
		args = append(args, assignee)
	}
	if title := strings.TrimSpace(upd.GetTitle()); title != "" {
		sets = append(sets, "title = ?")
		args = append(args, title)
	}
	if upd.GetBody() != "" {
		sets = append(sets, "body = ?")
		args = append(args, upd.GetBody())
	}
	if resURI := strings.TrimSpace(upd.GetResultEventUri()); resURI != "" {
		sets = append(sets, "result_event_uri = ?")
		args = append(args, resURI)
	}
	if br := strings.TrimSpace(upd.GetBlockedReason()); br != "" {
		sets = append(sets, "blocked_reason = ?")
		args = append(args, br)
	}
	sets = append(sets, "updated_at_unix_ns = ?")
	args = append(args, committedAtNsOf(ev, fallbackNs))
	args = append(args, skID, taskID)

	query := fmt.Sprintf("UPDATE collab_tasks SET %s WHERE stream_key = ? AND task_id = ?", strings.Join(sets, ", "))
	_, err := tx.Exec(ctx, query, args...)
	return err
}

// applyDoneMessageToTasksTx 在收到 INTENT_KIND_DONE 公开消息时，自动匹配 parents 关联的 source_event_uri
// 或正文/标题显式携带的 [task:<task_id>]，关联 result_event_uri 并将非终态任务推进至 DONE。
func applyDoneMessageToTasksTx(
	ctx context.Context,
	tx *localstore.ProjectionTx,
	skID, eventURI string,
	ev *nervv1.CanonicalEnvelope,
	msg *nervv1.MessagePostedEvent,
	fallbackNs int64,
) error {
	if msg == nil || msg.GetIntent() != nervv1.IntentKind_INTENT_KIND_DONE {
		return nil
	}
	parentURIs := make([]string, 0, len(ev.GetParents()))
	for _, p := range ev.GetParents() {
		if u, err := spi.FormatEventRefURI(p); err == nil && u != "" {
			parentURIs = append(parentURIs, u)
		}
	}
	taskIDs := extractTaskMarkerIDs(msg.GetTitle(), msg.GetBody())
	if len(parentURIs) == 0 && len(taskIDs) == 0 {
		return nil
	}

	ts := committedAtNsOf(ev, fallbackNs)
	doneInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE)
	cancelledInt := int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED)

	for _, uri := range parentURIs {
		if _, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND source_event_uri = ? AND status NOT IN (?, ?)`,
			doneInt, eventURI, ts, skID, uri, doneInt, cancelledInt,
		); err != nil {
			return err
		}
	}
	for _, tid := range taskIDs {
		if _, err := tx.Exec(ctx, `
UPDATE collab_tasks
SET status = ?, result_event_uri = ?, blocked_reason = '', updated_at_unix_ns = ?
WHERE stream_key = ? AND task_id = ? AND status NOT IN (?, ?)`,
			doneInt, eventURI, ts, skID, tid, doneInt, cancelledInt,
		); err != nil {
			return err
		}
	}
	return nil
}

func extractTaskMarkerIDs(texts ...string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, text := range texts {
		for _, m := range taskMarkerPattern.FindAllStringSubmatch(text, -1) {
			if len(m) < 2 {
				continue
			}
			id := strings.TrimSpace(m[1])
			if id == "" {
				continue
			}
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				out = append(out, id)
			}
		}
	}
	return out
}

// ListTasks 从 projection.db collab_tasks 查询指定 Swarm 的结构化任务列表（支持状态/负责人/取消项筛选）。
func (e *Engine) ListTasks(ctx context.Context, req *nervv1alpha1.ListTasksRequest) (*nervv1alpha1.ListTasksResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSwarmId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListTasks 必须指定 swarm_id")
	}
	sk := &nervv1.StreamKey{
		AuthorityId: e.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     strings.TrimSpace(req.GetSwarmId()),
		HomeEpoch:   1,
	}
	skID := streamKeyID(sk)

	conds := []string{"stream_key = ?"}
	args := []any{skID}
	if sf := req.GetStatusFilter(); sf != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_UNSPECIFIED {
		conds = append(conds, "status = ?")
		args = append(args, int32(sf))
	} else if !req.GetIncludeCancelled() {
		conds = append(conds, "status != ?")
		args = append(args, int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED))
	}
	if assignee := strings.TrimSpace(req.GetAssigneeAgentId()); assignee != "" {
		conds = append(conds, "assignee_agent_id = ?")
		args = append(args, assignee)
	}

	query := fmt.Sprintf(`
SELECT task_id, swarm_id, title, body, status, priority, workstream,
       assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
       created_by, created_at_unix_ns, updated_at_unix_ns
FROM collab_tasks
WHERE %s
ORDER BY updated_at_unix_ns DESC, task_id ASC`, strings.Join(conds, " AND "))

	rows, err := e.cfg.Projection.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []*nervv1alpha1.SwarmTask
	for rows.Next() {
		t, err := scanSwarmTask(rows.Scan)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &nervv1alpha1.ListTasksResponse{Tasks: tasks}, nil
}

// GetTask 从 projection.db collab_tasks 按 (swarm_id, task_id) 精确读取单张任务卡片。
func (e *Engine) GetTask(ctx context.Context, swarmID, taskID string) (*nervv1alpha1.SwarmTask, error) {
	swarmID = strings.TrimSpace(swarmID)
	taskID = strings.TrimSpace(taskID)
	if swarmID == "" || taskID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_id 与 task_id 不能为空")
	}
	sk := &nervv1.StreamKey{
		AuthorityId: e.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	row := e.cfg.Projection.QueryRow(ctx, `
SELECT task_id, swarm_id, title, body, status, priority, workstream,
       assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
       created_by, created_at_unix_ns, updated_at_unix_ns
FROM collab_tasks
WHERE stream_key = ? AND task_id = ?`, streamKeyID(sk), taskID)
	task, err := scanSwarmTask(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "任务不存在: %s", taskID)
	}
	return task, err
}

func scanSwarmTask(scan func(dest ...any) error) (*nervv1alpha1.SwarmTask, error) {
	var t nervv1alpha1.SwarmTask
	var statusInt, prioInt int32
	if err := scan(
		&t.TaskId, &t.SwarmId, &t.Title, &t.Body, &statusInt, &prioInt, &t.Workstream,
		&t.AssigneeAgentId, &t.Channel, &t.SourceEventUri, &t.ResultEventUri, &t.BlockedReason,
		&t.CreatedBy, &t.CreatedAtUnixNs, &t.UpdatedAtUnixNs,
	); err != nil {
		return nil, err
	}
	t.Status = nervv1alpha1.SwarmTaskStatus(statusInt)
	t.Priority = nervv1alpha1.SwarmTaskPriority(prioInt)
	return &t, nil
}

// ListAgentBoardPosts 查询指定 Agent 最近发表的公开看板/频道消息（按时间升序返回，供 AgentActivityService 聚合与离线兜底）。
func (e *Engine) ListAgentBoardPosts(ctx context.Context, swarmID, agentID string, limit int) ([]*nervv1.BoardMessage, error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var conds []string
	var args []any
	if sid := strings.TrimSpace(swarmID); sid != "" {
		sk := &nervv1.StreamKey{
			AuthorityId: e.cfg.AuthorityID,
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     sid,
			HomeEpoch:   1,
		}
		conds = append(conds, "stream_key = ?")
		args = append(args, streamKeyID(sk))
	}
	conds = append(conds, "(sender = ? OR subject_id = ?)")
	args = append(args, agentID, agentID)

	query := fmt.Sprintf(`
SELECT seq, event_digest, scope_ref, event_uri, channel, sender, issuer, subject_id, owner_id,
       intent, title, body, explicit_mentions_json, resolved_mentions_json, parents_json, basis_json, ref_uris_json, round, created_at_ns
FROM collab_messages
WHERE %s
ORDER BY created_at_ns DESC, seq DESC
LIMIT ?`, strings.Join(conds, " AND "))
	args = append(args, limit)

	rows, err := e.cfg.Projection.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*nervv1.BoardMessage
	for rows.Next() {
		var sk *nervv1.StreamKey
		if sid := strings.TrimSpace(swarmID); sid != "" {
			sk = &nervv1.StreamKey{
				AuthorityId: e.cfg.AuthorityID,
				ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
				ScopeId:     sid,
				HomeEpoch:   1,
			}
		}
		m, err := scanBoardMessage(rows, sk)
		if err != nil {
			return nil, err
		}
		if m.GetRef() != nil && m.GetRef().GetStreamKey() == nil && m.GetScopeRef() != "" {
			if parsed, pErr := spi.ParseScopeRef(m.GetScopeRef()); pErr == nil {
				m.Ref.StreamKey = parsed.StreamKey
			}
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Reverse(out)
	return out, nil
}
