package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ListTasks 实现 gateway.TaskBoardBackend.ListTasks：从 M3 projection.db collab_tasks 读取结构化任务看板。
func (b *appBackend) ListTasks(
	ctx context.Context,
	_ *nervv1.Principal,
	req *nervv1alpha1.ListTasksRequest,
) (*nervv1alpha1.ListTasksResponse, error) {
	if b.collabEngine == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "CollabEngine 未就绪")
	}
	return b.collabEngine.ListTasks(ctx, req)
}

// PublishTask 实现 gateway.TaskBoardBackend.PublishTask（按 op_key 幂等）：
// 1. 按需原子向目标频道投递结构化 @mention 板面消息唤醒负责人（或默认 Coordinator）；
// 2. 将任务权威事件落盘 Swarm AuthorityLog 并投影进 collab_tasks。
func (b *appBackend) PublishTask(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.PublishTaskRequest,
) (*nervv1alpha1.PublishTaskResponse, error) {
	if b.collabEngine == nil && b.hubCollab == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "CollabEngine 未就绪")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	swarmID := strings.TrimSpace(req.GetSwarmId())
	title := strings.TrimSpace(req.GetTitle())
	if swarmID == "" || title == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PublishTask 必须指定 swarm_id 与 title")
	}

	channel := strings.TrimSpace(req.GetChannel())
	if channel == "" {
		channel = "main"
	}
	priority := req.GetPriority()
	if priority == nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_UNSPECIFIED {
		priority = nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL
	}
	assignee := strings.TrimSpace(req.GetAssigneeAgentId())
	status := nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_OPEN
	if assignee != "" {
		status = nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS
	}

	taskID := deterministicTaskID(req.GetOpKey())
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	scopeRef, err := spi.FormatScopeRef(sk)
	if err != nil {
		return nil, err
	}

	var boardSeq uint64
	var sourceEventURI string
	if req.GetWakeAssignee() {
		var mentions []string
		if assignee != "" {
			mentions = []string{assignee}
		} else if coordID := b.findLiveSwarmCoordinator(ctx, swarmID); coordID != "" {
			mentions = []string{coordID}
		}

		wakeOpKey := proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
		wakeOpKey.OpId = req.GetOpKey().GetOpId() + ":wake_msg"
		wakeResp, err := b.PostMessage(ctx, &nervv1.PostMessageRequest{
			OpKey:            wakeOpKey,
			ScopeRef:         scopeRef,
			Channel:          channel,
			Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Title:            "[任务发布] " + title,
			Body:             formatTaskWakeBody(taskID, title, req.GetBody(), priority, req.GetWorkstream(), assignee),
			ExplicitMentions: mentions,
		})
		if err != nil {
			return nil, err
		}
		if wakeResp.GetResult() == nil || wakeResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			return &nervv1alpha1.PublishTaskResponse{
				Result: wakeResp.GetResult(),
			}, nil
		}
		if ref := wakeResp.GetResult().GetReceipt().GetEventRef(); ref != nil {
			boardSeq = ref.GetSeq()
			sourceEventURI, _ = spi.FormatEventRefURI(ref)
		}
	}

	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, req.GetOpKey())
	}
	task := &nervv1alpha1.SwarmTask{
		TaskId:          taskID,
		SwarmId:         swarmID,
		Title:           title,
		Body:            req.GetBody(),
		Status:          status,
		Priority:        priority,
		Workstream:      strings.TrimSpace(req.GetWorkstream()),
		AssigneeAgentId: assignee,
		Channel:         channel,
		SourceEventUri:  sourceEventURI,
		CreatedBy:       caller.GetSubjectId(),
	}

	res, err := b.submitTaskEvent(
		ctx,
		caller,
		req.GetOpKey(),
		sk,
		"task.published",
		channel,
		collab.PayloadTaskPublished,
		task,
	)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return &nervv1alpha1.PublishTaskResponse{
			Result:   res,
			BoardSeq: boardSeq,
		}, nil
	}

	var saved *nervv1alpha1.SwarmTask
	if b.hubCollab == nil && b.collabEngine != nil {
		if got, gErr := b.collabEngine.GetTask(ctx, swarmID, taskID); gErr == nil {
			saved = got
		}
	}
	if saved == nil {
		saved = task
	}
	return &nervv1alpha1.PublishTaskResponse{
		Task:     saved,
		Result:   res,
		BoardSeq: boardSeq,
	}, nil
}

// UpdateTask 实现 gateway.TaskBoardBackend.UpdateTask：原子提交任务变更权威事件并更新投影卡片。
func (b *appBackend) UpdateTask(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.UpdateTaskRequest,
) (*nervv1alpha1.UpdateTaskResponse, error) {
	if b.collabEngine == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "CollabEngine 未就绪")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	swarmID := strings.TrimSpace(req.GetSwarmId())
	taskID := strings.TrimSpace(req.GetTaskId())
	if swarmID == "" || taskID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateTask 必须指定 swarm_id 与 task_id")
	}

	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, req.GetOpKey())
	}

	payloadReq := proto.Clone(req).(*nervv1alpha1.UpdateTaskRequest)
	payloadReq.OpKey = nil
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		"task.updated",
		caller.GetSubjectId(),
		"",
		"",
		nil,
		nil,
		nil,
		nil,
		nil,
		collab.PayloadTaskUpdated,
		payloadReq,
	)
	if err != nil {
		return nil, err
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return &nervv1alpha1.UpdateTaskResponse{Result: res}, nil
	}
	saved, err := b.collabEngine.GetTask(ctx, swarmID, taskID)
	if err != nil {
		return nil, err
	}
	return &nervv1alpha1.UpdateTaskResponse{
		Task:   saved,
		Result: res,
	}, nil
}

func deterministicTaskID(key *nervv1.OpKey) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x1f%s\x1f%s\x1f%s", key.GetIssuer(), key.GetSubjectId(), key.GetTargetScope(), key.GetOpId())
	return "task_" + hex.EncodeToString(h.Sum(nil)[:6])
}

func formatTaskWakeBody(taskID, title, body string, priority nervv1alpha1.SwarmTaskPriority, workstream, assignee string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[任务发布] %s [task:%s]", title, taskID)
	var meta []string
	if priority != nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_UNSPECIFIED {
		meta = append(meta, "优先级="+strings.TrimPrefix(priority.String(), "SWARM_TASK_PRIORITY_"))
	}
	if ws := strings.TrimSpace(workstream); ws != "" {
		meta = append(meta, "主线="+ws)
	}
	if assignee != "" {
		meta = append(meta, "负责人=@"+assignee)
	}
	if len(meta) > 0 {
		b.WriteString("\n")
		b.WriteString(strings.Join(meta, " | "))
	}
	if trimmed := strings.TrimSpace(body); trimmed != "" {
		b.WriteString("\n\n")
		b.WriteString(trimmed)
	}
	return b.String()
}

// findLiveSwarmCoordinator 查找目标 Swarm 内活跃的 Coordinator AgentID（未指定负责人时默认唤醒）。
func (b *appBackend) findLiveSwarmCoordinator(ctx context.Context, swarmID string) string {
	check := func(ag *nervv1.Agent) bool {
		if ag == nil || ag.GetSwarmId() != swarmID || ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			return false
		}
		return strings.EqualFold(strings.TrimSpace(ag.GetRole()), "coordinator")
	}
	if b.rt != nil && b.rt.Runner != nil {
		if recs, err := b.rt.Runner.ListAgents(ctx); err == nil {
			for _, rec := range recs {
				if rec != nil && check(rec.Agent) {
					return rec.Agent.GetAgentId()
				}
			}
		}
	}
	if b.kvStore() != nil {
		seen := make(map[string]struct{})
		b.mu.RLock()
		for k := range b.agentKeys {
			seen[k] = struct{}{}
		}
		b.mu.RUnlock()
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			seen[k] = struct{}{}
		}
		for k := range seen {
			var ag nervv1.Agent
			if b.getProtoKV(ctx, kvBucketAgents, k, &ag) == nil && check(&ag) {
				return ag.GetAgentId()
			}
		}
	}
	return ""
}

// submitTaskEvent 将任务权威事件提交至本机或远端 Hub 权威流（Worker Node 上联 Hub 时经 hubCollab 直送 Hub）。
func (b *appBackend) submitTaskEvent(
	ctx context.Context,
	caller *nervv1.Principal,
	key *nervv1.OpKey,
	sk *nervv1.StreamKey,
	subpath, channel, payloadType string,
	payloadMsg proto.Message,
) (*nervv1.OpResult, error) {
	if b.hubCollab != nil {
		if caller == nil {
			caller = b.principalFor(ctx, key)
		}
		rawPayload, err := proto.Marshal(payloadMsg)
		if err != nil {
			return nil, err
		}
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: gateway.DefaultProtocolVersion,
			TargetStream:    sk,
			OpId:            key.GetOpId(),
			OpKey:           proto.Clone(key).(*nervv1.OpKey),
			Principal:       caller,
			AuthorityId:     sk.GetAuthorityId(),
			SubjectSubpath:  subpath,
			From:            caller.GetSubjectId(),
			Channel:         channel,
			PayloadType:     payloadType,
			Payload:         rawPayload,
		}
		digest, err := spi.ComputeIntentDigest(env)
		if err != nil {
			return nil, err
		}
		env.IntentDigest = digest
		rawEnv, err := proto.Marshal(env)
		if err != nil {
			return nil, err
		}
		return b.hubCollab.Submit(ctx, &nervv1.SignedIntent{
			ProtocolVersion:   gateway.DefaultProtocolVersion,
			OpKey:             proto.Clone(key).(*nervv1.OpKey),
			IntentDigest:      digest,
			RawEnvelopeBytes:  rawEnv,
			Signer:            caller,
			TargetAuthorityId: sk.GetAuthorityId(),
			SignedAt:          timestamppb.Now(),
		})
	}
	return b.submitToCollab(
		ctx,
		key,
		sk,
		subpath,
		caller.GetSubjectId(),
		"",
		channel,
		nil,
		nil,
		nil,
		nil,
		nil,
		payloadType,
		payloadMsg,
	)
}

// autoPublishSpawnTask 实现规则 1：StartAgent 成功启动且携带非空 initial_task_body 时，
// 按幂等 op_id="auto_spawn:<agentID>"、wake_assignee=false 自动落盘权威 IN_PROGRESS 任务卡。
func (b *appBackend) autoPublishSpawnTask(
	ctx context.Context,
	caller *nervv1.Principal,
	startOpKey *nervv1.OpKey,
	ag *nervv1.Agent,
	body string,
) error {
	body = strings.TrimSpace(body)
	if ag == nil || body == "" || startOpKey == nil {
		return nil
	}
	swarmID := strings.TrimSpace(ag.GetSwarmId())
	agentID := strings.TrimSpace(ag.GetAgentId())
	if swarmID == "" || agentID == "" {
		return nil
	}
	if b.hubCollab == nil && (b.collabEngine == nil || !b.ready.Load()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "CollabEngine 未就绪，无法自动创建初始任务卡")
	}
	title := collab.ExtractTaskTitle(body)
	if title == "" {
		return nil
	}
	workstream := strings.TrimSpace(ag.GetRole())
	if workstream == "" {
		workstream = strings.TrimSpace(ag.GetName())
	}
	autoOpKey := &nervv1.OpKey{
		Issuer:      startOpKey.GetIssuer(),
		SubjectId:   startOpKey.GetSubjectId(),
		TargetScope: fmt.Sprintf("%s/swarm/%s", b.cfg.AuthorityID, swarmID),
		OpId:        "auto_spawn:" + agentID,
	}
	authCtx := ctx
	if caller != nil {
		if _, hasAuth := gateway.AuthFromContext(ctx); !hasAuth {
			authCtx = gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
		}
	}
	resp, err := b.PublishTask(authCtx, caller, &nervv1alpha1.PublishTaskRequest{
		OpKey:           autoOpKey,
		SwarmId:         swarmID,
		Title:           title,
		Body:            body,
		Priority:        nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL,
		Workstream:      workstream,
		AssigneeAgentId: agentID,
		Channel:         "main",
		WakeAssignee:    false,
	})
	if err != nil {
		return err
	}
	if resp == nil || resp.GetResult() == nil || resp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		code := nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
		reason := "autoPublishSpawnTask 未被接受"
		if resp != nil && resp.GetResult() != nil {
			if resp.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				code = resp.GetResult().GetErrorCode()
			}
			if resp.GetResult().GetReason() != "" {
				reason = resp.GetResult().GetReason()
			}
		}
		return spi.NewError(code, "%s", reason)
	}
	return nil
}
