package collab

import (
	"context"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

func submitTaskIntent(t *testing.T, eng *Engine, sk *nervv1.StreamKey, opID, payloadType string, payload proto.Message, parents []*nervv1.EventRef) *nervv1.OpResult {
	t.Helper()
	rawPayload, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("编码载荷失败: %v", err)
	}
	targetScope, err := spi.StableStreamTargetScope(sk)
	if err != nil {
		t.Fatalf("StableStreamTargetScope 失败: %v", err)
	}
	principal := &nervv1.Principal{
		Issuer:    sk.GetAuthorityId(),
		SubjectId: "human:alice",
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   "owner_alice",
	}
	opKey := &nervv1.OpKey{
		Issuer:      sk.GetAuthorityId(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: targetScope,
		OpId:        opID,
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		TargetStream:    sk,
		OpId:            opID,
		OpKey:           opKey,
		Parents:         parents,
		Principal:       principal,
		AuthorityId:     sk.GetAuthorityId(),
		SubjectSubpath:  "task.board",
		From:            principal.GetSubjectId(),
		Channel:         "main",
		PayloadType:     payloadType,
		Payload:         rawPayload,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		t.Fatalf("ComputeIntentDigest 失败: %v", err)
	}
	env.IntentDigest = digest
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal envelope 失败: %v", err)
	}
	res, err := eng.Submit(context.Background(), &nervv1.SignedIntent{
		ProtocolVersion:   "v1",
		OpKey:             opKey,
		IntentDigest:      digest,
		RawEnvelopeBytes:  rawEnv,
		Signer:            principal,
		TargetAuthorityId: sk.GetAuthorityId(),
	})
	if err != nil {
		t.Fatalf("Submit(%s) 失败: %v", opID, err)
	}
	return res
}

// TestTaskBoardAuthoritativeEventsAutoDoneAndRebuildProjection 验证：
// 1. TaskPublishedEvent / TaskUpdatedEvent 经 AuthorityLog 定序落盘并投影进 collab_tasks；
// 2. INTENT_KIND_DONE 消息经 parents 关联 source_event_uri 或正文 [task:<id>] 自动推进非终态任务至 DONE 并关联 result_event_uri，且不覆写已 CANCELLED 任务；
// 3. RebuildProjection 删库重放后 collab_tasks 100% 确定性位级一致！
func TestTaskBoardAuthoritativeEventsAutoDoneAndRebuildProjection(t *testing.T) {
	ctx := context.Background()
	eng, _ := newTestEngine(t, "hub-a", nil, nil)

	sk := &nervv1.StreamKey{
		AuthorityId: "hub-a",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-tasks",
		HomeEpoch:   1,
	}

	// 1. 先发一条任务发布板面消息作为 source_event_uri
	postRes := submitTaskIntent(t, eng, sk, "op-src-msg", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:  "[任务发布] 补齐活动持久化",
		Body:   "请实现 runtime_agent_activities",
	}, nil)
	if postRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发布源消息失败: %+v", postRes)
	}
	srcRef := postRes.GetReceipt().GetEventRef()
	srcURI, err := spi.FormatEventRefURI(srcRef)
	if err != nil {
		t.Fatal(err)
	}

	// 2. 创建 3 张任务卡：t1（通过 parents 关联自动 DONE）、t2（通过 [task:t2] 自动 DONE）、t3（手动 CANCELLED 不应被 DONE 覆写）
	pub1 := submitTaskIntent(t, eng, sk, "op-pub-1", PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t1",
		SwarmId:         "sw-tasks",
		Title:           "补齐活动持久化",
		Body:            "SQLite 有界保留 500 条",
		Priority:        nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH,
		Workstream:      "activity",
		AssigneeAgentId: "ag-w1",
		SourceEventUri:  srcURI,
	}, nil)
	if pub1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建任务 t1 失败: %+v", pub1)
	}
	// 同 OpKey 幂等重放必须返回同一回执不报错
	pub1Replay := submitTaskIntent(t, eng, sk, "op-pub-1", PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t1",
		SwarmId:         "sw-tasks",
		Title:           "补齐活动持久化",
		Body:            "SQLite 有界保留 500 条",
		Priority:        nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH,
		Workstream:      "activity",
		AssigneeAgentId: "ag-w1",
		SourceEventUri:  srcURI,
	}, nil)
	if pub1Replay.GetReceipt().GetEventRef().GetSeq() != pub1.GetReceipt().GetEventRef().GetSeq() {
		t.Fatalf("同 OpKey 幂等重放应返回同一序号: got=%d want=%d", pub1Replay.GetReceipt().GetEventRef().GetSeq(), pub1.GetReceipt().GetEventRef().GetSeq())
	}

	if r := submitTaskIntent(t, eng, sk, "op-pub-2", PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:  "t2",
		SwarmId: "sw-tasks",
		Title:   "验证 task marker 自动完成",
	}, nil); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建任务 t2 失败: %+v", r)
	}

	if r := submitTaskIntent(t, eng, sk, "op-pub-3", PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t3",
		SwarmId:         "sw-tasks",
		Title:           "已取消任务不应被 DONE 覆盖",
		AssigneeAgentId: "ag-w2",
	}, nil); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建任务 t3 失败: %+v", r)
	}

	// 3. 更新 t3：先设 BLOCKED 带原因，再切 CANCELLED 并清空负责人
	if r := submitTaskIntent(t, eng, sk, "op-upd-3a", PayloadTaskUpdated, &nervv1alpha1.UpdateTaskRequest{
		SwarmId:       "sw-tasks",
		TaskId:        "t3",
		Status:        nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED,
		BlockedReason: "等待上游方案",
	}, nil); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("更新 t3 为 BLOCKED 失败: %+v", r)
	}
	if r := submitTaskIntent(t, eng, sk, "op-upd-3b", PayloadTaskUpdated, &nervv1alpha1.UpdateTaskRequest{
		SwarmId:       "sw-tasks",
		TaskId:        "t3",
		Status:        nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED,
		ClearAssignee: true,
		Priority:      nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_LOW,
	}, nil); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("更新 t3 为 CANCELLED 失败: %+v", r)
	}

	// 4. 发送 INTENT_KIND_DONE 消息：同时经 parents 命中 t1、经 [task:t2] 命中 t2、经 [task:t3] 测试终态保护
	doneRes := submitTaskIntent(t, eng, sk, "op-done-msg", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "交付完成 [task:t2] [task:t3]",
	}, []*nervv1.EventRef{srcRef})
	if doneRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交 DONE 消息失败: %+v", doneRes)
	}
	doneURI, _ := spi.FormatEventRefURI(doneRes.GetReceipt().GetEventRef())

	// 校验 ListTasks 默认隐藏 CANCELLED，include_cancelled=true 返回全部 3 条
	activeResp, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-tasks"})
	if err != nil || len(activeResp.GetTasks()) != 2 {
		t.Fatalf("默认 ListTasks 应返回 2 条非取消任务: len=%d err=%v", len(activeResp.GetTasks()), err)
	}

	beforeAll, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-tasks", IncludeCancelled: true})
	if err != nil || len(beforeAll.GetTasks()) != 3 {
		t.Fatalf("全量 ListTasks 应返回 3 条: len=%d err=%v", len(beforeAll.GetTasks()), err)
	}

	t1, _ := eng.GetTask(ctx, "sw-tasks", "t1")
	t2, _ := eng.GetTask(ctx, "sw-tasks", "t2")
	t3, _ := eng.GetTask(ctx, "sw-tasks", "t3")
	if t1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || t1.GetResultEventUri() != doneURI {
		t.Fatalf("t1 应经 parents 关联自动推进为 DONE 并写入 result_event_uri: %+v", t1)
	}
	if t2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || t2.GetResultEventUri() != doneURI {
		t.Fatalf("t2 应经 [task:t2] 自动推进为 DONE 并写入 result_event_uri: %+v", t2)
	}
	if t3.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED || t3.GetAssigneeAgentId() != "" || t3.GetBlockedReason() != "" || t3.GetResultEventUri() != "" {
		t.Fatalf("已 CANCELLED 的 t3 应保持终态且清空负责人与阻塞原因: %+v", t3)
	}

	// 5. 一键删库重建 projection.db -> 必须 100% 确定性一致！
	if err := eng.RebuildProjection(ctx, []*nervv1.StreamKey{sk}); err != nil {
		t.Fatalf("RebuildProjection 失败: %v", err)
	}
	afterAll, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-tasks", IncludeCancelled: true})
	if err != nil {
		t.Fatalf("重建后 ListTasks 失败: %v", err)
	}
	if len(afterAll.GetTasks()) != len(beforeAll.GetTasks()) {
		t.Fatalf("重建后任务数不一致: got=%d want=%d", len(afterAll.GetTasks()), len(beforeAll.GetTasks()))
	}
	for i := range beforeAll.GetTasks() {
		if !proto.Equal(beforeAll.GetTasks()[i], afterAll.GetTasks()[i]) {
			t.Fatalf("RebuildProjection 后第 %d 张任务不一致:\n重建前: %+v\n重建后: %+v", i, beforeAll.GetTasks()[i], afterAll.GetTasks()[i])
		}
	}
}
