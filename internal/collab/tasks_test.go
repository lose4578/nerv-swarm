package collab

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nerv-project/nerv/internal/platform/localstore"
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

func submitSwarmIntentAs(
	t *testing.T,
	eng *Engine,
	sk *nervv1.StreamKey,
	principal *nervv1.Principal,
	opID, channel, subpath string,
	mentions []string,
	parents []*nervv1.EventRef,
	payloadType string,
	payload proto.Message,
) *nervv1.OpResult {
	t.Helper()
	rawPayload, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("编码载荷失败: %v", err)
	}
	targetScope, err := spi.StableStreamTargetScope(sk)
	if err != nil {
		t.Fatalf("StableStreamTargetScope 失败: %v", err)
	}
	opKey := &nervv1.OpKey{
		Issuer:      sk.GetAuthorityId(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: targetScope,
		OpId:        opID,
	}
	if channel == "" {
		channel = "main"
	}
	if subpath == "" {
		subpath = "board.post"
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  "v1",
		TargetStream:     sk,
		OpId:             opID,
		OpKey:            opKey,
		Parents:          parents,
		Principal:        principal,
		AuthorityId:      sk.GetAuthorityId(),
		SubjectSubpath:   subpath,
		From:             principal.GetSubjectId(),
		Channel:          channel,
		ExplicitMentions: mentions,
		PayloadType:      payloadType,
		Payload:          rawPayload,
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

func TestExtractTaskTitle(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "剥离 Markdown 标题与方括号前缀",
			in:   "## [DONE] 审计 auth.go 与权限边界\n详细报告正文",
			want: "审计 auth.go 与权限边界",
		},
		{
			name: "剥离小写 done 与中文冒号",
			in:   "[done]：完成任务看板全自动同步\n第二行",
			want: "完成任务看板全自动同步",
		},
		{
			name: "剥离列表粗体与 task marker",
			in:   "- **[任务发布] 实现后端任务看板 [task:task_abc123]**\n详情",
			want: "实现后端任务看板",
		},
		{
			name: "跳过仅含标签或分隔线的首行",
			in:   "[DONE]\n---\n### 最终交付结论\n明细",
			want: "最终交付结论",
		},
		{
			name: "保留 Markdown 链接文本",
			in:   "[auth.go](file:///auth.go) 权限修复完成",
			want: "[auth.go](file:///auth.go) 权限修复完成",
		},
		{
			name: "仅含标签时兜底返回非空文本",
			in:   "[DONE]",
			want: "[DONE]",
		},
	}
	for _, tc := range cases {
		if got := ExtractTaskTitle(tc.in); got != tc.want {
			t.Fatalf("%s: got=%q want=%q", tc.name, got, tc.want)
		}
	}

	longLine := strings.Repeat("任务同步", 25)
	gotLong := ExtractTaskTitle("# " + longLine)
	if utf8.RuneCountInString(gotLong) != maxTaskTitleRunes || !strings.HasSuffix(gotLong, "…") {
		t.Fatalf("超长标题应截断至 %d 字符并带省略号: len=%d got=%q", maxTaskTitleRunes, utf8.RuneCountInString(gotLong), gotLong)
	}
}

// TestAutoSyncTasksMentionDoneOverrideAndRebuild 验证规则 2 / 规则 3 / UpdateTask 权威覆盖 / RebuildProjection 100% 确定性重建：
// 1. Agent @worker 派单自动派生 auto_msg_<swarm>_<seq>_<worker>；人类发言、携带 [task:<id>]、@自己/@人类不误派生；
// 2. INTENT_KIND_DONE 与 [done] 前缀均自动推进分配给 sender 的最近未终态卡并写入 result_event_uri；
// 3. 无前置任务卡的 Agent DONE 自动派生 auto_done_<swarm>_<seq> 已完成交付卡；
// 4. 人工 UpdateTask 修改派生卡成功落权威事件并优先于自动派生；
// 5. RebuildProjection 删库重建后 100% 位级一致。
func TestAutoSyncTasksMentionDoneOverrideAndRebuild(t *testing.T) {
	ctx := context.Background()
	eng, _ := newTestEngine(t, "hub-auto", nil, nil)
	sk := &nervv1.StreamKey{
		AuthorityId: "hub-auto",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-auto",
		HomeEpoch:   1,
	}

	human := &nervv1.Principal{Issuer: "hub-auto", SubjectId: "human:alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_alice"}
	coord := &nervv1.Principal{Issuer: "hub-auto", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_alice"}
	w1 := &nervv1.Principal{Issuer: "hub-auto", SubjectId: "agent_w1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_alice"}
	w2 := &nervv1.Principal{Issuer: "hub-auto", SubjectId: "agent_w2", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_alice"}
	w3 := &nervv1.Principal{Issuer: "hub-auto", SubjectId: "agent_w3", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_alice"}

	// 1. 人类 @worker 不派生 auto_msg；携带 [task:...] 不派生；Agent 仅 @自己/@人类 不派生。
	if r := submitSwarmIntentAs(t, eng, sk, human, "op-human-msg", "main", "board.post", []string{"agent_w1"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "人类提问不自动派生卡片",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("human post failed: %+v", r)
	}
	if r := submitSwarmIntentAs(t, eng, sk, coord, "op-manual-marker", "main", "board.post", []string{"agent_w1"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "[任务发布] 已有手工卡 [task:task_manual_1]",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("marker post failed: %+v", r)
	}
	if r := submitSwarmIntentAs(t, eng, sk, coord, "op-self-human", "main", "board.post", []string{"agent_coord", "human:alice", "owner_alice"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "向人类同步进度",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("self/human post failed: %+v", r)
	}
	if lr, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-auto"}); err != nil || len(lr.GetTasks()) != 0 {
		t.Fatalf("预期 0 张派生卡，实际 len=%d err=%v", len(lr.GetTasks()), err)
	}

	// 2. Coordinator 在 #backend 频道 @w1、@w2 派活 -> 自动派生 2 张 IN_PROGRESS 任务卡。
	dispRes := submitSwarmIntentAs(t, eng, sk, coord, "op-dispatch", "backend", "board.post", []string{"agent_w1", "agent_w2"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "## [派单] 实现自动任务同步\n请补充单测与迁移逻辑",
	})
	if dispRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("dispatch failed: %+v", dispRes)
	}
	dispRef := dispRes.GetReceipt().GetEventRef()
	dispURI, _ := spi.FormatEventRefURI(dispRef)
	w1TaskID := "auto_msg_sw-auto_" + formatUint(dispRef.GetSeq()) + "_agent_w1"
	w2TaskID := "auto_msg_sw-auto_" + formatUint(dispRef.GetSeq()) + "_agent_w2"

	tW1, err := eng.GetTask(ctx, "sw-auto", w1TaskID)
	if err != nil || tW1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS ||
		tW1.GetAssigneeAgentId() != "agent_w1" || tW1.GetChannel() != "backend" ||
		tW1.GetWorkstream() != "auto" || tW1.GetSourceEventUri() != dispURI || tW1.GetTitle() != "实现自动任务同步" {
		t.Fatalf("w1 派生任务卡不符预期: task=%+v err=%v", tW1, err)
	}
	tW2, err := eng.GetTask(ctx, "sw-auto", w2TaskID)
	if err != nil || tW2.GetAssigneeAgentId() != "agent_w2" || tW2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("w2 派生任务卡不符预期: task=%+v err=%v", tW2, err)
	}

	// 3. w1 发 INTENT_KIND_DONE（且 @coord，不传 parents/[task]）-> 推进 w1TaskID 至 DONE 且不为 coord 建卡；
	//    w2 发 INTENT_KIND_MESSAGE 但正文以 [done] 开头 -> 同样推进 w2TaskID 至 DONE。
	done1Res := submitSwarmIntentAs(t, eng, sk, w1, "op-done-w1", "backend", "board.post", []string{"agent_coord"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "w1 已交付后端同步逻辑",
	})
	done1URI, _ := spi.FormatEventRefURI(done1Res.GetReceipt().GetEventRef())

	done2Res := submitSwarmIntentAs(t, eng, sk, w2, "op-done-w2", "backend", "board.post", []string{"agent_coord"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "[done]：w2 已交付回归测试",
	})
	done2URI, _ := spi.FormatEventRefURI(done2Res.GetReceipt().GetEventRef())

	// 4. w3 无前置卡直接提交 DONE -> 自动派生 auto_done_<swarm>_<seq> 已完成卡；人类发 DONE 不建 auto_done 卡。
	done3Res := submitSwarmIntentAs(t, eng, sk, w3, "op-done-w3", "main", "board.post", []string{"agent_coord"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "### 安全审计报告交付\n全部接口鉴权通过校验",
	})
	done3Ref := done3Res.GetReceipt().GetEventRef()
	done3URI, _ := spi.FormatEventRefURI(done3Ref)
	w3TaskID := "auto_done_sw-auto_" + formatUint(done3Ref.GetSeq())

	if r := submitSwarmIntentAs(t, eng, sk, human, "op-done-human", "main", "board.post", nil, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "人类确认收尾",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("human done failed: %+v", r)
	}

	tW1, _ = eng.GetTask(ctx, "sw-auto", w1TaskID)
	tW2, _ = eng.GetTask(ctx, "sw-auto", w2TaskID)
	tW3, err := eng.GetTask(ctx, "sw-auto", w3TaskID)
	if err != nil {
		t.Fatalf("无前置卡 DONE 应派生 %s: %v", w3TaskID, err)
	}
	if tW1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tW1.GetResultEventUri() != done1URI {
		t.Fatalf("w1 任务未自动推进至 DONE: %+v", tW1)
	}
	if tW2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tW2.GetResultEventUri() != done2URI {
		t.Fatalf("w2 任务未被 [done] 前缀推进至 DONE: %+v", tW2)
	}
	if tW3.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE ||
		tW3.GetAssigneeAgentId() != "agent_w3" ||
		tW3.GetSourceEventUri() != done3URI || tW3.GetResultEventUri() != done3URI ||
		tW3.GetWorkstream() != "deliverable" || tW3.GetTitle() != "安全审计报告交付" {
		t.Fatalf("w3 自动交付卡字段不符: %+v", tW3)
	}

	// 5. 人类调用 UpdateTask 覆盖派生任务卡（权威事件优先级高于自动派生）。
	upd1 := submitSwarmIntentAs(t, eng, sk, human, "op-upd-w1", "main", "task.updated", nil, nil, PayloadTaskUpdated, &nervv1alpha1.UpdateTaskRequest{
		SwarmId:       "sw-auto",
		TaskId:        w1TaskID,
		Title:         "实现自动任务同步（人工复核）",
		Status:        nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED,
		Priority:      nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_URGENT,
		BlockedReason: "补充压测指标",
	})
	if upd1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("UpdateTask 覆盖派生卡 w1 失败: %+v", upd1)
	}
	upd3 := submitSwarmIntentAs(t, eng, sk, human, "op-upd-w3", "main", "task.updated", nil, nil, PayloadTaskUpdated, &nervv1alpha1.UpdateTaskRequest{
		SwarmId:    "sw-auto",
		TaskId:     w3TaskID,
		Title:      "安全审计报告（已归档）",
		Workstream: "security",
	})
	if upd3.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("UpdateTask 覆盖派生交付卡 w3 失败: %+v", upd3)
	}

	beforeResp, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-auto", IncludeCancelled: true})
	if err != nil || len(beforeResp.GetTasks()) != 3 {
		t.Fatalf("预期共 3 张任务卡，实际 len=%d err=%v", len(beforeResp.GetTasks()), err)
	}

	// 6. 间隔数毫秒后执行 RebuildProjection，验证 100% 确定性位级一致！
	time.Sleep(5 * time.Millisecond)
	if err := eng.RebuildProjection(ctx, []*nervv1.StreamKey{sk}); err != nil {
		t.Fatalf("RebuildProjection 失败: %v", err)
	}
	afterResp, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-auto", IncludeCancelled: true})
	if err != nil || len(afterResp.GetTasks()) != len(beforeResp.GetTasks()) {
		t.Fatalf("重建后任务数不一致: got=%d want=%d err=%v", len(afterResp.GetTasks()), len(beforeResp.GetTasks()), err)
	}
	for i := range beforeResp.GetTasks() {
		if !proto.Equal(beforeResp.GetTasks()[i], afterResp.GetTasks()[i]) {
			t.Fatalf("RebuildProjection 后第 %d 张任务不一致:\n重建前: %+v\n重建后: %+v", i, beforeResp.GetTasks()[i], afterResp.GetTasks()[i])
		}
	}
}

// TestLegacyCollabMessagesBackfillAndWarmRestart 验证规则 4：
// 1. 存量 v3 projection.db（仅有历史 collab_messages、collab_tasks 缺派生卡）升级至 v4 并调用 EnsureDerivedTasks 后立即回填；
// 2. 重复调用 EnsureDerivedTasks 严格幂等，绝不重复派生或覆盖已有权威更新；
// 3. 温重启 RecoverStream 在 projectedSeq == tailSeq 时自动从 AuthorityLog 补齐精确 principal_kind 并完成幂等回填，结果与 RebuildProjection 100% 一致。
func TestLegacyCollabMessagesBackfillAndWarmRestart(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	projPath := filepath.Join(tmpDir, "projection.db")

	// 1. 以旧版 v1..v3 迁移初始化存量 projection.db（无 principal_kind / origin 列）。
	legacyMigs := ProjectionMigrations()[:3]
	legacyDB, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       projPath,
		Migrations: legacyMigs,
	})
	if err != nil {
		t.Fatalf("打开旧版 projection.db 失败: %v", err)
	}
	sk := &nervv1.StreamKey{
		AuthorityId: "hub-legacy",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "swarm_799165a6",
		HomeEpoch:   1,
	}
	skID := streamKeyID(sk)
	scopeRef, _ := spi.FormatScopeRef(sk)
	roomSK := &nervv1.StreamKey{
		AuthorityId: "hub-legacy",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "room_1",
		HomeEpoch:   1,
	}
	roomScopeRef, _ := spi.FormatScopeRef(roomSK)

	insertLegacyMsg := func(tx *localstore.ProjectionTx, sKey, sRef string, seq uint64, sender, ownerID string, intent nervv1.IntentKind, body string, mentions []string, tsNs int64) {
		t.Helper()
		mJSON, _ := json.Marshal(mentions)
		uri := sRef + "/" + formatUint(seq)
		if _, err := tx.Exec(ctx, `
INSERT INTO collab_messages (
	stream_key, seq, event_digest, scope_ref, event_uri, channel, subpath, sender,
	issuer, subject_id, owner_id, intent, title, body,
	explicit_mentions_json, resolved_mentions_json, parents_json, basis_json, ref_uris_json,
	round, trace_id, created_at_ns
) VALUES (?, ?, X'01', ?, ?, 'main', 'board.post', ?, 'hub-legacy', ?, ?, ?, '', ?, ?, '[]', '[]', '[]', '[]', 0, '', ?)`,
			sKey, seq, sRef, uri, sender, sender, ownerID, int(intent), body, string(mJSON), tsNs,
		); err != nil {
			t.Fatalf("插入历史消息 #%d 失败: %v", seq, err)
		}
	}

	if err := legacyDB.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		// #1 人类发指令
		insertLegacyMsg(tx, skID, scopeRef, 1, "owner_aws", "owner_aws", nervv1.IntentKind_INTENT_KIND_MESSAGE, "请审查三个模块", []string{"agent_coord"}, 1000)
		// #2 主控 @w1 派活
		insertLegacyMsg(tx, skID, scopeRef, 2, "agent_coord", "owner_aws", nervv1.IntentKind_INTENT_KIND_MESSAGE, "审查后端模块 A", []string{"agent_w1"}, 2000)
		// #15 w1 交付 DONE（推进 #2 派生卡）
		insertLegacyMsg(tx, skID, scopeRef, 15, "agent_w1", "owner_aws", nervv1.IntentKind_INTENT_KIND_DONE, "后端模块 A 审查完成", []string{"agent_coord"}, 15000)
		// #17 w2 无前置卡直接 DONE
		insertLegacyMsg(tx, skID, scopeRef, 17, "agent_w2", "owner_aws", nervv1.IntentKind_INTENT_KIND_DONE, "## 模块 B 安全审计完成\n无问题", []string{"agent_coord"}, 17000)
		// #18 w3 无前置卡直接以 [done] 开头交付
		insertLegacyMsg(tx, skID, scopeRef, 18, "agent_w3", "owner_aws", nervv1.IntentKind_INTENT_KIND_MESSAGE, "[done] 模块 C 性能评估报告\n吞吐达标", []string{"agent_coord"}, 18000)
		// 会议室消息绝不应被回填至 Swarm 任务看板
		insertLegacyMsg(tx, streamKeyID(roomSK), roomScopeRef, 1, "agent_coord", "owner_aws", nervv1.IntentKind_INTENT_KIND_DONE, "会议室发言", []string{"agent_w1"}, 19000)
		// 已有且更新时间晚于历史 DONE 的权威任务卡（不应被回填回退）
		if _, err := tx.Exec(ctx, `
INSERT INTO collab_tasks (
	stream_key, task_id, swarm_id, title, body, status, priority, workstream,
	assignee_agent_id, channel, source_event_uri, result_event_uri, blocked_reason,
	created_by, created_at_unix_ns, updated_at_unix_ns
) VALUES (?, 'task_manual_reopened', 'swarm_799165a6', '人工重开任务', 'body', ?, ?, 'ops', 'agent_w1', 'main', '', '', '', 'owner_aws', 1000, 99999)`,
			skID,
			int32(nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS),
			int32(nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH),
		); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("写入存量测试数据失败: %v", err)
	}
	if err := legacyDB.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. 用新版完整迁移重新打开 projection.db 并执行 EnsureDerivedTasks。
	upgradedDB, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       projPath,
		Migrations: ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("升级打开 projection.db 失败: %v", err)
	}
	t.Cleanup(func() { _ = upgradedDB.Close() })

	al := newMemAuthorityLog()
	eng, err := NewEngine(Config{
		AuthorityID:  "hub-legacy",
		LocalNodeID:  "node-1",
		AuthorityLog: al,
		Projection:   upgradedDB,
		ArtifactDir:  filepath.Join(tmpDir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}
	if err := eng.EnsureDerivedTasks(ctx); err != nil {
		t.Fatalf("EnsureDerivedTasks(1) 失败: %v", err)
	}

	resp1, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "swarm_799165a6", IncludeCancelled: true})
	if err != nil {
		t.Fatalf("ListTasks 失败: %v", err)
	}
	// 期望共 4 张卡：既有 task_manual_reopened + #2/#15 合并卡 + #17 交付卡 + #18 交付卡。
	if len(resp1.GetTasks()) != 4 {
		t.Fatalf("回填后期望 4 张任务卡，实际 %d: %+v", len(resp1.GetTasks()), resp1.GetTasks())
	}

	tW1, err := eng.GetTask(ctx, "swarm_799165a6", "auto_msg_swarm_799165a6_2_agent_w1")
	if err != nil || tW1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE ||
		tW1.GetSourceEventUri() != scopeRef+"/2" || tW1.GetResultEventUri() != scopeRef+"/15" {
		t.Fatalf("回填 w1 任务卡异常: task=%+v err=%v", tW1, err)
	}
	tW2, err := eng.GetTask(ctx, "swarm_799165a6", "auto_done_swarm_799165a6_17")
	if err != nil || tW2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE ||
		tW2.GetTitle() != "模块 B 安全审计完成" || tW2.GetSourceEventUri() != scopeRef+"/17" || tW2.GetResultEventUri() != scopeRef+"/17" {
		t.Fatalf("回填 w2 交付卡异常: task=%+v err=%v", tW2, err)
	}
	tW3, err := eng.GetTask(ctx, "swarm_799165a6", "auto_done_swarm_799165a6_18")
	if err != nil || tW3.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE ||
		tW3.GetTitle() != "模块 C 性能评估报告" || tW3.GetResultEventUri() != scopeRef+"/18" {
		t.Fatalf("回填 w3 交付卡异常: task=%+v err=%v", tW3, err)
	}
	tReopened, err := eng.GetTask(ctx, "swarm_799165a6", "task_manual_reopened")
	if err != nil || tReopened.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("更新时间晚于历史 DONE 的既有权威卡不应被覆盖: task=%+v err=%v", tReopened, err)
	}

	// 再次执行 EnsureDerivedTasks 必须严格幂等。
	if err := eng.EnsureDerivedTasks(ctx); err != nil {
		t.Fatalf("EnsureDerivedTasks(2) 失败: %v", err)
	}
	resp2, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "swarm_799165a6", IncludeCancelled: true})
	if err != nil || len(resp2.GetTasks()) != len(resp1.GetTasks()) {
		t.Fatalf("二次回填应严格幂等: got=%d want=%d err=%v", len(resp2.GetTasks()), len(resp1.GetTasks()), err)
	}
	for i := range resp1.GetTasks() {
		if !proto.Equal(resp1.GetTasks()[i], resp2.GetTasks()[i]) {
			t.Fatalf("二次回填第 %d 张任务不一致", i)
		}
	}

	// 3. 验证温重启 RecoverStream 路径：AuthorityLog 已含人类(subject=alice != owner_alice)与 Agent 事件，
	//    模拟升级前已投影至 tailSeq 但尚未回填 collab_tasks -> RecoverStream 后精确识别 principal_kind 并与 RebuildProjection 位级一致！
	warmDir := t.TempDir()
	warmProj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(warmDir, "projection.db"),
		Migrations: ProjectionMigrations(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = warmProj.Close() })
	warmAL := newMemAuthorityLog()
	warmEng1, err := NewEngine(Config{
		AuthorityID:  "hub-warm",
		LocalNodeID:  "node-1",
		AuthorityLog: warmAL,
		Projection:   warmProj,
		ArtifactDir:  filepath.Join(warmDir, "artifacts"),
	})
	if err != nil {
		t.Fatal(err)
	}
	warmSK := &nervv1.StreamKey{
		AuthorityId: "hub-warm",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-warm",
		HomeEpoch:   1,
	}
	aliceHuman := &nervv1.Principal{Issuer: "hub-warm", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_alice"}
	agentWorker := &nervv1.Principal{Issuer: "hub-warm", SubjectId: "agent_warm_w1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_alice"}
	submitSwarmIntentAs(t, warmEng1, warmSK, aliceHuman, "op-w-1", "main", "board.post", []string{"agent_warm_w1"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "人类 alice 派发普通消息（不应触发 auto_msg）",
	})
	submitSwarmIntentAs(t, warmEng1, warmSK, agentWorker, "op-w-2", "main", "board.post", nil, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "独立交付报告",
	})

	// 抹除 collab_tasks 与 collab_task_backfill 并把 principal_kind 归零，模拟升级前刚打开的既有 projection.db。
	if err := warmProj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM collab_tasks"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "DELETE FROM collab_task_backfill"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "UPDATE collab_messages SET principal_kind = 0")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	warmEng2, err := NewEngine(Config{
		AuthorityID:  "hub-warm",
		LocalNodeID:  "node-1",
		AuthorityLog: warmAL,
		Projection:   warmProj,
		ArtifactDir:  filepath.Join(warmDir, "artifacts"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := warmEng2.RecoverStream(ctx, warmSK, nil); err != nil {
		t.Fatalf("温重启 RecoverStream 失败: %v", err)
	}
	warmBefore, err := warmEng2.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-warm", IncludeCancelled: true})
	if err != nil || len(warmBefore.GetTasks()) != 1 || warmBefore.GetTasks()[0].GetTaskId() != "auto_done_sw-warm_2" {
		t.Fatalf("温重启回填应精确排除人类 alice 并仅回填 1 张 auto_done 卡，实际: %+v err=%v", warmBefore.GetTasks(), err)
	}

	if err := warmEng2.RebuildProjection(ctx, []*nervv1.StreamKey{warmSK}); err != nil {
		t.Fatalf("温重启后 RebuildProjection 失败: %v", err)
	}
	warmAfter, err := warmEng2.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-warm", IncludeCancelled: true})
	if err != nil || len(warmAfter.GetTasks()) != len(warmBefore.GetTasks()) || !proto.Equal(warmBefore.GetTasks()[0], warmAfter.GetTasks()[0]) {
		t.Fatalf("温重启回填结果必须与 RebuildProjection 完全一致:\n温重启: %+v\n重建后: %+v", warmBefore.GetTasks(), warmAfter.GetTasks())
	}
}

func formatUint(v uint64) string {
	return strconv.FormatUint(v, 10)
}
