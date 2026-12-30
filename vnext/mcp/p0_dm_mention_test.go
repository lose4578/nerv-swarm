package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestP01BidirectionalDMAndWorkerACL 验证：
// 1. post(to="dm:<peer>") 以规范键 dm:<min>:<max> 落盘，并仅唤醒对方；
// 2. read(channel="dm:<peer>") 与调用者配对并同时兼容规范双段与历史单段行；
// 3. read(channel="dm:<a>:<b>") 允许 Coordinator/人类/参与方直查，拒绝第三人 Worker（ErrUnauthorized）；
// 4. 无过滤 read 与 recall(msg://) 仅隔离第三方 DM，保持公共 #channel 跨区可见；
// 5. wait(channel="dm:<a>:<b>") 同样拦截第三人 Worker 窃听。
func TestP01BidirectionalDMAndWorkerACL(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{waitTimeout: 80 * time.Millisecond})
	ctx := context.Background()

	for _, name := range []string{"alice", "bob", "charlie"} {
		_ = env.store.SaveAgent(ctx, core.AgentInfo{
			ID: "ag-" + name, SwarmID: env.swarmID, Name: name, Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
		})
	}

	// 1. 公共频道消息：第三人 charlie 必须可见。
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("alice"), "post", json.RawMessage(`{
		"to": "#backend",
		"text": "公共后端频道：构建报错求协助"
	}`)); err != nil {
		t.Fatalf("发送公共频道消息失败: %v", err)
	}

	// 2. 双向规范私聊：alice -> bob 与 bob -> alice 共享同一规范键 dm:alice:bob。
	p1Raw, err := env.eng.InvokeTool(ctx, env.workerCall("alice"), "post", json.RawMessage(`{
		"to": "dm:bob",
		"text": "规范私聊1：alice 给 bob"
	}`))
	if err != nil {
		t.Fatalf("alice 发送 dm:bob 失败: %v", err)
	}
	p1 := p1Raw.(map[string]any)
	if p1["channel"] != "dm:alice:bob" || !slices.Equal(p1["mentions"].([]string), []string{"bob"}) {
		t.Fatalf("alice->bob 规范通道或 mentions 异常: %+v", p1)
	}
	dmSeq := p1["seq"].(int64)

	p2Raw, err := env.eng.InvokeTool(ctx, env.workerCall("bob"), "post", json.RawMessage(`{
		"to": "dm:alice",
		"text": "规范私聊2：bob 回复 alice"
	}`))
	if err != nil {
		t.Fatalf("bob 发送 dm:alice 失败: %v", err)
	}
	p2 := p2Raw.(map[string]any)
	if p2["channel"] != "dm:alice:bob" || !slices.Equal(p2["mentions"].([]string), []string{"alice"}) {
		t.Fatalf("bob->alice 规范通道或 mentions 异常: %+v", p2)
	}

	// 参与方直接回复规范双段键 dm:alice:bob 也应自动解析对方并仅唤醒对方。
	p3Raw, err := env.eng.InvokeTool(ctx, env.workerCall("bob"), "post", json.RawMessage(`{
		"to": "dm:alice:bob",
		"text": "规范私聊3：bob 直指双段回复"
	}`))
	if err != nil {
		t.Fatalf("bob 直指 dm:alice:bob 失败: %v", err)
	}
	if p3 := p3Raw.(map[string]any); p3["channel"] != "dm:alice:bob" || !slices.Equal(p3["mentions"].([]string), []string{"alice"}) {
		t.Fatalf("bob 直指 dm:alice:bob 响应异常: %+v", p3)
	}

	// 第三人 charlie 向 dm:alice:bob 发帖必须返回 ErrUnauthorized。
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("charlie"), "post", json.RawMessage(`{
		"to": "dm:alice:bob",
		"text": "越权插话"
	}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("第三人向 dm:alice:bob 发帖期望 ErrUnauthorized，实际: %v", err)
	}

	// 3. 注入历史单向 DM 行（dm:alice from bob、dm:bob from alice），验证单段/双段读兼容双向历史。
	_, _ = env.store.AppendMessage(ctx, core.Message{
		SwarmID: env.swarmID, Channel: "dm:alice", SenderName: "bob", Text: "历史单段 bob->alice",
	})
	_, _ = env.store.AppendMessage(ctx, core.Message{
		SwarmID: env.swarmID, Channel: "dm:bob", SenderName: "alice", Text: "历史单段 alice->bob",
	})

	aliceDM, err := env.eng.InvokeTool(ctx, env.workerCall("alice"), "read", json.RawMessage(`{"channel":"dm:bob"}`))
	if err != nil {
		t.Fatalf("alice read(channel=dm:bob) 失败: %v", err)
	}
	if msgs := aliceDM.(map[string]any)["messages"].([]core.Message); len(msgs) != 5 {
		t.Fatalf("alice 读 dm:bob 应返回全部 5 条双向(规范+历史)消息，实际 %d 条: %+v", len(msgs), msgs)
	}

	bobDM, err := env.eng.InvokeTool(ctx, env.workerCall("bob"), "read", json.RawMessage(`{"channel":"dm:alice:bob"}`))
	if err != nil {
		t.Fatalf("bob read(channel=dm:alice:bob) 失败: %v", err)
	}
	if msgs := bobDM.(map[string]any)["messages"].([]core.Message); len(msgs) != 5 {
		t.Fatalf("bob 读 dm:alice:bob 应返回全部 5 条消息，实际 %d 条", len(msgs))
	}

	// 4. 第三人 Worker charlie：
	//    - 直查 dm:alice:bob -> ErrUnauthorized；
	//    - 无过滤 read -> 可见 #backend 公共频道，但不可见 alice↔bob 私聊；
	//    - recall(msg://<dmSeq>) -> 不得泄漏私聊内容；
	//    - wait(channel="dm:alice:bob") -> ErrUnauthorized。
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("charlie"), "read", json.RawMessage(`{"channel":"dm:alice:bob"}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("charlie 读取 dm:alice:bob 期望 ErrUnauthorized，实际: %v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("charlie"), "wait", json.RawMessage(`{"channel":"dm:alice:bob"}`)); !errors.Is(err, core.ErrUnauthorized) {
		t.Fatalf("charlie wait(channel=dm:alice:bob) 期望 ErrUnauthorized，实际: %v", err)
	}
	if _, err := env.eng.InvokeTool(ctx, env.workerCall("charlie"), "recall", json.RawMessage(fmt.Sprintf(`{"uri":"msg://%d"}`, dmSeq))); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("charlie recall(msg://%d) 不应泄漏他人私聊，期望 ErrNotFound，实际: %v", dmSeq, err)
	}
	charlieAll, err := env.eng.InvokeTool(ctx, env.workerCall("charlie"), "read", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("charlie 无过滤 read 失败: %v", err)
	}
	charlieMsgs := charlieAll.(map[string]any)["messages"].([]core.Message)
	if len(charlieMsgs) != 1 || charlieMsgs[0].Channel != "#backend" {
		t.Fatalf("charlie 无过滤 read 应仅返回公共频道 #backend 并屏蔽第三方 DM，实际: %+v", charlieMsgs)
	}

	// 5. Coordinator 直查双段 dm:alice:bob 与无过滤全量 read 均放行。
	coordDM, err := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"channel":"dm:alice:bob"}`))
	if err != nil {
		t.Fatalf("coordinator 直查 dm:alice:bob 失败: %v", err)
	}
	if msgs := coordDM.(map[string]any)["messages"].([]core.Message); len(msgs) != 5 {
		t.Fatalf("coordinator 读 dm:alice:bob 期望 5 条，实际 %d 条", len(msgs))
	}
	coordAll, err := env.eng.InvokeTool(ctx, env.coordCall(), "read", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("coordinator 全量 read 失败: %v", err)
	}
	if msgs := coordAll.(map[string]any)["messages"].([]core.Message); len(msgs) != 6 {
		t.Fatalf("coordinator 全量 read 期望 6 条，实际 %d 条", len(msgs))
	}
}

// TestP04MentionValidationAndHints 验证分级 @mention 校验：
// - 合法目标涵盖非 killed（含 stopped 可复活）成员、编号组前缀、all、human 与近期发言人类 SenderName；
// - 显式 to="@typo" / to="dm:typo" / killed 成员硬拒并附候选成员名，不误杀 @human；
// - 正文未知 @word 绝不拒发，仅在回包附 unmatched_mentions 与编辑距离 ≤2 的 mention_hints。
func TestP04MentionValidationAndHints(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})
	ctx := context.Background()

	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w1", SwarmID: env.swarmID, Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking,
	})
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w2", SwarmID: env.swarmID, Name: "worker-2", Role: core.AgentRoleWorker, State: core.AgentStateStopped, // 可复活，必须放行
	})
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-dead", SwarmID: env.swarmID, Name: "worker-dead", Role: core.AgentRoleWorker, State: core.AgentStateKilled, // 已永久终止，必须拒绝
	})
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-ver", SwarmID: env.swarmID, Name: "verifier", Role: core.AgentRoleVerifier, State: core.AgentStateWaiting,
	})
	// 写入已终止成员历史发言、debate 系统播报（均不得误认作人类）以及一条真实人类发言。
	_, _ = env.store.AppendMessage(ctx, core.Message{
		SwarmID: env.swarmID, SenderName: "worker-dead", Text: "我曾经发过言但已被 kill",
	})
	_, _ = env.store.AppendMessage(ctx, core.Message{
		SwarmID: env.swarmID, SenderName: "system", ActorID: "system", Text: "异步辩论已完成汇总",
	})
	_, _ = env.store.AppendMessage(ctx, core.Message{
		SwarmID: env.swarmID, SenderName: "ccwang", Text: "人类指令：请优先修复 P0",
	})

	// 1. 合法显式 to 目标全部放行。
	allowedTargets := []string{
		"@worker-1",
		"@worker-2", // stopped 可复活成员
		"@worker",   // 编号组前缀
		"@all",
		"@human",
		"@ccwang", // 近期发言的人类 SenderName
		"dm:worker-2",
		"dm:human",
		"dm:ccwang",
	}
	for _, to := range allowedTargets {
		payload, _ := json.Marshal(map[string]any{"to": to, "text": "合法显式目标测试 " + to})
		raw, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", payload)
		if err != nil {
			t.Fatalf("合法显式目标 %q 不应被拒，实际错误: %v", to, err)
		}
		resp := raw.(map[string]any)
		if _, has := resp["unmatched_mentions"]; has {
			t.Fatalf("合法显式目标 %q 不应返回 unmatched_mentions: %+v", to, resp)
		}
	}

	// 2. 非法显式 to 目标硬拒并返回清晰错误 + 候选列表。
	rejectedTargets := []struct {
		to       string
		wantHint string
	}{
		{"@workr-1", "worker-1"},
		{"dm:verifer", "verifier"},
		{"@worker-dead", "worker-1"},
		{"dm:worker-dead", "worker-1"},
		{"@system", "coordinator"},
		{"dm:system", "coordinator"},
		{"dm:all", "coordinator"},
		{"dm:worker", "worker-1"},
	}
	for _, tc := range rejectedTargets {
		payload, _ := json.Marshal(map[string]any{"to": tc.to, "text": "拼错或非法目标"})
		_, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", payload)
		if !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法显式目标 %q 期望 core.ErrInvalidArgument，实际: %v", tc.to, err)
		}
		if !strings.Contains(err.Error(), tc.wantHint) {
			t.Fatalf("非法显式目标 %q 错误信息缺少预期候选 %q: %v", tc.to, tc.wantHint, err)
		}
		if strings.Contains(err.Error(), "合法候选：") && strings.Contains(strings.Split(err.Error(), "合法候选：")[1], "system") {
			t.Fatalf("system 不得混入合法候选成员列表: %v", err)
		}
	}

	// 3. 正文含代码注解 @Override/@param 与拼错 @workr-1/@verifer：绝不拒发，仅附 unmatched_mentions 与编辑距离 ≤2 的 mention_hints。
	bodyRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{
		"text": "Java 注解 @Override 与 Javadoc @param 讨论，同时请 @workr-1 和 @verifer 顺手看看"
	}`))
	if err != nil {
		t.Fatalf("正文含未知 @word 绝不能拒发，实际错误: %v", err)
	}
	bodyResp := bodyRaw.(map[string]any)
	unmatched, ok := bodyResp["unmatched_mentions"].([]string)
	if !ok || !slices.Equal(unmatched, []string{"override", "param", "workr-1", "verifer"}) {
		t.Fatalf("unmatched_mentions 不匹配: got=%#v", bodyResp["unmatched_mentions"])
	}
	hints, ok := bodyResp["mention_hints"].(map[string][]string)
	if !ok {
		t.Fatalf("期望返回 mention_hints，实际: %#v", bodyResp["mention_hints"])
	}
	if !slices.Contains(hints["workr-1"], "worker-1") {
		t.Fatalf("workr-1 的编辑距离提示应包含 worker-1，实际: %v", hints["workr-1"])
	}
	if !slices.Contains(hints["verifer"], "verifier") {
		t.Fatalf("verifer 的编辑距离提示应包含 verifier，实际: %v", hints["verifer"])
	}
	if _, hasOverride := hints["override"]; hasOverride {
		t.Fatalf("@Override 不应命中任何编辑距离 ≤2 的成员提示: %v", hints)
	}

	// 4. 正文仅含无近邻的代码注解时，返回 unmatched_mentions 但省略空 mention_hints。
	codeRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "post", json.RawMessage(`{
		"text": "检查 @Override 与 @deprecated 注解"
	}`))
	if err != nil {
		t.Fatalf("纯代码注解正文不应拒发: %v", err)
	}
	codeResp := codeRaw.(map[string]any)
	if !slices.Equal(codeResp["unmatched_mentions"].([]string), []string{"override", "deprecated"}) {
		t.Fatalf("纯代码注解 unmatched_mentions 异常: %v", codeResp["unmatched_mentions"])
	}
	if _, hasHints := codeResp["mention_hints"]; hasHints {
		t.Fatalf("无近邻候选时应省略 mention_hints，实际: %v", codeResp["mention_hints"])
	}
}

// TestP01ReadShownUptoPartialVsContiguous 验证 shown_upto 精准剪除契约：
// - channel / seqs / tail / 跳号 since > prevSeen 的局部读仅回调 OnMemberSeqsSeen，绝不推高全局游标；
// - 仅无过滤连续前扫（channel=="" && len(seqs)==0 && tail==0 && since <= prevSeen）才回调 OnMemberCursorAdvance。
func TestP01ReadShownUptoPartialVsContiguous(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("初始化 MemoryBus 失败: %v", err)
	}

	var (
		mu       sync.Mutex
		advances []int64
		seenSets [][]int64
	)
	eng, err := mcp.NewEngine(mcp.Config{
		Store: store,
		Bus:   bus,
		OnMemberCursorAdvance: func(_, agentName string, seq int64) {
			if agentName != "worker-1" {
				return
			}
			mu.Lock()
			advances = append(advances, seq)
			mu.Unlock()
		},
		OnMemberSeqsSeen: func(_, agentName string, seqs []int64) {
			if agentName != "worker-1" {
				return
			}
			mu.Lock()
			seenSets = append(seenSets, slices.Clone(seqs))
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("初始化 Engine 失败: %v", err)
	}
	defer eng.Close()

	workDir := t.TempDir()
	startRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		Role:    mcp.RolePreSwarm,
		WorkDir: workDir,
	}, "nerv", json.RawMessage(`{"action":"start","title":"shown_upto精确剪除测试"}`))
	if err != nil {
		t.Fatalf("启动蜂群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w1", SwarmID: swarmID, Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
	})
	coordCall := mcp.CallContext{SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator, AgentRole: core.AgentRoleCoordinator, WorkDir: workDir}
	w1Call := mcp.CallContext{SwarmID: swarmID, AgentName: "worker-1", Role: mcp.RoleWorker, AgentRole: core.AgentRoleWorker, WorkDir: workDir}

	// 写入 5 条消息：#1主板, #2主板, #3(#design), #4主板, #5(#design)。
	posts := []string{
		`{"text":"主板消息 1"}`,
		`{"text":"主板消息 2"}`,
		`{"to":"#design","text":"设计频道消息 3"}`,
		`{"text":"主板消息 4"}`,
		`{"to":"#design","text":"设计频道消息 5"}`,
	}
	for _, p := range posts {
		if _, err := eng.InvokeTool(ctx, coordCall, "post", json.RawMessage(p)); err != nil {
			t.Fatalf("发帖失败: %v", err)
		}
	}

	// 1. 频道过滤读 channel="#design" -> 仅标记 [3, 5]，绝不推高全局游标。
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"channel":"#design"}`)); err != nil {
		t.Fatalf("频道过滤 read 失败: %v", err)
	}
	// 2. 定点 seqs=[4] -> 仅标记 [4]，绝不推高全局游标。
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"seqs":[4]}`)); err != nil {
		t.Fatalf("seqs 局部 read 失败: %v", err)
	}
	// 3. tail=2 -> 仅标记 [4, 5]，绝不推高全局游标。
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"tail":2}`)); err != nil {
		t.Fatalf("tail 局部 read 失败: %v", err)
	}
	// 4. 跳号 since=3（当前 prevSeen 仍为 0）-> 仅标记 [4, 5]，绝不推高全局游标吞掉 #1/#2。
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"since":3}`)); err != nil {
		t.Fatalf("跳号 since 局部 read 失败: %v", err)
	}

	mu.Lock()
	if len(advances) != 0 {
		mu.Unlock()
		t.Fatalf("局部读严禁触发 OnMemberCursorAdvance，实际: %v", advances)
	}
	wantSeenSets := [][]int64{{3, 5}, {4}, {4, 5}, {4, 5}}
	if len(seenSets) != len(wantSeenSets) {
		mu.Unlock()
		t.Fatalf("OnMemberSeqsSeen 调用次数异常: got=%v want=%v", seenSets, wantSeenSets)
	}
	for i := range wantSeenSets {
		if !slices.Equal(seenSets[i], wantSeenSets[i]) {
			mu.Unlock()
			t.Fatalf("第 %d 次 OnMemberSeqsSeen 不匹配: got=%v want=%v", i+1, seenSets[i], wantSeenSets[i])
		}
	}
	mu.Unlock()

	// 5. 无过滤连续前扫：since=0, limit=2 -> 推进到 2；紧接着 since=2 -> 推进到 5。
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"since":0,"limit":2}`)); err != nil {
		t.Fatalf("连续前扫 1 失败: %v", err)
	}
	if _, err := eng.InvokeTool(ctx, w1Call, "read", json.RawMessage(`{"since":2}`)); err != nil {
		t.Fatalf("连续前扫 2 失败: %v", err)
	}

	mu.Lock()
	gotAdv := slices.Clone(advances)
	mu.Unlock()
	if !slices.Equal(gotAdv, []int64{2, 5}) {
		t.Fatalf("连续前扫应准确推进连续游标 [2 5]，实际: %v", gotAdv)
	}
}
