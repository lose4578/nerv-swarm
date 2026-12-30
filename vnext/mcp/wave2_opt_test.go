package mcp_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestWave2DMNoThirdPartyWakeAndNegationMentions 验证：
// 1. 私聊通道 dm:<peer> 仅唤醒目标 <peer>，正文提及第三人或 @all 绝不误唤醒；
// 2. 非私聊通道复用否定语境感知 ExtractMentions，跳过「勿抄送 @coordinator / don't cc @w2」，正常唤醒有效点名。
func TestWave2DMNoThirdPartyWakeAndNegationMentions(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{waitTimeout: 80 * time.Millisecond})
	ctx := context.Background()
	for _, name := range []string{"w1", "w2", "w3"} {
		_ = env.store.SaveAgent(ctx, core.AgentInfo{
			ID: "ag-" + name, SwarmID: env.swarmID, Name: name, Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
		})
	}

	// 在 dm:w1 中故意提及 @w2、@coordinator 与 @all。
	raw, err := env.eng.InvokeTool(ctx, env.workerCall("w3"), "post", json.RawMessage(`{
		"to": "dm:w1",
		"text": "私聊同步：请帮我看一下 @w2 和 @coordinator 以及 @all 之前讨论的方案"
	}`))
	if err != nil {
		t.Fatalf("私聊 post 失败: %v", err)
	}
	resp := raw.(map[string]any)
	mentions := resp["mentions"].([]string)
	if !slices.Equal(mentions, []string{"w1"}) {
		t.Fatalf("dm:w1 必须仅唤醒 w1，绝不能把正文第三人纳入 mentions，实际: %v", mentions)
	}
	if resp["channel"] != "dm:w1:w3" {
		t.Fatalf("期望规范双向私聊通道 channel=dm:w1:w3，实际 %v", resp["channel"])
	}

	// w2 阻塞 wait 不应被 dm:w1 唤醒，应返回 quiet。
	w2WaitRaw, err := env.eng.InvokeTool(ctx, env.workerCall("w2"), "wait", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("w2 wait 失败: %v", err)
	}
	if w2WaitRaw.(map[string]any)["status"] != "quiet" {
		t.Fatalf("第三人 w2 不应被 dm:w1 唤醒，实际: %v", w2WaitRaw)
	}

	// w1 应立即被 dm:w1 唤醒。
	w1WaitRaw, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "wait", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("w1 wait 失败: %v", err)
	}
	if w1WaitRaw.(map[string]any)["status"] != "events" {
		t.Fatalf("目标私聊对象 w1 应立即收到事件，实际: %v", w1WaitRaw)
	}

	// 公共频道：否定语境不误唤醒，真实点名正常唤醒。
	pubRaw, err := env.eng.InvokeTool(ctx, env.workerCall("w1"), "post", json.RawMessage(`{
		"text": "已完成接口适配，勿抄送 @coordinator，don't cc @w3，请 @w2 复核测试"
	}`))
	if err != nil {
		t.Fatalf("公共频道 post 失败: %v", err)
	}
	pubMentions := pubRaw.(map[string]any)["mentions"].([]string)
	if !slices.Equal(pubMentions, []string{"w2"}) {
		t.Fatalf("公共频道应过滤否定语境仅保留 @w2，实际: %v", pubMentions)
	}
}

// TestWave2PostDoneCallbackAndPureObjectiveResponse 验证 post(done=true) 保持纯客观回包（零 hint 说教）
// 并准确触发 OnAgentDone(swarmID, agentName) 回调。
func TestWave2PostDoneCallbackAndPureObjectiveResponse(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	runner := newFakeRunner()

	var (
		mu       sync.Mutex
		doneCall []string
	)
	eng, err := mcp.NewEngine(mcp.Config{
		Store:  store,
		Runner: runner,
		Bus:    bus,
		OnAgentDone: func(swarmID, agentName string) {
			mu.Lock()
			doneCall = append(doneCall, swarmID+"/"+agentName)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	startRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
		WorkDir:   t.TempDir(),
	}, "nerv", json.RawMessage(`{"action":"start","title":"done回调测试"}`))
	if err != nil {
		t.Fatalf("nerv(start) 失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	// done=false 不应触发 OnAgentDone。
	_, err = eng.InvokeTool(ctx, mcp.CallContext{
		SwarmID:   swarmID,
		Role:      mcp.RoleWorker,
		AgentName: "coder-1",
	}, "post", json.RawMessage(`{"text":"进度同步"}`))
	if err != nil {
		t.Fatalf("普通 post 失败: %v", err)
	}
	mu.Lock()
	if len(doneCall) != 0 {
		mu.Unlock()
		t.Fatalf("done=false 不应触发 OnAgentDone，实际: %v", doneCall)
	}
	mu.Unlock()

	// done=true 必须触发 OnAgentDone 且回包中严禁包含 hint 说教字段。
	doneRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		SwarmID:   swarmID,
		Role:      mcp.RoleWorker,
		AgentName: "coder-1",
	}, "post", json.RawMessage(`{"text":"@coordinator 任务已完成","done":true}`))
	if err != nil {
		t.Fatalf("post(done=true) 失败: %v", err)
	}
	doneResp := doneRaw.(map[string]any)
	if _, hasHint := doneResp["hint"]; hasHint {
		t.Fatalf("post(done=true) 严禁附带行为说教 hint 字段，实际回包: %v", doneResp)
	}
	mu.Lock()
	gotCalls := slices.Clone(doneCall)
	mu.Unlock()
	if !slices.Equal(gotCalls, []string{swarmID + "/coder-1"}) {
		t.Fatalf("OnAgentDone 回调不匹配: want=[%s/coder-1] got=%v", swarmID, gotCalls)
	}
}

// TestWave2WaitQuietIncludesCompactActivePeers 验证 wait 返回 quiet 时附带紧凑客观的 active 同伴数组，
// 严格排除调用方自身与 stopped/killed 成员。
func TestWave2WaitQuietIncludesCompactActivePeers(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	eng, err := mcp.NewEngine(mcp.Config{
		Store:       store,
		Bus:         bus,
		WaitTimeout: 40 * time.Millisecond,
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	startRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
		WorkDir:   t.TempDir(),
	}, "nerv", json.RawMessage(`{"action":"start","title":"quiet active摘要测试"}`))
	if err != nil {
		t.Fatalf("nerv(start) 失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	t10 := now.Add(-10 * time.Second)
	t25 := now.Add(-25 * time.Second)
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w1", SwarmID: swarmID, Name: "w1", Role: core.AgentRoleWorker,
		State: core.AgentStateWorking,
		Footprint: &core.ContextFootprint{
			AgeTurns: 4, ErrorStreak: 1, LastProgressAt: &t10, Badge: core.HealthBadgeWarm,
		},
		CreatedAt: t25, UpdatedAt: t10,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w2", SwarmID: swarmID, Name: "w2", Role: core.AgentRoleVerifier,
		State: core.AgentStateWaiting,
		Footprint: &core.ContextFootprint{
			AgeTurns: 2, ErrorStreak: 0, LastProgressAt: &t25, Badge: core.HealthBadgeFresh,
		},
		CreatedAt: t25, UpdatedAt: t25,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-stopped", SwarmID: swarmID, Name: "w-stopped", Role: core.AgentRoleWorker,
		State: core.AgentStateStopped, CreatedAt: t25, UpdatedAt: t25,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-killed", SwarmID: swarmID, Name: "w-killed", Role: core.AgentRoleWorker,
		State: core.AgentStateKilled, CreatedAt: t25, UpdatedAt: t25,
	})

	quietRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		SwarmID:   swarmID,
		Role:      mcp.RoleCoordinator,
		AgentName: "coordinator",
	}, "wait", json.RawMessage(`{"since":0}`))
	if err != nil {
		t.Fatalf("wait 失败: %v", err)
	}
	rawBytes, _ := json.Marshal(quietRaw)
	var parsed struct {
		Status string `json:"status"`
		Head   int64  `json:"head"`
		Active []struct {
			Name            string          `json:"name"`
			State           core.AgentState `json:"state"`
			Turns           int             `json:"turns"`
			Errors          int             `json:"errors"`
			LastProgressSec int64           `json:"last_progress_sec"`
		} `json:"active"`
	}
	if err := json.Unmarshal(rawBytes, &parsed); err != nil {
		t.Fatalf("反序列化 wait quiet 回包失败: %v (%s)", err, string(rawBytes))
	}
	if parsed.Status != "quiet" || len(parsed.Active) != 2 {
		t.Fatalf("期望 quiet + 2 个活跃同伴，实际: %s", string(rawBytes))
	}
	if parsed.Active[0].Name != "w1" || parsed.Active[0].State != core.AgentStateWorking ||
		parsed.Active[0].Turns != 4 || parsed.Active[0].Errors != 1 || parsed.Active[0].LastProgressSec != 10 {
		t.Fatalf("w1 活跃摘要不匹配: %+v", parsed.Active[0])
	}
	if parsed.Active[1].Name != "w2" || parsed.Active[1].State != core.AgentStateWaiting ||
		parsed.Active[1].Turns != 2 || parsed.Active[1].Errors != 0 || parsed.Active[1].LastProgressSec != 25 {
		t.Fatalf("w2 活跃摘要不匹配: %+v", parsed.Active[1])
	}
}

// TestWave2SpawnAndStatusObjectiveWorktreeMetadata 验证：
// 1. agent(spawn) 建好隔离 worktree 后在单行 [self ...] 中附带 work_dir/worktree_branch/base_commit；
// 2. agent(status) 对带 worktree 成员客观呈现 work_dir、worktree_branch、base_commit（含重启后从 nerv-base-commit 磁盘回退读取），不塞全量 diff。
func TestWave2SpawnAndStatusObjectiveWorktreeMetadata(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})
	ctx := context.Background()

	spawnRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "coder-wt",
		"brief": "实现核心逻辑"
	}`))
	if err != nil {
		t.Fatalf("agent(spawn) 失败: %v", err)
	}
	agents := spawnRaw.(map[string]any)["agents"].([]map[string]any)
	if len(agents) != 1 || agents[0]["base_commit"] != "deadbeef" {
		t.Fatalf("spawn 返回应包含 base_commit=deadbeef，实际: %+v", agents)
	}

	env.runner.mu.Lock()
	if len(env.runner.spawned) != 1 {
		env.runner.mu.Unlock()
		t.Fatalf("期望 1 次 Spawn，实际 %d", len(env.runner.spawned))
	}
	firstLine, _, _ := strings.Cut(env.runner.spawned[0].InitialPrompt, "\n")
	env.runner.mu.Unlock()
	if !strings.Contains(firstLine, "work_dir=") ||
		!strings.Contains(firstLine, "worktree_branch=nerv-swarm/") ||
		!strings.Contains(firstLine, "base_commit=deadbeef") {
		t.Fatalf("InitialPrompt 单行 [self ...] 缺少客观 worktree 元数据: %q", firstLine)
	}

	// 验证 agent(status) 返回 work_dir / worktree_branch / base_commit 且不塞全量 patch/diff。
	statusRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("agent(status) 失败: %v", err)
	}
	members := statusRaw.(map[string]any)["members"].([]map[string]any)
	foundWT := false
	for _, m := range members {
		if m["name"] != "coder-wt" {
			continue
		}
		foundWT = true
		if m["base_commit"] != "deadbeef" || m["worktree_branch"] == "" || m["work_dir"] == "" {
			t.Fatalf("agent(status) 缺少 worktree 客观元数据: %+v", m)
		}
		if _, hasPatch := m["patch"]; hasPatch {
			t.Fatalf("agent(status) 不应塞入全量 diff/patch: %+v", m)
		}
	}
	if !foundWT {
		t.Fatalf("agent(status) 未找到 coder-wt: %+v", members)
	}

	// 验证重启后（无内存缓存时）能零子进程读取 .git -> nerv-base-commit 磁盘元数据。
	diskWTDir := filepath.Join(t.TempDir(), "wt-disk")
	diskGitDir := filepath.Join(t.TempDir(), "gitdir-disk")
	if err := os.MkdirAll(diskWTDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(diskGitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(diskWTDir, ".git"), []byte("gitdir: "+diskGitDir+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(diskGitDir, "nerv-base-commit"), []byte("0123456789abcdef0123456789abcdef01234567\n"), 0o644)
	_ = env.store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-disk", SwarmID: env.swarmID, Name: "coder-disk", Role: core.AgentRoleWorker,
		State: core.AgentStateWorking, Workspace: core.WorkspaceModeWorktree,
		WorkDir: diskWTDir, WorktreeBranch: "nerv-swarm/test/disk",
	})
	statusAfterRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("二次 agent(status) 失败: %v", err)
	}
	foundDisk := false
	for _, m := range statusAfterRaw.(map[string]any)["members"].([]map[string]any) {
		if m["name"] == "coder-disk" {
			foundDisk = true
			if m["base_commit"] != "0123456789abcdef0123456789abcdef01234567" {
				t.Fatalf("期望从磁盘 nerv-base-commit 读出完整 SHA，实际: %+v", m)
			}
		}
	}
	if !foundDisk {
		t.Fatal("二次 agent(status) 未找到 coder-disk")
	}
}

// TestWave2DebateDurationMsAndModelBackfill 验证 debate 记录每位参与者的真实耗时 DurationMs
// 并客观回填 Model，同时对模型输出长度不做任何限制。
func TestWave2DebateDurationMsAndModelBackfill(t *testing.T) {
	ctx := context.Background()
	longPosition := strings.Repeat("深入架构分析与权衡细节。", 120) // 故意超长验证零长度截断约束

	env := newTestEnv(t, testEnvOpts{
		debateRunner: func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
			time.Sleep(15 * time.Millisecond)
			model := "runtime-detected-" + req.Participant.Harness
			return mcp.DebateParticipantResult{
				Position: longPosition,
				Harness:  req.Participant.Harness,
				Model:    model,
			}, nil
		},
	})

	resRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
		"topic": "缓存分层一致性评估",
		"participants": ["claude", "codex"],
		"blind": true,
		"rounds": 2
	}`))
	if err != nil {
		t.Fatalf("debate 启动失败: %v", err)
	}
	debateID := resRaw.(map[string]any)["debate_id"].(string)

	// 等待异步辩论结束。
	deadline := time.Now().Add(3 * time.Second)
	var finalDebate core.Debate
	for time.Now().Before(deadline) {
		d, err := env.store.GetDebate(ctx, debateID)
		if err == nil && d.Status == core.DebateStatusDone {
			finalDebate = d
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalDebate.Status != core.DebateStatusDone {
		t.Fatalf("等待辩论结束超时，当前状态: %+v", finalDebate)
	}
	if len(finalDebate.Participants) != 2 {
		t.Fatalf("期望 2 名参评者，实际 %d", len(finalDebate.Participants))
	}
	for _, p := range finalDebate.Participants {
		if p.DurationMs < 20 {
			t.Fatalf("2 轮共休眠 >=30ms，参与者 %s DurationMs 应 >=20，实际 %d", p.Name, p.DurationMs)
		}
		wantModel := "runtime-detected-" + p.Harness
		if p.Model != wantModel {
			t.Fatalf("参与者 %s 应客观回填真实 Model=%q，实际 %q", p.Name, wantModel, p.Model)
		}
		if p.Position != longPosition {
			t.Fatalf("辩论立场不得被截断限制长度: got len=%d want len=%d", len(p.Position), len(longPosition))
		}
	}
}

// TestWaitTimeoutSecOverrideAndValidation 验证默认等待时长为 300s、wait.timeout_sec 范围强校验（1..1800）
// 以及显式 timeout_sec=1 覆盖长默认等待时长并正常返回 quiet。
func TestWaitTimeoutSecOverrideAndValidation(t *testing.T) {
	if mcp.DefaultWaitTimeout != 300*time.Second {
		t.Fatalf("DefaultWaitTimeout 应为 300s，实际 %s", mcp.DefaultWaitTimeout)
	}

	env := newTestEnv(t, testEnvOpts{waitTimeout: 30 * time.Second})
	ctx := context.Background()

	for _, bad := range []string{`{"since":0,"timeout_sec":0}`, `{"since":0,"timeout_sec":-3}`, `{"since":0,"timeout_sec":1801}`} {
		if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "wait", json.RawMessage(bad)); err == nil || !strings.Contains(err.Error(), "timeout_sec") {
			t.Fatalf("非法参数 %s 必须被拒绝，实际 err=%v", bad, err)
		}
	}

	start := time.Now()
	resRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "wait", json.RawMessage(`{"since":0,"timeout_sec":1}`))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("wait(timeout_sec=1) 失败: %v", err)
	}
	if resRaw.(map[string]any)["status"] != "quiet" {
		t.Fatalf("期望 quiet，实际: %+v", resRaw)
	}
	if elapsed < 800*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("timeout_sec=1 实际耗时异常: %s", elapsed)
	}
}
