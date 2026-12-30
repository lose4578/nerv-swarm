package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/arbiter"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestWave2FootprintFiltersGitMetadataAndPreservesErrorStreakOnEmptyTurnDone 验证：
// 1. touched_paths 彻底过滤 .git/...、/.git/...、index.lock、ORIG_HEAD、COMMIT_EDITMSG、FETCH_HEAD 等内部噪音；
// 2. 工具调用报错后紧接空输出 TurnDone 时保留 error_streak 不被空回合清零，仅在真正有效无错回合后才清零。
func TestWave2FootprintFiltersGitMetadataAndPreservesErrorStreakOnEmptyTurnDone(t *testing.T) {
	mockRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
	)

	workDir := t.TempDir()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "Footprint 净化测试",
		WorkDir: workDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "obs-worker",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "观测净化验证",
	})
	if isErr {
		t.Fatalf("spawn obs-worker 失败: %s", errMsg)
	}
	agentID := spawnRes["agents"].([]any)[0].(map[string]any)["agent_id"].(string)

	// 1. 注入包含 .git 内部元数据与真实业务文件的工具调用事件。
	noisePaths := []string{
		".git/index.lock",
		"/.git/ORIG_HEAD",
		filepath.Join(workDir, ".git", "COMMIT_EDITMSG"),
		filepath.Join(workDir, ".git", "FETCH_HEAD"),
		"index.lock",
		"ORIG_HEAD",
		"COMMIT_EDITMSG",
		"FETCH_HEAD",
		filepath.Join(workDir, "pkg", "real_code.go"),
	}
	argsJSON, _ := json.Marshal(map[string]any{"paths": noisePaths})
	if err := mockRunner.EmitEvent(agentID, core.RunnerEvent{
		Kind:     core.RunnerEventToolCall,
		ToolName: "edit",
		ToolArgs: string(argsJSON),
	}); err != nil {
		t.Fatalf("注入 ToolCall 失败: %v", err)
	}

	waitUntil(t, 2*time.Second, "等待 real_code.go 落入 touched_paths", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "obs-worker")
		return err == nil && ag.Footprint != nil && len(ag.Footprint.TouchedPaths) > 0
	})
	ag, _ := rt.Store().GetAgent(context.Background(), swarmID, "obs-worker")
	if !slices.Equal(ag.Footprint.TouchedPaths, []string{"pkg/real_code.go"}) {
		t.Fatalf("touched_paths 必须过滤全部 .git 元数据仅保留 pkg/real_code.go，实际: %v", ag.Footprint.TouchedPaths)
	}

	// 2. 工具报错 -> 空输出 TurnDone 连续 2 轮：error_streak 必须保留累积至 2（绝不被空回合清零）。
	for round := 0; round < 2; round++ {
		_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{Kind: core.RunnerEventTurnStarted})
		_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{
			Kind:     core.RunnerEventToolCall,
			ToolName: "bash",
			ToolArgs: `{"command":"go test ./..."}`,
			Error:    "FAIL: undefined symbol Bar",
		})
		_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{
			Kind: core.RunnerEventTurnDone,
			Text: "", // 空输出 TurnDone
		})
	}
	waitUntil(t, 2*time.Second, "等待 2 轮工具错+空回合后 ErrorStreak==2", func() bool {
		cur, err := rt.Store().GetAgent(context.Background(), swarmID, "obs-worker")
		return err == nil && cur.Footprint != nil && cur.Footprint.AgeTurns >= 2 && cur.Footprint.ErrorStreak == 2
	})
	ag, _ = rt.Store().GetAgent(context.Background(), swarmID, "obs-worker")
	if ag.Footprint.ErrorStreak != 2 || ag.Footprint.Badge != core.HealthBadgeAging {
		t.Fatalf("空输出 TurnDone 必须保留 error_streak=2 且标牌为 AGING，实际: %+v", ag.Footprint)
	}

	// 3. 随后一个干净有有效输出的成功回合应正常将 error_streak 清零。
	_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{Kind: core.RunnerEventTurnStarted})
	_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{Kind: core.RunnerEventOutputDelta, Text: "测试已通过"})
	_ = mockRunner.EmitEvent(agentID, core.RunnerEvent{Kind: core.RunnerEventTurnDone, Text: "测试已通过"})
	waitUntil(t, 2*time.Second, "等待干净成功回合清零 ErrorStreak", func() bool {
		cur, err := rt.Store().GetAgent(context.Background(), swarmID, "obs-worker")
		return err == nil && cur.Footprint != nil && cur.Footprint.AgeTurns >= 3 && cur.Footprint.ErrorStreak == 0
	})
}

// TestWave2OnAgentDoneSuppressesArbiterAndHelperEscalationWakesParent 验证端到端运行时联动：
// 1. Worker 调用 MCP post(done=true) 后退出（即使 exit_code=143）绝不误触发 Arbiter；
// 2. Helper (depth=2, ParentName="worker-lead") 触发升格时自动 @worker-lead 并由 deliveryPump 投递唤醒 worker-lead！
func TestWave2OnAgentDoneSuppressesArbiterAndHelperEscalationWakesParent(t *testing.T) {
	mockRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, Models: []string{"claude-sonnet-4"}},
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
	)

	var (
		arbMu            sync.Mutex
		arbInvokedAgents []string
	)
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
		ArbiterExecutor: func(_ context.Context, req arbiter.ArbiterRequest) (core.ArbiterVerdict, error) {
			arbMu.Lock()
			arbInvokedAgents = append(arbInvokedAgents, req.Pack.TargetAgent)
			arbMu.Unlock()
			return core.ArbiterVerdict{
				Decision:      core.ArbiterDecisionEscalateHuman,
				Reason:        "Helper 阻塞，需父级 worker-lead 决策",
				HumanQuestion: "请 worker-lead 决定拆分或调整 helper-1 边界",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "OnAgentDone与分层升格联动",
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 1. Spawn worker-done，发 post(done=true)，随后发出非零退出事件 -> 不得触发 Arbiter。
	doneSpawn, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-done",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "结单后正常退出",
	})
	if isErr {
		t.Fatalf("spawn worker-done 失败: %s", errMsg)
	}
	workerDoneID := doneSpawn["agents"].([]any)[0].(map[string]any)["agent_id"].(string)

	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "worker-done",
		mcp.HeaderRole:  "worker",
	}, "post", map[string]any{
		"text": "@coordinator 已结单",
		"done": true,
	})
	if isErr {
		t.Fatalf("worker-done post(done=true) 失败: %s", errMsg)
	}
	_ = mockRunner.EmitEvent(workerDoneID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: 143,
		Error:    "signal:terminated",
	})
	time.Sleep(150 * time.Millisecond)

	arbMu.Lock()
	if slices.Contains(arbInvokedAgents, "worker-done") {
		arbMu.Unlock()
		t.Fatalf("已 post(done=true) 成员退出绝不得误触发 Arbiter，实际触发列表: %v", arbInvokedAgents)
	}
	arbMu.Unlock()

	// 2. Spawn worker-lead (depth=1)，再由 worker-lead 派生 helper-1 (depth=2, ParentName=worker-lead)。
	leadSpawn, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-lead",
		"harness":   "claude",
		"workspace": "inherit",
		"brief":     "管理子任务",
	})
	if isErr {
		t.Fatalf("spawn worker-lead 失败: %s", errMsg)
	}
	leadID := leadSpawn["agents"].([]any)[0].(map[string]any)["agent_id"].(string)
	// 让 worker-lead 完成首回合进入 waiting 空闲态，以便接收 deliveryPump 唤醒投递。
	_ = mockRunner.EmitEvent(leadID, core.RunnerEvent{Kind: core.RunnerEventTurnDone, Text: "ready"})

	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "worker-lead",
		mcp.HeaderRole:  "worker",
	}, "agent", map[string]any{
		"action":    "spawn",
		"name":      "helper-1",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "子切片工作",
	})
	if isErr {
		t.Fatalf("worker-lead spawn helper-1 失败: %s", errMsg)
	}

	// 触发 helper-1 的硬信号 -> Arbiter 升格 -> EscalatedTo == "worker-lead" -> deliveryPump 投递唤醒 worker-lead！
	if _, err := rt.Arbiter().HandleAlert(context.Background(), arbiter.Alert{
		SwarmID:    swarmID,
		SliceID:    "helper-1",
		AgentName:  "helper-1",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "codex",
		Hard:       true,
		ObservedAt: time.Now().UTC(),
		Signals:    []arbiter.Signal{{Layer: arbiter.SignalLayerL2, Kind: arbiter.SignalContextOverflow, Hard: true, Detail: "overflow"}},
	}); err != nil {
		t.Fatalf("触发 helper-1 升格失败: %v", err)
	}

	waitUntil(t, 3*time.Second, "等待 deliveryPump 将升格消息唤醒投递给父级 worker-lead", func() bool {
		for _, turn := range mockRunner.RecordedTurns(leadID) {
			if strings.Contains(turn.Prompt, "@worker-lead [arbiter escalate]") {
				return true
			}
		}
		return false
	})
}

// TestWave2SQLiteRestartRecoveryDiffPatchAndDebateModelE2E 端到端验证：
// 1. ArbiterRecord + ArbiterEscalation 经真实 SQLiteStore 持久化，在 Runtime 重启后完整恢复，且 POST /chat 消解红点；
// 2. GET /v1/swarms/{id}/agents/{name}/diff?file= 真实导出 Git worktree unified diff（含非法路径 400）；
// 3. SwarmSummary.ProjectID 与 mcp.ProjectIDForWorkDir 字节级一致；
// 4. defaultDebateRunner 客观回填 Model 与 DurationMs。
func TestWave2SQLiteRestartRecoveryDiffPatchAndDebateModelE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	repoDir := initWave2GitRepo(t)

	var debateDelayCalls atomic.Int32
	mockRunner1 := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, Models: []string{"claude-sonnet-4"}},
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
		driverbridge.WithMockTurnHandler(func(_ context.Context, _ core.SessionHandle, _ string, _ core.TurnRequest, emit func(core.RunnerEvent)) error {
			debateDelayCalls.Add(1)
			time.Sleep(15 * time.Millisecond)
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, Text: "独立客观架构评审意见"})
			return nil
		}),
	)

	rt1, err := app.New(ctx, app.Config{
		DataDir:    dataDir,
		WorkDir:    repoDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner1,
		ArbiterExecutor: func(_ context.Context, _ arbiter.ArbiterRequest) (core.ArbiterVerdict, error) {
			return core.ArbiterVerdict{
				Decision:      core.ArbiterDecisionEscalateHuman,
				Reason:        "需要主控拍板",
				HumanQuestion: "是否保留旧兼容接口？",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("启动 Runtime 1 失败: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt1.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "持久化与DiffPatch验证",
		WorkDir: repoDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 1. Spawn worktree 成员并写入脏文件，验证 GET /v1/swarms/{id}/agents/{name}/diff。
	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt1.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "wt-dev",
		"harness":   "codex",
		"workspace": "worktree",
		"brief":     "实现 diff 测试",
	})
	if isErr {
		t.Fatalf("spawn wt-dev 失败: %s", errMsg)
	}
	wtDir := spawnRes["agents"].([]any)[0].(map[string]any)["work_dir"].(string)
	if err := os.WriteFile(filepath.Join(wtDir, "hello.go"), []byte("package demo\nfunc Hello() string { return \"wave2\" }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var diffResp api.AgentDiffResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt1.BaseURL()+"/v1/swarms/"+swarmID+"/agents/wt-dev/diff?file=hello.go", "", nil, &diffResp)
	if code != http.StatusOK {
		t.Fatalf("GET agent diff 失败: %d %s", code, string(raw))
	}
	if !diffResp.Dirty || diffResp.BaseCommit == "" || !strings.Contains(diffResp.Patch, "+func Hello() string { return \"wave2\" }") {
		t.Fatalf("真实 Git DiffPatch 返回异常: %+v", diffResp)
	}
	badCode, _, _ := doAPIJSON(t, httpClient, http.MethodGet, rt1.BaseURL()+"/v1/swarms/"+swarmID+"/agents/wt-dev/diff?file=../.git/config", "", nil, nil)
	if badCode != http.StatusBadRequest {
		t.Fatalf("非法路径穿越期望 400，实际 %d", badCode)
	}

	// 2. 启动默认 DebateRunner 辩论，验证真实 Model 与 DurationMs 回填。
	debRes, isErr, errMsg := httpCallTool(t, httpClient, rt1.BaseURL()+mcp.PathCoordinator, coordHeaders, "debate", map[string]any{
		"topic":        "默认 DebateRunner 客观字段校验",
		"participants": []string{"claude", "codex"},
		"blind":        true,
		"rounds":       1,
	})
	if isErr {
		t.Fatalf("debate 失败: %s", errMsg)
	}
	debateID := debRes["debate_id"].(string)
	waitUntil(t, 3*time.Second, "等待默认 DebateRunner 齐揭完成", func() bool {
		d, err := rt1.Store().GetDebate(ctx, debateID)
		return err == nil && d.Status == core.DebateStatusDone
	})
	doneDebate, _ := rt1.Store().GetDebate(ctx, debateID)
	for _, p := range doneDebate.Participants {
		if p.DurationMs <= 0 {
			t.Fatalf("DebateParticipant %s DurationMs 应 > 0，实际 %d", p.Name, p.DurationMs)
		}
		if p.Harness == "claude" && p.Model != "claude-sonnet-4" {
			t.Fatalf("claude 参评者应客观回填 Model=claude-sonnet-4，实际 %q", p.Model)
		}
		if p.Harness == "codex" && p.Model != "gpt-5.4" {
			t.Fatalf("codex 参评者应客观回填 Model=gpt-5.4，实际 %q", p.Model)
		}
	}

	// 3. 触发 Arbiter 写入持久化 ArbiterRecord + ArbiterEscalation，然后关闭 Runtime 1。
	if _, err := rt1.Arbiter().HandleAlert(ctx, arbiter.Alert{
		SwarmID:    swarmID,
		SliceID:    "wt-dev",
		AgentName:  "wt-dev",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "codex",
		Hard:       true,
		ObservedAt: time.Now().UTC(),
		Signals:    []arbiter.Signal{{Layer: arbiter.SignalLayerL2, Kind: arbiter.SignalContextOverflow, Hard: true, Detail: "overflow"}},
	}); err != nil {
		t.Fatalf("触发 Arbiter 升格失败: %v", err)
	}
	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("关闭 Runtime 1 失败: %v", err)
	}

	// 4. 在同一 DataDir 上重启 Runtime 2，验证 SQLite 持久化记录无损恢复 + project_id 一致 + /chat 自动消解！
	mockRunner2 := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{{Name: "codex", Available: true}}),
	)
	rt2, err := app.New(ctx, app.Config{
		DataDir:    dataDir,
		WorkDir:    repoDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner2,
	})
	if err != nil {
		t.Fatalf("重启 Runtime 2 失败: %v", err)
	}
	defer rt2.Close(ctx)

	var listResp api.ListSwarmsResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/swarms?include=agents", "", nil, &listResp)
	if code != http.StatusOK || len(listResp.Swarms) != 1 {
		t.Fatalf("重启后 GET /v1/swarms?include=agents 异常: %d %s", code, string(raw))
	}
	wantProjectID := mcp.ProjectIDForWorkDir(repoDir)
	if listResp.Swarms[0].ProjectID != wantProjectID {
		t.Fatalf("SwarmSummary.ProjectID 与 mcp.ProjectIDForWorkDir 不一致: got=%q want=%q", listResp.Swarms[0].ProjectID, wantProjectID)
	}
	if listResp.Swarms[0].PendingEscalations != 1 {
		t.Fatalf("重启后 pending_escalations 应保持 1，实际 %d", listResp.Swarms[0].PendingEscalations)
	}

	var detail api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
	if code != http.StatusOK {
		t.Fatalf("重启后 GET /v1/swarms/{id} 失败: %d %s", code, string(raw))
	}
	if len(detail.ArbiterRecords) != 1 || len(detail.Escalations) != 1 || detail.Escalations[0].Resolved {
		t.Fatalf("重启后 arbiter_records/escalations 未完整恢复: recs=%+v escs=%+v", detail.ArbiterRecords, detail.Escalations)
	}

	// POST /v1/swarms/{id}/chat 不传 resolve_escalation_ids 时不暴力清空待处理升级项；
	// 传入指定 resolve_escalation_ids 后精准消解对应升级项。
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt2.BaseURL()+"/v1/swarms/"+swarmID+"/chat", "", api.ChatRequest{
		Text: "普通同步消息，不消解旧升级项",
	}, nil)
	if code != http.StatusCreated {
		t.Fatalf("普通 POST /chat 失败: %d %s", code, string(raw))
	}
	var listMid api.ListSwarmsResponse
	_, _, _ = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/swarms", "", nil, &listMid)
	if listMid.Swarms[0].PendingEscalations != 1 {
		t.Fatalf("不传 resolve_escalation_ids 时 pending_escalations 应保持 1，实际 %d", listMid.Swarms[0].PendingEscalations)
	}

	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt2.BaseURL()+"/v1/swarms/"+swarmID+"/chat", "", api.ChatRequest{
		Text:                 "保留旧兼容接口，按此推进",
		ResolveEscalationIDs: []string{detail.Escalations[0].ID},
	}, nil)
	if code != http.StatusCreated {
		t.Fatalf("带 resolve_escalation_ids 的 POST /chat 失败: %d %s", code, string(raw))
	}

	var listAfter api.ListSwarmsResponse
	_, _, _ = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/swarms", "", nil, &listAfter)
	if listAfter.Swarms[0].PendingEscalations != 0 {
		t.Fatalf("指定消解后 pending_escalations 应归零，实际 %d", listAfter.Swarms[0].PendingEscalations)
	}
}

func initWave2GitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v 失败: %v\n%s", args, err, string(out))
		}
	}
	run("init")
	run("config", "user.name", "wave2-test")
	run("config", "user.email", "wave2@test.local")
	if err := os.WriteFile(filepath.Join(dir, "hello.go"), []byte("package demo\nfunc Hello() string { return \"init\" }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "-A")
	run("-c", "commit.gpgsign=false", "commit", "-m", "initial")
	return dir
}

// TestRuntimeWaitTimeoutEnvOverride 验证 NERV_SWARM_WAIT_TIMEOUT_SEC 环境变量可覆写默认等待时长并严格校验边界。
func TestRuntimeWaitTimeoutEnvOverride(t *testing.T) {
	ctx := context.Background()
	mockRunner := driverbridge.NewMockBridgeRunner()

	for _, bad := range []string{"0", "-10", "1801", "not-a-number"} {
		t.Setenv("NERV_SWARM_WAIT_TIMEOUT_SEC", bad)
		if _, err := app.New(ctx, app.Config{
			DataDir:    t.TempDir(),
			WorkDir:    t.TempDir(),
			ListenAddr: "127.0.0.1:0",
			Runner:     mockRunner,
		}); err == nil || !strings.Contains(err.Error(), "NERV_SWARM_WAIT_TIMEOUT_SEC") {
			t.Fatalf("非法 NERV_SWARM_WAIT_TIMEOUT_SEC=%q 必须直接报错，实际 err=%v", bad, err)
		}
	}

	t.Setenv("NERV_SWARM_WAIT_TIMEOUT_SEC", "1")
	rt, err := app.New(ctx, app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("NERV_SWARM_WAIT_TIMEOUT_SEC=1 启动 Runtime 失败: %v", err)
	}
	defer rt.Close(ctx)

	startRaw, err := rt.Engine().InvokeTool(ctx, mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
		WorkDir:   t.TempDir(),
	}, "nerv", json.RawMessage(`{"action":"start","title":"wait env 测试"}`))
	if err != nil {
		t.Fatalf("nerv(start) 失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	start := time.Now()
	waitRaw, err := rt.Engine().InvokeTool(ctx, mcp.CallContext{
		SwarmID:   swarmID,
		Role:      mcp.RoleCoordinator,
		AgentName: "coordinator",
	}, "wait", json.RawMessage(`{"since":0}`))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("wait 失败: %v", err)
	}
	if waitRaw.(map[string]any)["status"] != "quiet" {
		t.Fatalf("期望 quiet，实际: %+v", waitRaw)
	}
	if elapsed < 800*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("NERV_SWARM_WAIT_TIMEOUT_SEC=1 实际耗时异常: %s", elapsed)
	}
}
