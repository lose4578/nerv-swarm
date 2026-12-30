package app_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestP03DualScopeTelemetryLedgerEstimationAndDedupE2E 端到端验证 P0-3 全链路：
// 1. claude 成员同时收到 context_snapshot(FillRatio) 与 turn_total(原生 CostUSD + 缓存拆分)，FillRatio 不被污染；
// 2. codex 已知模型成员同回合收到 2 条 turn_total（防单回合双计）且 CostUSD==nil 时自动调 core.EstimateCost 落盘；
// 3. 未知模型成员仅记录 Token 与耗时，美元费用保持未知绝不伪造；
// 4. sdk 无上报成员仅记录耗时与 UsageCoverage="none"；
// 5. MCP agent(status)、GET /v1/swarms、GET /v1/swarms/{id} 与重启后 SQLite 台账完全一致。
func TestP03DualScopeTelemetryLedgerEstimationAndDedupE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	workDir := t.TempDir()

	var (
		mu       sync.Mutex
		spawnsBy = make(map[string]core.SpawnRequest)
	)
	var mockRunner *driverbridge.MockBridgeRunner
	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "codex", Available: true},
			{Name: "sdk", Available: true},
		}),
		driverbridge.WithMockTurnHandler(func(_ context.Context, handle core.SessionHandle, turnID string, _ core.TurnRequest, emit func(core.RunnerEvent)) error {
			mu.Lock()
			sp, ok := spawnsBy[handle.AgentID]
			if !ok {
				for _, item := range mockRunner.RecordedSpawns() {
					if item.AgentID == handle.AgentID {
						sp = item
						spawnsBy[handle.AgentID] = item
						break
					}
				}
			}
			mu.Unlock()

			// MockBridgeRunner 会自动在 turnHandler 前后发射 TurnStarted / TurnDone，
			// 因此此处仅发射回合内双口径用量与文本事件，并通过短暂停顿产生真实非零耗时。
			time.Sleep(15 * time.Millisecond)
			switch sp.AgentName {
			case "w-claude":
				fill := 0.12
				emit(core.RunnerEvent{
					Kind:          core.RunnerEventUsage,
					TurnID:        turnID,
					UsageScope:    core.UsageScopeContextSnapshot,
					InputTokens:   24000,
					OutputTokens:  200,
					ContextWindow: 200000,
					FillRatio:     &fill,
				})
				nativeCost := 0.042
				emit(core.RunnerEvent{
					Kind:                 core.RunnerEventUsage,
					TurnID:               turnID,
					UsageScope:           core.UsageScopeTurnTotal,
					BillableInputTokens:  1000,
					BillableOutputTokens: 300,
					CacheReadTokens:      40000,
					CacheWriteTokens:     2000,
					CostUSD:              &nativeCost,
				})
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "claude-ok"})
				return nil

			case "w-codex":
				// 同回合发射 2 条 turn_total（验证按 TurnID 覆盖无双计），且 CostUSD==nil 触发 EstimateCost("gpt-5.4")
				emit(core.RunnerEvent{
					Kind:                 core.RunnerEventUsage,
					TurnID:               turnID,
					UsageScope:           core.UsageScopeTurnTotal,
					BillableInputTokens:  100_000,
					BillableOutputTokens: 10_000,
					CacheReadTokens:      200_000,
				})
				// 第二条为本回合最终累计值：应覆盖第一条而非相加
				emit(core.RunnerEvent{
					Kind:                 core.RunnerEventUsage,
					TurnID:               turnID,
					UsageScope:           core.UsageScopeTurnTotal,
					BillableInputTokens:  200_000, // $0.50
					BillableOutputTokens: 20_000,  // $0.30
					CacheReadTokens:      400_000, // $0.10 -> 合计 $0.90
				})
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "codex-ok"})
				return nil

			case "w-unknown":
				// 未知模型上报 Token 但无原生费用：费用必须保持未知（0 伪造）
				emit(core.RunnerEvent{
					Kind:                 core.RunnerEventUsage,
					TurnID:               turnID,
					UsageScope:           core.UsageScopeTurnTotal,
					BillableInputTokens:  5000,
					BillableOutputTokens: 500,
				})
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "unknown-ok"})
				return nil

			case "w-sdk":
				// 无用量上报驱动：仅记录耗时，usage_coverage 为 none
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "sdk-ok"})
				return nil
			}
			return nil
		}),
	)

	rt, err := app.New(ctx, app.Config{
		DataDir:    dataDir,
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "p03-node",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "P0-3 双口径遥测端到端测试",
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

	for _, sp := range []map[string]any{
		{"action": "spawn", "name": "w-claude", "harness": "claude", "model": "claude-sonnet-4-6", "workspace": "inherit", "brief": "claude任务"},
		{"action": "spawn", "name": "w-codex", "harness": "codex", "model": "gpt-5.4", "workspace": "inherit", "brief": "codex任务"},
		{"action": "spawn", "name": "w-unknown", "harness": "codex", "model": "private-unknown-model", "workspace": "inherit", "brief": "未知模型任务"},
		{"action": "spawn", "name": "w-sdk", "harness": "sdk", "workspace": "inherit", "brief": "sdk任务"},
	} {
		if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", sp); isErr {
			t.Fatalf("spawn %v 失败: %s", sp["name"], errMsg)
		}
	}

	// 等待全部 4 名 Worker 首回合结束且台账聚合完成
	waitUntil(t, 4*time.Second, "等待全部 4 名成员首回合遥测落盘完成", func() bool {
		var detail api.SwarmDetailResponse
		c, _, _ := doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
		if c != http.StatusOK || detail.Usage == nil || detail.Usage.Turns != 4 {
			return false
		}
		waitingWorkers := 0
		for _, a := range detail.Agents {
			if a.Name != "coordinator" && a.State == core.AgentStateWaiting {
				waitingWorkers++
			}
		}
		return waitingWorkers == 4 && detail.Usage.TotalDurationMs > 0
	})

	// 1. 校验 GET /v1/swarms/{id}（SwarmDetailResponse.Usage 及成员 Usage/FillRatio）
	var detail api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/{id} 失败: %d %s", code, string(raw))
	}
	wantBillIn := int64(1000 + 200_000 + 5000)
	wantBillOut := int64(300 + 20_000 + 500)
	wantCacheRead := int64(40_000 + 400_000)
	wantCacheWrite := int64(2000)
	wantCost := 0.042 + 0.90 // native claude + estimated gpt-5.4; unknown & sdk 绝不伪造
	if detail.Usage == nil ||
		detail.Usage.Turns != 4 || detail.Usage.UsageReportedTurns != 3 ||
		detail.Usage.UsageCoverage != core.UsageCoveragePartial ||
		detail.Usage.BillableInputTokens != wantBillIn || detail.Usage.BillableOutputTokens != wantBillOut ||
		detail.Usage.CacheReadTokens != wantCacheRead || detail.Usage.CacheWriteTokens != wantCacheWrite ||
		math.Abs(detail.Usage.KnownCostUSD-wantCost) > 1e-6 ||
		detail.Usage.CostKnownTurns != 2 || detail.Usage.CostUnknownTurns != 2 {
		t.Fatalf("GET /v1/swarms/{id} 蜂群聚合 Usage 不符:\n got=%+v", detail.Usage)
	}

	// 验证 w-claude 的 FillRatio 未被 turn_total 污染，w-codex 未发生双计，w-unknown 成本保持未知
	for _, a := range detail.Agents {
		switch a.Name {
		case "w-claude":
			if a.Footprint == nil || a.Footprint.FillRatio == nil || math.Abs(*a.Footprint.FillRatio-0.12) > 1e-9 {
				t.Fatalf("w-claude FillRatio 被污染: %+v", a.Footprint)
			}
			if a.Usage == nil || a.Usage.UsageCoverage != core.UsageCoverageFull || math.Abs(a.Usage.KnownCostUSD-0.042) > 1e-9 {
				t.Fatalf("w-claude AgentInfo.Usage 不符: %+v", a.Usage)
			}
		case "w-codex":
			if a.Usage == nil || a.Usage.Turns != 1 || a.Usage.BillableInputTokens != 200_000 ||
				math.Abs(a.Usage.KnownCostUSD-0.90) > 1e-6 || a.Usage.CostKnownTurns != 1 {
				t.Fatalf("w-codex 去重或单价估算不符: %+v", a.Usage)
			}
		case "w-unknown":
			if a.Usage == nil || a.Usage.UsageCoverage != core.UsageCoverageFull ||
				a.Usage.KnownCostUSD != 0 || a.Usage.CostUnknownTurns != 1 {
				t.Fatalf("w-unknown 未知模型成本必须保持未知，实际: %+v", a.Usage)
			}
		case "w-sdk":
			if a.Usage == nil || a.Usage.UsageCoverage != core.UsageCoverageNone ||
				a.Usage.BillableInputTokens != 0 || a.Usage.KnownCostUSD != 0 || a.Usage.TotalDurationMs <= 0 {
				t.Fatalf("w-sdk 无上报驱动遥测不符: %+v", a.Usage)
			}
		}
	}

	// 2. 校验 GET /v1/swarms（SwarmSummary.Usage）
	var listResp api.ListSwarmsResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms", "", nil, &listResp)
	if code != http.StatusOK || len(listResp.Swarms) != 1 || listResp.Swarms[0].Usage == nil ||
		listResp.Swarms[0].Usage.UsageCoverage != core.UsageCoveragePartial ||
		math.Abs(listResp.Swarms[0].Usage.KnownCostUSD-wantCost) > 1e-6 {
		t.Fatalf("SwarmSummary.Usage 不符: status=%d resp=%+v raw=%s", code, listResp, string(raw))
	}

	// 3. 校验 MCP agent(status) 回包透出蜂群及成员 usage 与 usage_coverage
	statusRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "status",
	})
	if isErr {
		t.Fatalf("MCP agent(status) 失败: %s", errMsg)
	}
	statusBytes, _ := json.Marshal(statusRes)
	var mcpStatus struct {
		UsageCoverage core.UsageCoverage `json:"usage_coverage"`
		Usage         core.UsageSummary  `json:"usage"`
		Members       []struct {
			Name          string             `json:"name"`
			UsageCoverage core.UsageCoverage `json:"usage_coverage"`
			Usage         *core.UsageSummary `json:"usage"`
		} `json:"members"`
	}
	if err := json.Unmarshal(statusBytes, &mcpStatus); err != nil {
		t.Fatalf("解析 MCP status JSON 失败: %v", err)
	}
	if mcpStatus.UsageCoverage != core.UsageCoveragePartial || mcpStatus.Usage.Turns != 4 ||
		math.Abs(mcpStatus.Usage.KnownCostUSD-wantCost) > 1e-6 {
		t.Fatalf("MCP agent(status) 蜂群 usage 不符: %+v", mcpStatus)
	}

	// 4. 关闭并重启 Runtime，验证 vnext_usage_ledger 持久化无损恢复
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("关闭 Runtime 1 失败: %v", err)
	}
	rt2, err := app.New(ctx, app.Config{
		DataDir:    dataDir,
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "p03-node",
		Runner:     driverbridge.NewMockBridgeRunner(),
	})
	if err != nil {
		t.Fatalf("重启 Runtime 2 失败: %v", err)
	}
	defer func() { _ = rt2.Close(ctx) }()

	var detailAfter api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detailAfter)
	if code != http.StatusOK || detailAfter.Usage == nil ||
		detailAfter.Usage.Turns != 4 || detailAfter.Usage.BillableInputTokens != wantBillIn ||
		math.Abs(detailAfter.Usage.KnownCostUSD-wantCost) > 1e-6 {
		t.Fatalf("重启后遥测台账未恢复: status=%d usage=%+v raw=%s", code, detailAfter.Usage, string(raw))
	}
}

// TestP04EscalationSelectiveResolveRuntimeE2E 端到端验证 P0-4：
// 1. 同一蜂群存在多条待处理升级项时，普通 POST /chat 不暴力清空无关升级项；
// 2. POST /chat 传入 resolve_escalation_ids 仅消解指定项（且无重复调用）；
// 3. POST /v1/swarms/{id}/escalations/{esc_id}/resolve 精准消解剩余项。
func TestP04EscalationSelectiveResolveRuntimeE2E(t *testing.T) {
	ctx := context.Background()
	rt, err := app.New(ctx, app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "p04-node",
		Runner:     driverbridge.NewMockBridgeRunner(),
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "P0-4 逐条消解升级项端到端验证",
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID

	t0 := time.Now().UTC().Add(-time.Minute)
	if err := rt.Store().SaveEscalation(ctx, core.ArbiterEscalation{
		ID: "esc-e2e-1", SwarmID: swarmID, TargetAgent: "w1", EscalatedTo: "coordinator", Question: "问题一", CreatedAt: t0,
	}); err != nil {
		t.Fatalf("写入 esc-e2e-1 失败: %v", err)
	}
	if err := rt.Store().SaveEscalation(ctx, core.ArbiterEscalation{
		ID: "esc-e2e-2", SwarmID: swarmID, TargetAgent: "w2", EscalatedTo: "coordinator", Question: "问题二", CreatedAt: t0.Add(time.Second),
	}); err != nil {
		t.Fatalf("写入 esc-e2e-2 失败: %v", err)
	}

	// 1. 普通 chat 不清空任何升级项
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/chat", "", api.ChatRequest{
		Text: "先同步一下背景，稍后再逐个答复升级项",
	}, nil)
	if code != http.StatusCreated {
		t.Fatalf("普通 chat 失败: %d %s", code, string(raw))
	}
	pending, _ := rt.Store().ListEscalations(ctx, swarmID, false)
	if len(pending) != 2 {
		t.Fatalf("普通 chat 不得清空无关升级项，期望 2 条，实际 %d", len(pending))
	}

	// 2. chat 传入 resolve_escalation_ids 仅消解 esc-e2e-1
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/chat", "", api.ChatRequest{
		Text:                 "针对问题一：同意方案 A",
		ResolveEscalationIDs: []string{"esc-e2e-1"},
	}, nil)
	if code != http.StatusCreated {
		t.Fatalf("定向消解 chat 失败: %d %s", code, string(raw))
	}
	pending, _ = rt.Store().ListEscalations(ctx, swarmID, false)
	if len(pending) != 1 || pending[0].ID != "esc-e2e-2" {
		t.Fatalf("定向消解后应仅剩 esc-e2e-2，实际: %+v", pending)
	}

	// 3. 调用单条消解接口消解 esc-e2e-2
	var resResp api.ResolveEscalationResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/escalations/esc-e2e-2/resolve", "", nil, &resResp)
	if code != http.StatusOK || resResp.ResolvedCount != 1 || !resResp.Escalation.Resolved {
		t.Fatalf("单条消解端点响应异常: status=%d resp=%+v raw=%s", code, resResp, string(raw))
	}
	pending, _ = rt.Store().ListEscalations(ctx, swarmID, false)
	if len(pending) != 0 {
		t.Fatalf("全部逐条消解后应归零，实际剩 %d 条", len(pending))
	}
}
