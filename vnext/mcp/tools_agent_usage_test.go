package mcp_test

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
	"github.com/lose4578/nerv-swarm/vnext/storage"
)

// TestAgentStatusExposesPerMemberAndSwarmUsageAndCoverage 验证 agent(status) 回包自然透出
// 每成员与蜂群级 usage 及 usage_coverage（含 SQLite UsageStore 台账路径与 0-turn 诚实 none）。
func TestAgentStatusExposesPerMemberAndSwarmUsageAndCoverage(t *testing.T) {
	ctx := context.Background()
	st, err := storage.OpenSQLiteStore(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("打开 SQLiteStore 失败: %v", err)
	}
	defer func() { _ = st.Close() }()

	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("初始化 MemoryBus 失败: %v", err)
	}
	eng, err := mcp.NewEngine(mcp.Config{
		Store:          st,
		Bus:            bus,
		DefaultWorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("初始化 MCP Engine 失败: %v", err)
	}
	defer func() { _ = eng.Close() }()

	const swarmID = "sw-mcp-usage"
	_ = st.SaveSwarm(ctx, core.SwarmInfo{ID: swarmID, Title: "遥测状态测试", WorkDir: t.TempDir(), OwnerID: "local", Status: core.SwarmStatusActive})
	_ = st.SaveAgent(ctx, core.AgentInfo{ID: "ag-0", SwarmID: swarmID, Name: "coordinator", Role: core.AgentRoleCoordinator, State: core.AgentStateWaiting, WorkDir: t.TempDir()})
	_ = st.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: swarmID, Name: "w-claude", Role: core.AgentRoleWorker, State: core.AgentStateWaiting, Harness: "claude", Model: "claude-sonnet-4-6", WorkDir: t.TempDir()})
	_ = st.SaveAgent(ctx, core.AgentInfo{ID: "ag-2", SwarmID: swarmID, Name: "w-sdk", Role: core.AgentRoleWorker, State: core.AgentStateWaiting, Harness: "sdk", WorkDir: t.TempDir()})

	call := mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
		AgentRole: core.AgentRoleCoordinator,
		Actor:     core.Actor{ID: "local", Kind: core.ActorKindHuman, OwnerID: "local", Name: "coordinator"},
	}

	// 1. 尚无任何回合记录时：顶层与各成员均诚实返回 usage_coverage="none"
	rawEmpty, err := eng.InvokeTool(ctx, call, "agent", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("agent(status) 空态调用失败: %v", err)
	}
	emptyMap := rawEmpty.(map[string]any)
	if emptyMap["usage_coverage"] != core.UsageCoverageNone {
		t.Fatalf("空态顶层 usage_coverage 期望 none，实际: %+v", emptyMap["usage_coverage"])
	}

	// 2. 写入 1 个原生上报成员（claude）与 1 个未上报成员（sdk）的台账记录
	nativeCost := 0.032
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:              swarmID,
		AgentName:            "w-claude",
		TurnID:               "t-1",
		Harness:              "claude",
		Model:                "claude-sonnet-4-6",
		UsageReported:        true,
		BillableInputTokens:  1200,
		BillableOutputTokens: 300,
		CacheReadTokens:      18000,
		CacheWriteTokens:     400,
		CostUSD:              &nativeCost,
		CostSource:           "native",
		DurationMs:           1400,
	}); err != nil {
		t.Fatalf("RecordUsage(w-claude) 失败: %v", err)
	}
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:       swarmID,
		AgentName:     "w-sdk",
		TurnID:        "t-1",
		Harness:       "sdk",
		UsageReported: false,
		DurationMs:    600,
	}); err != nil {
		t.Fatalf("RecordUsage(w-sdk) 失败: %v", err)
	}

	rawAfter, err := eng.InvokeTool(ctx, call, "agent", json.RawMessage(`{"action":"status"}`))
	if err != nil {
		t.Fatalf("agent(status) 调用失败: %v", err)
	}
	// 通过 JSON 往返验证真实 MCP 回包结构
	encoded, err := json.Marshal(rawAfter)
	if err != nil {
		t.Fatalf("序列化 agent(status) 回包失败: %v", err)
	}
	var parsed struct {
		UsageCoverage core.UsageCoverage `json:"usage_coverage"`
		Usage         core.UsageSummary  `json:"usage"`
		Members       []struct {
			Name          string             `json:"name"`
			UsageCoverage core.UsageCoverage `json:"usage_coverage"`
			Usage         *core.UsageSummary `json:"usage"`
		} `json:"members"`
	}
	if err := json.Unmarshal(encoded, &parsed); err != nil {
		t.Fatalf("反序列化 agent(status) 回包失败: %v", err)
	}

	if parsed.UsageCoverage != core.UsageCoveragePartial || parsed.Usage.UsageCoverage != core.UsageCoveragePartial ||
		parsed.Usage.Turns != 2 || parsed.Usage.UsageReportedTurns != 1 ||
		parsed.Usage.BillableInputTokens != 1200 || parsed.Usage.BillableOutputTokens != 300 ||
		parsed.Usage.CacheReadTokens != 18000 || parsed.Usage.CacheWriteTokens != 400 ||
		math.Abs(parsed.Usage.KnownCostUSD-0.032) > 1e-9 || parsed.Usage.CostKnownTurns != 1 || parsed.Usage.CostUnknownTurns != 1 ||
		parsed.Usage.TotalDurationMs != 2000 || parsed.Usage.AvgDurationMs != 1000 {
		t.Fatalf("蜂群汇总 usage 不符: %+v", parsed)
	}

	byName := make(map[string]struct {
		cov   core.UsageCoverage
		usage *core.UsageSummary
	}, len(parsed.Members))
	for _, m := range parsed.Members {
		byName[m.Name] = struct {
			cov   core.UsageCoverage
			usage *core.UsageSummary
		}{cov: m.UsageCoverage, usage: m.Usage}
	}

	if byName["coordinator"].cov != core.UsageCoverageNone || byName["coordinator"].usage != nil {
		t.Fatalf("0 回合 coordinator 应为 none 且省略空 usage: %+v", byName["coordinator"])
	}
	if byName["w-claude"].cov != core.UsageCoverageFull || byName["w-claude"].usage == nil ||
		byName["w-claude"].usage.CacheReadTokens != 18000 || math.Abs(byName["w-claude"].usage.KnownCostUSD-0.032) > 1e-9 {
		t.Fatalf("w-claude 成员 usage 不符: %+v", byName["w-claude"])
	}
	if byName["w-sdk"].cov != core.UsageCoverageNone || byName["w-sdk"].usage == nil ||
		byName["w-sdk"].usage.Turns != 1 || byName["w-sdk"].usage.TotalDurationMs != 600 || byName["w-sdk"].usage.KnownCostUSD != 0 {
		t.Fatalf("w-sdk 成员 usage 不符: %+v", byName["w-sdk"])
	}
}
