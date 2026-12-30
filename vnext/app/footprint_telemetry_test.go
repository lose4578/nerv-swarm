package app

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/storage"
)

// TestFootprintTrackerTelemetryDurationDedupAndCostEstimation 验证 footprintTracker 精确遥测逻辑：
// 1. 精确统计 TurnStarted -> TurnDone / TurnFailed 毫秒耗时（含失败回合）；
// 2. 同 TurnID 多条 turn_total 覆写去重，跨 TurnID 正确累加；
// 3. 晚于 TurnDone 到达的同 TurnID turn_total 合并补全且不丢耗时；
// 4. 驱动原生美元优先；未报美元时按 core.EstimateCost 估算；未知模型保持未知不伪造；
// 5. turn_total 绝不污染 ContextFootprint.FillRatio。
func TestFootprintTrackerTelemetryDurationDedupAndCostEstimation(t *testing.T) {
	ctx := context.Background()
	st, err := storage.OpenSQLiteStore(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("打开 SQLiteStore 失败: %v", err)
	}
	defer func() { _ = st.Close() }()

	const swarmID = "sw-fp-tel"
	_ = st.SaveSwarm(ctx, core.SwarmInfo{ID: swarmID, WorkDir: t.TempDir(), Status: core.SwarmStatusActive})
	_ = st.SaveAgent(ctx, core.AgentInfo{ID: "ag-codex", SwarmID: swarmID, Name: "codex-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Model: "gpt-5.4"})
	_ = st.SaveAgent(ctx, core.AgentInfo{ID: "ag-unk", SwarmID: swarmID, Name: "unk-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Harness: "codex", Model: "unknown-local-model"})

	tracker := newFootprintTracker(st, nil)
	tracker.reset(swarmID, "codex-1", "ag-codex", "codex", "gpt-5.4")
	tracker.reset(swarmID, "unk-1", "ag-unk", "codex", "unknown-local-model")

	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	// Turn 1: context_snapshot(FillRatio=0.20) + 两次 turn_total（第二次覆写第一次）+ TurnDone(+1500ms)
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnStarted, TurnID: "t-1", Harness: "codex", ObservedAt: t0,
	})
	fill := 0.20
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventUsage, TurnID: "t-1", Harness: "codex",
		UsageScope: core.UsageScopeContextSnapshot, InputTokens: 40000, ContextWindow: 200000, FillRatio: &fill,
		ObservedAt: t0.Add(300 * time.Millisecond),
	})
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventUsage, TurnID: "t-1", Harness: "codex",
		UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: 50_000, BillableOutputTokens: 5_000, CacheReadTokens: 100_000,
		ObservedAt: t0.Add(600 * time.Millisecond),
	})
	// 第二条 turn_total 覆写同 TurnID，不双计
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventUsage, TurnID: "t-1", Harness: "codex",
		UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: 200_000, BillableOutputTokens: 20_000, CacheReadTokens: 400_000,
		ObservedAt: t0.Add(1200 * time.Millisecond),
	})
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnDone, TurnID: "t-1", Harness: "codex", Text: "ok", ObservedAt: t0.Add(1500 * time.Millisecond),
	})

	// Turn 2: 失败回合（+500ms）且 turn_total 晚于 TurnFailed 到达，自带原生 CostUSD=$0.10
	t2 := t0.Add(5 * time.Second)
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnStarted, TurnID: "t-2", Harness: "codex", ObservedAt: t2,
	})
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnFailed, TurnID: "t-2", Harness: "codex", Error: "timeout", ObservedAt: t2.Add(500 * time.Millisecond),
	})
	nativeCost := 0.10
	tracker.applyEvent(ctx, swarmID, "codex-1", "ag-codex", "", core.RunnerEvent{
		Kind: core.RunnerEventUsage, TurnID: "t-2", Harness: "codex",
		UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: 10_000, BillableOutputTokens: 1_000, CostUSD: &nativeCost,
		ObservedAt: t2.Add(550 * time.Millisecond),
	})

	// 未知模型成员：Token 累计，费用保持未知
	tracker.applyEvent(ctx, swarmID, "unk-1", "ag-unk", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnStarted, TurnID: "u-1", Harness: "codex", ObservedAt: t0,
	})
	tracker.applyEvent(ctx, swarmID, "unk-1", "ag-unk", "", core.RunnerEvent{
		Kind: core.RunnerEventUsage, TurnID: "u-1", Harness: "codex",
		UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: 8000, BillableOutputTokens: 400,
		ObservedAt: t0.Add(400 * time.Millisecond),
	})
	tracker.applyEvent(ctx, swarmID, "unk-1", "ag-unk", "", core.RunnerEvent{
		Kind: core.RunnerEventTurnDone, TurnID: "u-1", Harness: "codex", Text: "ok", ObservedAt: t0.Add(700 * time.Millisecond),
	})

	// 校验 AgentInfo.Usage 与 FillRatio
	agCodex, err := st.GetAgent(ctx, swarmID, "codex-1")
	if err != nil {
		t.Fatalf("读取 codex-1 失败: %v", err)
	}
	if agCodex.Footprint == nil || agCodex.Footprint.FillRatio == nil || math.Abs(*agCodex.Footprint.FillRatio-0.20) > 1e-9 {
		t.Fatalf("FillRatio 不得被 turn_total 污染: %+v", agCodex.Footprint)
	}
	// t-1 估算费用 = 0.2*2.5 + 0.02*15 + 0.4*0.25 = 0.50 + 0.30 + 0.10 = 0.90；t-2 原生费用 = 0.10 -> 合计 1.00
	if agCodex.Usage == nil ||
		agCodex.Usage.Turns != 2 || agCodex.Usage.UsageReportedTurns != 2 ||
		agCodex.Usage.UsageCoverage != core.UsageCoverageFull ||
		agCodex.Usage.BillableInputTokens != 210_000 || agCodex.Usage.BillableOutputTokens != 21_000 ||
		agCodex.Usage.CacheReadTokens != 400_000 ||
		math.Abs(agCodex.Usage.KnownCostUSD-1.00) > 1e-6 ||
		agCodex.Usage.CostKnownTurns != 2 || agCodex.Usage.CostUnknownTurns != 0 ||
		agCodex.Usage.TotalDurationMs != 2000 || agCodex.Usage.AvgDurationMs != 1000 {
		t.Fatalf("codex-1 AgentInfo.Usage 不符: %+v", agCodex.Usage)
	}

	agUnk, err := st.GetAgent(ctx, swarmID, "unk-1")
	if err != nil {
		t.Fatalf("读取 unk-1 失败: %v", err)
	}
	if agUnk.Usage == nil || agUnk.Usage.Turns != 1 || agUnk.Usage.UsageReportedTurns != 1 ||
		agUnk.Usage.KnownCostUSD != 0 || agUnk.Usage.CostKnownTurns != 0 || agUnk.Usage.CostUnknownTurns != 1 ||
		agUnk.Usage.TotalDurationMs != 700 || agUnk.Usage.AvgDurationMs != 700 {
		t.Fatalf("unk-1 未知模型费用必须保持未知: %+v", agUnk.Usage)
	}

	// 校验 SQLite vnext_usage_ledger 持久化明细（含 t-2 失败标志与合并后的耗时）
	recs, err := st.ListUsageRecords(ctx, swarmID, "codex-1")
	if err != nil || len(recs) != 2 {
		t.Fatalf("codex-1 台账记录数异常: len=%d err=%v", len(recs), err)
	}
	if recs[0].TurnID != "t-1" || recs[0].DurationMs != 1500 || recs[0].CostSource != "estimated" || recs[0].Failed {
		t.Fatalf("t-1 台账明细不符: %+v", recs[0])
	}
	if recs[1].TurnID != "t-2" || recs[1].DurationMs != 500 || recs[1].CostSource != "native" || !recs[1].Failed || recs[1].CostUSD == nil || math.Abs(*recs[1].CostUSD-0.10) > 1e-9 {
		t.Fatalf("t-2 晚到用量合并台账不符: %+v", recs[1])
	}
}
