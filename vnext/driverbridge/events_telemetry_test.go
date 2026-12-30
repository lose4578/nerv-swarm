package driverbridge

import (
	"math"
	"testing"

	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestTranslateDriverFactDualScopeLosslessPassthrough 验证双口径原生用量与成本无损透传：
// 1. context_snapshot 计算 FillRatio 并保留原始 InputTokens/OutputTokens/ContextWindow；
// 2. turn_total 无损透传 Billable*/Cache*/CostUSD，且绝不计算或污染 FillRatio；
// 3. 负数/NaN/Inf 成本或未知 UsageScope 严格拒绝。
func TestTranslateDriverFactDualScopeLosslessPassthrough(t *testing.T) {
	// 1. context_snapshot：保留原始 Token 并精确计算 FillRatio
	snapEv, ok := translateDriverFact("ag-1", "claude", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		TurnID:        "turn-1",
		UsageScope:    spi.UsageScopeContextSnapshot,
		InputTokens:   50000,
		OutputTokens:  400,
		ContextWindow: 200000,
	})
	if !ok {
		t.Fatal("context_snapshot 翻译失败")
	}
	if snapEv.Kind != core.RunnerEventUsage || snapEv.UsageScope != core.UsageScopeContextSnapshot ||
		snapEv.InputTokens != 50000 || snapEv.OutputTokens != 400 || snapEv.ContextWindow != 200000 ||
		snapEv.FillRatio == nil || *snapEv.FillRatio != 0.25 || snapEv.CostUSD != nil {
		t.Fatalf("context_snapshot 透传结果不符: %+v", snapEv)
	}

	// 2. turn_total：无损透传四分项 Token 与原生 CostUSD，绝不污染 FillRatio（即便携带 InputTokens/ContextWindow）
	cost := 0.0425
	billEv, ok := translateDriverFact("ag-1", "claude", spi.DriverFact{
		Kind:                 spi.DriverFactUsage,
		TurnID:               "turn-1",
		UsageScope:           spi.UsageScopeTurnTotal,
		InputTokens:          180000,
		ContextWindow:        200000,
		BillableInputTokens:  1200,
		BillableOutputTokens: 350,
		CacheReadTokens:      48000,
		CacheWriteTokens:     1500,
		CostUSD:              &cost,
	})
	if !ok {
		t.Fatal("turn_total 翻译失败")
	}
	if billEv.Kind != core.RunnerEventUsage || billEv.UsageScope != core.UsageScopeTurnTotal ||
		billEv.FillRatio != nil ||
		billEv.BillableInputTokens != 1200 || billEv.BillableOutputTokens != 350 ||
		billEv.CacheReadTokens != 48000 || billEv.CacheWriteTokens != 1500 ||
		billEv.CostUSD == nil || *billEv.CostUSD != 0.0425 {
		t.Fatalf("turn_total 透传结果不符: %+v", billEv)
	}
	// 验证 CostUSD 指针防御性拷贝
	cost = 999.0
	if *billEv.CostUSD != 0.0425 {
		t.Fatalf("CostUSD 未做值拷贝隔离: got=%v", *billEv.CostUSD)
	}

	// 3. CostUSD 为 nil 时保持 nil，绝不伪造
	noCostEv, ok := translateDriverFact("ag-2", "codex", spi.DriverFact{
		Kind:                 spi.DriverFactUsage,
		TurnID:               "turn-2",
		UsageScope:           spi.UsageScopeTurnTotal,
		BillableInputTokens:  5000,
		BillableOutputTokens: 300,
		CacheReadTokens:      10000,
	})
	if !ok || noCostEv.CostUSD != nil || noCostEv.FillRatio != nil {
		t.Fatalf("未上报 CostUSD 时必须保持 nil: ok=%v ev=%+v", ok, noCostEv)
	}

	// 4. 非法负值、NaN、Inf 与未知 UsageScope 严格拒绝
	negCost := -0.01
	nanCost := math.NaN()
	infCost := math.Inf(1)
	badFacts := []spi.DriverFact{
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, BillableInputTokens: -1},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, BillableOutputTokens: -1},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, CacheReadTokens: -1},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, CacheWriteTokens: -1},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, CostUSD: &negCost},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, CostUSD: &nanCost},
		{Kind: spi.DriverFactUsage, UsageScope: spi.UsageScopeTurnTotal, CostUSD: &infCost},
		{Kind: spi.DriverFactUsage, UsageScope: "bogus_scope", BillableInputTokens: 10},
	}
	for _, bf := range badFacts {
		if ev, ok := translateDriverFact("ag-bad", "claude", bf); ok {
			t.Fatalf("非法用量事实 %+v 必须被拒绝，实际翻译为 %+v", bf, ev)
		}
	}
}
