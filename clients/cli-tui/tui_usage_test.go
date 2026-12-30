package clitui

import (
	"math"
	"strings"
	"testing"
)

func TestFormatUsageHonestCostAndCoverage(t *testing.T) {
	t.Parallel()

	// 1. cost_known_turns == 0 时绝不伪造 $0.00（即便已上报 Token）
	tokenOnly := &UsageSummary{
		Turns:                3,
		UsageReportedTurns:   3,
		BillableInputTokens:  4200,
		BillableOutputTokens: 980,
		CacheReadTokens:      15000,
		CacheWriteTokens:     500,
		KnownCostUSD:         0,
		CostKnownTurns:       0,
		CostUnknownTurns:     3,
		TotalDurationMs:      6400,
		AvgDurationMs:        2133,
		UsageCoverage:        "full",
	}
	costCompact, _ := formatUsageCostCompact(tokenOnly)
	costDetail, _ := formatUsageCostDetail(tokenOnly)
	inline := formatUsageInline(tokenOnly, true, true)
	for name, got := range map[string]string{
		"compact": costCompact,
		"detail":  costDetail,
		"inline":  inline,
	} {
		if strings.Contains(got, "$0.00") || strings.Contains(got, "$0") {
			t.Fatalf("%s 在 cost_known_turns==0 时伪造了零费用: %q", name, got)
		}
		if !strings.Contains(got, "未知") {
			t.Fatalf("%s 在 cost_known_turns==0 时应诚实展示未知: %q", name, got)
		}
	}
	if !strings.Contains(inline, "Tok 4.2k/980 缓15.5k") || !strings.Contains(inline, "6.4s") || !strings.Contains(inline, "[完整]") {
		t.Fatalf("tokenOnly 紧凑遥测文本不符: %q", inline)
	}

	// 2. usage_coverage == "none" 时绝不伪造 0/0 Token 或 $0.00
	noneUsage := &UsageSummary{
		Turns:              2,
		UsageReportedTurns: 0,
		CostKnownTurns:     0,
		CostUnknownTurns:   2,
		TotalDurationMs:    1800,
		AvgDurationMs:      900,
		UsageCoverage:      "none",
	}
	noneInline := formatUsageInline(noneUsage, true, true)
	if !strings.Contains(noneInline, "Tok 未上报") || !strings.Contains(noneInline, "$未知") || !strings.Contains(noneInline, "1.8s") || !strings.Contains(noneInline, "[未上报]") {
		t.Fatalf("none 覆盖度紧凑文本不符: %q", noneInline)
	}
	if strings.Contains(noneInline, "$0") || strings.Contains(noneInline, "0/0") {
		t.Fatalf("none 覆盖度不应伪造零值: %q", noneInline)
	}

	// 3. partial 覆盖度 + 部分已知费用应显式带 "+" 与 "[部分]"
	partialUsage := &UsageSummary{
		Turns:                3,
		UsageReportedTurns:   2,
		BillableInputTokens:  3000,
		BillableOutputTokens: 600,
		CacheReadTokens:      15000,
		CacheWriteTokens:     500,
		KnownCostUSD:         0.045,
		CostKnownTurns:       2,
		CostUnknownTurns:     1,
		TotalDurationMs:      125000,
		AvgDurationMs:        41666,
		UsageCoverage:        "partial",
	}
	partCost, partTone := formatUsageCostCompact(partialUsage)
	if partCost != "$0.045+" || partTone != toneWarn {
		t.Fatalf("部分费用紧凑格式不符: text=%q tone=%v", partCost, partTone)
	}
	partDetail, _ := formatUsageCostDetail(partialUsage)
	if !strings.Contains(partDetail, "$0.045") || !strings.Contains(partDetail, "已知 2/3 轮") || !strings.Contains(partDetail, "1 轮未知") {
		t.Fatalf("部分费用详情格式不符: %q", partDetail)
	}
	partInline := formatUsageInline(partialUsage, true, true)
	if !strings.Contains(partInline, "Tok 3k/600 缓15.5k") || !strings.Contains(partInline, "$0.045+") || !strings.Contains(partInline, "2m5s") || !strings.Contains(partInline, "[部分]") {
		t.Fatalf("部分覆盖紧凑格式不符: %q", partInline)
	}

	// 4. full 覆盖度 + 全部已知费用
	fullUsage := &UsageSummary{
		Turns:                2,
		UsageReportedTurns:   2,
		BillableInputTokens:  1200000,
		BillableOutputTokens: 25000,
		KnownCostUSD:         1.25,
		CostKnownTurns:       2,
		CostUnknownTurns:     0,
		TotalDurationMs:      900,
		AvgDurationMs:        450,
		UsageCoverage:        "full",
	}
	fullCost, fullTone := formatUsageCostCompact(fullUsage)
	if fullCost != "$1.25" || fullTone != toneOK {
		t.Fatalf("完整费用紧凑格式不符: text=%q tone=%v", fullCost, fullTone)
	}
	fullInline := formatUsageInline(fullUsage, true, true)
	if !strings.Contains(fullInline, "Tok 1.2M/25k") || !strings.Contains(fullInline, "$1.25") || !strings.Contains(fullInline, "900ms") || !strings.Contains(fullInline, "[完整]") {
		t.Fatalf("完整覆盖紧凑格式不符: %q", fullInline)
	}

	// 5. 空/零回合摘要返回空字符串，不产生噪音
	if got := formatUsageInline(nil, true, true); got != "" {
		t.Fatalf("nil 摘要应返回空串，实际 %q", got)
	}
	if got := formatUsageInline(&UsageSummary{Turns: 0}, true, true); got != "" {
		t.Fatalf("零回合摘要应返回空串，实际 %q", got)
	}

	// 6. 汇总多个摘要时准确保持覆盖度与费用计数
	agg := aggregateUsageSummaries([]*UsageSummary{fullUsage, noneUsage, nil})
	if agg == nil || agg.Turns != 4 || agg.UsageReportedTurns != 2 || agg.UsageCoverage != "partial" ||
		agg.CostKnownTurns != 2 || agg.CostUnknownTurns != 2 || math.Abs(agg.KnownCostUSD-1.25) > 1e-9 ||
		agg.TotalDurationMs != 2700 || agg.AvgDurationMs != 675 {
		t.Fatalf("aggregateUsageSummaries 聚合异常: %+v", agg)
	}
}
