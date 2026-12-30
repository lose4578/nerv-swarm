package storage

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

func floatPtr(v float64) *float64 { return &v }

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

// TestUsageLedgerIdempotentUpsertAggregationAndCoverage 验证 vnext_usage_ledger：
// 1. 按 (swarm_id, agent_name, turn_id) 幂等落盘与分步合并（usage 先于 TurnDone 或晚于 TurnDone）；
// 2. 按蜂群与按成员精确聚合 Token、缓存、已知费用、未知费用回合数与均值耗时；
// 3. 混合上报与未上报驱动时诚实返回 partial/full/none，跨蜂群严格隔离。
func TestUsageLedgerIdempotentUpsertAggregationAndCoverage(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)

	// 1. worker-claude turn-1：先写计费数据，再补写 TurnDone 耗时 -> 应合并为 1 条记录且不丢字段
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:              "sw-u1",
		AgentName:            "worker-claude",
		AgentID:              "ag-c",
		TurnID:               "turn-1",
		Harness:              "claude",
		Model:                "claude-sonnet-4-6",
		UsageReported:        true,
		BillableInputTokens:  1000,
		BillableOutputTokens: 250,
		CacheReadTokens:      15000,
		CacheWriteTokens:     500,
		CostUSD:              floatPtr(0.0215),
		CostSource:           "native",
		CreatedAt:            t0,
		UpdatedAt:            t0,
	}); err != nil {
		t.Fatalf("首次 RecordUsage(turn-1) 失败: %v", err)
	}
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:    "sw-u1",
		AgentName:  "worker-claude",
		TurnID:     "turn-1",
		DurationMs: 1800,
		UpdatedAt:  t0.Add(2 * time.Second),
	}); err != nil {
		t.Fatalf("补充耗时 RecordUsage(turn-1) 失败: %v", err)
	}
	// 同 turn-1 幂等重放，绝不双计
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:              "sw-u1",
		AgentName:            "worker-claude",
		AgentID:              "ag-c",
		TurnID:               "turn-1",
		Harness:              "claude",
		Model:                "claude-sonnet-4-6",
		UsageReported:        true,
		BillableInputTokens:  1000,
		BillableOutputTokens: 250,
		CacheReadTokens:      15000,
		CacheWriteTokens:     500,
		CostUSD:              floatPtr(0.0215),
		CostSource:           "native",
		DurationMs:           1800,
		UpdatedAt:            t0.Add(3 * time.Second),
	}); err != nil {
		t.Fatalf("幂等重放 RecordUsage(turn-1) 失败: %v", err)
	}

	// 2. worker-claude turn-2：未知模型（上报 Token 但 CostUSD==nil），同时测试先写耗时再晚到用量
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:    "sw-u1",
		AgentName:  "worker-claude",
		TurnID:     "turn-2",
		Harness:    "claude",
		Model:      "custom-unknown",
		DurationMs: 1200,
		CreatedAt:  t0.Add(10 * time.Second),
	}); err != nil {
		t.Fatalf("写入耗时 RecordUsage(turn-2) 失败: %v", err)
	}
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:              "sw-u1",
		AgentName:            "worker-claude",
		TurnID:               "turn-2",
		UsageReported:        true,
		BillableInputTokens:  2000,
		BillableOutputTokens: 300,
		CacheReadTokens:      5000,
		UpdatedAt:            t0.Add(11 * time.Second),
	}); err != nil {
		t.Fatalf("晚到用量 RecordUsage(turn-2) 失败: %v", err)
	}

	// 3. worker-sdk turn-1：未上报原生用量的驱动，仅记录耗时
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:       "sw-u1",
		AgentName:     "worker-sdk",
		AgentID:       "ag-s",
		TurnID:        "sdk-turn-1",
		Harness:       "sdk",
		UsageReported: false,
		DurationMs:    600,
		CreatedAt:     t0.Add(20 * time.Second),
	}); err != nil {
		t.Fatalf("写入无用量驱动 RecordUsage 失败: %v", err)
	}

	// 4. 其他蜂群记录（验证严格按 swarm_id 隔离）
	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:              "sw-other",
		AgentName:            "worker-x",
		TurnID:               "t-x",
		UsageReported:        true,
		BillableInputTokens:  99999,
		BillableOutputTokens: 9999,
		CostUSD:              floatPtr(9.99),
		DurationMs:           5000,
	}); err != nil {
		t.Fatalf("写入其他蜂群 RecordUsage 失败: %v", err)
	}

	// 校验聚合结果
	swarmSum, byAgent, err := st.GetSwarmUsage(ctx, "sw-u1")
	if err != nil {
		t.Fatalf("GetSwarmUsage 失败: %v", err)
	}
	if swarmSum.Turns != 3 || swarmSum.UsageReportedTurns != 2 ||
		swarmSum.BillableInputTokens != 3000 || swarmSum.BillableOutputTokens != 550 ||
		swarmSum.CacheReadTokens != 20000 || swarmSum.CacheWriteTokens != 500 ||
		!almostEqual(swarmSum.KnownCostUSD, 0.0215, 1e-9) ||
		swarmSum.CostKnownTurns != 1 || swarmSum.CostUnknownTurns != 2 ||
		swarmSum.TotalDurationMs != 3600 || swarmSum.AvgDurationMs != 1200 ||
		swarmSum.UsageCoverage != core.UsageCoveragePartial {
		t.Fatalf("蜂群聚合 UsageSummary 不符: %+v", swarmSum)
	}

	cSum := byAgent["worker-claude"]
	if cSum.Turns != 2 || cSum.UsageReportedTurns != 2 || cSum.UsageCoverage != core.UsageCoverageFull ||
		cSum.BillableInputTokens != 3000 || cSum.BillableOutputTokens != 550 ||
		cSum.CacheReadTokens != 20000 || cSum.CacheWriteTokens != 500 ||
		!almostEqual(cSum.KnownCostUSD, 0.0215, 1e-9) || cSum.CostKnownTurns != 1 || cSum.CostUnknownTurns != 1 ||
		cSum.TotalDurationMs != 3000 || cSum.AvgDurationMs != 1500 {
		t.Fatalf("worker-claude 聚合不符: %+v", cSum)
	}

	sSum := byAgent["worker-sdk"]
	if sSum.Turns != 1 || sSum.UsageReportedTurns != 0 || sSum.UsageCoverage != core.UsageCoverageNone ||
		sSum.KnownCostUSD != 0 || sSum.CostUnknownTurns != 1 || sSum.TotalDurationMs != 600 || sSum.AvgDurationMs != 600 {
		t.Fatalf("worker-sdk 聚合不符: %+v", sSum)
	}

	// 校验 ListUsageRecords（全群与单成员）
	allRecs, err := st.ListUsageRecords(ctx, "sw-u1", "")
	if err != nil || len(allRecs) != 3 {
		t.Fatalf("ListUsageRecords(sw-u1) 异常: len=%d err=%v", len(allRecs), err)
	}
	if allRecs[0].TurnID != "turn-1" || allRecs[0].DurationMs != 1800 || allRecs[0].CostUSD == nil || *allRecs[0].CostUSD != 0.0215 {
		t.Fatalf("turn-1 合并记录不符: %+v", allRecs[0])
	}
	if allRecs[1].TurnID != "turn-2" || allRecs[1].DurationMs != 1200 || allRecs[1].CostUSD != nil || !allRecs[1].UsageReported {
		t.Fatalf("turn-2 合并记录不符: %+v", allRecs[1])
	}

	sdkRecs, err := st.ListUsageRecords(ctx, "sw-u1", "worker-sdk")
	if err != nil || len(sdkRecs) != 1 || sdkRecs[0].TurnID != "sdk-turn-1" {
		t.Fatalf("ListUsageRecords(worker-sdk) 异常: recs=%+v err=%v", sdkRecs, err)
	}

	// 空蜂群聚合诚实返回 UsageCoverageNone
	emptySum, emptyMap, err := st.GetSwarmUsage(ctx, "sw-empty")
	if err != nil || emptySum.Turns != 0 || emptySum.UsageCoverage != core.UsageCoverageNone || len(emptyMap) != 0 {
		t.Fatalf("空蜂群聚合异常: sum=%+v map=%+v err=%v", emptySum, emptyMap, err)
	}

	// 非法参数报错校验
	badRecs := []core.UsageRecord{
		{AgentName: "w", TurnID: "t"},
		{SwarmID: "s", TurnID: "t"},
		{SwarmID: "s", AgentName: "w"},
		{SwarmID: "s", AgentName: "w", TurnID: "t", BillableInputTokens: -1},
		{SwarmID: "s", AgentName: "w", TurnID: "t", DurationMs: -1},
		{SwarmID: "s", AgentName: "w", TurnID: "t", CostUSD: floatPtr(-0.5)},
		{SwarmID: "s", AgentName: "w", TurnID: "t", CostUSD: floatPtr(math.NaN())},
	}
	for _, br := range badRecs {
		if err := st.RecordUsage(ctx, br); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法 UsageRecord %+v 期望 ErrInvalidArgument，实际 %v", br, err)
		}
	}
	if _, _, err := st.GetSwarmUsage(ctx, " "); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 swarmID GetSwarmUsage 期望 ErrInvalidArgument，实际 %v", err)
	}
	if _, err := st.ListUsageRecords(ctx, "", ""); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 swarmID ListUsageRecords 期望 ErrInvalidArgument，实际 %v", err)
	}
}

// TestUsageLedgerMigrationUpgradeFromV3 验证从 v3 历史库无缝升级至 v4（vnext_usage_ledger）且不破坏旧表。
func TestUsageLedgerMigrationUpgradeFromV3(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	v3Migrations := storageMigrations()[:3]
	projV3, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir, dbFilename),
		Migrations: v3Migrations,
	})
	if err != nil {
		t.Fatalf("创建 v3 历史库失败: %v", err)
	}
	if err := projV3.Close(); err != nil {
		t.Fatalf("关闭 v3 库失败: %v", err)
	}

	st, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("升级至 v4 打开 SQLiteStore 失败: %v", err)
	}
	defer func() { _ = st.Close() }()

	if err := st.RecordUsage(ctx, core.UsageRecord{
		SwarmID:             "sw-v4",
		AgentName:           "coder",
		TurnID:              "t1",
		UsageReported:       true,
		BillableInputTokens: 500,
		DurationMs:          300,
	}); err != nil {
		t.Fatalf("升级 v4 后写入台账失败: %v", err)
	}
	sum, _, err := st.GetSwarmUsage(ctx, "sw-v4")
	if err != nil || sum.Turns != 1 || sum.BillableInputTokens != 500 {
		t.Fatalf("升级 v4 后聚合查询失败: sum=%+v err=%v", sum, err)
	}
}
