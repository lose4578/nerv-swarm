package arbiter

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

func intPtr(v int) *int           { return &v }
func floatPtr(v float64) *float64 { return &v }

// fakeClock 为测试提供线程安全的确定性可步进时钟。
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestMonitorNeverFabricatesNativeMetricsAndComputesBadge(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-1",
		AgentID:   "ag-1",
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Harness:   "codex",
		StartedAt: clk.Now(),
	})

	fp, ok := mon.Footprint("sw-1", "worker-1")
	if !ok {
		t.Fatal("期望读取到 worker-1 的初始 Footprint")
	}
	if fp.Badge != core.HealthBadgeFresh {
		t.Fatalf("初始标牌应为 FRESH，实际为 %s", fp.Badge)
	}
	if fp.CompactCount != nil || fp.FillRatio != nil {
		t.Fatalf("未收到原生事件时 CompactCount/FillRatio 必须为 nil，实际 compact=%v fill=%v", fp.CompactCount, fp.FillRatio)
	}

	// 大量 output_delta 绝不能被伪造为 FillRatio 或 CompactCount。
	for i := 0; i < 10; i++ {
		if alert, triggered := mon.Observe("sw-1", "worker-1", core.RunnerEvent{
			Kind:       core.RunnerEventOutputDelta,
			AgentID:    "ag-1",
			Text:       strings.Repeat("output ", 200),
			ObservedAt: clk.Now(),
		}); triggered || alert != nil {
			t.Fatalf("纯文本 output_delta 不应触发告警，实际触发: %+v", alert)
		}
	}
	fp, _ = mon.Footprint("sw-1", "worker-1")
	if fp.CompactCount != nil || fp.FillRatio != nil {
		t.Fatalf("output_delta 后仍不得伪造 CompactCount/FillRatio，实际 compact=%v fill=%v", fp.CompactCount, fp.FillRatio)
	}

	// 推进回合数验证 FRESH -> WARM -> AGING -> STALE 确定性演进。
	for i := 1; i <= 5; i++ {
		mon.Observe("sw-1", "worker-1", core.RunnerEvent{Kind: core.RunnerEventTurnDone, AgentID: "ag-1", ObservedAt: clk.Now()})
	}
	fp, _ = mon.Footprint("sw-1", "worker-1")
	if fp.Badge != core.HealthBadgeWarm {
		t.Fatalf("5 回合后标牌应为 WARM，实际为 %s", fp.Badge)
	}

	for i := 6; i <= 12; i++ {
		mon.Observe("sw-1", "worker-1", core.RunnerEvent{Kind: core.RunnerEventTurnDone, AgentID: "ag-1", ObservedAt: clk.Now()})
	}
	fp, _ = mon.Footprint("sw-1", "worker-1")
	if fp.Badge != core.HealthBadgeAging {
		t.Fatalf("12 回合后标牌应为 AGING，实际为 %s", fp.Badge)
	}

	for i := 13; i <= 25; i++ {
		mon.Observe("sw-1", "worker-1", core.RunnerEvent{Kind: core.RunnerEventTurnDone, AgentID: "ag-1", ObservedAt: clk.Now()})
	}
	fp, _ = mon.Footprint("sw-1", "worker-1")
	if fp.Badge != core.HealthBadgeStale {
		t.Fatalf("25 回合后标牌应为 STALE，实际为 %s", fp.Badge)
	}
	if fp.CompactCount != nil || fp.FillRatio != nil {
		t.Fatalf("无原生事件时即使 STALE 也必须保持 CompactCount/FillRatio 为 nil")
	}
}

func TestMonitorErrorFingerprintDeduplicationAndStreak(t *testing.T) {
	// 相同命令 + 仅时间戳/耗时/指针/临时目录不同的报错必须归一化为相同指纹。
	fp1 := NormalizeErrorFingerprint("go test ./pkg/foo", "2026-12-29T10:01:02Z FAIL TestCalc at /tmp/TestFoo111/a.go (0.12s) ptr=0x7f001 pid=1001")
	fp2 := NormalizeErrorFingerprint("  GO   TEST ./pkg/foo ", "2026-12-29T10:05:59Z FAIL TestCalc at /tmp/TestFoo999/a.go (1.45s) ptr=0xdeadbeef pid=9821")
	if fp1 == "" || fp1 != fp2 {
		t.Fatalf("同类报错应生成完全一致的确定性指纹，实际 fp1=%q fp2=%q", fp1, fp2)
	}

	// 不同命令即使报错泛化相同也应区分指纹。
	fpOtherCmd := NormalizeErrorFingerprint("go build ./pkg/bar", "exit status 1\nbuild failed")
	fpCmdA := NormalizeErrorFingerprint("go test ./pkg/foo", "exit status 1\nbuild failed")
	if fpOtherCmd == fpCmdA {
		t.Fatalf("不同命令不应命中相同错误指纹: %q", fpOtherCmd)
	}

	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-err",
		AgentID:   "ag-err",
		AgentName: "worker-err",
		Role:      core.AgentRoleWorker,
		Harness:   "claude",
		StartedAt: clk.Now(),
	})

	// 跨 3 个回合持续命中同指纹 TurnFailed：前两次不告警，第 3 次命中 L2 SignalErrorStreak。
	for i := 1; i <= 3; i++ {
		clk.Advance(time.Minute)
		mon.Observe("sw-err", "worker-err", core.RunnerEvent{
			Kind:       core.RunnerEventTurnStarted,
			AgentID:    "ag-err",
			ObservedAt: clk.Now(),
		})
		alert, triggered := mon.Observe("sw-err", "worker-err", core.RunnerEvent{
			Kind:       core.RunnerEventTurnFailed,
			AgentID:    "ag-err",
			Error:      fmt.Sprintf("2026-12-29T10:0%d:00Z FAIL TestX expected 1 got 2 (0.%ds)", i, i*11),
			ObservedAt: clk.Now(),
		})
		if i < 3 && triggered {
			t.Fatalf("第 %d 次同指纹失败不应提前触发告警: %+v", i, alert)
		}
		if i == 3 {
			if !triggered || alert == nil {
				t.Fatal("第 3 次同指纹失败必须触发 L2 SignalErrorStreak 告警")
			}
			if !hasSignal(alert.Signals, SignalLayerL2, SignalErrorStreak) {
				t.Fatalf("期望包含 L2/error_streak 信号，实际: %+v", alert.Signals)
			}
			if len(alert.RecentErrors) != 3 {
				t.Fatalf("期望保留 3 条客观报错证据，实际 %d", len(alert.RecentErrors))
			}
			if alert.RecentErrors[0].Command != "" {
				t.Fatalf("协议层 TurnFailed 不应凭空构造命令字段，实际为 %q", alert.RecentErrors[0].Command)
			}
		}
	}

	// 随后正常完成一回合（RunnerEventTurnDone）应清零 ErrorStreak 与 LastErrorFingerprint。
	mon.Observe("sw-err", "worker-err", core.RunnerEvent{
		Kind:       core.RunnerEventTurnDone,
		AgentID:    "ag-err",
		ObservedAt: clk.Now(),
	})
	fp, _ := mon.Footprint("sw-err", "worker-err")
	if fp.ErrorStreak != 0 || fp.LastErrorFingerprint != "" {
		t.Fatalf("正常回合完成后 ErrorStreak 与 LastErrorFingerprint 应清零，实际 streak=%d fp=%q", fp.ErrorStreak, fp.LastErrorFingerprint)
	}
}

func TestMonitorIgnoresRunnerEventToolCall(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-tool",
		AgentID:   "ag-tool",
		AgentName: "worker-tool",
		Role:      core.AgentRoleWorker,
		Harness:   "claude",
		StartedAt: clk.Now(),
	})

	// 连续注入各类 RunnerEventToolCall（报错、硬错关键字、编辑回环、git revert、artifact 引用）均必须静默忽略。
	toolEvents := []core.RunnerEvent{
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "bash", ToolArgs: `{"command":"go test ./..."}`, Error: "FAIL: compile error"},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "bash", ToolArgs: `{"command":"go test ./..."}`, Error: "FAIL: compile error"},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "bash", ToolArgs: `{"command":"go test ./..."}`, Error: "FAIL: compile error"},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "bash", ToolArgs: `{"command":"go test ./..."}`, Error: "CONTEXT_OVERFLOW: exceeded window"},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "edit_file", ToolArgs: `{"path":"pkg/a.go","content":"state-A"}`},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "edit_file", ToolArgs: `{"path":"pkg/a.go","content":"state-B"}`},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "edit_file", ToolArgs: `{"path":"pkg/a.go","content":"state-A"}`},
		{Kind: core.RunnerEventToolCall, AgentID: "ag-tool", ToolName: "bash", ToolArgs: `{"command":"git checkout -- pkg/a.go"}`, Text: "artifact://" + strings.Repeat("a", 64)},
	}
	for i, ev := range toolEvents {
		ev.ObservedAt = clk.Now()
		if alert, triggered := mon.Observe("sw-tool", "worker-tool", ev); triggered || alert != nil {
			t.Fatalf("第 %d 条 RunnerEventToolCall 必须被静默忽略，不得触发告警: %+v", i, alert)
		}
	}

	fp, ok := mon.Footprint("sw-tool", "worker-tool")
	if !ok {
		t.Fatal("期望读取到 worker-tool 的 Footprint")
	}
	if len(fp.TouchedPaths) != 0 {
		t.Fatalf("RunnerEventToolCall 不得污染 TouchedPaths，实际: %v", fp.TouchedPaths)
	}
	if fp.ErrorStreak != 0 || fp.AgeTurns != 0 || fp.Badge != core.HealthBadgeFresh {
		t.Fatalf("RunnerEventToolCall 不得修改错误计数、回合数或健康标牌，实际: %+v", fp)
	}
	if errs := mon.RecentErrors("sw-tool", "worker-tool"); len(errs) != 0 {
		t.Fatalf("RunnerEventToolCall 不得记录错误证据，实际: %+v", errs)
	}
	if refs := mon.ArtifactRefs("sw-tool", "worker-tool"); len(refs) != 0 {
		t.Fatalf("RunnerEventToolCall 不得解析文本中的 artifact 引用，实际: %v", refs)
	}

	// 未注册成员收到 RunnerEventToolCall 也不得自动创建监测轨迹。
	if alert, triggered := mon.Observe("sw-tool", "untracked-worker", core.RunnerEvent{
		Kind:       core.RunnerEventToolCall,
		AgentID:    "ag-untracked",
		ToolName:   "edit_file",
		ToolArgs:   `{"path":"pkg/b.go"}`,
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("未注册成员收到 RunnerEventToolCall 不应触发告警: %+v", alert)
	}
	if _, exists := mon.AgentSnapshot("sw-tool", "untracked-worker"); exists {
		t.Fatal("未注册成员收到 RunnerEventToolCall 不得创建监测轨迹")
	}
}

func TestMonitorCompactBaselineCombinedWithSymptomsAndL3Audit(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{
		AuditDuration:      20 * time.Minute,
		SoftDurationBudget: 30 * time.Minute,
		Now:                clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-cmp",
		AgentID:   "ag-cmp",
		AgentName: "worker-cmp",
		Role:      core.AgentRoleWorker,
		Harness:   "claude",
		StartedAt: clk.Now(),
	})

	// 尊重 Harness 原生 Auto-Compact：仅收到 compact_count=2 时更新标牌为 STALE，但不单独强杀告警。
	clk.Advance(5 * time.Minute)
	if alert, triggered := mon.Observe("sw-cmp", "worker-cmp", core.RunnerEvent{
		Kind:         core.RunnerEventCompacted,
		AgentID:      "ag-cmp",
		CompactCount: intPtr(2),
		ObservedAt:   clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("纯 L1 compact_count=2（无 L2 症状且未超 L3 抽检时长）不应单独告警: %+v", alert)
	}
	mon.Observe("sw-cmp", "worker-cmp", core.RunnerEvent{
		Kind:       core.RunnerEventUsage,
		AgentID:    "ag-cmp",
		FillRatio:  floatPtr(0.72),
		ObservedAt: clk.Now(),
	})
	fp, _ := mon.Footprint("sw-cmp", "worker-cmp")
	if fp.CompactCount == nil || *fp.CompactCount != 2 {
		t.Fatalf("期望真实 CompactCount=2，实际 %v", fp.CompactCount)
	}
	if fp.FillRatio == nil || *fp.FillRatio != 0.72 {
		t.Fatalf("期望真实 FillRatio=0.72，实际 %v", fp.FillRatio)
	}
	if fp.Badge != core.HealthBadgeStale {
		t.Fatalf("compact_count=2 后标牌应为 STALE，实际为 %s", fp.Badge)
	}

	// 组合场景 1：compact_count>=2 叠加 L2 同指纹连撞症状，告警中必须同时携带 L1 + L2 证据。
	for i := 1; i <= 3; i++ {
		alert, triggered := mon.Observe("sw-cmp", "worker-cmp", core.RunnerEvent{
			Kind:       core.RunnerEventTurnFailed,
			AgentID:    "ag-cmp",
			Error:      "panic: nil pointer dereference",
			ObservedAt: clk.Now(),
		})
		if i == 3 {
			if !triggered || alert == nil {
				t.Fatal("compact_count>=2 叠加 error_streak>=3 必须触发告警")
			}
			if !hasSignal(alert.Signals, SignalLayerL1, SignalAgingCompact) || !hasSignal(alert.Signals, SignalLayerL2, SignalErrorStreak) {
				t.Fatalf("告警必须同时包含 L1/aging_compact 与 L2/error_streak，实际: %+v", alert.Signals)
			}
		}
	}

	// 组合场景 2：推进至 21 分钟触发 L3 定期外部抽检信号。
	clk.Advance(16 * time.Minute)
	alert, triggered := mon.Evaluate("sw-cmp", "worker-cmp", clk.Now())
	if !triggered || alert == nil {
		t.Fatal("compact_count>=2 且运行超过 20min 必须触发 L3 定期抽检")
	}
	if !hasSignal(alert.Signals, SignalLayerL1, SignalAgingCompact) || !hasSignal(alert.Signals, SignalLayerL3, SignalPeriodicAudit) {
		t.Fatalf("期望同时包含 L1/aging_compact 与 L3/periodic_audit，实际: %+v", alert.Signals)
	}
}

func TestMonitorHardTriggersAndIgnoreArbiterRole(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}

	// Arbiter 角色严禁被监测。
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-1",
		AgentID:   "arb-1",
		AgentName: "arbiter-abc",
		Role:      core.AgentRoleArbiter,
		StartedAt: clk.Now(),
	})
	if alert, triggered := mon.Observe("sw-1", "arbiter-abc", core.RunnerEvent{
		Kind:       core.RunnerEventTurnFailed,
		AgentID:    "arb-1",
		Error:      "CONTEXT_OVERFLOW: token limit exceeded",
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("Arbiter 角色绝不应触发 Monitor 告警: %+v", alert)
	}

	// 未追踪或已主动注销的成员收到退出事件（含非零退出码）严禁复活僵尸轨迹或触发 SignalAbnormalExit。
	if alert, triggered := mon.Observe("sw-1", "already-killed", core.RunnerEvent{
		Kind:       core.RunnerEventExited,
		AgentID:    "ag-killed",
		ExitCode:   137,
		Error:      "signal:killed",
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("未追踪成员的退出事件不得触发异常退出告警: %+v", alert)
	}
	if _, exists := mon.AgentSnapshot("sw-1", "already-killed"); exists {
		t.Fatal("未追踪成员的退出事件不得在 Monitor 中复活僵尸轨迹")
	}

	// 硬触发：CONTEXT_OVERFLOW、LIMIT_REACHED 与异常退出必须标 Hard=true。
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-1",
		AgentID:   "ag-hard",
		AgentName: "worker-hard",
		Role:      core.AgentRoleWorker,
		StartedAt: clk.Now(),
	})

	cases := []struct {
		name     string
		ev       core.RunnerEvent
		wantKind SignalKind
	}{
		{
			name:     "CONTEXT_OVERFLOW",
			ev:       core.RunnerEvent{Kind: core.RunnerEventTurnFailed, AgentID: "ag-hard", Error: "context_overflow: exceeded window"},
			wantKind: SignalContextOverflow,
		},
		{
			name:     "LIMIT_REACHED",
			ev:       core.RunnerEvent{Kind: core.RunnerEventTurnFailed, AgentID: "ag-hard", Error: "LIMIT_REACHED: max turns"},
			wantKind: SignalLimitReached,
		},
		{
			name:     "ABNORMAL_EXIT",
			ev:       core.RunnerEvent{Kind: core.RunnerEventExited, AgentID: "ag-hard", ExitCode: 137, Error: "signal:SIGKILL"},
			wantKind: SignalAbnormalExit,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.ev.ObservedAt = clk.Now()
			alert, triggered := mon.Observe("sw-1", "worker-hard", tc.ev)
			if !triggered || alert == nil {
				t.Fatalf("%s 必须触发告警", tc.name)
			}
			if !alert.Hard {
				t.Fatalf("%s 告警 Hard 必须为 true", tc.name)
			}
			if !hasSignal(alert.Signals, SignalLayerL2, tc.wantKind) {
				t.Fatalf("%s 期望信号 %s，实际: %+v", tc.name, tc.wantKind, alert.Signals)
			}
		})
	}
}

func TestMonitorSoftBudgetStallAndContinueExtension(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{
		SoftTurnBudget:     10,
		SoftDurationBudget: 20 * time.Minute,
		StallDuration:      10 * time.Minute,
		StallTurns:         3,
		AuditDuration:      20 * time.Minute,
		Now:                clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-bud",
		AgentID:   "ag-bud",
		AgentName: "worker-bud",
		Role:      core.AgentRoleWorker,
		StartedAt: clk.Now(),
	})

	// 推进 15 分钟并产生有效 diff 进展，满 20 分钟时不应该触发停滞告警（距上次进展仅 5 分钟 < 10 分钟）。
	clk.Advance(15 * time.Minute)
	if alert, triggered := mon.RecordDiffStat("sw-bud", "worker-bud", core.WorktreeDiff{
		ChangedFiles: []string{"feature.go"},
		Insertions:   25,
		Dirty:        true,
	}); triggered || alert != nil {
		t.Fatalf("正常有效 diff 不应触发告警: %+v", alert)
	}
	clk.Advance(5 * time.Minute)
	if alert, triggered := mon.Evaluate("sw-bud", "worker-bud", clk.Now()); triggered || alert != nil {
		t.Fatalf("距上次有效进展仅 5 分钟，不应触发预算停滞告警: %+v", alert)
	}

	// 继续空转 11 分钟无任何新产出，触发 L2 SignalBudgetStalled。
	clk.Advance(11 * time.Minute)
	alert, triggered := mon.Evaluate("sw-bud", "worker-bud", clk.Now())
	if !triggered || alert == nil || !hasSignal(alert.Signals, SignalLayerL2, SignalBudgetStalled) {
		t.Fatalf("软时长超限且无新产出必须触发 L2/budget_stalled，实际: %+v", alert)
	}

	// continue 顺延预算后，在顺延窗口内不再重复告警。
	mon.ExtendBudget("sw-bud", "worker-bud", 10, 10*time.Minute)
	clk.Advance(5 * time.Minute)
	if again, trig := mon.Evaluate("sw-bud", "worker-bud", clk.Now()); trig || again != nil {
		t.Fatalf("顺延软预算后 5 分钟内不应重复告警: %+v", again)
	}
}

func TestMonitorWorktreeDiffOscillation(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-cyc",
		AgentID:   "ag-cyc",
		AgentName: "worker-cyc",
		Role:      core.AgentRoleWorker,
		StartedAt: clk.Now(),
	})

	// 场景 A：持续净增量推进不应误报震荡，且仅记录业务文件到 TouchedPaths（过滤 .git 元数据）。
	for i := 1; i <= 3; i++ {
		if alert, triggered := mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{
			ChangedFiles: []string{"pkg/a.go", ".git/index.lock"},
			Insertions:   i * 5,
			Dirty:        true,
		}); triggered || alert != nil {
			t.Fatalf("持续净增量 diff 不应触发震荡告警 (step=%d): %+v", i, alert)
		}
	}
	fp, _ := mon.Footprint("sw-cyc", "worker-cyc")
	if len(fp.TouchedPaths) != 1 || fp.TouchedPaths[0] != "pkg/a.go" {
		t.Fatalf("RecordDiffStat 应仅记录真实业务路径 pkg/a.go，实际: %v", fp.TouchedPaths)
	}

	// 场景 B：单文件工作树 diff 反复在历史签名之间回退（含空改动状态），触发 L2/edit_oscillation。
	mon.RecordProgress("sw-cyc", "worker-cyc", ProgressReport{Kind: "board_post", ObservedAt: clk.Now()})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"b.go"}, Insertions: 10, Dirty: true})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"b.go"}, Insertions: 0, Dirty: false})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"b.go"}, Insertions: 10, Dirty: true})
	alert, triggered := mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"b.go"}, Insertions: 0, Dirty: false})
	if !triggered || alert == nil || !hasSignal(alert.Signals, SignalLayerL2, SignalEditOscillation) {
		t.Fatalf("工作树 diff 反复回退历史状态应触发 L2/edit_oscillation，实际: %+v", alert)
	}
	if alert.OscillatingPath != "b.go" {
		t.Fatalf("期望震荡路径为 b.go，实际为 %q", alert.OscillatingPath)
	}

	// 场景 C：有效进展清空震荡后，单文件脏改动反复回退至完全干净（ChangedFiles 为空）同样可检测震荡。
	mon.RecordProgress("sw-cyc", "worker-cyc", ProgressReport{Kind: "artifact_put", ObservedAt: clk.Now()})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"c.go"}, Insertions: 8, Dirty: true})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{Dirty: false})
	mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{ChangedFiles: []string{"c.go"}, Insertions: 8, Dirty: true})
	alert2, trig2 := mon.RecordDiffStat("sw-cyc", "worker-cyc", core.WorktreeDiff{Dirty: false})
	if !trig2 || alert2 == nil || !hasSignal(alert2.Signals, SignalLayerL2, SignalEditOscillation) {
		t.Fatalf("单文件反复回退至干净工作树应触发 L2/edit_oscillation，实际: %+v", alert2)
	}
	if alert2.OscillatingPath != "c.go" {
		t.Fatalf("期望震荡路径为 c.go，实际为 %q", alert2.OscillatingPath)
	}
}

func hasSignal(signals []Signal, layer SignalLayer, kind SignalKind) bool {
	for _, s := range signals {
		if s.Layer == layer && s.Kind == kind {
			return true
		}
	}
	return false
}

// TestMonitorDonePostedIdleSuppressesStallAndDeductsIdleBudget 验证 P1-2：
// 1. 已通过 post(done=true) 结单待机 35m+ 的成员调用 Evaluate/EvaluateAll 零告警（不误报 L2/budget_stalled 与 L3/periodic_audit）；
// 2. 待机 35m 后收到新回合 RunnerEventTurnStarted 自动扣除空闲时长，不立刻误报，仅在实际活跃超时且无新进展后才正常告警；
// 3. 已正常退出（exited=true）的成员同样不触发时间类预算或抽检告警。
func TestMonitorDonePostedIdleSuppressesStallAndDeductsIdleBudget(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{
		SoftTurnBudget:     20,
		SoftDurationBudget: 20 * time.Minute,
		StallDuration:      10 * time.Minute,
		StallTurns:         3,
		AuditDuration:      20 * time.Minute,
		Now:                clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-idle",
		AgentID:   "ag-audit-1",
		AgentName: "audit-1",
		Role:      core.AgentRoleWorker,
		Harness:   "claude",
		StartedAt: clk.Now(),
	})

	// 先运行 5 分钟并达到 L1 compact_count=2，随后正式结单。
	clk.Advance(5 * time.Minute)
	if alert, triggered := mon.Observe("sw-idle", "audit-1", core.RunnerEvent{
		Kind:         core.RunnerEventCompacted,
		AgentID:      "ag-audit-1",
		CompactCount: intPtr(2),
		ObservedAt:   clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("纯 L1 compact_count=2 不应触发告警: %+v", alert)
	}
	mon.MarkDonePosted("sw-idle", "audit-1")

	// 结单紧随其后的 TurnDone 也不得触发任何告警。
	if alert, triggered := mon.Observe("sw-idle", "audit-1", core.RunnerEvent{
		Kind:       core.RunnerEventTurnDone,
		AgentID:    "ag-audit-1",
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("已结单成员 TurnDone 不得触发告警: %+v", alert)
	}

	// 已结单待机累计超过 35 分钟（含 15m/25m/35m/40m 多个检查点）：Evaluate 与 EvaluateAll 必须零告警。
	for _, step := range []time.Duration{15 * time.Minute, 10 * time.Minute, 10 * time.Minute, 5 * time.Minute} {
		clk.Advance(step)
		if alert, triggered := mon.Evaluate("sw-idle", "audit-1", clk.Now()); triggered || alert != nil {
			t.Fatalf("已结单待机期间 Evaluate 不得误报告警: %+v", alert)
		}
		if alerts := mon.EvaluateAll(clk.Now()); len(alerts) != 0 {
			t.Fatalf("已结单待机期间 EvaluateAll 不得误报告警，实际: %+v", alerts)
		}
	}

	// 待机 40 分钟后接到新任务（RunnerEventTurnStarted）：扣除 40 分钟空闲时长，绝不立刻误报。
	if alert, triggered := mon.Observe("sw-idle", "audit-1", core.RunnerEvent{
		Kind:       core.RunnerEventTurnStarted,
		AgentID:    "ag-audit-1",
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("待机后收到 TurnStarted 不应触发告警: %+v", alert)
	}
	clk.Advance(1 * time.Second)
	if alert, triggered := mon.Evaluate("sw-idle", "audit-1", clk.Now()); triggered || alert != nil {
		t.Fatalf("待机后新回合启动 1 秒内绝不得误报超时: %+v", alert)
	}

	// 新回合活跃运行 10 分钟（累计实际活跃仅 15 分钟 < 20 分钟预算）：仍不应误报。
	clk.Advance(10 * time.Minute)
	if alert, triggered := mon.Evaluate("sw-idle", "audit-1", clk.Now()); triggered || alert != nil {
		t.Fatalf("累计实际活跃仅 15 分钟不应提前触发超时告警: %+v", alert)
	}

	// 再推进 5 分钟（累计实际活跃满 20 分钟且无有效进展 15 分钟 >= 10 分钟）：必须正常触发 L2/budget_stalled。
	clk.Advance(5 * time.Minute)
	alert, triggered := mon.Evaluate("sw-idle", "audit-1", clk.Now())
	if !triggered || alert == nil {
		t.Fatal("恢复活跃并实际超过软时长预算后必须正常触发告警")
	}
	if !hasSignal(alert.Signals, SignalLayerL2, SignalBudgetStalled) {
		t.Fatalf("期望包含 L2/budget_stalled 信号，实际: %+v", alert.Signals)
	}

	// 已正常退出（exited=true 且未结单、exit_code=0）成员待机 35 分钟后 EvaluateAll 也必须零告警。
	mon.RegisterAgent(AgentMeta{
		SwarmID:   "sw-idle",
		AgentID:   "ag-exited",
		AgentName: "worker-exited",
		Role:      core.AgentRoleWorker,
		Harness:   "codex",
		StartedAt: clk.Now(),
	})
	if alert, triggered := mon.Observe("sw-idle", "worker-exited", core.RunnerEvent{
		Kind:       core.RunnerEventExited,
		AgentID:    "ag-exited",
		ExitCode:   0,
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("exit_code=0 正常退出不应触发告警: %+v", alert)
	}
	clk.Advance(35 * time.Minute)
	if alert, triggered := mon.Evaluate("sw-idle", "worker-exited", clk.Now()); triggered || alert != nil {
		t.Fatalf("已退出成员 Evaluate 不应触发停滞或抽检告警: %+v", alert)
	}
}
