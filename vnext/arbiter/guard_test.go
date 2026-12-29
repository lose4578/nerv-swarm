package arbiter

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

func TestGuardColdStartGraceAndHardBypass(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	g, err := NewGuard(GuardConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Guard 失败: %v", err)
	}
	started := clk.Now()

	// 冷启动第 1 分钟、第 1 回合的非致命软信号必须被抑制（防 TDD 红测误报）。
	clk.Advance(time.Minute)
	dec := g.TryAcquire(GuardRequest{
		SwarmID:   "sw-1",
		SliceID:   "worker-1",
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Hard:      false,
		AgeTurns:  1,
		StartedAt: started,
		Now:       clk.Now(),
	})
	if dec.Allowed || dec.Action != GuardColdStartGrace {
		t.Fatalf("冷启动期内软信号应返回 GuardColdStartGrace，实际 action=%s allowed=%v", dec.Action, dec.Allowed)
	}

	// 冷启动期内的硬触发（CONTEXT_OVERFLOW/崩溃）必须绕过宽限立即放行。
	hardDec := g.TryAcquire(GuardRequest{
		SwarmID:   "sw-1",
		SliceID:   "worker-1",
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Hard:      true,
		AgeTurns:  1,
		StartedAt: started,
		Now:       clk.Now(),
	})
	if !hardDec.Allowed || hardDec.Action != GuardAllow {
		t.Fatalf("冷启动期内硬触发应直接放行，实际 action=%s allowed=%v", hardDec.Action, hardDec.Allowed)
	}
	hardDec.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})

	// 推进超过 3 回合且越过冷却窗后，软信号正常放行。
	clk.Advance(6 * time.Minute)
	afterDec := g.TryAcquire(GuardRequest{
		SwarmID:   "sw-1",
		SliceID:   "worker-1",
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Hard:      false,
		AgeTurns:  4,
		StartedAt: started,
		Now:       clk.Now(),
	})
	if !afterDec.Allowed || afterDec.Action != GuardAllow {
		t.Fatalf("离开冷启动与冷却窗后应放行，实际 action=%s reason=%s", afterDec.Action, afterDec.Reason)
	}
	afterDec.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})
}

func TestGuardSingleFlightCoalescingConcurrency(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	g, err := NewGuard(GuardConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Guard 失败: %v", err)
	}
	started := clk.Now().Add(-10 * time.Minute)

	const goroutines = 16
	var allowedCount atomic.Int32
	var coalescedCount atomic.Int32
	var winnerLease *GuardLease
	var winnerMu sync.Mutex
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			<-startGate
			dec := g.TryAcquire(GuardRequest{
				SwarmID:   "sw-sf",
				SliceID:   "slice-a",
				AgentName: "worker-a",
				Role:      core.AgentRoleWorker,
				AgeTurns:  10,
				StartedAt: started,
				Signals:   []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "err"}},
				Now:       clk.Now(),
			})
			switch dec.Action {
			case GuardAllow:
				allowedCount.Add(1)
				winnerMu.Lock()
				winnerLease = dec.Lease
				winnerMu.Unlock()
			case GuardCoalesced:
				coalescedCount.Add(1)
			default:
				t.Errorf("并发单飞中出现非预期结论: %s (%s)", dec.Action, dec.Reason)
			}
		}(i)
	}

	close(startGate)
	wg.Wait()

	if allowedCount.Load() != 1 {
		t.Fatalf("单飞锁必须精确仅放行 1 次，实际放行 %d 次", allowedCount.Load())
	}
	if coalescedCount.Load() != goroutines-1 {
		t.Fatalf("其余 %d 次并发触发应全部合并，实际合并 %d 次", goroutines-1, coalescedCount.Load())
	}
	if winnerLease.MergedCount() != goroutines-1 {
		t.Fatalf("租约记录合并计数应为 %d，实际 %d", goroutines-1, winnerLease.MergedCount())
	}
	winnerLease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})
	if g.ActiveArbiters("sw-sf") != 0 {
		t.Fatalf("释放租约后活跃 Arbiter 应归零，实际 %d", g.ActiveArbiters("sw-sf"))
	}
}

func TestGuardCooldownResetAndSliceReplacementCap(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	g, err := NewGuard(GuardConfig{
		Cooldown:                5 * time.Minute,
		MaxReplacementsPerSlice: 2,
		Now:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Guard 失败: %v", err)
	}
	started := clk.Now().Add(-10 * time.Minute)

	// 第 1 次换血。
	d1 := g.TryAcquire(GuardRequest{SwarmID: "sw-cap", SliceID: "s1", AgentName: "w1", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	if !d1.Allowed {
		t.Fatalf("第 1 次申请应放行，实际: %s", d1.Action)
	}
	d1.Lease.Release(GuardOutcome{Applied: true, Replaced: true, Reason: "第 1 次死循环换血", CompletedAt: clk.Now()})

	// 冷却窗（2 分钟 < 5 分钟）内应被抑制。
	clk.Advance(2 * time.Minute)
	coolDec := g.TryAcquire(GuardRequest{SwarmID: "sw-cap", SliceID: "s1", AgentName: "w1-r1", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	if coolDec.Allowed || coolDec.Action != GuardCooldown {
		t.Fatalf("冷却窗内应返回 GuardCooldown，实际 %s", coolDec.Action)
	}

	// 新进展重置冷却窗后立即允许第 2 次换血。
	g.NotifyProgress("sw-cap", "s1")
	d2 := g.TryAcquire(GuardRequest{SwarmID: "sw-cap", SliceID: "s1", AgentName: "w1-r1", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	if !d2.Allowed {
		t.Fatalf("进展重置冷却窗后第 2 次申请应放行，实际 %s", d2.Action)
	}
	d2.Lease.Release(GuardOutcome{Applied: true, Replaced: true, Reason: "第 2 次震荡换血", CompletedAt: clk.Now()})

	if g.Replacements("sw-cap", "s1") != 2 {
		t.Fatalf("累计换血次数应为 2，实际 %d", g.Replacements("sw-cap", "s1"))
	}

	// 越过冷却窗后第 3 次告警：已达换血上限 2 次，必须直接升级为聚合 escalate_human，不再消耗 LLM 裁判名额。
	clk.Advance(6 * time.Minute)
	totalBefore := g.TotalArbiters("sw-cap")
	d3 := g.TryAcquire(GuardRequest{
		SwarmID:   "sw-cap",
		SliceID:   "s1",
		AgentName: "w1-r2",
		Role:      core.AgentRoleWorker,
		AgeTurns:  5,
		StartedAt: started,
		Signals:   []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "重复编译错误"}},
		Now:       clk.Now(),
	})
	if d3.Allowed || d3.Action != GuardEscalateHuman {
		t.Fatalf("累计换血达 2 次后应直接返回 GuardEscalateHuman，实际 action=%s allowed=%v", d3.Action, d3.Allowed)
	}
	if d3.EscalationVerdict == nil || d3.EscalationVerdict.Decision != core.ArbiterDecisionEscalateHuman {
		t.Fatalf("必须附带合法聚合 escalate_human 裁决，实际: %+v", d3.EscalationVerdict)
	}
	if err := d3.EscalationVerdict.Validate(); err != nil {
		t.Fatalf("自动生成的聚合 escalate_human 裁决校验失败: %v", err)
	}
	if g.TotalArbiters("sw-cap") != totalBefore {
		t.Fatalf("自动升级不应消耗 Swarm Arbiter LLM 总配额，前=%d 后=%d", totalBefore, g.TotalArbiters("sw-cap"))
	}
	d3.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})
}

func TestGuardSwarmConcurrencyAndTotalCapsAndAntiRecursion(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	g, err := NewGuard(GuardConfig{
		MaxConcurrentArbiters: 2,
		MaxArbitersPerSwarm:   6,
		Now:                   clk.Now,
	})
	if err != nil {
		t.Fatalf("创建 Guard 失败: %v", err)
	}
	started := clk.Now().Add(-10 * time.Minute)

	// 反套娃深度锁：Arbiter 角色或 ArbiterDepth >= 1 一律硬拒绝。
	arbDec := g.TryAcquire(GuardRequest{
		SwarmID:   "sw-lim",
		SliceID:   "arbiter-1",
		AgentName: "arbiter-1",
		Role:      core.AgentRoleArbiter,
		Hard:      true,
		AgeTurns:  99,
		StartedAt: started,
		Now:       clk.Now(),
	})
	if arbDec.Allowed || arbDec.Action != GuardRejectedArbiterRole {
		t.Fatalf("Arbiter 角色必须被防递归锁硬拒，实际 %s", arbDec.Action)
	}
	depthDec := g.TryAcquire(GuardRequest{
		SwarmID:      "sw-lim",
		SliceID:      "s-depth",
		AgentName:    "worker-depth",
		Role:         core.AgentRoleWorker,
		ArbiterDepth: 1,
		Hard:         true,
		AgeTurns:     99,
		StartedAt:    started,
		Now:          clk.Now(),
	})
	if depthDec.Allowed || depthDec.Action != GuardRejectedArbiterRole {
		t.Fatalf("ArbiterDepth>=1 必须被防递归锁硬拒，实际 %s", depthDec.Action)
	}

	// 并发硬顶：同一 Swarm 同时最多 2 个活跃 Arbiter，第 3 个切片被挡在并发硬顶外。
	d1 := g.TryAcquire(GuardRequest{SwarmID: "sw-lim", SliceID: "s1", AgentName: "w1", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	d2 := g.TryAcquire(GuardRequest{SwarmID: "sw-lim", SliceID: "s2", AgentName: "w2", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	d3 := g.TryAcquire(GuardRequest{SwarmID: "sw-lim", SliceID: "s3", AgentName: "w3", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	if !d1.Allowed || !d2.Allowed {
		t.Fatalf("前 2 个并发切片应全部放行，实际 d1=%s d2=%s", d1.Action, d2.Action)
	}
	if d3.Allowed || d3.Action != GuardSwarmConcurrencyCap {
		t.Fatalf("第 3 个并发切片应命中并发硬顶 GuardSwarmConcurrencyCap，实际 %s", d3.Action)
	}
	d1.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})
	d2.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})

	// 总次数硬顶：再执行 4 次达到 6/6，第 7 次必须命中 GuardSwarmQuotaExhausted。
	for i := 3; i <= 6; i++ {
		d := g.TryAcquire(GuardRequest{
			SwarmID:   "sw-lim",
			SliceID:   "s-" + string(rune('a'+i)),
			AgentName: "w-" + string(rune('a'+i)),
			Role:      core.AgentRoleWorker,
			AgeTurns:  5,
			StartedAt: started,
			Now:       clk.Now(),
		})
		if !d.Allowed {
			t.Fatalf("第 %d 次未达总上限，应放行，实际 %s", i, d.Action)
		}
		d.Lease.Release(GuardOutcome{Applied: true, CompletedAt: clk.Now()})
	}

	d7 := g.TryAcquire(GuardRequest{SwarmID: "sw-lim", SliceID: "s-over", AgentName: "w-over", Role: core.AgentRoleWorker, AgeTurns: 5, StartedAt: started, Now: clk.Now()})
	if d7.Allowed || d7.Action != GuardSwarmQuotaExhausted {
		t.Fatalf("第 7 次应命中 Swarm 总配额硬顶 GuardSwarmQuotaExhausted，实际 %s", d7.Action)
	}
}
