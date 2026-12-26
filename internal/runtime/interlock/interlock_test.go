package interlock

import (
	"testing"
	"time"
)

func TestLimiterSlidingWindowAndAggregation(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	lim := New(Config{
		Window:              10 * time.Minute,
		MaxWakeupsPerWindow: 2,
		MaxCausalDepth:      3,
		AggregateTTL:        5 * time.Minute,
		Now:                 func() time.Time { return now },
	})

	key := Key{OwnerID: "alice", NodeID: "node-1", AgentID: "worker-1"}
	if got := lim.Remaining(key); got != 2 {
		t.Fatalf("初始剩余唤醒次数应为 2，实际 %d", got)
	}

	d1 := lim.Allow(key, 1)
	if !d1.Allowed || d1.Remaining != 1 {
		t.Fatalf("第 1 次应放行且剩余 1，实际 %+v", d1)
	}
	d2 := lim.Allow(key, 2)
	if !d2.Allowed || d2.Remaining != 0 {
		t.Fatalf("第 2 次应放行且剩余 0，实际 %+v", d2)
	}

	// 第 3、4 次触发窗口熔断并聚合计数，不刷爆 Inbox。
	d3 := lim.Allow(key, 1)
	if d3.Allowed || d3.AggregatedCount != 1 {
		t.Fatalf("第 3 次应被联锁拦截且聚合计数=1，实际 %+v", d3)
	}
	d4 := lim.Allow(key, 1)
	if d4.Allowed || d4.AggregatedCount != 2 {
		t.Fatalf("第 4 次应聚合计数=2，实际 %+v", d4)
	}

	// 因果深度超限直接拒绝。
	other := Key{OwnerID: "alice", NodeID: "node-1", AgentID: "worker-2"}
	dDepth := lim.Allow(other, 4)
	if dDepth.Allowed || dDepth.AggregatedCount != 1 {
		t.Fatalf("因果深度超限应被拦截，实际 %+v", dDepth)
	}

	// 时间推进越过滑动窗后自动恢复配额。
	now = now.Add(11 * time.Minute)
	if got := lim.Remaining(key); got != 2 {
		t.Fatalf("滑动窗过期后应恢复为 2，实际 %d", got)
	}
	if d5 := lim.Allow(key, 1); !d5.Allowed {
		t.Fatalf("滑窗恢复后应放行，实际 %+v", d5)
	}

	// 人工 Reset 立即恢复。
	lim.Reset(other)
	if cnt, _ := lim.AggregatedCount(other); cnt != 0 {
		t.Fatalf("Reset 后聚合计数应归零，实际 %d", cnt)
	}
}
