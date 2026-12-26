// Package interlock 实现 M4 Layer A 每 Agent 本地滑动时间窗回路联锁与因果深度限流。
package interlock

import (
	"fmt"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

const (
	// DefaultWindow 默认滑动统计时间窗（10 分钟）。
	DefaultWindow = 10 * time.Minute
	// DefaultMaxWakeupsPerWindow 默认每 Agent 在时间窗内允许的最大唤醒次数。
	DefaultMaxWakeupsPerWindow = 20
	// DefaultMaxCausalDepth 默认沿 parents 链允许的最大连续自动触发深度。
	DefaultMaxCausalDepth = 12
	// DefaultAggregateTTL 默认聚合告警阻塞项有效期。
	DefaultAggregateTTL = 10 * time.Minute
)

// Config 配置 Layer A 每 Agent 本地回路联锁参数。
type Config struct {
	Window              time.Duration
	MaxWakeupsPerWindow uint32
	MaxCausalDepth      uint32
	AggregateTTL        time.Duration
	Now                 func() time.Time
}

// Key 标识联锁计数作用域 (owner_id, node_id, agent_id)。
type Key struct {
	OwnerID string
	NodeID  string
	AgentID string
}

// Decision 描述一次唤醒准入联锁判定结果。
type Decision struct {
	Allowed         bool
	Reason          string
	Remaining       uint32
	AggregatedCount uint32
	BlockedUntil    time.Time
}

type bucketState struct {
	timestamps      []time.Time
	aggregatedCount uint32
	blockedUntil    time.Time
}

// Limiter 在本地控制面维护每 Agent 滑动时间窗唤醒预算与因果深度上限。
type Limiter struct {
	mu                  sync.Mutex
	window              time.Duration
	maxWakeupsPerWindow uint32
	maxCausalDepth      uint32
	aggregateTTL        time.Duration
	now                 func() time.Time
	buckets             map[Key]*bucketState
}

// New 创建 Layer A 本地回路联锁限流器。
func New(cfg Config) *Limiter {
	if cfg.Window <= 0 {
		cfg.Window = DefaultWindow
	}
	if cfg.MaxWakeupsPerWindow == 0 {
		cfg.MaxWakeupsPerWindow = DefaultMaxWakeupsPerWindow
	}
	if cfg.MaxCausalDepth == 0 {
		cfg.MaxCausalDepth = DefaultMaxCausalDepth
	}
	if cfg.AggregateTTL <= 0 {
		cfg.AggregateTTL = DefaultAggregateTTL
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Limiter{
		window:              cfg.Window,
		maxWakeupsPerWindow: cfg.MaxWakeupsPerWindow,
		maxCausalDepth:      cfg.MaxCausalDepth,
		aggregateTTL:        cfg.AggregateTTL,
		now:                 cfg.Now,
		buckets:             make(map[Key]*bucketState),
	}
}

// Allow 评估并消耗一次唤醒预算；超限时聚合记入单条带期限阻塞计数，防止刷爆人类 Inbox。
func (l *Limiter) Allow(key Key, causalDepth uint32) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	st := l.getOrCreateLocked(key)
	l.pruneLocked(st, now)

	if causalDepth > l.maxCausalDepth {
		st.aggregatedCount++
		if st.blockedUntil.Before(now) {
			st.blockedUntil = now.Add(l.aggregateTTL)
		}
		return Decision{
			Allowed:         false,
			Reason:          fmt.Sprintf("causal_depth=%d exceeds max=%d", causalDepth, l.maxCausalDepth),
			Remaining:       l.remainingLocked(st),
			AggregatedCount: st.aggregatedCount,
			BlockedUntil:    st.blockedUntil,
		}
	}

	if uint32(len(st.timestamps)) >= l.maxWakeupsPerWindow {
		st.aggregatedCount++
		if st.blockedUntil.Before(now) {
			st.blockedUntil = now.Add(l.aggregateTTL)
		}
		return Decision{
			Allowed:         false,
			Reason:          fmt.Sprintf("window wakeups=%d reached limit=%d", len(st.timestamps), l.maxWakeupsPerWindow),
			Remaining:       0,
			AggregatedCount: st.aggregatedCount,
			BlockedUntil:    st.blockedUntil,
		}
	}

	st.timestamps = append(st.timestamps, now)
	st.aggregatedCount = 0
	st.blockedUntil = time.Time{}
	return Decision{
		Allowed:   true,
		Remaining: l.remainingLocked(st),
	}
}

// Remaining 返回当前滑动时间窗内的剩余可用唤醒次数（供 ExplainAgent 展示）。
func (l *Limiter) Remaining(key Key) uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.buckets[key]
	if !ok {
		return l.maxWakeupsPerWindow
	}
	l.pruneLocked(st, l.now())
	return l.remainingLocked(st)
}

// AggregatedCount 返回当前处于联锁熔断期的聚合拦截次数。
func (l *Limiter) AggregatedCount(key Key) (uint32, time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.buckets[key]
	if !ok {
		return 0, time.Time{}
	}
	if !st.blockedUntil.IsZero() && !l.now().Before(st.blockedUntil) {
		st.aggregatedCount = 0
		st.blockedUntil = time.Time{}
	}
	return st.aggregatedCount, st.blockedUntil
}

// Reset 由人类人工解卡时清空指定 Agent 的时间窗计数与联锁熔断状态。
func (l *Limiter) Reset(key Key) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.buckets, key)
}

// CausalDepthFromParents 根据因果血缘引用列表计算本次触发深度。
func CausalDepthFromParents(parents []*nervv1.EventRef) uint32 {
	return uint32(len(parents))
}

func (l *Limiter) getOrCreateLocked(key Key) *bucketState {
	st, ok := l.buckets[key]
	if !ok {
		st = &bucketState{}
		l.buckets[key] = st
	}
	return st
}

func (l *Limiter) pruneLocked(st *bucketState, now time.Time) {
	cutoff := now.Add(-l.window)
	n := 0
	for _, ts := range st.timestamps {
		if ts.After(cutoff) {
			st.timestamps[n] = ts
			n++
		}
	}
	st.timestamps = st.timestamps[:n]
}

func (l *Limiter) remainingLocked(st *bucketState) uint32 {
	used := uint32(len(st.timestamps))
	if used >= l.maxWakeupsPerWindow {
		return 0
	}
	return l.maxWakeupsPerWindow - used
}
