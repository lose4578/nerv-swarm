package arbiter

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	// DefaultColdStartGraceTurns 为新 Worker 冷启动宽限期的默认回合数。
	DefaultColdStartGraceTurns = 3
	// DefaultColdStartGraceDuration 为新 Worker 冷启动宽限期的默认时长。
	DefaultColdStartGraceDuration = 3 * time.Minute
	// DefaultCooldown 为同一切片两次 Arbiter 裁决之间的默认冷却窗。
	DefaultCooldown = 5 * time.Minute
	// DefaultMaxReplacementsPerSlice 为单切片累计换血硬上限（超限直接聚合 escalate_human）。
	DefaultMaxReplacementsPerSlice = 2
	// DefaultMaxConcurrentArbiters 为单蜂群最大并发 Arbiter 硬上限。
	DefaultMaxConcurrentArbiters = 2
	// DefaultMaxArbitersPerSwarm 为单蜂群生命周期内累计 Arbiter 裁决总次数硬上限。
	DefaultMaxArbitersPerSwarm = 6
	// DefaultArbiterTimeout 为一次性白纸裁判的默认硬超时。
	DefaultArbiterTimeout = 90 * time.Second
	// MaxArbiterDepth 为防套娃递归深度硬上限（Arbiter 深度恒为 1，绝不递归监管 Arbiter）。
	MaxArbiterDepth = 1
)

// GuardAction 表示反套娃与成本护栏对一次告警做出的确定性准入结论。
type GuardAction string

const (
	GuardAllow               GuardAction = "allow"
	GuardCoalesced           GuardAction = "coalesced"
	GuardColdStartGrace      GuardAction = "cold_start_grace"
	GuardCooldown            GuardAction = "cooldown"
	GuardEscalateHuman       GuardAction = "escalate_human"
	GuardSwarmConcurrencyCap GuardAction = "swarm_concurrency_cap"
	GuardSwarmQuotaExhausted GuardAction = "swarm_quota_exhausted"
	GuardRejectedArbiterRole GuardAction = "rejected_arbiter_role"
)

// GuardConfig 配置反套娃、防误报与全局成本硬护栏阈值。
type GuardConfig struct {
	ColdStartGraceTurns     int
	ColdStartGraceDuration  time.Duration
	Cooldown                time.Duration
	MaxReplacementsPerSlice int
	MaxConcurrentArbiters   int
	MaxArbitersPerSwarm     int
	ArbiterTimeout          time.Duration
	Now                     func() time.Time
}

// DefaultGuardConfig 返回批准规范定义的默认护栏参数。
func DefaultGuardConfig() GuardConfig {
	return GuardConfig{
		ColdStartGraceTurns:     DefaultColdStartGraceTurns,
		ColdStartGraceDuration:  DefaultColdStartGraceDuration,
		Cooldown:                DefaultCooldown,
		MaxReplacementsPerSlice: DefaultMaxReplacementsPerSlice,
		MaxConcurrentArbiters:   DefaultMaxConcurrentArbiters,
		MaxArbitersPerSwarm:     DefaultMaxArbitersPerSwarm,
		ArbiterTimeout:          DefaultArbiterTimeout,
		Now:                     time.Now,
	}
}

func normalizeGuardConfig(cfg GuardConfig) (GuardConfig, error) {
	def := DefaultGuardConfig()
	if cfg.ColdStartGraceTurns < 0 || cfg.ColdStartGraceDuration < 0 || cfg.Cooldown < 0 ||
		cfg.MaxReplacementsPerSlice < 0 || cfg.MaxConcurrentArbiters < 0 ||
		cfg.MaxArbitersPerSwarm < 0 || cfg.ArbiterTimeout < 0 {
		return GuardConfig{}, fmt.Errorf("%w: GuardConfig 参数不能为负数", core.ErrInvalidArgument)
	}
	if cfg.ColdStartGraceTurns == 0 && cfg.ColdStartGraceDuration == 0 {
		cfg.ColdStartGraceTurns = def.ColdStartGraceTurns
		cfg.ColdStartGraceDuration = def.ColdStartGraceDuration
	}
	if cfg.Cooldown == 0 {
		cfg.Cooldown = def.Cooldown
	}
	if cfg.MaxReplacementsPerSlice == 0 {
		cfg.MaxReplacementsPerSlice = def.MaxReplacementsPerSlice
	}
	if cfg.MaxConcurrentArbiters == 0 {
		cfg.MaxConcurrentArbiters = def.MaxConcurrentArbiters
	}
	if cfg.MaxArbitersPerSwarm == 0 {
		cfg.MaxArbitersPerSwarm = def.MaxArbitersPerSwarm
	}
	if cfg.ArbiterTimeout == 0 {
		cfg.ArbiterTimeout = def.ArbiterTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return cfg, nil
}

// GuardRequest 承载一次申请启动 Fresh Arbiter 的上下文要素。
type GuardRequest struct {
	SwarmID      string
	SliceID      string
	AgentID      string
	AgentName    string
	Role         core.AgentRole
	ArbiterDepth int
	Hard         bool
	AgeTurns     int
	StartedAt    time.Time
	Signals      []Signal
	Now          time.Time
}

// GuardOutcome 描述一次受护栏监管的裁决执行完毕后的回执，用于更新冷却窗与换血计数。
type GuardOutcome struct {
	Applied     bool
	Replaced    bool
	Reason      string
	CompletedAt time.Time
}

type flightState struct {
	swarmID           string
	sliceKey          string
	countsTowardQuota bool
	done              chan struct{}

	mu            sync.Mutex
	mergedCount   int
	mergedSignals []Signal
	result        any
	err           error
}

// GuardLease 表示持有某切片单飞锁的执行租约；调用方必须在裁决结束后调用 Release。
type GuardLease struct {
	guard    *Guard
	flight   *flightState
	released sync.Once
}

// SetResult 在 Release 之前写入单飞共享执行结果，供被合并的并发调用方读取。
func (l *GuardLease) SetResult(res any, err error) {
	if l == nil || l.flight == nil {
		return
	}
	l.flight.mu.Lock()
	l.flight.result = res
	l.flight.err = err
	l.flight.mu.Unlock()
}

// MergedCount 返回在本次单飞执行期间被合并进来的并发触发次数。
func (l *GuardLease) MergedCount() int {
	if l == nil || l.flight == nil {
		return 0
	}
	l.flight.mu.Lock()
	defer l.flight.mu.Unlock()
	return l.flight.mergedCount
}

// MergedSignals 返回被合并进本次单飞执行的附带信号副本。
func (l *GuardLease) MergedSignals() []Signal {
	if l == nil || l.flight == nil {
		return nil
	}
	l.flight.mu.Lock()
	defer l.flight.mu.Unlock()
	return slices.Clone(l.flight.mergedSignals)
}

// Release 原子释放单飞锁与并发名额，更新冷却窗/换血统计并唤醒合并等待者。
func (l *GuardLease) Release(outcome GuardOutcome) {
	if l == nil || l.guard == nil || l.flight == nil {
		return
	}
	l.released.Do(func() {
		l.guard.releaseFlight(l.flight, outcome)
	})
}

// GuardDecision 描述 Guard.TryAcquire 的完整判定结论。
type GuardDecision struct {
	Action            GuardAction
	Allowed           bool
	Reason            string
	SliceID           string
	Lease             *GuardLease
	WaitCh            <-chan struct{}
	ReadSharedResult  func() (any, error)
	MergedCount       int
	EscalationVerdict *core.ArbiterVerdict
	PriorReplacements int
}

type sliceGuardState struct {
	lastVerdictAt      time.Time
	replacements       int
	replacementReasons []string
}

type swarmGuardState struct {
	active int
	total  int
}

// Guard 实现 Single-Flight 原子单飞锁、冷启动宽限、冷却窗、单切片换血上限、
// Swarm 级并发/总次硬顶与防递归深度锁。
type Guard struct {
	cfg GuardConfig

	mu       sync.Mutex
	inFlight map[string]*flightState
	slices   map[string]*sliceGuardState
	swarms   map[string]*swarmGuardState
}

// NewGuard 创建反套娃与成本硬护栏控制器。
func NewGuard(cfg GuardConfig) (*Guard, error) {
	norm, err := normalizeGuardConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Guard{
		cfg:      norm,
		inFlight: make(map[string]*flightState),
		slices:   make(map[string]*sliceGuardState),
		swarms:   make(map[string]*swarmGuardState),
	}, nil
}

func guardSliceKey(swarmID, sliceID string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.ToLower(strings.TrimSpace(sliceID))
}

// ArbiterTimeout 返回一次性白纸裁判的硬超时配置。
func (g *Guard) ArbiterTimeout() time.Duration {
	return g.cfg.ArbiterTimeout
}

// MaxReplacementsPerSlice 返回单切片累计换血硬上限。
func (g *Guard) MaxReplacementsPerSlice() int {
	return g.cfg.MaxReplacementsPerSlice
}

// TryAcquire 以原子方式评估全部护栏条件并按需获取单飞租约。
func (g *Guard) TryAcquire(req GuardRequest) GuardDecision {
	sliceID := strings.TrimSpace(req.SliceID)
	if sliceID == "" {
		sliceID = strings.ToLower(strings.TrimSpace(req.AgentName))
	}
	now := req.Now.UTC()
	if now.IsZero() {
		now = g.cfg.Now().UTC()
	}

	// 1. 防递归深度锁：Arbiter 自身永不触发 Monitor/Arbiter。
	if req.Role == core.AgentRoleArbiter || req.ArbiterDepth >= MaxArbiterDepth {
		return GuardDecision{
			Action:  GuardRejectedArbiterRole,
			Allowed: false,
			SliceID: sliceID,
			Reason:  "防递归铁律：Arbiter 角色或深度超限任务严禁触发新 Arbiter",
		}
	}

	swarmID := strings.TrimSpace(req.SwarmID)
	key := guardSliceKey(swarmID, sliceID)

	g.mu.Lock()
	defer g.mu.Unlock()

	// 2. Single-Flight 原子单飞锁：同一切片并发触发的多个信号自动合并为 1 次裁决。
	if existing, ok := g.inFlight[key]; ok {
		existing.mu.Lock()
		existing.mergedCount++
		existing.mergedSignals = append(existing.mergedSignals, req.Signals...)
		mc := existing.mergedCount
		existing.mu.Unlock()

		f := existing
		return GuardDecision{
			Action:  GuardCoalesced,
			Allowed: false,
			SliceID: sliceID,
			Reason:  fmt.Sprintf("单飞合并：切片 %s 已有活跃 Arbiter 裁决执行中（累计合并 %d 条并发触发）", sliceID, mc),
			WaitCh:  f.done,
			ReadSharedResult: func() (any, error) {
				f.mu.Lock()
				defer f.mu.Unlock()
				return f.result, f.err
			},
			MergedCount: mc,
		}
	}

	// 3. 冷启动宽限期：非致命软信号在冷启动期内忽略，硬触发（CONTEXT_OVERFLOW/硬崩溃）直接放行。
	if !req.Hard && g.inColdStartGrace(req.AgeTurns, req.StartedAt, now) {
		return GuardDecision{
			Action:  GuardColdStartGrace,
			Allowed: false,
			SliceID: sliceID,
			Reason: fmt.Sprintf("冷启动宽限期内忽略非致命软信号（age_turns=%d<%d, elapsed=%s<%s）",
				req.AgeTurns, g.cfg.ColdStartGraceTurns, now.Sub(req.StartedAt).Round(time.Second), g.cfg.ColdStartGraceDuration.Round(time.Second)),
		}
	}

	sl := g.ensureSliceLocked(key)

	// 4. 冷却窗：同一切片两次裁决间隔 >= Cooldown（有新进展时经 NotifyProgress 重置）。
	if !sl.lastVerdictAt.IsZero() && now.Sub(sl.lastVerdictAt) < g.cfg.Cooldown {
		remain := (g.cfg.Cooldown - now.Sub(sl.lastVerdictAt)).Round(time.Second)
		return GuardDecision{
			Action:            GuardCooldown,
			Allowed:           false,
			SliceID:           sliceID,
			PriorReplacements: sl.replacements,
			Reason:            fmt.Sprintf("切片 %s 处于裁决冷却窗内（剩余 %s）", sliceID, remain),
		}
	}

	// 5. 单切片换血硬上限：累计换血达 MaxReplacementsPerSlice 后不再继续盲换，交由上级管理节点逐级动态决策。
	if sl.replacements >= g.cfg.MaxReplacementsPerSlice {
		flight := &flightState{
			swarmID:           swarmID,
			sliceKey:          key,
			countsTowardQuota: false,
			done:              make(chan struct{}),
		}
		g.inFlight[key] = flight
		verdict := g.buildAggregatedEscalationVerdict(sliceID, req.AgentName, sl, req.Signals, now)
		return GuardDecision{
			Action:            GuardEscalateHuman,
			Allowed:           false,
			SliceID:           sliceID,
			Lease:             &GuardLease{guard: g, flight: flight},
			EscalationVerdict: &verdict,
			PriorReplacements: sl.replacements,
			Reason:            fmt.Sprintf("切片 %s 累计换血已达上限 %d 次，不再继续盲换并自动向上级管理节点升格", sliceID, g.cfg.MaxReplacementsPerSlice),
		}
	}

	sw := g.ensureSwarmLocked(swarmID)

	// 6. Swarm 级累计总次数硬顶。
	if sw.total >= g.cfg.MaxArbitersPerSwarm {
		return GuardDecision{
			Action:            GuardSwarmQuotaExhausted,
			Allowed:           false,
			SliceID:           sliceID,
			PriorReplacements: sl.replacements,
			Reason:            fmt.Sprintf("蜂群 %s 已达 Arbiter 累计次数硬顶 %d/%d", swarmID, sw.total, g.cfg.MaxArbitersPerSwarm),
		}
	}

	// 7. Swarm 级最大并发硬顶。
	if sw.active >= g.cfg.MaxConcurrentArbiters {
		return GuardDecision{
			Action:            GuardSwarmConcurrencyCap,
			Allowed:           false,
			SliceID:           sliceID,
			PriorReplacements: sl.replacements,
			Reason:            fmt.Sprintf("蜂群 %s 已达并发 Arbiter 上限 %d/%d", swarmID, sw.active, g.cfg.MaxConcurrentArbiters),
		}
	}

	// 8. 原子授予单飞租约并占用并发与总次配额。
	flight := &flightState{
		swarmID:           swarmID,
		sliceKey:          key,
		countsTowardQuota: true,
		done:              make(chan struct{}),
	}
	g.inFlight[key] = flight
	sw.active++
	sw.total++

	return GuardDecision{
		Action:            GuardAllow,
		Allowed:           true,
		SliceID:           sliceID,
		Lease:             &GuardLease{guard: g, flight: flight},
		PriorReplacements: sl.replacements,
	}
}

// NotifyProgress 在切片取得新有效进展后重置其裁决冷却窗，以便后续真实退化能及时响应。
func (g *Guard) NotifyProgress(swarmID, sliceID string) {
	key := guardSliceKey(swarmID, sliceID)
	g.mu.Lock()
	if sl, ok := g.slices[key]; ok {
		sl.lastVerdictAt = time.Time{}
	}
	g.mu.Unlock()
}

// Replacements 返回指定切片已执行的累计换血次数。
func (g *Guard) Replacements(swarmID, sliceID string) int {
	key := guardSliceKey(swarmID, sliceID)
	g.mu.Lock()
	defer g.mu.Unlock()
	if sl, ok := g.slices[key]; ok {
		return sl.replacements
	}
	return 0
}

// ActiveArbiters 返回指定蜂群当前正在运行中的并发 Arbiter 数量。
func (g *Guard) ActiveArbiters(swarmID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if sw, ok := g.swarms[strings.TrimSpace(swarmID)]; ok {
		return sw.active
	}
	return 0
}

// TotalArbiters 返回指定蜂群累计已启动的 Arbiter 总次数。
func (g *Guard) TotalArbiters(swarmID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if sw, ok := g.swarms[strings.TrimSpace(swarmID)]; ok {
		return sw.total
	}
	return 0
}

// BuildAggregatedEscalation 为换血超限的切片构造聚合升格裁决（供 Engine 二次兜底调用）。
func (g *Guard) BuildAggregatedEscalation(swarmID, sliceID, agentName string, signals []Signal, now time.Time) core.ArbiterVerdict {
	if now.IsZero() {
		now = g.cfg.Now().UTC()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	sl := g.ensureSliceLocked(guardSliceKey(swarmID, sliceID))
	return g.buildAggregatedEscalationVerdict(sliceID, agentName, sl, signals, now)
}

// RestoreFromRecords 在重启恢复时从持久化的 core.ArbiterRecord 重建切片换血计数、冷却窗与蜂群配额。
func (g *Guard) RestoreFromRecords(recs []core.ArbiterRecord) {
	if len(recs) == 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, rec := range recs {
		swarmID := strings.TrimSpace(rec.SwarmID)
		sliceID := firstNonEmpty(rec.SliceID, strings.ToLower(strings.TrimSpace(rec.TargetAgent)))
		if swarmID == "" || sliceID == "" {
			continue
		}
		if rec.ArbiterName != "arbiter-guard" {
			sw := g.ensureSwarmLocked(swarmID)
			sw.total++
		}
		sl := g.ensureSliceLocked(guardSliceKey(swarmID, sliceID))
		if !rec.CreatedAt.IsZero() && rec.CreatedAt.After(sl.lastVerdictAt) {
			sl.lastVerdictAt = rec.CreatedAt.UTC()
		}
		if rec.Decision == core.ArbiterDecisionReplaceWithGroundTruth &&
			strings.TrimSpace(rec.ReplacementAgent) != "" &&
			strings.TrimSpace(rec.Error) == "" {
			sl.replacements++
			if r := strings.TrimSpace(rec.Reason); r != "" {
				sl.replacementReasons = append(sl.replacementReasons, r)
			}
		}
	}
}

func (g *Guard) releaseFlight(flight *flightState, outcome GuardOutcome) {
	completedAt := outcome.CompletedAt.UTC()
	if completedAt.IsZero() {
		completedAt = g.cfg.Now().UTC()
	}

	g.mu.Lock()
	if cur, ok := g.inFlight[flight.sliceKey]; ok && cur == flight {
		delete(g.inFlight, flight.sliceKey)
	}
	if flight.countsTowardQuota {
		if sw, ok := g.swarms[flight.swarmID]; ok && sw.active > 0 {
			sw.active--
		}
	}
	sl := g.ensureSliceLocked(flight.sliceKey)
	sl.lastVerdictAt = completedAt
	if outcome.Replaced {
		sl.replacements++
		if r := strings.TrimSpace(outcome.Reason); r != "" {
			sl.replacementReasons = append(sl.replacementReasons, r)
		}
	}
	g.mu.Unlock()

	close(flight.done)
}

// inColdStartGrace 判断新 Worker 是否仍处于冷启动宽限期（防 TDD 红测探索误报，同时避免单回合长挂死永远无法退出宽限）。
func (g *Guard) inColdStartGrace(ageTurns int, startedAt, now time.Time) bool {
	turnsActive := g.cfg.ColdStartGraceTurns > 0
	durActive := g.cfg.ColdStartGraceDuration > 0 && !startedAt.IsZero()

	switch {
	case turnsActive && durActive:
		return ageTurns < g.cfg.ColdStartGraceTurns && now.Sub(startedAt) < g.cfg.ColdStartGraceDuration
	case turnsActive:
		return ageTurns < g.cfg.ColdStartGraceTurns
	case durActive:
		return now.Sub(startedAt) < g.cfg.ColdStartGraceDuration
	default:
		return false
	}
}

func (g *Guard) ensureSliceLocked(key string) *sliceGuardState {
	sl := g.slices[key]
	if sl == nil {
		sl = &sliceGuardState{}
		g.slices[key] = sl
	}
	return sl
}

func (g *Guard) ensureSwarmLocked(swarmID string) *swarmGuardState {
	sw := g.swarms[swarmID]
	if sw == nil {
		sw = &swarmGuardState{}
		g.swarms[swarmID] = sw
	}
	return sw
}

func (g *Guard) buildAggregatedEscalationVerdict(sliceID, agentName string, sl *sliceGuardState, signals []Signal, now time.Time) core.ArbiterVerdict {
	var parts []string
	for _, s := range signals {
		parts = append(parts, fmt.Sprintf("[%s/%s] %s", s.Layer, s.Kind, s.Detail))
	}
	latestSummary := strings.Join(parts, "; ")
	if latestSummary == "" {
		latestSummary = "持续触发退化或阻塞信号"
	}

	historySummary := "无历史换血说明"
	if len(sl.replacementReasons) > 0 {
		historySummary = strings.Join(sl.replacementReasons, " | ")
	}

	reason := fmt.Sprintf("切片 %s（当前成员 %s）已累计换血 %d 次（上限 %d 次）仍触发异常：%s；历史换血记录：%s",
		sliceID, firstNonEmpty(agentName, sliceID), sl.replacements, g.cfg.MaxReplacementsPerSlice, latestSummary, historySummary)
	question := fmt.Sprintf("切片 %s（成员 %s）已换血 %d 次仍受阻（%s），请上级管理节点动态决策如何调整方案、拆分边界或继续向上升格？",
		sliceID, firstNonEmpty(agentName, sliceID), sl.replacements, trimStringBytes(latestSummary, 160))

	return core.ArbiterVerdict{
		Decision:      core.ArbiterDecisionEscalateHuman,
		Reason:        reason,
		HumanQuestion: question,
		IssuedAt:      now,
	}
}
