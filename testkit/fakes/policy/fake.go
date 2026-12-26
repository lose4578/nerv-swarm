// Package policyfake 提供与真实 M2（internal/policy）语义严格一致的确定性测试替身，
// 同步满足 testkit/compliance 黑盒合规套件（零 Fake-Real 偏差），并附带调用计数与测试注入钩子。
// 本包仅允许在 *_test.go 中导入，严禁进入生产二进制闭包。
package policyfake

import (
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy"
)

// 编译期接口断言。
var (
	_ spi.PolicyEngine  = (*FakePolicyEngine)(nil)
	_ spi.ProfileLoader = (*FakeProfileLoader)(nil)
	_ spi.BudgetGuard   = (*FakeBudgetGuard)(nil)
)

// FakePolicyEngine 封装真实零存储 M2 纯状态机以保证 Fake–Real 零偏差，
// 同时为上层模块单测提供线程安全的调用计数记录、可控时钟与可选故障注入钩子。
type FakePolicyEngine struct {
	mu     sync.Mutex
	real   *policy.Engine
	nowVal time.Time

	EvaluateCalls       int
	DecideCalls         int
	ApplyCalls          int
	VerifyPresenceCalls int

	// OnEvaluate / OnDecide / OnVerifyPresence 可选注入钩子；返回非 nil 时覆写默认行为。
	OnEvaluate       func(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) *spi.PolicyDecision
	OnDecide         func(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) *spi.DecideOutcome
	OnVerifyPresence func(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) (bool, error)
}

// NewPolicyEngine 创建与 Real M2 语义一致的 FakePolicyEngine。
func NewPolicyEngine(cfgs ...policy.Config) *FakePolicyEngine {
	var cfg policy.Config
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	f := &FakePolicyEngine{}
	if cfg.Clock == nil {
		cfg.Clock = f.currentTime
	}
	f.real = policy.NewEngine(cfg)
	return f
}

// SetNow 固定测试时钟，传零值恢复使用系统 UTC 时间。
func (f *FakePolicyEngine) SetNow(t time.Time) {
	f.mu.Lock()
	f.nowVal = t
	f.mu.Unlock()
}

func (f *FakePolicyEngine) currentTime() time.Time {
	f.mu.Lock()
	t := f.nowVal
	f.mu.Unlock()
	if !t.IsZero() {
		return t.UTC()
	}
	return time.Now().UTC()
}

// Evaluate 执行策略求值并记录调用次数。
func (f *FakePolicyEngine) Evaluate(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	f.mu.Lock()
	f.EvaluateCalls++
	hook := f.OnEvaluate
	f.mu.Unlock()
	if hook != nil {
		if dec := hook(snapshot, intent); dec != nil {
			return *dec
		}
	}
	return f.real.Evaluate(snapshot, intent)
}

// Decide 执行状态机裁决并记录调用次数。
func (f *FakePolicyEngine) Decide(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	f.mu.Lock()
	f.DecideCalls++
	hook := f.OnDecide
	f.mu.Unlock()
	if hook != nil {
		if out := hook(snapshot, intent); out != nil {
			return *out
		}
	}
	return f.real.Decide(snapshot, intent)
}

// Apply 执行不可变快照折叠并记录调用次数。
func (f *FakePolicyEngine) Apply(snapshot *spi.PolicyStateSnapshot, decidedEvent *nervv1.CanonicalEnvelope) (*spi.PolicyStateSnapshot, error) {
	f.mu.Lock()
	f.ApplyCalls++
	f.mu.Unlock()
	return f.real.Apply(snapshot, decidedEvent)
}

// VerifyPresence 执行物理在场验签并记录调用次数。
func (f *FakePolicyEngine) VerifyPresence(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) error {
	f.mu.Lock()
	f.VerifyPresenceCalls++
	hook := f.OnVerifyPresence
	f.mu.Unlock()
	if hook != nil {
		if handled, err := hook(card, proof, now); handled {
			return err
		}
	}
	return f.real.VerifyPresence(card, proof, now)
}

// ProofRegistry 暴露底层引擎绑定的可插拔能力证明注册表。
func (f *FakePolicyEngine) ProofRegistry() *policy.ProofVerifierRegistry {
	return f.real.ProofRegistry()
}

// VerifyCapabilityProof 按显式字符串 proof_kind 校验能力证明。
func (f *FakePolicyEngine) VerifyCapabilityProof(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope, proofKind string, proofBytes []byte) error {
	return f.real.VerifyCapabilityProof(snapshot, intent, proofKind, proofBytes)
}

// FakeProfileLoader 封装真实 ProfileLoader 并记录加载调用次数。
type FakeProfileLoader struct {
	mu        sync.Mutex
	real      *policy.ProfileLoader
	LoadCalls int
}

// NewProfileLoader 创建与 Real 语义一致的 FakeProfileLoader。
func NewProfileLoader() *FakeProfileLoader {
	return &FakeProfileLoader{real: policy.NewProfileLoader()}
}

// LoadAndFreezePlan 校验并冻结启动计划。
func (f *FakeProfileLoader) LoadAndFreezePlan(ownerProfileBytes, repoConfigBytes []byte, cliNoDefaultPrompt bool) (*spi.EffectiveLaunchPlan, error) {
	f.mu.Lock()
	f.LoadCalls++
	f.mu.Unlock()
	return f.real.LoadAndFreezePlan(ownerProfileBytes, repoConfigBytes, cliNoDefaultPrompt)
}

// FakeBudgetGuard 封装真实 BudgetGuard 并记录检查调用次数。
type FakeBudgetGuard struct {
	mu         sync.Mutex
	real       *policy.BudgetGuard
	CheckCalls int
}

// NewBudgetGuard 创建与 Real 语义一致的 FakeBudgetGuard。
func NewBudgetGuard(cfgs ...policy.BudgetConfig) *FakeBudgetGuard {
	var cfg policy.BudgetConfig
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	return &FakeBudgetGuard{real: policy.NewBudgetGuard(cfg)}
}

// CheckBudget 执行预算护栏判定。
func (f *FakeBudgetGuard) CheckBudget(snapshot *spi.PolicyStateSnapshot, swarmID, peerOwnerID string, estimatedCostMicros int64) spi.PolicyDecision {
	f.mu.Lock()
	f.CheckCalls++
	f.mu.Unlock()
	return f.real.CheckBudget(snapshot, swarmID, peerOwnerID, estimatedCostMicros)
}
