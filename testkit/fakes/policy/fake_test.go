package policyfake_test

import (
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/testkit/compliance"
	policyfake "github.com/nerv-project/nerv/testkit/fakes/policy"
)

// TestFakePolicyCompliance 验证 testkit/fakes/policy 与 Real 同步通过 testkit/compliance 黑盒合规套件（零偏差）。
func TestFakePolicyCompliance(t *testing.T) {
	compliance.AssertFakeRealEquivalence(t, "PolicyFakeParity",
		func(t *testing.T) {
			compliance.RunPolicyComplianceSuite(t, func(t *testing.T) (spi.PolicyEngine, spi.ProfileLoader, spi.BudgetGuard) {
				return policyfake.NewPolicyEngine(), policyfake.NewProfileLoader(), policyfake.NewBudgetGuard()
			})
		},
		func(t *testing.T) {
			compliance.RunPolicyComplianceSuite(t, func(t *testing.T) (spi.PolicyEngine, spi.ProfileLoader, spi.BudgetGuard) {
				return policy.NewEngine(policy.Config{}), policy.NewProfileLoader(), policy.NewBudgetGuard(policy.BudgetConfig{})
			})
		},
	)
}

// TestFakePolicyHooksAndCounters 验证测试替身的调用计数、时钟控制与可选钩子。
func TestFakePolicyHooksAndCounters(t *testing.T) {
	fakeEng := policyfake.NewPolicyEngine(policy.Config{AuthorityOwnerID: "owner-alice"})
	fixed := time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC)
	fakeEng.SetNow(fixed)

	snap := &spi.PolicyStateSnapshot{AuthorityID: "hub-alice", PolicyRev: 1}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream: &nervv1.StreamKey{
			AuthorityId: "hub-alice",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-1",
			HomeEpoch:   1,
		},
		OpId: "op-1",
		Principal: &nervv1.Principal{
			Issuer:    "hub-alice",
			SubjectId: "a1",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-alice",
		},
		AuthorityId: "hub-alice",
		PayloadType: "nerv.v1.MessagePostedEvent",
		Payload:     []byte("hi"),
	}

	if !fakeEng.Evaluate(snap, env).Allowed {
		t.Fatal("默认 Evaluate 应与 Real 一致放行合法请求")
	}
	if out := fakeEng.Decide(snap, env); out.Rejected || len(out.Events) != 1 {
		t.Fatalf("默认 Decide 应与 Real 一致: %+v", out)
	}
	if _, err := fakeEng.Apply(snap, env); err != nil {
		t.Fatalf("默认 Apply 不应报错: %v", err)
	}
	if fakeEng.EvaluateCalls != 1 || fakeEng.DecideCalls != 1 || fakeEng.ApplyCalls != 1 {
		t.Fatalf("调用计数异常: eval=%d decide=%d apply=%d", fakeEng.EvaluateCalls, fakeEng.DecideCalls, fakeEng.ApplyCalls)
	}

	// 可选注入钩子可精确覆盖单测场景
	fakeEng.OnEvaluate = func(_ *spi.PolicyStateSnapshot, _ *nervv1.CanonicalEnvelope) *spi.PolicyDecision {
		return &spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_DLP_BLOCKED, Reason: "injected"}
	}
	if dec := fakeEng.Evaluate(snap, env); dec.Allowed || dec.ErrorCode != nervv1.ErrorCode_ERROR_CODE_DLP_BLOCKED {
		t.Fatalf("OnEvaluate 钩子未生效: %+v", dec)
	}

	fakeLoader := policyfake.NewProfileLoader()
	if _, err := fakeLoader.LoadAndFreezePlan([]byte("name = \"local\"\n"), nil, false); err != nil {
		t.Fatalf("FakeProfileLoader 加载最小合法 Profile 失败: %v", err)
	}
	if fakeLoader.LoadCalls != 1 {
		t.Fatalf("FakeProfileLoader 计数异常: %d", fakeLoader.LoadCalls)
	}

	fakeGuard := policyfake.NewBudgetGuard(policy.BudgetConfig{})
	if !fakeGuard.CheckBudget(snap, "sw-1", "owner-alice", 100).Allowed || fakeGuard.CheckCalls != 1 {
		t.Fatal("FakeBudgetGuard 行为异常")
	}
}
