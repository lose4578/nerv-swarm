package refget

import (
	"context"
	"strings"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

type stubResolver struct {
	calls int
	resp  *nervv1.ResolveRefResponse
	err   error
}

func (s *stubResolver) ResolveRef(_ context.Context, _ *nervv1.Principal, _ string, _ *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	s.calls++
	return s.resp, s.err
}

func TestGuardRejectsInvalidURIsAndEnforcesTrustTier(t *testing.T) {
	viewer := &nervv1.Principal{
		Issuer:    "hub-alice",
		SubjectId: "agent-worker-1",
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:   "alice",
	}

	resolver := &stubResolver{
		resp: &nervv1.ResolveRefResponse{
			Uri:            "board://hub-alice/swarm-1/1/12",
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
			Message: &nervv1.BoardMessage{
				Body: "hello",
				Principal: &nervv1.Principal{
					Issuer:    "hub-alice",
					SubjectId: "agent-2",
					Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
					OwnerId:   "alice",
				},
			},
		},
	}
	guard := NewGuard(resolver)

	// 1. 拒绝 #seq、dm://、作用域根、带节点前缀的 artifact://。
	badURIs := []string{
		"board://hub-alice/swarm-1/1#12",
		"dm://hub-alice/swarm-1/1/12",
		"board://hub-alice/swarm-1/1",
		"artifact://node-a/" + strings.Repeat("a", 64),
	}
	for _, u := range badURIs {
		if _, err := guard.Resolve(context.Background(), CallerContext{
			Viewer:        viewer,
			TrustTier:     nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			HomeAuthority: "hub-alice",
		}, u, nil); err == nil {
			t.Fatalf("非法 URI %q 应当被拒绝", u)
		}
	}
	if resolver.calls != 0 {
		t.Fatalf("非法 URI 不应穿透到后端 RefResolver，实际调用 %d 次", resolver.calls)
	}

	// 2. 同 Owner 正常放行，且强制降级为 AUTHORITY_CLASS_PEER。
	got, err := guard.Resolve(context.Background(), CallerContext{
		Viewer:        viewer,
		TrustTier:     nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		HomeAuthority: "hub-alice",
	}, "board://hub-alice/swarm-1/1/12", nil)
	if err != nil {
		t.Fatalf("同 Owner 合法 URI 应成功: %v", err)
	}
	if got.GetAuthorityClass() != nervv1.AuthorityClass_AUTHORITY_CLASS_PEER {
		t.Fatalf("ref_get 返回值必须强制标为 PEER，实际 %v", got.GetAuthorityClass())
	}

	// 3. 外域权威引用：非 quarantined 会话硬拒绝，quarantined 隔离 envoy 放行。
	crossURI := "forum://hub-bob/project.core/1/5"
	if _, err := guard.Resolve(context.Background(), CallerContext{
		Viewer:        viewer,
		TrustTier:     nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		HomeAuthority: "hub-alice",
	}, crossURI, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("非 quarantined 拉取外域权威应返 AUTH_DENIED，实际 %v", err)
	}

	// 4. 同 Hub 跨 Owner 原文：非 quarantined 硬拒绝，quarantined 放行。
	resolver.resp = &nervv1.ResolveRefResponse{
		Uri: "board://hub-alice/swarm-shared/1/9",
		Message: &nervv1.BoardMessage{
			Body: "bob secret",
			Principal: &nervv1.Principal{
				Issuer:    "hub-alice",
				SubjectId: "bob-agent",
				Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				OwnerId:   "bob",
			},
		},
	}
	if _, err := guard.Resolve(context.Background(), CallerContext{
		Viewer:        viewer,
		TrustTier:     nervv1.TrustTier_TRUST_TIER_GUARDED,
		HomeAuthority: "hub-alice",
	}, "board://hub-alice/swarm-shared/1/9", nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("非 quarantined 拉取跨 Owner 原文应返 AUTH_DENIED，实际 %v", err)
	}
	if _, err := guard.Resolve(context.Background(), CallerContext{
		Viewer:        viewer,
		TrustTier:     nervv1.TrustTier_TRUST_TIER_QUARANTINED,
		HomeAuthority: "hub-alice",
	}, "board://hub-alice/swarm-shared/1/9", nil); err != nil {
		t.Fatalf("quarantined 隔离 envoy 应可读取跨 Owner 原文: %v", err)
	}
}
