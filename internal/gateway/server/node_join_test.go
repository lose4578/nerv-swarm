package server_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type stubNodeJoinBackend struct {
	exchanged int
}

func (s *stubNodeJoinBackend) CreateJoinToken(_ context.Context, req *nervv1alpha1.CreateJoinTokenRequest) (*nervv1alpha1.CreateJoinTokenResponse, error) {
	return &nervv1alpha1.CreateJoinTokenResponse{
		TokenId:     "jt_stub",
		JoinToken:   "njt_stub",
		JoinCommand: "nervctl node join --hub http://127.0.0.1:7420 --token njt_stub",
		Result:      &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
	}, nil
}

func (s *stubNodeJoinBackend) ListJoinTokens(_ context.Context, _ *nervv1alpha1.ListJoinTokensRequest) (*nervv1alpha1.ListJoinTokensResponse, error) {
	return &nervv1alpha1.ListJoinTokensResponse{}, nil
}

func (s *stubNodeJoinBackend) RevokeJoinToken(_ context.Context, req *nervv1alpha1.RevokeJoinTokenRequest) (*nervv1alpha1.RevokeJoinTokenResponse, error) {
	return &nervv1alpha1.RevokeJoinTokenResponse{
		Result: &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
	}, nil
}

func (s *stubNodeJoinBackend) ExchangeJoinToken(_ context.Context, req *nervv1alpha1.ExchangeJoinTokenRequest) (*nervv1alpha1.ExchangeJoinTokenResponse, error) {
	s.exchanged++
	return &nervv1alpha1.ExchangeJoinTokenResponse{
		AuthorityId: "hub-auth",
		NodeId:      req.GetNodeId(),
		HubNatsUrl:  "nats-leaf://127.0.0.1:7422",
	}, nil
}

// TestNodeJoinGatewayAuthAndTCBIsolation 验证：
// 1. 非本地信任入口下，Create/List/Revoke 必须拒绝未认证或非人类主体；
// 2. ExchangeJoinToken 允许无预设会话的公开引导访问；
// 3. 独立 TCB 监听器严禁暴露 NodeJoinService 任何 RPC。
func TestNodeJoinGatewayAuthAndTCBIsolation(t *testing.T) {
	backend := &stubNodeJoinBackend{}
	srv := server.New(gateway.Config{
		AuthorityID:          "hub-auth",
		AuthorityName:        "Auth Hub",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
	}, server.Deps{
		NodeJoin: backend,
	})

	mainTS := httptest.NewServer(srv.Handler())
	defer mainTS.Close()
	tcbTS := httptest.NewServer(srv.TCBHandler())
	defer tcbTS.Close()

	ctx := context.Background()
	mainCli := nervv1alpha1connect.NewNodeJoinServiceClient(&http.Client{}, mainTS.URL)
	tcbCli := nervv1alpha1connect.NewNodeJoinServiceClient(&http.Client{}, tcbTS.URL)

	// 未认证匿名调用 Create/List/Revoke 均必须返回 PermissionDenied。
	if _, err := mainCli.CreateJoinToken(ctx, connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey: opKey("hub-auth", "unauthenticated", "hub-auth/mesh", "op-1"),
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("未认证 CreateJoinToken 应返回 PermissionDenied，实际: %v", err)
	}
	if _, err := mainCli.ListJoinTokens(ctx, connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("未认证 ListJoinTokens 应返回 PermissionDenied，实际: %v", err)
	}
	if _, err := mainCli.RevokeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.RevokeJoinTokenRequest{
		OpKey:   opKey("hub-auth", "unauthenticated", "hub-auth/mesh", "op-2"),
		TokenId: "jt_stub",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("未认证 RevokeJoinToken 应返回 PermissionDenied，实际: %v", err)
	}

	// ExchangeJoinToken 公开引导：无预设会话也可达后端。
	exResp, err := mainCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: "njt_public_bootstrap",
		NodeId:    "node-1",
	}))
	if err != nil || exResp.Msg.GetNodeId() != "node-1" || backend.exchanged != 1 {
		t.Fatalf("公开引导 ExchangeJoinToken 失败: resp=%+v err=%v exchanged=%d", exResp, err, backend.exchanged)
	}

	// Agent 主体（即便可信头放开）调用管理接口也必须被拒。
	trustedSrv := server.New(gateway.Config{
		AuthorityID:          "hub-auth",
		AuthorityName:        "Auth Hub",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: true,
	}, server.Deps{NodeJoin: backend})
	trustedTS := httptest.NewServer(trustedSrv.Handler())
	defer trustedTS.Close()
	trustedCli := nervv1alpha1connect.NewNodeJoinServiceClient(&http.Client{}, trustedTS.URL)

	agentReq := connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{})
	agentReq.Header().Set(gateway.HeaderPrincipalIssuer, "hub-auth")
	agentReq.Header().Set(gateway.HeaderPrincipalSubject, "agent:w1")
	agentReq.Header().Set(gateway.HeaderPrincipalOwner, "owner_alice")
	agentReq.Header().Set(gateway.HeaderPrincipalKind, "agent")
	if _, err := trustedCli.ListJoinTokens(ctx, agentReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Agent 主体调用 ListJoinTokens 应返回 PermissionDenied，实际: %v", err)
	}

	humanReq := connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey: opKey("hub-auth", "human:alice", "hub-auth/mesh", "op-3"),
	})
	humanReq.Header().Set(gateway.HeaderPrincipalIssuer, "hub-auth")
	humanReq.Header().Set(gateway.HeaderPrincipalSubject, "human:alice")
	humanReq.Header().Set(gateway.HeaderPrincipalOwner, "owner_alice")
	humanReq.Header().Set(gateway.HeaderPrincipalKind, "human")
	if _, err := trustedCli.CreateJoinToken(ctx, humanReq); err != nil {
		t.Fatalf("已认证人类调用 CreateJoinToken 失败: %v", err)
	}

	// TCB 独立监听器严禁挂载 NodeJoinService（返回 404/Unimplemented 或 PermissionDenied，绝不可成功）。
	if _, err := tcbCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: "njt_public_bootstrap",
		NodeId:    "node-1",
	})); err == nil {
		t.Fatalf("TCB 独立监听器绝不允许暴露 NodeJoinService.ExchangeJoinToken")
	}
	if _, err := tcbCli.ListJoinTokens(ctx, connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{})); err == nil {
		t.Fatalf("TCB 独立监听器绝不允许暴露 NodeJoinService.ListJoinTokens")
	}
}
