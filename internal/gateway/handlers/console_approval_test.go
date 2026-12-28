package handlers

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

type stubConsoleApprovalBackend struct {
	called int
	last   *nervv1alpha1.SubmitCardDecisionRequest
	resp   *nervv1alpha1.SubmitCardDecisionResponse
	err    error
}

func (s *stubConsoleApprovalBackend) SubmitCardDecision(_ context.Context, req *nervv1alpha1.SubmitCardDecisionRequest) (*nervv1alpha1.SubmitCardDecisionResponse, error) {
	s.called++
	s.last = req
	if s.err != nil {
		return nil, s.err
	}
	if s.resp != nil {
		return s.resp, nil
	}
	return &nervv1alpha1.SubmitCardDecisionResponse{
		CardState:  nervv1.CardState_CARD_STATE_APPLIED,
		NewCardRev: 5,
	}, nil
}

type stubInboxGetter struct {
	card *nervv1.PendingConfirmationCard
}

func (s *stubInboxGetter) ListInbox(context.Context, *nervv1.ListInboxRequest) (*nervv1.ListInboxResponse, error) {
	return &nervv1.ListInboxResponse{}, nil
}
func (s *stubInboxGetter) GetCard(context.Context, *nervv1.GetCardRequest) (*nervv1.GetCardResponse, error) {
	return &nervv1.GetCardResponse{Card: s.card}, nil
}
func (s *stubInboxGetter) PrepareSignRequest(context.Context, *nervv1.PrepareSignRequestRequest) (*nervv1.PrepareSignRequestResponse, error) {
	return &nervv1.PrepareSignRequestResponse{}, nil
}
func (s *stubInboxGetter) DecideCard(context.Context, *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
	return &nervv1.DecideCardResponse{}, nil
}
func (s *stubInboxGetter) AnswerQuestion(context.Context, *nervv1.AnswerQuestionRequest) (*nervv1.AnswerQuestionResponse, error) {
	return &nervv1.AnswerQuestionResponse{}, nil
}
func (s *stubInboxGetter) GetNativePayload(context.Context, *nervv1.GetNativePayloadRequest) (*nervv1.GetNativePayloadResponse, error) {
	return &nervv1.GetNativePayloadResponse{}, nil
}

func sampleApprovalReq(opt string) *connect.Request[nervv1alpha1.SubmitCardDecisionRequest] {
	return connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-test",
			SubjectId:   "human:alice",
			TargetScope: "card-1",
			OpId:        "01950000-0000-7000-8000-000000000001",
		},
		CardId:           "card-1",
		ExpectedCardRev:  1,
		DecisionOptionId: opt,
	})
}

func humanAuthCtx(viaUDS bool) context.Context {
	return gateway.WithAuthContext(context.Background(), gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer:    "hub-test",
			SubjectId: "human:alice",
			OwnerId:   "owner_alice",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
		ViaUDS: viaUDS,
	})
}

func TestConsoleApprovalHandlerGuards(t *testing.T) {
	// 1. requireTCBApproval=true 必须硬拒并绝不调用后端
	be := &stubConsoleApprovalBackend{}
	hStrict := NewConsoleApprovalHandler(be, nil, nil, true, false)
	if _, err := hStrict.SubmitCardDecision(humanAuthCtx(false), sampleApprovalReq("approve")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("requireTCBApproval=true 应返回 PermissionDenied，实际: %v", err)
	}
	if be.called != 0 {
		t.Fatalf("requireTCBApproval=true 不得调用后端，实际 called=%d", be.called)
	}

	// 2. 拒绝匿名、Agent、Node、Service 主体
	hOpen := NewConsoleApprovalHandler(be, nil, nil, false, false)
	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"no_auth", context.Background()},
		{"unauthenticated", gateway.WithAuthContext(context.Background(), gateway.AuthContext{
			Principal: &nervv1.Principal{Issuer: "hub-test", SubjectId: "unauthenticated", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED},
		})},
		{"agent", gateway.WithAuthContext(context.Background(), gateway.AuthContext{
			Principal: &nervv1.Principal{Issuer: "hub-test", SubjectId: "ag-1", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT},
		})},
		{"node", gateway.WithAuthContext(context.Background(), gateway.AuthContext{
			Principal: &nervv1.Principal{Issuer: "hub-test", SubjectId: "node-1", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_NODE},
		})},
		{"service", gateway.WithAuthContext(context.Background(), gateway.AuthContext{
			Principal: &nervv1.Principal{Issuer: "hub-test", SubjectId: "svc-1", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE},
		})},
	} {
		if _, err := hOpen.SubmitCardDecision(tc.ctx, sampleApprovalReq("approve")); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("场景 %s 应返回 PermissionDenied，实际: %v", tc.name, err)
		}
	}

	// 3. 参数校验：缺少 card_id 或 decision_option_id 返回 InvalidArgument
	badReq := sampleApprovalReq("")
	if _, err := hOpen.SubmitCardDecision(humanAuthCtx(false), badReq); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("空 decision_option_id 应返 InvalidArgument，实际: %v", err)
	}

	// 4. FA-6 UDS 防护：默认禁止非拒绝选项；显式 deny/reject 及 PERMISSION_OPTION_SCOPE_DENY 放行
	inboxStub := &stubInboxGetter{
		card: &nervv1.PendingConfirmationCard{
			CardId: "card-1",
			Options: []*nervv1.PermissionOption{
				{OptionId: "custom_block", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
			},
		},
	}
	hub := streaming.NewHub(16, nil)
	defer hub.Close()
	hUDS := NewConsoleApprovalHandler(be, inboxStub, hub, false, false)

	if _, err := hUDS.SubmitCardDecision(humanAuthCtx(true), sampleApprovalReq("approve")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("FA-6：本机 UDS 非拒绝选项应被拦截，实际: %v", err)
	}
	if _, err := hUDS.SubmitCardDecision(humanAuthCtx(true), sampleApprovalReq("reject")); err != nil {
		t.Fatalf("FA-6：本机 UDS 明确 reject 应放行，实际: %v", err)
	}
	if _, err := hUDS.SubmitCardDecision(humanAuthCtx(true), sampleApprovalReq("custom_block")); err != nil {
		t.Fatalf("FA-6：本机 UDS PERMISSION_OPTION_SCOPE_DENY 应放行，实际: %v", err)
	}

	// 5. 正常已认证人类会话直批成功，并推进 hub card_rev
	resp, err := hUDS.SubmitCardDecision(humanAuthCtx(false), sampleApprovalReq("approve"))
	if err != nil {
		t.Fatalf("正常已认证人类会话直批失败: %v", err)
	}
	if resp.Msg.GetNewCardRev() != 5 || resp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("返回状态异常: %+v", resp.Msg)
	}
}
