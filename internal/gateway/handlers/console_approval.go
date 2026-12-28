package handlers

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// ConsoleApprovalHandler 实现 nerv.v1alpha1.ConsoleApprovalService（仅挂载主网关，严禁挂载至 TCB 监听器）。
type ConsoleApprovalHandler struct {
	backend             gateway.ConsoleApprovalBackend
	inbox               gateway.InboxBackend
	hub                 *streaming.Hub
	requireTCBApproval  bool
	allowUDSNativeReply bool
}

var _ nervv1alpha1connect.ConsoleApprovalServiceHandler = (*ConsoleApprovalHandler)(nil)

// NewConsoleApprovalHandler 创建主控台已登录会话直批处理器。
func NewConsoleApprovalHandler(
	backend gateway.ConsoleApprovalBackend,
	inbox gateway.InboxBackend,
	hub *streaming.Hub,
	requireTCBApproval bool,
	allowUDSNativeReply bool,
) *ConsoleApprovalHandler {
	return &ConsoleApprovalHandler{
		backend:             backend,
		inbox:               inbox,
		hub:                 hub,
		requireTCBApproval:  requireTCBApproval,
		allowUDSNativeReply: allowUDSNativeReply,
	}
}

func (h *ConsoleApprovalHandler) SubmitCardDecision(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.SubmitCardDecisionRequest],
) (*connect.Response[nervv1alpha1.SubmitCardDecisionResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("ConsoleApprovalBackend 未配置"))
	}
	if h.requireTCBApproval {
		return nil, gateway.ToConnectError(spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"服务端已启用严格 TCB 二次认证（require_tcb_approval=true），请前往独立 /tcb/confirm 完成签字",
		))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetCardId()) == "" || strings.TrimSpace(req.Msg.GetDecisionOptionId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"card_id 与 decision_option_id 不能为空",
		))
	}

	// FA-6 防护：本机 UDS 默认禁止直批（防同 UID Agent 借本地 UDS 自批），仅放行明确拒绝选项。
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.ViaUDS && !h.allowUDSNativeReply {
		if !h.isDenyDecision(ctx, req.Msg.GetCardId(), req.Msg.GetDecisionOptionId()) {
			return nil, gateway.ToConnectError(spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"FA-6 安全底线：本机 UDS 默认禁止直接批复审批卡（仅放行明确拒绝），请通过已登录浏览器会话或独立可信端确认",
			))
		}
	}

	resp, err := h.backend.SubmitCardDecision(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetNewCardRev() > 0 {
		h.hub.SetControlRev("card_rev", resp.GetNewCardRev())
	}
	return connect.NewResponse(resp), nil
}

func (h *ConsoleApprovalHandler) isDenyDecision(ctx context.Context, cardID, optionID string) bool {
	if isDenyOptionID(optionID) {
		return true
	}
	if h.inbox == nil {
		return false
	}
	cardResp, err := h.inbox.GetCard(ctx, &nervv1.GetCardRequest{CardId: cardID})
	if err != nil || cardResp.GetCard() == nil {
		return false
	}
	for _, opt := range cardResp.GetCard().GetOptions() {
		if opt.GetOptionId() == optionID && opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
			return true
		}
	}
	return false
}

func isDenyOptionID(optionID string) bool {
	lower := strings.ToLower(strings.TrimSpace(optionID))
	return lower == "deny" || lower == "reject" || lower == "reject_once" || lower == "cancel"
}
