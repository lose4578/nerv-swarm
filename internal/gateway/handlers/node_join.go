package handlers

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// NodeJoinHandler 实现 nerv.v1alpha1.NodeJoinService（仅挂载主网关，严禁挂载至 TCB 监听器）。
type NodeJoinHandler struct {
	backend gateway.NodeJoinBackend
}

var _ nervv1alpha1connect.NodeJoinServiceHandler = (*NodeJoinHandler)(nil)

// NewNodeJoinHandler 创建 NodeJoinService 处理器。
func NewNodeJoinHandler(backend gateway.NodeJoinBackend) *NodeJoinHandler {
	return &NodeJoinHandler{backend: backend}
}

func requireAuthenticatedHuman(ctx context.Context) error {
	ac, ok := gateway.AuthFromContext(ctx)
	if !ok || ac.Principal == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少调用方认证上下文")
	}
	p := ac.Principal
	if p.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN ||
		strings.TrimSpace(p.GetOwnerId()) == "" ||
		strings.TrimSpace(p.GetSubjectId()) == "" ||
		strings.EqualFold(strings.TrimSpace(p.GetSubjectId()), "unauthenticated") {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Join Token 管理接口仅允许已认证人类主体调用")
	}
	return nil
}

func (h *NodeJoinHandler) CreateJoinToken(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.CreateJoinTokenRequest],
) (*connect.Response[nervv1alpha1.CreateJoinTokenResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("NodeJoinBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.CreateJoinToken(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *NodeJoinHandler) ListJoinTokens(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListJoinTokensRequest],
) (*connect.Response[nervv1alpha1.ListJoinTokensResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("NodeJoinBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.ListJoinTokens(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *NodeJoinHandler) RevokeJoinToken(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.RevokeJoinTokenRequest],
) (*connect.Response[nervv1alpha1.RevokeJoinTokenResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("NodeJoinBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetTokenId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "token_id 不能为空"))
	}
	resp, err := h.backend.RevokeJoinToken(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

// ExchangeJoinToken 属于公开引导 RPC：不依赖预先人类会话，凭一次性 256-bit join_token 在后端完成 CAS 鉴权消费。
func (h *NodeJoinHandler) ExchangeJoinToken(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ExchangeJoinTokenRequest],
) (*connect.Response[nervv1alpha1.ExchangeJoinTokenResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("NodeJoinBackend 未配置"))
	}
	if strings.TrimSpace(req.Msg.GetJoinToken()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "join_token 不能为空"))
	}
	resp, err := h.backend.ExchangeJoinToken(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
