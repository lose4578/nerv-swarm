package handlers

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// FederationHandler 实现 nerv.v1.FederationService（多签、节点级委托、可证伪撤权）。
type FederationHandler struct {
	backend gateway.FederationBackend
	hub     *streaming.Hub
}

var _ nervv1connect.FederationServiceHandler = (*FederationHandler)(nil)

// NewFederationHandler 创建 FederationService 处理器。
func NewFederationHandler(backend gateway.FederationBackend, hub *streaming.Hub) *FederationHandler {
	return &FederationHandler{backend: backend, hub: hub}
}

func (h *FederationHandler) Propose(ctx context.Context, req *connect.Request[nervv1.ProposeRequest]) (*connect.Response[nervv1.ProposeResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetResourceKind() == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED || req.Msg.GetResourceKey() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Propose 必须提供 resource_kind 与 resource_key"))
	}
	resp, err := h.backend.Propose(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) SignProposal(ctx context.Context, req *connect.Request[nervv1.SignProposalRequest]) (*connect.Response[nervv1.SignProposalResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetChangeId() == "" || req.Msg.GetCardId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SignProposal 必须提供 change_id 与 card_id"))
	}
	resp, err := h.backend.SignProposal(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) GetProposal(ctx context.Context, req *connect.Request[nervv1.GetProposalRequest]) (*connect.Response[nervv1.GetProposalResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if req.Msg.GetChangeId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "change_id 不能为空"))
	}
	resp, err := h.backend.GetProposal(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) GrantDelegation(ctx context.Context, req *connect.Request[nervv1.GrantDelegationRequest]) (*connect.Response[nervv1.GrantDelegationResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	d := req.Msg.GetDelegation()
	if d == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "delegation 不能为空"))
	}
	if d.GetDelegable() {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "节点级 Delegation 硬编码不可转授（delegable 必须为 false）"))
	}
	resp, err := h.backend.GrantDelegation(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) RevokeDelegation(ctx context.Context, req *connect.Request[nervv1.RevokeDelegationRequest]) (*connect.Response[nervv1.RevokeDelegationResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetDelegationId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "delegation_id 不能为空"))
	}
	resp, err := h.backend.RevokeDelegation(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) ListDelegations(ctx context.Context, req *connect.Request[nervv1.ListDelegationsRequest]) (*connect.Response[nervv1.ListDelegationsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	resp, err := h.backend.ListDelegations(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) RevokePeer(ctx context.Context, req *connect.Request[nervv1.RevokePeerRequest]) (*connect.Response[nervv1.RevokePeerResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetPeerOwnerId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "peer_owner_id 不能为空"))
	}
	resp, err := h.backend.RevokePeer(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	// 撤权生效立即使在途流订阅失效，驱动客户端执行分作用域 EventRef 屏障重同步。
	if h.hub != nil {
		if resp.GetStatus() != nil && resp.GetStatus().GetAuthEpoch() > 0 {
			h.hub.SetControlRev("auth_epoch:"+req.Msg.GetPeerOwnerId(), resp.GetStatus().GetAuthEpoch())
		}
		h.hub.InvalidateAll("peer_revoked")
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationHandler) GetRevocationStatus(ctx context.Context, req *connect.Request[nervv1.GetRevocationStatusRequest]) (*connect.Response[nervv1.GetRevocationStatusResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationBackend 未配置"))
	}
	if req.Msg.GetPeerOwnerId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "peer_owner_id 不能为空"))
	}
	resp, err := h.backend.GetRevocationStatus(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
