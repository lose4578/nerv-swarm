package handlers

import (
	"context"
	"errors"
	"slices"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// DiagnosticHandler 实现 nerv.v1.DiagnosticService。
type DiagnosticHandler struct {
	backend gateway.DiagnosticBackend
	cfg     gateway.Config
	services []string
}

var _ nervv1connect.DiagnosticServiceHandler = (*DiagnosticHandler)(nil)

// NewDiagnosticHandler 创建 DiagnosticService 处理器。
func NewDiagnosticHandler(backend gateway.DiagnosticBackend, cfg gateway.Config, services []string) *DiagnosticHandler {
	protoVer := cfg.ProtocolVersion
	if protoVer == "" {
		protoVer = gateway.DefaultProtocolVersion
	}
	cfg.ProtocolVersion = protoVer
	return &DiagnosticHandler{
		backend:  backend,
		cfg:      cfg,
		services: slices.Clone(services),
	}
}

// LookupOperation 强制执行同范围鉴权（Same-Scope Authz），严禁跨主体/跨权威借 op_id 探测他人操作结果。
func (h *DiagnosticHandler) LookupOperation(ctx context.Context, req *connect.Request[nervv1.LookupOperationRequest]) (*connect.Response[nervv1.LookupOperationResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DiagnosticBackend 未配置"))
	}
	key := req.Msg.GetKey()
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		p := ac.Principal
		// 仅允许同一 (issuer, subject_id) 主体或本权威域内同一 owner 的人类主体查账。
		sameSubject := p.GetIssuer() == key.GetIssuer() && p.GetSubjectId() == key.GetSubjectId()
		sameOwnerHuman := p.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN &&
			p.GetIssuer() == key.GetIssuer() &&
			p.GetOwnerId() != "" &&
			(p.GetOwnerId() == key.GetSubjectId() || p.GetSubjectId() == p.GetOwnerId())
		if !sameSubject && !sameOwnerHuman {
			return nil, gateway.ToConnectError(spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"LookupOperation 同范围鉴权失败：禁止跨主体探测 op_key(%s/%s)",
				key.GetIssuer(), key.GetSubjectId(),
			))
		}
	}

	res, err := h.backend.LookupOperation(ctx, key)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(&nervv1.LookupOperationResponse{Result: res}), nil
}

func (h *DiagnosticHandler) ExplainAgent(ctx context.Context, req *connect.Request[nervv1.ExplainAgentRequest]) (*connect.Response[nervv1.ExplainAgentResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DiagnosticBackend 未配置"))
	}
	if req.Msg.GetAgentId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 不能为空"))
	}
	exp, err := h.backend.ExplainAgent(ctx, req.Msg.GetAgentId())
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(&nervv1.ExplainAgentResponse{Explanation: exp}), nil
}

func (h *DiagnosticHandler) GetCacheMetrics(ctx context.Context, req *connect.Request[nervv1.GetCacheMetricsRequest]) (*connect.Response[nervv1.GetCacheMetricsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DiagnosticBackend 未配置"))
	}
	resp, err := h.backend.GetCacheMetrics(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DiagnosticHandler) GetCapabilities(ctx context.Context, _ *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	localTrust := h.cfg.LocalTrustOnly
	var principal *nervv1.Principal
	if ac, ok := gateway.AuthFromContext(ctx); ok {
		if ac.LocalTrustOnly {
			localTrust = true
		}
		principal = ac.Principal
	}
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion:   h.cfg.ProtocolVersion,
		SupportedFeatures: slices.Clone(h.cfg.SupportedFeatures),
		Services:          slices.Clone(h.services),
		LocalTrustOnly:    localTrust,
		Principal:         principal,
		AuthorityId:       h.cfg.AuthorityID,
		AuthorityName:     h.cfg.AuthorityName,
		TcbOrigin:         h.cfg.TCBOrigin,
	}), nil
}

func (h *DiagnosticHandler) ListCapabilityEvidence(ctx context.Context, req *connect.Request[nervv1.ListCapabilityEvidenceRequest]) (*connect.Response[nervv1.ListCapabilityEvidenceResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DiagnosticBackend 未配置"))
	}
	resp, err := h.backend.ListCapabilityEvidence(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DiagnosticHandler) ListOperations(ctx context.Context, req *connect.Request[nervv1.ListOperationsRequest]) (*connect.Response[nervv1.ListOperationsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DiagnosticBackend 未配置"))
	}
	resp, err := h.backend.ListOperations(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
