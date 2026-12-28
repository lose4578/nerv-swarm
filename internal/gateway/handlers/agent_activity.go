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

// AgentActivityHandler 实现 nerv.v1alpha1.AgentActivityService（仅挂载主控台网关，严禁挂载至 TCB 监听器）。
type AgentActivityHandler struct {
	backend gateway.AgentActivityBackend
}

var _ nervv1alpha1connect.AgentActivityServiceHandler = (*AgentActivityHandler)(nil)

// NewAgentActivityHandler 创建 AgentActivityService 处理器。
func NewAgentActivityHandler(backend gateway.AgentActivityBackend) *AgentActivityHandler {
	return &AgentActivityHandler{backend: backend}
}

func (h *AgentActivityHandler) ListAgentActivity(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListAgentActivityRequest],
) (*connect.Response[nervv1alpha1.ListAgentActivityResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentActivityBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetAgentId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListAgentActivity 必须指定 agent_id"))
	}
	resp, err := h.backend.ListAgentActivity(ctx, viewer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
