package handlers

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// SwarmHandler 实现 nerv.v1.SwarmService。
type SwarmHandler struct {
	backend        gateway.SwarmBackend
	localTrustOnly bool
}

var _ nervv1connect.SwarmServiceHandler = (*SwarmHandler)(nil)

// NewSwarmHandler 创建 SwarmService 处理器。
func NewSwarmHandler(backend gateway.SwarmBackend, localTrustOnly bool) *SwarmHandler {
	return &SwarmHandler{
		backend:        backend,
		localTrustOnly: localTrustOnly,
	}
}

func (h *SwarmHandler) CreateProject(ctx context.Context, req *connect.Request[nervv1.CreateProjectRequest]) (*connect.Response[nervv1.CreateProjectResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetName() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "project name 不能为空"))
	}
	resp, err := h.backend.CreateProject(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) ListProjects(ctx context.Context, req *connect.Request[nervv1.ListProjectsRequest]) (*connect.Response[nervv1.ListProjectsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	resp, err := h.backend.ListProjects(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) StartSwarm(ctx context.Context, req *connect.Request[nervv1.StartSwarmRequest]) (*connect.Response[nervv1.StartSwarmResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.StartSwarm(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) PromoteSession(ctx context.Context, req *connect.Request[nervv1.PromoteSessionRequest]) (*connect.Response[nervv1.PromoteSessionResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetAdopt() && req.Msg.GetAdoptEndpoint() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "显式 --adopt 模式必须提供 adopt_endpoint"))
	}
	resp, err := h.backend.PromoteSession(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) ControlAgent(ctx context.Context, req *connect.Request[nervv1.ControlAgentRequest]) (*connect.Response[nervv1.ControlAgentResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetAgentId() == "" || req.Msg.GetAction() == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_UNSPECIFIED {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 与 action 不能为空"))
	}
	resp, err := h.backend.ControlAgent(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) CancelTurn(ctx context.Context, req *connect.Request[nervv1.CancelTurnRequest]) (*connect.Response[nervv1.CancelTurnResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetAgentId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 不能为空"))
	}
	resp, err := h.backend.CancelTurn(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) EmergencyStop(ctx context.Context, req *connect.Request[nervv1.EmergencyStopRequest]) (*connect.Response[nervv1.EmergencyStopResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetNodeId() == "" && req.Msg.GetSwarmId() == "" && req.Msg.GetAgentId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStop 至少需指定 node_id、swarm_id 或 agent_id 之一"))
	}
	resp, err := h.backend.EmergencyStop(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) GetMeshOverview(ctx context.Context, req *connect.Request[nervv1.GetMeshOverviewRequest]) (*connect.Response[nervv1.GetMeshOverviewResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	resp, err := h.backend.GetMeshOverview(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.localTrustOnly {
		resp.LocalTrustOnly = true
	} else if ac, ok := gateway.AuthFromContext(ctx); ok && ac.LocalTrustOnly {
		resp.LocalTrustOnly = true
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) GetSwarmSnapshot(ctx context.Context, req *connect.Request[nervv1.GetSwarmSnapshotRequest]) (*connect.Response[nervv1.GetSwarmSnapshotResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if req.Msg.GetSwarmId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_id 不能为空"))
	}
	resp, err := h.backend.GetSwarmSnapshot(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) NotifySelf(ctx context.Context, req *connect.Request[nervv1.NotifySelfRequest]) (*connect.Response[nervv1.NotifySelfResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetInstanceId() == "" || req.Msg.GetRunEpoch() == 0 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NotifySelf 必须提供 instance_id 与 run_epoch >= 1"))
	}
	resp, err := h.backend.NotifySelf(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
