package handlers

import (
	"context"
	"errors"
	"strings"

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
	// R4-P1-02 / R6-P1-05 / G-21：拦截纯空白目标、统一 TrimSpace 规范化目标 ID，并强验四类停止目标严格互斥（== 1）！
	if (req.Msg.GetNodeId() != "" && strings.TrimSpace(req.Msg.GetNodeId()) == "") ||
		(req.Msg.GetSwarmId() != "" && strings.TrimSpace(req.Msg.GetSwarmId()) == "") ||
		(req.Msg.GetAgentId() != "" && strings.TrimSpace(req.Msg.GetAgentId()) == "") {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStop 的 node_id/swarm_id/agent_id 不可为空白字符串"))
	}
	req.Msg.NodeId = strings.TrimSpace(req.Msg.GetNodeId())
	req.Msg.SwarmId = strings.TrimSpace(req.Msg.GetSwarmId())
	req.Msg.AgentId = strings.TrimSpace(req.Msg.GetAgentId())
	targetCount := 0
	if req.Msg.GetAllOwnedNodes() {
		targetCount++
	}
	if req.Msg.GetNodeId() != "" {
		targetCount++
	}
	if req.Msg.GetSwarmId() != "" {
		targetCount++
	}
	if req.Msg.GetAgentId() != "" {
		targetCount++
	}
	if targetCount == 0 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStop 至少需指定 node_id、swarm_id、agent_id 或 all_owned_nodes 之一"))
	}
	if targetCount > 1 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStop 中 all_owned_nodes、node_id、swarm_id、agent_id 四类目标严格互斥，仅允许指定其中一项"))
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

func (h *SwarmHandler) ListAgents(ctx context.Context, req *connect.Request[nervv1.ListAgentsRequest]) (*connect.Response[nervv1.ListAgentsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	resp, err := h.backend.ListAgents(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) ListSwarms(ctx context.Context, req *connect.Request[nervv1.ListSwarmsRequest]) (*connect.Response[nervv1.ListSwarmsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	resp, err := h.backend.ListSwarms(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *SwarmHandler) ResumeAfterStop(ctx context.Context, req *connect.Request[nervv1.ResumeAfterStopRequest]) (*connect.Response[nervv1.ResumeAfterStopResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SwarmBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if (req.Msg.GetNodeId() != "" && strings.TrimSpace(req.Msg.GetNodeId()) == "") ||
		(req.Msg.GetSwarmId() != "" && strings.TrimSpace(req.Msg.GetSwarmId()) == "") ||
		(req.Msg.GetAgentId() != "" && strings.TrimSpace(req.Msg.GetAgentId()) == "") {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeAfterStop 的 node_id/swarm_id/agent_id 不可为空白字符串"))
	}
	req.Msg.NodeId = strings.TrimSpace(req.Msg.GetNodeId())
	req.Msg.SwarmId = strings.TrimSpace(req.Msg.GetSwarmId())
	req.Msg.AgentId = strings.TrimSpace(req.Msg.GetAgentId())
	resumeTargets := 0
	if req.Msg.GetNodeId() != "" {
		resumeTargets++
	}
	if req.Msg.GetSwarmId() != "" {
		resumeTargets++
	}
	if req.Msg.GetAgentId() != "" {
		resumeTargets++
	}
	if resumeTargets > 1 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeAfterStop 中 node_id、swarm_id、agent_id 互斥，至多指定其中一项"))
	}
	resp, err := h.backend.ResumeAfterStop(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
