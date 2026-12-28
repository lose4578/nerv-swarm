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

// FederationAdminHandler 实现 G-15 nerv.v1alpha1.FederationAdminService。
type FederationAdminHandler struct {
	backend gateway.FederationAdminBackend
}

var _ nervv1alpha1connect.FederationAdminServiceHandler = (*FederationAdminHandler)(nil)

func NewFederationAdminHandler(backend gateway.FederationAdminBackend) *FederationAdminHandler {
	return &FederationAdminHandler{backend: backend}
}

func (h *FederationAdminHandler) ListPeers(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListPeersRequest],
) (*connect.Response[nervv1alpha1.ListPeersResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationAdminBackend 未配置"))
	}
	resp, err := h.backend.ListPeers(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

// OperatorHandler 实现 G-16 nerv.v1alpha1.OperatorService。
type OperatorHandler struct {
	backend gateway.OperatorBackend
}

var _ nervv1alpha1connect.OperatorServiceHandler = (*OperatorHandler)(nil)

func NewOperatorHandler(backend gateway.OperatorBackend) *OperatorHandler {
	return &OperatorHandler{backend: backend}
}

func (h *OperatorHandler) GetOperatorSession(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.GetOperatorSessionRequest],
) (*connect.Response[nervv1alpha1.GetOperatorSessionResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("OperatorBackend 未配置"))
	}
	resp, err := h.backend.GetOperatorSession(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

// HomePlacementHandler 实现 G-17 nerv.v1alpha1.HomePlacementService。
type HomePlacementHandler struct {
	backend gateway.HomePlacementBackend
}

var _ nervv1alpha1connect.HomePlacementServiceHandler = (*HomePlacementHandler)(nil)

func NewHomePlacementHandler(backend gateway.HomePlacementBackend) *HomePlacementHandler {
	return &HomePlacementHandler{backend: backend}
}

func (h *HomePlacementHandler) ListSwarmHomes(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListSwarmHomesRequest],
) (*connect.Response[nervv1alpha1.ListSwarmHomesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("HomePlacementBackend 未配置"))
	}
	resp, err := h.backend.ListSwarmHomes(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

// AgentLifecycleHandler 实现 G-29 nerv.v1alpha1.AgentLifecycleService（StartAgent / ListProfiles）。
type AgentLifecycleHandler struct {
	backend gateway.AgentLifecycleBackend
}

var _ nervv1alpha1connect.AgentLifecycleServiceHandler = (*AgentLifecycleHandler)(nil)

func NewAgentLifecycleHandler(backend gateway.AgentLifecycleBackend) *AgentLifecycleHandler {
	return &AgentLifecycleHandler{backend: backend}
}

func (h *AgentLifecycleHandler) StartAgent(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.StartAgentRequest],
) (*connect.Response[nervv1alpha1.StartAgentResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentLifecycleBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetSwarmId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "StartAgent 必须指定 swarm_id"))
	}
	for _, refURI := range req.Msg.GetRefUris() {
		if _, err := spi.ParseRefURI(refURI); err != nil {
			return nil, gateway.ToConnectError(err)
		}
	}
	resp, err := h.backend.StartAgent(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *AgentLifecycleHandler) ListProfiles(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListProfilesRequest],
) (*connect.Response[nervv1alpha1.ListProfilesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentLifecycleBackend 未配置"))
	}
	resp, err := h.backend.ListProfiles(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *AgentLifecycleHandler) BrowseNodeDirectories(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.BrowseNodeDirectoriesRequest],
) (*connect.Response[nervv1alpha1.BrowseNodeDirectoriesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentLifecycleBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetNodeId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "BrowseNodeDirectories 必须指定 node_id"))
	}
	resp, err := h.backend.BrowseNodeDirectories(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *AgentLifecycleHandler) CreateNodeDirectory(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.CreateNodeDirectoryRequest],
) (*connect.Response[nervv1alpha1.CreateNodeDirectoryResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentLifecycleBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetNodeId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CreateNodeDirectory 必须指定 node_id"))
	}
	resp, err := h.backend.CreateNodeDirectory(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *AgentLifecycleHandler) ListNodeHarnessModels(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListNodeHarnessModelsRequest],
) (*connect.Response[nervv1alpha1.ListNodeHarnessModelsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("AgentLifecycleBackend 未配置"))
	}
	if err := requireAuthenticatedHuman(ctx); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetNodeId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListNodeHarnessModels 必须指定 node_id"))
	}
	resp, err := h.backend.ListNodeHarnessModels(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
