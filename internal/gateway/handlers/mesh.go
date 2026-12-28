// Package handlers 实现全部北向 ConnectRPC 服务的薄协议处理器。
// 严格遵守架构红线：零本地存储、零业务逻辑越界、零横向导入 M1–M5。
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

// MeshHandler 实现 nerv.v1.MeshService。
type MeshHandler struct {
	backend gateway.MeshBackend
}

var _ nervv1connect.MeshServiceHandler = (*MeshHandler)(nil)

// NewMeshHandler 创建 MeshService 处理器。
func NewMeshHandler(backend gateway.MeshBackend) *MeshHandler {
	return &MeshHandler{backend: backend}
}

func (h *MeshHandler) ListNodes(ctx context.Context, req *connect.Request[nervv1.ListNodesRequest]) (*connect.Response[nervv1.ListNodesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	resp, err := h.backend.ListNodes(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *MeshHandler) GetNode(ctx context.Context, req *connect.Request[nervv1.GetNodeRequest]) (*connect.Response[nervv1.GetNodeResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	if req.Msg.GetNodeId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "node_id 不能为空"))
	}
	resp, err := h.backend.GetNode(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *MeshHandler) ReportNodeBeacon(ctx context.Context, req *connect.Request[nervv1.ReportNodeBeaconRequest]) (*connect.Response[nervv1.ReportNodeBeaconResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetBeacon() == nil || req.Msg.GetBeacon().GetNodeId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "beacon.node_id 不能为空"))
	}
	resp, err := h.backend.ReportNodeBeacon(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *MeshHandler) WatchNodeBeacons(ctx context.Context, req *connect.Request[nervv1.WatchNodeBeaconsRequest], stream *connect.ServerStream[nervv1.WatchNodeBeaconsResponse]) error {
	if h.backend == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	if ctx.Err() != nil {
		return nil
	}
	ch, err := h.backend.WatchNodeBeacons(ctx, req.Msg)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		return gateway.ToConnectError(err)
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if ctx.Err() != nil {
				return nil
			}
			if err := stream.Send(ev); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

func (h *MeshHandler) UpdateNodeState(ctx context.Context, req *connect.Request[nervv1.UpdateNodeStateRequest]) (*connect.Response[nervv1.UpdateNodeStateResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetNodeId() == "" || req.Msg.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_UNSPECIFIED {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "node_id 与 target_state 均不能为空"))
	}
	resp, err := h.backend.UpdateNodeState(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *MeshHandler) GetTopology(ctx context.Context, req *connect.Request[nervv1.GetTopologyRequest]) (*connect.Response[nervv1.GetTopologyResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("MeshBackend 未配置"))
	}
	resp, err := h.backend.GetTopology(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
