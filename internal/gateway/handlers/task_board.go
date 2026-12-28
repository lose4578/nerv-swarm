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

// TaskBoardHandler 实现 nerv.v1alpha1.TaskBoardService（仅挂载主控台网关，严禁挂载至 TCB 监听器）。
type TaskBoardHandler struct {
	backend gateway.TaskBoardBackend
}

var _ nervv1alpha1connect.TaskBoardServiceHandler = (*TaskBoardHandler)(nil)

// NewTaskBoardHandler 创建 TaskBoardService 处理器。
func NewTaskBoardHandler(backend gateway.TaskBoardBackend) *TaskBoardHandler {
	return &TaskBoardHandler{backend: backend}
}

func (h *TaskBoardHandler) ListTasks(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListTasksRequest],
) (*connect.Response[nervv1alpha1.ListTasksResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("TaskBoardBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetSwarmId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ListTasks 必须指定 swarm_id"))
	}
	resp, err := h.backend.ListTasks(ctx, viewer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *TaskBoardHandler) PublishTask(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.PublishTaskRequest],
) (*connect.Response[nervv1alpha1.PublishTaskResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("TaskBoardBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetSwarmId()) == "" || strings.TrimSpace(req.Msg.GetTitle()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PublishTask 必须指定 swarm_id 与 title"))
	}
	resp, err := h.backend.PublishTask(ctx, viewer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *TaskBoardHandler) UpdateTask(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.UpdateTaskRequest],
) (*connect.Response[nervv1alpha1.UpdateTaskResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("TaskBoardBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetSwarmId()) == "" || strings.TrimSpace(req.Msg.GetTaskId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateTask 必须指定 swarm_id 与 task_id"))
	}
	resp, err := h.backend.UpdateTask(ctx, viewer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
