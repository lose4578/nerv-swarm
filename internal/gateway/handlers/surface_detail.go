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

// SurfaceDetailHandler 实现 Wave 2 nerv.v1alpha1.SurfaceDetailService（L2 按需聚焦详细流）。
// 与 L1 WatchMeshSummary 物理分离，严格强制已认证 Owner 身份隔离与单调递增 interest_rev。
type SurfaceDetailHandler struct {
	backend gateway.SurfaceDetailBackend
}

var _ nervv1alpha1connect.SurfaceDetailServiceHandler = (*SurfaceDetailHandler)(nil)

// NewSurfaceDetailHandler 创建 SurfaceDetailService 处理器。
func NewSurfaceDetailHandler(backend gateway.SurfaceDetailBackend) *SurfaceDetailHandler {
	return &SurfaceDetailHandler{backend: backend}
}

func requireSurfaceViewer(ctx context.Context) (*nervv1.Principal, error) {
	viewer := viewerFromContext(ctx)
	if viewer == nil || strings.TrimSpace(viewer.GetOwnerId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "L2 详细流要求已认证的 Owner 主体身份")
	}
	return viewer, nil
}

func (h *SurfaceDetailHandler) WatchSurfaceDetail(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.WatchSurfaceDetailRequest],
	stream *connect.ServerStream[nervv1alpha1.WatchSurfaceDetailResponse],
) error {
	if h.backend == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("SurfaceDetailBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetSubscriptionId()) == "" {
		return gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "subscription_id 不能为空"))
	}
	if req.Msg.GetInterestRev() == 0 {
		return gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "interest_rev 必须严格大于 0"))
	}
	for _, sr := range req.Msg.GetScopeRefs() {
		if _, err := spi.ParseScopeRef(sr); err != nil {
			return gateway.ToConnectError(err)
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	ch, cleanup, err := h.backend.WatchSurfaceDetail(ctx, viewer, req.Msg)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return nil
		}
		return gateway.ToConnectError(err)
	}
	if cleanup != nil {
		defer cleanup()
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case frame, ok := <-ch:
			if !ok {
				return nil
			}
			if ctx.Err() != nil {
				return nil
			}
			if err := stream.Send(frame); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}
	}
}

func (h *SurfaceDetailHandler) UpdateSurfaceInterest(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.UpdateSurfaceInterestRequest],
) (*connect.Response[nervv1alpha1.UpdateSurfaceInterestResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SurfaceDetailBackend 未配置"))
	}
	viewer, err := requireSurfaceViewer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetSubscriptionId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "subscription_id 不能为空"))
	}
	if req.Msg.GetInterestRev() == 0 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "interest_rev 必须严格大于 0"))
	}
	for _, sr := range req.Msg.GetScopeRefs() {
		if _, err := spi.ParseScopeRef(sr); err != nil {
			return nil, gateway.ToConnectError(err)
		}
	}
	resp, err := h.backend.UpdateSurfaceInterest(ctx, viewer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
