package handlers

import (
	"context"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// StreamHandler 实现 nerv.v1.StreamService（L1 WatchMeshSummary + TailScope + 60s UpdateDraft）。
type StreamHandler struct {
	hub   *streaming.Hub
	draft gateway.DraftBackend
}

var _ nervv1connect.StreamServiceHandler = (*StreamHandler)(nil)

// NewStreamHandler 创建 StreamService 处理器。
func NewStreamHandler(hub *streaming.Hub, draft gateway.DraftBackend) *StreamHandler {
	if hub == nil {
		hub = streaming.NewHub(streaming.DefaultBufferSize, nil)
	}
	if draft == nil {
		draft = streaming.NewDraftTracker(streaming.DraftHardCap, nil)
	}
	return &StreamHandler{
		hub:   hub,
		draft: draft,
	}
}

func (h *StreamHandler) WatchMeshSummary(
	ctx context.Context,
	req *connect.Request[nervv1.WatchMeshSummaryRequest],
	stream *connect.ServerStream[nervv1.WatchMeshSummaryResponse],
) error {
	sub := h.hub.SubscribeSummary(ctx, 0)
	defer sub.Close()

	for {
		select {
		case <-ctx.Done():
			return nil
		case frame, ok := <-sub.Channel():
			if !ok {
				return nil
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
		}
	}
}

func (h *StreamHandler) TailScope(
	ctx context.Context,
	req *connect.Request[nervv1.TailScopeRequest],
	stream *connect.ServerStream[nervv1.TailScopeResponse],
) error {
	if _, err := spi.ParseScopeRef(req.Msg.GetScopeRef()); err != nil {
		return gateway.ToConnectError(err)
	}
	bufSize := int(req.Msg.GetMaxBufferItems())
	sub := h.hub.SubscribeScope(ctx, req.Msg.GetScopeRef(), req.Msg.GetChannel(), bufSize)
	defer sub.Close()

	for {
		select {
		case <-ctx.Done():
			return nil
		case frame, ok := <-sub.Channel():
			if !ok {
				return nil
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
		}
	}
}

func (h *StreamHandler) UpdateDraft(
	ctx context.Context,
	req *connect.Request[nervv1.UpdateDraftRequest],
) (*connect.Response[nervv1.UpdateDraftResponse], error) {
	ownerID := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		ownerID = ac.Principal.GetOwnerId()
	}
	state, err := h.draft.UpdateDraft(ctx, ownerID, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(&nervv1.UpdateDraftResponse{State: state}), nil
}
