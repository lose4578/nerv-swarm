package handlers

import (
	"context"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// StreamHandler 实现 nerv.v1.StreamService（L1 WatchMeshSummary + TailScope + 60s UpdateDraft）。
type StreamHandler struct {
	hub      *streaming.Hub
	draft    gateway.DraftBackend
	replayer gateway.ScopeReplayer
}

var _ nervv1connect.StreamServiceHandler = (*StreamHandler)(nil)

// NewStreamHandler 创建 StreamService 处理器。
func NewStreamHandler(hub *streaming.Hub, draft gateway.DraftBackend) *StreamHandler {
	return NewStreamHandlerWithReplayer(hub, draft, nil)
}

// NewStreamHandlerWithReplayer 创建带历史重放器（B-02）的 StreamService 处理器。
func NewStreamHandlerWithReplayer(hub *streaming.Hub, draft gateway.DraftBackend, replayer gateway.ScopeReplayer) *StreamHandler {
	if hub == nil {
		hub = streaming.NewHub(streaming.DefaultBufferSize, nil)
	}
	if draft == nil {
		draft = streaming.NewDraftTracker(streaming.DraftHardCap, nil)
	}
	return &StreamHandler{
		hub:      hub,
		draft:    draft,
		replayer: replayer,
	}
}

func (h *StreamHandler) WatchMeshSummary(
	ctx context.Context,
	req *connect.Request[nervv1.WatchMeshSummaryRequest],
	stream *connect.ServerStream[nervv1.WatchMeshSummaryResponse],
) error {
	ownerID := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		ownerID = ac.Principal.GetOwnerId()
	}
	sub := h.hub.SubscribeSummaryAfterBarriers(ctx, ownerID, req.Msg.GetAfterBarriers(), 0)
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
	var viewer *nervv1.Principal
	ownerID := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		viewer = ac.Principal
		ownerID = ac.Principal.GetOwnerId()
	}
	// S-03 / S2-P1-09：私信频道使用单源可逆编码 spi.ParseDMChannel（dm.v2.<hexA>_<hexB>），严格校验双方之一才可订阅！
	if ch := strings.TrimSpace(req.Msg.GetChannel()); strings.HasPrefix(ch, spi.DMChannelV2Prefix) || strings.HasPrefix(ch, "dm.") {
		a, b, err := spi.ParseDMChannel(ch)
		if err != nil {
			return gateway.ToConnectError(err)
		}
		if viewer == nil {
			return gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "订阅 DM 频道必须携带认证主体"))
		}
		sub := viewer.GetSubjectId()
		if sub != a && sub != b && ownerID != a && ownerID != b {
			return gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止第三方订阅私信频道 %q", ch))
		}
	}

	bufSize := int(req.Msg.GetMaxBufferItems())
	sub := h.hub.SubscribeScopeForOwner(ctx, ownerID, req.Msg.GetScopeRef(), req.Msg.GetChannel(), bufSize)
	defer sub.Close()

	// B-02 / S2-P1-08：若客户端携带 after_ref 且配置了重放器，在发送 initial_barriers 后完整分页追平缺失消息，
	// 遇重放失败必须显式返回错误绝不静默跳帧！
	var replayedMaxSeq uint64
	sentInitial := false
	for {
		select {
		case <-ctx.Done():
			return nil
		case frame, ok := <-sub.Channel():
			if !ok {
				return nil
			}
			if msg := frame.GetMessage(); msg != nil && replayedMaxSeq > 0 && msg.GetRef().GetSeq() <= replayedMaxSeq {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
			if !sentInitial && frame.GetInitialBarriers() != nil {
				sentInitial = true
				if h.replayer != nil && req.Msg.GetAfterRef() != nil {
					replayed, rErr := h.replayer.ReplayScopeAfter(ctx, viewer, req.Msg.GetScopeRef(), req.Msg.GetChannel(), req.Msg.GetAfterRef())
					if rErr != nil {
						return gateway.ToConnectError(rErr)
					}
					for _, m := range replayed {
						if m.GetRef().GetSeq() > replayedMaxSeq {
							replayedMaxSeq = m.GetRef().GetSeq()
						}
						if err := stream.Send(&nervv1.TailScopeResponse{
							SubscriptionId: sub.ID,
							Frame:          &nervv1.TailScopeResponse_Message{Message: m},
						}); err != nil {
							return err
						}
					}
				}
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
	if h.hub != nil && ownerID != "" && state != nil && req.Msg.GetTargetScopeRef() != "" {
		h.hub.PublishDraftState(req.Msg.GetTargetScopeRef(), ownerID, state)
	}
	return connect.NewResponse(&nervv1.UpdateDraftResponse{State: state}), nil
}
