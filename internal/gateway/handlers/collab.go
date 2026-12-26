package handlers

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

// CollabHandler 实现 nerv.v1.CollabService。
type CollabHandler struct {
	backend gateway.CollabBackend
	hub     *streaming.Hub
}

var _ nervv1connect.CollabServiceHandler = (*CollabHandler)(nil)

// NewCollabHandler 创建 CollabService 处理器。
func NewCollabHandler(backend gateway.CollabBackend, hub *streaming.Hub) *CollabHandler {
	return &CollabHandler{backend: backend, hub: hub}
}

func viewerFromContext(ctx context.Context) *nervv1.Principal {
	if ac, ok := gateway.AuthFromContext(ctx); ok {
		return ac.Principal
	}
	return nil
}

func (h *CollabHandler) PostMessage(ctx context.Context, req *connect.Request[nervv1.PostMessageRequest]) (*connect.Response[nervv1.PostMessageResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	for _, refURI := range req.Msg.GetRefUris() {
		if _, err := spi.ParseRefURI(refURI); err != nil {
			return nil, gateway.ToConnectError(err)
		}
	}
	resp, err := h.backend.PostMessage(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetMessage() != nil && resp.GetMessage().GetBody() != "" {
		h.hub.PublishScopeMessage(resp.GetMessage())
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ReadMessages(ctx context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	// G-22：seqs / after_ref / before_ref / latest 四者至多填一项，否则 INVALID_ARGUMENT。
	modes := 0
	if len(req.Msg.GetSeqs()) > 0 {
		modes++
	}
	if req.Msg.GetAfterRef() != nil {
		modes++
	}
	if req.Msg.GetBeforeRef() != nil {
		modes++
	}
	if req.Msg.GetLatest() {
		modes++
	}
	if modes > 1 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadMessages 中 seqs / after_ref / before_ref / latest 至多填写一项"))
	}
	resp, err := h.backend.ReadMessages(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) SendDirectMessage(ctx context.Context, req *connect.Request[nervv1.SendDirectMessageRequest]) (*connect.Response[nervv1.SendDirectMessageResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetSwarmId() == "" || req.Msg.GetTo() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_id 与 to 不能为空"))
	}
	// R5-P0-01：私信为严格单收件人，硬拒含逗号/分号/空白/通配符等歧义分隔符的 to 字段。
	if strings.ContainsAny(req.Msg.GetTo(), ",; \t\r\n/*>\x00") {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "私信目标 to %q 必须为单一合法主体标识，严禁含分隔符", req.Msg.GetTo()))
	}
	resp, err := h.backend.SendDirectMessage(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ManageChannel(ctx context.Context, req *connect.Request[nervv1.ManageChannelRequest]) (*connect.Response[nervv1.ManageChannelResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetSwarmId() == "" || req.Msg.GetChannel() == "" || req.Msg.GetAction() == nervv1.ChannelAction_CHANNEL_ACTION_UNSPECIFIED {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_id、channel 与 action 不能为空"))
	}
	resp, err := h.backend.ManageChannel(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) CreateRoom(ctx context.Context, req *connect.Request[nervv1.CreateRoomRequest]) (*connect.Response[nervv1.CreateRoomResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if err := spi.ValidateScopeConfig(req.Msg.GetConfig()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.CreateRoom(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ControlRoom(ctx context.Context, req *connect.Request[nervv1.ControlRoomRequest]) (*connect.Response[nervv1.ControlRoomResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetRoomScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_UNSPECIFIED {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ControlRoom action 不能为空"))
	}
	resp, err := h.backend.ControlRoom(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetRoomState() != nil {
		h.hub.PublishRoomState(req.Msg.GetRoomScopeRef(), resp.GetRoomState())
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) BrowseForum(ctx context.Context, req *connect.Request[nervv1.BrowseForumRequest]) (*connect.Response[nervv1.BrowseForumResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.BrowseForum(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) SearchForum(ctx context.Context, req *connect.Request[nervv1.SearchForumRequest]) (*connect.Response[nervv1.SearchForumResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.SearchForum(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ResolveRef(ctx context.Context, req *connect.Request[nervv1.ResolveRefRequest]) (*connect.Response[nervv1.ResolveRefResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseRefGetURI(req.Msg.GetUri()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.ResolveRef(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) PutArtifact(ctx context.Context, req *connect.Request[nervv1.PutArtifactRequest]) (*connect.Response[nervv1.PutArtifactResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.PutArtifact(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) GetArtifact(ctx context.Context, req *connect.Request[nervv1.GetArtifactRequest]) (*connect.Response[nervv1.GetArtifactResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseArtifactURI(req.Msg.GetUri()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.GetArtifact(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) OperateLease(ctx context.Context, req *connect.Request[nervv1.OperateLeaseRequest]) (*connect.Response[nervv1.OperateLeaseResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetRepoId() == "" || req.Msg.GetTargetRef() == "" || req.Msg.GetAction() == nervv1.LeaseAction_LEASE_ACTION_UNSPECIFIED {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "OperateLease 缺少 repo_id / target_ref / action"))
	}
	resp, err := h.backend.OperateLease(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) PublishRef(ctx context.Context, req *connect.Request[nervv1.PublishRefRequest]) (*connect.Response[nervv1.PublishRefResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetRepoId() == "" || req.Msg.GetTargetRef() == "" || req.Msg.GetNewCommit() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PublishRef 缺少 repo_id / target_ref / new_commit"))
	}
	resp, err := h.backend.PublishRef(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) QueryTrace(ctx context.Context, req *connect.Request[nervv1.QueryTraceRequest]) (*connect.Response[nervv1.QueryTraceResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if req.Msg.GetTraceId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "trace_id 不能为空"))
	}
	resp, err := h.backend.QueryTrace(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) UpsertTrigger(ctx context.Context, req *connect.Request[nervv1.UpsertTriggerRequest]) (*connect.Response[nervv1.UpsertTriggerResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetRule() == nil || req.Msg.GetRule().GetRuleId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpsertTrigger 必须提供 rule.rule_id"))
	}
	resp, err := h.backend.UpsertTrigger(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ListRooms(ctx context.Context, req *connect.Request[nervv1.ListRoomsRequest]) (*connect.Response[nervv1.ListRoomsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	resp, err := h.backend.ListRooms(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) GetRoom(ctx context.Context, req *connect.Request[nervv1.GetRoomRequest]) (*connect.Response[nervv1.GetRoomResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseScopeRef(req.Msg.GetRoomScopeRef()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.GetRoom(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ListChannels(ctx context.Context, req *connect.Request[nervv1.ListChannelsRequest]) (*connect.Response[nervv1.ListChannelsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if strings.TrimSpace(req.Msg.GetSwarmId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_id 不能为空"))
	}
	resp, err := h.backend.ListChannels(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) GetThread(ctx context.Context, req *connect.Request[nervv1.GetThreadRequest]) (*connect.Response[nervv1.GetThreadResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if _, err := spi.ParseEventRefURI(req.Msg.GetRootUri()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.GetThread(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *CollabHandler) ReadDirectMessages(ctx context.Context, req *connect.Request[nervv1.ReadDirectMessagesRequest]) (*connect.Response[nervv1.ReadDirectMessagesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("CollabBackend 未配置"))
	}
	if strings.TrimSpace(req.Msg.GetSwarmId()) == "" || strings.TrimSpace(req.Msg.GetPeer()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadDirectMessages 必须提供 swarm_id 与 peer"))
	}
	modes := 0
	if req.Msg.GetAfterRef() != nil {
		modes++
	}
	if req.Msg.GetBeforeRef() != nil {
		modes++
	}
	if req.Msg.GetLatest() {
		modes++
	}
	if modes > 1 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadDirectMessages 中 after_ref / before_ref / latest 至多填写一项"))
	}
	resp, err := h.backend.ReadDirectMessages(ctx, viewerFromContext(ctx), req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
