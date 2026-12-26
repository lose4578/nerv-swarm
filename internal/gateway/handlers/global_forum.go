package handlers

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// GlobalForumHandler 实现 Wave 2 nerv.v1alpha1.GlobalForumService。
// 公共广场论坛永久禁止 blind_commit，盲评结论统一经 blind_round Room promote_to_forum 毕业沉淀。
type GlobalForumHandler struct {
	backend gateway.GlobalForumBackend
	hub     *streaming.Hub
}

var _ nervv1alpha1connect.GlobalForumServiceHandler = (*GlobalForumHandler)(nil)

// NewGlobalForumHandler 创建 GlobalForumService 处理器。
func NewGlobalForumHandler(backend gateway.GlobalForumBackend, hub *streaming.Hub) *GlobalForumHandler {
	return &GlobalForumHandler{backend: backend, hub: hub}
}

func (h *GlobalForumHandler) BrowseGlobalForum(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.BrowseGlobalForumRequest],
) (*connect.Response[nervv1alpha1.BrowseGlobalForumResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GlobalForumBackend 未配置"))
	}
	resp, err := h.backend.BrowseGlobalForum(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *GlobalForumHandler) SearchGlobalForum(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.SearchGlobalForumRequest],
) (*connect.Response[nervv1alpha1.SearchGlobalForumResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GlobalForumBackend 未配置"))
	}
	if strings.TrimSpace(req.Msg.GetQuery()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "检索关键词 query 不能为空"))
	}
	resp, err := h.backend.SearchGlobalForum(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *GlobalForumHandler) PostGlobalForum(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.PostGlobalForumRequest],
) (*connect.Response[nervv1alpha1.PostGlobalForumResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GlobalForumBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetBody()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "论坛发帖正文 body 不能为空"))
	}
	for _, refURI := range req.Msg.GetRefUris() {
		if _, err := spi.ParseRefURI(refURI); err != nil {
			return nil, gateway.ToConnectError(err)
		}
	}
	resp, err := h.backend.PostGlobalForum(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetPost() != nil && resp.GetPost().GetBody() != "" {
		h.hub.PublishScopeMessage(resp.GetPost())
	}
	return connect.NewResponse(resp), nil
}
