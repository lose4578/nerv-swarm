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

// FederationMtlsHandler 实现 Wave 3 nerv.v1alpha1.FederationMtlsService。
// 仅允许挂载在经真实双向 mTLS（tls.RequireAndVerifyClientCert）认证后的独立端口，
// 零重写复用 nerv.v1 的 SignedIntent 与 Receipt。
type FederationMtlsHandler struct {
	backend gateway.FederationMtlsBackend
}

var _ nervv1alpha1connect.FederationMtlsServiceHandler = (*FederationMtlsHandler)(nil)

// NewFederationMtlsHandler 创建 FederationMtlsService 处理器。
func NewFederationMtlsHandler(backend gateway.FederationMtlsBackend) *FederationMtlsHandler {
	return &FederationMtlsHandler{backend: backend}
}

func requireVerifiedMTLSPeer(ctx context.Context) (*nervv1.Principal, error) {
	peer := viewerFromContext(ctx)
	if peer == nil || strings.TrimSpace(peer.GetOwnerId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨 Operator mTLS 网关要求已校验客户端证书身份")
	}
	return peer, nil
}

func (h *FederationMtlsHandler) SubmitSignedIntent(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.SubmitSignedIntentRequest],
) (*connect.Response[nervv1alpha1.SubmitSignedIntentResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("FederationMtlsBackend 未配置"))
	}
	peer, err := requireVerifiedMTLSPeer(ctx)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	intent := req.Msg.GetIntent()
	if intent == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SignedIntent 不能为空"))
	}
	if err := spi.ValidateOpKey(intent.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	resp, err := h.backend.SubmitSignedIntent(ctx, peer, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *FederationMtlsHandler) SyncAuthorizedStream(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.SyncAuthorizedStreamRequest],
	stream *connect.ServerStream[nervv1alpha1.SyncAuthorizedStreamResponse],
) error {
	if h.backend == nil {
		return connect.NewError(connect.CodeUnimplemented, errors.New("FederationMtlsBackend 未配置"))
	}
	peer, err := requireVerifiedMTLSPeer(ctx)
	if err != nil {
		return gateway.ToConnectError(err)
	}
	if err := spi.ValidateStreamKey(req.Msg.GetStreamKey()); err != nil {
		return gateway.ToConnectError(err)
	}
	if ctx.Err() != nil {
		return nil
	}
	ch, err := h.backend.SyncAuthorizedStream(ctx, peer, req.Msg)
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
