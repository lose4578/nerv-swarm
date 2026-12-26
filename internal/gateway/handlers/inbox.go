package handlers

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/prefs"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// InboxHandler 实现 nerv.v1.InboxService（无状态投递门面，seen 全部经 spi.KVStore）。
type InboxHandler struct {
	backend             gateway.InboxBackend
	seen                *prefs.SeenStore
	hub                 *streaming.Hub
	allowUDSNativeReply bool
	localTrustOnly      bool
}

var _ nervv1connect.InboxServiceHandler = (*InboxHandler)(nil)

// NewInboxHandler 创建 InboxService 处理器。
func NewInboxHandler(backend gateway.InboxBackend, seen *prefs.SeenStore, hub *streaming.Hub, allowUDSNativeReply, localTrustOnly bool) *InboxHandler {
	return &InboxHandler{
		backend:             backend,
		seen:                seen,
		hub:                 hub,
		allowUDSNativeReply: allowUDSNativeReply,
		localTrustOnly:      localTrustOnly,
	}
}

func (h *InboxHandler) ListInbox(ctx context.Context, req *connect.Request[nervv1.ListInboxRequest]) (*connect.Response[nervv1.ListInboxResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	resp, err := h.backend.ListInbox(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	clientID := req.Msg.GetClientId()
	if h.seen != nil && clientID != "" {
		for _, item := range resp.GetItems() {
			if seenVal, err := h.seen.IsSeen(ctx, clientID, item.GetItemId()); err == nil {
				item.Seen = seenVal
			}
		}
	}
	if h.localTrustOnly {
		for _, item := range resp.GetItems() {
			if item.GetCard() != nil {
				item.GetCard().LocalTrustOnly = true
			}
		}
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) GetCard(ctx context.Context, req *connect.Request[nervv1.GetCardRequest]) (*connect.Response[nervv1.GetCardResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	if req.Msg.GetCardId() == "" && req.Msg.GetShortCode() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "必须提供 card_id 或 short_code 之一"))
	}
	resp, err := h.backend.GetCard(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if resp.GetCard() != nil {
		if h.localTrustOnly {
			resp.GetCard().LocalTrustOnly = true
		} else if ac, ok := gateway.AuthFromContext(ctx); ok && ac.LocalTrustOnly {
			resp.GetCard().LocalTrustOnly = true
		}
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) PrepareSignRequest(ctx context.Context, req *connect.Request[nervv1.PrepareSignRequestRequest]) (*connect.Response[nervv1.PrepareSignRequestResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetActionType() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "action_type 不能为空"))
	}
	resp, err := h.backend.PrepareSignRequest(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) DecideCard(ctx context.Context, req *connect.Request[nervv1.DecideCardRequest]) (*connect.Response[nervv1.DecideCardResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetCardId() == "" || req.Msg.GetDecisionOptionId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "card_id 与 decision_option_id 不能为空"))
	}

	// S-05：主监听器严禁浏览器来源（携带 Origin 或 Sec-Fetch-Site 头）调用签字类 RPC，须跳转独立 TCB origin 完成签字。
	if ac, ok := gateway.AuthFromContext(ctx); ok && !ac.ViaTCBListener && (ac.BrowserOrigin != "" || ac.SecFetchSite != "") {
		return nil, gateway.ToConnectError(spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"S-05 安全阻断：主监听器拒绝浏览器来源调用 DecideCard，请通过独立 TCB origin 完成签字",
		))
	}

	// FA-6 安全底线：本机 UDS 默认禁止应答原生权限弹窗，防止同 UID 满权限 Shell Agent 自行批准弹窗。
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.ViaUDS && !h.allowUDSNativeReply {
		cardResp, err := h.backend.GetCard(ctx, &nervv1.GetCardRequest{CardId: req.Msg.GetCardId()})
		if err == nil && cardResp.GetCard() != nil && cardResp.GetCard().GetKind() == nervv1.BlockedKind_BLOCKED_KIND_PERMISSION {
			return nil, gateway.ToConnectError(spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"FA-6 安全底线：本机 UDS 原生权限应答默认关闭，须通过独立可信端签字或显式配置 SESSION_ONLY",
			))
		}
	}

	resp, err := h.backend.DecideCard(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetNewCardRev() > 0 {
		h.hub.SetControlRev("card_rev", resp.GetNewCardRev())
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) AnswerQuestion(ctx context.Context, req *connect.Request[nervv1.AnswerQuestionRequest]) (*connect.Response[nervv1.AnswerQuestionResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetCardId() == "" || req.Msg.GetAnswerText() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "AnswerQuestion 必须提供 card_id 与 answer_text"))
	}
	resp, err := h.backend.AnswerQuestion(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if h.hub != nil && resp.GetNewCardRev() > 0 {
		h.hub.SetControlRev("card_rev", resp.GetNewCardRev())
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) GetNativePayload(ctx context.Context, req *connect.Request[nervv1.GetNativePayloadRequest]) (*connect.Response[nervv1.GetNativePayloadResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("InboxBackend 未配置"))
	}
	if ac, ok := gateway.AuthFromContext(ctx); ok && !ac.ViaTCBListener && (ac.BrowserOrigin != "" || ac.SecFetchSite != "") {
		return nil, gateway.ToConnectError(spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"S-05 安全阻断：主监听器拒绝浏览器来源调用 GetNativePayload，请通过独立 TCB origin 读取原生审批载荷",
		))
	}
	if req.Msg.GetCardId() == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "card_id 不能为空"))
	}
	resp, err := h.backend.GetNativePayload(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *InboxHandler) MarkSeen(ctx context.Context, req *connect.Request[nervv1.MarkSeenRequest]) (*connect.Response[nervv1.MarkSeenResponse], error) {
	if h.seen == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未配置，无法更新已读状态"))
	}
	if req.Msg.GetOpKey() == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "MarkSeen 必须携带完整 4 元组 op_key"))
	}
	rev, err := h.seen.MarkSeenIdempotent(ctx, req.Msg.GetOpKey(), req.Msg.GetClientId(), req.Msg.GetItemId(), req.Msg.GetSeen())
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	opResult := &nervv1.OpResult{
		Key:    req.Msg.GetOpKey(),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         req.Msg.GetOpKey(),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			IssuedAt:      timestamppb.Now(),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				EffectRef:     "seen:" + req.Msg.GetClientId() + "/" + req.Msg.GetItemId(),
				EffectRev:     rev,
			},
		},
	}
	return connect.NewResponse(&nervv1.MarkSeenResponse{
		Seen:       req.Msg.GetSeen(),
		KvRevision: rev,
		Result:     opResult,
	}), nil
}

func (h *InboxHandler) MarkSeenBatch(ctx context.Context, req *connect.Request[nervv1.MarkSeenBatchRequest]) (*connect.Response[nervv1.MarkSeenBatchResponse], error) {
	if h.seen == nil {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未配置，无法批量更新已读状态"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if req.Msg.GetClientId() == "" || len(req.Msg.GetItemIds()) == 0 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "client_id 与 item_ids 不能为空"))
	}
	var updated uint32
	for _, itemID := range req.Msg.GetItemIds() {
		if itemID == "" {
			continue
		}
		itemOpKey := &nervv1.OpKey{
			Issuer:      req.Msg.GetOpKey().GetIssuer(),
			SubjectId:   req.Msg.GetOpKey().GetSubjectId(),
			TargetScope: req.Msg.GetOpKey().GetTargetScope(),
			OpId:        req.Msg.GetOpKey().GetOpId() + ":" + itemID,
		}
		if _, err := h.seen.MarkSeenIdempotent(ctx, itemOpKey, req.Msg.GetClientId(), itemID, req.Msg.GetSeen()); err != nil {
			return nil, gateway.ToConnectError(err)
		}
		updated++
	}
	opResult := &nervv1.OpResult{
		Key:    req.Msg.GetOpKey(),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         req.Msg.GetOpKey(),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			IssuedAt:      timestamppb.Now(),
		},
	}
	return connect.NewResponse(&nervv1.MarkSeenBatchResponse{
		UpdatedCount: updated,
		Result:       opResult,
	}), nil
}
