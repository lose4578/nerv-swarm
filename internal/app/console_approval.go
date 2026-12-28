package app

import (
	"context"
	"strings"

	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/policy/inbox"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// SubmitCardDecision 实现主控台已登录人类会话直批通道（仅当 require_tcb_approval=false 时放行）。
// 严格复核认证人类主体、同 Owner 隔离、LOCAL_ONLY 与 ACCEPT_FEDERATION 防护，通过后复用 decideCardInternal 全链路。
func (b *appBackend) SubmitCardDecision(
	ctx context.Context,
	req *nervv1alpha1.SubmitCardDecisionRequest,
) (*nervv1alpha1.SubmitCardDecisionResponse, error) {
	if b.cfg.RequireTCBApproval {
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"当前服务端已开启严格 TCB 二次认证（require_tcb_approval=true），请前往独立 /tcb/confirm 完成签字",
		)
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.GetCardId()) == "" || strings.TrimSpace(req.GetDecisionOptionId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "card_id 与 decision_option_id 不能为空")
	}

	ac, hasAuth := gateway.AuthFromContext(ctx)
	if !hasAuth {
		if !b.cfg.LocalTrustOnly {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少调用方认证上下文，禁止主控台直批")
		}
	} else if ac.Principal == nil ||
		ac.Principal.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN ||
		strings.TrimSpace(ac.Principal.GetOwnerId()) == "" ||
		strings.TrimSpace(ac.Principal.GetSubjectId()) == "" ||
		strings.EqualFold(strings.TrimSpace(ac.Principal.GetSubjectId()), "unauthenticated") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "主控台直批仅允许已认证人类主体调用")
	}
	caller := b.principalFor(ctx, req.GetOpKey())

	rec, _, err := b.loadCardRecord(ctx, req.GetCardId())
	if err != nil || rec == nil || rec.Card == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	card := rec.Card

	if card.GetOwnerId() != "" && caller.GetOwnerId() != card.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "主控台会话直批严禁跨 Owner 越权审批卡片")
	}

	var chosenOpt *nervv1.PermissionOption
	for _, opt := range card.GetOptions() {
		if opt.GetOptionId() == req.GetDecisionOptionId() {
			chosenOpt = opt
			break
		}
	}
	isDeny := inbox.OptionIsDeny(chosenOpt, req.GetDecisionOptionId())

	if card.GetPayloadDeliveryMode() == nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY && !isDeny {
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"LOCAL_ONLY 卡片禁止远程批准，仅允许拒绝或在本机 CLI 核验后批复",
		)
	}
	if card.GetSovereignClass() == nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION && !isDeny {
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"跨组织联邦配对卡片仍须经独立 /tcb/confirm 强在场签字，主控台仅允许直接拒绝",
		)
	}

	resp, err := b.decideCardInternal(ctx, &nervv1.DecideCardRequest{
		OpKey:            req.GetOpKey(),
		CardId:           req.GetCardId(),
		ExpectedCardRev:  req.GetExpectedCardRev(),
		ActionDigest:     req.GetActionDigest(),
		DecisionOptionId: req.GetDecisionOptionId(),
		RequiredFeatures: req.GetRequiredFeatures(),
	}, true)
	if err != nil {
		return nil, err
	}
	return &nervv1alpha1.SubmitCardDecisionResponse{
		Result:     resp.GetResult(),
		CardState:  resp.GetCardState(),
		NewCardRev: resp.GetNewCardRev(),
	}, nil
}
