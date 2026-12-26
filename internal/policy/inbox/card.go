package inbox

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy/presence"
)

const (
	// PayloadTypeCardOpenedEvent M2 审批开卡领域事件类型名。
	PayloadTypeCardOpenedEvent = "nerv.v1.CardOpenedEvent"
	// PayloadTypeCardDecidedEvent M2 审批决定领域事件类型名（Hub->Node 跨进程审批主事件）。
	PayloadTypeCardDecidedEvent = "nerv.v1.CardDecidedEvent"
	// PayloadTypeCardResultReportedEvent M2 节点回送终态上报事件类型名。
	PayloadTypeCardResultReportedEvent = "nerv.v1.CardResultReportedEvent"
	// PayloadTypeCardClosedEvent M2 卡片非决策关闭事件类型名。
	PayloadTypeCardClosedEvent = "nerv.v1.CardClosedEvent"

	// PayloadTypePrepareSignRequest SSH Device-Code 开卡意图。
	PayloadTypePrepareSignRequest = "nerv.v1.PrepareSignRequestRequest"
	// PayloadTypeDecideCardRequest 人类提交卡片决定意图。
	PayloadTypeDecideCardRequest = "nerv.v1.DecideCardRequest"
	// PayloadTypeAnswerQuestionRequest G-26 人类自由文本回答原生提问卡意图（与签字类 DecideCard 物理隔离）。
	PayloadTypeAnswerQuestionRequest = "nerv.v1.AnswerQuestionRequest"
)

// DeriveCardMaterial 基于确定性上下文派生唯一的 card_id、32 字节 nonce 与短码，保持 M2 纯函数 100% 可重放。
func DeriveCardMaterial(authorityID, opID string, seed []byte, policyRev uint64) (cardID string, nonce []byte, shortCode string) {
	h := sha256.New()
	h.Write([]byte("nerv.card_derive.v1\x00"))
	h.Write([]byte(authorityID))
	h.Write([]byte{0})
	h.Write([]byte(opID))
	h.Write([]byte{0})
	h.Write(seed)
	h.Write([]byte(fmt.Sprintf("|%d", policyRev)))
	sum := h.Sum(nil)

	cardID = "card-" + hex.EncodeToString(sum[:8])
	nonce = make([]byte, sha256.Size)
	nHash := sha256.Sum256(append([]byte("nonce:"), sum...))
	copy(nonce, nHash[:])
	shortCode = presence.DeriveShortCode(append([]byte("short:"), sum...))
	return cardID, nonce, shortCode
}

// WrapPolicyEvent 将序列化后的 M2 领域事件封装为待定序追加的 CanonicalEnvelope。
func WrapPolicyEvent(base *nervv1.CanonicalEnvelope, subjectSubpath, payloadType string, msg proto.Message) (*nervv1.CanonicalEnvelope, error) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	out := proto.Clone(base).(*nervv1.CanonicalEnvelope)
	out.Ref = nil
	out.SubjectSubpath = subjectSubpath
	out.PayloadType = payloadType
	out.Payload = raw
	return out, nil
}

// BuildOpenCardEvent 确定性构造一张待确认卡片的 CardOpenedEvent 领域事件。
func BuildOpenCardEvent(
	cfg Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	baseIntent *nervv1.CanonicalEnvelope,
	ownerID string,
	kind nervv1.BlockedKind,
	sovereignClass nervv1.SovereignActionClass,
	actionType string,
	canonicalTypedParams []byte,
	resourceRev uint64,
	pairingEpoch uint64,
	reqKey *nervv1.RequestKey,
	requiredSigners []string,
	targetNodeID string,
	now time.Time,
) (*nervv1.CanonicalEnvelope, *nervv1.CardOpenedEvent, error) {
	crossOwner := presence.IsCrossOwnerAction(sovereignClass, actionType, requiredSigners, ownerID)
	reqPresence, err := verifier.RequiredTierForAction(ownerID, sovereignClass, crossOwner)
	if err != nil {
		return nil, nil, err
	}

	ttl := cfg.DefaultCardTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	expiresAt := now.Add(ttl)

	cardID, nonce, shortCode := DeriveCardMaterial(snapshot.AuthorityID, baseIntent.GetOpId(), canonicalTypedParams, snapshot.PolicyRev)
	actionDigest, err := spi.ComputeActionDigest(actionType, canonicalTypedParams, resourceRev, snapshot.PolicyRev, nonce, expiresAt.UnixNano())
	if err != nil {
		return nil, nil, err
	}

	ev := &nervv1.CardOpenedEvent{
		CardId:           cardID,
		CardRev:          1,
		Kind:             kind,
		OwnerId:          ownerID,
		AuthorityId:      snapshot.AuthorityID,
		ShortCode:        shortCode,
		RequestKey:       reqKey,
		ActionType:       actionType,
		ActionDigest:     actionDigest,
		ResourceRev:      resourceRev,
		PolicyRev:        snapshot.PolicyRev,
		PairingEpoch:     pairingEpoch,
		Nonce:            nonce,
		RequiredPresence: reqPresence,
		RequiredSigners:  requiredSigners,
		ExpiresAt:        timestamppb.New(expiresAt),
		TargetNodeId:     targetNodeID,
	}
	if reqKey != nil {
		ev.RequestDigest = reqKey.GetRequestDigest()
		ev.OptionsDigest = reqKey.GetOptionsDigest()
	}

	env, err := WrapPolicyEvent(baseIntent, "ctl.card.opened", PayloadTypeCardOpenedEvent, ev)
	if err != nil {
		return nil, nil, err
	}
	return env, ev, nil
}

// DecidePrepareSignRequest 裁决 SSH Device-Code 开卡意图（仅用 typed_params 计算 action_digest，严格排除未签名 Operator 附注）。
func DecidePrepareSignRequest(cfg Config, verifier *presence.Verifier, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var req nervv1.PrepareSignRequestRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 PrepareSignRequestRequest 失败: "+err.Error())
	}
	if req.GetActionType() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PrepareSignRequest 缺少 action_type")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	ownerID := env.GetPrincipal().GetOwnerId()
	sovereignClass := classifySovereignAction(req.GetActionType())
	// 严格只用 typed_params_bytes 计算 action_digest，绝不将 operator_summary_unsigned 纳入签名
	outEnv, _, err := BuildOpenCardEvent(
		cfg, verifier, snapshot, env,
		ownerID,
		nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		sovereignClass,
		req.GetActionType(),
		req.GetTypedParamsBytes(),
		req.GetExpectedResourceRev(),
		0,
		nil,
		[]string{ownerID},
		env.GetPrincipal().GetNodeId(),
		now,
	)
	if err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideOpenCard 裁决节点或系统直接上报的 CardOpenedEvent（含原生权限卡 10 元组 RequestKey 强校验）。
func DecideOpenCard(cfg Config, verifier *presence.Verifier, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var ev nervv1.CardOpenedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CardOpenedEvent 失败: "+err.Error())
	}
	if ev.GetCardId() == "" || ev.GetOwnerId() == "" || len(ev.GetActionDigest()) != sha256.Size || len(ev.GetNonce()) == 0 {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CardOpenedEvent 缺少 card_id/owner_id/action_digest/nonce")
	}
	if ev.GetExpiresAt() == nil || !ev.GetExpiresAt().AsTime().After(now) {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CardOpenedEvent 必须携带未过期的 expires_at")
	}
	if snapshot.Cards != nil {
		if _, exists := snapshot.Cards[ev.GetCardId()]; exists {
			return reject(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "卡片 ID 已存在: "+ev.GetCardId())
		}
	}

	// 原生权限卡强制校验 10 元组 RequestKey
	if ev.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_PERMISSION {
		if err := spi.ValidateRequestKey(ev.GetRequestKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
		if ev.GetRequestKey().GetOwnerId() != ev.GetOwnerId() {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "原生权限卡 RequestKey.owner_id 与卡片 owner_id 不一致")
		}
		if len(ev.GetRequestDigest()) == 0 {
			ev.RequestDigest = ev.GetRequestKey().GetRequestDigest()
		}
		if len(ev.GetOptionsDigest()) == 0 {
			ev.OptionsDigest = ev.GetRequestKey().GetOptionsDigest()
		}
	}

	// 核验高保证在场下限与载体可用性（fail-closed：跨 Owner 永久禁止 SESSION_ONLY）
	sovereignClass := classifySovereignAction(ev.GetActionType())
	crossOwner := presence.IsCrossOwnerAction(sovereignClass, ev.GetActionType(), ev.GetRequiredSigners(), ev.GetOwnerId())
	if crossOwner && ev.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨 Owner 卡片严禁将 required_presence 设为 SESSION_ONLY")
	}
	if ev.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED {
		tier, err := verifier.RequiredTierForAction(ev.GetOwnerId(), sovereignClass, crossOwner)
		if err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
		ev.RequiredPresence = tier
	}
	if ev.GetCardRev() == 0 {
		ev.CardRev = 1
	}
	if ev.GetAuthorityId() == "" {
		ev.AuthorityId = snapshot.AuthorityID
	}
	if ev.GetShortCode() == "" {
		ev.ShortCode = presence.DeriveShortCode(append(ev.GetActionDigest(), ev.GetNonce()...))
	}

	outEnv, err := WrapPolicyEvent(env, "ctl.card.opened", PayloadTypeCardOpenedEvent, &ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideCard 裁决人类提交的 DecideCardRequest：执行 Single-Winner CAS、Owner 路由、FA-6 防自批、选项作用期升格与物理在场验签。
func DecideCard(cfg Config, verifier *presence.Verifier, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var req nervv1.DecideCardRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 DecideCardRequest 失败: "+err.Error())
	}
	if req.GetCardId() == "" || req.GetDecisionOptionId() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DecideCardRequest 缺少 card_id 或 decision_option_id")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	// 严禁 Agent / Operator 代人类决定审批卡
	if env.GetPrincipal().GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅物理人类主体（PRINCIPAL_KIND_HUMAN）可裁决确认卡，禁止 Agent 自批或代答")
	}

	if snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+req.GetCardId())
	}
	card, ok := snapshot.Cards[req.GetCardId()]
	if !ok || card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+req.GetCardId())
	}

	// Owner 路由铁律：仅卡片归属主权者可批准/裁决（跨 Owner 严禁越权代控）
	if env.GetPrincipal().GetOwnerId() != card.GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 裁决他人确认卡")
	}

	// Single-Winner CAS：至多一个决定胜出进入 DECIDED
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡已非 OPEN 状态（当前 "+card.GetState().String()+"），拒绝重复或并发抢答")
	}
	if req.GetExpectedCardRev() != card.GetCardRev() {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf("卡片版本冲突：期望 rev=%d，当前 rev=%d", req.GetExpectedCardRev(), card.GetCardRev()))
	}

	// 校验未过期（绝不批准过期卡，明确拒绝且不混返半状态事件）
	if card.GetExpiresAt() == nil || now.After(card.GetExpiresAt().AsTime()) {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡已过期，无法批准")
	}

	// 核验 action_digest 逐字节一致
	if len(req.GetActionDigest()) != sha256.Size || subtle.ConstantTimeCompare(req.GetActionDigest(), card.GetActionDigest()) != 1 {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "提交的 action_digest 与卡片规范摘要不匹配")
	}

	// 核验 policy_rev 未漂移（主权卡片在签前若策略基线已变更，必须拒收防签后漂移）
	if card.GetPolicyRev() != 0 && snapshot.PolicyRev != 0 && card.GetPolicyRev() != snapshot.PolicyRev &&
		card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "卡片 policy_rev 已落后当前策略基线（STALE），请重新发起确认")
	}

	// 核验撤权配对代次未漂移（防止对端撤权后旧配对代卡片继续生效）
	if card.GetPairingEpoch() > 0 && snapshot.PeerAuthEpochs != nil {
		if cur, ok := snapshot.PeerAuthEpochs[card.GetOwnerId()]; ok && cur > card.GetPairingEpoch() {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "卡片 pairing_epoch 已落后于当前撤权代次")
		}
		for _, s := range card.GetRequiredSigners() {
			if cur, ok := snapshot.PeerAuthEpochs[s]; ok && cur > card.GetPairingEpoch() {
				return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "签字方 "+s+" 已撤权，卡片 pairing_epoch 失效")
			}
		}
	}

	// 核验原生权限卡 10 元组 RequestKey、FA-6 本机 UDS 底线、LOCAL_ONLY 与选项作用期升格
	effectiveCard := proto.Clone(card).(*nervv1.PendingConfirmationCard)
	var chosenOpt *nervv1.PermissionOption
	for _, opt := range card.GetOptions() {
		if opt.GetOptionId() == req.GetDecisionOptionId() {
			chosenOpt = opt
			break
		}
	}
	isDeny := OptionIsDeny(chosenOpt, req.GetDecisionOptionId())
	// 若卡片声明了强类型选项白名单，严禁提交未登记的伪造 option_id（显式拒绝除外）
	if len(card.GetOptions()) > 0 && chosenOpt == nil && !isDeny {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "所选 decision_option_id 不在卡片允许的选项列表内: "+req.GetDecisionOptionId())
	}

	if card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_PERMISSION {
		if err := spi.ValidateRequestKey(card.GetRequestKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
		if card.GetRequestKey().GetCardRev() != card.GetCardRev() {
			return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "RequestKey.card_rev 与卡片当前版本不一致")
		}
		// 检查目标 Agent 是否已触发 Emergency STOP 停止锁或 run_epoch 漂移（STALE）
		if snapshot.Agents != nil {
			for _, ag := range snapshot.Agents {
				if ag == nil || ag.GetInstanceId() != card.GetRequestKey().GetInstanceId() {
					continue
				}
				if ag.GetStopEpoch() > 0 && ag.GetBlockedReason() == "stop_locked" {
					return reject(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "目标实例已触发 Emergency STOP 停止锁，拒绝放行权限卡")
				}
				if ag.GetRunEpoch() != 0 && ag.GetRunEpoch() != card.GetRequestKey().GetRunEpoch() {
					return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标实例 run_epoch 已漂移（STALE），拒绝过期权限卡")
				}
			}
		}

		// 若选项作用期未知，禁止远程批准（仅允许明确 Deny）
		if chosenOpt != nil && (chosenOpt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNKNOWN ||
			chosenOpt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNSPECIFIED) && !isDeny {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "选项作用期无法辨认，后端强制 LOCAL_ONLY 禁止远程批准")
		}
		// 若卡片已降级 LOCAL_ONLY，严禁远程批准（仅允许本机通道或显式 Deny）
		if card.GetPayloadDeliveryMode() == nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY && !isDeny && !IsLocalUDSChannel(env) {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "卡片处于 LOCAL_ONLY 模式，禁止远程批准，请在本机经 nervctl inbox show/answer 处理或执行 Deny")
		}

		// FA-6：本机 UDS 原生权限应答默认关闭，防同 UID Agent 自批弹窗
		if IsLocalUDSChannel(env) && !isDeny {
			if !cfg.AllowLocalUDSPermissionAnswer || !verifier.Config().AllowSessionOnly {
				return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "FA-6：本机 UDS 原生权限应答默认关闭，仅在同主权显式启用 SESSION_ONLY 时可用")
			}
		}

		// 第 4 类主权动作升格：超出单次请求作用期（如 AllowAlways）强制走物理在场签字
		if OptionRequiresSovereignSignoff(chosenOpt) || (chosenOpt == nil && isPersistentOptionID(req.GetDecisionOptionId())) {
			effectiveCard.SovereignClass = nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_PERSISTENT_NATIVE_PERMISSION
			effectiveCard.Kind = nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF
			if effectiveCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED ||
				effectiveCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
				tier, err := verifier.RequiredTierForAction(card.GetOwnerId(), effectiveCard.SovereignClass, false)
				if err != nil {
					return reject(spi.ErrorCodeOf(err), err.Error())
				}
				effectiveCard.RequiredPresence = tier
			}
		}
	}

	// 除显式 Deny 外，所有批准/签字必须严格通过物理在场密码学验签；
	// VerifiedPresence 仅在真实通过 VerifyPresence 后记录实测等级，绝不抄写卡片要求或未验声明（NEW-P0-02）。
	verifiedTier := nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED
	if !isDeny {
		if err := verifier.VerifyPresence(effectiveCard, req.GetPresenceProof(), now); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
		verifiedTier = req.GetPresenceProof().GetTier()
	} else if req.GetPresenceProof() != nil {
		if err := verifier.VerifyPresence(effectiveCard, req.GetPresenceProof(), now); err == nil {
			verifiedTier = req.GetPresenceProof().GetTier()
		}
	}

	targetNodeID := ""
	if card.GetRequestKey() != nil {
		targetNodeID = card.GetRequestKey().GetNodeId()
	}
	boundPolicyRev := card.GetPolicyRev()
	if boundPolicyRev == 0 {
		boundPolicyRev = snapshot.PolicyRev
	}
	decidedEv := &nervv1.CardDecidedEvent{
		CardId:           card.GetCardId(),
		CardRev:          card.GetCardRev() + 1,
		OwnerId:          card.GetOwnerId(),
		TargetNodeId:     targetNodeID,
		RequestKey:       cloneRequestKey(card.GetRequestKey()),
		ActionDigest:     append([]byte(nil), card.GetActionDigest()...),
		DecisionOptionId: req.GetDecisionOptionId(),
		VerifiedPresence: verifiedTier,
		SignerSubjectId:  env.GetPrincipal().GetSubjectId(),
		DecidedAt:        timestamppb.New(now),
		ExpiresAt:        card.GetExpiresAt(),
		OpenCardRev:      card.GetCardRev(),
		ResourceRev:      card.GetResourceRev(),
		PolicyRev:        boundPolicyRev,
		PairingEpoch:     card.GetPairingEpoch(),
		AuthorityRef:     cloneEventRef(env.GetRef()),
	}
	outEnv, err := WrapPolicyEvent(env, "ctl.card.decided", PayloadTypeCardDecidedEvent, decidedEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideAnswerQuestion 裁决 G-26 自由文本回答提问卡意图：
// 服务端强制校验 kind == BLOCKED_KIND_QUESTION、人类主体、同 Owner 与 Single-Winner CAS，
// 并产出携带 answer_text 的单条原子 CardDecidedEvent 透传至驱动回送链路。
func DecideAnswerQuestion(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var req nervv1.AnswerQuestionRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 AnswerQuestionRequest 失败: "+err.Error())
	}
	if req.GetCardId() == "" || strings.TrimSpace(req.GetAnswerText()) == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "AnswerQuestionRequest 缺少 card_id 或非空 answer_text")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	if env.GetPrincipal().GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅物理人类主体（PRINCIPAL_KIND_HUMAN）可回答提问卡，禁止 Agent 代答")
	}
	if snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提问卡不存在: "+req.GetCardId())
	}
	card, ok := snapshot.Cards[req.GetCardId()]
	if !ok || card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提问卡不存在: "+req.GetCardId())
	}
	if card.GetKind() != nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "AnswerQuestion 仅允许处理 BLOCKED_KIND_QUESTION 卡片，严禁用于审批/主权签字卡")
	}
	if env.GetPrincipal().GetOwnerId() != card.GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 回答他人提问卡")
	}
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提问卡已非 OPEN 状态（当前 "+card.GetState().String()+"）")
	}
	if req.GetExpectedCardRev() != card.GetCardRev() {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf("提问卡版本冲突：期望 rev=%d，当前 rev=%d", req.GetExpectedCardRev(), card.GetCardRev()))
	}
	if card.GetExpiresAt() != nil && now.After(card.GetExpiresAt().AsTime()) {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提问卡已过期，无法回答")
	}

	targetNodeID := ""
	if card.GetRequestKey() != nil {
		targetNodeID = card.GetRequestKey().GetNodeId()
	}
	boundPolicyRev := card.GetPolicyRev()
	if boundPolicyRev == 0 {
		boundPolicyRev = snapshot.PolicyRev
	}
	decidedEv := &nervv1.CardDecidedEvent{
		CardId:           card.GetCardId(),
		CardRev:          card.GetCardRev() + 1,
		OwnerId:          card.GetOwnerId(),
		TargetNodeId:     targetNodeID,
		RequestKey:       cloneRequestKey(card.GetRequestKey()),
		ActionDigest:     append([]byte(nil), card.GetActionDigest()...),
		DecisionOptionId: "answer",
		SignerSubjectId:  env.GetPrincipal().GetSubjectId(),
		DecidedAt:        timestamppb.New(now),
		ExpiresAt:        card.GetExpiresAt(),
		OpenCardRev:      card.GetCardRev(),
		ResourceRev:      card.GetResourceRev(),
		PolicyRev:        boundPolicyRev,
		PairingEpoch:     card.GetPairingEpoch(),
		AuthorityRef:     cloneEventRef(env.GetRef()),
		AnswerText:       req.GetAnswerText(),
	}
	outEnv, err := WrapPolicyEvent(env, "ctl.card.decided", PayloadTypeCardDecidedEvent, decidedEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideCardResult 裁决节点回报的 card.result 终态（DECIDED -> APPLIED | STALE | EXPIRED | UNKNOWN）。
func DecideCardResult(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var ev nervv1.CardResultReportedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CardResultReportedEvent 失败: "+err.Error())
	}
	if ev.GetDispatchOpKey() != nil {
		if err := spi.ValidateOpKey(ev.GetDispatchOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	if snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+ev.GetCardId())
	}
	card, ok := snapshot.Cards[ev.GetCardId()]
	if !ok || card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+ev.GetCardId())
	}
	// 严禁跨主体伪造他人卡片的回送终态
	if p := env.GetPrincipal(); p != nil && p.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE && p.GetOwnerId() != card.GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 伪造上报他人卡片执行终态")
	}
	if card.GetRequestKey() != nil && ev.GetNodeId() != "" && ev.GetNodeId() != card.GetRequestKey().GetNodeId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "card.result 上报节点与卡片绑定目标节点不一致")
	}
	if card.GetState() != nervv1.CardState_CARD_STATE_DECIDED {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "仅 DECIDED 状态卡片可落盘执行终态，当前为 "+card.GetState().String())
	}
	if ev.GetCardRev() != card.GetCardRev() {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card.result 的 card_rev 与已决版本不一致")
	}

	// 补齐 DECIDED -> EXPIRED 转换：超过 expires_at 的已决批准严禁被标记为 APPLIED
	if ev.GetFinalState() == nervv1.CardState_CARD_STATE_APPLIED && card.GetExpiresAt() != nil && now.After(card.GetExpiresAt().AsTime()) {
		ev.FinalState = nervv1.CardState_CARD_STATE_EXPIRED
		ev.ErrorCode = nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
		ev.Detail = "卡片在派发完成前已过 expires_at，强制转入 EXPIRED"
	}

	switch ev.GetFinalState() {
	case nervv1.CardState_CARD_STATE_APPLIED,
		nervv1.CardState_CARD_STATE_STALE,
		nervv1.CardState_CARD_STATE_EXPIRED,
		nervv1.CardState_CARD_STATE_UNKNOWN:
	default:
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法的 card.result 终态: "+ev.GetFinalState().String())
	}

	outEnv, err := WrapPolicyEvent(env, "ctl.card.result", PayloadTypeCardResultReportedEvent, &ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideCardClosed 裁决非决策关闭事件（OPEN -> EXPIRED | CANCELLED | SUPERSEDED，或 DECIDED -> EXPIRED）。
func DecideCardClosed(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	var ev nervv1.CardClosedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CardClosedEvent 失败: "+err.Error())
	}
	if snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+ev.GetCardId())
	}
	card, ok := snapshot.Cards[ev.GetCardId()]
	if !ok || card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡不存在: "+ev.GetCardId())
	}
	if p := env.GetPrincipal(); p != nil && p.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE && p.GetOwnerId() != card.GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 关闭或取消他人确认卡")
	}
	switch ev.GetFinalState() {
	case nervv1.CardState_CARD_STATE_EXPIRED:
		if card.GetState() != nervv1.CardState_CARD_STATE_OPEN && card.GetState() != nervv1.CardState_CARD_STATE_DECIDED {
			return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "仅 OPEN/DECIDED 卡片可转 EXPIRED")
		}
	case nervv1.CardState_CARD_STATE_CANCELLED, nervv1.CardState_CARD_STATE_SUPERSEDED:
		if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "仅 OPEN 卡片可转 "+ev.GetFinalState().String())
		}
	default:
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法的 CardClosedEvent 终态: "+ev.GetFinalState().String())
	}
	if ev.GetCardRev() <= card.GetCardRev() {
		ev.CardRev = card.GetCardRev() + 1
	}
	outEnv, err := WrapPolicyEvent(env, "ctl.card.closed", PayloadTypeCardClosedEvent, &ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// ApplyCardOpened 将 CardOpenedEvent 折叠至新快照。
func ApplyCardOpened(next *spi.PolicyStateSnapshot, ev *nervv1.CardOpenedEvent) error {
	if ev.GetCardId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CardOpenedEvent 缺少 card_id")
	}
	if next.Cards == nil {
		next.Cards = make(map[string]*nervv1.PendingConfirmationCard)
	}
	cardRev := ev.GetCardRev()
	if cardRev == 0 {
		cardRev = 1
	}
	next.Cards[ev.GetCardId()] = &nervv1.PendingConfirmationCard{
		CardId:           ev.GetCardId(),
		CardRev:          cardRev,
		Kind:             ev.GetKind(),
		State:            nervv1.CardState_CARD_STATE_OPEN,
		SovereignClass:   classifySovereignAction(ev.GetActionType()),
		OwnerId:          ev.GetOwnerId(),
		AuthorityId:      ev.GetAuthorityId(),
		ShortCode:        ev.GetShortCode(),
		RequestKey:       cloneRequestKey(ev.GetRequestKey()),
		ActionType:       ev.GetActionType(),
		ActionDigest:     append([]byte(nil), ev.GetActionDigest()...),
		RequestDigest:    append([]byte(nil), ev.GetRequestDigest()...),
		OptionsDigest:    append([]byte(nil), ev.GetOptionsDigest()...),
		ResourceRev:      ev.GetResourceRev(),
		PolicyRev:        ev.GetPolicyRev(),
		PairingEpoch:     ev.GetPairingEpoch(),
		Nonce:            append([]byte(nil), ev.GetNonce()...),
		RequiredPresence: ev.GetRequiredPresence(),
		LocalTrustOnly:   next.LocalTrustOnly || ev.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
		RequiredSigners:  append([]string(nil), ev.GetRequiredSigners()...),
		ExpiresAt:        ev.GetExpiresAt(),
	}
	return nil
}

// ApplyCardDecided 将 CardDecidedEvent 折叠至新快照。
func ApplyCardDecided(next *spi.PolicyStateSnapshot, ev *nervv1.CardDecidedEvent) error {
	if next.Cards == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card, ok := next.Cards[ev.GetCardId()]
	if !ok || card == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card.State = nervv1.CardState_CARD_STATE_DECIDED
	if ev.GetCardRev() > card.CardRev {
		card.CardRev = ev.GetCardRev()
	} else {
		card.CardRev++
	}
	return nil
}

// ApplyCardResultReported 将节点回报终态折叠至新快照。
func ApplyCardResultReported(next *spi.PolicyStateSnapshot, ev *nervv1.CardResultReportedEvent) error {
	if next.Cards == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card, ok := next.Cards[ev.GetCardId()]
	if !ok || card == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card.State = ev.GetFinalState()
	return nil
}

// ApplyCardClosed 将非决策关闭终态折叠至新快照。
func ApplyCardClosed(next *spi.PolicyStateSnapshot, ev *nervv1.CardClosedEvent) error {
	if next.Cards == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card, ok := next.Cards[ev.GetCardId()]
	if !ok || card == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "卡片不存在: %s", ev.GetCardId())
	}
	card.State = ev.GetFinalState()
	if ev.GetCardRev() > card.CardRev {
		card.CardRev = ev.GetCardRev()
	}
	return nil
}

func classifySovereignAction(actionType string) nervv1.SovereignActionClass {
	switch actionType {
	case "approve_node", "update_node_state":
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_APPROVE_NODE
	case "accept_federation", "federation_pairing":
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION
	case "grant_delegation", "relax_delegation", "raise_budget_cap",
		"cross_owner_room", "cross_owner_invite", "grant_direct_link_cross_owner",
		"propose_swarm_brief", "propose_governance_policy":
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER
	case "persistent_native_permission", "allow_always":
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_PERSISTENT_NATIVE_PERMISSION
	default:
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_UNSPECIFIED
	}
}

func cloneRequestKey(rk *nervv1.RequestKey) *nervv1.RequestKey {
	if rk == nil {
		return nil
	}
	return proto.Clone(rk).(*nervv1.RequestKey)
}

func cloneEventRef(ref *nervv1.EventRef) *nervv1.EventRef {
	if ref == nil {
		return nil
	}
	return proto.Clone(ref).(*nervv1.EventRef)
}

func reject(code nervv1.ErrorCode, reason string) spi.DecideOutcome {
	return spi.DecideOutcome{
		Rejected:  true,
		ErrorCode: code,
		Reason:    reason,
	}
}
