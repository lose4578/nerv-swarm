// Package proposal 实现 M2 零存储统一多签状态机（Propose / SignProposal）：
// 覆盖 4 类受治理资源（SwarmBrief / 跨 Owner 建房邀人含两人 Room 直连预设 / 联邦配对契约 / 治理规则自身），
// 严格绑定独立 signer_set_rev（不受 Worker membership_rev 变动影响），每票流经 sovereign_signoff 卡片，READY 即刻原子自动提交。
package proposal

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy/inbox"
	"github.com/nerv-project/nerv/internal/policy/presence"
)

const (
	PayloadTypeProposeRequest          = "nerv.v1.ProposeRequest"
	PayloadTypeSignProposalRequest     = "nerv.v1.SignProposalRequest"
	PayloadTypeWithdrawProposalRequest = "nerv.v1.WithdrawProposalRequest"
	PayloadTypeProposalCreatedEvent    = "nerv.v1.ProposalCreatedEvent"
	PayloadTypeProposalSignedEvent     = "nerv.v1.ProposalSignedEvent"
	PayloadTypeProposalCommittedEvent  = "nerv.v1.ProposalCommittedEvent"
	PayloadTypeProposalClosedEvent     = "nerv.v1.ProposalClosedEvent"
)

// GovernanceRule 定义某受治理资源的法定签字人集合与 K-of-N 阈值。
type GovernanceRule struct {
	RequiredSigners []string
	// Threshold <= 0 表示需要全体 RequiredSigners 共同签字。
	Threshold int
}

// EffectiveThreshold 返回规范化的 K 值。
func (r GovernanceRule) EffectiveThreshold() int {
	if r.Threshold <= 0 || r.Threshold > len(r.RequiredSigners) {
		return len(r.RequiredSigners)
	}
	return r.Threshold
}

// SwarmBriefDelta 是 SwarmBrief 提案的可选结构化 typed_delta。
type SwarmBriefDelta struct {
	SwarmID     string   `json:"swarm_id"`
	Title       string   `json:"title"`
	Body        string   `json:"body"`
	Constraints []string `json:"constraints,omitempty"`
}

// CrossOwnerRoomDelta 是跨 Owner 建房/邀人（含两人 free_floor Room 直连预设）的 typed_delta。
type CrossOwnerRoomDelta struct {
	RoomID       string   `json:"room_id"`
	Preset       string   `json:"preset"`
	Owners       []string `json:"owners"`
	TTLSeconds   uint64   `json:"ttl_seconds"`
	MaxMsgs      uint32   `json:"max_msgs"`
	PairingEpoch uint64   `json:"pairing_epoch"`
}

// FederationPairingDelta 是双边联邦配对契约的 typed_delta。
type FederationPairingDelta struct {
	Owners           []string `json:"owners"`
	CertFingerprints []string `json:"cert_fingerprints"`
	PairingEpoch     uint64   `json:"pairing_epoch"`
	HistoryHost      string   `json:"history_host"`
}

// GovernancePolicyDelta 是第 4 类受治理资源（治理规则自身变更）的强类型 typed_delta。
// 必须同时满足旧规则（governance_rev）与新规则（governance_rev+1）中更严格的一方。
type GovernancePolicyDelta struct {
	NewRequiredSigners []string `json:"new_required_signers"`
	NewThreshold       int      `json:"new_threshold"`
}

// Config 控制多签治理规则映射与默认时限（不可变，零存储）。
type Config struct {
	Rules            map[string]GovernanceRule
	AuthorityOwnerID string
	DefaultTTL       time.Duration
}

// ComputeApprovalRuleDigest 计算治理规则（排序签字人集合 + 阈值）的规范 SHA-256 摘要。
func ComputeApprovalRuleDigest(rule GovernanceRule) []byte {
	h := sha256.New()
	h.Write([]byte("nerv.approval_rule.v1\x00"))
	signers := canonicalUniqueSorted(rule.RequiredSigners)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(rule.EffectiveThreshold()))
	h.Write(b[:])
	binary.BigEndian.PutUint32(b[:], uint32(len(signers)))
	h.Write(b[:])
	for _, s := range signers {
		binary.BigEndian.PutUint32(b[:], uint32(len(s)))
		h.Write(b[:])
		h.Write([]byte(s))
	}
	return h.Sum(nil)
}

// ComputeChangeDigest 计算多签提案不可变摘要（严格绑定 signer_set_rev 与 governance_rev，绝不绑定 membership_rev）。
func ComputeChangeDigest(
	kind nervv1.GovernedResourceKind,
	resourceKey string,
	baseRev uint64,
	typedDelta []byte,
	governanceRev uint64,
	signerSetRev uint64,
	approvalRuleDigest []byte,
	expiresAtUnixNs int64,
) []byte {
	h := sha256.New()
	h.Write([]byte("nerv.proposal_change.v1\x00"))
	writeU32(h, uint32(kind))
	writeStr(h, resourceKey)
	writeU64(h, baseRev)
	writeBytes(h, typedDelta)
	writeU64(h, governanceRev)
	writeU64(h, signerSetRev)
	writeBytes(h, approvalRuleDigest)
	writeU64(h, uint64(expiresAtUnixNs))
	return h.Sum(nil)
}

// DecidePropose 裁决多签提案创建意图：允许同资源多提案并存，绑定独立 signer_set_rev，并为每位签字人开具 sovereign_signoff 卡片。
func DecidePropose(
	cfg Config,
	inboxCfg inbox.Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	env *nervv1.CanonicalEnvelope,
	now time.Time,
) spi.DecideOutcome {
	var req nervv1.ProposeRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ProposeRequest 失败: "+err.Error())
	}
	if req.GetResourceKind() == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED || req.GetResourceKey() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ProposeRequest 必须指定合法的 resource_kind 与 resource_key")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	expiresAt := now.Add(defaultTTL(cfg.DefaultTTL))
	if req.GetExpiresAt() != nil {
		expiresAt = req.GetExpiresAt().AsTime()
	}
	if !expiresAt.After(now) {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "提案 expires_at 必须晚于当前时间")
	}

	// 校验 base_rev 与当前受治理资源版本一致
	if expectedRev, ok := currentResourceRev(snapshot, req.GetResourceKind(), req.GetResourceKey()); ok && req.GetBaseRev() != expectedRev {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf("提案 base_rev=%d 与当前资源版本 %d 不一致", req.GetBaseRev(), expectedRev))
	}

	// 决定签字人集合与法定规则（4 类受治理资源各自遵循严格主权规则）
	rule, crossOwner, err := resolveRuleForProposal(cfg, snapshot, req.GetResourceKind(), req.GetResourceKey(), req.GetTypedDelta(), env.GetPrincipal().GetOwnerId())
	if err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	signers := canonicalUniqueSorted(rule.RequiredSigners)
	if len(signers) == 0 {
		return reject(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "受治理资源未配置合法 required_signers")
	}
	// 仅相关主权签字方或权威主权者可发起受治理资源提案，防止无关第三者滥发提案
	proposerOwner := env.GetPrincipal().GetOwnerId()
	isAuthority := cfg.AuthorityOwnerID != "" && proposerOwner == cfg.AuthorityOwnerID
	if !isAuthority && !slices.Contains(signers, proposerOwner) {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非受治理资源签字方无权发起提案")
	}

	// 绑定独立 signer_set_rev 与 governance_rev（绝不绑定含 Worker 的 membership_rev！）
	govRev := snapshot.GovernanceRev
	signerSetRev := snapshot.SignerSetRev
	if req.GetResourceKind() == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF {
		if sw := lookupSwarmForResource(snapshot, req.GetResourceKey()); sw != nil {
			if sw.GetGovernanceRev() > 0 {
				govRev = sw.GetGovernanceRev()
			}
			if sw.GetSignerSetRev() > 0 {
				signerSetRev = sw.GetSignerSetRev()
			}
		}
	}

	ruleDigest := ComputeApprovalRuleDigest(rule)
	changeDigest := ComputeChangeDigest(
		req.GetResourceKind(),
		req.GetResourceKey(),
		req.GetBaseRev(),
		req.GetTypedDelta(),
		govRev,
		signerSetRev,
		ruleDigest,
		expiresAt.UnixNano(),
	)
	changeID := deriveChangeID(snapshot.AuthorityID, env.GetOpId(), changeDigest)

	if snapshot.Proposals != nil {
		if _, exists := snapshot.Proposals[changeID]; exists {
			return reject(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "提案 ID 已存在: "+changeID)
		}
	}

	// 预校验每位签字人的高保证在场载体可用性（fail-closed：无载体直接拒收，绝不降级 SESSION_ONLY）
	sovereignClass, _ := proposalSovereignClass(req.GetResourceKind())
	for _, signer := range signers {
		if _, err := verifier.RequiredTierForAction(signer, sovereignClass, crossOwner); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	createdEv := &nervv1.ProposalCreatedEvent{
		ChangeId:           changeID,
		ResourceKey:        canonicalResourceKey(req.GetResourceKind(), req.GetResourceKey()),
		BaseRev:            req.GetBaseRev(),
		TypedDelta:         append([]byte(nil), req.GetTypedDelta()...),
		ChangeDigest:       changeDigest,
		GovernanceRev:      govRev,
		SignerSetRev:       signerSetRev,
		ApprovalRuleDigest: ruleDigest,
		RequiredSigners:    signers,
		ExpiresAt:          timestamppb.New(expiresAt),
	}
	createdEnv, err := inbox.WrapPolicyEvent(env, "ctl.proposal.created", PayloadTypeProposalCreatedEvent, createdEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}

	// P1-15 单事件原子约束：ProposalCreatedEvent 折叠时确定性同原子展开所有签字人 sovereign_signoff 卡片，杜绝半提交撕裂。
	_ = inboxCfg
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{createdEnv}}
}

// DecideSignProposal 裁决多签单票签收意图：
// 核验 sovereign_signoff Card + PresenceProof + 独立 signer_set_rev（忽略 membership_rev 变动），
// 凑足法定票数达到 READY 时，在同一次 DecideOutcome 内即刻原子自动提交 COMMITTED(rev+1) 并关闭竞争提案为 CONFLICT。
func DecideSignProposal(
	cfg Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	env *nervv1.CanonicalEnvelope,
	now time.Time,
) spi.DecideOutcome {
	var req nervv1.SignProposalRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SignProposalRequest 失败: "+err.Error())
	}
	if req.GetChangeId() == "" || req.GetCardId() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SignProposalRequest 缺少 change_id 或 card_id")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	if env.GetPrincipal().GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "多签提案投票仅允许物理人类主体执行")
	}

	if snapshot.Proposals == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: "+req.GetChangeId())
	}
	prop, ok := snapshot.Proposals[req.GetChangeId()]
	if !ok || prop == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: "+req.GetChangeId())
	}
	if prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案已非 PROPOSED 状态（当前 "+prop.GetState().String()+"）")
	}
	if prop.GetExpiresAt() == nil || now.After(prop.GetExpiresAt().AsTime()) {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案已过期（EXPIRED）")
	}

	// 核心不变量：仅校验独立 signer_set_rev 与 governance_rev，绝不因 Worker membership_rev 变动误判 STALE！
	curGovRev, curSignerSetRev := currentGovernanceRevs(snapshot, prop.GetResourceKind(), prop.GetResourceKey())
	if prop.GetGovernanceRev() != curGovRev || prop.GetSignerSetRev() != curSignerSetRev {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf(
			"提案已过时（STALE）：governance_rev(%d!=%d) 或 signer_set_rev(%d!=%d) 已变更",
			prop.GetGovernanceRev(), curGovRev, prop.GetSignerSetRev(), curSignerSetRev,
		))
	}

	if len(req.GetChangeDigest()) != sha256.Size || subtle.ConstantTimeCompare(req.GetChangeDigest(), prop.GetChangeDigest()) != 1 {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "提交的 change_digest 与提案不匹配")
	}

	// 核验每票必经的 sovereign_signoff Card 与物理在场证明
	if snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "签字卡片不存在: "+req.GetCardId())
	}
	card, ok := snapshot.Cards[req.GetCardId()]
	if !ok || card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "签字卡片不存在: "+req.GetCardId())
	}
	if card.GetKind() != nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "多签投票卡片必须为 sovereign_signoff 类型")
	}
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "签字卡片已非 OPEN 状态")
	}
	if req.GetExpectedCardRev() != card.GetCardRev() {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "签字卡片版本冲突")
	}

	signerOwner := env.GetPrincipal().GetOwnerId()
	if card.GetOwnerId() != signerOwner {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨主体冒签他人 sovereign_signoff 卡片")
	}
	if !slices.Contains(prop.GetRequiredSigners(), signerOwner) {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "主体 "+signerOwner+" 不在提案 required_signers 集合内")
	}
	// 按主权者严格去重：同一人跨设备不得重复计票
	if slices.Contains(prop.GetSignedBy(), signerOwner) {
		return reject(nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED, "签字人 "+signerOwner+" 已对该提案投过票，禁止重复计票")
	}

	// 密码学强绑定防跨提案重放：重算并核验卡片 action_digest 确系为当前 (change_id, change_digest, signer, governance_rev, signer_set_rev) 签发
	if card.GetExpiresAt() == nil || len(card.GetNonce()) == 0 {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签字卡片缺少 expires_at 或 nonce")
	}
	_, expectedActionType := proposalSovereignClass(prop.GetResourceKind())
	expectedParams := buildSignerCardParams(
		prop.GetChangeId(),
		prop.GetChangeDigest(),
		signerOwner,
		snapshot.AuthorityID,
		prop.GetBaseRev(),
		prop.GetGovernanceRev(),
		prop.GetSignerSetRev(),
		prop.GetApprovalRuleDigest(),
	)
	expectedActionDigest, err := spi.ComputeActionDigest(
		expectedActionType,
		expectedParams,
		prop.GetBaseRev(),
		card.GetPolicyRev(),
		card.GetNonce(),
		card.GetExpiresAt().AsTime().UnixNano(),
	)
	if err != nil || subtle.ConstantTimeCompare(card.GetActionDigest(), expectedActionDigest) != 1 {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签字卡片 action_digest 未绑定当前多签提案，拒绝跨提案重放卡片")
	}

	if err := verifier.VerifyPresence(card, req.GetPresenceProof(), now); err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}

	newSignedBy := append(slices.Clone(prop.GetSignedBy()), signerOwner)

	// P1-15 单事件原子约束：
	// - 若凑足法定票数达到 READY -> 直接产出单条 ProposalCommittedEvent（Apply 原子完成记票、关签字卡、推进资源版本与标记竞争提案 CONFLICT/STALE）；
	// - 若尚未凑足法定票数 -> 直接产出单条 ProposalSignedEvent（Apply 原子完成记票与推进对应签字卡为 DECIDED）。
	if quorumMet(cfg, snapshot, prop, newSignedBy) {
		// 提交临界区再次复核资源版本，防止竞争漂移
		if curRev, hasRev := currentResourceRev(snapshot, prop.GetResourceKind(), stripResourcePrefix(prop.GetResourceKey())); hasRev && curRev != prop.GetBaseRev() {
			return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案达到 READY 时资源版本已推进，无法提交（CONFLICT）")
		}

		commitEv := &nervv1.ProposalCommittedEvent{
			ChangeId:     prop.GetChangeId(),
			ResourceKey:  prop.GetResourceKey(),
			BaseRev:      prop.GetBaseRev(),
			NewRev:       prop.GetBaseRev() + 1,
			ChangeDigest: prop.GetChangeDigest(),
			Signers:      canonicalUniqueSorted(newSignedBy),
		}
		commitEnv, err := inbox.WrapPolicyEvent(env, "ctl.proposal.committed", PayloadTypeProposalCommittedEvent, commitEv)
		if err != nil {
			return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
		}
		return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{commitEnv}}
	}

	signedEv := &nervv1.ProposalSignedEvent{
		ChangeId:         prop.GetChangeId(),
		SignerSubjectId:  signerOwner,
		CardId:           card.GetCardId(),
		CardRev:          card.GetCardRev() + 1,
		VerifiedPresence: req.GetPresenceProof().GetTier(),
		SignedAt:         timestamppb.New(now),
	}
	signedEnv, err := inbox.WrapPolicyEvent(env, "ctl.proposal.signed", PayloadTypeProposalSignedEvent, signedEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{signedEnv}}
}

// cardMatchesProposal 通过重算 action_digest 密码学验证卡片是否确系为指定提案与签字人签发的 sovereign_signoff 卡。
func cardMatchesProposal(authorityID string, prop *nervv1.ProposalChange, card *nervv1.PendingConfirmationCard) bool {
	if prop == nil || card == nil || card.GetKind() != nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF ||
		card.GetExpiresAt() == nil || len(card.GetNonce()) == 0 {
		return false
	}
	_, actionType := proposalSovereignClass(prop.GetResourceKind())
	params := buildSignerCardParams(
		prop.GetChangeId(),
		prop.GetChangeDigest(),
		card.GetOwnerId(),
		authorityID,
		prop.GetBaseRev(),
		prop.GetGovernanceRev(),
		prop.GetSignerSetRev(),
		prop.GetApprovalRuleDigest(),
	)
	expectedDigest, err := spi.ComputeActionDigest(
		actionType,
		params,
		prop.GetBaseRev(),
		card.GetPolicyRev(),
		card.GetNonce(),
		card.GetExpiresAt().AsTime().UnixNano(),
	)
	return err == nil && subtle.ConstantTimeCompare(card.GetActionDigest(), expectedDigest) == 1
}

// FindProposalForCard 按密码学 action_digest 绑定查找指定 sovereign_signoff 卡片对应的多签提案（零伪造，按字典序确定性匹配）。
func FindProposalForCard(snapshot *spi.PolicyStateSnapshot, card *nervv1.PendingConfirmationCard) (*nervv1.ProposalChange, bool) {
	if snapshot == nil || card == nil || len(snapshot.Proposals) == 0 {
		return nil, false
	}
	for _, cid := range sortedProposalIDs(snapshot.Proposals) {
		prop := snapshot.Proposals[cid]
		if cardMatchesProposal(snapshot.AuthorityID, prop, card) {
			return prop, true
		}
	}
	return nil, false
}

// SignerCardIDForProposal 查找指定提案下归属某签字人的 sovereign_signoff 卡片 ID（供 G-27 my_card_ids 投影使用）。
func SignerCardIDForProposal(snapshot *spi.PolicyStateSnapshot, changeID, signerOwner string) (string, bool) {
	if snapshot == nil || snapshot.Proposals == nil || snapshot.Cards == nil || changeID == "" || signerOwner == "" {
		return "", false
	}
	prop := snapshot.Proposals[changeID]
	if prop == nil {
		return "", false
	}
	cardIDs := make([]string, 0, len(snapshot.Cards))
	for id := range snapshot.Cards {
		cardIDs = append(cardIDs, id)
	}
	slices.Sort(cardIDs)
	for _, id := range cardIDs {
		card := snapshot.Cards[id]
		if card != nil && card.GetOwnerId() == signerOwner && cardMatchesProposal(snapshot.AuthorityID, prop, card) {
			return id, true
		}
	}
	return "", false
}

// DecideSignProposalFromCard 实现 B-13 提案签署闭环：当人类在 TCB 经 DecideCard 批准归属某提案的 sovereign_signoff 卡时，
// 核验 action_digest 逐字节一致并原子转为单票记签或 READY->COMMITTED，同时将提案卡推进至 APPLIED。
func DecideSignProposalFromCard(
	cfg Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	env *nervv1.CanonicalEnvelope,
	prop *nervv1.ProposalChange,
	req *nervv1.DecideCardRequest,
	now time.Time,
) spi.DecideOutcome {
	if prop == nil || req == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "提案或 DecideCardRequest 不能为空")
	}
	if req.GetDecisionOptionId() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DecideCardRequest 缺少 decision_option_id")
	}
	card := snapshot.Cards[req.GetCardId()]
	if card == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "签字卡片不存在: "+req.GetCardId())
	}
	if len(req.GetActionDigest()) != sha256.Size || subtle.ConstantTimeCompare(req.GetActionDigest(), card.GetActionDigest()) != 1 {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "提交的 action_digest 与提案签字卡摘要不匹配")
	}
	signReq := &nervv1.SignProposalRequest{
		OpKey:            req.GetOpKey(),
		ChangeId:         prop.GetChangeId(),
		CardId:           req.GetCardId(),
		ExpectedCardRev:  req.GetExpectedCardRev(),
		ChangeDigest:     append([]byte(nil), prop.GetChangeDigest()...),
		PresenceProof:    req.GetPresenceProof(),
		RequiredFeatures: req.GetRequiredFeatures(),
	}
	signEnv, err := inbox.WrapPolicyEvent(env, env.GetSubjectSubpath(), PayloadTypeSignProposalRequest, signReq)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return DecideSignProposal(cfg, verifier, snapshot, signEnv, now)
}

// DecideWithdrawProposal 裁决 G-25 撤回未提交提案意图（PROPOSED -> WITHDRAWN，同原子关闭剩余 OPEN 签字卡）。
func DecideWithdrawProposal(cfg Config, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, _ time.Time) spi.DecideOutcome {
	var req nervv1.WithdrawProposalRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 WithdrawProposalRequest 失败: "+err.Error())
	}
	if req.GetChangeId() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "WithdrawProposalRequest 缺少 change_id")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	if env.GetPrincipal().GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅人类主权者可撤回多签提案")
	}
	if snapshot.Proposals == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: "+req.GetChangeId())
	}
	prop, ok := snapshot.Proposals[req.GetChangeId()]
	if !ok || prop == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: "+req.GetChangeId())
	}
	if prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "仅 PROPOSED 状态提案可撤回（当前 "+prop.GetState().String()+"）")
	}
	if !CanWithdrawProposal(cfg, prop, env.GetPrincipal()) {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非提案签字方或权威主权者无权撤回提案")
	}
	closedEv := &nervv1.ProposalClosedEvent{
		ChangeId:   prop.GetChangeId(),
		FinalState: nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN,
		Reason:     req.GetReason(),
	}
	outEnv, err := inbox.WrapPolicyEvent(env, "ctl.proposal.closed", PayloadTypeProposalClosedEvent, closedEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// ApplyProposalCreated 折叠 ProposalCreatedEvent 并确定性原子展开每位主权签字人的 sovereign_signoff 卡片。
func ApplyProposalCreated(next *spi.PolicyStateSnapshot, decidedEnv *nervv1.CanonicalEnvelope, ev *nervv1.ProposalCreatedEvent, verifier *presence.Verifier) error {
	if ev.GetChangeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ProposalCreatedEvent 缺少 change_id")
	}
	if next.Proposals == nil {
		next.Proposals = make(map[string]*nervv1.ProposalChange)
	}
	kind := inferResourceKind(ev.GetResourceKey())
	signers := canonicalUniqueSorted(ev.GetRequiredSigners())
	next.Proposals[ev.GetChangeId()] = &nervv1.ProposalChange{
		ChangeId:           ev.GetChangeId(),
		ResourceKind:       kind,
		ResourceKey:        ev.GetResourceKey(),
		BaseRev:            ev.GetBaseRev(),
		TypedDelta:         append([]byte(nil), ev.GetTypedDelta()...),
		ChangeDigest:       append([]byte(nil), ev.GetChangeDigest()...),
		GovernanceRev:      ev.GetGovernanceRev(),
		SignerSetRev:       ev.GetSignerSetRev(),
		ApprovalRuleDigest: append([]byte(nil), ev.GetApprovalRuleDigest()...),
		RequiredSigners:    signers,
		State:              nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
		ExpiresAt:          ev.GetExpiresAt(),
	}

	// 同原子确定性展开每位签字人的独立 sovereign_signoff Card（绑定同一 change_digest 与各自专属 nonce）
	if next.Cards == nil {
		next.Cards = make(map[string]*nervv1.PendingConfirmationCard)
	}
	sovereignClass, actionType := proposalSovereignClass(kind)
	opID := ""
	if decidedEnv != nil {
		opID = decidedEnv.GetOpId()
	}
	expiresAtUnixNs := int64(0)
	if ev.GetExpiresAt() != nil {
		expiresAtUnixNs = ev.GetExpiresAt().AsTime().UnixNano()
	}
	crossOwner := presence.IsCrossOwnerAction(sovereignClass, actionType, signers, "")

	for _, signer := range signers {
		cardSeed := make([]byte, 0, len(ev.GetChangeDigest())+len(signer)+1)
		cardSeed = append(cardSeed, ev.GetChangeDigest()...)
		cardSeed = append(cardSeed, '|')
		cardSeed = append(cardSeed, []byte(signer)...)

		tier := nervv1.PresenceTier_PRESENCE_TIER_VERIFIED
		if verifier != nil {
			if t, err := verifier.RequiredTierForAction(signer, sovereignClass, crossOwner); err == nil {
				tier = t
			}
		}
		cardID, nonce, shortCode := inbox.DeriveCardMaterial(next.AuthorityID, opID+":"+signer, cardSeed, next.PolicyRev)
		signerParams := buildSignerCardParams(
			ev.GetChangeId(),
			ev.GetChangeDigest(),
			signer,
			next.AuthorityID,
			ev.GetBaseRev(),
			ev.GetGovernanceRev(),
			ev.GetSignerSetRev(),
			ev.GetApprovalRuleDigest(),
		)
		actionDigest, err := spi.ComputeActionDigest(actionType, signerParams, ev.GetBaseRev(), next.PolicyRev, nonce, expiresAtUnixNs)
		if err != nil {
			return err
		}
		next.Cards[cardID] = &nervv1.PendingConfirmationCard{
			CardId:           cardID,
			CardRev:          1,
			Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
			State:            nervv1.CardState_CARD_STATE_OPEN,
			SovereignClass:   sovereignClass,
			OwnerId:          signer,
			AuthorityId:      next.AuthorityID,
			ShortCode:        shortCode,
			ActionType:       actionType,
			ActionDigest:     actionDigest,
			ResourceRev:      ev.GetBaseRev(),
			PolicyRev:        next.PolicyRev,
			Nonce:            nonce,
			RequiredPresence: tier,
			LocalTrustOnly:   next.LocalTrustOnly || tier == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
			RenderedParams:   buildProposalRenderedParams(ev, kind, signers),
			Options: []*nervv1.PermissionOption{
				{OptionId: "approve", Label: "同意签署提案", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE, RequiresSovereignSignoff: true},
				{OptionId: "deny", Label: "拒绝提案", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
			},
			RequiredSigners: append([]string(nil), signers...),
			ExpiresAt:       ev.GetExpiresAt(),
		}
	}
	return nil
}

// ApplyProposalSigned 折叠单票签收事件（严格按主体去重，并同步将对应提案签字卡推进至 APPLIED）。
func ApplyProposalSigned(next *spi.PolicyStateSnapshot, ev *nervv1.ProposalSignedEvent) error {
	if next.Proposals == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	prop, ok := next.Proposals[ev.GetChangeId()]
	if !ok || prop == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	if !slices.Contains(prop.SignedBy, ev.GetSignerSubjectId()) {
		prop.SignedBy = append(prop.SignedBy, ev.GetSignerSubjectId())
	}
	if ev.GetCardId() != "" && next.Cards != nil {
		if card, exists := next.Cards[ev.GetCardId()]; exists && card != nil && card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			// B-13：多签提案卡为 Hub 原生治理卡，无远端节点派发环节，记签落盘即生效 APPLIED。
			card.State = nervv1.CardState_CARD_STATE_APPLIED
			if ev.GetCardRev() > card.CardRev {
				card.CardRev = ev.GetCardRev()
			} else {
				card.CardRev++
			}
		}
	}
	return nil
}

// ApplyProposalCommitted 折叠原子提交事件：
// 1) 记录全部签字人并将对应签字卡推进至 APPLIED（未签卡转 SUPERSEDED）；
// 2) 推进对应受治理资源版本（GovernancePolicy 同步推进 governance_rev 与 signer_set_rev）；
// 3) 原子关闭同资源竞争提案为 CONFLICT（指向胜者），并在治理规则变更时将绑定旧代的其余在途提案标记为 STALE，同时清理其 OPEN 卡片。
func ApplyProposalCommitted(next *spi.PolicyStateSnapshot, ev *nervv1.ProposalCommittedEvent) error {
	if next.Proposals == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	prop, ok := next.Proposals[ev.GetChangeId()]
	if !ok || prop == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	for _, s := range ev.GetSigners() {
		if !slices.Contains(prop.SignedBy, s) {
			prop.SignedBy = append(prop.SignedBy, s)
		}
	}
	prop.State = nervv1.ProposalState_PROPOSAL_STATE_COMMITTED

	// 将本提案关联的未终结签字卡推进为 APPLIED（已签人）或 SUPERSEDED（未签人）
	if next.Cards != nil {
		for _, card := range next.Cards {
			if card == nil || (card.GetState() != nervv1.CardState_CARD_STATE_OPEN && card.GetState() != nervv1.CardState_CARD_STATE_DECIDED) {
				continue
			}
			if cardMatchesProposal(next.AuthorityID, prop, card) {
				if slices.Contains(prop.SignedBy, card.GetOwnerId()) {
					card.State = nervv1.CardState_CARD_STATE_APPLIED
				} else {
					card.State = nervv1.CardState_CARD_STATE_SUPERSEDED
				}
				card.CardRev++
			}
		}
	}

	next.PolicyRev++

	kind := prop.GetResourceKind()
	if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED {
		kind = inferResourceKind(ev.GetResourceKey())
	}
	rawKey := stripResourcePrefix(ev.GetResourceKey())

	switch kind {
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF:
		if sw := lookupSwarmForResource(next, rawKey); sw != nil {
			if sw.Brief == nil {
				sw.Brief = &nervv1.SwarmBrief{SwarmId: sw.GetSwarmId()}
			}
			sw.Brief.Rev = ev.GetNewRev()
			sw.Brief.GovernanceRev = prop.GetGovernanceRev()
			sw.Brief.SignerSetRev = prop.GetSignerSetRev()
			var delta SwarmBriefDelta
			if len(prop.GetTypedDelta()) > 0 && json.Unmarshal(prop.GetTypedDelta(), &delta) == nil {
				if delta.Title != "" {
					sw.Brief.Title = delta.Title
				}
				if delta.Body != "" {
					sw.Brief.Body = delta.Body
				}
				if len(delta.Constraints) > 0 {
					sw.Brief.Constraints = delta.Constraints
				}
			}
		}
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY:
		next.GovernanceRev = ev.GetNewRev()
		next.SignerSetRev++
		if sw := lookupSwarmForResource(next, rawKey); sw != nil {
			sw.GovernanceRev = ev.GetNewRev()
			sw.SignerSetRev++
		}
	}

	// 同原子关闭竞争提案（CONFLICT）或旧治理代次提案（STALE），并同步关闭其剩余 OPEN 签字卡
	for _, oid := range sortedProposalIDs(next.Proposals) {
		if oid == prop.GetChangeId() {
			continue
		}
		other := next.Proposals[oid]
		if other == nil || other.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
			continue
		}
		if other.GetResourceKey() == prop.GetResourceKey() && other.GetBaseRev() == prop.GetBaseRev() {
			other.State = nervv1.ProposalState_PROPOSAL_STATE_CONFLICT
			other.WinnerChangeId = prop.GetChangeId()
			closeOpenCardsForProposal(next, other, nervv1.CardState_CARD_STATE_SUPERSEDED)
		} else if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY {
			other.State = nervv1.ProposalState_PROPOSAL_STATE_STALE
			other.WinnerChangeId = prop.GetChangeId()
			closeOpenCardsForProposal(next, other, nervv1.CardState_CARD_STATE_SUPERSEDED)
		}
	}
	return nil
}

// ApplyProposalClosed 折叠非提交终态（EXPIRED / WITHDRAWN / STALE / CONFLICT），并同原子关闭该提案剩余 OPEN 签字卡。
func ApplyProposalClosed(next *spi.PolicyStateSnapshot, ev *nervv1.ProposalClosedEvent) error {
	if next.Proposals == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	prop, ok := next.Proposals[ev.GetChangeId()]
	if !ok || prop == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案不存在: %s", ev.GetChangeId())
	}
	prop.State = ev.GetFinalState()
	prop.WinnerChangeId = ev.GetWinnerChangeId()
	cardFinal := nervv1.CardState_CARD_STATE_SUPERSEDED
	switch ev.GetFinalState() {
	case nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN:
		cardFinal = nervv1.CardState_CARD_STATE_CANCELLED
	case nervv1.ProposalState_PROPOSAL_STATE_EXPIRED:
		cardFinal = nervv1.CardState_CARD_STATE_EXPIRED
	}
	closeOpenCardsForProposal(next, prop, cardFinal)
	return nil
}

func closeOpenCardsForProposal(next *spi.PolicyStateSnapshot, prop *nervv1.ProposalChange, finalState nervv1.CardState) {
	if next == nil || next.Cards == nil || prop == nil {
		return
	}
	for _, card := range next.Cards {
		if card == nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if cardMatchesProposal(next.AuthorityID, prop, card) {
			card.State = finalState
			card.CardRev++
		}
	}
}

// ResolveRuleForProposal 导出统一治理规则与签字人集合解析器（供 S2-P1-02 全仓共享单一真源，严禁旁路手拼）。
func ResolveRuleForProposal(
	cfg Config,
	snapshot *spi.PolicyStateSnapshot,
	kind nervv1.GovernedResourceKind,
	resourceKey string,
	typedDelta []byte,
	proposerOwner string,
) (GovernanceRule, bool, error) {
	return resolveRuleForProposal(cfg, snapshot, kind, resourceKey, typedDelta, proposerOwner)
}

// QuorumMet 导出统一多签法定票数校验器（治理规则提案强制同时满足旧规则与新规则中更严一方）。
func QuorumMet(cfg Config, snapshot *spi.PolicyStateSnapshot, prop *nervv1.ProposalChange, signedBy []string) bool {
	return quorumMet(cfg, snapshot, prop, signedBy)
}

// CanWithdrawProposal 统一校验撤回多签提案的主体资格（权威主权者或任一法定签字人）。
func CanWithdrawProposal(cfg Config, prop *nervv1.ProposalChange, principal *nervv1.Principal) bool {
	if prop == nil || principal == nil {
		return false
	}
	ownerID := strings.TrimSpace(principal.GetOwnerId())
	subID := strings.TrimSpace(principal.GetSubjectId())
	if cfg.AuthorityOwnerID != "" && ownerID == cfg.AuthorityOwnerID {
		return true
	}
	if ownerID != "" && slices.Contains(prop.GetRequiredSigners(), ownerID) {
		return true
	}
	if subID != "" && slices.Contains(prop.GetRequiredSigners(), subID) {
		return true
	}
	return false
}

func buildProposalRenderedParams(ev *nervv1.ProposalCreatedEvent, kind nervv1.GovernedResourceKind, signers []string) []*nervv1.RenderedParamLine {
	return []*nervv1.RenderedParamLine{
		{Label: "change_id", NewValue: ev.GetChangeId(), Critical: true},
		{Label: "resource_kind", NewValue: kind.String(), Critical: true},
		{Label: "resource_key", NewValue: ev.GetResourceKey(), Critical: true},
		{Label: "base_rev", OldValue: fmt.Sprintf("%d", ev.GetBaseRev()), NewValue: fmt.Sprintf("%d", ev.GetBaseRev()+1)},
		{Label: "governance_rev", NewValue: fmt.Sprintf("%d", ev.GetGovernanceRev())},
		{Label: "signer_set_rev", NewValue: fmt.Sprintf("%d", ev.GetSignerSetRev())},
		{Label: "required_signers", NewValue: strings.Join(signers, ", "), Critical: true},
	}
}

func resolveRuleForProposal(
	cfg Config,
	snapshot *spi.PolicyStateSnapshot,
	kind nervv1.GovernedResourceKind,
	resourceKey string,
	typedDelta []byte,
	proposerOwner string,
) (GovernanceRule, bool, error) {
	switch kind {
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF:
		if r, ok := lookupConfiguredRule(cfg, kind, resourceKey); ok {
			signers := canonicalUniqueSorted(r.RequiredSigners)
			return GovernanceRule{RequiredSigners: signers, Threshold: r.EffectiveThreshold()}, len(signers) > 1, nil
		}
		lead := cfg.AuthorityOwnerID
		if lead == "" {
			lead = proposerOwner
		}
		return GovernanceRule{RequiredSigners: []string{lead}, Threshold: 1}, false, nil

	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM:
		var delta CrossOwnerRoomDelta
		if len(typedDelta) > 0 && json.Unmarshal(typedDelta, &delta) == nil && len(delta.Owners) >= 2 {
			signers := canonicalUniqueSorted(delta.Owners)
			if len(signers) < 2 {
				return GovernanceRule{}, true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "跨 Owner 会议室/直连必须包含至少 2 个不同主权者双签")
			}
			return GovernanceRule{RequiredSigners: signers, Threshold: len(signers)}, true, nil
		}
		if r, ok := lookupConfiguredRule(cfg, kind, resourceKey); ok && len(canonicalUniqueSorted(r.RequiredSigners)) >= 2 {
			signers := canonicalUniqueSorted(r.RequiredSigners)
			return GovernanceRule{RequiredSigners: signers, Threshold: len(signers)}, true, nil
		}
		return GovernanceRule{}, true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "跨 Owner 建房/邀人必须声明双方不同主权者双签")

	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING:
		var delta FederationPairingDelta
		if len(typedDelta) > 0 && json.Unmarshal(typedDelta, &delta) == nil && len(delta.Owners) >= 2 {
			signers := canonicalUniqueSorted(delta.Owners)
			if len(signers) < 2 {
				return GovernanceRule{}, true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "联邦配对契约必须包含两端不同主权者双签")
			}
			return GovernanceRule{RequiredSigners: signers, Threshold: len(signers)}, true, nil
		}
		if r, ok := lookupConfiguredRule(cfg, kind, resourceKey); ok && len(canonicalUniqueSorted(r.RequiredSigners)) >= 2 {
			signers := canonicalUniqueSorted(r.RequiredSigners)
			return GovernanceRule{RequiredSigners: signers, Threshold: len(signers)}, true, nil
		}
		return GovernanceRule{}, true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "联邦配对契约必须声明两端不同主权者双签")

	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY:
		// 第 4 类受治理资源：必须同时满足旧规则（governance_rev）与新规则（governance_rev+1）中更严格的一方
		var delta GovernancePolicyDelta
		if err := json.Unmarshal(typedDelta, &delta); err != nil {
			return GovernanceRule{}, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "治理规则提案 typed_delta 必须为合法 GovernancePolicyDelta JSON: %v", err)
		}
		newSigners := canonicalUniqueSorted(delta.NewRequiredSigners)
		if len(newSigners) == 0 {
			return GovernanceRule{}, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "新治理规则 new_required_signers 不能为空")
		}
		newRule := GovernanceRule{RequiredSigners: newSigners, Threshold: delta.NewThreshold}

		oldRule, ok := lookupConfiguredRule(cfg, kind, resourceKey)
		if !ok {
			lead := cfg.AuthorityOwnerID
			if lead == "" {
				lead = proposerOwner
			}
			oldRule = GovernanceRule{RequiredSigners: []string{lead}, Threshold: 1}
		}
		unionSigners := canonicalUniqueSorted(append(slices.Clone(oldRule.RequiredSigners), newRule.RequiredSigners...))
		stricterThreshold := max(oldRule.EffectiveThreshold(), newRule.EffectiveThreshold())
		_ = snapshot
		return GovernanceRule{RequiredSigners: unionSigners, Threshold: stricterThreshold}, len(unionSigners) > 1, nil
	default:
		return GovernanceRule{}, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知受治理资源类型: %v", kind)
	}
}

func quorumMet(cfg Config, snapshot *spi.PolicyStateSnapshot, prop *nervv1.ProposalChange, signedBy []string) bool {
	uniqueSigned := canonicalUniqueSorted(signedBy)
	kind := prop.GetResourceKind()
	rawKey := stripResourcePrefix(prop.GetResourceKey())

	if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY {
		var delta GovernancePolicyDelta
		if err := json.Unmarshal(prop.GetTypedDelta(), &delta); err != nil {
			return false
		}
		newRule := GovernanceRule{
			RequiredSigners: canonicalUniqueSorted(delta.NewRequiredSigners),
			Threshold:       delta.NewThreshold,
		}
		oldRule, ok := lookupConfiguredRule(cfg, kind, rawKey)
		if !ok {
			if cfg.AuthorityOwnerID != "" {
				oldRule = GovernanceRule{RequiredSigners: []string{cfg.AuthorityOwnerID}, Threshold: 1}
			} else {
				oldRule = GovernanceRule{RequiredSigners: prop.GetRequiredSigners(), Threshold: len(prop.GetRequiredSigners())}
			}
		}
		return countMatches(uniqueSigned, oldRule.RequiredSigners) >= oldRule.EffectiveThreshold() &&
			countMatches(uniqueSigned, newRule.RequiredSigners) >= newRule.EffectiveThreshold()
	}

	if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM ||
		kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING {
		// 硬编码双边全部主权者共同签字
		return countMatches(uniqueSigned, prop.GetRequiredSigners()) >= len(prop.GetRequiredSigners()) && len(prop.GetRequiredSigners()) >= 2
	}

	// SWARM_BRIEF 支持 K-of-N
	if r, ok := lookupConfiguredRule(cfg, kind, rawKey); ok {
		return countMatches(uniqueSigned, prop.GetRequiredSigners()) >= r.EffectiveThreshold()
	}
	_ = snapshot
	return countMatches(uniqueSigned, prop.GetRequiredSigners()) >= len(prop.GetRequiredSigners())
}

func countMatches(signed, allowed []string) int {
	n := 0
	for _, s := range signed {
		if slices.Contains(allowed, s) {
			n++
		}
	}
	return n
}

func lookupConfiguredRule(cfg Config, kind nervv1.GovernedResourceKind, resourceKey string) (GovernanceRule, bool) {
	if len(cfg.Rules) == 0 {
		return GovernanceRule{}, false
	}
	canonKey := canonicalResourceKey(kind, resourceKey)
	for _, k := range []string{canonKey, resourceKey, "default:" + kindPrefix(kind)} {
		if r, ok := cfg.Rules[k]; ok && len(r.RequiredSigners) > 0 {
			return r, true
		}
	}
	return GovernanceRule{}, false
}

func currentResourceRev(snapshot *spi.PolicyStateSnapshot, kind nervv1.GovernedResourceKind, resourceKey string) (uint64, bool) {
	if snapshot == nil {
		return 0, false
	}
	switch kind {
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF:
		if sw := lookupSwarmForResource(snapshot, resourceKey); sw != nil && sw.GetBrief() != nil {
			return sw.GetBrief().GetRev(), true
		}
		return 0, false
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY:
		if sw := lookupSwarmForResource(snapshot, resourceKey); sw != nil && sw.GetGovernanceRev() > 0 {
			return sw.GetGovernanceRev(), true
		}
		return snapshot.GovernanceRev, true
	default:
		return 0, false
	}
}

func currentGovernanceRevs(snapshot *spi.PolicyStateSnapshot, kind nervv1.GovernedResourceKind, resourceKey string) (uint64, uint64) {
	govRev := snapshot.GovernanceRev
	signerSetRev := snapshot.SignerSetRev
	if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF {
		if sw := lookupSwarmForResource(snapshot, stripResourcePrefix(resourceKey)); sw != nil {
			if sw.GetGovernanceRev() > 0 {
				govRev = sw.GetGovernanceRev()
			}
			if sw.GetSignerSetRev() > 0 {
				signerSetRev = sw.GetSignerSetRev()
			}
		}
	}
	return govRev, signerSetRev
}

func lookupSwarmForResource(snapshot *spi.PolicyStateSnapshot, key string) *nervv1.Swarm {
	if snapshot == nil || snapshot.Swarms == nil {
		return nil
	}
	raw := stripResourcePrefix(key)
	if sw, ok := snapshot.Swarms[raw]; ok {
		return sw
	}
	return nil
}

func kindPrefix(kind nervv1.GovernedResourceKind) string {
	switch kind {
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF:
		return "swarm_brief"
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM:
		return "cross_owner_room"
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING:
		return "federation_pairing"
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY:
		return "governance_policy"
	default:
		return "unknown"
	}
}

func canonicalResourceKey(kind nervv1.GovernedResourceKind, key string) string {
	prefix := kindPrefix(kind) + ":"
	if strings.HasPrefix(key, prefix) {
		return key
	}
	return prefix + key
}

func stripResourcePrefix(key string) string {
	for _, p := range []string{"swarm_brief:", "cross_owner_room:", "federation_pairing:", "governance_policy:"} {
		if rest, ok := strings.CutPrefix(key, p); ok {
			return rest
		}
	}
	return key
}

func inferResourceKind(resourceKey string) nervv1.GovernedResourceKind {
	switch {
	case strings.HasPrefix(resourceKey, "swarm_brief:"):
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF
	case strings.HasPrefix(resourceKey, "cross_owner_room:"):
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM
	case strings.HasPrefix(resourceKey, "federation_pairing:"):
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING
	case strings.HasPrefix(resourceKey, "governance_policy:"):
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY
	default:
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF
	}
}

func proposalSovereignClass(kind nervv1.GovernedResourceKind) (nervv1.SovereignActionClass, string) {
	switch kind {
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING:
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION, "accept_federation"
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM:
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER, "cross_owner_room"
	case nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY:
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER, "propose_governance_policy"
	default:
		return nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER, "propose_swarm_brief"
	}
}

func buildSignerCardParams(changeID string, changeDigest []byte, signer, authorityID string, baseRev, govRev, signerSetRev uint64, ruleDigest []byte) []byte {
	var b bytes.Buffer
	writeStr(&b, changeID)
	writeBytes(&b, changeDigest)
	writeStr(&b, signer)
	writeStr(&b, authorityID)
	writeU64(&b, baseRev)
	writeU64(&b, govRev)
	writeU64(&b, signerSetRev)
	writeBytes(&b, ruleDigest)
	return b.Bytes()
}

func deriveChangeID(authorityID, opID string, changeDigest []byte) string {
	h := sha256.New()
	h.Write([]byte("nerv.change_id.v1\x00"))
	h.Write([]byte(authorityID))
	h.Write([]byte{0})
	h.Write([]byte(opID))
	h.Write([]byte{0})
	h.Write(changeDigest)
	return "prop-" + hex.EncodeToString(h.Sum(nil)[:8])
}

func canonicalUniqueSorted(in []string) []string {
	var out []string
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || slices.Contains(out, s) {
			continue
		}
		out = append(out, s)
	}
	slices.Sort(out)
	return out
}

func sortedProposalIDs(m map[string]*nervv1.ProposalChange) []string {
	ids := make([]string, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	slices.Sort(ids)
	return ids
}

func defaultTTL(d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return 15 * time.Minute
}

func writeU32(w interface{ Write([]byte) (int, error) }, v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	_, _ = w.Write(b[:])
}

func writeU64(w interface{ Write([]byte) (int, error) }, v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	_, _ = w.Write(b[:])
}

func writeBytes(w interface{ Write([]byte) (int, error) }, p []byte) {
	writeU32(w, uint32(len(p)))
	_, _ = w.Write(p)
}

func writeStr(w interface{ Write([]byte) (int, error) }, s string) {
	writeBytes(w, []byte(s))
}

func reject(code nervv1.ErrorCode, reason string) spi.DecideOutcome {
	return spi.DecideOutcome{
		Rejected:  true,
		ErrorCode: code,
		Reason:    reason,
	}
}
