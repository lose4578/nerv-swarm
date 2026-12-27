// Package evaluator 编排 M2 零存储纯状态机的 Evaluate / Decide / Apply / VerifyPresence 统一入口。
package evaluator

import (
	"time"

	"google.golang.org/protobuf/proto"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy/acl"
	"github.com/nerv-project/nerv/internal/policy/dlp"
	"github.com/nerv-project/nerv/internal/policy/inbox"
	"github.com/nerv-project/nerv/internal/policy/presence"
	"github.com/nerv-project/nerv/internal/policy/proposal"
	"github.com/nerv-project/nerv/internal/policy/revoke"
)

// 编译期接口断言，确保 Engine 严格实现 spi.PolicyEngine。
var _ spi.PolicyEngine = (*Engine)(nil)

// Config 汇集 M2 策略状态机所需的全部不可变内存配置（零存储、零 I/O）。
type Config struct {
	AuthorityOwnerID  string
	SupportedFeatures map[string]bool
	Presence          presence.Config
	// ProofVerifiers 可选可插拔能力证明注册表（按 proof_kind 分派；为空时自动初始化默认注册表，内置 nerv.attenuated_cap.v1 并对未知类型 fail-closed）。
	ProofVerifiers *presence.ProofVerifierRegistry
	// CapRootKeys 可选权威能力根签名公钥表（仅在 ProofVerifiers 为空时用于构建默认内置 nerv.attenuated_cap.v1 校验器）。
	CapRootKeys map[string]presence.RootCapKey
	Inbox       inbox.Config
	Proposal    proposal.Config
	Revoke      revoke.Config
	DLP         *dlp.Scanner
	// Clock 注入纯函数时钟（为空时默认 time.Now().UTC()）。
	Clock func() time.Time
}

// Engine 实现零存储、并发安全、纯确定性的 spi.PolicyEngine。
type Engine struct {
	cfg           Config
	verifier      *presence.Verifier
	proofRegistry *presence.ProofVerifierRegistry
	scanner       *dlp.Scanner
}

// New 创建零存储 M2 纯策略状态机引擎。
func New(cfg Config) *Engine {
	if cfg.AuthorityOwnerID != "" {
		if cfg.Inbox.HubOwnerID == "" {
			cfg.Inbox.HubOwnerID = cfg.AuthorityOwnerID
		}
		if cfg.Proposal.AuthorityOwnerID == "" {
			cfg.Proposal.AuthorityOwnerID = cfg.AuthorityOwnerID
		}
		if cfg.Revoke.AuthorityOwnerID == "" {
			cfg.Revoke.AuthorityOwnerID = cfg.AuthorityOwnerID
		}
	}
	sc := cfg.DLP
	if sc == nil {
		sc = dlp.NewScanner()
	}
	reg := cfg.ProofVerifiers
	if reg == nil {
		reg = presence.NewProofVerifierRegistry(cfg.CapRootKeys)
	}
	if cfg.Presence.Dynamic == nil {
		cfg.Presence.Dynamic = presence.NewDynamicRegistry()
	}
	return &Engine{
		cfg:           cfg,
		verifier:      presence.NewVerifier(cfg.Presence),
		proofRegistry: reg,
		scanner:       sc,
	}
}

// PresenceDynamicRegistry 返回当前策略引擎绑定的纯内存热登记设备与 WebAuthn 凭证注册表。
func (e *Engine) PresenceDynamicRegistry() *presence.DynamicRegistry {
	return e.verifier.DynamicRegistry()
}

// ProofRegistry 返回当前策略引擎绑定的可插拔能力证明校验器注册表。
func (e *Engine) ProofRegistry() *presence.ProofVerifierRegistry {
	return e.proofRegistry
}

// VerifyCapabilityProof 按显式字符串 proof_kind 校验能力证明（供跨模块或自定义 proof_kind 扩展点调用）。
func (e *Engine) VerifyCapabilityProof(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope, proofKind string, proofBytes []byte) error {
	return e.proofRegistry.Verify(proofKind, presence.ProofVerifyRequest{
		Snapshot:   snapshot,
		Envelope:   intent,
		ProofKind:  proofKind,
		ProofBytes: proofBytes,
		Now:        e.now(),
	})
}

func (e *Engine) now() time.Time {
	if e.cfg.Clock != nil {
		return e.cfg.Clock().UTC()
	}
	return time.Now().UTC()
}

// Evaluate 基于不可变权威快照执行纯函数策略求值（零副作用、绝不修改 snapshot）。
func (e *Engine) Evaluate(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	if snapshot == nil {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			Reason:       "PolicyStateSnapshot 不能为空",
			MatchedRules: []string{"eval.nil_snapshot"},
		}
	}

	// 1. 前向防降级：合并信封与载荷内必选安全特性，遇未知特性一律硬拒收（P1-14）
	mergedFeatures := spi.MergeRequiredFeatures(intent.GetRequiredFeatures(), extractPayloadRequiredFeatures(intent))
	if dec := acl.CheckRequiredFeatures(e.cfg.SupportedFeatures, mergedFeatures); !dec.Allowed {
		return dec
	}

	// 2. Principal 超集与目标权威域一致性校验
	if dec := acl.CheckPrincipalAndAuthority(snapshot, intent); !dec.Allowed {
		return dec
	}

	// 3. 撤权提交线与跨主体在线权威准入校验（按 (authority, peer_owner) 分代）
	if dec := revoke.CheckPeerAdmission(e.cfg.Revoke, snapshot, intent); !dec.Allowed {
		return dec
	}

	// 4. Emergency STOP 停止锁校验（急停与撤权本身例外）
	if dec := revoke.CheckStopActive(snapshot, intent); !dec.Allowed {
		return dec
	}

	// 4.5 Wave 3 能力证明扩展点（proof_kind / proof_bytes）：空保持既有路径零回归；非空则经注册表强验签，未知类型或验签失败一律 fail-closed
	if err := e.proofRegistry.VerifyEnvelope(snapshot, intent, e.now()); err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED
		}
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    code,
			Reason:       err.Error(),
			MatchedRules: []string{"proof.verify_failed"},
		}
	}

	// 5. 节点与 Agent 工具边界校验（独立隔离 envoy 禁调 gatekeeper 工具）
	var senderAgent *nervv1.Agent
	if snapshot.Agents != nil {
		if ag, ok := snapshot.Agents[intent.GetPrincipal().GetSubjectId()]; ok {
			senderAgent = ag
		}
	}
	if senderAgent != nil {
		if dec := acl.CheckEnvoyAndToolBoundary(senderAgent, intent.GetSubjectSubpath()); !dec.Allowed {
			return dec
		}
	}

	// 6. 出生锁定 trust_tier 跨主权污点准入拦截（cross_owner/external 禁入非 quarantined 会话）
	crossOwner := acl.IsCrossOwner(e.cfg.AuthorityOwnerID, intent.GetPrincipal(), "")
	if crossOwner && intent.GetTo() != "" && snapshot.Agents != nil {
		if targetAg, ok := snapshot.Agents[intent.GetTo()]; ok && targetAg != nil {
			if dec := acl.CheckTrustTierAdmission(targetAg, "cross_owner"); !dec.Allowed {
				return dec
			}
		}
	}

	// 7. 严禁直接提交已决 M2 控制事件绕过状态机裁决（防止 Agent 伪造 CardDecided/ProposalCommitted/NodeStateChanged 提权）
	if isDirectDecidedPolicyEvent(intent.GetPayloadType()) {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "禁止直接提交已决 M2 控制事件 " + intent.GetPayloadType() + " 绕过状态机裁决",
			MatchedRules: []string{"eval.forbid_smuggled_policy_event"},
		}
	}

	// 8. 主权动作与 Delegation 包络判定
	switch intent.GetPayloadType() {
	case "nerv.v1.CreateRoomRequest":
		var req nervv1.CreateRoomRequest
		if err := proto.Unmarshal(intent.GetPayload(), &req); err == nil && req.GetConfig() != nil {
			if hasCrossOwnerParticipants(req.GetConfig().GetParticipants(), intent.GetPrincipal().GetOwnerId()) {
				return spi.PolicyDecision{
					Allowed:          false,
					ErrorCode:        nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
					Reason:           "跨 Owner 建房/邀人（含两人 free_floor Room 直连预设）属于第 3 类主权动作，必须走双边多签物理签字",
					RequireCard:      true,
					RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
					MatchedRules:     []string{"sovereign.class3.cross_owner_room"},
				}
			}
		}
	case revoke.PayloadTypeGrantDelegationRequest:
		var req nervv1.GrantDelegationRequest
		if err := proto.Unmarshal(intent.GetPayload(), &req); err != nil {
			return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, Reason: err.Error()}
		}
		if err := presence.ValidateDelegation(snapshot, req.GetDelegation(), e.now()); err != nil {
			return spi.PolicyDecision{Allowed: false, ErrorCode: spi.ErrorCodeOf(err), Reason: err.Error(), MatchedRules: []string{"delegation.invalid"}}
		}
		return spi.PolicyDecision{
			Allowed:          false,
			ErrorCode:        nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
			Reason:           "签发或放宽节点级 Delegation 属于第 3 类主权动作，必须走人类物理签字",
			RequireCard:      true,
			RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
			MatchedRules:     []string{"sovereign.class3.delegation"},
		}
	case revoke.PayloadTypeUpdateNodeStateRequest:
		var req nervv1.UpdateNodeStateRequest
		if err := proto.Unmarshal(intent.GetPayload(), &req); err != nil {
			return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, Reason: err.Error()}
		}
		if req.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
			return spi.PolicyDecision{
				Allowed:          false,
				ErrorCode:        nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
				Reason:           "approve_node 属于第 1 类主权动作，必须走人类物理签字",
				RequireCard:      true,
				RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
				MatchedRules:     []string{"sovereign.class1.approve_node"},
			}
		}
	case "nerv.v1.StartSwarmRequest":
		// 若由 Agent / Operator 在无人在场状态下发起，必须落在已批准节点 Delegation 包络内
		if intent.GetPrincipal().GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT {
			var req nervv1.StartSwarmRequest
			if err := proto.Unmarshal(intent.GetPayload(), &req); err == nil {
				targetNode := intent.GetPrincipal().GetNodeId()
				dec := presence.CheckDelegationEnvelope(snapshot, presence.DelegationCheckRequest{
					OwnerID:      intent.GetPrincipal().GetOwnerId(),
					DelegationID: intent.GetPrincipal().GetDelegationId(),
					OriginNodeID: intent.GetPrincipal().GetNodeId(),
					TargetNodes:  nonEmptySlice(targetNode),
					ProjectID:    req.GetProjectId(),
					Action:       "swarm.create",
				}, e.now())
				if !dec.Allowed {
					return dec
				}
			}
		}
	}

	// 8. 联邦 / 跨主权出站 DLP 防外泄扫描（Layer A 不可卸载底线）
	trustMode := resolveStreamTrustMode(snapshot, intent)
	if len(intent.GetPayload()) > 0 && (crossOwner || trustMode == nervv1.TrustMode_TRUST_MODE_FEDERATED) {
		if res := e.scanner.ScanEgress(trustMode, crossOwner, intent.GetPayload()); res.Blocked {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_DLP_BLOCKED,
				Reason:       "Egress DLP 检测到敏感凭据或私钥外泄风险，已拦截发送",
				MatchedRules: []string{"dlp.egress_blocked"},
			}
		}
	}

	return spi.PolicyDecision{
		Allowed:      true,
		MatchedRules: []string{"eval.allow"},
	}
}

// Decide 在不可变快照上纯函数裁决控制或业务意图，输出待原子追加的已决事件或确定性拒绝。
func (e *Engine) Decide(snapshot *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	if snapshot == nil {
		return spi.DecideOutcome{
			Rejected:  true,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			Reason:    "PolicyStateSnapshot 不能为空",
		}
	}
	mergedFeatures := spi.MergeRequiredFeatures(intent.GetRequiredFeatures(), extractPayloadRequiredFeatures(intent))
	if dec := acl.CheckRequiredFeatures(e.cfg.SupportedFeatures, mergedFeatures); !dec.Allowed {
		return spi.DecideOutcome{Rejected: true, ErrorCode: dec.ErrorCode, Reason: dec.Reason}
	}
	if dec := acl.CheckPrincipalAndAuthority(snapshot, intent); !dec.Allowed {
		return spi.DecideOutcome{Rejected: true, ErrorCode: dec.ErrorCode, Reason: dec.Reason}
	}
	if dec := revoke.CheckPeerAdmission(e.cfg.Revoke, snapshot, intent); !dec.Allowed {
		return spi.DecideOutcome{Rejected: true, ErrorCode: dec.ErrorCode, Reason: dec.Reason}
	}
	if dec := revoke.CheckStopActive(snapshot, intent); !dec.Allowed {
		return spi.DecideOutcome{Rejected: true, ErrorCode: dec.ErrorCode, Reason: dec.Reason}
	}
	// Wave 3 能力证明扩展点（proof_kind / proof_bytes）：空零回归；非空强验签，未知类型或验签失败一律 fail-closed
	if err := e.proofRegistry.VerifyEnvelope(snapshot, intent, e.now()); err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED
		}
		return spi.DecideOutcome{Rejected: true, ErrorCode: code, Reason: err.Error()}
	}

	now := e.now()
	switch intent.GetPayloadType() {
	// 1. 审批卡与自由文本提问卡状态机（card.opened -> card.decided -> card.result / card.closed）
	case inbox.PayloadTypePrepareSignRequest:
		return inbox.DecidePrepareSignRequest(e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case inbox.PayloadTypeCardOpenedEvent:
		return inbox.DecideOpenCard(e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case inbox.PayloadTypeDecideCardRequest:
		// B-13 提案签署闭环：若 TCB 提交 DecideCard 的对象为某多签提案的 sovereign_signoff 卡且非拒绝，
		// 原子转为提案记签（并在达法定票数时同原子 READY->COMMITTED，同时将提案卡推进至 APPLIED）。
		var req nervv1.DecideCardRequest
		if proto.Unmarshal(intent.GetPayload(), &req) == nil && snapshot.Cards != nil {
			if card := snapshot.Cards[req.GetCardId()]; card != nil && card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF {
				if prop, ok := proposal.FindProposalForCard(snapshot, card); ok && !inbox.OptionIsDeny(nil, req.GetDecisionOptionId()) {
					return proposal.DecideSignProposalFromCard(e.cfg.Proposal, e.verifier, snapshot, intent, prop, &req, now)
				}
			}
		}
		return inbox.DecideCard(e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case inbox.PayloadTypeAnswerQuestionRequest:
		return inbox.DecideAnswerQuestion(snapshot, intent, now)
	case inbox.PayloadTypeCardResultReportedEvent:
		return inbox.DecideCardResult(snapshot, intent, now)
	case inbox.PayloadTypeCardClosedEvent:
		return inbox.DecideCardClosed(snapshot, intent)

	// 2. 4 类受治理资源统一多签状态机（绑独立 signer_set_rev，READY 原子自动提交，支持 G-25 撤回）
	case proposal.PayloadTypeProposeRequest:
		return proposal.DecidePropose(e.cfg.Proposal, e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case proposal.PayloadTypeSignProposalRequest:
		return proposal.DecideSignProposal(e.cfg.Proposal, e.verifier, snapshot, intent, now)
	case proposal.PayloadTypeWithdrawProposalRequest:
		return proposal.DecideWithdrawProposal(e.cfg.Proposal, snapshot, intent, now)

	// 3. 节点级 Delegation（禁自我提权、禁 temporary）
	case revoke.PayloadTypeGrantDelegationRequest:
		return revoke.DecideGrantDelegation(e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case revoke.PayloadTypeDelegationGrantedEvent:
		return revoke.DecideDelegationGranted(snapshot, intent, now)
	case revoke.PayloadTypeRevokeDelegationRequest:
		return revoke.DecideRevokeDelegation(snapshot, intent)

	// 4. 跨主体撤权提交线 ACTIVE(e) -> DENIED(e+1)
	case revoke.PayloadTypeRevokePeerRequest:
		return revoke.DecideRevokePeer(e.cfg.Revoke, snapshot, intent, now)
	case revoke.PayloadTypePeerCleanupPointReported:
		return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{proto.Clone(intent).(*nervv1.CanonicalEnvelope)}}

	// 5. 节点生命周期与 Emergency STOP
	case revoke.PayloadTypeUpdateNodeStateRequest:
		return revoke.DecideNodeStateChange(e.cfg.Inbox, e.verifier, snapshot, intent, now)
	case revoke.PayloadTypeEmergencyStopRequest:
		return revoke.DecideEmergencyStop(e.cfg.Revoke, snapshot, intent, now)

	// 6. 严禁直接向 Decide 偷渡已决控制事件绕过验签与多签（防同 UID Agent 提权）
	case inbox.PayloadTypeCardDecidedEvent,
		proposal.PayloadTypeProposalCreatedEvent,
		proposal.PayloadTypeProposalSignedEvent,
		proposal.PayloadTypeProposalCommittedEvent,
		proposal.PayloadTypeProposalClosedEvent,
		revoke.PayloadTypeDelegationRevokedEvent,
		revoke.PayloadTypePeerRevocationCommitted,
		revoke.PayloadTypeNodeStateChangedEvent,
		revoke.PayloadTypeEmergencyStopIssued:
		return spi.DecideOutcome{
			Rejected:  true,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:    "禁止直接提交已决控制事件 " + intent.GetPayloadType() + " 绕过 M2 状态机裁决",
		}

	// 7. 其他业务/协作意图：执行纯 Evaluate，通过则原样放行，需开卡则产出 CardOpenedEvent
	default:
		dec := e.Evaluate(snapshot, intent)
		if !dec.Allowed {
			if dec.RequireCard {
				ownerID := intent.GetPrincipal().GetOwnerId()
				cardEnv, _, err := inbox.BuildOpenCardEvent(
					e.cfg.Inbox, e.verifier, snapshot, intent,
					ownerID,
					nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
					nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER,
					intent.GetPayloadType(),
					intent.GetPayload(),
					0,
					0,
					nil,
					[]string{ownerID},
					intent.GetPrincipal().GetNodeId(),
					now,
				)
				if err != nil {
					return spi.DecideOutcome{Rejected: true, ErrorCode: spi.ErrorCodeOf(err), Reason: err.Error()}
				}
				return spi.DecideOutcome{
					Events:    []*nervv1.CanonicalEnvelope{cardEnv},
					ErrorCode: nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
					Reason:    dec.Reason,
				}
			}
			return spi.DecideOutcome{
				Rejected:  true,
				ErrorCode: dec.ErrorCode,
				Reason:    dec.Reason,
			}
		}
		return spi.DecideOutcome{
			Events: []*nervv1.CanonicalEnvelope{proto.Clone(intent).(*nervv1.CanonicalEnvelope)},
		}
	}
}

// Apply 将单条已决事件确定性折叠进深拷贝的新权威快照，绝不原地修改入参 snapshot，绝不触发副作用。
func (e *Engine) Apply(snapshot *spi.PolicyStateSnapshot, decidedEvent *nervv1.CanonicalEnvelope) (*spi.PolicyStateSnapshot, error) {
	if decidedEvent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "decidedEvent 不能为空")
	}
	next := CloneSnapshot(snapshot)

	switch decidedEvent.GetPayloadType() {
	case inbox.PayloadTypeCardOpenedEvent:
		var ev nervv1.CardOpenedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 CardOpenedEvent 失败: %v", err)
		}
		if err := inbox.ApplyCardOpened(next, &ev); err != nil {
			return nil, err
		}
	case inbox.PayloadTypeCardDecidedEvent:
		var ev nervv1.CardDecidedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 CardDecidedEvent 失败: %v", err)
		}
		if err := inbox.ApplyCardDecided(next, &ev); err != nil {
			return nil, err
		}
	case inbox.PayloadTypeCardResultReportedEvent:
		var ev nervv1.CardResultReportedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 CardResultReportedEvent 失败: %v", err)
		}
		if err := inbox.ApplyCardResultReported(next, &ev); err != nil {
			return nil, err
		}
	case inbox.PayloadTypeCardClosedEvent:
		var ev nervv1.CardClosedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 CardClosedEvent 失败: %v", err)
		}
		if err := inbox.ApplyCardClosed(next, &ev); err != nil {
			return nil, err
		}
	case proposal.PayloadTypeProposalCreatedEvent:
		var ev nervv1.ProposalCreatedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 ProposalCreatedEvent 失败: %v", err)
		}
		if err := proposal.ApplyProposalCreated(next, decidedEvent, &ev, e.verifier); err != nil {
			return nil, err
		}
	case proposal.PayloadTypeProposalSignedEvent:
		var ev nervv1.ProposalSignedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 ProposalSignedEvent 失败: %v", err)
		}
		if err := proposal.ApplyProposalSigned(next, &ev); err != nil {
			return nil, err
		}
	case proposal.PayloadTypeProposalCommittedEvent:
		var ev nervv1.ProposalCommittedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 ProposalCommittedEvent 失败: %v", err)
		}
		if err := proposal.ApplyProposalCommitted(next, &ev); err != nil {
			return nil, err
		}
	case proposal.PayloadTypeProposalClosedEvent:
		var ev nervv1.ProposalClosedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 ProposalClosedEvent 失败: %v", err)
		}
		if err := proposal.ApplyProposalClosed(next, &ev); err != nil {
			return nil, err
		}
	case revoke.PayloadTypeDelegationGrantedEvent:
		var ev nervv1.DelegationGrantedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 DelegationGrantedEvent 失败: %v", err)
		}
		if err := revoke.ApplyDelegationGranted(next, &ev); err != nil {
			return nil, err
		}
	case revoke.PayloadTypeDelegationRevokedEvent:
		var ev nervv1.DelegationRevokedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 DelegationRevokedEvent 失败: %v", err)
		}
		if err := revoke.ApplyDelegationRevoked(next, &ev); err != nil {
			return nil, err
		}
	case revoke.PayloadTypePeerRevocationCommitted:
		var ev nervv1.PeerRevocationCommittedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 PeerRevocationCommittedEvent 失败: %v", err)
		}
		if err := revoke.ApplyPeerRevocation(next, &ev); err != nil {
			return nil, err
		}
	case revoke.PayloadTypeNodeStateChangedEvent:
		var ev nervv1.NodeStateChangedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 NodeStateChangedEvent 失败: %v", err)
		}
		if err := revoke.ApplyNodeStateChanged(next, &ev); err != nil {
			return nil, err
		}
	case revoke.PayloadTypeEmergencyStopIssued:
		var ev nervv1.EmergencyStopIssuedEvent
		if err := proto.Unmarshal(decidedEvent.GetPayload(), &ev); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "解析 EmergencyStopIssuedEvent 失败: %v", err)
		}
		if err := revoke.ApplyEmergencyStop(next, &ev); err != nil {
			return nil, err
		}
	default:
		// 非 M2 领域事件（如 M3 协作消息）透传：仅更新外部已同步的 membership_rev（若递增）而不干扰 signer_set_rev
		if decidedEvent.GetMembershipRev() > next.MembershipRev {
			next.MembershipRev = decidedEvent.GetMembershipRev()
		}
	}

	return next, nil
}

// VerifyPresence 校验人类物理在场证明是否满足卡片声明下限与密码学绑定。
func (e *Engine) VerifyPresence(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) error {
	return e.verifier.VerifyPresence(card, proof, now)
}

// CloneSnapshot 对 PolicyStateSnapshot 执行完整深拷贝，确保纯状态机零共享可变引用。
func CloneSnapshot(s *spi.PolicyStateSnapshot) *spi.PolicyStateSnapshot {
	if s == nil {
		return &spi.PolicyStateSnapshot{
			PeerAuthEpochs: make(map[string]uint64),
			Nodes:          make(map[string]*nervv1.Node),
			Delegations:    make(map[string]*nervv1.Delegation),
			Cards:          make(map[string]*nervv1.PendingConfirmationCard),
			Proposals:      make(map[string]*nervv1.ProposalChange),
			Swarms:         make(map[string]*nervv1.Swarm),
			Agents:         make(map[string]*nervv1.Agent),
		}
	}
	out := &spi.PolicyStateSnapshot{
		AuthorityID:    s.AuthorityID,
		PolicyRev:      s.PolicyRev,
		GovernanceRev:  s.GovernanceRev,
		SignerSetRev:   s.SignerSetRev,
		MembershipRev:  s.MembershipRev,
		LocalTrustOnly: s.LocalTrustOnly,
		PeerAuthEpochs: make(map[string]uint64, len(s.PeerAuthEpochs)),
		Nodes:          make(map[string]*nervv1.Node, len(s.Nodes)),
		Delegations:    make(map[string]*nervv1.Delegation, len(s.Delegations)),
		Cards:          make(map[string]*nervv1.PendingConfirmationCard, len(s.Cards)),
		Proposals:      make(map[string]*nervv1.ProposalChange, len(s.Proposals)),
		Swarms:         make(map[string]*nervv1.Swarm, len(s.Swarms)),
		Agents:         make(map[string]*nervv1.Agent, len(s.Agents)),
	}
	for k, v := range s.PeerAuthEpochs {
		out.PeerAuthEpochs[k] = v
	}
	for k, v := range s.Nodes {
		if v != nil {
			out.Nodes[k] = proto.Clone(v).(*nervv1.Node)
		}
	}
	for k, v := range s.Delegations {
		if v != nil {
			out.Delegations[k] = proto.Clone(v).(*nervv1.Delegation)
		}
	}
	for k, v := range s.Cards {
		if v != nil {
			out.Cards[k] = proto.Clone(v).(*nervv1.PendingConfirmationCard)
		}
	}
	for k, v := range s.Proposals {
		if v != nil {
			out.Proposals[k] = proto.Clone(v).(*nervv1.ProposalChange)
		}
	}
	for k, v := range s.Swarms {
		if v != nil {
			out.Swarms[k] = proto.Clone(v).(*nervv1.Swarm)
		}
	}
	for k, v := range s.Agents {
		if v != nil {
			out.Agents[k] = proto.Clone(v).(*nervv1.Agent)
		}
	}
	return out
}

func resolveStreamTrustMode(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) nervv1.TrustMode {
	if snapshot != nil && snapshot.Swarms != nil && env.GetTargetStream() != nil &&
		env.GetTargetStream().GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
		if sw, ok := snapshot.Swarms[env.GetTargetStream().GetScopeId()]; ok && sw != nil && sw.GetTrustMode() != nervv1.TrustMode_TRUST_MODE_UNSPECIFIED {
			return sw.GetTrustMode()
		}
	}
	return nervv1.TrustMode_TRUST_MODE_OPEN
}

func nonEmptySlice(s string) []string {
	if s == "" {
		return nil
	}
	return []string{s}
}

func isDirectDecidedPolicyEvent(payloadType string) bool {
	switch payloadType {
	case inbox.PayloadTypeCardDecidedEvent,
		proposal.PayloadTypeProposalCreatedEvent,
		proposal.PayloadTypeProposalSignedEvent,
		proposal.PayloadTypeProposalCommittedEvent,
		proposal.PayloadTypeProposalClosedEvent,
		revoke.PayloadTypeDelegationRevokedEvent,
		revoke.PayloadTypePeerRevocationCommitted,
		revoke.PayloadTypeNodeStateChangedEvent,
		revoke.PayloadTypeEmergencyStopIssued:
		return true
	default:
		return false
	}
}

func hasCrossOwnerParticipants(participants []*nervv1.RoomParticipant, callerOwner string) bool {
	owners := make(map[string]struct{})
	if callerOwner != "" {
		owners[callerOwner] = struct{}{}
	}
	for _, p := range participants {
		if p != nil && p.GetPrincipal() != nil && p.GetPrincipal().GetOwnerId() != "" {
			owners[p.GetPrincipal().GetOwnerId()] = struct{}{}
		}
	}
	return len(owners) > 1
}

// extractPayloadRequiredFeatures 提取北向请求载荷中附带的 required_features（对齐 P1-14）。
func extractPayloadRequiredFeatures(env *nervv1.CanonicalEnvelope) []string {
	if env == nil || len(env.GetPayload()) == 0 {
		return nil
	}
	switch env.GetPayloadType() {
	case inbox.PayloadTypePrepareSignRequest:
		var r nervv1.PrepareSignRequestRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case inbox.PayloadTypeDecideCardRequest:
		var r nervv1.DecideCardRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case inbox.PayloadTypeAnswerQuestionRequest:
		var r nervv1.AnswerQuestionRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case proposal.PayloadTypeProposeRequest:
		var r nervv1.ProposeRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case proposal.PayloadTypeSignProposalRequest:
		var r nervv1.SignProposalRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case proposal.PayloadTypeWithdrawProposalRequest:
		var r nervv1.WithdrawProposalRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case revoke.PayloadTypeRevokePeerRequest:
		var r nervv1.RevokePeerRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case revoke.PayloadTypeEmergencyStopRequest:
		var r nervv1.EmergencyStopRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case revoke.PayloadTypeUpdateNodeStateRequest:
		var r nervv1.UpdateNodeStateRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case revoke.PayloadTypeGrantDelegationRequest:
		var r nervv1.GrantDelegationRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case revoke.PayloadTypeRevokeDelegationRequest:
		var r nervv1.RevokeDelegationRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case "nerv.v1.CreateRoomRequest":
		var r nervv1.CreateRoomRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	case "nerv.v1.StartSwarmRequest":
		var r nervv1.StartSwarmRequest
		if proto.Unmarshal(env.GetPayload(), &r) == nil {
			return r.GetRequiredFeatures()
		}
	}
	return nil
}
