// Package revoke 实现 M2 可证伪撤权提交线（ACTIVE(e) -> DENIED(e+1) -> CLEANUP_PENDING -> LOCAL_CLEANUP_VERIFIED）、
// 节点生命周期流转与 Emergency STOP 停止锁的零存储纯 Decide/Apply 状态机。
package revoke

import (
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy/inbox"
	"github.com/nerv-project/nerv/internal/policy/presence"
)

const (
	PayloadTypeRevokePeerRequest          = "nerv.v1.RevokePeerRequest"
	PayloadTypePeerRevocationCommitted    = "nerv.v1.PeerRevocationCommittedEvent"
	PayloadTypePeerCleanupPointReported   = "nerv.v1.PeerCleanupPointReportedEvent"
	PayloadTypeEmergencyStopRequest       = "nerv.v1.EmergencyStopRequest"
	PayloadTypeEmergencyStopIssued        = "nerv.v1.EmergencyStopIssuedEvent"
	PayloadTypeUpdateNodeStateRequest     = "nerv.v1.UpdateNodeStateRequest"
	PayloadTypeNodeStateChangedEvent      = "nerv.v1.NodeStateChangedEvent"
	PayloadTypeGrantDelegationRequest     = "nerv.v1.GrantDelegationRequest"
	PayloadTypeDelegationGrantedEvent     = "nerv.v1.DelegationGrantedEvent"
	PayloadTypeRevokeDelegationRequest    = "nerv.v1.RevokeDelegationRequest"
	PayloadTypeDelegationRevokedEvent     = "nerv.v1.DelegationRevokedEvent"
)

// DefaultCleanupComponents 列出 Doc 03 §3.5 规定的四路可重试并行撤权清理执行点。
func DefaultCleanupComponents() []string {
	return []string{"nats_account", "gateway_mtls", "virtual_key", "p2p_outbox"}
}

// Config 控制跨主体在线准入权威可用性与清理组件集合。
type Config struct {
	AuthorityOwnerID string
	// AuthorityOffline 为 true 时表示当前节点与权威点失联；跨主体新准入一律立即 fail-closed 拒绝，
	// 而同主权私域流量不受影响（freshness_staleness_bound 仅适用同主权 P2P）。
	AuthorityOffline      bool
	RequiredCleanupPoints []string
}

// CheckPeerAdmission 校验跨主体请求的 (authority, peer_owner) 分代 auth_epoch 与在线权威门禁。
// 撤销 Bob 仅推进 PeerAuthEpochs["bob"]，绝不误伤同主权私域或合作者 Carol。
func CheckPeerAdmission(cfg Config, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	if snapshot == nil || env == nil || env.GetPrincipal() == nil {
		return spi.PolicyDecision{Allowed: true}
	}
	peerOwner := env.GetPrincipal().GetOwnerId()
	isCrossOwner := (cfg.AuthorityOwnerID != "" && peerOwner != cfg.AuthorityOwnerID) ||
		(env.GetPrincipal().GetIssuer() != "" && snapshot.AuthorityID != "" && env.GetPrincipal().GetIssuer() != snapshot.AuthorityID)

	// 仅跟踪跨主体对端；同主权私域流量绝不受跨主体撤权或离线门禁波及
	if !isCrossOwner {
		if snapshot.PeerAuthEpochs != nil {
			if epoch, tracked := snapshot.PeerAuthEpochs[peerOwner]; tracked && env.GetAuthEpoch() < epoch {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
					Reason:       fmt.Sprintf("主体 %q 的 auth_epoch=%d 落后于当前撤权配对代 %d", peerOwner, env.GetAuthEpoch(), epoch),
					MatchedRules: []string{"revoke.auth_epoch_stale"},
				}
			}
		}
		return spi.PolicyDecision{Allowed: true}
	}

	// 跨主体新准入铁律：权威点不可达一律立即失败关闭拒绝（绝不适用离线宽限）
	if cfg.AuthorityOffline {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "跨主体新准入必须在线经权威点核验，当前权威不可达，已失败关闭拒绝",
			MatchedRules: []string{"revoke.cross_owner_offline_fail_closed"},
		}
	}

	if snapshot.PeerAuthEpochs != nil {
		if currentEpoch, tracked := snapshot.PeerAuthEpochs[peerOwner]; tracked {
			if env.GetAuthEpoch() < currentEpoch {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
					Reason:       fmt.Sprintf("跨主体 %q 携带旧代 auth_epoch=%d（当前已推进至 %d），拒绝新准入", peerOwner, env.GetAuthEpoch(), currentEpoch),
					MatchedRules: []string{"revoke.peer_auth_epoch_stale"},
				}
			}
			if env.GetAuthEpoch() > currentEpoch {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
					Reason:       fmt.Sprintf("跨主体 %q 携带未签发的未来 auth_epoch=%d（当前权威代 %d）", peerOwner, env.GetAuthEpoch(), currentEpoch),
					MatchedRules: []string{"revoke.peer_auth_epoch_future"},
				}
			}
		}
	}
	return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"revoke.peer_admission_ok"}}
}

// DecideRevokePeer 裁决撤权提交线请求：原子产出 ACTIVE(e) -> DENIED(e+1) 提交事件，并按旧代作废该对端的 OPEN 卡片。
func DecideRevokePeer(cfg Config, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var req nervv1.RevokePeerRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 RevokePeerRequest 失败: "+err.Error())
	}
	if req.GetPeerOwnerId() == "" {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "RevokePeerRequest 缺少 peer_owner_id")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	// 严禁外部/非主权主体越权发起撤权
	if cfg.AuthorityOwnerID != "" && env.GetPrincipal().GetOwnerId() != cfg.AuthorityOwnerID {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅权威主权者可发起 RevokePeer")
	}

	var currentEpoch uint64
	if snapshot.PeerAuthEpochs != nil {
		currentEpoch = snapshot.PeerAuthEpochs[req.GetPeerOwnerId()]
	}
	if req.GetExpectedAuthEpoch() != 0 && currentEpoch != 0 && req.GetExpectedAuthEpoch() != currentEpoch {
		return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, fmt.Sprintf("撤权代次失配：期望 %d，当前 %d", req.GetExpectedAuthEpoch(), currentEpoch))
	}
	prevEpoch := currentEpoch
	if prevEpoch == 0 {
		prevEpoch = req.GetExpectedAuthEpoch()
	}
	deniedEpoch := prevEpoch + 1

	revEv := &nervv1.PeerRevocationCommittedEvent{
		AuthorityId:       snapshot.AuthorityID,
		PeerOwnerId:       req.GetPeerOwnerId(),
		PreviousAuthEpoch: prevEpoch,
		DeniedAuthEpoch:   deniedEpoch,
		Reason:            req.GetReason(),
		CommittedAt:       timestamppb.New(now),
	}
	revEnv, err := inbox.WrapPolicyEvent(env, "ctl.peer.revoked", PayloadTypePeerRevocationCommitted, revEv)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	// P1-15 单事件原子约束：撤权提交点与旧代 OPEN 卡片作废在 ApplyPeerRevocation 中单事件原子折叠，杜绝多事件半提交。
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{revEnv}}
}

// ApplyPeerRevocation 将 ACTIVE(e) -> DENIED(e+1) 提交事件折叠进新快照，并同原子作废该对端旧代上的 OPEN 卡片。
func ApplyPeerRevocation(next *spi.PolicyStateSnapshot, ev *nervv1.PeerRevocationCommittedEvent) error {
	if ev.GetPeerOwnerId() == "" || ev.GetDeniedAuthEpoch() == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PeerRevocationCommittedEvent 缺少 peer_owner_id 或 denied_auth_epoch")
	}
	if ev.GetDeniedAuthEpoch() <= ev.GetPreviousAuthEpoch() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "denied_auth_epoch 必须严格大于 previous_auth_epoch")
	}
	if next.PeerAuthEpochs == nil {
		next.PeerAuthEpochs = make(map[string]uint64)
	}
	if cur := next.PeerAuthEpochs[ev.GetPeerOwnerId()]; ev.GetDeniedAuthEpoch() <= cur {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "auth_epoch 必须单调递增")
	}
	next.PeerAuthEpochs[ev.GetPeerOwnerId()] = ev.GetDeniedAuthEpoch()
	// 同原子作废该被撤权对端在旧代上的 OPEN 确认卡
	for _, c := range next.Cards {
		if c == nil || c.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		involvesPeer := c.GetOwnerId() == ev.GetPeerOwnerId() || slices.Contains(c.GetRequiredSigners(), ev.GetPeerOwnerId())
		if involvesPeer && c.GetPairingEpoch() <= ev.GetPreviousAuthEpoch() {
			c.State = nervv1.CardState_CARD_STATE_CANCELLED
			c.CardRev++
		}
	}
	next.PolicyRev++
	return nil
}

// FoldRevocationStatus 纯函数折叠撤权提交事件与逐点清理回执，产出可审计的 RevocationStatus。
// 未确认全部必需执行点前绝不标记 LOCAL_CLEANUP_VERIFIED。
func FoldRevocationStatus(authorityID, peerOwnerID string, requiredComponents []string, events []*nervv1.CanonicalEnvelope) *nervv1.RevocationStatus {
	if len(requiredComponents) == 0 {
		requiredComponents = DefaultCleanupComponents()
	}
	status := &nervv1.RevocationStatus{
		AuthorityId: authorityID,
		PeerOwnerId: peerOwnerID,
		Phase:       nervv1.RevocationPhase_REVOCATION_PHASE_ACTIVE,
	}

	confirmedByComp := make(map[string]bool)
	receiptByComp := make(map[string]*nervv1.CleanupPointReceipt)

	for _, env := range events {
		if env == nil {
			continue
		}
		switch env.GetPayloadType() {
		case PayloadTypePeerRevocationCommitted:
			var ev nervv1.PeerRevocationCommittedEvent
			if proto.Unmarshal(env.GetPayload(), &ev) != nil || ev.GetPeerOwnerId() != peerOwnerID {
				continue
			}
			if ev.GetDeniedAuthEpoch() >= status.AuthEpoch {
				status.AuthEpoch = ev.GetDeniedAuthEpoch()
				status.Phase = nervv1.RevocationPhase_REVOCATION_PHASE_DENIED
				status.AccessClosed = true
				status.CommittedAt = ev.GetCommittedAt()
				status.HistoryAvailableThrough = env.GetRef()
				clear(confirmedByComp)
				clear(receiptByComp)
			}
		case PayloadTypePeerCleanupPointReported:
			var ev nervv1.PeerCleanupPointReportedEvent
			if proto.Unmarshal(env.GetPayload(), &ev) != nil || ev.GetPeerOwnerId() != peerOwnerID || ev.GetAuthEpoch() != status.AuthEpoch {
				continue
			}
			receiptByComp[ev.GetComponent()] = &nervv1.CleanupPointReceipt{
				PeerOwnerId:   ev.GetPeerOwnerId(),
				AuthEpoch:     ev.GetAuthEpoch(),
				Component:     ev.GetComponent(),
				ObservedState: ev.GetObservedState(),
				Confirmed:     ev.GetConfirmed(),
				ReportedAt:    ev.GetReportedAt(),
				ErrorMessage:  ev.GetErrorMessage(),
			}
			confirmedByComp[ev.GetComponent()] = ev.GetConfirmed()
		}
	}

	if status.Phase == nervv1.RevocationPhase_REVOCATION_PHASE_ACTIVE {
		return status
	}

	var receipts []*nervv1.CleanupPointReceipt
	var unconfirmed uint32
	for _, comp := range requiredComponents {
		if r, ok := receiptByComp[comp]; ok {
			receipts = append(receipts, r)
			if !r.GetConfirmed() {
				unconfirmed++
			}
		} else {
			unconfirmed++
			receipts = append(receipts, &nervv1.CleanupPointReceipt{
				PeerOwnerId:   peerOwnerID,
				AuthEpoch:     status.AuthEpoch,
				Component:     comp,
				ObservedState: "UNCONFIRMED",
				Confirmed:     false,
			})
		}
	}
	status.CleanupReceipts = receipts
	status.UnconfirmedEndpoints = unconfirmed
	if unconfirmed == 0 && len(requiredComponents) > 0 {
		status.Phase = nervv1.RevocationPhase_REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED
	} else if len(receiptByComp) > 0 {
		status.Phase = nervv1.RevocationPhase_REVOCATION_PHASE_CLEANUP_PENDING
	}
	return status
}

// DecideEmergencyStop 裁决 Emergency STOP 控制意图：仅目标归属 Owner 可急停（绕过签字与避让锁，立即可控）。
func DecideEmergencyStop(cfg Config, snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var req nervv1.EmergencyStopRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 EmergencyStopRequest 失败: "+err.Error())
	}
	hasSpecific := req.GetNodeId() != "" || req.GetSwarmId() != "" || req.GetAgentId() != ""
	if req.GetAllOwnedNodes() && hasSpecific {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStopRequest 中 all_owned_nodes 与 node_id / swarm_id / agent_id 互斥")
	}
	if !req.GetAllOwnedNodes() && !hasSpecific {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStopRequest 必须至少指定 node_id / swarm_id / agent_id / all_owned_nodes 之一")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	callerOwner := env.GetPrincipal().GetOwnerId()
	// 严格 Owner 路由：禁止跨主权急停他人机器或 Agent
	if req.GetNodeId() != "" && snapshot.Nodes != nil {
		if node, ok := snapshot.Nodes[req.GetNodeId()]; ok && node.GetOwnerId() != "" && node.GetOwnerId() != callerOwner && node.GetResourceOwner() != callerOwner {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 对他人节点发起 Emergency STOP")
		}
	}
	if req.GetAgentId() != "" && snapshot.Agents != nil {
		if ag, ok := snapshot.Agents[req.GetAgentId()]; ok && ag.GetOwnerId() != "" && ag.GetOwnerId() != callerOwner {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 对他人 Agent 发起 Emergency STOP")
		}
	}
	if req.GetSwarmId() != "" && cfg.AuthorityOwnerID != "" && callerOwner != cfg.AuthorityOwnerID {
		// 若快照中该 Swarm 下的 Agent 均不属于 callerOwner，拒绝越权停止
		ownsAny := false
		for _, ag := range snapshot.Agents {
			if ag != nil && ag.GetSwarmId() == req.GetSwarmId() && ag.GetOwnerId() == callerOwner {
				ownsAny = true
				break
			}
		}
		if !ownsAny {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权对非己方归属的 Swarm 发起 Emergency STOP")
		}
	}

	var maxStopEpoch uint64
	for _, ag := range snapshot.Agents {
		if ag != nil && ag.GetStopEpoch() > maxStopEpoch {
			maxStopEpoch = ag.GetStopEpoch()
		}
	}
	ev := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:     maxStopEpoch + 1,
		TargetNodeId:  req.GetNodeId(),
		TargetSwarmId: req.GetSwarmId(),
		TargetAgentId: req.GetAgentId(),
		IssuedBy:      env.GetPrincipal().GetSubjectId(),
		Reason:        req.GetReason(),
		IssuedAt:      timestamppb.New(now),
	}
	outEnv, err := inbox.WrapPolicyEvent(env, "ctl.emergency_stop", PayloadTypeEmergencyStopIssued, ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// ApplyEmergencyStop 将 EmergencyStopIssuedEvent 折叠至新快照，封锁受影响节点/蜂群/Agent 后续越权提交。
func ApplyEmergencyStop(next *spi.PolicyStateSnapshot, ev *nervv1.EmergencyStopIssuedEvent) error {
	if ev.GetStopEpoch() == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStopIssuedEvent.stop_epoch 必须 >= 1")
	}
	for _, ag := range next.Agents {
		if ag == nil {
			continue
		}
		matched := (ev.GetTargetAgentId() != "" && ag.GetAgentId() == ev.GetTargetAgentId()) ||
			(ev.GetTargetSwarmId() != "" && ag.GetSwarmId() == ev.GetTargetSwarmId()) ||
			(ev.GetTargetNodeId() != "" && ag.GetNodeId() == ev.GetTargetNodeId())
		if matched {
			if ev.GetStopEpoch() > ag.StopEpoch {
				ag.StopEpoch = ev.GetStopEpoch()
			}
			ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED
			ag.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			ag.BlockedReason = "stop_locked"
		}
	}
	// 若节点级 STOP 且节点在册，同步置节点为离线/受限态以拦截后续新派发
	if ev.GetTargetNodeId() != "" && next.Nodes != nil {
		if node, ok := next.Nodes[ev.GetTargetNodeId()]; ok && node != nil {
			if ev.GetStopEpoch() > node.NodeStateEpoch {
				node.NodeStateEpoch = ev.GetStopEpoch()
			}
			if node.State == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
				node.State = nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED
			}
		}
	}
	return nil
}

// CheckStopActive 检查意图发起主体或目标作用域是否命中 Emergency STOP 停止锁。
// 急停与撤权本身永不被停止锁拦截。
func CheckStopActive(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	if snapshot == nil || env == nil {
		return spi.PolicyDecision{Allowed: true}
	}
	switch env.GetPayloadType() {
	case PayloadTypeEmergencyStopRequest, PayloadTypeEmergencyStopIssued, PayloadTypeRevokePeerRequest, PayloadTypePeerRevocationCommitted:
		return spi.PolicyDecision{Allowed: true}
	}
	p := env.GetPrincipal()
	if p == nil {
		return spi.PolicyDecision{Allowed: true}
	}
	// 1. 核查发起 Agent 是否已落 stop_locked
	if snapshot.Agents != nil {
		for _, ag := range snapshot.Agents {
			if ag == nil || ag.GetStopEpoch() == 0 || ag.GetBlockedReason() != "stop_locked" {
				continue
			}
			if (p.GetInstanceId() != "" && ag.GetInstanceId() == p.GetInstanceId()) ||
				(p.GetSubjectId() != "" && ag.GetAgentId() == p.GetSubjectId()) {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
					Reason:       fmt.Sprintf("Agent %q 已命中 Emergency STOP 停止锁（stop_epoch=%d），拒绝后续提交", ag.GetAgentId(), ag.GetStopEpoch()),
					MatchedRules: []string{"stop.agent_locked"},
				}
			}
		}
	}
	// 2. 核查 ControlAgentRequest 是否试图操作已落 stop_locked 的 Agent（仅允许停止/清理类动作）
	if env.GetPayloadType() == "nerv.v1.ControlAgentRequest" && snapshot.Agents != nil {
		var req nervv1.ControlAgentRequest
		if proto.Unmarshal(env.GetPayload(), &req) == nil && req.GetAgentId() != "" {
			if ag, ok := snapshot.Agents[req.GetAgentId()]; ok && ag != nil && ag.GetStopEpoch() > 0 && ag.GetBlockedReason() == "stop_locked" {
				switch req.GetAction() {
				case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN,
					nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
					nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
					nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH:
				default:
					return spi.PolicyDecision{
						Allowed:      false,
						ErrorCode:    nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
						Reason:       fmt.Sprintf("目标 Agent %q 处于 Emergency STOP 停止锁（stop_epoch=%d），拒绝 %s", ag.GetAgentId(), ag.GetStopEpoch(), req.GetAction().String()),
						MatchedRules: []string{"stop.target_agent_locked"},
					}
				}
			}
		}
	}
	// 3. 核查来自隔离/停止节点的 Agent 或 Node 写操作
	if (p.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT || p.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_NODE) &&
		p.GetNodeId() != "" && snapshot.Nodes != nil {
		if node, ok := snapshot.Nodes[p.GetNodeId()]; ok &&
			(node.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED ||
				node.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED) {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
				Reason:       fmt.Sprintf("节点 %q 已处于 %s 状态，拒绝继续提交", p.GetNodeId(), node.GetState().String()),
				MatchedRules: []string{"stop.node_quarantined"},
			}
		}
	}
	return spi.PolicyDecision{Allowed: true}
}

// DecideNodeStateChange 裁决节点生命周期变更：
// PENDING->ACTIVE 或变更 allowed_swarms 属第 1 类主权动作，必须开卡经人类物理签字；
// 收紧权力（QUARANTINED / REVOKED）允许归属 Owner 直接执行。
func DecideNodeStateChange(
	inboxCfg inbox.Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	env *nervv1.CanonicalEnvelope,
	now time.Time,
) spi.DecideOutcome {
	var req nervv1.UpdateNodeStateRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 UpdateNodeStateRequest 失败: "+err.Error())
	}
	if req.GetNodeId() == "" || req.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_UNSPECIFIED {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateNodeStateRequest 缺少 node_id 或 target_state")
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}

	var node *nervv1.Node
	if snapshot.Nodes != nil {
		node = snapshot.Nodes[req.GetNodeId()]
	}
	ownerID := env.GetPrincipal().GetOwnerId()
	if node != nil {
		if node.GetOwnerId() != "" && node.GetOwnerId() != ownerID && node.GetResourceOwner() != ownerID {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 变更他人节点状态")
		}
		if req.GetExpectedNodeStateEpoch() != 0 && req.GetExpectedNodeStateEpoch() != node.GetNodeStateEpoch() {
			return reject(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "node_state_epoch 冲突")
		}
	}

	// 收紧操作（隔离/吊销）：允许归属人类 Owner 立即落地
	if req.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED ||
		req.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED {
		if env.GetPrincipal().GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
			return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅人类 Owner 可隔离或吊销物理节点")
		}
		prevState := nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_UNSPECIFIED
		var nextEpoch uint64 = 1
		if node != nil {
			prevState = node.GetState()
			nextEpoch = node.GetNodeStateEpoch() + 1
		}
		ev := &nervv1.NodeStateChangedEvent{
			NodeId:         req.GetNodeId(),
			PreviousState:  prevState,
			NewState:       req.GetTargetState(),
			NodeStateEpoch: nextEpoch,
			AllowedSwarms:  req.GetAllowedSwarms(),
			ResourceOwner:  req.GetResourceOwner(),
			BillingPayer:   req.GetBillingPayer(),
		}
		outEnv, err := inbox.WrapPolicyEvent(env, "ctl.node.state_changed", PayloadTypeNodeStateChangedEvent, ev)
		if err != nil {
			return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
		}
		return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
	}

	// 第 1 类主权动作（approve_node -> ACTIVE）：必须生成 sovereign_signoff 卡片，严禁直通生效
	var resRev uint64
	if node != nil {
		resRev = node.GetNodeStateEpoch()
	}
	typedBytes, _ := proto.Marshal(&req)
	cardEnv, _, err := inbox.BuildOpenCardEvent(
		inboxCfg, verifier, snapshot, env,
		ownerID,
		nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_APPROVE_NODE,
		"approve_node",
		typedBytes,
		resRev,
		0,
		nil,
		[]string{ownerID},
		req.GetNodeId(),
		now,
	)
	if err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	return spi.DecideOutcome{
		Events:    []*nervv1.CanonicalEnvelope{cardEnv},
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
		Reason:    "approve_node 属于第 1 类主权动作，已生成待人类物理签字卡片",
	}
}

// ApplyNodeStateChanged 折叠节点状态变迁事件。
func ApplyNodeStateChanged(next *spi.PolicyStateSnapshot, ev *nervv1.NodeStateChangedEvent) error {
	if ev.GetNodeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NodeStateChangedEvent 缺少 node_id")
	}
	if next.Nodes == nil {
		next.Nodes = make(map[string]*nervv1.Node)
	}
	node, ok := next.Nodes[ev.GetNodeId()]
	if !ok || node == nil {
		node = &nervv1.Node{NodeId: ev.GetNodeId()}
		next.Nodes[ev.GetNodeId()] = node
	}
	node.State = ev.GetNewState()
	if ev.GetNodeStateEpoch() > node.NodeStateEpoch {
		node.NodeStateEpoch = ev.GetNodeStateEpoch()
	}
	if len(ev.GetAllowedSwarms()) > 0 {
		node.AllowedSwarms = append([]string(nil), ev.GetAllowedSwarms()...)
	}
	if ev.GetResourceOwner() != "" {
		node.ResourceOwner = ev.GetResourceOwner()
	}
	if ev.GetBillingPayer() != "" {
		node.BillingPayer = ev.GetBillingPayer()
	}
	next.PolicyRev++
	return nil
}

// DecideGrantDelegation 裁决节点级委托签发/放宽意图：
// 先硬校验全部安全不变量（禁 temporary、禁 delegable、必含 effective_plan_digest 与 expires_at），
// 合规请求强制走第 3 类主权签字开卡，绝不允许 Agent 或旧 Delegation 自我提权直通生效。
func DecideGrantDelegation(
	inboxCfg inbox.Config,
	verifier *presence.Verifier,
	snapshot *spi.PolicyStateSnapshot,
	env *nervv1.CanonicalEnvelope,
	now time.Time,
) spi.DecideOutcome {
	var req nervv1.GrantDelegationRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 GrantDelegationRequest 失败: "+err.Error())
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	d := req.GetDelegation()
	if err := presence.ValidateDelegation(snapshot, d, now); err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	if d.GetOwnerId() != env.GetPrincipal().GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 签发或申请他人 Delegation")
	}

	typedBytes, _ := proto.Marshal(d)
	cardEnv, _, err := inbox.BuildOpenCardEvent(
		inboxCfg, verifier, snapshot, env,
		d.GetOwnerId(),
		nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER,
		"grant_delegation",
		typedBytes,
		d.GetDelegationRev(),
		0,
		nil,
		[]string{d.GetOwnerId()},
		"",
		now,
	)
	if err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	return spi.DecideOutcome{
		Events:    []*nervv1.CanonicalEnvelope{cardEnv},
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
		Reason:    "签发/放宽节点级 Delegation 属于第 3 类主权动作，已生成待人类物理签字卡片",
	}
}

// DecideDelegationGranted 仅在绑定已决主权签字卡后准予落盘 DelegationGrantedEvent（堵死自我提权旁路）。
func DecideDelegationGranted(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) spi.DecideOutcome {
	var ev nervv1.DelegationGrantedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 DelegationGrantedEvent 失败: "+err.Error())
	}
	if err := presence.ValidateDelegation(snapshot, ev.GetDelegation(), now); err != nil {
		return reject(spi.ErrorCodeOf(err), err.Error())
	}
	if ev.GetApprovalCardId() == "" || snapshot.Cards == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED, "DelegationGrantedEvent 必须绑定已决主权签字卡 approval_card_id")
	}
	card, ok := snapshot.Cards[ev.GetApprovalCardId()]
	if !ok || card == nil || (card.GetState() != nervv1.CardState_CARD_STATE_DECIDED && card.GetState() != nervv1.CardState_CARD_STATE_APPLIED) {
		return reject(nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED, "引用的签字卡未获人类物理签字确认，禁止自我提权生效 Delegation")
	}
	if card.GetOwnerId() != ev.GetDelegation().GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签字卡主权者与 Delegation.owner_id 不一致")
	}
	outEnv, err := inbox.WrapPolicyEvent(env, "ctl.delegation.granted", PayloadTypeDelegationGrantedEvent, &ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// DecideRevokeDelegation 允许归属 Owner 立即撤销已签发的 Delegation（收紧权力无需排队签字）。
func DecideRevokeDelegation(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	var req nervv1.RevokeDelegationRequest
	if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 RevokeDelegationRequest 失败: "+err.Error())
	}
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return reject(spi.ErrorCodeOf(err), err.Error())
		}
	}
	if snapshot.Delegations == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Delegation 不存在: "+req.GetDelegationId())
	}
	d, ok := snapshot.Delegations[req.GetDelegationId()]
	if !ok || d == nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Delegation 不存在: "+req.GetDelegationId())
	}
	if d.GetOwnerId() != env.GetPrincipal().GetOwnerId() {
		return reject(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 撤销他人 Delegation")
	}
	ev := &nervv1.DelegationRevokedEvent{
		DelegationId: req.GetDelegationId(),
		OwnerId:      d.GetOwnerId(),
		Reason:       req.GetReason(),
	}
	outEnv, err := inbox.WrapPolicyEvent(env, "ctl.delegation.revoked", PayloadTypeDelegationRevokedEvent, ev)
	if err != nil {
		return reject(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error())
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{outEnv}}
}

// ApplyDelegationGranted 折叠委托签发事件。
func ApplyDelegationGranted(next *spi.PolicyStateSnapshot, ev *nervv1.DelegationGrantedEvent) error {
	if ev.GetDelegation() == nil || ev.GetDelegation().GetDelegationId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DelegationGrantedEvent 缺少 delegation")
	}
	if next.Delegations == nil {
		next.Delegations = make(map[string]*nervv1.Delegation)
	}
	next.Delegations[ev.GetDelegation().GetDelegationId()] = proto.Clone(ev.GetDelegation()).(*nervv1.Delegation)
	next.PolicyRev++
	return nil
}

// ApplyDelegationRevoked 折叠委托撤销事件。
func ApplyDelegationRevoked(next *spi.PolicyStateSnapshot, ev *nervv1.DelegationRevokedEvent) error {
	if ev.GetDelegationId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DelegationRevokedEvent 缺少 delegation_id")
	}
	if next.Delegations != nil {
		delete(next.Delegations, ev.GetDelegationId())
	}
	next.PolicyRev++
	return nil
}

func reject(code nervv1.ErrorCode, reason string) spi.DecideOutcome {
	return spi.DecideOutcome{
		Rejected:  true,
		ErrorCode: code,
		Reason:    reason,
	}
}
