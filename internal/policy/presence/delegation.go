package presence

import (
	"crypto/sha256"
	"crypto/subtle"
	"slices"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// DelegationCheckRequest 描述一次待核验的无人在场调度意图参数。
type DelegationCheckRequest struct {
	OwnerID             string
	DelegationID        string
	OriginNodeID        string
	TargetNodes         []string
	RepoID              string
	RepoConfigDigest    string
	ProfileDigest       string
	EffectivePlanDigest []byte
	BillingPayer        string
	ProjectID           string
	Action              string
	RequestedAgents     uint32
	EstimatedCostMicros int64
	WakeupsInWindow     uint32
}

// IsTemporaryNode 判断节点是否属于临时云沙箱（严禁列入 Delegation.origin_nodes[] 或借用常驻委托）。
func IsTemporaryNode(node *nervv1.Node) bool {
	if node == nil {
		return false
	}
	if node.GetTrack() == nervv1.NodeTrack_NODE_TRACK_TEMPORARY {
		return true
	}
	if node.GetBeacon() != nil && node.GetBeacon().GetTemporary() {
		return true
	}
	return false
}

// ValidateDelegation 校验拟签发或生效的节点级无人在场 Delegation 全部安全不变量。
func ValidateDelegation(snapshot *spi.PolicyStateSnapshot, d *nervv1.Delegation, now time.Time) error {
	if d == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 不能为空")
	}
	if d.GetDelegationId() == "" || d.GetOwnerId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 缺少 delegation_id 或 owner_id")
	}
	if d.GetDelegable() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 硬编码不可转授（delegable 必须为 false）")
	}
	if d.GetExpiresAt() == nil || !d.GetExpiresAt().AsTime().After(now) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 必须指定未过期的 expires_at（禁止永不过期）")
	}
	if len(d.GetOriginNodes()) == 0 || len(d.GetTargetNodes()) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 必须显式拆分并填写非空的 origin_nodes[] 与 target_nodes[]")
	}
	if len(d.GetEffectivePlanDigest()) != sha256.Size {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 必须绑定 32 字节冻结计划摘要 effective_plan_digest")
	}
	if d.GetBillingPayer() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 必须显式绑定 billing_payer")
	}
	if len(d.GetActions()) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "delegation 必须限定允许的 actions[] 集合")
	}

	// 严禁任何 temporary 节点列入 origin_nodes[]，且来源节点必须归属同一主权者并处于 ACTIVE
	for _, nodeID := range d.GetOriginNodes() {
		if nodeID == "" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "origin_nodes 不得包含空节点 ID")
		}
		if snapshot != nil && snapshot.Nodes != nil {
			if node, ok := snapshot.Nodes[nodeID]; ok {
				if IsTemporaryNode(node) {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "temporary 节点 %q 严禁列入 Delegation.origin_nodes[]", nodeID)
				}
				if node.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "来源节点 %q 非 ACTIVE 状态（当前 %s），不可作为委托来源", nodeID, node.GetState().String())
				}
				if node.GetOwnerId() != "" && node.GetOwnerId() != d.GetOwnerId() {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "来源节点 %q 归属 %q 与委托主权者 %q 不一致", nodeID, node.GetOwnerId(), d.GetOwnerId())
				}
			}
		}
	}

	// 核验目标节点：须处于 ACTIVE，且共享节点须核验 resource_owner 授权边界
	for _, nodeID := range d.GetTargetNodes() {
		if nodeID == "" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "target_nodes 不得包含空节点 ID")
		}
		if snapshot != nil && snapshot.Nodes != nil {
			if node, ok := snapshot.Nodes[nodeID]; ok {
				if node.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "目标节点 %q 非 ACTIVE 状态（当前 %s）", nodeID, node.GetState().String())
				}
				if node.GetTrack() == nervv1.NodeTrack_NODE_TRACK_TAGGED && (node.GetResourceOwner() == "" || node.GetBillingPayer() == "") {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "共享节点 %q 未登记 resource_owner 或 billing_payer", nodeID)
				}
			}
		}
	}

	return nil
}

// CheckDelegationEnvelope 在不可变权威快照上核验无人在场调度是否完全落在已批准 Delegation 包络内。
// temporary 节点试图发起或借用委托会被硬拒绝；其他越界情况降级为待人类签字（RequireCard=true）。
func CheckDelegationEnvelope(snapshot *spi.PolicyStateSnapshot, req DelegationCheckRequest, now time.Time) spi.PolicyDecision {
	if snapshot == nil {
		return spi.PolicyDecision{
			Allowed:   false,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:    "缺少权威策略快照",
		}
	}

	// 硬铁律：temporary 节点绝不得发起委托或借用常驻节点 Delegation
	if req.OriginNodeID != "" && snapshot.Nodes != nil {
		if originNode, ok := snapshot.Nodes[req.OriginNodeID]; ok {
			if IsTemporaryNode(originNode) {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
					Reason:       "temporary 节点严禁发起或借用常驻 Delegation",
					MatchedRules: []string{"delegation.ban_temporary_origin"},
				}
			}
			if originNode.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
					Reason:       "来源节点未处于 ACTIVE 状态，拒绝无人在场调度",
					MatchedRules: []string{"delegation.origin_not_active"},
				}
			}
		}
	}

	requireSignoff := func(rule, reason string) spi.PolicyDecision {
		return spi.PolicyDecision{
			Allowed:          false,
			ErrorCode:        nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED,
			Reason:           reason,
			RequireCard:      true,
			RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
			MatchedRules:     []string{rule},
		}
	}

	if req.DelegationID == "" || snapshot.Delegations == nil {
		return requireSignoff("delegation.missing", "未绑定已批准节点级 Delegation，须经人类物理签字确认")
	}
	d, ok := snapshot.Delegations[req.DelegationID]
	if !ok || d == nil {
		return requireSignoff("delegation.not_found", "指定 Delegation 不存在或已撤销，须经人类物理签字确认")
	}
	if d.GetOwnerId() != req.OwnerID {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "禁止跨主权借用他人 Delegation",
			MatchedRules: []string{"delegation.owner_mismatch"},
		}
	}
	if d.GetDelegable() {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION,
			Reason:       "非法可转授 Delegation 已被拦截",
			MatchedRules: []string{"delegation.non_delegable"},
		}
	}
	if d.GetExpiresAt() == nil || now.After(d.GetExpiresAt().AsTime()) {
		return requireSignoff("delegation.expired", "Delegation 已过期，超出无人在场包络")
	}
	if req.OriginNodeID == "" || !slices.Contains(d.GetOriginNodes(), req.OriginNodeID) {
		return requireSignoff("delegation.origin_out_of_envelope", "发起节点不在 Delegation.origin_nodes[] 白名单内")
	}
	if len(req.TargetNodes) == 0 {
		return requireSignoff("delegation.target_empty", "目标节点集不能为空")
	}
	for _, tn := range req.TargetNodes {
		if !slices.Contains(d.GetTargetNodes(), tn) {
			return requireSignoff("delegation.target_out_of_envelope", "目标节点不在 Delegation.target_nodes[] 白名单内")
		}
		if snapshot.Nodes != nil {
			if node, exists := snapshot.Nodes[tn]; exists {
				if node.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
					return spi.PolicyDecision{
						Allowed:      false,
						ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
						Reason:       "目标节点未处于 ACTIVE 状态",
						MatchedRules: []string{"delegation.target_not_active"},
					}
				}
				// 目标共享机或他人机器：若未获其 resource_owner 放行，不得越权强占执行
				resOwner := node.GetResourceOwner()
				if resOwner == "" {
					resOwner = node.GetOwnerId()
				}
				if resOwner != "" && resOwner != req.OwnerID {
					return requireSignoff("delegation.blocked_by_owner", "目标节点归属其他 resource_owner，须由对应主权者放行（BLOCKED_BY_OWNER）")
				}
			}
		}
	}

	// 核验冻结展开计划摘要：签字绑定的 effective_plan_digest 必须逐字节一致
	if len(req.EffectivePlanDigest) != sha256.Size || subtle.ConstantTimeCompare(req.EffectivePlanDigest, d.GetEffectivePlanDigest()) != 1 {
		return requireSignoff("delegation.plan_digest_mismatch", "展开后 effective_plan_digest 与已批准 Delegation 钉扎摘要不一致，须重签")
	}
	if req.BillingPayer != "" && req.BillingPayer != d.GetBillingPayer() {
		return requireSignoff("delegation.billing_payer_changed", "切换 billing_payer 属于第 3 类主权动作，须重签")
	}
	if req.Action == "" || !slices.Contains(d.GetActions(), req.Action) {
		return requireSignoff("delegation.action_out_of_envelope", "请求动作不在 Delegation.actions[] 范围内")
	}
	if len(d.GetProjects()) > 0 && (req.ProjectID == "" || !slices.Contains(d.GetProjects(), req.ProjectID)) {
		return requireSignoff("delegation.project_out_of_envelope", "项目不在 Delegation.projects[] 范围内")
	}
	if len(d.GetRepoIds()) > 0 && req.RepoID != "" && !slices.Contains(d.GetRepoIds(), req.RepoID) {
		return requireSignoff("delegation.repo_out_of_envelope", "仓库 ID 不在 Delegation.repo_ids[] 范围内")
	}
	if len(d.GetRepoConfigDigests()) > 0 && req.RepoConfigDigest != "" && !slices.Contains(d.GetRepoConfigDigests(), req.RepoConfigDigest) {
		return requireSignoff("delegation.repo_config_digest_changed", "仓库 nerv.toml 规范摘要发生变更，须重新签字确认")
	}
	if len(d.GetProfileDigests()) > 0 && req.ProfileDigest != "" && !slices.Contains(d.GetProfileDigests(), req.ProfileDigest) {
		return requireSignoff("delegation.profile_digest_changed", "Owner Profile 摘要发生变更，须重新签字确认")
	}

	// 校验配额包络（并发、窗口预算与唤醒次数）
	if q := d.GetQuota(); q != nil {
		if q.GetMaxConcurrency() > 0 {
			activeCount := countActiveAgentsForOwner(snapshot, req.OwnerID)
			if activeCount+req.RequestedAgents > q.GetMaxConcurrency() {
				return requireSignoff("delegation.quota_concurrency", "超出 Delegation.quota.max_concurrency 并发上限")
			}
		}
		if capCfg := q.GetMaxUsdWindow(); capCfg != nil && capCfg.GetMaxAmountMicros() > 0 && req.EstimatedCostMicros > capCfg.GetMaxAmountMicros() {
			return requireSignoff("delegation.quota_budget", "超出 Delegation.quota.max_usd_window 窗口预算上限")
		}
		if q.GetMaxWakeupsWindow() > 0 && req.WakeupsInWindow > q.GetMaxWakeupsWindow() {
			return requireSignoff("delegation.quota_wakeups", "超出 Delegation.quota.max_wakeups_window 唤醒配额")
		}
	}

	return spi.PolicyDecision{
		Allowed:      true,
		MatchedRules: []string{"delegation.within_envelope"},
	}
}

func countActiveAgentsForOwner(snapshot *spi.PolicyStateSnapshot, ownerID string) uint32 {
	var n uint32
	for _, ag := range snapshot.Agents {
		if ag == nil || ag.GetOwnerId() != ownerID {
			continue
		}
		if ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD && ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
			n++
		}
	}
	return n
}
