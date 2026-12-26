// Package dlp 实现 M2 虚拟 Key / Token / 回合预算护栏（spi.BudgetGuard）与 Egress DLP 防外泄扫描器。
package dlp

import (
	"fmt"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// 编译期接口断言，确保 Guard 严格实现 spi.BudgetGuard。
var _ spi.BudgetGuard = (*Guard)(nil)

// BudgetRule 定义针对虚拟 Key / Swarm / Peer 的不可变配额规则快照。
type BudgetRule struct {
	VirtualKeyID   string
	Currency       string
	WindowSeconds  uint64
	MaxUsdMicros   int64
	SpentUsdMicros int64
	// IsHardCap 仅当所有调用必经同一可串行预留的计费网关时才为 true；否则诚实标为遥测估算。
	IsHardCap  bool
	MaxTokens  int64
	UsedTokens int64
	MaxTurns   uint32
	UsedTurns  uint32
}

// BudgetConfig 配置纯内存预算护栏。
type BudgetConfig struct {
	// AuthorityOwnerID 本权威所属主权者 ID（用于识别跨主体客座任务）。
	AuthorityOwnerID string
	// RequireHardCapForCrossOwner 跨主体客座任务是否强制要求唯一计费网关硬顶（Doc 03 §3.6 默认开启）。
	RequireHardCapForCrossOwner bool
	// Rules 按键查找顺序：
	//   1. "swarm_peer:<swarmID>:<peerOwnerID>"
	//   2. "peer:<peerOwnerID>"
	//   3. "swarm:<swarmID>"
	//   4. "default"
	Rules map[string]BudgetRule
}

// Guard 实现零存储纯内存预算护栏。
type Guard struct {
	cfg BudgetConfig
}

// NewBudgetGuard 创建纯内存预算护栏。
func NewBudgetGuard(cfg BudgetConfig) *Guard {
	return &Guard{cfg: cfg}
}

// CheckBudget 在不可变快照上执行费用硬顶、虚拟 Key 配额与 Delegation 窗口预算校验。
func (g *Guard) CheckBudget(snapshot *spi.PolicyStateSnapshot, swarmID, peerOwnerID string, estimatedCostMicros int64) spi.PolicyDecision {
	if estimatedCostMicros < 0 {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:       "预估费用不能为负数",
			MatchedRules: []string{"budget.invalid_negative_cost"},
		}
	}

	isCrossOwner := g.cfg.AuthorityOwnerID != "" && peerOwnerID != "" && peerOwnerID != g.cfg.AuthorityOwnerID

	// 1. 核验匹配到的虚拟 Key / Swarm / Peer 配额规则
	if rule, key, ok := g.lookupRule(swarmID, peerOwnerID); ok {
		if isCrossOwner && g.cfg.RequireHardCapForCrossOwner && !rule.IsHardCap {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
				Reason:       "跨主体客座任务禁止运行于无唯一计费点硬顶（is_hard_cap=false）的遥测估算模式",
				MatchedRules: []string{"budget.cross_owner_requires_hard_cap", key},
			}
		}
		if rule.MaxUsdMicros > 0 && rule.SpentUsdMicros+estimatedCostMicros > rule.MaxUsdMicros {
			if rule.IsHardCap {
				return spi.PolicyDecision{
					Allowed:      false,
					ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
					Reason:       fmt.Sprintf("命中预算硬顶：%d + %d > %d micros（rule=%s）", rule.SpentUsdMicros, estimatedCostMicros, rule.MaxUsdMicros, key),
					MatchedRules: []string{"budget.hard_cap_exceeded", key},
				}
			}
			// 非硬顶遥测估算超限：诚实标记为需要人工确认或遥测告警，不冒充硬顶
			return spi.PolicyDecision{
				Allowed:          false,
				ErrorCode:        nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
				Reason:           fmt.Sprintf("超出遥测估算预算（非硬顶）：%d + %d > %d micros（rule=%s）", rule.SpentUsdMicros, estimatedCostMicros, rule.MaxUsdMicros, key),
				RequireCard:      !isCrossOwner,
				RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
				MatchedRules:     []string{"budget.telemetry_estimate_exceeded", key},
			}
		}
		if rule.MaxTokens > 0 && rule.UsedTokens >= rule.MaxTokens {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
				Reason:       fmt.Sprintf("虚拟 Key Token 配额耗尽：%d >= %d", rule.UsedTokens, rule.MaxTokens),
				MatchedRules: []string{"budget.token_cap_exceeded", key},
			}
		}
		if rule.MaxTurns > 0 && rule.UsedTurns >= rule.MaxTurns {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
				Reason:       fmt.Sprintf("回合配额耗尽：%d >= %d", rule.UsedTurns, rule.MaxTurns),
				MatchedRules: []string{"budget.turn_cap_exceeded", key},
			}
		}
	} else if isCrossOwner && g.cfg.RequireHardCapForCrossOwner {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:       "跨主体客座任务未配置带硬顶的虚拟 Key 预算规则，拒绝放行",
			MatchedRules: []string{"budget.cross_owner_missing_rule"},
		}
	}

	// 2. 若快照中存在对应主体的 Delegation 窗口预算硬顶，一并核验
	if snapshot != nil && len(snapshot.Delegations) > 0 && peerOwnerID != "" {
		for _, d := range snapshot.Delegations {
			if d == nil || d.GetOwnerId() != peerOwnerID || d.GetQuota() == nil || d.GetQuota().GetMaxUsdWindow() == nil {
				continue
			}
			capCfg := d.GetQuota().GetMaxUsdWindow()
			if capCfg.GetMaxAmountMicros() > 0 && estimatedCostMicros > capCfg.GetMaxAmountMicros() {
				return spi.PolicyDecision{
					Allowed:          false,
					ErrorCode:        nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
					Reason:           fmt.Sprintf("超出 Delegation %q 窗口预算上限：%d > %d micros", d.GetDelegationId(), estimatedCostMicros, capCfg.GetMaxAmountMicros()),
					RequireCard:      !isCrossOwner,
					RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
					MatchedRules:     []string{"budget.delegation_cap_exceeded"},
				}
			}
		}
	}

	return spi.PolicyDecision{
		Allowed:      true,
		MatchedRules: []string{"budget.ok"},
	}
}

// CheckTurnAndTokenBudget 校验新增 Token 与回合数是否超出虚拟 Key 护栏。
func (g *Guard) CheckTurnAndTokenBudget(swarmID, peerOwnerID string, estimatedTokens int64, estimatedTurns uint32) spi.PolicyDecision {
	if estimatedTokens < 0 {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:       "预估 Token 数不能为负",
			MatchedRules: []string{"budget.invalid_negative_tokens"},
		}
	}
	rule, key, ok := g.lookupRule(swarmID, peerOwnerID)
	if !ok {
		return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"budget.no_token_rule"}}
	}
	if rule.MaxTokens > 0 && rule.UsedTokens+estimatedTokens > rule.MaxTokens {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:       fmt.Sprintf("超出 Token 配额：%d + %d > %d（rule=%s）", rule.UsedTokens, estimatedTokens, rule.MaxTokens, key),
			MatchedRules: []string{"budget.token_cap_exceeded", key},
		}
	}
	if rule.MaxTurns > 0 && rule.UsedTurns+estimatedTurns > rule.MaxTurns {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:       fmt.Sprintf("超出回合配额：%d + %d > %d（rule=%s）", rule.UsedTurns, estimatedTurns, rule.MaxTurns, key),
			MatchedRules: []string{"budget.turn_cap_exceeded", key},
		}
	}
	return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"budget.token_turn_ok", key}}
}

func (g *Guard) lookupRule(swarmID, peerOwnerID string) (BudgetRule, string, bool) {
	if len(g.cfg.Rules) == 0 {
		return BudgetRule{}, "", false
	}
	candidates := []string{
		"swarm_peer:" + swarmID + ":" + peerOwnerID,
		"peer:" + peerOwnerID,
		"swarm:" + swarmID,
		"default",
	}
	for _, k := range candidates {
		if r, ok := g.cfg.Rules[k]; ok {
			return r, k, true
		}
	}
	return BudgetRule{}, "", false
}
