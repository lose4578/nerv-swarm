// Package acl 实现 M2 Plumbing ACL、required_features 前向防降级检查、
// 独立隔离 envoy 工具边界、出生锁定 trust_tier 跨主权污点防火墙与 Owner 路由（共看、分控）。
package acl

import (
	"slices"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// DefaultSupportedFeatures 声明 Wave 0/1 核心已支持的必选安全特性集。
func DefaultSupportedFeatures() map[string]bool {
	return map[string]bool{
		"chained-digest-v1": true,
		"blind-escrow-v1":   true,
		"fa6-relay-v1":      true,
		"signer-set-rev-v1": true,
		"revoke-commit-v1":  true,
	}
}

// CheckRequiredFeatures 校验信封要求的必选特性；遇任何未知特性立即硬拒收，防止多版本静默降级。
func CheckRequiredFeatures(supported map[string]bool, required []string) spi.PolicyDecision {
	if supported == nil {
		supported = DefaultSupportedFeatures()
	}
	for _, feat := range required {
		if !supported[feat] {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE,
				Reason:       "信封包含当前策略引擎不支持的必选特性: " + feat,
				MatchedRules: []string{"acl.unsupported_required_feature"},
			}
		}
	}
	return spi.PolicyDecision{Allowed: true}
}

// CheckPrincipalAndAuthority 校验 Principal 超集与目标权威域一致性（显式允许 issuer != authority_id 跨权威提交）。
func CheckPrincipalAndAuthority(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	if env == nil {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			Reason:       "意图信封不能为空",
			MatchedRules: []string{"acl.nil_envelope"},
		}
	}
	if err := spi.ValidatePrincipal(env.GetPrincipal()); err != nil {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    spi.ErrorCodeOf(err),
			Reason:       err.Error(),
			MatchedRules: []string{"acl.invalid_principal"},
		}
	}
	if snapshot != nil && snapshot.AuthorityID != "" {
		if env.GetAuthorityId() != "" && env.GetAuthorityId() != snapshot.AuthorityID {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				Reason:       "信封 authority_id 与当前权威快照不匹配",
				MatchedRules: []string{"acl.authority_mismatch"},
			}
		}
		if env.GetTargetStream() != nil && env.GetTargetStream().GetAuthorityId() != "" && env.GetTargetStream().GetAuthorityId() != snapshot.AuthorityID {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
				Reason:       "target_stream.authority_id 与当前权威快照不匹配",
				MatchedRules: []string{"acl.stream_authority_mismatch"},
			}
		}
	}
	// P1-13：若信封携带结构化 OpKey，强制校验 target_scope 不含易变 home_epoch
	if env.GetOpKey() != nil {
		if err := spi.ValidateOpKey(env.GetOpKey()); err != nil {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    spi.ErrorCodeOf(err),
				Reason:       err.Error(),
				MatchedRules: []string{"acl.invalid_op_key"},
			}
		}
	}
	return spi.PolicyDecision{Allowed: true}
}

// CheckOwnerRouting 强制执行「共看、分控」Owner 路由铁律：仅资源归属 Owner 可控制自身机器、弹窗与停止锁。
func CheckOwnerRouting(resourceOwnerID string, principal *nervv1.Principal, action string) spi.PolicyDecision {
	if principal == nil || resourceOwnerID == "" {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "缺少资源归属者或调用主体，拒绝执行 " + action,
			MatchedRules: []string{"acl.owner_routing_missing"},
		}
	}
	if principal.GetOwnerId() != resourceOwnerID {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "违反 Owner 路由铁律：主体 " + principal.GetOwnerId() + " 无权代主权者 " + resourceOwnerID + " 执行 " + action,
			MatchedRules: []string{"acl.owner_routing_denied"},
		}
	}
	return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"acl.owner_routing_ok"}}
}

// CheckEnvoyAndToolBoundary 校验角色与静态工具面（7/8/10/13）的最小权限边界。
// 独立隔离 envoy 与 doc-gardener 绑定 10 工具面，严禁调用 swarm_ctl / room_ctl / grant_direct_link。
func CheckEnvoyAndToolBoundary(agent *nervv1.Agent, action string) spi.PolicyDecision {
	if agent == nil || action == "" {
		return spi.PolicyDecision{Allowed: true}
	}
	act := strings.ToLower(action)
	gatekeeperOnly := []string{"swarm_ctl", "room_ctl", "grant_direct_link"}
	gardenerOrAbove := []string{"forum_browse", "forum_post"}
	searchOrAbove := []string{"forum_search"}

	role := strings.ToLower(agent.GetRole())
	mcpRole := agent.GetMcpRole()

	if slices.Contains(gatekeeperOnly, act) {
		if role == "envoy" || role == "doc-gardener" || mcpRole != nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				Reason:       "角色 " + agent.GetRole() + "（" + mcpRole.String() + "）严禁越权调用 " + action,
				MatchedRules: []string{"acl.tool_boundary_gatekeeper_only"},
			}
		}
	}
	if slices.Contains(gardenerOrAbove, act) {
		if mcpRole != nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GARDENER && mcpRole != nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				Reason:       "角色 " + agent.GetRole() + "（" + mcpRole.String() + "）无权调用论坛工具 " + action,
				MatchedRules: []string{"acl.tool_boundary_gardener_required"},
			}
		}
	}
	if slices.Contains(searchOrAbove, act) {
		if mcpRole == nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER || mcpRole == nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_UNSPECIFIED {
			return spi.PolicyDecision{
				Allowed:      false,
				ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				Reason:       "Focus Worker（7 工具面）无权调用 " + action,
				MatchedRules: []string{"acl.tool_boundary_search_required"},
			}
		}
	}
	return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"acl.tool_boundary_ok"}}
}

// CheckTrustTierAdmission 执行出生锁定 trust_tier 跨域准入红线（Doc 02 §4.6 & Doc 03 §1.4）：
// cross_owner / external 正文严禁进入非 QUARANTINED 出生的满权限会话。
func CheckTrustTierAdmission(targetAgent *nervv1.Agent, sourceTrust string) spi.PolicyDecision {
	if targetAgent == nil {
		return spi.PolicyDecision{Allowed: true}
	}
	trust := strings.ToLower(strings.TrimSpace(sourceTrust))
	if trust != "cross_owner" && trust != "external" {
		return spi.PolicyDecision{Allowed: true}
	}
	if targetAgent.GetTrustTier() != nervv1.TrustTier_TRUST_TIER_QUARANTINED {
		return spi.PolicyDecision{
			Allowed:      false,
			ErrorCode:    nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			Reason:       "跨域/外域内容（" + trust + "）严禁注入非 quarantined 会话 " + targetAgent.GetAgentId(),
			MatchedRules: []string{"acl.trust_tier_quarantine_required"},
		}
	}
	return spi.PolicyDecision{Allowed: true, MatchedRules: []string{"acl.trust_tier_ok"}}
}

// IsCrossOwner 判断主体是否属于与权威/目标不同的主权者。
func IsCrossOwner(authorityOwnerID string, principal *nervv1.Principal, targetOwnerID string) bool {
	if principal == nil {
		return false
	}
	pOwner := principal.GetOwnerId()
	if targetOwnerID != "" && pOwner != "" && pOwner != targetOwnerID {
		return true
	}
	if authorityOwnerID != "" && pOwner != "" && pOwner != authorityOwnerID {
		return true
	}
	return false
}
