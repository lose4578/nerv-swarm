// Package inbox 实现 M2 零存储纯 Decide/Apply 审批卡状态机（card.opened -> card.decided -> card.result）
// 与 FA-6 权限中继安全底线（本机 UDS 默认关闭、个人 Hub 允许带 TTL 非流中继原文、共享 Hub 直连或 LOCAL_ONLY）。
package inbox

import (
	"slices"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// HubMode 区分单主权个人 Hub 与多人共享 Hub，直接决定 FA-6 原生权限原文传递模式。
type HubMode int

const (
	// HubModePersonal 单主权个人 Hub（Hub Owner == Card Owner）：允许带 TTL 非流加密原文中继。
	HubModePersonal HubMode = iota
	// HubModeShared 多人共享/联邦 Hub：死守原文不出源节点底线，仅允许客户端直连源节点或 LOCAL_ONLY。
	HubModeShared
)

// Config 控制审批卡默认时限与 FA-6 权限中继安全底线。
type Config struct {
	HubMode       HubMode
	HubOwnerID    string
	AuthorityName string
	// AllowLocalUDSPermissionAnswer 本机 UDS 原生权限应答开关（FA-6 强制默认关闭 false；
	// 仅当同主权显式开启 SESSION_ONLY 时方可开启，且持续挂出 LOCAL_TRUST_ONLY 告警）。
	AllowLocalUDSPermissionAnswer bool
	DefaultCardTTL                time.Duration
}

// ResolvePayloadDeliveryMode 依据 FA-6 权限中继底线判定原生权限卡的原文投递模式。
func ResolvePayloadDeliveryMode(cfg Config, cardOwnerID string, sourceReachable bool, options []*nervv1.PermissionOption) nervv1.PayloadDeliveryMode {
	// 任何选项无法辨认作用期时，后端强制降级 LOCAL_ONLY（隐藏远程批准按钮，防扩权误批）
	for _, opt := range options {
		if opt == nil ||
			opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNSPECIFIED ||
			opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNKNOWN {
			return nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY
		}
	}

	// 个人单主权 Hub（Hub Owner == Card Owner）：允许经带 TTL 的非流临时加密中继解决跨源 CORS/证书死锁
	if cfg.HubMode == HubModePersonal && cfg.HubOwnerID != "" && cfg.HubOwnerID == cardOwnerID {
		return nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_PERSONAL_HUB_TTL_RELAY
	}

	// 共享/多主权 Hub：原文不出源节点；源节点可达走客户端直连，不可达强制 LOCAL_ONLY
	if sourceReachable {
		return nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_DIRECT_NODE
	}
	return nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY
}

// OptionRequiresSovereignSignoff 判断所选原生权限选项是否超出单次作用期，触发第 4 类主权物理签字。
func OptionRequiresSovereignSignoff(opt *nervv1.PermissionOption) bool {
	if opt == nil {
		return false
	}
	if opt.GetRequiresSovereignSignoff() {
		return true
	}
	switch opt.GetScope() {
	case nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE,
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL:
		return true
	default:
		return false
	}
}

// OptionIsDeny 判断选项是否为明确拒绝操作（拒绝与取消永不因 LOCAL_ONLY 或风暴熔断被阻塞）。
func OptionIsDeny(opt *nervv1.PermissionOption, optionID string) bool {
	if opt != nil && opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
		return true
	}
	lower := strings.ToLower(strings.TrimSpace(optionID))
	return lower == "deny" || lower == "reject" || lower == "reject_once" || lower == "cancel"
}

func isPersistentOptionID(optionID string) bool {
	lower := strings.ToLower(strings.TrimSpace(optionID))
	switch lower {
	case "allow_always", "allow_session", "allow_workspace", "allow_global", "always_allow":
		return true
	default:
		return strings.Contains(lower, "always") || strings.Contains(lower, "persistent")
	}
}

// RenderParamLines 基于后端强类型键值表确定性渲染确认卡参数对比行（按 label 字典序排序，绝不含未签名 Operator 附注）。
func RenderParamLines(oldParams, newParams map[string]string, criticalKeys []string) []*nervv1.RenderedParamLine {
	keySet := make(map[string]struct{}, len(oldParams)+len(newParams))
	for k := range oldParams {
		keySet[k] = struct{}{}
	}
	for k := range newParams {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	lines := make([]*nervv1.RenderedParamLine, 0, len(keys))
	for _, k := range keys {
		lines = append(lines, &nervv1.RenderedParamLine{
			Label:    k,
			OldValue: oldParams[k],
			NewValue: newParams[k],
			Critical: slices.Contains(criticalKeys, k),
		})
	}
	return lines
}

// IsLocalUDSChannel 判断决定意图是否来自本机 UDS 通道（用于 FA-6 本机防自批拦截）。
func IsLocalUDSChannel(env *nervv1.CanonicalEnvelope) bool {
	if env == nil {
		return false
	}
	ch := strings.ToLower(strings.TrimSpace(env.GetChannel()))
	sub := strings.ToLower(strings.TrimSpace(env.GetSubjectSubpath()))
	return ch == "uds" || ch == "local_uds" || strings.HasPrefix(sub, "uds.") || sub == "inbox.uds"
}
