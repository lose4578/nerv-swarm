package spi

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// DMChannelV2Prefix 为 S2-P1-09 全栈统一可逆无歧义私信频道前缀：dm.v2.<hex(min(a,b))>_<hex(max(a,b))>。
const DMChannelV2Prefix = "dm.v2."

// CollabEngine 是 M3（collab-engine）单写定序、4 宫格通信空间与投影查询门面。
// 端口分类：submit（所有写入经 Home 单写定序）+ inproc（本地 projection.db 只读查询）。
type CollabEngine interface {
	EffectAuthority
	// Submit 受理签名意图，在单写定序循环内完成永久 OpKey 幂等校验、M2 Decide/Apply 与权威落盘。
	Submit(ctx context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error)
	// ReadMessages 基于 projection.db 读消息并附带分作用域 applied_through 屏障与 RoomStateHeader。
	ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error)
	// SearchForum 基于 SQLite CJK FTS5 trigram 检索论坛历史。
	SearchForum(ctx context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error)
	// QueryTrace 按当前观看者权限重新过滤并返回 trace_id 因果图。
	QueryTrace(ctx context.Context, viewer *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error)
	// AppliedThrough 返回指定流在 projection.db 中的最新投影水位。
	AppliedThrough(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error)
}

// RefResolver 是统一只读 ref_get(uri) 解析器（绝不推进任何消费游标，严守 trust_tier 与来源读权）。
// 端口分类：inproc。
type RefResolver interface {
	ResolveRef(ctx context.Context, viewer *nervv1.Principal, uri string, minEventRef *nervv1.EventRef) (*nervv1.ResolveRefResponse, error)
}

// WorkspaceManager 管理位置无关 Artifact CAS、受管仓库集成点租约与 git update-ref CAS 发布。
// 端口分类：submit + inproc。
type WorkspaceManager interface {
	EffectAuthority
	OperateLease(ctx context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error)
	PublishRef(ctx context.Context, req *nervv1.PublishRefRequest) (*nervv1.OpResult, error)
	PutArtifact(ctx context.Context, req *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error)
	GetArtifact(ctx context.Context, viewer *nervv1.Principal, uri string) (*nervv1.ArtifactDescriptor, []byte, error)
	// CheckArtifactReachable 实现触发器字节可达门禁：核验目标执行侧是否已落地完整字节且 SHA-256 校验通过。
	CheckArtifactReachable(ctx context.Context, targetNodeID, uri string) (bool, error)
}

// TriggerScheduler 管理五类一等触发器（cron / on_event / on_artifact / on_idle / on_stall）。
// 遵循「先落 Fire 再推进 local-state.db 消费位点」铁律，且 on_stall 显式排除 BLOCKED(awaiting_human) 与进行中盲评轮。
// 端口分类：inproc + submit。
type TriggerScheduler interface {
	UpsertRule(ctx context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.OpResult, error)
	EvaluateOnEvent(ctx context.Context, decidedEvent *nervv1.CanonicalEnvelope) ([]*nervv1.TriggerFiredEvent, error)
	EvaluateOnStall(ctx context.Context, swarmID string, now time.Time) (*nervv1.TriggerFiredEvent, error)
}

// ValidateScopeConfig 按 Doc 01 §4.1 v1 白名单预设表校验通信作用域配置，拒绝非法特性组合与 Wave 1 未启用的 moderated 模式。
func ValidateScopeConfig(cfg *nervv1.ScopeConfig) error {
	if cfg == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "scope_config 不能为空")
	}
	if cfg.GetRhythm() == nervv1.RoomRhythm_ROOM_RHYTHM_MODERATED {
		return NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "moderated 持麦模式延至 Wave 2+，v1 暂不启用")
	}
	switch cfg.GetPreset() {
	case "swarm_board":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_SWARM_DERIVED ||
			cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR ||
			cfg.GetEscrowEnabled() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_board 预设特性组合不合法")
		}
	case "direct_link_room":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR ||
			cfg.GetEscrowEnabled() ||
			len(cfg.GetParticipants()) != 2 ||
			cfg.GetMaxMsgs() == 0 ||
			cfg.GetTtlSeconds() == 0 {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "direct_link_room 必须为 2 席 free_floor Room 且必填 max_msgs 与 ttl_seconds")
		}
		if cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY && cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "direct_link_room 仅允许 MENTIONS_ONLY 或 ALL_MEMBERS 唤醒策略")
		}
	case "room_free_floor":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE ||
			cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR ||
			cfg.GetEscrowEnabled() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "room_free_floor 预设特性组合不合法")
		}
	case "room_blind_round":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE ||
			cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND ||
			!cfg.GetEscrowEnabled() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "room_blind_round 预设必须启用 escrow_enabled=true 且匹配 blind_round 特性")
		}
	case "forum_project":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_PROJECT_MEMBERS ||
			cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_PULL_ONLY ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR ||
			cfg.GetEscrowEnabled() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "forum_project 预设特性组合不合法（论坛已删除盲评提交）")
		}
	case "forum_global":
		if cfg.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL ||
			cfg.GetMembershipMode() != nervv1.MembershipMode_MEMBERSHIP_MODE_GLOBAL_MEMBERS ||
			cfg.GetWakePolicy() != nervv1.WakePolicy_WAKE_POLICY_PULL_ONLY ||
			cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR ||
			cfg.GetEscrowEnabled() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "forum_global 预设特性组合不合法")
		}
	default:
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未命中 v1 白名单预设：%q", cfg.GetPreset())
	}
	return nil
}

// AllocateFanoutBudget 按与 ComputeIntentDigest 一致的 UTF-8 规范排序集合语义确定性分配扇出预算。
// 先去重并按字典序排序 explicitMentions，再依序分配 remainingBudget，确保输入顺序绝不改变获准唤醒者集合。
func AllocateFanoutBudget(explicitMentions []string, remainingBudget uint32) (granted, suppressed []string, newRemaining uint32) {
	canonical := make([]string, 0, len(explicitMentions))
	for _, m := range explicitMentions {
		if t := strings.TrimSpace(m); t != "" {
			canonical = append(canonical, t)
		}
	}
	slices.Sort(canonical)
	canonical = slices.Compact(canonical)

	rem := remainingBudget
	for _, m := range canonical {
		if rem > 0 {
			granted = append(granted, m)
			rem--
		} else {
			suppressed = append(suppressed, m)
		}
	}
	return granted, suppressed, rem
}

// FormatDMPairID 按 S2-P1-09 规范将私信双方主体编码为顺序无关、可逆且无歧义的配对标识：
// 先按原始 UTF-8 字典序排序（a <= b），再各自转小写 hex 并以 "_" 连接（严格避开主体中的 "_"/"."/":" 等分隔符）。
func FormatDMPairID(a, b string) (string, error) {
	if a == "" || b == "" {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "私信双方主体不能为空")
	}
	if a > b {
		a, b = b, a
	}
	return hex.EncodeToString([]byte(a)) + "_" + hex.EncodeToString([]byte(b)), nil
}

// ParseDMPairID 严格反向解码 S2-P1-09 规范配对标识，校验恰好一段 "_"、两侧均为非空偶数长小写 hex、合法 UTF-8 且满足 p1 <= p2。
func ParseDMPairID(pairID string) (string, string, error) {
	leftHex, rightHex, ok := strings.Cut(pairID, "_")
	if !ok || leftHex == "" || rightHex == "" || strings.Contains(rightHex, "_") {
		return "", "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 DM 配对标识格式: %q", pairID)
	}
	p1, err := decodeStrictLowerHexUTF8(leftHex)
	if err != nil {
		return "", "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 DM 配对标识左段: %v", err)
	}
	p2, err := decodeStrictLowerHexUTF8(rightHex)
	if err != nil {
		return "", "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 DM 配对标识右段: %v", err)
	}
	if p1 > p2 {
		return "", "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 DM 配对标识：未按字典序规范排序 (%q > %q)", p1, p2)
	}
	return p1, p2, nil
}

// FormatDMChannel 生成全栈统一私信频道名 dm.v2.<hex(min(a,b))>_<hex(max(a,b))>。
func FormatDMChannel(a, b string) (string, error) {
	pairID, err := FormatDMPairID(a, b)
	if err != nil {
		return "", err
	}
	return DMChannelV2Prefix + pairID, nil
}

// ParseDMChannel 解析并校验全栈统一私信频道名 dm.v2.<hex(min(a,b))>_<hex(max(a,b))>，还原原始双方主体 (p1 <= p2)。
func ParseDMChannel(channel string) (string, string, error) {
	if !strings.HasPrefix(channel, DMChannelV2Prefix) {
		return "", "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 DM 频道前缀（要求 %q）: %q", DMChannelV2Prefix, channel)
	}
	return ParseDMPairID(strings.TrimPrefix(channel, DMChannelV2Prefix))
}

func decodeStrictLowerHexUTF8(s string) (string, error) {
	if len(s) == 0 || len(s)%2 != 0 {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "hex 长度必须为非空偶数")
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "仅允许小写十六进制字符")
		}
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) == 0 || !utf8.Valid(raw) {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "无效 UTF-8 主体字节")
	}
	return string(raw), nil
}
