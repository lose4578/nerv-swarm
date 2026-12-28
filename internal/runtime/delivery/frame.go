package delivery

import (
	"fmt"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// DeliveryFrameVersion 当前结构化入模投递帧协议版本。
	DeliveryFrameVersion = "v1"
	// DefaultFrameMaxBytes 单帧默认最大字节数（16 KiB，对齐 Doc 02 §4.6）。
	DefaultFrameMaxBytes uint32 = 16384
	// HandoffSchemaVersion 厂商无关交接快照规范版本。
	HandoffSchemaVersion = "nerv.handoff/v1"
)

// ValidateFrameAdmission 在入模前强制执行 authority_class 与出生锁定 trust_tier 准入红线（Doc 02 §4.6）。
func ValidateFrameAdmission(agent *nervv1.Agent, frame *nervv1.DeliveryFrame) error {
	if agent == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标 Agent 不存在")
	}
	if frame == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "DeliveryFrame 不能为空")
	}
	if frame.GetFrameVersion() == "" {
		frame.FrameVersion = DeliveryFrameVersion
	}
	if frame.GetAuthorityClass() == nervv1.AuthorityClass_AUTHORITY_CLASS_UNSPECIFIED {
		frame.AuthorityClass = nervv1.AuthorityClass_AUTHORITY_CLASS_PEER
	}

	// 跨 Owner 内容永远必须是 PEER，严禁冒充 platform/owner。
	crossOwner := frame.GetOwnerId() != "" && agent.GetOwnerId() != "" && frame.GetOwnerId() != agent.GetOwnerId()
	untrustedTrust := frame.GetTrust() == "cross_owner" || frame.GetTrust() == "external"
	if crossOwner || untrustedTrust {
		if frame.GetAuthorityClass() != nervv1.AuthorityClass_AUTHORITY_CLASS_PEER {
			return spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"跨 Owner 或外域内容 authority_class 必须严格为 PEER，收到 %v",
				frame.GetAuthorityClass(),
			)
		}
		// 出生锁定 trust_tier 硬门禁：外域/跨 Owner 原文严禁进入非 quarantined 满权限会话。
		if agent.GetTrustTier() != nervv1.TrustTier_TRUST_TIER_QUARANTINED {
			return spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"出生 trust_tier=%v 的非 quarantined 会话严禁接收跨 Owner/外域原文载荷",
				agent.GetTrustTier(),
			)
		}
	}

	if frame.GetMaxBytes() > 0 && uint32(len(frame.GetPayload())) > frame.GetMaxBytes() {
		return spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
			"DeliveryFrame 载荷 %d 字节超过上限 %d",
			len(frame.GetPayload()),
			frame.GetMaxBytes(),
		)
	}
	return nil
}

// BuildPlatformRoleFrame 由 M4 独家签发 Turn-0 单角色静态 Brief 帧（authority_class=PLATFORM）。
func BuildPlatformRoleFrame(agent *nervv1.Agent, roleHeader string, briefBody string) *nervv1.DeliveryFrame {
	payload := roleHeader
	if briefBody != "" {
		if payload != "" {
			payload += "\n\n"
		}
		payload += briefBody
	}
	return &nervv1.DeliveryFrame{
		FrameVersion:   DeliveryFrameVersion,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PLATFORM,
		From:           "nerv.runtime",
		OwnerId:        agent.GetOwnerId(),
		Trust:          trustLabelForTier(agent.GetTrustTier()),
		ContentKind:    "turn0_role_card",
		MaxBytes:       DefaultFrameMaxBytes,
		BaselineRev:    agent.GetBaselineRev(),
		Payload:        []byte(payload),
	}
}

// BuildHandoffPeerFrame 将 handoff.json 的 optional_notes 强制以 authority_class=PEER 封装交付（Doc 02 §5.1）。
func BuildHandoffPeerFrame(handoff *nervv1.HandoffSnapshot, targetOwner string) *nervv1.DeliveryFrame {
	var b strings.Builder
	fmt.Fprintf(&b, "[handoff:%s source=%s role=%s]\n", handoff.GetHandoffId(), handoff.GetSourceAgentId(), handoff.GetRole())
	if wb := handoff.GetWorkspaceBinding(); wb != nil {
		fmt.Fprintf(&b, "workspace: repo=%s worktree=%s base=%s tree=%s\n",
			wb.GetRepoId(), wb.GetWorktreeId(), wb.GetBaseCommit(), wb.GetTreeDigest())
	}
	if handoff.GetBriefRef() != "" {
		fmt.Fprintf(&b, "brief_ref: %s\n", handoff.GetBriefRef())
	}
	if handoff.GetUncommittedPatchArtifactUri() != "" {
		fmt.Fprintf(&b, "patch: %s\n", handoff.GetUncommittedPatchArtifactUri())
	}
	if handoff.GetOptionalNotes() != "" {
		fmt.Fprintf(&b, "optional_notes (peer-untrusted): %s\n", handoff.GetOptionalNotes())
	}
	trust := "same_owner_open"
	if handoff.GetTrustTier() == nervv1.TrustTier_TRUST_TIER_GUARDED {
		trust = "guarded"
	}
	return &nervv1.DeliveryFrame{
		FrameVersion:   DeliveryFrameVersion,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		From:           handoff.GetSourceAgentId(),
		OwnerId:        targetOwner,
		Trust:          trust,
		ContentKind:    "handoff_snapshot",
		MaxBytes:       DefaultFrameMaxBytes,
		BaselineRev:    handoff.GetBaselineRev(),
		Payload:        []byte(b.String()),
	}
}

// ValidateHandoffTrustNarrowing 校验交接派生的目标 trust_tier 只能继承或收窄，绝不可放宽（Doc 02 §5.1）。
func ValidateHandoffTrustNarrowing(sourceTier, targetTier nervv1.TrustTier) error {
	if sourceTier == nervv1.TrustTier_TRUST_TIER_UNSPECIFIED || targetTier == nervv1.TrustTier_TRUST_TIER_UNSPECIFIED {
		return nil
	}
	if trustRank(targetTier) < trustRank(sourceTier) {
		return spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION,
			"交接派生严禁放宽 trust_tier：源=%v 目标=%v",
			sourceTier,
			targetTier,
		)
	}
	return nil
}

// trustRank 返回信任隔离严格度（值越大越严格：SAME_OWNER_OPEN < GUARDED < QUARANTINED）。
func trustRank(t nervv1.TrustTier) int {
	switch t {
	case nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN:
		return 1
	case nervv1.TrustTier_TRUST_TIER_GUARDED:
		return 2
	case nervv1.TrustTier_TRUST_TIER_QUARANTINED:
		return 3
	default:
		return 0
	}
}

func trustLabelForTier(t nervv1.TrustTier) string {
	switch t {
	case nervv1.TrustTier_TRUST_TIER_GUARDED:
		return "guarded"
	case nervv1.TrustTier_TRUST_TIER_QUARANTINED:
		return "external"
	default:
		return "same_owner_open"
	}
}

// IsControlFrame 判断投递帧是否属于绕过可选过滤与 draft_wait 的必达控制事件。
func IsControlFrame(frame *nervv1.DeliveryFrame) bool {
	if frame == nil {
		return false
	}
	switch frame.GetContentKind() {
	case "control_stop", "control_revoke", "control_blind_reveal", "control_blind_deadline",
		"control_card_result", "control_cron", "control_on_stall", "control_trigger":
		return true
	default:
		return false
	}
}

// IsBootstrapContextFrame 判断投递帧是否属于首轮附着上下文（角色卡 / 交接快照）。
// 此类帧仅在有真实业务/控制帧唤醒时附着在批次前端投递，绝不可独立触发唤醒。
func IsBootstrapContextFrame(frame *nervv1.DeliveryFrame) bool {
	if frame == nil {
		return false
	}
	ck := frame.GetContentKind()
	return ck == "turn0_role_card" || ck == "handoff_snapshot"
}

// FrameScopeRef 提取帧所属作用域根 URI（不含 /<seq>）。
func FrameScopeRef(frame *nervv1.DeliveryFrame) string {
	if frame == nil {
		return ""
	}
	if ref := frame.GetEventRef(); ref != nil && ref.GetStreamKey() != nil {
		if s, err := spi.FormatScopeRef(ref.GetStreamKey()); err == nil {
			return s
		}
	}
	if uri := frame.GetEventUri(); uri != "" {
		if parsed, err := spi.ParseRefURI(uri); err == nil && parsed.StreamKey != nil {
			if s, err := spi.FormatScopeRef(parsed.StreamKey); err == nil {
				return s
			}
		}
	}
	if frame.GetContentKind() != "" {
		return "control://" + frame.GetContentKind()
	}
	return "control://default"
}

// FrameChannel 提取投递帧携带的可选频道标识（如 SourceDomains 中的 "channel:<ch>" 或 ContentKind 中的 "dm.*"）。
func FrameChannel(frame *nervv1.DeliveryFrame) string {
	if frame == nil {
		return ""
	}
	for _, d := range frame.GetSourceDomains() {
		if ch, ok := strings.CutPrefix(d, "channel:"); ok {
			if ch = strings.TrimSpace(ch); ch != "" {
				return ch
			}
		}
	}
	ck := strings.TrimSpace(frame.GetContentKind())
	if strings.HasPrefix(ck, "dm.") {
		return ck
	}
	if ck == "dm" || ck == "direct_message" {
		if from := strings.TrimSpace(frame.GetFrom()); from != "" {
			return "dm." + from
		}
	}
	return ""
}
