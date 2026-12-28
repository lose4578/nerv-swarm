package delivery

import (
	"fmt"
	"strconv"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
)

const (
	// DeliveryFrameVersion 当前结构化入模投递帧协议版本。
	DeliveryFrameVersion = "v1"
	// DefaultFrameMaxBytes 单帧默认最大字节数（16 KiB，对齐 Doc 02 §4.6）。
	DefaultFrameMaxBytes uint32 = 16384
	// HandoffSchemaVersion 厂商无关交接快照规范版本。
	HandoffSchemaVersion = "nerv.handoff/v1"

	// MaxRoleCardLines 等角色卡与 Turn-0 载荷容量上限直接引用 pkg/spi/skills 单一真源，杜绝常量漂移。
	MaxRoleCardLines        = skills.MaxRoleCardLines
	MaxRoleCardBytes        = skills.MaxRoleCardBytes
	MaxTurn0HeaderBytes     = skills.MaxTurn0HeaderBytes
	MaxRoleCardPayloadBytes = skills.MaxTurn0HeaderBytes

	// MetaKeyProjectID / MetaKeyForumScope 为 Agent.DisplayMeta.Tokens 中透传项目与论坛作用域的标准键名。
	MetaKeyProjectID  = "project_id"
	MetaKeyForumScope = "forum_scope"
	// EnvKeyProjectID / EnvKeyForumScope 为 SpawnSpec.ExtraEnv 中透传项目与论坛作用域的标准环境变量键名。
	EnvKeyProjectID  = "NERV_PROJECT_ID"
	EnvKeyForumScope = "NERV_FORUM_SCOPE"
)

// SelfContext 描述受管 Agent 在 Turn-0 角色卡首行注入的紧凑自描述环境上下文，
// 让 Agent 出生第 1 秒即获知自身身份、归属 Swarm/项目、节点、工作目录、驱动模型与项目论坛作用域。
type SelfContext struct {
	AgentID    string
	Name       string
	Role       string
	SwarmID    string
	ProjectID  string
	NodeID     string
	WorkDir    string
	Harness    string
	Model      string
	ForumScope string
}

// FormatSelfContextLine 将 SelfContext 格式化为紧凑单行环境头（自动跳过空字段；全空时返回空串）。
// 若未显式指定 ForumScope 但存在 ProjectID，自动补齐 forum=project.<project_id>。
func FormatSelfContextLine(ctx SelfContext) string {
	projectID := sanitizeSelfContextValue(ctx.ProjectID)
	forumScope := sanitizeSelfContextValue(ctx.ForumScope)
	if forumScope == "" && projectID != "" {
		forumScope = "project." + strings.TrimPrefix(projectID, "project.")
	}

	fields := []struct {
		key string
		val string
	}{
		{"id", sanitizeSelfContextValue(ctx.AgentID)},
		{"name", sanitizeSelfContextValue(ctx.Name)},
		{"role", sanitizeSelfContextValue(ctx.Role)},
		{"swarm", sanitizeSelfContextValue(ctx.SwarmID)},
		{"project", projectID},
		{"node", sanitizeSelfContextValue(ctx.NodeID)},
		{"cwd", sanitizeSelfContextValue(ctx.WorkDir)},
		{"harness", sanitizeSelfContextValue(ctx.Harness)},
		{"model", sanitizeSelfContextValue(ctx.Model)},
		{"forum", forumScope},
	}

	var b strings.Builder
	for _, f := range fields {
		if f.val == "" {
			continue
		}
		if b.Len() == 0 {
			b.WriteString("[self")
		}
		b.WriteByte(' ')
		b.WriteString(f.key)
		b.WriteByte('=')
		b.WriteString(formatSelfContextValue(f.val))
	}
	if b.Len() == 0 {
		return ""
	}
	b.WriteByte(']')
	return b.String()
}

// BuildSelfContext 从 Agent 快照、SpawnSpec 与可选兜底 project_id 提取 Turn-0 自描述上下文。
func BuildSelfContext(agent *nervv1.Agent, spawn spi.SpawnSpec, fallbackProjectID string) SelfContext {
	tokens := agent.GetDisplayMeta().GetTokens()
	workDir := strings.TrimSpace(spawn.WorkDir)
	if workDir == "" {
		workDir = strings.TrimSpace(tokens["work_dir"])
	}
	model := strings.TrimSpace(agent.GetModel())
	if model == "" {
		model = strings.TrimSpace(spawn.Model)
	}
	projectID := firstNonEmpty(
		tokens[MetaKeyProjectID],
		tokens["project"],
		spawn.ExtraEnv[EnvKeyProjectID],
		fallbackProjectID,
	)
	forumScope := firstNonEmpty(
		tokens[MetaKeyForumScope],
		tokens["forum"],
		spawn.ExtraEnv[EnvKeyForumScope],
	)
	if forumScope == "" && projectID != "" {
		forumScope = "project." + strings.TrimPrefix(projectID, "project.")
	}
	return SelfContext{
		AgentID:    strings.TrimSpace(agent.GetAgentId()),
		Name:       strings.TrimSpace(agent.GetName()),
		Role:       strings.TrimSpace(agent.GetRole()),
		SwarmID:    strings.TrimSpace(agent.GetSwarmId()),
		ProjectID:  projectID,
		NodeID:     strings.TrimSpace(agent.GetNodeId()),
		WorkDir:    workDir,
		Harness:    strings.TrimSpace(agent.GetHarness()),
		Model:      model,
		ForumScope: forumScope,
	}
}

// ValidateRoleCard 校验单张角色卡是否满足放宽后的行数（<= MaxRoleCardLines）与字节数（<= MaxRoleCardBytes）上限。
func ValidateRoleCard(card string) error {
	trimmed := strings.TrimRight(card, "\r\n")
	if strings.TrimSpace(trimmed) == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡不能为空")
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) > MaxRoleCardLines {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡行数 %d 超出上限 %d", len(lines), MaxRoleCardLines)
	}
	if len(trimmed) > MaxRoleCardBytes {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡字节数 %d 超出上限 %d", len(trimmed), MaxRoleCardBytes)
	}
	return nil
}

// ValidateRoleCardPayload 校验 Turn-0 角色卡帧完整载荷是否满足 MaxRoleCardPayloadBytes 上限。
func ValidateRoleCardPayload(payload string) error {
	if len(payload) > MaxRoleCardPayloadBytes {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "Turn-0 角色卡载荷 %d 字节超出上限 %d", len(payload), MaxRoleCardPayloadBytes)
	}
	return nil
}

func sanitizeSelfContextValue(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if strings.ContainsAny(s, "\r\n\t") {
		s = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(s)
		s = strings.TrimSpace(s)
	}
	return s
}

func formatSelfContextValue(s string) string {
	if strings.ContainsAny(s, " \"[]") {
		return strconv.Quote(s)
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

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

// BuildRoleCardFrame 组装带首行 [self ...] 自描述环境头的 Turn-0 角色卡帧（authority_class=PLATFORM），
// 并校验角色卡行数/字节数及完整载荷容量上限。
func BuildRoleCardFrame(agent *nervv1.Agent, selfCtx SelfContext, roleHeader string, briefBody string) (*nervv1.DeliveryFrame, error) {
	trimmedRole := strings.TrimRight(roleHeader, "\r\n")
	if strings.TrimSpace(trimmedRole) != "" {
		if err := ValidateRoleCard(trimmedRole); err != nil {
			return nil, err
		}
	}
	selfLine := FormatSelfContextLine(selfCtx)
	var header string
	switch {
	case selfLine != "" && strings.TrimSpace(trimmedRole) != "":
		if strings.HasPrefix(strings.TrimLeft(trimmedRole, " \t"), "[self ") {
			header = trimmedRole
		} else {
			header = selfLine + "\n" + trimmedRole
		}
	case strings.TrimSpace(trimmedRole) != "":
		header = trimmedRole
	default:
		header = selfLine
	}
	frame := BuildPlatformRoleFrame(agent, header, briefBody)
	if err := ValidateRoleCardPayload(string(frame.GetPayload())); err != nil {
		return nil, err
	}
	return frame, nil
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
