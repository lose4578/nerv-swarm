package arbiter

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// GroundTruthPack 承载仅由客观事实组装的一手地面真相包，严禁混入旧会话自由文本聊天史或自述总结。
type GroundTruthPack struct {
	SwarmID           string                `json:"swarm_id"`
	SliceID           string                `json:"slice_id"`
	Goal              string                `json:"goal"`
	SliceBrief        string                `json:"slice_brief"`
	TargetAgent       string                `json:"target_agent"`
	TargetHarness     string                `json:"target_harness,omitempty"`
	TargetWorkDir     string                `json:"target_work_dir,omitempty"`
	TargetBranch      string                `json:"target_branch,omitempty"`
	ProcessAlive      bool                  `json:"process_alive"`
	DonePosted        bool                  `json:"done_posted"`
	Signals           []Signal              `json:"signals"`
	DiffStat          *core.WorktreeDiff    `json:"diff_stat,omitempty"`
	RecentErrors      []ErrorEvidence       `json:"recent_errors,omitempty"`
	Footprint         core.ContextFootprint `json:"footprint"`
	ArtifactRefs      []string              `json:"artifact_refs,omitempty"`
	PriorReplacements int                   `json:"prior_replacements"`
	MaxReplacements   int                   `json:"max_replacements"`
	AssembledAt       time.Time             `json:"assembled_at"`
}

// GroundTruthDeps 提供组装一手地面真相包所需的只读事实源。
type GroundTruthDeps struct {
	Store             core.Store
	Worktree          core.WorktreeManager
	Monitor           *Monitor
	PriorReplacements int
	MaxReplacements   int
	Now               func() time.Time
}

// BuildGroundTruthPack 仅从客观事实（顶层 Goal、切片 Brief、Worktree DiffStat、最近 5 条客观报错、
// 客观 ContextFootprint 与已有 artifact:// 指针）组装白纸裁判输入包，严禁读取或拼接旧 Agent 自由文本聊天史。
func BuildGroundTruthPack(ctx context.Context, deps GroundTruthDeps, alert Alert) (GroundTruthPack, error) {
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()

	pack := GroundTruthPack{
		SwarmID:           alert.SwarmID,
		SliceID:           firstNonEmpty(alert.SliceID, strings.ToLower(alert.AgentName)),
		TargetAgent:       alert.AgentName,
		TargetHarness:     alert.Harness,
		ProcessAlive:      true,
		DonePosted:        alert.DonePosted,
		Signals:           slices.Clone(alert.Signals),
		RecentErrors:      slices.Clone(alert.RecentErrors),
		Footprint:         cloneFootprint(alert.Footprint),
		PriorReplacements: deps.PriorReplacements,
		MaxReplacements:   deps.MaxReplacements,
		AssembledAt:       now,
	}

	// 1. 原始顶层 Goal（Swarm Title/Goal）。
	var targetBaseCommit string
	if deps.Monitor != nil {
		pack.Goal = deps.Monitor.SwarmGoal(alert.SwarmID)
		if alive, donePosted, ok := deps.Monitor.RuntimeStatus(alert.SwarmID, alert.AgentName); ok {
			pack.ProcessAlive = alive
			pack.DonePosted = pack.DonePosted || donePosted
		}
		if meta, ok := deps.Monitor.AgentSnapshot(alert.SwarmID, alert.AgentName); ok {
			pack.SliceBrief = meta.OriginalBrief
			pack.TargetWorkDir = meta.WorkDir
			pack.TargetBranch = meta.WorktreeBranch
			targetBaseCommit = strings.TrimSpace(meta.BaseCommit)
			if pack.TargetHarness == "" {
				pack.TargetHarness = meta.Harness
			}
			if pack.SliceID == "" {
				pack.SliceID = meta.SliceID
			}
		}
		if len(pack.RecentErrors) == 0 {
			pack.RecentErrors = deps.Monitor.RecentErrors(alert.SwarmID, alert.AgentName)
		}
		if fp, ok := deps.Monitor.Footprint(alert.SwarmID, alert.AgentName); ok && pack.Footprint.Badge == "" {
			pack.Footprint = fp
		}
		for _, uri := range deps.Monitor.ArtifactRefs(alert.SwarmID, alert.AgentName) {
			pack.ArtifactRefs = appendUniqueString(pack.ArtifactRefs, uri)
		}
	}

	var agentInfo core.AgentInfo
	hasAgentInfo := false
	if deps.Store != nil {
		if sw, err := deps.Store.GetSwarm(ctx, alert.SwarmID); err == nil {
			if pack.Goal == "" {
				pack.Goal = strings.TrimSpace(sw.Title)
			}
			if pack.TargetWorkDir == "" {
				pack.TargetWorkDir = sw.WorkDir
			}
		}
		if ag, err := deps.Store.GetAgent(ctx, alert.SwarmID, alert.AgentName); err == nil {
			agentInfo = ag
			hasAgentInfo = true
			if pack.SliceBrief == "" {
				pack.SliceBrief = strings.TrimSpace(ag.Brief)
			}
			if pack.TargetWorkDir == "" {
				pack.TargetWorkDir = ag.WorkDir
			}
			if pack.TargetBranch == "" {
				pack.TargetBranch = ag.WorktreeBranch
			}
			if pack.TargetHarness == "" {
				pack.TargetHarness = ag.Harness
			}
			if pack.Footprint.Badge == "" && ag.Footprint != nil {
				pack.Footprint = cloneFootprint(*ag.Footprint)
			}
			for _, uri := range extractArtifactURIs(ag.Brief) {
				pack.ArtifactRefs = appendUniqueString(pack.ArtifactRefs, uri)
			}
		}

		// 仅提取与当前切片（目标 Agent / SliceID / 所属频道）相关的客观 artifact:// 指针，
		// 严禁读取 msg.Text 或旧 Agent 聊天自述，亦绝不混入并行无关切片的附件。
		activeChannels := slices.Clone(pack.Footprint.ActiveChannels)
		if hasAgentInfo && agentInfo.Footprint != nil {
			for _, ch := range agentInfo.Footprint.ActiveChannels {
				activeChannels = appendUniqueString(activeChannels, ch)
			}
		}
		if res, err := deps.Store.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID: alert.SwarmID,
			Tail:    50,
		}); err == nil {
			for _, msg := range res.Messages {
				if !messageBelongsToAlertSlice(msg, alert.AgentName, pack.SliceID, activeChannels) {
					continue
				}
				if msg.SpilledURI != "" {
					if sha, pErr := core.ParseArtifactURI(msg.SpilledURI); pErr == nil {
						pack.ArtifactRefs = appendUniqueString(pack.ArtifactRefs, core.ArtifactURI(sha))
					}
				}
				for _, ref := range msg.Refs {
					if sha, pErr := core.ParseArtifactURI(ref); pErr == nil {
						pack.ArtifactRefs = appendUniqueString(pack.ArtifactRefs, core.ArtifactURI(sha))
					}
				}
				for _, link := range msg.Links {
					if sha, pErr := core.ParseArtifactURI(link); pErr == nil {
						pack.ArtifactRefs = appendUniqueString(pack.ArtifactRefs, core.ArtifactURI(sha))
					}
				}
			}
		}
	}

	// 2. 限制最近客观报错最多 5 条。
	if len(pack.RecentErrors) > DefaultMaxRecentErrors {
		pack.RecentErrors = slices.Clone(pack.RecentErrors[len(pack.RecentErrors)-DefaultMaxRecentErrors:])
	}

	// 3. 采集客观 WorktreeManager.DiffStat 摘要（优先相对切片基线提交覆盖已提交 + 未提交改动）。
	if deps.Worktree != nil && pack.TargetWorkDir != "" && deps.Worktree.IsGitRepo(pack.TargetWorkDir) {
		diffCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		var (
			diff core.WorktreeDiff
			err  error
		)
		if targetBaseCommit != "" {
			diff, err = deps.Worktree.DiffStatAgainstBase(diffCtx, pack.TargetWorkDir, targetBaseCommit)
		} else {
			diff, err = deps.Worktree.DiffStat(diffCtx, pack.TargetWorkDir)
		}
		cancel()
		if err == nil {
			d := diff
			d.ChangedFiles = slices.Clone(diff.ChangedFiles)
			pack.DiffStat = &d
		}
	}

	if pack.Goal == "" {
		pack.Goal = fmt.Sprintf("swarm:%s", alert.SwarmID)
	}
	if pack.SliceBrief == "" && hasAgentInfo {
		pack.SliceBrief = strings.TrimSpace(agentInfo.Brief)
	}
	if hasAgentInfo && (agentInfo.State == core.AgentStateStopped || agentInfo.State == core.AgentStateKilled) {
		pack.ProcessAlive = false
	}
	for _, s := range alert.Signals {
		if s.Kind == SignalAbnormalExit {
			pack.ProcessAlive = false
			break
		}
	}
	if !pack.Footprint.Badge.Valid() {
		pack.Footprint.Badge = core.HealthBadgeFresh
	}

	return pack, nil
}

// FormatPrompt 将一手地面真相包渲染为干净、结构化的只读裁判输入，不含任何旧会话聊天史。
func (p GroundTruthPack) FormatPrompt() string {
	var b strings.Builder
	b.WriteString("# Fresh Arbiter 一手地面真相包（仅客观事实，无旧会话自述）\n\n")
	fmt.Fprintf(&b, "- SwarmID: %s\n", p.SwarmID)
	fmt.Fprintf(&b, "- SliceID: %s\n", p.SliceID)
	fmt.Fprintf(&b, "- 目标成员: %s (harness=%s)\n", p.TargetAgent, firstNonEmpty(p.TargetHarness, "unknown"))
	if p.TargetBranch != "" {
		fmt.Fprintf(&b, "- 工作树分支: %s (dir=%s)\n", p.TargetBranch, p.TargetWorkDir)
	} else if p.TargetWorkDir != "" {
		fmt.Fprintf(&b, "- 工作目录: %s\n", p.TargetWorkDir)
	}
	procState := "alive"
	if !p.ProcessAlive {
		procState = "stopped"
	}
	fmt.Fprintf(&b, "- 进程状态: %s\n", procState)
	fmt.Fprintf(&b, "- 结单状态: done_posted=%v\n", p.DonePosted)
	fmt.Fprintf(&b, "- 本切片累计换血: %d/%d\n\n", p.PriorReplacements, p.MaxReplacements)

	fmt.Fprintf(&b, "## 1. 原始顶层 Goal\n%s\n\n", p.Goal)
	fmt.Fprintf(&b, "## 2. 当前切片 Brief\n%s\n\n", firstNonEmpty(p.SliceBrief, "(未记录切片 Brief)"))

	b.WriteString("## 3. 触发的客观旁路信号\n")
	if len(p.Signals) == 0 {
		b.WriteString("- (无)\n")
	} else {
		for _, s := range p.Signals {
			fmt.Fprintf(&b, "- [%s/%s hard=%v] %s\n", s.Layer, s.Kind, s.Hard, s.Detail)
		}
	}
	b.WriteByte('\n')

	b.WriteString("## 4. 客观 ContextFootprint\n")
	compactStr := "unknown"
	if p.Footprint.CompactCount != nil {
		compactStr = fmt.Sprintf("%d", *p.Footprint.CompactCount)
	}
	fillStr := "unknown"
	if p.Footprint.FillRatio != nil {
		fillStr = fmt.Sprintf("%.2f", *p.Footprint.FillRatio)
	}
	fmt.Fprintf(&b, "- badge=%s | age_turns=%d | error_streak=%d | compact_count=%s | fill_ratio=%s\n",
		p.Footprint.Badge, p.Footprint.AgeTurns, p.Footprint.ErrorStreak, compactStr, fillStr)
	if p.Footprint.LastErrorFingerprint != "" {
		fmt.Fprintf(&b, "- last_error_fingerprint=%s\n", p.Footprint.LastErrorFingerprint)
	}
	if len(p.Footprint.TouchedPaths) > 0 {
		fmt.Fprintf(&b, "- touched_paths=%s\n", strings.Join(p.Footprint.TouchedPaths, ", "))
	}
	b.WriteByte('\n')

	b.WriteString("## 5. 客观 Worktree DiffStat 摘要\n")
	if p.DiffStat == nil {
		b.WriteString("- (非 Git 工作树或暂无差异统计)\n\n")
	} else {
		fmt.Fprintf(&b, "- dirty=%v | +%d / -%d | files=%s\n\n",
			p.DiffStat.Dirty, p.DiffStat.Insertions, p.DiffStat.Deletions,
			firstNonEmpty(strings.Join(p.DiffStat.ChangedFiles, ", "), "(none)"))
	}

	b.WriteString("## 6. 最近客观错误指纹与原始报错（最多 5 条）\n")
	if len(p.RecentErrors) == 0 {
		b.WriteString("- (无)\n\n")
	} else {
		for i, ev := range p.RecentErrors {
			fmt.Fprintf(&b, "%d. [fp=%s cmd=%s] %s\n", i+1, ev.Fingerprint, firstNonEmpty(ev.Command, "unknown"), ev.RawError)
		}
		b.WriteByte('\n')
	}

	b.WriteString("## 7. 已有客观 artifact:// 指针（可按需 recall 查看）\n")
	if len(p.ArtifactRefs) == 0 {
		b.WriteString("- (无)\n")
	} else {
		for _, uri := range p.ArtifactRefs {
			fmt.Fprintf(&b, "- %s\n", uri)
		}
	}

	b.WriteString("\n请仅依据上述一手客观事实调用 verdict 工具提交四选一裁决（continue | nudge | replace_with_ground_truth | escalate_human）。\n")
	return b.String()
}

// ReplacementPromptParams 描述换血派生全新干净 Worker 的一手地面真相要素。
type ReplacementPromptParams struct {
	SwarmID             string
	SliceID             string
	NewAgentName        string
	OldAgentName        string
	Role                core.AgentRole
	Depth               int
	Workspace           core.WorkspaceMode
	WorkDir             string
	Branch              string
	BaseCommit          string
	ReplaceBase         core.ReplaceBase
	Goal                string
	OriginalBrief       string
	GroundTruthBrief    string
	SnapshotArtifactURI string
}

// FormatReplacementPrompt 仅凭一手原始目标、Arbiter 地面真相交接、新 worktree 分支与快照 diff 指针
// 组装新 Worker 启动提示词，绝不复制旧 Agent 的自由文本总结。
func FormatReplacementPrompt(p ReplacementPromptParams) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[self swarm=%s name=%s role=%s depth=%d work_dir=%s workspace=%s",
		p.SwarmID, p.NewAgentName, p.Role, p.Depth, p.WorkDir, p.Workspace)
	if p.Branch != "" {
		fmt.Fprintf(&b, " branch=%s", p.Branch)
	}
	b.WriteString("]\n")
	fmt.Fprintf(&b, "[ground_truth_replacement slice=%s replaced=%s replace_base=%s]\n",
		p.SliceID, p.OldAgentName, p.ReplaceBase)
	if strings.TrimSpace(p.Goal) != "" {
		fmt.Fprintf(&b, "原始顶层目标：%s\n", strings.TrimSpace(p.Goal))
	}
	if strings.TrimSpace(p.OriginalBrief) != "" {
		fmt.Fprintf(&b, "历史任务摘要（原 Brief，仅供参考）：%s\n", strings.TrimSpace(p.OriginalBrief))
	}
	if p.Branch != "" {
		fmt.Fprintf(&b, "新独立工作树分支：%s（基线提交：%s）\n", p.Branch, firstNonEmpty(p.BaseCommit, "HEAD"))
	}
	if strings.TrimSpace(p.SnapshotArtifactURI) != "" {
		fmt.Fprintf(&b, "旧现场快照 Diff 指针：%s（按需 recall 查看）\n", strings.TrimSpace(p.SnapshotArtifactURI))
	}
	fmt.Fprintf(&b, "\n现行指令（Fresh Arbiter 地面真相交接，以此为准）：\n%s", strings.TrimSpace(p.GroundTruthBrief))
	return b.String()
}

// ClampLines 将多行文本严格裁剪至不超过 maxLines 个非空行（用于保证 nudge ≤ 3 行）。
func ClampLines(text string, maxLines int) string {
	if maxLines <= 0 {
		return ""
	}
	rawLines := strings.Split(strings.ReplaceAll(strings.TrimSpace(text), "\r\n", "\n"), "\n")
	kept := make([]string, 0, min(len(rawLines), maxLines))
	for _, line := range rawLines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		kept = append(kept, trimmed)
		if len(kept) == maxLines {
			break
		}
	}
	return strings.Join(kept, "\n")
}

// messageBelongsToAlertSlice 判定一条群板消息是否属于当前待裁决切片（发送者、被点名目标、
// 同切片历史换血成员或目标所属私聊/活跃频道），彻底隔离并行无关切片的附件引用。
func messageBelongsToAlertSlice(msg core.Message, targetAgent, sliceID string, activeChannels []string) bool {
	if matchesSliceMember(msg.SenderName, targetAgent, sliceID) {
		return true
	}
	for _, m := range msg.Mentions {
		if matchesSliceMember(m, targetAgent, sliceID) {
			return true
		}
	}
	ch := strings.TrimSpace(msg.Channel)
	if ch == "" {
		return false
	}
	if a, b, _ := core.ParseDMChannel(ch); a != "" {
		if matchesSliceMember(a, targetAgent, sliceID) || (b != "" && matchesSliceMember(b, targetAgent, sliceID)) {
			return true
		}
	}
	for _, ac := range activeChannels {
		if trimmed := strings.TrimSpace(ac); trimmed != "" && strings.EqualFold(trimmed, ch) {
			return true
		}
	}
	return false
}

func matchesSliceMember(name, targetAgent, sliceID string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" {
		return false
	}
	if t := strings.ToLower(strings.TrimSpace(targetAgent)); t != "" && n == t {
		return true
	}
	if s := strings.ToLower(strings.TrimSpace(sliceID)); s != "" {
		if n == s {
			return true
		}
		// 匹配同切片历史换血成员（形如 <sliceID>-r1、<sliceID>-r2）。
		prefix := s + "-r"
		if strings.HasPrefix(n, prefix) && len(n) > len(prefix) {
			allDigits := true
			for i := len(prefix); i < len(n); i++ {
				if n[i] < '0' || n[i] > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				return true
			}
		}
	}
	return false
}
