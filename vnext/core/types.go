package core

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	// ErrNotFound 表示目标实体不存在。
	ErrNotFound = errors.New("目标不存在")
	// ErrAlreadyExists 表示目标实体已存在。
	ErrAlreadyExists = errors.New("目标已存在")
	// ErrInvalidArgument 表示调用参数非法。
	ErrInvalidArgument = errors.New("参数非法")
	// ErrUnsupported 表示当前驱动或能力不支持该操作。
	ErrUnsupported = errors.New("不支持该能力")
	// ErrNotGitRepo 表示目标目录不是 Git 仓库。
	ErrNotGitRepo = errors.New("目录不是 Git 仓库")
	// ErrDirtyWorktree 表示工作树存在未提交修改，默认拒绝破坏性清理。
	ErrDirtyWorktree = errors.New("工作树存在未提交改动")
)

// AgentState 描述 Agent 生命周期运行态。
type AgentState string

const (
	AgentStateWorking AgentState = "working"
	AgentStateWaiting AgentState = "waiting"
	AgentStateStopped AgentState = "stopped"
	AgentStateKilled  AgentState = "killed"
)

// Valid 报告 AgentState 是否有效。
func (s AgentState) Valid() bool {
	switch s {
	case AgentStateWorking, AgentStateWaiting, AgentStateStopped, AgentStateKilled:
		return true
	default:
		return false
	}
}

// AgentRole 描述蜂群成员的职责角色。
type AgentRole string

const (
	AgentRoleCoordinator AgentRole = "coordinator"
	AgentRoleWorker      AgentRole = "worker"
	AgentRoleVerifier    AgentRole = "verifier"
	AgentRoleArbiter     AgentRole = "arbiter"
)

// Valid 报告 AgentRole 是否有效。
func (r AgentRole) Valid() bool {
	switch r {
	case AgentRoleCoordinator, AgentRoleWorker, AgentRoleVerifier, AgentRoleArbiter:
		return true
	default:
		return false
	}
}

// ForkMode 诚实声明会话分叉的真实底层模式。
type ForkMode string

const (
	ForkModeNativeSession      ForkMode = "native_session"
	ForkModeGroundTruthHandoff ForkMode = "ground_truth_handoff"
)

// Valid 报告 ForkMode 是否有效。
func (m ForkMode) Valid() bool {
	return m == ForkModeNativeSession || m == ForkModeGroundTruthHandoff
}

// WorkspaceMode 描述 Agent 工作区隔离方式。
type WorkspaceMode string

const (
	WorkspaceModeWorktree WorkspaceMode = "worktree"
	WorkspaceModeInherit  WorkspaceMode = "inherit"
)

// Valid 报告 WorkspaceMode 是否有效。
func (m WorkspaceMode) Valid() bool {
	return m == WorkspaceModeWorktree || m == WorkspaceModeInherit
}

// NormalizeWorkspaceMode 归一化工作区模式（空值默认 inherit，share 映射为 worktree，非法值直接报错）。
func NormalizeWorkspaceMode(raw string) (WorkspaceMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(WorkspaceModeInherit):
		return WorkspaceModeInherit, nil
	case string(WorkspaceModeWorktree), "share":
		return WorkspaceModeWorktree, nil
	default:
		return "", fmt.Errorf("%w: 未知工作区模式 %q", ErrInvalidArgument, raw)
	}
}

// HealthBadge 表示基于客观旁路指标计算出的上下文新鲜度标牌。
type HealthBadge string

const (
	HealthBadgeFresh HealthBadge = "FRESH"
	HealthBadgeWarm  HealthBadge = "WARM"
	HealthBadgeAging HealthBadge = "AGING"
	HealthBadgeStale HealthBadge = "STALE"
)

// Valid 报告 HealthBadge 是否有效。
func (b HealthBadge) Valid() bool {
	switch b {
	case HealthBadgeFresh, HealthBadgeWarm, HealthBadgeAging, HealthBadgeStale:
		return true
	default:
		return false
	}
}

// ContextFootprint 记录运行时旁路采集的二维亲和性与上下文新鲜度指标。
// CompactCount 与 FillRatio 在当前驱动未提供原生观测事实时必须保持 nil（诚实表达 unknown）。
type ContextFootprint struct {
	OwnedScope           string      `json:"owned_scope,omitempty"`
	TouchedPaths         []string    `json:"touched_paths,omitempty"`
	ActiveChannels       []string    `json:"active_channels,omitempty"`
	AgeTurns             int         `json:"age_turns"`
	ErrorStreak          int         `json:"error_streak"`
	LastErrorFingerprint string      `json:"last_error_fingerprint,omitempty"`
	LastProgressAt       *time.Time  `json:"last_progress_at,omitempty"`
	CompactCount         *int        `json:"compact_count,omitempty"`
	FillRatio            *float64    `json:"fill_ratio,omitempty"`
	Badge                HealthBadge `json:"badge"`
}

// SwarmStatus 描述蜂群整体状态。
type SwarmStatus string

const (
	SwarmStatusActive  SwarmStatus = "active"
	SwarmStatusStopped SwarmStatus = "stopped"
)

// SwarmInfo 描述一个蜂群实例的持久化元数据。
type SwarmInfo struct {
	ID        string      `json:"id"`
	Title     string      `json:"title,omitempty"`
	WorkDir   string      `json:"work_dir"`
	OwnerID   string      `json:"owner_id"`
	Status    SwarmStatus `json:"status"`
	CreatedAt time.Time   `json:"created_at"`
	UpdatedAt time.Time   `json:"updated_at"`
}

// AgentInfo 描述蜂群中单个 Agent 的实时与持久化状态。
type AgentInfo struct {
	ID             string            `json:"id"`
	SwarmID        string            `json:"swarm_id"`
	Name           string            `json:"name"`
	Role           AgentRole         `json:"role"`
	State          AgentState        `json:"state"`
	ParentName     string            `json:"parent_name,omitempty"`
	Depth          int               `json:"depth"`
	OwnerID        string            `json:"owner_id"`
	NodeID         string            `json:"node_id,omitempty"`
	Harness        string            `json:"harness"`
	Model          string            `json:"model,omitempty"`
	Effort         string            `json:"effort,omitempty"`
	Workspace      WorkspaceMode     `json:"workspace"`
	WorkDir        string            `json:"work_dir"`
	WorktreeBranch string            `json:"worktree_branch,omitempty"`
	SessionID      string            `json:"session_id,omitempty"`
	ForkFrom       string            `json:"fork_from,omitempty"`
	ForkMode       ForkMode          `json:"fork_mode,omitempty"`
	Brief          string            `json:"brief,omitempty"`
	Footprint      *ContextFootprint `json:"footprint,omitempty"`
	LastSeq        int64             `json:"last_seq,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

// Message 表示蜂群顺序消息流中的一条记录。
type Message struct {
	Seq        int64     `json:"seq"`
	SwarmID    string    `json:"swarm_id"`
	Channel    string    `json:"channel,omitempty"`
	SenderName string    `json:"sender_name"`
	ActorID    string    `json:"actor_id"`
	OwnerID    string    `json:"owner_id"`
	Mentions   []string  `json:"mentions,omitempty"`
	Text       string    `json:"text"`
	Summary    string    `json:"summary,omitempty"`
	SpilledURI string    `json:"spilled_uri,omitempty"`
	Links      []string  `json:"links,omitempty"`
	Refs       []string  `json:"refs,omitempty"`
	Done       bool      `json:"done,omitempty"`
	MemoryNote string    `json:"memory_note,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// Artifact 表示按 SHA-256 内容寻址落盘的溢出载荷或附件对象。
type Artifact struct {
	SHA256      string    `json:"sha256"`
	URI         string    `json:"uri"`
	SwarmID     string    `json:"swarm_id,omitempty"`
	OwnerID     string    `json:"owner_id,omitempty"`
	ContentType string    `json:"content_type,omitempty"`
	Filename    string    `json:"filename,omitempty"`
	Size        int64     `json:"size"`
	Data        []byte    `json:"-"`
	CreatedAt   time.Time `json:"created_at"`
}

// ArtifactURI 根据 SHA-256 十六进制摘要构造标准 artifact:// URI。
func ArtifactURI(sha256Hex string) string {
	return "artifact://" + strings.ToLower(strings.TrimSpace(sha256Hex))
}

// ParseArtifactURI 从 artifact://<sha256> 或裸 64 位十六进制 SHA-256 提取并校验规范摘要。
func ParseArtifactURI(uriOrHex string) (string, error) {
	raw := strings.TrimSpace(uriOrHex)
	raw = strings.TrimPrefix(raw, "artifact://")
	if len(raw) != 64 {
		return "", fmt.Errorf("%w: 非法 artifact SHA-256 摘要 %q", ErrInvalidArgument, uriOrHex)
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return "", fmt.Errorf("%w: 非法 artifact 十六进制摘要 %q", ErrInvalidArgument, uriOrHex)
	}
	return strings.ToLower(raw), nil
}

// MemoryEntry 表示结案沉淀并带溯源引用的项目活记忆条目。
type MemoryEntry struct {
	ID         string    `json:"id"`
	URI        string    `json:"uri,omitempty"`
	ProjectID  string    `json:"project_id"`
	SwarmID    string    `json:"swarm_id,omitempty"`
	OwnerID    string    `json:"owner_id,omitempty"`
	Author     string    `json:"author,omitempty"`
	Note       string    `json:"note"`
	SourceRefs []string  `json:"source_refs,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// MemoryURI 根据记忆 ID 构造标准 mem:// URI。
func MemoryURI(id string) string {
	return "mem://" + strings.TrimSpace(id)
}

// DebateStatus 表示异步盲评或辩论合议的执行状态。
type DebateStatus string

const (
	DebateStatusRunning  DebateStatus = "running"
	DebateStatusDone     DebateStatus = "done"
	DebateStatusFailed   DebateStatus = "failed"
	DebateStatusTimedOut DebateStatus = "timed_out"
)

// Valid 报告 DebateStatus 是否有效。
func (s DebateStatus) Valid() bool {
	switch s {
	case DebateStatusRunning, DebateStatusDone, DebateStatusFailed, DebateStatusTimedOut:
		return true
	default:
		return false
	}
}

// DebateParticipant 描述盲评/辩论的单个异构只读参评者及其立场产出。
type DebateParticipant struct {
	Name        string     `json:"name"`
	Harness     string     `json:"harness,omitempty"`
	Model       string     `json:"model,omitempty"`
	Effort      string     `json:"effort,omitempty"`
	NodeID      string     `json:"node_id,omitempty"`
	Round       int        `json:"round,omitempty"`
	Position    string     `json:"position,omitempty"`
	ArtifactURI string     `json:"artifact_uri,omitempty"`
	DurationMs  int64      `json:"duration_ms,omitempty"`
	SubmittedAt *time.Time `json:"submitted_at,omitempty"`
	Error       string     `json:"error,omitempty"`
}

// Debate 描述一次异步异构盲评或辩论合议任务。
type Debate struct {
	ID           string              `json:"id"`
	SwarmID      string              `json:"swarm_id"`
	OwnerID      string              `json:"owner_id"`
	Topic        string              `json:"topic"`
	Channel      string              `json:"channel"`
	Blind        bool                `json:"blind"`
	Rounds       int                 `json:"rounds"`
	ContextRefs  []string            `json:"context_refs,omitempty"`
	Participants []DebateParticipant `json:"participants"`
	Status       DebateStatus        `json:"status"`
	Summary      string              `json:"summary,omitempty"`
	ResultURI    string              `json:"result_uri,omitempty"`
	CreatedAt    time.Time           `json:"created_at"`
	UpdatedAt    time.Time           `json:"updated_at"`
	CompletedAt  *time.Time          `json:"completed_at,omitempty"`
}

// ArbiterDecision 限定 Fresh Arbiter 的四选一裁决动作。
type ArbiterDecision string

const (
	ArbiterDecisionContinue               ArbiterDecision = "continue"
	ArbiterDecisionNudge                  ArbiterDecision = "nudge"
	ArbiterDecisionReplaceWithGroundTruth ArbiterDecision = "replace_with_ground_truth"
	ArbiterDecisionEscalateHuman          ArbiterDecision = "escalate_human"
)

// Valid 报告 ArbiterDecision 是否有效。
func (d ArbiterDecision) Valid() bool {
	switch d {
	case ArbiterDecisionContinue, ArbiterDecisionNudge, ArbiterDecisionReplaceWithGroundTruth, ArbiterDecisionEscalateHuman:
		return true
	default:
		return false
	}
}

// ReplaceBase 指定换血时新 worktree 的起点基线（保留快照或回滚基线提交）。
type ReplaceBase string

const (
	ReplaceBaseSnapshot   ReplaceBase = "snapshot"
	ReplaceBaseBaseCommit ReplaceBase = "base_commit"
)

// Valid 报告 ReplaceBase 是否有效。
func (b ReplaceBase) Valid() bool {
	return b == ReplaceBaseSnapshot || b == ReplaceBaseBaseCommit
}

// ArbiterVerdict 表示 Fresh Arbiter 查看一手地面真相后出具的结构化裁决。
type ArbiterVerdict struct {
	Decision         ArbiterDecision `json:"decision"`
	Reason           string          `json:"reason"`
	ReplaceBase      ReplaceBase     `json:"replace_base,omitempty"`
	NudgeText        string          `json:"nudge_text,omitempty"`
	GroundTruthBrief string          `json:"ground_truth_brief,omitempty"`
	HumanQuestion    string          `json:"human_question,omitempty"`
	IssuedAt         time.Time       `json:"issued_at,omitempty"`
}

// Validate 校验裁判裁决枚举与必填字段一致性。
func (v ArbiterVerdict) Validate() error {
	if !v.Decision.Valid() {
		return fmt.Errorf("%w: 非法裁决类型 %q", ErrInvalidArgument, v.Decision)
	}
	if strings.TrimSpace(v.Reason) == "" {
		return fmt.Errorf("%w: 裁决原因 reason 不能为空", ErrInvalidArgument)
	}
	switch v.Decision {
	case ArbiterDecisionNudge:
		if strings.TrimSpace(v.NudgeText) == "" {
			return fmt.Errorf("%w: nudge 裁决必须提供 nudge_text", ErrInvalidArgument)
		}
	case ArbiterDecisionReplaceWithGroundTruth:
		if v.ReplaceBase != "" && !v.ReplaceBase.Valid() {
			return fmt.Errorf("%w: 非法换血基线 replace_base %q", ErrInvalidArgument, v.ReplaceBase)
		}
		if strings.TrimSpace(v.GroundTruthBrief) == "" {
			return fmt.Errorf("%w: replace_with_ground_truth 裁决必须提供 ground_truth_brief", ErrInvalidArgument)
		}
	case ArbiterDecisionEscalateHuman:
		if strings.TrimSpace(v.HumanQuestion) == "" {
			return fmt.Errorf("%w: escalate_human 裁决必须提供 human_question", ErrInvalidArgument)
		}
	}
	return nil
}

// ArbiterRecord 描述单次 Fresh Arbiter 裁决的持久化与跨层共享可观测记录。
type ArbiterRecord struct {
	ID                string          `json:"id"`
	SwarmID           string          `json:"swarm_id"`
	SliceID           string          `json:"slice_id,omitempty"`
	TargetAgent       string          `json:"target_agent"`
	ArbiterName       string          `json:"arbiter_name,omitempty"`
	ArbiterHarness    string          `json:"arbiter_harness,omitempty"`
	TriggerLayer      string          `json:"trigger_layer,omitempty"`
	TriggerKind       string          `json:"trigger_kind,omitempty"`
	TriggerReason     string          `json:"trigger_reason,omitempty"`
	Decision          ArbiterDecision `json:"decision,omitempty"`
	Reason            string          `json:"reason,omitempty"`
	ReplaceBase       ReplaceBase     `json:"replace_base,omitempty"`
	SnapshotCommit    string          `json:"snapshot_commit,omitempty"`
	SnapshotArtifact  string          `json:"snapshot_artifact,omitempty"`
	ReplacementAgent  string          `json:"replacement_agent,omitempty"`
	ReplacementBranch string          `json:"replacement_branch,omitempty"`
	EscalatedTo       string          `json:"escalated_to,omitempty"`
	DurationMs        int64           `json:"duration_ms,omitempty"`
	Error             string          `json:"error,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
}

// ArbiterEscalation 描述 Fresh Arbiter 聚合后发往上级管理节点（parent 或 coordinator）的待处理升级事项。
type ArbiterEscalation struct {
	ID           string     `json:"id"`
	SwarmID      string     `json:"swarm_id"`
	SliceID      string     `json:"slice_id,omitempty"`
	TargetAgent  string     `json:"target_agent"`
	EscalatedTo  string     `json:"escalated_to,omitempty"`
	Question     string     `json:"question"`
	Reason       string     `json:"reason,omitempty"`
	ArtifactRefs []string   `json:"artifact_refs,omitempty"`
	Resolved     bool       `json:"resolved"`
	ResolvedAt   *time.Time `json:"resolved_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

// HarnessCapability 描述单个节点上某个异构 Harness 的实测可用能力。
type HarnessCapability struct {
	Name              string   `json:"name"`
	Available         bool     `json:"available"`
	UnavailableReason string   `json:"unavailable_reason,omitempty"`
	Binary            string   `json:"binary,omitempty"`
	Version           string   `json:"version,omitempty"`
	Models            []string `json:"models,omitempty"`
	NativeFork        bool     `json:"native_fork"`
	NativeSteer       bool     `json:"native_steer"`
}

// PoolNode 描述本机或跨机透明算力池中的一个执行节点。
type PoolNode struct {
	NodeID       string              `json:"node_id"`
	Name         string              `json:"name,omitempty"`
	Local        bool                `json:"local"`
	Online       bool                `json:"online"`
	OS           string              `json:"os,omitempty"`
	Arch         string              `json:"arch,omitempty"`
	Harnesses    []HarnessCapability `json:"harnesses,omitempty"`
	ActiveAgents int                 `json:"active_agents"`
	MaxAgents    int                 `json:"max_agents,omitempty"`
	LastSeenAt   time.Time           `json:"last_seen_at,omitempty"`
}
