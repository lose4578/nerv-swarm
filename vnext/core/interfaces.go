package core

import (
	"context"
	"time"
)

// SpawnRequest 定义受管 Agent 会话的最小启动参数（零 OpKey / nervv1 泄漏）。
type SpawnRequest struct {
	SwarmID        string            `json:"swarm_id"`
	AgentID        string            `json:"agent_id"`
	AgentName      string            `json:"agent_name"`
	Role           AgentRole         `json:"role"`
	NodeID         string            `json:"node_id,omitempty"`
	Harness        string            `json:"harness"`
	Model          string            `json:"model,omitempty"`
	Effort         string            `json:"effort,omitempty"`
	WorkDir        string            `json:"work_dir"`
	MCPEndpointURL string            `json:"mcp_endpoint_url,omitempty"`
	SystemPrompt   string            `json:"system_prompt,omitempty"`
	InitialPrompt  string            `json:"initial_prompt,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	UseHolder      bool              `json:"use_holder,omitempty"`
	ReadOnly       bool              `json:"read_only,omitempty"`
}

// SessionHandle 表示底层 Harness 运行会话的轻量不透明句柄。
type SessionHandle struct {
	AgentID   string   `json:"agent_id"`
	NodeID    string   `json:"node_id,omitempty"`
	Harness   string   `json:"harness"`
	SessionID string   `json:"session_id"`
	ForkMode  ForkMode `json:"fork_mode,omitempty"`
	HolderUDS string   `json:"holder_uds,omitempty"`
}

// ForkRequest 定义从已有会话分叉或退化为地面真相交接派生新会话的参数。
type ForkRequest struct {
	Source       SessionHandle `json:"source"`
	Spawn        SpawnRequest  `json:"spawn"`
	HandoffBrief string        `json:"handoff_brief,omitempty"`
}

// TurnRequest 定义向受管会话发送单个回合的最小载荷。
type TurnRequest struct {
	Prompt     string `json:"prompt"`
	SystemNote string `json:"system_note,omitempty"`
}

// RunnerEventKind 标识底层驱动向上汇报的客观事实事件类别。
type RunnerEventKind string

const (
	RunnerEventTurnStarted RunnerEventKind = "turn_started"
	RunnerEventTurnDone    RunnerEventKind = "turn_done"
	RunnerEventTurnFailed  RunnerEventKind = "turn_failed"
	RunnerEventOutputDelta RunnerEventKind = "output_delta"
	RunnerEventToolCall    RunnerEventKind = "tool_call"
	RunnerEventCompacted   RunnerEventKind = "compacted"
	RunnerEventUsage       RunnerEventKind = "usage"
	RunnerEventExited      RunnerEventKind = "exited"
)

// RunnerEvent 表示驱动运行时产出的标准化旁路事件。
type RunnerEvent struct {
	Kind                 RunnerEventKind `json:"kind"`
	AgentID              string          `json:"agent_id"`
	Harness              string          `json:"harness"`
	TurnID               string          `json:"turn_id,omitempty"`
	Text                 string          `json:"text,omitempty"`
	Error                string          `json:"error,omitempty"`
	ToolName             string          `json:"tool_name,omitempty"`
	ToolArgs             string          `json:"tool_args,omitempty"`
	ExitCode             int             `json:"exit_code,omitempty"`
	CompactCount         *int            `json:"compact_count,omitempty"`
	FillRatio            *float64        `json:"fill_ratio,omitempty"`
	UsageScope           UsageScope      `json:"usage_scope,omitempty"`
	InputTokens          int64           `json:"input_tokens,omitempty"`
	OutputTokens         int64           `json:"output_tokens,omitempty"`
	ContextWindow        int64           `json:"context_window,omitempty"`
	BillableInputTokens  int64           `json:"billable_input_tokens,omitempty"`
	BillableOutputTokens int64           `json:"billable_output_tokens,omitempty"`
	CacheReadTokens      int64           `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens     int64           `json:"cache_write_tokens,omitempty"`
	CostUSD              *float64        `json:"cost_usd,omitempty"`
	ObservedAt           time.Time       `json:"observed_at"`
}

// Runner 是面向 vNext 上层屏蔽异构驱动与旧 SPI 细节的极简执行器接口。
type Runner interface {
	Spawn(ctx context.Context, req SpawnRequest) (SessionHandle, error)
	Fork(ctx context.Context, req ForkRequest) (SessionHandle, error)
	SendTurn(ctx context.Context, handle SessionHandle, req TurnRequest) (string, error)
	CancelTurn(ctx context.Context, handle SessionHandle, turnID string) error
	Kill(ctx context.Context, handle SessionHandle) error
	Events(ctx context.Context, handle SessionHandle) (<-chan RunnerEvent, error)
	SupportsNativeFork(harness string) bool
	Harnesses(ctx context.Context) ([]HarnessCapability, error)
}

// ReattachRequest 定义重附着存活 nerv-holder 套接字恢复受管会话的最小参数（零 SPI/protobuf 泄漏）。
type ReattachRequest struct {
	SwarmID   string    `json:"swarm_id"`
	AgentID   string    `json:"agent_id"`
	AgentName string    `json:"agent_name"`
	Role      AgentRole `json:"role,omitempty"`
	NodeID    string    `json:"node_id,omitempty"`
	Harness   string    `json:"harness"`
	SessionID string    `json:"session_id,omitempty"`
	HolderUDS string    `json:"holder_uds"`
	ReadOnly  bool      `json:"read_only,omitempty"`
}

// ResumeRequest 定义基于驱动原生 SessionID 恢复既有会话（保留 Prompt Cache）的参数。
type ResumeRequest struct {
	Spawn           SpawnRequest `json:"spawn"`
	NativeSessionID string       `json:"native_session_id"`
}

// SessionResumer 为核心 Runner 的低侵入可选扩展接口，供支持 holder 跨重启重附着或原生会话恢复的执行器实现。
type SessionResumer interface {
	Reattach(ctx context.Context, req ReattachRequest) (SessionHandle, error)
	Resume(ctx context.Context, req ResumeRequest) (SessionHandle, error)
}

// SessionDetacher 为核心 Runner 的低侵入可选扩展接口，支持热重启退出时仅断开 holder 控制连接并保留受管进程树存活。
type SessionDetacher interface {
	Detach(ctx context.Context, handle SessionHandle) error
}

// ReadMessagesQuery 定义顺序消息流的增量游标、定点回溯或尾部读取条件。
type ReadMessagesQuery struct {
	SwarmID            string  `json:"swarm_id"`
	Channel            string  `json:"channel,omitempty"`
	ViewerName         string  `json:"viewer_name,omitempty"`
	IncludeAllChannels bool    `json:"include_all_channels,omitempty"`
	Since              int64   `json:"since,omitempty"`
	Seqs               []int64 `json:"seqs,omitempty"`
	Tail               int     `json:"tail,omitempty"`
	Limit              int     `json:"limit,omitempty"`
}

// ReadMessagesResult 始终返回权威 Head 游标以遵循截断游标铁律。
type ReadMessagesResult struct {
	Messages  []Message `json:"messages"`
	Head      int64     `json:"head"`
	Truncated bool      `json:"truncated,omitempty"`
}

// Store 定义消息流、SHA-256 对象柜、项目活记忆与状态持久化的极简存储契约。
type Store interface {
	AppendMessage(ctx context.Context, msg Message) (Message, error)
	ReadMessages(ctx context.Context, q ReadMessagesQuery) (ReadMessagesResult, error)
	HeadSeq(ctx context.Context, swarmID string) (int64, error)

	PutArtifact(ctx context.Context, art Artifact) (Artifact, error)
	GetArtifact(ctx context.Context, sha256OrURI string) (Artifact, error)

	AddMemory(ctx context.Context, entry MemoryEntry) (MemoryEntry, error)
	SearchMemory(ctx context.Context, projectID, query string, limit int) ([]MemoryEntry, error)
	GetMemory(ctx context.Context, id string) (MemoryEntry, error)

	SaveSwarm(ctx context.Context, swarm SwarmInfo) error
	GetSwarm(ctx context.Context, swarmID string) (SwarmInfo, error)
	ListSwarms(ctx context.Context) ([]SwarmInfo, error)

	SaveAgent(ctx context.Context, agent AgentInfo) error
	GetAgent(ctx context.Context, swarmID, name string) (AgentInfo, error)
	ListAgents(ctx context.Context, swarmID string) ([]AgentInfo, error)

	SaveDebate(ctx context.Context, debate Debate) error
	GetDebate(ctx context.Context, debateID string) (Debate, error)
	ListDebates(ctx context.Context, swarmID string) ([]Debate, error)

	SaveArbiterRecord(ctx context.Context, rec ArbiterRecord) error
	ListArbiterRecords(ctx context.Context, swarmID string) ([]ArbiterRecord, error)
	SaveEscalation(ctx context.Context, esc ArbiterEscalation) error
	ListEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]ArbiterEscalation, error)
	ResolveEscalationsBefore(ctx context.Context, swarmID string, before time.Time) (int, error)

	SaveRoom(ctx context.Context, room Room) error
	GetRoom(ctx context.Context, roomID string) (Room, error)
	ListRooms(ctx context.Context, swarmID string) ([]Room, error)
	AppendRoomMessage(ctx context.Context, msg RoomMessage) (RoomMessage, error)
	ListRoomMessages(ctx context.Context, roomID string, sinceSeq uint64, limit int) ([]RoomMessage, uint64, error)

	SaveForumThread(ctx context.Context, thread ForumThread) error
	GetForumThread(ctx context.Context, threadID string) (ForumThread, error)
	ListForumThreads(ctx context.Context, projectID, category, status string, limit int) ([]ForumThread, error)
	SearchForumThreads(ctx context.Context, projectID, query string, limit int) ([]ForumThread, error)
	AppendForumReply(ctx context.Context, reply ForumReply) (ForumReply, error)
	ListForumReplies(ctx context.Context, threadID string, sinceSeq uint64, limit int) ([]ForumReply, uint64, error)

	Close() error
}

// UsageStore 为可选的遥测台账持久化扩展接口（独立于核心 Store，保持既有实现零破坏）。
type UsageStore interface {
	RecordUsage(ctx context.Context, rec UsageRecord) error
	GetSwarmUsage(ctx context.Context, swarmID string) (UsageSummary, map[string]UsageSummary, error)
	ListUsageRecords(ctx context.Context, swarmID, agentName string) ([]UsageRecord, error)
}

// WorktreeInfo 描述单个隔离 Git worktree 的路径与分支元信息。
type WorktreeInfo struct {
	RepoDir    string `json:"repo_dir"`
	Dir        string `json:"dir"`
	Branch     string `json:"branch"`
	BaseCommit string `json:"base_commit"`
}

// WorktreeDiff 描述工作树的客观变更摘要（供 ContextFootprint 与 Arbiter 消费）。
type WorktreeDiff struct {
	ChangedFiles []string `json:"changed_files,omitempty"`
	Insertions   int      `json:"insertions"`
	Deletions    int      `json:"deletions"`
	Dirty        bool     `json:"dirty"`
}

// WorktreeSnapshot 描述换血保护现场生成的 Git 快照提交与真实 diff。
type WorktreeSnapshot struct {
	CommitSHA string `json:"commit_sha"`
	Diff      string `json:"diff"`
	Dirty     bool   `json:"dirty"`
}

// WorktreePatch 描述工作树相对基线提交的只读 unified diff 导出结果（供观察窗与 TUI 浮层预览）。
type WorktreePatch struct {
	BaseCommit string `json:"base_commit,omitempty"`
	File       string `json:"file,omitempty"`
	Patch      string `json:"patch"`
	Truncated  bool   `json:"truncated,omitempty"`
	Dirty      bool   `json:"dirty"`
}

// WorktreeManager 定义隔离 Git worktree 创建、差异检测、只读 patch 导出、脏快照保护与安全回收接口。
type WorktreeManager interface {
	IsGitRepo(dir string) bool
	Create(ctx context.Context, repoDir, swarmID, agentName string) (WorktreeInfo, error)
	BranchFrom(ctx context.Context, repoDir, baseRef, swarmID, agentName string) (WorktreeInfo, error)
	DiffStat(ctx context.Context, worktreeDir string) (WorktreeDiff, error)
	DiffStatAgainstBase(ctx context.Context, worktreeDir, baseCommit string) (WorktreeDiff, error)
	DiffPatch(ctx context.Context, worktreeDir, baseRef, file string, maxBytes int) (WorktreePatch, error)
	SnapshotDirty(ctx context.Context, worktreeDir, agentName string) (WorktreeSnapshot, error)
	Cleanup(ctx context.Context, repoDir, worktreeDir, branch string, force bool) error
}

// BusEventKind 标识事件总线广播的事件类别。
type BusEventKind string

const (
	BusEventMessage    BusEventKind = "message"
	BusEventAgentState BusEventKind = "agent_state"
	BusEventSwarm      BusEventKind = "swarm"
	BusEventDebate     BusEventKind = "debate"
	BusEventArbiter    BusEventKind = "arbiter"
	BusEventRoom       BusEventKind = "room"
	BusEventForum      BusEventKind = "forum"
)

// ArbiterEventPayload 描述 Fresh Arbiter 裁决执行完成后的完整结构化事件载荷。
type ArbiterEventPayload struct {
	RecordID         string          `json:"record_id,omitempty"`
	TargetAgent      string          `json:"target_agent,omitempty"`
	ArbiterName      string          `json:"arbiter_name,omitempty"`
	Decision         ArbiterDecision `json:"decision,omitempty"`
	Reason           string          `json:"reason,omitempty"`
	ReplaceBase      ReplaceBase     `json:"replace_base,omitempty"`
	SnapshotArtifact string          `json:"snapshot_artifact,omitempty"`
	ReplacementAgent string          `json:"replacement_agent,omitempty"`
}

// BusEvent 表示通过 EventBus 广播并驱动零轮询唤醒的单条事件。
type BusEvent struct {
	Kind        BusEventKind         `json:"kind"`
	SwarmID     string               `json:"swarm_id"`
	Seq         int64                `json:"seq,omitempty"`
	Channel     string               `json:"channel,omitempty"`
	Sender      string               `json:"sender,omitempty"`
	Mentions    []string             `json:"mentions,omitempty"`
	Message     *Message             `json:"message,omitempty"`
	Agent       *AgentInfo           `json:"agent,omitempty"`
	Swarm       *SwarmInfo           `json:"swarm,omitempty"`
	Debate      *Debate              `json:"debate,omitempty"`
	Arbiter     *ArbiterEventPayload `json:"arbiter,omitempty"`
	Room        *Room                `json:"room,omitempty"`
	RoomMessage *RoomMessage         `json:"room_message,omitempty"`
	ForumThread *ForumThread         `json:"forum_thread,omitempty"`
	ForumReply  *ForumReply          `json:"forum_reply,omitempty"`
	PublishedAt time.Time            `json:"published_at"`
}

// NewMessageEvent 将已定序的 Message 封装为标准 BusEventMessage。
func NewMessageEvent(msg Message) BusEvent {
	msgCopy := msg
	if len(msg.Mentions) > 0 {
		msgCopy.Mentions = append([]string(nil), msg.Mentions...)
	}
	if len(msg.Links) > 0 {
		msgCopy.Links = append([]string(nil), msg.Links...)
	}
	if len(msg.Refs) > 0 {
		msgCopy.Refs = append([]string(nil), msg.Refs...)
	}
	return BusEvent{
		Kind:        BusEventMessage,
		SwarmID:     msgCopy.SwarmID,
		Seq:         msgCopy.Seq,
		Channel:     msgCopy.Channel,
		Sender:      msgCopy.SenderName,
		Mentions:    append([]string(nil), msgCopy.Mentions...),
		Message:     &msgCopy,
		PublishedAt: msgCopy.CreatedAt,
	}
}

// WaitFilter 定义零轮询等待的匹配条件（按 swarm + member + since 精确唤醒）。
type WaitFilter struct {
	SwarmID      string
	MemberName   string
	Channel      string
	Since        int64
	MentionsOnly bool
}

// EventBus 提供零轮询阻塞唤醒与按蜂群广播订阅能力。
type EventBus interface {
	Publish(event BusEvent)
	Wait(ctx context.Context, filter WaitFilter) ([]BusEvent, error)
	Subscribe(swarmID string) (<-chan BusEvent, func())
}
