package clitui

import (
	"context"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
)

// 本文件定义 TUI 渲染层与后端传输协议之间的极薄接口、领域视图结构及通用异步消息类型。
// 严禁导入 vnext/**、internal/**、pkg/**、sdk/** 或 connectrpc，保持 100% 无头单向隔离。

const tuiActionTimeout = 10 * time.Second

// BoardStream 抽象 TUI 实时事件流生命周期（双路 SSE：全局 + 当前蜂群）。
type BoardStream interface {
	// Start 启动全局与初始蜂群的实时订阅。
	Start(initialSwarmID string)
	// SwitchTarget 在切换当前选中蜂群时取消旧单群流并切换至新蜂群。
	SwitchTarget(swarmID string)
	// Close 停止全部实时订阅并等待后台协程彻底回收。
	Close()
}

// BoardBackend 抽象看板 TUI 的数据源与极简人类控制边界（HTTP/JSON + SSE 或离线演示后端）。
type BoardBackend interface {
	// FetchSnapshot 拉取全局节点、蜂群列表及当前选中蜂群的完整观测快照。
	FetchSnapshot(ctx context.Context, swarmID, cwd string) (BoardSnapshot, error)
	// SearchMemory 执行项目活记忆 CJK FTS5 检索（GET /v1/memory）。
	SearchMemory(ctx context.Context, projectID, query string, limit int) ([]BoardMemoryEntry, error)
	// GetArtifact 按 artifact://<sha256> 或裸摘要读取溢出正文/归档原文（GET /v1/artifacts/{sha256}）。
	GetArtifact(ctx context.Context, uriOrSHA string) (BoardArtifactContent, error)
	// GetWorktreeDiff 读取指定成员工作树相对基线的只读 Unified Diff（GET /v1/swarms/{id}/agents/{name}/diff）。
	GetWorktreeDiff(ctx context.Context, swarmID, agentName, file string) (BoardWorktreePatch, error)
	// StartSwarm 发起新蜂群（POST /v1/swarms）。
	StartSwarm(ctx context.Context, workDir, title string) (BoardSwarmItem, error)
	// StopSwarm 停止整个蜂群（POST /v1/swarms/{id}/stop）。
	StopSwarm(ctx context.Context, swarmID string) error
	// SendChat 通过唯一干净人类主对话向 Coordinator 投递消息（POST /v1/swarms/{id}/chat）；
	// 传入 resolveEscalationIDs 时仅定向消解对应升级项，留空不清空其他待处理升级。
	SendChat(ctx context.Context, swarmID, text string, refs []string, resolveEscalationIDs ...string) (BoardMessageItem, int64, error)
	// ResolveEscalation 逐条标记指定升级事项已处理（POST /v1/swarms/{id}/escalations/{esc_id}/resolve）。
	ResolveEscalation(ctx context.Context, swarmID, escID string) (BoardResolveEscalationResult, error)
	// ListRooms 列出指定蜂群的全部会议室（GET /v1/rooms?swarm_id=）。
	ListRooms(ctx context.Context, swarmID string) ([]BoardRoom, error)
	// CreateRoom 异步创建会议室，支持 open 自由讨论与 blind 盲评对抗（POST /v1/rooms）。
	CreateRoom(ctx context.Context, req CreateRoomRequest) (BoardRoom, error)
	// GetRoom 获取会议室详情、时间序讨论流与关联盲评立场（GET /v1/rooms/{id}?since=&limit=）。
	GetRoom(ctx context.Context, roomID string, since uint64, limit int) (BoardRoomDetail, error)
	// PostRoomMessage 在会议室发表人类异步发言（POST /v1/rooms/{id}/messages）。
	PostRoomMessage(ctx context.Context, roomID string, req PostRoomMessageRequest) (BoardRoomMessage, uint64, error)
	// CloseRoom 关闭当前打开的会议室（POST /v1/rooms/{id}/close）。
	CloseRoom(ctx context.Context, roomID, summary string) (BoardRoom, error)
	// ListForumThreads 查询项目论坛帖子列表或执行 CJK FTS5 检索（GET /v1/forum/threads）。
	ListForumThreads(ctx context.Context, q ListForumThreadsQuery) ([]BoardForumThread, error)
	// CreateForumThread 发布新的项目论坛帖子（POST /v1/forum/threads）。
	CreateForumThread(ctx context.Context, req CreateForumThreadRequest) (BoardForumThread, error)
	// GetForumThread 读取论坛帖子正文与全部异步回帖流（GET /v1/forum/threads/{id}?since=&limit=）。
	GetForumThread(ctx context.Context, threadID string, since uint64, limit int) (BoardForumThreadDetail, error)
	// PostForumReply 在论坛帖子下发表异步回帖（POST /v1/forum/threads/{id}/replies）。
	PostForumReply(ctx context.Context, threadID string, req PostForumReplyRequest) (BoardForumReply, uint64, error)
	// UpdateForumThreadStatus 更新论坛帖子状态：open / pinned / resolved（PATCH /v1/forum/threads/{id}）。
	UpdateForumThreadStatus(ctx context.Context, threadID, status string) (BoardForumThread, error)
	// StartStream 创建实时事件流管理器；send 负责向 Bubble Tea 投递 streamStatusMsg / streamEventMsg。
	StartStream(ctx context.Context, send func(any)) BoardStream
}

// CreateRoomRequest 描述新建会议室请求参数。
type CreateRoomRequest struct {
	SwarmID      string   `json:"swarm_id"`
	Topic        string   `json:"topic"`
	Mode         string   `json:"mode"` // "open" | "blind"
	Author       string   `json:"author,omitempty"`
	Participants []string `json:"participants,omitempty"`
	Rounds       int      `json:"rounds,omitempty"`
}

// PostRoomMessageRequest 描述在会议室异步发言的请求参数。
type PostRoomMessageRequest struct {
	Text       string   `json:"text"`
	Author     string   `json:"author,omitempty"`
	ReplyToSeq uint64   `json:"reply_to_seq,omitempty"`
	Refs       []string `json:"refs,omitempty"`
}

// ListForumThreadsQuery 描述论坛帖子列表与 CJK FTS5 检索过滤条件。
type ListForumThreadsQuery struct {
	ProjectID string
	Query     string
	Category  string
	Status    string
	Limit     int
}

// CreateForumThreadRequest 描述发布论坛新帖请求参数。
type CreateForumThreadRequest struct {
	ProjectID string   `json:"project_id,omitempty"`
	SwarmID   string   `json:"swarm_id,omitempty"`
	Category  string   `json:"category"` // "discussion" | "proposal" | "adr" | "pitfall" | "question"
	Title     string   `json:"title"`
	Body      string   `json:"body"`
	Author    string   `json:"author,omitempty"`
	Tags      []string `json:"tags,omitempty"`
	Refs      []string `json:"refs,omitempty"`
}

// PostForumReplyRequest 描述论坛异步回帖请求参数。
type PostForumReplyRequest struct {
	Text   string   `json:"text"`
	Author string   `json:"author,omitempty"`
	Refs   []string `json:"refs,omitempty"`
}

// UsageSummary 描述单个成员或整个蜂群的双口径无损遥测台账（与 vnext/core.UsageSummary 1:1 对齐）。
type UsageSummary struct {
	Turns                int     `json:"turns"`
	UsageReportedTurns   int     `json:"usage_reported_turns"`
	BillableInputTokens  int64   `json:"billable_input_tokens"`
	BillableOutputTokens int64   `json:"billable_output_tokens"`
	CacheReadTokens      int64   `json:"cache_read_tokens"`
	CacheWriteTokens     int64   `json:"cache_write_tokens"`
	KnownCostUSD         float64 `json:"known_cost_usd"`
	CostKnownTurns       int     `json:"cost_known_turns"`
	CostUnknownTurns     int     `json:"cost_unknown_turns"`
	TotalDurationMs      int64   `json:"total_duration_ms"`
	AvgDurationMs        int64   `json:"avg_duration_ms"`
	UsageCoverage        string  `json:"usage_coverage"`
}

// BoardResolveEscalationResult 描述单条升级事项逐条消解接口的回包。
type BoardResolveEscalationResult struct {
	SwarmID       string                 `json:"swarm_id"`
	EscalationID  string                 `json:"escalation_id"`
	ResolvedCount int                    `json:"resolved_count"`
	Escalation    BoardArbiterEscalation `json:"escalation"`
}

// BoardContextFootprint 描述旁路采集的二维亲和性与上下文健康画像。
// CompactCount 与 FillRatio 为 nil 时严格表示驱动未上报，界面绝不伪造 0% 或 0。
type BoardContextFootprint struct {
	OwnedScope           string   `json:"owned_scope,omitempty"`
	TouchedPaths         []string `json:"touched_paths,omitempty"`
	ActiveChannels       []string `json:"active_channels,omitempty"`
	AgeTurns             int      `json:"age_turns"`
	ErrorStreak          int      `json:"error_streak"`
	LastErrorFingerprint string   `json:"last_error_fingerprint,omitempty"`
	LastProgressAt       string   `json:"last_progress_at,omitempty"`
	CompactCount         *int     `json:"compact_count,omitempty"`
	FillRatio            *float64 `json:"fill_ratio,omitempty"`
	Badge                string   `json:"badge,omitempty"`
}

// BoardWorktreeDiff 描述成员托管工作树的实时 Git 变更统计摘要。
type BoardWorktreeDiff struct {
	ChangedFiles int      `json:"changed_files"`
	Files        []string `json:"files,omitempty"`
	Insertions   int      `json:"insertions"`
	Deletions    int      `json:"deletions"`
	Dirty        bool     `json:"dirty"`
}

// BoardWorktreePatch 描述只读 Unified Diff 接口返回的工作树补丁详情。
type BoardWorktreePatch struct {
	BaseCommit string `json:"base_commit,omitempty"`
	File       string `json:"file,omitempty"`
	Patch      string `json:"patch,omitempty"`
	Truncated  bool   `json:"truncated,omitempty"`
	Dirty      bool   `json:"dirty,omitempty"`
}

// BoardArtifactContent 描述从内容寻址对象柜拉取的原文内容与元数据。
type BoardArtifactContent struct {
	SHA256      string `json:"sha256,omitempty"`
	URI         string `json:"uri,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Filename    string `json:"filename,omitempty"`
	Size        int64  `json:"size,omitempty"`
	Body        string `json:"body,omitempty"`
	Binary      bool   `json:"binary,omitempty"`
	Truncated   bool   `json:"truncated,omitempty"`
}

// BoardHarnessCapability 描述算力池节点上单个异构 Harness 的实测能力。
type BoardHarnessCapability struct {
	Name        string   `json:"name"`
	Available   bool     `json:"available"`
	Binary      string   `json:"binary,omitempty"`
	Version     string   `json:"version,omitempty"`
	Models      []string `json:"models,omitempty"`
	NativeFork  bool     `json:"native_fork"`
	NativeSteer bool     `json:"native_steer"`
}

// BoardArbiterRecord 描述 Fresh Arbiter 单次裁决的观测时间线记录。
type BoardArbiterRecord struct {
	ID                string `json:"id"`
	SwarmID           string `json:"swarm_id"`
	SliceID           string `json:"slice_id,omitempty"`
	TargetAgent       string `json:"target_agent"`
	ArbiterName       string `json:"arbiter_name,omitempty"`
	ArbiterHarness    string `json:"arbiter_harness,omitempty"`
	TriggerLayer      string `json:"trigger_layer,omitempty"`
	TriggerKind       string `json:"trigger_kind,omitempty"`
	TriggerReason     string `json:"trigger_reason,omitempty"`
	Decision          string `json:"decision"`
	Reason            string `json:"reason,omitempty"`
	ReplaceBase       string `json:"replace_base,omitempty"`
	SnapshotCommit    string `json:"snapshot_commit,omitempty"`
	SnapshotArtifact  string `json:"snapshot_artifact,omitempty"`
	ReplacementAgent  string `json:"replacement_agent,omitempty"`
	ReplacementBranch string `json:"replacement_branch,omitempty"`
	EscalatedTo       string `json:"escalated_to,omitempty"`
	DurationMs        int64  `json:"duration_ms,omitempty"`
	Error             string `json:"error,omitempty"`
	CreatedAt         string `json:"created_at,omitempty"`
}

// BoardArbiterEscalation 描述 Arbiter 判定需要人工拍板时的极简升级提问项。
type BoardArbiterEscalation struct {
	ID           string   `json:"id"`
	SwarmID      string   `json:"swarm_id"`
	SliceID      string   `json:"slice_id,omitempty"`
	TargetAgent  string   `json:"target_agent,omitempty"`
	EscalatedTo  string   `json:"escalated_to,omitempty"`
	Question     string   `json:"question"`
	Reason       string   `json:"reason,omitempty"`
	ArtifactRefs []string `json:"artifact_refs,omitempty"`
	Resolved     bool     `json:"resolved"`
	ResolvedAt   string   `json:"resolved_at,omitempty"`
	CreatedAt    string   `json:"created_at,omitempty"`
}

// BoardDebateParticipant 描述异步异构盲评/辩论的单个参评者及其独立立场。
type BoardDebateParticipant struct {
	Name        string `json:"name"`
	Harness     string `json:"harness,omitempty"`
	Model       string `json:"model,omitempty"`
	Effort      string `json:"effort,omitempty"`
	NodeID      string `json:"node_id,omitempty"`
	Round       int    `json:"round,omitempty"`
	Position    string `json:"position,omitempty"`
	ArtifactURI string `json:"artifact_uri,omitempty"`
	DurationMs  int64  `json:"duration_ms,omitempty"`
	SubmittedAt string `json:"submitted_at,omitempty"`
	Error       string `json:"error,omitempty"`
}

// BoardDebate 描述异步异构盲评或辩论合议任务。
type BoardDebate struct {
	ID           string                   `json:"id"`
	SwarmID      string                   `json:"swarm_id"`
	OwnerID      string                   `json:"owner_id,omitempty"`
	Topic        string                   `json:"topic"`
	Channel      string                   `json:"channel,omitempty"`
	Blind        bool                     `json:"blind"`
	Rounds       int                      `json:"rounds"`
	ContextRefs  []string                 `json:"context_refs,omitempty"`
	Participants []BoardDebateParticipant `json:"participants,omitempty"`
	Status       string                   `json:"status"`
	Summary      string                   `json:"summary,omitempty"`
	ResultURI    string                   `json:"result_uri,omitempty"`
	CreatedAt    string                   `json:"created_at,omitempty"`
	UpdatedAt    string                   `json:"updated_at,omitempty"`
	CompletedAt  string                   `json:"completed_at,omitempty"`
}

// BoardRoom 描述蜂群内的协作会议室（涵盖盲评对抗与开放式人机异步讨论）。
type BoardRoom struct {
	ID           string `json:"id"`
	SwarmID      string `json:"swarm_id"`
	OwnerID      string `json:"owner_id,omitempty"`
	Topic        string `json:"topic"`
	Mode         string `json:"mode"`                  // "open" | "blind"
	Status       string `json:"status"`                // "open" | "closed"
	CreatedBy    string `json:"created_by,omitempty"`
	AuthorType   string `json:"author_type,omitempty"` // "human" | "agent"
	DebateID     string `json:"debate_id,omitempty"`
	Summary      string `json:"summary,omitempty"`
	ResultURI    string `json:"result_uri,omitempty"`
	MessageCount int    `json:"message_count"`
	CreatedAt    string `json:"created_at,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`
	ClosedAt     string `json:"closed_at,omitempty"`
}

// BoardRoomMessage 描述会议室时间序人机异步讨论流中的单条消息。
type BoardRoomMessage struct {
	ID          string   `json:"id"`
	RoomID      string   `json:"room_id"`
	SwarmID     string   `json:"swarm_id,omitempty"`
	Seq         uint64   `json:"seq"`
	Author      string   `json:"author"`
	AuthorType  string   `json:"author_type,omitempty"` // "human" | "agent"
	Harness     string   `json:"harness,omitempty"`
	Model       string   `json:"model,omitempty"`
	Round       int      `json:"round,omitempty"`
	Body        string   `json:"body"`
	ArtifactURI string   `json:"artifact_uri,omitempty"`
	Refs        []string `json:"refs,omitempty"`
	Mentions    []string `json:"mentions,omitempty"`
	ReplyToSeq  uint64   `json:"reply_to_seq,omitempty"`
	CreatedAt   string   `json:"created_at,omitempty"`
}

// BoardRoomDetail 描述单个会议室的完整详情、讨论消息流及可选关联盲评立场。
type BoardRoomDetail struct {
	Room     BoardRoom          `json:"room"`
	Messages []BoardRoomMessage `json:"messages"`
	Head     uint64             `json:"head"`
	Debate   *BoardDebate       `json:"debate,omitempty"`
}

// BoardForumThread 描述按项目共享的异步论坛主帖。
type BoardForumThread struct {
	ID          string   `json:"id"`
	ProjectID   string   `json:"project_id"`
	SwarmID     string   `json:"swarm_id,omitempty"`
	OwnerID     string   `json:"owner_id,omitempty"`
	Category    string   `json:"category"` // "discussion" | "proposal" | "adr" | "pitfall" | "question"
	Title       string   `json:"title"`
	Body        string   `json:"body"`
	ArtifactURI string   `json:"artifact_uri,omitempty"`
	Author      string   `json:"author"`
	AuthorType  string   `json:"author_type,omitempty"` // "human" | "agent"
	Status      string   `json:"status"`                // "open" | "pinned" | "resolved"
	Tags        []string `json:"tags,omitempty"`
	Refs        []string `json:"refs,omitempty"`
	ReplyCount  int      `json:"reply_count"`
	CreatedAt   string   `json:"created_at,omitempty"`
	UpdatedAt   string   `json:"updated_at,omitempty"`
}

// BoardForumReply 描述论坛帖子下的单条异步回帖。
type BoardForumReply struct {
	ID          string   `json:"id"`
	ThreadID    string   `json:"thread_id"`
	Seq         uint64   `json:"seq"`
	Author      string   `json:"author"`
	AuthorType  string   `json:"author_type,omitempty"` // "human" | "agent"
	Body        string   `json:"body"`
	ArtifactURI string   `json:"artifact_uri,omitempty"`
	Refs        []string `json:"refs,omitempty"`
	Mentions    []string `json:"mentions,omitempty"`
	CreatedAt   string   `json:"created_at,omitempty"`
}

// BoardForumThreadDetail 描述单条论坛帖子的完整正文与全部异步回帖流。
type BoardForumThreadDetail struct {
	Thread  BoardForumThread  `json:"thread"`
	Replies []BoardForumReply `json:"replies"`
	Head    uint64            `json:"head"`
}

// BoardMemoryEntry 描述按项目共享且带溯源引用的活记忆条目（mem://）。
type BoardMemoryEntry struct {
	ID         string   `json:"id"`
	URI        string   `json:"uri,omitempty"`
	ProjectID  string   `json:"project_id"`
	SwarmID    string   `json:"swarm_id,omitempty"`
	OwnerID    string   `json:"owner_id,omitempty"`
	Author     string   `json:"author,omitempty"`
	Note       string   `json:"note"`
	SourceRefs []string `json:"source_refs,omitempty"`
	CreatedAt  string   `json:"created_at,omitempty"`
}

// BoardDeliveryItem 表示「3 裁决与交付」视图中的单条 Worktree 交付分支摘要项。
type BoardDeliveryItem struct {
	Agent BoardAgentItem
}

// ---------- Bubble Tea 通用异步消息与基础辅助 ----------

// streamStatusMsg 通知 TUI 当前实时事件流是否处于在线直连态（● LIVE / ○ 轮询）。
type streamStatusMsg struct {
	live bool
}

// streamEventMsg 表示从双路 SSE 收到实时变更信号，驱动快照刷新。
type streamEventMsg struct {
	source string
	event  string
}

// snapshotResultMsg 承载异步快照拉取结果（携带递增代次，自动丢弃过期返回）。
type snapshotResultMsg struct {
	gen  uint64
	snap BoardSnapshot
	err  error
}

// actionDoneMsg 承载写操作完成后的状态反馈与后续刷新指令。
type actionDoneMsg struct {
	ok      bool
	warn    bool
	message string
	refresh bool

	// 写入成功后，新快照到达时在 selectList 中选中 selectKey 对应条目，或切换到 openKey 对应的树行。
	selectList listID
	selectKey  string
	openKey    string

	// 会议室/论坛写操作完成后触发对应详情与检索流的即时刷新。
	reloadRoomID   string
	reloadThreadID string
	refreshForum   bool
}

// pollTickMsg 触发周期性保底快照刷新。
type pollTickMsg struct{}

// toastClearMsg 按递增 ID 清除已过期的底部 Toast 提示。
type toastClearMsg struct {
	id uint64
}

func cmdPollTick(interval time.Duration) tea.Cmd {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	return tea.Tick(interval, func(time.Time) tea.Msg {
		return pollTickMsg{}
	})
}

func cmdToastTimeout(id uint64, d time.Duration) tea.Cmd {
	return tea.Tick(d, func(time.Time) tea.Msg {
		return toastClearMsg{id: id}
	})
}

func cmdFetchSnapshot(
	parent context.Context,
	fetchFn func(context.Context, string) (BoardSnapshot, error),
	gen uint64,
	swarmID string,
) tea.Cmd {
	if fetchFn == nil {
		return nil
	}
	return func() tea.Msg {
		snap, err := fetchFn(parentOrBg(parent), swarmID)
		return snapshotResultMsg{gen: gen, snap: snap, err: err}
	}
}

func parentOrBg(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func isAgentInactiveState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "dead", "stopped", "killed":
		return true
	default:
		return false
	}
}
