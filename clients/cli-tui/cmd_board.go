package clitui

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// BoardSnapshot 是 `nervctl board --json` 与交互式 TUI 共享的单一数据源快照。
type BoardSnapshot struct {
	Projects        []BoardProjectItem `json:"projects,omitempty"`
	Swarms          []BoardSwarmItem   `json:"swarms"`
	Nodes           []BoardNodeItem    `json:"nodes,omitempty"`
	SelectedSwarmID string             `json:"selected_swarm_id"`
	Agents          []BoardAgentItem   `json:"agents"`
	Messages        []BoardMessageItem `json:"messages"`
	Rooms           []BoardRoomItem    `json:"rooms"`
	Tasks           []BoardTaskItem    `json:"tasks"`
	InboxCards      []BoardInboxCard   `json:"inbox_cards"`
	// ForumPosts 为公共广场论坛帖子（最新在前）；nil 表示本次未取到（服务未启用或超时），空切片表示确实无帖。
	ForumPosts []BoardForumPostItem `json:"forum_posts,omitempty"`
	Summary    BoardSummaryCounts   `json:"summary"`
	WebURL     string               `json:"web_url,omitempty"`
	TCBURL     string               `json:"tcb_url,omitempty"`
	UpdatedAt  string               `json:"updated_at"`

	// vNext 玻璃观察窗专属观测字段（旧 ConnectRPC 模式留空，零破坏既有 JSON 契约）。
	VNext          bool                     `json:"vnext,omitempty"`
	NodeID         string                   `json:"node_id,omitempty"`
	Debates        []BoardDebate            `json:"debates,omitempty"`
	ArbiterRecords []BoardArbiterRecord     `json:"arbiter_records,omitempty"`
	Escalations    []BoardArbiterEscalation `json:"escalations,omitempty"`
	MemoryEntries  []BoardMemoryEntry       `json:"memory_entries,omitempty"`
	Head           int64                    `json:"head,omitempty"`
}

// BoardSummaryCounts 汇总当前集群与活跃群的核心状态计数。
type BoardSummaryCounts struct {
	SwarmsTotal   int    `json:"swarms_total"`
	NodesTotal    int    `json:"nodes_total,omitempty"`
	NodesOnline   int    `json:"nodes_online,omitempty"`
	LiveAgents    int    `json:"live_agents"`
	WorkingAgents int    `json:"working_agents"`
	WaitingAgents int    `json:"waiting_agents"`
	BlockedAgents int    `json:"blocked_agents"`
	DeadAgents    int    `json:"dead_agents"`
	PendingCards  uint32 `json:"pending_cards"`
	TasksOpen     int    `json:"tasks_open"`
	TasksInProg   int    `json:"tasks_in_progress"`
	TasksBlocked  int    `json:"tasks_blocked"`
	TasksDone     int    `json:"tasks_done"`
	TasksTotal    int    `json:"tasks_total"`
}

// BoardNodeItem 表示看板中的单个 Mesh 节点在线状态与 Harness 摘要。
type BoardNodeItem struct {
	NodeID          string   `json:"node_id"`
	OwnerID         string   `json:"owner_id,omitempty"`
	State           string   `json:"state,omitempty"`
	Online          bool     `json:"online"`
	Hostname        string   `json:"hostname,omitempty"`
	OS              string   `json:"os,omitempty"`
	Arch            string   `json:"arch,omitempty"`
	Harnesses       []string `json:"harnesses,omitempty"`
	LocalSwarms     []string `json:"local_swarms,omitempty"`
	DirectLatencyMs uint32   `json:"direct_latency_ms,omitempty"`
	RelayRegion     string   `json:"relay_region,omitempty"`
	LocalTrustOnly  bool     `json:"local_trust_only,omitempty"`
	HeartbeatAt     string   `json:"heartbeat_at,omitempty"` // 最近一次 NodeBeacon 上报时间
	UpdatedAt       string   `json:"updated_at,omitempty"`   // 节点登记状态最近变更时间

	// vNext 算力池节点扩展字段。
	Local        bool                     `json:"local,omitempty"`
	ActiveAgents int                      `json:"active_agents,omitempty"`
	MaxAgents    int                      `json:"max_agents,omitempty"`
	HarnessCaps  []BoardHarnessCapability `json:"harness_caps,omitempty"`
}

// BoardProjectItem 表示看板的一等组织单元「项目」及其名下蜂群的活态汇总。
type BoardProjectItem struct {
	ProjectID      string   `json:"project_id"`
	Name           string   `json:"name"`
	OwnerID        string   `json:"owner_id,omitempty"`
	RepoPaths      []string `json:"repo_paths,omitempty"`
	ForumScopeRef  string   `json:"forum_scope_ref,omitempty"`
	CWDMatched     bool     `json:"cwd_matched"`
	ActiveSwarms   int      `json:"active_swarms"`
	ArchivedSwarms int      `json:"archived_swarms"`
	LiveAgents     int      `json:"live_agents"`
	PendingCards   uint32   `json:"pending_cards"`
	MemoryCount    int      `json:"memory_count,omitempty"`
}

// BoardSwarmItem 表示看板中的单个 Swarm 摘要行。
type BoardSwarmItem struct {
	SwarmID       string   `json:"swarm_id"`
	ProjectID     string   `json:"project_id"`
	ProjectName   string   `json:"project_name,omitempty"`
	AuthorityID   string   `json:"authority_id,omitempty"`
	HomeEpoch     uint64   `json:"home_epoch,omitempty"`
	Title         string   `json:"title,omitempty"`
	TrustMode     string   `json:"trust_mode,omitempty"`
	StatusBadge   string   `json:"status_badge,omitempty"`
	WorkingAgents uint32   `json:"working_agents"`
	WaitingAgents uint32   `json:"waiting_agents"`
	BlockedAgents uint32   `json:"blocked_agents"`
	DeadAgents    uint32   `json:"dead_agents,omitempty"`
	PendingCards  uint32   `json:"pending_cards"`
	RepoPaths     []string `json:"repo_paths,omitempty"`
	CWDMatched    bool     `json:"cwd_matched"`

	// vNext 蜂群扩展字段。
	Status             string `json:"status,omitempty"`
	WorkDir            string `json:"work_dir,omitempty"`
	OwnerID            string `json:"owner_id,omitempty"`
	Head               int64  `json:"head,omitempty"`
	PendingEscalations int    `json:"pending_escalations,omitempty"`
	UpdatedAt          string `json:"updated_at,omitempty"`
}

// BoardAgentItem 表示看板中的单个 Agent 运行态行。
type BoardAgentItem struct {
	AgentID       string `json:"agent_id"`
	SwarmID       string `json:"swarm_id"`
	Name          string `json:"name"`
	Role          string `json:"role"`
	Harness       string `json:"harness"`
	Model         string `json:"model,omitempty"`
	NodeID        string `json:"node_id,omitempty"`
	State         string `json:"state"`         // RUNNING | WAITING | BLOCKED | DEAD | SUSPENDED
	RuntimeState  string `json:"runtime_state"` // 原始 protobuf 枚举名
	BlockedKind   string `json:"blocked_kind,omitempty"`
	BlockedReason string `json:"blocked_reason,omitempty"`
	Worktree      string `json:"worktree,omitempty"`
	RepoID        string `json:"repo_id,omitempty"`
	PendingCards  uint32 `json:"pending_cards"`

	// 出生计划参数：服务端经 DisplayMeta.Tokens 下发，未下发时为空。
	Effort         string `json:"effort,omitempty"`
	PermissionMode string `json:"permission_mode,omitempty"`
	WorkDir        string `json:"work_dir,omitempty"`

	OwnershipMode string   `json:"ownership_mode,omitempty"`
	TrustTier     string   `json:"trust_tier,omitempty"`
	OwnerID       string   `json:"owner_id,omitempty"`
	RoleFlags     []string `json:"role_flags,omitempty"`
	InstanceID    string   `json:"instance_id,omitempty"`
	RunEpoch      uint64   `json:"run_epoch,omitempty"`
	StopEpoch     uint64   `json:"stop_epoch,omitempty"`
	TurnOpen      bool     `json:"turn_open,omitempty"`
	QuiesceState  string   `json:"quiesce_state,omitempty"`
	BaseCommit    string   `json:"base_commit,omitempty"`
	Redacted      bool     `json:"redacted,omitempty"`

	// vNext 成员画像与工作树交付扩展字段。
	ParentName        string                 `json:"parent_name,omitempty"`
	Depth             int                    `json:"depth,omitempty"`
	Workspace         string                 `json:"workspace,omitempty"`
	WorktreeBranch    string                 `json:"worktree_branch,omitempty"`
	SessionID         string                 `json:"session_id,omitempty"`
	ForkFrom          string                 `json:"fork_from,omitempty"`
	ForkMode          string                 `json:"fork_mode,omitempty"`
	Brief             string                 `json:"brief,omitempty"`
	Footprint         *BoardContextFootprint `json:"footprint,omitempty"`
	WorktreeDiff      *BoardWorktreeDiff     `json:"worktree_diff,omitempty"`
	WorktreeDiffError string                 `json:"worktree_diff_error,omitempty"`
	LastSeq           int64                  `json:"last_seq,omitempty"`
}

// BoardMessageItem 表示当前选中 Swarm 的最新 #seq 协作消息。
type BoardMessageItem struct {
	Seq       uint64   `json:"seq"`
	EventURI  string   `json:"event_uri,omitempty"`
	Channel   string   `json:"channel,omitempty"`
	From      string   `json:"from"`
	Intent    string   `json:"intent"`
	Done      bool     `json:"done"`
	Title     string   `json:"title,omitempty"`
	Body      string   `json:"body"`
	Mentions  []string `json:"mentions,omitempty"`
	RefURIs   []string `json:"ref_uris,omitempty"`
	Round     uint32   `json:"round,omitempty"`
	CreatedAt string   `json:"created_at,omitempty"`

	// vNext 消息扩展字段（超 4KB 溢出归档、活记忆沉淀等）。
	Summary    string   `json:"summary,omitempty"`
	SpilledURI string   `json:"spilled_uri,omitempty"`
	Links      []string `json:"links,omitempty"`
	MemoryNote string   `json:"memory_note,omitempty"`
}

// BoardForumPostItem 表示公共广场论坛的单个帖子。
type BoardForumPostItem struct {
	Seq       uint64   `json:"seq"`
	EventURI  string   `json:"event_uri,omitempty"`
	From      string   `json:"from"`
	Title     string   `json:"title,omitempty"`
	Body      string   `json:"body"`
	RefURIs   []string `json:"ref_uris,omitempty"`
	CreatedAt string   `json:"created_at,omitempty"`
}

// BoardRoomItem 表示与当前 Swarm/Project 关联的讨论室或盲评室。
type BoardRoomItem struct {
	RoomScopeRef   string `json:"room_scope_ref"`
	ProjectID      string `json:"project_id,omitempty"`
	Topic          string `json:"topic,omitempty"`
	Rhythm         string `json:"rhythm"`
	Phase          string `json:"phase,omitempty"`
	Round          uint32 `json:"round,omitempty"`
	CommittedCount uint32 `json:"committed_count,omitempty"`
	VoterCount     uint32 `json:"voter_count,omitempty"`
	Closed         bool   `json:"closed"`

	MinQuorum    uint32   `json:"min_quorum,omitempty"`
	Deadline     string   `json:"deadline,omitempty"`
	Participants []string `json:"participants,omitempty"`
	CreatedBy    string   `json:"created_by,omitempty"`
	CreatedAt    string   `json:"created_at,omitempty"`

	// 调用方个人视角：服务端仅在 ListRooms 中裁定，ReadMessages 的状态头不携带。
	MyRole         string   `json:"my_role,omitempty"`
	AllowedActions []string `json:"allowed_actions,omitempty"`
	MyCommitRef    string   `json:"my_commit_ref,omitempty"`
}

// BoardTaskItem 表示当前 Swarm 的结构化任务卡片。
type BoardTaskItem struct {
	TaskID          string `json:"task_id"`
	SwarmID         string `json:"swarm_id"`
	Title           string `json:"title"`
	Status          string `json:"status"`
	Priority        string `json:"priority,omitempty"`
	Workstream      string `json:"workstream,omitempty"`
	AssigneeAgentID string `json:"assignee_agent_id,omitempty"`
	Channel         string `json:"channel,omitempty"`
	BlockedReason   string `json:"blocked_reason,omitempty"`
	Body            string `json:"body,omitempty"`
	CreatedBy       string `json:"created_by,omitempty"`
	UpdatedAt       string `json:"updated_at,omitempty"`
}

// BoardParamLine 表示待审批卡中后端渲染的参数对比行。
type BoardParamLine struct {
	Label    string `json:"label"`
	OldValue string `json:"old_value,omitempty"`
	NewValue string `json:"new_value,omitempty"`
	Critical bool   `json:"critical,omitempty"`
}

// BoardCardOption 表示待审批卡可选的决策选项。
type BoardCardOption struct {
	OptionID                 string `json:"option_id"`
	Label                    string `json:"label,omitempty"`
	Scope                    string `json:"scope,omitempty"`
	RequiresSovereignSignoff bool   `json:"requires_sovereign_signoff,omitempty"`
}

// BoardInboxCard 表示待处理审批卡或阻塞告警卡。
type BoardInboxCard struct {
	ItemID                  string            `json:"item_id"`
	CardID                  string            `json:"card_id,omitempty"`
	CardRev                 uint64            `json:"card_rev,omitempty"`
	ShortCode               string            `json:"short_code,omitempty"`
	Kind                    string            `json:"kind"`
	State                   string            `json:"state,omitempty"`
	ActionType              string            `json:"action_type,omitempty"`
	Summary                 string            `json:"summary"`
	SwarmID                 string            `json:"swarm_id,omitempty"`
	AgentID                 string            `json:"agent_id,omitempty"`
	AuthorityName           string            `json:"authority_name,omitempty"`
	RequiredPresence        string            `json:"required_presence,omitempty"`
	SovereignClass          string            `json:"sovereign_class,omitempty"`
	LocalTrustOnly          bool              `json:"local_trust_only,omitempty"`
	RequiresTCB             bool              `json:"requires_tcb,omitempty"`
	RequiredSigners         []string          `json:"required_signers,omitempty"`
	PayloadDeliveryMode     string            `json:"payload_delivery_mode,omitempty"`
	RenderedParams          []BoardParamLine  `json:"rendered_params,omitempty"`
	Options                 []BoardCardOption `json:"options,omitempty"`
	OperatorSummaryUnsigned string            `json:"operator_summary_unsigned,omitempty"`
	ExpiresAt               string            `json:"expires_at,omitempty"`
	ExpiresInSec            int64             `json:"expires_in_sec,omitempty"`
	Expired                 bool              `json:"expired,omitempty"`
	DirectHint              string            `json:"direct_hint,omitempty"`
}

// runBoard 实现 `nervctl board`：支持前景交互 TUI、herdr/hc/tmux 一等面板拉起、单次 --json 与 --json --watch 流式快照。
func (a *App) runBoard(ctx context.Context, g *GlobalConfig, args []string) error {
	normArgs := normalizeBoardSplitFlag(args)

	fs := newFlagSet("board")
	bindGlobalFlags(fs, g, true)
	var (
		swarmID     string
		cwd         string
		overlay     bool
		popup       bool
		splitDir    string
		tab         bool
		bg          bool
		hostRaw     string
		watch       bool
		intervalRaw string
		vnextFlag   bool
		vnextAddr   string
		vnextToken  string
	)
	fs.StringVar(&swarmID, "swarm", strings.TrimSpace(os.Getenv("NERV_BOARD_SWARM")), "默认选中的 Swarm ID")
	fs.StringVar(&cwd, "cwd", strings.TrimSpace(os.Getenv("NERV_BOARD_CWD")), "工作目录（用于按项目路径置顶匹配 Swarm 与面板启动目录）")
	fs.BoolVar(&overlay, "overlay", false, "在宿主 Overlay 浮层中打开看板（herdr 原生 overlay / tmux 85% 浮窗）")
	fs.BoolVar(&popup, "popup", false, "在宿主模态浮窗中打开看板（herdr 插件弹窗 / tmux display-popup）")
	fs.StringVar(&splitDir, "split", "", "在宿主分屏中打开看板（可选方向: auto|right|down，省略取值默认 auto）")
	fs.BoolVar(&tab, "tab", false, "在宿主新标签页/窗口中打开看板（herdr tab / tmux window）")
	fs.BoolVar(&bg, "bg", false, "在 herdr-core (hc) 持久化后台终端中托管运行看板")
	fs.StringVar(&hostRaw, "host", string(TermHostAuto), "终端宿主覆写: auto|herdr|hc|tmux|plain")
	fs.BoolVar(&watch, "watch", false, "持续刷新并流式输出 NDJSON 快照（与 --json 或管道联用）")
	fs.StringVar(&intervalRaw, "interval", firstNonEmpty(os.Getenv("NERV_BOARD_INTERVAL"), "2s"), "自动刷新周期（如 2s、500ms）")
	fs.BoolVar(&vnextFlag, "vnext", envBoolTruthy(os.Getenv("NERV_VNEXT")), "启用 vNext 玻璃观察窗模式（对接 nerv-next HTTP/JSON + SSE API）")
	fs.StringVar(&vnextAddr, "vnext-addr", strings.TrimSpace(os.Getenv("NERV_VNEXT_ADDR")), "指定 nerv-next HTTP 服务地址（留空自动探测 ~/.nerv-next/serve.addr 或 http://127.0.0.1:7620）")
	fs.StringVar(&vnextToken, "vnext-token", firstNonEmpty(strings.TrimSpace(os.Getenv("NERV_VNEXT_TOKEN")), strings.TrimSpace(os.Getenv("NERV_NEXT_TOKEN"))), "可选 nerv-next Bearer 访问令牌")

	pos, err := parseFlagsInterleaved(fs, normArgs)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("board 不接受额外位置参数: %s", strings.Join(pos, " ")),
			"用法: nervctl board [--swarm <id>] [--cwd <dir>] [--overlay|--popup|--split [auto|right|down]|--tab|--bg] [--host auto|herdr|hc|tmux|plain] [--json] [--watch] [--interval 2s]",
			"",
		)
	}

	hostOverride, err := ParseTermHostKind(hostRaw)
	if err != nil {
		return err
	}

	interval, err := time.ParseDuration(strings.TrimSpace(intervalRaw))
	if err != nil || interval < 200*time.Millisecond {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("非法 --interval 参数 %q（需为合法时长且不小于 200ms）", intervalRaw),
			"示例: --interval 2s 或 --interval 500ms",
			"",
		)
	}

	cwdExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "cwd" {
			cwdExplicit = true
		}
	})
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		if wd, wdErr := os.Getwd(); wdErr == nil {
			cwd = wd
		}
	}

	// 校验布局模式互斥性
	layoutModes := 0
	var launchMode BoardLaunchMode
	if overlay {
		layoutModes++
		launchMode = BoardLaunchOverlay
	}
	if popup {
		layoutModes++
		launchMode = BoardLaunchPopup
	}
	if splitDir != "" {
		layoutModes++
		launchMode = BoardLaunchSplit
		normDir := strings.ToLower(strings.TrimSpace(splitDir))
		if normDir != "auto" && normDir != "right" && normDir != "down" {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法 --split 方向: %q", splitDir), "支持: auto | right | down", "")
		}
		splitDir = normDir
	}
	if tab {
		layoutModes++
		launchMode = BoardLaunchTab
	}
	if bg {
		layoutModes++
		launchMode = BoardLaunchBg
	}
	if layoutModes > 1 {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			"--overlay、--popup、--split、--tab、--bg 互斥，每次只能指定一种布局模式",
			"示例: nervctl board --overlay 或 nervctl board --split right",
			"",
		)
	}
	if launchMode != BoardLaunchForeground && (g.JSON || watch) {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			"--json / --watch 仅用于前景数据输出，不能与 --overlay/--popup/--split/--tab/--bg 同时使用",
			"请去掉布局参数直接运行 nervctl board --json [--watch]",
			"",
		)
	}

	probe := TermHostProbe{}
	if a.TermProbe != nil {
		probe = *a.TermProbe
	}
	hostInfo, err := DetectTermHost(hostOverride, probe)
	if err != nil {
		return err
	}

	// 1. 布局拉起模式：交由一等终端宿主引擎打开面板，子进程不携带布局参数防止二次套娃
	if launchMode != BoardLaunchForeground {
		fwdArgs, fwdEnv := buildBoardForwardParams(*g, swarmID, cwd, cwdExplicit, intervalRaw, vnextFlag, vnextAddr, vnextToken)
		res, launchErr := LaunchBoardInHost(ctx, BoardLaunchOptions{
			Host:            hostInfo,
			Mode:            launchMode,
			SplitDir:        splitDir,
			Cwd:             cwd,
			CwdExplicit:     cwdExplicit,
			NervctlBin:      resolveSelfNervctlPath(),
			ForwardArgs:     fwdArgs,
			ForwardEnv:      fwdEnv,
			HomeDir:         g.HomeDir,
			Runner:          a.TermRunner,
			HerdrSocketCall: a.HerdrSocketCall,
			Probe:           probe,
		})
		if launchErr != nil {
			return launchErr
		}
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, res)
		}
		pairs := [][2]string{
			{"终端宿主", string(res.Host)},
			{"拉起方式", res.ActualAction},
		}
		if res.Direction != "" {
			pairs = append(pairs, [2]string{"分屏方向", res.Direction})
		}
		if res.PaneID != "" {
			pairs = append(pairs, [2]string{"面板 ID", res.PaneID})
		}
		if res.Notice != "" {
			pairs = append(pairs, [2]string{"提示", res.Notice})
		}
		return WriteKV(a.IO.Out, pairs)
	}

	// 2. 前景运行：统一挂接 SIGINT/SIGTERM 信号上下文，保证 Ctrl-C 干净退出
	sigCtx, stopSig := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	// 解析是否进入 vNext 玻璃观察窗模式：显式 --vnext / --vnext-addr，或未显式指定旧 --endpoint 时自动发现活跃的 ~/.nerv-next/serve.addr。
	useVNext, resolvedVNextAddr := resolveBoardVNextTarget(sigCtx, *g, vnextFlag, vnextAddr)

	var (
		clients      *Clients
		vnextBackend *VNextBackend
		activeTarget = g.Endpoint
	)
	if useVNext {
		vnextBackend = NewVNextBackend(VNextBackendConfig{
			BaseURL: resolvedVNextAddr,
			Token:   strings.TrimSpace(vnextToken),
			NowFn:   a.nowTime,
		})
		activeTarget = vnextBackend.BaseURL()
	} else {
		clients, err = a.clients(*g)
		if err != nil {
			return err
		}
	}

	swarmID = strings.TrimSpace(swarmID)
	swarmPinned := swarmID != ""

	var (
		snapMu        sync.RWMutex
		latestSnap    BoardSnapshot
		snapReadyOnce sync.Once
		snapReadyCh   = make(chan struct{})
	)
	setLatestSnap := func(s BoardSnapshot) {
		snapMu.Lock()
		latestSnap = s
		snapMu.Unlock()
		snapReadyOnce.Do(func() { close(snapReadyCh) })
	}
	getLatestSnap := func() BoardSnapshot {
		snapMu.RLock()
		s := latestSnap
		snapMu.RUnlock()
		return s
	}

	fetchFn := func(fCtx context.Context, activeSwarm string) (BoardSnapshot, error) {
		var (
			snap BoardSnapshot
			fErr error
		)
		if vnextBackend != nil {
			snap, fErr = vnextBackend.FetchSnapshot(fCtx, activeSwarm, cwd)
		} else {
			snap, fErr = a.fetchBoardSnapshot(fCtx, clients, *g, activeSwarm, cwd)
		}
		if fErr == nil {
			setLatestSnap(snap)
		}
		return snap, fErr
	}

	// 3. 结构化 JSON / NDJSON 流模式（显式 --json 或非 TTY 管道模式）
	if g.JSON || (!g.Table && !a.IO.IsTTY()) {
		if !watch {
			snap, fetchErr := fetchFn(sigCtx, swarmID)
			if fetchErr != nil {
				return ErrorFromRPC(fetchErr, activeTarget)
			}
			return WriteJSON(a.IO.Out, snap)
		}
		return a.runBoardJSONWatch(sigCtx, fetchFn, swarmID, interval, activeTarget)
	}

	// 4. 交互式全屏纯 Go TUI（默认前景模式，支持在 herdr overlay/popup / tmux popup / 分屏内直接渲染）
	// 派生受 TUI 生命周期管理的子上下文，确保无论是按键 q 正常退出还是 SIGINT/SIGTERM，后台宿主事件监听均即刻关闭零泄漏。
	tuiCtx, tuiCancel := context.WithCancel(sigCtx)
	var watchWG sync.WaitGroup
	defer func() {
		tuiCancel()
		watchWG.Wait()
	}()

	var (
		pendingMu      sync.Mutex
		prevPending    uint32
		hasPrevPending bool
		herdrReportMu  sync.Mutex
		herdrReportSeq atomic.Uint64
	)
	onSnapshot := func(snap BoardSnapshot) {
		setLatestSnap(snap)
		if hostInfo.Kind != TermHostHerdr {
			return
		}
		normalSummary := formatHerdrTokenSummary(snap)
		alertSummary := formatHerdrAlertSummary(snap)
		pending := snap.Summary.PendingCards
		notifyDetail := ""
		if len(snap.InboxCards) > 0 {
			notifyDetail = firstNonEmpty(snap.InboxCards[0].ShortCode, snap.InboxCards[0].ActionType)
		}

		pendingMu.Lock()
		shouldNotify := hasPrevPending && pending > prevPending
		prevPending = pending
		hasPrevPending = true
		pendingMu.Unlock()

		seq := herdrReportSeq.Add(1)
		runner := a.TermRunner
		go func() {
			bgCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			herdrReportMu.Lock()
			defer herdrReportMu.Unlock()
			// 仅当本条仍是最新快照时上报双色 Token，避免并发乱序导致旧告警覆盖新清除态。
			if seq == herdrReportSeq.Load() {
				_ = ReportHerdrWorkspaceStatus(bgCtx, runner, hostInfo, normalSummary, alertSummary)
			}
			if shouldNotify {
				_ = NotifyHerdrPendingCards(bgCtx, runner, hostInfo, pending, notifyDetail)
			}
		}()
	}

	var (
		onFocusAgentPane func(BoardAgentItem) error
		externalSwarmCh  <-chan string
	)
	if hostInfo.Kind == TermHostHerdr {
		socketCall := a.HerdrSocketCall
		onFocusAgentPane = func(agent BoardAgentItem) error {
			dir := resolveAgentFocusWorkDir(agent, getLatestSnap())
			if dir == "" {
				return fmt.Errorf("Agent %s 及其所属 Swarm 未绑定可跳转的工作目录", firstNonEmpty(agent.Name, agent.AgentID))
			}
			focusCtx, cancel := context.WithTimeout(tuiCtx, 2*time.Second)
			defer cancel()
			_, focusErr := FocusHerdrPaneByWorkDir(focusCtx, socketCall, hostInfo, dir)
			return focusErr
		}

		// 仅当用户未显式指定 --swarm 时启用焦点 workspace 自动跟随切群。
		if !swarmPinned {
			if cwdCh, watchErr := WatchHerdrFocusedWorkspaceCwd(tuiCtx, hostInfo); watchErr == nil {
				extCh := make(chan string, 4)
				externalSwarmCh = extCh
				watchWG.Add(1)
				go func() {
					defer watchWG.Done()
					defer close(extCh)
					// 等待首帧快照就绪后再消费焦点事件，防止启动瞬间的事件因 Swarms 尚未加载而被丢弃。
					select {
					case <-tuiCtx.Done():
						return
					case <-snapReadyCh:
					}
					var lastPushed string
					for {
						select {
						case <-tuiCtx.Done():
							return
						case focusedCwd, ok := <-cwdCh:
							if !ok {
								return
							}
							snap := getLatestSnap()
							matched := matchSwarmIDByWorkDir(snap.Swarms, focusedCwd)
							if matched == "" {
								continue
							}
							if matched == lastPushed && matched == snap.SelectedSwarmID {
								continue
							}
							lastPushed = matched
							// 非阻塞推送：通道满时丢弃较旧待切换项并写入最新焦点 Swarm，避免阻塞 UDS 事件循环。
							select {
							case extCh <- matched:
							default:
								select {
								case <-extCh:
								default:
								}
								select {
								case extCh <- matched:
								default:
								}
							}
						}
					}
				}()
			}
		}
	}

	var backend BoardBackend
	if vnextBackend != nil {
		backend = vnextBackend
	}
	return RunBoardTUI(tuiCtx, BoardTUIConfig{
		IO:               a.IO,
		Host:             hostInfo,
		Clients:          clients,
		Backend:          backend,
		VNextMode:        useVNext,
		Global:           *g,
		InitialSwarm:     swarmID,
		Cwd:              cwd,
		Interval:         interval,
		FetchFn:          fetchFn,
		OnSnapshot:       onSnapshot,
		NowFn:            a.nowTime,
		OnFocusAgentPane: onFocusAgentPane,
		ExternalSwarmCh:  externalSwarmCh,
	})
}

// runBoardJSONWatch 以紧凑 NDJSON 行流式推送看板快照，支持 Ctrl-C / context 取消干净退出。
func (a *App) runBoardJSONWatch(
	ctx context.Context,
	fetchFn func(context.Context, string) (BoardSnapshot, error),
	swarmID string,
	interval time.Duration,
	endpoint string,
) error {
	emitLine := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(a.IO.Out, "%s\n", b)
		return err
	}

	first, err := fetchFn(ctx, swarmID)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return ErrorFromRPC(err, endpoint)
	}
	if err := emitLine(first); err != nil {
		return err
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			snap, fErr := fetchFn(ctx, swarmID)
			if fErr != nil {
				if ctx.Err() != nil || errors.Is(fErr, context.Canceled) {
					return nil
				}
				_ = emitLine(map[string]any{
					"error":      fErr.Error(),
					"updated_at": a.nowTime().UTC().Format(time.RFC3339),
				})
				continue
			}
			if err := emitLine(snap); err != nil {
				return err
			}
		}
	}
}

// normalizeBoardSplitFlag 支持 `--split` 不带值默认展开为 `--split=auto`，同时兼容 `--split right|down` 与 `--split=right|down`。
func normalizeBoardSplitFlag(args []string) []string {
	out := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			out = append(out, args[i:]...)
			break
		}
		if arg == "--split" || arg == "-split" {
			if i+1 < len(args) {
				next := strings.ToLower(strings.TrimSpace(args[i+1]))
				if next == "auto" || next == "right" || next == "down" {
					out = append(out, "--split="+next)
					i++
					continue
				}
			}
			out = append(out, "--split=auto")
			continue
		}
		out = append(out, arg)
	}
	return out
}

func buildBoardForwardParams(g GlobalConfig, swarmID, cwd string, cwdExplicit bool, intervalRaw string, vnextFlag bool, vnextAddr, vnextToken string) ([]string, map[string]string) {
	var args []string
	env := make(map[string]string)

	if g.endpointExplicit && g.Endpoint != "" {
		args = append(args, "--endpoint", g.Endpoint)
		env["NERV_ENDPOINT"] = g.Endpoint
	}
	if g.Socks5 != "" {
		args = append(args, "--socks5", g.Socks5)
		env["NERV_SOCKS5_PROXY"] = g.Socks5
	}
	if g.issuerExplicit && g.Issuer != "" {
		args = append(args, "--issuer", g.Issuer)
		env["NERV_ISSUER"] = g.Issuer
	}
	if g.subjectExplicit && g.Subject != "" {
		args = append(args, "--subject", g.Subject)
		env["NERV_SUBJECT"] = g.Subject
	}
	if g.ownerExplicit && g.Owner != "" {
		args = append(args, "--owner", g.Owner)
		env["NERV_OWNER"] = g.Owner
	}
	if g.Token != "" {
		// 令牌优先经环境变量传递，不暴露在命令行参数中
		env["NERV_TOKEN"] = g.Token
	}
	if vnextFlag {
		args = append(args, "--vnext")
		env["NERV_VNEXT"] = "1"
	}
	if addr := strings.TrimSpace(vnextAddr); addr != "" {
		args = append(args, "--vnext-addr", addr)
		env["NERV_VNEXT_ADDR"] = addr
	}
	if tok := strings.TrimSpace(vnextToken); tok != "" {
		env["NERV_VNEXT_TOKEN"] = tok
	}
	if swarmID != "" {
		args = append(args, "--swarm", swarmID)
		env["NERV_BOARD_SWARM"] = swarmID
	}
	if cwdExplicit && cwd != "" {
		args = append(args, "--cwd", cwd)
		env["NERV_BOARD_CWD"] = cwd
	}
	if intervalRaw != "" && intervalRaw != "2s" {
		args = append(args, "--interval", intervalRaw)
		env["NERV_BOARD_INTERVAL"] = intervalRaw
	}
	return args, env
}

func envBoolTruthy(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// resolveBoardVNextTarget 决策本次 `nervctl board` 是否进入 vNext 玻璃观察窗模式并确定服务地址：
// 1. 显式 --vnext 或 --vnext-addr：进入 vNext（优先 --vnext-addr → ~/.nerv-next/serve.addr → http://127.0.0.1:7620）；
// 2. 未显式 --endpoint 时自动探测 ~/.nerv-next/serve.addr，若 /healthz 返回 ok:true 则无缝切入 vNext；
// 3. 否则 100% 保持原仓旧 nervd ConnectRPC 模式。
func resolveBoardVNextTarget(ctx context.Context, g GlobalConfig, vnextFlag bool, vnextAddr string) (bool, string) {
	explicitAddr := NormalizeVNextBaseURL(vnextAddr)
	if vnextFlag || explicitAddr != "" {
		if explicitAddr != "" {
			return true, explicitAddr
		}
		if discovered, ok := DiscoverVNextAddr(g.HomeDir); ok {
			return true, discovered
		}
		return true, defaultVNextBaseURL
	}
	if !g.endpointExplicit {
		if discovered, ok := DiscoverVNextAddr(g.HomeDir); ok && ProbeVNextHealthz(ctx, discovered) == nil {
			return true, discovered
		}
	}
	return false, ""
}

func (a *App) nowTime() time.Time {
	if a.NowUnix != nil {
		return time.Unix(a.NowUnix(), 0)
	}
	return time.Now()
}

// fetchBoardSnapshot 通过北向 ConnectRPC 聚合 Swarms、Agents、Messages、Rooms、Tasks 与 InboxCards。
func (a *App) fetchBoardSnapshot(
	ctx context.Context,
	c *Clients,
	g GlobalConfig,
	requestedSwarmID string,
	cwd string,
) (BoardSnapshot, error) {
	now := a.nowTime()
	snap := BoardSnapshot{
		Swarms:     []BoardSwarmItem{},
		Agents:     []BoardAgentItem{},
		Messages:   []BoardMessageItem{},
		Rooms:      []BoardRoomItem{},
		Tasks:      []BoardTaskItem{},
		InboxCards: []BoardInboxCard{},
		WebURL:     deriveWebURL(g.Endpoint),
		UpdatedAt:  now.UTC().Format(time.RFC3339),
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// 1. 第一波并发拉取：Swarms、MeshOverview、Projects、Agents、Inbox、Capabilities、Nodes 互无依赖，并发执行压缩 WAN RTT。
	var (
		swarmsResp *connect.Response[nervv1.ListSwarmsResponse]
		swarmsErr  error
		ovResp     *connect.Response[nervv1.GetMeshOverviewResponse]
		ovErr      error
		projResp   *connect.Response[nervv1.ListProjectsResponse]
		projErr    error
		agResp     *connect.Response[nervv1.ListAgentsResponse]
		agErr      error
		inbResp    *connect.Response[nervv1.ListInboxResponse]
		inbErr     error
		capResp    *connect.Response[nervv1.GetCapabilitiesResponse]
		capErr     error
		nodesResp  *connect.Response[nervv1.ListNodesResponse]
		nodesErr   error
	)

	var wave1 sync.WaitGroup
	wave1.Add(6)
	go func() {
		defer wave1.Done()
		swarmsResp, swarmsErr = c.Swarm.ListSwarms(reqCtx, connect.NewRequest(&nervv1.ListSwarmsRequest{}))
	}()
	go func() {
		defer wave1.Done()
		ovResp, ovErr = c.Swarm.GetMeshOverview(reqCtx, connect.NewRequest(&nervv1.GetMeshOverviewRequest{}))
	}()
	go func() {
		defer wave1.Done()
		projResp, projErr = c.Swarm.ListProjects(reqCtx, connect.NewRequest(&nervv1.ListProjectsRequest{}))
	}()
	go func() {
		defer wave1.Done()
		agResp, agErr = c.Swarm.ListAgents(reqCtx, connect.NewRequest(&nervv1.ListAgentsRequest{}))
	}()
	go func() {
		defer wave1.Done()
		inbResp, inbErr = c.Inbox.ListInbox(reqCtx, connect.NewRequest(&nervv1.ListInboxRequest{
			ClientId: g.ClientID,
		}))
	}()
	go func() {
		defer wave1.Done()
		capResp, capErr = c.Diagnostic.GetCapabilities(reqCtx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	}()
	if c.Mesh != nil {
		wave1.Add(1)
		go func() {
			defer wave1.Done()
			nodesResp, nodesErr = c.Mesh.ListNodes(reqCtx, connect.NewRequest(&nervv1.ListNodesRequest{}))
		}()
	}
	forumCh := startForumFetch(ctx, c)
	wave1.Wait()

	// 核心拉取 ListSwarms 必需成功，其余按确定性顺序校验非可选错误。
	if swarmsErr != nil {
		return snap, swarmsErr
	}

	var (
		overviewBySwarm = make(map[string]*nervv1.SwarmSummary)
		projectsByID    = make(map[string]*nervv1.Project)
		projects        []BoardProjectItem
		allAgents       []*nervv1.Agent
		inboxItems      []*nervv1.InboxItem
		pendingTotal    uint32
	)

	if ovErr == nil {
		pendingTotal = ovResp.Msg.GetPendingCardsTotal()
		for _, s := range ovResp.Msg.GetSwarms() {
			overviewBySwarm[s.GetSwarmId()] = s
		}
	} else if !isOptionalRPCErr(ovErr) {
		return snap, ovErr
	}

	if projErr == nil {
		projects = boardProjectsFromProto(projResp.Msg.GetProjects())
		for _, p := range projResp.Msg.GetProjects() {
			projectsByID[p.GetProjectId()] = p
		}
	} else if !isOptionalRPCErr(projErr) {
		return snap, projErr
	}

	if agErr == nil {
		allAgents = agResp.Msg.GetAgents()
	} else if !isOptionalRPCErr(agErr) {
		return snap, agErr
	}

	if inbErr == nil {
		inboxItems = inbResp.Msg.GetItems()
		if inbResp.Msg.GetPendingCardsTotal() > pendingTotal {
			pendingTotal = inbResp.Msg.GetPendingCardsTotal()
		}
	} else if !isOptionalRPCErr(inbErr) {
		return snap, inbErr
	}

	if capErr == nil {
		snap.TCBURL = deriveTCBURL(capResp.Msg)
	}

	if nodesResp != nil && nodesErr == nil {
		for _, nd := range nodesResp.Msg.GetNodes() {
			beacon := nd.GetBeacon()
			item := BoardNodeItem{
				NodeID:          nd.GetNodeId(),
				OwnerID:         nd.GetOwnerId(),
				State:           shortEnumName(nd.GetState().String(), "NODE_LIFECYCLE_STATE_"),
				Online:          nd.GetOnline(),
				DirectLatencyMs: nd.GetDirectLatencyMs(),
				RelayRegion:     nd.GetRelayRegion(),
				LocalTrustOnly:  nd.GetLocalTrustOnly(),
				HeartbeatAt:     rfc3339OrEmpty(beacon.GetReportedAt()),
				UpdatedAt:       rfc3339OrEmpty(nd.GetUpdatedAt()),
			}
			if beacon != nil {
				item.Hostname = beacon.GetHostname()
				item.OS = beacon.GetOs()
				item.Arch = beacon.GetArch()
				item.Harnesses = slices.Clone(beacon.GetHarnesses())
				item.LocalSwarms = slices.Clone(beacon.GetLocalSwarms())
			}
			if item.Online {
				snap.Summary.NodesOnline++
			}
			snap.Nodes = append(snap.Nodes, item)
		}
		slices.SortStableFunc(snap.Nodes, func(a, b BoardNodeItem) int {
			if a.Online != b.Online {
				if a.Online {
					return -1
				}
				return 1
			}
			return strings.Compare(a.NodeID, b.NodeID)
		})
		snap.Summary.NodesTotal = len(snap.Nodes)
	} else if nodesErr != nil && !isOptionalRPCErr(nodesErr) && connect.CodeOf(nodesErr) != connect.CodeNotFound {
		return snap, nodesErr
	}

	// 统计每 Agent / 每 Swarm 的待签审批卡数，并构造 InboxCards 列表
	pendingByAgent := make(map[string]uint32)
	pendingBySwarm := make(map[string]uint32)
	openInboxCount := uint32(0)
	for _, it := range inboxItems {
		card := it.GetCard()
		isPending := false
		if card != nil {
			if card.GetState() == nervv1.CardState_CARD_STATE_OPEN || card.GetState() == nervv1.CardState_CARD_STATE_UNSPECIFIED {
				isPending = true
			}
		} else if it.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED {
			isPending = true
		}
		if isPending {
			openInboxCount++
			if it.GetAgentId() != "" {
				pendingByAgent[it.GetAgentId()]++
			}
			if it.GetSwarmId() != "" {
				pendingBySwarm[it.GetSwarmId()]++
			}
		}
		snap.InboxCards = append(snap.InboxCards, buildBoardInboxCard(it, now, snap.TCBURL))
	}
	if openInboxCount > pendingTotal {
		pendingTotal = openInboxCount
	}

	// 归集每 Swarm 的 Agent 实时统计与路径匹配线索
	type agentAgg struct {
		working uint32
		waiting uint32
		blocked uint32
		dead    uint32
		paths   []string
	}
	aggBySwarm := make(map[string]*agentAgg)
	for _, ag := range allAgents {
		sid := ag.GetSwarmId()
		agg := aggBySwarm[sid]
		if agg == nil {
			agg = &agentAgg{}
			aggBySwarm[sid] = agg
		}
		st := normalizeAgentBoardState(ag.GetRuntimeState())
		switch st {
		case "RUNNING":
			agg.working++
			snap.Summary.WorkingAgents++
			snap.Summary.LiveAgents++
		case "WAITING":
			agg.waiting++
			snap.Summary.WaitingAgents++
			snap.Summary.LiveAgents++
		case "BLOCKED":
			agg.blocked++
			snap.Summary.BlockedAgents++
			snap.Summary.LiveAgents++
		case "DEAD":
			agg.dead++
			snap.Summary.DeadAgents++
		default:
			snap.Summary.LiveAgents++
		}
		if wb := ag.GetWorkspaceBinding(); wb != nil {
			if rp := strings.TrimSpace(wb.GetRepoId()); rp != "" {
				agg.paths = append(agg.paths, rp)
			}
			if wt := strings.TrimSpace(wb.GetWorktreeId()); wt != "" && filepath.IsAbs(wt) {
				agg.paths = append(agg.paths, wt)
			}
		}
		if wtPath := strings.TrimSpace(ag.GetDisplayMeta().GetTokens()["worktree_path"]); wtPath != "" && filepath.IsAbs(wtPath) {
			agg.paths = append(agg.paths, wtPath)
		}
	}

	normCWD := normalizeMatchPath(cwd)
	swarmByID := make(map[string]*nervv1.Swarm, len(swarmsResp.Msg.GetSwarms()))
	for _, sw := range swarmsResp.Msg.GetSwarms() {
		sid := sw.GetSwarmId()
		swarmByID[sid] = sw
		item := BoardSwarmItem{
			SwarmID:     sid,
			ProjectID:   sw.GetProjectId(),
			AuthorityID: sw.GetAuthorityId(),
			HomeEpoch:   sw.GetHomeStream().GetHomeEpoch(),
			Title:       sw.GetBrief().GetTitle(),
			TrustMode:   shortEnumName(sw.GetTrustMode().String(), "TRUST_MODE_"),
		}
		if proj := projectsByID[sw.GetProjectId()]; proj != nil {
			item.ProjectName = proj.GetName()
			item.RepoPaths = append(item.RepoPaths, proj.GetRepoIds()...)
		}
		if ov := overviewBySwarm[sid]; ov != nil {
			item.StatusBadge = ov.GetStatusBadge()
			item.WorkingAgents = ov.GetWorkingAgents()
			item.WaitingAgents = ov.GetWaitingAgents()
			item.BlockedAgents = ov.GetBlockedAgents()
			item.PendingCards = ov.GetPendingSovereignCards()
		}
		if agg := aggBySwarm[sid]; agg != nil {
			item.WorkingAgents = agg.working
			item.WaitingAgents = agg.waiting
			item.BlockedAgents = agg.blocked
			item.DeadAgents = agg.dead
			for _, p := range agg.paths {
				if !slices.Contains(item.RepoPaths, p) {
					item.RepoPaths = append(item.RepoPaths, p)
				}
			}
		}
		if pendingBySwarm[sid] > item.PendingCards {
			item.PendingCards = pendingBySwarm[sid]
		}
		if normCWD != "" {
			for _, rp := range item.RepoPaths {
				if pathMatchesCWD(normCWD, rp) {
					item.CWDMatched = true
					break
				}
			}
		}
		snap.Swarms = append(snap.Swarms, item)
	}

	// 按 --cwd 命中置顶，其次按 SwarmID 字典序稳定排列
	slices.SortStableFunc(snap.Swarms, func(a, b BoardSwarmItem) int {
		if a.CWDMatched != b.CWDMatched {
			if a.CWDMatched {
				return -1
			}
			return 1
		}
		return strings.Compare(a.SwarmID, b.SwarmID)
	})

	snap.Projects = aggregateBoardProjects(projects, snap.Swarms, nil, normCWD)
	snap.Summary.SwarmsTotal = len(snap.Swarms)
	snap.Summary.PendingCards = pendingTotal

	// 若未从 ListAgents 得到 Agent 计数，则从 MeshOverview 汇总回补
	if len(allAgents) == 0 {
		for _, sw := range snap.Swarms {
			snap.Summary.WorkingAgents += int(sw.WorkingAgents)
			snap.Summary.WaitingAgents += int(sw.WaitingAgents)
			snap.Summary.BlockedAgents += int(sw.BlockedAgents)
			snap.Summary.LiveAgents += int(sw.WorkingAgents + sw.WaitingAgents + sw.BlockedAgents)
		}
	}

	// 决定当前选中的 Swarm
	selectedID := strings.TrimSpace(requestedSwarmID)
	if selectedID == "" {
		selectedID = defaultBoardSwarmID(snap)
	}
	snap.SelectedSwarmID = selectedID

	// 构造全部 Agent 列表（选中 Swarm 的 Agent 排在前面）
	for _, ag := range allAgents {
		wb := ag.GetWorkspaceBinding()
		worktree := ""
		repoID := ""
		if wb != nil {
			worktree = wb.GetWorktreeId()
			repoID = wb.GetRepoId()
		}
		// 优先使用托管 worktree 的真实目录路径，便于本机终端焦点跳转（f 键）直达对应工作树。
		if wtPath := strings.TrimSpace(ag.GetDisplayMeta().GetTokens()["worktree_path"]); wtPath != "" {
			worktree = wtPath
		}
		launch := ag.GetDisplayMeta().GetTokens()
		snap.Agents = append(snap.Agents, BoardAgentItem{
			AgentID:        ag.GetAgentId(),
			SwarmID:        ag.GetSwarmId(),
			Name:           firstNonEmpty(ag.GetName(), ag.GetAgentId()),
			Role:           ag.GetRole(),
			Harness:        ag.GetHarness(),
			Model:          ag.GetModel(),
			NodeID:         ag.GetNodeId(),
			State:          normalizeAgentBoardState(ag.GetRuntimeState()),
			RuntimeState:   ag.GetRuntimeState().String(),
			BlockedKind:    shortEnumName(ag.GetBlockedKind().String(), "BLOCKED_KIND_"),
			BlockedReason:  ag.GetBlockedReason(),
			Worktree:       worktree,
			RepoID:         repoID,
			PendingCards:   pendingByAgent[ag.GetAgentId()],
			Effort:         launch["effort"],
			PermissionMode: shortEnumName(launch["permission_mode"], "PERMISSION_MODE_"),
			WorkDir:        launch["work_dir"],
			OwnershipMode:  shortEnumName(ag.GetOwnership().String(), "OWNERSHIP_MODE_"),
			TrustTier:      shortEnumName(ag.GetTrustTier().String(), "TRUST_TIER_"),
			OwnerID:        ag.GetOwnerId(),
			RoleFlags:      slices.Clone(ag.GetRoleFlags()),
			InstanceID:     ag.GetInstanceId(),
			RunEpoch:       ag.GetRunEpoch(),
			StopEpoch:      ag.GetStopEpoch(),
			TurnOpen:       ag.GetTurnOpen(),
			QuiesceState:   shortEnumName(ag.GetQuiesceState().String(), "QUIESCE_STATE_"),
			BaseCommit:     wb.GetBaseCommit(),
			Redacted:       ag.GetRedacted(),
		})
	}
	slices.SortStableFunc(snap.Agents, func(a, b BoardAgentItem) int {
		aSel := a.SwarmID == selectedID
		bSel := b.SwarmID == selectedID
		if aSel != bSel {
			if aSel {
				return -1
			}
			return 1
		}
		if a.SwarmID != b.SwarmID {
			return strings.Compare(a.SwarmID, b.SwarmID)
		}
		return strings.Compare(a.Name, b.Name)
	})

	// 2. 第二波并发拉取：当前选中 Swarm 的最新消息流、关联会议室与任务看板
	if selectedID != "" {
		selectedSwarm := swarmByID[selectedID]
		scopeRef := boardScopeForSwarm(selectedSwarm, selectedID, g.Issuer)
		projID := ""
		if selectedSwarm != nil {
			projID = selectedSwarm.GetProjectId()
		}

		var (
			msgResp  *connect.Response[nervv1.ReadMessagesResponse]
			mErr     error
			roomResp *connect.Response[nervv1.ListRoomsResponse]
			rErr     error
			taskResp *connect.Response[nervv1alpha1.ListTasksResponse]
			tErr     error
		)

		var wave2 sync.WaitGroup
		wave2.Add(3)
		go func() {
			defer wave2.Done()
			msgResp, mErr = c.Collab.ReadMessages(reqCtx, connect.NewRequest(&nervv1.ReadMessagesRequest{
				ScopeRef: scopeRef,
				Latest:   true,
				Limit:    50,
			}))
		}()
		go func() {
			defer wave2.Done()
			roomResp, rErr = c.Collab.ListRooms(reqCtx, connect.NewRequest(&nervv1.ListRoomsRequest{
				ProjectId:     projID,
				SwarmId:       selectedID,
				IncludeClosed: true,
			}))
		}()
		go func() {
			defer wave2.Done()
			taskResp, tErr = c.TaskBoard.ListTasks(reqCtx, connect.NewRequest(&nervv1alpha1.ListTasksRequest{
				SwarmId: selectedID,
			}))
		}()
		wave2.Wait()

		if mErr == nil {
			snap.Messages = append(snap.Messages, boardMessagesFromProto(msgResp.Msg.GetMessages())...)
		} else if !isOptionalRPCErr(mErr) && connect.CodeOf(mErr) != connect.CodeNotFound {
			return snap, mErr
		}

		if rErr == nil {
			for _, rm := range roomResp.Msg.GetRooms() {
				snap.Rooms = append(snap.Rooms, BoardRoomItem{
					RoomScopeRef:   rm.GetRoomScopeRef(),
					ProjectID:      rm.GetProjectId(),
					Topic:          rm.GetConfig().GetTopic(),
					Rhythm:         shortEnumName(rm.GetConfig().GetRhythm().String(), "ROOM_RHYTHM_"),
					Phase:          shortEnumName(rm.GetState().GetPhase().String(), "BLIND_ROUND_PHASE_"),
					Round:          rm.GetState().GetRound(),
					CommittedCount: rm.GetState().GetCommittedCount(),
					VoterCount:     rm.GetState().GetVoterCount(),
					Closed:         rm.GetClosed(),
					MinQuorum:      rm.GetState().GetMinQuorum(),
					Deadline:       rfc3339OrEmpty(rm.GetState().GetDeadline()),
					Participants:   roomParticipantIDs(rm.GetConfig().GetParticipants()),
					CreatedBy:      rm.GetCreatedBy().GetSubjectId(),
					CreatedAt:      rfc3339OrEmpty(rm.GetCreatedAt()),
					MyRole:         shortEnumName(rm.GetState().GetMyRole().String(), "ROOM_ROLE_"),
					AllowedActions: slices.Clone(rm.GetState().GetAllowedActions()),
					MyCommitRef:    rm.GetState().GetMyCommitRef(),
				})
			}
			// 进行中的会议室在前，同组内按创建时间倒序
			slices.SortStableFunc(snap.Rooms, func(a, b BoardRoomItem) int {
				if a.Closed != b.Closed {
					if a.Closed {
						return 1
					}
					return -1
				}
				return strings.Compare(b.CreatedAt, a.CreatedAt)
			})
		}

		if tErr == nil {
			for _, tk := range taskResp.Msg.GetTasks() {
				st := shortEnumName(tk.GetStatus().String(), "SWARM_TASK_STATUS_")
				switch tk.GetStatus() {
				case nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_OPEN:
					snap.Summary.TasksOpen++
				case nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS:
					snap.Summary.TasksInProg++
				case nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED:
					snap.Summary.TasksBlocked++
				case nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE:
					snap.Summary.TasksDone++
				}
				snap.Summary.TasksTotal++
				snap.Tasks = append(snap.Tasks, BoardTaskItem{
					TaskID:          tk.GetTaskId(),
					SwarmID:         tk.GetSwarmId(),
					Title:           tk.GetTitle(),
					Status:          st,
					Priority:        shortEnumName(tk.GetPriority().String(), "SWARM_TASK_PRIORITY_"),
					Workstream:      tk.GetWorkstream(),
					AssigneeAgentID: tk.GetAssigneeAgentId(),
					Channel:         tk.GetChannel(),
					BlockedReason:   tk.GetBlockedReason(),
					Body:            tk.GetBody(),
					CreatedBy:       tk.GetCreatedBy(),
					UpdatedAt:       unixNanoRFC3339(tk.GetUpdatedAtUnixNs()),
				})
			}
		}
	}

	select {
	case snap.ForumPosts = <-forumCh:
	case <-time.After(boardForumGrace):
	}
	return snap, nil
}

// swarmEnded 判定蜂群是否为「已结束」的历史群：
// vNext 模式下以权威 Status("stopped"|"active") 为准；旧模式下曾拉起过成员但已无任何活跃成员与待签卡即为已结束。
func swarmEnded(sw BoardSwarmItem, agents []BoardAgentItem) bool {
	if strings.EqualFold(sw.Status, "stopped") {
		return true
	}
	if strings.EqualFold(sw.Status, "active") {
		return false
	}
	if sw.WorkingAgents+sw.WaitingAgents+sw.BlockedAgents+sw.PendingCards > 0 {
		return false
	}
	if sw.DeadAgents > 0 {
		return true
	}
	dead := 0
	for _, ag := range agents {
		if ag.SwarmID != sw.SwarmID {
			continue
		}
		if !isAgentInactiveState(ag.State) {
			return false
		}
		dead++
	}
	return dead > 0
}

func boardProjectsFromProto(projects []*nervv1.Project) []BoardProjectItem {
	out := make([]BoardProjectItem, 0, len(projects))
	for _, p := range projects {
		out = append(out, BoardProjectItem{
			ProjectID:     p.GetProjectId(),
			Name:          firstNonEmpty(p.GetName(), p.GetProjectId()),
			OwnerID:       p.GetOwnerId(),
			RepoPaths:     slices.Clone(p.GetRepoIds()),
			ForumScopeRef: p.GetForumScopeRef(),
		})
	}
	return out
}

// aggregateBoardProjects 以已登记项目为底，汇总名下蜂群的路径与活态计数；归属未登记项目的蜂群补出兼容项目项。
// 排序为「命中当前目录 → 有活跃蜂群 → 名称」，因此首个项目即默认落地项目。
func aggregateBoardProjects(base []BoardProjectItem, swarms []BoardSwarmItem, agents []BoardAgentItem, normCWD string) []BoardProjectItem {
	out := make([]BoardProjectItem, 0, len(base))
	index := make(map[string]int, len(base))
	for _, p := range base {
		p.RepoPaths = slices.Clone(p.RepoPaths)
		p.ActiveSwarms, p.ArchivedSwarms, p.LiveAgents, p.PendingCards = 0, 0, 0, 0
		index[p.ProjectID] = len(out)
		out = append(out, p)
	}
	for _, sw := range swarms {
		i, known := index[sw.ProjectID]
		if !known {
			i = len(out)
			index[sw.ProjectID] = i
			out = append(out, BoardProjectItem{ProjectID: sw.ProjectID, Name: firstNonEmpty(sw.ProjectName, sw.ProjectID, "未分组")})
		}
		p := &out[i]
		for _, path := range sw.RepoPaths {
			if !slices.Contains(p.RepoPaths, path) {
				p.RepoPaths = append(p.RepoPaths, path)
			}
		}
		if swarmEnded(sw, agents) {
			p.ArchivedSwarms++
		} else {
			p.ActiveSwarms++
		}
		p.LiveAgents += int(sw.WorkingAgents + sw.WaitingAgents + sw.BlockedAgents)
		p.PendingCards += sw.PendingCards
		p.CWDMatched = p.CWDMatched || sw.CWDMatched
	}
	rank := make(map[string]int, len(out))
	for i := range out {
		p := &out[i]
		p.CWDMatched = p.CWDMatched || slices.ContainsFunc(p.RepoPaths, func(path string) bool { return pathMatchesCWD(normCWD, path) })
		if !p.CWDMatched {
			rank[p.ProjectID] += 2
		}
		if p.ActiveSwarms == 0 {
			rank[p.ProjectID]++
		}
	}
	slices.SortStableFunc(out, func(a, b BoardProjectItem) int {
		return cmp.Or(rank[a.ProjectID]-rank[b.ProjectID], strings.Compare(a.Name, b.Name), strings.Compare(a.ProjectID, b.ProjectID))
	})
	return out
}

// defaultBoardSwarmID 选择未指定 --swarm 时的默认蜂群：匹配当前目录的活跃群 → 任意活跃群 → 首个蜂群。
func defaultBoardSwarmID(snap BoardSnapshot) string {
	for _, p := range snap.Projects {
		for _, sw := range snap.Swarms {
			if sw.ProjectID == p.ProjectID && !swarmEnded(sw, snap.Agents) {
				return sw.SwarmID
			}
		}
	}
	if len(snap.Swarms) > 0 {
		return snap.Swarms[0].SwarmID
	}
	return ""
}

// 论坛拉取自主刷新起点并行进行，独立计时；主刷新完成后最多再等 boardForumGrace，超时即放弃本次论坛数据。
const (
	boardForumTimeout = 2 * time.Second
	boardForumGrace   = 200 * time.Millisecond
)

// boardForumLimit 单次拉取的论坛帖子上限（服务端按 seq 升序返回最早的 limit 条且不支持游标）。
const boardForumLimit = 200

// startForumFetch 与看板主刷新并行拉取公共论坛；论坛属可选能力，未启用或失败时返回 nil，绝不影响主快照。
func startForumFetch(ctx context.Context, c *Clients) <-chan []BoardForumPostItem {
	ch := make(chan []BoardForumPostItem, 1)
	if c.GlobalForum == nil {
		ch <- nil
		return ch
	}
	go func() {
		forumCtx, cancel := context.WithTimeout(ctx, boardForumTimeout)
		defer cancel()
		resp, err := c.GlobalForum.BrowseGlobalForum(forumCtx, connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{
			Limit: boardForumLimit,
		}))
		if err != nil {
			ch <- nil
			return
		}
		ch <- forumPostsFromProto(resp.Msg.GetPosts())
	}()
	return ch
}

// forumPostsFromProto 转换论坛帖子并按 seq 倒序排列（最新在前）；即使无帖也返回非 nil 切片。
func forumPostsFromProto(posts []*nervv1.BoardMessage) []BoardForumPostItem {
	out := make([]BoardForumPostItem, 0, len(posts))
	for _, p := range posts {
		out = append(out, BoardForumPostItem{
			Seq:       p.GetRef().GetSeq(),
			EventURI:  p.GetEventUri(),
			From:      p.GetFrom(),
			Title:     p.GetTitle(),
			Body:      p.GetBody(),
			RefURIs:   slices.Clone(p.GetRefUris()),
			CreatedAt: rfc3339OrEmpty(p.GetCreatedAt()),
		})
	}
	slices.SortStableFunc(out, func(a, b BoardForumPostItem) int { return cmp.Compare(b.Seq, a.Seq) })
	return out
}

func boardMessagesFromProto(msgs []*nervv1.BoardMessage) []BoardMessageItem {
	out := make([]BoardMessageItem, 0, len(msgs))
	for _, m := range msgs {
		mentions := m.GetResolvedMentions()
		if len(mentions) == 0 {
			mentions = m.GetExplicitMentions()
		}
		out = append(out, BoardMessageItem{
			Seq:       m.GetRef().GetSeq(),
			EventURI:  m.GetEventUri(),
			Channel:   m.GetChannel(),
			From:      m.GetFrom(),
			Intent:    shortEnumName(m.GetIntent().String(), "INTENT_KIND_"),
			Done:      m.GetIntent() == nervv1.IntentKind_INTENT_KIND_DONE,
			Title:     m.GetTitle(),
			Body:      m.GetBody(),
			Mentions:  mentions,
			RefURIs:   slices.Clone(m.GetRefUris()),
			Round:     m.GetRound(),
			CreatedAt: rfc3339OrEmpty(m.GetCreatedAt()),
		})
	}
	return out
}

func roomParticipantIDs(ps []*nervv1.RoomParticipant) []string {
	ids := make([]string, 0, len(ps))
	for _, p := range ps {
		ids = append(ids, firstNonEmpty(p.GetParticipantId(), p.GetPrincipal().GetSubjectId()))
	}
	return ids
}

func rfc3339OrEmpty(ts *timestamppb.Timestamp) string {
	if ts == nil || !ts.IsValid() {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}

func unixNanoRFC3339(ns int64) string {
	if ns <= 0 {
		return ""
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339)
}

func buildBoardInboxCard(it *nervv1.InboxItem, now time.Time, tcbURL string) BoardInboxCard {
	card := it.GetCard()
	res := BoardInboxCard{
		ItemID:  it.GetItemId(),
		Kind:    shortEnumName(it.GetKind().String(), "BLOCKED_KIND_"),
		SwarmID: it.GetSwarmId(),
		AgentID: it.GetAgentId(),
		Summary: strings.TrimSpace(it.GetRuntimeBlockedReason()),
	}
	if card != nil {
		res.CardID = card.GetCardId()
		res.CardRev = card.GetCardRev()
		res.ShortCode = card.GetShortCode()
		res.State = shortEnumName(card.GetState().String(), "CARD_STATE_")
		res.ActionType = card.GetActionType()
		res.AuthorityName = card.GetAuthorityName()
		res.RequiredPresence = shortEnumName(card.GetRequiredPresence().String(), "PRESENCE_TIER_")
		res.SovereignClass = shortEnumName(card.GetSovereignClass().String(), "SOVEREIGN_ACTION_CLASS_")
		res.LocalTrustOnly = card.GetLocalTrustOnly()
		res.RequiresTCB = cardRequiresTCB(card)
		res.RequiredSigners = slices.Clone(card.GetRequiredSigners())
		res.PayloadDeliveryMode = shortEnumName(card.GetPayloadDeliveryMode().String(), "PAYLOAD_DELIVERY_MODE_")
		res.OperatorSummaryUnsigned = card.GetOperatorSummaryUnsigned()
		for _, opt := range card.GetOptions() {
			res.Options = append(res.Options, BoardCardOption{
				OptionID:                 opt.GetOptionId(),
				Label:                    opt.GetLabel(),
				Scope:                    shortEnumName(opt.GetScope().String(), "PERMISSION_OPTION_SCOPE_"),
				RequiresSovereignSignoff: opt.GetRequiresSovereignSignoff(),
			})
		}
		if len(card.GetRenderedParams()) > 0 {
			var parts []string
			for _, rp := range card.GetRenderedParams() {
				res.RenderedParams = append(res.RenderedParams, BoardParamLine{
					Label:    rp.GetLabel(),
					OldValue: rp.GetOldValue(),
					NewValue: rp.GetNewValue(),
					Critical: rp.GetCritical(),
				})
				if rp.GetOldValue() != "" {
					parts = append(parts, fmt.Sprintf("%s:%s->%s", rp.GetLabel(), rp.GetOldValue(), rp.GetNewValue()))
				} else {
					parts = append(parts, fmt.Sprintf("%s=%s", rp.GetLabel(), rp.GetNewValue()))
				}
			}
			res.Summary = strings.Join(parts, " ")
		}
		if res.Summary == "" {
			res.Summary = firstNonEmpty(card.GetActionType(), it.GetRuntimeBlockedReason(), res.Kind)
		}
		if exp := card.GetExpiresAt(); exp != nil && exp.IsValid() {
			expTime := exp.AsTime()
			res.ExpiresAt = expTime.UTC().Format(time.RFC3339)
			rem := int64(expTime.Sub(now).Seconds())
			res.ExpiresInSec = rem
			if rem <= 0 {
				res.Expired = true
				res.ExpiresInSec = 0
			}
		}
		var hints []string
		if card.GetCardId() != "" {
			hints = append(hints, "nervctl inbox show "+card.GetCardId())
		} else if card.GetShortCode() != "" {
			hints = append(hints, "nervctl inbox show --short-code "+card.GetShortCode())
		}
		if tcbURL != "" && (card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF || card.GetRequiredPresence() != nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED) {
			hints = append(hints, "TCB: "+tcbURL)
		}
		res.DirectHint = strings.Join(hints, " | ")
	} else {
		if res.Summary == "" {
			res.Summary = res.Kind
		}
		if it.GetAgentId() != "" {
			res.DirectHint = "nervctl agent explain " + it.GetAgentId()
		}
	}
	return res
}

// cardRequiresTCB 严格判定审批卡是否必须通过独立可信端（TCB）或设备私钥验签，严禁 TUI 绕过签字。
func cardRequiresTCB(card *nervv1.PendingConfirmationCard) bool {
	if card == nil {
		return false
	}
	// 澄清提问卡走非主权自由文本回答通道（InboxService.AnswerQuestion）
	if card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		return false
	}
	if card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF {
		return true
	}
	if card.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_UNSPECIFIED {
		return true
	}
	if len(card.GetRequiredSigners()) > 1 {
		return true
	}
	if card.GetPayloadDeliveryMode() == nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY {
		return true
	}
	switch card.GetRequiredPresence() {
	case nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
		nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND:
		return true
	case nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY:
		return false
	default:
		// 未显式声明在场等级时，仅本机直批权限卡允许会话直批，其余保守要求 TCB 验签
		return !(card.GetLocalTrustOnly() && card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_PERMISSION)
	}
}

// boardScopeForSnapshotSwarm 根据当前快照元数据与 SwarmID 推导规范 board:// 作用域引用。
func boardScopeForSnapshotSwarm(snap BoardSnapshot, swarmID, issuer string) string {
	for _, sw := range snap.Swarms {
		if sw.SwarmID == swarmID {
			auth := firstNonEmpty(sw.AuthorityID, issuer, "local")
			epoch := sw.HomeEpoch
			if epoch == 0 {
				epoch = 1
			}
			return fmt.Sprintf("board://%s/%s/%d", auth, sw.SwarmID, epoch)
		}
	}
	return boardScopeForSwarm(nil, swarmID, issuer)
}

func boardScopeForSwarm(sw *nervv1.Swarm, swarmID, issuer string) string {
	if sw != nil {
		if hs := sw.GetHomeStream(); hs != nil && hs.GetAuthorityId() != "" && hs.GetScopeId() != "" {
			epoch := hs.GetHomeEpoch()
			if epoch == 0 {
				epoch = 1
			}
			return fmt.Sprintf("board://%s/%s/%d", hs.GetAuthorityId(), hs.GetScopeId(), epoch)
		}
		if sw.GetAuthorityId() != "" {
			return fmt.Sprintf("board://%s/%s/1", sw.GetAuthorityId(), sw.GetSwarmId())
		}
	}
	if scope, err := normalizeBoardScope(swarmID, issuer); err == nil {
		return scope
	}
	return fmt.Sprintf("board://local/%s/1", swarmID)
}

func normalizeAgentBoardState(st nervv1.RuntimeState) string {
	switch st {
	case nervv1.RuntimeState_RUNTIME_STATE_WORKING,
		nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING,
		nervv1.RuntimeState_RUNTIME_STATE_ARMED,
		nervv1.RuntimeState_RUNTIME_STATE_RECONCILING:
		return "RUNNING"
	case nervv1.RuntimeState_RUNTIME_STATE_WAITING:
		return "WAITING"
	case nervv1.RuntimeState_RUNTIME_STATE_BLOCKED:
		return "BLOCKED"
	case nervv1.RuntimeState_RUNTIME_STATE_DEAD:
		return "DEAD"
	case nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED:
		return "SUSPENDED"
	default:
		return "UNKNOWN"
	}
}

func shortEnumName(raw, prefix string) string {
	s := strings.TrimPrefix(raw, prefix)
	if s == "UNSPECIFIED" || s == raw && strings.HasSuffix(s, "_UNSPECIFIED") {
		return ""
	}
	return s
}

func isOptionalRPCErr(err error) bool {
	if err == nil {
		return false
	}
	return connect.CodeOf(err) == connect.CodeUnimplemented
}

func normalizeMatchPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if s == "~" || strings.HasPrefix(s, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if s == "~" {
				s = home
			} else {
				s = filepath.Join(home, s[2:])
			}
		}
	}
	if abs, err := filepath.Abs(s); err == nil {
		s = abs
	}
	return filepath.Clean(s)
}

func pathMatchesCWD(normCWD, rawCandidate string) bool {
	cand := normalizeMatchPath(rawCandidate)
	if normCWD == "" || cand == "" {
		return false
	}
	if normCWD == cand {
		return true
	}
	sep := string(filepath.Separator)
	return strings.HasPrefix(normCWD, cand+sep) || strings.HasPrefix(cand, normCWD+sep)
}

func formatHerdrTokenSummary(snap BoardSnapshot) string {
	return fmt.Sprintf("sw:%d ag:%d", snap.Summary.SwarmsTotal, snap.Summary.LiveAgents)
}

func formatHerdrAlertSummary(snap BoardSnapshot) string {
	var parts []string
	if snap.Summary.PendingCards > 0 {
		parts = append(parts, fmt.Sprintf("%s%d", tuiIconBlocked, snap.Summary.PendingCards))
	}
	if snap.Summary.BlockedAgents > 0 {
		parts = append(parts, fmt.Sprintf("blk:%d", snap.Summary.BlockedAgents))
	}
	return strings.Join(parts, " ")
}

func normalizeCanonicalDirPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || s == "-" {
		return ""
	}
	if s == "~" || strings.HasPrefix(s, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if s == "~" {
				s = home
			} else {
				s = filepath.Join(home, s[2:])
			}
		}
	}
	if !filepath.IsAbs(s) {
		return ""
	}
	clean := filepath.Clean(s)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return clean
}

// resolveAgentFocusWorkDir 按优先级为 `f` 键焦点跳转解析目标工作目录：
// 1. agent.Worktree（合法绝对/家目录路径优先）；
// 2. agent.RepoID 或所属 Swarm 的 RepoPaths[0]；
// 3. 若均无绝对路径但 Worktree 非空，仍回退原值交由宿主匹配报错。
func resolveAgentFocusWorkDir(agent BoardAgentItem, snap BoardSnapshot) string {
	if p := normalizeCanonicalDirPath(agent.Worktree); p != "" {
		return p
	}
	if p := normalizeCanonicalDirPath(agent.RepoID); p != "" {
		return p
	}
	for _, sw := range snap.Swarms {
		if sw.SwarmID != agent.SwarmID {
			continue
		}
		for _, rp := range sw.RepoPaths {
			if p := normalizeCanonicalDirPath(rp); p != "" {
				return p
			}
		}
		if len(sw.RepoPaths) > 0 {
			if raw := strings.TrimSpace(sw.RepoPaths[0]); raw != "" {
				return raw
			}
		}
		break
	}
	if wt := strings.TrimSpace(agent.Worktree); wt != "" && wt != "-" {
		return wt
	}
	return ""
}

// matchSwarmIDByWorkDir 按最新快照中各 Swarm 的 RepoPaths 最长路径前缀匹配焦点目录所属 SwarmID。
func matchSwarmIDByWorkDir(swarms []BoardSwarmItem, focusedCwd string) string {
	target := normalizeCanonicalDirPath(focusedCwd)
	if target == "" {
		return ""
	}
	bestSwarmID := ""
	bestPrefixLen := -1
	for _, sw := range swarms {
		for _, rp := range sw.RepoPaths {
			cand := normalizeCanonicalDirPath(rp)
			if cand == "" {
				continue
			}
			if cand == target || isHerdrSubpath(target, cand) {
				if len(cand) > bestPrefixLen {
					bestPrefixLen = len(cand)
					bestSwarmID = sw.SwarmID
				}
			}
		}
	}
	return bestSwarmID
}
