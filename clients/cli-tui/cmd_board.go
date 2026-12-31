package clitui

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

// Version 为 nerv-board 终端观察窗版本号（构建时可通过 -ldflags 覆写）。
var Version = "v0.1.5"

// IOStreams 封装命令行标准输入输出流，便于单测注入与管道探测。
type IOStreams struct {
	In       io.Reader
	Out      io.Writer
	Err      io.Writer
	ForceTTY *bool // 单测可覆写 TTY 探测结果；nil 时按字符设备自动探测
}

// StdIO 返回绑定进程标准流的配置。
func StdIO() IOStreams {
	return IOStreams{
		In:  os.Stdin,
		Out: os.Stdout,
		Err: os.Stderr,
	}
}

// IsTTY 判断输出流是否为交互式终端。
func (s IOStreams) IsTTY() bool {
	if s.ForceTTY != nil {
		return *s.ForceTTY
	}
	return isFileTerminal(s.Out)
}

// BoardSnapshot 是 `nerv-board --json` 与交互式 3D 分层玻璃观察窗共享的单一数据源快照。
type BoardSnapshot struct {
	Projects        []BoardProjectItem       `json:"projects,omitempty"`
	Swarms          []BoardSwarmItem         `json:"swarms"`
	Nodes           []BoardNodeItem          `json:"nodes,omitempty"`
	SelectedSwarmID string                   `json:"selected_swarm_id"`
	Agents          []BoardAgentItem         `json:"agents"`
	Messages        []BoardMessageItem       `json:"messages"`
	Summary         BoardSummaryCounts       `json:"summary"`
	UpdatedAt       string                   `json:"updated_at"`
	NodeID          string                   `json:"node_id,omitempty"`
	Debates         []BoardDebate            `json:"debates,omitempty"`
	Rooms           []BoardRoom              `json:"rooms,omitempty"`
	ForumThreads    []BoardForumThread       `json:"forum_threads,omitempty"`
	ArbiterRecords  []BoardArbiterRecord     `json:"arbiter_records,omitempty"`
	Escalations     []BoardArbiterEscalation `json:"escalations,omitempty"`
	MemoryEntries   []BoardMemoryEntry       `json:"memory_entries,omitempty"`
	Usage           *UsageSummary            `json:"usage,omitempty"`
	Head            int64                    `json:"head,omitempty"`
	Demo            bool                     `json:"demo,omitempty"`
}

// BoardSummaryCounts 汇总当前算力池与全部蜂群的核心状态计数。
type BoardSummaryCounts struct {
	SwarmsTotal        int `json:"swarms_total"`
	NodesTotal         int `json:"nodes_total,omitempty"`
	NodesOnline        int `json:"nodes_online,omitempty"`
	LiveAgents         int `json:"live_agents"`
	WorkingAgents      int `json:"working_agents"`
	WaitingAgents      int `json:"waiting_agents"`
	DeadAgents         int `json:"dead_agents"`
	PendingEscalations int `json:"pending_escalations"`
}

// BoardNodeItem 表示算力池中的单个节点在线状态与实测 Harness 能力摘要。
type BoardNodeItem struct {
	NodeID       string                   `json:"node_id"`
	Hostname     string                   `json:"hostname,omitempty"`
	Local        bool                     `json:"local,omitempty"`
	Online       bool                     `json:"online"`
	OS           string                   `json:"os,omitempty"`
	Arch         string                   `json:"arch,omitempty"`
	Harnesses    []string                 `json:"harnesses,omitempty"`
	HarnessCaps  []BoardHarnessCapability `json:"harness_caps,omitempty"`
	ActiveAgents int                      `json:"active_agents,omitempty"`
	MaxAgents    int                      `json:"max_agents,omitempty"`
	HeartbeatAt  string                   `json:"heartbeat_at,omitempty"`
}

// BoardProjectItem 表示按工作目录自动聚合的项目单元及其名下蜂群与活记忆汇总。
type BoardProjectItem struct {
	ProjectID          string   `json:"project_id"`
	Name               string   `json:"name"`
	RepoPaths          []string `json:"repo_paths,omitempty"`
	CWDMatched         bool     `json:"cwd_matched"`
	ActiveSwarms       int      `json:"active_swarms"`
	ArchivedSwarms     int      `json:"archived_swarms"`
	LiveAgents         int      `json:"live_agents"`
	PendingEscalations int      `json:"pending_escalations"`
	MemoryCount        int      `json:"memory_count,omitempty"`
	ForumCount         int      `json:"forum_count,omitempty"`
}

// BoardSwarmItem 表示看板中的单个蜂群摘要行。
type BoardSwarmItem struct {
	SwarmID            string   `json:"swarm_id"`
	ProjectID          string   `json:"project_id"`
	ProjectName        string   `json:"project_name,omitempty"`
	Title              string   `json:"title,omitempty"`
	Status             string   `json:"status,omitempty"`
	WorkDir            string   `json:"work_dir,omitempty"`
	OwnerID            string   `json:"owner_id,omitempty"`
	WorkingAgents      uint32   `json:"working_agents"`
	WaitingAgents      uint32   `json:"waiting_agents"`
	PendingEscalations int           `json:"pending_escalations,omitempty"`
	Usage              *UsageSummary `json:"usage,omitempty"`
	Head               int64         `json:"head,omitempty"`
	RepoPaths          []string `json:"repo_paths,omitempty"`
	CWDMatched         bool     `json:"cwd_matched"`
	UpdatedAt          string   `json:"updated_at,omitempty"`
}

// BoardAgentItem 表示看板中的单个成员运行态、Context 画像与工作树交付信息。
type BoardAgentItem struct {
	AgentID           string                 `json:"agent_id"`
	SwarmID           string                 `json:"swarm_id"`
	Name              string                 `json:"name"`
	Role              string                 `json:"role"`
	Harness           string                 `json:"harness"`
	Model             string                 `json:"model,omitempty"`
	Effort            string                 `json:"effort,omitempty"`
	NodeID            string                 `json:"node_id,omitempty"`
	State             string                 `json:"state"`
	OwnerID           string                 `json:"owner_id,omitempty"`
	ParentName        string                 `json:"parent_name,omitempty"`
	Depth             int                    `json:"depth,omitempty"`
	Workspace         string                 `json:"workspace,omitempty"`
	WorkDir           string                 `json:"work_dir,omitempty"`
	Worktree          string                 `json:"worktree,omitempty"`
	WorktreeBranch    string                 `json:"worktree_branch,omitempty"`
	SessionID         string                 `json:"session_id,omitempty"`
	HolderUDS         string                 `json:"holder_uds,omitempty"`
	ForkFrom          string                 `json:"fork_from,omitempty"`
	ForkMode          string                 `json:"fork_mode,omitempty"`
	Brief             string                 `json:"brief,omitempty"`
	Footprint         *BoardContextFootprint `json:"footprint,omitempty"`
	Usage             *UsageSummary          `json:"usage,omitempty"`
	WorktreeDiff      *BoardWorktreeDiff     `json:"worktree_diff,omitempty"`
	WorktreeDiffError string                 `json:"worktree_diff_error,omitempty"`
	LastSeq           int64                  `json:"last_seq,omitempty"`
}

// BoardMessageItem 表示当前选中蜂群的 #seq 协作消息。
type BoardMessageItem struct {
	Seq        uint64   `json:"seq"`
	Channel    string   `json:"channel,omitempty"`
	From       string   `json:"from"`
	Intent     string   `json:"intent"`
	Done       bool     `json:"done"`
	Title      string   `json:"title,omitempty"`
	Body       string   `json:"body"`
	Summary    string   `json:"summary,omitempty"`
	SpilledURI string   `json:"spilled_uri,omitempty"`
	Mentions   []string `json:"mentions,omitempty"`
	RefURIs    []string `json:"ref_uris,omitempty"`
	Links      []string `json:"links,omitempty"`
	MemoryNote string   `json:"memory_note,omitempty"`
	CreatedAt  string   `json:"created_at,omitempty"`
}

// Run 解析 nerv-board 命令行参数并启动 3D 分层玻璃观察窗或输出 JSON 快照，返回进程退出码。
func Run(ctx context.Context, args []string, ioStreams IOStreams) int {
	if ioStreams.In == nil {
		ioStreams.In = os.Stdin
	}
	if ioStreams.Out == nil {
		ioStreams.Out = os.Stdout
	}
	if ioStreams.Err == nil {
		ioStreams.Err = os.Stderr
	}
	if err := runBoardCLI(ctx, args, ioStreams); err != nil {
		fmt.Fprintf(ioStreams.Err, "nerv-board 错误: %v\n", err)
		return 1
	}
	return 0
}

func runBoardCLI(ctx context.Context, args []string, ioStreams IOStreams) error {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			if args[0] == "help" && len(args) > 1 {
				switch args[1] {
				case "follow":
					printFollowUsage(ioStreams.Out)
					return nil
				case "api":
					printAPIUsage(ioStreams.Out)
					return nil
				}
			}
			printBoardUsage(ioStreams.Out)
			return nil
		case "-v", "--version", "version":
			_, err := fmt.Fprintf(ioStreams.Out, "nerv-board %s\n", Version)
			return err
		case "follow":
			return runFollowCLI(ctx, args[1:], ioStreams)
		case "api":
			return runAPICLI(ctx, args[1:], ioStreams)
		}
	}

	fs := flag.NewFlagSet("nerv-board", flag.ContinueOnError)
	fs.SetOutput(ioStreams.Err)
	fs.Usage = func() { printBoardUsage(ioStreams.Err) }

	var (
		addr        string
		token       string
		swarmID     string
		project     string
		cwd         string
		overlay     string
		intervalRaw string
		jsonOut     bool
		watch       bool
		demo        bool
		showHelp    bool
		showVersion bool
	)
	fs.StringVar(&addr, "addr", "", "nerv-swarm HTTP 服务地址（默认读取 NERV_SWARM_ADDR → ~/.nerv-swarm/serve.addr → http://127.0.0.1:7620）")
	fs.StringVar(&token, "token", strings.TrimSpace(os.Getenv("NERV_SWARM_TOKEN")), "可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）")
	fs.StringVar(&swarmID, "swarm", "", "启动时默认选中的蜂群 ID")
	fs.StringVar(&project, "project", "", "启动时默认定位的项目 ID 或项目名称")
	fs.StringVar(&cwd, "cwd", "", "工作目录（用于按项目路径置顶匹配蜂群，默认当前目录）")
	fs.StringVar(&overlay, "overlay", "", "启动时直达的 Z=+1 浮层（map|nodes|forum|memory|inbox|star|palette|help）")
	fs.StringVar(&intervalRaw, "interval", "2s", "保底刷新与 --watch 轮询周期（如 2s、500ms）")
	fs.BoolVar(&jsonOut, "json", false, "以结构化 JSON 输出观测快照（搭配 --watch 持续输出 NDJSON）")
	fs.BoolVar(&watch, "watch", false, "与 --json 或非 TTY 管道联用，按 --interval 持续输出 NDJSON 快照")
	fs.BoolVar(&demo, "demo", false, "启动内置离线演示模式（零网络预览 3D 分层玻璃观察窗）")
	fs.BoolVar(&showHelp, "help", false, "显示命令行帮助")
	fs.BoolVar(&showHelp, "h", false, "显示命令行帮助")
	fs.BoolVar(&showVersion, "version", false, "显示版本号")
	fs.BoolVar(&showVersion, "v", false, "显示版本号")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if showHelp {
		printBoardUsage(ioStreams.Out)
		return nil
	}
	if showVersion {
		_, err := fmt.Fprintf(ioStreams.Out, "nerv-board %s\n", Version)
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("不接受额外位置参数: %s（运行 nerv-board --help 查看用法）", strings.Join(fs.Args(), " "))
	}

	normOverlay, err := normalizeOverlayOption(overlay)
	if err != nil {
		return err
	}

	interval, err := time.ParseDuration(strings.TrimSpace(intervalRaw))
	if err != nil || interval < 200*time.Millisecond {
		return fmt.Errorf("非法 --interval 参数 %q（需为合法时长且不小于 200ms）", intervalRaw)
	}

	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		if wd, wdErr := os.Getwd(); wdErr == nil {
			cwd = wd
		}
	}

	sigCtx, stopSig := signal.NotifyContext(parentOrBg(ctx), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	var backend BoardBackend
	if demo {
		backend = NewDemoBackend(cwd, nil)
	} else {
		resolvedAddr := ResolveServeAddr(addr, os.Getenv("NERV_SWARM_ADDR"), os.Getenv("NERV_SWARM_DATA_DIR"), "")
		backend = NewVNextBackend(VNextBackendConfig{
			BaseURL: resolvedAddr,
			Token:   strings.TrimSpace(token),
		})
	}

	swarmID = strings.TrimSpace(swarmID)
	project = strings.TrimSpace(project)

	fetchForProject := func(fCtx context.Context, activeSwarm string) (BoardSnapshot, error) {
		snap, fErr := backend.FetchSnapshot(fCtx, activeSwarm, cwd)
		if fErr != nil || activeSwarm != "" || project == "" {
			return snap, fErr
		}
		if idx := findMatchingProjectIndex(snap.Projects, project); idx >= 0 {
			pid := snap.Projects[idx].ProjectID
			if target := firstSwarmIDForProject(snap, pid); target != "" && target != snap.SelectedSwarmID {
				return backend.FetchSnapshot(fCtx, target, cwd)
			}
		}
		return snap, nil
	}

	// 结构化 JSON / NDJSON 管道模式
	if jsonOut || watch || !ioStreams.IsTTY() {
		if !watch {
			snap, fErr := fetchForProject(sigCtx, swarmID)
			if fErr != nil {
				return fErr
			}
			return writePrettyJSON(ioStreams.Out, snap)
		}
		return runBoardJSONWatch(sigCtx, ioStreams.Out, fetchForProject, swarmID, interval)
	}

	return RunBoardTUI(sigCtx, BoardTUIConfig{
		IO:             ioStreams,
		Backend:        backend,
		InitialSwarm:   swarmID,
		InitialProject: project,
		InitialOverlay: normOverlay,
		Cwd:            cwd,
		Interval:       interval,
		FetchFn:        fetchForProject,
	})
}

func normalizeOverlayOption(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "":
		return "", nil
	case "map", "topology":
		return "map", nil
	case "nodes":
		return "nodes", nil
	case "forum":
		return "forum", nil
	case "memory", "mem":
		return "memory", nil
	case "inbox", "escalations":
		return "inbox", nil
	case "star":
		return "star", nil
	case "palette", "menu":
		return "palette", nil
	case "help":
		return "help", nil
	default:
		return "", fmt.Errorf("不支持的 --overlay 取值 %q（可选: map | nodes | forum | memory | inbox | star | palette | help）", raw)
	}
}

func printBoardUsage(w io.Writer) {
	fmt.Fprint(w, `nerv-board — nerv-swarm 3D 分层玻璃终端观察窗

用法:
  nerv-board [选项]
  nerv-board follow --swarm <id> --agent <name> [选项]
  nerv-board api <METHOD> <PATH> [选项]

子命令:
  follow              实时跟看单个成员的 Trace 流、关联公告板消息并输出 OSC 7501 状态
  api                 通用回环 HTTP API 透传（支持 GET|POST|PATCH|DELETE 与 --data）

选项:
  --addr <url>        nerv-swarm HTTP 服务地址
                      优先级: --addr → NERV_SWARM_ADDR → ~/.nerv-swarm/serve.addr（可用 NERV_SWARM_DATA_DIR 覆写）→ http://127.0.0.1:7620
  --token <token>     可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）
  --swarm <id>        启动时默认选中的蜂群 ID
  --project <id|name> 启动时默认定位的项目 ID 或名称
  --cwd <dir>         工作目录（用于置顶匹配当前目录项目，默认当前目录）
  --overlay <name>    启动时直达的 Z=+1 悬浮浮层: map | nodes | forum | memory | inbox | star | palette | help
  --interval <dur>    保底轮询周期（默认 2s，最小 200ms）
  --json              以结构化 JSON 输出单次观测快照
  --watch             持续按 --interval 流式输出紧凑 NDJSON 快照
  --demo              离线演示模式（无需启动服务端，完整预览 3D 分层交互）
  -v, --version       显示版本号
  -h, --help          显示本帮助信息

环境变量:
  NERV_SWARM_ADDR      默认服务地址
  NERV_SWARM_TOKEN     默认 Bearer 访问令牌
  NERV_SWARM_DATA_DIR  自定义状态目录（自动读取其中的 serve.addr）
`)
}

func writePrettyJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}

func runBoardJSONWatch(
	ctx context.Context,
	out io.Writer,
	fetchFn func(context.Context, string) (BoardSnapshot, error),
	swarmID string,
	interval time.Duration,
) error {
	emitLine := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "%s\n", b)
		return err
	}

	first, err := fetchFn(ctx, swarmID)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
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
					"updated_at": time.Now().UTC().Format(time.RFC3339),
				})
				continue
			}
			if err := emitLine(snap); err != nil {
				return err
			}
		}
	}
}

// ---------- 项目聚合与路径匹配 ----------

// swarmEnded 判定蜂群是否为「已结束」的历史群。
func swarmEnded(sw BoardSwarmItem, agents []BoardAgentItem) bool {
	if strings.EqualFold(sw.Status, "stopped") {
		return true
	}
	if strings.EqualFold(sw.Status, "active") {
		return false
	}
	if sw.WorkingAgents+sw.WaitingAgents > 0 || sw.PendingEscalations > 0 {
		return false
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

// aggregateBoardProjects 以蜂群工作目录聚合项目条目及活态计数。
// 排序为「命中当前目录 → 有活跃蜂群 → 名称」，因此首个项目即默认落地项目。
func aggregateBoardProjects(base []BoardProjectItem, swarms []BoardSwarmItem, agents []BoardAgentItem, normCWD string) []BoardProjectItem {
	out := make([]BoardProjectItem, 0, len(base))
	index := make(map[string]int, len(base))
	for _, p := range base {
		p.RepoPaths = slices.Clone(p.RepoPaths)
		p.ActiveSwarms, p.ArchivedSwarms, p.LiveAgents, p.PendingEscalations = 0, 0, 0, 0
		index[p.ProjectID] = len(out)
		out = append(out, p)
	}
	for _, sw := range swarms {
		i, known := index[sw.ProjectID]
		if !known {
			i = len(out)
			index[sw.ProjectID] = i
			out = append(out, BoardProjectItem{
				ProjectID: sw.ProjectID,
				Name:      firstNonEmpty(sw.ProjectName, sw.ProjectID, "未分组"),
			})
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
		p.LiveAgents += int(sw.WorkingAgents + sw.WaitingAgents)
		p.PendingEscalations += sw.PendingEscalations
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

func findMatchingProjectIndex(projects []BoardProjectItem, target string) int {
	want := strings.TrimSpace(target)
	if want == "" {
		return -1
	}
	for i, p := range projects {
		if p.ProjectID == want {
			return i
		}
	}
	for i, p := range projects {
		if strings.EqualFold(p.Name, want) {
			return i
		}
	}
	norm := normalizeMatchPath(want)
	for i, p := range projects {
		if slices.ContainsFunc(p.RepoPaths, func(path string) bool { return pathMatchesCWD(norm, path) }) {
			return i
		}
	}
	return -1
}

func firstSwarmIDForProject(snap BoardSnapshot, projectID string) string {
	for _, sw := range snap.Swarms {
		if sw.ProjectID == projectID && !swarmEnded(sw, snap.Agents) {
			return sw.SwarmID
		}
	}
	for _, sw := range snap.Swarms {
		if sw.ProjectID == projectID {
			return sw.SwarmID
		}
	}
	return ""
}

func normalizeMatchPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = expandHomePath(s, "")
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
