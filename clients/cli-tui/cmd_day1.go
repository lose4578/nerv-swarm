package clitui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const localTrustOnlyNotice = "LOCAL_TRUST_ONLY：单机 standalone 模式对本机同 UID Agent 无防护，仅提供流程级隔离"

// defaultLaunchStandaloneDaemon 以 setsid 后台脱离方式拉起本机 standalone nervd，
// 固定监听 127.0.0.1:7420 与 UDS（不降级为随机端口 :0），日志落盘 ~/.nerv/logs/nervd.log 并写入 ~/.nerv/nervd.pid。
func defaultLaunchStandaloneDaemon(_ context.Context, bin, endpoint string) error {
	resolved, err := resolveNervdBinary(bin)
	if err != nil {
		target := bin
		if target == "" {
			target = "nervd"
		}
		return NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			fmt.Sprintf("未找到守护进程可执行文件 %q: %v", target, err),
			"请先安装/构建 nervd，或通过 --nervd-bin / NERVD_BIN 指定路径",
			"",
		)
	}

	var args []string
	switch {
	case strings.HasPrefix(endpoint, "unix://"):
		sockPath := strings.TrimPrefix(endpoint, "unix://")
		if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
			return fmt.Errorf("创建套接字目录失败: %w", err)
		}
		args = []string{"standalone", "--listen", defaultStandaloneListenAddr, "--uds", sockPath}
	case strings.HasPrefix(endpoint, "http://"), strings.HasPrefix(endpoint, "https://"):
		u, parseErr := url.Parse(endpoint)
		if parseErr != nil || u.Host == "" {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法 endpoint %q", endpoint), "示例: http://127.0.0.1:7420 或 unix:///path/nervd.sock", "")
		}
		args = []string{"standalone", "--listen", u.Host}
		if sockPath := defaultDaemonSockPath(); sockPath != "" && len(sockPath) < 100 {
			if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
				return fmt.Errorf("创建套接字目录失败: %w", err)
			}
			args = append(args, "--uds", sockPath)
		}
	default:
		args = []string{"standalone", "--endpoint", endpoint}
	}

	devNull, err := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()

	logPath := defaultDaemonLogPath()
	if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
		return fmt.Errorf("创建日志目录失败: %w", err)
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("打开守护进程日志文件失败: %w", err)
	}
	defer logFile.Close()

	cmd := exec.Command(resolved, args...)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = detachSysProcAttr()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("拉起 nervd standalone 失败: %w", err)
	}
	if err := writeDaemonPID(defaultDaemonPIDPath(), cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()
		return err
	}
	return cmd.Process.Release()
}

// runUp 实现 `nervctl up`：幂等探测本机 standalone nervd 或自动拉起，持续标注 LOCAL_TRUST_ONLY。
func (a *App) runUp(ctx context.Context, g *GlobalConfig, args []string) error {
	// nervctl up 专用于本机 standalone，未显式指定 --endpoint / NERV_ENDPOINT 时始终探测本机 UDS，不回退远端登录凭据。
	if !g.endpointExplicit {
		g.Endpoint = defaultLocalEndpoint()
		g.endpointExplicit = true
		g.applyCredentialDefaults()
	}
	fs := newFlagSet("up")
	bindGlobalFlags(fs, g, true)
	var nervdBin string
	var waitMs int
	var noSpawn bool
	fs.StringVar(&nervdBin, "nervd-bin", os.Getenv("NERVD_BIN"), "nervd 可执行文件路径")
	fs.IntVar(&waitMs, "wait-ms", 3000, "拉起后等待就绪超时（毫秒）")
	fs.BoolVar(&noSpawn, "no-spawn", false, "仅探测不自动拉起守护进程")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if waitMs <= 0 {
		waitMs = 3000
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}

	type upOutput struct {
		Status          string   `json:"status"`
		Started         bool     `json:"started"`
		Endpoint        string   `json:"endpoint"`
		WebURL          string   `json:"web_url"`
		TCBURL          string   `json:"tcb_url,omitempty"`
		LogPath         string   `json:"log_path"`
		ProtocolVersion string   `json:"protocol_version"`
		Services        []string `json:"services,omitempty"`
		LocalTrustOnly  bool     `json:"local_trust_only"`
		TrustNotice     string   `json:"trust_notice"`
	}

	emit := func(status string, started bool, caps *nervv1.GetCapabilitiesResponse) error {
		out := upOutput{
			Status:          status,
			Started:         started,
			Endpoint:        g.Endpoint,
			WebURL:          deriveWebURL(g.Endpoint),
			TCBURL:          deriveTCBURL(caps),
			LogPath:         defaultDaemonLogPath(),
			ProtocolVersion: caps.GetProtocolVersion(),
			Services:        caps.GetServices(),
			LocalTrustOnly:  true,
			TrustNotice:     localTrustOnlyNotice,
		}
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, out)
		}
		pairs := [][2]string{
			{"状态", out.Status},
			{"本次拉起", strconv.FormatBool(out.Started)},
			{"端点", out.Endpoint},
			{"Web 控制台", out.WebURL},
		}
		if out.TCBURL != "" {
			pairs = append(pairs, [2]string{"TCB 确认页", out.TCBURL})
		}
		pairs = append(pairs,
			[2]string{"日志文件", out.LogPath},
			[2]string{"协议版本", out.ProtocolVersion},
			[2]string{"信任模式", "LOCAL_TRUST_ONLY"},
			[2]string{"安全提示", out.TrustNotice},
		)
		return WriteKV(a.IO.Out, pairs)
	}

	// 1. 幂等探测：若已在运行直接复用
	if resp, err := c.Diagnostic.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{})); err == nil {
		return emit("running", false, resp.Msg)
	}

	if noSpawn {
		return NewCLIError(ExitUnknown, "unknown", fmt.Sprintf("端点 %s 未就绪且已指定 --no-spawn", g.Endpoint), "请手动启动 nervd standalone 或去掉 --no-spawn", "")
	}

	launcher := a.Launcher
	if launcher == nil {
		launcher = defaultLaunchStandaloneDaemon
	}
	if err := launcher(ctx, nervdBin, g.Endpoint); err != nil {
		return err
	}

	// 2. 轮询等待守护进程就绪
	deadline := time.Now().Add(time.Duration(waitMs) * time.Millisecond)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := c.Diagnostic.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
		if err == nil {
			return emit("started", true, resp.Msg)
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return ErrorFromRPC(ctx.Err(), "")
		case <-time.After(50 * time.Millisecond):
		}
	}
	return NewCLIError(
		ExitUnknown,
		"unknown",
		fmt.Sprintf("已拉起 nervd standalone 但在 %dms 内未探测到就绪: %v", waitMs, lastErr),
		"请检查本机 nervd 日志或 endpoint 配置",
		"",
	)
}

// runSwarm 派发 `nervctl swarm start`。
func (a *App) runSwarm(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "swarm 缺少子命令", "支持: nervctl swarm start", "")
	}
	switch args[0] {
	case "start":
		return a.runSwarmStart(ctx, g, args[1:])
	case "list":
		return a.runSwarmList(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 swarm 子命令: %s", args[0]), "支持: nervctl swarm start | list", "")
	}
}

func (a *App) runSwarmStart(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("swarm start")
	bindGlobalFlags(fs, g, true)
	var profile, project, title, body, repoConfig string
	var noDefaultPrompt, repoLess bool
	fs.StringVar(&profile, "profile", "local", "Owner Profile 名称")
	fs.StringVar(&project, "project", "default", "所属 Project ID")
	fs.StringVar(&title, "title", "", "Swarm 初始目标标题")
	fs.StringVar(&body, "body", "", "Swarm 初始目标正文")
	fs.BoolVar(&noDefaultPrompt, "no-default-prompt", false, "禁用内置默认角色卡")
	fs.StringVar(&repoConfig, "repo-config", "", "仓库配置文件路径")
	fs.BoolVar(&repoLess, "repo-less", false, "是否创建无仓库短期执行群")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("project:" + project)
	if err != nil {
		return err
	}

	resp, err := c.Swarm.StartSwarm(ctx, connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             opKey,
		ProjectId:         project,
		ProfileName:       profile,
		NoDefaultPrompt:   noDefaultPrompt,
		InitialBriefTitle: title,
		InitialBriefBody:  body,
		RepoConfigPath:    repoConfig,
		RepoLess:          repoLess,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if resp.Msg.GetPendingCardId() != "" {
		return NewCLIError(
			ExitSovereignSignoffRequired,
			"sovereign_signoff_required",
			"启动 Swarm 超出节点委托包络，需主权物理在场签字",
			"请在已绑定的独立可信端确认卡片后再继续",
			resp.Msg.GetPendingCardId(),
		)
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	sw := resp.Msg.GetSwarm()
	return WriteKV(a.IO.Out, [][2]string{
		{"Swarm ID", sw.GetSwarmId()},
		{"Project", sw.GetProjectId()},
		{"Authority", sw.GetAuthorityId()},
		{"信任模式", sw.GetTrustMode().String()},
		{"Profile", profile},
	})
}

// runChat 实现 `nervctl chat <swarm> [post|read|tail|draft]` 与 `--draft-active` 避让上报。
func (a *App) runChat(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "chat 缺少目标 <swarm>", "用法: nervctl chat <swarm> post|read|tail [--draft-active]", "")
	}
	swarmArg := args[0]
	rest := args[1:]

	scopeRef, err := normalizeBoardScope(swarmArg, g.Issuer)
	if err != nil {
		return err
	}

	// 支持直接 `nervctl chat <swarm> --draft-active [--agent A]`
	if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
		return a.runChatDraft(ctx, g, scopeRef, rest)
	}

	switch rest[0] {
	case "post":
		return a.runChatPost(ctx, g, scopeRef, rest[1:])
	case "read":
		return a.runChatRead(ctx, g, scopeRef, rest[1:])
	case "tail":
		return a.runChatTail(ctx, g, scopeRef, rest[1:])
	case "draft":
		return a.runChatDraft(ctx, g, scopeRef, rest[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 chat 动作: %s", rest[0]), "支持: post | read | tail | draft", "")
	}
}

func normalizeBoardScope(raw, issuer string) (string, error) {
	if strings.Contains(raw, "://") {
		if _, _, _, err := parseScopeRefLocal(raw); err != nil {
			return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法规范 scope_ref: %v", err), "格式示例: board://<authority>/<swarm>/<epoch>", "")
		}
		return raw, nil
	}
	auth := issuer
	if auth == "" {
		auth = "local"
	}
	scope := fmt.Sprintf("board://%s/%s/1", auth, raw)
	if _, _, _, err := parseScopeRefLocal(scope); err != nil {
		return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法 swarm 标识 %q: %v", raw, err), "仅允许字母、数字与 -_.", "")
	}
	return scope, nil
}

func (a *App) runChatDraft(ctx context.Context, g *GlobalConfig, scopeRef string, args []string) error {
	fs := newFlagSet("chat draft")
	bindGlobalFlags(fs, g, true)
	var draftActive bool
	var active bool
	var agentID string
	fs.BoolVar(&draftActive, "draft-active", false, "激活人类打字草稿避让态（60s 硬上限）")
	fs.BoolVar(&active, "active", true, "草稿态开关")
	fs.StringVar(&agentID, "agent", "", "目标 Agent ID（可选）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	isActive := active
	if draftActive {
		isActive = true
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Stream.UpdateDraft(ctx, connect.NewRequest(&nervv1.UpdateDraftRequest{
		ClientId:       g.ClientID,
		TargetScopeRef: scopeRef,
		TargetAgentId:  agentID,
		Active:         isActive,
	}))
	if err != nil {
		return ErrorFromRPC(err, scopeRef)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	st := resp.Msg.GetState()
	return WriteKV(a.IO.Out, [][2]string{
		{"作用域", st.GetTargetScopeRef()},
		{"目标 Agent", st.GetTargetAgentId()},
		{"草稿避让激活", strconv.FormatBool(st.GetActive())},
		{"60s 硬上限剩余(ms)", strconv.FormatUint(uint64(st.GetHardCapRemainingMs()), 10)},
	})
}

func (a *App) runChatPost(ctx context.Context, g *GlobalConfig, scopeRef string, args []string) error {
	fs := newFlagSet("chat post")
	bindGlobalFlags(fs, g, true)
	var channel, intentStr, title, body, mentionsRaw, agentID string
	var round uint
	var draftActive bool
	fs.StringVar(&channel, "channel", "general", "频道名")
	fs.StringVar(&intentStr, "intent", "message", "消息意图: message|done|round_entry")
	fs.StringVar(&title, "title", "", "标题")
	fs.StringVar(&body, "body", "", "正文")
	fs.StringVar(&mentionsRaw, "mention", "", "逗号分隔结构化点名列表")
	fs.UintVar(&round, "round", 0, "盲评轮次（intent=round_entry 必填）")
	fs.BoolVar(&draftActive, "draft-active", false, "发帖前先上报 draft_active=true 并在发帖后解除")
	fs.StringVar(&agentID, "agent", "", "draft_active 关联的目标 Agent ID")

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if body == "" && len(pos) > 0 {
		body = strings.Join(pos, " ")
	}
	if body == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "消息正文不能为空", "请通过 --body 或位置参数提供正文", "")
	}

	intent, err := parseIntentKind(intentStr)
	if err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}

	if draftActive {
		if _, err := c.Stream.UpdateDraft(ctx, connect.NewRequest(&nervv1.UpdateDraftRequest{
			ClientId:       g.ClientID,
			TargetScopeRef: scopeRef,
			TargetAgentId:  agentID,
			Active:         true,
		})); err != nil {
			return ErrorFromRPC(err, scopeRef)
		}
		defer func() {
			_, _ = c.Stream.UpdateDraft(ctx, connect.NewRequest(&nervv1.UpdateDraftRequest{
				ClientId:       g.ClientID,
				TargetScopeRef: scopeRef,
				TargetAgentId:  agentID,
				Active:         false,
			}))
		}()
	}

	opKey, err := g.NewOpKey(scopeRef)
	if err != nil {
		return err
	}
	resp, err := c.Collab.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            opKey,
		ScopeRef:         scopeRef,
		Channel:          channel,
		Intent:           intent,
		Title:            title,
		Body:             body,
		ExplicitMentions: splitCSV(mentionsRaw),
		Round:            uint32(round),
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	msg := resp.Msg.GetMessage()
	return WriteKV(a.IO.Out, [][2]string{
		{"事件 URI", msg.GetEventUri()},
		{"序号", strconv.FormatUint(msg.GetRef().GetSeq(), 10)},
		{"频道", msg.GetChannel()},
		{"意图", msg.GetIntent().String()},
	})
}

func (a *App) runChatRead(ctx context.Context, g *GlobalConfig, scopeRef string, args []string) error {
	fs := newFlagSet("chat read")
	bindGlobalFlags(fs, g, true)
	var channel, seqsRaw string
	var limit uint
	fs.StringVar(&channel, "channel", "", "频道过滤")
	fs.StringVar(&seqsRaw, "seqs", "", "定点序号列表（逗号分隔，不推进游标）")
	fs.UintVar(&limit, "limit", 20, "最大返回条数")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	seqs, err := parseUint64CSV(seqsRaw)
	if err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Collab.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Channel:  channel,
		Seqs:     seqs,
		Limit:    uint32(limit),
	}))
	if err != nil {
		return ErrorFromRPC(err, scopeRef)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetMessages()))
	for _, m := range resp.Msg.GetMessages() {
		rows = append(rows, []string{
			strconv.FormatUint(m.GetRef().GetSeq(), 10),
			m.GetFrom(),
			m.GetChannel(),
			m.GetIntent().String(),
			m.GetBody(),
		})
	}
	return WriteTable(a.IO.Out, []string{"SEQ", "FROM", "CHANNEL", "INTENT", "BODY"}, rows)
}

func (a *App) runChatTail(ctx context.Context, g *GlobalConfig, scopeRef string, args []string) error {
	fs := newFlagSet("chat tail")
	bindGlobalFlags(fs, g, true)
	var channel string
	var maxBuf uint
	fs.StringVar(&channel, "channel", "", "频道过滤")
	fs.UintVar(&maxBuf, "max-buffer", 64, "服务端有界缓冲条数")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	stream, err := c.Stream.TailScope(ctx, connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef:       scopeRef,
		Channel:        channel,
		MaxBufferItems: uint32(maxBuf),
	}))
	if err != nil {
		return ErrorFromRPC(err, scopeRef)
	}
	defer stream.Close()

	format := ResolveFormat(*g, a.IO)
	for stream.Receive() {
		msg := stream.Msg()
		if format == FormatJSON {
			if err := WriteJSON(a.IO.Out, msg); err != nil {
				return err
			}
			continue
		}
		switch f := msg.GetFrame().(type) {
		case *nervv1.TailScopeResponse_Message:
			bm := f.Message
			fmt.Fprintf(a.IO.Out, "#%d [%s] %s: %s\n", bm.GetRef().GetSeq(), bm.GetChannel(), bm.GetFrom(), bm.GetBody())
		case *nervv1.TailScopeResponse_RoomState:
			rs := f.RoomState
			fmt.Fprintf(a.IO.Out, "[ROOM] rhythm=%s round=%d phase=%s committed=%d\n", rs.GetRhythm(), rs.GetRound(), rs.GetPhase(), rs.GetCommittedCount())
		case *nervv1.TailScopeResponse_Missed:
			fmt.Fprintf(a.IO.Out, "[MISSED] reason=%s\n", f.Missed.GetReason())
		case *nervv1.TailScopeResponse_InitialBarriers:
			fmt.Fprintf(a.IO.Out, "[BARRIERS] sub=%s count=%d\n", msg.GetSubscriptionId(), len(f.InitialBarriers.GetScopeBarriers()))
		}
	}
	if err := stream.Err(); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
		return ErrorFromRPC(err, scopeRef)
	}
	return nil
}

// runRoom 派发 `nervctl room start`。
func (a *App) runRoom(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "room 缺少子命令", "支持: nervctl room start", "")
	}
	switch args[0] {
	case "start":
		return a.runRoomStart(ctx, g, args[1:])
	case "list":
		return a.runRoomList(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 room 子命令: %s", args[0]), "支持: nervctl room start | list", "")
	}
}

func (a *App) runRoomStart(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("room start")
	bindGlobalFlags(fs, g, true)
	var rhythmStr, inviteRaw, topic, topicFile, project, roomID string
	var rounds, minQuorum uint
	var deadlineSec uint64
	fs.StringVar(&rhythmStr, "rhythm", "free_floor", "节奏模式: free_floor|blind_round")
	fs.UintVar(&rounds, "rounds", 1, "盲评轮数")
	fs.StringVar(&inviteRaw, "invite", "", "逗号分隔参会成员列表")
	fs.StringVar(&topic, "topic", "", "会议室议题文本")
	fs.StringVar(&topicFile, "topic-file", "", "会议室议题文件路径")
	fs.StringVar(&project, "project", "default", "所属 Project ID")
	fs.StringVar(&roomID, "room-id", "", "自定义 Room ID（默认自动生成）")
	fs.UintVar(&minQuorum, "min-quorum", 0, "盲评最低法定人数（默认等于参会投票人数）")
	fs.Uint64Var(&deadlineSec, "deadline-sec", 300, "盲评单轮截止秒数")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	if topicFile != "" {
		b, err := os.ReadFile(topicFile)
		if err != nil {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("读取议题文件失败: %v", err), "请检查 --topic-file 路径", "")
		}
		topic = strings.TrimSpace(string(b))
	}

	var rhythm nervv1.RoomRhythm
	var preset string
	var wakePolicy nervv1.WakePolicy
	var escrow bool
	switch rhythmStr {
	case "free_floor":
		rhythm = nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR
		preset = "room_free_floor"
		wakePolicy = nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY
	case "blind_round":
		rhythm = nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND
		preset = "room_blind_round"
		wakePolicy = nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS
		escrow = true
	case "moderated":
		return NewCLIError(ExitInvalidArgument, "unsupported_feature", "Wave 1 暂不支持 moderated 持麦节奏模式", "请使用 --rhythm free_floor 或 --rhythm blind_round", "")
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("不支持的 rhythm: %q", rhythmStr), "仅支持 free_floor 或 blind_round", "")
	}

	if roomID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		roomID = "room-" + id.String()[24:]
	}

	invitees := splitCSV(inviteRaw)
	participants := make([]*nervv1.RoomParticipant, 0, len(invitees))
	for _, member := range invitees {
		participants = append(participants, &nervv1.RoomParticipant{
			ParticipantId: member,
			Principal: &nervv1.Principal{
				Issuer:    g.Issuer,
				SubjectId: member,
				Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				OwnerId:   g.Owner,
			},
			Role: nervv1.RoomRole_ROOM_ROLE_VOTER,
		})
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	createOp, err := g.NewOpKey("room:" + roomID)
	if err != nil {
		return err
	}

	createResp, err := c.Collab.CreateRoom(ctx, connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey:     createOp,
		ProjectId: project,
		Config: &nervv1.ScopeConfig{
			Preset:         preset,
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          topic,
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     wakePolicy,
			Rhythm:         rhythm,
			Participants:   participants,
			EscrowEnabled:  escrow,
		},
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(createOp))
	}
	if createResp.Msg.GetPendingCardId() != "" {
		return NewCLIError(
			ExitSovereignSignoffRequired,
			"sovereign_signoff_required",
			"跨 Owner 建房需要主权双签确认",
			"请在已绑定的独立可信端确认卡片后再继续",
			createResp.Msg.GetPendingCardId(),
		)
	}
	if cliErr := CheckOpResult(createResp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	roomScopeRef := createResp.Msg.GetRoomScopeRef()
	var roundState *nervv1.RoomStateHeader

	// 盲评室建房成功后自动调用 ControlRoom 开启第 1 轮
	if rhythm == nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND {
		quorum := uint32(minQuorum)
		if quorum == 0 {
			quorum = uint32(len(invitees))
			if quorum == 0 {
				quorum = 1
			}
		}
		openOp, err := g.NewOpKey(roomScopeRef)
		if err != nil {
			return err
		}
		ctrlResp, err := c.Collab.ControlRoom(ctx, connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey:        openOp,
			RoomScopeRef: roomScopeRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
			Round:        1,
			RoundSpec: &nervv1.BlindRoundOpenSpec{
				Round:       1,
				PhaseRev:    1,
				PromptRef:   topic,
				Voters:      invitees,
				MinQuorum:   quorum,
				Deadline:    timestamppb.New(time.Now().Add(time.Duration(deadlineSec) * time.Second)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
			},
		}))
		if err != nil {
			return ErrorFromRPC(err, FormatOpKey(openOp))
		}
		if cliErr := CheckOpResult(ctrlResp.Msg.GetResult()); cliErr != nil {
			return cliErr
		}
		roundState = ctrlResp.Msg.GetRoomState()
	}

	type roomStartOutput struct {
		RoomScopeRef string   `json:"room_scope_ref"`
		ProjectID    string   `json:"project_id"`
		Rhythm       string   `json:"rhythm"`
		Rounds       uint     `json:"rounds"`
		Participants []string `json:"participants,omitempty"`
		RoundOpened  uint32   `json:"round_opened,omitempty"`
		Phase        string   `json:"phase,omitempty"`
	}
	out := roomStartOutput{
		RoomScopeRef: roomScopeRef,
		ProjectID:    project,
		Rhythm:       rhythmStr,
		Rounds:       rounds,
		Participants: invitees,
	}
	if roundState != nil {
		out.RoundOpened = roundState.GetRound()
		out.Phase = roundState.GetPhase().String()
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	pairs := [][2]string{
		{"Room Scope", out.RoomScopeRef},
		{"Project", out.ProjectID},
		{"节奏模式", out.Rhythm},
		{"计划轮数", strconv.FormatUint(uint64(out.Rounds), 10)},
		{"参会成员", strings.Join(out.Participants, ",")},
	}
	if roundState != nil {
		pairs = append(pairs,
			[2]string{"已开启轮次", strconv.FormatUint(uint64(out.RoundOpened), 10)},
			[2]string{"当前阶段", out.Phase},
		)
	}
	return WriteKV(a.IO.Out, pairs)
}

func parseIntentKind(s string) (nervv1.IntentKind, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "message":
		return nervv1.IntentKind_INTENT_KIND_MESSAGE, nil
	case "done":
		return nervv1.IntentKind_INTENT_KIND_DONE, nil
	case "round_entry":
		return nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, nil
	default:
		return nervv1.IntentKind_INTENT_KIND_UNSPECIFIED, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 intent: %q", s), "支持: message | done | round_entry", "")
	}
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func parseUint64CSV(raw string) ([]uint64, error) {
	items := splitCSV(raw)
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]uint64, 0, len(items))
	for _, item := range items {
		v, err := strconv.ParseUint(item, 10, 64)
		if err != nil || v == 0 {
			return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("非法序号 %q", item), "序号必须为 >= 1 的正整数", "")
		}
		out = append(out, v)
	}
	return out, nil
}
