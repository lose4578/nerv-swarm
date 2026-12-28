package clitui

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// DaemonLauncher 用于 nervctl up 在本机 standalone 守护进程未运行时拉起 nervd。
type DaemonLauncher func(ctx context.Context, bin, endpoint string) error

// App 封装 nervctl 命令行执行器，支持单测注入 HTTP 客户端、IO 流、守护进程启动器、终端宿主执行器与 RLIMIT_AS 探测函数。
type App struct {
	IO                      IOStreams
	HTTPClient              *http.Client
	Launcher                DaemonLauncher
	NowUnix                 func() int64
	AddressSpaceLimitReader func() (AddressSpaceLimit, error)
	TermRunner              TermCommandRunner
	HerdrSocketCall         HerdrSocketCaller
	TermProbe               *TermHostProbe
}

// NewApp 创建默认配置的 App 实例。
func NewApp(ioStreams IOStreams) *App {
	return &App{
		IO:       ioStreams,
		Launcher: defaultLaunchStandaloneDaemon,
	}
}

// Run 使用默认 App 执行命令并返回 Doc 04 §1.5 确定性退出码。
func Run(ctx context.Context, args []string, ioStreams IOStreams) int {
	return NewApp(ioStreams).Run(ctx, args)
}

// Run 解析参数、派发子命令，并以确定性退出码返回。
func (a *App) Run(ctx context.Context, args []string) int {
	g := DefaultGlobalConfig()
	showSkill := false
	skillOpts := skillOptions{}
	showHelp := false

	// 解析前置全局参数（遇到首个非 flag 子命令即停止，子命令仍可再次接收共享 flag）
	var rest []string
	i := 0
	for i < len(args) {
		arg := args[i]
		if arg == "--" {
			rest = append(rest, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			rest = args[i:]
			break
		}
		name, val, hasVal := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		consumeNext := func() (string, *CLIError) {
			if hasVal {
				return val, nil
			}
			if i+1 >= len(args) {
				return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("参数 --%s 缺少取值", name), "请提供完整参数值", "")
			}
			i++
			return args[i], nil
		}
		switch name {
		case "endpoint":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Endpoint = v
			g.endpointExplicit = true
		case "socks5":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Socks5 = v
		case "issuer":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Issuer = v
			g.issuerExplicit = true
		case "subject":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Subject = v
			g.subjectExplicit = true
		case "owner":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Owner = v
			g.ownerExplicit = true
		case "token":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			g.Token = v
		case "json":
			g.JSON = true
			g.Table = false
		case "table":
			g.Table = true
			g.JSON = false
		case "skill":
			showSkill = true
		case "coordinator":
			skillOpts.Coordinator = true
		case "sub":
			v, err := consumeNext()
			if err != nil {
				WriteError(a.IO, ResolveFormat(g, a.IO), err)
				return err.Code
			}
			skillOpts.Sub = v
		case "h", "help":
			showHelp = true
		default:
			cliErr := NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知全局选项: %s", arg), "运行 nervctl --help 查看支持的命令与选项", "")
			WriteError(a.IO, ResolveFormat(g, a.IO), cliErr)
			return cliErr.Code
		}
		i++
	}

	g.applyCredentialDefaults()

	if !showSkill && (skillOpts.Coordinator || skillOpts.Sub != "") {
		cliErr := NewCLIError(ExitInvalidArgument, "invalid_argument", "--coordinator / --sub 仅能与 --skill 配合使用", "用法: nervctl --skill [--coordinator | --sub <name>]", "")
		WriteError(a.IO, ResolveFormat(g, a.IO), cliErr)
		return cliErr.Code
	}

	if showSkill {
		if len(rest) > 0 {
			cliErr := NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("--skill 不接受额外位置参数: %s", strings.Join(rest, " ")), "用法: nervctl --skill [--coordinator | --sub <name>]", "")
			WriteError(a.IO, ResolveFormat(g, a.IO), cliErr)
			return cliErr.Code
		}
		if err := a.runSkill(g, skillOpts); err != nil {
			cliErr := ErrorFromRPC(err, "")
			WriteError(a.IO, ResolveFormat(g, a.IO), cliErr)
			return cliErr.Code
		}
		return ExitOK
	}

	if showHelp || len(rest) == 0 {
		a.printHelp()
		if len(rest) == 0 && !showHelp {
			return ExitInvalidArgument
		}
		return ExitOK
	}

	cmd := rest[0]
	subArgs := rest[1:]

	var err error
	switch cmd {
	case "help":
		a.printHelp()
		return ExitOK
	case "up":
		err = a.runUp(ctx, &g, subArgs)
	case "down":
		err = a.runDown(ctx, &g, subArgs)
	case "status":
		err = a.runStatus(ctx, &g, subArgs)
	case "board":
		err = a.runBoard(ctx, &g, subArgs)
	case "logs":
		err = a.runLogs(ctx, &g, subArgs)
	case "doctor":
		err = a.runDoctor(ctx, &g, subArgs)
	case "init":
		err = a.runInit(ctx, &g, subArgs)
	case "resume":
		err = a.runResume(ctx, &g, subArgs)
	case "node":
		err = a.runNode(ctx, &g, subArgs)
	case "project":
		err = a.runProject(ctx, &g, subArgs)
	case "swarm":
		err = a.runSwarm(ctx, &g, subArgs)
	case "chat":
		err = a.runChat(ctx, &g, subArgs)
	case "room":
		err = a.runRoom(ctx, &g, subArgs)
	case "forum":
		err = a.runForum(ctx, &g, subArgs)
	case "agent":
		err = a.runAgent(ctx, &g, subArgs)
	case "promote":
		err = a.runPromote(ctx, &g, subArgs)
	case "api":
		err = a.runAPI(ctx, &g, subArgs)
	case "inbox":
		err = a.runInbox(ctx, &g, subArgs)
	case "auth":
		err = a.runAuth(ctx, &g, subArgs)
	case "device":
		err = a.runDevice(ctx, &g, subArgs)
	case "prepare", "sign-request":
		err = a.runSignRequest(ctx, &g, subArgs)
	case "hooks":
		err = a.runHooks(ctx, &g, subArgs)
	case "install":
		err = a.runInstall(ctx, &g, subArgs)
	case "federation":
		err = a.runFederation(ctx, &g, subArgs)
	case "proposal":
		err = a.runProposal(ctx, &g, subArgs)
	case "peer":
		err = a.runPeer(ctx, &g, subArgs)
	case "operation", "op":
		err = a.runOperation(ctx, &g, subArgs)
	case "stop":
		err = a.runStop(ctx, &g, subArgs)
	case "notify":
		err = a.runNotify(ctx, &g, subArgs)
	default:
		err = NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知子命令: %s", cmd), "运行 nervctl --help 查看可用子命令", "")
	}

	if err != nil {
		var helpErr *helpRequestedError
		if errors.As(err, &helpErr) {
			a.printSubcommandHelp(helpErr.fs)
			return ExitOK
		}
		if errors.Is(err, flag.ErrHelp) {
			a.printHelp()
			return ExitOK
		}
		cliErr := ErrorFromRPC(err, "")
		WriteError(a.IO, ResolveFormat(g, a.IO), cliErr)
		return cliErr.Code
	}
	return ExitOK
}

func (a *App) clients(g GlobalConfig) (*Clients, error) {
	return NewClients(g, a.HTTPClient)
}

func (a *App) printHelp() {
	fmt.Fprintln(a.IO.Out, `nervctl — nerv 平台统一命令行控制面（Headless ConnectRPC）

全局选项:
  --endpoint <url>   服务地址（http://、https:// 或 unix:///path.sock，默认 NERV_ENDPOINT、已登录凭据或本机 UDS）
  --socks5 <addr>    显式 SOCKS5 代理地址（覆盖 ALL_PROXY/HTTP_PROXY，默认读 NERV_SOCKS5_PROXY）
  --json / --table   强制输出格式（默认终端表格、管道自动 JSON）
  --issuer <id>      调用方签发域（默认 NERV_ISSUER、已登录凭据或 local）
  --subject <id>     调用方主体标识（默认 NERV_SUBJECT）
  --owner <id>       调用方主权者 ID（默认 NERV_OWNER）
  --token <tok>      Bearer 认证令牌（默认读 NERV_TOKEN 或 ~/.nerv/credentials.json）
  --skill            输出单一真源 Skill 基线（支持 --coordinator 打印 L2 主 Skill、--sub <name> 打印 L4 子 Skill）

常用子命令:
  up                                幂等探测或拉起本机 standalone nervd（LOCAL_TRUST_ONLY）
  down                              停止本机 nervd 守护进程（读 ~/.nerv/nervd.pid）
  status [--oneline]                查看本机守护进程、端点、TCB 与 Swarm 概览状态（--oneline 供状态栏极速轮询）
  board [--popup|--split|--tab|--bg] 交互式单二进制看板 TUI（herdr 一等优先 / tmux 次优先，支持 --json / --watch）
  logs [-n N] [-f]                  查看或实时追踪守护进程日志（~/.nerv/logs/nervd.log）
  doctor                            自检二进制、配置、UDS、网关、TCB 隔离与本机 Harness
  init                              交互或参数化生成 nervd.toml 声明式配置
  install <target>                  一键安装或卸载 MCP/Skill（claude/codex/antigravity/opencode/pi/all）或终端宿主集成（herdr/tmux/terminal）
  resume                            急停后显式授权解除停止锁（SwarmService.ResumeAfterStop）
  node list                         列出集群节点与在线/Harness 状态
  project list|create               列出或创建 Project（支持 --name 与 --path）
  swarm start|list                  一键启动或列出 Swarm
  chat <swarm> post|read|tail       群体直聊、读取、尾随与 draft_wait 状态上报
  room start|list                   创建或列出自由讨论室/盲评室（blind_round 自动开轮）
  forum browse|search|post|promote  公共广场论坛浏览、CJK 检索、发帖与盲评室毕业沉淀
  agent list|spawn|explain|cancel|steer|kill|respawn  Agent 列表、拉起、卡住处置与白盒归因
  promote                           就地升格（默认 ForkFromHandoff + Link）
  api schema                        查询网关能力与支持服务清单
  inbox list|show|answer            无头 Attention Inbox 查看与答复
  auth login|logout|whoami|token    登录/登出、查当前主体与个人 API 令牌管理
  device init|enroll|list|revoke|sign  Ed25519 独立设备初始化、在线热登记、吊销与签字
  prepare / sign-request            无头端发起 SSH Device-Code 签字请求（仅输出短码与权威名）
  hooks install|uninstall <harness> 显式可逆托管 Hook 安装与卸载（T15 零残留）
  federation propose|sign|delegate|revoke|status  多签治理、委托与可证伪撤权
  proposal list                     列出多签治理提案
  peer list                         列出跨 Operator mTLS 对端与撤权状态
  operation get|list                查询操作最终回执与回执列表（同范围鉴权）
  stop                              紧急刹车（EmergencyStop）
  notify self                       本地会话自报通知（NotifySelf）`)
}

// newFlagSet 创建静默的 FlagSet，避免默认向 stderr 打印混乱英文用法。
func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

type trackedStringFlag struct {
	get func() string
	set func(string)
}

func (f trackedStringFlag) String() string { return f.get() }

func (f trackedStringFlag) Set(v string) error {
	f.set(v)
	return nil
}

// bindGlobalFlags 允许全局选项出现在子命令之后（如 nervctl agent explain ag-1 --json）。
func bindGlobalFlags(fs *flag.FlagSet, g *GlobalConfig, includeEndpoint bool) {
	if includeEndpoint {
		fs.Var(trackedStringFlag{
			get: func() string { return g.Endpoint },
			set: func(v string) {
				g.Endpoint = v
				g.endpointExplicit = true
				g.applyCredentialDefaults()
			},
		}, "endpoint", "服务端点")
	}
	fs.StringVar(&g.Socks5, "socks5", g.Socks5, "显式 SOCKS5 代理地址")
	fs.BoolVar(&g.JSON, "json", g.JSON, "JSON 输出")
	fs.BoolVar(&g.Table, "table", g.Table, "表格输出")
	fs.Var(trackedStringFlag{
		get: func() string { return g.Issuer },
		set: func(v string) {
			g.Issuer = v
			g.issuerExplicit = true
		},
	}, "issuer", "签发域")
	fs.Var(trackedStringFlag{
		get: func() string { return g.Subject },
		set: func(v string) {
			g.Subject = v
			g.subjectExplicit = true
			g.applyCredentialDefaults()
		},
	}, "subject", "主体标识")
	fs.Var(trackedStringFlag{
		get: func() string { return g.Owner },
		set: func(v string) {
			g.Owner = v
			g.ownerExplicit = true
		},
	}, "owner", "主权者标识")
}

// helpRequestedError 携带触发 --help/-h 的子命令 FlagSet，供 App.Run 输出对应选项说明并以 0 退出。
type helpRequestedError struct {
	fs *flag.FlagSet
}

func (e *helpRequestedError) Error() string { return flag.ErrHelp.Error() }
func (e *helpRequestedError) Unwrap() error { return flag.ErrHelp }

func (a *App) printSubcommandHelp(fs *flag.FlagSet) {
	if fs == nil {
		a.printHelp()
		return
	}
	fmt.Fprintf(a.IO.Out, "用法: nervctl %s [选项]\n\n选项:\n", fs.Name())
	fs.VisitAll(func(f *flag.Flag) {
		type boolFlagger interface{ IsBoolFlag() bool }
		isBool := false
		if bf, ok := f.Value.(boolFlagger); ok && bf.IsBoolFlag() {
			isBool = true
		}
		prefix := "--"
		if len(f.Name) == 1 {
			prefix = "-"
		}
		flagSpec := prefix + f.Name
		if !isBool {
			flagSpec += " <value>"
		}
		if f.DefValue != "" && (!isBool || f.DefValue != "false") {
			fmt.Fprintf(a.IO.Out, "  %-28s %s（默认: %s）\n", flagSpec, f.Usage, f.DefValue)
		} else {
			fmt.Fprintf(a.IO.Out, "  %-28s %s\n", flagSpec, f.Usage)
		}
	})
}

// parseFlagsInterleaved 支持位置参数与 flag 任意交错（解决标准库 flag 遇位置参数即停止的问题）。
func parseFlagsInterleaved(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	var flagArgs []string

	isBoolFlag := func(name string) bool {
		if name == "h" || name == "help" {
			return true
		}
		f := fs.Lookup(name)
		if f == nil {
			return false
		}
		type boolFlagger interface{ IsBoolFlag() bool }
		bf, ok := f.Value.(boolFlagger)
		return ok && bf.IsBoolFlag()
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			pos = append(pos, arg)
			continue
		}
		trimmed := strings.TrimLeft(arg, "-")
		name, _, hasEq := strings.Cut(trimmed, "=")
		flagArgs = append(flagArgs, arg)
		if !hasEq && !isBoolFlag(name) {
			if i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
		}
	}

	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, &helpRequestedError{fs: fs}
		}
		return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("参数解析失败: %v", err), "请检查命令行选项拼写与取值", "")
	}
	return pos, nil
}
