package clitui

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// TermHostKind 标识当前运行终端宿主类型（严格按 herdr -> tmux -> hc -> plain 优先级探测）。
type TermHostKind string

const (
	TermHostAuto  TermHostKind = "auto"
	TermHostHerdr TermHostKind = "herdr"
	TermHostHC    TermHostKind = "hc"
	TermHostTmux  TermHostKind = "tmux"
	TermHostPlain TermHostKind = "plain"
)

// TermHostProbe 封装环境变量与可执行文件探测钩子，支持单测完全隔离宿主机真实环境。
type TermHostProbe struct {
	Getenv   func(string) string
	LookPath func(string) (string, error)
	Stat     func(string) (os.FileInfo, error)
	HomeDir  func() (string, error)
}

func (p TermHostProbe) getenv(key string) string {
	if p.Getenv != nil {
		return p.Getenv(key)
	}
	return os.Getenv(key)
}

func (p TermHostProbe) lookPath(file string) (string, error) {
	if p.LookPath != nil {
		return p.LookPath(file)
	}
	return exec.LookPath(file)
}

func (p TermHostProbe) stat(path string) (os.FileInfo, error) {
	if p.Stat != nil {
		return p.Stat(path)
	}
	return os.Stat(path)
}

func (p TermHostProbe) homeDir() (string, error) {
	if p.HomeDir != nil {
		return p.HomeDir()
	}
	return os.UserHomeDir()
}

// TermHostInfo 描述已探测出的终端宿主上下文与可用可执行文件路径。
type TermHostInfo struct {
	Kind             TermHostKind `json:"kind"`
	HerdrBin         string       `json:"herdr_bin,omitempty"`
	HerdrSocketPath  string       `json:"herdr_socket_path,omitempty"`
	HerdrWorkspaceID string       `json:"herdr_workspace_id,omitempty"`
	HerdrTabID       string       `json:"herdr_tab_id,omitempty"`
	HerdrPaneID      string       `json:"herdr_pane_id,omitempty"`
	HCBin            string       `json:"hc_bin,omitempty"`
	HCTerminalID     string       `json:"hc_terminal_id,omitempty"`
	HCTerminalSocket string       `json:"hc_terminal_socket,omitempty"`
	TmuxBin          string       `json:"tmux_bin,omitempty"`
	TmuxEnv          string       `json:"tmux_env,omitempty"`
}

// TermCommandRunner 封装外部终端宿主命令执行器，便于单测注入 mock 校验完整参数。
type TermCommandRunner interface {
	Run(ctx context.Context, name string, args ...string) ([]byte, error)
}

// TermCommandRunnerFunc 允许将函数适配为 TermCommandRunner。
type TermCommandRunnerFunc func(ctx context.Context, name string, args ...string) ([]byte, error)

func (f TermCommandRunnerFunc) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return f(ctx, name, args...)
}

// defaultTermCommandRunner 使用标准 os/exec 执行外部命令，不吞错直接返回标准错误详情。
type defaultTermCommandRunner struct{}

func (defaultTermCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		detail := strings.TrimSpace(string(out))
		if detail != "" {
			return out, fmt.Errorf("执行 %s %s 失败: %w（输出: %s）", name, strings.Join(args, " "), err, detail)
		}
		return out, fmt.Errorf("执行 %s %s 失败: %w", name, strings.Join(args, " "), err)
	}
	return out, nil
}

// HerdrSocketCaller 封装对 Herdr Gen 1 UDS NDJSON 协议的单次请求调用。
type HerdrSocketCaller func(ctx context.Context, socketPath string, req map[string]any) ([]byte, error)

// defaultHerdrSocketCall 经 Unix Domain Socket 向 herdr server 发送单行 NDJSON RPC 请求并读取响应。
func defaultHerdrSocketCall(ctx context.Context, socketPath string, req map[string]any) ([]byte, error) {
	if strings.TrimSpace(socketPath) == "" {
		return nil, errors.New("herdr socket 路径为空")
	}
	dialCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(dialCtx, "unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("连接 herdr socket %s 失败: %w", socketPath, err)
	}
	defer conn.Close()

	if dl, ok := dialCtx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	payload = append(payload, '\n')
	if _, err := conn.Write(payload); err != nil {
		return nil, fmt.Errorf("写入 herdr socket 请求失败: %w", err)
	}
	reader := bufio.NewReader(conn)
	line, err := reader.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("读取 herdr socket 响应失败: %w", err)
	}
	if len(strings.TrimSpace(string(line))) == 0 {
		return nil, errors.New("herdr socket 返回空响应")
	}
	return line, nil
}

// ParseTermHostKind 校验并归一化 --host 参数值。
func ParseTermHostKind(raw string) (TermHostKind, error) {
	switch TermHostKind(strings.ToLower(strings.TrimSpace(raw))) {
	case "", TermHostAuto:
		return TermHostAuto, nil
	case TermHostHerdr:
		return TermHostHerdr, nil
	case TermHostHC:
		return TermHostHC, nil
	case TermHostTmux:
		return TermHostTmux, nil
	case TermHostPlain:
		return TermHostPlain, nil
	default:
		return "", NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的 --host 取值: %q", raw),
			"支持: auto | herdr | hc | tmux | plain",
			"",
		)
	}
}

// DetectTermHost 按严格优先级探测当前运行终端宿主：
// 1. herdr (Gen 1): HERDR_ENV == "1" 且 herdr 可执行；
// 2. tmux: TMUX != "" 且 tmux 可执行（优先于外层无布局 API 的 hc，避免 herdr-app/hc 内嵌套 tmux 时误判）；
// 3. hc (Gen 2, herdr-core): HC_TERMINAL_ID != "" 且 (HC_TERMINAL_SOCKET != "" 或 hc 可执行)；
// 4. plain: 普通 TTY 前景兜底。
func DetectTermHost(override TermHostKind, probe TermHostProbe) (TermHostInfo, error) {
	norm, err := ParseTermHostKind(string(override))
	if err != nil {
		return TermHostInfo{}, err
	}

	buildHerdrInfo := func(bin string) TermHostInfo {
		sock := strings.TrimSpace(probe.getenv("HERDR_SOCKET_PATH"))
		if sock == "" {
			if home, hErr := probe.homeDir(); hErr == nil && home != "" {
				sock = filepath.Join(home, ".config", "herdr", "herdr.sock")
			}
		}
		ws := firstNonEmpty(probe.getenv("HERDR_WORKSPACE_ID"), probe.getenv("HERDR_ACTIVE_WORKSPACE_ID"))
		tab := firstNonEmpty(probe.getenv("HERDR_TAB_ID"), probe.getenv("HERDR_ACTIVE_TAB_ID"))
		pane := firstNonEmpty(probe.getenv("HERDR_PANE_ID"), probe.getenv("HERDR_ACTIVE_PANE_ID"))
		return TermHostInfo{
			Kind:             TermHostHerdr,
			HerdrBin:         bin,
			HerdrSocketPath:  sock,
			HerdrWorkspaceID: ws,
			HerdrTabID:       tab,
			HerdrPaneID:      pane,
		}
	}

	buildHCInfo := func(bin string) TermHostInfo {
		return TermHostInfo{
			Kind:             TermHostHC,
			HCBin:            bin,
			HCTerminalID:     strings.TrimSpace(probe.getenv("HC_TERMINAL_ID")),
			HCTerminalSocket: strings.TrimSpace(probe.getenv("HC_TERMINAL_SOCKET")),
		}
	}

	buildTmuxInfo := func(bin string) TermHostInfo {
		return TermHostInfo{
			Kind:    TermHostTmux,
			TmuxBin: bin,
			TmuxEnv: strings.TrimSpace(probe.getenv("TMUX")),
		}
	}

	if norm != TermHostAuto {
		switch norm {
		case TermHostHerdr:
			bin, _ := probe.lookPath("herdr")
			return buildHerdrInfo(bin), nil
		case TermHostHC:
			bin, _ := probe.lookPath("hc")
			return buildHCInfo(bin), nil
		case TermHostTmux:
			bin, _ := probe.lookPath("tmux")
			return buildTmuxInfo(bin), nil
		default:
			return TermHostInfo{Kind: TermHostPlain}, nil
		}
	}

	// 1. herdr Gen 1 最高优先
	if strings.TrimSpace(probe.getenv("HERDR_ENV")) == "1" {
		if bin, err := probe.lookPath("herdr"); err == nil && bin != "" {
			return buildHerdrInfo(bin), nil
		}
	}

	// 2. tmux 次优先（外层若为无布局 API 的 herdr-core/hc，嵌套 tmux 仍可提供原生 popup/split/tab）
	if strings.TrimSpace(probe.getenv("TMUX")) != "" {
		if bin, err := probe.lookPath("tmux"); err == nil && bin != "" {
			return buildTmuxInfo(bin), nil
		}
	}

	// 3. hc Gen 2（herdr-core 宿主）
	hcID := strings.TrimSpace(probe.getenv("HC_TERMINAL_ID"))
	hcSock := strings.TrimSpace(probe.getenv("HC_TERMINAL_SOCKET"))
	if hcID != "" {
		hcBin, hcErr := probe.lookPath("hc")
		if hcSock != "" || (hcErr == nil && hcBin != "") {
			return buildHCInfo(hcBin), nil
		}
	}

	// 4. plain 兜底
	return TermHostInfo{Kind: TermHostPlain}, nil
}

// BoardLaunchMode 标识 nervctl board 的面板拉起模式。
type BoardLaunchMode string

const (
	BoardLaunchForeground BoardLaunchMode = ""
	BoardLaunchSplit      BoardLaunchMode = "split"
	BoardLaunchPopup      BoardLaunchMode = "popup"
	BoardLaunchTab        BoardLaunchMode = "tab"
	BoardLaunchBg         BoardLaunchMode = "bg"
)

// BoardLaunchOptions 聚合面板拉起所需的全部上下文与注入依赖。
type BoardLaunchOptions struct {
	Host            TermHostInfo
	Mode            BoardLaunchMode
	SplitDir        string // 分屏方向：auto | right | down
	Cwd             string
	CwdExplicit     bool
	NervctlBin      string
	ForwardArgs     []string
	ForwardEnv      map[string]string
	HomeDir         string
	Runner          TermCommandRunner
	HerdrSocketCall HerdrSocketCaller
	Probe           TermHostProbe
}

// LaunchResult 描述一次面板拉起的最终结果，供 CLI 回显与单测断言。
type LaunchResult struct {
	Host         TermHostKind `json:"host"`
	Mode         string       `json:"mode"`
	ActualAction string       `json:"actual_action"`
	Direction    string       `json:"direction,omitempty"`
	PaneID       string       `json:"pane_id,omitempty"`
	Notice       string       `json:"notice,omitempty"`
}

const herdrPluginRelativeManifest = ".config/nerv/herdr-plugin/herdr-plugin.toml"

// LaunchBoardInHost 在指定终端宿主内以分屏、弹窗、标签页或后台方式拉起 nervctl board。
func LaunchBoardInHost(ctx context.Context, opts BoardLaunchOptions) (LaunchResult, error) {
	runner := opts.Runner
	if runner == nil {
		runner = defaultTermCommandRunner{}
	}
	sockCall := opts.HerdrSocketCall
	if sockCall == nil {
		sockCall = defaultHerdrSocketCall
	}
	cwd := strings.TrimSpace(opts.Cwd)
	if cwd == "" {
		if wd, err := os.Getwd(); err == nil {
			cwd = wd
		}
	}
	bin := strings.TrimSpace(opts.NervctlBin)
	if bin == "" {
		bin = resolveSelfNervctlPath()
	}

	childArgs := append([]string{"board"}, opts.ForwardArgs...)
	childCmdLine := shellJoinArgs(bin, childArgs)

	switch opts.Host.Kind {
	case TermHostHerdr:
		return launchBoardInHerdr(ctx, opts, runner, sockCall, cwd, childCmdLine)
	case TermHostHC:
		return launchBoardInHC(ctx, opts, runner, cwd, bin, childArgs)
	case TermHostTmux:
		return launchBoardInTmux(ctx, opts, runner, cwd, childCmdLine)
	default:
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			fmt.Sprintf("当前终端宿主 %q 不支持 --%s 面板拉起", opts.Host.Kind, opts.Mode),
			"请直接运行 nervctl board 在当前终端前景打开交互看板，或在 herdr / tmux 会话内使用布局选项",
			"",
		)
	}
}

func launchBoardInHerdr(
	ctx context.Context,
	opts BoardLaunchOptions,
	runner TermCommandRunner,
	sockCall HerdrSocketCaller,
	cwd string,
	childCmdLine string,
) (LaunchResult, error) {
	herdrBin := opts.Host.HerdrBin
	if herdrBin == "" {
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			"未在 PATH 中找到 herdr 可执行文件",
			"请确认 herdr 已安装并在 PATH 中，或使用 --host plain 前景运行",
			"",
		)
	}

	switch opts.Mode {
	case BoardLaunchSplit:
		return launchHerdrSplit(ctx, runner, herdrBin, opts.Host.HerdrPaneID, opts.SplitDir, cwd, childCmdLine)

	case BoardLaunchTab:
		args := []string{"tab", "create"}
		if opts.Host.HerdrWorkspaceID != "" {
			args = append(args, "--workspace", opts.Host.HerdrWorkspaceID)
		}
		args = append(args, "--label", "nerv", "--cwd", cwd, "--focus")
		out, err := runner.Run(ctx, herdrBin, args...)
		if err != nil {
			return LaunchResult{}, err
		}
		paneID, err := parseHerdrCreatedPaneID(out, "root_pane")
		if err != nil {
			return LaunchResult{}, fmt.Errorf("解析 herdr tab create 响应失败: %w", err)
		}
		if _, err := runner.Run(ctx, herdrBin, "pane", "run", paneID, "exec "+childCmdLine); err != nil {
			return LaunchResult{}, err
		}
		return LaunchResult{
			Host:         TermHostHerdr,
			Mode:         string(BoardLaunchTab),
			ActualAction: "herdr_tab",
			PaneID:       paneID,
		}, nil

	case BoardLaunchPopup:
		home := opts.HomeDir
		if home == "" {
			home, _ = opts.Probe.homeDir()
		}
		manifestPath := ""
		if home != "" {
			manifestPath = filepath.Join(home, filepath.FromSlash(herdrPluginRelativeManifest))
		}
		hasManifest := false
		if manifestPath != "" {
			if info, err := opts.Probe.stat(manifestPath); err == nil && !info.IsDir() {
				hasManifest = true
			}
		}

		var popupErr error
		if hasManifest && strings.TrimSpace(opts.Host.HerdrSocketPath) != "" {
			// herdr 0.9.1 明确要求 overlay/popup 插件面板固定锚定当前活动 pane，严禁传 workspace_id 与 target_pane_id。
			params := map[string]any{
				"plugin_id":  "nerv",
				"entrypoint": "board",
				"placement":  "popup",
				"width":      "85%",
				"height":     "85%",
				"focus":      true,
				"cwd":        cwd,
			}
			if len(opts.ForwardEnv) > 0 {
				params["env"] = opts.ForwardEnv
			}
			req := map[string]any{
				"id":     "nerv-board-popup",
				"method": "plugin.pane.open",
				"params": params,
			}
			rawResp, err := sockCall(ctx, opts.Host.HerdrSocketPath, req)
			if err != nil {
				popupErr = err
			} else {
				paneID, ok, rpcErr := parseHerdrPluginPopupResponse(rawResp)
				if ok && rpcErr == nil {
					return LaunchResult{
						Host:         TermHostHerdr,
						Mode:         string(BoardLaunchPopup),
						ActualAction: "herdr_plugin_popup",
						PaneID:       paneID,
					}, nil
				}
				popupErr = rpcErr
			}
		}

		// 未安装插件、UDS 不可用或 RPC 失败时透出真实错误，并经 LaunchResult.Notice 由调用方单次输出（避免 stderr/stdout 重复打印）。
		var notice string
		switch {
		case popupErr != nil:
			notice = fmt.Sprintf("herdr 弹窗打开失败（%v）；建议使用快捷键 prefix+alt+n（或先执行 nervctl install herdr），已自动回落为 herdr 分屏打开。", popupErr)
		case !hasManifest:
			notice = "未检测到已安装的 herdr nerv 弹窗插件；建议使用快捷键 prefix+alt+n（或先执行 nervctl install herdr），已自动回落为 herdr 分屏打开。"
		default:
			notice = "未检测到 herdr UDS 路径；建议使用快捷键 prefix+alt+n（或先执行 nervctl install herdr），已自动回落为 herdr 分屏打开。"
		}
		res, err := launchHerdrSplit(ctx, runner, herdrBin, opts.Host.HerdrPaneID, "auto", cwd, childCmdLine)
		if err != nil {
			return LaunchResult{}, err
		}
		res.Mode = string(BoardLaunchPopup)
		res.ActualAction = "herdr_split_fallback"
		res.Notice = notice
		return res, nil

	case BoardLaunchBg:
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			"herdr Gen 1 请使用 --split / --tab / --popup 打开看板（--bg 专用于 herdr-core / hc）",
			"示例: nervctl board --split 或 nervctl board --popup",
			"",
		)

	default:
		return LaunchResult{}, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知拉起模式: %q", opts.Mode), "", "")
	}
}

func launchHerdrSplit(
	ctx context.Context,
	runner TermCommandRunner,
	herdrBin, currentPaneID, splitDir, cwd, childCmdLine string,
) (LaunchResult, error) {
	dir := strings.ToLower(strings.TrimSpace(splitDir))
	if dir == "" || dir == "auto" {
		layoutOut, err := runner.Run(ctx, herdrBin, "pane", "layout", "--current")
		if err != nil {
			return LaunchResult{}, err
		}
		width := parseHerdrCurrentPaneWidth(layoutOut, currentPaneID)
		if width >= 140 {
			dir = "right"
		} else {
			dir = "down"
		}
	}
	if dir != "right" && dir != "down" {
		return LaunchResult{}, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("不支持的分屏方向: %q", dir), "支持: auto | right | down", "")
	}

	splitOut, err := runner.Run(
		ctx,
		herdrBin,
		"pane", "split",
		"--current",
		"--direction", dir,
		"--ratio", "0.35",
		"--cwd", cwd,
		"--focus",
	)
	if err != nil {
		return LaunchResult{}, err
	}
	paneID, err := parseHerdrCreatedPaneID(splitOut, "pane")
	if err != nil {
		return LaunchResult{}, fmt.Errorf("解析 herdr pane split 响应失败: %w", err)
	}
	if _, err := runner.Run(ctx, herdrBin, "pane", "rename", paneID, "nerv"); err != nil {
		return LaunchResult{}, err
	}
	if _, err := runner.Run(ctx, herdrBin, "pane", "run", paneID, "exec "+childCmdLine); err != nil {
		return LaunchResult{}, err
	}
	return LaunchResult{
		Host:         TermHostHerdr,
		Mode:         string(BoardLaunchSplit),
		ActualAction: "herdr_split",
		Direction:    dir,
		PaneID:       paneID,
	}, nil
}

func launchBoardInHC(
	ctx context.Context,
	opts BoardLaunchOptions,
	runner TermCommandRunner,
	cwd string,
	bin string,
	childArgs []string,
) (LaunchResult, error) {
	switch opts.Mode {
	case BoardLaunchBg:
		hcBin := opts.Host.HCBin
		if hcBin == "" {
			return LaunchResult{}, NewCLIError(
				ExitPreconditionFailed,
				"precondition_failed",
				"未在 PATH 中找到 hc 可执行文件",
				"请确认 herdr-core (hc) 已安装并在 PATH 中，或直接前台运行 nervctl board",
				"",
			)
		}
		args := []string{
			"run",
			"--bg",
			"--outlive-parent",
			"--rm",
			"--no-notify",
			"--name", "nerv-board",
			"--cwd", cwd,
			"--label", "where=nerv / board",
			"--",
			bin,
		}
		args = append(args, childArgs...)
		if _, err := runner.Run(ctx, hcBin, args...); err != nil {
			return LaunchResult{}, err
		}
		return LaunchResult{
			Host:         TermHostHC,
			Mode:         string(BoardLaunchBg),
			ActualAction: "hc_bg",
		}, nil

	case BoardLaunchSplit, BoardLaunchPopup, BoardLaunchTab:
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			fmt.Sprintf("herdr-core (hc) 无窗口/分屏布局 API，不支持 --%s", opts.Mode),
			"建议在 herdr-app 侧分屏中直接运行 nervctl board，或传入 nervctl board --bg 以持久化后台终端托管运行",
			"",
		)

	default:
		return LaunchResult{}, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知拉起模式: %q", opts.Mode), "", "")
	}
}

func launchBoardInTmux(
	ctx context.Context,
	opts BoardLaunchOptions,
	runner TermCommandRunner,
	cwd string,
	childCmdLine string,
) (LaunchResult, error) {
	tmuxBin := opts.Host.TmuxBin
	if tmuxBin == "" {
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			"未在 PATH 中找到 tmux 可执行文件",
			"请确认 tmux 已安装并在 PATH 中，或使用 --host plain 前景运行",
			"",
		)
	}
	dirArg := "#{pane_current_path}"
	if opts.CwdExplicit && cwd != "" {
		dirArg = cwd
	}

	switch opts.Mode {
	case BoardLaunchPopup:
		args := []string{
			"display-popup",
			"-E",
			"-w", "85%",
			"-h", "85%",
			"-d", dirArg,
			"-T", " NERV Board ",
			childCmdLine,
		}
		if _, err := runner.Run(ctx, tmuxBin, args...); err != nil {
			return LaunchResult{}, err
		}
		return LaunchResult{
			Host:         TermHostTmux,
			Mode:         string(BoardLaunchPopup),
			ActualAction: "tmux_popup",
		}, nil

	case BoardLaunchSplit:
		dir := strings.ToLower(strings.TrimSpace(opts.SplitDir))
		if dir == "" || dir == "auto" {
			widthOut, err := runner.Run(ctx, tmuxBin, "display-message", "-p", "#{pane_width}")
			if err == nil {
				if w, parseErr := strconv.Atoi(strings.TrimSpace(string(widthOut))); parseErr == nil && w > 0 {
					if w >= 140 {
						dir = "right"
					} else {
						dir = "down"
					}
				}
			}
			if dir == "" || dir == "auto" {
				dir = "right"
			}
		}
		splitFlag := "-h"
		if dir == "down" {
			splitFlag = "-v"
		} else if dir != "right" {
			return LaunchResult{}, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("不支持的分屏方向: %q", dir), "支持: auto | right | down", "")
		}
		args := []string{
			"split-window",
			splitFlag,
			"-l", "40%",
			"-c", dirArg,
			childCmdLine,
		}
		if _, err := runner.Run(ctx, tmuxBin, args...); err != nil {
			return LaunchResult{}, err
		}
		return LaunchResult{
			Host:         TermHostTmux,
			Mode:         string(BoardLaunchSplit),
			ActualAction: "tmux_split",
			Direction:    dir,
		}, nil

	case BoardLaunchTab:
		args := []string{
			"new-window",
			"-n", "nerv",
			"-c", dirArg,
			childCmdLine,
		}
		if _, err := runner.Run(ctx, tmuxBin, args...); err != nil {
			return LaunchResult{}, err
		}
		return LaunchResult{
			Host:         TermHostTmux,
			Mode:         string(BoardLaunchTab),
			ActualAction: "tmux_window",
		}, nil

	case BoardLaunchBg:
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			"tmux 宿主请使用 --popup / --split / --tab（--bg 专用于 herdr-core / hc）",
			"示例: nervctl board --popup 或 nervctl board --split",
			"",
		)

	default:
		return LaunchResult{}, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知拉起模式: %q", opts.Mode), "", "")
	}
}

// ReportHerdrWorkspaceToken 向 herdr Gen 1 侧边栏上报纯展示型 workspace token（单向展示，严禁反向驱动状态机）。
func ReportHerdrWorkspaceToken(ctx context.Context, runner TermCommandRunner, host TermHostInfo, summary string) error {
	if host.Kind != TermHostHerdr || host.HerdrBin == "" || host.HerdrWorkspaceID == "" {
		return nil
	}
	if runner == nil {
		runner = defaultTermCommandRunner{}
	}
	val := strings.TrimSpace(summary)
	if val == "" {
		return nil
	}
	// herdr 0.9.1 要求位置参数 <WORKSPACE_ID> 位于 --source 等选项之前。
	_, err := runner.Run(
		ctx,
		host.HerdrBin,
		"workspace", "report-metadata",
		host.HerdrWorkspaceID,
		"--source", "nerv",
		"--token", "nerv="+val,
		"--ttl-ms", "30000",
	)
	return err
}

// NotifyHerdrPendingCards 在待签审批卡数量新增时向 herdr Gen 1 发送原生 Toast 提醒（单向展示）。
func NotifyHerdrPendingCards(ctx context.Context, runner TermCommandRunner, host TermHostInfo, pendingCount uint32, detail string) error {
	if host.Kind != TermHostHerdr || host.HerdrBin == "" || pendingCount == 0 {
		return nil
	}
	if runner == nil {
		runner = defaultTermCommandRunner{}
	}
	body := fmt.Sprintf("%d 张待审批卡", pendingCount)
	if d := strings.TrimSpace(detail); d != "" {
		body = fmt.Sprintf("%s（%s）", body, d)
	}
	_, err := runner.Run(
		ctx,
		host.HerdrBin,
		"notification", "show",
		"NERV 待审批",
		"--body", body,
		"--sound", "request",
	)
	return err
}

// parseHerdrCurrentPaneWidth 解析 `herdr pane layout --current` 的 JSON 输出并提取当前 pane 宽度。
func parseHerdrCurrentPaneWidth(raw []byte, currentPaneID string) int {
	type rect struct {
		Width  int `json:"width"`
		Height int `json:"height"`
	}
	type paneEntry struct {
		PaneID  string `json:"pane_id"`
		Focused bool   `json:"focused"`
		Rect    rect   `json:"rect"`
	}
	type layoutObj struct {
		Area          rect        `json:"area"`
		FocusedPaneID string      `json:"focused_pane_id"`
		Panes         []paneEntry `json:"panes"`
	}
	var resp struct {
		Result struct {
			Layout *layoutObj  `json:"layout"`
			Area   rect        `json:"area"`
			Panes  []paneEntry `json:"panes"`
		} `json:"result"`
		Layout *layoutObj  `json:"layout"`
		Panes  []paneEntry `json:"panes"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return 0
	}

	var panes []paneEntry
	var areaWidth int
	var focusedID string
	switch {
	case resp.Result.Layout != nil:
		panes = resp.Result.Layout.Panes
		areaWidth = resp.Result.Layout.Area.Width
		focusedID = resp.Result.Layout.FocusedPaneID
	case len(resp.Result.Panes) > 0:
		panes = resp.Result.Panes
		areaWidth = resp.Result.Area.Width
	case resp.Layout != nil:
		panes = resp.Layout.Panes
		areaWidth = resp.Layout.Area.Width
		focusedID = resp.Layout.FocusedPaneID
	default:
		panes = resp.Panes
	}

	if currentPaneID != "" {
		for _, p := range panes {
			if p.PaneID == currentPaneID && p.Rect.Width > 0 {
				return p.Rect.Width
			}
		}
	}
	if focusedID != "" {
		for _, p := range panes {
			if p.PaneID == focusedID && p.Rect.Width > 0 {
				return p.Rect.Width
			}
		}
	}
	for _, p := range panes {
		if p.Focused && p.Rect.Width > 0 {
			return p.Rect.Width
		}
	}
	if len(panes) > 0 && panes[0].Rect.Width > 0 {
		return panes[0].Rect.Width
	}
	return areaWidth
}

// parseHerdrCreatedPaneID 从 herdr pane split / tab create JSON 响应中提取 `.result.<field>.pane_id`。
func parseHerdrCreatedPaneID(raw []byte, field string) (string, error) {
	var envelope struct {
		OK     *bool                      `json:"ok"`
		Result map[string]json.RawMessage `json:"result"`
		Error  *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", fmt.Errorf("非合法 JSON 响应: %w", err)
	}
	if envelope.Error != nil {
		return "", fmt.Errorf("herdr 返回错误 [%s]: %s", envelope.Error.Code, envelope.Error.Message)
	}
	if envelope.Result == nil {
		return "", errors.New("响应缺少 result 字段")
	}
	subRaw, ok := envelope.Result[field]
	if !ok {
		return "", fmt.Errorf("响应 result 缺少 %s 字段", field)
	}
	var pane struct {
		PaneID string `json:"pane_id"`
	}
	if err := json.Unmarshal(subRaw, &pane); err != nil {
		return "", fmt.Errorf("解析 result.%s 失败: %w", field, err)
	}
	if strings.TrimSpace(pane.PaneID) == "" {
		return "", fmt.Errorf("result.%s.pane_id 为空", field)
	}
	return pane.PaneID, nil
}

// parseHerdrPluginPopupResponse 解析 UDS NDJSON `plugin.pane.open` 响应。
func parseHerdrPluginPopupResponse(raw []byte) (string, bool, error) {
	var envelope struct {
		OK     *bool `json:"ok"`
		Result *struct {
			PaneID string `json:"pane_id"`
			Pane   *struct {
				PaneID string `json:"pane_id"`
			} `json:"pane"`
			PluginPane *struct {
				Pane *struct {
					PaneID string `json:"pane_id"`
				} `json:"pane"`
			} `json:"plugin_pane"`
		} `json:"result"`
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", false, err
	}
	if envelope.Error != nil {
		return "", false, fmt.Errorf("herdr plugin.pane.open 错误 [%s]: %s", envelope.Error.Code, envelope.Error.Message)
	}
	if envelope.OK != nil && !*envelope.OK {
		return "", false, errors.New("herdr plugin.pane.open 返回 ok=false")
	}
	var paneID string
	if envelope.Result != nil {
		if envelope.Result.PaneID != "" {
			paneID = envelope.Result.PaneID
		} else if envelope.Result.Pane != nil {
			paneID = envelope.Result.Pane.PaneID
		} else if envelope.Result.PluginPane != nil && envelope.Result.PluginPane.Pane != nil {
			paneID = envelope.Result.PluginPane.Pane.PaneID
		}
	}
	return paneID, true, nil
}

// shellJoinArgs 以 POSIX 安全单引号拼接命令行参数，防止路径含空格或特殊字符被 shell 拆分。
func shellJoinArgs(bin string, args []string) string {
	parts := make([]string, 0, 1+len(args))
	parts = append(parts, shellQuote(bin))
	for _, a := range args {
		parts = append(parts, shellQuote(a))
	}
	return strings.Join(parts, " ")
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '/' || c == '.' || c == '_' || c == '-' || c == ':' || c == '=' || c == '@' || c == '+') {
			safe = false
			break
		}
	}
	if safe {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func resolveSelfNervctlPath() string {
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		if abs, absErr := filepath.Abs(exe); absErr == nil {
			return abs
		}
		return exe
	}
	if found, err := exec.LookPath("nervctl"); err == nil && found != "" {
		if abs, absErr := filepath.Abs(found); absErr == nil {
			return abs
		}
		return found
	}
	return "nervctl"
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
