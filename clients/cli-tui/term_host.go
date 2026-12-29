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
	BoardLaunchOverlay    BoardLaunchMode = "overlay"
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

	case BoardLaunchOverlay:
		return launchHerdrOverlay(ctx, opts, sockCall, cwd)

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
			"herdr Gen 1 请使用 --overlay / --split / --tab / --popup 打开看板（--bg 专用于 herdr-core / hc）",
			"示例: nervctl board --overlay 或 nervctl board --split",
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

	case BoardLaunchSplit, BoardLaunchPopup, BoardLaunchOverlay, BoardLaunchTab:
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
	case BoardLaunchPopup, BoardLaunchOverlay:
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
			Mode:         string(opts.Mode),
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

// ReportHerdrWorkspaceStatus 向 herdr Gen 1 侧边栏上报双色纯展示型 workspace token（nerv 常规态 + nerv_alert 告警态）。
// 当 alertSummary 为空时显式传入 --clear-token nerv_alert 清除旧告警，避免陈旧告警残留。
func ReportHerdrWorkspaceStatus(ctx context.Context, runner TermCommandRunner, host TermHostInfo, normalSummary, alertSummary string) error {
	if host.Kind != TermHostHerdr || host.HerdrBin == "" || host.HerdrWorkspaceID == "" {
		return nil
	}
	if runner == nil {
		runner = defaultTermCommandRunner{}
	}
	normal := strings.TrimSpace(normalSummary)
	alert := strings.TrimSpace(alertSummary)

	// herdr 0.9.1 要求位置参数 <WORKSPACE_ID> 位于 --source 等选项之前。
	args := []string{
		"workspace", "report-metadata",
		host.HerdrWorkspaceID,
		"--source", "nerv",
	}
	if normal != "" {
		args = append(args, "--token", "nerv="+normal)
	} else {
		args = append(args, "--clear-token", "nerv")
	}
	if alert != "" {
		args = append(args, "--token", "nerv_alert="+alert)
	} else {
		args = append(args, "--clear-token", "nerv_alert")
	}
	args = append(args, "--ttl-ms", "30000")
	_, err := runner.Run(ctx, host.HerdrBin, args...)
	return err
}

// launchHerdrOverlay 通过 herdr UDS `plugin.pane.open` 以 overlay 放置模式打开看板（退出时自动恢复原焦点与缩放态）。
// 若 overlay 返回服务端 RPC 错误（如旧清单缺少 board_overlay 入口），降级尝试 popup 浮窗，均失败时透出原始 RPC 错误。
func launchHerdrOverlay(
	ctx context.Context,
	opts BoardLaunchOptions,
	sockCall HerdrSocketCaller,
	cwd string,
) (LaunchResult, error) {
	sockPath := strings.TrimSpace(opts.Host.HerdrSocketPath)
	if sockPath == "" {
		return LaunchResult{}, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			"未检测到 herdr UDS 路径，无法打开 overlay 面板",
			"请确认处于运行中的 herdr 会话，或先执行 nervctl install herdr",
			"",
		)
	}

	// herdr 0.9.1 协议要求 overlay/popup 固定锚定当前活动面板，严禁传 workspace_id 与 target_pane_id。
	overlayParams := map[string]any{
		"plugin_id":  "nerv",
		"entrypoint": "board_overlay",
		"placement":  "overlay",
		"focus":      true,
		"cwd":        cwd,
	}
	if len(opts.ForwardEnv) > 0 {
		overlayParams["env"] = opts.ForwardEnv
	}
	overlayReq := map[string]any{
		"id":     "nerv-board-overlay",
		"method": "plugin.pane.open",
		"params": overlayParams,
	}
	rawResp, err := sockCall(ctx, sockPath, overlayReq)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("herdr overlay 打开失败: %w", err)
	}
	paneID, ok, rpcErr := parseHerdrPluginPopupResponse(rawResp)
	if ok && rpcErr == nil {
		return LaunchResult{
			Host:         TermHostHerdr,
			Mode:         string(BoardLaunchOverlay),
			ActualAction: "herdr_plugin_overlay",
			PaneID:       paneID,
		}, nil
	}

	// 服务端返回 RPC 错误时尝试降级到 popup 插件入口（严禁传 workspace_id 与 target_pane_id）。
	popupParams := map[string]any{
		"plugin_id":  "nerv",
		"entrypoint": "board",
		"placement":  "popup",
		"width":      "85%",
		"height":     "85%",
		"focus":      true,
		"cwd":        cwd,
	}
	if len(opts.ForwardEnv) > 0 {
		popupParams["env"] = opts.ForwardEnv
	}
	popupReq := map[string]any{
		"id":     "nerv-board-overlay-popup-fallback",
		"method": "plugin.pane.open",
		"params": popupParams,
	}
	popupRaw, popupErr := sockCall(ctx, sockPath, popupReq)
	if popupErr == nil {
		popupPaneID, popupOK, popupRPCErr := parseHerdrPluginPopupResponse(popupRaw)
		if popupOK && popupRPCErr == nil {
			return LaunchResult{
				Host:         TermHostHerdr,
				Mode:         string(BoardLaunchOverlay),
				ActualAction: "herdr_plugin_popup_fallback",
				PaneID:       popupPaneID,
				Notice:       fmt.Sprintf("herdr overlay 打开失败（%v），已降级为 popup 浮窗打开；可执行 nervctl install herdr 更新插件清单。", rpcErr),
			}, nil
		}
		popupErr = popupRPCErr
	}

	return LaunchResult{}, fmt.Errorf("herdr overlay 打开失败: %w（降级 popup 亦失败: %v）", rpcErr, popupErr)
}

type herdrPaneInfo struct {
	PaneID        string `json:"pane_id"`
	WorkspaceID   string `json:"workspace_id"`
	TabID         string `json:"tab_id"`
	Focused       bool   `json:"focused"`
	Cwd           string `json:"cwd"`
	ForegroundCwd string `json:"foreground_cwd"`
}

// FocusHerdrPaneByWorkDir 通过 herdr UDS `pane.list` 匹配目标工作目录所在终端面板，并调用 `pane.focus` 切入焦点。
func FocusHerdrPaneByWorkDir(ctx context.Context, socketCall HerdrSocketCaller, host TermHostInfo, workDir string) (string, error) {
	if host.Kind != TermHostHerdr {
		return "", NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			fmt.Sprintf("当前终端宿主 %q 不支持 herdr 面板焦点跳转", host.Kind),
			"请在 herdr 会话内使用面板焦点跳转",
			"",
		)
	}
	sockPath := strings.TrimSpace(host.HerdrSocketPath)
	if sockPath == "" {
		return "", errors.New("herdr socket 路径为空")
	}
	targetRaw := strings.TrimSpace(workDir)
	if targetRaw == "" {
		return "", errors.New("目标工作目录不能为空")
	}
	if socketCall == nil {
		socketCall = defaultHerdrSocketCall
	}

	listRaw, err := socketCall(ctx, sockPath, map[string]any{
		"id":     "nerv-pane-list",
		"method": "pane.list",
		"params": map[string]any{},
	})
	if err != nil {
		return "", fmt.Errorf("查询 herdr 面板列表失败: %w", err)
	}
	panes, err := parseHerdrPaneListResponse(listRaw)
	if err != nil {
		return "", err
	}

	matchedPaneID := matchHerdrPaneByWorkDir(panes, targetRaw, host.HerdrPaneID, host.HerdrWorkspaceID)
	if matchedPaneID == "" {
		return "", fmt.Errorf("未在 herdr 中找到匹配工作目录 %s 的终端面板", targetRaw)
	}

	focusRaw, err := socketCall(ctx, sockPath, map[string]any{
		"id":     "nerv-pane-focus",
		"method": "pane.focus",
		"params": map[string]any{
			"pane_id": matchedPaneID,
		},
	})
	if err != nil {
		return "", fmt.Errorf("切换 herdr 面板焦点 (%s) 失败: %w", matchedPaneID, err)
	}
	if err := parseHerdrRPCError(focusRaw, "pane.focus"); err != nil {
		return "", err
	}
	return matchedPaneID, nil
}

// WatchHerdrFocusedWorkspaceCwd 通过 herdr UDS `events.subscribe` 订阅焦点变更事件（workspace_focused / pane_focused），
// 并将焦点终端对应的工作目录推送至返回通道。ctx 取消或服务端断开时自动关闭连接并回收 goroutine，零泄漏。
func WatchHerdrFocusedWorkspaceCwd(ctx context.Context, host TermHostInfo) (<-chan string, error) {
	if host.Kind != TermHostHerdr {
		return nil, NewCLIError(
			ExitPreconditionFailed,
			"unsupported_host_layout",
			fmt.Sprintf("当前终端宿主 %q 不支持 herdr 焦点事件订阅", host.Kind),
			"请在 herdr 会话内启用焦点联动监听",
			"",
		)
	}
	sockPath := strings.TrimSpace(host.HerdrSocketPath)
	if sockPath == "" {
		return nil, errors.New("herdr socket 路径为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	dialCtx, cancelDial := context.WithTimeout(ctx, 1500*time.Millisecond)
	var d net.Dialer
	conn, err := d.DialContext(dialCtx, "unix", sockPath)
	cancelDial()
	if err != nil {
		return nil, fmt.Errorf("连接 herdr socket %s 失败: %w", sockPath, err)
	}

	handshakeDeadline := time.Now().Add(1500 * time.Millisecond)
	if dl, ok := ctx.Deadline(); ok && dl.Before(handshakeDeadline) {
		handshakeDeadline = dl
	}
	_ = conn.SetDeadline(handshakeDeadline)

	// herdr 0.9.1 Subscription 使用点分事件名 workspace.focused / pane.focused。
	subReq := map[string]any{
		"id":     "nerv-watch-focus",
		"method": "events.subscribe",
		"params": map[string]any{
			"subscriptions": []map[string]any{
				{"type": "workspace.focused"},
				{"type": "pane.focused"},
			},
		},
	}
	payload, err := json.Marshal(subReq)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	payload = append(payload, '\n')
	if _, err := conn.Write(payload); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("写入 herdr events.subscribe 请求失败: %w", err)
	}

	reader := bufio.NewReader(conn)
	ackLine, err := reader.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		_ = conn.Close()
		return nil, fmt.Errorf("读取 herdr events.subscribe 确认失败: %w", err)
	}
	if len(strings.TrimSpace(string(ackLine))) == 0 {
		_ = conn.Close()
		return nil, errors.New("herdr events.subscribe 返回空响应")
	}
	if err := parseHerdrRPCError(ackLine, "events.subscribe"); err != nil {
		_ = conn.Close()
		return nil, err
	}

	// 握手成功后解除读写超时，挂接 ctx 取消回调立即关闭连接以唤醒阻塞读取并避免 goroutine 泄漏。
	_ = conn.SetDeadline(time.Time{})
	out := make(chan string, 8)
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})

	go func() {
		defer close(out)
		defer conn.Close()
		defer stopCancel()

		var lastCwd string
		for {
			line, readErr := reader.ReadBytes('\n')
			if len(strings.TrimSpace(string(line))) > 0 {
				if cwd := resolveHerdrFocusEventCwd(ctx, defaultHerdrSocketCall, sockPath, host.HerdrPaneID, line); cwd != "" && cwd != lastCwd {
					lastCwd = cwd
					select {
					case out <- cwd:
					case <-ctx.Done():
						return
					}
				}
			}
			if readErr != nil {
				return
			}
		}
	}()

	return out, nil
}

func resolveHerdrFocusEventCwd(
	ctx context.Context,
	socketCall HerdrSocketCaller,
	sockPath string,
	selfPaneID string,
	line []byte,
) string {
	if ctx.Err() != nil {
		return ""
	}
	var ev struct {
		Event string `json:"event"`
		Data  struct {
			Type          string `json:"type"`
			WorkspaceID   string `json:"workspace_id"`
			PaneID        string `json:"pane_id"`
			Cwd           string `json:"cwd"`
			ForegroundCwd string `json:"foreground_cwd"`
		} `json:"data"`
	}
	if err := json.Unmarshal(line, &ev); err != nil {
		return ""
	}
	kind := firstNonEmpty(ev.Event, ev.Data.Type)
	if kind != "workspace_focused" && kind != "pane_focused" {
		return ""
	}
	// 焦点回到看板自身所在面板时忽略，防止点击操作看板导致误切回看板启动目录。
	if kind == "pane_focused" && selfPaneID != "" && ev.Data.PaneID == selfPaneID {
		return ""
	}
	if direct := firstNonEmpty(ev.Data.ForegroundCwd, ev.Data.Cwd); direct != "" {
		return filepath.Clean(direct)
	}
	if ev.Data.PaneID != "" {
		if cwd := fetchHerdrPaneCwd(ctx, socketCall, sockPath, ev.Data.PaneID); cwd != "" {
			return cwd
		}
	}
	if ev.Data.WorkspaceID != "" {
		if cwd := fetchHerdrWorkspaceFocusedCwd(ctx, socketCall, sockPath, ev.Data.WorkspaceID, selfPaneID); cwd != "" {
			return cwd
		}
	}
	return ""
}

func fetchHerdrPaneCwd(ctx context.Context, socketCall HerdrSocketCaller, sockPath, paneID string) string {
	raw, err := socketCall(ctx, sockPath, map[string]any{
		"id":     "nerv-pane-get",
		"method": "pane.get",
		"params": map[string]any{
			"pane_id": paneID,
		},
	})
	if err != nil {
		return ""
	}
	var envelope struct {
		Result *struct {
			Pane *herdrPaneInfo `json:"pane"`
		} `json:"result"`
		Error *struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || envelope.Error != nil || envelope.Result == nil || envelope.Result.Pane == nil {
		return ""
	}
	if cwd := firstNonEmpty(envelope.Result.Pane.ForegroundCwd, envelope.Result.Pane.Cwd); cwd != "" {
		return filepath.Clean(cwd)
	}
	return ""
}

func fetchHerdrWorkspaceFocusedCwd(ctx context.Context, socketCall HerdrSocketCaller, sockPath, workspaceID, selfPaneID string) string {
	raw, err := socketCall(ctx, sockPath, map[string]any{
		"id":     "nerv-ws-panes",
		"method": "pane.list",
		"params": map[string]any{
			"workspace_id": workspaceID,
		},
	})
	if err != nil {
		return ""
	}
	panes, err := parseHerdrPaneListResponse(raw)
	if err != nil || len(panes) == 0 {
		return ""
	}
	// 优先取工作区内非看板自身的焦点面板 cwd，其次任一非自身面板，最后回退任意有效面板。
	var fallbackNonSelf, fallbackFocused, fallbackAny string
	for _, p := range panes {
		cwd := firstNonEmpty(p.ForegroundCwd, p.Cwd)
		if cwd == "" {
			continue
		}
		clean := filepath.Clean(cwd)
		isSelf := selfPaneID != "" && p.PaneID == selfPaneID
		if p.Focused && !isSelf {
			return clean
		}
		if !isSelf && fallbackNonSelf == "" {
			fallbackNonSelf = clean
		}
		if p.Focused && fallbackFocused == "" {
			fallbackFocused = clean
		}
		if fallbackAny == "" {
			fallbackAny = clean
		}
	}
	return firstNonEmpty(fallbackNonSelf, fallbackFocused, fallbackAny)
}

func parseHerdrRPCError(raw []byte, method string) error {
	var envelope struct {
		OK    *bool `json:"ok"`
		Error *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("解析 herdr %s 响应失败: %w", method, err)
	}
	if envelope.Error != nil {
		return fmt.Errorf("herdr %s 错误 [%s]: %s", method, envelope.Error.Code, envelope.Error.Message)
	}
	if envelope.OK != nil && !*envelope.OK {
		return fmt.Errorf("herdr %s 返回 ok=false", method)
	}
	return nil
}

func parseHerdrPaneListResponse(raw []byte) ([]herdrPaneInfo, error) {
	if err := parseHerdrRPCError(raw, "pane.list"); err != nil {
		return nil, err
	}
	var envelope struct {
		Result *struct {
			Panes []herdrPaneInfo `json:"panes"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("解析 herdr pane.list 响应失败: %w", err)
	}
	if envelope.Result == nil {
		return nil, errors.New("herdr pane.list 响应缺少 result 字段")
	}
	return envelope.Result.Panes, nil
}

func matchHerdrPaneByWorkDir(panes []herdrPaneInfo, targetRaw, selfPaneID, currentWorkspaceID string) string {
	target := normalizeHerdrMatchPath(targetRaw)
	if target == "" {
		return ""
	}

	type candidate struct {
		paneID     string
		tier       int  // 3=精确匹配, 2=面板在目标目录内, 1=目标目录在面板目录内
		nonSelf    bool // 优先避免跳回看板自身面板
		fgMatched  bool
		sameWS     bool
		pathMetric int // tier 2 越小越近；tier 1 越大越近
	}

	better := func(a, b candidate) bool {
		if b.paneID == "" {
			return true
		}
		if a.tier != b.tier {
			return a.tier > b.tier
		}
		if a.nonSelf != b.nonSelf {
			return a.nonSelf
		}
		if a.tier == 2 && a.pathMetric != b.pathMetric {
			return a.pathMetric < b.pathMetric
		}
		if a.tier == 1 && a.pathMetric != b.pathMetric {
			return a.pathMetric > b.pathMetric
		}
		if a.fgMatched != b.fgMatched {
			return a.fgMatched
		}
		if a.sameWS != b.sameWS {
			return a.sameWS
		}
		return false
	}

	var best candidate
	for _, p := range panes {
		if strings.TrimSpace(p.PaneID) == "" {
			continue
		}
		paths := []struct {
			raw string
			fg  bool
		}{
			{raw: p.ForegroundCwd, fg: true},
			{raw: p.Cwd, fg: false},
		}
		for _, item := range paths {
			norm := normalizeHerdrMatchPath(item.raw)
			tier, metric := scoreHerdrPathMatch(target, norm)
			if tier == 0 {
				continue
			}
			cand := candidate{
				paneID:     p.PaneID,
				tier:       tier,
				nonSelf:    selfPaneID == "" || p.PaneID != selfPaneID,
				fgMatched:  item.fg,
				sameWS:     currentWorkspaceID != "" && p.WorkspaceID == currentWorkspaceID,
				pathMetric: metric,
			}
			if better(cand, best) {
				best = cand
			}
		}
	}
	return best.paneID
}

func normalizeHerdrMatchPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	clean := filepath.Clean(s)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil && resolved != "" {
		return filepath.Clean(resolved)
	}
	return clean
}

func scoreHerdrPathMatch(target, cand string) (int, int) {
	if target == "" || cand == "" {
		return 0, 0
	}
	if cand == target {
		return 3, len(cand)
	}
	if isHerdrSubpath(cand, target) {
		return 2, len(cand)
	}
	if isHerdrSubpath(target, cand) {
		return 1, len(cand)
	}
	return 0, 0
}

func isHerdrSubpath(child, parent string) bool {
	if child == parent {
		return false
	}
	if parent == string(filepath.Separator) {
		return strings.HasPrefix(child, parent)
	}
	return strings.HasPrefix(child, parent+string(filepath.Separator))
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
