package clitui

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

const defaultStandaloneListenAddr = "127.0.0.1:7420"

func defaultNervStateDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), ".nerv")
	}
	return filepath.Join(home, ".nerv")
}

func defaultDaemonLogPath() string {
	return filepath.Join(defaultNervStateDir(), "logs", "nervd.log")
}

func defaultDaemonPIDPath() string {
	return filepath.Join(defaultNervStateDir(), "nervd.pid")
}

func defaultDaemonSockPath() string {
	return filepath.Join(defaultNervStateDir(), "nervd.sock")
}

func defaultNervConfigDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".config", "nerv")
}

// resolveNervdBinary 按显式路径 -> NERVD_BIN -> 同目录兄弟二进制 -> PATH 顺序定位 nervd。
func resolveNervdBinary(explicit string) (string, error) {
	bin := strings.TrimSpace(explicit)
	if bin == "" {
		bin = strings.TrimSpace(os.Getenv("NERVD_BIN"))
	}
	if bin != "" {
		return exec.LookPath(bin)
	}
	if exe, err := os.Executable(); err == nil {
		sibling := filepath.Join(filepath.Dir(exe), "nervd")
		if info, statErr := os.Stat(sibling); statErr == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return sibling, nil
		}
	}
	return exec.LookPath("nervd")
}

func writeDaemonPID(pidPath string, pid int) error {
	if err := os.MkdirAll(filepath.Dir(pidPath), 0o700); err != nil {
		return fmt.Errorf("创建 PID 目录失败: %w", err)
	}
	return os.WriteFile(pidPath, []byte(strconv.Itoa(pid)+"\n"), 0o600)
}

func readDaemonPID(pidPath string) (int, bool, error) {
	raw, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		return 0, true, fmt.Errorf("PID 文件 %s 内容非法: %q", pidPath, strings.TrimSpace(string(raw)))
	}
	return pid, true, nil
}

func deriveWebURL(endpoint string) string {
	ep := strings.TrimSpace(endpoint)
	if strings.HasPrefix(ep, "http://") || strings.HasPrefix(ep, "https://") {
		return strings.TrimRight(ep, "/")
	}
	return "http://" + defaultStandaloneListenAddr
}

func deriveTCBURL(caps *nervv1.GetCapabilitiesResponse) string {
	if caps == nil {
		return ""
	}
	origin := strings.TrimRight(strings.TrimSpace(caps.GetTcbOrigin()), "/")
	if origin == "" {
		return ""
	}
	return origin + "/tcb/confirm"
}

// runDown 实现 `nervctl down`：向 ~/.nerv/nervd.pid 对应守护进程发送 SIGTERM 并等待优雅退出。
func (a *App) runDown(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("down")
	bindGlobalFlags(fs, g, true)
	var pidFile string
	var timeoutMs int
	var force bool
	fs.StringVar(&pidFile, "pid-file", defaultDaemonPIDPath(), "nervd PID 文件路径")
	fs.IntVar(&timeoutMs, "timeout-ms", 5000, "等待进程优雅退出超时（毫秒）")
	fs.BoolVar(&force, "force", false, "优雅退出超时后强制发送 SIGKILL")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if timeoutMs <= 0 {
		timeoutMs = 5000
	}

	type downOutput struct {
		Status  string `json:"status"`
		Stopped bool   `json:"stopped"`
		PID     int    `json:"pid,omitempty"`
		PIDFile string `json:"pid_file"`
	}
	emit := func(out downOutput) error {
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, out)
		}
		return WriteKV(a.IO.Out, [][2]string{
			{"状态", out.Status},
			{"已停止", strconv.FormatBool(out.Stopped)},
			{"PID", strconv.Itoa(out.PID)},
			{"PID 文件", out.PIDFile},
		})
	}

	pid, exists, err := readDaemonPID(pidFile)
	if err != nil {
		return NewCLIError(ExitPreconditionFailed, "precondition_failed", err.Error(), "请检查或清理损坏的 PID 文件", pidFile)
	}
	if !exists {
		return emit(downOutput{Status: "not_running", Stopped: false, PIDFile: pidFile})
	}
	if !isProcessAlive(pid) {
		_ = os.Remove(pidFile)
		return emit(downOutput{Status: "stale_pid_cleaned", Stopped: false, PID: pid, PIDFile: pidFile})
	}

	if err := signalTerminateProcess(pid); err != nil {
		return NewCLIError(ExitUnknown, "unknown", fmt.Sprintf("向进程 %d 发送停止信号失败: %v", pid, err), "请检查进程权限或手动停止", "")
	}

	deadline := time.Now().Add(time.Duration(timeoutMs) * time.Millisecond)
	for time.Now().Before(deadline) {
		if !isProcessAlive(pid) {
			_ = os.Remove(pidFile)
			return emit(downOutput{Status: "stopped", Stopped: true, PID: pid, PIDFile: pidFile})
		}
		select {
		case <-ctx.Done():
			return ErrorFromRPC(ctx.Err(), "")
		case <-time.After(50 * time.Millisecond):
		}
	}

	if force {
		if err := signalKillProcess(pid); err != nil {
			return NewCLIError(ExitUnknown, "unknown", fmt.Sprintf("强制终止进程 %d 失败: %v", pid, err), "", "")
		}
		killDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(killDeadline) && isProcessAlive(pid) {
			time.Sleep(50 * time.Millisecond)
		}
		_ = os.Remove(pidFile)
		return emit(downOutput{Status: "killed", Stopped: true, PID: pid, PIDFile: pidFile})
	}

	return NewCLIError(
		ExitUnknown,
		"unknown",
		fmt.Sprintf("进程 %d 在 %dms 内未退出", pid, timeoutMs),
		"请稍后重试或追加 --force 强制终止",
		pidFile,
	)
}

// runStatus 实现 `nervctl status`：综合检测本机 PID 与北向网关能力/概览状态，支持 `--oneline` 极速状态栏摘要。
func (a *App) runStatus(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("status")
	bindGlobalFlags(fs, g, true)
	var pidFile, cwd string
	var oneline bool
	fs.StringVar(&pidFile, "pid-file", defaultDaemonPIDPath(), "nervd PID 文件路径")
	fs.BoolVar(&oneline, "oneline", false, "输出严格单行极速状态栏摘要（超时 <= 800ms，不可达时输出 NERV off 并以 0 退出）")
	fs.StringVar(&cwd, "cwd", "", "可选工作目录（用于 --oneline 按项目上下文过滤或优先展示）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	if oneline {
		return a.runStatusOneline(ctx, *g, cwd)
	}

	pid, _, _ := readDaemonPID(pidFile)
	pidAlive := pid > 0 && isProcessAlive(pid)

	type statusOutput struct {
		Status          string `json:"status"`
		Running         bool   `json:"running"`
		PID             int    `json:"pid,omitempty"`
		PIDAlive        bool   `json:"pid_alive"`
		Endpoint        string `json:"endpoint"`
		WebURL          string `json:"web_url,omitempty"`
		TCBURL          string `json:"tcb_url,omitempty"`
		AuthorityID     string `json:"authority_id,omitempty"`
		AuthorityName   string `json:"authority_name,omitempty"`
		ProtocolVersion string `json:"protocol_version,omitempty"`
		LocalTrustOnly  bool   `json:"local_trust_only"`
		SwarmsCount     int    `json:"swarms_count"`
		PendingCards    uint32 `json:"pending_cards_total"`
		LogPath         string `json:"log_path"`
		PIDFile         string `json:"pid_file"`
	}

	out := statusOutput{
		Status:   "stopped",
		Running:  false,
		PID:      pid,
		PIDAlive: pidAlive,
		Endpoint: g.Endpoint,
		LogPath:  defaultDaemonLogPath(),
		PIDFile:  pidFile,
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	capsResp, capErr := c.Diagnostic.GetCapabilities(probeCtx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if capErr == nil {
		caps := capsResp.Msg
		out.Status = "running"
		out.Running = true
		out.WebURL = deriveWebURL(g.Endpoint)
		out.TCBURL = deriveTCBURL(caps)
		out.AuthorityID = caps.GetAuthorityId()
		out.AuthorityName = caps.GetAuthorityName()
		out.ProtocolVersion = caps.GetProtocolVersion()
		out.LocalTrustOnly = caps.GetLocalTrustOnly()
		if ov, ovErr := c.Swarm.GetMeshOverview(probeCtx, connect.NewRequest(&nervv1.GetMeshOverviewRequest{})); ovErr == nil {
			out.SwarmsCount = len(ov.Msg.GetSwarms())
			out.PendingCards = ov.Msg.GetPendingCardsTotal()
		}
	} else if pidAlive {
		out.Status = "unreachable"
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	pairs := [][2]string{
		{"状态", out.Status},
		{"端点", out.Endpoint},
		{"PID", fmt.Sprintf("%d (alive=%v)", out.PID, out.PIDAlive)},
	}
	if out.Running {
		pairs = append(pairs,
			[2]string{"权威域", fmt.Sprintf("%s (%s)", out.AuthorityName, out.AuthorityID)},
			[2]string{"协议版本", out.ProtocolVersion},
			[2]string{"Web 控制台", out.WebURL},
		)
		if out.TCBURL != "" {
			pairs = append(pairs, [2]string{"TCB 确认页", out.TCBURL})
		}
		pairs = append(pairs,
			[2]string{"本地信任模式", strconv.FormatBool(out.LocalTrustOnly)},
			[2]string{"Swarm / 待签卡", fmt.Sprintf("%d / %d", out.SwarmsCount, out.PendingCards)},
		)
	}
	pairs = append(pairs, [2]string{"日志文件", out.LogPath})
	return WriteKV(a.IO.Out, pairs)
}

// runStatusOneline 实现 `nervctl status --oneline [--cwd <dir>]`：
// 面向 herdr tab_bar_right / tmux status-right / statusLine 轮询，严格 <= 800ms 超时与单行输出，不可达时输出 "NERV off" 且退出码为 0。
func (a *App) runStatusOneline(ctx context.Context, g GlobalConfig, cwd string) error {
	c, err := a.clients(g)
	if err != nil {
		_, writeErr := fmt.Fprintln(a.IO.Out, "NERV off")
		return writeErr
	}

	probeCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()

	ovResp, ovErr := c.Swarm.GetMeshOverview(probeCtx, connect.NewRequest(&nervv1.GetMeshOverviewRequest{}))
	if ovErr != nil {
		_, writeErr := fmt.Fprintln(a.IO.Out, "NERV off")
		return writeErr
	}

	swarms := ovResp.Msg.GetSwarms()
	swarmsCount := len(swarms)
	var liveAgents, blockedAgents uint32
	for _, sw := range swarms {
		liveAgents += sw.GetWorkingAgents() + sw.GetWaitingAgents() + sw.GetBlockedAgents()
		blockedAgents += sw.GetBlockedAgents()
	}
	pendingCards := ovResp.Msg.GetPendingCardsTotal()

	// 若显式传入 --cwd，尝试按项目路径或 Agent 工作区匹配过滤当前目录关联的 Swarm；
	// 若 MeshOverview 未返回单群 Agent 计数（如轻量网关桩），则在预算内补查 ListAgents。
	normCWD := normalizeMatchPath(cwd)
	if normCWD != "" || (swarmsCount > 0 && liveAgents == 0) {
		var agents []*nervv1.Agent
		if agResp, agErr := c.Swarm.ListAgents(probeCtx, connect.NewRequest(&nervv1.ListAgentsRequest{})); agErr == nil {
			agents = agResp.Msg.GetAgents()
		}

		matchedSwarms := make(map[string]bool)
		if normCWD != "" {
			matchedProjects := make(map[string]bool)
			if pResp, pErr := c.Swarm.ListProjects(probeCtx, connect.NewRequest(&nervv1.ListProjectsRequest{})); pErr == nil {
				for _, p := range pResp.Msg.GetProjects() {
					for _, rp := range p.GetRepoIds() {
						if pathMatchesCWD(normCWD, rp) {
							matchedProjects[p.GetProjectId()] = true
							break
						}
					}
				}
			}
			for _, sw := range swarms {
				if matchedProjects[sw.GetProjectId()] {
					matchedSwarms[sw.GetSwarmId()] = true
				}
			}
			for _, ag := range agents {
				wb := ag.GetWorkspaceBinding()
				if wb != nil && (pathMatchesCWD(normCWD, wb.GetRepoId()) || pathMatchesCWD(normCWD, wb.GetWorktreeId())) {
					matchedSwarms[ag.GetSwarmId()] = true
				}
			}
		}

		if len(matchedSwarms) > 0 {
			swarmsCount = len(matchedSwarms)
			liveAgents = 0
			blockedAgents = 0
			var matchedPending uint32
			for _, sw := range swarms {
				if !matchedSwarms[sw.GetSwarmId()] {
					continue
				}
				liveAgents += sw.GetWorkingAgents() + sw.GetWaitingAgents() + sw.GetBlockedAgents()
				blockedAgents += sw.GetBlockedAgents()
				matchedPending += sw.GetPendingSovereignCards()
			}
			if liveAgents == 0 && len(agents) > 0 {
				for _, ag := range agents {
					if !matchedSwarms[ag.GetSwarmId()] {
						continue
					}
					st := normalizeAgentBoardState(ag.GetRuntimeState())
					if st == "DEAD" {
						continue
					}
					liveAgents++
					if st == "BLOCKED" {
						blockedAgents++
					}
				}
			}
			if matchedPending > 0 {
				pendingCards = matchedPending
			}
		} else if liveAgents == 0 && len(agents) > 0 {
			for _, ag := range agents {
				st := normalizeAgentBoardState(ag.GetRuntimeState())
				if st == "DEAD" {
					continue
				}
				liveAgents++
				if st == "BLOCKED" {
					blockedAgents++
				}
			}
		}
	}

	line := fmt.Sprintf("NERV sw:%d ag:%d", swarmsCount, liveAgents)
	if pendingCards > 0 {
		line += fmt.Sprintf(" !%d", pendingCards)
	}
	if blockedAgents > 0 {
		line += fmt.Sprintf(" blk:%d", blockedAgents)
	}
	_, writeErr := fmt.Fprintln(a.IO.Out, line)
	return writeErr
}

// runLogs 实现 `nervctl logs`：查看或持续追踪 ~/.nerv/logs/nervd.log。
func (a *App) runLogs(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("logs")
	bindGlobalFlags(fs, g, false)
	var logFile string
	var lines int
	var follow bool
	fs.StringVar(&logFile, "file", defaultDaemonLogPath(), "日志文件路径")
	fs.IntVar(&lines, "lines", 50, "展示尾部行数")
	fs.IntVar(&lines, "n", 50, "展示尾部行数（--lines 简写）")
	fs.BoolVar(&follow, "follow", false, "持续追踪新增日志")
	fs.BoolVar(&follow, "f", false, "持续追踪新增日志（--follow 简写）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if lines < 0 {
		lines = 0
	}

	data, err := os.ReadFile(logFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NewCLIError(ExitNotFound, "not_found", fmt.Sprintf("日志文件不存在: %s", logFile), "请先运行 nervctl up 启动守护进程，或使用 --file 指定路径", "")
		}
		return NewCLIError(ExitUnknown, "unknown", fmt.Sprintf("读取日志文件失败: %v", err), "", logFile)
	}

	tailLines := extractTailLines(data, lines)
	if g.JSON && !follow {
		return WriteJSON(a.IO.Out, map[string]any{
			"file":  logFile,
			"lines": tailLines,
		})
	}
	for _, line := range tailLines {
		if _, err := fmt.Fprintln(a.IO.Out, line); err != nil {
			return err
		}
	}
	if !follow {
		return nil
	}

	offset := int64(len(data))
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			f, err := os.Open(logFile)
			if err != nil {
				continue
			}
			info, statErr := f.Stat()
			if statErr != nil {
				_ = f.Close()
				continue
			}
			if info.Size() < offset {
				offset = 0
			}
			if info.Size() > offset {
				if _, err := f.Seek(offset, io.SeekStart); err == nil {
					n, _ := io.Copy(a.IO.Out, f)
					offset += n
				}
			}
			_ = f.Close()
		}
	}
}

func extractTailLines(data []byte, limit int) []string {
	trimmed := bytes.TrimRight(data, "\r\n")
	if len(trimmed) == 0 || limit == 0 {
		return nil
	}
	parts := strings.Split(string(trimmed), "\n")
	if len(parts) > limit {
		parts = parts[len(parts)-limit:]
	}
	for i := range parts {
		parts[i] = strings.TrimRight(parts[i], "\r")
	}
	return parts
}

// runDoctor 实现 `nervctl doctor`：全面体检二进制、配置、UDS 路径、网关连通、TCB 隔离与本机 Harness 工具链。
func (a *App) runDoctor(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("doctor")
	bindGlobalFlags(fs, g, true)
	var nervdBin, configPath string
	fs.StringVar(&nervdBin, "nervd-bin", os.Getenv("NERVD_BIN"), "nervd 可执行文件路径")
	fs.StringVar(&configPath, "config", os.Getenv("NERV_CONFIG"), "待检查的 nervd.toml 配置文件路径")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	type doctorCheck struct {
		Name   string `json:"name"`
		Status string `json:"status"` // ok | warn | fail
		Detail string `json:"detail"`
		Hint   string `json:"hint,omitempty"`
	}
	var checks []doctorCheck
	add := func(name, status, detail, hint string) {
		checks = append(checks, doctorCheck{Name: name, Status: status, Detail: detail, Hint: hint})
	}

	// 1. nervd 二进制检查
	if resolved, err := resolveNervdBinary(nervdBin); err == nil {
		add("nervd_binary", "ok", resolved, "")
	} else {
		add("nervd_binary", "fail", fmt.Sprintf("未找到 nervd: %v", err), "请执行 make build / make install 或设置 NERVD_BIN")
	}

	// 2. 配置文件检查
	cfgFound := ""
	if strings.TrimSpace(configPath) != "" {
		if _, err := os.Stat(configPath); err == nil {
			cfgFound = configPath
		} else {
			add("config_file", "fail", fmt.Sprintf("指定配置不存在: %s", configPath), "请检查 --config 路径或运行 nervctl init 生成")
		}
	} else if dir := defaultNervConfigDir(); dir != "" {
		for _, name := range []string{"standalone.toml", "hub.toml", "node.toml", "nervd.toml"} {
			cand := filepath.Join(dir, name)
			if info, err := os.Stat(cand); err == nil && !info.IsDir() {
				cfgFound = cand
				break
			}
		}
	}
	if cfgFound != "" {
		add("config_file", "ok", cfgFound, "")
	} else if strings.TrimSpace(configPath) == "" {
		add("config_file", "warn", "未检测到 ~/.config/nerv/*.toml（使用默认参数）", "可运行 nervctl init 生成声明式配置")
	}

	// 3. UDS 路径长度检查（<100 字节）
	udsPath := defaultDaemonSockPath()
	if strings.HasPrefix(g.Endpoint, "unix://") {
		udsPath = strings.TrimPrefix(g.Endpoint, "unix://")
	}
	if len(udsPath) < 100 {
		add("uds_path_length", "ok", fmt.Sprintf("%s (%d 字节)", udsPath, len(udsPath)), "")
	} else {
		add("uds_path_length", "fail", fmt.Sprintf("路径过长 %d >= 100 字节: %s", len(udsPath), udsPath), "请通过 --endpoint unix:///tmp/nervd.sock 或配置缩短 UDS 路径")
	}

	// 4. 网关连通性与 TCB 隔离检查
	c, err := a.clients(*g)
	if err != nil {
		add("daemon_endpoint", "fail", err.Error(), "请检查 --endpoint / NERV_ENDPOINT")
	} else {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		resp, capErr := c.Diagnostic.GetCapabilities(probeCtx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
		if capErr != nil {
			add("daemon_endpoint", "warn", fmt.Sprintf("当前端点不可达: %s", g.Endpoint), "运行 nervctl up 启动本机 standalone 守护进程")
		} else {
			caps := resp.Msg
			add("daemon_endpoint", "ok", fmt.Sprintf("%s (protocol=%s authority=%s local_trust_only=%v)",
				g.Endpoint, caps.GetProtocolVersion(), caps.GetAuthorityId(), caps.GetLocalTrustOnly()), "")
			if tcb := strings.TrimSpace(caps.GetTcbOrigin()); tcb != "" {
				add("tcb_isolation", "ok", "独立 TCB origin="+tcb, "")
			} else {
				add("tcb_isolation", "warn", "未配置独立 TCB origin", "建议使用 make build 内嵌前端或在回环监听模式下自动推导 TCB 端口")
			}
		}
	}

	// 5. 本机 Agent Harness 工具链探测
	var foundHarnesses []string
	for _, bin := range []string{"claude", "codex", "opencode", "pi", "agy", "antigravity", "dsh"} {
		if _, err := exec.LookPath(bin); err == nil {
			foundHarnesses = append(foundHarnesses, bin)
		}
	}
	if len(foundHarnesses) > 0 {
		add("harnesses", "ok", "可用外部 CLI: "+strings.Join(foundHarnesses, ", ")+"（内置 sdk 始终可用）", "")
	} else {
		add("harnesses", "warn", "未在 PATH 中检测到外部 Agent CLI（仅内置 sdk 可用）", "可按需安装 claude / codex / opencode / pi / agy 等工具")
	}

	// 6. 虚拟地址空间上限（RLIMIT_AS）检查（与 codex 驱动同口径：低于 1600 GiB 时明确告警）
	readLimit := a.AddressSpaceLimitReader
	if readLimit == nil {
		readLimit = queryAddressSpaceLimit
	}
	rlim, rlimErr := readLimit()
	rlimStatus, rlimDetail, rlimHint := evaluateAddressSpaceLimit(rlim, rlimErr)
	add("rlimit_as", rlimStatus, rlimDetail, rlimHint)

	// 7. 日志与 PID 状态检查
	logPath := defaultDaemonLogPath()
	if info, err := os.Stat(logPath); err == nil {
		add("daemon_log", "ok", fmt.Sprintf("%s (%d bytes)", logPath, info.Size()), "")
	} else {
		add("daemon_log", "warn", fmt.Sprintf("日志文件尚未生成: %s", logPath), "运行 nervctl up 后自动落盘")
	}

	healthy := true
	for _, chk := range checks {
		if chk.Status == "fail" {
			healthy = false
			break
		}
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		if err := WriteJSON(a.IO.Out, map[string]any{
			"healthy": healthy,
			"checks":  checks,
		}); err != nil {
			return err
		}
	} else {
		rows := make([][]string, 0, len(checks))
		for _, chk := range checks {
			rows = append(rows, []string{chk.Name, strings.ToUpper(chk.Status), chk.Detail, chk.Hint})
		}
		if err := WriteTable(a.IO.Out, []string{"CHECK", "STATUS", "DETAIL", "HINT"}, rows); err != nil {
			return err
		}
	}

	if !healthy {
		return NewCLIError(ExitPreconditionFailed, "doctor_failed", "环境自检存在失败项", "请根据上方 HINT 修复后重新运行 nervctl doctor", "")
	}
	return nil
}

// runInit 实现 `nervctl init`：交互或参数化生成标准 nervd.toml 声明式配置。
func (a *App) runInit(_ context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("init")
	bindGlobalFlags(fs, g, false)

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "local-node"
	}

	defaultOut := filepath.Join(defaultNervConfigDir(), "nervd.toml")
	if defaultNervConfigDir() == "" {
		defaultOut = "nervd.toml"
	}

	var (
		role           string
		outPath        string
		listenAddr     string
		udsPath        string
		dataDir        string
		authorityID    string
		authorityName  string
		nodeID         string
		ownerID        string
		leafListen     string
		hubNATS        string
		tcbListen      string
		tcbOrigin      string
		consoleOrigin  string
		nonInteractive bool
		force          bool
	)
	fs.StringVar(&role, "role", "standalone", "运行角色: standalone|hub|node")
	fs.StringVar(&outPath, "output", defaultOut, "输出配置文件路径")
	fs.StringVar(&outPath, "o", defaultOut, "输出配置文件路径（--output 简写）")
	fs.StringVar(&listenAddr, "listen", "", "HTTP/h2c 监听地址（默认 standalone/hub=127.0.0.1:7420, node=127.0.0.1:7421）")
	fs.StringVar(&udsPath, "uds", "", "Unix Domain Socket 监听路径")
	fs.StringVar(&dataDir, "data-dir", "", "持久化数据目录（留空使用角色默认目录）")
	fs.StringVar(&authorityID, "authority-id", "hub-local", "权威域不可变标识")
	fs.StringVar(&authorityName, "authority-name", "Nerv Local Authority", "权威域展示名")
	fs.StringVar(&nodeID, "node-id", hostname, "当前节点标识")
	fs.StringVar(&ownerID, "owner-id", "owner_local", "归属 Owner ID")
	fs.StringVar(&leafListen, "leaf-listen", "127.0.0.1:7422", "Hub 侧 NATS LeafNode 监听地址（仅 hub）")
	fs.StringVar(&hubNATS, "hub-nats", "", "Node 连接 Hub 的 NATS Leaf 地址（仅 node）")
	fs.StringVar(&tcbListen, "tcb-listen", "", "独立 TCB 监听地址（回环模式留空将自动推导主端口+1）")
	fs.StringVar(&tcbOrigin, "tcb-origin", "", "独立 TCB 公开 origin")
	fs.StringVar(&consoleOrigin, "console-origin", "", "主控台公开 origin")
	fs.BoolVar(&nonInteractive, "non-interactive", false, "跳过交互问答直接按参数生成")
	fs.BoolVar(&nonInteractive, "yes", false, "跳过交互问答（--non-interactive 简写）")
	fs.BoolVar(&force, "force", false, "若目标配置文件已存在则覆写")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	// 交互式引导（仅 TTY、非 --json 且未禁交互时启用）
	if a.IO.IsTTY() && !g.JSON && !nonInteractive && a.IO.In != nil {
		reader := bufio.NewReader(a.IO.In)
		prompt := func(label, def string) string {
			fmt.Fprintf(a.IO.Err, "%s [%s]: ", label, def)
			line, err := reader.ReadString('\n')
			if err != nil && len(line) == 0 {
				return def
			}
			v := strings.TrimSpace(line)
			if v == "" {
				return def
			}
			return v
		}
		role = prompt("运行角色 (standalone/hub/node)", role)
		if listenAddr == "" {
			listenAddr = defaultListenForRole(role)
		}
		listenAddr = prompt("监听地址 (listen)", listenAddr)
		authorityID = prompt("权威域 ID (authority_id)", authorityID)
		authorityName = prompt("权威域名称 (authority_name)", authorityName)
		ownerID = prompt("主权者 ID (owner_id)", ownerID)
		nodeID = prompt("节点 ID (node_id)", nodeID)
		if role == "hub" {
			leafListen = prompt("Hub LeafNode 监听地址 (leaf_listen)", leafListen)
		}
		if role == "node" {
			hubNATS = prompt("上游 Hub NATS Leaf 地址 (hub_nats)", hubNATS)
		}
	}

	role = strings.ToLower(strings.TrimSpace(role))
	switch role {
	case "standalone", "hub", "node":
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("不支持的 --role %q", role), "仅支持 standalone | hub | node", "")
	}
	if listenAddr == "" {
		listenAddr = defaultListenForRole(role)
	}
	if udsPath == "" && role == "standalone" {
		udsPath = "~/.nerv/nervd.sock"
	}

	if !force {
		if _, err := os.Stat(outPath); err == nil {
			return NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("配置文件已存在: %s", outPath), "如需覆写请追加 --force 或用 --output 指定新路径", outPath)
		}
	}

	content := renderNervdTOML(nervdInitParams{
		Role:          role,
		DataDir:       dataDir,
		AuthorityID:   authorityID,
		AuthorityName: authorityName,
		NodeID:        nodeID,
		OwnerID:       ownerID,
		ListenAddr:    listenAddr,
		UDSPath:       udsPath,
		TCBListen:     tcbListen,
		TCBOrigin:     tcbOrigin,
		ConsoleOrigin: consoleOrigin,
		LeafListen:    leafListen,
		HubNATS:       hubNATS,
	})

	if err := os.MkdirAll(filepath.Dir(outPath), 0o700); err != nil {
		return fmt.Errorf("创建配置目录失败: %w", err)
	}
	if err := os.WriteFile(outPath, []byte(content), 0o600); err != nil {
		return fmt.Errorf("写入配置文件失败: %w", err)
	}

	type initOutput struct {
		Path        string `json:"path"`
		Role        string `json:"role"`
		Listen      string `json:"listen"`
		AuthorityID string `json:"authority_id"`
		OwnerID     string `json:"owner_id"`
		NodeID      string `json:"node_id"`
	}
	out := initOutput{
		Path:        outPath,
		Role:        role,
		Listen:      listenAddr,
		AuthorityID: authorityID,
		OwnerID:     ownerID,
		NodeID:      nodeID,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"配置文件", out.Path},
		{"角色", out.Role},
		{"监听地址", out.Listen},
		{"权威域", out.AuthorityID},
		{"主权者", out.OwnerID},
		{"节点 ID", out.NodeID},
	})
}

func defaultListenForRole(role string) string {
	if role == "node" {
		return "127.0.0.1:7421"
	}
	return defaultStandaloneListenAddr
}

type nervdInitParams struct {
	Role          string
	DataDir       string
	AuthorityID   string
	AuthorityName string
	NodeID        string
	OwnerID       string
	ListenAddr    string
	UDSPath       string
	TCBListen     string
	TCBOrigin     string
	ConsoleOrigin string
	LeafListen    string
	HubNATS       string
}

func renderNervdTOML(p nervdInitParams) string {
	var b strings.Builder
	b.WriteString("# nervd 声明式配置文件（优先级：CLI flag > 环境变量 > TOML > 默认值）\n")
	fmt.Fprintf(&b, "# 生成角色模板：%s\n\n", p.Role)
	if p.DataDir != "" {
		fmt.Fprintf(&b, "data_dir = %q\n", p.DataDir)
	}
	fmt.Fprintf(&b, "authority_id = %q\n", p.AuthorityID)
	fmt.Fprintf(&b, "authority_name = %q\n", p.AuthorityName)
	fmt.Fprintf(&b, "node_id = %q\n", p.NodeID)
	fmt.Fprintf(&b, "owner_id = %q\n", p.OwnerID)

	b.WriteString("\n[server]\n")
	fmt.Fprintf(&b, "listen = %q\n", p.ListenAddr)
	if p.UDSPath != "" {
		fmt.Fprintf(&b, "uds = %q\n", p.UDSPath)
	}
	if p.TCBListen != "" {
		fmt.Fprintf(&b, "tcb_listen = %q\n", p.TCBListen)
	}
	if p.TCBOrigin != "" {
		fmt.Fprintf(&b, "tcb_origin = %q\n", p.TCBOrigin)
	}
	if p.ConsoleOrigin != "" {
		fmt.Fprintf(&b, "console_origin = %q\n", p.ConsoleOrigin)
	}
	b.WriteString("no_web = false\n")

	b.WriteString("\n[nats]\n")
	switch p.Role {
	case "hub":
		b.WriteString("listen = \"127.0.0.1:4222\"\n")
		if p.LeafListen != "" {
			fmt.Fprintf(&b, "leaf_listen = %q\n", p.LeafListen)
		}
	case "node":
		b.WriteString("listen = \"127.0.0.1:0\"\n")
		if p.HubNATS != "" {
			fmt.Fprintf(&b, "hub_nats = %q\n", p.HubNATS)
		}
	default:
		b.WriteString("listen = \"127.0.0.1:0\"\n")
	}

	b.WriteString("\n[security]\n")
	fmt.Fprintf(&b, "local_trust_only = %t\n", p.Role == "standalone")
	b.WriteString("require_tcb_approval = false\n")
	b.WriteString("trust_identity_headers = false\n")
	return b.String()
}

// runResume 实现 `nervctl resume` -> SwarmService.ResumeAfterStop（急停后显式授权恢复）。
func (a *App) runResume(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("resume")
	bindGlobalFlags(fs, g, true)
	var nodeID, swarmID, agentID, reason string
	var expectedEpoch uint64
	fs.StringVar(&nodeID, "node", "", "目标 Node ID")
	fs.StringVar(&swarmID, "swarm", "", "目标 Swarm ID")
	fs.StringVar(&agentID, "agent", "", "目标 Agent ID")
	fs.Uint64Var(&expectedEpoch, "expected-stop-epoch", 0, "期望解除的 stop_epoch 代次")
	fs.StringVar(&reason, "reason", "", "恢复原因")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if nodeID == "" && swarmID == "" && agentID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "resume 必须至少指定 --node、--swarm 或 --agent 之一", "示例: nervctl resume --swarm sw-1 --expected-stop-epoch 1", "")
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("resume:" + strings.Join([]string{nodeID, swarmID, agentID}, ":"))
	if err != nil {
		return err
	}
	resp, err := c.Swarm.ResumeAfterStop(ctx, connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             opKey,
		NodeId:            nodeID,
		SwarmId:           swarmID,
		AgentId:           agentID,
		ExpectedStopEpoch: expectedEpoch,
		Reason:            reason,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if resp.Msg.GetPendingCardId() != "" {
		return NewCLIError(
			ExitSovereignSignoffRequired,
			"sovereign_signoff_required",
			"解除紧急停止锁需要主权物理在场签字",
			"请在独立可信端确认卡片后再继续",
			resp.Msg.GetPendingCardId(),
		)
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"总体阶段", resp.Msg.GetOverallPhase().String()},
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"说明", resp.Msg.GetResult().GetReason()},
	})
}
