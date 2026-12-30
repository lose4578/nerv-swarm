package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	setupMCPServerKey      = "nerv-swarm"
	setupCodexMCPServerKey = "nerv_swarm"
	setupMCPSubcmd         = "mcp"
	setupMCPStaticToolsArg = "--static-tools"
	openCodeSchemaURL      = "https://opencode.ai/config.json"
)

// setupAgentSpec 描述单个可配置 MCP 与 /nerv 快捷入口的 Agent 后端定义。
type setupAgentSpec struct {
	ID         string
	Name       string
	InvokeHint string
	Binaries   []string
	ConfigPath func(homeDir string, env func(string) string) string
	ExtraPaths func(homeDir string, env func(string) string) []string
	EntryFiles func(homeDir string, env func(string) string) []setupEntryFileSpec
	DetectDirs func(homeDir string, env func(string) string) []string
}

// setupAgentStatus 表示探测后的单 Agent 状态。
type setupAgentStatus struct {
	Spec       setupAgentSpec
	Detected   bool   `json:"detected"`
	Reason     string `json:"reason,omitempty"`
	Configured bool   `json:"configured"`
	ConfigPath string `json:"config_path"`
}

// setupChange 记录单次文件配置变更。
type setupChange struct {
	Agent  string `json:"agent"`
	Action string `json:"action"` // create | update | unchanged | remove | noop
	Path   string `json:"path"`
}

// setupReport 是 nerv-swarm setup --json 的输出结构。
type setupReport struct {
	Binary    string        `json:"binary"`
	Uninstall bool          `json:"uninstall"`
	DryRun    bool          `json:"dry_run"`
	Selected  []string      `json:"selected"`
	Changes   []setupChange `json:"changes"`
}

type setupEnv struct {
	homeDir  string
	getenv   func(string) string
	lookPath func(string) (string, error)
}

func defaultSetupEnv() (setupEnv, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return setupEnv{}, fmt.Errorf("无法解析用户主目录: %w", err)
	}
	return setupEnv{
		homeDir:  home,
		getenv:   os.Getenv,
		lookPath: exec.LookPath,
	}, nil
}

func allSetupAgentSpecs() []setupAgentSpec {
	return []setupAgentSpec{
		{
			ID:         "claude",
			Name:       "Claude Code",
			InvokeHint: "/nerv <目标>",
			Binaries:   []string{"claude"},
			ConfigPath: func(home string, _ func(string) string) string {
				return filepath.Join(home, ".claude.json")
			},
			EntryFiles: func(home string, _ func(string) string) []setupEntryFileSpec {
				return []setupEntryFileSpec{
					{Path: filepath.Join(home, ".claude", "commands", "nerv.md"), IsSlashCommand: true},
				}
			},
			DetectDirs: func(home string, _ func(string) string) []string {
				return []string{filepath.Join(home, ".claude.json"), filepath.Join(home, ".claude")}
			},
		},
		{
			ID:         "codex",
			Name:       "Codex",
			InvokeHint: "$nerv <目标>",
			Binaries:   []string{"codex"},
			ConfigPath: func(home string, getenv func(string) string) string {
				if dir := strings.TrimSpace(getenv("CODEX_HOME")); dir != "" {
					return filepath.Join(dir, "config.toml")
				}
				return filepath.Join(home, ".codex", "config.toml")
			},
			EntryFiles: func(home string, getenv func(string) string) []setupEntryFileSpec {
				base := filepath.Join(home, ".codex")
				if dir := strings.TrimSpace(getenv("CODEX_HOME")); dir != "" {
					base = dir
				}
				return []setupEntryFileSpec{
					{Path: filepath.Join(base, "skills", "nerv", "SKILL.md"), RemoveEmptyParent: true},
				}
			},
			DetectDirs: func(home string, getenv func(string) string) []string {
				if dir := strings.TrimSpace(getenv("CODEX_HOME")); dir != "" {
					return []string{dir}
				}
				return []string{filepath.Join(home, ".codex")}
			},
		},
		{
			ID:         "antigravity",
			Name:       "Antigravity",
			InvokeHint: "/nerv <目标>",
			Binaries:   []string{"agy", "antigravity"},
			ConfigPath: func(home string, _ func(string) string) string {
				return filepath.Join(home, ".gemini", "config", "mcp_config.json")
			},
			ExtraPaths: func(home string, _ func(string) string) []string {
				// 若旧版桌面端镜像配置已存在，同步维护以防双配置不一致
				return []string{filepath.Join(home, ".gemini", "antigravity", "mcp_config.json")}
			},
			EntryFiles: func(home string, _ func(string) string) []setupEntryFileSpec {
				return []setupEntryFileSpec{
					{Path: filepath.Join(home, ".gemini", "config", "skills", "nerv", "SKILL.md"), RemoveEmptyParent: true},
				}
			},
			DetectDirs: func(home string, _ func(string) string) []string {
				return []string{
					filepath.Join(home, ".gemini", "config"),
					filepath.Join(home, ".gemini", "antigravity"),
				}
			},
		},
		{
			ID:         "opencode",
			Name:       "OpenCode",
			InvokeHint: "/nerv <目标>",
			Binaries:   []string{"opencode"},
			ConfigPath: func(home string, getenv func(string) string) string {
				base := filepath.Join(home, ".config", "opencode")
				if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
					base = filepath.Join(xdg, "opencode")
				}
				return filepath.Join(base, "opencode.json")
			},
			EntryFiles: func(home string, getenv func(string) string) []setupEntryFileSpec {
				base := filepath.Join(home, ".config", "opencode")
				if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
					base = filepath.Join(xdg, "opencode")
				}
				return []setupEntryFileSpec{
					{Path: filepath.Join(base, "commands", "nerv.md"), IsSlashCommand: true},
					{Path: filepath.Join(base, "skills", "nerv", "SKILL.md"), RemoveEmptyParent: true},
				}
			},
			DetectDirs: func(home string, getenv func(string) string) []string {
				if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
					return []string{filepath.Join(xdg, "opencode")}
				}
				return []string{filepath.Join(home, ".config", "opencode")}
			},
		},
		{
			ID:         "pi",
			Name:       "Pi",
			InvokeHint: "/skill:nerv <目标>",
			Binaries:   []string{"pi"},
			ConfigPath: func(home string, getenv func(string) string) string {
				base := filepath.Join(home, ".pi", "agent")
				if dir := strings.TrimSpace(getenv("PI_CODING_AGENT_DIR")); dir != "" {
					base = dir
				}
				return filepath.Join(base, "mcp.json")
			},
			EntryFiles: func(home string, getenv func(string) string) []setupEntryFileSpec {
				base := filepath.Join(home, ".pi", "agent")
				if dir := strings.TrimSpace(getenv("PI_CODING_AGENT_DIR")); dir != "" {
					base = dir
				}
				return []setupEntryFileSpec{
					{Path: filepath.Join(base, "skills", "nerv", "SKILL.md"), RemoveEmptyParent: true},
				}
			},
			DetectDirs: func(home string, getenv func(string) string) []string {
				if dir := strings.TrimSpace(getenv("PI_CODING_AGENT_DIR")); dir != "" {
					return []string{dir}
				}
				return []string{filepath.Join(home, ".pi", "agent")}
			},
		},
	}
}

func runSetup(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	env, err := defaultSetupEnv()
	if err != nil {
		return err
	}
	return runSetupWithEnv(ctx, args, env, stdin, stdout, stderr)
}

func runSetupWithEnv(_ context.Context, args []string, env setupEnv, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("nerv-swarm setup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	agentsFlag := fs.String("agents", "", "显式指定要配置的 Agent 列表（逗号分隔，如 claude,codex；支持 all / none）")
	yes := fs.Bool("yes", false, "非交互确认：默认执行全部已检测（或卸载时已配置）的 Agent")
	yesShort := fs.Bool("y", false, "同 --yes")
	selectAll := fs.Bool("all", false, "选中全部支持的 Agent 后端（不限本机是否检测到）")
	uninstall := fs.Bool("uninstall", false, "仅卸载各 Agent 配置中的 nerv-swarm MCP 条目（绝不触碰其他 MCP）")
	dryRun := fs.Bool("dry-run", false, "仅预览待修改文件，不落盘写入")
	binFlag := fs.String("binary", "", "显式指定写入 MCP 配置的 nerv-swarm 绝对路径（默认当前可执行文件）")
	jsonOut := fs.Bool("json", false, "以 JSON 格式输出结果")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	binPath, err := resolveSetupBinaryPath(*binFlag)
	if err != nil {
		return err
	}

	statuses := detectSetupAgents(env)
	nonInteractive := *yes || *yesShort || *selectAll || strings.TrimSpace(*agentsFlag) != "" || *jsonOut

	var selected []setupAgentStatus
	if strings.TrimSpace(*agentsFlag) != "" {
		selected, err = selectAgentsByFlag(statuses, *agentsFlag)
		if err != nil {
			return err
		}
	} else if *selectAll {
		selected = append(selected, statuses...)
	} else if nonInteractive {
		for _, st := range statuses {
			if *uninstall {
				if st.Configured {
					selected = append(selected, st)
				}
			} else if st.Detected {
				selected = append(selected, st)
			}
		}
	} else {
		selected, err = promptSetupSelection(statuses, *uninstall, env.homeDir, stdin, stdout)
		if err != nil {
			return err
		}
	}

	report := setupReport{
		Binary:    binPath,
		Uninstall: *uninstall,
		DryRun:    *dryRun,
	}
	for _, st := range selected {
		report.Selected = append(report.Selected, st.Spec.ID)
		chs, err := applyAgentMCPSetup(st.Spec, env, binPath, *uninstall, *dryRun)
		if err != nil {
			return fmt.Errorf("配置 %s MCP 失败: %w", st.Spec.Name, err)
		}
		report.Changes = append(report.Changes, chs...)
	}

	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	renderSetupSummary(stdout, report, env.homeDir)
	return nil
}

func resolveSetupBinaryPath(explicit string) (string, error) {
	if s := strings.TrimSpace(explicit); s != "" {
		return filepath.Abs(s)
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("无法定位当前 nerv-swarm 可执行文件路径: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		return resolved, nil
	}
	return exe, nil
}

func detectSetupAgents(env setupEnv) []setupAgentStatus {
	specs := allSetupAgentSpecs()
	out := make([]setupAgentStatus, 0, len(specs))
	for _, spec := range specs {
		cfgPath := spec.ConfigPath(env.homeDir, env.getenv)
		st := setupAgentStatus{
			Spec:       spec,
			ConfigPath: cfgPath,
		}
		for _, bin := range spec.Binaries {
			if _, err := env.lookPath(bin); err == nil {
				st.Detected = true
				st.Reason = "CLI " + bin
				break
			}
		}
		if !st.Detected && spec.DetectDirs != nil {
			for _, p := range spec.DetectDirs(env.homeDir, env.getenv) {
				if _, err := os.Stat(p); err == nil {
					st.Detected = true
					st.Reason = "已有配置目录"
					break
				}
			}
		}
		st.Configured = isAgentMCPConfigured(spec, cfgPath)
		if st.Configured && !st.Detected {
			st.Detected = true
			st.Reason = "已配置"
		}
		out = append(out, st)
	}
	return out
}

func isAgentMCPConfigured(spec setupAgentSpec, cfgPath string) bool {
	raw, err := os.ReadFile(cfgPath)
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return false
	}
	if spec.ID == "codex" {
		var doc struct {
			MCPServers map[string]any `toml:"mcp_servers"`
		}
		if _, err := toml.Decode(string(raw), &doc); err != nil {
			return false
		}
		_, okNew := doc.MCPServers[setupCodexMCPServerKey]
		_, okOld := doc.MCPServers[setupMCPServerKey]
		return okNew || okOld
	}
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return false
	}
	containerKey := "mcpServers"
	if spec.ID == "opencode" {
		containerKey = "mcp"
	}
	servers, ok := root[containerKey].(map[string]any)
	if !ok {
		return false
	}
	_, exists := servers[setupMCPServerKey]
	return exists
}

func selectAgentsByFlag(statuses []setupAgentStatus, raw string) ([]setupAgentStatus, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "none" {
		return nil, nil
	}
	if trimmed == "all" {
		out := make([]setupAgentStatus, len(statuses))
		copy(out, statuses)
		return out, nil
	}
	byID := make(map[string]setupAgentStatus, len(statuses))
	for _, st := range statuses {
		byID[st.Spec.ID] = st
	}
	seen := make(map[string]bool)
	var out []setupAgentStatus
	for _, token := range strings.Split(trimmed, ",") {
		id := strings.TrimSpace(token)
		if id == "" {
			continue
		}
		if id == "agy" {
			id = "antigravity"
		}
		st, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("未知的 Agent 标识 %q（支持: claude, codex, antigravity, opencode, pi, all, none）", id)
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, st)
		}
	}
	return out, nil
}

// promptSetupSelection 提供原生方向键交互多选（↑/↓ 移动、Space 勾选/取消、a 全选/全不选、Enter 确认、Esc 跳过）。
func promptSetupSelection(statuses []setupAgentStatus, uninstall bool, homeDir string, stdin io.Reader, stdout io.Writer) ([]setupAgentStatus, error) {
	checked := make([]bool, len(statuses))
	for i, st := range statuses {
		if uninstall {
			checked[i] = st.Configured
		} else {
			checked[i] = st.Detected
		}
	}

	var ttyFile *os.File
	isTTY := false
	if f, ok := stdin.(*os.File); ok {
		restore, enabled := enableRawTTY(f)
		if enabled {
			ttyFile = f
			isTTY = true
			defer restore()
		}
	}

	useColor := isTTY && os.Getenv("NO_COLOR") == ""
	if isTTY {
		fmt.Fprint(stdout, "\x1b[?25l")
		defer fmt.Fprint(stdout, "\x1b[?25h")
	}

	style := newSetupANSIStyle(useColor)
	fmt.Fprintln(stdout)
	if uninstall {
		fmt.Fprintf(stdout, "  %s %s\n", style.cyan("◆"), style.bold("nerv-swarm MCP 卸载"))
		fmt.Fprintf(stdout, "  %s\n", style.dim("选择要移除 nerv-swarm MCP 的 Agent 后端（默认选中已配置项）："))
	} else {
		fmt.Fprintf(stdout, "  %s %s\n", style.cyan("◆"), style.bold("nerv-swarm MCP 配置"))
		fmt.Fprintf(stdout, "  %s\n", style.dim("已自动检测本机 Agent 后端并默认全选，按需取消："))
	}

	cursor := 0
	// 初始光标停在第一个已勾选的选项上，操作更顺手
	for i, c := range checked {
		if c {
			cursor = i
			break
		}
	}

	renderLines := func(final bool) int {
		lines := 0
		writeLine := func(s string) {
			if isTTY {
				fmt.Fprintf(stdout, "\r\x1b[2K%s\n", s)
			} else {
				fmt.Fprintf(stdout, "%s\n", s)
			}
			lines++
		}

		writeLine("")
		selectedCount := 0
		for i, st := range statuses {
			if checked[i] {
				selectedCount++
			}
			pointer := " "
			if !final && i == cursor {
				pointer = style.cyan("❯")
			}
			mark := style.dim("○")
			name := st.Spec.Name
			if checked[i] {
				mark = style.green("●")
			}
			if !final && i == cursor {
				name = style.bold(name)
			}

			tag := "未检测到"
			if st.Detected {
				tag = "已检测到"
			}
			if st.Configured {
				tag += " · 已配置"
			}
			meta := style.dim(fmt.Sprintf("%s · %s", tag, shortenHomePath(st.ConfigPath, homeDir)))
			// 按原始字符宽度补齐，避免 ANSI 转义码破坏列对齐
			pad := 13 - len(st.Spec.Name)
			if pad < 1 {
				pad = 1
			}
			writeLine(fmt.Sprintf("  %s %s %s%s %s", pointer, mark, name, strings.Repeat(" ", pad), meta))
		}
		writeLine("")
		if !final {
			actionLabel := "确认安装"
			if uninstall {
				actionLabel = "确认卸载"
			}
			hint := fmt.Sprintf("  ↑/↓ 移动 · Space 切换 · a 全选/全不选 · Enter %s（已选 %d 项）· Esc 跳过", actionLabel, selectedCount)
			writeLine(style.dim(hint))
		}
		return lines
	}

	drawn := renderLines(false)
	br := bufio.NewReader(stdin)
	for {
		key, err := readChecklistKey(br, ttyFile)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("读取按键输入失败: %w", err)
		}
		switch key {
		case keyUp:
			cursor = (cursor - 1 + len(statuses)) % len(statuses)
		case keyDown:
			cursor = (cursor + 1) % len(statuses)
		case keyToggle:
			checked[cursor] = !checked[cursor]
		case keyToggleAll:
			allChecked := true
			for _, c := range checked {
				if !c {
					allChecked = false
					break
				}
			}
			for i := range checked {
				checked[i] = !allChecked
			}
		case keyConfirm:
			if isTTY && drawn > 0 {
				fmt.Fprintf(stdout, "\x1b[%dA", drawn)
				_ = renderLines(true)
				// 清除原交互提示残留的最后一行
				fmt.Fprint(stdout, "\r\x1b[2K")
			}
			var out []setupAgentStatus
			for i, st := range statuses {
				if checked[i] {
					out = append(out, st)
				}
			}
			return out, nil
		case keyCancel:
			if isTTY && drawn > 0 {
				fmt.Fprintf(stdout, "\x1b[%dA", drawn)
				_ = renderLines(true)
				fmt.Fprint(stdout, "\r\x1b[2K")
			}
			return nil, nil
		default:
			continue
		}

		if isTTY {
			fmt.Fprintf(stdout, "\x1b[%dA", drawn)
			drawn = renderLines(false)
		}
	}

	var out []setupAgentStatus
	for i, st := range statuses {
		if checked[i] {
			out = append(out, st)
		}
	}
	return out, nil
}

type checklistKey int

const (
	keyUnknown checklistKey = iota
	keyUp
	keyDown
	keyToggle
	keyToggleAll
	keyConfirm
	keyCancel
)

func readChecklistKey(br *bufio.Reader, ttyFile *os.File) (checklistKey, error) {
	b, err := br.ReadByte()
	if err != nil {
		return keyUnknown, err
	}
	switch b {
	case 0x03: // Ctrl+C
		return keyCancel, nil
	case '\r', '\n':
		return keyConfirm, nil
	case ' ', 'x', 'X':
		return keyToggle, nil
	case 'a', 'A':
		return keyToggleAll, nil
	case 'k', 'K':
		return keyUp, nil
	case 'j', 'J':
		return keyDown, nil
	case 'q', 'Q':
		return keyCancel, nil
	case 0x1b: // ESC 或方向键转义序列
		if br.Buffered() == 0 && (ttyFile == nil || !hasPendingTTYBytes(ttyFile, 25)) {
			return keyCancel, nil
		}
		b2, err := br.ReadByte()
		if err != nil {
			return keyCancel, nil
		}
		if b2 == '[' || b2 == 'O' {
			b3, err := br.ReadByte()
			if err != nil {
				return keyUnknown, nil
			}
			switch b3 {
			case 'A':
				return keyUp, nil
			case 'B':
				return keyDown, nil
			default:
				// 消费完整 CSI 参数序列直至终结符，避免残余字符泄露为普通按键
				if b2 == '[' && (b3 < 0x40 || b3 > 0x7e) {
					for {
						nb, err := br.ReadByte()
						if err != nil || (nb >= 0x40 && nb <= 0x7e) {
							break
						}
					}
				}
				return keyUnknown, nil
			}
		}
		return keyUnknown, nil
	default:
		return keyUnknown, nil
	}
}

type setupANSIStyle struct {
	enabled bool
}

func newSetupANSIStyle(enabled bool) setupANSIStyle {
	return setupANSIStyle{enabled: enabled}
}

func (s setupANSIStyle) wrap(code, text string) string {
	if !s.enabled {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func (s setupANSIStyle) bold(text string) string  { return s.wrap("1", text) }
func (s setupANSIStyle) dim(text string) string   { return s.wrap("2", text) }
func (s setupANSIStyle) green(text string) string { return s.wrap("32", text) }
func (s setupANSIStyle) cyan(text string) string  { return s.wrap("36", text) }

func applyAgentMCPSetup(spec setupAgentSpec, env setupEnv, binPath string, uninstall, dryRun bool) ([]setupChange, error) {
	cfgPath := spec.ConfigPath(env.homeDir, env.getenv)
	var changes []setupChange

	switch spec.ID {
	case "claude":
		entry := map[string]any{
			"type":    "stdio",
			"command": binPath,
			"args":    []string{setupMCPSubcmd},
		}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)

	case "codex":
		ch, err := applyCodexTOMLFile(spec.ID, cfgPath, binPath, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)

	case "antigravity":
		entry := map[string]any{
			"command": binPath,
			"args":    []string{setupMCPSubcmd},
		}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)
		if spec.ExtraPaths != nil {
			for _, extra := range spec.ExtraPaths(env.homeDir, env.getenv) {
				if _, statErr := os.Stat(extra); statErr == nil {
					ech, err := applyJSONMCPFile(spec.ID, extra, "mcpServers", entry, nil, uninstall, dryRun)
					if err != nil {
						return nil, err
					}
					changes = append(changes, ech)
				}
			}
		}

	case "opencode":
		entry := map[string]any{
			"type":    "local",
			"command": []string{binPath, setupMCPSubcmd},
			"enabled": true,
			"timeout": 600000,
		}
		defaults := map[string]any{"$schema": openCodeSchemaURL}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcp", entry, defaults, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)

	case "pi":
		entry := map[string]any{
			"command": binPath,
			"args":    []string{setupMCPSubcmd},
		}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)

	default:
		return nil, fmt.Errorf("未支持的 Agent: %s", spec.ID)
	}

	// 同步安装 / 卸载各 Agent 的 /nerv 快捷入口命令（单一真源源自 vnext/skills/nerv-core.md）
	if spec.EntryFiles != nil {
		for _, ef := range spec.EntryFiles(env.homeDir, env.getenv) {
			ech, err := applyManagedEntryFile(spec.ID, ef, uninstall, dryRun)
			if err != nil {
				return nil, err
			}
			changes = append(changes, ech)
		}
	}
	return changes, nil
}

func renderSetupSummary(w io.Writer, report setupReport, homeDir string) {
	if len(report.Changes) == 0 {
		if report.Uninstall {
			fmt.Fprintln(w, "未卸载任何 Agent MCP 配置。")
		} else {
			fmt.Fprintln(w, "已跳过 Agent MCP 配置（后续可随时运行 nerv-swarm setup 重新配置）。")
		}
		return
	}
	fmt.Fprintln(w)
	prefix := ""
	if report.DryRun {
		prefix = "[预览] "
	}
	for _, ch := range report.Changes {
		var icon, label string
		switch ch.Action {
		case "create":
			icon, label = "✓", "新建"
		case "update":
			icon, label = "✓", "更新"
		case "unchanged":
			icon, label = "·", "已就绪"
		case "remove":
			icon, label = "✓", "已移除"
		default:
			icon, label = "·", "跳过"
		}
		fmt.Fprintf(w, "  %s %s%-12s %-6s %s\n", icon, prefix, ch.Agent, label, shortenHomePath(ch.Path, homeDir))
	}
	if !report.Uninstall {
		specByID := make(map[string]setupAgentSpec)
		for _, sp := range allSetupAgentSpecs() {
			specByID[sp.ID] = sp
		}
		if len(report.Selected) > 0 {
			fmt.Fprintln(w, "\n在 Agent 对话中直接启动蜂群（重启或新开会话后生效）：")
			for _, id := range report.Selected {
				if sp, ok := specByID[id]; ok && sp.InvokeHint != "" {
					fmt.Fprintf(w, "  %-13s %s\n", sp.Name, sp.InvokeHint)
				}
			}
		}
		fmt.Fprintf(w, "\n其他 MCP 宿主可直接配置 stdio 命令：%s %s\n", report.Binary, setupMCPSubcmd)
	}
}

func shortenHomePath(p, homeDir string) string {
	if homeDir != "" && strings.HasPrefix(p, homeDir+string(filepath.Separator)) {
		return "~" + strings.TrimPrefix(p, homeDir)
	}
	return p
}

// ============================================================================
// JSON MCP 配置无损合并（保留用户已有全部个人 MCP 条目与顶层字段）
// ============================================================================

func applyJSONMCPFile(agentID, cfgPath, containerKey string, entry, newFileDefaults map[string]any, uninstall, dryRun bool) (setupChange, error) {
	orig, exists, perm, err := readSetupFile(cfgPath)
	if err != nil {
		return setupChange{}, err
	}
	if uninstall {
		if !exists {
			return setupChange{Agent: agentID, Action: "noop", Path: cfgPath}, nil
		}
		next, changed, err := removeJSONMCPEntry(orig, containerKey, setupMCPServerKey)
		if err != nil {
			return setupChange{}, err
		}
		if !changed {
			return setupChange{Agent: agentID, Action: "noop", Path: cfgPath}, nil
		}
		if !dryRun {
			if err := atomicWriteSetupFile(cfgPath, next, perm); err != nil {
				return setupChange{}, err
			}
		}
		return setupChange{Agent: agentID, Action: "remove", Path: cfgPath}, nil
	}

	next, changed, err := upsertJSONMCPEntry(orig, exists, containerKey, setupMCPServerKey, entry, newFileDefaults)
	if err != nil {
		return setupChange{}, err
	}
	if exists && !changed {
		return setupChange{Agent: agentID, Action: "unchanged", Path: cfgPath}, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteSetupFile(cfgPath, next, perm); err != nil {
			return setupChange{}, err
		}
	}
	return setupChange{Agent: agentID, Action: action, Path: cfgPath}, nil
}

func upsertJSONMCPEntry(orig []byte, exists bool, containerKey, serverKey string, entry, newFileDefaults map[string]any) ([]byte, bool, error) {
	root := make(map[string]any)
	if exists && len(bytes.TrimSpace(orig)) > 0 {
		if err := json.Unmarshal(orig, &root); err != nil {
			return nil, false, fmt.Errorf("现有 JSON 配置解析失败，拒绝覆盖: %w", err)
		}
	} else {
		for k, v := range newFileDefaults {
			root[k] = v
		}
	}

	var servers map[string]any
	if raw, ok := root[containerKey]; ok && raw != nil {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("字段 %q 不是 JSON 对象，拒绝覆盖", containerKey)
		}
		servers = m
	} else {
		servers = make(map[string]any)
	}
	servers[serverKey] = entry
	root[containerKey] = servers

	next, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, false, err
	}
	next = append(next, '\n')
	if exists && jsonSemanticEqual(orig, next) {
		return orig, false, nil
	}
	return next, true, nil
}

func removeJSONMCPEntry(orig []byte, containerKey, serverKey string) ([]byte, bool, error) {
	if len(bytes.TrimSpace(orig)) == 0 {
		return orig, false, nil
	}
	var root map[string]any
	if err := json.Unmarshal(orig, &root); err != nil {
		return nil, false, fmt.Errorf("现有 JSON 配置解析失败，拒绝卸载修改: %w", err)
	}
	servers, ok := root[containerKey].(map[string]any)
	if !ok {
		return orig, false, nil
	}
	if _, exists := servers[serverKey]; !exists {
		return orig, false, nil
	}
	delete(servers, serverKey)
	next, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, false, err
	}
	next = append(next, '\n')
	return next, true, nil
}

func jsonSemanticEqual(a, b []byte) bool {
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false
	}
	ca, err := json.Marshal(va)
	if err != nil {
		return false
	}
	cb, err := json.Marshal(vb)
	if err != nil {
		return false
	}
	return bytes.Equal(ca, cb)
}

// ============================================================================
// Codex TOML [mcp_servers.nerv_swarm] 手术式无损补丁（完整保留注释与其他段，兼容清理旧键 nerv-swarm）
// ============================================================================

func applyCodexTOMLFile(agentID, cfgPath, binPath string, uninstall, dryRun bool) (setupChange, error) {
	orig, exists, perm, err := readSetupFile(cfgPath)
	if err != nil {
		return setupChange{}, err
	}
	if uninstall {
		if !exists {
			return setupChange{Agent: agentID, Action: "noop", Path: cfgPath}, nil
		}
		next, found, err := removeCodexTOMLSection(orig)
		if err != nil {
			return setupChange{}, err
		}
		if !found {
			return setupChange{Agent: agentID, Action: "noop", Path: cfgPath}, nil
		}
		if !dryRun {
			if err := atomicWriteSetupFile(cfgPath, next, perm); err != nil {
				return setupChange{}, err
			}
		}
		return setupChange{Agent: agentID, Action: "remove", Path: cfgPath}, nil
	}

	next, changed, err := upsertCodexTOMLSection(orig, exists, binPath)
	if err != nil {
		return setupChange{}, err
	}
	if exists && !changed {
		return setupChange{Agent: agentID, Action: "unchanged", Path: cfgPath}, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteSetupFile(cfgPath, next, perm); err != nil {
			return setupChange{}, err
		}
	}
	return setupChange{Agent: agentID, Action: action, Path: cfgPath}, nil
}

func renderCodexTOMLSection(binPath string) string {
	// Codex 按 command 自动推断 stdio，不写 type = "stdio" 避免告警；
	// 键名改用下划线 nerv_swarm 对齐 Codex 规范化命名，启用 --static-tools 静态暴露 9 枚主控工具，
	// tool_timeout_sec = 600 放行 5 分钟零消耗 wait 心跳。
	return fmt.Sprintf("[mcp_servers.%s]\ncommand = %s\nargs = [%s, %s]\ntool_timeout_sec = 600\n",
		setupCodexMCPServerKey,
		strconv.Quote(binPath),
		strconv.Quote(setupMCPSubcmd),
		strconv.Quote(setupMCPStaticToolsArg),
	)
}

func validateTOML(data []byte) error {
	var parsed map[string]any
	_, err := toml.Decode(string(data), &parsed)
	return err
}

func upsertCodexTOMLSection(orig []byte, exists bool, binPath string) ([]byte, bool, error) {
	if exists && len(bytes.TrimSpace(orig)) > 0 {
		if err := validateTOML(orig); err != nil {
			return nil, false, fmt.Errorf("现有 Codex config.toml 语法非法，拒绝覆盖: %w", err)
		}
	}

	block := renderCodexTOMLSection(binPath)
	base := string(orig)
	for _, key := range []string{setupCodexMCPServerKey, setupMCPServerKey} {
		if stripped, ok := stripTOMLSectionsByPrefix(base, "mcp_servers", key); ok {
			base = stripped
		}
	}

	var out strings.Builder
	out.WriteString(base)
	if len(base) > 0 {
		if !strings.HasSuffix(base, "\n") {
			out.WriteByte('\n')
		}
		if !strings.HasSuffix(base, "\n\n") {
			out.WriteByte('\n')
		}
	}
	out.WriteString(block)
	next := []byte(out.String())

	if err := validateTOML(next); err != nil {
		return nil, false, fmt.Errorf("生成 Codex config.toml 校验失败: %w", err)
	}
	if exists && bytes.Equal(orig, next) {
		return orig, false, nil
	}
	return next, true, nil
}

func removeCodexTOMLSection(orig []byte) ([]byte, bool, error) {
	if len(bytes.TrimSpace(orig)) == 0 {
		return orig, false, nil
	}
	if err := validateTOML(orig); err != nil {
		return nil, false, fmt.Errorf("现有 Codex config.toml 语法非法，拒绝卸载修改: %w", err)
	}
	stripped := string(orig)
	found := false
	for _, key := range []string{setupCodexMCPServerKey, setupMCPServerKey} {
		if s, ok := stripTOMLSectionsByPrefix(stripped, "mcp_servers", key); ok {
			stripped = s
			found = true
		}
	}
	if !found {
		return orig, false, nil
	}
	next := []byte(stripped)
	if err := validateTOML(next); err != nil {
		return nil, false, fmt.Errorf("移除 [mcp_servers.%s] 后 TOML 校验失败: %w", setupCodexMCPServerKey, err)
	}
	return next, true, nil
}

func stripTOMLSectionsByPrefix(src, seg0, seg1 string) (string, bool) {
	lines := strings.SplitAfter(src, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	var kept []string
	skipping := false
	found := false
	mlDelim := ""

	for _, line := range lines {
		if mlDelim == "" {
			if headerSegs, isHeader := parseTOMLTableHeader(line); isHeader {
				if len(headerSegs) >= 2 && headerSegs[0] == seg0 && headerSegs[1] == seg1 {
					if !skipping && len(kept) > 0 && strings.TrimSpace(kept[len(kept)-1]) == "" {
						kept = kept[:len(kept)-1]
					}
					skipping = true
					found = true
					continue
				}
				skipping = false
			}
		}
		mlDelim = advanceTOMLMultilineState(line, mlDelim)
		if !skipping {
			kept = append(kept, line)
		}
	}
	if !found {
		return src, false
	}
	return strings.Join(kept, ""), true
}

func parseTOMLTableHeader(line string) ([]string, bool) {
	clean := strings.TrimSpace(stripTOMLInlineComment(strings.TrimSpace(line)))
	if !strings.HasPrefix(clean, "[") {
		return nil, false
	}
	var inner string
	switch {
	case strings.HasPrefix(clean, "[[") && strings.HasSuffix(clean, "]]") && len(clean) > 4:
		inner = strings.TrimSpace(clean[2 : len(clean)-2])
	case strings.HasPrefix(clean, "[") && strings.HasSuffix(clean, "]") && len(clean) > 2:
		inner = strings.TrimSpace(clean[1 : len(clean)-1])
	default:
		return nil, false
	}
	return splitTOMLKeyPath(inner)
}

func stripTOMLInlineComment(s string) string {
	inBasic, inLiteral, escaped := false, false, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inBasic {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inBasic = false
			}
			continue
		}
		if inLiteral {
			if c == '\'' {
				inLiteral = false
			}
			continue
		}
		switch c {
		case '"':
			inBasic = true
		case '\'':
			inLiteral = true
		case '#':
			return s[:i]
		}
	}
	return s
}

func splitTOMLKeyPath(inner string) ([]string, bool) {
	var segs []string
	i := 0
	for i < len(inner) {
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i >= len(inner) {
			return nil, false
		}
		switch inner[i] {
		case '"':
			start := i
			i++
			escaped := false
			for i < len(inner) {
				if escaped {
					escaped = false
					i++
					continue
				}
				if inner[i] == '\\' {
					escaped = true
					i++
					continue
				}
				if inner[i] == '"' {
					break
				}
				i++
			}
			if i >= len(inner) {
				return nil, false
			}
			unq, err := strconv.Unquote(inner[start : i+1])
			if err != nil {
				return nil, false
			}
			segs = append(segs, unq)
			i++
		case '\'':
			i++
			start := i
			for i < len(inner) && inner[i] != '\'' {
				i++
			}
			if i >= len(inner) {
				return nil, false
			}
			segs = append(segs, inner[start:i])
			i++
		default:
			start := i
			for i < len(inner) && inner[i] != '.' && inner[i] != ' ' && inner[i] != '\t' {
				i++
			}
			segs = append(segs, inner[start:i])
		}
		for i < len(inner) && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i < len(inner) {
			if inner[i] != '.' {
				return nil, false
			}
			i++
		}
	}
	return segs, len(segs) > 0
}

func advanceTOMLMultilineState(line, mlDelim string) string {
	for i := 0; i < len(line); {
		if mlDelim != "" {
			if mlDelim == `"""` && line[i] == '\\' && i+1 < len(line) {
				i += 2
				continue
			}
			if strings.HasPrefix(line[i:], mlDelim) {
				mlDelim = ""
				i += 3
				continue
			}
			i++
			continue
		}
		switch {
		case line[i] == '#':
			return ""
		case strings.HasPrefix(line[i:], `"""`):
			mlDelim = `"""`
			i += 3
		case strings.HasPrefix(line[i:], `'''`):
			mlDelim = `'''`
			i += 3
		case line[i] == '"':
			i++
			for i < len(line) {
				if line[i] == '\\' && i+1 < len(line) {
					i += 2
					continue
				}
				if line[i] == '"' {
					i++
					break
				}
				i++
			}
		case line[i] == '\'':
			i++
			for i < len(line) && line[i] != '\'' {
				i++
			}
			if i < len(line) {
				i++
			}
		default:
			i++
		}
	}
	return mlDelim
}

func readSetupFile(path string) ([]byte, bool, os.FileMode, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, 0o600, nil
		}
		return nil, false, 0, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false, 0, err
	}
	return raw, true, info.Mode().Perm(), nil
}

func atomicWriteSetupFile(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".nerv-swarm-setup-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}
