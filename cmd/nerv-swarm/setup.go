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
	setupMCPServerKey = "nerv-swarm"
	setupMCPSubcmd    = "mcp"
	openCodeSchemaURL = "https://opencode.ai/config.json"
)

// setupAgentSpec 描述单个可配置 MCP 的 Agent 后端定义。
type setupAgentSpec struct {
	ID         string
	Name       string
	Binaries   []string
	ConfigPath func(homeDir string, env func(string) string) string
	ExtraPaths func(homeDir string, env func(string) string) []string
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
			ID:       "claude",
			Name:     "Claude Code",
			Binaries: []string{"claude"},
			ConfigPath: func(home string, _ func(string) string) string {
				return filepath.Join(home, ".claude.json")
			},
			DetectDirs: func(home string, _ func(string) string) []string {
				return []string{filepath.Join(home, ".claude.json"), filepath.Join(home, ".claude")}
			},
		},
		{
			ID:       "codex",
			Name:     "Codex",
			Binaries: []string{"codex"},
			ConfigPath: func(home string, getenv func(string) string) string {
				if dir := strings.TrimSpace(getenv("CODEX_HOME")); dir != "" {
					return filepath.Join(dir, "config.toml")
				}
				return filepath.Join(home, ".codex", "config.toml")
			},
			DetectDirs: func(home string, getenv func(string) string) []string {
				if dir := strings.TrimSpace(getenv("CODEX_HOME")); dir != "" {
					return []string{dir}
				}
				return []string{filepath.Join(home, ".codex")}
			},
		},
		{
			ID:       "antigravity",
			Name:     "Antigravity",
			Binaries: []string{"agy", "antigravity"},
			ConfigPath: func(home string, _ func(string) string) string {
				return filepath.Join(home, ".gemini", "config", "mcp_config.json")
			},
			ExtraPaths: func(home string, _ func(string) string) []string {
				// 若旧版桌面端镜像配置已存在，同步维护以防双配置不一致
				return []string{filepath.Join(home, ".gemini", "antigravity", "mcp_config.json")}
			},
			DetectDirs: func(home string, _ func(string) string) []string {
				return []string{
					filepath.Join(home, ".gemini", "config"),
					filepath.Join(home, ".gemini", "antigravity"),
				}
			},
		},
		{
			ID:       "opencode",
			Name:     "OpenCode",
			Binaries: []string{"opencode"},
			ConfigPath: func(home string, getenv func(string) string) string {
				if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
					return filepath.Join(xdg, "opencode", "opencode.json")
				}
				return filepath.Join(home, ".config", "opencode", "opencode.json")
			},
			DetectDirs: func(home string, getenv func(string) string) []string {
				if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
					return []string{filepath.Join(xdg, "opencode")}
				}
				return []string{filepath.Join(home, ".config", "opencode")}
			},
		},
		{
			ID:       "pi",
			Name:     "Pi",
			Binaries: []string{"pi"},
			ConfigPath: func(home string, getenv func(string) string) string {
				if dir := strings.TrimSpace(getenv("PI_CODING_AGENT_DIR")); dir != "" {
					return filepath.Join(dir, "mcp.json")
				}
				return filepath.Join(home, ".pi", "agent", "mcp.json")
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
		_, ok := doc.MCPServers[setupMCPServerKey]
		return ok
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

// promptSetupSelection 提供零外部依赖的终端多选交互：自动全选已检测 Agent，支持序号取消/勾选与回车确认。
func promptSetupSelection(statuses []setupAgentStatus, uninstall bool, homeDir string, stdin io.Reader, stdout io.Writer) ([]setupAgentStatus, error) {
	checked := make([]bool, len(statuses))
	for i, st := range statuses {
		if uninstall {
			checked[i] = st.Configured
		} else {
			checked[i] = st.Detected
		}
	}

	actionLabel := "安装"
	if uninstall {
		actionLabel = "卸载"
	}

	scanner := bufio.NewScanner(stdin)
	for {
		fmt.Fprintln(stdout)
		if uninstall {
			fmt.Fprintln(stdout, "请选择要卸载 nerv-swarm MCP 的 Agent 后端（默认选中已配置项）：")
		} else {
			fmt.Fprintln(stdout, "本机 Agent 后端检测结果（默认全选已检测项，可输入序号取消或勾选）：")
		}
		fmt.Fprintln(stdout)

		selectedCount := 0
		for i, st := range statuses {
			mark := " "
			if checked[i] {
				mark = "x"
				selectedCount++
			}
			tag := "未检测到"
			if st.Detected {
				tag = "已检测到"
			}
			if st.Configured {
				tag += " · 已配置"
			}
			fmt.Fprintf(stdout, "  [%s] %d. %-13s (%s · %s)\n",
				mark, i+1, st.Spec.Name, tag, shortenHomePath(st.ConfigPath, homeDir))
		}
		fmt.Fprintln(stdout)
		fmt.Fprintf(stdout, "输入序号切换（如 2 或 1 3），[a]全选，[n]全不选，[q]跳过，直接回车确认%s（已选 %d 项）> ", actionLabel, selectedCount)

		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				return nil, fmt.Errorf("读取终端输入失败: %w", err)
			}
			// EOF 时按当前选中项确认（或跳过）
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			break
		}
		lower := strings.ToLower(line)
		switch lower {
		case "q", "quit", "skip", "0":
			return nil, nil
		case "a", "all":
			for i := range checked {
				checked[i] = true
			}
			continue
		case "n", "none":
			for i := range checked {
				checked[i] = false
			}
			continue
		}

		fields := strings.FieldsFunc(line, func(r rune) bool {
			return r == ' ' || r == ',' || r == '，' || r == '\t'
		})
		valid := len(fields) > 0
		var indices []int
		for _, f := range fields {
			n, err := strconv.Atoi(f)
			if err != nil || n < 1 || n > len(statuses) {
				valid = false
				break
			}
			indices = append(indices, n-1)
		}
		if !valid {
			fmt.Fprintf(stdout, "  无效输入 %q，请输入 1-%d 的序号、a/n/q 或直接回车。\n", line, len(statuses))
			continue
		}
		for _, idx := range indices {
			checked[idx] = !checked[idx]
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

func applyAgentMCPSetup(spec setupAgentSpec, env setupEnv, binPath string, uninstall, dryRun bool) ([]setupChange, error) {
	cfgPath := spec.ConfigPath(env.homeDir, env.getenv)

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
		return []setupChange{ch}, nil

	case "codex":
		ch, err := applyCodexTOMLFile(spec.ID, cfgPath, binPath, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		return []setupChange{ch}, nil

	case "antigravity":
		entry := map[string]any{
			"command": binPath,
			"args":    []string{setupMCPSubcmd},
		}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		changes := []setupChange{ch}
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
		return changes, nil

	case "opencode":
		entry := map[string]any{
			"type":    "local",
			"command": []string{binPath, setupMCPSubcmd},
			"enabled": true,
		}
		defaults := map[string]any{"$schema": openCodeSchemaURL}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcp", entry, defaults, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		return []setupChange{ch}, nil

	case "pi":
		entry := map[string]any{
			"command": binPath,
			"args":    []string{setupMCPSubcmd},
		}
		ch, err := applyJSONMCPFile(spec.ID, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, err
		}
		return []setupChange{ch}, nil

	default:
		return nil, fmt.Errorf("未支持的 Agent: %s", spec.ID)
	}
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
		var label string
		switch ch.Action {
		case "create":
			label = "新建"
		case "update":
			label = "更新"
		case "unchanged":
			label = "已就绪"
		case "remove":
			label = "已移除"
		default:
			label = "跳过"
		}
		fmt.Fprintf(w, "  %s%-12s [%s] %s\n", prefix, ch.Agent, label, shortenHomePath(ch.Path, homeDir))
	}
	if !report.Uninstall {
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
// Codex TOML [mcp_servers.nerv-swarm] 手术式无损补丁（完整保留注释与其他段）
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
	// Codex 按 command 自动推断 stdio，不写 type = "stdio" 避免告警；TOML bare key 合法支持连字符。
	return fmt.Sprintf("[mcp_servers.%s]\ncommand = %s\nargs = [%s]\n",
		setupMCPServerKey,
		strconv.Quote(binPath),
		strconv.Quote(setupMCPSubcmd),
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
	base, found := stripTOMLSectionsByPrefix(string(orig), "mcp_servers", setupMCPServerKey)
	if !found {
		base = string(orig)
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
	stripped, found := stripTOMLSectionsByPrefix(string(orig), "mcp_servers", setupMCPServerKey)
	if !found {
		return orig, false, nil
	}
	next := []byte(stripped)
	if err := validateTOML(next); err != nil {
		return nil, false, fmt.Errorf("移除 [mcp_servers.%s] 后 TOML 校验失败: %w", setupMCPServerKey, err)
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
