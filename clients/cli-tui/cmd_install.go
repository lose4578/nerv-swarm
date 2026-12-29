package clitui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
	"github.com/nerv-project/nerv/sdk/go/skills"
)

const (
	installMCPServerKey = "nerv"
	installMCPArgStdio  = "mcp-stdio"
	openCodeSchemaURL   = "https://opencode.ai/config.json"
)

var allInstallTargets = []string{"claude", "codex", "antigravity", "opencode", "pi"}

type installChange struct {
	Target string `json:"target"`
	Kind   string `json:"kind"`   // mcp_config | skill | command
	Action string `json:"action"` // create | update | unchanged | delete | noop
	Path   string `json:"path"`
}

type installReport struct {
	Mode    string          `json:"mode"` // install | uninstall
	DryRun  bool            `json:"dry_run"`
	Target  string          `json:"target"`
	Nervd   string          `json:"nervd,omitempty"`
	Nervctl string          `json:"nervctl,omitempty"`
	Home    string          `json:"home"`
	Changes []installChange `json:"changes"`
	Notes   []string        `json:"notes,omitempty"`
}

// runInstall 实现 `nervctl install <claude|codex|antigravity|opencode|pi|all|herdr|tmux|terminal> [--uninstall] [--dry-run] [--nervd <path>] [--nervctl <path>] [--home <dir>]`。
// 原子、无损、可逆地向各家 Coding Agent 写入 MCP/Skill，或向 herdr/tmux 写入原生状态栏与弹窗快捷键。
func (a *App) runInstall(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("install")
	bindGlobalFlags(fs, g, false)
	var uninstall, dryRun bool
	var nervdOverride, nervctlOverride, homeOverride string
	fs.BoolVar(&uninstall, "uninstall", false, "精确卸载 NERV 写入的 MCP/Skill 或终端宿主托管配置")
	fs.BoolVar(&dryRun, "dry-run", false, "仅预览计划变更，不修改磁盘文件")
	fs.StringVar(&nervdOverride, "nervd", "", "显式指定 nervd 可执行文件路径（Agent 目标使用；默认同目录 -> PATH）")
	fs.StringVar(&nervctlOverride, "nervctl", "", "显式指定 nervctl 可执行文件路径（herdr/tmux/terminal 目标使用；默认当前二进制）")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			"install 需要且仅需指定一个目标宿主",
			"用法: nervctl install <claude|codex|antigravity|opencode|pi|all|herdr|tmux|terminal> [--uninstall] [--dry-run] [--nervd <path>] [--nervctl <path>] [--home <dir>]",
			"",
		)
	}

	probe := TermHostProbe{}
	if a.TermProbe != nil {
		probe = *a.TermProbe
	}

	targets, canonicalTarget, err := resolveInstallTargets(pos[0], probe)
	if err != nil {
		return err
	}

	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}
	usingRealHome := strings.TrimSpace(homeOverride) == ""

	needNervd := false
	needNervctl := false
	for _, t := range targets {
		if isTerminalInstallTarget(t) {
			needNervctl = true
		} else {
			needNervd = true
		}
	}

	var nervdPath, nervctlPath string
	if !uninstall {
		if needNervd {
			nervdPath, err = resolveInstallNervdPath(nervdOverride)
			if err != nil {
				return err
			}
		}
		if needNervctl {
			nervctlPath, err = resolveInstallNervctlPath(nervctlOverride)
			if err != nil {
				return err
			}
		}
	}

	mode := "install"
	if uninstall {
		mode = "uninstall"
	}
	report := installReport{
		Mode:    mode,
		DryRun:  dryRun,
		Target:  canonicalTarget,
		Nervd:   nervdPath,
		Nervctl: nervctlPath,
		Home:    homeDir,
	}

	for _, target := range targets {
		var changes []installChange
		var notes []string
		if isTerminalInstallTarget(target) {
			changes, notes, err = executeTerminalInstallTarget(ctx, target, terminalInstallEnv{
				HomeDir:       homeDir,
				UsingRealHome: usingRealHome,
				NervctlPath:   nervctlPath,
				Uninstall:     uninstall,
				DryRun:        dryRun,
				Runner:        a.TermRunner,
				Probe:         probe,
			})
		} else {
			changes, notes, err = executeInstallTarget(target, homeDir, nervdPath, uninstall, dryRun)
		}
		if err != nil {
			return err
		}
		report.Changes = append(report.Changes, changes...)
		report.Notes = append(report.Notes, notes...)
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, report)
	}

	rows := make([][]string, 0, len(report.Changes))
	for _, ch := range report.Changes {
		rows = append(rows, []string{ch.Target, ch.Kind, ch.Action, ch.Path})
	}
	if dryRun {
		fmt.Fprintf(a.IO.Out, "[dry-run] 以下为 %s 计划变更（未写入磁盘）：\n", report.Mode)
	}
	if err := WriteTable(a.IO.Out, []string{"TARGET", "KIND", "ACTION", "PATH"}, rows); err != nil {
		return err
	}
	for _, note := range report.Notes {
		fmt.Fprintf(a.IO.Out, "提示: %s\n", note)
	}
	return nil
}

func resolveInstallTargets(raw string, probe TermHostProbe) ([]string, string, error) {
	t := strings.ToLower(strings.TrimSpace(raw))
	switch t {
	case "all":
		return append([]string(nil), allInstallTargets...), "all", nil
	case "claude", "codex", "antigravity", "opencode", "pi":
		return []string{t}, t, nil
	case "agy":
		return []string{"antigravity"}, "antigravity", nil
	case "herdr", "tmux":
		return []string{t}, t, nil
	case "terminal":
		detected, err := detectTerminalInstallTargets(probe)
		if err != nil {
			return nil, "", err
		}
		return detected, "terminal", nil
	default:
		return nil, "", NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的安装目标: %q", raw),
			"支持: claude | codex | antigravity | opencode | pi | all | herdr | tmux | terminal",
			"",
		)
	}
}

// resolveInstallNervdPath 按 --nervd 显式路径 -> 同目录兄弟二进制 -> PATH 顺序解析 nervd 绝对路径。
func resolveInstallNervdPath(explicit string) (string, error) {
	if raw := strings.TrimSpace(explicit); raw != "" {
		if strings.HasPrefix(raw, "~/") {
			home, err := os.UserHomeDir()
			if err != nil {
				return "", fmt.Errorf("解析用户主目录失败: %w", err)
			}
			raw = filepath.Join(home, raw[2:])
		}
		if strings.ContainsRune(raw, os.PathSeparator) || strings.HasPrefix(raw, ".") {
			abs, err := filepath.Abs(raw)
			if err != nil {
				return "", fmt.Errorf("解析 nervd 绝对路径失败: %w", err)
			}
			info, err := os.Stat(abs)
			if err != nil {
				return "", NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("指定的 nervd 不存在: %s", abs), "请确认 --nervd 路径有效", "")
			}
			if info.IsDir() {
				return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("指定的 --nervd 是目录而非可执行文件: %s", abs), "请指向 nervd 可执行文件", "")
			}
			return abs, nil
		}
		found, err := exec.LookPath(raw)
		if err != nil {
			return "", NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("未在 PATH 中找到指定的 nervd: %q", raw), "请提供完整绝对路径或将 nervd 加入 PATH", "")
		}
		return filepath.Abs(found)
	}

	// 1. 优先探测与当前 nervctl 同目录的兄弟 nervd
	if exe, err := os.Executable(); err == nil {
		sibling := filepath.Join(filepath.Dir(exe), "nervd")
		if info, statErr := os.Stat(sibling); statErr == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			if abs, absErr := filepath.Abs(sibling); absErr == nil {
				return abs, nil
			}
		}
	}

	// 2. 回退查 PATH
	if found, err := exec.LookPath("nervd"); err == nil {
		return filepath.Abs(found)
	}

	return "", NewCLIError(
		ExitPreconditionFailed,
		"precondition_failed",
		"未找到 nervd 可执行文件（已检查同目录与 PATH）",
		"请先构建/安装 nervd，或通过 --nervd <path> 显式指定绝对路径",
		"",
	)
}

func executeInstallTarget(target, homeDir, nervdPath string, uninstall, dryRun bool) ([]installChange, []string, error) {
	var changes []installChange
	var notes []string

	switch target {
	case "claude":
		cfgPath := filepath.Join(homeDir, ".claude.json")
		entry := map[string]any{
			"type":    "stdio",
			"command": nervdPath,
			"args":    []string{installMCPArgStdio},
		}
		ch, err := applyJSONMCPChange(target, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, ch)

		cmdPath := filepath.Join(homeDir, ".claude", "commands", "nerv.md")
		cmdCh, err := applyManagedFileChange(target, "command", cmdPath, renderCoordinatorSkillFile(), uninstall, dryRun, false)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, cmdCh)

		skillChs, err := applySkillBundle(target, filepath.Join(homeDir, ".claude", "skills"), uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, skillChs...)

	case "codex":
		cfgPath := filepath.Join(homeDir, ".codex", "config.toml")
		ch, err := applyCodexTOMLChange(target, cfgPath, nervdPath, uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, ch)

		skillChs, err := applySkillBundle(target, filepath.Join(homeDir, ".codex", "skills"), uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, skillChs...)

	case "antigravity":
		// 按本机 Antigravity 全局发现目录（~/.gemini/config/mcp_config.json 与 ~/.gemini/config/skills/）写入；
		// 若旧版桌面端镜像 ~/.gemini/antigravity/mcp_config.json 已存在，则一并同步维护。
		cfgPath := filepath.Join(homeDir, ".gemini", "config", "mcp_config.json")
		entry := map[string]any{
			"command": nervdPath,
			"args":    []string{installMCPArgStdio},
		}
		ch, err := applyJSONMCPChange(target, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, ch)

		legacyCfgPath := filepath.Join(homeDir, ".gemini", "antigravity", "mcp_config.json")
		if _, statErr := os.Stat(legacyCfgPath); statErr == nil {
			legacyCh, err := applyJSONMCPChange(target, legacyCfgPath, "mcpServers", entry, nil, uninstall, dryRun)
			if err != nil {
				return nil, nil, err
			}
			changes = append(changes, legacyCh)
		}

		skillChs, err := applySkillBundle(target, filepath.Join(homeDir, ".gemini", "config", "skills"), uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, skillChs...)

	case "opencode":
		cfgPath := filepath.Join(homeDir, ".config", "opencode", "opencode.json")
		entry := map[string]any{
			"type":    "local",
			"command": []string{nervdPath, installMCPArgStdio},
			"enabled": true,
		}
		newFileDefaults := map[string]any{
			"$schema": openCodeSchemaURL,
		}
		ch, err := applyJSONMCPChange(target, cfgPath, "mcp", entry, newFileDefaults, uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, ch)

		skillChs, err := applySkillBundle(target, filepath.Join(homeDir, ".config", "opencode", "skills"), uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, skillChs...)

	case "pi":
		cfgPath := filepath.Join(homeDir, ".pi", "agent", "mcp.json")
		entry := map[string]any{
			"command": nervdPath,
			"args":    []string{installMCPArgStdio},
		}
		ch, err := applyJSONMCPChange(target, cfgPath, "mcpServers", entry, nil, uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, ch)

		skillChs, err := applySkillBundle(target, filepath.Join(homeDir, ".pi", "agent", "skills"), uninstall, dryRun)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, skillChs...)

		if !uninstall {
			notes = append(notes, fmt.Sprintf("Pi 技能已安装至 %s，MCP 条目已写入 %s；若使用 pi-mcp-adapter 或 Pi 原生 MCP 请在会话中执行 /reload 生效。", filepath.Join(homeDir, ".pi", "agent", "skills"), cfgPath))
		}

	default:
		return nil, nil, fmt.Errorf("未实现的安装目标: %s", target)
	}

	return changes, notes, nil
}

// renderCoordinatorSkillFile 从 sdk/go/skills 单一真源生成入口 /nerv SKILL.md（仅将 frontmatter name 设为 nerv 以匹配 /nerv 触发名）。
func renderCoordinatorSkillFile() []byte {
	md := skills.CoordinatorSkillMarkdown()
	md = strings.Replace(md, "\nname: nerv-swarm\n", "\nname: nerv\n", 1)
	return []byte(md + "\n")
}

func applySkillBundle(target, skillsRoot string, uninstall, dryRun bool) ([]installChange, error) {
	type skillFileSpec struct {
		dirName string
		content []byte
	}
	subs := skills.AllSubSkills()
	bundle := make([]skillFileSpec, 0, 1+len(subs))
	bundle = append(bundle, skillFileSpec{
		dirName: "nerv",
		content: renderCoordinatorSkillFile(),
	})
	for _, sub := range subs {
		bundle = append(bundle, skillFileSpec{
			dirName: sub.Name,
			content: []byte(sub.Content + "\n"),
		})
	}

	changes := make([]installChange, 0, len(bundle))
	for _, sf := range bundle {
		path := filepath.Join(skillsRoot, sf.dirName, "SKILL.md")
		ch, err := applyManagedFileChange(target, "skill", path, sf.content, uninstall, dryRun, true)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)
	}
	return changes, nil
}

func applyManagedFileChange(target, kind, path string, content []byte, uninstall, dryRun, removeEmptyParent bool) (installChange, error) {
	orig, exists, perm, err := readInstallFile(path)
	if err != nil {
		return installChange{}, err
	}

	if uninstall {
		if !exists {
			return installChange{Target: target, Kind: kind, Action: "noop", Path: path}, nil
		}
		if !dryRun {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return installChange{}, err
			}
			if removeEmptyParent {
				_ = os.Remove(filepath.Dir(path))
			}
		}
		return installChange{Target: target, Kind: kind, Action: "delete", Path: path}, nil
	}

	if exists && bytes.Equal(orig, content) {
		return installChange{Target: target, Kind: kind, Action: "unchanged", Path: path}, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteInstallFile(path, content, perm); err != nil {
			return installChange{}, err
		}
	}
	return installChange{Target: target, Kind: kind, Action: action, Path: path}, nil
}

// ============================================================================
// JSON MCP 配置无损补丁（保留全部无关顶层键与同级 MCP 服务器条目）
// ============================================================================

func applyJSONMCPChange(target, cfgPath, containerKey string, entry map[string]any, newFileDefaults map[string]any, uninstall, dryRun bool) (installChange, error) {
	orig, exists, perm, err := readInstallFile(cfgPath)
	if err != nil {
		return installChange{}, err
	}

	if uninstall {
		if !exists {
			return installChange{Target: target, Kind: "mcp_config", Action: "noop", Path: cfgPath}, nil
		}
		next, changed, err := removeJSONMCPEntry(orig, containerKey, installMCPServerKey)
		if err != nil {
			return installChange{}, err
		}
		if !changed {
			return installChange{Target: target, Kind: "mcp_config", Action: "noop", Path: cfgPath}, nil
		}
		if !dryRun {
			if err := atomicWriteInstallFile(cfgPath, next, perm); err != nil {
				return installChange{}, err
			}
		}
		return installChange{Target: target, Kind: "mcp_config", Action: "update", Path: cfgPath}, nil
	}

	next, changed, err := upsertJSONMCPEntry(orig, exists, containerKey, installMCPServerKey, entry, newFileDefaults)
	if err != nil {
		return installChange{}, err
	}
	if exists && !changed {
		return installChange{Target: target, Kind: "mcp_config", Action: "unchanged", Path: cfgPath}, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteInstallFile(cfgPath, next, perm); err != nil {
			return installChange{}, err
		}
	}
	return installChange{Target: target, Kind: "mcp_config", Action: action, Path: cfgPath}, nil
}

func upsertJSONMCPEntry(orig []byte, exists bool, containerKey, serverKey string, entry map[string]any, newFileDefaults map[string]any) ([]byte, bool, error) {
	root := make(map[string]json.RawMessage)
	if exists && len(bytes.TrimSpace(orig)) > 0 {
		if err := json.Unmarshal(orig, &root); err != nil || root == nil {
			return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标 JSON 配置文件格式非法，拒绝覆盖", "请先修复原配置文件语法", "")
		}
	} else {
		for k, v := range newFileDefaults {
			b, err := json.Marshal(v)
			if err != nil {
				return nil, false, err
			}
			root[k] = b
		}
	}

	container := make(map[string]json.RawMessage)
	if rawContainer, ok := root[containerKey]; ok && len(bytes.TrimSpace(rawContainer)) > 0 && string(bytes.TrimSpace(rawContainer)) != "null" {
		if err := json.Unmarshal(rawContainer, &container); err != nil || container == nil {
			return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("目标配置文件中 %q 不是合法 JSON 对象，拒绝覆盖", containerKey), "请先检查原配置结构", "")
		}
	}

	desiredBytes, err := json.Marshal(entry)
	if err != nil {
		return nil, false, err
	}
	if existingRaw, ok := container[serverKey]; ok && jsonSemanticEqual(existingRaw, desiredBytes) {
		return orig, false, nil
	}

	container[serverKey] = desiredBytes
	containerBytes, err := json.Marshal(container)
	if err != nil {
		return nil, false, err
	}
	root[containerKey] = containerBytes

	out, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, false, err
	}
	return append(out, '\n'), true, nil
}

func removeJSONMCPEntry(orig []byte, containerKey, serverKey string) ([]byte, bool, error) {
	if len(bytes.TrimSpace(orig)) == 0 {
		return orig, false, nil
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(orig, &root); err != nil || root == nil {
		return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标 JSON 配置文件格式非法，拒绝卸载修改", "请先修复原配置文件语法", "")
	}
	rawContainer, ok := root[containerKey]
	if !ok || len(bytes.TrimSpace(rawContainer)) == 0 || string(bytes.TrimSpace(rawContainer)) == "null" {
		return orig, false, nil
	}
	var container map[string]json.RawMessage
	if err := json.Unmarshal(rawContainer, &container); err != nil || container == nil {
		return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("目标配置文件中 %q 不是合法 JSON 对象，拒绝卸载修改", containerKey), "", "")
	}
	if _, exists := container[serverKey]; !exists {
		return orig, false, nil
	}

	delete(container, serverKey)
	containerBytes, err := json.Marshal(container)
	if err != nil {
		return nil, false, err
	}
	root[containerKey] = containerBytes

	out, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, false, err
	}
	return append(out, '\n'), true, nil
}

func jsonSemanticEqual(a, b []byte) bool {
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return false
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return false
	}
	na, err := json.Marshal(va)
	if err != nil {
		return false
	}
	nb, err := json.Marshal(vb)
	if err != nil {
		return false
	}
	return bytes.Equal(na, nb)
}

// ============================================================================
// Codex TOML [mcp_servers.nerv] 手术式无损补丁（保留全部其他段、注释与排版）
// ============================================================================

func applyCodexTOMLChange(target, cfgPath, nervdPath string, uninstall, dryRun bool) (installChange, error) {
	orig, exists, perm, err := readInstallFile(cfgPath)
	if err != nil {
		return installChange{}, err
	}

	if uninstall {
		if !exists {
			return installChange{Target: target, Kind: "mcp_config", Action: "noop", Path: cfgPath}, nil
		}
		next, found, err := removeCodexTOMLNervSection(orig)
		if err != nil {
			return installChange{}, err
		}
		if !found {
			return installChange{Target: target, Kind: "mcp_config", Action: "noop", Path: cfgPath}, nil
		}
		if !dryRun {
			if err := atomicWriteInstallFile(cfgPath, next, perm); err != nil {
				return installChange{}, err
			}
		}
		return installChange{Target: target, Kind: "mcp_config", Action: "update", Path: cfgPath}, nil
	}

	next, changed, err := upsertCodexTOMLNervSection(orig, exists, nervdPath)
	if err != nil {
		return installChange{}, err
	}
	if exists && !changed {
		return installChange{Target: target, Kind: "mcp_config", Action: "unchanged", Path: cfgPath}, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteInstallFile(cfgPath, next, perm); err != nil {
			return installChange{}, err
		}
	}
	return installChange{Target: target, Kind: "mcp_config", Action: action, Path: cfgPath}, nil
}

func renderCodexNervTOMLSection(nervdPath string) string {
	// Codex 会依据 command 自动推断 stdio 传输，写入 type = "stdio" 会触发 unrecognized configuration setting 告警。
	return fmt.Sprintf("[mcp_servers.nerv]\ncommand = %s\nargs = [%s]\n",
		strconv.Quote(nervdPath),
		strconv.Quote(installMCPArgStdio),
	)
}

func validateTOMLSyntax(data []byte) error {
	var parsed map[string]any
	if _, err := toml.Decode(string(data), &parsed); err != nil {
		return err
	}
	return nil
}

func upsertCodexTOMLNervSection(orig []byte, exists bool, nervdPath string) ([]byte, bool, error) {
	if exists && len(bytes.TrimSpace(orig)) > 0 {
		if err := validateTOMLSyntax(orig); err != nil {
			return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("现有 Codex config.toml 语法非法，拒绝覆盖: %v", err), "请先修复 ~/.codex/config.toml 语法", "")
		}
	}

	block := renderCodexNervTOMLSection(nervdPath)
	base, found := stripTOMLSectionsByPrefix(string(orig), "mcp_servers", "nerv")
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

	if err := validateTOMLSyntax(next); err != nil {
		return nil, false, fmt.Errorf("生成 Codex config.toml 校验失败: %w", err)
	}
	if exists && bytes.Equal(orig, next) {
		return orig, false, nil
	}
	return next, true, nil
}

func removeCodexTOMLNervSection(orig []byte) ([]byte, bool, error) {
	if len(bytes.TrimSpace(orig)) == 0 {
		return orig, false, nil
	}
	if err := validateTOMLSyntax(orig); err != nil {
		return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("现有 Codex config.toml 语法非法，拒绝卸载修改: %v", err), "请先修复 ~/.codex/config.toml 语法", "")
	}
	stripped, found := stripTOMLSectionsByPrefix(string(orig), "mcp_servers", "nerv")
	if !found {
		return orig, false, nil
	}
	next := []byte(stripped)
	if err := validateTOMLSyntax(next); err != nil {
		return nil, false, fmt.Errorf("移除 [mcp_servers.nerv] 后 TOML 校验失败: %w", err)
	}
	return next, true, nil
}

// stripTOMLSectionsByPrefix 按行扫描 TOML（感知多行字符串），精确移除 [prefix...] 及其子表，完整保留其余内容与注释。
func stripTOMLSectionsByPrefix(src string, seg0, seg1 string) (string, bool) {
	lines := strings.SplitAfter(src, "\n")
	// SplitAfter 对尾部空串会产生末尾 ""，去掉便于索引处理
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	var kept []string
	skipping := false
	found := false
	mlDelim := "" // `"""` 或 `'''`

	for _, line := range lines {
		if mlDelim == "" {
			if headerSegs, isHeader := parseTOMLTableHeader(line); isHeader {
				if len(headerSegs) >= 2 && headerSegs[0] == seg0 && headerSegs[1] == seg1 {
					// 若紧挨前一行是我们追加的分隔空行，一并回收避免卸载残留多余空行（仅在刚进入跳过态时执行一次）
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
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "[") {
		return nil, false
	}
	// 去掉行尾注释（跳过引号内部）
	clean := stripTOMLInlineComment(trimmed)
	clean = strings.TrimSpace(clean)

	inner := ""
	switch {
	case strings.HasPrefix(clean, "[[") && strings.HasSuffix(clean, "]]") && len(clean) > 4:
		inner = strings.TrimSpace(clean[2 : len(clean)-2])
	case strings.HasPrefix(clean, "[") && strings.HasSuffix(clean, "]") && len(clean) > 2:
		inner = strings.TrimSpace(clean[1 : len(clean)-1])
	default:
		return nil, false
	}
	segs, ok := splitTOMLKeyPath(inner)
	if !ok || len(segs) == 0 {
		return nil, false
	}
	return segs, true
}

func stripTOMLInlineComment(s string) string {
	inBasic := false
	inLiteral := false
	escaped := false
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
	n := len(inner)
	for i < n {
		for i < n && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i >= n {
			break
		}
		switch inner[i] {
		case '"':
			j := i + 1
			for j < n {
				if inner[j] == '\\' {
					j += 2
					continue
				}
				if inner[j] == '"' {
					break
				}
				j++
			}
			if j >= n {
				return nil, false
			}
			u, err := strconv.Unquote(inner[i : j+1])
			if err != nil {
				return nil, false
			}
			segs = append(segs, u)
			i = j + 1
		case '\'':
			j := i + 1
			for j < n && inner[j] != '\'' {
				j++
			}
			if j >= n {
				return nil, false
			}
			segs = append(segs, inner[i+1:j])
			i = j + 1
		default:
			j := i
			for j < n && inner[j] != '.' && inner[j] != ' ' && inner[j] != '\t' {
				j++
			}
			if j == i {
				return nil, false
			}
			segs = append(segs, inner[i:j])
			i = j
		}
		for i < n && (inner[i] == ' ' || inner[i] == '\t') {
			i++
		}
		if i < n {
			if inner[i] != '.' {
				return nil, false
			}
			i++
		}
	}
	return segs, true
}

func advanceTOMLMultilineState(line, mlDelim string) string {
	i := 0
	n := len(line)
	inBasic := false
	inLiteral := false
	for i < n {
		if mlDelim != "" {
			if mlDelim == `"""` && line[i] == '\\' {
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
		if inBasic {
			if line[i] == '\\' {
				i += 2
				continue
			}
			if line[i] == '"' {
				inBasic = false
			}
			i++
			continue
		}
		if inLiteral {
			if line[i] == '\'' {
				inLiteral = false
			}
			i++
			continue
		}
		if line[i] == '#' {
			break
		}
		if strings.HasPrefix(line[i:], `"""`) {
			mlDelim = `"""`
			i += 3
			continue
		}
		if strings.HasPrefix(line[i:], `'''`) {
			mlDelim = `'''`
			i += 3
			continue
		}
		if line[i] == '"' {
			inBasic = true
		} else if line[i] == '\'' {
			inLiteral = true
		}
		i++
	}
	return mlDelim
}

func readInstallFile(path string) ([]byte, bool, os.FileMode, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, 0o644, nil
	}
	if err != nil {
		return nil, false, 0, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, 0, err
	}
	return b, true, info.Mode().Perm(), nil
}

func atomicWriteInstallFile(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(targetPath)+".nerv-install.tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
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
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	success = true
	return nil
}
