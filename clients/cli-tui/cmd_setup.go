package clitui

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

type setupReport struct {
	Mode            string          `json:"mode"` // setup | uninstall
	DryRun          bool            `json:"dry_run"`
	Home            string          `json:"home"`
	Nervd           string          `json:"nervd,omitempty"`
	Nervctl         string          `json:"nervctl,omitempty"`
	DetectedTargets []string        `json:"detected_targets"`
	TerminalTargets []string        `json:"terminal_targets,omitempty"`
	AgentTargets    []string        `json:"agent_targets,omitempty"`
	HooksCleaned    []string        `json:"hooks_cleaned,omitempty"`
	WithSubskills   bool            `json:"with_subskills"`
	TouchedFiles    int             `json:"touched_files"`
	ManagedFiles    int             `json:"managed_files"`
	Changes         []installChange `json:"changes"`
	Notes           []string        `json:"notes,omitempty"`
	NextSteps       []string        `json:"next_steps,omitempty"`
}

type setupPlan struct {
	Uninstall       bool
	WithSubskills   bool
	HomeDir         string
	UsingRealHome   bool
	NervdPath       string
	NervctlPath     string
	TerminalTargets []string
	AgentTargets    []string
	HookHarnesses   []string
	Probe           TermHostProbe
}

// runSetup 实现 `nervctl setup`：智能探测本机真实已安装的终端复用器与 Agent CLI，
// 统一完成 Agent MCP/精简入口配置、终端宿主集成（herdr 优先 / tmux 次之）以及卸载时的托管 Hook 零残留清理。
func (a *App) runSetup(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("setup")
	bindGlobalFlags(fs, g, false)
	var (
		dryRun          bool
		yes             bool
		uninstall       bool
		withSubskills   bool
		targetListRaw   string
		homeOverride    string
		nervdOverride   string
		nervctlOverride string
	)
	fs.BoolVar(&dryRun, "dry-run", false, "仅预览计划变更清单，不修改磁盘文件")
	fs.BoolVar(&yes, "yes", false, "跳过交互确认直接应用")
	fs.BoolVar(&yes, "y", false, "跳过交互确认直接应用（--yes 简写）")
	fs.BoolVar(&uninstall, "uninstall", false, "一键干净卸载全部 NERV 托管配置（含 Agent、终端与托管 Hook）")
	fs.StringVar(&targetListRaw, "target", "", "可选显式筛选目标列表（逗号分隔，如 codex,herdr；默认自动探测本机已安装工具）")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	fs.BoolVar(&withSubskills, "with-subskills", false, "离线导出 5 份 L4 按需子 Skill 到磁盘（默认关闭，推荐由 nerv_skill 按需加载）")
	fs.StringVar(&nervdOverride, "nervd", "", "显式指定 nervd 可执行文件路径（默认同目录 -> PATH）")
	fs.StringVar(&nervctlOverride, "nervctl", "", "显式指定 nervctl 可执行文件路径（默认当前二进制 -> PATH）")

	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("setup 不接受位置参数: %s", strings.Join(pos, " ")),
			"用法: nervctl setup [--dry-run] [--yes|-y] [--uninstall] [--target codex,herdr] [--home <dir>] [--with-subskills]",
			"",
		)
	}

	probe := TermHostProbe{}
	if a.TermProbe != nil {
		probe = *a.TermProbe
	}

	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}
	usingRealHome := strings.TrimSpace(homeOverride) == ""

	var terminalTargets, agentTargets, hookHarnesses []string
	if strings.TrimSpace(targetListRaw) != "" {
		terminalTargets, agentTargets, hookHarnesses, err = parseSetupTargetList(targetListRaw, probe)
		if err != nil {
			return err
		}
	} else if uninstall {
		terminalTargets = detectManagedTerminalsForUninstall(homeDir, usingRealHome, probe)
		agentTargets = detectManagedAgentsForUninstall(homeDir)
		hookHarnesses = append([]string(nil), allHookHarnesses...)
	} else {
		terminalTargets = detectSetupTerminalTargets(probe)
		agentTargets = detectSetupAgentTargets(homeDir, probe)
		if len(terminalTargets) == 0 && len(agentTargets) == 0 {
			return NewCLIError(
				ExitPreconditionFailed,
				"no_targets_detected",
				"未在本机探测到已安装的终端复用器（herdr/tmux）或 Agent CLI（claude/codex/antigravity/opencode/pi）",
				"请先安装目标工具，或使用 --target <list> 显式指定（例如 nervctl setup --target codex,herdr）",
				"",
			)
		}
	}

	var nervdPath, nervctlPath string
	if !uninstall {
		if len(agentTargets) > 0 {
			nervdPath, err = resolveInstallNervdPath(nervdOverride)
			if err != nil {
				return err
			}
		}
		if len(terminalTargets) > 0 {
			nervctlPath, err = resolveInstallNervctlPath(nervctlOverride)
			if err != nil {
				return err
			}
		}
	}

	plan := setupPlan{
		Uninstall:       uninstall,
		WithSubskills:   withSubskills,
		HomeDir:         homeDir,
		UsingRealHome:   usingRealHome,
		NervdPath:       nervdPath,
		NervctlPath:     nervctlPath,
		TerminalTargets: terminalTargets,
		AgentTargets:    agentTargets,
		HookHarnesses:   hookHarnesses,
		Probe:           probe,
	}

	format := ResolveFormat(*g, a.IO)

	// 1. 仅预览模式
	if dryRun {
		report, err := a.executeSetupPlan(ctx, plan, true)
		if err != nil {
			return err
		}
		return a.renderSetupOutput(format, report)
	}

	// 2. 交互式 TTY 且未传 --yes / --json 时，先展示精简预览清单并确认后再落盘
	if format != FormatJSON && !yes && isInteractiveTTY(a.IO) {
		preview, err := a.executeSetupPlan(ctx, plan, true)
		if err != nil {
			return err
		}
		if preview.TouchedFiles == 0 {
			return a.renderSetupOutput(format, preview)
		}
		if err := a.renderSetupPreviewPrompt(preview); err != nil {
			return err
		}
		ok, err := readSetupConfirmation(a.IO.In)
		if err != nil {
			return err
		}
		if !ok {
			fmt.Fprintln(a.IO.Out, "已取消，未修改任何文件。")
			return nil
		}
	}

	// 3. 执行实际变更
	report, err := a.executeSetupPlan(ctx, plan, false)
	if err != nil {
		return err
	}
	return a.renderSetupOutput(format, report)
}

func (a *App) executeSetupPlan(ctx context.Context, plan setupPlan, dryRun bool) (setupReport, error) {
	mode := "setup"
	if plan.Uninstall {
		mode = "uninstall"
	}
	report := setupReport{
		Mode:            mode,
		DryRun:          dryRun,
		Home:            plan.HomeDir,
		Nervd:           plan.NervdPath,
		Nervctl:         plan.NervctlPath,
		DetectedTargets: []string{},
		WithSubskills:   plan.WithSubskills,
		Changes:         []installChange{},
	}

	if plan.Uninstall {
		// 卸载阶段必须先清理托管 Hook 再剥离 MCP 段（codex/opencode 共用同一配置文件），确保零残留且互不干扰。
		for _, harness := range plan.HookHarnesses {
			ch, cleaned, err := cleanupManagedHookForSetup(plan.HomeDir, harness, dryRun)
			if err != nil {
				return setupReport{}, err
			}
			if cleaned {
				report.HooksCleaned = append(report.HooksCleaned, harness)
				report.Changes = append(report.Changes, ch)
			}
		}

		for _, target := range plan.TerminalTargets {
			changes, notes, err := executeTerminalInstallTarget(ctx, target, terminalInstallEnv{
				HomeDir:       plan.HomeDir,
				UsingRealHome: plan.UsingRealHome,
				NervctlPath:   plan.NervctlPath,
				Uninstall:     true,
				DryRun:        dryRun,
				Runner:        a.TermRunner,
				Probe:         plan.Probe,
			})
			if err != nil {
				return setupReport{}, err
			}
			effective := filterEffectiveChanges(changes)
			if len(effective) > 0 {
				report.TerminalTargets = append(report.TerminalTargets, target)
				report.Changes = append(report.Changes, effective...)
				report.Notes = append(report.Notes, notes...)
			}
		}

		for _, target := range plan.AgentTargets {
			changes, notes, err := executeInstallTarget(target, plan.HomeDir, "", true, dryRun, false)
			if err != nil {
				return setupReport{}, err
			}
			effective := filterEffectiveChanges(changes)
			if len(effective) > 0 {
				report.AgentTargets = append(report.AgentTargets, target)
				report.Changes = append(report.Changes, effective...)
				report.Notes = append(report.Notes, notes...)
			}
		}
	} else {
		report.TerminalTargets = append([]string(nil), plan.TerminalTargets...)
		report.AgentTargets = append([]string(nil), plan.AgentTargets...)

		for _, target := range plan.TerminalTargets {
			changes, notes, err := executeTerminalInstallTarget(ctx, target, terminalInstallEnv{
				HomeDir:       plan.HomeDir,
				UsingRealHome: plan.UsingRealHome,
				NervctlPath:   plan.NervctlPath,
				Uninstall:     false,
				DryRun:        dryRun,
				Runner:        a.TermRunner,
				Probe:         plan.Probe,
			})
			if err != nil {
				return setupReport{}, err
			}
			report.Changes = append(report.Changes, changes...)
			report.Notes = append(report.Notes, notes...)
		}

		for _, target := range plan.AgentTargets {
			changes, notes, err := executeInstallTarget(target, plan.HomeDir, plan.NervdPath, false, dryRun, plan.WithSubskills)
			if err != nil {
				return setupReport{}, err
			}
			report.Changes = append(report.Changes, changes...)
			report.Notes = append(report.Notes, notes...)
		}

		report.NextSteps = []string{
			"① 在 Agent 对话里直接干活",
			"② 按 Alt+N 或敲 nervctl 打开控制台",
		}
	}

	report.DetectedTargets = append(append([]string(nil), report.TerminalTargets...), report.AgentTargets...)
	report.TouchedFiles, report.ManagedFiles = countReportFiles(report.Changes)
	return report, nil
}

func (a *App) renderSetupPreviewPrompt(preview setupReport) error {
	actionLabel := "安装/同步"
	if preview.Mode == "uninstall" {
		actionLabel = "卸载清理"
	}
	fmt.Fprintf(a.IO.Out, "即将执行 NERV %s（计划变更 %d 个文件）：\n", actionLabel, preview.TouchedFiles)
	rows := make([][]string, 0, len(preview.Changes))
	for _, ch := range preview.Changes {
		if ch.Action == "noop" || ch.Action == "unchanged" {
			continue
		}
		rows = append(rows, []string{ch.Target, ch.Kind, ch.Action, ch.Path})
	}
	if err := WriteTable(a.IO.Out, []string{"TARGET", "KIND", "ACTION", "PATH"}, rows); err != nil {
		return err
	}
	fmt.Fprint(a.IO.Out, "确认应用以上变更？[Y/n] ")
	return nil
}

func (a *App) renderSetupOutput(format OutputFormat, report setupReport) error {
	if format == FormatJSON {
		return WriteJSON(a.IO.Out, report)
	}

	if report.Mode == "uninstall" && len(report.Changes) == 0 {
		fmt.Fprintln(a.IO.Out, "未发现需要卸载的 NERV 托管配置。")
		return nil
	}

	header := "NERV 一键环境配置完成"
	if report.Mode == "uninstall" {
		header = "NERV 托管配置卸载完成"
	}
	if report.DryRun {
		header = "[dry-run 预览] " + header + "（未写入磁盘）"
	}
	fmt.Fprintln(a.IO.Out, header)

	summaryPairs := make([][2]string, 0, 4)
	if len(report.TerminalTargets) > 0 {
		label := "已配置终端"
		if report.Mode == "uninstall" {
			label = "已卸载终端"
		}
		summaryPairs = append(summaryPairs, [2]string{label, strings.Join(report.TerminalTargets, ", ")})
	}
	if len(report.AgentTargets) > 0 {
		label := "已配置 Agent"
		if report.Mode == "uninstall" {
			label = "已卸载 Agent"
		}
		summaryPairs = append(summaryPairs, [2]string{label, strings.Join(report.AgentTargets, ", ")})
	}
	if len(report.HooksCleaned) > 0 {
		summaryPairs = append(summaryPairs, [2]string{"已清理 Hook", strings.Join(report.HooksCleaned, ", ")})
	}
	summaryPairs = append(summaryPairs, [2]string{"触碰文件数", formatTouchedFilesSummary(report.Changes, report.TouchedFiles, report.ManagedFiles)})

	if err := WriteKV(a.IO.Out, summaryPairs); err != nil {
		return err
	}

	if len(report.Changes) > 0 {
		fmt.Fprintln(a.IO.Out)
		rows := make([][]string, 0, len(report.Changes))
		for _, ch := range report.Changes {
			rows = append(rows, []string{ch.Target, ch.Kind, ch.Action, ch.Path})
		}
		if err := WriteTable(a.IO.Out, []string{"TARGET", "KIND", "ACTION", "PATH"}, rows); err != nil {
			return err
		}
	}

	for _, note := range report.Notes {
		fmt.Fprintf(a.IO.Out, "提示: %s\n", note)
	}

	if len(report.NextSteps) > 0 {
		fmt.Fprintln(a.IO.Out, "\n下一步只需记住 2 件事：")
		for _, step := range report.NextSteps {
			fmt.Fprintf(a.IO.Out, "  %s\n", step)
		}
	}
	return nil
}

func formatTouchedFilesSummary(changes []installChange, touched, managed int) string {
	var created, updated, deleted, unchanged int
	for _, ch := range changes {
		switch ch.Action {
		case "create":
			created++
		case "update":
			updated++
		case "delete":
			deleted++
		case "unchanged":
			unchanged++
		}
	}
	if touched == 0 {
		return fmt.Sprintf("0 个（%d 个托管文件已是最新）", managed)
	}
	var parts []string
	if created > 0 {
		parts = append(parts, fmt.Sprintf("新建 %d", created))
	}
	if updated > 0 {
		parts = append(parts, fmt.Sprintf("更新 %d", updated))
	}
	if deleted > 0 {
		parts = append(parts, fmt.Sprintf("清理/删除 %d", deleted))
	}
	if unchanged > 0 {
		parts = append(parts, fmt.Sprintf("未变 %d", unchanged))
	}
	return fmt.Sprintf("%d 个（%s）", touched, strings.Join(parts, "、"))
}

func countReportFiles(changes []installChange) (touched int, managed int) {
	touchedSet := make(map[string]struct{})
	managedSet := make(map[string]struct{})
	for _, ch := range changes {
		if ch.Action == "noop" {
			continue
		}
		managedSet[ch.Path] = struct{}{}
		if ch.Action == "create" || ch.Action == "update" || ch.Action == "delete" {
			touchedSet[ch.Path] = struct{}{}
		}
	}
	return len(touchedSet), len(managedSet)
}

func filterEffectiveChanges(changes []installChange) []installChange {
	var out []installChange
	for _, ch := range changes {
		if ch.Action != "noop" {
			out = append(out, ch)
		}
	}
	return out
}

func readSetupConfirmation(r io.Reader) (bool, error) {
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	// 纯 EOF 且未输入任何字符（如 Ctrl-D）按取消处理，防止误写磁盘
	if errors.Is(err, io.EOF) && len(line) == 0 {
		return false, nil
	}
	ans := strings.ToLower(strings.TrimSpace(line))
	return ans == "" || ans == "y" || ans == "yes", nil
}

// ============================================================================
// 智能本机环境探测（只配置真实已安装的目标，绝不给未装 Agent 乱建目录）
// ============================================================================

// detectSetupTerminalTargets 按 herdr 优先、tmux 次之探测 PATH 中真实已安装的终端复用器。
func detectSetupTerminalTargets(probe TermHostProbe) []string {
	var targets []string
	if hasBinary(probe, "herdr") {
		targets = append(targets, "herdr")
	}
	if hasBinary(probe, "tmux") {
		targets = append(targets, "tmux")
	}
	return targets
}

// detectSetupAgentTargets 探测本机 PATH 或 homeDir 已知目录中真实存在的 Agent CLI。
func detectSetupAgentTargets(homeDir string, probe TermHostProbe) []string {
	var targets []string
	if hasBinary(probe, "claude") || pathExists(probe, filepath.Join(homeDir, ".claude.json")) || dirExists(probe, filepath.Join(homeDir, ".claude")) {
		targets = append(targets, "claude")
	}
	if hasBinary(probe, "codex") || dirExists(probe, filepath.Join(homeDir, ".codex")) {
		targets = append(targets, "codex")
	}
	if hasBinary(probe, "agy") || hasBinary(probe, "antigravity") || dirExists(probe, filepath.Join(homeDir, ".gemini", "antigravity")) || pathExists(probe, filepath.Join(homeDir, ".gemini", "config", "mcp_config.json")) {
		targets = append(targets, "antigravity")
	}
	if hasBinary(probe, "opencode") || dirExists(probe, filepath.Join(homeDir, ".config", "opencode")) {
		targets = append(targets, "opencode")
	}
	if hasBinary(probe, "pi") || dirExists(probe, filepath.Join(homeDir, ".pi", "agent")) {
		targets = append(targets, "pi")
	}
	return targets
}

func detectManagedTerminalsForUninstall(homeDir string, usingRealHome bool, probe TermHostProbe) []string {
	var targets []string
	herdrCfg := resolveHerdrConfigPath(homeDir, usingRealHome, probe)
	herdrPlugin := filepath.Join(homeDir, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")
	if fileExists(herdrPlugin) || fileContains(herdrCfg, herdrManagedMarker) {
		targets = append(targets, "herdr")
	}
	tmuxCfg := filepath.Join(homeDir, ".tmux.conf")
	if fileContains(tmuxCfg, tmuxFenceStart) {
		targets = append(targets, "tmux")
	}
	return targets
}

func detectManagedAgentsForUninstall(homeDir string) []string {
	var targets []string
	if anyPathExists(
		filepath.Join(homeDir, ".claude.json"),
		filepath.Join(homeDir, ".claude", "commands", "nerv.md"),
		filepath.Join(homeDir, ".claude", "skills"),
	) {
		targets = append(targets, "claude")
	}
	if anyPathExists(
		filepath.Join(homeDir, ".codex", "config.toml"),
		filepath.Join(homeDir, ".codex", "skills"),
	) {
		targets = append(targets, "codex")
	}
	if anyPathExists(
		filepath.Join(homeDir, ".gemini", "config", "mcp_config.json"),
		filepath.Join(homeDir, ".gemini", "antigravity", "mcp_config.json"),
		filepath.Join(homeDir, ".gemini", "config", "skills"),
	) {
		targets = append(targets, "antigravity")
	}
	if anyPathExists(
		filepath.Join(homeDir, ".config", "opencode", "opencode.json"),
		filepath.Join(homeDir, ".config", "opencode", "skills"),
	) {
		targets = append(targets, "opencode")
	}
	if anyPathExists(
		filepath.Join(homeDir, ".pi", "agent", "mcp.json"),
		filepath.Join(homeDir, ".pi", "agent", "skills"),
	) {
		targets = append(targets, "pi")
	}
	return targets
}

func parseSetupTargetList(raw string, probe TermHostProbe) (terminals []string, agents []string, hooks []string, err error) {
	seenTerm := make(map[string]bool)
	seenAgent := make(map[string]bool)
	seenHook := make(map[string]bool)

	addTerm := func(t string) {
		if !seenTerm[t] {
			seenTerm[t] = true
			terminals = append(terminals, t)
		}
	}
	addAgent := func(t string) {
		if !seenAgent[t] {
			seenAgent[t] = true
			agents = append(agents, t)
		}
		if _, ok := supportedHookTargets[t]; ok && !seenHook[t] {
			seenHook[t] = true
			hooks = append(hooks, t)
		}
	}

	parts := strings.Split(raw, ",")
	for _, p := range parts {
		tok := strings.ToLower(strings.TrimSpace(p))
		if tok == "" {
			return nil, nil, nil, NewCLIError(
				ExitInvalidArgument,
				"invalid_argument",
				fmt.Sprintf("非法 --target 列表: %q", raw),
				"请使用逗号分隔的有效目标，如 --target codex,herdr",
				"",
			)
		}
		switch tok {
		case "herdr", "tmux":
			addTerm(tok)
		case "terminal":
			detected, dErr := detectTerminalInstallTargets(probe)
			if dErr != nil {
				return nil, nil, nil, dErr
			}
			for _, dt := range detected {
				addTerm(dt)
			}
		case "all":
			for _, a := range allInstallTargets {
				addAgent(a)
			}
		case "claude", "codex", "antigravity", "opencode", "pi":
			addAgent(tok)
		case "agy":
			addAgent("antigravity")
		default:
			return nil, nil, nil, NewCLIError(
				ExitInvalidArgument,
				"invalid_argument",
				fmt.Sprintf("不支持的 --target 目标: %q", tok),
				"支持: claude | codex | antigravity | agy | opencode | pi | all | herdr | tmux | terminal",
				"",
			)
		}
	}
	return terminals, agents, hooks, nil
}

func hasBinary(probe TermHostProbe, name string) bool {
	bin, err := probe.lookPath(name)
	return err == nil && strings.TrimSpace(bin) != ""
}

func pathExists(probe TermHostProbe, path string) bool {
	_, err := probe.stat(path)
	return err == nil
}

func dirExists(probe TermHostProbe, path string) bool {
	info, err := probe.stat(path)
	return err == nil && info.IsDir()
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func anyPathExists(paths ...string) bool {
	for _, p := range paths {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	return false
}

func fileContains(path, substr string) bool {
	b, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return strings.Contains(string(b), substr)
}
