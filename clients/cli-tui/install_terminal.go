package clitui

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	herdrManagedMarker = "# nerv:managed"
	tmuxFenceStart     = "# >>> nerv managed >>>"
	tmuxFenceEnd       = "# <<< nerv managed <<<"
)

// isTerminalInstallTarget 判断目标是否属于终端宿主集成（herdr / tmux / terminal）。
func isTerminalInstallTarget(target string) bool {
	switch target {
	case "herdr", "tmux", "terminal":
		return true
	default:
		return false
	}
}

// resolveInstallNervctlPath 按 --nervctl 显式路径 -> 当前可执行文件 -> PATH 顺序解析 nervctl 绝对路径。
func resolveInstallNervctlPath(explicit string) (string, error) {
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
				return "", fmt.Errorf("解析 nervctl 绝对路径失败: %w", err)
			}
			info, err := os.Stat(abs)
			if err != nil {
				return "", NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("指定的 nervctl 不存在: %s", abs), "请确认 --nervctl 路径有效", "")
			}
			if info.IsDir() {
				return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("指定的 --nervctl 是目录而非可执行文件: %s", abs), "请指向 nervctl 可执行文件", "")
			}
			return abs, nil
		}
		found, err := exec.LookPath(raw)
		if err != nil {
			return "", NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("未在 PATH 中找到指定的 nervctl: %q", raw), "请提供完整绝对路径或将 nervctl 加入 PATH", "")
		}
		return filepath.Abs(found)
	}

	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		if abs, absErr := filepath.Abs(exe); absErr == nil {
			return abs, nil
		}
	}
	if found, err := exec.LookPath("nervctl"); err == nil && found != "" {
		return filepath.Abs(found)
	}
	return "", NewCLIError(
		ExitPreconditionFailed,
		"precondition_failed",
		"无法定位 nervctl 可执行文件绝对路径",
		"请通过 --nervctl <path> 显式指定绝对路径",
		"",
	)
}

// detectTerminalInstallTargets 按 herdr 优先 -> tmux 次优先探测本机已安装的终端宿主。
func detectTerminalInstallTargets(probe TermHostProbe) ([]string, error) {
	var targets []string
	if bin, err := probe.lookPath("herdr"); err == nil && bin != "" {
		targets = append(targets, "herdr")
	}
	if bin, err := probe.lookPath("tmux"); err == nil && bin != "" {
		targets = append(targets, "tmux")
	}
	if len(targets) == 0 {
		return nil, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			"未在 PATH 中检测到 herdr 或 tmux 终端宿主",
			"请先安装 herdr（推荐）或 tmux，或显式指定 nervctl install herdr / nervctl install tmux",
			"",
		)
	}
	return targets, nil
}

type terminalInstallEnv struct {
	HomeDir       string
	UsingRealHome bool
	NervctlPath   string
	Uninstall     bool
	DryRun        bool
	Runner        TermCommandRunner
	Probe         TermHostProbe
}

func executeTerminalInstallTarget(ctx context.Context, target string, env terminalInstallEnv) ([]installChange, []string, error) {
	switch target {
	case "herdr":
		return executeInstallHerdr(ctx, env)
	case "tmux":
		return executeInstallTmux(ctx, env)
	default:
		return nil, nil, fmt.Errorf("未实现的终端安装目标: %s", target)
	}
}

func resolveHerdrConfigPath(homeDir string, usingRealHome bool, probe TermHostProbe) string {
	if raw := strings.TrimSpace(probe.getenv("HERDR_CONFIG_PATH")); raw != "" {
		// 若通过 --home 覆写了测试目录，仅在 HERDR_CONFIG_PATH 位于该覆写目录内时才采用，防止误改宿主机配置
		if usingRealHome {
			return raw
		}
		cleanHome := filepath.Clean(homeDir) + string(filepath.Separator)
		cleanRaw := filepath.Clean(raw)
		if strings.HasPrefix(cleanRaw, cleanHome) {
			return raw
		}
	}
	return filepath.Join(homeDir, ".config", "herdr", "config.toml")
}

// executeInstallHerdr 无损安装/卸载 herdr config.toml 与用户家目录轻插件清单，真实 $HOME 时先检后写原子落盘并热重载。
func executeInstallHerdr(ctx context.Context, env terminalInstallEnv) ([]installChange, []string, error) {
	cfgPath := resolveHerdrConfigPath(env.HomeDir, env.UsingRealHome, env.Probe)
	pluginDir := filepath.Join(env.HomeDir, ".config", "nerv", "herdr-plugin")
	pluginManifestPath := filepath.Join(pluginDir, "herdr-plugin.toml")

	var changes []installChange
	var notes []string

	var herdrBin string
	var runner TermCommandRunner
	if !env.DryRun && env.UsingRealHome {
		if bin, lookErr := env.Probe.lookPath("herdr"); lookErr == nil && bin != "" {
			herdrBin = bin
			runner = env.Runner
			if runner == nil {
				runner = defaultTermCommandRunner{}
			}
		}
	}

	// 1. 手术式无损补丁 herdr config.toml：真实 $HOME 下先写同目录临时文件并以 HERDR_CONFIG_PATH=<tmp> 校验，通过后再原子替换。
	var validateCfg func(tmpPath string) error
	if herdrBin != "" {
		validateCfg = func(tmpPath string) error {
			checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := runHerdrConfigCheck(checkCtx, runner, herdrBin, tmpPath); err != nil {
				return NewCLIError(
					ExitPreconditionFailed,
					"herdr_config_invalid",
					fmt.Sprintf("herdr config check 校验失败（原配置未被修改）: %v", err),
					"请检查 "+cfgPath+" 语法配置",
					cfgPath,
				)
			}
			return nil
		}
	}
	cfgCh, validatedTmp, err := applyHerdrConfigChange(cfgPath, env.NervctlPath, env.Uninstall, env.DryRun, validateCfg)
	if err != nil {
		return nil, nil, err
	}
	changes = append(changes, cfgCh)

	// 若本次未重写 config.toml（如 unchanged/noop）且文件存在，真实 $HOME 下仍执行只读校验。
	if herdrBin != "" && !validatedTmp {
		if _, statErr := os.Stat(cfgPath); statErr == nil {
			checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := runHerdrConfigCheck(checkCtx, runner, herdrBin, cfgPath); err != nil {
				return nil, nil, NewCLIError(
					ExitPreconditionFailed,
					"herdr_config_invalid",
					fmt.Sprintf("herdr config check 校验失败: %v", err),
					"请检查 "+cfgPath+" 语法配置",
					cfgPath,
				)
			}
		}
	}

	// 2. 用户家目录轻插件清单（严禁写入仓库目录；置于 config.toml 校验落盘后避免失败残留）
	manifestContent := renderHerdrPluginManifest(env.NervctlPath)
	pluginCh, err := applyManagedFileChange("herdr", "herdr_plugin", pluginManifestPath, manifestContent, env.Uninstall, env.DryRun, true)
	if err != nil {
		return nil, nil, err
	}
	changes = append(changes, pluginCh)

	// 3. 非 dry-run 且使用真实 $HOME 时：若检测到 herdr server 正在运行，执行插件链接/解链与热重载配置
	if herdrBin != "" {
		reloadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, stErr := runner.Run(reloadCtx, herdrBin, "status", "server"); stErr == nil {
			if env.Uninstall {
				_, _ = runner.Run(reloadCtx, herdrBin, "plugin", "unlink", "nerv")
			} else {
				if _, linkErr := runner.Run(reloadCtx, herdrBin, "plugin", "link", pluginDir); linkErr != nil {
					notes = append(notes, fmt.Sprintf("herdr plugin link 提示: %v（可稍后手动执行 herdr plugin link %s）", linkErr, pluginDir))
				}
			}
			if _, reloadErr := runner.Run(reloadCtx, herdrBin, "server", "reload-config"); reloadErr != nil {
				notes = append(notes, fmt.Sprintf("herdr server reload-config 提示: %v", reloadErr))
			} else {
				notes = append(notes, "已通过 herdr config check 并完成 herdr server 热重载。")
			}
		} else {
			notes = append(notes, "已通过 herdr config check 校验（未检测到运行中的 herdr server，下次启动 herdr 自动生效）。")
		}
	}

	if !env.Uninstall {
		notes = append(notes, "Herdr 快捷键: prefix+alt+n（85% 模态浮窗）、prefix+shift+b（临时分屏）；已注入侧栏 $nerv/$nerv_alert 双色槽位、tab_bar_right 状态栏与 Overlay/命令面板插件。")
	}
	return changes, notes, nil
}

func runHerdrConfigCheck(ctx context.Context, runner TermCommandRunner, herdrBin, cfgPath string) error {
	// 当使用默认外部执行器时通过子进程环境覆写 HERDR_CONFIG_PATH 指向待校验文件，不污染当前进程环境
	if _, isDefault := runner.(defaultTermCommandRunner); isDefault {
		cmd := exec.CommandContext(ctx, herdrBin, "config", "check")
		cmd.Env = withEnvOverride(os.Environ(), "HERDR_CONFIG_PATH", cfgPath)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%w（输出: %s）", err, strings.TrimSpace(string(out)))
		}
		return nil
	}
	_, err := runner.Run(ctx, herdrBin, "config", "check")
	return err
}

func withEnvOverride(environ []string, key, val string) []string {
	prefix := key + "="
	out := make([]string, 0, len(environ)+1)
	for _, kv := range environ {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		out = append(out, kv)
	}
	return append(out, prefix+val)
}

// atomicWriteInstallFileWithValidate 将拟写入内容写入目标同目录临时文件，先执行可选校验通过后再 os.Rename 原子替换正式文件。
// 任意步骤失败均自动清理临时文件，绝不污染原配置。
func atomicWriteInstallFileWithValidate(targetPath string, data []byte, perm os.FileMode, validate func(tmpPath string) error) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	pattern := ".nerv-install-*" + filepath.Ext(targetPath)
	tmp, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		if !committed {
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
	if validate != nil {
		if err := validate(tmpPath); err != nil {
			return err
		}
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	committed = true
	return nil
}

func renderHerdrPluginManifest(nervctlPath string) []byte {
	quotedBin := strconv.Quote(nervctlPath)
	var b strings.Builder
	b.WriteString(herdrManagedMarker + "\n")
	b.WriteString("id = \"nerv\"\n")
	b.WriteString("name = \"NERV Board\"\n")
	b.WriteString("version = \"0.2.0\"\n")
	b.WriteString("min_herdr_version = \"0.9.0\"\n")
	b.WriteString("platforms = [\"linux\", \"macos\"]\n")
	b.WriteString("description = \"NERV multi-agent swarm board plugin\"\n\n")
	b.WriteString("[[panes]]\n")
	b.WriteString("id = \"board\"\n")
	b.WriteString("title = \"NERV Board\"\n")
	fmt.Fprintf(&b, "command = [%s, \"board\"]\n", quotedBin)
	b.WriteString("placement = \"popup\"\n")
	b.WriteString("width = \"85%\"\n")
	b.WriteString("height = \"85%\"\n\n")
	b.WriteString("[[panes]]\n")
	b.WriteString("id = \"board_overlay\"\n")
	b.WriteString("title = \"NERV Board (Overlay)\"\n")
	fmt.Fprintf(&b, "command = [%s, \"board\"]\n", quotedBin)
	b.WriteString("placement = \"overlay\"\n\n")
	b.WriteString("[[actions]]\n")
	b.WriteString("id = \"open_board_overlay\"\n")
	b.WriteString("title = \"打开 NERV 看板（Overlay）\"\n")
	b.WriteString("description = \"以 Overlay 模式打开 NERV 看板，退出自动恢复原焦点与缩放态\"\n")
	fmt.Fprintf(&b, "command = [%s, \"board\", \"--overlay\"]\n", quotedBin)
	b.WriteString("contexts = [\"global\", \"workspace\", \"pane\"]\n\n")
	b.WriteString("[[actions]]\n")
	b.WriteString("id = \"open_board_split\"\n")
	b.WriteString("title = \"打开 NERV 看板（分屏）\"\n")
	b.WriteString("description = \"在当前面板旁以自适应分屏打开 NERV 看板\"\n")
	fmt.Fprintf(&b, "command = [%s, \"board\", \"--split\"]\n", quotedBin)
	b.WriteString("contexts = [\"global\", \"workspace\", \"pane\"]\n\n")
	b.WriteString("[[actions]]\n")
	b.WriteString("id = \"show_status\"\n")
	b.WriteString("title = \"查看 NERV 状态\"\n")
	b.WriteString("description = \"查询当前 NERV 集群单行摘要状态\"\n")
	fmt.Fprintf(&b, "command = [%s, \"status\", \"--oneline\"]\n", quotedBin)
	b.WriteString("contexts = [\"global\", \"workspace\", \"pane\"]\n\n")
	b.WriteString("[[link_handlers]]\n")
	b.WriteString("id = \"nerv_uri\"\n")
	b.WriteString("title = \"在 NERV 看板中打开 nerv:// 链接\"\n")
	b.WriteString("pattern = \"nerv://[A-Za-z0-9_./:?=&%-]+\"\n")
	b.WriteString("action = \"open_board_overlay\"\n")
	return []byte(b.String())
}

// ============================================================================
// Herdr config.toml 手术式无损 TOML 补丁（保留全部注释与用户条目，BurntSushi/toml 校验）
// ============================================================================

func applyHerdrConfigChange(cfgPath, nervctlPath string, uninstall, dryRun bool, validate func(tmpPath string) error) (installChange, bool, error) {
	orig, exists, perm, err := readInstallFile(cfgPath)
	if err != nil {
		return installChange{}, false, err
	}

	if uninstall {
		if !exists {
			return installChange{Target: "herdr", Kind: "terminal_config", Action: "noop", Path: cfgPath}, false, nil
		}
		next, changed, err := removeHerdrTOMLManaged(orig)
		if err != nil {
			return installChange{}, false, err
		}
		if !changed {
			return installChange{Target: "herdr", Kind: "terminal_config", Action: "noop", Path: cfgPath}, false, nil
		}
		if !dryRun {
			if err := atomicWriteInstallFileWithValidate(cfgPath, next, perm, validate); err != nil {
				return installChange{}, false, err
			}
			return installChange{Target: "herdr", Kind: "terminal_config", Action: "update", Path: cfgPath}, validate != nil, nil
		}
		return installChange{Target: "herdr", Kind: "terminal_config", Action: "update", Path: cfgPath}, false, nil
	}

	next, changed, err := upsertHerdrTOMLManaged(orig, exists, nervctlPath)
	if err != nil {
		return installChange{}, false, err
	}
	if exists && !changed {
		return installChange{Target: "herdr", Kind: "terminal_config", Action: "unchanged", Path: cfgPath}, false, nil
	}
	action := "create"
	if exists {
		action = "update"
	}
	if !dryRun {
		if err := atomicWriteInstallFileWithValidate(cfgPath, next, perm, validate); err != nil {
			return installChange{}, false, err
		}
		return installChange{Target: "herdr", Kind: "terminal_config", Action: action, Path: cfgPath}, validate != nil, nil
	}
	return installChange{Target: "herdr", Kind: "terminal_config", Action: action, Path: cfgPath}, false, nil
}

func renderHerdrTabBarRightElement(nervctlPath string) string {
	return fmt.Sprintf(`  { type = "command", command = %s, interval_seconds = 3, timeout_seconds = 2 }, %s`,
		strconv.Quote(nervctlPath+" status --oneline"),
		herdrManagedMarker,
	)
}

func renderHerdrManagedKeyBlocks(nervctlPath string) string {
	cmd := strconv.Quote(nervctlPath + " board")
	return fmt.Sprintf(`%s
[[keys.command]]
key = "prefix+alt+n"
type = "popup"
command = %s
width = "85%%"
height = "85%%"

%s
[[keys.command]]
key = "prefix+shift+b"
type = "pane"
command = %s
`, herdrManagedMarker, cmd, herdrManagedMarker, cmd)
}

func upsertHerdrTOMLManaged(orig []byte, exists bool, nervctlPath string) ([]byte, bool, error) {
	if exists && len(bytes.TrimSpace(orig)) > 0 {
		if err := validateTOMLSyntax(orig); err != nil {
			return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("现有 herdr config.toml 语法非法，拒绝覆盖: %v", err), "请先修复 herdr config.toml 语法", "")
		}
	}

	// 1. 先移除旧的 NERV 托管条目，保证幂等更新不重复堆积
	cleaned, _ := stripHerdrManagedTOML(string(orig))

	// 2. 无损注入 [ui].tab_bar_right
	withUI, err := injectHerdrTabBarRight(cleaned, nervctlPath)
	if err != nil {
		return nil, false, err
	}

	// 3. 无损注入 [ui.sidebar.spaces] 侧栏双色 $nerv / $nerv_alert 槽位
	withSidebar, err := injectHerdrSidebarSpaces(withUI)
	if err != nil {
		return nil, false, err
	}

	// 4. 追加两个 [[keys.command]] 托管块
	var out strings.Builder
	out.WriteString(withSidebar)
	if len(withSidebar) > 0 {
		if !strings.HasSuffix(withSidebar, "\n") {
			out.WriteByte('\n')
		}
		if !strings.HasSuffix(withSidebar, "\n\n") {
			out.WriteByte('\n')
		}
	}
	out.WriteString(renderHerdrManagedKeyBlocks(nervctlPath))
	next := []byte(out.String())

	if err := validateTOMLSyntax(next); err != nil {
		return nil, false, fmt.Errorf("生成 herdr config.toml 校验失败: %w", err)
	}
	if exists && bytes.Equal(orig, next) {
		return orig, false, nil
	}
	return next, true, nil
}

func removeHerdrTOMLManaged(orig []byte) ([]byte, bool, error) {
	if len(bytes.TrimSpace(orig)) == 0 {
		return orig, false, nil
	}
	if err := validateTOMLSyntax(orig); err != nil {
		return nil, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("现有 herdr config.toml 语法非法，拒绝卸载修改: %v", err), "请先修复 herdr config.toml 语法", "")
	}
	stripped, changed := stripHerdrManagedTOML(string(orig))
	if !changed {
		return orig, false, nil
	}
	next := []byte(stripped)
	if err := validateTOMLSyntax(next); err != nil {
		return nil, false, fmt.Errorf("卸载 herdr NERV 条目后 TOML 校验失败: %w", err)
	}
	return next, true, nil
}

func splitLinesPreserveNewline(src string) []string {
	lines := strings.SplitAfter(src, "\n")
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

// stripHerdrManagedTOML 精确清除所有 `# nerv:managed` 标记的 [[keys.command]] 块、tab_bar_right 元素/块与 NERV 创建的 [ui] 段。
func stripHerdrManagedTOML(src string) (string, bool) {
	changed := false

	// 第一步：移除标记为 # nerv:managed 的 [[keys.command]] 块
	lines := splitLinesPreserveNewline(src)
	var pass1 []string
	mlDelim := ""
	prevSkipped := false
	for i := 0; i < len(lines); {
		line := lines[i]
		if mlDelim == "" && isManagedKeysCommandStart(lines, i) {
			changed = true
			// 若前一行是我们追加的分隔空行（且不是连续跳过第二块），一并回收
			if !prevSkipped && len(pass1) > 0 && strings.TrimSpace(pass1[len(pass1)-1]) == "" {
				pass1 = pass1[:len(pass1)-1]
			}
			prevSkipped = true
			// 跳过 # nerv:managed 行（若存在）与 [[keys.command]] 表头
			if strings.TrimSpace(lines[i]) == herdrManagedMarker {
				i++
			}
			i++
			// 跳过该 [[keys.command]] 块内的全部键值行，直至下一个表头或 EOF
			blockML := ""
			for i < len(lines) {
				if blockML == "" {
					if _, isHdr := parseTOMLTableHeader(lines[i]); isHdr {
						break
					}
					if strings.TrimSpace(lines[i]) == herdrManagedMarker && i+1 < len(lines) {
						if _, isHdr := parseTOMLTableHeader(lines[i+1]); isHdr {
							break
						}
					}
				}
				blockML = advanceTOMLMultilineState(lines[i], blockML)
				i++
			}
			continue
		}
		mlDelim = advanceTOMLMultilineState(line, mlDelim)
		prevSkipped = false
		pass1 = append(pass1, line)
		i++
	}

	// 第二步：移除 [ui] 中 NERV 托管的 tab_bar_right 块或数组元素，空托管 [ui] 头一并回收
	lines = pass1
	if nextLines, removed := stripHerdrManagedSectionArray(lines, []string{"ui"}, "tab_bar_right"); removed {
		lines = nextLines
		changed = true
	}

	// 第三步：移除 [ui.sidebar.spaces] 中 NERV 托管的 rows 块或数组元素，空托管头一并回收
	if nextLines, removed := stripHerdrManagedSectionArray(lines, []string{"ui", "sidebar", "spaces"}, "rows"); removed {
		lines = nextLines
		changed = true
	}

	if !changed {
		return src, false
	}
	return strings.Join(lines, ""), true
}

func stripHerdrManagedSectionArray(lines []string, sectionPath []string, arrayKey string) ([]string, bool) {
	secStart, secEnd := findTOMLSectionPathRange(lines, sectionPath...)
	if secStart < 0 {
		return lines, false
	}
	arrStart, arrEnd := findTOMLKeyRange(lines, secStart+1, secEnd, arrayKey)
	if arrStart < 0 {
		return lines, false
	}

	changed := false
	isWholeManaged := lineHasManagedMarker(lines[arrEnd]) ||
		(arrStart > secStart+1 && strings.TrimSpace(lines[arrStart-1]) == herdrManagedMarker)
	if isWholeManaged {
		changed = true
		removeFrom := arrStart
		if arrStart > secStart+1 && strings.TrimSpace(lines[arrStart-1]) == herdrManagedMarker {
			removeFrom = arrStart - 1
		}
		lines = append(append([]string(nil), lines[:removeFrom]...), lines[arrEnd+1:]...)
	} else {
		// 用户已有数组：仅删除其中带 # nerv:managed 标记的行
		var keptArr []string
		removedInArr := false
		for idx := arrStart; idx <= arrEnd; idx++ {
			if lineHasManagedMarker(lines[idx]) {
				removedInArr = true
				changed = true
				continue
			}
			keptArr = append(keptArr, lines[idx])
		}
		if removedInArr {
			// 若数组删空成了两行 `<key> = [\n]`，收整为 `<key> = []\n`
			if len(keptArr) == 2 &&
				strings.HasSuffix(strings.TrimSpace(stripTOMLInlineComment(keptArr[0])), "[") &&
				strings.TrimSpace(stripTOMLInlineComment(keptArr[1])) == "]" {
				eqIdx := strings.IndexByte(keptArr[0], '=')
				if eqIdx >= 0 {
					keptArr = []string{keptArr[0][:eqIdx+1] + " []\n"}
				}
			}
			nextLines := make([]string, 0, len(lines)-(arrEnd-arrStart+1)+len(keptArr))
			nextLines = append(nextLines, lines[:arrStart]...)
			nextLines = append(nextLines, keptArr...)
			nextLines = append(nextLines, lines[arrEnd+1:]...)
			lines = nextLines
		}
	}

	// 若该节由 NERV 创建且移除托管键后已无任何有效内容，一并回收节头与分隔空行
	secStart, secEnd = findTOMLSectionPathRange(lines, sectionPath...)
	if secStart >= 0 && isManagedUIHeader(lines, secStart) {
		bodyEnd := secEnd
		// 若紧贴下一个表头前有一行独立的 `# nerv:managed`，它属于下一个托管表头，不计入当前节正文。
		if bodyEnd > secStart+1 && bodyEnd < len(lines) && strings.TrimSpace(lines[bodyEnd-1]) == herdrManagedMarker {
			bodyEnd--
		}
		bodyEmpty := true
		for idx := secStart + 1; idx < bodyEnd; idx++ {
			if strings.TrimSpace(lines[idx]) != "" {
				bodyEmpty = false
				break
			}
		}
		if bodyEmpty {
			changed = true
			removeFrom := secStart
			if secStart > 0 && strings.TrimSpace(lines[secStart-1]) == herdrManagedMarker {
				removeFrom = secStart - 1
			}
			if removeFrom > 0 && strings.TrimSpace(lines[removeFrom-1]) == "" {
				removeFrom--
			}
			lines = append(append([]string(nil), lines[:removeFrom]...), lines[bodyEnd:]...)
		}
	}

	return lines, changed
}

func isManagedKeysCommandStart(lines []string, idx int) bool {
	if strings.TrimSpace(lines[idx]) == herdrManagedMarker && idx+1 < len(lines) {
		segs, isHdr := parseTOMLTableHeader(lines[idx+1])
		return isHdr && len(segs) == 2 && segs[0] == "keys" && segs[1] == "command"
	}
	if lineHasManagedMarker(lines[idx]) {
		segs, isHdr := parseTOMLTableHeader(lines[idx])
		return isHdr && len(segs) == 2 && segs[0] == "keys" && segs[1] == "command"
	}
	return false
}

func isManagedUIHeader(lines []string, uiStart int) bool {
	if lineHasManagedMarker(lines[uiStart]) {
		return true
	}
	return uiStart > 0 && strings.TrimSpace(lines[uiStart-1]) == herdrManagedMarker
}

func lineHasManagedMarker(line string) bool {
	return strings.Contains(line, herdrManagedMarker)
}

func findTOMLSectionRange(lines []string, section string) (start int, end int) {
	return findTOMLSectionPathRange(lines, section)
}

func findTOMLSectionPathRange(lines []string, target ...string) (start int, end int) {
	start = -1
	end = len(lines)
	mlDelim := ""
	for i, line := range lines {
		if mlDelim == "" {
			if segs, isHdr := parseTOMLTableHeader(line); isHdr {
				if start >= 0 {
					return start, i
				}
				if len(segs) == len(target) {
					match := true
					for j := range target {
						if segs[j] != target[j] {
							match = false
							break
						}
					}
					if match {
						start = i
					}
				}
			}
		}
		mlDelim = advanceTOMLMultilineState(line, mlDelim)
	}
	return start, end
}

// findTOMLKeyRange 在 [from, to) 行范围内定位指定键的完整赋值行区间（支持多行数组/内联表）。
func findTOMLKeyRange(lines []string, from, to int, key string) (int, int) {
	mlDelim := ""
	for i := from; i < to; i++ {
		line := lines[i]
		if mlDelim == "" {
			clean := stripTOMLInlineComment(line)
			lhs, rhs, hasEq := strings.Cut(clean, "=")
			if hasEq && strings.TrimSpace(lhs) == key {
				// 计算方括号嵌套深度，定位完整多行数组结尾
				depth := bracketDelta(rhs)
				end := i
				arrML := advanceTOMLMultilineState(line, "")
				for depth > 0 && end+1 < to {
					end++
					if arrML == "" {
						depth += bracketDelta(stripTOMLInlineComment(lines[end]))
					}
					arrML = advanceTOMLMultilineState(lines[end], arrML)
				}
				return i, end
			}
		}
		mlDelim = advanceTOMLMultilineState(line, mlDelim)
	}
	return -1, -1
}

func bracketDelta(code string) int {
	delta := 0
	inBasic := false
	inLiteral := false
	escaped := false
	for i := 0; i < len(code); i++ {
		c := code[i]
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
		case '[':
			delta++
		case ']':
			delta--
		}
	}
	return delta
}

func injectHerdrTabBarRight(src, nervctlPath string) (string, error) {
	lines := splitLinesPreserveNewline(src)
	entryLine := renderHerdrTabBarRightElement(nervctlPath) + "\n"

	uiStart, uiEnd := findTOMLSectionRange(lines, "ui")
	if uiStart < 0 {
		// 文件中不存在 [ui] 段：尾部追加带托管标记的 [ui] 段
		var b strings.Builder
		b.WriteString(src)
		if len(src) > 0 {
			if !strings.HasSuffix(src, "\n") {
				b.WriteByte('\n')
			}
			if !strings.HasSuffix(src, "\n\n") {
				b.WriteByte('\n')
			}
		}
		b.WriteString(herdrManagedMarker + "\n")
		b.WriteString("[ui] " + herdrManagedMarker + "\n")
		b.WriteString("tab_bar_right = [\n")
		b.WriteString(entryLine)
		b.WriteString("] " + herdrManagedMarker + "\n")
		return b.String(), nil
	}

	arrStart, arrEnd := findTOMLKeyRange(lines, uiStart+1, uiEnd, "tab_bar_right")
	if arrStart < 0 {
		// [ui] 段存在但无 tab_bar_right：在该段末尾（尾部空行及紧邻下一托管表头的标记行之前）无损插入
		insertAt := sectionInsertPoint(lines, uiStart, uiEnd)
		block := []string{
			herdrManagedMarker + "\n",
			"tab_bar_right = [\n",
			entryLine,
			"] " + herdrManagedMarker + "\n",
		}
		next := make([]string, 0, len(lines)+len(block))
		next = append(next, lines[:insertAt]...)
		if insertAt > 0 && !strings.HasSuffix(lines[insertAt-1], "\n") {
			next[insertAt-1] += "\n"
		}
		next = append(next, block...)
		next = append(next, lines[insertAt:]...)
		return strings.Join(next, ""), nil
	}

	// [ui].tab_bar_right 已存在：无损追加 NERV 条目而不覆盖用户原有条目
	return appendTOMLArrayElement(lines, arrStart, arrEnd, entryLine, "tab_bar_right")
}

// renderHerdrSidebarSpacesRow 渲染 [ui.sidebar.spaces].rows 中的 NERV 双色元数据槽位行。
// herdr 0.9.1 要求内联 token 颜色使用严格 #RGB/#RRGGBB 十六进制色值。
func renderHerdrSidebarSpacesRow(includeNormal, includeAlert bool) string {
	var parts []string
	if includeNormal {
		parts = append(parts, `{ token = "$nerv", fg = "#89dceb" }`)
	}
	if includeAlert {
		parts = append(parts, `{ token = "$nerv_alert", fg = "#f38ba8", bold = true }`)
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("  [%s], %s", strings.Join(parts, ", "), herdrManagedMarker)
}

func injectHerdrSidebarSpaces(src string) (string, error) {
	lines := splitLinesPreserveNewline(src)
	defaultRowLine := renderHerdrSidebarSpacesRow(true, true) + "\n"

	spStart, spEnd := findTOMLSectionPathRange(lines, "ui", "sidebar", "spaces")
	if spStart < 0 {
		var b strings.Builder
		b.WriteString(src)
		if len(src) > 0 {
			if !strings.HasSuffix(src, "\n") {
				b.WriteByte('\n')
			}
			if !strings.HasSuffix(src, "\n\n") {
				b.WriteByte('\n')
			}
		}
		b.WriteString("[ui.sidebar.spaces] " + herdrManagedMarker + "\n")
		b.WriteString("rows = [\n")
		b.WriteString("  [\"state_icon\", \"workspace\"],\n")
		b.WriteString("  [\"branch\", \"git_status\"],\n")
		b.WriteString(defaultRowLine)
		b.WriteString("] " + herdrManagedMarker + "\n")
		return b.String(), nil
	}

	arrStart, arrEnd := findTOMLKeyRange(lines, spStart+1, spEnd, "rows")
	if arrStart < 0 {
		insertAt := sectionInsertPoint(lines, spStart, spEnd)
		block := []string{
			herdrManagedMarker + "\n",
			"rows = [\n",
			"  [\"state_icon\", \"workspace\"],\n",
			"  [\"branch\", \"git_status\"],\n",
			defaultRowLine,
			"] " + herdrManagedMarker + "\n",
		}
		next := make([]string, 0, len(lines)+len(block))
		next = append(next, lines[:insertAt]...)
		if insertAt > 0 && !strings.HasSuffix(lines[insertAt-1], "\n") {
			next[insertAt-1] += "\n"
		}
		next = append(next, block...)
		next = append(next, lines[insertAt:]...)
		return strings.Join(next, ""), nil
	}

	// 用户已有 [ui.sidebar.spaces].rows：仅补齐用户未手动配置的 $nerv / $nerv_alert，完整保留所有自定义行。
	var codeBuf strings.Builder
	for _, l := range lines[arrStart : arrEnd+1] {
		codeBuf.WriteString(stripTOMLInlineComment(l))
	}
	existingCode := codeBuf.String()
	hasNormal := strings.Contains(existingCode, `"$nerv"`) || strings.Contains(existingCode, `'$nerv'`)
	hasAlert := strings.Contains(existingCode, `"$nerv_alert"`) || strings.Contains(existingCode, `'$nerv_alert'`)
	entryLine := renderHerdrSidebarSpacesRow(!hasNormal, !hasAlert)
	if entryLine == "" {
		return src, nil
	}
	return appendTOMLArrayElement(lines, arrStart, arrEnd, entryLine+"\n", "rows")
}

func sectionInsertPoint(lines []string, secStart, secEnd int) int {
	insertAt := secEnd
	if insertAt > secStart+1 && insertAt < len(lines) && strings.TrimSpace(lines[insertAt-1]) == herdrManagedMarker {
		insertAt--
	}
	for insertAt > secStart+1 && strings.TrimSpace(lines[insertAt-1]) == "" {
		insertAt--
	}
	return insertAt
}

func appendTOMLArrayElement(lines []string, arrStart, arrEnd int, entryLine, keyName string) (string, error) {
	if arrStart == arrEnd {
		// 单行数组如 `tab_bar_right = []` 或 `rows = [["state_icon", "workspace"]]`
		line := lines[arrStart]
		code := stripTOMLInlineComment(line)
		trailingComment := line[len(code):]
		trimmedComment := strings.TrimRight(trailingComment, "\r\n")

		openIdx := strings.IndexByte(code, '[')
		closeIdx := strings.LastIndexByte(code, ']')
		if openIdx < 0 || closeIdx <= openIdx {
			return "", fmt.Errorf("无法解析现有 %s 数组语法: %s", keyName, strings.TrimSpace(line))
		}
		prefix := code[:openIdx+1]
		inner := strings.TrimSpace(code[openIdx+1 : closeIdx])

		var repl []string
		if inner == "" {
			repl = []string{
				prefix + "\n",
				entryLine,
				"]" + trimmedComment + "\n",
			}
		} else {
			if !strings.HasSuffix(inner, ",") {
				inner += ","
			}
			repl = []string{
				prefix + "\n",
				"  " + inner + "\n",
				entryLine,
				"]" + trimmedComment + "\n",
			}
		}
		next := make([]string, 0, len(lines)-1+len(repl))
		next = append(next, lines[:arrStart]...)
		next = append(next, repl...)
		next = append(next, lines[arrEnd+1:]...)
		return strings.Join(next, ""), nil
	}

	// 多行数组：在最后一个有效元素后补全逗号（若缺少），并在闭合 `]` 行前插入托管条目
	arrLines := append([]string(nil), lines[arrStart:arrEnd+1]...)
	closeLine := arrLines[len(arrLines)-1]
	closeCode := stripTOMLInlineComment(closeLine)
	closeIdx := strings.LastIndexByte(closeCode, ']')
	if closeIdx < 0 {
		return "", fmt.Errorf("无法定位 %s 数组闭合括号", keyName)
	}

	// 若闭合行 `]` 前面同处一行还写有元素内容，先拆行再插入
	beforeClose := strings.TrimSpace(closeCode[:closeIdx])
	if beforeClose != "" {
		if !strings.HasSuffix(beforeClose, ",") {
			beforeClose += ","
		}
		arrLines[len(arrLines)-1] = "  " + beforeClose + "\n"
		arrLines = append(arrLines, entryLine, closeCode[closeIdx:]+closeLine[len(closeCode):])
	} else {
		// 向前找到最后一个非空非纯注释元素行，确保其代码段末尾带逗号
		for j := len(arrLines) - 2; j >= 0; j-- {
			codePart := stripTOMLInlineComment(arrLines[j])
			trimmedCode := strings.TrimSpace(codePart)
			if trimmedCode == "" {
				continue
			}
			if !strings.HasSuffix(trimmedCode, ",") && !strings.HasSuffix(trimmedCode, "[") {
				arrLines[j] = appendCommaBeforeComment(arrLines[j])
			}
			break
		}
		// 在闭合行之前插入托管元素行
		last := arrLines[len(arrLines)-1]
		arrLines = append(arrLines[:len(arrLines)-1], entryLine, last)
	}

	next := make([]string, 0, len(lines)-(arrEnd-arrStart+1)+len(arrLines))
	next = append(next, lines[:arrStart]...)
	next = append(next, arrLines...)
	next = append(next, lines[arrEnd+1:]...)
	return strings.Join(next, ""), nil
}

func appendCommaBeforeComment(line string) string {
	codePart := stripTOMLInlineComment(line)
	commentPart := line[len(codePart):]
	trimmedRight := strings.TrimRight(codePart, " \t\r\n")
	wsBetween := codePart[len(trimmedRight):]
	return trimmedRight + "," + wsBetween + commentPart
}

// ============================================================================
// Tmux ~/.tmux.conf 围栏块无损安装/卸载（# >>> nerv managed >>> / # <<< nerv managed <<<）
// ============================================================================

func executeInstallTmux(ctx context.Context, env terminalInstallEnv) ([]installChange, []string, error) {
	cfgPath := filepath.Join(env.HomeDir, ".tmux.conf")
	var changes []installChange
	var notes []string

	ch, err := applyTmuxConfChange(cfgPath, env.NervctlPath, env.Uninstall, env.DryRun)
	if err != nil {
		return nil, nil, err
	}
	changes = append(changes, ch)

	// 真实 $HOME 下若处于 $TMUX 会话，或默认 tmux server 正在运行（tmux list-sessions 成功），自动执行 source-file 热重载。
	if !env.DryRun && env.UsingRealHome {
		if tmuxBin, lookErr := env.Probe.lookPath("tmux"); lookErr == nil && tmuxBin != "" {
			if _, statErr := os.Stat(cfgPath); statErr == nil {
				runner := env.Runner
				if runner == nil {
					runner = defaultTermCommandRunner{}
				}
				reloadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()

				inTmux := strings.TrimSpace(env.Probe.getenv("TMUX")) != ""
				serverRunning := inTmux
				if !serverRunning {
					if _, lsErr := runner.Run(reloadCtx, tmuxBin, "list-sessions"); lsErr == nil {
						serverRunning = true
					}
				}
				if serverRunning {
					if _, rErr := runner.Run(reloadCtx, tmuxBin, "source-file", cfgPath); rErr != nil {
						notes = append(notes, fmt.Sprintf("tmux source-file 热重载提示: %v", rErr))
					} else if inTmux {
						notes = append(notes, "已执行 tmux source-file 热重载生效。")
					} else {
						notes = append(notes, "检测到运行中的 tmux server，已执行 tmux source-file 热重载生效。")
					}
				} else {
					notes = append(notes, "未检测到运行中的 tmux server，下次启动 tmux 自动生效。")
				}
			}
		}
	}

	if !env.Uninstall {
		notes = append(notes, "Tmux 快捷键: prefix+N 或 Alt+n（M-n）弹出 85% 看板浮窗；status-right 已附加 nervctl status --oneline。")
	}
	return changes, notes, nil
}

// escapeTmuxDoubleQuoted 对放入 tmux 配置双引号 `"..."` 内的字面量执行转义，
// 防止路径或 POSIX 单引号转义中的 `\`、`"`、`$` 被 tmux 解析器解转义、提前闭合双引号或展开环境变量。
func escapeTmuxDoubleQuoted(s string) string {
	return strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		`$`, `\$`,
	).Replace(s)
}

// escapeTmuxFormat 对处于 tmux 格式字符串（如 status-right `#(...)`）内的命令文本执行 `#` -> `##` 转义，
// 避免路径中的 `#` 被 tmux format_expand 误解析为格式变量。
func escapeTmuxFormat(s string) string {
	return strings.ReplaceAll(s, "#", "##")
}

func renderTmuxManagedBlock(nervctlPath string) string {
	quotedBoard := escapeTmuxDoubleQuoted(shellQuote(nervctlPath) + " board")
	quotedStatus := escapeTmuxDoubleQuoted(escapeTmuxFormat(shellQuote(nervctlPath) + " status --oneline"))
	return fmt.Sprintf(`%s
bind-key N display-popup -E -w 85%% -h 85%% -d "#{pane_current_path}" -T " NERV Board " "%s"
bind-key -n M-n display-popup -E -w 85%% -h 85%% -d "#{pane_current_path}" -T " NERV Board " "%s"
set -ag status-right " #(%s) "
%s
`, tmuxFenceStart, quotedBoard, quotedBoard, quotedStatus, tmuxFenceEnd)
}

func applyTmuxConfChange(cfgPath, nervctlPath string, uninstall, dryRun bool) (installChange, error) {
	orig, exists, perm, err := readInstallFile(cfgPath)
	if err != nil {
		return installChange{}, err
	}

	if uninstall {
		if !exists {
			return installChange{Target: "tmux", Kind: "terminal_config", Action: "noop", Path: cfgPath}, nil
		}
		next, found, err := removeTmuxManagedBlock(orig)
		if err != nil {
			return installChange{}, err
		}
		if !found {
			return installChange{Target: "tmux", Kind: "terminal_config", Action: "noop", Path: cfgPath}, nil
		}
		if !dryRun {
			if err := atomicWriteInstallFile(cfgPath, next, perm); err != nil {
				return installChange{}, err
			}
		}
		return installChange{Target: "tmux", Kind: "terminal_config", Action: "update", Path: cfgPath}, nil
	}

	next, changed, err := upsertTmuxManagedBlock(orig, exists, nervctlPath)
	if err != nil {
		return installChange{}, err
	}
	if exists && !changed {
		return installChange{Target: "tmux", Kind: "terminal_config", Action: "unchanged", Path: cfgPath}, nil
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
	return installChange{Target: "tmux", Kind: "terminal_config", Action: action, Path: cfgPath}, nil
}

func upsertTmuxManagedBlock(orig []byte, exists bool, nervctlPath string) ([]byte, bool, error) {
	block := renderTmuxManagedBlock(nervctlPath)
	baseBytes, _, err := removeTmuxManagedBlock(orig)
	if err != nil {
		return nil, false, err
	}
	base := string(baseBytes)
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
	if exists && bytes.Equal(orig, next) {
		return orig, false, nil
	}
	return next, true, nil
}

func removeTmuxManagedBlock(orig []byte) ([]byte, bool, error) {
	if len(orig) == 0 {
		return orig, false, nil
	}
	lines := splitLinesPreserveNewline(string(orig))
	startIdx := -1
	endIdx := -1
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == tmuxFenceStart && startIdx < 0 {
			startIdx = i
			continue
		}
		if trimmed == tmuxFenceEnd && startIdx >= 0 {
			endIdx = i
			break
		}
	}
	if startIdx < 0 {
		return orig, false, nil
	}
	if endIdx < 0 {
		return nil, false, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			"检测到未闭合的 tmux NERV 围栏块（缺少结束标记），拒绝修改",
			"请手工检查 ~/.tmux.conf 中的 `# >>> nerv managed >>>` 区块",
			"",
		)
	}
	removeFrom := startIdx
	if removeFrom > 0 && strings.TrimSpace(lines[removeFrom-1]) == "" {
		removeFrom--
	}
	kept := make([]string, 0, len(lines)-(endIdx-removeFrom+1))
	kept = append(kept, lines[:removeFrom]...)
	kept = append(kept, lines[endIdx+1:]...)
	return []byte(strings.Join(kept, "")), true, nil
}
