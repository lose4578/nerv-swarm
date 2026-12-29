package clitui_test

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
)

func createFakeNervctl(t *testing.T, dir string) string {
	t.Helper()
	p := filepath.Join(dir, "nervctl")
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("创建测试用 fake nervctl 失败: %v", err)
	}
	return p
}

// verifyRealHerdrConfigCheck 若宿主机安装了 herdr，则以隔离 HERDR_CONFIG_PATH 实测强校验，绝不触碰宿主机真实配置。
func verifyRealHerdrConfigCheck(t *testing.T, cfgPath string) {
	t.Helper()
	herdrBin, err := exec.LookPath("herdr")
	if err != nil {
		return
	}
	cmd := exec.Command(herdrBin, "config", "check")
	cmd.Env = append(os.Environ(), "HERDR_CONFIG_PATH="+cfgPath)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "config: ok") {
		raw, _ := os.ReadFile(cfgPath)
		t.Fatalf("真实 herdr config check 失败: err=%v\n输出: %s\n文件内容:\n%s", err, string(out), string(raw))
	}
}

// verifyRealHerdrPluginManifest 若宿主机安装了 herdr，则在完全隔离的临时 HOME 中执行 herdr plugin link/list 验证零告警与完整声明。
func verifyRealHerdrPluginManifest(t *testing.T, pluginDir string) {
	t.Helper()
	herdrBin, err := exec.LookPath("herdr")
	if err != nil {
		return
	}
	isoHome := t.TempDir()
	isoEnv := append(os.Environ(),
		"HOME="+isoHome,
		"XDG_CONFIG_HOME="+filepath.Join(isoHome, ".config"),
		"HERDR_CONFIG_PATH="+filepath.Join(isoHome, ".config", "herdr", "config.toml"),
		"HERDR_SOCKET_PATH="+filepath.Join(isoHome, "nonexistent.sock"),
	)
	linkCmd := exec.Command(herdrBin, "plugin", "link", pluginDir)
	linkCmd.Env = isoEnv
	if out, err := linkCmd.CombinedOutput(); err != nil {
		t.Fatalf("真实 herdr plugin link 失败: %v\n输出: %s", err, string(out))
	}
	listCmd := exec.Command(herdrBin, "plugin", "list")
	listCmd.Env = isoEnv
	out, err := listCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("真实 herdr plugin list 失败: %v\n输出: %s", err, string(out))
	}
	listStr := string(out)
	if !strings.Contains(listStr, "nerv (NERV Board)") || strings.Contains(strings.ToLower(listStr), "warning") {
		t.Fatalf("真实 herdr plugin list 存在告警或未识别插件:\n%s", listStr)
	}

	jsonCmd := exec.Command(herdrBin, "plugin", "list", "--json")
	jsonCmd.Env = isoEnv
	jsonOut, err := jsonCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("真实 herdr plugin list --json 失败: %v\n输出: %s", err, string(jsonOut))
	}
	var parsed struct {
		Result struct {
			Plugins []struct {
				PluginID     string   `json:"plugin_id"`
				Warnings     []string `json:"warnings"`
				Panes        []struct {
					ID        string `json:"id"`
					Placement string `json:"placement"`
				} `json:"panes"`
				Actions []struct {
					ID string `json:"id"`
				} `json:"actions"`
				LinkHandlers []struct {
					ID      string `json:"id"`
					Pattern string `json:"pattern"`
					Action  string `json:"action"`
				} `json:"link_handlers"`
			} `json:"plugins"`
		} `json:"result"`
	}
	if err := json.Unmarshal(jsonOut, &parsed); err != nil {
		t.Fatalf("解析 herdr plugin list --json 失败: %v\n%s", err, string(jsonOut))
	}
	if len(parsed.Result.Plugins) != 1 || parsed.Result.Plugins[0].PluginID != "nerv" {
		t.Fatalf("herdr plugin list --json 未包含 nerv 插件: %s", string(jsonOut))
	}
	p := parsed.Result.Plugins[0]
	if len(p.Warnings) > 0 {
		t.Fatalf("herdr plugin 存在告警: %v", p.Warnings)
	}
	panePlacement := map[string]string{}
	for _, pane := range p.Panes {
		panePlacement[pane.ID] = pane.Placement
	}
	if panePlacement["board"] != "popup" || panePlacement["board_overlay"] != "overlay" {
		t.Fatalf("herdr plugin panes 声明不符: %+v", panePlacement)
	}
	actionIDs := map[string]bool{}
	for _, act := range p.Actions {
		actionIDs[act.ID] = true
	}
	for _, wantAct := range []string{"open_board_overlay", "open_board_split", "show_status"} {
		if !actionIDs[wantAct] {
			t.Fatalf("herdr plugin 缺少预期 action %q: %+v", wantAct, p.Actions)
		}
	}
	if len(p.LinkHandlers) != 1 || p.LinkHandlers[0].ID != "nerv_uri" || p.LinkHandlers[0].Action != "open_board_overlay" || !strings.HasPrefix(p.LinkHandlers[0].Pattern, "nerv://") {
		t.Fatalf("herdr plugin link_handlers 声明不符: %+v", p.LinkHandlers)
	}
}

func TestInstallHerdrLosslessPreserveIdempotentAndUninstall(t *testing.T) {
	binDir := t.TempDir()
	nervctlPath := createFakeNervctl(t, binDir)
	nervctlPath2 := createFakeNervctl(t, t.TempDir())
	app := newTestApp(nil, false)

	cases := []struct {
		name           string
		origTOML       string
		wantKeepSubstr []string
		wantExactBack  bool
	}{
		{
			name:          "新建空白配置",
			origTOML:      "",
			wantExactBack: true,
		},
		{
			name: "已有[ui]无tab_bar_right与用户注释及快捷键",
			origTOML: `# 用户个人 herdr 配置
[terminal]
new_cwd = "follow"

[ui]
# 保留用户侧栏宽度设置
sidebar_width = 28

[[keys.command]]
key = "prefix+alt+g"
type = "popup"
command = "lazygit"
width = "80%"
height = "80%"
`,
			wantKeepSubstr: []string{"# 用户个人 herdr 配置", "# 保留用户侧栏宽度设置", "sidebar_width = 28", `command = "lazygit"`},
			wantExactBack:  true,
		},
		{
			name: "已有[ui].tab_bar_right多行数组且末元素无逗号",
			origTOML: `# 用户状态栏配置
[ui]
tab_bar_right = [
  { type = "command", command = "date +%H:%M", interval_seconds = 60, timeout_seconds = 2 } # 用户时钟
]
`,
			wantKeepSubstr: []string{"# 用户状态栏配置", `date +%H:%M`, "# 用户时钟"},
		},
		{
			name: "已有[ui].tab_bar_right单行数组",
			origTOML: `[ui]
tab_bar_right = [{ type = "command", command = "hostname", interval_seconds = 60, timeout_seconds = 2 }]
`,
			wantKeepSubstr: []string{"hostname"},
		},
		{
			name: "已有[ui.sidebar.spaces]仅设置row_gap无rows",
			origTOML: `[ui.sidebar.spaces]
row_gap = 1
`,
			wantKeepSubstr: []string{"[ui.sidebar.spaces]", "row_gap = 1"},
			wantExactBack:  true,
		},
		{
			name: "已有[ui.sidebar.spaces]多行自定义rows且末元素无逗号",
			origTOML: `[ui.sidebar.spaces]
row_gap = 1
rows = [
  ["state_icon", "workspace"],
  ["branch", "git_status", "$jj_status"] # 用户自定义行
]
`,
			wantKeepSubstr: []string{"row_gap = 1", `"$jj_status"`, "# 用户自定义行"},
		},
		{
			name: "已有[ui.sidebar.spaces]单行自定义rows",
			origTOML: `[ui.sidebar.spaces]
rows = [["state_icon", "workspace"], ["branch", "$custom_meta"]]
`,
			wantKeepSubstr: []string{`"$custom_meta"`},
		},
		{
			name: "已有[ui.sidebar.spaces]用户手动配置双token不重复追加",
			origTOML: `[ui.sidebar.spaces]
rows = [
  ["state_icon", "workspace"],
  [{ token = "$nerv", fg = "#89dceb" }, { token = "$nerv_alert", fg = "#f38ba8", bold = true }],
]
`,
			wantKeepSubstr: []string{`token = "$nerv"`, `token = "$nerv_alert"`},
			wantExactBack:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			cfgPath := filepath.Join(home, ".config", "herdr", "config.toml")
			if tc.origTOML != "" {
				if err := os.MkdirAll(filepath.Dir(cfgPath), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(cfgPath, []byte(tc.origTOML), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			// 1. 首次安装
			code, _, errOut := runCLI(app, "install", "herdr", "--home", home, "--nervctl", nervctlPath)
			if code != clitui.ExitOK {
				t.Fatalf("install herdr 失败 code=%d err=%s", code, errOut)
			}
			installedRaw, err := os.ReadFile(cfgPath)
			if err != nil {
				t.Fatalf("读取安装后 config.toml 失败: %v", err)
			}
			installedStr := string(installedRaw)
			var parsed map[string]any
			if _, err := toml.Decode(installedStr, &parsed); err != nil {
				t.Fatalf("安装后 config.toml 非法 TOML: %v\n%s", err, installedStr)
			}
			for _, sub := range tc.wantKeepSubstr {
				if !strings.Contains(installedStr, sub) {
					t.Fatalf("安装破坏了用户原有配置片段 %q:\n%s", sub, installedStr)
				}
			}
			if !strings.Contains(installedStr, nervctlPath+" status --oneline") ||
				!strings.Contains(installedStr, "[ui.sidebar.spaces]") ||
				!strings.Contains(installedStr, `token = "$nerv"`) ||
				!strings.Contains(installedStr, `{ token = "$nerv_alert", fg = "#f38ba8", bold = true }`) ||
				!strings.Contains(installedStr, `key = "prefix+alt+n"`) ||
				!strings.Contains(installedStr, `key = "prefix+shift+b"`) ||
				!strings.Contains(installedStr, "# nerv:managed") {
				t.Fatalf("安装缺少预期 NERV 配置段:\n%s", installedStr)
			}
			if strings.Count(installedStr, `token = "$nerv"`) != 1 || strings.Count(installedStr, `token = "$nerv_alert"`) != 1 {
				t.Fatalf("侧栏双色 Token 出现重复或缺失:\n%s", installedStr)
			}

			// 验证生成文件通过宿主机真实 `herdr config check`
			verifyRealHerdrConfigCheck(t, cfgPath)

			// 验证用户家目录轻插件清单已生成且语法合法
			pluginPath := filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")
			pluginRaw, err := os.ReadFile(pluginPath)
			if err != nil {
				t.Fatalf("缺少用户目录 herdr-plugin.toml: %v", err)
			}
			var pluginDoc map[string]any
			if _, err := toml.Decode(string(pluginRaw), &pluginDoc); err != nil {
				t.Fatalf("herdr-plugin.toml 语法非法: %v\n%s", err, string(pluginRaw))
			}
			if pluginDoc["id"] != "nerv" {
				t.Fatalf("herdr-plugin.toml id 不符: %+v", pluginDoc)
			}
			rawPlatforms, _ := pluginDoc["platforms"].([]any)
			if len(rawPlatforms) != 2 || rawPlatforms[0] != "linux" || rawPlatforms[1] != "macos" {
				t.Fatalf("herdr-plugin.toml 缺少合法 platforms 字段: %+v", pluginDoc["platforms"])
			}
			verifyRealHerdrPluginManifest(t, filepath.Dir(pluginPath))

			// 2. 二次安装严格幂等（全部 unchanged）
			code, out, errOut := runCLI(app, "install", "herdr", "--home", home, "--nervctl", nervctlPath)
			if code != clitui.ExitOK {
				t.Fatalf("二次 install herdr 失败 code=%d err=%s", code, errOut)
			}
			var rep struct {
				Changes []struct {
					Action string `json:"action"`
				} `json:"changes"`
			}
			if err := json.Unmarshal([]byte(out), &rep); err != nil {
				t.Fatalf("解析 install JSON 失败: %v\n%s", err, out)
			}
			for _, ch := range rep.Changes {
				if ch.Action != "unchanged" {
					t.Fatalf("重复安装应全部 unchanged，实际: %+v", rep.Changes)
				}
			}

			// 3. 切换 nervctl 路径更新不产生重复块
			code, _, errOut = runCLI(app, "install", "herdr", "--home", home, "--nervctl", nervctlPath2)
			if code != clitui.ExitOK {
				t.Fatalf("更新 nervctl 路径失败 code=%d err=%s", code, errOut)
			}
			updatedRaw, _ := os.ReadFile(cfgPath)
			if strings.Count(string(updatedRaw), `key = "prefix+alt+n"`) != 1 || !strings.Contains(string(updatedRaw), nervctlPath2) {
				t.Fatalf("更新路径后出现重复或未替换:\n%s", string(updatedRaw))
			}
			verifyRealHerdrConfigCheck(t, cfgPath)

			// 4. 卸载精确清除 NERV 条目与轻插件清单，保留全部用户内容
			code, _, errOut = runCLI(app, "install", "herdr", "--uninstall", "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("uninstall herdr 失败 code=%d err=%s", code, errOut)
			}
			afterUninstall, _ := os.ReadFile(cfgPath)
			if strings.Contains(string(afterUninstall), "# nerv:managed") || strings.Contains(string(afterUninstall), "prefix+alt+n") {
				t.Fatalf("卸载后仍残留 NERV 托管条目:\n%s", string(afterUninstall))
			}
			if _, err := os.Stat(pluginPath); !os.IsNotExist(err) {
				t.Fatalf("卸载后仍残留 herdr-plugin.toml: %s", pluginPath)
			}
			for _, sub := range tc.wantKeepSubstr {
				if !strings.Contains(string(afterUninstall), sub) {
					t.Fatalf("卸载误删用户原有内容 %q:\n%s", sub, string(afterUninstall))
				}
			}
			if tc.wantExactBack && string(afterUninstall) != tc.origTOML {
				t.Fatalf("卸载后未精确还原基线:\n--- want ---\n%q\n--- got ---\n%q", tc.origTOML, string(afterUninstall))
			}
			verifyRealHerdrConfigCheck(t, cfgPath)
		})
	}
}

func TestInstallTmuxFencedBlockPreserveAndUninstall(t *testing.T) {
	home := t.TempDir()
	nervctlPath := createFakeNervctl(t, t.TempDir())
	app := newTestApp(nil, false)

	tmuxConf := filepath.Join(home, ".tmux.conf")
	orig := `# 用户个人 tmux 配置
set -g mouse on
set -g status-right "Powerline %H:%M"
`
	if err := os.WriteFile(tmuxConf, []byte(orig), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. 首次安装
	code, _, errOut := runCLI(app, "install", "tmux", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("install tmux 失败 code=%d err=%s", code, errOut)
	}
	raw, err := os.ReadFile(tmuxConf)
	if err != nil {
		t.Fatal(err)
	}
	content := string(raw)
	for _, want := range []string{
		"# 用户个人 tmux 配置",
		`set -g status-right "Powerline %H:%M"`,
		"# >>> nerv managed >>>",
		`bind-key N display-popup -E -w 85% -h 85% -d "#{pane_current_path}" -T " NERV Board " "` + nervctlPath + ` board"`,
		`bind-key -n M-n display-popup -E -w 85% -h 85% -d "#{pane_current_path}" -T " NERV Board " "` + nervctlPath + ` board"`,
		`set -ag status-right " #(` + nervctlPath + ` status --oneline) "`,
		"# <<< nerv managed <<<",
	} {
		if !strings.Contains(content, want) {
			t.Fatalf("~/.tmux.conf 缺少预期行 %q:\n%s", want, content)
		}
	}
	// 权限保持 0600
	if info, err := os.Stat(tmuxConf); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("tmux.conf 权限未保留 0600: %v", info.Mode().Perm())
	}

	// 2. 二次安装幂等
	code, out, errOut := runCLI(app, "install", "tmux", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK || !strings.Contains(out, `"unchanged"`) {
		t.Fatalf("二次 install tmux 应为 unchanged: code=%d out=%s err=%s", code, out, errOut)
	}

	// 3. 卸载精确还原用户原有配置
	code, _, errOut = runCLI(app, "install", "tmux", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("uninstall tmux 失败 code=%d err=%s", code, errOut)
	}
	restored, _ := os.ReadFile(tmuxConf)
	if string(restored) != orig {
		t.Fatalf("卸载后 ~/.tmux.conf 未精确还原:\n--- want ---\n%q\n--- got ---\n%q", orig, string(restored))
	}
}

func TestInstallTerminalAutoDetectOrderAndLiveReloadHooks(t *testing.T) {
	home := t.TempDir()
	nervctlPath := createFakeNervctl(t, t.TempDir())

	// 1. terminal 自动探测顺序：herdr 优先 -> tmux 次优先
	app := newTestApp(nil, false)
	probeBoth := fakeProbe(nil, map[string]string{"herdr": "/bin/herdr", "tmux": "/usr/bin/tmux"}, home)
	app.TermProbe = &probeBoth

	code, out, errOut := runCLI(app, "install", "terminal", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("install terminal 失败 code=%d err=%s", code, errOut)
	}
	var rep struct {
		Target  string `json:"target"`
		Changes []struct {
			Target string `json:"target"`
			Action string `json:"action"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("解析 terminal 安装报告失败: %v\n%s", err, out)
	}
	if rep.Target != "terminal" || len(rep.Changes) != 3 || rep.Changes[0].Target != "herdr" || rep.Changes[2].Target != "tmux" {
		t.Fatalf("terminal 应按 herdr -> tmux 顺序安装，实际: %+v", rep)
	}

	// 2. 两者均未安装时报错 ExitPreconditionFailed
	probeNone := fakeProbe(nil, map[string]string{}, home)
	app.TermProbe = &probeNone
	code, _, _ = runCLI(app, "install", "terminal", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("无终端宿主时 install terminal 应返回 ExitPreconditionFailed，实际 %d", code)
	}

	// 3. --dry-run 绝不落盘
	dryHome := t.TempDir()
	app.TermProbe = &probeBoth
	code, _, errOut = runCLI(app, "install", "terminal", "--dry-run", "--home", dryHome, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("install terminal --dry-run 失败: code=%d err=%s", code, errOut)
	}
	entries, _ := os.ReadDir(dryHome)
	if len(entries) != 0 {
		t.Fatalf("--dry-run 不得写入任何文件，实际发现 %d 项", len(entries))
	}

	// 4. 真实 $HOME 模式（经 t.Setenv("HOME", tmp) + mock runner 隔离）验证 herdr config check / plugin link / reload-config 与 tmux source-file
	fakeRealHome := t.TempDir()
	t.Setenv("HOME", fakeRealHome)
	runner := &mockTermRunner{}
	probeLive := fakeProbe(
		map[string]string{"TMUX": "/tmp/tmux-1000/default,1,0"},
		map[string]string{"herdr": "/bin/herdr", "tmux": "/usr/bin/tmux"},
		fakeRealHome,
	)
	app.TermRunner = runner
	app.TermProbe = &probeLive

	code, _, errOut = runCLI(app, "install", "terminal", "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("mock 真实 HOME install terminal 失败: code=%d err=%s", code, errOut)
	}
	var seenCheck, seenLink, seenReload, seenTmuxSource bool
	for _, c := range runner.snapshotCalls() {
		joined := c.Name + " " + strings.Join(c.Args, " ")
		switch {
		case strings.Contains(joined, "/bin/herdr config check"):
			seenCheck = true
		case strings.Contains(joined, "/bin/herdr plugin link"):
			seenLink = true
		case strings.Contains(joined, "/bin/herdr server reload-config"):
			seenReload = true
		case strings.Contains(joined, "/usr/bin/tmux source-file"):
			seenTmuxSource = true
		}
	}
	if !seenCheck || !seenLink || !seenReload || !seenTmuxSource {
		t.Fatalf("缺少预期的校验/热重载调用: check=%v link=%v reload=%v tmux=%v calls=%+v", seenCheck, seenLink, seenReload, seenTmuxSource, runner.snapshotCalls())
	}

	// 5. install --help 完整列出新选项与提示
	code, helpOut, errOut := runCLI(app, "install", "--help")
	if code != clitui.ExitOK || errOut != "" || !strings.Contains(helpOut, "--nervctl") || !strings.Contains(helpOut, "--uninstall") {
		t.Fatalf("install --help 不符预期: code=%d out=%s err=%s", code, helpOut, errOut)
	}

	// 6. HERDR_CONFIG_PATH 优先级高于默认路径，且损坏 TOML 必须拒绝覆盖
	customHome := t.TempDir()
	customCfg := filepath.Join(customHome, "custom-herdr.toml")
	probeCustom := fakeProbe(
		map[string]string{"HERDR_CONFIG_PATH": customCfg},
		map[string]string{},
		customHome,
	)
	appCustom := newTestApp(nil, false)
	appCustom.TermProbe = &probeCustom
	code, _, errOut = runCLI(appCustom, "install", "herdr", "--home", customHome, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("HERDR_CONFIG_PATH 安装失败: code=%d err=%s", code, errOut)
	}
	if _, err := os.Stat(customCfg); err != nil {
		t.Fatalf("未写入 HERDR_CONFIG_PATH 指定路径 %s: %v", customCfg, err)
	}
	verifyRealHerdrConfigCheck(t, customCfg)

	badCfg := filepath.Join(customHome, "bad-herdr.toml")
	if err := os.WriteFile(badCfg, []byte("[ui\nbroken = "), 0o644); err != nil {
		t.Fatal(err)
	}
	probeBad := fakeProbe(map[string]string{"HERDR_CONFIG_PATH": badCfg}, map[string]string{}, customHome)
	appCustom.TermProbe = &probeBad
	code, _, _ = runCLI(appCustom, "install", "herdr", "--home", customHome, "--nervctl", nervctlPath)
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("损坏 herdr config.toml 应返回 ExitPreconditionFailed，实际 %d", code)
	}
}

// TestInstallHerdrAtomicValidateBeforeReplace 验证 P2-3 原子先检后写：
// 1. 先将拟写入内容写至同目录临时文件，以 HERDR_CONFIG_PATH=<tmp> 调用 herdr config check；
// 2. 校验失败时删临时文件，绝不污染原 config.toml 也不写插件清单；
// 3. 校验通过时确认检查瞬间原 config.toml 尚未被覆盖，校验后才原子替换且不遗留临时文件。
func TestInstallHerdrAtomicValidateBeforeReplace(t *testing.T) {
	nervctlPath := createFakeNervctl(t, t.TempDir())
	origTOML := "# 原用户 herdr 配置\n[ui]\nsidebar_width = 30\n"

	// 子用例 1：herdr config check 失败 -> 原配置毫发无损、无临时文件残留、不写插件清单
	t.Run("check_fail_preserves_original_and_cleans_tmp", func(t *testing.T) {
		fakeHome := t.TempDir()
		t.Setenv("HOME", fakeHome)
		cfgDir := filepath.Join(fakeHome, ".config", "herdr")
		cfgPath := filepath.Join(cfgDir, "config.toml")
		if err := os.MkdirAll(cfgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, []byte(origTOML), 0o600); err != nil {
			t.Fatal(err)
		}

		logPath := filepath.Join(t.TempDir(), "checked-path.txt")
		fakeHerdr := filepath.Join(t.TempDir(), "herdr")
		script := "#!/bin/sh\n" +
			"if [ \"$1\" = \"config\" ] && [ \"$2\" = \"check\" ]; then\n" +
			"  printf '%s' \"$HERDR_CONFIG_PATH\" > '" + logPath + "'\n" +
			"  echo 'simulated herdr schema error' >&2\n" +
			"  exit 1\n" +
			"fi\n" +
			"exit 1\n"
		if err := os.WriteFile(fakeHerdr, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}

		app := newTestApp(nil, false)
		probe := fakeProbe(nil, map[string]string{"herdr": fakeHerdr}, fakeHome)
		app.TermProbe = &probe

		code, _, _ := runCLI(app, "install", "herdr", "--nervctl", nervctlPath)
		if code != clitui.ExitPreconditionFailed {
			t.Fatalf("herdr config check 失败应返回 ExitPreconditionFailed，实际 %d", code)
		}

		// 1) 原 config.toml 必须逐字节保持未修改
		gotCfg, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatalf("读取原 config.toml 失败: %v", err)
		}
		if string(gotCfg) != origTOML {
			t.Fatalf("校验失败污染了原 config.toml:\nwant=%q\ngot =%q", origTOML, string(gotCfg))
		}

		// 2) 校验时传入的 HERDR_CONFIG_PATH 必须是同目录临时文件而非正式 config.toml
		checkedRaw, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("fake herdr 未被调用: %v", err)
		}
		checkedPath := string(checkedRaw)
		if checkedPath == "" || checkedPath == cfgPath || filepath.Dir(checkedPath) != cfgDir {
			t.Fatalf("HERDR_CONFIG_PATH 应指向同目录临时文件而非正式文件: checked=%q cfg=%q", checkedPath, cfgPath)
		}

		// 3) 失败后临时文件必须已删除，目录仅剩 config.toml
		entries, err := os.ReadDir(cfgDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "config.toml" {
			t.Fatalf("校验失败后残留了临时文件: %+v", entries)
		}

		// 4) 校验失败不应半写入轻插件清单
		pluginPath := filepath.Join(fakeHome, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")
		if _, err := os.Stat(pluginPath); !os.IsNotExist(err) {
			t.Fatalf("config check 失败后不应生成轻插件清单: %s", pluginPath)
		}
	})

	// 子用例 2：herdr config check 通过 -> 检查瞬间原文件尚未覆盖，通过后原子替换且无临时文件残留
	t.Run("check_pass_validates_tmp_before_atomic_rename", func(t *testing.T) {
		fakeHome := t.TempDir()
		t.Setenv("HOME", fakeHome)
		cfgDir := filepath.Join(fakeHome, ".config", "herdr")
		cfgPath := filepath.Join(cfgDir, "config.toml")
		if err := os.MkdirAll(cfgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgPath, []byte(origTOML), 0o600); err != nil {
			t.Fatal(err)
		}

		snapshotDuringCheck := filepath.Join(t.TempDir(), "formal-during-check.toml")
		checkedPathLog := filepath.Join(t.TempDir(), "checked-path.txt")
		fakeHerdr := filepath.Join(t.TempDir(), "herdr")
		script := "#!/bin/sh\n" +
			"if [ \"$1\" = \"config\" ] && [ \"$2\" = \"check\" ]; then\n" +
			"  printf '%s' \"$HERDR_CONFIG_PATH\" > '" + checkedPathLog + "'\n" +
			"  cp '" + cfgPath + "' '" + snapshotDuringCheck + "'\n" +
			"  grep -q '# nerv:managed' \"$HERDR_CONFIG_PATH\" || exit 2\n" +
			"  exit 0\n" +
			"fi\n" +
			"exit 1\n"
		if err := os.WriteFile(fakeHerdr, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}

		app := newTestApp(nil, false)
		probe := fakeProbe(nil, map[string]string{"herdr": fakeHerdr}, fakeHome)
		app.TermProbe = &probe

		code, _, errOut := runCLI(app, "install", "herdr", "--nervctl", nervctlPath)
		if code != clitui.ExitOK {
			t.Fatalf("install herdr 失败 code=%d err=%s", code, errOut)
		}

		// 检查瞬间正式 config.toml 必须仍是旧内容（证明先检后替换）
		duringRaw, err := os.ReadFile(snapshotDuringCheck)
		if err != nil {
			t.Fatalf("未捕获校验瞬间的正式文件快照: %v", err)
		}
		if string(duringRaw) != origTOML {
			t.Fatalf("herdr config check 执行时正式 config.toml 已被提前改写:\nwant=%q\ngot =%q", origTOML, string(duringRaw))
		}
		checkedRaw, _ := os.ReadFile(checkedPathLog)
		if string(checkedRaw) == cfgPath || filepath.Dir(string(checkedRaw)) != cfgDir {
			t.Fatalf("HERDR_CONFIG_PATH 应指向同目录临时文件: got=%q", string(checkedRaw))
		}

		// 原子替换后正式文件包含新条目，权限保持 0600，且无残留临时文件
		finalRaw, err := os.ReadFile(cfgPath)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(finalRaw), "# nerv:managed") || !strings.Contains(string(finalRaw), "sidebar_width = 30") {
			t.Fatalf("替换后 config.toml 内容不完整:\n%s", string(finalRaw))
		}
		if info, err := os.Stat(cfgPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("原子替换未保留原文件权限 0600: %v", info.Mode().Perm())
		}
		entries, err := os.ReadDir(cfgDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 1 || entries[0].Name() != "config.toml" {
			t.Fatalf("替换后残留了临时文件: %+v", entries)
		}
	})
}

// TestInstallTmuxEscapingSpecialPathCharacters 验证 P2-3 tmux 路径转义边界：
// 路径含空格、$HOME、双引号、单引号、反斜杠与 # 时，display-popup 与 status-right 均稳妥转义且可被真实 tmux 正确解析。
func TestInstallTmuxEscapingSpecialPathCharacters(t *testing.T) {
	home := t.TempDir()
	trickyDir := filepath.Join(t.TempDir(), `dir space $HOME "q" 's' \bs #hash`)
	if err := os.MkdirAll(trickyDir, 0o755); err != nil {
		t.Fatalf("创建含特殊字符的测试目录失败: %v", err)
	}
	nervctlPath := createFakeNervctl(t, trickyDir)
	app := newTestApp(nil, false)

	code, _, errOut := runCLI(app, "install", "tmux", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("含特殊字符路径 install tmux 失败 code=%d err=%s", code, errOut)
	}

	tmuxConf := filepath.Join(home, ".tmux.conf")
	raw, err := os.ReadFile(tmuxConf)
	if err != nil {
		t.Fatal(err)
	}
	content := string(raw)

	// 验证双引号内已转义 $HOME -> \$HOME、\"q\" 与 \\bs，且 status-right 内 #hash -> ##hash
	if !strings.Contains(content, `\$HOME`) || !strings.Contains(content, `\"q\"`) || !strings.Contains(content, `\\bs`) {
		t.Fatalf("tmux 双引号转义不完整:\n%s", content)
	}
	if !strings.Contains(content, `##hash`) {
		t.Fatalf("tmux status-right 格式字符串未对 # 执行 ## 转义:\n%s", content)
	}

	// 二次安装严格幂等，卸载干净还原
	code, out, errOut := runCLI(app, "install", "tmux", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK || !strings.Contains(out, `"unchanged"`) {
		t.Fatalf("特殊路径二次 install tmux 应为 unchanged: code=%d out=%s err=%s", code, out, errOut)
	}

	// 若宿主机安装了 tmux，在完全隔离的独立 socket 上实测加载该 .tmux.conf，验证零语法错误且 $HOME 未被提前展开
	if tmuxBin, err := exec.LookPath("tmux"); err == nil {
		sock := "nerv-test-esc-" + filepath.Base(home)
		t.Cleanup(func() {
			_ = exec.Command(tmuxBin, "-L", sock, "kill-server").Run()
		})
		startCmd := exec.Command(tmuxBin, "-L", sock, "-f", tmuxConf, "new-session", "-d", "-s", "t")
		if out, err := startCmd.CombinedOutput(); err != nil {
			t.Fatalf("真实 tmux 加载转义后 .tmux.conf 失败: %v\n输出: %s\n配置:\n%s", err, string(out), content)
		}
		lkOut, err := exec.Command(tmuxBin, "-L", sock, "list-keys", "-T", "prefix", "N").CombinedOutput()
		if err != nil {
			t.Fatalf("tmux list-keys 查询失败: %v (%s)", err, string(lkOut))
		}
		if realHome := os.Getenv("HOME"); realHome != "" && strings.Contains(string(lkOut), realHome) {
			t.Fatalf("tmux 错误展开了路径中的 $HOME 为 %q: %s", realHome, string(lkOut))
		}
		if !strings.Contains(string(lkOut), "$HOME") {
			t.Fatalf("tmux 绑定命令中丢失了字面量 $HOME: %s", string(lkOut))
		}
	}

	code, _, errOut = runCLI(app, "install", "tmux", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("特殊路径 uninstall tmux 失败 code=%d err=%s", code, errOut)
	}
	afterUninstall, _ := os.ReadFile(tmuxConf)
	if strings.Contains(string(afterUninstall), "nerv managed") {
		t.Fatalf("卸载后仍残留 tmux 托管块:\n%s", string(afterUninstall))
	}
}

// TestInstallTmuxHotReloadOutsideTmuxEnv 验证脱离 $TMUX 会话时自动探测默认 tmux server 并热重载（且 --home/--dry-run 仍严格隔离）。
func TestInstallTmuxHotReloadOutsideTmuxEnv(t *testing.T) {
	nervctlPath := createFakeNervctl(t, t.TempDir())

	t.Run("outside_tmux_server_running_reloads", func(t *testing.T) {
		fakeRealHome := t.TempDir()
		t.Setenv("HOME", fakeRealHome)
		runner := &mockTermRunner{
			handler: func(_ string, args []string) ([]byte, error) {
				if len(args) == 1 && args[0] == "list-sessions" {
					return []byte("main: 1 windows\n"), nil
				}
				return nil, nil
			},
		}
		probe := fakeProbe(map[string]string{}, map[string]string{"tmux": "/usr/bin/tmux"}, fakeRealHome)
		app := newTestApp(nil, false)
		app.TermRunner = runner
		app.TermProbe = &probe

		code, _, errOut := runCLI(app, "install", "tmux", "--nervctl", nervctlPath)
		if code != clitui.ExitOK {
			t.Fatalf("脱离 $TMUX 安装失败: code=%d err=%s", code, errOut)
		}
		calls := runner.snapshotCalls()
		var seenList, seenSource bool
		for _, c := range calls {
			if c.Name == "/usr/bin/tmux" && len(c.Args) == 1 && c.Args[0] == "list-sessions" {
				seenList = true
			}
			if c.Name == "/usr/bin/tmux" && len(c.Args) == 2 && c.Args[0] == "source-file" && c.Args[1] == filepath.Join(fakeRealHome, ".tmux.conf") {
				seenSource = true
			}
		}
		if !seenList || !seenSource {
			t.Fatalf("脱离 $TMUX 且运行中 tmux server 应执行 list-sessions + source-file，实际: %+v", calls)
		}
	})

	t.Run("outside_tmux_no_server_skips_source_file", func(t *testing.T) {
		fakeRealHome := t.TempDir()
		t.Setenv("HOME", fakeRealHome)
		runner := &mockTermRunner{
			handler: func(_ string, args []string) ([]byte, error) {
				if len(args) == 1 && args[0] == "list-sessions" {
					return nil, errors.New("no server running")
				}
				return nil, nil
			},
		}
		probe := fakeProbe(map[string]string{}, map[string]string{"tmux": "/usr/bin/tmux"}, fakeRealHome)
		app := newTestApp(nil, false)
		app.TermRunner = runner
		app.TermProbe = &probe

		code, _, errOut := runCLI(app, "install", "tmux", "--nervctl", nervctlPath)
		if code != clitui.ExitOK {
			t.Fatalf("无运行中 tmux server 时安装应成功: code=%d err=%s", code, errOut)
		}
		for _, c := range runner.snapshotCalls() {
			if len(c.Args) > 0 && c.Args[0] == "source-file" {
				t.Fatalf("无运行中 tmux server 时不应调用 source-file: %+v", runner.snapshotCalls())
			}
		}
	})

	t.Run("isolated_home_and_dry_run_never_touch_host_tmux", func(t *testing.T) {
		runner := &mockTermRunner{}
		isoHome := t.TempDir()
		probe := fakeProbe(map[string]string{}, map[string]string{"tmux": "/usr/bin/tmux"}, isoHome)
		app := newTestApp(nil, false)
		app.TermRunner = runner
		app.TermProbe = &probe

		if code, _, errOut := runCLI(app, "install", "tmux", "--home", isoHome, "--nervctl", nervctlPath); code != clitui.ExitOK {
			t.Fatalf("--home 安装失败: code=%d err=%s", code, errOut)
		}
		fakeRealHome := t.TempDir()
		t.Setenv("HOME", fakeRealHome)
		if code, _, errOut := runCLI(app, "install", "tmux", "--dry-run", "--nervctl", nervctlPath); code != clitui.ExitOK {
			t.Fatalf("--dry-run 安装失败: code=%d err=%s", code, errOut)
		}
		if len(runner.snapshotCalls()) != 0 {
			t.Fatalf("--home 与 --dry-run 严禁触碰宿主机 tmux，实际调用: %+v", runner.snapshotCalls())
		}
	})
}
