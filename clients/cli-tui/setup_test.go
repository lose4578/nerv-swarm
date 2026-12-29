package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	clitui "github.com/nerv-project/nerv/clients/cli-tui"
)

func TestSetupAutoDetectOnlyInstalledTargetsNoJunkDirs(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	nervctlPath := createFakeNervctl(t, binDir)

	// 模拟本机仅安装了 herdr（PATH）、codex（PATH），以及通过 ~/.claude.json 存在的 claude；
	// tmux、antigravity、opencode、pi 均未安装，绝不得为其建目录。
	claudeCfg := filepath.Join(home, ".claude.json")
	if err := os.WriteFile(claudeCfg, []byte(`{"userID":"keep-me"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	probe := fakeProbe(
		map[string]string{},
		map[string]string{"herdr": "/usr/local/bin/herdr", "codex": "/usr/local/bin/codex"},
		home,
	)
	app := newTestApp(nil, true)
	app.TermProbe = &probe

	// 使用 -y 在 TTY 下直接执行并验证高信噪比中文总结
	code, out, errOut := runCLI(app, "setup", "-y", "--home", home, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("setup -y 失败 code=%d err=%s", code, errOut)
	}
	for _, want := range []string{
		"NERV 一键环境配置完成",
		"已配置终端:",
		"herdr",
		"已配置 Agent:",
		"claude, codex",
		"触碰文件数:",
		"6 个",
		"下一步只需记住 2 件事",
		"① 在 Agent 对话里直接干活",
		"② 按 Alt+N 或敲 nervctl 打开控制台",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("setup 中文总结缺少 %q:\n%s", want, out)
		}
	}

	// 验证已安装目标配置到位且仅精简落盘（无 L4 子 Skill）
	assertEntrySkillInstalled(t, filepath.Join(home, ".claude", "commands", "nerv.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".claude", "skills"))
	assertEntrySkillInstalled(t, filepath.Join(home, ".codex", "skills", "nerv", "SKILL.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".codex", "skills"))
	if _, err := os.Stat(filepath.Join(home, ".config", "herdr", "config.toml")); err != nil {
		t.Fatalf("未生成 herdr config.toml: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")); err != nil {
		t.Fatalf("未生成 herdr 插件清单: %v", err)
	}

	// 验证未安装目标绝对没有被乱建目录或文件
	for _, forbidden := range []string{
		filepath.Join(home, ".tmux.conf"),
		filepath.Join(home, ".gemini"),
		filepath.Join(home, ".config", "opencode"),
		filepath.Join(home, ".pi"),
	} {
		if _, err := os.Stat(forbidden); !os.IsNotExist(err) {
			t.Fatalf("绝不能为未安装工具创建路径: %s", forbidden)
		}
	}

	// 重复执行必须幂等：触碰文件数为 0 个
	code, out2, errOut := runCLI(app, "setup", "-y", "--home", home, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("二次 setup 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out2, "0 个（6 个托管文件已是最新）") {
		t.Fatalf("二次 setup 应报告 0 个触碰文件且 6 个托管文件最新，实际:\n%s", out2)
	}
}

func TestSetupTerminalPriorityTargetFilterAndEmptyDetectionError(t *testing.T) {
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	nervctlPath := createFakeNervctl(t, binDir)

	// 1. 同时存在 herdr 与 tmux 时，herdr 排第一、tmux 排第二
	homeBoth := t.TempDir()
	probeBoth := fakeProbe(
		map[string]string{},
		map[string]string{"tmux": "/usr/bin/tmux", "herdr": "/usr/bin/herdr", "agy": "/usr/bin/agy"},
		homeBoth,
	)
	app := newTestApp(nil, false)
	app.TermProbe = &probeBoth

	code, out, errOut := runCLI(app, "setup", "--home", homeBoth, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("setup 失败 code=%d err=%s", code, errOut)
	}
	var rep struct {
		TerminalTargets []string `json:"terminal_targets"`
		AgentTargets    []string `json:"agent_targets"`
		TouchedFiles    int      `json:"touched_files"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("解析 setup JSON 失败: %v\n%s", err, out)
	}
	if !slices.Equal(rep.TerminalTargets, []string{"herdr", "tmux"}) {
		t.Fatalf("终端优先级应为 herdr 优先、tmux 次之，实际: %v", rep.TerminalTargets)
	}
	if !slices.Equal(rep.AgentTargets, []string{"antigravity"}) {
		t.Fatalf("agy 应探测映射为 antigravity，实际: %v", rep.AgentTargets)
	}
	// herdr(2) + tmux(1) + antigravity(2) = 5 个文件
	if rep.TouchedFiles != 5 {
		t.Fatalf("期望触碰 5 个文件，实际 %d", rep.TouchedFiles)
	}

	// 2. --target 显式筛选（含别名 agy、去重与顺序），仅配置指定目标
	homeFilter := t.TempDir()
	app.TermProbe = &probeBoth
	code, out, errOut = runCLI(app, "setup", "--target", "codex,herdr,codex,agy", "--home", homeFilter, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("setup --target 失败 code=%d err=%s", code, errOut)
	}
	rep = struct {
		TerminalTargets []string `json:"terminal_targets"`
		AgentTargets    []string `json:"agent_targets"`
		TouchedFiles    int      `json:"touched_files"`
	}{}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(rep.TerminalTargets, []string{"herdr"}) || !slices.Equal(rep.AgentTargets, []string{"codex", "antigravity"}) {
		t.Fatalf("--target 解析结果不符: term=%v agent=%v", rep.TerminalTargets, rep.AgentTargets)
	}
	if _, err := os.Stat(filepath.Join(homeFilter, ".tmux.conf")); !os.IsNotExist(err) {
		t.Fatal("未在 --target 中的 tmux 不应被配置")
	}

	// 3. 本机未探测到任何终端或 Agent 时返回 ExitPreconditionFailed
	homeEmpty := t.TempDir()
	probeEmpty := fakeProbe(map[string]string{}, map[string]string{}, homeEmpty)
	app.TermProbe = &probeEmpty
	code, _, errOut = runCLI(app, "setup", "--home", homeEmpty)
	if code != clitui.ExitPreconditionFailed || !strings.Contains(errOut, "no_targets_detected") {
		t.Fatalf("无目标探测应返回 ExitPreconditionFailed(no_targets_detected)，实际 code=%d err=%s", code, errOut)
	}

	// 4. 非法 --target 与额外位置参数报错
	code, _, _ = runCLI(app, "setup", "--target", "unknown-tool", "--home", homeEmpty)
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("非法 --target 应返回 ExitInvalidArgument，实际 %d", code)
	}
	code, _, _ = runCLI(app, "setup", "extra-pos", "--home", homeEmpty)
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("setup 额外位置参数应返回 ExitInvalidArgument，实际 %d", code)
	}
}

func TestSetupDryRunAndInteractiveTTYConfirmation(t *testing.T) {
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	nervctlPath := createFakeNervctl(t, binDir)

	// 1. --dry-run 绝不写盘
	homeDry := t.TempDir()
	probe := fakeProbe(map[string]string{}, map[string]string{"codex": "/usr/bin/codex", "tmux": "/usr/bin/tmux"}, homeDry)
	app := newTestApp(nil, true)
	app.TermProbe = &probe

	code, out, errOut := runCLI(app, "setup", "--dry-run", "--home", homeDry, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("setup --dry-run 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "[dry-run 预览]") || !strings.Contains(out, "codex") || !strings.Contains(out, "tmux") {
		t.Fatalf("dry-run 输出异常:\n%s", out)
	}
	if entries, err := os.ReadDir(homeDry); err != nil || len(entries) != 0 {
		t.Fatalf("dry-run 不应写入任何文件，实际 %d 项 err=%v", len(entries), err)
	}

	// 2. 交互式 TTY 输入 n 取消：不修改磁盘
	homeCancel := t.TempDir()
	probeCancel := fakeProbe(map[string]string{}, map[string]string{"codex": "/usr/bin/codex"}, homeCancel)
	appCancel := newTestApp(nil, true)
	appCancel.TermProbe = &probeCancel
	appCancel.IO.In = strings.NewReader("n\n")

	code, out, errOut = runCLI(appCancel, "setup", "--home", homeCancel, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("TTY 取消应以 0 退出: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "确认应用以上变更？[Y/n]") || !strings.Contains(out, "已取消，未修改任何文件") {
		t.Fatalf("TTY 取消输出不符:\n%s", out)
	}
	if entries, err := os.ReadDir(homeCancel); err != nil || len(entries) != 0 {
		t.Fatalf("TTY 取消后不应落盘任何文件，实际 %d 项", len(entries))
	}

	// 3. 交互式 TTY 直接 EOF（如 Ctrl-D）按取消处理
	appCancel.IO.In = strings.NewReader("")
	code, out, _ = runCLI(appCancel, "setup", "--home", homeCancel, "--nervd", nervdPath)
	if code != clitui.ExitOK || !strings.Contains(out, "已取消，未修改任何文件") {
		t.Fatalf("TTY 纯 EOF 应按取消处理: code=%d out=%s", code, out)
	}
	if entries, _ := os.ReadDir(homeCancel); len(entries) != 0 {
		t.Fatalf("TTY 纯 EOF 后不应落盘文件")
	}

	// 4. 交互式 TTY 输入回车确认：正常落盘
	appCancel.IO.In = strings.NewReader("\n")
	code, out, errOut = runCLI(appCancel, "setup", "--home", homeCancel, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("TTY 回车确认失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "NERV 一键环境配置完成") {
		t.Fatalf("TTY 确认后缺少总结:\n%s", out)
	}
	assertEntrySkillInstalled(t, filepath.Join(homeCancel, ".codex", "skills", "nerv", "SKILL.md"))
}

func TestSetupUninstallCleansAgentsTerminalsAndHooksZeroResidue(t *testing.T) {
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	nervctlPath := createFakeNervctl(t, binDir)

	// 同时验证两种安装顺序下（先 setup 后 hooks / 先 hooks 后 setup）codex 共享 config.toml 与 opencode 共享 opencode.json 的零残留卸载。
	for _, hookFirst := range []bool{false, true} {
		name := "setup_then_hooks"
		if hookFirst {
			name = "hooks_then_setup"
		}
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			codexCfg := filepath.Join(home, ".codex", "config.toml")
			if err := os.MkdirAll(filepath.Dir(codexCfg), 0o755); err != nil {
				t.Fatal(err)
			}
			origCodex := "# 保留用户 Codex 配置\nmodel = \"gpt-5.4\"\n"
			if err := os.WriteFile(codexCfg, []byte(origCodex), 0o644); err != nil {
				t.Fatal(err)
			}

			ocCfg := filepath.Join(home, ".config", "opencode", "opencode.json")
			if err := os.MkdirAll(filepath.Dir(ocCfg), 0o755); err != nil {
				t.Fatal(err)
			}
			origOC := `{"provider":"openai"}` + "\n"
			if err := os.WriteFile(ocCfg, []byte(origOC), 0o644); err != nil {
				t.Fatal(err)
			}

			probe := fakeProbe(
				map[string]string{},
				map[string]string{
					"herdr":    "/usr/bin/herdr",
					"tmux":     "/usr/bin/tmux",
					"claude":   "/usr/bin/claude",
					"codex":    "/usr/bin/codex",
					"opencode": "/usr/bin/opencode",
				},
				home,
			)
			app := newTestApp(nil, false)
			app.TermProbe = &probe

			runHooksInstall := func() {
				for _, h := range []string{"claude", "codex", "opencode", "dsh"} {
					if code, _, errOut := runCLI(app, "hooks", "install", h, "--home", home); code != clitui.ExitOK {
						t.Fatalf("hooks install %s 失败 code=%d err=%s", h, code, errOut)
					}
				}
			}
			runSetupInstall := func() {
				if code, _, errOut := runCLI(app, "setup", "--with-subskills", "--home", home, "--nervd", nervdPath, "--nervctl", nervctlPath); code != clitui.ExitOK {
					t.Fatalf("setup --with-subskills 失败 code=%d err=%s", code, errOut)
				}
			}

			if hookFirst {
				runHooksInstall()
				runSetupInstall()
			} else {
				runSetupInstall()
				runHooksInstall()
			}

			// 1. 先执行 setup --uninstall --dry-run：必须预览包含 hook/terminal/agent 清理且不改动磁盘
			code, dryOut, errOut := runCLI(app, "setup", "--uninstall", "--dry-run", "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("setup --uninstall --dry-run 失败 code=%d err=%s", code, errOut)
			}
			var dryRep struct {
				Mode         string   `json:"mode"`
				DryRun       bool     `json:"dry_run"`
				HooksCleaned []string `json:"hooks_cleaned"`
				TouchedFiles int      `json:"touched_files"`
			}
			if err := json.Unmarshal([]byte(dryOut), &dryRep); err != nil {
				t.Fatalf("解析 dry-run uninstall 输出失败: %v\n%s", err, dryOut)
			}
			if dryRep.Mode != "uninstall" || !dryRep.DryRun || len(dryRep.HooksCleaned) != 4 || dryRep.TouchedFiles == 0 {
				t.Fatalf("dry-run uninstall 摘要不符: %+v", dryRep)
			}
			// 确认 dry-run 未删文件
			if _, err := os.Stat(filepath.Join(home, ".dsh", "config.toml")); err != nil {
				t.Fatalf("dry-run 不应删除 dsh hook 文件: %v", err)
			}

			// 2. 真实执行 setup --uninstall（即使 PATH 为空也能清理干净）
			emptyProbe := fakeProbe(map[string]string{}, map[string]string{}, home)
			app.TermProbe = &emptyProbe
			code, out, errOut := runCLI(app, "setup", "--uninstall", "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("setup --uninstall 失败 code=%d err=%s", code, errOut)
			}
			var unRep struct {
				HooksCleaned    []string `json:"hooks_cleaned"`
				TerminalTargets []string `json:"terminal_targets"`
				AgentTargets    []string `json:"agent_targets"`
			}
			if err := json.Unmarshal([]byte(out), &unRep); err != nil {
				t.Fatalf("解析 uninstall JSON 失败: %v\n%s", err, out)
			}
			if !slices.Equal(unRep.HooksCleaned, []string{"claude", "codex", "opencode", "dsh"}) {
				t.Fatalf("HooksCleaned 列表不符: %v", unRep.HooksCleaned)
			}
			if !slices.Equal(unRep.TerminalTargets, []string{"herdr", "tmux"}) {
				t.Fatalf("TerminalTargets 卸载列表不符: %v", unRep.TerminalTargets)
			}

			// 校验零残留：Codex 完整复原、OpenCode 无 nerv/hook、Claude/DSH hook 文件清除、Herdr/Tmux 标记清除、全部 Skill/L4 清除
			gotCodex, _ := os.ReadFile(codexCfg)
			if string(gotCodex) != origCodex {
				t.Fatalf("卸载后 Codex config.toml 未完全还原:\nwant=%q\ngot =%q", origCodex, string(gotCodex))
			}
			gotOC, _ := os.ReadFile(ocCfg)
			if strings.Contains(string(gotOC), "nerv") || strings.Contains(string(gotOC), "nerv_managed_hook") {
				t.Fatalf("卸载后 opencode.json 仍残留 NERV 配置:\n%s", string(gotOC))
			}
			if !strings.Contains(string(gotOC), `"provider"`) {
				t.Fatalf("卸载破坏了 opencode.json 原有配置:\n%s", string(gotOC))
			}
			for _, removedPath := range []string{
				filepath.Join(home, ".claude", "settings.json"),
				filepath.Join(home, ".claude", "commands", "nerv.md"),
				filepath.Join(home, ".dsh", "config.toml"),
				filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml"),
			} {
				if _, err := os.Stat(removedPath); !os.IsNotExist(err) {
					t.Fatalf("卸载后仍残留托管文件: %s", removedPath)
				}
			}
			assertSkillBundleRemoved(t, filepath.Join(home, ".claude", "skills"))
			assertSkillBundleRemoved(t, filepath.Join(home, ".codex", "skills"))
			assertSkillBundleRemoved(t, filepath.Join(home, ".config", "opencode", "skills"))
			herdrBytes, _ := os.ReadFile(filepath.Join(home, ".config", "herdr", "config.toml"))
			if strings.Contains(string(herdrBytes), "nerv:managed") {
				t.Fatalf("herdr config.toml 仍残留托管标记:\n%s", string(herdrBytes))
			}
			tmuxBytes, _ := os.ReadFile(filepath.Join(home, ".tmux.conf"))
			if strings.Contains(string(tmuxBytes), "nerv managed") {
				t.Fatalf(".tmux.conf 仍残留托管围栏:\n%s", string(tmuxBytes))
			}

			// 3. 再次运行 setup --uninstall（表格模式）幂等且返回友好提示
			ttyApp := newTestApp(nil, true)
			ttyApp.TermProbe = &emptyProbe
			code, repeatOut, errOut := runCLI(ttyApp, "setup", "--uninstall", "--home", home)
			if code != clitui.ExitOK || !strings.Contains(repeatOut, "未发现需要卸载的 NERV 托管配置") {
				t.Fatalf("重复 uninstall 应幂等成功: code=%d out=%q err=%q", code, repeatOut, errOut)
			}
		})
	}
}

func TestNoArgTTYLaunchesInteractiveTUIAndUIAlias(t *testing.T) {
	now := time.Unix(1760000000, 0)
	stub := &boardTestStub{repoA: "/repo/a", repoB: "/repo/b", pendingCards: 1, now: now}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 1. 无参且处于交互式 TTY（Out+In 均为 TTY）时直接进入交互式看板 TUI
	tuiApp := newTestApp(ts, true)
	tuiApp.NowUnix = func() int64 { return now.Unix() }
	tuiApp.IO.In = strings.NewReader("q")
	code, out, errOut := runCLI(tuiApp, "--endpoint", ts.URL)
	if code != clitui.ExitOK {
		t.Fatalf("无参交互 TTY 启动 TUI 失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "\x1b[?1049h") || !strings.Contains(out, "\x1b[?1049l") || !strings.Contains(out, "sw-alpha") {
		t.Fatalf("无参交互 TTY 未进入全屏看板 TUI，输出片段: %q", out[:min(200, len(out))])
	}

	// 2. `nervctl ui` 作为 `board` 的完全等价别名
	pipeApp := newTestApp(ts, false)
	pipeApp.NowUnix = func() int64 { return now.Unix() }
	code, uiOut, errOut := runCLI(pipeApp, "--endpoint", ts.URL, "ui", "--json")
	if code != clitui.ExitOK {
		t.Fatalf("nervctl ui --json 失败: code=%d err=%s", code, errOut)
	}
	var snap clitui.BoardSnapshot
	if err := json.Unmarshal([]byte(uiOut), &snap); err != nil || snap.SelectedSwarmID == "" {
		t.Fatalf("nervctl ui --json 未返回有效看板快照: err=%v out=%s", err, uiOut)
	}

	// 3. 非 TTY / 无输入流 / 显式 --json / 真实管道 Stdin：绝不误入 TUI，保持打印帮助并返回 ExitInvalidArgument
	code, helpOut, _ := runCLI(pipeApp)
	if code != clitui.ExitInvalidArgument || !strings.Contains(helpOut, "核心常用") {
		t.Fatalf("非 TTY 无参应打印帮助并返回 ExitInvalidArgument: code=%d out=%s", code, helpOut)
	}

	// ForceTTY=true 但 IO.In == nil（常见单测构造）：不得误入 TUI 卡死
	noInApp := newTestApp(ts, true)
	code, helpOut, _ = runCLI(noInApp, "--endpoint", ts.URL)
	if code != clitui.ExitInvalidArgument || !strings.Contains(helpOut, "核心常用") {
		t.Fatalf("无 IO.In 时不得误入 TUI: code=%d out=%s", code, helpOut)
	}

	// 显式 --json 即使在 TTY 下也不得进 TUI
	jsonTTYApp := newTestApp(ts, true)
	jsonTTYApp.IO.In = strings.NewReader("q")
	code, helpOut, _ = runCLI(jsonTTYApp, "--json")
	if code != clitui.ExitInvalidArgument || !strings.Contains(helpOut, "核心常用") {
		t.Fatalf("--json 下无参不得进入 TUI: code=%d out=%s", code, helpOut)
	}

	// 真实 os.Pipe()（ForceTTY == nil）：验证非终端管道不误入 TUI
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	defer pr.Close()
	var outBuf, errBuf bytes.Buffer
	realPipeApp := clitui.NewApp(clitui.IOStreams{In: pr, Out: &outBuf, Err: &errBuf})
	code = realPipeApp.Run(context.Background(), nil)
	if code != clitui.ExitInvalidArgument || !strings.Contains(outBuf.String(), "核心常用") {
		t.Fatalf("真实管道输入无参应返回 ExitInvalidArgument 并打印帮助: code=%d out=%s", code, outBuf.String())
	}
}
