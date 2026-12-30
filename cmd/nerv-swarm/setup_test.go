package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
)

func newTestSetupEnv(t *testing.T, home string, installedBins map[string]string, extraEnv map[string]string) setupEnv {
	t.Helper()
	return setupEnv{
		homeDir: home,
		getenv: func(k string) string {
			return extraEnv[k]
		},
		lookPath: func(name string) (string, error) {
			if p, ok := installedBins[name]; ok {
				return p, nil
			}
			return "", os.ErrNotExist
		},
	}
}

func TestSetupDetectAndInteractiveToggle(t *testing.T) {
	home := t.TempDir()
	// 预先写入用户个人配置，验证 setup 不会破坏已有个人 MCP
	if err := os.WriteFile(filepath.Join(home, ".claude.json"), []byte(`{"mcpServers":{"drawio":{"command":"npx"}}}`), 0o600); err != nil {
		t.Fatalf("写入 .claude.json 失败: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o755); err != nil {
		t.Fatalf("创建 .codex 目录失败: %v", err)
	}
	origCodex := "# 个人保留注释\nmodel = \"gpt-5\"\n\n[mcp_servers.serena]\ncommand = \"uvx\"\nargs = [\"serena\"]\n"
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte(origCodex), 0o600); err != nil {
		t.Fatalf("写入 config.toml 失败: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".gemini", "antigravity"), 0o755); err != nil {
		t.Fatalf("创建 antigravity 目录失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".gemini", "antigravity", "mcp_config.json"), []byte(`{"mcpServers":{"cloudflare":{"serverUrl":"https://mcp.cloudflare.com/mcp"}}}`), 0o600); err != nil {
		t.Fatalf("写入旧 antigravity mcp_config.json 失败: %v", err)
	}

	env := newTestSetupEnv(t, home, map[string]string{
		"claude":   "/usr/local/bin/claude",
		"codex":    "/usr/local/bin/codex",
		"agy":      "/usr/local/bin/agy",
		"opencode": "/usr/local/bin/opencode",
	}, nil)

	// 模拟用户方向键交互：检测到 1(claude), 2(codex), 3(antigravity), 4(opencode) 默认全选；
	// 按 ↓ 三次移到 OpenCode，按 Space 取消勾选，再按 Enter 确认安装前 3 项。
	stdin := strings.NewReader("\x1b[B\x1b[B\x1b[B \r")
	var stdout, stderr bytes.Buffer
	binPath := filepath.Join(home, ".local", "bin", "nerv-swarm")

	if err := runSetupWithEnv(context.Background(), []string{"--binary", binPath}, env, stdin, &stdout, &stderr); err != nil {
		t.Fatalf("runSetupWithEnv 失败: %v (stderr=%s)", err, stderr.String())
	}

	// 验证默认全选展示与方向键操作提示
	outStr := stdout.String()
	if !strings.Contains(outStr, "● Claude Code") || !strings.Contains(outStr, "● OpenCode") || !strings.Contains(outStr, "○ Pi") || !strings.Contains(outStr, "↑/↓ 移动") {
		t.Fatalf("交互界面输出不符合预期:\n%s", outStr)
	}

	// 1. 验证 Claude Code 保留个人 MCP drawio 并新增 nerv-swarm
	claudeRaw, err := os.ReadFile(filepath.Join(home, ".claude.json"))
	if err != nil {
		t.Fatalf("读取 .claude.json 失败: %v", err)
	}
	var claudeDoc map[string]any
	if err := json.Unmarshal(claudeRaw, &claudeDoc); err != nil {
		t.Fatalf("解析 .claude.json 失败: %v", err)
	}
	cServers := claudeDoc["mcpServers"].(map[string]any)
	if _, ok := cServers["drawio"]; !ok {
		t.Fatalf("原有个人 MCP drawio 丢失: %s", string(claudeRaw))
	}
	cNerv := cServers["nerv-swarm"].(map[string]any)
	if cNerv["command"] != binPath || cNerv["type"] != "stdio" {
		t.Fatalf("Claude nerv-swarm 条目不匹配: %+v", cNerv)
	}

	// 2. 验证 Codex 手术式 TOML 完整保留个人注释与 [mcp_servers.serena]
	codexRaw, err := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if err != nil {
		t.Fatalf("读取 config.toml 失败: %v", err)
	}
	codexStr := string(codexRaw)
	if !strings.Contains(codexStr, "# 个人保留注释") || !strings.Contains(codexStr, "[mcp_servers.serena]") {
		t.Fatalf("Codex 原注释或个人 MCP 被破坏:\n%s", codexStr)
	}
	var codexDoc struct {
		MCPServers map[string]struct {
			Command        string   `toml:"command"`
			Args           []string `toml:"args"`
			ToolTimeoutSec int      `toml:"tool_timeout_sec"`
		} `toml:"mcp_servers"`
	}
	if _, err := toml.Decode(codexStr, &codexDoc); err != nil {
		t.Fatalf("生成的 config.toml 语法非法: %v\n%s", err, codexStr)
	}
	if codexDoc.MCPServers["nerv_swarm"].Command != binPath ||
		len(codexDoc.MCPServers["nerv_swarm"].Args) != 2 ||
		codexDoc.MCPServers["nerv_swarm"].Args[0] != "mcp" ||
		codexDoc.MCPServers["nerv_swarm"].Args[1] != "--static-tools" ||
		codexDoc.MCPServers["nerv_swarm"].ToolTimeoutSec != 600 {
		t.Fatalf("Codex nerv_swarm TOML 节异常: %+v", codexDoc.MCPServers["nerv_swarm"])
	}
	if _, hasOld := codexDoc.MCPServers["nerv-swarm"]; hasOld {
		t.Fatalf("Codex 不应保留旧键 nerv-swarm:\n%s", codexStr)
	}

	// 3. 验证 Antigravity 主配置与已存在的旧版镜像同步写入且保留 cloudflare
	for _, p := range []string{
		filepath.Join(home, ".gemini", "config", "mcp_config.json"),
		filepath.Join(home, ".gemini", "antigravity", "mcp_config.json"),
	} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("读取 %s 失败: %v", p, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("解析 %s 失败: %v", p, err)
		}
		servers := doc["mcpServers"].(map[string]any)
		if _, ok := servers["nerv-swarm"]; !ok {
			t.Fatalf("%s 缺少 nerv-swarm 条目: %s", p, string(raw))
		}
	}

	// 3.5 验证 /nerv 快捷入口文件同步写入（且取消的 OpenCode 未写入）
	for _, p := range []string{
		filepath.Join(home, ".claude", "commands", "nerv.md"),
		filepath.Join(home, ".codex", "skills", "nerv", "SKILL.md"),
		filepath.Join(home, ".gemini", "config", "skills", "nerv", "SKILL.md"),
	} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("缺少 /nerv 快捷入口文件 %s: %v", p, err)
		}
		if !strings.Contains(string(raw), nervEntryManagedMarker) || !strings.Contains(string(raw), `nerv(action="start"`) {
			t.Fatalf("入口文件 %s 缺少托管标记或启动指令", p)
		}
	}

	// 4. 验证用户取消的 OpenCode 未写入
	if _, err := os.Stat(filepath.Join(home, ".config", "opencode", "opencode.json")); !os.IsNotExist(err) {
		t.Fatalf("已取消的 OpenCode 不应创建配置文件")
	}
	if _, err := os.Stat(filepath.Join(home, ".config", "opencode", "commands", "nerv.md")); !os.IsNotExist(err) {
		t.Fatalf("已取消的 OpenCode 不应创建 /nerv 命令文件")
	}

	// 5. 再次 --yes 幂等执行，已配置项应返回 unchanged
	var stdout2, stderr2 bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--agents", "claude,codex", "--binary", binPath, "--json"}, env, strings.NewReader(""), &stdout2, &stderr2); err != nil {
		t.Fatalf("幂等重跑失败: %v", err)
	}
	var rep setupReport
	if err := json.Unmarshal(stdout2.Bytes(), &rep); err != nil {
		t.Fatalf("解析 JSON 输出失败: %v", err)
	}
	for _, ch := range rep.Changes {
		if ch.Action != "unchanged" {
			t.Fatalf("幂等重跑预期 unchanged，实际: %+v", ch)
		}
	}

	// 6. 卸载仅移除 nerv-swarm 与托管 /nerv 入口，完整保留个人 MCP 与注释
	var stdout3, stderr3 bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--uninstall", "--yes", "--binary", binPath}, env, strings.NewReader(""), &stdout3, &stderr3); err != nil {
		t.Fatalf("卸载失败: %v", err)
	}
	codexAfter, _ := os.ReadFile(filepath.Join(home, ".codex", "config.toml"))
	if strings.Contains(string(codexAfter), "[mcp_servers.nerv_swarm]") || strings.Contains(string(codexAfter), "[mcp_servers.nerv-swarm]") {
		t.Fatalf("卸载后仍残留 nerv_swarm/nerv-swarm:\n%s", string(codexAfter))
	}
	if !strings.Contains(string(codexAfter), "# 个人保留注释") || !strings.Contains(string(codexAfter), "[mcp_servers.serena]") {
		t.Fatalf("卸载破坏了原有 Codex 配置:\n%s", string(codexAfter))
	}
	claudeAfter, _ := os.ReadFile(filepath.Join(home, ".claude.json"))
	if strings.Contains(string(claudeAfter), "nerv-swarm") || !strings.Contains(string(claudeAfter), "drawio") {
		t.Fatalf("卸载后 .claude.json 异常:\n%s", string(claudeAfter))
	}
	for _, p := range []string{
		filepath.Join(home, ".claude", "commands", "nerv.md"),
		filepath.Join(home, ".codex", "skills", "nerv", "SKILL.md"),
		filepath.Join(home, ".gemini", "config", "skills", "nerv", "SKILL.md"),
	} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("卸载后仍残留托管入口文件: %s", p)
		}
	}
}

func TestSetupOpenCodePiAndDryRunSkip(t *testing.T) {
	home := t.TempDir()
	env := newTestSetupEnv(t, home, map[string]string{
		"opencode": "/usr/local/bin/opencode",
		"pi":       "/usr/local/bin/pi",
	}, nil)
	binPath := "/usr/local/bin/nerv-swarm"

	// dry-run 不应落盘
	var outDry bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--yes", "--dry-run", "--binary", binPath}, env, strings.NewReader(""), &outDry, &bytes.Buffer{}); err != nil {
		t.Fatalf("dry-run 失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".config", "opencode", "opencode.json")); !os.IsNotExist(err) {
		t.Fatalf("dry-run 不应写入 opencode.json")
	}

	// 单独 Esc 跳过不落盘
	var outSkip bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--binary", binPath}, env, strings.NewReader("\x1b"), &outSkip, &bytes.Buffer{}); err != nil {
		t.Fatalf("交互 Esc 跳过失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".pi", "agent", "mcp.json")); !os.IsNotExist(err) {
		t.Fatalf("按 Esc 跳过后不应写入 mcp.json")
	}

	// Ctrl+C (0x03) 跳过不落盘
	if err := runSetupWithEnv(context.Background(), []string{"--binary", binPath}, env, strings.NewReader("\x03"), &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("交互 Ctrl+C 跳过失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(home, ".pi", "agent", "mcp.json")); !os.IsNotExist(err) {
		t.Fatalf("按 Ctrl+C 跳过后不应写入 mcp.json")
	}

	// 向上环绕 + Application Cursor 模式 (\x1bOA) + 'a' 全选/全不选测试
	statuses := detectSetupAgents(env)
	// env 检测到 opencode(3) 与 pi(4)，按 'a' 全选(5项) → 再按 'a' 全不选(0项) → 按 ↓ 移到第 5 项(pi) → Space 仅勾选 pi → Enter
	picked, err := promptSetupSelection(statuses, false, home, strings.NewReader("aa\x1b[B \r"), &bytes.Buffer{})
	if err != nil {
		t.Fatalf("方向键全选/切换失败: %v", err)
	}
	// 初始光标停在第一个已勾选的 opencode(3)，按 ↓ 到 pi(4)
	if len(picked) != 1 || picked[0].Spec.ID != "pi" {
		t.Fatalf("方向键选择结果不符，期望仅选 pi，实际: %+v", picked)
	}

	// 实写 opencode 与 pi
	var outApply bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--yes", "--binary", binPath}, env, strings.NewReader(""), &outApply, &bytes.Buffer{}); err != nil {
		t.Fatalf("写入 opencode/pi 失败: %v", err)
	}
	ocRaw, err := os.ReadFile(filepath.Join(home, ".config", "opencode", "opencode.json"))
	if err != nil {
		t.Fatalf("读取 opencode.json 失败: %v", err)
	}
	var ocDoc map[string]any
	if err := json.Unmarshal(ocRaw, &ocDoc); err != nil {
		t.Fatalf("解析 opencode.json 失败: %v", err)
	}
	if ocDoc["$schema"] != openCodeSchemaURL {
		t.Fatalf("opencode.json 缺少 $schema: %s", string(ocRaw))
	}
	ocEntry := ocDoc["mcp"].(map[string]any)["nerv-swarm"].(map[string]any)
	if ocEntry["type"] != "local" || ocEntry["enabled"] != true || ocEntry["timeout"] != float64(600000) {
		t.Fatalf("opencode MCP 条目异常: %+v", ocEntry)
	}

	piRaw, err := os.ReadFile(filepath.Join(home, ".pi", "agent", "mcp.json"))
	if err != nil {
		t.Fatalf("读取 pi mcp.json 失败: %v", err)
	}
	if !strings.Contains(string(piRaw), `"nerv-swarm"`) || !strings.Contains(string(piRaw), binPath) {
		t.Fatalf("pi mcp.json 内容异常: %s", string(piRaw))
	}
}

func TestSetupRejectsCorruptCodexTOML(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o755); err != nil {
		t.Fatalf("创建 .codex 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"), []byte("[broken toml ==="), 0o600); err != nil {
		t.Fatalf("写入损坏 TOML 失败: %v", err)
	}
	env := newTestSetupEnv(t, home, map[string]string{"codex": "/usr/local/bin/codex"}, nil)
	err := runSetupWithEnv(context.Background(), []string{"--agents", "codex", "--binary", "/usr/local/bin/nerv-swarm"}, env, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil {
		t.Fatalf("损坏的 TOML 应当明确报错拒绝覆盖")
	}
}

// TestSetupCodexMigrationFromLegacyKey 验证 Codex 从旧键 [mcp_servers.nerv-swarm] 平滑升级迁移至 [mcp_servers.nerv_swarm]
// 并写入 args = ["mcp", "--static-tools"]，同时兼容识别与卸载旧键、无损保留注释与其他个人 MCP。
func TestSetupCodexMigrationFromLegacyKey(t *testing.T) {
	home := t.TempDir()
	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatalf("创建 .codex 目录失败: %v", err)
	}
	cfgPath := filepath.Join(codexDir, "config.toml")
	legacyTOML := "# 个人保留注释\nmodel = \"gpt-5\"\n\n[mcp_servers.serena]\ncommand = \"uvx\"\nargs = [\"serena\"]\n\n[mcp_servers.nerv-swarm]\ncommand = \"/old/bin/nerv-swarm\"\nargs = [\"mcp\"]\ntool_timeout_sec = 600\n"
	if err := os.WriteFile(cfgPath, []byte(legacyTOML), 0o600); err != nil {
		t.Fatalf("写入旧版 config.toml 失败: %v", err)
	}

	env := newTestSetupEnv(t, home, map[string]string{"codex": "/usr/local/bin/codex"}, nil)

	// 1. 仅存在旧键 nerv-swarm 时，detectSetupAgents 必须识别为已配置。
	statuses := detectSetupAgents(env)
	foundCodex := false
	for _, st := range statuses {
		if st.Spec.ID == "codex" {
			foundCodex = true
			if !st.Configured {
				t.Fatalf("存在旧键 [mcp_servers.nerv-swarm] 时 isAgentMCPConfigured 应返回 true")
			}
		}
	}
	if !foundCodex {
		t.Fatal("detectSetupAgents 未返回 codex 条目")
	}

	// 2. 执行 setup 迁移：清理旧键 nerv-swarm，写入新键 nerv_swarm + ["--static-tools"]，保留注释与 serena。
	binPath := "/usr/local/bin/nerv-swarm"
	var outMig bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--agents", "codex", "--binary", binPath, "--json"}, env, strings.NewReader(""), &outMig, &bytes.Buffer{}); err != nil {
		t.Fatalf("Codex 迁移安装失败: %v", err)
	}
	rawAfter, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("读取迁移后 config.toml 失败: %v", err)
	}
	afterStr := string(rawAfter)
	if !strings.Contains(afterStr, "# 个人保留注释") || !strings.Contains(afterStr, "[mcp_servers.serena]") {
		t.Fatalf("迁移破坏了个人注释或 serena 节:\n%s", afterStr)
	}
	if strings.Contains(afterStr, "[mcp_servers.nerv-swarm]") {
		t.Fatalf("迁移后必须清理旧键 [mcp_servers.nerv-swarm]:\n%s", afterStr)
	}
	var doc struct {
		MCPServers map[string]struct {
			Command        string   `toml:"command"`
			Args           []string `toml:"args"`
			ToolTimeoutSec int      `toml:"tool_timeout_sec"`
		} `toml:"mcp_servers"`
	}
	if _, err := toml.Decode(afterStr, &doc); err != nil {
		t.Fatalf("迁移后 TOML 非法: %v\n%s", err, afterStr)
	}
	entry, ok := doc.MCPServers["nerv_swarm"]
	if !ok || entry.Command != binPath || len(entry.Args) != 2 || entry.Args[0] != "mcp" || entry.Args[1] != "--static-tools" || entry.ToolTimeoutSec != 600 {
		t.Fatalf("迁移后 [mcp_servers.nerv_swarm] 不符合预期: ok=%v entry=%+v", ok, entry)
	}

	// 3. 再次执行应幂等返回 unchanged。
	var outIdem bytes.Buffer
	if err := runSetupWithEnv(context.Background(), []string{"--agents", "codex", "--binary", binPath, "--json"}, env, strings.NewReader(""), &outIdem, &bytes.Buffer{}); err != nil {
		t.Fatalf("幂等重跑失败: %v", err)
	}
	var rep setupReport
	if err := json.Unmarshal(outIdem.Bytes(), &rep); err != nil {
		t.Fatalf("解析幂等报告失败: %v", err)
	}
	for _, ch := range rep.Changes {
		if ch.Action != "unchanged" {
			t.Fatalf("迁移后重跑应为 unchanged，实际: %+v", ch)
		}
	}

	// 4. 验证仅存在旧键 [mcp_servers.nerv-swarm] 时直接 --uninstall --yes 也能自动选中并干净移除。
	if err := os.WriteFile(cfgPath, []byte(legacyTOML), 0o600); err != nil {
		t.Fatalf("重写旧版 config.toml 失败: %v", err)
	}
	if err := runSetupWithEnv(context.Background(), []string{"--uninstall", "--yes", "--binary", binPath}, env, strings.NewReader(""), &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("卸载旧键失败: %v", err)
	}
	uninstalledRaw, _ := os.ReadFile(cfgPath)
	if strings.Contains(string(uninstalledRaw), "nerv-swarm") || strings.Contains(string(uninstalledRaw), "nerv_swarm") {
		t.Fatalf("卸载后仍残留 nerv 键:\n%s", string(uninstalledRaw))
	}
	if !strings.Contains(string(uninstalledRaw), "# 个人保留注释") || !strings.Contains(string(uninstalledRaw), "[mcp_servers.serena]") {
		t.Fatalf("卸载破坏了原有注释或 serena 节:\n%s", string(uninstalledRaw))
	}
}
