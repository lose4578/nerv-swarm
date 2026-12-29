package clitui_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	"github.com/nerv-project/nerv/sdk/go/skills"
)

func createFakeNervd(t *testing.T, dir string) string {
	t.Helper()
	p := filepath.Join(dir, "nervd")
	if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("创建测试用 fake nervd 失败: %v", err)
	}
	return p
}

func assertSkillBundleInstalled(t *testing.T, skillsRoot string) {
	t.Helper()
	coordPath := filepath.Join(skillsRoot, "nerv", "SKILL.md")
	coordBytes, err := os.ReadFile(coordPath)
	if err != nil {
		t.Fatalf("缺少 L2 技能文件 %s: %v", coordPath, err)
	}
	coordStr := string(coordBytes)
	if !strings.Contains(coordStr, "name: nerv\n") || !strings.Contains(coordStr, "# 你是 NERV Swarm 协调员") {
		t.Fatalf("L2 技能文件内容异常 %s:\n%s", coordPath, coordStr[:min(200, len(coordStr))])
	}
	for _, sub := range skills.AllSubSkills() {
		subPath := filepath.Join(skillsRoot, sub.Name, "SKILL.md")
		b, err := os.ReadFile(subPath)
		if err != nil {
			t.Fatalf("缺少 L4 子技能文件 %s: %v", subPath, err)
		}
		if strings.TrimRight(string(b), "\n") != sub.Content {
			t.Fatalf("L4 子技能 %s 内容与 sdk/go/skills 真源不一致", sub.Name)
		}
	}
}

func assertSkillBundleRemoved(t *testing.T, skillsRoot string) {
	t.Helper()
	names := []string{"nerv"}
	for _, sub := range skills.AllSubSkills() {
		names = append(names, sub.Name)
	}
	for _, name := range names {
		p := filepath.Join(skillsRoot, name, "SKILL.md")
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("卸载后残留 NERV 技能文件: %s", p)
		}
	}
}

func TestInstallClaudePreserveUninstallAndIdempotent(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	app := newTestApp(nil, false)

	// 预置真实结构的 ~/.claude.json（含其他顶层键、其他 MCP 服务器与 0600 权限）以及用户自有 Skill
	claudeJSONPath := filepath.Join(home, ".claude.json")
	origClaudeJSON := `{
  "numStartups": 42,
  "userID": "u-keep",
  "mcpServers": {
    "existing-tool": {
      "type": "stdio",
      "command": "npx",
      "args": ["-y", "existing-mcp"]
    }
  }
}
`
	if err := os.WriteFile(claudeJSONPath, []byte(origClaudeJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	userSkillPath := filepath.Join(home, ".claude", "skills", "my-custom-skill", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(userSkillPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(userSkillPath, []byte("# keep me\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. 首次安装
	code, out, errOut := runCLI(app, "install", "claude", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install claude 失败 code=%d err=%s", code, errOut)
	}
	var parsed map[string]any
	raw, err := os.ReadFile(claudeJSONPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("安装后 ~/.claude.json 非法 JSON: %v\n%s", err, raw)
	}
	if parsed["userID"] != "u-keep" || parsed["numStartups"] != float64(42) {
		t.Fatalf("原有顶层键丢失: %+v", parsed)
	}
	servers := parsed["mcpServers"].(map[string]any)
	if _, ok := servers["existing-tool"]; !ok {
		t.Fatalf("原有 mcpServers.existing-tool 被破坏: %+v", servers)
	}
	nervSrv := servers["nerv"].(map[string]any)
	if nervSrv["command"] != nervdPath || nervSrv["type"] != "stdio" {
		t.Fatalf("mcpServers.nerv 字段不符: %+v", nervSrv)
	}
	args := nervSrv["args"].([]any)
	if len(args) != 1 || args[0] != "mcp-stdio" {
		t.Fatalf("mcpServers.nerv.args 不符: %+v", args)
	}
	// 确认文件权限 0600 保持不变
	info, err := os.Stat(claudeJSONPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("文件权限未保留 0600: mode=%v err=%v", info.Mode().Perm(), err)
	}

	// 确认 /nerv slash command 与 L2/L4 全部 6 张 Skill 已安装
	if _, err := os.Stat(filepath.Join(home, ".claude", "commands", "nerv.md")); err != nil {
		t.Fatalf("缺少 ~/.claude/commands/nerv.md: %v", err)
	}
	assertSkillBundleInstalled(t, filepath.Join(home, ".claude", "skills"))

	// 2. 重复安装必须全部 unchanged 幂等
	code, out, errOut = runCLI(app, "install", "claude", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("二次 install claude 失败 code=%d err=%s", code, errOut)
	}
	var rep struct {
		Changes []struct {
			Action string `json:"action"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("解析 install JSON 输出失败: %v\n%s", err, out)
	}
	for _, ch := range rep.Changes {
		if ch.Action != "unchanged" {
			t.Fatalf("重复安装应全部 unchanged，实际: %+v", rep.Changes)
		}
	}

	// 3. 卸载（无需传 --nervd）精确移除 NERV 条目与 Skill，保留用户配置与自定义 Skill
	t.Setenv("PATH", t.TempDir())
	code, _, errOut = runCLI(app, "install", "claude", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("uninstall claude 失败 code=%d err=%s", code, errOut)
	}
	raw, _ = os.ReadFile(claudeJSONPath)
	parsed = nil
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("卸载后 ~/.claude.json 非法 JSON: %v", err)
	}
	if parsed["userID"] != "u-keep" {
		t.Fatalf("卸载破坏了原有顶层键: %+v", parsed)
	}
	servers = parsed["mcpServers"].(map[string]any)
	if _, ok := servers["nerv"]; ok {
		t.Fatalf("卸载后仍残留 mcpServers.nerv: %+v", servers)
	}
	if _, ok := servers["existing-tool"]; !ok {
		t.Fatalf("卸载误删了用户原有 existing-tool: %+v", servers)
	}
	if _, err := os.Stat(filepath.Join(home, ".claude", "commands", "nerv.md")); !os.IsNotExist(err) {
		t.Fatal("卸载后仍残留 ~/.claude/commands/nerv.md")
	}
	assertSkillBundleRemoved(t, filepath.Join(home, ".claude", "skills"))
	if _, err := os.Stat(userSkillPath); err != nil {
		t.Fatalf("卸载误删了用户自有技能 %s: %v", userSkillPath, err)
	}
}

func TestInstallCodexTOMLPreserveMultilineAndUninstall(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	app := newTestApp(nil, false)

	codexCfgPath := filepath.Join(home, ".codex", "config.toml")
	if err := os.MkdirAll(filepath.Dir(codexCfgPath), 0o755); err != nil {
		t.Fatal(err)
	}
	// 模拟真实 ~/.codex/config.toml（含注释、多行字符串中出现假表头、同级 mcp_servers.serena 与后续段）
	origTOML := `# 用户个人 Codex 配置
model = "gpt-6.3-astra"
approval_policy = "on-request"
note = """
[mcp_servers.nerv]
这只是多行字符串里的普通文本，绝不能被误删
"""

[mcp_servers]

[mcp_servers.serena]
type = "stdio"
command = "uvx"
args = ["serena", "start-mcp-server"]

[hooks.state]
enabled = true
`
	if err := os.WriteFile(codexCfgPath, []byte(origTOML), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. 安装 codex
	code, _, errOut := runCLI(app, "install", "codex", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install codex 失败 code=%d err=%s", code, errOut)
	}
	installedBytes, err := os.ReadFile(codexCfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if _, err := toml.Decode(string(installedBytes), &doc); err != nil {
		t.Fatalf("安装后 config.toml 非法 TOML: %v\n%s", err, installedBytes)
	}
	if !strings.Contains(string(installedBytes), "# 用户个人 Codex 配置") {
		t.Fatal("安装破坏了原有 TOML 注释")
	}
	mcpServers := doc["mcp_servers"].(map[string]any)
	if _, ok := mcpServers["serena"]; !ok {
		t.Fatalf("原有 mcp_servers.serena 丢失: %+v", mcpServers)
	}
	nervCfg := mcpServers["nerv"].(map[string]any)
	if nervCfg["command"] != nervdPath {
		t.Fatalf("mcp_servers.nerv.command 不符: %+v", nervCfg)
	}
	if _, hasType := nervCfg["type"]; hasType {
		t.Fatalf("Codex [mcp_servers.nerv] 不应写入 type 字段（会触发 Codex unrecognized configuration setting 告警）: %+v", nervCfg)
	}
	nervArgs, _ := nervCfg["args"].([]any)
	if len(nervArgs) != 1 || nervArgs[0] != "mcp-stdio" {
		t.Fatalf("mcp_servers.nerv.args 不符: %+v", nervCfg)
	}
	assertSkillBundleInstalled(t, filepath.Join(home, ".codex", "skills"))

	// 2. 更新 nervd 路径，确认原地替换不产生重复 [mcp_servers.nerv]
	nervdPath2 := createFakeNervd(t, t.TempDir())
	code, _, errOut = runCLI(app, "install", "codex", "--home", home, "--nervd", nervdPath2)
	if code != clitui.ExitOK {
		t.Fatalf("更新 nervd 路径失败 code=%d err=%s", code, errOut)
	}
	updatedBytes, _ := os.ReadFile(codexCfgPath)
	doc = nil
	if _, err := toml.Decode(string(updatedBytes), &doc); err != nil {
		t.Fatalf("更新后 config.toml 非法 TOML: %v\n%s", err, updatedBytes)
	}
	if doc["mcp_servers"].(map[string]any)["nerv"].(map[string]any)["command"] != nervdPath2 {
		t.Fatalf("未更新为新 nervd 路径: %s", updatedBytes)
	}

	// 3. 卸载后完全还原原始 config.toml（含注释与多行字符串），且 Skill 清理干净
	code, _, errOut = runCLI(app, "install", "codex", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("uninstall codex 失败 code=%d err=%s", code, errOut)
	}
	restoredBytes, _ := os.ReadFile(codexCfgPath)
	if string(restoredBytes) != origTOML {
		t.Fatalf("卸载后 config.toml 与基线不一致:\n--- want ---\n%s\n--- got ---\n%s", origTOML, string(restoredBytes))
	}
	assertSkillBundleRemoved(t, filepath.Join(home, ".codex", "skills"))
}

func TestInstallAntigravityOpenCodePiAndAll(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	app := newTestApp(nil, false)

	// 预置 Antigravity 全局配置 + 旧版桌面端镜像，验证双向同步与保留原有服务器
	agyMain := filepath.Join(home, ".gemini", "config", "mcp_config.json")
	agyLegacy := filepath.Join(home, ".gemini", "antigravity", "mcp_config.json")
	for _, p := range []string{agyMain, agyLegacy} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(`{"mcpServers":{"drawio":{"command":"npx","args":["-y","@drawio/mcp"]}}}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 测试 all 一键安装并验证通过 PATH 自动探测 nervd（不传 --nervd）
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	code, out, errOut := runCLI(app, "install", "all", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("install all 失败 code=%d err=%s", code, errOut)
	}
	var report struct {
		Target string   `json:"target"`
		Nervd  string   `json:"nervd"`
		Notes  []string `json:"notes"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("解析 install all 输出失败: %v\n%s", err, out)
	}
	if report.Target != "all" || report.Nervd != nervdPath {
		t.Fatalf("PATH 自动探测 nervd 不符: got=%q want=%q", report.Nervd, nervdPath)
	}
	if len(report.Notes) == 0 || !strings.Contains(strings.Join(report.Notes, "\n"), "Pi") {
		t.Fatalf("缺少 Pi 配置说明: %+v", report.Notes)
	}

	// 验证 Antigravity 主路径与旧版镜像均写入 mcpServers.nerv 且保留 drawio
	for _, p := range []string{agyMain, agyLegacy} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var obj map[string]map[string]map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("解析 %s 失败: %v", p, err)
		}
		if obj["mcpServers"]["drawio"]["command"] != "npx" {
			t.Fatalf("%s 丢失原有 drawio 条目", p)
		}
		if obj["mcpServers"]["nerv"]["command"] != nervdPath {
			t.Fatalf("%s 缺少 nerv 条目: %+v", p, obj["mcpServers"]["nerv"])
		}
	}
	assertSkillBundleInstalled(t, filepath.Join(home, ".gemini", "config", "skills"))

	// 验证 OpenCode 真实格式: mcp.nerv = {type:"local", command:[nervd,"mcp-stdio"], enabled:true}
	ocPath := filepath.Join(home, ".config", "opencode", "opencode.json")
	ocRaw, err := os.ReadFile(ocPath)
	if err != nil {
		t.Fatal(err)
	}
	var ocDoc map[string]any
	if err := json.Unmarshal(ocRaw, &ocDoc); err != nil {
		t.Fatalf("opencode.json 解析失败: %v", err)
	}
	if ocDoc["$schema"] != "https://opencode.ai/config.json" {
		t.Fatalf("新建 opencode.json 缺少 $schema: %+v", ocDoc)
	}
	ocNerv := ocDoc["mcp"].(map[string]any)["nerv"].(map[string]any)
	ocCmd := ocNerv["command"].([]any)
	if ocNerv["type"] != "local" || ocNerv["enabled"] != true || len(ocCmd) != 2 || ocCmd[0] != nervdPath || ocCmd[1] != "mcp-stdio" {
		t.Fatalf("opencode mcp.nerv 格式不符合原生规范: %+v", ocNerv)
	}
	assertSkillBundleInstalled(t, filepath.Join(home, ".config", "opencode", "skills"))

	// 验证 Pi 技能与 mcp.json
	piMCP := filepath.Join(home, ".pi", "agent", "mcp.json")
	if _, err := os.Stat(piMCP); err != nil {
		t.Fatalf("缺少 Pi mcp.json: %v", err)
	}
	assertSkillBundleInstalled(t, filepath.Join(home, ".pi", "agent", "skills"))

	// 验证 all 统一卸载
	code, _, errOut = runCLI(app, "install", "all", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("uninstall all 失败 code=%d err=%s", code, errOut)
	}
	assertSkillBundleRemoved(t, filepath.Join(home, ".claude", "skills"))
	assertSkillBundleRemoved(t, filepath.Join(home, ".codex", "skills"))
	assertSkillBundleRemoved(t, filepath.Join(home, ".gemini", "config", "skills"))
	assertSkillBundleRemoved(t, filepath.Join(home, ".config", "opencode", "skills"))
	assertSkillBundleRemoved(t, filepath.Join(home, ".pi", "agent", "skills"))
	for _, p := range []string{agyMain, agyLegacy} {
		raw, _ := os.ReadFile(p)
		var obj map[string]map[string]any
		_ = json.Unmarshal(raw, &obj)
		if _, exists := obj["mcpServers"]["nerv"]; exists {
			t.Fatalf("卸载后 %s 仍残留 nerv", p)
		}
		if _, exists := obj["mcpServers"]["drawio"]; !exists {
			t.Fatalf("卸载误删 %s 的 drawio", p)
		}
	}
}

func TestInstallDryRunAndErrorGuards(t *testing.T) {
	home := t.TempDir()
	nervdPath := createFakeNervd(t, t.TempDir())
	app := newTestApp(nil, true)

	// 1. --dry-run 绝不创建或修改任何文件
	code, out, errOut := runCLI(app, "install", "all", "--dry-run", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("dry-run 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "[dry-run]") || !strings.Contains(out, "create") {
		t.Fatalf("dry-run 输出缺少预览标记:\n%s", out)
	}
	entries, err := os.ReadDir(home)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("dry-run 不得在 home 目录写入任何文件，实际发现 %d 项", len(entries))
	}

	// 2. 别名 agy 正常识别（dry-run）
	code, _, errOut = runCLI(app, "install", "agy", "--dry-run", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install agy 别名失败 code=%d err=%s", code, errOut)
	}

	// 3. 损坏 JSON/TOML 拒绝覆盖，返回 ExitPreconditionFailed
	badJSON := filepath.Join(home, ".claude.json")
	if err := os.WriteFile(badJSON, []byte("{broken json"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, errOut = runCLI(app, "install", "claude", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("损坏 JSON 应返回 ExitPreconditionFailed，实际 code=%d err=%s", code, errOut)
	}

	badTOML := filepath.Join(home, ".codex", "config.toml")
	if err := os.MkdirAll(filepath.Dir(badTOML), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badTOML, []byte("[unclosed"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, _, errOut = runCLI(app, "install", "codex", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("损坏 TOML 应返回 ExitPreconditionFailed，实际 code=%d err=%s", code, errOut)
	}

	// 4. 非法目标与不存在的 --nervd 报错
	code, _, _ = runCLI(app, "install", "unknown-agent", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("未知目标应返回 ExitInvalidArgument，实际 code=%d", code)
	}
	code, _, _ = runCLI(app, "install", "claude", "--home", home, "--nervd", filepath.Join(home, "no-such-nervd"))
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("不存在的 --nervd 应返回 ExitPreconditionFailed，实际 code=%d", code)
	}
}
