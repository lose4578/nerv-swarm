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

func assertEntrySkillInstalled(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("缺少入口技能/命令文件 %s: %v", path, err)
	}
	s := string(b)
	if !strings.Contains(s, "name: nerv\n") || !strings.Contains(s, "# 你是 NERV Swarm 协调员") || !strings.Contains(s, "<!-- nerv:managed -->") {
		t.Fatalf("入口技能/命令文件内容异常 %s:\n%s", path, s[:min(240, len(s))])
	}
}

func assertSubSkillsNotInstalled(t *testing.T, skillsRoot string) {
	t.Helper()
	for _, sub := range skills.AllSubSkills() {
		subPath := filepath.Join(skillsRoot, sub.Name, "SKILL.md")
		if _, err := os.Stat(subPath); !os.IsNotExist(err) {
			t.Fatalf("默认精简安装不应写入 L4 子技能文件: %s", subPath)
		}
	}
}

func assertSubSkillsInstalled(t *testing.T, skillsRoot string) {
	t.Helper()
	for _, sub := range skills.AllSubSkills() {
		subPath := filepath.Join(skillsRoot, sub.Name, "SKILL.md")
		b, err := os.ReadFile(subPath)
		if err != nil {
			t.Fatalf("缺少 L4 子技能文件 %s: %v", subPath, err)
		}
		got := string(b)
		if !strings.Contains(got, sub.Content) || !strings.Contains(got, "<!-- nerv:managed -->") {
			t.Fatalf("L4 子技能 %s 内容与 sdk/go/skills 真源或托管标记不一致", sub.Name)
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

	// 1. 首次默认精简安装：仅写 ~/.claude.json + ~/.claude/commands/nerv.md（2 个文件）
	code, out, errOut := runCLI(app, "install", "claude", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install claude 失败 code=%d err=%s", code, errOut)
	}
	var firstRep struct {
		Changes []struct {
			Kind   string `json:"kind"`
			Action string `json:"action"`
			Path   string `json:"path"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(out), &firstRep); err != nil {
		t.Fatalf("解析首次 install JSON 失败: %v\n%s", err, out)
	}
	if len(firstRep.Changes) != 2 {
		t.Fatalf("Claude 默认安装应仅触碰 2 个文件（MCP + /nerv 命令），实际 %d: %+v", len(firstRep.Changes), firstRep.Changes)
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

	// 确认 /nerv slash command 已安装，且不重复落盘 ~/.claude/skills/nerv 与 5 份 L4 子 Skill
	assertEntrySkillInstalled(t, filepath.Join(home, ".claude", "commands", "nerv.md"))
	if _, err := os.Stat(filepath.Join(home, ".claude", "skills", "nerv", "SKILL.md")); !os.IsNotExist(err) {
		t.Fatal("Claude 默认安装不应重复落盘 ~/.claude/skills/nerv/SKILL.md")
	}
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".claude", "skills"))

	// 2. 重复安装必须全部 unchanged 幂等且仅 2 项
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
	if len(rep.Changes) != 2 {
		t.Fatalf("重复安装变更项应为 2，实际 %+v", rep.Changes)
	}
	for _, ch := range rep.Changes {
		if ch.Action != "unchanged" {
			t.Fatalf("重复安装应全部 unchanged，实际: %+v", rep.Changes)
		}
	}

	// 3. 卸载（无需传 --nervd）精确移除 NERV 条目与命令，保留用户配置与自定义 Skill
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

	// 1. 默认精简安装 codex（仅 config.toml + skills/nerv/SKILL.md，不写 5 份 L4 子 Skill）
	code, out, errOut := runCLI(app, "install", "codex", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install codex 失败 code=%d err=%s", code, errOut)
	}
	var rep struct {
		Changes []struct {
			Path string `json:"path"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("解析 codex install JSON 失败: %v", err)
	}
	if len(rep.Changes) != 2 {
		t.Fatalf("Codex 默认安装应仅触碰 2 个文件，实际 %d: %+v", len(rep.Changes), rep.Changes)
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
	assertEntrySkillInstalled(t, filepath.Join(home, ".codex", "skills", "nerv", "SKILL.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".codex", "skills"))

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

	// 测试 all 一键精简安装并验证通过 PATH 自动探测 nervd（不传 --nervd）
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	code, out, errOut := runCLI(app, "install", "all", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("install all 失败 code=%d err=%s", code, errOut)
	}
	var report struct {
		Target  string   `json:"target"`
		Nervd   string   `json:"nervd"`
		Notes   []string `json:"notes"`
		Changes []struct {
			Target string `json:"target"`
			Kind   string `json:"kind"`
			Path   string `json:"path"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("解析 install all 输出失败: %v\n%s", err, out)
	}
	if report.Target != "all" || report.Nervd != nervdPath {
		t.Fatalf("PATH 自动探测 nervd 不符: got=%q want=%q", report.Nervd, nervdPath)
	}
	// 5 家 Agent 默认仅写 10 个核心文件 + 1 个已存在的 Antigravity 旧镜像 = 11 个（较原 37 个大幅骤降）
	if len(report.Changes) != 11 {
		t.Fatalf("install all 默认精简安装变更数应为 11，实际 %d: %+v", len(report.Changes), report.Changes)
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
	assertEntrySkillInstalled(t, filepath.Join(home, ".gemini", "config", "skills", "nerv", "SKILL.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".gemini", "config", "skills"))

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
	assertEntrySkillInstalled(t, filepath.Join(home, ".config", "opencode", "skills", "nerv", "SKILL.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".config", "opencode", "skills"))

	// 验证 Pi 入口技能与 mcp.json
	piMCP := filepath.Join(home, ".pi", "agent", "mcp.json")
	if _, err := os.Stat(piMCP); err != nil {
		t.Fatalf("缺少 Pi mcp.json: %v", err)
	}
	assertEntrySkillInstalled(t, filepath.Join(home, ".pi", "agent", "skills", "nerv", "SKILL.md"))
	assertSubSkillsNotInstalled(t, filepath.Join(home, ".pi", "agent", "skills"))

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

func TestInstallCleansLegacySubSkillsProtectsCustomAndSupportsWithSubskills(t *testing.T) {
	home := t.TempDir()
	nervdPath := createFakeNervd(t, t.TempDir())
	app := newTestApp(nil, false)

	codexSkillsRoot := filepath.Join(home, ".codex", "skills")
	claudeSkillsRoot := filepath.Join(home, ".claude", "skills")

	// 1. 预置旧版未带 <!-- nerv:managed --> 标记的 4 份 NERV L4 残留 + 1 份用户手工覆写的同名目录 nerv-rooms（无 NERV 标记）+ 用户自定义 Skill
	for _, sub := range skills.AllSubSkills() {
		p := filepath.Join(codexSkillsRoot, sub.Name, "SKILL.md")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		content := sub.Content + "\n"
		if sub.Name == "nerv-rooms" {
			// 模拟用户自建的同名 Skill（不含 NERV 标记和防误载门禁签名），绝不可被误删
			content = "---\nname: nerv-rooms\ndescription: user custom notes\n---\n# My Custom Room Notes\n"
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	userOwnSkill := filepath.Join(codexSkillsRoot, "my-custom", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(userOwnSkill), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(userOwnSkill, []byte("# keep\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Claude 旧版重复落盘的 ~/.claude/skills/nerv/SKILL.md 与 5 份旧版 L4
	oldClaudeEntry := filepath.Join(claudeSkillsRoot, "nerv", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(oldClaudeEntry), 0o755); err != nil {
		t.Fatal(err)
	}
	oldCoord := strings.Replace(skills.CoordinatorSkillMarkdown(), "\nname: nerv-swarm\n", "\nname: nerv\n", 1) + "\n"
	if err := os.WriteFile(oldClaudeEntry, []byte(oldCoord), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, sub := range skills.AllSubSkills() {
		p := filepath.Join(claudeSkillsRoot, sub.Name, "SKILL.md")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(sub.Content+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 2. 运行默认精简安装 codex：应清理 4 份旧 NERV L4，同时 100% 保留用户自建的 nerv-rooms 与 my-custom
	code, _, errOut := runCLI(app, "install", "codex", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install codex 清理旧残留失败 code=%d err=%s", code, errOut)
	}
	for _, sub := range skills.AllSubSkills() {
		p := filepath.Join(codexSkillsRoot, sub.Name, "SKILL.md")
		if sub.Name == "nerv-rooms" {
			b, err := os.ReadFile(p)
			if err != nil || !strings.Contains(string(b), "My Custom Room Notes") {
				t.Fatalf("误删或篡改了用户自定义同名 Skill %s: err=%v content=%q", p, err, string(b))
			}
			continue
		}
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("默认安装未清理旧版托管 L4 残留: %s", p)
		}
		if _, err := os.Stat(filepath.Dir(p)); !os.IsNotExist(err) {
			t.Fatalf("默认安装未清理空 L4 目录: %s", filepath.Dir(p))
		}
	}
	if _, err := os.Stat(userOwnSkill); err != nil {
		t.Fatalf("用户自有 Skill 被误删: %v", err)
	}

	// 3. 运行默认精简安装 claude：应清理旧重复 skills/nerv 与全部 5 份 L4，只留 commands/nerv.md
	code, _, errOut = runCLI(app, "install", "claude", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install claude 清理旧残留失败 code=%d err=%s", code, errOut)
	}
	assertEntrySkillInstalled(t, filepath.Join(home, ".claude", "commands", "nerv.md"))
	assertSkillBundleRemoved(t, claudeSkillsRoot)

	// 4. 显式 --with-subskills 离线导出 5 份 L4 子 Skill，随后 --uninstall 做到零残留
	homeSub := t.TempDir()
	code, _, errOut = runCLI(app, "install", "codex", "--with-subskills", "--home", homeSub, "--nervd", nervdPath)
	if code != clitui.ExitOK {
		t.Fatalf("install codex --with-subskills 失败 code=%d err=%s", code, errOut)
	}
	assertEntrySkillInstalled(t, filepath.Join(homeSub, ".codex", "skills", "nerv", "SKILL.md"))
	assertSubSkillsInstalled(t, filepath.Join(homeSub, ".codex", "skills"))

	code, _, errOut = runCLI(app, "install", "codex", "--uninstall", "--home", homeSub)
	if code != clitui.ExitOK {
		t.Fatalf("uninstall codex（含 subskills）失败 code=%d err=%s", code, errOut)
	}
	assertSkillBundleRemoved(t, filepath.Join(homeSub, ".codex", "skills"))
}

func TestInstallNoArgsDelegatesToSetup(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervdPath := createFakeNervd(t, binDir)
	nervctlPath := createFakeNervctl(t, binDir)

	probe := fakeProbe(
		map[string]string{},
		map[string]string{"codex": "/usr/bin/codex", "herdr": "/usr/bin/herdr"},
		home,
	)
	app := newTestApp(nil, false)
	app.TermProbe = &probe

	code, out, errOut := runCLI(app, "install", "--home", home, "--nervd", nervdPath, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("无参 install 委托 setup 失败 code=%d err=%s", code, errOut)
	}
	var rep struct {
		Mode            string   `json:"mode"`
		TerminalTargets []string `json:"terminal_targets"`
		AgentTargets    []string `json:"agent_targets"`
		TouchedFiles    int      `json:"touched_files"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("解析无参 install 输出失败: %v\n%s", err, out)
	}
	if rep.Mode != "setup" || len(rep.TerminalTargets) != 1 || rep.TerminalTargets[0] != "herdr" || len(rep.AgentTargets) != 1 || rep.AgentTargets[0] != "codex" || rep.TouchedFiles != 4 {
		t.Fatalf("无参 install 委托 setup 结果不符: %+v", rep)
	}
	// 未安装的 claude 绝不可创建目录
	if _, err := os.Stat(filepath.Join(home, ".claude")); !os.IsNotExist(err) {
		t.Fatal("不应为未安装的 claude 创建目录")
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

	// 4. 非法目标、多余位置参数与不存在的 --nervd 报错
	code, _, _ = runCLI(app, "install", "unknown-agent", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("未知目标应返回 ExitInvalidArgument，实际 code=%d", code)
	}
	code, _, _ = runCLI(app, "install", "claude", "codex", "--home", home, "--nervd", nervdPath)
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("多位置参数应返回 ExitInvalidArgument，实际 code=%d", code)
	}
	code, _, _ = runCLI(app, "install", "claude", "--home", home, "--nervd", filepath.Join(home, "no-such-nervd"))
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("不存在的 --nervd 应返回 ExitPreconditionFailed，实际 code=%d", code)
	}
}
