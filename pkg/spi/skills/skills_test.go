package skills_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/nerv-project/nerv/pkg/spi/skills"
)

func lineCount(s string) int {
	trimmed := strings.TrimRight(s, "\n")
	if trimmed == "" {
		return 0
	}
	return len(strings.Split(trimmed, "\n"))
}

// TestCoordinatorSkillBudgetAndAnchors 守护 L2 主 Skill 篇幅预算、路由完整度与高频防呆锚点。
func TestCoordinatorSkillBudgetAndAnchors(t *testing.T) {
	md := skills.CoordinatorSkillMarkdown()
	if strings.TrimSpace(md) == "" {
		t.Fatal("CoordinatorSkillMarkdown 不得为空")
	}

	lines := lineCount(md)
	if lines < skills.MinCoordinatorSkillLines || lines > skills.MaxCoordinatorSkillLines {
		t.Fatalf("L2 nerv-swarm.md 行数 %d 超出预算区间 [%d, %d]", lines, skills.MinCoordinatorSkillLines, skills.MaxCoordinatorSkillLines)
	}
	if lines > 260 {
		t.Fatalf("L2 nerv-swarm.md 行数 %d 超过目标区间上限 260", lines)
	}

	// 校验核心工具、防呆锚点与全部 5 个 L4 子 Skill 路由均存在
	requiredAnchors := []string{
		"name: nerv-swarm",
		"disable-model-invocation: true",
		"nerv_swarm",
		"swarm_ctl",
		"board_post",
		"board_read",
		"swarm_park",
		"dm_send",
		"room_ctl",
		"ref_get",
		"nerv_skill",
		"open_board",
		"worktree",
		"quiet",
		"BLOCKED(permission)",
		"steer",
		"nervctl",
		`intent="done"`,
		"Things that will bite",
	}
	for _, anchor := range requiredAnchors {
		if !strings.Contains(md, anchor) {
			t.Fatalf("L2 nerv-swarm.md 缺失关键锚点: %q", anchor)
		}
	}
	for _, sub := range skills.AllSubSkills() {
		if !strings.Contains(md, sub.Name) {
			t.Fatalf("L2 nerv-swarm.md 路由表缺失 L4 子 Skill: %q", sub.Name)
		}
	}
}

// TestRoleCardsBudgetAndConsistency 守护 6 张 L3 角色卡篇幅预算、真源一致性与防御性拷贝。
func TestRoleCardsBudgetAndConsistency(t *testing.T) {
	if skills.BaselineRev != 3 {
		t.Fatalf("期望 BaselineRev=3，实际 %d", skills.BaselineRev)
	}

	names := skills.RoleNames()
	wantNames := []string{"coordinator", "doc-gardener", "envoy", "monitor", "verifier", "worker"}
	if !slices.Equal(names, wantNames) {
		t.Fatalf("RoleNames 漂移: got=%v want=%v", names, wantNames)
	}

	all := skills.AllRoleCards()
	if len(all) != len(wantNames) {
		t.Fatalf("AllRoleCards 数量=%d，期望 %d", len(all), len(wantNames))
	}

	for _, role := range names {
		card := skills.RoleCard(role)
		if card == "" {
			t.Fatalf("角色 %q 的角色卡不能为空", role)
		}
		if all[role] != card {
			t.Fatalf("AllRoleCards[%q] 与 RoleCard(%q) 不一致", role, role)
		}
		lines := lineCount(card)
		if lines < 8 || lines > skills.MaxRoleCardLines {
			t.Fatalf("角色 %q 角色卡行数 %d 超出预算区间 [8, %d]", role, lines, skills.MaxRoleCardLines)
		}
		if len(card) > skills.MaxRoleCardBytes {
			t.Fatalf("角色 %q 角色卡 UTF-8 字节数 %d 超过上限 %d", role, len(card), skills.MaxRoleCardBytes)
		}
		for _, mustHave := range []string{"board_post", "swarm_park", "nervctl"} {
			if !strings.Contains(card, mustHave) {
				t.Fatalf("角色 %q 角色卡缺失核心锚点 %q", role, mustHave)
			}
		}
	}

	if got := skills.RoleCard("nonexistent-role"); got != "" {
		t.Fatalf("未知角色应返回空串，实际 %q", got)
	}

	// 验证返回副本修改不会污染包内真源
	all["worker"] = "mutated"
	names[0] = "mutated"
	if skills.RoleCard("worker") == "mutated" {
		t.Fatal("AllRoleCards 未返回防御性拷贝，包内真源被污染")
	}
	if skills.RoleNames()[0] == "mutated" {
		t.Fatal("RoleNames 未返回防御性拷贝，包内真源被污染")
	}
}

// TestSubSkillsBudgetFrontmatterAndNoOrphanMarkdown 守护 5 个 L4 子 Skill 预算、防误载双重门禁与零孤立 Markdown。
func TestSubSkillsBudgetFrontmatterAndNoOrphanMarkdown(t *testing.T) {
	subs := skills.AllSubSkills()
	wantNames := []string{"nerv-rooms", "nerv-forum", "nerv-multi-node", "nerv-heterogeneous", "nerv-monitor"}
	if len(subs) != len(wantNames) {
		t.Fatalf("AllSubSkills 数量=%d，期望 %d", len(subs), len(wantNames))
	}

	seen := make(map[string]bool, len(subs))
	for i, sub := range subs {
		if sub.Name != wantNames[i] {
			t.Fatalf("第 %d 个子 Skill 名称=%q，期望 %q", i, sub.Name, wantNames[i])
		}
		if seen[sub.Name] {
			t.Fatalf("存在重复子 Skill 名称: %q", sub.Name)
		}
		seen[sub.Name] = true

		if strings.TrimSpace(sub.Title) == "" || strings.TrimSpace(sub.WhenToLoad) == "" || strings.TrimSpace(sub.Content) == "" {
			t.Fatalf("子 Skill %q 存在空元数据字段", sub.Name)
		}
		got, ok := skills.SubSkill(sub.Name)
		if !ok || got != sub {
			t.Fatalf("SubSkill(%q) 返回与 AllSubSkills 不一致", sub.Name)
		}

		lines := lineCount(sub.Content)
		if lines < skills.MinSubSkillLines || lines > skills.MaxSubSkillLines {
			t.Fatalf("L4 子 Skill %q 行数 %d 超出预算区间 [%d, %d]", sub.Name, lines, skills.MinSubSkillLines, skills.MaxSubSkillLines)
		}
		if lines > 80 {
			t.Fatalf("L4 子 Skill %q 行数 %d 超过目标上限 80", sub.Name, lines)
		}
		if !strings.Contains(sub.Content, "disable-slash-command: true") {
			t.Fatalf("L4 子 Skill %q 缺失 YAML frontmatter disable-slash-command: true", sub.Name)
		}
		if !strings.Contains(sub.Content, "name: "+sub.Name) {
			t.Fatalf("L4 子 Skill %q frontmatter name 与标识不匹配", sub.Name)
		}
		// 双重防误载：description 与正文均须含 ONLY load when
		if strings.Count(sub.Content, "ONLY load when") < 2 {
			t.Fatalf("L4 子 Skill %q 必须具备 frontmatter + 正文双重 'ONLY load when' 防误载声明", sub.Name)
		}
	}

	if _, ok := skills.SubSkill("unknown-skill"); ok {
		t.Fatal("未知子 Skill 应返回 ok=false")
	}

	// 核查同目录全部 *.md 文件均已显式纳管，防止孤立漂移文档
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("读取 skills 目录失败: %v", err)
	}
	expectedFiles := map[string]bool{"nerv-swarm.md": true}
	for _, n := range wantNames {
		expectedFiles[n+".md"] = true
	}
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".md") {
			continue
		}
		if !expectedFiles[ent.Name()] {
			t.Fatalf("检测到未纳管的孤立 Markdown 文件: %s", ent.Name())
		}
		delete(expectedFiles, ent.Name())
	}
	if len(expectedFiles) > 0 {
		t.Fatalf("存在缺失的预期 Markdown 源文件: %v", expectedFiles)
	}
}

// TestHygieneRulesAndCLISkillExport 守护 6 条卫生规则与 ExportCLISkillMarkdown 单一真源一致性。
func TestHygieneRulesAndCLISkillExport(t *testing.T) {
	rules := skills.HygieneRules()
	if len(rules) != 6 {
		t.Fatalf("期望 6 条卫生规则，实际 %d", len(rules))
	}
	seenRule := make(map[string]bool, len(rules))
	for i, r := range rules {
		if strings.TrimSpace(r) == "" {
			t.Fatalf("第 %d 条卫生规则为空", i)
		}
		if seenRule[r] {
			t.Fatalf("卫生规则重复: %q", r)
		}
		seenRule[r] = true
	}
	// 防御性拷贝检验
	rules[0] = "mutated"
	if skills.HygieneRules()[0] == "mutated" {
		t.Fatal("HygieneRules 未返回防御性拷贝")
	}

	cliMD := skills.ExportCLISkillMarkdown()
	if !strings.Contains(cliMD, "baseline_rev=3") {
		t.Fatal("ExportCLISkillMarkdown 缺失 baseline_rev=3")
	}
	for _, r := range skills.HygieneRules() {
		if !strings.Contains(cliMD, r) {
			t.Fatalf("ExportCLISkillMarkdown 缺失卫生规则: %q", r)
		}
	}
	for _, role := range skills.RoleNames() {
		if !strings.Contains(cliMD, skills.RoleCard(role)) {
			t.Fatalf("ExportCLISkillMarkdown 缺失角色 %q 的完整角色卡", role)
		}
	}
	for _, sub := range skills.AllSubSkills() {
		if !strings.Contains(cliMD, sub.Name) {
			t.Fatalf("ExportCLISkillMarkdown 缺失 L4 子 Skill 目录项 %q", sub.Name)
		}
	}
	for _, cmd := range []string{
		"nervctl up / down / status",
		"nervctl node list",
		"nervctl swarm start",
		"nervctl forum browse|search|post|promote",
		"nervctl agent list | spawn",
		"nervctl auth login|logout|whoami|token",
		"nervctl stop / resume",
	} {
		if !strings.Contains(cliMD, cmd) {
			t.Fatalf("ExportCLISkillMarkdown 缺失最新 CLI 命令速查项: %q", cmd)
		}
	}
}
