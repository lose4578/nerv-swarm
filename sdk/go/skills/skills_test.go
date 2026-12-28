package skills_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/nerv-project/nerv/sdk/go/skills"
)

func lineCount(s string) int {
	trimmed := strings.TrimRight(s, "\n")
	if trimmed == "" {
		return 0
	}
	return len(strings.Split(trimmed, "\n"))
}

// TestSDKSkillsBudgetAndIntegrity 验证 sdk/go/skills 镜像包自身满足预算、防御性拷贝与零孤立 Markdown 守卫。
func TestSDKSkillsBudgetAndIntegrity(t *testing.T) {
	md := skills.CoordinatorSkillMarkdown()
	lines := lineCount(md)
	if lines < skills.MinCoordinatorSkillLines || lines > skills.MaxCoordinatorSkillLines {
		t.Fatalf("L2 nerv-swarm.md 行数 %d 超出预算区间 [%d, %d]", lines, skills.MinCoordinatorSkillLines, skills.MaxCoordinatorSkillLines)
	}

	names := skills.RoleNames()
	wantRoles := []string{"coordinator", "doc-gardener", "envoy", "monitor", "verifier", "worker"}
	if !slices.Equal(names, wantRoles) {
		t.Fatalf("RoleNames 不符: got=%v want=%v", names, wantRoles)
	}
	cards := skills.AllRoleCards()
	for _, role := range names {
		card := skills.RoleCard(role)
		if card == "" || cards[role] != card {
			t.Fatalf("角色 %q 角色卡缺失或不一致", role)
		}
		if lc := lineCount(card); lc > skills.MaxRoleCardLines {
			t.Fatalf("角色 %q 行数 %d 超过上限 %d", role, lc, skills.MaxRoleCardLines)
		}
		if len(card) > skills.MaxRoleCardBytes {
			t.Fatalf("角色 %q 字节数 %d 超过上限 %d", role, len(card), skills.MaxRoleCardBytes)
		}
	}

	// 验证防御性拷贝
	cards["worker"] = "mutated"
	names[0] = "mutated"
	rules := skills.HygieneRules()
	rules[0] = "mutated"
	if skills.RoleCard("worker") == "mutated" || skills.RoleNames()[0] == "mutated" || skills.HygieneRules()[0] == "mutated" {
		t.Fatal("sdk/go/skills 导出集合未返回防御性拷贝")
	}

	subs := skills.AllSubSkills()
	expectedFiles := map[string]bool{"nerv-swarm.md": true}
	for _, sub := range subs {
		got, ok := skills.SubSkill(sub.Name)
		if !ok || got != sub {
			t.Fatalf("SubSkill(%q) 查询结果不一致", sub.Name)
		}
		expectedFiles[sub.Name+".md"] = true
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("读取 sdk/go/skills 目录失败: %v", err)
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
		t.Fatalf("存在缺失的预期 Markdown 镜像文件: %v", expectedFiles)
	}
}
