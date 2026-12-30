package skills_test

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/skills"
)

func lineCount(s string) int {
	trimmed := strings.TrimRight(s, "\n")
	if trimmed == "" {
		return 0
	}
	return len(strings.Split(trimmed, "\n"))
}

// TestRegistryNamesDigestAndNoOrphanMarkdown 校验注册表完整性、防御性拷贝、确定性摘要与零孤立 Markdown 文件。
func TestRegistryNamesDigestAndNoOrphanMarkdown(t *testing.T) {
	if skills.BaselineRev < 1 {
		t.Fatalf("BaselineRev 必须 >= 1，实际 %d", skills.BaselineRev)
	}

	wantNames := []string{"arbiter", "debate", "nerv-core", "pool", "worker"}
	names := skills.Names()
	if !slices.Equal(names, wantNames) {
		t.Fatalf("Names() 不匹配: got=%v want=%v", names, wantNames)
	}

	// 验证防御性拷贝，防止调用方污染包内切片。
	names[0] = "mutated"
	if skills.Names()[0] == "mutated" {
		t.Fatal("Names() 未返回防御性拷贝")
	}

	guides := skills.GuideNames()
	if !slices.Equal(guides, []string{"debate", "pool"}) {
		t.Fatalf("GuideNames() 不匹配: got=%v", guides)
	}
	guides[0] = "mutated"
	if skills.GuideNames()[0] == "mutated" {
		t.Fatal("GuideNames() 未返回防御性拷贝")
	}

	// 校验按名与按 guide:// URI 查找行为。
	for _, n := range wantNames {
		content, ok := skills.Get(n)
		if !ok || strings.TrimSpace(content) == "" {
			t.Fatalf("Get(%q) 应返回非空内容", n)
		}
	}
	for _, g := range []string{"debate", "pool"} {
		byName, ok1 := skills.Get(g)
		byURI, ok2 := skills.Get("guide://" + g)
		if !ok1 || !ok2 || byName != byURI {
			t.Fatalf("guide://%s 与直接按名 %q 查询结果不一致", g, g)
		}
	}
	if _, ok := skills.Get("guide://nerv-core"); ok {
		t.Fatal("非 L4 指南不得响应 guide:// URI")
	}
	if _, ok := skills.Get("nonexistent"); ok {
		t.Fatal("未知 Skill 名称应返回 ok=false")
	}

	// 校验 BaselineDigest 确定性与 SHA-256 十六进制格式。
	d1 := skills.BaselineDigest()
	d2 := skills.BaselineDigest()
	if len(d1) != 64 || d1 != d2 {
		t.Fatalf("BaselineDigest 应返回 64 位确定性 SHA-256 摘要，实际 d1=%q d2=%q", d1, d2)
	}

	// 核查目录下全部 *.md 均被显式纳管，杜绝孤立文件。
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("读取 vnext/skills 目录失败: %v", err)
	}
	expectedFiles := make(map[string]bool, len(wantNames))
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

// TestCoreSkillBudgetAndAnchors 守卫 L2 nerv-core.md 的篇幅与 Token 上限（不设行数下限）、真实系统契约锚点与文末 2 行路由。
func TestCoreSkillBudgetAndAnchors(t *testing.T) {
	md, ok := skills.Get("nerv-core")
	if !ok {
		t.Fatal("缺失 nerv-core")
	}

	lines := lineCount(md)
	if lines == 0 || lines > skills.MaxCoreLines {
		t.Fatalf("L2 nerv-core.md 行数 %d 超出上限 %d", lines, skills.MaxCoreLines)
	}
	estTokens := skills.EstimateTokens(md)
	if estTokens > skills.MaxCoreTokens {
		t.Fatalf("L2 nerv-core.md 估算 Token=%d 超过上限 %d", estTokens, skills.MaxCoreTokens)
	}
	t.Logf("nerv-core.md: lines=%d / %d, bytes=%d, est_tokens=%d / %d",
		lines, skills.MaxCoreLines, len(md), estTokens, skills.MaxCoreTokens)

	// 仅守卫真实反直觉系统契约与核心闭环，不绑死微操文案或工具速查表。
	requiredAnchors := []string{
		"name: nerv-core",
		"disable-model-invocation: true",
		"tasks[]",
		"worktree",
		"@name",
		"wait",
		"quiet",
		"严禁循环轮询",
		"ContextFootprint",
		"FRESH | WARM | AGING | STALE",
		"fork_mode",
		"Fresh Arbiter",
		"kill",
		"cancel",
		"steer",
		"debate",
		"野生 CLI",
		`recall(uri="guide://debate")`,
		`recall(uri="guide://pool")`,
	}
	for _, anchor := range requiredAnchors {
		if !strings.Contains(md, anchor) {
			t.Fatalf("nerv-core.md 缺失必备系统契约锚点: %q", anchor)
		}
	}

	// 验证文末两行按需路由分别指向 guide://debate 与 guide://pool。
	trimmedLines := strings.Split(strings.TrimRight(md, "\n"), "\n")
	lastTwo := strings.Join(trimmedLines[len(trimmedLines)-2:], "\n")
	if !strings.Contains(lastTwo, `guide://debate`) || !strings.Contains(lastTwo, `guide://pool`) {
		t.Fatalf("nerv-core.md 文末 2 行必须路由到 guide://debate 与 guide://pool，实际:\n%s", lastTwo)
	}
}

// TestRoleCardsBudgetAndAnchors 守卫 L3 worker.md 与 arbiter.md 的篇幅与 Token 上限（不设行数下限）及核心锚点。
func TestRoleCardsBudgetAndAnchors(t *testing.T) {
	workerMD, ok := skills.Get("worker")
	if !ok {
		t.Fatal("缺失 worker")
	}
	workerLines := lineCount(workerMD)
	if workerLines == 0 || workerLines > skills.MaxWorkerLines {
		t.Fatalf("L3 worker.md 行数 %d 超出上限 %d", workerLines, skills.MaxWorkerLines)
	}
	workerEstTokens := skills.EstimateTokens(workerMD)
	if workerEstTokens > skills.MaxRoleCardTokens {
		t.Fatalf("L3 worker.md 估算 Token=%d 超过上限 %d", workerEstTokens, skills.MaxRoleCardTokens)
	}
	t.Logf("worker.md: lines=%d / %d, bytes=%d, est_tokens=%d / %d",
		workerLines, skills.MaxWorkerLines, len(workerMD), workerEstTokens, skills.MaxRoleCardTokens)

	for _, anchor := range []string{
		"[self",
		"recall",
		"max_depth=2",
		"@coordinator",
		"[blocked]",
		"done=true",
		"memory_note",
		"wait",
		"forum",
		"room",
		"野生 CLI",
	} {
		if !strings.Contains(workerMD, anchor) {
			t.Fatalf("worker.md 缺失必备锚点: %q", anchor)
		}
	}

	arbiterMD, ok := skills.Get("arbiter")
	if !ok {
		t.Fatal("缺失 arbiter")
	}
	arbiterLines := lineCount(arbiterMD)
	if arbiterLines == 0 || arbiterLines > skills.MaxArbiterLines {
		t.Fatalf("L3 arbiter.md 行数 %d 超出上限 %d", arbiterLines, skills.MaxArbiterLines)
	}
	arbiterEstTokens := skills.EstimateTokens(arbiterMD)
	if arbiterEstTokens > skills.MaxRoleCardTokens {
		t.Fatalf("L3 arbiter.md 估算 Token=%d 超过上限 %d", arbiterEstTokens, skills.MaxRoleCardTokens)
	}
	t.Logf("arbiter.md: lines=%d / %d, bytes=%d, est_tokens=%d / %d",
		arbiterLines, skills.MaxArbiterLines, len(arbiterMD), arbiterEstTokens, skills.MaxRoleCardTokens)

	for _, anchor := range []string{
		"recall",
		"verdict",
		"git diff",
		"ContextFootprint",
		"continue",
		"nudge",
		"replace_with_ground_truth",
		"escalate_human",
		"snapshot",
		"base_commit",
		"ground_truth_brief",
	} {
		if !strings.Contains(arbiterMD, anchor) {
			t.Fatalf("arbiter.md 缺失必备锚点: %q", anchor)
		}
	}
}

// TestGuidesBudgetAndAntiMisloadGuard 守卫 L4 debate.md 与 pool.md 的行数与 Token 上限、防误载声明与关键锚点。
func TestGuidesBudgetAndAntiMisloadGuard(t *testing.T) {
	cases := []struct {
		name    string
		anchors []string
	}{
		{
			name: "debate",
			anchors: []string{
				"name: debate",
				"disable-slash-command: true",
				"guide://debate",
				"participants",
				"blind=true",
				"context_refs",
				"artifact://",
				"recall",
				"wait",
			},
		},
		{
			name: "pool",
			anchors: []string{
				"name: pool",
				"disable-slash-command: true",
				"guide://pool",
				`agent(action="pool")`,
				"claude",
				"opencode",
				"native_session",
				"ground_truth_handoff",
				"cancel",
				"steer",
			},
		},
	}

	for _, tc := range cases {
		md, ok := skills.Get(tc.name)
		if !ok {
			t.Fatalf("缺失 L4 指南 %q", tc.name)
		}
		lines := lineCount(md)
		if lines == 0 || lines > skills.MaxGuideLines {
			t.Fatalf("L4 %s.md 行数 %d 超出上限 %d", tc.name, lines, skills.MaxGuideLines)
		}
		estTokens := skills.EstimateTokens(md)
		if estTokens > skills.MaxGuideTokens {
			t.Fatalf("L4 %s.md 估算 Token=%d 超过上限 %d", tc.name, estTokens, skills.MaxGuideTokens)
		}
		t.Logf("%s.md: lines=%d / %d, bytes=%d, est_tokens=%d / %d",
			tc.name, lines, skills.MaxGuideLines, len(md), estTokens, skills.MaxGuideTokens)

		// 双重防误载：frontmatter description 与正文头部均需包含 ONLY load when。
		if strings.Count(md, "ONLY load when") < 2 {
			t.Fatalf("L4 %s.md 必须具备 frontmatter + 正文双重 'ONLY load when' 防误载声明", tc.name)
		}
		for _, anchor := range tc.anchors {
			if !strings.Contains(md, anchor) {
				t.Fatalf("L4 %s.md 缺失必备锚点: %q", tc.name, anchor)
			}
		}
	}
}

// buildLegacyIdentifierPattern 构造按标识符边界（非 [A-Za-z0-9_-] 邻接）匹配的正则，
// 精确拦截已废弃旧工具名/标识符，同时避免误杀正常英文词或常规缩写。
func buildLegacyIdentifierPattern(term string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)(?:^|[^a-z0-9_-])` + regexp.QuoteMeta(term) + `(?:$|[^a-z0-9_-])`)
}

// TestForbiddenLegacyTermsAcrossAllSkills 严禁任何 vNext Skill 混入已废弃的 v1 工具名或旧标识符。
func TestForbiddenLegacyTermsAcrossAllSkills(t *testing.T) {
	forbiddenIdentifiers := []string{
		"room_ctl",
		"nerv_skill",
		"TCB",
		"ask_human",
		"WebAuthn",
		"swarm_ctl",
		"board_post",
		"board_read",
		"swarm_park",
		"dm_send",
		"ref_get",
		"forum_browse",
		"forum_search",
		"forum_post",
		"nerv_swarm",
		"nerv-monitor",
		"swarm_monitor",
	}

	patterns := make(map[string]*regexp.Regexp, len(forbiddenIdentifiers))
	for _, term := range forbiddenIdentifiers {
		patterns[term] = buildLegacyIdentifierPattern(term)
	}

	for _, name := range skills.Names() {
		md, _ := skills.Get(name)
		for _, term := range forbiddenIdentifiers {
			if patterns[term].FindStringIndex(md) != nil {
				t.Fatalf("Skill %q 不得包含已废弃旧标识符 %q", name, term)
			}
		}
	}

	// 回归校验：正常英文词与非废弃片段不得被误杀，确切旧标识符必须被拦截。
	allowedSamples := []string{
		"Enable runtime monitoring and health monitor alerts.",
		"Model 48B handles long-context synthesis well; nerv-swarm uses MCP.",
	}
	for _, sample := range allowedSamples {
		for _, term := range forbiddenIdentifiers {
			if patterns[term].FindStringIndex(sample) != nil {
				t.Fatalf("正常文本 %q 不应被废弃标识符 %q 误杀", sample, term)
			}
		}
	}
	for _, bad := range []struct {
		text string
		term string
	}{
		{"请调用 `room_ctl` 开启会议室", "room_ctl"},
		{"启动 nerv-monitor 巡检", "nerv-monitor"},
		{"委托 swarm_monitor 常驻看护", "swarm_monitor"},
		{"调用 board_post(text=...)", "board_post"},
		{"传入 ask_human=true", "ask_human"},
		{"旧版 nerv_swarm 工具", "nerv_swarm"},
	} {
		if patterns[bad.term].FindStringIndex(bad.text) == nil {
			t.Fatalf("废弃标识符 %q 应拦截样本 %q", bad.term, bad.text)
		}
	}
}
