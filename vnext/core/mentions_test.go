package core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestExtractMentions(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		{
			name: "基础去重与小写归一化",
			text: "@Coordinator 请验收，顺便通知 @Worker-1 和 @worker-1 与 @ALL",
			want: []string{"coordinator", "worker-1", "all"},
		},
		{
			name: "中文字符与中英文标点紧邻",
			text: "请@core-arch处理，再交给(@verifier_1)、[@worker-2]：@arbiter！",
			want: []string{"core-arch", "verifier_1", "worker-2", "arbiter"},
		},
		{
			name: "跳过反引号围栏代码块",
			text: "先看代码：\n```go\n// @ghost-1\nconst s = \"@ghost-2\"\n```\n完成后通知 @real-worker",
			want: []string{"real-worker"},
		},
		{
			name: "跳过波浪号围栏与缩进围栏",
			text: "  ~~~markdown\n  @ghost-tilde\n  ~~~\n通知 @alice",
			want: []string{"alice"},
		},
		{
			name: "未闭合围栏延续至文末",
			text: "@before\n```\n@inside-unclosed\n@still-inside",
			want: []string{"before"},
		},
		{
			name: "跳过单反引号与双反引号行内代码",
			text: "不要唤醒 `@ghost-inline` 也不要唤醒 `` `@ghost-double` ``，只叫 @bob",
			want: []string{"bob"},
		},
		{
			name: "孤立未闭合反引号不吞噬后续正文",
			text: "这里有个孤立反引号 ` 但后面的 @carol 仍应被提取",
			want: []string{"carol"},
		},
		{
			name: "跳过邮箱地址与域名",
			text: "发邮件给 alice@example.com 或 dev+ops_1@sub.nerv.io，以及裸域名 @example.com，抄送 @dave",
			want: []string{"dave"},
		},
		{
			name: "跳过 scoped package 包名",
			text: "升级 @nerv/web-console、@nerv/sdk-ts 和 @types/node，找 @frontend 处理",
			want: []string{"frontend"},
		},
		{
			name: "跳过 URL 路径与双 @",
			text: "参考 https://example.com/@profile 和 @@noise，句末点号 @eve. 下一句",
			want: []string{"eve"},
		},
		{
			name: "无 @ 时返回 nil",
			text: "普通纯文本没有提及任何人",
			want: nil,
		},
		{
			name: "中文否定前缀（括号与动词）跳过误提",
			text: "（勿抄送 @coordinator）请勿通知 @parent，切勿唤醒 @boss，不要打扰 @lead",
			want: nil,
		},
		{
			name: "中文否定前缀直连 @ 与常见变体",
			text: "不要 @coordinator，别@boss，禁 @all，严禁唤醒 @parent，无需打扰 @ops，不抄送 @pm，不@qa，不要再通知 @cto",
			want: nil,
		},
		{
			name: "中文否定前缀含冒号与斜杠组合动词及中英混排",
			text: "勿抄送：@coordinator，勿抄送/通知 @parent，不要 cc @boss，别 ping @all，无需 notify: @ops",
			want: nil,
		},
		{
			name: "英文否定前缀与大小写变体",
			text: "don't cc @coordinator; Don’t @boss; DO NOT NOTIFY @parent; never ping @all; no cc: @ops; not mention @pm; try not to wake @lead",
			want: nil,
		},
		{
			name: "正常点名与否定语境混合仅保留正例",
			text: "@verifier 请验收，勿抄送 @coordinator；ping @worker-1, not @parent；请 @qa 复核（don't cc @coordinator）",
			want: []string{"verifier", "worker-1", "qa"},
		},
		{
			name: "否定并列连词跳过同短语后续 @name 且不跨逗号或换行",
			text: "勿抄送 @coordinator 和 @all，请 @verifier 验收；don't cc @parent or @boss\n@worker-2 请跟进（勿抄送 @a、@b / @c）",
			want: []string{"verifier", "worker-2"},
		},
		{
			name: "先否定后正面点名同一成员仍应提取",
			text: "本阶段勿抄送 @coordinator，若验收失败请直接通知 @coordinator",
			want: []string{"coordinator"},
		},
		{
			name: "中文非否定形近词与双重否定不误杀",
			text: "特别通知 @verifier，分别抄送 @bob，不得不通知 @carol，不能不唤醒 @dave，要不要 @eve，要不 @judy 看看，要不通知 @kate，别忘了 @frank，门禁 @grace，解禁 @heidi，行不 @ivan",
			want: []string{"verifier", "bob", "carol", "dave", "eve", "judy", "kate", "frank", "grace", "heidi", "ivan"},
		},
		{
			name: "英文非否定形近词与固定句式不误杀",
			text: "whenever @alice posts, why not @bob, No @carol I disagree, not only @dave, don't forget to notify @eve, mapping @frank",
			want: []string{"alice", "bob", "carol", "dave", "eve", "frank"},
		},
		{
			name: "跳过 7 到 40 位 Git Commit SHA 假点名",
			text: "修复见 @5cd2d59、@90cd3cb、@dcfee5e、大写 @5CD2D59、12位 @5cd2d59a1b2c 与 40位 @0123456789abcdef0123456789abcdef01234567，请 @verifier 验收",
			want: []string{"verifier"},
		},
		{
			name: "仅含 Git Commit SHA 时返回 nil",
			text: "合并 commit @5cd2d59 与 @90cd3cb 完成",
			want: nil,
		},
		{
			name: "非 Git Commit SHA 的短名与边界名不被误杀",
			text: "通知 @abc123、@worker1、@deadbeef、@1234567、@a1b2-c3d 与超长41位 @a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c",
			want: []string{"abc123", "worker1", "deadbeef", "1234567", "a1b2-c3d", "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExtractMentions(tc.text)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ExtractMentions 结果不匹配:\n  got = %#v\n  want= %#v", got, tc.want)
			}
		})
	}
}

func TestShouldSpillAndPlanInlineOrSpill(t *testing.T) {
	exact := strings.Repeat("a", DefaultSpillThresholdBytes)
	over := exact + "b"

	spilled, err := ShouldSpill(exact, 0)
	if err != nil || spilled {
		t.Fatalf("恰好等于默认阈值 4096B 不应溢出: spilled=%v err=%v", spilled, err)
	}
	spilled, err = ShouldSpill(over, 0)
	if err != nil || !spilled {
		t.Fatalf("超过 4096B 应当溢出: spilled=%v err=%v", spilled, err)
	}
	if _, err := ShouldSpill("abc", -1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负阈值期望 ErrInvalidArgument，实际 %v", err)
	}

	// 未溢出场景：保持原文热内联
	inlinePlan, err := PlanInlineOrSpill("第一行\n第二行\n", SpillOptions{})
	if err != nil {
		t.Fatalf("未溢出规划失败: %v", err)
	}
	if inlinePlan.Spilled || inlinePlan.InlineText != "第一行\n第二行\n" || inlinePlan.URI != "" || inlinePlan.TotalLines != 2 {
		t.Fatalf("未溢出 SpillPlan 不符合预期: %+v", inlinePlan)
	}

	// 多行溢出场景：校验 SHA-256 与头尾行数摘要
	var b strings.Builder
	for i := 1; i <= 120; i++ {
		fmt.Fprintf(&b, "line-%03d: 这是用于验证 Inline & Spill 自动溢出对象柜的日志内容\n", i)
	}
	bigText := b.String()
	wantSum := sha256.Sum256([]byte(bigText))
	wantSHA := hex.EncodeToString(wantSum[:])

	plan, err := PlanInlineOrSpill(bigText, SpillOptions{})
	if err != nil {
		t.Fatalf("多行溢出规划失败: %v", err)
	}
	if !plan.Spilled || plan.SHA256 != wantSHA || plan.URI != "artifact://"+wantSHA {
		t.Fatalf("溢出指针计算错误: %+v", plan)
	}
	if plan.TotalLines != 120 || plan.OriginalBytes != len(bigText) {
		t.Fatalf("溢出统计错误: lines=%d bytes=%d", plan.TotalLines, plan.OriginalBytes)
	}
	if !strings.Contains(plan.Summary, "line-001") || !strings.Contains(plan.Summary, "line-120") || !strings.Contains(plan.Summary, "omitted 110 lines") {
		t.Fatalf("头尾摘要内容不符合预期:\n%s", plan.Summary)
	}
	if !strings.Contains(plan.InlineText, plan.URI) {
		t.Fatalf("InlineText 应携带溢出指针 %s，实际:\n%s", plan.URI, plan.InlineText)
	}
}

func TestBuildHeadTailSummaryUTF8SafetyAndErrors(t *testing.T) {
	// 单行超大中文文本：确保字节裁剪绝不截断多字节 UTF-8 字符
	hugeChinese := strings.Repeat("中文日志测试", 500) // 9000 bytes
	summary, err := BuildHeadTailSummary(hugeChinese, 5, 5, 200)
	if err != nil {
		t.Fatalf("单行超大中文摘要裁剪失败: %v", err)
	}
	if len(summary) > 200 {
		t.Fatalf("摘要超过 maxBytes 上限: len=%d > 200", len(summary))
	}
	if !utf8.ValidString(summary) {
		t.Fatalf("裁剪后产生了非法 UTF-8 字节序列: %q", summary)
	}
	if !strings.Contains(summary, "truncated") {
		t.Fatalf("单行超限摘要应包含截断标记，实际: %q", summary)
	}

	// 极小 maxBytes 场景仍需严格守住 UTF-8 与字节上限
	tiny, err := BuildHeadTailSummary(hugeChinese, 2, 2, 10)
	if err != nil {
		t.Fatalf("极小 maxBytes 裁剪失败: %v", err)
	}
	if len(tiny) > 10 || !utf8.ValidString(tiny) {
		t.Fatalf("极小 maxBytes 结果非法: len=%d valid=%v", len(tiny), utf8.ValidString(tiny))
	}

	// 负参数直接报错
	if _, err := BuildHeadTailSummary("abc", -1, 2, 100); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负 headLines 期望 ErrInvalidArgument，实际 %v", err)
	}
	if _, err := PlanInlineOrSpill("abc", SpillOptions{TailLines: -2}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负 TailLines 期望 ErrInvalidArgument，实际 %v", err)
	}
}
