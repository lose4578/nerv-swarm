package clitui_test

import (
	"context"
	"fmt"
	"image/color"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	clitui "github.com/lose4578/nerv-swarm/clients/cli-tui"
)

var layerTestDims = [][2]int{
	{150, 40}, // 宽屏三栏
	{120, 34}, // 宽屏边界
	{100, 32}, // 中屏双栏 + 底部预览
	{58, 30},  // 窄屏单栏
}

func newDemoTestModel(t *testing.T, cfg clitui.BoardTUIConfig) (*clitui.BoardTUIModel, *clitui.DemoBackend) {
	t.Helper()
	fixedNow := time.Date(2026, 12, 29, 22, 30, 0, 0, time.UTC)
	cwd := cfg.Cwd
	if cwd == "" {
		cwd = "/workspace/nerv-swarm"
	}
	demo := clitui.NewDemoBackend(cwd, func() time.Time { return fixedNow })
	cfg.Backend = demo
	cfg.Cwd = cwd
	if cfg.NowFn == nil {
		cfg.NowFn = func() time.Time { return fixedNow }
	}
	if cfg.FetchFn == nil {
		cfg.FetchFn = func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return demo.FetchSnapshot(ctx, sid, cwd)
		}
	}
	if cfg.Width == 0 {
		cfg.Width = 150
	}
	if cfg.Height == 0 {
		cfg.Height = 40
	}
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), cfg)
	snap, err := cfg.FetchFn(context.Background(), cfg.InitialSwarm)
	if err != nil {
		t.Fatalf("加载演示快照失败: %v", err)
	}
	m.ApplySnapshot(snap, nil)
	return m, demo
}

func assertExactFrame(t *testing.T, name, frame string, w, h int) {
	t.Helper()
	rows := strings.Split(frame, "\n")
	if len(rows) != h {
		t.Fatalf("%s 渲染行数=%d，期望=%d", name, len(rows), h)
	}
	for i, row := range rows {
		plain := stripANSIForTest(row)
		if cols := lipgloss.Width(plain); cols > w {
			t.Fatalf("%s 第 %d 行超宽（%d > %d）: %q", name, i+1, cols, w, plain)
		}
		for _, r := range plain {
			if unicode.Is(unicode.Co, r) {
				t.Fatalf("%s 第 %d 行包含私有区字符 U+%04X（严禁依赖 Nerd Fonts）: %q", name, i+1, r, plain)
			}
		}
	}
}

func layerCellBG(frame string, w, h, x, y int) color.Color {
	return lipgloss.NewCanvas(w, h).Compose(lipgloss.NewLayer(frame)).CellAt(x, y).Style.Bg
}

func layerRowBrightness(frame string, w, h, y int) float64 {
	canvas := lipgloss.NewCanvas(w, h).Compose(lipgloss.NewLayer(frame))
	sum, n := 0.0, 0
	for x := range w {
		if c := canvas.CellAt(x, y); c.Style.Fg != nil && strings.TrimSpace(c.Content) != "" {
			r, g, b, _ := c.Style.Fg.RGBA()
			sum += float64(r+g+b) / 3
			n++
		}
	}
	return sum / float64(max(1, n))
}

func clickRenderedText(t *testing.T, m *clitui.BoardTUIModel, w, h int, needle string) {
	t.Helper()
	rows := strings.Split(m.Render(w, h), "\n")
	for y, r := range rows {
		plain := stripANSIForTest(r)
		if idx := strings.Index(plain, needle); idx >= 0 {
			x := lipgloss.Width(plain[:idx]) + 1
			drainModelMsg(m, tea.MouseClickMsg{X: x, Y: y, Button: tea.MouseLeft}, 0)
			return
		}
	}
	t.Fatalf("未在 %dx%d 画面中找到可点击文本 %q", w, h, needle)
}

// TestTUIEveryViewZeroOverflow 验证四档尺寸、深浅主题下全部四个视图与空态均精确对齐零超宽、零私有区字符。
func TestTUIEveryViewZeroOverflow(t *testing.T) {
	t.Parallel()
	views := []struct {
		name string
		key  string
		want []string
	}{
		{"成员", "1", []string{"1 成员", "coordinator", "STALE", "Context 健康", "[g] 本群协作星图"}},
		{"聊天", "2", []string{"2 聊天", "#全部", "#主频道", "私信 @verifier", "[📎 溢出 · v 展开]"}},
		{"裁决与交付", "3", []string{"3 裁决", "待人工介入", "Worktree 交付分支", "Fresh Arbiter 裁决时间线"}},
		{"会议室", "4", []string{"4 会议室", "[进行中]", "[讨论]", "[已关闭]", "[盲评]"}},
	}

	for _, light := range []bool{false, true} {
		for _, dim := range layerTestDims {
			w, h := dim[0], dim[1]
			for _, v := range views {
				m, _ := newDemoTestModel(t, clitui.BoardTUIConfig{Width: w, Height: h})
				if light {
					drainModelMsg(m, tea.BackgroundColorMsg{Color: color.White}, 0)
				}
				_ = m.Render(w, h)
				runVNextKey(m, v.key)
				frame := m.Render(w, h)
				name := fmt.Sprintf("%s(%dx%d,light=%t)", v.name, w, h, light)
				assertExactFrame(t, name, frame, w, h)
				plain := stripANSIForTest(frame)
				for _, want := range v.want {
					if !strings.Contains(plain, want) {
						t.Fatalf("%s 缺少关键内容 %q\n%s", name, want, plain)
					}
				}
			}

			// 空快照安全渲染
			empty := clitui.NewBoardTUIModel("")
			empty.ApplySnapshot(clitui.BoardSnapshot{UpdatedAt: "2026-12-29T22:30:00Z"}, nil)
			assertExactFrame(t, fmt.Sprintf("空快照(%dx%d)", w, h), empty.Render(w, h), w, h)
		}
	}
}

// TestTUIEveryCardZeroOverflow 逐一打开全部 Z=+1 悬浮大卡与 Z=+2 表单，验证四档标准尺寸与 40x14 极小视口均零溢出。
func TestTUIEveryCardZeroOverflow(t *testing.T) {
	t.Parallel()
	cards := []struct {
		name string
		keys []string
		want string
	}{
		{"全局拓扑树", []string{"M"}, "node-local"},
		{"节点能力矩阵", []string{"M", "right"}, "实测 Harness"},
		{"论坛与记忆（论坛帖子）", []string{"F"}, "ADR-01"},
		{"论坛与记忆（帖子详情）", []string{"F", "enter"}, "全部异步回帖"},
		{"论坛与记忆（项目活记忆）", []string{"F", "tab"}, "mem://mem-demo-1"},
		{"论坛发新帖表单", []string{"F", "n"}, "发布新帖"},
		{"论坛异步回帖表单", []string{"F", "r"}, "发表回帖"},
		{"待人工介入", []string{"I"}, "待人工介入"},
		{"中文操作菜单", []string{"space"}, "发起新蜂群"},
		{"快捷键帮助", []string{"?"}, "蜂群观察与人机协同"},
		{"本群协作星图", []string{"g"}, "worker-r1 ↶"},
		{"成员详情放大", []string{"enter"}, "Context 画像"},
		{"聊天原文放大", []string{"2", "v"}, "依赖隔离与渲染压测报告"},
		{"Worktree Diff 浮层", []string{"3", "j", "j", "enter"}, "交付 Diff：worker-r1"},
		{"开放会议室详情悬浮卡", []string{"4", "enter"}, "时间序人机异步讨论流"},
		{"盲评会议室详情悬浮卡", []string{"4", "j", "enter"}, "claude-reviewer"},
		{"新建会议室表单", []string{"4", "n"}, "open 自由讨论"},
		{"会议室异步发言表单", []string{"4", "r"}, "人类异步发言零阻塞"},
		{"2 字段发起新蜂群", []string{"N"}, "工作目录"},
		{"干净主对话表单", []string{"m"}, "唯一人类主对话入口"},
		{"停群二次确认表单", []string{"X"}, "将停止本蜂群全部运行中成员"},
	}

	for _, dim := range layerTestDims {
		w, h := dim[0], dim[1]
		t.Run(fmt.Sprintf("%dx%d", w, h), func(t *testing.T) {
			t.Parallel()
			for _, c := range cards {
				m, _ := newDemoTestModel(t, clitui.BoardTUIConfig{Width: w, Height: h})
				_ = m.Render(w, h)
				for _, k := range c.keys {
					runVNextKey(m, k)
				}
				frame := m.Render(w, h)
				assertExactFrame(t, c.name, frame, w, h)
				plain := stripANSIForTest(frame)
				if !strings.Contains(plain, "[Esc 返回]") {
					t.Fatalf("%s 缺少 [Esc 返回] 按钮\n%s", c.name, plain)
				}
				// 滚动验证正文可达
				found := strings.Contains(plain, c.want)
				for i := 0; i < 40 && !found; i++ {
					runVNextKey(m, "down")
					found = strings.Contains(stripANSIForTest(m.Render(w, h)), c.want)
				}
				if !found {
					t.Fatalf("%s 未渲染出期望正文 %q\n%s", c.name, c.want, plain)
				}
				// 极小视口不崩不溢出
				assertExactFrame(t, c.name+"(40x14)", m.Render(40, 14), 40, 14)
			}
		})
	}
}

// TestTUILayerStackDepthDimmingShadowAndMouseIsolation 验证 Z=0/+1/+2 逐层幕布压暗、右下投影、Esc 像素还原与鼠标事件隔离。
func TestTUILayerStackDepthDimmingShadowAndMouseIsolation(t *testing.T) {
	t.Parallel()
	const w, h = 150, 40
	m, _ := newDemoTestModel(t, clitui.BoardTUIConfig{Width: w, Height: h})
	base := m.Render(w, h)

	// Z=+1 论坛与记忆大卡
	runVNextKey(m, "F")
	one := m.Render(w, h)
	if !strings.Contains(stripANSIForTest(one), "工作台 › 论坛与记忆") {
		t.Fatalf("Z=+1 缺少面包屑\n%s", stripANSIForTest(one))
	}

	// Z=+2 在论坛与记忆大卡上按 N 叠出新建蜂群表单
	runVNextKey(m, "N")
	two := m.Render(w, h)
	if !strings.Contains(stripANSIForTest(two), "论坛与记忆 › 发起新蜂群") {
		t.Fatalf("Z=+2 缺少叠加表单面包屑\n%s", stripANSIForTest(two))
	}

	// 逐层压暗：底层外露行亮度严格递减 b0 > b1 > b2
	b0, b1, b2 := layerRowBrightness(base, w, h, 1), layerRowBrightness(one, w, h, 1), layerRowBrightness(two, w, h, 1)
	if !(b0 > b1 && b1 > b2) {
		t.Fatalf("期望逐层幕布压暗亮度递减 b0 > b1 > b2，实际 %.0f → %.0f → %.0f", b0, b1, b2)
	}

	// 右下投影检测：表单卡片右侧两列有投影底色，更远处与顶行保持透明底
	rows := strings.Split(two, "\n")
	topRow := slices.IndexFunc(rows, func(r string) bool { return strings.Contains(stripANSIForTest(r), "› 发起新蜂群") })
	if topRow < 0 {
		t.Fatal("未定位到 Z=+2 顶边框行")
	}
	plainTop := stripANSIForTest(rows[topRow])
	marker := "[Esc 返回] ─╮"
	idx := strings.Index(plainTop, marker)
	if idx < 0 {
		t.Fatalf("未找到顶边框右端标记 %q: %q", marker, plainTop)
	}
	right := lipgloss.Width(plainTop[:idx+len(marker)])
	if layerCellBG(two, w, h, right, topRow+3) == nil || layerCellBG(two, w, h, right+1, topRow+3) == nil {
		t.Fatal("悬浮卡右侧应存在两列投影底色")
	}
	if layerCellBG(two, w, h, right+3, topRow+3) != nil || layerCellBG(two, w, h, right, topRow) != nil {
		t.Fatal("投影仅应向右下偏移，背景其余区域必须保持透明底")
	}

	// 鼠标点在 Z=+2 之外但 Z=+1 之内：只关闭 Z=+2 表单，保留 Z=+1 活记忆大卡
	drainModelMsg(m, tea.MouseClickMsg{X: 12, Y: 6, Button: tea.MouseLeft}, 0)
	if m.Render(w, h) != one {
		t.Fatal("点击 Z=+2 外部暗处应退回 Z=+1，且画面与先前完全一致")
	}

	// 鼠标点在 Z=+1 之外（压在顶栏 (0,0) 上）：退回 Z=0 且绝不穿透触发顶栏
	drainModelMsg(m, tea.MouseClickMsg{X: 0, Y: 0, Button: tea.MouseLeft}, 0)
	if m.Render(w, h) != base {
		t.Fatal("点击 Z=+1 外部暗处应退回 Z=0，且底层画面像素级完全还原")
	}

	// 大卡之间直达切换不堆叠：M → F → I 后一次 Esc 即回底层
	runVNextKey(m, "M")
	runVNextKey(m, "F")
	runVNextKey(m, "I")
	runVNextKey(m, "esc")
	if m.Render(w, h) != base {
		t.Fatal("Z=+1 大卡直达切换后一次 Esc 应直接回到底层工作台")
	}
}

// TestTUIInitialOverlayAndProjectLanding 验证 --overlay 直达任意 Z=+1 悬浮卡与 --project 初始项目定位。
func TestTUIInitialOverlayAndProjectLanding(t *testing.T) {
	t.Parallel()
	cases := []struct {
		overlay string
		want    string
	}{
		{"map", "工作台 › 全局总览图"},
		{"nodes", "实测 Harness 能力"},
		{"forum", "ADR-01"},
		{"memory", "mem://mem-demo-1"},
		{"inbox", "工作台 › 待人工介入"},
		{"star", "本群协作星图"},
		{"palette", "工作台 › 操作菜单"},
		{"help", "工作台 › 快捷键帮助"},
	}
	for _, tc := range cases {
		m, _ := newDemoTestModel(t, clitui.BoardTUIConfig{InitialOverlay: tc.overlay})
		plain := stripANSIForTest(m.Render(150, 40))
		if !strings.Contains(plain, tc.want) {
			t.Fatalf("--overlay %s 未在首帧打开对应浮层（缺少 %q）\n%s", tc.overlay, tc.want, plain)
		}
	}

	// --project 定位到副项目 nerv-swarm-docs
	mProj, _ := newDemoTestModel(t, clitui.BoardTUIConfig{InitialProject: "nerv-swarm-docs"})
	if mProj.SelectedSwarm != "sw-demo-docs" {
		t.Fatalf("--project nerv-swarm-docs 期望落在 sw-demo-docs，实际 %q", mProj.SelectedSwarm)
	}
}

// TestTUIDemoInteractiveFullLoop 验证 --demo 模式零网络下的完整交互闭环（查看 Diff、展开原文、回复消解红点、活记忆搜索、建群、停群）。
func TestTUIDemoInteractiveFullLoop(t *testing.T) {
	t.Parallel()
	m, _ := newDemoTestModel(t, clitui.BoardTUIConfig{Width: 140, Height: 38})

	plain0 := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(plain0, "◆ NERV-SWARM") || !strings.Contains(plain0, "◆ DEMO") || !strings.Contains(plain0, "[I ▲2 待介入]") {
		t.Fatalf("--demo 顶栏缺少品牌、DEMO 标识或双升级红点\n%s", plain0)
	}
	if !strings.Contains(plain0, "Tok 23.8k/6.7k") || !strings.Contains(plain0, "$0.363+") || !strings.Contains(plain0, "[部分]") {
		t.Fatalf("--demo 顶栏缺少紧凑遥测摘要\n%s", plain0)
	}

	// 1. 点击左栏切换到「已结束」分组并展开
	clickRenderedText(t, m, 140, 38, "已结束 (1)")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "已完成历史蜂群") {
		t.Fatal("点击已结束分组应展开历史蜂群")
	}
	clickRenderedText(t, m, 140, 38, "▲ 3D 分层")
	if m.SelectedSwarm != "sw-demo-main" {
		t.Fatalf("点击活跃蜂群应切回 sw-demo-main，实际 %q", m.SelectedSwarm)
	}

	// 2. 通过 I 队列先按 r 逐条消解第 1 条升级（▲2 → ▲1），再按 Enter 回复主控定向消解第 2 条升级（▲1 → 清零）
	runVNextKey(m, "I")
	runVNextKey(m, "r")
	plainAfterOne := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(plainAfterOne, "第 1 / 1 项") {
		t.Fatalf("逐条消解第 1 条升级后 I 队列应保留剩余 1 条升级\n%s", plainAfterOne)
	}
	runVNextKey(m, "enter")
	runVNextText(m, "批准合并，确认使用 ~/.nerv-swarm")
	runVNextKey(m, "ctrl+s")
	runVNextKey(m, "esc")
	plainAfterAll := stripANSIForTest(m.Render(140, 38))
	if strings.Contains(plainAfterAll, "待介入]") {
		t.Fatalf("演示模式下两条升级逐条处理完后红点应清零\n%s", plainAfterAll)
	}

	// 3. F 论坛与记忆：先测试论坛发新帖/异步回帖/置顶轮换，再 Tab 切到活记忆全文搜索
	runVNextKey(m, "F")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "ADR-01") {
		t.Fatal("演示模式 F 浮层应默认展示项目论坛帖子")
	}
	// 发新帖
	runVNextKey(m, "n")
	runVNextText(m, "演示人类新帖：验收异步论坛")
	runVNextKey(m, "tab")
	runVNextKey(m, "right") // 切到 proposal 提案
	runVNextKey(m, "tab")
	runVNextText(m, "@coordinator 请异步复核本提案")
	runVNextKey(m, "ctrl+s")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "演示人类新帖：验收异步论坛") {
		t.Fatal("演示模式发新帖后列表应立即出现新帖")
	}
	// 进帖查看并发表异步回帖 + 轮换置顶状态 + Esc 返回列表
	runVNextKey(m, "enter")
	runVNextKey(m, "r")
	runVNextText(m, "@worker-r1 演示异步回帖确认")
	runVNextKey(m, "ctrl+s")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "演示异步回帖确认") {
		t.Fatal("演示模式回帖后帖子详情应立即刷新出新回帖")
	}
	runVNextKey(m, "p")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "[置顶]") {
		t.Fatal("演示模式按 p 应将 open 帖子切换为 [置顶]")
	}
	runVNextKey(m, "esc")
	// Tab 切到项目活记忆并执行搜索
	runVNextKey(m, "tab")
	runVNextKey(m, "/")
	runVNextText(m, "serve.addr")
	runVNextKey(m, "enter")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "命中 1 条活记忆") {
		t.Fatal("演示模式活记忆搜索应命中 1 条")
	}
	runVNextKey(m, "esc")

	// 3b. 4 会议室：新建开放会议室 + 人类异步发言 + 关闭会议室
	runVNextKey(m, "4")
	runVNextKey(m, "n")
	runVNextText(m, "演示开放会议室议题")
	runVNextKey(m, "enter")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "演示开放会议室议题") {
		t.Fatal("演示模式新建会议室后列表应展示新会议室")
	}
	runVNextKey(m, "enter")
	runVNextKey(m, "r")
	runVNextText(m, "@coordinator 演示会议室人类异步发言")
	runVNextKey(m, "ctrl+s")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "演示会议室人类异步发言") {
		t.Fatal("演示模式会议室发言后详情卡应立即呈现新消息")
	}
	runVNextKey(m, "c")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "[已关闭]") {
		t.Fatal("演示模式按 c 关闭会议室后应显示 [已关闭]")
	}
	runVNextKey(m, "esc")

	// 4. N 新建演示蜂群并 X 停止
	runVNextKey(m, "N")
	runVNextText(m, "演示新建联调群")
	runVNextKey(m, "enter")
	if m.SelectedSwarm != "sw-demo-new-1" {
		t.Fatalf("N 新建演示蜂群后应自动切入 sw-demo-new-1，实际 %q", m.SelectedSwarm)
	}
	runVNextKey(m, "X")
	runVNextText(m, "stop")
	runVNextKey(m, "enter")
	if !strings.Contains(stripANSIForTest(m.Render(140, 38)), "已结束") {
		t.Fatal("X 停止演示蜂群后应更新为已结束状态")
	}
}
