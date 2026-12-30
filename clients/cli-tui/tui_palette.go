package clitui

import (
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
)

// 本文件是中文操作菜单：把玻璃观察窗当前能做的核心操作列成一张可搜索的清单，支持中文与拼音首字母检索。

type paletteState struct {
	input  textinput.Model
	cursor int
	scroll scrollState
}

// command 是菜单中的一条动作；hint 为等价的快捷键。
type command struct {
	title string
	desc  string
	hint  string
	run   func() tea.Cmd
}

// commandText 将各处按钮的短标签对应到菜单中的完整名称与说明。
var commandText = map[string][2]string{
	"放大":     {"放大详情", "用大卡查看完整画像与关联裁决"},
	"看详情":    {"查看详情", "用大卡查看完整信息"},
	"看全文":    {"查看全文", "用大卡阅读完整内容"},
	"读全文":    {"阅读全文", "用大卡阅读完整内容"},
	"进入蜂群":   {"进入蜂群", "查看它的成员画像、聊天、裁决与会议室"},
	"协作星图":   {"打开本群星图", "查看主控居中协作拓扑与 Context 异常预警"},
	"发起新蜂群":  {"发起新蜂群", "指定工作目录与可选目标，启动一组自治成员"},
	"全局总览":   {"打开全局总览图", "所有算力节点、项目、蜂群一眼看全"},
	"论坛与记忆":  {"打开论坛与记忆", "浏览项目异步论坛（发帖/回帖/置顶/搜索）与活记忆"},
	"项目活记忆":  {"打开论坛与记忆", "浏览项目异步论坛（发帖/回帖/置顶/搜索）与活记忆"},
	"会议室详情":  {"打开会议室详情", "查看盲评异构立场与时间序人机异步讨论流"},
	"新建会议室":  {"新建会议室", "创建自由异步讨论或异构盲评对抗会议室"},
	"异步发言":   {"会议室异步发言", "在当前会议室发表人类观点（支持 @name 轻提醒）"},
	"关闭会议室":  {"关闭会议室", "关闭当前打开的会议室"},
	"看帖":     {"查看论坛帖子", "展开帖子正文与全部异步回帖流"},
	"发新帖":    {"发布论坛新帖", "在项目论坛发布讨论、提案、ADR、踩坑或提问"},
	"异步回帖":   {"论坛异步回帖", "回复当前论坛帖子（支持 @name 异步提醒）"},
	"置顶/结帖":  {"置顶或结帖", "轮换帖子状态：开放 → 置顶 → 已解决"},
	"主对话":    {"发主对话消息", "直发当前蜂群 @coordinator（不误清无关待介入升级）"},
	"交付Diff": {"查看交付 Diff", "查看该成员工作树相对基线的着色代码变更"},
	"展开原文":   {"展开归档原文", "拉取并阅读 artifact:// 完整内容"},
	"展开引用":   {"展开溯源引用", "拉取并阅读关联 artifact:// 完整内容"},
	"归档原文":   {"展开归档原文", "拉取并阅读辩论完整归档原文"},
	"对比大卡":   {"打开盲评对比大卡", "分段对比异构模型独立立场与耗时"},
	"回复主控":   {"回复待介入升级", "通过主对话答复并定向消解该升级项"},
	"标记已处理":  {"标记升级已处理", "逐条标记当前待介入升级事项为已处理"},
	"停止蜂群":   {"停止当前蜂群", "蜂群级安全阀：停止本群全部成员（需二次确认）"},
}

func (m *BoardTUIModel) openPalette() tea.Cmd {
	in := newConfiguredTextInput("想做什么？输入中文、拼音首字母或快捷键", 40, m.isDark)
	ly := &overlayLayer{kind: layerPalette, tone: toneAccent, palette: paletteState{input: in}}
	m.openCard(ly)
	return ly.palette.input.Focus()
}

type commandGroup struct {
	title    string
	commands []command
}

// paletteGroups 返回菜单内容：未输入时分为「当前最常用」与「创建与全局」两组，输入后合并为按匹配度排序的结果。
func (m *BoardTUIModel) paletteGroups(ly *overlayLayer) []commandGroup {
	common, global := m.vnextCommonCommands(), m.vnextGlobalCommands()
	global = slices.DeleteFunc(global, func(g command) bool {
		return slices.ContainsFunc(common, func(c command) bool { return c.title == g.title })
	})
	q := strings.TrimSpace(ly.palette.input.Value())
	if q == "" {
		return []commandGroup{{"当前最常用", common}, {"创建与全局", global}}
	}
	type hit struct {
		command
		rank int
	}
	var hits []hit
	for _, c := range slices.Concat(common, global) {
		if rank, ok := c.match(q); ok {
			hits = append(hits, hit{c, rank})
		}
	}
	slices.SortStableFunc(hits, func(a, b hit) int { return a.rank - b.rank })
	found := make([]command, len(hits))
	for i, h := range hits {
		found[i] = h.command
	}
	return []commandGroup{{"搜索结果", found}}
}

func (m *BoardTUIModel) paletteCommands(ly *overlayLayer) []command {
	var out []command
	for _, g := range m.paletteGroups(ly) {
		out = append(out, g.commands...)
	}
	return out
}

// match 判断搜索词是否命中并给出排序等级：快捷键 → 名称 → 拼音首字母 → 说明 → 跳字匹配。
func (c command) match(q string) (rank int, ok bool) {
	low, initials := strings.ToLower(q), pinyinInitials(c.title)
	title := strings.ToLower(c.title)
	switch {
	case q == c.hint:
		return 0, true
	case strings.Contains(title, low):
		return 1, true
	case strings.HasPrefix(initials, low):
		return 2, true
	case strings.Contains(initials, low) || strings.EqualFold(q, c.hint):
		return 3, true
	case strings.Contains(strings.ToLower(c.desc), low):
		return 4, true
	case isSubsequence(low, title) || isSubsequence(low, initials):
		return 5, true
	default:
		return 0, false
	}
}

func isSubsequence(q, s string) bool {
	rest := []rune(q)
	for _, r := range s {
		if len(rest) > 0 && r == rest[0] {
			rest = rest[1:]
		}
	}
	return len(rest) == 0
}

// pinyinTable 收录菜单名称中全部汉字的拼音首字母（多音字取菜单中的实际读音）；新增菜单项时须同步补充。
var pinyinTable = func() map[rune]rune {
	table := map[rune]rune{}
	for initial, chars := range map[rune]string{
		'b': "本帮比辩步闭标", 'c': "查出处", 'd': "大打待对档当读顶", 'f': "发放蜂付复", 'g': "归工关", 'h': "回会话活或",
		'j': "进交局捷键记介级建结", 'k': "看开快", 'l': "览论理", 'm': "盲目", 'p': "评",
		'q': "情全群起前", 'r': "入人", 's': "刷溯升室", 't': "停图退坛帖", 'w': "文",
		'x': "详消息新星项", 'y': "原用忆引源阅与议异言已", 'z': "止总助主展置",
	} {
		for _, r := range chars {
			table[r] = initial
		}
	}
	return table
}()

// pinyinInitials 将菜单名称转为可用拼音首字母检索的小写串，西文原样保留。
func pinyinInitials(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == ' ':
			return -1
		case r < 0x80:
			return r
		default:
			return pinyinTable[r]
		}
	}, strings.ToLower(s))
}

// ---------- 交互 ----------

func (m *BoardTUIModel) paletteKey(ly *overlayLayer, ks string, msg tea.Msg) tea.Cmd {
	n := len(m.paletteCommands(ly))
	switch ks {
	case "enter":
		return m.runPalette(ly)
	case "ctrl+k":
		m.popLayer()
		return nil
	case "down", "tab":
		ly.palette.cursor = min(ly.palette.cursor+1, max(0, n-1))
		return nil
	case "up", "shift+tab":
		ly.palette.cursor = max(0, ly.palette.cursor-1)
		return nil
	case "pgdown":
		ly.palette.cursor = min(ly.palette.cursor+8, max(0, n-1))
		return nil
	case "pgup":
		ly.palette.cursor = max(0, ly.palette.cursor-8)
		return nil
	}
	return m.updatePaletteInput(ly, msg)
}

func (m *BoardTUIModel) updatePaletteInput(ly *overlayLayer, msg tea.Msg) tea.Cmd {
	before := ly.palette.input.Value()
	var cmd tea.Cmd
	ly.palette.input, cmd = ly.palette.input.Update(msg)
	if ly.palette.input.Value() != before {
		ly.palette.cursor = 0
	}
	return cmd
}

// runPalette 收起菜单并执行选中的动作，效果与在工作台直接按快捷键完全一致。
func (m *BoardTUIModel) runPalette(ly *overlayLayer) tea.Cmd {
	commands := m.paletteCommands(ly)
	if len(commands) == 0 {
		return nil
	}
	m.popLayer()
	return commands[ly.palette.cursor].run()
}

func (m *BoardTUIModel) renderPaletteCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	doc := &listDoc{}
	index := 0
	for _, g := range m.paletteGroups(ly) {
		if len(g.commands) == 0 {
			continue
		}
		doc.note(t.sectionLine(g.title, "", toneAccent, w))
		for _, c := range g.commands {
			state := rowStateOf(index == ly.palette.cursor, true)
			hint := []span{{" ", t.text}, {" " + c.hint + " ", t.tones[toneInfo].soft}}
			doc.add(index, t.labelRow([]span{{padDisplayWidth(c.title, 16) + " ", t.bold}}, span{c.desc, t.muted}, nil, hint, w, state))
			index++
		}
	}
	if index == 0 {
		doc.note("", t.muted.Render(" 没有找到相关操作，换个词试试"))
	}
	foot := m.cardFoot(ly, []keyAction{actEnter("执行"), {key: "down", hint: "↑↓", label: "选择"}})
	head := []string{t.strong(toneAccent).Render("搜索 ") + inputView(&ly.palette.input, max(8, w-7)), ""}
	view := uiRect{ly.rect.x + 2, ly.rect.y + 1 + len(head), w, max(1, ly.cardBodyRows(foot)-len(head))}
	lines, rows, scroll := doc.window(&ly.palette.scroll, ly.palette.cursor, view)
	ly.rows = rows
	return m.cardBox(ly, append(head, lines...), foot, scroll, len(head))
}
