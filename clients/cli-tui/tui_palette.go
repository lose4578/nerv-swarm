package clitui

import (
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
)

// 本文件是中文操作菜单：把当前能做的事列成一张可搜索的清单，新手不需要记任何快捷键。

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
	"发指令":   {"发指令", "补充要求或纠正方向，成员马上能看到"},
	"查卡顿":   {"查卡顿原因", "看看它为什么停住不动"},
	"停本轮":   {"停本轮", "打断正在做的事，成员保留"},
	"跳终端":   {"跳到终端", "切到该成员所在的终端窗口"},
	"重启":    {"重启成员", "从最近的交接记录重新拉起"},
	"终止":    {"终止成员", "永久结束并删除工作目录，需要二次确认"},
	"放大":    {"放大详情", "用大卡查看完整信息与活动记录"},
	"看详情":   {"查看详情", "用大卡查看完整信息"},
	"看全文":   {"查看全文", "用大卡阅读完整内容"},
	"进入蜂群":  {"进入蜂群", "查看它的成员、聊天和任务"},
	"同意":    {"同意", "批准这次操作"},
	"拒绝":    {"拒绝", "不允许这次操作"},
	"浏览器":   {"用浏览器处理", "打开签字页查看并处理"},
	"浏览器签字": {"用浏览器签字", "这张卡必须到签字页确认"},
	"验签详情":  {"查看验签详情", "核对短码与签字方式"},
	"回答":    {"回答提问", "成员正在等你的答复"},
	"改状态":   {"改任务状态", "待办、进行中、受阻或完成"},
	"进会议室":  {"进会议室", "查看全部发言"},
	"发言":    {"在讨论室发言", "参与当前讨论"},
	"提交盲评":  {"提交盲评", "独立给出意见，揭晓前别人看不到"},
	"沉淀到论坛": {"沉淀到论坛", "把讨论结论写成帖子"},
	"紧急停止":  {"紧急停止蜂群", "全部成员立刻停下，需要二次确认"},
	"解除停止":  {"解除停止", "让停下的蜂群恢复工作"},

	"发消息":   {"发聊天消息", "写 @成员名 可以直接叫醒对方"},
	"添加成员":  {"添加 AI 成员", "给当前蜂群增加一位成员"},
	"新建任务":  {"新建任务", "写清要做什么，交给成员"},
	"新建讨论室": {"新建讨论室", "让多位成员讨论，或独立盲评"},
	"协作星图":  {"打开本群星图", "看成员之间怎么协作"},
	"发起新蜂群": {"发起新蜂群", "在项目里组建一组 AI 成员"},
	"全局总览":  {"打开全局总览图", "所有节点、项目、蜂群一眼看全"},
	"广场论坛":  {"打开广场论坛", "看帖、搜索、发帖"},

	// vNext 玻璃观察窗专属命令文案。
	"项目活记忆":  {"打开项目活记忆", "查看并全文检索项目沉淀的活记忆"},
	"主对话":    {"发主对话消息", "直发当前蜂群 @coordinator 并自动消解旧升级红点"},
	"交付Diff": {"查看交付 Diff", "查看该成员工作树相对基线的着色代码变更"},
	"展开原文":   {"展开归档原文", "拉取并阅读 artifact:// 完整内容"},
	"展开引用":   {"展开溯源引用", "拉取并阅读关联 artifact:// 完整内容"},
	"归档原文":   {"展开归档原文", "拉取并阅读辩论完整归档原文"},
	"对比大卡":   {"打开盲评对比大卡", "分段对比异构模型独立立场与耗时"},
	"回复主控":   {"回复待介入升级", "通过唯一主对话答复并消解升级红点"},
	"停止蜂群":   {"停止当前蜂群", "蜂群级安全阀：停止本群全部成员（需二次确认）"},
}

func (m *BoardTUIModel) openPalette() tea.Cmd {
	in := newConfiguredTextInput("想做什么？输入中文、拼音首字母或快捷键", 40, m.isDark)
	ly := &overlayLayer{kind: layerPalette, tone: toneAccent, palette: paletteState{input: in}}
	m.openCard(ly)
	return ly.palette.input.Focus()
}

// commonCommands 随底层当前对象动态生成最相关的动作，与右栏按钮同源。
func (m *BoardTUIModel) commonCommands() []command {
	if m.isVNext() {
		return m.vnextCommonCommands()
	}
	subject := m.currentSubject()
	if subject == nil {
		return nil
	}
	v := m.describe(subject, 40)
	var out []command
	add := func(a keyAction, run func() tea.Cmd) {
		text := commandText[a.label]
		if !slices.ContainsFunc(out, func(c command) bool { return c.title == text[0] }) {
			out = append(out, command{title: text[0], desc: text[1], hint: a.hint, run: run})
		}
	}
	for _, a := range slices.Concat(v.actions, v.more) {
		add(a, func() tea.Cmd { return m.handleKey(a.key) })
	}
	if m.SelectedSwarm != "" && len(out) < 3 { // 动作较少的对象补上蜂群内最常用的两件事
		add(act("m", "发消息"), m.openPostMessageForm)
		add(m.createAction(), m.openCreateForm)
	}
	return out[:min(6, len(out))]
}

func (m *BoardTUIModel) globalCommands() []command {
	if m.isVNext() {
		return m.vnextGlobalCommands()
	}
	press := func(key string) func() tea.Cmd { return func() tea.Cmd { return m.handleKey(key) } }
	webKey := "o"
	if _, ok := m.currentSubject().(BoardInboxCard); ok {
		webKey = "w" // 选中审批卡时 o 直达签字页
	}
	item := func(label, hint string, run func() tea.Cmd) command {
		return command{commandText[label][0], commandText[label][1], hint, run}
	}
	return []command{
		item("发起新蜂群", "N", func() tea.Cmd { return m.openWizard(wizardSwarm) }),
		{"创建新项目", "关联一份代码仓库", "N", func() tea.Cmd { return m.openWizard(wizardProject) }},
		item("添加成员", "1 n", m.openSpawnForm),
		item("发消息", "2 m", m.openPostMessageForm),
		item("新建任务", "3 n", m.openTaskForm),
		item("新建讨论室", "4 n", m.openRoomForm),
		item("全局总览", "M", press("M")),
		item("广场论坛", "F", press("F")),
		{"打开待审批中心", "集中处理需要你确认的事", "I", press("I")},
		item("协作星图", "1 g", func() tea.Cmd {
			if m.SelectedSwarm == "" {
				return m.needSwarm()
			}
			m.openStar()
			return nil
		}),
		{"打开网页控制台", "在浏览器里查看当前内容", webKey, press("w")},
		{"刷新", "立即获取最新状态", "r", press("r")},
		{"查看快捷键帮助", "全部按键与鼠标操作", "?", press("?")},
		{"退出", "关闭控制台，成员继续工作", "q", press("q")},
	}
}

type commandGroup struct {
	title    string
	commands []command
}

// paletteGroups 返回菜单内容：未输入时分为「当前最常用」与「创建与全局」两组，输入后合并为按匹配度排序的结果。
func (m *BoardTUIModel) paletteGroups(ly *overlayLayer) []commandGroup {
	common, global := m.commonCommands(), m.globalCommands()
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
		'b': "本帮比辩", 'c': "查重成处沉除场创出", 'd': "顿到端大答淀打待对档当", 'f': "发放蜂付复", 'g': "改广归工", 'h': "回会话活",
		'j': "进拒绝交紧急解加建局捷键记介级", 'k': "卡看开快控", 'l': "令轮浏览理论聊", 'm': "盲目", 'p': "评批",
		'q': "启情全群器签起前", 'r': "入任人", 's': "室审刷溯升", 't': "停跳同提讨坛天添图台退态", 'w': "文问务网",
		'x': "详消息新星项心", 'y': "原因员用意验议言页忆引源", 'z': "指终止字状在总中制助主展",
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
