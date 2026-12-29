package clitui

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件负责 Z=0 工作台的整帧布局：顶栏全局入口、中栏工作区与减负底栏。

// View 实现 tea.Model：开启备用屏与原生单元格鼠标事件。
func (m *BoardTUIModel) View() tea.View {
	v := tea.NewView(m.renderFrame())
	v.AltScreen = true
	v.MouseMode = tea.MouseModeCellMotion
	v.WindowTitle = "NERV · " + sanitizeSingleLine(m.workspaceName())
	return v
}

// Render 按指定终端宽高渲染完整帧（总行数 == height 且每行可见列宽 <= width，零折行）。
func (m *BoardTUIModel) Render(width, height int) string {
	m.width, m.height = width, height
	return m.renderFrame()
}

func (m *BoardTUIModel) renderFrame() string {
	if m.width <= 0 {
		m.width = 100
	}
	m.height = max(6, m.height)
	w, h := m.width, m.height
	m.normalizeFocus()

	m.rectSidebar, m.rectMain, m.rectDetail = uiRect{}, uiRect{}, uiRect{}
	m.channelHits, m.sidebarHits, m.mainHits, m.actionHits = nil, nil, nil, nil

	rows := []string{m.renderTopBar(w)}
	hasToast := m.toast.level != toastNone && len(m.layers) == 0 && h >= 8 // 有悬浮卡时由 composeLayers 浮在最前
	bodyH := h - 2
	if hasToast {
		bodyH--
	}

	const leftMin = 28 // 恰好完整容纳左栏底部的新建入口
	switch m.tier() {
	case layoutWide:
		leftW := clampInt(w*21/100, leftMin, 36)
		detailW := clampInt(w*28/100, 34, 50)
		mainW := w - leftW - detailW - 2
		m.rectSidebar = uiRect{0, 1, leftW, bodyH}
		m.rectMain = uiRect{leftW + 1, 1, mainW, bodyH}
		m.rectDetail = uiRect{leftW + mainW + 2, 1, detailW, bodyH}
		rows = append(rows, joinColumns(1, m.renderSidebar(m.rectSidebar), m.renderMain(m.rectMain), m.renderInspector(m.rectDetail)))
	case layoutMedium:
		m.rectSidebar = uiRect{0, 1, leftMin, bodyH}
		m.rectMain = uiRect{leftMin + 1, 1, w - leftMin - 1, bodyH}
		rows = append(rows, joinColumns(1, m.renderSidebar(m.rectSidebar), m.renderMain(m.rectMain)))
	default:
		m.rectMain = uiRect{0, 1, w, bodyH}
		rows = append(rows, m.renderMain(m.rectMain))
	}

	if hasToast {
		rows = append(rows, m.renderToast(w))
	}
	rows = append(rows, m.renderFooter(w, h-1))
	return m.composeLayers(strings.Join(rows, "\n"))
}

// ---------- 顶栏 ----------

type topPill struct {
	key  string
	text string
	hot  bool
}

// renderTopBar 渲染品牌、全局入口胶囊、实时状态与时钟；空间不足时依次收起时钟秒数、宿主名与长文案。
func (m *BoardTUIModel) renderTopBar(w int) string {
	t, s := m.theme, m.Snapshot.Summary
	live := statusView{tuiIconIdle, "轮询", toneNeutral}
	if m.streamLive {
		live = statusView{tuiIconRunning, "LIVE", toneOK}
	}
	clock := shortClockTime(m.LastRefreshTime)
	host := "[" + string(cmp.Or(m.Host.Kind, TermHostPlain)) + "]"

	type variant struct {
		long, host bool
		clock      string
	}
	vnext := m.isVNext()
	pending := s.PendingCards
	if vnext {
		pending = uint32(m.vnextPendingEscalationCount())
	}
	for _, v := range []variant{{true, true, clock}, {true, false, clock}, {false, true, clock}, {false, true, clock[:len("15:04")]}, {false, false, clock[:len("15:04")]}, {false, false, ""}} {
		pills := []topPill{{key: "M", text: "[M 总览]"}, {key: "F", text: "[F 论坛]"}}
		if vnext {
			pills[1].text = "[F 活记忆]"
		}
		if v.long {
			pills[0].text = "[M 全局总览]"
			if vnext {
				pills[1].text = "[F 项目活记忆]"
			} else {
				pills[1].text = "[F 广场论坛]"
			}
			if s.NodesTotal > 0 {
				pills[0].text = fmt.Sprintf("[M 全局总览 · 节点 %d/%d]", s.NodesOnline, s.NodesTotal)
			}
		}
		if pending > 0 {
			text := fmt.Sprintf("[I %s%d]", tuiIconBlocked, pending)
			if v.long {
				if vnext {
					text = fmt.Sprintf("[I %s%d 待介入]", tuiIconBlocked, pending)
				} else {
					text = fmt.Sprintf("[I %s%d 待你确认]", tuiIconBlocked, pending)
				}
			}
			pills = append(pills, topPill{key: "I", text: text, hot: true})
		}

		left := t.solidPill(tuiIconSwarm+" NERV", toneAccent)
		if v.host {
			left += t.pill(host, toneNeutral)
		}
		var hits []keyHit
		for _, p := range pills {
			st := t.tones[toneAccent].soft
			if p.hot {
				st = t.tones[toneDanger].solid
			}
			left += " "
			hits = append(hits, keyHit{uiRect{visibleDisplayWidth(left), 0, displayWidth(p.text), 1}, p.key})
			left += st.Render(p.text)
		}
		right := t.strong(live.tone).Render(live.String()) + " "
		if v.clock != "" {
			right += t.muted.Render(v.clock) + " "
		}
		if visibleDisplayWidth(left)+1+visibleDisplayWidth(right) <= w || v.clock == "" {
			m.actionHits = append(m.actionHits, hits...)
			return spread(left, right, w)
		}
	}
	return ""
}

// spread 将左右两段分别贴齐行首行尾；放不下时优先保留左段。
func spread(left, right string, w int) string {
	gap := w - visibleDisplayWidth(left) - visibleDisplayWidth(right)
	if gap < 1 {
		return padOrTruncateANSI(left, w)
	}
	return left + strings.Repeat(" ", gap) + right
}

func (m *BoardTUIModel) renderToast(w int) string {
	icon, label, tn := tuiIconSwarm, "提示", toneInfo
	switch m.toast.level {
	case toastOK:
		icon, label, tn = tuiIconDone, "成功", toneOK
	case toastWarn:
		icon, label, tn = tuiIconBlocked, "注意", toneWarn
	case toastErr:
		icon, label, tn = tuiIconDead, "失败", toneDanger
	}
	return padOrTruncateANSI(" "+m.theme.solidPill(icon+" "+label, tn)+m.theme.pill(m.toast.text, tn), w)
}

// ---------- 底栏 ----------

type keyAction struct {
	key   string // 点击时等价触发的按键；空表示仅作提示
	hint  string // 展示的按键文字
	label string
}

func act(key, label string) keyAction { return keyAction{key: key, hint: key, label: label} }

func actEnter(label string) keyAction { return keyAction{key: "enter", hint: "Enter", label: label} }

func actTab(label string) keyAction { return keyAction{key: "tab", hint: "Tab", label: label} }

// button 是动作在按钮与胶囊中的统一文案，如「[s 发指令]」。
func (a keyAction) button() string { return "[" + a.hint + " " + a.label + "]" }

// footerActions 返回底栏的核心提示，按重要性升序的 drop 指明空间不足时的收起顺序。
func (m *BoardTUIModel) footerActions() (items []keyAction, drop []string) {
	if m.filterActive {
		return []keyAction{actEnter("确认筛选"), {key: "esc", hint: "Esc", label: "清除筛选"}}, nil
	}
	move := keyAction{hint: "↑↓", label: "选条目"}
	inner := keyAction{key: "right", hint: "←→", label: "切标签"}
	switch {
	case m.focus == paneSidebar:
		inner.label = "折叠展开"
	case m.focus == paneDetail:
		move.label = "滚动"
	}
	items = []keyAction{
		actTab("切大块"), move, inner, actEnter("深入"),
		{key: "space", hint: "Space", label: "操作菜单"}, act("M", "全局总览"), act("?", "帮助"),
	}
	hidden := func(a keyAction) bool {
		return a.hint == "Tab" && m.tier() == layoutNarrow || // 窄屏只有一个大块
			a.hint == "←→" && (m.focus == paneDetail || m.focus == paneMain && m.SelectedSwarm == "")
	}
	return slices.DeleteFunc(items, hidden), []string{"M", "↑↓", "←→", "Enter", "?"}
}

func (m *BoardTUIModel) renderFooter(w, y int) string {
	t := m.theme
	items, drop := m.footerActions()
	paint := func(a keyAction) string { return t.strong(toneAccent).Render(a.hint) + " " + t.muted.Render(a.label) }
	width := func() int {
		n := 1
		for _, a := range items {
			n += displayWidth(a.hint) + 1 + displayWidth(a.label) + 2
		}
		return n - 2
	}
	for _, hint := range drop {
		if width() <= w {
			break
		}
		items = slices.DeleteFunc(items, func(a keyAction) bool { return a.hint == hint })
	}
	line, x := " ", 1
	for _, a := range items {
		seg := paint(a)
		segW := visibleDisplayWidth(seg)
		if a.key != "" {
			m.actionHits = append(m.actionHits, keyHit{uiRect{x, y, segW, 1}, a.key})
		}
		line += seg + "  "
		x += segW + 2
	}
	return padOrTruncateANSI(strings.TrimRight(line, " "), w)
}

// ---------- 中栏工作区 ----------

func (m *BoardTUIModel) renderMain(r uiRect) string {
	t, innerW, bodyH := m.theme, r.w-2, r.h-2
	id := m.mainList()
	_, located := m.currentRow()
	home := id == listProject

	var lines, foot []string
	switch {
	case !home:
		lines = append(lines, m.renderTabBar(innerW, r.x+1, r.y+1))
		if id == tabBoard {
			lines = append(lines, m.renderChannelBar(innerW, r.x+1, r.y+2))
		}
	case located:
		lines = m.projectHead(innerW)
	}
	if ln := m.filterLine(id, innerW); ln != "" {
		lines = append(lines, ln)
	}
	if m.LastErr != "" {
		lines = append(lines, t.fg(toneDanger).Render(truncateDisplayWidth(fmt.Sprintf(" %s 刷新异常: %s", tuiIconDead, oneLine(m.LastErr)), innerW)))
	}

	const minList = 3
	switch {
	case home && located:
		buttons, hits := m.projectFoot(innerW)
		if len(lines)+len(buttons)+minList <= bodyH {
			foot = buttons
			m.addHits(hits, r.x+1, r.y+1+bodyH-len(foot))
		}
	case !home && m.tier() != layoutWide:
		foot = m.renderPreview(innerW, bodyH-len(lines))
		m.rectDetail = uiRect{r.x + 1, r.y + 1 + bodyH - len(foot), innerW, len(foot)}
	}
	listH := max(1, bodyH-len(lines)-len(foot))

	items := m.items(id)
	count := ""
	var scroll scrollInfo
	var list []string
	if len(items) == 0 {
		list = m.emptyList(id, innerW, listH)
	} else {
		doc, header := m.listDocOf(id, items, innerW)
		if header != "" && listH > 2 {
			lines = append(lines, header)
			listH--
		}
		list, m.mainHits, scroll = doc.window(&m.lists[id].scroll, m.lists[id].cursor, uiRect{r.x + 1, r.y + 1 + len(lines), innerW, listH})
		count = fmt.Sprintf("%d/%d", m.lists[id].cursor+1, len(items))
	}
	from := len(lines)
	lines = append(lines, list...)
	for len(lines) < from+listH {
		lines = append(lines, "")
	}
	opts := panelBoxOpts{
		note: m.SelectedSwarm, footer: count, lines: append(lines, foot...),
		width: r.w, height: r.h, focused: m.focus == paneMain, scroll: scroll, scrollFrom: from,
	}
	m.mainTitle(r, &opts)
	return renderPanelBox(t, opts)
}

// addHits 将相对坐标的按钮点击区平移到屏幕坐标后登记。
func (m *BoardTUIModel) addHits(hits []keyHit, x, y int) {
	for _, h := range hits {
		h.x += x
		h.y += y
		m.actionHits = append(m.actionHits, h)
	}
}

const starEntry = "[g] 本群协作星图"

// mainTitle 填写工作区标题与右上角入口；窄屏没有左栏，标题内嵌「‹ 工作区 (i/n) ›」切换条。
func (m *BoardTUIModel) mainTitle(r uiRect, opts *panelBoxOpts) {
	opts.title = m.workspaceName()
	badgeW := 0
	if m.mainList() == tabAgents {
		opts.badge, opts.badgeTone = starEntry, toneAccent
		badgeW = displayWidth(starEntry) + 2
		m.addHits([]keyHit{{uiRect{0, 0, badgeW, 1}, "g"}}, r.x+r.w-2-badgeW, r.y)
	}
	stops := m.workspaceStops()
	if m.tier() != layoutNarrow || len(stops) < 2 {
		return
	}
	pos := ""
	if i := slices.IndexFunc(stops, func(s treeRow) bool { return s.key() == m.treeKey }); i >= 0 {
		pos = fmt.Sprintf(" (%d/%d)", i+1, len(stops))
	}
	name := truncateDisplayWidth(sanitizeSingleLine(opts.title), max(4, r.w-badgeW-12-displayWidth(pos)))
	opts.title = "‹ " + name + pos + " ›"
	m.addHits([]keyHit{{uiRect{2, 0, 3, 1}, "["}, {uiRect{1 + displayWidth(opts.title), 0, 3, 1}, "]"}}, r.x, r.y)
}

var (
	tabNames       = [tabCount]string{"成员", "聊天", "审批与任务", "讨论室"}
	tabShorts      = [tabCount]string{"成员", "聊天", "审批", "讨论室"}
	vnextTabNames  = [tabCount]string{"成员", "聊天", "裁决与交付", "盲评辩论"}
	vnextTabShorts = [tabCount]string{"成员", "聊天", "裁决", "辩论"}
)

// renderTabBar 渲染四视图分段导航；空间不足时依次缩短长页签名、收起计数。有待审批/待介入时带红色角标。
func (m *BoardTUIModel) renderTabBar(innerW, x, y int) string {
	vnext := m.isVNext()
	counts := [tabCount]string{}
	number := func(tab, n int) {
		if n > 0 {
			counts[tab] = fmt.Sprintf(" %d", n)
		}
	}
	number(tabAgents, len(m.swarmAgents()))
	number(tabBoard, len(m.swarmMessages()))
	var hotInbox int
	if vnext {
		if m.swarmDataReady() {
			number(tabRooms, len(m.Snapshot.Debates))
		}
		hotInbox = len(m.vnextUnresolvedEscalations())
		if hotInbox > 0 {
			counts[tabInbox] = fmt.Sprintf(" %s%d", tuiIconBlocked, hotInbox)
		} else if total := len(m.vnextDeliveries()) + len(m.Snapshot.ArbiterRecords); total > 0 && m.swarmDataReady() {
			number(tabInbox, total)
		}
	} else {
		if m.swarmDataReady() {
			number(tabRooms, len(m.Snapshot.Rooms))
		}
		hotInbox = len(m.Snapshot.InboxCards)
		if hotInbox > 0 {
			counts[tabInbox] = fmt.Sprintf(" %s%d", tuiIconBlocked, hotInbox)
		}
	}

	fullNames, shortNames := tabNames, tabShorts
	if vnext {
		fullNames, shortNames = vnextTabNames, vnextTabShorts
	}

	var labels [tabCount]string
	for _, v := range []struct {
		names   [tabCount]string
		counted bool
	}{{fullNames, true}, {shortNames, true}, {shortNames, false}} {
		total := 1
		for i, name := range v.names {
			labels[i] = fmt.Sprintf(" %d %s", i+1, name)
			if v.counted || (i == tabInbox && hotInbox > 0) {
				labels[i] += counts[i]
			}
			labels[i] += " "
			total += displayWidth(labels[i])
		}
		if total <= innerW {
			break
		}
	}

	line, col := " ", x+1
	for i, label := range labels {
		st := m.theme.muted
		switch {
		case i == m.ActiveTab && i == tabInbox && hotInbox > 0:
			st = m.theme.tones[toneDanger].solid
		case i == m.ActiveTab:
			st = m.theme.tones[toneAccent].solid
		case i == tabInbox && hotInbox > 0:
			st = m.theme.strong(toneDanger)
		}
		line += st.Render(label)
		m.addHits([]keyHit{{uiRect{0, 0, displayWidth(label), 1}, fmt.Sprint(i + 1)}}, col, y)
		col += displayWidth(label)
	}
	return line
}

// ---------- 空态 ----------

// emptyState 渲染居中的一行式状态提示（加载中、无匹配）。
func (m *BoardTUIModel) emptyState(w, h int, title string, hints ...string) []string {
	var block []string
	for _, ln := range wrapDisplayWidth(title, max(8, w-4)) {
		block = append(block, m.theme.bold.Render(ln))
	}
	for _, hint := range hints {
		for _, ln := range wrapDisplayWidth(hint, max(8, w-4)) {
			block = append(block, m.theme.muted.Render(ln))
		}
	}
	return centerBlock(block, w, h)
}

// guideCard 渲染居中的圆角引导卡：先说明现状，再给出一两步可以照做的操作。
func (m *BoardTUIModel) guideCard(w, h int, title string, steps ...string) []string {
	t := m.theme
	boxW := min(w-2, 52)
	var body []string
	for _, ln := range wrapDisplayWidth(title, boxW-4) {
		body = append(body, " "+t.bold.Render(ln))
	}
	for i, step := range steps {
		if i == 0 {
			body = append(body, "")
		}
		for j, ln := range wrapDisplayWidth(step, boxW-7) {
			lead := "   "
			if j == 0 {
				lead = fmt.Sprintf(" %d ", i+1)
			}
			body = append(body, t.strong(toneAccent).Render(lead)+t.muted.Render(ln))
		}
	}
	if len(body)+2 > h {
		return body[:min(len(body), h)]
	}
	box := renderPanelBox(t, panelBoxOpts{title: "新手引导", lines: body, width: boxW, height: len(body) + 2, focused: true})
	return centerBlock(strings.Split(box, "\n"), w, h)
}

func centerBlock(block []string, w, h int) []string {
	out := make([]string, max(0, (h-len(block))/2), h)
	for _, ln := range block {
		out = append(out, centerLine(ln, w))
	}
	return out
}

func (m *BoardTUIModel) emptyList(id listID, w, h int) []string {
	switch {
	case m.LastRefreshTime == "" && m.LastErr == "":
		return m.emptyState(w, h, "正在连接 NERV 服务端…")
	case m.lists[id].filter != "" && id < listMap:
		return m.emptyState(w, h, "没有匹配的条目", "按 Esc 清除筛选")
	case m.lists[id].filter != "" && id != listForum:
		return m.emptyState(w, h, "没有匹配的条目", "按 / 修改筛选词")
	case id < tabCount && id != tabAgents && !m.swarmDataReady():
		return m.emptyState(w, h, "正在加载这个蜂群的内容…")
	}
	switch id {
	case tabAgents:
		if m.isVNext() {
			return m.guideCard(w, h, "这个蜂群还没有运行中成员", "按 m 向主控发送任务指令", "或按 Space 打开操作菜单")
		}
		return m.guideCard(w, h, "这个蜂群还没有成员", "按 n 添加 AI 成员", "或按 Space 打开操作菜单")
	case tabBoard:
		if m.boardChannel != "" {
			return m.guideCard(w, h, m.channelLabel(m.boardChannel)+" 还没有消息", "按 m 发一条消息", "或按 , 和 . 切换到别的频道")
		}
		if m.isVNext() {
			return m.guideCard(w, h, "这个蜂群还没有聊天消息", "按 m 打开主对话给 @coordinator 下达目标", "超 4KB 长文会自动溢出，按 v 展开原文")
		}
		return m.guideCard(w, h, "这个蜂群还没有聊天消息", "按 m 发一条消息", "正文里写 @成员名 可以直接叫醒对方")
	case tabInbox:
		if m.isVNext() {
			return m.guideCard(w, h, "当前没有待介入升级、交付分支或裁决记录", "蜂群处于自治运行中，产生交付或裁决时会自动展示", "需要你拍板的升级项会以红框置顶")
		}
		return m.guideCard(w, h, "没有待审批的事项，也没有任务", "按 n 新建任务，交给成员去做", "需要你确认或回答的事会出现在这里")
	case tabRooms:
		if m.isVNext() {
			return m.guideCard(w, h, "这个蜂群还没有异构盲评或辩论记录", "盲评由主控按需异步发起，完成后自动在此呈现", "按 Enter 可查看异构模型独立立场对比大卡")
		}
		return m.guideCard(w, h, "这个项目还没有讨论室", "按 n 新建讨论室，让多个成员一起讨论", "想要互不影响的独立意见，可以选盲评")
	case listMap, listNodes:
		if m.isVNext() {
			return m.guideCard(w, h, "还没有发现算力节点或蜂群", "先运行 nerv-next serve 启动本机服务", "按 N 可直接发起新蜂群")
		}
		return m.guideCard(w, h, "还没有登记任何节点或蜂群", "在终端运行 nervctl up 启动本机节点", "启动后会自动出现在这里")
	case listForum:
		return m.emptyForum(w, h)
	default:
		if m.isVNext() {
			row, ok := m.currentRow()
			if !ok {
				return m.guideCard(w, h, "还没有任何蜂群", "按 N 指定工作目录发起第一个蜂群", "同目录蜂群会自动聚合为同一项目并共享活记忆")
			}
			if row.project.ArchivedSwarms > 0 {
				return m.guideCard(w, h, "这个项目没有正在进行的蜂群", "按 N 发起新蜂群，按 F 查阅项目活记忆", "已停止的历史蜂群收在左栏「已结束」分组里")
			}
			return m.guideCard(w, h, "这个项目还没有活跃蜂群", "按 N 发起新蜂群", "按 F 查看该项目沉淀的活记忆")
		}
		row, ok := m.currentRow()
		switch {
		case !ok:
			return m.guideCard(w, h, "还没有任何项目", "按 N 创建第一个项目", "然后在项目里发起蜂群、添加成员")
		case row.project.ArchivedSwarms > 0:
			return m.guideCard(w, h, "这个项目没有正在进行的蜂群", "按 N 在此项目发起新蜂群", "历史蜂群收在左栏「已结束」分组里")
		default:
			return m.guideCard(w, h, "这个项目还没有蜂群", "按 N 在此项目发起第一个蜂群", "再按 n 给它添加 AI 成员")
		}
	}
}

func (m *BoardTUIModel) emptyForum(w, h int) []string {
	if m.isVNext() {
		switch {
		case m.forum.loading:
			return m.emptyState(w, h, "正在执行项目活记忆 FTS5 检索…")
		case m.forum.query != "":
			return m.emptyState(w, h, "项目活记忆里没有找到相关内容", "按 / 换个关键词，留空则恢复全部活记忆")
		default:
			return m.guideCard(w, h, "当前项目还没有沉淀活记忆", "蜂群成员结案时通过 memory_note 会自动沉淀到此", "支持按 / 进行中文 CJK FTS5 全文检索")
		}
	}
	switch {
	case m.forum.loading:
		return m.emptyState(w, h, "正在检索论坛…")
	case m.forum.query != "":
		return m.emptyState(w, h, "论坛里没有找到相关内容", "按 / 换个关键词，留空则恢复全部帖子")
	case m.Snapshot.ForumPosts == nil:
		return m.emptyState(w, h, "广场论坛未启用或暂时连不上", "其他功能不受影响，按 r 重试")
	default:
		return m.guideCard(w, h, "广场论坛还没有帖子", "按 n 发布第一帖", "讨论室里按 p 也能把结论沉淀过来")
	}
}
