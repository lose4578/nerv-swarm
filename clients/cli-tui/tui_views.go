package clitui

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// ---------- 整帧布局 ----------

// View 实现 tea.Model：开启备用屏与原生单元格鼠标事件。
func (m *BoardTUIModel) View() tea.View {
	v := tea.NewView(m.renderFrame())
	v.AltScreen = true
	v.MouseMode = tea.MouseModeCellMotion
	v.WindowTitle = fmt.Sprintf("NERV · %s", firstNonEmpty(m.SelectedSwarm, "Board"))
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

	m.rectTopAlert, m.rectNarrowPrev, m.rectNarrowNext = uiRect{}, uiRect{}, uiRect{}
	m.rectSidebar, m.rectMain, m.rectDetail = uiRect{}, uiRect{}, uiRect{}
	m.rectTabs = [tabCount]uiRect{}
	m.rectTopoModes = [2]uiRect{}
	m.channelHits, m.sidebarHits, m.mainHits, m.actionHits = nil, nil, nil, nil

	rows := []string{m.renderTopBar(w)}
	hasToast := m.toast.level != toastNone && h >= 8
	bodyH := h - 2
	if hasToast {
		bodyH--
	}

	switch m.tier() {
	case layoutWide:
		leftW := clampInt(w*19/100, 26, 32)
		detailW := clampInt(w*28/100, 34, 50)
		mainW := w - leftW - detailW - 2
		m.rectSidebar = uiRect{0, 1, leftW, bodyH}
		m.rectMain = uiRect{leftW + 1, 1, mainW, bodyH}
		m.rectDetail = uiRect{leftW + mainW + 2, 1, detailW, bodyH}
		rows = append(rows, joinColumns(1, m.renderSidebar(m.rectSidebar), m.renderMain(m.rectMain), m.renderInspector(m.rectDetail)))
	case layoutMedium:
		leftW := clampInt(w*27/100, 24, 28)
		m.rectSidebar = uiRect{0, 1, leftW, bodyH}
		m.rectMain = uiRect{leftW + 1, 1, w - leftW - 1, bodyH}
		rows = append(rows, joinColumns(1, m.renderSidebar(m.rectSidebar), m.renderMain(m.rectMain)))
	default:
		m.rectMain = uiRect{0, 1, w, bodyH}
		rows = append(rows, m.renderMain(m.rectMain))
	}

	if hasToast {
		rows = append(rows, m.renderToast(w))
	}
	rows = append(rows, m.renderFooter(w, h-1))
	frame := strings.Join(rows, "\n")
	if m.modal.isOpen() {
		return m.renderModalOverlay(frame)
	}
	return frame
}

// renderTopBar 渲染顶栏：品牌与宿主、全局语义计数、待审批红底告警、流状态与时钟。
func (m *BoardTUIModel) renderTopBar(w int) string {
	t, s := m.theme, m.Snapshot.Summary
	roomy, compact := w >= 110, w < 64

	left := t.solidPill(tuiIconSwarm+" NERV", toneAccent)
	if w >= 48 {
		left += t.pill("["+string(cmp.Or(m.Host.Kind, TermHostPlain))+"]", toneNeutral)
	}
	if roomy {
		left += "  " + t.muted.Render(fmt.Sprintf("Swarms %d", s.SwarmsTotal))
		if s.NodesTotal > 0 {
			left += t.muted.Render(fmt.Sprintf("  Nodes %d/%d", s.NodesOnline, s.NodesTotal))
		}
	}
	count := func(icon string, n int, label string, tn uiTone) string {
		text := fmt.Sprintf("%s %d", icon, n)
		if compact {
			text = fmt.Sprintf("%s%d", icon, n)
		} else if roomy {
			text += " " + label
		}
		if n == 0 {
			return t.subtle.Render(text)
		}
		return t.strong(tn).Render(text)
	}
	sep := "  "
	if compact {
		sep = " "
	}
	left += sep + strings.Join([]string{
		count(tuiIconRunning, s.WorkingAgents, "运行", toneOK),
		count(tuiIconWaiting, s.WaitingAgents, "等待", toneInfo),
		count(tuiIconBlocked, s.BlockedAgents, "阻塞", toneWarn),
	}, sep)

	if s.PendingCards > 0 {
		label := fmt.Sprintf("%s %d 待审批", tuiIconBlocked, s.PendingCards)
		if w < 86 {
			label = fmt.Sprintf("%s%d", tuiIconBlocked, s.PendingCards)
		}
		pill := t.solidPill(label, toneDanger)
		left += sep
		m.rectTopAlert = uiRect{visibleDisplayWidth(left), 0, visibleDisplayWidth(pill), 1}
		left += pill
	}

	live := statusView{tuiIconIdle, "POLL", toneNeutral}
	if m.streamLive {
		live = statusView{tuiIconRunning, "LIVE", toneOK}
	}
	clock := shortClockTime(m.LastRefreshTime)
	switch {
	case compact:
		return spread(left, t.strong(live.tone).Render(live.glyph)+" ", w)
	case !roomy:
		clock = clock[:len("15:04")]
	}
	return spread(left, t.pill(live.String(), live.tone)+" "+t.muted.Render(clock)+" ", w)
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

func (m *BoardTUIModel) footerActions() []keyAction {
	tabSwitch := keyAction{key: "tab", hint: "Tab", label: "切大块"}
	move := keyAction{hint: "↑↓", label: "选择"}
	enter := keyAction{key: "enter", hint: "Enter", label: "详情"}
	common := []keyAction{act("/", "筛选"), {hint: "1-6", label: "视图"}, act("w", "网页")}

	if m.focus == paneDetail {
		return []keyAction{tabSwitch, {hint: "↑↓", label: "滚动"}, enter, {hint: "1-6", label: "视图"}, act("w", "网页")}
	}
	if m.focus == paneSidebar {
		nav := []keyAction{tabSwitch, move, {key: "right", hint: "←→", label: "Swarms/Nodes"}}
		return append(append(nav, enter, act("m", "发消息"), act("n", "拉起"), act("X", "急停"), act("U", "解锁")), common...)
	}

	nav := []keyAction{move, {key: "right", hint: "←→", label: "切视图"}}
	if m.tier() != layoutNarrow {
		nav = append([]keyAction{tabSwitch}, nav...)
	}
	switch m.ActiveTab {
	case tabAgents:
		items := append(nav, act("n", "拉起"), act("s", "引导"), act("c", "取消轮"), act("x", "终止"), act("R", "重拉"), act("e", "归因"))
		if m.cfg.OnFocusAgentPane != nil {
			items = append(items, act("f", "聚焦"))
		}
		return append(append(items, enter), common...)
	case tabBoard:
		return append(append(nav, act("m", "发消息"), keyAction{hint: ",/.", label: "频道"}, enter), common...)
	case tabInbox:
		return append(append(nav, act("a", "批准"), act("d", "拒绝"), act("o", "TCB 验签"), enter), common...)
	case tabTopology:
		return append(append(nav, act("t", "切换模式"), enter, act("e", "归因")), common...)
	case tabRooms:
		return append(append(nav, enter, act("m", "发言"), act("n", "新建"), act("p", "毕业到论坛")), common...)
	default:
		common[0].label = "全文检索"
		return append(append(nav, enter, act("n", "发帖")), common...)
	}
}

func (m *BoardTUIModel) renderFooter(w, y int) string {
	t := m.theme
	paint := func(a keyAction) string { return t.strong(toneAccent).Render(a.hint) + " " + t.muted.Render(a.label) }
	hit := func(a keyAction, x, width int) {
		if a.key != "" {
			m.actionHits = append(m.actionHits, keyHit{uiRect{x, y, width, 1}, a.key})
		}
	}

	tail := []keyAction{act("?", "帮助"), act("q", "退出")}
	right, rightW := "", 1
	for _, a := range tail {
		right += paint(a) + "  "
		rightW += visibleDisplayWidth(paint(a)) + 2
	}
	right, rightW = strings.TrimSuffix(right, " "), rightW-2

	left, x := " ", 1
	for _, a := range m.footerActions() {
		seg := paint(a)
		segW := visibleDisplayWidth(seg)
		if x+segW+2+rightW > w {
			break
		}
		hit(a, x, segW)
		left += seg + "  "
		x += segW + 2
	}
	rx := w - visibleDisplayWidth(right)
	for _, a := range tail {
		segW := visibleDisplayWidth(paint(a))
		hit(a, rx, segW)
		rx += segW + 2
	}
	return spread(left, right, w)
}

// ---------- 可滚动列表 ----------

// listDoc 是主视图的完整内容画布：regions 以画布坐标标记每个可选条目占据的区域。
type listDoc struct {
	lines   []string
	regions []hitRect
}

const fullRow = 1 << 15

func (d *listDoc) add(index int, lines ...string) {
	d.regions = append(d.regions, hitRect{uiRect{0, len(d.lines), fullRow, len(lines)}, index})
	d.lines = append(d.lines, lines...)
}

func (d *listDoc) note(lines ...string) { d.lines = append(d.lines, lines...) }

// indent 整体右移 1 列，为自带边框的内容留出呼吸间距。
func (d *listDoc) indent() *listDoc {
	for i := range d.lines {
		d.lines[i] = " " + d.lines[i]
	}
	for i := range d.regions {
		d.regions[i].x++
	}
	return d
}

// window 按滚动状态截取可见窗口，并把可见区域平移为屏幕坐标。
func (d *listDoc) window(st *scrollState, cursor int, view uiRect) ([]string, []hitRect, scrollInfo) {
	first, last := 0, 0
	if i := slices.IndexFunc(d.regions, func(r hitRect) bool { return r.index == cursor }); i >= 0 {
		first, last = d.regions[i].y, d.regions[i].y+d.regions[i].h-1
		if i == 0 && last < view.h {
			first = 0 // 停在首项时连同其上方节头一起露出
		}
	}
	off := st.reveal(cursor, first, last, view.h, len(d.lines))
	end := min(len(d.lines), off+view.h)

	var hits []hitRect
	for _, r := range d.regions {
		top, bottom := max(r.y, off), min(r.y+r.h, end)
		if top >= bottom || r.x >= view.w {
			continue
		}
		hits = append(hits, hitRect{uiRect{view.x + r.x, view.y + top - off, min(r.w, view.w-r.x), bottom - top}, r.index})
	}
	return d.lines[off:end], hits, scrollInfo{offset: off, visible: view.h, total: len(d.lines)}
}

func (t tuiTheme) sectionLine(title, tail string, tn uiTone, w int) string {
	head := " " + t.strong(tn).Render(title) + " "
	if tail != "" {
		tail = " " + t.muted.Render(tail) + " "
	}
	fill := max(0, w-visibleDisplayWidth(head)-visibleDisplayWidth(tail))
	return head + t.inactiveBorder.Render(strings.Repeat("─", fill)) + tail
}

// emptyState 渲染居中的空态提示块。
func (m *BoardTUIModel) emptyState(w, h int, title string, hints ...string) []string {
	t := m.theme
	block := []string{t.subtle.Render("╭───╮"), t.subtle.Render("│ ") + t.fg(toneAccent).Render(tuiIconSwarm) + t.subtle.Render(" │"), t.subtle.Render("╰───╯"), ""}
	if h < 9 {
		block = nil
	}
	for _, ln := range wrapDisplayWidth(title, max(8, w-4)) {
		block = append(block, t.bold.Render(ln))
	}
	for _, hint := range hints {
		for _, ln := range wrapDisplayWidth(hint, max(8, w-4)) {
			block = append(block, t.muted.Render(ln))
		}
	}
	out := make([]string, max(0, (h-len(block))/2), h)
	for _, ln := range block {
		out = append(out, centerLine(ln, w))
	}
	return out
}

// ---------- 左栏 Swarms & Nodes ----------

func (m *BoardTUIModel) renderSidebar(r uiRect) string {
	t, innerW, bodyH := m.theme, r.w-2, r.h-2
	focused := m.focus == paneSidebar
	doc := &listDoc{}

	doc.note(t.sectionLine("Swarms", fmt.Sprint(len(m.Snapshot.Swarms)), toneAccent, innerW))
	if len(m.Snapshot.Swarms) == 0 {
		doc.note(t.muted.Render("  暂无活跃群"))
	}
	for i, sw := range m.Snapshot.Swarms {
		selected := sw.SwarmID == m.SelectedSwarm
		state := rowPlain
		if focused && i == m.sidebarCursor {
			state = rowActive
		} else if !focused && selected {
			state = rowSelected
		}
		doc.add(i, m.swarmRow(sw, innerW, selected, state))
	}

	doc.note("", t.sectionLine("Nodes", fmt.Sprintf("%d/%d 在线", m.Snapshot.Summary.NodesOnline, len(m.Snapshot.Nodes)), toneAccent, innerW))
	if len(m.Snapshot.Nodes) == 0 {
		doc.note(t.muted.Render("  暂无登记节点"))
	}
	for i, nd := range m.Snapshot.Nodes {
		idx := len(m.Snapshot.Swarms) + i
		doc.add(idx, m.nodeRows(nd, innerW, rowStateOf(focused && idx == m.sidebarCursor, true))...)
	}

	lines, hits, scroll := doc.window(&m.sidebarScroll, m.sidebarCursor, uiRect{r.x + 1, r.y + 1, innerW, bodyH})
	m.sidebarHits = hits
	footer := ""
	if n := len(m.sidebarItems()); n > 0 {
		footer = fmt.Sprintf("%d/%d", m.sidebarCursor+1, n)
	}
	return renderPanelBox(t, panelBoxOpts{
		title: "Swarms & Nodes", footer: footer, lines: lines,
		width: r.w, height: r.h, focused: focused, scroll: scroll,
	})
}

func shortSwarmID(id string) string { return strings.TrimPrefix(id, "swarm_") }

// swarmRow 渲染「状态点 名称 标题 …… 活跃/总数 ▲待签」，徽标按实际列宽右对齐，绝不截断计数。
func (m *BoardTUIModel) swarmRow(sw BoardSwarmItem, w int, selected bool, state rowState) string {
	t := m.theme
	dot, tn := tuiIconWaiting, toneInfo
	switch {
	case sw.BlockedAgents > 0 || sw.PendingCards > 0:
		dot, tn = tuiIconBlocked, toneWarn
	case sw.WorkingAgents > 0:
		dot, tn = tuiIconRunning, toneOK
	case sw.WaitingAgents == 0:
		dot, tn = tuiIconIdle, toneNeutral
	}
	badges := []span{{fmt.Sprintf(" %d/%d", sw.WorkingAgents, sw.WorkingAgents+sw.WaitingAgents+sw.BlockedAgents), t.muted}}
	if sw.PendingCards > 0 {
		badges = append(badges, span{fmt.Sprintf(" %s%d", tuiIconBlocked, sw.PendingCards), t.strong(toneDanger)})
	}
	badgeW := 0
	for _, b := range badges {
		badgeW += displayWidth(b.text)
	}

	room := w - 1 - 2 - badgeW - 1
	name := shortSwarmID(sw.SwarmID)
	nameSt := t.text
	if selected {
		nameSt = t.strong(toneAccent)
	}
	if sw.CWDMatched {
		name += "*"
	}
	nameText := truncateDisplayWidth(sanitizeSingleLine(name), room)
	title := truncateDisplayWidth(" "+oneLine(sw.Title), room-displayWidth(nameText))
	if sw.Title == "" || displayWidth(title) < 4 {
		title = ""
	}
	pad := strings.Repeat(" ", room-displayWidth(nameText)-displayWidth(title))
	return t.renderRow(append([]span{{dot + " ", t.fg(tn)}, {nameText, nameSt}, {title + pad, t.muted}}, badges...), w, state)
}

func (m *BoardTUIModel) nodeRows(nd BoardNodeItem, w int, state rowState) []string {
	t := m.theme
	dot, tn, link := tuiIconIdle, toneNeutral, "离线"
	if nd.Online {
		dot, tn, link = tuiIconRunning, toneOK, nodeLink(nd)
	}
	link = " " + link
	room := w - 1 - 2 - displayWidth(link) - 1
	nameSt := t.text
	if !nd.Online {
		nameSt = t.muted
	}
	rows := []string{t.renderRow([]span{
		{dot + " ", t.fg(tn)}, {padDisplayWidth(nd.NodeID, room), nameSt}, {link, t.muted},
	}, w, state)}
	if len(nd.Harnesses) > 0 {
		rows = append(rows, t.renderRow([]span{{"  " + strings.Join(nd.Harnesses, " · "), t.subtle}}, w, state))
	}
	return rows
}

// nodeLink 概括在线节点的链路质量：直连延迟优先，其次中继区域。
func nodeLink(nd BoardNodeItem) string {
	switch {
	case nd.DirectLatencyMs > 0:
		return fmt.Sprintf("%dms", nd.DirectLatencyMs)
	case nd.RelayRegion != "":
		return "中继 " + nd.RelayRegion
	default:
		return "在线"
	}
}

// ---------- 中栏主工作区 ----------

func (m *BoardTUIModel) renderMain(r uiRect) string {
	t, innerW, bodyH := m.theme, r.w-2, r.h-2
	title, badge := m.mainTitle(r)

	lines := []string{m.renderTabBar(innerW, r.x+1, r.y+1)}
	if bar := m.renderSubBar(innerW, r.x+1, r.y+1+len(lines)); bar != "" {
		lines = append(lines, bar)
	}
	if m.filterActive {
		lines = append(lines, " "+inputView(&m.filterInput, max(8, innerW-5)))
	} else if q := m.filters[m.ActiveTab]; q != "" {
		lines = append(lines, " "+t.pill("/ "+truncateDisplayWidth(q, max(4, innerW-24)), toneAccent)+t.muted.Render(" 命中后 Esc 清除"))
	}
	if m.LastErr != "" {
		lines = append(lines, t.fg(toneDanger).Render(truncateDisplayWidth(fmt.Sprintf(" %s 刷新异常: %s", tuiIconDead, oneLine(m.LastErr)), innerW)))
	}

	preview := []string{}
	if m.tier() != layoutWide {
		preview = m.renderPreview(innerW, bodyH-len(lines))
		m.rectDetail = uiRect{r.x + 1, r.y + 1 + bodyH - len(preview), innerW, len(preview)}
	}
	listH := max(1, bodyH-len(lines)-len(preview))

	items := m.mainItems(m.ActiveTab)
	footer := ""
	var scroll scrollInfo
	var list []string
	if len(items) == 0 {
		list = m.emptyList(innerW, listH)
	} else {
		doc, header := m.mainDoc(items, innerW)
		if header != "" && listH > 2 {
			lines = append(lines, header)
			listH--
		}
		cursor := clampInt(m.mainCursor[m.ActiveTab], 0, len(items)-1)
		list, m.mainHits, scroll = doc.window(&m.mainScroll[m.ActiveTab], cursor, uiRect{r.x + 1, r.y + 1 + len(lines), innerW, listH})
		footer = fmt.Sprintf("%d/%d", cursor+1, len(items))
	}
	from := len(lines)
	lines = append(lines, list...)
	for len(lines) < from+listH {
		lines = append(lines, "")
	}
	return renderPanelBox(t, panelBoxOpts{
		title: title, badge: badge, footer: footer, lines: append(lines, preview...),
		width: r.w, height: r.h, focused: m.focus == paneMain, scroll: scroll, scrollFrom: from,
	})
}

func (m *BoardTUIModel) mainTitle(r uiRect) (title, badge string) {
	sw, _ := m.currentSwarm()
	name := sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "暂无活跃群"))
	n := len(m.Snapshot.Swarms)
	if m.tier() != layoutNarrow {
		return name, oneLine(sw.Title)
	}
	if n < 2 {
		return name, ""
	}
	// 窄屏无左栏：标题内嵌「‹ 群名 (i/n) ›」切群按钮，‹ › 与标题两端点击区严格对应
	pos := fmt.Sprintf(" (%d/%d)", m.SwarmCursor+1, n)
	name = truncateDisplayWidth(name, max(4, r.w-14-displayWidth(pos)))
	title = "‹ " + name + pos + " ›"
	m.rectNarrowPrev = uiRect{r.x + 2, r.y, 3, 1}
	m.rectNarrowNext = uiRect{r.x + 2 + displayWidth(title) - 1, r.y, 3, 1}
	return title, ""
}

var (
	tabNames  = [tabCount]string{"Agents", "Board", "Inbox", "Topology", "Rooms", "Forum"}
	tabShorts = [tabCount]string{"Ag", "Bd", "In", "Tp", "Rm", "Fm"}
)

// renderTabBar 渲染六视图分段导航：按可用宽度依次尝试「全名+计数 → 全名 → 紧凑全名」，窄屏使用双字母缩写。
func (m *BoardTUIModel) renderTabBar(innerW, x, y int) string {
	counts := [tabCount]int{
		tabAgents: len(m.swarmAgents()), tabBoard: len(m.swarmMessages()),
		tabInbox: len(m.Snapshot.InboxCards), tabForum: len(m.Snapshot.ForumPosts),
	}
	if m.swarmDataReady() {
		counts[tabRooms] = len(m.Snapshot.Rooms)
	}
	names := tabNames
	if m.tier() == layoutNarrow {
		names = tabShorts
	}
	type style struct {
		counted bool
		pad     int
	}
	var labels [tabCount]string
	var pad int
	for _, st := range []style{{true, 1}, {true, 0}, {false, 1}, {false, 0}} {
		total := 1
		pad = st.pad
		for i, name := range names {
			labels[i] = fmt.Sprintf("%d:%s", i+1, name)
			if st.counted && counts[i] > 0 {
				labels[i] += fmt.Sprintf(" %d", counts[i])
			}
			total += displayWidth(labels[i]) + 2*pad
		}
		if pad == 0 {
			total += tabCount - 1 + 2 // 段间空格 + 激活标签自带的两侧留白
		}
		if total <= innerW {
			break
		}
	}

	var b strings.Builder
	b.WriteString(" ")
	col := x + 1
	for i, label := range labels {
		if i > 0 && pad == 0 {
			b.WriteString(" ")
			col++
		}
		segPad := pad
		if i == m.ActiveTab {
			segPad = 1
		}
		text := strings.Repeat(" ", segPad) + label + strings.Repeat(" ", segPad)
		switch {
		case i == m.ActiveTab:
			b.WriteString(m.theme.tones[toneAccent].solid.Render(text))
		case i == tabInbox && counts[tabInbox] > 0:
			b.WriteString(m.theme.strong(toneDanger).Render(text))
		default:
			b.WriteString(m.theme.muted.Render(text))
		}
		m.rectTabs[i] = uiRect{col, y, displayWidth(text), 1}
		col += displayWidth(text)
	}
	return b.String()
}

// renderSubBar 渲染 Board 频道条、Topology 模式按钮与 Forum 检索状态条。
func (m *BoardTUIModel) renderSubBar(w, x, y int) string {
	t := m.theme
	switch m.ActiveTab {
	case tabBoard:
		return m.renderChannelBar(w, x, y)
	case tabTopology:
		line, col := " ", x+1
		for i, label := range []string{"全局拓扑", "协作星图"} {
			seg := t.pill(label, toneNeutral)
			if m.topoStar == (i == 1) {
				seg = t.solidPill(label, toneMauve)
			}
			segW := visibleDisplayWidth(seg)
			m.rectTopoModes[i] = uiRect{col, y, segW, 1}
			line += seg + " "
			col += segW + 1
		}
		return spread(line, t.subtle.Render("t 切换 "), w)
	case tabForum:
		switch {
		case m.forum.loading:
			return " " + t.pill("检索「"+truncateDisplayWidth(m.forum.query, w/2)+"」…", toneInfo)
		case m.forum.err != nil:
			return " " + t.pill("检索失败", toneDanger) + " " + t.fg(toneDanger).Render(oneLine(m.forum.err.Error()))
		case m.forum.query != "":
			return " " + t.pill(fmt.Sprintf("检索「%s」命中 %d", truncateDisplayWidth(m.forum.query, w/2), len(m.forum.hits)), toneOK) + t.muted.Render(" Esc 恢复全部")
		case len(m.Snapshot.ForumPosts) >= boardForumLimit:
			// 服务端浏览接口无游标且从最早一帖起返回，触顶后较新的帖子只能检索得到
			return t.fg(toneWarn).Render(truncateDisplayWidth(fmt.Sprintf(" 仅载入最早 %d 帖，较新内容请用 / 检索", boardForumLimit), w))
		default:
			return t.muted.Render(" 公共广场 · 最新在前 · / 全文检索")
		}
	}
	return ""
}

// channelChip 是 Board 视图的单个频道筛选项；name 为空表示全部频道。
type channelChip struct {
	name  string
	label string
	count int
}

func channelName(raw string) string { return firstNonEmpty(raw, "main") }

// channelLabel 返回频道展示名；私信频道 dm.v2.<hex>_<hex> 还原为双方可读名称。
func (m *BoardTUIModel) channelLabel(name string) string {
	pair, isDM := strings.CutPrefix(name, "dm.v2.")
	if !isDM {
		return "#" + name
	}
	left, right, _ := strings.Cut(pair, "_")
	a, errA := hex.DecodeString(left)
	b, errB := hex.DecodeString(right)
	if errA != nil || errB != nil {
		return "#" + name
	}
	return "DM " + m.displayName(string(a)) + "↔" + m.displayName(string(b))
}

func isDMChannel(name string) bool { return strings.HasPrefix(name, "dm.") }

// boardChannels 返回 #all、#general 及消息流中出现过的全部频道，私信排在最后。
func (m *BoardTUIModel) boardChannels() []channelChip {
	counts := map[string]int{"general": 0}
	if m.boardChannel != "" {
		counts[m.boardChannel] = 0
	}
	messages := m.swarmMessages()
	for _, msg := range messages {
		counts[channelName(msg.Channel)]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	rank := func(n string) int {
		switch {
		case n == "general":
			return 0
		case n == "main":
			return 1
		case isDMChannel(n):
			return 3
		default:
			return 2
		}
	}
	slices.SortFunc(names, func(a, b string) int { return cmp.Or(rank(a)-rank(b), strings.Compare(a, b)) })
	chips := []channelChip{{name: "", label: "#all", count: len(messages)}}
	for _, n := range names {
		chips = append(chips, channelChip{name: n, label: m.channelLabel(n), count: counts[n]})
	}
	return chips
}

// renderChannelBar 横向排布频道胶囊；放不下时窗口随选中频道滑动，两端以 … 提示。
func (m *BoardTUIModel) renderChannelBar(w, x, y int) string {
	t, chips := m.theme, m.boardChannels()
	active := max(0, slices.IndexFunc(chips, func(c channelChip) bool { return c.name == m.boardChannel }))
	segs := make([]string, len(chips))
	widths := make([]int, len(chips))
	for i, c := range chips {
		label := truncateDisplayWidth(fmt.Sprintf("%s %d", c.label, c.count), max(6, w-8))
		if i == active {
			segs[i] = t.solidPill(label, toneInfo)
		} else {
			segs[i] = t.pill(label, toneNeutral)
		}
		widths[i] = visibleDisplayWidth(segs[i]) + 1
	}
	room := w - 4 // 两端 … 提示位
	start, used := active, widths[active]
	for start > 0 && used+widths[start-1] <= room {
		start--
		used += widths[start]
	}
	line, col := " ", x+1
	if start > 0 {
		line, col = t.muted.Render("…")+" ", x+2
	}
	limit := x + w - 2
	for i := start; i < len(chips); i++ {
		if col+widths[i]-1 > limit {
			line += t.muted.Render("…")
			break
		}
		m.channelHits = append(m.channelHits, hitRect{uiRect{col, y, widths[i] - 1, 1}, i})
		line += segs[i] + " "
		col += widths[i]
	}
	return line
}

func (m *BoardTUIModel) emptyList(w, h int) []string {
	if m.LastRefreshTime == "" && m.LastErr == "" {
		return m.emptyState(w, h, "正在连接 NERV 服务端…")
	}
	if m.filters[m.ActiveTab] != "" {
		return m.emptyState(w, h, "没有匹配的条目", "Esc 清除筛选")
	}
	if !m.swarmDataReady() && (m.ActiveTab == tabBoard || m.ActiveTab == tabInbox || m.ActiveTab == tabRooms) {
		return m.emptyState(w, h, "正在加载 "+m.SelectedSwarm+" …")
	}
	switch m.ActiveTab {
	case tabAgents:
		return m.emptyState(w, h, "当前群暂无 Agent", "n 拉起新 Worker · [ / ] 切换 Swarm")
	case tabBoard:
		if m.boardChannel != "" {
			return m.emptyState(w, h, m.channelLabel(m.boardChannel)+" 暂无消息", "m 发送消息 · , / . 切换频道")
		}
		return m.emptyState(w, h, "当前群暂无板面消息", "m 发送消息，正文 @成员 可直接唤醒")
	case tabInbox:
		return m.emptyState(w, h, "没有待审批卡片，也没有任务", "需要你签字或回答的事项会出现在这里")
	case tabTopology:
		return m.emptyState(w, h, "暂无可绘制的节点与蜂群", "nervctl up 启动节点后自动出现")
	case tabRooms:
		return m.emptyState(w, h, "当前项目暂无会议室", "n 新建讨论室或盲评室")
	default:
		if m.forum.loading {
			return m.emptyState(w, h, "正在检索论坛…")
		}
		if m.forum.query != "" {
			return m.emptyState(w, h, "论坛中没有命中结果", "Esc 恢复全部帖子")
		}
		if m.Snapshot.ForumPosts == nil {
			return m.emptyState(w, h, "公共论坛未启用或暂不可达", "其余视图不受影响，r 重试")
		}
		return m.emptyState(w, h, "公共论坛还没有帖子", "n 发布第一帖 · 会议室中按 p 可毕业沉淀")
	}
}

// mainDoc 将当前视图条目排版为可滚动画布；header 为需要固定在列表上方的表头行。
func (m *BoardTUIModel) mainDoc(items []any, w int) (doc *listDoc, header string) {
	switch m.ActiveTab {
	case tabAgents:
		return m.agentsDoc(items, w)
	case tabInbox:
		return m.inboxDoc(items, w), ""
	case tabTopology:
		return m.topologyDoc(w - 2).indent(), ""
	case tabRooms:
		return m.roomsDoc(items, w)
	case tabForum:
		return m.forumDoc(items, w), ""
	default:
		return m.boardDoc(items, w), ""
	}
}

func (m *BoardTUIModel) rowState(index int) rowState {
	return rowStateOf(index == m.mainCursor[m.ActiveTab], m.focus == paneMain)
}

// ---------- 表格列分配 ----------

type column struct {
	title    string
	min, max int
	rank     int // 越小越优先保留；0 与 1 级同时优先扩展
}

// fitColumns 按优先级决定可见列与列宽，返回值为 0 的列不显示；每个可见列自带 1 列间隔。
func fitColumns(avail int, cols []column) []int {
	order := make([]int, len(cols))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cols[a].rank - cols[b].rank })
	widths := make([]int, len(cols))
	for _, i := range order {
		if cols[i].min+1 <= avail {
			widths[i] = cols[i].min
			avail -= cols[i].min + 1
		}
	}
	// 首要列之外，缺口小的列先补满：同样的余量能让更多列完整显示。
	slices.SortStableFunc(order, func(a, b int) int {
		if primary := min(cols[a].rank, 2) - min(cols[b].rank, 2); primary != 0 {
			return primary
		}
		return (cols[a].max - cols[a].min) - (cols[b].max - cols[b].min)
	})
	for _, i := range order {
		if widths[i] > 0 {
			grow := min(cols[i].max-cols[i].min, avail)
			widths[i] += grow
			avail -= grow
		}
	}
	return widths
}

func (t tuiTheme) tableHeader(cols []column, widths []int, w int) string {
	var spans []span
	for i, c := range cols {
		if widths[i] > 0 {
			spans = append(spans, cell(c.title, widths[i], t.subtle))
		}
	}
	return t.renderRow(spans, w, rowPlain)
}

// tableDoc 按内容实宽与优先级排版表格：整列为空的列自动隐藏，tailCol 列截断时保留尾部（路径末段更有辨识度）。
func (m *BoardTUIModel) tableDoc(cols []column, rows [][]span, tailCol, w int) (*listDoc, string) {
	for i := range cols {
		natural := 0
		for _, row := range rows {
			natural = max(natural, displayWidth(oneLine(row[i].text)))
		}
		if natural == 0 {
			cols[i].min = w
			continue
		}
		cols[i].max = clampInt(natural, displayWidth(cols[i].title), cols[i].max)
		cols[i].min = min(cols[i].min, cols[i].max)
	}
	widths := fitColumns(w-1, cols)
	doc := &listDoc{}
	for i, row := range rows {
		var spans []span
		for c, sp := range row {
			if widths[c] == 0 {
				continue
			}
			if c == tailCol && strings.Contains(sp.text, "/") {
				sp.text = pathTail(sp.text, widths[c])
			}
			if strings.TrimSpace(sp.text) == "" {
				sp = span{"-", m.theme.subtle}
			}
			spans = append(spans, cell(sp.text, widths[c], sp.st))
		}
		doc.add(i, m.theme.renderRow(spans, w, m.rowState(i)))
	}
	return doc, m.theme.tableHeader(cols, widths, w)
}

// pathTail 在列宽不足时保留路径尾部（工作树名比前缀更有辨识度）。
func pathTail(p string, w int) string {
	if w <= 1 || displayWidth(p) <= w {
		return p
	}
	runes := []rune(p)
	for len(runes) > 0 && displayWidth(string(runes)) > w-1 {
		runes = runes[1:]
	}
	return "…" + string(runes)
}

// ---------- 1:Agents ----------

func harnessModel(ag BoardAgentItem) string {
	if ag.Model == "" {
		return firstNonEmpty(ag.Harness, "-")
	}
	return ag.Harness + "/" + ag.Model
}

func (m *BoardTUIModel) agentsDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		ag := it.(BoardAgentItem)
		st := agentStatusView(ag.State)
		last := span{firstNonEmpty(ag.Worktree, ag.WorkDir, ag.RepoID), t.subtle}
		if ag.State == "BLOCKED" {
			last = span{firstNonEmpty(ag.BlockedReason, ag.BlockedKind), t.fg(toneWarn)}
		}
		card := ""
		if ag.PendingCards > 0 {
			card = fmt.Sprintf("%s%d", tuiIconBlocked, ag.PendingCards)
		}
		rows[i] = []span{
			{st.String(), t.strong(st.tone)}, {ag.Name, t.bold}, {card, t.strong(toneDanger)}, {ag.Role, t.muted},
			{harnessModel(ag), t.muted}, {ag.Effort, t.subtle}, {ag.NodeID, t.subtle}, last,
		}
	}
	return m.tableDoc([]column{
		{"状态", 6, 6, 0}, {"名称", 10, 24, 1}, {"待签", 4, 4, 2}, {"角色", 8, 12, 4},
		{"驱动/模型", 10, 28, 3}, {"强度", 4, 6, 7}, {"节点", 8, 18, 6}, {"工作树/阻塞", 12, 48, 5},
	}, rows, 7, w)
}

// ---------- 2:Board ----------

// messageTag 识别协作语义标签：DONE 以权威意图为准，其余来自正文约定标记。
func messageTag(msg BoardMessageItem) (label string, tn uiTone) {
	switch {
	case msg.Done || indexTag(msg.Body, "[DONE]") >= 0:
		return "[DONE]", toneOK
	case indexTag(msg.Body, "[BLOCKED]") >= 0:
		return "[BLOCKED]", toneDanger
	case indexTag(msg.Body, "[REVIEW]") >= 0:
		return "[REVIEW]", toneMauve
	default:
		return "", toneNeutral
	}
}

// indexTag 忽略大小写查找 ASCII 方括号标签的字节位置。
func indexTag(body, tag string) int {
	for i := 0; i+len(tag) <= len(body); i++ {
		if body[i] == '[' && strings.EqualFold(body[i:i+len(tag)], tag) {
			return i
		}
	}
	return -1
}

// isMentionRune 与服务端正文 @ 解析的字符集保持一致，高亮即代表可被识别。
func isMentionRune(r rune) bool {
	return r == '-' || r == '_' || r == '.' || (r >= '0' && r <= '9') || (r|0x20 >= 'a' && r|0x20 <= 'z')
}

// mentionSpans 将正文中的 @成员 拆为独立高亮片段。
func (t tuiTheme) mentionSpans(text string, base lipgloss.Style) []span {
	var out []span
	for text != "" {
		at := strings.IndexByte(text, '@')
		if at < 0 {
			break
		}
		end := at + 1
		for _, r := range text[at+1:] {
			if !isMentionRune(r) {
				break
			}
			end++
		}
		if end > at+1 {
			out = append(out, span{text[:at], base}, span{text[at:end], t.strong(toneAccent)})
		} else {
			out = append(out, span{text[:end], base})
		}
		text = text[end:]
	}
	return append(out, span{text, base})
}

func (m *BoardTUIModel) boardDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	fromW := clampInt(w/6, 8, 16)
	for i, it := range items {
		msg := it.(BoardMessageItem)
		from := m.displayName(msg.From)
		spans := []span{
			cell(fmt.Sprintf("#%d", msg.Seq), 4, t.subtle),
			cell(shortWhen(msg.CreatedAt, m.now()), 5, t.subtle),
			cell(from, fromW, t.speaker(from)),
		}
		body := oneLine(firstNonEmpty(msg.Body, msg.Title))
		if tag, tn := messageTag(msg); tag != "" {
			spans = append(spans, span{tag + " ", t.strong(tn)})
			if j := indexTag(body, tag); j >= 0 {
				body = strings.TrimSpace(body[:j] + strings.TrimLeft(body[j+len(tag):], " "))
			}
		}
		if len(msg.Mentions) > 0 && !strings.Contains(body, "@") {
			spans = append(spans, span{m.mentionList(msg.Mentions) + " ", t.strong(toneAccent)})
		}
		doc.add(i, t.renderRow(append(spans, t.mentionSpans(body, t.text)...), w, m.rowState(i)))
	}
	return doc
}

func (m *BoardTUIModel) mentionList(ids []string) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = "@" + m.displayName(id)
	}
	return strings.Join(names, " ")
}

// ---------- 3:Inbox ----------

func inboxCardKind(c BoardInboxCard) (label string, tn uiTone) {
	switch {
	case c.RequiresTCB:
		return "[TCB]", toneDanger
	case c.Kind == "QUESTION":
		return "[提问]", toneInfo
	case c.CardID == "":
		return "[阻塞]", toneWarn
	default:
		return "[直批]", toneOK
	}
}

func inboxCountdown(c BoardInboxCard) (string, uiTone) {
	switch {
	case c.Expired:
		return "已过期", toneDanger
	case c.ExpiresInSec <= 0:
		return "-", toneNeutral
	case c.ExpiresInSec < 60:
		return formatCountdown(c.ExpiresInSec), toneDanger
	default:
		return formatCountdown(c.ExpiresInSec), toneNeutral
	}
}

func (m *BoardTUIModel) inboxDoc(items []any, w int) *listDoc {
	t, doc, s := m.theme, &listDoc{}, m.Snapshot.Summary
	cards := slices.IndexFunc(items, func(it any) bool { _, isTask := it.(BoardTaskItem); return isTask })
	if cards < 0 {
		cards = len(items)
	}
	if cards > 0 {
		doc.note(t.sectionLine(tuiIconBlocked+" 待审批", fmt.Sprint(cards), toneDanger, w))
	}
	for i, it := range items {
		if i == cards {
			if cards > 0 {
				doc.note("")
			}
			doc.note(t.sectionLine("任务", fmt.Sprintf("进行 %d · 阻塞 %d · 待办 %d · 完成 %d", s.TasksInProg, s.TasksBlocked, s.TasksOpen, s.TasksDone), toneAccent, w))
		}
		var spans []span
		switch v := it.(type) {
		case BoardInboxCard:
			kind, kindTone := inboxCardKind(v)
			left, leftTone := inboxCountdown(v)
			spans = []span{
				{tuiIconBlocked + " ", t.fg(kindTone)},
				cell(firstNonEmpty(v.ShortCode, v.CardID, v.ItemID), clampInt(w/6, 9, 14), t.bold),
				cell(left, 6, t.fg(leftTone)),
				cell(kind, 6, t.strong(kindTone)),
				{firstNonEmpty(v.ActionType, v.Kind) + " ", t.fg(toneAccent)},
				{oneLine(v.Summary), t.muted},
			}
		case BoardTaskItem:
			st := taskStatusView(v.Status)
			tail := oneLine(v.Title)
			spans = []span{cell(st.String(), 13, t.strong(st.tone))}
			if v.BlockedReason != "" {
				spans = append(spans, span{tail, t.text}, span{" · " + oneLine(v.BlockedReason), t.fg(toneDanger)})
			} else {
				spans = append(spans, span{tail, t.text})
			}
			if v.AssigneeAgentID != "" {
				spans = append(spans, span{"  @" + m.displayName(v.AssigneeAgentID), t.fg(toneAccent)})
			}
			if v.Priority == "HIGH" || v.Priority == "URGENT" {
				spans = slices.Insert(spans, 1, span{v.Priority + " ", t.fg(toneWarn)})
			}
		}
		doc.add(i, t.renderRow(spans, w, m.rowState(i)))
	}
	return doc
}

// ---------- 5:Rooms ----------

func roomStatusView(rm BoardRoomItem) statusView {
	if rm.Closed {
		return statusView{tuiIconDead, "CLOSED", toneNeutral}
	}
	return statusView{tuiIconRunning, "OPEN", toneOK}
}

func roomRhythmView(rm BoardRoomItem) (string, uiTone) {
	if isBlindRoom(rm) {
		return "BLIND_ROUND", toneMauve
	}
	return firstNonEmpty(strings.TrimSuffix(rm.Rhythm, "_FLOOR"), "FREE"), toneInfo
}

func roomPhaseLabel(phase string) string {
	switch phase {
	case "COMMITTING":
		return "收稿中"
	case "REVEALED":
		return "已揭晓"
	case "VOIDED":
		return "已作废"
	default:
		return firstNonEmpty(phase, "未开轮")
	}
}

func roomProgress(rm BoardRoomItem) string {
	if !isBlindRoom(rm) {
		return "-"
	}
	if rm.Round == 0 {
		return "未开轮"
	}
	return fmt.Sprintf("R%d %d/%d %s", rm.Round, rm.CommittedCount, rm.VoterCount, roomPhaseLabel(rm.Phase))
}

func (m *BoardTUIModel) roomsDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		rm := it.(BoardRoomItem)
		st := roomStatusView(rm)
		rhythm, rhythmTone := roomRhythmView(rm)
		topicSt := t.bold
		if rm.Closed {
			topicSt = t.muted
		}
		created := ""
		if rm.CreatedAt != "" {
			created = shortWhen(rm.CreatedAt, m.now())
		}
		rows[i] = []span{
			{st.String(), t.strong(st.tone)}, {oneLine(firstNonEmpty(rm.Topic, rm.RoomScopeRef)), topicSt},
			{rhythm, t.fg(rhythmTone)}, {roomProgress(rm), t.muted}, {created, t.subtle},
		}
	}
	return m.tableDoc([]column{
		{"状态", 8, 8, 0}, {"主题", 12, 60, 1}, {"节奏", 4, 11, 3}, {"轮次 / 进度", 13, 18, 2}, {"创建", 5, 5, 4},
	}, rows, -1, w)
}

// ---------- 6:Forum ----------

func (m *BoardTUIModel) forumDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	for i, it := range items {
		p := it.(BoardForumPostItem)
		state := m.rowState(i)
		meta := " " + m.displayName(p.From) + " · " + shortWhen(p.CreatedAt, m.now())
		if n := len(p.RefURIs); n > 0 {
			meta += fmt.Sprintf(" · 引用 %d", n)
		}
		meta = truncateDisplayWidth(sanitizeSingleLine(meta), max(8, w/2))
		seq := fmt.Sprintf("#%-4d", p.Seq)
		room := max(4, w-1-displayWidth(seq)-displayWidth(meta)-1)
		title := oneLine(firstNonEmpty(p.Title, p.Body))
		doc.add(i,
			t.renderRow([]span{{seq, t.subtle}, {padDisplayWidth(title, room), t.bold}, {meta, t.muted}}, w, state),
			t.renderRow([]span{{strings.Repeat(" ", displayWidth(seq)) + oneLine(p.Body), t.muted}}, w, state),
		)
	}
	return doc
}

// ---------- 时间格式 ----------

// shortWhen 以固定 5 列展示时间：当天为 HH:MM，其余为 MM-DD。
func shortWhen(rfc3339 string, now time.Time) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return "--:--"
	}
	ts, now = ts.Local(), now.Local()
	if ts.Year() == now.Year() && ts.YearDay() == now.YearDay() {
		return ts.Format("15:04")
	}
	return ts.Format("01-02")
}

// longWhen 用于详情页的完整时间；relAge 追加相对时间。
func longWhen(rfc3339 string) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return ""
	}
	return ts.Local().Format("2006-01-02 15:04:05")
}

func relAge(rfc3339 string, now time.Time) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return ""
	}
	d := now.Sub(ts)
	switch {
	case d < time.Minute:
		return "刚刚"
	case d < time.Hour:
		return fmt.Sprintf("%d 分钟前", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d 小时前", int(d.Hours()))
	default:
		return fmt.Sprintf("%d 天前", int(d.Hours()/24))
	}
}
