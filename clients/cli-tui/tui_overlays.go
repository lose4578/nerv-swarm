package clitui

import (
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件是 Z=+1 沉浸式大卡：全局总览图、项目活记忆、待人工介入、本群星图、盲评对比与各类详情。

// ---------- 打开 ----------

func (m *BoardTUIModel) openMap() {
	m.lists[listMap], m.lists[listNodes] = listState{}, listState{}
	m.mapNodes = false
	m.openCard(&overlayLayer{kind: layerMap, tone: toneAccent})
}

func (m *BoardTUIModel) openMemory() tea.Cmd {
	return m.openForumOverlay(subTabForum)
}

// openInbox 打开待人工介入队列；key 非空时定位到指定升级项。
func (m *BoardTUIModel) openInbox(key string) {
	m.lists[listEscalations] = listState{cursor: max(0, indexOfSubject(m.items(listEscalations), key))}
	m.openCard(&overlayLayer{kind: layerInbox, tone: toneDanger})
}

func (m *BoardTUIModel) openStar() {
	m.lists[listStar] = listState{}
	m.openCard(&overlayLayer{kind: layerStar, tone: toneMauve})
	if ag, ok := m.currentSubject().(BoardAgentItem); ok { // 延续底层正在看的成员
		m.setCursor(listStar, indexOfSubject(m.items(listStar), subjectKey(ag)))
	}
}

// openDetail 推入单个对象的沉浸式详情。
func (m *BoardTUIModel) openDetail(subject any) {
	m.pushLayer(&overlayLayer{kind: layerDetail, tone: toneAccent, subject: subject})
}

// layerList 返回卡片所呈现的列表。
func (m *BoardTUIModel) layerList(ly *overlayLayer) listID {
	switch {
	case ly.kind == layerMemory && m.memorySubTab == subTabForum:
		return listForum
	case ly.kind == layerMemory:
		return listMemory
	case ly.kind == layerStar:
		return listStar
	case ly.kind == layerInbox:
		return listEscalations
	case m.mapNodes:
		return listNodes
	default:
		return listMap
	}
}

const crumbSep = " › "

// layerCrumb 返回卡片顶部的面包屑，标明从哪里进来、现在在看什么。
func (m *BoardTUIModel) layerCrumb(ly *overlayLayer) string {
	const home = "工作台"
	switch ly.kind {
	case layerMap:
		return home + crumbSep + "全局总览图"
	case layerMemory:
		if m.inForumThreadDetail() {
			th, _ := m.currentOpenForumThread()
			return home + crumbSep + "论坛与记忆" + crumbSep + firstNonEmpty(th.Title, th.ID)
		}
		return home + crumbSep + "论坛与记忆"
	case layerInbox:
		return home + crumbSep + "待人工介入"
	case layerPalette:
		return home + crumbSep + "操作菜单"
	case layerHelp:
		return home + crumbSep + "快捷键帮助"
	case layerStar:
		return m.workspaceName() + crumbSep + "本群协作星图"
	case layerRoom:
		rm := m.currentRoomForLayer(ly)
		return m.workspaceName() + crumbSep + "会议室：" + firstNonEmpty(rm.Topic, rm.ID)
	case layerDebate:
		db := ly.subject.(BoardDebate)
		return m.workspaceName() + crumbSep + "异构盲评：" + firstNonEmpty(db.Topic, db.ID)
	case layerArtifact:
		uri := ""
		if ly.artifact != nil {
			uri = ly.artifact.uri
		}
		return m.workspaceName() + crumbSep + "归档原文：" + firstNonEmpty(uri, "artifact")
	case layerDiff:
		name := ""
		if ly.diff != nil {
			name = ly.diff.agentName
		}
		return m.workspaceName() + crumbSep + "交付 Diff：" + firstNonEmpty(name, "worktree")
	case layerDetail:
		return m.workspaceName() + crumbSep + "详情：" + m.describe(ly.subject, 40).heading
	default: // 表单：接在下方卡片的末级名称之后
		if len(m.layers) > 1 {
			parts := strings.Split(m.layerCrumb(m.layers[0]), crumbSep)
			return parts[len(parts)-1] + crumbSep + ly.form.title
		}
		return m.workspaceName() + crumbSep + ly.form.title
	}
}

// fitCrumb 在宽度不足时优先保留面包屑末级，仅压缩前面的路径。
func fitCrumb(crumb string, w int) string {
	crumb = sanitizeSingleLine(crumb)
	i := strings.LastIndex(crumb, crumbSep)
	if displayWidth(crumb) <= w || i < 0 {
		return truncateDisplayWidth(crumb, w)
	}
	tail := crumb[i:]
	if room := w - displayWidth(tail); room >= 4 {
		return truncateDisplayWidth(crumb[:i], room) + tail
	}
	return truncateDisplayWidth(strings.TrimPrefix(tail, crumbSep), w)
}

// ---------- 双栏列表卡：总览图 / 活记忆 / 星图 ----------

// splitPercent 是宽屏下左栏占卡片内宽的百分比。
var splitPercent = map[layerKind]int{layerMap: 64, layerMemory: 42, layerStar: 62}

func (m *BoardTUIModel) renderListCard(ly *overlayLayer) string {
	t, id := m.theme, m.layerList(ly)
	innerW := ly.rect.w - 4
	split := m.tier() == layoutWide
	if !split {
		ly.pane = 0
	}

	head := m.listCardHead(ly, innerW)
	if ln := m.filterLine(id, innerW); ln != "" {
		head = append(head, ln)
	}
	foot := m.cardFoot(ly, m.listCardActions(ly))
	x, y := ly.rect.x+2, ly.rect.y+1+len(head)
	rows := max(1, ly.cardBodyRows(foot)-len(head))

	leftW := innerW
	if split {
		leftW = innerW * splitPercent[ly.kind] / 100
	}
	left, scroll := m.listPane(ly, uiRect{x, y, leftW, rows}, split)
	if !split {
		return m.cardBox(ly, append(head, left...), foot, scroll, len(head))
	}

	rightW := innerW - leftW - 3
	right, scroll := m.readPane(ly, uiRect{x + leftW + 3, y, rightW, rows})
	divider := " " + t.inactiveBorder.Render("│") + " "
	for i := range rows {
		head = append(head, padOrTruncateANSI(left[i], leftW)+divider+right[i])
	}
	return m.cardBox(ly, head, foot, scroll, len(head)-rows+2)
}

func paneTone(focused bool) uiTone {
	if focused {
		return toneAccent
	}
	return toneNeutral
}

// listPane 渲染左栏列表；titled 为真时首行为带计数的栏目标题。
func (m *BoardTUIModel) listPane(ly *overlayLayer, r uiRect, titled bool) ([]string, scrollInfo) {
	id := m.layerList(ly)
	ly.panes[0] = r
	items := m.items(id)
	var out []string
	if titled {
		title := map[listID]string{
			listMap:    "节点 → 项目 → 蜂群 → 成员",
			listNodes:  "全部算力节点",
			listForum:  "论坛帖子",
			listMemory: "项目活记忆",
			listStar:   "成员",
		}[id]
		count := "0"
		if len(items) > 0 {
			count = fmt.Sprintf("%d/%d", m.lists[id].cursor+1, len(items))
		}
		out = append(out, m.theme.sectionLine(title, count, paneTone(ly.pane == 0), r.w))
	}
	var scroll scrollInfo
	if len(items) == 0 {
		out = append(out, m.emptyList(id, r.w, r.h-len(out))...)
	} else {
		doc, header := m.listDocOf(id, items, r.w)
		if header != "" {
			out = append(out, header)
		}
		var lines []string
		lines, ly.rows, scroll = doc.window(&m.lists[id].scroll, m.lists[id].cursor, uiRect{r.x, r.y + len(out), r.w, max(1, r.h-len(out))})
		out = append(out, lines...)
	}
	return append(out, make([]string, max(0, r.h-len(out)))...)[:r.h], scroll
}

// readPane 渲染右栏：左栏选中对象的完整详情，可独立滚动。
func (m *BoardTUIModel) readPane(ly *overlayLayer, r uiRect) ([]string, scrollInfo) {
	ly.panes[1] = r
	focused := paneTone(ly.pane == 1)
	subject := m.layerSubject(ly)
	if subject == nil {
		return append([]string{m.theme.sectionLine("详情", "", focused, r.w)}, make([]string, r.h-1)...), scrollInfo{}
	}
	v := m.describe(subject, r.w)
	viewH := max(1, r.h-2)
	ly.scroll = clampInt(ly.scroll, 0, max(0, len(v.lines)-viewH))
	scroll := scrollInfo{ly.scroll, viewH, len(v.lines)}
	out := []string{m.theme.sectionLine(v.title, scroll.percent(), focused, r.w), m.headingLine(v, r.w)}
	out = append(out, v.lines[ly.scroll:min(len(v.lines), ly.scroll+viewH)]...)
	return append(out, make([]string, max(0, r.h-len(out)))...)[:r.h], scroll
}

// listCardHead 渲染列表上方的固定行：总览图的子视图切换，或活记忆的检索状态。
func (m *BoardTUIModel) listCardHead(ly *overlayLayer, w int) []string {
	t := m.theme
	switch ly.kind {
	case layerMap:
		line, col := "", 0
		for i, label := range []string{"全局拓扑树", "节点能力矩阵"} {
			seg := t.pill(label, toneNeutral)
			segW := visibleDisplayWidth(seg)
			if m.mapNodes == (i == 1) {
				seg = t.solidPill(label, toneAccent)
			} else {
				ly.keys = append(ly.keys, keyHit{uiRect{ly.rect.x + 2 + col, ly.rect.y + 1, segW, 1}, "right"})
			}
			line += seg + " "
			col += segW + 1
		}
		return []string{spread(line, t.subtle.Render("←→ 切换"), w)}
	case layerMemory:
		line, col := "", 0
		for i, label := range []string{"论坛帖子", "项目活记忆"} {
			seg := t.pill(label, toneNeutral)
			segW := visibleDisplayWidth(seg)
			if m.memorySubTab == i {
				seg = t.solidPill(label, toneMauve)
			} else {
				ly.keys = append(ly.keys, keyHit{uiRect{ly.rect.x + 2 + col, ly.rect.y + 1, segW, 1}, "tab"})
			}
			line += seg + " "
			col += segW + 1
		}
		tabBar := spread(line, t.subtle.Render("Tab 切换"), w)
		if m.memorySubTab == subTabForum {
			var status string
			switch {
			case m.forum.loading:
				status = t.pill("正在 FTS5 搜帖「"+truncateDisplayWidth(m.forum.query, w/2)+"」…", toneInfo)
			case m.forum.err != nil:
				status = t.pill("搜帖失败", toneDanger) + " " + t.fg(toneDanger).Render(oneLine(m.forum.err.Error()))
			case m.forum.query != "":
				status = t.pill(fmt.Sprintf("「%s」命中 %d 条帖子", truncateDisplayWidth(m.forum.query, w/2), len(m.forum.hits)), toneOK) + t.muted.Render(" 按 / 改关键词，留空恢复全部")
			default:
				status = t.muted.Render(truncateDisplayWidth("项目异步论坛（CJK FTS5）· / 搜帖 · Enter 看帖 · n 发帖 · r 回帖 · p 置顶/结帖", w))
			}
			return []string{tabBar, status}
		}
		var status string
		switch {
		case m.memory.loading:
			status = t.pill("正在 FTS5 检索「"+truncateDisplayWidth(m.memory.query, w/2)+"」…", toneInfo)
		case m.memory.err != nil:
			status = t.pill("检索失败", toneDanger) + " " + t.fg(toneDanger).Render(oneLine(m.memory.err.Error()))
		case m.memory.query != "":
			status = t.pill(fmt.Sprintf("「%s」命中 %d 条活记忆", truncateDisplayWidth(m.memory.query, w/2), len(m.memory.hits)), toneOK) + t.muted.Render(" 按 / 改关键词，留空恢复全部")
		default:
			status = t.muted.Render(truncateDisplayWidth("项目共享活记忆（CJK FTS5）· 按 / 全文搜索 · 按 v 展开溯源引用", w))
		}
		return []string{tabBar, status}
	default:
		return nil
	}
}

func (m *BoardTUIModel) listCardActions(ly *overlayLayer) []keyAction {
	var actions []keyAction
	switch ly.kind {
	case layerMap:
		label := "跳到这里"
		switch m.layerSubject(ly).(type) {
		case BoardNodeItem, topoHub, nil:
			label = "看详情"
		}
		actions = []keyAction{actEnter(label), {key: "right", hint: "←→", label: "切子视图"}, act("/", "筛选")}
	case layerMemory:
		if m.memorySubTab == subTabForum {
			actions = []keyAction{actEnter("看帖"), act("n", "发新帖"), act("r", "异步回帖"), act("p", "置顶/结帖"), act("/", "搜帖")}
			if findArtifactURIForSubject(m.layerSubject(ly)) != "" {
				actions = append(actions, act("v", "展开原文"))
			}
			actions = append(actions, actTab("切活记忆"))
			return actions
		}
		actions = []keyAction{actEnter("读全文"), act("/", "搜索")}
		if findArtifactURIForSubject(m.layerSubject(ly)) != "" {
			actions = append(actions, act("v", "展开引用"))
		}
		actions = append(actions, actTab("切论坛"))
		return actions
	default:
		actions = []keyAction{act("m", "主对话"), actEnter("放大")}
		if ag, ok := m.layerSubject(ly).(BoardAgentItem); ok && agentHasWorktree(ag) {
			actions = append(actions, act("d", "交付Diff"))
		}
	}
	if m.tier() == layoutWide {
		actions = append(actions, actTab("切左右"))
	}
	return actions
}

func (m *BoardTUIModel) listCardKey(ly *overlayLayer, ks string) tea.Cmd {
	id := m.layerList(ly)
	switch ks {
	case "q":
		m.popLayer()
		return nil
	case "tab", "shift+tab":
		if m.tier() == layoutWide {
			ly.pane = 1 - ly.pane
		}
		return nil
	case "left", "right", "h", "l":
		if ly.kind == layerMap {
			m.mapNodes = !m.mapNodes
			ly.scroll, ly.pane = 0, 0
		}
		return nil
	case "/":
		ly.pane = 0
		return m.startFilter(id)
	case "enter":
		return m.enterListCard(ly)
	}
	if delta, ok := cursorDelta(ks); ok {
		if ly.pane == 1 {
			ly.scroll = max(0, ly.scroll+delta)
		} else {
			m.setCursor(id, m.lists[id].cursor+delta)
			ly.scroll = 0
		}
		return nil
	}
	if cmd, ok := m.globalKey(ks); ok {
		return cmd
	}
	switch {
	case ly.kind == layerMemory && ks == "v":
		return m.openVNextArtifactForSubject(m.layerSubject(ly))
	case ly.kind == layerStar:
		return m.actionKey(ks, m.layerSubject(ly))
	}
	return nil
}

// enterListCard 在总览图中穿透跳转到选中对象所在的工作区；其余对象推入详情卡。
func (m *BoardTUIModel) enterListCard(ly *overlayLayer) tea.Cmd {
	subject := m.layerSubject(ly)
	if ly.kind == layerMap {
		switch s := subject.(type) {
		case BoardProjectItem:
			return m.jumpTo(projectKey(s.ProjectID), "")
		case BoardSwarmItem:
			return m.jumpTo(swarmKey(s.SwarmID), "")
		case BoardAgentItem:
			return m.jumpTo(swarmKey(s.SwarmID), subjectKey(s))
		}
	}
	if subject != nil {
		m.openDetail(subject)
	}
	return nil
}

// jumpTo 收起全部悬浮卡并切换到目标工作区；agentKey 非空时停在成员页的该成员上。
func (m *BoardTUIModel) jumpTo(key, agentKey string) tea.Cmd {
	m.layers = nil
	m.stopFilter()
	cmd := m.openKey(key)
	m.focus = paneMain
	if m.treeKey != key {
		return m.showToast(toastWarn, "这个蜂群已经不在列表里了")
	}
	if agentKey != "" {
		m.setTab(tabAgents)
		m.lists[tabAgents].filter = ""
		m.setCursor(tabAgents, indexOfSubject(m.items(tabAgents), agentKey))
	}
	return cmd
}

// ---------- 只读详情与帮助层 ----------

// readerActions 返回详情卡可直接执行的动作；进入类动作对已展开的卡片没有意义，不再展示。
func (m *BoardTUIModel) readerActions(ly *overlayLayer) []keyAction {
	if ly.kind != layerDetail {
		return nil
	}
	v := m.describeOpts(ly.subject, 40, true)
	return slices.DeleteFunc(append(v.actions, v.more...), func(a keyAction) bool { return a.key == "enter" && a.label != "回复主控" })
}

func (m *BoardTUIModel) renderReaderLayer(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	d := &docBuilder{t: t, w: w}
	var head []string
	switch ly.kind {
	case layerHelp:
		m.vnextHelpBody(d)
	default:
		v := m.describeOpts(ly.subject, w, true)
		head = []string{m.headingLine(v, w), t.inactiveBorder.Render(strings.Repeat("─", w))}
		d.lines = v.lines
	}
	return m.readerCard(ly, head, d.lines, m.readerActions(ly))
}

// readerKey 处理只读卡：滚动、返回，以及卡片底部列出的直达动作。
func (m *BoardTUIModel) readerKey(ly *overlayLayer, ks string) tea.Cmd {
	if ks == "q" || ks == "?" && ly.kind == layerHelp {
		m.popLayer()
		return nil
	}
	if delta, ok := cursorDelta(ks); ok {
		ly.scroll = max(0, ly.scroll+delta)
		return nil
	}
	if ly.kind == layerDetail && ks == "r" {
		if esc, ok := ly.subject.(BoardArbiterEscalation); ok && !esc.Resolved {
			return m.triggerResolveEscalation(esc)
		}
	}
	if cmd, ok := m.globalKey(ks); ok {
		return cmd
	}
	if ly.kind != layerArtifact && ly.kind != layerDiff && ly.kind != layerHelp {
		switch ks {
		case "v":
			return m.openVNextArtifactForSubject(ly.subject)
		case "d":
			if _, ok := ly.subject.(BoardAgentItem); ok {
				return m.openVNextDiffForSubject(ly.subject)
			}
			if _, ok := ly.subject.(BoardDeliveryItem); ok {
				return m.openVNextDiffForSubject(ly.subject)
			}
		case "enter":
			if esc, ok := ly.subject.(BoardArbiterEscalation); ok {
				return m.openVNextEscalationReplyForm(esc)
			}
		}
	}
	if !slices.ContainsFunc(m.readerActions(ly), func(a keyAction) bool { return a.key == ks }) {
		return nil
	}
	return m.actionKey(ks, ly.subject)
}
