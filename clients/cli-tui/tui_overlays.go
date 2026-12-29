package clitui

import (
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件是 Z=+1 沉浸式大卡：全局总览图、广场论坛、待审批中心、会议室、本群星图与各类详情。

// ---------- 打开 ----------

func (m *BoardTUIModel) openMap() {
	m.lists[listMap], m.lists[listNodes] = listState{}, listState{}
	m.mapNodes = false
	m.openCard(&overlayLayer{kind: layerMap, tone: toneAccent})
}

func (m *BoardTUIModel) openForum() {
	m.lists[listForum] = listState{}
	m.forum = forumSearch{gen: m.forum.gen + 1}
	m.memoryHits = nil
	m.openCard(&overlayLayer{kind: layerForum, tone: toneMauve})
}

// openInbox 打开待审批中心；key 非空时定位到指定卡片。
func (m *BoardTUIModel) openInbox(key string) {
	m.lists[listCards] = listState{cursor: max(0, indexOfSubject(m.items(listCards), key))}
	m.openCard(&overlayLayer{kind: layerInbox, tone: toneDanger})
}

func (m *BoardTUIModel) openStar() {
	m.lists[listStar] = listState{}
	m.openCard(&overlayLayer{kind: layerStar, tone: toneMauve})
	if ag, ok := m.currentSubject().(BoardAgentItem); ok { // 延续底层正在看的成员
		m.setCursor(listStar, indexOfSubject(m.items(listStar), subjectKey(ag)))
	}
}

func (m *BoardTUIModel) openRoom(rm BoardRoomItem) {
	m.openCard(&overlayLayer{kind: layerRoom, tone: toneInfo, subject: rm, follow: true})
}

// openDetail 推入单个对象的沉浸式详情。
func (m *BoardTUIModel) openDetail(subject any) {
	m.pushLayer(&overlayLayer{kind: layerDetail, tone: toneAccent, subject: subject})
}

// layerList 返回卡片所呈现的列表。
func (m *BoardTUIModel) layerList(ly *overlayLayer) listID {
	switch {
	case ly.kind == layerForum:
		return listForum
	case ly.kind == layerStar:
		return listStar
	case ly.kind == layerInbox:
		return listCards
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
	case layerForum:
		if m.isVNext() {
			return home + crumbSep + "项目活记忆"
		}
		return home + crumbSep + "广场论坛"
	case layerInbox:
		if m.isVNext() {
			return home + crumbSep + "待人工介入"
		}
		return home + crumbSep + "待审批中心"
	case layerPalette:
		return home + crumbSep + "操作菜单"
	case layerHelp:
		return home + crumbSep + "快捷键帮助"
	case layerStar:
		return m.workspaceName() + crumbSep + "本群协作星图"
	case layerRoom:
		rm := ly.subject.(BoardRoomItem)
		return m.workspaceName() + crumbSep + "讨论室：" + firstNonEmpty(rm.Topic, rm.RoomScopeRef)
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
	case layerExplain:
		return m.workspaceName() + crumbSep + "查卡顿原因：" + ly.subject.(BoardAgentItem).Name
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

// ---------- 双栏列表卡：总览图 / 论坛 / 星图 ----------

// splitPercent 是宽屏下左栏占卡片内宽的百分比。
var splitPercent = map[layerKind]int{layerMap: 64, layerForum: 42, layerStar: 62}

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
		forumTitle := "帖子"
		if m.isVNext() {
			forumTitle = "活记忆"
		}
		title := map[listID]string{listMap: "节点 → 项目 → 蜂群 → 成员", listNodes: "全部节点", listForum: forumTitle, listStar: "成员"}[id]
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

// listCardHead 渲染列表上方的固定行：总览图的子视图切换，或论坛的检索状态。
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
	case layerForum:
		if m.isVNext() {
			switch {
			case m.forum.loading:
				return []string{t.pill("正在 FTS5 检索「"+truncateDisplayWidth(m.forum.query, w/2)+"」…", toneInfo)}
			case m.forum.err != nil:
				return []string{t.pill("检索失败", toneDanger) + " " + t.fg(toneDanger).Render(oneLine(m.forum.err.Error()))}
			case m.forum.query != "":
				return []string{t.pill(fmt.Sprintf("「%s」命中 %d 条活记忆", truncateDisplayWidth(m.forum.query, w/2), len(m.memoryHits)), toneOK) + t.muted.Render(" 按 / 改关键词，留空恢复全部")}
			default:
				return []string{t.muted.Render(truncateDisplayWidth("项目共享活记忆（CJK FTS5）· 按 / 全文搜索 · 按 v 展开溯源引用", w))}
			}
		}
		switch {
		case m.forum.loading:
			return []string{t.pill("正在检索「"+truncateDisplayWidth(m.forum.query, w/2)+"」…", toneInfo)}
		case m.forum.err != nil:
			return []string{t.pill("检索失败", toneDanger) + " " + t.fg(toneDanger).Render(oneLine(m.forum.err.Error()))}
		case m.forum.query != "":
			return []string{t.pill(fmt.Sprintf("「%s」找到 %d 帖", truncateDisplayWidth(m.forum.query, w/2), len(m.forum.hits)), toneOK) + t.muted.Render(" 按 / 改关键词，留空恢复全部")}
		case len(m.Snapshot.ForumPosts) >= boardForumLimit:
			// 服务端浏览接口无游标且从最早一帖起返回，触顶后较新的帖子只能检索得到
			return []string{t.fg(toneWarn).Render(truncateDisplayWidth(fmt.Sprintf("只载入了最早的 %d 帖，更新的内容请按 / 搜索", boardForumLimit), w))}
		default:
			return []string{t.muted.Render(truncateDisplayWidth("所有项目共用的公共论坛 · 最新在前 · 按 / 搜索", w))}
		}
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
	case layerForum:
		if m.isVNext() {
			actions = []keyAction{actEnter("读全文"), act("/", "搜索")}
			if findArtifactURIForSubject(m.layerSubject(ly)) != "" {
				actions = append(actions, act("v", "展开引用"))
			}
		} else {
			actions = []keyAction{act("n", "发帖"), actEnter("读全文"), act("/", "搜索")}
		}
	default:
		if m.isVNext() {
			actions = []keyAction{act("m", "主对话"), actEnter("放大")}
			if ag, ok := m.layerSubject(ly).(BoardAgentItem); ok && agentHasWorktree(ag) {
				actions = append(actions, act("d", "交付Diff"))
			}
		} else {
			actions = []keyAction{act("m", "发消息"), act("n", "添加成员")}
			if _, ok := m.layerSubject(ly).(BoardAgentItem); ok {
				actions, _ = m.agentActions()
			}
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
	case m.isVNext() && ly.kind == layerForum && ks == "v":
		return m.openVNextArtifactForSubject(m.layerSubject(ly))
	case ks == "o" || ks == "w" || ly.kind == layerStar:
		return m.actionKey(ks, m.layerSubject(ly))
	case !m.isVNext() && ly.kind == layerForum && (ks == "n" || ks == "m"):
		return m.openForumPostForm()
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

// ---------- 待审批中心 ----------

func (m *BoardTUIModel) renderInboxCard(ly *overlayLayer) string {
	if m.isVNext() {
		return m.renderVNextInboxCard(ly)
	}
	t, w := m.theme, ly.rect.w-4
	cards := m.items(listCards)
	if len(cards) == 0 {
		h := ly.rect.h - 4
		return m.readerCard(ly, nil, m.guideCard(w, h, "当前没有待处理审批", "需要你确认的事项会自动出现在这里", "按 Esc 回到工作台继续工作"), nil)
	}
	cursor := m.lists[listCards].cursor
	v := m.describe(cards[cursor], w)
	progress := t.strong(toneDanger).Render("待审批确认") + t.muted.Render(fmt.Sprintf(" · 第 %d / %d 张", cursor+1, len(cards)))
	if len(cards) > 1 {
		prev, next := t.pill("← 上一张", toneNeutral), t.pill("下一张 →", toneNeutral)
		prevW, nextW := visibleDisplayWidth(prev), visibleDisplayWidth(next)
		progress = spread(progress, prev+" "+next, w)
		right := ly.rect.x + 2 + w
		ly.keys = append(ly.keys,
			keyHit{uiRect{right - nextW - 1 - prevW, ly.rect.y + 1, prevW, 1}, "left"},
			keyHit{uiRect{right - nextW, ly.rect.y + 1, nextW, 1}, "right"})
	}
	head := []string{progress, m.headingLine(v, w), t.inactiveBorder.Render(strings.Repeat("─", w))}
	actions := slices.DeleteFunc(slices.Clone(v.actions), func(a keyAction) bool { return a.key == "enter" && a.label != "回答" })
	return m.readerCard(ly, head, v.lines, actions)
}

func (m *BoardTUIModel) inboxKey(ly *overlayLayer, ks string) tea.Cmd {
	if m.isVNext() {
		return m.vnextInboxKey(ly, ks)
	}
	card, _ := m.listSubject(listCards).(BoardInboxCard)
	step := 0
	switch ks {
	case "q":
		m.popLayer()
		return nil
	case "left", "up", "h", "k":
		step = -1
	case "right", "down", "l", "j":
		step = 1
	case "a", "d", "enter":
		if card.ItemID == "" && card.CardID == "" {
			return nil
		}
		return m.decideCard(&card, ks != "d")
	case "o", "w":
		return m.openInBrowser(ks, card)
	default:
		if delta, ok := cursorDelta(ks); ok {
			ly.scroll = max(0, ly.scroll+delta)
			return nil
		}
		cmd, _ := m.globalKey(ks)
		return cmd
	}
	if n := len(m.items(listCards)); n > 0 {
		m.setCursor(listCards, (m.lists[listCards].cursor+step+n)%n)
		ly.scroll = 0
	}
	return nil
}

// ---------- 会议室与详情 ----------

func (m *BoardTUIModel) renderRoomCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	rm := ly.subject.(BoardRoomItem)
	detail := m.detailOf(rm)
	rhythm, tn := roomRhythmView(rm)
	d := &docBuilder{t: t, w: w}

	facts := []string{fmt.Sprintf("参会 %d 人", len(rm.Participants))}
	if isBlindRoom(rm) {
		facts = []string{
			fmt.Sprintf("第 %d 轮 · %s", rm.Round, labelOf(roomPhaseLabels, rm.Phase)),
			fmt.Sprintf("已提交 %d/%d", rm.CommittedCount, rm.VoterCount),
		}
		if rm.MinQuorum > 0 {
			facts = append(facts, fmt.Sprintf("最少 %d 人", rm.MinQuorum))
		}
		if when := longWhen(rm.Deadline); when != "" {
			facts = append(facts, "截止 "+when)
		}
	}
	if rm.MyRole != "" {
		facts = append(facts, "我是"+labelOf(roomRoleLabels, rm.MyRole))
	}
	status := roomStatusView(rm)
	d.lines = append(d.lines, t.pill(rhythm, tn)+" "+t.pill(status.String(), status.tone))
	d.text(strings.Join(facts, " · "), t.muted)
	d.kv(kvPair{"参会", m.nameList(rm.Participants)})
	d.section("全部发言", fmt.Sprintf("%d 条", len(detail.messages)))
	head := d.lines

	d = &docBuilder{t: t, w: w}
	m.roomTalk(d, rm, detail, detail.messages)
	return m.readerCard(ly, head, d.lines, append(roomActions(rm), act("r", "刷新")))
}

// readerActions 返回详情卡可直接执行的动作；进入类动作对已展开的卡片没有意义，不再展示。
func (m *BoardTUIModel) readerActions(ly *overlayLayer) []keyAction {
	switch ly.kind {
	case layerExplain:
		actions, more := m.agentActions()
		return slices.DeleteFunc(append(actions, more...), func(a keyAction) bool { return a.key == "e" })
	case layerDetail:
		v := m.describeOpts(ly.subject, 40, true)
		if _, ok := ly.subject.(BoardForumPostItem); ok {
			return []keyAction{act("n", "发帖")}
		}
		return slices.DeleteFunc(append(v.actions, v.more...), func(a keyAction) bool { return a.key == "enter" && a.label != "回复主控" })
	default:
		return nil
	}
}

func (m *BoardTUIModel) renderReaderLayer(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	d := &docBuilder{t: t, w: w}
	var head []string
	switch ly.kind {
	case layerHelp:
		if m.isVNext() {
			m.vnextHelpBody(d)
		} else {
			m.helpBody(d)
		}
	case layerExplain:
		m.explainBody(d, ly)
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
		ly.follow = ly.kind == layerRoom && delta == jumpAll
		return nil
	}
	if cmd, ok := m.globalKey(ks); ok {
		return cmd
	}
	if m.isVNext() && ly.kind != layerArtifact && ly.kind != layerDiff && ly.kind != layerHelp {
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
	if rm, ok := ly.subject.(BoardRoomItem); ok { // 不允许的操作由表单入口说明原因
		switch ks {
		case "m":
			return m.openRoomSpeakForm(rm)
		case "p":
			return m.openPromoteRoomForm(rm)
		case "n":
			return m.openRoomForm()
		}
	}
	if !slices.ContainsFunc(m.readerActions(ly), func(a keyAction) bool { return a.key == ks }) {
		return nil
	}
	switch ly.subject.(type) {
	case BoardForumPostItem:
		return m.openForumPostForm()
	case BoardTaskItem:
		if ks == "n" {
			return m.openTaskForm()
		}
	}
	return m.actionKey(ks, ly.subject)
}

func (m *BoardTUIModel) explainBody(d *docBuilder, ly *overlayLayer) {
	res := ly.explain
	switch {
	case res == nil:
		d.lines = append(d.lines, d.t.muted.Render("正在分析它为什么停住…"))
	case res.err != nil:
		d.callout(toneDanger, "查询失败", res.err.Error())
	default:
		if res.verdict != "" {
			d.callout(toneWarn, res.verdict, res.reason)
		}
		d.section("判断依据", "")
		d.kv(res.kvs...)
	}
}

func (m *BoardTUIModel) helpBody(d *docBuilder) {
	groups := []struct {
		title string
		keys  [][2]string
	}{
		{"最常用", [][2]string{
			{"Space Ctrl+K", "打开操作菜单：不用记快捷键，输入中文或拼音首字母就能找到"},
			{"Enter", "深入：进入蜂群、放大详情、进会议室"},
			{"Esc", "返回上一层"},
			{"Tab Shift+Tab", "在左栏、中间、右栏之间切换；悬浮卡里切换左右两栏"},
			{"← → h l", "在当前这一块里切标签，或折叠展开项目"},
			{"↑ ↓ j k", "选条目；右栏里是滚动"},
			{"PgUp PgDn", "翻页；Home / End 跳到开头和结尾"},
		}},
		{"全局入口", [][2]string{
			{"M", "全局总览图：所有节点、项目、蜂群和成员，Enter 直接跳过去"},
			{"F", "广场论坛：看帖、搜索、发帖"},
			{"I", "待审批中心：需要你确认的事"},
			{"N", "新建项目 / 发起蜂群"},
			{"o w", "打开网页控制台；选中审批卡时 o 打开签字页"},
		}},
		{"蜂群", [][2]string{
			{"1 2 3 4", "成员 / 聊天 / 审批与任务 / 讨论室"},
			{"[ ]", "切到上一个 / 下一个工作区"},
			{"g", "在成员页打开本群协作星图"},
			{"m", "发消息；选中讨论室时是发言"},
			{"n", "添加成员；在审批与任务页新建任务，在讨论室页新建讨论室"},
			{"X U", "紧急停止整个蜂群 / 解除停止"},
		}},
		{"成员", [][2]string{
			{"s", "发指令：补充要求或纠正方向"},
			{"e", "查卡顿原因"},
			{"c R x", "停本轮 / 重启 / 终止（终止要输入确认）"},
			{"f", "跳到该成员所在的终端"},
		}},
		{"审批、任务与讨论室", [][2]string{
			{"a d", "同意 / 拒绝；高敏卡片只能到浏览器签字"},
			{"t", "改任务状态"},
			{"p", "把讨论室结论沉淀到论坛"},
			{", .", "聊天里切换频道"},
			{"/", "筛选当前列表；论坛里按 Enter 做全文搜索"},
			{"r ? q", "刷新 / 本帮助 / 退出"},
		}},
	}
	const keyW = 15
	for _, g := range groups {
		d.section(g.title, "")
		for _, k := range g.keys {
			for i, ln := range wrapDisplayWidth(k[1], max(8, d.w-keyW)) {
				key := ""
				if i == 0 {
					key = k[0]
				}
				d.lines = append(d.lines, d.t.strong(toneInfo).Render(padDisplayWidth(key, keyW))+ln)
			}
		}
	}
	d.section("鼠标", "")
	for _, tip := range []string{
		"看得见的按钮、标签、条目都能点",
		"再点一次已选中的条目，等于按 Enter",
		"点悬浮卡外面的暗处，返回上一层",
		"滚轮只滚动指针所在的那一块",
	} {
		d.text(tip, d.t.text)
	}
}
