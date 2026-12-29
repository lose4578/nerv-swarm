package clitui

import (
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件负责 Z=0 的「项目 → 蜂群」组织方式：左栏可折叠项目树、默认落地策略与项目主页。
// 树光标即工作区：停在蜂群上展示该群四视图，停在项目或「已结束」分组上展示项目主页。

type treeKind int

const (
	treeProject treeKind = iota
	treeSwarm
	treeEnded // 项目末尾的「已结束」收纳组
)

// treeRow 是项目树的一行可见内容。
type treeRow struct {
	kind    treeKind
	project BoardProjectItem
	swarm   BoardSwarmItem
	ended   bool // 蜂群属于「已结束」分组
}

func projectKey(id string) string { return "proj:" + id }
func endedKey(id string) string   { return "ended:" + id }
func swarmKey(id string) string   { return "swarm:" + id }

func (r treeRow) key() string {
	switch r.kind {
	case treeSwarm:
		return swarmKey(r.swarm.SwarmID)
	case treeEnded:
		return endedKey(r.project.ProjectID)
	default:
		return projectKey(r.project.ProjectID)
	}
}

// parentKey 返回上级行：已结束蜂群归「已结束」分组，其余归项目行。
func (r treeRow) parentKey() string {
	if r.kind == treeSwarm && r.ended {
		return endedKey(r.project.ProjectID)
	}
	return projectKey(r.project.ProjectID)
}

// projectSwarms 将项目名下蜂群拆分为活跃与已结束两组，组内保持快照顺序。
func (m *BoardTUIModel) projectSwarms(projectID string) (active, ended []BoardSwarmItem) {
	for _, sw := range m.Snapshot.Swarms {
		switch {
		case sw.ProjectID != projectID:
		case swarmEnded(sw, m.Snapshot.Agents):
			ended = append(ended, sw)
		default:
			active = append(active, sw)
		}
	}
	return active, ended
}

// isOpen 返回树节点是否展开：用户手动折叠优先，未操作过时仅当前目录项目默认展开。
func (m *BoardTUIModel) isOpen(r treeRow) bool {
	if open, touched := m.treeOpen[r.key()]; touched {
		return open
	}
	return r.kind == treeProject && r.project.CWDMatched
}

func (m *BoardTUIModel) treeRows() []treeRow {
	var rows []treeRow
	for _, p := range m.Snapshot.Projects {
		head := treeRow{kind: treeProject, project: p}
		rows = append(rows, head)
		if !m.isOpen(head) {
			continue
		}
		active, ended := m.projectSwarms(p.ProjectID)
		for _, sw := range active {
			rows = append(rows, treeRow{kind: treeSwarm, project: p, swarm: sw})
		}
		if len(ended) == 0 {
			continue
		}
		group := treeRow{kind: treeEnded, project: p}
		rows = append(rows, group)
		if !m.isOpen(group) {
			continue
		}
		for _, sw := range ended {
			rows = append(rows, treeRow{kind: treeSwarm, project: p, swarm: sw, ended: true})
		}
	}
	return rows
}

// currentRow 返回当前选中行；快照尚未到达或所选蜂群还未出现在快照中时第二个返回值为 false。
func (m *BoardTUIModel) currentRow() (treeRow, bool) {
	rows := m.treeRows()
	i := slices.IndexFunc(rows, func(r treeRow) bool { return r.key() == m.treeKey })
	if i < 0 {
		return treeRow{}, false
	}
	return rows[i], true
}

// ---------- 选中与默认落地 ----------

// revealSwarm 展开目标蜂群的全部上级，使其在树中可见；蜂群不在快照中时返回 false。
func (m *BoardTUIModel) revealSwarm(swarmID string) bool {
	i := slices.IndexFunc(m.Snapshot.Swarms, func(sw BoardSwarmItem) bool { return sw.SwarmID == swarmID })
	if i < 0 {
		return false
	}
	sw := m.Snapshot.Swarms[i]
	m.treeOpen[projectKey(sw.ProjectID)] = true
	if swarmEnded(sw, m.Snapshot.Agents) {
		m.treeOpen[endedKey(sw.ProjectID)] = true
	}
	return true
}

// landTree 决定首次拿到快照时的落点：当前目录项目的首个活跃蜂群 → 当前目录项目行 →
// 首个有活跃蜂群的项目 → 首个项目行。绝不落在已结束的旧群上。
func (m *BoardTUIModel) landTree() {
	projects := m.Snapshot.Projects
	if len(projects) == 0 {
		m.treeKey, m.SelectedSwarm = "", ""
		return
	}
	// 项目已按「当前目录 → 有活跃蜂群 → 名称」排序，首个项目即落点所在项目
	home := projects[0]
	m.treeOpen[projectKey(home.ProjectID)] = true
	if active, _ := m.projectSwarms(home.ProjectID); len(active) > 0 {
		m.treeKey, m.SelectedSwarm = swarmKey(active[0].SwarmID), active[0].SwarmID
		return
	}
	m.treeKey, m.SelectedSwarm = projectKey(home.ProjectID), ""
}

// syncTree 在新快照到达后校准选中行：首次执行默认落地；所选蜂群转为已结束时展开其分组保持可见。
func (m *BoardTUIModel) syncTree() {
	if !m.landed {
		m.landed = true
		if m.SelectedSwarm != "" && !m.revealSwarm(m.SelectedSwarm) {
			_ = m.showToast(toastWarn, "找不到指定的蜂群 "+m.SelectedSwarm+"，已切换到默认工作区")
			m.SelectedSwarm = ""
		}
		if m.SelectedSwarm == "" {
			m.landTree()
		} else {
			m.treeKey = swarmKey(m.SelectedSwarm)
		}
	}
	if m.SelectedSwarm != "" {
		m.revealSwarm(m.SelectedSwarm)
	}
	if _, ok := m.currentRow(); !ok {
		m.landTree() // 所选项目或蜂群已被移除
	}
	m.syncTreeCursor()
}

func (m *BoardTUIModel) syncTreeCursor() {
	rows := m.treeRows()
	m.lists[listTree].cursor = max(0, slices.IndexFunc(rows, func(r treeRow) bool { return r.key() == m.treeKey }))
}

// openRow 选中树中一行并切换工作区。
func (m *BoardTUIModel) openRow(r treeRow) tea.Cmd {
	m.treeKey = r.key()
	m.syncTreeCursor()
	m.detailScroll = 0
	m.lists[listProject] = listState{}
	if r.swarm.SwarmID == m.SelectedSwarm {
		return nil
	}
	m.SelectedSwarm = r.swarm.SwarmID
	m.resetSwarmViews()
	if m.onSwarmChanged != nil {
		scope := ""
		if m.SelectedSwarm != "" {
			scope = boardScopeForSnapshotSwarm(m.Snapshot, m.SelectedSwarm, m.cfg.Global.Issuer)
		}
		m.onSwarmChanged(m.SelectedSwarm, scope)
	}
	return m.triggerRefresh(true)
}

// openKey 展开并选中指定身份的树行（穿透跳转、外部联动与创建完成后的定位共用）。
func (m *BoardTUIModel) openKey(key string) tea.Cmd {
	if id, ok := strings.CutPrefix(key, "swarm:"); ok {
		m.revealSwarm(id)
	}
	rows := m.treeRows()
	i := slices.IndexFunc(rows, func(r treeRow) bool { return r.key() == key })
	if i < 0 {
		return nil
	}
	return m.openRow(rows[i])
}

func (m *BoardTUIModel) moveTree(delta int) tea.Cmd {
	rows := m.treeRows()
	if len(rows) == 0 {
		return nil
	}
	return m.openRow(rows[clampInt(m.lists[listTree].cursor+delta, 0, len(rows)-1)])
}

// foldTree 处理左栏的 ←：折叠当前分支；已折叠的分组与蜂群行则回到上级行。
func (m *BoardTUIModel) foldTree() tea.Cmd {
	row, ok := m.currentRow()
	switch {
	case !ok:
		return nil
	case row.kind != treeSwarm && m.isOpen(row):
		m.treeOpen[row.key()] = false
		return nil
	case row.kind == treeProject:
		return nil
	default:
		return m.openKey(row.parentKey())
	}
}

// unfoldTree 处理左栏的 →：展开当前分支；已展开则进入其首个下级行。
func (m *BoardTUIModel) unfoldTree() tea.Cmd {
	row, ok := m.currentRow()
	if !ok || row.kind == treeSwarm {
		return nil
	}
	if !m.isOpen(row) {
		m.treeOpen[row.key()] = true
		return nil
	}
	rows := m.treeRows()
	if next := m.lists[listTree].cursor + 1; next < len(rows) && rows[next].parentKey() == row.key() && rows[next].kind != treeProject {
		return m.openRow(rows[next])
	}
	return nil
}

func (m *BoardTUIModel) toggleTree(row treeRow) { m.treeOpen[row.key()] = !m.isOpen(row) }

// workspaceStops 是 [ / ] 与窄屏切换条依次经过的工作区：全部活跃蜂群，以及没有活跃蜂群的项目主页。
func (m *BoardTUIModel) workspaceStops() []treeRow {
	var stops []treeRow
	for _, p := range m.Snapshot.Projects {
		active, _ := m.projectSwarms(p.ProjectID)
		if len(active) == 0 {
			stops = append(stops, treeRow{kind: treeProject, project: p})
		}
		for _, sw := range active {
			stops = append(stops, treeRow{kind: treeSwarm, project: p, swarm: sw})
		}
	}
	return stops
}

func (m *BoardTUIModel) cycleWorkspace(delta int) tea.Cmd {
	stops := m.workspaceStops()
	if len(stops) == 0 {
		return nil
	}
	i := slices.IndexFunc(stops, func(r treeRow) bool { return r.key() == m.treeKey })
	if i < 0 { // 停在项目行或已结束群上：先落到同项目的首个工作区
		row, _ := m.currentRow()
		i = max(0, slices.IndexFunc(stops, func(r treeRow) bool { return r.project.ProjectID == row.project.ProjectID }))
		delta = 0
	}
	return m.openKey(stops[(i+delta+len(stops))%len(stops)].key())
}

// currentProject 返回当前工作区所属项目。
func (m *BoardTUIModel) currentProject() (BoardProjectItem, bool) {
	row, ok := m.currentRow()
	return row.project, ok
}

// workspaceName 返回「项目 / 蜂群」形式的工作区名，用于主面板标题与悬浮卡面包屑。
func (m *BoardTUIModel) workspaceName() string {
	row, ok := m.currentRow()
	if !ok {
		return firstNonEmpty(m.SelectedSwarm, "工作台")
	}
	if row.kind == treeSwarm {
		return row.project.Name + " / " + swarmLabel(row.swarm)
	}
	return row.project.Name
}

// ---------- 左栏渲染 ----------

const (
	newWorkspaceEntry      = "+ [N] 新建项目 / 发起蜂群"
	vnextNewWorkspaceEntry = "+ [N] 发起新蜂群"
)

func (m *BoardTUIModel) renderSidebar(r uiRect) string {
	t, innerW := m.theme, r.w-2
	listH := r.h - 4 // 上下边框、分隔线与固定入口
	focused := m.focus == paneSidebar
	rows := m.treeRows()
	cursor := m.lists[listTree].cursor
	doc := &listDoc{}
	for i, row := range rows {
		doc.add(i, m.treeLine(row, innerW, rowStateOf(row.key() == m.treeKey, focused)))
	}
	if len(rows) == 0 {
		if m.isVNext() {
			doc.note(t.muted.Render(" 还没有蜂群"), t.muted.Render(" 按 N 发起第一个蜂群"))
		} else {
			doc.note(t.muted.Render(" 还没有项目"), t.muted.Render(" 按 N 创建第一个项目"))
		}
	}
	lines, hits, scroll := doc.window(&m.lists[listTree].scroll, cursor, uiRect{r.x + 1, r.y + 1, innerW, listH})
	m.sidebarHits = hits
	lines = append(lines, make([]string, listH-len(lines))...)
	entry := newWorkspaceEntry
	if m.isVNext() {
		entry = vnextNewWorkspaceEntry
	}
	lines = append(lines, t.inactiveBorder.Render(strings.Repeat("─", innerW)), " "+t.strong(toneAccent).Render(entry))
	m.actionHits = append(m.actionHits, keyHit{uiRect{r.x + 1, r.y + r.h - 2, innerW, 1}, "N"})
	return renderPanelBox(t, panelBoxOpts{
		title: "项目与蜂群", badge: fmt.Sprintf("%d 个项目", len(m.Snapshot.Projects)), lines: lines,
		width: r.w, height: r.h, focused: focused, scroll: scroll,
	})
}

func (m *BoardTUIModel) treeLine(r treeRow, w int, state rowState) string {
	t := m.theme
	fold := tuiIconFolded
	if r.kind != treeSwarm && m.isOpen(r) {
		fold = tuiIconOpened
	}
	switch r.kind {
	case treeEnded:
		return t.renderRow([]span{{"  " + fold + fmt.Sprintf(" 已结束 (%d)", r.project.ArchivedSwarms), t.muted}}, w, state)
	case treeSwarm:
		return m.swarmLine(r, w, state)
	}
	var tags []span
	if r.project.CWDMatched {
		tags = append(tags, span{" [当前]", t.strong(toneOK)})
	}
	badges := alertBadge(t, r.project.PendingCards)
	if n := r.project.ActiveSwarms; n > 0 {
		badges = append([]span{{fmt.Sprintf(" %d 群", n), t.muted}}, badges...)
	}
	return t.labelRow([]span{{fold + " ", t.fg(toneAccent)}}, span{r.project.Name, t.bold}, tags, badges, w, state)
}

func alertBadge(t tuiTheme, cards uint32) []span {
	if cards == 0 {
		return nil
	}
	return []span{{fmt.Sprintf(" %s%d", tuiIconBlocked, cards), t.strong(toneDanger)}}
}

// swarmLine 渲染「状态点 标题 短标识 …… 运行/在线 ▲待签」；同项目内标题重复时优先保住短标识以便区分。
func (m *BoardTUIModel) swarmLine(r treeRow, w int, state rowState) string {
	t, sw := m.theme, r.swarm
	st := swarmStatusView(sw, r.ended)
	lead := []span{{"  " + st.glyph + " ", t.fg(st.tone)}}
	var badges []span
	if live := sw.WorkingAgents + sw.WaitingAgents + sw.BlockedAgents; live > 0 {
		badges = append(badges, span{fmt.Sprintf(" %d/%d", sw.WorkingAgents, live), t.muted})
	} else if !r.ended {
		badges = append(badges, span{" 新群", t.fg(toneInfo)})
	}
	badges = append(badges, alertBadge(t, sw.PendingCards)...)

	nameSt := t.text
	if r.key() == m.treeKey {
		nameSt = t.strong(toneAccent)
	} else if r.ended {
		nameSt = t.muted
	}
	name := swarmLabel(sw)
	id := span{" " + shortSwarmID(sw.SwarmID), t.subtle}
	twins := 0
	for _, other := range m.Snapshot.Swarms {
		if other.ProjectID == sw.ProjectID && swarmLabel(other) == name {
			twins++
		}
	}
	room := w - 1 - spansWidth(lead) - spansWidth(badges)
	if sw.Title == "" || (twins < 2 && displayWidth(name)+displayWidth(id.text) > room) {
		id.text = ""
	}
	return t.labelRow(lead, span{name, nameSt}, []span{id}, badges, w, state)
}

func shortSwarmID(id string) string { return strings.TrimPrefix(id, "swarm_") }

func spansWidth(spans []span) int {
	w := 0
	for _, s := range spans {
		w += displayWidth(s.text)
	}
	return w
}

// labelRow 渲染「前缀 名称 附注 …… 徽标」：只截断名称，附注与右对齐徽标始终完整。
func (t tuiTheme) labelRow(lead []span, name span, tags, badges []span, w int, state rowState) string {
	room := max(1, w-1-spansWidth(lead)-spansWidth(tags)-spansWidth(badges))
	name.text = truncateDisplayWidth(sanitizeSingleLine(name.text), room)
	gap := span{strings.Repeat(" ", room-displayWidth(name.text)), t.text}
	return t.renderRow(slices.Concat(lead, []span{name}, tags, []span{gap}, badges), w, state)
}

// ---------- 项目主页 ----------

// homeSwarms 返回项目主页列出的蜂群：项目行列活跃群，「已结束」分组行列历史群。
func (m *BoardTUIModel) homeSwarms() []BoardSwarmItem {
	row, ok := m.currentRow()
	if !ok || row.kind == treeSwarm {
		return nil
	}
	active, ended := m.projectSwarms(row.project.ProjectID)
	if row.kind == treeEnded {
		return ended
	}
	return active
}

// projectHead 渲染项目主页固定在列表上方的概览。
func (m *BoardTUIModel) projectHead(w int) []string {
	row, _ := m.currentRow()
	p := row.project
	t := m.theme
	d := &docBuilder{t: t, w: w - 2}
	title := t.bold.Render(truncateDisplayWidth(oneLine(p.Name), max(4, w-16)))
	if p.CWDMatched {
		title += "  " + t.pill("[当前目录]", toneOK)
	}
	d.lines = append(d.lines, title)
	d.kv(kvPair{"负责人", firstNonEmpty(p.OwnerID, "未登记")})
	if len(p.RepoPaths) == 0 {
		d.kv(kvPair{"仓库", "未关联本地目录"})
	}
	const maxRepos = 3
	for i, path := range p.RepoPaths[:min(maxRepos, len(p.RepoPaths))] {
		label := ""
		if i == 0 {
			label = "仓库"
		}
		d.lines = append(d.lines, t.muted.Render(padDisplayWidth(label, kvLabelWidth))+t.text.Render(pathTail(sanitizeSingleLine(path), d.w-kvLabelWidth)))
	}
	if more := len(p.RepoPaths) - maxRepos; more > 0 {
		d.kv(kvPair{"", fmt.Sprintf("另有 %d 个目录，Enter 查看项目详情", more)})
	}
	if m.isVNext() {
		d.kv(kvPair{"项目活记忆", fmt.Sprintf("%d 条 · 按 F 查看活记忆", p.MemoryCount)})
	} else {
		d.kv(kvPair{"项目论坛", p.ForumScopeRef})
	}
	out := make([]string, 0, len(d.lines)+2)
	for _, ln := range d.lines {
		out = append(out, " "+ln)
	}
	section, tail := "活跃蜂群", fmt.Sprintf("%d 个 · 在线成员 %d", p.ActiveSwarms, p.LiveAgents)
	if row.kind == treeEnded {
		section, tail = "已结束的蜂群", fmt.Sprintf("%d 个 · 没有在线成员", p.ArchivedSwarms)
	}
	return append(out, "", t.sectionLine(section, tail, toneAccent, w))
}

// projectFoot 渲染项目主页底部的历史提示与引导按钮，并返回相对首行的点击区。
func (m *BoardTUIModel) projectFoot(w int) ([]string, []keyHit) {
	t := m.theme
	row, _ := m.currentRow()
	var out []string
	if n := row.project.ArchivedSwarms; n > 0 && row.kind == treeProject {
		out = append(out, t.muted.Render(truncateDisplayWidth(fmt.Sprintf(" 另有 %d 个已结束的蜂群，收在左栏「已结束」分组里", n), w)))
	}
	out = append(out, t.sectionLine("接下来可以", "", toneAccent, w))
	buttons := []keyAction{
		act("N", "在此项目发起新蜂群"), actEnter("展开蜂群"), act("M", "打开全局总览图"), act("F", "打开广场论坛"),
	}
	if m.isVNext() {
		buttons = []keyAction{
			act("N", "发起新蜂群"), actEnter("展开蜂群"), act("M", "打开全局总览图"), act("F", "查看活记忆"),
		}
	}
	lines, hits := flowButtons(buttons, w-2, func(a keyAction, _ int) string { return t.tones[toneAccent].soft.Render("[" + a.hint + "] " + a.label) })
	for i := range hits {
		hits[i].x++
		hits[i].y += len(out)
	}
	for _, ln := range lines {
		out = append(out, " "+ln)
	}
	return out, hits
}

// swarmCards 将蜂群排成两行式条目：标题与状态、人数与标识。
func (m *BoardTUIModel) swarmCards(items []any, w int, state func(int) rowState) *listDoc {
	t, doc := m.theme, &listDoc{}
	for i, it := range items {
		sw := it.(BoardSwarmItem)
		st := swarmStatusView(sw, swarmEnded(sw, m.Snapshot.Agents))
		badges := append([]span{{" " + st.label, t.fg(st.tone)}}, alertBadge(t, sw.PendingCards)...)
		doc.add(i,
			t.labelRow([]span{{st.glyph + " ", t.strong(st.tone)}}, span{swarmLabel(sw), t.bold}, nil, badges, w, state(i)),
			t.labelRow([]span{{"  ", t.text}}, span{swarmHeadcount(sw), t.muted}, nil, []span{{" " + sw.SwarmID, t.subtle}}, w, state(i)),
		)
	}
	return doc
}
