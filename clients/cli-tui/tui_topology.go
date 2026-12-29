package clitui

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"charm.land/lipgloss/v2"
)

// 本文件绘制两张关系图：全局总览图（中枢 → 节点 → 项目 → 蜂群 → 成员，及节点能力矩阵）与本群协作星图。

// topoHub 是全局拓扑树的根对象。
type topoHub struct{}

// topoItem 是图中光标可停留的单个对象；同一蜂群可同时出现在多个节点下，因此 key 含上级路径。
type topoItem struct {
	key     string
	subject any
}

type topoSwarm struct {
	swarm  BoardSwarmItem
	agents []BoardAgentItem
}

type topoProject struct {
	project BoardProjectItem
	swarms  []topoSwarm
}

type topoNode struct {
	node       BoardNodeItem
	registered bool
	projects   []topoProject
}

func (m *BoardTUIModel) hubAuthority() string {
	for _, sw := range m.Snapshot.Swarms {
		if sw.AuthorityID != "" {
			return sw.AuthorityID
		}
	}
	return firstNonEmpty(m.cfg.Global.Issuer, "local")
}

// ---------- 全局拓扑树：数据 ----------

// mapTree 将快照归并为 节点 → 项目 → 蜂群 → 成员；unhosted 为没有任何节点承载的项目与蜂群。
// 成员引用了未登记节点时以占位节点呈现；没有绑定节点的成员随其蜂群归入未托管区，避免从图上消失。
func (m *BoardTUIModel) mapTree() (nodes []topoNode, unhosted []topoProject) {
	q := strings.ToLower(m.lists[listMap].filter)
	all := make([]topoNode, 0, len(m.Snapshot.Nodes))
	for _, nd := range m.Snapshot.Nodes {
		all = append(all, topoNode{node: nd, registered: true})
	}
	for _, ag := range m.Snapshot.Agents {
		if ag.NodeID != "" && !slices.ContainsFunc(all, func(n topoNode) bool { return n.node.NodeID == ag.NodeID }) {
			all = append(all, topoNode{node: BoardNodeItem{NodeID: ag.NodeID}})
		}
	}
	hosted := map[string]bool{}
	for _, n := range all {
		on := slices.Clone(n.node.LocalSwarms)
		for _, ag := range m.Snapshot.Agents {
			if ag.NodeID == n.node.NodeID {
				on = append(on, ag.SwarmID)
			}
		}
		for _, id := range on {
			hosted[id] = true
		}
		hit := nodeMatches(n.node, q)
		n.projects = m.mapProjects(q, hit, func(sw BoardSwarmItem) bool { return slices.Contains(on, sw.SwarmID) },
			func(ag BoardAgentItem) bool { return ag.NodeID == n.node.NodeID })
		if hit || len(n.projects) > 0 {
			nodes = append(nodes, n)
		}
	}
	loose := func(ag BoardAgentItem) bool { return ag.NodeID == "" }
	unhosted = m.mapProjects(q, false, func(sw BoardSwarmItem) bool {
		return !hosted[sw.SwarmID] || len(m.agentsWhere(func(ag BoardAgentItem) bool { return ag.SwarmID == sw.SwarmID && loose(ag) })) > 0
	}, loose)
	for _, p := range m.Snapshot.Projects { // 还没有任何蜂群的项目同样归入未托管区
		if p.ActiveSwarms+p.ArchivedSwarms == 0 && matches(q, p.Name, p.ProjectID) {
			unhosted = append(unhosted, topoProject{project: p})
		}
	}
	return nodes, unhosted
}

// mapProjects 按项目归并满足 here 的蜂群及其成员。上级命中筛选词时保留全部下级；
// 已结束蜂群的成员只在筛选时列出，避免历史成员淹没活跃的部分。
func (m *BoardTUIModel) mapProjects(q string, hit bool, here func(BoardSwarmItem) bool, member func(BoardAgentItem) bool) []topoProject {
	var out []topoProject
	for _, p := range m.Snapshot.Projects {
		projectHit := hit || matches(q, p.Name, p.ProjectID)
		group := topoProject{project: p}
		active, ended := m.projectSwarms(p.ProjectID)
		for i, sw := range slices.Concat(active, ended) {
			if !here(sw) {
				continue
			}
			swarmHit := projectHit || matches(q, sw.SwarmID, sw.Title)
			entry := topoSwarm{swarm: sw}
			if i < len(active) || q != "" {
				entry.agents = m.agentsWhere(func(ag BoardAgentItem) bool {
					return ag.SwarmID == sw.SwarmID && member(ag) && (swarmHit || agentMatches(ag, q))
				})
			}
			if swarmHit || len(entry.agents) > 0 {
				group.swarms = append(group.swarms, entry)
			}
		}
		if len(group.swarms) > 0 {
			out = append(out, group)
		}
	}
	return out
}

// mapItems 按绘制顺序列出可选对象，下标与 mapDoc 中的区域一一对应。
func (m *BoardTUIModel) mapItems() []topoItem {
	nodes, unhosted := m.mapTree()
	if len(nodes)+len(unhosted) == 0 {
		return nil
	}
	out := []topoItem{{"hub", topoHub{}}}
	add := func(parent string, projects []topoProject) {
		for _, p := range projects {
			key := parent + "/" + subjectKey(p.project)
			out = append(out, topoItem{key, p.project})
			for _, s := range p.swarms {
				out = append(out, topoItem{key + "/" + subjectKey(s.swarm), s.swarm})
				for _, ag := range s.agents {
					out = append(out, topoItem{subjectKey(ag), ag})
				}
			}
		}
	}
	for _, n := range nodes {
		key := subjectKey(n.node)
		out = append(out, topoItem{key, n.node})
		add(key, n.projects)
	}
	add("unhosted", unhosted)
	return out
}

// ---------- 全局拓扑树：绘制 ----------

// cardStyles 返回图中卡片的边框与标题样式：选中卡片以主色描边。
func (m *BoardTUIModel) cardStyles(state rowState) (border, title lipgloss.Style) {
	t := m.theme
	switch state {
	case rowActive:
		return t.fg(toneAccent), t.tones[toneAccent].solid
	case rowSelected:
		return t.fg(toneAccent), t.strong(toneAccent)
	default:
		return t.inactiveBorder, t.bold
	}
}

// mapPainter 依次绘制可选对象，自动分配与 mapItems 一致的下标。
type mapPainter struct {
	m     *BoardTUIModel
	doc   *listDoc
	index int
}

func (p *mapPainter) next() (int, rowState) {
	i := p.index
	p.index++
	return i, p.m.rowState(listMap, i)
}

func (m *BoardTUIModel) mapDoc(w int) *listDoc {
	t, s := m.theme, m.Snapshot.Summary
	p := &mapPainter{m: m, doc: &listDoc{}}
	nodes, unhosted := m.mapTree()

	i, state := p.next()
	border, titleSt := m.cardStyles(state)
	hubW := min(w, 56)
	p.doc.add(i,
		buildBorderLine("╭", "─", "╮", tuiIconSwarm+" 中枢 Hub · "+m.hubAuthority(), "", hubW-2, border, titleSt, t.muted),
		border.Render("│")+t.renderRow([]span{
			{fmt.Sprintf("节点 %d/%d 在线", s.NodesOnline, len(m.Snapshot.Nodes)), t.strong(toneOK)},
			{fmt.Sprintf(" · 项目 %d · 蜂群 %d · 成员 %d", len(m.Snapshot.Projects), s.SwarmsTotal, len(m.Snapshot.Agents)), t.muted},
		}, hubW-2, rowPlain)+border.Render("│"),
		border.Render("╰─")+t.fg(toneAccent).Render("┬")+border.Render(strings.Repeat("─", hubW-4)+"╯"),
	)

	arrow := "──▶ "
	if w < 50 {
		arrow = "─▶ "
	}
	trunkW := 3 + displayWidth(arrow)
	for n, nd := range nodes {
		last := n == len(nodes)-1 && len(unhosted) == 0
		p.doc.note(t.fg(toneAccent).Render("  │"))
		p.node(nd, w-trunkW, func(first bool) string {
			switch {
			case first && last:
				return t.fg(toneAccent).Render("  ╰" + arrow)
			case first:
				return t.fg(toneAccent).Render("  ├" + arrow)
			case last:
				return strings.Repeat(" ", trunkW)
			default:
				return t.fg(toneAccent).Render("  │") + strings.Repeat(" ", trunkW-3)
			}
		})
	}
	if len(unhosted) > 0 {
		p.doc.note(t.fg(toneAccent).Render("  │"),
			t.fg(toneAccent).Render("  ╰"+arrow)+t.sectionLine("未托管区", "还没有节点在运行它们", toneNeutral, w-trunkW))
		p.projects(unhosted, w-trunkW, func(row string) string { return strings.Repeat(" ", trunkW) + row })
	}
	return p.doc
}

// node 绘制单个节点卡片：标题与链路、主机与 Harness，以及其上运行的项目。
func (p *mapPainter) node(n topoNode, boxW int, trunk func(first bool) string) {
	if p.m.isVNext() {
		p.vnextNode(n, boxW, trunk)
		return
	}
	t, nd, innerW := p.m.theme, n.node, boxW-2
	i, state := p.next()
	border, titleSt := p.m.cardStyles(state)
	frame := func(row string) string { return trunk(false) + border.Render("│") + row + border.Render("│") }

	st, link, linkSt := nodeStatusView(nd), "离线", t.muted
	switch {
	case !n.registered:
		link = "未登记"
	case nd.Online:
		link, linkSt = nodeLink(nd), t.strong(toneOK)
	}
	agents := len(p.m.agentsWhere(func(ag BoardAgentItem) bool { return ag.NodeID == nd.NodeID && !isAgentInactiveState(ag.State) }))
	meta := []string{fmt.Sprintf("在线成员 %d", agents)}
	for _, part := range []string{nd.Hostname, strings.Trim(nd.OS+"/"+nd.Arch, "/")} {
		if part != "" {
			meta = append(meta, part)
		}
	}
	if nd.DirectLatencyMs > 0 && nd.RelayRegion != "" {
		meta = append(meta, "中继 "+nd.RelayRegion)
	}
	head := []string{
		trunk(true) + buildBorderLine("╭", "─", "╮", st.glyph+" "+nd.NodeID, link, innerW, border, titleSt, linkSt),
		frame(t.renderRow([]span{{strings.Join(meta, " · "), t.muted}}, innerW, rowPlain)),
	}
	if len(nd.Harnesses) > 0 {
		var pills []span
		for _, h := range nd.Harnesses {
			pills = append(pills, span{" " + h + " ", t.tones[toneInfo].soft}, span{" ", t.text})
		}
		head = append(head, frame(t.renderRow(pills, innerW, rowPlain)))
	}
	p.doc.add(i, head...)
	p.projects(n.projects, innerW, frame)
	p.doc.note(trunk(false) + border.Render("╰"+strings.Repeat("─", innerW)+"╯"))
}

func (p *mapPainter) projects(projects []topoProject, w int, frame func(string) string) {
	t := p.m.theme
	for _, pr := range projects {
		i, state := p.next()
		var tags []span
		if pr.project.CWDMatched {
			tags = []span{{" [当前]", t.strong(toneOK)}}
		}
		p.doc.add(i, frame(t.labelRow([]span{{"■ ", t.fg(toneAccent)}}, span{pr.project.Name, t.strong(toneAccent)}, tags, nil, w, state)))
		if len(pr.swarms) == 0 {
			p.doc.note(frame(t.renderRow([]span{{"  还没有蜂群", t.subtle}}, w, rowPlain)))
		}
		for _, s := range pr.swarms {
			p.swarm(s, w, frame)
		}
	}
}

func (p *mapPainter) swarm(s topoSwarm, w int, frame func(string) string) {
	t := p.m.theme
	i, state := p.next()
	ended := swarmEnded(s.swarm, p.m.Snapshot.Agents)
	st, nameSt := swarmStatusView(s.swarm, ended), t.strong(toneMauve)
	if ended {
		nameSt = t.muted
	}
	tags := []span{{" · " + st.label, t.fg(st.tone)}}
	if s.swarm.Title != "" {
		tags = append([]span{{" " + shortSwarmID(s.swarm.SwarmID), t.subtle}}, tags...)
	}
	if spansWidth(tags) > w/2 { // 窄卡片优先保住蜂群名称
		tags = tags[len(tags)-1:]
	}
	p.doc.add(i, frame(t.labelRow([]span{{"  " + tuiIconSwarm + " ", nameSt}}, span{swarmLabel(s.swarm), nameSt}, tags, alertBadge(t, s.swarm.PendingCards), w, state)))
	for a, ag := range s.agents {
		branch := "├─ "
		if a == len(s.agents)-1 {
			branch = "╰─ "
		}
		i, state := p.next()
		st := agentStatusView(ag.State)
		p.doc.add(i, frame(t.renderRow(append([]span{
			{"    " + branch, t.subtle}, {st.glyph + " ", t.strong(st.tone)},
			cell(ag.Name, clampInt(w/3, 8, 24), t.text), {harnessModel(ag), t.muted},
		}, alertBadge(t, ag.PendingCards)...), w, state)))
	}
}

// nodeLink 概括在线节点的链路质量：直连延迟优先，其次中继区域。
func nodeLink(nd BoardNodeItem) string {
	switch {
	case nd.DirectLatencyMs > 0:
		return fmt.Sprintf("直连 %dms", nd.DirectLatencyMs)
	case nd.RelayRegion != "":
		return "中继 " + nd.RelayRegion
	default:
		return "在线"
	}
}

// ---------- 节点能力矩阵 ----------

func (m *BoardTUIModel) nodesDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		nd := it.(BoardNodeItem)
		st := nodeStatusView(nd)
		var link []string
		if nd.DirectLatencyMs > 0 {
			link = append(link, fmt.Sprintf("%dms", nd.DirectLatencyMs))
		}
		if nd.RelayRegion != "" {
			link = append(link, nd.RelayRegion)
		}
		if !nd.Online || len(link) == 0 {
			link = []string{"-"}
		}
		trust := "否"
		if nd.LocalTrustOnly {
			trust = "是"
		}
		swarms := map[string]bool{}
		for _, id := range nd.LocalSwarms {
			swarms[id] = true
		}
		for _, ag := range m.Snapshot.Agents {
			if ag.NodeID == nd.NodeID {
				swarms[ag.SwarmID] = true
			}
		}
		rows[i] = []span{
			{st.String(), t.strong(st.tone)}, {nd.NodeID, t.bold}, {nd.Hostname, t.text}, {strings.Trim(nd.OS+"/"+nd.Arch, "/"), t.muted},
			{strings.Join(link, " / "), t.fg(toneInfo)}, {strings.Join(nd.Harnesses, " "), t.fg(toneMauve)}, {fmt.Sprint(len(swarms)), t.text}, {trust, t.muted},
		}
	}
	return m.tableDoc(listNodes, []column{
		{"状态", 6, 6, 0}, {"节点", 8, 20, 1}, {"主机名", 6, 16, 4}, {"系统/架构", 9, 14, 5},
		{"延迟/区域", 9, 22, 3}, {"可用 Harness", 12, 48, 2}, {"蜂群", 4, 4, 6}, {"仅本机信任", 10, 10, 7},
	}, rows, -1, w)
}

// ---------- 本群协作星图 ----------

// starMembers 拆分当前群的协作中心与其余成员；没有协调者时以蜂群本身为中心。
func (m *BoardTUIModel) starMembers() (center any, workers []BoardAgentItem) {
	q := strings.ToLower(m.lists[listStar].filter)
	for _, ag := range m.swarmAgents() {
		if center == nil && ag.Role == "coordinator" {
			center = ag
			continue
		}
		if agentMatches(ag, q) {
			workers = append(workers, ag)
		}
	}
	if sw, ok := m.currentSwarm(); center == nil && ok {
		center = sw
	}
	return center, workers
}

func (m *BoardTUIModel) starItems() []topoItem {
	center, workers := m.starMembers()
	if center == nil {
		return nil
	}
	out := []topoItem{{subjectKey(center), center}}
	for _, ag := range workers {
		out = append(out, topoItem{subjectKey(ag), ag})
	}
	return out
}

type mentionEdge struct {
	from, to string
	count    int
}

// mentionEdges 统计快照内消息的「发送者 → 被 @ 成员」次数，按活跃度降序。
func (m *BoardTUIModel) mentionEdges() []mentionEdge {
	counts := map[[2]string]int{}
	for _, msg := range m.swarmMessages() {
		from := m.displayName(msg.From)
		for _, id := range msg.Mentions {
			if to := m.displayName(id); to != from {
				counts[[2]string{from, to}]++
			}
		}
	}
	edges := make([]mentionEdge, 0, len(counts))
	for k, n := range counts {
		edges = append(edges, mentionEdge{k[0], k[1], n})
	}
	slices.SortFunc(edges, func(a, b mentionEdge) int {
		return cmp.Or(b.count-a.count, strings.Compare(a.from, b.from), strings.Compare(a.to, b.to))
	})
	return edges
}

const (
	starTrunkX = 2
	starCardX  = 4
	starCardH  = 5
)

func (m *BoardTUIModel) starDoc(w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	center, workers := m.starMembers()
	line := t.fg(toneAccent)

	// 中心卡片：协调者或蜂群本身
	centerW := min(w, 56)
	card := m.memberCard(center, centerW, m.rowState(listStar, 0), 0)
	if len(workers) > 0 {
		border, _ := m.cardStyles(m.rowState(listStar, 0))
		card[starCardH-1] = border.Render("╰─") + line.Render("┬") + border.Render(strings.Repeat("─", centerW-4)+"╯")
	}
	doc.add(0, card...)

	// 成员卡片按列宽自适应分行，主干沿左侧下行，每行以一条总线连接到各卡片顶部
	avail := w - starCardX
	cols := clampInt(avail/27, 1, max(1, min(4, len(workers))))
	cardW := min(40, (avail-(cols-1))/cols)
	for start := 0; start < len(workers); start += cols {
		row := workers[start:min(start+cols, len(workers))]
		last := start+cols >= len(workers)

		bus := []rune(strings.Repeat(" ", starTrunkX) + "├" + strings.Repeat("─", (len(row)-1)*(cardW+1)+starCardX-starTrunkX-1+cardW/2) + "╮")
		if last {
			bus[starTrunkX] = '╰'
		}
		for c := 0; c < len(row)-1; c++ {
			bus[starCardX+c*(cardW+1)+cardW/2] = '┬'
		}
		doc.note(line.Render(string(bus)))

		lead := strings.Repeat(" ", starCardX)
		if !last {
			lead = strings.Repeat(" ", starTrunkX) + line.Render("│") + strings.Repeat(" ", starCardX-starTrunkX-1)
		}
		blocks := make([]string, len(row))
		top := len(doc.lines)
		for c, ag := range row {
			i := 1 + start + c
			blocks[c] = strings.Join(m.memberCard(ag, cardW, m.rowState(listStar, i), cardW/2), "\n")
			doc.regions = append(doc.regions, hitRect{uiRect{starCardX + c*(cardW+1), top, cardW, starCardH}, i})
		}
		for _, ln := range strings.Split(joinColumns(1, blocks...), "\n") {
			doc.note(lead + ln)
		}
	}

	doc.note("", t.sectionLine("谁在找谁", fmt.Sprintf("近 %d 条消息的 @ 统计", len(m.swarmMessages())), toneMauve, w))
	edges := m.mentionEdges()
	if len(edges) == 0 {
		doc.note(t.muted.Render("  最近的消息里没有成员互相 @"))
	}
	nameW := 0
	for _, e := range edges {
		nameW = max(nameW, displayWidth(e.from))
	}
	nameW = min(nameW, max(8, w/2-8))
	for _, e := range edges {
		doc.note(t.renderRow([]span{
			{" " + padDisplayWidth(e.from, nameW), t.speaker(e.from)},
			{fmt.Sprintf(" ──(%d)──▶ ", e.count), t.strong(toneAccent)},
			{e.to, t.speaker(e.to)},
		}, w, rowPlain))
	}
	return doc
}

// memberCard 渲染 5 行高的星图卡片；joint > 0 时在上边框该列绘制接入点。
func (m *BoardTUIModel) memberCard(subject any, w int, state rowState, joint int) []string {
	if m.isVNext() {
		return m.vnextMemberCard(subject, w, state, joint)
	}
	t, innerW := m.theme, w-2
	border, _ := m.cardStyles(state)
	var st statusView
	var name, line2 string
	var line3 span
	switch s := subject.(type) {
	case BoardAgentItem:
		st, name = agentStatusView(s.State), s.Name
		line2 = firstNonEmpty(labelOf(roleLabels, s.Role), "-") + " · " + harnessModel(s)
		line3 = span{"在 " + firstNonEmpty(s.NodeID, "未绑定节点"), t.subtle}
		if s.State == "BLOCKED" {
			line3 = span{tuiIconBlocked + " " + firstNonEmpty(s.BlockedReason, labelOf(blockedLabels, s.BlockedKind)), t.strong(toneDanger)}
			if state == rowPlain {
				border = t.fg(toneDanger)
			}
		}
	case BoardSwarmItem:
		st, name = statusView{tuiIconSwarm, "蜂群", toneMauve}, swarmLabel(s)
		line2 = s.SwarmID
		line3 = span{"还没有协调者", t.subtle}
	}
	top := border.Render("╭" + strings.Repeat("─", innerW) + "╮")
	if joint > 0 {
		top = border.Render("╭"+strings.Repeat("─", joint-1)) + t.fg(toneAccent).Render("┴") + border.Render(strings.Repeat("─", innerW-joint)+"╮")
	}
	edge := border.Render("│")
	nameRoom := innerW - 1 - displayWidth(st.String()) - 1
	return []string{
		top,
		edge + t.renderRow([]span{{padDisplayWidth(name, nameRoom), t.bold}, {st.String(), t.strong(st.tone)}}, innerW, state) + edge,
		edge + t.renderRow([]span{{line2, t.muted}}, innerW, rowPlain) + edge,
		edge + t.renderRow([]span{{oneLine(line3.text), line3.st}}, innerW, rowPlain) + edge,
		border.Render("╰" + strings.Repeat("─", innerW) + "╯"),
	}
}
