package clitui

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"charm.land/lipgloss/v2"
)

// topoHub 是拓扑图的根对象。
type topoHub struct{}

// topoItem 是拓扑光标可停留的单个对象；同一蜂群可挂载在多个节点下，因此 key 含父节点路径。
type topoItem struct {
	key     string
	subject any
}

type topoSwarm struct {
	swarm  BoardSwarmItem
	agents []BoardAgentItem
}

type topoNode struct {
	node       BoardNodeItem
	registered bool
	swarms     []topoSwarm
}

func (m *BoardTUIModel) hubAuthority() string {
	for _, sw := range m.Snapshot.Swarms {
		if sw.AuthorityID != "" {
			return sw.AuthorityID
		}
	}
	return firstNonEmpty(m.cfg.Global.Issuer, "local")
}

// topologyTree 将快照归并为 Hub → Node → Swarm → Agent 树；unhosted 为尚无任何节点承载的蜂群。
// Agent 引用了未登记节点时以占位节点呈现，避免其从图上消失。
func (m *BoardTUIModel) topologyTree() (nodes []topoNode, unhosted []BoardSwarmItem) {
	q := strings.ToLower(m.filters[tabTopology])
	swarms := make(map[string]BoardSwarmItem, len(m.Snapshot.Swarms))
	for _, sw := range m.Snapshot.Swarms {
		swarms[sw.SwarmID] = sw
	}
	for _, nd := range m.Snapshot.Nodes {
		nodes = append(nodes, topoNode{node: nd, registered: true})
	}
	for _, ag := range m.Snapshot.Agents {
		if !slices.ContainsFunc(nodes, func(n topoNode) bool { return n.node.NodeID == ag.NodeID }) {
			nodes = append(nodes, topoNode{node: BoardNodeItem{NodeID: ag.NodeID}})
		}
	}

	hosted := make(map[string]bool)
	kept := nodes[:0]
	for _, n := range nodes {
		attach := func(id string) *topoSwarm {
			if i := slices.IndexFunc(n.swarms, func(s topoSwarm) bool { return s.swarm.SwarmID == id }); i >= 0 {
				return &n.swarms[i]
			}
			sw, ok := swarms[id]
			if !ok {
				sw = BoardSwarmItem{SwarmID: id}
			}
			n.swarms = append(n.swarms, topoSwarm{swarm: sw})
			return &n.swarms[len(n.swarms)-1]
		}
		for _, ag := range m.Snapshot.Agents {
			if ag.NodeID != n.node.NodeID {
				continue
			}
			hosted[ag.SwarmID] = true
			if agentMatches(ag, q) || matches(q, ag.SwarmID, swarms[ag.SwarmID].Title) {
				s := attach(ag.SwarmID)
				s.agents = append(s.agents, ag)
			}
		}
		for _, id := range n.node.LocalSwarms {
			if sw, ok := swarms[id]; ok {
				hosted[id] = true
				if matches(q, id, sw.Title) {
					attach(id)
				}
			}
		}
		if len(n.swarms) > 0 || matches(q, n.node.NodeID, n.node.Hostname, strings.Join(n.node.Harnesses, " ")) {
			kept = append(kept, n)
		}
	}
	for _, sw := range m.Snapshot.Swarms {
		if !hosted[sw.SwarmID] && matches(q, sw.SwarmID, sw.Title) {
			unhosted = append(unhosted, sw)
		}
	}
	return kept, unhosted
}

// starMembers 拆分当前群的协作中心与其余成员；无 Coordinator 时以蜂群本身为中心。
func (m *BoardTUIModel) starMembers() (center any, workers []BoardAgentItem) {
	q := strings.ToLower(m.filters[tabTopology])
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

// topologyItems 按绘制顺序列出可选对象，下标与 topologyDoc 中的区域一一对应。
func (m *BoardTUIModel) topologyItems() []topoItem {
	var out []topoItem
	if m.topoStar {
		center, workers := m.starMembers()
		if center == nil {
			return nil
		}
		out = append(out, topoItem{subjectKey(center), center})
		for _, ag := range workers {
			out = append(out, topoItem{subjectKey(ag), ag})
		}
		return out
	}
	nodes, unhosted := m.topologyTree()
	if len(nodes)+len(unhosted) == 0 {
		return nil
	}
	out = append(out, topoItem{"hub", topoHub{}})
	for _, n := range nodes {
		nodeKey := subjectKey(n.node)
		out = append(out, topoItem{nodeKey, n.node})
		for _, s := range n.swarms {
			out = append(out, topoItem{nodeKey + "/" + subjectKey(s.swarm), s.swarm})
			for _, ag := range s.agents {
				out = append(out, topoItem{subjectKey(ag), ag})
			}
		}
	}
	for _, sw := range unhosted {
		out = append(out, topoItem{subjectKey(sw), sw})
	}
	return out
}

func (m *BoardTUIModel) topologyDoc(w int) *listDoc {
	if m.topoStar {
		return m.starDoc(w)
	}
	return m.globalDoc(w)
}

// cardStyles 返回拓扑卡片的边框与标题样式：选中卡片以主色描边。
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

// ---------- 全局拓扑 ----------

func (m *BoardTUIModel) globalDoc(w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	nodes, unhosted := m.topologyTree()
	index := 0
	next := func() (int, rowState) {
		i := index
		index++
		return i, m.rowState(i)
	}

	// Hub 中心节点
	i, state := next()
	border, titleSt := m.cardStyles(state)
	hubW := min(w, 52)
	s := m.Snapshot.Summary
	doc.add(i,
		buildBorderLine("╭", "─", "╮", tuiIconSwarm+" Hub · "+m.hubAuthority(), "", hubW-2, border, titleSt, t.muted),
		border.Render("│")+t.renderRow([]span{
			{fmt.Sprintf("节点 %d/%d 在线", s.NodesOnline, len(m.Snapshot.Nodes)), t.strong(toneOK)},
			{fmt.Sprintf(" · 蜂群 %d · Agent %d", s.SwarmsTotal, len(m.Snapshot.Agents)), t.muted},
		}, hubW-2, rowPlain)+border.Render("│"),
		border.Render("╰─")+t.fg(toneAccent).Render("┬")+border.Render(strings.Repeat("─", hubW-4)+"╯"),
	)

	arrow := "──▶ "
	if w < 50 {
		arrow = "─▶ "
	}
	trunkW := 3 + displayWidth(arrow)
	trunk := func(last, first bool) string {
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
	}

	boxW := min(w-trunkW, 76)
	for n, nd := range nodes {
		last := n == len(nodes)-1 && len(unhosted) == 0
		doc.note(t.fg(toneAccent).Render("  │"))
		m.nodeCard(doc, nd, boxW, next, func(first bool) string { return trunk(last, first) })
	}
	for n, sw := range unhosted {
		i, state := next()
		doc.add(i, trunk(n == len(unhosted)-1, true)+t.renderRow([]span{
			{tuiIconSwarm + " " + shortSwarmID(sw.SwarmID), t.strong(toneMauve)},
			{" " + oneLine(sw.Title) + " · 暂无 Agent", t.muted},
		}, w-trunkW, state))
	}
	return doc
}

func (m *BoardTUIModel) nodeCard(doc *listDoc, n topoNode, boxW int, next func() (int, rowState), trunk func(first bool) string) {
	t, nd, innerW := m.theme, n.node, boxW-2
	i, state := next()
	border, titleSt := m.cardStyles(state)
	frame := func(row string) string { return trunk(false) + border.Render("│") + row + border.Render("│") }

	glyph, link := tuiIconIdle, "离线"
	switch {
	case !n.registered:
		link = "未登记"
	case nd.Online:
		glyph, link = tuiIconRunning, nodeLink(nd)
	}
	linkSt := t.muted
	if nd.Online {
		linkSt = t.strong(toneOK)
	}
	agents := 0
	for _, s := range n.swarms {
		agents += len(s.agents)
	}
	meta := fmt.Sprintf("Agent %d", agents)
	if host := firstNonEmpty(nd.Hostname, nd.OS); host != "" {
		meta += " · " + strings.TrimSuffix(host+" · "+nd.OS+"/"+nd.Arch, " · /")
	}
	if nd.DirectLatencyMs > 0 && nd.RelayRegion != "" {
		meta += " · 中继 " + nd.RelayRegion
	}
	head := []string{
		trunk(true) + buildBorderLine("╭", "─", "╮", glyph+" "+firstNonEmpty(nd.NodeID, "未绑定节点"), link, innerW, border, titleSt, linkSt),
		frame(t.renderRow([]span{{meta, t.muted}}, innerW, rowPlain)),
	}
	if len(nd.Harnesses) > 0 {
		pills := []span{}
		for _, h := range nd.Harnesses {
			pills = append(pills, span{" " + h + " ", t.tones[toneInfo].soft}, span{" ", t.text})
		}
		head = append(head, frame(t.renderRow(pills, innerW, rowPlain)))
	}
	doc.add(i, head...)

	for _, s := range n.swarms {
		i, state := next()
		doc.add(i, frame(t.renderRow([]span{
			{tuiIconSwarm + " " + shortSwarmID(s.swarm.SwarmID), t.strong(toneMauve)},
			{" " + oneLine(s.swarm.Title), t.muted},
		}, innerW, state)))
		for a, ag := range s.agents {
			branch := "├─ "
			if a == len(s.agents)-1 {
				branch = "╰─ "
			}
			i, state := next()
			st := agentStatusView(ag.State)
			spans := []span{
				{" " + branch, t.subtle}, {st.glyph + " ", t.strong(st.tone)},
				cell(ag.Name, clampInt(innerW/3, 8, 24), t.text), {harnessModel(ag), t.muted},
			}
			if ag.PendingCards > 0 {
				spans = append(spans, span{fmt.Sprintf(" %s%d", tuiIconBlocked, ag.PendingCards), t.strong(toneDanger)})
			}
			doc.add(i, frame(t.renderRow(spans, innerW, state)))
		}
	}
	doc.note(trunk(false) + border.Render("╰"+strings.Repeat("─", innerW)+"╯"))
}

// ---------- 群内协作星图 ----------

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

	// 中心卡片：Coordinator 或蜂群本身
	centerW := min(w, 56)
	card := m.memberCard(center, centerW, m.rowState(0), 0)
	if len(workers) > 0 {
		border, _ := m.cardStyles(m.rowState(0))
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
			blocks[c] = strings.Join(m.memberCard(ag, cardW, m.rowState(i), cardW/2), "\n")
			doc.regions = append(doc.regions, hitRect{uiRect{starCardX + c*(cardW+1), top, cardW, starCardH}, i})
		}
		for _, ln := range strings.Split(joinColumns(1, blocks...), "\n") {
			doc.note(lead + ln)
		}
	}

	doc.note("", t.sectionLine("协作流", fmt.Sprintf("近 %d 条消息的 @ 统计", len(m.swarmMessages())), toneMauve, w))
	edges := m.mentionEdges()
	if len(edges) == 0 {
		doc.note(t.muted.Render("  近期消息中没有成员互相 @"))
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
	t, innerW := m.theme, w-2
	var st statusView
	var name, line2 string
	var line3 span
	switch s := subject.(type) {
	case BoardAgentItem:
		st, name = agentStatusView(s.State), s.Name
		line2 = firstNonEmpty(s.Role, "-") + " · " + harnessModel(s)
		line3 = span{"@ " + firstNonEmpty(s.NodeID, "未绑定"), t.subtle}
		if why := firstNonEmpty(s.BlockedReason, s.BlockedKind); s.State == "BLOCKED" {
			line3 = span{tuiIconBlocked + " " + firstNonEmpty(why, "阻塞") + " @ " + firstNonEmpty(s.NodeID, "未绑定"), t.strong(toneDanger)}
		}
	case BoardSwarmItem:
		st, name = statusView{tuiIconSwarm, "SWARM", toneMauve}, shortSwarmID(s.SwarmID)
		line2 = oneLine(s.Title)
		line3 = span{"该群暂无 Coordinator", t.subtle}
	}
	border, _ := m.cardStyles(state)
	if state == rowPlain && st.label == "BLK" {
		border = t.fg(toneDanger)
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
