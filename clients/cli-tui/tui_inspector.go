package clitui

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/lipgloss/v2"
)

type kvPair struct{ k, v string }

// docBuilder 按给定列宽生成已着色、已折行的详情正文。
type docBuilder struct {
	t     tuiTheme
	w     int
	lines []string
}

const kvLabelWidth = 9

// kv 渲染对齐键值对，空值自动省略，长值按 CJK 列宽折行并悬挂缩进。
func (d *docBuilder) kv(pairs ...kvPair) {
	for _, p := range pairs {
		d.kvStyled(p.k, p.v, d.t.text)
	}
}

func (d *docBuilder) kvStyled(k, v string, st lipgloss.Style) {
	if strings.TrimSpace(v) == "" {
		return
	}
	for i, ln := range wrapDisplayWidth(v, max(8, d.w-kvLabelWidth)) {
		if i > 0 {
			k = ""
		}
		d.lines = append(d.lines, d.t.muted.Render(padDisplayWidth(k, kvLabelWidth))+st.Render(ln))
	}
}

func (d *docBuilder) section(title, tail string) {
	if len(d.lines) > 0 {
		d.lines = append(d.lines, "")
	}
	head := d.t.strong(toneAccent).Render(title) + " "
	if tail != "" {
		tail = " " + d.t.muted.Render(tail)
	}
	fill := max(0, d.w-visibleDisplayWidth(head)-visibleDisplayWidth(tail))
	d.lines = append(d.lines, head+d.t.inactiveBorder.Render(strings.Repeat("─", fill))+tail)
}

// text 折行渲染段落，正文中的 @成员 高亮。
func (d *docBuilder) text(s string, st lipgloss.Style) {
	for _, ln := range wrapDisplayWidth(s, d.w) {
		var b strings.Builder
		for _, sp := range d.t.mentionSpans(ln, st) {
			b.WriteString(sp.st.Render(sp.text))
		}
		d.lines = append(d.lines, b.String())
	}
}

func (d *docBuilder) row(spans ...span) {
	var b strings.Builder
	room := d.w
	for _, sp := range spans {
		text := truncateDisplayWidth(sanitizeSingleLine(sp.text), room)
		b.WriteString(sp.st.Render(text))
		room -= displayWidth(text)
	}
	d.lines = append(d.lines, b.String())
}

// callout 渲染左侧竖条提示块，用于阻塞原因与安全警示。
func (d *docBuilder) callout(tn uiTone, title, body string) {
	if len(d.lines) > 0 {
		d.lines = append(d.lines, "")
	}
	bar := d.t.fg(tn).Render(tuiIconBar) + " "
	for _, ln := range wrapDisplayWidth(title, d.w-2) {
		d.lines = append(d.lines, bar+d.t.strong(tn).Render(ln))
	}
	if body == "" {
		return
	}
	for _, ln := range wrapDisplayWidth(body, d.w-2) {
		d.lines = append(d.lines, bar+d.t.fg(tn).Render(ln))
	}
}

// ---------- 对象详情 ----------

// docView 是单个对象的完整情报，同时供右栏 Inspector、中窄屏预览与详情弹窗使用。
type docView struct {
	title   string // 面板标题
	heading string
	status  statusView
	lines   []string
	gist    int // 正文起始行：底部预览行数有限，列表已展示的元数据不再占位
	actions []keyAction
}

func (m *BoardTUIModel) describe(subject any, w int) docView {
	d := &docBuilder{t: m.theme, w: w}
	var v docView
	switch s := subject.(type) {
	case BoardAgentItem:
		v = m.describeAgent(d, s)
	case BoardMessageItem:
		v = m.describeMessage(d, s)
	case BoardInboxCard:
		v = m.describeCard(d, s)
	case BoardTaskItem:
		v = m.describeTask(d, s)
	case BoardRoomItem:
		v = m.describeRoom(d, s)
	case BoardForumPostItem:
		v = m.describePost(d, s)
	case BoardSwarmItem:
		v = m.describeSwarm(d, s)
	case BoardNodeItem:
		v = m.describeNode(d, s)
	case topoHub:
		v = m.describeHub(d)
	}
	v.lines = d.lines
	return v
}

func (m *BoardTUIModel) describeAgent(d *docBuilder, ag BoardAgentItem) docView {
	t := d.t
	if ag.State == "BLOCKED" {
		d.callout(toneWarn, fmt.Sprintf("%s 阻塞 · %s", tuiIconBlocked, firstNonEmpty(ag.BlockedKind, "未分类")), ag.BlockedReason)
	}
	for _, c := range m.Snapshot.InboxCards {
		if c.AgentID != ag.AgentID {
			continue
		}
		kind, tn := inboxCardKind(c)
		left, _ := inboxCountdown(c)
		d.callout(tn, fmt.Sprintf("待签 %s %s · 剩余 %s", firstNonEmpty(c.ShortCode, c.CardID, c.ItemID), kind, left),
			firstNonEmpty(c.ActionType, c.Kind)+" "+c.Summary)
	}

	d.section("运行", "")
	d.kv(
		kvPair{"角色", strings.Join(append([]string{firstNonEmpty(ag.Role, "-")}, ag.RoleFlags...), " + ")},
		kvPair{"驱动", harnessModel(ag)},
		kvPair{"强度", ag.Effort},
		kvPair{"权限", ag.PermissionMode},
		kvPair{"归属", ag.OwnershipMode},
		kvPair{"节点", firstNonEmpty(ag.NodeID, "未绑定")},
	)
	turn := "空闲"
	if ag.TurnOpen {
		turn = "回合进行中"
	}
	d.kv(kvPair{"回合", strings.Trim(turn+" · "+ag.QuiesceState, " ·")})
	detail := m.detailOf(ag)
	if len(detail.activity) > 0 {
		last := detail.activity[0]
		d.kv(kvPair{"最近活动", relAge(last.at, m.now()) + " · " + longWhen(last.at)})
	}

	d.section("工作区", "")
	d.kv(kvPair{"目录", ag.WorkDir}, kvPair{"工作树", ag.Worktree}, kvPair{"仓库", ag.RepoID}, kvPair{"基线", ag.BaseCommit})
	if firstNonEmpty(ag.WorkDir, ag.Worktree, ag.RepoID) == "" {
		d.lines = append(d.lines, t.muted.Render("未绑定托管工作区"))
	}

	m.describeActivity(d, detail)

	d.section("标识", "")
	d.kv(
		kvPair{"Agent", ag.AgentID}, kvPair{"Swarm", ag.SwarmID}, kvPair{"Owner", ag.OwnerID},
		kvPair{"实例", ag.InstanceID}, kvPair{"信任", ag.TrustTier},
	)
	if ag.RunEpoch > 0 {
		d.kv(kvPair{"代次", fmt.Sprintf("run %d · stop %d", ag.RunEpoch, ag.StopEpoch)})
	}
	if ag.Redacted {
		d.lines = append(d.lines, t.muted.Render("跨 Owner 视角，敏感字段已由服务端裁剪"))
	}

	actions := []keyAction{act("s", "引导"), act("c", "取消"), act("x", "终止"), act("R", "重拉"), act("e", "归因")}
	if m.cfg.OnFocusAgentPane != nil {
		actions = append(actions, act("f", "聚焦"))
	}
	return docView{title: "Agent 详情", heading: ag.Name, status: agentStatusView(ag.State), actions: actions}
}

// describeActivity 渲染 AgentActivityService 返回的最近活动时间线。
func (m *BoardTUIModel) describeActivity(d *docBuilder, detail detailLoader) {
	if m.cfg.Clients == nil {
		return
	}
	t := d.t
	d.section("最近活动", "")
	switch {
	case detail.err != nil:
		d.text("活动记录不可用: "+detail.err.Error(), t.muted)
	case detail.activity == nil:
		d.lines = append(d.lines, t.muted.Render("正在读取…"))
	case len(detail.activity) == 0:
		d.lines = append(d.lines, t.muted.Render("暂无活动记录"))
	}
	for _, a := range detail.activity {
		tn := toneAccent
		switch {
		case a.kind == "ERROR" || a.status == "error":
			tn = toneDanger
		case a.kind == "TOOL_CALL" || a.kind == "COMMAND" || a.kind == "FILE_CHANGE":
			tn = toneInfo
		case a.kind == "BOARD_POST" || a.kind == "TURN_END":
			tn = toneOK
		}
		d.row(cell(shortWhen(a.at, m.now()), 5, t.subtle), span{a.kind + " ", t.strong(tn)}, span{oneLine(a.title), t.text})
		if s := oneLine(a.summary); s != "" && s != oneLine(a.title) {
			d.row(span{"      " + s, t.muted})
		}
	}
}

func (m *BoardTUIModel) describeMessage(d *docBuilder, msg BoardMessageItem) docView {
	from := m.displayName(msg.From)
	d.kvStyled("发送者", from, d.t.speaker(from))
	d.kv(
		kvPair{"频道", m.channelLabel(channelName(msg.Channel))},
		kvPair{"时间", longWhen(msg.CreatedAt)},
		kvPair{"意图", msg.Intent},
	)
	if len(msg.Mentions) > 0 {
		d.kvStyled("唤醒", m.mentionList(msg.Mentions), d.t.strong(toneAccent))
	}
	d.section(firstNonEmpty(msg.Title, "正文"), "")
	gist := len(d.lines)
	d.text(firstNonEmpty(msg.Body, "（空）"), d.t.text)
	if msg.EventURI != "" || len(msg.RefURIs) > 0 {
		d.section("引用", "")
		d.kv(kvPair{"事件", msg.EventURI})
		for _, u := range msg.RefURIs {
			d.kv(kvPair{"关联", u})
		}
	}
	status := statusView{tuiIconSwarm, firstNonEmpty(msg.Intent, "MESSAGE"), toneNeutral}
	if tag, tn := messageTag(msg); tag != "" {
		status = statusView{tuiIconSwarm, strings.Trim(tag, "[]"), tn}
	}
	return docView{title: "消息详情", heading: fmt.Sprintf("#%d · %s", msg.Seq, from), status: status, gist: gist, actions: []keyAction{act("m", "发消息")}}
}

func (m *BoardTUIModel) cardKVs(c BoardInboxCard) []kvPair {
	left, _ := inboxCountdown(c)
	return []kvPair{
		{"动作", firstNonEmpty(c.ActionType, c.Kind)},
		{"短码", c.ShortCode},
		{"剩余", left},
		{"类别", c.Kind},
		{"在场要求", c.RequiredPresence},
		{"主权分级", c.SovereignClass},
		{"多签", strings.Join(c.RequiredSigners, ", ")},
		{"权威域", c.AuthorityName},
		{"Swarm", c.SwarmID},
		{"Agent", m.displayName(c.AgentID)},
		{"卡片 ID", firstNonEmpty(c.CardID, c.ItemID)},
	}
}

// cardParams 渲染服务端生成的权威参数；未签名的 Operator 附注单独标注，不作为签字依据。
func (m *BoardTUIModel) cardParams(d *docBuilder, c BoardInboxCard) {
	if len(c.RenderedParams) > 0 {
		d.section("参数", "")
		for _, p := range c.RenderedParams {
			val, st := p.NewValue, d.t.text
			if p.OldValue != "" {
				val = p.OldValue + " → " + p.NewValue
			}
			if p.Critical {
				val, st = val+"（关键）", d.t.strong(toneDanger)
			}
			d.lines = append(d.lines, d.t.muted.Render(truncateDisplayWidth(sanitizeSingleLine(p.Label), d.w)))
			for _, ln := range wrapDisplayWidth(val, d.w-2) {
				d.lines = append(d.lines, "  "+st.Render(ln))
			}
		}
	} else if c.Summary != "" {
		d.section("摘要", "")
		d.text(c.Summary, d.t.text)
	}
	if c.OperatorSummaryUnsigned != "" {
		d.section("未签名附注", "不作为签字依据")
		d.text(c.OperatorSummaryUnsigned, d.t.muted)
	}
}

func (m *BoardTUIModel) describeCard(d *docBuilder, c BoardInboxCard) docView {
	kind, tn := inboxCardKind(c)
	v := docView{
		title: "审批卡详情", heading: firstNonEmpty(c.ShortCode, c.CardID, c.ItemID),
		status:  statusView{tuiIconBlocked, strings.Trim(kind, "[]"), tn},
		actions: []keyAction{act("a", "批准"), act("d", "拒绝"), {key: "enter", hint: "Enter", label: "审批"}},
	}
	switch {
	case c.RequiresTCB:
		d.callout(toneDanger, "需独立 TCB 在场验签", "终端内不可直批，请在可信确认页完成签字。")
		v.actions = []keyAction{act("o", "打开 TCB"), {key: "enter", hint: "Enter", label: "验签指引"}}
	case c.CardID == "":
		v.actions = []keyAction{act("m", "发消息")}
	case c.Kind == "QUESTION":
		v.actions = []keyAction{{key: "enter", hint: "Enter", label: "回答"}}
	}
	if len(d.lines) > 0 {
		d.lines = append(d.lines, "")
	}
	d.kv(m.cardKVs(c)...)
	m.cardParams(d, c)
	if c.RequiresTCB {
		if u := buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID); u != "" {
			d.section("可信确认页", "")
			d.text(u, d.t.fg(toneInfo))
		}
	}
	return v
}

func (m *BoardTUIModel) describeTask(d *docBuilder, tk BoardTaskItem) docView {
	if tk.BlockedReason != "" {
		d.callout(toneDanger, tuiIconBlocked+" 任务阻塞", tk.BlockedReason)
		d.lines = append(d.lines, "")
	}
	d.kv(
		kvPair{"优先级", tk.Priority},
		kvPair{"负责人", firstNonEmpty(m.displayName(tk.AssigneeAgentID), "未分配")},
		kvPair{"主线", tk.Workstream},
		kvPair{"频道", tk.Channel},
		kvPair{"发起人", m.displayName(tk.CreatedBy)},
		kvPair{"更新", longWhen(tk.UpdatedAt)},
		kvPair{"任务 ID", tk.TaskID},
	)
	d.section("标题", "")
	d.text(tk.Title, d.t.bold)
	if tk.Body != "" {
		d.section("说明", "")
		d.text(tk.Body, d.t.text)
	}
	return docView{title: "任务详情", heading: oneLine(tk.Title), status: taskStatusView(tk.Status), actions: []keyAction{act("m", "发消息")}}
}

func (m *BoardTUIModel) describeRoom(d *docBuilder, rm BoardRoomItem) docView {
	t := d.t
	blind := isBlindRoom(rm)
	rhythm, rhythmTone := roomRhythmView(rm)
	d.kvStyled("节奏", rhythm, t.strong(rhythmTone))
	if blind {
		d.kv(kvPair{"轮次", fmt.Sprintf("第 %d 轮 · %s", rm.Round, roomPhaseLabel(rm.Phase))})
		if rm.Round > 0 {
			d.kvStyled("收稿", progressBar(rm.CommittedCount, rm.VoterCount, 10)+fmt.Sprintf(" %d/%d", rm.CommittedCount, rm.VoterCount), t.fg(toneMauve))
		}
		if rm.MinQuorum > 0 {
			d.kv(kvPair{"法定人数", fmt.Sprint(rm.MinQuorum)})
		}
		if rm.Phase == "COMMITTING" {
			d.kv(kvPair{"截止", longWhen(rm.Deadline)})
		}
	}
	names := make([]string, len(rm.Participants))
	for i, id := range rm.Participants {
		names[i] = m.displayName(id)
	}
	d.kv(
		kvPair{"参会", strings.Join(names, "、")},
		kvPair{"我的身份", rm.MyRole},
		kvPair{"发起人", m.displayName(rm.CreatedBy)},
		kvPair{"创建", longWhen(rm.CreatedAt)},
		kvPair{"作用域", rm.RoomScopeRef},
	)

	detail := m.detailOf(rm)
	tail := ""
	if len(detail.messages) > 0 {
		tail = fmt.Sprintf("%d 条 · 最新在前", len(detail.messages))
	}
	d.section("会议记录", tail)
	switch {
	case detail.err != nil:
		d.text("会议记录不可用: "+detail.err.Error(), t.muted)
	case detail.messages == nil && m.cfg.Clients != nil:
		d.lines = append(d.lines, t.muted.Render("正在读取…"))
	case len(detail.messages) == 0:
		note := "暂无发言"
		if blind && rm.Phase == "COMMITTING" {
			note = "盲评收稿中，立场正文在揭晓前保持密封"
		}
		d.text(note, t.muted)
	}
	actions := []keyAction{{key: "enter", hint: "Enter", label: "展开"}}
	for _, msg := range slices.Backward(detail.messages) {
		from := m.displayName(msg.From)
		head := []span{{from, t.speaker(from).Bold(true)}, {fmt.Sprintf(" · #%d %s", msg.Seq, shortWhen(msg.CreatedAt, m.now())), t.subtle}}
		if msg.Round > 0 {
			head = append(head, span{fmt.Sprintf(" · R%d", msg.Round), t.fg(toneMauve)})
		}
		d.row(head...)
		d.text(firstNonEmpty(msg.Body, "（正文未公开）"), t.text)
		d.lines = append(d.lines, "")
	}
	speak := "发言"
	if blind {
		speak = "提交盲稿"
	}
	if roomAllows(rm, roomSpeakAction(rm)) {
		actions = append(actions, act("m", speak))
	}
	if roomAllows(rm, "promote_to_forum") {
		actions = append(actions, act("p", "毕业"))
	}
	return docView{title: "会议室详情", heading: oneLine(firstNonEmpty(rm.Topic, rm.RoomScopeRef)), status: roomStatusView(rm), actions: append(actions, act("n", "新建"))}
}

func roomSpeakAction(rm BoardRoomItem) string {
	if isBlindRoom(rm) {
		return "commit_entry"
	}
	return "post_message"
}

// roomAllows 以服务端按调用方视角裁定的 allowed_actions 为准。
func roomAllows(rm BoardRoomItem, action string) bool {
	return !rm.Closed && slices.Contains(rm.AllowedActions, action)
}

func progressBar(done, total uint32, w int) string {
	filled := 0
	if total > 0 {
		filled = clampInt(int(done)*w/int(total), 0, w)
	}
	return strings.Repeat("■", filled) + strings.Repeat("□", w-filled)
}

func (m *BoardTUIModel) describePost(d *docBuilder, p BoardForumPostItem) docView {
	from := m.displayName(p.From)
	d.kvStyled("作者", from, d.t.speaker(from))
	d.kv(kvPair{"时间", longWhen(p.CreatedAt)}, kvPair{"事件", p.EventURI})
	d.section("正文", "")
	gist := len(d.lines)
	d.text(firstNonEmpty(p.Body, "（空）"), d.t.text)
	if len(p.RefURIs) > 0 {
		d.section("引用", fmt.Sprint(len(p.RefURIs)))
		for _, u := range p.RefURIs {
			d.text(u, d.t.fg(toneInfo))
		}
	}
	return docView{
		title: "帖子详情", heading: oneLine(firstNonEmpty(p.Title, "无标题")),
		status:  statusView{tuiIconSwarm, fmt.Sprintf("#%d", p.Seq), toneMauve},
		gist:    gist,
		actions: []keyAction{{key: "enter", hint: "Enter", label: "展开"}, act("n", "发帖")},
	}
}

func (m *BoardTUIModel) describeSwarm(d *docBuilder, sw BoardSwarmItem) docView {
	d.kv(
		kvPair{"标题", sw.Title},
		kvPair{"项目", firstNonEmpty(sw.ProjectName, sw.ProjectID)},
		kvPair{"权威", fmt.Sprintf("%s · epoch %d", firstNonEmpty(sw.AuthorityID, "local"), sw.HomeEpoch)},
		kvPair{"信任", sw.TrustMode},
		kvPair{"成员", fmt.Sprintf("运行 %d · 等待 %d · 阻塞 %d", sw.WorkingAgents, sw.WaitingAgents, sw.BlockedAgents)},
	)
	if sw.PendingCards > 0 {
		d.kvStyled("待签", fmt.Sprintf("%d 张", sw.PendingCards), d.t.strong(toneDanger))
	}
	if sw.CWDMatched {
		d.kv(kvPair{"目录", "当前工作目录命中该群"})
	}
	if agents := m.agentsWhere(func(ag BoardAgentItem) bool { return ag.SwarmID == sw.SwarmID }); len(agents) > 0 {
		d.section("成员", fmt.Sprint(len(agents)))
		m.agentRoster(d, agents, func(ag BoardAgentItem) string { return firstNonEmpty(ag.NodeID, "未绑定") })
	}
	if len(sw.RepoPaths) > 0 {
		d.section("仓库", "")
		for _, p := range sw.RepoPaths {
			d.text(p, d.t.muted)
		}
	}
	status := statusView{tuiIconWaiting, "IDLE", toneInfo}
	switch {
	case sw.BlockedAgents > 0 || sw.PendingCards > 0:
		status = statusView{tuiIconBlocked, "ATTENTION", toneWarn}
	case sw.WorkingAgents > 0:
		status = statusView{tuiIconRunning, "ACTIVE", toneOK}
	}
	return docView{
		title: "Swarm 详情", heading: sw.SwarmID, status: status,
		actions: []keyAction{act("m", "发消息"), act("n", "拉起"), act("X", "急停"), act("U", "解锁")},
	}
}

func (m *BoardTUIModel) agentsWhere(keep func(BoardAgentItem) bool) []BoardAgentItem {
	var out []BoardAgentItem
	for _, ag := range m.Snapshot.Agents {
		if keep(ag) {
			out = append(out, ag)
		}
	}
	return out
}

func (m *BoardTUIModel) agentRoster(d *docBuilder, agents []BoardAgentItem, tail func(BoardAgentItem) string) {
	nameW := clampInt(d.w/2-2, 8, 24)
	for _, ag := range agents {
		st := agentStatusView(ag.State)
		d.row(span{st.glyph + " ", d.t.strong(st.tone)}, cell(ag.Name, nameW, d.t.text), span{ag.Harness + " · " + tail(ag), d.t.muted})
	}
}

// knownHarnesses 是 NERV 原生支持的全部驱动，用于在节点情报卡中呈现完整可用性矩阵。
var knownHarnesses = []string{"claude", "codex", "antigravity", "opencode", "pi", "dsh", "acp", "sdk"}

func (m *BoardTUIModel) describeNode(d *docBuilder, nd BoardNodeItem) docView {
	t := d.t
	status := statusView{tuiIconIdle, "OFFLINE", toneNeutral}
	if nd.Online {
		status = statusView{tuiIconRunning, "ONLINE", toneOK}
	}
	latency := "未测得"
	if nd.DirectLatencyMs > 0 {
		latency = fmt.Sprintf("%d ms", nd.DirectLatencyMs)
	}
	heartbeat := ""
	if nd.HeartbeatAt != "" {
		heartbeat = relAge(nd.HeartbeatAt, m.now()) + " · " + longWhen(nd.HeartbeatAt)
	}
	d.kv(
		kvPair{"节点 ID", nd.NodeID},
		kvPair{"登记态", nd.State},
		kvPair{"直连延迟", latency},
		kvPair{"中继", firstNonEmpty(nd.RelayRegion, "未经中继")},
		kvPair{"心跳", heartbeat},
		kvPair{"主机", nd.Hostname},
		kvPair{"平台", strings.Trim(nd.OS+"/"+nd.Arch, "/")},
		kvPair{"Owner", nd.OwnerID},
	)
	if nd.LocalTrustOnly {
		d.kv(kvPair{"信任", "LOCAL_TRUST_ONLY（仅本机信任）"})
	}

	d.section("Harness 矩阵", fmt.Sprintf("%d 可用", len(nd.Harnesses)))
	all := slices.Clone(knownHarnesses)
	for _, h := range nd.Harnesses {
		if !slices.Contains(all, h) {
			all = append(all, h)
		}
	}
	cellW := 14
	perRow := max(1, d.w/(cellW+1))
	for chunk := range slices.Chunk(all, perRow) {
		var spans []span
		for _, h := range chunk {
			if slices.Contains(nd.Harnesses, h) {
				spans = append(spans, cell(tuiIconRunning+" "+h, cellW, t.strong(toneOK)))
			} else {
				spans = append(spans, cell(tuiIconIdle+" "+h, cellW, t.subtle))
			}
		}
		d.row(spans...)
	}

	agents := m.agentsWhere(func(ag BoardAgentItem) bool { return ag.NodeID == nd.NodeID })
	d.section("挂载 Agent", fmt.Sprint(len(agents)))
	if len(agents) == 0 {
		d.lines = append(d.lines, t.muted.Render("该节点当前未承载 Agent"))
	}
	m.agentRoster(d, agents, func(ag BoardAgentItem) string { return shortSwarmID(ag.SwarmID) })
	if len(nd.LocalSwarms) > 0 {
		d.section("承载蜂群", "")
		d.text(strings.Join(nd.LocalSwarms, "、"), t.text)
	}
	return docView{title: "节点详情", heading: nd.NodeID, status: status}
}

func (m *BoardTUIModel) describeHub(d *docBuilder) docView {
	s := m.Snapshot.Summary
	stream := "轮询刷新"
	if m.streamLive {
		stream = "实时事件流"
	}
	d.kv(
		kvPair{"权威", m.hubAuthority()},
		kvPair{"节点", fmt.Sprintf("%d 在线 / %d 登记", s.NodesOnline, s.NodesTotal)},
		kvPair{"蜂群", fmt.Sprint(s.SwarmsTotal)},
		kvPair{"Agent", fmt.Sprintf("运行 %d · 等待 %d · 阻塞 %d", s.WorkingAgents, s.WaitingAgents, s.BlockedAgents)},
		kvPair{"待审批", fmt.Sprint(s.PendingCards)},
		kvPair{"同步", stream},
		kvPair{"控制台", m.Snapshot.WebURL},
		kvPair{"可信端", m.Snapshot.TCBURL},
	)
	return docView{title: "Hub 详情", heading: m.hubAuthority(), status: statusView{tuiIconSwarm, "HUB", toneAccent}, actions: []keyAction{act("w", "网页")}}
}

// ---------- 右栏 Inspector 与中窄屏预览 ----------

func (m *BoardTUIModel) headingLine(v docView, w int) string {
	pill := m.theme.pill(v.status.String(), v.status.tone)
	room := max(4, w-visibleDisplayWidth(pill)-1)
	return spread(m.theme.bold.Render(truncateDisplayWidth(sanitizeSingleLine(v.heading), room)), pill, w)
}

func (m *BoardTUIModel) renderInspector(r uiRect) string {
	t, w, bodyH := m.theme, r.w-4, r.h-2
	opts := panelBoxOpts{title: "详情", width: r.w, height: r.h, focused: m.focus == paneDetail}
	subject := m.currentSubject()
	if subject == nil {
		opts.lines = m.emptyState(r.w-2, bodyH, "未选中条目")
		return renderPanelBox(t, opts)
	}
	v := m.describe(subject, w)
	opts.title = v.title

	buttons, hits := flowButtons(v.actions, w, func(a keyAction, _ int) string { return t.pill(a.hint+" "+a.label, toneAccent) })
	foot := []string{}
	if len(buttons) > 0 && bodyH >= 10 {
		foot = append(foot, t.inactiveBorder.Render(strings.Repeat("─", w)))
		foot = append(foot, buttons...)
		for _, h := range hits {
			h.x += r.x + 2
			h.y += r.y + 1 + bodyH - len(buttons)
			m.actionHits = append(m.actionHits, h)
		}
	}
	head := []string{m.headingLine(v, w), t.inactiveBorder.Render(strings.Repeat("─", w))}
	viewH := max(1, bodyH-len(head)-len(foot))
	m.detailScroll = clampInt(m.detailScroll, 0, max(0, len(v.lines)-viewH))
	view := v.lines[m.detailScroll:min(len(v.lines), m.detailScroll+viewH)]

	for _, ln := range slices.Concat(head, view, make([]string, viewH-len(view)), foot) {
		opts.lines = append(opts.lines, " "+ln)
	}
	opts.scroll = scrollInfo{offset: m.detailScroll, visible: viewH, total: len(v.lines)}
	opts.scrollFrom = len(head)
	if len(v.lines) > viewH {
		opts.footer = fmt.Sprintf("%d%%", 100*(m.detailScroll+viewH)/len(v.lines))
	}
	return renderPanelBox(t, opts)
}

// renderPreview 在没有右栏的布局中，于主列表底部展示选中项的核心情报。
func (m *BoardTUIModel) renderPreview(w, avail int) []string {
	rows := 0
	switch {
	case avail >= 22:
		rows = 8
	case avail >= 14:
		rows = 5
	case avail >= 9:
		rows = 3
	}
	subject := m.currentSubject()
	if rows == 0 || subject == nil {
		return nil
	}
	v := m.describe(subject, w-2)
	out := []string{m.theme.sectionLine(v.title, "Enter 详情", toneAccent, w), " " + m.headingLine(v, w-2)}
	for _, ln := range v.lines[v.gist:] {
		if len(out) == rows {
			break
		}
		if ln != "" {
			out = append(out, " "+ln)
		}
	}
	for len(out) < rows {
		out = append(out, "")
	}
	return out
}

// flowButtons 将动作按钮流式排布到给定宽度内，返回各行文本与相对坐标的点击区。
func flowButtons(actions []keyAction, w int, paint func(a keyAction, i int) string) (lines []string, hits []keyHit) {
	line, col := "", 0
	for i, a := range actions {
		seg := paint(a, i)
		segW := visibleDisplayWidth(seg)
		if col > 0 && col+1+segW > w {
			lines = append(lines, line)
			line, col = "", 0
		}
		if col > 0 {
			line += " "
			col++
		}
		if a.key != "" {
			hits = append(hits, keyHit{uiRect{col, len(lines), segW, 1}, a.key})
		}
		line += seg
		col += segW
	}
	if col > 0 {
		lines = append(lines, line)
	}
	return lines, hits
}
