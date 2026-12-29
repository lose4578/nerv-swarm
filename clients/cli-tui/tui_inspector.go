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

// callout 渲染左侧竖条提示块，用于阻塞原因与操作警示。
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

// box 渲染完整边框的醒目提示框，用于必须离开终端处理的安全事项。
func (d *docBuilder) box(tn uiTone, title string, body ...string) {
	if len(d.lines) > 0 {
		d.lines = append(d.lines, "")
	}
	border := d.t.fg(tn)
	d.lines = append(d.lines, buildBorderLine("╭", "─", "╮", title, "", d.w-2, border, d.t.tones[tn].solid, d.t.muted))
	for _, text := range body {
		for _, ln := range wrapDisplayWidth(text, d.w-4) {
			d.lines = append(d.lines, border.Render("│")+" "+padOrTruncateANSI(d.t.strong(tn).Render(ln), d.w-4)+" "+border.Render("│"))
		}
	}
	d.lines = append(d.lines, border.Render("╰"+strings.Repeat("─", d.w-2)+"╯"))
}

// ---------- 对象详情 ----------

// docView 是单个对象的完整情报，同时供右栏详情、中窄屏预览与沉浸式大卡使用。
type docView struct {
	title   string // 面板标题
	heading string
	status  statusView
	lines   []string
	gist    int         // 正文起始行：底部预览行数有限，列表已展示的元数据不再占位
	actions []keyAction // 最常用的 3–4 个动作
	more    []keyAction // 其余动作，仅在沉浸式大卡与操作菜单中展示
}

func (m *BoardTUIModel) describe(subject any, w int) docView {
	return m.describeOpts(subject, w, false)
}

func (m *BoardTUIModel) describeOpts(subject any, w int, expanded bool) docView {
	d := &docBuilder{t: m.theme, w: w}
	var v docView
	vnext := m.isVNext()
	switch s := subject.(type) {
	case BoardProjectItem:
		if vnext {
			v = m.vnextDescribeProject(d, s)
		} else {
			v = m.describeProject(d, s)
		}
	case BoardSwarmItem:
		if vnext {
			v = m.vnextDescribeSwarm(d, s)
		} else {
			v = m.describeSwarm(d, s)
		}
	case BoardAgentItem:
		if vnext {
			v = m.vnextDescribeAgent(d, s, expanded)
		} else {
			v = m.describeAgent(d, s)
		}
	case BoardMessageItem:
		if vnext {
			v = m.vnextDescribeMessage(d, s)
		} else {
			v = m.describeMessage(d, s)
		}
	case BoardInboxCard:
		v = m.describeCard(d, s)
	case BoardTaskItem:
		v = m.describeTask(d, s)
	case BoardRoomItem:
		v = m.describeRoom(d, s)
	case BoardForumPostItem:
		v = m.describePost(d, s)
	case BoardNodeItem:
		if vnext {
			v = m.vnextDescribeNode(d, s)
		} else {
			v = m.describeNode(d, s)
		}
	case topoHub:
		if vnext {
			v = m.vnextDescribeHub(d)
		} else {
			v = m.describeHub(d)
		}
	case BoardArbiterEscalation:
		v = m.vnextDescribeEscalation(d, s)
	case BoardDeliveryItem:
		v = m.vnextDescribeDelivery(d, s)
	case BoardArbiterRecord:
		v = m.vnextDescribeArbiterRecord(d, s)
	case BoardDebate:
		v = m.vnextDescribeDebate(d, s)
	case BoardMemoryEntry:
		v = m.vnextDescribeMemory(d, s)
	}
	v.lines = d.lines
	return v
}

// ---------- 项目与蜂群 ----------

func (m *BoardTUIModel) describeProject(d *docBuilder, p BoardProjectItem) docView {
	d.kv(
		kvPair{"负责人", firstNonEmpty(p.OwnerID, "未登记")},
		kvPair{"蜂群", fmt.Sprintf("活跃 %d · 已结束 %d", p.ActiveSwarms, p.ArchivedSwarms)},
		kvPair{"在线成员", fmt.Sprint(p.LiveAgents)},
	)
	if p.PendingCards > 0 {
		d.kvStyled("待审批", fmt.Sprintf("%d 张", p.PendingCards), d.t.strong(toneDanger))
	}
	d.section("关联仓库", "")
	if len(p.RepoPaths) == 0 {
		d.lines = append(d.lines, d.t.muted.Render("未关联本地目录"))
	}
	for _, path := range p.RepoPaths {
		d.text(path, d.t.text)
	}
	active, _ := m.projectSwarms(p.ProjectID)
	d.section("活跃蜂群", fmt.Sprint(len(active)))
	if len(active) == 0 {
		d.lines = append(d.lines, d.t.muted.Render("没有正在进行的蜂群，按 N 发起一个"))
	}
	for _, sw := range active {
		st := swarmStatusView(sw, false)
		d.row(span{st.glyph + " ", d.t.strong(st.tone)}, span{swarmLabel(sw), d.t.text}, span{" · " + st.label, d.t.muted})
	}
	d.section("标识", "")
	d.kv(kvPair{"项目 ID", p.ProjectID}, kvPair{"论坛", p.ForumScopeRef})

	status := statusView{tuiIconIdle, "没有活跃蜂群", toneNeutral}
	switch {
	case p.PendingCards > 0:
		status = statusView{tuiIconBlocked, "需要关注", toneWarn}
	case p.ActiveSwarms > 0:
		status = statusView{tuiIconRunning, "进行中", toneOK}
	}
	return docView{
		title: "项目详情", heading: p.Name, status: status,
		actions: []keyAction{act("N", "发起新蜂群"), act("M", "全局总览"), act("F", "广场论坛")},
	}
}

func (m *BoardTUIModel) describeSwarm(d *docBuilder, sw BoardSwarmItem) docView {
	d.kvStyled("蜂群 ID", sw.SwarmID, d.t.strong(toneAccent))
	d.kv(
		kvPair{"名称", sw.Title},
		kvPair{"项目", firstNonEmpty(sw.ProjectName, sw.ProjectID)},
		kvPair{"成员", swarmHeadcount(sw)},
	)
	if sw.PendingCards > 0 {
		d.kvStyled("待审批", fmt.Sprintf("%d 张", sw.PendingCards), d.t.strong(toneDanger))
	}
	if sw.CWDMatched {
		d.kv(kvPair{"目录", "就是你当前所在的目录"})
	}
	if agents := m.agentsWhere(func(ag BoardAgentItem) bool { return ag.SwarmID == sw.SwarmID }); len(agents) > 0 {
		d.section("成员", fmt.Sprint(len(agents)))
		m.agentRoster(d, agents, func(ag BoardAgentItem) string { return firstNonEmpty(ag.NodeID, "未绑定节点") })
	}
	if len(sw.RepoPaths) > 0 {
		d.section("仓库", "")
		for _, p := range sw.RepoPaths {
			d.text(p, d.t.muted)
		}
	}
	d.section("运行信息", "")
	d.kv(
		kvPair{"归属", fmt.Sprintf("%s · 代次 %d", firstNonEmpty(sw.AuthorityID, "本机"), sw.HomeEpoch)},
		kvPair{"协作范围", labelOf(trustModeLabels, sw.TrustMode)},
	)
	v := docView{title: "蜂群详情", heading: swarmLabel(sw), status: swarmStatusView(sw, swarmEnded(sw, m.Snapshot.Agents))}
	if sw.SwarmID != m.SelectedSwarm { // 项目主页或总览图中的蜂群：先进入才能操作
		v.actions = []keyAction{actEnter("进入蜂群"), act("N", "发起新蜂群"), act("M", "全局总览")}
		return v
	}
	v.actions = []keyAction{act("m", "发消息"), m.createAction()}
	if m.ActiveTab == tabAgents {
		v.actions = append(v.actions, act("g", "协作星图"))
	}
	v.more = []keyAction{act("X", "紧急停止"), act("U", "解除停止")}
	return v
}

func (m *BoardTUIModel) agentRoster(d *docBuilder, agents []BoardAgentItem, tail func(BoardAgentItem) string) {
	nameW := clampInt(d.w/2-2, 8, 24)
	for _, ag := range agents {
		st := agentStatusView(ag.State)
		d.row(span{st.glyph + " ", d.t.strong(st.tone)}, cell(ag.Name, nameW, d.t.text), span{ag.Harness + " · " + tail(ag), d.t.muted})
	}
}

// ---------- 成员 ----------

func (m *BoardTUIModel) agentActions() (actions, more []keyAction) {
	actions = []keyAction{act("s", "发指令"), act("e", "查卡顿"), act("c", "停本轮")}
	if m.cfg.OnFocusAgentPane != nil {
		actions = append(actions, act("f", "跳终端"))
	}
	return actions, []keyAction{act("R", "重启"), act("x", "终止")}
}

func (m *BoardTUIModel) describeAgent(d *docBuilder, ag BoardAgentItem) docView {
	t := d.t
	if ag.State == "BLOCKED" {
		d.callout(toneWarn, tuiIconBlocked+" 卡住了 · "+labelOf(blockedLabels, ag.BlockedKind), ag.BlockedReason)
	}
	for _, c := range m.Snapshot.InboxCards {
		if c.AgentID != ag.AgentID {
			continue
		}
		kind, tn := inboxCardKind(c)
		left, _ := inboxCountdown(c)
		d.callout(tn, fmt.Sprintf("%s %s · 剩余 %s", kind, firstNonEmpty(c.ShortCode, c.CardID, c.ItemID), left), firstNonEmpty(c.Summary, cardAction(c)))
	}

	flags := make([]string, 0, len(ag.RoleFlags)+1)
	for _, r := range append([]string{ag.Role}, ag.RoleFlags...) {
		flags = append(flags, labelOf(roleLabels, r))
	}
	turn := "空闲"
	if ag.TurnOpen {
		turn = "正在工作"
	}
	d.section("运行", "")
	d.kv(
		kvPair{"角色", strings.Trim(strings.Join(flags, " + "), " +")},
		kvPair{"模型", harnessModel(ag)},
		kvPair{"思考强度", ag.Effort},
		kvPair{"本轮", turn},
		kvPair{"节点", firstNonEmpty(ag.NodeID, "未绑定节点")},
		kvPair{"权限", ag.PermissionMode},
		kvPair{"来源", labelOf(ownershipLabels, ag.OwnershipMode)},
	)
	detail := m.detailOf(ag)
	if len(detail.activity) > 0 {
		last := detail.activity[0]
		d.kv(kvPair{"最近活动", relAge(last.at, m.now()) + " · " + longWhen(last.at)})
	}

	d.section("工作目录", "")
	d.kv(kvPair{"目录", ag.WorkDir}, kvPair{"工作树", ag.Worktree}, kvPair{"仓库", ag.RepoID}, kvPair{"起始提交", ag.BaseCommit})
	if firstNonEmpty(ag.WorkDir, ag.Worktree, ag.RepoID) == "" {
		d.lines = append(d.lines, t.muted.Render("没有绑定工作目录"))
	}

	m.describeActivity(d, detail)

	d.section("标识", "")
	d.kv(
		kvPair{"成员 ID", ag.AgentID}, kvPair{"蜂群 ID", ag.SwarmID}, kvPair{"所有者", ag.OwnerID},
		kvPair{"实例", ag.InstanceID}, kvPair{"信任级别", ag.TrustTier}, kvPair{"静默状态", labelOf(quiesceLabels, ag.QuiesceState)},
	)
	if ag.RunEpoch > 0 {
		d.kv(kvPair{"代次", fmt.Sprintf("运行 %d · 停止 %d", ag.RunEpoch, ag.StopEpoch)})
	}
	if ag.Redacted {
		d.lines = append(d.lines, t.muted.Render("这是其他所有者的成员，敏感信息已由服务端隐藏"))
	}

	v := docView{title: "成员详情", heading: ag.Name, status: agentStatusView(ag.State)}
	v.actions, v.more = m.agentActions()
	v.actions = append(v.actions, actEnter("放大"))
	return v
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
		d.row(cell(shortWhen(a.at, m.now()), 5, t.subtle), span{labelOf(activityLabels, a.kind) + " ", t.strong(tn)}, span{oneLine(a.title), t.text})
		if s := oneLine(a.summary); s != "" && s != oneLine(a.title) {
			d.row(span{"      " + s, t.muted})
		}
	}
}

// ---------- 聊天 ----------

func (m *BoardTUIModel) describeMessage(d *docBuilder, msg BoardMessageItem) docView {
	from := m.displayName(msg.From)
	d.kvStyled("发送者", from, d.t.speaker(from))
	d.kv(
		kvPair{"频道", m.channelLabel(channelName(msg.Channel))},
		kvPair{"时间", longWhen(msg.CreatedAt)},
	)
	if len(msg.Mentions) > 0 {
		d.kvStyled("提到", m.mentionList(msg.Mentions), d.t.strong(toneAccent))
	}
	d.section(firstNonEmpty(msg.Title, "正文"), "")
	gist := len(d.lines)
	d.text(firstNonEmpty(msg.Body, "（空）"), d.t.text)
	if msg.EventURI != "" || len(msg.RefURIs) > 0 {
		d.section("引用", "")
		d.kv(kvPair{"本条", msg.EventURI})
		for _, u := range msg.RefURIs {
			d.kv(kvPair{"关联", u})
		}
	}
	status := statusView{tuiIconSwarm, labelOf(intentLabels, msg.Intent), toneNeutral}
	if _, label, tn := messageTag(msg); label != "" {
		status = statusView{tuiIconSwarm, label, tn}
	}
	return docView{
		title: "消息详情", heading: fmt.Sprintf("#%d · %s", msg.Seq, from), status: status, gist: gist,
		actions: []keyAction{act("m", "发消息"), actEnter("看全文")},
	}
}

// ---------- 审批与任务 ----------

func (m *BoardTUIModel) cardKVs(c BoardInboxCard) []kvPair {
	left, _ := inboxCountdown(c)
	swarm := c.SwarmID
	for _, sw := range m.Snapshot.Swarms {
		if sw.SwarmID == c.SwarmID && sw.Title != "" {
			swarm = oneLine(sw.Title) + "（" + sw.SwarmID + "）"
		}
	}
	return []kvPair{
		{"要做什么", cardAction(c)},
		{"谁发起的", m.displayName(c.AgentID)},
		{"所属蜂群", swarm},
		{"剩余时间", left},
		{"短码", c.ShortCode},
		{"签字要求", c.RequiredPresence},
		{"敏感级别", c.SovereignClass},
		{"需要签字", strings.Join(c.RequiredSigners, ", ")},
		{"权威域", c.AuthorityName},
		{"卡片 ID", firstNonEmpty(c.CardID, c.ItemID)},
	}
}

// cardParams 渲染服务端生成的权威参数；未签名的附注单独标注，不作为签字依据。
func (m *BoardTUIModel) cardParams(d *docBuilder, c BoardInboxCard) {
	if len(c.RenderedParams) > 0 {
		d.section("参数对比", "")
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
	}
	if c.OperatorSummaryUnsigned != "" {
		d.section("未签名附注", "不作为签字依据")
		d.text(c.OperatorSummaryUnsigned, d.t.muted)
	}
}

func (m *BoardTUIModel) describeCard(d *docBuilder, c BoardInboxCard) docView {
	kind, tn := inboxCardKind(c)
	v := docView{title: "审批详情", heading: firstNonEmpty(c.ShortCode, c.CardID, c.ItemID), status: statusView{tuiIconBlocked, kind, tn}}
	if c.Summary != "" {
		d.text(c.Summary, d.t.bold)
	}
	switch {
	case c.Kind == "QUESTION":
		v.actions = []keyAction{actEnter("回答")}
	case c.CardID == "":
		d.callout(toneWarn, "这是一条提醒，没有需要签字的内容", "选中对应成员按 e 可以查看卡在哪里。")
		v.actions = []keyAction{actEnter("看详情")}
	case cardNeedsBrowser(c):
		where := buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID)
		d.box(toneDanger, tuiIconBlocked+" 必须到浏览器签字",
			"终端里不能直接同意。请按 o 打开签字页，核对短码一致后再签字。",
			"短码 "+firstNonEmpty(c.ShortCode, "（无）"),
			"签字页 "+firstNonEmpty(where, "/tcb/confirm（服务端未提供地址）"),
			"命令行 nervctl device sign --card "+c.CardID)
		v.actions = []keyAction{act("o", "浏览器签字"), actEnter("验签详情")}
	default:
		v.actions = []keyAction{act("a", "同意"), act("d", "拒绝"), act("o", "浏览器")}
	}
	if len(d.lines) > 0 {
		d.lines = append(d.lines, "")
	}
	d.kv(m.cardKVs(c)...)
	m.cardParams(d, c)
	return v
}

func (m *BoardTUIModel) describeTask(d *docBuilder, tk BoardTaskItem) docView {
	if tk.BlockedReason != "" {
		d.callout(toneDanger, tuiIconBlocked+" 任务受阻", tk.BlockedReason)
		d.lines = append(d.lines, "")
	}
	d.text(tk.Title, d.t.bold)
	d.kv(
		kvPair{"优先级", labelOf(priorityLabels, tk.Priority)},
		kvPair{"负责人", firstNonEmpty(m.displayName(tk.AssigneeAgentID), "未分配")},
		kvPair{"所属主线", tk.Workstream},
		kvPair{"频道", m.channelLabel(channelName(tk.Channel))},
		kvPair{"发起人", m.displayName(tk.CreatedBy)},
		kvPair{"更新时间", longWhen(tk.UpdatedAt)},
		kvPair{"任务 ID", tk.TaskID},
	)
	if tk.Body != "" {
		d.section("说明", "")
		d.text(tk.Body, d.t.text)
	}
	return docView{
		title: "任务详情", heading: oneLine(tk.Title), status: taskStatusView(tk.Status),
		actions: []keyAction{act("n", "新建任务"), act("t", "改状态"), actEnter("看详情")},
	}
}

// ---------- 讨论室与论坛 ----------

func (m *BoardTUIModel) describeRoom(d *docBuilder, rm BoardRoomItem) docView {
	t := d.t
	rhythm, rhythmTone := roomRhythmView(rm)
	d.kvStyled("形式", rhythm, t.strong(rhythmTone))
	if isBlindRoom(rm) {
		d.kv(kvPair{"轮次", fmt.Sprintf("第 %d 轮 · %s", rm.Round, labelOf(roomPhaseLabels, rm.Phase))})
		if rm.Round > 0 {
			d.kvStyled("已提交", progressBar(rm.CommittedCount, rm.VoterCount, 10)+fmt.Sprintf(" %d/%d", rm.CommittedCount, rm.VoterCount), t.fg(toneMauve))
		}
		if rm.MinQuorum > 0 {
			d.kv(kvPair{"最少人数", fmt.Sprint(rm.MinQuorum)})
		}
		if rm.Phase == "COMMITTING" {
			d.kv(kvPair{"截止时间", longWhen(rm.Deadline)})
		}
	}
	d.kv(
		kvPair{"参会", m.nameList(rm.Participants)},
		kvPair{"我的角色", labelOf(roomRoleLabels, rm.MyRole)},
		kvPair{"发起人", m.displayName(rm.CreatedBy)},
		kvPair{"创建时间", longWhen(rm.CreatedAt)},
	)
	const previewCount = 5
	detail := m.detailOf(rm)
	recent := slices.Clone(detail.messages)
	slices.Reverse(recent)
	d.section("最近发言", "Enter 进会议室看全部")
	m.roomTalk(d, rm, detail, recent[:min(previewCount, len(recent))])
	d.section("标识", "")
	d.kv(kvPair{"讨论室", rm.RoomScopeRef})
	return docView{
		title: "讨论室详情", heading: oneLine(firstNonEmpty(rm.Topic, rm.RoomScopeRef)), status: roomStatusView(rm),
		actions: append([]keyAction{actEnter("进会议室")}, append(roomActions(rm), act("n", "新建讨论室"))...),
	}
}

func (m *BoardTUIModel) nameList(ids []string) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = m.displayName(id)
	}
	return strings.Join(names, "、")
}

// roomTalk 渲染室内发言楼层；messages 由调用方决定顺序与条数。
func (m *BoardTUIModel) roomTalk(d *docBuilder, rm BoardRoomItem, detail detailLoader, messages []BoardMessageItem) {
	t := d.t
	switch {
	case detail.err != nil:
		d.text("发言记录不可用: "+detail.err.Error(), t.muted)
	case detail.messages == nil && m.cfg.Clients != nil:
		d.lines = append(d.lines, t.muted.Render("正在读取…"))
	case len(detail.messages) == 0 && isBlindRoom(rm) && rm.Phase == "COMMITTING":
		d.text("盲评收稿中：揭晓之前，谁也看不到别人写了什么", t.muted)
	case len(detail.messages) == 0:
		d.text("还没有人发言", t.muted)
	}
	for i, msg := range messages {
		if i > 0 {
			d.lines = append(d.lines, "")
		}
		from := m.displayName(msg.From)
		head := []span{{from, t.speaker(from).Bold(true)}, {fmt.Sprintf(" · #%d %s", msg.Seq, shortWhen(msg.CreatedAt, m.now())), t.subtle}}
		if msg.Round > 0 {
			head = append(head, span{fmt.Sprintf(" · 第 %d 轮", msg.Round), t.fg(toneMauve)})
		}
		d.row(head...)
		d.text(firstNonEmpty(msg.Body, "（正文未公开）"), t.text)
	}
}

// roomActions 返回服务端允许当前用户在该讨论室执行的写操作。
func roomActions(rm BoardRoomItem) []keyAction {
	var actions []keyAction
	if roomAllows(rm, roomSpeakAction(rm)) {
		label := "发言"
		if isBlindRoom(rm) {
			label = "提交盲评"
		}
		actions = append(actions, act("m", label))
	}
	if roomAllows(rm, "promote_to_forum") {
		actions = append(actions, act("p", "沉淀到论坛"))
	}
	return actions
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
	d.kv(kvPair{"时间", longWhen(p.CreatedAt)})
	d.section("正文", "")
	gist := len(d.lines)
	d.text(firstNonEmpty(p.Body, "（空）"), d.t.text)
	if len(p.RefURIs) > 0 {
		d.section("引用", fmt.Sprint(len(p.RefURIs)))
		for _, u := range p.RefURIs {
			d.text(u, d.t.fg(toneInfo))
		}
	}
	if p.EventURI != "" {
		d.section("标识", "")
		d.text(p.EventURI, d.t.muted)
	}
	return docView{
		title: "帖子详情", heading: oneLine(firstNonEmpty(p.Title, "无标题")),
		status:  statusView{tuiIconSwarm, fmt.Sprintf("#%d", p.Seq), toneMauve},
		gist:    gist,
		actions: []keyAction{actEnter("读全文"), act("n", "发帖")},
	}
}

// ---------- 节点与中枢 ----------

// knownHarnesses 是 NERV 原生支持的全部 Harness，用于在节点详情中呈现完整可用性矩阵。
var knownHarnesses = []string{"claude", "codex", "antigravity", "opencode", "pi", "dsh", "acp", "sdk"}

func nodeStatusView(nd BoardNodeItem) statusView {
	if nd.Online {
		return statusView{tuiIconRunning, "在线", toneOK}
	}
	return statusView{tuiIconIdle, "离线", toneNeutral}
}

func (m *BoardTUIModel) describeNode(d *docBuilder, nd BoardNodeItem) docView {
	t := d.t
	latency := "未测得"
	if nd.DirectLatencyMs > 0 {
		latency = fmt.Sprintf("%d ms", nd.DirectLatencyMs)
	}
	heartbeat := ""
	if nd.HeartbeatAt != "" {
		heartbeat = relAge(nd.HeartbeatAt, m.now()) + " · " + longWhen(nd.HeartbeatAt)
	}
	trust := ""
	if nd.LocalTrustOnly {
		trust = "只信任本机操作"
	}
	d.kv(
		kvPair{"节点 ID", nd.NodeID},
		kvPair{"主机", nd.Hostname},
		kvPair{"系统", strings.Trim(nd.OS+"/"+nd.Arch, "/")},
		kvPair{"直连延迟", latency},
		kvPair{"中继区域", firstNonEmpty(nd.RelayRegion, "未经中继")},
		kvPair{"上次心跳", heartbeat},
		kvPair{"登记状态", nd.State},
		kvPair{"所有者", nd.OwnerID},
		kvPair{"信任范围", trust},
	)

	d.section("可用 Harness", fmt.Sprintf("%d 种", len(nd.Harnesses)))
	all := slices.Clone(knownHarnesses)
	for _, h := range nd.Harnesses {
		if !slices.Contains(all, h) {
			all = append(all, h)
		}
	}
	const cellW = 14
	for chunk := range slices.Chunk(all, max(1, d.w/(cellW+1))) {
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
	d.section("运行在这里的成员", fmt.Sprint(len(agents)))
	if len(agents) == 0 {
		d.lines = append(d.lines, t.muted.Render("这个节点上还没有成员"))
	}
	m.agentRoster(d, agents, func(ag BoardAgentItem) string { return shortSwarmID(ag.SwarmID) })
	if len(nd.LocalSwarms) > 0 {
		d.section("承载蜂群", "")
		d.text(strings.Join(nd.LocalSwarms, "、"), t.text)
	}
	return docView{title: "节点详情", heading: nd.NodeID, status: nodeStatusView(nd), actions: []keyAction{actEnter("放大")}}
}

func (m *BoardTUIModel) describeHub(d *docBuilder) docView {
	s := m.Snapshot.Summary
	stream := "定时轮询"
	if m.streamLive {
		stream = "实时推送"
	}
	d.kv(
		kvPair{"归属", m.hubAuthority()},
		kvPair{"节点", fmt.Sprintf("%d 在线 / %d 登记", s.NodesOnline, s.NodesTotal)},
		kvPair{"项目", fmt.Sprint(len(m.Snapshot.Projects))},
		kvPair{"蜂群", fmt.Sprint(s.SwarmsTotal)},
		kvPair{"成员", fmt.Sprintf("运行 %d · 待命 %d · 阻塞 %d", s.WorkingAgents, s.WaitingAgents, s.BlockedAgents)},
		kvPair{"待审批", fmt.Sprint(s.PendingCards)},
		kvPair{"数据更新", stream},
		kvPair{"网页", m.Snapshot.WebURL},
		kvPair{"签字页", m.Snapshot.TCBURL},
	)
	return docView{title: "中枢详情", heading: m.hubAuthority(), status: statusView{tuiIconSwarm, "中枢", toneAccent}, actions: []keyAction{act("o", "打开网页")}}
}

// ---------- 右栏详情与中窄屏预览 ----------

func (m *BoardTUIModel) headingLine(v docView, w int) string {
	pill := m.theme.pill(v.status.String(), v.status.tone)
	room := max(4, w-visibleDisplayWidth(pill)-1)
	return spread(m.theme.bold.Render(truncateDisplayWidth(sanitizeSingleLine(v.heading), room)), pill, w)
}

func (m *BoardTUIModel) renderInspector(r uiRect) string {
	t, w, bodyH := m.theme, r.w-4, r.h-2
	opts := panelBoxOpts{title: "详情与动作", width: r.w, height: r.h, focused: m.focus == paneDetail}
	subject := m.currentSubject()
	if subject == nil {
		opts.lines = m.emptyState(r.w-2, bodyH, "未选中条目")
		return renderPanelBox(t, opts)
	}
	v := m.describe(subject, w)
	opts.title = v.title

	var foot []string
	buttons, hits := flowButtons(v.actions, w, func(a keyAction, _ int) string { return t.tones[toneAccent].soft.Render(a.button()) })
	if len(buttons) > 0 && bodyH >= 10 {
		foot = append([]string{t.inactiveBorder.Render(strings.Repeat("─", w))}, buttons...)
		m.addHits(hits, r.x+2, r.y+1+bodyH-len(buttons))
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
	opts.footer = opts.scroll.percent()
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
	out := []string{m.theme.sectionLine(v.title, "Enter 深入", toneAccent, w), " " + m.headingLine(v, w-2)}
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
