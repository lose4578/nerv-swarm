package clitui

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

type modalKind int

const (
	modalNone    modalKind = iota
	modalHelp              // 快捷键速查
	modalDetail            // 只读详情 / 白盒归因
	modalTCB               // 高敏卡验签指引（只读，禁止直批）
	modalApprove           // 普通卡直批
	modalForm              // 通用表单
)

type confirmActionKind int

const (
	confirmCancelTurn confirmActionKind = iota
	confirmKillAgent
	confirmRespawnAgent
	confirmEmergencyStop
	confirmResumeStop
)

// tuiModalState 管理居中 Modal 的内容、滚动与点击区。
type tuiModalState struct {
	kind    modalKind
	title   string
	tone    uiTone
	errText string
	scroll  int

	subject        any                              // 正在查看的对象，随快照刷新
	render         func(t tuiTheme, w int) []string // 非对象类只读正文（归因）
	explainAgentID string
	agent          *BoardAgentItem // 归因弹窗关联的 Agent，供 s/c/x/R/f 直达

	card    BoardInboxCard
	approve bool
	remark  textinput.Model

	form modalFormState

	rect    uiRect
	buttons []keyHit
}

func (s *tuiModalState) isOpen() bool { return s.kind != modalNone }

func (s *tuiModalState) close() { *s = tuiModalState{} }

// ---------- 通用表单 ----------

type fieldKind int

const (
	fieldInput fieldKind = iota
	fieldArea
	fieldChoice
)

type formField struct {
	kind    fieldKind
	label   string
	input   textinput.Model
	area    textarea.Model
	options []string
	choice  int
}

func (f *formField) value() string {
	switch f.kind {
	case fieldArea:
		return strings.TrimSpace(f.area.Value())
	case fieldChoice:
		return f.options[f.choice]
	default:
		return strings.TrimSpace(f.input.Value())
	}
}

func (f *formField) setFocus(on bool) tea.Cmd {
	switch {
	case f.kind == fieldArea && on:
		return f.area.Focus()
	case f.kind == fieldArea:
		f.area.Blur()
	case f.kind == fieldInput && on:
		return f.input.Focus()
	case f.kind == fieldInput:
		f.input.Blur()
	}
	return nil
}

// modalFormState 是全部写操作共用的表单：submit 返回错误文案时保持弹窗与已输入内容。
type modalFormState struct {
	intro      func(d *docBuilder)
	fields     []formField
	focus      int
	quick      bool // 字段均为可选补充：任意字段按 Enter 直接提交
	submitText string
	submit     func(v []string) (tea.Cmd, string)
}

func (f *modalFormState) hasArea() bool {
	return slices.ContainsFunc(f.fields, func(fd formField) bool { return fd.kind == fieldArea })
}

func (f *modalFormState) moveFocus(delta int) tea.Cmd {
	f.fields[f.focus].setFocus(false)
	f.focus = (f.focus + delta + len(f.fields)) % len(f.fields)
	return f.fields[f.focus].setFocus(true)
}

func newConfiguredTextInput(placeholder string, limit int, isDark bool) textinput.Model {
	ti := textinput.New()
	ti.Prompt = ""
	ti.Placeholder = placeholder
	ti.CharLimit = limit
	ti.SetStyles(textinput.DefaultStyles(isDark))
	return ti
}

// inputView 按列宽渲染单行输入框。textinput 设宽后按「列宽」切片「字符」来填充占位符，
// 中文占位符会因此混入 NUL，故空值时不设宽，由外层统一补齐；重设光标使视口按新宽度重算。
func inputView(ti *textinput.Model, w int) string {
	if ti.Value() == "" {
		w = 0
	}
	ti.SetWidth(w)
	ti.SetCursor(ti.Position())
	return ti.View()
}

func newConfiguredTextarea(placeholder string, height int, isDark bool) textarea.Model {
	ta := textarea.New()
	ta.Prompt = ""
	ta.Placeholder = placeholder
	ta.SetHeight(height)
	ta.ShowLineNumbers = false
	st := textarea.DefaultStyles(isDark)
	st.Focused.CursorLine = lipgloss.NewStyle() // 透明底：不为光标行铺底色
	ta.SetStyles(st)
	return ta
}

func (m *BoardTUIModel) inputField(label, placeholder, value string, limit int) formField {
	ti := newConfiguredTextInput(placeholder, limit, m.isDark)
	ti.SetValue(value)
	return formField{kind: fieldInput, label: label, input: ti}
}

func (m *BoardTUIModel) areaField(label, placeholder string, height int) formField {
	return formField{kind: fieldArea, label: label, area: newConfiguredTextarea(placeholder, height, m.isDark)}
}

func (m *BoardTUIModel) openForm(title string, tn uiTone, form modalFormState) tea.Cmd {
	m.modal = tuiModalState{kind: modalForm, title: title, tone: tn, form: form}
	return m.modal.form.fields[form.focus].setFocus(true)
}

func (m *BoardTUIModel) submitForm() tea.Cmd {
	form := &m.modal.form
	values := make([]string, len(form.fields))
	for i := range form.fields {
		values[i] = form.fields[i].value()
	}
	cmd, errText := form.submit(values)
	if errText != "" {
		m.modal.errText = errText
		return nil
	}
	m.modal.close()
	return cmd
}

// pending 展示「正在…」提示；操作结果返回时由结果 Toast 覆盖，因此无需单独的超时清除命令。
func (m *BoardTUIModel) pending(text string) {
	_ = m.showToast(toastInfo, text)
}

// ---------- 打开各类 Modal ----------

func (m *BoardTUIModel) openHelpModal() {
	m.modal = tuiModalState{kind: modalHelp, title: "快捷键速查", tone: toneAccent}
}

func (m *BoardTUIModel) openSubjectModal(subject any) {
	m.modal = tuiModalState{kind: modalDetail, tone: toneAccent, subject: subject}
}

func explainRenderer(kvs []kvPair, err error) func(tuiTheme, int) []string {
	return func(t tuiTheme, w int) []string {
		d := &docBuilder{t: t, w: w}
		if err != nil {
			d.callout(toneDanger, "查询白盒归因失败", err.Error())
		}
		d.kv(kvs...)
		return d.lines
	}
}

func (m *BoardTUIModel) openExplainModal(ag BoardAgentItem) tea.Cmd {
	m.modal = tuiModalState{
		kind: modalDetail, tone: toneAccent, title: "白盒归因 · " + ag.Name,
		agent: &ag, explainAgentID: ag.AgentID,
		render: func(t tuiTheme, _ int) []string { return []string{t.muted.Render("正在查询归因证据链…")} },
	}
	return cmdExplainAgent(m.ctx, m.cfg.Clients, ag)
}

// openInboxModal 按卡片安全等级分流：高敏/在场/多签卡只进入验签指引，绝不提供直批入口。
func (m *BoardTUIModel) openInboxModal(card BoardInboxCard, approve bool) {
	code := firstNonEmpty(card.ShortCode, card.CardID, card.ItemID)
	switch {
	case card.RequiresTCB:
		m.modal = tuiModalState{kind: modalTCB, tone: toneDanger, title: tuiIconBlocked + " 在场验签 · " + code, card: card}
	case card.CardID == "":
		m.openSubjectModal(card) // 运行时阻塞告警没有审批卡，只能查看
	case card.Kind == "QUESTION":
		m.openForm("回答提问 · "+code, toneInfo, modalFormState{
			intro:      func(d *docBuilder) { m.cardParams(d, card) },
			fields:     []formField{m.areaField("回复正文", "输入回复，将直接送达等待中的 Agent", 4)},
			submitText: "提交回复",
			submit: func(v []string) (tea.Cmd, string) {
				if v[0] == "" {
					return nil, "回复正文不能为空"
				}
				m.pending("正在提交回复…")
				return cmdAnswerQuestionCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, v[0]), ""
			},
		})
	default:
		ti := newConfiguredTextInput("可选备注", 120, m.isDark)
		ti.Focus()
		m.modal = tuiModalState{kind: modalApprove, tone: toneWarn, title: "审批 · " + code, card: card, approve: approve, remark: ti}
	}
}

// openComposeModal 响应 m：会议室视图发言、论坛视图发帖，其余视图向当前群发板消息。
func (m *BoardTUIModel) openComposeModal() tea.Cmd {
	if m.focus != paneSidebar {
		switch m.ActiveTab {
		case tabRooms:
			return m.openRoomSpeakModal()
		case tabForum:
			return m.openForumPostModal()
		}
	}
	return m.openPostMessageModal()
}

// openCreateModal 响应 n：会议室视图建房、论坛视图发帖，其余视图拉起 Worker。
func (m *BoardTUIModel) openCreateModal() tea.Cmd {
	if m.focus != paneSidebar {
		switch m.ActiveTab {
		case tabRooms:
			return m.openCreateRoomModal()
		case tabForum:
			return m.openForumPostModal()
		}
	}
	return m.openSpawnAgentModal()
}

func (m *BoardTUIModel) defaultPostChannel() string {
	if m.boardChannel != "" && !isDMChannel(m.boardChannel) {
		return m.boardChannel
	}
	for _, msg := range slices.Backward(m.swarmMessages()) {
		if !isDMChannel(msg.Channel) {
			return channelName(msg.Channel)
		}
	}
	return "general"
}

func liveAgents(agents []BoardAgentItem) []BoardAgentItem {
	return slices.DeleteFunc(slices.Clone(agents), func(ag BoardAgentItem) bool { return ag.State == "DEAD" })
}

func agentNames(agents []BoardAgentItem) []string {
	names := make([]string, len(agents))
	for i, ag := range agents {
		names[i] = ag.Name
	}
	return names
}

func (m *BoardTUIModel) openPostMessageModal() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.showToast(toastWarn, "当前无可用 Swarm，无法发消息")
	}
	scopeRef := boardScopeForSnapshotSwarm(m.Snapshot, m.SelectedSwarm, m.cfg.Global.Issuer)
	members := agentNames(liveAgents(m.swarmAgents()))
	return m.openForm("发送板面消息 · "+m.SelectedSwarm, toneAccent, modalFormState{
		intro: func(d *docBuilder) {
			if len(members) > 0 {
				d.kvStyled("可 @", "@"+strings.Join(members, " @"), d.t.strong(toneAccent))
			}
		},
		fields: []formField{
			m.inputField("频道", "留空为 general", m.defaultPostChannel(), 40),
			m.areaField("正文", "正文中的 @成员 会唤醒对应 Agent", 5),
		},
		focus: 1, submitText: "发送",
		submit: func(v []string) (tea.Cmd, string) {
			if v[1] == "" {
				return nil, "消息正文不能为空"
			}
			m.pending("正在发送消息…")
			return cmdPostMessage(m.ctx, m.cfg.Clients, m.cfg.Global, scopeRef, strings.TrimPrefix(v[0], "#"), v[1]), ""
		},
	})
}

func (m *BoardTUIModel) openSpawnAgentModal() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.showToast(toastWarn, "请先选择一个 Swarm")
	}
	sid := m.SelectedSwarm
	return m.openForm("拉起 Agent · "+sid, toneAccent, modalFormState{
		intro: func(d *docBuilder) {
			d.kv(kvPair{"目录", firstNonEmpty(m.cfg.Cwd, "服务端默认")})
			d.lines = append(d.lines, d.t.muted.Render("留空项由服务端继承默认值"))
		},
		fields: []formField{
			m.inputField("名称", "自动生成", "", 48),
			m.inputField("驱动", "claude / codex / antigravity / opencode / pi …", "", 32),
			m.inputField("角色", "worker / verifier / coordinator / monitor", "worker", 32),
			m.inputField("模型", "继承默认", "", 64),
			m.inputField("节点", "继承默认", "", 64),
			m.inputField("初始任务", "留空则等待分配", "", 400),
		},
		submitText: "拉起",
		submit: func(v []string) (tea.Cmd, string) {
			m.pending("正在向 " + sid + " 拉起 Agent…")
			return cmdSpawnAgent(m.ctx, m.cfg.Clients, m.cfg.Global, sid, m.cfg.Cwd, v[0], v[1], v[2], v[3], v[4], v[5]), ""
		},
	})
}

func (m *BoardTUIModel) openSteerAgentModal(ag BoardAgentItem) tea.Cmd {
	return m.openForm("引导 · "+ag.Name, toneWarn, modalFormState{
		intro: func(d *docBuilder) {
			d.kv(kvPair{"目标", ag.AgentID}, kvPair{"驱动", harnessModel(ag)})
			if h := strings.ToLower(ag.Harness); h == "acp" || h == "antigravity" {
				d.callout(toneWarn, "该驱动不支持运行中引导", "可改用 c 取消当前轮后重新下发。")
			}
		},
		fields: []formField{m.areaField("引导内容", "输入纠偏或补充指令", 5)}, submitText: "发送引导",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "引导内容不能为空"
			}
			m.pending("正在向 " + ag.Name + " 发送引导…")
			return cmdSteerAgent(m.ctx, m.cfg.Clients, m.cfg.Global, ag, v[0]), ""
		},
	})
}

// openConfirmModal 打开二次确认：不可逆操作必须输入口令，其余操作可选填原因后直接 Enter。
func (m *BoardTUIModel) openConfirmModal(kind confirmActionKind, ag BoardAgentItem, swarmID string) tea.Cmd {
	clients, g := m.cfg.Clients, m.cfg.Global
	reason := func() []formField { return []formField{m.inputField("原因", "可选", "", 120)} }
	switch kind {
	case confirmCancelTurn:
		return m.openForm("取消当前轮 · "+ag.Name, toneWarn, modalFormState{
			intro:  func(d *docBuilder) { d.text("取消该 Agent 正在进行的回合，Agent 本身保留。", d.t.text) },
			fields: reason(), submitText: "取消当前轮",
			submit: func(v []string) (tea.Cmd, string) {
				m.pending("正在取消 " + ag.Name + " 当前轮…")
				return cmdCancelTurn(m.ctx, clients, g, ag, v[0]), ""
			},
		})
	case confirmRespawnAgent:
		return m.openForm("重拉 Agent · "+ag.Name, toneWarn, modalFormState{
			intro:  func(d *docBuilder) { d.text("基于最近一次交接快照重新拉起该 Agent。", d.t.text) },
			fields: reason(), submitText: "重拉",
			submit: func(v []string) (tea.Cmd, string) {
				m.pending("正在重拉 " + ag.Name + "…")
				return cmdRespawnAgent(m.ctx, clients, g, ag, v[0]), ""
			},
		})
	case confirmKillAgent:
		return m.openForm("终止 Agent · "+ag.Name, toneDanger, modalFormState{
			intro: func(d *docBuilder) {
				d.callout(toneDanger, tuiIconBlocked+" 不可逆操作",
					fmt.Sprintf("将永久终止 %s（%s）并删除其托管工作树 %s。", ag.Name, ag.AgentID, firstNonEmpty(ag.Worktree, "（无）")))
			},
			fields: []formField{m.inputField("确认", "输入 kill 或 "+ag.Name, "", 64)}, submitText: "终止",
			submit: func(v []string) (tea.Cmd, string) {
				if !strings.EqualFold(v[0], "kill") && v[0] != ag.Name {
					return nil, "确认未通过：请输入 kill 或 " + ag.Name
				}
				m.pending("正在终止 " + ag.Name + "…")
				return cmdKillAgent(m.ctx, clients, g, ag, "tui-kill-confirmed"), ""
			},
		})
	case confirmEmergencyStop:
		return m.openForm("急停 Swarm · "+swarmID, toneDanger, modalFormState{
			intro: func(d *docBuilder) {
				d.callout(toneDanger, tuiIconBlocked+" 全群急停", "立即冻结该群全部成员并下发停止锁，需按 U 显式解除后才能恢复。")
			},
			fields: []formField{m.inputField("确认", "输入 stop", "", 64)}, submitText: "急停",
			submit: func(v []string) (tea.Cmd, string) {
				if !strings.EqualFold(v[0], "stop") && v[0] != swarmID {
					return nil, "确认未通过：请输入 stop 或 " + swarmID
				}
				m.pending("正在急停 " + swarmID + "…")
				return cmdEmergencyStop(m.ctx, clients, g, swarmID, "tui-stop-confirmed"), ""
			},
		})
	default:
		epoch := ""
		if ep := m.stopEpochBySwarm[swarmID]; ep > 0 {
			epoch = strconv.FormatUint(ep, 10)
		}
		return m.openForm("解除急停锁 · "+swarmID, toneWarn, modalFormState{
			fields: []formField{
				m.inputField("停止代次", "stop_epoch，未知可留空", epoch, 24),
				m.inputField("原因", "可选", "", 120),
			},
			quick: true, submitText: "解除急停",
			submit: func(v []string) (tea.Cmd, string) {
				var ep uint64
				if v[0] != "" {
					parsed, err := strconv.ParseUint(v[0], 10, 64)
					if err != nil {
						return nil, "停止代次必须为非负整数"
					}
					ep = parsed
				}
				m.pending("正在解除 " + swarmID + " 停止锁…")
				return cmdResumeAfterStop(m.ctx, clients, g, swarmID, ep, v[1]), ""
			},
		})
	}
}

// ---------- 会议室与论坛表单 ----------

func (m *BoardTUIModel) selectedRoom() (BoardRoomItem, bool) {
	rm, ok := m.currentSubject().(BoardRoomItem)
	return rm, ok
}

func (m *BoardTUIModel) openRoomSpeakModal() tea.Cmd {
	rm, ok := m.selectedRoom()
	if !ok {
		return m.showToast(toastWarn, "请先选中一个会议室，或按 n 新建")
	}
	blind := isBlindRoom(rm)
	if !roomAllows(rm, roomSpeakAction(rm)) {
		switch {
		case rm.Closed:
			return m.showToast(toastWarn, "会议室已关闭，仅可查看记录")
		case blind && rm.MyCommitRef != "":
			return m.showToast(toastWarn, "本轮盲稿已提交，首交即定不可修改")
		case blind:
			return m.showToast(toastWarn, "当前没有可由你提交的盲评轮")
		default:
			return m.showToast(toastWarn, "你没有该会议室的发言权限")
		}
	}
	title, label, submit := "会议室发言", "发言内容", "发送"
	if blind {
		title, label, submit = fmt.Sprintf("提交盲稿 · 第 %d 轮", rm.Round), "立场正文", "提交盲稿"
	}
	return m.openForm(title, toneAccent, modalFormState{
		intro: func(d *docBuilder) {
			d.kv(kvPair{"主题", rm.Topic})
			if blind {
				d.callout(toneWarn, "首交即定", "提交后本轮内不可修改或撤回，揭晓前对其他人保持密封。")
			}
		},
		fields: []formField{m.areaField(label, "输入正文", 6)}, submitText: submit,
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "正文不能为空"
			}
			m.pending("正在提交到会议室…")
			return cmdSpeakInRoom(m.ctx, m.cfg.Clients, m.cfg.Global, rm, v[0]), ""
		},
	})
}

const (
	roomModeFree  = "自由讨论"
	roomModeBlind = "独立盲评"
)

func (m *BoardTUIModel) openCreateRoomModal() tea.Cmd {
	sw, ok := m.currentSwarm()
	if !ok {
		return m.showToast(toastWarn, "请先选择一个 Swarm")
	}
	members := m.swarmAgents()
	return m.openForm("新建会议室 · "+firstNonEmpty(sw.ProjectName, sw.ProjectID), toneAccent, modalFormState{
		intro: func(d *docBuilder) {
			d.lines = append(d.lines, d.t.muted.Render("你将作为主持人入场；盲评会立即开启第 1 轮，限时 5 分钟"))
		},
		fields: []formField{
			m.inputField("主题", "讨论或评审的问题", "", 200),
			{kind: fieldChoice, label: "节奏", options: []string{roomModeFree, roomModeBlind}},
			m.inputField("参会成员", "Agent 名称，逗号分隔", strings.Join(agentNames(liveAgents(members)), ", "), 600),
		},
		submitText: "创建",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "主题不能为空"
			}
			spec := roomSpec{projectID: sw.ProjectID, topic: v[0], blind: v[1] == roomModeBlind}
			for _, name := range splitCSV(strings.ReplaceAll(v[2], "，", ",")) {
				name = strings.TrimPrefix(name, "@")
				i := slices.IndexFunc(members, func(ag BoardAgentItem) bool { return ag.Name == name || ag.AgentID == name })
				if i < 0 {
					return nil, "当前群没有名为 " + name + " 的 Agent"
				}
				if !slices.ContainsFunc(spec.members, func(ag BoardAgentItem) bool { return ag.AgentID == members[i].AgentID }) {
					spec.members = append(spec.members, members[i])
				}
			}
			if spec.blind && len(spec.members) == 0 {
				return nil, "盲评室至少需要 1 名投票成员"
			}
			m.pending("正在新建会议室…")
			return cmdCreateRoom(m.ctx, m.cfg.Clients, m.cfg.Global, spec), ""
		},
	})
}

func (m *BoardTUIModel) openPromoteRoomModal() tea.Cmd {
	rm, ok := m.selectedRoom()
	if !ok {
		return m.showToast(toastWarn, "请先选中一个会议室")
	}
	if !roomAllows(rm, "promote_to_forum") {
		return m.showToast(toastWarn, "该会议室当前不可毕业（盲评需先揭晓，且仅主持人可操作）")
	}
	authority, _, _, err := parseScopeRefLocal(rm.RoomScopeRef)
	if err != nil {
		return m.showToast(toastErr, err.Error())
	}
	return m.openForm("毕业沉淀到论坛", toneMauve, modalFormState{
		intro: func(d *docBuilder) { d.kv(kvPair{"会议室", rm.Topic}) },
		fields: []formField{
			m.inputField("标题", "帖子标题", rm.Topic, 200),
			m.areaField("结论", "沉淀到论坛的总结正文", 5),
			m.inputField("目标论坛", "forum://<authority>/global/1", fmt.Sprintf("forum://%s/global/1", authority), 200),
		},
		focus: 1, submitText: "毕业沉淀",
		submit: func(v []string) (tea.Cmd, string) {
			if v[1] == "" {
				return nil, "结论正文不能为空"
			}
			if _, kind, _, err := parseScopeRefLocal(v[2]); err != nil || !strings.HasPrefix(kind, "forum_") {
				return nil, "目标论坛必须为 forum://<authority>/global/1 或 forum://<authority>/project.<id>/1"
			}
			m.pending("正在毕业沉淀…")
			return cmdPromoteRoom(m.ctx, m.cfg.Clients, m.cfg.Global, rm.RoomScopeRef, v[2], v[0], v[1]), ""
		},
	})
}

func (m *BoardTUIModel) openForumPostModal() tea.Cmd {
	return m.openForm("发布论坛新帖", toneMauve, modalFormState{
		fields: []formField{
			m.inputField("标题", "一句话概括结论或问题", "", 200),
			m.areaField("正文", "输入帖子正文", 6),
			m.inputField("引用", "可选，规范 URI，逗号分隔", "", 600),
		},
		submitText: "发布",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" || v[1] == "" {
				return nil, "标题与正文均不能为空"
			}
			m.pending("正在发布论坛新帖…")
			return cmdPostForum(m.ctx, m.cfg.Clients, m.cfg.Global, v[0], v[1], splitCSV(v[2])), ""
		},
	})
}

// ---------- Modal 键盘 ----------

// updateModal 处理 Modal 打开期间的全部键盘事件（阻止穿透至主列表）。
func (m *BoardTUIModel) updateModal(msg tea.KeyPressMsg) tea.Cmd {
	if cmd, handled := m.modalKey(msg.String()); handled {
		return cmd
	}
	return m.updateModalInput(msg)
}

func (m *BoardTUIModel) pressModalKey(key string) tea.Cmd {
	cmd, _ := m.modalKey(key)
	return cmd
}

func (m *BoardTUIModel) modalKey(ks string) (cmd tea.Cmd, handled bool) {
	switch ks {
	case "ctrl+c":
		return tea.Quit, true
	case "esc":
		m.modal.close()
		return nil, true
	}
	switch m.modal.kind {
	case modalHelp, modalDetail:
		return m.readerKey(ks), true
	case modalTCB:
		return m.tcbKey(ks), true
	case modalApprove:
		return m.approveKey(ks)
	default:
		return m.formKey(ks)
	}
}

func (m *BoardTUIModel) modalAgent() (BoardAgentItem, bool) {
	if m.modal.agent != nil {
		return *m.modal.agent, true
	}
	ag, ok := m.modal.subject.(BoardAgentItem)
	return ag, ok
}

func (m *BoardTUIModel) scrollModal(ks string) {
	switch ks {
	case "j", "down":
		m.modal.scroll++
	case "k", "up":
		m.modal.scroll--
	case "pgdown", "ctrl+d", "space":
		m.modal.scroll += 8
	case "pgup", "ctrl+u":
		m.modal.scroll -= 8
	case "g", "home":
		m.modal.scroll = 0
	case "G", "end":
		m.modal.scroll = 1 << 20
	}
}

// readerKey 处理只读弹窗：滚动、关闭，以及对象详情内的直达操作。
func (m *BoardTUIModel) readerKey(ks string) tea.Cmd {
	switch ks {
	case "q", "enter", "?":
		m.modal.close()
		return nil
	case "s", "c", "x", "R", "e":
		if ag, ok := m.modalAgent(); ok {
			return m.openAgentAction(ks, ag)
		}
		return nil
	case "f":
		if ag, ok := m.modalAgent(); ok && m.cfg.OnFocusAgentPane != nil {
			m.modal.close()
			return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
		}
		return nil
	case "m", "n", "p":
		if m.modal.kind == modalDetail && slices.ContainsFunc(m.modalActions(), func(a keyAction) bool { return a.key == ks }) {
			m.modal.close()
			return m.handleKey(ks)
		}
		return nil
	}
	m.scrollModal(ks)
	return nil
}

func (m *BoardTUIModel) tcbKey(ks string) tea.Cmd {
	card := m.modal.card
	switch ks {
	case "q":
		m.modal.close()
	case "o":
		if u := buildTCBConfirmURL(m.Snapshot.TCBURL, card.CardID); u != "" {
			return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", u)
		}
		m.modal.errText = "服务端未宣告 TCB 地址，请改用下方 CLI 验签命令"
	case "a", "d", "enter":
		m.modal.errText = "该卡必须在场验签，终端内严禁绕过：按 o 打开确认页，或使用 CLI 验签"
	default:
		m.scrollModal(ks)
	}
	return nil
}

func (m *BoardTUIModel) approveKey(ks string) (tea.Cmd, bool) {
	switch ks {
	case "tab", "shift+tab", "left", "right":
		m.modal.approve = !m.modal.approve
		return nil, true
	case "enter", "ctrl+s":
		card, approve, remark := m.modal.card, m.modal.approve, m.modal.remark.Value()
		m.modal.close()
		m.pending("正在提交审批决策…")
		return cmdDecideInboxCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, approve, remark), true
	}
	return nil, false
}

func (m *BoardTUIModel) formKey(ks string) (tea.Cmd, bool) {
	form := &m.modal.form
	field := &form.fields[form.focus]
	switch ks {
	case "ctrl+s", "ctrl+enter", "alt+enter":
		return m.submitForm(), true
	case "tab":
		return form.moveFocus(1), true
	case "shift+tab":
		return form.moveFocus(-1), true
	}
	if field.kind == fieldArea {
		return nil, false
	}
	switch ks {
	case "down":
		return form.moveFocus(1), true
	case "up":
		return form.moveFocus(-1), true
	case "enter":
		if !form.quick && form.focus < len(form.fields)-1 {
			return form.moveFocus(1), true
		}
		return m.submitForm(), true
	case "left", "right", "space":
		if field.kind == fieldChoice {
			field.choice = (field.choice + 1) % len(field.options)
			return nil, true
		}
	}
	return nil, false
}

// updateModalInput 将按键或粘贴内容送入当前聚焦的输入组件。
func (m *BoardTUIModel) updateModalInput(msg tea.Msg) (cmd tea.Cmd) {
	switch m.modal.kind {
	case modalApprove:
		m.modal.remark, cmd = m.modal.remark.Update(msg)
	case modalForm:
		m.modal.errText = ""
		switch f := &m.modal.form.fields[m.modal.form.focus]; f.kind {
		case fieldArea:
			f.area, cmd = f.area.Update(msg)
		case fieldInput:
			f.input, cmd = f.input.Update(msg)
		}
	}
	return cmd
}

// ---------- Modal 渲染 ----------

func (m *BoardTUIModel) modalActions() []keyAction {
	closeAct := keyAction{key: "esc", hint: "Esc", label: "关闭"}
	switch m.modal.kind {
	case modalDetail:
		if m.modal.subject != nil {
			v := m.describe(m.modal.subject, 40)
			// 弹窗内只保留可直接执行的单键动作
			acts := slices.DeleteFunc(v.actions, func(a keyAction) bool { return a.key == "enter" || a.key == "X" || a.key == "U" || a.key == "w" })
			return append(acts, closeAct)
		}
		acts := []keyAction{act("s", "引导"), act("c", "取消"), act("x", "终止"), act("R", "重拉")}
		if m.cfg.OnFocusAgentPane != nil {
			acts = append(acts, act("f", "聚焦"))
		}
		return append(acts, closeAct)
	case modalTCB:
		return []keyAction{act("o", "打开 TCB 确认页"), closeAct}
	case modalApprove:
		return []keyAction{{key: "enter", hint: "Enter", label: "提交"}, {key: "tab", hint: "Tab", label: "切换"}, {key: "esc", hint: "Esc", label: "取消"}}
	case modalForm:
		form := &m.modal.form
		acts := []keyAction{{key: "ctrl+s", hint: "Ctrl+S", label: form.submitText}}
		if form.quick || (!form.hasArea() && len(form.fields) == 1) {
			acts[0] = keyAction{key: "enter", hint: "Enter", label: form.submitText}
		}
		if len(form.fields) > 1 {
			acts = append(acts, keyAction{key: "tab", hint: "Tab", label: "下一项"})
		}
		return append(acts, keyAction{key: "esc", hint: "Esc", label: "取消"})
	default:
		return []keyAction{closeAct}
	}
}

// modalBody 返回弹窗正文，以及表单聚焦字段的行区间（用于小屏自动滚动到焦点）。
func (m *BoardTUIModel) modalBody(w int) (lines []string, focusFirst, focusLast int) {
	t := m.theme
	d := &docBuilder{t: t, w: w}
	focusFirst = -1
	switch m.modal.kind {
	case modalHelp:
		m.helpBody(d)
	case modalDetail:
		if m.modal.subject == nil {
			d.lines = m.modal.render(t, w)
			break
		}
		v := m.describe(m.modal.subject, w)
		m.modal.title = v.title
		d.lines = append([]string{m.headingLine(v, w), t.inactiveBorder.Render(strings.Repeat("─", w))}, v.lines...)
	case modalTCB:
		m.tcbBody(d)
	case modalApprove:
		m.approveBody(d)
	case modalForm:
		focusFirst, focusLast = m.formBody(d)
	}
	if m.modal.errText != "" {
		d.callout(toneDanger, m.modal.errText, "")
		if m.modal.kind == modalForm {
			focusLast = len(d.lines) - 1
		}
	}
	return d.lines, focusFirst, focusLast
}

func (m *BoardTUIModel) tcbBody(d *docBuilder) {
	c := m.modal.card
	d.callout(toneDanger, tuiIconBlocked+" 需主权在场验签，终端内严禁绕过",
		"请在独立可信端核对下方短码与参数，两端一致后再签字。")
	d.lines = append(d.lines, "")
	if u := buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID); u != "" {
		d.kvStyled("确认页", u, d.t.fg(toneInfo))
	}
	d.kvStyled("CLI", "nervctl device sign --card "+c.CardID, d.t.fg(toneInfo))
	d.kv(m.cardKVs(c)...)
	m.cardParams(d, c)
}

func (m *BoardTUIModel) approveBody(d *docBuilder) {
	c, t := m.modal.card, d.t
	d.kv(m.cardKVs(c)...)
	m.cardParams(d, c)
	if c.LocalTrustOnly {
		d.callout(toneWarn, "LOCAL_TRUST_ONLY", "会话直批，对本机同 UID 进程无防护。")
	}
	yes, no := t.pill("批准", toneNeutral), t.pill("拒绝", toneNeutral)
	if m.modal.approve {
		yes = t.solidPill(tuiIconDone+" 批准", toneOK)
	} else {
		no = t.solidPill(tuiIconDead+" 拒绝", toneDanger)
	}
	d.lines = append(d.lines, "", t.muted.Render(padDisplayWidth("决策", kvLabelWidth))+yes+" "+no)
	d.lines = append(d.lines, t.muted.Render(padDisplayWidth("备注", kvLabelWidth))+inputView(&m.modal.remark, max(8, d.w-kvLabelWidth-1)))
}

func (m *BoardTUIModel) formBody(d *docBuilder) (focusFirst, focusLast int) {
	t, form := d.t, &m.modal.form
	if form.intro != nil {
		form.intro(d)
		d.lines = append(d.lines, "")
	}
	for i := range form.fields {
		f := &form.fields[i]
		first := len(d.lines)
		focused := i == form.focus
		mark, labelSt, boxSt := " ", t.muted, t.inactiveBorder
		if focused {
			mark, labelSt, boxSt = tuiIconBar, t.strong(m.modal.tone), t.fg(m.modal.tone)
		}
		label := labelSt.Render(mark + " " + padDisplayWidth(f.label, kvLabelWidth))
		switch f.kind {
		case fieldArea:
			d.lines = append(d.lines, label, boxSt.Render("╭"+strings.Repeat("─", d.w-2)+"╮"))
			f.area.SetWidth(d.w - 4)
			for _, ln := range strings.Split(f.area.View(), "\n") {
				d.lines = append(d.lines, boxSt.Render("│")+" "+padOrTruncateANSI(ln, d.w-4)+" "+boxSt.Render("│"))
			}
			d.lines = append(d.lines, boxSt.Render("╰"+strings.Repeat("─", d.w-2)+"╯"))
		case fieldChoice:
			row := label
			for j, opt := range f.options {
				if j == f.choice {
					row += t.solidPill(opt, toneAccent) + " "
				} else {
					row += t.pill(opt, toneNeutral) + " "
				}
			}
			d.lines = append(d.lines, row)
		default:
			d.lines = append(d.lines, label+inputView(&f.input, max(6, d.w-kvLabelWidth-3)))
		}
		if focused {
			focusFirst, focusLast = first, len(d.lines)-1
		}
	}
	return focusFirst, focusLast
}

func (m *BoardTUIModel) helpBody(d *docBuilder) {
	groups := []struct {
		title string
		keys  [][2]string
	}{
		{"导航", [][2]string{
			{"Tab Shift+Tab", "切换大块焦点（左栏 / 主工作区 / 右详情栏）"},
			{"↑ ↓ j k", "大块内上下切换条目；右详情栏内滚动"},
			{"← → h l", "大块内切子标签（左栏切 Swarms/Nodes，中栏切 1–6 视图）"},
			{"1 – 6", "直达 Agents / Board / Inbox / Topology / Rooms / Forum"},
			{"g G PgUp PgDn", "跳到首尾 / 翻页"},
			{"[ ]", "上一个 / 下一个 Swarm"},
			{"Enter", "展开完整详情或进入审批"},
			{"/", "实时筛选；论坛中按 Enter 做全文检索"},
			{"r w", "立即刷新 / 打开网页控制台"},
		}},
		{"Agent", [][2]string{
			{"n", "拉起新 Agent"},
			{"s c", "引导 / 取消当前轮"},
			{"x R", "终止（需输入确认）/ 重拉"},
			{"e f", "白盒归因 / 聚焦宿主面板"},
		}},
		{"审批", [][2]string{
			{"a d", "批准 / 拒绝可直批的卡片"},
			{"o", "在浏览器打开 TCB 在场验签页"},
		}},
		{"协作", [][2]string{
			{"m", "发板面消息；Rooms 中为发言，Forum 中为发帖"},
			{", .", "Board 切换频道（< > 同效）"},
			{"t Space", "Topology 切换全局拓扑 / 协作星图"},
			{"n p", "Rooms 新建会议室 / 毕业沉淀到论坛"},
		}},
		{"群控", [][2]string{
			{"X U", "急停当前 Swarm / 解除急停锁"},
			{"? q", "本帮助 / 退出"},
		}},
	}
	keyW := 15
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
	d.text("点击可切换面板、视图、频道、拓扑节点与底部按钮；滚轮只滚动指针所在面板。", d.t.text)
}

// renderModalOverlay 将居中 Modal 叠加到弱化后的主画面之上。
func (m *BoardTUIModel) renderModalOverlay(base string) string {
	t, w, h := m.theme, m.width, m.height
	modalW := min(w-2, 80)
	innerW := modalW - 4

	body, focusFirst, focusLast := m.modalBody(innerW)
	buttons, hits := flowButtons(m.modalActions(), innerW, func(a keyAction, i int) string {
		text := "[ " + a.hint + " " + a.label + " ]"
		if i == 0 && m.modal.kind != modalHelp && a.key != "esc" {
			return t.strong(m.modal.tone).Render(text)
		}
		return t.muted.Render(text)
	})

	const chrome = 3 // 上下边框 + 按钮分隔线
	viewH := clampInt(len(body), 1, max(1, h-2-chrome-len(buttons)))
	modalH := viewH + chrome + len(buttons)
	if focusFirst >= 0 {
		if focusLast >= m.modal.scroll+viewH {
			m.modal.scroll = focusLast - viewH + 1
		}
		m.modal.scroll = min(m.modal.scroll, focusFirst)
	}
	m.modal.scroll = clampInt(m.modal.scroll, 0, max(0, len(body)-viewH))

	lines := make([]string, 0, modalH-2)
	for _, ln := range body[m.modal.scroll:min(len(body), m.modal.scroll+viewH)] {
		lines = append(lines, " "+ln)
	}
	lines = append(lines, t.inactiveBorder.Render(strings.Repeat("─", modalW-2)))
	for _, ln := range buttons {
		lines = append(lines, " "+ln)
	}
	footer := ""
	if len(body) > viewH {
		footer = fmt.Sprintf("%d%%", 100*(m.modal.scroll+viewH)/len(body))
	}
	box := renderPanelBox(t, panelBoxOpts{
		title: m.modal.title, footer: footer, lines: lines, width: modalW, height: modalH,
		focused: true, modal: true, tone: m.modal.tone, scroll: scrollInfo{m.modal.scroll, viewH, len(body)},
	})

	x, y := (w-modalW)/2, (h-modalH)/2
	m.modal.rect = uiRect{x, y, modalW, modalH}
	m.modal.buttons = nil
	for _, hit := range hits {
		hit.x += x + 2
		hit.y += y + modalH - 1 - len(buttons)
		m.modal.buttons = append(m.modal.buttons, hit)
	}

	rows := strings.Split(base, "\n")
	boxRows := strings.Split(box, "\n")
	for i, row := range rows {
		plain := stripANSI(row)
		if i < y || i >= y+modalH {
			if m.toast.level == toastNone || i != h-2 { // Toast 是弹窗内操作的即时反馈，保持原色
				rows[i] = t.dimmed.Render(plain)
			}
			continue
		}
		rows[i] = t.dimmed.Render(sliceColumns(plain, 0, x)) + boxRows[i-y] + t.dimmed.Render(sliceColumns(plain, x+modalW, w-x-modalW))
	}
	return strings.Join(rows, "\n")
}
