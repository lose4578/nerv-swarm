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

// 本文件是行动表单层：全部写操作共用同一种悬浮表单，可叠在底层工作台或任意大卡之上。

type confirmActionKind int

const (
	confirmCancelTurn confirmActionKind = iota
	confirmKillAgent
	confirmRespawnAgent
	confirmEmergencyStop
	confirmResumeStop
)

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
	when    string // 非空时仅在首个字段取该值时显示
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

// formState 是表单卡的内容：submit 返回错误文案时保持卡片与已输入内容。
type formState struct {
	title      string
	intro      func(d *docBuilder)
	fields     []formField
	focus      int
	quick      bool // 字段均为可选补充：任意单行字段按 Enter 直接提交
	submitText string
	submit     func(v []string) (tea.Cmd, string)
	errText    string
}

func (f *formState) visible(i int) bool {
	return f.fields[i].when == "" || f.fields[i].when == f.fields[0].value()
}

func (f *formState) visibleCount() int {
	n := 0
	for i := range f.fields {
		if f.visible(i) {
			n++
		}
	}
	return n
}

func (f *formState) focusOn(i int) tea.Cmd {
	f.fields[f.focus].setFocus(false)
	f.focus = i
	return f.fields[i].setFocus(true)
}

func (f *formState) moveFocus(delta int) tea.Cmd {
	next := f.focus
	for {
		next = (next + delta + len(f.fields)) % len(f.fields)
		if f.visible(next) {
			return f.focusOn(next)
		}
	}
}

// enterSubmits 判断在当前字段按 Enter 是直接提交还是前往下一项。
func (f *formState) enterSubmits() bool {
	if f.quick {
		return true
	}
	for i := f.focus + 1; i < len(f.fields); i++ {
		if f.visible(i) {
			return false
		}
	}
	return true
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

func (m *BoardTUIModel) openForm(tn uiTone, form formState) tea.Cmd {
	ly := &overlayLayer{kind: layerForm, tone: tn, form: form}
	m.pushLayer(ly)
	return ly.form.focusOn(form.focus)
}

func (m *BoardTUIModel) submitForm(ly *overlayLayer) tea.Cmd {
	values := make([]string, len(ly.form.fields))
	for i := range ly.form.fields {
		values[i] = ly.form.fields[i].value()
	}
	cmd, errText := ly.form.submit(values)
	if errText != "" {
		ly.form.errText = errText
		return nil
	}
	m.popLayer()
	return cmd
}

// pending 展示「正在…」提示；操作结果返回时由结果提示覆盖，因此无需单独的超时清除命令。
func (m *BoardTUIModel) pending(text string) {
	_ = m.showToast(toastInfo, text)
}

// ---------- 按键与点击 ----------

func (m *BoardTUIModel) formKey(ly *overlayLayer, ks string, msg tea.Msg) tea.Cmd {
	form := &ly.form
	field := &form.fields[form.focus]
	switch ks {
	case "ctrl+s", "ctrl+enter", "alt+enter":
		return m.submitForm(ly)
	case "tab":
		return form.moveFocus(1)
	case "shift+tab":
		return form.moveFocus(-1)
	}
	if field.kind == fieldArea {
		return m.updateFormInput(ly, msg)
	}
	switch ks {
	case "down":
		return form.moveFocus(1)
	case "up":
		return form.moveFocus(-1)
	case "enter":
		if form.enterSubmits() {
			return m.submitForm(ly)
		}
		return form.moveFocus(1)
	}
	if field.kind == fieldChoice {
		n := len(field.options)
		switch ks {
		case "right", "space", "l":
			field.choice = (field.choice + 1) % n
		case "left", "h":
			field.choice = (field.choice + n - 1) % n
		}
		form.errText = ""
		return nil
	}
	return m.updateFormInput(ly, msg)
}

// updateFormInput 将按键或粘贴内容送入当前聚焦的输入组件。
func (m *BoardTUIModel) updateFormInput(ly *overlayLayer, msg tea.Msg) (cmd tea.Cmd) {
	ly.form.errText = ""
	switch f := &ly.form.fields[ly.form.focus]; f.kind {
	case fieldArea:
		f.area, cmd = f.area.Update(msg)
	case fieldInput:
		f.input, cmd = f.input.Update(msg)
	}
	return cmd
}

// optionStride 将「字段下标 + 选项下标」编码为单个命中下标：余数 0 表示字段本身，n 表示第 n 个选项。
const optionStride = 16

func (m *BoardTUIModel) clickField(ly *overlayLayer, index int) tea.Cmd {
	i, option := index/optionStride, index%optionStride
	if option > 0 {
		ly.form.fields[i].choice = option - 1
	}
	return ly.form.focusOn(i)
}

// ---------- 渲染 ----------

func (m *BoardTUIModel) renderFormCard(ly *overlayLayer) string {
	form := &ly.form
	submit := keyAction{key: "ctrl+s", hint: "Ctrl+S", label: form.submitText}
	if form.enterSubmits() && form.fields[form.focus].kind != fieldArea {
		submit = actEnter(form.submitText)
	}
	actions := []keyAction{submit}
	if form.visibleCount() > 1 {
		actions = append(actions, actTab("下一项"))
	}

	w := min(m.width-2, 80)
	d := &docBuilder{t: m.theme, w: w - 4}
	spots, first, last := m.formBody(ly, d)
	m.placeCard(ly, w, 5) // 先定宽度以得到按钮行数，再按内容定高
	m.placeCard(ly, w, clampInt(len(d.lines)+3+len(m.cardFoot(ly, actions)), 5, m.height-1))
	foot := m.cardFoot(ly, actions)

	viewH := ly.cardBodyRows(foot)
	if last >= ly.scroll+viewH {
		ly.scroll = last - viewH + 1
	}
	ly.scroll = clampInt(min(ly.scroll, first), 0, max(0, len(d.lines)-viewH))
	for _, s := range spots {
		top, bottom := max(s.y, ly.scroll), min(s.y+s.h, ly.scroll+viewH)
		if top < bottom {
			ly.rows = append(ly.rows, hitRect{uiRect{ly.rect.x + 2 + s.x, ly.rect.y + 1 + top - ly.scroll, s.w, bottom - top}, s.index})
		}
	}
	view := d.lines[ly.scroll:min(len(d.lines), ly.scroll+viewH)]
	return m.cardBox(ly, view, foot, scrollInfo{ly.scroll, viewH, len(d.lines)}, 0)
}

// formBody 渲染表单正文，返回各字段（及选项）的正文坐标，以及须保持可见的行区间。
func (m *BoardTUIModel) formBody(ly *overlayLayer, d *docBuilder) (spots []hitRect, focusFirst, focusLast int) {
	t, form := d.t, &ly.form
	if form.intro != nil {
		form.intro(d)
		d.lines = append(d.lines, "")
	}
	for i := range form.fields {
		if !form.visible(i) {
			continue
		}
		f := &form.fields[i]
		first := len(d.lines)
		focused := i == form.focus
		mark, labelSt, boxSt := " ", t.muted, t.inactiveBorder
		if focused {
			mark, labelSt, boxSt = tuiIconBar, t.strong(ly.tone), t.fg(ly.tone)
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
			row, col := label, kvLabelWidth+2
			for j, opt := range f.options {
				seg := t.pill(opt, toneNeutral)
				if j == f.choice {
					seg = t.solidPill(opt, toneAccent)
				}
				segW := visibleDisplayWidth(seg)
				if col+segW > d.w { // 选项放不下时换行，与首行对齐
					d.lines = append(d.lines, row)
					row, col = strings.Repeat(" ", kvLabelWidth+2), kvLabelWidth+2
				}
				spots = append(spots, hitRect{uiRect{col, len(d.lines), segW, 1}, i*optionStride + j + 1})
				row += seg + " "
				col += segW + 1
			}
			d.lines = append(d.lines, row)
		default:
			d.lines = append(d.lines, label+inputView(&f.input, max(6, d.w-kvLabelWidth-3)))
		}
		spots = append(spots, hitRect{uiRect{0, first, d.w, len(d.lines) - first}, i * optionStride})
		if focused {
			focusFirst, focusLast = first, len(d.lines)-1
		}
	}
	if form.errText != "" {
		d.callout(toneDanger, form.errText, "")
		focusLast = len(d.lines) - 1
	}
	return spots, focusFirst, focusLast
}

// ---------- 蜂群与成员 ----------

// createAction 返回 n 键在当前上下文中的含义。
func (m *BoardTUIModel) createAction() keyAction {
	switch m.ActiveTab {
	case tabInbox:
		return act("n", "新建任务")
	case tabRooms:
		return act("n", "新建讨论室")
	default:
		return act("n", "添加成员")
	}
}

// openCreateForm 响应 n：审批与任务页新建任务，讨论室页新建讨论室，其余添加成员。
func (m *BoardTUIModel) openCreateForm() tea.Cmd {
	switch m.ActiveTab {
	case tabInbox:
		return m.openTaskForm()
	case tabRooms:
		return m.openRoomForm()
	default:
		return m.openSpawnForm()
	}
}

// needSwarm 提示当前动作必须先进入一个蜂群。
func (m *BoardTUIModel) needSwarm() tea.Cmd {
	return m.showToast(toastWarn, "请先进入一个蜂群，或按 N 发起新蜂群")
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
	return mainChannel
}

func liveAgents(agents []BoardAgentItem) []BoardAgentItem {
	return slices.DeleteFunc(slices.Clone(agents), func(ag BoardAgentItem) bool { return isAgentInactiveState(ag.State) })
}

func agentNames(agents []BoardAgentItem) []string {
	names := make([]string, len(agents))
	for i, ag := range agents {
		names[i] = ag.Name
	}
	return names
}

// findMember 按名称或 ID 在当前蜂群中查找成员，允许带 @ 前缀。
func (m *BoardTUIModel) findMember(name string) (BoardAgentItem, bool) {
	name = strings.TrimPrefix(name, "@")
	members := m.swarmAgents()
	i := slices.IndexFunc(members, func(ag BoardAgentItem) bool { return ag.Name == name || ag.AgentID == name })
	if i < 0 {
		return BoardAgentItem{}, false
	}
	return members[i], true
}

func (m *BoardTUIModel) openPostMessageForm() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.needSwarm()
	}
	scopeRef := boardScopeForSnapshotSwarm(m.Snapshot, m.SelectedSwarm, m.cfg.Global.Issuer)
	members := agentNames(liveAgents(m.swarmAgents()))
	return m.openForm(toneAccent, formState{
		title: "发消息",
		intro: func(d *docBuilder) {
			if len(members) > 0 {
				d.kvStyled("可以叫醒", "@"+strings.Join(members, " @"), d.t.strong(toneAccent))
			}
		},
		fields: []formField{
			m.inputField("频道", "留空为主频道", channelInputText(m.defaultPostChannel()), 40),
			m.areaField("正文", "写 @成员名 可以直接叫醒对方", 5),
		},
		focus: 1, submitText: "发送",
		submit: func(v []string) (tea.Cmd, string) {
			if v[1] == "" {
				return nil, "消息正文不能为空"
			}
			m.pending("正在发送消息…")
			return cmdPostMessage(m.ctx, m.cfg.Clients, m.cfg.Global, scopeRef, channelFromInput(v[0]), v[1]), ""
		},
	})
}

func (m *BoardTUIModel) openSpawnForm() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.needSwarm()
	}
	sid := m.SelectedSwarm
	return m.openForm(toneAccent, formState{
		title: "添加 AI 成员",
		intro: func(d *docBuilder) {
			d.kv(kvPair{"工作目录", firstNonEmpty(m.cfg.Cwd, "由服务端决定")})
			d.lines = append(d.lines, d.t.muted.Render("不确定的可以留空，会自动使用默认值"))
		},
		fields: []formField{
			m.inputField("名字", "自动生成", "", 48),
			m.inputField("Harness", "claude / codex / antigravity / opencode / pi …", "", 32),
			m.inputField("角色", "worker / verifier / coordinator / monitor", "worker", 32),
			m.inputField("模型", "使用默认模型", "", 64),
			m.inputField("节点", "使用默认节点", "", 64),
			m.inputField("初始任务", "留空则等待分配", "", 400),
		},
		submitText: "添加",
		submit: func(v []string) (tea.Cmd, string) {
			m.pending("正在添加成员…")
			return cmdSpawnAgent(m.ctx, m.cfg.Clients, m.cfg.Global, sid, m.cfg.Cwd, v[0], v[1], v[2], v[3], v[4], v[5]), ""
		},
	})
}

func (m *BoardTUIModel) openSteerForm(ag BoardAgentItem) tea.Cmd {
	return m.openForm(toneWarn, formState{
		title: "发指令给 " + ag.Name,
		intro: func(d *docBuilder) {
			d.kv(kvPair{"模型", harnessModel(ag)}, kvPair{"状态", agentStatusView(ag.State).String()})
			if h := strings.ToLower(ag.Harness); h == "acp" || h == "antigravity" {
				d.callout(toneWarn, "这个成员工作时收不到新指令", "可以先按 c 停掉本轮，再重新安排。")
			}
		},
		fields: []formField{m.areaField("指令", "补充要求，或纠正方向", 5)}, submitText: "发送指令",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "指令内容不能为空"
			}
			m.pending("正在给 " + ag.Name + " 发指令…")
			return cmdSteerAgent(m.ctx, m.cfg.Clients, m.cfg.Global, ag, v[0]), ""
		},
	})
}

// openConfirm 打开二次确认：不可逆操作必须输入口令，其余操作可选填原因后直接 Enter。
func (m *BoardTUIModel) openConfirm(kind confirmActionKind, ag BoardAgentItem, swarmID string) tea.Cmd {
	if swarmID == "" {
		return m.needSwarm()
	}
	clients, g := m.cfg.Clients, m.cfg.Global
	reason := func() []formField { return []formField{m.inputField("原因", "可不填", "", 120)} }
	switch kind {
	case confirmCancelTurn:
		return m.openForm(toneWarn, formState{
			title: "停掉 " + ag.Name + " 的本轮工作", fields: reason(), submitText: "停本轮",
			intro: func(d *docBuilder) {
				d.text("打断正在进行的这一轮，成员本身会保留，可以继续派活。", d.t.text)
			},
			submit: func(v []string) (tea.Cmd, string) {
				m.pending("正在停掉 " + ag.Name + " 的本轮工作…")
				return cmdCancelTurn(m.ctx, clients, g, ag, v[0]), ""
			},
		})
	case confirmRespawnAgent:
		return m.openForm(toneWarn, formState{
			title: "重启 " + ag.Name, fields: reason(), submitText: "重启",
			intro: func(d *docBuilder) { d.text("从最近一次交接记录重新拉起这个成员。", d.t.text) },
			submit: func(v []string) (tea.Cmd, string) {
				m.pending("正在重启 " + ag.Name + "…")
				return cmdRespawnAgent(m.ctx, clients, g, ag, v[0]), ""
			},
		})
	case confirmKillAgent:
		return m.openForm(toneDanger, formState{
			title: "终止 " + ag.Name,
			intro: func(d *docBuilder) {
				d.callout(toneDanger, tuiIconBlocked+" 此操作无法撤销",
					fmt.Sprintf("将永久终止 %s（%s），并删除它的工作目录 %s。", ag.Name, ag.AgentID, firstNonEmpty(ag.Worktree, "（无）")))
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
		return m.openForm(toneDanger, formState{
			title: "紧急停止整个蜂群",
			intro: func(d *docBuilder) {
				d.kv(kvPair{"蜂群", swarmID})
				d.callout(toneDanger, tuiIconBlocked+" 全部成员会立刻停下", "停止后需要按 U 解除，成员才能继续工作。")
			},
			fields: []formField{m.inputField("确认", "输入 stop", "", 64)}, submitText: "紧急停止",
			submit: func(v []string) (tea.Cmd, string) {
				if !strings.EqualFold(v[0], "stop") && v[0] != swarmID {
					return nil, "确认未通过：请输入 stop 或 " + swarmID
				}
				m.pending("正在紧急停止 " + swarmID + "…")
				return cmdEmergencyStop(m.ctx, clients, g, swarmID, "tui-stop-confirmed"), ""
			},
		})
	default:
		epoch := ""
		if ep := m.stopEpochBySwarm[swarmID]; ep > 0 {
			epoch = strconv.FormatUint(ep, 10)
		}
		return m.openForm(toneWarn, formState{
			title: "解除停止",
			intro: func(d *docBuilder) { d.kv(kvPair{"蜂群", swarmID}) },
			fields: []formField{
				m.inputField("停止代次", "不清楚可以留空", epoch, 24),
				m.inputField("原因", "可不填", "", 120),
			},
			quick: true, submitText: "解除停止",
			submit: func(v []string) (tea.Cmd, string) {
				var ep uint64
				if v[0] != "" {
					parsed, err := strconv.ParseUint(v[0], 10, 64)
					if err != nil {
						return nil, "停止代次必须是非负整数"
					}
					ep = parsed
				}
				m.pending("正在解除 " + swarmID + " 的停止状态…")
				return cmdResumeAfterStop(m.ctx, clients, g, swarmID, ep, v[1]), ""
			},
		})
	}
}

// ---------- 审批 ----------

// decideCard 按卡片安全等级分流 a / d：必须在浏览器签字的卡只给出指引，绝不提供直批入口。
func (m *BoardTUIModel) decideCard(card *BoardInboxCard, approve bool) tea.Cmd {
	switch {
	case card == nil:
		return m.showToast(toastInfo, "当前没有待处理的审批")
	case card.Kind == "QUESTION":
		return m.openAnswerForm(*card)
	case card.CardID == "" || cardNeedsBrowser(*card):
		if ly := m.top(); ly == nil || ly.kind != layerInbox {
			m.openInbox(subjectKey(*card))
		}
		if card.CardID == "" {
			return m.showToast(toastInfo, "这是一条提醒，没有需要签字的内容")
		}
		return m.showToast(toastWarn, "这张卡不能在终端里处理，请按 o 到浏览器签字")
	default:
		return m.openDecideForm(*card, approve)
	}
}

func (m *BoardTUIModel) openDecideForm(card BoardInboxCard, approve bool) tea.Cmd {
	code := firstNonEmpty(card.ShortCode, card.CardID)
	verb, tn := "同意", toneOK
	if !approve {
		verb, tn = "拒绝", toneDanger
	}
	return m.openForm(tn, formState{
		title: verb + " " + code,
		intro: func(d *docBuilder) {
			d.text(firstNonEmpty(card.Summary, cardAction(card)), d.t.bold)
			d.kv(kvPair{"要做什么", cardAction(card)}, kvPair{"谁发起的", m.displayName(card.AgentID)})
			if card.LocalTrustOnly {
				d.callout(toneWarn, "本机信任直批", "会话直批，对本机同 UID 进程无防护。")
			}
		},
		fields: []formField{m.inputField("备注", "可不填", "", 120)}, submitText: "确认" + verb,
		submit: func(v []string) (tea.Cmd, string) {
			m.pending("正在提交审批…")
			return cmdDecideInboxCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, approve, v[0]), ""
		},
	})
}

func (m *BoardTUIModel) openAnswerForm(card BoardInboxCard) tea.Cmd {
	return m.openForm(toneInfo, formState{
		title: "回答 " + firstNonEmpty(card.ShortCode, card.CardID),
		intro: func(d *docBuilder) {
			d.text(card.Summary, d.t.bold)
			m.cardParams(d, card)
		},
		fields: []formField{m.areaField("回答", "会直接送达正在等待的成员", 4)}, submitText: "提交回答",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "回答内容不能为空"
			}
			m.pending("正在提交回答…")
			return cmdAnswerQuestionCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, v[0]), ""
		},
	})
}

// ---------- 任务 ----------

var taskPriorities = []string{"NORMAL", "HIGH", "URGENT", "LOW"}

func (m *BoardTUIModel) openTaskForm() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.needSwarm()
	}
	sid := m.SelectedSwarm
	priorities := make([]string, len(taskPriorities))
	for i, p := range taskPriorities {
		priorities[i] = priorityLabels[p]
	}
	return m.openForm(toneAccent, formState{
		title: "新建任务",
		intro: func(d *docBuilder) {
			if names := agentNames(liveAgents(m.swarmAgents())); len(names) > 0 {
				d.kv(kvPair{"在线成员", strings.Join(names, "、")})
			}
		},
		fields: []formField{
			m.inputField("标题", "一句话说清要做什么", "", 200),
			m.areaField("说明", "可不填：背景、要求、验收标准", 4),
			m.inputField("交给谁", "成员名，可留空", "", 64),
			{kind: fieldChoice, label: "优先级", options: priorities},
		},
		submitText: "创建任务",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "任务标题不能为空"
			}
			spec := taskSpec{swarmID: sid, title: v[0], body: v[1], priority: taskPriorities[slices.Index(priorities, v[3])]}
			if v[2] != "" {
				ag, ok := m.findMember(v[2])
				if !ok {
					return nil, "这个蜂群里没有叫 " + v[2] + " 的成员"
				}
				spec.assigneeID = ag.AgentID
			}
			m.pending("正在创建任务…")
			return cmdPublishTask(m.ctx, m.cfg.Clients, m.cfg.Global, spec), ""
		},
	})
}

func (m *BoardTUIModel) openTaskStatusForm(tk BoardTaskItem) tea.Cmd {
	statuses := make([]string, len(taskGroups))
	for i, s := range taskGroups {
		statuses[i] = taskStatusView(s).label
	}
	reason := m.inputField("卡在哪里", "说明受阻原因", tk.BlockedReason, 200)
	reason.when = taskStatusView("BLOCKED").label
	return m.openForm(toneAccent, formState{
		title: "改任务状态",
		intro: func(d *docBuilder) { d.text(tk.Title, d.t.bold) },
		fields: []formField{
			{kind: fieldChoice, label: "状态", options: statuses, choice: max(0, slices.Index(taskGroups, tk.Status))},
			reason,
		},
		submitText: "保存",
		submit: func(v []string) (tea.Cmd, string) {
			status := taskGroups[slices.Index(statuses, v[0])]
			why := ""
			if status == "BLOCKED" {
				why = v[1]
			}
			m.pending("正在更新任务…")
			return cmdUpdateTaskStatus(m.ctx, m.cfg.Clients, m.cfg.Global, tk, status, why), ""
		},
	})
}

// ---------- 讨论室与论坛 ----------

func (m *BoardTUIModel) openRoomSpeakForm(rm BoardRoomItem) tea.Cmd {
	blind := isBlindRoom(rm)
	if !roomAllows(rm, roomSpeakAction(rm)) {
		switch {
		case rm.Closed:
			return m.showToast(toastWarn, "讨论室已关闭，只能查看记录")
		case blind && rm.MyCommitRef != "":
			return m.showToast(toastWarn, "你已经提交过本轮盲评，提交后不能修改")
		case blind:
			return m.showToast(toastWarn, "现在没有需要你提交的盲评")
		default:
			return m.showToast(toastWarn, "你没有在这个讨论室发言的权限")
		}
	}
	title, label, submit := "发言", "想说什么", "发送"
	if blind {
		title, label, submit = fmt.Sprintf("提交第 %d 轮盲评", rm.Round), "你的意见", "提交盲评"
	}
	return m.openForm(toneAccent, formState{
		title: title,
		intro: func(d *docBuilder) {
			d.kv(kvPair{"议题", rm.Topic})
			if blind {
				d.callout(toneWarn, "只能提交一次", "提交后不能修改或撤回；揭晓之前别人看不到你的内容。")
			}
		},
		fields: []formField{m.areaField(label, "输入正文", 6)}, submitText: submit,
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "正文不能为空"
			}
			m.pending("正在提交到讨论室…")
			return cmdSpeakInRoom(m.ctx, m.cfg.Clients, m.cfg.Global, rm, v[0]), ""
		},
	})
}

const (
	roomModeFree  = "自由讨论"
	roomModeBlind = "独立盲评"
)

func (m *BoardTUIModel) openRoomForm() tea.Cmd {
	sw, ok := m.currentSwarm()
	if !ok {
		return m.needSwarm()
	}
	return m.openForm(toneAccent, formState{
		title: "新建讨论室",
		intro: func(d *docBuilder) {
			d.lines = append(d.lines, d.t.muted.Render("你是主持人；选盲评会立即开始第 1 轮，限时 5 分钟"))
		},
		fields: []formField{
			m.inputField("议题", "想讨论或评审的问题", "", 200),
			{kind: fieldChoice, label: "形式", options: []string{roomModeFree, roomModeBlind}},
			m.inputField("邀请谁", "成员名，逗号分隔", strings.Join(agentNames(liveAgents(m.swarmAgents())), ", "), 600),
		},
		submitText: "创建",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "议题不能为空"
			}
			spec := roomSpec{projectID: sw.ProjectID, topic: v[0], blind: v[1] == roomModeBlind}
			for _, name := range splitCSV(strings.ReplaceAll(v[2], "，", ",")) {
				ag, ok := m.findMember(name)
				if !ok {
					return nil, "这个蜂群里没有叫 " + name + " 的成员"
				}
				if !slices.ContainsFunc(spec.members, func(other BoardAgentItem) bool { return other.AgentID == ag.AgentID }) {
					spec.members = append(spec.members, ag)
				}
			}
			if spec.blind && len(spec.members) == 0 {
				return nil, "盲评至少需要邀请 1 名成员"
			}
			m.pending("正在新建讨论室…")
			return cmdCreateRoom(m.ctx, m.cfg.Clients, m.cfg.Global, spec), ""
		},
	})
}

func (m *BoardTUIModel) openPromoteRoomForm(rm BoardRoomItem) tea.Cmd {
	if !roomAllows(rm, "promote_to_forum") {
		return m.showToast(toastWarn, "现在还不能沉淀到论坛（盲评要先揭晓，且只有主持人可以操作）")
	}
	authority, _, _, err := parseScopeRefLocal(rm.RoomScopeRef)
	if err != nil {
		return m.showToast(toastErr, err.Error())
	}
	return m.openForm(toneMauve, formState{
		title: "沉淀到论坛",
		intro: func(d *docBuilder) { d.kv(kvPair{"讨论室", rm.Topic}) },
		fields: []formField{
			m.inputField("标题", "帖子标题", rm.Topic, 200),
			m.areaField("结论", "把讨论结论写给以后的人看", 5),
			m.inputField("目标论坛", "forum://<authority>/global/1", fmt.Sprintf("forum://%s/global/1", authority), 200),
		},
		focus: 1, submitText: "沉淀",
		submit: func(v []string) (tea.Cmd, string) {
			if v[1] == "" {
				return nil, "结论不能为空"
			}
			if _, kind, _, err := parseScopeRefLocal(v[2]); err != nil || !strings.HasPrefix(kind, "forum_") {
				return nil, "目标论坛必须是 forum://<authority>/global/1 或 forum://<authority>/project.<id>/1"
			}
			m.pending("正在沉淀到论坛…")
			return cmdPromoteRoom(m.ctx, m.cfg.Clients, m.cfg.Global, rm.RoomScopeRef, v[2], v[0], v[1]), ""
		},
	})
}

func (m *BoardTUIModel) openForumPostForm() tea.Cmd {
	return m.openForm(toneMauve, formState{
		title: "发布新帖",
		fields: []formField{
			m.inputField("标题", "一句话概括结论或问题", "", 200),
			m.areaField("正文", "输入帖子正文", 6),
			m.inputField("引用", "可不填，规范 URI，逗号分隔", "", 600),
		},
		submitText: "发布",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" || v[1] == "" {
				return nil, "标题和正文都不能为空"
			}
			m.pending("正在发布新帖…")
			return cmdPostForum(m.ctx, m.cfg.Clients, m.cfg.Global, v[0], v[1], splitCSV(v[2])), ""
		},
	})
}
