package clitui

import (
	"fmt"
	"strconv"
	"strings"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

type modalKind int

const (
	modalNone modalKind = iota
	modalHelp
	modalDetail
	modalInbox
	modalPostMessage
	modalSpawnAgent
	modalSteerAgent
	modalConfirm
)

type confirmActionKind int

const (
	confirmNone confirmActionKind = iota
	confirmCancelTurn
	confirmKillAgent
	confirmRespawnAgent
	confirmEmergencyStop
	confirmResumeStop
)

// tuiModalState 管理居中 Modal Overlay 的交互表单、确认门禁与滚动详情状态。
type tuiModalState struct {
	kind    modalKind
	title   string
	badge   string
	danger  bool
	warn    bool
	errText string
	scroll  int
	rect    uiRect // 最近一次渲染的 Modal 外框矩形，供鼠标命中判断

	// modalDetail / Explain
	detailLines  []string
	detailAgent  *BoardAgentItem
	detailLoaded bool

	// modalInbox
	inboxCard    BoardInboxCard
	inboxApprove bool
	inboxRemark  textinput.Model
	inboxAnswer  textarea.Model

	// modalPostMessage
	postChannel textinput.Model
	postBody    textarea.Model
	postFocus   int // 0=body, 1=channel

	// modalSpawnAgent
	spawnFields []textinput.Model // 0:name 1:harness 2:role 3:model 4:node 5:task
	spawnFocus  int

	// modalSteerAgent
	steerAgent BoardAgentItem
	steerBody  textarea.Model

	// modalConfirm
	confirmKind  confirmActionKind
	confirmAgent BoardAgentItem
	confirmSwarm string
	confirmInput textinput.Model // 危险确认口令 / 可选原因 / stop_epoch
	confirmExtra textinput.Model // Resume 可选原因
	confirmFocus int
}

func (s *tuiModalState) isOpen() bool {
	return s.kind != modalNone
}

func (s *tuiModalState) close() {
	*s = tuiModalState{}
}

func newConfiguredTextInput(placeholder string, limit int, isDark bool) textinput.Model {
	ti := textinput.New()
	ti.Placeholder = placeholder
	ti.CharLimit = limit
	ti.SetStyles(textinput.DefaultStyles(isDark))
	return ti
}

func newConfiguredTextarea(placeholder string, height int, isDark bool) textarea.Model {
	ta := textarea.New()
	ta.Placeholder = placeholder
	ta.SetHeight(height)
	ta.ShowLineNumbers = false
	ta.SetStyles(textarea.DefaultStyles(isDark))
	return ta
}

func (m *BoardTUIModel) openHelpModal() {
	m.modal = tuiModalState{
		kind:  modalHelp,
		title: tuiIconSwarm + " NERV 看板快捷键速查",
		badge: "?",
	}
}

func (m *BoardTUIModel) openDetailModal(title, badge string, lines []string, ag *BoardAgentItem) {
	m.modal = tuiModalState{
		kind:         modalDetail,
		title:        title,
		badge:        badge,
		detailLines:  lines,
		detailAgent:  ag,
		detailLoaded: true,
	}
}

func (m *BoardTUIModel) openExplainModal(ag BoardAgentItem) tea.Cmd {
	m.modal = tuiModalState{
		kind:         modalDetail,
		title:        fmt.Sprintf("%s Agent 归因诊断 · %s", tuiIconSwarm, ag.Name),
		badge:        "EXPLAIN",
		detailLines:  []string{"正在向服务端查询白盒归因证据链 (DiagnosticService.ExplainAgent)..."},
		detailAgent:  &ag,
		detailLoaded: false,
	}
	return cmdExplainAgent(m.ctx, m.cfg.Clients, ag)
}

func (m *BoardTUIModel) openInboxModal(card BoardInboxCard, approve bool) {
	ms := tuiModalState{
		kind:         modalInbox,
		inboxCard:    card,
		inboxApprove: approve,
	}
	switch {
	case card.Kind == "QUESTION":
		ms.title = fmt.Sprintf("%s 回答澄清提问 · %s", tuiIconSwarm, firstNonEmpty(card.ShortCode, card.CardID, card.ItemID))
		ms.badge = "QUESTION"
		ta := newConfiguredTextarea("输入自由文本回复（将经 InboxService.AnswerQuestion 送达等待中的 Agent）...", 4, m.isDark)
		ta.Focus()
		ms.inboxAnswer = ta
	case card.RequiresTCB:
		ms.title = fmt.Sprintf("%s 主权/在场验签卡（严禁绕过）", tuiIconBlocked)
		ms.badge = "TCB REQUIRED"
		ms.danger = true
	default:
		ms.title = fmt.Sprintf("%s 审批卡批复 · %s", tuiIconBlocked, firstNonEmpty(card.ShortCode, card.CardID, card.ItemID))
		ms.badge = "INBOX"
		ms.warn = true
		ti := newConfiguredTextInput("可选备注（可留空）", 120, m.isDark)
		ti.Focus()
		ms.inboxRemark = ti
	}
	m.modal = ms
}

func (m *BoardTUIModel) openPostMessageModal() {
	if m.SelectedSwarm == "" {
		m.showToast(toastWarn, "当前无可用 Swarm，无法发消息")
		return
	}
	defaultCh := "general"
	if len(m.Snapshot.Messages) > 0 && m.Snapshot.Messages[len(m.Snapshot.Messages)-1].Channel != "" {
		defaultCh = m.Snapshot.Messages[len(m.Snapshot.Messages)-1].Channel
	}
	chIn := newConfiguredTextInput("频道名（默认 general）", 40, m.isDark)
	chIn.SetValue(defaultCh)

	bodyTa := newConfiguredTextarea("输入板面消息正文，含 @member 将自动触发唤醒...", 4, m.isDark)
	bodyTa.Focus()

	m.modal = tuiModalState{
		kind:        modalPostMessage,
		title:       fmt.Sprintf("%s 发板面消息 · %s", tuiIconSwarm, m.SelectedSwarm),
		badge:       "POST",
		postChannel: chIn,
		postBody:    bodyTa,
		postFocus:   0,
	}
}

func (m *BoardTUIModel) openSpawnAgentModal() {
	if m.SelectedSwarm == "" {
		m.showToast(toastWarn, "请先选择一个 Swarm")
		return
	}
	fields := []textinput.Model{
		newConfiguredTextInput("可选名称（留空自动生成）", 48, m.isDark),
		newConfiguredTextInput("留空走服务端智能默认 (claude/codex/antigravity/opencode/pi/dsh/sdk)", 32, m.isDark),
		newConfiguredTextInput("默认 worker (worker/verifier/coordinator/monitor)", 32, m.isDark),
		newConfiguredTextInput("可选模型（留空继承默认）", 64, m.isDark),
		newConfiguredTextInput("可选目标节点 ID（留空继承默认）", 64, m.isDark),
		newConfiguredTextInput("可选初始任务正文（留空等待分配）", 200, m.isDark),
	}
	fields[2].SetValue("worker")
	fields[0].Focus()

	m.modal = tuiModalState{
		kind:        modalSpawnAgent,
		title:       fmt.Sprintf("%s 拉起新 Worker · %s", tuiIconSwarm, m.SelectedSwarm),
		badge:       "SPAWN",
		spawnFields: fields,
		spawnFocus:  0,
	}
}

func (m *BoardTUIModel) openSteerAgentModal(ag BoardAgentItem) {
	ta := newConfiguredTextarea("输入纠偏/引导指令正文...", 4, m.isDark)
	ta.Focus()
	m.modal = tuiModalState{
		kind:       modalSteerAgent,
		title:      fmt.Sprintf("%s 引导 Agent · %s", tuiIconSwarm, ag.Name),
		badge:      "STEER",
		warn:       true,
		steerAgent: ag,
		steerBody:  ta,
	}
}

func (m *BoardTUIModel) openConfirmModal(kind confirmActionKind, ag BoardAgentItem, swarmID string) {
	ms := tuiModalState{
		kind:         modalConfirm,
		confirmKind:  kind,
		confirmAgent: ag,
		confirmSwarm: swarmID,
	}
	switch kind {
	case confirmCancelTurn:
		ms.title = fmt.Sprintf("%s 取消当前轮 · %s", tuiIconBlocked, ag.Name)
		ms.badge = "CANCEL"
		ms.warn = true
		ti := newConfiguredTextInput("可选取消原因（直接按 Enter 确认）", 120, m.isDark)
		ti.Focus()
		ms.confirmInput = ti
	case confirmKillAgent:
		ms.title = fmt.Sprintf("%s 危险确认：不可逆终止 Agent", tuiIconBlocked)
		ms.badge = "KILL"
		ms.danger = true
		ti := newConfiguredTextInput(fmt.Sprintf("输入 kill 或 %s 后按 Enter 确认", ag.Name), 64, m.isDark)
		ti.Focus()
		ms.confirmInput = ti
	case confirmRespawnAgent:
		ms.title = fmt.Sprintf("%s 重拉 Agent · %s", tuiIconSwarm, ag.Name)
		ms.badge = "RESPAWN"
		ms.warn = true
		ti := newConfiguredTextInput("可选重拉原因（直接按 Enter 确认）", 120, m.isDark)
		ti.Focus()
		ms.confirmInput = ti
	case confirmEmergencyStop:
		ms.title = fmt.Sprintf("%s 急停 Swarm · %s", tuiIconBlocked, swarmID)
		ms.badge = "STOP"
		ms.danger = true
		ti := newConfiguredTextInput("输入 stop 后按 Enter 确认急停", 64, m.isDark)
		ti.Focus()
		ms.confirmInput = ti
	case confirmResumeStop:
		ms.title = fmt.Sprintf("%s 解除急停锁 · %s", tuiIconSwarm, swarmID)
		ms.badge = "RESUME"
		ms.warn = true
		epochIn := newConfiguredTextInput("stop_epoch（默认 0 或已记录代次）", 24, m.isDark)
		if ep := m.stopEpochBySwarm[swarmID]; ep > 0 {
			epochIn.SetValue(strconv.FormatUint(ep, 10))
		}
		epochIn.Focus()
		reasonIn := newConfiguredTextInput("可选恢复原因", 120, m.isDark)
		ms.confirmInput = epochIn
		ms.confirmExtra = reasonIn
	}
	m.modal = ms
}

// updateModal 处理 Modal 打开期间的全部键盘事件（阻止穿透至主列表）。
func (m *BoardTUIModel) updateModal(msg tea.KeyPressMsg) tea.Cmd {
	ks := msg.String()
	if ks == "ctrl+c" {
		return tea.Quit
	}
	if ks == "esc" {
		m.modal.close()
		return nil
	}

	switch m.modal.kind {
	case modalHelp:
		switch ks {
		case "?", "q", "enter":
			m.modal.close()
		case "j", "down":
			m.modal.scroll++
		case "k", "up":
			if m.modal.scroll > 0 {
				m.modal.scroll--
			}
		case "g", "home":
			m.modal.scroll = 0
		case "G", "end":
			m.modal.scroll += 100
		}
		return nil

	case modalDetail:
		switch ks {
		case "q", "enter":
			m.modal.close()
		case "j", "down":
			m.modal.scroll++
		case "k", "up":
			if m.modal.scroll > 0 {
				m.modal.scroll--
			}
		case "pgdown", "ctrl+d":
			m.modal.scroll += 8
		case "pgup", "ctrl+u":
			m.modal.scroll = max(0, m.modal.scroll-8)
		case "g", "home":
			m.modal.scroll = 0
		case "f":
			if m.modal.detailAgent != nil && m.cfg.OnFocusAgentPane != nil {
				ag := *m.modal.detailAgent
				m.modal.close()
				return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
			}
		case "s":
			if m.modal.detailAgent != nil {
				ag := *m.modal.detailAgent
				m.openSteerAgentModal(ag)
			}
		case "c":
			if m.modal.detailAgent != nil {
				ag := *m.modal.detailAgent
				m.openConfirmModal(confirmCancelTurn, ag, ag.SwarmID)
			}
		case "x":
			if m.modal.detailAgent != nil {
				ag := *m.modal.detailAgent
				m.openConfirmModal(confirmKillAgent, ag, ag.SwarmID)
			}
		case "R":
			if m.modal.detailAgent != nil {
				ag := *m.modal.detailAgent
				m.openConfirmModal(confirmRespawnAgent, ag, ag.SwarmID)
			}
		}
		return nil

	case modalInbox:
		card := m.modal.inboxCard
		if card.Kind == "QUESTION" {
			if ks == "ctrl+s" || ks == "ctrl+enter" || ks == "alt+enter" {
				ans := strings.TrimSpace(m.modal.inboxAnswer.Value())
				if ans == "" {
					m.modal.errText = "回答正文不能为空"
					return nil
				}
				m.modal.close()
				m.showToast(toastInfo, "正在提交提问回复...")
				return cmdAnswerQuestionCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, ans)
			}
			var cmd tea.Cmd
			m.modal.inboxAnswer, cmd = m.modal.inboxAnswer.Update(msg)
			return cmd
		}
		if card.RequiresTCB {
			switch ks {
			case "o":
				tcbURL := buildTCBConfirmURL(m.Snapshot.TCBURL, card.CardID)
				if tcbURL == "" {
					m.modal.errText = "当前服务端未宣告 TCB Origin，请使用 CLI: nervctl device sign --card " + firstNonEmpty(card.CardID, card.ShortCode)
					return nil
				}
				return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", tcbURL)
			case "j", "down":
				m.modal.scroll++
			case "k", "up":
				if m.modal.scroll > 0 {
					m.modal.scroll--
				}
			case "q":
				m.modal.close()
			case "a", "enter":
				m.modal.errText = "安全红线：高敏/在场验签卡严禁直批绕过，请按 o 打开 TCB 确认页或使用 nervctl device sign"
			}
			return nil
		}
		// 直批审批卡
		switch ks {
		case "tab", "shift+tab", "left", "right":
			m.modal.inboxApprove = !m.modal.inboxApprove
			m.modal.errText = ""
			return nil
		case "o":
			if tcbURL := buildTCBConfirmURL(m.Snapshot.TCBURL, card.CardID); tcbURL != "" {
				return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", tcbURL)
			}
		case "enter", "ctrl+s":
			approve := m.modal.inboxApprove
			remark := m.modal.inboxRemark.Value()
			m.modal.close()
			m.showToast(toastInfo, "正在提交审批决策...")
			return cmdDecideInboxCard(m.ctx, m.cfg.Clients, m.cfg.Global, card, approve, remark)
		}
		var cmd tea.Cmd
		m.modal.inboxRemark, cmd = m.modal.inboxRemark.Update(msg)
		return cmd

	case modalPostMessage:
		switch ks {
		case "tab", "shift+tab":
			if m.modal.postFocus == 0 {
				m.modal.postFocus = 1
				m.modal.postBody.Blur()
				m.modal.postChannel.Focus()
			} else {
				m.modal.postFocus = 0
				m.modal.postChannel.Blur()
				m.modal.postBody.Focus()
			}
			return nil
		case "ctrl+s", "ctrl+enter", "alt+enter":
			return m.submitPostMessageModal()
		case "enter":
			// 在频道单行输入框按 Enter 直接聚焦回正文，不误发空消息
			if m.modal.postFocus == 1 {
				m.modal.postFocus = 0
				m.modal.postChannel.Blur()
				m.modal.postBody.Focus()
				return nil
			}
		}
		var cmd tea.Cmd
		if m.modal.postFocus == 0 {
			m.modal.postBody, cmd = m.modal.postBody.Update(msg)
		} else {
			m.modal.postChannel, cmd = m.modal.postChannel.Update(msg)
		}
		return cmd

	case modalSpawnAgent:
		switch ks {
		case "tab", "down":
			m.moveSpawnFocus(1)
			return nil
		case "shift+tab", "up":
			m.moveSpawnFocus(-1)
			return nil
		case "ctrl+s":
			return m.submitSpawnAgentModal()
		case "enter":
			if m.modal.spawnFocus < len(m.modal.spawnFields)-1 {
				m.moveSpawnFocus(1)
				return nil
			}
			return m.submitSpawnAgentModal()
		}
		var cmd tea.Cmd
		idx := m.modal.spawnFocus
		m.modal.spawnFields[idx], cmd = m.modal.spawnFields[idx].Update(msg)
		return cmd

	case modalSteerAgent:
		if ks == "ctrl+s" || ks == "ctrl+enter" || ks == "alt+enter" {
			body := strings.TrimSpace(m.modal.steerBody.Value())
			if body == "" {
				m.modal.errText = "引导正文不能为空"
				return nil
			}
			ag := m.modal.steerAgent
			m.modal.close()
			m.showToast(toastInfo, fmt.Sprintf("正在向 %s 发送引导...", ag.Name))
			return cmdSteerAgent(m.ctx, m.cfg.Clients, m.cfg.Global, ag, body)
		}
		var cmd tea.Cmd
		m.modal.steerBody, cmd = m.modal.steerBody.Update(msg)
		return cmd

	case modalConfirm:
		if m.modal.confirmKind == confirmResumeStop && (ks == "tab" || ks == "shift+tab" || ks == "up" || ks == "down") {
			if m.modal.confirmFocus == 0 {
				m.modal.confirmFocus = 1
				m.modal.confirmInput.Blur()
				m.modal.confirmExtra.Focus()
			} else {
				m.modal.confirmFocus = 0
				m.modal.confirmExtra.Blur()
				m.modal.confirmInput.Focus()
			}
			return nil
		}
		if ks == "enter" || ks == "ctrl+s" {
			return m.submitConfirmModal()
		}
		var cmd tea.Cmd
		if m.modal.confirmKind == confirmResumeStop && m.modal.confirmFocus == 1 {
			m.modal.confirmExtra, cmd = m.modal.confirmExtra.Update(msg)
		} else {
			m.modal.confirmInput, cmd = m.modal.confirmInput.Update(msg)
		}
		return cmd
	}
	return nil
}

func (m *BoardTUIModel) moveSpawnFocus(delta int) {
	if len(m.modal.spawnFields) == 0 {
		return
	}
	m.modal.spawnFields[m.modal.spawnFocus].Blur()
	n := len(m.modal.spawnFields)
	m.modal.spawnFocus = (m.modal.spawnFocus + delta + n) % n
	m.modal.spawnFields[m.modal.spawnFocus].Focus()
}

func (m *BoardTUIModel) submitPostMessageModal() tea.Cmd {
	body := strings.TrimSpace(m.modal.postBody.Value())
	if body == "" {
		m.modal.errText = "消息正文不能为空"
		return nil
	}
	ch := strings.TrimSpace(m.modal.postChannel.Value())
	scopeRef := boardScopeForSnapshotSwarm(m.Snapshot, m.SelectedSwarm, m.cfg.Global.Issuer)
	m.modal.close()
	m.showToast(toastInfo, "正在发送板面消息...")
	return cmdPostMessage(m.ctx, m.cfg.Clients, m.cfg.Global, scopeRef, ch, body)
}

func (m *BoardTUIModel) submitSpawnAgentModal() tea.Cmd {
	if len(m.modal.spawnFields) < 6 {
		return nil
	}
	name := m.modal.spawnFields[0].Value()
	harness := m.modal.spawnFields[1].Value()
	role := m.modal.spawnFields[2].Value()
	model := m.modal.spawnFields[3].Value()
	nodeID := m.modal.spawnFields[4].Value()
	task := m.modal.spawnFields[5].Value()
	sid := m.SelectedSwarm
	m.modal.close()
	m.showToast(toastInfo, fmt.Sprintf("正在向 %s 拉起新 Worker...", sid))
	return cmdSpawnAgent(m.ctx, m.cfg.Clients, m.cfg.Global, sid, m.cfg.Cwd, name, harness, role, model, nodeID, task)
}

func (m *BoardTUIModel) submitConfirmModal() tea.Cmd {
	val := strings.TrimSpace(m.modal.confirmInput.Value())
	switch m.modal.confirmKind {
	case confirmCancelTurn:
		ag := m.modal.confirmAgent
		m.modal.close()
		m.showToast(toastInfo, fmt.Sprintf("正在取消 %s 当前轮...", ag.Name))
		return cmdCancelTurn(m.ctx, m.cfg.Clients, m.cfg.Global, ag, val)

	case confirmKillAgent:
		ag := m.modal.confirmAgent
		if !strings.EqualFold(val, "kill") && val != ag.Name {
			m.modal.errText = fmt.Sprintf("二次确认未通过：请输入 kill 或 %s 后再按 Enter", ag.Name)
			return nil
		}
		m.modal.close()
		m.showToast(toastWarn, fmt.Sprintf("正在不可逆终止 %s...", ag.Name))
		return cmdKillAgent(m.ctx, m.cfg.Clients, m.cfg.Global, ag, "tui-kill-confirmed")

	case confirmRespawnAgent:
		ag := m.modal.confirmAgent
		m.modal.close()
		m.showToast(toastInfo, fmt.Sprintf("正在重拉 %s...", ag.Name))
		return cmdRespawnAgent(m.ctx, m.cfg.Clients, m.cfg.Global, ag, val)

	case confirmEmergencyStop:
		sid := m.modal.confirmSwarm
		if !strings.EqualFold(val, "stop") && val != sid {
			m.modal.errText = fmt.Sprintf("二次确认未通过：请输入 stop 或 %s 后再按 Enter", sid)
			return nil
		}
		m.modal.close()
		m.showToast(toastWarn, fmt.Sprintf("正在急停 Swarm %s...", sid))
		return cmdEmergencyStop(m.ctx, m.cfg.Clients, m.cfg.Global, sid, "tui-stop-confirmed")

	case confirmResumeStop:
		sid := m.modal.confirmSwarm
		var epoch uint64
		if val != "" {
			parsed, err := strconv.ParseUint(val, 10, 64)
			if err != nil {
				m.modal.errText = "stop_epoch 必须为非负整数"
				return nil
			}
			epoch = parsed
		}
		reason := strings.TrimSpace(m.modal.confirmExtra.Value())
		m.modal.close()
		m.showToast(toastInfo, fmt.Sprintf("正在解除 Swarm %s 停止锁...", sid))
		return cmdResumeAfterStop(m.ctx, m.cfg.Clients, m.cfg.Global, sid, epoch, reason)
	}
	return nil
}

// renderModalOverlay 将居中 Modal 框通过 lipgloss.NewLayer + NewCompositor 叠加到主画面之上。
func (m *BoardTUIModel) renderModalOverlay(base string) string {
	w, h := m.width, m.height
	modalW := clampInt(w-8, 34, 78)
	if w < 44 {
		modalW = max(24, w-2)
	}
	modalH := clampInt(h-4, 10, 26)
	if h < 14 {
		modalH = max(8, h-2)
	}
	innerW := max(10, modalW-4)
	bodyMaxH := max(3, modalH-4) // 顶框 + 底部提示行 + 底框 + 1 分割空行

	var bodyLines []string
	var footer string

	switch m.modal.kind {
	case modalHelp:
		bodyLines = m.buildHelpModalLines(innerW)
		footer = "↑↓/jk 滚动  Esc/?/Enter 关闭"

	case modalDetail:
		for _, ln := range m.modal.detailLines {
			bodyLines = append(bodyLines, wrapDisplayWidth(ln, innerW)...)
		}
		if m.modal.detailAgent != nil {
			footer = "↑↓ 滚动  s 引导  c 取消  x 终止  R 重拉"
			if m.cfg.OnFocusAgentPane != nil {
				footer += "  f 聚焦"
			}
			footer += "  Esc 关闭"
		} else {
			footer = "↑↓/jk 滚动  Esc/Enter 关闭"
		}

	case modalInbox:
		bodyLines, footer = m.buildInboxModalLines(innerW)

	case modalPostMessage:
		bodyLines, footer = m.buildPostModalLines(innerW)

	case modalSpawnAgent:
		bodyLines, footer = m.buildSpawnModalLines(innerW)

	case modalSteerAgent:
		bodyLines, footer = m.buildSteerModalLines(innerW)

	case modalConfirm:
		bodyLines, footer = m.buildConfirmModalLines(innerW)
	}

	if m.modal.errText != "" {
		bodyLines = append(bodyLines, "")
		for _, el := range wrapDisplayWidth(tuiIconBlocked+" "+m.modal.errText, innerW) {
			bodyLines = append(bodyLines, m.theme.dead.Render(el))
		}
	}

	// 可滚动裁剪（仅对列表/详情/帮助/TCB 等长文本启用滚动）
	maxScroll := max(0, len(bodyLines)-bodyMaxH)
	if m.modal.scroll > maxScroll {
		m.modal.scroll = maxScroll
	}
	if m.modal.scroll < 0 {
		m.modal.scroll = 0
	}
	visible := bodyLines
	if len(bodyLines) > bodyMaxH {
		visible = bodyLines[m.modal.scroll:min(len(bodyLines), m.modal.scroll+bodyMaxH)]
	}

	// 组装含 1 列左右内边距与底部分割提示行的框内文本
	padded := make([]string, 0, modalH-2)
	for i := 0; i < bodyMaxH; i++ {
		if i < len(visible) {
			padded = append(padded, " "+padOrTruncateANSI(visible[i], innerW)+" ")
		} else {
			padded = append(padded, strings.Repeat(" ", innerW+2))
		}
	}
	sep := m.theme.inactiveBorder.Render(strings.Repeat("─", innerW+2))
	padded = append(padded, sep)
	padded = append(padded, " "+m.theme.muted.Render(truncateDisplayWidth(footer, innerW))+" ")

	borderSt := m.theme.activeBorder
	titleSt := m.theme.activeTitle
	if m.modal.danger {
		borderSt = m.theme.dangerBorder
		titleSt = m.theme.dangerTitle
	} else if m.modal.warn {
		borderSt = m.theme.warnBorder
		titleSt = m.theme.warnTitle
	}

	scrollBadge := ""
	if maxScroll > 0 {
		scrollBadge = fmt.Sprintf("%d/%d", m.modal.scroll+1, maxScroll+1)
	}
	box := renderPanelBox(m.theme, panelBoxOpts{
		title:       m.modal.title,
		badge:       m.modal.badge,
		footer:      scrollBadge,
		lines:       padded,
		width:       modalW,
		height:      modalH,
		focused:     true,
		borderStyle: &borderSt,
		titleStyle:  &titleSt,
	})

	mx := max(0, (w-modalW)/2)
	my := max(0, (h-modalH)/2)
	m.modal.rect = uiRect{x: mx, y: my, w: modalW, h: modalH}

	baseLayer := lipgloss.NewLayer(base).ID("base").X(0).Y(0).Z(0)
	modalLayer := lipgloss.NewLayer(box).ID("modal").X(mx).Y(my).Z(1)
	comp := lipgloss.NewCompositor(baseLayer, modalLayer)
	rendered := comp.Render()

	// 严守宽高红线：确保叠加后总行数 == h 且每行可见宽度 <= w
	rows := strings.Split(rendered, "\n")
	if len(rows) > h {
		rows = rows[:h]
	}
	for len(rows) < h {
		rows = append(rows, strings.Repeat(" ", w))
	}
	for i := range rows {
		rows[i] = padOrTruncateANSI(rows[i], w)
	}
	return strings.Join(rows, "\n")
}

func (m *BoardTUIModel) buildHelpModalLines(w int) []string {
	entries := [][2]string{
		{"[导航与视图]", ""},
		{"j/k 或 ↑/↓", "在当前焦点面板移动行游标或滚动详情"},
		{"h/l 或 Tab/Shift+Tab", "在 左栏(Swarms/Nodes) / 中栏 / 右详情栏 之间切换焦点"},
		{"1 / 2 / 3", "切换主视图：1:Agents  2:Board  3:Inbox&Tasks"},
		{"[ / ]", "快速切换上一个 / 下一个 Swarm（自动切换实时流）"},
		{"g / G", "跳到当前列表顶部 / 底部"},
		{"/", "实时关键词筛选当前视图（Esc 清除筛选）"},
		{"Enter", "打开当前选中项完整详情 / 审批 Modal"},
		{"r", "立即手动刷新全量快照"},
		{"", ""},
		{"[高频作战闭环]", ""},
		{"a / d", "批准 / 拒绝当前审批卡（高敏/在场卡严格走 TCB 确认）"},
		{"o", "在浏览器打开当前卡片的 /tcb/confirm 验签链接"},
		{"m", "向当前 Swarm 发板面消息（正文含 @member 自动唤醒）"},
		{"n", "拉起新 Worker（留空字段走服务端默认继承）"},
		{"s / c", "向选中 Agent 发送 Steer 引导 / 取消当前轮"},
		{"x / R", "危险二次确认 Kill Agent / Respawn 重拉 Agent"},
		{"e", "调用 ExplainAgent 展示卡住白盒归因证据链"},
		{"X / U", "急停当前 Swarm / 解除 Swarm 急停锁"},
		{"w", "在默认浏览器打开当前视图对应的 Web Console"},
		{"", ""},
		{"[原生鼠标]", ""},
		{"左键点击", "切换焦点面板、点击视图标签、选中 Swarm/Node/行项、点红警进 Inbox"},
		{"鼠标滚轮", "仅滚动鼠标悬停所在面板，不触发方向键暴走"},
		{"q / Ctrl+C", "干净退出 TUI 并恢复终端"},
	}
	var out []string
	for _, e := range entries {
		if e[1] == "" {
			if e[0] == "" {
				out = append(out, "")
			} else {
				out = append(out, m.theme.sectionHdr.Render(truncateDisplayWidth(e[0], w)))
			}
			continue
		}
		line := m.theme.keyHint.Render(padDisplayWidth(e[0], min(22, w/2))) + " " + e[1]
		out = append(out, truncateANSI(line, w))
	}
	return out
}

func (m *BoardTUIModel) buildInboxModalLines(w int) ([]string, string) {
	c := m.modal.inboxCard
	var lines []string
	addKV := func(k, v string) {
		if v == "" {
			return
		}
		prefix := m.theme.muted.Render(padDisplayWidth(k+":", 12)) + " "
		avail := max(8, w-13)
		wrapped := wrapDisplayWidth(v, avail)
		for i, wl := range wrapped {
			if i == 0 {
				lines = append(lines, prefix+wl)
			} else {
				lines = append(lines, strings.Repeat(" ", 13)+wl)
			}
		}
	}

	addKV("Card ID", firstNonEmpty(c.CardID, c.ItemID))
	if c.ShortCode != "" {
		addKV("短码", c.ShortCode)
	}
	addKV("类型/动作", firstNonEmpty(c.ActionType, c.Kind))
	if c.AuthorityName != "" {
		addKV("权威域", c.AuthorityName)
	}
	if c.SwarmID != "" || c.AgentID != "" {
		addKV("归属", fmt.Sprintf("%s / %s", firstNonEmpty(c.SwarmID, "-"), firstNonEmpty(c.AgentID, "-")))
	}
	if c.Expired {
		lines = append(lines, m.theme.dead.Render("状态: 已过期 (EXPIRED)"))
	} else if c.ExpiresInSec > 0 {
		addKV("剩余有效", formatCountdown(c.ExpiresInSec))
	}
	if len(c.RenderedParams) > 0 {
		lines = append(lines, m.theme.sectionHdr.Render("已渲染参数:"))
		for _, p := range c.RenderedParams {
			val := p.NewValue
			if p.OldValue != "" {
				val = p.OldValue + " -> " + p.NewValue
			}
			crit := ""
			if p.Critical {
				crit = " [关键]"
			}
			for _, wl := range wrapDisplayWidth(fmt.Sprintf("  %s = %s%s", p.Label, val, crit), w) {
				lines = append(lines, wl)
			}
		}
	} else if c.Summary != "" {
		addKV("摘要", c.Summary)
	}
	if c.OperatorSummaryUnsigned != "" {
		lines = append(lines, m.theme.muted.Render("[未签名 Operator 附注，不作为签字依据]:"))
		for _, wl := range wrapDisplayWidth("  "+c.OperatorSummaryUnsigned, w) {
			lines = append(lines, m.theme.muted.Render(wl))
		}
	}

	if c.Kind == "QUESTION" {
		lines = append(lines, "")
		lines = append(lines, m.theme.sectionHdr.Render("自由文本回复 (InboxService.AnswerQuestion):"))
		m.modal.inboxAnswer.SetWidth(w)
		lines = append(lines, strings.Split(m.modal.inboxAnswer.View(), "\n")...)
		return lines, "Ctrl+S/Ctrl+Enter 提交回复  Esc 取消"
	}

	if c.RequiresTCB {
		lines = append(lines, "")
		warnMsg := fmt.Sprintf("%s 安全红线：此卡需主权/在场验签 (%s)，TUI 严禁绕过签字！",
			tuiIconBlocked, firstNonEmpty(c.RequiredPresence, c.SovereignClass, c.Kind))
		for _, wl := range wrapDisplayWidth(warnMsg, w) {
			lines = append(lines, m.theme.dead.Render(wl))
		}
		if len(c.RequiredSigners) > 1 {
			addKV("多签要求", strings.Join(c.RequiredSigners, ", "))
		}
		tcbURL := buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID)
		if tcbURL != "" {
			addKV("TCB 确认页", tcbURL)
		} else {
			addKV("TCB 确认页", "未配置 TCB Origin，请使用独立可信端或 CLI 验签")
		}
		if c.ShortCode != "" {
			addKV("核对短码", c.ShortCode)
		}
		cliCmd := "nervctl device sign --card " + firstNonEmpty(c.CardID, "<card_id>")
		if c.ShortCode != "" && c.CardID == "" {
			cliCmd = "nervctl device sign --short-code " + c.ShortCode
		}
		addKV("CLI 验签", cliCmd)
		return lines, "o 浏览器打开 TCB 确认页  ↑↓ 滚动  Esc 关闭"
	}

	// 普通直批卡
	lines = append(lines, "")
	if c.LocalTrustOnly {
		lines = append(lines, m.theme.blocked.Render("提示: LOCAL_TRUST_ONLY（会话直批，对本机同 UID Agent 无防护）"))
	}
	approveLabel := "  批准 (Approve)  "
	denyLabel := "  拒绝 (Deny)  "
	var choiceBar string
	if m.modal.inboxApprove {
		choiceBar = m.theme.tabActive.Render(approveLabel) + "  " + m.theme.tabInactive.Render("["+strings.TrimSpace(denyLabel)+"]")
	} else {
		choiceBar = m.theme.tabInactive.Render("["+strings.TrimSpace(approveLabel)+"]") + "  " + m.theme.alertBadge.Render(denyLabel)
	}
	lines = append(lines, "决策选项: "+choiceBar)
	m.modal.inboxRemark.SetWidth(max(10, w-8))
	lines = append(lines, "可选备注: "+m.modal.inboxRemark.View())
	return lines, "Tab/←→ 切换批准/拒绝  Enter 提交  o 开 TCB  Esc 取消"
}

func (m *BoardTUIModel) buildPostModalLines(w int) ([]string, string) {
	scopeRef := boardScopeForSnapshotSwarm(m.Snapshot, m.SelectedSwarm, m.cfg.Global.Issuer)
	lines := []string{
		m.theme.muted.Render("目标作用域: ") + truncateDisplayWidth(scopeRef, max(10, w-12)),
	}
	m.modal.postChannel.SetWidth(max(10, w-10))
	chPrefix := "频道: "
	if m.modal.postFocus == 1 {
		chPrefix = m.theme.activeTitle.Render(tuiIconCursor + " 频道: ")
	}
	lines = append(lines, chPrefix+m.modal.postChannel.View())
	bodyTitle := "消息正文（正文含 @member 自动唤醒对应成员）:"
	if m.modal.postFocus == 0 {
		bodyTitle = m.theme.activeTitle.Render(tuiIconCursor + " " + bodyTitle)
	} else {
		bodyTitle = m.theme.muted.Render(bodyTitle)
	}
	lines = append(lines, bodyTitle)
	m.modal.postBody.SetWidth(w)
	lines = append(lines, strings.Split(m.modal.postBody.View(), "\n")...)
	return lines, "Ctrl+S/Ctrl+Enter 发送  Tab 切频道/正文  Esc 取消"
}

func (m *BoardTUIModel) buildSpawnModalLines(w int) ([]string, string) {
	labels := []string{"名称", "驱动", "角色", "模型", "节点", "任务"}
	lines := []string{
		m.theme.muted.Render(fmt.Sprintf("Swarm: %s  目录: %s（留空项走服务端默认继承）",
			m.SelectedSwarm, firstNonEmpty(m.cfg.Cwd, "-"))),
		"",
	}
	inputW := max(10, w-10)
	for i := range m.modal.spawnFields {
		m.modal.spawnFields[i].SetWidth(inputW)
		lbl := padDisplayWidth(labels[i]+":", 6)
		if i == m.modal.spawnFocus {
			lbl = m.theme.activeTitle.Render(tuiIconCursor + " " + lbl)
		} else {
			lbl = m.theme.muted.Render("  " + lbl)
		}
		lines = append(lines, lbl+m.modal.spawnFields[i].View())
	}
	return lines, "Tab/↑↓ 切字段  Enter 下一项/提交  Ctrl+S 立即拉起  Esc 取消"
}

func (m *BoardTUIModel) buildSteerModalLines(w int) ([]string, string) {
	ag := m.modal.steerAgent
	lines := []string{
		fmt.Sprintf("目标 Agent: %s (%s)  驱动: %s  状态: %s", ag.Name, ag.AgentID, firstNonEmpty(ag.Harness, "-"), ag.State),
	}
	h := strings.ToLower(ag.Harness)
	if h == "acp" || h == "antigravity" {
		lines = append(lines, m.theme.blocked.Render(tuiIconBlocked+" 提示: ACP/Antigravity 不支持运行中 steer，可改用 c 取消当前轮"))
	}
	lines = append(lines, "")
	lines = append(lines, m.theme.sectionHdr.Render("引导指令正文:"))
	m.modal.steerBody.SetWidth(w)
	lines = append(lines, strings.Split(m.modal.steerBody.View(), "\n")...)
	return lines, "Ctrl+S/Ctrl+Enter 发送引导  Esc 取消"
}

func (m *BoardTUIModel) buildConfirmModalLines(w int) ([]string, string) {
	var lines []string
	switch m.modal.confirmKind {
	case confirmCancelTurn:
		ag := m.modal.confirmAgent
		lines = append(lines, fmt.Sprintf("确认取消 Agent %s (%s) 的当前在途回合？", ag.Name, ag.AgentID))
		lines = append(lines, "")
		m.modal.confirmInput.SetWidth(max(10, w-8))
		lines = append(lines, "原因: "+m.modal.confirmInput.View())
		return lines, "Enter 确认取消当前轮  Esc 返回"

	case confirmKillAgent:
		ag := m.modal.confirmAgent
		for _, wl := range wrapDisplayWidth(fmt.Sprintf("%s 危险警告：Kill 不可逆！将永久终止 Agent %s (%s) 并删除其托管 worktree（%s）。",
			tuiIconBlocked, ag.Name, ag.AgentID, firstNonEmpty(ag.Worktree, "无")), w) {
			lines = append(lines, m.theme.dead.Render(wl))
		}
		lines = append(lines, "")
		m.modal.confirmInput.SetWidth(max(10, w-10))
		lines = append(lines, "二次确认: "+m.modal.confirmInput.View())
		return lines, "输入 kill 或 Agent 名称后按 Enter 执行  Esc 取消"

	case confirmRespawnAgent:
		ag := m.modal.confirmAgent
		lines = append(lines, fmt.Sprintf("确认重拉 Agent %s (%s) (RESPAWN_FROM_HANDOFF)？", ag.Name, ag.AgentID))
		lines = append(lines, "")
		m.modal.confirmInput.SetWidth(max(10, w-8))
		lines = append(lines, "原因: "+m.modal.confirmInput.View())
		return lines, "Enter 确认重拉  Esc 取消"

	case confirmEmergencyStop:
		for _, wl := range wrapDisplayWidth(fmt.Sprintf("%s 危险警告：急停将立即冻结 Swarm %s 全部成员准入并下发停止锁（需显式 U 解除）。",
			tuiIconBlocked, m.modal.confirmSwarm), w) {
			lines = append(lines, m.theme.dead.Render(wl))
		}
		lines = append(lines, "")
		m.modal.confirmInput.SetWidth(max(10, w-10))
		lines = append(lines, "二次确认: "+m.modal.confirmInput.View())
		return lines, "输入 stop 后按 Enter 触发急停  Esc 取消"

	case confirmResumeStop:
		lines = append(lines, fmt.Sprintf("确认显式解除 Swarm %s 的急停锁？", m.modal.confirmSwarm))
		lines = append(lines, "")
		m.modal.confirmInput.SetWidth(max(10, w-14))
		m.modal.confirmExtra.SetWidth(max(10, w-14))
		epLbl := "  stop_epoch: "
		rsLbl := "  恢复原因:   "
		if m.modal.confirmFocus == 0 {
			epLbl = m.theme.activeTitle.Render(tuiIconCursor + " stop_epoch: ")
		} else {
			rsLbl = m.theme.activeTitle.Render(tuiIconCursor + " 恢复原因:   ")
		}
		lines = append(lines, epLbl+m.modal.confirmInput.View())
		lines = append(lines, rsLbl+m.modal.confirmExtra.View())
		return lines, "Tab 切字段  Enter 确认解除急停锁  Esc 取消"
	}
	return lines, "Esc 关闭"
}
