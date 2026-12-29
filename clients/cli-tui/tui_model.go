package clitui

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

type focusPane int

const (
	paneSidebar focusPane = iota
	paneMain
	paneDetail
)

type layoutTier int

const (
	layoutNarrow layoutTier = iota
	layoutMedium
	layoutWide
)

type toastLevel int

const (
	toastNone toastLevel = iota
	toastInfo
	toastOK
	toastWarn
	toastErr
)

type toastState struct {
	level toastLevel
	text  string
	id    uint64
}

type uiRect struct {
	x, y, w, h int
}

func (r uiRect) contains(x, y int) bool {
	return r.w > 0 && r.h > 0 && x >= r.x && x < r.x+r.w && y >= r.y && y < r.y+r.h
}

type hitRow struct {
	y     int
	index int
}

type sidebarEntry struct {
	isNode bool
	index  int // Swarms 或 Nodes 切片下标
}

type boardListEntry struct {
	isRoom bool
	index  int // Messages 或 Rooms 切片下标
}

type inboxTaskEntry struct {
	isTask bool
	index  int // InboxCards 或 Tasks 切片下标
}

// BoardTUIModel 是 NERV 基于 Charm v2 (Bubble Tea v2 + Lip Gloss v2 + Bubbles v2) 的第一等交互式 TUI 模型。
// 兼具 Superfile 透明自适应三栏视觉与 NERV 全闭环审批/消息/Agent/急停/实时流能力。
type BoardTUIModel struct {
	ctx    context.Context
	cfg    BoardTUIConfig
	theme  tuiTheme
	isDark bool

	Host            TermHostInfo
	ActiveTab       int // 0: Agents, 1: Board, 2: Inbox&Tasks
	SelectedSwarm   string
	SwarmCursor     int
	Snapshot        BoardSnapshot
	LastErr         string
	LastRefreshTime string

	width  int
	height int

	focus         focusPane
	sidebarCursor int
	sidebarScroll int
	mainCursor    [3]int
	mainScroll    [3]int
	detailScroll  int

	filterActive bool
	filterQuery  string
	filterInput  textinput.Model

	streamLive       bool
	refreshInFlight  bool
	refreshGen       uint64
	stopEpochBySwarm map[string]uint64
	toast            toastState
	toastSeq         uint64
	modal            tuiModalState

	// 最近一次渲染的面板矩形与行命中表（供原生鼠标点击与局部滚轮命中检测）
	rectTopAlert   uiRect
	rectNarrowPrev uiRect
	rectNarrowNext uiRect
	rectSidebar    uiRect
	rectMain       uiRect
	rectDetail     uiRect
	rectTabs       [3]uiRect
	sidebarHits    []hitRow
	mainHits       []hitRow

	// 外部联动钩子（流切换回调）
	onSwarmChanged func(swarmID, scopeRef string)
}

// NewBoardTUIModel 构造交互看板模型（保留无 IO 依赖的纯模型构造方式，便于单测与离线快照渲染）。
func NewBoardTUIModel(host TermHostInfo, initialSwarm string) *BoardTUIModel {
	return NewBoardTUIModelWithConfig(context.Background(), BoardTUIConfig{
		Host:         host,
		InitialSwarm: initialSwarm,
		Interval:     2 * time.Second,
	})
}

// NewBoardTUIModelWithConfig 使用完整配置构造交互看板模型。
func NewBoardTUIModelWithConfig(ctx context.Context, cfg BoardTUIConfig) *BoardTUIModel {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 2 * time.Second
	}
	w, h := cfg.Width, cfg.Height
	if w <= 0 {
		w = 120
	}
	if h <= 0 {
		h = 32
	}
	fi := newConfiguredTextInput("输入关键词实时筛选（Enter 锁定 / Esc 清除）", 80, true)
	fi.Prompt = "/ "

	m := &BoardTUIModel{
		ctx:              ctx,
		cfg:              cfg,
		theme:            newTUITheme(true),
		isDark:           true,
		Host:             cfg.Host,
		SelectedSwarm:    strings.TrimSpace(cfg.InitialSwarm),
		width:            w,
		height:           h,
		focus:            paneMain,
		filterInput:      fi,
		stopEpochBySwarm: make(map[string]uint64),
	}
	return m
}

// Init 实现 tea.Model：请求终端背景明暗探测并启动周期性保底刷新定时器。
func (m *BoardTUIModel) Init() tea.Cmd {
	var cmds []tea.Cmd
	if m.cfg.IO.IsTTY() {
		cmds = append(cmds, tea.RequestBackgroundColor)
	}
	cmds = append(cmds, cmdPollTick(m.cfg.Interval))
	return tea.Batch(cmds...)
}

// ApplySnapshot 将最新看板快照应用到模型并保持全部游标在合法边界内。
func (m *BoardTUIModel) ApplySnapshot(snap BoardSnapshot, err error) {
	if err != nil {
		m.LastErr = err.Error()
		return
	}
	m.LastErr = ""
	m.Snapshot = snap
	m.LastRefreshTime = snap.UpdatedAt
	if snap.SelectedSwarmID != "" {
		m.SelectedSwarm = snap.SelectedSwarmID
	}
	m.syncSwarmCursor()
	m.clampAllCursors()
}

func (m *BoardTUIModel) syncSwarmCursor() {
	if len(m.Snapshot.Swarms) == 0 {
		m.SwarmCursor = 0
		return
	}
	found := false
	for i, sw := range m.Snapshot.Swarms {
		if sw.SwarmID == m.SelectedSwarm {
			m.SwarmCursor = i
			found = true
			break
		}
	}
	if !found {
		if m.SwarmCursor >= len(m.Snapshot.Swarms) {
			m.SwarmCursor = len(m.Snapshot.Swarms) - 1
		}
		if m.SwarmCursor < 0 {
			m.SwarmCursor = 0
		}
		m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
	}
}

func (m *BoardTUIModel) clampAllCursors() {
	sideLen := len(m.sidebarEntries())
	if sideLen == 0 {
		m.sidebarCursor = 0
		m.sidebarScroll = 0
	} else {
		m.sidebarCursor = clampInt(m.sidebarCursor, 0, sideLen-1)
	}
	for tab := 0; tab < 3; tab++ {
		n := m.mainItemCount(tab)
		if n == 0 {
			m.mainCursor[tab] = 0
			m.mainScroll[tab] = 0
		} else {
			m.mainCursor[tab] = clampInt(m.mainCursor[tab], 0, n-1)
		}
	}
	if m.detailScroll < 0 {
		m.detailScroll = 0
	}
}

func (m *BoardTUIModel) tier() layoutTier {
	if m.width >= 120 {
		return layoutWide
	}
	if m.width >= 86 {
		return layoutMedium
	}
	return layoutNarrow
}

func (m *BoardTUIModel) normalizeFocus() {
	switch m.tier() {
	case layoutNarrow:
		m.focus = paneMain
	case layoutMedium:
		if m.focus == paneDetail {
			m.focus = paneMain
		}
	}
}

func (m *BoardTUIModel) showToast(lvl toastLevel, text string) tea.Cmd {
	m.toastSeq++
	id := m.toastSeq
	m.toast = toastState{level: lvl, text: sanitizeSingleLine(text), id: id}
	return cmdToastTimeout(id, 4500*time.Millisecond)
}

func (m *BoardTUIModel) triggerRefresh(preempt bool) tea.Cmd {
	if m.cfg.FetchFn == nil {
		return nil
	}
	if m.refreshInFlight && !preempt {
		return nil
	}
	m.refreshGen++
	m.refreshInFlight = true
	return cmdFetchSnapshot(m.ctx, m.cfg.FetchFn, m.refreshGen, m.SelectedSwarm)
}

func (m *BoardTUIModel) selectSwarmByIndex(idx int) tea.Cmd {
	if len(m.Snapshot.Swarms) == 0 {
		return nil
	}
	idx = (idx + len(m.Snapshot.Swarms)) % len(m.Snapshot.Swarms)
	sw := m.Snapshot.Swarms[idx]
	changed := sw.SwarmID != m.SelectedSwarm
	m.SwarmCursor = idx
	m.sidebarCursor = idx
	m.SelectedSwarm = sw.SwarmID
	if changed {
		m.mainCursor = [3]int{}
		m.mainScroll = [3]int{}
		m.detailScroll = 0
		if m.onSwarmChanged != nil {
			scope := boardScopeForSnapshotSwarm(m.Snapshot, sw.SwarmID, m.cfg.Global.Issuer)
			m.onSwarmChanged(sw.SwarmID, scope)
		}
	}
	return m.triggerRefresh(true)
}

// Update 实现 tea.Model：统一调度键盘、原生鼠标、窗口尺寸变化、实时流事件、筛选与 Modal 状态机。
func (m *BoardTUIModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width > 0 {
			m.width = msg.Width
		}
		if msg.Height > 0 {
			m.height = msg.Height
		}
		m.normalizeFocus()
		return m, nil

	case tea.BackgroundColorMsg:
		m.isDark = msg.IsDark()
		m.theme = newTUITheme(m.isDark)
		m.filterInput.SetStyles(textinput.DefaultStyles(m.isDark))
		return m, nil

	case pollTickMsg:
		nextTick := cmdPollTick(m.cfg.Interval)
		if m.refreshInFlight {
			return m, nextTick
		}
		return m, tea.Batch(nextTick, m.triggerRefresh(false))

	case streamStatusMsg:
		m.streamLive = msg.live
		return m, nil

	case streamEventMsg:
		return m, m.triggerRefresh(false)

	case externalSwarmMsg:
		sid := strings.TrimSpace(msg.swarmID)
		if sid == "" || sid == m.SelectedSwarm {
			return m, nil
		}
		m.SelectedSwarm = sid
		for i, sw := range m.Snapshot.Swarms {
			if sw.SwarmID == sid {
				m.SwarmCursor = i
				if m.focus != paneSidebar || m.sidebarCursor < len(m.Snapshot.Swarms) {
					m.sidebarCursor = i
				}
				break
			}
		}
		m.mainCursor = [3]int{}
		m.mainScroll = [3]int{}
		m.detailScroll = 0
		if m.onSwarmChanged != nil {
			scope := boardScopeForSnapshotSwarm(m.Snapshot, sid, m.cfg.Global.Issuer)
			m.onSwarmChanged(sid, scope)
		}
		toastCmd := m.showToast(toastInfo, "已跟随宿主切换至 Swarm "+sid)
		return m, tea.Batch(toastCmd, m.triggerRefresh(true))

	case snapshotResultMsg:
		if msg.gen != m.refreshGen {
			return m, nil
		}
		m.refreshInFlight = false
		if msg.err != nil && (errors.Is(msg.err, context.Canceled) || m.ctx.Err() != nil) {
			return m, nil
		}
		m.ApplySnapshot(msg.snap, msg.err)
		if msg.err == nil && m.cfg.OnSnapshot != nil {
			m.cfg.OnSnapshot(msg.snap)
		}
		return m, nil

	case actionDoneMsg:
		lvl := toastErr
		if msg.ok {
			lvl = toastOK
		}
		if msg.warn {
			lvl = toastWarn
		}
		if msg.stopSwarmID != "" && msg.stopEpoch > 0 {
			m.stopEpochBySwarm[msg.stopSwarmID] = msg.stopEpoch
		}
		cmds := []tea.Cmd{m.showToast(lvl, msg.message)}
		if msg.refresh {
			cmds = append(cmds, m.triggerRefresh(true))
		}
		return m, tea.Batch(cmds...)

	case explainResultMsg:
		if m.modal.kind == modalDetail && m.modal.badge == "EXPLAIN" {
			m.modal.detailLoaded = true
			if msg.err != nil {
				m.modal.detailLines = []string{"查询白盒归因失败: " + msg.err.Error()}
			} else {
				m.modal.detailLines = msg.lines
			}
			m.modal.scroll = 0
		}
		return m, nil

	case toastClearMsg:
		if m.toast.id == msg.id {
			m.toast = toastState{}
		}
		return m, nil

	case tea.MouseClickMsg:
		return m, m.handleMouseClick(msg.Mouse())

	case tea.MouseWheelMsg:
		return m, m.handleMouseWheel(msg.Mouse())

	case tea.KeyPressMsg:
		// 1. 优先路由至居中 Modal
		if m.modal.isOpen() {
			return m, m.updateModal(msg)
		}
		// 2. 其次路由至实时筛选输入框（/）
		if m.filterActive {
			return m, m.updateFilterInput(msg)
		}
		// 3. 主界面热键与导航
		return m, m.handleKeyPress(msg)
	}
	return m, nil
}

func (m *BoardTUIModel) updateFilterInput(msg tea.KeyPressMsg) tea.Cmd {
	switch msg.String() {
	case "ctrl+c":
		return tea.Quit
	case "esc":
		m.filterActive = false
		m.filterQuery = ""
		m.filterInput.SetValue("")
		m.filterInput.Blur()
		m.clampAllCursors()
		return nil
	case "enter":
		m.filterActive = false
		m.filterInput.Blur()
		m.clampAllCursors()
		return nil
	}
	var cmd tea.Cmd
	m.filterInput, cmd = m.filterInput.Update(msg)
	m.filterQuery = strings.TrimSpace(m.filterInput.Value())
	m.mainCursor[m.ActiveTab] = 0
	m.mainScroll[m.ActiveTab] = 0
	m.clampAllCursors()
	return cmd
}

func (m *BoardTUIModel) handleKeyPress(msg tea.KeyPressMsg) tea.Cmd {
	ks := msg.String()
	switch ks {
	case "q", "ctrl+c":
		return tea.Quit
	case "esc":
		if m.filterQuery != "" {
			m.filterQuery = ""
			m.filterInput.SetValue("")
			m.clampAllCursors()
			return nil
		}
		return nil
	case "?":
		m.openHelpModal()
		return nil
	case "1":
		m.ActiveTab = 0
		m.focus = paneMain
		m.detailScroll = 0
		return nil
	case "2":
		m.ActiveTab = 1
		m.focus = paneMain
		m.detailScroll = 0
		return nil
	case "3":
		m.ActiveTab = 2
		m.focus = paneMain
		m.detailScroll = 0
		return nil
	case "tab", "l", "right":
		m.cycleFocus(1)
		return nil
	case "shift+tab", "h", "left":
		m.cycleFocus(-1)
		return nil
	case "]":
		if len(m.Snapshot.Swarms) > 1 {
			return m.selectSwarmByIndex(m.SwarmCursor + 1)
		}
		return nil
	case "[":
		if len(m.Snapshot.Swarms) > 1 {
			return m.selectSwarmByIndex(m.SwarmCursor - 1)
		}
		return nil
	case "j", "down":
		return m.moveCursor(1)
	case "k", "up":
		return m.moveCursor(-1)
	case "pgdown", "ctrl+d":
		return m.moveCursor(6)
	case "pgup", "ctrl+u":
		return m.moveCursor(-6)
	case "g", "home":
		return m.jumpCursorTop()
	case "G", "end":
		return m.jumpCursorBottom()
	case "/":
		m.focus = paneMain
		m.filterActive = true
		m.filterInput.Focus()
		return nil
	case "r":
		toastCmd := m.showToast(toastInfo, "正在刷新看板快照...")
		return tea.Batch(toastCmd, m.triggerRefresh(true))
	case "enter":
		return m.handleEnterKey()
	case "a":
		return m.openInboxAction(true)
	case "d":
		return m.openInboxAction(false)
	case "o":
		return m.handleOpenTCB()
	case "m":
		if m.SelectedSwarm == "" {
			return m.showToast(toastWarn, "当前无可用 Swarm，无法发消息")
		}
		m.openPostMessageModal()
		return nil
	case "n":
		if m.SelectedSwarm == "" {
			return m.showToast(toastWarn, "请先选择一个 Swarm")
		}
		m.openSpawnAgentModal()
		return nil
	case "s":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		m.openSteerAgentModal(ag)
		return nil
	case "c":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		m.openConfirmModal(confirmCancelTurn, ag, ag.SwarmID)
		return nil
	case "x":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		m.openConfirmModal(confirmKillAgent, ag, ag.SwarmID)
		return nil
	case "R":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		m.openConfirmModal(confirmRespawnAgent, ag, ag.SwarmID)
		return nil
	case "e":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		return m.openExplainModal(ag)
	case "f":
		if m.cfg.OnFocusAgentPane != nil {
			ag, ok := m.selectedAgent()
			if !ok {
				return m.showToast(toastWarn, "请先选中一个 Agent")
			}
			return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
		}
		return nil
	case "X":
		if m.SelectedSwarm == "" {
			return m.showToast(toastWarn, "当前未选中 Swarm")
		}
		m.openConfirmModal(confirmEmergencyStop, BoardAgentItem{}, m.SelectedSwarm)
		return nil
	case "U":
		if m.SelectedSwarm == "" {
			return m.showToast(toastWarn, "当前未选中 Swarm")
		}
		m.openConfirmModal(confirmResumeStop, BoardAgentItem{}, m.SelectedSwarm)
		return nil
	case "w":
		target := buildWebConsoleURL(m.Snapshot.WebURL, m.SelectedSwarm, m.ActiveTab)
		return cmdOpenBrowser(m.cfg.OpenURLFn, "Web Console", target)
	}
	return nil
}

func (m *BoardTUIModel) cycleFocus(delta int) {
	switch m.tier() {
	case layoutNarrow:
		// 窄屏下 Tab 切主视图，兼顾老肌肉记忆
		m.ActiveTab = (m.ActiveTab + delta + 3) % 3
		m.focus = paneMain
		m.detailScroll = 0
	case layoutMedium:
		order := []focusPane{paneSidebar, paneMain}
		idx := 0
		if m.focus == paneMain {
			idx = 1
		}
		m.focus = order[(idx+delta+len(order))%len(order)]
	case layoutWide:
		order := []focusPane{paneSidebar, paneMain, paneDetail}
		idx := int(m.focus)
		m.focus = order[(idx+delta+len(order))%len(order)]
	}
}

func (m *BoardTUIModel) moveCursor(delta int) tea.Cmd {
	switch m.focus {
	case paneSidebar:
		entries := m.sidebarEntries()
		if len(entries) == 0 {
			return nil
		}
		next := clampInt(m.sidebarCursor+delta, 0, len(entries)-1)
		if next == m.sidebarCursor {
			return nil
		}
		m.sidebarCursor = next
		m.detailScroll = 0
		ent := entries[next]
		if !ent.isNode {
			return m.selectSwarmByIndex(ent.index)
		}
		return nil

	case paneMain:
		n := m.mainItemCount(m.ActiveTab)
		if n == 0 {
			return nil
		}
		next := clampInt(m.mainCursor[m.ActiveTab]+delta, 0, n-1)
		m.mainCursor[m.ActiveTab] = next
		m.detailScroll = 0
		return nil

	case paneDetail:
		m.detailScroll = max(0, m.detailScroll+delta)
		return nil
	}
	return nil
}

func (m *BoardTUIModel) jumpCursorTop() tea.Cmd {
	switch m.focus {
	case paneSidebar:
		m.sidebarCursor = 0
		m.sidebarScroll = 0
		if entries := m.sidebarEntries(); len(entries) > 0 && !entries[0].isNode {
			return m.selectSwarmByIndex(entries[0].index)
		}
	case paneMain:
		m.mainCursor[m.ActiveTab] = 0
		m.mainScroll[m.ActiveTab] = 0
		m.detailScroll = 0
	case paneDetail:
		m.detailScroll = 0
	}
	return nil
}

func (m *BoardTUIModel) jumpCursorBottom() tea.Cmd {
	switch m.focus {
	case paneSidebar:
		entries := m.sidebarEntries()
		if len(entries) > 0 {
			m.sidebarCursor = len(entries) - 1
			if !entries[m.sidebarCursor].isNode {
				return m.selectSwarmByIndex(entries[m.sidebarCursor].index)
			}
		}
	case paneMain:
		n := m.mainItemCount(m.ActiveTab)
		if n > 0 {
			m.mainCursor[m.ActiveTab] = n - 1
			m.detailScroll = 0
		}
	case paneDetail:
		m.detailScroll += 200
	}
	return nil
}

func (m *BoardTUIModel) handleEnterKey() tea.Cmd {
	if m.focus == paneSidebar {
		entries := m.sidebarEntries()
		if m.sidebarCursor >= 0 && m.sidebarCursor < len(entries) {
			ent := entries[m.sidebarCursor]
			if !ent.isNode {
				return m.selectSwarmByIndex(ent.index)
			}
			nd := m.Snapshot.Nodes[ent.index]
			m.openDetailModal(fmt.Sprintf("%s 节点详情 · %s", tuiIconSwarm, nd.NodeID), "NODE", m.buildNodeDetailLines(nd), nil)
		}
		return nil
	}
	// 主工作区选中审批卡时，Enter 直接进入审批/TCB 详情 Modal
	if m.ActiveTab == 2 {
		if card, ok := m.selectedInboxCard(); ok {
			m.openInboxModal(card, true)
			return nil
		}
	}
	title, badge, lines, ag := m.currentDetailContent()
	if len(lines) > 0 {
		m.openDetailModal(title, badge, lines, ag)
	}
	return nil
}

func (m *BoardTUIModel) openInboxAction(approve bool) tea.Cmd {
	if card, ok := m.selectedInboxCard(); ok {
		m.openInboxModal(card, approve)
		return nil
	}
	// 在 Agent 视图按下 a/d 时，自动定位该 Agent 关联的待审批卡
	if m.ActiveTab == 0 {
		if ag, ok := m.selectedAgent(); ok {
			for _, c := range m.Snapshot.InboxCards {
				if c.AgentID == ag.AgentID {
					m.openInboxModal(c, approve)
					return nil
				}
			}
		}
	}
	// 回退到全局首个待审批卡
	if len(m.Snapshot.InboxCards) > 0 {
		m.openInboxModal(m.Snapshot.InboxCards[0], approve)
		return nil
	}
	return m.showToast(toastInfo, "当前无待处理审批卡")
}

func (m *BoardTUIModel) handleOpenTCB() tea.Cmd {
	if card, ok := m.selectedInboxCard(); ok {
		target := buildTCBConfirmURL(m.Snapshot.TCBURL, card.CardID)
		return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", target)
	}
	if len(m.Snapshot.InboxCards) > 0 {
		target := buildTCBConfirmURL(m.Snapshot.TCBURL, m.Snapshot.InboxCards[0].CardID)
		return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", target)
	}
	target := buildTCBConfirmURL(m.Snapshot.TCBURL, "")
	return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", target)
}

func (m *BoardTUIModel) handleMouseClick(ev tea.Mouse) tea.Cmd {
	if ev.Button != tea.MouseLeft {
		return nil
	}
	x, y := ev.X, ev.Y

	// Modal 打开时：点击框外区域仅关闭只读型浮层，避免误丢输入表单
	if m.modal.isOpen() {
		if !m.modal.rect.contains(x, y) && (m.modal.kind == modalHelp || m.modal.kind == modalDetail) {
			m.modal.close()
		}
		return nil
	}

	// 1. 顶栏待审批告警角标：一键切入 Inbox&Tasks
	if m.rectTopAlert.contains(x, y) {
		m.ActiveTab = 2
		m.focus = paneMain
		m.mainCursor[2] = 0
		m.mainScroll[2] = 0
		return nil
	}

	// 2. 窄屏顶框 Swarm 切换按钮
	if m.rectNarrowPrev.contains(x, y) && len(m.Snapshot.Swarms) > 1 {
		return m.selectSwarmByIndex(m.SwarmCursor - 1)
	}
	if m.rectNarrowNext.contains(x, y) && len(m.Snapshot.Swarms) > 1 {
		return m.selectSwarmByIndex(m.SwarmCursor + 1)
	}

	// 3. 主工作区视图标签栏点击
	for i := 0; i < 3; i++ {
		if m.rectTabs[i].contains(x, y) {
			m.ActiveTab = i
			m.focus = paneMain
			m.detailScroll = 0
			return nil
		}
	}

	// 4. 左栏 Swarms & Nodes 点击切焦点与选行
	if m.rectSidebar.contains(x, y) {
		m.focus = paneSidebar
		for _, h := range m.sidebarHits {
			if h.y == y {
				entries := m.sidebarEntries()
				if h.index >= 0 && h.index < len(entries) {
					m.sidebarCursor = h.index
					m.detailScroll = 0
					if !entries[h.index].isNode {
						return m.selectSwarmByIndex(entries[h.index].index)
					}
				}
				break
			}
		}
		return nil
	}

	// 5. 中栏主列表点击切焦点与选行
	if m.rectMain.contains(x, y) {
		m.focus = paneMain
		for _, h := range m.mainHits {
			if h.y == y {
				n := m.mainItemCount(m.ActiveTab)
				if h.index >= 0 && h.index < n {
					prev := m.mainCursor[m.ActiveTab]
					m.mainCursor[m.ActiveTab] = h.index
					m.detailScroll = 0
					// 再次点击当前已选中的 Inbox 卡直接弹出审批 Modal
					if prev == h.index && m.ActiveTab == 2 {
						if card, ok := m.selectedInboxCard(); ok {
							m.openInboxModal(card, true)
						}
					}
				}
				break
			}
		}
		return nil
	}

	// 6. 右栏详情点击切焦点
	if m.rectDetail.contains(x, y) {
		m.focus = paneDetail
		return nil
	}
	return nil
}

// handleMouseWheel 严格仅滚动鼠标指针悬停所在的单个面板（绝不合成方向键导致列表暴走）。
func (m *BoardTUIModel) handleMouseWheel(ev tea.Mouse) tea.Cmd {
	step := 0
	switch ev.Button {
	case tea.MouseWheelUp:
		step = -2
	case tea.MouseWheelDown:
		step = 2
	default:
		return nil
	}
	x, y := ev.X, ev.Y

	if m.modal.isOpen() {
		m.modal.scroll = max(0, m.modal.scroll+step)
		return nil
	}
	if m.rectSidebar.contains(x, y) {
		entries := m.sidebarEntries()
		if len(entries) > 0 {
			delta := 1
			if step < 0 {
				delta = -1
			}
			m.sidebarCursor = clampInt(m.sidebarCursor+delta, 0, len(entries)-1)
			m.detailScroll = 0
		}
		return nil
	}
	if m.rectDetail.contains(x, y) {
		m.detailScroll = max(0, m.detailScroll+step)
		return nil
	}
	if m.rectMain.contains(x, y) {
		n := m.mainItemCount(m.ActiveTab)
		if n > 0 {
			m.mainCursor[m.ActiveTab] = clampInt(m.mainCursor[m.ActiveTab]+step, 0, n-1)
			m.detailScroll = 0
		}
		return nil
	}
	return nil
}

// ---------- 数据视图过滤与选中项解析 ----------

func (m *BoardTUIModel) sidebarEntries() []sidebarEntry {
	out := make([]sidebarEntry, 0, len(m.Snapshot.Swarms)+len(m.Snapshot.Nodes))
	for i := range m.Snapshot.Swarms {
		out = append(out, sidebarEntry{isNode: false, index: i})
	}
	for i := range m.Snapshot.Nodes {
		out = append(out, sidebarEntry{isNode: true, index: i})
	}
	return out
}

func (m *BoardTUIModel) filteredAgents() []BoardAgentItem {
	q := strings.ToLower(strings.TrimSpace(m.filterQuery))
	var out []BoardAgentItem
	for _, ag := range m.Snapshot.Agents {
		if m.SelectedSwarm != "" && ag.SwarmID != m.SelectedSwarm {
			continue
		}
		if q != "" && !matchesAnyLower(q, ag.Name, ag.AgentID, ag.Role, ag.Harness, ag.Model, ag.NodeID, ag.State, ag.BlockedKind, ag.BlockedReason, ag.Worktree) {
			continue
		}
		out = append(out, ag)
	}
	return out
}

func (m *BoardTUIModel) filteredBoardEntries() []boardListEntry {
	q := strings.ToLower(strings.TrimSpace(m.filterQuery))
	var out []boardListEntry
	for i, msg := range m.Snapshot.Messages {
		if q != "" && !matchesAnyLower(q, msg.From, msg.Channel, msg.Intent, msg.Title, msg.Body, strings.Join(msg.Mentions, " ")) {
			continue
		}
		out = append(out, boardListEntry{isRoom: false, index: i})
	}
	for i, rm := range m.Snapshot.Rooms {
		if q != "" && !matchesAnyLower(q, rm.RoomScopeRef, rm.Topic, rm.Rhythm, rm.Phase) {
			continue
		}
		out = append(out, boardListEntry{isRoom: true, index: i})
	}
	return out
}

func (m *BoardTUIModel) filteredInboxTaskEntries() []inboxTaskEntry {
	q := strings.ToLower(strings.TrimSpace(m.filterQuery))
	var out []inboxTaskEntry
	for i, c := range m.Snapshot.InboxCards {
		if q != "" && !matchesAnyLower(q, c.ShortCode, c.CardID, c.ItemID, c.ActionType, c.Kind, c.Summary, c.SwarmID, c.AgentID, c.AuthorityName) {
			continue
		}
		out = append(out, inboxTaskEntry{isTask: false, index: i})
	}
	for i, tk := range m.Snapshot.Tasks {
		if q != "" && !matchesAnyLower(q, tk.TaskID, tk.Title, tk.Status, tk.Priority, tk.Workstream, tk.AssigneeAgentID, tk.BlockedReason) {
			continue
		}
		out = append(out, inboxTaskEntry{isTask: true, index: i})
	}
	return out
}

func (m *BoardTUIModel) mainItemCount(tab int) int {
	switch tab {
	case 0:
		return len(m.filteredAgents())
	case 1:
		return len(m.filteredBoardEntries())
	case 2:
		return len(m.filteredInboxTaskEntries())
	default:
		return 0
	}
}

func (m *BoardTUIModel) selectedAgent() (BoardAgentItem, bool) {
	agents := m.filteredAgents()
	if len(agents) == 0 {
		return BoardAgentItem{}, false
	}
	idx := clampInt(m.mainCursor[0], 0, len(agents)-1)
	return agents[idx], true
}

func (m *BoardTUIModel) selectedInboxCard() (BoardInboxCard, bool) {
	if m.ActiveTab != 2 {
		return BoardInboxCard{}, false
	}
	entries := m.filteredInboxTaskEntries()
	if len(entries) == 0 {
		return BoardInboxCard{}, false
	}
	idx := clampInt(m.mainCursor[2], 0, len(entries)-1)
	if entries[idx].isTask {
		return BoardInboxCard{}, false
	}
	return m.Snapshot.InboxCards[entries[idx].index], true
}

func matchesAnyLower(q string, fields ...string) bool {
	for _, f := range fields {
		if f != "" && strings.Contains(strings.ToLower(f), q) {
			return true
		}
	}
	return false
}

// ---------- 视图渲染（Bubble Tea v2 View + 离线 Render） ----------

// View 实现 tea.Model：开启备用屏与原生单元格鼠标事件。
func (m *BoardTUIModel) View() tea.View {
	content := m.renderFrame()
	v := tea.NewView(content)
	v.AltScreen = true
	v.MouseMode = tea.MouseModeCellMotion
	v.WindowTitle = fmt.Sprintf("NERV · %s", firstNonEmpty(m.SelectedSwarm, "Board"))
	return v
}

// Render 按指定终端宽高渲染完整帧（严格保证总行数 == height 且每行可见列宽 <= width，零折行）。
func (m *BoardTUIModel) Render(width, height int) string {
	if width <= 0 {
		width = 100
	}
	if height <= 0 {
		height = 30
	}
	if height < 6 {
		height = 6
	}
	m.width = width
	m.height = height
	m.normalizeFocus()
	return m.renderFrame()
}

func (m *BoardTUIModel) renderFrame() string {
	w, h := m.width, m.height
	if w <= 0 {
		w = 100
	}
	if h < 6 {
		h = 6
	}
	m.width = w
	m.height = h
	m.normalizeFocus()

	// 清空上一帧命中表
	m.rectTopAlert = uiRect{}
	m.rectNarrowPrev = uiRect{}
	m.rectNarrowNext = uiRect{}
	m.rectSidebar = uiRect{}
	m.rectMain = uiRect{}
	m.rectDetail = uiRect{}
	m.rectTabs = [3]uiRect{}
	m.sidebarHits = m.sidebarHits[:0]
	m.mainHits = m.mainHits[:0]

	topBar := m.renderTopStatusBar(w)
	hasToast := m.toast.level != toastNone && m.toast.text != "" && h >= 8
	chromeRows := 2 // 顶栏 + 底栏
	if hasToast {
		chromeRows++
	}
	bodyH := max(3, h-chromeRows)

	var body string
	switch m.tier() {
	case layoutWide:
		leftW := clampInt(w*22/100, 26, 30)
		detailW := clampInt(w*30/100, 34, 42)
		mainW := w - leftW - detailW
		m.rectSidebar = uiRect{x: 0, y: 1, w: leftW, h: bodyH}
		m.rectMain = uiRect{x: leftW, y: 1, w: mainW, h: bodyH}
		m.rectDetail = uiRect{x: leftW + mainW, y: 1, w: detailW, h: bodyH}
		leftBox := m.renderSidebarPanel(leftW, bodyH, 1)
		mainBox := m.renderMainPanel(mainW, bodyH, leftW, 1, false)
		detailBox := m.renderDetailPanel(detailW, bodyH)
		body = lipgloss.JoinHorizontal(lipgloss.Top, leftBox, mainBox, detailBox)

	case layoutMedium:
		leftW := clampInt(w*27/100, 24, 28)
		mainW := w - leftW
		m.rectSidebar = uiRect{x: 0, y: 1, w: leftW, h: bodyH}
		m.rectMain = uiRect{x: leftW, y: 1, w: mainW, h: bodyH}
		leftBox := m.renderSidebarPanel(leftW, bodyH, 1)
		mainBox := m.renderMainPanel(mainW, bodyH, leftW, 1, true)
		body = lipgloss.JoinHorizontal(lipgloss.Top, leftBox, mainBox)

	default: // layoutNarrow (< 86, 含 58 列分屏)
		m.rectMain = uiRect{x: 0, y: 1, w: w, h: bodyH}
		body = m.renderMainPanel(w, bodyH, 0, 1, false)
	}

	parts := make([]string, 0, 4)
	parts = append(parts, padOrTruncateANSI(topBar, w))
	parts = append(parts, body)
	if hasToast {
		parts = append(parts, padOrTruncateANSI(m.renderToastLine(w), w))
	}
	parts = append(parts, padOrTruncateANSI(m.renderFooterBar(w), w))

	base := strings.Join(parts, "\n")
	// 严格对齐行数 == h，宽度 <= w
	rows := strings.Split(base, "\n")
	if len(rows) > h {
		rows = rows[:h]
	}
	for len(rows) < h {
		rows = append(rows, strings.Repeat(" ", w))
	}
	for i := range rows {
		rows[i] = padOrTruncateANSI(rows[i], w)
	}
	base = strings.Join(rows, "\n")

	if m.modal.isOpen() {
		return m.renderModalOverlay(base)
	}
	return base
}

func (m *BoardTUIModel) renderTopStatusBar(w int) string {
	s := m.Snapshot.Summary
	hostLabel := string(firstNonEmptyTermHost(m.Host.Kind))
	clock := shortClockTime(m.LastRefreshTime)

	livePart := m.theme.poll.Render(tuiIconPoll + " POLL")
	if m.streamLive {
		livePart = m.theme.live.Render(tuiIconLive + " LIVE")
	}

	var left, right string
	var alertText string
	if s.PendingCards > 0 {
		if w < 72 {
			alertText = fmt.Sprintf(" %s%d ", tuiIconBlocked, s.PendingCards)
		} else {
			alertText = fmt.Sprintf(" %s %d 待审批 ", tuiIconBlocked, s.PendingCards)
		}
	}

	switch {
	case w < 64:
		brand := m.theme.brand.Render(fmt.Sprintf(" %s NERV[%s]", tuiIconSwarm, hostLabel))
		counts := m.theme.muted.Render(fmt.Sprintf(" sw:%d ag:%d", s.SwarmsTotal, s.LiveAgents))
		if s.BlockedAgents > 0 {
			counts += " " + m.theme.blocked.Render(fmt.Sprintf("blk:%d", s.BlockedAgents))
		}
		left = brand + counts
		if alertText != "" {
			leftW := visibleDisplayWidth(left) + 1
			m.rectTopAlert = uiRect{x: leftW, y: 0, w: displayWidth(alertText), h: 1}
			left += " " + m.theme.alertBadge.Render(alertText)
		}
		if m.streamLive {
			right = m.theme.live.Render(tuiIconLive) + " "
		} else {
			right = m.theme.poll.Render(tuiIconPoll) + " "
		}

	case w < 110:
		brand := m.theme.brand.Render(fmt.Sprintf(" %s NERV [%s]", tuiIconSwarm, hostLabel))
		stats := fmt.Sprintf("  Sw:%d", s.SwarmsTotal)
		if s.NodesTotal > 0 {
			stats += fmt.Sprintf(" Nd:%d/%d", s.NodesOnline, s.NodesTotal)
		}
		agStats := "  " + m.theme.running.Render(fmt.Sprintf("%s%d", tuiIconRunning, s.WorkingAgents)) +
			" " + m.theme.waiting.Render(fmt.Sprintf("%s%d", tuiIconWaiting, s.WaitingAgents)) +
			" " + m.theme.blocked.Render(fmt.Sprintf("%s%d", tuiIconBlocked, s.BlockedAgents))
		left = brand + m.theme.muted.Render(stats) + agStats
		if alertText != "" {
			leftW := visibleDisplayWidth(left) + 2
			m.rectTopAlert = uiRect{x: leftW, y: 0, w: displayWidth(alertText), h: 1}
			left += "  " + m.theme.alertBadge.Render(alertText)
		}
		right = livePart + " " + m.theme.muted.Render(shortHHMM(m.LastRefreshTime)+" ")

	default:
		brand := m.theme.brand.Render(fmt.Sprintf(" %s NERV [%s]", tuiIconSwarm, hostLabel))
		nodeStat := ""
		if s.NodesTotal > 0 {
			nodeStat = fmt.Sprintf("  Nodes:%d/%d", s.NodesOnline, s.NodesTotal)
		}
		stats := m.theme.muted.Render(fmt.Sprintf("  Swarms:%d%s", s.SwarmsTotal, nodeStat))
		agStats := "  " +
			m.theme.running.Render(fmt.Sprintf("%s%d run", tuiIconRunning, s.WorkingAgents)) + " " +
			m.theme.waiting.Render(fmt.Sprintf("%s%d wait", tuiIconWaiting, s.WaitingAgents)) + " " +
			m.theme.blocked.Render(fmt.Sprintf("%s%d blk", tuiIconBlocked, s.BlockedAgents))
		left = brand + stats + agStats
		if alertText != "" {
			leftW := visibleDisplayWidth(left) + 2
			m.rectTopAlert = uiRect{x: leftW, y: 0, w: displayWidth(alertText), h: 1}
			left += "  " + m.theme.alertBadge.Render(alertText)
		}
		right = livePart + "  " + m.theme.muted.Render(clock+" ")
	}

	leftW := visibleDisplayWidth(left)
	rightW := visibleDisplayWidth(right)
	gap := w - leftW - rightW
	if gap >= 1 {
		return left + strings.Repeat(" ", gap) + right
	}
	return truncateANSI(left+" "+right, w)
}

func firstNonEmptyTermHost(k TermHostKind) TermHostKind {
	if k == "" {
		return TermHostPlain
	}
	return k
}

// ---------- 左栏：Swarms & Nodes ----------

func (m *BoardTUIModel) renderSidebarPanel(w, h, startY int) string {
	innerW := max(1, w-2)
	bodyH := max(1, h-2)

	type sideLine struct {
		text       string
		entryIndex int // -1 表示标题/空行
	}
	var all []sideLine
	entries := m.sidebarEntries()

	// Swarms 区段
	all = append(all, sideLine{
		text:       m.theme.sectionHdr.Render(fmt.Sprintf(" %s Swarms (%d)", tuiIconSwarm, len(m.Snapshot.Swarms))),
		entryIndex: -1,
	})
	if len(m.Snapshot.Swarms) == 0 {
		all = append(all, sideLine{text: m.theme.muted.Render("  （暂无活跃群）"), entryIndex: -1})
	} else {
		for i, sw := range m.Snapshot.Swarms {
			isCur := m.sidebarCursor == i
			isSel := sw.SwarmID == m.SelectedSwarm
			dot := m.theme.waiting.Render(tuiIconWaiting)
			if sw.BlockedAgents > 0 || sw.PendingCards > 0 {
				dot = m.theme.blocked.Render(tuiIconBlocked)
			} else if sw.WorkingAgents > 0 {
				dot = m.theme.running.Render(tuiIconRunning)
			}
			prefix := " "
			if isCur && m.focus == paneSidebar {
				prefix = tuiIconCursor
			} else if isSel {
				prefix = "·"
			}
			cwdMark := ""
			if sw.CWDMatched {
				cwdMark = "*"
			}
			badge := ""
			if sw.PendingCards > 0 {
				badge = fmt.Sprintf(" !%d", sw.PendingCards)
			} else {
				badge = fmt.Sprintf(" %d/%d", sw.WorkingAgents, sw.WorkingAgents+sw.WaitingAgents+sw.BlockedAgents)
			}
			badgeW := displayWidth(badge)
			nameAvail := max(4, innerW-5-badgeW)
			label := truncateDisplayWidth(cwdMark+sanitizeSingleLine(firstNonEmpty(sw.SwarmID, sw.Title)), nameAvail)
			pad := max(1, innerW-4-displayWidth(label)-badgeW)

			var line string
			if isCur && m.focus == paneSidebar {
				plain := fmt.Sprintf(" %s %s%s%s", prefix, label, strings.Repeat(" ", pad+1), badge)
				line = m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
			} else {
				styledBadge := m.theme.muted.Render(badge)
				if sw.PendingCards > 0 {
					styledBadge = m.theme.dead.Render(badge)
				}
				nameSt := m.theme.text
				if isSel {
					nameSt = m.theme.activeTitle
				}
				line = fmt.Sprintf(" %s %s %s%s%s", prefix, dot, nameSt.Render(label), strings.Repeat(" ", pad), styledBadge)
			}
			all = append(all, sideLine{text: line, entryIndex: i})
		}
	}

	// Nodes 区段
	all = append(all, sideLine{text: "", entryIndex: -1})
	all = append(all, sideLine{
		text:       m.theme.sectionHdr.Render(fmt.Sprintf(" %s Nodes (%d/%d)", tuiIconSwarm, m.Snapshot.Summary.NodesOnline, len(m.Snapshot.Nodes))),
		entryIndex: -1,
	})
	if len(m.Snapshot.Nodes) == 0 {
		all = append(all, sideLine{text: m.theme.muted.Render("  （本机/无节点列表）"), entryIndex: -1})
	} else {
		baseIdx := len(m.Snapshot.Swarms)
		for i, nd := range m.Snapshot.Nodes {
			eIdx := baseIdx + i
			isCur := m.sidebarCursor == eIdx
			dot := m.theme.muted.Render(tuiIconNodeOff)
			if nd.Online {
				dot = m.theme.running.Render(tuiIconNodeOn)
			}
			hSum := ""
			if len(nd.Harnesses) > 0 {
				hSum = " " + strings.Join(nd.Harnesses, ",")
			}
			prefix := " "
			if isCur && m.focus == paneSidebar {
				prefix = tuiIconCursor
			}
			if isCur && m.focus == paneSidebar {
				plain := fmt.Sprintf(" %s %s%s", prefix, sanitizeSingleLine(nd.NodeID), hSum)
				all = append(all, sideLine{text: m.theme.selectedRow.Render(padDisplayWidth(plain, innerW)), entryIndex: eIdx})
			} else {
				nid := truncateDisplayWidth(sanitizeSingleLine(nd.NodeID), max(4, innerW-5))
				rem := innerW - 4 - displayWidth(nid)
				hs := ""
				if rem > 2 && hSum != "" {
					hs = m.theme.muted.Render(truncateDisplayWidth(hSum, rem))
				}
				all = append(all, sideLine{
					text:       fmt.Sprintf(" %s %s %s%s", prefix, dot, nid, hs),
					entryIndex: eIdx,
				})
			}
		}
	}

	// 找到当前光标所在视觉行并自动滚动保持可见
	cursorRow := 0
	for i, ln := range all {
		if ln.entryIndex == m.sidebarCursor && len(entries) > 0 {
			cursorRow = i
			break
		}
	}
	if cursorRow < m.sidebarScroll {
		m.sidebarScroll = cursorRow
	}
	if cursorRow >= m.sidebarScroll+bodyH {
		m.sidebarScroll = cursorRow - bodyH + 1
	}
	maxScroll := max(0, len(all)-bodyH)
	m.sidebarScroll = clampInt(m.sidebarScroll, 0, maxScroll)

	visibleLines := make([]string, 0, bodyH)
	for row := 0; row < bodyH && m.sidebarScroll+row < len(all); row++ {
		sl := all[m.sidebarScroll+row]
		visibleLines = append(visibleLines, sl.text)
		if sl.entryIndex >= 0 {
			m.sidebarHits = append(m.sidebarHits, hitRow{y: startY + 1 + row, index: sl.entryIndex})
		}
	}

	footer := ""
	if len(entries) > 0 {
		footer = fmt.Sprintf("%d/%d", m.sidebarCursor+1, len(entries))
	}
	return renderPanelBox(m.theme, panelBoxOpts{
		title:   tuiIconSwarm + " Swarms & Nodes",
		footer:  footer,
		lines:   visibleLines,
		width:   w,
		height:  h,
		focused: m.focus == paneSidebar,
	})
}

// ---------- 中栏（主工作区：1:Agents 2:Board 3:Inbox&Tasks） ----------

func (m *BoardTUIModel) renderMainPanel(w, h, startX, startY int, withBottomSummary bool) string {
	innerW := max(1, w-2)
	bodyH := max(1, h-2)
	isNarrow := m.tier() == layoutNarrow

	var title, badge string
	if isNarrow {
		swName := sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "无活跃群"))
		if len(m.Snapshot.Swarms) > 1 {
			title = fmt.Sprintf("[ %s (%d/%d) ]", swName, m.SwarmCursor+1, len(m.Snapshot.Swarms))
			titleW := min(innerW-2, displayWidth(title))
			m.rectNarrowPrev = uiRect{x: startX + 1, y: startY, w: 4, h: 1}
			m.rectNarrowNext = uiRect{x: startX + max(4, titleW), y: startY, w: 4, h: 1}
		} else {
			title = tuiIconSwarm + " " + swName
		}
	} else {
		title = tuiIconSwarm + " " + sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "工作区"))
		if sw, ok := m.currentSwarmItem(); ok && sw.Title != "" {
			badge = truncateDisplayWidth(sanitizeSingleLine(sw.Title), max(6, innerW/2))
		}
	}

	lines := make([]string, 0, bodyH)
	contentStartY := startY + 1

	// 1. 顶部紧凑视图切换栏（可鼠标点击）
	tabLine := m.renderMainTabBar(innerW, startX+1, contentStartY)
	lines = append(lines, tabLine)
	contentStartY++

	// 2. 实时筛选条（按 / 或已有筛选词时展示）
	if m.filterActive {
		m.filterInput.SetWidth(max(8, innerW-4))
		lines = append(lines, " "+m.filterInput.View())
		contentStartY++
	} else if m.filterQuery != "" {
		lines = append(lines, " "+m.theme.accent.Render("/ "+truncateDisplayWidth(m.filterQuery, max(6, innerW-14)))+" "+m.theme.muted.Render("(Esc 清除)"))
		contentStartY++
	}

	// 3. 异常提示条（若有）
	if m.LastErr != "" {
		errLine := " " + tuiIconBlocked + " 刷新异常: " + sanitizeSingleLine(m.LastErr)
		lines = append(lines, m.theme.dead.Render(truncateDisplayWidth(errLine, innerW)))
		contentStartY++
	}

	// 中屏预留底部 3 行摘要条（1 分割线 + 2 内容行）
	summaryReserve := 0
	if withBottomSummary && bodyH-len(lines) >= 6 {
		summaryReserve = 3
	}

	listH := max(1, bodyH-len(lines)-summaryReserve)
	listLines, footer := m.renderMainList(innerW, listH, contentStartY)
	for len(listLines) < listH {
		listLines = append(listLines, "")
	}
	lines = append(lines, listLines[:listH]...)

	if summaryReserve > 0 {
		lines = append(lines, m.theme.inactiveBorder.Render(strings.Repeat("─", innerW)))
		sumLines := m.buildCompactSummaryStrip(innerW)
		for i := 0; i < 2; i++ {
			if i < len(sumLines) {
				lines = append(lines, sumLines[i])
			} else {
				lines = append(lines, "")
			}
		}
	}

	return renderPanelBox(m.theme, panelBoxOpts{
		title:   title,
		badge:   badge,
		footer:  footer,
		lines:   lines,
		width:   w,
		height:  h,
		focused: m.focus == paneMain,
	})
}

func (m *BoardTUIModel) renderMainTabBar(innerW, startX, rowY int) string {
	var labels [3]string
	inboxCount := len(m.Snapshot.InboxCards)
	switch {
	case innerW < 42:
		labels = [3]string{"1:Agents", "2:Board", fmt.Sprintf("3:Inb(%d)", inboxCount)}
	case innerW < 56:
		labels = [3]string{"1:Agents", "2:Board", fmt.Sprintf("3:Inbox(%d)", inboxCount)}
	default:
		labels = [3]string{
			fmt.Sprintf("1:Agents(%d)", len(m.filteredAgents())),
			fmt.Sprintf("2:Board(%d)", len(m.Snapshot.Messages)),
			fmt.Sprintf("3:Inbox&Tasks(%d)", inboxCount),
		}
	}

	var b strings.Builder
	b.WriteString(" ")
	curX := startX + 1
	sep := "  "
	if innerW < 50 {
		sep = " "
	}
	for i, lbl := range labels {
		if i > 0 {
			b.WriteString(sep)
			curX += len(sep)
		}
		var seg string
		if i == m.ActiveTab {
			seg = " " + lbl + " "
			b.WriteString(m.theme.tabActive.Render(seg))
		} else {
			seg = "[" + lbl + "]"
			if i == 2 && m.Snapshot.Summary.PendingCards > 0 {
				b.WriteString(m.theme.blocked.Render(seg))
			} else {
				b.WriteString(m.theme.tabInactive.Render(seg))
			}
		}
		segW := displayWidth(seg)
		m.rectTabs[i] = uiRect{x: curX, y: rowY, w: segW, h: 1}
		curX += segW
	}
	return truncateANSI(b.String(), innerW)
}

func (m *BoardTUIModel) renderMainList(innerW, listH, startY int) ([]string, string) {
	type visualRow struct {
		text    string
		itemIdx int // -1 表示小节标题或空行
	}
	var rows []visualRow
	tab := m.ActiveTab
	curIdx := m.mainCursor[tab]
	focused := m.focus == paneMain

	switch tab {
	case 0: // 1:Agents
		agents := m.filteredAgents()
		if len(agents) == 0 {
			rows = append(rows, visualRow{text: m.theme.muted.Render("  （当前群暂无匹配 Agent，按 n 拉起新 Worker）"), itemIdx: -1})
		} else {
			for i, ag := range agents {
				rows = append(rows, visualRow{
					text:    m.formatAgentRow(ag, innerW, i == curIdx, focused),
					itemIdx: i,
				})
			}
		}

	case 1: // 2:Board (Messages + Rooms)
		entries := m.filteredBoardEntries()
		if len(entries) == 0 {
			rows = append(rows, visualRow{text: m.theme.muted.Render("  （暂无板面消息或关联会议室，按 m 发消息）"), itemIdx: -1})
		} else {
			addedMsgHdr := false
			addedRoomHdr := false
			for i, ent := range entries {
				if !ent.isRoom && !addedMsgHdr {
					addedMsgHdr = true
					rows = append(rows, visualRow{
						text:    m.theme.sectionHdr.Render(fmt.Sprintf(" %s 消息流 Board", tuiIconSwarm)),
						itemIdx: -1,
					})
				}
				if ent.isRoom && !addedRoomHdr {
					addedRoomHdr = true
					if addedMsgHdr {
						rows = append(rows, visualRow{text: "", itemIdx: -1})
					}
					rows = append(rows, visualRow{
						text:    m.theme.sectionHdr.Render(fmt.Sprintf(" %s 会议室 Rooms (%d)", tuiIconSwarm, len(m.Snapshot.Rooms))),
						itemIdx: -1,
					})
				}
				if !ent.isRoom {
					msg := m.Snapshot.Messages[ent.index]
					rows = append(rows, visualRow{
						text:    m.formatMessageRow(msg, innerW, i == curIdx, focused),
						itemIdx: i,
					})
				} else {
					rm := m.Snapshot.Rooms[ent.index]
					rows = append(rows, visualRow{
						text:    m.formatRoomRow(rm, innerW, i == curIdx, focused),
						itemIdx: i,
					})
				}
			}
		}

	case 2: // 3:Inbox & Tasks
		entries := m.filteredInboxTaskEntries()
		if len(entries) == 0 {
			rows = append(rows, visualRow{text: m.theme.muted.Render("  （当前无待审批卡片或任务）"), itemIdx: -1})
		} else {
			addedInboxHdr := false
			addedTaskHdr := false
			for i, ent := range entries {
				if !ent.isTask && !addedInboxHdr {
					addedInboxHdr = true
					rows = append(rows, visualRow{
						text:    m.theme.sectionHdr.Render(fmt.Sprintf(" %s 待审批与阻塞卡 Inbox (%d)", tuiIconBlocked, len(m.Snapshot.InboxCards))),
						itemIdx: -1,
					})
				}
				if ent.isTask && !addedTaskHdr {
					addedTaskHdr = true
					if addedInboxHdr {
						rows = append(rows, visualRow{text: "", itemIdx: -1})
					}
					s := m.Snapshot.Summary
					rows = append(rows, visualRow{
						text:    m.theme.sectionHdr.Render(fmt.Sprintf(" %s 任务 Tasks (总:%d 进:%d 阻:%d 完:%d)", tuiIconSwarm, s.TasksTotal, s.TasksInProg, s.TasksBlocked, s.TasksDone)),
						itemIdx: -1,
					})
				}
				if !ent.isTask {
					card := m.Snapshot.InboxCards[ent.index]
					rows = append(rows, visualRow{
						text:    m.formatInboxRow(card, innerW, i == curIdx, focused),
						itemIdx: i,
					})
				} else {
					tk := m.Snapshot.Tasks[ent.index]
					rows = append(rows, visualRow{
						text:    m.formatTaskRow(tk, innerW, i == curIdx, focused),
						itemIdx: i,
					})
				}
			}
		}
	}

	// 计算光标对应视觉行并更新滚动窗口
	totalItems := m.mainItemCount(tab)
	cursorVisual := 0
	for i, r := range rows {
		if r.itemIdx == curIdx && totalItems > 0 {
			cursorVisual = i
			break
		}
	}
	scroll := m.mainScroll[tab]
	if cursorVisual < scroll {
		scroll = cursorVisual
	}
	if cursorVisual >= scroll+listH {
		scroll = cursorVisual - listH + 1
	}
	maxScroll := max(0, len(rows)-listH)
	scroll = clampInt(scroll, 0, maxScroll)
	m.mainScroll[tab] = scroll

	out := make([]string, 0, listH)
	for i := 0; i < listH && scroll+i < len(rows); i++ {
		r := rows[scroll+i]
		out = append(out, r.text)
		if r.itemIdx >= 0 {
			m.mainHits = append(m.mainHits, hitRow{y: startY + i, index: r.itemIdx})
		}
	}

	footer := ""
	if totalItems > 0 {
		footer = fmt.Sprintf("%d/%d", curIdx+1, totalItems)
	}
	return out, footer
}

func (m *BoardTUIModel) formatAgentRow(ag BoardAgentItem, innerW int, selected, focused bool) string {
	cursor := " "
	if selected {
		cursor = tuiIconCursor
	}
	hm := ag.Harness
	if ag.Model != "" {
		hm += "/" + ag.Model
	}
	if hm == "" {
		hm = "-"
	}
	cardTag := ""
	if ag.PendingCards > 0 {
		cardTag = fmt.Sprintf(" !%d", ag.PendingCards)
	}
	blk := ""
	if ag.State == "BLOCKED" && (ag.BlockedReason != "" || ag.BlockedKind != "") {
		blk = " · " + sanitizeSingleLine(firstNonEmpty(ag.BlockedReason, ag.BlockedKind))
	}

	if selected && focused {
		var plain string
		if innerW < 56 {
			plain = fmt.Sprintf(" %s %s %s %s%s%s", cursor, padDisplayWidth(ag.Name, 14), padDisplayWidth(ag.State, 7), padDisplayWidth(hm, 12), cardTag, blk)
		} else {
			plain = fmt.Sprintf(" %s %s %s %s %s%s%s",
				cursor,
				padDisplayWidth(ag.Name, 15),
				padDisplayWidth(firstNonEmpty(ag.Role, "-"), 10),
				padDisplayWidth(ag.State, 8),
				padDisplayWidth(hm, 16),
				cardTag,
				blk,
			)
		}
		return m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
	}

	glyph := m.theme.agentStateGlyph(ag.State)
	if innerW < 56 {
		line := fmt.Sprintf(" %s %s %s %s",
			cursor, glyph,
			padDisplayWidth(ag.Name, max(8, min(14, innerW/3))),
			m.theme.muted.Render(truncateDisplayWidth(hm+cardTag+blk, max(6, innerW-22))),
		)
		return truncateANSI(line, innerW)
	}

	prefix := fmt.Sprintf(" %s %s %s %s ",
		cursor,
		glyph,
		padDisplayWidth(ag.Name, 15),
		m.theme.muted.Render(padDisplayWidth(firstNonEmpty(ag.Role, "-"), 9)),
	)
	stateTag := m.theme.agentStateLabel(ag.State)
	rest := " " + m.theme.muted.Render(padDisplayWidth(hm, 15))
	if cardTag != "" {
		rest += m.theme.dead.Render(cardTag)
	}
	if blk != "" {
		rest += m.theme.blocked.Render(blk)
	} else if ag.Worktree != "" && ag.Worktree != "-" {
		rest += m.theme.subtle.Render(" " + sanitizeSingleLine(ag.Worktree))
	}
	return truncateANSI(prefix+stateTag+rest, innerW)
}

func (m *BoardTUIModel) formatMessageRow(msg BoardMessageItem, innerW int, selected, focused bool) string {
	cursor := " "
	if selected {
		cursor = tuiIconCursor
	}
	doneTag := ""
	if msg.Done {
		doneTag = "[done] "
	}
	mentions := ""
	if len(msg.Mentions) > 0 {
		mentions = "@" + strings.Join(msg.Mentions, ",@") + " "
	}
	bodyOne := strings.Join(strings.Fields(sanitizeSingleLine(firstNonEmpty(msg.Body, msg.Title))), " ")

	if selected && focused {
		plain := fmt.Sprintf(" %s #%-3d %s %s %s%s%s",
			cursor, msg.Seq, shortHHMM(msg.CreatedAt), padDisplayWidth(msg.From, 10), doneTag, mentions, bodyOne)
		return m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
	}

	seqStr := m.theme.muted.Render(fmt.Sprintf("#%-3d", msg.Seq))
	timeStr := m.theme.subtle.Render(shortHHMM(msg.CreatedAt))
	fromW := 11
	if innerW < 56 {
		fromW = 8
	}
	fromStr := m.theme.accent.Render(padDisplayWidth(msg.From, fromW))
	content := doneTag + mentions + bodyOne
	if msg.Done {
		content = m.theme.done.Render(doneTag) + m.theme.accent.Render(mentions) + bodyOne
	} else if mentions != "" {
		content = m.theme.accent.Render(mentions) + bodyOne
	}
	return truncateANSI(fmt.Sprintf(" %s %s %s %s %s", cursor, seqStr, timeStr, fromStr, content), innerW)
}

func (m *BoardTUIModel) formatRoomRow(rm BoardRoomItem, innerW int, selected, focused bool) string {
	cursor := " "
	if selected {
		cursor = tuiIconCursor
	}
	st := "OPEN"
	if rm.Closed {
		st = "CLOSED"
	}
	roundInfo := ""
	if rm.Round > 0 {
		roundInfo = fmt.Sprintf(" r%d(%d/%d)", rm.Round, rm.CommittedCount, rm.VoterCount)
	}
	plain := fmt.Sprintf(" %s %s [%s]%s %s",
		cursor,
		padDisplayWidth(firstNonEmpty(rm.Rhythm, "ROOM"), 11),
		st,
		roundInfo,
		sanitizeSingleLine(firstNonEmpty(rm.Topic, rm.RoomScopeRef)),
	)
	if selected && focused {
		return m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
	}
	if rm.Closed {
		return m.theme.muted.Render(truncateDisplayWidth(plain, innerW))
	}
	return truncateDisplayWidth(plain, innerW)
}

func (m *BoardTUIModel) formatInboxRow(c BoardInboxCard, innerW int, selected, focused bool) string {
	cursor := " "
	if selected {
		cursor = tuiIconCursor
	}
	code := firstNonEmpty(c.ShortCode, c.CardID, c.ItemID)
	tcbTag := ""
	if c.RequiresTCB {
		tcbTag = "[TCB] "
	} else if c.Kind == "QUESTION" {
		tcbTag = "[问答] "
	}
	exp := ""
	if c.Expired {
		exp = " [过期]"
	} else if c.ExpiresInSec > 0 {
		exp = " [" + formatCountdown(c.ExpiresInSec) + "]"
	}
	plain := fmt.Sprintf(" %s %s [%s] %s%s %s%s",
		cursor, tuiIconBlocked,
		padDisplayWidth(code, min(10, max(6, innerW/5))),
		tcbTag,
		firstNonEmpty(c.ActionType, c.Kind),
		sanitizeSingleLine(c.Summary),
		exp,
	)
	if selected && focused {
		return m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
	}
	if c.RequiresTCB || c.Expired {
		return m.theme.dead.Render(truncateDisplayWidth(plain, innerW))
	}
	return m.theme.blocked.Render(truncateDisplayWidth(plain, innerW))
}

func (m *BoardTUIModel) formatTaskRow(tk BoardTaskItem, innerW int, selected, focused bool) string {
	cursor := " "
	if selected {
		cursor = tuiIconCursor
	}
	glyph := tuiIconWaiting
	switch tk.Status {
	case "DONE":
		glyph = tuiIconDone
	case "BLOCKED":
		glyph = tuiIconBlocked
	case "IN_PROGRESS":
		glyph = tuiIconRunning
	}
	blk := ""
	if tk.BlockedReason != "" {
		blk = " [阻:" + sanitizeSingleLine(tk.BlockedReason) + "]"
	}
	plain := fmt.Sprintf(" %s %s %s %s %s%s",
		cursor, glyph,
		padDisplayWidth(tk.TaskID, 8),
		padDisplayWidth(firstNonEmpty(tk.Status, "-"), 11),
		sanitizeSingleLine(tk.Title),
		blk,
	)
	if selected && focused {
		return m.theme.selectedRow.Render(padDisplayWidth(plain, innerW))
	}
	return m.theme.taskStatusStyle(tk.Status).Render(truncateDisplayWidth(plain, innerW))
}

func (m *BoardTUIModel) buildCompactSummaryStrip(innerW int) []string {
	title, _, lines, _ := m.currentDetailContent()
	line1 := m.theme.sectionHdr.Render(" "+truncateDisplayWidth(title, max(10, innerW-12))) + " " + m.theme.muted.Render("(Enter 详情)")
	line2 := m.theme.muted.Render(" （无选中详情）")
	for _, l := range lines {
		if strings.TrimSpace(l) != "" {
			line2 = " " + m.theme.muted.Render(truncateDisplayWidth(sanitizeSingleLine(l), max(4, innerW-2)))
			break
		}
	}
	return []string{truncateANSI(line1, innerW), truncateANSI(line2, innerW)}
}

// ---------- 右栏：完整详情预览 ----------

func (m *BoardTUIModel) renderDetailPanel(w, h int) string {
	innerW := max(1, w-4) // 左右各 1 空格内边距
	bodyH := max(1, h-2)

	title, badge, rawLines, _ := m.currentDetailContent()
	var wrapped []string
	for _, ln := range rawLines {
		if ln == "" {
			wrapped = append(wrapped, "")
			continue
		}
		wrapped = append(wrapped, wrapDisplayWidth(ln, innerW)...)
	}
	if len(wrapped) == 0 {
		wrapped = []string{m.theme.muted.Render("（暂无详情）")}
	}

	maxScroll := max(0, len(wrapped)-bodyH)
	m.detailScroll = clampInt(m.detailScroll, 0, maxScroll)

	visible := make([]string, 0, bodyH)
	for i := 0; i < bodyH && m.detailScroll+i < len(wrapped); i++ {
		visible = append(visible, " "+padOrTruncateANSI(wrapped[m.detailScroll+i], innerW)+" ")
	}

	footer := ""
	if maxScroll > 0 {
		footer = fmt.Sprintf("%d/%d", m.detailScroll+1, maxScroll+1)
	}
	return renderPanelBox(m.theme, panelBoxOpts{
		title:   title,
		badge:   badge,
		footer:  footer,
		lines:   visible,
		width:   w,
		height:  h,
		focused: m.focus == paneDetail,
	})
}

func (m *BoardTUIModel) currentSwarmItem() (BoardSwarmItem, bool) {
	for _, sw := range m.Snapshot.Swarms {
		if sw.SwarmID == m.SelectedSwarm {
			return sw, true
		}
	}
	if len(m.Snapshot.Swarms) > 0 {
		return m.Snapshot.Swarms[0], true
	}
	return BoardSwarmItem{}, false
}

func (m *BoardTUIModel) currentDetailContent() (title, badge string, lines []string, ag *BoardAgentItem) {
	if m.focus == paneSidebar {
		entries := m.sidebarEntries()
		if m.sidebarCursor >= 0 && m.sidebarCursor < len(entries) {
			ent := entries[m.sidebarCursor]
			if ent.isNode {
				nd := m.Snapshot.Nodes[ent.index]
				return tuiIconSwarm + " 节点详情", "NODE", m.buildNodeDetailLines(nd), nil
			}
			sw := m.Snapshot.Swarms[ent.index]
			return tuiIconSwarm + " Swarm 详情", "SWARM", m.buildSwarmDetailLines(sw), nil
		}
	}

	switch m.ActiveTab {
	case 0:
		if item, ok := m.selectedAgent(); ok {
			cp := item
			return tuiIconSwarm + " Agent 详情", item.State, m.buildAgentDetailLines(item), &cp
		}
		return tuiIconSwarm + " Agent 详情", "", []string{"当前群暂无 Agent。按 n 可拉起新 Worker。"}, nil

	case 1:
		entries := m.filteredBoardEntries()
		if len(entries) > 0 {
			idx := clampInt(m.mainCursor[1], 0, len(entries)-1)
			ent := entries[idx]
			if !ent.isRoom {
				msg := m.Snapshot.Messages[ent.index]
				return fmt.Sprintf("%s 消息 #%d", tuiIconSwarm, msg.Seq), firstNonEmpty(msg.Channel, "main"), m.buildMessageDetailLines(msg), nil
			}
			rm := m.Snapshot.Rooms[ent.index]
			return tuiIconSwarm + " 会议室详情", rm.Rhythm, m.buildRoomDetailLines(rm), nil
		}
		return tuiIconSwarm + " 消息详情", "", []string{"当前群暂无消息。按 m 发送板面消息。"}, nil

	case 2:
		entries := m.filteredInboxTaskEntries()
		if len(entries) > 0 {
			idx := clampInt(m.mainCursor[2], 0, len(entries)-1)
			ent := entries[idx]
			if !ent.isTask {
				card := m.Snapshot.InboxCards[ent.index]
				b := "INBOX"
				if card.RequiresTCB {
					b = "TCB"
				}
				return tuiIconBlocked + " 审批卡详情", b, m.buildInboxDetailLines(card), nil
			}
			tk := m.Snapshot.Tasks[ent.index]
			return tuiIconSwarm + " 任务详情", tk.Status, m.buildTaskDetailLines(tk), nil
		}
		return tuiIconSwarm + " Inbox & Tasks", "", []string{"当前无待处理审批卡或任务。"}, nil
	}
	return tuiIconSwarm + " 详情预览", "", nil, nil
}

func (m *BoardTUIModel) buildSwarmDetailLines(sw BoardSwarmItem) []string {
	lines := []string{
		"Swarm ID   : " + sw.SwarmID,
		"标题       : " + firstNonEmpty(sw.Title, "-"),
		"项目       : " + firstNonEmpty(sw.ProjectName, sw.ProjectID, "-"),
		"权威/代次  : " + fmt.Sprintf("%s (epoch=%d)", firstNonEmpty(sw.AuthorityID, "local"), sw.HomeEpoch),
		"信任模式   : " + firstNonEmpty(sw.TrustMode, "-"),
		fmt.Sprintf("成员统计   : 运行 %d / 等待 %d / 阻塞 %d", sw.WorkingAgents, sw.WaitingAgents, sw.BlockedAgents),
		fmt.Sprintf("待签卡片   : %d", sw.PendingCards),
	}
	if sw.CWDMatched {
		lines = append(lines, "目录匹配   : 是（当前工作目录命中）")
	}
	if len(sw.RepoPaths) > 0 {
		lines = append(lines, "", "关联仓库路径:")
		for _, p := range sw.RepoPaths {
			lines = append(lines, "  · "+p)
		}
	}
	lines = append(lines, "", "操作: m 发消息  n 拉起 Worker  X 急停  U 解除急停锁  w 开网页")
	return lines
}

func (m *BoardTUIModel) buildNodeDetailLines(nd BoardNodeItem) []string {
	status := "离线"
	if nd.Online {
		status = "在线"
	}
	lines := []string{
		"Node ID    : " + nd.NodeID,
		"状态       : " + fmt.Sprintf("%s (%s)", status, firstNonEmpty(nd.State, "-")),
		"Owner      : " + firstNonEmpty(nd.OwnerID, "-"),
		"主机/平台  : " + fmt.Sprintf("%s (%s/%s)", firstNonEmpty(nd.Hostname, "-"), firstNonEmpty(nd.OS, "-"), firstNonEmpty(nd.Arch, "-")),
	}
	if len(nd.Harnesses) > 0 {
		lines = append(lines, "可用驱动   : "+strings.Join(nd.Harnesses, ", "))
	}
	if len(nd.LocalSwarms) > 0 {
		lines = append(lines, "承载群     : "+strings.Join(nd.LocalSwarms, ", "))
	}
	if nd.DirectLatencyMs > 0 {
		lines = append(lines, fmt.Sprintf("直连延迟   : %dms", nd.DirectLatencyMs))
	}
	if nd.RelayRegion != "" {
		lines = append(lines, "中继区域   : "+nd.RelayRegion)
	}
	return lines
}

func (m *BoardTUIModel) buildAgentDetailLines(ag BoardAgentItem) []string {
	lines := []string{
		"名称 / ID  : " + fmt.Sprintf("%s (%s)", ag.Name, ag.AgentID),
		"角色 / 群  : " + fmt.Sprintf("%s @ %s", firstNonEmpty(ag.Role, "-"), ag.SwarmID),
		"状态       : " + fmt.Sprintf("%s (%s)", ag.State, firstNonEmpty(ag.RuntimeState, "-")),
		"驱动 / 模型: " + fmt.Sprintf("%s / %s", firstNonEmpty(ag.Harness, "-"), firstNonEmpty(ag.Model, "默认")),
		"执行节点   : " + firstNonEmpty(ag.NodeID, "本机"),
		"工作目录   : " + firstNonEmpty(ag.Worktree, ag.RepoID, "-"),
		fmt.Sprintf("待签审批卡 : %d", ag.PendingCards),
	}
	if ag.BlockedKind != "" || ag.BlockedReason != "" {
		lines = append(lines,
			"",
			"阻塞分类   : "+firstNonEmpty(ag.BlockedKind, "-"),
			"阻塞原因   : "+firstNonEmpty(ag.BlockedReason, "-"),
		)
	}
	actions := "s 引导  c 取消轮  x 终止  R 重拉  e 归因"
	if m.cfg.OnFocusAgentPane != nil {
		actions += "  f 聚焦面板"
	}
	lines = append(lines, "", "快捷操控: "+actions)
	return lines
}

func (m *BoardTUIModel) buildMessageDetailLines(msg BoardMessageItem) []string {
	lines := []string{
		fmt.Sprintf("序号 / 频道: #%d [%s]", msg.Seq, firstNonEmpty(msg.Channel, "main")),
		"发送者     : " + msg.From,
		"时间 / 意图: " + fmt.Sprintf("%s · %s", shortClockTime(msg.CreatedAt), firstNonEmpty(msg.Intent, "MESSAGE")),
	}
	if len(msg.Mentions) > 0 {
		lines = append(lines, "唤醒点名   : @"+strings.Join(msg.Mentions, ", @"))
	}
	if msg.Title != "" {
		lines = append(lines, "标题       : "+msg.Title)
	}
	lines = append(lines, "", "正文内容:", firstNonEmpty(msg.Body, "（空）"))
	return lines
}

func (m *BoardTUIModel) buildRoomDetailLines(rm BoardRoomItem) []string {
	status := "OPEN"
	if rm.Closed {
		status = "CLOSED"
	}
	lines := []string{
		"Room Scope : " + rm.RoomScopeRef,
		"状态 / 节奏: " + fmt.Sprintf("%s · %s", status, firstNonEmpty(rm.Rhythm, "-")),
		"议题       : " + firstNonEmpty(rm.Topic, "-"),
	}
	if rm.Round > 0 {
		lines = append(lines, fmt.Sprintf("盲评进度   : 第 %d 轮 · %s (%d/%d 已提交)", rm.Round, firstNonEmpty(rm.Phase, "-"), rm.CommittedCount, rm.VoterCount))
	}
	return lines
}

func (m *BoardTUIModel) buildInboxDetailLines(c BoardInboxCard) []string {
	lines := []string{
		"Card ID    : " + firstNonEmpty(c.CardID, c.ItemID),
		"短码       : " + firstNonEmpty(c.ShortCode, "-"),
		"类别 / 动作: " + fmt.Sprintf("%s / %s", firstNonEmpty(c.Kind, "-"), firstNonEmpty(c.ActionType, "-")),
		"状态 / 权威: " + fmt.Sprintf("%s / %s", firstNonEmpty(c.State, "OPEN"), firstNonEmpty(c.AuthorityName, "-")),
		"归属       : " + fmt.Sprintf("%s / %s", firstNonEmpty(c.SwarmID, "-"), firstNonEmpty(c.AgentID, "-")),
	}
	if c.RequiredPresence != "" {
		lines = append(lines, "在场要求   : "+c.RequiredPresence)
	}
	if c.Expired {
		lines = append(lines, "有效期     : 已过期")
	} else if c.ExpiresInSec > 0 {
		lines = append(lines, "剩余时间   : "+formatCountdown(c.ExpiresInSec))
	}
	if len(c.RenderedParams) > 0 {
		lines = append(lines, "", "参数明细:")
		for _, p := range c.RenderedParams {
			val := p.NewValue
			if p.OldValue != "" {
				val = p.OldValue + " -> " + p.NewValue
			}
			lines = append(lines, fmt.Sprintf("  · %s = %s", p.Label, val))
		}
	} else if c.Summary != "" {
		lines = append(lines, "", "摘要:", c.Summary)
	}
	if c.RequiresTCB {
		lines = append(lines, "", "安全提示: 需独立 TCB/设备验签，严禁绕过。")
		if tcbURL := buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID); tcbURL != "" {
			lines = append(lines, "TCB 链接   : "+tcbURL)
		}
		lines = append(lines, "操作: Enter 查验签指引  o 浏览器打开 TCB")
	} else if c.Kind == "QUESTION" {
		lines = append(lines, "", "操作: Enter/a 回答该澄清提问")
	} else {
		lines = append(lines, "", "操作: a 批准  d 拒绝  Enter 查看完整审批弹窗")
	}
	return lines
}

func (m *BoardTUIModel) buildTaskDetailLines(tk BoardTaskItem) []string {
	lines := []string{
		"Task ID    : " + tk.TaskID,
		"状态 / 优先: " + fmt.Sprintf("%s / %s", firstNonEmpty(tk.Status, "-"), firstNonEmpty(tk.Priority, "NORMAL")),
		"负责人     : " + firstNonEmpty(tk.AssigneeAgentID, "未分配"),
		"工作流/频道: " + fmt.Sprintf("%s / %s", firstNonEmpty(tk.Workstream, "-"), firstNonEmpty(tk.Channel, "-")),
		"",
		"标题:",
		tk.Title,
	}
	if tk.BlockedReason != "" {
		lines = append(lines, "", "阻塞原因:", tk.BlockedReason)
	}
	return lines
}

func (m *BoardTUIModel) renderToastLine(w int) string {
	var st lipgloss.Style
	var icon string
	switch m.toast.level {
	case toastOK:
		st = m.theme.toastOK
		icon = tuiIconDone
	case toastWarn:
		st = m.theme.toastWarn
		icon = tuiIconBlocked
	case toastErr:
		st = m.theme.toastErr
		icon = tuiIconDead
	default:
		st = m.theme.toastInfo
		icon = tuiIconSwarm
	}
	return st.Render(" " + truncateDisplayWidth(icon+" "+m.toast.text, max(1, w-2)))
}

// renderFooterBar 按当前焦点面板、主视图与屏宽动态呈现 5–7 个核心上下文热键。
func (m *BoardTUIModel) renderFooterBar(w int) string {
	type hk struct{ k, d string }
	var items []hk

	switch {
	case w < 64:
		switch m.ActiveTab {
		case 0:
			items = []hk{{"1-3", "视图"}, {"[/]", "群"}, {"n", "拉起"}, {"s/x", "控"}}
			if m.cfg.OnFocusAgentPane != nil {
				items = append(items, hk{"f", "聚"})
			}
			items = append(items, hk{"?", "帮"}, hk{"q", "退"})
		case 1:
			items = []hk{{"1-3", "视图"}, {"[/]", "群"}, {"m", "发信"}, {"/", "筛"}, {"?", "帮"}, {"q", "退"}}
		default:
			items = []hk{{"1-3", "视图"}, {"a/d", "审"}, {"o", "TCB"}, {"/", "筛"}, {"?", "帮"}, {"q", "退"}}
		}
	case m.focus == paneSidebar:
		items = []hk{
			{"↑↓/jk", "切换"}, {"Enter", "进入"}, {"Tab", "切栏"},
			{"m", "发消息"}, {"n", "拉起"}, {"X/U", "急停/解锁"}, {"w", "网页"}, {"?", "帮助"}, {"q", "退出"},
		}
	case m.ActiveTab == 0:
		items = []hk{
			{"↑↓/jk", "选人"}, {"Tab", "切栏"}, {"1-3", "视图"},
			{"n", "拉起"}, {"s", "引导"}, {"c/x/R", "停杀拉"}, {"e", "归因"},
		}
		if m.cfg.OnFocusAgentPane != nil {
			items = append(items, hk{"f", "聚焦"})
		}
		items = append(items, hk{"/", "筛选"}, hk{"w", "网页"}, hk{"?", "帮助"}, hk{"q", "退出"})
	case m.ActiveTab == 1:
		items = []hk{
			{"↑↓/jk", "移动"}, {"Tab", "切栏"}, {"1-3", "视图"},
			{"m", "发消息"}, {"Enter", "全文"}, {"/", "筛选"}, {"r", "刷新"}, {"w", "网页"}, {"?", "帮助"}, {"q", "退出"},
		}
	default:
		items = []hk{
			{"↑↓/jk", "移动"}, {"Tab", "切栏"}, {"1-3", "视图"},
			{"a/d", "审批"}, {"o", "TCB"}, {"Enter", "详情"}, {"/", "筛选"}, {"w", "网页"}, {"?", "帮助"}, {"q", "退出"},
		}
	}

	var b strings.Builder
	b.WriteString(" ")
	used := 1
	for i, it := range items {
		segPlain := it.k + " " + it.d
		sepW := 0
		if i > 0 {
			sepW = 2
		}
		if used+sepW+displayWidth(segPlain) > w {
			break
		}
		if i > 0 {
			b.WriteString("  ")
			used += 2
		}
		b.WriteString(m.theme.keyHint.Render(it.k))
		b.WriteString(" ")
		b.WriteString(m.theme.keyDesc.Render(it.d))
		used += displayWidth(segPlain)
	}
	return truncateANSI(b.String(), w)
}
