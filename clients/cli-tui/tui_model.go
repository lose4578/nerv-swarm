package clitui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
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

// 六大主视图下标，与 BoardTUIModel.ActiveTab 及快捷键 1–6 一一对应。
const (
	tabAgents = iota
	tabBoard
	tabInbox
	tabTopology
	tabRooms
	tabForum
	tabCount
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

// hitRect 将屏幕矩形映射到列表下标；keyHit 将屏幕矩形映射到等价按键。
type hitRect struct {
	uiRect
	index int
}

type keyHit struct {
	uiRect
	key string
}

func hitIndex(hits []hitRect, x, y int) (int, bool) {
	for _, h := range hits {
		if h.contains(x, y) {
			return h.index, true
		}
	}
	return 0, false
}

func hitKey(hits []keyHit, x, y int) (string, bool) {
	for _, h := range hits {
		if h.contains(x, y) {
			return h.key, true
		}
	}
	return "", false
}

// scrollState 记录列表滚动窗口；仅当光标或窗口高度变化时才把光标拉回可见区，滚轮因此可以自由浏览。
type scrollState struct {
	offset     int
	seenCursor int
	seenHeight int
}

// reveal 让 [first,last] 行可见并返回合法偏移。
func (s *scrollState) reveal(cursor, first, last, height, total int) int {
	if cursor != s.seenCursor || height != s.seenHeight {
		if last >= s.offset+height {
			s.offset = last - height + 1
		}
		if first < s.offset {
			s.offset = first
		}
		s.seenCursor, s.seenHeight = cursor, height
	}
	s.offset = clampInt(s.offset, 0, max(0, total-height))
	return s.offset
}

// BoardTUIModel 是 NERV 基于 Charm v2 (Bubble Tea v2 + Lip Gloss v2 + Bubbles v2) 的第一等交互式 TUI 模型。
// 左栏 Swarms/Nodes、中栏六大主视图、右栏 Inspector，全部操作经北向 ConnectRPC 闭环。
type BoardTUIModel struct {
	ctx    context.Context
	cfg    BoardTUIConfig
	theme  tuiTheme
	isDark bool

	Host            TermHostInfo
	ActiveTab       int // 见 tabAgents … tabForum
	SelectedSwarm   string
	SwarmCursor     int
	Snapshot        BoardSnapshot
	LastErr         string
	LastRefreshTime string

	width  int
	height int

	focus             focusPane
	sidebarCursor     int
	sidebarNodeCursor int
	sidebarScroll     scrollState
	mainCursor        [tabCount]int
	mainScroll        [tabCount]scrollState
	detailScroll      int
	boardFollow       bool // 消息流光标停在最新一条时随新消息自动跟随

	filterActive bool
	filters      [tabCount]string
	filterInput  textinput.Model

	boardChannel string // 空表示 #all
	topoStar     bool   // false=全局拓扑，true=群内协作星图
	forum        forumSearch
	detail       detailLoader

	streamLive       bool
	refreshInFlight  bool
	refreshGen       uint64
	stopEpochBySwarm map[string]uint64
	pendingSelect    [tabCount]string
	toast            toastState
	toastSeq         uint64
	modal            tuiModalState

	// 最近一次渲染的命中表（供原生鼠标点击与局部滚轮命中检测）
	rectTopAlert   uiRect
	rectNarrowPrev uiRect
	rectNarrowNext uiRect
	rectSidebar    uiRect
	rectMain       uiRect
	rectDetail     uiRect
	rectTabs       [tabCount]uiRect
	rectTopoModes  [2]uiRect
	channelHits    []hitRect
	sidebarHits    []hitRect
	mainHits       []hitRect
	actionHits     []keyHit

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
	fi := newConfiguredTextInput("输入关键词，Enter 确认，Esc 清除", 80, true)
	fi.Prompt = "/ "

	return &BoardTUIModel{
		ctx:              ctx,
		cfg:              cfg,
		theme:            newTUITheme(true),
		isDark:           true,
		Host:             cfg.Host,
		SelectedSwarm:    strings.TrimSpace(cfg.InitialSwarm),
		width:            w,
		height:           h,
		focus:            paneMain,
		boardFollow:      true,
		filterInput:      fi,
		stopEpochBySwarm: make(map[string]uint64),
	}
}

// Init 实现 tea.Model：请求终端背景明暗探测并启动周期性保底刷新定时器。
func (m *BoardTUIModel) Init() tea.Cmd {
	var bg tea.Cmd
	if m.cfg.IO.IsTTY() {
		bg = tea.RequestBackgroundColor
	}
	return tea.Batch(bg, cmdPollTick(m.cfg.Interval), m.syncDetail())
}

func (m *BoardTUIModel) now() time.Time {
	if m.cfg.NowFn != nil {
		return m.cfg.NowFn()
	}
	return time.Now()
}

// ---------- 快照应用与光标锚定 ----------

// ApplySnapshot 将最新看板快照应用到模型。各视图光标按条目身份（而非下标）锚定，
// 避免刷新导致条目增减时光标悄悄落到另一个 Agent 或审批卡上。
func (m *BoardTUIModel) ApplySnapshot(snap BoardSnapshot, err error) {
	if err != nil {
		m.LastErr = err.Error()
		return
	}
	var anchors [tabCount]string
	for tab := range anchors {
		anchors[tab] = m.pendingSelect[tab]
		if items := m.mainItems(tab); anchors[tab] == "" && len(items) > 0 {
			anchors[tab] = subjectKey(items[clampInt(m.mainCursor[tab], 0, len(items)-1)])
		}
	}
	sideAnchor := ""
	if entries := m.sidebarItems(); m.sidebarCursor < len(entries) {
		sideAnchor = subjectKey(entries[m.sidebarCursor])
	}

	m.LastErr = ""
	if snap.ForumPosts == nil {
		snap.ForumPosts = m.Snapshot.ForumPosts // 本次未取到论坛时沿用上一份，避免视图闪空
	}
	m.Snapshot = snap
	m.LastRefreshTime = snap.UpdatedAt
	if snap.SelectedSwarmID != "" {
		m.SelectedSwarm = snap.SelectedSwarmID
	}
	m.syncSwarmCursor()

	for tab, key := range anchors {
		items := m.mainItems(tab)
		if i := indexOfSubject(items, key); i >= 0 {
			m.mainCursor[tab] = i
		}
	}
	m.pendingSelect = [tabCount]string{}
	if m.boardFollow {
		m.mainCursor[tabBoard] = max(0, len(m.mainItems(tabBoard))-1)
	}
	if i := indexOfSubject(m.sidebarItems(), sideAnchor); i >= 0 && m.focus == paneSidebar {
		m.sidebarCursor = i
	} else {
		m.sidebarCursor = m.SwarmCursor
	}
	if m.modal.subject != nil {
		items := append(m.mainItems(m.ActiveTab), m.sidebarItems()...)
		if i := indexOfSubject(items, subjectKey(m.modal.subject)); i >= 0 {
			m.modal.subject = unwrapSubject(items[i])
		}
	}
	m.clampCursors()
}

func indexOfSubject(items []any, key string) int {
	if key == "" {
		return -1
	}
	return slices.IndexFunc(items, func(it any) bool { return subjectKey(it) == key })
}

func (m *BoardTUIModel) syncSwarmCursor() {
	if len(m.Snapshot.Swarms) == 0 {
		m.SwarmCursor = 0
		return
	}
	i := slices.IndexFunc(m.Snapshot.Swarms, func(sw BoardSwarmItem) bool { return sw.SwarmID == m.SelectedSwarm })
	if i < 0 {
		i = clampInt(m.SwarmCursor, 0, len(m.Snapshot.Swarms)-1)
		m.SelectedSwarm = m.Snapshot.Swarms[i].SwarmID
	}
	m.SwarmCursor = i
}

func (m *BoardTUIModel) clampCursors() {
	m.sidebarCursor = clampInt(m.sidebarCursor, 0, len(m.sidebarItems())-1)
	if swarmsN := len(m.Snapshot.Swarms); m.sidebarCursor >= swarmsN && len(m.Snapshot.Nodes) > 0 {
		m.sidebarNodeCursor = m.sidebarCursor - swarmsN
	}
	m.sidebarNodeCursor = clampInt(m.sidebarNodeCursor, 0, len(m.Snapshot.Nodes)-1)
	for tab := range m.mainCursor {
		m.mainCursor[tab] = clampInt(m.mainCursor[tab], 0, len(m.mainItems(tab))-1)
	}
}

// swarmDataReady 表示快照中的消息、会议室与任务确属当前选中群（切群后新快照到达前为 false）。
func (m *BoardTUIModel) swarmDataReady() bool {
	return m.Snapshot.SelectedSwarmID == "" || m.Snapshot.SelectedSwarmID == m.SelectedSwarm
}

// swarmMessages 返回当前选中群的消息流；切群后新快照到达前为空，避免误把上一个群的消息当作本群内容。
func (m *BoardTUIModel) swarmMessages() []BoardMessageItem {
	if !m.swarmDataReady() {
		return nil
	}
	return m.Snapshot.Messages
}

func (m *BoardTUIModel) resetSwarmViews() {
	m.mainCursor = [tabCount]int{}
	m.mainScroll = [tabCount]scrollState{}
	m.detailScroll = 0
	m.boardChannel = ""
	m.boardFollow = true
	m.clampCursors()
}

func (m *BoardTUIModel) selectSwarmByIndex(idx int) tea.Cmd {
	n := len(m.Snapshot.Swarms)
	if n == 0 {
		return nil
	}
	idx = (idx + n) % n
	m.sidebarCursor = idx
	return m.switchSwarm(m.Snapshot.Swarms[idx].SwarmID)
}

func (m *BoardTUIModel) switchSwarm(swarmID string) tea.Cmd {
	changed := swarmID != m.SelectedSwarm
	m.SelectedSwarm = swarmID
	if i := slices.IndexFunc(m.Snapshot.Swarms, func(sw BoardSwarmItem) bool { return sw.SwarmID == swarmID }); i >= 0 {
		m.SwarmCursor = i
	}
	if changed {
		m.resetSwarmViews()
		if m.onSwarmChanged != nil {
			m.onSwarmChanged(swarmID, boardScopeForSnapshotSwarm(m.Snapshot, swarmID, m.cfg.Global.Issuer))
		}
	}
	return m.triggerRefresh(true)
}

func (m *BoardTUIModel) triggerRefresh(preempt bool) tea.Cmd {
	if m.cfg.FetchFn == nil || (m.refreshInFlight && !preempt) {
		return nil
	}
	m.refreshGen++
	m.refreshInFlight = true
	return cmdFetchSnapshot(m.ctx, m.cfg.FetchFn, m.refreshGen, m.SelectedSwarm)
}

func (m *BoardTUIModel) showToast(lvl toastLevel, text string) tea.Cmd {
	m.toastSeq++
	m.toast = toastState{level: lvl, text: sanitizeSingleLine(text), id: m.toastSeq}
	return cmdToastTimeout(m.toastSeq, 4500*time.Millisecond)
}

func (m *BoardTUIModel) tier() layoutTier {
	switch {
	case m.width >= 120:
		return layoutWide
	case m.width >= 86:
		return layoutMedium
	default:
		return layoutNarrow
	}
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

// ---------- 消息循环 ----------

// Update 实现 tea.Model：先处理消息，再统一对齐选中对象的异步详情。
func (m *BoardTUIModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	cmd := m.handleMsg(msg)
	return m, tea.Batch(cmd, m.syncDetail())
}

func (m *BoardTUIModel) handleMsg(msg tea.Msg) tea.Cmd {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width > 0 {
			m.width = msg.Width
		}
		if msg.Height > 0 {
			m.height = msg.Height
		}
		m.normalizeFocus()

	case tea.BackgroundColorMsg:
		m.isDark = msg.IsDark()
		m.theme = newTUITheme(m.isDark)
		m.filterInput.SetStyles(textinput.DefaultStyles(m.isDark))

	case pollTickMsg:
		return tea.Batch(cmdPollTick(m.cfg.Interval), m.triggerRefresh(false))

	case streamStatusMsg:
		m.streamLive = msg.live

	case streamEventMsg:
		return m.triggerRefresh(false)

	case externalSwarmMsg:
		sid := strings.TrimSpace(msg.swarmID)
		if sid == "" || sid == m.SelectedSwarm {
			return nil
		}
		refresh := m.switchSwarm(sid)
		if m.focus != paneSidebar || m.sidebarCursor < len(m.Snapshot.Swarms) {
			m.sidebarCursor = m.SwarmCursor
		}
		return tea.Batch(m.showToast(toastInfo, "已跟随宿主切换至 Swarm "+sid), refresh)

	case snapshotResultMsg:
		if msg.gen != m.refreshGen {
			return nil
		}
		m.refreshInFlight = false
		if msg.err != nil && (errors.Is(msg.err, context.Canceled) || m.ctx.Err() != nil) {
			return nil
		}
		m.ApplySnapshot(msg.snap, msg.err)
		if msg.err == nil && m.cfg.OnSnapshot != nil {
			m.cfg.OnSnapshot(msg.snap)
		}

	case detailDueMsg:
		if msg.gen == m.detail.gen {
			return m.cmdLoadDetail()
		}

	case detailLoadedMsg:
		m.applyDetail(msg)

	case forumSearchMsg:
		if msg.gen == m.forum.gen {
			m.forum.loading = false
			m.forum.hits, m.forum.err = msg.hits, msg.err
			m.clampCursors()
		}

	case actionDoneMsg:
		return m.applyActionDone(msg)

	case explainResultMsg:
		if m.modal.kind == modalDetail && m.modal.explainAgentID == msg.agentID {
			m.modal.render = explainRenderer(msg.kvs, msg.err)
			m.modal.scroll = 0
		}

	case toastClearMsg:
		if m.toast.id == msg.id {
			m.toast = toastState{}
		}

	case tea.MouseClickMsg:
		return m.handleMouseClick(msg.Mouse())

	case tea.MouseWheelMsg:
		m.handleMouseWheel(msg.Mouse())

	case tea.PasteMsg:
		switch {
		case m.modal.isOpen():
			return m.updateModalInput(msg)
		case m.filterActive:
			return m.updateFilterInput(msg)
		}

	case tea.KeyPressMsg:
		switch {
		case m.modal.isOpen():
			return m.updateModal(msg)
		case m.filterActive:
			return m.handleFilterKey(msg)
		default:
			return m.handleKey(msg.String())
		}
	}
	return nil
}

func (m *BoardTUIModel) applyActionDone(msg actionDoneMsg) tea.Cmd {
	lvl := toastErr
	switch {
	case msg.warn:
		lvl = toastWarn
	case msg.ok:
		lvl = toastOK
	}
	if msg.stopSwarmID != "" && msg.stopEpoch > 0 {
		m.stopEpochBySwarm[msg.stopSwarmID] = msg.stopEpoch
	}
	if msg.selectKey != "" {
		m.pendingSelect[msg.selectTab] = msg.selectKey
	}
	cmds := []tea.Cmd{m.showToast(lvl, msg.message)}
	if msg.refresh {
		m.detail.loadedAt = time.Time{} // 写入成功后立即重取当前对象详情
		cmds = append(cmds, m.triggerRefresh(true))
	}
	return tea.Batch(cmds...)
}

// ---------- 筛选与论坛检索 ----------

func (m *BoardTUIModel) handleFilterKey(msg tea.KeyPressMsg) tea.Cmd {
	switch msg.String() {
	case "ctrl+c":
		return tea.Quit
	case "esc":
		m.clearFilter()
		return nil
	case "enter":
		m.filterActive = false
		m.filterInput.Blur()
		if m.ActiveTab == tabForum {
			return m.submitForumSearch()
		}
		return nil
	}
	return m.updateFilterInput(msg)
}

func (m *BoardTUIModel) updateFilterInput(msg tea.Msg) tea.Cmd {
	var cmd tea.Cmd
	m.filterInput, cmd = m.filterInput.Update(msg)
	m.filters[m.ActiveTab] = strings.TrimSpace(m.filterInput.Value())
	m.mainCursor[m.ActiveTab] = 0
	m.boardFollow = false
	return cmd
}

func (m *BoardTUIModel) clearFilter() {
	m.filterActive = false
	m.filterInput.Blur()
	m.filterInput.SetValue("")
	m.filters[m.ActiveTab] = ""
	if m.ActiveTab == tabForum {
		m.forum = forumSearch{gen: m.forum.gen + 1}
	}
	m.clampCursors()
}

// submitForumSearch 将论坛视图的本地筛选词提交为服务端 CJK FTS5 检索；空词等价于清除检索。
func (m *BoardTUIModel) submitForumSearch() tea.Cmd {
	query := m.filters[tabForum]
	if query == "" {
		m.clearFilter()
		return nil
	}
	m.filters[tabForum] = ""
	m.mainCursor[tabForum] = 0
	m.forum = forumSearch{query: query, gen: m.forum.gen + 1, loading: true}
	return cmdSearchForum(m.ctx, m.cfg.Clients, query, m.forum.gen)
}

// ---------- 键盘 ----------

func (m *BoardTUIModel) setTab(tab int) {
	m.ActiveTab = tab
	m.focus = paneMain
	m.detailScroll = 0
	m.filterActive = false
	m.filterInput.Blur()
}

func (m *BoardTUIModel) handleKey(ks string) tea.Cmd {
	switch ks {
	case "q", "ctrl+c":
		return tea.Quit
	case "esc":
		m.clearFilter()
	case "?":
		m.openHelpModal()
	case "1", "2", "3", "4", "5", "6":
		m.setTab(int(ks[0] - '1'))
	case "tab":
		m.cycleFocus(1)
	case "shift+tab":
		m.cycleFocus(-1)
	case "l", "right":
		return m.switchInnerTab(1)
	case "h", "left":
		return m.switchInnerTab(-1)
	case "]", "[":
		if len(m.Snapshot.Swarms) > 1 {
			if ks == "]" {
				return m.selectSwarmByIndex(m.SwarmCursor + 1)
			}
			return m.selectSwarmByIndex(m.SwarmCursor - 1)
		}
	case "j", "down":
		return m.moveCursor(1)
	case "k", "up":
		return m.moveCursor(-1)
	case "pgdown", "ctrl+d":
		return m.moveCursor(6)
	case "pgup", "ctrl+u":
		return m.moveCursor(-6)
	case "g", "home":
		return m.moveCursor(-1 << 20)
	case "G", "end":
		return m.moveCursor(1 << 20)
	case "/":
		m.focus = paneMain
		m.filterActive = true
		m.filterInput.SetValue(m.filters[m.ActiveTab])
		return m.filterInput.Focus()
	case "r":
		return tea.Batch(m.showToast(toastInfo, "正在刷新看板快照…"), m.triggerRefresh(true))
	case "enter":
		return m.handleEnterKey()
	case ",", "<":
		m.cycleChannel(-1)
	case ".", ">":
		m.cycleChannel(1)
	case "t", "space":
		if m.ActiveTab == tabTopology {
			m.setTopologyMode(!m.topoStar)
		}
	case "w":
		return cmdOpenBrowser(m.cfg.OpenURLFn, "Web Console", buildWebConsoleURL(m.Snapshot.WebURL, m.SelectedSwarm, m.ActiveTab))
	case "a", "d":
		return m.openInboxAction(ks == "a")
	case "o":
		card, _ := m.actionableCard()
		return cmdOpenBrowser(m.cfg.OpenURLFn, "TCB 确认页", buildTCBConfirmURL(m.Snapshot.TCBURL, card.CardID))
	case "m":
		return m.openComposeModal()
	case "n":
		return m.openCreateModal()
	case "p":
		if m.ActiveTab == tabRooms {
			return m.openPromoteRoomModal()
		}
	case "s", "c", "x", "R", "e":
		ag, ok := m.selectedAgent()
		if !ok {
			return m.showToast(toastWarn, "请先选中一个 Agent")
		}
		return m.openAgentAction(ks, ag)
	case "f":
		if m.cfg.OnFocusAgentPane != nil {
			ag, ok := m.selectedAgent()
			if !ok {
				return m.showToast(toastWarn, "请先选中一个 Agent")
			}
			return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
		}
	case "X", "U":
		if m.SelectedSwarm == "" {
			return m.showToast(toastWarn, "当前未选中 Swarm")
		}
		kind := confirmEmergencyStop
		if ks == "U" {
			kind = confirmResumeStop
		}
		return m.openConfirmModal(kind, BoardAgentItem{}, m.SelectedSwarm)
	}
	return nil
}

// openAgentAction 打开针对单个 Agent 的操作弹窗（主界面热键与详情弹窗共用）。
func (m *BoardTUIModel) openAgentAction(key string, ag BoardAgentItem) tea.Cmd {
	switch key {
	case "s":
		return m.openSteerAgentModal(ag)
	case "c":
		return m.openConfirmModal(confirmCancelTurn, ag, ag.SwarmID)
	case "x":
		return m.openConfirmModal(confirmKillAgent, ag, ag.SwarmID)
	case "R":
		return m.openConfirmModal(confirmRespawnAgent, ag, ag.SwarmID)
	default:
		return m.openExplainModal(ag)
	}
}

// cycleFocus 仅负责在当前布局可见的大块（焦点区域）之间循环切换。
func (m *BoardTUIModel) cycleFocus(delta int) {
	switch m.tier() {
	case layoutNarrow:
		// 窄屏只有主工作区单一大块，Tab 保持在 paneMain，不越权切子标签
		m.focus = paneMain
		return
	case layoutMedium:
		if m.focus == paneSidebar {
			m.focus = paneMain
		} else {
			m.focus = paneSidebar
		}
	case layoutWide:
		m.focus = focusPane((int(m.focus) + delta + 3) % 3)
	}
	m.detailScroll = 0
}

// switchInnerTab 处理 ←/→/h/l：只在大块内部切换子标签或分区，严禁跨大块跳焦点。
func (m *BoardTUIModel) switchInnerTab(delta int) tea.Cmd {
	switch m.focus {
	case paneMain:
		m.setTab((m.ActiveTab + delta + tabCount) % tabCount)
	case paneSidebar:
		return m.switchSidebarSection()
	case paneDetail:
		// 右栏详情无内部子标签，保持焦点留在 paneDetail
	}
	return nil
}

// switchSidebarSection 在左栏内部的 Swarms 分区与 Nodes 分区之间快速切换（切至记忆条或首条）。
func (m *BoardTUIModel) switchSidebarSection() tea.Cmd {
	swarmsN, nodesN := len(m.Snapshot.Swarms), len(m.Snapshot.Nodes)
	if swarmsN == 0 || nodesN == 0 {
		return nil
	}
	if m.sidebarCursor < swarmsN {
		return m.setSidebarCursor(swarmsN + clampInt(m.sidebarNodeCursor, 0, nodesN-1))
	}
	return m.setSidebarCursor(clampInt(m.SwarmCursor, 0, swarmsN-1))
}

func (m *BoardTUIModel) moveCursor(delta int) tea.Cmd {
	switch m.focus {
	case paneSidebar:
		return m.setSidebarCursor(m.sidebarCursor + delta)
	case paneMain:
		m.setMainCursor(m.mainCursor[m.ActiveTab] + delta)
	case paneDetail:
		m.detailScroll = max(0, m.detailScroll+delta)
	}
	return nil
}

func (m *BoardTUIModel) setMainCursor(idx int) {
	n := len(m.mainItems(m.ActiveTab))
	m.mainCursor[m.ActiveTab] = clampInt(idx, 0, n-1)
	m.detailScroll = 0
	if m.ActiveTab == tabBoard {
		m.boardFollow = m.mainCursor[tabBoard] == n-1
	}
}

// setSidebarCursor 移动左栏光标：落在 Swarm 上切群，落在 Node 上记录节点记忆位并联动右栏情报卡。
func (m *BoardTUIModel) setSidebarCursor(idx int) tea.Cmd {
	entries := m.sidebarItems()
	if len(entries) == 0 {
		return nil
	}
	idx = clampInt(idx, 0, len(entries)-1)
	if idx == m.sidebarCursor {
		return nil
	}
	m.sidebarCursor = idx
	m.detailScroll = 0
	if sw, ok := entries[idx].(BoardSwarmItem); ok {
		m.SwarmCursor = idx
		if sw.SwarmID != m.SelectedSwarm {
			return m.switchSwarm(sw.SwarmID)
		}
		return nil
	}
	if swarmsN := len(m.Snapshot.Swarms); idx >= swarmsN {
		m.sidebarNodeCursor = idx - swarmsN
	}
	return nil
}

func (m *BoardTUIModel) handleEnterKey() tea.Cmd {
	subject := m.currentSubject()
	switch s := subject.(type) {
	case nil:
		return nil
	case BoardSwarmItem:
		if s.SwarmID != m.SelectedSwarm {
			return m.switchSwarm(s.SwarmID)
		}
	case BoardInboxCard:
		m.openInboxModal(s, true)
		return nil
	}
	m.openSubjectModal(subject)
	return nil
}

func (m *BoardTUIModel) openInboxAction(approve bool) tea.Cmd {
	card, ok := m.actionableCard()
	if !ok {
		return m.showToast(toastInfo, "当前无待处理审批卡")
	}
	m.openInboxModal(card, approve)
	return nil
}

// actionableCard 解析 a/d/o 作用的审批卡：当前选中卡 → 选中 Agent 的卡 → 队首卡。
func (m *BoardTUIModel) actionableCard() (BoardInboxCard, bool) {
	if m.ActiveTab == tabInbox {
		if card, ok := m.currentSubject().(BoardInboxCard); ok {
			return card, true
		}
	}
	if ag, ok := m.selectedAgent(); ok {
		for _, c := range m.Snapshot.InboxCards {
			if c.AgentID == ag.AgentID {
				return c, true
			}
		}
	}
	if len(m.Snapshot.InboxCards) > 0 {
		return m.Snapshot.InboxCards[0], true
	}
	return BoardInboxCard{}, false
}

func (m *BoardTUIModel) cycleChannel(delta int) {
	if m.ActiveTab != tabBoard {
		return
	}
	chips := m.boardChannels()
	cur := slices.IndexFunc(chips, func(c channelChip) bool { return c.name == m.boardChannel })
	m.setChannel(chips[(cur+delta+len(chips))%len(chips)].name)
}

func (m *BoardTUIModel) setChannel(name string) {
	m.boardChannel = name
	m.boardFollow = true
	m.mainCursor[tabBoard] = max(0, len(m.mainItems(tabBoard))-1)
	m.detailScroll = 0
}

// setTopologyMode 切换拓扑模式并尽量保持光标停在同一对象上。
func (m *BoardTUIModel) setTopologyMode(star bool) {
	key := ""
	if s := m.mainSubject(); s != nil {
		key = subjectKey(s)
	}
	m.topoStar = star
	items := m.mainItems(tabTopology)
	m.mainCursor[tabTopology] = max(0, slices.IndexFunc(items, func(it any) bool { return subjectKey(unwrapSubject(it)) == key }))
	m.detailScroll = 0
}

// ---------- 鼠标 ----------

func (m *BoardTUIModel) handleMouseClick(ev tea.Mouse) tea.Cmd {
	if ev.Button != tea.MouseLeft {
		return nil
	}
	x, y := ev.X, ev.Y

	if m.modal.isOpen() {
		if key, ok := hitKey(m.modal.buttons, x, y); ok {
			return m.pressModalKey(key)
		}
		// 点击框外仅关闭只读浮层，避免误丢输入表单
		if !m.modal.rect.contains(x, y) && (m.modal.kind == modalHelp || m.modal.kind == modalDetail) {
			m.modal.close()
		}
		return nil
	}

	if m.rectTopAlert.contains(x, y) {
		m.setTab(tabInbox)
		m.filters[tabInbox] = ""
		m.mainCursor[tabInbox] = 0
		return nil
	}
	if len(m.Snapshot.Swarms) > 1 {
		if m.rectNarrowPrev.contains(x, y) {
			return m.selectSwarmByIndex(m.SwarmCursor - 1)
		}
		if m.rectNarrowNext.contains(x, y) {
			return m.selectSwarmByIndex(m.SwarmCursor + 1)
		}
	}
	for tab, r := range m.rectTabs {
		if r.contains(x, y) {
			m.setTab(tab)
			return nil
		}
	}
	for mode, r := range m.rectTopoModes {
		if r.contains(x, y) {
			m.focus = paneMain
			m.setTopologyMode(mode == 1)
			return nil
		}
	}
	if i, ok := hitIndex(m.channelHits, x, y); ok {
		m.focus = paneMain
		m.setChannel(m.boardChannels()[i].name)
		return nil
	}
	if key, ok := hitKey(m.actionHits, x, y); ok {
		return m.handleKey(key)
	}

	switch {
	case m.rectSidebar.contains(x, y):
		m.focus = paneSidebar
		m.detailScroll = 0
		if i, ok := hitIndex(m.sidebarHits, x, y); ok {
			return m.setSidebarCursor(i)
		}
	case m.rectDetail.contains(x, y):
		if m.tier() == layoutWide {
			m.focus = paneDetail
			return nil
		}
		// 中/窄屏的底部预览区：点击展开完整详情
		return m.handleEnterKey()
	case m.rectMain.contains(x, y):
		wasFocused := m.focus == paneMain
		m.focus = paneMain
		if i, ok := hitIndex(m.mainHits, x, y); ok {
			again := wasFocused && i == m.mainCursor[m.ActiveTab]
			m.setMainCursor(i)
			// 再次点击已选中的审批卡，或在没有右栏的布局中再次点击条目，等价于 Enter
			if again && (m.ActiveTab == tabInbox || m.tier() != layoutWide) {
				return m.handleEnterKey()
			}
		}
	}
	return nil
}

// handleMouseWheel 仅滚动指针悬停的单个面板视口，不移动光标、不切换选中项。
func (m *BoardTUIModel) handleMouseWheel(ev tea.Mouse) {
	step := 0
	switch ev.Button {
	case tea.MouseWheelUp:
		step = -2
	case tea.MouseWheelDown:
		step = 2
	default:
		return
	}
	switch {
	case m.modal.isOpen():
		m.modal.scroll = max(0, m.modal.scroll+step)
	case m.rectSidebar.contains(ev.X, ev.Y):
		m.sidebarScroll.offset = max(0, m.sidebarScroll.offset+step)
	case m.rectDetail.contains(ev.X, ev.Y):
		m.detailScroll = max(0, m.detailScroll+step)
	case m.rectMain.contains(ev.X, ev.Y):
		m.mainScroll[m.ActiveTab].offset = max(0, m.mainScroll[m.ActiveTab].offset+step)
	}
}

// ---------- 选中对象 ----------

// subjectKey 返回条目的稳定身份，用于刷新后重新锚定光标与匹配异步详情。
func subjectKey(item any) string {
	switch s := item.(type) {
	case topoItem:
		return s.key
	case topoHub:
		return "hub"
	case BoardSwarmItem:
		return "swarm:" + s.SwarmID
	case BoardNodeItem:
		return "node:" + s.NodeID
	case BoardAgentItem:
		return "agent:" + s.AgentID
	case BoardMessageItem:
		return fmt.Sprintf("msg:%d", s.Seq)
	case BoardInboxCard:
		return "card:" + firstNonEmpty(s.ItemID, s.CardID)
	case BoardTaskItem:
		return "task:" + s.TaskID
	case BoardRoomItem:
		return "room:" + s.RoomScopeRef
	case BoardForumPostItem:
		return fmt.Sprintf("post:%d", s.Seq)
	default:
		return ""
	}
}

func unwrapSubject(item any) any {
	if t, ok := item.(topoItem); ok {
		return t.subject
	}
	return item
}

// mainSubject 返回当前主视图光标所在对象；currentSubject 额外考虑左栏焦点，是右栏 Inspector 的唯一数据源。
func (m *BoardTUIModel) mainSubject() any {
	items := m.mainItems(m.ActiveTab)
	if len(items) == 0 {
		return nil
	}
	return unwrapSubject(items[clampInt(m.mainCursor[m.ActiveTab], 0, len(items)-1)])
}

func (m *BoardTUIModel) currentSubject() any {
	if m.focus == paneSidebar {
		if entries := m.sidebarItems(); len(entries) > 0 {
			return entries[clampInt(m.sidebarCursor, 0, len(entries)-1)]
		}
	}
	return m.mainSubject()
}

// selectedAgent 返回 Inspector 正在展示的 Agent，保证操控对象与用户所见一致。
func (m *BoardTUIModel) selectedAgent() (BoardAgentItem, bool) {
	ag, ok := m.currentSubject().(BoardAgentItem)
	return ag, ok
}

func (m *BoardTUIModel) sidebarItems() []any {
	out := make([]any, 0, len(m.Snapshot.Swarms)+len(m.Snapshot.Nodes))
	for _, sw := range m.Snapshot.Swarms {
		out = append(out, sw)
	}
	for _, nd := range m.Snapshot.Nodes {
		out = append(out, nd)
	}
	return out
}

// mainItems 返回指定视图经筛选后的有序条目，是光标、点击、计数与渲染的共同数据源。
func (m *BoardTUIModel) mainItems(tab int) []any {
	q := strings.ToLower(m.filters[tab])
	var out []any
	switch tab {
	case tabAgents:
		for _, ag := range m.swarmAgents() {
			if agentMatches(ag, q) {
				out = append(out, ag)
			}
		}
	case tabBoard:
		for _, msg := range m.swarmMessages() {
			if m.boardChannel != "" && channelName(msg.Channel) != m.boardChannel {
				continue
			}
			if matches(q, msg.From, m.displayName(msg.From), msg.Channel, msg.Intent, msg.Title, msg.Body, strings.Join(msg.Mentions, " ")) {
				out = append(out, msg)
			}
		}
	case tabInbox:
		for _, c := range m.Snapshot.InboxCards {
			if matches(q, c.ShortCode, c.CardID, c.ItemID, c.ActionType, c.Kind, c.Summary, c.SwarmID, c.AgentID, m.displayName(c.AgentID), c.AuthorityName) {
				out = append(out, c)
			}
		}
		if m.swarmDataReady() {
			for _, tk := range m.Snapshot.Tasks {
				if matches(q, tk.TaskID, tk.Title, tk.Status, tk.Priority, tk.Workstream, tk.AssigneeAgentID, m.displayName(tk.AssigneeAgentID), tk.BlockedReason) {
					out = append(out, tk)
				}
			}
		}
	case tabTopology:
		for _, it := range m.topologyItems() {
			out = append(out, it)
		}
	case tabRooms:
		if !m.swarmDataReady() {
			return nil
		}
		for _, rm := range m.Snapshot.Rooms {
			if matches(q, rm.RoomScopeRef, rm.Topic, rm.Rhythm, rm.Phase) {
				out = append(out, rm)
			}
		}
	case tabForum:
		posts := m.Snapshot.ForumPosts
		if m.forum.query != "" {
			posts = m.forum.hits
		}
		for _, p := range posts {
			if matches(q, p.Title, p.Body, p.From) {
				out = append(out, p)
			}
		}
	}
	return out
}

func (m *BoardTUIModel) swarmAgents() []BoardAgentItem {
	var out []BoardAgentItem
	for _, ag := range m.Snapshot.Agents {
		if m.SelectedSwarm == "" || ag.SwarmID == m.SelectedSwarm {
			out = append(out, ag)
		}
	}
	return out
}

func (m *BoardTUIModel) currentSwarm() (BoardSwarmItem, bool) {
	for _, sw := range m.Snapshot.Swarms {
		if sw.SwarmID == m.SelectedSwarm {
			return sw, true
		}
	}
	return BoardSwarmItem{}, false
}

// displayName 将 Agent ID 解析为可读名称；人类主体与未知 ID 原样返回。
func (m *BoardTUIModel) displayName(id string) string {
	for _, ag := range m.Snapshot.Agents {
		if ag.AgentID == id {
			return ag.Name
		}
	}
	return id
}

func agentMatches(ag BoardAgentItem, q string) bool {
	return matches(q, ag.Name, ag.AgentID, ag.Role, ag.Harness, ag.Model, ag.Effort, ag.NodeID, ag.State, ag.BlockedKind, ag.BlockedReason, ag.Worktree)
}

// matches 判断小写关键词 q 是否命中任一字段；空关键词恒为命中。
func matches(q string, fields ...string) bool {
	return q == "" || slices.ContainsFunc(fields, func(f string) bool { return strings.Contains(strings.ToLower(f), q) })
}
