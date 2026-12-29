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

// 当前蜂群的四个视图下标，与 BoardTUIModel.ActiveTab 及快捷键 1–4 一一对应。
const (
	tabAgents = iota
	tabBoard
	tabInbox
	tabRooms
	tabCount
)

// listID 标识界面上的每一份可选列表；前四个与视图下标一致。
type listID int

const (
	listProject listID = iota + tabCount // 项目主页的蜂群
	listTree                             // 左栏项目树
	listMap                              // 全局总览图：全局拓扑树
	listNodes                            // 全局总览图：节点能力矩阵
	listStar                             // 本群协作星图
	listForum                            // 广场论坛
	listCards                            // 待审批中心
	listCount
)

// listState 是单份列表的光标、滚动窗口与筛选词。
type listState struct {
	cursor int
	scroll scrollState
	filter string
}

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

// BoardTUIModel 是 NERV 终端控制台的唯一状态机，按三维组织：
// X 轴为左栏项目树、中栏工作区与右栏详情；Y 轴为块内条目与滚动；Z 轴为 layers 中逐层叠放的悬浮卡。
type BoardTUIModel struct {
	ctx    context.Context
	cfg    BoardTUIConfig
	theme  tuiTheme
	isDark bool

	Host            TermHostInfo
	ActiveTab       int    // 见 tabAgents … tabRooms
	SelectedSwarm   string // 空表示左栏停在项目行或「已结束」分组上
	Snapshot        BoardSnapshot
	LastErr         string
	LastRefreshTime string

	width  int
	height int

	focus        focusPane
	lists        [listCount]listState
	detailScroll int
	boardFollow  bool // 消息流光标停在最新一条时随新消息自动跟随

	treeKey  string          // 左栏选中行的稳定身份
	treeOpen map[string]bool // 用户或跳转明确设置过的展开状态
	landed   bool            // 已完成首次默认落地

	filterActive bool
	filterList   listID
	filterInput  textinput.Model

	boardChannel string // 空表示全部频道
	mapNodes     bool   // 全局总览图：false=全局拓扑树，true=节点能力矩阵
	forum        forumSearch
	detail       detailLoader

	// vNext 玻璃观察窗专属状态（旧 ConnectRPC 模式为零值，零开销）。
	vnextMode   bool
	memoryHits  []BoardMemoryEntry
	artifactGen uint64
	diffGen     uint64

	streamLive       bool
	refreshInFlight  bool
	refreshGen       uint64
	stopEpochBySwarm map[string]uint64
	pendingSelect    map[listID]string // 写入成功后待新快照到达时选中的条目
	pendingOpen      string            // 创建成功后待新快照到达时打开的树行
	toast            toastState
	toastSeq         uint64

	layers []*overlayLayer

	// 最近一次渲染的底层命中表（供原生鼠标点击与局部滚轮命中检测）
	rectSidebar uiRect
	rectMain    uiRect
	rectDetail  uiRect
	channelHits []hitRect
	sidebarHits []hitRect
	mainHits    []hitRect
	actionHits  []keyHit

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

	vnext := cfg.VNextMode || (cfg.Backend != nil && cfg.Backend.Mode() == "vnext")
	return &BoardTUIModel{
		ctx:              ctx,
		cfg:              cfg,
		theme:            newTUITheme(true),
		isDark:           true,
		vnextMode:        vnext,
		Host:             cfg.Host,
		SelectedSwarm:    strings.TrimSpace(cfg.InitialSwarm),
		width:            w,
		height:           h,
		focus:            paneMain,
		boardFollow:      true,
		filterInput:      fi,
		treeOpen:         make(map[string]bool),
		stopEpochBySwarm: make(map[string]uint64),
		pendingSelect:    make(map[listID]string),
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

// ApplySnapshot 将最新看板快照应用到模型。各列表光标按条目身份（而非下标）锚定，
// 避免刷新导致条目增减时光标悄悄落到另一个成员或审批卡上。
func (m *BoardTUIModel) ApplySnapshot(snap BoardSnapshot, err error) {
	if err != nil {
		m.LastErr = err.Error()
		return
	}
	var anchors [listCount]string
	for id := range listCount {
		anchors[id] = m.pendingSelect[id]
		if items := m.items(id); anchors[id] == "" && len(items) > 0 {
			anchors[id] = subjectKey(items[clampInt(m.lists[id].cursor, 0, len(items)-1)])
		}
	}
	clear(m.pendingSelect)

	m.LastErr = ""
	if snap.ForumPosts == nil {
		snap.ForumPosts = m.Snapshot.ForumPosts // 本次未取到论坛时沿用上一份，避免视图闪空
	}
	snap.Projects = aggregateBoardProjects(snap.Projects, snap.Swarms, snap.Agents, normalizeMatchPath(m.cfg.Cwd))
	m.Snapshot = snap
	m.LastRefreshTime = snap.UpdatedAt
	m.syncTree()

	for id, key := range anchors {
		if i := indexOfSubject(m.items(listID(id)), key); i >= 0 {
			m.lists[id].cursor = i
		}
	}
	if m.boardFollow {
		m.lists[tabBoard].cursor = max(0, len(m.items(tabBoard))-1)
	}
	for _, ly := range m.layers {
		if fresh := m.findSubject(subjectKey(ly.subject)); fresh != nil {
			ly.subject = fresh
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

// findSubject 在最新快照中按稳定身份查找对象，供悬浮卡刷新其正在展示的内容。
func (m *BoardTUIModel) findSubject(key string) any {
	s := m.Snapshot
	for _, group := range [][]any{
		anySlice(s.Projects), anySlice(s.Swarms), anySlice(s.Agents), anySlice(s.Nodes), anySlice(s.Messages),
		anySlice(s.Rooms), anySlice(s.Tasks), anySlice(s.InboxCards), anySlice(s.ForumPosts),
		anySlice(s.Debates), anySlice(s.ArbiterRecords), anySlice(s.Escalations), anySlice(s.MemoryEntries),
		anySlice(m.vnextDeliveries()),
	} {
		if i := indexOfSubject(group, key); i >= 0 {
			return group[i]
		}
	}
	return nil
}

func anySlice[T any](in []T) []any {
	out := make([]any, len(in))
	for i, v := range in {
		out[i] = v
	}
	return out
}

func (m *BoardTUIModel) clampCursors() {
	for id := range listCount {
		if id != listTree {
			m.lists[id].cursor = clampInt(m.lists[id].cursor, 0, len(m.items(id))-1)
		}
	}
}

// swarmDataReady 表示快照中的消息、讨论室与任务确属当前选中群（切群后新快照到达前为 false）。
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
	for tab := range tabCount {
		m.lists[tab] = listState{}
	}
	m.stopFilter()
	m.detailScroll = 0
	m.boardChannel = ""
	m.boardFollow = true
	m.clampCursors()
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
		refresh := m.openKey(swarmKey(sid))
		if m.SelectedSwarm != sid {
			return nil // 快照中尚无该蜂群
		}
		return tea.Batch(m.showToast(toastInfo, "已跟随宿主切换到蜂群 "+sid), refresh)

	case snapshotResultMsg:
		return m.applySnapshotResult(msg)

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

	case memorySearchMsg:
		if msg.gen == m.forum.gen {
			m.forum.loading = false
			m.memoryHits, m.forum.err = msg.entries, msg.err
			m.clampCursors()
		}

	case artifactLoadedMsg:
		for _, ly := range m.layers {
			if ly.kind == layerArtifact && ly.artifact != nil && ly.artifact.gen == msg.gen {
				ly.artifact.loading = false
				ly.artifact.content = msg.content
				ly.artifact.err = msg.err
			}
		}

	case diffLoadedMsg:
		for _, ly := range m.layers {
			if ly.kind == layerDiff && ly.diff != nil && ly.diff.gen == msg.gen {
				ly.diff.loading = false
				ly.diff.patch = msg.patch
				ly.diff.err = msg.err
			}
		}

	case actionDoneMsg:
		return m.applyActionDone(msg)

	case explainResultMsg:
		for _, ly := range m.layers {
			if ag, ok := ly.subject.(BoardAgentItem); ok && ly.kind == layerExplain && ag.AgentID == msg.agentID {
				ly.explain = &msg
			}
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
		switch ly := m.top(); {
		case m.filterActive:
			return m.updateFilterInput(msg)
		case ly != nil && ly.kind == layerForm:
			return m.updateFormInput(ly, msg)
		case ly != nil && ly.kind == layerPalette:
			return m.updatePaletteInput(ly, msg)
		}

	case tea.KeyPressMsg:
		ks := msg.String()
		if ks == "ctrl+c" {
			return tea.Quit
		}
		if m.filterActive {
			return m.handleFilterKey(ks, msg)
		}
		if ly := m.top(); ly != nil {
			return m.layerKey(ly, ks, msg)
		}
		return m.handleKey(ks)
	}
	return nil
}

func (m *BoardTUIModel) applySnapshotResult(msg snapshotResultMsg) tea.Cmd {
	if msg.gen != m.refreshGen {
		return nil
	}
	m.refreshInFlight = false
	if msg.err != nil && (errors.Is(msg.err, context.Canceled) || m.ctx.Err() != nil) {
		return nil
	}
	m.ApplySnapshot(msg.snap, msg.err)
	if msg.err != nil {
		return nil
	}
	if m.cfg.OnSnapshot != nil {
		m.cfg.OnSnapshot(msg.snap)
	}
	if m.pendingOpen == "" {
		return nil
	}
	key := m.pendingOpen
	m.pendingOpen = ""
	return m.openKey(key)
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
		m.pendingSelect[msg.selectList] = msg.selectKey
	}
	m.pendingOpen = msg.openKey
	cmds := []tea.Cmd{m.showToast(lvl, msg.message)}
	if msg.refresh {
		m.detail.loadedAt = time.Time{} // 写入成功后立即重取当前对象详情
		cmds = append(cmds, m.triggerRefresh(true))
	}
	return tea.Batch(cmds...)
}

// ---------- 筛选与论坛检索 ----------

func (m *BoardTUIModel) startFilter(id listID) tea.Cmd {
	m.filterActive, m.filterList = true, id
	m.filterInput.SetValue(m.lists[id].filter)
	return m.filterInput.Focus()
}

func (m *BoardTUIModel) stopFilter() {
	m.filterActive = false
	m.filterInput.Blur()
}

func (m *BoardTUIModel) handleFilterKey(ks string, msg tea.KeyPressMsg) tea.Cmd {
	switch ks {
	case "esc":
		m.clearFilter(m.filterList)
		return nil
	case "enter":
		m.stopFilter()
		if m.filterList == listForum {
			return m.submitForumSearch()
		}
		return nil
	}
	return m.updateFilterInput(msg)
}

func (m *BoardTUIModel) updateFilterInput(msg tea.Msg) tea.Cmd {
	var cmd tea.Cmd
	m.filterInput, cmd = m.filterInput.Update(msg)
	m.lists[m.filterList].filter = strings.TrimSpace(m.filterInput.Value())
	m.lists[m.filterList].cursor = 0
	if m.filterList == tabBoard {
		m.boardFollow = false
	}
	return cmd
}

func (m *BoardTUIModel) clearFilter(id listID) {
	m.stopFilter()
	m.lists[id].filter = ""
	if id == listForum {
		m.forum = forumSearch{gen: m.forum.gen + 1}
		m.memoryHits = nil
	}
	m.clampCursors()
}

// submitForumSearch 将论坛/活记忆卡的本地筛选词提交为服务端 CJK FTS5 检索；空词等价于恢复全量列表。
func (m *BoardTUIModel) submitForumSearch() tea.Cmd {
	query := m.lists[listForum].filter
	if query == "" {
		m.clearFilter(listForum)
		return nil
	}
	m.lists[listForum] = listState{}
	m.forum = forumSearch{query: query, gen: m.forum.gen + 1, loading: true}
	if m.isVNext() {
		m.memoryHits = nil
		return cmdVNextSearchMemory(m.ctx, m.cfg.Backend, m.currentMemoryProjectID(), query, m.forum.gen)
	}
	return cmdSearchForum(m.ctx, m.cfg.Clients, query, m.forum.gen)
}

// ---------- 键盘：底层工作台 ----------

// mainList 返回中栏当前展示的列表：选中蜂群时为四视图之一，否则为项目主页。
func (m *BoardTUIModel) mainList() listID {
	if m.SelectedSwarm == "" {
		return listProject
	}
	return listID(m.ActiveTab)
}

func (m *BoardTUIModel) setTab(tab int) {
	m.ActiveTab = tab
	m.focus = paneMain
	m.detailScroll = 0
	m.stopFilter()
}

// globalKey 处理在任何一层都一键直达的全局入口（输入类悬浮卡除外）。
func (m *BoardTUIModel) globalKey(ks string) (cmd tea.Cmd, handled bool) {
	switch ks {
	case "M":
		m.openMap()
	case "F":
		m.openForum()
	case "I":
		m.openInbox("")
	case "N":
		return m.openWizard(wizardAuto), true
	case "space", " ", "ctrl+k":
		return m.openPalette(), true
	case "?":
		m.pushLayer(&overlayLayer{kind: layerHelp, tone: toneAccent})
	case "r":
		m.detail.loadedAt, m.detail.err = time.Time{}, nil
		return tea.Batch(m.showToast(toastInfo, "正在刷新…"), m.triggerRefresh(true)), true
	default:
		return nil, false
	}
	return nil, true
}

func (m *BoardTUIModel) handleKey(ks string) tea.Cmd {
	if cmd, ok := m.globalKey(ks); ok {
		return cmd
	}
	switch ks {
	case "q":
		return tea.Quit
	case "esc":
		m.clearFilter(m.mainList())
	case "1", "2", "3", "4":
		if m.SelectedSwarm == "" {
			return m.showToast(toastInfo, "请先在左栏选中一个蜂群，或按 Enter 展开蜂群")
		}
		m.setTab(int(ks[0] - '1'))
	case "tab":
		m.cycleFocus(1)
	case "shift+tab":
		m.cycleFocus(-1)
	case "l", "right":
		return m.moveInside(1)
	case "h", "left":
		return m.moveInside(-1)
	case "]":
		return m.cycleWorkspace(1)
	case "[":
		return m.cycleWorkspace(-1)
	case "g":
		if m.SelectedSwarm != "" && m.ActiveTab == tabAgents {
			m.openStar()
			return nil
		}
		return m.moveCursor(-jumpAll)
	case "/":
		m.focus = paneMain
		return m.startFilter(m.mainList())
	case "enter":
		return m.handleEnterKey()
	case ",", "<":
		m.cycleChannel(-1)
	case ".", ">":
		m.cycleChannel(1)
	case "v":
		if m.isVNext() {
			return m.openVNextArtifactForSubject(m.currentSubject())
		}
	case "a", "d":
		if m.isVNext() {
			if ks == "d" {
				return m.openVNextDiffForSubject(m.currentSubject())
			}
			return nil
		}
		return m.decideCard(m.actionableCard(), ks == "a")
	default:
		if delta, ok := cursorDelta(ks); ok {
			return m.moveCursor(delta)
		}
		return m.actionKey(ks, m.currentSubject())
	}
	return nil
}

const jumpAll = 1 << 20

// cursorDelta 解析纵向移动键；jumpAll 级别的位移由各列表自行夹取到首尾。
func cursorDelta(ks string) (int, bool) {
	switch ks {
	case "j", "down":
		return 1, true
	case "k", "up":
		return -1, true
	case "pgdown", "ctrl+d":
		return 8, true
	case "pgup", "ctrl+u":
		return -8, true
	case "g", "home":
		return -jumpAll, true
	case "G", "end":
		return jumpAll, true
	default:
		return 0, false
	}
}

// actionKey 执行针对对象的动作键；底层工作台与悬浮卡共用，subject 即界面正在展示的对象。
func (m *BoardTUIModel) actionKey(ks string, subject any) tea.Cmd {
	if m.isVNext() {
		switch ks {
		case "m":
			if esc, ok := subject.(BoardArbiterEscalation); ok {
				return m.openVNextEscalationReplyForm(esc)
			}
			return m.openVNextChatForm(m.SelectedSwarm, "")
		case "d":
			return m.openVNextDiffForSubject(subject)
		case "v":
			return m.openVNextArtifactForSubject(subject)
		case "f":
			ag, ok := subject.(BoardAgentItem)
			if !ok {
				return m.showToast(toastWarn, "请先选中一个成员")
			}
			if m.cfg.OnFocusAgentPane == nil {
				return m.showToast(toastInfo, "当前终端不支持跳转，请在 herdr 中使用")
			}
			return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
		case "X":
			return m.openVNextStopSwarmConfirm(m.SelectedSwarm)
		}
		return nil
	}
	switch ks {
	case "o", "w":
		return m.openInBrowser(ks, subject)
	case "m":
		if rm, ok := subject.(BoardRoomItem); ok {
			return m.openRoomSpeakForm(rm)
		}
		return m.openPostMessageForm()
	case "n":
		return m.openCreateForm()
	case "p":
		if rm, ok := subject.(BoardRoomItem); ok {
			return m.openPromoteRoomForm(rm)
		}
		return m.showToast(toastInfo, "请先选中一个讨论室")
	case "t":
		if tk, ok := subject.(BoardTaskItem); ok {
			return m.openTaskStatusForm(tk)
		}
		return m.showToast(toastInfo, "请先在「3 审批与任务」中选中一个任务")
	case "s", "c", "x", "R", "e", "f":
		ag, ok := subject.(BoardAgentItem)
		if !ok {
			return m.showToast(toastWarn, "请先选中一个成员")
		}
		return m.agentAction(ks, ag)
	case "X":
		return m.openConfirm(confirmEmergencyStop, BoardAgentItem{}, m.SelectedSwarm)
	case "U":
		return m.openConfirm(confirmResumeStop, BoardAgentItem{}, m.SelectedSwarm)
	}
	return nil
}

// agentAction 执行针对单个成员的操作（主界面热键、详情卡与星图共用）。
func (m *BoardTUIModel) agentAction(key string, ag BoardAgentItem) tea.Cmd {
	switch key {
	case "s":
		return m.openSteerForm(ag)
	case "c":
		return m.openConfirm(confirmCancelTurn, ag, ag.SwarmID)
	case "x":
		return m.openConfirm(confirmKillAgent, ag, ag.SwarmID)
	case "R":
		return m.openConfirm(confirmRespawnAgent, ag, ag.SwarmID)
	case "e":
		m.pushLayer(&overlayLayer{kind: layerExplain, tone: toneAccent, subject: ag})
		return cmdExplainAgent(m.ctx, m.cfg.Clients, ag)
	default:
		if m.cfg.OnFocusAgentPane == nil {
			return m.showToast(toastInfo, "当前终端不支持跳转，请在 herdr 中使用")
		}
		return cmdFocusAgentPane(m.cfg.OnFocusAgentPane, ag)
	}
}

// openInBrowser 响应 o：审批卡直达独立签字页，其余对象打开网页控制台对应页面；w 始终打开控制台。
func (m *BoardTUIModel) openInBrowser(ks string, subject any) tea.Cmd {
	if c, ok := subject.(BoardInboxCard); ok && ks == "o" && c.CardID != "" && c.Kind != "QUESTION" {
		return cmdOpenBrowser(m.cfg.OpenURLFn, "签字页", buildTCBConfirmURL(m.Snapshot.TCBURL, c.CardID))
	}
	return cmdOpenBrowser(m.cfg.OpenURLFn, "网页控制台", buildWebConsoleURL(m.Snapshot.WebURL, m.SelectedSwarm, m.webPage()))
}

// webPage 返回与当前画面对应的网页控制台页面。
func (m *BoardTUIModel) webPage() webPage {
	if ly := m.top(); ly != nil {
		switch ly.kind {
		case layerMap, layerStar:
			return webMap
		case layerForum:
			return webForum
		case layerInbox:
			return webInbox
		case layerRoom:
			return webRooms
		}
	}
	if m.SelectedSwarm == "" {
		return webOverview
	}
	return [tabCount]webPage{webAgents, webChat, webInbox, webRooms}[m.ActiveTab]
}

// cycleFocus 仅负责在当前布局可见的大块（焦点区域）之间循环切换。
func (m *BoardTUIModel) cycleFocus(delta int) {
	switch m.tier() {
	case layoutNarrow:
		m.focus = paneMain // 窄屏只有中栏一个大块
	case layoutMedium:
		if m.focus == paneSidebar {
			m.focus = paneMain
		} else {
			m.focus = paneSidebar
		}
		m.detailScroll = 0
	case layoutWide:
		m.focus = focusPane((int(m.focus) + delta + 3) % 3)
		m.detailScroll = 0
	}
}

// moveInside 处理 ←/→/h/l：只在大块内部切换子标签或折叠项目树，严禁跨大块跳焦点。
func (m *BoardTUIModel) moveInside(delta int) tea.Cmd {
	switch {
	case m.focus == paneSidebar && delta < 0:
		return m.foldTree()
	case m.focus == paneSidebar:
		return m.unfoldTree()
	case m.focus == paneMain && m.SelectedSwarm != "":
		m.setTab((m.ActiveTab + delta + tabCount) % tabCount)
	}
	return nil
}

func (m *BoardTUIModel) moveCursor(delta int) tea.Cmd {
	switch m.focus {
	case paneSidebar:
		return m.moveTree(delta)
	case paneMain:
		m.setCursor(m.mainList(), m.lists[m.mainList()].cursor+delta)
	case paneDetail:
		m.detailScroll = max(0, m.detailScroll+delta)
	}
	return nil
}

func (m *BoardTUIModel) setCursor(id listID, idx int) {
	n := len(m.items(id))
	m.lists[id].cursor = clampInt(idx, 0, n-1)
	m.detailScroll = 0
	if id == tabBoard {
		m.boardFollow = m.lists[id].cursor == n-1
	}
}

// handleEnterKey 向下钻取：折叠的分支先展开，项目主页的蜂群直接进入，其余对象推入 Z=+1 沉浸卡。
func (m *BoardTUIModel) handleEnterKey() tea.Cmd {
	if row, ok := m.currentRow(); ok && m.focus == paneSidebar &&
		(row.kind == treeEnded || row.kind == treeProject && !m.isOpen(row)) {
		m.toggleTree(row)
		return nil
	}
	switch s := m.currentSubject().(type) {
	case nil:
		return nil
	case BoardSwarmItem:
		if m.SelectedSwarm == "" {
			return m.openKey(swarmKey(s.SwarmID))
		}
		m.openDetail(s)
	case BoardInboxCard:
		m.openInbox(subjectKey(s))
	case BoardRoomItem:
		m.openRoom(s)
	case BoardArbiterEscalation:
		return m.openVNextEscalationReplyForm(s)
	case BoardDeliveryItem:
		return m.openVNextDiff(s.Agent)
	case BoardDebate:
		m.openVNextDebateCard(s)
	default:
		m.openDetail(s)
	}
	return nil
}

// actionableCard 解析 a/d 作用的审批卡：当前选中卡 → 选中成员的卡 → 队首卡；没有待办时返回 nil。
func (m *BoardTUIModel) actionableCard() *BoardInboxCard {
	cards := m.orderedCards()
	switch s := m.currentSubject().(type) {
	case BoardInboxCard:
		return &s
	case BoardAgentItem:
		if i := slices.IndexFunc(cards, func(c BoardInboxCard) bool { return c.AgentID == s.AgentID }); i >= 0 {
			return &cards[i]
		}
	}
	if len(cards) == 0 {
		return nil
	}
	return &cards[0]
}

func (m *BoardTUIModel) cycleChannel(delta int) {
	if m.mainList() != tabBoard {
		return
	}
	chips := m.boardChannels()
	cur := slices.IndexFunc(chips, func(c channelChip) bool { return c.name == m.boardChannel })
	m.setChannel(chips[(cur+delta+len(chips))%len(chips)].name)
}

func (m *BoardTUIModel) setChannel(name string) {
	m.boardChannel = name
	m.setCursor(tabBoard, jumpAll)
}

// ---------- 鼠标：底层工作台 ----------

func (m *BoardTUIModel) handleMouseClick(ev tea.Mouse) tea.Cmd {
	if ev.Button != tea.MouseLeft {
		return nil
	}
	x, y := ev.X, ev.Y
	if ly := m.top(); ly != nil {
		return m.clickLayer(ly, x, y)
	}
	if key, ok := hitKey(m.actionHits, x, y); ok {
		if m.rectMain.contains(x, y) {
			m.focus = paneMain // 中栏按钮作用于中栏条目，而非左栏选中的项目行
		}
		return m.handleKey(key)
	}
	if i, ok := hitIndex(m.channelHits, x, y); ok {
		m.focus = paneMain
		m.setChannel(m.boardChannels()[i].name)
		return nil
	}

	switch {
	case m.rectSidebar.contains(x, y):
		m.focus = paneSidebar
		if i, ok := hitIndex(m.sidebarHits, x, y); ok {
			return m.clickTree(m.treeRows()[i])
		}
	case m.rectDetail.contains(x, y):
		if m.tier() == layoutWide {
			m.focus = paneDetail
			return nil
		}
		return m.handleEnterKey() // 中窄屏的底部预览区：点击展开完整详情
	case m.rectMain.contains(x, y):
		wasFocused := m.focus == paneMain
		m.focus = paneMain
		if i, ok := hitIndex(m.mainHits, x, y); ok {
			again := wasFocused && i == m.lists[m.mainList()].cursor
			m.setCursor(m.mainList(), i)
			if again { // 再次点击已选中的条目等价于 Enter
				return m.handleEnterKey()
			}
		}
	}
	return nil
}

// clickTree 点击分支即展开；「已结束」分组与已选中的项目再次点击则折叠。
func (m *BoardTUIModel) clickTree(row treeRow) tea.Cmd {
	if row.kind == treeEnded || row.kind == treeProject && (row.key() == m.treeKey || !m.isOpen(row)) {
		m.toggleTree(row)
	}
	return m.openRow(row)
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
	if ly := m.top(); ly != nil {
		m.wheelLayer(ly, ev.X, ev.Y, step)
		return
	}
	switch {
	case m.rectSidebar.contains(ev.X, ev.Y):
		m.lists[listTree].scroll.offset += step
	case m.rectDetail.contains(ev.X, ev.Y):
		m.detailScroll = max(0, m.detailScroll+step)
	case m.rectMain.contains(ev.X, ev.Y):
		m.lists[m.mainList()].scroll.offset += step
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
	case BoardProjectItem:
		return projectKey(s.ProjectID)
	case BoardSwarmItem:
		return swarmKey(s.SwarmID)
	case BoardNodeItem:
		return "node:" + s.NodeID
	case BoardAgentItem:
		return "agent:" + s.AgentID
	case BoardMessageItem:
		return "msg:" + firstNonEmpty(s.EventURI, fmt.Sprint(s.Seq))
	case BoardInboxCard:
		return "card:" + firstNonEmpty(s.ItemID, s.CardID)
	case BoardTaskItem:
		return "task:" + s.TaskID
	case BoardRoomItem:
		return "room:" + s.RoomScopeRef
	case BoardForumPostItem:
		return fmt.Sprintf("post:%d", s.Seq)
	case BoardArbiterEscalation:
		return "esc:" + s.ID
	case BoardDeliveryItem:
		return "deliv:" + s.Agent.AgentID
	case BoardArbiterRecord:
		return "arb:" + s.ID
	case BoardDebate:
		return "debate:" + s.ID
	case BoardMemoryEntry:
		return "mem:" + firstNonEmpty(s.ID, s.URI)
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

// listSubject 返回指定列表光标所在对象。
func (m *BoardTUIModel) listSubject(id listID) any {
	items := m.items(id)
	if len(items) == 0 {
		return nil
	}
	return unwrapSubject(items[clampInt(m.lists[id].cursor, 0, len(items)-1)])
}

// currentSubject 是底层工作台的当前对象，也是右栏详情与全部动作键的唯一作用目标。
// 中栏没有条目时回落到所在的蜂群或项目，保证右栏始终有内容可看、有动作可做。
func (m *BoardTUIModel) currentSubject() any {
	if m.focus != paneSidebar {
		if s := m.listSubject(m.mainList()); s != nil {
			return s
		}
	}
	row, ok := m.currentRow()
	switch {
	case !ok:
		return nil
	case row.kind == treeSwarm:
		return row.swarm
	default:
		return row.project
	}
}

// layerSubject 返回悬浮卡正在展示的对象；没有对象的卡片返回 nil。
func (m *BoardTUIModel) layerSubject(ly *overlayLayer) any {
	switch ly.kind {
	case layerMap, layerForum, layerStar, layerInbox:
		return m.listSubject(m.layerList(ly))
	default:
		return ly.subject
	}
}

// visibleSubject 返回最靠前的可见对象：自顶层悬浮卡向下寻找，最后回落到底层工作台。
func (m *BoardTUIModel) visibleSubject() any {
	for _, ly := range slices.Backward(m.layers) {
		if s := m.layerSubject(ly); s != nil {
			return s
		}
	}
	return m.currentSubject()
}

// items 返回指定列表经筛选后的有序条目，是光标、点击、计数与渲染的共同数据源。
func (m *BoardTUIModel) items(id listID) []any {
	q := strings.ToLower(m.lists[id].filter)
	switch id {
	case tabAgents:
		return pick(m.swarmAgents(), func(ag BoardAgentItem) bool { return agentMatches(ag, q) })
	case tabBoard:
		return pick(m.swarmMessages(), func(msg BoardMessageItem) bool {
			return (m.boardChannel == "" || channelName(msg.Channel) == m.boardChannel) &&
				matches(q, msg.From, m.displayName(msg.From), msg.Channel, msg.Intent, msg.Title, msg.Body, strings.Join(msg.Mentions, " "))
		})
	case tabInbox:
		if m.isVNext() {
			return m.vnextInboxItems(q)
		}
		return append(m.cardItems(q), m.taskItems(q)...)
	case tabRooms:
		if m.isVNext() {
			return m.vnextDebateItems(q)
		}
		if !m.swarmDataReady() {
			return nil
		}
		return pick(m.Snapshot.Rooms, func(rm BoardRoomItem) bool { return matches(q, rm.RoomScopeRef, rm.Topic, rm.Rhythm, rm.Phase) })
	case listProject:
		return pick(m.homeSwarms(), func(sw BoardSwarmItem) bool { return matches(q, sw.SwarmID, sw.Title) })
	case listMap:
		return anySlice(m.mapItems())
	case listNodes:
		return pick(m.Snapshot.Nodes, func(nd BoardNodeItem) bool { return nodeMatches(nd, q) })
	case listStar:
		return anySlice(m.starItems())
	case listForum:
		if m.isVNext() {
			return m.vnextMemoryItems(q)
		}
		posts := m.Snapshot.ForumPosts
		if m.forum.query != "" {
			posts = m.forum.hits
		}
		return pick(posts, func(p BoardForumPostItem) bool { return matches(q, p.Title, p.Body, p.From) })
	case listCards:
		if m.isVNext() {
			return anySlice(m.vnextUnresolvedEscalations())
		}
		return m.cardItems("")
	default:
		return nil
	}
}

func pick[T any](in []T, keep func(T) bool) []any {
	var out []any
	for _, v := range in {
		if keep(v) {
			out = append(out, v)
		}
	}
	return out
}

// orderedCards 将当前蜂群的待审批卡排在其他蜂群之前。
func (m *BoardTUIModel) orderedCards() []BoardInboxCard {
	cards := slices.Clone(m.Snapshot.InboxCards)
	slices.SortStableFunc(cards, func(a, b BoardInboxCard) int {
		switch mine := a.SwarmID == m.SelectedSwarm; {
		case mine == (b.SwarmID == m.SelectedSwarm):
			return 0
		case mine:
			return -1
		default:
			return 1
		}
	})
	return cards
}

func (m *BoardTUIModel) cardItems(q string) []any {
	return pick(m.orderedCards(), func(c BoardInboxCard) bool {
		return matches(q, c.ShortCode, c.CardID, c.ItemID, c.ActionType, c.Kind, c.Summary, c.SwarmID, c.AgentID, m.displayName(c.AgentID), c.AuthorityName)
	})
}

// taskGroups 是任务分组的展示顺序。
var taskGroups = []string{"IN_PROGRESS", "OPEN", "BLOCKED", "DONE", "CANCELLED"}

func (m *BoardTUIModel) taskItems(q string) []any {
	if !m.swarmDataReady() {
		return nil
	}
	tasks := slices.Clone(m.Snapshot.Tasks)
	slices.SortStableFunc(tasks, func(a, b BoardTaskItem) int {
		return slices.Index(taskGroups, a.Status) - slices.Index(taskGroups, b.Status)
	})
	return pick(tasks, func(tk BoardTaskItem) bool {
		return matches(q, tk.TaskID, tk.Title, tk.Status, taskStatusView(tk.Status).label, tk.Priority, tk.Workstream, tk.AssigneeAgentID, m.displayName(tk.AssigneeAgentID), tk.BlockedReason)
	})
}

func (m *BoardTUIModel) swarmAgents() []BoardAgentItem {
	return m.agentsWhere(func(ag BoardAgentItem) bool { return ag.SwarmID == m.SelectedSwarm })
}

func (m *BoardTUIModel) agentsWhere(keep func(BoardAgentItem) bool) []BoardAgentItem {
	return slices.DeleteFunc(slices.Clone(m.Snapshot.Agents), func(ag BoardAgentItem) bool { return !keep(ag) })
}

func (m *BoardTUIModel) currentSwarm() (BoardSwarmItem, bool) {
	row, ok := m.currentRow()
	return row.swarm, ok && row.kind == treeSwarm
}

// displayName 将成员 ID 解析为可读名称；人类主体与未知 ID 原样返回。
func (m *BoardTUIModel) displayName(id string) string {
	for _, ag := range m.Snapshot.Agents {
		if ag.AgentID == id {
			return ag.Name
		}
	}
	return id
}

func agentMatches(ag BoardAgentItem, q string) bool {
	return matches(q, ag.Name, ag.AgentID, ag.Role, labelOf(roleLabels, ag.Role), ag.Harness, ag.Model, ag.Effort, ag.NodeID, ag.State,
		agentStatusView(ag.State).label, ag.BlockedKind, ag.BlockedReason, ag.Worktree)
}

func nodeMatches(nd BoardNodeItem, q string) bool {
	return matches(q, nd.NodeID, nd.Hostname, nd.OS, nd.Arch, nd.RelayRegion, strings.Join(nd.Harnesses, " "))
}

// matches 判断小写关键词 q 是否命中任一字段；空关键词恒为命中。
func matches(q string, fields ...string) bool {
	return q == "" || slices.ContainsFunc(fields, func(f string) bool { return strings.Contains(strings.ToLower(f), q) })
}
