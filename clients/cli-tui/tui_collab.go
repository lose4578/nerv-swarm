package clitui

import (
	"context"
	"fmt"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件实现「4 会议室」（盲评对抗 + 自由异步讨论）与「F 论坛与记忆」（论坛帖子 + 项目活记忆）
// 的全部前端状态、异步命令、Z=0 列表/右栏详情、Z=+1 沉浸悬浮卡与 Z=+2 人类异步发帖/回复表单。

const (
	subTabForum = iota
	subTabMemory
)

// ---------- 异步状态与消息 ----------

type roomViewState struct {
	roomID  string
	gen     uint64
	loading bool
	detail  BoardRoomDetail
	err     error
}

type roomDetailCache struct {
	gen             uint64
	loading         bool
	detail          BoardRoomDetail
	err             error
	loadedCount     int
	loadedUpdatedAt string
	loadedStatus    string
}

type roomLoadedMsg struct {
	roomID string
	gen    uint64
	detail BoardRoomDetail
	err    error
}

type forumState struct {
	query   string
	gen     uint64
	loading bool
	hits    []BoardForumThread
	err     error

	openThreadID string
	detailGen    uint64
	detailLoad   bool
	detail       *BoardForumThreadDetail
	detailErr    error
}

type forumSearchMsg struct {
	query   string
	gen     uint64
	threads []BoardForumThread
	err     error
}

type forumThreadLoadedMsg struct {
	threadID string
	gen      uint64
	detail   BoardForumThreadDetail
	err      error
}

// ---------- 异步 REST 命令 ----------

func cmdVNextLoadRoom(parent context.Context, backend BoardBackend, roomID string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return roomLoadedMsg{roomID: roomID, gen: gen, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		detail, err := backend.GetRoom(ctx, roomID, 0, 200)
		return roomLoadedMsg{roomID: roomID, gen: gen, detail: detail, err: err}
	}
}

func cmdVNextCreateRoom(parent context.Context, backend BoardBackend, req CreateRoomRequest) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		rm, err := backend.CreateRoom(ctx, req)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("新建会议室失败: %v", err)}
		}
		modeLbl, _ := roomModeBadge(rm.Mode)
		return actionDoneMsg{
			ok:           true,
			refresh:      true,
			selectList:   tabRooms,
			selectKey:    "room:" + rm.ID,
			reloadRoomID: rm.ID,
			message:      fmt.Sprintf("已创建%s会议室：%s", modeLbl, firstNonEmpty(rm.Topic, rm.ID)),
		}
	}
}

func cmdVNextPostRoomMessage(parent context.Context, backend BoardBackend, roomID string, req PostRoomMessageRequest) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		msg, head, err := backend.PostRoomMessage(ctx, roomID, req)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("会议室发言失败: %v", err)}
		}
		seq := msg.Seq
		if seq == 0 {
			seq = head
		}
		return actionDoneMsg{
			ok:           true,
			refresh:      true,
			reloadRoomID: roomID,
			message:      fmt.Sprintf("已发表会议室异步发言 #%d（零阻塞）", seq),
		}
	}
}

func cmdVNextCloseRoom(parent context.Context, backend BoardBackend, roomID, summary string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		rm, err := backend.CloseRoom(ctx, roomID, summary)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("关闭会议室失败: %v", err)}
		}
		return actionDoneMsg{
			ok:           true,
			refresh:      true,
			reloadRoomID: rm.ID,
			message:      fmt.Sprintf("已关闭会议室：%s", firstNonEmpty(rm.Topic, rm.ID)),
		}
	}
}

func cmdVNextSearchForum(parent context.Context, backend BoardBackend, projectID, query string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return forumSearchMsg{query: query, gen: gen, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		threads, err := backend.ListForumThreads(ctx, ListForumThreadsQuery{
			ProjectID: projectID,
			Query:     query,
			Limit:     vnextDefaultForumLimit,
		})
		return forumSearchMsg{query: query, gen: gen, threads: threads, err: err}
	}
}

func cmdVNextLoadForumThread(parent context.Context, backend BoardBackend, threadID string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return forumThreadLoadedMsg{threadID: threadID, gen: gen, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		detail, err := backend.GetForumThread(ctx, threadID, 0, 200)
		return forumThreadLoadedMsg{threadID: threadID, gen: gen, detail: detail, err: err}
	}
}

func cmdVNextCreateForumThread(parent context.Context, backend BoardBackend, req CreateForumThreadRequest) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		th, err := backend.CreateForumThread(ctx, req)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("发布论坛新帖失败: %v", err)}
		}
		catLbl, _ := forumCategoryBadge(th.Category)
		return actionDoneMsg{
			ok:           true,
			refresh:      true,
			refreshForum: true,
			selectList:   listForum,
			selectKey:    "thread:" + th.ID,
			message:      fmt.Sprintf("已发布%s新帖：%s", catLbl, th.Title),
		}
	}
}

func cmdVNextPostForumReply(parent context.Context, backend BoardBackend, threadID string, req PostForumReplyRequest) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		rp, head, err := backend.PostForumReply(ctx, threadID, req)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("论坛回帖失败: %v", err)}
		}
		seq := rp.Seq
		if seq == 0 {
			seq = head
		}
		return actionDoneMsg{
			ok:             true,
			refresh:        true,
			refreshForum:   true,
			reloadThreadID: threadID,
			message:        fmt.Sprintf("已发表异步回帖 #%d（零阻塞）", seq),
		}
	}
}

func cmdVNextUpdateForumStatus(parent context.Context, backend BoardBackend, threadID, status string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		th, err := backend.UpdateForumThreadStatus(ctx, threadID, status)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("更新帖子状态失败: %v", err)}
		}
		return actionDoneMsg{
			ok:             true,
			refresh:        true,
			refreshForum:   true,
			reloadThreadID: th.ID,
			message:        fmt.Sprintf("帖子状态已切换为：%s", forumStatusLabel(th.Status)),
		}
	}
}

// ---------- 标签与胶囊辅助 ----------

func roomModeBadge(mode string) (string, uiTone) {
	if strings.EqualFold(strings.TrimSpace(mode), "blind") {
		return "[盲评]", toneMauve
	}
	return "[讨论]", toneInfo
}

func roomStatusBadge(status string) (string, uiTone) {
	if strings.EqualFold(strings.TrimSpace(status), "closed") {
		return "[已关闭]", toneNeutral
	}
	return "[进行中]", toneOK
}

func roomStatusView(status string) statusView {
	if strings.EqualFold(strings.TrimSpace(status), "closed") {
		return statusView{tuiIconDone, "已关闭", toneNeutral}
	}
	return statusView{tuiIconRunning, "进行中", toneOK}
}

func authorTypeBadge(authorType, author string) (string, uiTone) {
	if strings.EqualFold(strings.TrimSpace(authorType), "human") || strings.EqualFold(strings.TrimSpace(author), "human") {
		return "[人类]", toneOK
	}
	return "[Agent]", toneInfo
}

func authorInlineLabel(authorType, author string) string {
	badge, _ := authorTypeBadge(authorType, author)
	name := strings.TrimSpace(author)
	if name == "" || strings.EqualFold(name, "human") {
		return badge
	}
	return badge + " " + name
}

func forumCategoryBadge(category string) (string, uiTone) {
	switch strings.ToLower(strings.TrimSpace(category)) {
	case "proposal":
		return "[提案]", toneAccent
	case "adr":
		return "[ADR]", toneMauve
	case "pitfall":
		return "[踩坑]", toneWarn
	case "question":
		return "[提问]", toneOK
	default:
		return "[讨论]", toneInfo
	}
}

func forumStatusBadge(status string) (string, uiTone) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pinned":
		return "[置顶]", toneWarn
	case "resolved":
		return "[已解决]", toneOK
	default:
		return "", toneNeutral
	}
}

func forumStatusLabel(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pinned":
		return "置顶"
	case "resolved":
		return "已解决"
	default:
		return "开放"
	}
}

func forumStatusView(status string) statusView {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "pinned":
		return statusView{tuiIconSwarm, "置顶", toneWarn}
	case "resolved":
		return statusView{tuiIconDone, "已解决", toneOK}
	default:
		return statusView{tuiIconRunning, "开放", toneInfo}
	}
}

func nextForumThreadStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "", "open":
		return "pinned"
	case "pinned":
		return "resolved"
	default:
		return "open"
	}
}

func nextForumStatusActionLabel(status string) string {
	switch nextForumThreadStatus(status) {
	case "pinned":
		return "置顶"
	case "resolved":
		return "标已解决"
	default:
		return "重开"
	}
}

// ---------- 4 会议室：数据源、缓存、列表与右栏 Inspector ----------

// vnextRoomItems 返回当前蜂群的全部会议室，并自动追加未关联任何会议室的旧 debates 做兼容兜底。
func (m *BoardTUIModel) vnextRoomItems(q string) []any {
	if !m.swarmDataReady() {
		return nil
	}
	linkedDebates := make(map[string]bool, len(m.Snapshot.Rooms))
	for _, rm := range m.Snapshot.Rooms {
		if rm.DebateID != "" {
			linkedDebates[rm.DebateID] = true
		}
	}
	rooms := pick(m.Snapshot.Rooms, func(rm BoardRoom) bool {
		modeLbl, _ := roomModeBadge(rm.Mode)
		stLbl, _ := roomStatusBadge(rm.Status)
		authLbl, _ := authorTypeBadge(rm.AuthorType, rm.CreatedBy)
		return matches(q, rm.ID, rm.Topic, rm.Mode, modeLbl, rm.Status, stLbl, rm.CreatedBy, rm.AuthorType, authLbl, rm.Summary)
	})
	var legacyDebates []BoardDebate
	for _, db := range m.Snapshot.Debates {
		if !linkedDebates[db.ID] {
			legacyDebates = append(legacyDebates, db)
		}
	}
	debates := pick(legacyDebates, func(db BoardDebate) bool {
		if matches(q, db.ID, db.Topic, db.Channel, db.Status, debateStatusView(db.Status).label, db.Summary) {
			return true
		}
		for _, p := range db.Participants {
			if matches(q, p.Name, p.Harness, p.Model, p.Position) {
				return true
			}
		}
		return false
	})
	return slices.Concat(rooms, debates)
}

// vnextRoomsDoc 渲染「4 会议室」列表，胶囊区分 [盲评]/[讨论]、[进行中]/[已关闭]、消息数与发起人 [人类]/[Agent]。
func (m *BoardTUIModel) vnextRoomsDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		switch item := it.(type) {
		case BoardRoom:
			stLbl, stTone := roomStatusBadge(item.Status)
			modeLbl, modeTone := roomModeBadge(item.Mode)
			_, authTone := authorTypeBadge(item.AuthorType, item.CreatedBy)
			when := ""
			if ts := firstNonEmpty(item.UpdatedAt, item.CreatedAt); ts != "" {
				when = shortWhen(ts, m.now())
			}
			rows[i] = []span{
				{stLbl, t.strong(stTone)},
				{modeLbl, t.strong(modeTone)},
				{oneLine(firstNonEmpty(item.Topic, item.ID)), t.bold},
				{fmt.Sprintf("%d 条", item.MessageCount), t.muted},
				{authorInlineLabel(item.AuthorType, item.CreatedBy), t.fg(authTone)},
				{when, t.subtle},
			}
		case BoardDebate:
			st := debateStatusView(item.Status)
			modeLbl, modeTone := "[讨论]", toneInfo
			if item.Blind {
				modeLbl, modeTone = "[盲评]", toneMauve
			}
			done := 0
			for _, p := range item.Participants {
				if p.Position != "" || p.SubmittedAt != "" || p.Error != "" {
					done++
				}
			}
			when := ""
			if item.CreatedAt != "" {
				when = shortWhen(item.CreatedAt, m.now())
			}
			rows[i] = []span{
				{"[" + st.label + "]", t.strong(st.tone)},
				{modeLbl, t.strong(modeTone)},
				{oneLine(firstNonEmpty(item.Topic, item.ID)), t.bold},
				{fmt.Sprintf("%d/%d 参", done, len(item.Participants)), t.muted},
				{"[Agent]", t.fg(toneInfo)},
				{when, t.subtle},
			}
		}
	}
	return m.tableDoc(tabRooms, []column{
		{"状态", 8, 8, 0},
		{"模式", 6, 6, 1},
		{"议题", 14, 52, 0},
		{"消息", 6, 8, 2},
		{"发起人", 10, 20, 3},
		{"时间", 5, 5, 4},
	}, rows, -1, w)
}

func (m *BoardTUIModel) linkedDebateForRoom(room BoardRoom) *BoardDebate {
	if room.DebateID == "" {
		return nil
	}
	for _, db := range m.Snapshot.Debates {
		if db.ID == room.DebateID {
			cp := db
			return &cp
		}
	}
	return nil
}

// ensureSelectedRoomDetail 在「4 会议室」选中某会议室时按需异步拉取其完整讨论流与盲评立场供右栏 Inspector 展示。
func (m *BoardTUIModel) ensureSelectedRoomDetail(force bool) tea.Cmd {
	if m.cfg.Backend == nil || m.SelectedSwarm == "" || m.ActiveTab != tabRooms {
		return nil
	}
	room, ok := m.listSubject(tabRooms).(BoardRoom)
	if !ok || room.ID == "" {
		return nil
	}
	return m.loadRoomDetail(room, force)
}

func (m *BoardTUIModel) loadRoomDetail(room BoardRoom, force bool) tea.Cmd {
	if m.cfg.Backend == nil || room.ID == "" {
		return nil
	}
	if m.roomDetails == nil {
		m.roomDetails = make(map[string]*roomDetailCache)
	}
	c := m.roomDetails[room.ID]
	if !force && c != nil {
		if c.loading {
			return nil
		}
		if c.err == nil && c.loadedCount == room.MessageCount && c.loadedUpdatedAt == room.UpdatedAt && c.loadedStatus == room.Status && c.detail.Room.ID == room.ID {
			return nil
		}
	}
	m.roomGen++
	gen := m.roomGen
	if c == nil {
		c = &roomDetailCache{detail: BoardRoomDetail{Room: room, Debate: m.linkedDebateForRoom(room)}}
		m.roomDetails[room.ID] = c
	}
	c.gen = gen
	c.loading = true
	c.err = nil
	return cmdVNextLoadRoom(m.ctx, m.cfg.Backend, room.ID, gen)
}

func (m *BoardTUIModel) reloadRoomByID(roomID string) tea.Cmd {
	if m.cfg.Backend == nil || roomID == "" {
		return nil
	}
	for _, rm := range m.Snapshot.Rooms {
		if rm.ID == roomID {
			return m.loadRoomDetail(rm, true)
		}
	}
	return m.loadRoomDetail(BoardRoom{ID: roomID}, true)
}

func (m *BoardTUIModel) applyRoomLoaded(msg roomLoadedMsg) {
	if m.roomDetails == nil {
		m.roomDetails = make(map[string]*roomDetailCache)
	}
	c := m.roomDetails[msg.roomID]
	if c == nil {
		c = &roomDetailCache{}
		m.roomDetails[msg.roomID] = c
	}
	if msg.gen >= c.gen {
		c.gen = msg.gen
		c.loading = false
		c.err = msg.err
		if msg.err == nil {
			c.detail = msg.detail
			c.loadedCount = msg.detail.Room.MessageCount
			c.loadedUpdatedAt = msg.detail.Room.UpdatedAt
			c.loadedStatus = msg.detail.Room.Status
		}
	}
	for _, ly := range m.layers {
		if ly.kind == layerRoom && ly.room != nil && ly.room.roomID == msg.roomID && msg.gen >= ly.room.gen {
			ly.room.gen = msg.gen
			ly.room.loading = false
			ly.room.err = msg.err
			if msg.err == nil {
				ly.room.detail = msg.detail
			}
		}
	}
}

func (m *BoardTUIModel) vnextDescribeRoom(d *docBuilder, room BoardRoom) docView {
	t := d.t
	modeLbl, modeTone := roomModeBadge(room.Mode)
	stLbl, stTone := roomStatusBadge(room.Status)
	_, authTone := authorTypeBadge(room.AuthorType, room.CreatedBy)

	d.lines = append(d.lines, padOrTruncateANSI(
		t.solidPill(modeLbl, modeTone)+" "+t.pill(stLbl, stTone)+" "+t.fg(authTone).Render(authorInlineLabel(room.AuthorType, room.CreatedBy)),
		d.w,
	))
	d.kv(
		kvPair{"消息数", fmt.Sprintf("%d 条", room.MessageCount)},
		kvPair{"创建时间", longWhen(room.CreatedAt)},
		kvPair{"关闭时间", longWhen(room.ClosedAt)},
	)
	if room.Summary != "" {
		d.section("结论摘要", "")
		d.text(room.Summary, t.text)
	}

	var detail *BoardRoomDetail
	var loading bool
	var loadErr error
	if c := m.roomDetails[room.ID]; c != nil {
		detail = &c.detail
		loading = c.loading
		loadErr = c.err
	}
	debate := m.linkedDebateForRoom(room)
	if detail != nil && detail.Debate != nil {
		debate = detail.Debate
	}
	if debate != nil {
		m.renderRoomDebateSection(d, *debate, true)
	}

	d.section("人机异步讨论流", "r 发言 · Enter 放大")
	switch {
	case loadErr != nil:
		d.callout(toneDanger, "加载讨论流失败", loadErr.Error())
	case detail != nil && len(detail.Messages) > 0:
		m.renderRoomMessagesSection(d, detail.Messages)
	case loading:
		d.lines = append(d.lines, t.muted.Render("正在加载会议室讨论流…"))
	default:
		d.lines = append(d.lines, t.muted.Render("暂无讨论发言，按 r 发表人类异步观点（支持 @coordinator / @worker）"))
	}

	if room.ResultURI != "" {
		d.section("归档原文", "按 v 展开")
		d.text(room.ResultURI, t.fg(toneMauve))
	}

	actions := []keyAction{actEnter("会议室详情")}
	if !strings.EqualFold(room.Status, "closed") {
		actions = append(actions, act("r", "异步发言"), act("c", "关闭会议室"))
	}
	actions = append(actions, act("n", "新建会议室"))
	if findArtifactURIForRoom(room, detail, debate) != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return docView{
		title:   "会议室详情",
		heading: oneLine(firstNonEmpty(room.Topic, room.ID)),
		status:  roomStatusView(room.Status),
		actions: actions,
	}
}

func (m *BoardTUIModel) renderRoomDebateSection(d *docBuilder, db BoardDebate, compact bool) {
	t := d.t
	mode := fmt.Sprintf("异构盲评 R%d", max(1, db.Rounds))
	if !db.Blind {
		mode = fmt.Sprintf("异构辩论 R%d", max(1, db.Rounds))
	}
	d.section(mode+" · 异构立场", fmt.Sprintf("%d 位参评", len(db.Participants)))
	if len(db.Participants) == 0 {
		d.lines = append(d.lines, t.muted.Render("暂无参评者立场"))
		return
	}
	for i, p := range db.Participants {
		if i > 0 && !compact {
			d.lines = append(d.lines, "")
		}
		hm := firstNonEmpty(p.Harness, "unknown")
		if p.Model != "" {
			hm += "/" + p.Model
		}
		meta := hm
		if p.Effort != "" {
			meta += " · " + p.Effort
		}
		if p.Round > 0 {
			meta += fmt.Sprintf(" · R%d", p.Round)
		}
		if dur := formatDurationMs(p.DurationMs); dur != "" {
			meta += " · " + dur
		}
		if p.NodeID != "" {
			meta += " · @" + p.NodeID
		}
		d.row(span{p.Name + " ", t.bold}, span{meta, t.fg(toneInfo)})
		switch {
		case p.Error != "":
			d.callout(toneDanger, "参评失败", p.Error)
		case strings.TrimSpace(p.Position) != "":
			d.text(p.Position, t.text)
		default:
			d.lines = append(d.lines, t.muted.Render("等待提交独立立场…"))
		}
		if p.ArtifactURI != "" {
			d.lines = append(d.lines, t.subtle.Render("归档: "+p.ArtifactURI))
		}
	}
}

func (m *BoardTUIModel) renderRoomMessagesSection(d *docBuilder, msgs []BoardRoomMessage) {
	t := d.t
	for i, msg := range msgs {
		if i > 0 {
			d.lines = append(d.lines, "")
		}
		badge, badgeTone := authorTypeBadge(msg.AuthorType, msg.Author)
		headerSpans := []span{
			{fmt.Sprintf("#%d ", msg.Seq), t.subtle},
			{badge + " ", t.strong(badgeTone)},
			{firstNonEmpty(msg.Author, "未知"), t.bold},
		}
		if msg.Harness != "" {
			hm := msg.Harness
			if msg.Model != "" {
				hm += "/" + msg.Model
			}
			headerSpans = append(headerSpans, span{" · " + hm, t.fg(toneInfo)})
		}
		if msg.Round > 0 {
			headerSpans = append(headerSpans, span{fmt.Sprintf(" · R%d", msg.Round), t.fg(toneMauve)})
		}
		if msg.ReplyToSeq > 0 {
			headerSpans = append(headerSpans, span{fmt.Sprintf(" ↩ #%d", msg.ReplyToSeq), t.muted})
		}
		if msg.CreatedAt != "" {
			headerSpans = append(headerSpans, span{" · " + shortWhen(msg.CreatedAt, m.now()), t.subtle})
		}
		if msg.ArtifactURI != "" {
			headerSpans = append(headerSpans, span{" [📎 v 展开]", t.strong(toneWarn)})
		}
		d.row(headerSpans...)
		d.text(firstNonEmpty(msg.Body, "（空）"), t.text)
		if msg.ArtifactURI != "" {
			d.lines = append(d.lines, t.subtle.Render("  归档: "+msg.ArtifactURI))
		}
		for _, ref := range msg.Refs {
			if ref != "" && ref != msg.ArtifactURI {
				d.lines = append(d.lines, t.fg(toneInfo).Render("  引用: "+ref))
			}
		}
	}
}

// ---------- Z=+1 会议室详情悬浮卡 ----------

func (m *BoardTUIModel) openVNextRoomCard(room BoardRoom) tea.Cmd {
	m.roomGen++
	gen := m.roomGen
	detail := BoardRoomDetail{
		Room:   room,
		Debate: m.linkedDebateForRoom(room),
	}
	if c := m.roomDetails[room.ID]; c != nil && c.detail.Room.ID == room.ID {
		detail = c.detail
		if detail.Debate == nil {
			detail.Debate = m.linkedDebateForRoom(room)
		}
	}
	ly := &overlayLayer{
		kind:    layerRoom,
		tone:    toneMauve,
		subject: room,
		room: &roomViewState{
			roomID:  room.ID,
			gen:     gen,
			loading: m.cfg.Backend != nil,
			detail:  detail,
		},
	}
	m.openCard(ly)
	if m.cfg.Backend == nil {
		return nil
	}
	return cmdVNextLoadRoom(m.ctx, m.cfg.Backend, room.ID, gen)
}

func (m *BoardTUIModel) currentRoomForLayer(ly *overlayLayer) BoardRoom {
	if ly != nil && ly.room != nil && ly.room.detail.Room.ID != "" {
		return ly.room.detail.Room
	}
	if rm, ok := ly.subject.(BoardRoom); ok {
		return rm
	}
	return BoardRoom{}
}

func (m *BoardTUIModel) renderVNextRoomCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	st := ly.room
	rm := m.currentRoomForLayer(ly)
	modeLbl, modeTone := roomModeBadge(rm.Mode)
	stLbl, stTone := roomStatusBadge(rm.Status)
	_, authTone := authorTypeBadge(rm.AuthorType, rm.CreatedBy)

	hd := &docBuilder{t: t, w: w}
	msgCount := rm.MessageCount
	if st != nil && len(st.detail.Messages) > msgCount {
		msgCount = len(st.detail.Messages)
	}
	hd.lines = append(hd.lines, padOrTruncateANSI(
		t.solidPill(modeLbl, modeTone)+" "+t.pill(stLbl, stTone)+" "+
			t.fg(authTone).Render(authorInlineLabel(rm.AuthorType, rm.CreatedBy))+" "+
			t.muted.Render(fmt.Sprintf("· %d 条发言", msgCount)),
		w,
	))
	hd.text(firstNonEmpty(rm.Topic, rm.ID), t.bold)
	if rm.Summary != "" {
		hd.kv(kvPair{"结论摘要", rm.Summary})
	}
	hd.lines = append(hd.lines, t.inactiveBorder.Render(strings.Repeat("─", w)))

	bd := &docBuilder{t: t, w: w}
	var debate *BoardDebate
	if st != nil && st.detail.Debate != nil {
		debate = st.detail.Debate
	} else {
		debate = m.linkedDebateForRoom(rm)
	}
	if debate != nil {
		m.renderRoomDebateSection(bd, *debate, false)
	}

	bd.section("时间序人机异步讨论流", "按 r 人类异步发言 · 正文支持 @name")
	switch {
	case st != nil && st.err != nil:
		bd.callout(toneDanger, "加载会议室消息流失败", st.err.Error())
	case st != nil && len(st.detail.Messages) > 0:
		m.renderRoomMessagesSection(bd, st.detail.Messages)
	case st != nil && st.loading:
		bd.lines = append(bd.lines, t.muted.Render("正在加载会议室讨论流…"))
	default:
		bd.lines = append(bd.lines, t.muted.Render("暂无发言，按 r 立即发表第一条人类异步观点"))
	}

	if rm.ResultURI != "" {
		bd.section("归档原文", "按 v 展开全文")
		bd.text(rm.ResultURI, t.fg(toneInfo))
	}

	var actions []keyAction
	if !strings.EqualFold(rm.Status, "closed") {
		actions = append(actions, act("r", "异步发言"), act("c", "关闭会议室"))
	}
	actions = append(actions, act("n", "新建会议室"))
	var detailPtr *BoardRoomDetail
	if st != nil {
		detailPtr = &st.detail
	}
	if findArtifactURIForRoom(rm, detailPtr, debate) != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return m.readerCard(ly, hd.lines, bd.lines, actions)
}

func (m *BoardTUIModel) vnextRoomCardKey(ly *overlayLayer, ks string) tea.Cmd {
	rm := m.currentRoomForLayer(ly)
	switch ks {
	case "q":
		m.popLayer()
		return nil
	case "n":
		return m.openVNextNewRoomForm()
	case "r":
		if strings.EqualFold(rm.Status, "closed") {
			return m.showToast(toastWarn, "该会议室已关闭，无法继续发言")
		}
		return m.openVNextRoomReplyForm(rm)
	case "c":
		return m.triggerCloseRoom(rm)
	case "v":
		var detailPtr *BoardRoomDetail
		var debate *BoardDebate
		if ly.room != nil {
			detailPtr = &ly.room.detail
			debate = ly.room.detail.Debate
		}
		if debate == nil {
			debate = m.linkedDebateForRoom(rm)
		}
		return m.openVNextArtifact(findArtifactURIForRoom(rm, detailPtr, debate))
	}
	if delta, ok := cursorDelta(ks); ok {
		ly.scroll = max(0, ly.scroll+delta)
		return nil
	}
	cmd, _ := m.globalKey(ks)
	return cmd
}

// ---------- Z=+2 会议室表单（新建会议室 / 异步发言）与关闭 ----------

func (m *BoardTUIModel) openVNextNewRoomForm() tea.Cmd {
	if m.SelectedSwarm == "" {
		return m.needSwarm()
	}
	sid := m.SelectedSwarm
	return m.openForm(toneMauve, formState{
		title: "新建会议室",
		intro: func(d *docBuilder) {
			d.lines = append(d.lines, d.t.muted.Render("异步创建零阻塞：输入议题，Tab 切到模式后按 ←/→ 或空格切换自由讨论/盲评对抗，Enter 提交"))
		},
		fields: []formField{
			m.inputField("议题", "输入讨论议题或盲评对抗问题", "", 200),
			{kind: fieldChoice, label: "模式", options: []string{"open 自由讨论", "blind 盲评对抗"}, choice: 0},
		},
		focus:      0,
		quick:      true,
		submitText: "创建会议室",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "会议室议题不能为空"
			}
			mode := "open"
			if strings.HasPrefix(v[1], "blind") {
				mode = "blind"
			}
			m.pending("正在创建会议室…")
			return cmdVNextCreateRoom(m.ctx, m.cfg.Backend, CreateRoomRequest{
				SwarmID: sid,
				Topic:   v[0],
				Mode:    mode,
				Author:  "human",
			}), ""
		},
	})
}

func (m *BoardTUIModel) openVNextRoomReplyForm(room BoardRoom) tea.Cmd {
	if room.ID == "" {
		return m.showToast(toastInfo, "请先选中一个进行中的会议室，或按 n 新建会议室")
	}
	if strings.EqualFold(room.Status, "closed") {
		return m.showToast(toastWarn, "该会议室已关闭，无法继续发言")
	}
	return m.openForm(toneAccent, formState{
		title: "会议室异步发言",
		intro: func(d *docBuilder) {
			d.kv(kvPair{"会议室", firstNonEmpty(room.Topic, room.ID)})
			d.lines = append(d.lines, d.t.muted.Render("人类异步发言零阻塞：正文可直接写 @coordinator / @worker 轻提醒，提交后立即刷新消息流"))
		},
		fields: []formField{
			m.areaField("正文", "输入你的观点、评审意见或 @coordinator 异步提醒（支持多行）", 5),
			m.inputField("引用", "可选：逗号分隔的 artifact:// 或 mem:// 引用", "", 300),
		},
		focus:      0,
		submitText: "发表发言",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "会议室发言正文不能为空"
			}
			refs := splitCSV(strings.ReplaceAll(v[1], "，", ","))
			m.pending("正在发表会议室发言…")
			return cmdVNextPostRoomMessage(m.ctx, m.cfg.Backend, room.ID, PostRoomMessageRequest{
				Text:   v[0],
				Author: "human",
				Refs:   refs,
			}), ""
		},
	})
}

func (m *BoardTUIModel) triggerCloseRoom(room BoardRoom) tea.Cmd {
	if room.ID == "" {
		return m.showToast(toastInfo, "请先选中一个会议室")
	}
	if strings.EqualFold(room.Status, "closed") {
		return m.showToast(toastInfo, "该会议室已关闭")
	}
	m.pending("正在关闭会议室…")
	return cmdVNextCloseRoom(m.ctx, m.cfg.Backend, room.ID, "")
}

// ---------- F 论坛与记忆：双子页管理、列表、全文详情与 Z=+2 表单 ----------

func (m *BoardTUIModel) inForumThreadDetail() bool {
	return m.memorySubTab == subTabForum && m.forum.openThreadID != ""
}

func (m *BoardTUIModel) openForumOverlay(subTab int) tea.Cmd {
	m.memorySubTab = subTab
	m.lists[listForum] = listState{}
	m.lists[listMemory] = listState{}
	m.memory = memorySearch{gen: m.memory.gen + 1}
	m.forum = forumState{gen: m.forum.gen + 1, detailGen: m.forum.detailGen + 1}
	m.openCard(&overlayLayer{kind: layerMemory, tone: toneMauve})
	if m.cfg.Backend != nil {
		return cmdVNextSearchForum(m.ctx, m.cfg.Backend, m.currentMemoryProjectID(), "", m.forum.gen)
	}
	return nil
}

func (m *BoardTUIModel) switchForumMemorySubTab(ly *overlayLayer) tea.Cmd {
	m.stopFilter()
	m.forum.openThreadID = ""
	m.forum.detailErr = nil
	m.forum.detailLoad = false
	m.memorySubTab = 1 - m.memorySubTab
	ly.scroll = 0
	ly.pane = 0
	if m.memorySubTab == subTabForum && m.cfg.Backend != nil && m.forum.query == "" {
		m.forum.gen++
		return cmdVNextSearchForum(m.ctx, m.cfg.Backend, m.currentMemoryProjectID(), "", m.forum.gen)
	}
	return nil
}

func (m *BoardTUIModel) submitForumSearch(query string) tea.Cmd {
	q := strings.TrimSpace(query)
	if q == "" {
		m.forum.query = ""
		m.forum.loading = false
		m.forum.hits = nil
		m.forum.err = nil
		m.forum.gen++
		m.clampCursors()
		return nil
	}
	m.forum.query = q
	m.forum.gen++
	m.forum.loading = true
	m.forum.err = nil
	m.lists[listForum].cursor = 0
	if m.cfg.Backend == nil {
		m.forum.loading = false
		return nil
	}
	return cmdVNextSearchForum(m.ctx, m.cfg.Backend, m.currentMemoryProjectID(), q, m.forum.gen)
}

func (m *BoardTUIModel) refreshForumList() tea.Cmd {
	if m.cfg.Backend == nil {
		return nil
	}
	m.forum.gen++
	gen := m.forum.gen
	q := m.forum.query
	if q != "" {
		m.forum.loading = true
	}
	return cmdVNextSearchForum(m.ctx, m.cfg.Backend, m.currentMemoryProjectID(), q, gen)
}

func (m *BoardTUIModel) applyForumSearchResult(msg forumSearchMsg) {
	if msg.gen != m.forum.gen {
		return
	}
	m.forum.loading = false
	if msg.query == "" {
		if msg.err == nil && msg.threads != nil {
			m.Snapshot.ForumThreads = msg.threads
		}
		m.clampCursors()
		return
	}
	m.forum.hits = msg.threads
	m.forum.err = msg.err
	m.clampCursors()
}

func (m *BoardTUIModel) vnextForumItems(q string) []any {
	if m.forum.query != "" && !m.forum.loading && m.forum.err == nil && m.cfg.Backend != nil {
		return anySlice(m.forum.hits)
	}
	return pick(m.Snapshot.ForumThreads, func(th BoardForumThread) bool {
		catLbl, _ := forumCategoryBadge(th.Category)
		stLbl, _ := forumStatusBadge(th.Status)
		authLbl, _ := authorTypeBadge(th.AuthorType, th.Author)
		return matches(q, th.ID, th.Title, th.Body, th.Category, catLbl, th.Status, stLbl, th.Author, th.AuthorType, authLbl, strings.Join(th.Tags, " "))
	})
}

// vnextForumDoc 渲染「F 论坛与记忆 → 论坛帖子」双行卡片列表。
func (m *BoardTUIModel) vnextForumDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	for i, it := range items {
		th := it.(BoardForumThread)
		state := m.rowState(listForum, i)
		var line1 []span
		if stLbl, stTone := forumStatusBadge(th.Status); stLbl != "" {
			line1 = append(line1, span{stLbl + " ", t.strong(stTone)})
		}
		catLbl, catTone := forumCategoryBadge(th.Category)
		line1 = append(line1,
			span{catLbl + " ", t.strong(catTone)},
			span{oneLine(firstNonEmpty(th.Title, th.ID)), t.bold},
		)

		_, authTone := authorTypeBadge(th.AuthorType, th.Author)
		meta := fmt.Sprintf(" · %d 回复", th.ReplyCount)
		if ts := firstNonEmpty(th.UpdatedAt, th.CreatedAt); ts != "" {
			meta += " · " + shortWhen(ts, m.now())
		}
		if len(th.Tags) > 0 {
			meta += " · #" + strings.Join(th.Tags, " #")
		}
		line2 := []span{
			{authorInlineLabel(th.AuthorType, th.Author), t.fg(authTone)},
			{sanitizeSingleLine(meta), t.muted},
		}
		doc.add(i, t.renderRow(line1, w, state), t.renderRow(line2, w, state))
	}
	return doc
}

func (m *BoardTUIModel) vnextDescribeForumThread(d *docBuilder, th BoardForumThread) docView {
	t := d.t
	catLbl, catTone := forumCategoryBadge(th.Category)
	_, authTone := authorTypeBadge(th.AuthorType, th.Author)
	pills := t.solidPill(catLbl, catTone)
	if stLbl, stTone := forumStatusBadge(th.Status); stLbl != "" {
		pills = t.solidPill(stLbl, stTone) + " " + pills
	}
	d.lines = append(d.lines, padOrTruncateANSI(
		pills+" "+t.fg(authTone).Render(authorInlineLabel(th.AuthorType, th.Author))+" "+t.muted.Render(fmt.Sprintf("· %d 条回复", th.ReplyCount)),
		d.w,
	))
	d.kv(
		kvPair{"所属项目", th.ProjectID},
		kvPair{"来源蜂群", th.SwarmID},
		kvPair{"发布时间", longWhen(th.CreatedAt)},
		kvPair{"最近更新", longWhen(th.UpdatedAt)},
	)
	if len(th.Tags) > 0 {
		d.kvStyled("标签", "#"+strings.Join(th.Tags, "  #"), t.fg(toneInfo))
	}
	if th.ArtifactURI != "" {
		d.callout(toneWarn, "📎 含归档原文（按 v 展开）", th.ArtifactURI)
	}
	d.section("帖子正文", "Enter 查看全部回帖")
	gist := len(d.lines)
	d.text(firstNonEmpty(th.Body, "（空）"), t.text)
	if len(th.Refs) > 0 {
		d.section("关联引用", fmt.Sprint(len(th.Refs)))
		for _, ref := range th.Refs {
			d.text(ref, t.fg(toneInfo))
		}
	}
	actions := []keyAction{
		actEnter("看帖"),
		act("r", "异步回帖"),
		act("p", nextForumStatusActionLabel(th.Status)),
		act("n", "发新帖"),
	}
	if findArtifactURIForSubject(th) != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return docView{
		title:   "帖子预览",
		heading: oneLine(firstNonEmpty(th.Title, th.ID)),
		status:  forumStatusView(th.Status),
		gist:    gist,
		actions: actions,
	}
}

// ---------- 论坛帖子正文 + 全部异步回帖流（Z=+1 卡内下钻视图） ----------

func (m *BoardTUIModel) openVNextForumThreadDetail(ly *overlayLayer, th BoardForumThread) tea.Cmd {
	m.stopFilter()
	m.forum.openThreadID = th.ID
	m.forum.detailGen++
	gen := m.forum.detailGen
	m.forum.detailLoad = m.cfg.Backend != nil
	m.forum.detailErr = nil
	m.forum.detail = &BoardForumThreadDetail{Thread: th}
	ly.scroll = 0
	if m.cfg.Backend == nil {
		return nil
	}
	return cmdVNextLoadForumThread(m.ctx, m.cfg.Backend, th.ID, gen)
}

func (m *BoardTUIModel) reloadOpenForumThread(threadID string) tea.Cmd {
	if m.cfg.Backend == nil || threadID == "" || m.forum.openThreadID != threadID {
		return nil
	}
	m.forum.detailGen++
	gen := m.forum.detailGen
	m.forum.detailLoad = true
	m.forum.detailErr = nil
	return cmdVNextLoadForumThread(m.ctx, m.cfg.Backend, threadID, gen)
}

func (m *BoardTUIModel) closeForumThreadDetail(ly *overlayLayer) {
	m.forum.openThreadID = ""
	m.forum.detailLoad = false
	m.forum.detailErr = nil
	ly.scroll = 0
}

func (m *BoardTUIModel) applyForumThreadLoaded(msg forumThreadLoadedMsg) {
	if msg.threadID != m.forum.openThreadID || msg.gen != m.forum.detailGen {
		return
	}
	m.forum.detailLoad = false
	m.forum.detailErr = msg.err
	if msg.err == nil {
		cp := msg.detail
		m.forum.detail = &cp
	}
}

func (m *BoardTUIModel) currentOpenForumThread() (BoardForumThread, bool) {
	if m.forum.detail != nil && m.forum.detail.Thread.ID != "" {
		return m.forum.detail.Thread, true
	}
	for _, th := range m.Snapshot.ForumThreads {
		if th.ID == m.forum.openThreadID {
			return th, true
		}
	}
	return BoardForumThread{}, false
}

func (m *BoardTUIModel) renderVNextForumDetailCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	th, _ := m.currentOpenForumThread()
	catLbl, catTone := forumCategoryBadge(th.Category)
	_, authTone := authorTypeBadge(th.AuthorType, th.Author)

	pills := t.solidPill(catLbl, catTone)
	if stLbl, stTone := forumStatusBadge(th.Status); stLbl != "" {
		pills = t.solidPill(stLbl, stTone) + " " + pills
	} else {
		pills = t.pill("[开放]", toneInfo) + " " + pills
	}
	replyCount := th.ReplyCount
	if m.forum.detail != nil && len(m.forum.detail.Replies) > replyCount {
		replyCount = len(m.forum.detail.Replies)
	}

	hd := &docBuilder{t: t, w: w}
	hd.lines = append(hd.lines, padOrTruncateANSI(
		pills+" "+t.fg(authTone).Render(authorInlineLabel(th.AuthorType, th.Author))+" "+
			t.muted.Render(fmt.Sprintf("· %d 条回帖 · %s", replyCount, shortWhen(firstNonEmpty(th.UpdatedAt, th.CreatedAt), m.now()))),
		w,
	))
	hd.text(firstNonEmpty(th.Title, th.ID), t.bold)
	if len(th.Tags) > 0 {
		hd.lines = append(hd.lines, t.fg(toneInfo).Render("#"+strings.Join(th.Tags, "  #")))
	}
	hd.lines = append(hd.lines, t.inactiveBorder.Render(strings.Repeat("─", w)))

	bd := &docBuilder{t: t, w: w}
	bd.section("帖子正文", "")
	bd.text(firstNonEmpty(th.Body, "（空）"), t.text)
	if th.ArtifactURI != "" {
		bd.callout(toneWarn, "📎 溢出归档原文（按 v 展开）", th.ArtifactURI)
	}
	if len(th.Refs) > 0 {
		bd.section("关联引用", fmt.Sprint(len(th.Refs)))
		for _, ref := range th.Refs {
			bd.text(ref, t.fg(toneInfo))
		}
	}

	bd.section("全部异步回帖", fmt.Sprintf("%d 条 · 按 r 异步回帖（支持 @name 通知）", replyCount))
	switch {
	case m.forum.detailErr != nil:
		bd.callout(toneDanger, "加载回帖流失败", m.forum.detailErr.Error())
	case m.forum.detail != nil && len(m.forum.detail.Replies) > 0:
		for i, rp := range m.forum.detail.Replies {
			if i > 0 {
				bd.lines = append(bd.lines, "")
			}
			badge, badgeTone := authorTypeBadge(rp.AuthorType, rp.Author)
			rowSpans := []span{
				{fmt.Sprintf("#%d ", rp.Seq), t.subtle},
				{badge + " ", t.strong(badgeTone)},
				{firstNonEmpty(rp.Author, "未知"), t.bold},
			}
			if rp.CreatedAt != "" {
				rowSpans = append(rowSpans, span{" · " + shortWhen(rp.CreatedAt, m.now()), t.subtle})
			}
			if rp.ArtifactURI != "" {
				rowSpans = append(rowSpans, span{" [📎 v 展开]", t.strong(toneWarn)})
			}
			bd.row(rowSpans...)
			bd.text(firstNonEmpty(rp.Body, "（空）"), t.text)
			if rp.ArtifactURI != "" {
				bd.lines = append(bd.lines, t.subtle.Render("  归档: "+rp.ArtifactURI))
			}
			for _, ref := range rp.Refs {
				if ref != "" && ref != rp.ArtifactURI {
					bd.lines = append(bd.lines, t.fg(toneInfo).Render("  引用: "+ref))
				}
			}
		}
	case m.forum.detailLoad:
		bd.lines = append(bd.lines, t.muted.Render("正在加载异步回帖流…"))
	default:
		bd.lines = append(bd.lines, t.muted.Render("暂无回帖，按 r 发表第一条异步回复"))
	}

	actions := []keyAction{
		act("r", "异步回帖"),
		act("p", nextForumStatusActionLabel(th.Status)),
		act("n", "发新帖"),
	}
	if findArtifactURIForForumDetail(th, m.forum.detail) != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return m.readerCard(ly, hd.lines, bd.lines, actions)
}

func (m *BoardTUIModel) vnextForumMemoryCardKey(ly *overlayLayer, ks string) tea.Cmd {
	if m.inForumThreadDetail() {
		switch ks {
		case "q":
			m.closeForumThreadDetail(ly)
			return nil
		case "tab", "shift+tab":
			return m.switchForumMemorySubTab(ly)
		case "n":
			return m.openVNextNewForumThreadForm()
		case "r":
			if th, ok := m.currentOpenForumThread(); ok {
				return m.openVNextForumReplyForm(th)
			}
			return nil
		case "p":
			if th, ok := m.currentOpenForumThread(); ok {
				return m.triggerRotateForumStatus(th)
			}
			return nil
		case "v":
			th, _ := m.currentOpenForumThread()
			return m.openVNextArtifact(findArtifactURIForForumDetail(th, m.forum.detail))
		}
		if delta, ok := cursorDelta(ks); ok {
			ly.scroll = max(0, ly.scroll+delta)
			return nil
		}
		cmd, _ := m.globalKey(ks)
		return cmd
	}

	id := m.layerList(ly)
	switch ks {
	case "q":
		m.popLayer()
		return nil
	case "tab", "shift+tab":
		return m.switchForumMemorySubTab(ly)
	case "left", "right", "h", "l":
		if m.tier() == layoutWide {
			ly.pane = 1 - ly.pane
		}
		return nil
	case "/":
		ly.pane = 0
		return m.startFilter(id)
	case "enter":
		if m.memorySubTab == subTabForum {
			if th, ok := m.layerSubject(ly).(BoardForumThread); ok {
				return m.openVNextForumThreadDetail(ly, th)
			}
			return nil
		}
		if subject := m.layerSubject(ly); subject != nil {
			m.openDetail(subject)
		}
		return nil
	}
	if m.memorySubTab == subTabForum {
		switch ks {
		case "n":
			return m.openVNextNewForumThreadForm()
		case "r":
			if th, ok := m.layerSubject(ly).(BoardForumThread); ok {
				return m.openVNextForumReplyForm(th)
			}
			return m.showToast(toastInfo, "请先选中一条帖子，或按 n 发新帖")
		case "p":
			if th, ok := m.layerSubject(ly).(BoardForumThread); ok {
				return m.triggerRotateForumStatus(th)
			}
			return m.showToast(toastInfo, "当前没有可切换状态的帖子")
		case "v":
			return m.openVNextArtifactForSubject(m.layerSubject(ly))
		}
	} else if ks == "v" {
		return m.openVNextArtifactForSubject(m.layerSubject(ly))
	}
	if delta, ok := cursorDelta(ks); ok {
		if ly.pane == 1 {
			ly.scroll = max(0, ly.scroll+delta)
		} else {
			m.setCursor(id, m.lists[id].cursor+delta)
			ly.scroll = 0
		}
		return nil
	}
	cmd, _ := m.globalKey(ks)
	return cmd
}

// ---------- Z=+2 论坛发新帖 / 异步回帖表单与状态轮换 ----------

func (m *BoardTUIModel) openVNextNewForumThreadForm() tea.Cmd {
	pid := m.currentMemoryProjectID()
	sid := m.SelectedSwarm
	return m.openForm(toneMauve, formState{
		title: "发新帖 · 项目论坛",
		intro: func(d *docBuilder) {
			d.lines = append(d.lines, d.t.muted.Render("按项目跨蜂群持久化共享：填写标题、Tab 切分类（←/→ 或空格选择）、输入正文，Ctrl+S 提交"))
		},
		fields: []formField{
			m.inputField("标题", "一句话概括讨论、提案、ADR、踩坑或提问", "", 200),
			{
				kind:    fieldChoice,
				label:   "分类",
				options: []string{"discussion 讨论", "proposal 提案", "adr ADR", "pitfall 踩坑", "question 提问"},
				choice:  0,
			},
			m.areaField("正文", "输入帖子正文（支持多行与 @name 异步提及）", 5),
			m.inputField("标签", "可选：逗号分隔标签，如 architecture,sse", "", 160),
		},
		focus:      0,
		submitText: "发布新帖",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "帖子标题不能为空"
			}
			if v[2] == "" {
				return nil, "帖子正文不能为空"
			}
			cat := "discussion"
			if parts := strings.Fields(v[1]); len(parts) > 0 {
				cat = parts[0]
			}
			tags := splitCSV(strings.ReplaceAll(v[3], "，", ","))
			m.pending("正在发布论坛新帖…")
			return cmdVNextCreateForumThread(m.ctx, m.cfg.Backend, CreateForumThreadRequest{
				ProjectID: pid,
				SwarmID:   sid,
				Category:  cat,
				Title:     v[0],
				Body:      v[2],
				Author:    "human",
				Tags:      tags,
			}), ""
		},
	})
}

func (m *BoardTUIModel) openVNextForumReplyForm(th BoardForumThread) tea.Cmd {
	if th.ID == "" {
		return m.showToast(toastInfo, "请先选中一条帖子，或按 n 发新帖")
	}
	return m.openForm(toneAccent, formState{
		title: "论坛异步回帖",
		intro: func(d *docBuilder) {
			d.kv(kvPair{"帖子", firstNonEmpty(th.Title, th.ID)})
			d.lines = append(d.lines, d.t.muted.Render("人类异步回帖零阻塞：正文支持 @name 异步通知 Agent，提交直走论坛回帖接口"))
		},
		fields: []formField{
			m.areaField("正文", "输入异步回帖内容（支持多行与 @coordinator / @worker 轻提醒）", 5),
			m.inputField("引用", "可选：逗号分隔的 artifact:// 或 mem:// 引用", "", 300),
		},
		focus:      0,
		submitText: "发表回帖",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "回帖正文不能为空"
			}
			refs := splitCSV(strings.ReplaceAll(v[1], "，", ","))
			m.pending("正在发表论坛回帖…")
			return cmdVNextPostForumReply(m.ctx, m.cfg.Backend, th.ID, PostForumReplyRequest{
				Text:   v[0],
				Author: "human",
				Refs:   refs,
			}), ""
		},
	})
}

func (m *BoardTUIModel) triggerRotateForumStatus(th BoardForumThread) tea.Cmd {
	if th.ID == "" {
		return m.showToast(toastInfo, "当前没有可切换状态的帖子")
	}
	next := nextForumThreadStatus(th.Status)
	m.pending("正在更新帖子状态为 " + forumStatusLabel(next) + "…")
	return cmdVNextUpdateForumStatus(m.ctx, m.cfg.Backend, th.ID, next)
}

// ---------- Artifact URI 定位辅助（会议室 & 论坛） ----------

func findArtifactURIForRoom(room BoardRoom, detail *BoardRoomDetail, debate *BoardDebate) string {
	firstArtifact := func(refs ...string) string {
		for _, r := range refs {
			if strings.HasPrefix(strings.TrimSpace(r), "artifact://") {
				return strings.TrimSpace(r)
			}
		}
		return ""
	}
	if uri := firstArtifact(room.ResultURI); uri != "" {
		return uri
	}
	if detail != nil {
		if uri := firstArtifact(detail.Room.ResultURI); uri != "" {
			return uri
		}
		for i := len(detail.Messages) - 1; i >= 0; i-- {
			if uri := firstArtifact(detail.Messages[i].ArtifactURI); uri != "" {
				return uri
			}
			if uri := firstArtifact(detail.Messages[i].Refs...); uri != "" {
				return uri
			}
		}
		if detail.Debate != nil {
			if uri := findArtifactURIForSubject(*detail.Debate); uri != "" {
				return uri
			}
		}
	}
	if debate != nil {
		return findArtifactURIForSubject(*debate)
	}
	return ""
}

func findArtifactURIForForumDetail(th BoardForumThread, detail *BoardForumThreadDetail) string {
	firstArtifact := func(refs ...string) string {
		for _, r := range refs {
			if strings.HasPrefix(strings.TrimSpace(r), "artifact://") {
				return strings.TrimSpace(r)
			}
		}
		return ""
	}
	if uri := firstArtifact(th.ArtifactURI); uri != "" {
		return uri
	}
	if uri := firstArtifact(th.Refs...); uri != "" {
		return uri
	}
	if detail != nil {
		if uri := firstArtifact(detail.Thread.ArtifactURI); uri != "" {
			return uri
		}
		if uri := firstArtifact(detail.Thread.Refs...); uri != "" {
			return uri
		}
		for i := len(detail.Replies) - 1; i >= 0; i-- {
			if uri := firstArtifact(detail.Replies[i].ArtifactURI); uri != "" {
				return uri
			}
			if uri := firstArtifact(detail.Replies[i].Refs...); uri != "" {
				return uri
			}
		}
	}
	return ""
}
