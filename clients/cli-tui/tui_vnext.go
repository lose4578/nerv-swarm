package clitui

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// 本文件实现 nerv-board 玻璃观察窗专属视图与浮层：
// 100% 复用 Z 轴悬浮层引擎（tui_layers.go）与透明主题（tui_theme.go），
// 承接 Context 画像、裁决与交付、异构盲评、项目活记忆、Unified Diff、Artifact 原文与主对话交互。

// ---------- 异步加载状态与消息 ----------

type artifactViewState struct {
	gen     uint64
	uri     string
	loading bool
	content BoardArtifactContent
	err     error
}

type diffViewState struct {
	gen       uint64
	swarmID   string
	agentName string
	branch    string
	loading   bool
	patch     BoardWorktreePatch
	err       error
}

type artifactLoadedMsg struct {
	gen     uint64
	uri     string
	content BoardArtifactContent
	err     error
}

type diffLoadedMsg struct {
	gen       uint64
	swarmID   string
	agentName string
	patch     BoardWorktreePatch
	err       error
}

type memorySearchMsg struct {
	gen     uint64
	entries []BoardMemoryEntry
	err     error
}

func cmdVNextLoadArtifact(parent context.Context, backend BoardBackend, uri string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return artifactLoadedMsg{gen: gen, uri: uri, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		content, err := backend.GetArtifact(ctx, uri)
		return artifactLoadedMsg{gen: gen, uri: uri, content: content, err: err}
	}
}

func cmdVNextLoadDiff(parent context.Context, backend BoardBackend, swarmID, agentName, file string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return diffLoadedMsg{gen: gen, swarmID: swarmID, agentName: agentName, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		patch, err := backend.GetWorktreeDiff(ctx, swarmID, agentName, file)
		return diffLoadedMsg{gen: gen, swarmID: swarmID, agentName: agentName, patch: patch, err: err}
	}
}

func cmdVNextSearchMemory(parent context.Context, backend BoardBackend, projectID, query string, gen uint64) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return memorySearchMsg{gen: gen, err: fmt.Errorf("未连接到 nerv-swarm 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		entries, err := backend.SearchMemory(ctx, projectID, query, vnextDefaultMemoryLimit)
		return memorySearchMsg{gen: gen, entries: entries, err: err}
	}
}

func cmdVNextSendChat(parent context.Context, backend BoardBackend, swarmID, text string, refs []string, resolveEscalationIDs ...string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		msg, head, err := backend.SendChat(ctx, swarmID, text, refs, resolveEscalationIDs...)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("发送主对话失败: %v", err)}
		}
		seq := msg.Seq
		if seq == 0 && head > 0 {
			seq = uint64(head)
		}
		toastMsg := fmt.Sprintf("已发送到主对话 #%d（已自动 @coordinator）", seq)
		if len(resolveEscalationIDs) > 0 {
			toastMsg = fmt.Sprintf("已发送到主对话 #%d（已 @coordinator 并消解对应升级项）", seq)
		}
		return actionDoneMsg{
			ok:         true,
			refresh:    true,
			selectList: tabBoard,
			selectKey:  fmt.Sprintf("msg:%d", seq),
			message:    toastMsg,
		}
	}
}

func cmdVNextResolveEscalation(parent context.Context, backend BoardBackend, swarmID, escID string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		res, err := backend.ResolveEscalation(ctx, swarmID, escID)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("标记升级项已处理失败: %v", err)}
		}
		msg := fmt.Sprintf("已标记升级项 %s 为已处理", escID)
		if res.ResolvedCount == 0 {
			msg = fmt.Sprintf("升级项 %s 已处于已处理状态", escID)
		}
		return actionDoneMsg{
			ok:      true,
			refresh: true,
			message: msg,
		}
	}
}

func (m *BoardTUIModel) triggerResolveEscalation(esc BoardArbiterEscalation) tea.Cmd {
	if esc.Resolved {
		return m.showToast(toastInfo, "该升级项已处于已处理状态")
	}
	sid := firstNonEmpty(esc.SwarmID, m.SelectedSwarm)
	if sid == "" || strings.TrimSpace(esc.ID) == "" {
		return m.showToast(toastWarn, "无法确定目标升级项标识")
	}
	m.pending("正在标记升级项已处理…")
	return cmdVNextResolveEscalation(m.ctx, m.cfg.Backend, sid, esc.ID)
}

func cmdVNextStartSwarm(parent context.Context, backend BoardBackend, workDir, title string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		sw, err := backend.StartSwarm(ctx, workDir, title)
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("发起蜂群失败: %v", err)}
		}
		return actionDoneMsg{
			ok:      true,
			refresh: true,
			openKey: swarmKey(sw.SwarmID),
			message: fmt.Sprintf("已发起蜂群 %s", swarmLabel(sw)),
		}
	}
}

func cmdVNextStopSwarm(parent context.Context, backend BoardBackend, swarmID string) tea.Cmd {
	return func() tea.Msg {
		if backend == nil {
			return actionDoneMsg{message: "未连接到 nerv-swarm 服务端"}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		if err := backend.StopSwarm(ctx, swarmID); err != nil {
			return actionDoneMsg{message: fmt.Sprintf("停止蜂群失败: %v", err)}
		}
		return actionDoneMsg{
			ok:      true,
			refresh: true,
			message: fmt.Sprintf("已停止蜂群 %s", swarmID),
		}
	}
}

// ---------- 状态与标签辅助 ----------

func healthBadgeTone(badge string) uiTone {
	switch strings.ToUpper(strings.TrimSpace(badge)) {
	case "FRESH":
		return toneOK
	case "WARM":
		return toneInfo
	case "AGING":
		return toneWarn
	case "STALE":
		return toneDanger
	default:
		return toneNeutral
	}
}

func debateStatusView(status string) statusView {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "running":
		return statusView{tuiIconRunning, "进行中", toneInfo}
	case "done":
		return statusView{tuiIconDone, "已完成", toneOK}
	case "failed":
		return statusView{tuiIconDead, "失败", toneDanger}
	case "timed_out":
		return statusView{tuiIconBlocked, "已超时", toneWarn}
	default:
		return statusView{tuiIconIdle, firstNonEmpty(status, "未知"), toneNeutral}
	}
}

func arbiterDecisionView(decision string) statusView {
	switch strings.ToLower(strings.TrimSpace(decision)) {
	case "continue":
		return statusView{tuiIconDone, "放行", toneOK}
	case "nudge":
		return statusView{tuiIconWaiting, "轻推", toneInfo}
	case "replace_with_ground_truth":
		return statusView{tuiIconSwarm, "真相换血", toneWarn}
	case "escalate_human":
		return statusView{tuiIconBlocked, "升级人工", toneDanger}
	default:
		return statusView{tuiIconIdle, firstNonEmpty(decision, "裁决"), toneNeutral}
	}
}

func forkModeLabel(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "native_session":
		return "原生会话分叉 (native_session)"
	case "ground_truth_handoff":
		return "真相包换血交接 (ground_truth_handoff)"
	default:
		return mode
	}
}

func formatDurationMs(ms int64) string {
	if ms <= 0 {
		return ""
	}
	if ms < 1000 {
		return fmt.Sprintf("%dms", ms)
	}
	return fmt.Sprintf("%.1fs", float64(ms)/1000.0)
}

func formatWorktreeDiffShort(diff *BoardWorktreeDiff) string {
	if diff == nil {
		return ""
	}
	dirty := ""
	if diff.Dirty {
		dirty = "*"
	}
	return fmt.Sprintf("+%d/-%d · %df%s", diff.Insertions, diff.Deletions, diff.ChangedFiles, dirty)
}

func agentHasWorktree(ag BoardAgentItem) bool {
	return ag.WorktreeDiff != nil || strings.TrimSpace(ag.WorktreeBranch) != "" || strings.EqualFold(ag.Workspace, "worktree")
}

// formatFootprintCell 在 1 成员列表中渲染 Context 健康列；FillRatio/CompactCount 为 nil 时绝不伪造 0%。
func formatFootprintCell(fp *BoardContextFootprint, t tuiTheme) span {
	if fp == nil {
		return span{"-", t.subtle}
	}
	badge := strings.ToUpper(strings.TrimSpace(fp.Badge))
	if badge == "" {
		badge = "FRESH"
	}
	var tail string
	if fp.FillRatio != nil {
		pct := clampInt(int(math.Round(*fp.FillRatio*100)), 0, 100)
		tail = progressBar(uint32(pct), 100, 4) + fmt.Sprintf(" %d%%", pct)
		if fp.CompactCount != nil && *fp.CompactCount > 0 {
			tail += fmt.Sprintf(" C%d", *fp.CompactCount)
		}
	} else {
		tail = fmt.Sprintf("t%d", fp.AgeTurns)
		if fp.CompactCount != nil {
			tail += fmt.Sprintf(" C%d", *fp.CompactCount)
		}
	}
	return span{badge + " " + tail, t.strong(healthBadgeTone(badge))}
}

// ---------- vNext 列表数据源 ----------

func (m *BoardTUIModel) vnextUnresolvedEscalations() []BoardArbiterEscalation {
	out := make([]BoardArbiterEscalation, 0, len(m.Snapshot.Escalations))
	for _, e := range m.Snapshot.Escalations {
		if !e.Resolved {
			out = append(out, e)
		}
	}
	slices.SortStableFunc(out, func(a, b BoardArbiterEscalation) int {
		aMine := a.SwarmID == m.SelectedSwarm
		bMine := b.SwarmID == m.SelectedSwarm
		if aMine != bMine {
			if aMine {
				return -1
			}
			return 1
		}
		return strings.Compare(b.CreatedAt, a.CreatedAt)
	})
	return out
}

func (m *BoardTUIModel) vnextPendingEscalationCount() int {
	local := len(m.vnextUnresolvedEscalations())
	if m.Snapshot.Summary.PendingEscalations > local {
		return m.Snapshot.Summary.PendingEscalations
	}
	return local
}

func (m *BoardTUIModel) vnextDeliveries() []BoardDeliveryItem {
	var out []BoardDeliveryItem
	for _, ag := range m.swarmAgents() {
		if agentHasWorktree(ag) {
			out = append(out, BoardDeliveryItem{Agent: ag})
		}
	}
	return out
}

func (m *BoardTUIModel) vnextInboxItems(q string) []any {
	if !m.swarmDataReady() {
		return nil
	}
	escs := pick(m.vnextUnresolvedEscalations(), func(e BoardArbiterEscalation) bool {
		return matches(q, e.ID, e.TargetAgent, e.EscalatedTo, e.Question, e.Reason, e.SliceID)
	})
	delivs := pick(m.vnextDeliveries(), func(d BoardDeliveryItem) bool {
		return matches(q, d.Agent.Name, d.Agent.WorktreeBranch, d.Agent.WorkDir, d.Agent.Harness, d.Agent.Model)
	})
	recs := pick(m.Snapshot.ArbiterRecords, func(r BoardArbiterRecord) bool {
		return matches(q, r.ID, r.TargetAgent, r.ArbiterName, r.ArbiterHarness, r.TriggerLayer, r.TriggerKind, r.TriggerReason, r.Decision, arbiterDecisionView(r.Decision).label, r.Reason, r.ReplacementAgent, r.ReplacementBranch)
	})
	return slices.Concat(escs, delivs, recs)
}

func (m *BoardTUIModel) vnextDebateItems(q string) []any {
	if !m.swarmDataReady() {
		return nil
	}
	return pick(m.Snapshot.Debates, func(db BoardDebate) bool {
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
}

func (m *BoardTUIModel) vnextMemoryItems(q string) []any {
	entries := m.Snapshot.MemoryEntries
	if m.memory.query != "" {
		entries = m.memory.hits
	}
	return pick(entries, func(e BoardMemoryEntry) bool {
		return matches(q, e.URI, e.ID, e.Author, e.SwarmID, e.Note, strings.Join(e.SourceRefs, " "))
	})
}

func (m *BoardTUIModel) currentMemoryProjectID() string {
	if p, ok := m.currentProject(); ok && p.ProjectID != "" {
		return p.ProjectID
	}
	for _, sw := range m.Snapshot.Swarms {
		if sw.SwarmID == m.SelectedSwarm && sw.ProjectID != "" {
			return sw.ProjectID
		}
	}
	if len(m.Snapshot.Projects) > 0 {
		return m.Snapshot.Projects[0].ProjectID
	}
	return vnextProjectIDForWorkDir(m.cfg.Cwd)
}

// ---------- vNext Z=0 四视图列表渲染 ----------

// vnextAgentsDoc 渲染 vNext 模式「1 成员」表格：状态、层级/换血名称、Context 健康、角色、模型、节点、交付/异常。
func (m *BoardTUIModel) vnextAgentsDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		ag := it.(BoardAgentItem)
		st := agentStatusView(ag.State)

		display := ag.Name
		if ag.Depth > 0 {
			display = strings.Repeat("  ", min(ag.Depth, 4)) + "↳ " + display
		}
		if ag.ForkFrom != "" {
			display += " ↶ " + ag.ForkFrom
		}

		health := formatFootprintCell(ag.Footprint, t)

		last := span{firstNonEmpty(ag.WorktreeBranch, pathTail(ag.WorkDir, 18)), t.subtle}
		switch {
		case ag.Footprint != nil && ag.Footprint.ErrorStreak > 0:
			txt := fmt.Sprintf("%s连错×%d", tuiIconBlocked, ag.Footprint.ErrorStreak)
			if diffTxt := formatWorktreeDiffShort(ag.WorktreeDiff); diffTxt != "" {
				txt += " · " + diffTxt
			}
			last = span{txt, t.strong(toneDanger)}
		case ag.WorktreeDiff != nil:
			tn := toneInfo
			if ag.WorktreeDiff.Dirty {
				tn = toneWarn
			}
			txt := formatWorktreeDiffShort(ag.WorktreeDiff)
			if strings.EqualFold(ag.State, "stopped") {
				txt += " · ↺可复活"
			}
			last = span{txt, t.fg(tn)}
		case strings.EqualFold(ag.State, "stopped"):
			last = span{"↺ 可复活", t.fg(toneInfo)}
		}

		rows[i] = []span{
			{st.String(), t.strong(st.tone)},
			{display, t.bold},
			health,
			{labelOf(roleLabels, ag.Role), t.muted},
			{harnessModel(ag), t.muted},
			{ag.NodeID, t.subtle},
			last,
		}
	}
	return m.tableDoc(tabAgents, []column{
		{"状态", 6, 6, 0},
		{"名称", 12, 28, 1},
		{"Context 健康", 17, 22, 2},
		{"角色", 6, 8, 5},
		{"模型", 10, 22, 4},
		{"节点", 6, 16, 6},
		{"交付 / 异常", 14, 34, 3},
	}, rows, -1, w)
}

// vnextBoardDoc 渲染 vNext 模式「2 聊天」消息流：支持明文 dm:<peer>、超 4KB 溢出与活记忆胶囊。
func (m *BoardTUIModel) vnextBoardDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	fromW := clampInt(w/6, 8, 16)
	for i, it := range items {
		msg := it.(BoardMessageItem)
		from := m.displayName(msg.From)
		spans := []span{
			cell(fmt.Sprintf("#%d", msg.Seq), 4, t.subtle),
			cell(shortWhen(msg.CreatedAt, m.now()), 5, t.subtle),
			cell(from, fromW, t.speaker(from)),
		}
		if strings.HasPrefix(msg.Channel, "dm:") {
			spans = append(spans, span{"[" + m.channelLabel(msg.Channel) + "] ", t.fg(toneInfo)})
		}
		body := oneLine(firstNonEmpty(msg.Body, msg.Summary, msg.Title))
		if tag, label, tn := messageTag(msg); tag != "" {
			spans = append(spans, span{"[" + label + "] ", t.strong(tn)})
			if j := indexTag(body, tag); j >= 0 {
				body = strings.TrimSpace(body[:j] + strings.TrimLeft(body[j+len(tag):], " "))
			}
		}
		if msg.SpilledURI != "" {
			spans = append(spans, span{"[📎 溢出 · v 展开] ", t.strong(toneWarn)})
		}
		if msg.MemoryNote != "" {
			spans = append(spans, span{"[★ 活记忆] ", t.strong(toneMauve)})
		}
		if len(msg.Mentions) > 0 && !strings.Contains(body, "@") {
			spans = append(spans, span{m.mentionList(msg.Mentions) + " ", t.strong(toneAccent)})
		}
		doc.add(i, t.renderRow(append(spans, t.mentionSpans(body, t.text)...), w, m.rowState(tabBoard, i)))
	}
	return doc
}

// vnextInboxDoc 渲染 vNext 模式「3 裁决与交付」三段式视图：
// 顶部红框未解决人工升级项（非空才显）+ 中段 Worktree 交付分支 + 下段 Fresh Arbiter 裁决时间线。
func (m *BoardTUIModel) vnextInboxDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}

	var escEnd, delivEnd int
	for escEnd < len(items) {
		if _, ok := items[escEnd].(BoardArbiterEscalation); !ok {
			break
		}
		escEnd++
	}
	delivEnd = escEnd
	for delivEnd < len(items) {
		if _, ok := items[delivEnd].(BoardDeliveryItem); !ok {
			break
		}
		delivEnd++
	}

	if escEnd > 0 {
		border := t.fg(toneDanger)
		doc.note(buildBorderLine("╭", "─", "╮", fmt.Sprintf("%s %d 项待人工介入 · Enter 回复主控 · r 标记已处理", tuiIconBlocked, escEnd), "", w-2, border, t.tones[toneDanger].solid, t.muted))
		for i, it := range items[:escEnd] {
			esc := it.(BoardArbiterEscalation)
			spans := []span{
				cell("[升级]", 6, t.strong(toneDanger)),
				cell(firstNonEmpty(esc.TargetAgent, "主控"), clampInt(w/6, 8, 16), t.bold),
				cell(shortWhen(esc.CreatedAt, m.now()), 5, t.subtle),
				{oneLine(esc.Question), t.text},
			}
			row := t.renderRow(spans, w-2, m.rowState(tabVerdicts, i))
			doc.add(i, border.Render("│")+row+border.Render("│"))
		}
		doc.note(border.Render("╰" + strings.Repeat("─", w-2) + "╯"))
	}

	if delivCount := delivEnd - escEnd; delivCount > 0 {
		doc.note(t.sectionLine("Worktree 交付分支", fmt.Sprintf("%d 个 · 按 d 看 Diff", delivCount), toneInfo, w))
		for i, it := range items[escEnd:delivEnd] {
			deliv := it.(BoardDeliveryItem)
			ag := deliv.Agent
			diffText, diffSt := "无改动", t.subtle
			if ag.WorktreeDiff != nil {
				diffText = formatWorktreeDiffShort(ag.WorktreeDiff)
				if ag.WorktreeDiff.Dirty {
					diffSt = t.strong(toneWarn)
				} else {
					diffSt = t.fg(toneOK)
				}
			}
			branch := firstNonEmpty(ag.WorktreeBranch, pathTail(ag.WorkDir, 24))
			spans := []span{
				{"  ", t.text},
				cell(ag.Name, clampInt(w/5, 10, 18), t.bold),
				cell(diffText, 18, diffSt),
				{branch, t.muted},
			}
			doc.add(escEnd+i, t.renderRow(spans, w, m.rowState(tabVerdicts, escEnd+i)))
		}
	}

	if recCount := len(items) - delivEnd; recCount > 0 {
		doc.note(t.sectionLine("Fresh Arbiter 裁决时间线", fmt.Sprintf("%d 条 · Enter 看快照", recCount), toneMauve, w))
		for i, it := range items[delivEnd:] {
			rec := it.(BoardArbiterRecord)
			dv := arbiterDecisionView(rec.Decision)
			trig := strings.Trim(strings.Join([]string{rec.TriggerLayer, rec.TriggerKind}, "/"), "/")
			if trig == "" {
				trig = "-"
			}
			spans := []span{
				{"  ", t.text},
				cell(dv.String(), 11, t.strong(dv.tone)),
				cell(firstNonEmpty(rec.TargetAgent, "-"), clampInt(w/6, 8, 16), t.bold),
				cell(trig, 14, t.muted),
				cell(shortWhen(rec.CreatedAt, m.now()), 5, t.subtle),
			}
			if rec.SnapshotArtifact != "" {
				spans = append(spans, span{"[快照] ", t.fg(toneInfo)})
			}
			spans = append(spans, span{oneLine(firstNonEmpty(rec.Reason, rec.TriggerReason, rec.Error)), t.text})
			doc.add(delivEnd+i, t.renderRow(spans, w, m.rowState(tabVerdicts, delivEnd+i)))
		}
	}
	return doc
}

// vnextDebatesDoc 渲染「4 盲评辩论」只读表格。
func (m *BoardTUIModel) vnextDebatesDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		db := it.(BoardDebate)
		st := debateStatusView(db.Status)
		mode, modeTone := fmt.Sprintf("开放 R%d", max(1, db.Rounds)), toneInfo
		if db.Blind {
			mode, modeTone = fmt.Sprintf("盲评 R%d", max(1, db.Rounds)), toneMauve
		}
		done := 0
		for _, p := range db.Participants {
			if p.Position != "" || p.SubmittedAt != "" || p.Error != "" {
				done++
			}
		}
		progress := fmt.Sprintf("%d/%d", done, len(db.Participants))
		created := ""
		if db.CreatedAt != "" {
			created = shortWhen(db.CreatedAt, m.now())
		}
		rows[i] = []span{
			{st.String(), t.strong(st.tone)},
			{oneLine(firstNonEmpty(db.Topic, db.ID)), t.bold},
			{mode, t.fg(modeTone)},
			{progress, t.muted},
			{created, t.subtle},
		}
	}
	return m.tableDoc(tabRooms, []column{
		{"状态", 8, 8, 0},
		{"议题", 16, 56, 1},
		{"模式", 9, 12, 3},
		{"参评进度", 8, 10, 2},
		{"时间", 5, 5, 4},
	}, rows, -1, w)
}

// vnextMemoryDoc 渲染「F 项目活记忆」双栏列表。
func (m *BoardTUIModel) vnextMemoryDoc(items []any, w int) *listDoc {
	t, doc := m.theme, &listDoc{}
	for i, it := range items {
		e := it.(BoardMemoryEntry)
		state := m.rowState(listMemory, i)
		uri := firstNonEmpty(e.URI, "mem://"+e.ID)
		meta := firstNonEmpty(e.Author, "未知作者")
		if e.SwarmID != "" {
			meta += " · " + shortSwarmID(e.SwarmID)
		}
		if e.CreatedAt != "" {
			meta += " · " + shortWhen(e.CreatedAt, m.now())
		}
		if len(e.SourceRefs) > 0 {
			meta += fmt.Sprintf(" · 溯源 %d", len(e.SourceRefs))
		}
		doc.add(i,
			t.renderRow([]span{{oneLine(e.Note), t.bold}}, w, state),
			t.renderRow([]span{{truncateDisplayWidth(uri, 24) + " · ", t.fg(toneMauve)}, {sanitizeSingleLine(meta), t.muted}}, w, state),
		)
	}
	return doc
}

// vnextNodesDoc 渲染 vNext 算力池「节点能力矩阵」。
func (m *BoardTUIModel) vnextNodesDoc(items []any, w int) (*listDoc, string) {
	t := m.theme
	rows := make([][]span, len(items))
	for i, it := range items {
		nd := it.(BoardNodeItem)
		st := nodeStatusView(nd)
		kind := "远端"
		if nd.Local {
			kind = "本机"
		}
		load := fmt.Sprintf("%d", nd.ActiveAgents)
		if nd.MaxAgents > 0 {
			load = fmt.Sprintf("%d/%d", nd.ActiveAgents, nd.MaxAgents)
		}
		capsSummary := formatVNextHarnessCapsInline(nd)
		swarms := map[string]bool{}
		for _, ag := range m.Snapshot.Agents {
			if ag.NodeID == nd.NodeID {
				swarms[ag.SwarmID] = true
			}
		}
		rows[i] = []span{
			{st.String(), t.strong(st.tone)},
			{nd.NodeID, t.bold},
			{kind, t.fg(toneInfo)},
			{load, t.text},
			{strings.Trim(nd.OS+"/"+nd.Arch, "/"), t.muted},
			{capsSummary, t.fg(toneMauve)},
			{fmt.Sprint(len(swarms)), t.text},
		}
	}
	return m.tableDoc(listNodes, []column{
		{"状态", 6, 6, 0},
		{"节点", 8, 20, 1},
		{"位置", 4, 6, 4},
		{"负载", 5, 8, 3},
		{"系统/架构", 9, 14, 5},
		{"实测 Harness 能力", 14, 50, 2},
		{"蜂群", 4, 4, 6},
	}, rows, -1, w)
}

func formatVNextHarnessCapsInline(nd BoardNodeItem) string {
	if len(nd.HarnessCaps) == 0 {
		return strings.Join(nd.Harnesses, " ")
	}
	var parts []string
	for _, h := range nd.HarnessCaps {
		if !h.Available {
			continue
		}
		var flags []string
		if h.NativeFork {
			flags = append(flags, "fork")
		}
		if h.NativeSteer {
			flags = append(flags, "steer")
		}
		if len(flags) > 0 {
			parts = append(parts, fmt.Sprintf("%s[%s]", h.Name, strings.Join(flags, "·")))
		} else {
			parts = append(parts, h.Name)
		}
	}
	return strings.Join(parts, " ")
}

// ---------- vNext Inspector 对象详情 ----------

func (m *BoardTUIModel) vnextDescribeProject(d *docBuilder, p BoardProjectItem) docView {
	d.kv(
		kvPair{"蜂群", fmt.Sprintf("活跃 %d · 已结束 %d", p.ActiveSwarms, p.ArchivedSwarms)},
		kvPair{"在线成员", fmt.Sprint(p.LiveAgents)},
		kvPair{"论坛与记忆", fmt.Sprintf("帖子 %d · 活记忆 %d（按 F 打开）", p.ForumCount, p.MemoryCount)},
	)
	if p.PendingEscalations > 0 {
		d.kvStyled("待介入", fmt.Sprintf("%d 项", p.PendingEscalations), d.t.strong(toneDanger))
	}
	d.section("工作目录", "")
	if len(p.RepoPaths) == 0 {
		d.lines = append(d.lines, d.t.muted.Render("未关联工作目录"))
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
	d.kv(kvPair{"项目 ID", p.ProjectID})

	status := statusView{tuiIconIdle, "无活跃蜂群", toneNeutral}
	switch {
	case p.PendingEscalations > 0:
		status = statusView{tuiIconBlocked, "待介入", toneDanger}
	case p.ActiveSwarms > 0:
		status = statusView{tuiIconRunning, "进行中", toneOK}
	}
	return docView{
		title:   "项目详情",
		heading: p.Name,
		status:  status,
		actions: []keyAction{act("N", "发起新蜂群"), act("M", "全局总览"), act("F", "论坛与记忆")},
	}
}

func (m *BoardTUIModel) vnextDescribeSwarm(d *docBuilder, sw BoardSwarmItem) docView {
	d.kvStyled("蜂群 ID", sw.SwarmID, d.t.strong(toneAccent))
	d.kv(
		kvPair{"目标", sw.Title},
		kvPair{"项目", firstNonEmpty(sw.ProjectName, sw.ProjectID)},
		kvPair{"工作目录", sw.WorkDir},
		kvPair{"成员", fmt.Sprintf("运行 %d · 待命 %d", sw.WorkingAgents, sw.WaitingAgents)},
	)
	if sw.Head > 0 {
		d.kv(kvPair{"消息游标", fmt.Sprintf("#%d", sw.Head)})
	}
	if sw.PendingEscalations > 0 {
		d.kvStyled("待介入", fmt.Sprintf("%d 项（按 I 查看）", sw.PendingEscalations), d.t.strong(toneDanger))
	}
	if sw.CWDMatched {
		d.kv(kvPair{"目录匹配", "当前工作目录"})
	}
	renderUsageSection(d, "用量与耗时", sw.Usage)
	if agents := m.agentsWhere(func(ag BoardAgentItem) bool { return ag.SwarmID == sw.SwarmID }); len(agents) > 0 {
		d.section("成员", fmt.Sprint(len(agents)))
		m.agentRoster(d, agents, func(ag BoardAgentItem) string { return firstNonEmpty(ag.NodeID, "local") })
	}
	ended := swarmEnded(sw, m.Snapshot.Agents)
	v := docView{title: "蜂群详情", heading: swarmLabel(sw), status: swarmStatusView(sw, ended)}
	if sw.SwarmID != m.SelectedSwarm {
		v.actions = []keyAction{actEnter("进入蜂群"), act("N", "发起新蜂群"), act("M", "全局总览")}
		return v
	}
	v.actions = []keyAction{act("m", "主对话")}
	if m.ActiveTab == tabAgents {
		v.actions = append(v.actions, act("g", "协作星图"))
	}
	v.more = []keyAction{act("X", "停止蜂群")}
	return v
}

// vnextDescribeAgent 渲染 vNext 成员详情：突出 Context 画像、亲和与交付、分叉血缘与关联 Arbiter 裁决记录。
func (m *BoardTUIModel) vnextDescribeAgent(d *docBuilder, ag BoardAgentItem, fullPaths bool) docView {
	t := d.t
	fp := ag.Footprint

	if fp != nil {
		badge := strings.ToUpper(strings.TrimSpace(fp.Badge))
		if badge == "" {
			badge = "FRESH"
		}
		summary := fmt.Sprintf("回合龄 %d · 连错 %d", fp.AgeTurns, fp.ErrorStreak)
		if fp.LastProgressAt != "" {
			summary += " · 最近推进 " + relAge(fp.LastProgressAt, m.now())
		}
		d.lines = append(d.lines, padOrTruncateANSI(t.solidPill(badge, healthBadgeTone(badge))+" "+t.muted.Render(summary), d.w))

		if fp.ErrorStreak > 0 || badge == "STALE" {
			title := fmt.Sprintf("%s 异常信号 · 连错 %d 次", tuiIconBlocked, fp.ErrorStreak)
			if badge == "STALE" && fp.ErrorStreak == 0 {
				title = tuiIconBlocked + " 上下文已进入 STALE 状态"
			}
			d.callout(toneDanger, title, firstNonEmpty(fp.LastErrorFingerprint, "等待 Fresh Arbiter 评估或自动换血"))
		}
	}
	renderStoppedAgentCallout(d, ag)

	d.section("Context 画像", "")
	if fp == nil {
		d.lines = append(d.lines, t.muted.Render("暂无旁路 Context 画像数据"))
	} else {
		if fp.FillRatio != nil {
			pct := clampInt(int(math.Round(*fp.FillRatio*100)), 0, 100)
			barTone := toneOK
			switch {
			case pct >= 80:
				barTone = toneDanger
			case pct >= 60:
				barTone = toneWarn
			}
			d.kvStyled("填充率", progressBar(uint32(pct), 100, 10)+fmt.Sprintf(" %d%%", pct), t.fg(barTone))
		} else {
			d.kvStyled("填充率", "驱动未上报", t.muted)
		}
		if fp.CompactCount != nil {
			d.kv(kvPair{"压缩次数", fmt.Sprintf("%d 次", *fp.CompactCount)})
		} else {
			d.kvStyled("压缩次数", "未知", t.muted)
		}
		d.kv(kvPair{"回合龄", fmt.Sprintf("%d 轮", fp.AgeTurns)})
		if fp.ErrorStreak > 0 {
			d.kvStyled("连续报错", fmt.Sprintf("%d 次", fp.ErrorStreak), t.strong(toneDanger))
		} else {
			d.kv(kvPair{"连续报错", "0 次"})
		}
		if fp.LastErrorFingerprint != "" {
			d.kvStyled("报错指纹", fp.LastErrorFingerprint, t.fg(toneWarn))
		}
		if fp.LastProgressAt != "" {
			d.kv(kvPair{"最近推进", relAge(fp.LastProgressAt, m.now()) + " · " + longWhen(fp.LastProgressAt)})
		}
	}

	d.section("亲和与交付", "")
	if fp != nil {
		d.kv(kvPair{"职责范围", fp.OwnedScope})
		if len(fp.ActiveChannels) > 0 {
			d.kv(kvPair{"活跃频道", strings.Join(fp.ActiveChannels, "、")})
		}
	}
	d.kv(
		kvPair{"工作区", firstNonEmpty(ag.Workspace, "inherit")},
		kvPair{"工作目录", ag.WorkDir},
		kvPair{"交付分支", ag.WorktreeBranch},
	)
	if ag.WorktreeDiff != nil {
		dirtyNote := "工作区干净"
		st := t.fg(toneOK)
		if ag.WorktreeDiff.Dirty {
			dirtyNote = "含未提交改动"
			st = t.fg(toneWarn)
		}
		d.kvStyled("代码变更", fmt.Sprintf("+%d / -%d · %d 个文件（%s）", ag.WorktreeDiff.Insertions, ag.WorktreeDiff.Deletions, ag.WorktreeDiff.ChangedFiles, dirtyNote), st)
	} else if ag.WorktreeDiffError != "" {
		d.kvStyled("变更读取", ag.WorktreeDiffError, t.fg(toneWarn))
	}
	if ag.ForkFrom != "" {
		forkText := "源自 " + ag.ForkFrom
		if ag.ForkMode != "" {
			forkText += " · " + forkModeLabel(ag.ForkMode)
		}
		d.kvStyled("分叉血缘", forkText, t.fg(toneInfo))
	}
	depthDesc := fmt.Sprintf("Depth %d", ag.Depth)
	if ag.ParentName != "" {
		depthDesc += " · 上级 " + ag.ParentName
	}
	d.kv(kvPair{"层级", depthDesc})

	renderUsageSection(d, "用量与耗时", ag.Usage)

	if fp != nil && len(fp.TouchedPaths) > 0 {
		d.section("触达路径", fmt.Sprintf("%d 个", len(fp.TouchedPaths)))
		limit := len(fp.TouchedPaths)
		if !fullPaths && limit > 5 {
			limit = 5
		}
		for _, p := range fp.TouchedPaths[:limit] {
			d.lines = append(d.lines, " "+t.text.Render(pathTail(sanitizeSingleLine(p), d.w-2)))
		}
		if more := len(fp.TouchedPaths) - limit; more > 0 {
			d.lines = append(d.lines, t.muted.Render(fmt.Sprintf(" …另有 %d 个路径，按 Enter 查看全量", more)))
		}
	}

	// 关联 Arbiter 裁决记录（替代旧 AgentActivityService RPC）
	var linked []BoardArbiterRecord
	for _, rec := range m.Snapshot.ArbiterRecords {
		if rec.TargetAgent == ag.Name || rec.ReplacementAgent == ag.Name {
			linked = append(linked, rec)
		}
	}
	if len(linked) > 0 {
		d.section("关联 Arbiter 裁决", fmt.Sprintf("%d 条", len(linked)))
		for _, rec := range linked[:min(5, len(linked))] {
			dv := arbiterDecisionView(rec.Decision)
			d.row(
				cell(shortWhen(rec.CreatedAt, m.now()), 5, t.subtle),
				span{dv.String() + " ", t.strong(dv.tone)},
				span{oneLine(firstNonEmpty(rec.Reason, rec.TriggerReason)), t.text},
			)
		}
	}

	d.section("运行信息", "")
	d.kv(
		kvPair{"角色", labelOf(roleLabels, ag.Role)},
		kvPair{"模型", harnessModel(ag)},
		kvPair{"思考强度", ag.Effort},
		kvPair{"节点", firstNonEmpty(ag.NodeID, "local")},
		kvPair{"会话 ID", ag.SessionID},
		kvPair{"Holder", ag.HolderUDS},
		kvPair{"成员 ID", ag.AgentID},
	)
	if ag.Brief != "" {
		d.section("任务简报", "")
		d.text(ag.Brief, t.muted)
	}

	actions := []keyAction{actEnter("放大")}
	if agentHasWorktree(ag) {
		actions = append(actions, act("d", "交付Diff"))
	}
	return docView{
		title:   "成员画像",
		heading: ag.Name,
		status:  agentStatusView(ag.State),
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeMessage(d *docBuilder, msg BoardMessageItem) docView {
	from := m.displayName(msg.From)
	d.kvStyled("发送者", from, d.t.speaker(from))
	d.kv(
		kvPair{"频道", m.channelLabel(channelName(msg.Channel))},
		kvPair{"时间", longWhen(msg.CreatedAt)},
	)
	if len(msg.Mentions) > 0 {
		d.kvStyled("提到", m.mentionList(msg.Mentions), d.t.strong(toneAccent))
	}
	if msg.SpilledURI != "" {
		d.callout(toneWarn, "📎 正文超过 4KB 已自动溢出归档", msg.SpilledURI+"（按 v 展开完整原文）")
	}
	if msg.MemoryNote != "" {
		d.callout(toneMauve, "★ 已沉淀为项目活记忆", msg.MemoryNote)
	}
	d.section(firstNonEmpty(msg.Title, "正文"), "")
	gist := len(d.lines)
	d.text(firstNonEmpty(msg.Body, msg.Summary, "（空）"), d.t.text)

	refs := collectUniqueStrings(msg.SpilledURI, msg.RefURIs, msg.Links)
	if len(refs) > 0 {
		d.section("关联引用", fmt.Sprint(len(refs)))
		for _, u := range refs {
			d.text(u, d.t.fg(toneInfo))
		}
	}

	status := statusView{tuiIconSwarm, labelOf(intentLabels, msg.Intent), toneNeutral}
	if _, label, tn := messageTag(msg); label != "" {
		status = statusView{tuiIconSwarm, label, tn}
	}
	actions := []keyAction{act("m", "主对话"), actEnter("看全文")}
	if findArtifactURIForSubject(msg) != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return docView{
		title:   "消息详情",
		heading: fmt.Sprintf("#%d · %s", msg.Seq, from),
		status:  status,
		gist:    gist,
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeEscalation(d *docBuilder, esc BoardArbiterEscalation) docView {
	d.text(esc.Question, d.t.bold)
	if esc.Reason != "" {
		d.callout(toneWarn, "裁判升级原因", esc.Reason)
	}
	d.section("上下文", "")
	d.kv(
		kvPair{"涉及成员", firstNonEmpty(esc.TargetAgent, "未知")},
		kvPair{"所属蜂群", esc.SwarmID},
		kvPair{"上报目标", firstNonEmpty(esc.EscalatedTo, "human")},
		kvPair{"切片 ID", esc.SliceID},
		kvPair{"时间", longWhen(esc.CreatedAt)},
		kvPair{"处理时间", longWhen(esc.ResolvedAt)},
	)
	if len(esc.ArtifactRefs) > 0 {
		d.section("现场证据引用", fmt.Sprint(len(esc.ArtifactRefs)))
		for _, ref := range esc.ArtifactRefs {
			d.text(ref, d.t.fg(toneInfo))
		}
	}
	status := statusView{tuiIconBlocked, "需拍板", toneDanger}
	var actions []keyAction
	if esc.Resolved {
		status = statusView{tuiIconDone, "已处理", toneOK}
	} else {
		actions = append(actions, actEnter("回复主控"), act("r", "标记已处理"))
	}
	if findArtifactURIForSubject(esc) != "" {
		actions = append(actions, act("v", "展开引用"))
	}
	return docView{
		title:   "待人工介入",
		heading: firstNonEmpty(esc.TargetAgent, esc.ID),
		status:  status,
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeDelivery(d *docBuilder, deliv BoardDeliveryItem) docView {
	ag := deliv.Agent
	d.kv(
		kvPair{"成员", ag.Name},
		kvPair{"交付分支", firstNonEmpty(ag.WorktreeBranch, "未命名分支")},
		kvPair{"工作树", ag.WorkDir},
		kvPair{"模型", harnessModel(ag)},
		kvPair{"节点", firstNonEmpty(ag.NodeID, "local")},
	)
	if ag.WorktreeDiff != nil {
		dirty := "工作区干净"
		tn := toneOK
		if ag.WorktreeDiff.Dirty {
			dirty = "含未提交改动"
			tn = toneWarn
		}
		d.section("变更统计", "")
		d.kvStyled("文件数", fmt.Sprintf("%d 个文件", ag.WorktreeDiff.ChangedFiles), d.t.bold)
		d.kvStyled("增删行", fmt.Sprintf("+%d / -%d", ag.WorktreeDiff.Insertions, ag.WorktreeDiff.Deletions), d.t.fg(toneInfo))
		d.kvStyled("干净度", dirty, d.t.strong(tn))
	}
	if ag.WorktreeDiff != nil && len(ag.WorktreeDiff.Files) > 0 {
		d.section("变更文件", fmt.Sprint(len(ag.WorktreeDiff.Files)))
		for _, p := range ag.WorktreeDiff.Files[:min(8, len(ag.WorktreeDiff.Files))] {
			d.text(p, d.t.text)
		}
	} else if ag.Footprint != nil && len(ag.Footprint.TouchedPaths) > 0 {
		d.section("触达文件", fmt.Sprint(len(ag.Footprint.TouchedPaths)))
		for _, p := range ag.Footprint.TouchedPaths[:min(8, len(ag.Footprint.TouchedPaths))] {
			d.text(p, d.t.text)
		}
	}
	return docView{
		title:   "Worktree 交付",
		heading: ag.Name + " · " + firstNonEmpty(ag.WorktreeBranch, "worktree"),
		status:  agentStatusView(ag.State),
		actions: []keyAction{act("d", "交付Diff")},
	}
}

func (m *BoardTUIModel) vnextDescribeArbiterRecord(d *docBuilder, rec BoardArbiterRecord) docView {
	dv := arbiterDecisionView(rec.Decision)
	if rec.Reason != "" {
		d.callout(dv.tone, dv.String()+" · 裁决依据", rec.Reason)
	}
	if rec.Error != "" {
		d.callout(toneDanger, "执行异常", rec.Error)
	}
	d.section("触发与执行", "")
	d.kv(
		kvPair{"目标成员", rec.TargetAgent},
		kvPair{"触发层级", rec.TriggerLayer},
		kvPair{"触发信号", rec.TriggerKind},
		kvPair{"触发详情", rec.TriggerReason},
		kvPair{"裁判", firstNonEmpty(rec.ArbiterName, rec.ArbiterHarness)},
		kvPair{"裁判驱动", rec.ArbiterHarness},
		kvPair{"裁决耗时", formatDurationMs(rec.DurationMs)},
		kvPair{"换血基线", rec.ReplaceBase},
		kvPair{"新成员", rec.ReplacementAgent},
		kvPair{"新分支", rec.ReplacementBranch},
		kvPair{"升级对象", rec.EscalatedTo},
		kvPair{"时间", longWhen(rec.CreatedAt)},
	)
	if rec.SnapshotCommit != "" || rec.SnapshotArtifact != "" {
		d.section("现场快照", "")
		d.kv(
			kvPair{"快照提交", rec.SnapshotCommit},
			kvPair{"快照归档", rec.SnapshotArtifact},
		)
	}
	actions := []keyAction{actEnter("放大")}
	if rec.SnapshotArtifact != "" {
		actions = append(actions, act("v", "展开原文"))
	}
	return docView{
		title:   "Arbiter 裁决",
		heading: firstNonEmpty(rec.TargetAgent, rec.ID),
		status:  dv,
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeDebate(d *docBuilder, db BoardDebate) docView {
	t := d.t
	mode, modeTone := fmt.Sprintf("开放辩论 · %d 轮", max(1, db.Rounds)), toneInfo
	if db.Blind {
		mode, modeTone = fmt.Sprintf("异构盲评 · %d 轮", max(1, db.Rounds)), toneMauve
	}
	d.kvStyled("模式", mode, t.strong(modeTone))
	d.kv(
		kvPair{"频道", m.channelLabel(channelName(db.Channel))},
		kvPair{"发起时间", longWhen(db.CreatedAt)},
		kvPair{"完成时间", longWhen(db.CompletedAt)},
	)
	if db.Summary != "" {
		d.section("合议结论", "")
		d.text(db.Summary, t.text)
	}
	d.section("异构参评者", fmt.Sprintf("%d 位 · Enter 展开对比大卡", len(db.Participants)))
	for _, p := range db.Participants {
		hm := p.Harness
		if p.Model != "" {
			hm += "/" + p.Model
		}
		stateTxt, st := "等待中", t.subtle
		switch {
		case p.Error != "":
			stateTxt, st = "失败: "+oneLine(p.Error), t.fg(toneDanger)
		case p.Position != "" || p.SubmittedAt != "":
			stateTxt = "已提交"
			if dur := formatDurationMs(p.DurationMs); dur != "" {
				stateTxt += " (" + dur + ")"
			}
			st = t.fg(toneOK)
		}
		d.row(cell(p.Name, 14, t.bold), cell(firstNonEmpty(hm, "-"), 18, t.fg(toneInfo)), span{stateTxt, st})
	}
	if len(db.ContextRefs) > 0 {
		d.section("上下文引用", fmt.Sprint(len(db.ContextRefs)))
		for _, ref := range db.ContextRefs {
			d.text(ref, t.fg(toneInfo))
		}
	}
	if db.ResultURI != "" {
		d.section("归档原文", "")
		d.text(db.ResultURI, t.fg(toneMauve))
	}
	actions := []keyAction{actEnter("对比大卡")}
	if findArtifactURIForSubject(db) != "" {
		actions = append(actions, act("v", "归档原文"))
	}
	return docView{
		title:   "盲评辩论",
		heading: oneLine(firstNonEmpty(db.Topic, db.ID)),
		status:  debateStatusView(db.Status),
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeMemory(d *docBuilder, e BoardMemoryEntry) docView {
	d.kvStyled("记忆 URI", firstNonEmpty(e.URI, "mem://"+e.ID), d.t.fg(toneMauve))
	d.kv(
		kvPair{"作者", firstNonEmpty(e.Author, "未知")},
		kvPair{"来源蜂群", e.SwarmID},
		kvPair{"项目 ID", e.ProjectID},
		kvPair{"沉淀时间", longWhen(e.CreatedAt)},
	)
	d.section("活记忆内容", "")
	gist := len(d.lines)
	d.text(firstNonEmpty(e.Note, "（空）"), d.t.text)
	if len(e.SourceRefs) > 0 {
		d.section("溯源引用", fmt.Sprint(len(e.SourceRefs)))
		for _, ref := range e.SourceRefs {
			d.text(ref, d.t.fg(toneInfo))
		}
	}
	actions := []keyAction{actEnter("读全文")}
	if findArtifactURIForSubject(e) != "" {
		actions = append(actions, act("v", "展开引用"))
	}
	return docView{
		title:   "项目活记忆",
		heading: oneLine(firstNonEmpty(e.Note, e.URI, e.ID)),
		status:  statusView{tuiIconSwarm, "活记忆", toneMauve},
		gist:    gist,
		actions: actions,
	}
}

func (m *BoardTUIModel) vnextDescribeNode(d *docBuilder, nd BoardNodeItem) docView {
	t := d.t
	pos := "远端算力节点"
	if nd.Local {
		pos = "本机控制节点"
	}
	load := fmt.Sprintf("%d 活跃", nd.ActiveAgents)
	if nd.MaxAgents > 0 {
		load = fmt.Sprintf("%d / %d", nd.ActiveAgents, nd.MaxAgents)
	}
	seen := ""
	if nd.HeartbeatAt != "" {
		seen = relAge(nd.HeartbeatAt, m.now()) + " · " + longWhen(nd.HeartbeatAt)
	}
	d.kv(
		kvPair{"节点 ID", nd.NodeID},
		kvPair{"名称", nd.Hostname},
		kvPair{"节点位置", pos},
		kvPair{"成员负载", load},
		kvPair{"系统", strings.Trim(nd.OS+"/"+nd.Arch, "/")},
		kvPair{"最近活跃", seen},
	)

	d.section("实测 Harness 能力", fmt.Sprintf("%d 项", len(nd.HarnessCaps)))
	if len(nd.HarnessCaps) == 0 {
		d.lines = append(d.lines, t.muted.Render("暂未上报 Harness 能力矩阵"))
	}
	for _, h := range nd.HarnessCaps {
		icon, st := tuiIconIdle, t.subtle
		if h.Available {
			icon, st = tuiIconRunning, t.strong(toneOK)
		}
		var flags []string
		if h.NativeFork {
			flags = append(flags, "NativeFork")
		}
		if h.NativeSteer {
			flags = append(flags, "NativeSteer")
		}
		detail := strings.Join(flags, " · ")
		if h.Version != "" {
			if detail != "" {
				detail = h.Version + " · " + detail
			} else {
				detail = h.Version
			}
		}
		d.row(cell(icon+" "+h.Name, 16, st), span{detail, t.muted})
	}

	agents := m.agentsWhere(func(ag BoardAgentItem) bool { return ag.NodeID == nd.NodeID })
	d.section("运行中的成员", fmt.Sprint(len(agents)))
	if len(agents) == 0 {
		d.lines = append(d.lines, t.muted.Render("这个节点上还没有成员"))
	}
	m.agentRoster(d, agents, func(ag BoardAgentItem) string { return shortSwarmID(ag.SwarmID) })
	return docView{title: "算力节点详情", heading: nd.NodeID, status: nodeStatusView(nd), actions: []keyAction{actEnter("放大")}}
}

func (m *BoardTUIModel) vnextDescribeHub(d *docBuilder) docView {
	s := m.Snapshot.Summary
	stream := "定时轮询"
	switch {
	case m.Snapshot.Demo:
		stream = "离线演示模式"
	case m.streamLive:
		stream = "双路 SSE LIVE"
	}
	d.kv(
		kvPair{"控制节点", firstNonEmpty(m.Snapshot.NodeID, "local")},
		kvPair{"算力节点", fmt.Sprintf("%d 在线 / %d 总计", s.NodesOnline, s.NodesTotal)},
		kvPair{"项目", fmt.Sprint(len(m.Snapshot.Projects))},
		kvPair{"蜂群", fmt.Sprint(s.SwarmsTotal)},
		kvPair{"成员", fmt.Sprintf("运行 %d · 待命 %d", s.WorkingAgents, s.WaitingAgents)},
		kvPair{"待介入", fmt.Sprint(m.vnextPendingEscalationCount())},
		kvPair{"实时通道", stream},
	)
	renderUsageSection(d, "全集群用量", m.clusterUsageSummary())
	return docView{title: "nerv-swarm 算力池", heading: firstNonEmpty(m.Snapshot.NodeID, "local"), status: statusView{tuiIconSwarm, "观察窗", toneAccent}}
}

// ---------- Z=+1 异构盲评对比大卡 / Artifact 阅读浮层 / Unified Diff 着色浮层 ----------

func (m *BoardTUIModel) openVNextDebateCard(db BoardDebate) {
	m.openCard(&overlayLayer{kind: layerDebate, tone: toneMauve, subject: db})
}

func (m *BoardTUIModel) renderVNextDebateCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	db := ly.subject.(BoardDebate)
	st := debateStatusView(db.Status)

	mode, modeTone := fmt.Sprintf("开放辩论 R%d", max(1, db.Rounds)), toneInfo
	if db.Blind {
		mode, modeTone = fmt.Sprintf("异构盲评 R%d", max(1, db.Rounds)), toneMauve
	}
	hd := &docBuilder{t: t, w: w}
	hd.lines = append(hd.lines, padOrTruncateANSI(t.pill(mode, modeTone)+" "+t.pill(st.String(), st.tone)+" "+t.muted.Render(fmt.Sprintf("%d 位异构参评者", len(db.Participants))), w))
	hd.text(db.Topic, t.bold)
	if db.Summary != "" {
		hd.kv(kvPair{"合议结论", db.Summary})
	}
	if len(db.ContextRefs) > 0 {
		hd.kv(kvPair{"上下文", strings.Join(db.ContextRefs, " · ")})
	}
	hd.lines = append(hd.lines, t.inactiveBorder.Render(strings.Repeat("─", w)))

	bd := &docBuilder{t: t, w: w}
	if len(db.Participants) == 0 {
		bd.lines = append(bd.lines, t.muted.Render("暂无参评者记录"))
	}
	for i, p := range db.Participants {
		if i > 0 {
			bd.lines = append(bd.lines, "")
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
		bd.section(p.Name, meta)
		switch {
		case p.Error != "":
			bd.callout(toneDanger, "参评失败", p.Error)
		case strings.TrimSpace(p.Position) != "":
			bd.text(p.Position, t.text)
		default:
			bd.lines = append(bd.lines, t.muted.Render("等待该参评者提交独立立场…"))
		}
		if p.ArtifactURI != "" {
			bd.lines = append(bd.lines, t.subtle.Render("归档: "+p.ArtifactURI))
		}
	}
	if db.ResultURI != "" {
		bd.section("完整合议归档", "按 v 展开原文")
		bd.text(db.ResultURI, t.fg(toneInfo))
	}

	var actions []keyAction
	if findArtifactURIForSubject(db) != "" {
		actions = append(actions, act("v", "归档原文"))
	}
	actions = append(actions, act("r", "刷新"))
	return m.readerCard(ly, hd.lines, bd.lines, actions)
}

func (m *BoardTUIModel) openVNextArtifact(uri string) tea.Cmd {
	uri = strings.TrimSpace(uri)
	if uri == "" {
		return m.showToast(toastInfo, "当前条目没有可展开的 artifact:// 归档")
	}
	m.artifactGen++
	gen := m.artifactGen
	m.pushLayer(&overlayLayer{
		kind:     layerArtifact,
		tone:     toneInfo,
		artifact: &artifactViewState{gen: gen, uri: uri, loading: true},
	})
	return cmdVNextLoadArtifact(m.ctx, m.cfg.Backend, uri, gen)
}

func (m *BoardTUIModel) openVNextArtifactForSubject(subject any) tea.Cmd {
	if rm, ok := subject.(BoardRoom); ok {
		var detailPtr *BoardRoomDetail
		var debate *BoardDebate
		if c := m.roomDetails[rm.ID]; c != nil {
			detailPtr = &c.detail
			debate = c.detail.Debate
		}
		if debate == nil {
			debate = m.linkedDebateForRoom(rm)
		}
		return m.openVNextArtifact(findArtifactURIForRoom(rm, detailPtr, debate))
	}
	uri := findArtifactURIForSubject(subject)
	if uri == "" {
		return m.showToast(toastInfo, "当前对象没有关联的 artifact:// 原文")
	}
	return m.openVNextArtifact(uri)
}

func (m *BoardTUIModel) renderVNextArtifactCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	st := ly.artifact
	hd := &docBuilder{t: t, w: w}
	meta := st.uri
	if st.content.Filename != "" {
		meta = st.content.Filename + " · " + meta
	}
	if st.content.Size > 0 {
		meta += fmt.Sprintf(" · %d B", st.content.Size)
	}
	if st.content.Truncated {
		meta += " · 已截断"
	}
	hd.lines = append(hd.lines, t.strong(toneInfo).Render(truncateDisplayWidth(sanitizeSingleLine(meta), w)))
	hd.lines = append(hd.lines, t.inactiveBorder.Render(strings.Repeat("─", w)))

	bd := &docBuilder{t: t, w: w}
	switch {
	case st.loading:
		bd.lines = append(bd.lines, t.muted.Render("正在拉取 Artifact 原文…"))
	case st.err != nil:
		bd.callout(toneDanger, "读取 Artifact 失败", st.err.Error())
	case st.content.Binary:
		bd.callout(toneWarn, "二进制归档对象", fmt.Sprintf("类型 %s · 大小 %d 字节（终端不直接渲染二进制字节流）", firstNonEmpty(st.content.ContentType, "application/octet-stream"), st.content.Size))
	case strings.TrimSpace(st.content.Body) == "":
		bd.lines = append(bd.lines, t.muted.Render("（原文为空）"))
	default:
		for _, rawLine := range strings.Split(strings.ReplaceAll(st.content.Body, "\r\n", "\n"), "\n") {
			if rawLine == "" {
				bd.lines = append(bd.lines, "")
				continue
			}
			for _, wrapped := range wrapDisplayWidth(rawLine, w) {
				bd.lines = append(bd.lines, t.text.Render(wrapped))
			}
		}
	}
	return m.readerCard(ly, hd.lines, bd.lines, nil)
}

func (m *BoardTUIModel) openVNextDiffForSubject(subject any) tea.Cmd {
	switch s := subject.(type) {
	case BoardDeliveryItem:
		return m.openVNextDiff(s.Agent)
	case BoardAgentItem:
		return m.openVNextDiff(s)
	default:
		return m.showToast(toastInfo, "请先选中一个成员或 Worktree 交付分支")
	}
}

func (m *BoardTUIModel) openVNextDiff(ag BoardAgentItem) tea.Cmd {
	sid := firstNonEmpty(ag.SwarmID, m.SelectedSwarm)
	if sid == "" || ag.Name == "" {
		return m.showToast(toastWarn, "无法确定目标蜂群与成员名")
	}
	m.diffGen++
	gen := m.diffGen
	m.pushLayer(&overlayLayer{
		kind: layerDiff,
		tone: toneInfo,
		diff: &diffViewState{
			gen:       gen,
			swarmID:   sid,
			agentName: ag.Name,
			branch:    ag.WorktreeBranch,
			loading:   true,
		},
	})
	return cmdVNextLoadDiff(m.ctx, m.cfg.Backend, sid, ag.Name, "", gen)
}

func (m *BoardTUIModel) renderVNextDiffCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	st := ly.diff

	var pills []string
	pills = append(pills, t.solidPill(st.agentName, toneAccent))
	if st.branch != "" {
		pills = append(pills, t.pill(st.branch, toneInfo))
	}
	if st.patch.BaseCommit != "" {
		shortBase := st.patch.BaseCommit
		if len(shortBase) > 8 {
			shortBase = shortBase[:8]
		}
		pills = append(pills, t.pill("base "+shortBase, toneNeutral))
	}
	if !st.loading && st.err == nil {
		if st.patch.Dirty {
			pills = append(pills, t.pill("含未提交改动", toneWarn))
		} else {
			pills = append(pills, t.pill("工作区干净", toneOK))
		}
		if st.patch.Truncated {
			pills = append(pills, t.pill("补丁已截断", toneDanger))
		}
	}
	head := []string{
		padOrTruncateANSI(strings.Join(pills, " "), w),
		t.inactiveBorder.Render(strings.Repeat("─", w)),
	}

	var body []string
	switch {
	case st.loading:
		body = append(body, t.muted.Render("正在读取 Worktree Unified Diff…"))
	case st.err != nil:
		bd := &docBuilder{t: t, w: w}
		bd.callout(toneDanger, "读取 Unified Diff 失败", st.err.Error())
		body = bd.lines
	case strings.TrimSpace(st.patch.Patch) == "":
		body = append(body, t.muted.Render("当前工作树相对基线没有代码改动"))
	default:
		for _, rawLine := range strings.Split(strings.ReplaceAll(st.patch.Patch, "\r\n", "\n"), "\n") {
			style := diffLineStyle(t, rawLine)
			if rawLine == "" {
				body = append(body, "")
				continue
			}
			for _, wrapped := range wrapDisplayWidth(rawLine, w) {
				body = append(body, style.Render(wrapped))
			}
		}
	}
	return m.readerCard(ly, head, body, nil)
}

func diffLineStyle(t tuiTheme, line string) lipgloss.Style {
	switch {
	case strings.HasPrefix(line, "diff --git "), strings.HasPrefix(line, "index "):
		return t.strong(toneAccent)
	case strings.HasPrefix(line, "+++ "), strings.HasPrefix(line, "--- "):
		return t.strong(toneInfo)
	case strings.HasPrefix(line, "@@ "):
		return t.strong(toneMauve)
	case strings.HasPrefix(line, "+"):
		return t.fg(toneOK)
	case strings.HasPrefix(line, "-"):
		return t.fg(toneDanger)
	default:
		return t.text
	}
}

// ---------- Z=+1 极简人工升级队列（I 键，无 TCB 48B 签字框） ----------

func (m *BoardTUIModel) renderVNextInboxCard(ly *overlayLayer) string {
	t, w := m.theme, ly.rect.w-4
	items := m.items(listEscalations)
	if len(items) == 0 {
		h := ly.rect.h - 4
		return m.readerCard(ly, nil, m.guideCard(w, h, "当前没有待人工介入事项", "蜂群正在自主推进，只有裁判判定需要你拍板时才会出现在这里", "按 Esc 回到工作台继续观察"), nil)
	}
	cursor := clampInt(m.lists[listEscalations].cursor, 0, len(items)-1)
	esc := items[cursor].(BoardArbiterEscalation)
	v := m.describe(esc, w)
	progress := t.strong(toneDanger).Render("待人工介入") + t.muted.Render(fmt.Sprintf(" · 第 %d / %d 项", cursor+1, len(items)))
	if len(items) > 1 {
		prev, next := t.pill("← 上一项", toneNeutral), t.pill("下一项 →", toneNeutral)
		prevW, nextW := visibleDisplayWidth(prev), visibleDisplayWidth(next)
		progress = spread(progress, prev+" "+next, w)
		right := ly.rect.x + 2 + w
		ly.keys = append(ly.keys,
			keyHit{uiRect{right - nextW - 1 - prevW, ly.rect.y + 1, prevW, 1}, "left"},
			keyHit{uiRect{right - nextW, ly.rect.y + 1, nextW, 1}, "right"})
	}
	head := []string{progress, m.headingLine(v, w), t.inactiveBorder.Render(strings.Repeat("─", w))}
	return m.readerCard(ly, head, v.lines, v.actions)
}

func (m *BoardTUIModel) vnextInboxKey(ly *overlayLayer, ks string) tea.Cmd {
	esc, hasEsc := m.listSubject(listEscalations).(BoardArbiterEscalation)
	step := 0
	switch ks {
	case "q":
		m.popLayer()
		return nil
	case "left", "up", "h", "k":
		step = -1
	case "right", "down", "l", "j":
		step = 1
	case "enter":
		if !hasEsc {
			return nil
		}
		return m.openVNextEscalationReplyForm(esc)
	case "r":
		if !hasEsc {
			return nil
		}
		return m.triggerResolveEscalation(esc)
	case "v":
		if !hasEsc {
			return nil
		}
		return m.openVNextArtifactForSubject(esc)
	default:
		if delta, ok := cursorDelta(ks); ok {
			ly.scroll = max(0, ly.scroll+delta)
			return nil
		}
		cmd, _ := m.globalKey(ks)
		return cmd
	}
	if n := len(m.items(listEscalations)); n > 0 {
		m.setCursor(listEscalations, (m.lists[listEscalations].cursor+step+n)%n)
		ly.scroll = 0
	}
	return nil
}

// ---------- vNext 极简表单（主对话 / 升级回复 / 2 字段建群 / 停止蜂群） ----------

func (m *BoardTUIModel) openVNextChatForm(swarmID, introNote, resolveEscID string) tea.Cmd {
	sid := firstNonEmpty(strings.TrimSpace(swarmID), m.SelectedSwarm)
	if sid == "" {
		return m.needSwarm()
	}
	escID := strings.TrimSpace(resolveEscID)
	return m.openForm(toneAccent, formState{
		title: "主对话 · 发送给主控",
		intro: func(d *docBuilder) {
			if introNote != "" {
				d.callout(toneWarn, "正在答复待介入升级", introNote)
			}
			if escID != "" {
				d.lines = append(d.lines, d.t.muted.Render("唯一人类主对话入口：发送后服务端自动 @coordinator，并定向消解该升级项"))
			} else {
				d.lines = append(d.lines, d.t.muted.Render("唯一人类主对话入口：发送后服务端自动 @coordinator（不误清其他待介入升级）"))
			}
		},
		fields: []formField{
			m.areaField("正文", "输入指令或回复内容（支持多行）", 5),
			m.inputField("引用", "可选：逗号分隔的 artifact:// 或 mem:// 引用", "", 300),
		},
		focus:      0,
		submitText: "发送主对话",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "主对话正文不能为空"
			}
			refs := splitCSV(strings.ReplaceAll(v[1], "，", ","))
			m.pending("正在发送到主对话…")
			if escID != "" {
				return cmdVNextSendChat(m.ctx, m.cfg.Backend, sid, v[0], refs, escID), ""
			}
			return cmdVNextSendChat(m.ctx, m.cfg.Backend, sid, v[0], refs), ""
		},
	})
}

func (m *BoardTUIModel) openVNextEscalationReplyForm(esc BoardArbiterEscalation) tea.Cmd {
	sid := firstNonEmpty(esc.SwarmID, m.SelectedSwarm)
	note := esc.Question
	if esc.TargetAgent != "" {
		note = "[" + esc.TargetAgent + "] " + note
	}
	return m.openVNextChatForm(sid, note, esc.ID)
}

func (m *BoardTUIModel) openVNextNewSwarmForm() tea.Cmd {
	defaultDir := m.cfg.Cwd
	if p, ok := m.currentProject(); ok && len(p.RepoPaths) > 0 && p.RepoPaths[0] != "" {
		defaultDir = p.RepoPaths[0]
	}
	return m.openForm(toneAccent, formState{
		title: "发起新蜂群",
		intro: func(d *docBuilder) {
			d.text("按工作目录自动归入对应项目并共享项目活记忆；标题留空也可直接启动。", d.t.muted)
		},
		fields: []formField{
			m.inputField("工作目录", "代码仓库或工作目录路径", defaultDir, 400),
			m.inputField("目标标题", "可选：一句话描述本次任务目标", "", 200),
		},
		focus:      1,
		quick:      true,
		submitText: "发起蜂群",
		submit: func(v []string) (tea.Cmd, string) {
			if v[0] == "" {
				return nil, "工作目录不能为空"
			}
			m.pending("正在发起新蜂群…")
			return cmdVNextStartSwarm(m.ctx, m.cfg.Backend, v[0], v[1]), ""
		},
	})
}

func (m *BoardTUIModel) openVNextStopSwarmConfirm(swarmID string) tea.Cmd {
	sid := firstNonEmpty(strings.TrimSpace(swarmID), m.SelectedSwarm)
	if sid == "" {
		return m.needSwarm()
	}
	return m.openForm(toneDanger, formState{
		title: "停止整个蜂群",
		intro: func(d *docBuilder) {
			d.kv(kvPair{"蜂群", sid})
			d.callout(toneDanger, tuiIconBlocked+" 将停止本蜂群全部运行中成员", "已提交的交付分支与活记忆会完整保留。")
		},
		fields:     []formField{m.inputField("确认", "输入 stop 或 "+sid, "", 64)},
		submitText: "停止蜂群",
		submit: func(v []string) (tea.Cmd, string) {
			if !strings.EqualFold(v[0], "stop") && v[0] != sid {
				return nil, "确认未通过：请输入 stop 或 " + sid
			}
			m.pending("正在停止蜂群 " + sid + "…")
			return cmdVNextStopSwarm(m.ctx, m.cfg.Backend, sid), ""
		},
	})
}

// ---------- vNext 操作菜单与帮助 ----------

func (m *BoardTUIModel) vnextCommonCommands() []command {
	subject := m.currentSubject()
	if subject == nil {
		return nil
	}
	v := m.describe(subject, 40)
	var out []command
	add := func(a keyAction, run func() tea.Cmd) {
		text, ok := commandText[a.label]
		if !ok {
			text = [2]string{a.label, a.label}
		}
		if !slices.ContainsFunc(out, func(c command) bool { return c.title == text[0] }) {
			out = append(out, command{title: text[0], desc: text[1], hint: a.hint, run: run})
		}
	}
	for _, a := range slices.Concat(v.actions, v.more) {
		key := a.key
		add(a, func() tea.Cmd { return m.handleKey(key) })
	}
	if m.SelectedSwarm != "" && len(out) < 3 {
		add(act("m", "主对话"), func() tea.Cmd { return m.openVNextChatForm(m.SelectedSwarm, "", "") })
	}
	return out[:min(6, len(out))]
}

func (m *BoardTUIModel) vnextGlobalCommands() []command {
	press := func(key string) func() tea.Cmd { return func() tea.Cmd { return m.handleKey(key) } }
	return []command{
		{"发起新蜂群", "指定工作目录与可选目标，启动一组自治成员", "N", func() tea.Cmd { return m.openVNextNewSwarmForm() }},
		{"发主对话消息", "直发当前蜂群 @coordinator（不误清无关待介入升级）", "m", func() tea.Cmd { return m.openVNextChatForm(m.SelectedSwarm, "", "") }},
		{"新建会议室", "在当前蜂群创建自由讨论或异构盲评对抗会议室", "4 n", func() tea.Cmd { return m.openVNextNewRoomForm() }},
		{"打开全局总览图", "1 次拉齐全部算力节点、项目、蜂群与成员", "M", press("M")},
		{"打开论坛与记忆", "浏览项目异步论坛（发帖/回帖/置顶/搜索）与活记忆", "F", press("F")},
		{"打开待人工介入", "查看并答复 Arbiter 上报的极简人工决策提问", "I", press("I")},
		{"打开本群星图", "查看主控居中协作拓扑与 Context 异常预警", "1 g", func() tea.Cmd {
			if m.SelectedSwarm == "" {
				return m.needSwarm()
			}
			m.openStar()
			return nil
		}},
		{"停止当前蜂群", "蜂群级安全阀：停止本群全部运行成员（需二次确认）", "X", func() tea.Cmd { return m.openVNextStopSwarmConfirm(m.SelectedSwarm) }},
		{"刷新", "立即重新拉取最新状态快照", "r", press("r")},
		{"查看快捷键帮助", "nerv-board 玻璃观察窗全部按键与鼠标操作", "?", press("?")},
		{"退出", "关闭观察窗，蜂群后台继续自治运行", "q", press("q")},
	}
}

func (m *BoardTUIModel) vnextHelpBody(d *docBuilder) {
	groups := []struct {
		title string
		keys  [][2]string
	}{
		{"最常用", [][2]string{
			{"Space Ctrl+K", "打开中文操作菜单（支持中文与拼音首字母检索）"},
			{"Enter", "深入：进入蜂群、放大画像、打开会议室详情、查看论坛帖子与回复升级"},
			{"Esc", "返回上一层悬浮卡（论坛看帖时先返回帖子列表）"},
			{"Tab Shift+Tab", "在左栏、中栏、右栏之间切换；F 浮层内切换「论坛帖子 / 项目活记忆」"},
			{"← → h l", "切页签、折叠展开项目树或切换双栏焦点"},
			{"↑ ↓ j k", "选择条目或滚动详情正文"},
		}},
		{"全局入口", [][2]string{
			{"M", "全局拓扑图与节点能力矩阵（按 Enter 直接跳转）"},
			{"F", "论坛与记忆（Tab 切论坛/活记忆，/ 即时搜帖，Enter 看帖，n 发帖，r 回帖，p 置顶/结帖）"},
			{"I", "待人工介入队列（Arbiter 升级项：Enter 回复并消解，r 逐条标记已处理）"},
			{"N", "发起新蜂群（仅需工作目录与可选标题）"},
		}},
		{"蜂群观察与人机协同", [][2]string{
			{"1 2 3 4", "成员画像 / 聊天 / 裁决与交付 / 会议室（盲评与人机异步讨论）"},
			{"m", "主对话：直接向 @coordinator 发送指令（回复具体升级项时仅消解该项）"},
			{"r", "在 3 裁决或 I 队列选中未决升级项时逐条标记已处理；其余视图手动刷新"},
			{"n / r / c", "在 4 会议室或详情卡内：新建会议室 / 人类异步发言（支持 @name） / 关闭会议室"},
			{"n / r / p", "在 F 论坛内：发新帖 / 人类异步回帖（支持 @name） / 轮换状态（开放→置顶→已解决）"},
			{"d", "查看选中成员或交付分支的 Unified Diff 着色浮层"},
			{"v", "展开聊天溢出、会议室/论坛归档、裁判快照或活记忆溯源的 artifact:// 原文"},
			{"g", "在成员页打开本群协作星图"},
			{"X", "安全阀：停止当前蜂群（需输入确认）"},
			{", .", "在聊天视图切换频道（含明文私信 dm:<peer>）"},
			{"/", "筛选当前列表；在 F 论坛/活记忆中触发 CJK FTS5 全文搜索"},
			{"? q", "本帮助 / 退出"},
		}},
	}
	const keyW = 15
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
}

// ---------- Artifact URI 提取辅助 ----------

func findArtifactURIForSubject(subject any) string {
	firstArtifact := func(refs ...string) string {
		for _, r := range refs {
			if strings.HasPrefix(strings.TrimSpace(r), "artifact://") {
				return strings.TrimSpace(r)
			}
		}
		return ""
	}
	switch s := subject.(type) {
	case BoardMessageItem:
		if uri := firstArtifact(s.SpilledURI); uri != "" {
			return uri
		}
		if uri := firstArtifact(s.RefURIs...); uri != "" {
			return uri
		}
		return firstArtifact(s.Links...)
	case BoardRoom:
		return firstArtifact(s.ResultURI)
	case BoardForumThread:
		if uri := firstArtifact(s.ArtifactURI); uri != "" {
			return uri
		}
		return firstArtifact(s.Refs...)
	case BoardDebate:
		if uri := firstArtifact(s.ResultURI); uri != "" {
			return uri
		}
		for _, p := range s.Participants {
			if uri := firstArtifact(p.ArtifactURI); uri != "" {
				return uri
			}
		}
		return firstArtifact(s.ContextRefs...)
	case BoardArbiterRecord:
		return firstArtifact(s.SnapshotArtifact)
	case BoardArbiterEscalation:
		return firstArtifact(s.ArtifactRefs...)
	case BoardMemoryEntry:
		return firstArtifact(s.SourceRefs...)
	default:
		return ""
	}
}

func collectUniqueStrings(first string, slicesIn ...[]string) []string {
	var out []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	add(first)
	for _, list := range slicesIn {
		for _, item := range list {
			add(item)
		}
	}
	return out
}

// ---------- 拓扑节点与星图卡片 vNext 适配 ----------

func (p *mapPainter) vnextNode(n topoNode, boxW int, trunk func(first bool) string) {
	t, nd, innerW := p.m.theme, n.node, boxW-2
	i, state := p.next()
	border, titleSt := p.m.cardStyles(state)
	frame := func(row string) string { return trunk(false) + border.Render("│") + row + border.Render("│") }

	st := nodeStatusView(nd)
	badge, badgeSt := "离线", t.muted
	switch {
	case !n.registered:
		badge = "未登记"
	case nd.Online && nd.Local:
		badge, badgeSt = "本机在线", t.strong(toneOK)
	case nd.Online:
		badge, badgeSt = "远端在线", t.strong(toneOK)
	}
	load := fmt.Sprintf("负载 %d", nd.ActiveAgents)
	if nd.MaxAgents > 0 {
		load = fmt.Sprintf("负载 %d/%d", nd.ActiveAgents, nd.MaxAgents)
	}
	meta := []string{load}
	if osArch := strings.Trim(nd.OS+"/"+nd.Arch, "/"); osArch != "" {
		meta = append(meta, osArch)
	}
	head := []string{
		trunk(true) + buildBorderLine("╭", "─", "╮", st.glyph+" "+nd.NodeID, badge, innerW, border, titleSt, badgeSt),
		frame(t.renderRow([]span{{strings.Join(meta, " · "), t.muted}}, innerW, rowPlain)),
	}
	if len(nd.HarnessCaps) > 0 || len(nd.Harnesses) > 0 {
		var pills []span
		if len(nd.HarnessCaps) > 0 {
			for _, h := range nd.HarnessCaps {
				if !h.Available {
					continue
				}
				label := h.Name
				var fs []string
				if h.NativeFork {
					fs = append(fs, "fork")
				}
				if h.NativeSteer {
					fs = append(fs, "steer")
				}
				if len(fs) > 0 {
					label += "[" + strings.Join(fs, "·") + "]"
				}
				pills = append(pills, span{" " + label + " ", t.tones[toneInfo].soft}, span{" ", t.text})
			}
		} else {
			for _, h := range nd.Harnesses {
				pills = append(pills, span{" " + h + " ", t.tones[toneInfo].soft}, span{" ", t.text})
			}
		}
		if len(pills) > 0 {
			head = append(head, frame(t.renderRow(pills, innerW, rowPlain)))
		}
	}
	p.doc.add(i, head...)
	p.projects(n.projects, innerW, frame)
	p.doc.note(trunk(false) + border.Render("╰"+strings.Repeat("─", innerW)+"╯"))
}

func (m *BoardTUIModel) vnextMemberCard(subject any, w int, state rowState, joint int) []string {
	t, innerW := m.theme, w-2
	border, _ := m.cardStyles(state)
	var st statusView
	var name, line2 string
	var line3 span
	switch s := subject.(type) {
	case BoardAgentItem:
		st, name = agentStatusView(s.State), s.Name
		if s.ForkFrom != "" {
			name += " ↶ " + s.ForkFrom
		} else if s.Depth > 0 {
			name = fmt.Sprintf("D%d·%s", s.Depth, name)
		}
		line2 = firstNonEmpty(labelOf(roleLabels, s.Role), "-") + " · " + harnessModel(s)

		fp := s.Footprint
		stale := fp != nil && strings.EqualFold(fp.Badge, "STALE")
		switch {
		case fp != nil && fp.ErrorStreak > 0:
			line3 = span{fmt.Sprintf("%s 连错×%d", tuiIconBlocked, fp.ErrorStreak), t.strong(toneDanger)}
			if state == rowPlain {
				border = t.fg(toneDanger)
			}
		default:
			var parts []string
			if fp != nil && fp.Badge != "" {
				parts = append(parts, fp.Badge)
			}
			if diff := formatWorktreeDiffShort(s.WorktreeDiff); diff != "" {
				parts = append(parts, diff)
			} else if fp != nil {
				parts = append(parts, fmt.Sprintf("t%d", fp.AgeTurns))
			}
			if len(parts) == 0 {
				parts = append(parts, "在 "+firstNonEmpty(s.NodeID, "local"))
			}
			tn := toneNeutral
			if fp != nil && fp.Badge != "" {
				tn = healthBadgeTone(fp.Badge)
			}
			line3 = span{strings.Join(parts, " · "), t.fg(tn)}
			if stale && state == rowPlain {
				border = t.fg(toneDanger)
			}
		}
	case BoardSwarmItem:
		st, name = statusView{tuiIconSwarm, "蜂群", toneMauve}, swarmLabel(s)
		line2 = s.SwarmID
		line3 = span{"等待主控就绪", t.subtle}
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
