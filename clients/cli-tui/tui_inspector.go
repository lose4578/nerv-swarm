package clitui

import (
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

// callout 渲染左侧竖条提示块，用于异常预警与操作提示。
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

// ---------- 对象详情分发 ----------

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
	switch s := subject.(type) {
	case BoardProjectItem:
		v = m.vnextDescribeProject(d, s)
	case BoardSwarmItem:
		v = m.vnextDescribeSwarm(d, s)
	case BoardAgentItem:
		v = m.vnextDescribeAgent(d, s, expanded)
	case BoardMessageItem:
		v = m.vnextDescribeMessage(d, s)
	case BoardNodeItem:
		v = m.vnextDescribeNode(d, s)
	case topoHub:
		v = m.vnextDescribeHub(d)
	case BoardArbiterEscalation:
		v = m.vnextDescribeEscalation(d, s)
	case BoardDeliveryItem:
		v = m.vnextDescribeDelivery(d, s)
	case BoardArbiterRecord:
		v = m.vnextDescribeArbiterRecord(d, s)
	case BoardRoom:
		v = m.vnextDescribeRoom(d, s)
	case BoardForumThread:
		v = m.vnextDescribeForumThread(d, s)
	case BoardDebate:
		v = m.vnextDescribeDebate(d, s)
	case BoardMemoryEntry:
		v = m.vnextDescribeMemory(d, s)
	}
	v.lines = d.lines
	return v
}

func (m *BoardTUIModel) agentRoster(d *docBuilder, agents []BoardAgentItem, tail func(BoardAgentItem) string) {
	nameW := clampInt(d.w/2-2, 8, 24)
	for _, ag := range agents {
		st := agentStatusView(ag.State)
		d.row(span{st.glyph + " ", d.t.strong(st.tone)}, cell(ag.Name, nameW, d.t.text), span{ag.Harness + " · " + tail(ag), d.t.muted})
	}
}

func progressBar(done, total uint32, w int) string {
	filled := 0
	if total > 0 {
		filled = clampInt(int(done)*w/int(total), 0, w)
	}
	return strings.Repeat("■", filled) + strings.Repeat("□", w-filled)
}

func nodeStatusView(nd BoardNodeItem) statusView {
	if nd.Online {
		return statusView{tuiIconRunning, "在线", toneOK}
	}
	return statusView{tuiIconIdle, "离线", toneNeutral}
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
