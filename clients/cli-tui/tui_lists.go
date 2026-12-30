package clitui

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"charm.land/lipgloss/v2"
)

// 本文件把各列表的条目排版为可滚动画布；底层工作台与悬浮大卡共用同一套排版。

// ---------- 可滚动列表 ----------

// listDoc 是主视图的完整内容画布：regions 以画布坐标标记每个可选条目占据的区域。
type listDoc struct {
	lines   []string
	regions []hitRect
}

const fullRow = 1 << 15

func (d *listDoc) add(index int, lines ...string) {
	d.regions = append(d.regions, hitRect{uiRect{0, len(d.lines), fullRow, len(lines)}, index})
	d.lines = append(d.lines, lines...)
}

func (d *listDoc) note(lines ...string) { d.lines = append(d.lines, lines...) }

// indent 整体右移 1 列，为自带边框的内容留出呼吸间距。
func (d *listDoc) indent() *listDoc {
	for i := range d.lines {
		d.lines[i] = " " + d.lines[i]
	}
	for i := range d.regions {
		d.regions[i].x++
	}
	return d
}

// window 按滚动状态截取可见窗口，并把可见区域平移为屏幕坐标。
func (d *listDoc) window(st *scrollState, cursor int, view uiRect) ([]string, []hitRect, scrollInfo) {
	first, last := 0, 0
	if i := slices.IndexFunc(d.regions, func(r hitRect) bool { return r.index == cursor }); i >= 0 {
		first, last = d.regions[i].y, d.regions[i].y+d.regions[i].h-1
		if i == 0 && last < view.h {
			first = 0 // 停在首项时连同其上方节头一起露出
		}
	}
	off := st.reveal(cursor, first, last, view.h, len(d.lines))
	end := min(len(d.lines), off+view.h)

	var hits []hitRect
	for _, r := range d.regions {
		top, bottom := max(r.y, off), min(r.y+r.h, end)
		if top >= bottom || r.x >= view.w {
			continue
		}
		hits = append(hits, hitRect{uiRect{view.x + r.x, view.y + top - off, min(r.w, view.w-r.x), bottom - top}, r.index})
	}
	return d.lines[off:end], hits, scrollInfo{offset: off, visible: view.h, total: len(d.lines)}
}

func (t tuiTheme) sectionLine(title, tail string, tn uiTone, w int) string {
	head := " " + t.strong(tn).Render(title) + " "
	if tail != "" {
		tail = " " + t.muted.Render(tail) + " "
	}
	fill := max(0, w-visibleDisplayWidth(head)-visibleDisplayWidth(tail))
	return head + t.inactiveBorder.Render(strings.Repeat("─", fill)) + tail
}

// rowState 返回列表条目的选中态；悬浮卡中的列表以左栏是否聚焦为准。
func (m *BoardTUIModel) rowState(id listID, index int) rowState {
	focused := m.focus == paneMain
	if id >= listMap {
		focused = m.top() != nil && m.top().pane == 0
	}
	return rowStateOf(index == m.lists[id].cursor, focused)
}

// listDocOf 将列表条目排版为可滚动画布；header 为需要固定在列表上方的表头行。
func (m *BoardTUIModel) listDocOf(id listID, items []any, w int) (doc *listDoc, header string) {
	switch id {
	case tabAgents:
		return m.vnextAgentsDoc(items, w)
	case tabBoard:
		return m.vnextBoardDoc(items, w), ""
	case tabVerdicts:
		return m.vnextInboxDoc(items, w), ""
	case tabRooms:
		return m.vnextRoomsDoc(items, w)
	case listMap:
		return m.mapDoc(w - 2).indent(), ""
	case listNodes:
		return m.vnextNodesDoc(items, w)
	case listStar:
		return m.starDoc(w - 2).indent(), ""
	case listForum:
		return m.vnextForumDoc(items, w), ""
	case listMemory:
		return m.vnextMemoryDoc(items, w), ""
	default:
		return m.swarmCards(items, w, func(i int) rowState { return m.rowState(id, i) }), ""
	}
}

// filterLine 渲染列表上方的筛选输入框，或正在生效的筛选词；未筛选时返回空串。
func (m *BoardTUIModel) filterLine(id listID, w int) string {
	if m.filterActive && m.filterList == id {
		return " " + inputView(&m.filterInput, max(8, w-5))
	}
	if q := m.lists[id].filter; q != "" {
		return " " + m.theme.pill("/ "+truncateDisplayWidth(q, max(4, w-24)), toneAccent) + m.theme.muted.Render(" 按 / 修改筛选词")
	}
	return ""
}

// ---------- 表格列分配 ----------

type column struct {
	title    string
	min, max int
	rank     int // 越小越优先保留；0 与 1 级同时优先扩展
}

// fitColumns 按优先级决定可见列与列宽，返回值为 0 的列不显示；每个可见列自带 1 列间隔。
func fitColumns(avail int, cols []column) []int {
	order := make([]int, len(cols))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cols[a].rank - cols[b].rank })
	widths := make([]int, len(cols))
	for _, i := range order {
		if cols[i].min+1 <= avail {
			widths[i] = cols[i].min
			avail -= cols[i].min + 1
		}
	}
	// 首要列之外，缺口小的列先补满：同样的余量能让更多列完整显示。
	slices.SortStableFunc(order, func(a, b int) int {
		if primary := min(cols[a].rank, 2) - min(cols[b].rank, 2); primary != 0 {
			return primary
		}
		return (cols[a].max - cols[a].min) - (cols[b].max - cols[b].min)
	})
	for _, i := range order {
		if widths[i] > 0 {
			grow := min(cols[i].max-cols[i].min, avail)
			widths[i] += grow
			avail -= grow
		}
	}
	return widths
}

func (t tuiTheme) tableHeader(cols []column, widths []int, w int) string {
	var spans []span
	for i, c := range cols {
		if widths[i] > 0 {
			spans = append(spans, cell(c.title, widths[i], t.subtle))
		}
	}
	return t.renderRow(spans, w, rowPlain)
}

// tableDoc 按内容实宽与优先级排版表格：整列为空的列自动隐藏，tailCol 列截断时保留尾部（路径末段更有辨识度）。
func (m *BoardTUIModel) tableDoc(id listID, cols []column, rows [][]span, tailCol, w int) (*listDoc, string) {
	for i := range cols {
		natural := 0
		for _, row := range rows {
			natural = max(natural, displayWidth(oneLine(row[i].text)))
		}
		if natural == 0 {
			cols[i].min = w
			continue
		}
		cols[i].max = clampInt(natural, displayWidth(cols[i].title), cols[i].max)
		cols[i].min = min(cols[i].min, cols[i].max)
	}
	widths := fitColumns(w-1, cols)
	doc := &listDoc{}
	for i, row := range rows {
		var spans []span
		for c, sp := range row {
			if widths[c] == 0 {
				continue
			}
			if c == tailCol && strings.Contains(sp.text, "/") {
				sp.text = pathTail(sp.text, widths[c])
			}
			if strings.TrimSpace(sp.text) == "" {
				sp = span{"-", m.theme.subtle}
			}
			spans = append(spans, cell(sp.text, widths[c], sp.st))
		}
		doc.add(i, m.theme.renderRow(spans, w, m.rowState(id, i)))
	}
	return doc, m.theme.tableHeader(cols, widths, w)
}

// pathTail 在列宽不足时保留路径尾部（工作树名比前缀更有辨识度）。
func pathTail(p string, w int) string {
	if w <= 1 || displayWidth(p) <= w {
		return p
	}
	runes := []rune(p)
	for len(runes) > 0 && displayWidth(string(runes)) > w-1 {
		runes = runes[1:]
	}
	return "…" + string(runes)
}

// ---------- 成员与聊天通用排版辅助 ----------

func harnessModel(ag BoardAgentItem) string {
	if ag.Model == "" {
		return firstNonEmpty(ag.Harness, "-")
	}
	return ag.Harness + "/" + ag.Model
}

// messageTag 识别协作语义标签：完成以权威意图为准，其余来自正文约定标记。
func messageTag(msg BoardMessageItem) (tag, label string, tn uiTone) {
	switch {
	case msg.Done || indexTag(msg.Body, "[DONE]") >= 0:
		return "[DONE]", "完成", toneOK
	case indexTag(msg.Body, "[BLOCKED]") >= 0:
		return "[BLOCKED]", "受阻", toneDanger
	case indexTag(msg.Body, "[REVIEW]") >= 0:
		return "[REVIEW]", "待评审", toneMauve
	default:
		return "", "", toneNeutral
	}
}

// indexTag 忽略大小写查找 ASCII 方括号标签的字节位置。
func indexTag(body, tag string) int {
	for i := 0; i+len(tag) <= len(body); i++ {
		if body[i] == '[' && strings.EqualFold(body[i:i+len(tag)], tag) {
			return i
		}
	}
	return -1
}

// isMentionRune 与服务端正文 @ 解析的字符集保持一致，高亮即代表可被识别。
func isMentionRune(r rune) bool {
	return r == '-' || r == '_' || r == '.' || (r >= '0' && r <= '9') || (r|0x20 >= 'a' && r|0x20 <= 'z')
}

// mentionSpans 将正文中的 @成员 拆为独立高亮片段。
func (t tuiTheme) mentionSpans(text string, base lipgloss.Style) []span {
	var out []span
	for text != "" {
		at := strings.IndexByte(text, '@')
		if at < 0 {
			break
		}
		end := at + 1
		for _, r := range text[at+1:] {
			if !isMentionRune(r) {
				break
			}
			end++
		}
		if end > at+1 {
			out = append(out, span{text[:at], base}, span{text[at:end], t.strong(toneAccent)})
		} else {
			out = append(out, span{text[:end], base})
		}
		text = text[end:]
	}
	return append(out, span{text, base})
}

func (m *BoardTUIModel) mentionList(ids []string) string {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = "@" + m.displayName(id)
	}
	return strings.Join(names, " ")
}

// channelChip 是聊天视图的单个频道筛选项；name 为空表示全部频道。
type channelChip struct {
	name  string
	label string
	count int
}

// channelLabel 返回频道展示名，支持主频道、双向私信 dm:<a>:<b> 与历史单段私信 dm:<peer>。
func (m *BoardTUIModel) channelLabel(name string) string {
	if name == mainChannel {
		return "#" + mainChannelLabel
	}
	if rest, ok := cutDMChannelPrefix(name); ok && rest != "" {
		if a, b, hasColon := strings.Cut(rest, ":"); hasColon {
			a = strings.TrimSpace(a)
			b = strings.TrimSpace(b)
			if a != "" && b != "" && !strings.Contains(b, ":") {
				return "私信 @" + m.displayName(a) + " ↔ @" + m.displayName(b)
			}
		} else {
			return "私信 @" + m.displayName(rest)
		}
	}
	return "#" + name
}

func cutDMChannelPrefix(name string) (string, bool) {
	trimmed := strings.TrimSpace(name)
	if len(trimmed) < 3 || !strings.EqualFold(trimmed[:3], "dm:") {
		return "", false
	}
	return strings.TrimSpace(trimmed[3:]), true
}

func isDMChannel(name string) bool {
	_, ok := cutDMChannelPrefix(name)
	return ok
}

// boardChannels 返回 #全部、#主频道 及消息流中出现过的其他频道，私信排在最后。
func (m *BoardTUIModel) boardChannels() []channelChip {
	counts := map[string]int{mainChannel: 0}
	if m.boardChannel != "" {
		counts[m.boardChannel] = 0
	}
	messages := m.swarmMessages()
	for _, msg := range messages {
		counts[channelName(msg.Channel)]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	rank := func(n string) int {
		switch {
		case n == mainChannel:
			return 0
		case isDMChannel(n):
			return 2
		default:
			return 1
		}
	}
	slices.SortFunc(names, func(a, b string) int { return cmp.Or(rank(a)-rank(b), strings.Compare(a, b)) })
	chips := []channelChip{{name: "", label: "#全部", count: len(messages)}}
	for _, n := range names {
		chips = append(chips, channelChip{name: n, label: m.channelLabel(n), count: counts[n]})
	}
	return chips
}

// renderChannelBar 横向排布频道胶囊；放不下时窗口随选中频道滑动，两端以 … 提示。
func (m *BoardTUIModel) renderChannelBar(w, x, y int) string {
	t, chips := m.theme, m.boardChannels()
	active := max(0, slices.IndexFunc(chips, func(c channelChip) bool { return c.name == m.boardChannel }))
	segs := make([]string, len(chips))
	widths := make([]int, len(chips))
	for i, c := range chips {
		label := truncateDisplayWidth(fmt.Sprintf("%s %d", c.label, c.count), max(6, w-8))
		if i == active {
			segs[i] = t.solidPill(label, toneInfo)
		} else {
			segs[i] = t.pill(label, toneNeutral)
		}
		widths[i] = visibleDisplayWidth(segs[i]) + 1
	}
	room := w - 4 // 两端 … 提示位
	start, used := active, widths[active]
	for start > 0 && used+widths[start-1] <= room {
		start--
		used += widths[start]
	}
	line, col := " ", x+1
	if start > 0 {
		line, col = t.muted.Render("…")+" ", x+2
	}
	limit := x + w - 2
	for i := start; i < len(chips); i++ {
		if col+widths[i]-1 > limit {
			line += t.muted.Render("…")
			break
		}
		m.channelHits = append(m.channelHits, hitRect{uiRect{col, y, widths[i] - 1, 1}, i})
		line += segs[i] + " "
		col += widths[i]
	}
	return line
}

// ---------- 时间格式 ----------

// shortWhen 以固定 5 列展示时间：当天为 HH:MM，其余为 MM-DD。
func shortWhen(rfc3339 string, now time.Time) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return "--:--"
	}
	ts, now = ts.Local(), now.Local()
	if ts.Year() == now.Year() && ts.YearDay() == now.YearDay() {
		return ts.Format("15:04")
	}
	return ts.Format("01-02")
}

// longWhen 用于详情页的完整时间；relAge 追加相对时间。
func longWhen(rfc3339 string) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return ""
	}
	return ts.Local().Format("2006-01-02 15:04:05")
}

func relAge(rfc3339 string, now time.Time) string {
	ts, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return ""
	}
	d := now.Sub(ts)
	switch {
	case d < time.Minute:
		return "刚刚"
	case d < time.Hour:
		return fmt.Sprintf("%d 分钟前", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%d 小时前", int(d.Hours()))
	default:
		return fmt.Sprintf("%d 天前", int(d.Hours()/24))
	}
}
