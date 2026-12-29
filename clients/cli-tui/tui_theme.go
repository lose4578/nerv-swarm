package clitui

import (
	"fmt"
	"hash/fnv"
	"image/color"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"charm.land/lipgloss/v2"
)

// 纯 Unicode 语义图标常量（零 Nerd Fonts 依赖，全终端等宽安全）。
const (
	tuiIconRunning = "●"
	tuiIconWaiting = "◐"
	tuiIconBlocked = "▲"
	tuiIconDead    = "✕"
	tuiIconDone    = "✓"
	tuiIconSwarm   = "◆"
	tuiIconFolded  = "▸"
	tuiIconOpened  = "▾"
	tuiIconIdle    = "○"
	tuiIconBar     = "▌"
	tuiIconThumb   = "┃"
)

// uiTone 是全界面唯一的语义色调枚举：文字、柔和胶囊与实心胶囊均由它派生，避免各视图各自配色。
type uiTone int

const (
	toneNeutral uiTone = iota
	toneAccent
	toneOK
	toneInfo
	toneWarn
	toneDanger
	toneMauve
	toneCount
)

type toneStyle struct {
	fg    lipgloss.Style // 透明底文字
	soft  lipgloss.Style // 柔和底胶囊
	solid lipgloss.Style // 高对比实心胶囊
}

// tuiTheme 定义透明底自适应视觉体系：只有选中行与胶囊带局部底色，整页底色始终交给宿主终端。
type tuiTheme struct {
	isDark bool
	tones  [toneCount]toneStyle

	activeBorder   lipgloss.Style
	inactiveBorder lipgloss.Style

	text     lipgloss.Style
	bold     lipgloss.Style
	muted    lipgloss.Style
	subtle   lipgloss.Style
	selBg    color.Color
	veil     color.Color    // 悬浮卡打开时底层画面向其渐隐的幕布色
	veilText color.Color    // 默认前景色文字被幕布压暗后的颜色
	shadow   lipgloss.Style // 悬浮卡右侧与底部的投影
	speakers []lipgloss.Style
}

func newTUITheme(isDark bool) tuiTheme {
	ld := lipgloss.LightDark(isDark)
	pick := func(light, dark string) color.Color { return ld(lipgloss.Color(light), lipgloss.Color(dark)) }
	fg := func(c color.Color) lipgloss.Style { return lipgloss.NewStyle().Foreground(c) }

	onSolid := pick("#FFFFFF", "#10131F")
	tone := func(main, soft color.Color) toneStyle {
		return toneStyle{
			fg:    fg(main),
			soft:  fg(main).Background(soft).Bold(true),
			solid: fg(onSolid).Background(main).Bold(true),
		}
	}

	accent := pick("#2563EB", "#7AA2F7")
	green := pick("#15803D", "#9ECE6A")
	teal := pick("#0E7490", "#7DCFFF")
	amber := pick("#B45309", "#E0AF68")
	red := pick("#C81E3A", "#F7768E")
	mauve := pick("#7C3AED", "#BB9AF7")
	muted := pick("#5B6478", "#9AA5CE")

	t := tuiTheme{
		isDark:         isDark,
		activeBorder:   fg(accent),
		inactiveBorder: fg(pick("#B8C1D3", "#3E4666")),
		text:           lipgloss.NewStyle(),
		bold:           lipgloss.NewStyle().Bold(true),
		muted:          fg(muted),
		subtle:         fg(pick("#8A93A8", "#6B7499")),
		selBg:          pick("#DCE6FB", "#283457"),
		veil:           pick("#F2F4F9", "#12141F"),
		veilText:       pick("#A9B1C2", "#59617F"),
		shadow:         fg(pick("#9AA3B5", "#2C3148")).Background(pick("#CDD3DF", "#07080D")),
		speakers: []lipgloss.Style{
			fg(accent), fg(mauve), fg(teal), fg(green), fg(amber), fg(pick("#BE185D", "#FF9E9E")),
		},
	}
	t.tones[toneNeutral] = tone(muted, pick("#E6EAF2", "#2A2F45"))
	t.tones[toneAccent] = tone(accent, pick("#DCE6FB", "#24305A"))
	t.tones[toneOK] = tone(green, pick("#DCF3E3", "#22382B"))
	t.tones[toneInfo] = tone(teal, pick("#D5EFF5", "#1B3644"))
	t.tones[toneWarn] = tone(amber, pick("#FBEBCB", "#3E3320"))
	t.tones[toneDanger] = tone(red, pick("#FBDDE2", "#45232F"))
	t.tones[toneMauve] = tone(mauve, pick("#EBE0FC", "#35294F"))
	return t
}

func (t tuiTheme) fg(tn uiTone) lipgloss.Style { return t.tones[tn].fg }

// strong 返回加粗的语义前景色，用于标题与强调状态。
func (t tuiTheme) strong(tn uiTone) lipgloss.Style { return t.tones[tn].fg.Bold(true) }

// pill 渲染柔和底胶囊；solidPill 渲染高对比实心胶囊（品牌、激活标签、待审批告警）。
func (t tuiTheme) pill(text string, tn uiTone) string {
	return t.tones[tn].soft.Render(" " + text + " ")
}

func (t tuiTheme) solidPill(text string, tn uiTone) string {
	return t.tones[tn].solid.Render(" " + text + " ")
}

// speaker 按名称稳定散列分配发送者配色，同一发送者在所有视图中颜色一致。
func (t tuiTheme) speaker(name string) lipgloss.Style {
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return t.speakers[h.Sum32()%uint32(len(t.speakers))]
}

// statusView 是某个业务状态的统一呈现（图标 + 短标签 + 色调）。
type statusView struct {
	glyph string
	label string
	tone  uiTone
}

func (s statusView) String() string { return s.glyph + " " + s.label }

func agentStatusView(state string) statusView {
	switch strings.ToUpper(strings.TrimSpace(state)) {
	case "RUNNING", "WORKING":
		return statusView{tuiIconRunning, "运行", toneOK}
	case "WAITING":
		return statusView{tuiIconWaiting, "待命", toneInfo}
	case "BLOCKED":
		return statusView{tuiIconBlocked, "阻塞", toneWarn}
	case "STOPPED":
		return statusView{tuiIconIdle, "停止", toneNeutral}
	case "KILLED":
		return statusView{tuiIconDead, "终止", toneNeutral}
	case "DEAD":
		return statusView{tuiIconDead, "退出", toneNeutral}
	case "SUSPENDED":
		return statusView{tuiIconIdle, "暂停", toneNeutral}
	default:
		return statusView{tuiIconIdle, "未知", toneNeutral}
	}
}

func taskStatusView(status string) statusView {
	switch status {
	case "IN_PROGRESS":
		return statusView{tuiIconRunning, "进行中", toneInfo}
	case "BLOCKED":
		return statusView{tuiIconBlocked, "阻塞", toneDanger}
	case "DONE":
		return statusView{tuiIconDone, "已完成", toneOK}
	case "OPEN":
		return statusView{tuiIconIdle, "待办", toneAccent}
	default:
		return statusView{tuiIconDead, "已取消", toneNeutral}
	}
}

// ---------- 行与胶囊排版 ----------

// span 是一段单一样式的单行文本。列表行以 span 组装，选中底色由 renderRow 统一叠加，不会被内部样式重置打断。
type span struct {
	text string
	st   lipgloss.Style
}

// cell 生成定宽列（超宽截断、不足补空格）并自带 1 列右侧间隔。
func cell(text string, width int, st lipgloss.Style) span {
	return span{padDisplayWidth(text, width) + " ", st}
}

type rowState int

const (
	rowPlain    rowState = iota
	rowSelected          // 选中但所在面板未聚焦
	rowActive            // 选中且所在面板聚焦
)

func rowStateOf(selected, focused bool) rowState {
	switch {
	case selected && focused:
		return rowActive
	case selected:
		return rowSelected
	default:
		return rowPlain
	}
}

// renderRow 渲染首列为选中色条的定宽行：总显示列宽恒等于 width。
func (t tuiTheme) renderRow(spans []span, width int, state rowState) string {
	if width <= 0 {
		return ""
	}
	var b strings.Builder
	paint := func(text string, st lipgloss.Style) {
		if state == rowActive {
			st = st.Background(t.selBg)
		}
		b.WriteString(st.Render(text))
	}
	switch state {
	case rowActive:
		paint(tuiIconBar, t.strong(toneAccent))
	case rowSelected:
		paint(tuiIconBar, t.subtle)
	default:
		paint(" ", t.text)
	}
	used := 1
	for _, sp := range spans {
		room := width - used
		if room <= 0 {
			break
		}
		text := truncateDisplayWidth(sp.text, room)
		if text == "" {
			continue
		}
		paint(text, sp.st)
		used += displayWidth(text)
	}
	if used < width {
		paint(strings.Repeat(" ", width-used), t.text)
	}
	return b.String()
}

// centerLine 将已着色的单行内容水平居中到 width 列。
func centerLine(s string, width int) string {
	pad := max(0, (width-visibleDisplayWidth(s))/2)
	return strings.Repeat(" ", pad) + s
}

// ---------- 圆角面板 ----------

// scrollInfo 描述可滚动内容窗口；total <= visible 时不渲染滚动条。
type scrollInfo struct {
	offset  int
	visible int
	total   int
}

// thumb 返回滚动条滑块在高度为 rows 的轨道中的起止行。
func (s scrollInfo) thumb(rows int) (start, end int) {
	if s.total <= s.visible || rows <= 0 {
		return 0, 0
	}
	size := max(1, rows*s.visible/s.total)
	start = (rows - size) * s.offset / (s.total - s.visible)
	return start, start + size
}

// percent 返回已浏览到的百分比；内容无需滚动时为空串。
func (s scrollInfo) percent() string {
	if s.total <= s.visible {
		return ""
	}
	return fmt.Sprintf("%d%%", 100*(s.offset+s.visible)/s.total)
}

type panelBoxOpts struct {
	title      string
	badge      string
	badgeTone  uiTone // 零值为弱化文字，否则以该色调加粗强调
	note       string // 内嵌下边框左侧的弱化标识
	footer     string
	lines      []string
	width      int
	height     int
	focused    bool
	modal      bool   // 弹窗标题用实色胶囊；常规面板用柔和底，避免与激活标签连成一片
	tone       uiTone // 聚焦时边框与标题胶囊的色调，零值按主色处理
	scroll     scrollInfo
	scrollFrom int // 滚动条轨道起始正文行（跳过固定表头）
}

// renderPanelBox 渲染圆角面板：标题胶囊内嵌上边框，标识与计数内嵌下边框，滚动条滑块叠加在右边框上。
// 严格保证宽 == width 且高 == height。
func renderPanelBox(theme tuiTheme, opts panelBoxOpts) string {
	w := max(4, opts.width)
	h := max(3, opts.height)

	tone := opts.tone
	if tone == toneNeutral {
		tone = toneAccent
	}
	bdr := lipgloss.RoundedBorder()
	borderSt, titleSt := theme.inactiveBorder, theme.muted.Bold(true)
	if opts.focused {
		borderSt, titleSt = theme.fg(tone), theme.tones[tone].soft
	}
	if opts.modal {
		titleSt = theme.tones[tone].solid
	}

	badgeSt := theme.muted
	if opts.badgeTone != toneNeutral {
		badgeSt = theme.strong(opts.badgeTone)
	}

	innerW := w - 2
	bodyRows := h - 2
	out := make([]string, 0, h)
	out = append(out, buildBorderLine(bdr.TopLeft, bdr.Top, bdr.TopRight, opts.title, opts.badge, innerW, borderSt, titleSt, badgeSt))

	leftEdge := borderSt.Render(bdr.Left)
	rightEdge := borderSt.Render(bdr.Right)
	thumbEdge := theme.fg(tone).Render(tuiIconThumb)
	thumbStart, thumbEnd := opts.scroll.thumb(min(opts.scroll.visible, bodyRows-opts.scrollFrom))
	for i := 0; i < bodyRows; i++ {
		content := ""
		if i < len(opts.lines) {
			content = opts.lines[i]
		}
		edge := rightEdge
		if track := i - opts.scrollFrom; track >= thumbStart && track < thumbEnd {
			edge = thumbEdge
		}
		out = append(out, leftEdge+padOrTruncateANSI(content, innerW)+edge)
	}
	out = append(out, buildBorderLine(bdr.BottomLeft, bdr.Bottom, bdr.BottomRight, opts.note, opts.footer, innerW, borderSt, theme.subtle, theme.muted))
	return strings.Join(out, "\n")
}

// joinColumns 按行拼接等高文本块，块间保留 gap 列透明间距。
func joinColumns(gap int, blocks ...string) string {
	sep := strings.Repeat(" ", gap)
	rows := strings.Split(blocks[0], "\n")
	for _, block := range blocks[1:] {
		for i, ln := range strings.Split(block, "\n") {
			rows[i] += sep + ln
		}
	}
	return strings.Join(rows, "\n")
}

func buildBorderLine(
	leftCorner, fillChar, rightCorner string,
	leftLabel, rightLabel string,
	innerW int,
	borderSt, leftSt, rightSt lipgloss.Style,
) string {
	if innerW <= 0 {
		return borderSt.Render(leftCorner + rightCorner)
	}
	leftLabel = sanitizeSingleLine(strings.TrimSpace(leftLabel))
	rightLabel = sanitizeSingleLine(strings.TrimSpace(rightLabel))

	var leftSeg, rightSeg string
	var leftW, rightW int

	if rightLabel != "" && innerW >= 6 {
		maxR := innerW / 2
		if leftLabel == "" {
			maxR = innerW - 2
		}
		if maxR >= 2 {
			rText := " " + truncateDisplayWidth(rightLabel, maxR-2) + " "
			rightSeg = rightSt.Render(rText)
			rightW = displayWidth(rText)
		}
	}
	if leftLabel != "" && innerW >= 4 {
		maxL := innerW - rightW - 2
		if maxL >= 3 {
			lText := " " + truncateDisplayWidth(leftLabel, maxL-2) + " "
			leftSeg = leftSt.Render(lText)
			leftW = displayWidth(lText)
		}
	}

	prefixFill := 0
	if leftW > 0 && innerW-leftW-rightW >= 1 {
		prefixFill = 1
	}
	suffixFill := 0
	if rightW > 0 && innerW-leftW-rightW-prefixFill >= 1 {
		suffixFill = 1
	}
	midFill := innerW - prefixFill - leftW - rightW - suffixFill
	if midFill < 0 {
		midFill = 0
	}

	var b strings.Builder
	b.WriteString(borderSt.Render(leftCorner))
	if prefixFill > 0 {
		b.WriteString(borderSt.Render(strings.Repeat(fillChar, prefixFill)))
	}
	if leftSeg != "" {
		b.WriteString(leftSeg)
	}
	if midFill > 0 {
		b.WriteString(borderSt.Render(strings.Repeat(fillChar, midFill)))
	}
	if rightSeg != "" {
		b.WriteString(rightSeg)
	}
	if suffixFill > 0 {
		b.WriteString(borderSt.Render(strings.Repeat(fillChar, suffixFill)))
	}
	b.WriteString(borderSt.Render(rightCorner))
	return truncateANSI(b.String(), innerW+2)
}

func shortClockTime(rfc3339 string) string {
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		return "--:--:--"
	}
	return t.Local().Format("15:04:05")
}

func formatCountdown(sec int64) string {
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	if sec < 3600 {
		return fmt.Sprintf("%dm%02ds", sec/60, sec%60)
	}
	return fmt.Sprintf("%dh%02dm", sec/3600, (sec%3600)/60)
}

// normalizeRune 归一化会让不同终端列宽判定不一致的字符：剥离变体选择符、零宽/双向控制符与肤色修饰符，
// 将区域旗帜字母还原为普通字母。第二个返回值为 false 表示应丢弃该字符。
func normalizeRune(r rune) (rune, bool) {
	switch {
	case r >= 0x1f1e6 && r <= 0x1f1ff:
		return 'A' + (r - 0x1f1e6), true
	case r >= 0x1f3fb && r <= 0x1f3ff:
		return 0, false
	case r < 0x20 || (r >= 0x7f && r < 0xa0):
		return 0, false
	case r > 0x7f && runeDisplayWidth(r) == 0:
		return r, unicode.Is(unicode.Mn, r) && (r < 0xfe00 || r > 0xfe0f)
	default:
		return r, true
	}
}

// sanitizeSingleLine 折叠换行与制表符为空格并移除控制字符，避免多行内容或原始 ESC 破坏单行布局。
func sanitizeSingleLine(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || r == '\t' {
			b.WriteByte(' ')
			continue
		}
		if nr, ok := normalizeRune(r); ok {
			b.WriteRune(nr)
		}
	}
	return b.String()
}

// oneLine 折叠全部连续空白，生成列表预览用的紧凑单行文本。
func oneLine(s string) string {
	return strings.Join(strings.Fields(sanitizeSingleLine(s)), " ")
}

// runeDisplayWidth 返回单个字符的终端显示列宽。除高频区段走快路径外，统一以 lipgloss 口径为准，
// 保证面板对齐与 Bubble Tea 渲染器的单元格计算完全一致。
func runeDisplayWidth(r rune) int {
	switch {
	case r < 0x20 || (r >= 0x7f && r < 0xa0):
		return 0
	case r < 0x7f:
		return 1
	case r >= 0x2500 && r <= 0x25fc:
		return 1
	case r >= 0x4e00 && r <= 0x9fff:
		return 2
	default:
		return lipgloss.Width(string(r))
	}
}

func displayWidth(s string) int {
	w := 0
	for _, r := range s {
		w += runeDisplayWidth(r)
	}
	return w
}

func truncateDisplayWidth(s string, maxWidth int) string {
	if maxWidth <= 0 {
		return ""
	}
	if displayWidth(s) <= maxWidth {
		return s
	}
	var out strings.Builder
	cur := 0
	limit := maxWidth - 1
	if maxWidth < 2 {
		limit = maxWidth
	}
	for _, r := range s {
		rw := runeDisplayWidth(r)
		if cur+rw > limit {
			if maxWidth >= 2 {
				out.WriteRune('…')
			}
			break
		}
		out.WriteRune(r)
		cur += rw
	}
	return out.String()
}

// padDisplayWidth 按终端实际显示列宽截断并右侧补齐空格（严禁使用 fmt %-Ns 误算宽字符列宽）。
func padDisplayWidth(s string, width int) string {
	if width <= 0 {
		return ""
	}
	clean := truncateDisplayWidth(sanitizeSingleLine(s), width)
	w := displayWidth(clean)
	if w >= width {
		return clean
	}
	return clean + strings.Repeat(" ", width-w)
}

// visibleDisplayWidth 计算剔除 ANSI CSI 控制序列后的实际终端显示列宽。
func visibleDisplayWidth(s string) int {
	w := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && !(s[j] >= 0x40 && s[j] <= 0x7e) {
				j++
			}
			if j < len(s) {
				i = j + 1
				continue
			}
			break
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		w += runeDisplayWidth(r)
		i += size
	}
	return w
}

// truncateANSI 在保留 ANSI SGR 样式序列的前提下，将单行文本严格截断到 <= maxWidth 显示列。
func truncateANSI(s string, maxWidth int) string {
	if maxWidth <= 0 {
		return ""
	}
	if visibleDisplayWidth(s) <= maxWidth {
		return s
	}
	var out strings.Builder
	out.Grow(len(s))
	cur := 0
	styled := false
	limit := maxWidth - 1
	if maxWidth < 2 {
		limit = maxWidth
	}
	for i := 0; i < len(s); {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && !(s[j] >= 0x40 && s[j] <= 0x7e) {
				j++
			}
			if j < len(s) {
				seq := s[i : j+1]
				out.WriteString(seq)
				styled = seq != "\x1b[0m" && seq != "\x1b[m"
				i = j + 1
				continue
			}
			break
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		rw := runeDisplayWidth(r)
		if cur+rw > limit {
			if maxWidth >= 2 {
				out.WriteRune('…')
			}
			break
		}
		out.WriteRune(r)
		cur += rw
		i += size
	}
	if styled {
		out.WriteString("\x1b[0m")
	}
	return out.String()
}

// stripANSI 移除全部 CSI 样式序列。
func stripANSI(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] != 0x1b {
			b.WriteByte(s[i])
			i++
			continue
		}
		i += 2 // 跳过 ESC [
		for i < len(s) && !(s[i] >= 0x40 && s[i] <= 0x7e) {
			i++
		}
		i++
	}
	return b.String()
}

// sliceColumns 截取纯文本 [from, from+width) 显示列；被边界切开的宽字符以空格填充，结果恒为 width 列。
func sliceColumns(plain string, from, width int) string {
	var b strings.Builder
	col, used := 0, 0
	for _, r := range plain {
		rw := runeDisplayWidth(r)
		start, end := col, col+rw
		col = end
		if end <= from || rw == 0 {
			continue
		}
		if start >= from+width {
			break
		}
		if start < from || end > from+width {
			part := min(end, from+width) - max(start, from)
			b.WriteString(strings.Repeat(" ", part))
			used += part
			continue
		}
		b.WriteRune(r)
		used += rw
	}
	return b.String() + strings.Repeat(" ", max(0, width-used))
}

// padOrTruncateANSI 将含 ANSI 序列的单行文本严格对齐到精确 width 显示列（超宽截断，不足补空格）。
func padOrTruncateANSI(s string, width int) string {
	if width <= 0 {
		return ""
	}
	// 移除可能潜入的原始换行，杜绝意外断行破坏面板高度
	if strings.ContainsAny(s, "\r\n") {
		s = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ").Replace(s)
	}
	t := truncateANSI(s, width)
	vw := visibleDisplayWidth(t)
	if vw < width {
		return t + strings.Repeat(" ", width-vw)
	}
	return t
}

const (
	noLineStart = "，。、；：！？）》】」』”’,.;:!?)]}…"
	noLineEnd   = "（《【「『“‘([{"
)

// canBreakBetween 判定 prev 与 next 之间是否允许折行：空白后、宽字符两侧可断，但标点不落行首、开括号不落行尾。
func canBreakBetween(prev, next rune) bool {
	if prev == ' ' {
		return true
	}
	if strings.ContainsRune(noLineStart, next) || strings.ContainsRune(noLineEnd, prev) {
		return false
	}
	return runeDisplayWidth(prev) == 2 || runeDisplayWidth(next) == 2
}

// wrapDisplayWidth 按显示列宽折行多段正文：每行严格 <= width，西文单词尽量不拆分，CJK 遵循基本避头尾。
func wrapDisplayWidth(text string, width int) []string {
	if width <= 0 {
		return nil
	}
	var out []string
	for _, raw := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		var line []rune
		lineW, breakAt, hasInk := 0, 0, false // hasInk 为 false 时不在缩进处断行
		flush := func(end int) {
			out = append(out, strings.TrimRight(string(line[:end]), " "))
			rest := line[end:]
			for len(rest) > 0 && rest[0] == ' ' {
				rest = rest[1:]
			}
			line = append([]rune(nil), rest...)
			lineW, breakAt, hasInk = displayWidth(string(line)), 0, len(line) > 0
		}
		for _, r := range sanitizeSingleLine(raw) {
			rw := runeDisplayWidth(r)
			if rw > width {
				continue
			}
			if n := len(line); hasInk && canBreakBetween(line[n-1], r) {
				breakAt = n
			}
			for lineW+rw > width && len(line) > 0 {
				if breakAt > 0 {
					flush(breakAt)
				} else {
					flush(len(line))
				}
			}
			line = append(line, r)
			lineW += rw
			hasInk = hasInk || r != ' '
		}
		out = append(out, strings.TrimRight(string(line), " "))
	}
	return out
}

func clampInt(v, lo, hi int) int {
	if hi < lo {
		return lo
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
