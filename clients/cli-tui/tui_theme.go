package clitui

import (
	"fmt"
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
	tuiIconCursor  = "▸"
	tuiIconLive    = "●"
	tuiIconPoll    = "○"
	tuiIconNodeOn  = "●"
	tuiIconNodeOff = "○"
)

// tuiTheme 定义透明底自适应 Superfile 视觉样式体系（不写死深色整页背景，自然融入宿主终端配色）。
type tuiTheme struct {
	isDark bool

	// 边框与标题样式
	activeBorder   lipgloss.Style
	inactiveBorder lipgloss.Style
	dangerBorder   lipgloss.Style
	warnBorder     lipgloss.Style
	activeTitle    lipgloss.Style
	inactiveTitle  lipgloss.Style
	dangerTitle    lipgloss.Style
	warnTitle      lipgloss.Style

	// 语义前景色
	brand      lipgloss.Style
	accent     lipgloss.Style
	muted      lipgloss.Style
	subtle     lipgloss.Style
	text       lipgloss.Style
	boldText   lipgloss.Style
	running    lipgloss.Style
	waiting    lipgloss.Style
	blocked    lipgloss.Style
	dead       lipgloss.Style
	done       lipgloss.Style
	live       lipgloss.Style
	poll       lipgloss.Style
	alertBadge lipgloss.Style

	// 交互行与标签样式
	selectedRow lipgloss.Style
	tabActive   lipgloss.Style
	tabInactive lipgloss.Style
	keyHint     lipgloss.Style
	keyDesc     lipgloss.Style
	sectionHdr  lipgloss.Style

	// Toast 样式
	toastInfo lipgloss.Style
	toastOK   lipgloss.Style
	toastWarn lipgloss.Style
	toastErr  lipgloss.Style
}

func newTUITheme(isDark bool) tuiTheme {
	ld := lipgloss.LightDark(isDark)

	cAccent := ld(lipgloss.Color("#0284C7"), lipgloss.Color("#38BDF8"))
	cAccentSoft := ld(lipgloss.Color("#0369A1"), lipgloss.Color("#7DD3FC"))
	cInactiveBorder := ld(lipgloss.Color("#94A3B8"), lipgloss.Color("#475569"))
	cMuted := ld(lipgloss.Color("#64748B"), lipgloss.Color("#94A3B8"))
	cSubtle := ld(lipgloss.Color("#94A3B8"), lipgloss.Color("#64748B"))
	cGreen := ld(lipgloss.Color("#059669"), lipgloss.Color("#34D399"))
	cCyan := ld(lipgloss.Color("#0891B2"), lipgloss.Color("#22D3EE"))
	cYellow := ld(lipgloss.Color("#D97706"), lipgloss.Color("#FBBF24"))
	cRed := ld(lipgloss.Color("#DC2626"), lipgloss.Color("#F87171"))
	cAlertBg := ld(lipgloss.Color("#DC2626"), lipgloss.Color("#B91C1C"))
	cAlertFg := lipgloss.Color("#FFFFFF")
	cSelBg := ld(lipgloss.Color("#E0F2FE"), lipgloss.Color("#1E293B"))
	cSelFg := ld(lipgloss.Color("#0C4A6E"), lipgloss.Color("#F0F9FF"))
	cTabBg := ld(lipgloss.Color("#0284C7"), lipgloss.Color("#0EA5E9"))
	cTabFg := lipgloss.Color("#FFFFFF")

	return tuiTheme{
		isDark: isDark,

		activeBorder:   lipgloss.NewStyle().Foreground(cAccent),
		inactiveBorder: lipgloss.NewStyle().Foreground(cInactiveBorder),
		dangerBorder:   lipgloss.NewStyle().Foreground(cRed),
		warnBorder:     lipgloss.NewStyle().Foreground(cYellow),
		activeTitle:    lipgloss.NewStyle().Bold(true).Foreground(cAccent),
		inactiveTitle:  lipgloss.NewStyle().Bold(true).Foreground(cMuted),
		dangerTitle:    lipgloss.NewStyle().Bold(true).Foreground(cRed),
		warnTitle:      lipgloss.NewStyle().Bold(true).Foreground(cYellow),

		brand:      lipgloss.NewStyle().Bold(true).Foreground(cAccent),
		accent:     lipgloss.NewStyle().Foreground(cAccentSoft),
		muted:      lipgloss.NewStyle().Foreground(cMuted),
		subtle:     lipgloss.NewStyle().Foreground(cSubtle),
		text:       lipgloss.NewStyle(),
		boldText:   lipgloss.NewStyle().Bold(true),
		running:    lipgloss.NewStyle().Bold(true).Foreground(cGreen),
		waiting:    lipgloss.NewStyle().Foreground(cCyan),
		blocked:    lipgloss.NewStyle().Bold(true).Foreground(cYellow),
		dead:       lipgloss.NewStyle().Foreground(cRed),
		done:       lipgloss.NewStyle().Foreground(cGreen),
		live:       lipgloss.NewStyle().Bold(true).Foreground(cGreen),
		poll:       lipgloss.NewStyle().Foreground(cMuted),
		alertBadge: lipgloss.NewStyle().Bold(true).Foreground(cAlertFg).Background(cAlertBg),

		selectedRow: lipgloss.NewStyle().Bold(true).Foreground(cSelFg).Background(cSelBg),
		tabActive:   lipgloss.NewStyle().Bold(true).Foreground(cTabFg).Background(cTabBg),
		tabInactive: lipgloss.NewStyle().Foreground(cMuted),
		keyHint:     lipgloss.NewStyle().Bold(true).Foreground(cAccent),
		keyDesc:     lipgloss.NewStyle().Foreground(cMuted),
		sectionHdr:  lipgloss.NewStyle().Bold(true).Foreground(cAccentSoft),

		toastInfo: lipgloss.NewStyle().Bold(true).Foreground(cCyan),
		toastOK:   lipgloss.NewStyle().Bold(true).Foreground(cGreen),
		toastWarn: lipgloss.NewStyle().Bold(true).Foreground(cYellow),
		toastErr:  lipgloss.NewStyle().Bold(true).Foreground(cRed),
	}
}

func (t tuiTheme) agentStateGlyph(state string) string {
	switch state {
	case "RUNNING":
		return t.running.Render(tuiIconRunning)
	case "WAITING":
		return t.waiting.Render(tuiIconWaiting)
	case "BLOCKED":
		return t.blocked.Render(tuiIconBlocked)
	case "DEAD":
		return t.dead.Render(tuiIconDead)
	default:
		return t.muted.Render(tuiIconPoll)
	}
}

func (t tuiTheme) agentStateLabel(state string) string {
	switch state {
	case "RUNNING":
		return t.running.Render(tuiIconRunning + " RUN")
	case "WAITING":
		return t.waiting.Render(tuiIconWaiting + " WAIT")
	case "BLOCKED":
		return t.blocked.Render(tuiIconBlocked + " BLK")
	case "DEAD":
		return t.dead.Render(tuiIconDead + " DEAD")
	default:
		return t.muted.Render(tuiIconPoll + " " + firstNonEmpty(state, "UNK"))
	}
}

func (t tuiTheme) taskStatusStyle(status string) lipgloss.Style {
	switch status {
	case "DONE":
		return t.done
	case "BLOCKED":
		return t.dead
	case "IN_PROGRESS":
		return t.waiting
	default:
		return t.text
	}
}

type panelBoxOpts struct {
	title       string
	badge       string
	footer      string
	lines       []string
	width       int
	height      int
	focused     bool
	borderStyle *lipgloss.Style
	titleStyle  *lipgloss.Style
}

// renderPanelBox 渲染仿 Superfile 圆角面板（标题内嵌于顶框线，严格保证宽 == width 且高 == height，零折行）。
func renderPanelBox(theme tuiTheme, opts panelBoxOpts) string {
	w := opts.width
	h := opts.height
	if w < 4 {
		w = 4
	}
	if h < 3 {
		h = 3
	}

	bdr := lipgloss.RoundedBorder()
	borderSt := theme.inactiveBorder
	titleSt := theme.inactiveTitle
	if opts.focused {
		borderSt = theme.activeBorder
		titleSt = theme.activeTitle
	}
	if opts.borderStyle != nil {
		borderSt = *opts.borderStyle
	}
	if opts.titleStyle != nil {
		titleSt = *opts.titleStyle
	}

	innerW := w - 2
	topLine := buildBorderLine(bdr.TopLeft, bdr.Top, bdr.TopRight, opts.title, opts.badge, innerW, borderSt, titleSt, theme.muted)
	botLine := buildBorderLine(bdr.BottomLeft, bdr.Bottom, bdr.BottomRight, "", opts.footer, innerW, borderSt, theme.muted, theme.subtle)

	leftEdge := borderSt.Render(bdr.Left)
	rightEdge := borderSt.Render(bdr.Right)

	bodyRows := h - 2
	out := make([]string, 0, h)
	out = append(out, topLine)
	for i := 0; i < bodyRows; i++ {
		var content string
		if i < len(opts.lines) {
			content = opts.lines[i]
		}
		out = append(out, leftEdge+padOrTruncateANSI(content, innerW)+rightEdge)
	}
	out = append(out, botLine)
	return strings.Join(out, "\n")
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
	if rfc3339 == "" {
		return "--:--:--"
	}
	t, err := time.Parse(time.RFC3339, rfc3339)
	if err != nil {
		if len(rfc3339) >= 19 {
			return rfc3339[11:19]
		}
		return rfc3339
	}
	return t.Local().Format("15:04:05")
}

func shortHHMM(rfc3339 string) string {
	clock := shortClockTime(rfc3339)
	if len(clock) >= 5 {
		return clock[:5]
	}
	return clock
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

// sanitizeSingleLine 折叠换行与制表符为空格并移除控制字符，避免多行内容或原始 ESC 破坏单行布局。
func sanitizeSingleLine(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '\r' || r == '\n' || r == '\t':
			b.WriteByte(' ')
		case r < 0x20 || (r >= 0x7f && r < 0xa0):
			continue
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// runeDisplayWidth 计算单个 Unicode 字符在终端中的实际显示列宽（0：控制/组合符；2：CJK/全角/Emoji；1：常规窄字符）。
func runeDisplayWidth(r rune) int {
	if r < 0x20 || (r >= 0x7f && r < 0xa0) {
		return 0
	}
	if unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) || unicode.Is(unicode.Cf, r) {
		return 0
	}
	if isWideRune(r) {
		return 2
	}
	return 1
}

func isWideRune(r rune) bool {
	if unicode.Is(unicode.Han, r) {
		return true
	}
	return (r >= 0x1100 && r <= 0x115f) ||
		r == 0x2329 || r == 0x232a ||
		(r >= 0x2e80 && r <= 0x303e) ||
		(r >= 0x3040 && r <= 0x33ff) ||
		(r >= 0x3400 && r <= 0x4dbf) ||
		(r >= 0x4e00 && r <= 0xa4cf) ||
		(r >= 0xa960 && r <= 0xa97c) ||
		(r >= 0xac00 && r <= 0xd7a3) ||
		(r >= 0xf900 && r <= 0xfaff) ||
		(r >= 0xfe10 && r <= 0xfe19) ||
		(r >= 0xfe30 && r <= 0xfe6f) ||
		(r >= 0xff00 && r <= 0xff60) ||
		(r >= 0xffe0 && r <= 0xffe6) ||
		(r >= 0x1f300 && r <= 0x1faff) ||
		(r >= 0x20000 && r <= 0x2fffd) ||
		(r >= 0x30000 && r <= 0x3fffd)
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

// wrapDisplayWidth 按 CJK 显示列宽折行多段正文，确保每行严格 <= width，用于详情面板与 Modal 渲染。
func wrapDisplayWidth(text string, width int) []string {
	if width <= 0 {
		return nil
	}
	text = strings.ReplaceAll(text, "\r\n", "\n")
	rawLines := strings.Split(text, "\n")
	var out []string
	for _, raw := range rawLines {
		if raw == "" {
			out = append(out, "")
			continue
		}
		var cur strings.Builder
		curW := 0
		for _, r := range raw {
			if r == '\t' {
				r = ' '
			}
			if r < 0x20 || (r >= 0x7f && r < 0xa0) {
				continue
			}
			rw := runeDisplayWidth(r)
			if curW+rw > width && curW > 0 {
				out = append(out, cur.String())
				cur.Reset()
				curW = 0
			}
			if rw > width {
				continue
			}
			cur.WriteRune(r)
			curW += rw
		}
		out = append(out, cur.String())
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
