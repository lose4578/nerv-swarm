package clitui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// ANSI 控制序列常量（纯 Go 零外部 TUI 依赖，毫秒级启动）。
const (
	ansiAltScreenEnter = "\x1b[?1049h\x1b[?25l"
	ansiAltScreenExit  = "\x1b[?25h\x1b[?1049l"
	ansiClearHome      = "\x1b[H\x1b[2J"
	ansiReset          = "\x1b[0m"
	ansiBold           = "\x1b[1m"
	ansiDim            = "\x1b[2m"
	ansiReverse        = "\x1b[7m"
	ansiFgRed          = "\x1b[31m"
	ansiFgGreen        = "\x1b[32m"
	ansiFgYellow       = "\x1b[33m"
	ansiFgBlue         = "\x1b[34m"
	ansiFgMagenta      = "\x1b[35m"
	ansiFgCyan         = "\x1b[36m"
	ansiFgGray         = "\x1b[90m"
)

// TUIKeyKind 标识交互看板解析后的键盘事件类型。
type TUIKeyKind int

const (
	TUIKeyNone TUIKeyKind = iota
	TUIKeyTab1
	TUIKeyTab2
	TUIKeyTab3
	TUIKeyNextTab
	TUIKeyPrevTab
	TUIKeyDown
	TUIKeyUp
	TUIKeyNextSwarm
	TUIKeyPrevSwarm
	TUIKeyEnter
	TUIKeyRefresh
	TUIKeyQuit
)

// ParseTUIKey 将原始终端输入字节流解析为首个按键事件与消费字节数。
func ParseTUIKey(buf []byte) (TUIKeyKind, int) {
	if len(buf) == 0 {
		return TUIKeyNone, 0
	}
	b0 := buf[0]
	switch b0 {
	case 3: // Ctrl-C
		return TUIKeyQuit, 1
	case 'q', 'Q':
		return TUIKeyQuit, 1
	case '1':
		return TUIKeyTab1, 1
	case '2':
		return TUIKeyTab2, 1
	case '3':
		return TUIKeyTab3, 1
	case '\t':
		return TUIKeyNextTab, 1
	case 'j':
		return TUIKeyDown, 1
	case 'k':
		return TUIKeyUp, 1
	case ']':
		return TUIKeyNextSwarm, 1
	case '[':
		return TUIKeyPrevSwarm, 1
	case 'r', 'R':
		return TUIKeyRefresh, 1
	case '\r', '\n':
		return TUIKeyEnter, 1
	case 0x1b: // ESC 或 CSI 方向键序列
		if len(buf) == 1 {
			return TUIKeyQuit, 1
		}
		if buf[1] == '[' && len(buf) >= 3 {
			switch buf[2] {
			case 'A':
				return TUIKeyUp, 3
			case 'B':
				return TUIKeyDown, 3
			case 'C':
				return TUIKeyNextTab, 3
			case 'D':
				return TUIKeyPrevTab, 3
			case 'Z':
				return TUIKeyPrevTab, 3
			default:
				return TUIKeyNone, 3
			}
		}
		// 单独 ESC 后跟随无关字节时按退出处理
		return TUIKeyQuit, 1
	default:
		return TUIKeyNone, 1
	}
}

// BoardTUIModel 承载纯状态与 ANSI 渲染逻辑，与终端 IO 完全解耦便于单测覆盖。
type BoardTUIModel struct {
	Host            TermHostInfo
	ActiveTab       int // 0: Members & Swarms, 1: Board & Rooms, 2: Tasks & Inbox
	SelectedSwarm   string
	SwarmCursor     int
	TabScroll       [3]int
	Snapshot        BoardSnapshot
	LastErr         string
	LastRefreshTime string
}

// NewBoardTUIModel 构造初始交互看板模型。
func NewBoardTUIModel(host TermHostInfo, initialSwarm string) *BoardTUIModel {
	return &BoardTUIModel{
		Host:          host,
		SelectedSwarm: initialSwarm,
	}
}

// ApplySnapshot 更新最新快照并保持游标在有效范围内。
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
	for i, sw := range snap.Swarms {
		if sw.SwarmID == m.SelectedSwarm {
			m.SwarmCursor = i
			break
		}
	}
	if len(snap.Swarms) == 0 {
		m.SwarmCursor = 0
	} else if m.SwarmCursor >= len(snap.Swarms) {
		m.SwarmCursor = len(snap.Swarms) - 1
	}
	for t := 0; t < 3; t++ {
		if m.TabScroll[t] < 0 {
			m.TabScroll[t] = 0
		}
	}
}

// HandleKey 处理单个键盘事件，返回 (是否退出, 是否触发立即刷新)。
func (m *BoardTUIModel) HandleKey(k TUIKeyKind) (quit bool, needRefresh bool) {
	switch k {
	case TUIKeyQuit:
		return true, false
	case TUIKeyTab1:
		m.ActiveTab = 0
	case TUIKeyTab2:
		m.ActiveTab = 1
	case TUIKeyTab3:
		m.ActiveTab = 2
	case TUIKeyNextTab:
		m.ActiveTab = (m.ActiveTab + 1) % 3
	case TUIKeyPrevTab:
		m.ActiveTab = (m.ActiveTab + 2) % 3
	case TUIKeyDown:
		if m.ActiveTab == 0 && len(m.Snapshot.Swarms) > 0 {
			if m.SwarmCursor < len(m.Snapshot.Swarms)-1 {
				m.SwarmCursor++
				m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
				return false, true
			}
		}
		m.TabScroll[m.ActiveTab]++
	case TUIKeyUp:
		if m.ActiveTab == 0 && len(m.Snapshot.Swarms) > 0 && m.TabScroll[0] == 0 {
			if m.SwarmCursor > 0 {
				m.SwarmCursor--
				m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
				return false, true
			}
		} else if m.TabScroll[m.ActiveTab] > 0 {
			m.TabScroll[m.ActiveTab]--
		}
	case TUIKeyNextSwarm:
		if len(m.Snapshot.Swarms) > 1 {
			m.SwarmCursor = (m.SwarmCursor + 1) % len(m.Snapshot.Swarms)
			m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
			m.TabScroll[1] = 0
			m.TabScroll[2] = 0
			return false, true
		}
	case TUIKeyPrevSwarm:
		if len(m.Snapshot.Swarms) > 1 {
			m.SwarmCursor = (m.SwarmCursor + len(m.Snapshot.Swarms) - 1) % len(m.Snapshot.Swarms)
			m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
			m.TabScroll[1] = 0
			m.TabScroll[2] = 0
			return false, true
		}
	case TUIKeyEnter:
		if m.ActiveTab == 0 && len(m.Snapshot.Swarms) > 0 {
			m.SelectedSwarm = m.Snapshot.Swarms[m.SwarmCursor].SwarmID
			return false, true
		}
	case TUIKeyRefresh:
		return false, true
	}
	return false, false
}

// Render 按指定终端宽高渲染完整 ANSI 屏帧（以 \r\n 换行兼容 raw termios 模式）。
// 严格保证所有行在任意窄屏（含 CJK 双宽字符）下的可见列宽 <= width，零折行不顶出标题栏与标签栏。
func (m *BoardTUIModel) Render(width, height int) string {
	if width <= 0 {
		width = 80
	}
	if height <= 0 {
		height = 24
	}
	if height < 6 {
		height = 6
	}

	var b strings.Builder
	b.WriteString(ansiClearHome)

	// 1. 顶部标题与摘要栏
	summaryText := fmt.Sprintf("sw:%d ag:%d", m.Snapshot.Summary.SwarmsTotal, m.Snapshot.Summary.LiveAgents)
	if m.Snapshot.Summary.PendingCards > 0 {
		summaryText += fmt.Sprintf(" !%d", m.Snapshot.Summary.PendingCards)
	}
	if m.Snapshot.Summary.BlockedAgents > 0 {
		summaryText += fmt.Sprintf(" blk:%d", m.Snapshot.Summary.BlockedAgents)
	}
	activeSwarmLabel := sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "-"))
	refreshClock := shortClockTime(m.LastRefreshTime)
	var headerPlain string
	if width < 72 {
		headerPlain = fmt.Sprintf(" NERV[%s] %s %s %s", m.Host.Kind, activeSwarmLabel, summaryText, refreshClock)
	} else {
		headerPlain = fmt.Sprintf(" NERV Board [%s]  Swarm:%s  %s  %s", m.Host.Kind, activeSwarmLabel, summaryText, refreshClock)
	}
	b.WriteString(ansiBold + ansiFgCyan + truncateDisplayWidth(headerPlain, width) + ansiReset + "\r\n")

	// 2. 标签页切换条（窄屏自动切紧凑标签并经 ANSI 宽度硬截断防折行）
	tabs := []string{"1:Members & Swarms", "2:Board & Rooms", "3:Tasks & Inbox"}
	tabSep := "  "
	if width < 60 {
		tabs = []string{"1:Members", "2:Board", "3:Tasks&Inbox"}
		tabSep = " "
	}
	var tabBar strings.Builder
	tabBar.WriteString(" ")
	for i, label := range tabs {
		if i > 0 {
			tabBar.WriteString(tabSep)
		}
		if i == m.ActiveTab {
			tabBar.WriteString(ansiBold + ansiReverse + " " + label + " " + ansiReset)
		} else {
			tabBar.WriteString(ansiDim + "[" + label + "]" + ansiReset)
		}
	}
	b.WriteString(truncateANSI(tabBar.String(), width) + "\r\n")
	b.WriteString(ansiFgGray + strings.Repeat("─", width) + ansiReset + "\r\n")

	// 3. 错误提示行（若有）与内容区
	usedRows := 4 // 标题 + 标签栏 + 顶部分割线 + 底部提示栏
	if m.LastErr != "" {
		b.WriteString(ansiFgRed + truncateDisplayWidth(" 刷新异常: "+sanitizeSingleLine(m.LastErr), width) + ansiReset + "\r\n")
		usedRows++
	}
	bodyHeight := height - usedRows - 1
	if bodyHeight < 1 {
		bodyHeight = 1
	}

	var lines []string
	switch m.ActiveTab {
	case 0:
		lines = m.renderMembersAndSwarmsLines(width)
	case 1:
		lines = m.renderBoardAndRoomsLines(width)
	case 2:
		lines = m.renderTasksAndInboxLines(width)
	}

	scroll := m.TabScroll[m.ActiveTab]
	maxScroll := len(lines) - bodyHeight
	if maxScroll < 0 {
		maxScroll = 0
	}
	if scroll > maxScroll {
		scroll = maxScroll
		m.TabScroll[m.ActiveTab] = scroll
	}

	shown := 0
	for i := scroll; i < len(lines) && shown < bodyHeight; i++ {
		b.WriteString(truncateANSI(lines[i], width) + "\r\n")
		shown++
	}
	for shown < bodyHeight {
		b.WriteString("\r\n")
		shown++
	}

	// 4. 底部键位导航栏
	b.WriteString(ansiFgGray + strings.Repeat("─", width) + ansiReset + "\r\n")
	footer := " 1/2/3·Tab 切换视图  j/k·↑/↓ 选择滚动  [/] 切换 Swarm  r 立即刷新  q/Esc 退出"
	if width < 72 {
		footer = " 1-3/Tab 视图  j/k 滚动  [/] 切群  r 刷新  q 退出"
	}
	if maxScroll > 0 {
		footer = fmt.Sprintf("%s (%d/%d)", footer, scroll+1, maxScroll+1)
	}
	b.WriteString(ansiDim + truncateDisplayWidth(footer, width) + ansiReset)
	return b.String()
}

func (m *BoardTUIModel) renderMembersAndSwarmsLines(width int) []string {
	var lines []string
	lines = append(lines, ansiBold+truncateDisplayWidth(" Swarms（[*] 当前目录匹配置顶）", width)+ansiReset)
	if len(m.Snapshot.Swarms) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （暂无活跃 Swarm）", width)+ansiReset)
	} else {
		for i, sw := range m.Snapshot.Swarms {
			cursor := " "
			if i == m.SwarmCursor {
				cursor = ">"
			}
			cwdMark := "   "
			if sw.CWDMatched {
				cwdMark = "[*]"
			}
			title := sanitizeSingleLine(firstNonEmpty(sw.Title, sw.ProjectName, sw.ProjectID, "-"))
			alert := ""
			if sw.PendingCards > 0 {
				alert = fmt.Sprintf(" !%d", sw.PendingCards)
			}
			var row string
			if width < 80 {
				row = fmt.Sprintf(" %s %s %s r:%d w:%d b:%d%s %s",
					cursor, cwdMark, padDisplayWidth(sw.SwarmID, 14),
					sw.WorkingAgents, sw.WaitingAgents, sw.BlockedAgents, alert, title)
			} else {
				row = fmt.Sprintf(" %s %s %s proj:%s run:%d wait:%d blk:%d%s  %s",
					cursor, cwdMark, padDisplayWidth(sw.SwarmID, 16),
					padDisplayWidth(firstNonEmpty(sw.ProjectID, "-"), 12),
					sw.WorkingAgents, sw.WaitingAgents, sw.BlockedAgents, alert, title)
			}
			row = truncateDisplayWidth(row, width)
			if i == m.SwarmCursor {
				lines = append(lines, ansiBold+ansiFgCyan+row+ansiReset)
			} else {
				lines = append(lines, row)
			}
		}
	}

	lines = append(lines, "")
	agentHdr := fmt.Sprintf(" Agents（当前群: %s）", sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "全部")))
	lines = append(lines, ansiBold+truncateDisplayWidth(agentHdr, width)+ansiReset)
	if len(m.Snapshot.Agents) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （暂无已注册 Agent）", width)+ansiReset)
		return lines
	}
	nameW, roleW, hmW, stateW := 14, 11, 18, 9
	if width < 80 {
		nameW, roleW, hmW, stateW = 12, 7, 12, 8
	}
	for _, ag := range m.Snapshot.Agents {
		if m.SelectedSwarm != "" && ag.SwarmID != m.SelectedSwarm {
			continue
		}
		harnessModel := ag.Harness
		if ag.Model != "" {
			harnessModel += "/" + ag.Model
		}
		if harnessModel == "" {
			harnessModel = "-"
		}
		wt := sanitizeSingleLine(firstNonEmpty(ag.Worktree, ag.RepoID, "-"))
		cardBadge := ""
		if ag.PendingCards > 0 {
			cardBadge = fmt.Sprintf(" [待签:%d]", ag.PendingCards)
		}
		blockDetail := ""
		if ag.State == "BLOCKED" && (ag.BlockedKind != "" || ag.BlockedReason != "") {
			blockDetail = " (" + sanitizeSingleLine(firstNonEmpty(ag.BlockedReason, ag.BlockedKind)) + ")"
		}
		stateColor := colorForAgentState(ag.State)
		prefix := fmt.Sprintf("  %s %s %s ",
			padDisplayWidth(ag.Name, nameW),
			padDisplayWidth(firstNonEmpty(ag.Role, "-"), roleW),
			padDisplayWidth(harnessModel, hmW),
		)
		stateText := padDisplayWidth(ag.State, stateW)
		suffix := fmt.Sprintf(" wt:%s%s%s", wt, cardBadge, blockDetail)
		availSuffix := width - displayWidth(prefix) - displayWidth(stateText)
		line := prefix + stateColor + stateText + ansiReset
		if availSuffix > 0 {
			line += truncateDisplayWidth(suffix, availSuffix)
		}
		lines = append(lines, truncateANSI(line, width))
	}
	return lines
}

func (m *BoardTUIModel) renderBoardAndRoomsLines(width int) []string {
	var lines []string
	boardHdr := fmt.Sprintf(" Board 消息流（Swarm: %s，共 %d 条）", sanitizeSingleLine(firstNonEmpty(m.SelectedSwarm, "-")), len(m.Snapshot.Messages))
	lines = append(lines, ansiBold+truncateDisplayWidth(boardHdr, width)+ansiReset)
	if len(m.Snapshot.Messages) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （暂无板面消息）", width)+ansiReset)
	} else {
		// 最新消息按 seq 升序展示尾部最新消息更符合聊天流阅读直觉
		for _, msg := range m.Snapshot.Messages {
			doneTag := ""
			if msg.Done {
				doneTag = "[done] "
			}
			mentionTag := ""
			if len(msg.Mentions) > 0 {
				mentionTag = "@" + strings.Join(msg.Mentions, ",@") + " "
			}
			bodyOneLine := strings.Join(strings.Fields(sanitizeSingleLine(firstNonEmpty(msg.Body, msg.Title))), " ")
			var raw string
			if width < 80 {
				raw = fmt.Sprintf("  #%-3d %s %s %s%s%s",
					msg.Seq, shortHHMM(msg.CreatedAt), padDisplayWidth(msg.From, 10), doneTag, mentionTag, bodyOneLine)
			} else {
				raw = fmt.Sprintf("  #%-4d %s %s %s%s%s",
					msg.Seq, shortClockTime(msg.CreatedAt), padDisplayWidth(msg.From, 12), doneTag, mentionTag, bodyOneLine)
			}
			raw = truncateDisplayWidth(raw, width)
			if msg.Done {
				lines = append(lines, ansiFgGreen+raw+ansiReset)
			} else {
				lines = append(lines, raw)
			}
		}
	}

	lines = append(lines, "")
	roomHdr := fmt.Sprintf(" 关联会议室 Rooms（共 %d 间）", len(m.Snapshot.Rooms))
	lines = append(lines, ansiBold+truncateDisplayWidth(roomHdr, width)+ansiReset)
	if len(m.Snapshot.Rooms) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （暂无关联讨论室/盲评室）", width)+ansiReset)
		return lines
	}
	for _, rm := range m.Snapshot.Rooms {
		status := "OPEN"
		if rm.Closed {
			status = "CLOSED"
		}
		roundInfo := ""
		if rm.Round > 0 {
			roundInfo = fmt.Sprintf(" round:%d(%d/%d)", rm.Round, rm.CommittedCount, rm.VoterCount)
		}
		topic := sanitizeSingleLine(rm.Topic)
		var row string
		if width < 80 {
			row = fmt.Sprintf("  %s %s [%s] %s",
				padDisplayWidth(rm.RoomScopeRef, 16),
				padDisplayWidth(firstNonEmpty(rm.Rhythm, "-"), 11),
				status,
				topic,
			)
		} else {
			row = fmt.Sprintf("  %s %s %s%s [%s] %s",
				padDisplayWidth(rm.RoomScopeRef, 28),
				padDisplayWidth(firstNonEmpty(rm.Rhythm, "-"), 11),
				padDisplayWidth(firstNonEmpty(rm.Phase, "-"), 10),
				roundInfo,
				status,
				topic,
			)
		}
		lines = append(lines, truncateDisplayWidth(row, width))
	}
	return lines
}

func (m *BoardTUIModel) renderTasksAndInboxLines(width int) []string {
	var lines []string
	s := m.Snapshot.Summary
	tasksHdr := fmt.Sprintf(" Tasks 进度统计（总:%d  待办:%d  进行中:%d  阻塞:%d  完成:%d）",
		s.TasksTotal, s.TasksOpen, s.TasksInProg, s.TasksBlocked, s.TasksDone)
	lines = append(lines, ansiBold+truncateDisplayWidth(tasksHdr, width)+ansiReset)
	if len(m.Snapshot.Tasks) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （暂无结构化任务卡片）", width)+ansiReset)
	} else {
		for _, tk := range m.Snapshot.Tasks {
			assignee := firstNonEmpty(tk.AssigneeAgentID, "未分配")
			prio := firstNonEmpty(tk.Priority, "NORMAL")
			extra := ""
			if tk.BlockedReason != "" {
				extra = " [阻塞:" + sanitizeSingleLine(tk.BlockedReason) + "]"
			}
			var row string
			if width < 80 {
				row = fmt.Sprintf("  %s %s %s%s",
					padDisplayWidth(tk.TaskID, 8),
					padDisplayWidth(firstNonEmpty(tk.Status, "-"), 11),
					sanitizeSingleLine(tk.Title),
					extra,
				)
			} else {
				row = fmt.Sprintf("  %s %s %s %s %s%s",
					padDisplayWidth(tk.TaskID, 10),
					padDisplayWidth(firstNonEmpty(tk.Status, "-"), 11),
					padDisplayWidth(prio, 6),
					padDisplayWidth(assignee, 12),
					sanitizeSingleLine(tk.Title),
					extra,
				)
			}
			row = truncateDisplayWidth(row, width)
			switch tk.Status {
			case "DONE":
				lines = append(lines, ansiFgGreen+row+ansiReset)
			case "BLOCKED":
				lines = append(lines, ansiFgRed+row+ansiReset)
			case "IN_PROGRESS":
				lines = append(lines, ansiFgCyan+row+ansiReset)
			default:
				lines = append(lines, row)
			}
		}
	}

	lines = append(lines, "")
	inboxHdr := fmt.Sprintf(" Attention Inbox 待审批与阻塞卡（共 %d 项，待签:%d）", len(m.Snapshot.InboxCards), s.PendingCards)
	lines = append(lines, ansiBold+truncateDisplayWidth(inboxHdr, width)+ansiReset)
	if len(m.Snapshot.InboxCards) == 0 {
		lines = append(lines, ansiDim+truncateDisplayWidth("  （当前无待处理审批或阻塞卡）", width)+ansiReset)
		return lines
	}
	for _, card := range m.Snapshot.InboxCards {
		code := firstNonEmpty(card.ShortCode, card.CardID, card.ItemID)
		expLabel := ""
		if card.Expired {
			expLabel = " [已过期]"
		} else if card.ExpiresInSec > 0 {
			expLabel = fmt.Sprintf(" [剩余:%s]", formatCountdown(card.ExpiresInSec))
		}
		var row string
		if width < 80 {
			row = fmt.Sprintf("  [%s] %s %s%s",
				padDisplayWidth(code, 8),
				padDisplayWidth(firstNonEmpty(card.ActionType, card.Kind), 11),
				sanitizeSingleLine(card.Summary),
				expLabel,
			)
		} else {
			row = fmt.Sprintf("  [%s] %s %s%s",
				padDisplayWidth(code, 10),
				padDisplayWidth(firstNonEmpty(card.ActionType, card.Kind), 16),
				sanitizeSingleLine(card.Summary),
				expLabel,
			)
		}
		lines = append(lines, ansiFgYellow+truncateDisplayWidth(row, width)+ansiReset)
		if card.DirectHint != "" {
			lines = append(lines, ansiDim+truncateDisplayWidth("    -> "+sanitizeSingleLine(card.DirectHint), width)+ansiReset)
		}
	}
	return lines
}

type boardRefreshResult struct {
	gen  uint64
	snap BoardSnapshot
	err  error
}

// runBoardTUI 启动纯 Go 交互式备用屏看板，并在任何退出路径（含 SIGINT/SIGTERM/panic）保证恢复终端状态。
func runBoardTUI(
	ctx context.Context,
	streams IOStreams,
	host TermHostInfo,
	initialSwarm string,
	interval time.Duration,
	fetchFn func(context.Context, string) (BoardSnapshot, error),
	onSnapshot func(BoardSnapshot),
) error {
	var restoreTerm func()
	var termFD int
	hasTermFD := false

	if inFile, ok := streams.In.(*os.File); ok {
		fd := int(inFile.Fd())
		if restore, err := enterRawTerminal(fd); err == nil {
			restoreTerm = restore
			termFD = fd
			hasTermFD = true
		}
	}
	if !hasTermFD {
		if outFile, ok := streams.Out.(*os.File); ok {
			termFD = int(outFile.Fd())
			hasTermFD = true
		}
	}

	_, _ = io.WriteString(streams.Out, ansiAltScreenEnter)
	cleaned := false
	cleanup := func() {
		if cleaned {
			return
		}
		cleaned = true
		_, _ = io.WriteString(streams.Out, ansiAltScreenExit)
		if restoreTerm != nil {
			restoreTerm()
		}
	}
	defer cleanup()

	getSize := func() (int, int) {
		if hasTermFD {
			return queryTerminalSize(termFD)
		}
		return 100, 30
	}

	model := NewBoardTUIModel(host, initialSwarm)
	renderFrame := func() {
		w, h := getSize()
		_, _ = io.WriteString(streams.Out, model.Render(w, h))
	}

	// 首次同步拉取并立即渲染第一帧
	initSnap, initErr := fetchFn(ctx, model.SelectedSwarm)
	model.ApplySnapshot(initSnap, initErr)
	if initErr == nil && onSnapshot != nil {
		onSnapshot(initSnap)
	}
	renderFrame()

	refreshResCh := make(chan boardRefreshResult, 4)
	var (
		refreshGen      uint64
		refreshInFlight bool
		refreshCancel   context.CancelFunc
		refreshWG       sync.WaitGroup
	)
	stopRefresh := func() {
		if refreshCancel != nil {
			refreshCancel()
			refreshCancel = nil
		}
	}
	defer func() {
		stopRefresh()
		refreshWG.Wait()
	}()

	// startAsyncRefresh 将网络拉取异步置于后台协程，保证所有导航按键 0ms 响应零卡顿。
	startAsyncRefresh := func(preempt bool) {
		if refreshInFlight && !preempt {
			return
		}
		if preempt {
			stopRefresh()
		}
		refreshGen++
		gen := refreshGen
		targetSwarm := model.SelectedSwarm
		rCtx, cancel := context.WithCancel(ctx)
		refreshCancel = cancel
		refreshInFlight = true
		refreshWG.Add(1)
		go func() {
			defer refreshWG.Done()
			defer cancel()
			snap, err := fetchFn(rCtx, targetSwarm)
			select {
			case refreshResCh <- boardRefreshResult{gen: gen, snap: snap, err: err}:
			case <-rCtx.Done():
			}
		}()
	}

	keyCh := make(chan TUIKeyKind, 32)
	eofCh := make(chan struct{}, 1)
	if streams.In != nil {
		go func() {
			buf := make([]byte, 32)
			for {
				n, err := streams.In.Read(buf)
				if n > 0 {
					data := buf[:n]
					for len(data) > 0 {
						k, consumed := ParseTUIKey(data)
						if consumed <= 0 {
							break
						}
						data = data[consumed:]
						if k == TUIKeyNone {
							continue
						}
						select {
						case keyCh <- k:
						case <-ctx.Done():
							return
						}
						if k == TUIKeyQuit {
							return
						}
					}
				}
				if err != nil {
					select {
					case eofCh <- struct{}{}:
					default:
					}
					return
				}
			}
		}()
	}

	resizeCh := make(chan os.Signal, 2)
	notifyResizeSignal(resizeCh)
	defer signal.Stop(resizeCh)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	handleKey := func(key TUIKeyKind) bool {
		quit, needRefresh := model.HandleKey(key)
		if quit {
			return true
		}
		// 立即用缓存快照重绘，再按需异步触发后台刷新
		renderFrame()
		if needRefresh {
			startAsyncRefresh(true)
		}
		return false
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-eofCh:
			// 非真实终端输入流读到 EOF（例如单测注入有限按键序列）时，先排空已缓冲按键再干净退出
			for draining := true; draining; {
				select {
				case key := <-keyCh:
					if handleKey(key) {
						return nil
					}
				default:
					draining = false
				}
			}
			if restoreTerm == nil {
				return nil
			}
			eofCh = nil
		case <-resizeCh:
			renderFrame()
		case <-ticker.C:
			startAsyncRefresh(false)
		case res := <-refreshResCh:
			if res.gen != refreshGen {
				continue
			}
			refreshInFlight = false
			if res.err != nil && (errors.Is(res.err, context.Canceled) || ctx.Err() != nil) {
				continue
			}
			model.ApplySnapshot(res.snap, res.err)
			if res.err == nil && onSnapshot != nil {
				onSnapshot(res.snap)
			}
			renderFrame()
		case key := <-keyCh:
			if handleKey(key) {
				return nil
			}
		}
	}
}

func colorForAgentState(state string) string {
	switch state {
	case "RUNNING":
		return ansiBold + ansiFgGreen
	case "WAITING":
		return ansiFgCyan
	case "BLOCKED":
		return ansiBold + ansiFgYellow
	case "DEAD":
		return ansiFgRed
	default:
		return ansiFgGray
	}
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
	for _, r := range s {
		rw := runeDisplayWidth(r)
		if cur+rw > maxWidth-1 {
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

// padDisplayWidth 按终端实际显示列宽截断并右侧补齐空格（严禁使用 fmt %-Ns 按 rune 数误算宽字符列宽）。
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
				styled = seq != ansiReset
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
		out.WriteString(ansiReset)
	}
	return out.String()
}
