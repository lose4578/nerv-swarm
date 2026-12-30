package clitui

import (
	"image/color"
	"strings"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// 本文件是 Z 轴引擎：管理悬浮卡层栈，用 Lip Gloss 的 Layer / Compositor 把
// 「底层画面 → 幕布 → 投影 → 悬浮卡」逐层合成，并把鼠标事件隔离在最顶层。

type layerKind int

const (
	layerMap      layerKind = iota // 全局总览图（算力拓扑树 / 节点能力矩阵）
	layerMemory                    // 论坛与记忆（论坛帖子 / 项目活记忆双子页）
	layerInbox                     // 待人工介入队列（Arbiter 升级项）
	layerPalette                   // 中文操作菜单
	layerRoom                      // 会议室详情悬浮卡（盲评立场 + 人机异步讨论流）
	layerDebate                    // 异构盲评对比大卡（无关联 room 的旧 debate 兼容）
	layerArtifact                  // Artifact / Spill 归档原文阅读浮层
	layerDiff                      // Worktree Unified Diff 着色阅读浮层
	layerStar                      // 本群协作星图
	layerDetail                    // 单个对象的沉浸式详情
	layerHelp                      // 快捷键帮助
	layerForm                      // 行动表单与二次确认
)

// maxLayers 是悬浮层上限，连同底层工作台共三层（Z=0 / +1 / +2）。
const maxLayers = 2

// cardScale 是宽屏下各类大卡占屏幕的宽高百分比；表单按内容定高，不在此列。
var cardScale = map[layerKind][2]int{
	layerMap:      {90, 86},
	layerMemory:   {88, 84},
	layerInbox:    {70, 78},
	layerPalette:  {68, 72},
	layerRoom:     {88, 84},
	layerDebate:   {88, 84},
	layerArtifact: {86, 84},
	layerDiff:     {90, 86},
	layerStar:     {88, 84},
	layerDetail:   {80, 82},
	layerHelp:     {68, 82},
}

// overlayLayer 是层栈中的一张悬浮卡：内容状态 + 最近一次渲染留下的命中区（屏幕绝对坐标）。
type overlayLayer struct {
	kind   layerKind
	tone   uiTone
	scroll int // 只读正文、右栏详情或表单的滚动行
	pane   int // 双栏大卡的焦点：0 左栏，1 右栏

	subject  any // 详情、盲评或会议室大卡正在查看的对象，随快照刷新
	room     *roomViewState
	artifact *artifactViewState
	diff     *diffViewState
	form     formState
	palette  paletteState

	rect     uiRect
	closeHit uiRect
	keys     []keyHit
	rows     []hitRect
	panes    [2]uiRect
}

func (m *BoardTUIModel) top() *overlayLayer {
	if len(m.layers) == 0 {
		return nil
	}
	return m.layers[len(m.layers)-1]
}

// pushLayer 将悬浮卡叠到最前；层栈已满时替换最顶层，保证 Z 轴恒不超过三层。
func (m *BoardTUIModel) pushLayer(ly *overlayLayer) {
	m.stopFilter()
	if len(m.layers) == maxLayers {
		m.layers = m.layers[:maxLayers-1]
	}
	m.layers = append(m.layers, ly)
}

// openCard 直达一张 Z=+1 大卡：已有其他大卡时直接替换，不继续堆叠。
func (m *BoardTUIModel) openCard(ly *overlayLayer) {
	m.layers = nil
	m.pushLayer(ly)
}

// popLayer 退回上一层。
func (m *BoardTUIModel) popLayer() {
	m.stopFilter()
	m.layers = m.layers[:len(m.layers)-1]
}

// ---------- 合成 ----------

// composeLayers 自下而上叠放全部悬浮卡。每叠一层，其下方已合成的画面整体再暗一级，纵深由此逐层可见。
func (m *BoardTUIModel) composeLayers(frame string) string {
	for _, ly := range m.layers {
		card := m.renderLayer(ly) // 先渲染以确定卡片矩形
		frame = m.floatCard(frame, card, ly.rect)
	}
	if m.toast.level != toastNone {
		// 提示是当前操作的即时反馈，始终保持原色并浮在最前（占用已被压暗的底栏行）
		toast := lipgloss.NewLayer(m.renderToast(m.width)).Y(m.height - 1).Z(1)
		frame = m.composite(lipgloss.NewLayer(frame), toast)
	}
	rows := strings.Split(frame, "\n")
	for i := range rows {
		rows[i] = padOrTruncateANSI(rows[i], m.width)
	}
	return strings.Join(rows, "\n")
}

const (
	shadowW = 2
	shadowH = 1
)

func (m *BoardTUIModel) floatCard(under, card string, r uiRect) string {
	backdrop := m.theme.fade(under, m.width, m.height)
	rows := strings.Split(stripANSI(backdrop), "\n")
	// 投影不是实心色块：保留底下的文字轮廓，只换成更深的底色
	cast := func(s uiRect) *lipgloss.Layer {
		var lines []string
		for y := s.y; y < min(s.y+s.h, m.height); y++ {
			lines = append(lines, m.theme.shadow.Render(sliceColumns(rows[y], s.x, s.w)))
		}
		return lipgloss.NewLayer(strings.Join(lines, "\n")).X(s.x).Y(s.y).Z(1)
	}
	return m.composite(
		lipgloss.NewLayer(backdrop),
		cast(uiRect{r.x + r.w, r.y + shadowH, shadowW, r.h}),
		cast(uiRect{r.x + shadowW, r.y + r.h, r.w - shadowW, shadowH}),
		lipgloss.NewLayer(card).X(r.x).Y(r.y).Z(2),
	)
}

// composite 将各图层合成到与终端等大的画布上，越界部分由画布精确裁剪。
func (m *BoardTUIModel) composite(layers ...*lipgloss.Layer) string {
	return lipgloss.NewCanvas(m.width, m.height).Compose(lipgloss.NewCompositor(layers...)).Render()
}

// fade 将整帧画面向幕布色渐隐：保留文字与色相轮廓，去掉加粗与高亮底色的抢眼程度。
func (t tuiTheme) fade(frame string, w, h int) string {
	canvas := lipgloss.NewCanvas(w, h).Compose(lipgloss.NewLayer(frame))
	for y := range h {
		for x := range w {
			c := canvas.CellAt(x, y)
			if c.IsZero() {
				continue // 宽字符的后半格
			}
			if c.Style.Fg == nil {
				c.Style.Fg = t.veilText
			} else {
				c.Style.Fg = mixColor(c.Style.Fg, t.veil, 0.5)
			}
			if c.Style.Bg != nil {
				c.Style.Bg = mixColor(c.Style.Bg, t.veil, 0.75)
			}
			c.Style.Attrs = 0
		}
	}
	return canvas.Render()
}

// mixColor 返回 from 向 to 靠拢 ratio 比例后的颜色。
func mixColor(from, to color.Color, ratio float64) color.Color {
	r1, g1, b1, _ := from.RGBA()
	r2, g2, b2, _ := to.RGBA()
	mix := func(a, b uint32) uint8 { return uint8((float64(a)*(1-ratio) + float64(b)*ratio) / 257) }
	return color.RGBA{R: mix(r1, r2), G: mix(g1, g2), B: mix(b1, b2), A: 0xff}
}

// ---------- 卡片几何与外框 ----------

// cardSize 返回大卡尺寸：宽屏按百分比，中窄屏铺开并留 1–2 列边距。
func (m *BoardTUIModel) cardSize(kind layerKind) (w, h int) {
	switch m.tier() {
	case layoutWide:
		scale := cardScale[kind]
		w, h = m.width*scale[0]/100, m.height*scale[1]/100
	case layoutMedium:
		w, h = m.width-6, m.height-4
	default:
		w, h = m.width-2, m.height-3
	}
	return w, clampInt(h, 5, m.height-1)
}

// placeCard 将卡片居中放置；末行始终留给投影与操作反馈。
func (m *BoardTUIModel) placeCard(ly *overlayLayer, w, h int) {
	x, y := (m.width-w)/2, max(0, (m.height-1-h)/2)
	ly.rect = uiRect{x, y, w, h}
	const closeW = 12 // 「 [Esc 返回] 」
	ly.closeHit = uiRect{x + w - 2 - closeW, y, closeW, 1}
	ly.keys, ly.rows, ly.panes = nil, nil, [2]uiRect{}
}

// cardFoot 排布卡片底部按钮并登记点击区，返回按钮行。
func (m *BoardTUIModel) cardFoot(ly *overlayLayer, actions []keyAction) []string {
	t := m.theme
	actions = append(actions, keyAction{key: "esc", hint: "Esc", label: "返回上一层"})
	lines, hits := flowButtons(actions, ly.rect.w-4, func(a keyAction, _ int) string {
		if a.key == "esc" {
			return t.strong(toneWarn).Render(a.button())
		}
		return t.strong(ly.tone).Render(a.button())
	})
	for _, h := range hits {
		h.x += ly.rect.x + 2
		h.y += ly.rect.y + ly.rect.h - 1 - len(lines)
		ly.keys = append(ly.keys, h)
	}
	return lines
}

// cardBodyRows 返回扣除边框、分隔线与按钮后可供正文使用的行数。
func (ly *overlayLayer) cardBodyRows(foot []string) int { return max(1, ly.rect.h-3-len(foot)) }

// cardBox 套上带面包屑与「[Esc 返回]」的主色圆角外框。
func (m *BoardTUIModel) cardBox(ly *overlayLayer, body, foot []string, scroll scrollInfo, scrollFrom int) string {
	lines := make([]string, 0, ly.rect.h-2)
	for i := range ly.cardBodyRows(foot) {
		ln := ""
		if i < len(body) {
			ln = " " + body[i]
		}
		lines = append(lines, ln)
	}
	lines = append(lines, m.theme.inactiveBorder.Render(strings.Repeat("─", ly.rect.w-2)))
	for _, ln := range foot {
		lines = append(lines, " "+ln)
	}
	const badgeRoom = 18 // 边角、右上角返回按钮与标题两侧留白
	return renderPanelBox(m.theme, panelBoxOpts{
		title: fitCrumb(m.layerCrumb(ly), ly.rect.w-badgeRoom), badge: "[Esc 返回]", badgeTone: toneWarn, footer: scroll.percent(), lines: lines,
		width: ly.rect.w, height: ly.rect.h, focused: true, modal: true, tone: ly.tone, scroll: scroll, scrollFrom: scrollFrom,
	})
}

// readerCard 渲染「固定表头 + 可滚动正文 + 按钮」的只读卡片。
func (m *BoardTUIModel) readerCard(ly *overlayLayer, head, body []string, actions []keyAction) string {
	foot := m.cardFoot(ly, actions)
	viewH := max(1, ly.cardBodyRows(foot)-len(head))
	maxScroll := max(0, len(body)-viewH)
	ly.scroll = clampInt(ly.scroll, 0, maxScroll)
	view := body[ly.scroll:min(len(body), ly.scroll+viewH)]
	return m.cardBox(ly, append(head, view...), foot, scrollInfo{ly.scroll, viewH, len(body)}, len(head))
}

func (m *BoardTUIModel) renderLayer(ly *overlayLayer) string {
	if ly.kind == layerForm {
		return m.renderFormCard(ly)
	}
	w, h := m.cardSize(ly.kind)
	m.placeCard(ly, w, h)
	switch ly.kind {
	case layerMap, layerStar:
		return m.renderListCard(ly)
	case layerMemory:
		if m.inForumThreadDetail() {
			return m.renderVNextForumDetailCard(ly)
		}
		return m.renderListCard(ly)
	case layerPalette:
		return m.renderPaletteCard(ly)
	case layerInbox:
		return m.renderVNextInboxCard(ly)
	case layerRoom:
		return m.renderVNextRoomCard(ly)
	case layerDebate:
		return m.renderVNextDebateCard(ly)
	case layerArtifact:
		return m.renderVNextArtifactCard(ly)
	case layerDiff:
		return m.renderVNextDiffCard(ly)
	default:
		return m.renderReaderLayer(ly)
	}
}

// ---------- 事件路由 ----------

// layerKey 处理最顶层悬浮卡的按键，绝不向下层穿透；msg 供输入类组件消费原始事件。
func (m *BoardTUIModel) layerKey(ly *overlayLayer, ks string, msg tea.Msg) tea.Cmd {
	if ks == "esc" {
		if ly.kind == layerMemory && m.inForumThreadDetail() {
			m.closeForumThreadDetail(ly)
			return nil
		}
		m.popLayer()
		return nil
	}
	switch ly.kind {
	case layerForm:
		return m.formKey(ly, ks, msg)
	case layerPalette:
		return m.paletteKey(ly, ks, msg)
	case layerInbox:
		return m.vnextInboxKey(ly, ks)
	case layerRoom:
		return m.vnextRoomCardKey(ly, ks)
	case layerMemory:
		return m.vnextForumMemoryCardKey(ly, ks)
	case layerMap, layerStar:
		return m.listCardKey(ly, ks)
	default:
		return m.readerKey(ly, ks)
	}
}

// clickLayer 将点击隔离在最顶层悬浮卡：卡外的暗化背景即「返回上一层」，卡内按元素交互。
func (m *BoardTUIModel) clickLayer(ly *overlayLayer, x, y int) tea.Cmd {
	if !ly.rect.contains(x, y) {
		m.popLayer()
		return nil
	}
	if ly.closeHit.contains(x, y) {
		if ly.kind == layerMemory && m.inForumThreadDetail() {
			m.closeForumThreadDetail(ly)
			return nil
		}
		m.popLayer()
		return nil
	}
	if key, ok := hitKey(ly.keys, x, y); ok {
		return m.layerKey(ly, key, nil)
	}
	for i, r := range ly.panes {
		if r.contains(x, y) {
			ly.pane = i
		}
	}
	index, ok := hitIndex(ly.rows, x, y)
	if !ok {
		return nil
	}
	switch ly.kind {
	case layerForm:
		return m.clickField(ly, index)
	case layerPalette:
		ly.palette.cursor = index
		return m.runPalette(ly)
	default:
		again := index == m.lists[m.layerList(ly)].cursor
		m.setCursor(m.layerList(ly), index)
		ly.scroll = 0
		if again {
			return m.layerKey(ly, "enter", nil)
		}
		return nil
	}
}

// wheelLayer 只滚动最顶层悬浮卡中指针悬停的栏。
func (m *BoardTUIModel) wheelLayer(ly *overlayLayer, x, y, step int) {
	switch {
	case !ly.rect.contains(x, y):
	case ly.panes[0].contains(x, y):
		m.lists[m.layerList(ly)].scroll.offset += step
	case ly.kind == layerPalette:
		ly.palette.scroll.offset += step
	default:
		ly.scroll += step
	}
}
