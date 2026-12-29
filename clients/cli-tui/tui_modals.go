package clitui

import (
	"strings"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// 本文件是通用悬浮表单层引擎：主对话、发起新蜂群与停群二次确认共用同一种悬浮表单，
// 可叠在底层工作台或任意 Z=+1 大卡之上。

type fieldKind int

const (
	fieldInput fieldKind = iota
	fieldArea
	fieldChoice
)

type formField struct {
	kind    fieldKind
	label   string
	input   textinput.Model
	area    textarea.Model
	options []string
	choice  int
	when    string // 非空时仅在首个字段取该值时显示
}

func (f *formField) value() string {
	switch f.kind {
	case fieldArea:
		return strings.TrimSpace(f.area.Value())
	case fieldChoice:
		return f.options[f.choice]
	default:
		return strings.TrimSpace(f.input.Value())
	}
}

func (f *formField) setFocus(on bool) tea.Cmd {
	switch {
	case f.kind == fieldArea && on:
		return f.area.Focus()
	case f.kind == fieldArea:
		f.area.Blur()
	case f.kind == fieldInput && on:
		return f.input.Focus()
	case f.kind == fieldInput:
		f.input.Blur()
	}
	return nil
}

// formState 是表单卡的内容：submit 返回错误文案时保持卡片与已输入内容。
type formState struct {
	title      string
	intro      func(d *docBuilder)
	fields     []formField
	focus      int
	quick      bool // 字段均为可选补充：任意单行字段按 Enter 直接提交
	submitText string
	submit     func(v []string) (tea.Cmd, string)
	errText    string
}

func (f *formState) visible(i int) bool {
	return f.fields[i].when == "" || f.fields[i].when == f.fields[0].value()
}

func (f *formState) visibleCount() int {
	n := 0
	for i := range f.fields {
		if f.visible(i) {
			n++
		}
	}
	return n
}

func (f *formState) focusOn(i int) tea.Cmd {
	f.fields[f.focus].setFocus(false)
	f.focus = i
	return f.fields[i].setFocus(true)
}

func (f *formState) moveFocus(delta int) tea.Cmd {
	next := f.focus
	for {
		next = (next + delta + len(f.fields)) % len(f.fields)
		if f.visible(next) {
			return f.focusOn(next)
		}
	}
}

// enterSubmits 判断在当前字段按 Enter 是直接提交还是前往下一项。
func (f *formState) enterSubmits() bool {
	if f.quick {
		return true
	}
	for i := f.focus + 1; i < len(f.fields); i++ {
		if f.visible(i) {
			return false
		}
	}
	return true
}

func newConfiguredTextInput(placeholder string, limit int, isDark bool) textinput.Model {
	ti := textinput.New()
	ti.Prompt = ""
	ti.Placeholder = placeholder
	ti.CharLimit = limit
	ti.SetStyles(textinput.DefaultStyles(isDark))
	return ti
}

// inputView 按列宽渲染单行输入框。textinput 设宽后按「列宽」切片「字符」来填充占位符，
// 中文占位符会因此混入 NUL，故空值时不设宽，由外层统一补齐；重设光标使视口按新宽度重算。
func inputView(ti *textinput.Model, w int) string {
	if ti.Value() == "" {
		w = 0
	}
	ti.SetWidth(w)
	ti.SetCursor(ti.Position())
	return ti.View()
}

func newConfiguredTextarea(placeholder string, height int, isDark bool) textarea.Model {
	ta := textarea.New()
	ta.Prompt = ""
	ta.Placeholder = placeholder
	ta.SetHeight(height)
	ta.ShowLineNumbers = false
	st := textarea.DefaultStyles(isDark)
	st.Focused.CursorLine = lipgloss.NewStyle() // 透明底：不为光标行铺底色
	ta.SetStyles(st)
	return ta
}

func (m *BoardTUIModel) inputField(label, placeholder, value string, limit int) formField {
	ti := newConfiguredTextInput(placeholder, limit, m.isDark)
	ti.SetValue(value)
	return formField{kind: fieldInput, label: label, input: ti}
}

func (m *BoardTUIModel) areaField(label, placeholder string, height int) formField {
	return formField{kind: fieldArea, label: label, area: newConfiguredTextarea(placeholder, height, m.isDark)}
}

func (m *BoardTUIModel) openForm(tn uiTone, form formState) tea.Cmd {
	ly := &overlayLayer{kind: layerForm, tone: tn, form: form}
	m.pushLayer(ly)
	return ly.form.focusOn(form.focus)
}

func (m *BoardTUIModel) submitForm(ly *overlayLayer) tea.Cmd {
	values := make([]string, len(ly.form.fields))
	for i := range ly.form.fields {
		values[i] = ly.form.fields[i].value()
	}
	cmd, errText := ly.form.submit(values)
	if errText != "" {
		ly.form.errText = errText
		return nil
	}
	m.popLayer()
	return cmd
}

// pending 展示「正在…」提示；操作结果返回时由结果提示覆盖，因此无需单独的超时清除命令。
func (m *BoardTUIModel) pending(text string) {
	_ = m.showToast(toastInfo, text)
}

// needSwarm 提示当前动作必须先进入一个蜂群。
func (m *BoardTUIModel) needSwarm() tea.Cmd {
	return m.showToast(toastWarn, "请先进入一个蜂群，或按 N 发起新蜂群")
}

// ---------- 按键与点击 ----------

func (m *BoardTUIModel) formKey(ly *overlayLayer, ks string, msg tea.Msg) tea.Cmd {
	form := &ly.form
	field := &form.fields[form.focus]
	switch ks {
	case "ctrl+s", "ctrl+enter", "alt+enter":
		return m.submitForm(ly)
	case "tab":
		return form.moveFocus(1)
	case "shift+tab":
		return form.moveFocus(-1)
	}
	if field.kind == fieldArea {
		return m.updateFormInput(ly, msg)
	}
	switch ks {
	case "down":
		return form.moveFocus(1)
	case "up":
		return form.moveFocus(-1)
	case "enter":
		if form.enterSubmits() {
			return m.submitForm(ly)
		}
		return form.moveFocus(1)
	}
	if field.kind == fieldChoice {
		n := len(field.options)
		switch ks {
		case "right", "space", "l":
			field.choice = (field.choice + 1) % n
		case "left", "h":
			field.choice = (field.choice + n - 1) % n
		}
		form.errText = ""
		return nil
	}
	return m.updateFormInput(ly, msg)
}

// updateFormInput 将按键或粘贴内容送入当前聚焦的输入组件。
func (m *BoardTUIModel) updateFormInput(ly *overlayLayer, msg tea.Msg) (cmd tea.Cmd) {
	ly.form.errText = ""
	switch f := &ly.form.fields[ly.form.focus]; f.kind {
	case fieldArea:
		f.area, cmd = f.area.Update(msg)
	case fieldInput:
		f.input, cmd = f.input.Update(msg)
	}
	return cmd
}

// optionStride 将「字段下标 + 选项下标」编码为单个命中下标：余数 0 表示字段本身，n 表示第 n 个选项。
const optionStride = 16

func (m *BoardTUIModel) clickField(ly *overlayLayer, index int) tea.Cmd {
	i, option := index/optionStride, index%optionStride
	if option > 0 {
		ly.form.fields[i].choice = option - 1
	}
	return ly.form.focusOn(i)
}

// ---------- 渲染 ----------

func (m *BoardTUIModel) renderFormCard(ly *overlayLayer) string {
	form := &ly.form
	submit := keyAction{key: "ctrl+s", hint: "Ctrl+S", label: form.submitText}
	if form.enterSubmits() && form.fields[form.focus].kind != fieldArea {
		submit = actEnter(form.submitText)
	}
	actions := []keyAction{submit}
	if form.visibleCount() > 1 {
		actions = append(actions, actTab("下一项"))
	}

	w := min(m.width-2, 80)
	d := &docBuilder{t: m.theme, w: w - 4}
	spots, first, last := m.formBody(ly, d)
	m.placeCard(ly, w, 5) // 先定宽度以得到按钮行数，再按内容定高
	m.placeCard(ly, w, clampInt(len(d.lines)+3+len(m.cardFoot(ly, actions)), 5, m.height-1))
	foot := m.cardFoot(ly, actions)

	viewH := ly.cardBodyRows(foot)
	if last >= ly.scroll+viewH {
		ly.scroll = last - viewH + 1
	}
	ly.scroll = clampInt(min(ly.scroll, first), 0, max(0, len(d.lines)-viewH))
	for _, s := range spots {
		top, bottom := max(s.y, ly.scroll), min(s.y+s.h, ly.scroll+viewH)
		if top < bottom {
			ly.rows = append(ly.rows, hitRect{uiRect{ly.rect.x + 2 + s.x, ly.rect.y + 1 + top - ly.scroll, s.w, bottom - top}, s.index})
		}
	}
	view := d.lines[ly.scroll:min(len(d.lines), ly.scroll+viewH)]
	return m.cardBox(ly, view, foot, scrollInfo{ly.scroll, viewH, len(d.lines)}, 0)
}

// formBody 渲染表单正文，返回各字段（及选项）的正文坐标，以及须保持可见的行区间。
func (m *BoardTUIModel) formBody(ly *overlayLayer, d *docBuilder) (spots []hitRect, focusFirst, focusLast int) {
	t, form := d.t, &ly.form
	if form.intro != nil {
		form.intro(d)
		d.lines = append(d.lines, "")
	}
	for i := range form.fields {
		if !form.visible(i) {
			continue
		}
		f := &form.fields[i]
		first := len(d.lines)
		focused := i == form.focus
		mark, labelSt, boxSt := " ", t.muted, t.inactiveBorder
		if focused {
			mark, labelSt, boxSt = tuiIconBar, t.strong(ly.tone), t.fg(ly.tone)
		}
		label := labelSt.Render(mark + " " + padDisplayWidth(f.label, kvLabelWidth))
		switch f.kind {
		case fieldArea:
			d.lines = append(d.lines, label, boxSt.Render("╭"+strings.Repeat("─", d.w-2)+"╮"))
			f.area.SetWidth(d.w - 4)
			for _, ln := range strings.Split(f.area.View(), "\n") {
				d.lines = append(d.lines, boxSt.Render("│")+" "+padOrTruncateANSI(ln, d.w-4)+" "+boxSt.Render("│"))
			}
			d.lines = append(d.lines, boxSt.Render("╰"+strings.Repeat("─", d.w-2)+"╯"))
		case fieldChoice:
			row, col := label, kvLabelWidth+2
			for j, opt := range f.options {
				seg := t.pill(opt, toneNeutral)
				if j == f.choice {
					seg = t.solidPill(opt, toneAccent)
				}
				segW := visibleDisplayWidth(seg)
				if col+segW > d.w { // 选项放不下时换行，与首行对齐
					d.lines = append(d.lines, row)
					row, col = strings.Repeat(" ", kvLabelWidth+2), kvLabelWidth+2
				}
				spots = append(spots, hitRect{uiRect{col, len(d.lines), segW, 1}, i*optionStride + j + 1})
				row += seg + " "
				col += segW + 1
			}
			d.lines = append(d.lines, row)
		default:
			d.lines = append(d.lines, label+inputView(&f.input, max(6, d.w-kvLabelWidth-3)))
		}
		spots = append(spots, hitRect{uiRect{0, first, d.w, len(d.lines) - first}, i * optionStride})
		if focused {
			focusFirst, focusLast = first, len(d.lines)-1
		}
	}
	if form.errText != "" {
		d.callout(toneDanger, form.errText, "")
		focusLast = len(d.lines) - 1
	}
	return spots, focusFirst, focusLast
}
