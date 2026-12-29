package clitui

import (
	"slices"
	"strings"

	tea "charm.land/bubbletea/v2"
)

// 本文件是「新建项目 / 发起蜂群」创建向导：同一张表单按首个字段切换两种模式。

type wizardMode int

const (
	wizardAuto wizardMode = iota // 已有项目时发起蜂群，否则创建项目
	wizardSwarm
	wizardProject
)

const (
	wizardSwarmText   = "在当前项目发起新蜂群"
	wizardProjectText = "创建新项目"
	defaultProfile    = "local"
)

// 向导字段下标；提交时按下标取值。
const (
	wizMode = iota
	wizProject
	wizTitle
	wizBody
	wizProfile
	wizName
	wizPath
)

func (m *BoardTUIModel) openWizard(mode wizardMode) tea.Cmd {
	if m.isVNext() {
		return m.openVNextNewSwarmForm()
	}
	choice := 0
	if mode == wizardProject || mode == wizardAuto && len(m.Snapshot.Projects) == 0 {
		choice = 1
	}
	target := ""
	if p, ok := m.currentProject(); ok {
		target = m.projectInputText(p)
	}
	fields := []formField{
		{kind: fieldChoice, label: "想做什么", options: []string{wizardSwarmText, wizardProjectText}, choice: choice},
		m.inputField("目标项目", "项目名或项目 ID", target, 120),
		m.inputField("蜂群名称", "这个蜂群要完成什么；留空则用项目名", "", 200),
		m.areaField("任务说明", "可不填：给第一位成员的背景与要求", 3),
		m.inputField("配置档", "默认 "+defaultProfile, defaultProfile, 64),
		m.inputField("项目名称", "给项目起个名字", "", 120),
		m.inputField("本地目录", "代码仓库所在目录，支持 ~ 与相对路径", m.cfg.Cwd, 400),
	}
	for i := wizProject; i <= wizProfile; i++ {
		fields[i].when = wizardSwarmText
	}
	fields[wizName].when, fields[wizPath].when = wizardProjectText, wizardProjectText

	return m.openForm(toneAccent, formState{
		title: "新建项目 / 发起蜂群",
		intro: func(d *docBuilder) {
			d.text("项目对应一份代码仓库；蜂群是在项目里一起干活的一组 AI 成员。", d.t.muted)
		},
		fields: fields, submitText: "创建",
		submit: func(v []string) (tea.Cmd, string) {
			if v[wizMode] == wizardProjectText {
				return m.submitProject(v[wizName], v[wizPath])
			}
			return m.submitSwarm(v[wizProject], firstNonEmpty(v[wizProfile], defaultProfile), v[wizTitle], v[wizBody])
		},
	})
}

func (m *BoardTUIModel) submitProject(name, path string) (tea.Cmd, string) {
	if name == "" {
		return nil, "项目名称不能为空"
	}
	repo := ""
	if path != "" {
		resolved, err := normalizeProjectPath(path)
		if err != nil {
			return nil, err.Error()
		}
		repo = resolved
	}
	m.pending("正在创建项目…")
	return cmdCreateProject(m.ctx, m.cfg.Clients, m.cfg.Global, name, repo), ""
}

func (m *BoardTUIModel) submitSwarm(target, profile, title, body string) (tea.Cmd, string) {
	projectID, errText := m.resolveProject(target)
	if errText != "" {
		return nil, errText
	}
	m.pending("正在发起蜂群…")
	return cmdStartSwarm(m.ctx, m.cfg.Clients, m.cfg.Global, swarmSpec{projectID: projectID, profile: profile, title: title, body: body}), ""
}

// projectInputText 返回可唯一定位项目的填写内容：优先名称，重名时改用 ID。
func (m *BoardTUIModel) projectInputText(p BoardProjectItem) string {
	if id, errText := m.resolveProject(p.Name); errText == "" && id == p.ProjectID {
		return p.Name
	}
	return p.ProjectID
}

func (m *BoardTUIModel) resolveProject(target string) (projectID, errText string) {
	if target == "" {
		return "", "请填写目标项目"
	}
	var named []string
	for _, p := range m.Snapshot.Projects {
		if p.ProjectID == "" {
			continue // 「未分组」只是展示归类，不能承载新蜂群
		}
		if p.ProjectID == target {
			return target, ""
		}
		if strings.EqualFold(p.Name, target) {
			named = append(named, p.ProjectID)
		}
	}
	slices.Sort(named)
	switch len(named) {
	case 1:
		return named[0], ""
	case 0:
		return "", "找不到项目 " + target + "，可以先创建新项目"
	default:
		return "", "有多个项目都叫 " + target + "，请改填项目 ID：" + strings.Join(named, "、")
	}
}
