package clitui

import (
	"fmt"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// 本文件集中维护协议枚举到大白话的对照。未收录的取值原样展示，绝不丢失信息。

func labelOf(table map[string]string, raw string) string {
	if label, ok := table[raw]; ok {
		return label
	}
	return raw
}

var roleLabels = map[string]string{
	"coordinator": "协调者", "worker": "执行者", "verifier": "验证者", "monitor": "监控者", "arbiter": "裁判",
}

var intentLabels = map[string]string{
	"": "普通消息", "MESSAGE": "普通消息", "DONE": "完成汇报", "ROUND_ENTRY": "盲评稿",
}

var blockedLabels = map[string]string{
	"": "原因未知", "PERMISSION": "等待授权", "QUESTION": "等待回答", "AUTH": "需要登录", "SOVEREIGN_SIGNOFF": "等待签字",
	"BUDGET_CAP": "预算用尽", "LOOP_INTERLOCK": "循环保护", "RUNTIME_BLOCKED": "运行受阻",
}

var priorityLabels = map[string]string{"LOW": "低", "NORMAL": "普通", "HIGH": "高", "URGENT": "紧急"}

var roomRoleLabels = map[string]string{"VOTER": "投票人", "MODERATOR": "主持人", "OBSERVER": "旁观者"}

var roomPhaseLabels = map[string]string{"": "未开轮", "COMMITTING": "收稿中", "REVEALED": "已揭晓", "VOIDED": "已作废"}

var activityLabels = map[string]string{
	"TASK_RECEIVED": "接到任务", "REASONING": "思考", "TOOL_CALL": "调用工具", "TOOL_RESULT": "工具结果", "COMMAND": "执行命令",
	"FILE_CHANGE": "改动文件", "OUTPUT": "输出", "BOARD_POST": "发消息", "ERROR": "出错", "TURN_START": "开始工作",
	"TURN_END": "本轮结束", "STATE_CHANGE": "状态变化",
}

var ownershipLabels = map[string]string{"SPAWNED": "由 NERV 拉起", "ADOPTED": "接管自已有会话", "BRIDGED": "桥接接入"}

var trustModeLabels = map[string]string{"OPEN": "开放协作", "GUARDED": "受限协作", "FEDERATED": "跨主权联邦"}

var quiesceLabels = map[string]string{"QUIESCENT": "已静默", "BACKGROUND_ACTIVE": "后台仍有活动", "UNOBSERVABLE": "无法观测"}

var turnCloseLabels = map[string]string{
	"COMPLETED": "正常完成", "AWAITING_HUMAN": "等人处理", "TRUNCATED": "输出被截断", "ABORTED": "被中止", "LIMIT_REACHED": "达到用量上限",
	"CONTEXT_OVERFLOW": "上下文写满", "CRASHED": "异常崩溃", "UNKNOWN": "原因未知",
}

var cardStateLabels = map[string]string{
	"": "状态未知", "OPEN": "仍待其他人处理", "DECIDED": "已处理", "APPLIED": "已生效", "STALE": "已失效", "EXPIRED": "已过期",
	"CANCELLED": "已取消", "SUPERSEDED": "已被新卡替换", "UNKNOWN": "状态未知",
}

func cardStateLabel(st nervv1.CardState) string {
	return labelOf(cardStateLabels, shortEnumName(st.String(), "CARD_STATE_"))
}

var stopPhaseLabels = map[string]string{
	"": "状态未知", "RUNNING": "已恢复运行", "STOP_REQUESTED": "已请求停止", "LOCAL_ADMISSION_CLOSED": "不再接新活", "STOPPING": "正在停下",
	"STOPPED": "全部停下", "PARTIAL": "部分停下", "UNKNOWN": "状态未知",
}

func stopPhaseLabel(phase nervv1.StopPhase) string {
	return labelOf(stopPhaseLabels, shortEnumName(phase.String(), "STOP_PHASE_"))
}

// actionLabels 是审批动作的大白话说明；展示时始终附带原始动作名，便于与签字页逐字核对。
var actionLabels = map[string]string{
	"allow_exec": "执行命令", "allow_write": "写入文件", "workspace_write_file": "写入文件",
	"approve_node": "批准节点接入", "ask_user": "向你提问",
}

func cardAction(c BoardInboxCard) string {
	raw := firstNonEmpty(c.ActionType, blockedLabels[c.Kind], c.Kind)
	if label, ok := actionLabels[raw]; ok {
		return label + "（" + raw + "）"
	}
	return raw
}

func swarmLabel(sw BoardSwarmItem) string { return firstNonEmpty(oneLine(sw.Title), sw.SwarmID) }

func swarmStatusView(sw BoardSwarmItem, ended bool) statusView {
	switch {
	case ended:
		return statusView{tuiIconDead, "已结束", toneNeutral}
	case sw.BlockedAgents > 0 || sw.PendingCards > 0:
		return statusView{tuiIconBlocked, "需要关注", toneWarn}
	case sw.WorkingAgents > 0:
		return statusView{tuiIconRunning, "运行中", toneOK}
	case sw.WaitingAgents > 0:
		return statusView{tuiIconWaiting, "待命", toneInfo}
	default:
		return statusView{tuiIconIdle, "等待添加成员", toneNeutral}
	}
}

func swarmHeadcount(sw BoardSwarmItem) string {
	text := fmt.Sprintf("运行 %d · 待命 %d · 阻塞 %d", sw.WorkingAgents, sw.WaitingAgents, sw.BlockedAgents)
	if sw.DeadAgents > 0 {
		text += fmt.Sprintf(" · 已退出 %d", sw.DeadAgents)
	}
	return text
}

// ---------- 频道 ----------

// mainChannel 是服务端规范主频道名：历史空频道与任务通知均归入该频道。
const mainChannel = "main"

const mainChannelLabel = "主频道"

func channelName(raw string) string { return firstNonEmpty(raw, mainChannel) }

// channelFromInput 将表单中填写的频道还原为协议频道名。
func channelFromInput(text string) string {
	name := strings.TrimPrefix(text, "#")
	if name == mainChannelLabel {
		return mainChannel
	}
	return channelName(name)
}

func channelInputText(name string) string {
	if name == mainChannel {
		return mainChannelLabel
	}
	return name
}
