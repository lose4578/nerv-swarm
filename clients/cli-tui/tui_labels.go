package clitui

import "fmt"

// 本文件集中维护领域枚举到中文可读文案的对照。未收录的取值原样展示，绝不丢失信息。

func labelOf(table map[string]string, raw string) string {
	if label, ok := table[raw]; ok {
		return label
	}
	return raw
}

var roleLabels = map[string]string{
	"coordinator": "协调者",
	"worker":      "执行者",
	"verifier":    "验证者",
	"monitor":     "监控者",
	"arbiter":     "裁判",
}

var intentLabels = map[string]string{
	"":        "普通消息",
	"MESSAGE": "普通消息",
	"DONE":    "完成汇报",
}

func swarmLabel(sw BoardSwarmItem) string { return firstNonEmpty(oneLine(sw.Title), sw.SwarmID) }

func swarmStatusView(sw BoardSwarmItem, ended bool) statusView {
	switch {
	case ended:
		return statusView{tuiIconDead, "已结束", toneNeutral}
	case sw.PendingEscalations > 0:
		return statusView{tuiIconBlocked, "待介入", toneDanger}
	case sw.WorkingAgents > 0:
		return statusView{tuiIconRunning, "运行中", toneOK}
	case sw.WaitingAgents > 0:
		return statusView{tuiIconWaiting, "待命", toneInfo}
	default:
		return statusView{tuiIconIdle, "等待就绪", toneNeutral}
	}
}

func swarmHeadcount(sw BoardSwarmItem) string {
	text := fmt.Sprintf("运行 %d · 待命 %d", sw.WorkingAgents, sw.WaitingAgents)
	if sw.PendingEscalations > 0 {
		text += fmt.Sprintf(" · 待介入 %d", sw.PendingEscalations)
	}
	if usageTxt := formatUsageInline(sw.Usage, false, true); usageTxt != "" {
		text += " · " + usageTxt
	}
	return text
}

// ---------- 频道 ----------

// mainChannel 是服务端规范主频道名：空频道消息统一归入主频道。
const (
	mainChannel      = "main"
	mainChannelLabel = "主频道"
)

func channelName(raw string) string { return firstNonEmpty(raw, mainChannel) }
