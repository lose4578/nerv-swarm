package clitui

import (
	"fmt"
	"math"
	"strings"
)

// 本文件封装双口径无损遥测台账（UsageSummary）的诚实格式化、聚合、检视器渲染，
// 以及 stopped 成员可复活提示渲染。
// 铁律：cost_known_turns == 0 时绝不伪造 $0.00；usage_reported_turns == 0 时绝不伪造 0 Token。

func hasUsageData(u *UsageSummary) bool {
	return u != nil && u.Turns > 0
}

func cloneUsageSummary(u *UsageSummary) *UsageSummary {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
}

func effectiveUsageCoverage(u *UsageSummary) string {
	if !hasUsageData(u) {
		return "none"
	}
	switch strings.ToLower(strings.TrimSpace(u.UsageCoverage)) {
	case "full", "partial", "none":
		return strings.ToLower(strings.TrimSpace(u.UsageCoverage))
	}
	if u.UsageReportedTurns <= 0 {
		return "none"
	}
	if u.UsageReportedTurns >= u.Turns {
		return "full"
	}
	return "partial"
}

func usageCoverageView(u *UsageSummary) (shortLabel, fullLabel string, tone uiTone) {
	if !hasUsageData(u) {
		return "未上报", "未上报 (0/0 轮)", toneNeutral
	}
	switch effectiveUsageCoverage(u) {
	case "full":
		return "完整", fmt.Sprintf("完整 (%d/%d 轮)", u.UsageReportedTurns, u.Turns), toneOK
	case "partial":
		return "部分", fmt.Sprintf("部分 (%d/%d 轮)", u.UsageReportedTurns, u.Turns), toneWarn
	default:
		return "未上报", fmt.Sprintf("未上报 (0/%d 轮)", u.Turns), toneNeutral
	}
}

func formatCompactTokens(n int64) string {
	if n <= 0 {
		return "0"
	}
	if n < 1000 {
		return fmt.Sprintf("%d", n)
	}
	if n < 1_000_000 {
		return trimOneDecimal(float64(n)/1000.0) + "k"
	}
	return trimOneDecimal(float64(n)/1_000_000.0) + "M"
}

func trimOneDecimal(v float64) string {
	s := fmt.Sprintf("%.1f", v)
	return strings.TrimSuffix(s, ".0")
}

func formatUsageDuration(ms int64) string {
	if ms <= 0 {
		return ""
	}
	if ms < 1000 {
		return fmt.Sprintf("%dms", ms)
	}
	if ms < 60_000 {
		return fmt.Sprintf("%.1fs", float64(ms)/1000.0)
	}
	totalSec := ms / 1000
	mins := totalSec / 60
	secs := totalSec % 60
	if secs == 0 {
		return fmt.Sprintf("%dm", mins)
	}
	return fmt.Sprintf("%dm%ds", mins, secs)
}

// formatUSDAmount 格式化已知美元金额（仅在 cost_known_turns > 0 时调用）。
func formatUSDAmount(usd float64) string {
	if math.IsNaN(usd) || math.IsInf(usd, 0) || usd < 0 {
		usd = 0
	}
	if usd == 0 {
		return "$0.00"
	}
	if usd >= 1.0 {
		return fmt.Sprintf("$%.2f", usd)
	}
	prec := 3
	if usd < 0.01 {
		prec = 4
	}
	raw := fmt.Sprintf("%.*f", prec, usd)
	if dot := strings.IndexByte(raw, '.'); dot >= 0 {
		for len(raw)-dot-1 > 2 && strings.HasSuffix(raw, "0") {
			raw = raw[:len(raw)-1]
		}
	}
	return "$" + raw
}

// formatUsageCostCompact 返回紧凑费用文本；cost_known_turns == 0 时诚实返回「$未知」。
func formatUsageCostCompact(u *UsageSummary) (string, uiTone) {
	if !hasUsageData(u) {
		return "-", toneNeutral
	}
	if u.CostKnownTurns <= 0 {
		return "$未知", toneNeutral
	}
	usd := formatUSDAmount(u.KnownCostUSD)
	if u.CostUnknownTurns > 0 {
		return usd + "+", toneWarn
	}
	return usd, toneOK
}

// formatUsageCostDetail 返回检视器详细费用文本；cost_known_turns == 0 时绝不伪造 $0.00。
func formatUsageCostDetail(u *UsageSummary) (string, uiTone) {
	if !hasUsageData(u) {
		return "暂无", toneNeutral
	}
	if u.CostKnownTurns <= 0 {
		return fmt.Sprintf("未知（0/%d 轮上报计费）", u.Turns), toneNeutral
	}
	usd := formatUSDAmount(u.KnownCostUSD)
	if u.CostUnknownTurns > 0 {
		return fmt.Sprintf("%s（已知 %d/%d 轮，%d 轮未知）", usd, u.CostKnownTurns, u.Turns, u.CostUnknownTurns), toneWarn
	}
	return fmt.Sprintf("%s（%d/%d 轮已知）", usd, u.CostKnownTurns, u.Turns), toneOK
}

// formatUsageInline 生成用于顶栏、蜂群卡片与总览的紧凑单行遥测摘要。
func formatUsageInline(u *UsageSummary, includeCache, includeDuration bool) string {
	if !hasUsageData(u) {
		return ""
	}
	var parts []string
	if u.UsageReportedTurns > 0 {
		tok := fmt.Sprintf("Tok %s/%s", formatCompactTokens(u.BillableInputTokens), formatCompactTokens(u.BillableOutputTokens))
		if cache := u.CacheReadTokens + u.CacheWriteTokens; includeCache && cache > 0 {
			tok += " 缓" + formatCompactTokens(cache)
		}
		parts = append(parts, tok)
	} else {
		parts = append(parts, "Tok 未上报")
	}
	costTxt, _ := formatUsageCostCompact(u)
	parts = append(parts, costTxt)
	if includeDuration {
		if dur := formatUsageDuration(u.TotalDurationMs); dur != "" {
			parts = append(parts, dur)
		}
	}
	covShort, _, _ := usageCoverageView(u)
	cov := effectiveUsageCoverage(u)
	line := strings.Join(parts, " · ")
	if includeCache || cov != "full" {
		line += " [" + covShort + "]"
	}
	return line
}

// aggregateUsageSummaries 无损汇总多个 UsageSummary；总回合为 0 时返回 nil。
func aggregateUsageSummaries(list []*UsageSummary) *UsageSummary {
	var total UsageSummary
	for _, u := range list {
		if !hasUsageData(u) {
			continue
		}
		total.Turns += u.Turns
		total.UsageReportedTurns += u.UsageReportedTurns
		total.BillableInputTokens += u.BillableInputTokens
		total.BillableOutputTokens += u.BillableOutputTokens
		total.CacheReadTokens += u.CacheReadTokens
		total.CacheWriteTokens += u.CacheWriteTokens
		total.KnownCostUSD += u.KnownCostUSD
		total.CostKnownTurns += u.CostKnownTurns
		total.CostUnknownTurns += u.CostUnknownTurns
		total.TotalDurationMs += u.TotalDurationMs
	}
	if total.Turns <= 0 {
		return nil
	}
	total.AvgDurationMs = total.TotalDurationMs / int64(total.Turns)
	total.UsageCoverage = effectiveUsageCoverage(&total)
	return &total
}

// renderUsageSection 在右侧检视器或详情卡中紧凑展示双口径无损遥测台账。
func renderUsageSection(d *docBuilder, title string, u *UsageSummary) {
	if !hasUsageData(u) {
		return
	}
	covShort, covFull, covTone := usageCoverageView(u)
	d.section(title, covShort)
	d.kvStyled("覆盖度", covFull, d.t.fg(covTone))
	if u.UsageReportedTurns > 0 {
		d.kv(kvPair{"Token", fmt.Sprintf("入 %s · 出 %s", formatCompactTokens(u.BillableInputTokens), formatCompactTokens(u.BillableOutputTokens))})
		if u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 {
			d.kv(kvPair{"缓存", fmt.Sprintf("读 %s · 写 %s", formatCompactTokens(u.CacheReadTokens), formatCompactTokens(u.CacheWriteTokens))})
		}
	} else {
		d.kvStyled("Token", "驱动未上报", d.t.muted)
	}
	costTxt, costTone := formatUsageCostDetail(u)
	d.kvStyled("已知费用", costTxt, d.t.fg(costTone))
	if u.TotalDurationMs > 0 {
		dur := "总 " + formatUsageDuration(u.TotalDurationMs)
		if u.AvgDurationMs > 0 {
			dur += " · 均 " + formatUsageDuration(u.AvgDurationMs) + "/轮"
		}
		d.kv(kvPair{"总耗时", dur})
	}
}

// renderStoppedAgentCallout 为 stopped 状态成员渲染清晰的可复活恢复提示块。
func renderStoppedAgentCallout(d *docBuilder, ag BoardAgentItem) {
	if !strings.EqualFold(strings.TrimSpace(ag.State), "stopped") {
		return
	}
	body := "成员已停止（非永久终止），保留会话与工作区上下文，@提及或主控唤醒即可原地复活续跑"
	if strings.TrimSpace(ag.HolderUDS) != "" {
		body = "保留 Holder 保活通道与会话上下文，@提及或主控唤醒即可原地复活续跑"
	}
	d.callout(toneInfo, "↺ 已停止 · 可复活恢复", body)
}

// selectedSwarmUsage 返回顶栏应展示的遥测摘要：选中蜂群优先用本群台账，项目主页则聚合当前可见蜂群。
func (m *BoardTUIModel) selectedSwarmUsage() *UsageSummary {
	if m.SelectedSwarm != "" {
		if m.swarmDataReady() && hasUsageData(m.Snapshot.Usage) {
			return m.Snapshot.Usage
		}
		for _, sw := range m.Snapshot.Swarms {
			if sw.SwarmID == m.SelectedSwarm && hasUsageData(sw.Usage) {
				return sw.Usage
			}
		}
		var agUsages []*UsageSummary
		for _, ag := range m.swarmAgents() {
			if hasUsageData(ag.Usage) {
				agUsages = append(agUsages, ag.Usage)
			}
		}
		return aggregateUsageSummaries(agUsages)
	}
	swarms := m.homeSwarms()
	if len(swarms) == 0 {
		swarms = m.Snapshot.Swarms
	}
	var list []*UsageSummary
	for _, sw := range swarms {
		if hasUsageData(sw.Usage) {
			list = append(list, sw.Usage)
		}
	}
	return aggregateUsageSummaries(list)
}

// clusterUsageSummary 聚合当前快照中所有蜂群的遥测台账，供全局控制节点总览展示。
func (m *BoardTUIModel) clusterUsageSummary() *UsageSummary {
	var list []*UsageSummary
	for _, sw := range m.Snapshot.Swarms {
		if hasUsageData(sw.Usage) {
			list = append(list, sw.Usage)
		}
	}
	return aggregateUsageSummaries(list)
}
