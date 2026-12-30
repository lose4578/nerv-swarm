package driverbridge

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

type compactSessionKey struct {
	agentID    string
	instanceID string
	runEpoch   uint64
}

type sessionCompactState struct {
	count       int
	seenOffsets map[spi.EventOffset]int
}

// sessionCompactCounter 按会话维度累计真实原生压缩次数，并对带非零 Offset 的重放流保持幂等。
type sessionCompactCounter struct {
	mu       sync.Mutex
	sessions map[compactSessionKey]*sessionCompactState
}

var defaultCompactCounter = &sessionCompactCounter{
	sessions: make(map[compactSessionKey]*sessionCompactState),
}

func (c *sessionCompactCounter) record(agentID string, fact spi.DriverFact) int {
	key := compactSessionKey{
		agentID:    agentID,
		instanceID: fact.InstanceID,
		runEpoch:   fact.RunEpoch,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.sessions[key]
	if st == nil {
		st = &sessionCompactState{}
		c.sessions[key] = st
	}
	if fact.Offset > 0 && st.seenOffsets != nil {
		if prev, ok := st.seenOffsets[fact.Offset]; ok {
			return prev
		}
	}
	next := st.count + 1
	if fact.CompactCount > next {
		next = fact.CompactCount
	}
	st.count = next
	if fact.Offset > 0 {
		if st.seenOffsets == nil {
			st.seenOffsets = make(map[spi.EventOffset]int)
		}
		st.seenOffsets[fact.Offset] = next
	}
	return next
}

func (c *sessionCompactCounter) clear(agentID string, fact spi.DriverFact) {
	key := compactSessionKey{
		agentID:    agentID,
		instanceID: fact.InstanceID,
		runEpoch:   fact.RunEpoch,
	}
	c.mu.Lock()
	delete(c.sessions, key)
	c.mu.Unlock()
}

// translateDriverFact 将底层 M5 驱动发射的客观 DriverFact 翻译为干净的 vnext/core.RunnerEvent。
// 严禁把文本流 token_delta 伪造为 token 用量计数（未收到驱动原生用量/压缩事实时 CompactCount 与 FillRatio 恒为 nil）。
func translateDriverFact(agentID, harness string, fact spi.DriverFact) (core.RunnerEvent, bool) {
	observed := fact.ObservedAt
	if observed.IsZero() {
		observed = time.Now()
	}
	base := core.RunnerEvent{
		AgentID:    agentID,
		Harness:    harness,
		TurnID:     string(fact.TurnID),
		ObservedAt: observed,
	}

	switch fact.Kind {
	case spi.FactTurnOpened:
		base.Kind = core.RunnerEventTurnStarted
		return base, true

	case spi.FactTurnClosed:
		switch fact.CloseReason {
		case nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED:
			base.Kind = core.RunnerEventTurnDone
			return base, true
		case nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN:
			base.Kind = core.RunnerEventTurnDone
			base.Text = "awaiting_human"
			return base, true
		default:
			base.Kind = core.RunnerEventTurnFailed
			base.Error = formatTurnCloseError(fact.CloseReason, fact.ErrorDetail)
			return base, true
		}

	case spi.FactProcExited:
		defaultCompactCounter.clear(agentID, fact)
		base.Kind = core.RunnerEventExited
		base.ExitCode = fact.ExitCode
		base.Error = formatProcExitError(fact.ExitCode, fact.SignalName, fact.ErrorDetail)
		return base, true

	case spi.DriverFactContextCompacted:
		if fact.CompactCount < 0 {
			return core.RunnerEvent{}, false
		}
		count := defaultCompactCounter.record(agentID, fact)
		base.Kind = core.RunnerEventCompacted
		base.CompactCount = &count
		return base, true

	case spi.DriverFactUsage:
		if fact.InputTokens < 0 || fact.OutputTokens < 0 || fact.ContextWindow < 0 ||
			fact.BillableInputTokens < 0 || fact.BillableOutputTokens < 0 ||
			fact.CacheReadTokens < 0 || fact.CacheWriteTokens < 0 {
			return core.RunnerEvent{}, false
		}
		var costPtr *float64
		if fact.CostUSD != nil {
			v := *fact.CostUSD
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				return core.RunnerEvent{}, false
			}
			costPtr = &v
		}
		scope := core.UsageScope(strings.TrimSpace(fact.UsageScope))
		if scope != "" && scope != core.UsageScopeContextSnapshot && scope != core.UsageScopeTurnTotal {
			return core.RunnerEvent{}, false
		}
		base.Kind = core.RunnerEventUsage
		base.UsageScope = scope
		base.InputTokens = fact.InputTokens
		base.OutputTokens = fact.OutputTokens
		base.ContextWindow = fact.ContextWindow
		base.BillableInputTokens = fact.BillableInputTokens
		base.BillableOutputTokens = fact.BillableOutputTokens
		base.CacheReadTokens = fact.CacheReadTokens
		base.CacheWriteTokens = fact.CacheWriteTokens
		base.CostUSD = costPtr
		// 仅上下文占用快照（或未标明口径的旧快照）参与 FillRatio 计算，turn_total 绝不污染 FillRatio。
		if scope != core.UsageScopeTurnTotal && fact.ContextWindow > 0 && fact.InputTokens > 0 {
			ratio := float64(fact.InputTokens) / float64(fact.ContextWindow)
			if ratio > 1 {
				ratio = 1
			}
			base.FillRatio = &ratio
		}
		return base, true

	case spi.FactSurfaceChunk:
		return translateSurfaceChunk(base, fact)

	default:
		return core.RunnerEvent{}, false
	}
}

func translateSurfaceChunk(base core.RunnerEvent, fact spi.DriverFact) (core.RunnerEvent, bool) {
	kind := strings.ToLower(strings.TrimSpace(fact.SurfaceChunkKind))
	payloadText := string(fact.SurfacePayload)

	switch kind {
	case "token_delta":
		// 文本增量输出绝不是 token 计数：CompactCount 与 FillRatio 严格保持 nil。
		if payloadText == "" {
			return core.RunnerEvent{}, false
		}
		base.Kind = core.RunnerEventOutputDelta
		base.Text = payloadText
		return base, true

	case "tool_call", "tool_diff", "pty_viewport":
		toolName, toolArgs, summary := extractToolActivity(kind, fact.SurfacePayload, fact.Activity)
		base.Kind = core.RunnerEventToolCall
		base.ToolName = toolName
		base.ToolArgs = toolArgs
		base.Text = summary
		return base, true

	case "tool_result":
		if fact.Activity != nil && strings.EqualFold(strings.TrimSpace(fact.Activity.Status), "error") {
			toolName, toolArgs, summary := extractToolActivity(kind, fact.SurfacePayload, fact.Activity)
			base.Kind = core.RunnerEventToolCall
			base.ToolName = toolName
			base.ToolArgs = toolArgs
			base.Text = summary
			base.Error = firstNonEmpty(fact.Activity.Detail, summary, payloadText)
			return base, true
		}
		return core.RunnerEvent{}, false

	case "error":
		errText := firstNonEmpty(
			strings.TrimSpace(fact.ErrorDetail),
			activityDetail(fact.Activity),
			strings.TrimSpace(payloadText),
			activitySummary(fact.Activity),
		)
		if errText == "" {
			return core.RunnerEvent{}, false
		}
		base.Kind = core.RunnerEventTurnFailed
		base.Error = errText
		base.Text = activitySummary(fact.Activity)
		return base, true

	case "compacted":
		if count, ok := parseNativeCompactCount(fact.SurfacePayload); ok {
			base.Kind = core.RunnerEventCompacted
			base.CompactCount = &count
			return base, true
		}
		return core.RunnerEvent{}, false

	case "usage":
		if ratio, ok := parseNativeFillRatio(fact.SurfacePayload); ok {
			base.Kind = core.RunnerEventUsage
			base.FillRatio = &ratio
			return base, true
		}
		return core.RunnerEvent{}, false
	}

	// 兼容仅靠 Activity.Kind 表达路径修改、命令或错误语义的扩展片段。
	if fact.Activity != nil {
		switch fact.Activity.Kind {
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND:
			toolName, toolArgs, summary := extractToolActivity(kind, fact.SurfacePayload, fact.Activity)
			base.Kind = core.RunnerEventToolCall
			base.ToolName = toolName
			base.ToolArgs = toolArgs
			base.Text = summary
			return base, true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR:
			errText := firstNonEmpty(fact.ErrorDetail, fact.Activity.Detail, fact.Activity.Summary, payloadText)
			if errText == "" {
				return core.RunnerEvent{}, false
			}
			base.Kind = core.RunnerEventTurnFailed
			base.Error = errText
			base.Text = fact.Activity.Summary
			return base, true
		}
	}

	return core.RunnerEvent{}, false
}

func formatTurnCloseError(reason nervv1.TurnCloseReason, detail string) string {
	tag := turnCloseReasonTag(reason)
	trimmed := strings.TrimSpace(detail)
	if trimmed == "" {
		return tag
	}
	if strings.Contains(strings.ToLower(trimmed), tag) {
		return trimmed
	}
	return tag + ": " + trimmed
}

func turnCloseReasonTag(reason nervv1.TurnCloseReason) string {
	switch reason {
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CONTEXT_OVERFLOW:
		return "context_overflow"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED:
		return "aborted"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED:
		return "truncated"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED:
		return "limit_reached"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED:
		return "crashed"
	default:
		return "unknown"
	}
}

func formatProcExitError(exitCode int, signalName, detail string) string {
	parts := make([]string, 0, 3)
	if sig := strings.TrimSpace(signalName); sig != "" {
		parts = append(parts, "signal:"+sig)
	}
	if exitCode != 0 {
		parts = append(parts, fmt.Sprintf("exit_code:%d", exitCode))
	}
	if d := strings.TrimSpace(detail); d != "" {
		parts = append(parts, d)
	}
	return strings.Join(parts, "; ")
}

func extractToolActivity(chunkKind string, payload []byte, act *spi.ActivityEvent) (toolName, toolArgs, summary string) {
	if act != nil {
		toolName = strings.TrimSpace(act.Title)
		toolArgs = strings.TrimSpace(act.Detail)
		summary = strings.TrimSpace(act.Summary)
	}
	if len(payload) > 0 {
		if toolName == "" {
			var obj struct {
				Tool string `json:"tool"`
				Name string `json:"name"`
				Path string `json:"path"`
			}
			if json.Unmarshal(payload, &obj) == nil {
				toolName = firstNonEmpty(obj.Tool, obj.Name)
			}
		}
		if toolArgs == "" {
			toolArgs = string(payload)
		}
	}
	if toolName == "" {
		switch chunkKind {
		case "tool_diff":
			toolName = "file_change"
		case "pty_viewport":
			toolName = "command"
		default:
			if chunkKind != "" {
				toolName = chunkKind
			} else {
				toolName = "tool"
			}
		}
	}
	return toolName, toolArgs, summary
}

func parseNativeCompactCount(payload []byte) (int, bool) {
	var body struct {
		CompactCount *int `json:"compact_count"`
	}
	if json.Unmarshal(payload, &body) != nil || body.CompactCount == nil || *body.CompactCount < 0 {
		return 0, false
	}
	return *body.CompactCount, true
}

func parseNativeFillRatio(payload []byte) (float64, bool) {
	var body struct {
		FillRatio  *float64 `json:"fill_ratio"`
		UsedTokens *int64   `json:"used_tokens"`
		MaxTokens  *int64   `json:"max_tokens"`
	}
	if json.Unmarshal(payload, &body) != nil {
		return 0, false
	}
	if body.FillRatio != nil && *body.FillRatio >= 0 && *body.FillRatio <= 1 {
		return *body.FillRatio, true
	}
	if body.UsedTokens != nil && body.MaxTokens != nil && *body.MaxTokens > 0 && *body.UsedTokens >= 0 {
		ratio := float64(*body.UsedTokens) / float64(*body.MaxTokens)
		if ratio > 1 {
			ratio = 1
		}
		return ratio, true
	}
	return 0, false
}

func activityDetail(act *spi.ActivityEvent) string {
	if act == nil {
		return ""
	}
	return strings.TrimSpace(act.Detail)
}

func activitySummary(act *spi.ActivityEvent) string {
	if act == nil {
		return ""
	}
	return strings.TrimSpace(act.Summary)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
