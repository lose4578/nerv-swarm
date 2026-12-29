package codex

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

type codexItemNotifParams struct {
	ThreadID string        `json:"threadId"`
	TurnID   string        `json:"turnId"`
	Item     codexItemBody `json:"item"`
}

type codexItemBody struct {
	ID               string            `json:"id"`
	Type             string            `json:"type"`
	Phase            string            `json:"phase"`
	Status           string            `json:"status"`
	Text             string            `json:"text"`
	Server           string            `json:"server"`
	Tool             string            `json:"tool"`
	Name             string            `json:"name"`
	CallID           string            `json:"call_id"`
	CallIDCamel      string            `json:"callId"`
	Action           string            `json:"action"`
	Query            string            `json:"query"`
	Prompt           string            `json:"prompt"`
	Message          string            `json:"message"`
	Input            json.RawMessage   `json:"input"`
	Arguments        json.RawMessage   `json:"arguments"`
	Result           json.RawMessage   `json:"result"`
	ContentItems     json.RawMessage   `json:"contentItems"`
	Success          *bool             `json:"success"`
	Error            json.RawMessage   `json:"error"`
	Command          json.RawMessage   `json:"command"`
	Cwd              string            `json:"cwd"`
	ExitCode         *int              `json:"exitCode"`
	AggregatedOutput string            `json:"aggregatedOutput"`
	Output           json.RawMessage   `json:"output"`
	Stdout           string            `json:"stdout"`
	Stderr           string            `json:"stderr"`
	DurationMs       int64             `json:"durationMs"`
	Changes          []codexFileChange `json:"changes"`
	Summary          json.RawMessage   `json:"summary"`
	Content          json.RawMessage   `json:"content"`
}

type codexFileChange struct {
	Path string          `json:"path"`
	Kind json.RawMessage `json:"kind"`
	Diff string          `json:"diff"`
}

// handleCodexItemEvent 统一解析主线程的 item/started 与 item/completed，发射标准化 L2 块与结构化活动事件。
func (s *codexSession) handleCodexItemEvent(frameOffset uint64, completed bool, rawParams json.RawMessage) {
	var params codexItemNotifParams
	if err := json.Unmarshal(rawParams, &params); err != nil || params.Item.Type == "" {
		return
	}
	item := params.Item
	turnID := spi.TurnID(strings.TrimSpace(params.TurnID))

	switch item.Type {
	case "agentMessage":
		phase := strings.ToLower(strings.TrimSpace(item.Phase))
		if !completed {
			if item.ID != "" && phase != "" {
				s.stateMu.Lock()
				if s.agentMsgPhases == nil {
					s.agentMsgPhases = make(map[string]string)
				}
				s.agentMsgPhases[item.ID] = phase
				s.stateMu.Unlock()
			}
			return
		}
		if phase == "" && item.ID != "" {
			s.stateMu.Lock()
			phase = s.agentMsgPhases[item.ID]
			s.stateMu.Unlock()
		}
		// commentary 过程旁白绝不写入 token_delta，避免污染 auto_reply；仅在非流式兜底时走 reasoning_delta。
		if phase == "commentary" {
			if item.Text != "" {
				var already bool
				if item.ID != "" {
					s.stateMu.Lock()
					already = s.commentaryEmitted[item.ID]
					if !already {
						if s.commentaryEmitted == nil {
							s.commentaryEmitted = make(map[string]bool)
						}
						s.commentaryEmitted[item.ID] = true
					}
					s.stateMu.Unlock()
				}
				if !already {
					s.emitSurfaceActivity(frameOffset, turnID, "reasoning_delta", []byte(item.Text), nil)
				}
			}
			return
		}
		// 仅在 item/completed 兜底非流式最终答复（保留既有逻辑，绝不重复发 token_delta）。
		if item.Text != "" {
			s.stateMu.Lock()
			already := s.turnEmittedText
			if !already {
				s.turnEmittedText = true
			}
			s.stateMu.Unlock()
			if !already {
				s.emitSurfaceActivity(frameOffset, turnID, "token_delta", []byte(item.Text), nil)
			}
		}

	case "mcpToolCall":
		toolName := formatCodexToolName(item.Server, item.Tool)
		callRef := formatCodexCallRef(item.CallID, item.CallIDCamel, item.ID)
		argsText := compactJSONText(item.Arguments, 2048)
		if !completed {
			summary := fmt.Sprintf("调用工具 %s", toolName)
			if argsText != "" && argsText != "{}" {
				summary = fmt.Sprintf("调用 %s(%s)", toolName, truncateUTF8(argsText, 180))
			}
			payload, _ := json.Marshal(map[string]any{
				"kind":      "mcpToolCall",
				"tool":      toolName,
				"arguments": truncateUTF8(argsText, 1024),
				"status":    "running",
			})
			s.emitSurfaceActivity(frameOffset, turnID, "tool_call", payload, &spi.ActivityEvent{
				Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
				Title:     toolName,
				Summary:   summary,
				Detail:    argsText,
				Status:    "running",
				SourceRef: callRef,
			})
			return
		}
		status := mapCodexActivityStatus(item.Status, hasCodexError(item.Error))
		errText := extractCodexTurnError(item.Error)
		resText := extractCodexMCPResult(item.Result)
		detail := resText
		summary := fmt.Sprintf("工具 %s 完成", toolName)
		if status == "error" {
			if errText != "" {
				summary = fmt.Sprintf("工具 %s 失败: %s", toolName, truncateUTF8(errText, 180))
				detail = errText
			} else {
				summary = fmt.Sprintf("工具 %s 失败", toolName)
			}
		} else if status == "aborted" {
			summary = fmt.Sprintf("工具 %s 中止", toolName)
		} else if resText != "" {
			summary = fmt.Sprintf("%s -> %s", toolName, truncateUTF8(singleLine(resText), 180))
		}
		payload, _ := json.Marshal(map[string]any{
			"kind":    "mcpToolCall",
			"tool":    toolName,
			"status":  status,
			"summary": truncateUTF8(summary, 240),
			"error":   errText,
		})
		s.emitSurfaceActivity(frameOffset, turnID, "tool_result", payload, &spi.ActivityEvent{
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
			Title:     toolName,
			Summary:   summary,
			Detail:    detail,
			Status:    status,
			SourceRef: callRef,
		})

	case "custom_tool_call", "customToolCall", "dynamicToolCall", "dynamic_tool_call", "function_call", "functionCall":
		s.handleCodexGenericToolItem(frameOffset, turnID, completed, item, "")

	case "subAgentActivity", "sub_agent_activity", "collabAgentToolCall", "collabToolCall":
		s.handleCodexGenericToolItem(frameOffset, turnID, completed, item, "subagent")

	case "sleep":
		s.handleCodexSleepItem(frameOffset, turnID, completed, item)

	case "commandExecution":
		cmdLine := extractCodexCommand(item.Command)
		callRef := formatCodexCallRef(item.CallID, item.CallIDCamel, item.ID)
		title := truncateUTF8(cmdLine, 120)
		if title == "" {
			title = "执行命令"
		}
		if !completed {
			detail := cmdLine
			if item.Cwd != "" {
				detail = fmt.Sprintf("cwd=%s\n$ %s", item.Cwd, cmdLine)
			}
			payload, _ := json.Marshal(map[string]any{
				"kind":    "commandExecution",
				"command": cmdLine,
				"cwd":     item.Cwd,
				"status":  "running",
			})
			s.emitSurfaceActivity(frameOffset, turnID, "tool_call", payload, &spi.ActivityEvent{
				Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
				Title:     title,
				Summary:   "执行命令: " + truncateUTF8(cmdLine, 180),
				Detail:    detail,
				Status:    "running",
				SourceRef: callRef,
			})
			return
		}
		failed := hasCodexError(item.Error) || (item.ExitCode != nil && *item.ExitCode != 0)
		status := mapCodexActivityStatus(item.Status, failed)
		outText := extractCodexCommandOutput(item)
		exitLabel := status
		if exitLabel == "" {
			exitLabel = "ok"
		}
		if item.ExitCode != nil {
			exitLabel = fmt.Sprintf("exit=%d", *item.ExitCode)
		}
		summary := fmt.Sprintf("命令结束 (%s): %s", exitLabel, truncateUTF8(cmdLine, 160))
		detailParts := []string{}
		if cmdLine != "" {
			detailParts = append(detailParts, "$ "+cmdLine)
		}
		if outText != "" {
			detailParts = append(detailParts, outText)
		}
		payloadObj := map[string]any{
			"kind":    "commandExecution",
			"command": cmdLine,
			"status":  status,
			"output":  truncateUTF8(outText, 2048),
		}
		if item.ExitCode != nil {
			payloadObj["exit_code"] = *item.ExitCode
		}
		payload, _ := json.Marshal(payloadObj)
		s.emitSurfaceActivity(frameOffset, turnID, "tool_result", payload, &spi.ActivityEvent{
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
			Title:     title,
			Summary:   summary,
			Detail:    strings.Join(detailParts, "\n"),
			Status:    status,
			SourceRef: callRef,
		})

	case "fileChange":
		paths, summary, detail := formatCodexFileChanges(item.Changes)
		if paths == "" && !completed {
			return
		}
		callRef := formatCodexCallRef(item.CallID, item.CallIDCamel, item.ID)
		title := "文件变更"
		if paths != "" {
			title = truncateUTF8(paths, 120)
		}
		status := "running"
		if completed {
			status = mapCodexActivityStatus(item.Status, hasCodexError(item.Error))
		}
		surfaceRaw := []byte(detail)
		if len(surfaceRaw) == 0 {
			surfaceRaw = []byte(summary)
		}
		s.emitSurfaceActivity(frameOffset, turnID, "tool_diff", surfaceRaw, &spi.ActivityEvent{
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE,
			Title:     title,
			Summary:   summary,
			Detail:    detail,
			Status:    status,
			SourceRef: callRef,
		})

	case "reasoning":
		text := extractCodexReasoningText(item.Summary, item.Content, item.Text)
		if text == "" {
			return
		}
		// 仅当本项尚未通过增量事件发送思考内容时补发一次，避免与 textDelta/summaryTextDelta 重复。
		if item.ID != "" {
			s.stateMu.Lock()
			seen := s.reasoningItems[item.ID]
			if !seen {
				if s.reasoningItems == nil {
					s.reasoningItems = make(map[string]bool)
				}
				s.reasoningItems[item.ID] = true
			}
			s.stateMu.Unlock()
			if seen {
				return
			}
		}
		s.emitSurfaceActivity(frameOffset, turnID, "reasoning_delta", []byte(text), nil)

	case "userMessage":
		text := extractCodexTextList(item.Content, item.Text)
		if text == "" {
			return
		}
		if item.ID != "" {
			s.stateMu.Lock()
			seen := s.userMsgItems[item.ID]
			if !seen {
				if s.userMsgItems == nil {
					s.userMsgItems = make(map[string]bool)
				}
				s.userMsgItems[item.ID] = true
			}
			s.stateMu.Unlock()
			if seen {
				return
			}
		}
		s.emitSurfaceActivity(frameOffset, turnID, "turn_event", []byte(text), &spi.ActivityEvent{
			Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED,
			Title:   "入站任务",
			Summary: truncateUTF8(singleLine(text), 200),
			Detail:  text,
			Status:  "ok",
		})
	}
}

// handleCodexErrorNotif 解析主线程 error 通知，发射标准化 error L2 块与 ERROR 活动。
func (s *codexSession) handleCodexErrorNotif(frameOffset uint64, rawParams json.RawMessage) {
	var p struct {
		TurnID    string          `json:"turnId"`
		WillRetry bool            `json:"willRetry"`
		Error     json.RawMessage `json:"error"`
		Message   string          `json:"message"`
	}
	if json.Unmarshal(rawParams, &p) != nil {
		return
	}
	msg := extractCodexTurnError(p.Error)
	if msg == "" {
		msg = strings.TrimSpace(p.Message)
	}
	if msg == "" {
		return
	}
	title := "执行错误"
	if p.WillRetry {
		title = "执行重试中"
	}
	s.emitSurfaceActivity(frameOffset, spi.TurnID(strings.TrimSpace(p.TurnID)), "error", []byte(msg), &spi.ActivityEvent{
		Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR,
		Title:   title,
		Summary: truncateUTF8(msg, 240),
		Detail:  msg,
		Status:  "error",
	})
}

func (s *codexSession) emitSurfaceActivity(frameOffset uint64, turnHint spi.TurnID, chunkKind string, raw []byte, activity *spi.ActivityEvent) {
	payload := shared.BoundSurfacePayload(raw)
	if len(payload) == 0 && activity == nil {
		return
	}
	s.stateMu.Lock()
	turnID := turnHint
	if turnID == "" {
		turnID = s.activeTurnID
	}
	s.stateMu.Unlock()
	s.emitFact(spi.DriverFact{
		Offset:           s.nextOffset(frameOffset),
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       s.instanceID,
		RunEpoch:         s.runEpoch,
		ConnEpoch:        s.connEpoch,
		TurnID:           turnID,
		SurfaceChunkKind: chunkKind,
		SurfacePayload:   payload,
		Activity:         activity,
		ObservedAt:       time.Now(),
	})
}

// extractCodexTerminalText 从 commandExecution/outputDelta 与 terminalInteraction 提取纯文本输出（绝不透传裸 JSON）。
func extractCodexTerminalText(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] != '{' {
		return raw
	}
	var p struct {
		Delta  string `json:"delta"`
		Output string `json:"output"`
		Text   string `json:"text"`
		Stdin  string `json:"stdin"`
	}
	if json.Unmarshal(trimmed, &p) != nil {
		return nil
	}
	switch {
	case p.Delta != "":
		return []byte(p.Delta)
	case p.Output != "":
		return []byte(p.Output)
	case p.Text != "":
		return []byte(p.Text)
	case p.Stdin != "":
		return []byte(p.Stdin)
	default:
		return nil
	}
}

// extractCodexDiffText 从 fileChange/outputDelta、turn/diff/updated、item/plan/delta 提取可读变更文本。
func extractCodexDiffText(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] != '{' {
		return raw
	}
	var p struct {
		Delta string `json:"delta"`
		Diff  string `json:"diff"`
		Text  string `json:"text"`
	}
	if json.Unmarshal(trimmed, &p) == nil {
		switch {
		case p.Delta != "":
			return []byte(p.Delta)
		case p.Diff != "":
			return []byte(p.Diff)
		case p.Text != "":
			return []byte(p.Text)
		}
	}
	return raw
}

func formatCodexToolName(server, tool string) string {
	srv := strings.TrimSpace(server)
	tl := strings.TrimSpace(tool)
	if srv != "" && tl != "" {
		return srv + "." + tl
	}
	if tl != "" {
		return tl
	}
	if srv != "" {
		return srv
	}
	return "mcp_tool"
}

func extractCodexCommand(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var asList []string
	if json.Unmarshal(trimmed, &asList) == nil {
		return strings.TrimSpace(strings.Join(asList, " "))
	}
	return strings.TrimSpace(string(trimmed))
}

func extractCodexCommandOutput(item codexItemBody) string {
	for _, s := range []string{item.AggregatedOutput, extractCodexRawText(item.Output, 8192)} {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	var parts []string
	if t := strings.TrimSpace(item.Stdout); t != "" {
		parts = append(parts, t)
	}
	if t := strings.TrimSpace(item.Stderr); t != "" {
		parts = append(parts, t)
	}
	return strings.Join(parts, "\n")
}

// handleCodexGenericToolItem 统一处理 custom_tool_call / dynamicToolCall / subAgentActivity 等工具型 item，消除活动流盲区。
func (s *codexSession) handleCodexGenericToolItem(frameOffset uint64, turnID spi.TurnID, completed bool, item codexItemBody, fallbackTitle string) {
	toolName := strings.TrimSpace(item.Name)
	if toolName == "" {
		if strings.TrimSpace(item.Server) != "" || strings.TrimSpace(item.Tool) != "" {
			toolName = formatCodexToolName(item.Server, item.Tool)
		}
	}
	if toolName == "" {
		toolName = strings.TrimSpace(item.Action)
	}
	if toolName == "" {
		toolName = fallbackTitle
	}
	if toolName == "" {
		toolName = strings.TrimSpace(item.Type)
	}
	callRef := formatCodexCallRef(item.CallID, item.CallIDCamel, item.ID)

	if !completed {
		argsText := extractCodexToolInput(item)
		summary := fmt.Sprintf("调用工具 %s", toolName)
		if argsText != "" && argsText != "{}" {
			summary = fmt.Sprintf("调用 %s(%s)", toolName, truncateUTF8(singleLine(argsText), 180))
		}
		payload, _ := json.Marshal(map[string]any{
			"kind":      item.Type,
			"tool":      toolName,
			"arguments": truncateUTF8(argsText, 1024),
			"status":    "running",
		})
		s.emitSurfaceActivity(frameOffset, turnID, "tool_call", payload, &spi.ActivityEvent{
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:     toolName,
			Summary:   summary,
			Detail:    argsText,
			Status:    "running",
			SourceRef: callRef,
		})
		return
	}

	failed := hasCodexError(item.Error) || (item.Success != nil && !*item.Success)
	status := mapCodexActivityStatus(item.Status, failed)
	errText := extractCodexTurnError(item.Error)
	resText := extractCodexGenericToolResult(item)
	detail := resText
	summary := fmt.Sprintf("工具 %s 完成", toolName)
	if status == "error" {
		if errText != "" {
			detail = errText
		}
		if detail != "" {
			summary = fmt.Sprintf("工具 %s 失败: %s", toolName, truncateUTF8(singleLine(detail), 180))
		} else {
			summary = fmt.Sprintf("工具 %s 失败", toolName)
		}
	} else if status == "aborted" {
		summary = fmt.Sprintf("工具 %s 中止", toolName)
	} else if resText != "" {
		summary = fmt.Sprintf("%s -> %s", toolName, truncateUTF8(singleLine(resText), 180))
	}
	payload, _ := json.Marshal(map[string]any{
		"kind":    item.Type,
		"tool":    toolName,
		"status":  status,
		"summary": truncateUTF8(summary, 240),
		"error":   errText,
	})
	s.emitSurfaceActivity(frameOffset, turnID, "tool_result", payload, &spi.ActivityEvent{
		Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
		Title:     toolName,
		Summary:   summary,
		Detail:    detail,
		Status:    status,
		SourceRef: callRef,
	})
}

func (s *codexSession) handleCodexSleepItem(frameOffset uint64, turnID spi.TurnID, completed bool, item codexItemBody) {
	callRef := formatCodexCallRef(item.CallID, item.CallIDCamel, item.ID)
	detail := extractCodexToolInput(item)
	if item.DurationMs > 0 {
		durText := fmt.Sprintf("%dms", item.DurationMs)
		if detail == "" {
			detail = durText
		}
	}
	if !completed {
		summary := "等待休眠"
		if detail != "" {
			summary = "等待休眠: " + truncateUTF8(singleLine(detail), 160)
		}
		payload, _ := json.Marshal(map[string]any{"kind": "sleep", "status": "running", "duration_ms": item.DurationMs})
		s.emitSurfaceActivity(frameOffset, turnID, "tool_call", payload, &spi.ActivityEvent{
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:     "sleep",
			Summary:   summary,
			Detail:    detail,
			Status:    "running",
			SourceRef: callRef,
		})
		return
	}
	status := mapCodexActivityStatus(item.Status, hasCodexError(item.Error))
	summary := fmt.Sprintf("等待休眠结束 (%s)", status)
	if item.DurationMs > 0 {
		summary = fmt.Sprintf("等待休眠结束 (%s, %dms)", status, item.DurationMs)
	}
	payload, _ := json.Marshal(map[string]any{"kind": "sleep", "status": status, "duration_ms": item.DurationMs})
	s.emitSurfaceActivity(frameOffset, turnID, "tool_result", payload, &spi.ActivityEvent{
		Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
		Title:     "sleep",
		Summary:   summary,
		Detail:    detail,
		Status:    status,
		SourceRef: callRef,
	})
}

func formatCodexCallRef(ids ...string) string {
	for _, id := range ids {
		if t := strings.TrimSpace(id); t != "" {
			return "call:" + t
		}
	}
	return ""
}

func extractCodexToolInput(item codexItemBody) string {
	for _, raw := range []json.RawMessage{item.Arguments, item.Input} {
		if t := extractCodexRawText(raw, 2048); t != "" {
			return t
		}
	}
	for _, s := range []string{item.Prompt, item.Message, item.Query, item.Text} {
		if t := strings.TrimSpace(s); t != "" {
			return truncateUTF8(t, 2048)
		}
	}
	return ""
}

func extractCodexGenericToolResult(item codexItemBody) string {
	for _, raw := range []json.RawMessage{item.Result, item.ContentItems, item.Output, item.Content} {
		if t := extractCodexMCPResult(raw); t != "" {
			return t
		}
	}
	if t := strings.TrimSpace(item.Text); t != "" {
		return truncateUTF8(t, 4096)
	}
	return ""
}

func extractCodexRawText(raw json.RawMessage, limit int) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return truncateUTF8(strings.TrimSpace(asStr), limit)
	}
	return compactJSONText(trimmed, limit)
}

func extractCodexMCPResult(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	if listText := extractCodexTextList(trimmed, ""); listText != "" {
		return truncateUTF8(listText, 4096)
	}
	var obj struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Text string `json:"text"`
	}
	if json.Unmarshal(trimmed, &obj) == nil {
		var texts []string
		for _, c := range obj.Content {
			if t := strings.TrimSpace(c.Text); t != "" {
				texts = append(texts, t)
			}
		}
		if len(texts) > 0 {
			return strings.Join(texts, "\n")
		}
		if t := strings.TrimSpace(obj.Text); t != "" {
			return t
		}
	}
	return compactJSONText(trimmed, 4096)
}

func formatCodexFileChanges(changes []codexFileChange) (paths, summary, detail string) {
	if len(changes) == 0 {
		return "", "", ""
	}
	var pathList []string
	var lines []string
	var diffs []string
	for _, ch := range changes {
		p := strings.TrimSpace(ch.Path)
		k := extractFileChangeKind(ch.Kind)
		if p != "" {
			pathList = append(pathList, p)
		}
		if k != "" && p != "" {
			lines = append(lines, fmt.Sprintf("[%s] %s", k, p))
		} else if p != "" {
			lines = append(lines, p)
		}
		if d := strings.TrimSpace(ch.Diff); d != "" {
			diffs = append(diffs, d)
		}
	}
	paths = strings.Join(pathList, ", ")
	summary = strings.Join(lines, "; ")
	if summary == "" {
		summary = fmt.Sprintf("修改 %d 个文件", len(changes))
	}
	if len(diffs) > 0 {
		detail = strings.Join(diffs, "\n")
	} else {
		detail = strings.Join(lines, "\n")
	}
	return paths, truncateUTF8(summary, 240), truncateUTF8(detail, 8192)
}

func extractFileChangeKind(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var obj struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(trimmed, &obj) == nil {
		return strings.TrimSpace(obj.Type)
	}
	return ""
}

func extractCodexReasoningText(summaryRaw, contentRaw json.RawMessage, fallback string) string {
	if s := extractCodexTextList(summaryRaw, ""); s != "" {
		return s
	}
	return extractCodexTextList(contentRaw, fallback)
}

func extractCodexTextList(raw json.RawMessage, fallback string) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && string(trimmed) != "null" {
		var asStr string
		if json.Unmarshal(trimmed, &asStr) == nil && strings.TrimSpace(asStr) != "" {
			return strings.TrimSpace(asStr)
		}
		var arr []json.RawMessage
		if json.Unmarshal(trimmed, &arr) == nil {
			var parts []string
			for _, elem := range arr {
				var s string
				if json.Unmarshal(elem, &s) == nil {
					if t := strings.TrimSpace(s); t != "" {
						parts = append(parts, t)
					}
					continue
				}
				var obj struct {
					Text string `json:"text"`
				}
				if json.Unmarshal(elem, &obj) == nil {
					if t := strings.TrimSpace(obj.Text); t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	return strings.TrimSpace(fallback)
}

func hasCodexError(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null" && s != "{}"
}

func mapCodexActivityStatus(status string, failed bool) string {
	if failed {
		return "error"
	}
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "failed", "error":
		return "error"
	case "declined", "cancelled", "canceled", "aborted", "interrupted":
		return "aborted"
	case "inprogress", "in_progress", "running", "pending":
		return "running"
	default:
		return "ok"
	}
}

func compactJSONText(raw json.RawMessage, limit int) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var buf bytes.Buffer
	if json.Compact(&buf, trimmed) == nil {
		return truncateUTF8(buf.String(), limit)
	}
	return truncateUTF8(string(trimmed), limit)
}

func singleLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
