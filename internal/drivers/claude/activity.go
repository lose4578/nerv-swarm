package claude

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

type claudeContentBlock struct {
	Type      string          `json:"type"`
	ID        string          `json:"id,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Text      string          `json:"text,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

func (s *claudeSession) emitChunkWithActivity(frameOffset uint64, chunkKind string, raw []byte, act *spi.ActivityEvent) {
	payload := shared.BoundSurfacePayload(raw)
	if len(payload) == 0 && act == nil {
		return
	}
	s.stateMu.Lock()
	turnID := s.activeTurnID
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
		Activity:         act,
		ObservedAt:       time.Now(),
	})
}

// handleUserToolResults 解析 Claude stream-json 中 user 帧携带的 tool_result 块，发射标准化 tool_result 活动。
func (s *claudeSession) handleUserToolResults(frameOffset uint64, raw []byte) {
	var frame struct {
		Message struct {
			Content []claudeContentBlock `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	for _, b := range frame.Message.Content {
		if b.Type != "tool_result" {
			continue
		}
		s.emitClaudeToolResult(frameOffset, b)
	}
}

func (s *claudeSession) emitClaudeToolUse(frameOffset uint64, b claudeContentBlock) {
	name := strings.TrimSpace(b.Name)
	if name == "" {
		name = "tool"
	}
	args := compactClaudeJSON(b.Input, 2048)
	kind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
	chunkKind := "tool_call"
	lower := strings.ToLower(name)
	if lower == "bash" || lower == "shell" || lower == "command" {
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
	} else if lower == "edit" || lower == "write" || lower == "multiedit" || lower == "notebookedit" {
		kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE
		chunkKind = "tool_diff"
	}
	summary := fmt.Sprintf("调用 %s", name)
	if args != "" && args != "{}" {
		summary = fmt.Sprintf("调用 %s(%s)", name, truncateClaudeUTF8(args, 180))
	}
	payload, _ := json.Marshal(map[string]any{
		"tool":   name,
		"input":  truncateClaudeUTF8(args, 1024),
		"status": "running",
	})
	var sourceRef string
	if id := strings.TrimSpace(b.ID); id != "" {
		sourceRef = "call:" + id
	}
	s.emitChunkWithActivity(frameOffset, chunkKind, payload, &spi.ActivityEvent{
		Kind:      kind,
		Title:     name,
		Summary:   summary,
		Detail:    args,
		Status:    "running",
		SourceRef: sourceRef,
	})
}

func (s *claudeSession) emitClaudeToolResult(frameOffset uint64, b claudeContentBlock) {
	outText := extractClaudeToolResultContent(b.Content)
	status := "ok"
	title := "工具结果"
	if b.ToolUseID != "" {
		title = "工具结果 " + b.ToolUseID
	}
	if b.IsError {
		status = "error"
	}
	summary := truncateClaudeUTF8(strings.Join(strings.Fields(outText), " "), 200)
	if summary == "" {
		if b.IsError {
			summary = "工具调用返回错误"
		} else {
			summary = "工具调用完成"
		}
	}
	payload, _ := json.Marshal(map[string]any{
		"tool_use_id": b.ToolUseID,
		"status":      status,
		"summary":     summary,
	})
	var sourceRef string
	if id := strings.TrimSpace(b.ToolUseID); id != "" {
		sourceRef = "call:" + id
	}
	s.emitChunkWithActivity(frameOffset, "tool_result", payload, &spi.ActivityEvent{
		Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
		Title:     title,
		Summary:   summary,
		Detail:    truncateClaudeUTF8(outText, 8192),
		Status:    status,
		SourceRef: sourceRef,
	})
}

func extractClaudeToolResultContent(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var blocks []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(trimmed, &blocks) == nil {
		var parts []string
		for _, b := range blocks {
			if t := strings.TrimSpace(b.Text); t != "" {
				parts = append(parts, t)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return compactClaudeJSON(trimmed, 4096)
}

func compactClaudeJSON(raw json.RawMessage, limit int) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var buf bytes.Buffer
	if json.Compact(&buf, trimmed) == nil {
		return truncateClaudeUTF8(buf.String(), limit)
	}
	return truncateClaudeUTF8(string(trimmed), limit)
}

func truncateClaudeUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
