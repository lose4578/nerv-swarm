package acpclient

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestACPSessionUpdateSeparationAndRPCErrorFormat(t *testing.T) {
	sess := &acpSession{
		handle:        spi.Handle{InstanceID: "inst-acp-err", RunEpoch: 1, ConnEpoch: 1},
		currentTurnID: "acp-turn-1",
		facts:         shared.NewFactBroadcaster(),
	}
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	sess.handleSessionUpdate(1, json.RawMessage(`{"update":{"sessionUpdate":"available_commands_update","availableCommands":[]}}`))
	sess.handleSessionUpdate(2, json.RawMessage(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"内部思考"}}}`))
	sess.handleSessionUpdate(3, json.RawMessage(`{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"你好，我是协调者"}}}`))
	sess.handleSessionUpdate(4, json.RawMessage(`{"update":{"sessionUpdate":"tool_call","toolCallId":"tc-1"}}`))

	var kinds []string
	var payloads []string
	for range 3 {
		f := <-stream.Events()
		kinds = append(kinds, f.SurfaceChunkKind)
		payloads = append(payloads, string(f.SurfacePayload))
	}
	if kinds[0] != "reasoning_delta" || payloads[0] != "内部思考" {
		t.Fatalf("agent_thought_chunk 应归入 reasoning_delta，实际 kind=%q payload=%q", kinds[0], payloads[0])
	}
	if kinds[1] != "token_delta" || payloads[1] != "你好，我是协调者" {
		t.Fatalf("agent_message_chunk 应提取纯文本 token_delta，实际 kind=%q payload=%q", kinds[1], payloads[1])
	}
	if kinds[2] != "tool_diff" {
		t.Fatalf("tool_call 应归入 tool_diff，实际 kind=%q", kinds[2])
	}

	errMsg := formatACPRPCError(&rpcError{
		Code:    -32001,
		Message: "upstream model quota exceeded",
		Data:    json.RawMessage(`"HTTP 429"`),
	})
	if !strings.Contains(errMsg, "-32001") || !strings.Contains(errMsg, "upstream model quota exceeded") || !strings.Contains(errMsg, "HTTP 429") {
		t.Fatalf("formatACPRPCError 未保留完整错误详情: %q", errMsg)
	}
}
