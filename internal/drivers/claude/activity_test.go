package claude

import (
	"encoding/json"
	"testing"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
)

// TestClaudeStructuredActivityExtraction 验证 Claude assistant/user 帧提取 thinking、tool_use（含 Bash 命令与文件修改）与 tool_result。
func TestClaudeStructuredActivityExtraction(t *testing.T) {
	sess := &claudeSession{
		instanceID:   "inst-claude-act",
		runEpoch:     1,
		connEpoch:    1,
		sessionID:    "sess-act",
		activeTurnID: "turn-act-1",
		pending:      make(map[string]*pendingPermission),
		facts:        shared.NewFactBroadcaster(),
	}
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	push := func(offset uint64, obj any) {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		sess.handleDownstreamFrame(&holderv1.DownstreamEventFrame{Offset: offset, Payload: raw})
	}

	push(1, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"content": []map[string]any{
				{"type": "thinking", "thinking": "先运行测试"},
				{"type": "tool_use", "id": "tu-1", "name": "Bash", "input": map[string]any{"command": "go test ./..."}},
				{"type": "tool_use", "id": "tu-2", "name": "Edit", "input": map[string]any{"path": "a.go"}},
			},
		},
	})
	push(2, map[string]any{
		"type": "user",
		"message": map[string]any{
			"content": []map[string]any{
				{"type": "tool_result", "tool_use_id": "tu-1", "content": "ok all tests"},
			},
		},
	})

	var sawCmd, sawEdit, sawReason, sawRes bool
	for range 4 {
		f := <-stream.Events()
		switch {
		case f.SurfaceChunkKind == "reasoning_delta" && string(f.SurfacePayload) == "先运行测试":
			sawReason = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND && f.Activity.Title == "Bash":
			sawCmd = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE && f.Activity.Title == "Edit":
			sawEdit = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT && f.Activity.Status == "ok":
			sawRes = true
		}
	}
	if !sawReason || !sawCmd || !sawEdit || !sawRes {
		t.Fatalf("Claude 结构化活动提取不完整: reason=%v cmd=%v edit=%v res=%v", sawReason, sawCmd, sawEdit, sawRes)
	}
}
