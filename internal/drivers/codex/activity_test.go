package codex

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// TestCodexStructuredActivityExtraction 验证 Codex 全量 item/started、item/completed、纯文本 outputDelta、
// error 通知解析及主线程 threadId 严格隔离。
func TestCodexStructuredActivityExtraction(t *testing.T) {
	sess := &codexSession{
		instanceID:  "inst-codex-act",
		runEpoch:    1,
		connEpoch:   1,
		threadID:    "thr-main",
		openedTurns: make(map[spi.TurnID]bool),
		pending:     make(map[string]*pendingApproval),
		facts:       shared.NewFactBroadcaster(),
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

	exit0 := 0
	exit1 := 1
	push(1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-1"}},
	})
	push(2, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "u1", "type": "userMessage", "content": []map[string]any{{"type": "text", "text": "检查服务状态"}}},
		},
	})
	// 子代理线程的 mcpToolCall 与 commandExecution 必须被彻底隔离
	push(3, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-subagent", "turnId": "turn-sub",
			"item": map[string]any{"id": "sub1", "type": "mcpToolCall", "server": "nerv", "tool": "board_read"},
		},
	})
	push(4, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "m1", "type": "mcpToolCall", "server": "nerv", "tool": "board_post", "arguments": map[string]any{"body": "hi"}},
		},
	})
	push(5, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "m1", "type": "mcpToolCall", "server": "nerv", "tool": "board_post", "status": "completed", "result": map[string]any{"text": "posted #9"}},
		},
	})
	push(6, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c1", "type": "commandExecution", "command": []string{"go", "test", "./..."}, "cwd": "/repo"},
		},
	})
	push(7, map[string]any{
		"method": "item/commandExecution/outputDelta",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1", "itemId": "c1", "delta": "PASS\n"},
	})
	push(8, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c1", "type": "commandExecution", "command": "go test ./...", "exitCode": exit0, "aggregatedOutput": "ok all", "status": "completed"},
		},
	})
	push(9, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c2", "type": "commandExecution", "command": "false", "exitCode": exit1, "stderr": "boom", "status": "failed"},
		},
	})
	push(10, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{
				"id": "f1", "type": "fileChange", "status": "completed",
				"changes": []map[string]any{{"path": "internal/app/foo.go", "kind": "update", "diff": "+hello"}},
			},
		},
	})
	push(11, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "r1", "type": "reasoning", "summary": []string{"分析日志定位根因"}},
		},
	})
	push(12, map[string]any{
		"method": "error",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1", "error": map[string]any{"message": "rate limited"}},
	})
	push(13, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
	})

	var facts []spi.DriverFact
	dl := time.After(2 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			facts = append(facts, f)
			if f.Kind == spi.FactTurnClosed {
				goto verify
			}
		case <-dl:
			t.Fatalf("等待事件超时，仅收到 %d 条", len(facts))
		}
	}

verify:
	var sawTask, sawMCPStart, sawMCPDone, sawCmdStart, sawPTY, sawCmdOK, sawCmdFail, sawFile, sawReason, sawErr bool
	for _, f := range facts {
		if f.Kind != spi.FactSurfaceChunk {
			continue
		}
		if f.Activity != nil && strings.Contains(f.Activity.Title, "board_read") {
			t.Fatalf("子代理线程工具调用泄露至主线程: %+v", f.Activity)
		}
		switch {
		case f.SurfaceChunkKind == "pty_viewport":
			sawPTY = true
			if string(f.SurfacePayload) != "PASS\n" {
				t.Fatalf("pty_viewport 应提取纯文本 delta（绝不塞裸 JSON），实际: %q", string(f.SurfacePayload))
			}
		case f.SurfaceChunkKind == "reasoning_delta" && string(f.SurfacePayload) == "分析日志定位根因":
			sawReason = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED:
			sawTask = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL && f.Activity.Title == "nerv.board_post":
			sawMCPStart = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT && f.Activity.Title == "nerv.board_post" && f.Activity.Status == "ok":
			sawMCPDone = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND && f.Activity.Status == "running":
			sawCmdStart = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND && f.Activity.Status == "ok" && strings.Contains(f.Activity.Summary, "exit=0"):
			sawCmdOK = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND && f.Activity.Status == "error" && strings.Contains(f.Activity.Summary, "exit=1"):
			sawCmdFail = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE && strings.Contains(f.Activity.Title, "internal/app/foo.go"):
			sawFile = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR && strings.Contains(f.Activity.Summary, "rate limited"):
			sawErr = true
		}
	}
	if !sawTask || !sawMCPStart || !sawMCPDone || !sawCmdStart || !sawPTY || !sawCmdOK || !sawCmdFail || !sawFile || !sawReason || !sawErr {
		t.Fatalf("Codex 结构化活动提取不完整: task=%v mcpStart=%v mcpDone=%v cmdStart=%v pty=%v cmdOK=%v cmdFail=%v file=%v reason=%v err=%v",
			sawTask, sawMCPStart, sawMCPDone, sawCmdStart, sawPTY, sawCmdOK, sawCmdFail, sawFile, sawReason, sawErr)
	}
}
