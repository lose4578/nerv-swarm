package codex

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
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
			"item": map[string]any{"id": "sub1", "type": "mcpToolCall", "server": "nerv", "tool": "subagent_only_tool"},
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
			"item": map[string]any{"id": "m2", "type": "mcpToolCall", "server": "nerv_agent", "tool": "board_read", "arguments": map[string]any{"limit": 10}},
		},
	})
	push(7, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "m2", "type": "mcpToolCall", "server": "nerv_agent", "tool": "board_read", "status": "completed", "result": map[string]any{"text": "head=9"}},
		},
	})
	push(8, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c1", "type": "commandExecution", "command": []string{"go", "test", "./..."}, "cwd": "/repo"},
		},
	})
	push(9, map[string]any{
		"method": "item/commandExecution/outputDelta",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1", "itemId": "c1", "delta": "PASS\n"},
	})
	push(10, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c1", "type": "commandExecution", "command": "go test ./...", "exitCode": exit0, "aggregatedOutput": "ok all", "status": "completed"},
		},
	})
	push(11, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "c2", "type": "commandExecution", "command": "false", "exitCode": exit1, "stderr": "boom", "status": "failed"},
		},
	})
	push(12, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{
				"id": "f1", "type": "fileChange", "status": "completed",
				"changes": []map[string]any{{"path": "internal/app/foo.go", "kind": "update", "diff": "+hello"}},
			},
		},
	})
	push(13, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main", "turnId": "turn-1",
			"item": map[string]any{"id": "r1", "type": "reasoning", "summary": []string{"分析日志定位根因"}},
		},
	})
	push(14, map[string]any{
		"method": "error",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1", "error": map[string]any{"message": "rate limited"}},
	})
	push(15, map[string]any{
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
	var sawTask, sawMCPStart, sawMCPDone, sawAgentMCPStart, sawAgentMCPDone, sawCmdStart, sawPTY, sawCmdOK, sawCmdFail, sawFile, sawReason, sawErr bool
	for _, f := range facts {
		if f.Kind != spi.FactSurfaceChunk {
			continue
		}
		if f.Activity != nil && strings.Contains(f.Activity.Title, "subagent_only_tool") {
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
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL && f.Activity.Title == "nerv_agent.board_read":
			sawAgentMCPStart = true
		case f.Activity != nil && f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT && f.Activity.Title == "nerv_agent.board_read" && f.Activity.Status == "ok":
			sawAgentMCPDone = true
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
	if !sawTask || !sawMCPStart || !sawMCPDone || !sawAgentMCPStart || !sawAgentMCPDone || !sawCmdStart || !sawPTY || !sawCmdOK || !sawCmdFail || !sawFile || !sawReason || !sawErr {
		t.Fatalf("Codex 结构化活动提取不完整: task=%v mcpStart=%v mcpDone=%v agentMCPStart=%v agentMCPDone=%v cmdStart=%v pty=%v cmdOK=%v cmdFail=%v file=%v reason=%v err=%v",
			sawTask, sawMCPStart, sawMCPDone, sawAgentMCPStart, sawAgentMCPDone, sawCmdStart, sawPTY, sawCmdOK, sawCmdFail, sawFile, sawReason, sawErr)
	}
}

// TestCodex_CommentaryPhaseRouting 验证 commentary 阶段旁白路由至 reasoning_delta（绝不进 token_delta），仅 final_answer 写入 token_delta。
func TestCodex_CommentaryPhaseRouting(t *testing.T) {
	sess := &codexSession{
		instanceID:  "inst-codex-phase",
		runEpoch:    1,
		connEpoch:   1,
		threadID:    "thr-phase",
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

	push(1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-phase", "turn": map[string]any{"id": "turn-p1"}},
	})
	// commentary 阶段先流式输出旁白，随后 completed：必须全部进 reasoning_delta，绝不污染 token_delta
	push(2, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-phase", "turnId": "turn-p1",
			"item": map[string]any{"id": "msg-c1", "type": "agentMessage", "phase": "commentary"},
		},
	})
	push(3, map[string]any{
		"method": "item/agentMessage/delta",
		"params": map[string]any{"threadId": "thr-phase", "turnId": "turn-p1", "itemId": "msg-c1", "delta": "我先检查一下日志..."},
	})
	push(4, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-phase", "turnId": "turn-p1",
			"item": map[string]any{"id": "msg-c1", "type": "agentMessage", "phase": "commentary", "text": "我先检查一下日志..."},
		},
	})
	// 非流式 final_answer（或流式 final_answer）应正常进入 token_delta，不受先前 commentary 影响
	push(5, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-phase", "turnId": "turn-p1",
			"item": map[string]any{"id": "msg-f1", "type": "agentMessage", "phase": "final_answer"},
		},
	})
	push(6, map[string]any{
		"method": "item/agentMessage/delta",
		"params": map[string]any{"threadId": "thr-phase", "turnId": "turn-p1", "itemId": "msg-f1", "delta": "最终结论：已定位根因。"},
	})
	push(7, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-phase", "turnId": "turn-p1",
			"item": map[string]any{"id": "msg-f1", "type": "agentMessage", "phase": "final_answer", "text": "最终结论：已定位根因。"},
		},
	})
	push(8, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-phase", "turn": map[string]any{"id": "turn-p1", "status": "completed"}},
	})

	var reasoningChunks, tokenChunks []string
	dl := time.After(2 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactSurfaceChunk {
				switch f.SurfaceChunkKind {
				case "reasoning_delta":
					reasoningChunks = append(reasoningChunks, string(f.SurfacePayload))
				case "token_delta":
					tokenChunks = append(tokenChunks, string(f.SurfacePayload))
				}
			}
			if f.Kind == spi.FactTurnClosed {
				goto verify
			}
		case <-dl:
			t.Fatal("等待 turn/completed 超时")
		}
	}

verify:
	if strings.Join(reasoningChunks, "") != "我先检查一下日志..." {
		t.Fatalf("commentary 应路由至 reasoning_delta，实际: %v", reasoningChunks)
	}
	if strings.Join(tokenChunks, "") != "最终结论：已定位根因。" {
		t.Fatalf("仅 final_answer 应进入 token_delta，实际: %v", tokenChunks)
	}
}

// TestCodex_CommandNilExitStatusAndExtendedItems 验证：
// 1. commandExecution 在 ExitCode==nil 且 status=declined/failed 时显示 aborted/error 而非 ok；
// 2. custom_tool_call / dynamicToolCall / subAgentActivity / sleep 均正确生成带 call:<id> 的结构化活动。
func TestCodex_CommandNilExitStatusAndExtendedItems(t *testing.T) {
	sess := &codexSession{
		instanceID:  "inst-codex-ext",
		runEpoch:    1,
		connEpoch:   1,
		threadID:    "thr-ext",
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

	falseVal := false
	push(1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-ext", "turn": map[string]any{"id": "turn-ext-1"}},
	})
	// declined 命令且 exitCode=null -> status=aborted，summary 含 (aborted) 且不含 (ok)
	push(2, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "cmd-declined", "type": "commandExecution", "command": "rm -rf /tmp/x", "status": "declined"},
		},
	})
	// failed 命令且 exitCode=null -> status=error，summary 含 (error) 且不含 (ok)
	push(3, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "cmd-failed", "type": "commandExecution", "command": "badcmd", "status": "failed"},
		},
	})
	// custom_tool_call（functions.exec 报 h2 BrokenPipe）
	push(4, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "ct-1", "call_id": "call_exec_1", "type": "custom_tool_call", "name": "functions.exec", "input": "nerv.board_read()"},
		},
	})
	push(5, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "ct-1", "call_id": "call_exec_1", "type": "custom_tool_call", "name": "functions.exec", "status": "failed", "error": map[string]any{"message": "h2 protocol error: BrokenPipe"}},
		},
	})
	// dynamicToolCall（含 success=false 与数组 contentItems）
	push(6, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "dt-1", "type": "dynamicToolCall", "tool": "lookup_docs", "arguments": map[string]any{"q": "uds"}},
		},
	})
	push(7, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "dt-1", "type": "dynamicToolCall", "tool": "lookup_docs", "success": falseVal, "contentItems": []map[string]any{{"text": "doc not found"}}},
		},
	})
	// subAgentActivity & sleep
	push(8, map[string]any{
		"method": "item/started",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "sub-1", "type": "subAgentActivity", "name": "spawn_agent", "prompt": "check status"},
		},
	})
	push(9, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-ext", "turnId": "turn-ext-1",
			"item": map[string]any{"id": "slp-1", "type": "sleep", "durationMs": 500, "status": "completed"},
		},
	})
	push(10, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-ext", "turn": map[string]any{"id": "turn-ext-1", "status": "completed"}},
	})

	var acts []*spi.ActivityEvent
	dl := time.After(2 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Activity != nil {
				acts = append(acts, f.Activity)
			}
			if f.Kind == spi.FactTurnClosed {
				goto verify
			}
		case <-dl:
			t.Fatal("等待 turn/completed 超时")
		}
	}

verify:
	var sawDeclined, sawFailed, sawCustomStart, sawCustomErr, sawDynStart, sawDynErr, sawSub, sawSleep bool
	for _, a := range acts {
		switch {
		case a.SourceRef == "call:cmd-declined":
			if a.Status != "aborted" || !strings.Contains(a.Summary, "(aborted)") || strings.Contains(a.Summary, "(ok)") {
				t.Fatalf("declined 命令活动状态/摘要错误: %+v", a)
			}
			sawDeclined = true
		case a.SourceRef == "call:cmd-failed":
			if a.Status != "error" || !strings.Contains(a.Summary, "(error)") || strings.Contains(a.Summary, "(ok)") {
				t.Fatalf("failed 命令活动状态/摘要错误: %+v", a)
			}
			sawFailed = true
		case a.SourceRef == "call:call_exec_1" && a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL:
			sawCustomStart = a.Title == "functions.exec" && a.Status == "running"
		case a.SourceRef == "call:call_exec_1" && a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT:
			sawCustomErr = a.Status == "error" && strings.Contains(a.Detail, "BrokenPipe")
		case a.SourceRef == "call:dt-1" && a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL:
			sawDynStart = a.Title == "lookup_docs"
		case a.SourceRef == "call:dt-1" && a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT:
			sawDynErr = a.Status == "error" && strings.Contains(a.Detail, "doc not found")
		case a.SourceRef == "call:sub-1":
			sawSub = a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL && a.Title == "spawn_agent"
		case a.SourceRef == "call:slp-1":
			sawSleep = a.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT && a.Title == "sleep" && a.Status == "ok"
		}
	}
	if !sawDeclined || !sawFailed || !sawCustomStart || !sawCustomErr || !sawDynStart || !sawDynErr || !sawSub || !sawSleep {
		t.Fatalf("扩展 item 与 exitLabel 校验未全部通过: declined=%v failed=%v customStart=%v customErr=%v dynStart=%v dynErr=%v sub=%v sleep=%v acts=%+v",
			sawDeclined, sawFailed, sawCustomStart, sawCustomErr, sawDynStart, sawDynErr, sawSub, sawSleep, acts)
	}
}
