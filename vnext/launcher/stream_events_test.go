package launcher

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// writeMockScript 生成临时可执行脚本用于精细验证各 Harness 的流式 NDJSON 协议解析。
func writeMockScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("写入模拟脚本 %s 失败: %v", p, err)
	}
	return p
}

func TestClaudeStreamJSONRealtimeEventsAndDedup(t *testing.T) {
	tmp := t.TempDir()
	argsFile := filepath.Join(tmp, "claude-args.txt")
	gateFile := filepath.Join(tmp, "release.gate")

	// 1. 实时流式：先发 init + assistant(text + tool_use)，阻塞等待测试侧实时收到事件后再发第二段与 result。
	streamScript := writeMockScript(t, tmp, "claude-stream", fmt.Sprintf(`
printf '%%s\n' "$@" > %q
printf '%%s\n' '{"type":"system","subtype":"init","session_id":"claude-init-sid","model":"claude-opus-4-6"}'
printf '%%s\n' '{"type":"assistant","session_id":"claude-init-sid","message":{"model":"claude-opus-4-6","content":[{"type":"thinking","thinking":"内部思考不应进入输出"},{"type":"text","text":"第一步：检查代码"},{"type":"tool_use","id":"tu-1","name":"Read","input":{"file_path":"vnext/launcher/backends.go","limit":50}}]}}'
while [ ! -f %q ]; do sleep 0.02; done
printf '%%s\n' '{"type":"assistant","session_id":"claude-init-sid","message":{"model":"claude-opus-4-6","content":[{"type":"text","text":"结论：已验证"}]}}'
printf '%%s\n' '{"type":"result","subtype":"success","session_id":"claude-final-sid","result":"结论：已验证","is_error":false,"total_cost_usd":0.0234,"usage":{"input_tokens":300,"output_tokens":90,"cache_read_input_tokens":500,"cache_creation_input_tokens":100}}'
`, argsFile, gateFile))

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		Binaries: map[string]string{"claude": streamScript},
	})
	if err != nil {
		t.Fatalf("创建 Launcher 失败: %v", err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID:       "ag-claude-stream",
		Harness:       "claude",
		WorkDir:       tmp,
		InitialPrompt: "检查流式输出",
	})
	if err != nil {
		t.Fatalf("Spawn claude 失败: %v", err)
	}
	evCh, err := l.Events(ctx, h)
	if err != nil {
		t.Fatalf("订阅事件失败: %v", err)
	}

	// 在未放行 gateFile 之前，必须实时收到首条 text delta 与 tool_call。
	var gotEarlyDelta string
	var gotEarlyTool *core.RunnerEvent
	earlyDeadline := time.NewTimer(5 * time.Second)
	defer earlyDeadline.Stop()
	for gotEarlyDelta == "" || gotEarlyTool == nil {
		select {
		case ev := <-evCh:
			switch ev.Kind {
			case core.RunnerEventOutputDelta:
				gotEarlyDelta += ev.Text
			case core.RunnerEventToolCall:
				cp := ev
				gotEarlyTool = &cp
			case core.RunnerEventTurnDone, core.RunnerEventTurnFailed:
				t.Fatalf("放行门闩前不应提前结束回合: %+v", ev)
			}
		case <-earlyDeadline.C:
			t.Fatalf("等待实时流式事件超时: delta=%q tool=%+v", gotEarlyDelta, gotEarlyTool)
		}
	}
	if gotEarlyDelta != "第一步：检查代码" {
		t.Fatalf("实时首段增量文本不符: %q", gotEarlyDelta)
	}
	if gotEarlyTool.ToolName != "Read" || gotEarlyTool.ToolArgs != `{"file_path":"vnext/launcher/backends.go","limit":50}` {
		t.Fatalf("实时 tool_use 映射不符: %+v", gotEarlyTool)
	}

	// 放行门闩，收集本回合剩余事件。
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatalf("写入放行门闩失败: %v", err)
	}
	rest := collectTurnEvents(t, evCh, "", 5*time.Second)

	fullDelta := gotEarlyDelta
	var gotUsage *core.RunnerEvent
	var gotDone bool
	for _, ev := range rest {
		switch ev.Kind {
		case core.RunnerEventOutputDelta:
			fullDelta += ev.Text
		case core.RunnerEventUsage:
			cp := ev
			gotUsage = &cp
		case core.RunnerEventTurnDone:
			gotDone = true
		}
	}
	if !gotDone {
		t.Fatalf("未收到 TurnDone: %+v", rest)
	}
	if fullDelta != "第一步：检查代码结论：已验证" {
		t.Fatalf("流式输出与末帧 result 发生重复或错漏: %q", fullDelta)
	}
	if gotUsage == nil || gotUsage.BillableInputTokens != 300 || gotUsage.BillableOutputTokens != 90 ||
		gotUsage.CacheReadTokens != 500 || gotUsage.CacheWriteTokens != 100 || gotUsage.CostUSD == nil || *gotUsage.CostUSD != 0.0234 {
		t.Fatalf("Claude result 用量与费用不符: %+v", gotUsage)
	}
	liveH, err := l.SessionHandle(h.AgentID)
	if err != nil || liveH.SessionID != "claude-final-sid" {
		t.Fatalf("未提取 result 末帧权威 session_id: h=%+v err=%v", liveH, err)
	}
	if m := l.SessionModel(h.AgentID); m != "claude-opus-4-6" {
		t.Fatalf("ObservedModel 预期 claude-opus-4-6，实际 %q", m)
	}

	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("读取参数记录失败: %v", err)
	}
	gotArgs := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	if !slices.Contains(gotArgs, "--output-format") || !slices.Contains(gotArgs, "stream-json") || !slices.Contains(gotArgs, "--verbose") {
		t.Fatalf("Claude 必须携带 --output-format stream-json --verbose，实际: %v", gotArgs)
	}

	// 2. 整回合仅发过 tool_use 未发过文本时，应从 result.result 补发一次最终正文；并校验超长 UTF-8 参数截断。
	longCN := strings.Repeat("中文参数", 700)
	toolOnlyLine, _ := json.Marshal(map[string]any{
		"type":       "assistant",
		"session_id": "claude-fallback-sid",
		"message": map[string]any{
			"content": []map[string]any{
				{"type": "tool_use", "id": "tu-big", "name": "Write", "input": map[string]any{"file_path": "a.txt", "content": longCN}},
			},
		},
	})
	fallbackScript := writeMockScript(t, tmp, "claude-fallback", fmt.Sprintf(`
printf '%%s\n' %q
printf '%%s\n' '{"type":"result","session_id":"claude-fallback-sid","result":"仅末帧补发正文","is_error":false}'
`, string(toolOnlyLine)))

	l2, err := New(Config{StateDir: filepath.Join(tmp, "state2"), Binaries: map[string]string{"claude": fallbackScript}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l2.Close(context.Background()) }()

	h2, err := l2.Spawn(ctx, core.SpawnRequest{AgentID: "ag-claude-fb", Harness: "claude", WorkDir: tmp, InitialPrompt: "fallback"})
	if err != nil {
		t.Fatal(err)
	}
	ch2, _ := l2.Events(ctx, h2)
	evs2 := collectTurnEvents(t, ch2, "", 5*time.Second)

	var fbDelta string
	var fbTools []core.RunnerEvent
	for _, ev := range evs2 {
		if ev.Kind == core.RunnerEventOutputDelta {
			fbDelta += ev.Text
		}
		if ev.Kind == core.RunnerEventToolCall {
			fbTools = append(fbTools, ev)
		}
	}
	if fbDelta != "仅末帧补发正文" {
		t.Fatalf("未流式发文本时应补发一次 result.result，实际: %q", fbDelta)
	}
	if len(fbTools) != 1 || fbTools[0].ToolName != "Write" || !utf8.ValidString(fbTools[0].ToolArgs) ||
		!strings.HasSuffix(fbTools[0].ToolArgs, "...") || len(fbTools[0].ToolArgs) > defaultMaxToolArgsBytes+3 {
		t.Fatalf("超长 UTF-8 ToolArgs 压缩截断异常: %+v", fbTools)
	}

	// 3. 流式阶段已输出文本但 result 报 is_error=true 时，必须返回 TurnFailed 并保留错误原因。
	errScript := writeMockScript(t, tmp, "claude-err", `
printf '%s\n' '{"type":"assistant","session_id":"claude-err-sid","message":{"content":[{"type":"text","text":"尝试执行..."}]}}'
printf '%s\n' '{"type":"result","session_id":"claude-err-sid","is_error":true,"errors":["quota exceeded"]}'
exit 1
`)
	lErr, err := New(Config{StateDir: filepath.Join(tmp, "state-err"), Binaries: map[string]string{"claude": errScript}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lErr.Close(context.Background()) }()

	hErr, err := lErr.Spawn(ctx, core.SpawnRequest{AgentID: "ag-claude-err", Harness: "claude", WorkDir: tmp, InitialPrompt: "err"})
	if err != nil {
		t.Fatal(err)
	}
	chErr, _ := lErr.Events(ctx, hErr)
	evsErr := collectTurnEvents(t, chErr, "", 5*time.Second)
	if last := evsErr[len(evsErr)-1]; last.Kind != core.RunnerEventTurnFailed || !strings.Contains(last.Error, "quota exceeded") {
		t.Fatalf("is_error=true 末帧应返回 TurnFailed 并保留错误原因，实际: %+v", last)
	}
	if liveErr, _ := lErr.SessionHandle(hErr.AgentID); liveErr.SessionID != "claude-err-sid" {
		t.Fatalf("错误回合也应捕获 session_id，实际: %+v", liveErr)
	}

	// 4. 缺失 result 帧且退出码为 0 时必须报错。
	noResultScript := writeMockScript(t, tmp, "claude-noresult", `printf '%s\n' 'not-json-output'`)
	l3, err := New(Config{StateDir: filepath.Join(tmp, "state3"), Binaries: map[string]string{"claude": noResultScript}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l3.Close(context.Background()) }()

	h3, err := l3.Spawn(ctx, core.SpawnRequest{AgentID: "ag-claude-nr", Harness: "claude", WorkDir: tmp, InitialPrompt: "noresult"})
	if err != nil {
		t.Fatal(err)
	}
	ch3, _ := l3.Events(ctx, h3)
	evs3 := collectTurnEvents(t, ch3, "", 5*time.Second)
	if last := evs3[len(evs3)-1]; last.Kind != core.RunnerEventTurnFailed || !strings.Contains(last.Error, "result") {
		t.Fatalf("缺少 result 帧时应返回 TurnFailed，实际: %+v", last)
	}
}

func TestCodexStreamToolCallsAndDebateIsolation(t *testing.T) {
	tmp := t.TempDir()
	codexScript := writeMockScript(t, tmp, "codex-stream", `
printf '%s\n' '{"type":"thread.started","thread_id":"codex-stream-thr-1"}'
printf '%s\n' '{"type":"item.completed","item":{"id":"m0","type":"agent_message","text":"我会先运行测试并修改文件..."}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c1","type":"command_execution","command":"go test ./vnext/launcher/...","cwd":"/repo","status":"in_progress"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c1","type":"command_execution","command":"go test ./vnext/launcher/...","cwd":"/repo","exit_code":0,"status":"completed"}}'
printf '%s\n' '{"type":"item.started","item":{"id":"c2","type":"command_execution","command":["git","diff","--check"],"status":"in_progress"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"c2","type":"command_execution","command":["git","diff","--check"],"exit_code":2,"status":"failed"}}'
printf '%s\n' '{"type":"item.started","item":{"id":"f1","type":"file_change","changes":[],"status":"in_progress"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"f1","type":"file_change","changes":[{"path":"vnext/launcher/backends.go","kind":"update"}],"status":"completed"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"f2","type":"file_change","changes":[{"path":"a.go","kind":"add"},{"path":"b.go","kind":"update"}],"status":"completed"}}'
printf '%s\n' '{"type":"item.started","item":{"id":"mc1","type":"mcp_tool_call","server":"nerv_agent","tool":"post","arguments":{"text":"进度更新"},"status":"in_progress"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"mc1","type":"mcp_tool_call","server":"nerv_agent","tool":"post","arguments":{"text":"进度更新"},"status":"completed"}}'
printf '%s\n' '{"type":"item.started","item":{"id":"ws1","type":"web_search","query":"go bufio reader bounded"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"ws1","type":"web_search","query":"go bufio reader bounded"}}'
printf '%s\n' '{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"最终立场：采用流式解析方案"}}'
printf '%s\n' '{"type":"turn.completed","usage":{"input_tokens":500,"cached_input_tokens":200,"output_tokens":80}}'
`)

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		Binaries: map[string]string{"codex": codexScript},
	})
	if err != nil {
		t.Fatal(err)
	}
	l.codexRlimitCheck = func() error { return nil }
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID:       "ag-codex-stream",
		Harness:       "codex",
		WorkDir:       tmp,
		InitialPrompt: "请评审方案",
	})
	if err != nil {
		t.Fatal(err)
	}
	evCh, _ := l.Events(ctx, h)
	evs := collectTurnEvents(t, evCh, "", 5*time.Second)

	var tools []core.RunnerEvent
	var delta string
	for _, ev := range evs {
		switch ev.Kind {
		case core.RunnerEventToolCall:
			tools = append(tools, ev)
		case core.RunnerEventOutputDelta:
			delta += ev.Text
		}
	}

	// 验证仅输出最终立场，绝不混入工具前中间解说。
	if delta != "最终立场：采用流式解析方案" {
		t.Fatalf("Codex 最终正文被中间解说污染或缺失: %q", delta)
	}

	// 预期 7 条工具事件：c1(started), c2(started), c2(failed), f1(completed), f2(completed), mc1(started), ws1(started)。
	if len(tools) != 7 {
		t.Fatalf("Codex 工具调用事件数预期 7，实际 %d: %+v", len(tools), tools)
	}
	if tools[0].ToolName != "command_execution" || tools[0].ToolArgs != `{"command":"go test ./vnext/launcher/...","cwd":"/repo"}` || tools[0].Error != "" {
		t.Fatalf("tools[0] 不符: %+v", tools[0])
	}
	if tools[1].ToolName != "command_execution" || tools[1].ToolArgs != `{"command":"git diff --check"}` || tools[1].Error != "" {
		t.Fatalf("tools[1] 不符: %+v", tools[1])
	}
	if tools[2].ToolName != "command_execution" || tools[2].Error != "exit_code=2" {
		t.Fatalf("tools[2] 失败命令未透出 exit_code: %+v", tools[2])
	}
	if tools[3].ToolName != "file_change" || tools[3].ToolArgs != `{"kind":"update","path":"vnext/launcher/backends.go"}` {
		t.Fatalf("tools[3] 单文件 file_change 不符: %+v", tools[3])
	}
	if tools[4].ToolName != "file_change" || tools[4].ToolArgs != `{"paths":["a.go","b.go"]}` {
		t.Fatalf("tools[4] 多文件 file_change 不符: %+v", tools[4])
	}
	if tools[5].ToolName != "nerv_agent.post" || tools[5].ToolArgs != `{"text":"进度更新"}` {
		t.Fatalf("tools[5] mcp_tool_call 不符: %+v", tools[5])
	}
	if tools[6].ToolName != "web_search" || tools[6].ToolArgs != `{"query":"go bufio reader bounded"}` {
		t.Fatalf("tools[6] web_search 不符: %+v", tools[6])
	}
}

func TestAntigravityACPToolCallUpdates(t *testing.T) {
	sess := &managedSession{
		req:        core.SpawnRequest{AgentID: "ag-acp-tool", Harness: "antigravity"},
		evClosedCh: make(chan struct{}),
		subs:       make(map[chan core.RunnerEvent]struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh := sess.subscribe(ctx)
	toolCalls := make(map[string]*acpToolCallState)

	sendUpdate := func(upd map[string]any) {
		raw, err := json.Marshal(map[string]any{"update": upd})
		if err != nil {
			t.Fatal(err)
		}
		handleACPUpdate(sess, "turn-1", raw, toolCalls)
	}

	// 1. 完整 tool_call + 重复 completed update（应去重）。
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "tc-1",
		"name":          "read_file",
		"status":        "in_progress",
		"rawInput":      map[string]any{"path": "vnext/launcher/antigravity.go"},
	})
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-1",
		"status":        "completed",
		"rawOutput":     map[string]any{"ok": true},
	})

	// 2. 先空参 tool_call，再由 tool_call_update 补参（保留原 name），再 failed（透出 Error），重复 failed 去重。
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "tc-2",
		"name":          "run_command",
		"status":        "pending",
		"rawInput":      map[string]any{},
	})
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-2",
		"title":         "正在执行测试",
		"status":        "in_progress",
		"rawInput":      map[string]any{"command": "go test ./..."},
	})
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-2",
		"status":        "failed",
		"rawOutput":     map[string]any{"error": "exit status 1"},
	})
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-2",
		"status":        "failed",
		"rawOutput":     map[string]any{"error": "exit status 1"},
	})

	// 3. 仅收到 tool_call_update（无前置 tool_call），从 title 与 args 提取。
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-3",
		"title":         "edit_file",
		"args":          map[string]any{"path": "vnext/launcher/env.go"},
	})

	// 4. 取消时的空参幽灵更新必须忽略。
	sendUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "tc-ghost",
		"status":        "cancelled",
	})

	var got []core.RunnerEvent
	for len(evCh) > 0 {
		got = append(got, <-evCh)
	}
	if len(got) != 5 {
		t.Fatalf("ACP tool_call 事件数预期 5，实际 %d: %+v", len(got), got)
	}
	if got[0].ToolName != "read_file" || got[0].ToolArgs != `{"path":"vnext/launcher/antigravity.go"}` || got[0].Error != "" {
		t.Fatalf("got[0] 不符: %+v", got[0])
	}
	if got[1].ToolName != "run_command" || got[1].ToolArgs != `{}` {
		t.Fatalf("got[1] 不符: %+v", got[1])
	}
	if got[2].ToolName != "run_command" || got[2].ToolArgs != `{"command":"go test ./..."}` {
		t.Fatalf("got[2] 补参时应保留原工具名 run_command: %+v", got[2])
	}
	if got[3].ToolName != "run_command" || got[3].Error != `{"error":"exit status 1"}` {
		t.Fatalf("got[3] 失败更新应透出 Error: %+v", got[3])
	}
	if got[4].ToolName != "edit_file" || got[4].ToolArgs != `{"path":"vnext/launcher/env.go"}` {
		t.Fatalf("got[4] 独立 tool_call_update 不符: %+v", got[4])
	}

	// 5. 端到端 ACP 子进程校验 runAntigravityTurn 透传 tool_call / tool_call_update 事件。
	tmp := t.TempDir()
	acpScript := writeMockScript(t, tmp, "agy-tool-acp", `
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
      ;;
    *'"method":"session/new"'*)
      printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"agy-tool-sid"}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"e2e-1","name":"read_file","status":"in_progress","rawInput":{"path":"vnext/launcher/antigravity.go"}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"e2e-1","status":"completed"}}}'
      printf '%s\n' '{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"acp done"}}}}'
      printf '%s\n' '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}'
      ;;
  esac
done
`)
	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		Binaries: map[string]string{"antigravity": acpScript},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	h, err := l.Spawn(context.Background(), core.SpawnRequest{
		AgentID:       "ag-acp-e2e",
		Harness:       "antigravity",
		WorkDir:       tmp,
		InitialPrompt: "检查 ACP 工具调用",
	})
	if err != nil {
		t.Fatal(err)
	}
	e2eCh, _ := l.Events(context.Background(), h)
	e2eEvs := collectTurnEvents(t, e2eCh, "", 5*time.Second)
	var e2eTools []core.RunnerEvent
	var e2eText string
	for _, ev := range e2eEvs {
		if ev.Kind == core.RunnerEventToolCall {
			e2eTools = append(e2eTools, ev)
		}
		if ev.Kind == core.RunnerEventOutputDelta {
			e2eText += ev.Text
		}
	}
	if len(e2eTools) != 1 || e2eTools[0].ToolName != "read_file" || e2eTools[0].ToolArgs != `{"path":"vnext/launcher/antigravity.go"}` || e2eText != "acp done" {
		t.Fatalf("端到端 ACP 工具调用与正文事件不符: tools=%+v text=%q", e2eTools, e2eText)
	}
}

func TestOpenCodeStreamToolUse(t *testing.T) {
	tmp := t.TempDir()
	ocScript := writeMockScript(t, tmp, "opencode-tools", `
printf '%s\n' '{"type":"tool_use","sessionID":"oc-tool-sid","part":{"id":"p1","callID":"c1","type":"tool","tool":"bash","state":{"status":"running","input":{"command":"ls -la"}}}}'
printf '%s\n' '{"type":"tool_use","sessionID":"oc-tool-sid","part":{"id":"p1","callID":"c1","type":"tool","tool":"bash","state":{"status":"completed","input":{"command":"ls -la"}}}}'
printf '%s\n' '{"type":"tool_use","sessionID":"oc-tool-sid","part":{"id":"p2","callID":"c2","type":"tool","tool":"edit","state":{"status":"error","error":"permission denied","input":{"path":"x.go"}}}}'
printf '%s\n' '{"type":"tool_use","sessionID":"oc-tool-sid","tool":"read","input":{"file_path":"README.md"}}'
printf '%s\n' '{"type":"text","sessionID":"oc-tool-sid","part":{"type":"text","text":"执行完毕"}}'
printf '%s\n' '{"type":"step_finish","sessionID":"oc-tool-sid","part":{"cost":0.005,"tokens":{"input":100,"output":30,"cache":{"read":20,"write":10}}}}'
`)

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		Binaries: map[string]string{"opencode": ocScript},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID:       "ag-oc-tools",
		Harness:       "opencode",
		WorkDir:       tmp,
		InitialPrompt: "测试工具调用",
	})
	if err != nil {
		t.Fatal(err)
	}
	evCh, _ := l.Events(ctx, h)
	evs := collectTurnEvents(t, evCh, "", 5*time.Second)

	var tools []core.RunnerEvent
	var delta string
	var usageEv *core.RunnerEvent
	for _, ev := range evs {
		switch ev.Kind {
		case core.RunnerEventToolCall:
			tools = append(tools, ev)
		case core.RunnerEventOutputDelta:
			delta += ev.Text
		case core.RunnerEventUsage:
			cp := ev
			usageEv = &cp
		}
	}
	if len(tools) != 3 {
		t.Fatalf("OpenCode tool_use 事件数预期 3，实际 %d: %+v", len(tools), tools)
	}
	if tools[0].ToolName != "bash" || tools[0].ToolArgs != `{"command":"ls -la"}` || tools[0].Error != "" {
		t.Fatalf("OpenCode tools[0] 不符: %+v", tools[0])
	}
	if tools[1].ToolName != "edit" || tools[1].ToolArgs != `{"path":"x.go"}` || tools[1].Error != "permission denied" {
		t.Fatalf("OpenCode tools[1] 不符: %+v", tools[1])
	}
	if tools[2].ToolName != "read" || tools[2].ToolArgs != `{"file_path":"README.md"}` {
		t.Fatalf("OpenCode tools[2] 不符: %+v", tools[2])
	}
	if delta != "执行完毕" {
		t.Fatalf("OpenCode 文本输出不符: %q", delta)
	}
	if usageEv == nil || usageEv.BillableInputTokens != 100 || usageEv.BillableOutputTokens != 30 ||
		usageEv.CacheReadTokens != 20 || usageEv.CacheWriteTokens != 10 || usageEv.CostUSD == nil || *usageEv.CostUSD != 0.005 {
		t.Fatalf("OpenCode 用量上报不符: %+v", usageEv)
	}
	if liveH, _ := l.SessionHandle(h.AgentID); liveH.SessionID != "oc-tool-sid" {
		t.Fatalf("OpenCode session_id 未捕获: %+v", liveH)
	}
}

func TestStripHerdrEnvIsolation(t *testing.T) {
	// 1. 单元测试 stripHerdrEnv 与 buildProcessEnv 剥离父终端变量且保留其他变量。
	base := []string{
		"PATH=/usr/bin",
		"HC_TERMINAL_ID=term-root-1",
		"HC_TERMINAL_SOCKET=/run/user/1001/herdr-core/default.sock",
		"HC_SCOPE=workspace-alpha",
		"HC_OTHER_FLAG=keep-me",
	}
	built := buildProcessEnv(base, nil, nil, nil, HarnessEnvSpec{}, nil)
	for _, k := range []string{"HC_TERMINAL_ID", "HC_TERMINAL_SOCKET", "HC_SCOPE"} {
		if v := lookupEnvValue(built, k); v != "" {
			t.Fatalf("buildProcessEnv 未剥离父终端 Herdr 变量 %s=%q", k, v)
		}
	}
	if v := lookupEnvValue(built, "HC_OTHER_FLAG"); v != "keep-me" {
		t.Fatalf("非目标环境变量 HC_OTHER_FLAG 不应被误删，实际 %q", v)
	}

	// 2. 端到端 Spawn 验证子 Worker 进程收不到父进程继承的 Herdr 环境变量。
	t.Setenv("HC_TERMINAL_ID", "term-parent-99")
	t.Setenv("HC_TERMINAL_SOCKET", "/tmp/herdr-parent.sock")
	t.Setenv("HC_SCOPE", "scope-parent")
	t.Setenv("HC_UNRELATED", "preserve-ok")

	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "herdr-env.jsonl")
	claudeBin := writeHelperWrapper(t, tmp, "claude", "claude")

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		ExtraEnv: map[string]string{envTestLogFile: logFile},
		Binaries: map[string]string{"claude": claudeBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	h, err := l.Spawn(context.Background(), core.SpawnRequest{
		AgentID:       "ag-herdr-iso",
		Harness:       "claude",
		WorkDir:       tmp,
		InitialPrompt: "check herdr env",
	})
	if err != nil {
		t.Fatal(err)
	}
	evCh, _ := l.Events(context.Background(), h)
	collectTurnEvents(t, evCh, "", 5*time.Second)

	recs := readHelperRecords(t, logFile)
	if len(recs) != 1 {
		t.Fatalf("预期 1 次 CLI 调用，实际 %d", len(recs))
	}
	for _, k := range []string{"HC_TERMINAL_ID", "HC_TERMINAL_SOCKET", "HC_SCOPE"} {
		if v, exists := recs[0].Env[k]; exists {
			t.Fatalf("子 Worker 进程泄漏父终端 Herdr 变量 %s=%q", k, v)
		}
	}
	if recs[0].Env["HC_UNRELATED"] != "preserve-ok" {
		t.Fatalf("普通环境变量 HC_UNRELATED 未透传: %q", recs[0].Env["HC_UNRELATED"])
	}
}
