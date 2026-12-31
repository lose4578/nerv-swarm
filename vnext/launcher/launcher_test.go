package launcher

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	envTestHelperMode = "NERV_LAUNCHER_TEST_HELPER"
	envTestLogFile    = "NERV_LAUNCHER_TEST_LOG"
	envTestPidFile    = "NERV_LAUNCHER_TEST_PID"
	envIgnoreSIGINT   = "NERV_LAUNCHER_TEST_IGNORE_SIGINT"
	envAgyFailLoad    = "NERV_LAUNCHER_TEST_AGY_FAIL_LOAD"
)

type helperCallRecord struct {
	Mode       string            `json:"mode"`
	Args       []string          `json:"args"`
	Cwd        string            `json:"cwd"`
	Env        map[string]string `json:"env"`
	MCPConfig  string            `json:"mcp_config,omitempty"`
	ACPMethods []string          `json:"acp_methods,omitempty"`
	ACPConfigs map[string]string `json:"acp_configs,omitempty"`
	GeminiDir  string            `json:"gemini_dir,omitempty"`
}

func TestMain(m *testing.M) {
	if mode := os.Getenv(envTestHelperMode); mode != "" {
		os.Exit(runTestHelperProcess(mode))
	}
	os.Exit(m.Run())
}

// ---------------- 自重入模拟 CLI 子进程 ----------------

func runTestHelperProcess(mode string) int {
	args := os.Args[1:]
	if len(args) == 1 && (args[0] == "--version" || args[0] == "--probe-ver") {
		fmt.Printf("%s 1.0.0-mock\n", mode)
		return 0
	}
	if mode == "grandchild" {
		time.Sleep(30 * time.Second)
		return 0
	}

	cwd, _ := os.Getwd()
	envMap := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			envMap[k] = v
		}
	}
	rec := helperCallRecord{Mode: mode, Args: args, Cwd: cwd, Env: envMap}

	// 支持中断/强杀测试用的可阻塞模式
	joinedArgs := strings.Join(args, " ")
	if strings.Contains(joinedArgs, "SLEEP_CANCEL") {
		if os.Getenv(envIgnoreSIGINT) == "1" {
			signal.Ignore(syscall.SIGINT)
		}
		exe, _ := os.Executable()
		gc := exec.Command(exe)
		gc.Env = append(os.Environ(), envTestHelperMode+"=grandchild")
		_ = gc.Start()
		gcPID := 0
		if gc.Process != nil {
			gcPID = gc.Process.Pid
		}
		if pf := os.Getenv(envTestPidFile); pf != "" {
			_ = os.WriteFile(pf, []byte(fmt.Sprintf("%d,%d\n", os.Getpid(), gcPID)), 0o600)
		}
		appendHelperRecord(rec)
		time.Sleep(30 * time.Second)
		return 0
	}

	switch mode {
	case "claude":
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "--mcp-config" {
				if raw, err := os.ReadFile(args[i+1]); err == nil {
					rec.MCPConfig = string(raw)
				}
			}
		}
		appendHelperRecord(rec)
		if strings.Contains(joinedArgs, "TRIGGER_ERROR") {
			fmt.Println(`{"type":"result","session_id":"claude-sid-1","is_error":true,"errors":["simulated claude failure"]}`)
			return 1
		}
		if slices.Contains(args, "--fork-session") {
			fmt.Println(`{"type":"result","session_id":"claude-fork-sid-2","model":"claude-sonnet-4-5","result":"claude forked ok","is_error":false}`)
			return 0
		}
		if slices.Contains(args, "--resume") {
			fmt.Println(`{"type":"result","session_id":"claude-sid-1","result":"claude resumed ok","is_error":false,"usage":{"input_tokens":80,"output_tokens":30}}`)
			return 0
		}
		fmt.Println(`{"type":"result","session_id":"claude-sid-1","model":"claude-sonnet-4-5","result":"claude turn1 ok","is_error":false,"total_cost_usd":0.0125,"usage":{"input_tokens":100,"output_tokens":40,"cache_read_input_tokens":200,"cache_creation_input_tokens":50}}`)
		return 0

	case "codex":
		appendHelperRecord(rec)
		if strings.Contains(joinedArgs, "TRIGGER_FAIL") {
			fmt.Println(`{"type":"thread.started","thread_id":"codex-thr-1"}`)
			fmt.Println(`{"type":"turn.failed","error":{"message":"codex simulated error"}}`)
			return 1
		}
		tid := "codex-thr-1"
		if len(args) >= 2 && args[0] == "exec" && args[1] == "fork" {
			tid = "codex-fork-thr-2"
		}
		fmt.Printf(`{"type":"thread.started","thread_id":%q}`+"\n", tid)
		// 先输出一条工具调用前的中间解说，再输出超 100KB 最终答复，验证仅采纳最终 agent_message 且无 64KB 截断
		commentaryJSON, _ := json.Marshal(map[string]any{
			"type": "item.completed",
			"item": map[string]any{"id": "i0", "type": "agent_message", "text": "INTERMEDIATE_COMMENTARY_SHOULD_BE_DROPPED"},
		})
		fmt.Println(string(commentaryJSON))
		bigText := "codex-" + tid + ":" + strings.Repeat("A", 100*1024)
		itemJSON, _ := json.Marshal(map[string]any{
			"type": "item.completed",
			"item": map[string]any{"id": "i1", "type": "agent_message", "text": bigText},
		})
		fmt.Println(string(itemJSON))
		fmt.Println(`{"type":"turn.completed","usage":{"input_tokens":1000,"cached_input_tokens":600,"output_tokens":120}}`)
		return 0

	case "antigravity":
		return runMockACPHelper(rec, args)

	case "opencode":
		appendHelperRecord(rec)
		fmt.Println(`{"type":"text","sessionID":"oc-sid-1","part":{"type":"text","text":"opencode reply"}}`)
		fmt.Println(`{"type":"step_finish","sessionID":"oc-sid-1","part":{"cost":0.003,"tokens":{"input":70,"output":20,"cache":{"read":15,"write":5}}}}`)
		return 0

	case "pi", "dsh":
		appendHelperRecord(rec)
		fmt.Printf("%s reply: %s\n", mode, args[len(args)-1])
		return 0

	case "custom-json":
		appendHelperRecord(rec)
		if slices.Contains(args, "--resumed") {
			fmt.Println(`{"session_id":"cust-sid-1","result":"custom resumed reply"}`)
		} else {
			fmt.Println(`{"session_id":"cust-sid-1","result":"custom first reply"}`)
		}
		return 0

	case "custom-text":
		stdinData, _ := io.ReadAll(os.Stdin)
		rec.Args = append(rec.Args, "STDIN:"+strings.TrimSpace(string(stdinData)))
		appendHelperRecord(rec)
		fmt.Println("plain text custom output")
		return 0
	}
	return 2
}

func runMockACPHelper(rec helperCallRecord, args []string) int {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--gemini-dir" {
			rec.GeminiDir = args[i+1]
		}
	}
	rec.ACPConfigs = map[string]string{}
	reader := bufio.NewReader(os.Stdin)
	writeMsg := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Println(string(b))
	}
	for {
		line, err := readLineBounded(reader, defaultMaxLineBytes)
		if err != nil {
			break
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params map[string]any  `json:"params"`
		}
		if json.Unmarshal(line, &req) != nil {
			continue
		}
		rec.ACPMethods = append(rec.ACPMethods, req.Method)
		switch req.Method {
		case "initialize":
			writeMsg(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"protocolVersion": 1}})
		case "session/load":
			if os.Getenv(envAgyFailLoad) == "1" {
				writeMsg(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32001, "message": "session not found"}})
			} else {
				writeMsg(map[string]any{
					"jsonrpc": "2.0", "id": req.ID,
					"result": map[string]any{"sessionId": req.Params["sessionId"]},
				})
			}
		case "session/new":
			sid := "agy-sid-1"
			if os.Getenv(envAgyFailLoad) == "1" {
				sid = "agy-sid-fallback"
			}
			writeMsg(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"sessionId": sid,
					"configOptions": []map[string]any{
						{"id": "model", "currentValue": "gemini-2.5-pro"},
						{"id": "thought_level", "currentValue": "medium"},
					},
				},
			})
		case "session/set_config_option":
			cfgID, _ := req.Params["configId"].(string)
			val, _ := req.Params["value"].(string)
			rec.ACPConfigs[cfgID] = val
			writeMsg(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
		case "session/prompt":
			writeMsg(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "agy "}}},
			})
			writeMsg(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "chunk ok"}}},
			})
			writeMsg(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{"update": map[string]any{"sessionUpdate": "usage_update", "used": 500, "size": 2000, "outputTokens": 25}},
			})
			writeMsg(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"stopReason": "end_turn",
					"usage": map[string]any{
						"inputTokens": 50, "outputTokens": 25, "cachedReadTokens": 10, "totalCostUsd": 0.004,
					},
				},
			})
		}
	}
	appendHelperRecord(rec)
	return 0
}

func appendHelperRecord(rec helperCallRecord) {
	path := os.Getenv(envTestLogFile)
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	raw, _ := json.Marshal(rec)
	_, _ = f.Write(append(raw, '\n'))
}

func readHelperRecords(t *testing.T, path string) []helperCallRecord {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取辅助记录文件失败 %s: %v", path, err)
	}
	var out []helperCallRecord
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec helperCallRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("解析辅助记录失败: %v (%s)", err, line)
		}
		out = append(out, rec)
	}
	return out
}

// writeHelperWrapper 生成指向当前测试二进制的轻量可执行包装脚本，按驱动注入 NERV_LAUNCHER_TEST_HELPER。
func writeHelperWrapper(t *testing.T, dir, name, mode string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件路径失败: %v", err)
	}
	p := filepath.Join(dir, name)
	script := fmt.Sprintf("#!/bin/sh\nexport %s=%q\nexec %q \"$@\"\n", envTestHelperMode, mode, exe)
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatalf("写入包装脚本 %s 失败: %v", p, err)
	}
	return p
}

func collectTurnEvents(t *testing.T, ch <-chan core.RunnerEvent, turnID string, timeout time.Duration) []core.RunnerEvent {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	var got []core.RunnerEvent
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("等待回合 %s 完成时事件通道意外关闭，已收事件: %+v", turnID, got)
			}
			if turnID != "" && ev.TurnID != "" && ev.TurnID != turnID {
				continue
			}
			got = append(got, ev)
			if ev.Kind == core.RunnerEventTurnDone || ev.Kind == core.RunnerEventTurnFailed {
				return got
			}
		case <-deadline.C:
			t.Fatalf("等待回合 %s 事件超时，已收事件: %+v", turnID, got)
		}
	}
}

// ---------------- 核心端到端测试 ----------------

func TestClaudeSpawnResumeForkAndKill(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "calls.jsonl")
	claudeBin := writeHelperWrapper(t, tmp, "claude", "claude")
	ocBin := writeHelperWrapper(t, tmp, "opencode", "opencode")

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		NodeID:   "node-test",
		ExtraEnv: map[string]string{envTestLogFile: logFile},
		Binaries: map[string]string{"claude": claudeBin, "opencode": ocBin},
	})
	if err != nil {
		t.Fatalf("创建 Launcher 失败: %v", err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		SwarmID:        "sw-1",
		AgentID:        "ag-claude-1",
		AgentName:      "worker-a",
		Role:           core.AgentRoleWorker,
		Harness:        "claude",
		Model:          "claude-sonnet-4-5",
		Effort:         "high",
		WorkDir:        tmp,
		MCPEndpointURL: "http://127.0.0.1:9999/mcp",
		SystemPrompt:   "你是 worker-a",
		InitialPrompt:  "执行任务一",
	})
	if err != nil {
		t.Fatalf("Spawn claude 失败: %v", err)
	}

	// 验证多订阅者扇出与首回合历史回放
	evCh1, err := l.Events(ctx, h)
	if err != nil {
		t.Fatalf("订阅事件流 1 失败: %v", err)
	}
	evCh2, err := l.Events(ctx, h)
	if err != nil {
		t.Fatalf("订阅事件流 2 失败: %v", err)
	}

	evs1 := collectTurnEvents(t, evCh1, "", 5*time.Second)
	evs2 := collectTurnEvents(t, evCh2, "", 5*time.Second)
	if len(evs1) != len(evs2) {
		t.Fatalf("多订阅者事件数不一致: sub1=%d sub2=%d", len(evs1), len(evs2))
	}

	var gotDelta string
	var gotUsage *core.RunnerEvent
	var gotDone bool
	for _, ev := range evs1 {
		if ev.Kind == core.RunnerEventExited {
			t.Fatalf("单回合自然退出绝不能误发 RunnerEventExited")
		}
		if ev.Kind == core.RunnerEventOutputDelta {
			gotDelta += ev.Text
		}
		if ev.Kind == core.RunnerEventUsage {
			cp := ev
			gotUsage = &cp
		}
		if ev.Kind == core.RunnerEventTurnDone {
			gotDone = true
		}
	}
	if !gotDone || gotDelta != "claude turn1 ok" {
		t.Fatalf("Turn1 结果异常: done=%v delta=%q", gotDone, gotDelta)
	}
	if gotUsage == nil || gotUsage.BillableInputTokens != 100 || gotUsage.BillableOutputTokens != 40 ||
		gotUsage.CacheReadTokens != 200 || gotUsage.CacheWriteTokens != 50 || gotUsage.CostUSD == nil || *gotUsage.CostUSD != 0.0125 {
		t.Fatalf("Turn1 原生用量上报不匹配: %+v", gotUsage)
	}

	// 验证 SessionHandle 已刷新真实原生 session_id 且 SessionModel 正确
	liveH, err := l.SessionHandle(h.AgentID)
	if err != nil || liveH.SessionID != "claude-sid-1" {
		t.Fatalf("SessionHandle 未同步真实 session_id: h=%+v err=%v", liveH, err)
	}
	if m := l.SessionModel(h.AgentID); m != "claude-sonnet-4-5" {
		t.Fatalf("SessionModel 预期 claude-sonnet-4-5，实际 %q", m)
	}

	// Turn 2：自动携带 --resume claude-sid-1
	t2, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "继续任务二"})
	if err != nil {
		t.Fatalf("SendTurn Turn2 失败: %v", err)
	}
	evsT2 := collectTurnEvents(t, evCh1, t2, 5*time.Second)
	if evsT2[len(evsT2)-1].Kind != core.RunnerEventTurnDone {
		t.Fatalf("Turn2 预期 TurnDone，实际 %+v", evsT2)
	}

	// 验证原生 Fork（claude -> claude）
	forkH, err := l.Fork(ctx, core.ForkRequest{
		Source: liveH,
		Spawn: core.SpawnRequest{
			AgentID:       "ag-claude-fork",
			AgentName:     "worker-fork",
			Harness:       "claude",
			WorkDir:       tmp,
			InitialPrompt: "分叉任务",
		},
	})
	if err != nil || forkH.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("同驱动 claude Fork 预期 ForkModeNativeSession: h=%+v err=%v", forkH, err)
	}
	forkEvCh, _ := l.Events(ctx, forkH)
	collectTurnEvents(t, forkEvCh, "", 5*time.Second)
	liveForkH, _ := l.SessionHandle(forkH.AgentID)
	if liveForkH.SessionID != "claude-fork-sid-2" {
		t.Fatalf("Fork 后会话应更新为新 session_id，实际 %+v", liveForkH)
	}
	// Fork 后 Turn 2 不应再带 --fork-session，而应带 --resume claude-fork-sid-2
	ft2, err := l.SendTurn(ctx, forkH, core.TurnRequest{Prompt: "分叉二回合"})
	if err != nil {
		t.Fatalf("Fork Turn2 失败: %v", err)
	}
	collectTurnEvents(t, forkEvCh, ft2, 5*time.Second)

	// 验证跨驱动诚实退化 Fork（claude -> opencode）
	degH, err := l.Fork(ctx, core.ForkRequest{
		Source:       liveH,
		HandoffBrief: "交接关键上下文摘要",
		Spawn: core.SpawnRequest{
			AgentID:       "ag-deg-oc",
			AgentName:     "worker-oc",
			Harness:       "opencode",
			WorkDir:       tmp,
			InitialPrompt: "接手任务",
		},
	})
	if err != nil || degH.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("跨驱动 Fork 预期 ForkModeGroundTruthHandoff: h=%+v err=%v", degH, err)
	}
	degCh, _ := l.Events(ctx, degH)
	collectTurnEvents(t, degCh, "", 5*time.Second)

	// 检查记录的 CLI 参数与 MCP JSON 临时文件
	recs := readHelperRecords(t, logFile)
	if len(recs) != 5 {
		t.Fatalf("预期 5 次 CLI 调用记录，实际 %d", len(recs))
	}
	if !strings.Contains(recs[0].MCPConfig, `"nerv_agent"`) || !strings.Contains(recs[0].MCPConfig, "http://127.0.0.1:9999/mcp") {
		t.Fatalf("Turn1 MCP JSON 配置异常: %s", recs[0].MCPConfig)
	}
	if !slices.Contains(recs[0].Args, "--strict-mcp-config") || !slices.Contains(recs[0].Args, "--dangerously-skip-permissions") {
		t.Fatalf("Turn1 缺少必要参数: %v", recs[0].Args)
	}
	if !slices.Contains(recs[1].Args, "--resume") || !slices.Contains(recs[1].Args, "claude-sid-1") {
		t.Fatalf("Turn2 未自动携带 --resume claude-sid-1: %v", recs[1].Args)
	}
	if !slices.Contains(recs[2].Args, "--fork-session") || !slices.Contains(recs[2].Args, "claude-sid-1") {
		t.Fatalf("Fork Turn1 未携带 --resume + --fork-session: %v", recs[2].Args)
	}
	if slices.Contains(recs[3].Args, "--fork-session") || !slices.Contains(recs[3].Args, "claude-fork-sid-2") {
		t.Fatalf("Fork Turn2 应切为 --resume 新会话且不再带 --fork-session: %v", recs[3].Args)
	}
	if !strings.Contains(strings.Join(recs[4].Args, " "), "[ground_truth_handoff]") || !strings.Contains(strings.Join(recs[4].Args, " "), "交接关键上下文摘要") {
		t.Fatalf("诚实退化 Fork 未注入 HandoffBrief: %v", recs[4].Args)
	}

	// 验证 Kill 广播 RunnerEventExited、关闭通道并清理临时目录
	sess, _ := l.lookupSession(h.AgentID)
	tempDir := sess.tempDir
	if _, err := os.Stat(filepath.Join(tempDir, "claude-mcp.json")); err != nil {
		t.Fatalf("Kill 前应存在临时 claude-mcp.json: %v", err)
	}
	if err := l.Kill(ctx, h); err != nil {
		t.Fatalf("Kill 失败: %v", err)
	}
	var sawExit bool
	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()
	for ev := range evCh1 {
		if ev.Kind == core.RunnerEventExited {
			sawExit = true
		}
	}
	if !sawExit {
		t.Fatal("Kill 后未收到 RunnerEventExited")
	}
	if _, err := os.Stat(tempDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Kill 后会话临时目录 %s 未被清理: %v", tempDir, err)
	}
}

func TestCodexSpawnResumeForkConfigTomlAndRLimit(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "codex.jsonl")
	codexBin := writeHelperWrapper(t, tmp, "codex", "codex")

	// 构造含宿主 nerv 与 nerv-swarm 的 config.toml（不含 nerv_swarm）
	codexHome := filepath.Join(tmp, "codex-home")
	if err := os.MkdirAll(codexHome, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgToml := "[mcp_servers.nerv]\ncommand = \"nerv-swarm\"\n\n[mcp_servers.\"nerv-swarm\"]\ncommand = \"nerv-swarm\"\n"
	if err := os.WriteFile(filepath.Join(codexHome, "config.toml"), []byte(cfgToml), 0o600); err != nil {
		t.Fatal(err)
	}

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		ExtraEnv: map[string]string{envTestLogFile: logFile, "CODEX_HOME": codexHome},
		Binaries: map[string]string{"codex": codexBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	l.codexRlimitCheck = func() error { return nil }
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID:        "ag-codex-1",
		Harness:        "codex",
		Model:          "gpt-5-codex",
		Effort:         "high",
		WorkDir:        tmp,
		MCPEndpointURL: "http://127.0.0.1:8888/mcp",
		InitialPrompt:  "第一轮",
	})
	if err != nil {
		t.Fatalf("Spawn codex 失败: %v", err)
	}
	evCh, _ := l.Events(ctx, h)
	evs := collectTurnEvents(t, evCh, "", 5*time.Second)

	var deltaBuf strings.Builder
	var usageEv *core.RunnerEvent
	for _, ev := range evs {
		if ev.Kind == core.RunnerEventOutputDelta {
			deltaBuf.WriteString(ev.Text)
		}
		if ev.Kind == core.RunnerEventUsage {
			cp := ev
			usageEv = &cp
		}
	}
	if deltaBuf.Len() < 100*1024 {
		t.Fatalf("超长 100KB NDJSON 行读取被截断，实际长度=%d", deltaBuf.Len())
	}
	if strings.Contains(deltaBuf.String(), "INTERMEDIATE_COMMENTARY_SHOULD_BE_DROPPED") {
		t.Fatalf("Codex 工具前中间解说不得混入最终输出，实际前缀=%q", deltaBuf.String()[:80])
	}
	if usageEv == nil || usageEv.BillableInputTokens != 400 || usageEv.CacheReadTokens != 600 || usageEv.BillableOutputTokens != 120 {
		t.Fatalf("Codex 原生用量换算异常: %+v", usageEv)
	}
	liveH, _ := l.SessionHandle(h.AgentID)
	if liveH.SessionID != "codex-thr-1" {
		t.Fatalf("Codex 未捕获 thread_id: %+v", liveH)
	}

	// Turn 2: codex exec resume codex-thr-1
	t2, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "第二轮"})
	if err != nil {
		t.Fatal(err)
	}
	collectTurnEvents(t, evCh, t2, 5*time.Second)

	// Turn 3: 失败回合仅发 TurnFailed，不发 Exited
	t3, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "TRIGGER_FAIL"})
	if err != nil {
		t.Fatal(err)
	}
	evsFail := collectTurnEvents(t, evCh, t3, 5*time.Second)
	if evsFail[len(evsFail)-1].Kind != core.RunnerEventTurnFailed || !strings.Contains(evsFail[len(evsFail)-1].Error, "codex simulated error") {
		t.Fatalf("失败回合事件异常: %+v", evsFail)
	}

	// Fork: codex exec fork codex-thr-1
	forkH, err := l.Fork(ctx, core.ForkRequest{
		Source: liveH,
		Spawn:  core.SpawnRequest{AgentID: "ag-codex-fork", Harness: "codex", WorkDir: tmp, InitialPrompt: "分叉"},
	})
	if err != nil || forkH.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("Codex 原生 Fork 失败: h=%+v err=%v", forkH, err)
	}
	fCh, _ := l.Events(ctx, forkH)
	collectTurnEvents(t, fCh, "", 5*time.Second)
	if fh, _ := l.SessionHandle(forkH.AgentID); fh.SessionID != "codex-fork-thr-2" {
		t.Fatalf("Codex Fork 后应捕获新 thread_id，实际 %+v", fh)
	}

	recs := readHelperRecords(t, logFile)
	joined0 := strings.Join(recs[0].Args, " ")
	if !strings.Contains(joined0, "mcp_servers.nerv.enabled=false") ||
		!strings.Contains(joined0, "mcp_servers.nerv-swarm.enabled=false") ||
		strings.Contains(joined0, "mcp_servers.nerv_swarm.enabled=false") ||
		!strings.Contains(joined0, `mcp_servers.nerv_agent.url="http://127.0.0.1:8888/mcp"`) {
		t.Fatalf("Codex MCP 参数组装不符: %s", joined0)
	}
	if len(recs[1].Args) < 3 || recs[1].Args[0] != "exec" || recs[1].Args[1] != "resume" || recs[1].Args[2] != "codex-thr-1" {
		t.Fatalf("Codex Turn2 未走 exec resume: %v", recs[1].Args)
	}
	if len(recs[3].Args) < 3 || recs[3].Args[0] != "exec" || recs[3].Args[1] != "fork" || recs[3].Args[2] != "codex-thr-1" {
		t.Fatalf("Codex Fork 未走 exec fork: %v", recs[3].Args)
	}

	// 验证 RLIMIT_AS 不足时 Harnesses 诚实标不可用
	l.codexRlimitCheck = func() error { return errors.New("当前进程 RLIMIT_AS 过低测试") }
	caps, err := l.Harnesses(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range caps {
		if c.Name == "codex" {
			if c.Available || !strings.Contains(c.UnavailableReason, "RLIMIT_AS") {
				t.Fatalf("RLIMIT_AS 不足时 codex 应诚实不可用: %+v", c)
			}
		}
	}
	if _, err := l.Spawn(ctx, core.SpawnRequest{AgentID: "ag-codex-blocked", Harness: "codex"}); err == nil {
		t.Fatal("RLIMIT_AS 不足时 Spawn codex 应立即报错")
	}
}

func TestAntigravityACPSpawnLoadFallbackAndEnvCleanup(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "agy.jsonl")
	agyBin := writeHelperWrapper(t, tmp, "agy", "antigravity")

	// 准备假 HOME 下的 OAuth 凭据与 config 文件
	fakeHome := filepath.Join(tmp, "home")
	oauthDir := filepath.Join(fakeHome, ".gemini", "antigravity-cli")
	cfgDir := filepath.Join(fakeHome, ".gemini", "config")
	if err := os.MkdirAll(oauthDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oauthDir, "antigravity-oauth-token"), []byte("secret-oauth"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "settings.json"), []byte(`{"untouched":true}`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("ANTIGRAVITY_LEAK_VAR", "must-strip")
	t.Setenv("PATH", "/tmp/fake/plugin_cli_shims"+string(os.PathListSeparator)+os.Getenv("PATH"))

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		ExtraEnv: map[string]string{envTestLogFile: logFile, "HOME": fakeHome},
		Binaries: map[string]string{"antigravity": agyBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID:        "ag-agy-1",
		Harness:        "antigravity",
		Model:          "gemini-2.5-pro",
		Effort:         "high",
		WorkDir:        tmp,
		MCPEndpointURL: "http://127.0.0.1:7777/mcp",
		InitialPrompt:  "首轮 ACP",
	})
	if err != nil {
		t.Fatalf("Spawn antigravity 失败: %v", err)
	}
	evCh, _ := l.Events(ctx, h)
	evs := collectTurnEvents(t, evCh, "", 5*time.Second)

	var text strings.Builder
	var sawSnap, sawTotal bool
	for _, ev := range evs {
		switch ev.Kind {
		case core.RunnerEventOutputDelta:
			text.WriteString(ev.Text)
		case core.RunnerEventUsage:
			if ev.UsageScope == core.UsageScopeContextSnapshot && ev.FillRatio != nil && *ev.FillRatio == 0.25 {
				sawSnap = true
			}
			if ev.UsageScope == core.UsageScopeTurnTotal && ev.BillableInputTokens == 50 && ev.CostUSD != nil && *ev.CostUSD == 0.004 {
				sawTotal = true
			}
		}
	}
	if text.String() != "agy chunk ok" || !sawSnap || !sawTotal {
		t.Fatalf("Antigravity 首轮产出或原生 usage 不符: text=%q snap=%v total=%v", text.String(), sawSnap, sawTotal)
	}
	liveH, _ := l.SessionHandle(h.AgentID)
	if liveH.SessionID != "agy-sid-1" {
		t.Fatalf("Antigravity 未捕获 sessionId: %+v", liveH)
	}

	// 验证 OAuth 凭据已只读复制到隔离 gemini-dir 且 ~/.gemini/config 未被污染
	sess, _ := l.lookupSession(h.AgentID)
	isoToken := filepath.Join(sess.tempDir, "gemini-dir", "antigravity-cli", "antigravity-oauth-token")
	if raw, err := os.ReadFile(isoToken); err != nil || string(raw) != "secret-oauth" {
		t.Fatalf("隔离 gemini-dir 未正确复制 OAuth 凭据: err=%v raw=%q", err, string(raw))
	}
	if _, err := os.Stat(filepath.Join(sess.tempDir, "gemini-dir", "config")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("不应触碰或复制 ~/.gemini/config")
	}

	// Turn 2: 优先走 session/load
	t2, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "二轮续聊"})
	if err != nil {
		t.Fatal(err)
	}
	collectTurnEvents(t, evCh, t2, 5*time.Second)

	// Resume 模拟 session/load 失败自动回退 session/new
	resH, err := l.Resume(ctx, core.ResumeRequest{
		NativeSessionID: "agy-stale-sid",
		Spawn: core.SpawnRequest{
			AgentID:       "ag-agy-resume",
			Harness:       "antigravity",
			WorkDir:       tmp,
			Env:           map[string]string{envAgyFailLoad: "1"},
			InitialPrompt: "恢复回退测试",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	resCh, _ := l.Events(ctx, resH)
	collectTurnEvents(t, resCh, "", 5*time.Second)
	if liveRes, _ := l.SessionHandle(resH.AgentID); liveRes.SessionID != "agy-sid-fallback" {
		t.Fatalf("session/load 失败后应回退 session/new 获取新会话: %+v", liveRes)
	}

	recs := readHelperRecords(t, logFile)
	if len(recs) != 3 {
		t.Fatalf("预期 3 次 agy 调用，实际 %d", len(recs))
	}
	if _, leaked := recs[0].Env["ANTIGRAVITY_LEAK_VAR"]; leaked {
		t.Fatal("父进程 ANTIGRAVITY_* 环境变量未被清理")
	}
	if strings.Contains(recs[0].Env["PATH"], "plugin_cli_shims") {
		t.Fatalf("PATH 中的 plugin_cli_shims 未被剔除: %s", recs[0].Env["PATH"])
	}
	if recs[0].ACPConfigs["model"] != "gemini-2.5-pro" || recs[0].ACPConfigs["thought_level"] != "high" {
		t.Fatalf("ACP set_config_option 参数异常: %+v", recs[0].ACPConfigs)
	}
	if !slices.Contains(recs[1].ACPMethods, "session/load") || slices.Contains(recs[1].ACPMethods, "session/new") {
		t.Fatalf("Turn2 应命中 session/load: %v", recs[1].ACPMethods)
	}
	if !slices.Contains(recs[2].ACPMethods, "session/load") || !slices.Contains(recs[2].ACPMethods, "session/new") {
		t.Fatalf("Resume 回退应先尝试 session/load 再回退 session/new: %v", recs[2].ACPMethods)
	}
}

func TestOpenCodePiDshAndCustomLaunchers(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "misc.jsonl")
	ocBin := writeHelperWrapper(t, tmp, "opencode", "opencode")
	piBin := writeHelperWrapper(t, tmp, "pi", "pi")
	dshBin := writeHelperWrapper(t, tmp, "dsh", "dsh")
	cjBin := writeHelperWrapper(t, tmp, "custom-json", "custom-json")
	ctBin := writeHelperWrapper(t, tmp, "custom-text", "custom-text")

	// 测试 LoadCustomLaunchersFile 三态（缺失 / 非法 / 合法）
	if empty, err := LoadCustomLaunchersFile(filepath.Join(tmp, "missing.json")); err != nil || len(empty) != 0 {
		t.Fatalf("缺失 launchers.json 应返回空 map+nil: %+v %v", empty, err)
	}
	badPath := filepath.Join(tmp, "bad.json")
	_ = os.WriteFile(badPath, []byte(`{"x":{"command":""}}`), 0o600)
	if _, err := LoadCustomLaunchersFile(badPath); err == nil {
		t.Fatal("缺少 command 的自定义启动器应报错")
	}
	launchersPath := filepath.Join(tmp, "launchers.json")
	launchersJSON, _ := json.Marshal(map[string]CustomSpec{
		"My-JSON": {
			Command:    cjBin,
			Args:       []string{"--p", "{{prompt}}", "--mcp", "{{mcp_url}}", "--wd", "{{work_dir}}", "--m", "{{model}}", "--e", "{{effort}}", "--ag", "{{agent_name}}", "--sw", "{{swarm_id}}"},
			ResumeArgs: []string{"--resumed", "--sid", "{{session_id}}", "--p", "{{prompt}}"},
			Env:        map[string]string{"CUSTOM_MARKER": "from-spec"},
			ProbeArgs:  []string{"--probe-ver"},
		},
		"My-Text": {
			Command: ctBin,
			Args:    []string{"--ag", "{{agent_name}}"},
		},
	})
	if err := os.WriteFile(launchersPath, launchersJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	customSpecs, err := LoadCustomLaunchersFile(launchersPath)
	if err != nil {
		t.Fatalf("加载合法 launchers.json 失败: %v", err)
	}

	l, err := New(Config{
		StateDir:    filepath.Join(tmp, "state"),
		ExtraEnv:    map[string]string{envTestLogFile: logFile, "OPENCODE_CONFIG_CONTENT": `{"theme":"dark"}`},
		CustomSpecs: customSpecs,
		Binaries:    map[string]string{"opencode": ocBin, "pi": piBin, "dsh": dshBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	// 1. OpenCode Turn1 + Turn2
	ocH, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID: "ag-oc", Harness: "opencode", Model: "o3", Effort: "medium",
		WorkDir: tmp, MCPEndpointURL: "http://127.0.0.1:6666/mcp", InitialPrompt: "oc 首轮",
	})
	if err != nil {
		t.Fatal(err)
	}
	ocCh, _ := l.Events(ctx, ocH)
	collectTurnEvents(t, ocCh, "", 5*time.Second)
	t2, _ := l.SendTurn(ctx, ocH, core.TurnRequest{Prompt: "oc 二轮"})
	collectTurnEvents(t, ocCh, t2, 5*time.Second)

	// 2. Pi & DSH
	piH, _ := l.Spawn(ctx, core.SpawnRequest{AgentID: "ag-pi", Harness: "pi", WorkDir: tmp, MCPEndpointURL: "http://127.0.0.1:6666/mcp", InitialPrompt: "hi pi"})
	piCh, _ := l.Events(ctx, piH)
	collectTurnEvents(t, piCh, "", 5*time.Second)

	dshH, _ := l.Spawn(ctx, core.SpawnRequest{AgentID: "ag-dsh", Harness: "dsh", WorkDir: tmp, MCPEndpointURL: "http://127.0.0.1:6666/mcp", InitialPrompt: "hi dsh"})
	dshCh, _ := l.Events(ctx, dshH)
	collectTurnEvents(t, dshCh, "", 5*time.Second)

	// 3. Custom JSON (Turn1 Args -> Turn2 ResumeArgs) & Custom Text (stdin)
	cjH, err := l.Spawn(ctx, core.SpawnRequest{
		SwarmID: "sw-c", AgentID: "ag-cj", AgentName: "custom-a", Harness: "my-json",
		Model: "m1", Effort: "low", WorkDir: tmp, MCPEndpointURL: "http://127.0.0.1:5555/mcp", InitialPrompt: "hello custom",
	})
	if err != nil {
		t.Fatal(err)
	}
	cjCh, _ := l.Events(ctx, cjH)
	collectTurnEvents(t, cjCh, "", 5*time.Second)
	ct2, _ := l.SendTurn(ctx, cjH, core.TurnRequest{Prompt: "second custom"})
	collectTurnEvents(t, cjCh, ct2, 5*time.Second)

	ctH, err := l.Spawn(ctx, core.SpawnRequest{AgentID: "ag-ct", AgentName: "plain-a", Harness: "my-text", WorkDir: tmp, InitialPrompt: "from stdin"})
	if err != nil {
		t.Fatal(err)
	}
	ctCh, _ := l.Events(ctx, ctH)
	evsCT := collectTurnEvents(t, ctCh, "", 5*time.Second)
	foundPlain := false
	for _, ev := range evsCT {
		if ev.Kind == core.RunnerEventOutputDelta && ev.Text == "plain text custom output" {
			foundPlain = true
		}
	}
	if !foundPlain {
		t.Fatalf("自定义纯文本启动器未输出预期正文: %+v", evsCT)
	}

	recs := readHelperRecords(t, logFile)
	if len(recs) != 7 {
		t.Fatalf("预期 7 次调用，实际 %d", len(recs))
	}
	// 验证 OpenCode OPENCODE_CONFIG_CONTENT 合并保留原字段并注入 nerv_agent
	if !strings.Contains(recs[0].Env["OPENCODE_CONFIG_CONTENT"], `"theme":"dark"`) ||
		!strings.Contains(recs[0].Env["OPENCODE_CONFIG_CONTENT"], `"nerv_agent"`) {
		t.Fatalf("OPENCODE_CONFIG_CONTENT 异常: %s", recs[0].Env["OPENCODE_CONFIG_CONTENT"])
	}
	if !slices.Contains(recs[1].Args, "--session") || !slices.Contains(recs[1].Args, "oc-sid-1") {
		t.Fatalf("OpenCode Turn2 未携带 --session oc-sid-1: %v", recs[1].Args)
	}
	if !slices.Contains(recs[2].Args, "--print") || recs[2].Env["NERV_MCP_URL"] != "http://127.0.0.1:6666/mcp" {
		t.Fatalf("Pi 启动参数或 NERV_MCP_URL 异常: args=%v mcp=%q", recs[2].Args, recs[2].Env["NERV_MCP_URL"])
	}
	// 验证 Custom JSON 全部 8 占位符与 ResumeArgs
	cj1Args := strings.Join(recs[4].Args, " ")
	for _, want := range []string{"hello custom", "http://127.0.0.1:5555/mcp", tmp, "m1", "low", "custom-a", "sw-c"} {
		if !strings.Contains(cj1Args, want) {
			t.Fatalf("自定义启动器模板占位符替换缺失 %q: %s", want, cj1Args)
		}
	}
	if recs[4].Env["CUSTOM_MARKER"] != "from-spec" {
		t.Fatalf("自定义启动器 Env 未注入: %q", recs[4].Env["CUSTOM_MARKER"])
	}
	if !slices.Contains(recs[5].Args, "--resumed") || !slices.Contains(recs[5].Args, "cust-sid-1") {
		t.Fatalf("自定义启动器 Turn2 未切到 ResumeArgs: %v", recs[5].Args)
	}
	if !slices.Contains(recs[6].Args, "STDIN:from stdin") {
		t.Fatalf("未引用 {{prompt}} 的自定义启动器应通过 stdin 投递提示词: %v", recs[6].Args)
	}
}

func TestResumeAcrossRestartAndReattachUnsupported(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "resume.jsonl")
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

	ctx := context.Background()
	if _, err := l.Reattach(ctx, core.ReattachRequest{AgentID: "ag-1", Harness: "claude", HolderUDS: "/tmp/x.sock"}); !errors.Is(err, core.ErrUnsupported) {
		t.Fatalf("Reattach 必须返回 core.ErrUnsupported，实际: %v", err)
	}

	h, err := l.Resume(ctx, core.ResumeRequest{
		NativeSessionID: "persisted-sid-42",
		Spawn:           core.SpawnRequest{AgentID: "ag-resumed", Harness: "claude", WorkDir: tmp},
	})
	if err != nil || h.SessionID != "persisted-sid-42" {
		t.Fatalf("Resume 失败: h=%+v err=%v", h, err)
	}
	evCh, _ := l.Events(ctx, h)
	tid, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "跨重启唤醒"})
	if err != nil {
		t.Fatal(err)
	}
	collectTurnEvents(t, evCh, tid, 5*time.Second)

	recs := readHelperRecords(t, logFile)
	if len(recs) != 1 || !slices.Contains(recs[0].Args, "--resume") || !slices.Contains(recs[0].Args, "persisted-sid-42") {
		t.Fatalf("Resume 后首条 SendTurn 未携带持久化 session_id: %+v", recs)
	}
}

func TestCancelTurnAndKillProcessGroupNoLeak(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix 进程组信号测试仅在 Unix 运行")
	}
	tmp := t.TempDir()
	pidFile := filepath.Join(tmp, "pids.txt")
	claudeBin := writeHelperWrapper(t, tmp, "claude", "claude")

	l, err := New(Config{
		StateDir: filepath.Join(tmp, "state"),
		ExtraEnv: map[string]string{envTestPidFile: pidFile},
		Binaries: map[string]string{"claude": claudeBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	ctx := context.Background()
	// 1. 忽略 SIGINT 的顽固进程 + 孙进程：验证 CancelTurn 2s 后 SIGKILL 整组且会话仍可续跑 Turn 2
	h, err := l.Spawn(ctx, core.SpawnRequest{
		AgentID: "ag-cancel", Harness: "claude", WorkDir: tmp,
		Env: map[string]string{envIgnoreSIGINT: "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	evCh, _ := l.Events(ctx, h)
	tid1, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "SLEEP_CANCEL"})
	if err != nil {
		t.Fatal(err)
	}
	pids := waitForPIDs(t, pidFile, 3*time.Second)

	if err := l.CancelTurn(ctx, h, tid1); err != nil {
		t.Fatalf("CancelTurn 失败: %v", err)
	}
	evs1 := collectTurnEvents(t, evCh, tid1, 5*time.Second)
	if evs1[len(evs1)-1].Kind != core.RunnerEventTurnFailed {
		t.Fatalf("CancelTurn 后预期 TurnFailed，实际 %+v", evs1)
	}
	assertPIDsDead(t, pids)

	// 会话仍存活，可继续执行正常回合
	tid2, err := l.SendTurn(ctx, h, core.TurnRequest{Prompt: "恢复正常任务"})
	if err != nil {
		t.Fatalf("CancelTurn 后下一回合 SendTurn 失败: %v", err)
	}
	evs2 := collectTurnEvents(t, evCh, tid2, 5*time.Second)
	if evs2[len(evs2)-1].Kind != core.RunnerEventTurnDone {
		t.Fatalf("CancelTurn 后下一回合应正常完成: %+v", evs2)
	}

	// 2. Kill 运行中的进程组 + 孙进程，验证零进程泄漏
	pidFile2 := filepath.Join(tmp, "pids2.txt")
	h2, _ := l.Spawn(ctx, core.SpawnRequest{
		AgentID: "ag-kill", Harness: "claude", WorkDir: tmp,
		Env: map[string]string{envTestPidFile: pidFile2},
	})
	evCh2, _ := l.Events(ctx, h2)
	_, _ = l.SendTurn(ctx, h2, core.TurnRequest{Prompt: "SLEEP_CANCEL"})
	pids2 := waitForPIDs(t, pidFile2, 3*time.Second)

	if err := l.Kill(ctx, h2); err != nil {
		t.Fatalf("Kill 失败: %v", err)
	}
	assertPIDsDead(t, pids2)
	var sawExited bool
	for ev := range evCh2 {
		if ev.Kind == core.RunnerEventExited {
			sawExited = true
		}
	}
	if !sawExited {
		t.Fatal("Kill 后未广播 RunnerEventExited")
	}
}

func TestHarnessEnvIsolationAndLoopbackNoProxy(t *testing.T) {
	tmp := t.TempDir()
	// 校验 LoadHarnessEnvFile 缺失 / 非法 / 合法
	if empty, err := LoadHarnessEnvFile(filepath.Join(tmp, "missing.json")); err != nil || len(empty) != 0 {
		t.Fatalf("缺失 harnesses.json 应返空 map+nil: %+v %v", empty, err)
	}
	badFile := filepath.Join(tmp, "bad.json")
	_ = os.WriteFile(badFile, []byte(`{"claude":{invalid`), 0o600)
	if _, err := LoadHarnessEnvFile(badFile); err == nil {
		t.Fatal("非法 harnesses.json 必须报错")
	}
	goodFile := filepath.Join(tmp, "harnesses.json")
	_ = os.WriteFile(goodFile, []byte(`{
		"Claude": {
			"set": {"HTTP_PROXY": "http://127.0.0.1:17848"},
			"unset": ["OPENAI_API_KEY", "http_proxy", "NO_PROXY"]
		}
	}`), 0o600)
	specs, err := LoadHarnessEnvFile(goodFile)
	if err != nil {
		t.Fatalf("加载合法 harnesses.json 失败: %v", err)
	}

	t.Setenv("OPENAI_API_KEY", "sk-parent-secret")
	t.Setenv("http_proxy", "socks5://127.0.0.1:1080")
	t.Setenv("NO_PROXY", "corp.internal")
	t.Setenv("no_proxy", "intra.local")

	logFile := filepath.Join(tmp, "env.jsonl")
	claudeBin := writeHelperWrapper(t, tmp, "claude", "claude")
	l, err := New(Config{
		StateDir:   filepath.Join(tmp, "state"),
		ExtraEnv:   map[string]string{envTestLogFile: logFile},
		HarnessEnv: specs,
		Binaries:   map[string]string{"claude": claudeBin},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close(context.Background()) }()

	h, err := l.Spawn(context.Background(), core.SpawnRequest{AgentID: "ag-env", Harness: "claude", WorkDir: tmp, InitialPrompt: "check env"})
	if err != nil {
		t.Fatal(err)
	}
	evCh, _ := l.Events(context.Background(), h)
	collectTurnEvents(t, evCh, "", 5*time.Second)

	recs := readHelperRecords(t, logFile)
	env := recs[0].Env
	if _, exists := env["OPENAI_API_KEY"]; exists {
		t.Fatal("Unset 中的 OPENAI_API_KEY 必须被真正移除")
	}
	if _, exists := env["http_proxy"]; exists {
		t.Fatal("Unset 中的 http_proxy 必须被真正移除")
	}
	if env["HTTP_PROXY"] != "http://127.0.0.1:17848" {
		t.Fatalf("Set 中的 HTTP_PROXY 未生效: %q", env["HTTP_PROXY"])
	}
	// NO_PROXY 即使被 Unset 也必须包含全部回环放行项，且不残留 corp.internal
	if env["NO_PROXY"] != "127.0.0.1,localhost,::1" {
		t.Fatalf("Unset NO_PROXY 后应仅保留回环地址，实际: %q", env["NO_PROXY"])
	}
	if !strings.Contains(env["no_proxy"], "intra.local") || !strings.Contains(env["no_proxy"], "127.0.0.1") || !strings.Contains(env["no_proxy"], "::1") {
		t.Fatalf("no_proxy 未合并回环地址: %q", env["no_proxy"])
	}
}

func TestProbeDoctorAndRLimitUnit(t *testing.T) {
	if got := KnownHarnesses(); len(got) != 6 || !slices.Contains(got, "antigravity") || !slices.Contains(got, "claude") {
		t.Fatalf("KnownHarnesses 异常: %v", got)
	}
	if !SupportsNativeFork("claude") || !SupportsNativeFork("codex") || SupportsNativeFork("opencode") {
		t.Fatal("SupportsNativeFork 仅 claude 与 codex 应返回 true")
	}

	// 验证 RLIMIT_AS 软限自动拉高与硬限不足诊断
	if runtime.GOOS != "windows" {
		var raised syscall.Rlimit
		err := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = 8 << 30
				rl.Max = rlimInfinity()
				return nil
			},
			func(_ int, rl *syscall.Rlimit) error {
				raised = *rl
				return nil
			},
		)
		if err != nil || raised.Cur != rlimInfinity() {
			t.Fatalf("软限不足但硬限充足时应自动拉高: err=%v raised=%+v", err, raised)
		}
		errLow := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = 8 << 30
				rl.Max = 16 << 30
				return nil
			},
			func(_ int, _ *syscall.Rlimit) error { return nil },
		)
		if errLow == nil || !strings.Contains(errLow.Error(), "RLIMIT_AS") {
			t.Fatalf("硬限不足时应返回中文诊断错误: %v", errLow)
		}
	}
	if _, err := QueryAddressSpaceLimitStatus(); err != nil {
		t.Fatalf("QueryAddressSpaceLimitStatus 失败: %v", err)
	}

	// 在隔离 PATH 中验证 ProbeDoctorBinaries 与 Launcher.Harnesses
	binDir := t.TempDir()
	writeHelperWrapper(t, binDir, "claude", "claude")
	writeHelperWrapper(t, binDir, "agy", "antigravity")
	customBin := writeHelperWrapper(t, binDir, "mycli", "custom-json")
	t.Setenv("PATH", binDir)

	checks := ProbeDoctorBinaries(context.Background())
	if len(checks) != 6 {
		t.Fatalf("ProbeDoctorBinaries 预期 6 项，实际 %d", len(checks))
	}
	byName := map[string]BinaryCheck{}
	for _, c := range checks {
		byName[c.Harness] = c
	}
	if !byName["claude"].Available || !strings.Contains(byName["claude"].Version, "1.0.0-mock") {
		t.Fatalf("claude 探测失败: %+v", byName["claude"])
	}
	if !byName["antigravity"].Available || byName["codex"].Available {
		t.Fatalf("ProbeDoctorBinaries 可用性判定异常: agy=%+v codex=%+v", byName["antigravity"], byName["codex"])
	}

	l, err := New(Config{
		StateDir: t.TempDir(),
		CustomSpecs: map[string]CustomSpec{
			"mycli": {Command: customBin, ProbeArgs: []string{"--probe-ver"}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	caps, err := l.Harnesses(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	foundCustom := false
	for _, c := range caps {
		if c.Name == "mycli" && c.Available && strings.Contains(c.Version, "1.0.0-mock") {
			foundCustom = true
		}
	}
	if !foundCustom {
		t.Fatalf("Launcher.Harnesses 未正确探测自定义启动器 mycli: %+v", caps)
	}
}

func waitForPIDs(t *testing.T, pidFile string, timeout time.Duration) []int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(pidFile); err == nil {
			line := strings.TrimSpace(string(raw))
			if line != "" {
				var pids []int
				for _, p := range strings.Split(line, ",") {
					if n, err := strconv.Atoi(strings.TrimSpace(p)); err == nil && n > 0 {
						pids = append(pids, n)
					}
				}
				if len(pids) > 0 {
					return pids
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待进程写入 PID 文件 %s 超时", pidFile)
	return nil
}

func assertPIDsDead(t *testing.T, pids []int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for _, pid := range pids {
		for {
			err := syscall.Kill(pid, 0)
			if errors.Is(err, syscall.ESRCH) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("进程 PID=%d 未被清理，疑似泄漏", pid)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
}
