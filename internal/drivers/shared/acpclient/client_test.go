package acpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestMain(m *testing.M) {
	if os.Getenv("NERV_MOCK_ACPCLIENT_HELPER") == "1" {
		runMockACPClientServer()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type recordedRPC struct {
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

type mockSessionRecord struct {
	PWD            string        `json:"pwd"`
	PermissionEnv   string        `json:"permission_env"`
	FinalModel      string        `json:"final_model"`
	FinalThought    string        `json:"final_thought"`
	FinalMode       string        `json:"final_mode"`
	PermReplies     map[string]string `json:"perm_replies,omitempty"`
	Calls           []recordedRPC `json:"calls"`
}

func runMockACPClientServer() {
	fr := shared.NewFrameReader(os.Stdin, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	var writeMu sync.Mutex
	send := func(v any) {
		raw, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		writeMu.Unlock()
	}

	pwd, _ := os.Getwd()
	rec := mockSessionRecord{
		PWD:           pwd,
		PermissionEnv: os.Getenv("NERV_PERMISSION_MODE"),
		FinalModel:    "gemini-4-neon",
		FinalThought:  "high",
		FinalMode:     "default",
	}
	recFile := os.Getenv("MOCK_ACPCLIENT_RECORD_FILE")
	flushRec := func() {
		if recFile != "" {
			raw, _ := json.Marshal(rec)
			_ = os.WriteFile(recFile, raw, 0o600)
		}
	}

	modesProfile := os.Getenv("MOCK_ACPCLIENT_MODES") // "full" | "accept-edits-only" | "none"
	pendingPrompts := make(map[string]json.RawMessage)
	var activePromptID json.RawMessage
	rec.PermReplies = make(map[string]string)

	for {
		line, err := fr.NextFrame()
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params map[string]any  `json:"params"`
			Result map[string]any  `json:"result"`
		}
		if json.Unmarshal(line, &msg) != nil {
			continue
		}
		if msg.Method == "" && len(msg.ID) > 0 {
			permID := normalizeJSONRPCID(msg.ID)
			if outcome, ok := msg.Result["outcome"].(map[string]any); ok {
				if optID, ok := outcome["optionId"].(string); ok {
					rec.PermReplies[permID] = optID
					flushRec()
				}
			}
			if promptID, ok := pendingPrompts[permID]; ok {
				delete(pendingPrompts, permID)
				activePromptID = nil
				send(map[string]any{"jsonrpc": "2.0", "id": promptID, "result": map[string]any{"stopReason": "end_turn"}})
			}
			continue
		}
		rec.Calls = append(rec.Calls, recordedRPC{Method: msg.Method, Params: msg.Params})

		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"protocolVersion": 1},
			})
		case "session/new":
			result := map[string]any{
				"sessionId": "acp-test-sess-1",
				"models": map[string]any{
					"availableModels": []map[string]any{
						{"modelId": "gemini-4-neon-low", "name": "Gemini Neon (Low)"},
						{"modelId": "gemini-4-neon-high", "name": "Gemini Neon (High)"},
						{"modelId": "claude-opus-5-5-low", "name": "Claude Opus 5.5 (Low)"},
					},
				},
				"configOptions": []map[string]any{
					{
						"id": "model",
						"options": []map[string]any{
							{"value": "gemini-4-neon"},
							{"value": "claude-opus-5-5"},
						},
					},
					{
						"id": "thought_level",
						"options": []map[string]any{
							{"value": "low"},
							{"value": "medium"},
							{"value": "high"},
							{"value": "xhigh"},
						},
					},
				},
			}
			switch modesProfile {
			case "accept-edits-only":
				result["modes"] = map[string]any{
					"availableModes": []map[string]any{
						{"id": "default"},
						{"id": "accept-edits"},
						{"id": "plan"},
					},
				}
			case "none":
				// 不宣告 modes 与 configOptions
				delete(result, "models")
				delete(result, "configOptions")
			default:
				result["modes"] = map[string]any{
					"availableModes": []map[string]any{
						{"id": "default"},
						{"id": "accept-edits"},
						{"id": "auto"},
						{"id": "plan"},
					},
				}
			}
			flushRec()
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": result})
		case "session/set_config_option":
			cfgID, _ := msg.Params["configId"].(string)
			val, _ := msg.Params["value"].(string)
			switch cfgID {
			case "model":
				rec.FinalModel = val
				// 复现实机行为：切换 model 会把 thought_level 重置为默认 high
				rec.FinalThought = "high"
			case "thought_level":
				rec.FinalThought = val
			}
			flushRec()
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		case "session/set_model":
			rec.FinalModel, _ = msg.Params["modelId"].(string)
			rec.FinalThought = "high"
			flushRec()
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		case "session/set_mode":
			rec.FinalMode, _ = msg.Params["modeId"].(string)
			flushRec()
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
		case "session/prompt":
			sid, _ := msg.Params["sessionId"].(string)
			promptText := ""
			if items, ok := msg.Params["prompt"].([]any); ok && len(items) > 0 {
				if first, ok := items[0].(map[string]any); ok {
					promptText, _ = first["text"].(string)
				}
			}
			switch promptText {
			case "PERM_NERV_MCP":
				permID := "jetski-acp-front:nerv"
				pendingPrompts[permID] = append(json.RawMessage(nil), msg.ID...)
				activePromptID = append(json.RawMessage(nil), msg.ID...)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      permID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sid,
						"toolCall": map[string]any{
							"toolCallId": "call_nerv_1",
							"name":       "call_mcp_tool",
							"title":      "MCP Tool board_read",
							"kind":       "execute",
							"args": map[string]any{
								"ServerName": "nerv",
								"ToolName":   "board_read",
								"Arguments":  map[string]any{"seqs": []int{1, 2}},
							},
						},
						"options": []map[string]any{
							{"optionId": "allow_once_id", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject_once_id", "name": "Reject once", "kind": "reject_once"},
						},
					},
				})
			case "PERM_READ_ONLY":
				permID := "jetski-acp-front:read"
				pendingPrompts[permID] = append(json.RawMessage(nil), msg.ID...)
				activePromptID = append(json.RawMessage(nil), msg.ID...)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      permID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sid,
						"toolCall": map[string]any{
							"toolCallId": "call_read_1",
							"name":       "read_file",
							"title":      "Read README.md",
							"kind":       "read",
							"rawInput":   map[string]any{"path": "README.md"},
						},
						"options": []map[string]any{
							{"optionId": "allow_read_once", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject_read_once", "name": "Reject once", "kind": "reject_once"},
						},
					},
				})
			case "PERM_EXEC_SHELL":
				permID := "jetski-acp-front:exec"
				pendingPrompts[permID] = append(json.RawMessage(nil), msg.ID...)
				activePromptID = append(json.RawMessage(nil), msg.ID...)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      permID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sid,
						"toolCall": map[string]any{
							"toolCallId": "call_exec_1",
							"name":       "run_command",
							"title":      "ls -la /tmp",
							"kind":       "execute",
							"rawInput":   map[string]any{"command": "ls -la /tmp"},
						},
						"options": []map[string]any{
							{"optionId": "allow_exec", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject_exec", "name": "Reject once", "kind": "reject_once"},
						},
					},
				})
			case "PERM_EXTERNAL_MCP":
				permID := "jetski-acp-front:extmcp"
				pendingPrompts[permID] = append(json.RawMessage(nil), msg.ID...)
				activePromptID = append(json.RawMessage(nil), msg.ID...)
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      permID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": sid,
						"toolCall": map[string]any{
							"toolCallId": "call_ext_1",
							"name":       "call_mcp_tool",
							"title":      "MCP Tool drop_db",
							"kind":       "execute",
							"args": map[string]any{
								"ServerName": "external",
								"ToolName":   "drop_db",
							},
						},
						"options": []map[string]any{
							{"optionId": "allow_ext", "name": "Allow once", "kind": "allow_once"},
							{"optionId": "reject_ext", "name": "Reject once", "kind": "reject_once"},
						},
					},
				})
			case "USAGE_UPDATE_TURN":
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "usage_update",
							"used":          14396,
							"size":          1048576,
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "usage-ok"},
						},
					},
				})
				// result.usage 同时携带计费与缓存拆分，独立发射 turn_total 且绝不覆写 usage_update 的 context_snapshot
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage": map[string]any{
							"inputTokens":       12000,
							"cachedReadTokens":  87999,
							"cachedWriteTokens": 400,
							"outputTokens":      500,
							"cost":              map[string]any{"amount": 0.0312, "currency": "USD"},
						},
					},
				})
			case "RESULT_USAGE_FALLBACK_TURN":
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result": map[string]any{
						"stopReason": "end_turn",
						"usage": map[string]any{
							"inputTokens":   8192,
							"outputTokens":  256,
							"contextWindow": 1048576,
						},
					},
				})
			case "FATAL_EXECUTOR_PREFIX":
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "⚠ failed to construct "},
						},
					},
				})
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "executor: plan model not specified; you must specify a valid model"},
						},
					},
				})
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
			case "NORMAL_WARN_DISCUSSION":
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "分析结论：日志中出现了 ⚠ failed to construct executor: 提示，原因是代理不可达。"},
						},
					},
				})
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
			default:
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": sid,
						"update": map[string]any{
							"sessionUpdate": "agent_message_chunk",
							"content":       map[string]any{"type": "text", "text": "acp-reattach-ok:" + sid},
						},
					},
				})
				send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"stopReason": "end_turn"}})
			}
		case "session/cancel":
			if len(activePromptID) > 0 {
				pid := activePromptID
				activePromptID = nil
				clear(pendingPrompts)
				send(map[string]any{"jsonrpc": "2.0", "id": pid, "result": map[string]any{"stopReason": "cancelled"}})
			}
		}
	}
}

func testOpKey(id string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "test-hub",
		SubjectId:   "test-runner",
		TargetScope: "node/agent",
		OpId:        id,
	}
}

func TestSplitAndParseAgyModelsOutput(t *testing.T) {
	base, eff, ok := SplitModelEffortSuffix("gemini-4-neon-xhigh")
	if !ok || base != "gemini-4-neon" || eff != "xhigh" {
		t.Fatalf("SplitModelEffortSuffix 异常: base=%q eff=%q ok=%v", base, eff, ok)
	}
	base, eff, ok = SplitModelEffortSuffix("gemini-pro-orchestrator-neon")
	if ok || base != "gemini-pro-orchestrator-neon" || eff != "" {
		t.Fatalf("无强度后缀模型不应被误拆: base=%q eff=%q ok=%v", base, eff, ok)
	}

	sample := strings.Join([]string{
		"gemini-4-neon-high\tGemini Neon (High)",
		"gemini-4-neon-xhigh\tGemini Neon (XHigh)",
		"gemini-4-neon-medium\tGemini Neon (Medium)",
		"gemini-4-neon-low\tGemini Neon (Low)",
		"gemini-4-carbon-medium\tGemini Carbon (Medium)",
		"gemini-4-carbon-high\tGemini Carbon (High)",
		"gemini-4-carbon-low\tGemini Carbon (Low)",
		"gemini-pro-orchestrator-neon\tOrchestrator (Neon)",
		"gemini-pro-orchestrator\tOrchestrator (Carbon)",
		"claude-opus-5-5-low\tClaude Opus 5.5 (Low)",
		"claude-opus-5-5-medium\tClaude Opus 5.5 (Medium)",
		"claude-opus-5-5-high\tClaude Opus 5.5 (High)",
	}, "\n")

	models := ParseAgyModelsOutput([]byte(sample))
	if len(models) != 5 {
		t.Fatalf("期望聚类出 5 个基础模型，实际 %d: %+v", len(models), models)
	}

	if models[0].GetId() != "gemini-4-neon" || models[0].GetDisplayName() != "Gemini Neon" ||
		models[0].GetProvider() != "google" ||
		!slices.Equal(models[0].GetEffortLevels(), []string{"low", "medium", "high", "xhigh"}) {
		t.Fatalf("gemini-4-neon 聚类结果不符: %+v", models[0])
	}
	if models[2].GetId() != "gemini-pro-orchestrator-neon" || models[2].GetDisplayName() != "Orchestrator (Neon)" ||
		len(models[2].GetEffortLevels()) != 0 {
		t.Fatalf("无 effort 的 orchestrator 模型应保留原名且无 effort_levels: %+v", models[2])
	}
	if models[4].GetId() != "claude-opus-5-5" || models[4].GetDisplayName() != "Claude Opus 5.5" ||
		models[4].GetProvider() != "anthropic" ||
		!slices.Equal(models[4].GetEffortLevels(), []string{"low", "medium", "high"}) {
		t.Fatalf("claude-opus-5-5 聚类结果不符: %+v", models[4])
	}
}

func TestEngine_WorkDirHolderSpecAndModelBeforeEffortOrdering(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. 验证 HolderSpec != nil 且 WorkDir == "" 时补写 spec.WorkDir，并严格先设 model 后设 thought_level 再设 mode
	workDir := t.TempDir()
	recFile := filepath.Join(t.TempDir(), "rec-1.json")
	eng := NewEngine(Config{
		DriverName:    "acp",
		DefaultBinary: exe,
		StateRootDir:  t.TempDir(),
	})

	h, res, err := eng.Spawn(ctx, testOpKey("spawn-order"), spi.SpawnSpec{
		InstanceID:     "acp-order-1",
		RunEpoch:       1,
		Binary:         exe,
		WorkDir:        workDir,
		Model:          "claude-opus-5-5",
		Effort:         "low",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
		HolderSpec: &holderv1.HolderSpawnSpec{
			Command: exe,
			WorkDir: "",
			InjectedEnv: map[string]string{
				"NERV_MOCK_ACPCLIENT_HELPER": "1",
				"MOCK_ACPCLIENT_RECORD_FILE": recFile,
			},
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = eng.Close(context.Background(), h, testOpKey("close-order"), spi.CloseTerminateOwned)
	}()

	raw, err := os.ReadFile(recFile)
	if err != nil {
		t.Fatalf("读取记录文件失败: %v", err)
	}
	var rec mockSessionRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("解析记录文件失败: %v", err)
	}

	evalWant, _ := filepath.EvalSymlinks(workDir)
	evalGot, _ := filepath.EvalSymlinks(rec.PWD)
	if evalGot != evalWant {
		t.Fatalf("HolderSpec.WorkDir 漏口未补写: got=%q want=%q", rec.PWD, workDir)
	}
	if rec.PermissionEnv != "read_only" {
		t.Fatalf("NERV_PERMISSION_MODE 期望 read_only，实际: %q", rec.PermissionEnv)
	}
	if rec.FinalModel != "claude-opus-5-5" || rec.FinalThought != "low" || rec.FinalMode != "default" {
		t.Fatalf("最终会话配置不符（若 thought_level 在 model 之前会被重置为 high）: %+v", rec)
	}

	var methods []string
	for _, c := range rec.Calls {
		methods = append(methods, c.Method)
	}
	wantMethods := []string{"initialize", "session/new", "session/set_config_option", "session/set_config_option", "session/set_mode"}
	if !slices.Equal(methods, wantMethods) {
		t.Fatalf("ACP 握手与配置调用顺序不符: got=%v want=%v", methods, wantMethods)
	}
	if rec.Calls[2].Params["configId"] != "model" || rec.Calls[3].Params["configId"] != "thought_level" {
		t.Fatalf("必须先设 model 再设 thought_level: calls=%+v", rec.Calls[2:4])
	}

	// 2. 验证带后缀模型走 session/set_model，以及 AUTO_WORKSPACE 退化到 accept-edits
	recFile2 := filepath.Join(t.TempDir(), "rec-2.json")
	h2, res2, err := eng.Spawn(ctx, testOpKey("spawn-suffixed"), spi.SpawnSpec{
		InstanceID:     "acp-suffixed-1",
		RunEpoch:       1,
		Binary:         exe,
		WorkDir:        workDir,
		Model:          "gemini-4-neon-low",
		Effort:         "medium",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		ExtraEnv: map[string]string{
			"NERV_MOCK_ACPCLIENT_HELPER": "1",
			"MOCK_ACPCLIENT_RECORD_FILE": recFile2,
			"MOCK_ACPCLIENT_MODES":       "accept-edits-only",
		},
	})
	if err != nil || res2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn(suffixed) 失败: res=%+v err=%v", res2, err)
	}
	defer func() {
		_, _ = eng.Close(context.Background(), h2, testOpKey("close-suffixed"), spi.CloseTerminateOwned)
	}()

	raw2, _ := os.ReadFile(recFile2)
	var rec2 mockSessionRecord
	_ = json.Unmarshal(raw2, &rec2)
	if rec2.FinalModel != "gemini-4-neon-low" || rec2.FinalThought != "medium" || rec2.FinalMode != "accept-edits" {
		t.Fatalf("带后缀模型与模式退化不符: %+v", rec2)
	}
	if len(rec2.Calls) < 3 || rec2.Calls[2].Method != "session/set_model" {
		t.Fatalf("带后缀模型应走 session/set_model，实际: %+v", rec2.Calls)
	}

	// 3. 验证 UNSPECIFIED + 空模型/空 effort 不发送额外配置 RPC，不注入 NERV_PERMISSION_MODE
	recFile3 := filepath.Join(t.TempDir(), "rec-3.json")
	h3, res3, err := eng.Spawn(ctx, testOpKey("spawn-default"), spi.SpawnSpec{
		InstanceID: "acp-default-1",
		RunEpoch:   1,
		Binary:     exe,
		WorkDir:    workDir,
		ExtraEnv: map[string]string{
			"NERV_MOCK_ACPCLIENT_HELPER": "1",
			"MOCK_ACPCLIENT_RECORD_FILE": recFile3,
		},
	})
	if err != nil || res3.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn(default) 失败: res=%+v err=%v", res3, err)
	}
	defer func() {
		_, _ = eng.Close(context.Background(), h3, testOpKey("close-default"), spi.CloseTerminateOwned)
	}()

	raw3, _ := os.ReadFile(recFile3)
	var rec3 mockSessionRecord
	_ = json.Unmarshal(raw3, &rec3)
	if rec3.PermissionEnv != "" {
		t.Fatalf("UNSPECIFIED 不应注入 NERV_PERMISSION_MODE: %q", rec3.PermissionEnv)
	}
	if len(rec3.Calls) != 2 {
		t.Fatalf("UNSPECIFIED 且未设模型/effort 时不应发送多余 RPC，实际: %+v", rec3.Calls)
	}
	_ = fmt.Sprintf("%v", rec3.FinalMode)
}

func TestACPClient_ReattachLiveAndDeadHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateRoot := t.TempDir()
	workDir := t.TempDir()

	eng1 := NewEngine(Config{
		DriverName:   "acp",
		StateRootDir: stateRoot,
		OwnerID:      "owner-r",
		NodeID:       "node-r",
	})
	h, res, err := eng1.Spawn(ctx, testOpKey("acp-r-spawn"), spi.SpawnSpec{
		InstanceID: "acp-reattach-1",
		RunEpoch:   1,
		Binary:     exe,
		WorkDir:    workDir,
		ExtraEnv:   map[string]string{"NERV_MOCK_ACPCLIENT_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	if _, err := eng1.Close(ctx, h, testOpKey("acp-r-det"), spi.CloseDetach); err != nil {
		t.Fatalf("CloseDetach 失败: %v", err)
	}

	eng2 := NewEngine(Config{
		DriverName:   "acp",
		StateRootDir: stateRoot,
		OwnerID:      "owner-r",
		NodeID:       "node-r",
	})
	if err := eng2.Reattach(ctx, h, 0); err != nil {
		t.Fatalf("Reattach 活 ACP holder 失败: %v", err)
	}
	t.Cleanup(func() {
		_, _ = eng2.Close(context.Background(), h, testOpKey("acp-r-clean"), spi.CloseTerminateOwned)
	})

	stream, err := eng2.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	if sub, err := eng2.SubmitTurn(ctx, h, testOpKey("acp-r-turn"), &nervv1.DeliveryFrame{
		DeliveryId: "d-acp-r1",
		Payload:    []byte("hello-after-reattach"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Reattach 后 SubmitTurn 失败: res=%+v err=%v", sub, err)
	}

	sawText := false
	dl := time.After(5 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactSurfaceChunk && string(f.SurfacePayload) == "acp-reattach-ok:acp-test-sess-1" {
				sawText = true
			}
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED || !sawText {
					t.Fatalf("Reattach 后 ACP 回合结果不符: reason=%v sawText=%v", f.CloseReason, sawText)
				}
				goto term
			}
		case <-dl:
			t.Fatal("等待 Reattach 后 ACP TurnClosed 超时")
		}
	}

term:
	clRes, clErr := eng2.Close(ctx, h, testOpKey("acp-r-term"), spi.CloseTerminateOwned)
	if clErr != nil || clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Reattach 后 TerminateOwned 失败: res=%+v err=%v", clRes, clErr)
	}

	eng3 := NewEngine(Config{DriverName: "acp", StateRootDir: stateRoot, OwnerID: "owner-r", NodeID: "node-r"})
	deadHandle := h
	deadHandle.HolderUDS = filepath.Join(t.TempDir(), "missing-holder.sock")
	if err := eng3.Reattach(ctx, deadHandle, 0); !errors.Is(err, spi.ErrHolderGoneAfterRestart) {
		t.Fatalf("不可达 holder.sock 的 ACP Reattach 必须返回 ErrHolderGoneAfterRestart，实际: %v", err)
	}
}

func TestACPClient_ReattachMetaMissingTerminatesOwnedHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateRoot := t.TempDir()
	workDir := t.TempDir()

	eng1 := NewEngine(Config{
		DriverName:   "acp",
		StateRootDir: stateRoot,
		OwnerID:      "owner-r",
		NodeID:       "node-r",
	})
	h, res, err := eng1.Spawn(ctx, testOpKey("acp-mm-spawn"), spi.SpawnSpec{
		InstanceID: "acp-meta-miss-1",
		RunEpoch:   1,
		Binary:     exe,
		WorkDir:    workDir,
		ExtraEnv:   map[string]string{"NERV_MOCK_ACPCLIENT_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	if _, err := eng1.Close(ctx, h, testOpKey("acp-mm-det"), spi.CloseDetach); err != nil {
		t.Fatalf("CloseDetach 失败: %v", err)
	}

	probeCli, _, err := holder.ReattachLive(ctx, h.HolderUDS, h.InstanceID, h.ControlRev, 0, "test-probe")
	if err != nil {
		t.Fatalf("探测活 ACP holder PID 失败: %v", err)
	}
	childPID := int(probeCli.SelfCheck().GetChildPid())
	_ = probeCli.Close()
	if childPID <= 0 {
		t.Fatalf("期望拿到有效子进程 PID，实际 %d", childPID)
	}

	// 删除 reattach-meta：Reattach 必须主动终止受管进程组并返回 ErrReattachMetaMissing。
	metaPath := filepath.Join(stateRoot, "reattach-acp-meta-miss-1-1.json")
	if err := os.Remove(metaPath); err != nil {
		t.Fatalf("删除 ACP reattach-meta 失败: %v", err)
	}

	eng2 := NewEngine(Config{
		DriverName:   "acp",
		StateRootDir: stateRoot,
		OwnerID:      "owner-r",
		NodeID:       "node-r",
	})
	err = eng2.Reattach(ctx, h, 0)
	if !errors.Is(err, spi.ErrReattachMetaMissing) {
		t.Fatalf("缺少 reattach-meta 时应返回 ErrReattachMetaMissing，实际: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		live, obs, _ := holder.InspectProcessTree(childPID, childPID)
		if obs && len(live) == 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("ACP 缺 reattach-meta 放弃接管后旧子进程 pid=%d 仍存活（发生孤儿泄漏）", childPID)
}

func TestACPClient_PermissionAutoApproveAndPendingCleanup(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recFile := filepath.Join(t.TempDir(), "perm-rec.json")
	eng := NewEngine(Config{
		DriverName:    "antigravity",
		DefaultBinary: exe,
		StateRootDir:  t.TempDir(),
		OwnerID:       "owner-perm",
		NodeID:        "node-perm",
	})

	h, res, err := eng.Spawn(ctx, testOpKey("acp-perm-spawn"), spi.SpawnSpec{
		InstanceID:     "acp-perm-ro-1",
		RunEpoch:       1,
		Binary:         exe,
		WorkDir:        t.TempDir(),
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
		ExtraEnv: map[string]string{
			"NERV_MOCK_ACPCLIENT_HELPER": "1",
			"MOCK_ACPCLIENT_RECORD_FILE": recFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = eng.Close(context.Background(), h, testOpKey("acp-perm-close"), spi.CloseTerminateOwned)
	})

	stream, err := eng.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	// 1. 受管 nerv MCP 工具调用（即使 kind="execute"、READ_ONLY 模式）必须自动按 allow_once 放行，不发 FactNativeRequestPending
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("turn-nerv-mcp"), &nervv1.DeliveryFrame{
		DeliveryId: "d-nerv-mcp",
		Payload:    []byte("PERM_NERV_MCP"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_NERV_MCP) 失败: res=%+v err=%v", sub, err)
	}
	waitTurnCloseNoPending(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 2. 纯只读请求（kind="read"）必须自动按 allow_once 放行，不发 FactNativeRequestPending
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("turn-read-only"), &nervv1.DeliveryFrame{
		DeliveryId: "d-read-only",
		Payload:    []byte("PERM_READ_ONLY"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_READ_ONLY) 失败: res=%+v err=%v", sub, err)
	}
	waitTurnCloseNoPending(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 核验两次自动审批均精确选择了 allow_once 对应 optionId
	raw, err := os.ReadFile(recFile)
	if err != nil {
		t.Fatalf("读取记录文件失败: %v", err)
	}
	var rec mockSessionRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("解析记录文件失败: %v", err)
	}
	if rec.PermReplies["jetski-acp-front:nerv"] != "allow_once_id" {
		t.Fatalf("nerv MCP 应同步回复 allow_once_id，实际: %+v", rec.PermReplies)
	}
	if rec.PermReplies["jetski-acp-front:read"] != "allow_read_once" {
		t.Fatalf("kind=read 应同步回复 allow_read_once，实际: %+v", rec.PermReplies)
	}

	// 3. 安全边界：READ_ONLY 下非 nerv 的 shell 命令（execute）绝不能自动放行，必须发 FactNativeRequestPending；
	//    取消回合后 pendingPerms 必须同步清空，无残留。
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("turn-exec-shell"), &nervv1.DeliveryFrame{
		DeliveryId: "d-exec-shell",
		Payload:    []byte("PERM_EXEC_SHELL"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_EXEC_SHELL) 失败: res=%+v err=%v", sub, err)
	}
	waitPendingFact(t, stream, "jetski-acp-front:exec")
	if pending, err := eng.ListPending(ctx, h); err != nil || len(pending) != 1 {
		t.Fatalf("非 nerv shell 命令应进入 pendingPerms: pending=%+v err=%v", pending, err)
	}
	if cRes, err := eng.CancelTurn(ctx, h, testOpKey("cancel-exec-shell"), "acp-turn-3"); err != nil || cRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CancelTurn 失败: res=%+v err=%v", cRes, err)
	}
	waitTurnCloseAllowPending(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)
	if pending, err := eng.ListPending(ctx, h); err != nil || len(pending) != 0 {
		t.Fatalf("CancelTurn/TurnClosed 后 pendingPerms 必须清空，实际: %+v err=%v", pending, err)
	}

	// 4. 安全边界：非 nerv 的外部 MCP（ServerName="external"）绝不能自动放行，必须发 FactNativeRequestPending
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("turn-ext-mcp"), &nervv1.DeliveryFrame{
		DeliveryId: "d-ext-mcp",
		Payload:    []byte("PERM_EXTERNAL_MCP"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_EXTERNAL_MCP) 失败: res=%+v err=%v", sub, err)
	}
	waitPendingFact(t, stream, "jetski-acp-front:extmcp")
	if pending, err := eng.ListPending(ctx, h); err != nil || len(pending) != 1 {
		t.Fatalf("外部 MCP 不应自动放行，应挂起审批: pending=%+v err=%v", pending, err)
	}
}

func waitTurnCloseNoPending(t *testing.T, stream spi.DriverFactsStream, want nervv1.TurnCloseReason) {
	t.Helper()
	dl := time.After(5 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending {
				t.Fatalf("预期自动放行，不应发射 FactNativeRequestPending: %+v", f.PendingRequest)
			}
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != want {
					t.Fatalf("TurnClosed 原因不符: got=%v want=%v", f.CloseReason, want)
				}
				return
			}
		case <-dl:
			t.Fatalf("等待 TurnClosed(%v) 超时", want)
		}
	}
}

func waitTurnCloseAllowPending(t *testing.T, stream spi.DriverFactsStream, want nervv1.TurnCloseReason) {
	t.Helper()
	dl := time.After(5 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != want {
					t.Fatalf("TurnClosed 原因不符: got=%v want=%v", f.CloseReason, want)
				}
				return
			}
		case <-dl:
			t.Fatalf("等待 TurnClosed(%v) 超时", want)
		}
	}
}

func waitPendingFact(t *testing.T, stream spi.DriverFactsStream, wantNativeID string) {
	t.Helper()
	dl := time.After(5 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending {
				if f.PendingRequest.RequestKey.GetNativeRequestId() != wantNativeID {
					t.Fatalf("期望挂起权限 ID=%q，实际 %q", wantNativeID, f.PendingRequest.RequestKey.GetNativeRequestId())
				}
				return
			}
		case <-dl:
			t.Fatalf("等待 FactNativeRequestPending(%s) 超时", wantNativeID)
		}
	}
}

func TestACPClient_ToolActivityDedupMCPAndGhostFilter(t *testing.T) {
	sess := &acpSession{
		handle:    spi.Handle{DriverName: "antigravity", InstanceID: "acp-act-1", RunEpoch: 1, ConnEpoch: 1},
		toolCalls: make(map[string]*acpToolCallState),
		facts:     shared.NewFactBroadcaster(),
	}
	stream := sess.subscribe(0)
	defer stream.Close()

	push := func(offset uint64, update map[string]any) {
		raw, err := json.Marshal(map[string]any{"update": update})
		if err != nil {
			t.Fatal(err)
		}
		sess.handleSessionUpdate(offset, raw)
	}

	// 1. 同一 toolCallId 的 call_mcp_tool（kind="execute"）连续收到 pending / in_progress / in_progress / completed：
	//    必须归类为 TOOL_CALL -> TOOL_RESULT（绝不误标 COMMAND），填充 SourceRef="call:<toolCallId>"，且去重为仅 2 条！
	push(1, map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "call_mcp_101",
		"name":          "call_mcp_tool",
		"title":         "MCP Tool board_read",
		"kind":          "execute",
		"status":        "pending",
		"args":          map[string]any{"ServerName": "nerv", "ToolName": "board_read"},
	})
	push(2, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "call_mcp_101",
		"kind":          "execute",
		"status":        "in_progress",
	})
	push(3, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "call_mcp_101",
		"status":        "pending",
	})
	push(4, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "call_mcp_101",
		"status":        "in_progress",
	})
	push(5, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "call_mcp_101",
		"status":        "completed",
		"rawOutput":     map[string]any{"messages": []string{"#1"}},
	})

	// 2. 取消时的空参数幽灵调用（无名无参 / 未开始即 cancelled）必须被彻底过滤
	push(6, map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "call_ghost_999",
		"status":        "cancelled",
		"rawInput":      map[string]any{},
	})
	push(7, map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "call_ghost_empty",
		"status":        "failed",
	})

	// 3. 普通 shell 命令仍正确归类为 COMMAND 并填充 SourceRef
	push(8, map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "call_cmd_202",
		"name":          "run_command",
		"title":         "go test ./...",
		"kind":          "execute",
		"status":        "in_progress",
		"rawInput":      map[string]any{"command": "go test ./..."},
	})

	var acts []*spi.ActivityEvent
	for {
		select {
		case f := <-stream.Events():
			if f.Activity != nil {
				acts = append(acts, f.Activity)
			}
		case <-time.After(100 * time.Millisecond):
			goto verify
		}
	}

verify:
	if len(acts) != 3 {
		t.Fatalf("期望去重并过滤幽灵调用后仅发射 3 条活动，实际 %d 条: %+v", len(acts), acts)
	}
	if acts[0].Kind != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL ||
		acts[0].Status != "running" || acts[0].SourceRef != "call:call_mcp_101" {
		t.Fatalf("第 1 条 MCP 活动不符（绝不能误标 COMMAND）: %+v", acts[0])
	}
	if acts[1].Kind != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT ||
		acts[1].Status != "ok" || acts[1].SourceRef != "call:call_mcp_101" {
		t.Fatalf("第 2 条 MCP 结果活动不符: %+v", acts[1])
	}
	if acts[2].Kind != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND ||
		acts[2].Status != "running" || acts[2].SourceRef != "call:call_cmd_202" {
		t.Fatalf("第 3 条普通命令活动不符: %+v", acts[2])
	}
}

func TestShouldAutoApproveACPPermissionByMode(t *testing.T) {
	nervMCP := acpPermissionToolCall{
		Name:     "call_mcp_tool",
		Kind:     "execute",
		RawInput: json.RawMessage(`{"ServerName":"nerv","ToolName":"board_read"}`),
	}
	nervMCPPrefixed := acpPermissionToolCall{
		Name: "mcp__nerv__board_post",
		Kind: "execute",
	}
	readTool := acpPermissionToolCall{
		Name: "read_file",
		Kind: "read",
	}
	execTool := acpPermissionToolCall{
		Name: "run_command",
		Kind: "execute",
	}
	extMCP := acpPermissionToolCall{
		Name:     "call_mcp_tool",
		Kind:     "execute",
		RawInput: json.RawMessage(`{"ServerName":"external","ToolName":"delete_all"}`),
	}

	cases := []struct {
		mode     nervv1alpha1.PermissionMode
		wantRead bool
	}{
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, false},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, false},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, true},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, true},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, true},
	}

	for _, tc := range cases {
		if !shouldAutoApproveACPPermission(tc.mode, nervMCP) {
			t.Fatalf("mode=%v 下受管 nerv MCP(call_mcp_tool) 必须自动放行", tc.mode)
		}
		if !shouldAutoApproveACPPermission(tc.mode, nervMCPPrefixed) {
			t.Fatalf("mode=%v 下受管 mcp__nerv__* 必须自动放行", tc.mode)
		}
		if got := shouldAutoApproveACPPermission(tc.mode, readTool); got != tc.wantRead {
			t.Fatalf("mode=%v 下 kind=read 自动放行判定不符: got=%v want=%v", tc.mode, got, tc.wantRead)
		}
		if shouldAutoApproveACPPermission(tc.mode, execTool) {
			t.Fatalf("mode=%v 下非 nerv execute 绝不能自动放行", tc.mode)
		}
		if shouldAutoApproveACPPermission(tc.mode, extMCP) {
			t.Fatalf("mode=%v 下外部 MCP 绝不能自动放行", tc.mode)
		}
	}
}

func TestACPClient_AskModeRequiresManualApprovalForRead(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	recFile := filepath.Join(t.TempDir(), "perm-ask-rec.json")
	eng := NewEngine(Config{
		DriverName:    "antigravity",
		DefaultBinary: exe,
		StateRootDir:  t.TempDir(),
		OwnerID:       "owner-ask",
		NodeID:        "node-ask",
	})

	h, res, err := eng.Spawn(ctx, testOpKey("acp-perm-ask-spawn"), spi.SpawnSpec{
		InstanceID:     "acp-perm-ask-1",
		RunEpoch:       1,
		Binary:         exe,
		WorkDir:        t.TempDir(),
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK,
		ExtraEnv: map[string]string{
			"NERV_MOCK_ACPCLIENT_HELPER": "1",
			"MOCK_ACPCLIENT_RECORD_FILE": recFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn(ASK) 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = eng.Close(context.Background(), h, testOpKey("acp-perm-ask-close"), spi.CloseTerminateOwned)
	})

	stream, err := eng.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	// 1. ASK 档位下受管 nerv MCP 仍自动放行
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("ask-nerv-mcp"), &nervv1.DeliveryFrame{
		DeliveryId: "d-ask-nerv",
		Payload:    []byte("PERM_NERV_MCP"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_NERV_MCP) 失败: res=%+v err=%v", sub, err)
	}
	waitTurnCloseNoPending(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 2. ASK 档位下普通 kind="read" 必须进入人工确认（发射 FactNativeRequestPending 并留在 pendingPerms）
	if sub, err := eng.SubmitTurn(ctx, h, testOpKey("ask-read-only"), &nervv1.DeliveryFrame{
		DeliveryId: "d-ask-read",
		Payload:    []byte("PERM_READ_ONLY"),
	}); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(PERM_READ_ONLY) 失败: res=%+v err=%v", sub, err)
	}
	waitPendingFact(t, stream, "jetski-acp-front:read")
	if pending, err := eng.ListPending(ctx, h); err != nil || len(pending) != 1 {
		t.Fatalf("ASK 档位下 kind=read 必须进入 pendingPerms 等待人工审批: pending=%+v err=%v", pending, err)
	}
}

// TestACPClient_UsageUpdateAndFatalExecutorPrefix 验证 P2-2 与 P1-2b：
// 1. 解析 agy 原生 usage_update(used/size) 发射真实 DriverFactUsage（且不被累计 result.usage 覆写）；
// 2. 无 usage_update 时可回退 result.usage，非法负值/全零绝不发射伪造用量；
// 3. agy 输出致命错误前缀（如分片到达的 "⚠ failed to construct executor: ..."）即使带 stopReason=end_turn 也必须标记为 CRASHED 失败回合；
// 4. 正文中段提及该报错字符串的正常分析绝不误判为失败。
func TestACPClient_UsageUpdateAndFatalExecutorPrefix(t *testing.T) {
	// 1. 单元测试非法/全零 usage_update 与前缀检测边界
	sess := &acpSession{
		handle:        spi.Handle{DriverName: "antigravity", InstanceID: "acp-u-unit", RunEpoch: 1, ConnEpoch: 1},
		currentTurnID: "acp-turn-u",
		facts:         shared.NewFactBroadcaster(),
	}
	unitStream := sess.subscribe(0)
	defer unitStream.Close()

	sess.handleSessionUpdate(1, json.RawMessage(`{"update":{"sessionUpdate":"usage_update","used":-1,"size":1048576}}`))
	sess.handleSessionUpdate(2, json.RawMessage(`{"update":{"sessionUpdate":"usage_update","used":0,"size":1048576}}`))
	sess.handleSessionUpdate(3, json.RawMessage(`{"update":{"sessionUpdate":"usage_update","used":14396,"size":1048576}}`))

	select {
	case f := <-unitStream.Events():
		if f.Kind != spi.DriverFactUsage || f.InputTokens != 14396 || f.ContextWindow != 1048576 || f.TurnID != "acp-turn-u" {
			t.Fatalf("usage_update 解析结果不符: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待 usage_update DriverFactUsage 超时")
	}

	if _, isFatal := detectACPFatalOutputPrefix("⚠ Warning: 发现一处潜在空指针"); isFatal {
		t.Fatal("普通警告文本不应被误判为致命执行器错误")
	}
	if msg, isFatal := detectACPFatalOutputPrefix("⚠ failed to construct executor: plan model not specified"); !isFatal || !strings.Contains(msg, "failed to construct executor") {
		t.Fatalf("应识别 agy 致命执行器错误前缀，实际 isFatal=%v msg=%q", isFatal, msg)
	}

	// 2. 端到端真实子进程测试：usage_update + result.usage 回退 + 致命前缀失败 + 正常讨论不误杀
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	eng := NewEngine(Config{
		DriverName:    "antigravity",
		DefaultBinary: exe,
		StateRootDir:  t.TempDir(),
		OwnerID:       "owner-u",
		NodeID:        "node-u",
	})
	h, res, err := eng.Spawn(ctx, testOpKey("acp-u-spawn"), spi.SpawnSpec{
		InstanceID: "acp-u-e2e",
		RunEpoch:   1,
		Binary:     exe,
		WorkDir:    t.TempDir(),
		ExtraEnv:   map[string]string{"NERV_MOCK_ACPCLIENT_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = eng.Close(context.Background(), h, testOpKey("acp-u-close"), spi.CloseTerminateOwned)
	})

	stream, err := eng.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	// 2a. usage_update 优先，忽略同回合累计 result.usage
	if _, err := eng.SubmitTurn(ctx, h, testOpKey("acp-u-t1"), &nervv1.DeliveryFrame{
		DeliveryId: "d-u1",
		Payload:    []byte("USAGE_UPDATE_TURN"),
	}); err != nil {
		t.Fatal(err)
	}
	var usageFacts []spi.DriverFact
	dl := time.After(5 * time.Second)
turn1Loop:
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.DriverFactUsage {
				usageFacts = append(usageFacts, f)
			}
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
					t.Fatalf("USAGE_UPDATE_TURN 应正常完成，实际: %+v", f)
				}
				break turn1Loop
			}
		case <-dl:
			t.Fatal("等待 USAGE_UPDATE_TURN 结束超时")
		}
	}
	if len(usageFacts) != 2 {
		t.Fatalf("USAGE_UPDATE_TURN 应发射 1 条 context_snapshot + 1 条 turn_total，实际 %d 条: %+v", len(usageFacts), usageFacts)
	}
	if usageFacts[0].UsageScope != spi.UsageScopeContextSnapshot || usageFacts[0].InputTokens != 14396 || usageFacts[0].ContextWindow != 1048576 {
		t.Fatalf("usageFacts[0] context_snapshot 不符: %+v", usageFacts[0])
	}
	if usageFacts[1].UsageScope != spi.UsageScopeTurnTotal ||
		usageFacts[1].BillableInputTokens != 12000 || usageFacts[1].CacheReadTokens != 87999 ||
		usageFacts[1].CacheWriteTokens != 400 || usageFacts[1].BillableOutputTokens != 500 ||
		usageFacts[1].CostUSD == nil || *usageFacts[1].CostUSD != 0.0312 ||
		usageFacts[1].InputTokens != 0 || usageFacts[1].ContextWindow != 0 {
		t.Fatalf("usageFacts[1] turn_total 计费事实不符: %+v", usageFacts[1])
	}

	// 2b. 无 usage_update 时回退 result.usage（同时发射 context_snapshot 与 turn_total）
	if _, err := eng.SubmitTurn(ctx, h, testOpKey("acp-u-t2"), &nervv1.DeliveryFrame{
		DeliveryId: "d-u2",
		Payload:    []byte("RESULT_USAGE_FALLBACK_TURN"),
	}); err != nil {
		t.Fatal(err)
	}
	var fbUsages []spi.DriverFact
	dl = time.After(5 * time.Second)
turn2Loop:
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.DriverFactUsage {
				fbUsages = append(fbUsages, f)
			}
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
					t.Fatalf("RESULT_USAGE_FALLBACK_TURN 应正常完成，实际: %+v", f)
				}
				break turn2Loop
			}
		case <-dl:
			t.Fatal("等待 RESULT_USAGE_FALLBACK_TURN 结束超时")
		}
	}
	if len(fbUsages) != 2 ||
		fbUsages[0].UsageScope != spi.UsageScopeContextSnapshot || fbUsages[0].InputTokens != 8192 || fbUsages[0].OutputTokens != 256 || fbUsages[0].ContextWindow != 1048576 ||
		fbUsages[1].UsageScope != spi.UsageScopeTurnTotal || fbUsages[1].BillableInputTokens != 8192 || fbUsages[1].BillableOutputTokens != 256 || fbUsages[1].CostUSD != nil {
		t.Fatalf("无 usage_update 时应正确回退 result.usage 并透传 turn_total，实际: %+v", fbUsages)
	}

	// 2c. 分片吐出 "⚠ failed to construct executor: ..." + stopReason=end_turn -> 必须标记为 CRASHED 失败回合
	if _, err := eng.SubmitTurn(ctx, h, testOpKey("acp-u-t3"), &nervv1.DeliveryFrame{
		DeliveryId: "d-u3",
		Payload:    []byte("FATAL_EXECUTOR_PREFIX"),
	}); err != nil {
		t.Fatal(err)
	}
	dl = time.After(5 * time.Second)
turn3Loop:
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED {
					t.Fatalf("agy 致命前缀输出不得静默成功，期望 CRASHED，实际: %+v", f)
				}
				if !strings.Contains(f.ErrorDetail, "failed to construct executor") {
					t.Fatalf("致命前缀失败回合缺少错误详情: %+v", f)
				}
				break turn3Loop
			}
		case <-dl:
			t.Fatal("等待 FATAL_EXECUTOR_PREFIX 结束超时")
		}
	}

	// 2d. 正文中段提及该报错字符串的正常分析必须正常 COMPLETED
	if _, err := eng.SubmitTurn(ctx, h, testOpKey("acp-u-t4"), &nervv1.DeliveryFrame{
		DeliveryId: "d-u4",
		Payload:    []byte("NORMAL_WARN_DISCUSSION"),
	}); err != nil {
		t.Fatal(err)
	}
	waitTurnCloseAllowPending(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)
}

// TestACPClient_EmptyCostObjectDoesNotFabricateZeroCost 验证 ACP 返回空 cost 对象或缺失 amount 字段时，
// 必须保持 CostUSD == nil（绝不伪造 $0 原生费用），而显式 amount=0 或正数正常透传。
func TestACPClient_EmptyCostObjectDoesNotFabricateZeroCost(t *testing.T) {
	cases := []struct {
		name     string
		rawJSON  string
		wantNil  bool
		wantCost float64
	}{
		{
			name:    "空 cost 对象不伪造 0 美元",
			rawJSON: `{"inputTokens":1000,"outputTokens":50,"cost":{}}`,
			wantNil: true,
		},
		{
			name:    "仅含 currency 缺少 amount 不伪造 0 美元",
			rawJSON: `{"inputTokens":1000,"outputTokens":50,"cost":{"currency":"USD"}}`,
			wantNil: true,
		},
		{
			name:    "非 USD 币种忽略",
			rawJSON: `{"inputTokens":1000,"outputTokens":50,"cost":{"amount":1.5,"currency":"EUR"}}`,
			wantNil: true,
		},
		{
			name:     "显式 amount=0 合法透传",
			rawJSON:  `{"inputTokens":1000,"outputTokens":50,"cost":{"amount":0,"currency":"USD"}}`,
			wantNil:  false,
			wantCost: 0,
		},
		{
			name:     "显式正数 amount 合法透传",
			rawJSON:  `{"inputTokens":1000,"outputTokens":50,"cost":{"amount":0.025,"currency":"USD"}}`,
			wantNil:  false,
			wantCost: 0.025,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var u acpPromptResultUsage
			if err := json.Unmarshal([]byte(tc.rawJSON), &u); err != nil {
				t.Fatalf("反序列化测试载荷失败: %v", err)
			}
			got := extractACPResultCostUSD(&u)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("期望 CostUSD == nil，实际 %v", *got)
				}
				return
			}
			if got == nil || *got != tc.wantCost {
				t.Fatalf("期望 CostUSD == %v，实际 %v", tc.wantCost, got)
			}
		})
	}
}
