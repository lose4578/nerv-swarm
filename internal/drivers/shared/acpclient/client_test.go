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

	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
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
	PermissionEnv  string        `json:"permission_env"`
	FinalModel     string        `json:"final_model"`
	FinalThought   string        `json:"final_thought"`
	FinalMode      string        `json:"final_mode"`
	Calls          []recordedRPC `json:"calls"`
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
		}
		if json.Unmarshal(line, &msg) != nil {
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
	if rec.FinalModel != "claude-opus-5-5" || rec.FinalThought != "low" || rec.FinalMode != "plan" {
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
