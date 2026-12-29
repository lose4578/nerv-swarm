package acp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/acp"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

func TestMain(m *testing.M) {
	if os.Getenv("NERV_MOCK_ACP_HELPER") == "1" {
		runMockACPServer(os.Args[1:])
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("mock-acp 1.0.0")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type mockRPCMsg struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
}

func runMockACPServer(args []string) {
	if recFile := os.Getenv("MOCK_ACP_RECORD_FILE"); recFile != "" {
		raw, _ := json.Marshal(map[string]any{"args": args})
		_ = os.WriteFile(recFile, raw, 0o600)
	}

	fr := shared.NewFrameReader(os.Stdin, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	var writeMu sync.Mutex
	send := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			return
		}
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		writeMu.Unlock()
	}

	var (
		mu             sync.Mutex
		permSeq        int
		pendingPrompts = make(map[string]json.RawMessage) // permID -> prompt rpc ID
		activePromptID json.RawMessage
		bgCmd          *exec.Cmd
	)

	defer func() {
		mu.Lock()
		if bgCmd != nil && bgCmd.Process != nil {
			_ = bgCmd.Process.Kill()
			_ = bgCmd.Wait()
		}
		mu.Unlock()
	}()

	for {
		line, err := fr.NextFrame()
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		var msg mockRPCMsg
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}

		// 处理客户端对 session/request_permission 的回包
		if msg.Method == "" && len(msg.ID) > 0 {
			var idStr string
			_ = json.Unmarshal(msg.ID, &idStr)
			mu.Lock()
			promptID, ok := pendingPrompts[idStr]
			if ok {
				delete(pendingPrompts, idStr)
				activePromptID = nil
			}
			mu.Unlock()
			if ok {
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      promptID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
			continue
		}

		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "mock-acp", "version": "1.0.0"},
				},
			})
		case "session/new":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"sessionId": "acp-sess-1"},
			})
		case "session/resume":
			var p struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"sessionId": p.SessionID},
			})
		case "session/prompt":
			var p struct {
				SessionID string `json:"sessionId"`
				Prompt    []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			text := ""
			if len(p.Prompt) > 0 {
				text = p.Prompt[0].Text
			}

			switch text {
			case "PERM_THEN_COMPLETE":
				mu.Lock()
				permSeq++
				permID := fmt.Sprintf("perm-%d", permSeq)
				pendingPrompts[permID] = append(json.RawMessage(nil), msg.ID...)
				activePromptID = append(json.RawMessage(nil), msg.ID...)
				mu.Unlock()
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      permID,
					"method":  "session/request_permission",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"toolCall": map[string]any{
							"toolCallId": "call-" + permID,
							"name":       "run_command",
							"title":      "echo permission check",
						},
						"options": []map[string]any{
							{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
							{"optionId": "deny", "name": "Deny", "kind": "reject_once"},
						},
					},
				})
			case "SPAWN_BG_CHILD":
				c := exec.Command("sleep", "300")
				if err := c.Start(); err == nil {
					mu.Lock()
					bgCmd = c
					mu.Unlock()
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			case "KILL_BG_CHILD":
				mu.Lock()
				c := bgCmd
				bgCmd = nil
				mu.Unlock()
				if c != nil && c.Process != nil {
					_ = c.Process.Kill()
					_ = c.Wait()
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			default:
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		case "session/cancel":
			mu.Lock()
			pid := activePromptID
			activePromptID = nil
			for k := range pendingPrompts {
				delete(pendingPrompts, k)
			}
			mu.Unlock()
			if len(pid) > 0 {
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      pid,
					"result":  map[string]any{"stopReason": "cancelled"},
				})
			}
		}
	}
}

func opKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-acp",
		TargetScope: "node-1/agent/acp-inst",
		OpId:        opID,
	}
}

func TestACP_ComplianceSuite(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}

	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := acp.New(
			acp.WithDefaultBinary(exe),
			acp.WithStateRootDir(t.TempDir()),
			acp.WithOwnerID("owner-alice"),
			acp.WithNodeID("node-1"),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: exe,
				Mode:   "acp",
			},
			SpawnSpec: spi.SpawnSpec{
				InstanceID: "acp-comp-1",
				RunEpoch:   1,
				Binary:     exe,
				WorkDir:    t.TempDir(),
				ExtraEnv:   map[string]string{"NERV_MOCK_ACP_HELPER": "1"},
			},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

func TestACP_PermissionCallback_StaleConnEpochAndNonBlockingCancel(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := acp.New(
		acp.WithDefaultBinary(exe),
		acp.WithStateRootDir(t.TempDir()),
		acp.WithOwnerID("owner-alice"),
		acp.WithNodeID("node-1"),
	)

	h, res, err := drv.Spawn(ctx, opKey("spawn-perm"), spi.SpawnSpec{
		InstanceID: "acp-perm-1",
		RunEpoch:   2,
		WorkDir:    t.TempDir(),
		ExtraEnv:   map[string]string{"NERV_MOCK_ACP_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-perm"), spi.CloseTerminateOwned)
	})

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 1. 提交触发 session/request_permission 的回合
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-perm-1"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-perm-1",
		Payload:    []byte("PERM_THEN_COMPLETE"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn 失败: %v", err)
	}

	var pending *spi.PendingNativeRequest
	deadline := time.After(5 * time.Second)
	for pending == nil {
		select {
		case fact := <-stream.Events():
			if fact.Kind == spi.FactNativeRequestPending {
				pending = fact.PendingRequest
			}
		case <-deadline:
			t.Fatal("等待 FactNativeRequestPending 超时")
		}
	}

	list, err := drv.ListPending(ctx, h)
	if err != nil || len(list) != 1 || list[0].RequestKey.GetNativeRequestId() != pending.RequestKey.GetNativeRequestId() {
		t.Fatalf("ListPending 应返回当前挂起权限请求: list=%+v err=%v", list, err)
	}

	// 2. 错代 conn_epoch 回送必须被拒，且不消耗挂起请求
	staleKey := &nervv1.RequestKey{
		OwnerId:           pending.RequestKey.GetOwnerId(),
		NodeId:            pending.RequestKey.GetNodeId(),
		InstanceId:        pending.RequestKey.GetInstanceId(),
		RunEpoch:          pending.RequestKey.GetRunEpoch(),
		ConnEpoch:         pending.RequestKey.GetConnEpoch() + 1,
		NativeRequestId:   pending.RequestKey.GetNativeRequestId(),
		RequestGeneration: pending.RequestKey.GetRequestGeneration(),
		RequestDigest:     bytes.Clone(pending.RequestKey.GetRequestDigest()),
		OptionsDigest:     bytes.Clone(pending.RequestKey.GetOptionsDigest()),
		CardRev:           pending.RequestKey.GetCardRev(),
	}
	staleRes, err := drv.ForwardPermissionReply(ctx, opKey("perm-stale"), staleKey, spi.PermissionDecision{
		OptionID: "allow",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || staleRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		staleRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("错代 conn_epoch 应返回 REJECTED(EXPECTED_REV_MISMATCH): res=%+v err=%v", staleRes, err)
	}

	// 3. 正确 10 元组 RequestKey 放行后，回合应正常 COMPLETED
	okRes, err := drv.ForwardPermissionReply(ctx, opKey("perm-ok"), pending.RequestKey, spi.PermissionDecision{
		OptionID: "allow",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || okRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("合法 RequestKey 权限回送失败: res=%+v err=%v", okRes, err)
	}

	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 4. 挂权限卡期间调用 CancelTurn 必须非阻塞生效，回合以 ABORTED 结束
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-perm-cancel"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-perm-2",
		Payload:    []byte("PERM_THEN_COMPLETE"),
	})
	if err != nil {
		t.Fatalf("第二次 SubmitTurn 失败: %v", err)
	}
	deadline = time.After(5 * time.Second)
	for {
		select {
		case fact := <-stream.Events():
			if fact.Kind == spi.FactNativeRequestPending {
				goto sendCancel
			}
		case <-deadline:
			t.Fatal("等待第二次 FactNativeRequestPending 超时")
		}
	}

sendCancel:
	cancelCtx, cancelTimeout := context.WithTimeout(ctx, 2*time.Second)
	defer cancelTimeout()
	cancelRes, err := drv.CancelTurn(cancelCtx, h, opKey("cancel-while-perm"), "acp-turn-2")
	if err != nil || cancelRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("挂权限卡时 CancelTurn 必须非阻塞返回 ACCEPTED: res=%+v err=%v", cancelRes, err)
	}
	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)
}

func TestACP_TurnOpenAndQuiesceSeparation(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := acp.New(
		acp.WithDefaultBinary(exe),
		acp.WithStateRootDir(t.TempDir()),
	)
	h, res, err := drv.Spawn(ctx, opKey("spawn-quiesce"), spi.SpawnSpec{
		InstanceID: "acp-q-1",
		RunEpoch:   1,
		WorkDir:    t.TempDir(),
		ExtraEnv:   map[string]string{"NERV_MOCK_ACP_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-quiesce"), spi.CloseTerminateOwned)
	})

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 初始无后台子进程 -> QUIESCENT
	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("初始状态应为 QUIESCENT，实际: q=%v err=%v", q, err)
	}

	// 派发后台子进程后主回合立即结束（turn_open=false），Quiesce 必须诚实报 BACKGROUND_ACTIVE
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-bg-spawn"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-bg-1",
		Payload:    []byte("SPAWN_BG_CHILD"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(SPAWN_BG_CHILD) 失败: %v", err)
	}
	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	q, err = drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("主回合关闭但后台子进程存活时，Quiesce 必须为 BACKGROUND_ACTIVE，实际: q=%v err=%v", q, err)
	}

	// 清理后台子进程后，Quiesce 回到 QUIESCENT
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-bg-kill"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-bg-2",
		Payload:    []byte("KILL_BG_CHILD"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(KILL_BG_CHILD) 失败: %v", err)
	}
	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	q, err = drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("后台子进程退出后 Quiesce 应回到 QUIESCENT，实际: q=%v err=%v", q, err)
	}
}

func TestACP_TargetModeSwitching(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cases := []struct {
		mode     string
		wantArgs []string
	}{
		{mode: "agy", wantArgs: []string{"acp", "--stdio"}},
		{mode: "codex-acp", wantArgs: nil},
		{mode: "opencode", wantArgs: []string{"acp"}},
		{mode: "dsh", wantArgs: []string{"--profile", "acp"}},
	}

	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			recFile := filepath.Join(t.TempDir(), "args.json")
			drv := acp.New(
				acp.WithDefaultBinary(exe),
				acp.WithDefaultArgs("--custom-fallback"),
				acp.WithStateRootDir(t.TempDir()),
			)
			h, res, err := drv.Spawn(ctx, opKey("spawn-mode-"+tc.mode), spi.SpawnSpec{
				InstanceID: "acp-mode-" + tc.mode,
				RunEpoch:   1,
				Binary:     exe,
				Mode:       tc.mode,
				WorkDir:    t.TempDir(),
				ExtraEnv: map[string]string{
					"NERV_MOCK_ACP_HELPER": "1",
					"MOCK_ACP_RECORD_FILE": recFile,
				},
			})
			if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("mode=%s Spawn 失败: res=%+v err=%v", tc.mode, res, err)
			}
			defer func() {
				_, _ = drv.Close(context.Background(), h, opKey("close-mode-"+tc.mode), spi.CloseTerminateOwned)
			}()

			raw, err := os.ReadFile(recFile)
			if err != nil {
				t.Fatalf("读取参数记录失败: %v", err)
			}
			var rec struct {
				Args []string `json:"args"`
			}
			if err := json.Unmarshal(raw, &rec); err != nil {
				t.Fatalf("解析参数记录失败: %v", err)
			}
			if !slices.Equal(rec.Args, tc.wantArgs) {
				t.Fatalf("mode=%s 参数不符: got=%v want=%v", tc.mode, rec.Args, tc.wantArgs)
			}
		})
	}
}

func waitTurnClosed(t *testing.T, stream spi.DriverFactsStream, want nervv1.TurnCloseReason) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case fact, ok := <-stream.Events():
			if !ok {
				t.Fatal("事实流意外关闭")
			}
			if strings.EqualFold(string(fact.Kind), "IDLE") {
				t.Fatal("严禁发射已废弃的 IDLE 状态")
			}
			if fact.Kind == spi.FactTurnClosed {
				if fact.CloseReason != want {
					t.Fatalf("TurnClosed 原因不符: got=%v want=%v", fact.CloseReason, want)
				}
				return
			}
		case <-deadline:
			t.Fatalf("等待 TurnClosed(%v) 超时", want)
		}
	}
}
