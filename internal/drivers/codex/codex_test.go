package codex_test

import (
	"context"
	"crypto/sha256"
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

	"github.com/lose4578/nerv-swarm/internal/drivers/codex"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

// TestCodexHelperProcess 作为确定性 mock codex app-server --stdio 子进程运行（仅在 GO_WANT_CODEX_HELPER=1 时激活）。
func TestCodexHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_CODEX_HELPER") != "1" {
		return
	}
	defer os.Exit(0)

	// 定位 "--" 之后传入的真实驱动参数
	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}

	// 铁律校验：严禁向 codex app-server 传 --no-daemon
	if slices.Contains(args, "--no-daemon") {
		fmt.Fprintln(os.Stderr, "error: unexpected argument '--no-daemon' found")
		os.Exit(2)
	}
	if len(args) < 2 || args[0] != "app-server" || args[1] != "--stdio" {
		fmt.Fprintf(os.Stderr, "unexpected codex args: %v\n", args)
		os.Exit(2)
	}
	if recordFile := os.Getenv("MOCK_CODEX_ARGS_FILE"); recordFile != "" {
		_ = os.WriteFile(recordFile, []byte(strings.Join(args, "\n")), 0o600)
	}

	var outMu sync.Mutex
	emit := func(v any) {
		raw, _ := json.Marshal(v)
		outMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		outMu.Unlock()
	}

	fr := shared.NewFrameReader(os.Stdin, holderv1.FramingMode_FRAMING_MODE_NDJSON, 4*1024*1024)
	initialized := false
	threadID := "thread-codex-001"
	turnSeq := 0
	var activeTurn string
	var activeMu sync.Mutex
	var bgCmd *exec.Cmd
	approvalCh := make(chan any, 4)

	defer func() {
		if bgCmd != nil && bgCmd.Process != nil {
			_ = bgCmd.Process.Kill()
			_ = bgCmd.Wait()
		}
	}()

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
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
		}
		if json.Unmarshal(line, &msg) != nil {
			continue
		}

		// 处理客户端对服务端审批请求的回包（无 method，有 result）
		if msg.Method == "" && len(msg.Result) > 0 {
			var res struct {
				Decision any `json:"decision"`
			}
			_ = json.Unmarshal(msg.Result, &res)
			select {
			case approvalCh <- res.Decision:
			default:
			}
			continue
		}

		switch msg.Method {
		case "initialize":
			initialized = true
			emit(map[string]any{
				"id": msg.ID,
				"result": map[string]any{
					"userAgent": "mock-codex/0.180.0",
				},
			})

		case "initialized":
			// 通知无需响应

		case "thread/start":
			if !initialized {
				emit(map[string]any{"id": msg.ID, "error": map[string]any{"code": -32600, "message": "Not initialized"}})
				continue
			}
			emit(map[string]any{
				"id": msg.ID,
				"result": map[string]any{
					"thread": map[string]any{"id": threadID},
				},
			})

		case "thread/resume":
			var p struct {
				ThreadID string `json:"threadId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			if p.ThreadID == "invalid-thread-id" {
				emit(map[string]any{
					"id":    msg.ID,
					"error": map[string]any{"code": -32600, "message": "no rollout found for thread id " + p.ThreadID},
				})
				continue
			}
			threadID = p.ThreadID
			emit(map[string]any{
				"id": msg.ID,
				"result": map[string]any{
					"thread": map[string]any{"id": threadID},
				},
			})

		case "turn/start":
			var p struct {
				ThreadID string `json:"threadId"`
				Input    []struct {
					Text string `json:"text"`
				} `json:"input"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			text := ""
			if len(p.Input) > 0 {
				text = p.Input[0].Text
			}

			turnSeq++
			tid := fmt.Sprintf("turn-codex-%d", turnSeq)
			activeMu.Lock()
			activeTurn = tid
			activeMu.Unlock()

			emit(map[string]any{
				"id": msg.ID,
				"result": map[string]any{
					"turn": map[string]any{"id": tid, "status": "inProgress"},
				},
			})

			switch {
			case strings.Contains(text, "HOLD_FOR_STEER_OR_CANCEL"):
				// 挂起直到收到 turn/steer 或 turn/interrupt

			case strings.Contains(text, "FAIL_TURN"):
				go func(id string) {
					time.Sleep(20 * time.Millisecond)
					activeMu.Lock()
					if activeTurn == id {
						activeTurn = ""
					}
					activeMu.Unlock()
					emit(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{
							"threadId": threadID,
							"turn":     map[string]any{"id": id, "status": "failed"},
						},
					})
				}(tid)

			case strings.Contains(text, "NEED_APPROVAL"):
				go func(id string) {
					emit(map[string]any{
						"method": "item/commandExecution/requestApproval",
						"id":     0,
						"params": map[string]any{
							"kind":     "command",
							"threadId": threadID,
							"turnId":   id,
							"command":  "echo approve-me",
							"availableDecisions": []any{
								"accept",
								"acceptForSession",
								map[string]any{"acceptWithExecpolicyAmendment": map[string]any{"execpolicy_amendment": []string{"echo"}}},
								"decline",
								"cancel",
							},
						},
					})
					dec := <-approvalCh
					emit(map[string]any{
						"method": "serverRequest/resolved",
						"params": map[string]any{"threadId": threadID, "requestId": 0},
					})
					status := "completed"
					if dec == "cancel" {
						status = "interrupted"
					}
					activeMu.Lock()
					if activeTurn == id {
						activeTurn = ""
					}
					activeMu.Unlock()
					emit(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{
							"threadId": threadID,
							"turn":     map[string]any{"id": id, "status": status},
						},
					})
				}(tid)

			case strings.Contains(text, "BIG_2MB_FRAME"):
				go func(id string) {
					big := strings.Repeat("Z", 2*1024*1024)
					emit(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{
							"threadId": threadID,
							"turn": map[string]any{
								"id":     id,
								"status": "completed",
								"items":  []map[string]any{{"type": "agentMessage", "text": big}},
							},
						},
					})
					activeMu.Lock()
					if activeTurn == id {
						activeTurn = ""
					}
					activeMu.Unlock()
				}(tid)

			case strings.Contains(text, "EXIT_CRASH"):
				go func() {
					time.Sleep(15 * time.Millisecond)
					os.Exit(7)
				}()

			case strings.Contains(text, "SPAWN_BG_CHILD"):
				bgCmd = exec.Command("sleep", "60")
				_ = bgCmd.Start()
				emit(map[string]any{
					"method": "turn/completed",
					"params": map[string]any{
						"threadId": threadID,
						"turn":     map[string]any{"id": tid, "status": "completed"},
					},
				})
				activeMu.Lock()
				activeTurn = ""
				activeMu.Unlock()

			default:
				go func(id string) {
					time.Sleep(15 * time.Millisecond)
					activeMu.Lock()
					if activeTurn == id {
						activeTurn = ""
					}
					activeMu.Unlock()
					emit(map[string]any{
						"method": "turn/completed",
						"params": map[string]any{
							"threadId": threadID,
							"turn":     map[string]any{"id": id, "status": "completed"},
						},
					})
				}(tid)
			}

		case "turn/steer":
			var p struct {
				ExpectedTurnID string `json:"expectedTurnId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			activeMu.Lock()
			cur := activeTurn
			activeMu.Unlock()
			if cur == "" {
				emit(map[string]any{
					"id":    msg.ID,
					"error": map[string]any{"code": -32600, "message": "no active turn to steer"},
				})
				continue
			}
			if p.ExpectedTurnID != cur {
				emit(map[string]any{
					"id": msg.ID,
					"error": map[string]any{
						"code":    -32600,
						"message": fmt.Sprintf("expected active turn id `%s` but found `%s`", p.ExpectedTurnID, cur),
					},
				})
				continue
			}
			emit(map[string]any{
				"id":     msg.ID,
				"result": map[string]any{"turnId": cur},
			})
			go func(id string) {
				time.Sleep(15 * time.Millisecond)
				activeMu.Lock()
				if activeTurn == id {
					activeTurn = ""
				}
				activeMu.Unlock()
				emit(map[string]any{
					"method": "turn/completed",
					"params": map[string]any{
						"threadId": threadID,
						"turn":     map[string]any{"id": id, "status": "completed"},
					},
				})
			}(cur)

		case "turn/interrupt":
			activeMu.Lock()
			cur := activeTurn
			activeTurn = ""
			activeMu.Unlock()
			if cur == "" {
				emit(map[string]any{
					"id":    msg.ID,
					"error": map[string]any{"code": -32600, "message": "no active turn to interrupt"},
				})
				continue
			}
			emit(map[string]any{"id": msg.ID, "result": map[string]any{}})
			emit(map[string]any{
				"method": "turn/completed",
				"params": map[string]any{
					"threadId": threadID,
					"turn":     map[string]any{"id": cur, "status": "interrupted"},
				},
			})
		}
	}
}

func helperSpawnSpec(instanceID string, extraEnv map[string]string) spi.SpawnSpec {
	env := map[string]string{"GO_WANT_CODEX_HELPER": "1"}
	for k, v := range extraEnv {
		env[k] = v
	}
	return spi.SpawnSpec{
		InstanceID: instanceID,
		RunEpoch:   1,
		Binary:     os.Args[0],
		Mode:       codex.DefaultMode,
		ExtraEnv:   env,
		UseHolder:  true,
		HolderSpec: &holderv1.HolderSpawnSpec{
			Args: []string{"-test.run=TestCodexHelperProcess", "--"},
		},
	}
}

func makeOpKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-1",
		TargetScope: "node-1/agent/codex-1",
		OpId:        opID,
	}
}

func makeFrame(id, text string) *nervv1.DeliveryFrame {
	return &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "human:@alice",
		OwnerId:        "owner-alice",
		Trust:          "same_owner_open",
		ContentKind:    "board_message",
		DeliveryId:     id,
		Payload:        []byte(text),
	}
}

func TestCodexDriver_ComplianceSuite(t *testing.T) {
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := codex.New(
			codex.WithStateRootDir(t.TempDir()),
			codex.WithOwnerNode("owner-alice", "node-1"),
			codex.WithAddressSpaceChecker(nil),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: os.Args[0],
				Mode:   codex.DefaultMode,
			},
			SpawnSpec:          helperSpawnSpec("codex-comp-1", nil),
			SupportsSteer:      true,
			SupportsPermission: true,
		}
	})
}

func TestCodexDriver_AllMethods_Steer_Approval_2MB_Quiesce_NoGlobalConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 隔离 HOME，验证绝不写入 ~/.codex/config.toml
	fakeHome := t.TempDir()
	codexDir := filepath.Join(fakeHome, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(codexDir, "config.toml")
	origCfg := []byte("# original codex config\nmodel = \"o3\"\n")
	if err := os.WriteFile(cfgPath, origCfg, 0o600); err != nil {
		t.Fatal(err)
	}
	origHash := sha256.Sum256(origCfg)

	argsFile := filepath.Join(t.TempDir(), "codex-args.txt")
	matrix, err := shared.ParseCapabilityMatrix([]byte(`{
		"rows": [{
			"binary": "codex",
			"version": "0.180.0",
			"mode": "app-server",
			"bridge": "none",
			"security_profile": "open",
			"capabilities": {
				"NativeSteer": {"status": "VERIFIED"},
				"Adopt": {"status": "UNSUPPORTED"}
			}
		}]
	}`))
	if err != nil {
		t.Fatal(err)
	}

	drv := codex.New(
		codex.WithStateRootDir(t.TempDir()),
		codex.WithCapabilityMatrix(matrix),
		codex.WithOwnerNode("owner-alice", "node-1"),
		codex.WithAddressSpaceChecker(nil),
	)

	// 2. Probe：诚实声明 NativeSteer=VERIFIED, Adopt=UNSUPPORTED
	ev, err := drv.Probe(ctx, spi.ProbeSpec{Binary: os.Args[0], Mode: codex.DefaultMode})
	if err != nil {
		t.Fatalf("Probe 失败: %v", err)
	}
	capMap := make(map[string]nervv1.CapabilityStatus)
	for _, e := range ev.GetEntries() {
		capMap[e.GetCapability()] = e.GetStatus()
	}
	if capMap["NativeSteer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
		t.Fatalf("codex 应诚实声明 NativeSteer=VERIFIED，实际: %v", capMap["NativeSteer"])
	}
	if capMap["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("codex 应诚实声明 Adopt=UNSUPPORTED，实际: %v", capMap["Adopt"])
	}

	// 3. Adopt & Bridge & Observe
	adoptRes, adoptOp, err := drv.Adopt(ctx, makeOpKey("op-adopt"), spi.Endpoint{Address: "local", SessionID: "s1"})
	if err != nil || adoptRes.Exclusivity != spi.AdoptUnsupported || adoptOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Adopt 应返回 AdoptUnsupported + UNSUPPORTED_FEATURE: res=%+v op=%+v err=%v", adoptRes, adoptOp, err)
	}
	_, bridgeOp, err := drv.Bridge(ctx, makeOpKey("op-bridge"), spi.BridgeHandshake{InstanceID: "b1", HostSessionID: "h1"})
	if err != nil || bridgeOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Bridge 应返回 UNSUPPORTED_FEATURE: op=%+v err=%v", bridgeOp, err)
	}
	obs, err := drv.Observe(ctx, spi.SessionLocator{SessionID: "obs-thread-1"})
	if err != nil || !obs.ReadOnly || obs.SessionID != "obs-thread-1" {
		t.Fatalf("Observe 必须返回只读句柄: obs=%+v err=%v", obs, err)
	}

	// 4. Spawn（携带 McpEndpointURL，校验 -c 透传且不传 --no-daemon）
	spec := helperSpawnSpec("codex-full-1", map[string]string{
		"HOME":                 fakeHome,
		"MOCK_CODEX_ARGS_FILE": argsFile,
	})
	spec.McpEndpointURL = "http://127.0.0.1:9988/mcp/v1/worker"
	h, spawnOp, err := drv.Spawn(ctx, makeOpKey("op-spawn"), spec)
	if err != nil || spawnOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: op=%+v err=%v", spawnOp, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, makeOpKey("op-close-final"), spi.CloseTerminateOwned)
	})

	recordedArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("读取 mock 参数文件失败: %v", err)
	}
	argsStr := string(recordedArgs)
	if strings.Contains(argsStr, "--no-daemon") {
		t.Fatalf("绝不允许传 --no-daemon 给 codex app-server: %q", argsStr)
	}
	if !strings.Contains(argsStr, "mcp_servers.nerv_agent.url=") {
		t.Fatalf("缺少 -c mcp_servers.nerv_agent.url 透传参数: %q", argsStr)
	}
	if strings.Contains(argsStr, "mcp_servers.nerv.url=") {
		t.Fatalf("受管 Worker 严禁写入冲突键 mcp_servers.nerv.url: %q", argsStr)
	}

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 5. 原生 Steer：活跃回合精确命中 + 过时 TurnID 拒绝
	subRes, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-steer"), makeFrame("dlv-1", "HOLD_FOR_STEER_OR_CANCEL"))
	if err != nil || subRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(steer) 失败: res=%+v err=%v", subRes, err)
	}
	activeTurn := spi.TurnID(subRes.GetReceipt().GetEffectEvidence().GetEffectRef())

	staleSteer, err := drv.Steer(ctx, h, makeOpKey("op-steer-stale"), spi.SteerPayload{
		TurnID: "stale-turn-999",
		Frame:  makeFrame("dlv-stale", "redirect"),
	})
	if err != nil || staleSteer.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("过时 turnID 的 Steer 必须被拒绝: res=%+v err=%v", staleSteer, err)
	}

	okSteer, err := drv.Steer(ctx, h, makeOpKey("op-steer-ok"), spi.SteerPayload{
		TurnID: activeTurn,
		Frame:  makeFrame("dlv-steer-ok", "redirect now"),
	})
	if err != nil || okSteer.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("原生 Steer 活跃回合应成功: res=%+v err=%v", okSteer, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 6. CancelTurn 非阻塞中断 -> TurnClosed(ABORTED)
	subCancel, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-cancel"), makeFrame("dlv-cancel", "HOLD_FOR_STEER_OR_CANCEL"))
	if err != nil || subCancel.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(cancel) 失败: %+v err=%v", subCancel, err)
	}
	cancelTurnID := spi.TurnID(subCancel.GetReceipt().GetEffectEvidence().GetEffectRef())
	cancelRes, err := drv.CancelTurn(ctx, h, makeOpKey("op-cancel-exec"), cancelTurnID)
	if err != nil || cancelRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CancelTurn 失败: res=%+v err=%v", cancelRes, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)

	// 7. Failed 回合区分 TurnCloseReason_CRASHED
	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-fail"), makeFrame("dlv-fail", "FAIL_TURN")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(fail) 失败: %+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED)

	// 8. 权限审批回调 + ListPending + 错代 conn_epoch 拒绝 + 合法回送解锁回合
	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-perm"), makeFrame("dlv-perm", "NEED_APPROVAL")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(perm) 失败: %+v err=%v", res, err)
	}
	permFact := waitFactKind(t, stream, spi.FactNativeRequestPending)
	if permFact.PendingRequest == nil || permFact.PendingRequest.RequestKey == nil {
		t.Fatal("FactNativeRequestPending 必须携带完整 10 元组 RequestKey")
	}

	pendingList, err := drv.ListPending(ctx, h)
	if err != nil || len(pendingList) != 1 {
		t.Fatalf("ListPending 期望 1 条未决审批，实际: len=%d err=%v", len(pendingList), err)
	}

	// 故意错代 conn_epoch 必须被拒绝
	badKey := &nervv1.RequestKey{
		OwnerId:           permFact.PendingRequest.RequestKey.GetOwnerId(),
		NodeId:            permFact.PendingRequest.RequestKey.GetNodeId(),
		InstanceId:        permFact.PendingRequest.RequestKey.GetInstanceId(),
		RunEpoch:          permFact.PendingRequest.RequestKey.GetRunEpoch(),
		ConnEpoch:         permFact.PendingRequest.RequestKey.GetConnEpoch() + 1,
		NativeRequestId:   permFact.PendingRequest.RequestKey.GetNativeRequestId(),
		RequestGeneration: permFact.PendingRequest.RequestKey.GetRequestGeneration(),
		RequestDigest:     permFact.PendingRequest.RequestKey.GetRequestDigest(),
		OptionsDigest:     permFact.PendingRequest.RequestKey.GetOptionsDigest(),
		CardRev:           permFact.PendingRequest.RequestKey.GetCardRev(),
	}
	badReply, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-perm-bad-epoch"), badKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || badReply.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || badReply.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("错代 conn_epoch 权限回送必须返回 REJECTED(EXPECTED_REV_MISMATCH): res=%+v err=%v", badReply, err)
	}

	// 合法 10 元组回送允许（mock codex 发回 serverRequest/resolved 原生终态确认 -> 真 L4 EFFECT_CONFIRMED）
	okReply, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-perm-ok"), permFact.PendingRequest.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || okReply.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("合法权限回送失败: res=%+v err=%v", okReply, err)
	}
	if okReply.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED ||
		okReply.GetReceipt().GetEffectEvidence().GetDetailType() != "codex:serverRequest/resolved" {
		t.Fatalf("收到原生 serverRequest/resolved 后应晋升 L4 EFFECT_CONFIRMED: %+v", okReply.GetReceipt())
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 9. 2MB 大帧测试（绝不触发 64KB 截断）
	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-2mb"), makeFrame("dlv-2mb", "BIG_2MB_FRAME")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(2MB) 失败: %+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 10. Quiesce 区分根进程与后台子进程
	qIdle, err := drv.Quiesce(ctx, h)
	if err != nil || qIdle != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("无后台子进程时 Quiesce 应为 QUIESCENT，实际: %v err=%v", qIdle, err)
	}
	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-turn-bg"), makeFrame("dlv-bg", "SPAWN_BG_CHILD")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(bg) 失败: %+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	qActive, err := drv.Quiesce(ctx, h)
	if err != nil || qActive != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("存在后台子进程时 Quiesce 应为 BACKGROUND_ACTIVE，实际: %v err=%v", qActive, err)
	}

	// 11. Close(TerminateOwned) 清理全部进程树并产 CloseReport，随后无 Handle Lookup 仍可查账
	closeRes, err := drv.Close(ctx, h, makeOpKey("op-close-term"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Close(TerminateOwned) 失败: res=%+v err=%v", closeRes, err)
	}
	cr := closeRes.GetReceipt().GetEffectEvidence().GetCloseReport()
	if cr == nil || len(cr.GetRemainingChildPids()) != 0 {
		t.Fatalf("TerminateOwned 后残留进程未清零: %+v", cr)
	}

	looked, err := drv.Lookup(ctx, makeOpKey("op-turn-2mb"))
	if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("关闭会话后无 Handle Lookup 必须仍可查账: res=%+v err=%v", looked, err)
	}

	// 12. 校验 ~/.codex/config.toml 零修改
	afterCfg, err := os.ReadFile(cfgPath)
	if err != nil || sha256.Sum256(afterCfg) != origHash {
		t.Fatalf("检测到 ~/.codex/config.toml 被篡改!")
	}
}

func TestCodexDriver_ResumeAndForkFromHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := codex.New(codex.WithStateRootDir(t.TempDir()), codex.WithAddressSpaceChecker(nil))

	// 1. Resume 合法 threadId
	hRes, resOp, err := drv.Resume(ctx, makeOpKey("op-resume-ok"), spi.ResumeSpec{
		Spawn:           helperSpawnSpec("codex-resume-1", nil),
		NativeSessionID: "thread-existing-42",
	})
	if err != nil || resOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Resume 失败: op=%+v err=%v", resOp, err)
	}
	if resOp.GetReceipt().GetEffectEvidence().GetEffectRef() != "thread-existing-42" {
		t.Fatalf("Resume 应返回恢复后的 threadId: %+v", resOp.GetReceipt().GetEffectEvidence())
	}
	_, _ = drv.Close(ctx, hRes, makeOpKey("op-close-resume"), spi.CloseTerminateOwned)

	// 2. Resume 非法 threadId -> REJECTED(NOT_FOUND)
	_, badOp, err := drv.Resume(ctx, makeOpKey("op-resume-bad"), spi.ResumeSpec{
		Spawn:           helperSpawnSpec("codex-resume-bad", nil),
		NativeSessionID: "invalid-thread-id",
	})
	if err != nil || badOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || badOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("非法 threadId 的 Resume 应返回 REJECTED(NOT_FOUND): op=%+v err=%v", badOp, err)
	}

	// 3. ForkFromHandoff 拉起干净受管线程并记录 handoff 元数据
	hFork, forkOp, err := drv.ForkFromHandoff(ctx, makeOpKey("op-fork-1"), spi.HandoffSpawnSpec{
		Spawn: helperSpawnSpec("codex-fork-1", nil),
		Handoff: &nervv1.HandoffSnapshot{
			HandoffId:     "ho-99",
			SourceAgentId: "claude-old-1",
			BriefRef:      "board://hub/sw1/1/10",
		},
	})
	if err != nil || forkOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForkFromHandoff 失败: op=%+v err=%v", forkOp, err)
	}
	if forkOp.GetReceipt().GetEffectEvidence().GetDetailType() != "handoff_spawn" {
		t.Fatalf("ForkFromHandoff 应记录 handoff_spawn 元数据: %+v", forkOp.GetReceipt().GetEffectEvidence())
	}
	_, _ = drv.Close(ctx, hFork, makeOpKey("op-close-fork"), spi.CloseTerminateOwned)
}

func TestCodexDriver_Gap_ProcExited_AndCancelWhilePending(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := codex.New(
		codex.WithStateRootDir(t.TempDir()),
		codex.WithOwnerNode("owner-alice", "node-1"),
		codex.WithAddressSpaceChecker(nil),
	)

	// 1. 设较小 MaxFrameBytes=4096，触发 2MB 帧上报 FactGap（绝不截断也不崩溃）
	spec := helperSpawnSpec("codex-gap-1", nil)
	spec.HolderSpec.MaxFrameBytes = 4096
	h, spawnOp, err := drv.Spawn(ctx, makeOpKey("op-spawn-gap"), spec)
	if err != nil || spawnOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: %+v err=%v", spawnOp, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, makeOpKey("op-close-gap"), spi.CloseTerminateOwned)
	})

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()

	// 挂审批期间非阻塞 CancelTurn
	sub, err := drv.SubmitTurn(ctx, h, makeOpKey("op-perm-cancel"), makeFrame("d-pc", "NEED_APPROVAL"))
	if err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: %+v err=%v", sub, err)
	}
	waitFactKind(t, stream, spi.FactNativeRequestPending)
	tid := spi.TurnID(sub.GetReceipt().GetEffectEvidence().GetEffectRef())
	cRes, err := drv.CancelTurn(ctx, h, makeOpKey("op-cancel-while-pending"), tid)
	if err != nil || cRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("挂权限期间 CancelTurn 必须非阻塞成功: %+v err=%v", cRes, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)

	// 超限帧触发 FactGap
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-oversize"), makeFrame("d-big", "BIG_2MB_FRAME")); err != nil {
		t.Fatal(err)
	}
	gapFact := waitFactKind(t, stream, spi.FactGap)
	if gapFact.Gap == nil {
		t.Fatal("FactGap 必须携带 GapNotice")
	}

	// 进程异常退出触发 FactProcExited
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-crash"), makeFrame("d-crash", "EXIT_CRASH")); err != nil {
		t.Fatal(err)
	}
	exitFact := waitFactKind(t, stream, spi.FactProcExited)
	if exitFact.ExitCode != 7 {
		t.Fatalf("FactProcExited 退出码期望 7，实际: %d", exitFact.ExitCode)
	}
}

func waitFact(t *testing.T, stream spi.DriverFactsStream, wantKind spi.DriverFactKind, wantClose nervv1.TurnCloseReason) spi.DriverFact {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case f, ok := <-stream.Events():
			if !ok {
				t.Fatalf("事件流提前关闭，期望 %s", wantKind)
			}
			if f.Kind == "IDLE" {
				t.Fatal("严禁发射 IDLE")
			}
			if f.Kind == wantKind {
				if wantClose != nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNSPECIFIED && f.CloseReason != wantClose {
					t.Fatalf("TurnClosed 原因不符: got=%v want=%v", f.CloseReason, wantClose)
				}
				return f
			}
		case <-deadline:
			t.Fatalf("等待事实事件 %s 超时", wantKind)
		}
	}
}

func waitFactKind(t *testing.T, stream spi.DriverFactsStream, wantKind spi.DriverFactKind) spi.DriverFact {
	t.Helper()
	return waitFact(t, stream, wantKind, nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNSPECIFIED)
}
