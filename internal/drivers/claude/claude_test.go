package claude_test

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

	"github.com/lose4578/nerv-swarm/internal/drivers/claude"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

// TestClaudeHelperProcess 作为确定性 mock claude -p stream-json 子进程运行（仅在 GO_WANT_CLAUDE_HELPER=1 时激活）。
func TestClaudeHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_CLAUDE_HELPER") != "1" {
		return
	}
	defer os.Exit(0)

	var args []string
	for i, a := range os.Args {
		if a == "--" {
			args = os.Args[i+1:]
			break
		}
	}

	// 实机铁律：--output-format=stream-json 必须搭配 --verbose
	if !slices.Contains(args, "--verbose") || !slices.Contains(args, "--permission-prompt-tool") {
		fmt.Fprintln(os.Stderr, "Error: stream-json requires --verbose and --permission-prompt-tool")
		os.Exit(1)
	}
	if recordFile := os.Getenv("MOCK_CLAUDE_ARGS_FILE"); recordFile != "" {
		_ = os.WriteFile(recordFile, []byte(strings.Join(args, "\n")), 0o600)
	}

	var outMu sync.Mutex
	emit := func(v any) {
		raw, _ := json.Marshal(v)
		outMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		outMu.Unlock()
	}

	// 解析 --resume / --fork-session
	sessionID := "cc-session-001"
	resumeID := ""
	forked := slices.Contains(args, "--fork-session")
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--resume" {
			resumeID = args[i+1]
		}
	}
	if resumeID == "invalid-session-id" {
		emit(map[string]any{
			"type":       "result",
			"subtype":    "error_during_execution",
			"is_error":   true,
			"session_id": resumeID,
			"result":     "No conversation found with session ID: " + resumeID,
		})
		os.Exit(1)
	}
	if resumeID != "" {
		if forked {
			sessionID = "cc-forked-from-" + resumeID
		} else {
			sessionID = resumeID
		}
	}

	// 若设置 MOCK_CLAUDE_DELAY_INIT_SESSION_ID，模拟真实 claude 2.1.x：
	// 启动时仅回复 control_response(initialize)，直到首回合 user 帧到达后才输出携带真实 UUID 的 system/init。
	delayedInitSID := os.Getenv("MOCK_CLAUDE_DELAY_INIT_SESSION_ID")
	emittedDelayedInit := false
	if delayedInitSID != "" {
		sessionID = delayedInitSID
	} else {
		// 输出首条 system/init 帧
		emit(map[string]any{
			"type":       "system",
			"subtype":    "init",
			"session_id": sessionID,
			"model":      "claude-haiku-5-5",
		})
	}

	fr := shared.NewFrameReader(os.Stdin, holderv1.FramingMode_FRAMING_MODE_NDJSON, 4*1024*1024)
	var bgCmd *exec.Cmd
	defer func() {
		if bgCmd != nil && bgCmd.Process != nil {
			_ = bgCmd.Process.Kill()
			_ = bgCmd.Wait()
		}
	}()

	permCh := make(chan map[string]any, 4)
	sessionAllowedTools := make(map[string]bool)
	var permMu sync.Mutex

	for {
		line, err := fr.NextFrame()
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}

		var frame struct {
			Type      string          `json:"type"`
			RequestID string          `json:"request_id"`
			Message   json.RawMessage `json:"message"`
			Request   json.RawMessage `json:"request"`
			Response  json.RawMessage `json:"response"`
		}
		if json.Unmarshal(line, &frame) != nil {
			continue
		}

		switch frame.Type {
		case "control_request":
			var req struct {
				Subtype string `json:"subtype"`
			}
			_ = json.Unmarshal(frame.Request, &req)
			switch req.Subtype {
			case "interrupt":
				emit(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": frame.RequestID,
						"response":   map[string]any{"still_queued": []any{}},
					},
				})
				emit(map[string]any{
					"type":        "result",
					"subtype":     "error_during_execution",
					"stop_reason": "tool_use",
					"is_error":    true,
					"session_id":  sessionID,
				})
			case "initialize":
				emit(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": frame.RequestID,
						"response":   map[string]any{},
					},
				})
			default:
				emit(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "error",
						"request_id": frame.RequestID,
						"error":      "Unsupported control request subtype: " + req.Subtype,
						"error_code": "unsupported_request",
					},
				})
			}

		case "control_response":
			var resp struct {
				Subtype   string         `json:"subtype"`
				RequestID string         `json:"request_id"`
				Response  map[string]any `json:"response"`
			}
			if json.Unmarshal(frame.Response, &resp) == nil {
				select {
				case permCh <- resp.Response:
				default:
				}
			}

		case "user":
			if delayedInitSID != "" && !emittedDelayedInit {
				emittedDelayedInit = true
				emit(map[string]any{
					"type":       "system",
					"subtype":    "init",
					"session_id": delayedInitSID,
					"model":      "claude-sonnet-4-6",
				})
			}
			var msg struct {
				Content string `json:"content"`
			}
			_ = json.Unmarshal(frame.Message, &msg)
			text := msg.Content

			switch {
			case strings.Contains(text, "HOLD_FOR_CANCEL"):
				// 挂起等待 control_request(interrupt)

			case strings.Contains(text, "MAX_TURNS"):
				emit(map[string]any{
					"type":        "result",
					"subtype":     "error_max_turns",
					"stop_reason": "tool_use",
					"is_error":    true,
					"session_id":  sessionID,
				})

			case strings.Contains(text, "EXEC_ERROR"):
				emit(map[string]any{
					"type":       "result",
					"subtype":    "error_during_execution",
					"is_error":   true,
					"session_id": sessionID,
				})

			case strings.Contains(text, "TOOL_PERM_"):
				toolName := "mcp__nerv__probe_ping"
				permMu.Lock()
				alreadyAllowed := sessionAllowedTools[toolName]
				permMu.Unlock()

				if alreadyAllowed {
					emit(map[string]any{
						"type":       "result",
						"subtype":    "success",
						"is_error":   false,
						"result":     "AUTO_ALLOWED_SESSION",
						"session_id": sessionID,
					})
					continue
				}

				go func(tag string) {
					reqID := "perm-req-" + tag
					emit(map[string]any{
						"type":       "control_request",
						"request_id": reqID,
						"request": map[string]any{
							"subtype":      "can_use_tool",
							"tool_name":    toolName,
							"display_name": "Probe Ping",
							"input":        map[string]any{"tag": tag},
							"permission_suggestions": []map[string]any{
								{
									"type":        "addRules",
									"rules":       []map[string]string{{"toolName": toolName}},
									"behavior":    "allow",
									"destination": "localSettings",
								},
							},
						},
					})

					reply := <-permCh
					if recordPerm := os.Getenv("MOCK_CLAUDE_PERM_LOG"); recordPerm != "" {
						raw, _ := json.Marshal(reply)
						f, err := os.OpenFile(recordPerm, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
						if err == nil {
							_, _ = f.Write(append(raw, '\n'))
							_ = f.Close()
						}
					}

					// 检查 allow_always 是否严格带 destination="session" 的 updatedPermissions
					if up, ok := reply["updatedPermissions"].([]any); ok && len(up) > 0 {
						if first, ok := up[0].(map[string]any); ok && first["destination"] == "session" {
							permMu.Lock()
							sessionAllowedTools[toolName] = true
							permMu.Unlock()
						}
					}
					emit(map[string]any{
						"type":       "result",
						"subtype":    "success",
						"is_error":   false,
						"session_id": sessionID,
					})
				}(text)

			case strings.Contains(text, "BIG_2MB_FRAME"):
				emit(map[string]any{
					"type":       "result",
					"subtype":    "success",
					"is_error":   false,
					"result":     strings.Repeat("C", 2*1024*1024),
					"session_id": sessionID,
				})

			case strings.Contains(text, "SPAWN_BG_CHILD"):
				bgCmd = exec.Command("sleep", "60")
				_ = bgCmd.Start()
				emit(map[string]any{
					"type":       "result",
					"subtype":    "success",
					"is_error":   false,
					"session_id": sessionID,
				})

			default:
				emit(map[string]any{
					"type":       "result",
					"subtype":    "success",
					"is_error":   false,
					"result":     "OK",
					"session_id": sessionID,
				})
			}
		}
	}
}

func helperSpawnSpec(instanceID string, extraEnv map[string]string) spi.SpawnSpec {
	env := map[string]string{"GO_WANT_CLAUDE_HELPER": "1"}
	for k, v := range extraEnv {
		env[k] = v
	}
	return spi.SpawnSpec{
		InstanceID: instanceID,
		RunEpoch:   1,
		Binary:     os.Args[0],
		Mode:       claude.DefaultMode,
		ExtraEnv:   env,
		UseHolder:  true,
		HolderSpec: &holderv1.HolderSpawnSpec{
			Args: []string{"-test.run=TestClaudeHelperProcess", "--"},
		},
	}
}

func makeOpKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-1",
		TargetScope: "node-1/agent/claude-1",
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

func TestClaudeDriver_ComplianceSuite(t *testing.T) {
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := claude.New(
			claude.WithStateRootDir(t.TempDir()),
			claude.WithOwnerNode("owner-alice", "node-1"),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: os.Args[0],
				Mode:   claude.DefaultMode,
			},
			SpawnSpec:          helperSpawnSpec("claude-comp-1", nil),
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

func TestClaudeDriver_AllCorePaths_Permissions_NoGlobalPollution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. 隔离 HOME，准备哨兵 ~/.claude.json 与 ~/.claude/settings.json 验证零污染
	fakeHome := t.TempDir()
	claudeDir := filepath.Join(fakeHome, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	claudeJSONPath := filepath.Join(fakeHome, ".claude.json")
	settingsPath := filepath.Join(claudeDir, "settings.json")
	origClaudeJSON := []byte(`{"mcpServers":{}}`)
	origSettings := []byte(`{"permissions":{"allow":[]}}`)
	if err := os.WriteFile(claudeJSONPath, origClaudeJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settingsPath, origSettings, 0o600); err != nil {
		t.Fatal(err)
	}
	origClaudeHash := sha256.Sum256(origClaudeJSON)
	origSettingsHash := sha256.Sum256(origSettings)

	argsFile := filepath.Join(t.TempDir(), "claude-args.txt")
	permLogFile := filepath.Join(t.TempDir(), "claude-perms.jsonl")
	stateRoot := t.TempDir()

	drv := claude.New(
		claude.WithStateRootDir(stateRoot),
		claude.WithOwnerNode("owner-alice", "node-1"),
	)

	// 2. Probe：Steer=UNSUPPORTED, Adopt=UNSUPPORTED, PermissionCallback=VERIFIED
	ev, err := drv.Probe(ctx, spi.ProbeSpec{Binary: os.Args[0], Mode: claude.DefaultMode})
	if err != nil {
		t.Fatalf("Probe 失败: %v", err)
	}
	caps := make(map[string]nervv1.CapabilityStatus)
	for _, e := range ev.GetEntries() {
		caps[e.GetCapability()] = e.GetStatus()
	}
	if caps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("claude 应诚实声明 Steer=UNSUPPORTED，实际: %v", caps["Steer"])
	}
	if caps["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("claude 应诚实声明 Adopt=UNSUPPORTED，实际: %v", caps["Adopt"])
	}
	if caps["PermissionCallback"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
		t.Fatalf("claude 应诚实声明 PermissionCallback=VERIFIED，实际: %v", caps["PermissionCallback"])
	}

	// 3. Adopt / Bridge / Observe
	adoptRes, adoptOp, err := drv.Adopt(ctx, makeOpKey("op-adopt"), spi.Endpoint{Address: "local", SessionID: "s1"})
	if err != nil || adoptRes.Exclusivity != spi.AdoptUnsupported || adoptOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Adopt 应返回 AdoptUnsupported + UNSUPPORTED_FEATURE: %+v %+v %v", adoptRes, adoptOp, err)
	}
	_, bridgeOp, err := drv.Bridge(ctx, makeOpKey("op-bridge"), spi.BridgeHandshake{InstanceID: "b1", HostSessionID: "h1"})
	if err != nil || bridgeOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Bridge 应返回 UNSUPPORTED_FEATURE: %+v %v", bridgeOp, err)
	}
	obs, err := drv.Observe(ctx, spi.SessionLocator{SessionID: "cc-obs-1"})
	if err != nil || !obs.ReadOnly {
		t.Fatalf("Observe 应返回只读句柄: %+v %v", obs, err)
	}

	// 4. Spawn（带临时 mcp-config.json 与 --strict-mcp-config）
	spec := helperSpawnSpec("claude-full-1", map[string]string{
		"HOME":                  fakeHome,
		"MOCK_CLAUDE_ARGS_FILE": argsFile,
		"MOCK_CLAUDE_PERM_LOG":  permLogFile,
	})
	spec.McpEndpointURL = "http://127.0.0.1:9988/mcp/v1/worker"
	h, spawnOp, err := drv.Spawn(ctx, makeOpKey("op-spawn"), spec)
	if err != nil || spawnOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: op=%+v err=%v", spawnOp, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, makeOpKey("op-close-cleanup"), spi.CloseTerminateOwned)
	})

	recordedArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("读取 mock 参数失败: %v", err)
	}
	argsStr := string(recordedArgs)
	for _, must := range []string{"-p", "--input-format", "stream-json", "--output-format", "--verbose", "--permission-prompt-tool", "stdio", "--mcp-config", "--strict-mcp-config"} {
		if !strings.Contains(argsStr, must) {
			t.Fatalf("claude 启动参数缺少 %q: %s", must, argsStr)
		}
	}
	// 验证临时 mcp-config.json 位于 stateRoot 下而非 ~/.claude
	mcpCfgFile := filepath.Join(stateRoot, "claude-full-1-1", "mcp-config.json")
	if _, err := os.Stat(mcpCfgFile); err != nil {
		t.Fatalf("临时 mcp-config.json 未生成在会话状态目录: %v", err)
	}

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 5. Steer 诚实返回 REJECTED(UNSUPPORTED_FEATURE)
	steerOp, err := drv.Steer(ctx, h, makeOpKey("op-steer"), spi.SteerPayload{TurnID: "turn-1", Frame: makeFrame("d-s", "hi")})
	if err != nil || steerOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || steerOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("claude Steer 必须诚实返回 REJECTED(UNSUPPORTED_FEATURE): %+v err=%v", steerOp, err)
	}

	// 6. SubmitTurn 覆盖 success / error_max_turns / error_during_execution / CancelTurn(ABORTED)
	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-t-max"), makeFrame("d-max", "MAX_TURNS")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(MAX_TURNS) 失败: %+v %v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED)

	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-t-err"), makeFrame("d-err", "EXEC_ERROR")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(EXEC_ERROR) 失败: %+v %v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED)

	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-t-cancel"), makeFrame("d-c", "HOLD_FOR_CANCEL")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(HOLD_FOR_CANCEL) 失败: %+v %v", res, err)
	}
	cancelRes, err := drv.CancelTurn(ctx, h, makeOpKey("op-cancel"), "turn-3")
	if err != nil || cancelRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CancelTurn 失败: %+v err=%v", cancelRes, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)

	// 7. 权限回调：allow_once + deny + 错代 conn_epoch 拒绝 + allow_always(destination=session) 复用放行
	// 7a. deny
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-p-deny-turn"), makeFrame("d-pd", "TOOL_PERM_DENY")); err != nil {
		t.Fatal(err)
	}
	pDeny := waitFactKind(t, stream, spi.FactNativeRequestPending)
	// 先试错代 conn_epoch 拒绝
	badRK := &nervv1.RequestKey{
		OwnerId:           pDeny.PendingRequest.RequestKey.GetOwnerId(),
		NodeId:            pDeny.PendingRequest.RequestKey.GetNodeId(),
		InstanceId:        pDeny.PendingRequest.RequestKey.GetInstanceId(),
		RunEpoch:          pDeny.PendingRequest.RequestKey.GetRunEpoch(),
		ConnEpoch:         pDeny.PendingRequest.RequestKey.GetConnEpoch() + 7,
		NativeRequestId:   pDeny.PendingRequest.RequestKey.GetNativeRequestId(),
		RequestGeneration: pDeny.PendingRequest.RequestKey.GetRequestGeneration(),
		RequestDigest:     pDeny.PendingRequest.RequestKey.GetRequestDigest(),
		OptionsDigest:     pDeny.PendingRequest.RequestKey.GetOptionsDigest(),
		CardRev:           pDeny.PendingRequest.RequestKey.GetCardRev(),
	}
	badRes, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-p-bad-epoch"), badRK, spi.PermissionDecision{OptionID: "allow_once"})
	if err != nil || badRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || badRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("错代 conn_epoch 必须被拒绝: %+v err=%v", badRes, err)
	}
	denyRes, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-p-deny"), pDeny.PendingRequest.RequestKey, spi.PermissionDecision{
		OptionID: "deny",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		Reason:   "DENIED_BY_TEST",
	})
	if err != nil || denyRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("deny 权限回送失败: %+v err=%v", denyRes, err)
	}
	// NEW-P1-04 回归断言：Claude control_response 仅获 holder WRITTEN@up_offset 时必须严守 L3 DELIVERED，绝不伪造 L4
	if denyRes.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED {
		t.Fatalf("Claude 无原生确认回执时必须保留 L3 DELIVERED，实际: %v", denyRes.GetReceipt().GetEvidenceLevel())
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 7b. allow_once（无 updatedPermissions，下次仍询问）
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-p-once-turn"), makeFrame("d-po", "TOOL_PERM_ONCE")); err != nil {
		t.Fatal(err)
	}
	pOnce := waitFactKind(t, stream, spi.FactNativeRequestPending)
	if list, err := drv.ListPending(ctx, h); err != nil || len(list) != 1 {
		t.Fatalf("ListPending 期望 1 条未决请求: len=%d err=%v", len(list), err)
	}
	if res, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-p-once"), pOnce.PendingRequest.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	}); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("allow_once 失败: %+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 7c. allow_always（带 updatedPermissions destination="session"，后续同工具直接放行不再询问）
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-p-always-turn1"), makeFrame("d-pa1", "TOOL_PERM_ALWAYS1")); err != nil {
		t.Fatal(err)
	}
	pAlways := waitFactKind(t, stream, spi.FactNativeRequestPending)
	if res, err := drv.ForwardPermissionReply(ctx, makeOpKey("op-p-always"), pAlways.PendingRequest.RequestKey, spi.PermissionDecision{
		OptionID: "allow_always",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
	}); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("allow_always 失败: %+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 第二次同工具应免询问直接完成
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-p-always-turn2"), makeFrame("d-pa2", "TOOL_PERM_ALWAYS2")); err != nil {
		t.Fatal(err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 校验记录的 3 条权限回包格式（deny / allow_once / allow_always destination=session）
	permLogBytes, err := os.ReadFile(permLogFile)
	if err != nil {
		t.Fatalf("读取权限日志失败: %v", err)
	}
	permLines := strings.Split(strings.TrimSpace(string(permLogBytes)), "\n")
	if len(permLines) != 3 {
		t.Fatalf("期望精确 3 条权限回包（allow_always 后第二次免询问），实际 %d 条: %s", len(permLines), string(permLogBytes))
	}
	if !strings.Contains(permLines[0], `"behavior":"deny"`) {
		t.Fatalf("第 1 条应为 deny: %s", permLines[0])
	}
	if strings.Contains(permLines[1], "updatedPermissions") {
		t.Fatalf("allow_once 不得携带 updatedPermissions: %s", permLines[1])
	}
	if !strings.Contains(permLines[2], `"destination":"session"`) || strings.Contains(permLines[2], "localSettings") {
		t.Fatalf("allow_always 必须严格改写为 destination=session 且严禁 localSettings: %s", permLines[2])
	}

	// 8. 2MB 大帧 + Quiesce 区分根进程与后台子进程
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-t-2mb"), makeFrame("d-2mb", "BIG_2MB_FRAME")); err != nil {
		t.Fatal(err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	if q, err := drv.Quiesce(ctx, h); err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("无后台子进程时 Quiesce 应为 QUIESCENT: q=%v err=%v", q, err)
	}
	if _, err := drv.SubmitTurn(ctx, h, makeOpKey("op-t-bg"), makeFrame("d-bg", "SPAWN_BG_CHILD")); err != nil {
		t.Fatal(err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)
	if q, err := drv.Quiesce(ctx, h); err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("存在后台子进程时 Quiesce 应为 BACKGROUND_ACTIVE: q=%v err=%v", q, err)
	}

	// 9. TerminateOwned 清理清零 + 无 Handle Lookup
	closeRes, err := drv.Close(ctx, h, makeOpKey("op-close-term"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Close 失败: %+v err=%v", closeRes, err)
	}
	if len(closeRes.GetReceipt().GetEffectEvidence().GetCloseReport().GetRemainingChildPids()) != 0 {
		t.Fatalf("TerminateOwned 后存在残留进程: %+v", closeRes.GetReceipt().GetEffectEvidence().GetCloseReport())
	}
	if looked, err := drv.Lookup(ctx, makeOpKey("op-t-2mb")); err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("关闭后无 Handle Lookup 失败: %+v err=%v", looked, err)
	}

	// 10. 验证 ~/.claude.json 与 ~/.claude/settings.json 零污染
	afterClaude, err := os.ReadFile(claudeJSONPath)
	if err != nil || sha256.Sum256(afterClaude) != origClaudeHash {
		t.Fatal("检测到 ~/.claude.json 被篡改!")
	}
	afterSettings, err := os.ReadFile(settingsPath)
	if err != nil || sha256.Sum256(afterSettings) != origSettingsHash {
		t.Fatal("检测到 ~/.claude/settings.json 被篡改!")
	}
}

func TestClaudeDriver_ResumeAndForkFromHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := claude.New(claude.WithStateRootDir(t.TempDir()))

	// 1. Resume 合法 session
	hRes, resOp, err := drv.Resume(ctx, makeOpKey("op-resume-ok"), spi.ResumeSpec{
		Spawn:           helperSpawnSpec("claude-resume-1", nil),
		NativeSessionID: "5a366d5a-2bc9-47d9-9b6c-8067e2d8b763",
	})
	if err != nil || resOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Resume 失败: %+v err=%v", resOp, err)
	}
	if resOp.GetReceipt().GetEffectEvidence().GetEffectRef() != "5a366d5a-2bc9-47d9-9b6c-8067e2d8b763" {
		t.Fatalf("Resume 应保持相同 session_id: %+v", resOp.GetReceipt().GetEffectEvidence())
	}
	_, _ = drv.Close(ctx, hRes, makeOpKey("op-close-res"), spi.CloseTerminateOwned)

	// 2. Resume 非法 session -> REJECTED(NOT_FOUND)
	_, badOp, err := drv.Resume(ctx, makeOpKey("op-resume-bad"), spi.ResumeSpec{
		Spawn:           helperSpawnSpec("claude-resume-bad", nil),
		NativeSessionID: "invalid-session-id",
	})
	if err != nil || badOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || badOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("非法 session 的 Resume 应返回 REJECTED(NOT_FOUND): %+v err=%v", badOp, err)
	}

	// 3. ForkFromHandoff（同源 claude session 传 --fork-session）
	forkArgsFile := filepath.Join(t.TempDir(), "fork-args.txt")
	hFork, forkOp, err := drv.ForkFromHandoff(ctx, makeOpKey("op-fork-same"), spi.HandoffSpawnSpec{
		Spawn: helperSpawnSpec("claude-fork-same", map[string]string{"MOCK_CLAUDE_ARGS_FILE": forkArgsFile}),
		Handoff: &nervv1.HandoffSnapshot{
			HandoffId:     "ho-1",
			Harness:       "claude",
			SourceAgentId: "5a366d5a-2bc9-47d9-9b6c-8067e2d8b763",
		},
	})
	if err != nil || forkOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForkFromHandoff(同源) 失败: %+v err=%v", forkOp, err)
	}
	forkArgs, _ := os.ReadFile(forkArgsFile)
	if !strings.Contains(string(forkArgs), "--fork-session") || !strings.Contains(string(forkArgs), "--resume") {
		t.Fatalf("同源 ForkFromHandoff 应携带 --resume 与 --fork-session: %s", string(forkArgs))
	}
	_, _ = drv.Close(ctx, hFork, makeOpKey("op-close-fork1"), spi.CloseTerminateOwned)

	// 4. ForkFromHandoff（跨源 codex -> 起干净会话，不带 --fork-session）
	cleanArgsFile := filepath.Join(t.TempDir(), "clean-args.txt")
	hClean, cleanOp, err := drv.ForkFromHandoff(ctx, makeOpKey("op-fork-clean"), spi.HandoffSpawnSpec{
		Spawn: helperSpawnSpec("claude-fork-clean", map[string]string{"MOCK_CLAUDE_ARGS_FILE": cleanArgsFile}),
		Handoff: &nervv1.HandoffSnapshot{
			HandoffId:     "ho-2",
			Harness:       "codex",
			SourceAgentId: "codex-thread-99",
		},
	})
	if err != nil || cleanOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForkFromHandoff(跨源) 失败: %+v err=%v", cleanOp, err)
	}
	cleanArgs, _ := os.ReadFile(cleanArgsFile)
	if strings.Contains(string(cleanArgs), "--fork-session") || strings.Contains(string(cleanArgs), "--resume") {
		t.Fatalf("跨源 ForkFromHandoff 应起干净会话，不应带 --fork-session: %s", string(cleanArgs))
	}
	_, _ = drv.Close(ctx, hClean, makeOpKey("op-close-fork2"), spi.CloseTerminateOwned)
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

// TestClaudeDriver_DelayedSystemInitUpdatesNativeSessionID 端到端模拟真实 claude 2.1.x：
// 启动期先回复 control_response(initialize)，首回合才吐出真实 UUID system/init，
// 验证 NativeSessionID 与持久化 reattach 元数据均更新为真实 UUID。
func TestClaudeDriver_DelayedSystemInitUpdatesNativeSessionID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	realUUID := "f926ecf7-55ba-4c14-b3f4-4a892ae7b1ce"
	stateDir := t.TempDir()
	drv := claude.New(claude.WithStateRootDir(stateDir), claude.WithOwnerNode("owner-p13", "node-p13"))

	h, spawnOp, err := drv.Spawn(ctx, makeOpKey("op-delay-init-spawn"), helperSpawnSpec("claude-delay-init", map[string]string{
		"MOCK_CLAUDE_DELAY_INIT_SESSION_ID": realUUID,
	}))
	if err != nil || spawnOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: op=%+v err=%v", spawnOp, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, makeOpKey("op-delay-init-close"), spi.CloseTerminateOwned)
	})

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	if res, err := drv.SubmitTurn(ctx, h, makeOpKey("op-delay-init-t1"), makeFrame("d-delay-1", "hello")); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: res=%+v err=%v", res, err)
	}
	waitFact(t, stream, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	if got := drv.NativeSessionID("claude-delay-init"); got != realUUID {
		t.Fatalf("首回合 system/init 到达后 NativeSessionID 必须为真实 UUID %q，实际 %q", realUUID, got)
	}

	rawMeta, err := os.ReadFile(filepath.Join(stateDir, "reattach-claude-delay-init-1.json"))
	if err != nil {
		t.Fatalf("读取 reattach 元数据失败: %v", err)
	}
	if !strings.Contains(string(rawMeta), realUUID) {
		t.Fatalf("reattach 元数据未更新为真实 UUID %q，实际内容: %s", realUUID, string(rawMeta))
	}
}
