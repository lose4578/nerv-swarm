package pi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/pi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

func TestMain(m *testing.M) {
	if os.Getenv("NERV_MOCK_PI_HELPER") == "1" {
		runMockPiRPC(os.Args[1:])
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("pi 0.9.0")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type mockPiCmd struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	TurnID  string `json:"turn_id"`
	Message string `json:"message"`
}

func runMockPiRPC(args []string) {
	if recFile := os.Getenv("MOCK_PI_ARGS_FILE"); recFile != "" {
		raw, _ := json.Marshal(args)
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

	var activeTurnID string
	for {
		line, err := fr.NextFrame()
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		var cmd mockPiCmd
		if err := json.Unmarshal(line, &cmd); err != nil {
			continue
		}

		switch cmd.Type {
		case "prompt":
			send(map[string]any{
				"type":    "response",
				"id":      cmd.ID,
				"command": "prompt",
				"success": true,
				"turn_id": cmd.TurnID,
			})
			if cmd.Message == "WAIT_FOR_STEER" || cmd.Message == "WAIT_FOR_ABORT" {
				activeTurnID = cmd.TurnID
				continue
			}
			send(map[string]any{
				"type":        "agent_end",
				"turn_id":     cmd.TurnID,
				"stop_reason": "completed",
			})
		case "steer", "follow_up":
			if steerFile := os.Getenv("MOCK_PI_STEER_FILE"); steerFile != "" {
				raw, _ := json.Marshal(cmd)
				_ = os.WriteFile(steerFile, raw, 0o600)
			}
			send(map[string]any{
				"type":    "response",
				"id":      cmd.ID,
				"command": cmd.Type,
				"success": true,
				"turn_id": cmd.TurnID,
			})
			if activeTurnID != "" {
				tid := activeTurnID
				activeTurnID = ""
				send(map[string]any{
					"type":        "agent_end",
					"turn_id":     tid,
					"stop_reason": "completed",
				})
			}
		case "abort":
			send(map[string]any{
				"type":    "response",
				"id":      cmd.ID,
				"command": "abort",
				"success": true,
				"turn_id": cmd.TurnID,
			})
			if activeTurnID != "" {
				tid := activeTurnID
				activeTurnID = ""
				send(map[string]any{
					"type":    "agent_end",
					"turn_id": tid,
					"aborted": true,
				})
			}
		}
	}
}

func opKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-pi",
		TargetScope: "node-1/agent/pi-inst",
		OpId:        opID,
	}
}

func TestPi_ProbeHonesty(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx := context.Background()
	drv := pi.New()

	// 1. 未安装时诚实返回 UNVERIFIED，且 PermissionCallback 恒为 UNSUPPORTED
	evMissing, err := drv.Probe(ctx, spi.ProbeSpec{Binary: "nonexistent-pi-binary-xyz"})
	if err != nil || evMissing.GetVersion() != "not-installed" {
		t.Fatalf("未安装 Probe 应返回 not-installed: ev=%+v err=%v", evMissing, err)
	}
	missingCaps := mapCaps(evMissing)
	if missingCaps["Spawn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		missingCaps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		missingCaps["PermissionCallback"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		missingCaps["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("未安装 Pi 能力标定违背诚实原则: %+v", missingCaps)
	}

	// 2. 已安装（mode=rpc）时 Steer=VERIFIED，PermissionCallback 依然恒为 UNSUPPORTED
	evInstalled, err := drv.Probe(ctx, spi.ProbeSpec{Binary: exe, Mode: "rpc"})
	if err != nil {
		t.Fatalf("已安装 Probe 失败: %v", err)
	}
	instCaps := mapCaps(evInstalled)
	if instCaps["Spawn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED ||
		instCaps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED ||
		instCaps["PermissionCallback"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		instCaps["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("已安装 Pi RPC 能力标定不符: %+v", instCaps)
	}

	// 3. 模式 B（mode=bridge）诚实分列：禁 Spawn/SubmitTurn/Steer/CancelTurn/PermissionCallback
	evBridge, err := drv.Probe(ctx, spi.ProbeSpec{Binary: exe, Mode: "bridge", Bridge: "pi-ts-extension"})
	if err != nil {
		t.Fatalf("Bridge 模式 Probe 失败: %v", err)
	}
	bridgeCaps := mapCaps(evBridge)
	if bridgeCaps["Bridge"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED ||
		bridgeCaps["SubmitTurn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		bridgeCaps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		bridgeCaps["CancelTurn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		bridgeCaps["PermissionCallback"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("Pi Bridge 能力标定不符: %+v", bridgeCaps)
	}
}

func TestPi_BridgeGuestBoundariesAndUnsupportedOps(t *testing.T) {
	ctx := context.Background()
	drv := pi.New()

	// Adopt 诚实返回 AdoptUnsupported
	adoptRes, adoptOp, err := drv.Adopt(ctx, opKey("adopt-pi"), spi.Endpoint{Address: "http://127.0.0.1:9999"})
	if err != nil || adoptRes.Exclusivity != spi.AdoptUnsupported ||
		adoptOp.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		adoptOp.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Pi Adopt 必须返回 AdoptUnsupported + REJECTED(UNSUPPORTED_FEATURE): adopt=%+v op=%+v err=%v", adoptRes, adoptOp, err)
	}

	// ForwardPermissionReply 诚实返回 REJECTED(UNSUPPORTED_FEATURE)
	permRes, err := drv.ForwardPermissionReply(ctx, opKey("perm-pi"), &nervv1.RequestKey{}, spi.PermissionDecision{OptionID: "allow"})
	if err != nil || permRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		permRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Pi ForwardPermissionReply 必须返回 REJECTED(UNSUPPORTED_FEATURE): res=%+v err=%v", permRes, err)
	}

	// Bridge 上行握手返回 OWNERSHIP_MODE_BRIDGED
	bridgeKey := opKey("bridge-pi-1")
	h, res, err := drv.Bridge(ctx, bridgeKey, spi.BridgeHandshake{
		InstanceID:     "pi-guest-1",
		RunEpoch:       1,
		HostSessionID:  "host-tui-42",
		BridgeProtocol: "pi-ts-extension",
		UplinkEndpoint: "unix:///tmp/pi-ext.sock",
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		h.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		t.Fatalf("Pi Bridge 握手失败: h=%+v res=%+v err=%v", h, res, err)
	}

	// Lookup 不依赖存活 Handle
	looked, err := drv.Lookup(ctx, bridgeKey)
	if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Lookup(bridgeKey) 失败: res=%+v err=%v", looked, err)
	}

	// Bridged 客座严禁 SubmitTurn / Steer / CancelTurn
	frame := &nervv1.DeliveryFrame{DeliveryId: "dlv-b1", Payload: []byte("hi")}
	for name, fn := range map[string]func() (*nervv1.OpResult, error){
		"SubmitTurn": func() (*nervv1.OpResult, error) { return drv.SubmitTurn(ctx, h, opKey("b-submit"), frame) },
		"Steer":      func() (*nervv1.OpResult, error) { return drv.Steer(ctx, h, opKey("b-steer"), spi.SteerPayload{TurnID: "t1", Frame: frame}) },
		"CancelTurn": func() (*nervv1.OpResult, error) { return drv.CancelTurn(ctx, h, opKey("b-cancel"), "t1") },
	} {
		opRes, opErr := fn()
		if opErr != nil || opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			opRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
			t.Fatalf("Bridged 句柄调用 %s 必须返回 REJECTED(UNSUPPORTED_FEATURE): res=%+v err=%v", name, opRes, opErr)
		}
	}

	// Bridged 客座 Quiesce 固定为 UNOBSERVABLE
	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE {
		t.Fatalf("Bridged 句柄 Quiesce 必须返回 UNOBSERVABLE: q=%v err=%v", q, err)
	}

	// Bridged 客座严禁 CloseTerminateOwned，仅允许 CloseDetach
	killRes, err := drv.Close(ctx, h, opKey("b-kill"), spi.CloseTerminateOwned)
	if err != nil || killRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		killRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Bridged 句柄严禁 CloseTerminateOwned: res=%+v err=%v", killRes, err)
	}

	detachRes, err := drv.Close(ctx, h, opKey("b-detach"), spi.CloseDetach)
	if err != nil || detachRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Bridged 句柄 CloseDetach 失败: res=%+v err=%v", detachRes, err)
	}
}

func TestPi_RPC_NativeSteerAndAbort(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	argsFile := filepath.Join(t.TempDir(), "pi-args.json")
	steerFile := filepath.Join(t.TempDir(), "pi-steer.json")

	drv := pi.New(
		pi.WithDefaultBinary(exe),
		pi.WithStateRootDir(t.TempDir()),
	)
	h, res, err := drv.Spawn(ctx, opKey("spawn-pi-rpc"), spi.SpawnSpec{
		InstanceID: "pi-rpc-1",
		RunEpoch:   1,
		WorkDir:    t.TempDir(),
		ExtraEnv: map[string]string{
			"NERV_MOCK_PI_HELPER": "1",
			"MOCK_PI_ARGS_FILE":   argsFile,
			"MOCK_PI_STEER_FILE":  steerFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn pi --mode rpc 失败: res=%+v err=%v", res, err)
	}
	t.Cleanup(func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-pi-rpc"), spi.CloseTerminateOwned)
	})

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 1. 开启待转向回合，随后调用原生 Steer（确保子进程已启动并完成首轮交互）
	turnRes, err := drv.SubmitTurn(ctx, h, opKey("turn-steer"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-steer-1",
		Payload:    []byte("WAIT_FOR_STEER"),
	})
	if err != nil || turnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: res=%+v err=%v", turnRes, err)
	}
	turnID := spi.TurnID(turnRes.GetReceipt().GetEffectEvidence().GetEffectRef())

	steerRes, err := drv.Steer(ctx, h, opKey("op-steer-1"), spi.SteerPayload{
		TurnID: turnID,
		Frame: &nervv1.DeliveryFrame{
			DeliveryId:  "dlv-steer-msg",
			ContentKind: "steer",
			Payload:     []byte("改用方案 B 实现"),
		},
	})
	if err != nil || steerRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Pi 原生 Steer 失败: res=%+v err=%v", steerRes, err)
	}

	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 2. 验证拉起参数包含 --mode rpc 且 mock pi 收到预期 steer 载荷
	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("读取 pi 参数失败: %v", err)
	}
	var gotArgs []string
	_ = json.Unmarshal(rawArgs, &gotArgs)
	if !slices.Equal(gotArgs, []string{"--mode", "rpc"}) {
		t.Fatalf("pi RPC 默认启动参数应为 [--mode rpc]，实际: %v", gotArgs)
	}

	rawSteer, err := os.ReadFile(steerFile)
	if err != nil || !strings.Contains(string(rawSteer), "改用方案 B 实现") {
		t.Fatalf("mock pi 未收到预期 steer 载荷: raw=%q err=%v", string(rawSteer), err)
	}

	// 3. 验证 CancelTurn 发送 abort 并以 ABORTED 收口
	turn2, err := drv.SubmitTurn(ctx, h, opKey("turn-abort"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-abort-1",
		Payload:    []byte("WAIT_FOR_ABORT"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(WAIT_FOR_ABORT) 失败: %v", err)
	}
	cancelRes, err := drv.CancelTurn(ctx, h, opKey("op-abort-1"), spi.TurnID(turn2.GetReceipt().GetEffectEvidence().GetEffectRef()))
	if err != nil || cancelRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Pi CancelTurn 失败: res=%+v err=%v", cancelRes, err)
	}
	waitTurnClosed(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)
}

func TestPi_ComplianceSuite(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}

	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := pi.New(
			pi.WithDefaultBinary(exe),
			pi.WithStateRootDir(t.TempDir()),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: exe,
				Mode:   "rpc",
			},
			SpawnSpec: spi.SpawnSpec{
				InstanceID: "pi-comp-1",
				RunEpoch:   1,
				WorkDir:    t.TempDir(),
				ExtraEnv:   map[string]string{"NERV_MOCK_PI_HELPER": "1"},
			},
			SupportsSteer:      true,
			SupportsPermission: false,
		}
	})
}

func mapCaps(ev *nervv1.CapabilityEvidence) map[string]nervv1.CapabilityStatus {
	out := make(map[string]nervv1.CapabilityStatus)
	for _, e := range ev.GetEntries() {
		out[e.GetCapability()] = e.GetStatus()
	}
	return out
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
