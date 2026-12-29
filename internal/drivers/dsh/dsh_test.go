package dsh_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/dsh"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

func TestMain(m *testing.M) {
	if os.Getenv("NERV_MOCK_DSH_HELPER") == "1" {
		runMockDSHACP(os.Args[1:])
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("dsh 0.4.0")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type mockRPCMsg struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func runMockDSHACP(args []string) {
	if recFile := os.Getenv("MOCK_DSH_ARGS_FILE"); recFile != "" {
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
		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "dsh-acp", "version": "0.4.0"},
				},
			})
		case "session/new":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"sessionId": "dsh-sess-1"},
			})
		case "session/prompt":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"stopReason": "end_turn"},
			})
		case "session/cancel":
			// 接受非阻塞取消通知
		}
	}
}

func opKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-dsh",
		TargetScope: "node-1/agent/dsh-inst",
		OpId:        opID,
	}
}

func TestDSH_ProbeHonesty(t *testing.T) {
	ctx := context.Background()
	drv := dsh.New()

	// 未安装 dsh 二进制时诚实返回 UNVERIFIED，Adopt/Steer 标 UNSUPPORTED
	evMissing, err := drv.Probe(ctx, spi.ProbeSpec{Binary: "nonexistent-dsh-binary-xyz"})
	if err != nil || evMissing.GetVersion() != "not-installed" {
		t.Fatalf("未安装 dsh Probe 应返回 not-installed: ev=%+v err=%v", evMissing, err)
	}
	caps := mapCaps(evMissing)
	if caps["Spawn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		caps["SubmitTurn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		caps["PermissionCallback"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		caps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		caps["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("未安装 dsh 能力标定不符: %+v", caps)
	}

	// Cordis Bridge 形态诚实分列
	evBridge, err := drv.Probe(ctx, spi.ProbeSpec{Binary: "nonexistent-dsh-binary-xyz", Mode: "bridge", Bridge: "cordis"})
	if err != nil {
		t.Fatalf("Cordis Bridge Probe 失败: %v", err)
	}
	bridgeCaps := mapCaps(evBridge)
	if bridgeCaps["Bridge"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		bridgeCaps["SubmitTurn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		bridgeCaps["CancelTurn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		bridgeCaps["Quiesce"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("dsh Cordis Bridge 能力标定不符: %+v", bridgeCaps)
	}
}

func TestDSH_CordisBridgeGuestConstraints(t *testing.T) {
	ctx := context.Background()
	drv := dsh.New()

	bridgeKey := opKey("bridge-cordis-1")
	h, res, err := drv.Bridge(ctx, bridgeKey, spi.BridgeHandshake{
		InstanceID:     "dsh-cordis-1",
		RunEpoch:       1,
		HostSessionID:  "cordis-sess-7",
		BridgeProtocol: "cordis-plugin",
		UplinkEndpoint: "unix:///tmp/dsh-cordis.sock",
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		h.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		t.Fatalf("Cordis Bridge 握手失败: h=%+v res=%+v err=%v", h, res, err)
	}

	// Lookup 可跨 Handle 查到 Bridge 账目
	looked, err := drv.Lookup(ctx, bridgeKey)
	if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Lookup(bridgeKey) 失败: res=%+v err=%v", looked, err)
	}

	// 客座句柄严禁 SubmitTurn / Steer / CancelTurn / ForwardPermissionReply
	frame := &nervv1.DeliveryFrame{DeliveryId: "dlv-c1", Payload: []byte("hello")}
	for name, fn := range map[string]func() (*nervv1.OpResult, error){
		"SubmitTurn": func() (*nervv1.OpResult, error) { return drv.SubmitTurn(ctx, h, opKey("c-submit"), frame) },
		"Steer":      func() (*nervv1.OpResult, error) { return drv.Steer(ctx, h, opKey("c-steer"), spi.SteerPayload{TurnID: "t1", Frame: frame}) },
		"CancelTurn": func() (*nervv1.OpResult, error) { return drv.CancelTurn(ctx, h, opKey("c-cancel"), "t1") },
		"ForwardPermissionReply": func() (*nervv1.OpResult, error) {
			return drv.ForwardPermissionReply(ctx, opKey("c-perm"), &nervv1.RequestKey{
				OwnerId:           "owner-1",
				NodeId:            "node-1",
				InstanceId:        h.InstanceID,
				RunEpoch:          1,
				ConnEpoch:         1,
				NativeRequestId:   "req-1",
				RequestGeneration: 1,
				RequestDigest:     bytes.Repeat([]byte{0x01}, 32),
				OptionsDigest:     bytes.Repeat([]byte{0x02}, 32),
				CardRev:           1,
			}, spi.PermissionDecision{OptionID: "allow"})
		},
	} {
		opRes, opErr := fn()
		if opErr != nil || opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			opRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
			t.Fatalf("Cordis Bridged 调用 %s 必须返回 REJECTED(UNSUPPORTED_FEATURE): res=%+v err=%v", name, opRes, opErr)
		}
	}

	// 客座句柄 Quiesce 必须返回 UNOBSERVABLE
	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE {
		t.Fatalf("Cordis Bridged Quiesce 必须返回 UNOBSERVABLE: q=%v err=%v", q, err)
	}

	// 客座句柄严禁 CloseTerminateOwned，仅允许 CloseDetach
	killRes, err := drv.Close(ctx, h, opKey("c-kill"), spi.CloseTerminateOwned)
	if err != nil || killRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		killRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Cordis Bridged 严禁 CloseTerminateOwned: res=%+v err=%v", killRes, err)
	}

	detachRes, err := drv.Close(ctx, h, opKey("c-detach"), spi.CloseDetach)
	if err != nil || detachRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Cordis Bridged CloseDetach 失败: res=%+v err=%v", detachRes, err)
	}
}

func TestDSH_DefaultProfileACPArgs(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	argsFile := filepath.Join(t.TempDir(), "dsh-args.json")
	drv := dsh.New(
		dsh.WithDefaultBinary(exe),
		dsh.WithStateRootDir(t.TempDir()),
	)
	h, res, err := drv.Spawn(ctx, opKey("spawn-dsh-args"), spi.SpawnSpec{
		InstanceID: "dsh-args-1",
		RunEpoch:   1,
		WorkDir:    t.TempDir(),
		ExtraEnv: map[string]string{
			"NERV_MOCK_DSH_HELPER": "1",
			"MOCK_DSH_ARGS_FILE":   argsFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-dsh-args"), spi.CloseTerminateOwned)
	}()

	raw, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("读取 dsh 参数记录失败: %v", err)
	}
	var gotArgs []string
	_ = json.Unmarshal(raw, &gotArgs)
	if !slices.Equal(gotArgs, []string{"--profile", "acp"}) {
		t.Fatalf("dsh 默认启动参数应为 [--profile acp]，实际: %v", gotArgs)
	}
}

func TestDSH_ComplianceSuite(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}

	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := dsh.New(
			dsh.WithDefaultBinary(exe),
			dsh.WithStateRootDir(t.TempDir()),
			dsh.WithOwnerID("owner-alice"),
			dsh.WithNodeID("node-1"),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: exe,
				Mode:   "acp",
			},
			SpawnSpec: spi.SpawnSpec{
				InstanceID: "dsh-comp-1",
				RunEpoch:   1,
				WorkDir:    t.TempDir(),
				ExtraEnv:   map[string]string{"NERV_MOCK_DSH_HELPER": "1"},
			},
			SupportsSteer:      false,
			SupportsPermission: true,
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
