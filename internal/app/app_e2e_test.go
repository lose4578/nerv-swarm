package app_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/testkit/harness"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const envAppE2ESDKWorker = "NERV_APP_E2E_SDK_WORKER"

func TestMain(m *testing.M) {
	// 当被真实 sdk.Driver 经 nerv-holder 以受管子进程方式拉起时，运行真实 SDK Worker 循环。
	if os.Getenv(envAppE2ESDKWorker) == "1" {
		if err := sdk.RunWorkerProcess(context.Background(), sdk.DefaultReferenceHandler()); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取工作目录失败: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func realSDKWorkerSpawnSpec(t *testing.T, id, mcpURL string) spi.SpawnSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("定位当前测试二进制失败: %v", err)
	}
	return spi.SpawnSpec{
		InstanceID:     id,
		RunEpoch:       1,
		Binary:         exe,
		Mode:           "sdk-stdio",
		McpEndpointURL: mcpURL,
		ExtraEnv:       map[string]string{envAppE2ESDKWorker: "1"},
	}
}

func TestHubMountsZeroRuntimeAndServesWebConsoleAndTCB(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	webDist := filepath.Join(repoRoot(t), "clients", "web-console", "dist")
	tcbSrc := filepath.Join(webDist, "tcb")
	// NEW-P1-01：将 TCB 产物拷贝至与 WebDistDir 完全物理分离的独立目录，严禁父子重叠。
	tcbDist := t.TempDir()
	if err := os.CopyFS(tcbDist, os.DirFS(tcbSrc)); err != nil {
		// 若静态前端尚未构建则跳过 TCB 拷贝校验
		tcbDist = filepath.Join(t.TempDir(), "isolated-tcb")
	}
	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-test",
		AuthorityName:  "Test Hub",
		NodeID:         "hub-test-node",
		OwnerID:        "owner_alice",
		WebDistDir:     webDist,
		TCBDistDir:     tcbDist,
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	resp, err := http.Get(hub.ListenURL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("Hub /healthz 异常: resp=%+v err=%v", resp, err)
	}
	resp.Body.Close()

	// 校验物理隔离的 TCBDistDir 托管 /tcb/confirm 与 /tcb/assets/tcb.js（NEW-P1-01）
	if _, err := os.Stat(filepath.Join(tcbDist, "confirm", "index.html")); err == nil {
		tcbResp, err := http.Get(hub.ListenURL + "/tcb/confirm")
		if err != nil {
			t.Fatalf("请求 Hub /tcb/confirm 失败: %v", err)
		}
		bodyBytes, _ := io.ReadAll(tcbResp.Body)
		tcbResp.Body.Close()
		if tcbResp.Header.Get("Content-Security-Policy") != gwserver.TCBStrictCSP {
			t.Fatalf("TCB CSP 不符: %q", tcbResp.Header.Get("Content-Security-Policy"))
		}
		if !strings.Contains(string(bodyBytes), "/tcb/assets/tcb.js") || strings.Contains(string(bodyBytes), "app.js") {
			t.Fatalf("TCB 路由返回内容异常: %s", string(bodyBytes))
		}

		jsResp, err := http.Get(hub.ListenURL + "/tcb/assets/tcb.js")
		if err != nil || jsResp.StatusCode != http.StatusOK {
			t.Fatalf("请求 /tcb/assets/tcb.js 失败: resp=%+v err=%v", jsResp, err)
		}
		jsResp.Body.Close()
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	swarmCli := nervv1connect.NewSwarmServiceClient(httpClient, hub.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(httpClient, hub.ListenURL)

	swResp, err := swarmCli.StartSwarm(ctx, connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-test", SubjectId: "owner_alice", TargetScope: "hub-test/swarm", OpId: "op-sw-1"},
		InitialBriefTitle: "Hub Smoke",
	}))
	if err != nil {
		t.Fatalf("Hub StartSwarm 失败: %v", err)
	}
	scopeRef, err := spi.FormatScopeRef(swResp.Msg.GetSwarm().GetHomeStream())
	if err != nil {
		t.Fatalf("格式化 Swarm scope_ref 失败: %v", err)
	}
	stableScope, err := spi.StableScopeFromURI(scopeRef)
	if err != nil {
		t.Fatalf("构造稳定 target_scope 失败: %v", err)
	}
	postResp, err := collabCli.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: "hub-test", SubjectId: "owner_alice", TargetScope: stableScope, OpId: "op-msg-1"},
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "hello hub jetstream",
	}))
	if err != nil || postResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub PostMessage 失败: resp=%+v err=%v", postResp, err)
	}
	readResp, err := collabCli.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef:    scopeRef,
		MinEventRef: postResp.Msg.GetResult().GetReceipt().GetEventRef(),
		Limit:       10,
	}))
	if err != nil || len(readResp.Msg.GetMessages()) != 1 || readResp.Msg.GetMessages()[0].GetBody() != "hello hub jetstream" {
		t.Fatalf("Hub ReadMessages 失败: resp=%+v err=%v", readResp, err)
	}

	// P1-14：Protobuf 请求体 required_features[] 透传进 ComputeIntentDigest
	featConflictReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-test", SubjectId: "owner_alice", TargetScope: stableScope, OpId: "op-msg-1"},
		ScopeRef:         scopeRef,
		Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:             "hello hub jetstream",
		RequiredFeatures: []string{"event_ref_barriers"},
	})
	featResp, err := collabCli.PostMessage(ctx, featConflictReq)
	if err == nil && featResp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P1-14 失败：请求体 required_features 必须改变 intent_digest 并触发 IDEMPOTENCY_CONFLICT，实际: %+v", featResp.Msg.GetResult())
	}
	_, err = collabCli.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-test", SubjectId: "owner_alice", TargetScope: stableScope, OpId: "op-msg-unknown-feat"},
		ScopeRef:         scopeRef,
		Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:             "unknown feature test",
		RequiredFeatures: []string{"future_unimplemented_feature_v99"},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("P1-14 失败：未知 required_features 必须返回 CodeUnimplemented，实际: %v", err)
	}
}

// TestHubRestartIdempotencyRecoverStream 验证 NEW-P0-03：
// Hub 同 DataDir 重启后自动 RecoverStream 重建 opLedger，同 OpKey 重放严格返回原 #1 绝不重复落盘 #2！
func TestHubRestartIdempotencyRecoverStream(t *testing.T) {
	ctx := context.Background()
	hubDir := t.TempDir()
	cfg := app.CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-restart",
		AuthorityName:  "Restart Hub",
		NodeID:         "hub-restart-node",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
	}

	hub1, err := app.StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("首次启动 Hub 失败: %v", err)
	}

	scopeRef := "board://hub-restart/sw-idem/1"
	stableScope, _ := spi.StableScopeFromURI(scopeRef)
	opKey := &nervv1.OpKey{Issuer: "hub-restart", SubjectId: "owner_alice", TargetScope: stableScope, OpId: "op-survive-restart-1"}
	cli1 := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 5 * time.Second}, hub1.ListenURL)
	p1, err := cli1.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey: opKey, ScopeRef: scopeRef, Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "commit-before-restart",
	}))
	if err != nil || p1.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("重启前发帖失败: resp=%+v err=%v", p1, err)
	}
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 Hub 失败: %v", err)
	}

	// 以相同 DataDir 重启 Hub，必须自动 RecoverStream 重建 opLedger！
	hub2, err := app.StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("同目录重启 Hub 失败: %v", err)
	}
	defer hub2.Close(ctx)

	cli2 := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 5 * time.Second}, hub2.ListenURL)
	// 1) 同 OpKey 同正文重放：必须返回 seq=#1，严禁落盘重复 #2！
	p2, err := cli2.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey: opKey, ScopeRef: scopeRef, Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "commit-before-restart",
	}))
	if err != nil || p2.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("NEW-P0-03 违例：重启后同 OpKey 同正文重放必须幂等返回 seq=1，实际: resp=%+v err=%v", p2, err)
	}

	// 2) 同 OpKey 异正文：必须返回 IDEMPOTENCY_CONFLICT！
	pConflict, err := cli2.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey: opKey, ScopeRef: scopeRef, Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "tampered-after-restart",
	}))
	if err == nil && pConflict.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("NEW-P0-03 违例：重启后同 OpKey 异正文必须报 IDEMPOTENCY_CONFLICT，实际: %+v", pConflict.Msg.GetResult())
	}

	// 3) 流内总数必须严格为 1 条
	readResp, err := cli2.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{ScopeRef: scopeRef, Limit: 20}))
	if err != nil || len(readResp.Msg.GetMessages()) != 1 {
		t.Fatalf("NEW-P0-03 违例：重启重放后流内消息数必须严格为 1，实际 len=%d err=%v", len(readResp.Msg.GetMessages()), err)
	}
}

// TestDualProcessHubEmergencyStopByAgentAndCancelTurnRouting 验证 NEW-P0-01：
// 1. Hub 仅指定 AgentId（不传 NodeId）调用 EmergencyStop，真实远端 Node 必收并持久化 stop_epoch >= 1；
// 2. Hub 调用 CancelTurn 绝不在内存中伪造 ACCEPTED（未知 Agent 报 NOT_FOUND，已知节点真实跨进程路由至 Node 执行）。
func TestDualProcessHubEmergencyStopByAgentAndCancelTurnRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-p01",
		AuthorityName:  "P01 Hub",
		NodeID:         "hub-p01-node",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	nodeDir := t.TempDir()
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", sdk.New(sdk.WithStateRootDir(filepath.Join(nodeDir, "sdk")), sdk.WithOwnerNode("owner-alice", "node-worker-p01")))
	node, err := app.StartNode(ctx, app.CommonFlags{
		DataDir:        nodeDir,
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		HubNATSURL:     hub.LeafURL,
		AuthorityID:    "hub-p01",
		NodeID:         "node-worker-p01",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}, reg)
	if err != nil {
		t.Fatalf("启动 Node 失败: %v", err)
	}
	defer node.Close(context.Background())

	// 在 Node 启动一个真实 SDK Worker 并向 Hub 汇报 NodeBeacon
	hubMesh := nervv1connect.NewMeshServiceClient(&http.Client{Timeout: 5 * time.Second}, hub.ListenURL)
	hubSwarm := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 5 * time.Second}, hub.ListenURL)

	// 1) 未注册任何 Agent/Node 时，Hub CancelTurn 绝不可伪造 ACCEPTED！
	_, err = hubSwarm.CancelTurn(ctx, connect.NewRequest(&nervv1.CancelTurnRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-p01", SubjectId: "owner-alice", TargetScope: "hub-p01/agent/ghost", OpId: "op-cancel-ghost"},
		AgentId: "ghost-agent",
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("NEW-P0-01 违例：未知 Agent 的 Hub CancelTurn 必须返回 NotFound，严禁内存伪造 ACCEPTED！实际: %v", err)
	}

	// 注册节点并启动真实受管 SDK Worker
	_, err = hubMesh.ReportNodeBeacon(ctx, connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-p01", SubjectId: "node-worker-p01", TargetScope: "hub-p01/mesh", OpId: "op-bc-1"},
		Beacon: &nervv1.NodeBeacon{NodeId: "node-worker-p01", Hostname: "worker-p01"},
	}))
	if err != nil {
		t.Fatalf("ReportNodeBeacon 失败: %v", err)
	}

	_, _, err = node.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-p01", SubjectId: "owner-alice", TargetScope: "hub-p01/swarm/sw-p01", OpId: "op-start-p01",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "ag-p01", SwarmId: "sw-p01", Name: "ag-p01", Role: "worker", Harness: "sdk",
			OwnerId: "owner-alice", NodeId: "node-worker-p01", InstanceId: "inst-ag-p01", RunEpoch: 1,
			Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			McpRole: nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER, PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec: realSDKWorkerSpawnSpec(t, "inst-ag-p01", node.MCPURL+"/mcp/v1/worker"),
	})
	if err != nil {
		t.Fatalf("Node StartAgent 失败: %v", err)
	}
	// 投递 wait_steer 让真实子进程进入 WORKING(turn_open=true)
	_ = node.Runtime.Runner.EnqueueEvent(ctx, "ag-p01", &nervv1.DeliveryFrame{
		FrameVersion: "v1", AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From: "coord", OwnerId: "owner-alice", Trust: "same_owner_open", Payload: []byte("wait_steer"),
	})
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if exp, err := node.Runtime.Runner.Explain(ctx, "ag-p01"); err == nil && exp.GetTurnOpen() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 等 LeafNode 兴趣传播
	time.Sleep(150 * time.Millisecond)

	// 2) 通过 Hub 调用 CancelTurn -> 跨 LeafNode 路由到 Node 执行真实中断！
	cancelResp, err := hubSwarm.CancelTurn(ctx, connect.NewRequest(&nervv1.CancelTurnRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-p01", SubjectId: "owner-alice", TargetScope: "hub-p01/agent/ag-p01", OpId: "op-cancel-real"},
		AgentId: "ag-p01",
		Reason:  "hub cross-process cancel",
	}))
	if err != nil || cancelResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-01：Hub 跨进程 CancelTurn 失败: resp=%+v err=%v", cancelResp, err)
	}

	// 3) 通过 Hub 仅传 AgentId（不传 NodeId！）调用 EmergencyStop -> Node 经广播主题严格仅实收 1 次并落盘 stop_epoch == 1！
	_, err = hubSwarm.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-p01", SubjectId: "owner-alice", TargetScope: "hub-p01/stop", OpId: "op-stop-agent-only"},
		AgentId: "ag-p01",
		Reason:  "agent-only stop via hub",
	}))
	if err != nil {
		t.Fatalf("Hub EmergencyStop(agent-only) 失败: %v", err)
	}
	stopObserved := false
	stopDL := time.Now().Add(5 * time.Second)
	for time.Now().Before(stopDL) {
		if st, ok, err := node.LocalDB.GetStopState(ctx, "agent:ag-p01"); err == nil && ok && st.StopEpoch >= 1 {
			stopObserved = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !stopObserved {
		t.Fatal("NEW-P0-01 违例：Hub 仅指 AgentId 发起 EmergencyStop，远端 Node 未收到并持久化 stop_epoch！")
	}
	time.Sleep(150 * time.Millisecond)
	if st, ok, err := node.LocalDB.GetStopState(ctx, "agent:ag-p01"); err != nil || !ok || st.StopEpoch != 1 {
		t.Fatalf("NEW-P0-01 违例：单次 Hub STOP 后 Node stop_epoch 必须严格等于 1（严禁定向+广播双重推进至 2），实际: st=%+v ok=%v err=%v", st, ok, err)
	}
}

// skeletonAppEnv 使用 100% 真实受管子进程驱动（internal/drivers/sdk + 真实 nerv-holder）+ 真实 MCP 端点 +
// 真实 StreamService.TailScope 投递 + 真实 TurnOpened 观测适配 testkit/harness.SkeletonEnv（NEW-P1-02）。
type skeletonAppEnv struct {
	t           *testing.T
	mode        harness.ClusterMode
	authorityID string
	nodeID      string
	ownerID     string
	scopeRef    string
	workerID    string

	hubURL     string
	hubProc    *harness.ManagedProcess
	hubLeafURL string
	hubNATSURL string

	nodeCfg      app.CommonFlags
	nodeInst     *app.NodeInstance
	nodeSwarmCli nervv1connect.SwarmServiceClient

	collabCli nervv1connect.CollabServiceClient
	inboxCli  nervv1connect.InboxServiceClient
	diagCli   nervv1connect.DiagnosticServiceClient
	swarmCli  nervv1connect.SwarmServiceClient
	obsDriver *observingSDKDriver

	mu            sync.Mutex
	lastWait      uint64
	preParkTurnID string
	instanceID    string
	runEpoch      uint64
	droppedOpKey  *nervv1.OpKey
}

type observingSDKDriver struct {
	spi.HarnessDriver
	mu        sync.RWMutex
	lastFrame *nervv1.DeliveryFrame
}

func (d *observingSDKDriver) SubmitTurn(ctx context.Context, handle spi.Handle, opKey *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame != nil {
		d.mu.Lock()
		d.lastFrame = proto.Clone(frame).(*nervv1.DeliveryFrame)
		d.mu.Unlock()
	}
	return d.HarnessDriver.SubmitTurn(ctx, handle, opKey, frame)
}

func (d *observingSDKDriver) LastDeliveredFrame() *nervv1.DeliveryFrame {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.lastFrame == nil {
		return nil
	}
	return proto.Clone(d.lastFrame).(*nervv1.DeliveryFrame)
}

func newStandaloneSkeletonEnv(t *testing.T) harness.SkeletonEnv {
	t.Helper()
	return newSkeletonEnv(t, harness.ModeStandalone, "")
}

func newDualProcessSkeletonEnv(t *testing.T, nervdBin string) harness.SkeletonEnv {
	t.Helper()
	return newSkeletonEnv(t, harness.ModeDualProcess, nervdBin)
}

func newSkeletonEnv(t *testing.T, mode harness.ClusterMode, nervdBin string) *skeletonAppEnv {
	t.Helper()
	ctx := context.Background()

	authorityID := "hub-e2e"
	nodeID := "node-e2e"
	ownerID := "owner-alice"
	workerID := "worker-1"
	scopeRef := fmt.Sprintf("board://%s/swarm-e2e/1", authorityID)

	env := &skeletonAppEnv{
		t:           t,
		mode:        mode,
		authorityID: authorityID,
		nodeID:      nodeID,
		ownerID:     ownerID,
		scopeRef:    scopeRef,
		workerID:    workerID,
	}

	if mode == harness.ModeDualProcess {
		hubAddr := harness.ReserveLoopbackPort(t)
		natsAddr := harness.ReserveLoopbackPort(t)
		leafAddr := harness.ReserveLoopbackPort(t)
		hubData := t.TempDir()
		seqUser := "nerv_sequencer"
		seqPass := "dual-e2e-pass"

		proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
			Name:   "nervd-hub-e2e",
			Binary: nervdBin,
			Args: []string{
				"hub",
				"--data-dir", hubData,
				"--listen", hubAddr,
				"--nats-listen", natsAddr,
				"--leaf-listen", leafAddr,
				"--nats-user", seqUser,
				"--nats-pass", seqPass,
				"--authority-id", authorityID,
				"--authority-name", "Dual E2E Hub",
				"--node-id", "hub-proc",
				"--owner-id", ownerID,
				"--local-trust-only",
			},
			ReadyAddr:  hubAddr,
			ReadyDelay: 10 * time.Second,
		})
		waitCtx, waitCancel := context.WithTimeout(ctx, 8*time.Second)
		defer waitCancel()
		if err := harness.WaitTCPReady(waitCtx, leafAddr); err != nil {
			t.Fatalf("等待 Hub LeafNode 就绪失败: %v\nstderr=%s", err, proc.Stderr())
		}

		env.hubProc = proc
		env.hubURL = "http://" + hubAddr
		env.hubLeafURL = fmt.Sprintf("nats-leaf://%s:%s@%s", seqUser, seqPass, leafAddr)
		env.hubNATSURL = fmt.Sprintf("nats://%s:%s@%s", seqUser, seqPass, natsAddr)
	}

	env.nodeCfg = app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		HubNATSURL:     env.hubLeafURL,
		AuthorityID:    authorityID,
		AuthorityName:  "E2E Authority",
		NodeID:         nodeID,
		OwnerID:        ownerID,
		LocalTrustOnly: true,
	}

	env.startNodeAndRealSDKWorker(t)
	t.Cleanup(func() {
		if env.nodeInst != nil {
			_, _ = env.nodeInst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
				Issuer: env.authorityID, SubjectId: env.ownerID, TargetScope: "hub-e2e/swarm/swarm-e2e", OpId: "cleanup-kill-" + fmt.Sprintf("%d", time.Now().UnixNano()),
			}, env.workerID, spi.CloseTerminateOwned)
			_ = env.nodeInst.Close(context.Background())
		}
	})

	if mode == harness.ModeStandalone {
		env.hubURL = env.nodeInst.ListenURL
	}

	httpCli := &http.Client{Timeout: 8 * time.Second}
	env.collabCli = nervv1connect.NewCollabServiceClient(httpCli, env.hubURL)
	env.inboxCli = nervv1connect.NewInboxServiceClient(httpCli, env.hubURL)
	env.diagCli = nervv1connect.NewDiagnosticServiceClient(httpCli, env.hubURL)
	env.swarmCli = nervv1connect.NewSwarmServiceClient(httpCli, env.hubURL)

	return env
}

func (e *skeletonAppEnv) startNodeAndRealSDKWorker(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	// 100% 使用真实 sdk.Driver + 真实 nerv-holder 子进程（零 FakeDriver！仅套只读观察器捕获真实入参 Frame）
	realSDK := sdk.New(
		sdk.WithStateRootDir(filepath.Join(e.nodeCfg.DataDir, "sdk")),
		sdk.WithOwnerNode(e.ownerID, e.nodeID),
		sdk.WithNativeSteer(true),
	)
	obs := &observingSDKDriver{HarnessDriver: realSDK}
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", obs); err != nil {
		t.Fatalf("注册真实 sdk.Driver 失败: %v", err)
	}
	e.mu.Lock()
	e.obsDriver = obs
	e.mu.Unlock()

	var inst *app.NodeInstance
	var err error
	if e.mode == harness.ModeStandalone {
		inst, err = app.StartStandalone(ctx, e.nodeCfg, reg)
	} else {
		inst, err = app.StartNode(ctx, e.nodeCfg, reg)
	}
	if err != nil {
		t.Fatalf("启动 %s 实例失败: %v", e.mode, err)
	}

	// 验证真实 MCP 静态端点池已就绪（/mcp/v1/worker）
	mcpResp, err := http.Post(inst.MCPURL+"/mcp/v1/worker", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if err != nil || mcpResp.StatusCode != http.StatusOK {
		t.Fatalf("真实 MCP /mcp/v1/worker 端点未就绪: resp=%+v err=%v", mcpResp, err)
	}
	mcpResp.Body.Close()

	agent := &nervv1.Agent{
		AgentId:    e.workerID,
		SwarmId:    "swarm-e2e",
		Name:       e.workerID,
		Role:       "worker",
		Harness:    "sdk",
		OwnerId:    e.ownerID,
		NodeId:     e.nodeID,
		InstanceId: "inst-" + e.workerID,
		RunEpoch:   1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		McpRole:    nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER,
		PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
	}
	stableScope, _ := spi.StableScopeFromURI(e.scopeRef)
	ag, _, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer:      e.authorityID,
		SubjectId:   e.ownerID,
		TargetScope: stableScope,
		OpId:        "start-worker-" + fmt.Sprintf("%d", time.Now().UnixNano()),
	}, spi.AgentStartSpec{
		Agent:      agent,
		McpBaseURL: inst.MCPURL + "/mcp/v1/worker",
		SpawnSpec:  realSDKWorkerSpawnSpec(t, agent.InstanceId, inst.MCPURL+"/mcp/v1/worker"),
	})
	if err != nil {
		code := spi.ErrorCodeOf(err)
		if code != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE && code != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
			t.Fatalf("真实 SDK StartAgent 失败: %v", err)
		}
	}

	e.mu.Lock()
	e.nodeInst = inst
	e.nodeSwarmCli = nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 8 * time.Second}, inst.ListenURL)
	if ag != nil {
		e.instanceID = ag.GetInstanceId()
		e.runEpoch = ag.GetRunEpoch()
	}
	e.mu.Unlock()
}

func (e *skeletonAppEnv) SwarmScopeRef() string { return e.scopeRef }
func (e *skeletonAppEnv) WorkerAgentID() string { return e.workerID }

func (e *skeletonAppEnv) PostMessage(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error) {
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.collabCli.PostMessage(ctx, cReq)
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (e *skeletonAppEnv) ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	resp, err := e.collabCli.ReadMessages(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (e *skeletonAppEnv) ParkWorker(ctx context.Context, req spi.ParkRequest) (spi.ParkResult, error) {
	// NEW-P1-02：零人工 FactTurnClosed / 零直调 Runner.EnqueueEvent！
	// 先经公开 RPC SendDirectMessage 向真实 SDK 子进程投递受管 wait_steer 回合，
	// 再经真实本地 MCP /mcp/v1/worker 调用 swarm_park 进入 ARMED！
	if rec, err := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID); err == nil && rec != nil && rec.CurrentTurnID == "" {
		dmReq := connect.NewRequest(&nervv1.SendDirectMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      e.authorityID,
				SubjectId:   e.ownerID,
				TargetScope: e.authorityID + "/swarm/swarm-e2e",
				OpId:        "op-park-open-" + fmt.Sprintf("%d", time.Now().UnixNano()),
			},
			SwarmId: "swarm-e2e",
			To:      e.workerID,
			Body:    "wait_steer",
		})
		dmReq.Header().Set("X-Nerv-Issuer", e.authorityID)
		dmReq.Header().Set("X-Nerv-Subject", e.ownerID)
		dmReq.Header().Set("X-Nerv-Owner", e.ownerID)
		if _, err := e.collabCli.SendDirectMessage(ctx, dmReq); err != nil {
			return spi.ParkResult{}, fmt.Errorf("公开 SendDirectMessage 开启 wait_steer 回合失败: %w", err)
		}
		dl := time.Now().Add(5 * time.Second)
		for time.Now().Before(dl) {
			if r, gErr := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID); gErr == nil && r != nil && r.CurrentTurnID != "" {
				e.mu.Lock()
				e.preParkTurnID = r.CurrentTurnID
				e.mu.Unlock()
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	e.mu.Lock()
	instID := e.instanceID
	runEpoch := e.runEpoch
	e.mu.Unlock()

	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "swarm_park",
			"arguments": map[string]any{
				"mentions_only": req.MentionsOnly,
			},
		},
	})
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.nodeInst.MCPURL+mcp.PathWorker, strings.NewReader(string(body)))
	if err != nil {
		return spi.ParkResult{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(mcp.HeaderAgentID, e.workerID)
	httpReq.Header.Set(mcp.HeaderInstanceID, instID)
	httpReq.Header.Set(mcp.HeaderRunEpoch, fmt.Sprintf("%d", runEpoch))
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return spi.ParkResult{}, err
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return spi.ParkResult{}, fmt.Errorf("MCP swarm_park HTTP %d: %s", resp.StatusCode, string(raw))
	}
	exp, err := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	if err != nil {
		return spi.ParkResult{}, err
	}
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED {
		return spi.ParkResult{}, fmt.Errorf("真实 MCP swarm_park 后应进入 ARMED，实际: %v", exp.GetRuntimeState())
	}
	e.mu.Lock()
	e.lastWait = exp.GetWaitGeneration()
	e.mu.Unlock()
	return spi.ParkResult{Status: spi.ParkStatusArmed, WaitGeneration: exp.GetWaitGeneration()}, nil
}

func (e *skeletonAppEnv) CompleteWorkerTurn(ctx context.Context) error {
	// NEW-P1-02：通过公开 SwarmService.ControlAgent(STEER, "done") 让真实 SDK OS 子进程自然关轮，
	// 由生产级 AutoStreamFacts 消费真实 FactTurnClosed(COMPLETED) 驱动 ARMED -> WAITING（零手工 HandleDriverFact、零直调 Runner.Steer）！
	e.mu.Lock()
	nodeSwarm := e.nodeSwarmCli
	e.mu.Unlock()
	steerReq := connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      e.authorityID,
			SubjectId:   e.ownerID,
			TargetScope: e.authorityID + "/swarm/swarm-e2e",
			OpId:        "op-steer-done-" + fmt.Sprintf("%d", time.Now().UnixNano()),
		},
		AgentId:   e.workerID,
		Action:    nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		SteerBody: "done",
	})
	steerReq.Header().Set("X-Nerv-Issuer", e.authorityID)
	steerReq.Header().Set("X-Nerv-Subject", e.ownerID)
	steerReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := nodeSwarm.ControlAgent(ctx, steerReq)
	if err != nil || resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return fmt.Errorf("公开 ControlAgent(STEER) 通知真实子进程关轮失败: resp=%+v err=%v", resp, err)
	}
	dl := time.Now().Add(5 * time.Second)
	for time.Now().Before(dl) {
		exp, err := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		if err == nil && !exp.GetTurnOpen() && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			return nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	return fmt.Errorf("等待真实 SDK 子进程关轮并经 AutoStreamFacts 进入 WAITING 超时")
}

func (e *skeletonAppEnv) WaitWorkerWakeup(ctx context.Context) (harness.WakeupObservation, error) {
	// 100% 生产闭环黑盒观测：零 ReadMessages 重建胶水、直接捕获真实驱动收到的 DeliveryFrame 与 live GetAgent！
	e.mu.Lock()
	prevTurn := e.preParkTurnID
	wg := e.lastWait
	obs := e.obsDriver
	e.mu.Unlock()

	dl := time.Now().Add(6 * time.Second)
	for time.Now().Before(dl) {
		select {
		case <-ctx.Done():
			return harness.WakeupObservation{}, ctx.Err()
		default:
		}
		rec, err := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		if err == nil && rec != nil {
			reopened := (rec.CurrentTurnID != "" && rec.CurrentTurnID != prevTurn) ||
				(rec.LastClosedTurnID != "" && rec.LastClosedTurnID != prevTurn)
			if reopened {
				var wokeFrame *nervv1.DeliveryFrame
				if obs != nil {
					wokeFrame = obs.LastDeliveredFrame()
				}
				return harness.WakeupObservation{
					AgentID:        e.workerID,
					WaitGeneration: wg,
					WokeFrame:      wokeFrame,
					TurnReopened:   true,
				}, nil
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return harness.WakeupObservation{}, fmt.Errorf("等待真实 SDK 子进程经生产投递泵与 AutoStreamFacts 自动唤醒并开启新回合超时")
}

func (e *skeletonAppEnv) TriggerNativePermission(ctx context.Context, summary string) (*nervv1.PendingConfirmationCard, error) {
	// 确保 Worker 处于 WAITING（经真实 MCP swarm_park + Steer("done") 完成初始回合），零手工 HandleDriverFact！
	if exp, err := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID); err == nil && exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		if _, pErr := e.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: true}); pErr != nil {
			return nil, pErr
		}
		if cErr := e.CompleteWorkerTurn(ctx); cErr != nil {
			return nil, cErr
		}
	}

	reqID := fmt.Sprintf("sdk-perm-%d", time.Now().UnixNano())
	// 经公开 SendDirectMessage 投递 require_permission:<reqID> -> Hub 权威流 -> ControlBus -> Node 投递泵 -> 真实 SDK 子进程发射 NativeRequestPending -> Hub card.open！
	dmReq := connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      e.authorityID,
			SubjectId:   e.ownerID,
			TargetScope: e.authorityID + "/swarm/swarm-e2e",
			OpId:        "op-perm-trigger-" + reqID,
		},
		SwarmId: "swarm-e2e",
		To:      e.workerID,
		Body:    "require_permission:" + reqID,
	})
	dmReq.Header().Set("X-Nerv-Issuer", e.authorityID)
	dmReq.Header().Set("X-Nerv-Subject", e.ownerID)
	dmReq.Header().Set("X-Nerv-Owner", e.ownerID)
	if _, err := e.collabCli.SendDirectMessage(ctx, dmReq); err != nil {
		return nil, fmt.Errorf("公开 SendDirectMessage 触发原生权限请求失败: %w", err)
	}

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := e.inboxCli.ListInbox(ctx, connect.NewRequest(&nervv1.ListInboxRequest{IncludeResolved: false}))
		if err == nil {
			for _, item := range resp.Msg.GetItems() {
				c := item.GetCard()
				if c != nil && c.GetRequestKey() != nil && c.GetRequestKey().GetNativeRequestId() == reqID {
					return c, nil
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	return nil, fmt.Errorf("等待 Hub 收到真实 SDK 子进程跨进程 card.open (%s) 超时", reqID)
}

func (e *skeletonAppEnv) DecideCardOnHub(ctx context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.inboxCli.DecideCard(ctx, cReq)
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (e *skeletonAppEnv) WaitCardStateOnHub(ctx context.Context, cardID string, want nervv1.CardState) (*nervv1.PendingConfirmationCard, error) {
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := e.inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
		if err == nil && resp.Msg.GetCard().GetState() == want {
			return resp.Msg.GetCard(), nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	resp, err := e.inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetCard(), fmt.Errorf("等待卡片 %s 进入 %s 超时，当前为 %s", cardID, want, resp.Msg.GetCard().GetState())
}

func (e *skeletonAppEnv) SubmitWithDroppedReceipt(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.OpResult, error) {
	// NEW-P1-02：经真实回环 TCP 断连代理转发至 Hub，待 Hub HTTP 200 落盘后强制关闭 TCP 连接（零人工构造回执）。
	e.mu.Lock()
	e.droppedOpKey = proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
	e.mu.Unlock()

	dropProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		fwd, err := http.NewRequestWithContext(r.Context(), r.Method, e.hubURL+r.URL.RequestURI(), bytes.NewReader(bodyBytes))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		for k, vals := range r.Header {
			for _, v := range vals {
				fwd.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultClient.Do(fwd)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, hErr := hj.Hijack(); hErr == nil {
				_ = conn.Close()
				return
			}
		}
	}))
	defer dropProxy.Close()

	proxyCollab := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 5 * time.Second}, dropProxy.URL)
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	_, err := proxyCollab.PostMessage(ctx, cReq)
	if err == nil {
		return nil, fmt.Errorf("断连代理应触发传输层 EOF")
	}
	return &nervv1.OpResult{
		Key:       req.GetOpKey(),
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
		Reason:    "transport dropped after commit: " + err.Error(),
	}, nil
}

func (e *skeletonAppEnv) LookupOperation(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	cReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: key})
	cReq.Header().Set("X-Nerv-Issuer", key.GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", key.GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.diagCli.LookupOperation(ctx, cReq)
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetResult(), nil
}

func (e *skeletonAppEnv) AuthoritativeCommitCount(ctx context.Context, opID string) (int, error) {
	e.mu.Lock()
	droppedKey := e.droppedOpKey
	e.mu.Unlock()

	parsed, err := spi.ParseScopeRef(e.scopeRef)
	if err != nil {
		return 0, err
	}

	var al spi.AuthorityLog
	if e.mode == harness.ModeStandalone && e.nodeInst != nil {
		al = e.nodeInst.Transport.AuthorityLog()
	} else {
		// NEW-P1-02：DualProcess 同样直连 Hub 权威 JetStream AuthorityLog 全量分页精确按 OpKey/opID 计数，
		// 彻底消除未过滤 len(ReadMessages) 导致的假阳性（不存在的 opID 严格返回 0）！
		nc, err := nats.Connect(e.hubNATSURL, nats.Timeout(5*time.Second))
		if err != nil {
			return 0, fmt.Errorf("连接 Hub NATS 审计权威流失败: %w", err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			return 0, fmt.Errorf("初始化 Hub JetStream 审计客户端失败: %w", err)
		}
		al = mesh.NewNATSAuthorityLog(js)
	}

	var afterSeq uint64
	count := 0
	for {
		evs, err := al.Read(ctx, parsed.StreamKey, afterSeq, 200)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return 0, nil
			}
			return 0, err
		}
		for _, ev := range evs {
			if ev.GetRef().GetSeq() > afterSeq {
				afterSeq = ev.GetRef().GetSeq()
			}
			k := ev.GetOpKey()
			if droppedKey != nil && droppedKey.GetOpId() == opID && k != nil {
				if k.GetIssuer() == droppedKey.GetIssuer() &&
					k.GetSubjectId() == droppedKey.GetSubjectId() &&
					k.GetTargetScope() == droppedKey.GetTargetScope() &&
					k.GetOpId() == opID {
					count++
				}
			} else if ev.GetOpId() == opID || (k != nil && k.GetOpId() == opID) {
				count++
			}
		}
		if len(evs) < 200 {
			break
		}
	}
	return count, nil
}

// ActiveTurnID 实现 harness.CancelEffectObserver：黑盒返回当前受管真实 SDK 子进程的真实活跃 TurnID。
func (e *skeletonAppEnv) ActiveTurnID(ctx context.Context) (string, error) {
	dl := time.Now().Add(4 * time.Second)
	for time.Now().Before(dl) {
		rec, err := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		if err == nil && rec != nil && rec.CurrentTurnID != "" {
			return rec.CurrentTurnID, nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	return "", fmt.Errorf("未观测到活跃 TurnID")
}

// WaitTurnCancelled 实现 harness.CancelEffectObserver：黑盒等待生产事实泵观测到指定回合关闭。
func (e *skeletonAppEnv) WaitTurnCancelled(ctx context.Context, turnID string) error {
	dl := time.Now().Add(6 * time.Second)
	for time.Now().Before(dl) {
		rec, rErr := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		exp, eErr := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		if rErr == nil && eErr == nil && !exp.GetTurnOpen() && rec.LastClosedTurnID == turnID {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return fmt.Errorf("等待真实回合 %s 取消关闭超时，当前 Explain=%+v", turnID, exp)
}

func (e *skeletonAppEnv) CancelWorkerTurn(ctx context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error) {
	// NEW-P1-02：统一经真实 Hub SwarmService.CancelTurn 跨进程路由（绝不直调 Runner）！
	if e.mode == harness.ModeDualProcess {
		time.Sleep(150 * time.Millisecond)
	}
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.swarmCli.CancelTurn(ctx, cReq)
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (e *skeletonAppEnv) EmergencyStopNode(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	// NEW-P1-02：统一经真实 Hub SwarmService.EmergencyStop 触发跨进程广播停止！
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.swarmCli.EmergencyStop(ctx, cReq)
	if err != nil {
		return nil, err
	}
	dl := time.Now().Add(5 * time.Second)
	for time.Now().Before(dl) {
		if st, ok, sErr := e.nodeInst.LocalDB.GetStopState(ctx, "agent:"+e.workerID); sErr == nil && ok && st.StopEpoch >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	return resp.Msg, nil
}

func (e *skeletonAppEnv) RestartNode(ctx context.Context) error {
	if e.nodeInst != nil {
		if err := e.nodeInst.Close(ctx); err != nil {
			return err
		}
		e.mu.Lock()
		e.nodeInst = nil
		e.mu.Unlock()
	}
	e.startNodeAndRealSDKWorker(e.t)
	return nil
}

func (e *skeletonAppEnv) AttemptSubmitAfterStop(ctx context.Context) (*nervv1.OpResult, error) {
	// NEW-P1-02：改为经公开 SwarmService.ControlAgent(STEER) RPC 尝试向已停 Agent 发起新提交，
	// 核验被持久化 stop_epoch / admission_closed 拒绝且真实驱动零执行！
	e.mu.Lock()
	nodeSwarm := e.nodeSwarmCli
	obs := e.obsDriver
	e.mu.Unlock()

	stableScope, _ := spi.StableScopeFromURI(e.scopeRef)
	const probeBody = "resurrect-after-stop-probe"
	steerReq := connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      e.authorityID,
			SubjectId:   e.ownerID,
			TargetScope: stableScope,
			OpId:        "attempt-after-stop-1",
		},
		AgentId:   e.workerID,
		Action:    nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		SteerBody: probeBody,
	})
	steerReq.Header().Set("X-Nerv-Issuer", e.authorityID)
	steerReq.Header().Set("X-Nerv-Subject", e.ownerID)
	steerReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := nodeSwarm.ControlAgent(ctx, steerReq)
	if obs != nil {
		if f := obs.LastDeliveredFrame(); f != nil && string(f.GetPayload()) == probeBody {
			return nil, fmt.Errorf("NEW-P1-02 违例：STOP 重启后的提交竟触发了驱动真实执行！")
		}
	}
	if err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			switch {
			case strings.Contains(err.Error(), nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE.String()):
				code = nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE
			case strings.Contains(err.Error(), nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED.String()):
				code = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
			}
		}
		return &nervv1.OpResult{
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: code,
			Reason:    err.Error(),
		}, nil
	}
	return resp.Msg.GetResult(), nil
}

func TestSkeletonE2EStandalone(t *testing.T) {
	harness.RunSkeletonE2ESuite(t, harness.ModeStandalone, newStandaloneSkeletonEnv)
}

func buildNervdForDualE2E(t *testing.T) string {
	t.Helper()
	nervdBin := filepath.Join(t.TempDir(), "nervd")
	cmd := exec.Command("go", "build", "-o", nervdBin, "./cmd/nervd")
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("编译 nervd 二进制失败: %v\n%s", err, string(out))
	}
	return nervdBin
}

func TestSkeletonE2EDualProcessHubNode(t *testing.T) {
	nervdBin := buildNervdForDualE2E(t)
	harness.RunSkeletonE2ESuite(t, harness.ModeDualProcess, func(t *testing.T) harness.SkeletonEnv {
		return newDualProcessSkeletonEnv(t, nervdBin)
	})
}

func TestRealBinariesNervdNervhubNervctlEndToEnd(t *testing.T) {
	ctx := context.Background()
	binDir := t.TempDir()
	root := repoRoot(t)

	for _, target := range []struct {
		name string
		pkg  string
	}{
		{"nervd", "./cmd/nervd"},
		{"nervhub", "./cmd/nervhub"},
		{"nervctl", "./cmd/nervctl"},
	} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(binDir, target.name), target.pkg)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("编译 %s 失败: %v\n%s", target.name, err, string(out))
		}
	}

	hubAddr := harness.ReserveLoopbackPort(t)
	hubNatsAddr := harness.ReserveLoopbackPort(t)
	leafAddr := harness.ReserveLoopbackPort(t)
	nodeAddr := harness.ReserveLoopbackPort(t)
	nodeNatsAddr := harness.ReserveLoopbackPort(t)

	hubProc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
		Name:    "nervhub-bin",
		Binary:  filepath.Join(binDir, "nervhub"),
		WorkDir: root,
		Args: []string{
			"--data-dir", t.TempDir(),
			"--listen", hubAddr,
			"--nats-listen", hubNatsAddr,
			"--leaf-listen", leafAddr,
			"--nats-user", "nerv_sequencer",
			"--nats-pass", "bin-e2e-pass",
			"--authority-id", "hub-bin",
			"--authority-name", "Binary Hub",
			"--local-trust-only",
		},
		ReadyAddr:  hubAddr,
		ReadyDelay: 10 * time.Second,
	})
	waitCtx, waitCancel := context.WithTimeout(ctx, 8*time.Second)
	defer waitCancel()
	if err := harness.WaitTCPReady(waitCtx, leafAddr); err != nil {
		t.Fatalf("等待 nervhub LeafNode 就绪失败: %v\nstderr=%s", err, hubProc.Stderr())
	}

	_ = harness.StartManagedProcess(t, harness.ManagedProcessSpec{
		Name:    "nervd-node-bin",
		Binary:  filepath.Join(binDir, "nervd"),
		WorkDir: root,
		Args: []string{
			"node",
			"--data-dir", t.TempDir(),
			"--listen", nodeAddr,
			"--nats-listen", nodeNatsAddr,
			"--hub-nats", fmt.Sprintf("nats-leaf://nerv_sequencer:bin-e2e-pass@%s", leafAddr),
			"--authority-id", "hub-bin",
			"--node-id", "node-bin-1",
			"--local-trust-only",
		},
		ReadyAddr:  nodeAddr,
		ReadyDelay: 10 * time.Second,
	})

	nervctl := filepath.Join(binDir, "nervctl")
	schemaOut, err := exec.Command(nervctl, "--endpoint", "http://"+hubAddr, "api", "schema", "--json").CombinedOutput()
	if err != nil {
		t.Fatalf("nervctl api schema 失败: %v\n%s", err, string(schemaOut))
	}
	var schema map[string]any
	if err := json.Unmarshal(schemaOut, &schema); err != nil || schema["protocol_version"] == "" {
		t.Fatalf("nervctl api schema 输出非法 JSON: %s", string(schemaOut))
	}

	signCmd := exec.Command(nervctl, "--endpoint", "http://"+hubAddr, "--json", "sign-request", "--action-type", "approve_node", "--params", `{"node_id":"node-bin-1"}`)
	signOut, signErr := signCmd.CombinedOutput()
	if signErr != nil {
		if exitErr, ok := signErr.(*exec.ExitError); !ok || exitErr.ExitCode() != 5 {
			t.Fatalf("nervctl sign-request 退出码异常: %v\n%s", signErr, string(signOut))
		}
	}
	if strings.Contains(string(signOut), "http://") || strings.Contains(string(signOut), "https://") {
		t.Fatalf("安全红线违规：nervctl sign-request 严禁打印任何 URL！实际输出: %s", string(signOut))
	}
}

func TestCrossMachineHubEnrolledDevicesAndPromoteToForum(t *testing.T) {
	ctx := context.Background()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("生成测试设备密钥失败: %v", err)
	}
	enrolledPath := filepath.Join(t.TempDir(), "enrolled.json")
	enrolledJSON := fmt.Sprintf(`[{"device_id":"dev-cs8000d","owner_id":"owner-alice","node_id":"hub-cs8000d","public_key_hex":%q}]`, hex.EncodeToString(pub))
	if err := os.WriteFile(enrolledPath, []byte(enrolledJSON), 0o600); err != nil {
		t.Fatalf("写入 enrolled.json 失败: %v", err)
	}

	// 1) 非本地信任模式默认 TrustIdentityHeaders=false，必须 fail-closed 拒绝未认证审批
	hubClosed, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:             t.TempDir(),
		ListenAddr:          "127.0.0.1:0",
		NATSAddr:            "127.0.0.1:0",
		LeafListenAddr:      "127.0.0.1:0",
		AuthorityID:         "hub-cm-closed",
		AuthorityName:       "CrossMachine Closed Hub",
		OwnerID:             "owner-alice",
		LocalTrustOnly:      false,
		EnrolledDevicesFile: enrolledPath,
	})
	if err != nil {
		t.Fatalf("启动 fail-closed Hub 失败: %v", err)
	}
	defer hubClosed.Close(context.Background())

	inboxClosed := nervv1connect.NewInboxServiceClient(&http.Client{Timeout: 5 * time.Second}, hubClosed.ListenURL)
	openClosedReq := connect.NewRequest(&nervv1.PrepareSignRequestRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cm-closed", SubjectId: "human:alice", TargetScope: "hub-cm-closed/card", OpId: "op-open-closed"},
		ActionType:       "approve_node",
		TypedParamsBytes: []byte(`{"node":"l20x-2"}`),
	})
	openClosedReq.Header().Set("X-Nerv-Owner", "owner-alice")
	openClosedResp, err := inboxClosed.PrepareSignRequest(ctx, openClosedReq)
	if err != nil {
		t.Fatalf("PrepareSignRequest 失败: %v", err)
	}
	getClosedResp, err := inboxClosed.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: openClosedResp.Msg.GetCardId()}))
	if err != nil {
		t.Fatalf("GetCard(closed) 失败: %v", err)
	}
	cardClosed := getClosedResp.Msg.GetCard()
	sigClosed := ed25519.Sign(priv, append(append([]byte(nil), cardClosed.GetActionDigest()...), cardClosed.GetNonce()...))
	decClosedReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cm-closed", SubjectId: "human:alice", TargetScope: "hub-cm-closed/card", OpId: "op-dec-closed"},
		CardId:           cardClosed.GetCardId(),
		ExpectedCardRev:  cardClosed.GetCardRev(),
		ActionDigest:     cardClosed.GetActionDigest(),
		DecisionOptionId: "approve",
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  cardClosed.GetNonce(),
			ActionDigest:    cardClosed.GetActionDigest(),
			DeviceId:        "dev-cs8000d",
			DeviceSignature: sigClosed,
			SignedAt:        timestamppb.Now(),
		},
	})
	decClosedReq.Header().Set("X-Nerv-Subject", "human:alice")
	decClosedReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if _, err := inboxClosed.DecideCard(ctx, decClosedReq); err == nil {
		t.Fatalf("TrustIdentityHeaders=false 时伪造头必须被 fail-closed 拦截")
	}

	// 2) 显式开启 TrustIdentityHeaders=true + --enrolled-devices：验证真实 Ed25519 DEVICE_BOUND 签署通过，且 SESSION_ONLY 仍被拒！
	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-cm",
		AuthorityName:        "CrossMachine Hub",
		OwnerID:              "owner-alice",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: true,
		EnrolledDevicesFile:  enrolledPath,
	})
	if err != nil {
		t.Fatalf("启动 CrossMachine Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	httpCli := &http.Client{Timeout: 5 * time.Second}
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, hub.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(httpCli, hub.ListenURL)

	openReq := connect.NewRequest(&nervv1.PrepareSignRequestRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cm", SubjectId: "human:alice", TargetScope: "hub-cm/card", OpId: "op-open-cm"},
		ActionType:       "approve_node",
		TypedParamsBytes: []byte(`{"node":"l20x-2"}`),
	})
	openReq.Header().Set("X-Nerv-Subject", "human:alice")
	openReq.Header().Set("X-Nerv-Owner", "owner-alice")
	openResp, err := inboxCli.PrepareSignRequest(ctx, openReq)
	if err != nil {
		t.Fatalf("PrepareSignRequest 失败: %v", err)
	}
	getOpenResp, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: openResp.Msg.GetCardId()}))
	if err != nil {
		t.Fatalf("GetCard 失败: %v", err)
	}
	card := getOpenResp.Msg.GetCard()

	// 2a) 非 LocalTrustOnly 必须拒绝 SESSION_ONLY 降级
	sessReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cm", SubjectId: "human:alice", TargetScope: "hub-cm/card", OpId: "op-dec-sess"},
		CardId:           card.GetCardId(),
		ExpectedCardRev:  card.GetCardRev(),
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: "approve",
		PresenceProof: &nervv1.PresenceProof{
			Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
			ChallengeNonce: card.GetNonce(),
			ActionDigest:   card.GetActionDigest(),
			SessionTokenId: "fake-sess",
			SignedAt:       timestamppb.Now(),
		},
	})
	sessReq.Header().Set("X-Nerv-Subject", "human:alice")
	sessReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if _, err := inboxCli.DecideCard(ctx, sessReq); err == nil {
		t.Fatalf("非 LocalTrustOnly Hub 必须拒绝 SESSION_ONLY 审批")
	}

	// 2b) 真实 Ed25519 DEVICE_BOUND 签字必须放行
	sig := ed25519.Sign(priv, append(append([]byte(nil), card.GetActionDigest()...), card.GetNonce()...))
	decReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cm", SubjectId: "human:alice", TargetScope: "hub-cm/card", OpId: "op-dec-dev"},
		CardId:           card.GetCardId(),
		ExpectedCardRev:  card.GetCardRev(),
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: "approve",
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    card.GetActionDigest(),
			DeviceId:        "dev-cs8000d",
			DeviceSignature: sig,
			SignedAt:        timestamppb.Now(),
		},
	})
	decReq.Header().Set("X-Nerv-Subject", "human:alice")
	decReq.Header().Set("X-Nerv-Owner", "owner-alice")
	decResp, err := inboxCli.DecideCard(ctx, decReq)
	if err != nil || decResp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
		t.Fatalf("真实 DEVICE_BOUND 签字应通过: resp=%+v err=%v", decResp, err)
	}

	// 3) ControlRoom(PROMOTE_TO_FORUM) 应自动预建目标 forum:// 权威流并成功沉淀可读帖子
	createRoomReq := connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey:     &nervv1.OpKey{Issuer: "hub-cm", SubjectId: "human:alice", TargetScope: "hub-cm/room/r1", OpId: "op-room-1"},
		ProjectId: "proj-cm",
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "r1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "human:alice", Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
			},
		},
	})
	createRoomReq.Header().Set("X-Nerv-Subject", "human:alice")
	createRoomReq.Header().Set("X-Nerv-Owner", "owner-alice")
	roomResp, err := collabCli.CreateRoom(ctx, createRoomReq)
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}

	targetForum := "forum://hub-cm/project.proj-cm/1"
	gradReq := connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:          &nervv1.OpKey{Issuer: "hub-cm", SubjectId: "human:alice", TargetScope: "hub-cm/room/r1", OpId: "op-grad-forum"},
		RoomScopeRef:   roomResp.Msg.GetRoomScopeRef(),
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: targetForum,
		SummaryTitle:   "跨机评审结论",
		SummaryBody:    "已通过双节点真机验证",
	})
	gradReq.Header().Set("X-Nerv-Subject", "human:alice")
	gradReq.Header().Set("X-Nerv-Owner", "owner-alice")
	gradResp, err := collabCli.ControlRoom(ctx, gradReq)
	if err != nil || gradResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("PROMOTE_TO_FORUM 失败: resp=%+v err=%v", gradResp, err)
	}

	browseResp, err := collabCli.BrowseForum(ctx, connect.NewRequest(&nervv1.BrowseForumRequest{
		ScopeRef: targetForum,
		Limit:    10,
	}))
	if err != nil || len(browseResp.Msg.GetPosts()) != 1 || browseResp.Msg.GetPosts()[0].GetTitle() != "跨机评审结论" {
		t.Fatalf("BrowseForum 未读到毕业帖子: resp=%+v err=%v", browseResp, err)
	}
}

func TestRound3AuditRegressionsHubJetStreamKVAndCardMonotonicity(t *testing.T) {
	ctx := context.Background()

	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r3",
		AuthorityName:  "Round3 Audit Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	httpCli := &http.Client{Timeout: 5 * time.Second}
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, hub.ListenURL)
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	diagCli := nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)

	// 1) P2-01：真实 Hub JetStream KV 下 MarkSeen 同键同参幂等（rev 不变）、同键异参冲突、无键拒收！
	mkOp := &nervv1.OpKey{Issuer: "hub-r3", SubjectId: "owner-alice", TargetScope: "hub-r3/inbox/seen", OpId: "op-seen-r3-1"}
	r1, err := inboxCli.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		OpKey: mkOp, ClientId: "web:alice", ItemId: "item/card:1", Seen: true,
	}))
	if err != nil || r1.Msg.GetKvRevision() == 0 {
		t.Fatalf("首次 MarkSeen 失败: resp=%+v err=%v", r1, err)
	}
	r2, err := inboxCli.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		OpKey: mkOp, ClientId: "web:alice", ItemId: "item/card:1", Seen: true,
	}))
	if err != nil || r2.Msg.GetKvRevision() != r1.Msg.GetKvRevision() {
		t.Fatalf("P2-01 违例：真实 JetStream 下同 OpKey 同参 MarkSeen 必须幂等返回原 rev=%d，实际 rev=%d err=%v",
			r1.Msg.GetKvRevision(), r2.Msg.GetKvRevision(), err)
	}
	if _, err := inboxCli.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		OpKey: mkOp, ClientId: "web:alice", ItemId: "item/card:1", Seen: false,
	})); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("P2-01 违例：真实 JetStream 下同 OpKey 异参 MarkSeen 必须返 AlreadyExists，实际: %v", err)
	}
	if _, err := inboxCli.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId: "web:alice", ItemId: "item/card:1", Seen: true,
	})); err == nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("P2-01 违例：无 OpKey MarkSeen 必须返 InvalidArgument，实际: %v", err)
	}

	// 2) NEW-P0-01：Hub EmergencyStop 持久化操作结果，Hub LookupOperation 可查！
	stopKey := &nervv1.OpKey{Issuer: "hub-r3", SubjectId: "owner-alice", TargetScope: "hub-r3/stop", OpId: "op-stop-lookup-1"}
	stopReq := connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   stopKey,
		AgentId: "ag-any",
		Reason:  "r3 audit stop",
	})
	stopReq.Header().Set("X-Nerv-Issuer", "hub-r3")
	stopReq.Header().Set("X-Nerv-Subject", "owner-alice")
	stopReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if _, err := swarmCli.EmergencyStop(ctx, stopReq); err != nil {
		t.Fatalf("Hub EmergencyStop 失败: %v", err)
	}
	lookupReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: stopKey})
	lookupReq.Header().Set("X-Nerv-Issuer", "hub-r3")
	lookupReq.Header().Set("X-Nerv-Subject", "owner-alice")
	lookupReq.Header().Set("X-Nerv-Owner", "owner-alice")
	lookupResp, err := diagCli.LookupOperation(ctx, lookupReq)
	if err != nil || lookupResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-01 违例：Hub LookupOperation 必须可查已提交的 EmergencyStop: resp=%+v err=%v", lookupResp, err)
	}

	// 3) NEW-P0-02 + P1-07：重复 card.open 不回退 STALE@2 -> OPEN@1；终态 APPLIED 后迟到 UNKNOWN 与重复 APPLIED 不覆写也不刷高 card_rev！
	openEv := &nervv1.CardOpenedEvent{
		CardId:           "card-r3-mono",
		CardRev:          1,
		OwnerId:          "owner-alice",
		AuthorityId:      "hub-r3",
		TargetNodeId:     "node-1",
		ActionType:       "native_permission",
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
	}
	rawOpen, _ := proto.Marshal(openEv)
	openEnv := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     "hub-r3",
		PayloadType:     "nerv.v1.CardOpenedEvent",
		Payload:         rawOpen,
	}
	if err := hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-1", openEnv); err != nil {
		t.Fatalf("发布首次 card.open 失败: %v", err)
	}
	waitCard := func(wantState nervv1.CardState, wantRev uint64) *nervv1.PendingConfirmationCard {
		dl := time.Now().Add(4 * time.Second)
		for time.Now().Before(dl) {
			resp, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r3-mono"}))
			if err == nil && resp.Msg.GetCard().GetState() == wantState && (wantRev == 0 || resp.Msg.GetCard().GetCardRev() == wantRev) {
				return resp.Msg.GetCard()
			}
			time.Sleep(20 * time.Millisecond)
		}
		resp, _ := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r3-mono"}))
		t.Fatalf("等待卡片进入 %s@%d 超时，当前: %+v", wantState, wantRev, resp)
		return nil
	}
	cOpen := waitCard(nervv1.CardState_CARD_STATE_OPEN, 1)

	// 3a) LocalTrustOnly 模式下也不允许用 SESSION_ONLY 审批声明为 DEVICE_BOUND 的卡片！
	badDecReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-r3", SubjectId: "owner-alice", TargetScope: "hub-r3/card", OpId: "op-bad-sess"},
		CardId:           cOpen.GetCardId(),
		ExpectedCardRev:  cOpen.GetCardRev(),
		ActionDigest:     cOpen.GetActionDigest(),
		DecisionOptionId: "allow_once",
		PresenceProof: &nervv1.PresenceProof{
			Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
			ChallengeNonce: cOpen.GetNonce(),
			ActionDigest:   cOpen.GetActionDigest(),
			SessionTokenId: "local-sess",
		},
	})
	badDecReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if _, err := inboxCli.DecideCard(ctx, badDecReq); err == nil {
		t.Fatalf("NEW-P0-02 违例：LocalTrustOnly 模式下也严禁以 SESSION_ONLY 审批 DEVICE_BOUND 卡片")
	}

	// 3b) 推进至终态 STALE@2（携带精确 card_rev 与 node_id，验证错 rev/错 node 被拒；重投 open/UNKNOWN/重复终态绝不回退或刷高 rev）
	pubResult := func(cardRev uint64, nodeID string, st nervv1.CardState) {
		rawRes, _ := proto.Marshal(&nervv1.CardResultReportedEvent{
			CardId:     "card-r3-mono",
			CardRev:    cardRev,
			NodeId:     nodeID,
			FinalState: st,
		})
		_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.result.node-1", &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1",
			AuthorityId:     "hub-r3",
			PayloadType:     "nerv.v1.CardResultReportedEvent",
			Payload:         rawRes,
		})
	}
	// 检验原生权限卡已补齐 3 个标准选项（allow_once / allow_always / deny，根治 options=0）
	if len(cOpen.GetOptions()) != 3 {
		t.Fatalf("NEW-P0-02 违例：原生权限卡应携带 3 个权威选项，实际=%d", len(cOpen.GetOptions()))
	}
	// 错误 card_rev 与错误 node_id 均必须被拒，状态仍保持 OPEN@1
	pubResult(99, "node-1", nervv1.CardState_CARD_STATE_STALE)
	pubResult(1, "wrong-node", nervv1.CardState_CARD_STATE_STALE)
	time.Sleep(150 * time.Millisecond)
	if stillOpen, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r3-mono"})); err != nil ||
		stillOpen.Msg.GetCard().GetState() != nervv1.CardState_CARD_STATE_OPEN || stillOpen.Msg.GetCard().GetCardRev() != 1 {
		t.Fatalf("P1-07 违例：错 rev/错 node 的 card.result 不应推进卡片状态: %+v err=%v", stillOpen, err)
	}

	pubResult(1, "node-1", nervv1.CardState_CARD_STATE_STALE)
	waitCard(nervv1.CardState_CARD_STATE_STALE, 2)

	// 重投原 card.open + 迟到 UNKNOWN + 重复 STALE
	_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-1", openEnv)
	pubResult(2, "node-1", nervv1.CardState_CARD_STATE_UNKNOWN)
	pubResult(2, "node-1", nervv1.CardState_CARD_STATE_STALE)
	time.Sleep(200 * time.Millisecond)

	finalResp, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r3-mono"}))
	if err != nil {
		t.Fatalf("GetCard 终态失败: %v", err)
	}
	if finalResp.Msg.GetCard().GetState() != nervv1.CardState_CARD_STATE_STALE || finalResp.Msg.GetCard().GetCardRev() != 2 {
		t.Fatalf("NEW-P0-02/P1-07 违例：重投 open/UNKNOWN/重复终态后状态或版本被破坏: state=%s rev=%d",
			finalResp.Msg.GetCard().GetState(), finalResp.Msg.GetCard().GetCardRev())
	}
}

func TestRound4AuditRegressionsStopEpochP101AndFA11ZeroWakeup(t *testing.T) {
	ctx := context.Background()

	// 1) NEW-P0-01 + P1-01：Hub 同键 STOP 幂等不增代、重启后 stop_epoch 单调延续（不回退 1）；
	//    同时删除 local-state.db + state.anchor 后，既有 DataDir 重启必须触发 LOCAL_STATE_LOST 拒启！
	hubData := t.TempDir()
	hub1, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        hubData,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r4",
		AuthorityName:  "R4 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("首次启动 R4 Hub 失败: %v", err)
	}
	sw1 := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 5 * time.Second}, hub1.ListenURL)
	stopOp1 := &nervv1.OpKey{Issuer: "hub-r4", SubjectId: "owner-alice", TargetScope: "hub-r4/stop", OpId: "op-r4-stop-1"}
	s1, err := sw1.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{OpKey: stopOp1, AgentId: "ag-1", Reason: "r4"}))
	if err != nil || s1.Msg.GetStopEpoch() != 1 {
		t.Fatalf("首次 STOP 期望 epoch=1: resp=%+v err=%v", s1, err)
	}
	// 同键重试必须保持 epoch=1 绝不 1->2
	s1Retry, err := sw1.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{OpKey: stopOp1, AgentId: "ag-1", Reason: "r4"}))
	if err != nil || s1Retry.Msg.GetStopEpoch() != 1 {
		t.Fatalf("NEW-P0-01 违例：Hub 同键 STOP 重试不得递增 stop_epoch，实际=%d err=%v", s1Retry.Msg.GetStopEpoch(), err)
	}
	_ = hub1.Close(ctx)

	// 重启 Hub 后新键 STOP 必须从 epoch=2 延续，且旧键 LookupOperation 仍可查！
	hub2, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        hubData,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r4",
		AuthorityName:  "R4 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("重启 R4 Hub 失败: %v", err)
	}
	sw2 := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 5 * time.Second}, hub2.ListenURL)
	diag2 := nervv1connect.NewDiagnosticServiceClient(&http.Client{Timeout: 5 * time.Second}, hub2.ListenURL)
	stopOp2 := &nervv1.OpKey{Issuer: "hub-r4", SubjectId: "owner-alice", TargetScope: "hub-r4/stop", OpId: "op-r4-stop-2"}
	s2, err := sw2.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{OpKey: stopOp2, AgentId: "ag-1", Reason: "r4-2"}))
	if err != nil || s2.Msg.GetStopEpoch() != 2 {
		t.Fatalf("NEW-P0-01 违例：Hub 重启后 stop_epoch 必须单调延续为 2，实际=%d err=%v", s2.Msg.GetStopEpoch(), err)
	}
	lkReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: stopOp1})
	lkReq.Header().Set("X-Nerv-Issuer", "hub-r4")
	lkReq.Header().Set("X-Nerv-Subject", "owner-alice")
	lkReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if lkResp, err := diag2.LookupOperation(ctx, lkReq); err != nil || lkResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-01 违例：Hub 重启后历史 STOP 必须仍可查账: resp=%+v err=%v", lkResp, err)
	}
	_ = hub2.Close(ctx)

	// P1-01：同时删除 local-state.db 与 state.anchor，既有目录重启必须被拒（绝不回到 generation=1）
	_ = os.Remove(filepath.Join(hubData, "local-state.db"))
	_ = os.Remove(filepath.Join(hubData, "local-state.db-wal"))
	_ = os.Remove(filepath.Join(hubData, "local-state.db-shm"))
	_ = os.Remove(filepath.Join(hubData, "state.anchor"))
	if hubLost, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        hubData,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r4",
		AuthorityName:  "R4 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}); err == nil {
		_ = hubLost.Close(ctx)
		t.Fatalf("P1-01 违例：既有目录丢失 local-state.db 与 state.anchor 后严禁以 generation=1 重新开放！")
	}

	// 2) R4-P1-03（FA-11）：未点名的人类共享聊天即使 Agent 处于 mentions_only=false 也绝不唤醒！
	stEnv := newStandaloneSkeletonEnv(t).(*skeletonAppEnv)
	if _, err := stEnv.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: false}); err != nil {
		t.Fatalf("ParkWorker(mentions_only=false) 失败: %v", err)
	}
	if err := stEnv.CompleteWorkerTurn(ctx); err != nil {
		t.Fatalf("CompleteWorkerTurn 失败: %v", err)
	}
	preRec, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)
	postReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "human:alice", TargetScope: stEnv.authorityID + "/swarm/swarm-e2e", OpId: "op-fa11-human-chat"},
		ScopeRef: stEnv.scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "人类共享闲聊，未点名任何 Agent",
	})
	postReq.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	postReq.Header().Set("X-Nerv-Subject", "human:alice")
	postReq.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	if _, err := stEnv.collabCli.PostMessage(ctx, postReq); err != nil {
		t.Fatalf("PostMessage 失败: %v", err)
	}
	time.Sleep(350 * time.Millisecond)
	afterExp, err := stEnv.nodeInst.Runtime.Runner.Explain(ctx, stEnv.workerID)
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	afterRec, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)
	if afterExp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || afterExp.GetTurnOpen() || afterRec.LastClosedTurnID != preRec.LastClosedTurnID {
		t.Fatalf("R4-P1-03(FA-11) 违例：未点名的人类共享聊天即使 mentions_only=false 也绝不可唤醒 Agent！state=%v turn_open=%v before=%q after=%q",
			afterExp.GetRuntimeState(), afterExp.GetTurnOpen(), preRec.LastClosedTurnID, afterRec.LastClosedTurnID)
	}
}

func TestRound5AuditRegressionsDMNoLeakConcurrentStopAndCardWhitelist(t *testing.T) {
	ctx := context.Background()

	// 1) R5-P0-01：发给 coordinator 的群内私信绝不可泄露唤醒第三方 worker-1；发给 worker-1 的私信必须精准唤醒！
	stEnv := newStandaloneSkeletonEnv(t).(*skeletonAppEnv)
	if _, err := stEnv.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: false}); err != nil {
		t.Fatalf("ParkWorker 失败: %v", err)
	}
	if err := stEnv.CompleteWorkerTurn(ctx); err != nil {
		t.Fatalf("CompleteWorkerTurn 失败: %v", err)
	}
	preRec, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)

	dmOther := connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "owner-alice", TargetScope: stEnv.authorityID + "/swarm/swarm-e2e", OpId: "op-dm-other"},
		SwarmId: "swarm-e2e",
		To:      "coordinator",
		Body:    "SECRET_DM_FOR_COORDINATOR_ONLY",
	})
	dmOther.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	dmOther.Header().Set("X-Nerv-Subject", "owner-alice")
	dmOther.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	if _, err := stEnv.collabCli.SendDirectMessage(ctx, dmOther); err != nil {
		t.Fatalf("SendDirectMessage(coordinator) 失败: %v", err)
	}
	time.Sleep(350 * time.Millisecond)
	expAfterOther, _ := stEnv.nodeInst.Runtime.Runner.Explain(ctx, stEnv.workerID)
	recAfterOther, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)
	if expAfterOther.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || expAfterOther.GetTurnOpen() || recAfterOther.LastClosedTurnID != preRec.LastClosedTurnID {
		t.Fatalf("R5-P0-01 违例：发给 coordinator 的私信泄露唤醒了第三方 worker-1！state=%v turn_open=%v before=%q after=%q",
			expAfterOther.GetRuntimeState(), expAfterOther.GetTurnOpen(), preRec.LastClosedTurnID, recAfterOther.LastClosedTurnID)
	}

	// 反向对照：精确发给 worker-1 的私信必须唤醒 worker-1！
	dmSelf := connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "owner-alice", TargetScope: stEnv.authorityID + "/swarm/swarm-e2e", OpId: "op-dm-self"},
		SwarmId: "swarm-e2e",
		To:      stEnv.workerID,
		Body:    "DIRECT_TO_WORKER_1",
	})
	dmSelf.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	dmSelf.Header().Set("X-Nerv-Subject", "owner-alice")
	dmSelf.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	if _, err := stEnv.collabCli.SendDirectMessage(ctx, dmSelf); err != nil {
		t.Fatalf("SendDirectMessage(worker-1) 失败: %v", err)
	}
	wokeSelf := false
	dlSelf := time.Now().Add(4 * time.Second)
	for time.Now().Before(dlSelf) {
		if r, err := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID); err == nil && r != nil &&
			((r.CurrentTurnID != "" && r.CurrentTurnID != preRec.LastClosedTurnID) || (r.LastClosedTurnID != "" && r.LastClosedTurnID != preRec.LastClosedTurnID)) {
			wokeSelf = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !wokeSelf {
		t.Fatal("精确发给 worker-1 的私信未能唤醒目标收件人")
	}

	// 2) NEW-P0-01：12 路并发相同 OpKey EmergencyStop 必须严格仅分配 1 个 stop_epoch（绝不 1..12）！
	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r5",
		AuthorityName:  "R5 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R5 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	swCli := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 8 * time.Second}, hub.ListenURL)
	inboxCli := nervv1connect.NewInboxServiceClient(&http.Client{Timeout: 8 * time.Second}, hub.ListenURL)
	concKey := &nervv1.OpKey{Issuer: "hub-r5", SubjectId: "owner-alice", TargetScope: "hub-r5/stop", OpId: "op-r5-conc-stop"}
	const n = 12
	epochs := make([]uint64, n)
	errs := make([]error, n)
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			resp, err := swCli.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{
				OpKey: concKey, AgentId: "ag-conc", Reason: "r5 conc stop",
			}))
			if err != nil {
				errs[idx] = err
				return
			}
			epochs[idx] = resp.Msg.GetStopEpoch()
		}(i)
	}
	close(gate)
	wg.Wait()
	distinctEpochs := make(map[uint64]struct{})
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("NEW-P0-01 并发 STOP[%d] 失败: %v", i, errs[i])
		}
		distinctEpochs[epochs[i]] = struct{}{}
	}
	if len(distinctEpochs) != 1 || epochs[0] != 1 {
		t.Fatalf("NEW-P0-01 违例：12 并发同键 STOP 必须产生严格 1 个 stop_epoch=1，实际 distinct=%d epochs=%v", len(distinctEpochs), epochs)
	}

	// 3) NEW-P0-02：严格状态迁移白名单（硬拒 OPEN->APPLIED 与 DECIDED->OPEN 触发二次决定）！
	openEv := &nervv1.CardOpenedEvent{
		CardId:       "card-r5-wl",
		CardRev:      1,
		OwnerId:      "owner-alice",
		AuthorityId:  "hub-r5",
		TargetNodeId: "node-wl",
		ActionType:   "native_permission",
	}
	rawOpen, _ := proto.Marshal(openEv)
	_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-wl", &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1", AuthorityId: "hub-r5", PayloadType: "nerv.v1.CardOpenedEvent", Payload: rawOpen,
	})
	var openCard *nervv1.PendingConfirmationCard
	dlCard := time.Now().Add(4 * time.Second)
	for time.Now().Before(dlCard) {
		if r, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r5-wl"})); err == nil {
			openCard = r.Msg.GetCard()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if openCard == nil {
		t.Fatal("等待 card-r5-wl 开卡超时")
	}
	// 3a) 未决 OPEN@1 收到 APPLIED 必须被硬拒！
	rawBadApply, _ := proto.Marshal(&nervv1.CardResultReportedEvent{
		CardId: "card-r5-wl", CardRev: 1, NodeId: "node-wl", FinalState: nervv1.CardState_CARD_STATE_APPLIED,
	})
	_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.result.node-wl", &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1", AuthorityId: "hub-r5", PayloadType: "nerv.v1.CardResultReportedEvent", Payload: rawBadApply,
	})
	time.Sleep(150 * time.Millisecond)
	if r, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r5-wl"})); err != nil ||
		r.Msg.GetCard().GetState() != nervv1.CardState_CARD_STATE_OPEN {
		t.Fatalf("NEW-P0-02 违例：未决 OPEN 卡片绝不可直接进入 APPLIED: %+v err=%v", r, err)
	}

	// 3b) 正常 DecideCard(deny) -> DECIDED@2，再注入带正确 card_rev/node_id/dispatch_op_key 的非法 OPEN 结果 -> 绝不退回 OPEN！
	decReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-r5", SubjectId: "owner-alice", TargetScope: "hub-r5/card", OpId: "op-dec-wl-1"},
		CardId:           "card-r5-wl",
		ExpectedCardRev:  1,
		ActionDigest:     openCard.GetActionDigest(),
		DecisionOptionId: "deny",
	})
	decReq.Header().Set("X-Nerv-Owner", "owner-alice")
	decResp, err := inboxCli.DecideCard(ctx, decReq)
	if err != nil || decResp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED || decResp.Msg.GetNewCardRev() != 2 {
		t.Fatalf("DecideCard(deny) 失败: resp=%+v err=%v", decResp, err)
	}
	rawBadOpen, _ := proto.Marshal(&nervv1.CardResultReportedEvent{
		CardId:  "card-r5-wl",
		CardRev: 2,
		NodeId:  "node-wl",
		DispatchOpKey: &nervv1.OpKey{
			Issuer: "hub-r5", SubjectId: "node-wl", TargetScope: "card:card-r5-wl", OpId: "card-dispatch-card-r5-wl-r2",
		},
		FinalState: nervv1.CardState_CARD_STATE_OPEN,
	})
	_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.result.node-wl", &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1", AuthorityId: "hub-r5", PayloadType: "nerv.v1.CardResultReportedEvent", Payload: rawBadOpen,
	})
	time.Sleep(150 * time.Millisecond)
	if r, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r5-wl"})); err != nil ||
		r.Msg.GetCard().GetState() != nervv1.CardState_CARD_STATE_DECIDED || r.Msg.GetCard().GetCardRev() != 2 {
		t.Fatalf("NEW-P0-02 违例：非法 OPEN 结果将 DECIDED@2 退回 OPEN！实际: %+v err=%v", r, err)
	}

	// 4) P1-14：Node CancelTurn 无流 ingress 必须校验内层 CancelTurnRequest.RequiredFeatures！
	badCancelBytes, _ := proto.Marshal(&nervv1.CancelTurnRequest{
		OpKey:            &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "owner-alice", TargetScope: stEnv.authorityID + "/agent/" + stEnv.workerID, OpId: "op-cancel-bad-feat"},
		AgentId:          stEnv.workerID,
		RequiredFeatures: []string{"future_unknown_cancel_feat_v99"},
	})
	rawCancelEnv, _ := proto.Marshal(&nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     stEnv.authorityID,
		PayloadType:     "nerv.v1.CancelTurnRequest",
		Payload:         badCancelBytes,
	})
	featRes, featErr := stEnv.nodeInst.Transport.ControlBus().Submit(ctx, fmt.Sprintf("nerv.%s.ingress.cancel_turn.%s", stEnv.authorityID, stEnv.nodeID), &nervv1.SignedIntent{
		ProtocolVersion:   "v1",
		OpKey:             &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "owner-alice", TargetScope: stEnv.authorityID + "/agent/" + stEnv.workerID, OpId: "op-cancel-bad-feat"},
		RawEnvelopeBytes:  rawCancelEnv,
		TargetAuthorityId: stEnv.authorityID,
	})
	rejectedUnsupported := (featErr != nil && spi.ErrorCodeOf(featErr) == nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE) ||
		(featRes != nil && featRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED &&
			featRes.GetErrorCode() == nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE)
	if !rejectedUnsupported {
		t.Fatalf("P1-14 违例：CancelTurn 内层未知 RequiredFeatures 必须返 UNSUPPORTED_REQUIRED_FEATURE，实际: res=%+v err=%v", featRes, featErr)
	}
}

// TestRound6AuditRegressionsBlindRoomLeakClaimTakeoverDecideConflictAndDMDelimiter 验证第 6 轮审计（#142）全部红线：
// 1) R6-P0-01：盲交房间 COMMITTING 期间严禁回显或经 ControlBus 广播明文/唤醒未交卷 Worker，仅 REVEAL_ROUND 翻面后才投递；
// 2) R5-P0-01：SendDirectMessage 含逗号/分号/空白/通配符的歧义收件人必须硬拒且绝不唤醒第三方 Worker；
// 3) NEW-P0-01：失主僵尸 CLAIMED 占位可通过同键重试或重启 CAS 接管续跑，绝不卡死 5 秒返回 UNKNOWN；
// 4) R6-P1-01：DecideCard 同 OpKey 改 decision_option_id（deny -> allow_once）必报 IDEMPOTENCY_CONFLICT；
// 5) R5-P1-01：即使投递游标丢失（模拟 ControlBus + pending KV 双失败后重启），Hub 重启对账循环仍从 AuthorityLog 自动补发！
func TestRound6AuditRegressionsBlindRoomLeakClaimTakeoverDecideConflictAndDMDelimiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1) R6-P0-01 & R5-P0-01：在真实 Standalone 环境（含真实 SDK Worker）中验证盲交隔离与 DM 分隔符硬拒
	stEnv := newStandaloneSkeletonEnv(t).(*skeletonAppEnv)
	if _, err := stEnv.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: false}); err != nil {
		t.Fatalf("ParkWorker 失败: %v", err)
	}
	if err := stEnv.CompleteWorkerTurn(ctx); err != nil {
		t.Fatalf("CompleteWorkerTurn 失败: %v", err)
	}
	preRec, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)

	// 订阅生产 ControlBus 广播主题以直接监测任何明文泄漏
	auditSub, err := stEnv.nodeInst.Transport.ControlBus().SubscribeControl(ctx, "audit-r6-blind", "nerv.ctl.broadcast.scope_delivery")
	if err != nil {
		t.Fatalf("订阅广播审计主题失败: %v", err)
	}
	defer auditSub.Close()

	var bcastMu sync.Mutex
	var bcastBodies []string
	go func() {
		for msg := range auditSub.Events() {
			var bm nervv1.BoardMessage
			if proto.Unmarshal(msg.Envelope.GetPayload(), &bm) == nil {
				bcastMu.Lock()
				bcastBodies = append(bcastBodies, bm.GetBody())
				bcastMu.Unlock()
			}
		}
	}()

	// 1a) 创建盲交房间并开盲评轮次（COMMITTING），在 COMMITTING 阶段提交带 @worker-1 点名的秘密明文
	createRoomReq := connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "coordinator", TargetScope: stEnv.authorityID + "/room", OpId: "op-r6-blind-room-start"},
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "room-r6-blind",
			Topic:          "R6 Blind Audit Room",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{
					ParticipantId: "coordinator",
					Principal:     &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "coordinator", OwnerId: stEnv.ownerID},
					Role:          nervv1.RoomRole_ROOM_ROLE_MODERATOR,
				},
				{
					ParticipantId: stEnv.workerID,
					Principal:     &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, SubjectId: stEnv.workerID, OwnerId: stEnv.ownerID},
					Role:          nervv1.RoomRole_ROOM_ROLE_VOTER,
				},
			},
		},
	})
	createRoomReq.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	createRoomReq.Header().Set("X-Nerv-Subject", "coordinator")
	createRoomReq.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	roomResp, err := stEnv.collabCli.CreateRoom(ctx, createRoomReq)
	if err != nil {
		t.Fatalf("CreateRoom(room_blind_round) 失败: %v", err)
	}
	roomScope := roomResp.Msg.GetRoomScopeRef()
	roomStable, _ := spi.StableScopeFromURI(roomScope)

	openRoundReq := connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "coordinator", TargetScope: roomStable, OpId: "op-r6-blind-open-r1"},
		RoomScopeRef: roomScope,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
		Round:        1,
		RoundSpec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			PromptRef:   "r6-blind-prompt",
			Voters:      []string{"coordinator", stEnv.workerID},
			MinQuorum:   1,
			Deadline:    timestamppb.New(time.Now().Add(5 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	})
	openRoundReq.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	openRoundReq.Header().Set("X-Nerv-Subject", "coordinator")
	openRoundReq.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	if openResp, err := stEnv.collabCli.ControlRoom(ctx, openRoundReq); err != nil || openResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ControlRoom(OPEN_ROUND) 失败: resp=%+v err=%v", openResp, err)
	}

	const secretBlindBody = "SECRET_BLIND_COMMIT_ALPHA_R6"
	blindPostReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "coordinator", TargetScope: roomStable, OpId: "op-r6-blind-commit-1"},
		ScopeRef:         roomScope,
		Intent:           nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
		Body:             secretBlindBody,
		ExplicitMentions: []string{stEnv.workerID},
		Round:            1,
	})
	blindPostReq.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	blindPostReq.Header().Set("X-Nerv-Subject", "coordinator")
	blindPostReq.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	blindPostResp, err := stEnv.collabCli.PostMessage(ctx, blindPostReq)
	if err != nil || blindPostResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("盲交提交失败: resp=%+v err=%v", blindPostResp, err)
	}
	if blindPostResp.Msg.GetMessage() != nil && blindPostResp.Msg.GetMessage().GetBody() != "" {
		t.Fatalf("R6-P0-01 违例：盲交 COMMITTING 期间 PostMessageResponse 严禁回显明文！实际: %+v", blindPostResp.Msg.GetMessage())
	}

	time.Sleep(300 * time.Millisecond)
	bcastMu.Lock()
	for _, body := range bcastBodies {
		if strings.Contains(body, secretBlindBody) {
			bcastMu.Unlock()
			t.Fatalf("R6-P0-01 违例：盲交 COMMITTING 期间明文被广播到 ControlBus！body=%q", body)
		}
	}
	bcastMu.Unlock()
	expBlind, _ := stEnv.nodeInst.Runtime.Runner.Explain(ctx, stEnv.workerID)
	recBlind, _ := stEnv.nodeInst.Runtime.Runner.GetAgent(ctx, stEnv.workerID)
	if expBlind.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || expBlind.GetTurnOpen() || recBlind.LastClosedTurnID != preRec.LastClosedTurnID {
		t.Fatalf("R6-P0-01 违例：盲交 COMMITTING 期间唤醒了未交卷的 worker-1！state=%v turn_open=%v", expBlind.GetRuntimeState(), expBlind.GetTurnOpen())
	}

	// 1b) 管理员强制翻面（REVEAL_ROUND）后，已揭晓正文必须经 ControlBus 广播且 ReadMessages 可见！
	revReq := connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "coordinator", TargetScope: roomStable, OpId: "op-r6-blind-reveal-1"},
		RoomScopeRef: roomScope,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND,
		Round:        1,
	})
	revReq.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
	revReq.Header().Set("X-Nerv-Subject", "coordinator")
	revReq.Header().Set("X-Nerv-Owner", stEnv.ownerID)
	if revResp, err := stEnv.collabCli.ControlRoom(ctx, revReq); err != nil || revResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ControlRoom(REVEAL_ROUND) 失败: resp=%+v err=%v", revResp, err)
	}
	revealedObserved := false
	dlRev := time.Now().Add(4 * time.Second)
	for time.Now().Before(dlRev) {
		bcastMu.Lock()
		for _, body := range bcastBodies {
			if body == secretBlindBody {
				revealedObserved = true
				break
			}
		}
		bcastMu.Unlock()
		if revealedObserved {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !revealedObserved {
		t.Fatal("R6-P0-01 违例：REVEAL_ROUND 翻面后未观测到已揭晓盲稿正文的权威广播")
	}

	// 2) R5-P0-01：SendDirectMessage 含逗号/分号/空白/通配符的收件人必须硬拒，且绝不唤醒 worker-1！
	for idx, badTo := range []string{"coordinator,worker-1", "coordinator;worker-1", "worker-1 *", "coordinator/worker-1"} {
		badDM := connect.NewRequest(&nervv1.SendDirectMessageRequest{
			OpKey:   &nervv1.OpKey{Issuer: stEnv.authorityID, SubjectId: "owner-alice", TargetScope: stEnv.authorityID + "/swarm/swarm-e2e", OpId: fmt.Sprintf("op-r6-bad-dm-%d", idx)},
			SwarmId: "swarm-e2e",
			To:      badTo,
			Body:    "INJECTED_DM_SHOULD_FAIL",
		})
		badDM.Header().Set("X-Nerv-Issuer", stEnv.authorityID)
		badDM.Header().Set("X-Nerv-Subject", "owner-alice")
		badDM.Header().Set("X-Nerv-Owner", stEnv.ownerID)
		if _, err := stEnv.collabCli.SendDirectMessage(ctx, badDM); err == nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("R5-P0-01 违例：非法 DM 目标 %q 必须被 CodeInvalidArgument 硬拒，实际 err=%v", badTo, err)
		}
	}
	time.Sleep(200 * time.Millisecond)
	expAfterBadDM, _ := stEnv.nodeInst.Runtime.Runner.Explain(ctx, stEnv.workerID)
	if expAfterBadDM.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || expAfterBadDM.GetTurnOpen() {
		t.Fatalf("R5-P0-01 违例：非法逗号/通配符私信绝不可唤醒 worker-1！state=%v turn_open=%v", expAfterBadDM.GetRuntimeState(), expAfterBadDM.GetTurnOpen())
	}

	// 3) NEW-P0-01（僵尸 CLAIMED 占位接管）、R6-P1-01（DecideCard 同键异参冲突）与 R5-P1-01（重启权威流对账补发）
	hubData := t.TempDir()
	hubCfg := app.CommonFlags{
		DataDir:        hubData,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r6",
		AuthorityName:  "R6 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}
	hub1, err := app.StartHub(ctx, hubCfg)
	if err != nil {
		t.Fatalf("启动 R6 Hub 失败: %v", err)
	}
	swCli1 := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 8 * time.Second}, hub1.ListenURL)
	inboxCli1 := nervv1connect.NewInboxServiceClient(&http.Client{Timeout: 8 * time.Second}, hub1.ListenURL)
	collabCli1 := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 8 * time.Second}, hub1.ListenURL)

	// 3a) NEW-P0-01：预置过期僵尸 CLAIMED 占位 -> 同键重试必须立刻 CAS 接管完成 STOP（严禁卡 5 秒返 UNKNOWN）！
	zombieOp := &nervv1.OpKey{Issuer: "hub-r6", SubjectId: "owner-alice", TargetScope: "hub-r6/stop", OpId: "op-r6-zombie-stop"}
	zombieReq := &nervv1.EmergencyStopRequest{OpKey: zombieOp, AgentId: "ag-z", Reason: "zombie takeover"}
	zombieReqPB, _ := proto.Marshal(zombieReq)
	zombieKVKey := base64.RawURLEncoding.EncodeToString([]byte("hub-r6|owner-alice|hub-r6/stop|op-r6-zombie-stop"))
	zombieClaimJSON, _ := json.Marshal(map[string]any{
		"state":                    "CLAIMED",
		"owner_token":              "dead-owner-1",
		"claim_expires_at_unix_ns": time.Now().Add(-1 * time.Second).UnixNano(),
		"stop_request_pb":          zombieReqPB,
	})
	if _, err := hub1.Transport.KVStore().Create(ctx, "nerv_control_ops", zombieKVKey, zombieClaimJSON); err != nil {
		t.Fatalf("写入僵尸 CLAIMED 占位失败: %v", err)
	}
	startTakeover := time.Now()
	zResp, err := swCli1.EmergencyStop(ctx, connect.NewRequest(zombieReq))
	if err != nil || zResp.Msg.GetStopEpoch() != 1 || zResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-01 违例：僵尸 CLAIMED 占位接管失败: resp=%+v err=%v", zResp, err)
	}
	if elapsed := time.Since(startTakeover); elapsed > 2*time.Second {
		t.Fatalf("NEW-P0-01 违例：过期僵尸占位应立即 CAS 接管而非卡死等待，耗时=%v", elapsed)
	}

	// 3b) R6-P1-01：DecideCard 同 OpKey 同决定幂等，改 decision_option_id（deny -> allow_once）必报 IDEMPOTENCY_CONFLICT！
	openEv := &nervv1.CardOpenedEvent{
		CardId:       "card-r6-idem",
		CardRev:      1,
		OwnerId:      "owner-alice",
		AuthorityId:  "hub-r6",
		TargetNodeId: "node-r6",
		ActionType:   "native_permission",
	}
	rawOpen, _ := proto.Marshal(openEv)
	_ = hub1.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-r6", &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1", AuthorityId: "hub-r6", PayloadType: "nerv.v1.CardOpenedEvent", Payload: rawOpen,
	})
	var openCard *nervv1.PendingConfirmationCard
	dlCard := time.Now().Add(4 * time.Second)
	for time.Now().Before(dlCard) {
		if r, err := inboxCli1.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r6-idem"})); err == nil {
			openCard = r.Msg.GetCard()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if openCard == nil {
		t.Fatal("等待 card-r6-idem 开卡超时")
	}
	decOp := &nervv1.OpKey{Issuer: "hub-r6", SubjectId: "owner-alice", TargetScope: "hub-r6/card", OpId: "op-r6-dec-1"}
	decDeny := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            decOp,
		CardId:           "card-r6-idem",
		ExpectedCardRev:  1,
		ActionDigest:     openCard.GetActionDigest(),
		DecisionOptionId: "deny",
	})
	decDeny.Header().Set("X-Nerv-Owner", "owner-alice")
	if r, err := inboxCli1.DecideCard(ctx, decDeny); err != nil || r.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
		t.Fatalf("DecideCard(deny) 失败: resp=%+v err=%v", r, err)
	}
	// 同 OpKey 同决定重放 -> 幂等 ACCEPTED
	decDenyReplay := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            decOp,
		CardId:           "card-r6-idem",
		ExpectedCardRev:  1,
		ActionDigest:     openCard.GetActionDigest(),
		DecisionOptionId: "deny",
	})
	decDenyReplay.Header().Set("X-Nerv-Owner", "owner-alice")
	if r, err := inboxCli1.DecideCard(ctx, decDenyReplay); err != nil || r.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("DecideCard 同键同决定重放应幂等 ACCEPTED: resp=%+v err=%v", r, err)
	}
	// 同 OpKey 改决定 deny -> allow_once -> 必报 CodeAlreadyExists (IDEMPOTENCY_CONFLICT)！
	decConflict := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            decOp,
		CardId:           "card-r6-idem",
		ExpectedCardRev:  1,
		ActionDigest:     openCard.GetActionDigest(),
		DecisionOptionId: "allow_once",
	})
	decConflict.Header().Set("X-Nerv-Owner", "owner-alice")
	if r, err := inboxCli1.DecideCard(ctx, decConflict); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("R6-P1-01 违例：DecideCard 同 OpKey 改 decision_option_id 必须返回 CodeAlreadyExists(IDEMPOTENCY_CONFLICT)！实际 resp=%+v err=%v", r, err)
	}

	// 3c) NEW-P0-01 重启强接管 + R5-P1-01 重启权威流对账补发：
	// 在 hub1 中先写入一条公开消息并刻意删掉投递游标（模拟 ControlBus + pending KV 双写失败），再写入一条未过期 CLAIMED STOP，重启 Hub！
	reconScope := "board://hub-r6/sw-recon/1"
	reconStable, _ := spi.StableScopeFromURI(reconScope)
	pReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: "hub-r6", SubjectId: "owner-alice", TargetScope: reconStable, OpId: "op-r6-recon-msg-1"},
		ScopeRef: reconScope,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "R5_P1_01_RECONCILE_SURVIVES_DUAL_FAILURE",
	})
	pReq.Header().Set("X-Nerv-Issuer", "hub-r6")
	pReq.Header().Set("X-Nerv-Subject", "owner-alice")
	pReq.Header().Set("X-Nerv-Owner", "owner-alice")
	if _, err := collabCli1.PostMessage(ctx, pReq); err != nil {
		t.Fatalf("提交待对账权威消息失败: %v", err)
	}
	cursorKey := base64.RawURLEncoding.EncodeToString([]byte(reconScope))
	_ = hub1.Transport.KVStore().Delete(ctx, "nerv_delivery_cursors", cursorKey, 0)

	crashStopOp := &nervv1.OpKey{Issuer: "hub-r6", SubjectId: "owner-alice", TargetScope: "hub-r6/stop", OpId: "op-r6-crash-stop"}
	crashStopReq := &nervv1.EmergencyStopRequest{OpKey: crashStopOp, AgentId: "ag-crash", Reason: "hub crash mid claim"}
	crashStopReqPB, _ := proto.Marshal(crashStopReq)
	crashKVKey := base64.RawURLEncoding.EncodeToString([]byte("hub-r6|owner-alice|hub-r6/stop|op-r6-crash-stop"))
	crashClaimJSON, _ := json.Marshal(map[string]any{
		"state":                    "CLAIMED",
		"owner_token":              "crashed-hub-1",
		"claim_expires_at_unix_ns": time.Now().Add(30 * time.Second).UnixNano(),
		"stop_request_pb":          crashStopReqPB,
	})
	if _, err := hub1.Transport.KVStore().Create(ctx, "nerv_control_ops", crashKVKey, crashClaimJSON); err != nil {
		t.Fatalf("写入重启待接管 CLAIMED 失败: %v", err)
	}
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 R6 Hub1 失败: %v", err)
	}

	hub2, err := app.StartHub(ctx, hubCfg)
	if err != nil {
		t.Fatalf("重启 R6 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())

	// 重启后：1) 未过期 CLAIMED STOP 必须被 forceTakeover=true 立即补发推进至 PUBLISHED（LookupOperation 返 ACCEPTED）；
	diagCli2 := nervv1connect.NewDiagnosticServiceClient(&http.Client{Timeout: 5 * time.Second}, hub2.ListenURL)
	lkReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: crashStopOp})
	lkReq.Header().Set("X-Nerv-Issuer", "hub-r6")
	lkReq.Header().Set("X-Nerv-Subject", "owner-alice")
	lkReq.Header().Set("X-Nerv-Owner", "owner-alice")
	lkResp, err := diagCli2.LookupOperation(ctx, lkReq)
	if err != nil || lkResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-01 违例：Hub 重启后未完成 CLAIMED STOP 必须被自动强接管并收敛为 ACCEPTED，实际 resp=%+v err=%v", lkResp, err)
	}
	// 重启后：2) 缺失投递游标的权威流消息必须被 reconcileAuthorityDeliveries 自动补发并恢复游标 seq>=1！
	curEntry, err := hub2.Transport.KVStore().Get(ctx, "nerv_delivery_cursors", cursorKey)
	if err != nil || len(curEntry.Value) != 8 {
		t.Fatalf("R5-P1-01 违例：Hub 重启后 reconcileAuthorityDeliveries 未恢复权威流投递游标: entry=%+v err=%v", curEntry, err)
	}
}

// TestRound7AuditRegressionsLegacyCardAndCrossSwarmDM 验证第 7 轮终审（#152）归属 @gateway-cli 的黑盒红线：
// 1) 跨群 DM（sw-other 发给属 swarm-e2e 的 worker-1）：Standalone 与 DualProcess 双模式写入口硬拒 + Node 消费泵纵深拦截零唤醒；
// 2) R6-P1-01 历史升级旧已决卡（缺失 DecideIntentDigest）：有 PendingDispatch 时回算比对（异参硬拒 IDEMPOTENCY_CONFLICT，同参放行），
//    无 PendingDispatch 且无法证明意图一致时保守 fail-closed 硬拒 IDEMPOTENCY_CONFLICT！
func TestRound7AuditRegressionsLegacyCardAndCrossSwarmDM(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1) 跨群 DM 负测（Standalone + DualProcess 双模式）
	nervdBin := buildNervdForDualE2E(t)
	for _, tc := range []struct {
		name string
		mode harness.ClusterMode
	}{
		{name: "standalone", mode: harness.ModeStandalone},
		{name: "dual_process", mode: harness.ModeDualProcess},
	} {
		t.Run("CrossSwarmDM_"+tc.name, func(t *testing.T) {
			env := newSkeletonEnv(t, tc.mode, nervdBin)
			if _, err := env.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: false}); err != nil {
				t.Fatalf("ParkWorker 失败: %v", err)
			}
			if err := env.CompleteWorkerTurn(ctx); err != nil {
				t.Fatalf("CompleteWorkerTurn 失败: %v", err)
			}
			// 等待 Agent 放置记录同步到 Hub KV（双进程下约 100ms）
			time.Sleep(250 * time.Millisecond)
			preRec, _ := env.nodeInst.Runtime.Runner.GetAgent(ctx, env.workerID)

			// 1a) 公开 RPC 跨群 DM（SwarmId="sw-other"，但 worker-1 属 "swarm-e2e"）必须被拒且绝不唤醒！
			crossDM := connect.NewRequest(&nervv1.SendDirectMessageRequest{
				OpKey:   &nervv1.OpKey{Issuer: env.authorityID, SubjectId: env.ownerID, TargetScope: env.authorityID + "/swarm/sw-other", OpId: "op-r7-cross-dm-" + tc.name},
				SwarmId: "sw-other",
				To:      env.workerID,
				Body:    "CROSS_SWARM_DM_MUST_NOT_WAKE",
			})
			crossDM.Header().Set("X-Nerv-Issuer", env.authorityID)
			crossDM.Header().Set("X-Nerv-Subject", env.ownerID)
			crossDM.Header().Set("X-Nerv-Owner", env.ownerID)
			if resp, err := env.collabCli.SendDirectMessage(ctx, crossDM); err == nil {
				t.Fatalf("跨群 DM 应在写入口被拒，实际返回成功: %+v", resp)
			}

			// 1b) 纵深防御：即使绕过 Hub 直接往 ControlBus 注入 sw-other 的 DM 广播，Node 投递泵也必须强验 SwarmId 不匹配而丢弃！
			forgedBM := &nervv1.BoardMessage{
				Ref: &nervv1.EventRef{
					StreamKey: &nervv1.StreamKey{
						AuthorityId: env.authorityID,
						ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
						ScopeId:     "sw-other",
						HomeEpoch:   1,
					},
					Seq: 99,
				},
				ScopeRef:         fmt.Sprintf("board://%s/sw-other/1", env.authorityID),
				From:             env.ownerID,
				Body:             "FORGED_CROSS_SWARM_DM_DIRECT_BUS",
				ExplicitMentions: []string{env.workerID},
			}
			rawBM, _ := proto.Marshal(forgedBM)
			_ = env.nodeInst.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.broadcast.scope_delivery", &nervv1.CanonicalEnvelope{
				ProtocolVersion: "v1",
				AuthorityId:     env.authorityID,
				SubjectSubpath:  "dm",
				Meta: map[string]string{
					"msg_kind":               "dm",
					"direct_recipients_json": fmt.Sprintf(`[%q]`, env.workerID),
				},
				PayloadType: "nerv.v1.BoardMessage",
				Payload:     rawBM,
			})

			time.Sleep(300 * time.Millisecond)
			exp, _ := env.nodeInst.Runtime.Runner.Explain(ctx, env.workerID)
			afterRec, _ := env.nodeInst.Runtime.Runner.GetAgent(ctx, env.workerID)
			if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || exp.GetTurnOpen() || afterRec.LastClosedTurnID != preRec.LastClosedTurnID {
				t.Fatalf("跨群 DM 违例：sw-other 私信唤醒了属 swarm-e2e 的 worker-1！state=%v turn_open=%v", exp.GetRuntimeState(), exp.GetTurnOpen())
			}
		})
	}

	// 2) R6-P1-01：第 6 轮旧已决卡升级缺失 DecideIntentDigest 的回算比对与保守硬拒
	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r7",
		AuthorityName:  "R7 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R7 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	inboxCli := nervv1connect.NewInboxServiceClient(&http.Client{Timeout: 5 * time.Second}, hub.ListenURL)
	openEv := &nervv1.CardOpenedEvent{
		CardId:       "card-r7-legacy",
		CardRev:      1,
		OwnerId:      "owner-alice",
		AuthorityId:  "hub-r7",
		TargetNodeId: "node-r7",
		ActionType:   "native_permission",
		ActionDigest: []byte("digest-r7-legacy"),
	}
	rawOpen, _ := proto.Marshal(openEv)
	_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-r7", &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1", AuthorityId: "hub-r7", PayloadType: "nerv.v1.CardOpenedEvent", Payload: rawOpen,
	})
	var openCard *nervv1.PendingConfirmationCard
	dl := time.Now().Add(4 * time.Second)
	for time.Now().Before(dl) {
		if r, gErr := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: "card-r7-legacy"})); gErr == nil {
			openCard = r.Msg.GetCard()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if openCard == nil {
		t.Fatal("等待 card-r7-legacy 开卡超时")
	}

	decOp := &nervv1.OpKey{Issuer: "hub-r7", SubjectId: "owner-alice", TargetScope: "hub-r7/card", OpId: "op-r7-legacy-dec"}
	decDeny := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            decOp,
		CardId:           "card-r7-legacy",
		ExpectedCardRev:  1,
		ActionDigest:     openCard.GetActionDigest(),
		DecisionOptionId: "deny",
	})
	decDeny.Header().Set("X-Nerv-Owner", "owner-alice")
	if r, err := inboxCli.DecideCard(ctx, decDeny); err != nil || r.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
		t.Fatalf("DecideCard(deny) 失败: resp=%+v err=%v", r, err)
	}

	// 2a) 第 9 轮 R6-P1-01：历史升级记录只要缺失 decide_intent_digest（无论是否留有 pending_dispatch，均无法证明原请求 expected_card_rev 是 0 还是 1），
	// 四态（allow_once@1 / deny@2 / deny@0 / deny@1）一律保守硬拒 CodeAlreadyExists(IDEMPOTENCY_CONFLICT) 且绝不重发旧信封！
	entry, err := hub.Transport.KVStore().Get(ctx, "nerv_cards", "card-r7-legacy")
	if err != nil {
		t.Fatalf("读取 nerv_cards 失败: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(entry.Value, &rawMap); err != nil {
		t.Fatalf("解析 card KV JSON 失败: %v", err)
	}
	delete(rawMap, "decide_intent_digest")
	delete(rawMap, "decision_option_id")
	delete(rawMap, "decided_open_card_rev")
	legacyWithPending, _ := json.Marshal(rawMap)
	if _, err := hub.Transport.KVStore().Update(ctx, "nerv_cards", "card-r7-legacy", legacyWithPending, entry.Revision); err != nil {
		t.Fatalf("写入历史升级格式卡片失败: %v", err)
	}
	for _, tc := range []struct {
		name string
		opt  string
		rev  uint64
	}{
		{name: "allow_once@1", opt: "allow_once", rev: 1},
		{name: "deny@2", opt: "deny", rev: 2},
		{name: "deny@0", opt: "deny", rev: 0},
		{name: "deny@1", opt: "deny", rev: 1},
	} {
		conflictReq := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            decOp,
			CardId:           "card-r7-legacy",
			ExpectedCardRev:  tc.rev,
			ActionDigest:     openCard.GetActionDigest(),
			DecisionOptionId: tc.opt,
		})
		conflictReq.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, conflictReq); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatalf("R6-P1-01 违例：缺摘要历史记录重放(%s)必须保守硬拒 CodeAlreadyExists，实际 resp=%+v err=%v", tc.name, r, err)
		}
	}

	// 2b) 本版新卡首请省略版本（deny@0）与指定版本（deny@1）双正反向精确判定：
	for _, cardTC := range []struct {
		cardID     string
		initRev    uint64
		sameRev    uint64
		diffRevs   []uint64
	}{
		{cardID: "card-r9-omit-rev", initRev: 0, sameRev: 0, diffRevs: []uint64{1, 2}},
		{cardID: "card-r9-explicit-rev", initRev: 1, sameRev: 1, diffRevs: []uint64{0, 2}},
	} {
		rawO, _ := proto.Marshal(&nervv1.CardOpenedEvent{
			CardId: cardTC.cardID, CardRev: 1, OwnerId: "owner-alice", AuthorityId: "hub-r7",
			TargetNodeId: "node-r7", ActionType: "native_permission", ActionDigest: []byte("d-" + cardTC.cardID),
		})
		_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-r7", &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1", AuthorityId: "hub-r7", PayloadType: "nerv.v1.CardOpenedEvent", Payload: rawO,
		})
		var c *nervv1.PendingConfirmationCard
		dl2 := time.Now().Add(4 * time.Second)
		for time.Now().Before(dl2) {
			if r, gErr := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardTC.cardID})); gErr == nil {
				c = r.Msg.GetCard()
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if c == nil {
			t.Fatalf("等待 %s 开卡超时", cardTC.cardID)
		}
		opK := &nervv1.OpKey{Issuer: "hub-r7", SubjectId: "owner-alice", TargetScope: "hub-r7/card", OpId: "op-" + cardTC.cardID}
		initReq := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey: opK, CardId: cardTC.cardID, ExpectedCardRev: cardTC.initRev, ActionDigest: c.GetActionDigest(), DecisionOptionId: "deny",
		})
		initReq.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, initReq); err != nil || r.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
			t.Fatalf("%s 首请(rev=%d) 失败: resp=%+v err=%v", cardTC.cardID, cardTC.initRev, r, err)
		}
		// 同参重放 -> 幂等 ACCEPTED
		sameReq := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey: opK, CardId: cardTC.cardID, ExpectedCardRev: cardTC.sameRev, ActionDigest: c.GetActionDigest(), DecisionOptionId: "deny",
		})
		sameReq.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, sameReq); err != nil || r.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("%s 同参重放(rev=%d) 应幂等 ACCEPTED: resp=%+v err=%v", cardTC.cardID, cardTC.sameRev, r, err)
		}
		// 异版本或异选项重放 -> 必报 CodeAlreadyExists
		for _, dr := range cardTC.diffRevs {
			badReq := connect.NewRequest(&nervv1.DecideCardRequest{
				OpKey: opK, CardId: cardTC.cardID, ExpectedCardRev: dr, ActionDigest: c.GetActionDigest(), DecisionOptionId: "deny",
			})
			badReq.Header().Set("X-Nerv-Owner", "owner-alice")
			if r, err := inboxCli.DecideCard(ctx, badReq); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
				t.Fatalf("%s 异版本重放(init=%d, retry=%d) 必须报 CodeAlreadyExists: resp=%+v err=%v", cardTC.cardID, cardTC.initRev, dr, r, err)
			}
		}
		badOpt := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey: opK, CardId: cardTC.cardID, ExpectedCardRev: cardTC.sameRev, ActionDigest: c.GetActionDigest(), DecisionOptionId: "allow_once",
		})
		badOpt.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, badOpt); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatalf("%s 异选项重放必须报 CodeAlreadyExists: resp=%+v err=%v", cardTC.cardID, r, err)
		}
	}

	// 2c) 第 10 轮 R6-P1-01：同一完整 OpKey 仅换 card_id（等摘要与不同摘要双场景）必须硬拒 IDEMPOTENCY_CONFLICT，
	// 且第二张卡严禁被改写为 DECIDED@2（保持 OPEN@1）！
	for _, crossTC := range []struct {
		name    string
		cardA   string
		cardB   string
		digestA []byte
		digestB []byte
		opID    string
	}{
		{name: "equal_digest", cardA: "card-r10-eq-a", cardB: "card-r10-eq-b", digestA: []byte("same-digest-r10"), digestB: []byte("same-digest-r10"), opID: "op-r10-cross-eq"},
		{name: "diff_digest", cardA: "card-r10-df-a", cardB: "card-r10-df-b", digestA: []byte("digest-r10-a"), digestB: []byte("digest-r10-b"), opID: "op-r10-cross-df"},
	} {
		for _, pair := range []struct {
			id  string
			dig []byte
		}{{crossTC.cardA, crossTC.digestA}, {crossTC.cardB, crossTC.digestB}} {
			rawO, _ := proto.Marshal(&nervv1.CardOpenedEvent{
				CardId: pair.id, CardRev: 1, OwnerId: "owner-alice", AuthorityId: "hub-r7",
				TargetNodeId: "node-r7", ActionType: "native_permission", ActionDigest: pair.dig,
			})
			_ = hub.Transport.ControlBus().PublishControl(ctx, "nerv.ctl.card.open.node-r7", &nervv1.CanonicalEnvelope{
				ProtocolVersion: "v1", AuthorityId: "hub-r7", PayloadType: "nerv.v1.CardOpenedEvent", Payload: rawO,
			})
			dlOpen := time.Now().Add(4 * time.Second)
			found := false
			for time.Now().Before(dlOpen) {
				if _, gErr := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: pair.id})); gErr == nil {
					found = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !found {
				t.Fatalf("等待 %s 开卡超时", pair.id)
			}
		}

		sharedKey := &nervv1.OpKey{Issuer: "hub-r7", SubjectId: "owner-alice", TargetScope: "hub-r7/card", OpId: crossTC.opID}
		reqA := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey: sharedKey, CardId: crossTC.cardA, ExpectedCardRev: 1, ActionDigest: crossTC.digestA, DecisionOptionId: "deny",
		})
		reqA.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, reqA); err != nil || r.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
			t.Fatalf("%s 首卡决定失败: resp=%+v err=%v", crossTC.name, r, err)
		}

		// 用完全相同的 OpKey 决定第二张卡 -> 必须硬拒 CodeAlreadyExists，且第二张卡必须保持 OPEN@1！
		reqB := connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey: sharedKey, CardId: crossTC.cardB, ExpectedCardRev: 1, ActionDigest: crossTC.digestB, DecisionOptionId: "deny",
		})
		reqB.Header().Set("X-Nerv-Owner", "owner-alice")
		if r, err := inboxCli.DecideCard(ctx, reqB); err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
			t.Fatalf("第 10 轮 R6-P1-01 违例(%s)：同完整 OpKey 跨卡重用必须报 CodeAlreadyExists！实际 resp=%+v err=%v", crossTC.name, r, err)
		}
		cardBResp, err := inboxCli.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: crossTC.cardB}))
		if err != nil || cardBResp.Msg.GetCard().GetState() != nervv1.CardState_CARD_STATE_OPEN || cardBResp.Msg.GetCard().GetCardRev() != 1 {
			t.Fatalf("第 10 轮 R6-P1-01 违例(%s)：被拒的第二张卡绝不可被改写！实际 state=%v rev=%d err=%v",
				crossTC.name, cardBResp.Msg.GetCard().GetState(), cardBResp.Msg.GetCard().GetCardRev(), err)
		}
	}
}
