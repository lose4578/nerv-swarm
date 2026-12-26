package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/testkit/harness"
	"google.golang.org/protobuf/proto"
)

// submitObserveDriver 仅做只读旁路观测：记录生产投递泵实际交给真实 sdk.Driver.SubmitTurn 的 DeliveryFrame，
// 绝不替代或拦截任何生产投递、驱动事实泵与执行逻辑。
type submitObserveDriver struct {
	spi.HarnessDriver
	mu        sync.Mutex
	lastFrame *nervv1.DeliveryFrame
}

func (d *submitObserveDriver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame != nil {
		d.mu.Lock()
		d.lastFrame = proto.Clone(frame).(*nervv1.DeliveryFrame)
		d.mu.Unlock()
	}
	return d.HarnessDriver.SubmitTurn(ctx, h, key, frame)
}

func (d *submitObserveDriver) LastDeliveredFrame() *nervv1.DeliveryFrame {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lastFrame == nil {
		return nil
	}
	return proto.Clone(d.lastFrame).(*nervv1.DeliveryFrame)
}

// realGateW0Env 以 100% 生产级闭环实现 Gate W0 双形态真实验收（彻底消除 NEW-P1-02）：
//   - 零 FakeDriver、零测试投递轮询器、零测试事实泵协程：完全依赖 internal/app 内置生产投递泵
//     （runNodeScopeDeliveryPump）与 M4 Runner 内置生产事实流泵（AutoStreamFacts: true）自动驱动状态机；
//   - 真实独立 OS `nervd holder` 守护进程（WithHolderBinary + UseHolder=true）+ 真实受管 SDK Worker 子进程
//     （Linux 内核 /proc 同时核验 Worker PID 与其独立 `nervd holder` 父进程 PID，并在 STOP/清理后核验双双收敛退出零残留）；
//   - 真实本地 MCP HTTP 端点 `/mcp/v1/worker` 执行 `swarm_park`；
//   - 真实 live `Runner.GetAgent` / `Runner.Explain` 黑盒采样全部观测字段（零硬编码 WORKING/true/waitGen）；
//   - 直接读真实 JetStream 原始 AuthorityLog 按完整 4 元组 OpKey 核验幂等提交计数 == 1；
//   - CancelTurn 与 EmergencyStop 全部经真实 Hub ConnectRPC 入口跨进程下发验收。
type realGateW0Env struct {
	t           *testing.T
	mode        harness.ClusterMode
	dBin        string
	authorityID string
	nodeID      string
	ownerID     string
	scopeRef    string
	workerID    string

	hubURL     string
	hubProc    *harness.ManagedProcess
	hubNATSURL string
	hubLeafURL string

	nodeCfg   app.CommonFlags
	nodeInst  *app.NodeInstance
	sdkDriver *sdk.Driver
	obsDriver *submitObserveDriver
	handle    spi.Handle

	hubSwarmCli nervv1connect.SwarmServiceClient
	collabCli   nervv1connect.CollabServiceClient
	inboxCli    nervv1connect.InboxServiceClient
	diagCli     nervv1connect.DiagnosticServiceClient

	mu               sync.Mutex
	lastParkEndpoint string
	preParkTurnID    string
	lastDroppedOpKey *nervv1.OpKey
	childPID         int32
	holderPID        int32
}

var _ harness.CancelEffectObserver = (*realGateW0Env)(nil)

func newRealGateW0Env(t *testing.T, mode harness.ClusterMode, dBin string) harness.SkeletonEnv {
	t.Helper()
	ctx := context.Background()

	authorityID := "hub-e2e"
	nodeID := "node-real-w0"
	ownerID := "owner-alice"
	workerID := "worker-1"
	scopeRef := fmt.Sprintf("board://%s/swarm-real-w0/1", authorityID)

	env := &realGateW0Env{
		t:           t,
		mode:        mode,
		dBin:        dBin,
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
		seqPass := "real-w0-pass"

		proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
			Name:   "nervd-hub-real-w0",
			Binary: dBin,
			Args: []string{
				"hub",
				"--data-dir", hubData,
				"--listen", hubAddr,
				"--nats-listen", natsAddr,
				"--leaf-listen", leafAddr,
				"--nats-user", seqUser,
				"--nats-pass", seqPass,
				"--authority-id", authorityID,
				"--authority-name", "Real Gate W0 Hub",
				"--node-id", "hub-real-proc",
				"--owner-id", ownerID,
				"--local-trust-only",
			},
			ReadyAddr:  hubAddr,
			ReadyDelay: 10 * time.Second,
		})
		wCtx, wCancel := context.WithTimeout(ctx, 8*time.Second)
		defer wCancel()
		if err := harness.WaitTCPReady(wCtx, leafAddr); err != nil {
			t.Fatalf("等待真实 Hub LeafNode 就绪失败: %v\nstderr=%s", err, proc.Stderr())
		}
		env.hubProc = proc
		env.hubURL = "http://" + hubAddr
		env.hubNATSURL = fmt.Sprintf("nats://%s:%s@%s", seqUser, seqPass, natsAddr)
		env.hubLeafURL = fmt.Sprintf("nats-leaf://%s:%s@%s", seqUser, seqPass, leafAddr)
	}

	env.nodeCfg = app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		HubNATSURL:     env.hubLeafURL,
		AuthorityID:    authorityID,
		AuthorityName:  "Real Gate W0 Authority",
		NodeID:         nodeID,
		OwnerID:        ownerID,
		LocalTrustOnly: true,
	}

	env.startRealNodeAndSDKWorker(t)
	t.Cleanup(func() {
		if env.nodeInst != nil {
			_, _ = env.nodeInst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
				Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-w0",
			}, workerID, spi.CloseTerminateOwned)
			_ = env.nodeInst.Close(context.Background())
		}
		// 确保独立 OS `nervd holder` 与 Worker 子进程彻底收敛退出（零孤儿进程泄漏）。
		waitPIDExited(env.childPID, 2*time.Second)
		waitPIDExited(env.holderPID, 2*time.Second)
	})

	if mode == harness.ModeStandalone {
		env.hubURL = env.nodeInst.ListenURL
	}

	httpCli := &http.Client{Timeout: 8 * time.Second}
	env.hubSwarmCli = nervv1connect.NewSwarmServiceClient(httpCli, env.hubURL)
	env.collabCli = nervv1connect.NewCollabServiceClient(httpCli, env.hubURL)
	env.inboxCli = nervv1connect.NewInboxServiceClient(httpCli, env.hubURL)
	env.diagCli = nervv1connect.NewDiagnosticServiceClient(httpCli, env.hubURL)

	// 等待 Node 生产放置同步（runNodeAgentPlacementSync）将 worker-1 写入权威 KV，保证 Hub 跨进程 CancelTurn 精准命中目标节点。
	env.waitAgentPlacementSynced(t)

	return env
}

func (e *realGateW0Env) waitAgentPlacementSynced(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if entry, err := e.nodeInst.Transport.KVStore().Get(ctx, "nerv_agents", e.workerID); err == nil && len(entry.Value) > 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("等待 Node 生产放置同步将 %s 写入权威 KV 超时", e.workerID)
}

func (e *realGateW0Env) startRealNodeAndSDKWorker(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	// 严禁 FakeDriver：强制装配真实 internal/drivers/sdk + 真实独立 OS `nervd holder` 守护进程 + 真实 OS Worker 子进程！
	realSDK := sdk.New(
		sdk.WithStateRootDir(filepath.Join(e.nodeCfg.DataDir, "sdk-holder")),
		sdk.WithOwnerNode(e.ownerID, e.nodeID),
		sdk.WithNativeSteer(true),
		sdk.WithHolderBinary(e.dBin),
	)
	obs := &submitObserveDriver{HarnessDriver: realSDK}
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", obs); err != nil {
		t.Fatalf("注册真实 sdk 驱动失败: %v", err)
	}

	var inst *app.NodeInstance
	var err error
	if e.mode == harness.ModeStandalone {
		inst, err = app.StartStandalone(ctx, e.nodeCfg, reg)
	} else {
		inst, err = app.StartNode(ctx, e.nodeCfg, reg)
	}
	if err != nil {
		t.Fatalf("启动真实 %s 节点失败: %v", e.mode, err)
	}

	// 启动受管真实 SDK 子进程 Worker（经独立 OS `nervd holder` 托管；M4 AutoStreamFacts 生产事实泵自动接管 StreamEvents）
	instTag := fmt.Sprintf("inst-real-w0-%s-%d", e.workerID, time.Now().UnixNano())
	spawnSpec := testSDKWorkerSpawnSpec(t, instTag)
	spawnSpec.UseHolder = true
	spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
	spawnSpec.ExtraEnv["NERV_CHAOS_W0_TAG"] = instTag
	ag, res, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer:      e.authorityID,
		SubjectId:   "coordinator",
		TargetScope: e.authorityID + "/swarm/swarm-real-w0",
		OpId:        "op-start-real-worker",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    e.workerID,
			SwarmId:    "swarm-real-w0",
			OwnerId:    e.ownerID,
			NodeId:     e.nodeID,
			Role:       "worker",
			Harness:    "sdk",
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec:  spawnSpec,
		McpBaseURL: inst.MCPURL,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("StartAgent(真实 sdk 子进程) 失败: res=%+v err=%v", res, err)
	}

	e.nodeInst = inst
	e.sdkDriver = realSDK
	e.obsDriver = obs
	e.handle = spi.Handle{
		DriverName: "sdk",
		InstanceID: ag.GetInstanceId(),
		RunEpoch:   ag.GetRunEpoch(),
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}

	// 从 Linux 内核 /proc 核验真实存活 OS Worker 子进程 PID 及其父进程确为独立 OS `nervd holder` 进程（严禁捏造）
	pidDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(pidDeadline) {
		if pid := findLiveChildPIDByEnvTag("NERV_CHAOS_W0_TAG=" + instTag); pid > 0 {
			e.childPID = pid
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if e.childPID <= 0 || syscall.Kill(int(e.childPID), 0) != nil {
		t.Fatalf("未观测到经独立 nerv-holder 托管的真实存活 OS 子进程（tag=%s pid=%d）", instTag, e.childPID)
	}
	holderPID, holderCmd := readParentProcessCmdline(e.childPID)
	if holderPID <= 1 || holderPID == int32(os.Getpid()) || !strings.Contains(holderCmd, "holder") {
		t.Fatalf("Worker 子进程(pid=%d) 的父进程必须为独立 OS `nervd holder` 守护进程，实际 ppid=%d cmdline=%q", e.childPID, holderPID, holderCmd)
	}
	e.holderPID = holderPID

	if live, err := realSDK.Quiesce(ctx, e.handle); err != nil || live == nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE {
		t.Fatalf("真实 sdk 驱动健康探测失败: quiesce=%v err=%v", live, err)
	}
}

func (e *realGateW0Env) SwarmScopeRef() string { return e.scopeRef }
func (e *realGateW0Env) WorkerAgentID() string { return e.workerID }

func (e *realGateW0Env) PostMessage(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error) {
	// 零测试旁路：仅向 Hub 提交 ConnectRPC PostMessage，唤醒 100% 由生产级 runNodeScopeDeliveryPump 自动完成！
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

func (e *realGateW0Env) ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	resp, err := e.collabCli.ReadMessages(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// ParkWorker 启动一个真实打开的 OS 子进程回合（wait_steer），经生产级 AutoStreamFacts 观测到 WORKING && turn_open=true 后，
// 再经真实本地 MCP 端点 /mcp/v1/worker 调用 swarm_park！
func (e *realGateW0Env) ParkWorker(ctx context.Context, req spi.ParkRequest) (spi.ParkResult, error) {
	initFrame := &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		From:           "coordinator",
		OwnerId:        e.ownerID,
		Trust:          "same_owner_open",
		ContentKind:    "board_message",
		Payload:        []byte("wait_steer:initial_turn_before_park"),
	}
	if err := e.nodeInst.Runtime.Runner.EnqueueEvent(ctx, e.workerID, initFrame); err != nil {
		return spi.ParkResult{}, fmt.Errorf("启动初始真实回合失败: %w", err)
	}

	// 纯黑盒等待 M4 生产事实流泵消费真实子进程 FactTurnOpened，将 Runner 推至 WORKING && turn_open=true
	openDeadline := time.Now().Add(6 * time.Second)
	var openedTurnID string
	for time.Now().Before(openDeadline) {
		if rec, err := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID); err == nil &&
			rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING &&
			rec.Agent.GetTurnOpen() && rec.CurrentTurnID != "" {
			openedTurnID = rec.CurrentTurnID
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if openedTurnID == "" {
		exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		return spi.ParkResult{}, fmt.Errorf("等待生产事实泵将初始真实回合推进至 WORKING+turn_open=true 超时，当前 Explain=%+v", exp)
	}
	e.mu.Lock()
	e.preParkTurnID = openedTurnID
	e.mu.Unlock()

	// 通过节点真实暴露的 HTTP MCP 端点 /mcp/v1/worker 调用 swarm_park！
	mcpReqBody, _ := json.Marshal(map[string]any{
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
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.nodeInst.MCPURL+mcp.PathWorker, strings.NewReader(string(mcpReqBody)))
	if err != nil {
		return spi.ParkResult{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(mcp.HeaderAgentID, e.workerID)
	httpReq.Header.Set(mcp.HeaderInstanceID, e.handle.InstanceID)
	httpReq.Header.Set(mcp.HeaderRunEpoch, fmt.Sprintf("%d", e.handle.RunEpoch))

	httpResp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return spi.ParkResult{}, fmt.Errorf("经真实 MCP %s 调用 swarm_park 失败: %w", mcp.PathWorker, err)
	}
	raw, _ := io.ReadAll(httpResp.Body)
	httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		return spi.ParkResult{}, fmt.Errorf("MCP swarm_park HTTP %d: %s", httpResp.StatusCode, string(raw))
	}

	var rpcOut struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpcOut); err != nil {
		return spi.ParkResult{}, fmt.Errorf("解析 MCP swarm_park 响应失败: %v body=%s", err, string(raw))
	}
	if rpcOut.Error != nil {
		return spi.ParkResult{}, fmt.Errorf("MCP swarm_park 返回错误 %d: %s", rpcOut.Error.Code, rpcOut.Error.Message)
	}

	exp, err := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	if err != nil {
		return spi.ParkResult{}, err
	}
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED {
		return spi.ParkResult{}, fmt.Errorf("经真实 MCP swarm_park 后 Runtime 状态应为 ARMED，实际 %v（mcp_resp=%s explain=%+v）", exp.GetRuntimeState(), string(raw), exp)
	}
	e.mu.Lock()
	e.lastParkEndpoint = mcp.PathWorker
	e.mu.Unlock()
	return spi.ParkResult{
		Status:         spi.ParkStatusArmed,
		WaitGeneration: exp.GetWaitGeneration(),
	}, nil
}

// CompleteWorkerTurn 通过真实 Steer 通知正在运行中的 SDK OS 子进程自然结束回合，
// 并纯黑盒等待生产级 AutoStreamFacts 消费 FactTurnClosed(COMPLETED) 将 Runtime 推进至 WAITING && !turn_open！
func (e *realGateW0Env) CompleteWorkerTurn(ctx context.Context) error {
	res, err := e.nodeInst.Runtime.Runner.Steer(ctx, &nervv1.OpKey{
		Issuer: e.authorityID, SubjectId: e.ownerID, TargetScope: e.authorityID + "/swarm/swarm-real-w0", OpId: "op-steer-finish-turn",
	}, e.workerID, &nervv1.DeliveryFrame{Payload: []byte("done")})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return fmt.Errorf("Steer 通知真实子进程结束回合失败: res=%+v err=%v", res, err)
	}
	dl := time.Now().Add(6 * time.Second)
	for time.Now().Before(dl) {
		exp, err := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		if err == nil &&
			exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING &&
			!exp.GetTurnOpen() &&
			exp.GetLastTurnCloseReason() == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
			return nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return fmt.Errorf("真实子进程关轮后生产事实泵未将 Runtime 推进至 WAITING(COMPLETED)，当前 Explain=%+v", exp)
}

// WaitWorkerWakeup 纯黑盒等待生产投递泵唤醒真实 OS 子进程、且生产级 AutoStreamFacts 消费新回合 FactTurnOpened，
// 所有观测字段均直接取自实时 Runner.GetAgent() / Runner.Explain() 与真实投递帧（零硬编码、零测试事实泵、超时即失败）！
func (e *realGateW0Env) WaitWorkerWakeup(ctx context.Context) (harness.WakeupObservation, error) {
	e.mu.Lock()
	prevTurnID := e.preParkTurnID
	ep := e.lastParkEndpoint
	pid := e.childPID
	e.mu.Unlock()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return harness.WakeupObservation{}, ctx.Err()
		}
		rec, rErr := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		liveExp, eErr := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		if rErr == nil && eErr == nil &&
			liveExp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING &&
			liveExp.GetTurnOpen() &&
			rec.CurrentTurnID != "" && rec.CurrentTurnID != prevTurnID {
			if pid <= 0 && len(liveExp.GetLiveChildPids()) > 0 {
				pid = liveExp.GetLiveChildPids()[0]
			}
			deliveredFrame := e.obsDriver.LastDeliveredFrame()
			return harness.WakeupObservation{
				AgentID:              e.workerID,
				WaitGeneration:       liveExp.GetWaitGeneration(),
				WokeFrame:            deliveredFrame,
				TurnReopened:         true,
				DriverName:           "sdk",
				HolderChildPID:       pid,
				MCPParkEndpoint:      ep,
				ObservedTurnID:       rec.CurrentTurnID,
				ObservedRuntimeState: liveExp.GetRuntimeState(),
				ObservedTurnOpen:     liveExp.GetTurnOpen(),
			}, nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return harness.WakeupObservation{}, fmt.Errorf("等待生产投递泵与生产事实泵唤醒真实 SDK 子进程开新轮超时（零假阳性），当前 Runtime=%+v", exp)
}

// TriggerNativePermission 向真实 OS SDK 子进程派发 require_permission 指令，
// 触发真实子进程 -> 独立 nerv-holder -> sdk.Driver -> M4 AutoStreamFacts -> Node Supervisor card.open -> Hub Inbox 完整跨进程链路！
func (e *realGateW0Env) TriggerNativePermission(ctx context.Context, summary string) (*nervv1.PendingConfirmationCard, error) {
	reqID := fmt.Sprintf("real-perm-%d", time.Now().UnixNano())
	if err := e.nodeInst.Runtime.Runner.EnqueueEvent(ctx, e.workerID, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		From:           "coordinator",
		OwnerId:        e.ownerID,
		Trust:          "same_owner_open",
		ContentKind:    "board_message",
		Payload:        []byte("require_permission:" + reqID),
	}); err != nil {
		return nil, fmt.Errorf("派发真实权限回合失败: %w", err)
	}

	deadline := time.Now().Add(8 * time.Second)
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
	return nil, fmt.Errorf("等待真实 SDK 子进程跨进程 card.open (%s) 抵达 Hub 超时", reqID)
}

func (e *realGateW0Env) DecideCardOnHub(ctx context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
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

func (e *realGateW0Env) WaitCardStateOnHub(ctx context.Context, cardID string, want nervv1.CardState) (*nervv1.PendingConfirmationCard, error) {
	deadline := time.Now().Add(10 * time.Second)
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

// SubmitWithDroppedReceipt 通过真实回环 HTTP/TCP 故障注入代理向真实 Hub 提交 PostMessage：
// 待真实 Hub 完成 JetStream 提交并回写 HTTP 200 后，直接劫持底层 TCP 连接强行断连（不向调用方回传任何响应字节），
// 使真实 ConnectRPC 客户端触发真实传输层 EOF 断连错误，并诚实映射为 OUTCOME_STATUS_UNKNOWN！
func (e *realGateW0Env) SubmitWithDroppedReceipt(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.OpResult, error) {
	if req.GetOpKey() != nil {
		e.mu.Lock()
		e.lastDroppedOpKey = proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
		e.mu.Unlock()
	}

	var committed atomicBool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		fwdReq, err := http.NewRequestWithContext(r.Context(), r.Method, e.hubURL+r.URL.RequestURI(), bytes.NewReader(bodyBytes))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		fwdReq.Header = r.Header.Clone()
		fwdResp, err := http.DefaultClient.Do(fwdReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		_, _ = io.Copy(io.Discard, fwdResp.Body)
		_ = fwdResp.Body.Close()
		if fwdResp.StatusCode == http.StatusOK {
			committed.Store(true)
		}
		// 真实传输层丢回执：劫持客户端 TCP 连接并立刻断开，零响应字节返回调用方！
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer proxy.Close()

	dropCli := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 8 * time.Second}, proxy.URL)
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	_, callErr := dropCli.PostMessage(ctx, cReq)
	if callErr == nil {
		return nil, fmt.Errorf("真实断连代理应触发传输层 EOF 错误，却意外收到了响应")
	}
	if !committed.Load() {
		return nil, fmt.Errorf("代理未观测到上游 Hub HTTP 200 提交成功（callErr=%v）", callErr)
	}
	return &nervv1.OpResult{
		Key:       req.GetOpKey(),
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
		Reason:    fmt.Sprintf("transport receipt lost after hub commit: %v", callErr),
	}, nil
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) Store(v bool) {
	b.mu.Lock()
	b.v = v
	b.mu.Unlock()
}

func (b *atomicBool) Load() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.v
}

func (e *realGateW0Env) LookupOperation(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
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

// AuthoritativeCommitCount 分页全量扫描真实 JetStream 原始 AuthorityLog，按完整 4 元组 OpKey 核验落盘事件数（严禁截断或走投影捷径）。
func (e *realGateW0Env) AuthoritativeCommitCount(ctx context.Context, opID string) (int, error) {
	parsed, err := spi.ParseScopeRef(e.scopeRef)
	if err != nil {
		return 0, err
	}
	stableScope, err := spi.StableScopeFromURI(e.scopeRef)
	if err != nil {
		return 0, err
	}

	e.mu.Lock()
	wantKey := e.lastDroppedOpKey
	e.mu.Unlock()
	if wantKey == nil || wantKey.GetOpId() != opID {
		wantKey = &nervv1.OpKey{
			Issuer:      e.authorityID,
			SubjectId:   "coordinator",
			TargetScope: stableScope,
			OpId:        opID,
		}
	}

	var authLog spi.AuthorityLog
	if e.mode == harness.ModeStandalone {
		authLog = e.nodeInst.Transport.AuthorityLog()
	} else {
		nc, err := nats.Connect(e.hubNATSURL, nats.Timeout(5*time.Second))
		if err != nil {
			return 0, fmt.Errorf("直连 Hub JetStream 核验权威日志失败: %w", err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			return 0, err
		}
		authLog = mesh.NewNATSAuthorityLog(js)
	}

	const pageSize = 256
	var afterSeq uint64
	count := 0
	for {
		envs, err := authLog.Read(ctx, parsed.StreamKey, afterSeq, pageSize)
		if err != nil {
			return 0, fmt.Errorf("分页读取原始 JetStream AuthorityLog(after=%d) 失败: %w", afterSeq, err)
		}
		if len(envs) == 0 {
			break
		}
		prevSeq := afterSeq
		for _, ev := range envs {
			if s := ev.GetRef().GetSeq(); s > afterSeq {
				afterSeq = s
			}
			k := ev.GetOpKey()
			if k != nil &&
				k.GetIssuer() == wantKey.GetIssuer() &&
				k.GetSubjectId() == wantKey.GetSubjectId() &&
				k.GetTargetScope() == wantKey.GetTargetScope() &&
				k.GetOpId() == wantKey.GetOpId() {
				count++
			}
		}
		if len(envs) < pageSize || afterSeq == prevSeq {
			break
		}
	}
	return count, nil
}

// ActiveTurnID 返回当前经生产级 AutoStreamFacts 实测落库于 Runtime 的真实活跃 TurnID（拒绝硬编码 "active-turn"）。
func (e *realGateW0Env) ActiveTurnID(ctx context.Context) (string, error) {
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		rec, err := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		if err == nil && rec.Agent.GetTurnOpen() && rec.CurrentTurnID != "" {
			return rec.CurrentTurnID, nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return "", fmt.Errorf("未观测到当前开启的真实活跃回合，Explain=%+v", exp)
}

// WaitTurnCancelled 黑盒等待生产级 AutoStreamFacts 消费真实子进程取消关轮事实（TurnOpen==false && ABORTED && 当前回合已清空）。
func (e *realGateW0Env) WaitTurnCancelled(ctx context.Context, turnID string) error {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rec, rErr := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
		exp, eErr := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		if rErr == nil && eErr == nil &&
			!exp.GetTurnOpen() &&
			rec.CurrentTurnID != turnID &&
			exp.GetLastTurnCloseReason() == nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED {
			return nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	rec, _ := e.nodeInst.Runtime.Runner.GetAgent(ctx, e.workerID)
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return fmt.Errorf("等待回合 %q 被原生取消并关闭超时: turn_open=%v current_turn=%q last_close_reason=%v state=%v",
		turnID, exp.GetTurnOpen(), rec.CurrentTurnID, exp.GetLastTurnCloseReason(), exp.GetRuntimeState())
}

// CancelWorkerTurn 经真实 Hub ConnectRPC SwarmService.CancelTurn 入口跨进程路由至执行节点验收！
func (e *realGateW0Env) CancelWorkerTurn(ctx context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error) {
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.hubSwarmCli.CancelTurn(ctx, cReq)
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

// EmergencyStopNode 经真实 Hub ConnectRPC SwarmService.EmergencyStop 入口跨进程下发至节点，
// 并确认四项完整收口证据全部达成后才返回：
//   1. Node local-state.db 落盘 agent:worker-1 停止锁且 stop_epoch == 1；
//   2. Node Runtime 将 worker-1 收敛至 RUNTIME_STATE_DEAD（Step 3 KillAgent(CloseTerminateOwned) 完成）；
//   3. 真实 Worker OS 子进程已实际退出；
//   4. 独立 OS `nervd holder` 守护进程已自动收敛退出（零孤儿进程残留）。
func (e *realGateW0Env) EmergencyStopNode(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	cReq := connect.NewRequest(req)
	cReq.Header().Set("X-Nerv-Issuer", req.GetOpKey().GetIssuer())
	cReq.Header().Set("X-Nerv-Subject", req.GetOpKey().GetSubjectId())
	cReq.Header().Set("X-Nerv-Owner", e.ownerID)
	resp, err := e.hubSwarmCli.EmergencyStop(ctx, cReq)
	if err != nil {
		return nil, err
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		st, ok, stErr := e.nodeInst.LocalDB.GetStopState(ctx, "agent:"+e.workerID)
		exp, expErr := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
		childDead := e.childPID <= 0 || syscall.Kill(int(e.childPID), 0) != nil
		holderDead := e.holderPID <= 0 || syscall.Kill(int(e.holderPID), 0) != nil
		if stErr == nil && ok && st.DesiredState == "stopped" && st.StopEpoch == 1 &&
			expErr == nil && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
			childDead && holderDead {
			return resp.Msg, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	st, ok, _ := e.nodeInst.LocalDB.GetStopState(ctx, "agent:"+e.workerID)
	exp, _ := e.nodeInst.Runtime.Runner.Explain(ctx, e.workerID)
	return nil, fmt.Errorf("经 Hub EmergencyStop 后在 8s 内未完成全链路收口: stop_ok=%v stop=%+v state=%v child_alive=%v holder_alive=%v",
		ok, st, exp.GetRuntimeState(),
		e.childPID > 0 && syscall.Kill(int(e.childPID), 0) == nil,
		e.holderPID > 0 && syscall.Kill(int(e.holderPID), 0) == nil)
}

func (e *realGateW0Env) RestartNode(ctx context.Context) error {
	if e.nodeInst != nil {
		if err := e.nodeInst.Close(ctx); err != nil {
			return err
		}
		e.nodeInst = nil
	}

	realSDK := sdk.New(
		sdk.WithStateRootDir(filepath.Join(e.nodeCfg.DataDir, "sdk-holder")),
		sdk.WithOwnerNode(e.ownerID, e.nodeID),
		sdk.WithNativeSteer(true),
		sdk.WithHolderBinary(e.dBin),
	)
	obs := &submitObserveDriver{HarnessDriver: realSDK}
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", obs)

	var inst *app.NodeInstance
	var err error
	if e.mode == harness.ModeStandalone {
		inst, err = app.StartStandalone(ctx, e.nodeCfg, reg)
	} else {
		inst, err = app.StartNode(ctx, e.nodeCfg, reg)
	}
	if err != nil {
		return err
	}
	e.nodeInst = inst
	e.sdkDriver = realSDK
	e.obsDriver = obs
	if e.mode == harness.ModeStandalone {
		e.hubURL = inst.ListenURL
		httpCli := &http.Client{Timeout: 8 * time.Second}
		e.hubSwarmCli = nervv1connect.NewSwarmServiceClient(httpCli, e.hubURL)
		e.collabCli = nervv1connect.NewCollabServiceClient(httpCli, e.hubURL)
		e.inboxCli = nervv1connect.NewInboxServiceClient(httpCli, e.hubURL)
		e.diagCli = nervv1connect.NewDiagnosticServiceClient(httpCli, e.hubURL)
	}
	return nil
}

func (e *realGateW0Env) AttemptSubmitAfterStop(ctx context.Context) (*nervv1.OpResult, error) {
	return e.nodeInst.Runtime.Runner.Steer(ctx, &nervv1.OpKey{
		Issuer: e.authorityID, SubjectId: e.ownerID, TargetScope: e.authorityID + "/agent/" + e.workerID, OpId: "op-revive-after-stop",
	}, e.workerID, &nervv1.DeliveryFrame{Payload: []byte("must-be-blocked-by-stop-epoch")})
}

func findLiveChildPIDByEnvTag(tag string) int32 {
	want := []byte(tag)
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(ent.Name())
		if err != nil || pid <= 1 || pid == os.Getpid() {
			continue
		}
		envBytes, err := os.ReadFile(filepath.Join("/proc", ent.Name(), "environ"))
		if err != nil {
			continue
		}
		if bytes.Contains(envBytes, want) {
			return int32(pid)
		}
	}
	return 0
}

// readParentProcessCmdline 从 Linux /proc/<pid>/stat 解析父进程 PID 并读取其命令行（以空格拼接）。
func readParentProcessCmdline(pid int32) (int32, string) {
	statBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, ""
	}
	idx := bytes.LastIndexByte(statBytes, ')')
	if idx < 0 || idx+2 >= len(statBytes) {
		return 0, ""
	}
	fields := strings.Fields(string(statBytes[idx+2:]))
	if len(fields) < 2 {
		return 0, ""
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil || ppid <= 0 {
		return 0, ""
	}
	cmdBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", ppid))
	if err != nil {
		return int32(ppid), ""
	}
	return int32(ppid), strings.TrimSpace(strings.ReplaceAll(string(cmdBytes), "\x00", " "))
}

func waitPIDExited(pid int32, timeout time.Duration) {
	if pid <= 1 {
		return
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if syscall.Kill(int(pid), 0) != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestGateW0_RealStandaloneSkeletonE2E 验证 Gate W0 单进程 standalone 形态全生产自动投递 + 全生产事实流泵 + 独立 nerv-holder + 真实 SDK 子进程 + 真实 MCP 闭环。
func TestGateW0_RealStandaloneSkeletonE2E(t *testing.T) {
	dBin, _ := buildChaosBinaries(t)
	harness.RunRealGateW0SkeletonE2E(t, harness.ModeStandalone, func(t *testing.T) harness.SkeletonEnv {
		return newRealGateW0Env(t, harness.ModeStandalone, dBin)
	})
}

// TestGateW0_RealDualProcessHubNodeSkeletonE2E 验证 Gate W0 真实双进程（独立 nervd hub OS 进程 + 生产投递泵 + 生产事实流泵 + 独立 nerv-holder + 真实 SDK 子进程 + 经 Hub 跨进程控制）闭环。
func TestGateW0_RealDualProcessHubNodeSkeletonE2E(t *testing.T) {
	dBin, _ := buildChaosBinaries(t)
	harness.RunRealGateW0SkeletonE2E(t, harness.ModeDualProcess, func(t *testing.T) harness.SkeletonEnv {
		return newRealGateW0Env(t, harness.ModeDualProcess, dBin)
	})
}
