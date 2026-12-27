package app

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/policy/presence"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestFullCrossEpicIntegration_TLSTokenAuthEnrollAndRemoteAgent 跨 Epic 1–4 完整端到端总装测试：
// 1. Hub 开启 --nats-tls 与内置引导认证（无 --trust-identity-headers，无静态 enrolled-devices.json）；
// 2. 经 /auth/login 换取 HttpOnly 会话 Cookie 并签发 API Bearer，严验匿名拒收与 TCB 隔离红线；
// 3. 调 NodeJoinService.CreateJoinToken 签发一次性入网令牌；
// 4. 新 Node 仅凭 --hub + --join-token 零手工自动获取 hub-nats-ca.pem 并以 TLS LeafNode 连上 Hub；
// 5. 自动上报 Beacon 进 PENDING、8 驱动能力矩阵非空、GetTopology 含真实 Edges；
// 6. 在线调用 DeviceAuthService.EnrollDevice 热登记独立设备公钥（无需重启 Hub）；
// 7. UpdateNodeState(ACTIVE) 生成 DEVICE_BOUND 审批卡，经独立 TCB 监听器用刚登记的设备私钥 DecideCard 激活节点；
// 8. Hub（rt=nil）远程 StartAgent 在该 Node 拉起 Agent，并完成 Steer -> RespawnFromHandoff -> Kill 全生命周期闭环，
//    同时验证 Node 零参重启后自动沿用 node-join.json 与 hub-nats-ca.pem 以 TLS 复连并保持 ACTIVE。
func TestFullCrossEpicIntegration_TLSTokenAuthEnrollAndRemoteAgent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const (
		authorityID  = "hub-full-e2e"
		ownerID      = "owner_alice"
		hubNodeID    = "hub-full-e2e-main"
		workerNodeID = "worker-full-e2e-1"
	)

	hubDir := t.TempDir()
	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              hubDir,
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Full Integration Hub",
		NodeID:               hubNodeID,
		OwnerID:              ownerID,
		NATSTLS:              true,
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	if hub.backend.rt != nil {
		t.Fatal("架构红线违例：Hub 侧 rt 必须恒为 nil")
	}
	hubCAPEM := hub.Transport.TLSCAPEM()
	if len(hubCAPEM) == 0 {
		t.Fatal("Hub 开启 --nats-tls 后必须生成非空 Root CA PEM")
	}
	if !strings.HasPrefix(hub.BootstrapToken, "nbt_") {
		t.Fatalf("Hub 首次启动必须生成 nbt_ 引导令牌，实际=%q", hub.BootstrapToken)
	}

	httpCli := &http.Client{Timeout: 10 * time.Second}
	joinCli := nervv1alpha1connect.NewNodeJoinServiceClient(httpCli, hub.ListenURL)
	devCli := nervv1alpha1connect.NewDeviceAuthServiceClient(httpCli, hub.ListenURL)
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	diagCli := nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)
	tcbJoin := nervv1alpha1connect.NewNodeJoinServiceClient(httpCli, hub.TCBListenURL)
	tcbDev := nervv1alpha1connect.NewDeviceAuthServiceClient(httpCli, hub.TCBListenURL)

	mkKey := func(scope, opID string) *nervv1.OpKey {
		return &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   ownerID,
			TargetScope: scope,
			OpId:        opID,
		}
	}

	// 1. 无认证调用管理接口必须 fail-closed 拒收，且 TCB 监听器严禁暴露 /auth/*、NodeJoinService 与 DeviceAuth 管理 RPC。
	if _, err := joinCli.CreateJoinToken(ctx, connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey: mkKey(authorityID+"/mesh/join-token", "op-unauth-jt"),
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("未认证 CreateJoinToken 必须返回 PermissionDenied，实际=%v", err)
	}
	if _, err := tcbJoin.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: "njt_probe",
	})); err == nil {
		t.Fatal("TCB 监听器严禁暴露 NodeJoinService")
	}
	tcbAuthResp, err := httpCli.Get(hub.TCBListenURL + "/auth/me")
	if err != nil {
		t.Fatalf("探测 TCB /auth/me 失败: %v", err)
	}
	_ = tcbAuthResp.Body.Close()
	if tcbAuthResp.StatusCode == http.StatusOK {
		t.Fatalf("TCB 监听器严禁暴露 /auth/me，实际状态码=%d", tcbAuthResp.StatusCode)
	}

	// 2. 通过 /auth/login 换取 HttpOnly; SameSite=Strict 会话 Cookie，再经 /auth/tokens 签发个人 API Bearer 令牌。
	loginBody, _ := json.Marshal(map[string]any{"token": hub.BootstrapToken})
	loginResp, err := httpCli.Post(hub.ListenURL+"/auth/login", "application/json", bytes.NewReader(loginBody))
	if err != nil || loginResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /auth/login 失败: resp=%v err=%v", loginResp, err)
	}
	var sessionCookie *http.Cookie
	for _, c := range loginResp.Cookies() {
		if c.Name == gateway.SessionCookieName {
			sessionCookie = c
		}
	}
	_ = loginResp.Body.Close()
	if sessionCookie == nil || !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("/auth/login 返回的 Cookie 不合预期: %+v", sessionCookie)
	}
	cookieHeader := sessionCookie.Name + "=" + sessionCookie.Value

	// 用登录 Cookie 调 POST /auth/tokens 签发个人 API Bearer 令牌，供后续 RPC 与 TCB 签字认证共用。
	createTokenReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, hub.ListenURL+"/auth/tokens", strings.NewReader(`{"label":"e2e-operator"}`))
	createTokenReq.Header.Set("Content-Type", "application/json")
	createTokenReq.Header.Set("Cookie", cookieHeader)
	tokResp, err := httpCli.Do(createTokenReq)
	if err != nil || tokResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /auth/tokens 失败: resp=%v err=%v", tokResp, err)
	}
	var tokOut struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(tokResp.Body).Decode(&tokOut); err != nil || !strings.HasPrefix(tokOut.Token, "npt_") {
		_ = tokResp.Body.Close()
		t.Fatalf("解析个人 API 令牌失败: out=%+v err=%v", tokOut, err)
	}
	_ = tokResp.Body.Close()
	apiBearer := "Bearer " + tokOut.Token

	// 验证 TCB 监听器对携带有效认证的 DeviceAuthService.ListDevices 仍严格阻断。
	tcbListDevReq := connect.NewRequest(&nervv1alpha1.ListDevicesRequest{})
	tcbListDevReq.Header().Set("Authorization", apiBearer)
	if _, err := tcbDev.ListDevices(ctx, tcbListDevReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("TCB 监听器必须拒绝 DeviceAuthService.ListDevices，实际=%v", err)
	}

	// 3. 使用 /auth/login 拿到的会话 Cookie 调 CreateJoinToken。
	createJTReq := connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:           mkKey(authorityID+"/mesh/join-token", "op-jt-e2e"),
		TtlSeconds:      600,
		SuggestedNodeId: workerNodeID,
		SuggestedTrack:  nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
	})
	createJTReq.Header().Set("Cookie", cookieHeader)
	jtResp, err := joinCli.CreateJoinToken(ctx, createJTReq)
	if err != nil || !strings.HasPrefix(jtResp.Msg.GetJoinToken(), "njt_") {
		t.Fatalf("CreateJoinToken 失败: resp=%+v err=%v", jtResp, err)
	}

	// 4. 新 Node 仅凭 --hub + --join-token 启动：零手工自动获取 CA 并以 TLS LeafNode 连上 Hub。
	//    挂载全量 8 驱动（其中 sdk 使用确定性 FakeDriver 以便远程 StartAgent/Steer/Respawn/Kill 验证，其余 7 驱动保持真实默认实现）。
	nodeDataDir := t.TempDir()
	buildEightDrivers := func() *shared.Registry {
		baseReg, bErr := BuildDefaultDriverRegistry(nodeDataDir, ownerID, workerNodeID)
		if bErr != nil {
			t.Fatalf("BuildDefaultDriverRegistry 失败: %v", bErr)
		}
		reg := shared.NewRegistry()
		for _, name := range baseReg.List() {
			if name == "sdk" {
				if rErr := reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{
					DriverName:    "sdk",
					Binary:        "nerv-sdk-worker",
					Version:       "3.2.1",
					SupportsSteer: true,
					SupportsPerm:  true,
				})); rErr != nil {
					t.Fatalf("注册 sdk FakeDriver 失败: %v", rErr)
				}
				continue
			}
			if drv, ok := baseReg.Get(name); ok {
				if rErr := reg.Register(name, drv); rErr != nil {
					t.Fatalf("注册驱动 %s 失败: %v", name, rErr)
				}
			}
		}
		return reg
	}

	worker1, err := StartNode(ctx, CommonFlags{
		DataDir:        nodeDataDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		HubHTTPURL:     hub.ListenURL,
		JoinToken:      jtResp.Msg.GetJoinToken(),
		BeaconInterval: 40 * time.Millisecond,
	}, buildEightDrivers())
	if err != nil {
		t.Fatalf("Node 通过 --hub + --join-token 零手工 TLS 入网失败: %v", err)
	}
	worker1Closed := false
	defer func() {
		if !worker1Closed {
			_ = worker1.Close(context.Background())
		}
	}()

	caPath := filepath.Join(nodeDataDir, hubNATSCAPEMFileName)
	if worker1.Config.HubNATSCAFile != caPath {
		t.Fatalf("Node 应自动设置 HubNATSCAFile=%q，实际=%q", caPath, worker1.Config.HubNATSCAFile)
	}
	gotCA, err := os.ReadFile(caPath)
	if err != nil || !bytes.Equal(gotCA, hubCAPEM) {
		t.Fatalf("落盘 hub-nats-ca.pem 内容与 Hub CA 不一致: err=%v", err)
	}

	// 5. 等待自动 Beacon 进 PENDING、8 驱动能力矩阵全部非空、GetTopology 含真实 Edges。
	waitUntil := func(desc string, fn func() bool) {
		t.Helper()
		dl := time.Now().Add(15 * time.Second)
		for time.Now().Before(dl) {
			if fn() {
				return
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("等待超时: %s", desc)
	}

	waitUntil("Node 自动上报 Beacon 进 PENDING", func() bool {
		req := connect.NewRequest(&nervv1.GetNodeRequest{NodeId: workerNodeID})
		req.Header().Set("Authorization", apiBearer)
		resp, gErr := meshCli.GetNode(ctx, req)
		if gErr != nil {
			return false
		}
		n := resp.Msg.GetNode()
		return n.GetOnline() &&
			n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING &&
			len(n.GetBeacon().GetHarnesses()) > 0
	})

	waitUntil("8 驱动能力矩阵全部写入且 Entries 非空", func() bool {
		req := connect.NewRequest(&nervv1.ListCapabilityEvidenceRequest{NodeId: workerNodeID})
		req.Header().Set("Authorization", apiBearer)
		evResp, eErr := diagCli.ListCapabilityEvidence(ctx, req)
		if eErr != nil || len(evResp.Msg.GetItems()) != 8 {
			return false
		}
		for _, item := range evResp.Msg.GetItems() {
			if item.GetEvidence().GetBinary() == "" || len(item.GetEvidence().GetEntries()) == 0 {
				return false
			}
		}
		return true
	})

	topoReq := connect.NewRequest(&nervv1.GetTopologyRequest{})
	topoReq.Header().Set("Authorization", apiBearer)
	topoResp, err := meshCli.GetTopology(ctx, topoReq)
	if err != nil {
		t.Fatalf("GetTopology 失败: %v", err)
	}
	hasEdge := false
	for _, e := range topoResp.Msg.GetEdges() {
		if e.GetFromNodeId() == hubNodeID && e.GetToNodeId() == workerNodeID && e.GetDirect() && e.GetLatencyMs() >= 1 {
			hasEdge = true
			break
		}
	}
	if !hasEdge {
		t.Fatalf("GetTopology 缺少真实拓扑边 %s -> %s，实际 edges=%+v", hubNodeID, workerNodeID, topoResp.Msg.GetEdges())
	}

	// 创建 Swarm，并验证在节点尚未 ACTIVE 时远程 StartAgent 必须硬拒收。
	swReq := connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             mkKey(authorityID+"/swarm/init", "op-sw-e2e"),
		InitialBriefTitle: "Cross-Epic Integration Swarm",
	})
	swReq.Header().Set("Authorization", apiBearer)
	swResp, err := swarmCli.StartSwarm(ctx, swReq)
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()

	pendingStartReq := connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-start-before-approve"),
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
	})
	pendingStartReq.Header().Set("Authorization", apiBearer)
	if _, err := lifeCli.StartAgent(ctx, pendingStartReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("PENDING 节点 StartAgent 必须返回 PermissionDenied，实际=%v", err)
	}

	// 6. 在线 EnrollDevice 热登记独立设备公钥（零静态 enrolled-devices.json、无需重启 Hub）。
	devPub, devPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	enrollReq := connect.NewRequest(&nervv1alpha1.EnrollDeviceRequest{
		OpKey:     mkKey(authorityID+"/device/dev-live-1", "op-enroll-live-1"),
		DeviceId:  "dev-live-1",
		PublicKey: devPub,
		Label:     "Live-Enrolled-Laptop",
	})
	enrollReq.Header().Set("Authorization", apiBearer)
	if _, err := devCli.EnrollDevice(ctx, enrollReq); err != nil {
		t.Fatalf("在线 EnrollDevice 失败: %v", err)
	}

	// 7. UpdateNodeState(ACTIVE) 生成 DEVICE_BOUND 审批卡，经独立 TCB 监听器用刚在线登记的设备私钥 DecideCard 激活节点。
	updReq := connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       mkKey(authorityID+"/node/"+workerNodeID, "op-activate-worker"),
		NodeId:      workerNodeID,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	})
	updReq.Header().Set("Authorization", apiBearer)
	updResp, err := meshCli.UpdateNodeState(ctx, updReq)
	if err != nil || updResp.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(PENDING->ACTIVE) 必须生成待审批卡: resp=%+v err=%v", updResp, err)
	}
	cardID := updResp.Msg.GetPendingCardId()

	getCardReq := connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID})
	getCardReq.Header().Set("Authorization", apiBearer)
	cardResp, err := tcbInbox.GetCard(ctx, getCardReq)
	if err != nil {
		t.Fatalf("经 TCB 获取节点审批卡失败: %v", err)
	}
	card := cardResp.Msg.GetCard()
	if card.GetRequiredPresence() != nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND {
		t.Fatalf("生产模式审批节点卡必须要求 DEVICE_BOUND，实际=%v", card.GetRequiredPresence())
	}

	sig := ed25519.Sign(devPriv, presence.PresenceSignPayload(card.GetActionDigest(), card.GetNonce()))
	decideReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            mkKey(authorityID+"/card/"+cardID, "op-decide-activate"),
		CardId:           cardID,
		ExpectedCardRev:  card.GetCardRev(),
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: "approve",
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    card.GetActionDigest(),
			DeviceId:        "dev-live-1",
			DeviceSignature: sig,
			SignedAt:        timestamppb.Now(),
		},
	})
	decideReq.Header().Set("Authorization", apiBearer)
	decideResp, err := tcbInbox.DecideCard(ctx, decideReq)
	if err != nil || decideResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("使用在线热登记设备私钥 DecideCard 失败: resp=%+v err=%v", decideResp, err)
	}

	getNodeReq := connect.NewRequest(&nervv1.GetNodeRequest{NodeId: workerNodeID})
	getNodeReq.Header().Set("Authorization", apiBearer)
	activatedNode, err := meshCli.GetNode(ctx, getNodeReq)
	if err != nil || activatedNode.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE ||
		activatedNode.Msg.GetNode().GetNodeStateEpoch() != 2 {
		t.Fatalf("节点激活状态不符预期: resp=%+v err=%v", activatedNode, err)
	}

	// 8. Hub 经加密 TLS LeafNode 远程 StartAgent -> Steer -> RespawnFromHandoff -> Kill 全生命周期闭环。
	startReq := connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-remote-start"),
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
		Name:    "tls-remote-agent",
	})
	startReq.Header().Set("Authorization", apiBearer)
	startResp, err := lifeCli.StartAgent(ctx, startReq)
	if err != nil {
		t.Fatalf("Hub 远程 StartAgent 失败: %v", err)
	}
	ag := startResp.Msg.GetAgent()
	if ag == nil || ag.GetAgentId() == "" || ag.GetNodeId() != workerNodeID || ag.GetRunEpoch() != 1 ||
		ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("远程 StartAgent 返回异常: %+v", startResp.Msg)
	}
	agentID := ag.GetAgentId()
	oldInstanceID := ag.GetInstanceId()

	if wRec, gErr := worker1.Runtime.Runner.GetAgent(ctx, agentID); gErr != nil || wRec.Agent.GetInstanceId() != oldInstanceID {
		t.Fatalf("Worker Runner 未运行远程拉起的 Agent: rec=%+v err=%v", wRec, gErr)
	}

	// Steer
	steerReq := connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:     mkKey(authorityID+"/agent/"+agentID, "op-remote-steer"),
		AgentId:   agentID,
		Action:    nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		SteerBody: "执行跨 Epic 全链路回归检查",
	})
	steerReq.Header().Set("Authorization", apiBearer)
	if steerResp, sErr := swarmCli.ControlAgent(ctx, steerReq); sErr != nil || steerResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("远程 Steer 失败: resp=%+v err=%v", steerResp, sErr)
	}

	// RespawnFromHandoff
	respawnReq := connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   mkKey(authorityID+"/agent/"+agentID, "op-remote-respawn"),
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	})
	respawnReq.Header().Set("Authorization", apiBearer)
	respawnResp, err := swarmCli.ControlAgent(ctx, respawnReq)
	if err != nil || respawnResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("远程 RespawnFromHandoff 失败: resp=%+v err=%v", respawnResp, err)
	}
	newAg := respawnResp.Msg.GetAgent()
	if newAg == nil || newAg.GetRunEpoch() != 2 || newAg.GetInstanceId() == "" || newAg.GetInstanceId() == oldInstanceID {
		t.Fatalf("RespawnFromHandoff 后应递增 run_epoch=2 并换代 instance_id，实际=%+v", newAg)
	}
	if wRec, gErr := worker1.Runtime.Runner.GetAgent(ctx, agentID); gErr != nil || wRec.Agent.GetRunEpoch() != 2 || wRec.Agent.GetInstanceId() != newAg.GetInstanceId() {
		t.Fatalf("Worker Runner 换代状态不一致: rec=%+v err=%v", wRec, gErr)
	}

	// Kill
	killReq := connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   mkKey(authorityID+"/agent/"+agentID, "op-remote-kill"),
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	})
	killReq.Header().Set("Authorization", apiBearer)
	killResp, err := swarmCli.ControlAgent(ctx, killReq)
	if err != nil || killResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		killResp.Msg.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("远程 Kill 失败或未确认 DEAD: resp=%+v err=%v", killResp, err)
	}

	listAgentsReq := connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID})
	listAgentsReq.Header().Set("Authorization", apiBearer)
	listedAgents, err := swarmCli.ListAgents(ctx, listAgentsReq)
	if err != nil || len(listedAgents.Msg.GetAgents()) != 1 || listedAgents.Msg.GetAgents()[0].GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Hub ListAgents 投影未反映 DEAD: resp=%+v err=%v", listedAgents, err)
	}

	// 9. 验证 Node 关闭后仅传 DataDir（零 --hub / --join-token / --hub-nats-ca）重启，仍自动以 TLS 复连 Hub 并保持 ACTIVE。
	if err := worker1.Close(context.Background()); err != nil {
		t.Fatalf("关闭 worker1 失败: %v", err)
	}
	worker1Closed = true

	worker2, err := StartNode(ctx, CommonFlags{
		DataDir:        nodeDataDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		BeaconInterval: 40 * time.Millisecond,
	}, buildEightDrivers())
	if err != nil {
		t.Fatalf("Node 零参重启自动 TLS 复连失败: %v", err)
	}
	defer worker2.Close(context.Background())

	if worker2.Config.HubNATSCAFile != caPath || worker2.Config.NodeID != workerNodeID {
		t.Fatalf("重启后未自动恢复 TLS CA 与 NodeID: ca=%q node=%q", worker2.Config.HubNATSCAFile, worker2.Config.NodeID)
	}

	prevTS := activatedNode.Msg.GetNode().GetBeacon().GetReportedAt().AsTime()
	waitUntil("重启后 Node 经自动恢复的 TLS LeafNode 上报新 Beacon 并保持 ACTIVE@2", func() bool {
		req := connect.NewRequest(&nervv1.GetNodeRequest{NodeId: workerNodeID})
		req.Header().Set("Authorization", apiBearer)
		resp, gErr := meshCli.GetNode(ctx, req)
		if gErr != nil {
			return false
		}
		n := resp.Msg.GetNode()
		return n.GetOnline() &&
			n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE &&
			n.GetNodeStateEpoch() == 2 &&
			n.GetBeacon().GetReportedAt().AsTime().After(prevTS)
	})
}
