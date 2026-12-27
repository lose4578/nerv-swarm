package app

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
)

func splitCSVSet(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func assertContainsAllCSV(t *testing.T, label, raw string, wants ...string) {
	t.Helper()
	got := splitCSVSet(raw)
	for _, w := range wants {
		if !slices.Contains(got, w) {
			t.Fatalf("%s 缺少期望项 %q，实际=%q (%v)", label, w, raw, got)
		}
	}
}

// TestTOMLConfigDriversEnvAndLoopbackNoProxy 验证 node.toml [drivers.env] / [drivers.<harness>.env] 解析、
// 优先级合并、代理场景 NO_PROXY/no_proxy 自动保底回环，以及 Standalone StartAgent 实机注入。
func TestTOMLConfigDriversEnvAndLoopbackNoProxy(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("NERV_CONFIG", "")

	cfgPath := filepath.Join(home, "node.toml")
	tomlContent := `
authority_id = "hub-proxy-test"
node_id = "node-proxy-test"
owner_id = "owner_alice"

[drivers.env]
GLOBAL_TRACE = "on"
SHARED_KEY = "from-global"
NO_PROXY = "corp.internal,10.0.0.0/8"

[drivers.codex.env]
HTTP_PROXY = "http://127.0.0.1:17848"
HTTPS_PROXY = "http://127.0.0.1:17848"
ALL_PROXY = "http://127.0.0.1:17848"
WSS_PROXY = "http://127.0.0.1:17848"
SHARED_KEY = "from-codex"

[drivers.antigravity.env]
https_proxy = "http://127.0.0.1:1056"

[drivers.claude.env]
CLAUDE_ONLY = "1"
`
	if err := os.WriteFile(cfgPath, []byte(tomlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := parseRoleFlags(RoleNode, []string{"--config", cfgPath})
	if err != nil {
		t.Fatalf("解析含 [drivers.*.env] 的 node.toml 失败: %v", err)
	}

	// 1. codex：合并全局 + 专属覆写，且 NO_PROXY 与 no_proxy 自动保底 127.0.0.1,localhost,::1 并保留原有条目。
	codexEnv := resolveDriverExtraEnv(cfg, "codex")
	if codexEnv["GLOBAL_TRACE"] != "on" || codexEnv["SHARED_KEY"] != "from-codex" ||
		codexEnv["HTTP_PROXY"] != "http://127.0.0.1:17848" ||
		codexEnv["HTTPS_PROXY"] != "http://127.0.0.1:17848" ||
		codexEnv["ALL_PROXY"] != "http://127.0.0.1:17848" ||
		codexEnv["WSS_PROXY"] != "http://127.0.0.1:17848" {
		t.Fatalf("codex 合并环境变量不符预期: %+v", codexEnv)
	}
	assertContainsAllCSV(t, "codex NO_PROXY", codexEnv["NO_PROXY"], "corp.internal", "10.0.0.0/8", "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "codex no_proxy", codexEnv["no_proxy"], "corp.internal", "10.0.0.0/8", "127.0.0.1", "localhost", "::1")

	// 2. antigravity：小写 https_proxy 同样触发大小写不敏感 NO_PROXY/no_proxy 保底回环。
	agyEnv := resolveDriverExtraEnv(cfg, "antigravity")
	if agyEnv["https_proxy"] != "http://127.0.0.1:1056" || agyEnv["SHARED_KEY"] != "from-global" {
		t.Fatalf("antigravity 合并环境变量不符预期: %+v", agyEnv)
	}
	assertContainsAllCSV(t, "antigravity NO_PROXY", agyEnv["NO_PROXY"], "corp.internal", "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "antigravity no_proxy", agyEnv["no_proxy"], "corp.internal", "127.0.0.1", "localhost", "::1")

	// 3. claude：未配置代理时绝不污染代理变量，保留用户原 NO_PROXY 且不强行写入 no_proxy。
	claudeEnv := resolveDriverExtraEnv(cfg, "claude")
	if claudeEnv["CLAUDE_ONLY"] != "1" || claudeEnv["HTTP_PROXY"] != "" || claudeEnv["no_proxy"] != "" {
		t.Fatalf("claude 无代理时环境变量不符预期: %+v", claudeEnv)
	}
	if claudeEnv["NO_PROXY"] != "corp.internal,10.0.0.0/8" {
		t.Fatalf("claude 应原样保留全局 NO_PROXY，实际=%q", claudeEnv["NO_PROXY"])
	}

	// 4. [drivers.<harness>] 中出现未识别键必须被 md.Undecoded() 拦截报错。
	badPath := filepath.Join(home, "bad-drivers.toml")
	badTOML := `
[drivers.codex]
unknown_typo_option = "boom"
`
	if err := os.WriteFile(badPath, []byte(badTOML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parseRoleFlags(RoleNode, []string{"--config", badPath}); err == nil {
		t.Fatal("[drivers.codex] 含未识别配置项时必须报错")
	}

	// 5. 全局配置了代理但某驱动显式清空 HTTP_PROXY="" 时不触发回环改写。
	cleared := resolveDriverExtraEnv(CommonFlags{
		DriverGlobalEnv: map[string]string{"HTTP_PROXY": "http://127.0.0.1:17848"},
		DriverEnv:       map[string]map[string]string{"sdk": {"HTTP_PROXY": ""}},
	}, "sdk")
	if cleared["NO_PROXY"] != "" || cleared["no_proxy"] != "" {
		t.Fatalf("驱动显式清空代理后不应注入 NO_PROXY，实际=%+v", cleared)
	}

	// 6. 验证 Standalone 本地 StartAgent（web_console_backend.go）将合并后的 ExtraEnv 与回环 NO_PROXY 注入 SpawnSpec。
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	codexDrv := &probingFakeDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "codex", Binary: "codex", Version: "1.0.0"}),
		catalog:    &nervv1alpha1.HarnessModelCatalog{Harness: "codex", Installed: true},
	}
	reg := shared.NewRegistry()
	if err := reg.Register("codex", codexDrv); err != nil {
		t.Fatal(err)
	}
	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "solo-env",
		NodeID:               "solo-node",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		DriverGlobalEnv:      cfg.DriverGlobalEnv,
		DriverEnv:            cfg.DriverEnv,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	httpCli := &http.Client{Timeout: 8 * time.Second}
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, solo.ListenURL)
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.ListenURL)

	swResp, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "solo-env", SubjectId: "human:alice", TargetScope: "solo-env/swarm/init", OpId: "op-sw-solo-env"},
		InitialBriefTitle: "Solo Env Swarm",
	}), "solo-env", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	if _, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "solo-env", SubjectId: "human:alice", TargetScope: "solo-env/swarm/" + swResp.Msg.GetSwarm().GetSwarmId(), OpId: "op-ag-solo-env"},
		SwarmId: swResp.Msg.GetSwarm().GetSwarmId(),
		Harness: "codex",
		Role:    "worker",
	}), "solo-env", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("Standalone StartAgent 失败: %v", err)
	}
	sp, ok := codexDrv.lastSpawn()
	if !ok {
		t.Fatal("codex 驱动未收到 Spawn 调用")
	}
	if sp.ExtraEnv["HTTP_PROXY"] != "http://127.0.0.1:17848" || sp.ExtraEnv["SHARED_KEY"] != "from-codex" {
		t.Fatalf("Standalone SpawnSpec.ExtraEnv 未注入配置代理: %+v", sp.ExtraEnv)
	}
	assertContainsAllCSV(t, "Standalone NO_PROXY", sp.ExtraEnv["NO_PROXY"], "corp.internal", "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "Standalone no_proxy", sp.ExtraEnv["no_proxy"], "corp.internal", "127.0.0.1", "localhost", "::1")
}

// TestNodeTelemetryBridge_CrossNodeStateSyncExplainAndSurfaceStream 端到端验证双进程拓扑（Hub rt=nil + Node LeafNode）：
// 1. 远端 StartAgent & RespawnFromHandoff 自动注入 [drivers.env] + [drivers.<harness>.env] 与 NO_PROXY 回环保底；
// 2. Node Agent 状态变更（BLOCKED/BlockedReason、STOPPED/STOP_LOCKED/StopEpoch、RunEpoch 换代）实时回写 Hub KV 并经 TailScope 广播；
// 3. Hub ExplainAgent 经 ControlBus 查询目标 Node 返回真实白盒诊断（严守 S-03 跨 Owner 隔离）；
// 4. Node 驱动发射的 L2 SurfaceDetailChunk（Token/Tool/PTY）经 NATS 实时桥接直达 Hub WatchSurfaceDetail。
func TestNodeTelemetryBridge_CrossNodeStateSyncExplainAndSurfaceStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	const (
		authID       = "hub-bridge-e2e"
		ownerAlice   = "owner_alice"
		ownerBob     = "owner_bob"
		workerNodeID = "node-cs8000d"
	)

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authID,
		AuthorityName:        "Telemetry Bridge Hub",
		NodeID:               "hub-tx",
		OwnerID:              ownerAlice,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	if hub.backend.rt != nil {
		t.Fatal("架构红线违例：Hub 侧 rt 必须恒为 nil")
	}

	codexDrv := &probingFakeDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:    "codex",
			Binary:        "codex",
			Version:       "0.118.0",
			SupportsSteer: true,
			SupportsPerm:  true,
		}),
		catalog: &nervv1alpha1.HarnessModelCatalog{Harness: "codex", Installed: true},
	}
	sdkDrv := &probingFakeDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:    "sdk",
			Binary:        "nerv-sdk-worker",
			Version:       "3.2.1",
			SupportsSteer: true,
		}),
		catalog: &nervv1alpha1.HarnessModelCatalog{Harness: "sdk", Installed: true},
	}
	nodeReg := shared.NewRegistry()
	if err := nodeReg.Register("codex", codexDrv); err != nil {
		t.Fatal(err)
	}
	if err := nodeReg.Register("sdk", sdkDrv); err != nil {
		t.Fatal(err)
	}

	node, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authID,
		NodeID:               workerNodeID,
		OwnerID:              ownerAlice,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       50 * time.Millisecond,
		DriverGlobalEnv: map[string]string{
			"NERV_NODE_TAG": "cs8000d",
		},
		DriverEnv: map[string]map[string]string{
			"codex": {
				"HTTP_PROXY":  "http://127.0.0.1:17848",
				"HTTPS_PROXY": "http://127.0.0.1:17848",
				"ALL_PROXY":   "http://127.0.0.1:17848",
				"WSS_PROXY":   "http://127.0.0.1:17848",
			},
		},
	}, nodeReg)
	if err != nil {
		t.Fatalf("StartNode 失败: %v", err)
	}
	defer node.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, hub.ListenURL)
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	diagCli := nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)
	streamCli := nervv1connect.NewStreamServiceClient(httpCli, hub.ListenURL)
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	surfCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(httpCli, hub.ListenURL)

	waitUntil := func(desc string, fn func() bool) {
		t.Helper()
		dl := time.Now().Add(8 * time.Second)
		for time.Now().Before(dl) {
			if fn() {
				return
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("等待超时: %s", desc)
	}

	// 1. 等待节点上线并激活为 ACTIVE。
	waitUntil("节点上报 Beacon 进入 PENDING", func() bool {
		resp, gErr := meshCli.GetNode(ctx, withIdentity(connect.NewRequest(&nervv1.GetNodeRequest{
			NodeId: workerNodeID,
		}), authID, "human:alice", ownerAlice))
		return gErr == nil && resp.Msg.GetNode().GetOnline()
	})

	updResp, err := meshCli.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/node/" + workerNodeID, OpId: "op-act-bridge"},
		NodeId:      workerNodeID,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("UpdateNodeState(ACTIVE) 失败: %v", err)
	}
	if cardID := updResp.Msg.GetPendingCardId(); cardID != "" {
		cardResp, cErr := inboxCli.GetCard(ctx, withIdentity(connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}), authID, "human:alice", ownerAlice))
		if cErr != nil {
			t.Fatalf("GetCard 失败: %v", cErr)
		}
		card := cardResp.Msg.GetCard()
		if _, dErr := inboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/card/" + cardID, OpId: "op-dec-act-bridge"},
			CardId:           cardID,
			ExpectedCardRev:  card.GetCardRev(),
			ActionDigest:     card.GetActionDigest(),
			DecisionOptionId: "approve",
			PresenceProof: &nervv1.PresenceProof{
				Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
				ChallengeNonce: card.GetNonce(),
				ActionDigest:   card.GetActionDigest(),
				SessionTokenId: "sess-alice-bridge",
			},
		}), authID, "human:alice", ownerAlice)); dErr != nil {
			t.Fatalf("审批节点激活失败: %v", dErr)
		}
	}

	// 2. 创建 Swarm 并从 Hub 远程启动 codex 与 sdk 两个 Agent，核验驱动代理环境变量与回环 NO_PROXY 透传。
	swResp, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/swarm/init", OpId: "op-sw-bridge"},
		InitialBriefTitle: "Bridge E2E Swarm",
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()
	scopeRef := "board://" + authID + "/" + swarmID + "/1"

	startCodex, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/swarm/" + swarmID, OpId: "op-start-codex"},
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "codex",
		Role:    "worker",
		Name:    "worker-codex",
		Model:   "gpt-6.3-astra",
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("远程 StartAgent(codex) 失败: %v", err)
	}
	codexAg := startCodex.Msg.GetAgent()
	agentID := codexAg.GetAgentId()

	codexSpawn, ok := codexDrv.lastSpawn()
	if !ok {
		t.Fatal("远端 codex 驱动未收到 Spawn")
	}
	if codexSpawn.ExtraEnv["NERV_NODE_TAG"] != "cs8000d" ||
		codexSpawn.ExtraEnv["HTTP_PROXY"] != "http://127.0.0.1:17848" ||
		codexSpawn.ExtraEnv["HTTPS_PROXY"] != "http://127.0.0.1:17848" ||
		codexSpawn.ExtraEnv["ALL_PROXY"] != "http://127.0.0.1:17848" ||
		codexSpawn.ExtraEnv["WSS_PROXY"] != "http://127.0.0.1:17848" {
		t.Fatalf("远端 codex SpawnSpec.ExtraEnv 未正确透传代理配置: %+v", codexSpawn.ExtraEnv)
	}
	assertContainsAllCSV(t, "远端 codex NO_PROXY", codexSpawn.ExtraEnv["NO_PROXY"], "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "远端 codex no_proxy", codexSpawn.ExtraEnv["no_proxy"], "127.0.0.1", "localhost", "::1")

	if _, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/swarm/" + swarmID, OpId: "op-start-sdk"},
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
		Name:    "worker-sdk",
	}), authID, "human:alice", ownerAlice)); err != nil {
		t.Fatalf("远程 StartAgent(sdk) 失败: %v", err)
	}
	sdkSpawn, ok := sdkDrv.lastSpawn()
	if !ok {
		t.Fatal("远端 sdk 驱动未收到 Spawn")
	}
	if sdkSpawn.ExtraEnv["NERV_NODE_TAG"] != "cs8000d" || sdkSpawn.ExtraEnv["HTTP_PROXY"] != "" || sdkSpawn.ExtraEnv["NO_PROXY"] != "" {
		t.Fatalf("sdk 驱动仅应继承全局非代理环境，不应被 codex 代理污染: %+v", sdkSpawn.ExtraEnv)
	}

	// 3. 订阅 Hub TailScope，核验 Node 侧 Agent 运行态变更实时回写 Hub nerv_agents KV 并广播 AgentPresence。
	tailCtx, tailCancel := context.WithCancel(ctx)
	defer tailCancel()
	tailStream, err := streamCli.TailScope(tailCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: scopeRef,
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("订阅 Hub TailScope 失败: %v", err)
	}
	presenceCh := make(chan *nervv1.AgentPresence, 32)
	go func() {
		for tailStream.Receive() {
			if p := tailStream.Msg().GetAgentPresence(); p != nil {
				select {
				case presenceCh <- p:
				default:
				}
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)

	// 3a. 注入 FactGap -> Node 本地切 BLOCKED(RUNTIME_BLOCKED, "turn_state_unknown") -> 必须实时回写 Hub KV + 广播在线态！
	if err := codexDrv.InjectGap(codexAg.GetInstanceId(), &holderv1.GapNotice{Reason: "ring_overflow"}); err != nil {
		t.Fatalf("InjectGap 失败: %v", err)
	}
	node.TriggerAgentStateSync()

	waitUntil("Hub ListAgents 与 nerv_agents KV 实时反映 BLOCKED(turn_state_unknown)", func() bool {
		listResp, lErr := swarmCli.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{
			SwarmId: swarmID,
		}), authID, "human:alice", ownerAlice))
		if lErr != nil {
			return false
		}
		for _, a := range listResp.Msg.GetAgents() {
			if a.GetAgentId() == agentID {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
					a.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED &&
					a.GetBlockedReason() == "turn_state_unknown"
			}
		}
		return false
	})

	sawBlockedPresence := false
	presDL := time.After(5 * time.Second)
	for !sawBlockedPresence {
		select {
		case p := <-presenceCh:
			if p.GetAgentId() == agentID && p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
				p.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED {
				sawBlockedPresence = true
			}
		case <-presDL:
			t.Fatal("Hub TailScope 未收到远端 Node 同步回来的 BLOCKED AgentPresence 广播")
		}
	}

	// 4. 跨节点 ExplainAgent：Hub(rt==nil) 转发查询至远端 Node 返回真实 5 组白盒诊断，同时严守 S-03 跨 Owner 隔离。
	expResp, err := diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: agentID,
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("Hub 跨节点 ExplainAgent 失败: %v", err)
	}
	exp := expResp.Msg.GetExplanation()
	if exp == nil || exp.GetAgentId() != agentID || exp.GetNodeId() != workerNodeID {
		t.Fatalf("跨节点 ExplainAgent 基本定位不符: %+v", exp)
	}
	if exp.GetMcpEndpointPath() == "" || exp.GetToolsListSha256() == "" {
		t.Fatalf("跨节点 ExplainAgent 未命中远端 Node Runner.Explain（缺少白盒 MCP 证据）: %+v", exp)
	}
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED ||
		exp.GetBlockedKind() != nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED ||
		exp.GetBlockedReason() != "turn_state_unknown" {
		t.Fatalf("跨节点 ExplainAgent 运行态与阻塞原因字段不符: %+v", exp)
	}

	// S-03 负例：Bob 严禁跨 Owner 查看 Alice 远端 Agent 白盒诊断。
	if _, err := diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: agentID,
	}), authID, "human:bob", ownerBob)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("S-03 违例：跨 Owner 跨节点 ExplainAgent 必须返回 PermissionDenied，实际: %v", err)
	}
	// 不存在的 Agent 必须返回 NotFound。
	if _, err := diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: "agent_not_exists_xyz",
	}), authID, "human:alice", ownerAlice)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("未知 Agent ExplainAgent 应返回 NotFound，实际: %v", err)
	}

	// 5. 跨节点 L2 SurfaceDetail 实时流桥接：Node -> NATS -> Hub WatchSurfaceDetail（严守跨 Owner 隔离）。
	bobWatchCtx, bobWatchCancel := context.WithCancel(ctx)
	defer bobWatchCancel()
	if bobStream, bErr := surfCli.WatchSurfaceDetail(bobWatchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-forbidden",
		InterestRev:    1,
		AgentIds:       []string{agentID},
	}), authID, "human:bob", ownerBob)); bErr == nil {
		if bobStream.Receive() || connect.CodeOf(bobStream.Err()) != connect.CodePermissionDenied {
			t.Fatalf("Bob 订阅 Alice 远端 L2 详细流必须返回 PermissionDenied，实际 err=%v", bobStream.Err())
		}
	} else if connect.CodeOf(bErr) != connect.CodePermissionDenied {
		t.Fatalf("Bob 订阅 Alice 远端 L2 详细流必须返回 PermissionDenied，实际 err=%v", bErr)
	}

	aliceWatchCtx, aliceWatchCancel := context.WithCancel(ctx)
	defer aliceWatchCancel()
	sdStream, err := surfCli.WatchSurfaceDetail(aliceWatchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-alice-remote-l2",
		InterestRev:    1,
		AgentIds:       []string{agentID},
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("Hub WatchSurfaceDetail 失败: %v", err)
	}
	if !sdStream.Receive() || sdStream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("Hub WatchSurfaceDetail 首帧应为 initial_barriers，实际 err=%v", sdStream.Err())
	}

	wantChunks := []struct {
		kind    string
		payload string
	}{
		{kind: "token_delta", payload: "你好，这是来自 cs8000d 远端节点的实时 Token 流！"},
		{kind: "tool_diff", payload: `{"tool":"board_post","status":"ok"}`},
		{kind: "pty_viewport", payload: "\x1b[32mbuild ok\x1b[0m"},
	}
	for _, wc := range wantChunks {
		if err := codexDrv.EmitSurfaceChunk(codexAg.GetInstanceId(), "turn-bridge-1", wc.kind, []byte(wc.payload)); err != nil {
			t.Fatalf("远端驱动 EmitSurfaceChunk(%s) 失败: %v", wc.kind, err)
		}
	}

	gotChunks := make([]*nervv1alpha1.SurfaceDetailChunk, 0, len(wantChunks))
	recvDone := make(chan error, 1)
	go func() {
		for len(gotChunks) < len(wantChunks) {
			if !sdStream.Receive() {
				recvDone <- sdStream.Err()
				return
			}
			if ch := sdStream.Msg().GetChunk(); ch != nil {
				gotChunks = append(gotChunks, ch)
			}
		}
		recvDone <- nil
	}()
	select {
	case err := <-recvDone:
		if err != nil {
			t.Fatalf("Hub WatchSurfaceDetail 接收跨节点流块出错: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatalf("等待跨节点 L2 SurfaceDetailChunk 抵达 Hub 超时，仅收到 %d/%d 块", len(gotChunks), len(wantChunks))
	}
	for i, wc := range wantChunks {
		gc := gotChunks[i]
		if gc.GetAgentId() != agentID || gc.GetChunkKind() != wc.kind || string(gc.GetPayload()) != wc.payload {
			t.Fatalf("第 %d 块跨节点 L2 数据不符: got=(agent=%s kind=%s payload=%q) want=(agent=%s kind=%s payload=%q)",
				i, gc.GetAgentId(), gc.GetChunkKind(), string(gc.GetPayload()), agentID, wc.kind, wc.payload)
		}
	}

	// 6. 执行远程 RespawnFromHandoff，验证换代后的 SpawnSpec 同样携带代理与 NO_PROXY，且 Hub KV 同步更新 RunEpoch=2。
	respawnResp, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/agent/" + agentID, OpId: "op-respawn-bridge-ag"},
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), authID, "human:alice", ownerAlice))
	if err != nil || respawnResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("远程 RespawnFromHandoff 失败: resp=%+v err=%v", respawnResp, err)
	}
	respawnSpec, ok := codexDrv.lastRespawn()
	if !ok {
		t.Fatal("远端 codex 驱动未收到 ForkFromHandoff")
	}
	if respawnSpec.ExtraEnv["HTTP_PROXY"] != "http://127.0.0.1:17848" {
		t.Fatalf("RespawnFromHandoff 后丢失驱动代理环境: %+v", respawnSpec.ExtraEnv)
	}
	assertContainsAllCSV(t, "Respawn NO_PROXY", respawnSpec.ExtraEnv["NO_PROXY"], "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "Respawn no_proxy", respawnSpec.ExtraEnv["no_proxy"], "127.0.0.1", "localhost", "::1")

	// 7. 复现 #89 实机急停场景：Hub 下发 EmergencyStop -> Node 落 DEAD + stop_locked + StopEpoch=1 -> 实时写回 Hub KV 且 ExplainAgent 可见！
	if _, err := swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: "human:alice", TargetScope: authID + "/stop", OpId: "op-stop-bridge-ag"},
		AgentId: agentID,
		Reason:  "bridge regression stop",
	}), authID, "human:alice", ownerAlice)); err != nil {
		t.Fatalf("EmergencyStop 失败: %v", err)
	}
	waitUntil("Hub KV 与 ListAgents 实时反映 DEAD/stop_locked/StopEpoch=1", func() bool {
		var kvAg nervv1.Agent
		if err := hub.backend.getProtoKV(ctx, kvBucketAgents, agentID, &kvAg); err != nil {
			return false
		}
		return kvAg.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
			kvAg.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED &&
			kvAg.GetBlockedReason() == "stop_locked" &&
			kvAg.GetStopEpoch() >= 1 &&
			kvAg.GetRunEpoch() == 2
	})
	expAfterStop, err := diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: agentID,
	}), authID, "human:alice", ownerAlice))
	if err != nil {
		t.Fatalf("急停后 Hub 跨节点 ExplainAgent 失败: %v", err)
	}
	if e := expAfterStop.Msg.GetExplanation(); e.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD ||
		e.GetBlockedReason() != "stop_locked" || e.GetStopEpoch() < 1 || e.GetRunEpoch() != 2 {
		t.Fatalf("急停后跨节点 ExplainAgent 字段不符: %+v", e)
	}
}

// TestAgentResourceRevStableAcrossRuntimeStateUpdates 验证实时运行态同步写回 nerv_agents KV 时，
// agentResourceRevFromEntry 严格保持权威资源版本稳定（不因 KV Revision 递增误伤 P1-12 在途权限卡），
// 仅在 RunEpoch / BaselineRev 真正升代时单调递增。
func TestAgentResourceRevStableAcrossRuntimeStateUpdates(t *testing.T) {
	mkEntry := func(kvRev uint64, ag *nervv1.Agent) spi.KVEntry {
		raw, err := proto.Marshal(ag)
		if err != nil {
			t.Fatal(err)
		}
		return spi.KVEntry{Key: ag.GetAgentId(), Value: raw, Revision: kvRev}
	}

	base := &nervv1.Agent{
		AgentId:      "ag-rev-1",
		RunEpoch:     1,
		BaselineRev:  1,
		RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	if got := agentResourceRevFromEntry(mkEntry(1, base)); got != 1 {
		t.Fatalf("初始 resource_rev 期望 1，实际 %d", got)
	}

	blocked := proto.Clone(base).(*nervv1.Agent)
	blocked.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
	blocked.TurnOpen = true
	blocked.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
	blocked.BlockedReason = "awaiting_human"
	if got := agentResourceRevFromEntry(mkEntry(9, blocked)); got != 1 {
		t.Fatalf("运行态写回刷新 KV Revision 后 resource_rev 必须保持 1 防误杀在途权限卡，实际 %d", got)
	}

	respawned := proto.Clone(base).(*nervv1.Agent)
	respawned.RunEpoch = 2
	if got := agentResourceRevFromEntry(mkEntry(10, respawned)); got != 2 {
		t.Fatalf("RunEpoch 升代后 resource_rev 必须递增至 2，实际 %d", got)
	}

	upgraded := proto.Clone(respawned).(*nervv1.Agent)
	upgraded.BaselineRev = 2
	if got := agentResourceRevFromEntry(mkEntry(11, upgraded)); got != 3 {
		t.Fatalf("BaselineRev 升代后 resource_rev 必须递增至 3，实际 %d", got)
	}
}
