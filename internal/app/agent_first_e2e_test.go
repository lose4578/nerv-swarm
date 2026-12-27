package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// probingFakeDriver 包装 FakeDriver 并实现 spi.ModelCatalogProber，用于记录真实下发的 SpawnSpec 与 ProbeModels 调用次数。
type probingFakeDriver struct {
	*fakedriver.FakeDriver

	catalog          *nervv1alpha1.HarnessModelCatalog
	probeModelsCalls atomic.Int32

	mu         sync.Mutex
	spawns     []spi.SpawnSpec
	respawns   []spi.SpawnSpec
	submitText []string
}

var (
	_ spi.HarnessDriver      = (*probingFakeDriver)(nil)
	_ spi.ModelCatalogProber = (*probingFakeDriver)(nil)
)

func (d *probingFakeDriver) ProbeModels(_ context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	d.probeModelsCalls.Add(1)
	cat := proto.Clone(d.catalog).(*nervv1alpha1.HarnessModelCatalog)
	cat.ProbedAt = timestamppb.Now()
	return cat, nil
}

func (d *probingFakeDriver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	d.mu.Lock()
	d.spawns = append(d.spawns, spec)
	d.mu.Unlock()
	return d.FakeDriver.Spawn(ctx, key, spec)
}

func (d *probingFakeDriver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	d.mu.Lock()
	d.respawns = append(d.respawns, spec.Spawn)
	d.mu.Unlock()
	return d.FakeDriver.ForkFromHandoff(ctx, key, spec)
}

func (d *probingFakeDriver) SubmitTurn(ctx context.Context, handle spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame != nil && len(frame.GetPayload()) > 0 {
		d.mu.Lock()
		d.submitText = append(d.submitText, string(frame.GetPayload()))
		d.mu.Unlock()
	}
	return d.FakeDriver.SubmitTurn(ctx, handle, key, frame)
}

func (d *probingFakeDriver) lastSpawn() (spi.SpawnSpec, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.spawns) == 0 {
		return spi.SpawnSpec{}, false
	}
	return d.spawns[len(d.spawns)-1], true
}

func (d *probingFakeDriver) lastRespawn() (spi.SpawnSpec, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.respawns) == 0 {
		return spi.SpawnSpec{}, false
	}
	return d.respawns[len(d.respawns)-1], true
}

func (d *probingFakeDriver) receivedPayloadContaining(substr string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, s := range d.submitText {
		if strings.Contains(s, substr) {
			return true
		}
	}
	return false
}

// TestAgentFirst_HubAndTwoNodesE2E 搭建真实 Hub(rt=nil) + 2 Worker Node（经 NATS LeafNode），端到端验证：
// 1. BrowseNodeDirectories（含权限/TCB 隔离、隐藏目录过滤与 .git 识别）与 ListNodeHarnessModels（含 5min TTL 缓存、refresh=true 重探与非 Prober 回退）；
// 2. StartAgent(work_dir, permission_mode, effort) 全链路校验、透传、McpBaseURL 能力路径注入与 RespawnFromHandoff 持久继承；
// 3. Node A 领路 coordinator 经 Gatekeeper 能力路径调用 swarm_ctl(nodes/add/status/steer/kill) 跨节点在 Node B 拉起真实 Worker；
// 4. Node B Worker 经能力路径调 board_post 回流至 Hub 权威流并实时扇出至 Hub TailScope，且 room_ctl(create/invite) 真实邀请不关房。
func TestAgentFirst_HubAndTwoNodesE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const (
		authorityID = "hub-agent-first"
		ownerID     = "owner_alice"
		subjectID   = "human:alice"
		nodeAID     = "worker-node-a"
		nodeBID     = "worker-node-b"
	)

	// 1. 启动真实 Hub（严守 rt=nil）。
	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Agent-First Hub",
		NodeID:               "hub-af-main",
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())
	if hub.backend.rt != nil {
		t.Fatal("Hub 侧 rt 必须恒为 nil")
	}

	// 2. 构造 Node A 与 Node B 驱动注册表（含 ModelCatalogProber 与非 Prober 基础驱动）。
	drvA := &probingFakeDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:        "sdk",
			SupportsSteer:     true,
			AutoCompleteTurns: true,
			OwnerID:           ownerID,
			NodeID:            nodeAID,
		}),
		catalog: &nervv1alpha1.HarnessModelCatalog{
			Harness:       "sdk",
			Installed:     true,
			Version:       "1.2.0-node-a",
			DefaultModel:  "gpt-6.3-astra",
			DefaultEffort: "high",
			Models: []*nervv1alpha1.ModelOption{
				{
					Id:            "gpt-6.3-astra",
					DisplayName:   "GPT 6.3 Astra",
					Provider:      "openai",
					EffortLevels:  []string{"low", "medium", "high", "xhigh"},
					DefaultEffort: "high",
				},
			},
		},
	}
	plainDrvA := fakedriver.NewFakeDriver(fakedriver.Config{
		DriverName: "pi",
		Version:    "0.9.0-plain",
		OwnerID:    ownerID,
		NodeID:     nodeAID,
	})
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatalf("注册 Node A sdk 驱动失败: %v", err)
	}
	if err := regA.Register("pi", plainDrvA); err != nil {
		t.Fatalf("注册 Node A pi 驱动失败: %v", err)
	}

	drvB := &probingFakeDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:        "sdk",
			SupportsSteer:     true,
			AutoCompleteTurns: true,
			OwnerID:           ownerID,
			NodeID:            nodeBID,
		}),
		catalog: &nervv1alpha1.HarnessModelCatalog{
			Harness:       "sdk",
			Installed:     true,
			Version:       "2.1.0-node-b",
			DefaultModel:  "claude-opus-5-6",
			DefaultEffort: "xhigh",
			Models: []*nervv1alpha1.ModelOption{
				{
					Id:            "claude-opus-5-6",
					DisplayName:   "Claude Opus 5.6",
					Provider:      "anthropic",
					EffortLevels:  []string{"low", "medium", "high", "xhigh", "max"},
					DefaultEffort: "xhigh",
				},
			},
		},
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", drvB); err != nil {
		t.Fatalf("注册 Node B sdk 驱动失败: %v", err)
	}

	nodeA, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authorityID,
		NodeID:               nodeAID,
		OwnerID:              ownerID,
		BeaconInterval:       150 * time.Millisecond,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, regA)
	if err != nil {
		t.Fatalf("StartNode(%s) 失败: %v", nodeAID, err)
	}
	defer nodeA.Close(context.Background())

	nodeB, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authorityID,
		NodeID:               nodeBID,
		OwnerID:              ownerID,
		BeaconInterval:       150 * time.Millisecond,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, regB)
	if err != nil {
		t.Fatalf("StartNode(%s) 失败: %v", nodeBID, err)
	}
	defer nodeB.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	hubMesh := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	hubSwarm := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	hubCollab := nervv1connect.NewCollabServiceClient(httpCli, hub.ListenURL)
	hubStream := nervv1connect.NewStreamServiceClient(httpCli, hub.ListenURL)
	hubLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)
	tcbLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.TCBListenURL)

	mkKey := func(scope, opID string) *nervv1.OpKey {
		return &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   subjectID,
			TargetScope: scope,
			OpId:        opID,
		}
	}

	waitUntil := func(desc string, fn func() bool) {
		t.Helper()
		dl := time.Now().Add(15 * time.Second)
		for time.Now().Before(dl) {
			if fn() {
				return
			}
			time.Sleep(40 * time.Millisecond)
		}
		t.Fatalf("等待超时: %s", desc)
	}

	// 等待两个节点完成首次自动 Beacon 上报并处于 PENDING。
	for _, nid := range []string{nodeAID, nodeBID} {
		nodeID := nid
		waitUntil("节点 "+nodeID+" 完成首次 Beacon 上报", func() bool {
			resp, gErr := hubMesh.GetNode(ctx, withIdentity(connect.NewRequest(&nervv1.GetNodeRequest{NodeId: nodeID}), authorityID, subjectID, ownerID))
			return gErr == nil && resp.Msg.GetNode().GetOnline() && len(resp.Msg.GetNode().GetBeacon().GetHarnesses()) > 0
		})
	}

	// PENDING 节点在未审批前必须拒绝对外目录浏览。
	if _, err := hubLife.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId: nodeAID,
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("PENDING 节点 BrowseNodeDirectories 应返 PermissionDenied，实际: %v", err)
	}

	// 审批 Node A 与 Node B 为 ACTIVE。
	for i, nid := range []string{nodeAID, nodeBID} {
		upd, err := hubMesh.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
			OpKey:       mkKey(authorityID+"/node/"+nid, fmt.Sprintf("op-act-%d", i)),
			NodeId:      nid,
			TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
		}), authorityID, subjectID, ownerID))
		if err != nil || upd.Msg.GetPendingCardId() == "" {
			t.Fatalf("UpdateNodeState(%s) 失败: resp=%+v err=%v", nid, upd, err)
		}
		if _, err := tcbInbox.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            mkKey(authorityID+"/card/"+upd.Msg.GetPendingCardId(), fmt.Sprintf("op-card-%d", i)),
			CardId:           upd.Msg.GetPendingCardId(),
			ExpectedCardRev:  1,
			DecisionOptionId: "approve",
		}), authorityID, subjectID, ownerID)); err != nil {
			t.Fatalf("审批节点 %s 失败: %v", nid, err)
		}
	}

	// 校验 TCB 监听器严禁暴露 BrowseNodeDirectories 与 ListNodeHarnessModels（绝不挂 tcbMux）。
	if _, err := tcbLife.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId: nodeAID,
	}), authorityID, subjectID, ownerID)); err == nil {
		t.Fatal("TCB 监听器严禁挂载 BrowseNodeDirectories")
	}
	if _, err := tcbLife.ListNodeHarnessModels(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListNodeHarnessModelsRequest{
		NodeId: nodeAID,
	}), authorityID, subjectID, ownerID)); err == nil {
		t.Fatal("TCB 监听器严禁挂载 ListNodeHarnessModels")
	}

	// 校验非人类主体与跨 Owner 均硬拒收。
	agentReq := connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{NodeId: nodeAID})
	agentReq.Header().Set("X-Nerv-Issuer", authorityID)
	agentReq.Header().Set("X-Nerv-Subject", "agent_evil")
	agentReq.Header().Set("X-Nerv-Owner", ownerID)
	agentReq.Header().Set("X-Nerv-Principal-Kind", "agent")
	if _, err := hubLife.BrowseNodeDirectories(ctx, agentReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("非人类主体调用 BrowseNodeDirectories 必须返 PermissionDenied，实际: %v", err)
	}
	if _, err := hubLife.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId: nodeAID,
	}), authorityID, "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner BrowseNodeDirectories 必须返 PermissionDenied，实际: %v", err)
	}

	// 3. 验证 BrowseNodeDirectories（含 .git 识别与隐藏目录开关）。
	workRoot := t.TempDir()
	workDirA := filepath.Join(workRoot, "repo-alpha")
	workDirB := filepath.Join(workRoot, "plain-beta")
	hiddenDir := filepath.Join(workRoot, ".hidden-dir")
	for _, d := range []string{filepath.Join(workDirA, ".git"), workDirB, hiddenDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("创建测试目录 %s 失败: %v", d, err)
		}
	}
	if err := os.WriteFile(filepath.Join(workRoot, "README.md"), []byte("do not list files"), 0o644); err != nil {
		t.Fatalf("创建测试文件失败: %v", err)
	}

	browseResp, err := hubLife.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId:     nodeAID,
		Path:       workRoot,
		ShowHidden: false,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("BrowseNodeDirectories 失败: %v", err)
	}
	if browseResp.Msg.GetResolvedPath() != workRoot || browseResp.Msg.GetParentPath() == "" || browseResp.Msg.GetHomeDir() == "" {
		t.Fatalf("BrowseNodeDirectories 路径信息异常: %+v", browseResp.Msg)
	}
	if len(browseResp.Msg.GetEntries()) != 2 {
		t.Fatalf("默认隐藏过滤后应仅返回 2 个子目录，实际 %d: %+v", len(browseResp.Msg.GetEntries()), browseResp.Msg.GetEntries())
	}
	entryByName := map[string]*nervv1alpha1.DirectoryEntry{}
	for _, e := range browseResp.Msg.GetEntries() {
		entryByName[e.GetName()] = e
	}
	if !entryByName["repo-alpha"].GetIsGitRepo() || entryByName["plain-beta"].GetIsGitRepo() {
		t.Fatalf("is_git_repo 识别异常: alpha=%v beta=%v", entryByName["repo-alpha"].GetIsGitRepo(), entryByName["plain-beta"].GetIsGitRepo())
	}

	browseHiddenResp, err := hubLife.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId:     nodeAID,
		Path:       workRoot,
		ShowHidden: true,
	}), authorityID, subjectID, ownerID))
	if err != nil || len(browseHiddenResp.Msg.GetEntries()) != 3 {
		t.Fatalf("show_hidden=true 应返回 3 个子目录，实际 len=%d err=%v", len(browseHiddenResp.Msg.GetEntries()), err)
	}

	// 4. 验证 ListNodeHarnessModels（含缓存命中、非 Prober 回退与 refresh=true 即时重探）。
	modelsA, err := hubLife.ListNodeHarnessModels(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListNodeHarnessModelsRequest{
		NodeId:  nodeAID,
		Refresh: false,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("ListNodeHarnessModels(nodeA) 失败: %v", err)
	}
	var foundSDK, foundPI bool
	for _, h := range modelsA.Msg.GetHarnesses() {
		switch h.GetHarness() {
		case "sdk":
			foundSDK = true
			if !h.GetInstalled() || h.GetDefaultModel() != "gpt-6.3-astra" || h.GetDefaultEffort() != "high" || len(h.GetModels()) != 1 {
				t.Fatalf("Node A sdk 模型目录不符: %+v", h)
			}
		case "pi":
			foundPI = true
			if !h.GetInstalled() || h.GetVersion() != "0.9.0-plain" {
				t.Fatalf("Node A 非 ModelCatalogProber 回退目录不符: %+v", h)
			}
		}
	}
	if !foundSDK || !foundPI {
		t.Fatalf("Node A 模型目录缺少驱动: sdk=%v pi=%v", foundSDK, foundPI)
	}
	beforeRefreshCalls := drvA.probeModelsCalls.Load()
	if _, err := hubLife.ListNodeHarnessModels(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListNodeHarnessModelsRequest{
		NodeId:  nodeAID,
		Refresh: true,
	}), authorityID, subjectID, ownerID)); err != nil {
		t.Fatalf("ListNodeHarnessModels(refresh=true) 失败: %v", err)
	}
	if after := drvA.probeModelsCalls.Load(); after <= beforeRefreshCalls {
		t.Fatalf("refresh=true 必须触发立即重探: before=%d after=%d", beforeRefreshCalls, after)
	}

	// 5. 创建 Swarm 并启动 Node A 上的领路 coordinator（携带 work_dir / permission_mode / effort）。
	swResp, err := hubSwarm.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             mkKey(authorityID+"/swarm/init", "op-af-sw-1"),
		InitialBriefTitle: "Agent-First E2E Swarm",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()
	boardScope := fmt.Sprintf("board://%s/%s/1", authorityID, swarmID)

	// 不存在的 work_dir 必须在目标节点校验阶段被拒绝。
	if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-bad-wd"),
		SwarmId: swarmID,
		NodeId:  nodeAID,
		Harness: "sdk",
		Role:    "coordinator",
		WorkDir: filepath.Join(workRoot, "does-not-exist"),
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("不存在的 work_dir 应返回 NotFound，实际: %v", err)
	}

	coordResp, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:          mkKey(authorityID+"/swarm/"+swarmID, "op-start-coord"),
		SwarmId:        swarmID,
		NodeId:         nodeAID,
		Harness:        "sdk",
		Model:          "gpt-6.3-astra",
		Role:           "coordinator",
		Name:           "lead-coord",
		WorkDir:        workDirA,
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		Effort:         "high",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("启动 Node A 领路 coordinator 失败: %v", err)
	}
	coordAg := coordResp.Msg.GetAgent()
	coordID := coordAg.GetAgentId()
	coordSpawn, ok := drvA.lastSpawn()
	if !ok {
		t.Fatal("Node A 驱动未收到 coordinator Spawn 调用")
	}
	if coordSpawn.WorkDir != workDirA ||
		coordSpawn.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE ||
		coordSpawn.Effort != "high" ||
		coordSpawn.Model != "gpt-6.3-astra" {
		t.Fatalf("coordinator SpawnSpec 透传不符: %+v", coordSpawn)
	}
	if !strings.Contains(coordSpawn.McpEndpointURL, "/a/") || !strings.HasSuffix(coordSpawn.McpEndpointURL, mcp.PathGatekeeper) {
		t.Fatalf("coordinator 必须获得 per-agent 能力路径 Gatekeeper MCP URL，实际: %q", coordSpawn.McpEndpointURL)
	}

	// 校验 AgentRecord 持久化保留 WorkDir / PermissionMode / Effort。
	coordRec, err := nodeA.Runtime.Runner.GetAgent(ctx, coordID)
	if err != nil || coordRec.WorkDir != workDirA || coordRec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE || coordRec.Effort != "high" {
		t.Fatalf("AgentRecord 未持久化 WorkDir/PermissionMode/Effort: rec=%+v err=%v", coordRec, err)
	}

	// 订阅 Hub TailScope，验证 Node B Worker 经 MCP board_post 回流至 Hub 后实时推送至网页订阅端。
	tailCtx, tailCancel := context.WithCancel(ctx)
	defer tailCancel()
	tailStream, err := hubStream.TailScope(tailCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: boardScope,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("订阅 Hub TailScope 失败: %v", err)
	}
	tailMsgCh := make(chan *nervv1.BoardMessage, 32)
	go func() {
		defer tailStream.Close()
		for tailStream.Receive() {
			if m := tailStream.Msg().GetMessage(); m != nil {
				select {
				case tailMsgCh <- m:
				default:
				}
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)

	// MCP JSON-RPC 辅助调用（故意附带伪造 X-Nerv-Agent-Id 头验证能力路径代理强制覆盖不可伪造）。
	callMCP := func(mcpURL string, reqBody map[string]any) map[string]any {
		t.Helper()
		raw, _ := json.Marshal(reqBody)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, mcpURL, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(mcp.HeaderAgentID, "forged-attacker-id")
		resp, err := httpCli.Do(req)
		if err != nil {
			t.Fatalf("调用 MCP %s 失败: %v", mcpURL, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("MCP HTTP 状态异常 %d: %s", resp.StatusCode, string(body))
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("解析 MCP 响应失败: %v body=%s", err, string(body))
		}
		if out["error"] != nil {
			t.Fatalf("MCP 返回错误: %v", out["error"])
		}
		return out
	}

	// 6. 验证 Gatekeeper tools/list 严格 13 工具数，并通过能力路径调 swarm_ctl(nodes)。
	tlResp := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/list",
	})
	toolsArr := tlResp["result"].(map[string]any)["tools"].([]any)
	if len(toolsArr) != 13 {
		t.Fatalf("Gatekeeper MCP 工具数必须严格为 13，实际 %d", len(toolsArr))
	}

	nodesResp := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/call",
		"params": map[string]any{
			"name":      "swarm_ctl",
			"arguments": map[string]any{"action": "nodes"},
		},
	})
	nodesSC := nodesResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	nodesList := nodesSC["nodes"].([]any)
	seenNodes := map[string]bool{}
	for _, rawN := range nodesList {
		nm := rawN.(map[string]any)
		seenNodes[nm["node_id"].(string)] = true
	}
	if !seenNodes[nodeAID] || !seenNodes[nodeBID] {
		t.Fatalf("swarm_ctl(nodes) 应看到全网两个节点，实际: %+v", seenNodes)
	}

	// 7. Node A 领路 coordinator 经 swarm_ctl(add) 跨节点在 Node B 拉起真实 Worker。
	addResp := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{
			"name": "swarm_ctl",
			"arguments": map[string]any{
				"action":          "add",
				"node_id":         nodeBID,
				"name":            "worker-b",
				"role":            "worker",
				"harness":         "sdk",
				"model":           "claude-opus-5-6",
				"effort":          "xhigh",
				"work_dir":        workDirB,
				"permission_mode": "read_only",
				"brief":           "请在 Node B 完成端到端验证并回报结果",
			},
		},
	})
	addSC := addResp["result"].(map[string]any)["structuredContent"].(map[string]any)
	workerBID, _ := addSC["agent_id"].(string)
	if workerBID == "" || addSC["node_id"] != nodeBID {
		t.Fatalf("swarm_ctl(add) 返回异常: %+v", addSC)
	}

	workerBSpawn, ok := drvB.lastSpawn()
	if !ok {
		t.Fatal("Node B 驱动未收到跨节点拉起的 worker-b Spawn 调用")
	}
	if workerBSpawn.WorkDir != workDirB ||
		workerBSpawn.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY ||
		workerBSpawn.Effort != "xhigh" ||
		workerBSpawn.Model != "claude-opus-5-6" {
		t.Fatalf("Node B worker SpawnSpec 透传不符: %+v", workerBSpawn)
	}
	if !strings.Contains(workerBSpawn.McpEndpointURL, "/a/") || !strings.HasSuffix(workerBSpawn.McpEndpointURL, mcp.PathWorker) {
		t.Fatalf("Node B worker 必须获得 per-agent 能力路径 Worker MCP URL，实际: %q", workerBSpawn.McpEndpointURL)
	}

	// 校验初始简报已由 Hub 投递泵送达 Node B worker。
	waitUntil("Node B worker 收到初始简报投递", func() bool {
		return drvB.receivedPayloadContaining("请在 Node B 完成端到端验证并回报结果")
	})

	// 校验 Node A coordinator 调 swarm_ctl(status) 可见跨节点两成员。
	statusResp := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "swarm_ctl", "arguments": map[string]any{"action": "status"}},
	})
	members := statusResp["result"].(map[string]any)["structuredContent"].(map[string]any)["members"].([]any)
	if len(members) < 2 {
		t.Fatalf("swarm_ctl(status) 应可见跨节点 2 成员，实际 %d: %+v", len(members), members)
	}

	// 8. Node B worker 经自身能力路径 MCP URL 调 board_post 回流到 Hub 权威流与 TailScope！
	const workerDoneBody = "Node B worker 端到端交付完成"
	callMCP(workerBSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "tools/call",
		"params": map[string]any{
			"name": "board_post",
			"arguments": map[string]any{
				"body":     workerDoneBody,
				"intent":   "done",
				"mentions": []string{coordID},
			},
		},
	})

	// 核验 Hub 权威 ReadMessages 读到该消息且发送者归因严格为 workerBID（未被伪造头污染）。
	readHubResp, err := hubCollab.ReadMessages(ctx, withIdentity(connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: boardScope,
		Limit:    20,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("Hub ReadMessages 失败: %v", err)
	}
	var workerDoneSeq uint64
	var workerDoneURI string
	for _, m := range readHubResp.Msg.GetMessages() {
		if m.GetBody() == workerDoneBody {
			if m.GetFrom() != workerBID {
				t.Fatalf("能力路径归因错误：期望 from=%s，实际 from=%s", workerBID, m.GetFrom())
			}
			workerDoneSeq = m.GetRef().GetSeq()
			workerDoneURI = m.GetEventUri()
		}
	}
	if workerDoneSeq == 0 {
		t.Fatalf("Hub 权威流未收到 Node B worker 通过 MCP board_post 发送的消息: %+v", readHubResp.Msg.GetMessages())
	}

	// 核验 Hub TailScope 实时收到该消息。
	gotTail := false
	tailDeadline := time.After(5 * time.Second)
	for !gotTail {
		select {
		case m := <-tailMsgCh:
			if m.GetBody() == workerDoneBody && m.GetFrom() == workerBID {
				gotTail = true
			}
		case <-tailDeadline:
			t.Fatal("超时未在 Hub TailScope 收到 Node B worker 的 board_post 实时广播")
		}
	}

	// 核验 Node A coordinator 自动收到 Hub 投递的 @mention，且经 MCP board_read(seqs) 与 ref_get 查回 Hub 权威消息。
	waitUntil("Node A coordinator 收到 Node B worker 回报投递", func() bool {
		return drvA.receivedPayloadContaining(workerDoneBody)
	})
	coordRead := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "tools/call",
		"params": map[string]any{"name": "board_read", "arguments": map[string]any{"seqs": []uint64{workerDoneSeq}}},
	})
	rawCoordRead, _ := json.Marshal(coordRead)
	if !strings.Contains(string(rawCoordRead), workerDoneBody) {
		t.Fatalf("Node A coordinator board_read(seqs) 未经 Hub 代理查回 Node B 消息: %s", string(rawCoordRead))
	}
	coordRef := callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 61, "method": "tools/call",
		"params": map[string]any{"name": "ref_get", "arguments": map[string]any{"uri": workerDoneURI}},
	})
	rawCoordRef, _ := json.Marshal(coordRef)
	if !strings.Contains(string(rawCoordRef), workerDoneBody) {
		t.Fatalf("Node A coordinator ref_get 未经 Hub 代理查回 Node B 消息: %s", string(rawCoordRef))
	}

	// 9. 验证 room_ctl(create) 同步至 Hub kvBucketRooms，且 room_ctl(invite) 真实邀请成员（绝不关房！）。
	const roomID = "af-room-1"
	roomScope := fmt.Sprintf("room://%s/%s/1", authorityID, roomID)
	callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "tools/call",
		"params": map[string]any{
			"name": "room_ctl",
			"arguments": map[string]any{
				"action":       "create",
				"room_id":      roomID,
				"rhythm":       "free_floor",
				"participants": []string{coordID},
			},
		},
	})
	callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 8, "method": "tools/call",
		"params": map[string]any{
			"name": "room_ctl",
			"arguments": map[string]any{
				"action":       "invite",
				"room_id":      roomID,
				"participants": []string{workerBID},
			},
		},
	})
	rmResp, err := hubCollab.GetRoom(ctx, withIdentity(connect.NewRequest(&nervv1.GetRoomRequest{
		RoomScopeRef: roomScope,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("Hub GetRoom 失败（kvBucketRooms 未同步）: %v", err)
	}
	if rmResp.Msg.GetRoom().GetClosed() {
		t.Fatal("room_ctl(invite) Bug 回归：邀请成员绝不可关闭/归档会议室")
	}
	// 被邀请的 Node B worker 应可立即在会议室发言。
	callMCP(workerBSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 9, "method": "tools/call",
		"params": map[string]any{
			"name": "board_post",
			"arguments": map[string]any{
				"scope_ref": roomScope,
				"body":      "受邀后在会议室发言成功",
			},
		},
	})

	// 10. 验证跨节点 swarm_ctl(respawn) 继承 WorkDir/PermissionMode/Effort，以及 swarm_ctl(kill) 真实终止。
	callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 10, "method": "tools/call",
		"params": map[string]any{
			"name":      "swarm_ctl",
			"arguments": map[string]any{"action": "respawn", "name": "worker-b"},
		},
	})
	respawnSpec, ok := drvB.lastRespawn()
	if !ok {
		t.Fatal("Node B 未收到 worker-b 的 ForkFromHandoff 重启调用")
	}
	if respawnSpec.WorkDir != workDirB ||
		respawnSpec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY ||
		respawnSpec.Effort != "xhigh" ||
		!strings.Contains(respawnSpec.McpEndpointURL, "/a/") {
		t.Fatalf("RespawnFromHandoff 未继承 WorkDir/PermissionMode/Effort/McpBaseURL: %+v", respawnSpec)
	}

	callMCP(coordSpawn.McpEndpointURL, map[string]any{
		"jsonrpc": "2.0", "id": 11, "method": "tools/call",
		"params": map[string]any{
			"name":      "swarm_ctl",
			"arguments": map[string]any{"action": "kill", "name": "worker-b"},
		},
	})
	wBRec, err := nodeB.Runtime.Runner.GetAgent(ctx, workerBID)
	if err != nil || wBRec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("跨节点 swarm_ctl(kill) 后 Node B worker 必须进入 DEAD: rec=%+v err=%v", wBRec, err)
	}
}
