package app

import (
	"bytes"
	"context"
	"encoding/json"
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
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

// TestNodeJoin_EndToEnd 真实 Hub + Node 端到端闭环验证：
// 1. Join Token 签发（KV 仅存 SHA-256，无明文）+ 列表只读元数据 + 吊销/过期硬拒 AUTH_DENIED；
// 2. 并发防双花 CAS 原子兑换（N 路并发严格仅 1 路成功，其余全返 PermissionDenied）；
// 3. Node 通过 --hub + --join-token 自动兑换落盘 node-join.json(0600) 与 hub-nats-ca.pem(0600)；
// 4. 自动 Beacon 上报进 PENDING + 驱动能力实测写入 nerv_capability_evidence（ListCapabilityEvidence 返回非空 Entries）+ GetTopology 含真实 Edges；
// 5. approve 生成签字卡并签字激活为 ACTIVE，后续周期 Beacon 绝不覆写 ACTIVE 状态；
// 6. Node 关闭后仅传 DataDir（无 --join-token / 无 --hub-nats）重启，自动从 node-join.json 恢复连接并继续保持 ACTIVE 与在线拓扑边。
func TestNodeJoin_EndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const (
		authorityID = "hub-epic2"
		ownerID     = "owner_alice"
		subjectID   = "human:alice"
	)

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Epic2 Hub",
		NodeID:               "hub-epic2-main",
		OwnerID:              ownerID,
		NATSTLS:              true,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	hubCAPEM := hub.Transport.TLSCAPEM()
	if len(hubCAPEM) == 0 {
		t.Fatal("Hub 开启 NATSTLS 后必须生成非空 Root CA PEM")
	}

	httpCli := &http.Client{Timeout: 10 * time.Second}
	joinCli := nervv1alpha1connect.NewNodeJoinServiceClient(httpCli, hub.ListenURL)
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	diagCli := nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)

	mkKey := func(scope, opID string) *nervv1.OpKey {
		return &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   subjectID,
			TargetScope: scope,
			OpId:        opID,
		}
	}

	// 1. 签发令牌并验证 KV 桶 nerv_join_tokens 绝不含明文。
	createResp, err := joinCli.CreateJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:           mkKey(authorityID+"/mesh/join-token", "op-jt-1"),
		TtlSeconds:      600,
		SuggestedNodeId: "worker-epic2-auto",
		SuggestedTrack:  nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
		AllowedSwarms:   []string{"sw-alpha"},
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("CreateJoinToken 失败: %v", err)
	}
	plainTok := createResp.Msg.GetJoinToken()
	if !strings.HasPrefix(plainTok, "njt_") || len(plainTok) < 40 {
		t.Fatalf("Join Token 格式异常: %q", plainTok)
	}
	if !strings.Contains(createResp.Msg.GetJoinCommand(), "nervctl node join --hub ") || !strings.Contains(createResp.Msg.GetJoinCommand(), plainTok) {
		t.Fatalf("join_command 格式异常: %q", createResp.Msg.GetJoinCommand())
	}

	// 校验 KV 桶内不存在明文 join_token，仅存哈希与元数据。
	for _, k := range hub.backend.listBucketKeys(ctx, kvBucketJoinTokens) {
		ent, gErr := hub.Transport.KVStore().Get(ctx, kvBucketJoinTokens, k)
		if gErr == nil && bytes.Contains(ent.Value, []byte(plainTok)) {
			t.Fatalf("安全违例：KV 桶 %s 键 %s 中包含明文 join_token", kvBucketJoinTokens, k)
		}
	}

	// 校验 ListJoinTokens 仅返回元数据且不含明文。
	listResp, err := joinCli.ListJoinTokens(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{}), authorityID, subjectID, ownerID))
	if err != nil || len(listResp.Msg.GetTokens()) != 1 || listResp.Msg.GetTokens()[0].GetTokenId() != createResp.Msg.GetTokenId() {
		t.Fatalf("ListJoinTokens 结果异常: resp=%+v err=%v", listResp, err)
	}

	// 2. 验证 RevokeJoinToken 与已吊销令牌兑换硬拒 AUTH_DENIED。
	revCreate, err := joinCli.CreateJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:      mkKey(authorityID+"/mesh/join-token", "op-jt-revoke"),
		TtlSeconds: 600,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("签发待吊销令牌失败: %v", err)
	}
	revResp, err := joinCli.RevokeJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.RevokeJoinTokenRequest{
		OpKey:   mkKey(authorityID+"/mesh/join-token", "op-jt-do-revoke"),
		TokenId: revCreate.Msg.GetTokenId(),
		Reason:  "测试吊销",
	}), authorityID, subjectID, ownerID))
	if err != nil || revResp.Msg.GetToken().GetState() != nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_REVOKED {
		t.Fatalf("RevokeJoinToken 失败: resp=%+v err=%v", revResp, err)
	}
	if _, err := joinCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: revCreate.Msg.GetJoinToken(),
		NodeId:    "node-revoked-try",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("已吊销令牌兑换必须返回 PermissionDenied，实际: %v", err)
	}

	// 3. 验证并发 CAS 防双花：签发一个测试令牌，16 并发兑换严格仅 1 个成功，其余 15 个全返回 PermissionDenied。
	raceCreate, err := joinCli.CreateJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:           mkKey(authorityID+"/mesh/join-token", "op-jt-race"),
		TtlSeconds:      600,
		SuggestedNodeId: "worker-race-node",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("签发并发测试令牌失败: %v", err)
	}
	const racers = 16
	var okCount, deniedCount atomic.Int32
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			_, exErr := joinCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
				JoinToken: raceCreate.Msg.GetJoinToken(),
				NodeId:    "worker-race-node",
			}))
			if exErr == nil {
				okCount.Add(1)
			} else if connect.CodeOf(exErr) == connect.CodePermissionDenied {
				deniedCount.Add(1)
			} else {
				t.Errorf("并发兑换出现非预期错误码: %v", exErr)
			}
		}()
	}
	close(startGate)
	wg.Wait()
	if okCount.Load() != 1 || deniedCount.Load() != racers-1 {
		t.Fatalf("CAS 防双花违例：期望 1 成功 + %d 拒绝，实际 ok=%d denied=%d", racers-1, okCount.Load(), deniedCount.Load())
	}

	// 4. Node 经 HubHTTPURL + JoinToken 一键入网，自动落盘 node-join.json(0600) 与 hub-nats-ca.pem(0600)，并立即启动自动 Beacon。
	nodeDataDir := t.TempDir()
	buildWorkerDrivers := func() *shared.Registry {
		reg := shared.NewRegistry()
		_ = reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:    "sdk",
			Binary:        "nerv-sdk-worker",
			Version:       "3.2.1",
			SupportsSteer: true,
			SupportsPerm:  true,
		}))
		return reg
	}

	worker1, err := StartNode(ctx, CommonFlags{
		DataDir:        nodeDataDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		HubHTTPURL:     hub.ListenURL,
		JoinToken:      plainTok,
		BeaconInterval: 40 * time.Millisecond,
		LocalTrustOnly: true,
	}, buildWorkerDrivers())
	if err != nil {
		t.Fatalf("Node 使用 Join Token 启动失败: %v", err)
	}
	worker1Closed := false
	defer func() {
		if !worker1Closed {
			_ = worker1.Close(context.Background())
		}
	}()

	const joinedNodeID = "worker-epic2-auto"
	if worker1.Config.NodeID != joinedNodeID {
		t.Fatalf("Node 应继承令牌 suggested_node_id=%q，实际=%q", joinedNodeID, worker1.Config.NodeID)
	}

	// 检查 node-join.json 与 hub-nats-ca.pem 均以 0600 落盘。
	joinJSONPath := filepath.Join(nodeDataDir, nodeJoinCredsFileName)
	joinInfo, err := os.Stat(joinJSONPath)
	if err != nil || joinInfo.Mode().Perm() != 0o600 {
		t.Fatalf("node-join.json 未落盘或权限非 0600: info=%v err=%v", joinInfo, err)
	}
	rawJoin, err := os.ReadFile(joinJSONPath)
	if err != nil {
		t.Fatalf("读取 node-join.json 失败: %v", err)
	}
	var savedCreds nodeJoinCredentials
	if err := json.Unmarshal(rawJoin, &savedCreds); err != nil {
		t.Fatalf("解析 node-join.json 失败: %v", err)
	}
	if savedCreds.NodeID != joinedNodeID || savedCreds.AuthorityID != authorityID || savedCreds.OwnerID != ownerID {
		t.Fatalf("node-join.json 凭据内容异常: %+v", savedCreds)
	}
	caPath := filepath.Join(nodeDataDir, hubNATSCAPEMFileName)
	caBytes, err := os.ReadFile(caPath)
	if err != nil || !bytes.Equal(caBytes, hubCAPEM) {
		t.Fatalf("hub-nats-ca.pem 透传失败: err=%v got=%q", err, string(caBytes))
	}
	if caInfo, err := os.Stat(caPath); err != nil || caInfo.Mode().Perm() != 0o600 {
		t.Fatalf("hub-nats-ca.pem 权限必须为 0600: info=%v err=%v", caInfo, err)
	}
	if worker1.Config.HubNATSCAFile != caPath {
		t.Fatalf("Node 首次入网应自动设置 HubNATSCAFile=%q，实际=%q", caPath, worker1.Config.HubNATSCAFile)
	}

	// 5. 等待自动 Beacon 到达 Hub：节点在线且处于 PENDING、能力矩阵带真实 Entries、GetTopology 含真实 Edges。
	waitUntil := func(desc string, fn func() bool) {
		t.Helper()
		dl := time.Now().Add(10 * time.Second)
		for time.Now().Before(dl) {
			if fn() {
				return
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("等待超时: %s", desc)
	}

	waitUntil("自动 Beacon 上报进 PENDING 且携带可用 Harness", func() bool {
		resp, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: joinedNodeID}))
		if err != nil {
			return false
		}
		n := resp.Msg.GetNode()
		return n.GetOnline() &&
			n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING &&
			len(n.GetBeacon().GetHarnesses()) > 0
	})

	waitUntil("ListCapabilityEvidence 返回真实节点探测证据且 Entries 非空", func() bool {
		evResp, err := diagCli.ListCapabilityEvidence(ctx, connect.NewRequest(&nervv1.ListCapabilityEvidenceRequest{NodeId: joinedNodeID}))
		if err != nil || len(evResp.Msg.GetItems()) == 0 {
			return false
		}
		for _, it := range evResp.Msg.GetItems() {
			if it.GetNodeId() == joinedNodeID && len(it.GetEvidence().GetEntries()) > 0 {
				return true
			}
		}
		return false
	})

	topoResp, err := meshCli.GetTopology(ctx, connect.NewRequest(&nervv1.GetTopologyRequest{}))
	if err != nil {
		t.Fatalf("GetTopology 失败: %v", err)
	}
	foundEdge := false
	for _, e := range topoResp.Msg.GetEdges() {
		if e.GetFromNodeId() == "hub-epic2-main" && e.GetToNodeId() == joinedNodeID && e.GetDirect() && e.GetLatencyMs() >= 1 {
			foundEdge = true
			break
		}
	}
	if !foundEdge {
		t.Fatalf("GetTopology 缺少 Hub -> %s 真实拓扑边，实际 edges=%+v", joinedNodeID, topoResp.Msg.GetEdges())
	}

	// 6. approve 生成主权签字卡并经 TCB 签字激活为 ACTIVE，验证后续周期 Beacon 绝不覆写 ACTIVE 状态。
	updResp, err := meshCli.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       mkKey(authorityID+"/node/"+joinedNodeID, "op-approve-epic2"),
		NodeId:      joinedNodeID,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), authorityID, subjectID, ownerID))
	if err != nil || updResp.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(PENDING->ACTIVE) 必须返回 pending_card_id，实际 resp=%+v err=%v", updResp, err)
	}
	if _, err := tcbInbox.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            mkKey(authorityID+"/card/"+updResp.Msg.GetPendingCardId(), "op-decide-approve"),
		CardId:           updResp.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), authorityID, subjectID, ownerID)); err != nil {
		t.Fatalf("签字批准节点失败: %v", err)
	}

	// 等待数个 Beacon 周期确认 ACTIVE 与 NodeStateEpoch=2 不被心跳覆写。
	time.Sleep(150 * time.Millisecond)
	nodeAfterApprove, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: joinedNodeID}))
	if err != nil {
		t.Fatalf("GetNode 失败: %v", err)
	}
	if nodeAfterApprove.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE ||
		nodeAfterApprove.Msg.GetNode().GetNodeStateEpoch() != 2 {
		t.Fatalf("周期 Beacon 绝不可覆写 ACTIVE@2 状态，实际 state=%v epoch=%d",
			nodeAfterApprove.Msg.GetNode().GetState(), nodeAfterApprove.Msg.GetNode().GetNodeStateEpoch())
	}

	// 7. 重启复连：关闭 worker1 后仅传 DataDir（零 --hub / --join-token / --hub-nats），从 node-join.json 自动恢复并复连 Hub。
	if err := worker1.Close(context.Background()); err != nil {
		t.Fatalf("关闭 worker1 失败: %v", err)
	}
	worker1Closed = true

	worker2, err := StartNode(ctx, CommonFlags{
		DataDir:        nodeDataDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		BeaconInterval: 40 * time.Millisecond,
		LocalTrustOnly: true,
	}, buildWorkerDrivers())
	if err != nil {
		t.Fatalf("Node 从 node-join.json 零参重启复连失败: %v", err)
	}
	defer worker2.Close(context.Background())

	if worker2.Config.NodeID != joinedNodeID || worker2.Config.AuthorityID != authorityID || worker2.Config.OwnerID != ownerID || worker2.Config.HubNATSCAFile != caPath {
		t.Fatalf("重启后未正确恢复节点身份与 TLS CA: node=%q auth=%q owner=%q ca=%q",
			worker2.Config.NodeID, worker2.Config.AuthorityID, worker2.Config.OwnerID, worker2.Config.HubNATSCAFile)
	}

	// 验证重启后自动 Beacon 刷新时间戳且仍保持 ACTIVE@2 与在线拓扑边。
	prevTS := nodeAfterApprove.Msg.GetNode().GetBeacon().GetReportedAt().AsTime()
	waitUntil("重启后 Node 经 node-join.json 复连并上报新 Beacon", func() bool {
		resp, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: joinedNodeID}))
		if err != nil {
			return false
		}
		n := resp.Msg.GetNode()
		return n.GetOnline() &&
			n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE &&
			n.GetNodeStateEpoch() == 2 &&
			n.GetBeacon().GetReportedAt().AsTime().After(prevTS)
	})

	// 8. 验证对已 ACTIVE 节点使用新令牌重新兑换绝不将其状态覆写回 PENDING。
	rejoinCreate, err := joinCli.CreateJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:           mkKey(authorityID+"/mesh/join-token", "op-jt-rejoin"),
		TtlSeconds:      600,
		SuggestedNodeId: joinedNodeID,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("签发重入令牌失败: %v", err)
	}
	rejoinEx, err := joinCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: rejoinCreate.Msg.GetJoinToken(),
		NodeId:    joinedNodeID,
	}))
	if err != nil {
		t.Fatalf("重入令牌兑换失败: %v", err)
	}
	if rejoinEx.Msg.GetNodeState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		t.Fatalf("已有 ACTIVE 节点重新兑换令牌不可覆盖为 PENDING，实际=%v", rejoinEx.Msg.GetNodeState())
	}

	// 9. 验证过期令牌兑换硬拒 AUTH_DENIED，且 ListJoinTokens(include_inactive=true) 呈报 EXPIRED。
	expCreate, err := joinCli.CreateJoinToken(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:      mkKey(authorityID+"/mesh/join-token", "op-jt-expire"),
		TtlSeconds: 1,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("签发短 TTL 令牌失败: %v", err)
	}
	time.Sleep(1100 * time.Millisecond)
	if _, err := joinCli.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: expCreate.Msg.GetJoinToken(),
		NodeId:    "node-expired-try",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("过期令牌兑换必须返回 PermissionDenied，实际: %v", err)
	}
	allToks, err := joinCli.ListJoinTokens(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{
		IncludeInactive: true,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("ListJoinTokens(include_inactive=true) 失败: %v", err)
	}
	foundExpired := false
	for _, rec := range allToks.Msg.GetTokens() {
		if rec.GetTokenId() == expCreate.Msg.GetTokenId() && rec.GetState() == nervv1alpha1.JoinTokenState_JOIN_TOKEN_STATE_EXPIRED {
			foundExpired = true
			break
		}
	}
	if !foundExpired {
		t.Fatalf("过期令牌未在 ListJoinTokens(include_inactive=true) 中标记为 EXPIRED")
	}
}

// TestProbeLocalHarnesses_DefaultEightDrivers 验证 8 大默认驱动实测探针可并发完成并返回非空能力条目。
func TestProbeLocalHarnesses_DefaultEightDrivers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	reg, err := BuildDefaultDriverRegistry(t.TempDir(), "owner_local", "node-probe-test")
	if err != nil {
		t.Fatalf("BuildDefaultDriverRegistry 失败: %v", err)
	}
	harnesses, evidences := probeLocalHarnesses(ctx, reg)
	if len(evidences) != 8 {
		t.Fatalf("期望 8 个驱动全部产出 CapabilityEvidence，实际=%d", len(evidences))
	}
	hasSDK := false
	for _, h := range harnesses {
		if h == "sdk" {
			hasSDK = true
			break
		}
	}
	if !hasSDK {
		t.Fatalf("内置 sdk 驱动应始终实测可用，实际 harnesses=%v", harnesses)
	}
	for _, ev := range evidences {
		if ev.GetBinary() == "" || len(ev.GetEntries()) == 0 {
			t.Fatalf("驱动 %q 能力证据缺少 binary 或 entries: %+v", ev.GetBinary(), ev)
		}
	}
}

// TestNodeJoinCredentials_PersistAndRestoreSocks5 验证 node-join.json 持久化并恢复 socks5_proxy_url，
// 且显式 --socks5 参数优先级高于凭据文件默认值。
func TestNodeJoinCredentials_PersistAndRestoreSocks5(t *testing.T) {
	dir := t.TempDir()
	msg := &nervv1alpha1.ExchangeJoinTokenResponse{
		AuthorityId: "hub-socks",
		OwnerId:     "owner_alice",
		NodeId:      "l20x-2",
		HubNatsUrl:  "nats-leaf://100.124.105.75:7422",
		HubJsDomain: "hub_hub-socks",
		NatsUser:    "nerv_sequencer",
		NatsPass:    "secret",
	}
	creds, err := persistNodeJoinCredentials(dir, "http://100.124.105.75:7420", "127.0.0.1:1055", msg)
	if err != nil {
		t.Fatalf("persistNodeJoinCredentials 失败: %v", err)
	}
	if creds.Socks5ProxyURL != "127.0.0.1:1055" {
		t.Fatalf("期望持久化 socks5=127.0.0.1:1055，实际=%q", creds.Socks5ProxyURL)
	}

	cfg := CommonFlags{DataDir: dir}
	if err := loadOrExchangeNodeJoinCreds(context.Background(), &cfg); err != nil {
		t.Fatalf("无参恢复凭据失败: %v", err)
	}
	if cfg.Socks5ProxyURL != "127.0.0.1:1055" {
		t.Fatalf("重启恢复应继承 socks5_proxy_url=127.0.0.1:1055，实际=%q", cfg.Socks5ProxyURL)
	}

	override := CommonFlags{DataDir: dir, Socks5ProxyURL: "127.0.0.1:17846"}
	if err := loadOrExchangeNodeJoinCreds(context.Background(), &override); err != nil {
		t.Fatalf("显式覆盖恢复凭据失败: %v", err)
	}
	if override.Socks5ProxyURL != "127.0.0.1:17846" {
		t.Fatalf("显式 --socks5 应优先于凭据文件，实际=%q", override.Socks5ProxyURL)
	}
}
