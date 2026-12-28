package app

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func loginHubCookieClient(t *testing.T, baseURL, token string) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("创建 CookieJar 失败: %v", err)
	}
	cli := &http.Client{Jar: jar, Transport: &http.Transport{}}
	body, _ := json.Marshal(map[string]any{"token": token})
	req, err := http.NewRequest(http.MethodPost, baseURL+"/auth/login", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("构造 /auth/login 请求失败: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("调用 /auth/login 失败: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/auth/login 应返回 200，实际 %d", resp.StatusCode)
	}
	return cli
}

func fetchAuthMeJSON(t *testing.T, cli *http.Client, baseURL string) map[string]any {
	t.Helper()
	resp, err := cli.Get(baseURL + "/auth/me")
	if err != nil {
		t.Fatalf("调用 /auth/me 失败: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/auth/me 应返回 200，实际 %d", resp.StatusCode)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("解析 /auth/me JSON 失败: %v", err)
	}
	return out
}

func makeConsoleApprovalOpKey(issuer, subject, scope, opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      issuer,
		SubjectId:   subject,
		TargetScope: scope,
		OpId:        opID,
	}
}

func seedTestCard(t *testing.T, hub *HubInstance, card *nervv1.PendingConfirmationCard, targetNode string) {
	t.Helper()
	rec := &storedCardRecord{
		Card:       card,
		TargetNode: targetNode,
	}
	raw, err := encodeCardRecord(rec)
	if err != nil {
		t.Fatalf("编码测试卡失败: %v", err)
	}
	if _, err := hub.backend.kvStore().Create(context.Background(), kvBucketCards, card.GetCardId(), raw); err != nil {
		t.Fatalf("写入测试卡失败: %v", err)
	}
	hub.backend.appendKVIndex(context.Background(), kvBucketCards, card.GetCardId())
}

// TestConsoleDirectApprovalDefaultAndSecurityGuards 端到端验证主控台直批默认开启、全卡片类型批复闭环、
// 全部安全负测（匿名/Agent/跨Owner/UDS/LOCAL_ONLY/ACCEPT_FEDERATION/tcbMux 隔离/S-05 保留）以及严格模式开关。
func TestConsoleDirectApprovalDefaultAndSecurityGuards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	udsDir, err := os.MkdirTemp("/tmp", "nerv-ca-")
	if err != nil {
		t.Fatalf("创建 UDS 临时目录失败: %v", err)
	}
	defer os.RemoveAll(udsDir)
	udsPath := filepath.Join(udsDir, "hub.sock")

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		TCBOrigin:            "https://tcb.nerv.local",
		UDSPath:              udsPath,
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-direct",
		AuthorityName:        "Direct Approval Hub",
		NodeID:               "hub-node",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
		// 默认 RequireTCBApproval == false
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	aliceHTTP := loginHubCookieClient(t, hub.ListenURL, hub.BootstrapToken)
	anonHTTP := &http.Client{Transport: &http.Transport{}}

	// 1. /auth/me 返回 require_tcb_approval=false，GetCapabilities 含 console_direct_approval
	meJSON := fetchAuthMeJSON(t, aliceHTTP, hub.ListenURL)
	if v, ok := meJSON["require_tcb_approval"].(bool); !ok || v {
		t.Fatalf("默认 /auth/me 应返回 require_tcb_approval=false，实际: %+v", meJSON)
	}

	diagCli := nervv1connect.NewDiagnosticServiceClient(aliceHTTP, hub.ListenURL)
	caps, err := diagCli.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if err != nil {
		t.Fatalf("GetCapabilities 失败: %v", err)
	}
	if !slices.Contains(caps.Msg.GetSupportedFeatures(), gateway.FeatureConsoleDirectApproval) {
		t.Fatalf("默认关闭二次认证时 GetCapabilities 必须包含 %q，实际: %v",
			gateway.FeatureConsoleDirectApproval, caps.Msg.GetSupportedFeatures())
	}
	if !slices.Contains(caps.Msg.GetServices(), nervv1alpha1connect.ConsoleApprovalServiceName) {
		t.Fatalf("GetCapabilities.Services 缺少 ConsoleApprovalService: %v", caps.Msg.GetServices())
	}

	meshCli := nervv1connect.NewMeshServiceClient(aliceHTTP, hub.ListenURL)
	fedCli := nervv1connect.NewFederationServiceClient(aliceHTTP, hub.ListenURL)
	inboxCli := nervv1connect.NewInboxServiceClient(aliceHTTP, hub.ListenURL)
	approvalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(aliceHTTP, hub.ListenURL)

	// 2. 节点批准卡（含浏览器 Origin / Sec-Fetch-Site 头 + expected_card_rev=0 + 幂等重放）
	if _, err := meshCli.ReportNodeBeacon(ctx, connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey: makeConsoleApprovalOpKey("hub-direct", "owner_alice", "hub-direct/node/gpu-1", "op-beacon-1"),
		Beacon: &nervv1.NodeBeacon{
			NodeId:    "gpu-1",
			Harnesses: []string{"codex"},
		},
	})); err != nil {
		t.Fatalf("上报节点信标失败: %v", err)
	}
	updNode, err := meshCli.UpdateNodeState(ctx, connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       makeConsoleApprovalOpKey("hub-direct", "owner_alice", "hub-direct/node/gpu-1", "op-upd-node-1"),
		NodeId:      "gpu-1",
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}))
	if err != nil || updNode.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(ACTIVE) 应返回待批卡，实际 resp=%+v err=%v", updNode, err)
	}
	nodeCardID := updNode.Msg.GetPendingCardId()

	// 2a. S-05 守卫仍然完好：浏览器来源直调 v1 DecideCard 必须被阻断
	v1BrowserReq := connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", nodeCardID, "op-v1-s05"),
		CardId:           nodeCardID,
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	})
	v1BrowserReq.Header().Set("Origin", hub.ListenURL)
	v1BrowserReq.Header().Set("Sec-Fetch-Site", "same-origin")
	if _, err := inboxCli.DecideCard(ctx, v1BrowserReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("S-05 回归：浏览器来源调 v1 DecideCard 必须仍返回 PermissionDenied，实际: %v", err)
	}

	// 2b. 浏览器来源经 v1alpha1 ConsoleApprovalService.SubmitCardDecision 直批成功
	nodeApproveOp := makeConsoleApprovalOpKey("hub-direct", "owner_alice", nodeCardID, "op-direct-node-1")
	nodeReq := connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            nodeApproveOp,
		CardId:           nodeCardID,
		ExpectedCardRev:  0, // 验证 0 表示按当前 OPEN 版本校验
		DecisionOptionId: "approve",
	})
	nodeReq.Header().Set("Origin", hub.ListenURL)
	nodeReq.Header().Set("Sec-Fetch-Site", "same-origin")
	nodeRes, err := approvalCli.SubmitCardDecision(ctx, nodeReq)
	if err != nil {
		t.Fatalf("主控台直批节点卡失败: %v", err)
	}
	if nodeRes.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("节点卡直批后应达 APPLIED，实际: %v", nodeRes.Msg.GetCardState())
	}
	// 同 OpKey 幂等重放也应成功返回一致终态
	replayRes, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            nodeApproveOp,
		CardId:           nodeCardID,
		ExpectedCardRev:  0,
		DecisionOptionId: "approve",
	}))
	if err != nil || replayRes.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("同 OpKey 幂等重放应成功返回 APPLIED，实际 resp=%+v err=%v", replayRes, err)
	}
	gotNode, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: "gpu-1"}))
	if err != nil || gotNode.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		t.Fatalf("节点批准直批后应切换至 ACTIVE，实际 resp=%+v err=%v", gotNode, err)
	}

	// 3. 多签提案卡直批闭环
	propRes, err := fedCli.Propose(ctx, connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        makeConsoleApprovalOpKey("hub-direct", "owner_alice", "gov/room-1", "op-prop-1"),
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY,
		ResourceKey:  "policy/default",
		BaseRev:      0,
		TypedDelta:   []byte(`{"new_required_signers":["owner_alice"]}`),
	}))
	if err != nil || propRes.Msg.GetMyCardId() == "" {
		t.Fatalf("创建提案失败: resp=%+v err=%v", propRes, err)
	}
	propApprove, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", propRes.Msg.GetMyCardId(), "op-direct-prop-1"),
		CardId:           propRes.Msg.GetMyCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}))
	if err != nil || propApprove.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("直批提案卡失败: resp=%+v err=%v", propApprove, err)
	}
	gotProp, err := fedCli.GetProposal(ctx, connect.NewRequest(&nervv1.GetProposalRequest{
		ChangeId: propRes.Msg.GetProposal().GetChangeId(),
	}))
	if err != nil || gotProp.Msg.GetProposal().GetState() != nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		t.Fatalf("直批单签提案后应达到 COMMITTED，实际 resp=%+v err=%v", gotProp, err)
	}

	// 4. 节点委托卡直批闭环
	delRes, err := fedCli.GrantDelegation(ctx, connect.NewRequest(&nervv1.GrantDelegationRequest{
		OpKey: makeConsoleApprovalOpKey("hub-direct", "owner_alice", "hub-direct/delegations", "op-del-1"),
		Delegation: &nervv1.Delegation{
			OwnerId:     "owner_alice",
			OriginNodes: []string{"gpu-1"},
			TargetNodes: []string{"gpu-1"},
			Delegable:   false,
		},
	}))
	if err != nil || delRes.Msg.GetPendingCardId() == "" {
		t.Fatalf("申请委托失败: resp=%+v err=%v", delRes, err)
	}
	delApprove, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", delRes.Msg.GetPendingCardId(), "op-direct-del-1"),
		CardId:           delRes.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}))
	if err != nil || delApprove.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("直批委托卡失败: resp=%+v err=%v", delApprove, err)
	}
	dels, err := fedCli.ListDelegations(ctx, connect.NewRequest(&nervv1.ListDelegationsRequest{}))
	if err != nil || len(dels.Msg.GetDelegations()) != 1 {
		t.Fatalf("直批委托后 ListDelegations 应生效 1 条，实际 resp=%+v err=%v", dels, err)
	}

	// 5. 原生权限卡（含持久授权 allow_always）直批闭环并核验 VerifiedPresence=SESSION_ONLY
	permCardID := "card-native-perm-1"
	seedTestCard(t, hub, &nervv1.PendingConfirmationCard{
		CardId:              permCardID,
		CardRev:             1,
		Kind:                nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		State:               nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:             "owner_alice",
		AuthorityId:         "hub-direct",
		ActionType:          "native_permission",
		ActionDigest:        []byte("0123456789abcdef0123456789abcdef"),
		RequiredPresence:    nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		PayloadDeliveryMode: nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_PERSONAL_HUB_TTL_RELAY,
		Options: []*nervv1.PermissionOption{
			{OptionId: "allow_once", Label: "仅允许本次", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
			{OptionId: "allow_always", Label: "始终允许", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE, RequiresSovereignSignoff: true},
			{OptionId: "deny", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
		},
		ExpiresAt: timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
		CreatedAt: timestamppb.Now(),
	}, "gpu-1")
	permRes, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", permCardID, "op-direct-perm-1"),
		CardId:           permCardID,
		ExpectedCardRev:  1,
		ActionDigest:     []byte("0123456789abcdef0123456789abcdef"),
		DecisionOptionId: "allow_always",
	}))
	if err != nil || permRes.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
		t.Fatalf("直批原生权限卡失败: resp=%+v err=%v", permRes, err)
	}
	storedPerm, _, err := hub.backend.loadCardRecord(ctx, permCardID)
	if err != nil || storedPerm.PendingDispatch == nil {
		t.Fatalf("原生权限卡直批后应落盘 PendingDispatch，实际 err=%v", err)
	}
	var dispEnv nervv1.CanonicalEnvelope
	var decidedEv nervv1.CardDecidedEvent
	if err := proto.Unmarshal(storedPerm.PendingDispatch.EnvBytes, &dispEnv); err != nil {
		t.Fatalf("反序列化 dispatchEnv 失败: %v", err)
	}
	if err := proto.Unmarshal(dispEnv.GetPayload(), &decidedEv); err != nil {
		t.Fatalf("反序列化 CardDecidedEvent 失败: %v", err)
	}
	if decidedEv.GetVerifiedPresence() != nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
		t.Fatalf("主控台直批必须标记 VerifiedPresence=SESSION_ONLY，实际: %v", decidedEv.GetVerifiedPresence())
	}

	// 6. 安全负测集：匿名 / Agent / 跨 Owner / UDS FA-6 / LOCAL_ONLY / ACCEPT_FEDERATION / tcbMux 隔离
	negCardID := "card-neg-guard-1"
	seedTestCard(t, hub, &nervv1.PendingConfirmationCard{
		CardId:           negCardID,
		CardRev:          1,
		Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:            nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:          "owner_alice",
		AuthorityId:      "hub-direct",
		ActionType:       "approve_node",
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		Options: []*nervv1.PermissionOption{
			{OptionId: "approve", Label: "同意"},
			{OptionId: "reject", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
		},
		ExpiresAt: timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
		CreatedAt: timestamppb.Now(),
	}, "")

	// 6a. 匿名未认证调用拒收
	anonApprovalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(anonHTTP, hub.ListenURL)
	if _, err := anonApprovalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "unauthenticated", negCardID, "op-anon-1"),
		CardId:           negCardID,
		DecisionOptionId: "approve",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("匿名调用 SubmitCardDecision 必须返回 PermissionDenied，实际: %v", err)
	}

	// 6b. Agent 主体令牌拒收
	agentSecret, _, err := hub.AuthStore.CreateToken(ctx, gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindAPI,
		Label:         "agent-test",
		Issuer:        "hub-direct",
		SubjectID:     "agent_1",
		OwnerID:       "owner_alice",
		PrincipalKind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
	})
	if err != nil {
		t.Fatalf("签发 Agent 令牌失败: %v", err)
	}
	agentReq := connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "agent_1", negCardID, "op-agent-1"),
		CardId:           negCardID,
		DecisionOptionId: "approve",
	})
	agentReq.Header().Set("Authorization", "Bearer "+agentSecret)
	if _, err := anonApprovalCli.SubmitCardDecision(ctx, agentReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Agent 主体调用 SubmitCardDecision 必须返回 PermissionDenied，实际: %v", err)
	}

	// 6c. 跨 Owner 人类主体拒收
	bobSecret, _, err := hub.AuthStore.CreateToken(ctx, gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindAPI,
		Label:         "bob-human",
		Issuer:        "hub-direct",
		SubjectID:     "human:bob",
		OwnerID:       "owner_bob",
		PrincipalKind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
	})
	if err != nil {
		t.Fatalf("签发 Bob 令牌失败: %v", err)
	}
	bobHTTP := loginHubCookieClient(t, hub.ListenURL, bobSecret)
	bobApprovalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(bobHTTP, hub.ListenURL)
	if _, err := bobApprovalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "human:bob", negCardID, "op-bob-1"),
		CardId:           negCardID,
		DecisionOptionId: "approve",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner 人类调用 SubmitCardDecision 必须返回 PermissionDenied，实际: %v", err)
	}

	// 6d. 本机 UDS（FA-6）禁止批准但放行拒绝
	udsDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(udsDeadline) {
		if _, sErr := os.Stat(udsPath); sErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	udsHTTP := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", udsPath)
			},
		},
	}
	udsApprovalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(udsHTTP, "http://unix")
	udsApproveReq := connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", negCardID, "op-uds-approve"),
		CardId:           negCardID,
		DecisionOptionId: "approve",
	})
	udsApproveReq.Header().Set("Authorization", "Bearer "+hub.BootstrapToken)
	if _, err := udsApprovalCli.SubmitCardDecision(ctx, udsApproveReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("FA-6：本机 UDS 批准应返 PermissionDenied，实际: %v", err)
	}
	udsRejectReq := connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", negCardID, "op-uds-reject"),
		CardId:           negCardID,
		DecisionOptionId: "reject",
	})
	udsRejectReq.Header().Set("Authorization", "Bearer "+hub.BootstrapToken)
	if _, err := udsApprovalCli.SubmitCardDecision(ctx, udsRejectReq); err != nil {
		t.Fatalf("FA-6：本机 UDS 明确拒绝应放行，实际: %v", err)
	}

	// 6e. LOCAL_ONLY 卡片禁止远程批准，仅允许拒绝
	localOnlyID := "card-local-only-1"
	seedTestCard(t, hub, &nervv1.PendingConfirmationCard{
		CardId:              localOnlyID,
		CardRev:             1,
		Kind:                nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		State:               nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:             "owner_alice",
		AuthorityId:         "hub-direct",
		ActionType:          "native_permission",
		PayloadDeliveryMode: nervv1.PayloadDeliveryMode_PAYLOAD_DELIVERY_MODE_LOCAL_ONLY,
		Options: []*nervv1.PermissionOption{
			{OptionId: "allow_once", Label: "仅允许本次", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
			{OptionId: "deny", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
		},
		ExpiresAt: timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
		CreatedAt: timestamppb.Now(),
	}, "")
	if _, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", localOnlyID, "op-lo-approve"),
		CardId:           localOnlyID,
		DecisionOptionId: "allow_once",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("LOCAL_ONLY 远程批准必须返回 PermissionDenied，实际: %v", err)
	}
	if _, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", localOnlyID, "op-lo-deny"),
		CardId:           localOnlyID,
		DecisionOptionId: "deny",
	})); err != nil {
		t.Fatalf("LOCAL_ONLY 远程拒绝应放行，实际: %v", err)
	}

	// 6f. ACCEPT_FEDERATION 跨组织联邦配对卡禁止主控台直批批准，仅允许拒绝
	fedCardID := "card-accept-fed-1"
	seedTestCard(t, hub, &nervv1.PendingConfirmationCard{
		CardId:         fedCardID,
		CardRev:        1,
		Kind:           nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:          nervv1.CardState_CARD_STATE_OPEN,
		SovereignClass: nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION,
		OwnerId:        "owner_alice",
		AuthorityId:    "hub-direct",
		ActionType:     "accept_federation",
		Options: []*nervv1.PermissionOption{
			{OptionId: "approve", Label: "同意联邦配对"},
			{OptionId: "reject", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
		},
		ExpiresAt: timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
		CreatedAt: timestamppb.Now(),
	}, "")
	if _, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", fedCardID, "op-fed-approve"),
		CardId:           fedCardID,
		DecisionOptionId: "approve",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("ACCEPT_FEDERATION 批准必须返回 PermissionDenied，实际: %v", err)
	}
	if _, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", fedCardID, "op-fed-reject"),
		CardId:           fedCardID,
		DecisionOptionId: "reject",
	})); err != nil {
		t.Fatalf("ACCEPT_FEDERATION 拒绝应放行，实际: %v", err)
	}

	// 6g. 独立 tcbMux 严禁暴露 ConsoleApprovalService
	tcbHTTP := loginHubCookieClient(t, hub.TCBListenURL, hub.BootstrapToken)
	tcbApprovalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(tcbHTTP, hub.TCBListenURL)
	if _, err := tcbApprovalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-direct", "owner_alice", fedCardID, "op-tcb-unexposed"),
		CardId:           fedCardID,
		DecisionOptionId: "reject",
	})); err == nil {
		t.Fatalf("tcbMux 严禁暴露 ConsoleApprovalService")
	}
}

// TestConsoleApprovalStrictTCBMode 验证 require_tcb_approval=true 时硬拒直批、不宣告特性位且 /auth/me 准确透出。
func TestConsoleApprovalStrictTCBMode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		TCBOrigin:            "https://tcb.nerv.local",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-strict",
		AuthorityName:        "Strict TCB Hub",
		NodeID:               "hub-node",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       false,
		RequireTCBApproval:   true,
		TrustIdentityHeaders: false,
	})
	if err != nil {
		t.Fatalf("启动严格模式 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	aliceHTTP := loginHubCookieClient(t, hub.ListenURL, hub.BootstrapToken)

	meJSON := fetchAuthMeJSON(t, aliceHTTP, hub.ListenURL)
	if v, ok := meJSON["require_tcb_approval"].(bool); !ok || !v {
		t.Fatalf("严格模式 /auth/me 应返回 require_tcb_approval=true，实际: %+v", meJSON)
	}

	diagCli := nervv1connect.NewDiagnosticServiceClient(aliceHTTP, hub.ListenURL)
	caps, err := diagCli.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if err != nil {
		t.Fatalf("GetCapabilities 失败: %v", err)
	}
	if slices.Contains(caps.Msg.GetSupportedFeatures(), gateway.FeatureConsoleDirectApproval) {
		t.Fatalf("require_tcb_approval=true 时严禁宣告 %q，实际: %v",
			gateway.FeatureConsoleDirectApproval, caps.Msg.GetSupportedFeatures())
	}

	cardID := "card-strict-1"
	seedTestCard(t, hub, &nervv1.PendingConfirmationCard{
		CardId:      cardID,
		CardRev:     1,
		Kind:        nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:       nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:     "owner_alice",
		AuthorityId: "hub-strict",
		ActionType:  "approve_node",
		ExpiresAt:   timestamppb.New(time.Now().UTC().Add(10 * time.Minute)),
		CreatedAt:   timestamppb.Now(),
	}, "")

	approvalCli := nervv1alpha1connect.NewConsoleApprovalServiceClient(aliceHTTP, hub.ListenURL)
	if _, err := approvalCli.SubmitCardDecision(ctx, connect.NewRequest(&nervv1alpha1.SubmitCardDecisionRequest{
		OpKey:            makeConsoleApprovalOpKey("hub-strict", "owner_alice", cardID, "op-strict-1"),
		CardId:           cardID,
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	})); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("require_tcb_approval=true 时 SubmitCardDecision 必须返回 PermissionDenied，实际: %v", err)
	}
}

// TestRequireTCBApprovalConfigPrecedence 验证 require_tcb_approval 的优先级：CLI > Env > TOML > 默认 false。
func TestRequireTCBApprovalConfigPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("NERV_CONFIG", "")
	t.Setenv("NERV_REQUIRE_TCB_APPROVAL", "")

	// 1. 默认 false
	cfgDef, err := parseRoleFlags(RoleHub, nil)
	if err != nil {
		t.Fatalf("解析默认配置失败: %v", err)
	}
	if cfgDef.RequireTCBApproval {
		t.Fatalf("默认 RequireTCBApproval 必须为 false")
	}

	// 2. TOML 设为 true
	cfgDir := filepath.Join(home, ".config", "nerv")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tomlPath := filepath.Join(cfgDir, "hub.toml")
	if err := os.WriteFile(tomlPath, []byte("[security]\nrequire_tcb_approval = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgTOML, err := parseRoleFlags(RoleHub, nil)
	if err != nil || !cfgTOML.RequireTCBApproval {
		t.Fatalf("TOML require_tcb_approval=true 应生效，实际 cfg=%+v err=%v", cfgTOML, err)
	}

	// 3. Env=false 覆盖 TOML=true
	t.Setenv("NERV_REQUIRE_TCB_APPROVAL", "false")
	cfgEnv, err := parseRoleFlags(RoleHub, nil)
	if err != nil || cfgEnv.RequireTCBApproval {
		t.Fatalf("Env NERV_REQUIRE_TCB_APPROVAL=false 应覆盖 TOML=true，实际 cfg=%+v err=%v", cfgEnv, err)
	}

	// 4. CLI=true 覆盖 Env=false 与 TOML=true
	cfgCLI1, err := parseRoleFlags(RoleHub, []string{"--require-tcb-approval=true"})
	if err != nil || !cfgCLI1.RequireTCBApproval {
		t.Fatalf("CLI --require-tcb-approval=true 应覆盖 Env=false，实际 cfg=%+v err=%v", cfgCLI1, err)
	}

	// 5. CLI=false 覆盖 Env=true 与 TOML=true
	t.Setenv("NERV_REQUIRE_TCB_APPROVAL", "true")
	cfgCLI2, err := parseRoleFlags(RoleHub, []string{"--require-tcb-approval=false"})
	if err != nil || cfgCLI2.RequireTCBApproval {
		t.Fatalf("CLI --require-tcb-approval=false 应覆盖 Env=true，实际 cfg=%+v err=%v", cfgCLI2, err)
	}
}
