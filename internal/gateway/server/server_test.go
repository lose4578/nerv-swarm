package server_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/mockserver"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func opKey(issuer, subject, scope, id string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      issuer,
		SubjectId:   subject,
		TargetScope: scope,
		OpId:        id,
	}
}

func startH2CTestServer(t *testing.T, srv *server.Server) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听测试端口失败: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, ln)
	}()
	return "http://" + ln.Addr().String(), func() {
		cancel()
		<-done
	}
}

func TestGatewayAllServicesOverH2CAndConnect(t *testing.T) {
	srv, backend, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-alpha",
		AuthorityName:  "Alpha Hub",
		LocalTrustOnly: true,
	})
	baseURL, cleanup := startH2CTestServer(t, srv)
	defer cleanup()

	// 验证单端口同时支持 h2c gRPC 与 Connect HTTP/JSON。
	h2cTransport := &http.Transport{
		Protocols: func() *http.Protocols {
			var p http.Protocols
			p.SetUnencryptedHTTP2(true)
			return &p
		}(),
	}
	grpcHTTP := &http.Client{Transport: h2cTransport}
	stdHTTP := &http.Client{}

	meshClient := nervv1connect.NewMeshServiceClient(grpcHTTP, baseURL, connect.WithGRPC())
	swarmClient := nervv1connect.NewSwarmServiceClient(stdHTTP, baseURL)
	collabClient := nervv1connect.NewCollabServiceClient(stdHTTP, baseURL)
	inboxClient := nervv1connect.NewInboxServiceClient(stdHTTP, baseURL)
	streamClient := nervv1connect.NewStreamServiceClient(grpcHTTP, baseURL, connect.WithGRPC())
	diagClient := nervv1connect.NewDiagnosticServiceClient(stdHTTP, baseURL)
	fedClient := nervv1connect.NewFederationServiceClient(stdHTTP, baseURL)
	prefClient := nervv1alpha1connect.NewPreferenceServiceClient(stdHTTP, baseURL)

	ctx := context.Background()

	// 1. MeshService (经 h2c 原生 gRPC 协议)
	beaconOp := opKey("hub-alpha", "owner_local", "mesh", "op-beacon-1")
	beaconResp, err := meshClient.ReportNodeBeacon(ctx, connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey: beaconOp,
		Beacon: &nervv1.NodeBeacon{
			NodeId:   "node-1",
			Hostname: "linux01",
		},
	}))
	if err != nil {
		t.Fatalf("MeshService.ReportNodeBeacon (h2c gRPC) 失败: %v", err)
	}
	if beaconResp.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING {
		t.Fatalf("新节点初始态应为 PENDING，实际: %v", beaconResp.Msg.GetNode().GetState())
	}

	nodesResp, err := meshClient.ListNodes(ctx, connect.NewRequest(&nervv1.ListNodesRequest{}))
	if err != nil || len(nodesResp.Msg.GetNodes()) != 1 {
		t.Fatalf("MeshService.ListNodes 失败或数量异常: len=%d err=%v", len(nodesResp.Msg.GetNodes()), err)
	}

	// 2. SwarmService
	projResp, err := swarmClient.CreateProject(ctx, connect.NewRequest(&nervv1.CreateProjectRequest{
		OpKey: opKey("hub-alpha", "owner_local", "proj", "op-proj-1"),
		Name:  "nerv",
	}))
	if err != nil {
		t.Fatalf("SwarmService.CreateProject 失败: %v", err)
	}
	swResp, err := swarmClient.StartSwarm(ctx, connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             opKey("hub-alpha", "owner_local", "swarm", "op-sw-1"),
		ProjectId:         projResp.Msg.GetProject().GetProjectId(),
		InitialBriefTitle: "Wave 1",
	}))
	if err != nil {
		t.Fatalf("SwarmService.StartSwarm 失败: %v", err)
	}
	swID := swResp.Msg.GetSwarm().GetSwarmId()

	ovResp, err := swarmClient.GetMeshOverview(ctx, connect.NewRequest(&nervv1.GetMeshOverviewRequest{}))
	if err != nil || !ovResp.Msg.GetLocalTrustOnly() || len(ovResp.Msg.GetSwarms()) != 1 {
		t.Fatalf("GetMeshOverview 异常: resp=%+v err=%v", ovResp, err)
	}

	// 3. CollabService（含非法 #seq 与 Wave 1 moderated 硬拒绝检查）
	scopeRef := "board://hub-alpha/" + swID + "/1"
	postResp, err := collabClient.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    opKey("hub-alpha", "owner_local", "hub-alpha/swarm/"+swID, "op-post-1"),
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "你好 nerv",
	}))
	if err != nil || postResp.Msg.GetMessage().GetRef().GetSeq() != 1 {
		t.Fatalf("CollabService.PostMessage 失败: %v", err)
	}

	// 校验非法 #seq URI 被网关硬拒绝
	_, err = collabClient.ResolveRef(ctx, connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: scopeRef + "#1",
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("非法 #seq URI 必须返回 InvalidArgument，实际: %v", err)
	}

	// 校验 Wave 1 moderated 模式被硬拒绝（UNSUPPORTED_FEATURE）
	_, err = collabClient.CreateRoom(ctx, connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: opKey("hub-alpha", "owner_local", "room", "op-room-mod"),
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_MODERATED,
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeUnimplemented {
		t.Fatalf("moderated 模式必须返回 Unimplemented，实际: %v", err)
	}

	// 4. InboxService + spi.KVStore MarkSeen
	prepResp, err := inboxClient.PrepareSignRequest(ctx, connect.NewRequest(&nervv1.PrepareSignRequestRequest{
		OpKey:            opKey("hub-alpha", "owner_local", "inbox", "op-prep-1"),
		ActionType:       "approve_node",
		TypedParamsBytes: []byte(`{"node_id":"node-1"}`),
	}))
	if err != nil || prepResp.Msg.GetShortCode() == "" || prepResp.Msg.GetAuthorityName() != "Alpha Hub" {
		t.Fatalf("PrepareSignRequest 异常: resp=%+v err=%v", prepResp, err)
	}

	itemID := "item_" + prepResp.Msg.GetCardId()
	markOp := opKey("hub-alpha", "owner_local", "inbox/seen/web-1", "op-seen-1")
	markResp, err := inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId:         "web-1",
		ItemId:           itemID,
		Seen:             true,
		OpKey:            markOp,
		RequiredFeatures: []string{"event_ref_barriers"},
	}))
	if err != nil || !markResp.Msg.GetSeen() || markResp.Msg.GetKvRevision() == 0 || markResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("MarkSeen 经 spi.KVStore 失败: resp=%+v err=%v", markResp, err)
	}

	inboxResp, err := inboxClient.ListInbox(ctx, connect.NewRequest(&nervv1.ListInboxRequest{ClientId: "web-1"}))
	if err != nil || len(inboxResp.Msg.GetItems()) != 1 || !inboxResp.Msg.GetItems()[0].GetSeen() {
		t.Fatalf("ListInbox 未正确合并 spi.KVStore 已读态: %+v err=%v", inboxResp, err)
	}

	// 5. StreamService（WatchMeshSummary 首帧屏障 + 实时推送 + 60s UpdateDraft）
	streamCtx, streamCancel := context.WithTimeout(ctx, 5*time.Second)
	defer streamCancel()
	st, err := streamClient.WatchMeshSummary(streamCtx, connect.NewRequest(&nervv1.WatchMeshSummaryRequest{ClientId: "web-1"}))
	if err != nil {
		t.Fatalf("WatchMeshSummary 建流失败: %v", err)
	}
	if !st.Receive() {
		t.Fatalf("WatchMeshSummary 未收到首帧 initial_barriers: %v", st.Err())
	}
	if st.Msg().GetInitialBarriers() == nil {
		t.Fatalf("WatchMeshSummary 首帧必须为 initial_barriers，实际: %+v", st.Msg())
	}
	srv.StreamHub().PublishSummary(&nervv1.MeshSummaryEvent{
		SwarmId:     swID,
		StatusBadge: "green",
		EmittedAt:   timestamppb.Now(),
	})
	gotLiveSwarm := false
	for i := 0; i < 4; i++ {
		if !st.Receive() {
			break
		}
		if st.Msg().GetSummary().GetSwarmId() == swID {
			gotLiveSwarm = true
			break
		}
	}
	if !gotLiveSwarm {
		t.Fatalf("WatchMeshSummary 未收到实时推送事件: %v", st.Err())
	}
	_ = st.Close()

	draftResp, err := streamClient.UpdateDraft(ctx, connect.NewRequest(&nervv1.UpdateDraftRequest{
		ClientId:       "cli-1",
		TargetScopeRef: scopeRef,
		Active:         true,
	}))
	if err != nil || !draftResp.Msg.GetState().GetActive() || draftResp.Msg.GetState().GetHardCapRemainingMs() == 0 {
		t.Fatalf("UpdateDraft 异常: %+v err=%v", draftResp, err)
	}

	// 6. DiagnosticService（LookupOperation 同范围鉴权 + ExplainAgent + GetCapabilities）
	lookupResp, err := diagClient.LookupOperation(ctx, connect.NewRequest(&nervv1.LookupOperationRequest{Key: beaconOp}))
	if err != nil || lookupResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("同主体 LookupOperation 应成功，实际: %+v err=%v", lookupResp, err)
	}

	// 跨主体查账必须被 Same-Scope Authz 拦截返回 PermissionDenied
	crossReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: beaconOp})
	crossReq.Header().Set(gateway.HeaderPrincipalIssuer, "hub-beta")
	crossReq.Header().Set(gateway.HeaderPrincipalSubject, "attacker")
	crossReq.Header().Set(gateway.HeaderPrincipalOwner, "owner_bob")
	_, err = diagClient.LookupOperation(ctx, crossReq)
	if err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨主体 LookupOperation 必须返回 PermissionDenied，实际: %v", err)
	}

	backend.SeedAgent(&nervv1.Agent{
		AgentId:      "agent-1",
		SwarmId:      swID,
		Role:         "worker",
		RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
	}, nil)
	expResp, err := diagClient.ExplainAgent(ctx, connect.NewRequest(&nervv1.ExplainAgentRequest{AgentId: "agent-1"}))
	if err != nil || expResp.Msg.GetExplanation().GetAgentId() != "agent-1" {
		t.Fatalf("ExplainAgent 失败: %v", err)
	}

	capResp, err := diagClient.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if err != nil || len(capResp.Msg.GetServices()) < 7 {
		t.Fatalf("GetCapabilities 返回异常: %+v err=%v", capResp, err)
	}

	// 7. FederationService（Propose / SignProposal / GrantDelegation / RevokePeer）
	propResp, err := fedClient.Propose(ctx, connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        opKey("hub-alpha", "owner_local", "fed", "op-prop-1"),
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF,
		ResourceKey:  swID,
		BaseRev:      1,
		TypedDelta:   []byte(`{"title":"Updated"}`),
	}))
	if err != nil || len(propResp.Msg.GetOpenedCardIds()) == 0 {
		t.Fatalf("FederationService.Propose 失败: %v", err)
	}
	signResp, err := fedClient.SignProposal(ctx, connect.NewRequest(&nervv1.SignProposalRequest{
		OpKey:    opKey("hub-alpha", "owner_local", "fed", "op-sign-1"),
		ChangeId: propResp.Msg.GetProposal().GetChangeId(),
		CardId:   propResp.Msg.GetOpenedCardIds()[0],
	}))
	if err != nil || signResp.Msg.GetProposal().GetState() != nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		t.Fatalf("FederationService.SignProposal 失败: %+v err=%v", signResp, err)
	}

	// 拒绝 delegable=true 的委托
	_, err = fedClient.GrantDelegation(ctx, connect.NewRequest(&nervv1.GrantDelegationRequest{
		OpKey: opKey("hub-alpha", "owner_local", "fed", "op-del-bad"),
		Delegation: &nervv1.Delegation{
			OwnerId:   "owner_local",
			Delegable: true,
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("delegable=true 必须被硬拒绝，实际: %v", err)
	}

	revResp, err := fedClient.RevokePeer(ctx, connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:       opKey("hub-alpha", "owner_local", "fed", "op-rev-1"),
		PeerOwnerId: "owner_bob",
	}))
	if err != nil || !revResp.Msg.GetStatus().GetAccessClosed() {
		t.Fatalf("RevokePeer 失败: %+v err=%v", revResp, err)
	}

	// 8. Wave 2 PreferenceService（经 spi.KVStore CAS）+ TCB 路由禁读红线
	put1, err := prefClient.PutUserPreferenceDoc(ctx, connect.NewRequest(&nervv1alpha1.PutUserPreferenceDocRequest{
		Namespace:          "layout",
		ExpectedKvRevision: 0,
		ContentType:        "application/json",
		Payload:            []byte(`{"theme":"dark"}`),
	}))
	if err != nil || put1.Msg.GetDoc().GetKvRevision() == 0 {
		t.Fatalf("PreferenceService 新建失败: %v", err)
	}
	// 用过时版本号更新必须报 CAS 冲突
	_, err = prefClient.PutUserPreferenceDoc(ctx, connect.NewRequest(&nervv1alpha1.PutUserPreferenceDocRequest{
		Namespace:          "layout",
		ExpectedKvRevision: 999,
		ContentType:        "application/json",
		Payload:            []byte(`{"theme":"light"}`),
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("PreferenceService CAS 冲突必须返回 FailedPrecondition，实际: %v", err)
	}
	// 来自 /tcb/confirm 路由读取偏好文档必须被硬拒绝
	tcbPrefReq := connect.NewRequest(&nervv1alpha1.GetUserPreferenceDocRequest{Namespace: "layout"})
	tcbPrefReq.Header().Set(gateway.HeaderRoute, "/tcb/confirm")
	_, err = prefClient.GetUserPreferenceDoc(ctx, tcbPrefReq)
	if err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("TCB 路由访问 PreferenceService 必须返回 PermissionDenied，实际: %v", err)
	}
}

func TestGatewayFA6UDSNativeReplyGate(t *testing.T) {
	srv, backend, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:         "hub-local",
		AllowUDSNativeReply: false, // 默认关闭
	})
	backend.SeedCard(&nervv1.PendingConfirmationCard{
		CardId: "card-perm-1",
		CardRev: 1,
		Kind:   nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		State:  nervv1.CardState_CARD_STATE_OPEN,
	}, []byte(`{"cmd":"rm -rf /tmp/x"}`))

	sockPath := filepath.Join(t.TempDir(), "nervd.sock")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.ListenAndServeUDS(ctx, sockPath)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// 等待 socket 就绪
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(sockPath); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	udsHTTP := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
		},
	}
	inboxClient := nervv1connect.NewInboxServiceClient(udsHTTP, "http://nervd.local")

	_, err := inboxClient.DecideCard(ctx, connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            opKey("hub-local", "owner_local", "inbox", "op-uds-deny"),
		CardId:           "card-perm-1",
		ExpectedCardRev:  1,
		DecisionOptionId: "allow_once",
	}))
	if err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("FA-6 默认禁止 UDS 应答原生权限弹窗，期望 PermissionDenied，实际: %v", err)
	}
}

func TestGatewayTCBStaticHostingAndStrictCSPAndRequiredFeatures(t *testing.T) {
	webDir := t.TempDir()
	tcbDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><title>Nerv Main</title><script src=\"/assets/app.js\"></script>"), 0o644); err != nil {
		t.Fatalf("写入主控制台静态页失败: %v", err)
	}
	// 即使普通 WebDistDir 里也放了 tcb/confirm/index.html，未配 TCBDistDir 时绝不可回落托管！
	_ = os.MkdirAll(filepath.Join(webDir, "tcb", "confirm"), 0o755)
	_ = os.WriteFile(filepath.Join(webDir, "tcb", "confirm", "index.html"), []byte("<!doctype html><title>POISONED</title>"), 0o644)

	if err := os.MkdirAll(filepath.Join(tcbDir, "confirm"), 0o755); err != nil {
		t.Fatalf("创建独立 TCB 静态目录失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tcbDir, "confirm", "index.html"), []byte("<!doctype html><title>Nerv TCB</title><script src=\"/tcb/assets/tcb.js\"></script>"), 0o644); err != nil {
		t.Fatalf("写入 TCB 静态页失败: %v", err)
	}

	// 0. NEW-P1-01 负测：未配置 TCBDistDir 或显式指向与 WebDistDir 相同路径/符号链接时必须 503 fail-closed
	srvNoTCB, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-local",
		LocalTrustOnly: true,
		WebDistDir:     webDir,
	})
	tsNoTCB := httptest.NewServer(srvNoTCB.Handler())
	defer tsNoTCB.Close()
	noTCBResp, err := http.Get(tsNoTCB.URL + "/tcb/confirm")
	if err != nil {
		t.Fatalf("请求未配 TCBDistDir 的 /tcb/confirm 失败: %v", err)
	}
	noTCBBody, _ := io.ReadAll(noTCBResp.Body)
	noTCBResp.Body.Close()
	if noTCBResp.StatusCode != http.StatusServiceUnavailable || noTCBResp.Header.Get("X-Nerv-TCB-Isolated") != "false" || strings.Contains(string(noTCBBody), "POISONED") {
		t.Fatalf("NEW-P1-01 违例：缺 TCBDistDir 时必须 503 fail-closed 绝不回落 WebDistDir，status=%d iso=%q body=%q",
			noTCBResp.StatusCode, noTCBResp.Header.Get("X-Nerv-TCB-Isolated"), string(noTCBBody))
	}

	// 同路径配置（TCBDistDir == WebDistDir）、符号链接别名以及父子重叠（WebDistDir/tcb）均必须 503 fail-closed！
	symDir := filepath.Join(t.TempDir(), "web-link")
	_ = os.Symlink(webDir, symDir)
	for _, badTCB := range []string{webDir, symDir, filepath.Join(webDir, "tcb")} {
		srvSame, _, _ := mockserver.NewServer(gateway.Config{
			AuthorityID:    "hub-local",
			LocalTrustOnly: true,
			WebDistDir:     webDir,
			TCBDistDir:     badTCB,
		})
		tsSame := httptest.NewServer(srvSame.Handler())
		sameResp, err := http.Get(tsSame.URL + "/tcb/confirm")
		tsSame.Close()
		if err != nil {
			t.Fatalf("请求同路径 TCBDistDir(%s) 失败: %v", badTCB, err)
		}
		sameBody, _ := io.ReadAll(sameResp.Body)
		sameResp.Body.Close()
		if sameResp.StatusCode != http.StatusServiceUnavailable || sameResp.Header.Get("X-Nerv-TCB-Isolated") != "false" || strings.Contains(string(sameBody), "POISONED") {
			t.Fatalf("NEW-P1-01 违例：TCBDistDir=%s 与 WebDistDir 同路径/重叠必须 503 且 isolated=false，实际 status=%d iso=%q body=%q",
				badTCB, sameResp.StatusCode, sameResp.Header.Get("X-Nerv-TCB-Isolated"), string(sameBody))
		}
	}

	srv, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-local",
		LocalTrustOnly: true,
		WebDistDir:     webDir,
		TCBDistDir:     tcbDir,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. 校验 /tcb/confirm 独立路由响应头严格安全约束且绝不回落至主控制台 app.js
	resp, err := http.Get(ts.URL + "/tcb/confirm")
	if err != nil {
		t.Fatalf("请求 /tcb/confirm 失败: %v", err)
	}
	defer resp.Body.Close()

	csp := resp.Header.Get("Content-Security-Policy")
	if csp != server.TCBStrictCSP {
		t.Fatalf("TCB 路由 CSP 不符合要求: got=%q want=%q", csp, server.TCBStrictCSP)
	}
	if strings.Contains(csp, "unsafe-inline") || strings.Contains(csp, "unsafe-eval") {
		t.Fatalf("TCB 路由严禁出现 unsafe-inline 或 unsafe-eval: %q", csp)
	}
	if resp.Header.Get("X-Frame-Options") != "DENY" {
		t.Fatalf("期望 X-Frame-Options=DENY，实际: %q", resp.Header.Get("X-Frame-Options"))
	}
	if resp.Header.Get("X-Nerv-Trust-Notice") != "LOCAL_TRUST_ONLY" {
		t.Fatalf("localhost/standalone 必须下发 LOCAL_TRUST_ONLY 头，实际: %q", resp.Header.Get("X-Nerv-Trust-Notice"))
	}
	var bodyBuf [512]byte
	n, _ := resp.Body.Read(bodyBuf[:])
	tcbBody := string(bodyBuf[:n])
	if !strings.Contains(tcbBody, "tcb.js") || strings.Contains(tcbBody, "app.js") {
		t.Fatalf("/tcb/confirm 必须精确托管隔离 TCB 页面而非主控制台: %q", tcbBody)
	}

	// 2. 校验未知 required_features 前向安全硬拒收
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	req.Header.Set(gateway.HeaderRequiredFeatures, "event_ref_barriers,future_quantum_sig_v9")
	fResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("发送 required_features 请求失败: %v", err)
	}
	defer fResp.Body.Close()
	if fResp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("未知必选特性必须返回 501 Not Implemented，实际: %d", fResp.StatusCode)
	}
}

func TestGatewayTailScopeAndRevokeInvalidationAndResolveRefRejectBareScope(t *testing.T) {
	srv, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:         "hub-alpha",
		AllowUDSNativeReply: true,
	})
	baseURL, cleanup := startH2CTestServer(t, srv)
	defer cleanup()

	h2cTransport := &http.Transport{
		Protocols: func() *http.Protocols {
			var p http.Protocols
			p.SetUnencryptedHTTP2(true)
			return &p
		}(),
	}
	client := &http.Client{Transport: h2cTransport}
	collabClient := nervv1connect.NewCollabServiceClient(client, baseURL, connect.WithGRPC())
	streamClient := nervv1connect.NewStreamServiceClient(client, baseURL, connect.WithGRPC())
	fedClient := nervv1connect.NewFederationServiceClient(client, baseURL, connect.WithGRPC())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// ResolveRef 严禁接受不含 /<seq> 的裸 scope_ref
	_, err := collabClient.ResolveRef(ctx, connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: "board://hub-alpha/sw-1/1",
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("ResolveRef 必须拒绝裸 scope_ref，实际: %v", err)
	}

	// TailScope 收首帧屏障 -> 实时消息 -> 撤权触发 MissedEvents 终结流
	scopeRef := "board://hub-alpha/sw-1/1"
	st, err := streamClient.TailScope(ctx, connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef:       scopeRef,
		MaxBufferItems: 8,
	}))
	if err != nil {
		t.Fatalf("TailScope 建流失败: %v", err)
	}
	if !st.Receive() || st.Msg().GetInitialBarriers() == nil {
		t.Fatalf("TailScope 首帧应为 initial_barriers: %v", st.Err())
	}

	_, err = collabClient.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    opKey("hub-alpha", "owner_local", "hub-alpha/swarm/sw-1", "op-tail-1"),
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "tail-msg-1",
	}))
	if err != nil {
		t.Fatalf("PostMessage 失败: %v", err)
	}
	if !st.Receive() || st.Msg().GetMessage().GetBody() != "tail-msg-1" {
		t.Fatalf("TailScope 未收到实时消息: %v", st.Err())
	}

	// 触发撤权应立即发出 MissedEvents(reason=peer_revoked) 并关闭流
	_, err = fedClient.RevokePeer(ctx, connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:       opKey("hub-alpha", "owner_local", "fed", "op-rev-tail"),
		PeerOwnerId: "owner_eve",
	}))
	if err != nil {
		t.Fatalf("RevokePeer 失败: %v", err)
	}
	if !st.Receive() || st.Msg().GetMissed() == nil || st.Msg().GetMissed().GetReason() != "peer_revoked" {
		t.Fatalf("撤权后 TailScope 必须收到 MissedEvents(peer_revoked)，实际: msg=%+v err=%v", st.Msg(), st.Err())
	}
	if st.Receive() {
		t.Fatal("MissedEvents 后流必须立即关闭")
	}
}

// TestGatewayTCBDualDirPhysicalIsolation 验证 NEW-P1-01：
// TCB 独立目录（TCBDistDir）托管 /tcb/confirm 与 /tcb/assets/*，篡改或删除普通 WebDistDir 对 TCB 零影响。
func TestGatewayTCBDualDirPhysicalIsolation(t *testing.T) {
	webDir := t.TempDir()
	tcbDir := t.TempDir()

	// 普通 WebDistDir 放置主控制台与恶意冒充脚本
	_ = os.MkdirAll(filepath.Join(webDir, "assets"), 0o755)
	_ = os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><script src=\"/assets/app.js\"></script>"), 0o644)
	_ = os.WriteFile(filepath.Join(webDir, "assets", "tcb.js"), []byte("console.log('POISONED_WEB_DIST');"), 0o644)

	// 独立 TCBDistDir 独占放置 /tcb/confirm 与 /tcb/assets/tcb.js
	_ = os.MkdirAll(filepath.Join(tcbDir, "confirm"), 0o755)
	_ = os.MkdirAll(filepath.Join(tcbDir, "assets"), 0o755)
	const cleanHTML = "<!doctype html><title>Nerv TCB Isolated</title><script type=\"module\" src=\"/tcb/assets/tcb.js\"></script>"
	const cleanJS = "export const TCB_CLEAN = 'TRUSTED_TCB_ONLY';"
	_ = os.WriteFile(filepath.Join(tcbDir, "confirm", "index.html"), []byte(cleanHTML), 0o644)
	_ = os.WriteFile(filepath.Join(tcbDir, "assets", "tcb.js"), []byte(cleanJS), 0o644)

	srv, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:    "hub-tcb-iso",
		LocalTrustOnly: false,
		WebDistDir:     webDir,
		TCBDistDir:     tcbDir,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 篡改并清空普通 WebDistDir 后再访问 TCB 路由与脚本
	_ = os.WriteFile(filepath.Join(webDir, "assets", "tcb.js"), []byte("EVIL_MUTATION"), 0o644)
	_ = os.Remove(filepath.Join(webDir, "index.html"))

	for _, tc := range []struct {
		path string
		want string
	}{
		{"/tcb/confirm", "TRUSTED_TCB_ONLY_NOT_FOUND_CHECK"},
		{"/tcb/assets/tcb.js", cleanJS},
	} {
		resp, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatalf("请求 %s 失败: %v", tc.path, err)
		}
		var buf [512]byte
		n, _ := resp.Body.Read(buf[:])
		resp.Body.Close()
		body := string(buf[:n])
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("期望 %s 返回 200，实际 %d", tc.path, resp.StatusCode)
		}
		if resp.Header.Get("Content-Security-Policy") != server.TCBStrictCSP {
			t.Fatalf("%s 缺少严格 TCB CSP: %q", tc.path, resp.Header.Get("Content-Security-Policy"))
		}
		if strings.Contains(body, "POISONED") || strings.Contains(body, "EVIL_MUTATION") {
			t.Fatalf("NEW-P1-01 违例：%s 受普通 WebDistDir 污染: %q", tc.path, body)
		}
		if tc.path == "/tcb/confirm" && body != cleanHTML {
			t.Fatalf("/tcb/confirm 内容不符: got=%q", body)
		}
		if tc.path == "/tcb/assets/tcb.js" && body != cleanJS {
			t.Fatalf("/tcb/assets/tcb.js 内容不符: got=%q", body)
		}
	}
}

// TestGatewayMarkSeenOpKeyIdempotencyAndUntrustedHeaderHardening 验证 P2-01 与 NEW-P0-02。
func TestGatewayMarkSeenOpKeyIdempotencyAndUntrustedHeaderHardening(t *testing.T) {
	srv, _, _ := mockserver.NewServer(gateway.Config{
		AuthorityID:          "hub-sec",
		LocalTrustOnly:       false,
		TrustIdentityHeaders: false,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	inboxClient := nervv1connect.NewInboxServiceClient(ts.Client(), ts.URL)
	ctx := context.Background()

	// P2-01：MarkSeen 同 OpKey+同载荷幂等，同 OpKey+异载荷返回 IDEMPOTENCY_CONFLICT
	markOp := opKey("hub-sec", "owner_alice", "inbox/seen/c1", "op-seen-idem-1")
	r1, err := inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId: "c1", ItemId: "item-1", Seen: true, OpKey: markOp,
	}))
	if err != nil || r1.Msg.GetKvRevision() == 0 {
		t.Fatalf("首次 MarkSeen 失败: %v", err)
	}
	r2, err := inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId: "c1", ItemId: "item-1", Seen: true, OpKey: markOp,
	}))
	if err != nil || r2.Msg.GetKvRevision() != r1.Msg.GetKvRevision() {
		t.Fatalf("同 OpKey 同参 MarkSeen 必须幂等返回原 rev=%d，实际 rev=%d err=%v", r1.Msg.GetKvRevision(), r2.Msg.GetKvRevision(), err)
	}
	_, err = inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId: "c1", ItemId: "item-1", Seen: false, OpKey: markOp,
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("同 OpKey 异参 MarkSeen 必须返回 AlreadyExists(IDEMPOTENCY_CONFLICT)，实际: %v", err)
	}
	// 无 OpKey 提交 MarkSeen 必须硬拒绝（P2-01）
	_, err = inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
		ClientId: "c1", ItemId: "item-1", Seen: true,
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("缺失 OpKey 的 MarkSeen 必须返回 InvalidArgument，实际: %v", err)
	}

	// P2-01：20 路并发同 OpKey 同参 MarkSeen 必须仅写 1 次并返回严格相同的单一 kv_revision！
	concOp := opKey("hub-sec", "owner_alice", "inbox/seen/c20", "op-seen-conc-20")
	const workers = 20
	revs := make([]uint64, workers)
	errs := make([]error, workers)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			resp, err := inboxClient.MarkSeen(ctx, connect.NewRequest(&nervv1.MarkSeenRequest{
				ClientId: "c20", ItemId: "item-20", Seen: true, OpKey: concOp,
			}))
			if err != nil {
				errs[idx] = err
				return
			}
			revs[idx] = resp.Msg.GetKvRevision()
		}(i)
	}
	close(startGate)
	wg.Wait()
	distinct := make(map[uint64]struct{})
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("P2-01 并发同键 MarkSeen[%d] 失败: %v", i, errs[i])
		}
		distinct[revs[i]] = struct{}{}
	}
	if len(distinct) != 1 || revs[0] == 0 {
		t.Fatalf("P2-01 违例：20 并发同键同参 MarkSeen 必须产生严格 1 个修订号，实际=%d revs=%v", len(distinct), revs)
	}

	// NEW-P0-02：非 LocalTrustOnly 且未开 TrustIdentityHeaders 时，伪造 X-Nerv-Owner 头必须被忽略（PreferenceService 拒缺 owner_id）
	prefClient := nervv1alpha1connect.NewPreferenceServiceClient(ts.Client(), ts.URL)
	spoofReq := connect.NewRequest(&nervv1alpha1.GetUserPreferenceDocRequest{Namespace: "layout"})
	spoofReq.Header().Set(gateway.HeaderPrincipalOwner, "spoofed_owner_alice")
	spoofReq.Header().Set(gateway.HeaderPrincipalSubject, "spoofed_alice")
	_, err = prefClient.GetUserPreferenceDoc(ctx, spoofReq)
	if err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("非 LocalTrustOnly 网关绝不可信任未认证的伪造身份头，期望 PermissionDenied，实际: %v", err)
	}
}

// TestGatewayTCBRedirectWhitelistHostOriginAndAfterBarriers 验证 /tcb/confirm 307 重定向参数白名单、
// AllowedHosts + AllowedOrigins 双白名单独立校验以及 WatchMeshSummary(after_barriers) 滞后 MissedEvents。
func TestGatewayTCBRedirectWhitelistHostOriginAndAfterBarriers(t *testing.T) {
	backend := mockserver.NewBackend("hub-sec", "Security Hub")
	srv := server.New(gateway.Config{
		AuthorityID:          "hub-sec",
		AuthorityName:        "Security Hub",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		TCBOrigin:            "https://tcb.example.com",
		AllowedHosts:         []string{"console.example.com"},
		AllowedOrigins:       []string{"https://app.example.com"},
	}, server.Deps{
		Mesh:             backend,
		Swarm:            backend,
		Collab:           backend,
		Inbox:            backend,
		Diagnostic:       backend,
		Federation:       backend,
		DefaultPrincipal: &nervv1.Principal{Issuer: "hub-sec", SubjectId: "human:alice", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN},
	})

	// 1. /tcb/confirm 307 重定向严格白名单仅保留 card_id，严禁透传 short_code
	req := httptest.NewRequest(http.MethodGet, "http://console.example.com/tcb/confirm?card_id=demo&short_code=1234&extra=evil", nil)
	req.Host = "console.example.com"
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTemporaryRedirect || rec.Header().Get("Location") != "https://tcb.example.com/tcb/confirm?card_id=demo" {
		t.Fatalf("TCB 307 重定向不符预期: code=%d loc=%q", rec.Code, rec.Header().Get("Location"))
	}

	// 2. Host + Origin 双白名单独立校验
	badHostReq := httptest.NewRequest(http.MethodGet, "http://evil.example.com/healthz", nil)
	badHostReq.Host = "evil.example.com"
	badHostRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(badHostRec, badHostReq)
	if badHostRec.Code != http.StatusForbidden {
		t.Fatalf("非白名单 Host 必须返回 403，实际 %d", badHostRec.Code)
	}

	sameHostBadOriginReq := httptest.NewRequest(http.MethodGet, "http://console.example.com/healthz", nil)
	sameHostBadOriginReq.Host = "console.example.com"
	sameHostBadOriginReq.Header.Set("Origin", "https://console.example.com")
	sameHostBadOriginRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(sameHostBadOriginRec, sameHostBadOriginReq)
	if sameHostBadOriginRec.Code != http.StatusForbidden {
		t.Fatalf("不在显式 AllowedOrigins 内的 sameHost Origin 必须返回 403，实际 %d", sameHostBadOriginRec.Code)
	}

	okReq := httptest.NewRequest(http.MethodGet, "http://console.example.com/healthz", nil)
	okReq.Host = "console.example.com"
	okReq.Header.Set("Origin", "https://app.example.com")
	okRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK || okRec.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Fatalf("双白名单同时命中应放行 200，实际 code=%d acao=%q", okRec.Code, okRec.Header().Get("Access-Control-Allow-Origin"))
	}

	// 3. WatchMeshSummary(after_barriers) 落后于当前屏障时立即发射 MissedEvents
	srv2 := server.New(gateway.Config{
		AuthorityID:          "hub-sec",
		AuthorityName:        "Security Hub",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, server.Deps{
		Mesh:             backend,
		Swarm:            backend,
		Collab:           backend,
		Inbox:            backend,
		Diagnostic:       backend,
		Federation:       backend,
		DefaultPrincipal: &nervv1.Principal{Issuer: "hub-sec", SubjectId: "human:alice", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN},
	})
	sk := &nervv1.StreamKey{AuthorityId: "hub-sec", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-1", HomeEpoch: 1}
	srv2.StreamHub().PublishSummary(&nervv1.MeshSummaryEvent{
		SwarmId:     "sw-1",
		StatusBadge: "active",
		Barrier:     &nervv1.EventRef{StreamKey: sk, Seq: 17},
	})
	ts2 := httptest.NewServer(srv2.Handler())
	defer ts2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	streamCli := nervv1connect.NewStreamServiceClient(ts2.Client(), ts2.URL)
	stream, err := streamCli.WatchMeshSummary(ctx, connect.NewRequest(&nervv1.WatchMeshSummaryRequest{
		AfterBarriers: []*nervv1.EventRef{{StreamKey: sk, Seq: 12}},
	}))
	if err != nil {
		t.Fatalf("WatchMeshSummary 失败: %v", err)
	}
	defer stream.Close()
	if !stream.Receive() || stream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("首帧应为 InitialBarriers，实际 msg=%+v err=%v", stream.Msg(), stream.Err())
	}
	var missed *nervv1.MissedEvents
	for i := 0; i < 4; i++ {
		if !stream.Receive() {
			t.Fatalf("期望收到 MissedEvents，实际断流: %v", stream.Err())
		}
		if m := stream.Msg().GetMissed(); m != nil {
			missed = m
			break
		}
		if strings.HasPrefix(stream.Msg().GetSummary().GetStatusBadge(), "stop_state:SYNC_COMPLETE:") {
			continue
		}
		t.Fatalf("期望收到 SYNC_COMPLETE 或 MissedEvents，实际: %+v", stream.Msg())
	}
	if missed == nil || !strings.Contains(missed.GetReason(), "after_barriers") || len(missed.GetScopeBarriers()) == 0 || missed.GetScopeBarriers()[0].GetSeq() != 17 {
		t.Fatalf("MissedEvents 载荷不符，期望 scope_barriers[0].seq=17，实际: %+v", stream.Msg())
	}
}
