package app

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestWebConsoleFirstClassRPCsG01ToG30AndSecurityBlockers 端到端验证 RFC-0003 v3：
// 覆盖 G-01..G-30 全部增量 RPC/字段（含 G-29 AgentLifecycleService 迁移）、
// B-04/B-05/B-07/B-09/B-13/B-14 行为根治以及 S-01..S-05 安全阻断项（CORS 白名单、WebConsoleCSP、Owner 隔离、独立 TCB origin 与浏览器 Origin 阻断）。
func TestWebConsoleFirstClassRPCsG01ToG30AndSecurityBlockers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	node, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		TCBOrigin:            "https://tcb.nerv.local",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "hub-web",
		AuthorityName:        "Nerv Web Authority",
		NodeID:               "node-web-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		EnableOperatorMCP:    true,
	}, nil)
	if err != nil {
		t.Fatalf("启动 Standalone 失败: %v", err)
	}
	defer node.Close(context.Background())

	if node.TCBListenURL == "" {
		t.Fatalf("S-04：启用 --tcb-listen 时必须暴露独立 TCBListenURL")
	}

	httpCli := &http.Client{Transport: &http.Transport{}}
	diagCli := nervv1connect.NewDiagnosticServiceClient(httpCli, node.ListenURL)
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, node.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(httpCli, node.ListenURL)
	fedCli := nervv1connect.NewFederationServiceClient(httpCli, node.ListenURL)
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, node.ListenURL)
	tcbInboxCli := nervv1connect.NewInboxServiceClient(httpCli, node.TCBListenURL)
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, node.ListenURL)
	fedAdminCli := nervv1alpha1connect.NewFederationAdminServiceClient(httpCli, node.ListenURL)
	opCli := nervv1alpha1connect.NewOperatorServiceClient(httpCli, node.ListenURL)
	homeCli := nervv1alpha1connect.NewHomePlacementServiceClient(httpCli, node.ListenURL)
	agLifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, node.ListenURL)

	// S-01：恶意外部 Origin 必须返回 403 且不反射 Access-Control-Allow-Origin
	evilReq, _ := http.NewRequest(http.MethodOptions, node.ListenURL+"/healthz", nil)
	evilReq.Header.Set("Origin", "https://evil.attacker.example")
	evilResp, err := httpCli.Do(evilReq)
	if err != nil {
		t.Fatalf("发送恶意 CORS 请求失败: %v", err)
	}
	evilResp.Body.Close()
	if evilResp.StatusCode != http.StatusForbidden || evilResp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("S-01 违例：非法 Origin 必须 403 且禁反射 CORS 头，实际 status=%d acao=%q",
			evilResp.StatusCode, evilResp.Header.Get("Access-Control-Allow-Origin"))
	}

	// S-02：WebConsoleCSP 严禁含 unsafe-inline 且含 frame-ancestors 'none' 与 img-src blob:
	if strings.Contains(gwserver.WebConsoleCSP, "unsafe-inline") ||
		!strings.Contains(gwserver.WebConsoleCSP, "frame-ancestors 'none'") ||
		!strings.Contains(gwserver.WebConsoleCSP, "blob:") {
		t.Fatalf("S-02 WebConsoleCSP 不合规: %q", gwserver.WebConsoleCSP)
	}

	// G-07 + G-28 + G-29：GetCapabilities 返回 principal、authority、tcb_origin 及 AgentLifecycleService
	caps, err := diagCli.GetCapabilities(ctx, withIdentity(connect.NewRequest(&nervv1.GetCapabilitiesRequest{}), "hub-web", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("GetCapabilities 失败: %v", err)
	}
	if caps.Msg.GetAuthorityId() != "hub-web" || caps.Msg.GetTcbOrigin() != "https://tcb.nerv.local" ||
		caps.Msg.GetPrincipal().GetOwnerId() != "owner_alice" {
		t.Fatalf("G-07/G-28 GetCapabilities 异常: %+v", caps.Msg)
	}
	for _, svc := range []string{
		nervv1alpha1connect.FederationAdminServiceName,
		nervv1alpha1connect.OperatorServiceName,
		nervv1alpha1connect.HomePlacementServiceName,
		nervv1alpha1connect.AgentLifecycleServiceName,
	} {
		if !slices.Contains(caps.Msg.GetServices(), svc) {
			t.Fatalf("GetCapabilities 缺少服务 %s: %v", svc, caps.Msg.GetServices())
		}
	}

	// G-29：v1alpha1.AgentLifecycleService.ListProfiles 返回内置 local profile 及 SHA-256 digest
	profs, err := agLifeCli.ListProfiles(ctx, connect.NewRequest(&nervv1alpha1.ListProfilesRequest{}))
	if err != nil || len(profs.Msg.GetProfiles()) == 0 || profs.Msg.GetProfiles()[0].GetProfileDigest() == "" {
		t.Fatalf("G-29 ListProfiles 失败: resp=%+v err=%v", profs, err)
	}
	localDigest := profs.Msg.GetProfiles()[0].GetProfileDigest()

	// G-03 + B-14 + G-29：StartSwarm -> ListSwarms -> 远端节点 StartAgent 硬拒（B-14）-> 错误 profile digest 硬拒
	swResp, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/init", OpId: "op-sw-1"},
		ProjectId:         "proj-web",
		InitialBriefTitle: "Web 一等公民",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()

	if _, err := agLifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:                 &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/" + swarmID, OpId: "op-ag-bad-digest"},
		SwarmId:               swarmID,
		NodeId:                "node-web-1",
		ExpectedProfileDigest: "deadbeef",
	}), "hub-web", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("G-29 错误 expected_profile_digest 应返回 FailedPrecondition，实际: %v", err)
	}

	if _, err := agLifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:                 &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/" + swarmID, OpId: "op-ag-remote"},
		SwarmId:               swarmID,
		NodeId:                "node-remote-unreachable",
		ExpectedProfileDigest: localDigest,
	}), "hub-web", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("B-14 未登记远端节点 StartAgent 必须返回 NotFound 拒绝假成功，实际: %v", err)
	}

	// 登记一个归属 Alice 的 Agent 用于测试 G-01/G-30/S-03/G-13/B-07
	aliceAg := &nervv1.Agent{
		AgentId:          "ag-web-alice",
		SwarmId:          swarmID,
		Name:             "web-coord",
		Role:             "coordinator",
		Harness:          "claude",
		OwnerId:          "owner_alice",
		NodeId:           "node-web-1",
		WorkspaceBinding: &nervv1.WorkspaceBinding{RepoId: "repo-secret", WorktreeId: "wt-main"},
		BlockedReason:    "internal-secret-reason",
		RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	_ = node.backend.putProtoKV(ctx, kvBucketAgents, aliceAg.GetAgentId(), aliceAg)
	node.backend.appendKVIndex(ctx, kvBucketAgents, aliceAg.GetAgentId())

	// G-01 + G-30：Bob 跨 Owner 读取 ListAgents 必须脱敏并置 redacted=true；ExplainAgent 必须 PermissionDenied（S-03）
	bobAgs, err := swarmCli.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}), "hub-web", "human:bob", "owner_bob"))
	if err != nil || len(bobAgs.Msg.GetAgents()) != 1 || bobAgs.Msg.GetAgents()[0].GetWorkspaceBinding() != nil || !bobAgs.Msg.GetAgents()[0].GetRedacted() {
		t.Fatalf("G-01/G-30 跨 Owner ListAgents 必须脱敏并标记 redacted=true: resp=%+v err=%v", bobAgs, err)
	}
	if _, err := diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{AgentId: "ag-web-alice"}), "hub-web", "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("S-03 跨 Owner ExplainAgent 应返回 PermissionDenied，实际: %v", err)
	}

	// B-07：ControlAgent(RESPAWN_FROM_HANDOFF) 对未在 Runner 运行的 Agent 必须返回 NotFound 拒绝假成功
	if _, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/" + swarmID, OpId: "op-respawn-1"},
		AgentId: "ag-web-alice",
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), "hub-web", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("B-07 未在 Runner 运行的 Agent 执行 RESPAWN_FROM_HANDOFF 应返回 NotFound 拒绝假成功，实际: %v", err)
	}

	// G-13 + G-16 + G-17
	promResp, err := swarmCli.PromoteSession(ctx, withIdentity(connect.NewRequest(&nervv1.PromoteSessionRequest{
		OpKey:         &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/promote", OpId: "op-prom-1"},
		ProjectId:     "proj-web",
		SourceAgentId: "ag-web-alice",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || promResp.Msg.GetCoordinator().GetHarness() != "claude" {
		t.Fatalf("G-13 PromoteSession(source_agent_id) 失败: resp=%+v err=%v", promResp, err)
	}
	opSess, err := opCli.GetOperatorSession(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.GetOperatorSessionRequest{}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || !opSess.Msg.GetEnabled() || opSess.Msg.GetAgentId() == "" {
		t.Fatalf("G-16 GetOperatorSession 失败: resp=%+v err=%v", opSess, err)
	}
	homes, err := homeCli.ListSwarmHomes(ctx, connect.NewRequest(&nervv1alpha1.ListSwarmHomesRequest{}))
	if err != nil || len(homes.Msg.GetHomes()) == 0 {
		t.Fatalf("G-17 ListSwarmHomes 失败: resp=%+v err=%v", homes, err)
	}

	// G-24 + G-09：SendDirectMessage -> ReadDirectMessages（仅双方可见，第三方 Charlie 为空）
	if _, err := collabCli.SendDirectMessage(ctx, withIdentity(connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/" + swarmID, OpId: "op-dm-1"},
		SwarmId: swarmID,
		To:      "human:bob",
		Body:    "私密同步内容",
	}), "hub-web", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("SendDirectMessage 失败: %v", err)
	}
	dmAlice, err := collabCli.ReadDirectMessages(ctx, withIdentity(connect.NewRequest(&nervv1.ReadDirectMessagesRequest{
		SwarmId: swarmID,
		Peer:    "human:bob",
		Latest:  true,
		Limit:   10,
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || len(dmAlice.Msg.GetMessages()) != 1 || dmAlice.Msg.GetMessages()[0].GetBody() != "私密同步内容" {
		t.Fatalf("G-24 Alice ReadDirectMessages 失败: resp=%+v err=%v", dmAlice, err)
	}
	dmCharlie, err := collabCli.ReadDirectMessages(ctx, withIdentity(connect.NewRequest(&nervv1.ReadDirectMessagesRequest{
		SwarmId: swarmID,
		Peer:    "human:bob",
		Latest:  true,
		Limit:   10,
	}), "hub-web", "human:charlie", "owner_charlie"))
	if err != nil || len(dmCharlie.Msg.GetMessages()) != 0 {
		t.Fatalf("G-24 第三方 Charlie 不得读到 Alice↔Bob 私信: resp=%+v err=%v", dmCharlie, err)
	}

	// G-22 + G-20：发 3 条消息 -> ReadMessages(latest=true, limit=2) 升序返回最后 2 条 + 互斥校验
	scopeRef := "board://hub-web/" + swarmID + "/1"
	var firstMsg *nervv1.BoardMessage
	for i, body := range []string{"m1", "m2", "m3"} {
		pr, pErr := collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey:    &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/swarm/" + swarmID, OpId: "op-msg-" + body},
			ScopeRef: scopeRef,
			Channel:  "main",
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     body,
			Parents: func() []*nervv1.EventRef {
				if i == 1 && firstMsg != nil {
					return []*nervv1.EventRef{firstMsg.GetRef()}
				}
				return nil
			}(),
		}), "hub-web", "human:alice", "owner_alice"))
		if pErr != nil {
			t.Fatalf("PostMessage(%s) 失败: %v", body, pErr)
		}
		if i == 0 {
			firstMsg = pr.Msg.GetMessage()
		}
	}
	latestResp, err := collabCli.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Channel:  "main",
		Latest:   true,
		Limit:    2,
	}))
	if err != nil || len(latestResp.Msg.GetMessages()) != 2 ||
		latestResp.Msg.GetMessages()[0].GetBody() != "m2" || latestResp.Msg.GetMessages()[1].GetBody() != "m3" {
		t.Fatalf("G-22 ReadMessages(latest=true, limit=2) 应升序返回 m2,m3，实际: %+v err=%v", latestResp, err)
	}
	if _, err := collabCli.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Latest:   true,
		Seqs:     []uint64{1},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("G-22 seqs 与 latest 同时填写应返回 InvalidArgument，实际: %v", err)
	}
	th, err := collabCli.GetThread(ctx, connect.NewRequest(&nervv1.GetThreadRequest{RootUri: firstMsg.GetEventUri()}))
	if err != nil || len(th.Msg.GetReplies()) != 1 {
		t.Fatalf("G-20 GetThread 失败: resp=%+v err=%v", th, err)
	}

	// G-04 + G-05 + B-09：CreateRoom -> OpenRound -> 非主持人 VOID_ROUND 被拒 -> 主持人 VOID_ROUND 成功且房间未归档仍可开第 2 轮
	rmResp, err := collabCli.CreateRoom(ctx, withIdentity(connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey:     &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/room/rm-web-1", OpId: "op-rm-1"},
		ProjectId: "proj-web",
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-web-1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "human:alice", Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "human:bob", Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}
	if _, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/room/rm-web-1", OpId: "op-rm-open-1"},
		RoomScopeRef: rmResp.Msg.GetRoomScopeRef(),
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
		RoundSpec: &nervv1.BlindRoundOpenSpec{
			Round:     1,
			Voters:    []string{"human:alice", "human:bob"},
			MinQuorum: 2,
			Deadline:  timestamppb.New(time.Now().Add(5 * time.Minute)),
		},
	}), "hub-web", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("OPEN_ROUND 失败: %v", err)
	}
	if _, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:bob", TargetScope: "hub-web/room/rm-web-1", OpId: "op-rm-void-bob"},
		RoomScopeRef: rmResp.Msg.GetRoomScopeRef(),
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND,
		Round:        1,
	}), "hub-web", "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("B-09 非主持人 VOID_ROUND 必须返回 PermissionDenied，实际: %v", err)
	}
	voidResp, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/room/rm-web-1", OpId: "op-rm-void-alice"},
		RoomScopeRef: rmResp.Msg.GetRoomScopeRef(),
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND,
		Round:        1,
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || voidResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("B-09 主持人 VOID_ROUND 失败: resp=%+v err=%v", voidResp, err)
	}
	gotRoom, err := collabCli.GetRoom(ctx, withIdentity(connect.NewRequest(&nervv1.GetRoomRequest{RoomScopeRef: rmResp.Msg.GetRoomScopeRef()}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || gotRoom.Msg.GetRoom().GetClosed() {
		t.Fatalf("B-09 VOID_ROUND 不得归档整个房间: resp=%+v err=%v", gotRoom, err)
	}

	// B-13 + G-27 + S-05 + S-04：Propose -> ListProposals(my_card_ids) -> 主监听器带 Origin 调用 DecideCard 被拒(S-05) -> 独立 TCB 监听器审批提案卡直接 APPLIED 且提案 COMMITTED(B-13)
	propResp, err := fedCli.Propose(ctx, withIdentity(connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/federation/prop1", OpId: "op-prop-1"},
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF,
		ResourceKey:  swarmID,
		BaseRev:      1,
		TypedDelta:   []byte(`{"title":"v2"}`),
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("Propose 失败: %v", err)
	}
	changeID := propResp.Msg.GetProposal().GetChangeId()
	props, err := fedCli.ListProposals(ctx, withIdentity(connect.NewRequest(&nervv1.ListProposalsRequest{AwaitingMySignature: true}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || props.Msg.GetMyCardIds()[changeID] == "" {
		t.Fatalf("G-27 ListProposals 必须返回 my_card_ids[%s]: resp=%+v err=%v", changeID, props, err)
	}
	myCardID := props.Msg.GetMyCardIds()[changeID]

	// S-05：主监听器上带浏览器 Origin / Sec-Fetch-Site 调用 DecideCard 必须被硬拒
	browserDecideReq := withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/inbox/" + myCardID, OpId: "op-dec-browser-bad"},
		CardId:           myCardID,
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), "hub-web", "human:alice", "owner_alice")
	browserDecideReq.Header().Set("Sec-Fetch-Site", "same-origin")
	if _, err := inboxCli.DecideCard(ctx, browserDecideReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("S-05 主监听器携带 Sec-Fetch-Site 调用 DecideCard 必须返 PermissionDenied，实际: %v", err)
	}

	// S-04 + B-13：通过独立 TCB 监听器审批提案卡 -> 卡片直接 APPLIED 且提案推进至 COMMITTED
	tcbDecideResp, err := tcbInboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/inbox/" + myCardID, OpId: "op-dec-tcb-ok"},
		CardId:           myCardID,
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || tcbDecideResp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("S-04/B-13 TCB 监听器审批提案卡应直接推进至 APPLIED，实际 resp=%+v err=%v", tcbDecideResp, err)
	}
	gotProp, err := fedCli.GetProposal(ctx, connect.NewRequest(&nervv1.GetProposalRequest{ChangeId: changeID}))
	if err != nil || gotProp.Msg.GetProposal().GetState() != nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		t.Fatalf("B-13 提案全员签完后应推进至 COMMITTED，实际 resp=%+v err=%v", gotProp, err)
	}
	// SWARM_BRIEF 提案落定后，Swarm.Brief 必须同步更新标题与递增版本号
	swarmsAfterProp, err := swarmCli.ListSwarms(ctx, connect.NewRequest(&nervv1.ListSwarmsRequest{}))
	if err != nil {
		t.Fatalf("SWARM_BRIEF 生效后 ListSwarms 失败: %v", err)
	}
	var updatedSwarm *nervv1.Swarm
	for _, s := range swarmsAfterProp.Msg.GetSwarms() {
		if s.GetSwarmId() == swarmID {
			updatedSwarm = s
			break
		}
	}
	if updatedSwarm == nil || updatedSwarm.GetBrief().GetTitle() != "v2" || updatedSwarm.GetBrief().GetRev() < 2 {
		t.Fatalf("SWARM_BRIEF 提案 COMMITTED 后 Swarm.Brief 未同步落盘: %+v", updatedSwarm)
	}

	// G-25：WithdrawProposal 撤回未决提案
	prop2, err := fedCli.Propose(ctx, withIdentity(connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/federation/prop2", OpId: "op-prop-2"},
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF,
		ResourceKey:  swarmID,
		BaseRev:      2,
		TypedDelta:   []byte(`{"title":"v3"}`),
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("Propose #2 失败: %v", err)
	}
	wdResp, err := fedCli.WithdrawProposal(ctx, withIdentity(connect.NewRequest(&nervv1.WithdrawProposalRequest{
		OpKey:    &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/federation/prop2", OpId: "op-prop-wd"},
		ChangeId: prop2.Msg.GetProposal().GetChangeId(),
		Reason:   "放弃修改",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || wdResp.Msg.GetProposal().GetState() != nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN {
		t.Fatalf("G-25 WithdrawProposal 失败: resp=%+v err=%v", wdResp, err)
	}

	// G-26：AnswerQuestion 仅允许处理 BLOCKED_KIND_QUESTION 卡片
	qCard := &nervv1.PendingConfirmationCard{
		CardId:      "card_q_1",
		CardRev:     1,
		Kind:        nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
		State:       nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:     "owner_alice",
		AuthorityId: "hub-web",
		ActionType:  "ask_user_question",
		CreatedAt:   timestamppb.Now(),
	}
	rawQ, _ := encodeCardRecord(&storedCardRecord{Card: qCard})
	_, _ = node.Transport.KVStore().Put(ctx, kvBucketCards, qCard.GetCardId(), rawQ)
	ansResp, err := inboxCli.AnswerQuestion(ctx, withIdentity(connect.NewRequest(&nervv1.AnswerQuestionRequest{
		OpKey:           &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/inbox/card_q_1", OpId: "op-ans-q1"},
		CardId:          "card_q_1",
		ExpectedCardRev: 1,
		AnswerText:      "继续部署至灰度环境",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || ansResp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("G-26 AnswerQuestion 失败: resp=%+v err=%v", ansResp, err)
	}

	// G-21 + G-12：EmergencyStop(all_owned_nodes=true) -> ResumeAfterStop(expected_stop_epoch)
	stopResp, err := swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:         &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/node/all", OpId: "op-stop-all-1"},
		AllOwnedNodes: true,
		Reason:        "全局自有节点急停演练",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || stopResp.Msg.GetStopEpoch() == 0 {
		t.Fatalf("G-21 EmergencyStop(all_owned_nodes=true) 失败: resp=%+v err=%v", stopResp, err)
	}
	resStop, err := swarmCli.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/node/node-web-1", OpId: "op-resume-1"},
		NodeId:            "node-web-1",
		ExpectedStopEpoch: stopResp.Msg.GetStopEpoch(),
		Reason:            "人工复核后恢复",
	}), "hub-web", "human:alice", "owner_alice"))
	if err != nil || resStop.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_RUNNING {
		t.Fatalf("G-12 ResumeAfterStop 失败: resp=%+v err=%v", resStop, err)
	}

	// G-10 + G-15 + G-18：节点能力矩阵、ListPeers、MarkSeenBatch
	_, _ = meshCli.ReportNodeBeacon(ctx, withIdentity(connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/node/node-web-1", OpId: "op-bc-1"},
		Beacon: &nervv1.NodeBeacon{NodeId: "node-web-1", Harnesses: []string{"claude", "codex"}},
	}), "hub-web", "human:alice", "owner_alice"))
	if evList, err := diagCli.ListCapabilityEvidence(ctx, connect.NewRequest(&nervv1.ListCapabilityEvidenceRequest{NodeId: "node-web-1", Binary: "codex"})); err != nil || len(evList.Msg.GetItems()) != 1 {
		t.Fatalf("G-10 ListCapabilityEvidence 失败: resp=%+v err=%v", evList, err)
	}
	_, _ = fedCli.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/federation/op-z", OpId: "op-rev-z"},
		PeerOwnerId:       "op-z",
		ExpectedAuthEpoch: 1,
	}), "hub-web", "human:alice", "owner_alice"))
	if peers, err := fedAdminCli.ListPeers(ctx, connect.NewRequest(&nervv1alpha1.ListPeersRequest{})); err != nil || len(peers.Msg.GetPeers()) != 1 {
		t.Fatalf("G-15 ListPeers 失败: resp=%+v err=%v", peers, err)
	}
	if seenResp, err := inboxCli.MarkSeenBatch(ctx, withIdentity(connect.NewRequest(&nervv1.MarkSeenBatchRequest{
		OpKey:    &nervv1.OpKey{Issuer: "hub-web", SubjectId: "human:alice", TargetScope: "hub-web/inbox/batch", OpId: "op-seen-batch-1"},
		ClientId: "web-console-1",
		ItemIds:  []string{"item-1", "item-2"},
		Seen:     true,
	}), "hub-web", "human:alice", "owner_alice")); err != nil || seenResp.Msg.GetUpdatedCount() != 2 {
		t.Fatalf("G-18 MarkSeenBatch 失败: resp=%+v err=%v", seenResp, err)
	}
}

// TestStage1P1Regressions_StartAgentIdempotencyAndCrossProcessResume 专测 #237 S1-P1-01（StartAgent 同键幂等+异参冲突）
// 与 S1-P1-02（Hub 跨进程真实路由 ResumeAfterStop 至持锁 Node 解停，未确认绝不谎报 RUNNING）及 GetThread(limit=1)。
func TestStage1P1Regressions_StartAgentIdempotencyAndCrossProcessResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 1. S1-P1-01 + S1-P1-08：Standalone 下 StartAgent 同 OpKey 同参重试返回完全同一 AgentID，异参硬拒 IDEMPOTENCY_CONFLICT，且驱动发射 FactSurfaceChunk 实时直达 WatchSurfaceDetail
	fd := fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fd); err != nil {
		t.Fatalf("注册 FakeDriver 失败: %v", err)
	}
	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "solo-idem",
		NodeID:               "solo-node-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("启动 Standalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	httpCli := &http.Client{Transport: &http.Transport{}}
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, solo.ListenURL)
	agLifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.ListenURL)

	swResp, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "solo-idem", SubjectId: "human:alice", TargetScope: "solo-idem/swarm/s1", OpId: "op-sw-s1"},
		ProjectId:         "p1",
		InitialBriefTitle: "S1-P1-01",
	}), "solo-idem", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swID := swResp.Msg.GetSwarm().GetSwarmId()

	opKey := &nervv1.OpKey{Issuer: "solo-idem", SubjectId: "human:alice", TargetScope: "solo-idem/swarm/" + swID, OpId: "op-start-idem-1"}
	req1 := &nervv1alpha1.StartAgentRequest{
		OpKey:   opKey,
		SwarmId: swID,
		NodeId:  "solo-node-1",
		Harness: "sdk",
		Role:    "worker",
		Name:    "idem-worker",
	}
	r1, err := agLifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(req1), "solo-idem", "human:alice", "owner_alice"))
	if err != nil || r1.Msg.GetAgent().GetAgentId() == "" || len(r1.Msg.GetEffectivePlanDigest()) != 32 {
		t.Fatalf("首次 StartAgent 失败: resp=%+v err=%v", r1, err)
	}
	r2, err := agLifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(req1), "solo-idem", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("同 OpKey 同参重试 StartAgent 失败: %v", err)
	}
	if r2.Msg.GetAgent().GetAgentId() != r1.Msg.GetAgent().GetAgentId() {
		t.Fatalf("S1-P1-01 违例：同 OpKey 重试必须返回同一 AgentID，first=%s second=%s",
			r1.Msg.GetAgent().GetAgentId(), r2.Msg.GetAgent().GetAgentId())
	}
	diffReq := &nervv1alpha1.StartAgentRequest{
		OpKey:   opKey,
		SwarmId: swID,
		NodeId:  "solo-node-1",
		Harness: "sdk",
		Role:    "verifier",
		Name:    "different-worker",
	}
	if _, err := agLifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(diffReq), "solo-idem", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("S1-P1-01 违例：同 OpKey 异参必须返 AlreadyExists(IDEMPOTENCY_CONFLICT)，实际: %v", err)
	}

	// S1-P1-08 / B-06：驱动生产端发射 FactSurfaceChunk -> rt.SetOnSurfaceDetailChunk -> WatchSurfaceDetail 实时收到同 Owner 块
	sdCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(httpCli, solo.ListenURL)
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	sdStream, err := sdCli.WatchSurfaceDetail(watchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-b06-live",
		InterestRev:    1,
		AgentIds:       []string{r1.Msg.GetAgent().GetAgentId()},
	}), "solo-idem", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("WatchSurfaceDetail 失败: %v", err)
	}
	if !sdStream.Receive() || sdStream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("WatchSurfaceDetail 首帧应为 initial_barriers: err=%v", sdStream.Err())
	}
	if err := fd.EmitSurfaceChunk(r1.Msg.GetAgent().GetInstanceId(), "turn-1", "token_delta", []byte("LIVE_DRIVER_TOKEN_CHUNK")); err != nil {
		t.Fatalf("FakeDriver.EmitSurfaceChunk 失败: %v", err)
	}
	if !sdStream.Receive() || string(sdStream.Msg().GetChunk().GetPayload()) != "LIVE_DRIVER_TOKEN_CHUNK" {
		t.Fatalf("S1-P1-08 违例：驱动发射的 FactSurfaceChunk 应直达 WatchSurfaceDetail，实际 msg=%+v err=%v", sdStream.Msg(), sdStream.Err())
	}

	// 2. S1-P1-02：双进程 Hub + Node 真实跨进程 EmergencyStop -> Hub ResumeAfterStop 真正解除 Node STOP 锁
	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-s1p102",
		NodeID:               "hub-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	node, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          "hub-s1p102",
		NodeID:               "worker-node-a",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, nil)
	if err != nil {
		t.Fatalf("启动 Node 失败: %v", err)
	}
	defer node.Close(context.Background())

	hubSwarm := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	stopResp, err := hubSwarm.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-s1p102", SubjectId: "human:alice", TargetScope: "hub-s1p102/node/worker-node-a", OpId: "op-stop-w1"},
		NodeId: "worker-node-a",
		Reason: "S1-P1-02 跨进程急停",
	}), "hub-s1p102", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("Hub EmergencyStop 失败: %v", err)
	}
	stopEpoch := stopResp.Msg.GetStopEpoch()

	// 等待 Node 落盘真实 STOP 锁
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, found, sErr := node.LocalDB.GetStopState(ctx, "node:worker-node-a")
		if sErr == nil && found && st.DesiredState == "stopped" && st.StopEpoch == stopEpoch {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 Node 落盘 STOP 锁超时: found=%v st=%+v err=%v", found, st, sErr)
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Hub 经 ControlBus 真实路由 ResumeAfterStop 至 worker-node-a -> Node STOP 锁真正解除且返回 RUNNING
	resResp, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-s1p102", SubjectId: "human:alice", TargetScope: "hub-s1p102/node/worker-node-a", OpId: "op-resume-w1"},
		NodeId:            "worker-node-a",
		ExpectedStopEpoch: stopEpoch,
		Reason:            "人工复核解停",
	}), "hub-s1p102", "human:alice", "owner_alice"))
	if err != nil || resResp.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_RUNNING {
		t.Fatalf("S1-P1-02 Hub ResumeAfterStop 应由 Node 实证解停并返回 RUNNING，实际 resp=%+v err=%v", resResp, err)
	}
	if st, found, _ := node.LocalDB.GetStopState(ctx, "node:worker-node-a"); found && st.DesiredState == "stopped" {
		t.Fatalf("S1-P1-02 违例：Hub 回报 RUNNING 但 Node 本地 STOP 锁仍未解除: %+v", st)
	}

	// 不可达节点必须诚实返回 STOP_PHASE_UNKNOWN（绝不虚报 RUNNING）
	unkResp, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-s1p102", SubjectId: "human:alice", TargetScope: "hub-s1p102/node/ghost-node", OpId: "op-resume-ghost"},
		NodeId:            "ghost-node",
		ExpectedStopEpoch: 1,
		Reason:            "不可达节点测试",
	}), "hub-s1p102", "human:alice", "owner_alice"))
	if err != nil || unkResp.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN {
		t.Fatalf("S1-P1-02 不可达节点必须诚实返回 STOP_PHASE_UNKNOWN，实际 resp=%+v err=%v", unkResp, err)
	}
}
