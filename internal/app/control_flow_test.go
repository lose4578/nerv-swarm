package app

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestControlFlow_StandaloneContracts 验证单节点核心业务与安全契约：
// StartAgent 计划摘要与 Profile 校验、ControlAgent(RETIRE) 实落 DEAD、盲评轮次状态、
// GrantDelegation/UpdateNodeState 主权签字闭环、2-of-2 并发双签零丢票、AnswerQuestion 远端回执、
// TailScope >200 条分页回放、DM v2 编码与第三方隔离、GetMeshOverview AppliedThrough 以及 RevokePeer 幂等与流失效。
func TestControlFlow_StandaloneContracts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	fd := fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fd); err != nil {
		t.Fatalf("注册 FakeDriver 失败: %v", err)
	}
	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		AuthorityID:          "hub-cf",
		AuthorityName:        "ControlFlow Auth",
		NodeID:               "node-cf",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, solo.ListenURL)
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, solo.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(httpCli, solo.ListenURL)
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, solo.ListenURL)
	tcbInboxCli := nervv1connect.NewInboxServiceClient(httpCli, solo.TCBListenURL)
	fedCli := nervv1connect.NewFederationServiceClient(httpCli, solo.ListenURL)
	streamCli := nervv1connect.NewStreamServiceClient(httpCli, solo.ListenURL)
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.ListenURL)

	swResp, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/swarm/cf", OpId: "op-sw-cf"},
		InitialBriefTitle: "ControlFlow Swarm",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()
	boardScope := fmt.Sprintf("board://hub-cf/%s/1", swarmID)

	// 1. StartAgent：同 OpKey 幂等与异参冲突、effective_plan_digest 覆盖 role_flags、缺失非默认 Profile 返回 NotFound
	saKey := &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/agent/p1", OpId: "op-plan-1"}
	sa1, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   saKey,
		SwarmId: swarmID,
		NodeId:  "node-cf",
		Harness: "sdk",
		Role:    "worker",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || len(sa1.Msg.GetEffectivePlanDigest()) != 32 {
		t.Fatalf("StartAgent 失败: resp=%+v err=%v", sa1, err)
	}
	sa1Replay, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   saKey,
		SwarmId: swarmID,
		NodeId:  "node-cf",
		Harness: "sdk",
		Role:    "worker",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || sa1Replay.Msg.GetAgent().GetAgentId() != sa1.Msg.GetAgent().GetAgentId() {
		t.Fatalf("StartAgent 同 OpKey 重放应返回同一 AgentID: first=%s replay=%+v err=%v", sa1.Msg.GetAgent().GetAgentId(), sa1Replay, err)
	}
	if _, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   saKey,
		SwarmId: swarmID,
		NodeId:  "node-cf",
		Harness: "sdk",
		Role:    "coordinator",
	}), "hub-cf", "human:alice", "owner_alice")); err == nil {
		t.Fatalf("StartAgent 同 OpKey 异参应被拒绝")
	}

	sa2, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:     &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/agent/p2", OpId: "op-plan-2"},
		SwarmId:   swarmID,
		NodeId:    "node-cf",
		Harness:   "sdk",
		Role:      "worker",
		RoleFlags: []string{"reviewer"},
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || len(sa2.Msg.GetEffectivePlanDigest()) != 32 {
		t.Fatalf("StartAgent(flags=[reviewer]) 失败: resp=%+v err=%v", sa2, err)
	}
	if bytes.Equal(sa1.Msg.GetEffectivePlanDigest(), sa2.Msg.GetEffectivePlanDigest()) {
		t.Fatalf("role_flags 不同必须产出不同 effective_plan_digest")
	}
	if _, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:       &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/agent/missing-prof", OpId: "op-prof-miss"},
		SwarmId:     swarmID,
		NodeId:      "node-cf",
		Harness:     "sdk",
		Role:        "worker",
		ProfileName: "nonexistent-profile",
	}), "hub-cf", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("缺失显式非默认 Profile 必须返回 NotFound，实际: %v", err)
	}

	// 2. ControlAgent(RETIRE) 经真实 Runner 确认终止，状态必为 DEAD
	retireTarget := sa1.Msg.GetAgent().GetAgentId()
	retResp, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/agent/" + retireTarget, OpId: "op-retire-1"},
		AgentId: retireTarget,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || retResp.Msg.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("ControlAgent(RETIRE) 失败: resp=%+v err=%v", retResp, err)
	}
	runnerRec, err := solo.Runtime.Runner.GetAgent(ctx, retireTarget)
	if err != nil || runnerRec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Runner 内 Agent 状态必须确认进入 DEAD，实际 rec=%+v err=%v", runnerRec, err)
	}

	// 3. 盲评房间：VOID_ROUND -> OPEN_ROUND(2) -> ControlRoom 与 GetRoom 均返 COMMITTING
	rmCreate, err := collabCli.CreateRoom(ctx, withIdentity(connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/room/r-void", OpId: "op-room-v1"},
		Config: &nervv1.ScopeConfig{
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "room-cf-void",
			Preset:         "room_blind_round",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "human:alice", Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "human:bob", Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}
	roomRef := rmCreate.Msg.GetRoomScopeRef()
	roomTargetScope := "hub-cf/room/room-cf-void"
	if _, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: roomTargetScope, OpId: "op-r1-open"},
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
		RoundSpec:    &nervv1.BlindRoundOpenSpec{Round: 1, Voters: []string{"human:alice", "human:bob"}, MinQuorum: 1},
	}), "hub-cf", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("OPEN_ROUND(1) 失败: %v", err)
	}
	if _, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: roomTargetScope, OpId: "op-r1-void"},
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND,
	}), "hub-cf", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("VOID_ROUND(1) 失败: %v", err)
	}
	r2Resp, err := collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: roomTargetScope, OpId: "op-r2-open"},
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
		RoundSpec:    &nervv1.BlindRoundOpenSpec{Round: 2, Voters: []string{"human:alice", "human:bob"}, MinQuorum: 1},
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || r2Resp.Msg.GetRoomState().GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING || r2Resp.Msg.GetRoomState().GetRound() != 2 {
		t.Fatalf("ControlRoom(OPEN_ROUND 2) 必须返 R2/COMMITTING，实际 resp=%+v err=%v", r2Resp, err)
	}
	gotRoom, err := collabCli.GetRoom(ctx, withIdentity(connect.NewRequest(&nervv1.GetRoomRequest{RoomScopeRef: roomRef}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || gotRoom.Msg.GetRoom().GetState().GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING || gotRoom.Msg.GetRoom().GetState().GetRound() != 2 {
		t.Fatalf("GetRoom 必须返 R2/COMMITTING，实际 resp=%+v err=%v", gotRoom, err)
	}

	// 4. GrantDelegation 与 UpdateNodeState(PENDING->ACTIVE) 遵循主权签字卡闭环
	delResp, err := fedCli.GrantDelegation(ctx, withIdentity(connect.NewRequest(&nervv1.GrantDelegationRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/del/1", OpId: "op-del-1"},
		Delegation: &nervv1.Delegation{
			DelegationId: "del-cf-1",
			OwnerId:      "owner_alice",
			TargetNodes:  []string{"node-cf"},
		},
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || delResp.Msg.GetPendingCardId() == "" {
		t.Fatalf("GrantDelegation 必须返回非空 pending_card_id，实际 resp=%+v err=%v", delResp, err)
	}
	beforeDels, err := fedCli.ListDelegations(ctx, withIdentity(connect.NewRequest(&nervv1.ListDelegationsRequest{OwnerId: "owner_alice"}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || len(beforeDels.Msg.GetDelegations()) != 0 {
		t.Fatalf("未经签字批准前委托绝不可提前生效，实际: %+v", beforeDels)
	}
	delDec, err := tcbInboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/card/" + delResp.Msg.GetPendingCardId(), OpId: "op-del-approve"},
		CardId:           delResp.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || delDec.Msg.GetCardState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("TCB 批准委托卡失败: resp=%+v err=%v", delDec, err)
	}
	afterDels, err := fedCli.ListDelegations(ctx, withIdentity(connect.NewRequest(&nervv1.ListDelegationsRequest{OwnerId: "owner_alice"}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || len(afterDels.Msg.GetDelegations()) != 1 || afterDels.Msg.GetDelegations()[0].GetDelegationId() != "del-cf-1" {
		t.Fatalf("批准委托卡后应生效，实际: %+v", afterDels)
	}

	if _, err := meshCli.ReportNodeBeacon(ctx, withIdentity(connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/node/n-pend", OpId: "op-bc-pend"},
		Beacon: &nervv1.NodeBeacon{NodeId: "node-pending-1"},
	}), "hub-cf", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("ReportNodeBeacon 失败: %v", err)
	}
	updResp, err := meshCli.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/node/n-pend", OpId: "op-node-approve-req"},
		NodeId:      "node-pending-1",
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || updResp.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(PENDING->ACTIVE) 必须返回 pending_card_id，实际 resp=%+v err=%v", updResp, err)
	}
	if gn, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: "node-pending-1"})); err != nil || gn.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING {
		t.Fatalf("签字批准前节点必须仍为 PENDING，实际: %+v", gn)
	}
	if _, err := tcbInboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/card/" + updResp.Msg.GetPendingCardId(), OpId: "op-node-approve-dec"},
		CardId:           updResp.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), "hub-cf", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("批准节点卡失败: %v", err)
	}
	if gn, err := meshCli.GetNode(ctx, connect.NewRequest(&nervv1.GetNodeRequest{NodeId: "node-pending-1"})); err != nil || gn.Msg.GetNode().GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		t.Fatalf("批准节点卡后节点必须进入 ACTIVE，实际: %+v", gn)
	}

	// 5. 2-of-2 治理提案双卡 + OpKey 幂等 + 16B Nonce/32B Digest + 并发双签零丢票
	govDelta := []byte(`{"new_required_signers":["human:alice","human:bob"],"new_threshold":2}`)
	idemOpKey := &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/gov/1", OpId: "op-gov-idem"}
	p1, err := fedCli.Propose(ctx, withIdentity(connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        idemOpKey,
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY,
		ResourceKey:  "default-policy",
		BaseRev:      1,
		TypedDelta:   govDelta,
	}), "hub-cf", "human:alice", "human:alice"))
	if err != nil {
		t.Fatalf("Propose(2-of-2) 失败: %v", err)
	}
	if len(p1.Msg.GetProposal().GetRequiredSigners()) != 2 || len(p1.Msg.GetOpenedCardIds()) != 2 || p1.Msg.GetMyCardId() == "" {
		t.Fatalf("2-of-2 提案应产出 2 位签字人、2 张卡及 my_card_id，实际 resp=%+v", p1.Msg)
	}
	p1Retry, err := fedCli.Propose(ctx, withIdentity(connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        idemOpKey,
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY,
		ResourceKey:  "default-policy",
		BaseRev:      1,
		TypedDelta:   govDelta,
	}), "hub-cf", "human:alice", "human:alice"))
	if err != nil || p1Retry.Msg.GetProposal().GetChangeId() != p1.Msg.GetProposal().GetChangeId() {
		t.Fatalf("Propose 同 OpKey 重试必须返回同一 change_id，实际 p1=%+v retry=%+v err=%v", p1, p1Retry, err)
	}
	for _, cid := range p1.Msg.GetOpenedCardIds() {
		gc, err := inboxCli.GetCard(ctx, withIdentity(connect.NewRequest(&nervv1.GetCardRequest{CardId: cid}), "hub-cf", "human:alice", "human:alice"))
		if err != nil {
			t.Fatalf("GetCard(%s) 失败: %v", cid, err)
		}
		c := gc.Msg.GetCard()
		if len(c.GetNonce()) != 16 || len(c.GetActionDigest()) != 32 || c.GetExpiresAt() == nil || len(c.GetRenderedParams()) == 0 {
			t.Fatalf("提案卡字段不完整: nonce=%d digest=%d exp=%v params=%d",
				len(c.GetNonce()), len(c.GetActionDigest()), c.GetExpiresAt(), len(c.GetRenderedParams()))
		}
	}

	for round := 0; round < 5; round++ {
		pr, err := fedCli.Propose(ctx, withIdentity(connect.NewRequest(&nervv1.ProposeRequest{
			OpKey:        &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: fmt.Sprintf("hub-cf/gov/c-%d", round), OpId: fmt.Sprintf("op-gov-c-%d", round)},
			ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY,
			ResourceKey:  fmt.Sprintf("policy-conc-%d", round),
			BaseRev:      1,
			TypedDelta:   govDelta,
		}), "hub-cf", "human:alice", "human:alice"))
		if err != nil || len(pr.Msg.GetOpenedCardIds()) != 2 {
			t.Fatalf("round=%d Propose 失败: resp=%+v err=%v", round, pr, err)
		}
		cards := pr.Msg.GetOpenedCardIds()
		signers := pr.Msg.GetProposal().GetRequiredSigners()
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				s := signers[idx]
				_, errs[idx] = tcbInboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
					OpKey:            &nervv1.OpKey{Issuer: "hub-cf", SubjectId: s, TargetScope: "hub-cf/card/" + cards[idx], OpId: fmt.Sprintf("op-sign-%d-%d", round, idx)},
					CardId:           cards[idx],
					ExpectedCardRev:  1,
					DecisionOptionId: "approve",
				}), "hub-cf", s, s))
			}(i)
		}
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("round=%d 并发双签出错: err0=%v err1=%v", round, errs[0], errs[1])
		}
		gotP, err := fedCli.GetProposal(ctx, connect.NewRequest(&nervv1.GetProposalRequest{ChangeId: pr.Msg.GetProposal().GetChangeId()}))
		if err != nil || gotP.Msg.GetProposal().GetState() != nervv1.ProposalState_PROPOSAL_STATE_COMMITTED || len(gotP.Msg.GetProposal().GetSignedBy()) != 2 {
			t.Fatalf("round=%d 并发双签丢票: state=%s signed_by=%v err=%v",
				round, gotP.Msg.GetProposal().GetState(), gotP.Msg.GetProposal().GetSignedBy(), err)
		}
	}

	// 6. AnswerQuestion 写入 ExpectedDispatchOpKeyPB 并经 Supervisor card.result(APPLIED) 收口至 APPLIED
	qCard := &nervv1.PendingConfirmationCard{
		CardId:      "card_q_cf_remote",
		CardRev:     1,
		Kind:        nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
		State:       nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:     "owner_alice",
		AuthorityId: "hub-cf",
		ActionType:  "ask_user_question",
		RequestKey:  &nervv1.RequestKey{NodeId: "node-cf", InstanceId: "inst-q", RunEpoch: 1},
		CreatedAt:   timestamppb.Now(),
	}
	rawQ, _ := encodeCardRecord(&storedCardRecord{Card: qCard, TargetNode: "node-cf"})
	if _, err := solo.Transport.KVStore().Create(ctx, kvBucketCards, qCard.GetCardId(), rawQ); err != nil {
		t.Fatalf("写入 QUESTION 卡失败: %v", err)
	}
	ansResp, err := inboxCli.AnswerQuestion(ctx, withIdentity(connect.NewRequest(&nervv1.AnswerQuestionRequest{
		OpKey:           &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/card/q", OpId: "op-ans-cf"},
		CardId:          qCard.GetCardId(),
		ExpectedCardRev: 1,
		AnswerText:      "批准灰度发布",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || ansResp.Msg.GetCardState() != nervv1.CardState_CARD_STATE_DECIDED {
		t.Fatalf("AnswerQuestion 期望 DECIDED，实际 resp=%+v err=%v", ansResp, err)
	}
	resEv := &nervv1.CardResultReportedEvent{
		CardId:        qCard.GetCardId(),
		CardRev:       ansResp.Msg.GetNewCardRev(),
		NodeId:        "node-cf",
		FinalState:    nervv1.CardState_CARD_STATE_APPLIED,
		DispatchOpKey: supervisor.CardDispatchOpKey("hub-cf", "node-cf", qCard.GetCardId(), ansResp.Msg.GetNewCardRev()),
	}
	rawResEv, _ := proto.Marshal(resEv)
	if err := solo.backend.handleCardResultControl(ctx, &nervv1.CanonicalEnvelope{
		PayloadType: payloadTypeCardResult,
		Payload:     rawResEv,
	}); err != nil {
		t.Fatalf("handleCardResultControl 失败: %v", err)
	}
	finalQ, _, err := solo.backend.loadCardRecord(ctx, qCard.GetCardId())
	if err != nil || finalQ.Card.GetState() != nervv1.CardState_CARD_STATE_APPLIED || finalQ.PendingDispatch != nil {
		t.Fatalf("模拟 APPLIED 回执后卡片必须进入 CARD_STATE_APPLIED 且清空 PendingDispatch，实际 state=%s pending=%v",
			finalQ.Card.GetState(), finalQ.PendingDispatch != nil)
	}

	// 7. TailScope(after_ref) 跨 200 条分页回放 + 实时消息衔接
	boardTargetScope := "hub-cf/swarm/" + swarmID
	var m0Ref *nervv1.EventRef
	for i := 0; i <= 202; i++ {
		pm, err := collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey:    &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: boardTargetScope, OpId: fmt.Sprintf("op-hist-%d", i)},
			ScopeRef: boardScope,
			Channel:  "main",
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     fmt.Sprintf("m%d", i),
		}), "hub-cf", "human:alice", "owner_alice"))
		if err != nil {
			t.Fatalf("PostMessage m%d 失败: %v", i, err)
		}
		if i == 0 {
			m0Ref = pm.Msg.GetResult().GetReceipt().GetEventRef()
		}
	}
	tailCtx, tailCancel := context.WithTimeout(ctx, 10*time.Second)
	defer tailCancel()
	tailStream, err := streamCli.TailScope(tailCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: boardScope,
		Channel:  "main",
		AfterRef: m0Ref,
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("TailScope 失败: %v", err)
	}
	defer tailStream.Close()
	gotBodies := make([]string, 0, 203)
	for len(gotBodies) < 202 {
		if !tailStream.Receive() {
			t.Fatalf("历史回放过早断流: 已收 %d/202 err=%v", len(gotBodies), tailStream.Err())
		}
		if m := tailStream.Msg().GetMessage(); m != nil {
			gotBodies = append(gotBodies, m.GetBody())
		}
	}
	if gotBodies[0] != "m1" || gotBodies[200] != "m201" || gotBodies[201] != "m202" {
		t.Fatalf("分页历史回放内容不符: first=%q [200]=%q [201]=%q", gotBodies[0], gotBodies[200], gotBodies[201])
	}
	if _, err := collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: boardTargetScope, OpId: "op-hist-203"},
		ScopeRef: boardScope,
		Channel:  "main",
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "m203",
	}), "hub-cf", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("PostMessage m203 失败: %v", err)
	}
	for {
		if !tailStream.Receive() {
			t.Fatalf("等待实时 m203 断流: %v", tailStream.Err())
		}
		if m := tailStream.Msg().GetMessage(); m != nil && m.GetBody() == "m203" {
			break
		}
	}

	// 8. DM v2 含下划线主体可逆编码、双向 TailScope 与第三方拒绝
	dmResp, err := collabCli.SendDirectMessage(ctx, withIdentity(connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice_1", TargetScope: boardTargetScope, OpId: "op-dm-u1"},
		SwarmId: swarmID,
		To:      "human:bob",
		Body:    "underscore-secret",
	}), "hub-cf", "human:alice_1", "owner_alice"))
	if err != nil {
		t.Fatalf("SendDirectMessage 失败: %v", err)
	}
	const wantDMChannel = "dm.v2.68756d616e3a616c6963655f31_68756d616e3a626f62"
	if dmResp.Msg.GetMessage().GetChannel() != wantDMChannel {
		t.Fatalf("DM 频道编码不符: got=%q want=%q", dmResp.Msg.GetMessage().GetChannel(), wantDMChannel)
	}
	for _, party := range []struct{ sub, owner string }{{"human:alice_1", "owner_alice"}, {"human:bob", "owner_bob"}} {
		dmCtx, dmCancel := context.WithTimeout(ctx, 5*time.Second)
		st, err := streamCli.TailScope(dmCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
			ScopeRef: boardScope,
			Channel:  wantDMChannel,
			AfterRef: &nervv1.EventRef{StreamKey: &nervv1.StreamKey{AuthorityId: "hub-cf", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: swarmID, HomeEpoch: 1}, Seq: 0},
		}), "hub-cf", party.sub, party.owner))
		if err != nil {
			dmCancel()
			t.Fatalf("合法参与方 %s TailScope 失败: %v", party.sub, err)
		}
		var gotDM *nervv1.BoardMessage
		for gotDM == nil && st.Receive() {
			if m := st.Msg().GetMessage(); m != nil {
				gotDM = m
			}
		}
		if gotDM == nil || gotDM.GetBody() != "underscore-secret" {
			st.Close()
			dmCancel()
			t.Fatalf("合法参与方 %s 应收到私信，实际 err=%v msg=%+v", party.sub, st.Err(), gotDM)
		}
		st.Close()
		dmCancel()
	}
	malCtx, malCancel := context.WithTimeout(ctx, 3*time.Second)
	defer malCancel()
	malSt, err := streamCli.TailScope(malCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: boardScope,
		Channel:  wantDMChannel,
	}), "hub-cf", "human:mallory", "owner_mallory"))
	if err == nil {
		malSt.Receive()
		err = malSt.Err()
		malSt.Close()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("第三方窥探 DM v2 必须返回 PermissionDenied，实际: %v", err)
	}

	// 9. GetMeshOverview 返回按作用域的 AppliedThrough 进度证明
	ov, err := swarmCli.GetMeshOverview(ctx, connect.NewRequest(&nervv1.GetMeshOverviewRequest{}))
	if err != nil || len(ov.Msg.GetAppliedThrough()) == 0 || ov.Msg.GetAppliedThrough()[0].GetSeq() < 203 {
		t.Fatalf("GetMeshOverview 必须携带 applied_through(seq>=203)，实际 resp=%+v err=%v", ov, err)
	}

	// 10. RevokePeer：幂等重放、异参冲突、期望代次强检与活跃流撤权失效
	peerWatchCtx, peerWatchCancel := context.WithTimeout(ctx, 5*time.Second)
	defer peerWatchCancel()
	peerWatch, err := streamCli.WatchMeshSummary(peerWatchCtx, withIdentity(connect.NewRequest(&nervv1.WatchMeshSummaryRequest{}), "hub-cf", "human:bob", "owner_bob"))
	if err != nil {
		t.Fatalf("owner_bob 建立 WatchMeshSummary 失败: %v", err)
	}
	defer peerWatch.Close()
	// 等待初始 SYNC_COMPLETE，确认订阅已注册
	for peerWatch.Receive() {
		if strings.HasPrefix(peerWatch.Msg().GetSummary().GetStatusBadge(), "stop_state:SYNC_COMPLETE:") {
			break
		}
	}

	revKey := &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/peer/owner_bob", OpId: "op-rev-bob-1"}
	rev1, err := fedCli.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:       revKey,
		PeerOwnerId: "owner_bob",
		Reason:      "撤权测试",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || rev1.Msg.GetStatus().GetAuthEpoch() != 1 || !rev1.Msg.GetStatus().GetAccessClosed() {
		t.Fatalf("RevokePeer #1 失败: resp=%+v err=%v", rev1, err)
	}
	// owner_bob 的活跃流应立即收到 MissedEvents(peer_revoked) 并终止
	sawPeerRevoked := false
	for peerWatch.Receive() {
		if m := peerWatch.Msg().GetMissed(); m != nil && m.GetReason() == "peer_revoked" {
			sawPeerRevoked = true
		}
	}
	if !sawPeerRevoked {
		t.Fatalf("RevokePeer 后活跃 WatchMeshSummary 流必须收到 peer_revoked 终结帧并关闭，err=%v", peerWatch.Err())
	}

	// 同 OpKey 同参重放返回同一 epoch=1
	rev1Replay, err := fedCli.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:       revKey,
		PeerOwnerId: "owner_bob",
		Reason:      "撤权测试",
	}), "hub-cf", "human:alice", "owner_alice"))
	if err != nil || rev1Replay.Msg.GetStatus().GetAuthEpoch() != 1 {
		t.Fatalf("RevokePeer 同键重放应返回同一 epoch=1: resp=%+v err=%v", rev1Replay, err)
	}
	// 同 OpKey 改目标冲突
	if _, err := fedCli.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:       revKey,
		PeerOwnerId: "owner_charlie",
		Reason:      "撤权测试",
	}), "hub-cf", "human:alice", "owner_alice")); err == nil {
		t.Fatalf("RevokePeer 同 OpKey 改目标必须返回冲突错误")
	}
	// 错误 expected_auth_epoch 被拒
	if _, err := fedCli.RevokePeer(ctx, withIdentity(connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-cf", SubjectId: "human:alice", TargetScope: "hub-cf/peer/owner_bob", OpId: "op-rev-bob-bad-ep"},
		PeerOwnerId:       "owner_bob",
		ExpectedAuthEpoch: 99,
	}), "hub-cf", "human:alice", "owner_alice")); err == nil {
		t.Fatalf("RevokePeer 错误 expected_auth_epoch 必须被拒绝")
	}
}

// TestControlFlow_HubStopResumeAndSummaryStream 验证 Hub/Worker 双节点 STOP/Resume 一致性、
// 离线重放、分作用域 epoch 对齐、跨 Owner 解停拦截、L1 stop_state:* + SYNC_COMPLETE 协议、
// ListOperations control_op: 前缀以及 Hub 无本地 Runner 拒绝 RETIRE。
func TestControlFlow_HubStopResumeAndSummaryStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-cf-dual",
		AuthorityName:        "Hub Dual",
		NodeID:               "hub-cf-main",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	hubMesh := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	hubSwarm := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	hubDiag := nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)
	hubStream := nervv1connect.NewStreamServiceClient(httpCli, hub.ListenURL)

	// 1. 0 自有节点时 EmergencyStop(all_owned_nodes=true) 必须返 UNKNOWN
	emptyStop, err := hubSwarm.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:         &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/all", OpId: "op-empty-stop"},
		AllOwnedNodes: true,
		Reason:        "空目标校验",
	}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil || emptyStop.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN ||
		emptyStop.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("空目标必须返回 UNKNOWN，实际 resp=%+v err=%v", emptyStop, err)
	}

	// 2. 离线节点 ResumeAfterStop 同键重放恒返 UNKNOWN
	if _, err := hubMesh.ReportNodeBeacon(ctx, withIdentity(connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/offline", OpId: "op-bc-off"},
		Beacon: &nervv1.NodeBeacon{NodeId: "node-offline-1"},
	}), "hub-cf-dual", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("ReportNodeBeacon(offline) 失败: %v", err)
	}
	offKey := &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/offline", OpId: "op-res-offline"}
	r1, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:  offKey,
		NodeId: "node-offline-1",
	}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil || r1.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN {
		t.Fatalf("离线节点解停 #1 期望 UNKNOWN，实际 resp=%+v err=%v", r1, err)
	}
	r2, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:  offKey,
		NodeId: "node-offline-1",
	}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil || r2.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN {
		t.Fatalf("离线节点解停同键重放 #2 必须仍为 UNKNOWN，实际 resp=%+v err=%v", r2, err)
	}

	// 3. 分作用域 epoch 独立：先停 node-offline-1，再停在线 worker-node-b，worker-node-b 的 epoch 必为 1
	if _, err := hubSwarm.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/other", OpId: "op-stop-other"},
		NodeId: "node-offline-1",
	}), "hub-cf-dual", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("无关节点 STOP 失败: %v", err)
	}

	fd := fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", fd)
	worker, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          "hub-cf-dual",
		NodeID:               "worker-node-b",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartNode(worker-node-b) 失败: %v", err)
	}
	defer worker.Close(context.Background())

	if _, err := hubMesh.ReportNodeBeacon(ctx, withIdentity(connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/b", OpId: "op-bc-b"},
		Beacon: &nervv1.NodeBeacon{NodeId: "worker-node-b"},
	}), "hub-cf-dual", "human:alice", "owner_alice")); err != nil {
		t.Fatalf("ReportNodeBeacon(worker-node-b) 失败: %v", err)
	}

	dirStop, err := hubSwarm.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:  &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/b", OpId: "op-stop-b"},
		NodeId: "worker-node-b",
		Reason: "分作用域 epoch 对齐验证",
	}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil || dirStop.Msg.GetStopEpoch() != 1 {
		t.Fatalf("worker-node-b 首次定向 STOP 的分作用域 epoch 必须为 1，实际 resp=%+v err=%v", dirStop, err)
	}

	// 验证 L1 WatchMeshSummary 推送 stop_state:* 与 SYNC_COMPLETE
	sumCtx, sumCancel := context.WithTimeout(ctx, 5*time.Second)
	sumStream, err := hubStream.WatchMeshSummary(sumCtx, withIdentity(connect.NewRequest(&nervv1.WatchMeshSummaryRequest{}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil {
		sumCancel()
		t.Fatalf("WatchMeshSummary 失败: %v", err)
	}
	sawStopBadge := false
	sawSyncComplete := false
	for sumStream.Receive() {
		badge := sumStream.Msg().GetSummary().GetStatusBadge()
		if badge == "stop_state:STOP_REQUESTED:node:worker-node-b:1" {
			sawStopBadge = true
		}
		if strings.HasPrefix(badge, "stop_state:SYNC_COMPLETE:global:") {
			sawSyncComplete = true
			break
		}
	}
	sumStream.Close()
	sumCancel()
	if !sawStopBadge || !sawSyncComplete {
		t.Fatalf("L1 WatchMeshSummary 应推送 stop_state 与 SYNC_COMPLETE，实际 sawStop=%v sawSync=%v", sawStopBadge, sawSyncComplete)
	}

	// 验证 ListOperations 返回归一化 control_op: 前缀
	opsResp, err := hubDiag.ListOperations(ctx, withIdentity(connect.NewRequest(&nervv1.ListOperationsRequest{}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("ListOperations 失败: %v", err)
	}
	sawControlPrefix := false
	for _, op := range opsResp.Msg.GetResults() {
		if strings.HasPrefix(op.GetReason(), "control_op:emergency_stop:node:worker-node-b@1") {
			sawControlPrefix = true
			break
		}
	}
	if !sawControlPrefix {
		t.Fatalf("ListOperations 未包含 control_op:emergency_stop:node:worker-node-b@1 前缀回执")
	}

	// 等待 Node 侧 SQLite STOP 锁落盘
	waitStopDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitStopDeadline) {
		if st, found, _ := worker.LocalDB.GetStopState(ctx, "node:worker-node-b"); found && st.DesiredState == "stopped" && st.StopEpoch == 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	st, found, err := worker.LocalDB.GetStopState(ctx, "node:worker-node-b")
	if err != nil || !found || st.DesiredState != "stopped" || st.StopEpoch != 1 {
		t.Fatalf("Node 侧 STOP 锁未就绪: found=%v st=%+v err=%v", found, st, err)
	}

	// 4. 跨 Owner 禁止解停；本人按 epoch=1 顺利解停
	if _, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:bob", TargetScope: "hub-cf-dual/node/b", OpId: "op-res-cross-owner"},
		NodeId:            "worker-node-b",
		ExpectedStopEpoch: dirStop.Msg.GetStopEpoch(),
	}), "hub-cf-dual", "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner 解停必须返回 PermissionDenied，实际: %v", err)
	}
	dirRes, err := hubSwarm.ResumeAfterStop(ctx, withIdentity(connect.NewRequest(&nervv1.ResumeAfterStopRequest{
		OpKey:             &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/node/b", OpId: "op-res-b-ok"},
		NodeId:            "worker-node-b",
		ExpectedStopEpoch: dirStop.Msg.GetStopEpoch(),
	}), "hub-cf-dual", "human:alice", "owner_alice"))
	if err != nil || dirRes.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_RUNNING {
		t.Fatalf("定向按回执 stop_epoch 解停失败: resp=%+v err=%v", dirRes, err)
	}
	if stAfter, foundAfter, err := worker.LocalDB.GetStopState(ctx, "node:worker-node-b"); err != nil || (foundAfter && stAfter.DesiredState == "stopped") {
		t.Fatalf("解停后节点 STOP 锁应解除，实际: found=%v st=%+v err=%v", foundAfter, stAfter, err)
	}

	// 5. Hub 经远端节点执行 ControlAgent(RETIRE)：目标节点不存在该 Agent 时必须返回 NotFound，严禁将 KV 投影伪标为 DEAD（S2-P1-07）
	_ = hub.backend.putProtoKV(ctx, kvBucketAgents, "ag-hub-retire", &nervv1.Agent{
		AgentId:      "ag-hub-retire",
		OwnerId:      "owner_alice",
		NodeId:       "worker-node-b",
		RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	})
	if _, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-cf-dual", SubjectId: "human:alice", TargetScope: "hub-cf-dual/agent/ag-hub-retire", OpId: "op-hub-retire"},
		AgentId: "ag-hub-retire",
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
	}), "hub-cf-dual", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("目标节点未托管该 Agent 时 RETIRE 必须返回 NotFound 拒绝假成功，实际: %v", err)
	}
	var agAfter nervv1.Agent
	if err := hub.backend.getProtoKV(ctx, kvBucketAgents, "ag-hub-retire", &agAfter); err != nil ||
		agAfter.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("S2-P1-07 违例：未获节点真实确认时 KV 投影绝不可改为 DEAD，实际 state=%s err=%v", agAfter.GetRuntimeState(), err)
	}
}
