package collab

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type stubAgentDirectory struct {
	mentions      map[string]string // raw name -> canonical agent_id
	roles         map[string]string // agent_id -> role
	lastScopeSeen MentionResolveContext
}

func (d *stubAgentDirectory) ResolveMention(_ context.Context, scope MentionResolveContext, rawMention string) (string, bool) {
	d.lastScopeSeen = scope
	id, ok := d.mentions[rawMention]
	return id, ok
}

func (d *stubAgentDirectory) AgentRole(_ context.Context, _ string, agentID string) string {
	return d.roles[agentID]
}

// TestReadMessagesAppliedThroughDoesNotLeakDirectMessages 回归验证 #14#4c：
// ReadMessages 与 ResolveRef 返回的 AppliedThrough 必须仅基于公开可见的 collab_messages 计算，
// 严禁把同流中私信帧（collab_dm_messages）或未揭晓盲稿的 seq 与 event_digest 泄露给非当事人。
func TestReadMessagesAppliedThroughDoesNotLeakDirectMessages(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	eng, _ := newTestEngine(t, "hub-dm-iso", nil, func() time.Time { return curTime })

	alice := &nervv1.Principal{Issuer: "hub-dm-iso", SubjectId: "agent_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	bob := &nervv1.Principal{Issuer: "hub-dm-iso", SubjectId: "agent_bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	carol := &nervv1.Principal{Issuer: "hub-dm-iso", SubjectId: "agent_carol", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	// 1. 仅有私信、尚无公开消息的 Swarm：ReadMessages 返回的 AppliedThrough 必须为 seq=0 且无摘要。
	dmOnlySK := &nervv1.StreamKey{AuthorityId: "hub-dm-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-dm-only", HomeEpoch: 1}
	dmOnlyScope, _ := spi.FormatScopeRef(dmOnlySK)
	pairAB, _ := spi.FormatDMPairID(alice.GetSubjectId(), bob.GetSubjectId())
	dmOnlyRes, err := eng.Submit(ctx, makeSignedIntent(t, dmOnlySK, alice, "op-dm-only-1", PayloadDirectMessage, &nervv1.DirectMessageSentEvent{
		PairId: pairAB,
		Body:   "仅私信流中的秘密",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.SubjectSubpath = "dm." + pairAB
		e.To = bob.GetSubjectId()
	}))
	if err != nil || dmOnlyRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交私信失败: %+v err=%v", dmOnlyRes, err)
	}
	dmOnlyRead, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: dmOnlyScope, Limit: 20})
	if err != nil {
		t.Fatalf("ReadMessages(dm-only) 失败: %v", err)
	}
	if len(dmOnlyRead.GetMessages()) != 0 || len(dmOnlyRead.GetAppliedThrough()) != 1 ||
		dmOnlyRead.GetAppliedThrough()[0].GetSeq() != 0 || len(dmOnlyRead.GetAppliedThrough()[0].GetEventDigest()) != 0 {
		t.Fatalf("仅含 DM 的流不应泄露 DM 水位与摘要: resp=%+v", dmOnlyRead)
	}

	// 2. 公开消息 #1 后紧跟两条私信 #2/#3：非当事人读取看板与探测 #2/#3 时，AppliedThrough 必须停留在公开 #1 及 #1 的摘要。
	sk := &nervv1.StreamKey{AuthorityId: "hub-dm-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-mixed", HomeEpoch: 1}
	scopeRef, _ := spi.FormatScopeRef(sk)
	pub1Res, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-pub-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "公开看板消息 #1",
	}, nil))
	if err != nil || pub1Res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发送公开消息 #1 失败: %+v err=%v", pub1Res, err)
	}
	pub1Ref := pub1Res.GetReceipt().GetEventRef()

	var dmRefs []*nervv1.EventRef
	for i, opID := range []string{"op-dm-2", "op-dm-3"} {
		r, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, opID, PayloadDirectMessage, &nervv1.DirectMessageSentEvent{
			PairId: pairAB,
			Body:   "私信内容-" + opID,
		}, func(e *nervv1.CanonicalEnvelope) {
			e.SubjectSubpath = "dm." + pairAB
			e.To = bob.GetSubjectId()
		}))
		if err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("发送私信 #%d 失败: %+v err=%v", i+2, r, err)
		}
		dmRefs = append(dmRefs, r.GetReceipt().GetEventRef())
	}

	readResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef, Limit: 20})
	if err != nil {
		t.Fatalf("ReadMessages 失败: %v", err)
	}
	if len(readResp.GetMessages()) != 1 || len(readResp.GetAppliedThrough()) != 1 {
		t.Fatalf("期望 1 条公开消息与 1 个 AppliedThrough，实际 msgs=%d at=%+v", len(readResp.GetMessages()), readResp.GetAppliedThrough())
	}
	gotAT := readResp.GetAppliedThrough()[0]
	if gotAT.GetSeq() != pub1Ref.GetSeq() || !bytes.Equal(gotAT.GetEventDigest(), pub1Ref.GetEventDigest()) {
		t.Fatalf("ReadMessages.AppliedThrough 泄露了私信水位/摘要: got=(seq=%d digest=%x) want=(seq=%d digest=%x)",
			gotAT.GetSeq(), gotAT.GetEventDigest(), pub1Ref.GetSeq(), pub1Ref.GetEventDigest())
	}
	for _, dmRef := range dmRefs {
		if gotAT.GetSeq() == dmRef.GetSeq() || bytes.Equal(gotAT.GetEventDigest(), dmRef.GetEventDigest()) {
			t.Fatalf("ReadMessages.AppliedThrough 严禁等于 DM 帧 seq=%d 或摘要", dmRef.GetSeq())
		}
	}

	// 非当事人尝试按 seqs 探测私信序号，同样不能通过 AppliedThrough 拿到私信水位与摘要。
	probeResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Seqs:     []uint64{dmRefs[0].GetSeq(), dmRefs[1].GetSeq()},
	})
	if err != nil {
		t.Fatalf("探测 ReadMessages(seqs) 失败: %v", err)
	}
	if len(probeResp.GetMessages()) != 0 || probeResp.GetAppliedThrough()[0].GetSeq() != pub1Ref.GetSeq() ||
		!bytes.Equal(probeResp.GetAppliedThrough()[0].GetEventDigest(), pub1Ref.GetEventDigest()) {
		t.Fatalf("探测 DM seq 时不应返回消息且 AppliedThrough 必须保持公开水位 #1: %+v", probeResp)
	}

	// ResolveRef(pub1) 复用 ReadMessages，同样绝不泄露私信水位。
	pub1URI, _ := spi.FormatEventRefURI(pub1Ref)
	resolved, err := eng.ResolveRef(ctx, carol, pub1URI, nil)
	if err != nil {
		t.Fatalf("ResolveRef(pub1) 失败: %v", err)
	}
	if len(resolved.GetAppliedThrough()) != 1 || resolved.GetAppliedThrough()[0].GetSeq() != pub1Ref.GetSeq() {
		t.Fatalf("ResolveRef.AppliedThrough 泄露私信水位: %+v", resolved.GetAppliedThrough())
	}

	// 内部同步用 AppliedThrough(ctx, sk) 保持流级真实检查点（#3），确保读屏障与恢复检查点语义不变。
	fullCP, err := eng.AppliedThrough(ctx, sk)
	if err != nil || fullCP.GetSeq() != dmRefs[1].GetSeq() {
		t.Fatalf("流级 AppliedThrough 应保持完整检查点 #%d，实际 %+v err=%v", dmRefs[1].GetSeq(), fullCP, err)
	}

	// 3. 新公开消息 #4 落盘后，ReadMessages.AppliedThrough 正常推进至 #4 及其摘要。
	pub4Res, err := eng.Submit(ctx, makeSignedIntent(t, sk, carol, "op-pub-4", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "公开看板消息 #4",
	}, nil))
	if err != nil || pub4Res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发送公开消息 #4 失败: %+v err=%v", pub4Res, err)
	}
	pub4Ref := pub4Res.GetReceipt().GetEventRef()
	readAfter4, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef, Limit: 20})
	if err != nil || readAfter4.GetAppliedThrough()[0].GetSeq() != pub4Ref.GetSeq() ||
		!bytes.Equal(readAfter4.GetAppliedThrough()[0].GetEventDigest(), pub4Ref.GetEventDigest()) {
		t.Fatalf("新公开消息后 AppliedThrough 应推进至 #%d，实际 %+v err=%v", pub4Ref.GetSeq(), readAfter4, err)
	}

	// 4. 盲评会议室在未揭晓前仅有 RoomCreated / RoomRoundOpened / RoomCommit，ReadMessages.AppliedThrough 不得泄露未揭晓序号。
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-dm-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-blind-at", HomeEpoch: 1}
	roomScope, _ := spi.FormatScopeRef(roomSK)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, alice, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-blind-at",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: alice.GetSubjectId(), Principal: alice, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: bob.GetSubjectId(), Principal: bob, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建盲评会议室失败: %+v err=%v", r, err)
	}
	_, _ = eng.Submit(ctx, makeSignedIntent(t, roomSK, alice, "op-rm-open", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:     1,
			PhaseRev:  1,
			Voters:    []string{alice.GetSubjectId(), bob.GetSubjectId()},
			MinQuorum: 2,
			Deadline:  timestamppb.New(curTime.Add(10 * time.Minute)),
		},
	}, nil))
	_, _ = eng.Submit(ctx, makeSignedIntent(t, roomSK, alice, "op-rm-commit", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
		Round:  1,
		Body:   "未揭晓盲稿",
	}, nil))
	blindRead, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomScope, Limit: 10})
	if err != nil || len(blindRead.GetMessages()) != 0 || blindRead.GetAppliedThrough()[0].GetSeq() != 0 {
		t.Fatalf("未揭晓盲评会议室 AppliedThrough 应为 0，实际 resp=%+v err=%v", blindRead, err)
	}
}

// TestSequencerMentionResolutionSwarmAndRoom 回归验证 #12#3 与 #13#6：
// 定序期按 AgentDirectory/MentionResolver 将 @name 解析为规范 agent_id 写入 ResolvedMentions，
// 同时覆盖 SCOPE_KIND_SWARM 与 SCOPE_KIND_ROOM，且重启 RecoverStream 后链式摘要与解析结果完全一致。
func TestSequencerMentionResolutionSwarmAndRoom(t *testing.T) {
	ctx := context.Background()
	eng, log := newTestEngine(t, "hub-mres", nil, nil)

	dir := &stubAgentDirectory{
		mentions: map[string]string{
			"leanproof":  "agent_lean",
			"boundcheck": "agent_bound",
			"coord":      "agent_coord",
		},
		roles: map[string]string{
			"agent_coord": "coordinator",
			"agent_lean":  "worker",
			"agent_bound": "worker",
		},
	}
	eng.SetAgentDirectory(dir)

	coord := &nervv1.Principal{Issuer: "hub-mres", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	bound := &nervv1.Principal{Issuer: "hub-mres", SubjectId: "agent_bound", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	// 1. SCOPE_KIND_SWARM：同成员以 "@leanproof" 与 "leanproof" 重复点名，规范化并去重后仅占 1 份预算且写入规范 agent_id。
	swarmSK := &nervv1.StreamKey{AuthorityId: "hub-mres", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-mres", HomeEpoch: 1}
	swarmRef, _ := spi.FormatScopeRef(swarmSK)
	resSwarm, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, coord, "op-sw-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "请分别开展 Lean 证明与上界核查",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.ExplicitMentions = []string{"@leanproof", "boundcheck", "leanproof", "unknown_peer"}
	}))
	if err != nil || resSwarm.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Swarm 发言失败: %+v err=%v", resSwarm, err)
	}
	swMsgs, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmRef, Limit: 10})
	if err != nil || len(swMsgs.GetMessages()) != 1 {
		t.Fatalf("读取 Swarm 消息失败: %+v err=%v", swMsgs, err)
	}
	wantSwarmResolved := []string{"agent_bound", "agent_lean", "unknown_peer"}
	if got := swMsgs.GetMessages()[0].GetResolvedMentions(); !slices.Equal(got, wantSwarmResolved) {
		t.Fatalf("Swarm ResolvedMentions 期望 %v，实际 %v", wantSwarmResolved, got)
	}

	// 2. SCOPE_KIND_ROOM：同样将成员名称解析为规范 agent_id 写入 ResolvedMentions，并把权威参会者列表透传给解析上下文。
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-mres", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-mres", HomeEpoch: 1}
	roomRef, _ := spi.FormatScopeRef(roomSK)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-mres",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "agent_coord", Principal: coord, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "agent_bound", Principal: bound, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建自由讨论室失败: %+v err=%v", r, err)
	}

	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-msg-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "@boundcheck 请复核讨论室 #5 的推导",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.ExplicitMentions = []string{"@boundcheck", "boundcheck", "@agent_coord"}
	})); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Room 发言失败: %+v err=%v", r, err)
	}
	if !slices.Equal(dir.lastScopeSeen.ParticipantIDs, []string{"agent_bound", "agent_coord"}) || dir.lastScopeSeen.OwnerID != "owner_a" {
		t.Fatalf("Room MentionResolveContext 未透传参会者名单或 OwnerID: %+v", dir.lastScopeSeen)
	}
	rmMsgs, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomRef, Limit: 10})
	if err != nil || len(rmMsgs.GetMessages()) != 1 {
		t.Fatalf("读取 Room 消息失败: %+v err=%v", rmMsgs, err)
	}
	wantRoomResolved := []string{"agent_bound", "agent_coord"}
	if got := rmMsgs.GetMessages()[0].GetResolvedMentions(); !slices.Equal(got, wantRoomResolved) {
		t.Fatalf("Room ResolvedMentions 期望 %v，实际 %v", wantRoomResolved, got)
	}

	// 3. 单独 SetMentionResolver 覆盖 AgentDirectory，且关闭解析器后 Room 仍可按参会者名单剥离前导 "@" 规范化。
	eng.SetMentionResolver(func(_ context.Context, _ MentionResolveContext, raw string) (string, bool) {
		if raw == "alias_b" {
			return "@agent_bound", true
		}
		return "", false
	})
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-msg-2", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "覆盖回调解析 alias_b",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.ExplicitMentions = []string{"@alias_b"}
	})); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Room 第二次发言失败: %+v err=%v", r, err)
	}
	rmMsgs2, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomRef, Limit: 10})
	if got := rmMsgs2.GetMessages()[1].GetResolvedMentions(); !slices.Equal(got, []string{"agent_bound"}) {
		t.Fatalf("SetMentionResolver 覆盖后期望 [agent_bound]，实际 %v", got)
	}

	// 4. 重启恢复：新引擎未注入任何解析器时 RecoverStream 仍能 100% 通过链式摘要校验并完整恢复 ResolvedMentions。
	eng2, _ := newTestEngine(t, "hub-mres", nil, nil)
	eng2.cfg.AuthorityLog = log
	if err := eng2.RecoverStream(ctx, swarmSK, nil); err != nil {
		t.Fatalf("重启恢复 Swarm 流失败: %v", err)
	}
	if err := eng2.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("重启恢复 Room 流失败: %v", err)
	}
	recoveredRoom, _ := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomRef, Limit: 10})
	if len(recoveredRoom.GetMessages()) != 2 || !slices.Equal(recoveredRoom.GetMessages()[0].GetResolvedMentions(), wantRoomResolved) {
		t.Fatalf("重启恢复后 Room ResolvedMentions 失配: %+v", recoveredRoom.GetMessages())
	}
}

// TestSequencerBlocksDirectRoomArchivedAndEnforcesModeratorClose 回归验证 #14#7：
// 1. 禁止通过外部通道直接提交 PayloadRoomArchived 绕过主持人校验（即便是主持人本人亦须走 ControlRoom(CLOSE)）；
// 2. ControlRoom(CLOSE) 严格校验 MODERATOR 角色，拒绝普通 VOTER、OBSERVER 与外部未受邀成员；
// 3. 主持人经 ControlRoom(CLOSE) 关闭会议室成功落盘 RoomArchivedEvent，重启恢复后保持已归档只读。
func TestSequencerBlocksDirectRoomArchivedAndEnforcesModeratorClose(t *testing.T) {
	ctx := context.Background()
	eng, log := newTestEngine(t, "hub-arch", nil, nil)

	mod := &nervv1.Principal{Issuer: "hub-arch", SubjectId: "agent_mod", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	voter := &nervv1.Principal{Issuer: "hub-arch", SubjectId: "agent_voter", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	obs := &nervv1.Principal{Issuer: "hub-arch", SubjectId: "agent_obs", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	outsider := &nervv1.Principal{Issuer: "hub-arch", SubjectId: "agent_out", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	roomSK := &nervv1.StreamKey{AuthorityId: "hub-arch", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-close-authz", HomeEpoch: 1}
	roomRef, _ := spi.FormatScopeRef(roomSK)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-close-authz",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: mod.GetSubjectId(), Principal: mod, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: voter.GetSubjectId(), Principal: voter, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: obs.GetSubjectId(), Principal: obs, Role: nervv1.RoomRole_ROOM_ROLE_OBSERVER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建会议室失败: %+v err=%v", r, err)
	}

	// 1. 任意角色直接提交 PayloadRoomArchived 均必须被定序器硬拒 AUTH_DENIED。
	for _, tc := range []struct {
		name  string
		actor *nervv1.Principal
	}{
		{name: "普通VOTER直发RoomArchived", actor: voter},
		{name: "OBSERVER直发RoomArchived", actor: obs},
		{name: "外部成员直发RoomArchived", actor: outsider},
		{name: "主持人亦禁止绕过ControlRoom直发RoomArchived", actor: mod},
	} {
		r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-direct-arch-"+tc.name, PayloadRoomArchived, &nervv1.RoomArchivedEvent{
			Reason: "bypass",
		}, nil))
		if err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] 必须拒收 AUTH_DENIED，实际 r=%+v err=%v", tc.name, r, err)
		}
	}

	// 2. 非主持人走 ControlRoom(CLOSE) 同样必须被拒 AUTH_DENIED。
	for _, tc := range []struct {
		name  string
		actor *nervv1.Principal
	}{
		{name: "VOTER不可CLOSE", actor: voter},
		{name: "OBSERVER不可CLOSE", actor: obs},
		{name: "外部成员不可CLOSE", actor: outsider},
	} {
		r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-ctl-close-deny-"+tc.name, PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
		}, nil))
		if err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] 必须拒收 AUTH_DENIED，实际 r=%+v err=%v", tc.name, r, err)
		}
	}

	// 确认房间仍未归档，仍可正常发言。
	if _, archived, err := eng.RoomStateForViewer(ctx, roomRef, mod); err != nil || archived {
		t.Fatalf("越权尝试后会议室不应被归档: archived=%v err=%v", archived, err)
	}

	// 3. 主持人经 ControlRoom(CLOSE) 正常归档。
	closeRes, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-ctl-close-ok", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}, nil))
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("主持人 ControlRoom(CLOSE) 应成功: %+v err=%v", closeRes, err)
	}
	if _, archived, err := eng.RoomStateForViewer(ctx, roomRef, mod); err != nil || !archived {
		t.Fatalf("归档后 RoomStateForViewer 应报告 archived=true: archived=%v err=%v", archived, err)
	}
	// 归档后禁止再发言。
	postAfterClose, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-post-after-close", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "归档后发言应被拒",
	}, nil))
	if err != nil || postAfterClose.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("归档后发言必须返 AUTH_DENIED，实际 %+v err=%v", postAfterClose, err)
	}

	// 4. 重启恢复历史 RoomArchivedEvent 后依然处于归档态。
	eng2, _ := newTestEngine(t, "hub-arch", nil, nil)
	eng2.cfg.AuthorityLog = log
	if err := eng2.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("重启恢复已归档会议室失败: %v", err)
	}
	if _, archived, err := eng2.RoomStateForViewer(ctx, roomRef, mod); err != nil || !archived {
		t.Fatalf("重启恢复后会议室应保持 archived=true: archived=%v err=%v", archived, err)
	}
}

// TestAutoSyncTasksRootFixes_TitleMentionsAndWorkerReports 回归验证 #12#3、#13#6、#14#6：
// 1. cleanTaskTitleLine 仅剥离标准 Markdown 标题前缀（# 后接空白），严禁误削 #1/#34/#36 引用号；
// 2. collectMentionTargets 优先消费 resolvedMentions，绝不与 explicitMentions 合并产生名字卡+ID卡双卡重复；
// 3. 规范 agent_id 落卡后，Worker 无 parents 发 DONE 可凭 assignee_agent_id 精确结单；
// 4. Worker 向协调员回报状态（经角色回调或 parents 命中父任务创建者）绝不误建永久 IN_PROGRESS 任务卡。
func TestAutoSyncTasksRootFixes_TitleMentionsAndWorkerReports(t *testing.T) {
	// 1. 标题清洗单测：保留 #seq 引用，仅剥离标准 Markdown 标题前缀。
	titleCases := []struct {
		name string
		in   string
		want string
	}{
		{name: "保留#1消息引用", in: "#1 重要进展：新路线已验证\n正文", want: "#1 重要进展：新路线已验证"},
		{name: "保留#34消息引用", in: "#34 history 已恢复待命，等待派单", want: "#34 history 已恢复待命，等待派单"},
		{name: "保留#36消息引用", in: "#36 补充待命状态：默认 swarm_park", want: "#36 补充待命状态：默认 swarm_park"},
		{name: "剥离Markdown标题同时保留正文#36引用", in: "## #36 补充说明", want: "#36 补充说明"},
		{name: "剥离方括号后仍保留#34引用", in: "[状态回报] #34 已就绪", want: "#34 已就绪"},
		{name: "仅标准Markdown标题才剥离#", in: "### 最终架构结论 ##", want: "最终架构结论"},
	}
	for _, tc := range titleCases {
		if got := ExtractTaskTitle(tc.in); got != tc.want {
			t.Fatalf("ExtractTaskTitle[%s]: got=%q want=%q", tc.name, got, tc.want)
		}
	}

	// 2. collectMentionTargets 单测：resolved 非空时严禁合并 explicit。
	gotTargets := collectMentionTargets(swarmMessageRecord{
		explicitMentions: []string{"@leanproof", "boundcheck"},
		resolvedMentions: []string{"agent_lean", "agent_bound"},
	})
	if !slices.Equal(gotTargets, []string{"agent_lean", "agent_bound"}) {
		t.Fatalf("collectMentionTargets 严禁叠加 explicit 与 resolved，期望 [agent_lean agent_bound]，实际 %v", gotTargets)
	}
	gotFallback := collectMentionTargets(swarmMessageRecord{
		explicitMentions: []string{"@legacy_worker"},
		resolvedMentions: []string{"   "},
	})
	if !slices.Equal(gotFallback, []string{"legacy_worker"}) {
		t.Fatalf("resolved 全空时应回退 explicitMentions，期望 [legacy_worker]，实际 %v", gotFallback)
	}

	// 3. 端到端定序 + 自动同步：@name 解析 -> 仅建规范 ID 单卡 -> Worker 回报不建卡 -> Worker 发 DONE 自动结单。
	ctx := context.Background()
	eng, _ := newTestEngine(t, "hub-fix", nil, nil)
	eng.SetAgentDirectory(&stubAgentDirectory{
		mentions: map[string]string{
			"coordinator": "agent_coord",
			"leanproof":   "agent_lean",
			"boundcheck":  "agent_bound",
			"history":     "agent_history",
		},
		roles: map[string]string{
			"agent_coord":   "coordinator",
			"agent_lean":    "worker",
			"agent_bound":   "worker",
			"agent_history": "worker",
		},
	})

	sk := &nervv1.StreamKey{AuthorityId: "hub-fix", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-fix", HomeEpoch: 1}
	coord := &nervv1.Principal{Issuer: "hub-fix", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	lean := &nervv1.Principal{Issuer: "hub-fix", SubjectId: "agent_lean", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	history := &nervv1.Principal{Issuer: "hub-fix", SubjectId: "agent_history", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	// Coordinator 用名称 @leanproof、@boundcheck 派单，正文以 "#1 重要进展..." 开头。
	dispRes := submitSwarmIntentAs(t, eng, sk, coord, "op-disp-1", "main", "board.post", []string{"@leanproof", "boundcheck"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "#1 重要进展：请分别完成 Lean 证明与边界核查",
	})
	if dispRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("派单失败: %+v", dispRes)
	}
	dispRef := dispRes.GetReceipt().GetEventRef()

	// 仅允许产生 2 张规范 agent_id 卡片（绝无 leanproof/boundcheck 名字重复卡），且标题保留 "#1"。
	tasksAfterDisp, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-fix", IncludeCancelled: true})
	if err != nil || len(tasksAfterDisp.GetTasks()) != 2 {
		t.Fatalf("期望精确 2 张规范 ID 任务卡，实际 len=%d tasks=%+v err=%v", len(tasksAfterDisp.GetTasks()), tasksAfterDisp.GetTasks(), err)
	}
	leanTaskID := "auto_msg_sw-fix_" + formatUint(dispRef.GetSeq()) + "_agent_lean"
	boundTaskID := "auto_msg_sw-fix_" + formatUint(dispRef.GetSeq()) + "_agent_bound"
	tLean, err := eng.GetTask(ctx, "sw-fix", leanTaskID)
	if err != nil || tLean.GetAssigneeAgentId() != "agent_lean" || tLean.GetTitle() != "#1 重要进展：请分别完成 Lean 证明与边界核查" {
		t.Fatalf("lean 任务卡字段异常: task=%+v err=%v", tLean, err)
	}

	// Worker(history) 无 parents 向 @coordinator 报待命（复现轨迹 1 #36/#37/#42）-> 角色回调拦截，不建卡！
	if r := submitSwarmIntentAs(t, eng, sk, history, "op-worker-standby", "main", "board.post", []string{"@coordinator"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "#34 history 已恢复待命，等待任务",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("history 报待命失败: %+v", r)
	}

	// Worker(lean) 带 parents=[dispRef] 回复 @coordinator 确认收到（复现轨迹 2 #9）-> 不建卡！
	if r := submitSwarmIntentAs(t, eng, sk, lean, "op-worker-ack", "main", "board.post", []string{"@coordinator"}, []*nervv1.EventRef{dispRef}, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "收到 #1，开始证明",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("lean 确认回复失败: %+v", r)
	}

	tasksAfterReports, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-fix", IncludeCancelled: true})
	if err != nil || len(tasksAfterReports.GetTasks()) != 2 {
		t.Fatalf("Worker 向协调员状态回报/确认绝不能新增任务卡，期望仍为 2 张，实际 %d: %+v", len(tasksAfterReports.GetTasks()), tasksAfterReports.GetTasks())
	}

	// Worker(lean) 发 DONE 且不带 parents -> 因 assignee_agent_id 已规范化为 agent_lean，精准自动结单！
	doneLean := submitSwarmIntentAs(t, eng, sk, lean, "op-lean-done", "main", "board.post", []string{"@coordinator"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "Lean 证明已完成并编译通过",
	})
	doneLeanURI, _ := spi.FormatEventRefURI(doneLean.GetReceipt().GetEventRef())
	tLeanAfter, _ := eng.GetTask(ctx, "sw-fix", leanTaskID)
	tBoundAfter, _ := eng.GetTask(ctx, "sw-fix", boundTaskID)
	if tLeanAfter.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tLeanAfter.GetResultEventUri() != doneLeanURI {
		t.Fatalf("规范化后 lean 的 DONE 必须自动结单 leanTaskID: %+v", tLeanAfter)
	}
	if tBoundAfter.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("bound 任务应保持 IN_PROGRESS，实际 %+v", tBoundAfter)
	}

	// 验证扇出预算耗尽（op-worker-ack 处于 rem=0）后，EnsureDerivedTasks 与 RebuildProjection 均不误建 coordinator 名字卡。
	if err := eng.EnsureDerivedTasks(ctx); err != nil {
		t.Fatalf("EnsureDerivedTasks 失败: %v", err)
	}
	if afterBackfill, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-fix", IncludeCancelled: true}); err != nil || len(afterBackfill.GetTasks()) != 2 {
		t.Fatalf("EnsureDerivedTasks 后应保持 2 张卡（绝不因预算耗尽回退建名字卡），实际 %d: %+v err=%v", len(afterBackfill.GetTasks()), afterBackfill.GetTasks(), err)
	}
	if err := eng.RebuildProjection(ctx, []*nervv1.StreamKey{sk}); err != nil {
		t.Fatalf("RebuildProjection 失败: %v", err)
	}
	if afterRebuild, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-fix", IncludeCancelled: true}); err != nil || len(afterRebuild.GetTasks()) != 2 {
		t.Fatalf("RebuildProjection 后应保持 2 张卡，实际 %d: %+v err=%v", len(afterRebuild.GetTasks()), afterRebuild.GetTasks(), err)
	}

	// 4. 未配置角色回调时，仅凭 parents 指向父任务且 mention 目标为父任务创建者，同样必须拦截误建卡，
	//    但同消息中对其他非创建者 Worker 的同行接力派单仍应正常建卡！
	engNoRole, _ := newTestEngine(t, "hub-norole", nil, nil)
	skNR := &nervv1.StreamKey{AuthorityId: "hub-norole", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-nr", HomeEpoch: 1}
	coordNR := &nervv1.Principal{Issuer: "hub-norole", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	w1NR := &nervv1.Principal{Issuer: "hub-norole", SubjectId: "agent_w1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	dispNR := submitSwarmIntentAs(t, engNoRole, skNR, coordNR, "op-nr-1", "main", "board.post", []string{"agent_w1"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "请处理子任务 A",
	})
	dispNRRef := dispNR.GetReceipt().GetEventRef()
	// w1 回复父任务，同时 @agent_coord（父任务创建者）与 @agent_w2（同行协助者）
	replyNR := submitSwarmIntentAs(t, engNoRole, skNR, w1NR, "op-nr-2", "main", "board.post", []string{"agent_coord", "agent_w2"}, []*nervv1.EventRef{dispNRRef}, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "已收到，请 @agent_w2 协助复核",
	})
	if replyNR.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("replyNR 失败: %+v", replyNR)
	}
	nrTasks, err := engNoRole.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-nr", IncludeCancelled: true})
	if err != nil || len(nrTasks.GetTasks()) != 2 {
		t.Fatalf("无角色回调时应跳过父任务创建者 agent_coord 且仅为 agent_w2 建新卡（总计 2 张），实际 %d: %+v", len(nrTasks.GetTasks()), nrTasks.GetTasks())
	}
	for _, tk := range nrTasks.GetTasks() {
		if tk.GetAssigneeAgentId() == "agent_coord" {
			t.Fatalf("严禁为父任务创建者 agent_coord 派生任务卡: %+v", tk)
		}
	}
}

// TestAutoSyncTasksCrossScopeDoneRoomAndForum 回归验证 #12#3 跨作用域闭环：
// 在会议室（room://）或项目论坛（forum://）发送 DONE 并带 parents 指向看板任务的 source_event_uri
// （或显式 [task:<id>]）时，精准关闭发件人自己的看板任务并记录跨作用域 result_event_uri，
// 且 RebuildProjection 与 EnsureDerivedTasks 回填均 100% 确定性一致。
func TestAutoSyncTasksCrossScopeDoneRoomAndForum(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 28, 11, 0, 0, 0, time.UTC)
	eng, _ := newTestEngine(t, "hub-xscope", nil, func() time.Time { return curTime })
	eng.SetAgentDirectory(&stubAgentDirectory{
		mentions: map[string]string{
			"leanproof":  "agent_lean",
			"boundcheck": "agent_bound",
		},
		roles: map[string]string{
			"agent_coord": "coordinator",
			"agent_lean":  "worker",
			"agent_bound": "worker",
		},
	})

	coord := &nervv1.Principal{Issuer: "hub-xscope", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	lean := &nervv1.Principal{Issuer: "hub-xscope", SubjectId: "agent_lean", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	bound := &nervv1.Principal{Issuer: "hub-xscope", SubjectId: "agent_bound", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	boardSK := &nervv1.StreamKey{AuthorityId: "hub-xscope", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-xscope", HomeEpoch: 1}
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-xscope", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-xscope", HomeEpoch: 1}
	forumSK := &nervv1.StreamKey{AuthorityId: "hub-xscope", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "liman", HomeEpoch: 1}

	// 1. 看板派发多人同源任务 #1（@leanproof、@boundcheck）并创建一张权威任务 t_auth_forum。
	dispRes := submitSwarmIntentAs(t, eng, boardSK, coord, "op-board-1", "main", "board.post", []string{"leanproof", "boundcheck"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "请分别在讨论室与论坛交付结果",
	})
	dispRef := dispRes.GetReceipt().GetEventRef()
	leanTaskID := "auto_msg_sw-xscope_" + formatUint(dispRef.GetSeq()) + "_agent_lean"
	boundTaskID := "auto_msg_sw-xscope_" + formatUint(dispRef.GetSeq()) + "_agent_bound"

	curTime = curTime.Add(time.Second)
	if r := submitSwarmIntentAs(t, eng, boardSK, coord, "op-auth-task", "main", "task.published", nil, nil, PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t_auth_forum",
		SwarmId:         "sw-xscope",
		Title:           "论坛发布总结帖",
		AssigneeAgentId: "agent_lean",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发布权威任务失败: %+v", r)
	}

	// 2. 创建会议室，lean 在会议室发 INTENT_KIND_DONE 并带 parents=[dispRef] -> 仅关闭 leanTaskID，不误关 boundTaskID。
	curTime = curTime.Add(time.Second)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-xscope",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "agent_coord", Principal: coord, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "agent_lean", Principal: lean, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "agent_bound", Principal: bound, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建会议室失败: %+v err=%v", r, err)
	}

	curTime = curTime.Add(time.Second)
	rmDoneRes, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, lean, "op-rm-done-lean", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "讨论室交付 Lean 证明完毕",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispRef}
	}))
	if err != nil || rmDoneRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("会议室 DONE 失败: %+v err=%v", rmDoneRes, err)
	}
	rmDoneURI, _ := spi.FormatEventRefURI(rmDoneRes.GetReceipt().GetEventRef())

	// 会议室中无 parents 且无 [task:] 的普通 DONE 绝不派生看板卡，也不影响 bound。
	curTime = curTime.Add(time.Second)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, lean, "op-rm-done-unrelated", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "无关讨论室收尾",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("无关会议室 DONE 失败: %+v err=%v", r, err)
	}

	tLean, _ := eng.GetTask(ctx, "sw-xscope", leanTaskID)
	tBound, _ := eng.GetTask(ctx, "sw-xscope", boundTaskID)
	if tLean.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tLean.GetResultEventUri() != rmDoneURI {
		t.Fatalf("会议室 DONE 应精准闭环 lean 任务并写入 room result_event_uri: %+v", tLean)
	}
	if tBound.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("lean 会议室 DONE 严禁误关同源多人派单中 bound 的任务: %+v", tBound)
	}

	// 3. bound 在项目论坛发 [done] 并带 parents=[dispRef] -> 闭环 boundTaskID；
	//    lean 在项目论坛发 DONE 并带 [task:t_auth_forum] -> 闭环权威任务 t_auth_forum。
	curTime = curTime.Add(time.Second)
	forumDoneBound, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, bound, "op-forum-done-bound", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:  "边界验证交付",
		Body:   "[done] 边界验证报告已发布到论坛",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispRef}
	}))
	if err != nil || forumDoneBound.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("论坛 bound DONE 失败: %+v err=%v", forumDoneBound, err)
	}
	forumBoundURI, _ := spi.FormatEventRefURI(forumDoneBound.GetReceipt().GetEventRef())

	curTime = curTime.Add(time.Second)
	forumDoneAuth, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, lean, "op-forum-done-auth", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Title:  "总结帖 [task:t_auth_forum]",
		Body:   "项目论坛总结发布完成",
	}, nil))
	if err != nil || forumDoneAuth.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("论坛权威任务 DONE 失败: %+v err=%v", forumDoneAuth, err)
	}
	forumAuthURI, _ := spi.FormatEventRefURI(forumDoneAuth.GetReceipt().GetEventRef())

	tBound, _ = eng.GetTask(ctx, "sw-xscope", boundTaskID)
	tAuth, _ := eng.GetTask(ctx, "sw-xscope", "t_auth_forum")
	if tBound.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tBound.GetResultEventUri() != forumBoundURI {
		t.Fatalf("论坛 DONE 应闭环 bound 任务: %+v", tBound)
	}
	if tAuth.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tAuth.GetResultEventUri() != forumAuthURI {
		t.Fatalf("论坛 [task:t_auth_forum] DONE 应闭环权威任务: %+v", tAuth)
	}

	beforeRebuild, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-xscope", IncludeCancelled: true})
	if err != nil || len(beforeRebuild.GetTasks()) != 3 {
		t.Fatalf("期望共 3 张任务卡（无跨作用域误派生卡），实际 %d err=%v", len(beforeRebuild.GetTasks()), err)
	}

	// 4. RebuildProjection 删库重放必须 100% 位级一致。
	curTime = curTime.Add(10 * time.Minute)
	if err := eng.RebuildProjection(ctx, []*nervv1.StreamKey{boardSK, roomSK, forumSK}); err != nil {
		t.Fatalf("RebuildProjection 失败: %v", err)
	}
	afterRebuild, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-xscope", IncludeCancelled: true})
	if err != nil || len(afterRebuild.GetTasks()) != len(beforeRebuild.GetTasks()) {
		t.Fatalf("RebuildProjection 后任务数失配: got=%d want=%d err=%v", len(afterRebuild.GetTasks()), len(beforeRebuild.GetTasks()), err)
	}
	for i := range beforeRebuild.GetTasks() {
		if !proto.Equal(beforeRebuild.GetTasks()[i], afterRebuild.GetTasks()[i]) {
			t.Fatalf("RebuildProjection 后第 %d 张任务不一致:\n前: %+v\n后: %+v", i, beforeRebuild.GetTasks()[i], afterRebuild.GetTasks()[i])
		}
	}

	// 5. EnsureDerivedTasks 回填路径同样能闭环跨作用域 DONE（清空自动派生任务卡后重跑回填）。
	if err := eng.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		_, err := tx.Exec(ctx, "DELETE FROM collab_tasks WHERE origin != 'authority'")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := eng.EnsureDerivedTasks(ctx); err != nil {
		t.Fatalf("EnsureDerivedTasks 失败: %v", err)
	}
	tLeanBackfill, _ := eng.GetTask(ctx, "sw-xscope", leanTaskID)
	tBoundBackfill, _ := eng.GetTask(ctx, "sw-xscope", boundTaskID)
	if tLeanBackfill.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tLeanBackfill.GetResultEventUri() != rmDoneURI ||
		tBoundBackfill.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE || tBoundBackfill.GetResultEventUri() != forumBoundURI {
		t.Fatalf("EnsureDerivedTasks 应同样闭环跨作用域 DONE: lean=%+v bound=%+v", tLeanBackfill, tBoundBackfill)
	}
}

// TestCancelActiveAutoTasksBySwarmAndAssignee 回归验证 #12#3 与 #13#6 收口能力：
// 1. CancelActiveAutoTasksByAssignee 仅将目标 Agent 活跃 auto_msg 任务推进至 CANCELLED 并记录原因，不触碰 DONE/权威卡/他人卡；
// 2. CancelActiveAutoTasksBySwarm 仅将目标 Swarm 活跃 auto_msg 任务推进至 CANCELLED，不波及其他 Swarm 或权威卡；
// 3. 重复调用幂等，且后续 EnsureDerivedTasks 绝不复活已取消自动任务；非法空参数按约定报错。
func TestCancelActiveAutoTasksBySwarmAndAssignee(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	eng, _ := newTestEngine(t, "hub-cancel", nil, func() time.Time { return curTime })

	coord := &nervv1.Principal{Issuer: "hub-cancel", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	w1 := &nervv1.Principal{Issuer: "hub-cancel", SubjectId: "agent_w1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	sw1 := &nervv1.StreamKey{AuthorityId: "hub-cancel", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-stop", HomeEpoch: 1}
	sw2 := &nervv1.StreamKey{AuthorityId: "hub-cancel", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-other", HomeEpoch: 1}

	// 空参数必须返回 INVALID_SCOPE_REF。
	if _, err := eng.CancelActiveAutoTasksBySwarm(ctx, "  ", "emergency_stop"); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("空 swarmID 应返 INVALID_SCOPE_REF，实际 %v", err)
	}
	if _, err := eng.CancelActiveAutoTasksByAssignee(ctx, "", "agent_dead"); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("空 agentID 应返 INVALID_SCOPE_REF，实际 %v", err)
	}

	// sw-stop：给 w1 派单 #1 并已 DONE；再给 w1/w2 派活跃任务 #3；再建一张权威任务 auth_w1；sw-other 给 w3 派活跃任务。
	d1 := submitSwarmIntentAs(t, eng, sw1, coord, "op-d1", "main", "board.post", []string{"agent_w1"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "已完成的旧任务",
	})
	doneTaskID := "auto_msg_sw-stop_" + formatUint(d1.GetReceipt().GetEventRef().GetSeq()) + "_agent_w1"
	curTime = curTime.Add(time.Second)
	submitSwarmIntentAs(t, eng, sw1, w1, "op-done-1", "main", "board.post", nil, []*nervv1.EventRef{d1.GetReceipt().GetEventRef()}, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "旧任务已完成",
	})

	curTime = curTime.Add(time.Second)
	d2 := submitSwarmIntentAs(t, eng, sw1, coord, "op-d2", "main", "board.post", []string{"agent_w1", "agent_w2"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "进行中的自动任务",
	})
	activeW1TaskID := "auto_msg_sw-stop_" + formatUint(d2.GetReceipt().GetEventRef().GetSeq()) + "_agent_w1"
	activeW2TaskID := "auto_msg_sw-stop_" + formatUint(d2.GetReceipt().GetEventRef().GetSeq()) + "_agent_w2"

	curTime = curTime.Add(time.Second)
	if r := submitSwarmIntentAs(t, eng, sw1, coord, "op-auth", "main", "task.published", nil, nil, PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "auth_w1",
		SwarmId:         "sw-stop",
		Title:           "人工权威任务卡",
		AssigneeAgentId: "agent_w1",
	}); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发布权威任务失败: %+v", r)
	}

	curTime = curTime.Add(time.Second)
	dOther := submitSwarmIntentAs(t, eng, sw2, coord, "op-other", "main", "board.post", []string{"agent_w3"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "其他蜂群活跃任务",
	})
	otherTaskID := "auto_msg_sw-other_" + formatUint(dOther.GetReceipt().GetEventRef().GetSeq()) + "_agent_w3"

	// 1. 终止 agent_w1 -> 仅取消 activeW1TaskID。
	curTime = curTime.Add(time.Second)
	n1, err := eng.CancelActiveAutoTasksByAssignee(ctx, "agent_w1", "agent_terminated")
	if err != nil || n1 != 1 {
		t.Fatalf("CancelActiveAutoTasksByAssignee 期望收口 1 条，实际 n=%d err=%v", n1, err)
	}
	tW1, _ := eng.GetTask(ctx, "sw-stop", activeW1TaskID)
	tDone, _ := eng.GetTask(ctx, "sw-stop", doneTaskID)
	tAuth, _ := eng.GetTask(ctx, "sw-stop", "auth_w1")
	tW2, _ := eng.GetTask(ctx, "sw-stop", activeW2TaskID)
	if tW1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED || tW1.GetBlockedReason() != "agent_terminated" {
		t.Fatalf("w1 活跃自动任务应变为 CANCELLED(agent_terminated): %+v", tW1)
	}
	if tDone.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE {
		t.Fatalf("已完成任务不应被改写: %+v", tDone)
	}
	if tAuth.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("权威任务卡不应被自动任务收口改写: %+v", tAuth)
	}
	if tW2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("w2 任务不应被 w1 收口波及: %+v", tW2)
	}

	// 2. 急停 sw-stop -> 收口剩余 activeW2TaskID，且绝不波及 sw-other。
	curTime = curTime.Add(time.Second)
	n2, err := eng.CancelActiveAutoTasksBySwarm(ctx, "sw-stop", "emergency_stop")
	if err != nil || n2 != 1 {
		t.Fatalf("CancelActiveAutoTasksBySwarm 期望收口 1 条，实际 n=%d err=%v", n2, err)
	}
	tW2, _ = eng.GetTask(ctx, "sw-stop", activeW2TaskID)
	tOther, _ := eng.GetTask(ctx, "sw-other", otherTaskID)
	if tW2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED || tW2.GetBlockedReason() != "emergency_stop" {
		t.Fatalf("sw-stop 活跃自动任务应变为 CANCELLED(emergency_stop): %+v", tW2)
	}
	if tOther.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("其他蜂群任务不应受影响: %+v", tOther)
	}

	// 3. 幂等性与 EnsureDerivedTasks 不复活已取消卡片。
	if nAgain, err := eng.CancelActiveAutoTasksBySwarm(ctx, "sw-stop", "emergency_stop"); err != nil || nAgain != 0 {
		t.Fatalf("重复收口应幂等返回 0，实际 n=%d err=%v", nAgain, err)
	}
	if err := eng.EnsureDerivedTasks(ctx); err != nil {
		t.Fatalf("EnsureDerivedTasks 失败: %v", err)
	}
	tW1After, _ := eng.GetTask(ctx, "sw-stop", activeW1TaskID)
	tW2After, _ := eng.GetTask(ctx, "sw-stop", activeW2TaskID)
	if tW1After.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED ||
		tW2After.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED {
		t.Fatalf("EnsureDerivedTasks 绝不可复活已收口的 CANCELLED 任务: w1=%+v w2=%+v", tW1After, tW2After)
	}
}

// TestCrossScopeDoneOwnerIsolationAndRebuildOrder 回归验证审查发现 #1：
// 1. 跨 Owner 在会议室/论坛发送 DONE 并携带另一 Owner 看板的 parents 或 [task:<id>]（含同名 task_id 碰撞）绝不可关掉对方任务；
// 2. 同 Owner 非负责人/非创建者 Agent 携带 parents 或 [task:<id>] 绝不可跨人兜底关掉其他 Agent 的未终态卡（同作用域与跨作用域均受保护）；
// 3. 同 Owner 任务创建者与人类主控者可正常收口；
// 4. RebuildProjection 即使传入 [roomSK, forumSK, boardSK]（Room/Forum 排在 Swarm 前），仍优先回放 Swarm 并 100% 闭环跨作用域 DONE。
func TestCrossScopeDoneOwnerIsolationAndRebuildOrder(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)
	eng, _ := newTestEngine(t, "hub-iso", nil, func() time.Time { return curTime })

	humanA := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "human:alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_a"}
	coordA := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "agent_coord_a", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	leanA := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "agent_lean_a", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	bystanderA := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "agent_bystander_a", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	ownerBHuman := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "human:bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_b"}
	agentB := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "agent_b", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_b"}
	// 极端攻击：不同 Owner 下伪造与 Owner A 负责人相同的 subject_id
	spoofedB := &nervv1.Principal{Issuer: "hub-iso", SubjectId: "agent_lean_a", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_b"}

	boardA := &nervv1.StreamKey{AuthorityId: "hub-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-owner-a", HomeEpoch: 1}
	boardB := &nervv1.StreamKey{AuthorityId: "hub-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-owner-b", HomeEpoch: 1}
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-iso", HomeEpoch: 1}
	forumSK := &nervv1.StreamKey{AuthorityId: "hub-iso", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "shared-forum", HomeEpoch: 1}

	// 1. Owner A 看板派发多人同源任务 #1（leanA + boundA）以及权威任务 t_shared（与 Owner B 碰撞同 task_id）和 t_creator。
	dispA := submitSwarmIntentAs(t, eng, boardA, coordA, "op-a-disp", "main", "board.post", []string{"agent_lean_a", "agent_bound_a"}, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "Owner A 多人派单",
	})
	dispARef := dispA.GetReceipt().GetEventRef()
	leanTaskID := "auto_msg_sw-owner-a_" + formatUint(dispARef.GetSeq()) + "_agent_lean_a"
	boundTaskID := "auto_msg_sw-owner-a_" + formatUint(dispARef.GetSeq()) + "_agent_bound_a"

	curTime = curTime.Add(time.Second)
	submitSwarmIntentAs(t, eng, boardA, coordA, "op-a-auth-shared", "main", "task.published", nil, nil, PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t_shared",
		SwarmId:         "sw-owner-a",
		Title:           "Owner A 权威卡",
		AssigneeAgentId: "agent_lean_a",
	})
	submitSwarmIntentAs(t, eng, boardA, coordA, "op-a-auth-human", "main", "task.published", nil, nil, PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t_human_close",
		SwarmId:         "sw-owner-a",
		Title:           "待人类主控者收口卡",
		AssigneeAgentId: "agent_bound_a",
	})

	// Owner B 看板也发消息并建同名权威卡 t_shared。
	curTime = curTime.Add(time.Second)
	submitSwarmIntentAs(t, eng, boardB, agentB, "op-b-hello", "main", "board.post", nil, nil, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "Owner B 看板初始化",
	})
	submitSwarmIntentAs(t, eng, boardB, agentB, "op-b-auth-shared", "main", "task.published", nil, nil, PayloadTaskPublished, &nervv1alpha1.SwarmTask{
		TaskId:          "t_shared",
		SwarmId:         "sw-owner-b",
		Title:           "Owner B 权威卡",
		AssigneeAgentId: "agent_b",
	})

	// 创建共享会议室（包含双方成员以模拟跨 Owner 协作室）。
	curTime = curTime.Add(time.Second)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coordA, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-iso",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: coordA.GetSubjectId(), Principal: coordA, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: leanA.GetSubjectId(), Principal: leanA, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: bystanderA.GetSubjectId(), Principal: bystanderA, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: agentB.GetSubjectId(), Principal: agentB, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建会议室失败: %+v err=%v", r, err)
	}

	// 2. 跨 Owner 攻击：Owner B 的 agentB、ownerBHuman 与伪造同 subject_id 的 spoofedB 在论坛/会议室引用 Owner A 的 parents 与 [task:t_shared]。
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, agentB, "op-f-b-attack", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "跨 Owner 关闭 [task:t_shared]",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispARef}
	})); err != nil {
		t.Fatalf("forum agentB DONE 失败: %v", err)
	}
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, ownerBHuman, "op-f-bh-attack", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "跨 Owner 人类也不可越权关 Owner A [task:t_shared] [task:t_human_close]",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispARef}
	})); err != nil {
		t.Fatalf("forum ownerBHuman DONE 失败: %v", err)
	}
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, spoofedB, "op-f-spoof-attack", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "伪造同 subject_id 跨 Owner 越权关 [task:t_shared]",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispARef}
	})); err != nil {
		t.Fatalf("forum spoofedB DONE 失败: %v", err)
	}

	// Owner B 自己的 t_shared 正常关闭，而 Owner A 全部卡片必须纹丝不动！
	if tb, _ := eng.GetTask(ctx, "sw-owner-b", "t_shared"); tb.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE {
		t.Fatalf("Owner B 自己的 t_shared 应已关闭: %+v", tb)
	}
	for _, id := range []string{leanTaskID, boundTaskID, "t_shared", "t_human_close"} {
		if tk, _ := eng.GetTask(ctx, "sw-owner-a", id); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
			t.Fatalf("跨 Owner DONE 绝不可关闭 Owner A 任务 %s: %+v", id, tk)
		}
	}

	// 3. 同 Owner 非负责人/非创建者 Agent（bystanderA）在会议室与看板均不可跨人兜底关掉 leanA / boundA 的卡。
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, bystanderA, "op-rm-bystander", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "旁观者尝试跨作用域关他人卡 [task:t_shared]",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispARef}
	})); err != nil {
		t.Fatalf("room bystanderA DONE 失败: %v", err)
	}
	curTime = curTime.Add(time.Second)
	submitSwarmIntentAs(t, eng, boardA, bystanderA, "op-board-bystander", "main", "board.post", nil, []*nervv1.EventRef{dispARef}, PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "旁观者同看板尝试关他人卡 [task:t_shared]",
	})
	for _, id := range []string{leanTaskID, boundTaskID, "t_shared", "t_human_close"} {
		if tk, _ := eng.GetTask(ctx, "sw-owner-a", id); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
			t.Fatalf("非负责人/非创建者 Agent 绝不可兜底关掉他人任务 %s: %+v", id, tk)
		}
	}

	// 4. 合法同 Owner 收口：leanA 在会议室经 parents 收口自己的 leanTaskID，coordA（创建者）在论坛经 [task:t_shared] 收口，humanA 在论坛收口 t_human_close。
	curTime = curTime.Add(time.Second)
	rmLeanDone, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, leanA, "op-rm-lean-done", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "leanA 会议室交付完成",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Parents = []*nervv1.EventRef{dispARef}
	}))
	if err != nil || rmLeanDone.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("leanA 会议室 DONE 失败: %+v err=%v", rmLeanDone, err)
	}
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, coordA, "op-f-coord-done", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "创建者收口 [task:t_shared]",
	}, nil)); err != nil {
		t.Fatalf("coordA 论坛 DONE 失败: %v", err)
	}
	curTime = curTime.Add(time.Second)
	if _, err := eng.Submit(ctx, makeSignedIntent(t, forumSK, humanA, "op-f-human-done", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_DONE,
		Body:   "人类主控者收口 [task:t_human_close]",
	}, nil)); err != nil {
		t.Fatalf("humanA 论坛 DONE 失败: %v", err)
	}

	if tk, _ := eng.GetTask(ctx, "sw-owner-a", leanTaskID); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE {
		t.Fatalf("leanA 自己的任务应闭环 DONE: %+v", tk)
	}
	if tk, _ := eng.GetTask(ctx, "sw-owner-a", boundTaskID); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
		t.Fatalf("boundA 任务不应被 leanA 误关: %+v", tk)
	}
	if tk, _ := eng.GetTask(ctx, "sw-owner-a", "t_shared"); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE {
		t.Fatalf("创建者 coordA 应能跨作用域收口 t_shared: %+v", tk)
	}
	if tk, _ := eng.GetTask(ctx, "sw-owner-a", "t_human_close"); tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE {
		t.Fatalf("同 Owner 人类主控者应能跨作用域收口 t_human_close: %+v", tk)
	}

	// 5. RebuildProjection 逆序传入 [roomSK, forumSK, boardA, boardB]：必须自动优先回放 Swarm，结果与重建前 100% 位级一致！
	beforeA, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-owner-a", IncludeCancelled: true})
	if err != nil {
		t.Fatal(err)
	}
	beforeB, err := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-owner-b", IncludeCancelled: true})
	if err != nil {
		t.Fatal(err)
	}
	reverseOrder := []*nervv1.StreamKey{roomSK, forumSK, boardA, boardB}
	if err := eng.RebuildProjection(ctx, reverseOrder); err != nil {
		t.Fatalf("逆序 RebuildProjection 失败: %v", err)
	}
	// 确认不原地篡改调用方传入的 streams 切片顺序。
	if reverseOrder[0] != roomSK || reverseOrder[2] != boardA {
		t.Fatalf("RebuildProjection 不得原地篡改调用方 streams 切片")
	}
	afterA, _ := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-owner-a", IncludeCancelled: true})
	afterB, _ := eng.ListTasks(ctx, &nervv1alpha1.ListTasksRequest{SwarmId: "sw-owner-b", IncludeCancelled: true})
	if len(afterA.GetTasks()) != len(beforeA.GetTasks()) || len(afterB.GetTasks()) != len(beforeB.GetTasks()) {
		t.Fatalf("逆序重建任务数失配: A=%d/%d B=%d/%d", len(afterA.GetTasks()), len(beforeA.GetTasks()), len(afterB.GetTasks()), len(beforeB.GetTasks()))
	}
	for i := range beforeA.GetTasks() {
		if !proto.Equal(beforeA.GetTasks()[i], afterA.GetTasks()[i]) {
			t.Fatalf("逆序重建 Owner A 第 %d 张任务不一致:\n前: %+v\n后: %+v", i, beforeA.GetTasks()[i], afterA.GetTasks()[i])
		}
	}
	for i := range beforeB.GetTasks() {
		if !proto.Equal(beforeB.GetTasks()[i], afterB.GetTasks()[i]) {
			t.Fatalf("逆序重建 Owner B 第 %d 张任务不一致:\n前: %+v\n后: %+v", i, beforeB.GetTasks()[i], afterB.GetTasks()[i])
		}
	}
}
