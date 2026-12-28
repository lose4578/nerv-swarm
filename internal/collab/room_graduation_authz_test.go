package collab

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func TestSequencerGraduationRefURIsNormalizationAndRestartDedup(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	eng1, log := newTestEngine(t, "hub-1", nil, func() time.Time { return now })

	coord := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	worker := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-worker", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}

	roomSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-grad-norm", HomeEpoch: 1}
	roomURI, _ := spi.FormatScopeRef(roomSK)
	forumSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "proj-alpha", HomeEpoch: 1}
	forumURI, _ := spi.FormatScopeRef(forumSK)

	// 1. Agent 创建 free_floor 会议室并发两条讨论消息（seq=2, seq=3）。
	if r, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-grad-norm",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "agent-coord", Principal: coord, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "agent-worker", Principal: worker, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建会议室失败: %+v err=%v", r, err)
	}
	m2, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-m2", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "讨论要点一：采用规范事件 URI",
	}, nil))
	if err != nil || m2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发送消息 #2 失败: %+v err=%v", m2, err)
	}
	m3, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, worker, "op-m3", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "讨论要点二：重启后恢复毕业去重记录",
	}, nil))
	if err != nil || m3.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("发送消息 #3 失败: %+v err=%v", m3, err)
	}

	// 2. 携带混合 IncludedRefs（完整 EventRef + 纯序号相对 EventRef）毕业至项目论坛。
	gradReqWithRefs := &nervv1.ControlRoomRequest{
		RoomScopeRef:   roomURI,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: forumURI,
		SummaryTitle:   "规范引用毕业帖",
		SummaryBody:    "跨流毕业正文：已保留规范事件引用",
		IncludedRefs: []*nervv1.EventRef{
			m2.GetReceipt().GetEventRef(),
			{Seq: m3.GetReceipt().GetEventRef().GetSeq()}, // 纯序号相对引用
		},
	}
	if r, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-grad-refs", PayloadRoomRevealReq, gradReqWithRefs, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("带 IncludedRefs 毕业失败: %+v err=%v", r, err)
	}

	// 3. 空 IncludedRefs 毕业：回退保留会议室 scopeRef。
	gradReqEmpty := &nervv1.ControlRoomRequest{
		RoomScopeRef:   roomURI,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: forumURI,
		SummaryTitle:   "空引用回退毕业帖",
		SummaryBody:    "无显式 IncludedRefs 时保留 room scopeRef",
	}
	if r, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-grad-empty", PayloadRoomRevealReq, gradReqEmpty, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("空 IncludedRefs 毕业失败: %+v err=%v", r, err)
	}

	forumRead, err := eng1.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: forumURI, Limit: 10})
	if err != nil || len(forumRead.GetMessages()) != 2 {
		t.Fatalf("目标论坛应产出 2 篇毕业帖，实际 %d err=%v", len(forumRead.GetMessages()), err)
	}
	wantURI2 := roomURI + "/2"
	wantURI3 := roomURI + "/3"
	if got := forumRead.GetMessages()[0].GetRefUris(); !slices.Equal(got, []string{wantURI2, wantURI3}) {
		t.Fatalf("第 1 篇毕业帖 RefUris 期望 [%s %s]，实际 %v", wantURI2, wantURI3, got)
	}
	if got := forumRead.GetMessages()[1].GetRefUris(); !slices.Equal(got, []string{roomURI}) {
		t.Fatalf("空 IncludedRefs 毕业帖 RefUris 应回退为 [%s]，实际 %v", roomURI, got)
	}

	// 4. 模拟节点/Hub 重启：新建 Engine 并对 roomSK/forumSK 执行 RecoverStream，校验 foldMemoryLocked 恢复 e.graduations！
	dir2 := t.TempDir()
	ls2, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir2, "local-state.db"),
		Migrations: LocalStateMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState(2) 失败: %v", err)
	}
	defer ls2.Close()
	proj2, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir2, "projection.db"),
		Migrations: ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection(2) 失败: %v", err)
	}
	defer proj2.Close()

	eng2, err := NewEngine(Config{
		AuthorityID:  "hub-1",
		LocalNodeID:  "node-local",
		AuthorityLog: log,
		LocalState:   ls2,
		Projection:   proj2,
		ArtifactDir:  filepath.Join(dir2, "artifacts"),
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewEngine(2) 失败: %v", err)
	}
	if err := eng2.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("重启 RecoverStream(room) 失败: %v", err)
	}
	if err := eng2.RecoverStream(ctx, forumSK, nil); err != nil {
		t.Fatalf("重启 RecoverStream(forum) 失败: %v", err)
	}

	// 重启后换新 op_id 重复提交相同毕业内容必须继续去重返 ALREADY_COMMITTED，且论坛不新增重复帖。
	dupAfterRestart, err := eng2.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-grad-refs-after-restart", PayloadRoomRevealReq, gradReqWithRefs, nil))
	if err != nil || dupAfterRestart.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("重启后重复毕业必须被 foldMemoryLocked 去重返 ALREADY_COMMITTED，实际 %+v err=%v", dupAfterRestart, err)
	}
	forumRead2, err := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: forumURI, Limit: 10})
	if err != nil || len(forumRead2.GetMessages()) != 2 {
		t.Fatalf("重启去重后论坛帖子数应保持 2，实际 %d err=%v", len(forumRead2.GetMessages()), err)
	}
}

func TestRoomSameOwnerHumanAuthzAndCrossOwnerDeny(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 30, 0, 0, time.UTC)
	eng, log := newTestEngine(t, "hub-1", nil, func() time.Time { return now })

	coord := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	worker := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-worker", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	outsiderAgent := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-outsider", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	ownerHuman := &nervv1.Principal{Issuer: "hub-1", SubjectId: "human:alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-alice"}
	alienHuman := &nervv1.Principal{Issuer: "hub-1", SubjectId: "human:bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-bob"}

	roomSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-owner-authz", HomeEpoch: 1}
	roomURI, _ := spi.FormatScopeRef(roomSK)
	forumSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "proj-own", HomeEpoch: 1}
	forumURI, _ := spi.FormatScopeRef(forumSK)

	// 故意不把人类 owner 加入 participants 且置空 Participant.Principal（还原线上老房间形态），验证同 Owner 人类主控者照样生效。
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-owner-authz",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "agent-coord", Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "agent-worker", Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建房间失败: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, worker, "op-rm-w1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "私密会议室讨论记录",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("worker 发言失败: %+v err=%v", r, err)
	}
	msgURI := roomURI + "/2"

	// 1. 同 Owner 人类主控者：ResolveRef 成功、RoomStateForViewer 返回 MODERATOR + 完整操作权限。
	resolved, err := eng.ResolveRef(ctx, ownerHuman, msgURI, nil)
	if err != nil || resolved.GetMessage().GetBody() != "私密会议室讨论记录" {
		t.Fatalf("同 Owner 人类 ResolveRef 必须放行，实际 resp=%+v err=%v", resolved, err)
	}
	hdr, archived, err := eng.RoomStateForViewer(ctx, roomURI, ownerHuman)
	if err != nil || archived || hdr.GetMyRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
		t.Fatalf("同 Owner 人类 RoomStateForViewer 应为 MODERATOR，实际 hdr=%+v archived=%v err=%v", hdr, archived, err)
	}
	for _, wantAct := range []string{"post_message", "promote_to_board", "promote_to_forum", "close"} {
		if !slices.Contains(hdr.GetAllowedActions(), wantAct) {
			t.Fatalf("同 Owner 人类 allowed_actions 缺少 %q，实际 %v", wantAct, hdr.GetAllowedActions())
		}
	}

	// 2. 异 Owner 人类与未受邀同 Owner Agent：ResolveRef、RoomStateForViewer、发言、毕业、关闭全部严格 403 拒绝！
	for _, tc := range []struct {
		name  string
		actor *nervv1.Principal
	}{
		{name: "跨Owner人类", actor: alienHuman},
		{name: "未受邀同OwnerAgent", actor: outsiderAgent},
	} {
		if _, err := eng.ResolveRef(ctx, tc.actor, msgURI, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] ResolveRef 必须返 AUTH_DENIED，实际 %v", tc.name, err)
		}
		if _, _, err := eng.RoomStateForViewer(ctx, roomURI, tc.actor); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] RoomStateForViewer 必须返 AUTH_DENIED，实际 %v", tc.name, err)
		}
		if r, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-deny-post-"+tc.name, PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "越权发言",
		}, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] 越权发言必须返 AUTH_DENIED，实际 %+v", tc.name, r)
		}
		if r, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-deny-grad-"+tc.name, PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
			RoomScopeRef:   roomURI,
			Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
			TargetScopeRef: forumURI,
			SummaryTitle:   "越权毕业",
			SummaryBody:    "越权",
		}, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] 越权毕业必须返 AUTH_DENIED，实际 %+v", tc.name, r)
		}
		if r, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-deny-close-"+tc.name, PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
			RoomScopeRef: roomURI,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
		}, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("[%s] 越权关闭必须返 AUTH_DENIED，实际 %+v", tc.name, r)
		}
	}

	// 3. 同 Owner 人类可以在自己 Agent 建的会议室里发言、毕业、关闭。
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, ownerHuman, "op-owner-post", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "人类 Owner 参与发言",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("同 Owner 人类发言应成功: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, ownerHuman, "op-owner-grad", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef:   roomURI,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: forumURI,
		SummaryTitle:   "人类 Owner 毕业结论",
		SummaryBody:    "Owner 直接在会议室发起毕业",
		IncludedRefs:   []*nervv1.EventRef{{Seq: 2}},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("同 Owner 人类毕业应成功: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, ownerHuman, "op-owner-close", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("同 Owner 人类关闭会议室应成功: %+v err=%v", r, err)
	}

	// 4. 重启恢复后，createdByOwnerID 完整重建，同 Owner 仍放行、跨 Owner 仍严格 403。
	dir2 := t.TempDir()
	proj2, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir2, "projection.db"),
		Migrations: ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection(2) 失败: %v", err)
	}
	defer proj2.Close()
	eng2, err := NewEngine(Config{
		AuthorityID:  "hub-1",
		LocalNodeID:  "node-local",
		AuthorityLog: log,
		Projection:   proj2,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewEngine(2) 失败: %v", err)
	}
	if err := eng2.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("RecoverStream(room) 失败: %v", err)
	}
	if _, err := eng2.ResolveRef(ctx, ownerHuman, msgURI, nil); err != nil {
		t.Fatalf("重启后同 Owner 人类 ResolveRef 应继续放行，实际 %v", err)
	}
	if _, err := eng2.ResolveRef(ctx, alienHuman, msgURI, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("重启后跨 Owner 人类 ResolveRef 必须继续返 AUTH_DENIED，实际 %v", err)
	}
}
