package app

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestR5P101_ContiguousDeliveryCursorNeverSkipsFailedPredecessor 验证第 7 轮 R5-P1-01：
// 若 seq=1 未投递成功（游标留在 0），随后 seq=2 即使直发成功，投递游标也绝不可从 0 跳到 2；
// 重启/对账时必须从 cursor+1 (=1) 顺序补发 seq=1 并将连续前缀推进至 2！
func TestR5P101_ContiguousDeliveryCursorNeverSkipsFailedPredecessor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	hubDir := t.TempDir()
	cfg := CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r7-gap",
		AuthorityName:  "R7 Gap Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}
	hub1, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("启动 Hub1 失败: %v", err)
	}

	// 停止后台 100ms 巡检，确保精确构造「seq=1 失败 + seq=2 直发成功」确定性场景
	b1 := hub1.backend
	b1.stopControlLoops()

	sk := &nervv1.StreamKey{
		AuthorityId: cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-gap",
		HomeEpoch:   1,
	}
	scopeRef, _ := spi.FormatScopeRef(sk)
	stableScope, _ := spi.StableScopeFromURI(scopeRef)

	// 1) 提交 seq=1 到 AuthorityLog，然后刻意模拟 seq=1 广播失败且待发 KV 缺失（删除游标 + 待发队列）
	r1, err := b1.PostMessage(ctx, &nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: stableScope, OpId: "op-gap-1"},
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "GAP_MSG_SEQ_1_MUST_NOT_BE_SKIPPED",
	})
	if err != nil || r1.GetResult().GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("提交 seq=1 失败: r1=%+v err=%v", r1, err)
	}
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(scopeRef), 0)
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketPendingDeliveries, encodeSafeKVKey(scopeRef+"#1"), 0)
	b1.mu.Lock()
	delete(b1.broadcastedSeqs, scopeRef+"#1")
	b1.mu.Unlock()
	if cur := b1.getDeliveryCursor(ctx, scopeRef); cur != 0 {
		t.Fatalf("前置条件：模拟 seq=1 失败后游标应为 0，实际=%d", cur)
	}

	// 2) 提交 seq=2 且直发成功 -> 游标绝不可从 0 跳到 2，且必须在 kvBucketDeliveredSeqs 落盘 seq=2 已发标记防重启重发！
	r2, err := b1.PostMessage(ctx, &nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: stableScope, OpId: "op-gap-2"},
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "GAP_MSG_SEQ_2_DIRECT",
	})
	if err != nil || r2.GetResult().GetReceipt().GetEventRef().GetSeq() != 2 {
		t.Fatalf("提交 seq=2 失败: r2=%+v err=%v", r2, err)
	}
	if cur := b1.getDeliveryCursor(ctx, scopeRef); cur != 0 {
		t.Fatalf("R5-P1-01 违例：seq=1 未确认时，seq=2 直发成功绝不可将游标跳过 1 推进到 %d！", cur)
	}
	if _, err := hub1.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, b1.deliveredSeqKVKey(scopeRef, 2)); err != nil {
		t.Fatalf("R5-P1-01 违例：乱序已发 seq=2 必须持久化至 kvBucketDeliveredSeqs 防重启重发: err=%v", err)
	}

	// 3) 关闭并重启 Hub，核验重启对账精确补发 seq=1、绝不重发已直发的 seq=2，并将游标连续推进至 2 同时清理已完成标记！
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 Hub1 失败: %v", err)
	}
	hub2, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("重启 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())

	if cur := hub2.backend.getDeliveryCursor(ctx, scopeRef); cur != 2 {
		t.Fatalf("R5-P1-01 违例：重启对账完成后连续游标应精确推进至 2，实际=%d", cur)
	}
	if _, err := hub2.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub2.backend.deliveredSeqKVKey(scopeRef, 2)); err == nil {
		t.Fatalf("连续游标推进越过 2 后应清理 kvBucketDeliveredSeqs 标记")
	}

	// 验证在重启对账场景下（cursor=0 且持久化标记仅有 seq=2），只补发 seq=1、绝不重发 seq=2！
	hub2.backend.stopControlLoops()
	sub, err := hub2.Transport.ControlBus().SubscribeControl(ctx, "audit-r7-gap-replay", subjectBroadcastScopeDelivery)
	if err != nil {
		t.Fatalf("订阅广播审计主题失败: %v", err)
	}
	defer sub.Close()
	// 清空已存在在流中的历史控制事件
	drain := true
	for drain {
		select {
		case <-sub.Events():
		case <-time.After(80 * time.Millisecond):
			drain = false
		}
	}

	_ = hub2.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(scopeRef), 0)
	hub2.backend.mu.Lock()
	hub2.backend.broadcastedSeqs = make(map[string]struct{})
	hub2.backend.mu.Unlock()
	// 仅标记 seq=2 已发（模拟 seq=1 缺口 + seq=2 直发后重启）
	_, _ = hub2.Transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, hub2.backend.deliveredSeqKVKey(scopeRef, 2), []byte{1})
	hub2.backend.reconcileAuthorityDeliveries(ctx)

	seenSeq1 := 0
	seenSeq2 := 0
	dl := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(dl) {
		select {
		case msg := <-sub.Events():
			var bm nervv1.BoardMessage
			if proto.Unmarshal(msg.Envelope.GetPayload(), &bm) == nil {
				switch bm.GetBody() {
				case "GAP_MSG_SEQ_1_MUST_NOT_BE_SKIPPED":
					seenSeq1++
				case "GAP_MSG_SEQ_2_DIRECT":
					seenSeq2++
				}
			}
		case <-time.After(25 * time.Millisecond):
		}
	}
	if seenSeq1 != 1 {
		t.Fatalf("R5-P1-01 违例：对账循环必须严格补发 seq=1 恰好 1 次，实际=%d", seenSeq1)
	}
	if seenSeq2 != 0 {
		t.Fatalf("第 8 轮 R5-P1-01 违例：重启对账绝不可重复广播已直发的 seq=2，实际重发次数=%d", seenSeq2)
	}
}

// TestR8_TwoVotersAutoRevealStrictSingleBroadcast10x 验证第 8 轮双票自动翻面严格单次广播：
// 后台 100ms 对账循环全程开启下连续跑 10 轮，每条已揭晓引用（seq=5, seq=6）广播次数必须严格等于 1（10/10 零重复）！
func TestR8_TwoVotersAutoRevealStrictSingleBroadcast10x(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r8-two",
		AuthorityName:  "R8 Two Voters Hub",
		OwnerID:        "owner_local",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R8 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	sub, err := hub.Transport.ControlBus().SubscribeControl(ctx, "audit-r8-two-voters", subjectBroadcastScopeDelivery)
	if err != nil {
		t.Fatalf("订阅广播主题失败: %v", err)
	}
	defer sub.Close()

	var mu sync.Mutex
	counts := make(map[string]int)
	go func() {
		for msg := range sub.Events() {
			var bm nervv1.BoardMessage
			if proto.Unmarshal(msg.Envelope.GetPayload(), &bm) == nil && bm.GetScopeRef() != "" && bm.GetRef() != nil {
				key := fmt.Sprintf("%s#%d", bm.GetScopeRef(), bm.GetRef().GetSeq())
				mu.Lock()
				counts[key]++
				mu.Unlock()
			}
		}
	}()

	withActor := func(subject string) context.Context {
		return gateway.WithAuthContext(ctx, gateway.AuthContext{
			Principal: &nervv1.Principal{
				Issuer:    "hub-r8-two",
				SubjectId: subject,
				OwnerId:   "owner_local",
				Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
			},
		})
	}

	for iter := 0; iter < 10; iter++ {
		roomID := fmt.Sprintf("room-r8-two-%d", iter)
		cr, err := hub.backend.CreateRoom(withActor("owner_local"), &nervv1.CreateRoomRequest{
			OpKey: &nervv1.OpKey{Issuer: "hub-r8-two", SubjectId: "owner_local", TargetScope: "hub-r8-two/room/" + roomID, OpId: fmt.Sprintf("op-cr-%d", iter)},
			Config: &nervv1.ScopeConfig{
				Preset:         "room_blind_round",
				ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
				ScopeId:        roomID,
				Topic:          "two voters strict single broadcast",
				MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
				WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
				Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
				EscrowEnabled:  true,
				Participants: []*nervv1.RoomParticipant{
					{ParticipantId: "owner_local", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "owner_local", OwnerId: "owner_local"}, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
					{ParticipantId: "voter-b", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "voter-b", OwnerId: "owner_local"}, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				},
			},
		})
		if err != nil {
			t.Fatalf("iter=%d CreateRoom 失败: %v", iter, err)
		}
		roomScope := cr.GetRoomScopeRef()
		stableScope, _ := spi.StableScopeFromURI(roomScope)
		if _, err := hub.backend.ControlRoom(withActor("owner_local"), &nervv1.ControlRoomRequest{
			OpKey:        &nervv1.OpKey{Issuer: "hub-r8-two", SubjectId: "owner_local", TargetScope: stableScope, OpId: fmt.Sprintf("op-open-%d", iter)},
			RoomScopeRef: roomScope,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
			Round:        1,
			RoundSpec: &nervv1.BlindRoundOpenSpec{
				Round:       1,
				PhaseRev:    1,
				PromptRef:   "prompt",
				Voters:      []string{"owner_local", "voter-b"},
				MinQuorum:   2,
				Deadline:    timestamppb.New(time.Now().Add(5 * time.Minute)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
			},
		}); err != nil {
			t.Fatalf("iter=%d OPEN_ROUND 失败: %v", iter, err)
		}
		// 第一票（提交期绝不广播）
		if _, err := hub.backend.PostMessage(withActor("owner_local"), &nervv1.PostMessageRequest{
			OpKey:    &nervv1.OpKey{Issuer: "hub-r8-two", SubjectId: "owner_local", TargetScope: stableScope, OpId: fmt.Sprintf("op-v1-%d", iter)},
			ScopeRef: roomScope,
			Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
			Round:    1,
			Body:     "fixture1",
		}); err != nil {
			t.Fatalf("iter=%d 票1失败: %v", iter, err)
		}
		// 第二票触发自动翻面（seq=5, seq=6）
		if _, err := hub.backend.PostMessage(withActor("voter-b"), &nervv1.PostMessageRequest{
			OpKey:    &nervv1.OpKey{Issuer: "hub-r8-two", SubjectId: "voter-b", TargetScope: stableScope, OpId: fmt.Sprintf("op-v2-%d", iter)},
			ScopeRef: roomScope,
			Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
			Round:    1,
			Body:     "fixture2",
		}); err != nil {
			t.Fatalf("iter=%d 票2失败: %v", iter, err)
		}
		// 给予后台 100ms 巡检循环充足时间竞争，核验两个引用均严格广播 1 次！
		time.Sleep(260 * time.Millisecond)
		mu.Lock()
		c5 := counts[fmt.Sprintf("%s#5", roomScope)]
		c6 := counts[fmt.Sprintf("%s#6", roomScope)]
		mu.Unlock()
		if c5 != 1 || c6 != 1 {
			t.Fatalf("第 8 轮双票自动翻面违例 (iter=%d)：每个揭晓引用必须严格广播 1 次，实际 ref5=%d ref6=%d", iter, c5, c6)
		}
	}
}

// TestR9_SplitRevealRestartStrictSingleBroadcast 验证第 9 轮终审部分翻面重启不重复广播（[5,6] 绝非 [5,5,6]）：
// 模拟翻面事件 seq=7 的首条引用 ref=5 成功写入 reveal:<scope>#7#5、次条 ref=6 失败且连续游标推进至 6 后正常重启 Hub，
// 重启对账循环绝不因 cursor==6 误删 ref=5 标记，恢复后严格仅补发 ref=6（全程总输出严格为 [5,6]，各 1 次），
// 并在 cursor 推进至 7 后彻底清理两条标记！
func TestR9_SplitRevealRestartStrictSingleBroadcast(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	hubDir := t.TempDir()
	cfg := CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r9-split",
		AuthorityName:  "R9 Split Reveal Hub",
		OwnerID:        "owner_local",
		LocalTrustOnly: true,
	}
	hub1, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("启动 R9 Hub1 失败: %v", err)
	}
	hub1.backend.stopControlLoops()

	withActor := func(subject string) context.Context {
		return gateway.WithAuthContext(ctx, gateway.AuthContext{
			Principal: &nervv1.Principal{
				Issuer: cfg.AuthorityID, SubjectId: subject, OwnerId: cfg.OwnerID, Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
			},
		})
	}
	roomID := "room-r9-split"
	cr, err := hub1.backend.CreateRoom(withActor("owner_local"), &nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: cfg.AuthorityID + "/room/" + roomID, OpId: "op-split-cr"},
		Config: &nervv1.ScopeConfig{
			Preset: "room_blind_round", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: roomID,
			Topic: "split reveal restart", MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy: nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS, Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND, EscrowEnabled: true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "owner_local", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "owner_local", OwnerId: cfg.OwnerID}, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "voter-b", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "voter-b", OwnerId: cfg.OwnerID}, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}
	roomScope := cr.GetRoomScopeRef()
	stableScope, _ := spi.StableScopeFromURI(roomScope)
	if _, err := hub1.backend.ControlRoom(withActor("owner_local"), &nervv1.ControlRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: stableScope, OpId: "op-split-open"},
		RoomScopeRef: roomScope, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND, Round: 1,
		RoundSpec: &nervv1.BlindRoundOpenSpec{
			Round: 1, PhaseRev: 1, PromptRef: "p", Voters: []string{"owner_local", "voter-b"}, MinQuorum: 2,
			Deadline: timestamppb.New(time.Now().Add(5 * time.Minute)), OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	}); err != nil {
		t.Fatalf("OPEN_ROUND 失败: %v", err)
	}
	if _, err := hub1.backend.PostMessage(withActor("owner_local"), &nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: stableScope, OpId: "op-split-v1"},
		ScopeRef: roomScope, Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "split-body-5",
	}); err != nil {
		t.Fatalf("票1失败: %v", err)
	}
	if _, err := hub1.backend.PostMessage(withActor("voter-b"), &nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "voter-b", TargetScope: stableScope, OpId: "op-split-v2"},
		ScopeRef: roomScope, Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "split-body-6",
	}); err != nil {
		t.Fatalf("票2失败: %v", err)
	}

	// 精确构造「翻面 seq=7 中 ref=5 已成功、ref=6 尚未成功（故 seq=7 未落盘完成标记），且连续游标推进到 6 并执行过 cleanupDeliveredSeqMarkers(0, 6)」的重启前磁盘态！
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveredSeqs, hub1.backend.deliveredSeqKVKey(roomScope, 7), 0)
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveredSeqs, hub1.backend.revealRefKVKey(roomScope, 7, 6), 0)
	hub1.backend.markRevealRefDelivered(ctx, roomScope, 7, 5)
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(roomScope), 0)
	hub1.backend.advanceDeliveryCursorContiguous(ctx, roomScope, 0, 6)
	hub1.backend.cleanupDeliveredSeqMarkers(ctx, roomScope, 0, 6)
	// 验证 cursor=6 的清理绝不能误删属于 revealSeq=7 的 ref=5 标记！
	if _, err := hub1.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub1.backend.revealRefKVKey(roomScope, 7, 5)); err != nil {
		t.Fatalf("第 9 轮违例：cursor 推进至 6 的清理误删了属于 revealSeq=7 的 ref=5 标记！err=%v", err)
	}

	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 R9 Hub1 失败: %v", err)
	}

	// 重启 Hub2（不先跑循环，先挂 ControlBus 审计订阅再执行 reconcileAuthorityDeliveries，精准记录重启后补发列表）
	hub2, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("重启 R9 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())

	// 核验重启自动对账已完成：游标已推进至 7，且 revealSeq=7 下的 ref=5/ref=6 标记均已清理！
	if cur := hub2.backend.getDeliveryCursor(ctx, roomScope); cur != 7 {
		t.Fatalf("重启后游标应推进至 7，实际=%d", cur)
	}
	if _, err := hub2.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 5)); err == nil {
		t.Fatalf("cursor 推进至 7 后应清理 reveal#7#5 标记")
	}
	if _, err := hub2.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 6)); err == nil {
		t.Fatalf("cursor 推进至 7 后应清理 reveal#7#6 标记")
	}

	// 再在同进程挂实时审计订阅，重演「cursor=6 + 仅存在 reveal#7#5 标记」并执行对账，断言重启补发严格仅有 [6]（0 次重发 5）！
	hub2.backend.stopControlLoops()
	sub, err := hub2.Transport.ControlBus().SubscribeControl(ctx, "audit-r9-split-restart", subjectBroadcastScopeDelivery)
	if err != nil {
		t.Fatalf("订阅广播审计主题失败: %v", err)
	}
	defer sub.Close()
	for draining := true; draining; {
		select {
		case <-sub.Events():
		case <-time.After(80 * time.Millisecond):
			draining = false
		}
	}
	_ = hub2.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(roomScope), 0)
	hub2.backend.mu.Lock()
	hub2.backend.broadcastedSeqs = make(map[string]struct{})
	hub2.backend.revealCleanupRefs = make(map[string][]uint64)
	hub2.backend.mu.Unlock()
	hub2.backend.advanceDeliveryCursorContiguous(ctx, roomScope, 0, 6)
	_, _ = hub2.Transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 5), []byte{1})
	hub2.backend.reconcileAuthorityDeliveries(ctx)

	var replayed []uint64
	dl := time.Now().Add(350 * time.Millisecond)
	for time.Now().Before(dl) {
		select {
		case msg := <-sub.Events():
			var bm nervv1.BoardMessage
			if proto.Unmarshal(msg.Envelope.GetPayload(), &bm) == nil && bm.GetScopeRef() == roomScope && bm.GetRef() != nil {
				replayed = append(replayed, bm.GetRef().GetSeq())
			}
		case <-time.After(25 * time.Millisecond):
		}
	}
	if len(replayed) != 1 || replayed[0] != 6 {
		t.Fatalf("第 9 轮违例：部分翻面重启恢复应严格仅补发 [6]（绝不重发 5），实际补发=%v", replayed)
	}
}

// TestR10_CursorWriteFailureRetainsRevealMarkersZeroDuplicateOnRestart 验证第 10 轮终审游标写满失败保护：
// 1. 翻面事件 seq=7 的 ref=5/ref=6 广播成功后，若 nerv_delivery_cursors 临时拒写（advanceDeliveryCursorContiguous 返回错误），
//    绝不可推进内存游标、绝不可提前清理 reveal#7#5 与 reveal#7#6 标记；
// 2. 游标桶恢复后重启 Hub，对账循环识别两条引用均已投递、零重复广播（[5,6] 绝非 [5,6,5,6]），并补推进游标至 7 后再清理两条标记！
func TestR10_CursorWriteFailureRetainsRevealMarkersZeroDuplicateOnRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	hubDir := t.TempDir()
	cfg := CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r10-curfail",
		AuthorityName:  "R10 Cursor Fail Hub",
		OwnerID:        "owner_local",
		LocalTrustOnly: true,
	}
	hub1, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("启动 R10 Hub1 失败: %v", err)
	}
	hub1.backend.stopControlLoops()

	withActor := func(subject string) context.Context {
		return gateway.WithAuthContext(ctx, gateway.AuthContext{
			Principal: &nervv1.Principal{
				Issuer: cfg.AuthorityID, SubjectId: subject, OwnerId: cfg.OwnerID, Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
			},
		})
	}
	roomID := "room-r10-curfail"
	cr, err := hub1.backend.CreateRoom(withActor("owner_local"), &nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: cfg.AuthorityID + "/room/" + roomID, OpId: "op-r10-cr"},
		Config: &nervv1.ScopeConfig{
			Preset: "room_blind_round", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: roomID,
			Topic: "cursor write fail", MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy: nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS, Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND, EscrowEnabled: true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "owner_local", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "owner_local", OwnerId: cfg.OwnerID}, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "voter-b", Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: "voter-b", OwnerId: cfg.OwnerID}, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRoom 失败: %v", err)
	}
	roomScope := cr.GetRoomScopeRef()
	stableScope, _ := spi.StableScopeFromURI(roomScope)
	if _, err := hub1.backend.ControlRoom(withActor("owner_local"), &nervv1.ControlRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: stableScope, OpId: "op-r10-open"},
		RoomScopeRef: roomScope, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND, Round: 1,
		RoundSpec: &nervv1.BlindRoundOpenSpec{
			Round: 1, PhaseRev: 1, PromptRef: "p", Voters: []string{"owner_local", "voter-b"}, MinQuorum: 2,
			Deadline: timestamppb.New(time.Now().Add(5 * time.Minute)), OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	}); err != nil {
		t.Fatalf("OPEN_ROUND 失败: %v", err)
	}
	if _, err := hub1.backend.PostMessage(withActor("owner_local"), &nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "owner_local", TargetScope: stableScope, OpId: "op-r10-v1"},
		ScopeRef: roomScope, Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "r10-body-5",
	}); err != nil {
		t.Fatalf("票1失败: %v", err)
	}
	if _, err := hub1.backend.PostMessage(withActor("voter-b"), &nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: "voter-b", TargetScope: stableScope, OpId: "op-r10-v2"},
		ScopeRef: roomScope, Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "r10-body-6",
	}); err != nil {
		t.Fatalf("票2失败: %v", err)
	}

	// 复现游标推进失败态：游标停在 6，但 reveal#7#5 与 reveal#7#6 均已落盘；先验证取消的 ctx 调 advanceDeliveryCursorContiguous 返回错误绝不谎报成功！
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(roomScope), 0)
	if _, err := hub1.backend.advanceDeliveryCursorContiguous(ctx, roomScope, 0, 6); err != nil {
		t.Fatalf("预设 cursor=6 失败: %v", err)
	}
	hub1.backend.markRevealRefDelivered(ctx, roomScope, 7, 5)
	hub1.backend.markRevealRefDelivered(ctx, roomScope, 7, 6)
	_ = hub1.Transport.KVStore().Delete(ctx, kvBucketDeliveredSeqs, hub1.backend.deliveredSeqKVKey(roomScope, 7), 0)

	cancelledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if persisted, advErr := hub1.backend.advanceDeliveryCursorContiguous(cancelledCtx, roomScope, 6, 7); advErr == nil || persisted == 7 {
		t.Fatalf("第 10 轮违例：游标写入失败必须返回错误，严禁返回 persisted=7！got persisted=%d err=%v", persisted, advErr)
	}
	// 游标写失败后，两条标记必须完好保留在磁盘 KV！
	if _, err := hub1.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub1.backend.revealRefKVKey(roomScope, 7, 5)); err != nil {
		t.Fatalf("游标写失败后 reveal#7#5 标记被误删: %v", err)
	}
	if _, err := hub1.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub1.backend.revealRefKVKey(roomScope, 7, 6)); err != nil {
		t.Fatalf("游标写失败后 reveal#7#6 标记被误删: %v", err)
	}

	// 关闭 Hub1 并正常重启 Hub2：游标恢复可写后，对账循环必须零重复广播（不重发 5 也不重发 6），并把游标推进至 7 同时清理两条标记！
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 Hub1 失败: %v", err)
	}
	hub2, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("重启 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())

	if cur := hub2.backend.getDeliveryCursor(ctx, roomScope); cur != 7 {
		t.Fatalf("重启后游标应补推进至 7，实际=%d", cur)
	}
	if _, err := hub2.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 5)); err == nil {
		t.Fatalf("cursor=7 落盘后应清理 reveal#7#5")
	}
	if _, err := hub2.Transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 6)); err == nil {
		t.Fatalf("cursor=7 落盘后应清理 reveal#7#6")
	}

	// 实时订阅验证：cursor=6 + reveal#7#5 & reveal#7#6 均存在 -> reconcileAuthorityDeliveries 必须 0 次重发并推进 cursor=7！
	hub2.backend.stopControlLoops()
	sub, err := hub2.Transport.ControlBus().SubscribeControl(ctx, "audit-r10-curfail", subjectBroadcastScopeDelivery)
	if err != nil {
		t.Fatalf("订阅广播主题失败: %v", err)
	}
	defer sub.Close()
	for draining := true; draining; {
		select {
		case <-sub.Events():
		case <-time.After(80 * time.Millisecond):
			draining = false
		}
	}
	_ = hub2.Transport.KVStore().Delete(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(roomScope), 0)
	_, _ = hub2.backend.advanceDeliveryCursorContiguous(ctx, roomScope, 0, 6)
	hub2.backend.mu.Lock()
	hub2.backend.broadcastedSeqs = make(map[string]struct{})
	hub2.backend.revealCleanupRefs = make(map[string][]uint64)
	hub2.backend.mu.Unlock()
	_, _ = hub2.Transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 5), []byte{1})
	_, _ = hub2.Transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, hub2.backend.revealRefKVKey(roomScope, 7, 6), []byte{1})
	hub2.backend.reconcileAuthorityDeliveries(ctx)

	var replayed []uint64
	dl := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(dl) {
		select {
		case msg := <-sub.Events():
			var bm nervv1.BoardMessage
			if proto.Unmarshal(msg.Envelope.GetPayload(), &bm) == nil && bm.GetScopeRef() == roomScope && bm.GetRef() != nil {
				replayed = append(replayed, bm.GetRef().GetSeq())
			}
		case <-time.After(25 * time.Millisecond):
		}
	}
	if len(replayed) != 0 {
		t.Fatalf("第 10 轮违例：reveal#7#5 与 reveal#7#6 均已投递，重启恢复严禁重发任何条目，实际重发=%v", replayed)
	}
	if cur := hub2.backend.getDeliveryCursor(ctx, roomScope); cur != 7 {
		t.Fatalf("零重发后游标应推进至 7，实际=%d", cur)
	}
}

// TestR11_DecideCardLegacyUpgradeReceiptFailureAndConcurrentFinalize 验证第 11 轮终审最后 2 项 P1：
// 1) R11-P1-01：第 10 轮已决卡（卡上带完整 DecideOpKeyPB + DecideIntentDigest，控制桶为无 Kind/CardID/Digest 的旧 PUBLISHED 记录）
//    升级后，同卡同键同意图（deny@0 与 deny@1）必须平滑升级控制记录并复用首回执返 ACCEPTED；
//    跨卡、异参或第 6 轮无摘要旧卡仍一律硬拒 IDEMPOTENCY_CONFLICT；
// 2) R11-P1-02：控制回执写入失败时同键重试严禁吞错返 ACCEPTED（保持磁盘 CLAIMED 与查账 UNKNOWN 一致），
//    重启对账 reconcilePendingDecideOps 自动将已决卡对应的 CLAIMED 控制记录收敛至 PUBLISHED 使 LookupOperation 返 ACCEPTED；
//    并发首请与重试同时调用 finalizeDecideCardControlOp 必须收敛到同一 PUBLISHED 回执（零修订冲突失败）。
func TestR11_DecideCardLegacyUpgradeReceiptFailureAndConcurrentFinalize(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	hubDir := t.TempDir()
	cfg := CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r11",
		AuthorityName:  "R11 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}
	hub1, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("启动 R11 Hub1 失败: %v", err)
	}
	hub1.backend.stopControlLoops()

	ownerCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, OwnerId: cfg.OwnerID, Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
	})

	openCard := func(cardID string) []byte {
		dig := []byte("digest-" + cardID)
		rawOpen, _ := proto.Marshal(&nervv1.CardOpenedEvent{
			CardId: cardID, CardRev: 1, OwnerId: cfg.OwnerID, AuthorityId: cfg.AuthorityID,
			TargetNodeId: "node-r11", ActionType: "native_permission", ActionDigest: dig,
		})
		if err := hub1.backend.handleCardOpenedControl(ctx, &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1", AuthorityId: cfg.AuthorityID, PayloadType: payloadTypeCardOpened, Payload: rawOpen,
		}); err != nil {
			t.Fatalf("开卡 %s 失败: %v", cardID, err)
		}
		return dig
	}

	// 1) R11-P1-01：第 10 轮带完整 DecideIntentDigest 的已决卡（分别测首请 rev=0 与 rev=1），旧控制记录无 Kind/CardID/DecideIntentDigest
	for _, tc := range []struct {
		cardID string
		opID   string
		rev    uint64
	}{
		{cardID: "card-r11-prior-0", opID: "op-r11-prior-0", rev: 0},
		{cardID: "card-r11-prior-1", opID: "op-r11-prior-1", rev: 1},
	} {
		dig := openCard(tc.cardID)
		otherID := tc.cardID + "-other"
		openCard(otherID)

		opKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/card", OpId: tc.opID}
		req := &nervv1.DecideCardRequest{
			OpKey: opKey, CardId: tc.cardID, ExpectedCardRev: tc.rev, ActionDigest: dig, DecisionOptionId: "deny",
		}
		resp1, err := hub1.backend.DecideCard(ownerCtx, req)
		if err != nil || resp1.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("%s 首请失败: resp=%+v err=%v", tc.cardID, resp1, err)
		}
		firstResPB, _ := proto.Marshal(resp1.GetResult())

		// 将 kvBucketControlOps 改写为第 10 轮旧格式（仅含 op_result_pb + state="PUBLISHED"，无 kind/card_id/decide_intent_digest）
		opKVKey := encodeSafeKVKey(opKeyID(opKey))
		oldRecRaw, _ := json.Marshal(storedControlOp{OpResultPB: firstResPB, State: "PUBLISHED"})
		if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, opKVKey, oldRecRaw); err != nil {
			t.Fatalf("写入旧格式控制记录失败: %v", err)
		}

		// 1a) 同键跨卡 -> 必须硬拒 IDEMPOTENCY_CONFLICT，不改另一张卡！
		if _, err := hub1.backend.DecideCard(ownerCtx, &nervv1.DecideCardRequest{
			OpKey: opKey, CardId: otherID, ExpectedCardRev: tc.rev, ActionDigest: []byte("digest-" + otherID), DecisionOptionId: "deny",
		}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R11-P1-01 违例(%s)：旧控制记录跨卡重用必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", tc.cardID, err)
		}
		// 1b) 同键异参（改决定）-> 必须硬拒 IDEMPOTENCY_CONFLICT！
		if _, err := hub1.backend.DecideCard(ownerCtx, &nervv1.DecideCardRequest{
			OpKey: opKey, CardId: tc.cardID, ExpectedCardRev: tc.rev, ActionDigest: dig, DecisionOptionId: "allow_once",
		}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R11-P1-01 违例(%s)：旧控制记录异决定必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", tc.cardID, err)
		}
		// 1c) 同卡同键同意图 -> 必须平滑 CAS 升级控制记录并复用首回执返回 ACCEPTED！
		respReplay, err := hub1.backend.DecideCard(ownerCtx, req)
		if err != nil || respReplay.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("R11-P1-01 违例(%s)：第 10 轮旧控制记录原请求重放应平滑升级并返 ACCEPTED，实际 resp=%+v err=%v", tc.cardID, respReplay, err)
		}
		replayPB, _ := proto.Marshal(respReplay.GetResult())
		if string(replayPB) != string(firstResPB) {
			t.Fatalf("R11-P1-01 违例(%s)：重放应严格复用首请 OpResult 回执字节", tc.cardID)
		}
		// 验证控制记录已升级为完整新版字段
		upEntry, err := hub1.Transport.KVStore().Get(ctx, kvBucketControlOps, opKVKey)
		if err != nil {
			t.Fatalf("读取升级后控制记录失败: %v", err)
		}
		var upRec storedControlOp
		if json.Unmarshal(upEntry.Value, &upRec) != nil || upRec.Kind != "decide_card" || upRec.CardID != tc.cardID || upRec.DecideIntentDigest == "" {
			t.Fatalf("R11-P1-01 违例：旧控制记录升级后字段不完整: %+v", upRec)
		}
	}

	// 2) R11-P1-02a：并发调用 finalizeDecideCardControlOp（模拟首请与同参重试同时收口）必须全部成功且返回完全同一 OpResult！
	concDig := openCard("card-r11-conc")
	concKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/card", OpId: "op-r11-conc"}
	concReq := &nervv1.DecideCardRequest{OpKey: concKey, CardId: "card-r11-conc", ExpectedCardRev: 1, ActionDigest: concDig, DecisionOptionId: "deny"}
	if _, err := hub1.backend.DecideCard(ownerCtx, concReq); err != nil {
		t.Fatalf("并发基线 DecideCard 失败: %v", err)
	}
	// 复位控制记录回 CLAIMED@rev，随后 6 路并发调 finalizeDecideCardControlOp 必须全部无错且收敛到同一回执！
	concKVKey := encodeSafeKVKey(opKeyID(concKey))
	concDigest := decideIntentDigest(concReq)
	claimedRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r11-conc", DecideIntentDigest: concDigest, State: "CLAIMED",
		OwnerToken: "tok-1", ClaimExpiresAtUnixNs: time.Now().Add(10 * time.Second).UnixNano(),
	})
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, concKVKey, claimedRaw); err != nil {
		t.Fatalf("复位 CLAIMED 失败: %v", err)
	}
	const nConc = 6
	results := make([]*nervv1.OpResult, nConc)
	errs := make([]error, nConc)
	gate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < nConc; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			results[idx], errs[idx] = hub1.backend.finalizeDecideCardControlOp(ctx, concKey, "card-r11-conc", concDigest)
		}(i)
	}
	close(gate)
	wg.Wait()
	for i := 0; i < nConc; i++ {
		if errs[i] != nil || results[i].GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("R11-P1-02 并发收口[%d] 失败: res=%+v err=%v", i, results[i], errs[i])
		}
		if !proto.Equal(results[0], results[i]) {
			t.Fatalf("R11-P1-02 并发收口[%d] 返回了不一致的回执", i)
		}
	}

	// 3) R11-P1-02b：已决卡但控制记录仍停留在 CLAIMED（模拟限容写回执失败后解除限容重启）->
	//    重启 Hub 后 StartHubControlLoop 自动调用 reconcilePendingDecideOps 将控制记录收敛为 PUBLISHED，
	//    无需再次调 DecideCard，LookupOperation 即返 ACCEPTED！
	recDig := openCard("card-r11-reconcile")
	recKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/card", OpId: "op-r11-reconcile"}
	recReq := &nervv1.DecideCardRequest{OpKey: recKey, CardId: "card-r11-reconcile", ExpectedCardRev: 1, ActionDigest: recDig, DecisionOptionId: "deny"}
	if _, err := hub1.backend.DecideCard(ownerCtx, recReq); err != nil {
		t.Fatalf("对账基线 DecideCard 失败: %v", err)
	}
	recKVKey := encodeSafeKVKey(opKeyID(recKey))
	recClaimedRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r11-reconcile", DecideIntentDigest: decideIntentDigest(recReq), State: "CLAIMED",
		OwnerToken: "tok-reconcile", ClaimExpiresAtUnixNs: time.Now().Add(30 * time.Second).UnixNano(),
	})
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, recKVKey, recClaimedRaw); err != nil {
		t.Fatalf("写入待自愈 CLAIMED 控制记录失败: %v", err)
	}
	// 重启前 LookupOperation 必诚实返 UNKNOWN
	lkBefore, err := hub1.backend.LookupOperation(ownerCtx, recKey)
	if err != nil || lkBefore.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("重启前 CLAIMED 控制记录查账应返 UNKNOWN，实际 resp=%+v err=%v", lkBefore, err)
	}
	// 同键重试遇已取消 ctx（模拟控制回执 KV 写失败）-> 绝不可吞错返 ACCEPTED！
	canceledCtx, cancelNow := context.WithCancel(ownerCtx)
	cancelNow()
	if r, err := hub1.backend.DecideCard(canceledCtx, recReq); err == nil {
		t.Fatalf("R11-P1-02 违例：控制回执写入失败时同键重试严禁吞错返 ACCEPTED！实际 resp=%+v", r)
	}

	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 R11 Hub1 失败: %v", err)
	}
	hub2, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("重启 R11 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())

	// 重启后无需再次 DecideCard，reconcilePendingDecideOps 必须已自动推进为 PUBLISHED 且 LookupOperation 返 ACCEPTED！
	lkAfter, err := hub2.backend.LookupOperation(ownerCtx, recKey)
	if err != nil || lkAfter.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("R11-P1-02 违例：重启后 reconcilePendingDecideOps 未能将已决卡 CLAIMED 控制记录自愈为 ACCEPTED，实际 resp=%+v err=%v", lkAfter, err)
	}
}

// TestR12_DecideCardStateMachineHardening 验证第 12 轮终审 DecideCard 状态机 4 处同源边界：
// 1) R12-P1-01：周期巡检绝不删除过期 CLAIMED 占位，跨租期慢首请期间第二卡复用同 OpKey 必报 IDEMPOTENCY_CONFLICT 且不被改写；
// 2) R12-P1-02：同卡竞争败者 op1（卡已被 op2 决定）重试绝不可返 ACCEPTED 或落盘 PUBLISHED，自身占位清理并明确报错；
// 3) R12-P1-03：启动强清理遇 loadCardRecord 非 NOT_FOUND 错误（取消/解码错）严禁误删 CLAIMED 占位，卡片恢复可读后自动自愈为 ACCEPTED；
// 4) R12-P1-04：第 10 轮历史同键多卡（2 张卡均带同一 OpKey）升级重放任一卡均保守返 IDEMPOTENCY_CONFLICT 且不改动原控制记录！
func TestR12_DecideCardStateMachineHardening(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r12",
		AuthorityName:  "R12 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R12 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())
	hub.backend.stopControlLoops()

	ownerCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer: "hub-r12", SubjectId: "owner-alice", OwnerId: "owner-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
	})
	openCard := func(cardID string) []byte {
		dig := []byte("dig-" + cardID)
		rawOpen, _ := proto.Marshal(&nervv1.CardOpenedEvent{
			CardId: cardID, CardRev: 1, OwnerId: "owner-alice", AuthorityId: "hub-r12",
			TargetNodeId: "node-r12", ActionType: "native_permission", ActionDigest: dig,
		})
		if err := hub.backend.handleCardOpenedControl(ctx, &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1", AuthorityId: "hub-r12", PayloadType: payloadTypeCardOpened, Payload: rawOpen,
		}); err != nil {
			t.Fatalf("开卡 %s 失败: %v", cardID, err)
		}
		return dig
	}

	// 1) R12-P1-01：周期巡检（forceClean=false）绝不删过期 CLAIMED，第二卡复用同 OpKey 必冲突！
	dig1 := openCard("card-r12-slow-1")
	dig2 := openCard("card-r12-slow-2")
	slowKey := &nervv1.OpKey{Issuer: "hub-r12", SubjectId: "owner-alice", TargetScope: "hub-r12/card", OpId: "op-r12-slow"}
	slowReq1 := &nervv1.DecideCardRequest{OpKey: slowKey, CardId: "card-r12-slow-1", ExpectedCardRev: 1, ActionDigest: dig1, DecisionOptionId: "deny"}
	slowKVKey := encodeSafeKVKey(opKeyID(slowKey))
	expiredClaim, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r12-slow-1", DecideIntentDigest: decideIntentDigest(slowReq1),
		State: "CLAIMED", OwnerToken: "slow-owner-1", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
	})
	if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, slowKVKey, expiredClaim); err != nil {
		t.Fatalf("写入过期 CLAIMED 失败: %v", err)
	}
	hub.backend.reconcilePendingDecideOps(ctx, false)
	hub.backend.reconcilePendingDecideOps(ctx, false)
	if _, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, slowKVKey); err != nil {
		t.Fatalf("R12-P1-01 违例：周期巡检(forceClean=false)误删了仍在执行中的 CLAIMED 占位: err=%v", err)
	}
	// 第二张卡尝试复用同一 OpKey -> 必须立刻硬拒 IDEMPOTENCY_CONFLICT，且第二张卡保持 OPEN@1！
	if _, err := hub.backend.DecideCard(ownerCtx, &nervv1.DecideCardRequest{
		OpKey: slowKey, CardId: "card-r12-slow-2", ExpectedCardRev: 1, ActionDigest: dig2, DecisionOptionId: "deny",
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R12-P1-01 违例：慢首请占位仍在时第二卡复用同 OpKey 必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}
	if rec2, _, err := hub.backend.loadCardRecord(ctx, "card-r12-slow-2"); err != nil || rec2.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN || rec2.Card.GetCardRev() != 1 {
		t.Fatalf("R12-P1-01 违例：第二卡绝不可被改写: rec=%+v err=%v", rec2, err)
	}

	// 2) R12-P1-02：同卡竞争败者 op1（卡已被 op2 决定）重试绝不可返 ACCEPTED 或写 PUBLISHED！
	raceDig := openCard("card-r12-race")
	op1 := &nervv1.OpKey{Issuer: "hub-r12", SubjectId: "owner-alice", TargetScope: "hub-r12/card", OpId: "op-r12-loser-1"}
	op2 := &nervv1.OpKey{Issuer: "hub-r12", SubjectId: "owner-alice", TargetScope: "hub-r12/card", OpId: "op-r12-winner-2"}
	req1 := &nervv1.DecideCardRequest{OpKey: op1, CardId: "card-r12-race", ExpectedCardRev: 1, ActionDigest: raceDig, DecisionOptionId: "deny"}
	req2 := &nervv1.DecideCardRequest{OpKey: op2, CardId: "card-r12-race", ExpectedCardRev: 1, ActionDigest: raceDig, DecisionOptionId: "deny"}
	op1KVKey := encodeSafeKVKey(opKeyID(op1))
	op1Claim, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r12-race", DecideIntentDigest: decideIntentDigest(req1),
		State: "CLAIMED", OwnerToken: "loser-tok", ClaimExpiresAtUnixNs: time.Now().Add(10 * time.Second).UnixNano(),
	})
	if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, op1KVKey, op1Claim); err != nil {
		t.Fatalf("写入败者 op1 占位失败: %v", err)
	}
	// op2 胜出决定 card-r12-race
	if r2, err := hub.backend.DecideCard(ownerCtx, req2); err != nil || r2.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("胜者 op2 DecideCard 失败: resp=%+v err=%v", r2, err)
	}
	// 败者 op1 重试必须报错（绝不可返 ACCEPTED 也不落盘 PUBLISHED！）
	if r1, err := hub.backend.DecideCard(ownerCtx, req1); err == nil {
		t.Fatalf("R12-P1-02 违例：竞争败者 op1 重试严禁返回 ACCEPTED！实际 resp=%+v", r1)
	}
	if _, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, op1KVKey); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("R12-P1-02 违例：竞争败者 op1 占位应被清理而非升级 PUBLISHED，实际 err=%v", err)
	}
	// 纵深验证：直调 finalizeDecideCardControlOp 亦必须硬拒败者 op1！
	if _, err := hub.backend.finalizeDecideCardControlOp(ctx, op1, "card-r12-race", decideIntentDigest(req1)); err == nil {
		t.Fatal("R12-P1-02 违例：finalizeDecideCardControlOp 绝不可为竞争败者 op1 收口 PUBLISHED")
	}

	// 3) R12-P1-03：启动对账遇非 NOT_FOUND 错误（解码错/取消错）严禁误删 CLAIMED 占位，恢复后自动自愈！
	faultDig := openCard("card-r12-fault")
	faultOp := &nervv1.OpKey{Issuer: "hub-r12", SubjectId: "owner-alice", TargetScope: "hub-r12/card", OpId: "op-r12-fault"}
	faultReq := &nervv1.DecideCardRequest{OpKey: faultOp, CardId: "card-r12-fault", ExpectedCardRev: 1, ActionDigest: faultDig, DecisionOptionId: "deny"}
	if _, err := hub.backend.DecideCard(ownerCtx, faultReq); err != nil {
		t.Fatalf("fault 基线 DecideCard 失败: %v", err)
	}
	validCardEntry, err := hub.Transport.KVStore().Get(ctx, kvBucketCards, "card-r12-fault")
	if err != nil {
		t.Fatalf("读取有效卡字节失败: %v", err)
	}
	faultKVKey := encodeSafeKVKey(opKeyID(faultOp))
	faultClaimRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r12-fault", DecideIntentDigest: decideIntentDigest(faultReq),
		State: "CLAIMED", OwnerToken: "fault-tok", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
	})
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketControlOps, faultKVKey, faultClaimRaw); err != nil {
		t.Fatalf("写入 fault CLAIMED 失败: %v", err)
	}
	// 注入临时损坏字节使 loadCardRecord 报解码错（非 NOT_FOUND）-> 启动强清理绝不可删除 CLAIMED 占位！
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketCards, "card-r12-fault", []byte("{corrupt-json")); err != nil {
		t.Fatalf("注入损坏卡记录失败: %v", err)
	}
	hub.backend.reconcilePendingDecideOps(ctx, true)
	if _, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, faultKVKey); err != nil {
		t.Fatalf("R12-P1-03 违例：启动强清理在 loadCardRecord 非 NOT_FOUND 错误时误删了 CLAIMED 占位: err=%v", err)
	}
	// 恢复合法卡片记录 -> 下次周期巡检自动推进为 PUBLISHED，LookupOperation 返 ACCEPTED！
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketCards, "card-r12-fault", validCardEntry.Value); err != nil {
		t.Fatalf("恢复合法卡记录失败: %v", err)
	}
	hub.backend.reconcilePendingDecideOps(ctx, false)
	if lk, err := hub.backend.LookupOperation(ownerCtx, faultOp); err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("R12-P1-03 违例：恢复可读后周期对账未自愈为 ACCEPTED: lk=%+v err=%v", lk, err)
	}

	// 4) R12-P1-04：第 10 轮历史同键双卡（card-dup-1 与 card-dup-2 均带同一 OpKey）升级重放任一卡均保守冲突且不改动原控制记录！
	dupDig1 := openCard("card-r12-dup-1")
	dupDig2 := openCard("card-r12-dup-2")
	dupOp := &nervv1.OpKey{Issuer: "hub-r12", SubjectId: "owner-alice", TargetScope: "hub-r12/card", OpId: "op-r12-legacy-dup"}
	dupReq1 := &nervv1.DecideCardRequest{OpKey: dupOp, CardId: "card-r12-dup-1", ExpectedCardRev: 1, ActionDigest: dupDig1, DecisionOptionId: "deny"}
	dupReq2 := &nervv1.DecideCardRequest{OpKey: dupOp, CardId: "card-r12-dup-2", ExpectedCardRev: 1, ActionDigest: dupDig2, DecisionOptionId: "deny"}
	dupOpPB, _ := proto.Marshal(dupOp)
	for _, item := range []struct {
		cid string
		dig []byte
		req *nervv1.DecideCardRequest
	}{
		{"card-r12-dup-1", dupDig1, dupReq1},
		{"card-r12-dup-2", dupDig2, dupReq2},
	} {
		rec, kvRev, err := hub.backend.loadCardRecord(ctx, item.cid)
		if err != nil {
			t.Fatalf("加载 %s 失败: %v", item.cid, err)
		}
		rec.Card.State = nervv1.CardState_CARD_STATE_DECIDED
		rec.Card.CardRev = 2
		rec.DecideOpKeyPB = dupOpPB
		rec.DecideIntentDigest = decideIntentDigest(item.req)
		raw, _ := encodeCardRecord(rec)
		if _, err := hub.Transport.KVStore().Update(ctx, kvBucketCards, item.cid, raw, kvRev); err != nil {
			t.Fatalf("构造历史同键双卡 %s 失败: %v", item.cid, err)
		}
	}
	dupKVKey := encodeSafeKVKey(opKeyID(dupOp))
	origLegacyPB, _ := proto.Marshal(hub.backend.buildAcceptedOp(dupOp))
	origLegacyRaw, _ := json.Marshal(storedControlOp{OpResultPB: origLegacyPB, State: "PUBLISHED"})
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketControlOps, dupKVKey, origLegacyRaw); err != nil {
		t.Fatalf("写入历史旧格式控制记录失败: %v", err)
	}
	if _, err := hub.backend.DecideCard(ownerCtx, dupReq1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R12-P1-04 违例：历史同键双卡重放第 1 卡必须保守返 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}
	if _, err := hub.backend.DecideCard(ownerCtx, dupReq2); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R12-P1-04 违例：历史同键双卡重放第 2 卡必须保守返 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}
	afterEntry, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, dupKVKey)
	if err != nil || string(afterEntry.Value) != string(origLegacyRaw) {
		t.Fatalf("R12-P1-04 违例：保守拒绝后严禁改动原历史控制记录！got=%q want=%q err=%v", string(afterEntry.Value), string(origLegacyRaw), err)
	}
}

// TestR13_DecideCardUltimateBoundaryHardening 验证第 13 轮终审 4 项扩展边界 + 并发 CAS 收敛：
// 1) R13-P1-01：同进程内进入 COMMITTING 后即使租期已过且首卡已过期，同参重试严禁降级或删除占位，第二卡复用同 OpKey 仍必冲突；
// 2) R13-P1-02：客户端重试遇 loadCardRecord 非 NOT_FOUND 错误（解码错）立即原错返回，绝不接管或删除原占位；
// 3) R13-P1-03：v10->v12->本版链式升级（第 12 版已填 Kind/CardID/PUBLISHED 但 UniquenessVerifiedVersion==0）在多卡歧义时必须重核全桶并保守冲突且不改原控制记录；
// 4) R13-P1-04：第 10 版已决卡缺失控制回执升级后，跨卡重用硬拒 IDEMPOTENCY_CONFLICT、同卡同参诚实返 OUTCOME_UNKNOWN、LookupOperation 返 OUTCOME_STATUS_UNKNOWN；
// 5) §5 并发写卡 CAS 冲突收敛：同键同参下写卡 CAS 落败但目标卡已被同 OpKey 落盘决定时，收敛返回 ACCEPTED！
func TestR13_DecideCardUltimateBoundaryHardening(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r13",
		AuthorityName:  "R13 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R13 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())
	hub.backend.stopControlLoops()

	ownerCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer: "hub-r13", SubjectId: "owner-alice", OwnerId: "owner-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
	})
	openCard := func(cardID string, expiresAt time.Time) []byte {
		dig := []byte("dig-" + cardID)
		ev := &nervv1.CardOpenedEvent{
			CardId: cardID, CardRev: 1, OwnerId: "owner-alice", AuthorityId: "hub-r13",
			TargetNodeId: "node-r13", ActionType: "native_permission", ActionDigest: dig,
		}
		if !expiresAt.IsZero() {
			ev.ExpiresAt = timestamppb.New(expiresAt)
		}
		rawOpen, _ := proto.Marshal(ev)
		if err := hub.backend.handleCardOpenedControl(ctx, &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1", AuthorityId: "hub-r13", PayloadType: payloadTypeCardOpened, Payload: rawOpen,
		}); err != nil {
			t.Fatalf("开卡 %s 失败: %v", cardID, err)
		}
		return dig
	}

	// 1) R13-P1-01：同进程 COMMITTING 跨租期且首卡已过期 -> 同参重试诚实返 OUTCOME_UNKNOWN（绝不降级/删占位），第二卡必报 IDEMPOTENCY_CONFLICT！
	expDigA := openCard("card-r13-exp-a", time.Now().Add(-1*time.Second))
	expDigB := openCard("card-r13-exp-b", time.Now().Add(5*time.Minute))
	expKey := &nervv1.OpKey{Issuer: "hub-r13", SubjectId: "owner-alice", TargetScope: "hub-r13/card", OpId: "op-r13-committing"}
	expReqA := &nervv1.DecideCardRequest{OpKey: expKey, CardId: "card-r13-exp-a", ExpectedCardRev: 1, ActionDigest: expDigA, DecisionOptionId: "deny"}
	expKVKey := encodeSafeKVKey(opKeyID(expKey))
	committingRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r13-exp-a", DecideIntentDigest: decideIntentDigest(expReqA),
		UniquenessVerifiedVersion: currentDecideUniquenessVersion, OwnerBootID: hub.backend.bootID,
		State: "COMMITTING", OwnerToken: "slow-commit-tok", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
	})
	if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, expKVKey, committingRaw); err != nil {
		t.Fatalf("写入同进程 COMMITTING 失败: %v", err)
	}
	shortCtx, shortCancel := context.WithTimeout(ownerCtx, 120*time.Millisecond)
	_, retryErr := hub.backend.DecideCard(shortCtx, expReqA)
	shortCancel()
	if retryErr == nil {
		t.Fatal("R13-P1-01 违例：同进程 COMMITTING 期间首卡未决时重试绝不可返回成功")
	}
	// 占位必须仍保持 COMMITTING 未被降级或删除！
	curEntry, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, expKVKey)
	if err != nil {
		t.Fatalf("R13-P1-01 违例：同进程 COMMITTING 占位被误删！err=%v", err)
	}
	var curOp storedControlOp
	if json.Unmarshal(curEntry.Value, &curOp) != nil || curOp.State != "COMMITTING" || curOp.OwnerToken != "slow-commit-tok" {
		t.Fatalf("R13-P1-01 违例：同进程 COMMITTING 占位被降级或接管！got=%+v", curOp)
	}
	// 第二张卡复用同 OpKey 仍必被硬拒！
	if _, err := hub.backend.DecideCard(ownerCtx, &nervv1.DecideCardRequest{
		OpKey: expKey, CardId: "card-r13-exp-b", ExpectedCardRev: 1, ActionDigest: expDigB, DecisionOptionId: "deny",
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R13-P1-01 违例：同进程 COMMITTING 期间第二卡必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}

	// 2) R13-P1-02：客户端重试遇 loadCardRecord 非 NOT_FOUND 错误（损坏解码错）立即原错返回，绝不接管或删除原占位！
	r2Dig := openCard("card-r13-readerr", time.Now().Add(5*time.Minute))
	r2Key := &nervv1.OpKey{Issuer: "hub-r13", SubjectId: "owner-alice", TargetScope: "hub-r13/card", OpId: "op-r13-readerr"}
	r2Req := &nervv1.DecideCardRequest{OpKey: r2Key, CardId: "card-r13-readerr", ExpectedCardRev: 1, ActionDigest: r2Dig, DecisionOptionId: "deny"}
	r2KVKey := encodeSafeKVKey(opKeyID(r2Key))
	r2Claim, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r13-readerr", DecideIntentDigest: decideIntentDigest(r2Req),
		UniquenessVerifiedVersion: currentDecideUniquenessVersion, OwnerBootID: "dead-boot-old",
		State: "CLAIMED", OwnerToken: "orig-r2-tok", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
	})
	if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, r2KVKey, r2Claim); err != nil {
		t.Fatalf("写入 r2 CLAIMED 失败: %v", err)
	}
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketCards, "card-r13-readerr", []byte("{corrupt-card-r13")); err != nil {
		t.Fatalf("注入损坏卡失败: %v", err)
	}
	if _, err := hub.backend.DecideCard(ownerCtx, r2Req); err == nil {
		t.Fatal("R13-P1-02 违例：读卡损坏时客户端重试应原错返回")
	}
	r2After, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, r2KVKey)
	if err != nil {
		t.Fatalf("R13-P1-02 违例：客户端重试读卡失败时误删了原占位: err=%v", err)
	}
	var r2Op storedControlOp
	if json.Unmarshal(r2After.Value, &r2Op) != nil || r2Op.OwnerToken != "orig-r2-tok" {
		t.Fatalf("R13-P1-02 违例：客户端重试读卡失败时误接管换代了原占位: %+v", r2Op)
	}
	// 恢复掉损坏卡（删除之）避免干扰后续全桶扫描测试
	_ = hub.Transport.KVStore().Delete(ctx, kvBucketCards, "card-r13-readerr", 0)

	// 3) R13-P1-03：v10->v12->本版链式升级（UniquenessVerifiedVersion==0 且已被 v12 写上 Kind/CardID/PUBLISHED）遇双卡歧义必重核全桶并保守冲突！
	c12Dig1 := openCard("card-r13-v12-1", time.Now().Add(5*time.Minute))
	c12Dig2 := openCard("card-r13-v12-2", time.Now().Add(5*time.Minute))
	c12Key := &nervv1.OpKey{Issuer: "hub-r13", SubjectId: "owner-alice", TargetScope: "hub-r13/card", OpId: "op-r13-v12-chain"}
	c12Req1 := &nervv1.DecideCardRequest{OpKey: c12Key, CardId: "card-r13-v12-1", ExpectedCardRev: 1, ActionDigest: c12Dig1, DecisionOptionId: "deny"}
	c12Req2 := &nervv1.DecideCardRequest{OpKey: c12Key, CardId: "card-r13-v12-2", ExpectedCardRev: 1, ActionDigest: c12Dig2, DecisionOptionId: "deny"}
	c12KeyPB, _ := proto.Marshal(c12Key)
	for _, it := range []struct {
		cid string
		req *nervv1.DecideCardRequest
	}{{"card-r13-v12-1", c12Req1}, {"card-r13-v12-2", c12Req2}} {
		rec, kvRev, _ := hub.backend.loadCardRecord(ctx, it.cid)
		rec.Card.State = nervv1.CardState_CARD_STATE_DECIDED
		rec.Card.CardRev = 2
		rec.DecideOpKeyPB = c12KeyPB
		rec.DecideIntentDigest = decideIntentDigest(it.req)
		raw, _ := encodeCardRecord(rec)
		_, _ = hub.Transport.KVStore().Update(ctx, kvBucketCards, it.cid, raw, kvRev)
	}
	c12KVKey := encodeSafeKVKey(opKeyID(c12Key))
	v12PubPB, _ := proto.Marshal(hub.backend.buildAcceptedOp(c12Key))
	v12PubRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r13-v12-1", DecideIntentDigest: decideIntentDigest(c12Req1),
		UniquenessVerifiedVersion: 0, // v12 旧记录未携带版本 2 背书！
		OpResultPB: v12PubPB, State: "PUBLISHED",
	})
	if _, err := hub.Transport.KVStore().Put(ctx, kvBucketControlOps, c12KVKey, v12PubRaw); err != nil {
		t.Fatalf("写入 v12 链式升级控制记录失败: %v", err)
	}
	if _, err := hub.backend.DecideCard(ownerCtx, c12Req1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R13-P1-03 违例：v10->v12->本版链式升级双卡歧义必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}
	v12After, _ := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, c12KVKey)
	if string(v12After.Value) != string(v12PubRaw) {
		t.Fatalf("R13-P1-03 违例：保守拒绝后严禁改动原 v12 控制记录")
	}

	// 4) R13-P1-04：第 10 版已决卡缺失控制回执升级后，跨卡重用硬拒 IDEMPOTENCY_CONFLICT、同卡同参返 OUTCOME_UNKNOWN、LookupOperation 返 OUTCOME_STATUS_UNKNOWN！
	missDig1 := openCard("card-r13-miss-1", time.Now().Add(5*time.Minute))
	missDig2 := openCard("card-r13-miss-2", time.Now().Add(5*time.Minute))
	missKey := &nervv1.OpKey{Issuer: "hub-r13", SubjectId: "owner-alice", TargetScope: "hub-r13/card", OpId: "op-r13-missing-rcpt"}
	missReq1 := &nervv1.DecideCardRequest{OpKey: missKey, CardId: "card-r13-miss-1", ExpectedCardRev: 1, ActionDigest: missDig1, DecisionOptionId: "deny"}
	missReq2 := &nervv1.DecideCardRequest{OpKey: missKey, CardId: "card-r13-miss-2", ExpectedCardRev: 1, ActionDigest: missDig2, DecisionOptionId: "deny"}
	missKeyPB, _ := proto.Marshal(missKey)
	mRec, mRev, _ := hub.backend.loadCardRecord(ctx, "card-r13-miss-1")
	mRec.Card.State = nervv1.CardState_CARD_STATE_DECIDED
	mRec.Card.CardRev = 2
	mRec.DecideOpKeyPB = missKeyPB
	mRec.DecideIntentDigest = decideIntentDigest(missReq1)
	mRaw, _ := encodeCardRecord(mRec)
	_, _ = hub.Transport.KVStore().Update(ctx, kvBucketCards, "card-r13-miss-1", mRaw, mRev)
	// 确认控制桶无该键时 LookupOperation 诚实返 UNKNOWN（绝不返 NOT_FOUND！）
	lkMiss, err := hub.backend.LookupOperation(ownerCtx, missKey)
	if err != nil || lkMiss.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("R13-P1-04 违例：历史已决卡缺控制回执时 LookupOperation 应返 OUTCOME_STATUS_UNKNOWN，实际 lk=%+v err=%v", lkMiss, err)
	}
	// 用同一 OpKey 尝试决定第二张卡 -> 必须硬拒 IDEMPOTENCY_CONFLICT 且第二张卡保持 OPEN@1！
	if _, err := hub.backend.DecideCard(ownerCtx, missReq2); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("R13-P1-04 违例：缺控制回执历史已决卡同键跨卡必须硬拒 IDEMPOTENCY_CONFLICT，实际 err=%v", err)
	}
	if rec2, _, err := hub.backend.loadCardRecord(ctx, "card-r13-miss-2"); err != nil || rec2.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		t.Fatalf("R13-P1-04 违例：第二张卡绝不可被改写: rec2=%+v err=%v", rec2, err)
	}
	// 同卡同参重试 -> 诚实返 ERROR_CODE_OUTCOME_UNKNOWN（原首回执已丢失）！
	if _, err := hub.backend.DecideCard(ownerCtx, missReq1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("R13-P1-04 违例：缺控制回执唯一匹配同卡同参应诚实返 ERROR_CODE_OUTCOME_UNKNOWN，实际 err=%v", err)
	}
}

// TestR14_HistoricalClaimedAndVersion2UniquenessReverification 验证第 14 轮终审唯一剩余缺口（R13-P1-03）：
// 1) 双卡同 OpKey + 历史 CLAIMED（分别测试 UniquenessVerifiedVersion=0 与中间版=2）：
//    启动对账 reconcilePendingDecideOps 绝不可升级为 PUBLISHED 或写版本 3，必须保持原记录与原修订不变；
//    公开 LookupOperation 保持 UNKNOWN，重放第 1 卡与第 2 卡均返 IDEMPOTENCY_CONFLICT 且不改动原控制记录；
// 2) 单卡同 OpKey + 历史 CLAIMED（版本 0 与版本 2）正对照：
//    启动对账自动升级为 PUBLISHED + UniquenessVerifiedVersion=3，LookupOperation 与原参重放均返 ACCEPTED！
func TestR14_HistoricalClaimedAndVersion2UniquenessReverification(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r14",
		AuthorityName:  "R14 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("启动 R14 Hub 失败: %v", err)
	}
	defer hub.Close(context.Background())
	hub.backend.stopControlLoops()

	ownerCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer: "hub-r14", SubjectId: "owner-alice", OwnerId: "owner-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
	})
	seedDecidedCard := func(cardID string, opKey *nervv1.OpKey, opt string) (*nervv1.DecideCardRequest, []byte) {
		dig := []byte("dig-" + cardID)
		rawOpen, _ := proto.Marshal(&nervv1.CardOpenedEvent{
			CardId: cardID, CardRev: 1, OwnerId: "owner-alice", AuthorityId: "hub-r14",
			TargetNodeId: "node-r14", ActionType: "native_permission", ActionDigest: dig,
		})
		if err := hub.backend.handleCardOpenedControl(ctx, &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1", AuthorityId: "hub-r14", PayloadType: payloadTypeCardOpened, Payload: rawOpen,
		}); err != nil {
			t.Fatalf("开卡 %s 失败: %v", cardID, err)
		}
		req := &nervv1.DecideCardRequest{OpKey: opKey, CardId: cardID, ExpectedCardRev: 1, ActionDigest: dig, DecisionOptionId: opt}
		opPB, _ := proto.Marshal(opKey)
		rec, kvRev, err := hub.backend.loadCardRecord(ctx, cardID)
		if err != nil {
			t.Fatalf("读取 %s 失败: %v", cardID, err)
		}
		rec.Card.State = nervv1.CardState_CARD_STATE_DECIDED
		rec.Card.CardRev = 2
		rec.DecideOpKeyPB = opPB
		rec.DecideIntentDigest = decideIntentDigest(req)
		raw, _ := encodeCardRecord(rec)
		if _, err := hub.Transport.KVStore().Update(ctx, kvBucketCards, cardID, raw, kvRev); err != nil {
			t.Fatalf("写入已决卡 %s 失败: %v", cardID, err)
		}
		return req, dig
	}

	// 1) 负例：双卡同 OpKey + 历史 CLAIMED（分别测 version=0 与中间版 version=2）
	for _, oldVer := range []uint32{0, 2} {
		opKey := &nervv1.OpKey{Issuer: "hub-r14", SubjectId: "owner-alice", TargetScope: "hub-r14/card", OpId: fmt.Sprintf("op-r14-dup-v%d", oldVer)}
		req1, _ := seedDecidedCard(fmt.Sprintf("card-r14-dup1-v%d", oldVer), opKey, "deny")
		req2, _ := seedDecidedCard(fmt.Sprintf("card-r14-dup2-v%d", oldVer), opKey, "deny")
		opKVKey := encodeSafeKVKey(opKeyID(opKey))
		origClaimRaw, _ := json.Marshal(storedControlOp{
			Kind: "decide_card", CardID: req1.GetCardId(), DecideIntentDigest: decideIntentDigest(req1),
			UniquenessVerifiedVersion: oldVer, OwnerBootID: "old-boot-v12",
			State: "CLAIMED", OwnerToken: "old-tok", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
		})
		origRev, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, opKVKey, origClaimRaw)
		if err != nil {
			t.Fatalf("写入旧 CLAIMED(v%d) 失败: %v", oldVer, err)
		}

		// 启动对账：绝不可升级 PUBLISHED 或写版本 3，修订号与载荷必须完全不变！
		hub.backend.reconcilePendingDecideOps(ctx, true)
		afterRecon, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, opKVKey)
		if err != nil || afterRecon.Revision != origRev || string(afterRecon.Value) != string(origClaimRaw) {
			t.Fatalf("R14(v%d) 违例：双卡歧义启动对账绝不可改动原 CLAIMED 记录！rev=%d(want %d) val=%s err=%v",
				oldVer, afterRecon.Revision, origRev, string(afterRecon.Value), err)
		}
		// 公开查账必须维持 UNKNOWN（绝非 ACCEPTED）！
		if lk, err := hub.backend.LookupOperation(ownerCtx, opKey); err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
			t.Fatalf("R14(v%d) 违例：双卡歧义 LookupOperation 应保持 UNKNOWN，实际 lk=%+v err=%v", oldVer, lk, err)
		}
		// 重放第 1 卡与第 2 卡均必须报 IDEMPOTENCY_CONFLICT，且不改动控制记录！
		if _, err := hub.backend.DecideCard(ownerCtx, req1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R14(v%d) 违例：双卡歧义重放第 1 卡必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", oldVer, err)
		}
		if _, err := hub.backend.DecideCard(ownerCtx, req2); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R14(v%d) 违例：双卡歧义重放第 2 卡必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", oldVer, err)
		}
		afterReplay, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, opKVKey)
		if err != nil || afterReplay.Revision != origRev {
			t.Fatalf("R14(v%d) 违例：双卡冲突重放后原控制记录修订号被改动: got=%d want=%d", oldVer, afterReplay.Revision, origRev)
		}
	}

	// 2) 正对照：单卡唯一归属 + 历史 CLAIMED（version=0 与 version=2）-> 启动对账自动升级 PUBLISHED + 版本 3！
	for _, oldVer := range []uint32{0, 2} {
		opKey := &nervv1.OpKey{Issuer: "hub-r14", SubjectId: "owner-alice", TargetScope: "hub-r14/card", OpId: fmt.Sprintf("op-r14-ok-v%d", oldVer)}
		req1, _ := seedDecidedCard(fmt.Sprintf("card-r14-ok-v%d", oldVer), opKey, "deny")
		opKVKey := encodeSafeKVKey(opKeyID(opKey))
		origClaimRaw, _ := json.Marshal(storedControlOp{
			Kind: "decide_card", CardID: req1.GetCardId(), DecideIntentDigest: decideIntentDigest(req1),
			UniquenessVerifiedVersion: oldVer, OwnerBootID: "old-boot-ok",
			State: "CLAIMED", OwnerToken: "ok-tok", ClaimExpiresAtUnixNs: time.Now().Add(-5 * time.Second).UnixNano(),
		})
		if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, opKVKey, origClaimRaw); err != nil {
			t.Fatalf("写入单卡旧 CLAIMED(v%d) 失败: %v", oldVer, err)
		}
		hub.backend.reconcilePendingDecideOps(ctx, true)
		upEntry, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, opKVKey)
		if err != nil {
			t.Fatalf("单卡正对照(v%d) 升级后读取控制记录失败: %v", oldVer, err)
		}
		var upRec storedControlOp
		if json.Unmarshal(upEntry.Value, &upRec) != nil || upRec.State != "PUBLISHED" || upRec.UniquenessVerifiedVersion != currentDecideUniquenessVersion {
			t.Fatalf("单卡正对照(v%d) 应升级为 PUBLISHED + 版本 %d，实际=%+v", oldVer, currentDecideUniquenessVersion, upRec)
		}
		if lk, err := hub.backend.LookupOperation(ownerCtx, opKey); err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("单卡正对照(v%d) LookupOperation 应返 ACCEPTED，实际 lk=%+v err=%v", oldVer, lk, err)
		}
		if r, err := hub.backend.DecideCard(ownerCtx, req1); err != nil || r.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("单卡正对照(v%d) 原参重放应返 ACCEPTED，实际 r=%+v err=%v", oldVer, r, err)
		}
	}

	// 3) 第 15 轮 R13-P1-03 公开查账 4 状态矩阵（"" / CLAIMED / COMMITTING / PUBLISHED(v2) × 双卡歧义 vs 单卡唯一）+ 读卡故障不回退 opsFallback！
	for _, stTC := range []struct {
		name  string
		kind  string
		state string
		ver   uint32
		withR bool
	}{
		{name: "legacy_empty", kind: "", state: "", ver: 0, withR: true},
		{name: "v2_claimed", kind: "decide_card", state: "CLAIMED", ver: 2, withR: false},
		{name: "v2_committing", kind: "decide_card", state: "COMMITTING", ver: 2, withR: false},
		{name: "v2_published", kind: "decide_card", state: "PUBLISHED", ver: 2, withR: true},
	} {
		// 3a) 双卡歧义：LookupOperation 必返 OUTCOME_STATUS_UNKNOWN（且 Receipt == nil，绝不回退 opsFallback），双向重放必报 IDEMPOTENCY_CONFLICT，原控制记录字节与修订零变动！
		dupKey := &nervv1.OpKey{Issuer: "hub-r14", SubjectId: "owner-alice", TargetScope: "hub-r14/card", OpId: "op-r15-dup-" + stTC.name}
		dupReq1, _ := seedDecidedCard("card-r15-dup1-"+stTC.name, dupKey, "deny")
		dupReq2, _ := seedDecidedCard("card-r15-dup2-"+stTC.name, dupKey, "deny")
		dupOpKV := encodeSafeKVKey(opKeyID(dupKey))
		rec := storedControlOp{
			Kind: stTC.kind, State: stTC.state, UniquenessVerifiedVersion: stTC.ver,
			OwnerBootID: "old-boot-r15", OwnerToken: "tok-r15",
		}
		if stTC.kind == "decide_card" {
			rec.CardID = dupReq1.GetCardId()
			rec.DecideIntentDigest = decideIntentDigest(dupReq1)
		}
		if stTC.withR {
			pb, _ := proto.Marshal(hub.backend.buildAcceptedOp(dupKey))
			rec.OpResultPB = pb
		}
		// 刻意预填 opsFallback，验证歧义与故障时绝不回退内存缓存！
		hub.backend.cacheOpFallback(dupKey, hub.backend.buildAcceptedOp(dupKey))
		origRaw, _ := json.Marshal(&rec)
		origRev, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, dupOpKV, origRaw)
		if err != nil {
			t.Fatalf("写入 %s 控制记录失败: %v", stTC.name, err)
		}
		lk, err := hub.backend.LookupOperation(ownerCtx, dupKey)
		if err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN || lk.GetReceipt() != nil {
			t.Fatalf("R15(%s) 违例：双卡歧义 LookupOperation 必须返 UNKNOWN 且无 Receipt，实际 lk=%+v err=%v", stTC.name, lk, err)
		}
		if _, err := hub.backend.DecideCard(ownerCtx, dupReq1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R15(%s) 违例：双卡歧义重放卡1应报 IDEMPOTENCY_CONFLICT，实际 err=%v", stTC.name, err)
		}
		if _, err := hub.backend.DecideCard(ownerCtx, dupReq2); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("R15(%s) 违例：双卡歧义重放卡2应报 IDEMPOTENCY_CONFLICT，实际 err=%v", stTC.name, err)
		}
		afterEnt, err := hub.Transport.KVStore().Get(ctx, kvBucketControlOps, dupOpKV)
		if err != nil || afterEnt.Revision != origRev || string(afterEnt.Value) != string(origRaw) {
			t.Fatalf("R15(%s) 违例：双卡歧义查账与重放绝不可改动原控制记录！rev=%d(want %d)", stTC.name, afterEnt.Revision, origRev)
		}

		// 3b) 单卡唯一正对照（对 "" 与 PUBLISHED v2 验证 LookupOperation 正常返 ACCEPTED）
		if stTC.withR {
			okKey := &nervv1.OpKey{Issuer: "hub-r14", SubjectId: "owner-alice", TargetScope: "hub-r14/card", OpId: "op-r15-ok-" + stTC.name}
			okReq, _ := seedDecidedCard("card-r15-ok-"+stTC.name, okKey, "deny")
			okOpKV := encodeSafeKVKey(opKeyID(okKey))
			okRec := storedControlOp{Kind: stTC.kind, State: stTC.state, UniquenessVerifiedVersion: stTC.ver}
			if stTC.kind == "decide_card" {
				okRec.CardID = okReq.GetCardId()
				okRec.DecideIntentDigest = decideIntentDigest(okReq)
			}
			pb, _ := proto.Marshal(hub.backend.buildAcceptedOp(okKey))
			okRec.OpResultPB = pb
			okRaw, _ := json.Marshal(&okRec)
			if _, err := hub.Transport.KVStore().Create(ctx, kvBucketControlOps, okOpKV, okRaw); err != nil {
				t.Fatalf("写入单卡正对照 %s 失败: %v", stTC.name, err)
			}
			if lkOK, err := hub.backend.LookupOperation(ownerCtx, okKey); err != nil || lkOK.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("R15(%s) 单卡唯一正对照 LookupOperation 应返 ACCEPTED，实际 lk=%+v err=%v", stTC.name, lkOK, err)
			}
		}
	}

	// 3c) 读卡故障（损坏卡记录）时 LookupOperation 对未认证 v2 PUBLISHED 记录必须返 UNKNOWN 且绝不回退 opsFallback！
	faultKey := &nervv1.OpKey{Issuer: "hub-r14", SubjectId: "owner-alice", TargetScope: "hub-r14/card", OpId: "op-r15-readfault"}
	faultReq, _ := seedDecidedCard("card-r15-readfault", faultKey, "deny")
	faultOpKV := encodeSafeKVKey(opKeyID(faultKey))
	fPB, _ := proto.Marshal(hub.backend.buildAcceptedOp(faultKey))
	fRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: faultReq.GetCardId(), DecideIntentDigest: decideIntentDigest(faultReq),
		UniquenessVerifiedVersion: 2, OpResultPB: fPB, State: "PUBLISHED",
	})
	_, _ = hub.Transport.KVStore().Create(ctx, kvBucketControlOps, faultOpKV, fRaw)
	hub.backend.cacheOpFallback(faultKey, hub.backend.buildAcceptedOp(faultKey))
	_, _ = hub.Transport.KVStore().Put(ctx, kvBucketCards, "card-r15-readfault", []byte("{corrupt-r15"))
	if lkFault, err := hub.backend.LookupOperation(ownerCtx, faultKey); err != nil || lkFault.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN || lkFault.GetReceipt() != nil {
		t.Fatalf("R15 读卡故障违例：LookupOperation 必须返 UNKNOWN 且无 Receipt（绝不回退 opsFallback），实际 lk=%+v err=%v", lkFault, err)
	}
}

// TestR16_CancelTurnControlOpUnaffectedByCorruptCardAndRestart 验证第 16 轮终审非卡片兼容回归：
// 1) 新版显式 Kind="cancel_turn" 与历史无类型 CancelTurn 控制记录（EffectEvidence.DeliveryStage="native_cancel_ack", L4）：
//    即使 kvBucketCards 中存在无关损坏卡片且带故障重启，LookupOperation 与同参 CancelTurn 重放均 100% 稳定返回原 ACCEPTED 回执；
// 2) DecideCard 跨类型复用上述新/旧 CancelTurn OpKey 必须硬拒 IDEMPOTENCY_CONFLICT；
// 3) 同一损坏卡片故障下，历史未认证（版本<3）DecideCard 查账仍保守返回 UNKNOWN（绝不回退 opsFallback）！
func TestR16_CancelTurnControlOpUnaffectedByCorruptCardAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	hubDir := t.TempDir()
	cfg := CommonFlags{
		DataDir:        hubDir,
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-r16",
		AuthorityName:  "R16 Hub",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}
	hub1, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("启动 R16 Hub1 失败: %v", err)
	}
	hub1.backend.stopControlLoops()

	ownerCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, OwnerId: cfg.OwnerID, Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		},
	})

	makeCancelRes := func(k *nervv1.OpKey, stage, turnID string, upOffset uint64) *nervv1.OpResult {
		return &nervv1.OpResult{
			Key:    proto.Clone(k).(*nervv1.OpKey),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Receipt: &nervv1.Receipt{
				OpKey:         proto.Clone(k).(*nervv1.OpKey),
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				AuthorityId:   cfg.AuthorityID,
				IssuedAt:      timestamppb.Now(),
				EffectEvidence: &nervv1.EffectEvidence{
					EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
					DeliveryStage:  stage,
					EffectRef:      turnID,
					HolderUpOffset: upOffset,
				},
			},
		}
	}

	// 1) 写入新版显式 Kind="cancel_turn"、历史 SDK 无类型（带 DeliveryStage）以及历史 claude/codex/opencode 无类型（空 DeliveryStage + EffectRef/HolderUpOffset）控制记录
	newCancelKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/agent/ag-1", OpId: "op-r16-cancel-new"}
	newCancelRes := makeCancelRes(newCancelKey, "native_cancel_ack", "turn-new-1", 0)
	if err := hub1.backend.recordControlOp(ctx, "cancel_turn", newCancelKey, newCancelRes, "", nil); err != nil {
		t.Fatalf("写入新版 CancelTurn 控制记录失败: %v", err)
	}

	legacyCancelKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/agent/ag-1", OpId: "op-r16-cancel-legacy"}
	legacyCancelRes := makeCancelRes(legacyCancelKey, "native_cancel_ack", "turn-legacy-1", 0)
	legacyCancelPB, _ := proto.Marshal(legacyCancelRes)
	legacyRaw, _ := json.Marshal(storedControlOp{OpResultPB: legacyCancelPB, State: "PUBLISHED"}) // 历史 Kind=""
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(legacyCancelKey)), legacyRaw); err != nil {
		t.Fatalf("写入历史无类型 SDK CancelTurn 控制记录失败: %v", err)
	}

	// claude/codex/opencode 历史格式：DeliveryStage == ""，仅具 EffectRef 或 HolderUpOffset + 双 L4 EFFECT_CONFIRMED
	legacyDriverKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/agent/ag-claude", OpId: "op-r17-cancel-claude"}
	legacyDriverRes := makeCancelRes(legacyDriverKey, "", "turn-claude-1", 42)
	legacyDriverPB, _ := proto.Marshal(legacyDriverRes)
	legacyDriverRaw, _ := json.Marshal(storedControlOp{OpResultPB: legacyDriverPB, State: "PUBLISHED"})
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(legacyDriverKey)), legacyDriverRaw); err != nil {
		t.Fatalf("写入历史 claude/codex/opencode 无类型 CancelTurn 控制记录失败: %v", err)
	}

	// OpenCode 空 turnID 历史格式：DeliveryStage == "" && EffectRef == "" && HolderUpOffset == 0，但具备双 L4 EFFECT_CONFIRMED
	legacyOpenCodeEmptyKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/agent/ag-opencode", OpId: "op-r18-cancel-opencode-empty"}
	legacyOpenCodeEmptyRes := makeCancelRes(legacyOpenCodeEmptyKey, "", "", 0)
	legacyOpenCodeEmptyPB, _ := proto.Marshal(legacyOpenCodeEmptyRes)
	legacyOpenCodeEmptyRaw, _ := json.Marshal(storedControlOp{OpResultPB: legacyOpenCodeEmptyPB, State: "PUBLISHED"})
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(legacyOpenCodeEmptyKey)), legacyOpenCodeEmptyRaw); err != nil {
		t.Fatalf("写入历史 OpenCode 空 turnID 无类型 CancelTurn 控制记录失败: %v", err)
	}

	// 负例校验：错键、L3/L4 不一致、L1 无 EffectEvidence 卡片回执绝不可被误判为历史 CancelTurn！
	wrongKeyRes := makeCancelRes(&nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: "other", OpId: "other-op"}, "", "", 0)
	if isLegacyCancelTurnRecord(&storedControlOp{State: "PUBLISHED"}, wrongKeyRes, legacyOpenCodeEmptyKey) {
		t.Fatal("R18 负例违例：错键回执绝不可被识别为历史 CancelTurn")
	}
	mismatchLvlRes := makeCancelRes(legacyOpenCodeEmptyKey, "native_cancel_ack", "t1", 1)
	mismatchLvlRes.Receipt.EffectEvidence.EvidenceLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
	if isLegacyCancelTurnRecord(&storedControlOp{State: "PUBLISHED"}, mismatchLvlRes, legacyOpenCodeEmptyKey) {
		t.Fatal("R18 负例违例：L3/L4 等级不一致绝不可被识别为历史 CancelTurn")
	}
	l1CardRes := hub1.backend.buildAcceptedOp(legacyOpenCodeEmptyKey)
	if isLegacyCancelTurnRecord(&storedControlOp{State: "PUBLISHED"}, l1CardRes, legacyOpenCodeEmptyKey) {
		t.Fatal("R18 负例违例：L1 无 EffectEvidence 卡片回执绝不可被识别为历史 CancelTurn")
	}

	// 2) 同时写入一条历史未认证 DecideCard（v2 PUBLISHED）以及一条无关损坏卡片记录
	decKey := &nervv1.OpKey{Issuer: cfg.AuthorityID, SubjectId: cfg.OwnerID, TargetScope: cfg.AuthorityID + "/card", OpId: "op-r16-dec-v2"}
	decPB, _ := proto.Marshal(hub1.backend.buildAcceptedOp(decKey))
	decRaw, _ := json.Marshal(storedControlOp{
		Kind: "decide_card", CardID: "card-r16-ok", DecideIntentDigest: "dummy-digest",
		UniquenessVerifiedVersion: 2, OpResultPB: decPB, State: "PUBLISHED",
	})
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(decKey)), decRaw); err != nil {
		t.Fatalf("写入未认证 DecideCard 控制记录失败: %v", err)
	}
	if _, err := hub1.Transport.KVStore().Put(ctx, kvBucketCards, "card-r16-unrelated-corrupt", []byte("{corrupt-unrelated-card")); err != nil {
		t.Fatalf("注入无关损坏卡片失败: %v", err)
	}

	verifyAll := func(tag string, b *appBackend) {
		for _, tc := range []struct {
			name string
			key  *nervv1.OpKey
			want *nervv1.OpResult
		}{
			{"new_cancel", newCancelKey, newCancelRes},
			{"legacy_sdk_cancel", legacyCancelKey, legacyCancelRes},
			{"legacy_claude_empty_stage_cancel", legacyDriverKey, legacyDriverRes},
			{"legacy_opencode_empty_turn_cancel", legacyOpenCodeEmptyKey, legacyOpenCodeEmptyRes},
		} {
			lk, err := b.LookupOperation(ownerCtx, tc.key)
			if err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || !proto.Equal(lk, tc.want) {
				t.Fatalf("[%s] R16 违例(%s)：无关卡片损坏不得影响 CancelTurn 查账，实际 lk=%+v err=%v", tag, tc.name, lk, err)
			}
			rep, err := b.CancelTurn(ownerCtx, &nervv1.CancelTurnRequest{OpKey: tc.key, AgentId: "ag-1"})
			if err != nil || rep.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || !proto.Equal(rep.GetResult(), tc.want) {
				t.Fatalf("[%s] R16 违例(%s)：无关卡片损坏不得影响 CancelTurn 同参重放，实际 rep=%+v err=%v", tag, tc.name, rep, err)
			}
			// DecideCard 跨类型复用 CancelTurn OpKey 必须硬拒 IDEMPOTENCY_CONFLICT！
			if _, err := b.DecideCard(ownerCtx, &nervv1.DecideCardRequest{
				OpKey: tc.key, CardId: "card-r16-unrelated-corrupt", ExpectedCardRev: 1, DecisionOptionId: "deny",
			}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
				t.Fatalf("[%s] R16 违例(%s)：DecideCard 跨类型复用 CancelTurn 键必须报 IDEMPOTENCY_CONFLICT，实际 err=%v", tag, tc.name, err)
			}
		}
		// 对照：同一损坏卡片故障下，历史未认证 DecideCard 查账必须仍保守返 UNKNOWN（绝不回退 opsFallback）！
		b.cacheOpFallback(decKey, b.buildAcceptedOp(decKey))
		if lkDec, err := b.LookupOperation(ownerCtx, decKey); err != nil || lkDec.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN || lkDec.GetReceipt() != nil {
			t.Fatalf("[%s] R16 对照违例：未认证 DecideCard 遇卡片损坏必须仍返 UNKNOWN 无 Receipt，实际 lk=%+v err=%v", tag, lkDec, err)
		}
	}

	verifyAll("before_restart", hub1.backend)
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 R16 Hub1 失败: %v", err)
	}
	hub2, err := StartHub(ctx, cfg)
	if err != nil {
		t.Fatalf("带损坏卡片重启 R16 Hub2 失败: %v", err)
	}
	defer hub2.Close(context.Background())
	verifyAll("after_restart", hub2.backend)
}

// TestP112_AuthorityVersionWatchResubscribesAndPullsBaseline 验证第 7 轮 P1-12 Watch 加固：
// 当 KVStore.Watch 首次建连失败、随后通道意外关闭时，runNodeAuthorityVersionWatch 必须退避重订阅并立即重拉基线推入 ObserveAuthorityVersions！
func TestP112_AuthorityVersionWatchResubscribesAndPullsBaseline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:   dir + "/local.db",
		Anchor: localstore.NewFileAnchor(dir + "/state.anchor"),
	})
	if err != nil {
		t.Fatalf("打开 LocalStateDB 失败: %v", err)
	}
	defer db.Close()

	rt, err := runtime.New(runtime.Config{
		NodeID:      "node-watch-r7",
		AuthorityID: "hub-watch-r7",
		Store:       db,
		Drivers:     shared.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("创建 Runtime 失败: %v", err)
	}
	defer rt.Close()

	fkv := newFlakyPolicyWatchKV()
	runNodeAuthorityVersionWatch(ctx, CommonFlags{NodeID: "node-watch-r7", OwnerID: "owner-alice"}, fkv, rt)

	// 等待断流重订阅至少发生 2 次（第 1 次 Watch 报错，第 2 次连接后立即关闭，第 3 次重连并重拉 policy_rev=7！）
	dl := time.Now().Add(4 * time.Second)
	for time.Now().Before(dl) {
		if fkv.policyWatchCalls.Load() >= 3 && fkv.policyGetCalls.Load() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if fkv.policyWatchCalls.Load() < 3 {
		t.Fatalf("P1-12 违例：Watch 在建连报错与断流关闭后未自动重订阅！watchCalls=%d", fkv.policyWatchCalls.Load())
	}
	if fkv.policyGetCalls.Load() < 2 {
		t.Fatalf("P1-12 违例：Watch 重订阅后未立即重拉基线！getCalls=%d", fkv.policyGetCalls.Load())
	}
}

type flakyPolicyWatchKV struct {
	mu               sync.Mutex
	policyWatchCalls atomic.Int32
	policyGetCalls   atomic.Int32
}

func newFlakyPolicyWatchKV() *flakyPolicyWatchKV { return &flakyPolicyWatchKV{} }

func (f *flakyPolicyWatchKV) Get(_ context.Context, bucket, key string) (spi.KVEntry, error) {
	if bucket == kvBucketPolicyMeta && key == "policy_rev" {
		f.policyGetCalls.Add(1)
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], 7)
		return spi.KVEntry{Key: key, Value: buf[:], Revision: 7}, nil
	}
	return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
}

func (f *flakyPolicyWatchKV) Create(context.Context, string, string, []byte) (uint64, error) {
	return 0, errors.New("unused")
}
func (f *flakyPolicyWatchKV) Update(context.Context, string, string, []byte, uint64) (uint64, error) {
	return 0, errors.New("unused")
}
func (f *flakyPolicyWatchKV) Put(context.Context, string, string, []byte) (uint64, error) {
	return 0, errors.New("unused")
}
func (f *flakyPolicyWatchKV) Delete(context.Context, string, string, uint64) error {
	return errors.New("unused")
}

func (f *flakyPolicyWatchKV) Watch(ctx context.Context, bucket, _ string) (<-chan spi.KVWatchEvent, error) {
	if bucket != kvBucketPolicyMeta {
		ch := make(chan spi.KVWatchEvent)
		go func() {
			<-ctx.Done()
			close(ch)
		}()
		return ch, nil
	}
	n := f.policyWatchCalls.Add(1)
	if n == 1 {
		return nil, errors.New("transient watch connect failure")
	}
	ch := make(chan spi.KVWatchEvent, 1)
	if n == 2 {
		// 模拟刚建连就意外断流关闭，验证重订阅循环
		close(ch)
		return ch, nil
	}
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch, nil
}
