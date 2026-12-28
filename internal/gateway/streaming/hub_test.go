package streaming_test

import (
	"context"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

func TestDraftTrackerNonRenewableHardCap(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	tracker := streaming.NewDraftTracker(60*time.Second, func() time.Time { return now })

	req := &nervv1.UpdateDraftRequest{
		ClientId:       "cli-1",
		TargetScopeRef: "board://hub-a/swarm-1/1",
		TargetAgentId:  "agent-1",
		Active:         true,
	}

	// 首次激活：获得完整 60s（60000ms）上限。
	st1, err := tracker.UpdateDraft(context.Background(), "owner_alice", req)
	if err != nil {
		t.Fatalf("首次 UpdateDraft 失败: %v", err)
	}
	if !st1.GetActive() || st1.GetHardCapRemainingMs() != 60000 {
		t.Fatalf("期望 active=true remaining=60000ms，实际 active=%v remaining=%d", st1.GetActive(), st1.GetHardCapRemainingMs())
	}

	// 经过 35 秒后再次按键发送 active=true：绝不续期，剩余必须为 25000ms。
	now = now.Add(35 * time.Second)
	st2, err := tracker.UpdateDraft(context.Background(), "owner_alice", req)
	if err != nil {
		t.Fatalf("续发 UpdateDraft 失败: %v", err)
	}
	if !st2.GetActive() || st2.GetHardCapRemainingMs() != 25000 {
		t.Fatalf("非续期硬上限被破坏：期望 remaining=25000ms，实际 active=%v remaining=%d", st2.GetActive(), st2.GetHardCapRemainingMs())
	}

	// 再过 25 秒（累计满 60 秒）即使仍发 active=true，必须硬到期切回 active=false。
	now = now.Add(25 * time.Second)
	st3, err := tracker.UpdateDraft(context.Background(), "owner_alice", req)
	if err != nil {
		t.Fatalf("到期 UpdateDraft 失败: %v", err)
	}
	if st3.GetActive() || st3.GetHardCapRemainingMs() != 0 {
		t.Fatalf("满 60s 硬上限后必须自动释放避让：实际 active=%v remaining=%d", st3.GetActive(), st3.GetHardCapRemainingMs())
	}
}

func TestHubScopedEventRefBarriersAndHonestOverflow(t *testing.T) {
	hub := streaming.NewHub(2, nil)

	refA := &nervv1.EventRef{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "hub-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-1",
			HomeEpoch:   1,
		},
		Seq: 42,
	}
	refB := &nervv1.EventRef{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "hub-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:     "rm-1",
			HomeEpoch:   1,
		},
		Seq: 42,
	}
	hub.RecordBarrier(refA)
	hub.RecordBarrier(refB)
	hub.SetControlRev("card_rev", 7)

	// 订阅 L1 轻量流，不消费以触发慢消费者溢窗。
	sub := hub.SubscribeSummary(context.Background(), 2)
	defer sub.Close()

	// 连续发布多条事件，超过有界缓冲 2 触发诚实 MissedEvents。
	for i := uint64(43); i <= 48; i++ {
		hub.PublishSummary(&nervv1.MeshSummaryEvent{
			SwarmId:     "sw-1",
			StatusBadge: "working",
			Barrier: &nervv1.EventRef{
				StreamKey: refA.StreamKey,
				Seq:       i,
			},
		})
	}

	var gotInitial, gotMissed *nervv1.MissedEvents
	for frame := range sub.Channel() {
		switch f := frame.Frame.(type) {
		case *nervv1.WatchMeshSummaryResponse_InitialBarriers:
			gotInitial = f.InitialBarriers
		case *nervv1.WatchMeshSummaryResponse_Missed:
			gotMissed = f.Missed
		}
	}

	if gotInitial == nil {
		t.Fatal("首帧缺少 initial_barriers")
	}
	if len(gotInitial.GetScopeBarriers()) != 2 {
		t.Fatalf("initial_barriers 必须分作用域保留两个 #42 屏障，实际数量: %d", len(gotInitial.GetScopeBarriers()))
	}
	if gotInitial.GetControlRevs()["card_rev"] != 7 {
		t.Fatalf("期望 control_revs[card_rev]=7，实际 %d", gotInitial.GetControlRevs()["card_rev"])
	}
	if gotMissed == nil {
		t.Fatal("慢消费者溢窗未收到诚实 MissedEvents 终结帧")
	}
	if gotMissed.GetReason() != "slow_consumer_overflow" {
		t.Fatalf("期望 MissedEvents reason=slow_consumer_overflow，实际 %q", gotMissed.GetReason())
	}
}

func TestPublishScopeMessageMainChannelMatchesLegacyEmptySwarmOnly(t *testing.T) {
	hub := streaming.NewHub(16, nil)
	ctx := context.Background()

	const swarmScope = "board://hub-a/sw-1/1"
	const roomScope = "room://hub-a/rm-1/1"

	subMain := hub.SubscribeScope(ctx, swarmScope, "main", 16)
	defer subMain.Close()
	subArch := hub.SubscribeScope(ctx, swarmScope, "arch", 16)
	defer subArch.Close()
	subRoomMain := hub.SubscribeScope(ctx, roomScope, "main", 16)
	defer subRoomMain.Close()

	// 跳过首帧 initial_barriers。
	<-subMain.Channel()
	<-subArch.Channel()
	<-subRoomMain.Channel()

	swarmSK := &nervv1.StreamKey{
		AuthorityId: "hub-a",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-1",
		HomeEpoch:   1,
	}
	roomSK := &nervv1.StreamKey{
		AuthorityId: "hub-a",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "rm-1",
		HomeEpoch:   1,
	}

	hub.PublishScopeMessage(&nervv1.BoardMessage{Ref: &nervv1.EventRef{StreamKey: swarmSK, Seq: 1}, ScopeRef: swarmScope, Channel: "main", Body: "main-ok"})
	hub.PublishScopeMessage(&nervv1.BoardMessage{Ref: &nervv1.EventRef{StreamKey: swarmSK, Seq: 2}, ScopeRef: swarmScope, Channel: "", Body: "legacy-empty-ok"})
	hub.PublishScopeMessage(&nervv1.BoardMessage{Ref: &nervv1.EventRef{StreamKey: swarmSK, Seq: 3}, ScopeRef: swarmScope, Channel: "arch", Body: "arch-only"})
	hub.PublishScopeMessage(&nervv1.BoardMessage{Ref: &nervv1.EventRef{StreamKey: swarmSK, Seq: 4}, ScopeRef: swarmScope, Channel: "dm.v2.a_b", Body: "dm-secret"})
	hub.PublishScopeMessage(&nervv1.BoardMessage{Ref: &nervv1.EventRef{StreamKey: roomSK, Seq: 1}, ScopeRef: roomScope, Channel: "", Body: "room-empty"})

	collect := func(ch <-chan *nervv1.TailScopeResponse) []string {
		var bodies []string
		for {
			select {
			case f := <-ch:
				if m := f.GetMessage(); m != nil {
					bodies = append(bodies, m.GetBody())
				}
			default:
				return bodies
			}
		}
	}

	mainBodies := collect(subMain.Channel())
	if len(mainBodies) != 2 || mainBodies[0] != "main-ok" || mainBodies[1] != "legacy-empty-ok" {
		t.Fatalf("Swarm main 订阅期望 [main-ok, legacy-empty-ok]，实际 %q", mainBodies)
	}
	archBodies := collect(subArch.Channel())
	if len(archBodies) != 1 || archBodies[0] != "arch-only" {
		t.Fatalf("Swarm arch 订阅期望 [arch-only]，实际 %q", archBodies)
	}
	roomMainBodies := collect(subRoomMain.Channel())
	if len(roomMainBodies) != 0 {
		t.Fatalf("非 Swarm Room 作用域的 main 订阅不应匹配空频道消息，实际 %q", roomMainBodies)
	}
}
