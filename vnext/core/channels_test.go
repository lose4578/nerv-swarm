package core

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCanonicalDMChannel(t *testing.T) {
	cases := []struct {
		a, b string
		want string
	}{
		{"alice", "bob", "dm:alice:bob"},
		{"bob", "alice", "dm:alice:bob"},
		{" Coordinator ", "Worker-1", "dm:coordinator:worker-1"},
		{"worker-2", "worker-1", "dm:worker-1:worker-2"},
		{"alice", "alice", "dm:alice:alice"},
		{"", "alice", ""},
		{"alice", "", ""},
		{"   ", "  ", ""},
	}
	for _, tc := range cases {
		if got := CanonicalDMChannel(tc.a, tc.b); got != tc.want {
			t.Fatalf("CanonicalDMChannel(%q, %q) = %q，期望 %q", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestParseDMChannel(t *testing.T) {
	cases := []struct {
		ch            string
		wantA, wantB  string
		wantCanonical bool
	}{
		{"dm:alice:bob", "alice", "bob", true},
		{"DM:Bob:Alice", "alice", "bob", true},
		{" dm: Worker-2 : Worker-1 ", "worker-1", "worker-2", true},
		{"dm:verifier", "verifier", "", false},
		{" DM:Alice ", "alice", "", false},
		{"", "", "", false},
		{"#backend", "", "", false},
		{"dm:", "", "", false},
		{"dm:   ", "", "", false},
		{"dm::bob", "", "", false},
		{"dm:alice:", "", "", false},
		{"dm:a:b:c", "", "", false},
	}
	for _, tc := range cases {
		a, b, canonical := ParseDMChannel(tc.ch)
		if a != tc.wantA || b != tc.wantB || canonical != tc.wantCanonical {
			t.Fatalf("ParseDMChannel(%q) = (%q, %q, %v)，期望 (%q, %q, %v)",
				tc.ch, a, b, canonical, tc.wantA, tc.wantB, tc.wantCanonical)
		}
	}
}

func TestDMChannelInvolves(t *testing.T) {
	cases := []struct {
		ch, sender, member string
		want               bool
	}{
		// 规范双段 dm:<a>:<b>
		{"dm:alice:bob", "alice", "alice", true},
		{"dm:alice:bob", "alice", "Bob", true},
		{"dm:alice:bob", "alice", "charlie", false},
		{"dm:alice:bob", "alice", "ali", false},
		{"dm:alice:bob", "alice", "", false},
		// 历史单段 dm:<peer>
		{"dm:alice", "bob", "alice", true},
		{"dm:alice", "bob", "bob", true},
		{"dm:alice", "bob", "charlie", false},
		{"dm:alice", "", "alice", true},
		{"dm:alice", "", "bob", false},
		// 非 DM / 非法 DM
		{"", "alice", "alice", false},
		{"#backend", "alice", "alice", false},
		{"dm:", "alice", "alice", false},
		{"dm:a:b:c", "a", "a", false},
	}
	for _, tc := range cases {
		if got := DMChannelInvolves(tc.ch, tc.sender, tc.member); got != tc.want {
			t.Fatalf("DMChannelInvolves(%q, %q, %q) = %v，期望 %v",
				tc.ch, tc.sender, tc.member, got, tc.want)
		}
	}
}

func TestMemoryBusCanonicalDMAndPrivacy(t *testing.T) {
	bus, err := NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	// 1. 规范双段 DM：仅唤醒对方，不自唤醒，也不被第三人通过 mentions_only=false 窃听。
	bus.Publish(NewMessageEvent(Message{
		Seq:        1,
		SwarmID:    "s1",
		Channel:    CanonicalDMChannel("alice", "bob"),
		SenderName: "alice",
		Text:       "仅限双方的私聊信息",
	}))

	// bob 即使未写 @bob 且 MentionsOnly=true 也必须立即唤醒。
	gotBob, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "bob",
		Since:        0,
		MentionsOnly: true,
	})
	if err != nil || len(gotBob) != 1 || gotBob[0].Seq != 1 {
		t.Fatalf("规范 DM 必须唤醒 bob，实际: got=%+v err=%v", gotBob, err)
	}

	// alice 发送者本人不得自唤醒。
	selfCtx, selfCancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer selfCancel()
	if _, err := bus.Wait(selfCtx, WaitFilter{
		SwarmID:      "s1",
		MemberName:   "alice",
		Since:        0,
		MentionsOnly: false,
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("发送者 alice 不应被自己发送的 DM 唤醒，实际 err=%v", err)
	}

	// 第三人 charlie 即使 MentionsOnly=false 也绝不能收到 alice↔bob 的私聊。
	cCtx, cCancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cCancel()
	if _, err := bus.Wait(cCtx, WaitFilter{
		SwarmID:      "s1",
		MemberName:   "charlie",
		Since:        0,
		MentionsOnly: false,
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("第三人 charlie 即使 mentions_only=false 也不得收到第三方 DM，实际 err=%v", err)
	}

	// Coordinator 在 MentionsOnly=false 下可见全局频道含私聊。
	gotCoord, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "coordinator",
		Since:        0,
		MentionsOnly: false,
	})
	if err != nil || len(gotCoord) != 1 || gotCoord[0].Seq != 1 {
		t.Fatalf("coordinator 应可见私聊事件，实际: got=%+v err=%v", gotCoord, err)
	}

	// 2. 公共频道 #backend 保持跨区可见：charlie 在 MentionsOnly=false 下可立即收到。
	bus.Publish(NewMessageEvent(Message{
		Seq:        2,
		SwarmID:    "s1",
		Channel:    "#backend",
		SenderName: "alice",
		Text:       "后端编译报错求助",
	}))
	gotPub, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "charlie",
		Since:        0,
		MentionsOnly: false,
	})
	if err != nil || len(gotPub) != 1 || gotPub[0].Seq != 2 {
		t.Fatalf("公共频道 #backend 应对 charlie(mentions_only=false) 可见，实际: got=%+v err=%v", gotPub, err)
	}

	// 3. 历史单段 dm:bob 由 alice 发出，在规范过滤 Channel=dm:alice:bob 下同样命中。
	bus.Publish(NewMessageEvent(Message{
		Seq:        3,
		SwarmID:    "s1",
		Channel:    "dm:bob",
		SenderName: "alice",
		Text:       "历史单段私聊消息",
	}))
	gotLegacy, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "bob",
		Channel:      "dm:alice:bob",
		Since:        1,
		MentionsOnly: true,
	})
	if err != nil || len(gotLegacy) != 1 || gotLegacy[0].Seq != 3 {
		t.Fatalf("规范频道过滤 dm:alice:bob 应兼容历史单段 dm:bob，实际: got=%+v err=%v", gotLegacy, err)
	}
}
