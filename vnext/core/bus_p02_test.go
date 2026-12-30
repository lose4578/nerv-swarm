package core

import (
	"testing"
)

func TestMemoryBusMinBufferedSeqAndEviction(t *testing.T) {
	bus, err := NewMemoryBus(4)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	if got := bus.MinBufferedSeq("sw-1"); got != 0 {
		t.Fatalf("空总线 MinBufferedSeq 应为 0，实际 %d", got)
	}

	// 仅发布非消息事件时仍应返回 0。
	bus.Publish(BusEvent{Kind: BusEventAgentState, SwarmID: "sw-1", Sender: "worker-1"})
	if got := bus.MinBufferedSeq("sw-1"); got != 0 {
		t.Fatalf("仅含非消息事件时 MinBufferedSeq 应为 0，实际 %d", got)
	}

	// 发布 #1..#10，历史上限为 4 -> 窗口内仅保留 #7..#10，MinBufferedSeq 必为 7。
	for seq := int64(1); seq <= 10; seq++ {
		bus.Publish(NewMessageEvent(Message{
			SwarmID:    "sw-1",
			Seq:        seq,
			SenderName: "coordinator",
			Text:       "hello",
		}))
	}
	if got := bus.MinBufferedSeq("sw-1"); got != 7 {
		t.Fatalf("环回淘汰后 MinBufferedSeq 期望 7，实际 %d", got)
	}

	// 若后续全被非消息事件顶出，应重新返回 0 触发冷回查。
	for i := 0; i < 4; i++ {
		bus.Publish(BusEvent{Kind: BusEventAgentState, SwarmID: "sw-1", Sender: "worker-1"})
	}
	if got := bus.MinBufferedSeq("sw-1"); got != 0 {
		t.Fatalf("消息全部被非消息事件挤出后 MinBufferedSeq 期望 0，实际 %d", got)
	}
}

func TestMatchesWaitFilterExported(t *testing.T) {
	evDM := NewMessageEvent(Message{
		SwarmID:    "sw-1",
		Seq:        5,
		Channel:    "dm:alice:bob",
		SenderName: "alice",
		Mentions:   []string{"bob"},
		Text:       "私聊内容",
	})
	if !MatchesWaitFilter(evDM, WaitFilter{SwarmID: "sw-1", MemberName: "bob", Since: 4, MentionsOnly: true}) {
		t.Fatal("私聊接收方 bob 应命中 MatchesWaitFilter")
	}
	if MatchesWaitFilter(evDM, WaitFilter{SwarmID: "sw-1", MemberName: "charlie", Since: 4, MentionsOnly: false}) {
		t.Fatal("非主控第三人 charlie 即使 mentions_only=false 也不得命中第三方私聊")
	}
	if !MatchesWaitFilter(evDM, WaitFilter{SwarmID: "sw-1", MemberName: "coordinator", Since: 4, MentionsOnly: false}) {
		t.Fatal("主控 coordinator 在 mentions_only=false 时应可见私聊审计流")
	}

	evDone := NewMessageEvent(Message{
		SwarmID:    "sw-1",
		Seq:        6,
		SenderName: "worker-1",
		Done:       true,
		Text:       "已结单",
	})
	if !MatchesWaitFilter(evDone, WaitFilter{SwarmID: "sw-1", MemberName: "coordinator", Since: 5, MentionsOnly: true}) {
		t.Fatal("主控遇 done=true 结单消息必唤醒")
	}
}
