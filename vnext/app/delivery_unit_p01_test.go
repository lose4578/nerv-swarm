package app

import (
	"context"
	"slices"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

func TestDeliveryMessageMatchesAgentCanonicalAndLegacyDM(t *testing.T) {
	cases := []struct {
		name  string
		msg   core.Message
		agent string
		want  bool
	}{
		{
			name:  "规范双段私聊唤醒对方",
			msg:   core.Message{Channel: "dm:alice:bob", SenderName: "alice"},
			agent: "bob",
			want:  true,
		},
		{
			name:  "规范双段私聊发送者不自收",
			msg:   core.Message{Channel: "dm:alice:bob", SenderName: "alice"},
			agent: "alice",
			want:  false,
		},
		{
			name:  "规范双段私聊即使带all也不唤醒第三人",
			msg:   core.Message{Channel: "dm:alice:bob", SenderName: "alice", Mentions: []string{"all", "charlie"}},
			agent: "charlie",
			want:  false,
		},
		{
			name:  "历史单段私聊兼容唤醒接收方",
			msg:   core.Message{Channel: "dm:bob", SenderName: "alice"},
			agent: "bob",
			want:  true,
		},
		{
			name:  "历史单段私聊屏蔽第三人",
			msg:   core.Message{Channel: "dm:bob", SenderName: "alice", Mentions: []string{"all"}},
			agent: "charlie",
			want:  false,
		},
		{
			name:  "公共频道按组前缀正常唤醒",
			msg:   core.Message{Channel: "#backend", SenderName: "coordinator", Mentions: []string{"worker"}},
			agent: "worker-2",
			want:  true,
		},
	}
	for _, tc := range cases {
		if got := messageMatchesAgent(tc.msg, tc.agent); got != tc.want {
			t.Fatalf("%s: messageMatchesAgent=%v，期望 %v", tc.name, got, tc.want)
		}
	}
}

func TestDeliveryPumpMarkSeqsSeenPreservesWatermarkAndHandlesAsyncOrder(t *testing.T) {
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	p := newDeliveryPump(context.Background(), bus, nil, nil)
	p.register(core.SpawnRequest{
		SwarmID:       "sw-1",
		AgentID:       "ag-1",
		AgentName:     "worker-1",
		Role:          core.AgentRoleWorker,
		InitialPrompt: "忙碌中",
	}, core.SessionHandle{AgentID: "ag-1"})

	// 1. 先入队 #2、#4、#5，局部读仅确认 #4：seenSeq 必须保持 0，#2 与 #5 保留在队列中。
	for _, seq := range []int64{2, 4, 5} {
		p.handleMessage(core.Message{
			SwarmID:    "sw-1",
			Seq:        seq,
			SenderName: "coordinator",
			Mentions:   []string{"worker-1"},
			Text:       "msg",
		})
	}
	p.markSeqsSeen("sw-1", "worker-1", []int64{4})

	key := fpKey("sw-1", "worker-1")
	p.mu.Lock()
	tgt := p.targets[key]
	gotSeenSeq := tgt.seenSeq
	var gotQueue []int64
	for _, m := range tgt.queue {
		gotQueue = append(gotQueue, m.Seq)
	}
	p.mu.Unlock()

	if gotSeenSeq != 0 {
		t.Fatalf("markSeqsSeen 严禁推高全局 seenSeq，实际 seenSeq=%d", gotSeenSeq)
	}
	if !slices.Equal(gotQueue, []int64{2, 5}) {
		t.Fatalf("markSeqsSeen 应仅摘除 #4 保留 [2 5]，实际队列: %v", gotQueue)
	}

	// 2. 异步竞态顺序：先 markSeqsSeen([6])，后 handleMessage(#6) 到达 -> 跳过 #6 且不推进 seenSeq，#7 仍正常入队。
	p.markSeqsSeen("sw-1", "worker-1", []int64{6})
	p.handleMessage(core.Message{
		SwarmID:    "sw-1",
		Seq:        6,
		SenderName: "coordinator",
		Mentions:   []string{"worker-1"},
		Text:       "已被局部读消费",
	})
	p.handleMessage(core.Message{
		SwarmID:    "sw-1",
		Seq:        7,
		SenderName: "coordinator",
		Mentions:   []string{"worker-1"},
		Text:       "新未读",
	})

	p.mu.Lock()
	gotSeenSeq = tgt.seenSeq
	gotQueue = gotQueue[:0]
	for _, m := range tgt.queue {
		gotQueue = append(gotQueue, m.Seq)
	}
	p.mu.Unlock()

	if gotSeenSeq != 0 {
		t.Fatalf("异步 markSeqsSeen 同样不得推高 seenSeq，实际 %d", gotSeenSeq)
	}
	if !slices.Equal(gotQueue, []int64{2, 5, 7}) {
		t.Fatalf("异步 markSeqsSeen 应跳过 #6 且保留 [2 5 7]，实际队列: %v", gotQueue)
	}

	// 3. syncAgentMeta 推进 LastSeq 时同样经 pruneSeenLocked 统一清理 <= seenSeq 的 seenSeqs 与队列项。
	p.markSeqsSeen("sw-1", "worker-1", []int64{8, 12})
	p.syncAgentMeta(core.AgentInfo{
		ID: "ag-1", SwarmID: "sw-1", Name: "worker-1", State: core.AgentStateWorking, LastSeq: 10,
	})
	p.mu.Lock()
	_, has8 := tgt.seenSeqs[8]
	_, has12 := tgt.seenSeqs[12]
	remQueue := len(tgt.queue)
	p.mu.Unlock()
	if has8 || !has12 || remQueue != 0 {
		t.Fatalf("syncAgentMeta 推进 LastSeq=10 后应清理 <=10 的 seenSeqs/queue 并保留 12: has8=%v has12=%v remQueue=%d", has8, has12, remQueue)
	}
}
