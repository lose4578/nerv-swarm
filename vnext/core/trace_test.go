package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestTraceEventJSONContractAndRunnerConversion(t *testing.T) {
	// 1. 零值字段必须通过 omitempty/omitzero 省略，且全字段 JSON 键名精确对齐契约。
	minimal := TraceEvent{
		Seq:       1,
		SwarmID:   "sw-1",
		AgentName: "worker-1",
		Kind:      TraceKindTurnStarted,
	}
	rawMin, err := json.Marshal(minimal)
	if err != nil {
		t.Fatalf("序列化精简 TraceEvent 失败: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(rawMin, &m); err != nil {
		t.Fatalf("反序列化精简 TraceEvent 失败: %v", err)
	}
	for _, omitted := range []string{"agent_id", "turn_id", "text", "tool_name", "tool_args", "error", "usage", "ts"} {
		if _, exists := m[omitted]; exists {
			t.Fatalf("零值字段 %q 应当被省略，实际 JSON: %s", omitted, string(rawMin))
		}
	}

	cost := 0.0125
	fill := 0.42
	ts := time.Date(2026, 12, 31, 8, 0, 0, 0, time.UTC)
	full := TraceEvent{
		Seq:       9,
		SwarmID:   "sw-1",
		AgentID:   "ag-1",
		AgentName: "worker-1",
		TurnID:    "t-1",
		Kind:      TraceKindUsage,
		Text:      "ok",
		ToolName:  "bash",
		ToolArgs:  `{"cmd":"go test"}`,
		Error:     "boom",
		Usage: &TokenUsage{
			UsageScope:           UsageScopeTurnTotal,
			InputTokens:          100,
			OutputTokens:         50,
			ContextWindow:        200000,
			BillableInputTokens:  80,
			BillableOutputTokens: 50,
			CacheReadTokens:      20,
			CacheWriteTokens:     10,
			FillRatio:            &fill,
			CostUSD:              &cost,
		},
		TS: ts,
	}
	rawFull, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("序列化完整 TraceEvent 失败: %v", err)
	}
	var fullMap map[string]any
	if err := json.Unmarshal(rawFull, &fullMap); err != nil {
		t.Fatalf("反序列化完整 TraceEvent 失败: %v", err)
	}
	for _, key := range []string{"seq", "swarm_id", "agent_id", "agent_name", "turn_id", "kind", "text", "tool_name", "tool_args", "error", "usage", "ts"} {
		if _, ok := fullMap[key]; !ok {
			t.Fatalf("完整 TraceEvent 缺少契约字段 %q: %s", key, string(rawFull))
		}
	}

	// 2. 验证 9 类 Trace kind 常量值及 RunnerEvent -> TraceEvent 无损映射与深拷贝隔离。
	wantKinds := []string{
		TraceKindTurnStarted,
		TraceKindOutputDelta,
		TraceKindToolCall,
		TraceKindUsage,
		TraceKindTurnDone,
		TraceKindTurnFailed,
		TraceKindExited,
		TraceKindCompacted,
		TraceKindBoardPost,
	}
	expected := []string{"turn_started", "output_delta", "tool_call", "usage", "turn_done", "turn_failed", "exited", "compacted", "board_post"}
	for i := range expected {
		if wantKinds[i] != expected[i] {
			t.Fatalf("Trace kind[%d] 期望 %q，实际 %q", i, expected[i], wantKinds[i])
		}
	}

	compactCount := 2
	evUsage := TraceEventFromRunner("sw-1", "worker-1", "ag-1", RunnerEvent{
		Kind:                 RunnerEventUsage,
		TurnID:               "turn-7",
		UsageScope:           UsageScopeTurnTotal,
		BillableInputTokens:  300,
		BillableOutputTokens: 120,
		FillRatio:            &fill,
		CostUSD:              &cost,
		ObservedAt:           ts,
	})
	cost = 999.0
	if evUsage.Kind != TraceKindUsage || evUsage.Usage == nil || evUsage.Usage.CostUSD == nil || *evUsage.Usage.CostUSD != 0.0125 {
		t.Fatalf("Usage 转换未正确深拷贝 CostUSD: %+v", evUsage)
	}

	evCompacted := TraceEventFromRunner("sw-1", "worker-1", "ag-1", RunnerEvent{
		Kind:         RunnerEventCompacted,
		CompactCount: &compactCount,
		ObservedAt:   ts,
	})
	if evCompacted.Kind != TraceKindCompacted || evCompacted.Text != "compact_count=2" {
		t.Fatalf("Compacted 事件转换异常: %+v", evCompacted)
	}

	evExited := TraceEventFromRunner("sw-1", "worker-1", "ag-1", RunnerEvent{
		Kind:       RunnerEventExited,
		ExitCode:   137,
		ObservedAt: ts,
	})
	if evExited.Kind != TraceKindExited || evExited.Error != "exit_code=137" {
		t.Fatalf("非零退出码 Exited 事件转换异常: %+v", evExited)
	}
}

func TestTraceHubRingBufferTailAndSeqMonotonic(t *testing.T) {
	// 1. 默认环形缓冲容量 512：写入 600 条后保留最新 512 条（seq 89..600）。
	defHub := NewTraceHub(0)
	for i := 1; i <= 600; i++ {
		pub := defHub.Publish(TraceEvent{
			SwarmID:   "sw-def",
			AgentName: "worker-1",
			Kind:      TraceKindOutputDelta,
			Text:      fmt.Sprintf("chunk-%d", i),
		})
		if pub.Seq != uint64(i) {
			t.Fatalf("默认缓冲第 %d 条 seq 期望 %d，实际 %d", i, i, pub.Seq)
		}
	}
	allDef := defHub.Tail("sw-def", "worker-1", 0, 0)
	if len(allDef) != DefaultTraceBufferSize {
		t.Fatalf("默认环形缓冲条数期望 %d，实际 %d", DefaultTraceBufferSize, len(allDef))
	}
	if allDef[0].Seq != 89 || allDef[len(allDef)-1].Seq != 600 {
		t.Fatalf("默认环形缓冲起止 seq 期望 89..600，实际 %d..%d", allDef[0].Seq, allDef[len(allDef)-1].Seq)
	}

	// 2. 小容量环形缓冲覆盖、大小写不敏感键与 Tail(tail, afterSeq) 组合边界。
	hub := NewTraceHub(5)
	for i := 1; i <= 8; i++ {
		c := float64(i)
		hub.Publish(TraceEvent{
			SwarmID:   "sw-1",
			AgentName: "Worker-1",
			Kind:      TraceKindUsage,
			Usage:     &TokenUsage{CostUSD: &c},
		})
	}

	// 缓冲内现存 seq: 4, 5, 6, 7, 8
	last2 := hub.Tail("sw-1", "worker-1", 2, 0)
	if len(last2) != 2 || last2[0].Seq != 7 || last2[1].Seq != 8 {
		t.Fatalf("Tail(tail=2, afterSeq=0) 期望 [7,8]，实际 %+v", last2)
	}
	// 修改返回事件中的指针字段不应污染缓冲
	*last2[0].Usage.CostUSD = -1
	checkAgain := hub.Tail("sw-1", "worker-1", 2, 0)
	if *checkAgain[0].Usage.CostUSD != 7 {
		t.Fatalf("修改 Tail 返回值污染了内部环形缓冲: got=%v", *checkAgain[0].Usage.CostUSD)
	}

	after5 := hub.Tail("sw-1", "worker-1", 0, 5)
	if len(after5) != 3 || after5[0].Seq != 6 || after5[2].Seq != 8 {
		t.Fatalf("Tail(tail=0, afterSeq=5) 期望 [6,7,8]，实际 %+v", after5)
	}

	after4Tail2 := hub.Tail("sw-1", "worker-1", 2, 4)
	if len(after4Tail2) != 2 || after4Tail2[0].Seq != 7 || after4Tail2[1].Seq != 8 {
		t.Fatalf("Tail(tail=2, afterSeq=4) 期望 [7,8]，实际 %+v", after4Tail2)
	}

	if none := hub.Tail("sw-1", "worker-1", 10, 8); len(none) != 0 {
		t.Fatalf("afterSeq 已达最新时应返回空切片，实际 %+v", none)
	}
}

func TestTraceHubFanoutNonBlockingCloseSwarmAndRace(t *testing.T) {
	hub := NewTraceHub(64)

	// 快/慢双订阅者同听 (sw-1, worker-1)，另一订阅者听 (sw-2, worker-1) 验证蜂群隔离。
	fastCh, cancelFast := hub.Subscribe("sw-1", "worker-1")
	slowCh, cancelSlow := hub.Subscribe("sw-1", "worker-1")
	otherCh, cancelOther := hub.Subscribe("sw-2", "worker-1")
	defer cancelOther()

	// 连续发布 260 条（超过单订阅通道 128 缓冲），慢订阅者完全不读时绝不阻塞 Publish 与快订阅者。
	const total = 260
	fastDone := make(chan int, 1)
	go func() {
		n := 0
		for ev := range fastCh {
			if ev.SwarmID != "sw-1" {
				t.Errorf("收到跨蜂群串流事件: %+v", ev)
			}
			n++
			if ev.Seq == total {
				break
			}
		}
		fastDone <- n
	}()

	for i := 1; i <= total; i++ {
		hub.Publish(TraceEvent{
			SwarmID:   "sw-1",
			AgentName: "worker-1",
			Kind:      TraceKindOutputDelta,
			Text:      fmt.Sprintf("d-%d", i),
		})
	}
	hub.Publish(TraceEvent{
		SwarmID:   "sw-2",
		AgentName: "worker-1",
		Kind:      TraceKindTurnStarted,
	})

	select {
	case n := <-fastDone:
		if n == 0 {
			t.Fatal("快订阅者未收到任何 Trace 事件")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("慢订阅者阻塞了 Publish 或快订阅者消费")
	}

	// sw-2 仅收到自己的 1 条事件
	select {
	case ev := <-otherCh:
		if ev.SwarmID != "sw-2" || ev.Seq != 1 {
			t.Fatalf("sw-2 订阅事件异常: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("未收到 sw-2 的 Trace 事件")
	}

	// CloseSwarm(sw-1) 必须关闭 sw-1 全部订阅通道并清空缓冲，且不得影响 sw-2；重复 cancel 幂等零 panic。
	hub.CloseSwarm("sw-1")
	for range slowCh {
	}
	for range fastCh {
	}
	cancelFast()
	cancelFast()
	cancelSlow()
	cancelSlow()

	if tail := hub.Tail("sw-1", "worker-1", 10, 0); len(tail) != 0 {
		t.Fatalf("CloseSwarm 后缓冲必须已清空，实际残留 %d 条", len(tail))
	}
	if tail2 := hub.Tail("sw-2", "worker-1", 10, 0); len(tail2) != 1 {
		t.Fatalf("CloseSwarm(sw-1) 不得影响 sw-2 缓冲，实际 %d 条", len(tail2))
	}

	// 并发 Publish / Tail / Subscribe / Cancel / CloseSwarm 竞态压测
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				cost := float64(i)
				hub.Publish(TraceEvent{
					SwarmID:   "sw-race",
					AgentName: fmt.Sprintf("w-%d", gid%2),
					Kind:      TraceKindUsage,
					Usage:     &TokenUsage{CostUSD: &cost},
				})
				_ = hub.Tail("sw-race", fmt.Sprintf("w-%d", gid%2), 10, 0)
			}
		}(g)
	}
	for s := 0; s < 3; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch, cancel := hub.Subscribe("sw-race", "w-0")
			time.Sleep(5 * time.Millisecond)
			cancel()
			for range ch {
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		hub.CloseSwarm("sw-race")
	}()
	wg.Wait()
}

func TestMemoryBusSwarmEventDeepCopyAndWaitIsolation(t *testing.T) {
	bus, err := NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	globalCh, cancelGlobal := bus.Subscribe("")
	defer cancelGlobal()
	swarmCh, cancelSwarm := bus.Subscribe("sw-1")
	defer cancelSwarm()

	sw := SwarmInfo{
		ID:      "sw-1",
		Title:   "初始标题",
		WorkDir: "/repo/a",
		OwnerID: "owner-1",
		Status:  SwarmStatusActive,
	}
	bus.Publish(BusEvent{
		Kind:    BusEventSwarm,
		SwarmID: sw.ID,
		Sender:  "coordinator",
		Swarm:   &sw,
	})
	// 修改原结构体，校验发布事件已深拷贝。
	sw.Title = "已篡改标题"

	for name, ch := range map[string]<-chan BusEvent{"global": globalCh, "swarm": swarmCh} {
		select {
		case ev := <-ch:
			if ev.Kind != BusEventSwarm || ev.Swarm == nil || ev.Swarm.ID != "sw-1" || ev.Swarm.Title != "初始标题" {
				t.Fatalf("%s 订阅收到的 BusEventSwarm 异常: %+v", name, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s 订阅超时未收到 BusEventSwarm", name)
		}
	}

	// BusEventSwarm 绝不得唤醒 Wait 等待方。
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, werr := bus.Wait(ctx, WaitFilter{
		SwarmID:      "sw-1",
		MemberName:   "worker-1",
		Since:        0,
		MentionsOnly: false,
	})
	if !errors.Is(werr, context.DeadlineExceeded) {
		t.Fatalf("BusEventSwarm 不应唤醒 Wait，期望 DeadlineExceeded，实际 %v", werr)
	}
}
