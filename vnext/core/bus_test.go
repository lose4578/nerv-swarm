package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestMemoryBusWaitImmediateAndBlocking(t *testing.T) {
	bus, err := NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	// 1. 先发消息再 Wait(since=0)：必须立即命中历史事件返回
	bus.Publish(NewMessageEvent(Message{
		Seq:        1,
		SwarmID:    "s1",
		SenderName: "coordinator",
		Mentions:   []string{"worker-1"},
		Text:       "@worker-1 启动任务",
	}))

	got, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "worker-1",
		Since:        0,
		MentionsOnly: true,
	})
	if err != nil || len(got) != 1 || got[0].Seq != 1 {
		t.Fatalf("历史命中 Wait 返回异常: got=%+v err=%v", got, err)
	}

	// 2. 阻塞等待：忽略无关提及与自身消息，直到收到 @worker（组前缀）或 @all 时立刻唤醒
	waitDone := make(chan []BusEvent, 1)
	waitErr := make(chan error, 1)
	go func() {
		evs, werr := bus.Wait(context.Background(), WaitFilter{
			SwarmID:      "s1",
			MemberName:   "worker-1",
			Since:        1,
			MentionsOnly: true,
		})
		if werr != nil {
			waitErr <- werr
			return
		}
		waitDone <- evs
	}()

	time.Sleep(15 * time.Millisecond)

	// 无关人员提及：不应唤醒
	bus.Publish(NewMessageEvent(Message{
		Seq:        2,
		SwarmID:    "s1",
		SenderName: "coordinator",
		Mentions:   []string{"worker-2"},
		Text:       "@worker-2 其他切片",
	}))
	// 自己发的消息：即使包含 @all 也不应唤醒自己
	bus.Publish(NewMessageEvent(Message{
		Seq:        3,
		SwarmID:    "s1",
		SenderName: "worker-1",
		Mentions:   []string{"all"},
		Text:       "@all 自己发的汇报",
	}))
	// 非消息事件：不应唤醒 Wait
	bus.Publish(BusEvent{
		Kind:    BusEventAgentState,
		SwarmID: "s1",
		Agent:   &AgentInfo{Name: "worker-1", State: AgentStateWaiting},
	})

	select {
	case evs := <-waitDone:
		t.Fatalf("无关事件或自身消息不应唤醒 Wait: %+v", evs)
	case werr := <-waitErr:
		t.Fatalf("Wait 意外返回错误: %v", werr)
	case <-time.After(30 * time.Millisecond):
	}

	// 组前缀 @worker：应精准唤醒 worker-1
	bus.Publish(NewMessageEvent(Message{
		Seq:        4,
		SwarmID:    "s1",
		SenderName: "coordinator",
		Mentions:   []string{"worker"},
		Text:       "@worker 全体 worker 同步接口",
	}))

	select {
	case evs := <-waitDone:
		if len(evs) != 1 || evs[0].Seq != 4 {
			t.Fatalf("组前缀唤醒返回事件不符合预期: %+v", evs)
		}
	case werr := <-waitErr:
		t.Fatalf("Wait 阻塞唤醒失败: %v", werr)
	case <-time.After(time.Second):
		t.Fatal("等待组前缀唤醒超时")
	}
}

func TestMemoryBusDMChannelAndTimeout(t *testing.T) {
	bus, err := NewMemoryBus(10)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	// DM 频道即使正文未写 @name，MentionsOnly=true 也应唤醒目标接收方
	bus.Publish(NewMessageEvent(Message{
		Seq:        1,
		SwarmID:    "s1",
		Channel:    "dm:verifier",
		SenderName: "worker-1",
		Text:       "请帮我复核这段 diff",
	}))

	got, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "verifier",
		Since:        0,
		MentionsOnly: true,
	})
	if err != nil || len(got) != 1 || got[0].Seq != 1 {
		t.Fatalf("DM 频道未正确唤醒接收方: got=%+v err=%v", got, err)
	}

	// 非数字后缀不应命中组前缀（worker-alpha 不应匹配 @worker）
	if matchesGroupPrefix("worker-alpha", "worker") {
		t.Fatal("worker-alpha 不应匹配数字编号组前缀 worker")
	}
	if !matchesGroupPrefix("worker-12", "worker") {
		t.Fatal("worker-12 应当匹配组前缀 worker")
	}

	// 超时退出（模拟 quiet 心跳）
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = bus.Wait(ctx, WaitFilter{
		SwarmID:      "s1",
		MemberName:   "verifier",
		Since:        1,
		MentionsOnly: false,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait 超时期望 context.DeadlineExceeded，实际 %v", err)
	}
}

func TestMemoryBusCoordinatorWakesOnDoneMessageWithoutMention(t *testing.T) {
	bus, err := NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	// 1. 阻塞等待中的主控（MentionsOnly=true）：Worker 结单漏写 @coordinator 也必须立刻唤醒，
	//    同时其他未点名的 Worker 不得被误唤醒。
	coordDone := make(chan []BusEvent, 1)
	coordErr := make(chan error, 1)
	go func() {
		evs, werr := bus.Wait(context.Background(), WaitFilter{
			SwarmID:      "s1",
			MemberName:   "Coordinator",
			Since:        0,
			MentionsOnly: true,
		})
		if werr != nil {
			coordErr <- werr
			return
		}
		coordDone <- evs
	}()

	otherCtx, otherCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer otherCancel()
	otherErr := make(chan error, 1)
	go func() {
		_, werr := bus.Wait(otherCtx, WaitFilter{
			SwarmID:      "s1",
			MemberName:   "worker-2",
			Since:        0,
			MentionsOnly: true,
		})
		otherErr <- werr
	}()

	time.Sleep(15 * time.Millisecond)

	// 主控自身发出的 Done=true 消息不应唤醒主控自己。
	bus.Publish(NewMessageEvent(Message{
		Seq:        1,
		SwarmID:    "s1",
		SenderName: "coordinator",
		Done:       true,
		Text:       "主控自发结单",
	}))

	select {
	case evs := <-coordDone:
		t.Fatalf("主控自身发出的 Done 消息不应唤醒自己: %+v", evs)
	case werr := <-coordErr:
		t.Fatalf("主控 Wait 意外失败: %v", werr)
	case <-time.After(20 * time.Millisecond):
	}

	// Worker 结单但漏写 @coordinator（甚至仅写了 @verifier）：主控必须立刻唤醒。
	bus.Publish(NewMessageEvent(Message{
		Seq:        2,
		SwarmID:    "s1",
		SenderName: "worker-1",
		Mentions:   []string{"verifier"},
		Done:       true,
		Text:       "[done] @verifier 已完成任务（漏写主控点名）",
	}))

	select {
	case evs := <-coordDone:
		if len(evs) != 1 || evs[0].Seq != 2 {
			t.Fatalf("主控应被 Worker 结单消息 #2 唤醒，实际: %+v", evs)
		}
	case werr := <-coordErr:
		t.Fatalf("主控 Wait 失败: %v", werr)
	case <-time.After(time.Second):
		t.Fatal("主控等待 Worker 结单唤醒超时")
	}

	// 未被点名的 worker-2 应正常超时，不得因 worker-1 结单被误唤醒。
	if werr := <-otherErr; !errors.Is(werr, context.DeadlineExceeded) {
		t.Fatalf("未点名 worker-2 不应被他人结单唤醒，期望 DeadlineExceeded，实际 %v", werr)
	}

	// 2. 历史命中：后入场的主控调用 Wait(since=1) 也能立即命中 #2 结单消息。
	hist, err := bus.Wait(context.Background(), WaitFilter{
		SwarmID:      "s1",
		MemberName:   "coordinator",
		Since:        1,
		MentionsOnly: true,
	})
	if err != nil || len(hist) != 1 || hist[0].Seq != 2 {
		t.Fatalf("历史命中主控结单唤醒失败: got=%+v err=%v", hist, err)
	}
}

func TestMemoryBusValidationAndSubscribeRace(t *testing.T) {
	if _, err := NewMemoryBus(-1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负历史上限期望 ErrInvalidArgument，实际 %v", err)
	}

	bus, err := NewMemoryBus(32)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	if _, err := bus.Wait(context.Background(), WaitFilter{SwarmID: ""}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("空 SwarmID 期望 ErrInvalidArgument，实际 %v", err)
	}
	if _, err := bus.Wait(context.Background(), WaitFilter{SwarmID: "s1", Since: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("负 Since 期望 ErrInvalidArgument，实际 %v", err)
	}
	if _, err := bus.Wait(context.Background(), WaitFilter{SwarmID: "s1", MentionsOnly: true}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("MentionsOnly=true 且无 MemberName 期望 ErrInvalidArgument，实际 %v", err)
	}

	chSwarm, cancelSwarm := bus.Subscribe("s1")
	chAll, cancelAll := bus.Subscribe("")

	var wg sync.WaitGroup
	// 并发发布并修改调用方原切片，验证深拷贝零数据竞争
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			for i := 1; i <= 25; i++ {
				mentions := []string{"worker-1"}
				ev := NewMessageEvent(Message{
					Seq:        int64(pid*100 + i),
					SwarmID:    "s1",
					SenderName: fmt.Sprintf("sender-%d", pid),
					Mentions:   mentions,
					Text:       "并发消息",
				})
				bus.Publish(ev)
				mentions[0] = "mutated"
			}
		}(p)
	}

	// 并发取消订阅，验证幂等关闭且 Publish 绝不向已关闭通道发送
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		cancelSwarm()
		cancelSwarm() // 幂等重复调用
	}()

	// 同时并发等待唤醒
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		evs, werr := bus.Wait(ctx, WaitFilter{
			SwarmID:      "s1",
			MemberName:   "worker-1",
			Since:        0,
			MentionsOnly: true,
		})
		if werr != nil || len(evs) == 0 {
			t.Errorf("并发 Wait 失败: len=%d err=%v", len(evs), werr)
		}
	}()

	// 发布其他蜂群事件，仅全局订阅者可见
	bus.Publish(BusEvent{
		Kind:    BusEventDebate,
		SwarmID: "s2",
		Debate:  &Debate{ID: "d1", Status: DebateStatusRunning},
	})

	wg.Wait()
	cancelAll()

	// 确认全局订阅至少收到过事件且通道已干净关闭
	received := 0
	for range chAll {
		received++
	}
	if received == 0 {
		t.Fatal("全局订阅者应至少收到 1 条事件")
	}
	for range chSwarm {
		// 排空后应自然退出（已关闭）
	}
}
