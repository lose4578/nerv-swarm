package storage

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

func TestAppendMessageMonotonicCreatedAt(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	tFuture := t0.Add(10 * time.Second)
	tLater := t0.Add(20 * time.Second)

	m1, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-mono",
		SenderName: "coordinator",
		Text:       "消息 1",
		CreatedAt:  tFuture,
	})
	if err != nil {
		t.Fatalf("写入消息 1 失败: %v", err)
	}
	if !m1.CreatedAt.Equal(tFuture) {
		t.Fatalf("消息 1 时间戳不匹配: got=%v want=%v", m1.CreatedAt, tFuture)
	}

	// 传入倒拨时间戳 t0 < tFuture：事务内必须钳位至 prevSeq.CreatedAt（tFuture）。
	m2, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-mono",
		SenderName: "worker-1",
		Text:       "消息 2（时钟回拨）",
		CreatedAt:  t0,
	})
	if err != nil {
		t.Fatalf("写入消息 2 失败: %v", err)
	}
	if !m2.CreatedAt.Equal(tFuture) {
		t.Fatalf("消息 2 时间戳不得回拨: got=%v want=%v", m2.CreatedAt, tFuture)
	}

	// 正常前进时间戳 tLater > tFuture：按原值落盘。
	m3, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-mono",
		SenderName: "worker-2",
		Text:       "消息 3",
		CreatedAt:  tLater,
	})
	if err != nil {
		t.Fatalf("写入消息 3 失败: %v", err)
	}
	if !m3.CreatedAt.Equal(tLater) {
		t.Fatalf("消息 3 时间戳不匹配: got=%v want=%v", m3.CreatedAt, tLater)
	}

	// 回读 SQLite 验证持久化时间戳单调不减。
	res, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-mono"})
	if err != nil || len(res.Messages) != 3 {
		t.Fatalf("回读消息失败: res=%+v err=%v", res, err)
	}
	if res.Messages[1].CreatedAt.Before(res.Messages[0].CreatedAt) || res.Messages[2].CreatedAt.Before(res.Messages[1].CreatedAt) {
		t.Fatalf("同群消息持久化时间戳未保持单调: %v, %v, %v",
			res.Messages[0].CreatedAt, res.Messages[1].CreatedAt, res.Messages[2].CreatedAt)
	}

	// 不同蜂群互不影响。
	other, err := st.AppendMessage(ctx, core.Message{
		SwarmID:    "sw-other",
		SenderName: "coordinator",
		Text:       "他群消息",
		CreatedAt:  t0,
	})
	if err != nil {
		t.Fatalf("写入他群消息失败: %v", err)
	}
	if !other.CreatedAt.Equal(t0) {
		t.Fatalf("不同蜂群时间戳不应互相钳位: got=%v want=%v", other.CreatedAt, t0)
	}
}

func TestReadMessagesDMOnlyACLAndLegacyCompatibility(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	const swarmID = "sw-dm-acl"
	seed := []core.Message{
		{SwarmID: swarmID, Channel: "", SenderName: "coordinator", Text: "1-主板公告"},
		{SwarmID: swarmID, Channel: "#backend", SenderName: "alice", Text: "2-公共后端频道"},
		{SwarmID: swarmID, Channel: "dm:alice:bob", SenderName: "alice", Text: "3-规范私聊 alice->bob"},
		{SwarmID: swarmID, Channel: "dm:alice:bob", SenderName: "bob", Text: "4-规范私聊 bob->alice"},
		{SwarmID: swarmID, Channel: "dm:alice", SenderName: "bob", Text: "5-历史单段 bob->alice"},
		{SwarmID: swarmID, Channel: "dm:bob", SenderName: "alice", Text: "6-历史单段 alice->bob"},
		{SwarmID: swarmID, Channel: "dm:alice:charlie", SenderName: "charlie", Text: "7-规范私聊 charlie->alice"},
		{SwarmID: swarmID, Channel: "dm:a_b:bob", SenderName: "a_b", Text: "8-含下划线成员私聊"},
		{SwarmID: swarmID, Channel: "dm:alice:bob10", SenderName: "bob10", Text: "9-前缀碰撞成员私聊"},
		{SwarmID: swarmID, Channel: "#frontend", SenderName: "charlie", Text: "10-公共前端频道"},
	}
	for _, m := range seed {
		if _, err := st.AppendMessage(ctx, m); err != nil {
			t.Fatalf("写入种子消息失败: %v", err)
		}
	}

	// 1. Worker charlie 无过滤读：可见主板、全部公共 #channel 与自身参与的 DM，屏蔽全部第三方 DM。
	charlieRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:    swarmID,
		ViewerName: "charlie",
	})
	if err != nil {
		t.Fatalf("charlie ReadMessages 失败: %v", err)
	}
	if charlieRes.Head != 10 {
		t.Fatalf("charlie 读取权威 Head 期望 10，实际 %d", charlieRes.Head)
	}
	if got := extractSeqs(charlieRes.Messages); !slices.Equal(got, []int64{1, 2, 7, 10}) {
		t.Fatalf("charlie 可见消息集合不符合仅隔离 DM 契约: got=%v want=[1 2 7 10]", got)
	}

	// 2. SQLite 下划线通配符免疫：axb 不得误匹配 dm:a_b:bob。
	axbRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:    swarmID,
		ViewerName: "axb",
	})
	if err != nil {
		t.Fatalf("axb ReadMessages 失败: %v", err)
	}
	if got := extractSeqs(axbRes.Messages); !slices.Equal(got, []int64{1, 2, 10}) {
		t.Fatalf("axb 不应匹配含下划线的 dm:a_b:bob: got=%v want=[1 2 10]", got)
	}

	// 3. 前缀碰撞免疫：bob 可见自身规范+历史 DM，绝不可见 bob10 的 DM (#9)。
	bobRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:    swarmID,
		ViewerName: "bob",
	})
	if err != nil {
		t.Fatalf("bob ReadMessages 失败: %v", err)
	}
	if got := extractSeqs(bobRes.Messages); !slices.Equal(got, []int64{1, 2, 3, 4, 5, 6, 8, 10}) {
		t.Fatalf("bob 可见消息集合异常: got=%v want=[1 2 3 4 5 6 8 10]", got)
	}

	// 4. 指定规范双段 dm:alice:bob（含乱序入参 dm:bob:alice）：同时兼容规范双段行 (#3,#4) 与双向历史单段行 (#5,#6)。
	for _, ch := range []string{"dm:alice:bob", "dm:bob:alice"} {
		dmRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID:    swarmID,
			Channel:    ch,
			ViewerName: "alice",
		})
		if err != nil {
			t.Fatalf("读取 %s 失败: %v", ch, err)
		}
		if dmRes.Head != 10 {
			t.Fatalf("读取 %s 权威 Head 期望 10，实际 %d", ch, dmRes.Head)
		}
		if got := extractSeqs(dmRes.Messages); !slices.Equal(got, []int64{3, 4, 5, 6}) {
			t.Fatalf("读取 %s 应同时命中规范与历史双向私聊: got=%v want=[3 4 5 6]", ch, got)
		}
	}

	// 5. 第三方 Worker 直查他人规范私聊频道返回空集，不泄漏任何消息。
	snooped, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:    swarmID,
		Channel:    "dm:alice:bob",
		ViewerName: "charlie",
	})
	if err != nil {
		t.Fatalf("第三方直查私聊出错: %v", err)
	}
	if len(snooped.Messages) != 0 || snooped.Head != 10 {
		t.Fatalf("第三方 charlie 直查 dm:alice:bob 不应返回消息: res=%+v", snooped)
	}

	// 6. IncludeAllChannels=true（Coordinator / 只读 API）返回全量 10 条。
	allRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:            swarmID,
		ViewerName:         "coordinator",
		IncludeAllChannels: true,
	})
	if err != nil {
		t.Fatalf("全量读取失败: %v", err)
	}
	if got := extractSeqs(allRes.Messages); !slices.Equal(got, []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) {
		t.Fatalf("IncludeAllChannels=true 应返回全量消息: got=%v", got)
	}

	// 7. 定点 Seqs 读取同样遵守 DM ACL。
	seqsRes, err := st.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID:    swarmID,
		ViewerName: "charlie",
		Seqs:       []int64{3, 5, 7},
	})
	if err != nil {
		t.Fatalf("charlie seqs 读取失败: %v", err)
	}
	if got := extractSeqs(seqsRes.Messages); !slices.Equal(got, []int64{7}) {
		t.Fatalf("charlie seqs 读取不应泄漏 #3/#5: got=%v want=[7]", got)
	}
}
