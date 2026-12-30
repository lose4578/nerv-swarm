package core

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestCollabEnumsAndForumCategoryNormalization(t *testing.T) {
	if !AuthorTypeHuman.Valid() || !AuthorTypeAgent.Valid() || AuthorType("bot").Valid() {
		t.Fatal("AuthorType.Valid 判定异常")
	}
	if !RoomModeOpen.Valid() || !RoomModeBlind.Valid() || RoomMode("private").Valid() {
		t.Fatal("RoomMode.Valid 判定异常")
	}
	if !RoomStatusOpen.Valid() || !RoomStatusClosed.Valid() || RoomStatus("archived").Valid() {
		t.Fatal("RoomStatus.Valid 判定异常")
	}
	if !ForumStatusOpen.Valid() || !ForumStatusPinned.Valid() || !ForumStatusResolved.Valid() || ForumThreadStatus("closed").Valid() {
		t.Fatal("ForumThreadStatus.Valid 判定异常")
	}

	cases := []struct {
		raw     string
		want    string
		wantErr bool
	}{
		{"", ForumCategoryDiscussion, false},
		{"  ", ForumCategoryDiscussion, false},
		{"discussion", ForumCategoryDiscussion, false},
		{"PROPOSAL", ForumCategoryProposal, false},
		{" adr ", ForumCategoryADR, false},
		{"pitfall", ForumCategoryPitfall, false},
		{"question", ForumCategoryQuestion, false},
		{"unknown", "", true},
	}
	for _, tc := range cases {
		got, err := NormalizeForumCategory(tc.raw)
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("NormalizeForumCategory(%q) 期望 ErrInvalidArgument，实际 err=%v", tc.raw, err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("NormalizeForumCategory(%q) = (%q, %v)，期望 (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
}

func TestCollabDomainTypesJSONTagsAndRoundTrip(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 5, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	closedAt := t0.Add(10 * time.Minute)

	// 1. Room 精确 JSON key 锁定与往返校验
	room := Room{
		ID:           "room-1",
		SwarmID:      "sw-1",
		OwnerID:      "local",
		Topic:        "存储架构评审",
		Mode:         RoomModeBlind,
		Status:       RoomStatusClosed,
		CreatedBy:    "coordinator",
		AuthorType:   AuthorTypeAgent,
		DebateID:     "deb-1",
		Summary:      "采用 SQLite WAL + CJK FTS5",
		ResultURI:    "artifact://" + strings.Repeat("ab", 32),
		MessageCount: 4,
		CreatedAt:    t0,
		UpdatedAt:    t1,
		ClosedAt:     &closedAt,
	}
	rawRoom, err := json.Marshal(room)
	if err != nil {
		t.Fatalf("序列化 Room 失败: %v", err)
	}
	assertJSONKeys(t, "Room", rawRoom, []string{
		"id", "swarm_id", "owner_id", "topic", "mode", "status", "created_by",
		"author_type", "debate_id", "summary", "result_uri", "message_count",
		"created_at", "updated_at", "closed_at",
	})
	var gotRoom Room
	if err := json.Unmarshal(rawRoom, &gotRoom); err != nil {
		t.Fatalf("反序列化 Room 失败: %v", err)
	}
	if gotRoom.ID != room.ID || gotRoom.SwarmID != room.SwarmID || gotRoom.Mode != RoomModeBlind ||
		gotRoom.Status != RoomStatusClosed || gotRoom.MessageCount != 4 ||
		gotRoom.ClosedAt == nil || !gotRoom.ClosedAt.Equal(closedAt) {
		t.Fatalf("Room JSON 往返不一致: %+v", gotRoom)
	}

	// 2. RoomMessage 精确 JSON key 锁定与往返校验
	rmsg := RoomMessage{
		ID:          "rmsg-1",
		RoomID:      "room-1",
		SwarmID:     "sw-1",
		Seq:         2,
		Author:      "worker-1",
		AuthorType:  AuthorTypeAgent,
		Harness:     "codex",
		Model:       "gpt-5",
		Round:       1,
		Body:        "建议在事务内分配单调序号",
		ArtifactURI: "artifact://" + strings.Repeat("cd", 32),
		Refs:        []string{"vnext/storage/collab.go"},
		Mentions:    []string{"coordinator"},
		ReplyToSeq:  1,
		CreatedAt:   t1,
	}
	rawRMsg, err := json.Marshal(rmsg)
	if err != nil {
		t.Fatalf("序列化 RoomMessage 失败: %v", err)
	}
	assertJSONKeys(t, "RoomMessage", rawRMsg, []string{
		"id", "room_id", "swarm_id", "seq", "author", "author_type", "harness",
		"model", "round", "body", "artifact_uri", "refs", "mentions",
		"reply_to_seq", "created_at",
	})
	var gotRMsg RoomMessage
	if err := json.Unmarshal(rawRMsg, &gotRMsg); err != nil {
		t.Fatalf("反序列化 RoomMessage 失败: %v", err)
	}
	if gotRMsg.Seq != 2 || gotRMsg.ReplyToSeq != 1 || gotRMsg.Harness != "codex" ||
		!slices.Equal(gotRMsg.Refs, rmsg.Refs) || !slices.Equal(gotRMsg.Mentions, rmsg.Mentions) {
		t.Fatalf("RoomMessage JSON 往返不一致: %+v", gotRMsg)
	}

	// 3. ForumThread 精确 JSON key 锁定与往返校验
	thread := ForumThread{
		ID:          "thread-1",
		ProjectID:   "proj-alpha",
		SwarmID:     "sw-1",
		OwnerID:     "local",
		Category:    ForumCategoryADR,
		Title:       "ADR-01: 异步论坛 FTS5 分词方案",
		Body:        "采用 trigram 配合短词子串回退以覆盖中文 2 字词",
		ArtifactURI: "artifact://" + strings.Repeat("ef", 32),
		Author:      "human-alice",
		AuthorType:  AuthorTypeHuman,
		Status:      ForumStatusPinned,
		Tags:        []string{"adr", "sqlite", "fts5"},
		Refs:        []string{"vnext/storage/memory.go"},
		ReplyCount:  3,
		CreatedAt:   t0,
		UpdatedAt:   t1,
	}
	rawThread, err := json.Marshal(thread)
	if err != nil {
		t.Fatalf("序列化 ForumThread 失败: %v", err)
	}
	assertJSONKeys(t, "ForumThread", rawThread, []string{
		"id", "project_id", "swarm_id", "owner_id", "category", "title", "body",
		"artifact_uri", "author", "author_type", "status", "tags", "refs",
		"reply_count", "created_at", "updated_at",
	})
	var gotThread ForumThread
	if err := json.Unmarshal(rawThread, &gotThread); err != nil {
		t.Fatalf("反序列化 ForumThread 失败: %v", err)
	}
	if gotThread.ID != thread.ID || gotThread.Category != ForumCategoryADR || gotThread.Status != ForumStatusPinned ||
		gotThread.ReplyCount != 3 || !slices.Equal(gotThread.Tags, thread.Tags) || !slices.Equal(gotThread.Refs, thread.Refs) {
		t.Fatalf("ForumThread JSON 往返不一致: %+v", gotThread)
	}

	// 4. ForumReply 精确 JSON key 锁定与往返校验
	reply := ForumReply{
		ID:          "freply-1",
		ThreadID:    "thread-1",
		Seq:         1,
		Author:      "verifier",
		AuthorType:  AuthorTypeAgent,
		Body:        "同意该方案，已补充 2 字中文回归用例",
		ArtifactURI: "artifact://" + strings.Repeat("12", 32),
		Refs:        []string{"vnext/storage/collab_test.go"},
		Mentions:    []string{"human-alice"},
		CreatedAt:   t1,
	}
	rawReply, err := json.Marshal(reply)
	if err != nil {
		t.Fatalf("序列化 ForumReply 失败: %v", err)
	}
	assertJSONKeys(t, "ForumReply", rawReply, []string{
		"id", "thread_id", "seq", "author", "author_type", "body",
		"artifact_uri", "refs", "mentions", "created_at",
	})
	var gotReply ForumReply
	if err := json.Unmarshal(rawReply, &gotReply); err != nil {
		t.Fatalf("反序列化 ForumReply 失败: %v", err)
	}
	if gotReply.ID != reply.ID || gotReply.Seq != 1 ||
		!slices.Equal(gotReply.Refs, reply.Refs) || !slices.Equal(gotReply.Mentions, reply.Mentions) {
		t.Fatalf("ForumReply JSON 往返不一致: %+v", gotReply)
	}
}

func TestMemoryBusRoomAndForumEventsCloneAndGlobalBroadcast(t *testing.T) {
	bus, err := NewMemoryBus(16)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}

	chAll, cancelAll := bus.Subscribe("")
	defer cancelAll()
	chSw1, cancelSw1 := bus.Subscribe("sw-1")
	defer cancelSw1()

	closedAt := time.Date(2026, 12, 30, 6, 0, 0, 0, time.UTC)
	closedAtInput := closedAt
	room := &Room{ID: "r1", SwarmID: "sw-1", Topic: "评审", Mode: RoomModeOpen, Status: RoomStatusClosed, ClosedAt: &closedAtInput}
	rmsg := &RoomMessage{ID: "rm1", RoomID: "r1", SwarmID: "sw-1", Seq: 1, Author: "w1", Body: "ok", Refs: []string{"a.go"}, Mentions: []string{"c"}}
	bus.Publish(BusEvent{
		Kind:        BusEventRoom,
		SwarmID:     "sw-1",
		Room:        room,
		RoomMessage: rmsg,
	})
	// 修改调用方原结构体切片与指针，验证总线深拷贝隔离
	rmsg.Refs[0] = "mutated"
	rmsg.Mentions[0] = "mutated"
	*room.ClosedAt = closedAt.Add(time.Hour)

	evSw1 := <-chSw1
	if evSw1.Kind != BusEventRoom || evSw1.Room == nil || evSw1.RoomMessage == nil {
		t.Fatalf("sw-1 订阅者未收到完整 BusEventRoom: %+v", evSw1)
	}
	if !evSw1.Room.ClosedAt.Equal(closedAt) || evSw1.RoomMessage.Refs[0] != "a.go" || evSw1.RoomMessage.Mentions[0] != "c" {
		t.Fatalf("BusEventRoom 深拷贝失效: room=%+v msg=%+v", evSw1.Room, evSw1.RoomMessage)
	}
	<-chAll // 消费同一条 room 事件

	// 发布不绑定 SwarmID 的全局论坛事件：全局订阅者必须收到，sw-1 订阅者不应收到
	thread := &ForumThread{ID: "ft1", ProjectID: GlobalForumProjectID, Title: "全局公告", Tags: []string{"notice"}, Refs: []string{"README.md"}}
	reply := &ForumReply{ID: "fr1", ThreadID: "ft1", Seq: 1, Author: "alice", Body: "收到", Refs: []string{"r1"}, Mentions: []string{"all"}}
	bus.Publish(BusEvent{
		Kind:        BusEventForum,
		ForumThread: thread,
		ForumReply:  reply,
	})
	thread.Tags[0] = "mutated"
	reply.Mentions[0] = "mutated"

	evForum := <-chAll
	if evForum.Kind != BusEventForum || evForum.ForumThread == nil || evForum.ForumReply == nil {
		t.Fatalf("全局订阅者未收到完整 BusEventForum: %+v", evForum)
	}
	if evForum.ForumThread.Tags[0] != "notice" || evForum.ForumReply.Mentions[0] != "all" {
		t.Fatalf("BusEventForum 深拷贝失效: thread=%+v reply=%+v", evForum.ForumThread, evForum.ForumReply)
	}

	// 验证 BusEvent JSON omitempty 不泄漏空字段
	rawEv, err := json.Marshal(evForum)
	if err != nil {
		t.Fatalf("序列化 BusEventForum 失败: %v", err)
	}
	if strings.Contains(string(rawEv), `"room"`) || strings.Contains(string(rawEv), `"room_message"`) {
		t.Fatalf("空 Room/RoomMessage 字段应被 omitempty 省略: %s", rawEv)
	}
	if !strings.Contains(string(rawEv), `"forum_thread"`) || !strings.Contains(string(rawEv), `"forum_reply"`) {
		t.Fatalf("BusEventForum 缺少 forum_thread/forum_reply JSON 字段: %s", rawEv)
	}

	select {
	case unexpected := <-chSw1:
		t.Fatalf("sw-1 订阅者不应收到无 SwarmID 的全局论坛事件: %+v", unexpected)
	default:
	}
}

func assertJSONKeys(t *testing.T, label string, raw []byte, wantKeys []string) {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("解析 %s JSON 失败: %v", label, err)
	}
	if len(m) != len(wantKeys) {
		t.Fatalf("%s JSON 字段数量不符: got=%d (%v) want=%d (%v)", label, len(m), m, len(wantKeys), wantKeys)
	}
	for _, k := range wantKeys {
		if _, ok := m[k]; !ok {
			t.Fatalf("%s JSON 缺少预期字段 %q: %s", label, k, raw)
		}
	}
}
