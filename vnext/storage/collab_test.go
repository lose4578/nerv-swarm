package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

func TestRoomCRUDListAndMessageAppendPagination(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
	t1 := t0.Add(2 * time.Minute)
	t2 := t1.Add(2 * time.Minute)
	closedAt := t2.Add(time.Minute)

	// 1. 保存会议室并验证默认值与全字段持久化
	if err := st.SaveRoom(ctx, core.Room{
		ID:         "room-open",
		SwarmID:    "sw-a",
		OwnerID:    "owner-1",
		Topic:      "异步架构讨论",
		CreatedBy:  "human-alice",
		AuthorType: core.AuthorTypeHuman,
		CreatedAt:  t0,
		UpdatedAt:  t0,
	}); err != nil {
		t.Fatalf("SaveRoom(room-open) 失败: %v", err)
	}
	if err := st.SaveRoom(ctx, core.Room{
		ID:         "room-blind",
		SwarmID:    "sw-b",
		OwnerID:    "owner-2",
		Topic:      "盲评对抗室",
		Mode:       core.RoomModeBlind,
		Status:     core.RoomStatusOpen,
		CreatedBy:  "coordinator",
		AuthorType: core.AuthorTypeAgent,
		DebateID:   "deb-42",
		CreatedAt:  t1,
		UpdatedAt:  t1,
	}); err != nil {
		t.Fatalf("SaveRoom(room-blind) 失败: %v", err)
	}

	gotOpen, err := st.GetRoom(ctx, "room-open")
	if err != nil {
		t.Fatalf("GetRoom(room-open) 失败: %v", err)
	}
	if gotOpen.Mode != core.RoomModeOpen || gotOpen.Status != core.RoomStatusOpen ||
		gotOpen.MessageCount != 0 || gotOpen.ClosedAt != nil || !gotOpen.CreatedAt.Equal(t0) {
		t.Fatalf("room-open 默认值或字段异常: %+v", gotOpen)
	}

	// ListRooms(swarmID=="") 返回全部并按 updated_at DESC 排序
	allRooms, err := st.ListRooms(ctx, "")
	if err != nil || len(allRooms) != 2 || allRooms[0].ID != "room-blind" || allRooms[1].ID != "room-open" {
		t.Fatalf("ListRooms(\"\") 排序异常: rooms=%+v err=%v", allRooms, err)
	}
	swARooms, err := st.ListRooms(ctx, "sw-a")
	if err != nil || len(swARooms) != 1 || swARooms[0].ID != "room-open" {
		t.Fatalf("ListRooms(sw-a) 隔离异常: rooms=%+v err=%v", swARooms, err)
	}

	// 2. 追加会议室消息：验证自动继承 swarm_id、全字段持久化、防御性拷贝与 message_count/updated_at 同步更新
	refs := []string{"vnext/core/collab.go"}
	mentions := []string{"coordinator", "verifier"}
	m1, err := st.AppendRoomMessage(ctx, core.RoomMessage{
		ID:          "rmsg-1",
		RoomID:      "room-open",
		Author:      "worker-1",
		AuthorType:  core.AuthorTypeAgent,
		Harness:     "codex",
		Model:       "gpt-5",
		Round:       1,
		Body:        "第一条会议室发言",
		ArtifactURI: "artifact://" + strings.Repeat("aa", 32),
		Refs:        refs,
		Mentions:    mentions,
		ReplyToSeq:  0,
		CreatedAt:   t2,
	})
	if err != nil {
		t.Fatalf("AppendRoomMessage(m1) 失败: %v", err)
	}
	refs[0] = "mutated"
	mentions[0] = "mutated"
	if m1.Seq != 1 || m1.SwarmID != "sw-a" {
		t.Fatalf("m1 序号或 swarm_id 继承异常: %+v", m1)
	}

	// 重复 ID 直接报 ErrAlreadyExists
	if _, err := st.AppendRoomMessage(ctx, core.RoomMessage{
		ID:     "rmsg-1",
		RoomID: "room-open",
		Author: "worker-1",
		Body:   "重复 ID",
	}); !errors.Is(err, core.ErrAlreadyExists) {
		t.Fatalf("重复 room_message ID 期望 ErrAlreadyExists，实际: %v", err)
	}
	// 不存在的 room 报 ErrNotFound
	if _, err := st.AppendRoomMessage(ctx, core.RoomMessage{
		RoomID: "room-missing",
		Author: "worker-1",
		Body:   "无主消息",
	}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在 room 追加消息期望 ErrNotFound，实际: %v", err)
	}

	for i := 2; i <= 5; i++ {
		appended, err := st.AppendRoomMessage(ctx, core.RoomMessage{
			RoomID:     "room-open",
			Author:     fmt.Sprintf("worker-%d", i),
			AuthorType: core.AuthorTypeAgent,
			Body:       fmt.Sprintf("会议室发言 %d", i),
			ReplyToSeq: uint64(i - 1),
			CreatedAt:  t2.Add(time.Duration(i) * time.Second),
		})
		if err != nil || appended.Seq != uint64(i) || appended.ID == "" {
			t.Fatalf("追加第 %d 条会议室消息失败: msg=%+v err=%v", i, appended, err)
		}
	}

	// 验证 room-open 的 message_count 与 updated_at 已同步刷新，且现排在 ListRooms 首位
	afterAppend, err := st.GetRoom(ctx, "room-open")
	if err != nil {
		t.Fatalf("GetRoom(room-open) 追加后失败: %v", err)
	}
	if afterAppend.MessageCount != 5 || !afterAppend.UpdatedAt.Equal(t2.Add(5*time.Second)) {
		t.Fatalf("AppendRoomMessage 未同步更新 message_count/updated_at: %+v", afterAppend)
	}

	// 3. 分页读取 ListRoomMessages：验证权威 head 恒为 5 且完整字段一致
	var gotSeqs []uint64
	var since uint64
	for {
		page, head, err := st.ListRoomMessages(ctx, "room-open", since, 2)
		if err != nil {
			t.Fatalf("ListRoomMessages 分页失败: %v", err)
		}
		if head != 5 {
			t.Fatalf("期望权威 head=5，实际: %d", head)
		}
		if len(page) == 0 {
			break
		}
		if since == 0 {
			if !slices.Equal(page[0].Refs, []string{"vnext/core/collab.go"}) ||
				!slices.Equal(page[0].Mentions, []string{"coordinator", "verifier"}) ||
				page[0].Harness != "codex" || page[0].Model != "gpt-5" || page[0].Round != 1 {
				t.Fatalf("首条会议室消息全字段不符: %+v", page[0])
			}
		}
		for _, m := range page {
			gotSeqs = append(gotSeqs, m.Seq)
			since = m.Seq
		}
	}
	if !slices.Equal(gotSeqs, []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("会议室分页游标遍历序列异常: %v", gotSeqs)
	}

	// 4. 关闭会议室（未显式携带 CreatedAt 与 MessageCount 时保留既有值）
	if err := st.SaveRoom(ctx, core.Room{
		ID:        "room-open",
		SwarmID:   "sw-a",
		Topic:     "异步架构讨论（已结案）",
		Mode:      core.RoomModeOpen,
		Status:    core.RoomStatusClosed,
		Summary:   "确定采用 vnext@3 方案",
		ResultURI: "artifact://" + strings.Repeat("bb", 32),
		UpdatedAt: closedAt,
		ClosedAt:  &closedAt,
	}); err != nil {
		t.Fatalf("关闭会议室 SaveRoom 失败: %v", err)
	}
	closedRoom, err := st.GetRoom(ctx, "room-open")
	if err != nil {
		t.Fatalf("读取已关闭会议室失败: %v", err)
	}
	if closedRoom.Status != core.RoomStatusClosed || closedRoom.MessageCount != 5 ||
		!closedRoom.CreatedAt.Equal(t0) || closedRoom.ClosedAt == nil || !closedRoom.ClosedAt.Equal(closedAt) ||
		closedRoom.Summary != "确定采用 vnext@3 方案" {
		t.Fatalf("关闭会议室字段保留异常: %+v", closedRoom)
	}

	// 5. 参数校验与不存在错误
	if _, err := st.GetRoom(ctx, "non-exist"); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("GetRoom 不存在期望 ErrNotFound，实际: %v", err)
	}
	for _, bad := range []core.Room{
		{SwarmID: "sw-a", Topic: "t"},
		{ID: "r", Topic: "t"},
		{ID: "r", SwarmID: "sw-a"},
		{ID: "r", SwarmID: "sw-a", Topic: "t", Mode: "secret"},
		{ID: "r", SwarmID: "sw-a", Topic: "t", Status: "paused"},
		{ID: "r", SwarmID: "sw-a", Topic: "t", AuthorType: "bot"},
		{ID: "r", SwarmID: "sw-a", Topic: "t", MessageCount: -1},
	} {
		if err := st.SaveRoom(ctx, bad); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法 Room %+v 期望 ErrInvalidArgument，实际: %v", bad, err)
		}
	}
}

func TestForumThreadPinnedOrderingFiltersAndReplies(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Minute)
	t2 := t0.Add(2 * time.Minute)
	t3 := t0.Add(3 * time.Minute)
	t4 := t0.Add(4 * time.Minute)

	threads := []core.ForumThread{
		{
			// 较早的全局置顶帖：必须排在所有非置顶帖之前
			ID:         "ft-global-pin",
			ProjectID:  "", // 空值默认归入 global
			Category:   "", // 空值默认 discussion
			Title:      "全局协作规范置顶",
			Body:       "所有项目共享的异步论坛指南",
			Author:     "human-lead",
			AuthorType: core.AuthorTypeHuman,
			Status:     core.ForumStatusPinned,
			Tags:       []string{"guide", "global"},
			CreatedAt:  t0,
			UpdatedAt:  t0,
		},
		{
			// 较新的项目 A 置顶帖：排在较早置顶帖前面
			ID:         "ft-a-pin",
			ProjectID:  "proj-a",
			SwarmID:    "sw-a",
			Category:   core.ForumCategoryADR,
			Title:      "项目 A 置顶架构决策",
			Body:       "采用纯标准库核心分层",
			Author:     "coordinator",
			AuthorType: core.AuthorTypeAgent,
			Status:     core.ForumStatusPinned,
			Tags:       []string{"adr"},
			CreatedAt:  t1,
			UpdatedAt:  t1,
		},
		{
			// 更新时间最新的普通 open 帖：必须排在全部 pinned 帖之后
			ID:         "ft-a-open-latest",
			ProjectID:  "proj-a",
			Category:   core.ForumCategoryProposal,
			Title:      "最新提案",
			Body:       "提案正文",
			Author:     "worker-1",
			AuthorType: core.AuthorTypeAgent,
			Status:     core.ForumStatusOpen,
			CreatedAt:  t4,
			UpdatedAt:  t4,
		},
		{
			ID:         "ft-a-resolved",
			ProjectID:  "proj-a",
			Category:   core.ForumCategoryPitfall,
			Title:      "已解决踩坑记录",
			Body:       "踩坑详情",
			Author:     "worker-2",
			AuthorType: core.AuthorTypeAgent,
			Status:     core.ForumStatusResolved,
			CreatedAt:  t2,
			UpdatedAt:  t2,
		},
		{
			ID:         "ft-b-only",
			ProjectID:  "proj-b",
			Category:   core.ForumCategoryQuestion,
			Title:      "项目 B 独立问题",
			Body:       "仅项目 B 可见",
			Author:     "worker-b",
			AuthorType: core.AuthorTypeAgent,
			Status:     core.ForumStatusOpen,
			CreatedAt:  t3,
			UpdatedAt:  t3,
		},
	}

	for _, th := range threads {
		if err := st.SaveForumThread(ctx, th); err != nil {
			t.Fatalf("SaveForumThread(%s) 失败: %v", th.ID, err)
		}
	}

	// 验证默认值
	gotGlobal, err := st.GetForumThread(ctx, "ft-global-pin")
	if err != nil {
		t.Fatalf("GetForumThread(ft-global-pin) 失败: %v", err)
	}
	if gotGlobal.ProjectID != core.GlobalForumProjectID || gotGlobal.Category != core.ForumCategoryDiscussion {
		t.Fatalf("默认值填充异常: %+v", gotGlobal)
	}

	// 1. proj-a 列表应包含 proj-a + global（隔离 proj-b），且 pinned 置顶优先、同级按 updated_at DESC
	listA, err := st.ListForumThreads(ctx, "proj-a", "", "", 0)
	if err != nil {
		t.Fatalf("ListForumThreads(proj-a) 失败: %v", err)
	}
	wantA := []string{"ft-a-pin", "ft-global-pin", "ft-a-open-latest", "ft-a-resolved"}
	gotA := make([]string, len(listA))
	for i, th := range listA {
		gotA[i] = th.ID
	}
	if !slices.Equal(gotA, wantA) {
		t.Fatalf("proj-a 置顶与时间倒序结果异常: got=%v want=%v", gotA, wantA)
	}

	// 2. global 仅返回 global 帖子
	listGlobal, err := st.ListForumThreads(ctx, core.GlobalForumProjectID, "", "", 0)
	if err != nil || len(listGlobal) != 1 || listGlobal[0].ID != "ft-global-pin" {
		t.Fatalf("ListForumThreads(global) 隔离异常: list=%+v err=%v", listGlobal, err)
	}

	// 3. 空 projectID 返回全部 5 条，且支持 category / status / limit 过滤
	listAll, err := st.ListForumThreads(ctx, "", "", "", 0)
	if err != nil || len(listAll) != 5 {
		t.Fatalf("ListForumThreads(\"\") 期望 5 条，实际 len=%d err=%v", len(listAll), err)
	}
	listLimited, err := st.ListForumThreads(ctx, "proj-a", "", "", 2)
	if err != nil || len(listLimited) != 2 || listLimited[0].ID != "ft-a-pin" || listLimited[1].ID != "ft-global-pin" {
		t.Fatalf("ListForumThreads limit=2 异常: %+v err=%v", listLimited, err)
	}
	listCat, err := st.ListForumThreads(ctx, "", core.ForumCategoryPitfall, string(core.ForumStatusResolved), 10)
	if err != nil || len(listCat) != 1 || listCat[0].ID != "ft-a-resolved" {
		t.Fatalf("ListForumThreads 分类与状态过滤异常: %+v err=%v", listCat, err)
	}

	// 4. 追加回复并验证 reply_count、updated_at、分页 head 与参数错误
	r1, err := st.AppendForumReply(ctx, core.ForumReply{
		ID:          "fr-1",
		ThreadID:    "ft-a-resolved",
		Author:      "verifier",
		AuthorType:  core.AuthorTypeAgent,
		Body:        "第一条回复",
		ArtifactURI: "artifact://" + strings.Repeat("11", 32),
		Refs:        []string{"vnext/storage/collab.go"},
		Mentions:    []string{"worker-2"},
		CreatedAt:   t4.Add(10 * time.Second),
	})
	if err != nil || r1.Seq != 1 {
		t.Fatalf("AppendForumReply(fr-1) 失败: r1=%+v err=%v", r1, err)
	}
	r2, err := st.AppendForumReply(ctx, core.ForumReply{
		ThreadID:  "ft-a-resolved",
		Author:    "human-lead",
		Body:      "第二条回复",
		CreatedAt: t4.Add(20 * time.Second),
	})
	if err != nil || r2.Seq != 2 || r2.ID == "" {
		t.Fatalf("AppendForumReply(fr-2) 失败: r2=%+v err=%v", r2, err)
	}

	updatedThread, err := st.GetForumThread(ctx, "ft-a-resolved")
	if err != nil {
		t.Fatalf("GetForumThread 回复后失败: %v", err)
	}
	if updatedThread.ReplyCount != 2 || !updatedThread.UpdatedAt.Equal(t4.Add(20*time.Second)) {
		t.Fatalf("AppendForumReply 未同步更新 reply_count/updated_at: %+v", updatedThread)
	}

	// 分页读取回复
	p1, h1, err := st.ListForumReplies(ctx, "ft-a-resolved", 0, 1)
	if err != nil || h1 != 2 || len(p1) != 1 || p1[0].Seq != 1 || !slices.Equal(p1[0].Refs, []string{"vnext/storage/collab.go"}) {
		t.Fatalf("ListForumReplies 第 1 页异常: p1=%+v head=%d err=%v", p1, h1, err)
	}
	p2, h2, err := st.ListForumReplies(ctx, "ft-a-resolved", p1[0].Seq, 10)
	if err != nil || h2 != 2 || len(p2) != 1 || p2[0].Seq != 2 {
		t.Fatalf("ListForumReplies 第 2 页异常: p2=%+v head=%d err=%v", p2, h2, err)
	}

	// 重复 reply ID / 不存在 thread / 非法参数直接报错
	if _, err := st.AppendForumReply(ctx, core.ForumReply{ID: "fr-1", ThreadID: "ft-a-resolved", Author: "x", Body: "dup"}); !errors.Is(err, core.ErrAlreadyExists) {
		t.Fatalf("重复 forum_reply ID 期望 ErrAlreadyExists，实际: %v", err)
	}
	if _, err := st.AppendForumReply(ctx, core.ForumReply{ThreadID: "missing", Author: "x", Body: "orphan"}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("不存在 thread 回复期望 ErrNotFound，实际: %v", err)
	}
	if err := st.SaveForumThread(ctx, core.ForumThread{ID: "bad-cat", Title: "t", Author: "a", Category: "invalid"}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("非法 category 期望 ErrInvalidArgument，实际: %v", err)
	}
}

func TestForumSearchCJKAndEnglishAcrossThreadsTagsAndReplies(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	// 1. 项目 Alpha 帖子（含标题、正文、标签与多条回复）
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "th-sqlite",
		ProjectID: "proj-alpha",
		Category:  core.ForumCategoryPitfall,
		Title:     "SQLite 并发写锁排障记录",
		Body:      "高并发场景下出现 busy_timeout 异常，需要事务串行化",
		Author:    "storage-dev",
		Status:    core.ForumStatusOpen,
		Tags:      []string{"sqlite", "锁", "并发设计"},
		CreatedAt: t0,
		UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("保存 th-sqlite 失败: %v", err)
	}
	if _, err := st.AppendForumReply(ctx, core.ForumReply{
		ThreadID:  "th-sqlite",
		Author:    "verifier",
		Body:      "实测开启 WAL 与缓存预热后性能显著提升，盲评对抗评审一致通过",
		CreatedAt: t0.Add(time.Minute),
	}); err != nil {
		t.Fatalf("追加回复 1 失败: %v", err)
	}
	if _, err := st.AppendForumReply(ctx, core.ForumReply{
		ThreadID:  "th-sqlite",
		Author:    "coordinator",
		Body:      "补充第二条回复：同样提及盲评对抗与 SQLite 写锁",
		CreatedAt: t0.Add(2 * time.Minute),
	}); err != nil {
		t.Fatalf("追加回复 2 失败: %v", err)
	}

	// 2. 全局空间帖子（供任意指定项目 + "global" 共同检索命中）
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "th-global-adr",
		ProjectID: core.GlobalForumProjectID,
		Category:  core.ForumCategoryADR,
		Title:     "全局架构铁尺：零轮询事件总线",
		Body:      "统一使用 MemoryBus 广播房间与论坛事件，杜绝轮询浪费",
		Author:    "architect",
		Status:    core.ForumStatusPinned,
		Tags:      []string{"adr", "eventbus", "轮询"},
		CreatedAt: t0,
		UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("保存 th-global-adr 失败: %v", err)
	}

	// 3. 项目 Beta 帖子（相同关键词，用于校验跨项目严格隔离）
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "th-beta-secret",
		ProjectID: "proj-beta",
		Category:  core.ForumCategoryDiscussion,
		Title:     "Beta 项目的 SQLite 并发写锁与缓存方案",
		Body:      "Beta 内部记录，含盲评对抗关键词",
		Author:    "beta-dev",
		Status:    core.ForumStatusOpen,
		Tags:      []string{"sqlite", "锁"},
		CreatedAt: t0,
		UpdatedAt: t0,
	}); err != nil {
		t.Fatalf("保存 th-beta-secret 失败: %v", err)
	}

	assertHitIDs := func(desc, projectID, query string, wantIDs ...string) {
		t.Helper()
		hits, err := st.SearchForumThreads(ctx, projectID, query, 20)
		if err != nil {
			t.Fatalf("[%s] SearchForumThreads(%q, %q) 失败: %v", desc, projectID, query, err)
		}
		got := make([]string, len(hits))
		for i, h := range hits {
			got[i] = h.ID
		}
		if !slices.Equal(got, wantIDs) {
			t.Fatalf("[%s] SearchForumThreads(%q, %q) 结果不符: got=%v want=%v", desc, projectID, query, got, wantIDs)
		}
	}

	// 纯中文长词（>=3 字）命中标题/正文/标签/回复，且多条回复命中时去重仅返回 1 次，且不泄漏 proj-beta
	assertHitIDs("标题中文长词", "proj-alpha", "并发写锁", "th-sqlite")
	assertHitIDs("标签中文长词", "proj-alpha", "并发设计", "th-sqlite")
	assertHitIDs("回复中文长词+去重", "proj-alpha", "盲评对抗", "th-sqlite")

	// 中文 2 字短词 & 1 字短词命中标题、正文、标签、回复
	assertHitIDs("回复 2 字短词", "proj-alpha", "缓存", "th-sqlite")
	assertHitIDs("全局帖子 2 字短词", "proj-alpha", "轮询", "th-global-adr")
	assertHitIDs("标签 1 字短词", "proj-alpha", "锁", "th-sqlite")

	// 中英文混合 & 跨帖子正文与回复的多词联合检索
	assertHitIDs("英文大小写不敏感", "proj-alpha", "sqlite", "th-sqlite")
	assertHitIDs("跨正文与回复长词组合", "proj-alpha", "busy_timeout 盲评对抗", "th-sqlite")
	assertHitIDs("跨正文长词+回复短词组合", "proj-alpha", "SQLite 缓存", "th-sqlite")
	assertHitIDs("跨标题短词+回复短词组合", "proj-alpha", "锁 缓存", "th-sqlite")

	// 项目隔离边界校验：
	// - "proj-alpha" 包含 proj-alpha + global，严禁泄漏 proj-beta
	// - "global" 仅检索 global，严禁泄漏 proj-alpha 或 proj-beta
	// - "" 覆盖全部项目
	assertHitIDs("指定项目+global 联合可见", "proj-alpha", "MemoryBus", "th-global-adr")
	assertHitIDs("global 隔离 proj-alpha/beta", core.GlobalForumProjectID, "并发写锁")
	assertHitIDs("global 命中自身", core.GlobalForumProjectID, "事件总线", "th-global-adr")
	assertHitIDs("proj-beta 仅见自身", "proj-beta", "并发写锁", "th-beta-secret")
	allSQLite, err := st.SearchForumThreads(ctx, "", "并发写锁", 20)
	if err != nil || len(allSQLite) != 2 {
		t.Fatalf("空 projectID 全库检索期望命中 2 帖，实际 len=%d err=%v", len(allSQLite), err)
	}

	// 特殊 FTS5 运算符字符不报错
	if _, err := st.SearchForumThreads(ctx, "proj-alpha", `foo* OR "bar" :baz`, 10); err != nil {
		t.Fatalf("含 FTS5 特殊字符查询不应报错: %v", err)
	}

	// Upsert 更新主题帖正文后，FTS 索引实时刷新且历史回复仍可检索
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "th-sqlite",
		ProjectID: "proj-alpha",
		Category:  core.ForumCategoryPitfall,
		Title:     "SQLite 事务优化定稿",
		Body:      "已全面采用最新重试策略归档",
		Author:    "storage-dev",
		Status:    core.ForumStatusResolved,
		Tags:      []string{"sqlite", "定稿"},
		UpdatedAt: t0.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("更新 th-sqlite 失败: %v", err)
	}
	assertHitIDs("更新后旧正文不再命中", "proj-alpha", "busy_timeout")
	assertHitIDs("更新后新标题命中", "proj-alpha", "事务优化定稿", "th-sqlite")
	assertHitIDs("更新后既有回复仍可命中", "proj-alpha", "盲评对抗", "th-sqlite")
	afterUpsert, err := st.GetForumThread(ctx, "th-sqlite")
	if err != nil || afterUpsert.ReplyCount != 2 {
		t.Fatalf("更新主题帖后应保留既有 reply_count=2: %+v err=%v", afterUpsert, err)
	}
}

func TestCollabConcurrentAppendStrictMonotonicSeq(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	if err := st.SaveRoom(ctx, core.Room{
		ID:      "room-race",
		SwarmID: "sw-race",
		Topic:   "高并发会议室",
	}); err != nil {
		t.Fatalf("创建并发会议室失败: %v", err)
	}
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "thread-race",
		ProjectID: "proj-race",
		Title:     "高并发论坛主题",
		Body:      "并发回复压测",
		Author:    "coordinator",
	}); err != nil {
		t.Fatalf("创建并发论坛帖失败: %v", err)
	}

	const (
		goroutines = 8
		perWorker  = 15
		wantTotal  = goroutines * perWorker
	)

	var (
		mu        sync.Mutex
		roomSeqs  = make([]uint64, 0, wantTotal)
		replySeqs = make([]uint64, 0, wantTotal)
		wg        sync.WaitGroup
	)

	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(2)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				msgs, head, err := st.ListRoomMessages(ctx, "room-race", 0, 10)
				if err != nil {
					t.Errorf("并发 ListRoomMessages 失败: %v", err)
					return
				}
				for i, m := range msgs {
					if m.Seq > head {
						t.Errorf("会议室快照不一致: seq=%d > head=%d", m.Seq, head)
					}
					if i > 0 && msgs[i-1].Seq >= m.Seq {
						t.Errorf("会议室消息非严格递增: prev=%d cur=%d", msgs[i-1].Seq, m.Seq)
					}
				}
			}
		}
	}()
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				replies, head, err := st.ListForumReplies(ctx, "thread-race", 0, 10)
				if err != nil {
					t.Errorf("并发 ListForumReplies 失败: %v", err)
					return
				}
				for i, r := range replies {
					if r.Seq > head {
						t.Errorf("论坛回复快照不一致: seq=%d > head=%d", r.Seq, head)
					}
					if i > 0 && replies[i-1].Seq >= r.Seq {
						t.Errorf("论坛回复非严格递增: prev=%d cur=%d", replies[i-1].Seq, r.Seq)
					}
				}
			}
		}
	}()

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			localRoom := make([]uint64, 0, perWorker)
			localReply := make([]uint64, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				rm, err := st.AppendRoomMessage(ctx, core.RoomMessage{
					RoomID: "room-race",
					Author: fmt.Sprintf("agent-%d", idx),
					Body:   fmt.Sprintf("并发房间发言 %d-%d", idx, i),
				})
				if err != nil {
					t.Errorf("并发 AppendRoomMessage 失败: %v", err)
					return
				}
				localRoom = append(localRoom, rm.Seq)

				fr, err := st.AppendForumReply(ctx, core.ForumReply{
					ThreadID: "thread-race",
					Author:   fmt.Sprintf("agent-%d", idx),
					Body:     fmt.Sprintf("并发论坛回复 %d-%d 关键令牌-%d", idx, i, idx),
				})
				if err != nil {
					t.Errorf("并发 AppendForumReply 失败: %v", err)
					return
				}
				localReply = append(localReply, fr.Seq)
			}
			mu.Lock()
			roomSeqs = append(roomSeqs, localRoom...)
			replySeqs = append(replySeqs, localReply...)
			mu.Unlock()
		}(g)
	}

	wg.Wait()
	close(stopReaders)
	readerWG.Wait()

	verifyContiguous := func(label string, seqs []uint64) {
		t.Helper()
		if len(seqs) != wantTotal {
			t.Fatalf("%s 分配数量不符: got=%d want=%d", label, len(seqs), wantTotal)
		}
		slices.Sort(seqs)
		for i, seq := range seqs {
			if seq != uint64(i+1) {
				t.Fatalf("%s 序号不连续或存在重复: idx=%d got=%d want=%d", label, i, seq, i+1)
			}
		}
	}
	verifyContiguous("RoomMessage", roomSeqs)
	verifyContiguous("ForumReply", replySeqs)

	room, err := st.GetRoom(ctx, "room-race")
	if err != nil || room.MessageCount != wantTotal {
		t.Fatalf("并发追加后 Room.MessageCount 异常: got=%d want=%d err=%v", room.MessageCount, wantTotal, err)
	}
	thread, err := st.GetForumThread(ctx, "thread-race")
	if err != nil || thread.ReplyCount != wantTotal {
		t.Fatalf("并发追加后 ForumThread.ReplyCount 异常: got=%d want=%d err=%v", thread.ReplyCount, wantTotal, err)
	}
	allMsgs, rHead, err := st.ListRoomMessages(ctx, "room-race", 0, 0)
	if err != nil || rHead != wantTotal || len(allMsgs) != wantTotal {
		t.Fatalf("全量读取并发房间消息异常: len=%d head=%d err=%v", len(allMsgs), rHead, err)
	}
	allReplies, fHead, err := st.ListForumReplies(ctx, "thread-race", 0, 0)
	if err != nil || fHead != wantTotal || len(allReplies) != wantTotal {
		t.Fatalf("全量读取并发论坛回复异常: len=%d head=%d err=%v", len(allReplies), fHead, err)
	}
	hits, err := st.SearchForumThreads(ctx, "proj-race", "关键令牌-7", 10)
	if err != nil || len(hits) != 1 || hits[0].ID != "thread-race" {
		t.Fatalf("并发回复后 FTS5 检索异常: hits=%+v err=%v", hits, err)
	}
}

func TestCollabMigrationUpgradeFromV2AndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	t0 := time.Date(2026, 12, 30, 7, 0, 0, 0, time.UTC)

	// 1. 构造仅应用到 vnext@2 的老库并写入 v1 + v2 历史数据
	v2Migrations := storageMigrations()[:2]
	projV2, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir, dbFilename),
		Migrations: v2Migrations,
	})
	if err != nil {
		t.Fatalf("创建历史 v2 数据库失败: %v", err)
	}
	if err := projV2.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		if _, err := tx.Exec(ctx,
			"INSERT INTO vnext_swarms (id, title, work_dir, owner_id, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
			"sw-v2", "v2 历史蜂群", "/repo", "local", "active", t0.UnixNano(), t0.UnixNano(),
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO vnext_messages (swarm_id, seq, sender_name, text, created_at) VALUES (?, ?, ?, ?, ?)",
			"sw-v2", 1, "coordinator", "v2 历史消息", t0.UnixNano(),
		); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			"INSERT INTO vnext_arbiter_records (id, swarm_id, target_agent, decision, reason, created_at) VALUES (?, ?, ?, ?, ?, ?)",
			"arb-v2", "sw-v2", "worker-1", "continue", "v2 历史裁决", t0.UnixNano(),
		)
		return err
	}); err != nil {
		t.Fatalf("写入历史 v2 数据失败: %v", err)
	}
	if err := projV2.Close(); err != nil {
		t.Fatalf("关闭历史 v2 库失败: %v", err)
	}

	// 2. 使用新版 OpenSQLiteStore 无损升级至 vnext@3，确认 v1/v2 数据完好且新协作表可用
	st, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("从 v2 升级打开 SQLiteStore 失败: %v", err)
	}
	sw, err := st.GetSwarm(ctx, "sw-v2")
	if err != nil || sw.Title != "v2 历史蜂群" {
		t.Fatalf("升级后历史 Swarm 损坏: sw=%+v err=%v", sw, err)
	}
	recs, err := st.ListArbiterRecords(ctx, "sw-v2")
	if err != nil || len(recs) != 1 || recs[0].ID != "arb-v2" {
		t.Fatalf("升级后历史 ArbiterRecord 损坏: recs=%+v err=%v", recs, err)
	}

	if err := st.SaveRoom(ctx, core.Room{
		ID:      "room-v3",
		SwarmID: "sw-v2",
		Topic:   "升级后新建会议室",
		Mode:    core.RoomModeOpen,
	}); err != nil {
		t.Fatalf("升级后 SaveRoom 失败: %v", err)
	}
	if _, err := st.AppendRoomMessage(ctx, core.RoomMessage{
		RoomID: "room-v3",
		Author: "coordinator",
		Body:   "升级后的首条房间发言",
	}); err != nil {
		t.Fatalf("升级后 AppendRoomMessage 失败: %v", err)
	}
	if err := st.SaveForumThread(ctx, core.ForumThread{
		ID:        "thread-v3",
		ProjectID: "proj-v3",
		Title:     "升级后论坛主题",
		Body:      "支持中英文全文检索",
		Author:    "human",
		Status:    core.ForumStatusPinned,
		Tags:      []string{"v3", "迁移"},
	}); err != nil {
		t.Fatalf("升级后 SaveForumThread 失败: %v", err)
	}
	if _, err := st.AppendForumReply(ctx, core.ForumReply{
		ThreadID: "thread-v3",
		Author:   "worker-1",
		Body:     "确认跨重启恢复正常",
	}); err != nil {
		t.Fatalf("升级后 AppendForumReply 失败: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("关闭升级后存储失败: %v", err)
	}

	// 3. 再次重启打开，验证 Room/Forum 及 FTS5 完整恢复
	reopened, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("重启重开 SQLiteStore 失败: %v", err)
	}
	defer func() {
		if cerr := reopened.Close(); cerr != nil {
			t.Errorf("关闭重开 SQLiteStore 失败: %v", cerr)
		}
	}()

	room, err := reopened.GetRoom(ctx, "room-v3")
	if err != nil || room.MessageCount != 1 {
		t.Fatalf("重启后 Room 恢复异常: room=%+v err=%v", room, err)
	}
	rmsgs, rHead, err := reopened.ListRoomMessages(ctx, "room-v3", 0, 10)
	if err != nil || rHead != 1 || len(rmsgs) != 1 || rmsgs[0].Body != "升级后的首条房间发言" {
		t.Fatalf("重启后 RoomMessage 恢复异常: msgs=%+v head=%d err=%v", rmsgs, rHead, err)
	}
	hits, err := reopened.SearchForumThreads(ctx, "proj-v3", "跨重启恢复", 10)
	if err != nil || len(hits) != 1 || hits[0].ID != "thread-v3" || hits[0].ReplyCount != 1 {
		t.Fatalf("重启后 Forum FTS5 检索恢复异常: hits=%+v err=%v", hits, err)
	}
	replies, fHead, err := reopened.ListForumReplies(ctx, "thread-v3", 0, 10)
	if err != nil || fHead != 1 || len(replies) != 1 {
		t.Fatalf("重启后 ForumReply 恢复异常: replies=%+v head=%d err=%v", replies, fHead, err)
	}
}
