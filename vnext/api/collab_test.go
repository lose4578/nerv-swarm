package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestAPIRoomsCRUDHumanAsyncPostSpillMentionsAndSwarmDetail 验证会议室全部 5 个 REST 端点、
// GET /v1/swarms/{id} 携带 rooms、人类默认归因、>4KB 自动 Spill、@mention 轻量异步指针与关房冲突拦截。
func TestAPIRoomsCRUDHumanAsyncPostSpillMentionsAndSwarmDetail(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	swarmID := "swarm-collab-1"
	_ = store.SaveSwarm(ctx, core.SwarmInfo{
		ID:      swarmID,
		Title:   "异步会议室测试蜂群",
		WorkDir: "/repo/collab",
		OwnerID: "local",
		Status:  core.SwarmStatusActive,
	})

	var blindMu sync.Mutex
	var blindReq StartBlindRoomRequest
	blindCalled := false
	srv, err := NewServer(Deps{
		Store:            store,
		Bus:              bus,
		DefaultProjectID: "project.collab",
		CORSAllowOrigin:  "*",
		StartBlindRoom: func(c context.Context, req StartBlindRoomRequest) (core.Room, error) {
			blindMu.Lock()
			blindCalled = true
			blindReq = req
			blindMu.Unlock()
			now := time.Now().UTC()
			deb := core.Debate{
				ID:      "deb-blind-1",
				SwarmID: req.SwarmID,
				OwnerID: req.OwnerID,
				Topic:   req.Topic,
				Blind:   true,
				Rounds:  1,
				Status:  core.DebateStatusRunning,
			}
			_ = store.SaveDebate(c, deb)
			room := core.Room{
				ID:         "room-blind-1",
				SwarmID:    req.SwarmID,
				OwnerID:    req.OwnerID,
				Topic:      req.Topic,
				Mode:       core.RoomModeBlind,
				Status:     core.RoomStatusOpen,
				CreatedBy:  req.CreatedBy,
				AuthorType: req.AuthorType,
				DebateID:   deb.ID,
				CreatedAt:  now,
				UpdatedAt:  now,
			}
			_ = store.SaveRoom(c, room)
			bus.Publish(core.BusEvent{Kind: core.BusEventRoom, SwarmID: req.SwarmID, Room: &room, PublishedAt: now})
			return room, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. POST /v1/rooms 创建 open 会议室（默认 author="human", author_type="human"）。
	resp, err := http.Post(ts.URL+"/v1/rooms", "application/json", strings.NewReader(`{
		"swarm_id": "`+swarmID+`",
		"topic": "人机架构探讨",
		"mode": "open"
	}`))
	if err != nil {
		t.Fatalf("POST /v1/rooms 失败: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("创建 open 会议室期望 201，实际 %d", resp.StatusCode)
	}
	var createdOpen RoomResponse
	if err := json.NewDecoder(resp.Body).Decode(&createdOpen); err != nil {
		t.Fatalf("解析 RoomResponse 失败: %v", err)
	}
	_ = resp.Body.Close()
	openRoomID := createdOpen.Room.ID
	if createdOpen.Room.CreatedBy != "human" || createdOpen.Room.AuthorType != core.AuthorTypeHuman || createdOpen.Room.Mode != core.RoomModeOpen {
		t.Fatalf("默认人类建房元数据不符: %+v", createdOpen.Room)
	}

	// 2. POST /v1/rooms 创建 blind 会议室触发 StartBlindRoom 回调。
	respBlind, err := http.Post(ts.URL+"/v1/rooms", "application/json", strings.NewReader(`{
		"swarm_id": "`+swarmID+`",
		"topic": "数据库选型盲评",
		"mode": "blind",
		"participants": ["claude", "codex"],
		"rounds": 2
	}`))
	if err != nil {
		t.Fatalf("POST /v1/rooms(blind) 失败: %v", err)
	}
	if respBlind.StatusCode != http.StatusCreated {
		t.Fatalf("创建 blind 会议室期望 201，实际 %d", respBlind.StatusCode)
	}
	var createdBlind RoomResponse
	_ = json.NewDecoder(respBlind.Body).Decode(&createdBlind)
	_ = respBlind.Body.Close()
	blindMu.Lock()
	if !blindCalled || blindReq.Rounds != 2 || !slices.Equal(blindReq.Participants, []string{"claude", "codex"}) {
		t.Fatalf("StartBlindRoom 回调参数不符: called=%v req=%+v", blindCalled, blindReq)
	}
	blindMu.Unlock()
	if createdBlind.Room.DebateID != "deb-blind-1" {
		t.Fatalf("盲评会议室应关联 debate_id: %+v", createdBlind.Room)
	}

	// 3. GET /v1/rooms?swarm_id= 与 GET /v1/swarms/{id} 均包含 2 个会议室。
	respList, err := http.Get(ts.URL + "/v1/rooms?swarm_id=" + swarmID)
	if err != nil {
		t.Fatalf("GET /v1/rooms 失败: %v", err)
	}
	var listRes ListRoomsResponse
	_ = json.NewDecoder(respList.Body).Decode(&listRes)
	_ = respList.Body.Close()
	if len(listRes.Rooms) != 2 {
		t.Fatalf("GET /v1/rooms 期望 2 条，实际 %d", len(listRes.Rooms))
	}

	respSwarm, err := http.Get(ts.URL + "/v1/swarms/" + swarmID)
	if err != nil {
		t.Fatalf("GET /v1/swarms/{id} 失败: %v", err)
	}
	var swarmDetail SwarmDetailResponse
	_ = json.NewDecoder(respSwarm.Body).Decode(&swarmDetail)
	_ = respSwarm.Body.Close()
	if len(swarmDetail.Rooms) != 2 {
		t.Fatalf("GET /v1/swarms/{id} 必须附带 rooms（期望 2，实际 %d）", len(swarmDetail.Rooms))
	}

	// 4. POST /v1/rooms/{id}/messages 人类异步发言（含 @worker-a 轻提醒，排除否定语境 @worker-x，且 >4KB Spill）。
	longHumanText := "请 @worker-a 优先核查此长日志（不要抄送 @worker-x）：\n" + strings.Repeat("H", 4600)
	msgBody, _ := json.Marshal(PostRoomMessageRequest{
		Text:       longHumanText,
		ReplyToSeq: 0,
		Refs:       []string{"msg://1"},
	})
	respMsg, err := http.Post(ts.URL+"/v1/rooms/"+openRoomID+"/messages", "application/json", bytes.NewReader(msgBody))
	if err != nil {
		t.Fatalf("POST /v1/rooms/{id}/messages 失败: %v", err)
	}
	if respMsg.StatusCode != http.StatusCreated {
		t.Fatalf("人类会议室发言期望 201，实际 %d", respMsg.StatusCode)
	}
	var postMsgRes PostRoomMessageResponse
	_ = json.NewDecoder(respMsg.Body).Decode(&postMsgRes)
	_ = respMsg.Body.Close()
	if postMsgRes.Head != 1 || postMsgRes.Message.Author != "human" || postMsgRes.Message.AuthorType != core.AuthorTypeHuman {
		t.Fatalf("人类发言返回元信息不符: %+v", postMsgRes)
	}
	if !strings.HasPrefix(postMsgRes.Message.ArtifactURI, "artifact://") {
		t.Fatalf("超 4KB 人类发言必须自动 Spill: %+v", postMsgRes.Message)
	}
	if !slices.Equal(postMsgRes.Message.Mentions, []string{"worker-a"}) {
		t.Fatalf("人类发言应仅提取 @worker-a，实际: %v", postMsgRes.Message.Mentions)
	}

	// 验证主板收到轻量指针 room://<id>#1。
	boardRes, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: swarmID})
	if len(boardRes.Messages) != 1 {
		t.Fatalf("含 @worker-a 必须向主板投递 1 条轻量指针，实际 %d", len(boardRes.Messages))
	}
	wantPtr := "room://" + openRoomID + "#1"
	if !slices.Equal(boardRes.Messages[0].Mentions, []string{"worker-a"}) || !slices.Contains(boardRes.Messages[0].Refs, wantPtr) {
		t.Fatalf("主板轻量指针内容不符: %+v", boardRes.Messages[0])
	}

	// 5. GET /v1/rooms/{id}?since=&limit= 校验消息列表与 blind 房附带 debate。
	respDetail, _ := http.Get(ts.URL + "/v1/rooms/" + openRoomID + "?since=0&limit=10")
	var openDetail RoomDetailResponse
	_ = json.NewDecoder(respDetail.Body).Decode(&openDetail)
	_ = respDetail.Body.Close()
	if openDetail.Head != 1 || len(openDetail.Messages) != 1 || openDetail.Debate != nil {
		t.Fatalf("open 会议室详情不符: %+v", openDetail)
	}

	respBlindDetail, _ := http.Get(ts.URL + "/v1/rooms/" + createdBlind.Room.ID)
	var blindDetail RoomDetailResponse
	_ = json.NewDecoder(respBlindDetail.Body).Decode(&blindDetail)
	_ = respBlindDetail.Body.Close()
	if blindDetail.Debate == nil || blindDetail.Debate.ID != "deb-blind-1" {
		t.Fatalf("blind 会议室详情必须附带关联 debate: %+v", blindDetail)
	}

	// 6. POST /v1/rooms/{id}/close 关房，再发言返回 409 Conflict。
	respClose, err := http.Post(ts.URL+"/v1/rooms/"+openRoomID+"/close", "application/json", strings.NewReader(`{"summary":"会议结束"}`))
	if err != nil {
		t.Fatalf("POST /v1/rooms/{id}/close 失败: %v", err)
	}
	if respClose.StatusCode != http.StatusOK {
		t.Fatalf("关房期望 200，实际 %d", respClose.StatusCode)
	}
	var closedRes RoomResponse
	_ = json.NewDecoder(respClose.Body).Decode(&closedRes)
	_ = respClose.Body.Close()
	if closedRes.Room.Status != core.RoomStatusClosed || closedRes.Room.Summary != "会议结束" {
		t.Fatalf("关房结果不符: %+v", closedRes.Room)
	}

	respConflict, _ := http.Post(ts.URL+"/v1/rooms/"+openRoomID+"/messages", "application/json", strings.NewReader(`{"text":"关房后再发"}`))
	_ = respConflict.Body.Close()
	if respConflict.StatusCode != http.StatusConflict {
		t.Fatalf("向已关闭会议室发言期望 409，实际 %d", respConflict.StatusCode)
	}
}

// TestAPIForumCRUDHumanAsyncPostReplySearchPinAndMentions 验证论坛全部 5 个 REST 端点、
// DefaultProjectID 回退、检索、>4KB Spill、回帖 @mention 异步指针与 PATCH 置顶/结帖。
func TestAPIForumCRUDHumanAsyncPostReplySearchPinAndMentions(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	swarmID := "swarm-forum-1"
	_ = store.SaveSwarm(ctx, core.SwarmInfo{
		ID:      swarmID,
		WorkDir: "/repo/forum",
		OwnerID: "local",
		Status:  core.SwarmStatusActive,
	})

	srv, err := NewServer(Deps{
		Store:            store,
		Bus:              bus,
		DefaultProjectID: "project.default-demo",
		CORSAllowOrigin:  "*",
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 校验 CORS 预检放行 PATCH。
	optReq, _ := http.NewRequest(http.MethodOptions, ts.URL+"/v1/forum/threads/t1", nil)
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("CORS OPTIONS 失败: %v", err)
	}
	_ = optResp.Body.Close()
	if !strings.Contains(optResp.Header.Get("Access-Control-Allow-Methods"), "PATCH") {
		t.Fatalf("CORS Allow-Methods 必须包含 PATCH，实际: %q", optResp.Header.Get("Access-Control-Allow-Methods"))
	}

	// 1. POST /v1/forum/threads 人类异步发新帖（省略 project_id 回退 DefaultProjectID，超 4KB 自动 Spill）。
	longBody := "探讨异步事件总线演进方向\n" + strings.Repeat("F", 4500)
	createPayload, _ := json.Marshal(CreateForumThreadRequest{
		SwarmID:  swarmID,
		Category: core.ForumCategoryProposal,
		Title:    "事件总线零阻塞演进提案",
		Body:     longBody,
		Tags:     []string{"bus", "异步"},
	})
	respCreate, err := http.Post(ts.URL+"/v1/forum/threads", "application/json", bytes.NewReader(createPayload))
	if err != nil {
		t.Fatalf("POST /v1/forum/threads 失败: %v", err)
	}
	if respCreate.StatusCode != http.StatusCreated {
		t.Fatalf("发新帖期望 201，实际 %d", respCreate.StatusCode)
	}
	var created ForumThreadResponse
	_ = json.NewDecoder(respCreate.Body).Decode(&created)
	_ = respCreate.Body.Close()
	threadID := created.Thread.ID
	if created.Thread.ProjectID != "project.default-demo" || created.Thread.Author != "human" || created.Thread.AuthorType != core.AuthorTypeHuman {
		t.Fatalf("新建论坛帖子元信息不符: %+v", created.Thread)
	}
	if !strings.HasPrefix(created.Thread.ArtifactURI, "artifact://") {
		t.Fatalf("超 4KB 论坛帖子正文必须自动 Spill: %+v", created.Thread)
	}

	// 再发一条全局帖子（无 SwarmID）。
	respGlobal, _ := http.Post(ts.URL+"/v1/forum/threads", "application/json", strings.NewReader(`{
		"project_id": "global",
		"category": "pitfall",
		"title": "全局避坑指南",
		"body": "切勿在协议读路径使用 bufio.Scanner"
	}`))
	var createdGlobal ForumThreadResponse
	_ = json.NewDecoder(respGlobal.Body).Decode(&createdGlobal)
	_ = respGlobal.Body.Close()

	// 2. POST /v1/forum/threads/{id}/replies 人类异步回帖，含 @coordinator 触发主板轻量指针。
	respReply, err := http.Post(ts.URL+"/v1/forum/threads/"+threadID+"/replies", "application/json", strings.NewReader(`{
		"text": "请 @coordinator 顺手评估并发上限，不要抄送 @worker-z"
	}`))
	if err != nil {
		t.Fatalf("POST /v1/forum/threads/{id}/replies 失败: %v", err)
	}
	if respReply.StatusCode != http.StatusCreated {
		t.Fatalf("人类回帖期望 201，实际 %d", respReply.StatusCode)
	}
	var replyRes PostForumReplyResponse
	_ = json.NewDecoder(respReply.Body).Decode(&replyRes)
	_ = respReply.Body.Close()
	if replyRes.Head != 1 || replyRes.Reply.Author != "human" || !slices.Equal(replyRes.Reply.Mentions, []string{"coordinator"}) {
		t.Fatalf("论坛回帖返回不符: %+v", replyRes)
	}
	boardRes, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: swarmID})
	wantPtr := "forum://" + threadID + "#1"
	if len(boardRes.Messages) != 1 || !slices.Contains(boardRes.Messages[0].Refs, wantPtr) || !slices.Equal(boardRes.Messages[0].Mentions, []string{"coordinator"}) {
		t.Fatalf("论坛回帖 @mention 主板轻量指针不符: %+v", boardRes.Messages)
	}

	// 3. GET /v1/forum/threads/{id}?since=&limit=
	respDetail, _ := http.Get(ts.URL + "/v1/forum/threads/" + threadID + "?since=0&limit=10")
	var detail ForumThreadDetailResponse
	_ = json.NewDecoder(respDetail.Body).Decode(&detail)
	_ = respDetail.Body.Close()
	if detail.Head != 1 || len(detail.Replies) != 1 || detail.Thread.ReplyCount != 1 {
		t.Fatalf("帖子详情不符: %+v", detail)
	}

	// 4. PATCH /v1/forum/threads/{id} 置顶全局帖，验证列表排序与检索。
	patchReq, _ := http.NewRequest(http.MethodPatch, ts.URL+"/v1/forum/threads/"+createdGlobal.Thread.ID, strings.NewReader(`{"status":"pinned"}`))
	patchReq.Header.Set("Content-Type", "application/json")
	patchResp, err := http.DefaultClient.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH /v1/forum/threads/{id} 失败: %v", err)
	}
	if patchResp.StatusCode != http.StatusOK {
		t.Fatalf("PATCH 期望 200，实际 %d", patchResp.StatusCode)
	}
	var patched ForumThreadResponse
	_ = json.NewDecoder(patchResp.Body).Decode(&patched)
	_ = patchResp.Body.Close()
	if patched.Thread.Status != core.ForumStatusPinned {
		t.Fatalf("PATCH 状态未生效: %+v", patched.Thread)
	}

	respList, _ := http.Get(ts.URL + "/v1/forum/threads")
	var listRes ListForumThreadsResponse
	_ = json.NewDecoder(respList.Body).Decode(&listRes)
	_ = respList.Body.Close()
	if listRes.ProjectID != "project.default-demo" || len(listRes.Threads) != 2 || listRes.Threads[0].ID != createdGlobal.Thread.ID {
		t.Fatalf("论坛列表排序或默认 project_id 不符: %+v", listRes)
	}

	// 检索 q=并发上限（匹配回帖内容）+ category=proposal。
	respSearch, _ := http.Get(ts.URL + "/v1/forum/threads?q=%E5%B9%B6%E5%8F%91%E4%B8%8A%E9%99%90&category=proposal")
	var searchRes ListForumThreadsResponse
	_ = json.NewDecoder(respSearch.Body).Decode(&searchRes)
	_ = respSearch.Body.Close()
	if len(searchRes.Threads) != 1 || searchRes.Threads[0].ID != threadID {
		t.Fatalf("论坛检索结果不符: %+v", searchRes)
	}
}

// TestAPISSERoomAndForumEventsAndSnapshot 验证全局 /v1/events 与单群 /v1/swarms/{id}/events 均实时推送
// event: room 与 event: forum，以及单群重连 snapshot 帧附带 rooms。
func TestAPISSERoomAndForumEventsAndSnapshot(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	swarmID := "swarm-sse-collab"
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: swarmID, WorkDir: "/repo/sse", Status: core.SwarmStatusActive})
	_ = store.SaveRoom(ctx, core.Room{
		ID:      "room-snap-1",
		SwarmID: swarmID,
		Topic:   "快照内初始会议室",
		Mode:    core.RoomModeOpen,
		Status:  core.RoomStatusOpen,
	})

	srv, err := NewServer(Deps{
		Store:            store,
		Bus:              bus,
		DefaultProjectID: "project.sse",
		SSEHeartbeat:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 同时建立全局 /v1/events 与单群 /v1/swarms/{id}/events（带 Last-Event-ID: 0 触发 snapshot）。
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()

	globalReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/v1/events", nil)
	globalResp, err := http.DefaultClient.Do(globalReq)
	if err != nil {
		t.Fatalf("连接全局 SSE 失败: %v", err)
	}
	defer globalResp.Body.Close()

	swarmReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
	swarmReq.Header.Set("Last-Event-ID", "0")
	swarmResp, err := http.DefaultClient.Do(swarmReq)
	if err != nil {
		t.Fatalf("连接单群 SSE 失败: %v", err)
	}
	defer swarmResp.Body.Close()

	waitForStreams(t, srv, 2, 2*time.Second)

	// 先核验单群 SSE 首帧为 snapshot 且附带 rooms。
	swarmReader := bufio.NewReader(swarmResp.Body)
	snapFrame, err := readSSEFrame(swarmReader)
	if err != nil {
		t.Fatalf("读取 snapshot 帧失败: %v", err)
	}
	if snapFrame.Event != "snapshot" {
		t.Fatalf("首帧应为 snapshot，实际: %+v", snapFrame)
	}
	var snap SSESnapshotPayload
	if err := json.Unmarshal([]byte(snapFrame.Data), &snap); err != nil {
		t.Fatalf("解析 snapshot 失败: %v", err)
	}
	if len(snap.Rooms) != 1 || snap.Rooms[0].ID != "room-snap-1" {
		t.Fatalf("snapshot 帧必须附带 rooms，实际: %+v", snap)
	}

	// 触发 1 条同群 room 事件、1 条其他群 room 事件（单群流应过滤）、1 条全局 forum 事件（SwarmID=""，双流均应收到）。
	bus.Publish(core.BusEvent{
		Kind:    core.BusEventRoom,
		SwarmID: "other-swarm",
		Room:    &core.Room{ID: "room-other", SwarmID: "other-swarm", Topic: "他群隔离"},
	})
	respRoom, _ := http.Post(ts.URL+"/v1/rooms", "application/json", strings.NewReader(`{
		"swarm_id": "`+swarmID+`",
		"topic": "实时推流会议室"
	}`))
	_ = respRoom.Body.Close()

	respForum, _ := http.Post(ts.URL+"/v1/forum/threads", "application/json", strings.NewReader(`{
		"project_id": "global",
		"title": "全局实时广播帖",
		"body": "验证全局与单群 SSE 均实时推送 event: forum"
	}`))
	_ = respForum.Body.Close()

	// 单群流应按序收到本群 room + 全局 forum（绝无他群 room-other）。
	sf1, err := readSSEFrame(swarmReader)
	if err != nil || sf1.Event != "room" || !strings.Contains(sf1.Data, "实时推流会议室") {
		t.Fatalf("单群 SSE 第 1 条增量事件应为本群 room，实际: %+v err=%v", sf1, err)
	}
	sf2, err := readSSEFrame(swarmReader)
	if err != nil || sf2.Event != "forum" || !strings.Contains(sf2.Data, "全局实时广播帖") {
		t.Fatalf("单群 SSE 第 2 条增量事件应为全局 forum，实际: %+v err=%v", sf2, err)
	}

	// 全局流应收到全部 3 条事件（含 room 与 forum）。
	globalReader := bufio.NewReader(globalResp.Body)
	seenRoom := false
	seenForum := false
	for i := 0; i < 3; i++ {
		gf, gErr := readSSEFrame(globalReader)
		if gErr != nil {
			t.Fatalf("读取全局 SSE 第 %d 帧失败: %v", i+1, gErr)
		}
		if gf.Event == "room" && strings.Contains(gf.Data, "实时推流会议室") {
			seenRoom = true
		}
		if gf.Event == "forum" && strings.Contains(gf.Data, "全局实时广播帖") {
			seenForum = true
		}
	}
	if !seenRoom || !seenForum {
		t.Fatalf("全局 SSE 必须同时收到 room(%v) 与 forum(%v) 事件", seenRoom, seenForum)
	}

	sseCancel()
	waitForStreams(t, srv, 0, 2*time.Second)
}
