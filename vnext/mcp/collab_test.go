package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestMCPRoomOpenListPostReadCloseAndMentions 验证异步会议室完整生命周期、Spill >4KB、
// 非否定 @mention 主板轻量指针、游标分页权威 head、关房拦截及 recall(room://) 只读召回。
func TestMCPRoomOpenListPostReadCloseAndMentions(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, testEnvOpts{})

	evCh, unsub := env.eng.Bus().Subscribe(env.swarmID)
	defer unsub()

	// 1. open(mode="open") 立即建房（<200ms）并广播 BusEventRoom。
	t0 := time.Now()
	openRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "room", json.RawMessage(`{
		"action": "open",
		"topic": "异步接口评审",
		"mode": "open"
	}`))
	if err != nil {
		t.Fatalf("room(open) 失败: %v", err)
	}
	if elapsed := time.Since(t0); elapsed > 200*time.Millisecond {
		t.Fatalf("open(mode=open) 应立即返回，实际耗时 %v", elapsed)
	}
	openRes := openRaw.(map[string]any)
	roomID := openRes["room_id"].(string)
	room := openRes["room"].(core.Room)
	if room.Mode != core.RoomModeOpen || room.Status != core.RoomStatusOpen || room.AuthorType != core.AuthorTypeAgent {
		t.Fatalf("新建会议室元数据不符合预期: %+v", room)
	}
	evOpen := expectBusEvent(t, evCh, core.BusEventRoom)
	if evOpen.Room == nil || evOpen.Room.ID != roomID {
		t.Fatalf("建房未广播预期 BusEventRoom: %+v", evOpen)
	}

	// 2. list 应返回新建会议室。
	listRaw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-a"), "room", json.RawMessage(`{"action":"list"}`))
	if err != nil {
		t.Fatalf("room(list) 失败: %v", err)
	}
	rooms := listRaw.(map[string]any)["rooms"].([]core.Room)
	if len(rooms) != 1 || rooms[0].ID != roomID {
		t.Fatalf("room(list) 应返回 1 个会议室，实际: %+v", rooms)
	}

	// 3. post 无 @mention 时不向主板发指针。
	post1Raw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-a"), "room", json.RawMessage(`{
		"action": "post",
		"room_id": "`+roomID+`",
		"text": "第一条讨论：采用纯异步消息指针方案"
	}`))
	if err != nil {
		t.Fatalf("room(post #1) 失败: %v", err)
	}
	post1 := post1Raw.(map[string]any)
	if post1["seq"].(uint64) != 1 || post1["spilled"].(bool) {
		t.Fatalf("post #1 返回不符合预期: %+v", post1)
	}
	msg1 := post1["message"].(core.RoomMessage)
	if msg1.Author != "worker-a" || msg1.AuthorType != core.AuthorTypeAgent {
		t.Fatalf("post #1 作者归因错误: %+v", msg1)
	}
	_ = expectBusEvent(t, evCh, core.BusEventRoom)

	boardBefore, _ := env.store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: env.swarmID})
	if len(boardBefore.Messages) != 0 {
		t.Fatalf("无 @mention 时不得向主板发指针，实际主板消息数=%d", len(boardBefore.Messages))
	}

	// 4. post 含否定语境 @worker-x 与有效 @worker-b：仅唤醒 @worker-b，主板写入 room://<id>#2。
	post2Raw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-a"), "room", json.RawMessage(`{
		"action": "post",
		"room_id": "`+roomID+`",
		"reply_to": 1,
		"refs": ["mem://m1"],
		"text": "请 @worker-b 复核边界，勿抄送 @worker-x"
	}`))
	if err != nil {
		t.Fatalf("room(post #2) 失败: %v", err)
	}
	post2 := post2Raw.(map[string]any)
	mentions2 := post2["mentions"].([]string)
	if !slices.Equal(mentions2, []string{"worker-b"}) {
		t.Fatalf("应仅提取非否定 @worker-b，实际: %v", mentions2)
	}
	msg2 := post2["message"].(core.RoomMessage)
	if msg2.ReplyToSeq != 1 {
		t.Fatalf("reply_to 未写入 ReplyToSeq: %+v", msg2)
	}

	boardAfter, _ := env.store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: env.swarmID})
	if len(boardAfter.Messages) != 1 {
		t.Fatalf("含 @worker-b 应向主板投递 1 条轻量指针，实际 %d", len(boardAfter.Messages))
	}
	ptr := boardAfter.Messages[0]
	wantURI := "room://" + roomID + "#2"
	if !slices.Equal(ptr.Mentions, []string{"worker-b"}) || !slices.Contains(ptr.Refs, wantURI) || !strings.Contains(ptr.Text, wantURI) {
		t.Fatalf("主板轻量指针格式不符: %+v (wantURI=%s)", ptr, wantURI)
	}

	// 5. 超 4KB 正文自动 Spill 为 artifact://，且 Spill 前提取的 @coordinator 仍生效。
	longText := "详细设计文档，请 @coordinator 查收：\n" + strings.Repeat("A", 5000) + "\n结尾标记-END"
	post3Args, _ := json.Marshal(map[string]any{
		"action":  "post",
		"room_id": roomID,
		"text":    longText,
	})
	post3Raw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-b"), "room", post3Args)
	if err != nil {
		t.Fatalf("room(post #3 超长正文) 失败: %v", err)
	}
	post3 := post3Raw.(map[string]any)
	if !post3["spilled"].(bool) {
		t.Fatal("超 4KB 会议室发言必须触发自动 Spill")
	}
	artURI := post3["artifact_uri"].(string)
	if !strings.HasPrefix(artURI, "artifact://") {
		t.Fatalf("Spill 产物 URI 非法: %q", artURI)
	}
	// 通过 recall 读回完整原文。
	recalledArtRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "recall", json.RawMessage(`{"uri":"`+artURI+`"}`))
	if err != nil {
		t.Fatalf("recall Spill 产物失败: %v", err)
	}
	if recalledArtRaw.(map[string]any)["content"].(string) != longText {
		t.Fatal("Spill 落盘内容与原文不一致")
	}

	// 6. read 游标分页必须返回权威 head=3 与 truncated=true。
	readRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "room", json.RawMessage(`{
		"action": "read",
		"room_id": "`+roomID+`",
		"since": 1,
		"limit": 1
	}`))
	if err != nil {
		t.Fatalf("room(read) 失败: %v", err)
	}
	readRes := readRaw.(map[string]any)
	gotMsgs := readRes["messages"].([]core.RoomMessage)
	if len(gotMsgs) != 1 || gotMsgs[0].Seq != 2 || readRes["head"].(uint64) != 3 || !readRes["truncated"].(bool) {
		t.Fatalf("room(read) 游标分页返回不符: %+v", readRes)
	}

	// 7. recall(uri="room://<id>") 与 recall(uri="room://<id>#2") 支持只读召回（含 arbiter）。
	recallRoomRaw, err := env.eng.InvokeTool(ctx, env.arbiterCall(), "recall", json.RawMessage(`{"uri":"room://`+roomID+`#2"}`))
	if err != nil {
		t.Fatalf("arbiter recall(room://#2) 失败: %v", err)
	}
	recallRoom := recallRoomRaw.(map[string]any)
	if recallRoom["kind"] != "room" || recallRoom["head"].(uint64) != 3 {
		t.Fatalf("recall(room://) 返回不符: %+v", recallRoom)
	}
	recalledMsgs := recallRoom["messages"].([]core.RoomMessage)
	if len(recalledMsgs) != 2 || recalledMsgs[0].Seq != 2 {
		t.Fatalf("recall(room://#2) 应从 seq=2 起读到 2 条消息，实际: %+v", recalledMsgs)
	}

	// 8. close 关房并广播 BusEventRoom；关房后禁止再发言。
	closeRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "room", json.RawMessage(`{
		"action": "close",
		"room_id": "`+roomID+`",
		"summary": "评审定稿"
	}`))
	if err != nil {
		t.Fatalf("room(close) 失败: %v", err)
	}
	closedRoom := closeRaw.(map[string]any)["room"].(core.Room)
	if closedRoom.Status != core.RoomStatusClosed || closedRoom.Summary != "评审定稿" || closedRoom.ClosedAt == nil {
		t.Fatalf("关房后状态不符: %+v", closedRoom)
	}
	if _, err := env.eng.InvokeTool(ctx, env.coordCall(), "room", json.RawMessage(`{
		"action": "post",
		"room_id": "`+roomID+`",
		"text": "关房后再发言应失败"
	}`)); err == nil {
		t.Fatal("已关闭会议室发言必须报错拒绝")
	}
}

// TestMCPRoomBlindAndDebateUnified 验证 room(open, mode="blind") 与直接调用 debate 100% 统一：
// 均 <1s 返回、自动创建并关联 mode="blind" 会议室，完结后各参评立场写入 RoomMessage 并更新 Summary/ResultURI + 广播 BusEventRoom。
func TestMCPRoomBlindAndDebateUnified(t *testing.T) {
	ctx := context.Background()
	runner := func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
		time.Sleep(25 * time.Millisecond)
		return mcp.DebateParticipantResult{
			Position: "立场[" + req.Participant.Name + "]: 推荐分层解耦方案",
			Harness:  req.Participant.Harness,
			Model:    req.Participant.Harness + "-pro",
		}, nil
	}
	env := newTestEnv(t, testEnvOpts{
		debateRoundTimeout: 2 * time.Second,
		debateRunner:       runner,
	})

	evCh, unsub := env.eng.Bus().Subscribe(env.swarmID)
	defer unsub()

	// 1. room(open, mode="blind") <1s 非阻塞返回。
	start := time.Now()
	openRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "room", json.RawMessage(`{
		"action": "open",
		"topic": "缓存淘汰策略盲评",
		"mode": "blind",
		"participants": ["claude", "codex"],
		"rounds": 1
	}`))
	if err != nil {
		t.Fatalf("room(open, mode=blind) 失败: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("blind room 必须在 <1s 内非阻塞返回，实际耗时 %v", elapsed)
	}
	openRes := openRaw.(map[string]any)
	roomID := openRes["room_id"].(string)
	debateID := openRes["debate_id"].(string)
	if roomID == "" || debateID == "" {
		t.Fatalf("blind room 必须返回 room_id 与 debate_id: %+v", openRes)
	}

	// 等待盲评完结并同步到 Room，同时自动关闭关联盲评会议室。
	deadline := time.Now().Add(3 * time.Second)
	var doneRoom core.Room
	for time.Now().Before(deadline) {
		r, gErr := env.store.GetRoom(ctx, roomID)
		if gErr == nil && r.ResultURI != "" && r.MessageCount == 2 && r.Status == core.RoomStatusClosed {
			doneRoom = r
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if doneRoom.ResultURI == "" || doneRoom.Summary == "" || doneRoom.MessageCount != 2 || doneRoom.Status != core.RoomStatusClosed || doneRoom.ClosedAt == nil {
		t.Fatalf("盲评完结后未自动关闭会议室并回填 Summary/ResultURI/ClosedAt: %+v", doneRoom)
	}
	msgs, head, err := env.store.ListRoomMessages(ctx, roomID, 0, 10)
	if err != nil || head != 2 || len(msgs) != 2 {
		t.Fatalf("盲评立场未全部追加为 RoomMessage: head=%d len=%d err=%v", head, len(msgs), err)
	}
	for _, m := range msgs {
		if m.Harness == "" || m.Model == "" || m.Round != 1 || m.ArtifactURI != doneRoom.ResultURI {
			t.Fatalf("盲评 RoomMessage 缺少 harness/model/round/artifact_uri: %+v", m)
		}
	}

	// 核验 BusEventRoom 已广播更新并关闭后的房间。
	sawDoneRoomEv := false
	for !sawDoneRoomEv {
		select {
		case ev := <-evCh:
			if ev.Kind == core.BusEventRoom && ev.Room != nil && ev.Room.ID == roomID &&
				ev.Room.ResultURI != "" && ev.Room.Status == core.RoomStatusClosed && ev.Room.ClosedAt != nil {
				sawDoneRoomEv = true
			}
		case <-time.After(1 * time.Second):
			t.Fatal("盲评完结后未收到含 Status=closed 与 ResultURI 的 BusEventRoom 事件")
		}
	}

	// 2. 直接调用 debate 工具同样自动创建并关联 mode="blind" 会议室，结束后自动关闭。
	debRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
		"topic": "直接辩论自动建房测试",
		"participants": ["claude", "codex"]
	}`))
	if err != nil {
		t.Fatalf("debate 失败: %v", err)
	}
	debRes := debRaw.(map[string]any)
	linkedRoomID, _ := debRes["room_id"].(string)
	linkedDebateID := debRes["debate_id"].(string)
	if linkedRoomID == "" {
		t.Fatalf("直接调用 debate 必须自动创建并返回 room_id: %+v", debRes)
	}
	deadline = time.Now().Add(3 * time.Second)
	var linkedRoom core.Room
	for time.Now().Before(deadline) {
		r, gErr := env.store.GetRoom(ctx, linkedRoomID)
		if gErr == nil && r.ResultURI != "" && r.MessageCount == 2 && r.Status == core.RoomStatusClosed {
			linkedRoom = r
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if linkedRoom.Mode != core.RoomModeBlind || linkedRoom.DebateID != linkedDebateID ||
		linkedRoom.MessageCount != 2 || linkedRoom.Status != core.RoomStatusClosed || linkedRoom.ClosedAt == nil {
		t.Fatalf("debate 自动关联的盲评会议室完结后应自动关闭: %+v", linkedRoom)
	}
}

// TestMCPBlindDebateAutoClosesRoomOnFailedAndTimedOut 验证盲评在 failed 与 timed_out 终态时同样自动关闭关联会议室并广播 BusEventRoom。
func TestMCPBlindDebateAutoClosesRoomOnFailedAndTimedOut(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name       string
		wantStatus core.DebateStatus
		timeout    time.Duration
		runner     mcp.DebateRunner
	}{
		{
			name:       "failed",
			wantStatus: core.DebateStatusFailed,
			timeout:    2 * time.Second,
			runner: func(_ context.Context, _ mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
				return mcp.DebateParticipantResult{}, errors.New("模拟参评失败")
			},
		},
		{
			name:       "timed_out",
			wantStatus: core.DebateStatusTimedOut,
			timeout:    80 * time.Millisecond,
			runner: func(rctx context.Context, _ mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
				<-rctx.Done()
				return mcp.DebateParticipantResult{}, rctx.Err()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(t, testEnvOpts{
				debateRoundTimeout: tc.timeout,
				debateRunner:       tc.runner,
			})
			evCh, unsub := env.eng.Bus().Subscribe(env.swarmID)
			defer unsub()

			debRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
				"topic": "盲评异常终态自动关房测试",
				"participants": ["claude", "codex"]
			}`))
			if err != nil {
				t.Fatalf("debate 失败: %v", err)
			}
			debRes := debRaw.(map[string]any)
			roomID := debRes["room_id"].(string)
			debateID := debRes["debate_id"].(string)

			deadline := time.Now().Add(3 * time.Second)
			var gotRoom core.Room
			var gotDebate core.Debate
			for time.Now().Before(deadline) {
				r, rErr := env.store.GetRoom(ctx, roomID)
				d, dErr := env.store.GetDebate(ctx, debateID)
				if rErr == nil && dErr == nil && d.Status == tc.wantStatus && r.Status == core.RoomStatusClosed {
					gotRoom = r
					gotDebate = d
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if gotDebate.Status != tc.wantStatus {
				t.Fatalf("期望辩论状态 %s，实际: %+v", tc.wantStatus, gotDebate)
			}
			if gotRoom.Status != core.RoomStatusClosed || gotRoom.ClosedAt == nil || strings.TrimSpace(gotRoom.Summary) == "" {
				t.Fatalf("辩论终态 %s 后关联会议室必须自动关闭并填充 ClosedAt/Summary: %+v", tc.wantStatus, gotRoom)
			}

			sawClosedEv := false
			for !sawClosedEv {
				select {
				case ev := <-evCh:
					if ev.Kind == core.BusEventRoom && ev.Room != nil && ev.Room.ID == roomID &&
						ev.Room.Status == core.RoomStatusClosed && ev.Room.ClosedAt != nil {
						sawClosedEv = true
					}
				case <-time.After(1 * time.Second):
					t.Fatalf("辩论终态 %s 后未收到 Status=closed 的 BusEventRoom 广播", tc.wantStatus)
				}
			}
		})
	}
}

// TestMCPForumPostSearchReplyStatusAndMentions 验证异步论坛发帖/全局空间/检索/Spill/异步回帖/置顶及 recall(forum://)。
func TestMCPForumPostSearchReplyStatusAndMentions(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, testEnvOpts{})

	evCh, unsub := env.eng.Bus().Subscribe("")
	defer unsub()

	// 1. 项目内发帖（含超 4KB 自动 Spill）。
	longBody := "ADR-01 异步会议室与论坛设计方案\n" + strings.Repeat("Z", 4500) + "\n尾注"
	postArgs, _ := json.Marshal(map[string]any{
		"action":   "post",
		"category": "adr",
		"title":    "异步协作 ADR",
		"text":     longBody,
		"tags":     []string{"架构", "异步"},
	})
	postRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", postArgs)
	if err != nil {
		t.Fatalf("forum(post) 失败: %v", err)
	}
	postRes := postRaw.(map[string]any)
	threadID := postRes["thread_id"].(string)
	if !postRes["spilled"].(bool) || !strings.HasPrefix(postRes["artifact_uri"].(string), "artifact://") {
		t.Fatalf("超 4KB 论坛发帖必须触发 Spill: %+v", postRes)
	}
	th := postRes["thread"].(core.ForumThread)
	wantProjectID := mcp.ProjectIDForWorkDir(env.workDir)
	if th.ProjectID != wantProjectID || th.Category != core.ForumCategoryADR || th.AuthorType != core.AuthorTypeAgent {
		t.Fatalf("论坛帖子元信息不符: %+v", th)
	}
	_ = expectBusEvent(t, evCh, core.BusEventForum)

	// 2. 全局跨项目发帖（project_id="global"）。
	globalRaw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-a"), "forum", json.RawMessage(`{
		"action": "post",
		"project_id": "global",
		"category": "pitfall",
		"title": "SQLite 锁冲突踩坑记录",
		"text": "跨项目共享踩坑经验：避免长事务持锁"
	}`))
	if err != nil {
		t.Fatalf("forum(post global) 失败: %v", err)
	}
	globalID := globalRaw.(map[string]any)["thread_id"].(string)

	// 3. list 当前项目应同时包含本项目帖与 global 帖；指定 global 仅含 global 帖。
	listCurRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{"action":"list"}`))
	if err != nil {
		t.Fatalf("forum(list) 失败: %v", err)
	}
	if len(listCurRaw.(map[string]any)["threads"].([]core.ForumThread)) != 2 {
		t.Fatalf("当前项目 list 应含本项目+global 共 2 帖，实际: %+v", listCurRaw)
	}
	listGlobalRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{"action":"list","project_id":"global"}`))
	if err != nil {
		t.Fatalf("forum(list global) 失败: %v", err)
	}
	globalThreads := listGlobalRaw.(map[string]any)["threads"].([]core.ForumThread)
	if len(globalThreads) != 1 || globalThreads[0].ID != globalID {
		t.Fatalf("global 过滤结果不符: %+v", globalThreads)
	}

	// 4. reply 异步回帖含 @worker-b：向活跃蜂群主板投递轻量指针 forum://<thread_id>#1。
	replyRaw, err := env.eng.InvokeTool(ctx, env.workerCall("worker-a"), "forum", json.RawMessage(`{
		"action": "reply",
		"thread_id": "`+threadID+`",
		"text": "补充基准压测数据，请 @worker-b 核对，不要抄送 @coordinator"
	}`))
	if err != nil {
		t.Fatalf("forum(reply) 失败: %v", err)
	}
	replyRes := replyRaw.(map[string]any)
	if replyRes["seq"].(uint64) != 1 || !slices.Equal(replyRes["mentions"].([]string), []string{"worker-b"}) {
		t.Fatalf("forum(reply) 返回不符: %+v", replyRes)
	}

	boardRes, _ := env.store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: env.swarmID})
	if len(boardRes.Messages) != 1 {
		t.Fatalf("论坛回帖含 @worker-b 应向主板投递 1 条轻量指针，实际 %d", len(boardRes.Messages))
	}
	wantPtr := "forum://" + threadID + "#1"
	if !slices.Equal(boardRes.Messages[0].Mentions, []string{"worker-b"}) || !slices.Contains(boardRes.Messages[0].Refs, wantPtr) {
		t.Fatalf("论坛主板指针格式不符: %+v", boardRes.Messages[0])
	}

	// 5. search 检索回复中的关键词。
	searchRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{
		"action": "search",
		"query": "压测数据"
	}`))
	if err != nil {
		t.Fatalf("forum(search) 失败: %v", err)
	}
	foundThreads := searchRaw.(map[string]any)["threads"].([]core.ForumThread)
	if len(foundThreads) != 1 || foundThreads[0].ID != threadID {
		t.Fatalf("forum(search) 未命中回帖关键词: %+v", foundThreads)
	}

	// 6. status 更新为 pinned 并验证置顶排序。
	statusRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{
		"action": "status",
		"thread_id": "`+globalID+`",
		"status": "pinned"
	}`))
	if err != nil {
		t.Fatalf("forum(status pinned) 失败: %v", err)
	}
	if statusRaw.(map[string]any)["thread"].(core.ForumThread).Status != core.ForumStatusPinned {
		t.Fatalf("帖子状态未更新为 pinned: %+v", statusRaw)
	}
	listPinnedRaw, _ := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{"action":"list"}`))
	pinnedOrder := listPinnedRaw.(map[string]any)["threads"].([]core.ForumThread)
	if len(pinnedOrder) != 2 || pinnedOrder[0].ID != globalID {
		t.Fatalf("pinned 帖子必须排在列表首位，实际: %+v", pinnedOrder)
	}

	// 7. read 与 recall(uri="forum://<thread_id>#1") 均可只读召回。
	readRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "forum", json.RawMessage(`{
		"action": "read",
		"thread_id": "`+threadID+`"
	}`))
	if err != nil {
		t.Fatalf("forum(read) 失败: %v", err)
	}
	if readRaw.(map[string]any)["head"].(uint64) != 1 {
		t.Fatalf("forum(read) head 应为 1: %+v", readRaw)
	}
	recallRaw, err := env.eng.InvokeTool(ctx, env.arbiterCall(), "recall", json.RawMessage(`{"uri":"`+wantPtr+`"}`))
	if err != nil {
		t.Fatalf("recall(forum://) 失败: %v", err)
	}
	recallRes := recallRaw.(map[string]any)
	if recallRes["kind"] != "forum" || recallRes["head"].(uint64) != 1 || len(recallRes["replies"].([]core.ForumReply)) != 1 {
		t.Fatalf("recall(forum://) 返回不符: %+v", recallRes)
	}
}

func TestNervStartIncludesForumHighlights(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, testEnvOpts{})

	// 1. 论坛为空时，nerv(start) 不应返回 forum_highlights（零额外 Token）
	startEmpty, err := env.eng.InvokeTool(ctx, mcp.CallContext{
		Role:    mcp.RolePreSwarm,
		WorkDir: env.workDir,
		Actor:   env.coordCall().Actor,
	}, "nerv", json.RawMessage(`{"action":"start","title":"空论坛测试"}`))
	if err != nil {
		t.Fatalf("空论坛 nerv(start) 失败: %v", err)
	}
	if _, has := startEmpty.(map[string]any)["forum_highlights"]; has {
		t.Fatalf("空论坛不应输出 forum_highlights: %+v", startEmpty)
	}

	// 2. 写入 1 条置顶、1 条活跃开放、1 条已解决（已解决应被过滤）
	pid := mcp.ProjectIDForWorkDir(env.workDir)
	now := time.Now().UTC()
	for _, th := range []core.ForumThread{
		{ID: "ft-pin", ProjectID: pid, Category: "adr", Title: "统一错误码规范", Author: "human", AuthorType: core.AuthorTypeHuman, Status: core.ForumStatusPinned, CreatedAt: now, UpdatedAt: now},
		{ID: "ft-open", ProjectID: pid, Category: "proposal", Title: "插件化检索提案", Author: "coordinator", AuthorType: core.AuthorTypeAgent, Status: core.ForumStatusOpen, ReplyCount: 2, CreatedAt: now, UpdatedAt: now},
		{ID: "ft-done", ProjectID: pid, Category: "pitfall", Title: "已关闭旧坑", Author: "worker", AuthorType: core.AuthorTypeAgent, Status: core.ForumStatusResolved, CreatedAt: now, UpdatedAt: now},
	} {
		if err := env.store.SaveForumThread(ctx, th); err != nil {
			t.Fatalf("SaveForumThread 失败: %v", err)
		}
	}

	startWith, err := env.eng.InvokeTool(ctx, mcp.CallContext{
		Role:    mcp.RolePreSwarm,
		WorkDir: env.workDir,
		Actor:   env.coordCall().Actor,
	}, "nerv", json.RawMessage(`{"action":"start","title":"带论坛线索测试"}`))
	if err != nil {
		t.Fatalf("带论坛线索 nerv(start) 失败: %v", err)
	}
	rawJSON, _ := json.Marshal(startWith)
	var decoded struct {
		ForumHighlights []struct {
			ID         string `json:"id"`
			Status     string `json:"status"`
			Title      string `json:"title"`
			AuthorType string `json:"author_type"`
			ReplyCount int    `json:"reply_count"`
		} `json:"forum_highlights"`
	}
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("解析 start 回包失败: %v", err)
	}
	if len(decoded.ForumHighlights) != 2 {
		t.Fatalf("期望 2 条未结论坛线索（过滤 resolved），实际 %d: %+v", len(decoded.ForumHighlights), decoded.ForumHighlights)
	}
	if decoded.ForumHighlights[0].ID != "ft-pin" || decoded.ForumHighlights[0].AuthorType != "human" {
		t.Fatalf("置顶人类帖子应排首位: %+v", decoded.ForumHighlights)
	}
}

func expectBusEvent(t *testing.T, ch <-chan core.BusEvent, wantKind core.BusEventKind) core.BusEvent {
	t.Helper()
	deadline := time.After(1 * time.Second)
	for {
		select {
		case ev := <-ch:
			if ev.Kind == wantKind {
				return ev
			}
		case <-deadline:
			t.Fatalf("等待总线事件 %s 超时", wantKind)
		}
	}
}
