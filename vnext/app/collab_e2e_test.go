package app_test

import (
	"bufio"
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type countingCancelRunner struct {
	*driverbridge.MockBridgeRunner
	cancelCalls atomic.Int64
}

func (r *countingCancelRunner) CancelTurn(ctx context.Context, handle core.SessionHandle, turnID string) error {
	r.cancelCalls.Add(1)
	return r.MockBridgeRunner.CancelTurn(ctx, handle, turnID)
}

// TestAppCollabBlindRoomHumanRESTAndNonBlockingDeliveryPumpE2E 端到端验证 Runtime 总装接线：
// 1. 人类通过 REST POST /v1/rooms(mode="blind") 异步触发盲评，<1s 返回，完结后自动将各参评立场写入 RoomMessage 并推送 SSE event: room；
// 2. 人类在会议室发言 & 论坛回帖中 @working 中的 Worker：100% 异步无阻塞、绝不调用 CancelTurn 打断运行中任务，
//    仅向主板投递轻量指针 room://<id>#<seq> / forum://<thread_id>#<seq>，待 Worker 自然回合结束后由 deliveryPump 合并送达下一轮；
// 3. 论坛 CJK FTS5（含 2 字短词）检索与重启 SQLite 持久化恢复。
func TestAppCollabBlindRoomHumanRESTAndNonBlockingDeliveryPumpE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	workDir := t.TempDir()

	turn1Started := make(chan struct{})
	releaseTurn1 := make(chan struct{})
	var (
		turnMu      sync.Mutex
		turnPrompts []string
		turn1Once   sync.Once
	)

	baseMock := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, Models: []string{"claude-sonnet-4"}},
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
		driverbridge.WithMockTurnHandler(func(tctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			turnMu.Lock()
			turnPrompts = append(turnPrompts, req.Prompt)
			idx := len(turnPrompts)
			turnMu.Unlock()

			emit(core.RunnerEvent{Kind: core.RunnerEventTurnStarted, TurnID: turnID})
			if idx == 1 {
				turn1Once.Do(func() { close(turn1Started) })
				select {
				case <-releaseTurn1:
				case <-tctx.Done():
					return tctx.Err()
				}
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "已完成当前回合"})
			emit(core.RunnerEvent{Kind: core.RunnerEventTurnDone, TurnID: turnID, Text: "已完成当前回合"})
			return nil
		}),
	)
	mockRunner := &countingCancelRunner{MockBridgeRunner: baseMock}

	debateRunner := func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
		time.Sleep(25 * time.Millisecond)
		return mcp.DebateParticipantResult{
			Position: "盲评意见[" + req.Participant.Name + "]: 建议采用异步无阻塞会议室指针",
			Harness:  req.Participant.Harness,
			Model:    req.Participant.Harness + "-model-v1",
		}, nil
	}

	rt, err := app.New(ctx, app.Config{
		DataDir:            dataDir,
		WorkDir:            workDir,
		ListenAddr:         "127.0.0.1:0",
		Runner:             mockRunner,
		DebateRunner:       debateRunner,
		DebateRoundTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}

	// 创建活跃蜂群。
	var createdSwarm api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "协作总装端到端验证",
		WorkDir: workDir,
	}, &createdSwarm)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := createdSwarm.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 订阅单群 SSE，验证实时收到 event: room 与 event: forum。
	sseCtx, sseCancel := context.WithCancel(ctx)
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID+"/events", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("连接单群 SSE 失败: %v", err)
	}
	seenSSE := make(chan string, 64)
	go func() {
		defer sseResp.Body.Close()
		br := bufio.NewReader(sseResp.Body)
		for {
			line, rErr := br.ReadString('\n')
			if rErr != nil {
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "event: ") {
				seenSSE <- strings.TrimPrefix(line, "event: ")
			}
		}
	}()

	// ---------- 场景 A：人类通过 REST 创建 mode="blind" 会议室 ----------
	start := time.Now()
	var blindCreated api.RoomResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/rooms", "", api.CreateRoomRequest{
		SwarmID:      swarmID,
		Topic:        "端到端异构盲评议题",
		Mode:         core.RoomModeBlind,
		Participants: []string{"claude", "codex"},
		Rounds:       1,
	}, &blindCreated)
	if code != http.StatusCreated {
		t.Fatalf("人类创建盲评会议室失败: %d %s", code, string(raw))
	}
	if time.Since(start) >= time.Second {
		t.Fatalf("人类创建盲评会议室必须在 <1s 内异步返回，实际耗时 %v", time.Since(start))
	}
	blindRoomID := blindCreated.Room.ID
	if blindCreated.Room.DebateID == "" || blindCreated.Room.AuthorType != core.AuthorTypeHuman {
		t.Fatalf("人类盲评会议室应关联 DebateID 且归因 human: %+v", blindCreated.Room)
	}

	// 等待异步盲评完结并将各参评立场写入 RoomMessage。
	var blindDetail api.RoomDetailResponse
	waitUntil(t, 3*time.Second, "等待盲评立场追加到会议室", func() bool {
		c, _, _ := doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/rooms/"+blindRoomID, "", nil, &blindDetail)
		return c == http.StatusOK && blindDetail.Head == 2 && blindDetail.Room.ResultURI != "" && blindDetail.Debate != nil && blindDetail.Debate.Status == core.DebateStatusDone
	})
	for _, m := range blindDetail.Messages {
		if m.Harness == "" || m.Model == "" || m.Round != 1 || m.ArtifactURI != blindDetail.Room.ResultURI {
			t.Fatalf("盲评 RoomMessage 缺少元数据: %+v", m)
		}
	}

	// GET /v1/swarms/{id} 应附带该会议室。
	var swarmDetail api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &swarmDetail)
	if code != http.StatusOK || len(swarmDetail.Rooms) != 1 || swarmDetail.Rooms[0].ID != blindRoomID {
		t.Fatalf("GET /v1/swarms/{id} 未附带 rooms: %d %+v %s", code, swarmDetail.Rooms, string(raw))
	}

	// ---------- 场景 B：Worker 处于 working 忙碌态，人类在会议室发言 & 论坛回帖 @worker 绝不阻塞打断 ----------
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "coder-a",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "持续编码任务",
	})
	if isErr {
		t.Fatalf("spawn coder-a 失败: %s", errMsg)
	}

	select {
	case <-turn1Started:
	case <-time.After(2 * time.Second):
		t.Fatal("等待 coder-a 进入 Turn 1 working 状态超时")
	}

	// 人类在会议室异步发言并 @coder-a。
	var openRoomResp api.RoomResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/rooms", "", api.CreateRoomRequest{
		SwarmID: swarmID,
		Topic:   "人类异步协同讨论室",
		Mode:    core.RoomModeOpen,
	}, &openRoomResp)
	if code != http.StatusCreated {
		t.Fatalf("创建开放会议室失败: %d %s", code, string(raw))
	}
	openRoomID := openRoomResp.Room.ID

	var roomPostResp api.PostRoomMessageResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/rooms/"+openRoomID+"/messages", "", api.PostRoomMessageRequest{
		Text: "@coder-a 下个回合顺手核对下异步会议室分页边界",
	}, &roomPostResp)
	if code != http.StatusCreated || roomPostResp.Head != 1 {
		t.Fatalf("人类会议室发言失败: %d %s", code, string(raw))
	}

	// 人类发论坛帖子（含中文关键词用于 CJK FTS5 与 2 字短词检索）并回帖 @coder-a。
	var threadResp api.ForumThreadResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/forum/threads", "", api.CreateForumThreadRequest{
		SwarmID:  swarmID,
		Category: core.ForumCategoryADR,
		Title:    "熔断器分片隔离设计",
		Body:     "采用独立分片状态机避免级联雪崩",
		Tags:     []string{"熔断器", "分片"},
	}, &threadResp)
	if code != http.StatusCreated {
		t.Fatalf("人类发论坛帖失败: %d %s", code, string(raw))
	}
	threadID := threadResp.Thread.ID

	var replyResp api.PostForumReplyResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/forum/threads/"+threadID+"/replies", "", api.PostForumReplyRequest{
		Text: "@coder-a 顺手把熔断器压测脚本也补齐",
	}, &replyResp)
	if code != http.StatusCreated || replyResp.Head != 1 {
		t.Fatalf("人类论坛回帖失败: %d %s", code, string(raw))
	}

	// 验证工作期间绝不中途 SendTurn 或 CancelTurn 打断 coder-a（仍仅有 Turn 1）。
	time.Sleep(80 * time.Millisecond)
	turnMu.Lock()
	turnsWhileWorking := len(turnPrompts)
	turnMu.Unlock()
	if turnsWhileWorking != 1 || mockRunner.cancelCalls.Load() != 0 {
		t.Fatalf("Worker 忙碌期间不得被打断或强行注入 SendTurn: turns=%d cancel=%d", turnsWhileWorking, mockRunner.cancelCalls.Load())
	}

	// 放行 Turn 1 自然结束，deliveryPump 应自动合并推送含 room:// 与 forum:// 指针的下一轮帧！
	close(releaseTurn1)

	wantRoomPtr := "room://" + openRoomID + "#1"
	wantForumPtr := "forum://" + threadID + "#1"
	waitUntil(t, 3*time.Second, "等待 deliveryPump 在自然回合结束后投递合并指针帧", func() bool {
		turnMu.Lock()
		defer turnMu.Unlock()
		for i := 1; i < len(turnPrompts); i++ {
			if strings.Contains(turnPrompts[i], wantRoomPtr) && strings.Contains(turnPrompts[i], wantForumPtr) {
				return true
			}
		}
		return false
	})
	if mockRunner.cancelCalls.Load() != 0 {
		t.Fatalf("全程不得调用 CancelTurn，实际 %d", mockRunner.cancelCalls.Load())
	}

	// 核验 SSE 同时收到了 room 与 forum 事件。
	var gotRoomSSE, gotForumSSE bool
	deadline := time.After(2 * time.Second)
	for !(gotRoomSSE && gotForumSSE) {
		select {
		case evName := <-seenSSE:
			if evName == "room" {
				gotRoomSSE = true
			}
			if evName == "forum" {
				gotForumSSE = true
			}
		case <-deadline:
			t.Fatalf("单群 SSE 未收齐 room(%v) 与 forum(%v) 事件", gotRoomSSE, gotForumSSE)
		}
	}
	sseCancel()

	// ---------- 场景 C：CJK FTS5（长词与 2 字短词）检索 + 重启持久化恢复 ----------
	for _, kw := range []string{"熔断器", "分片"} {
		var searchRes api.ListForumThreadsResponse
		code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/forum/threads?q="+url.QueryEscape(kw), "", nil, &searchRes)
		if code != http.StatusOK || len(searchRes.Threads) != 1 || searchRes.Threads[0].ID != threadID {
			t.Fatalf("论坛中文检索 %q 失败: code=%d res=%+v raw=%s", kw, code, searchRes, string(raw))
		}
	}

	if err := rt.Close(ctx); err != nil {
		t.Fatalf("关闭 Runtime 失败: %v", err)
	}

	// 同数据目录重启 Runtime，验证 SQLite vnext@3 持久化数据完好无损。
	rt2, err := app.New(ctx, app.Config{
		DataDir:    dataDir,
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     baseMock,
	})
	if err != nil {
		t.Fatalf("重启 Runtime 失败: %v", err)
	}
	defer rt2.Close(ctx)

	var restoredRoom api.RoomDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/rooms/"+blindRoomID, "", nil, &restoredRoom)
	if code != http.StatusOK || restoredRoom.Head != 2 || restoredRoom.Room.ResultURI == "" {
		t.Fatalf("重启后盲评会议室恢复异常: %d %+v %s", code, restoredRoom, string(raw))
	}

	var restoredThread api.ForumThreadDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt2.BaseURL()+"/v1/forum/threads/"+threadID, "", nil, &restoredThread)
	if code != http.StatusOK || restoredThread.Head != 1 || len(restoredThread.Replies) != 1 {
		t.Fatalf("重启后论坛帖子恢复异常: %d %+v %s", code, restoredThread, string(raw))
	}
}
