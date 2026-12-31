package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestSSESwarmEventOnGlobalAndSwarmEndpoints 验证 /v1/events 与 /v1/swarms/{id}/events 均放行 event: swarm。
func TestSSESwarmEventOnGlobalAndSwarmEndpoints(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	srv, err := NewServer(Deps{
		Store:          store,
		Bus:            bus,
		DefaultWorkDir: "/repo/demo",
		SSEHeartbeat:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	defer srv.Close()

	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. 订阅全局 /v1/events，通过 POST /v1/swarms 建群 -> 收到 event: swarm(active)
	gCtx, gCancel := context.WithCancel(context.Background())
	defer gCancel()
	gReq, _ := http.NewRequestWithContext(gCtx, http.MethodGet, ts.URL+"/v1/events", nil)
	gResp, err := http.DefaultClient.Do(gReq)
	if err != nil {
		t.Fatalf("连接全局 SSE 失败: %v", err)
	}
	defer gResp.Body.Close()
	waitForStreams(t, srv, 1, 2*time.Second)

	createResp, err := http.Post(ts.URL+"/v1/swarms", "application/json", strings.NewReader(`{"title":"新建SSE蜂群"}`))
	if err != nil {
		t.Fatalf("POST /v1/swarms 失败: %v", err)
	}
	var created SwarmResponse
	if err := json.NewDecoder(createResp.Body).Decode(&created); err != nil {
		t.Fatalf("解析建群响应失败: %v", err)
	}
	_ = createResp.Body.Close()
	swarmID := created.Swarm.ID

	gReader := bufio.NewReader(gResp.Body)
	f1, err := readSSEFrame(gReader)
	if err != nil {
		t.Fatalf("读取全局建群 SSE 帧失败: %v", err)
	}
	if f1.Event != "swarm" {
		t.Fatalf("全局 SSE 建群首帧期望 event: swarm，实际 %+v", f1)
	}
	var ev1 core.BusEvent
	if err := json.Unmarshal([]byte(f1.Data), &ev1); err != nil || ev1.Swarm == nil || ev1.Swarm.ID != swarmID || ev1.Swarm.Status != core.SwarmStatusActive {
		t.Fatalf("全局 SSE swarm 事件载荷异常: raw=%s err=%v", f1.Data, err)
	}
	// 消费紧随其后的 coordinator agent_state 帧
	_, _ = readSSEFrame(gReader)

	// 2. 订阅单群 /v1/swarms/{id}/events，发布他群 swarm 事件（必须过滤）+ 本群 POST /stop -> 收到 event: swarm(stopped)
	sCtx, sCancel := context.WithCancel(context.Background())
	defer sCancel()
	sReq, _ := http.NewRequestWithContext(sCtx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/events", nil)
	sResp, err := http.DefaultClient.Do(sReq)
	if err != nil {
		t.Fatalf("连接单群 SSE 失败: %v", err)
	}
	defer sResp.Body.Close()
	waitForStreams(t, srv, 2, 2*time.Second)

	bus.Publish(core.BusEvent{
		Kind:    core.BusEventSwarm,
		SwarmID: "other-swarm",
		Swarm:   &core.SwarmInfo{ID: "other-swarm", Status: core.SwarmStatusActive},
	})
	stopResp, err := http.Post(ts.URL+"/v1/swarms/"+swarmID+"/stop", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /stop 失败: %v", err)
	}
	_ = stopResp.Body.Close()

	sReader := bufio.NewReader(sResp.Body)
	sf, err := readSSEFrame(sReader)
	if err != nil {
		t.Fatalf("读取单群停群 SSE 帧失败: %v", err)
	}
	if sf.Event != "swarm" {
		t.Fatalf("单群 SSE 停群期望 event: swarm，实际 %+v", sf)
	}
	var sev core.BusEvent
	if err := json.Unmarshal([]byte(sf.Data), &sev); err != nil || sev.Swarm == nil || sev.Swarm.ID != swarmID || sev.Swarm.Status != core.SwarmStatusStopped {
		t.Fatalf("单群 SSE swarm(stopped) 载荷异常: raw=%s err=%v", sf.Data, err)
	}

	gCancel()
	sCancel()
	_ = gResp.Body.Close()
	_ = sResp.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)
}

// TestSSEAgentTraceEndpointFullContract 全面验证 GET /v1/swarms/{id}/agents/{name}/trace：
// 1. 404/400/500/503 参数与状态码校验；
// 2. 首帧 event: agent_state（完整 AgentView 含 worktree_diff）、历史回放 ?tail（默认 100、0、上限 512 钳制）；
// 3. Last-Event-ID 头与 ?last_event_id 增量补发、实时去重、: ping 心跳；
// 4. CloseSwarm 与客户端断连零流泄漏。
func TestSSEAgentTraceEndpointFullContract(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	hub := core.NewTraceHub(0)
	swarmID := "sw-trace"
	agentName := "worker-a"

	_ = store.SaveSwarm(ctx, core.SwarmInfo{
		ID:      swarmID,
		Title:   "Trace 测试群",
		WorkDir: "/repo",
		Status:  core.SwarmStatusActive,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID:             "ag-a",
		SwarmID:        swarmID,
		Name:           agentName,
		Role:           core.AgentRoleWorker,
		State:          core.AgentStateWorking,
		Harness:        "claude",
		Model:          "claude-sonnet",
		Workspace:      core.WorkspaceModeWorktree,
		WorkDir:        "/repo/wt-a",
		WorktreeBranch: "nerv/worker-a",
		Footprint:      &core.ContextFootprint{Badge: core.HealthBadgeFresh},
	})

	srv, err := NewServer(Deps{
		Store:        store,
		TraceHub:     hub,
		SSEHeartbeat: 40 * time.Millisecond,
		WorktreeDiff: &fakeWorktreeDiff{
			diffs: map[string]core.WorktreeDiff{
				"/repo/wt-a": {ChangedFiles: []string{"main.go"}, Insertions: 12, Deletions: 3, Dirty: true},
			},
		},
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. 404 与 400 错误契约校验
	for _, tc := range []struct {
		name     string
		url      string
		headerID string
		wantCode int
	}{
		{name: "不存在蜂群", url: "/v1/swarms/missing/agents/worker-a/trace", wantCode: http.StatusNotFound},
		{name: "不存在成员", url: "/v1/swarms/" + swarmID + "/agents/missing/trace", wantCode: http.StatusNotFound},
		{name: "负数tail", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace?tail=-1", wantCode: http.StatusBadRequest},
		{name: "非法tail", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace?tail=abc", wantCode: http.StatusBadRequest},
		{name: "非法Last-Event-ID头", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace", headerID: "bad", wantCode: http.StatusBadRequest},
		{name: "负数last_event_id参数", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace?last_event_id=-5", wantCode: http.StatusBadRequest},
	} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+tc.url, nil)
		if tc.headerID != "" {
			req.Header.Set("Last-Event-ID", tc.headerID)
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatalf("%s 请求失败: %v", tc.name, derr)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.wantCode {
			t.Fatalf("%s 期望 HTTP %d，实际 %d", tc.name, tc.wantCode, resp.StatusCode)
		}
	}

	// 不支持 Flusher 返回 500
	nfW := &nonFlusherWriter{}
	srv.ServeHTTP(nfW, httptest.NewRequest(http.MethodGet, "/v1/swarms/"+swarmID+"/agents/"+agentName+"/trace", nil))
	if nfW.code != http.StatusInternalServerError {
		t.Fatalf("非 Flusher 响应器期望 500，实际 %d", nfW.code)
	}

	// 2. 预写 5 条历史 Trace 事件（seq 1..5）
	for i := 1; i <= 5; i++ {
		hub.Publish(core.TraceEvent{
			SwarmID:   swarmID,
			AgentID:   "ag-a",
			AgentName: agentName,
			TurnID:    "t1",
			Kind:      core.TraceKindOutputDelta,
			Text:      fmt.Sprintf("hist-%d", i),
		})
	}

	// 3. 测试 ?tail=2：首帧 agent_state（含 worktree_diff）+ seq 4,5 + 实时 seq 6 + : ping
	s1Ctx, s1Cancel := context.WithTimeout(ctx, 3*time.Second)
	req1, _ := http.NewRequestWithContext(s1Ctx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/agents/"+agentName+"/trace?tail=2", nil)
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		s1Cancel()
		t.Fatalf("连接 ?tail=2 Trace SSE 失败: %v", err)
	}
	if resp1.StatusCode != http.StatusOK || !strings.HasPrefix(resp1.Header.Get("Content-Type"), "text/event-stream") {
		s1Cancel()
		_ = resp1.Body.Close()
		t.Fatalf("Trace SSE 响应头异常: %d %q", resp1.StatusCode, resp1.Header.Get("Content-Type"))
	}

	r1 := bufio.NewReader(resp1.Body)
	firstFrame, err := readSSEFrame(r1)
	if err != nil {
		t.Fatalf("读取首帧 agent_state 失败: %v", err)
	}
	if firstFrame.Event != "agent_state" || firstFrame.ID != "" {
		t.Fatalf("首帧期望无 id 的 event: agent_state，实际 %+v", firstFrame)
	}
	var view AgentView
	if err := json.Unmarshal([]byte(firstFrame.Data), &view); err != nil {
		t.Fatalf("解析首帧 AgentView JSON 失败: %v (raw=%s)", err, firstFrame.Data)
	}
	if view.Name != agentName || view.WorktreeDiff == nil || view.WorktreeDiff.Insertions != 12 {
		t.Fatalf("首帧 AgentView 内容不匹配: %+v", view)
	}

	var gotSeqs []uint64
	for len(gotSeqs) < 2 {
		f, rerr := readSSEFrame(r1)
		if rerr != nil {
			t.Fatalf("读取 tail 历史帧失败: %v", rerr)
		}
		if f.Comment != "" {
			continue
		}
		if f.Event != "trace" {
			t.Fatalf("期望 event: trace，实际 %+v", f)
		}
		var te core.TraceEvent
		if err := json.Unmarshal([]byte(f.Data), &te); err != nil {
			t.Fatalf("解析 TraceEvent 失败: %v", err)
		}
		if f.ID != strconv.FormatUint(te.Seq, 10) {
			t.Fatalf("SSE id 与 TraceEvent.Seq 不一致: id=%q seq=%d", f.ID, te.Seq)
		}
		gotSeqs = append(gotSeqs, te.Seq)
	}
	if !slices.Equal(gotSeqs, []uint64{4, 5}) {
		t.Fatalf("?tail=2 期望回放 [4 5]，实际 %v", gotSeqs)
	}

	// 发布实时事件 seq 6 并校验实时推送与心跳 : ping
	hub.Publish(core.TraceEvent{
		SwarmID:   swarmID,
		AgentID:   "ag-a",
		AgentName: agentName,
		TurnID:    "t1",
		Kind:      core.TraceKindToolCall,
		ToolName:  "bash",
		ToolArgs:  `{"cmd":"ls"}`,
	})
	gotLive6, gotPing := false, false
	for !gotLive6 || !gotPing {
		f, rerr := readSSEFrame(r1)
		if rerr != nil {
			t.Fatalf("等待实时 trace 与心跳失败: %v", rerr)
		}
		if f.Comment == "ping" {
			gotPing = true
			continue
		}
		var te core.TraceEvent
		if err := json.Unmarshal([]byte(f.Data), &te); err != nil {
			t.Fatalf("解析实时 TraceEvent 失败: %v", err)
		}
		if te.Seq == 6 && te.Kind == core.TraceKindToolCall && te.ToolName == "bash" {
			gotLive6 = true
		}
	}
	s1Cancel()
	_ = resp1.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)

	// 4. 测试 Last-Event-ID 头与 ?last_event_id 增量补发（从 3 起补发 4,5,6）
	for _, tc := range []struct {
		name     string
		url      string
		headerID string
	}{
		{name: "Last-Event-ID请求头", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace?tail=1", headerID: "3"},
		{name: "last_event_id查询参数", url: "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace?last_event_id=3"},
	} {
		rCtx, rCancel := context.WithTimeout(ctx, 2*time.Second)
		req, _ := http.NewRequestWithContext(rCtx, http.MethodGet, ts.URL+tc.url, nil)
		if tc.headerID != "" {
			req.Header.Set("Last-Event-ID", tc.headerID)
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			rCancel()
			t.Fatalf("%s 连接失败: %v", tc.name, derr)
		}
		rd := bufio.NewReader(resp.Body)
		// 跳过首帧 agent_state
		if f, err := readSSEFrame(rd); err != nil || f.Event != "agent_state" {
			t.Fatalf("%s 首帧应为 agent_state: f=%+v err=%v", tc.name, f, err)
		}
		var replayed []uint64
		for len(replayed) < 3 {
			f, err := readSSEFrame(rd)
			if err != nil {
				t.Fatalf("%s 读取补发帧失败: %v", tc.name, err)
			}
			if f.Comment != "" {
				continue
			}
			var te core.TraceEvent
			if err := json.Unmarshal([]byte(f.Data), &te); err != nil {
				t.Fatalf("%s 解析补发帧失败: %v", tc.name, err)
			}
			replayed = append(replayed, te.Seq)
		}
		if !slices.Equal(replayed, []uint64{4, 5, 6}) {
			t.Fatalf("%s 期望补发 [4 5 6]，实际 %v", tc.name, replayed)
		}
		rCancel()
		_ = resp.Body.Close()
		waitForStreams(t, srv, 0, 2*time.Second)
	}

	// 5. 测试 ?tail=0（不回放历史，仅推 agent_state 与后续新事件）及 CloseSwarm 主动结束流
	zCtx, zCancel := context.WithTimeout(ctx, 2*time.Second)
	defer zCancel()
	reqZ, _ := http.NewRequestWithContext(zCtx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/agents/"+agentName+"/trace?tail=0", nil)
	respZ, err := http.DefaultClient.Do(reqZ)
	if err != nil {
		t.Fatalf("?tail=0 连接失败: %v", err)
	}
	defer respZ.Body.Close()
	rZ := bufio.NewReader(respZ.Body)
	if f, err := readSSEFrame(rZ); err != nil || f.Event != "agent_state" {
		t.Fatalf("?tail=0 首帧应为 agent_state: f=%+v err=%v", f, err)
	}
	hub.Publish(core.TraceEvent{
		SwarmID:   swarmID,
		AgentName: agentName,
		Kind:      core.TraceKindTurnDone,
		Text:      "finished",
	})
	for {
		f, err := readSSEFrame(rZ)
		if err != nil {
			t.Fatalf("?tail=0 等待实时 seq=7 失败: %v", err)
		}
		if f.Comment != "" {
			continue
		}
		var te core.TraceEvent
		_ = json.Unmarshal([]byte(f.Data), &te)
		if te.Seq != 7 {
			t.Fatalf("?tail=0 不应回放历史事件，期望直接收到 seq=7，实际 %d", te.Seq)
		}
		break
	}

	// CloseSwarm 应使 Trace SSE 干净 EOF 且 ActiveStreams 归零
	hub.CloseSwarm(swarmID)
	waitForStreams(t, srv, 0, 2*time.Second)

	// 6. Server.Close 后新连接返回 503
	srv.Close()
	resp503, err := http.Get(ts.URL + "/v1/swarms/" + swarmID + "/agents/" + agentName + "/trace")
	if err != nil {
		t.Fatalf("关闭态请求失败: %v", err)
	}
	_ = resp503.Body.Close()
	if resp503.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("服务关闭后 Trace SSE 期望 503，实际 %d", resp503.StatusCode)
	}
}

// TestSSEAgentTraceTailDefaultAndClamp 验证 ?tail 省略时默认回放 100 条，超过 512 时钳制至 512 条。
func TestSSEAgentTraceTailDefaultAndClamp(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	hub := core.NewTraceHub(0)
	swarmID := "sw-tail"
	agentName := "worker-b"

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: swarmID, WorkDir: "/repo", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-b", SwarmID: swarmID, Name: agentName, Role: core.AgentRoleWorker, State: core.AgentStateWorking})

	for i := 1; i <= 600; i++ {
		hub.Publish(core.TraceEvent{
			SwarmID:   swarmID,
			AgentName: agentName,
			Kind:      core.TraceKindOutputDelta,
			Text:      fmt.Sprintf("line-%d", i),
		})
	}

	srv, err := NewServer(Deps{Store: store, TraceHub: hub, SSEHeartbeat: 5 * time.Second})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	for _, tc := range []struct {
		name      string
		query     string
		wantCount int
		wantFirst uint64
		wantLast  uint64
	}{
		{name: "默认tail=100", query: "", wantCount: 100, wantFirst: 501, wantLast: 600},
		{name: "超上限tail=999钳制512", query: "?tail=999", wantCount: 512, wantFirst: 89, wantLast: 600},
	} {
		rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		req, _ := http.NewRequestWithContext(rCtx, http.MethodGet, ts.URL+"/v1/swarms/"+swarmID+"/agents/"+agentName+"/trace"+tc.query, nil)
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			cancel()
			t.Fatalf("%s 连接失败: %v", tc.name, derr)
		}
		rd := bufio.NewReader(resp.Body)
		if f, err := readSSEFrame(rd); err != nil || f.Event != "agent_state" {
			cancel()
			_ = resp.Body.Close()
			t.Fatalf("%s 首帧应为 agent_state: f=%+v err=%v", tc.name, f, err)
		}
		var first, last uint64
		for i := 0; i < tc.wantCount; i++ {
			f, err := readSSEFrame(rd)
			if err != nil {
				cancel()
				_ = resp.Body.Close()
				t.Fatalf("%s 读取第 %d 条 trace 失败: %v", tc.name, i+1, err)
			}
			var te core.TraceEvent
			if err := json.Unmarshal([]byte(f.Data), &te); err != nil {
				cancel()
				_ = resp.Body.Close()
				t.Fatalf("%s 解析 trace JSON 失败: %v", tc.name, err)
			}
			if i == 0 {
				first = te.Seq
			}
			last = te.Seq
		}
		if first != tc.wantFirst || last != tc.wantLast {
			cancel()
			_ = resp.Body.Close()
			t.Fatalf("%s 期望 seq 范围 %d..%d，实际 %d..%d", tc.name, tc.wantFirst, tc.wantLast, first, last)
		}
		cancel()
		_ = resp.Body.Close()
		waitForStreams(t, srv, 0, 2*time.Second)
	}
}
