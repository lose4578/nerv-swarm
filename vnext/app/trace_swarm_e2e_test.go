package app_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type rawSSEFrame struct {
	id    string
	event string
	data  string
}

func readRawSSEFrame(r *bufio.Reader) (rawSSEFrame, error) {
	var f rawSSEFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return rawSSEFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if f.event != "" || f.data != "" || f.id != "" {
				return f, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		v = strings.TrimPrefix(v, " ")
		switch k {
		case "id":
			f.id = v
		case "event":
			f.event = v
		case "data":
			if f.data != "" {
				f.data += "\n"
			}
			f.data += v
		}
	}
}

// TestRuntimeSwarmEventsAndTraceHubEndToEnd 端到端验证 Layer 1 四大内核机制：
// 1. MCP nerv(start)/agent(title)/nerv(stop) 与 HTTP POST /v1/swarms、/stop 均向 EventBus 广播一等 BusEventSwarm，
//    并由 Runtime 的 EventBus 统一收口运维日志、Arbiter 目标与 TraceHub.CloseSwarm；
// 2. observingRunner 将全部 RunnerEvent（及成员公告板发帖）直推物理隔离的 TraceHub，绝不污染 MemoryBus；
// 3. 公开端点 GET /v1/swarms/{id}/agents/{name}/trace 推送 agent_state 首帧、实时 trace 帧并在停群时优雅结束。
func TestRuntimeSwarmEventsAndTraceHubEndToEnd(t *testing.T) {
	logBuf := &syncLogBuffer{}
	mockRunner := NewMockBridgeRunner(
		WithMockHarnesses([]core.HarnessCapability{
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
		}),
	)
	workDir := t.TempDir()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
		LogWriter:  logBuf,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	// 1. 订阅全局 SSE /v1/events 监测一等 event: swarm
	globalCtx, globalCancel := context.WithCancel(context.Background())
	defer globalCancel()
	gReq, _ := http.NewRequestWithContext(globalCtx, http.MethodGet, rt.BaseURL()+"/v1/events", nil)
	gResp, err := http.DefaultClient.Do(gReq)
	if err != nil {
		t.Fatalf("连接全局 /v1/events 失败: %v", err)
	}
	defer gResp.Body.Close()

	globalEvents := make(chan rawSSEFrame, 64)
	go func() {
		rd := bufio.NewReader(gResp.Body)
		for {
			f, rerr := readRawSSEFrame(rd)
			if rerr != nil {
				return
			}
			globalEvents <- f
		}
	}()
	waitUntil(t, 2*time.Second, "等待全局 SSE 注册完成", func() bool {
		return rt.APIServer().ActiveStreams() >= 1
	})

	waitSwarmSSE := func(wantID string, wantStatus core.SwarmStatus, wantTitle string) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case f := <-globalEvents:
				if f.event != "swarm" {
					continue
				}
				var ev core.BusEvent
				if err := json.Unmarshal([]byte(f.data), &ev); err != nil || ev.Swarm == nil {
					continue
				}
				if ev.Swarm.ID == wantID && ev.Swarm.Status == wantStatus && (wantTitle == "" || ev.Swarm.Title == wantTitle) {
					return
				}
			case <-deadline:
				t.Fatalf("等待 event: swarm(id=%s status=%s title=%q) 超时", wantID, wantStatus, wantTitle)
			}
		}
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}

	// 2. 通过 MCP nerv(start) 启动蜂群，验证 /v1/events 收到 swarm(active) 且仅记录一次新建日志。
	startRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, map[string]string{
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}, "nerv", map[string]any{
		"action":   "start",
		"title":    "MCP端到端蜂群",
		"work_dir": workDir,
	})
	if isErr {
		t.Fatalf("MCP nerv(start) 失败: %s", errMsg)
	}
	swarmID := startRes["swarm_id"].(string)
	waitSwarmSSE(swarmID, core.SwarmStatusActive, "MCP端到端蜂群")

	// 3. 通过 MCP agent(title) 改名，验证 /v1/events 收到更新标题且不重复记录“新建蜂群”。
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}
	if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "title",
		"title":  "改名后蜂群",
	}); isErr {
		t.Fatalf("MCP agent(title) 失败: %s", errMsg)
	}
	waitSwarmSSE(swarmID, core.SwarmStatusActive, "改名后蜂群")
	if cnt := strings.Count(logBuf.String(), "新建蜂群 swarm="+swarmID); cnt != 1 {
		t.Fatalf("新建蜂群日志应仅记录 1 次，实际 %d 次:\n%s", cnt, logBuf.String())
	}

	// 4. 派生 worker-1 并同时监听 Bus（校验物理隔离）与 /v1/swarms/{id}/agents/worker-1/trace。
	busCh, unsubBus := rt.Bus().Subscribe(swarmID)
	defer unsubBus()

	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-1",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "验证 Trace 实时旁路流",
	})
	if isErr {
		t.Fatalf("spawn worker-1 失败: %s", errMsg)
	}
	agentID := spawnRes["agents"].([]any)[0].(map[string]any)["agent_id"].(string)

	traceCtx, traceCancel := context.WithCancel(context.Background())
	defer traceCancel()
	tReq, _ := http.NewRequestWithContext(traceCtx, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID+"/agents/worker-1/trace", nil)
	tResp, err := http.DefaultClient.Do(tReq)
	if err != nil {
		t.Fatalf("连接 Trace SSE 失败: %v", err)
	}
	defer tResp.Body.Close()

	tReader := bufio.NewReader(tResp.Body)
	initFrame, err := readRawSSEFrame(tReader)
	if err != nil || initFrame.event != "agent_state" {
		t.Fatalf("Trace SSE 首帧期望 agent_state，实际 frame=%+v err=%v", initFrame, err)
	}
	var view api.AgentView
	if err := json.Unmarshal([]byte(initFrame.data), &view); err != nil || view.Name != "worker-1" {
		t.Fatalf("解析首帧 AgentView 失败: %+v err=%v", view, err)
	}

	// 注入覆盖多类 RunnerEvent 的实时事件，再让 worker-1 发一条公告板消息产生 board_post。
	cost := 0.008
	for _, ev := range []core.RunnerEvent{
		{Kind: core.RunnerEventTurnStarted, TurnID: "turn-1"},
		{Kind: core.RunnerEventToolCall, TurnID: "turn-1", ToolName: "bash", ToolArgs: `{"cmd":"go test"}`},
		{Kind: core.RunnerEventOutputDelta, TurnID: "turn-1", Text: "正在运行单测..."},
		{Kind: core.RunnerEventUsage, TurnID: "turn-1", UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: 120, BillableOutputTokens: 45, CostUSD: &cost},
		{Kind: core.RunnerEventTurnDone, TurnID: "turn-1", Text: "完成"},
	} {
		if err := mockRunner.EmitEvent(agentID, ev); err != nil {
			t.Fatalf("注入 RunnerEvent(%s) 失败: %v", ev.Kind, err)
		}
	}

	if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "worker-1",
		mcp.HeaderRole:  "worker",
	}, "post", map[string]any{
		"text": "@coordinator 单测全部通过",
		"done": true,
	}); isErr {
		t.Fatalf("worker-1 发帖失败: %s", errMsg)
	}

	wantKinds := map[string]bool{
		core.TraceKindTurnStarted: true,
		core.TraceKindToolCall:    true,
		core.TraceKindOutputDelta: true,
		core.TraceKindUsage:       true,
		core.TraceKindTurnDone:    true,
		core.TraceKindBoardPost:   true,
	}
	seenKinds := make(map[string]bool)
	var prevSeq uint64
	traceStreamClosed := make(chan struct{})
	traceEvents := make(chan core.TraceEvent, 32)
	go func() {
		defer close(traceStreamClosed)
		for {
			f, rerr := readRawSSEFrame(tReader)
			if rerr != nil {
				return
			}
			if f.event != "trace" {
				continue
			}
			var te core.TraceEvent
			if json.Unmarshal([]byte(f.data), &te) == nil {
				traceEvents <- te
			}
		}
	}()

	deadline := time.After(3 * time.Second)
	for len(seenKinds) < len(wantKinds) {
		select {
		case te := <-traceEvents:
			if te.Seq <= prevSeq {
				t.Fatalf("TraceEvent seq 必须严格单调递增: prev=%d cur=%d", prevSeq, te.Seq)
			}
			prevSeq = te.Seq
			if wantKinds[te.Kind] {
				seenKinds[te.Kind] = true
			}
			if te.Kind == core.TraceKindUsage && (te.Usage == nil || te.Usage.BillableInputTokens != 120) {
				t.Fatalf("usage TraceEvent 载荷异常: %+v", te)
			}
		case <-deadline:
			t.Fatalf("超时未收齐预期 TraceEvent 种类: seen=%v want=%v", seenKinds, wantKinds)
		}
	}

	// 验证铁尺五：MemoryBus 绝不出现任何高频 Trace 事件（仅允许已知控制面/消息 BusEventKind）。
drainBus:
	for {
		select {
		case ev := <-busCh:
			switch ev.Kind {
			case core.BusEventMessage, core.BusEventAgentState, core.BusEventSwarm, core.BusEventDebate, core.BusEventArbiter, core.BusEventRoom, core.BusEventForum:
			default:
				t.Fatalf("MemoryBus 被非法的 Trace 或未知事件污染: %+v", ev)
			}
		default:
			break drainBus
		}
	}

	// 5. 通过 HTTP POST /v1/swarms/{id}/stop 停群：
	//    - /v1/events 收到 event: swarm(stopped)
	//    - TraceHub.CloseSwarm 经 EventBus 自动触发，Trace SSE 流干净结束且缓冲清空。
	var stopped api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/stop", "", nil, &stopped)
	if code != http.StatusOK || stopped.Swarm.Status != core.SwarmStatusStopped {
		t.Fatalf("HTTP 停群失败: code=%d raw=%s", code, string(raw))
	}
	waitSwarmSSE(swarmID, core.SwarmStatusStopped, "")

	select {
	case <-traceStreamClosed:
	case <-time.After(3 * time.Second):
		t.Fatal("停群后 TraceHub.CloseSwarm 未关闭活跃 Trace SSE 流")
	}
	if tail := rt.TraceHub().Tail(swarmID, "worker-1", 10, 0); len(tail) != 0 {
		t.Fatalf("停群后 TraceHub 缓冲应已清理，实际残留 %d 条", len(tail))
	}

	globalCancel()
	_ = gResp.Body.Close()
	waitUntil(t, 2*time.Second, "等待全部 SSE 活跃流归零", func() bool {
		return rt.APIServer().ActiveStreams() == 0
	})
}
