package app_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/launcher"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestRound1P01AttributedMCPRoutesAndArbiterEndpoints 验证 P0-1：
// 1. /mcp/a/{token}/worker 与 /mcp/a/{token}/arbiter 已挂载至 Runtime.Handler()，零请求头即可精确归因且忽略伪造头；
// 2. 越权角色路径、无效令牌与 kill 吊销后的令牌全部硬拒 HTTP 403；
// 3. ArbiterEndpointFunc 吊销一次性裁判令牌，WorkerEndpointFunc 为换血新 Worker 分配零头归因端点。
func TestRound1P01AttributedMCPRoutesAndArbiterEndpoints(t *testing.T) {
	repoDir := initTempGitRepo(t)
	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer httpClient.CloseIdleConnections()

	var (
		mockRunner    *MockBridgeRunner
		arbEndpointMu sync.Mutex
		arbEndpoint   string
		repEndpoint   string
	)
	mockRunner = NewMockBridgeRunner(
		WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, NativeFork: true},
			{Name: "codex", Available: true, NativeSteer: true},
		}),
		WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			var sp *core.SpawnRequest
			for _, item := range mockRunner.RecordedSpawns() {
				if item.AgentID == handle.AgentID {
					cp := item
					sp = &cp
					break
				}
			}
			if sp != nil && sp.Role == core.AgentRoleArbiter {
				arbEndpointMu.Lock()
				arbEndpoint = sp.MCPEndpointURL
				arbEndpointMu.Unlock()

				// 零请求头提交 verdict(replace_with_ground_truth)。
				payload, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      1,
					"method":  "tools/call",
					"params": map[string]any{
						"name": "verdict",
						"arguments": map[string]any{
							"decision":           "replace_with_ground_truth",
							"replace_base":       "snapshot",
							"reason":             "验证 ArbiterEndpointFunc 与 WorkerEndpointFunc",
							"ground_truth_brief": "接手继续完成任务",
						},
					},
				})
				reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				hreq, _ := http.NewRequestWithContext(reqCtx, http.MethodPost, sp.MCPEndpointURL, bytes.NewReader(payload))
				hreq.Header.Set("Content-Type", "application/json")
				resp, err := httpClient.Do(hreq)
				if err != nil {
					return err
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || strings.Contains(string(body), `"isError":true`) {
					return fmt.Errorf("零头提交 Arbiter verdict 失败: status=%d body=%s", resp.StatusCode, string(body))
				}
				return nil
			}
			if sp != nil && sp.AgentName == "w-rep-r1" {
				arbEndpointMu.Lock()
				repEndpoint = sp.MCPEndpointURL
				arbEndpointMu.Unlock()
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "ok"})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:             t.TempDir(),
		WorkDir:             repoDir,
		WorktreeBaseDir:     t.TempDir(),
		ListenAddr:          "127.0.0.1:0",
		NodeID:              "p01-node",
		Runner:              mockRunner,
		ArbiterEvalInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "P0-1 归因路径测试",
		WorkDir: repoDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 1. 派生 w-attr 并校验其归因端点在零头（甚至伪造头）下准确归因为 w-attr。
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-attr",
		"harness":   "claude",
		"workspace": "inherit",
		"brief":     "测试零头归因端点",
	})
	if isErr {
		t.Fatalf("派生 w-attr 失败: %s", errMsg)
	}
	var workerURL string
	for _, sp := range mockRunner.RecordedSpawns() {
		if sp.AgentName == "w-attr" {
			workerURL = sp.MCPEndpointURL
			break
		}
	}
	if !strings.HasPrefix(workerURL, rt.BaseURL()+mcp.PathAttributedPrefix) || !strings.HasSuffix(workerURL, "/worker") {
		t.Fatalf("w-attr 归因端点格式非法: %q", workerURL)
	}

	// 不传任何 X-Nerv-Swarm/X-Nerv-Agent，反而塞入伪造头，验证归因令牌强制生效。
	postRes, isErr, errMsg := httpCallTool(t, httpClient, workerURL, map[string]string{
		mcp.HeaderSwarm: "forged-swarm",
		mcp.HeaderAgent: "forged-agent",
		mcp.HeaderRole:  "coordinator",
	}, "post", map[string]any{"text": "零头归因发帖成功"})
	if isErr {
		t.Fatalf("归因路径 /mcp/a/{tok}/worker 发帖失败: %s", errMsg)
	}
	seq := int64(postRes["seq"].(float64))
	readRes, isErr, errMsg := httpCallTool(t, httpClient, workerURL, nil, "read", map[string]any{"seqs": []int64{seq}})
	if isErr {
		t.Fatalf("归因路径零头 read 失败: %s", errMsg)
	}
	msgs := readRes["messages"].([]any)
	if len(msgs) != 1 || msgs[0].(map[string]any)["sender_name"] != "w-attr" {
		t.Fatalf("归因路径发帖者必须为令牌绑定的 w-attr，实际: %+v", msgs)
	}

	// 越权端点角色（worker token 访问 /arbiter）与伪造 token 均返回 HTTP 403。
	badRoleURL := strings.TrimSuffix(workerURL, "/worker") + "/arbiter"
	for _, badURL := range []string{badRoleURL, rt.BaseURL() + mcp.PathAttributedPrefix + "000000000000000000000000/worker"} {
		req, _ := http.NewRequest(http.MethodPost, badURL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("请求越权/无效归因路径 %s 失败: %v", badURL, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("越权/无效归因路径 %s 必须返回 403，实际: %d", badURL, resp.StatusCode)
		}
	}

	// kill 后令牌必须立即吊销返回 403。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "kill",
		"name":   "w-attr",
	})
	if isErr {
		t.Fatalf("kill w-attr 失败: %s", errMsg)
	}
	revokedReq, _ := http.NewRequest(http.MethodPost, workerURL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	revokedReq.Header.Set("Content-Type", "application/json")
	revokedResp, err := httpClient.Do(revokedReq)
	if err != nil {
		t.Fatalf("请求已吊销令牌失败: %v", err)
	}
	revokedResp.Body.Close()
	if revokedResp.StatusCode != http.StatusForbidden {
		t.Fatalf("kill 吊销后的归因令牌必须返回 403，实际: %d", revokedResp.StatusCode)
	}

	// 2. 验证 ArbiterEndpointFunc 一次性吊销 + WorkerEndpointFunc 为换血新 Worker 签发有效归因令牌。
	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-rep",
		"harness":   "claude",
		"workspace": "worktree",
		"brief":     "触发换血验证 WorkerEndpointFunc",
	})
	if isErr {
		t.Fatalf("派生 w-rep 失败: %s", errMsg)
	}
	repOldID := spawnRes["agents"].([]any)[0].(map[string]any)["agent_id"].(string)
	waitUntil(t, 3*time.Second, "等待 w-rep 首回合完成", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-rep")
		return err == nil && ag.Footprint != nil && ag.Footprint.AgeTurns >= 1
	})

	// 触发异常退出 -> 拉起 Fresh Arbiter -> replace_with_ground_truth。
	if err := mockRunner.EmitEvent(repOldID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: 137,
		Error:    "signal:killed",
	}); err != nil {
		t.Fatalf("注入 w-rep 崩溃事件失败: %v", err)
	}

	waitUntil(t, 5*time.Second, "等待换血新成员 w-rep-r1 启动并拿到归因端点", func() bool {
		arbEndpointMu.Lock()
		gotArb, gotRep := arbEndpoint, repEndpoint
		arbEndpointMu.Unlock()
		if gotArb == "" || gotRep == "" {
			return false
		}
		_, err := rt.Store().GetAgent(context.Background(), swarmID, "w-rep-r1")
		return err == nil
	})

	arbEndpointMu.Lock()
	usedArbURL, newWorkerURL := arbEndpoint, repEndpoint
	arbEndpointMu.Unlock()

	if !strings.HasPrefix(usedArbURL, rt.BaseURL()+mcp.PathAttributedPrefix) || !strings.HasSuffix(usedArbURL, "/arbiter") {
		t.Fatalf("Arbiter 必须拿到归因路径端点: %q", usedArbURL)
	}
	if !strings.HasPrefix(newWorkerURL, rt.BaseURL()+mcp.PathAttributedPrefix) || !strings.HasSuffix(newWorkerURL, "/worker") {
		t.Fatalf("换血新成员 w-rep-r1 必须拿到归因路径端点: %q", newWorkerURL)
	}

	// Arbiter 退出后其一次性令牌应被 cleanup 立即吊销。
	waitUntil(t, 3*time.Second, "等待 Arbiter 一次性令牌吊销返回 403", func() bool {
		req, _ := http.NewRequest(http.MethodPost, usedArbURL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		req.Header.Set("Content-Type", "application/json")
		resp, err := httpClient.Do(req)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusForbidden
	})

	// 换血新 Worker 零头调用其归因端点发帖必须成功归因为 w-rep-r1。
	repPost, isErr, errMsg := httpCallTool(t, httpClient, newWorkerURL, nil, "post", map[string]any{"text": "换血新成员零头汇报"})
	if isErr {
		t.Fatalf("换血新成员零头归因发帖失败: %s", errMsg)
	}
	repSeq := int64(repPost["seq"].(float64))
	repMsgs, err := rt.Store().ReadMessages(context.Background(), core.ReadMessagesQuery{SwarmID: swarmID, Seqs: []int64{repSeq}})
	if err != nil || len(repMsgs.Messages) != 1 || repMsgs.Messages[0].SenderName != "w-rep-r1" {
		t.Fatalf("换血新成员归因发帖者异常: msgs=%+v err=%v", repMsgs.Messages, err)
	}
}

// TestRound1P03StateTransitionsAndDeliveryPump 验证 P0-3：
// 1. AgentInfo.State 完整原子流转（working ↔ waiting → stopped，存库 + BusEventAgentState，不覆写 killed）；
// 2. waiting 态收到 @name / @all / @prefix / dm:<name> 立即异步 SendTurn（含 #seq/channel/sender/text/spilled_uri/links/refs），发送者不自收且首回合 Brief 零双发；
// 3. working 态多条 @mention 按 seq 有序排队，TurnDone / TurnFailed 转入 waiting 时合并为 1 条批量帧推送；
// 4. Engine.IsWaiting == true（正阻塞在 MCP wait）时绝对跳过 SendTurn（零双投递）；
// 5. Close() 优雅退出零协程泄漏。
func TestRound1P03StateTransitionsAndDeliveryPump(t *testing.T) {
	runtime.GC()
	time.Sleep(25 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	var (
		mu         sync.Mutex
		turnsByAg  = make(map[string][]string)
		gateByTurn = make(map[string]chan error) // key: fmt.Sprintf("%s#%d", agentName, turnNum)
		enteredCh  = make(chan string, 32)
		agentByID  = make(map[string]string)
	)
	var mockRunner *MockBridgeRunner

	setTurnGate := func(agentName string, turnNum int) chan error {
		ch := make(chan error, 1)
		mu.Lock()
		gateByTurn[fmt.Sprintf("%s#%d", agentName, turnNum)] = ch
		mu.Unlock()
		return ch
	}
	getTurns := func(agentName string) []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), turnsByAg[agentName]...)
	}

	mockRunner = NewMockBridgeRunner(
		WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "codex", Available: true},
		}),
		WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			mu.Lock()
			agName := agentByID[handle.AgentID]
			if agName == "" {
				for _, sp := range mockRunner.RecordedSpawns() {
					if sp.AgentID == handle.AgentID {
						agName = sp.AgentName
						agentByID[handle.AgentID] = agName
						break
					}
				}
			}
			turnsByAg[agName] = append(turnsByAg[agName], req.Prompt)
			turnNum := len(turnsByAg[agName])
			gate := gateByTurn[fmt.Sprintf("%s#%d", agName, turnNum)]
			mu.Unlock()

			select {
			case enteredCh <- fmt.Sprintf("%s#%d", agName, turnNum):
			default:
			}

			if gate != nil {
				select {
				case err := <-gate:
					if err != nil {
						return err
					}
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "done"})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:     t.TempDir(),
		WorkDir:     t.TempDir(),
		ListenAddr:  "127.0.0.1:0",
		NodeID:      "p03-node",
		Runner:      mockRunner,
		WaitTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}

	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "P0-3 状态机与投递泵全场景验证",
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 订阅 EventBus 捕获 BusEventAgentState 状态流转轨迹。
	busCh, unsubBus := rt.Bus().Subscribe(swarmID)
	defer unsubBus()
	var (
		stateMu   sync.Mutex
		stateHist = make(map[string][]core.AgentState)
	)
	stateStop := make(chan struct{})
	stateDone := make(chan struct{})
	go func() {
		defer close(stateDone)
		for {
			select {
			case <-stateStop:
				return
			case ev, ok := <-busCh:
				if !ok {
					return
				}
				if ev.Kind == core.BusEventAgentState && ev.Agent != nil {
					stateMu.Lock()
					stateHist[ev.Agent.Name] = append(stateHist[ev.Agent.Name], ev.Agent.State)
					stateMu.Unlock()
				}
			}
		}
	}()

	// ---------- 场景 1：State 完整流转 working -> waiting -> working -> waiting(TurnFailed) -> stopped ----------
	gateState1 := setTurnGate("w-state", 1)
	gateState2 := setTurnGate("w-state", 2)
	spawnStateRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-state",
		"workspace": "inherit",
		"brief":     "状态机验证首回合",
	})
	if isErr {
		t.Fatalf("派生 w-state 失败: %s", errMsg)
	}
	wStateID := spawnStateRes["agents"].([]any)[0].(map[string]any)["agent_id"].(string)

	waitUntil(t, 2*time.Second, "w-state 回合 1 运行中保持 working", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-state")
		return err == nil && ag.State == core.AgentStateWorking
	})

	// 放行回合 1 -> TurnDone -> waiting。
	gateState1 <- nil
	waitUntil(t, 2*time.Second, "w-state TurnDone 后转入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-state")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	// 发帖 @w-state 立即触发回合 2 -> working。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@w-state",
		"text": "@w-state 触发第二回合",
	})
	if isErr {
		t.Fatalf("发送 @w-state 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "w-state 回合 2 切回 working", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-state")
		return err == nil && ag.State == core.AgentStateWorking && len(getTurns("w-state")) == 2
	})

	// 回合 2 失败 -> TurnFailed -> waiting。
	gateState2 <- errors.New("simulated turn failure")
	waitUntil(t, 2*time.Second, "w-state TurnFailed 后转入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-state")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	// 进程退出 -> Exited -> stopped（且非 killed）。
	if err := mockRunner.EmitEvent(wStateID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: 0,
	}); err != nil {
		t.Fatalf("注入 w-state Exited 失败: %v", err)
	}
	waitUntil(t, 2*time.Second, "w-state Exited 后转入 stopped", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-state")
		return err == nil && ag.State == core.AgentStateStopped
	})

	waitUntil(t, 2*time.Second, "验证 BusEventAgentState 完整广播 working->waiting->working->waiting->stopped", func() bool {
		stateMu.Lock()
		hist := append([]core.AgentState(nil), stateHist["w-state"]...)
		stateMu.Unlock()
		return slices.Contains(hist, core.AgentStateWorking) &&
			slices.Contains(hist, core.AgentStateWaiting) &&
			slices.Contains(hist, core.AgentStateStopped) &&
			hist[len(hist)-1] == core.AgentStateStopped
	})

	// 验证 killed 成员不会因迟到事件被回写为 stopped。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-killed",
		"workspace": "inherit",
		"brief":     "验证 killed 状态不被 Exited 覆写",
	})
	if isErr {
		t.Fatalf("派生 w-killed 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "w-killed 首回合完成", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-killed")
		return err == nil && ag.State == core.AgentStateWaiting
	})
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "kill",
		"name":   "w-killed",
	})
	if isErr {
		t.Fatalf("kill w-killed 失败: %s", errMsg)
	}
	if ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-killed"); err != nil || ag.State != core.AgentStateKilled {
		t.Fatalf("w-killed 状态必须保持 killed，实际: ag=%+v err=%v", ag, err)
	}

	// ---------- 场景 2：waiting 态 @name / @prefix / dm:<name> / @all 与防自收 & 防首回合 Brief 双发 ----------
	for _, name := range []string{"worker-1", "worker-2"} {
		_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
			"action":    "spawn",
			"name":      name,
			"workspace": "inherit",
			"brief":     "负责分片 " + name,
		})
		if isErr {
			t.Fatalf("派生 %s 失败: %s", name, errMsg)
		}
		waitUntil(t, 2*time.Second, name+" 首回合结束转入 waiting", func() bool {
			ag, err := rt.Store().GetAgent(context.Background(), swarmID, name)
			return err == nil && ag.State == core.AgentStateWaiting
		})
	}
	time.Sleep(60 * time.Millisecond)
	if len(getTurns("worker-1")) != 1 || len(getTurns("worker-2")) != 1 {
		t.Fatalf("首回合公开 Brief 不得触发重复 SendTurn: w1=%d w2=%d", len(getTurns("worker-1")), len(getTurns("worker-2")))
	}

	// 发送超 4KB Spill + refs 给 @worker-1，验证紧凑投递帧包含 #seq、sender、text/summary、spilled_uri、links、refs。
	artData := []byte("ref-attachment-content")
	artSum := sha256.Sum256(artData)
	artURI := core.ArtifactURI(hex.EncodeToString(artSum[:]))
	if _, err := rt.Store().PutArtifact(context.Background(), core.Artifact{
		SHA256: hex.EncodeToString(artSum[:]),
		URI:    artURI,
		Data:   artData,
		Size:   int64(len(artData)),
	}); err != nil {
		t.Fatalf("写入测试制品失败: %v", err)
	}
	bigText := "@worker-1 请处理大载荷\n" + strings.Repeat("详细日志内容用于触发自动溢出 Spill 到对象柜。\n", 120)
	spilledPost, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@worker-1",
		"text": bigText,
		"refs": []string{artURI},
	})
	if isErr {
		t.Fatalf("发送大载荷 @worker-1 失败: %s", errMsg)
	}
	spilledSeq := int64(spilledPost["seq"].(float64))
	spilledURI := spilledPost["spilled_uri"].(string)

	waitUntil(t, 2*time.Second, "worker-1 收到 @worker-1 紧凑投递帧", func() bool {
		return len(getTurns("worker-1")) == 2
	})
	w1Turn2 := getTurns("worker-1")[1]
	for _, want := range []string{
		fmt.Sprintf("#%d", spilledSeq),
		"coordinator:",
		"spilled_uri: " + spilledURI,
		"links:",
		"refs: " + artURI,
	} {
		if !strings.Contains(w1Turn2, want) {
			t.Fatalf("投递帧缺少关键字段 %q:\n%s", want, w1Turn2)
		}
	}
	waitUntil(t, 2*time.Second, "worker-1 回合 2 结束回到 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "worker-1")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	// 组前缀 @worker 必须同时命中 worker-1 与 worker-2。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@worker",
		"text": "@worker 组前缀同步通知",
	})
	if isErr {
		t.Fatalf("发送 @worker 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "worker-1 与 worker-2 均收到 @worker 组前缀推送", func() bool {
		return len(getTurns("worker-1")) == 3 && len(getTurns("worker-2")) == 2
	})
	waitUntil(t, 2*time.Second, "worker-1/worker-2 均回到 waiting", func() bool {
		a1, e1 := rt.Store().GetAgent(context.Background(), swarmID, "worker-1")
		a2, e2 := rt.Store().GetAgent(context.Background(), swarmID, "worker-2")
		return e1 == nil && e2 == nil && a1.State == core.AgentStateWaiting && a2.State == core.AgentStateWaiting
	})

	// DM 通道 dm:worker-2 以规范键 dm:coordinator:worker-2 落盘，仅投递给 worker-2 且携带 [ch:dm:coordinator:worker-2]。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "dm:worker-2",
		"text": "私聊指令不带 @ 符号",
	})
	if isErr {
		t.Fatalf("发送 dm:worker-2 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "worker-2 收到 dm:worker-2 推送", func() bool {
		return len(getTurns("worker-2")) == 3
	})
	if !strings.Contains(getTurns("worker-2")[2], "[ch:dm:coordinator:worker-2]") {
		t.Fatalf("DM 投递帧缺少规范双向通道标记:\n%s", getTurns("worker-2")[2])
	}
	waitUntil(t, 2*time.Second, "worker-2 回到 waiting", func() bool {
		a2, err := rt.Store().GetAgent(context.Background(), swarmID, "worker-2")
		return err == nil && a2.State == core.AgentStateWaiting
	})

	// worker-1 发 @all：仅 worker-2 收到，worker-1 本人不自收。
	w1Headers := map[string]string{mcp.HeaderSwarm: swarmID, mcp.HeaderAgent: "worker-1", mcp.HeaderRole: "worker"}
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w1Headers, "post", map[string]any{
		"to":   "@all",
		"text": "@all 来自 worker-1 的全体通知",
	})
	if isErr {
		t.Fatalf("worker-1 发 @all 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "worker-2 收到 @all 推送", func() bool {
		return len(getTurns("worker-2")) == 4
	})
	time.Sleep(50 * time.Millisecond)
	if len(getTurns("worker-1")) != 3 {
		t.Fatalf("发送者 worker-1 不得收到自己的 @all 推送，实际回合数=%d", len(getTurns("worker-1")))
	}

	// ---------- 场景 3：working 态多条 @mention 排队合批，TurnDone 后合并为 1 条批量帧 ----------
	gateBusy1 := setTurnGate("w-busy", 1)
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-busy",
		"workspace": "inherit",
		"brief":     "长回合忙碌成员",
	})
	if isErr {
		t.Fatalf("派生 w-busy 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "w-busy 进入回合 1", func() bool {
		return len(getTurns("w-busy")) == 1
	})

	// 在回合 1 仍为 working 时连续投递 3 条命中消息。
	for _, item := range []map[string]any{
		{"to": "@w-busy", "text": "@w-busy 排队消息-1"},
		{"to": "@all", "text": "@all 排队消息-2"},
		{"to": "dm:w-busy", "text": "排队消息-3"},
	} {
		if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", item); isErr {
			t.Fatalf("发送排队消息失败: %s", errMsg)
		}
	}
	time.Sleep(60 * time.Millisecond)
	if len(getTurns("w-busy")) != 1 {
		t.Fatalf("w-busy 处于 working 时严禁并发下发 SendTurn，实际回合数=%d", len(getTurns("w-busy")))
	}

	// 放行回合 1 -> TurnDone 转入 waiting -> 3 条排队消息必须合并为 1 条批量帧推送。
	gateBusy1 <- nil
	waitUntil(t, 2*time.Second, "w-busy 回合 1 结束后收到合并批量帧", func() bool {
		return len(getTurns("w-busy")) == 2
	})
	time.Sleep(80 * time.Millisecond)
	busyTurns := getTurns("w-busy")
	if len(busyTurns) != 2 {
		t.Fatalf("3 条排队消息必须合并为 1 条批量 SendTurn（总回合数=2），实际=%d", len(busyTurns))
	}
	batchPrompt := busyTurns[1]
	idx1 := strings.Index(batchPrompt, "排队消息-1")
	idx2 := strings.Index(batchPrompt, "排队消息-2")
	idx3 := strings.Index(batchPrompt, "排队消息-3")
	if idx1 < 0 || idx2 < 0 || idx3 < 0 || !(idx1 < idx2 && idx2 < idx3) {
		t.Fatalf("批量投递帧缺少消息或顺序错误:\n%s", batchPrompt)
	}

	// ---------- 场景 4：IsWaiting == true（正阻塞在 MCP wait）时绝对跳过 SendTurn（零双投递） ----------
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-wait",
		"workspace": "inherit",
		"brief":     "测试 IsWaiting 防双投递",
	})
	if isErr {
		t.Fatalf("派生 w-wait 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "w-wait 首回合完成进入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-wait")
		return err == nil && ag.State == core.AgentStateWaiting
	})
	headBeforeWait, err := rt.Store().HeadSeq(context.Background(), swarmID)
	if err != nil {
		t.Fatalf("读取 HeadSeq 失败: %v", err)
	}

	waitResultCh := make(chan map[string]any, 1)
	go func() {
		res, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "w-wait",
			mcp.HeaderRole:  "worker",
		}, "wait", map[string]any{
			"since":         headBeforeWait,
			"mentions_only": true,
		})
		if isErr {
			waitResultCh <- map[string]any{"_error": msg}
			return
		}
		waitResultCh <- res
	}()

	waitUntil(t, 2*time.Second, "等待 Engine.IsWaiting(w-wait) 变为 true", func() bool {
		return rt.Engine().IsWaiting(swarmID, "w-wait")
	})

	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@w-wait",
		"text": "@w-wait 此消息只能唤醒 wait，严禁重复 SendTurn",
	})
	if isErr {
		t.Fatalf("发送 @w-wait 失败: %s", errMsg)
	}

	select {
	case wRes := <-waitResultCh:
		if e, bad := wRes["_error"].(string); bad {
			t.Fatalf("w-wait HTTP wait 返回错误: %s", e)
		}
		if wRes["status"] != "events" {
			t.Fatalf("w-wait wait 必须被即时唤醒返回 events，实际: %+v", wRes)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("w-wait MCP wait 超时未唤醒")
	}

	time.Sleep(120 * time.Millisecond)
	if got := len(getTurns("w-wait")); got != 1 {
		t.Fatalf("IsWaiting==true 时发生双投递！期望仅首回合 1 次 SendTurn，实际 %d 次: %+v", got, getTurns("w-wait"))
	}

	// 关闭测试辅助协程与 Runtime，校验零协程泄漏。
	close(stateStop)
	unsubBus()
	<-stateDone

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("Runtime.Close 失败: %v", err)
	}
	httpClient.CloseIdleConnections()

	waitUntil(t, 3*time.Second, "验证含 deliveryPump 的 Runtime.Close 零协程泄漏", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+2
	})
}

// TestRound1P12DebateContextRefsExpansion 验证 P1-2：
// defaultDebateRunner 真实从 Store 读取 artifact://、msg://（含 Spill 展开）、mem:// 并内联进只读盲评提示词，
// 超 8 KiB 按 UTF-8 安全边界截断并标注完整长度，缺失引用显式注明。
func TestRound1P12DebateContextRefsExpansion(t *testing.T) {
	var (
		promptMu sync.Mutex
		prompts  = make(map[string]string)
	)
	mockRunner := NewMockBridgeRunner(
		WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "codex", Available: true},
		}),
		WithMockTurnHandler(func(_ context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			if strings.HasPrefix(handle.AgentID, "debp-") {
				promptMu.Lock()
				prompts[handle.Harness] = req.Prompt
				promptMu.Unlock()
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "seen-refs-ok"})
			}
			return nil
		}),
	)

	workDir := t.TempDir()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	ctx := context.Background()
	startRaw, err := rt.Engine().InvokeTool(ctx, mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
		WorkDir:   workDir,
	}, "nerv", json.RawMessage(`{"action":"start","title":"P1-2 盲评引用展开测试"}`))
	if err != nil {
		t.Fatalf("启动蜂群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	// 1. Canary artifact。
	canaryBody := []byte("CANARY_SECRET_TOKEN=BLIND_DEBATE_CANARY_42\n设计约束：零双脑。\n")
	canarySum := sha256.Sum256(canaryBody)
	canarySHA := hex.EncodeToString(canarySum[:])
	canaryURI := core.ArtifactURI(canarySHA)
	if _, err := rt.Store().PutArtifact(ctx, core.Artifact{
		SHA256:      canarySHA,
		URI:         canaryURI,
		SwarmID:     swarmID,
		Filename:    "canary.txt",
		ContentType: "text/plain",
		Size:        int64(len(canaryBody)),
		Data:        canaryBody,
	}); err != nil {
		t.Fatalf("写入 canary artifact 失败: %v", err)
	}

	// 2. 超 8 KiB 中文 artifact，验证 UTF-8 安全截断并标注完整长度。
	largeCJK := strings.Repeat("中文截断边界验证材料。", 400) // ~13200 bytes > 8192
	largeSum := sha256.Sum256([]byte(largeCJK))
	largeSHA := hex.EncodeToString(largeSum[:])
	largeURI := core.ArtifactURI(largeSHA)
	if _, err := rt.Store().PutArtifact(ctx, core.Artifact{
		SHA256:   largeSHA,
		URI:      largeURI,
		SwarmID:  swarmID,
		Filename: "large_cjk.txt",
		Size:     int64(len(largeCJK)),
		Data:     []byte(largeCJK),
	}); err != nil {
		t.Fatalf("写入大中文 artifact 失败: %v", err)
	}

	// 3. msg://<seq>（带溢出 Spill 的消息，验证展开真实全文）。
	spilledMsgBody := "MSG_REF_HEAD_TOKEN\n" + strings.Repeat("消息正文填充行。\n", 200) + "MSG_REF_TAIL_TOKEN"
	spilledSum := sha256.Sum256([]byte(spilledMsgBody))
	spilledSHA := hex.EncodeToString(spilledSum[:])
	spilledArtURI := core.ArtifactURI(spilledSHA)
	if _, err := rt.Store().PutArtifact(ctx, core.Artifact{
		SHA256:  spilledSHA,
		URI:     spilledArtURI,
		SwarmID: swarmID,
		Size:    int64(len(spilledMsgBody)),
		Data:    []byte(spilledMsgBody),
	}); err != nil {
		t.Fatalf("写入消息溢出对象失败: %v", err)
	}
	savedMsg, err := rt.Store().AppendMessage(ctx, core.Message{
		SwarmID:    swarmID,
		Channel:    "design",
		SenderName: "architect",
		Text:       "摘要",
		SpilledURI: spilledArtURI,
	})
	if err != nil {
		t.Fatalf("写入测试消息失败: %v", err)
	}
	msgURI := fmt.Sprintf("msg://%d", savedMsg.Seq)

	// 4. mem://<id>。
	memEntry, err := rt.Store().AddMemory(ctx, core.MemoryEntry{
		ID:         "mem-p12-canary",
		ProjectID:  mcp.ProjectIDForWorkDir(workDir),
		SwarmID:    swarmID,
		Author:     "coordinator",
		Note:       "MEMORY_CANARY_NOTE: 统一使用零头归因路径",
		SourceRefs: []string{msgURI},
	})
	if err != nil {
		t.Fatalf("写入测试活记忆失败: %v", err)
	}
	memURI := core.MemoryURI(memEntry.ID)

	missingArtURI := core.ArtifactURI(strings.Repeat("a", 64))
	missingMsgURI := "msg://999999"
	missingMemURI := "mem://does-not-exist"

	rawArgs, _ := json.Marshal(map[string]any{
		"topic":        "验证 context_refs 真实内联展开",
		"participants": []string{"claude", "codex"},
		"blind":        true,
		"rounds":       1,
		"context_refs": []string{canaryURI, largeURI, msgURI, memURI, missingArtURI, missingMsgURI, missingMemURI},
	})
	_, err = rt.Engine().InvokeTool(ctx, mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
	}, "debate", rawArgs)
	if err != nil {
		t.Fatalf("发起 debate 失败: %v", err)
	}

	waitUntil(t, 5*time.Second, "等待两位盲评审员拿到展开后的 Prompt", func() bool {
		promptMu.Lock()
		defer promptMu.Unlock()
		return len(prompts) == 2
	})

	promptMu.Lock()
	defer promptMu.Unlock()
	for harness, p := range prompts {
		if !utf8.ValidString(p) {
			t.Fatalf("%s 盲评 Prompt 截断破坏了 UTF-8 编码", harness)
		}
		for _, want := range []string{
			"CANARY_SECRET_TOKEN=BLIND_DEBATE_CANARY_42",
			"中文截断边界验证材料。",
			fmt.Sprintf("共 %d 字节", len(largeCJK)),
			"已截断",
			"MSG_REF_HEAD_TOKEN",
			"MSG_REF_TAIL_TOKEN",
			"MEMORY_CANARY_NOTE: 统一使用零头归因路径",
			"[缺失:",
			missingMsgURI,
			missingMemURI,
		} {
			if !strings.Contains(p, want) {
				t.Fatalf("%s 盲评 Prompt 缺少预期展开内容 %q:\n%s", harness, want, p)
			}
		}
	}
}

// TestRound1P04bHarnessEnvPassthrough 验证 P0-4b：
// app.Config.HarnessEnv 与 CustomLaunchers 透传给 launcher.Config，真实子进程可见 Set 变量、移除 Unset 变量且强制包含回环 NO_PROXY。
func TestRound1P04bHarnessEnvPassthrough(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制路径失败: %v", err)
	}
	t.Setenv("NERV_P04B_UNSET_VAR", "must-be-removed")

	repoDir := initTempGitRepo(t)
	rt, err := app.New(context.Background(), app.Config{
		DataDir:        t.TempDir(),
		WorkDir:        repoDir,
		ListenAddr:     "127.0.0.1:0",
		DefaultHarness: "custom-env",
		LauncherConfig: launcher.Config{
			ExtraEnv: map[string]string{
				envAppTestLauncherWorker: "1",
				"NERV_P04B_ECHO_ENV":     "1",
			},
		},
		CustomLaunchers: map[string]launcher.CustomSpec{
			"custom-env": {
				Command:   exe,
				Args:      []string{"--mcp-url", "{{mcp_url}}", "--work-dir", "{{work_dir}}", "--prompt", "{{prompt}}"},
				ProbeArgs: []string{"--version"},
			},
		},
		HarnessEnv: map[string]launcher.HarnessEnvSpec{
			"custom-env": {
				Set:   map[string]string{"NERV_P04B_TEST_VAR": "injected-via-app-config"},
				Unset: []string{"NERV_P04B_UNSET_VAR"},
			},
		},
	})
	if err != nil {
		t.Fatalf("初始化带 HarnessEnv 的 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	startRaw, err := rt.Engine().InvokeTool(context.Background(), mcp.CallContext{
		Role:      mcp.RolePreSwarm,
		AgentName: "coordinator",
		WorkDir:   repoDir,
	}, "nerv", json.RawMessage(`{"action":"start","title":"P0-4b HarnessEnv 透传测试"}`))
	if err != nil {
		t.Fatalf("启动蜂群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	_, err = rt.Engine().InvokeTool(context.Background(), mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
	}, "agent", json.RawMessage(`{"action":"spawn","name":"env-worker","harness":"custom-env","brief":"回显子进程环境变量"}`))
	if err != nil {
		t.Fatalf("派生 env-worker 失败: %v", err)
	}

	var reportText string
	waitUntil(t, 10*time.Second, "等待 env-worker 上报环境变量探针结果", func() bool {
		msgs, mErr := rt.Store().ReadMessages(context.Background(), core.ReadMessagesQuery{SwarmID: swarmID})
		if mErr != nil {
			return false
		}
		for _, m := range msgs.Messages {
			if m.SenderName == "env-worker" && strings.Contains(m.Text, "env_probe ") {
				reportText = m.Text
				return true
			}
		}
		return false
	})

	for _, want := range []string{
		"test=injected-via-app-config",
		"unset_exists=false",
		"127.0.0.1",
		"localhost",
		"::1",
	} {
		if !strings.Contains(reportText, want) {
			t.Fatalf("真实子进程环境变量未正确生效，缺少 %q: %s", want, reportText)
		}
	}
}

// TestRound1P11dFirstAvailableHarnessAndP21TouchedPaths 验证 P1-1d 与 P2-1：
// 1. firstAvailableHarness 优先选真实异构主驱动（claude / codex / antigravity），仅无其他可用时才退回 sdk / acp；
// 2. touched_paths 相对化至 Agent workDir、过滤 workDir 之外的只读配置路径，并消除绝对/相对路径重复记录。
func TestRound1P11dFirstAvailableHarnessAndP21TouchedPaths(t *testing.T) {
	t.Run("P1-1d_firstAvailableHarness_真实主驱动优先去重", func(t *testing.T) {
		cases := []struct {
			name string
			caps []core.HarnessCapability
			want string
		}{
			{
				name: "全池含 acp 与 sdk 时优先 claude",
				caps: []core.HarnessCapability{
					{Name: "acp", Available: true},
					{Name: "antigravity", Available: true},
					{Name: "claude", Available: true},
					{Name: "codex", Available: true},
					{Name: "sdk", Available: true},
				},
				want: "claude",
			},
			{
				name: "无 claude 时优先 codex 而非 acp",
				caps: []core.HarnessCapability{
					{Name: "acp", Available: true},
					{Name: "antigravity", Available: true},
					{Name: "codex", Available: true},
					{Name: "sdk", Available: true},
				},
				want: "codex",
			},
			{
				name: "仅 acp/antigravity/sdk 时优先 antigravity",
				caps: []core.HarnessCapability{
					{Name: "acp", Available: true},
					{Name: "antigravity", Available: true},
					{Name: "sdk", Available: true},
				},
				want: "antigravity",
			},
			{
				name: "无真实主驱动仅剩 acp 时才退回 acp",
				caps: []core.HarnessCapability{
					{Name: "acp", Available: true},
					{Name: "claude", Available: false},
				},
				want: "acp",
			},
			{
				name: "无真实主驱动仅剩 sdk 时才退回 sdk",
				caps: []core.HarnessCapability{
					{Name: "sdk", Available: true},
					{Name: "codex", Available: false},
				},
				want: "sdk",
			},
		}

		httpClient := &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		defer httpClient.CloseIdleConnections()

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rt, err := app.New(context.Background(), app.Config{
					DataDir:    t.TempDir(),
					WorkDir:    t.TempDir(),
					ListenAddr: "127.0.0.1:0",
					Runner:     NewMockBridgeRunner(WithMockHarnesses(tc.caps)),
				})
				if err != nil {
					t.Fatalf("初始化 Runtime 失败: %v", err)
				}
				defer func() {
					closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = rt.Close(closeCtx)
				}()

				var created api.SwarmResponse
				code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
					Title: tc.name,
				}, &created)
				if code != http.StatusCreated {
					t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
				}
				coord, err := rt.Store().GetAgent(context.Background(), created.Swarm.ID, "coordinator")
				if err != nil {
					t.Fatalf("查询 coordinator 失败: %v", err)
				}
				if coord.Harness != tc.want {
					t.Fatalf("firstAvailableHarness 选型错误: got=%q want=%q", coord.Harness, tc.want)
				}
			})
		}
	})

	t.Run("P2-1_touched_paths_相对化去重并过滤工作区外路径", func(t *testing.T) {
		repoDir := initTempGitRepo(t)
		outsideDir := t.TempDir()
		mockRunner := NewMockBridgeRunner()
		rt, err := app.New(context.Background(), app.Config{
			DataDir:         t.TempDir(),
			WorkDir:         repoDir,
			WorktreeBaseDir: t.TempDir(),
			ListenAddr:      "127.0.0.1:0",
			Runner:          mockRunner,
		})
		if err != nil {
			t.Fatalf("初始化 Runtime 失败: %v", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = rt.Close(closeCtx)
		}()

		httpClient := &http.Client{
			Timeout:   5 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		defer httpClient.CloseIdleConnections()

		var created api.SwarmResponse
		code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
			Title:   "P2-1 touched_paths 净化测试",
			WorkDir: repoDir,
		}, &created)
		if code != http.StatusCreated {
			t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
		}
		swarmID := created.Swarm.ID
		coordHeaders := map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "coordinator",
			mcp.HeaderRole:  "coordinator",
		}
		spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
			"action":    "spawn",
			"name":      "w-fp",
			"harness":   "claude",
			"workspace": "worktree",
			"brief":     "修改 worktree 内文件",
		})
		if isErr {
			t.Fatalf("派生 w-fp 失败: %s", errMsg)
		}
		agMap := spawnRes["agents"].([]any)[0].(map[string]any)
		agentID := agMap["agent_id"].(string)
		workDir := agMap["work_dir"].(string)

		waitUntil(t, 2*time.Second, "等待 w-fp 首回合完成", func() bool {
			ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-fp")
			return err == nil && ag.Footprint != nil && ag.Footprint.AgeTurns >= 1
		})

		// 在真实 worktree 写入 probe_ok.txt，模拟 DiffStat 返回相对路径 "probe_ok.txt"。
		probeAbs := filepath.Join(workDir, "probe_ok.txt")
		if err := os.WriteFile(probeAbs, []byte("ok\n"), 0o644); err != nil {
			t.Fatalf("写入 probe_ok.txt 失败: %v", err)
		}

		// 依次注入：绝对工作区内路径、重复相对路径、子目录相对路径、外部配置路径、~ 路径、越界 ../ 路径与工作区目录本身。
		toolEvents := []string{
			fmt.Sprintf(`{"file_path":%q}`, probeAbs),
			`{"path":"./probe_ok.txt"}`,
			`{"target_file":"pkg/sub/a.go"}`,
			fmt.Sprintf(`{"absolute_path":%q}`, filepath.Join(outsideDir, ".gemini", "antigravity-cli", "mcp", "nerv", "tools.json")),
			`{"path":"~/.gemini/antigravity-cli/mcp/nerv/config.json"}`,
			`{"path":"../../etc/passwd"}`,
			fmt.Sprintf(`{"path":%q}`, workDir),
		}
		for _, argsJSON := range toolEvents {
			if err := mockRunner.EmitEvent(agentID, core.RunnerEvent{
				Kind:     core.RunnerEventToolCall,
				ToolName: "Read",
				ToolArgs: argsJSON,
			}); err != nil {
				t.Fatalf("注入 tool_call 失败: %v", err)
			}
		}
		// 注入 TurnDone 触发 DiffStat("probe_ok.txt") 合并。
		if err := mockRunner.EmitEvent(agentID, core.RunnerEvent{
			Kind: core.RunnerEventTurnDone,
		}); err != nil {
			t.Fatalf("注入 TurnDone 失败: %v", err)
		}

		wantPaths := []string{"pkg/sub/a.go", "probe_ok.txt"}
		waitUntil(t, 2*time.Second, "等待 touched_paths 相对化去重落盘", func() bool {
			ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-fp")
			return err == nil && ag.Footprint != nil && ag.Footprint.AgeTurns >= 2 && slices.Equal(ag.Footprint.TouchedPaths, wantPaths)
		})

		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "w-fp")
		if err != nil {
			t.Fatalf("读取 w-fp 失败: %v", err)
		}
		if !slices.Equal(ag.Footprint.TouchedPaths, wantPaths) {
			t.Fatalf("touched_paths 未正确相对化净化: got=%v want=%v", ag.Footprint.TouchedPaths, wantPaths)
		}
	})
}
