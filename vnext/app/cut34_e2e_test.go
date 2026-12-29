package app_test

import (
	"bufio"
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
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nerv-project/nerv/vnext/api"
	"github.com/nerv-project/nerv/vnext/app"
	"github.com/nerv-project/nerv/vnext/arbiter"
	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/driverbridge"
	"github.com/nerv-project/nerv/vnext/mcp"
)

type sseFrame struct {
	ID    string
	Event string
	Data  string
}

type sseStreamReader struct {
	resp   *http.Response
	cancel context.CancelFunc
	events chan sseFrame
	errCh  chan error
}

func openSSEStream(t *testing.T, url, bearerToken string) *sseStreamReader {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		cancel()
		t.Fatalf("构造 SSE 请求失败: %v", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}

	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("连接 SSE 流 %s 失败: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		t.Fatalf("SSE 连接状态码异常: %d (%s)", resp.StatusCode, string(body))
	}

	sr := &sseStreamReader{
		resp:   resp,
		cancel: cancel,
		events: make(chan sseFrame, 64),
		errCh:  make(chan error, 1),
	}

	go func() {
		defer close(sr.events)
		defer resp.Body.Close()
		br := bufio.NewReaderSize(resp.Body, 64*1024)
		var cur sseFrame
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				if !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
					sr.errCh <- err
				}
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if cur.Event != "" || cur.Data != "" {
					sr.events <- cur
					cur = sseFrame{}
				}
				continue
			}
			if strings.HasPrefix(line, ":") {
				continue
			}
			switch {
			case strings.HasPrefix(line, "id:"):
				cur.ID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
			case strings.HasPrefix(line, "event:"):
				cur.Event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				d := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if cur.Data != "" {
					cur.Data += "\n" + d
				} else {
					cur.Data = d
				}
			}
		}
	}()
	return sr
}

func (s *sseStreamReader) close() {
	s.cancel()
	if s.resp != nil && s.resp.Body != nil {
		_ = s.resp.Body.Close()
	}
}

func doAPIJSON(t *testing.T, client *http.Client, method, url, bearerToken string, reqPayload any, respOut any) (int, http.Header, []byte) {
	t.Helper()
	var bodyReader io.Reader
	if reqPayload != nil {
		b, err := json.Marshal(reqPayload)
		if err != nil {
			t.Fatalf("序列化请求体失败: %v", err)
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, bodyReader)
	if err != nil {
		t.Fatalf("构造 HTTP 请求失败: %v", err)
	}
	if reqPayload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("发送 %s %s 失败: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取响应体失败: %v", err)
	}
	if respOut != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := json.Unmarshal(raw, respOut); err != nil {
			t.Fatalf("解析响应 JSON 失败: %v\nraw=%s", err, string(raw))
		}
	}
	return resp.StatusCode, resp.Header, raw
}

// TestCut3ArbiterAndSSEObservationWindowE2E 验证 Cut 3 + 玻璃观察窗完整闭环：
// 真实 SQLiteStore + 真实临时 Git 仓库 + 真实 vnext/arbiter + 真实 vnext/api HTTP/SSE + 真实 HTTP /mcp/arbiter，
// 覆盖 2x Compact + Usage + 3x 同指纹报错 -> 自动拉起异构 Fresh Arbiter -> HTTP /mcp/arbiter verdict(replace_with_ground_truth, snapshot)
// -> 旧进程被杀、未提交代码零丢失快照、diff 入 artifact://、新 Worker 开独立分支、SSE 推送 arbiter 事件、
// GET /v1/swarms/{id} 展示真实 CompactCount/FillRatio 与 arbiter_records，以及 Close() 零协程泄漏。
func TestCut3ArbiterAndSSEObservationWindowE2E(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	repoDir := initTempGitRepo(t)
	dataDir := filepath.Join(t.TempDir(), "cut3-data")
	wtBase := filepath.Join(t.TempDir(), "cut3-wt")

	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer httpClient.CloseIdleConnections()

	var mockRunner *driverbridge.MockBridgeRunner
	var arbiterTurnCount atomic.Int32
	var arbiterErrCh = make(chan error, 4)
	var arbiterToolsCh = make(chan []string, 2)
	var arbiterHarnessCh = make(chan string, 2)

	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, NativeFork: true, Models: []string{"claude-sonnet"}},
			{Name: "codex", Available: true, NativeSteer: true, Models: []string{"gpt-5.3-codex"}},
		}),
		driverbridge.WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			// 查找本次会话的 SpawnRequest，判定是否为受管 Fresh Arbiter。
			var spawnReq *core.SpawnRequest
			for _, sp := range mockRunner.RecordedSpawns() {
				if sp.AgentID == handle.AgentID {
					cp := sp
					spawnReq = &cp
					break
				}
			}
			if spawnReq != nil && spawnReq.Role == core.AgentRoleArbiter {
				turnNum := arbiterTurnCount.Add(1)
				if turnNum > 1 {
					arbiterErrCh <- fmt.Errorf("Fresh Arbiter 被重复下发第 %d 次回合（应仅单次 SendTurn）", turnNum)
					return nil
				}
				if strings.TrimSpace(spawnReq.InitialPrompt) != "" {
					arbiterErrCh <- fmt.Errorf("Fresh Arbiter Spawn 不应携带 InitialPrompt，避免与 SendTurn 重复触发首回合")
					return nil
				}
				if !strings.HasSuffix(spawnReq.MCPEndpointURL, mcp.PathArbiter) {
					arbiterErrCh <- fmt.Errorf("Arbiter MCPEndpointURL 必须以 %s 结尾，实际: %q", mcp.PathArbiter, spawnReq.MCPEndpointURL)
					return nil
				}
				arbiterHarnessCh <- handle.Harness

				headers := map[string]string{
					mcp.HeaderSwarm: spawnReq.SwarmID,
					mcp.HeaderAgent: spawnReq.AgentName,
					mcp.HeaderRole:  "arbiter",
				}
				// 模拟独立子进程发起真实 HTTP 请求（不绑定会被 Kill 立即取消的 turnCtx）。
				rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer rpcCancel()

				// 先验证 /mcp/arbiter 只读 2 工具端点。
				listReq, _ := http.NewRequestWithContext(rpcCtx, http.MethodPost, spawnReq.MCPEndpointURL, bytes.NewReader([]byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)))
				listReq.Header.Set("Content-Type", "application/json")
				for k, v := range headers {
					listReq.Header.Set(k, v)
				}
				if listResp, err := httpClient.Do(listReq); err != nil {
					arbiterErrCh <- fmt.Errorf("Arbiter 查询 /mcp/arbiter tools/list 失败: %w", err)
					return nil
				} else {
					rawList, _ := io.ReadAll(listResp.Body)
					listResp.Body.Close()
					var rf rpcFrame
					var tl struct {
						Tools []struct {
							Name string `json:"name"`
						} `json:"tools"`
					}
					if json.Unmarshal(rawList, &rf) == nil && json.Unmarshal(rf.Result, &tl) == nil {
						var names []string
						for _, item := range tl.Tools {
							names = append(names, item.Name)
						}
						arbiterToolsCh <- names
					}
				}

				// 经真实 HTTP POST /mcp/arbiter 提交 replace_with_ground_truth(snapshot) 裁决。
				callPayload, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      2,
					"method":  "tools/call",
					"params": map[string]any{
						"name": "verdict",
						"arguments": map[string]any{
							"decision":           "replace_with_ground_truth",
							"replace_base":       "snapshot",
							"reason":             "连续 2 次原生 Compact 且同指纹编译报错 3 连撞，保留未提交现场并换血交接",
							"ground_truth_brief": "保留快照中的 feature_wip.go 实现，修复未定义符号并补齐单测",
						},
					},
				})
				vReq, _ := http.NewRequestWithContext(rpcCtx, http.MethodPost, spawnReq.MCPEndpointURL, bytes.NewReader(callPayload))
				vReq.Header.Set("Content-Type", "application/json")
				for k, v := range headers {
					vReq.Header.Set(k, v)
				}
				vResp, err := httpClient.Do(vReq)
				if err != nil {
					arbiterErrCh <- fmt.Errorf("Arbiter 提交 HTTP /mcp/arbiter verdict 失败: %w", err)
					return nil
				}
				vBody, _ := io.ReadAll(vResp.Body)
				vResp.Body.Close()
				if vResp.StatusCode != http.StatusOK || strings.Contains(string(vBody), `"isError":true`) {
					arbiterErrCh <- fmt.Errorf("Arbiter verdict HTTP 响应异常 status=%d body=%s", vResp.StatusCode, string(vBody))
					return nil
				}
				emit(core.RunnerEvent{
					Kind:   core.RunnerEventOutputDelta,
					TurnID: turnID,
					Text:   "verdict submitted via /mcp/arbiter",
				})
				return nil
			}

			emit(core.RunnerEvent{
				Kind:   core.RunnerEventOutputDelta,
				TurnID: turnID,
				Text:   "worker turn ack: " + req.Prompt,
			})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:             dataDir,
		WorkDir:             repoDir,
		WorktreeBaseDir:     wtBase,
		ListenAddr:          "127.0.0.1:0",
		NodeID:              "cut3-node",
		DefaultHarness:      "claude",
		Runner:              mockRunner,
		ArbiterEvalInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("初始化 Cut 3 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	}()

	// 1. 通过真实 HTTP POST /v1/swarms 创建蜂群。
	var createResp api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "实现 Cut 3 动态裁决与观察窗验证",
		WorkDir: repoDir,
	}, &createResp)
	if code != http.StatusCreated || createResp.Swarm.ID == "" {
		t.Fatalf("POST /v1/swarms 失败: status=%d body=%s", code, string(raw))
	}
	swarmID := createResp.Swarm.ID

	// 2. 订阅真实 SSE /v1/swarms/{id}/events 观察流。
	sse := openSSEStream(t, rt.BaseURL()+"/v1/swarms/"+swarmID+"/events", "")
	waitUntil(t, 2*time.Second, "等待 SSE 订阅生效", func() bool {
		return rt.APIServer().ActiveStreams() == 1
	})

	// 3. 通过真实 HTTP /mcp/coordinator 派生带真实 worktree 的 Worker（claude）。
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}
	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "coder-a",
		"harness":   "claude",
		"workspace": "worktree",
		"brief":     "实现核心 feature_wip.go 并确保测试通过",
	})
	if isErr {
		t.Fatalf("派生 coder-a 失败: %s", errMsg)
	}
	agentsArr := spawnRes["agents"].([]any)
	w1Info := agentsArr[0].(map[string]any)
	w1AgentID := w1Info["agent_id"].(string)
	w1WorkDir := w1Info["work_dir"].(string)
	w1Branch := w1Info["worktree_branch"].(string)
	if w1WorkDir == "" || w1Branch == "" {
		t.Fatalf("coder-a 必须分配独立 worktree 目录与分支: %+v", w1Info)
	}

	// 等待首回合完成（AgeTurns == 1），确保后续 3 次失败不会与首回合 TurnDone 交错重置错误连撞。
	waitUntil(t, 3*time.Second, "等待 coder-a 首回合完成", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "coder-a")
		return err == nil && ag.Footprint != nil && ag.Footprint.AgeTurns >= 1
	})

	// 4. 在 coder-a 的真实 worktree 写入未提交代码。
	uncommittedCode := "package demo\n\n// FeatureWIP 是换血前未提交的真实代码现场。\nfunc FeatureWIP() string { return \"preserved-by-arbiter-snapshot\" }\n"
	wipPath := filepath.Join(w1WorkDir, "feature_wip.go")
	if err := os.WriteFile(wipPath, []byte(uncommittedCode), 0o644); err != nil {
		t.Fatalf("向 worktree 写入未提交代码失败: %v", err)
	}

	// 5. 注入 2 次真实 RunnerEventCompacted + RunnerEventUsage + 3 次同指纹报错。
	c1, c2 := 1, 2
	fill := 0.88
	for _, ev := range []core.RunnerEvent{
		{Kind: core.RunnerEventCompacted, CompactCount: &c1},
		{Kind: core.RunnerEventCompacted, CompactCount: &c2},
		{Kind: core.RunnerEventUsage, FillRatio: &fill},
		{Kind: core.RunnerEventTurnFailed, Error: "go test ./... failed: undefined: missingHelperSymbol"},
		{Kind: core.RunnerEventTurnFailed, Error: "go test ./... failed: undefined: missingHelperSymbol"},
		{Kind: core.RunnerEventTurnFailed, Error: "go test ./... failed: undefined: missingHelperSymbol"},
	} {
		if err := mockRunner.EmitEvent(w1AgentID, ev); err != nil {
			t.Fatalf("注入事件 %s 失败: %v", ev.Kind, err)
		}
	}

	// 6. 在 SSE 流中等待最终 arbiter 事件（包含替换后的新成员信息）并校验无 Arbiter 执行错误。
	deadline := time.After(8 * time.Second)
	var receivedArbiterEvents []core.BusEvent
	var finalArbiterEvent *core.BusEvent
	for finalArbiterEvent == nil {
		select {
		case arbErr := <-arbiterErrCh:
			t.Fatalf("受管 Fresh Arbiter HTTP 交互出错: %v", arbErr)
		case sseErr := <-sse.errCh:
			t.Fatalf("SSE 事件流读取异常: %v", sseErr)
		case frame, ok := <-sse.events:
			if !ok {
				t.Fatal("SSE 事件流意外提前关闭")
			}
			if frame.Event != string(core.BusEventArbiter) {
				continue
			}
			var bev core.BusEvent
			if err := json.Unmarshal([]byte(frame.Data), &bev); err != nil {
				t.Fatalf("解析 SSE arbiter 事件失败: %v (data=%s)", err, frame.Data)
			}
			receivedArbiterEvents = append(receivedArbiterEvents, bev)
			if bev.Agent != nil && bev.Agent.Name != "" && bev.Agent.Name != "coder-a" {
				cp := bev
				finalArbiterEvent = &cp
			}
		case <-deadline:
			t.Fatalf("等待 SSE arbiter 换血完成事件超时（已收到 %d 条 arbiter 事件）", len(receivedArbiterEvents))
		}
	}

	// 校验 Fresh Arbiter 严格仅收到 1 次 SendTurn，无重复首回合。
	if gotTurns := arbiterTurnCount.Load(); gotTurns != 1 {
		t.Fatalf("Fresh Arbiter 必须严格仅收到 1 次回合调用，实际: %d", gotTurns)
	}

	// 校验 /mcp/arbiter 只读 2 工具端点与异构驱动选择。
	select {
	case tools := <-arbiterToolsCh:
		slices.Sort(tools)
		if !slices.Equal(tools, []string{"recall", "verdict"}) {
			t.Fatalf("/mcp/arbiter 必须严格仅暴露 [recall verdict]，实际: %v", tools)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未收到 /mcp/arbiter tools/list 验证结果")
	}
	select {
	case arbHarness := <-arbiterHarnessCh:
		if arbHarness == "claude" {
			t.Fatalf("Fresh Arbiter 应优先使用异构驱动而非与目标相同的 claude，实际: %s", arbHarness)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未记录 Arbiter Harness")
	}

	// 7. 校验 GET /v1/swarms/{id} 同时返回真实 CompactCount/FillRatio 与 arbiter_records。
	var detail api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/{id} 失败: status=%d body=%s", code, string(raw))
	}

	var oldAgentView, newAgentView *api.AgentView
	for i := range detail.Agents {
		switch detail.Agents[i].Name {
		case "coder-a":
			oldAgentView = &detail.Agents[i]
		case "coder-a-r1":
			newAgentView = &detail.Agents[i]
		}
	}
	if oldAgentView == nil {
		t.Fatalf("GET /v1/swarms/{id} 缺少旧成员 coder-a: %+v", detail.Agents)
	}
	if newAgentView == nil {
		t.Fatalf("GET /v1/swarms/{id} 缺少换血新成员 coder-a-r1: %+v", detail.Agents)
	}

	// 校验旧成员已杀、真实 CompactCount=2、FillRatio=0.88 且底层进程已终止。
	if oldAgentView.State != core.AgentStateKilled {
		t.Fatalf("旧成员 coder-a 状态必须为 killed，实际: %s", oldAgentView.State)
	}
	if oldAgentView.Footprint == nil || oldAgentView.Footprint.CompactCount == nil || *oldAgentView.Footprint.CompactCount != 2 {
		t.Fatalf("旧成员必须展示真实 CompactCount=2，实际: %+v", oldAgentView.Footprint)
	}
	if oldAgentView.Footprint.FillRatio == nil || *oldAgentView.Footprint.FillRatio != 0.88 {
		t.Fatalf("旧成员必须展示真实 FillRatio=0.88，实际: %+v", oldAgentView.Footprint)
	}
	if err := mockRunner.EmitEvent(w1AgentID, core.RunnerEvent{Kind: core.RunnerEventOutputDelta, Text: "ping"}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("旧进程应已被 Kill 回收，实际 EmitEvent err=%v", err)
	}

	// 校验新干净 Worker 开出独立新 worktree 分支、未提交代码零丢失、且未伪造 CompactCount/FillRatio。
	if newAgentView.State != core.AgentStateWorking {
		t.Fatalf("换血新成员 coder-a-r1 状态必须为 working，实际: %s", newAgentView.State)
	}
	if newAgentView.WorktreeBranch == "" || newAgentView.WorktreeBranch == w1Branch {
		t.Fatalf("新成员必须开出独立新 worktree 分支，old=%q new=%q", w1Branch, newAgentView.WorktreeBranch)
	}
	if newAgentView.ForkFrom != "coder-a" || newAgentView.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("新成员换血谱系不正确: fork_from=%q fork_mode=%q", newAgentView.ForkFrom, newAgentView.ForkMode)
	}
	if newAgentView.Footprint == nil || newAgentView.Footprint.CompactCount != nil || newAgentView.Footprint.FillRatio != nil {
		t.Fatalf("未收到原生压缩/用量事件的新成员严禁伪造 CompactCount/FillRatio: %+v", newAgentView.Footprint)
	}
	preservedBytes, err := os.ReadFile(filepath.Join(newAgentView.WorkDir, "feature_wip.go"))
	if err != nil {
		t.Fatalf("新 worktree 目录缺少快照保护的 feature_wip.go: %v", err)
	}
	if string(preservedBytes) != uncommittedCode {
		t.Fatalf("未提交代码内容不一致:\ngot:  %q\nwant: %q", string(preservedBytes), uncommittedCode)
	}

	// 校验 arbiter_records 与 snapshot diff artifact:// 落盘可经 GET /v1/artifacts/{sha256} 读回。
	if len(detail.ArbiterRecords) == 0 {
		t.Fatalf("GET /v1/swarms/{id} 必须返回 arbiter_records，实际为空")
	}
	rec := detail.ArbiterRecords[0]
	if rec.AgentName != "coder-a" || rec.ReplacementAgent != "coder-a-r1" ||
		rec.Verdict.Decision != core.ArbiterDecisionReplaceWithGroundTruth ||
		rec.Verdict.ReplaceBase != core.ReplaceBaseSnapshot {
		t.Fatalf("arbiter_records 裁决摘要不匹配: %+v", rec)
	}
	if !strings.HasPrefix(rec.SnapshotArtifact, "artifact://") {
		t.Fatalf("arbiter_records 必须记录快照 diff artifact:// URI，实际: %+v", rec)
	}
	shaHex, err := core.ParseArtifactURI(rec.SnapshotArtifact)
	if err != nil {
		t.Fatalf("解析快照 artifact URI 失败: %v", err)
	}
	artCode, _, diffBody := doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/artifacts/"+shaHex, "", nil, nil)
	if artCode != http.StatusOK {
		t.Fatalf("GET /v1/artifacts/%s 失败: status=%d body=%s", shaHex, artCode, string(diffBody))
	}
	if !strings.Contains(string(diffBody), "feature_wip.go") || !strings.Contains(string(diffBody), "preserved-by-arbiter-snapshot") {
		t.Fatalf("快照 diff 制品内容缺少未提交代码变更:\n%s", string(diffBody))
	}

	// 额外校验：底层 arbiter.Engine 记录的 SnapshotCommit 真实存在于 Git 仓库中。
	rawRecords := rt.Arbiter().Records(swarmID)
	if len(rawRecords) == 0 || rawRecords[0].SnapshotCommit == "" {
		t.Fatalf("arbiter.Engine 应记录真实 SnapshotCommit: %+v", rawRecords)
	}
	gitShow := exec.Command("git", "-C", repoDir, "show", rawRecords[0].SnapshotCommit+":feature_wip.go")
	if out, err := gitShow.CombinedOutput(); err != nil || string(out) != uncommittedCode {
		t.Fatalf("Git 快照提交 %s 校验失败: err=%v out=%q", rawRecords[0].SnapshotCommit, err, string(out))
	}

	// 8. 不主动关闭 SSE，直接调用 Runtime.Close() 验证活跃 SSE 自动优雅退出且零 goroutine 泄漏。
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("Runtime.Close 失败: %v", err)
	}
	sse.close()

	waitUntil(t, 3*time.Second, "等待 SSE 活跃流归零", func() bool {
		return rt.APIServer().ActiveStreams() == 0
	})
	httpClient.CloseIdleConnections()
	waitUntil(t, 3*time.Second, "验证 Cut 3 Runtime.Close 零 goroutine 泄漏", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+2
	})
}

// TestCut4MultiNodePoolChatAndAuthE2E 验证 Cut 4 完整多机算力池、单对话 /chat、可插拔 TokenAuth 与跨机对象传输闭环：
// 进程内真实启动 node-hub(claude) 与 node-leaf(codex)，经嵌入式 NATS/LeafNode TCP 互联 + TokenAuth，
// 验证 401/200 鉴权与 2 节点发现、POST /v1/swarms/{id}/chat + SSE 广播、codex 透明路由至 node-leaf 执行并写入
// artifact://<sha256>、node-hub 经 GET /v1/artifacts/{sha256}（TransparentStore）跨机拉取 + SHA-256 校验 + 本地缓存，
// 以及双节点优雅 Close() 零泄漏。
func TestCut4MultiNodePoolChatAndAuthE2E(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	const (
		apiToken  = "cut4-bearer-secret-token"
		poolToken = "cut4-mesh-pool-token"
	)

	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer httpClient.CloseIdleConnections()

	// 1. 启动 Hub 节点（仅具备 claude 能力）。
	hubRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, NativeFork: true, Models: []string{"claude-sonnet"}},
		}),
	)
	hubWorkDir := t.TempDir()
	hubRT, err := app.New(context.Background(), app.Config{
		DataDir:              filepath.Join(t.TempDir(), "hub-data"),
		WorkDir:              hubWorkDir,
		ListenAddr:           "127.0.0.1:0",
		NodeID:               "node-hub",
		DefaultHarness:       "claude",
		Runner:               hubRunner,
		AuthToken:            apiToken,
		CORSAllowOrigin:      "http://localhost:5173",
		PoolMode:             "hub",
		LeafListenAddr:       "127.0.0.1:0",
		PoolToken:            poolToken,
		PoolAnnounceInterval: 200 * time.Millisecond,
		PoolNodeTTL:          3 * time.Second,
	})
	if err != nil {
		t.Fatalf("启动 Hub Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hubRT.Close(closeCtx)
	}()

	if hubRT.LeafURL() == "" {
		t.Fatal("Hub 模式必须返回有效的 LeafURL")
	}

	// 2. 启动 Leaf 节点（仅具备 codex 能力），其受管 Worker 执行回合时在 node-leaf 本地写入真实 artifact://<sha256>。
	remoteArtifactPayload := []byte("cross-node-codex-output: verified-via-transparent-store-sha256\nline2=ok\n")
	wantSum := sha256.Sum256(remoteArtifactPayload)
	wantSHA := hex.EncodeToString(wantSum[:])
	wantURI := core.ArtifactURI(wantSHA)

	var leafRTPtr atomic.Pointer[app.Runtime]
	artifactWrittenCh := make(chan string, 2)

	leafRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "codex", Available: true, NativeSteer: true, Models: []string{"gpt-5.3-codex"}},
		}),
		driverbridge.WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			lrt := leafRTPtr.Load()
			if lrt == nil {
				return errors.New("leaf Runtime 尚未绑定")
			}
			art, putErr := lrt.Store().PutArtifact(ctx, core.Artifact{
				SHA256:      wantSHA,
				URI:         wantURI,
				ContentType: "text/plain; charset=utf-8",
				Filename:    "codex-remote-report.txt",
				Size:        int64(len(remoteArtifactPayload)),
				Data:        remoteArtifactPayload,
				CreatedAt:   time.Now().UTC(),
			})
			if putErr != nil {
				return fmt.Errorf("node-leaf 写入远端制品失败: %w", putErr)
			}
			select {
			case artifactWrittenCh <- art.URI:
			default:
			}
			emit(core.RunnerEvent{
				Kind:   core.RunnerEventOutputDelta,
				TurnID: turnID,
				Text:   "codex executed on node-leaf, artifact=" + art.URI,
			})
			return nil
		}),
	)

	leafRT, err := app.New(context.Background(), app.Config{
		DataDir:              filepath.Join(t.TempDir(), "leaf-data"),
		WorkDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NodeID:               "node-leaf",
		DefaultHarness:       "codex",
		Runner:               leafRunner,
		AuthToken:            apiToken,
		PoolMode:             "leaf",
		HubURL:               hubRT.LeafURL(),
		PoolToken:            poolToken,
		PoolAnnounceInterval: 200 * time.Millisecond,
		PoolNodeTTL:          3 * time.Second,
	})
	if err != nil {
		t.Fatalf("启动 Leaf Runtime 失败: %v", err)
	}
	leafRTPtr.Store(leafRT)
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = leafRT.Close(closeCtx)
	}()

	// 3. 校验 TokenAuth：无 Token 与错误 Token 访问 /v1/status 均返回 401。
	unauthCode, _, _ := doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/status", "", nil, nil)
	if unauthCode != http.StatusUnauthorized {
		t.Fatalf("无 Token 访问 /v1/status 应返回 401，实际: %d", unauthCode)
	}
	badCode, _, _ := doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/status", "wrong-token", nil, nil)
	if badCode != http.StatusUnauthorized {
		t.Fatalf("错误 Token 访问 /v1/status 应返回 401，实际: %d", badCode)
	}

	// 4. 带 Bearer Token 访问 /v1/status，等待双节点互联并校验返回 2 个在线节点。
	var statusResp api.StatusResponse
	waitUntil(t, 5*time.Second, "等待 Hub 发现 node-leaf 在线节点", func() bool {
		var st api.StatusResponse
		code, _, _ := doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/status", apiToken, nil, &st)
		if code != http.StatusOK || len(st.Nodes) < 2 {
			return false
		}
		onlineCount := 0
		for _, n := range st.Nodes {
			if n.Online {
				onlineCount++
			}
		}
		if onlineCount == 2 {
			statusResp = st
			return true
		}
		return false
	})

	nodeIDs := make([]string, 0, len(statusResp.Nodes))
	for _, n := range statusResp.Nodes {
		nodeIDs = append(nodeIDs, n.NodeID)
	}
	if !slices.Contains(nodeIDs, "node-hub") || !slices.Contains(nodeIDs, "node-leaf") {
		t.Fatalf("/v1/status 返回节点集合不完整: %+v", statusResp.Nodes)
	}

	// 5. 通过 POST /v1/swarms 创建蜂群并校验 CORS 响应头。
	var createResp api.SwarmResponse
	code, hdr, raw := doAPIJSON(t, httpClient, http.MethodPost, hubRT.BaseURL()+"/v1/swarms", apiToken, api.StartSwarmRequest{
		Title:   "Cut 4 多机透明调度与跨机对象传输验证",
		WorkDir: hubWorkDir,
	}, &createResp)
	if code != http.StatusCreated || createResp.Swarm.ID == "" {
		t.Fatalf("POST /v1/swarms 失败: status=%d body=%s", code, string(raw))
	}
	if gotCORS := hdr.Get("Access-Control-Allow-Origin"); gotCORS != "http://localhost:5173" {
		t.Fatalf("CORS Allow-Origin 不匹配: got=%q", gotCORS)
	}
	swarmID := createResp.Swarm.ID

	// 6. 建立带 Bearer Token 的 SSE 连接，测试单对话 POST /v1/swarms/{id}/chat 投递并经 SSE 推送。
	sse := openSSEStream(t, hubRT.BaseURL()+"/v1/swarms/"+swarmID+"/events", apiToken)
	defer sse.close()
	waitUntil(t, 2*time.Second, "等待 Hub SSE 订阅生效", func() bool {
		return hubRT.APIServer().ActiveStreams() == 1
	})

	var chatResp api.ChatResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, hubRT.BaseURL()+"/v1/swarms/"+swarmID+"/chat", apiToken, api.ChatRequest{
		Text: "请把 codex 专项任务委派给远端算力节点执行",
	}, &chatResp)
	if code != http.StatusCreated || chatResp.Message.Seq == 0 {
		t.Fatalf("POST /v1/swarms/{id}/chat 失败: status=%d body=%s", code, string(raw))
	}
	if !slices.Contains(chatResp.Message.Mentions, "coordinator") {
		t.Fatalf("人类主对话指令必须自动唤醒 coordinator，实际 mentions=%v", chatResp.Message.Mentions)
	}

	// 验证 SSE 实时收到人类主对话 message 事件。
	chatDeadline := time.After(3 * time.Second)
	gotChatSSE := false
	for !gotChatSSE {
		select {
		case sseErr := <-sse.errCh:
			t.Fatalf("Hub SSE 读取失败: %v", sseErr)
		case frame, ok := <-sse.events:
			if !ok {
				t.Fatal("Hub SSE 意外关闭")
			}
			if frame.Event != string(core.BusEventMessage) {
				continue
			}
			var bev core.BusEvent
			if err := json.Unmarshal([]byte(frame.Data), &bev); err == nil &&
				bev.Message != nil && bev.Message.Seq == chatResp.Message.Seq {
				gotChatSSE = true
			}
		case <-chatDeadline:
			t.Fatal("等待 SSE 推送人类主对话消息超时")
		}
	}

	// 7. 通过真实 HTTP /mcp/coordinator 验证 agent(pool) 返回 2 个节点，并派生 codex Worker 透明路由至 node-leaf。
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
		"Authorization": "Bearer " + apiToken,
	}
	poolRes, isErr, errMsg := httpCallTool(t, httpClient, hubRT.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "pool",
	})
	if isErr {
		t.Fatalf("MCP agent(pool) 失败: %s", errMsg)
	}
	poolNodesRaw := poolRes["nodes"].([]any)
	if len(poolNodesRaw) != 2 {
		t.Fatalf("MCP agent(pool) 应返回 2 个在线节点，实际: %+v", poolNodesRaw)
	}

	remoteSpawnRes, isErr, errMsg := httpCallTool(t, httpClient, hubRT.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "remote-codex",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "在远端 codex 节点生成制品并汇报",
	})
	if isErr {
		t.Fatalf("在 node-hub 派生 codex Worker 失败: %s", errMsg)
	}
	remoteAgents := remoteSpawnRes["agents"].([]any)
	if len(remoteAgents) != 1 || remoteAgents[0].(map[string]any)["node_id"] != "node-leaf" {
		t.Fatalf("跨机自动调度后 agent(spawn) 回包必须如实返回落地节点 node-leaf，实际: %+v", remoteSpawnRes)
	}

	// 等待远端 node-leaf 的 codex Worker 执行完毕并落盘 artifact。
	select {
	case uri := <-artifactWrittenCh:
		if uri != wantURI {
			t.Fatalf("远端写入制品 URI 不匹配: got=%s want=%s", uri, wantURI)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("等待 node-leaf 执行 codex Worker 并写入 artifact 超时")
	}

	// 校验透明路由：hubRunner 零本地执行，leafRunner 实际执行了 remote-codex，且 GET /v1/swarms/{id} 诚实标明 node_id=node-leaf。
	if len(hubRunner.RecordedSpawns()) != 0 {
		t.Fatalf("node-hub 不支持 codex，不应在本地派生会话，实际: %+v", hubRunner.RecordedSpawns())
	}
	if len(leafRunner.RecordedSpawns()) != 1 || leafRunner.RecordedSpawns()[0].AgentName != "remote-codex" {
		t.Fatalf("remote-codex 必须透明路由至 node-leaf 执行，实际: %+v", leafRunner.RecordedSpawns())
	}
	var detail api.SwarmDetailResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/swarms/"+swarmID, apiToken, nil, &detail)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/{id} 失败: status=%d body=%s", code, string(raw))
	}
	foundRemoteNode := false
	for _, a := range detail.Agents {
		if a.Name == "remote-codex" && a.NodeID == "node-leaf" {
			foundRemoteNode = true
			break
		}
	}
	if !foundRemoteNode {
		t.Fatalf("GET /v1/swarms/{id} 应标明 remote-codex 实际运行于 node-leaf: %+v", detail.Agents)
	}

	// 校验内部对象端点受 PoolToken 保护（无令牌返回 401）。
	intCode, _, _ := doAPIJSON(t, httpClient, http.MethodGet, leafRT.BaseURL()+"/v1/internal/artifacts/"+wantSHA, "", nil, nil)
	if intCode != http.StatusUnauthorized {
		t.Fatalf("无 PoolToken 访问 /v1/internal/artifacts/{sha256} 应返回 401，实际: %d", intCode)
	}

	// 8. 在 node-hub 经 GET /v1/artifacts/{sha256} 透明跨机拉取 + SHA-256 校验 + 本地缓存，读回完整原始内容。
	artCode, artHdr, artBody := doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/artifacts/"+wantSHA, apiToken, nil, nil)
	if artCode != http.StatusOK {
		t.Fatalf("node-hub GET /v1/artifacts/%s 跨机拉取失败: status=%d body=%s", wantSHA, artCode, string(artBody))
	}
	if !bytes.Equal(artBody, remoteArtifactPayload) {
		t.Fatalf("跨机拉取制品内容不一致:\ngot:  %q\nwant: %q", string(artBody), string(remoteArtifactPayload))
	}
	if artHdr.Get("X-Nerv-Artifact-SHA256") != wantSHA {
		t.Fatalf("制品响应头 SHA-256 不匹配: got=%q want=%q", artHdr.Get("X-Nerv-Artifact-SHA256"), wantSHA)
	}

	// 9. 先关闭 node-leaf，再从 node-hub 读取同一 artifact 证明已落盘缓存至 node-hub 本地 SQLite。
	leafCloseCtx, leafCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := leafRT.Close(leafCloseCtx); err != nil {
		leafCancel()
		t.Fatalf("关闭 node-leaf 失败: %v", err)
	}
	leafCancel()

	cachedCode, _, cachedBody := doAPIJSON(t, httpClient, http.MethodGet, hubRT.BaseURL()+"/v1/artifacts/"+wantSHA, apiToken, nil, nil)
	if cachedCode != http.StatusOK || !bytes.Equal(cachedBody, remoteArtifactPayload) {
		t.Fatalf("node-leaf 离线后应命中 node-hub 本地缓存: status=%d body=%q", cachedCode, string(cachedBody))
	}

	// 10. 优雅关闭 node-hub，验证活跃 SSE 流自动关闭且双节点零 goroutine 泄漏。
	hubCloseCtx, hubCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := hubRT.Close(hubCloseCtx); err != nil {
		hubCancel()
		t.Fatalf("关闭 node-hub 失败: %v", err)
	}
	hubCancel()
	sse.close()

	waitUntil(t, 3*time.Second, "等待 Hub SSE 活跃流归零", func() bool {
		return hubRT.APIServer().ActiveStreams() == 0
	})
	httpClient.CloseIdleConnections()
	waitUntil(t, 3*time.Second, "验证双节点 Close 后零 goroutine 泄漏", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+2
	})
}

// TestCut34WiringContracts 校验配置边界快速报错、SwarmController 启停、/v1/messages、/v1/memory 与 post(done=true) 进展联动。
func TestCut34WiringContracts(t *testing.T) {
	// 非法 PoolMode 必须立即报错而非静默回退。
	if _, err := app.New(context.Background(), app.Config{
		DataDir:  t.TempDir(),
		WorkDir:  t.TempDir(),
		PoolMode: "invalid-mode",
		Runner:   driverbridge.NewMockBridgeRunner(),
	}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("非法 PoolMode 应返回 ErrInvalidArgument，实际: %v", err)
	}

	workDir := t.TempDir()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "contract-node",
		Runner:     driverbridge.NewMockBridgeRunner(),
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

	// 创建蜂群并通过 MCP 派生 Worker + 发送带 memory_note 与 done=true 的消息。
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "验证 API 全端点与进展联动",
		WorkDir: workDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	if gotGoal := rt.Arbiter().Monitor().SwarmGoal(swarmID); gotGoal != "验证 API 全端点与进展联动" {
		t.Fatalf("Swarm Goal 应同步登记至 Arbiter Monitor，实际: %q", gotGoal)
	}

	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "helper-a",
		"workspace": "inherit",
		"brief":     "输出一条带活记忆沉淀的完成汇报",
	})
	if isErr {
		t.Fatalf("派生 helper-a 失败: %s", errMsg)
	}

	workerHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "helper-a",
		mcp.HeaderRole:  "worker",
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, workerHeaders, "post", map[string]any{
		"text":        "@coordinator [done] 契约校验完成",
		"done":        true,
		"memory_note": "Cut 3+4 总装配验证完成：API 观察窗与 Arbiter 进展联动通过",
	})
	if isErr {
		t.Fatalf("Worker post(done=true) 失败: %s", errMsg)
	}

	// 验证 GET /v1/swarms/{id}/messages 返回权威 head 且包含完成消息。
	var msgsResp api.MessagesResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID+"/messages", "", nil, &msgsResp)
	if code != http.StatusOK || msgsResp.Head == 0 || len(msgsResp.Messages) == 0 {
		t.Fatalf("GET /v1/swarms/{id}/messages 异常: status=%d resp=%+v raw=%s", code, msgsResp, string(raw))
	}

	// 验证 GET /v1/memory 能命中刚沉淀的项目活记忆。
	projectID := mcp.ProjectIDForWorkDir(workDir)
	var memResp api.MemorySearchResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/memory?project_id="+projectID+"&q=总装配", "", nil, &memResp)
	if code != http.StatusOK || len(memResp.Entries) == 0 {
		t.Fatalf("GET /v1/memory 未命中预期活记忆: status=%d resp=%+v raw=%s", code, memResp, string(raw))
	}

	// 验证 POST /v1/swarms/{id}/stop 停止蜂群并同步停止活跃 Worker。
	var stopped api.SwarmResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/stop", "", nil, &stopped)
	if code != http.StatusOK || stopped.Swarm.Status != core.SwarmStatusStopped {
		t.Fatalf("POST /v1/swarms/{id}/stop 失败: status=%d resp=%+v raw=%s", code, stopped, string(raw))
	}
	if _, tracked := rt.Arbiter().Monitor().AgentSnapshot(swarmID, "helper-a"); tracked {
		t.Fatal("停止蜂群后应从 Arbiter Monitor 取消追踪已停止成员 helper-a")
	}
}

// sigkillOnKillRunner 模拟真实驱动 CloseTerminateOwned 在 Kill 时发出非零 ExitCode + signal:killed 退出事件。
type sigkillOnKillRunner struct {
	*driverbridge.MockBridgeRunner
}

func (r *sigkillOnKillRunner) Kill(ctx context.Context, handle core.SessionHandle) error {
	_ = r.MockBridgeRunner.EmitEvent(handle.AgentID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		AgentID:  handle.AgentID,
		Harness:  handle.Harness,
		ExitCode: 137,
		Error:    "signal:killed",
	})
	return r.MockBridgeRunner.Kill(ctx, handle)
}

// TestBug2KillAndStopSwarmNoZombieArbiter 回归验证：
// 主动 agent(kill) 与 POST /v1/swarms/{id}/stop 在底层发出 ExitCode=137 / signal:killed 时，
// 绝不会在 Arbiter Monitor 中复活僵尸追踪项，更不会误触发 SignalAbnormalExit 拉起 Fresh Arbiter。
func TestBug2KillAndStopSwarmNoZombieArbiter(t *testing.T) {
	mock := driverbridge.NewMockBridgeRunner()
	runner := &sigkillOnKillRunner{MockBridgeRunner: mock}

	var arbiterInvoked atomic.Int32
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "kill-guard-node",
		Runner:     runner,
		ArbiterExecutor: func(_ context.Context, _ arbiter.ArbiterRequest) (core.ArbiterVerdict, error) {
			arbiterInvoked.Add(1)
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "unexpected"}, nil
		},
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
		Title: "验证主动 Kill 与 StopSwarm 不触发异常退出裁判",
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

	// 1. 派生 w-kill 并主动 agent(kill)。
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-kill",
		"workspace": "inherit",
		"brief":     "待主动终止成员",
	})
	if isErr {
		t.Fatalf("派生 w-kill 失败: %s", errMsg)
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "kill",
		"name":   "w-kill",
	})
	if isErr {
		t.Fatalf("主动 kill w-kill 失败: %s", errMsg)
	}

	// 2. 派生 w-stop 并通过 POST /v1/swarms/{id}/stop 停止整个蜂群。
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "w-stop",
		"workspace": "inherit",
		"brief":     "待随蜂群停止成员",
	})
	if isErr {
		t.Fatalf("派生 w-stop 失败: %s", errMsg)
	}
	var stopped api.SwarmResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms/"+swarmID+"/stop", "", nil, &stopped)
	if code != http.StatusOK || stopped.Swarm.Status != core.SwarmStatusStopped {
		t.Fatalf("停止蜂群失败: status=%d body=%s", code, string(raw))
	}

	// 给异步事件通道短暂窗口，确认零僵尸追踪复活、零误触发 Arbiter。
	time.Sleep(80 * time.Millisecond)
	if _, ok := rt.Arbiter().Monitor().AgentSnapshot(swarmID, "w-kill"); ok {
		t.Fatal("主动 kill 的 w-kill 不得在 Monitor 中复活僵尸追踪")
	}
	if _, ok := rt.Arbiter().Monitor().AgentSnapshot(swarmID, "w-stop"); ok {
		t.Fatal("随 StopSwarm 终止的 w-stop 不得在 Monitor 中复活僵尸追踪")
	}
	if invoked := arbiterInvoked.Load(); invoked != 0 {
		t.Fatalf("主动 Kill/StopSwarm 严禁误触发 Fresh Arbiter，实际调用次数: %d", invoked)
	}
	if recs := rt.Arbiter().Records(swarmID); len(recs) != 0 {
		t.Fatalf("主动 Kill/StopSwarm 不得产生裁决记录，实际: %+v", recs)
	}
}

// TestBug3ExplicitNodeRoutingAndErrorContract 回归验证：
// 1. 双节点同构 Harness（均具备 codex）下，MCP agent(spawn, node="node-leaf") 显式命中远端节点而非回落本机，且回包 node_id 如实返回；
// 2. 传入离线/不存在节点 node="missing-node" 在多机与单机模式下均返回 ErrNotFound，绝不静默本机启动；
// 3. fork_from 配合显式 node 同样尊重目标节点并如实回填 node_id。
func TestBug3ExplicitNodeRoutingAndErrorContract(t *testing.T) {
	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer httpClient.CloseIdleConnections()

	sameCodexCap := []core.HarnessCapability{
		{Name: "codex", Available: true, NativeSteer: true, Models: []string{"gpt-5.3-codex"}},
	}
	hubRunner := driverbridge.NewMockBridgeRunner(driverbridge.WithMockHarnesses(sameCodexCap))
	leafRunner := driverbridge.NewMockBridgeRunner(driverbridge.WithMockHarnesses(sameCodexCap))

	hubRT, err := app.New(context.Background(), app.Config{
		DataDir:              filepath.Join(t.TempDir(), "b3-hub"),
		WorkDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NodeID:               "node-hub",
		DefaultHarness:       "codex",
		Runner:               hubRunner,
		PoolMode:             "hub",
		LeafListenAddr:       "127.0.0.1:0",
		PoolAnnounceInterval: 150 * time.Millisecond,
		PoolNodeTTL:          3 * time.Second,
	})
	if err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hubRT.Close(closeCtx)
	}()

	leafRT, err := app.New(context.Background(), app.Config{
		DataDir:              filepath.Join(t.TempDir(), "b3-leaf"),
		WorkDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NodeID:               "node-leaf",
		DefaultHarness:       "codex",
		Runner:               leafRunner,
		PoolMode:             "leaf",
		HubURL:               hubRT.LeafURL(),
		PoolAnnounceInterval: 150 * time.Millisecond,
		PoolNodeTTL:          3 * time.Second,
	})
	if err != nil {
		t.Fatalf("启动 Leaf 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = leafRT.Close(closeCtx)
	}()

	waitUntil(t, 5*time.Second, "等待同构双节点发现完成", func() bool {
		nodes, err := hubRT.PoolNodes(context.Background())
		if err != nil || len(nodes) < 2 {
			return false
		}
		for _, n := range nodes {
			if n.NodeID == "node-leaf" && n.Online {
				return true
			}
		}
		return false
	})

	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, hubRT.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "同构双节点显式定向调度验证",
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

	// 1. 显式指定 node="node-leaf"：即使本机 node-hub 也支持 codex，仍必须精确落地在 node-leaf。
	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, hubRT.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "pinned-leaf",
		"node":      "node-leaf",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "显式定向至 node-leaf 执行",
	})
	if isErr {
		t.Fatalf("显式定向 spawn 到 node-leaf 失败: %s", errMsg)
	}
	spawnedList := spawnRes["agents"].([]any)
	if len(spawnedList) != 1 || spawnedList[0].(map[string]any)["node_id"] != "node-leaf" {
		t.Fatalf("显式定向 spawn 回包 node_id 必须为 node-leaf，实际: %+v", spawnRes)
	}
	if len(hubRunner.RecordedSpawns()) != 0 {
		t.Fatalf("显式指定 node-leaf 时绝不应回落到本机 node-hub: %+v", hubRunner.RecordedSpawns())
	}
	if len(leafRunner.RecordedSpawns()) != 1 || leafRunner.RecordedSpawns()[0].AgentName != "pinned-leaf" {
		t.Fatalf("pinned-leaf 必须落地在 node-leaf: %+v", leafRunner.RecordedSpawns())
	}

	// 2. 传入不存在/离线节点必须报错，不得静默在本机启动。
	_, isErr, errMsg = httpCallTool(t, httpClient, hubRT.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "ghost-worker",
		"node":      "missing-node",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "应因节点不存在报错",
	})
	if !isErr || !strings.Contains(errMsg, "missing-node") {
		t.Fatalf("指定不存在节点应返回错误，实际 isErr=%v msg=%q", isErr, errMsg)
	}
	if len(hubRunner.RecordedSpawns()) != 0 || len(leafRunner.RecordedSpawns()) != 1 {
		t.Fatalf("失败的离线节点请求不得启动任何底层会话: hub=%d leaf=%d", len(hubRunner.RecordedSpawns()), len(leafRunner.RecordedSpawns()))
	}

	// 3. fork_from 显式指定 node="node-hub" 必须精确落地在 node-hub 并如实回填 node_id。
	forkRes, isErr, errMsg := httpCallTool(t, httpClient, hubRT.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "forked-hub",
		"fork_from": "pinned-leaf",
		"node":      "node-hub",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "从远端交接并显式落地至 node-hub",
	})
	if isErr {
		t.Fatalf("显式定向 fork 到 node-hub 失败: %s", errMsg)
	}
	forkList := forkRes["agents"].([]any)
	if len(forkList) != 1 || forkList[0].(map[string]any)["node_id"] != "node-hub" {
		t.Fatalf("显式定向 fork 回包 node_id 必须为 node-hub，实际: %+v", forkRes)
	}
	if len(hubRunner.RecordedForks()) != 1 {
		t.Fatalf("forked-hub 必须落地在 node-hub: forks=%d", len(hubRunner.RecordedForks()))
	}

	// 4. 单机模式下指定未知节点同样必须返回 ErrNotFound。
	localRT, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "solo-node",
		Runner:     driverbridge.NewMockBridgeRunner(),
	})
	if err != nil {
		t.Fatalf("启动单机 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = localRT.Close(closeCtx)
	}()
	var soloSwarm api.SwarmResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodPost, localRT.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{Title: "单机节点校验"}, &soloSwarm)
	if code != http.StatusCreated {
		t.Fatalf("单机创建蜂群失败: status=%d body=%s", code, string(raw))
	}
	soloHeaders := map[string]string{
		mcp.HeaderSwarm: soloSwarm.Swarm.ID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, localRT.BaseURL()+mcp.PathCoordinator, soloHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "solo-bad",
		"node":      "missing-node",
		"workspace": "inherit",
		"brief":     "单机未知节点应报错",
	})
	if !isErr || !strings.Contains(errMsg, "missing-node") {
		t.Fatalf("单机模式指定未知节点应返回错误，实际 isErr=%v msg=%q", isErr, errMsg)
	}
}

