package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/arbiter"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// liveSessionRunner 包装 MockBridgeRunner，模拟 claude Spawn 先返回占位 session_id、
// 首回合异步 system/init 到达后经 SessionHandle(agentID) 暴露真实 UUID 的行为。
type liveSessionRunner struct {
	*driverbridge.MockBridgeRunner

	mu             sync.Mutex
	liveSessionIDs map[string]string
	forkRequests   []core.ForkRequest
}

func newLiveSessionRunner(mock *driverbridge.MockBridgeRunner) *liveSessionRunner {
	return &liveSessionRunner{
		MockBridgeRunner: mock,
		liveSessionIDs:   make(map[string]string),
	}
}

func (r *liveSessionRunner) SetLiveSessionID(agentID, sid string) {
	r.mu.Lock()
	r.liveSessionIDs[agentID] = sid
	r.mu.Unlock()
}

func (r *liveSessionRunner) SessionHandle(agentID string) (core.SessionHandle, error) {
	r.mu.Lock()
	sid := r.liveSessionIDs[agentID]
	r.mu.Unlock()
	if sid == "" {
		return core.SessionHandle{AgentID: agentID, Harness: "claude", SessionID: agentID}, nil
	}
	return core.SessionHandle{AgentID: agentID, Harness: "claude", SessionID: sid}, nil
}

func (r *liveSessionRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	r.forkRequests = append(r.forkRequests, req)
	r.mu.Unlock()
	return r.MockBridgeRunner.Fork(ctx, req)
}

func (r *liveSessionRunner) RecordedForks() []core.ForkRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]core.ForkRequest(nil), r.forkRequests...)
}

func mustGitInDir(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("执行 git %v 失败: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

// TestRound2R22ClaudeAsyncSessionIDWriteBackAndRestartFork 验证 R2-2：
// claude 首回合到达真实 UUID 后，Runtime 经 SessionHandle(agentID) 异步回写至 AgentInfo / SQLite / API，
// 且重启 Runtime 后 fork_from 仍拿到真实 UUID 而非占位 ID。
func TestRound2R22ClaudeAsyncSessionIDWriteBackAndRestartFork(t *testing.T) {
	const realUUID = "3a4faf29-ab3c-4892-bc40-6aed7b284018"

	dataDir := t.TempDir()
	workDir := t.TempDir()

	var runner *liveSessionRunner
	mock := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, NativeFork: true},
		}),
		driverbridge.WithMockTurnHandler(func(_ context.Context, handle core.SessionHandle, turnID string, _ core.TurnRequest, emit func(core.RunnerEvent)) error {
			// 模拟 claude 首回合中途到达 system/init 刷新真实 UUID，并随后发射 Usage + TurnDone。
			runner.SetLiveSessionID(handle.AgentID, realUUID)
			fill := 0.05
			emit(core.RunnerEvent{
				Kind:      core.RunnerEventUsage,
				TurnID:    turnID,
				FillRatio: &fill,
			})
			emit(core.RunnerEvent{
				Kind:   core.RunnerEventOutputDelta,
				TurnID: turnID,
				Text:   "ok",
			})
			return nil
		}),
	)
	runner = newLiveSessionRunner(mock)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:    dataDir,
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "r22-node",
		Runner:     runner,
	})
	if err != nil {
		t.Fatalf("初始化首个 Runtime 失败: %v", err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}

	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "R2-2 SessionID 异步回写验证",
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

	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "parser-author",
		"harness":   "claude",
		"workspace": "inherit",
		"brief":     "实现解析器",
	})
	if isErr {
		t.Fatalf("spawn parser-author 失败: %s", errMsg)
	}

	// 验证 GET /v1/swarms/{id} 拿到异步回写后的真实 UUID。
	waitUntil(t, 3*time.Second, "等待 GET /v1/swarms/{id} 同步真实 UUID session_id", func() bool {
		var detail api.SwarmDetailResponse
		c, _, _ := doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
		if c != http.StatusOK {
			return false
		}
		for _, a := range detail.Agents {
			if a.Name == "parser-author" && a.SessionID == realUUID && a.State == core.AgentStateWaiting {
				return true
			}
		}
		return false
	})

	// 关闭第一个 Runtime，在相同 dataDir 上重启第二个 Runtime，验证 SQLite 持久化与重启后 fork_from。
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rt.Close(closeCtx); err != nil {
		cancel()
		t.Fatalf("关闭首个 Runtime 失败: %v", err)
	}
	cancel()

	mock2 := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true, NativeFork: true},
		}),
	)
	runner2 := newLiveSessionRunner(mock2)
	rt2, err := app.New(context.Background(), app.Config{
		DataDir:    dataDir,
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "r22-node",
		Runner:     runner2,
	})
	if err != nil {
		t.Fatalf("重启 Runtime 失败: %v", err)
	}
	defer rt2.Close(context.Background())

	persisted, err := rt2.Store().GetAgent(context.Background(), swarmID, "parser-author")
	if err != nil || persisted.SessionID != realUUID {
		t.Fatalf("重启后 SQLite 中 parser-author.session_id 必须为真实 UUID %q，实际: ag=%+v err=%v", realUUID, persisted, err)
	}

	_, isErr, errMsg = httpCallTool(t, httpClient, rt2.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "parser-fork",
		"harness":   "claude",
		"fork_from": "parser-author",
		"workspace": "inherit",
		"brief":     "基于重启后保存的真实 UUID 分叉",
	})
	if isErr {
		t.Fatalf("重启后 fork_from 派生失败: %s", errMsg)
	}
	forks := runner2.RecordedForks()
	if len(forks) != 1 || forks[0].Source.SessionID != realUUID {
		t.Fatalf("重启后 fork_from 必须传递真实 UUID %q，实际 ForkRequests=%+v", realUUID, forks)
	}
}

// TestRound2R23NoRedundantWakeupsOnSpawnBriefAndReadPost 验证 R2-3：
// 1. spawn brief 中含 @verifier / @coordinator 指令词绝不误唤醒处于 waiting 的 verifier；
// 2. verifier 在 working 回合内收到排队 @verifier 消息后，若已主动 read/post 消费，回合结束不再多余唤醒；
// 3. 若在 read/post 之后又有更新的 @verifier 消息入队，回合结束仍准确投递。
func TestRound2R23NoRedundantWakeupsOnSpawnBriefAndReadPost(t *testing.T) {
	var (
		mu         sync.Mutex
		turnsByAg  = make(map[string][]string)
		gateByTurn = make(map[string]chan struct{})
		agentByID  = make(map[string]string)
	)
	var mockRunner *driverbridge.MockBridgeRunner

	setGate := func(agentName string, turn int) chan struct{} {
		ch := make(chan struct{})
		mu.Lock()
		gateByTurn[fmt.Sprintf("%s#%d", agentName, turn)] = ch
		mu.Unlock()
		return ch
	}
	turnCount := func(agentName string) int {
		mu.Lock()
		defer mu.Unlock()
		return len(turnsByAg[agentName])
	}
	getTurns := func(agentName string) []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), turnsByAg[agentName]...)
	}

	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "antigravity", Available: true},
		}),
		driverbridge.WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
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

			if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "done"})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "r23-node",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "R2-3 消除多余唤醒验证",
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

	// 1. 派生 verifier 并等待其首回合完成进入 waiting。
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "verifier",
		"role":      "verifier",
		"harness":   "antigravity",
		"workspace": "inherit",
		"brief":     "待命核验双分支",
	})
	if isErr {
		t.Fatalf("spawn verifier 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "verifier 首回合完成进入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "verifier")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	// 查找 verifier 的归因 MCP 端点（模拟真实受管 Worker 调 read/post）。
	var verifierMCPURL string
	for _, sp := range mockRunner.RecordedSpawns() {
		if sp.AgentName == "verifier" {
			verifierMCPURL = sp.MCPEndpointURL
			break
		}
	}
	if verifierMCPURL == "" {
		t.Fatal("未找到 verifier 的归因 MCP 端点")
	}

	// 2. 派生 parser-author，其 brief 明确包含 @verifier 与 @coordinator：绝不能误唤醒 waiting 态的 verifier！
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "parser-author",
		"harness":   "claude",
		"workspace": "inherit",
		"brief":     "完成后请调 post(to=\"@verifier\") 交付核验，严禁抄送 @coordinator。",
	})
	if isErr {
		t.Fatalf("spawn parser-author 失败: %s", errMsg)
	}
	time.Sleep(100 * time.Millisecond)
	if got := turnCount("verifier"); got != 1 {
		t.Fatalf("parser-author spawn brief 不得误唤醒 verifier！期望 verifier 仅 1 轮，实际 %d 轮: %+v", got, getTurns("verifier"))
	}

	// 3. 触发 verifier 进入第 2 回合（working），并在其工作期间有新的 @verifier 消息入队；
	// verifier 在同回合内通过 read 读完并 post 汇报后，结束回合不得再次多余唤醒！
	gateTurn2 := setGate("verifier", 2)
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@verifier",
		"text": "@verifier 请核验分支 A",
	})
	if isErr {
		t.Fatalf("发送 @verifier 触发第 2 回合失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "verifier 进入第 2 回合 working", func() bool {
		return turnCount("verifier") == 2
	})

	// 在 verifier 第 2 回合忙碌期间，parser-author 发送新 @verifier 消息入队。
	pHeaders := map[string]string{mcp.HeaderSwarm: swarmID, mcp.HeaderAgent: "parser-author", mcp.HeaderRole: "worker"}
	p7Res, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, pHeaders, "post", map[string]any{
		"to":   "@verifier",
		"text": "@verifier 已追加提交 349b4a6，请一并核验",
	})
	if isErr {
		t.Fatalf("parser-author 发送 @verifier 失败: %s", errMsg)
	}
	seq7 := int64(p7Res["seq"].(float64))
	// 稍等确保 deliveryPump 异步收到并入队该消息。
	time.Sleep(50 * time.Millisecond)

	// verifier 在第 2 回合内主动调用 read(since=seq7-1) 读完 seq7，并 post 汇总给 @coordinator。
	readRes, isErr, errMsg := httpCallTool(t, httpClient, verifierMCPURL, nil, "read", map[string]any{
		"since": seq7 - 1,
	})
	if isErr {
		t.Fatalf("verifier read 失败: %s", errMsg)
	}
	if int64(readRes["head"].(float64)) < seq7 {
		t.Fatalf("verifier read 未读到最新消息 seq=%d: %+v", seq7, readRes)
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, verifierMCPURL, nil, "post", map[string]any{
		"to":   "@coordinator",
		"text": "@coordinator [done] 已合并核验全部提交",
		"done": true,
	})
	if isErr {
		t.Fatalf("verifier post 失败: %s", errMsg)
	}

	// 放行第 2 回合 -> TurnDone 转入 waiting -> 队列中的 seq7 已被剪除，严禁触发第 3 回合！
	close(gateTurn2)
	waitUntil(t, 2*time.Second, "verifier 第 2 回合结束回到 waiting", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "verifier")
		return err == nil && ag.State == core.AgentStateWaiting
	})
	time.Sleep(100 * time.Millisecond)
	if got := turnCount("verifier"); got != 2 {
		t.Fatalf("verifier 已在回合内 read 并 post 消费陈旧消息，结束回合后不得多余唤醒！期望 2 轮，实际 %d 轮: %+v", got, getTurns("verifier"))
	}

	// 4. 正向校验：在后续第 3 回合忙碌期间，若读后又来了更新的 @verifier 消息，结束回合必须准确投递！
	gateTurn3 := setGate("verifier", 3)
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@verifier",
		"text": "@verifier 启动第 3 回合",
	})
	if isErr {
		t.Fatalf("发送第 3 回合触发消息失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "verifier 进入第 3 回合", func() bool {
		return turnCount("verifier") == 3
	})
	// 先 read 推进游标，再在 read 之后发送一条更新的 @verifier 消息。
	_, isErr, errMsg = httpCallTool(t, httpClient, verifierMCPURL, nil, "read", map[string]any{"since": 0})
	if isErr {
		t.Fatalf("verifier read 失败: %s", errMsg)
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, pHeaders, "post", map[string]any{
		"to":   "@verifier",
		"text": "@verifier 这是 read 之后的新消息必须投递",
	})
	if isErr {
		t.Fatalf("发送 read 后新消息失败: %s", errMsg)
	}
	time.Sleep(50 * time.Millisecond)
	close(gateTurn3)

	waitUntil(t, 2*time.Second, "verifier 必须收到 read 之后新入队的消息（第 4 回合）", func() bool {
		return turnCount("verifier") == 4
	})
	if !strings.Contains(getTurns("verifier")[3], "这是 read 之后的新消息必须投递") {
		t.Fatalf("第 4 回合投递内容不匹配: %s", getTurns("verifier")[3])
	}
}

// TestRound2R25aAdvertiseHTTPAddrForMCPBaseURL 验证 R2-5a：
// 配置 AdvertiseHTTPAddr 时，MCP Worker 与 Fresh Arbiter 均注入对外可达的 AdvertiseHTTPAddr 而非 127.0.0.1；
// 留空时回退本机 BaseURL。
func TestRound2R25aAdvertiseHTTPAddrForMCPBaseURL(t *testing.T) {
	const advertiseAddr = "http://100.64.10.20:7620"

	mockRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "codex", Available: true},
		}),
	)

	var (
		arbMu         sync.Mutex
		capturedArbEP string
	)
	rt, err := app.New(context.Background(), app.Config{
		DataDir:           t.TempDir(),
		WorkDir:           t.TempDir(),
		ListenAddr:        "127.0.0.1:0",
		AdvertiseHTTPAddr: advertiseAddr,
		NodeID:            "hub-tailscale",
		Runner:            mockRunner,
		ArbiterExecutor: func(_ context.Context, req arbiter.ArbiterRequest) (core.ArbiterVerdict, error) {
			arbMu.Lock()
			capturedArbEP = req.MCPEndpoint
			arbMu.Unlock()
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "检查地址完成"}, nil
		},
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "R2-5a AdvertiseHTTPAddr 验证",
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

	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "leaf-worker",
		"harness":   "claude",
		"workspace": "inherit",
		"brief":     "验证跨物理机 MCP URL",
	})
	if isErr {
		t.Fatalf("spawn leaf-worker 失败: %s", errMsg)
	}

	var workerMCPURL string
	for _, sp := range mockRunner.RecordedSpawns() {
		if sp.AgentName == "leaf-worker" {
			workerMCPURL = sp.MCPEndpointURL
			break
		}
	}
	if !strings.HasPrefix(workerMCPURL, advertiseAddr+mcp.PathAttributedPrefix) || !strings.HasSuffix(workerMCPURL, "/worker") {
		t.Fatalf("Worker MCPEndpointURL 必须优先采用 AdvertiseHTTPAddr (%s)，实际: %q", advertiseAddr, workerMCPURL)
	}

	// 触发 Arbiter，验证 Arbiter 侧 MCPBaseURL 同样采用 AdvertiseHTTPAddr。
	if _, err := rt.Arbiter().HandleAlert(context.Background(), arbiter.Alert{
		SwarmID:    swarmID,
		SliceID:    "leaf-worker",
		AgentName:  "leaf-worker",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "claude",
		Hard:       true,
		ObservedAt: time.Now().UTC(),
		Signals:    []arbiter.Signal{{Layer: arbiter.SignalLayerL2, Kind: arbiter.SignalAbnormalExit, Hard: true, Detail: "probe"}},
	}); err != nil {
		t.Fatalf("触发 Arbiter 失败: %v", err)
	}

	arbMu.Lock()
	gotArbEP := capturedArbEP
	arbMu.Unlock()
	if !strings.HasPrefix(gotArbEP, advertiseAddr+"/") {
		t.Fatalf("Arbiter MCPEndpoint 必须优先采用 AdvertiseHTTPAddr (%s)，实际: %q", advertiseAddr, gotArbEP)
	}
}

// TestRound2R26CommittedWorktreeDiffAndTruncatedWriteFootprint 验证 R2-6：
// 1. Worker 在 worktree 中经 Bash 修改文件并完成 git commit 后，GET /v1/swarms/{id} 的 worktree_diff 与 touched_paths
//    仍准确反映分支相对基线的已提交改动，且 Dirty 诚实为 false；
// 2. claude >2048B Write 参数被硬截断破坏 JSON 时，正则兜底精准提取 file_path 并相对化，且过滤工作区外路径与正文转义干扰。
func TestRound2R26CommittedWorktreeDiffAndTruncatedWriteFootprint(t *testing.T) {
	repoDir := initTempGitRepo(t)
	var (
		wtMu   sync.Mutex
		wtDirs = make(map[string]string)
	)
	var mockRunner *driverbridge.MockBridgeRunner
	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
		}),
		driverbridge.WithMockTurnHandler(func(_ context.Context, handle core.SessionHandle, turnID string, _ core.TurnRequest, emit func(core.RunnerEvent)) error {
			wtMu.Lock()
			workDir := wtDirs[handle.AgentID]
			if workDir == "" {
				for _, sp := range mockRunner.RecordedSpawns() {
					if sp.AgentID == handle.AgentID {
						workDir = sp.WorkDir
						wtDirs[handle.AgentID] = workDir
						break
					}
				}
			}
			wtMu.Unlock()

			// 1. 模拟 claude 经 Bash 新增文件并完成 git commit（零 Write/Edit 事件，工作树恢复干净）。
			bashFile := filepath.Join(workDir, "paperlist", "bibtex.py")
			if err := os.MkdirAll(filepath.Dir(bashFile), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(bashFile, []byte("def render_bibtex():\n    return '@inproceedings{}'\n"), 0o644); err != nil {
				return err
			}
			mustGitInDir(t, workDir, "add", "-A")
			mustGitInDir(t, workDir, "commit", "-m", "经 Bash 提交 bibtex.py")

			// 2. 模拟 >2048B Write 工具调用被硬截断为非法 JSON（含合法 file_path、正文中转义的 \"path\" 干扰项）。
			bigContent := strings.Repeat("x = 1 # padding line\n", 140)
			truncatedWrite := fmt.Sprintf(
				`{"file_path":%q,"content":"example = {\"path\": \"%s\"}\n%s...`,
				filepath.Join(workDir, "src", "scan_cache.py"),
				filepath.Join(workDir, "fake_from_code_literal.py"),
				bigContent[:2100],
			)
			emit(core.RunnerEvent{
				Kind:     core.RunnerEventToolCall,
				TurnID:   turnID,
				ToolName: "Write",
				ToolArgs: truncatedWrite,
			})

			// 3. 模拟指向工作区外的截断 Write JSON，必须被 normalizeTouchedPath 过滤。
			outsideTruncated := `{"file_path":"/tmp/outside-unrelated-dir/secret.json","content":"` + strings.Repeat("z", 2200) + `...`
			emit(core.RunnerEvent{
				Kind:     core.RunnerEventToolCall,
				TurnID:   turnID,
				ToolName: "Write",
				ToolArgs: outsideTruncated,
			})

			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "done"})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    repoDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "r26-node",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "R2-6 已提交分支 Diff 与截断 Write 路径提取",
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

	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "cache-builder",
		"harness":   "claude",
		"workspace": "worktree",
		"brief":     "实现 bibtex 与 scan_cache",
	})
	if isErr {
		t.Fatalf("spawn cache-builder 失败: %s", errMsg)
	}

	var agentView api.AgentView
	waitUntil(t, 3*time.Second, "等待 cache-builder 完成回合且记录 worktree_diff 与 touched_paths", func() bool {
		var detail api.SwarmDetailResponse
		c, _, _ := doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/swarms/"+swarmID, "", nil, &detail)
		if c != http.StatusOK {
			return false
		}
		for _, a := range detail.Agents {
			if a.Name == "cache-builder" && a.State == core.AgentStateWaiting {
				agentView = a
				return true
			}
		}
		return false
	})

	if agentView.WorktreeDiff == nil {
		t.Fatalf("GET /v1/swarms/{id} 缺少 worktree_diff: %+v", agentView)
	}
	if agentView.WorktreeDiff.Dirty {
		t.Fatalf("所有工作树文件已提交，worktree_diff.dirty 必须为 false，实际: %+v", agentView.WorktreeDiff)
	}
	if agentView.WorktreeDiff.Insertions != 2 || !slices.Contains(agentView.WorktreeDiff.ChangedFiles, "paperlist/bibtex.py") {
		t.Fatalf("已提交分支改动未反映在 worktree_diff 中: %+v", agentView.WorktreeDiff)
	}

	if agentView.Footprint == nil {
		t.Fatal("cache-builder 缺少 Footprint")
	}
	gotPaths := agentView.Footprint.TouchedPaths
	for _, want := range []string{"paperlist/bibtex.py", "src/scan_cache.py"} {
		if !slices.Contains(gotPaths, want) {
			t.Fatalf("touched_paths 缺少预期相对路径 %q，实际: %v", want, gotPaths)
		}
	}
	for _, forbidden := range []string{"fake_from_code_literal.py", "secret.json", "/tmp/outside-unrelated-dir/secret.json"} {
		for _, p := range gotPaths {
			if strings.Contains(p, forbidden) {
				t.Fatalf("touched_paths 不应包含误匹配或越界路径 %q，实际: %v", forbidden, gotPaths)
			}
		}
	}
}

// TestRound2R27SingleSSEArbiterEventAndR28DefaultMemoryProjectID 验证 R2-7 与 R2-8（端到端）：
// 1. 单次真 HTTP /mcp/a/<token>/arbiter verdict 换血仅发射 1 条 SSE event: arbiter，且包含完整 arbiter 结构化载荷；
// 2. GET /v1/memory 省略 project_id 时自动回落至 Runtime 按 work_dir 推导的 DefaultProjectID。
func TestRound2R27SingleSSEArbiterEventAndR28DefaultMemoryProjectID(t *testing.T) {
	repoDir := initTempGitRepo(t)
	httpClient := &http.Client{Timeout: 5 * time.Second}
	arbiterErrCh := make(chan error, 1)

	var mockRunner *driverbridge.MockBridgeRunner
	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
			{Name: "codex", Available: true},
		}),
		driverbridge.WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			var spawnReq core.SpawnRequest
			for _, sp := range mockRunner.RecordedSpawns() {
				if sp.AgentID == handle.AgentID {
					spawnReq = sp
					break
				}
			}
			if spawnReq.Role == core.AgentRoleArbiter {
				bodyBytes, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      1,
					"method":  "tools/call",
					"params": map[string]any{
						"name": "verdict",
						"arguments": map[string]any{
							"decision":           "replace_with_ground_truth",
							"reason":             "确认进程被 SIGKILL，按快照换血",
							"replace_base":       "snapshot",
							"ground_truth_brief": "保留快照 wip_fix.go 并收尾验证",
						},
					},
				})
				rpcCtx, rpcCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer rpcCancel()
				vReq, _ := http.NewRequestWithContext(rpcCtx, http.MethodPost, spawnReq.MCPEndpointURL, bytes.NewReader(bodyBytes))
				vReq.Header.Set("Content-Type", "application/json")
				vResp, err := httpClient.Do(vReq)
				if err != nil {
					arbiterErrCh <- err
					return nil
				}
				vResp.Body.Close()
				if vResp.StatusCode != http.StatusOK {
					arbiterErrCh <- fmt.Errorf("verdict HTTP 状态码异常: %d", vResp.StatusCode)
					return nil
				}
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "ok"})
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    repoDir,
		ListenAddr: "127.0.0.1:0",
		NodeID:     "r27-node",
		Runner:     mockRunner,
		ArbiterConfig: arbiter.Config{
			GuardConfig: arbiter.GuardConfig{
				Cooldown: 50 * time.Millisecond,
			},
		},
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "R2-7/R2-8 端到端验证",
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

	// R2-8：写入一条项目活记忆后，不传 project_id 调 GET /v1/memory 必须命中默认项目。
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"text":        "记录默认项目活记忆",
		"memory_note": "R2-8 默认项目记忆命中锚点",
	})
	if isErr {
		t.Fatalf("写入活记忆失败: %s", errMsg)
	}
	var memResp api.MemorySearchResponse
	code, _, raw = doAPIJSON(t, httpClient, http.MethodGet, rt.BaseURL()+"/v1/memory?q=命中锚点", "", nil, &memResp)
	if code != http.StatusOK || memResp.ProjectID != mcp.ProjectIDForWorkDir(repoDir) || len(memResp.Entries) != 1 {
		t.Fatalf("省略 project_id 的 GET /v1/memory 未命中默认项目: status=%d resp=%+v raw=%s", code, memResp, string(raw))
	}

	// R2-7：订阅 SSE，派生脏 worktree Worker，触发硬异常退出 -> Fresh Arbiter HTTP verdict 换血。
	sse := openSSEStream(t, rt.BaseURL()+"/v1/swarms/"+swarmID+"/events", "")
	defer sse.close()

	spawnRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "relay-worker",
		"harness":   "claude",
		"workspace": "worktree",
		"brief":     "实现 wip_fix.go",
	})
	if isErr {
		t.Fatalf("spawn relay-worker 失败: %s", errMsg)
	}
	agItem := spawnRes["agents"].([]any)[0].(map[string]any)
	agID := agItem["agent_id"].(string)
	agWorkDir := agItem["work_dir"].(string)

	waitUntil(t, 2*time.Second, "等待 relay-worker 首回合完成", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "relay-worker")
		return err == nil && ag.State == core.AgentStateWaiting
	})
	if err := os.WriteFile(filepath.Join(agWorkDir, "wip_fix.go"), []byte("package demo\n\nfunc Fix() {}\n"), 0o644); err != nil {
		t.Fatalf("写入脏 worktree 文件失败: %v", err)
	}

	// 注入硬信号：异常退出触发 Fresh Arbiter。
	if err := mockRunner.EmitEvent(agID, core.RunnerEvent{
		Kind:     core.RunnerEventExited,
		ExitCode: -1,
		Error:    "signal: killed",
	}); err != nil {
		t.Fatalf("注入异常退出事件失败: %v", err)
	}

	// 收集 SSE arbiter 事件，并在收到首条后继续静默观察 150ms 确保绝无第 2 条重复事件。
	var arbiterEvents []core.BusEvent
	deadline := time.After(6 * time.Second)
	var quietTimer *time.Timer
	var quietCh <-chan time.Time
collectLoop:
	for {
		select {
		case err := <-arbiterErrCh:
			t.Fatalf("Arbiter HTTP verdict 失败: %v", err)
		case err := <-sse.errCh:
			t.Fatalf("SSE 流读取错误: %v", err)
		case frame, ok := <-sse.events:
			if !ok {
				t.Fatal("SSE 流意外关闭")
			}
			if frame.Event != string(core.BusEventArbiter) {
				continue
			}
			var bev core.BusEvent
			if err := json.Unmarshal([]byte(frame.Data), &bev); err != nil {
				t.Fatalf("解析 SSE arbiter 事件失败: %v (raw=%s)", err, frame.Data)
			}
			arbiterEvents = append(arbiterEvents, bev)
			if quietTimer == nil {
				quietTimer = time.NewTimer(180 * time.Millisecond)
				quietCh = quietTimer.C
			}
		case <-quietCh:
			break collectLoop
		case <-deadline:
			t.Fatalf("等待 SSE arbiter 事件超时，已收集 %d 条", len(arbiterEvents))
		}
	}
	if quietTimer != nil {
		quietTimer.Stop()
	}

	if len(arbiterEvents) != 1 {
		t.Fatalf("单次 Fresh Arbiter 裁决必须严格仅产生 1 条 SSE event: arbiter，实际收到 %d 条: %+v", len(arbiterEvents), arbiterEvents)
	}
	ev := arbiterEvents[0]
	if ev.Arbiter == nil {
		t.Fatalf("SSE event: arbiter 必须携带完整 arbiter 载荷，实际: %+v", ev)
	}
	if ev.Arbiter.RecordID == "" ||
		ev.Arbiter.TargetAgent != "relay-worker" ||
		ev.Arbiter.ArbiterName == "" ||
		ev.Arbiter.Decision != core.ArbiterDecisionReplaceWithGroundTruth ||
		ev.Arbiter.Reason != "确认进程被 SIGKILL，按快照换血" ||
		ev.Arbiter.ReplaceBase != core.ReplaceBaseSnapshot ||
		!strings.HasPrefix(ev.Arbiter.SnapshotArtifact, "artifact://") ||
		ev.Arbiter.ReplacementAgent != "relay-worker-r1" {
		t.Fatalf("SSE event: arbiter.arbiter 字段缺失或不匹配: %+v", ev.Arbiter)
	}
}
