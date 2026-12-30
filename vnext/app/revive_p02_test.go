package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/arbiter"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// p02FakeRunner 是可编程控制 Reattach / Resume / Spawn / SendTurn / Detach / Kill 行为的轻量内存执行器，
// 用于精准验证 P0-2 单飞复活、四表同步、启动恢复、DetachHoldersOnClose 与投递重试退避。
type p02FakeRunner struct {
	mu sync.Mutex

	reattachFn func(ctx context.Context, req core.ReattachRequest) (core.SessionHandle, error)
	resumeFn   func(ctx context.Context, req core.ResumeRequest) (core.SessionHandle, error)
	spawnFn    func(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error)
	sendTurnFn func(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error)

	reattachCalls []core.ReattachRequest
	resumeCalls   []core.ResumeRequest
	spawnCalls    []core.SpawnRequest
	sendCalls     []p02SendCall
	detachCalls   []core.SessionHandle
	killCalls     []core.SessionHandle

	sessions map[string]*p02FakeSession
	seq      atomic.Int64
}

type p02SendCall struct {
	Handle core.SessionHandle
	Req    core.TurnRequest
}

type p02FakeSession struct {
	handle       core.SessionHandle
	systemPrompt string
	mu           sync.Mutex
	history      []core.RunnerEvent
	subs         map[chan core.RunnerEvent]struct{}
	closed       bool
}

var (
	_ core.Runner          = (*p02FakeRunner)(nil)
	_ core.SessionResumer  = (*p02FakeRunner)(nil)
	_ core.SessionDetacher = (*p02FakeRunner)(nil)
)

func newP02FakeRunner() *p02FakeRunner {
	return &p02FakeRunner{
		sessions: make(map[string]*p02FakeSession),
	}
}

func (r *p02FakeRunner) ensureSession(h core.SessionHandle, systemPrompt string) *p02FakeSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &p02FakeSession{
		handle:       h,
		systemPrompt: systemPrompt,
		subs:         make(map[chan core.RunnerEvent]struct{}),
	}
	r.sessions[h.AgentID] = s
	return s
}

func (r *p02FakeRunner) emit(agentID string, ev core.RunnerEvent) {
	r.mu.Lock()
	s := r.sessions[agentID]
	r.mu.Unlock()
	if s == nil {
		return
	}
	if ev.AgentID == "" {
		ev.AgentID = s.handle.AgentID
	}
	if ev.Harness == "" {
		ev.Harness = s.handle.Harness
	}
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = time.Now().UTC()
	}
	s.mu.Lock()
	s.history = append(s.history, ev)
	if ev.Kind == core.RunnerEventExited {
		s.closed = true
	}
	for ch := range s.subs {
		select {
		case ch <- ev:
		default:
		}
		if ev.Kind == core.RunnerEventExited {
			close(ch)
			delete(s.subs, ch)
		}
	}
	s.mu.Unlock()
}

func (r *p02FakeRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	r.spawnCalls = append(r.spawnCalls, req)
	fn := r.spawnFn
	r.mu.Unlock()

	var h core.SessionHandle
	var err error
	if fn != nil {
		h, err = fn(ctx, req)
		if err != nil {
			return core.SessionHandle{}, err
		}
	} else {
		n := r.seq.Add(1)
		h = core.SessionHandle{
			AgentID:   req.AgentID,
			Harness:   firstNonEmptyStr(req.Harness, "claude"),
			SessionID: fmt.Sprintf("sess-spawn-%d", n),
			HolderUDS: fmt.Sprintf("/tmp/nh-spawn-%d.sock", n),
		}
	}
	r.ensureSession(h, req.SystemPrompt)
	if strings.TrimSpace(req.InitialPrompt) != "" {
		_, _ = r.SendTurn(ctx, h, core.TurnRequest{Prompt: req.InitialPrompt})
	}
	return h, nil
}

func (r *p02FakeRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	return r.Spawn(ctx, req.Spawn)
}

func (r *p02FakeRunner) Reattach(ctx context.Context, req core.ReattachRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	r.reattachCalls = append(r.reattachCalls, req)
	fn := r.reattachFn
	r.mu.Unlock()

	if fn == nil {
		return core.SessionHandle{}, fmt.Errorf("%w: reattach 未启用", core.ErrNotFound)
	}
	h, err := fn(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	r.ensureSession(h, "")
	return h, nil
}

func (r *p02FakeRunner) Resume(ctx context.Context, req core.ResumeRequest) (core.SessionHandle, error) {
	r.mu.Lock()
	r.resumeCalls = append(r.resumeCalls, req)
	fn := r.resumeFn
	r.mu.Unlock()

	if fn == nil {
		return core.SessionHandle{}, fmt.Errorf("%w: resume 未启用", core.ErrUnsupported)
	}
	h, err := fn(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	r.ensureSession(h, req.Spawn.SystemPrompt)
	return h, nil
}

func (r *p02FakeRunner) SendTurn(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	r.mu.Lock()
	s := r.sessions[handle.AgentID]
	fn := r.sendTurnFn
	r.mu.Unlock()

	effective := req
	if s != nil {
		s.mu.Lock()
		if s.systemPrompt != "" {
			effective.Prompt = s.systemPrompt + "\n\n" + req.Prompt
			s.systemPrompt = ""
		}
		s.mu.Unlock()
	}

	r.mu.Lock()
	r.sendCalls = append(r.sendCalls, p02SendCall{Handle: handle, Req: effective})
	r.mu.Unlock()

	if fn != nil {
		return fn(ctx, handle, effective)
	}
	if s == nil {
		return "", core.ErrNotFound
	}
	tid := fmt.Sprintf("turn-%d", r.seq.Add(1))
	r.emit(handle.AgentID, core.RunnerEvent{Kind: core.RunnerEventTurnStarted, TurnID: tid})
	r.emit(handle.AgentID, core.RunnerEvent{Kind: core.RunnerEventTurnDone, TurnID: tid, Text: "ok"})
	return tid, nil
}

func (r *p02FakeRunner) CancelTurn(context.Context, core.SessionHandle, string) error { return nil }

func (r *p02FakeRunner) Detach(_ context.Context, handle core.SessionHandle) error {
	r.mu.Lock()
	r.detachCalls = append(r.detachCalls, handle)
	delete(r.sessions, handle.AgentID)
	r.mu.Unlock()
	return nil
}

func (r *p02FakeRunner) Kill(_ context.Context, handle core.SessionHandle) error {
	r.mu.Lock()
	r.killCalls = append(r.killCalls, handle)
	s := r.sessions[handle.AgentID]
	delete(r.sessions, handle.AgentID)
	r.mu.Unlock()
	if s != nil {
		s.mu.Lock()
		for ch := range s.subs {
			close(ch)
			delete(s.subs, ch)
		}
		s.mu.Unlock()
	}
	return nil
}

func (r *p02FakeRunner) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	r.mu.Lock()
	s := r.sessions[handle.AgentID]
	r.mu.Unlock()
	if s == nil {
		return nil, core.ErrNotFound
	}
	out := make(chan core.RunnerEvent, 64)
	s.mu.Lock()
	for _, ev := range s.history {
		out <- ev
	}
	if s.closed {
		close(out)
	} else {
		s.subs[out] = struct{}{}
	}
	s.mu.Unlock()
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		delete(s.subs, out)
		s.mu.Unlock()
	}()
	return out, nil
}

func (r *p02FakeRunner) SupportsNativeFork(string) bool { return false }
func (r *p02FakeRunner) Harnesses(context.Context) ([]core.HarnessCapability, error) {
	return []core.HarnessCapability{{Name: "claude", Available: true}}, nil
}

func waitUntilApp(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待条件超时: %s", desc)
}

func postJSONRPCStatus(t *testing.T, endpoint string) int {
	t.Helper()
	resp, err := http.Post(endpoint, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if err != nil {
		t.Fatalf("请求 %s 失败: %v", endpoint, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// TestDeliveryPumpRetryBackoffAndDegradeToStopped 验证：
// 1. SendTurn 瞬时失败（非 ErrNotFound）将批次保序去重回插队首，指数退避重试成功后不丢任何消息（含退避期间新到达消息合并）；
// 2. 3 次重试耗尽后不丢批次，成员转为 dormant stopped，触发 onTargetStopped 落盘并输出清晰告警；
// 3. 遇到 core.ErrNotFound 立即转 dormant stopped（保留批次）且不盲重试。
func TestDeliveryPumpRetryBackoffAndDegradeToStopped(t *testing.T) {
	t.Run("瞬时失败保序回插并指数退避重试成功", func(t *testing.T) {
		bus, _ := core.NewMemoryBus(0)
		runner := newP02FakeRunner()
		var attempts atomic.Int32
		var mu sync.Mutex
		var deliveredFrames []string
		var logBuf bytes.Buffer

		runner.sendTurnFn = func(_ context.Context, _ core.SessionHandle, req core.TurnRequest) (string, error) {
			n := attempts.Add(1)
			if n <= 2 {
				return "", errors.New("temporary ipc timeout")
			}
			mu.Lock()
			deliveredFrames = append(deliveredFrames, req.Prompt)
			mu.Unlock()
			return "turn-ok", nil
		}

		p := newDeliveryPump(context.Background(), bus, runner, nil)
		p.retryBaseDelay = 15 * time.Millisecond
		p.maxRetries = 3
		p.logf = func(format string, args ...any) { fmt.Fprintf(&logBuf, format+"\n", args...) }
		defer p.Wait()

		p.register(core.SpawnRequest{
			SwarmID: "sw-1", AgentID: "ag-1", AgentName: "worker-1", Role: core.AgentRoleWorker,
		}, core.SessionHandle{AgentID: "ag-1"})

		// 先投递 #1（首轮失败后回插队首并进入退避），再在退避窗口追加 #2（合并为 [#1, #2] 保序送达）。
		p.handleMessage(core.Message{SwarmID: "sw-1", Seq: 1, SenderName: "coordinator", Mentions: []string{"worker-1"}, Text: "任务-1"})
		waitUntilApp(t, time.Second, "首次 SendTurn 失败进入退避", func() bool { return attempts.Load() >= 1 })
		p.handleMessage(core.Message{SwarmID: "sw-1", Seq: 2, SenderName: "coordinator", Mentions: []string{"worker-1"}, Text: "任务-2"})

		waitUntilApp(t, 2*time.Second, "第 3 次尝试成功送达合并批次", func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(deliveredFrames) == 1
		})

		mu.Lock()
		frame := deliveredFrames[0]
		mu.Unlock()
		idx1 := strings.Index(frame, "任务-1")
		idx2 := strings.Index(frame, "任务-2")
		if idx1 < 0 || idx2 < 0 || idx1 > idx2 {
			t.Fatalf("重插队首后批次顺序错误或丢消息:\n%s", frame)
		}
		if !strings.Contains(logBuf.String(), "指数退避重试") {
			t.Fatalf("应记录退避重试告警日志，实际: %s", logBuf.String())
		}
	})

	t.Run("重试耗尽保留批次并降级 stopped", func(t *testing.T) {
		bus, _ := core.NewMemoryBus(0)
		runner := newP02FakeRunner()
		var attempts atomic.Int32
		runner.sendTurnFn = func(context.Context, core.SessionHandle, core.TurnRequest) (string, error) {
			attempts.Add(1)
			return "", errors.New("persistent broken pipe")
		}

		var stoppedCalled atomic.Int32
		var logBuf bytes.Buffer
		p := newDeliveryPump(context.Background(), bus, runner, nil)
		p.retryBaseDelay = 10 * time.Millisecond
		p.maxRetries = 3
		p.logf = func(format string, args ...any) { fmt.Fprintf(&logBuf, format+"\n", args...) }
		p.onTargetStopped = func(_ context.Context, swarmID, agentName, agentID, reason string) {
			stoppedCalled.Add(1)
		}
		defer p.Wait()

		p.register(core.SpawnRequest{
			SwarmID: "sw-1", AgentID: "ag-2", AgentName: "worker-2", Role: core.AgentRoleWorker,
		}, core.SessionHandle{AgentID: "ag-2"})

		p.handleMessage(core.Message{SwarmID: "sw-1", Seq: 10, SenderName: "coordinator", Mentions: []string{"worker-2"}, Text: "不可丢失-10"})
		waitUntilApp(t, 2*time.Second, "重试耗尽触发 onTargetStopped", func() bool {
			return stoppedCalled.Load() == 1
		})
		// 初次尝试 + 3 次指数退避 = 共 4 次 SendTurn。
		if got := attempts.Load(); got != 4 {
			t.Fatalf("期望 1 次初始 + 3 次重试共 4 次 SendTurn，实际 %d", got)
		}

		key := fpKey("sw-1", "worker-2")
		p.mu.Lock()
		tgt := p.targets[key]
		isDormant := tgt != nil && tgt.dormant
		var seqs []int64
		if tgt != nil {
			for _, m := range tgt.queue {
				seqs = append(seqs, m.Seq)
			}
		}
		p.mu.Unlock()
		if !isDormant || !slices.Equal(seqs, []int64{10}) {
			t.Fatalf("耗尽后应转 dormant 并完整保留队列 [10]，实际 dormant=%v queue=%v", isDormant, seqs)
		}
		if !strings.Contains(logBuf.String(), "stopped 可复活态") {
			t.Fatalf("耗尽后应输出清晰告警日志，实际: %s", logBuf.String())
		}
	})

	t.Run("ErrNotFound 立即转 dormant stopped 且保留批次", func(t *testing.T) {
		bus, _ := core.NewMemoryBus(0)
		runner := newP02FakeRunner()
		var attempts atomic.Int32
		runner.sendTurnFn = func(context.Context, core.SessionHandle, core.TurnRequest) (string, error) {
			attempts.Add(1)
			return "", fmt.Errorf("dead: %w", core.ErrNotFound)
		}
		var stoppedCalled atomic.Int32
		p := newDeliveryPump(context.Background(), bus, runner, nil)
		p.onTargetStopped = func(context.Context, string, string, string, string) { stoppedCalled.Add(1) }
		defer p.Wait()

		p.register(core.SpawnRequest{
			SwarmID: "sw-1", AgentID: "ag-3", AgentName: "worker-3", Role: core.AgentRoleWorker,
		}, core.SessionHandle{AgentID: "ag-3"})
		p.handleMessage(core.Message{SwarmID: "sw-1", Seq: 20, SenderName: "coordinator", Mentions: []string{"worker-3"}, Text: "不可丢失-20"})

		waitUntilApp(t, time.Second, "ErrNotFound 立即降级 stopped", func() bool {
			return stoppedCalled.Load() == 1
		})
		if attempts.Load() != 1 {
			t.Fatalf("ErrNotFound 不应盲重试，期望 1 次 SendTurn，实际 %d", attempts.Load())
		}
		if !p.hasQueued("sw-1", "worker-3") {
			t.Fatal("ErrNotFound 转 dormant 后必须保留积压批次供复活后投递")
		}
	})
}

// TestReviveAgentSingleFlightFourTablesAndSliceIDPreservation 验证 P0-2 核心复活闭环：
// 1. 并发 @mention 命中 stopped 成员时 per-(swarmID, agentName) 单飞锁保证仅复活一次；
// 2. 吊销旧 MCP 令牌（返回 403）并重签新 /mcp/a/{token}/worker 令牌（返回 200）；
// 3. 依次降级 Reattach -> Resume(SessionID) -> Spawn(原 WorkDir/WorktreeBranch + ground_truth_handoff)；
// 4. 四表同步刷新（mcp.Engine.sessions / observingRunner.sessions / arbiter.TrackAgent 保留原 SliceID 不重置换血计数 / deliveryPump.targets 激活并投递全部积压消息 / Store.SaveAgent）。
func TestReviveAgentSingleFlightFourTablesAndSliceIDPreservation(t *testing.T) {
	ctx := context.Background()
	runner := newP02FakeRunner()
	rt, err := New(ctx, Config{
		DataDir:        t.TempDir(),
		WorkDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NodeID:         "p02-node",
		Runner:         runner,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	// 创建蜂群并派生 worker-1。
	startRaw, err := rt.Engine().InvokeTool(ctx, mcp.CallContext{
		AgentName: "coordinator", Role: mcp.RolePreSwarm,
	}, "nerv", json.RawMessage(`{"action":"start","title":"P0-2 复活单飞与四表同步测试"}`))
	if err != nil {
		t.Fatalf("启群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)
	coordCall := mcp.CallContext{SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator}

	if _, err := rt.Engine().InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{
		"action":"spawn","name":"worker-1","workspace":"inherit","brief":"负责核心路由修复"
	}`)); err != nil {
		t.Fatalf("派生 worker-1 失败: %v", err)
	}

	// 记录原归因 MCP 端点，并人为登记自定义 SliceID + 累计换血计数 1（模拟换血后的逻辑切片）。
	runner.mu.Lock()
	origSpawn := runner.spawnCalls[0]
	runner.mu.Unlock()
	origMCPURL := origSpawn.MCPEndpointURL
	if origMCPURL == "" {
		t.Fatal("初始 Spawn 缺少归因 MCP 端点 URL")
	}
	if code := postJSONRPCStatus(t, origMCPURL); code != http.StatusOK {
		t.Fatalf("初始归因令牌应有效返回 200，实际 %d", code)
	}

	waitUntilApp(t, 2*time.Second, "worker-1 完成初始回合进入 waiting", func() bool {
		ag, e := rt.Store().GetAgent(ctx, swarmID, "worker-1")
		return e == nil && ag.State == core.AgentStateWaiting
	})
	origAg, err := rt.Store().GetAgent(ctx, swarmID, "worker-1")
	if err != nil {
		t.Fatalf("读取 worker-1 失败: %v", err)
	}
	origAg.WorktreeBranch = "nerv/slice-core-branch"
	if err := rt.Store().SaveAgent(ctx, origAg); err != nil {
		t.Fatalf("写入测试 worktree_branch 失败: %v", err)
	}

	// 模拟该成员已归属逻辑切片 slice-core 且此前已有 1 次成功换血记录。
	rt.Arbiter().TrackAgent(arbiter.AgentMeta{
		SwarmID:       swarmID,
		SliceID:       "slice-core",
		AgentID:       origAg.ID,
		AgentName:     "worker-1",
		Role:          core.AgentRoleWorker,
		Harness:       "claude",
		WorkDir:       origAg.WorkDir,
		OriginalBrief: "负责核心路由修复",
		StartedAt:     time.Now().UTC(),
	}, &core.SessionHandle{AgentID: origAg.ID, Harness: "claude", SessionID: origAg.SessionID})
	rt.Arbiter().Guard().RestoreFromRecords([]core.ArbiterRecord{{
		ID:               "arbrec-prev",
		SwarmID:          swarmID,
		SliceID:          "slice-core",
		TargetAgent:      "worker-0",
		Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
		ReplacementAgent: "worker-1",
		CreatedAt:        time.Now().UTC().Add(-10 * time.Minute),
	}})
	if got := rt.Arbiter().Guard().Replacements(swarmID, "slice-core"); got != 1 {
		t.Fatalf("前置条件：slice-core 换血计数应为 1，实际 %d", got)
	}

	// 标记结单并模拟进程正常退出 -> 落盘 stopped 且在 deliveryPump 中留驻 dormant 可复活槽位。
	rt.Arbiter().MarkDonePosted(swarmID, "worker-1")
	runner.emit(origAg.ID, core.RunnerEvent{Kind: core.RunnerEventExited, ExitCode: 0})
	waitUntilApp(t, 2*time.Second, "worker-1 退出落盘 stopped", func() bool {
		ag, e := rt.Store().GetAgent(ctx, swarmID, "worker-1")
		return e == nil && ag.State == core.AgentStateStopped
	})

	// 配置 Resume 带门控延迟（验证并发单飞），Reattach 失败 -> 降级走 Resume(SessionID)。
	resumeEntered := make(chan struct{}, 4)
	resumeRelease := make(chan struct{})
	var resumeCount atomic.Int32
	runner.reattachFn = func(context.Context, core.ReattachRequest) (core.SessionHandle, error) {
		return core.SessionHandle{}, fmt.Errorf("%w: holder gone", core.ErrNotFound)
	}
	runner.resumeFn = func(_ context.Context, req core.ResumeRequest) (core.SessionHandle, error) {
		resumeCount.Add(1)
		resumeEntered <- struct{}{}
		<-resumeRelease
		return core.SessionHandle{
			AgentID:   req.Spawn.AgentID,
			Harness:   req.Spawn.Harness,
			SessionID: req.NativeSessionID,
			HolderUDS: "/tmp/nh-resumed-1.sock",
		}, nil
	}

	// 并发发送 3 条 @worker-1 消息，同时直接并发调用 reviveAgent，验证单飞锁严格只复活 1 次！
	for i := 1; i <= 3; i++ {
		body, _ := json.Marshal(map[string]any{
			"to":   "@worker-1",
			"text": fmt.Sprintf("@worker-1 并发唤醒指令-%d", i),
		})
		if _, err := rt.Engine().InvokeTool(ctx, coordCall, "post", body); err != nil {
			t.Fatalf("发送第 %d 条 @worker-1 失败: %v", i, err)
		}
	}
	select {
	case <-resumeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("dormant stopped 成员收到 @mention 后未触发复活 Resume")
	}

	// 在首次 Resume 阻塞期间，再从外部并发发起 3 次 reviveAgent，全部必须被单飞锁合并等待。
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- rt.reviveAgent(ctx, swarmID, "worker-1")
		}()
	}
	time.Sleep(40 * time.Millisecond)
	close(resumeRelease)
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatalf("并发单飞 reviveAgent 失败: %v", e)
		}
	}
	if got := resumeCount.Load(); got != 1 {
		t.Fatalf("单飞锁失效：期望仅调用 1 次 Resume，实际 %d 次", got)
	}

	// 验证所有 3 条积压唤醒消息全部送达复活后的新会话。
	waitUntilApp(t, 2*time.Second, "积压的 3 条唤醒消息全部送达复活会话", func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		var joined strings.Builder
		for _, sc := range runner.sendCalls {
			if sc.Handle.AgentID != origAg.ID {
				joined.WriteString(sc.Req.Prompt)
				joined.WriteByte('\n')
			}
		}
		s := joined.String()
		return strings.Contains(s, "并发唤醒指令-1") &&
			strings.Contains(s, "并发唤醒指令-2") &&
			strings.Contains(s, "并发唤醒指令-3")
	})

	// 核验步骤 ①：旧令牌已吊销（403），新令牌有效（200）。
	if code := postJSONRPCStatus(t, origMCPURL); code != http.StatusForbidden {
		t.Fatalf("复活后旧归因令牌必须吊销返回 403，实际 %d", code)
	}
	runner.mu.Lock()
	resumedReq := runner.resumeCalls[0]
	runner.mu.Unlock()
	if resumedReq.NativeSessionID != origAg.SessionID {
		t.Fatalf("Resume 应携带原 SessionID %q，实际 %q", origAg.SessionID, resumedReq.NativeSessionID)
	}
	if resumedReq.Spawn.MCPEndpointURL == "" || resumedReq.Spawn.MCPEndpointURL == origMCPURL {
		t.Fatalf("Resume 应重签新归因令牌端点，old=%s new=%s", origMCPURL, resumedReq.Spawn.MCPEndpointURL)
	}
	if code := postJSONRPCStatus(t, resumedReq.Spawn.MCPEndpointURL); code != http.StatusOK {
		t.Fatalf("新签归因令牌应有效返回 200，实际 %d", code)
	}

	// 核验步骤 ③ 四表同步 + Store.SaveAgent + SliceID 与换血计数保留。
	revivedAg, err := rt.Store().GetAgent(ctx, swarmID, "worker-1")
	if err != nil {
		t.Fatalf("读取复活后 worker-1 失败: %v", err)
	}
	if revivedAg.ID == origAg.ID || revivedAg.State == core.AgentStateStopped || revivedAg.HolderUDS != "/tmp/nh-resumed-1.sock" {
		t.Fatalf("Store.SaveAgent 未同步复活后状态: %+v", revivedAg)
	}
	// 表 1：observingRunner.sessions 已切换为新会话并重启 watcher。
	if obsH, ok := rt.runner.sessionForAgent(revivedAg.ID); !ok || obsH.AgentID != revivedAg.ID {
		t.Fatalf("observingRunner.sessions 未同步新会话 %s", revivedAg.ID)
	}
	// 表 2：mcp.Engine.sessions 已切换为新句柄（通过 cancel 验证可精确路由至新会话）。
	if _, err := rt.Engine().InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{"action":"cancel","name":"worker-1"}`)); err != nil {
		t.Fatalf("mcp.Engine.sessions 未同步新会话，cancel 失败: %v", err)
	}
	// 表 3：arbiter.Engine.TrackAgent 保留原 SliceID="slice-core" 且 Guard 换血计数仍为 1。
	meta, ok := rt.Arbiter().Monitor().AgentSnapshot(swarmID, "worker-1")
	if !ok || meta.SliceID != "slice-core" || meta.AgentID != revivedAg.ID {
		t.Fatalf("Arbiter 追踪元数据未保留原 SliceID 或未更新 AgentID: ok=%v meta=%+v", ok, meta)
	}
	if got := rt.Arbiter().Guard().Replacements(swarmID, "slice-core"); got != 1 {
		t.Fatalf("复活绝不可重置切片换血计数，期望 1 实际 %d", got)
	}

	// 验证第三级降级：再次退出后让 Reattach 与 Resume 双双失败 -> 走原 WorkDir/WorktreeBranch + ground_truth_handoff 重新 Spawn！
	rt.Arbiter().MarkDonePosted(swarmID, "worker-1")
	runner.emit(revivedAg.ID, core.RunnerEvent{Kind: core.RunnerEventExited, ExitCode: 0})
	waitUntilApp(t, 2*time.Second, "worker-1 再次退出进入 stopped", func() bool {
		ag, e := rt.Store().GetAgent(ctx, swarmID, "worker-1")
		return e == nil && ag.State == core.AgentStateStopped
	})
	runner.resumeFn = func(context.Context, core.ResumeRequest) (core.SessionHandle, error) {
		return core.SessionHandle{}, fmt.Errorf("%w: native session expired", core.ErrNotFound)
	}

	if _, err := rt.Engine().InvokeTool(ctx, coordCall, "post", json.RawMessage(`{
		"to":"@worker-1","text":"@worker-1 第三级降级 Spawn 唤醒"
	}`)); err != nil {
		t.Fatalf("发送降级唤醒消息失败: %v", err)
	}

	waitUntilApp(t, 2*time.Second, "降级 Spawn 复活并收到 ground_truth_handoff + 唤醒消息", func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return len(runner.spawnCalls) >= 2 && len(runner.sendCalls) > 0 &&
			strings.Contains(runner.sendCalls[len(runner.sendCalls)-1].Req.Prompt, "第三级降级 Spawn 唤醒")
	})

	runner.mu.Lock()
	reviveSpawnReq := runner.spawnCalls[len(runner.spawnCalls)-1]
	lastTurnPrompt := runner.sendCalls[len(runner.sendCalls)-1].Req.Prompt
	runner.mu.Unlock()
	if reviveSpawnReq.WorkDir != origAg.WorkDir {
		t.Fatalf("降级 Spawn 必须沿用原 WorkDir %q，实际 %q", origAg.WorkDir, reviveSpawnReq.WorkDir)
	}
	if !strings.Contains(lastTurnPrompt, "[ground_truth_handoff]") || !strings.Contains(lastTurnPrompt, "nerv/slice-core-branch") {
		t.Fatalf("降级 Spawn 首回合应携带 ground_truth_handoff 与原 worktree_branch，实际:\n%s", lastTurnPrompt)
	}
	// 再次确认 SliceID 与换血计数依旧保留！
	meta2, ok := rt.Arbiter().Monitor().AgentSnapshot(swarmID, "worker-1")
	if !ok || meta2.SliceID != "slice-core" {
		t.Fatalf("降级 Spawn 后 SliceID 必须仍为 slice-core，实际 ok=%v meta=%+v", ok, meta2)
	}
	if got := rt.Arbiter().Guard().Replacements(swarmID, "slice-core"); got != 1 {
		t.Fatalf("降级 Spawn 后切片换血计数必须仍为 1，实际 %d", got)
	}
}

// TestStartupRecoveryAndDetachHoldersOnCloseBoundary 验证：
// 1. 默认 Runtime.Close() 100% 保持 killAll（不调用 Detach）；
// 2. DetachHoldersOnClose=true / CloseDetach 时调用 Detach（不调用 Kill），保留 HolderUDS 与存活进程；
// 3. 新 Runtime 启动扫描 active 蜂群：活 HolderUDS 自动 Reattach 接回四表，死 HolderUDS 落 stopped 并登记为 dormant 可点名复活（含 DM 触发）。
func TestStartupRecoveryAndDetachHoldersOnCloseBoundary(t *testing.T) {
	ctx := context.Background()

	// 1. 验证默认 Close() 保持 killAll 契约。
	defaultRunner := newP02FakeRunner()
	rtDefault, err := New(ctx, Config{
		DataDir:        t.TempDir(),
		WorkDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		Runner:         defaultRunner,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建默认 Runtime 失败: %v", err)
	}
	sRaw, err := rtDefault.Engine().InvokeTool(ctx, mcp.CallContext{AgentName: "coordinator", Role: mcp.RolePreSwarm}, "nerv", json.RawMessage(`{"action":"start","title":"默认Close测试"}`))
	if err != nil {
		t.Fatalf("启群失败: %v", err)
	}
	swDef := sRaw.(map[string]any)["swarm_id"].(string)
	if _, err := rtDefault.Engine().InvokeTool(ctx, mcp.CallContext{SwarmID: swDef, AgentName: "coordinator", Role: mcp.RoleCoordinator}, "agent", json.RawMessage(`{"action":"spawn","name":"w-kill","workspace":"inherit","brief":"默认关闭必须Kill"}`)); err != nil {
		t.Fatalf("派生 w-kill 失败: %v", err)
	}
	if err := rtDefault.Close(ctx); err != nil {
		t.Fatalf("默认 Close 失败: %v", err)
	}
	defaultRunner.mu.Lock()
	killN := len(defaultRunner.killCalls)
	detachN := len(defaultRunner.detachCalls)
	defaultRunner.mu.Unlock()
	if killN != 1 || detachN != 0 {
		t.Fatalf("默认 Close 必须执行 killAll 且不执行 Detach，实际 kill=%d detach=%d", killN, detachN)
	}

	// 2. 验证 DetachHoldersOnClose=true 热重启 + 新 Runtime 启动恢复（活 holder Reattach + 死 holder 落 stopped 可复活）。
	sharedDataDir := t.TempDir()
	sharedWorkDir := t.TempDir()

	r1 := newP02FakeRunner()
	rt1, err := New(ctx, Config{
		DataDir:              sharedDataDir,
		WorkDir:              sharedWorkDir,
		ListenAddr:           "127.0.0.1:0",
		NodeID:               "restart-node",
		Runner:               r1,
		DefaultHarness:       "claude",
		DetachHoldersOnClose: true,
	})
	if err != nil {
		t.Fatalf("创建热重启 Runtime 1 失败: %v", err)
	}
	sRaw1, err := rt1.Engine().InvokeTool(ctx, mcp.CallContext{AgentName: "coordinator", Role: mcp.RolePreSwarm}, "nerv", json.RawMessage(`{"action":"start","title":"热重启恢复测试"}`))
	if err != nil {
		t.Fatalf("启群失败: %v", err)
	}
	swarmID := sRaw1.(map[string]any)["swarm_id"].(string)
	coord1 := mcp.CallContext{SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator}

	for _, name := range []string{"worker-live", "worker-dead"} {
		body, _ := json.Marshal(map[string]any{
			"action": "spawn", "name": name, "workspace": "inherit", "brief": "切片 " + name,
		})
		if _, err := rt1.Engine().InvokeTool(ctx, coord1, "agent", body); err != nil {
			t.Fatalf("派生 %s 失败: %v", name, err)
		}
	}
	liveBefore, _ := rt1.Store().GetAgent(ctx, swarmID, "worker-live")
	deadBefore, _ := rt1.Store().GetAgent(ctx, swarmID, "worker-dead")
	if liveBefore.HolderUDS == "" || deadBefore.HolderUDS == "" {
		t.Fatalf("Spawn 后必须持久化 HolderUDS: live=%+v dead=%+v", liveBefore, deadBefore)
	}

	// 热重启退出：仅 Detach，不 Kill！
	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("DetachHoldersOnClose Close 失败: %v", err)
	}
	r1.mu.Lock()
	if len(r1.detachCalls) != 2 || len(r1.killCalls) != 0 {
		t.Fatalf("DetachHoldersOnClose=true 应 Detach 2 个成员且 Kill=0，实际 detach=%d kill=%d", len(r1.detachCalls), len(r1.killCalls))
	}
	r1.mu.Unlock()

	// 启动新 Runtime 2（同一 DataDir）：仅 worker-live 的 HolderUDS 可 Reattach，worker-dead Reattach 失败。
	r2 := newP02FakeRunner()
	r2.reattachFn = func(_ context.Context, req core.ReattachRequest) (core.SessionHandle, error) {
		if req.HolderUDS == liveBefore.HolderUDS {
			return core.SessionHandle{
				AgentID:   req.AgentID,
				Harness:   req.Harness,
				SessionID: req.SessionID,
				HolderUDS: req.HolderUDS,
			}, nil
		}
		return core.SessionHandle{}, fmt.Errorf("%w: holder已退出", core.ErrNotFound)
	}
	r2.resumeFn = func(_ context.Context, req core.ResumeRequest) (core.SessionHandle, error) {
		return core.SessionHandle{
			AgentID:   req.Spawn.AgentID,
			Harness:   req.Spawn.Harness,
			SessionID: req.NativeSessionID,
			HolderUDS: "/tmp/nh-dead-resumed.sock",
		}, nil
	}

	rt2, err := New(ctx, Config{
		DataDir:        sharedDataDir,
		WorkDir:        sharedWorkDir,
		ListenAddr:     "127.0.0.1:0",
		NodeID:         "restart-node",
		Runner:         r2,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("重启创建 Runtime 2 失败: %v", err)
	}
	defer rt2.Close(context.Background())

	// 核验启动恢复结果：worker-live 已接入四表（waiting），worker-dead 落 stopped 且在 deliveryPump 为 dormant。
	liveAfter, err := rt2.Store().GetAgent(ctx, swarmID, "worker-live")
	if err != nil || liveAfter.State != core.AgentStateWaiting || liveAfter.ID != liveBefore.ID {
		t.Fatalf("worker-live 应自动 Reattach 恢复为 waiting，实际: ag=%+v err=%v", liveAfter, err)
	}
	if _, ok := rt2.runner.sessionForAgent(liveAfter.ID); !ok {
		t.Fatal("worker-live Reattach 后应注册到 observingRunner.sessions")
	}
	if _, ok := rt2.Arbiter().Monitor().AgentSnapshot(swarmID, "worker-live"); !ok {
		t.Fatal("worker-live Reattach 后应注册到 Arbiter Monitor")
	}

	deadAfter, err := rt2.Store().GetAgent(ctx, swarmID, "worker-dead")
	if err != nil || deadAfter.State != core.AgentStateStopped || deadAfter.HolderUDS != "" {
		t.Fatalf("worker-dead Reattach 失败后应落盘 stopped 并清空失效 HolderUDS，实际: ag=%+v err=%v", deadAfter, err)
	}

	// 验证 worker-live 可直接收到 @worker-live 推送，worker-dead 收到私聊 dm:worker-dead 自动经 Resume 复活并收消息！
	coord2 := mcp.CallContext{SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator}
	if _, err := rt2.Engine().InvokeTool(ctx, coord2, "post", json.RawMessage(`{"to":"@worker-live","text":"@worker-live 重附着直达测试"}`)); err != nil {
		t.Fatalf("发送 @worker-live 失败: %v", err)
	}
	if _, err := rt2.Engine().InvokeTool(ctx, coord2, "post", json.RawMessage(`{"to":"dm:worker-dead","text":"私聊唤醒已停止的 worker-dead"}`)); err != nil {
		t.Fatalf("发送 dm:worker-dead 失败: %v", err)
	}

	waitUntilApp(t, 2*time.Second, "worker-live 收到直达消息且 worker-dead 经 DM 复活收到私聊", func() bool {
		r2.mu.Lock()
		defer r2.mu.Unlock()
		gotLive, gotDead := false, false
		for _, sc := range r2.sendCalls {
			if strings.Contains(sc.Req.Prompt, "重附着直达测试") {
				gotLive = true
			}
			if strings.Contains(sc.Req.Prompt, "私聊唤醒已停止的 worker-dead") {
				gotDead = true
			}
		}
		return gotLive && gotDead
	})

	deadRevived, err := rt2.Store().GetAgent(ctx, swarmID, "worker-dead")
	if err != nil || deadRevived.State == core.AgentStateStopped || deadRevived.HolderUDS != "/tmp/nh-dead-resumed.sock" {
		t.Fatalf("worker-dead 应已被 DM 复活，实际: ag=%+v err=%v", deadRevived, err)
	}

	// 3. 验证默认配置 Runtime 显式调用 CloseDetach(ctx) 同样只分离保活不 Kill。
	explicitDetachRunner := newP02FakeRunner()
	rtExplicit, err := New(ctx, Config{
		DataDir:        t.TempDir(),
		WorkDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		Runner:         explicitDetachRunner,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建显式 CloseDetach Runtime 失败: %v", err)
	}
	sRawExp, err := rtExplicit.Engine().InvokeTool(ctx, mcp.CallContext{AgentName: "coordinator", Role: mcp.RolePreSwarm}, "nerv", json.RawMessage(`{"action":"start","title":"显式CloseDetach测试"}`))
	if err != nil {
		t.Fatalf("启群失败: %v", err)
	}
	swExp := sRawExp.(map[string]any)["swarm_id"].(string)
	if _, err := rtExplicit.Engine().InvokeTool(ctx, mcp.CallContext{SwarmID: swExp, AgentName: "coordinator", Role: mcp.RoleCoordinator}, "agent", json.RawMessage(`{"action":"spawn","name":"w-det","workspace":"inherit","brief":"显式分离测试"}`)); err != nil {
		t.Fatalf("派生 w-det 失败: %v", err)
	}
	if err := rtExplicit.CloseDetach(ctx); err != nil {
		t.Fatalf("显式 CloseDetach 失败: %v", err)
	}
	explicitDetachRunner.mu.Lock()
	expDetachN := len(explicitDetachRunner.detachCalls)
	expKillN := len(explicitDetachRunner.killCalls)
	explicitDetachRunner.mu.Unlock()
	if expDetachN != 1 || expKillN != 0 {
		t.Fatalf("显式 CloseDetach 应 Detach=1 且 Kill=0，实际 detach=%d kill=%d", expDetachN, expKillN)
	}
}

// TestReviveReattachPreservesOriginalTokenAndAccumulatesUsage 回归验证审查指出的两项关键缺陷：
//  1. Reattach 复活存活进程时不提前吊销旧归因令牌（原端点继续返回 HTTP 200，且不泄漏冗余新令牌）；三路均失败也不破坏旧令牌；
//  2. 复活/重附着后首回合无 TurnID 事件在历史 Usage 基线上正确累加（不冲零历史 Turns/Tokens/Cost），
//     且 syntheticTurnSeq 续号生成 turn-2，绝不撞覆 vnext_usage_ledger 中的历史 turn-1 记录。
func TestReviveReattachPreservesOriginalTokenAndAccumulatesUsage(t *testing.T) {
	ctx := context.Background()
	runner := newP02FakeRunner()
	var turnIdx atomic.Int32
	runner.sendTurnFn = func(_ context.Context, handle core.SessionHandle, _ core.TurnRequest) (string, error) {
		n := turnIdx.Add(1)
		// 刻意传空 TurnID 模拟未上报原生 TurnID 的驱动，检验 syntheticTurnSeq 续号防撞覆。
		runner.emit(handle.AgentID, core.RunnerEvent{
			Kind:       core.RunnerEventTurnStarted,
			ObservedAt: time.Now().UTC(),
		})
		cost := 0.01
		inTok, outTok := int64(100), int64(40)
		if n >= 2 {
			cost = 0.025
			inTok, outTok = 250, 90
		}
		runner.emit(handle.AgentID, core.RunnerEvent{
			Kind:                 core.RunnerEventUsage,
			UsageScope:           core.UsageScopeTurnTotal,
			BillableInputTokens:  inTok,
			BillableOutputTokens: outTok,
			CostUSD:              &cost,
			ObservedAt:           time.Now().UTC(),
		})
		runner.emit(handle.AgentID, core.RunnerEvent{
			Kind:       core.RunnerEventTurnDone,
			Text:       fmt.Sprintf("ok-%d", n),
			ObservedAt: time.Now().UTC(),
		})
		return fmt.Sprintf("ret-%d", n), nil
	}

	rt, err := New(ctx, Config{
		DataDir:        t.TempDir(),
		WorkDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NodeID:         "p02-reattach-node",
		Runner:         runner,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	startRaw, err := rt.Engine().InvokeTool(ctx, mcp.CallContext{
		AgentName: "coordinator", Role: mcp.RolePreSwarm,
	}, "nerv", json.RawMessage(`{"action":"start","title":"Reattach 令牌与遥测累加回归"}`))
	if err != nil {
		t.Fatalf("启群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)
	coordCall := mcp.CallContext{SwarmID: swarmID, AgentName: "coordinator", Role: mcp.RoleCoordinator}

	if _, err := rt.Engine().InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{
		"action":"spawn","name":"worker-1","workspace":"inherit","brief":"初始回合"
	}`)); err != nil {
		t.Fatalf("派生 worker-1 失败: %v", err)
	}

	waitUntilApp(t, 2*time.Second, "worker-1 首回合完成并落盘 Usage", func() bool {
		ag, e := rt.Store().GetAgent(ctx, swarmID, "worker-1")
		return e == nil && ag.State == core.AgentStateWaiting && ag.Usage != nil && ag.Usage.Turns == 1
	})

	runner.mu.Lock()
	origMCPURL := runner.spawnCalls[0].MCPEndpointURL
	runner.mu.Unlock()
	if code := postJSONRPCStatus(t, origMCPURL); code != http.StatusOK {
		t.Fatalf("初始归因令牌应有效返回 200，实际 %d", code)
	}
	origAg, err := rt.Store().GetAgent(ctx, swarmID, "worker-1")
	if err != nil {
		t.Fatalf("读取 worker-1 失败: %v", err)
	}

	// 模拟同进程因投递通道短暂失联转入 stopped，但底层 holder.sock 仍存活可 Reattach。
	rt.runner.dropDeadSession(origAg.ID)
	rt.delivery.markDormant(swarmID, "worker-1", origAg.ID)
	origAg.State = core.AgentStateStopped
	if err := rt.Store().SaveAgent(ctx, origAg); err != nil {
		t.Fatalf("标记 stopped 失败: %v", err)
	}

	// 1. 先验证三路复活全部失败时不会提前吊销原令牌。
	runner.reattachFn = func(context.Context, core.ReattachRequest) (core.SessionHandle, error) {
		return core.SessionHandle{}, fmt.Errorf("%w: transient reattach err", core.ErrNotFound)
	}
	runner.resumeFn = func(context.Context, core.ResumeRequest) (core.SessionHandle, error) {
		return core.SessionHandle{}, fmt.Errorf("%w: transient resume err", core.ErrUnsupported)
	}
	runner.spawnFn = func(context.Context, core.SpawnRequest) (core.SessionHandle, error) {
		return core.SessionHandle{}, errors.New("transient spawn err")
	}
	if err := rt.reviveAgent(ctx, swarmID, "worker-1"); err == nil {
		t.Fatal("三路全部失败时 reviveAgent 应返回错误")
	}
	if code := postJSONRPCStatus(t, origMCPURL); code != http.StatusOK {
		t.Fatalf("三路复活失败不应提前吊销原令牌，期望 200 实际 %d", code)
	}

	// 2. 启用 Reattach 成功，经 @worker-1 触发复活，验证原归因令牌继续返回 HTTP 200 且不走 Resume/Spawn。
	runner.spawnFn = nil
	runner.reattachFn = func(_ context.Context, req core.ReattachRequest) (core.SessionHandle, error) {
		return core.SessionHandle{
			AgentID:   req.AgentID,
			Harness:   req.Harness,
			SessionID: req.SessionID,
			HolderUDS: req.HolderUDS,
		}, nil
	}
	if _, err := rt.Engine().InvokeTool(ctx, coordCall, "post", json.RawMessage(`{
		"to":"@worker-1","text":"@worker-1 经 Reattach 复活执行第二回合"
	}`)); err != nil {
		t.Fatalf("发送 @worker-1 失败: %v", err)
	}

	waitUntilApp(t, 2*time.Second, "Reattach 复活并完成第二回合遥测累加", func() bool {
		ag, e := rt.Store().GetAgent(ctx, swarmID, "worker-1")
		return e == nil && ag.State == core.AgentStateWaiting && ag.Usage != nil && ag.Usage.Turns == 2
	})

	if code := postJSONRPCStatus(t, origMCPURL); code != http.StatusOK {
		t.Fatalf("Reattach 复活存活进程后，原归因 MCP 令牌必须保持 HTTP 200，实际 %d", code)
	}

	afterAg, err := rt.Store().GetAgent(ctx, swarmID, "worker-1")
	if err != nil {
		t.Fatalf("读取复活后 worker-1 失败: %v", err)
	}
	if afterAg.Usage == nil || afterAg.Usage.Turns != 2 || afterAg.Usage.UsageReportedTurns != 2 ||
		afterAg.Usage.BillableInputTokens != 350 || afterAg.Usage.BillableOutputTokens != 130 ||
		afterAg.Usage.KnownCostUSD < 0.034 || afterAg.Usage.KnownCostUSD > 0.036 {
		t.Fatalf("复活后 AgentInfo.Usage 应在历史基线上累加（2 turns / 350 in / 130 out / $0.035），实际: %+v", afterAg.Usage)
	}

	recs, err := rt.rawStore.ListUsageRecords(ctx, swarmID, "worker-1")
	if err != nil {
		t.Fatalf("读取 vnext_usage_ledger 失败: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("无 TurnID 驱动复活后不应撞覆历史 turn-1 台账，期望 2 条记录，实际 %d 条: %+v", len(recs), recs)
	}
	turnIDs := []string{recs[0].TurnID, recs[1].TurnID}
	slices.Sort(turnIDs)
	if !slices.Equal(turnIDs, []string{"turn-1", "turn-2"}) {
		t.Fatalf("期望台账包含 [turn-1 turn-2]，实际: %v", turnIDs)
	}
}
