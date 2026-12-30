package app_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestSilentTurnEndWakesParentAndZeroNoiseOnNormalOrCancelledTurns 验证 P1-2：
// 1. 正常通过 post(done=true) / room(post) / forum(post) 发帖汇报的 Worker 结束回合后 100% 零系统告警；
// 2. Worker 回合无发帖静默 TurnDone 或 TurnFailed 时，<1s 内向主板写入系统提示并即时唤醒阻塞中的父节点 wait（含 reason 与运维日志）；
// 3. 分层 Helper（ParentName=worker-lead）静默结束回合时精确唤醒父节点 worker-lead 而非误报给 coordinator；
// 4. 父节点主动 agent(cancel) 或 agent(kill) 终止回合/成员时不误报系统告警。
func TestSilentTurnEndWakesParentAndZeroNoiseOnNormalOrCancelledTurns(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	logBuf := &syncLogBuffer{}

	type turnAction func(tctx context.Context, handle core.SessionHandle) error
	var (
		actMu      sync.Mutex
		actions    = make(map[string]turnAction)
		startedChs = make(map[string]chan struct{})
	)
	setAction := func(agentName string, fn turnAction) {
		actMu.Lock()
		actions[agentName] = fn
		actMu.Unlock()
	}
	getStartedCh := func(agentName string) chan struct{} {
		actMu.Lock()
		defer actMu.Unlock()
		ch, ok := startedChs[agentName]
		if !ok {
			ch = make(chan struct{})
			startedChs[agentName] = ch
		}
		return ch
	}

	mockRunner := driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "codex", Available: true, Models: []string{"gpt-5.4"}},
			{Name: "antigravity", Available: true, Models: []string{"gemini-3-pro"}},
		}),
		driverbridge.WithMockTurnHandler(func(tctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			agentName := extractSelfNameFromPrompt(req.Prompt)
			if ch := getStartedCh(agentName); ch != nil {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
			actMu.Lock()
			fn := actions[agentName]
			actMu.Unlock()
			if fn != nil {
				return fn(tctx, handle)
			}
			emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: "ok"})
			return nil
		}),
	)

	rt, err := app.New(ctx, app.Config{
		DataDir:     t.TempDir(),
		WorkDir:     workDir,
		ListenAddr:  "127.0.0.1:0",
		Runner:      mockRunner,
		LogWriter:   logBuf,
		WaitTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 8 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title:   "静默回合告警与早醒测试",
		WorkDir: workDir,
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: %d %s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 创建一个开放会议室用于验证 room(post) 计为本回合已发帖。
	roomOpenRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "room", map[string]any{
		"action": "open",
		"topic":  "正常汇报验证室",
		"mode":   "open",
	})
	if isErr {
		t.Fatalf("创建会议室失败: %s", errMsg)
	}
	roomID := roomOpenRes["room_id"].(string)

	// ---------- 场景 1：正常发帖（post(done=true) / room(post) / forum(post)）结束回合零系统告警 ----------
	setAction("w-post-done", func(_ context.Context, _ core.SessionHandle) error {
		_, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "w-post-done",
			mcp.HeaderRole:  "worker",
		}, "post", map[string]any{
			"to":   "@coordinator",
			"text": "@coordinator [done] 已完成修复并通过回归单测",
			"done": true,
		})
		if isErr {
			return errors.New("post 失败: " + msg)
		}
		return nil
	})
	setAction("w-room-post", func(_ context.Context, _ core.SessionHandle) error {
		_, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "w-room-post",
			mcp.HeaderRole:  "worker",
		}, "room", map[string]any{
			"action":  "post",
			"room_id": roomID,
			"text":    "已在会议室提交本回合核验记录",
		})
		if isErr {
			return errors.New("room(post) 失败: " + msg)
		}
		return nil
	})
	setAction("w-forum-post", func(_ context.Context, _ core.SessionHandle) error {
		_, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "w-forum-post",
			mcp.HeaderRole:  "worker",
		}, "forum", map[string]any{
			"action":   "post",
			"category": "pitfall",
			"title":    "跨驱动测试记录",
			"text":     "已在论坛沉淀复盘结论",
		})
		if isErr {
			return errors.New("forum(post) 失败: " + msg)
		}
		return nil
	})

	for _, name := range []string{"w-post-done", "w-room-post", "w-forum-post"} {
		_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
			"action":    "spawn",
			"name":      name,
			"harness":   "codex",
			"workspace": "inherit",
			"brief":     "正常发帖测试 " + name,
		})
		if isErr {
			t.Fatalf("spawn %s 失败: %s", name, errMsg)
		}
		waitUntil(t, 2*time.Second, name+" 回合结束转入 waiting", func() bool {
			ag, err := rt.Store().GetAgent(ctx, swarmID, name)
			return err == nil && ag.State == core.AgentStateWaiting
		})
	}
	time.Sleep(100 * time.Millisecond)
	msgsAfterNormal, err := rt.Store().ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: swarmID, Limit: 50})
	if err != nil {
		t.Fatalf("读取主板消息失败: %v", err)
	}
	for _, m := range msgsAfterNormal.Messages {
		if m.SenderName == "system" && strings.Contains(m.Text, "本回合已结束但未发帖汇报") {
			t.Fatalf("正常发帖结单的 Worker 不得触发系统静默告警，实际收到: %+v", m)
		}
	}

	// ---------- 场景 2a：只读 verifier 无发帖静默 TurnDone -> <1s 即时唤醒主控 wait ----------
	releaseSilentDone := make(chan struct{})
	setAction("v-silent-done", func(_ context.Context, _ core.SessionHandle) error {
		<-releaseSilentDone
		return nil
	})
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "v-silent-done",
		"role":      "verifier",
		"harness":   "antigravity",
		"workspace": "inherit",
		"brief":     "模拟 AGY 权限拒批后无发帖静默结束回合",
	})
	if isErr {
		t.Fatalf("spawn v-silent-done 失败: %s", errMsg)
	}
	select {
	case <-getStartedCh("v-silent-done"):
	case <-time.After(2 * time.Second):
		t.Fatal("等待 v-silent-done 进入回合超时")
	}

	headBeforeSilent, err := rt.Store().HeadSeq(ctx, swarmID)
	if err != nil {
		t.Fatalf("读取 HeadSeq 失败: %v", err)
	}
	waitResCh := make(chan map[string]any, 1)
	go func() {
		res, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "wait", map[string]any{
			"since":         headBeforeSilent,
			"mentions_only": true,
			"timeout_sec":   5,
		})
		if isErr {
			waitResCh <- map[string]any{"_error": msg}
			return
		}
		waitResCh <- res
	}()
	waitUntil(t, 2*time.Second, "等待主控进入 wait 阻塞", func() bool {
		return rt.Engine().IsWaiting(swarmID, "coordinator")
	})

	wakeStart := time.Now()
	close(releaseSilentDone)

	select {
	case wRes := <-waitResCh:
		elapsed := time.Since(wakeStart)
		if e, bad := wRes["_error"].(string); bad {
			t.Fatalf("主控 wait 返回错误: %s", e)
		}
		if wRes["status"] != "events" {
			t.Fatalf("静默 TurnDone 必须在 <1s 内唤醒主控 wait，实际: %+v", wRes)
		}
		if elapsed >= time.Second {
			t.Fatalf("静默 TurnDone 唤醒耗时应 <1s，实际 %v", elapsed)
		}
		msgs := wRes["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("应收到 1 条系统告警消息，实际 %+v", msgs)
		}
		m0 := msgs[0].(map[string]any)
		text := m0["text"].(string)
		if m0["sender_name"] != "system" ||
			!strings.Contains(text, "[system] @coordinator 成员 v-silent-done 本回合已结束但未发帖汇报（state=waiting）") {
			t.Fatalf("系统告警消息格式不符: %+v", m0)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("主控 wait 未在 1 秒内被静默 TurnDone 唤醒")
	}

	// ---------- 场景 2b：Worker 回合 TurnFailed 且未发帖 -> <1s 即时唤醒主控 wait 并附 reason ----------
	releaseSilentFail := make(chan struct{})
	setAction("v-silent-fail", func(_ context.Context, _ core.SessionHandle) error {
		<-releaseSilentFail
		return errors.New("aborted: permission denied on mamba")
	})
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "v-silent-fail",
		"role":      "verifier",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "模拟 Codex 权限拒批中断回合",
	})
	if isErr {
		t.Fatalf("spawn v-silent-fail 失败: %s", errMsg)
	}
	select {
	case <-getStartedCh("v-silent-fail"):
	case <-time.After(2 * time.Second):
		t.Fatal("等待 v-silent-fail 进入回合超时")
	}

	headBeforeFail, err := rt.Store().HeadSeq(ctx, swarmID)
	if err != nil {
		t.Fatalf("读取 HeadSeq 失败: %v", err)
	}
	waitFailCh := make(chan map[string]any, 1)
	go func() {
		res, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "wait", map[string]any{
			"since":         headBeforeFail,
			"mentions_only": true,
			"timeout_sec":   5,
		})
		if isErr {
			waitFailCh <- map[string]any{"_error": msg}
			return
		}
		waitFailCh <- res
	}()
	waitUntil(t, 2*time.Second, "等待主控进入 wait 阻塞（TurnFailed 场景）", func() bool {
		return rt.Engine().IsWaiting(swarmID, "coordinator")
	})

	failStart := time.Now()
	close(releaseSilentFail)

	select {
	case wRes := <-waitFailCh:
		elapsed := time.Since(failStart)
		if e, bad := wRes["_error"].(string); bad {
			t.Fatalf("主控 wait 返回错误: %s", e)
		}
		if wRes["status"] != "events" || elapsed >= time.Second {
			t.Fatalf("TurnFailed 必须在 <1s 内唤醒主控 wait，实际 status=%v elapsed=%v", wRes["status"], elapsed)
		}
		m0 := wRes["messages"].([]any)[0].(map[string]any)
		text := m0["text"].(string)
		if !strings.Contains(text, "[system] @coordinator 成员 v-silent-fail 本回合已结束但未发帖汇报（state=waiting, reason=aborted: permission denied on mamba）") {
			t.Fatalf("TurnFailed 告警消息缺少预期 reason: %q", text)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("主控 wait 未在 1 秒内被 TurnFailed 唤醒")
	}

	// 核验生命周期运维日志已记录静默结束事件。
	waitUntil(t, 2*time.Second, "等待运维日志记录静默回合告警", func() bool {
		out := logBuf.String()
		return strings.Contains(out, "成员静默结束回合未发帖 swarm="+swarmID+" agent=v-silent-done parent=coordinator") &&
			strings.Contains(out, "成员静默结束回合未发帖 swarm="+swarmID+" agent=v-silent-fail parent=coordinator state=waiting reason=aborted: permission denied on mamba")
	})

	// ---------- 场景 2c：depth=2 Helper 静默结束回合 -> 唤醒其父节点 worker-lead 而非 coordinator ----------
	setAction("worker-lead", func(_ context.Context, _ core.SessionHandle) error {
		_, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "worker-lead",
			mcp.HeaderRole:  "worker",
		}, "post", map[string]any{
			"text": "worker-lead 已就绪，准备派生子 Helper",
		})
		if isErr {
			return errors.New("worker-lead post 失败: " + msg)
		}
		return nil
	})
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action":    "spawn",
		"name":      "worker-lead",
		"harness":   "codex",
		"workspace": "inherit",
		"brief":     "负责派生子 Helper",
	})
	if isErr {
		t.Fatalf("spawn worker-lead 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "worker-lead 首回合结束进入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(ctx, swarmID, "worker-lead")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	releaseHelper := make(chan struct{})
	setAction("helper-silent", func(_ context.Context, _ core.SessionHandle) error {
		<-releaseHelper
		return nil
	})
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "worker-lead",
		mcp.HeaderRole:  "worker",
	}, "agent", map[string]any{
		"action":    "spawn",
		"name":      "helper-silent",
		"harness":   "antigravity",
		"workspace": "inherit",
		"brief":     "子任务静默中断测试",
	})
	if isErr {
		t.Fatalf("worker-lead spawn helper-silent 失败: %s", errMsg)
	}
	select {
	case <-getStartedCh("helper-silent"):
	case <-time.After(2 * time.Second):
		t.Fatal("等待 helper-silent 进入回合超时")
	}

	headBeforeHelper, err := rt.Store().HeadSeq(ctx, swarmID)
	if err != nil {
		t.Fatalf("读取 HeadSeq 失败: %v", err)
	}
	leadWaitCh := make(chan map[string]any, 1)
	go func() {
		res, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "worker-lead",
			mcp.HeaderRole:  "worker",
		}, "wait", map[string]any{
			"since":         headBeforeHelper,
			"mentions_only": true,
			"timeout_sec":   5,
		})
		if isErr {
			leadWaitCh <- map[string]any{"_error": msg}
			return
		}
		leadWaitCh <- res
	}()
	waitUntil(t, 2*time.Second, "等待 worker-lead 进入 wait 阻塞", func() bool {
		return rt.Engine().IsWaiting(swarmID, "worker-lead")
	})

	close(releaseHelper)
	select {
	case wRes := <-leadWaitCh:
		if e, bad := wRes["_error"].(string); bad {
			t.Fatalf("worker-lead wait 返回错误: %s", e)
		}
		if wRes["status"] != "events" {
			t.Fatalf("helper-silent 静默结束必须唤醒父节点 worker-lead，实际: %+v", wRes)
		}
		m0 := wRes["messages"].([]any)[0].(map[string]any)
		text := m0["text"].(string)
		if !strings.Contains(text, "[system] @worker-lead 成员 helper-silent 本回合已结束但未发帖汇报（state=waiting）") {
			t.Fatalf("Helper 告警应点名父节点 @worker-lead，实际: %q", text)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("父节点 worker-lead 未在 1 秒内被 helper-silent 静默回合告警唤醒")
	}

	// ---------- 场景 3：父节点主动 agent(cancel) 与 agent(kill) 不误报系统告警 ----------
	setAction("w-cancelled", func(tctx context.Context, _ core.SessionHandle) error {
		<-tctx.Done()
		return tctx.Err()
	})
	setAction("w-killed", func(tctx context.Context, _ core.SessionHandle) error {
		<-tctx.Done()
		return tctx.Err()
	})

	for _, name := range []string{"w-cancelled", "w-killed"} {
		_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
			"action":    "spawn",
			"name":      name,
			"harness":   "codex",
			"workspace": "inherit",
			"brief":     "等待被父节点主动中断/终止",
		})
		if isErr {
			t.Fatalf("spawn %s 失败: %s", name, errMsg)
		}
		select {
		case <-getStartedCh(name):
		case <-time.After(2 * time.Second):
			t.Fatalf("等待 %s 进入回合超时", name)
		}
	}

	headBeforeCancelKill, err := rt.Store().HeadSeq(ctx, swarmID)
	if err != nil {
		t.Fatalf("读取 HeadSeq 失败: %v", err)
	}

	// 主动 CancelTurn。
	if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "cancel",
		"name":   "w-cancelled",
	}); isErr {
		t.Fatalf("agent(cancel) 失败: %s", errMsg)
	}
	waitUntil(t, 2*time.Second, "w-cancelled 中断后转入 waiting", func() bool {
		ag, err := rt.Store().GetAgent(ctx, swarmID, "w-cancelled")
		return err == nil && ag.State == core.AgentStateWaiting
	})

	// 主动 Kill。
	if _, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
		"action": "kill",
		"name":   "w-killed",
	}); isErr {
		t.Fatalf("agent(kill) 失败: %s", errMsg)
	}

	time.Sleep(150 * time.Millisecond)
	msgsAfterCancelKill, err := rt.Store().ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: swarmID,
		Since:   headBeforeCancelKill,
		Limit:   20,
	})
	if err != nil {
		t.Fatalf("读取 cancel/kill 后消息失败: %v", err)
	}
	for _, m := range msgsAfterCancelKill.Messages {
		if m.SenderName == "system" && (strings.Contains(m.Text, "w-cancelled") || strings.Contains(m.Text, "w-killed")) {
			t.Fatalf("父节点主动 cancel/kill 严禁误报静默回合系统告警，实际收到: %+v", m)
		}
	}

	// 主控对 headBeforeCancelKill 调用短 wait 必须返回 quiet（零误唤醒）。
	quietRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "wait", map[string]any{
		"since":         headBeforeCancelKill,
		"mentions_only": true,
		"timeout_sec":   1,
	})
	if isErr || quietRes["status"] != "quiet" {
		t.Fatalf("cancel/kill 后主控 wait 应保持 quiet，实际 err=%v (%s) res=%+v", isErr, errMsg, quietRes)
	}
}

func extractSelfNameFromPrompt(prompt string) string {
	idx := strings.Index(prompt, "name=")
	if idx < 0 {
		return ""
	}
	rest := prompt[idx+len("name="):]
	for i := 0; i < len(rest); i++ {
		if rest[i] == ' ' || rest[i] == ']' || rest[i] == '\n' {
			return rest[:i]
		}
	}
	return rest
}
