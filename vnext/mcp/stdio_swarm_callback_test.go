package mcp_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type swarmTransition struct {
	prev string
	next string
}

type transitionRecorder struct {
	mu   sync.Mutex
	list []swarmTransition
}

func (r *transitionRecorder) callback(prev, next string) {
	r.mu.Lock()
	r.list = append(r.list, swarmTransition{prev: prev, next: next})
	r.mu.Unlock()
}

func (r *transitionRecorder) snapshot() []swarmTransition {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.list)
}

// TestStdioOnSwarmChangedAllPaths 覆盖 StdioOptions / StdioProxyConfig 的 OnSwarmChanged 全路径：
// 1. nerv(start) / nerv(attach) / 重复 attach 去重 / 切换蜂群 / nerv(stop) / 重复 stop 去重；
// 2. ServeStdio 退出清理（携带活跃 swarmID 或 InitialSwarmID 时触发 (swarmID, "")，已 stop 则不重复触发）；
// 3. 静态模式 ensureStaticSwarmAttached 经 ServeStdioProxy 并发自动附着仅触发一次，退出时清理。
func TestStdioOnSwarmChangedAllPaths(t *testing.T) {
	t.Run("动态模式 start/attach/切换/stop 与去重", func(t *testing.T) {
		store := newMemStore()
		workDir := t.TempDir()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         newFakeRunner(),
			DefaultWorkDir: workDir,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		var rec transitionRecorder
		p := startDirectStdioPipe(t, context.Background(), mcp.StdioOptions{
			Engine:         eng,
			DefaultWorkDir: workDir,
			OnSwarmChanged: rec.callback,
		})

		// 1. nerv(start) -> ("", sw1)
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": "群一"}},
		})
		f1 := p.readFrame(2 * time.Second)
		payload1, isErr, txt1 := decodeToolTextJSON(t, f1)
		if isErr {
			t.Fatalf("nerv(start) 群一失败: %s", txt1)
		}
		sw1 := payload1["swarm_id"].(string)
		// 动态模式紧跟 list_changed 通知
		if notif := p.readFrame(2 * time.Second); notif.Method != "notifications/tools/list_changed" {
			t.Fatalf("期望 list_changed 通知，实际 %+v", notif)
		}

		// 2. 重复 nerv(attach) 同一个 sw1 -> prev == next，绝不触发回调
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "attach", "swarm_id": sw1}},
		})
		if _, isErr, txt := decodeToolTextJSON(t, p.readFrame(2*time.Second)); isErr {
			t.Fatalf("重复 attach sw1 失败: %s", txt)
		}

		// 3. 再启动新群 sw2 -> (sw1, sw2)
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": "群二"}},
		})
		payload2, isErr, txt2 := decodeToolTextJSON(t, p.readFrame(2*time.Second))
		if isErr {
			t.Fatalf("nerv(start) 群二失败: %s", txt2)
		}
		sw2 := payload2["swarm_id"].(string)

		// 4. nerv(attach) 切回 sw1 -> (sw2, sw1)
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 4, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "attach", "swarm_id": sw1}},
		})
		if _, isErr, txt := decodeToolTextJSON(t, p.readFrame(2*time.Second)); isErr {
			t.Fatalf("attach 切回 sw1 失败: %s", txt)
		}

		// 5. nerv(stop) -> (sw1, "")
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 5, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "stop"}},
		})
		if _, isErr, txt := decodeToolTextJSON(t, p.readFrame(2*time.Second)); isErr {
			t.Fatalf("nerv(stop) 失败: %s", txt)
		}
		if notif := p.readFrame(2 * time.Second); notif.Method != "notifications/tools/list_changed" {
			t.Fatalf("stop 后期望 list_changed 通知，实际 %+v", notif)
		}

		// 6. 已 stop 后关闭 stdin 退出：swarmID 已为空，不得重复触发 ("", "")
		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("Stdio 退出异常: %v", err)
		}

		want := []swarmTransition{
			{prev: "", next: sw1},
			{prev: sw1, next: sw2},
			{prev: sw2, next: sw1},
			{prev: sw1, next: ""},
		}
		if got := rec.snapshot(); !slices.Equal(got, want) {
			t.Fatalf("OnSwarmChanged 序列不匹配:\ngot = %+v\nwant = %+v", got, want)
		}
	})

	t.Run("退出清理：未调用 stop 或携带 InitialSwarmID 退出时触发 (swarmID, \"\")", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{})
		var rec transitionRecorder
		p := startDirectStdioPipe(t, context.Background(), mcp.StdioOptions{
			Engine:         env.eng,
			InitialSwarmID: env.swarmID,
			OnSwarmChanged: rec.callback,
		})
		p.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		_ = p.readFrame(2 * time.Second)
		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("Stdio 退出异常: %v", err)
		}

		want := []swarmTransition{{prev: env.swarmID, next: ""}}
		if got := rec.snapshot(); !slices.Equal(got, want) {
			t.Fatalf("携带 InitialSwarmID 退出清理回调不匹配: got=%+v want=%+v", got, want)
		}
	})

	t.Run("静态模式代理并发 ensureStaticSwarmAttached 与退出清理", func(t *testing.T) {
		store := newMemStore()
		projDir := t.TempDir()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         newFakeRunner(),
			DefaultWorkDir: projDir,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRes, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator, WorkDir: projDir}, "nerv", json.RawMessage(`{"action":"start","title":"静态代理目标群"}`))
		if err != nil {
			t.Fatalf("预建目标蜂群失败: %v", err)
		}
		targetSwarmID := startRes.(map[string]any)["swarm_id"].(string)

		srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
		defer srv.Close()

		var rec transitionRecorder
		p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
			BaseURL:        srv.URL,
			WorkDir:        projDir,
			StaticTools:    true,
			OnSwarmChanged: rec.callback,
		})

		// 并发发送 3 条工具调用触发 ensureStaticSwarmAttached，仅允许触发一次 ("", targetSwarmID)。
		for i := 1; i <= 3; i++ {
			p.send(map[string]any{
				"jsonrpc": "2.0", "id": i, "method": "tools/call",
				"params": map[string]any{"name": "read", "arguments": map[string]any{"since": 0}},
			})
		}
		for range 3 {
			_, isErr, txt := decodeToolTextJSON(t, p.readFrame(3*time.Second))
			if isErr {
				t.Fatalf("静态模式并发 read 失败: %s", txt)
			}
		}
		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("ServeStdioProxy 退出异常: %v", err)
		}

		want := []swarmTransition{
			{prev: "", next: targetSwarmID},
			{prev: targetSwarmID, next: ""},
		}
		if got := rec.snapshot(); !slices.Equal(got, want) {
			t.Fatalf("静态代理 OnSwarmChanged 序列不匹配: got=%+v want=%+v", got, want)
		}
	})
}

// TestMCPSwarmLifecyclePublishesBusEventSwarm 验证 MCP nerv(start) / agent(title) / nerv(stop) 均广播一等 BusEventSwarm 与成员状态事件。
func TestMCPSwarmLifecyclePublishesBusEventSwarm(t *testing.T) {
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("创建 MemoryBus 失败: %v", err)
	}
	eng, err := mcp.NewEngine(mcp.Config{
		Store:          store,
		Runner:         newFakeRunner(),
		Bus:            bus,
		DefaultWorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	defer eng.Close()

	evCh, unsub := bus.Subscribe("")
	defer unsub()

	collectEvents := func(want int) []core.BusEvent {
		t.Helper()
		out := make([]core.BusEvent, 0, want)
		deadline := time.After(2 * time.Second)
		for len(out) < want {
			select {
			case ev := <-evCh:
				out = append(out, ev)
			case <-deadline:
				t.Fatalf("等待 %d 条 BusEvent 超时，仅收到 %d 条: %+v", want, len(out), out)
			}
		}
		return out
	}

	// 1. nerv(start) -> BusEventSwarm(active) + BusEventAgentState(coordinator)
	res, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator}, "nerv", json.RawMessage(`{"action":"start","title":"初始标题"}`))
	if err != nil {
		t.Fatalf("nerv(start) 失败: %v", err)
	}
	swarmID := res.(map[string]any)["swarm_id"].(string)
	startEvs := collectEvents(2)
	if startEvs[0].Kind != core.BusEventSwarm || startEvs[0].Swarm == nil || startEvs[0].Swarm.ID != swarmID || startEvs[0].Swarm.Status != core.SwarmStatusActive {
		t.Fatalf("nerv(start) 首条事件应为 BusEventSwarm(active)，实际 %+v", startEvs[0])
	}
	if startEvs[1].Kind != core.BusEventAgentState || startEvs[1].Agent == nil || startEvs[1].Agent.Name != "coordinator" {
		t.Fatalf("nerv(start) 第二条事件应为 coordinator 的 BusEventAgentState，实际 %+v", startEvs[1])
	}

	// 2. agent(title) -> BusEventSwarm(新标题)
	if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{SwarmID: swarmID, Role: mcp.RoleCoordinator}, "agent", json.RawMessage(`{"action":"title","title":"改名后标题"}`)); err != nil {
		t.Fatalf("agent(title) 失败: %v", err)
	}
	titleEvs := collectEvents(1)
	if titleEvs[0].Kind != core.BusEventSwarm || titleEvs[0].Swarm == nil || titleEvs[0].Swarm.Title != "改名后标题" {
		t.Fatalf("agent(title) 应广播带新标题的 BusEventSwarm，实际 %+v", titleEvs[0])
	}

	// 3. 派生一名 worker 后执行 nerv(stop) -> worker BusEventAgentState(stopped) + BusEventSwarm(stopped)
	if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{SwarmID: swarmID, Role: mcp.RoleCoordinator}, "agent", json.RawMessage(`{"action":"spawn","name":"w1","workspace":"inherit","brief":"干活"}`)); err != nil {
		t.Fatalf("spawn w1 失败: %v", err)
	}
	_ = collectEvents(2) // agent_state + brief message

	if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{SwarmID: swarmID, Role: mcp.RoleCoordinator}, "nerv", json.RawMessage(`{"action":"stop"}`)); err != nil {
		t.Fatalf("nerv(stop) 失败: %v", err)
	}
	stopEvs := collectEvents(2)
	if stopEvs[0].Kind != core.BusEventAgentState || stopEvs[0].Agent == nil || stopEvs[0].Agent.Name != "w1" || stopEvs[0].Agent.State != core.AgentStateStopped {
		t.Fatalf("nerv(stop) 应广播被停止成员的 BusEventAgentState，实际 %+v", stopEvs[0])
	}
	if stopEvs[1].Kind != core.BusEventSwarm || stopEvs[1].Swarm == nil || stopEvs[1].Swarm.Status != core.SwarmStatusStopped {
		t.Fatalf("nerv(stop) 应广播 BusEventSwarm(stopped)，实际 %+v", stopEvs[1])
	}
}
