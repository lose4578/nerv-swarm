package mcp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type stdioTestPipe struct {
	t     *testing.T
	inW   *io.PipeWriter
	outR  *bufio.Reader
	errCh chan error
}

func startDirectStdioPipe(t *testing.T, ctx context.Context, opts mcp.StdioOptions) *stdioTestPipe {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- mcp.ServeStdio(ctx, inR, outW, opts)
		_ = outW.Close()
	}()
	return &stdioTestPipe{
		t:     t,
		inW:   inW,
		outR:  bufio.NewReaderSize(outR, 64*1024),
		errCh: errCh,
	}
}

func startProxyStdioPipe(t *testing.T, ctx context.Context, cfg mcp.StdioProxyConfig) *stdioTestPipe {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- mcp.ServeStdioProxy(ctx, inR, outW, cfg)
		_ = outW.Close()
	}()
	return &stdioTestPipe{
		t:     t,
		inW:   inW,
		outR:  bufio.NewReaderSize(outR, 64*1024),
		errCh: errCh,
	}
}

func (p *stdioTestPipe) send(v any) {
	p.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		p.t.Fatalf("序列化 JSON-RPC 失败: %v", err)
	}
	b = append(b, '\n')
	if _, err := p.inW.Write(b); err != nil {
		p.t.Fatalf("写入 Stdio 管道失败: %v", err)
	}
}

func (p *stdioTestPipe) readFrame(timeout time.Duration) testRPCResp {
	p.t.Helper()
	type readResult struct {
		line []byte
		err  error
	}
	ch := make(chan readResult, 1)
	go func() {
		line, err := p.outR.ReadBytes('\n')
		ch <- readResult{line: line, err: err}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			p.t.Fatalf("读取 Stdio 输出帧失败: %v", res.err)
		}
		var f testRPCResp
		if err := json.Unmarshal(bytes.TrimSpace(res.line), &f); err != nil {
			p.t.Fatalf("解析 Stdio 帧失败: %v (raw=%s)", err, string(res.line))
		}
		return f
	case <-time.After(timeout):
		p.t.Fatalf("等待 Stdio 输出帧超时 (%s)", timeout)
		return testRPCResp{}
	}
}

func (p *stdioTestPipe) closeAndWait(timeout time.Duration) error {
	p.t.Helper()
	_ = p.inW.Close()
	select {
	case err := <-p.errCh:
		return err
	case <-time.After(timeout):
		p.t.Fatalf("等待 Stdio 会话退出超时 (%s)", timeout)
		return nil
	}
}

func decodeToolTextJSON(t *testing.T, resp testRPCResp) (map[string]any, bool, string) {
	t.Helper()
	if resp.Error != nil {
		t.Fatalf("期望 tools/call 正常返回，收到 JSON-RPC 错误: %+v", resp.Error)
	}
	var res struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(resp.Result, &res); err != nil {
		t.Fatalf("解析 tools/call result 失败: %v (%s)", err, resp.Result)
	}
	text := ""
	if len(res.Content) > 0 {
		text = res.Content[0].Text
	}
	if res.IsError {
		return nil, true, text
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("解析工具 JSON 正文失败: %v (%s)", err, text)
	}
	return payload, false, text
}

// TestP01CodexStaticToolsAndResumeAutoAttach 验证 P0-1：
// 1. Codex 宿主（clientInfo.name="codex-mcp-client"）自动启用静态 9 工具模式并声明 listChanged=false；
// 2. 静态模式下无活跃蜂群时调用非 nerv 工具返回清晰工具错误提示先 start/attach；
// 3. 模拟 codex exec resume 重启 MCP 子进程（空 swarmID），直接调 read/agent 自动附着当前目录既有活跃蜂群（含直连与 HTTP 代理双路径及并发竞态）。
func TestP01CodexStaticToolsAndResumeAutoAttach(t *testing.T) {
	t.Run("codex-mcp-client 自动静态模式、空目录工具错误提示与零 list_changed", func(t *testing.T) {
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

		p := startDirectStdioPipe(t, context.Background(), mcp.StdioOptions{
			Engine:         eng,
			DefaultWorkDir: workDir,
		})

		// 1. initialize 携带真机 clientInfo.name="codex-mcp-client" -> listChanged=false。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "initialize",
			"params": map[string]any{
				"protocolVersion": mcp.ProtocolVersion,
				"clientInfo":      map[string]any{"name": "codex-mcp-client", "version": "0.180.0"},
			},
		})
		initFrame := p.readFrame(2 * time.Second)
		if !strings.Contains(string(initFrame.Result), `"listChanged":false`) {
			t.Fatalf("Codex 宿主 initialize 必须返回 listChanged=false，实际: %s", initFrame.Result)
		}

		// 2. tools/list 逐字节匹配 CanonicalStaticCoordinatorToolsListJSON (9 工具)。
		p.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
		listFrame := p.readFrame(2 * time.Second)
		wantStatic, _ := mcp.CanonicalStaticCoordinatorToolsListJSON()
		if !bytes.Equal(listFrame.Result, wantStatic) {
			t.Fatalf("Codex 静态 tools/list 与规范 9 工具 JSON 不一致:\ngot=%s\nwant=%s", listFrame.Result, wantStatic)
		}

		// 3. 当前目录无活跃蜂群时调用非 nerv 工具 -> 返回清晰工具错误（isError=true，而非协议 -32003）。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "tools/call",
			"params": map[string]any{"name": "read", "arguments": map[string]any{"since": 0}},
		})
		errFrame := p.readFrame(2 * time.Second)
		_, isErr, errText := decodeToolTextJSON(t, errFrame)
		if !isErr || !strings.Contains(errText, `nerv(action="start"|"attach")`) {
			t.Fatalf("无活跃蜂群时应返回清晰的 start/attach 工具错误，实际 isErr=%v text=%q", isErr, errText)
		}

		// 4. 调用 nerv(start) 成功且不发送 list_changed 通知（紧接 ping 必须直接收到 ping 响应）。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 4, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": "Codex静态蜂群"}},
		})
		startFrame := p.readFrame(2 * time.Second)
		startPayload, startIsErr, startErrText := decodeToolTextJSON(t, startFrame)
		if startIsErr || startPayload["swarm_id"] == "" {
			t.Fatalf("nerv(start) 失败: isErr=%v text=%q", startIsErr, startErrText)
		}
		p.send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "ping"})
		pingFrame := p.readFrame(2 * time.Second)
		if pingFrame.Method != "" || string(pingFrame.ID) != "5" {
			t.Fatalf("静态模式 nerv(start) 不得发出 list_changed，期望 ping id=5，实际: %+v", pingFrame)
		}

		// 5. nerv(stop) 后也不发 list_changed。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 6, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "stop"}},
		})
		_ = p.readFrame(2 * time.Second)
		p.send(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "ping"})
		pingAfterStop := p.readFrame(2 * time.Second)
		if pingAfterStop.Method != "" || string(pingAfterStop.ID) != "7" {
			t.Fatalf("静态模式 nerv(stop) 不得发出 list_changed，期望 ping id=7，实际: %+v", pingAfterStop)
		}

		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("Stdio 退出异常: %v", err)
		}
	})

	t.Run("codex exec resume 重启后经 HTTP 代理透明 auto-attach 当前目录蜂群", func(t *testing.T) {
		store := newMemStore()
		projDir := t.TempDir()
		otherDir := t.TempDir()

		now := time.Date(2026, 12, 30, 8, 0, 0, 0, time.UTC)
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         newFakeRunner(),
			DefaultWorkDir: otherDir,
			Now: func() time.Time {
				now = now.Add(time.Second)
				return now
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		// 先在 projDir 建群并发帖，再在 otherDir 建一个更新的干扰群（验证按 defaultWorkDir 精确匹配而非瞎附着最新群）。
		projStart, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator, WorkDir: projDir}, "nerv", json.RawMessage(`{"action":"start","title":"目标项目蜂群"}`))
		if err != nil {
			t.Fatalf("创建目标蜂群失败: %v", err)
		}
		projSwarmID := projStart.(map[string]any)["swarm_id"].(string)
		if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{SwarmID: projSwarmID, Role: mcp.RoleCoordinator}, "post", json.RawMessage(`{"text":"resume 续聊前历史进度"}`)); err != nil {
			t.Fatalf("写入目标蜂群历史消息失败: %v", err)
		}
		if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator, WorkDir: otherDir}, "nerv", json.RawMessage(`{"action":"start","title":"其他目录干扰群"}`)); err != nil {
			t.Fatalf("创建干扰蜂群失败: %v", err)
		}

		srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
		defer srv.Close()

		// 模拟 codex exec resume 重启的全新 StdioProxy（无 InitialSwarmID，仅带 StaticTools=true 与 WorkDir=projDir）。
		p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
			BaseURL:     srv.URL,
			WorkDir:     projDir,
			StaticTools: true,
		})

		// 并发连发 read 与 agent(status)（未先调 nerv(attach)），验证透明 auto-attach 竞态安全并准确附着 projSwarmID。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 10, "method": "tools/call",
			"params": map[string]any{"name": "read", "arguments": map[string]any{"since": 0}},
		})
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 11, "method": "tools/call",
			"params": map[string]any{"name": "agent", "arguments": map[string]any{"action": "status"}},
		})

		got := make(map[string]testRPCResp, 2)
		for range 2 {
			f := p.readFrame(3 * time.Second)
			got[string(f.ID)] = f
		}
		readPayload, readIsErr, readText := decodeToolTextJSON(t, got["10"])
		if readIsErr || !strings.Contains(readText, "resume 续聊前历史进度") {
			t.Fatalf("auto-attach 后 read 应读到目标项目历史消息，实际 isErr=%v payload=%+v text=%q", readIsErr, readPayload, readText)
		}
		statusPayload, statusIsErr, statusText := decodeToolTextJSON(t, got["11"])
		if statusIsErr || statusPayload["swarm_id"] != projSwarmID {
			t.Fatalf("auto-attach 必须精确附着 projDir 蜂群 %q，实际 isErr=%v payload=%+v text=%q", projSwarmID, statusIsErr, statusPayload, statusText)
		}

		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("ServeStdioProxy 退出异常: %v", err)
		}
	})
}

// TestP02StdioConcurrentDispatchAndCancelled 验证 P0-2：
// 1. 长时间阻塞的 wait 绝不阻塞后续 read/agent/ping 并发响应（彻底消除队头阻塞）；
// 2. notifications/cancelled 毫秒级打断在途 wait（含数字与字符串 requestId、直连与 HTTP 代理双路径）且不回写过期响应；
// 3. stdin EOF 立即取消在途长 wait 并干净退出，无协程泄漏。
func TestP02StdioConcurrentDispatchAndCancelled(t *testing.T) {
	t.Run("并发 wait 不阻塞 read/agent/ping 且可被事件唤醒", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{waitTimeout: 30 * time.Second})
		p := startDirectStdioPipe(t, context.Background(), mcp.StdioOptions{
			Engine:         env.eng,
			InitialSwarmID: env.swarmID,
		})

		// 发起 30s 长 wait。
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 100, "method": "tools/call",
			"params": map[string]any{"name": "wait", "arguments": map[string]any{"since": 0, "timeout_sec": 30}},
		})
		deadline := time.Now().Add(2 * time.Second)
		for !env.eng.IsWaiting(env.swarmID, "coordinator") && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if !env.eng.IsWaiting(env.swarmID, "coordinator") {
			t.Fatal("wait 尚未进入等待态")
		}

		// 在 wait 仍阻塞期间并发发送 read、agent(status) 与 ping，均必须毫秒级返回。
		start := time.Now()
		p.send(map[string]any{"jsonrpc": "2.0", "id": 101, "method": "tools/call", "params": map[string]any{"name": "read", "arguments": map[string]any{"since": 0}}})
		p.send(map[string]any{"jsonrpc": "2.0", "id": 102, "method": "tools/call", "params": map[string]any{"name": "agent", "arguments": map[string]any{"action": "status"}}})
		p.send(map[string]any{"jsonrpc": "2.0", "id": 103, "method": "ping"})

		got := make(map[string]testRPCResp, 3)
		for range 3 {
			f := p.readFrame(1 * time.Second)
			got[string(f.ID)] = f
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("read/agent/ping 被在途 wait 队头阻塞，耗时 %s", time.Since(start))
		}
		if got["101"].Error != nil || got["102"].Error != nil || got["103"].Error != nil {
			t.Fatalf("并发请求响应异常: %+v", got)
		}
		if !env.eng.IsWaiting(env.swarmID, "coordinator") {
			t.Fatal("其他工具完成期间，原 wait 应仍保持阻塞等待")
		}

		// Worker 发帖唤醒原 wait(id=100)。
		if _, err := env.eng.InvokeTool(context.Background(), env.workerCall("w1"), "post", json.RawMessage(`{"text":"@coordinator 并发唤醒验证"}`)); err != nil {
			t.Fatalf("worker 发帖失败: %v", err)
		}
		waitFrame := p.readFrame(2 * time.Second)
		if string(waitFrame.ID) != "100" || !strings.Contains(string(waitFrame.Result), "并发唤醒验证") {
			t.Fatalf("wait(id=100) 未正确唤醒: %+v", waitFrame)
		}

		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("Stdio 退出异常: %v", err)
		}
	})

	t.Run("notifications/cancelled 经 HTTP 代理秒级打断长 wait 且不回写过期响应", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{waitTimeout: 30 * time.Second})
		srv := httptest.NewServer(mcp.NewHTTPHandler(env.eng))
		defer srv.Close()

		p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
			BaseURL:          srv.URL,
			SwarmID:          env.swarmID,
			WorkDir:          env.workDir,
			ProgressInterval: 20 * time.Millisecond,
		})

		for _, tc := range []struct {
			name      string
			reqID     any
			pingID    int
			pingIDStr string
		}{
			{name: "数字requestId", reqID: 201, pingID: 202, pingIDStr: "202"},
			{name: "字符串requestId", reqID: "wait-str-301", pingID: 302, pingIDStr: "302"},
		} {
			p.send(map[string]any{
				"jsonrpc": "2.0", "id": tc.reqID, "method": "tools/call",
				"params": map[string]any{
					"name":      "wait",
					"arguments": map[string]any{"since": 0, "timeout_sec": 30},
					"_meta":     map[string]any{"progressToken": fmt.Sprintf("pt-%v", tc.reqID)},
				},
			})

			deadline := time.Now().Add(2 * time.Second)
			for !env.eng.IsWaiting(env.swarmID, "coordinator") && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if !env.eng.IsWaiting(env.swarmID, "coordinator") {
				t.Fatalf("%s: 代理 wait 未到达服务端 Engine", tc.name)
			}

			cancelStart := time.Now()
			p.send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "notifications/cancelled",
				"params":  map[string]any{"requestId": tc.reqID, "reason": "client cancelled"},
			})

			// 服务端 Engine.IsWaiting 必须在 <1s 内归零（证明 HTTP 长连接与 bus.Wait 被真实取消）。
			cancelDeadline := time.Now().Add(1500 * time.Millisecond)
			for env.eng.IsWaiting(env.swarmID, "coordinator") && time.Now().Before(cancelDeadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if env.eng.IsWaiting(env.swarmID, "coordinator") {
				t.Fatalf("%s: notifications/cancelled 未能取消服务端在途 wait", tc.name)
			}
			if elapsed := time.Since(cancelStart); elapsed > time.Second {
				t.Fatalf("%s: 取消耗时过长 (%s)", tc.name, elapsed)
			}

			// 稍等超过两个 progress 周期后发 ping，确认没有任何被取消请求的过期响应混入。
			time.Sleep(60 * time.Millisecond)
			p.send(map[string]any{"jsonrpc": "2.0", "id": tc.pingID, "method": "ping"})
			for {
				f := p.readFrame(1 * time.Second)
				if f.Method == "notifications/progress" {
					continue
				}
				if string(f.ID) != tc.pingIDStr {
					t.Fatalf("%s: 被取消的请求绝不得回写过期响应，期望 ping id=%s，实际收到: %+v", tc.name, tc.pingIDStr, f)
				}
				break
			}
		}

		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("ServeStdioProxy 退出异常: %v", err)
		}
	})

	t.Run("stdin EOF 立即取消在途长 wait 并干净退出", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{waitTimeout: 30 * time.Second})
		p := startDirectStdioPipe(t, context.Background(), mcp.StdioOptions{
			Engine:         env.eng,
			InitialSwarmID: env.swarmID,
		})

		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 500, "method": "tools/call",
			"params": map[string]any{"name": "wait", "arguments": map[string]any{"since": 0, "timeout_sec": 30}},
		})
		deadline := time.Now().Add(2 * time.Second)
		for !env.eng.IsWaiting(env.swarmID, "coordinator") && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}

		eofStart := time.Now()
		if err := p.closeAndWait(2 * time.Second); err != nil {
			t.Fatalf("stdin EOF 退出异常: %v", err)
		}
		if time.Since(eofStart) > time.Second {
			t.Fatalf("stdin EOF 未能立即中断 30s wait，耗时 %s", time.Since(eofStart))
		}
		if env.eng.IsWaiting(env.swarmID, "coordinator") {
			t.Fatal("stdin EOF 退出后 Engine.IsWaiting 必须归零")
		}
	})
}

type deadlineCaptureBus struct {
	core.EventBus
	mu          sync.Mutex
	lastTimeout time.Duration
}

func (b *deadlineCaptureBus) Wait(ctx context.Context, _ core.WaitFilter) ([]core.BusEvent, error) {
	if dl, ok := ctx.Deadline(); ok {
		b.mu.Lock()
		b.lastTimeout = time.Until(dl)
		b.mu.Unlock()
	}
	return nil, context.DeadlineExceeded
}

func (b *deadlineCaptureBus) takeLastTimeout() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.lastTimeout
	b.lastTimeout = 0
	return d
}

// TestP03AntigravityHostAwareWaitTimeout 验证 P0-3：
// Antigravity 宿主（含直连与 HTTP 代理 X-Nerv-Client-Harness 双路径）默认 wait 收紧至 120s（或更小 e.waitTimeout），
// 显式 timeout_sec > 150 安全截顶至 150s；其他宿主与受管成员保持 300s 默认与 1..1800s 范围。
func TestP03AntigravityHostAwareWaitTimeout(t *testing.T) {
	assertApprox := func(t *testing.T, label string, got, want time.Duration) {
		t.Helper()
		diff := got - want
		if diff < 0 {
			diff = -diff
		}
		if diff > 2*time.Second {
			t.Fatalf("%s: wait 超时不符合预期，got=%s want≈%s", label, got, want)
		}
	}

	t.Run("经 HTTP 代理透传 X-Nerv-Client-Harness 验证 Antigravity 120s/150s 与其他宿主 300s/600s", func(t *testing.T) {
		memBus, _ := core.NewMemoryBus(0)
		capBus := &deadlineCaptureBus{EventBus: memBus}
		store := newMemStore()
		workDir := t.TempDir()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Bus:            capBus,
			DefaultWorkDir: workDir,
			WaitTimeout:    300 * time.Second,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator, WorkDir: workDir}, "nerv", json.RawMessage(`{"action":"start","title":"超时测试"}`))
		if err != nil {
			t.Fatalf("nerv(start) 失败: %v", err)
		}
		swarmID := startRaw.(map[string]any)["swarm_id"].(string)

		srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
		defer srv.Close()

		runHostCase := func(clientName string, waitArgs map[string]any) time.Duration {
			p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
				BaseURL: srv.URL,
				SwarmID: swarmID,
				WorkDir: workDir,
			})
			initParams := map[string]any{"protocolVersion": mcp.ProtocolVersion}
			if clientName != "" {
				initParams["clientInfo"] = map[string]any{"name": clientName, "version": "1.6.6"}
			}
			p.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": initParams})
			_ = p.readFrame(2 * time.Second)

			p.send(map[string]any{
				"jsonrpc": "2.0", "id": 2, "method": "tools/call",
				"params": map[string]any{"name": "wait", "arguments": waitArgs},
			})
			resp := p.readFrame(2 * time.Second)
			payload, isErr, text := decodeToolTextJSON(t, resp)
			if isErr || payload["status"] != "quiet" {
				t.Fatalf("client=%q wait(%v) 应返回 quiet，实际 isErr=%v text=%q", clientName, waitArgs, isErr, text)
			}
			if err := p.closeAndWait(2 * time.Second); err != nil {
				t.Fatalf("代理退出异常: %v", err)
			}
			return capBus.takeLastTimeout()
		}

		assertApprox(t, "antigravity 默认 wait", runHostCase("antigravity-client", map[string]any{"since": 0}), 120*time.Second)
		assertApprox(t, "antigravity 显式 300s 截顶", runHostCase("antigravity-client", map[string]any{"since": 0, "timeout_sec": 300}), 150*time.Second)
		assertApprox(t, "antigravity 显式 1800s 截顶", runHostCase("antigravity-client", map[string]any{"since": 0, "timeout_sec": 1800}), 150*time.Second)
		assertApprox(t, "antigravity 显式 60s 保留", runHostCase("antigravity-client", map[string]any{"since": 0, "timeout_sec": 60}), 60*time.Second)

		assertApprox(t, "claude 默认 300s", runHostCase("claude-code", map[string]any{"since": 0}), 300*time.Second)
		assertApprox(t, "claude 显式 600s", runHostCase("claude-code", map[string]any{"since": 0, "timeout_sec": 600}), 600*time.Second)
		assertApprox(t, "codex 默认 300s", runHostCase("codex-mcp-client", map[string]any{"since": 0}), 300*time.Second)
		assertApprox(t, "未知/空宿主默认 300s", runHostCase("", map[string]any{"since": 0}), 300*time.Second)
	})

	t.Run("引擎自身 waitTimeout 小于 120s 时 Antigravity 取更小值", func(t *testing.T) {
		memBus, _ := core.NewMemoryBus(0)
		capBus := &deadlineCaptureBus{EventBus: memBus}
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          newMemStore(),
			Bus:            capBus,
			DefaultWorkDir: t.TempDir(),
			WaitTimeout:    45 * time.Second,
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		startRaw, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator}, "nerv", json.RawMessage(`{"action":"start"}`))
		if err != nil {
			t.Fatalf("nerv(start) 失败: %v", err)
		}
		swarmID := startRaw.(map[string]any)["swarm_id"].(string)

		_, err = eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID:       swarmID,
			Role:          mcp.RoleCoordinator,
			ClientHarness: "antigravity",
		}, "wait", json.RawMessage(`{"since":0}`))
		if err != nil {
			t.Fatalf("wait 调用失败: %v", err)
		}
		assertApprox(t, "antigravity 取更小 engine waitTimeout=45s", capBus.takeLastTimeout(), 45*time.Second)
	})
}

// TestP04RelativeWorkDirResolutionNoGhostSwarm 验证 P0-4：
// nerv(start|attach) 传入 work_dir="." / "./sub" 或留空时，在 Engine 与 StdioProxy 双路径均基于客户端工作目录解析，
// 绝不按 serve 进程自身 cwd 落成幽灵蜂群。
func TestP04RelativeWorkDirResolutionNoGhostSwarm(t *testing.T) {
	serveDir := t.TempDir()
	clientDir := t.TempDir()

	t.Run("Engine 直接调用 resolveStartWorkDir 与 findTargetSwarm", func(t *testing.T) {
		store := newMemStore()
		now := time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC)
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			DefaultWorkDir: serveDir,
			Now: func() time.Time {
				now = now.Add(time.Second)
				return now
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		// 1. start(work_dir=".") + call.WorkDir=clientDir -> 必须落到 clientDir。
		resDot, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role:    mcp.RolePreSwarm,
			WorkDir: clientDir,
		}, "nerv", json.RawMessage(`{"action":"start","title":"dot-swarm","work_dir":"."}`))
		if err != nil {
			t.Fatalf("nerv(start, .) 失败: %v", err)
		}
		dotID := resDot.(map[string]any)["swarm_id"].(string)
		if resDot.(map[string]any)["work_dir"] != filepath.Clean(clientDir) {
			t.Fatalf("work_dir='.' 应解析为 %q，实际 %q", clientDir, resDot.(map[string]any)["work_dir"])
		}

		// 2. start(work_dir="./sub") + call.WorkDir=clientDir -> 必须落到 clientDir/sub。
		resSub, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role:    mcp.RolePreSwarm,
			WorkDir: clientDir,
		}, "nerv", json.RawMessage(`{"action":"start","title":"sub-swarm","work_dir":"./sub"}`))
		if err != nil {
			t.Fatalf("nerv(start, ./sub) 失败: %v", err)
		}
		subID := resSub.(map[string]any)["swarm_id"].(string)
		wantSub := filepath.Clean(filepath.Join(clientDir, "sub"))
		if resSub.(map[string]any)["work_dir"] != wantSub {
			t.Fatalf("work_dir='./sub' 应解析为 %q，实际 %q", wantSub, resSub.(map[string]any)["work_dir"])
		}

		// 3. start(work_dir=".") + call.WorkDir="" -> 回退 e.defaultWorkDir (serveDir)，绝不按 os.Getwd()。
		resDef, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role: mcp.RolePreSwarm,
		}, "nerv", json.RawMessage(`{"action":"start","title":"serve-default","work_dir":"."}`))
		if err != nil {
			t.Fatalf("nerv(start, ., empty callDir) 失败: %v", err)
		}
		if resDef.(map[string]any)["work_dir"] != filepath.Clean(serveDir) {
			t.Fatalf("空 call.WorkDir 下 work_dir='.' 应回退 defaultWorkDir=%q，实际 %q", serveDir, resDef.(map[string]any)["work_dir"])
		}

		// 4. attach(work_dir=".") 与 attach(work_dir="./sub") 分别精准命中对应蜂群（即使 serve-default 更新）。
		attDot, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role:    mcp.RolePreSwarm,
			WorkDir: clientDir,
		}, "nerv", json.RawMessage(`{"action":"attach","work_dir":"."}`))
		if err != nil || attDot.(map[string]any)["swarm_id"] != dotID {
			t.Fatalf("attach('.') 应命中 %q，实际 res=%+v err=%v", dotID, attDot, err)
		}
		attSub, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role:    mcp.RolePreSwarm,
			WorkDir: clientDir,
		}, "nerv", json.RawMessage(`{"action":"attach","work_dir":"./sub"}`))
		if err != nil || attSub.(map[string]any)["swarm_id"] != subID {
			t.Fatalf("attach('./sub') 应命中 %q，实际 res=%+v err=%v", subID, attSub, err)
		}
	})

	t.Run("StdioProxy 转发 nerv(start|attach) 解析相对路径与空路径", func(t *testing.T) {
		store := newMemStore()
		now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			DefaultWorkDir: serveDir,
			Now: func() time.Time {
				now = now.Add(time.Second)
				return now
			},
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
		defer srv.Close()

		p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
			BaseURL: srv.URL,
			WorkDir: clientDir,
		})
		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": "代理dot", "work_dir": "."}},
		})
		startFrame := p.readFrame(2 * time.Second)
		_ = p.readFrame(2 * time.Second) // notifications/tools/list_changed
		startPayload, isErr, text := decodeToolTextJSON(t, startFrame)
		if isErr || startPayload["work_dir"] != filepath.Clean(clientDir) {
			t.Fatalf("代理 start(work_dir='.') 应解析为 clientDir=%q，实际 isErr=%v text=%q", clientDir, isErr, text)
		}
		clientSwarmID := startPayload["swarm_id"].(string)

		p.send(map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "tools/call",
			"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": "代理sub", "work_dir": "./pkg"}},
		})
		subFrame := p.readFrame(2 * time.Second)
		subPayload, subErr, subText := decodeToolTextJSON(t, subFrame)
		wantPkgDir := filepath.Clean(filepath.Join(clientDir, "pkg"))
		if subErr || subPayload["work_dir"] != wantPkgDir {
			t.Fatalf("代理 start(work_dir='./pkg') 应解析为 %q，实际 isErr=%v text=%q", wantPkgDir, subErr, subText)
		}
		_ = p.closeAndWait(2 * time.Second)

		// 在 serveDir 再建一个更新的干扰群。
		if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{Role: mcp.RoleCoordinator}, "nerv", json.RawMessage(`{"action":"start","title":"serve干扰群"}`)); err != nil {
			t.Fatalf("创建 serve 干扰群失败: %v", err)
		}

		// 新代理附着：传 work_dir="." 或不传 work_dir 均应精准附着 clientDir 对应蜂群。
		for _, attachArgs := range []map[string]any{
			{"action": "attach", "work_dir": "."},
			{"action": "attach"},
		} {
			pa := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
				BaseURL: srv.URL,
				WorkDir: clientDir,
			})
			pa.send(map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "tools/call",
				"params": map[string]any{"name": "nerv", "arguments": attachArgs},
			})
			f := pa.readFrame(2 * time.Second)
			_ = pa.readFrame(2 * time.Second) // notifications/tools/list_changed
			attPayload, attErr, attText := decodeToolTextJSON(t, f)
			if attErr || attPayload["swarm_id"] != clientSwarmID {
				t.Fatalf("代理 attach(%v) 应精确命中 clientSwarmID=%q，实际 isErr=%v text=%q", attachArgs, clientSwarmID, attErr, attText)
			}
			_ = pa.closeAndWait(2 * time.Second)
		}
	})
}

// TestP11CoordinatorHarnessInheritance 验证 P1-1：
// 不同宿主（antigravity / codex / claude）经 Stdio/Proxy 启动蜂群后，coordinator.harness 正确记录真实宿主驱动，
// 且其派生 Worker 在省略 harness 时默认继承各自真实驱动；当驱动不可用时安全回退默认驱动。
func TestP11CoordinatorHarnessInheritance(t *testing.T) {
	cases := []struct {
		name            string
		clientInfoName  string
		availableCaps   []core.HarnessCapability
		defaultHarness  string
		wantCoordDriver string
	}{
		{
			name:           "antigravity 主控可用时继承 antigravity",
			clientInfoName: "antigravity-client",
			availableCaps: []core.HarnessCapability{
				{Name: "claude", Available: true},
				{Name: "codex", Available: true},
				{Name: "antigravity", Available: true},
			},
			defaultHarness:  "claude",
			wantCoordDriver: "antigravity",
		},
		{
			name:           "codex 主控可用时继承 codex",
			clientInfoName: "codex-mcp-client",
			availableCaps: []core.HarnessCapability{
				{Name: "claude", Available: true},
				{Name: "codex", Available: true},
			},
			defaultHarness:  "claude",
			wantCoordDriver: "codex",
		},
		{
			name:           "claude 主控可用时继承 claude",
			clientInfoName: "claude-code",
			availableCaps: []core.HarnessCapability{
				{Name: "claude", Available: true},
				{Name: "codex", Available: true},
			},
			defaultHarness:  "codex",
			wantCoordDriver: "claude",
		},
		{
			name:           "宿主驱动不可用时回退 resolveDefaultHarness",
			clientInfoName: "antigravity-client",
			availableCaps: []core.HarnessCapability{
				{Name: "claude", Available: true},
				{Name: "antigravity", Available: false},
			},
			defaultHarness:  "claude",
			wantCoordDriver: "claude",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			runner := newFakeRunner()
			runner.capabilities = tc.availableCaps
			workDir := t.TempDir()

			eng, err := mcp.NewEngine(mcp.Config{
				Store:          store,
				Runner:         runner,
				DefaultWorkDir: workDir,
				DefaultHarness: tc.defaultHarness,
			})
			if err != nil {
				t.Fatalf("创建 Engine 失败: %v", err)
			}
			defer eng.Close()

			srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
			defer srv.Close()

			p := startProxyStdioPipe(t, context.Background(), mcp.StdioProxyConfig{
				BaseURL: srv.URL,
				WorkDir: workDir,
			})
			p.send(map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "initialize",
				"params": map[string]any{
					"protocolVersion": mcp.ProtocolVersion,
					"clientInfo":      map[string]any{"name": tc.clientInfoName, "version": "1.0"},
				},
			})
			_ = p.readFrame(2 * time.Second)

			p.send(map[string]any{
				"jsonrpc": "2.0", "id": 2, "method": "tools/call",
				"params": map[string]any{"name": "nerv", "arguments": map[string]any{"action": "start", "title": tc.name}},
			})
			startFrame := p.readFrame(2 * time.Second)
			// 非 codex 宿主动态解锁会多一帧 list_changed。
			if tc.clientInfoName != "codex-mcp-client" {
				_ = p.readFrame(2 * time.Second)
			}
			startPayload, isErr, errText := decodeToolTextJSON(t, startFrame)
			if isErr {
				t.Fatalf("nerv(start) 失败: %s", errText)
			}
			swarmID := startPayload["swarm_id"].(string)

			coord, err := store.GetAgent(context.Background(), swarmID, "coordinator")
			if err != nil {
				t.Fatalf("读取 coordinator 失败: %v", err)
			}
			if coord.Harness != tc.wantCoordDriver {
				t.Fatalf("coordinator.harness 不匹配: got=%q want=%q", coord.Harness, tc.wantCoordDriver)
			}

			// 省略 harness 派生 Worker，必须默认继承 coordinator.harness。
			p.send(map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "tools/call",
				"params": map[string]any{
					"name": "agent",
					"arguments": map[string]any{
						"action":    "spawn",
						"name":      "worker-inh",
						"workspace": "inherit",
						"brief":     "验证默认驱动继承",
					},
				},
			})
			spawnFrame := p.readFrame(2 * time.Second)
			_, spawnIsErr, spawnText := decodeToolTextJSON(t, spawnFrame)
			if spawnIsErr {
				t.Fatalf("agent(spawn) 失败: %s", spawnText)
			}

			runner.mu.Lock()
			if len(runner.spawned) != 1 || runner.spawned[0].Harness != tc.wantCoordDriver {
				got := runner.spawned
				runner.mu.Unlock()
				t.Fatalf("Worker 继承驱动不匹配: want=%q spawned=%+v", tc.wantCoordDriver, got)
			}
			runner.mu.Unlock()

			if err := p.closeAndWait(2 * time.Second); err != nil {
				t.Fatalf("代理退出异常: %v", err)
			}
		})
	}

	t.Run("无 Runner 时直接采用 ClientHarness", func(t *testing.T) {
		store := newMemStore()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			DefaultWorkDir: t.TempDir(),
			DefaultHarness: "claude",
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		res, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			Role:          mcp.RolePreSwarm,
			ClientHarness: "antigravity",
		}, "nerv", json.RawMessage(`{"action":"start","title":"nil-runner"}`))
		if err != nil {
			t.Fatalf("nerv(start) 失败: %v", err)
		}
		swarmID := res.(map[string]any)["swarm_id"].(string)
		coord, err := store.GetAgent(context.Background(), swarmID, "coordinator")
		if err != nil || coord.Harness != "antigravity" {
			t.Fatalf("Runner==nil 时应直接采用 ClientHarness=antigravity，实际 coord=%+v err=%v", coord, err)
		}
	})
}
