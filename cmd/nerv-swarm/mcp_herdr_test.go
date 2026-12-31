package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/app"
)

func TestMain(m *testing.M) {
	// 隔离宿主的 Herdr 终端环境变量，防止在真实 Herdr 终端内执行 go test 时误连宿主 socket。
	_ = os.Unsetenv("HC_TERMINAL_SOCKET")
	_ = os.Unsetenv("HC_TERMINAL_ID")
	_ = os.Unsetenv("HC_SCOPE")
	os.Exit(m.Run())
}

func TestAttachHerdrBridge_NonHerdrEnv(t *testing.T) {
	t.Setenv("HC_TERMINAL_SOCKET", "")
	t.Setenv("HC_TERMINAL_ID", "")

	var errBuf bytes.Buffer
	onChange, cleanup := attachHerdrBridge("http://127.0.0.1:7620", "", &errBuf)
	if onChange != nil {
		t.Fatal("非 Herdr 环境下不应启用桥接回调")
	}
	if cleanup == nil {
		t.Fatal("cleanup 函数不应为 nil")
	}
	cleanup()
	if errBuf.Len() != 0 {
		t.Fatalf("非 Herdr 环境不应输出任何 stderr 提示，实际: %q", errBuf.String())
	}
}

func TestAttachHerdrBridge_MissingBoardBinDegradesSafely(t *testing.T) {
	t.Setenv("HC_TERMINAL_SOCKET", filepath.Join(t.TempDir(), "unused.sock"))
	t.Setenv("HC_TERMINAL_ID", "t-missing-board")
	t.Setenv("PATH", t.TempDir())

	var errBuf bytes.Buffer
	onChange, cleanup := attachHerdrBridge("http://127.0.0.1:7620", "", &errBuf)
	if onChange != nil {
		t.Fatal("未找到 nerv-board 时应安全降级为无桥接")
	}
	cleanup()

	notice := strings.TrimSpace(errBuf.String())
	if notice == "" || strings.Contains(notice, "\n") {
		t.Fatalf("缺少 nerv-board 时应向 stderr 打印单行中文提示，实际: %q", errBuf.String())
	}
	if !strings.Contains(notice, "nerv-board") {
		t.Fatalf("stderr 提示应包含 nerv-board 说明，实际: %q", notice)
	}

	// 验证降级后 runMCP 依然正常完成 initialize + nerv(start) 闭环。
	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"降级验证"}}}`,
	}, "\n") + "\n"
	var out, mcpErr bytes.Buffer
	if err := run(context.Background(), []string{
		"mcp", "--data-dir", t.TempDir(), "--work-dir", t.TempDir(),
	}, strings.NewReader(input), &out, &mcpErr); err != nil {
		t.Fatalf("降级场景下 runMCP 失败: %v (stderr=%s)", err, mcpErr.String())
	}
	if !strings.Contains(out.String(), "notifications/tools/list_changed") {
		t.Fatalf("降级场景下 MCP 应正常启群解锁，实际输出:\n%s", out.String())
	}
	if !strings.Contains(mcpErr.String(), "nerv-board") {
		t.Fatalf("降级场景下 MCP stderr 应包含单行提示，实际: %q", mcpErr.String())
	}
}

// fakeHerdrUDS 模拟最小 herdr-core Unix Socket JSON-RPC 2.0 服务端，用于验证 runMCP 接线。
type fakeHerdrUDS struct {
	sockPath string
	ln       net.Listener

	mu     sync.Mutex
	labels map[string]map[string]string
	conns  []net.Conn
	closed bool
}

func startFakeHerdrUDS(t *testing.T, rootTID string) *fakeHerdrUDS {
	t.Helper()
	sockPath := filepath.Join(t.TempDir(), "herdr.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听 mock herdr socket 失败: %v", err)
	}
	s := &fakeHerdrUDS{
		sockPath: sockPath,
		ln:       ln,
		labels: map[string]map[string]string{
			rootTID: {},
		},
	}
	go s.acceptLoop()
	t.Cleanup(s.close)
	return s
}

func (s *fakeHerdrUDS) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	_ = s.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (s *fakeHerdrUDS) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns = append(s.conns, conn)
		s.mu.Unlock()
		go s.serveConn(conn)
	}
}

func (s *fakeHerdrUDS) serveConn(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReaderSize(conn, 16*1024)
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return
			}
			if len(bytes.TrimSpace(line)) == 0 {
				return
			}
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(line, &req); err != nil {
			return
		}

		switch req.Method {
		case "terminal.label":
			var p struct {
				Terminal string            `json:"terminal"`
				Labels   map[string]string `json:"labels"`
			}
			_ = json.Unmarshal(req.Params, &p)
			s.mu.Lock()
			cur := s.labels[p.Terminal]
			if cur == nil {
				cur = make(map[string]string)
				s.labels[p.Terminal] = cur
			}
			for k, v := range p.Labels {
				if v == "" {
					delete(cur, k)
				} else {
					cur[k] = v
				}
			}
			snap := copyStringMap(cur)
			s.mu.Unlock()
			s.writeResult(conn, req.ID, map[string]any{
				"address": p.Terminal,
				"state":   "live",
				"labels":  snap,
			})
		case "terminal.list":
			s.writeResult(conn, req.ID, map[string]any{
				"terminals": []any{},
			})
		case "events.subscribe":
			s.writeResult(conn, req.ID, map[string]any{
				"seq":       0,
				"terminals": []any{},
			})
			// 保持连接打开直至客户端或服务端关闭。
			_, _ = io.Copy(io.Discard, r)
			return
		default:
			s.writeResult(conn, req.ID, map[string]any{})
		}
	}
}

func (s *fakeHerdrUDS) writeResult(conn net.Conn, id json.RawMessage, result any) {
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return
	}
	raw = append(raw, '\n')
	_, _ = conn.Write(raw)
}

func (s *fakeHerdrUDS) labelSnapshot(tid string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return copyStringMap(s.labels[tid])
}

func (s *fakeHerdrUDS) waitLabel(t *testing.T, tid, key, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		got := s.labelSnapshot(tid)[key]
		if got == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待主终端 %s 标签 %s=%q 超时，当前标签: %+v", tid, key, want, s.labelSnapshot(tid))
}

func copyStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func writeFakeBoardBin(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "nerv-board")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("写入 mock nerv-board 失败: %v", err)
	}
	return dir
}

func TestRunMCP_HerdrBridgeWiring_ProxyAndInProcess(t *testing.T) {
	const rootTID = "t-mcp-root"
	fakeBoardDir := writeFakeBoardBin(t)
	t.Setenv("PATH", fakeBoardDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("HC_TERMINAL_ID", rootTID)

	runSessionCheck := func(t *testing.T, mcpArgs []string, stopExplicitly bool) {
		t.Helper()
		herdrSrv := startFakeHerdrUDS(t, rootTID)
		t.Setenv("HC_TERMINAL_SOCKET", herdrSrv.sockPath)

		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		var errBuf bytes.Buffer
		errOut := newSyncWriter(&errBuf)
		readStderr := func() string {
			errOut.mu.Lock()
			defer errOut.mu.Unlock()
			return errBuf.String()
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- run(ctx, mcpArgs, inR, outW, errOut)
			_ = outW.Close()
		}()

		framesCh := make(chan map[string]any, 64)
		readErrCh := make(chan error, 1)
		go func() {
			reader := bufio.NewReader(outR)
			for {
				line, err := reader.ReadBytes('\n')
				if err != nil {
					if errors.Is(err, io.EOF) && len(bytes.TrimSpace(line)) == 0 {
						close(framesCh)
						readErrCh <- nil
						return
					}
					if len(bytes.TrimSpace(line)) == 0 {
						close(framesCh)
						readErrCh <- err
						return
					}
				}
				line = bytes.TrimSpace(line)
				if len(line) == 0 {
					continue
				}
				var msg map[string]any
				if uerr := json.Unmarshal(line, &msg); uerr != nil {
					close(framesCh)
					readErrCh <- uerr
					return
				}
				framesCh <- msg
			}
		}()

		writeRPC := func(frame map[string]any) {
			raw, err := json.Marshal(frame)
			if err != nil {
				t.Fatalf("序列化 RPC 失败: %v", err)
			}
			if _, err := inW.Write(append(raw, '\n')); err != nil {
				t.Fatalf("写入 RPC 失败: %v", err)
			}
		}
		readResponseByID := func(wantID float64) map[string]any {
			for msg := range framesCh {
				if id, ok := msg["id"].(float64); ok && id == wantID {
					return msg
				}
			}
			t.Fatalf("等待响应 id=%v 时输出流已关闭: err=%v (stderr=%s)", wantID, <-readErrCh, readStderr())
			return nil
		}

		writeRPC(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "initialize",
			"params":  map[string]any{"protocolVersion": "2025-03-26"},
		})
		_ = readResponseByID(1)

		writeRPC(map[string]any{
			"jsonrpc": "2.0",
			"id":      2,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "nerv",
				"arguments": map[string]any{"action": "start", "title": "Herdr接线验证"},
			},
		})
		startResp := readResponseByID(2)
		startText := startResp["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		var startPayload map[string]any
		if err := json.Unmarshal([]byte(startText), &startPayload); err != nil {
			t.Fatalf("解析 nerv(start) 返回失败: %v (%s)", err, startText)
		}
		swarmID, _ := startPayload["swarm_id"].(string)
		if swarmID == "" {
			t.Fatalf("nerv(start) 未返回 swarm_id: %s", startText)
		}

		// 验证桥接器已自动标注主终端 nerv.swarm。
		herdrSrv.waitLabel(t, rootTID, "nerv.swarm", swarmID, 5*time.Second)

		if stopExplicitly {
			writeRPC(map[string]any{
				"jsonrpc": "2.0",
				"id":      3,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "nerv",
					"arguments": map[string]any{"action": "stop"},
				},
			})
			_ = readResponseByID(3)
			herdrSrv.waitLabel(t, rootTID, "nerv.swarm", "", 5*time.Second)
			herdrSrv.waitLabel(t, rootTID, "nerv.rev", "", 5*time.Second)
		}

		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("runMCP 退出失败: %v (stderr=%s)", err, readStderr())
		}
		if !stopExplicitly {
			// 会话直接退出时 OnSwarmChanged(prev, "") 同样应清除主终端标签。
			herdrSrv.waitLabel(t, rootTID, "nerv.swarm", "", 5*time.Second)
			herdrSrv.waitLabel(t, rootTID, "nerv.rev", "", 5*time.Second)
		}
	}

	t.Run("共享 serve 代理模式自动挂载 Herdr 桥接", func(t *testing.T) {
		workDir := t.TempDir()
		rt, err := app.New(context.Background(), app.Config{
			DataDir:    t.TempDir(),
			WorkDir:    workDir,
			ListenAddr: "127.0.0.1:0",
			AuthToken:  "mcp-herdr-tok",
			Runner:     noopTestRunner{},
		})
		if err != nil {
			t.Fatalf("启动 serve Runtime 失败: %v", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = rt.Close(closeCtx)
		}()

		runSessionCheck(t, []string{
			"mcp", "--addr", rt.BaseURL(), "--token", "mcp-herdr-tok", "--work-dir", workDir,
		}, true)
	})

	t.Run("进程内独立模式（动态与 static-tools）自动挂载 Herdr 桥接", func(t *testing.T) {
		runSessionCheck(t, []string{
			"mcp", "--data-dir", t.TempDir(), "--work-dir", t.TempDir(),
		}, false)

		runSessionCheck(t, []string{
			"mcp", "--data-dir", t.TempDir(), "--work-dir", t.TempDir(), "--static-tools",
		}, true)
	})
}
