package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// noopTestRunner 仅供 CLI 单元测试装配轻量 Runtime（避免探测宿主外部 CLI 二进制）。
type noopTestRunner struct{}

func (noopTestRunner) Harnesses(context.Context) ([]core.HarnessCapability, error) {
	return []core.HarnessCapability{{Name: "claude", Available: true, NativeFork: true}}, nil
}
func (noopTestRunner) SupportsNativeFork(string) bool { return false }
func (noopTestRunner) Spawn(context.Context, core.SpawnRequest) (core.SessionHandle, error) {
	return core.SessionHandle{}, core.ErrUnsupported
}
func (noopTestRunner) Fork(context.Context, core.ForkRequest) (core.SessionHandle, error) {
	return core.SessionHandle{}, core.ErrUnsupported
}
func (noopTestRunner) SendTurn(context.Context, core.SessionHandle, core.TurnRequest) (string, error) {
	return "", core.ErrUnsupported
}
func (noopTestRunner) CancelTurn(context.Context, core.SessionHandle, string) error {
	return core.ErrUnsupported
}
func (noopTestRunner) Kill(context.Context, core.SessionHandle) error { return core.ErrUnsupported }
func (noopTestRunner) Events(context.Context, core.SessionHandle) (<-chan core.RunnerEvent, error) {
	return nil, core.ErrUnsupported
}

func TestCLISubcommands(t *testing.T) {
	t.Run("version 与帮助输出", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"version"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("version 执行失败: %v", err)
		}
		if !strings.Contains(out.String(), "nerv-swarm "+app.Version) {
			t.Fatalf("version 输出应包含 nerv-swarm 与版本号 %s: %q", app.Version, out.String())
		}

		out.Reset()
		if err := run(context.Background(), []string{"-h"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("-h 执行失败: %v", err)
		}
		for _, kw := range []string{"serve", "join", "mcp", "status", "doctor", "setup", "version", "--launchers"} {
			if !strings.Contains(out.String(), kw) {
				t.Fatalf("帮助输出缺少关键项 %q:\n%s", kw, out.String())
			}
		}
		for _, banned := range []string{"holder", "--detach-on-exit"} {
			if strings.Contains(out.String(), banned) {
				t.Fatalf("帮助输出不应再包含已移除项 %q:\n%s", banned, out.String())
			}
		}
	})

	t.Run("join 帮助与参数校验", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"join", "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("join --help 执行失败: %v", err)
		}
		for _, flagName := range []string{"-hub", "-listen", "-node-id", "-pool-token", "-data-dir"} {
			if !strings.Contains(errBuf.String(), flagName) {
				t.Fatalf("join --help 缺少参数 %s:\n%s", flagName, errBuf.String())
			}
		}

		out.Reset()
		errBuf.Reset()
		if err := run(context.Background(), []string{"join"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("join 缺少 --hub 时必须返回错误")
		}
	})

	t.Run("status 优先查询 /v1/status 并支持 --token 鉴权", func(t *testing.T) {
		rt, err := app.New(context.Background(), app.Config{
			DataDir:    t.TempDir(),
			WorkDir:    t.TempDir(),
			ListenAddr: "127.0.0.1:0",
			NodeID:     "cli-status-node",
			AuthToken:  "cli-secret-token",
			Runner:     noopTestRunner{},
		})
		if err != nil {
			t.Fatalf("启动测试 Runtime 失败: %v", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = rt.Close(closeCtx)
		}()

		// 无 --token 必须返回 401 错误。
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"status", "--addr", rt.BaseURL()}, strings.NewReader(""), &out, &errBuf); err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("未携带 --token 时应返回 401 错误，实际: %v", err)
		}

		// 带 --token 成功查询 /v1/status 并包含节点池与版本信息。
		out.Reset()
		errBuf.Reset()
		if err := run(context.Background(), []string{"status", "--addr", rt.BaseURL(), "--token", "cli-secret-token"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("status 子命令执行失败: %v", err)
		}
		var parsed api.StatusResponse
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("status 输出不是合法 JSON: %v\n%s", err, out.String())
		}
		if parsed.NodeID != "cli-status-node" || parsed.Version != app.Version {
			t.Fatalf("status 响应字段不匹配: %+v", parsed)
		}
		if len(parsed.Nodes) != 1 || parsed.Nodes[0].NodeID != "cli-status-node" || !parsed.Nodes[0].Online {
			t.Fatalf("status 应展示在线节点池摘要，实际: %+v", parsed.Nodes)
		}
	})

	t.Run("status 在 /v1/status 返回 404 时兼容回退 /status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/status" {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(app.StatusResponse{
					Version: app.Version,
					NodeID:  "legacy-node",
				})
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"status", "--addr", srv.URL}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("status 回退 /status 失败: %v", err)
		}
		var parsed app.StatusResponse
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("解析回退响应失败: %v\n%s", err, out.String())
		}
		if parsed.NodeID != "legacy-node" {
			t.Fatalf("回退 /status 响应节点不匹配: %+v", parsed)
		}
	})

	t.Run("mcp 子命令 Stdio 解锁闭环", func(t *testing.T) {
		dataDir := t.TempDir()
		workDir := t.TempDir()
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"CLI-MCP测试"}}}`,
			`{"jsonrpc":"2.0","id":4,"method":"tools/list"}`,
		}, "\n") + "\n"
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"mcp", "--data-dir", dataDir, "--work-dir", workDir}, strings.NewReader(input), &out, &errBuf); err != nil {
			t.Fatalf("mcp 子命令执行失败: %v (stderr=%s)", err, errBuf.String())
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 5 {
			t.Fatalf("期望输出 5 帧（含 list_changed 通知），实际 %d 帧:\n%s", len(lines), out.String())
		}
		if !strings.Contains(lines[3], "notifications/tools/list_changed") {
			t.Fatalf("第 4 帧必须为 notifications/tools/list_changed，实际: %s", lines[3])
		}
		if !strings.Contains(lines[4], `"debate"`) || !strings.Contains(lines[4], `"recall"`) {
			t.Fatalf("解锁后 tools/list 必须包含 6 工具，实际: %s", lines[4])
		}
	})

	t.Run("serve 帮助参数与 join 接入真实 Hub 优雅退出", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"serve", "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("serve --help 执行失败: %v", err)
		}
		for _, flagName := range []string{"-mode", "-leaf-listen", "-hub", "-pool-token", "-auth-token", "-cors-origin"} {
			if !strings.Contains(errBuf.String(), flagName) {
				t.Fatalf("serve --help 缺少参数 %s:\n%s", flagName, errBuf.String())
			}
		}

		hubRT, err := app.New(context.Background(), app.Config{
			DataDir:        t.TempDir(),
			WorkDir:        t.TempDir(),
			ListenAddr:     "127.0.0.1:0",
			NodeID:         "cli-hub",
			PoolMode:       "hub",
			LeafListenAddr: "127.0.0.1:0",
			PoolToken:      "cli-pool-tok",
			Runner:         noopTestRunner{},
		})
		if err != nil {
			t.Fatalf("启动 Hub Runtime 失败: %v", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = hubRT.Close(closeCtx)
		}()

		joinCtx, joinCancel := context.WithCancel(context.Background())
		joinErrCh := make(chan error, 1)
		var joinOut, joinErrBuf bytes.Buffer
		go func() {
			joinErrCh <- run(joinCtx, []string{
				"join",
				"--hub", hubRT.LeafURL(),
				"--listen", "127.0.0.1:0",
				"--node-id", "cli-leaf.node",
				"--pool-token", "cli-pool-tok",
				"--data-dir", t.TempDir(),
				"--work-dir", t.TempDir(),
			}, strings.NewReader(""), &joinOut, &joinErrBuf)
		}()

		deadline := time.Now().Add(5 * time.Second)
		joined := false
		for time.Now().Before(deadline) {
			nodes, nErr := hubRT.PoolNodes(context.Background())
			if nErr == nil {
				for _, n := range nodes {
					if n.NodeID == "cli-leaf-node" && n.Online {
						joined = true
						break
					}
				}
			}
			if joined {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		joinCancel()
		if err := <-joinErrCh; err != nil {
			t.Fatalf("join 优雅退出异常: %v (stderr=%s)", err, joinErrBuf.String())
		}
		if !joined {
			t.Fatalf("Hub 未能在超时内发现 join 接入的 cli-leaf-node (stderr=%s)", joinErrBuf.String())
		}
	})

	t.Run("未知子命令报错", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"unknown-cmd"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("未知子命令必须返回错误")
		}
	})
}

// TestRound1P04bHarnessEnvDiscoveryAndValidation 验证 P0-4b：
// 1. serve/join/mcp 帮助均包含 -harness-env（mcp 同时包含 -addr 与 -token）；
// 2. 自动探测优先级：<dataDir>/harnesses.json > ~/.nerv-swarm/harnesses.json，缺失静默跳过；
// 3. 显式 --harness-env 缺失或 JSON 非法时直接报错。
func TestRound1P04bHarnessEnvDiscoveryAndValidation(t *testing.T) {
	t.Run("子命令帮助参数完整", func(t *testing.T) {
		for _, tc := range []struct {
			cmd   string
			flags []string
		}{
			{"serve", []string{"-harness-env", "-launchers"}},
			{"join", []string{"-harness-env", "-launchers"}},
			{"mcp", []string{"-addr", "-token", "-static-tools", "-harness-env", "-launchers"}},
		} {
			var out, errBuf bytes.Buffer
			if err := run(context.Background(), []string{tc.cmd, "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
				t.Fatalf("%s --help 执行失败: %v", tc.cmd, err)
			}
			for _, f := range tc.flags {
				if !strings.Contains(errBuf.String(), f) {
					t.Fatalf("%s --help 缺少参数 %s:\n%s", tc.cmd, f, errBuf.String())
				}
			}
		}
	})

	t.Run("自动探测优先级与错误处理", func(t *testing.T) {
		defaultData := filepath.Join(t.TempDir(), ".nerv-swarm")
		customData := filepath.Join(t.TempDir(), "custom-data")
		if err := os.MkdirAll(defaultData, 0o755); err != nil {
			t.Fatalf("创建默认目录失败: %v", err)
		}
		if err := os.MkdirAll(customData, 0o755); err != nil {
			t.Fatalf("创建自定义目录失败: %v", err)
		}

		// 1. 均不存在时静默跳过。
		got, err := resolveHarnessEnv("", customData, defaultData)
		if err != nil || len(got) != 0 {
			t.Fatalf("无 harnesses.json 时应静默跳过，实际 got=%+v err=%v", got, err)
		}

		// 2. 仅 ~/.nerv-swarm/harnesses.json 存在时回退加载。
		defFile := filepath.Join(defaultData, defaultHarnessesFilename)
		if err := os.WriteFile(defFile, []byte(`{"claude":{"set":{"HTTP_PROXY":""},"unset":["ALL_PROXY"]}}`), 0o600); err != nil {
			t.Fatalf("写入默认 harnesses.json 失败: %v", err)
		}
		got, err = resolveHarnessEnv("", customData, defaultData)
		if err != nil || got["claude"].Set["HTTP_PROXY"] != "" || len(got["claude"].Unset) != 1 {
			t.Fatalf("应回退加载 ~/.nerv-swarm/harnesses.json，实际 got=%+v err=%v", got, err)
		}

		// 3. <dataDir>/harnesses.json 存在时优先于默认目录。
		dataFile := filepath.Join(customData, defaultHarnessesFilename)
		if err := os.WriteFile(dataFile, []byte(`{"codex":{"set":{"HTTPS_PROXY":"http://127.0.0.1:17848"},"unset":["OPENAI_API_KEY"]}}`), 0o600); err != nil {
			t.Fatalf("写入 dataDir harnesses.json 失败: %v", err)
		}
		got, err = resolveHarnessEnv("", customData, defaultData)
		if err != nil || got["codex"].Set["HTTPS_PROXY"] != "http://127.0.0.1:17848" {
			t.Fatalf("应优先加载 <dataDir>/harnesses.json，实际 got=%+v err=%v", got, err)
		}

		// 4. 显式 --harness-env 优先；不存在或 JSON 非法直接报错。
		explicitFile := filepath.Join(t.TempDir(), "override.json")
		if err := os.WriteFile(explicitFile, []byte(`{"antigravity":{"set":{"SOCKS_PROXY":"socks5://127.0.0.1:17846"}}}`), 0o600); err != nil {
			t.Fatalf("写入显式配置失败: %v", err)
		}
		got, err = resolveHarnessEnv(explicitFile, customData, defaultData)
		if err != nil || got["antigravity"].Set["SOCKS_PROXY"] != "socks5://127.0.0.1:17846" {
			t.Fatalf("显式 --harness-env 应优先生效，实际 got=%+v err=%v", got, err)
		}
		if _, err := resolveHarnessEnv(filepath.Join(t.TempDir(), "missing.json"), customData, defaultData); err == nil {
			t.Fatal("显式指定不存在的 --harness-env 文件必须直接报错")
		}

		// 5. 自动探测到非法 JSON 必须直接报错。
		if err := os.WriteFile(dataFile, []byte(`{invalid-json`), 0o600); err != nil {
			t.Fatalf("写入非法 JSON 失败: %v", err)
		}
		if _, err := resolveHarnessEnv("", customData, defaultData); err == nil {
			t.Fatal("自动探测到非法 JSON 必须直接报错")
		}

		// 6. CLI serve 遇到非法 --harness-env 立即失败返回。
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"serve", "--listen", "127.0.0.1:0", "--data-dir", customData}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("serve 加载非法 harnesses.json 必须返回错误")
		}
	})

	t.Run("launchers.json 自动探测优先级、显式覆盖与错误处理", func(t *testing.T) {
		defaultData := filepath.Join(t.TempDir(), ".nerv-swarm")
		customData := filepath.Join(t.TempDir(), "custom-data")
		if err := os.MkdirAll(defaultData, 0o755); err != nil {
			t.Fatalf("创建默认目录失败: %v", err)
		}
		if err := os.MkdirAll(customData, 0o755); err != nil {
			t.Fatalf("创建自定义目录失败: %v", err)
		}

		// 1. 均不存在时静默跳过。
		got, err := resolveCustomLaunchers("", customData, defaultData)
		if err != nil || len(got) != 0 {
			t.Fatalf("无 launchers.json 时应静默跳过，实际 got=%+v err=%v", got, err)
		}

		// 2. 仅 ~/.nerv-swarm/launchers.json 存在时回退加载。
		defFile := filepath.Join(defaultData, defaultLaunchersFilename)
		if err := os.WriteFile(defFile, []byte(`{"aider":{"command":"aider","args":["--message","{{prompt}}"]}}`), 0o600); err != nil {
			t.Fatalf("写入默认 launchers.json 失败: %v", err)
		}
		got, err = resolveCustomLaunchers("", customData, defaultData)
		if err != nil || got["aider"].Command != "aider" {
			t.Fatalf("应回退加载 ~/.nerv-swarm/launchers.json，实际 got=%+v err=%v", got, err)
		}

		// 3. <dataDir>/launchers.json 存在时优先于默认目录。
		dataFile := filepath.Join(customData, defaultLaunchersFilename)
		if err := os.WriteFile(dataFile, []byte(`{"custom-x":{"command":"/bin/custom-x","args":["{{prompt}}"]}}`), 0o600); err != nil {
			t.Fatalf("写入 dataDir launchers.json 失败: %v", err)
		}
		got, err = resolveCustomLaunchers("", customData, defaultData)
		if err != nil || got["custom-x"].Command != "/bin/custom-x" {
			t.Fatalf("应优先加载 <dataDir>/launchers.json，实际 got=%+v err=%v", got, err)
		}

		// 4. 显式 --launchers 优先；缺失或缺少 command 直接报错。
		explicitFile := filepath.Join(t.TempDir(), "explicit-launchers.json")
		if err := os.WriteFile(explicitFile, []byte(`{"override-cli":{"command":"override-bin","args":["run","{{prompt}}"]}}`), 0o600); err != nil {
			t.Fatalf("写入显式 launchers.json 失败: %v", err)
		}
		got, err = resolveCustomLaunchers(explicitFile, customData, defaultData)
		if err != nil || got["override-cli"].Command != "override-bin" {
			t.Fatalf("显式 --launchers 应优先生效，实际 got=%+v err=%v", got, err)
		}
		if _, err := resolveCustomLaunchers(filepath.Join(t.TempDir(), "missing-launchers.json"), customData, defaultData); err == nil {
			t.Fatal("显式指定不存在的 --launchers 文件必须直接报错")
		}

		// 5. 自动探测到非法 launchers.json（缺少 command）必须直接报错，且 serve 立即失败返回。
		if err := os.WriteFile(dataFile, []byte(`{"broken":{"args":["{{prompt}}"]}}`), 0o600); err != nil {
			t.Fatalf("写入非法 launchers.json 失败: %v", err)
		}
		if _, err := resolveCustomLaunchers("", customData, defaultData); err == nil {
			t.Fatal("自动探测到非法 launchers.json 必须直接报错")
		}
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"serve", "--listen", "127.0.0.1:0", "--data-dir", customData}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("serve 加载非法 launchers.json 必须返回错误")
		}
	})
}

// TestRound1P05ServeAddrAndMCPProxyNoSplitBrain 验证 P0-5：
//  1. nerv-swarm serve 启动后原子写盘 <dataDir>/serve.addr，优雅退出时自动清理；
//  2. 即使存在本机代理环境变量（HTTP_PROXY），nerv-swarm mcp 自动发现 <dataDir>/serve.addr 并绕过代理探活 /healthz，
//     经 ServeStdioProxy 共享唯一 serve 实例：mcp 发帖 -> serve SSE 实时收到；serve /chat -> mcp wait 即时唤醒；
//  3. 显式 --addr + --token 附着鉴权 serve，显式不可达 --addr 明确报错，残留死 serve.addr 自动回退进程内独立 Runtime。
func TestRound1P05ServeAddrAndMCPProxyNoSplitBrain(t *testing.T) {
	// 注入毒化代理环境变量，验证 /healthz 与 ServeStdioProxy 100% 绕过回环代理。
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("http_proxy", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("https_proxy", "http://127.0.0.1:1")
	t.Setenv("HOME", t.TempDir())

	dataDir := t.TempDir()
	workDir := t.TempDir()
	addrFile := filepath.Join(dataDir, serveAddrFilename)

	// 1. 启动真实 nerv-swarm serve。
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	var serveOut, serveErrBuf bytes.Buffer
	go func() {
		serveErrCh <- run(serveCtx, []string{
			"serve",
			"--listen", "127.0.0.1:0",
			"--data-dir", dataDir,
			"--work-dir", workDir,
		}, strings.NewReader(""), &serveOut, &serveErrBuf)
	}()

	var serveBaseURL string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if addr, ok := readServeAddrFile(addrFile); ok && probeServeHealthz(context.Background(), addr) == nil {
			serveBaseURL = normalizeHTTPBaseURL(addr)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if serveBaseURL == "" {
		serveCancel()
		t.Fatalf("nerv-swarm serve 未在超时内写入可用 serve.addr (stderr=%s)", serveErrBuf.String())
	}

	// 2. 启动 nerv-swarm mcp（不传 --addr，自动探测 <dataDir>/serve.addr 并经 ServeStdioProxy 附着）。
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	mcpCtx, mcpCancel := context.WithCancel(context.Background())
	mcpErrCh := make(chan error, 1)
	var mcpErrBuf bytes.Buffer
	go func() {
		defer outW.Close()
		mcpErrCh <- run(mcpCtx, []string{
			"mcp",
			"--data-dir", dataDir,
			"--work-dir", workDir,
		}, inR, outW, &mcpErrBuf)
	}()

	br := bufio.NewReaderSize(outR, 64*1024)
	writeRPC := func(v any) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("序列化 JSON-RPC 失败: %v", err)
		}
		b = append(b, '\n')
		if _, err := inW.Write(b); err != nil {
			t.Fatalf("写入 mcp stdin 失败: %v", err)
		}
	}
	readRPC := func() map[string]any {
		t.Helper()
		line, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("读取 mcp stdout 失败: %v (stderr=%s)", err, mcpErrBuf.String())
		}
		var m map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(line), &m); err != nil {
			t.Fatalf("解析 mcp JSON-RPC 失败: %v (raw=%s)", err, string(line))
		}
		return m
	}

	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": "2025-03-26"}})
	_ = readRPC()
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": map[string]any{
		"name":      "nerv",
		"arguments": map[string]any{"action": "start", "title": "消除双脑实测"},
	}})
	startResp := readRPC()
	notifyFrame := readRPC()
	if notifyFrame["method"] != "notifications/tools/list_changed" {
		t.Fatalf("附着 proxy 解锁后应发出 list_changed 通知，实际: %+v", notifyFrame)
	}
	startText := startResp["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	var startPayload map[string]any
	if err := json.Unmarshal([]byte(startText), &startPayload); err != nil {
		t.Fatalf("解析 nerv(start) 返回失败: %v (%s)", err, startText)
	}
	swarmID := startPayload["swarm_id"].(string)
	if swarmID == "" {
		t.Fatalf("nerv(start) 缺少 swarm_id: %+v", startPayload)
	}

	// 3. 在 serve 上打开实时 SSE 观察流，验证 mcp 发帖立刻实时推送到 serve SSE（零双脑）。
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseClient := newLoopbackSafeHTTPClient(0)
	defer sseClient.CloseIdleConnections()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, serveBaseURL+"/v1/swarms/"+swarmID+"/events", nil)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := sseClient.Do(sseReq)
	if err != nil || sseResp.StatusCode != http.StatusOK {
		t.Fatalf("连接 serve SSE 流失败: resp=%v err=%v", sseResp, err)
	}
	defer sseResp.Body.Close()

	sseMsgCh := make(chan core.BusEvent, 16)
	go func() {
		sbr := bufio.NewReaderSize(sseResp.Body, 64*1024)
		var evName, dataBuf string
		for {
			line, err := sbr.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				if evName == string(core.BusEventMessage) && dataBuf != "" {
					var bev core.BusEvent
					if json.Unmarshal([]byte(dataBuf), &bev) == nil {
						sseMsgCh <- bev
					}
				}
				evName, dataBuf = "", ""
				continue
			}
			if strings.HasPrefix(line, "event:") {
				evName = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") {
				d := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if dataBuf != "" {
					dataBuf += "\n" + d
				} else {
					dataBuf = d
				}
			}
		}
	}()
	time.Sleep(50 * time.Millisecond)

	// 通过 mcp 发帖 -> serve SSE 必须即时收到。
	writeRPC(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": map[string]any{
		"name":      "post",
		"arguments": map[string]any{"text": "来自 mcp 代理的实时帖子"},
	}})
	postResp := readRPC()
	postText := postResp["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
	var postPayload map[string]any
	if err := json.Unmarshal([]byte(postText), &postPayload); err != nil {
		t.Fatalf("解析 post 返回失败: %v (%s)", err, postText)
	}
	seqAfterPost := int64(postPayload["seq"].(float64))

	select {
	case bev := <-sseMsgCh:
		if bev.Message == nil || bev.Message.Seq != seqAfterPost || !strings.Contains(bev.Message.Text, "来自 mcp 代理的实时帖子") {
			t.Fatalf("serve SSE 收到消息不匹配: %+v", bev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("双脑故障：mcp 发帖未实时推送到 serve SSE！")
	}

	// 4. 反向验证：mcp 调用 wait -> serve 收到 POST /v1/swarms/{id}/chat -> mcp wait 即时唤醒！
	waitRespCh := make(chan map[string]any, 1)
	go func() {
		writeRPC(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": map[string]any{
			"name":      "wait",
			"arguments": map[string]any{"since": seqAfterPost, "mentions_only": true},
		}})
		waitRespCh <- readRPC()
	}()
	time.Sleep(60 * time.Millisecond)

	chatClient := newLoopbackSafeHTTPClient(5 * time.Second)
	defer chatClient.CloseIdleConnections()
	chatReq, _ := http.NewRequest(http.MethodPost, serveBaseURL+"/v1/swarms/"+swarmID+"/chat", strings.NewReader(`{"text":"来自 serve /chat 的实时指令"}`))
	chatReq.Header.Set("Content-Type", "application/json")
	chatResp, err := chatClient.Do(chatReq)
	if err != nil || chatResp.StatusCode != http.StatusCreated {
		t.Fatalf("调用 serve POST /chat 失败: resp=%v err=%v", chatResp, err)
	}
	chatResp.Body.Close()

	select {
	case wFrame := <-waitRespCh:
		wText := wFrame["result"].(map[string]any)["content"].([]any)[0].(map[string]any)["text"].(string)
		if !strings.Contains(wText, `"status":"events"`) || !strings.Contains(wText, "来自 serve /chat 的实时指令") {
			t.Fatalf("mcp wait 未收到来自 serve /chat 的唤醒消息: %s", wText)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("双脑故障：serve /chat 未唤醒 mcp wait！")
	}

	// 关闭 SSE、mcp 与 serve，验证 <dataDir>/serve.addr 自动清理。
	sseCancel()
	_ = inW.Close()
	mcpCancel()
	if err := <-mcpErrCh; err != nil && !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("mcp 退出异常: %v (stderr=%s)", err, mcpErrBuf.String())
	}

	serveCancel()
	if err := <-serveErrCh; err != nil {
		t.Fatalf("serve 优雅退出失败: %v (stderr=%s)", err, serveErrBuf.String())
	}
	if _, err := os.Stat(addrFile); !os.IsNotExist(err) {
		t.Fatalf("serve 优雅退出后必须清理 %s，实际 stat err=%v", addrFile, err)
	}

	// 5. 验证显式 --addr + --token 附着鉴权 Runtime，以及不可达 --addr 明确报错。
	authRT, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    workDir,
		ListenAddr: "127.0.0.1:0",
		AuthToken:  "proxy-secret-tok",
		Runner:     noopTestRunner{},
	})
	if err != nil {
		t.Fatalf("启动鉴权测试 Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = authRT.Close(closeCtx)
	}()

	authIn := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"显式addr鉴权测试"}}}`,
	}, "\n") + "\n"
	var authOut, authErr bytes.Buffer
	if err := run(context.Background(), []string{
		"mcp", "--addr", authRT.BaseURL(), "--token", "proxy-secret-tok", "--work-dir", workDir,
	}, strings.NewReader(authIn), &authOut, &authErr); err != nil {
		t.Fatalf("mcp --addr --token 执行失败: %v (stderr=%s)", err, authErr.String())
	}
	if !strings.Contains(authOut.String(), "notifications/tools/list_changed") {
		t.Fatalf("显式 --addr --token 附着后应解锁成功，实际:\n%s", authOut.String())
	}

	// 显式指定不可达 --addr 必须立即报错，严禁静默双脑回退。
	var badOut, badErr bytes.Buffer
	if err := run(context.Background(), []string{
		"mcp", "--addr", "http://127.0.0.1:1",
	}, strings.NewReader(""), &badOut, &badErr); err == nil {
		t.Fatal("显式指定不可达 --addr 时必须返回错误")
	}

	// 6. 残留失效 serve.addr（指向已死端口）时自动回退启动进程内独立 Runtime。
	staleDir := t.TempDir()
	if err := writeServeAddrFile(filepath.Join(staleDir, serveAddrFilename), "http://127.0.0.1:1"); err != nil {
		t.Fatalf("写入失效 serve.addr 失败: %v", err)
	}
	staleIn := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}` + "\n" +
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}` + "\n"
	var staleOut, staleErr bytes.Buffer
	if err := run(context.Background(), []string{
		"mcp", "--data-dir", staleDir, "--work-dir", workDir,
	}, strings.NewReader(staleIn), &staleOut, &staleErr); err != nil {
		t.Fatalf("失效 serve.addr 回退独立 Runtime 失败: %v (stderr=%s)", err, staleErr.String())
	}
	if !strings.Contains(staleOut.String(), `"name":"nerv"`) {
		t.Fatalf("回退独立 Runtime 输出异常:\n%s", staleOut.String())
	}
}

func TestDefaultDataDirPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("NERV_SWARM_DATA_DIR", "")
	t.Setenv("NERV_DATA_DIR", "")

	got, err := app.DefaultDataDir()
	if err != nil {
		t.Fatalf("默认 DefaultDataDir 失败: %v", err)
	}
	wantDefault := filepath.Join(home, ".nerv-swarm")
	if got != wantDefault {
		t.Fatalf("默认数据目录应为 %q，实际 %q", wantDefault, got)
	}

	fallbackDir := filepath.Join(t.TempDir(), "via-nerv-data-dir")
	t.Setenv("NERV_DATA_DIR", fallbackDir)
	got, err = app.DefaultDataDir()
	if err != nil || got != fallbackDir {
		t.Fatalf("设置 NERV_DATA_DIR 时应返回 %q，实际 got=%q err=%v", fallbackDir, got, err)
	}

	primaryDir := filepath.Join(t.TempDir(), "via-nerv-swarm-data-dir")
	t.Setenv("NERV_SWARM_DATA_DIR", primaryDir)
	got, err = app.DefaultDataDir()
	if err != nil || got != primaryDir {
		t.Fatalf("NERV_SWARM_DATA_DIR 应优先于 NERV_DATA_DIR 返回 %q，实际 got=%q err=%v", primaryDir, got, err)
	}
}

// TestMCPStaticToolsFlagProxyAndInProcess 验证 nerv-swarm mcp --static-tools 在代理模式与进程内回退模式下
// 均声明 listChanged:false 并静态暴露全部 9 枚主控工具。
func TestMCPStaticToolsFlagProxyAndInProcess(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	workDir := t.TempDir()

	verifyStaticOutput := func(t *testing.T, args []string) {
		t.Helper()
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"custom-host","version":"1.0"}}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		}, "\n") + "\n"
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), args, strings.NewReader(input), &out, &errBuf); err != nil {
			t.Fatalf("运行 %v 失败: %v (stderr=%s)", args, err, errBuf.String())
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("期望输出 2 帧，实际 %d:\n%s", len(lines), out.String())
		}
		if !strings.Contains(lines[0], `"listChanged":false`) {
			t.Fatalf("--static-tools 下 initialize 必须声明 listChanged=false，实际: %s", lines[0])
		}
		var listResp struct {
			Result struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
			t.Fatalf("解析 tools/list 响应失败: %v (%s)", err, lines[1])
		}
		if len(listResp.Result.Tools) != 9 || listResp.Result.Tools[0].Name != "nerv" || listResp.Result.Tools[8].Name != "debate" {
			t.Fatalf("--static-tools 下应静态暴露 9 枚主控工具，实际: %+v", listResp.Result.Tools)
		}
	}

	t.Run("进程内回退模式透传 --static-tools", func(t *testing.T) {
		verifyStaticOutput(t, []string{
			"mcp",
			"--data-dir", t.TempDir(),
			"--work-dir", workDir,
			"--static-tools",
		})
	})

	t.Run("代理模式透传 --static-tools", func(t *testing.T) {
		rt, err := app.New(context.Background(), app.Config{
			DataDir:    t.TempDir(),
			WorkDir:    workDir,
			ListenAddr: "127.0.0.1:0",
			Runner:     noopTestRunner{},
		})
		if err != nil {
			t.Fatalf("启动测试 Runtime 失败: %v", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = rt.Close(closeCtx)
		}()

		verifyStaticOutput(t, []string{
			"mcp",
			"--addr", rt.BaseURL(),
			"--work-dir", workDir,
			"--static-tools",
		})
	})
}
