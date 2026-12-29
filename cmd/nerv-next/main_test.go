package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nerv-project/nerv/vnext/api"
	"github.com/nerv-project/nerv/vnext/app"
	"github.com/nerv-project/nerv/vnext/driverbridge"
)

func TestCLISubcommands(t *testing.T) {
	t.Run("version 与帮助输出", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"version"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("version 执行失败: %v", err)
		}
		if !strings.Contains(out.String(), app.Version) {
			t.Fatalf("version 输出缺少版本号 %s: %q", app.Version, out.String())
		}

		out.Reset()
		if err := run(context.Background(), []string{"-h"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("-h 执行失败: %v", err)
		}
		for _, kw := range []string{"serve", "join", "mcp", "status", "holder", "version"} {
			if !strings.Contains(out.String(), kw) {
				t.Fatalf("帮助输出缺少子命令 %q:\n%s", kw, out.String())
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
			Runner:     driverbridge.NewMockBridgeRunner(),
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
			Runner:         driverbridge.NewMockBridgeRunner(),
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
