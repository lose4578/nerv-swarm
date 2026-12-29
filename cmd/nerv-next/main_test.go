package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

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
		for _, kw := range []string{"serve", "mcp", "status", "holder", "version"} {
			if !strings.Contains(out.String(), kw) {
				t.Fatalf("帮助输出缺少子命令 %q:\n%s", kw, out.String())
			}
		}
	})

	t.Run("status 查询真实 Headless Runtime", func(t *testing.T) {
		rt, err := app.New(context.Background(), app.Config{
			DataDir:    t.TempDir(),
			WorkDir:    t.TempDir(),
			ListenAddr: "127.0.0.1:0",
			NodeID:     "cli-status-node",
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

		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"status", "--addr", rt.BaseURL()}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("status 子命令执行失败: %v", err)
		}
		var parsed app.StatusResponse
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("status 输出不是合法 JSON: %v\n%s", err, out.String())
		}
		if parsed.NodeID != "cli-status-node" || parsed.Version != app.Version {
			t.Fatalf("status 响应字段不匹配: %+v", parsed)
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

	t.Run("未知子命令报错", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"unknown-cmd"}, strings.NewReader(""), &out, &errBuf); err == nil {
			t.Fatal("未知子命令必须返回错误")
		}
	})
}
