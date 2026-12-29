package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
)

func createShortRuntimeDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "nv-cli-*")
	if err != nil {
		t.Fatalf("创建短临时目录失败: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// TestDoctorSubcommandAndReports 验证 nerv-swarm doctor 的帮助、中文体检报告与 --json 输出覆盖全部 5 项检查。
func TestDoctorSubcommandAndReports(t *testing.T) {
	t.Run("帮助信息包含 doctor 子命令与核心标志", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		if err := run(context.Background(), []string{"-h"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("-h 执行失败: %v", err)
		}
		if !strings.Contains(out.String(), "doctor") {
			t.Fatalf("主帮助输出缺少 doctor 子命令:\n%s", out.String())
		}

		out.Reset()
		errBuf.Reset()
		if err := run(context.Background(), []string{"doctor", "--help"}, strings.NewReader(""), &out, &errBuf); err != nil {
			t.Fatalf("doctor --help 执行失败: %v", err)
		}
		for _, f := range []string{"-harness-env", "-data-dir", "-json"} {
			if !strings.Contains(errBuf.String(), f) {
				t.Fatalf("doctor --help 缺少标志 %s:\n%s", f, errBuf.String())
			}
		}
	})

	t.Run("全健康环境输出 ok 且 JSON 字段完整", func(t *testing.T) {
		dataDir := t.TempDir()
		defaultDir := filepath.Join(t.TempDir(), ".nerv-swarm")
		harnessFile := filepath.Join(dataDir, defaultHarnessesFilename)
		if err := os.WriteFile(harnessFile, []byte(`{"claude":{"unset":["ALL_PROXY"]},"codex":{"set":{"HTTP_PROXY":"http://127.0.0.1:17848"}}}`), 0o600); err != nil {
			t.Fatalf("写入 harnesses.json 失败: %v", err)
		}

		deps := doctorDeps{
			defaultDataDir: func() (string, error) { return defaultDir, nil },
			probeBinaries: func(context.Context) []driverbridge.BinaryCheck {
				return []driverbridge.BinaryCheck{
					{Harness: "claude", Binary: "claude", Available: true, Path: "/usr/bin/claude", Version: "2.1.358"},
					{Harness: "codex", Binary: "codex", Available: true, Path: "/usr/bin/codex", Version: "0.180.0"},
					{Harness: "antigravity", Binary: "agy", Available: true, Path: "/usr/bin/agy", Version: "1.6.5"},
				}
			},
			queryRLimit: func() (driverbridge.AddressSpaceLimitStatus, error) {
				return driverbridge.AddressSpaceLimitStatus{
					Supported:     true,
					SoftUnlimited: true,
					HardUnlimited: true,
					MinBytes:      1600 << 30,
					Sufficient:    true,
				}, nil
			},
			lookupEnv: func(string) (string, bool) { return "", false },
			inspectSockets: func() driverbridge.HolderSocketStatus {
				return driverbridge.HolderSocketStatus{Dir: "/run/user/1001/nerv", Total: 1, Live: 1, Stale: 0}
			},
		}

		// JSON 模式
		var jsonOut, errBuf bytes.Buffer
		if err := runDoctorWithDeps(context.Background(), []string{"--data-dir", dataDir, "--json"}, &jsonOut, &errBuf, deps); err != nil {
			t.Fatalf("doctor --json 执行失败: %v", err)
		}
		var rep DoctorReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("doctor --json 输出非法 JSON: %v\n%s", err, jsonOut.String())
		}
		if rep.Overall != "ok" {
			t.Fatalf("全健康环境应为 ok，实际: %+v", rep)
		}
		if rep.RLimitAS.Status != "ok" || rep.RLimitAS.Soft != "unlimited" || rep.RLimitAS.Hard != "unlimited" {
			t.Fatalf("RLIMIT_AS 报告不符: %+v", rep.RLimitAS)
		}
		if rep.Proxy.Status != "ok" || len(rep.Proxy.Conflicts) != 0 {
			t.Fatalf("Proxy 报告不符: %+v", rep.Proxy)
		}
		if !rep.HarnessEnv.Loaded || rep.HarnessEnv.Status != "ok" || rep.HarnessEnv.Source != "auto" || len(rep.HarnessEnv.Harnesses) != 2 {
			t.Fatalf("HarnessEnv 报告不符: %+v", rep.HarnessEnv)
		}
		if rep.HolderSockets.Status != "ok" || rep.HolderSockets.Stale != 0 || rep.HolderSockets.Live != 1 {
			t.Fatalf("HolderSockets 报告不符: %+v", rep.HolderSockets)
		}

		// 中文文本模式
		var textOut bytes.Buffer
		if err := runDoctorWithDeps(context.Background(), []string{"--data-dir", dataDir}, &textOut, &errBuf, deps); err != nil {
			t.Fatalf("doctor 文本模式执行失败: %v", err)
		}
		for _, kw := range []string{
			"nerv-swarm 环境体检报告",
			"Harness 二进制可用性",
			"RLIMIT_AS 软硬限状态",
			"代理环境变量冲突检查",
			"harnesses.json 加载状态",
			"Holder UDS 套接字状态",
			"体检结论: OK",
		} {
			if !strings.Contains(textOut.String(), kw) {
				t.Fatalf("中文体检报告缺少段落 %q:\n%s", kw, textOut.String())
			}
		}
	})

	t.Run("硬限受阻、socks5 代理冲突（含密钥脱敏）、未配置 harnesses.json 与陈旧套接字告警", func(t *testing.T) {
		dataDir := t.TempDir()
		defaultDir := filepath.Join(t.TempDir(), ".nerv-swarm")
		lowBytes := uint64(1050000000) * 1024
		envMap := map[string]string{
			"HTTP_PROXY":  "socks5://alice:topsecret@127.0.0.1:17846",
			"http_proxy":  "http://127.0.0.1:17848",
			"HTTPS_PROXY": "socks5://127.0.0.1:17846",
			"ALL_PROXY":   "socks5h://127.0.0.1:17846",
		}

		deps := doctorDeps{
			defaultDataDir: func() (string, error) { return defaultDir, nil },
			probeBinaries: func(context.Context) []driverbridge.BinaryCheck {
				return []driverbridge.BinaryCheck{
					{Harness: "claude", Binary: "claude", Available: true, Path: "/usr/bin/claude", Version: "2.1.358"},
					{Harness: "codex", Binary: "codex", Available: false},
				}
			},
			queryRLimit: func() (driverbridge.AddressSpaceLimitStatus, error) {
				return driverbridge.AddressSpaceLimitStatus{
					Supported:     true,
					SoftUnlimited: false,
					SoftBytes:     lowBytes,
					HardUnlimited: false,
					HardBytes:     lowBytes,
					MinBytes:      1600 << 30,
					Sufficient:    false,
					CanAutoRaise:  false,
				}, nil
			},
			lookupEnv: func(k string) (string, bool) {
				v, ok := envMap[k]
				return v, ok
			},
			inspectSockets: func() driverbridge.HolderSocketStatus {
				return driverbridge.HolderSocketStatus{Dir: "/run/user/1001/nerv", Total: 5, Live: 1, Stale: 4}
			},
		}

		var jsonOut, textOut, errBuf bytes.Buffer
		if err := runDoctorWithDeps(context.Background(), []string{"--data-dir", dataDir, "--json"}, &jsonOut, &errBuf, deps); err != nil {
			t.Fatalf("doctor --json 执行失败: %v", err)
		}
		if strings.Contains(jsonOut.String(), "topsecret") {
			t.Fatalf("doctor JSON 输出绝不能泄露代理密码明文:\n%s", jsonOut.String())
		}
		var rep DoctorReport
		if err := json.Unmarshal(jsonOut.Bytes(), &rep); err != nil {
			t.Fatalf("解析 JSON 失败: %v", err)
		}
		if rep.Overall != "warn" {
			t.Fatalf("告警场景 overall 应为 warn，实际 %q", rep.Overall)
		}
		if rep.RLimitAS.Status != "warn" || rep.RLimitAS.CanAutoRaise || !strings.Contains(rep.RLimitAS.Hint, "systemd-run") {
			t.Fatalf("硬限不足 RLIMIT_AS 诊断不符: %+v", rep.RLimitAS)
		}
		if rep.Proxy.Status != "warn" || len(rep.Proxy.Conflicts) < 3 {
			t.Fatalf("应同时检出 socks5、大小写不一致与缺少 NO_PROXY 冲突，实际: %+v", rep.Proxy)
		}
		if rep.HarnessEnv.Loaded || rep.HarnessEnv.Source != "none" || rep.HarnessEnv.Hint == "" {
			t.Fatalf("无 harnesses.json 且有代理冲突时应给出配置建议，实际: %+v", rep.HarnessEnv)
		}
		if rep.HolderSockets.Status != "warn" || rep.HolderSockets.Stale != 4 {
			t.Fatalf("陈旧套接字诊断不符: %+v", rep.HolderSockets)
		}

		if err := runDoctorWithDeps(context.Background(), []string{"--data-dir", dataDir}, &textOut, &errBuf, deps); err != nil {
			t.Fatalf("doctor 文本模式执行失败: %v", err)
		}
		if strings.Contains(textOut.String(), "topsecret") {
			t.Fatalf("doctor 文本输出绝不能泄露代理密码明文:\n%s", textOut.String())
		}
		if !strings.Contains(textOut.String(), "体检结论: WARN") || !strings.Contains(textOut.String(), "systemd-run") {
			t.Fatalf("文本输出缺少关键告警信息:\n%s", textOut.String())
		}
	})

	t.Run("软限偏低但硬限充足标为可自动拉高，非法 --harness-env 标为 error", func(t *testing.T) {
		badFile := filepath.Join(t.TempDir(), "bad.json")
		if err := os.WriteFile(badFile, []byte(`{not-json`), 0o600); err != nil {
			t.Fatalf("写入非法 JSON 失败: %v", err)
		}
		deps := doctorDeps{
			defaultDataDir: func() (string, error) { return t.TempDir(), nil },
			probeBinaries: func(context.Context) []driverbridge.BinaryCheck {
				return []driverbridge.BinaryCheck{{Harness: "claude", Binary: "claude", Available: true, Path: "/usr/bin/claude"}}
			},
			queryRLimit: func() (driverbridge.AddressSpaceLimitStatus, error) {
				return driverbridge.AddressSpaceLimitStatus{
					Supported:     true,
					SoftUnlimited: false,
					SoftBytes:     uint64(1050000000) * 1024,
					HardUnlimited: true,
					MinBytes:      1600 << 30,
					Sufficient:    false,
					CanAutoRaise:  true,
				}, nil
			},
			lookupEnv: func(string) (string, bool) { return "", false },
			inspectSockets: func() driverbridge.HolderSocketStatus {
				return driverbridge.HolderSocketStatus{Dir: "/tmp/nerv-0"}
			},
		}

		var out, errBuf bytes.Buffer
		if err := runDoctorWithDeps(context.Background(), []string{"--harness-env", badFile, "--json"}, &out, &errBuf, deps); err != nil {
			t.Fatalf("doctor 遇到非法 --harness-env 应输出完整错误报告而非中断: %v", err)
		}
		var rep DoctorReport
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("解析 JSON 失败: %v", err)
		}
		if rep.Overall != "error" || rep.HarnessEnv.Status != "error" || rep.HarnessEnv.Error == "" {
			t.Fatalf("非法 --harness-env 应标记 error: %+v", rep)
		}
		if !rep.RLimitAS.CanAutoRaise || !strings.Contains(rep.RLimitAS.Detail, "自动尝试拉高") {
			t.Fatalf("硬限充足时应标记可自动拉高: %+v", rep.RLimitAS)
		}
	})
}

// TestServeCleansUpStaleHolderSocketsOnStartup 验证 nerv-swarm serve 启动时自动清理陈旧 nh-*.sock 且不误删活套接字。
func TestServeCleansUpStaleHolderSocketsOnStartup(t *testing.T) {
	xdgDir := createShortRuntimeDir(t)
	t.Setenv("XDG_RUNTIME_DIR", xdgDir)
	t.Setenv("HOME", t.TempDir())

	udsDir := driverbridge.HolderUDSDir()
	if err := os.MkdirAll(udsDir, 0o700); err != nil {
		t.Fatalf("创建 UDS 目录失败: %v", err)
	}

	// 1. 活套接字
	liveSock := filepath.Join(udsDir, "nh-servelive0000001.sock")
	ln, err := net.Listen("unix", liveSock)
	if err != nil {
		t.Fatalf("监听活套接字失败: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			_ = c.Close()
		}
	}()

	// 2. 陈旧死套接字
	staleSock := filepath.Join(udsDir, "nh-servestale000001.sock")
	staleLn, err := net.Listen("unix", staleSock)
	if err != nil {
		t.Fatalf("创建陈旧套接字失败: %v", err)
	}
	if uln, ok := staleLn.(*net.UnixListener); ok {
		uln.SetUnlinkOnClose(false)
	}
	_ = staleLn.Close()

	dataDir := t.TempDir()
	workDir := t.TempDir()
	addrFile := filepath.Join(dataDir, serveAddrFilename)

	serveCtx, serveCancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	var outBuf, errBuf bytes.Buffer
	go func() {
		errCh <- run(serveCtx, []string{
			"serve",
			"--listen", "127.0.0.1:0",
			"--data-dir", dataDir,
			"--work-dir", workDir,
		}, strings.NewReader(""), &outBuf, &errBuf)
	}()

	deadline := time.Now().Add(5 * time.Second)
	started := false
	for time.Now().Before(deadline) {
		if _, ok := readServeAddrFile(addrFile); ok {
			started = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	serveCancel()
	if err := <-errCh; err != nil {
		t.Fatalf("serve 退出异常: %v (stderr=%s)", err, errBuf.String())
	}
	if !started {
		t.Fatalf("serve 未在超时内启动 (stderr=%s)", errBuf.String())
	}

	if _, err := os.Stat(staleSock); !os.IsNotExist(err) {
		t.Fatalf("serve 启动后应已清理陈旧套接字 %s，stat err=%v", staleSock, err)
	}
	if conn, err := net.DialTimeout("unix", liveSock, 200*time.Millisecond); err != nil {
		t.Fatalf("serve 不应误删活套接字 %s: %v", liveSock, err)
	} else {
		_ = conn.Close()
	}
	if !strings.Contains(errBuf.String(), "已清理 1 个陈旧 holder 套接字") {
		t.Fatalf("serve stderr 应记录陈旧套接字清理数量，实际:\n%s", errBuf.String())
	}
}
