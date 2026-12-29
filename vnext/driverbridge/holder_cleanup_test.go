package driverbridge

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

func createShortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "nv-uds-*")
	if err != nil {
		t.Fatalf("创建短路径临时目录失败: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func createStaleUnixSocket(t *testing.T, sockPath string) {
	t.Helper()
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("创建测试 UDS 失败 %s: %v", sockPath, err)
	}
	if uln, ok := ln.(*net.UnixListener); ok {
		uln.SetUnlinkOnClose(false)
	}
	if err := ln.Close(); err != nil {
		t.Fatalf("关闭测试 UDS 失败 %s: %v", sockPath, err)
	}
}

// TestCleanupStaleHolderSockets 验证仅删除无法 dial 的陈旧 nh-*.sock，绝不误删活套接字及无关文件。
func TestCleanupStaleHolderSockets(t *testing.T) {
	xdgDir := createShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", xdgDir)

	udsDir := HolderUDSDir()
	wantDir := filepath.Join(xdgDir, "nerv")
	if udsDir != wantDir {
		t.Fatalf("HolderUDSDir 应使用隔离目录 %q，实际 %q", wantDir, udsDir)
	}
	if err := os.MkdirAll(udsDir, 0o700); err != nil {
		t.Fatalf("创建 UDS 目录失败: %v", err)
	}

	// 1. 活套接字（必须保留且保持可连接）
	liveSock := filepath.Join(udsDir, "nh-live000000000001.sock")
	liveLn, err := net.Listen("unix", liveSock)
	if err != nil {
		t.Fatalf("监听活 UDS 失败: %v", err)
	}
	defer func() { _ = liveLn.Close() }()
	go func() {
		for {
			conn, aErr := liveLn.Accept()
			if aErr != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	// 2. 陈旧死套接字（真实未 unlink 的死 unix socket + 孤立空 .sock）
	staleSock1 := filepath.Join(udsDir, "nh-stale00000000001.sock")
	createStaleUnixSocket(t, staleSock1)
	staleSock2 := filepath.Join(udsDir, "nh-stale00000000002.sock")
	if err := os.WriteFile(staleSock2, nil, 0o600); err != nil {
		t.Fatalf("创建陈旧占位套接字文件失败: %v", err)
	}

	// 3. 无关文件与目录（绝不误删）
	unrelatedSock := filepath.Join(udsDir, "other-daemon.sock")
	if err := os.WriteFile(unrelatedSock, []byte("keep"), 0o600); err != nil {
		t.Fatalf("创建无关文件失败: %v", err)
	}
	subDir := filepath.Join(udsDir, "nh-subdir.sock")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatalf("创建同名目录失败: %v", err)
	}

	// InspectHolderSockets 只读统计，不删除任何文件
	before := InspectHolderSockets()
	if before.Dir != udsDir || before.Total != 3 || before.Live != 1 || before.Stale != 2 {
		t.Fatalf("清理前 InspectHolderSockets 统计不符: %+v", before)
	}

	// CleanupStaleHolderSockets 仅删除 2 个陈旧 nh-*.sock
	removed := CleanupStaleHolderSockets()
	if removed != 2 {
		t.Fatalf("期望清理 2 个陈旧套接字，实际清理 %d 个", removed)
	}

	if _, err := os.Stat(staleSock1); !os.IsNotExist(err) {
		t.Fatalf("陈旧套接字 %s 应已删除，stat err=%v", staleSock1, err)
	}
	if _, err := os.Stat(staleSock2); !os.IsNotExist(err) {
		t.Fatalf("陈旧套接字 %s 应已删除，stat err=%v", staleSock2, err)
	}
	if !isHolderSocketLive(liveSock) {
		t.Fatalf("活套接字 %s 被误删或不可连接", liveSock)
	}
	if _, err := os.Stat(unrelatedSock); err != nil {
		t.Fatalf("无关文件 %s 不应被删除: %v", unrelatedSock, err)
	}
	if info, err := os.Stat(subDir); err != nil || !info.IsDir() {
		t.Fatalf("同名子目录 %s 不应被删除: info=%v err=%v", subDir, info, err)
	}

	// 再次清理应幂等返回 0
	if again := CleanupStaleHolderSockets(); again != 0 {
		t.Fatalf("幂等二次清理应返回 0，实际 %d", again)
	}
	after := InspectHolderSockets()
	if after.Total != 1 || after.Live != 1 || after.Stale != 0 {
		t.Fatalf("清理后 InspectHolderSockets 统计不符: %+v", after)
	}

	// 目录不存在时返回 0
	missingXDG := createShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", missingXDG)
	if n := CleanupStaleHolderSockets(); n != 0 {
		t.Fatalf("UDS 目录不存在时应返回 0，实际 %d", n)
	}
}

// TestBridgeRunnerRemovesHolderUDSOnKillAndExit 验证 Kill 确认退出与收到 FactProcExited 后均会清理对应 holder UDS。
func TestBridgeRunnerRemovesHolderUDSOnKillAndExit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	udsDir := createShortTempDir(t)

	t.Run("Kill 确认退出后清理 holder UDS（且忽略已不存在的 UDS）", func(t *testing.T) {
		stub := newStubDriver("claude")
		reg := shared.NewRegistry()
		_ = reg.Register("claude", stub)
		runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-uds-kill"}, reg)

		sockKill := filepath.Join(udsDir, "nh-kill000000000001.sock")
		createStaleUnixSocket(t, sockKill)

		h, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-uds-kill", Harness: "claude", WorkDir: t.TempDir()})
		if err != nil {
			t.Fatalf("Spawn 失败: %v", err)
		}
		runner.mu.Lock()
		runner.sessions[h.AgentID].spiHandle.HolderUDS = sockKill
		runner.mu.Unlock()

		if err := runner.Kill(ctx, h); err != nil {
			t.Fatalf("Kill 失败: %v", err)
		}
		if _, err := os.Stat(sockKill); !os.IsNotExist(err) {
			t.Fatalf("Kill 确认退出后应删除 holder UDS %s，stat err=%v", sockKill, err)
		}

		// UDS 预先已不存在时 Kill 也必须正常成功（忽略 os.ErrNotExist）
		hMissing, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-uds-missing", Harness: "claude", WorkDir: t.TempDir()})
		if err != nil {
			t.Fatalf("Spawn 失败: %v", err)
		}
		runner.mu.Lock()
		runner.sessions[hMissing.AgentID].spiHandle.HolderUDS = filepath.Join(udsDir, "nh-not-exist0000001.sock")
		runner.mu.Unlock()
		if err := runner.Kill(ctx, hMissing); err != nil {
			t.Fatalf("UDS 不存在时 Kill 不应报错: %v", err)
		}
	})

	t.Run("CloseReport 仍有残留子进程时不误删 holder UDS", func(t *testing.T) {
		stub := newStubDriver("claude")
		stub.closeOverride = func(_ spi.Handle, key *nervv1.OpKey) (*nervv1.OpResult, error) {
			return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				CloseReport: &nervv1.CloseReport{
					RemainingChildPids: []int32{42424},
					OutcomeNote:        "存在残留子进程",
				},
			}), nil
		}
		reg := shared.NewRegistry()
		_ = reg.Register("claude", stub)
		runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-uds-remain"}, reg)

		sockRemain := filepath.Join(udsDir, "nh-rem0000000000001.sock")
		createStaleUnixSocket(t, sockRemain)

		h, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-uds-remain", Harness: "claude", WorkDir: t.TempDir()})
		if err != nil {
			t.Fatalf("Spawn 失败: %v", err)
		}
		runner.mu.Lock()
		runner.sessions[h.AgentID].spiHandle.HolderUDS = sockRemain
		runner.mu.Unlock()

		if err := runner.Kill(ctx, h); err != nil {
			t.Fatalf("Kill 返回异常: %v", err)
		}
		if _, err := os.Stat(sockRemain); err != nil {
			t.Fatalf("存在残留子进程时不应提前删除 holder UDS %s: %v", sockRemain, err)
		}
	})

	t.Run("收到 FactProcExited 退出事件后自动清理 holder UDS", func(t *testing.T) {
		stub := newStubDriver("antigravity")
		reg := shared.NewRegistry()
		_ = reg.Register("antigravity", stub)
		runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-uds-exit"}, reg)

		sockExit := filepath.Join(udsDir, "nh-exit000000000001.sock")
		createStaleUnixSocket(t, sockExit)

		h, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-uds-exit", Harness: "antigravity", WorkDir: t.TempDir()})
		if err != nil {
			t.Fatalf("Spawn 失败: %v", err)
		}
		runner.mu.Lock()
		runner.sessions[h.AgentID].spiHandle.HolderUDS = sockExit
		runner.mu.Unlock()

		stub.mu.Lock()
		fb := stub.facts[h.AgentID]
		stub.mu.Unlock()
		fb.Emit(spi.DriverFact{Kind: spi.FactProcExited, InstanceID: h.AgentID, ExitCode: 0})

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(sockExit); os.IsNotExist(err) {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if _, err := os.Stat(sockExit); !os.IsNotExist(err) {
			t.Fatalf("收到 FactProcExited 后应自动清理 holder UDS %s，stat err=%v", sockExit, err)
		}
	})
}

// TestDoctorBridgeHelpers 验证 driverbridge 暴露的 RLIMIT_AS 与二进制探测辅助函数基础行为。
func TestDoctorBridgeHelpers(t *testing.T) {
	rlim, err := QueryAddressSpaceLimitStatus()
	if err != nil {
		t.Fatalf("QueryAddressSpaceLimitStatus 失败: %v", err)
	}
	if rlim.MinBytes == 0 {
		t.Fatalf("MinBytes 不应为 0: %+v", rlim)
	}

	// 使用隔离 PATH（含假 claude 脚本）验证 ProbeDoctorBinaries 正确识别可用与未安装二进制
	fakeBinDir := t.TempDir()
	fakeClaude := filepath.Join(fakeBinDir, "claude")
	if err := os.WriteFile(fakeClaude, []byte("#!/bin/sh\necho '9.9.9 (Fake Claude)'\n"), 0o755); err != nil {
		t.Fatalf("写入假 claude 脚本失败: %v", err)
	}
	t.Setenv("PATH", fakeBinDir)

	checks := ProbeDoctorBinaries(context.Background())
	byHarness := make(map[string]BinaryCheck, len(checks))
	for _, c := range checks {
		byHarness[c.Harness] = c
	}
	if !byHarness["claude"].Available || byHarness["claude"].Version != "9.9.9 (Fake Claude)" {
		t.Fatalf("claude 探测结果不符: %+v", byHarness["claude"])
	}
	if byHarness["codex"].Available {
		t.Fatalf("隔离 PATH 下 codex 应报不可用，实际: %+v", byHarness["codex"])
	}
	if byHarness["antigravity"].Binary != "agy" {
		t.Fatalf("antigravity 默认二进制应为 agy，实际: %+v", byHarness["antigravity"])
	}
}
