package driverbridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestBridgeRunnerDetachReattachAndResumeRealSDK 使用独立 OS holder + 真实 SDK 子进程验证：
// 1. Spawn(UseHolder=true) 透传非空 HolderUDS；
// 2. CloseDetach 断开控制连接后 holder.sock 保持存活且受管进程不死；
// 3. 新建同 StateDir 的 BridgeRunner 调用 Reattach 成功接管并继续收发回合与事件；
// 4. 对失联 UDS 返回包装 core.ErrNotFound 的错误，对不支持 Reattach 的驱动（opencode/pi）诚实返回 core.ErrUnsupported；
// 5. Resume 基于原生 SessionID 启动恢复会话并正常执行回合。
func TestBridgeRunnerDetachReattachAndResumeRealSDK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取当前测试二进制路径失败: %v", err)
	}
	stateDir := t.TempDir()
	newRunner := func() *BridgeRunner {
		r, err := NewBridgeRunner(Config{
			StateDir:     stateDir,
			OwnerID:      "local",
			NodeID:       "p02-node",
			HolderBinary: exe,
			SDKBinary:    exe,
			ExtraEnv:     map[string]string{envBridgeTestSDKWorker: "1"},
		})
		if err != nil {
			t.Fatalf("创建 BridgeRunner 失败: %v", err)
		}
		return r
	}

	r1 := newRunner()
	handle, err := r1.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-p02",
		AgentID:   "sdk-live-1",
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
		UseHolder: true,
	})
	if err != nil {
		t.Fatalf("Spawn(UseHolder=true) 失败: %v", err)
	}
	if strings.TrimSpace(handle.HolderUDS) == "" {
		t.Fatalf("Spawn(UseHolder=true) 必须返回非空 HolderUDS，实际 %+v", handle)
	}

	// 执行首回合确认会话存活。
	evCh1, err := r1.Events(ctx, handle)
	if err != nil {
		t.Fatalf("订阅首回合事件流失败: %v", err)
	}
	if _, err := r1.SendTurn(ctx, handle, core.TurnRequest{Prompt: "echo:before-detach"}); err != nil {
		t.Fatalf("Detach 前 SendTurn 失败: %v", err)
	}
	waitTurnDoneWithText(t, evCh1, "echo:before-detach")

	// 热重启分离：仅断开控制连接，受管 holder.sock 必须保持存活。
	if err := r1.CloseDetach(ctx); err != nil {
		t.Fatalf("CloseDetach 失败: %v", err)
	}
	if !isHolderSocketLive(handle.HolderUDS) {
		t.Fatalf("CloseDetach 后 holder.sock %s 必须保持存活", handle.HolderUDS)
	}

	// 新 BridgeRunner（模拟重启后进程）重附着并继续交互，最后干净 Kill。
	r2 := newRunner()
	defer func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = r2.Close(cleanCtx)
	}()

	reattached, err := r2.Reattach(ctx, core.ReattachRequest{
		SwarmID:   "sw-p02",
		AgentID:   handle.AgentID,
		AgentName: "worker-1",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		SessionID: handle.SessionID,
		HolderUDS: handle.HolderUDS,
	})
	if err != nil {
		t.Fatalf("新 BridgeRunner Reattach 活 holder 失败: %v", err)
	}
	if reattached.AgentID != handle.AgentID || reattached.HolderUDS != handle.HolderUDS {
		t.Fatalf("Reattach 句柄不一致: got=%+v want_id=%s want_uds=%s", reattached, handle.AgentID, handle.HolderUDS)
	}

	evCh2, err := r2.Events(ctx, reattached)
	if err != nil {
		t.Fatalf("Reattach 后订阅事件流失败: %v", err)
	}
	if _, err := r2.SendTurn(ctx, reattached, core.TurnRequest{Prompt: "echo:after-reattach"}); err != nil {
		t.Fatalf("Reattach 后 SendTurn 失败: %v", err)
	}
	waitTurnDoneWithText(t, evCh2, "echo:after-reattach")

	if err := r2.Kill(ctx, reattached); err != nil {
		t.Fatalf("Reattach 后 Kill 失败: %v", err)
	}

	// 校验诚实报错边界：失联 UDS 返 ErrNotFound；不支持 holder Reattach 的驱动诚实返 ErrUnsupported。
	_, err = r2.Reattach(ctx, core.ReattachRequest{
		AgentID:   "sdk-missing",
		Harness:   "sdk",
		HolderUDS: filepath.Join(t.TempDir(), "missing-holder.sock"),
	})
	if !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("失联 holder UDS 应返回 core.ErrNotFound，实际: %v", err)
	}
	for _, unsupported := range []string{"opencode", "pi"} {
		_, err = r2.Reattach(ctx, core.ReattachRequest{
			AgentID:   "unsup-1",
			Harness:   unsupported,
			HolderUDS: filepath.Join(t.TempDir(), "dummy.sock"),
		})
		if !errors.Is(err, core.ErrUnsupported) {
			t.Fatalf("驱动 %s 不支持 holder Reattach，应诚实返回 core.ErrUnsupported，实际: %v", unsupported, err)
		}
	}

	// 校验 Resume 经真实 SDK 驱动按原生 SessionID 恢复并正常执行回合。
	resumed, err := r2.Resume(ctx, core.ResumeRequest{
		Spawn: core.SpawnRequest{
			SwarmID:   "sw-p02",
			AgentID:   "sdk-resumed-1",
			AgentName: "worker-1",
			Role:      core.AgentRoleWorker,
			Harness:   "sdk",
			WorkDir:   t.TempDir(),
			UseHolder: true,
		},
		NativeSessionID: handle.SessionID,
	})
	if err != nil {
		t.Fatalf("BridgeRunner.Resume 失败: %v", err)
	}
	if resumed.SessionID == "" {
		t.Fatalf("Resume 返回的 SessionID 不能为空: %+v", resumed)
	}
	evCh3, err := r2.Events(ctx, resumed)
	if err != nil {
		t.Fatalf("Resume 后订阅事件流失败: %v", err)
	}
	if _, err := r2.SendTurn(ctx, resumed, core.TurnRequest{Prompt: "echo:after-resume"}); err != nil {
		t.Fatalf("Resume 后 SendTurn 失败: %v", err)
	}
	waitTurnDoneWithText(t, evCh3, "echo:after-resume")
}

func waitTurnDoneWithText(t *testing.T, ch <-chan core.RunnerEvent, wantSubstr string) {
	t.Helper()
	var buf strings.Builder
	deadline := time.After(8 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("事件流提前关闭，已收集输出=%q 期望包含=%q", buf.String(), wantSubstr)
			}
			switch ev.Kind {
			case core.RunnerEventOutputDelta:
				buf.WriteString(ev.Text)
			case core.RunnerEventTurnDone:
				if strings.Contains(buf.String(), wantSubstr) {
					return
				}
			case core.RunnerEventTurnFailed:
				t.Fatalf("回合执行失败: %s", ev.Error)
			}
		case <-deadline:
			t.Fatalf("等待回合完成超时，已收集输出=%q 期望包含=%q", buf.String(), wantSubstr)
		}
	}
}
