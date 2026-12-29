package codex_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/codex"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestCodexDriver_ReattachLiveAndDeadHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stateDir := t.TempDir()
	drv1 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"), codex.WithAddressSpaceChecker(nil))
	spawnSpec := helperSpawnSpec("codex-reattach-1", nil)
	spawnSpec.Model = "gpt-6.3-astra"
	h, res, err := drv1.Spawn(ctx, makeOpKey("op-codex-reattach-spawn"), spawnSpec)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	// 验证 reattach-meta 已持久化 Model 字段
	metaBytes, err := os.ReadFile(filepath.Join(stateDir, "reattach-codex-reattach-1-1.json"))
	if err != nil {
		t.Fatalf("读取 codex reattach-meta 失败: %v", err)
	}
	var persisted struct {
		ThreadID string `json:"thread_id"`
		Model    string `json:"model"`
	}
	if err := json.Unmarshal(metaBytes, &persisted); err != nil || persisted.Model != "gpt-6.3-astra" {
		t.Fatalf("codex reattach-meta 应持久化 model=gpt-6.3-astra，实际: %s err=%v", string(metaBytes), err)
	}

	// 1. 跑完重启前第 1 轮并记下最新偏移。
	s1, err := drv1.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	if sub, err := drv1.SubmitTurn(ctx, h, makeOpKey("op-codex-reattach-t1"), makeFrame("d-r1", "hello-before")); err != nil || sub.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("重启前 SubmitTurn 失败: res=%+v err=%v", sub, err)
	}
	closed1 := waitFact(t, s1, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)
	_ = s1.Close()

	// 仅 Detach 断开旧驱动控制连接，保持 holder 与子进程继续存活。
	if det, err := drv1.Close(ctx, h, makeOpKey("op-codex-reattach-det"), spi.CloseDetach); err != nil || det.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CloseDetach 失败: res=%+v err=%v", det, err)
	}

	// 2. 使用全新空内存 Driver 实例（共享 stateDir）重附着活 holder.sock。
	drv2 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"), codex.WithAddressSpaceChecker(nil))
	if err := drv2.Reattach(ctx, h, closed1.Offset); err != nil {
		t.Fatalf("Reattach 活 codex holder 失败: %v", err)
	}
	t.Cleanup(func() {
		_, _ = drv2.Close(context.Background(), h, makeOpKey("op-codex-reattach-cleanup"), spi.CloseTerminateOwned)
	})

	s2, err := drv2.StreamEvents(ctx, h, closed1.Offset)
	if err != nil {
		t.Fatalf("Reattach 后 StreamEvents 失败: %v", err)
	}
	defer s2.Close()

	if sub2, err := drv2.SubmitTurn(ctx, h, makeOpKey("op-codex-reattach-t2"), makeFrame("d-r2", "hello-after")); err != nil || sub2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Reattach 后 SubmitTurn 失败: res=%+v err=%v", sub2, err)
	}
	waitFact(t, s2, spi.FactTurnClosed, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 3. 经重附着后的驱动彻底终止进程组。
	clRes, clErr := drv2.Close(ctx, h, makeOpKey("op-codex-reattach-term"), spi.CloseTerminateOwned)
	if clErr != nil || clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Reattach 后 TerminateOwned 失败: res=%+v err=%v", clRes, clErr)
	}

	// 4. 负例：socket 已失效或不存在时 Reattach 必须真实报错并标记 holder_gone_after_restart，严禁假成功。
	drv3 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"), codex.WithAddressSpaceChecker(nil))
	deadHandle := h
	deadHandle.HolderUDS = filepath.Join(t.TempDir(), "missing-holder.sock")
	if err := drv3.Reattach(ctx, deadHandle, closed1.Offset); !errors.Is(err, spi.ErrHolderGoneAfterRestart) {
		t.Fatalf("不可达 holder.sock 的 Reattach 必须返回 ErrHolderGoneAfterRestart，实际: %v", err)
	}
}

func TestCodexDriver_ReattachMetaMissingTerminatesOwnedHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stateDir := t.TempDir()
	drv1 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"), codex.WithAddressSpaceChecker(nil))
	h, res, err := drv1.Spawn(ctx, makeOpKey("op-codex-meta-miss-spawn"), helperSpawnSpec("codex-meta-miss-1", nil))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	if det, err := drv1.Close(ctx, h, makeOpKey("op-codex-meta-miss-det"), spi.CloseDetach); err != nil || det.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CloseDetach 失败: res=%+v err=%v", det, err)
	}

	probeCli, _, err := holder.ReattachLive(ctx, h.HolderUDS, h.InstanceID, h.ControlRev, 0, "test-probe")
	if err != nil {
		t.Fatalf("探测活 holder PID 失败: %v", err)
	}
	childPID := int(probeCli.SelfCheck().GetChildPid())
	_ = probeCli.Close()
	if childPID <= 0 {
		t.Fatalf("期望拿到有效子进程 PID，实际 %d", childPID)
	}

	// 删除 reattach-meta 模拟旧版本实例重启场景：Reattach 必须主动终止受管进程组并返回 ErrReattachMetaMissing。
	metaPath := filepath.Join(stateDir, "reattach-codex-meta-miss-1-1.json")
	if err := os.Remove(metaPath); err != nil {
		t.Fatalf("删除 codex reattach-meta 失败: %v", err)
	}

	drv2 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"), codex.WithAddressSpaceChecker(nil))
	err = drv2.Reattach(ctx, h, 0)
	if !errors.Is(err, spi.ErrReattachMetaMissing) {
		t.Fatalf("缺少 reattach-meta 时应返回 ErrReattachMetaMissing，实际: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		live, obs, _ := holder.InspectProcessTree(childPID, childPID)
		if obs && len(live) == 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("codex 缺 reattach-meta 放弃接管后旧子进程 pid=%d 仍存活（发生孤儿泄漏）", childPID)
}
