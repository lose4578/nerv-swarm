package codex_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/codex"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func TestCodexDriver_ReattachLiveAndDeadHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stateDir := t.TempDir()
	drv1 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"))
	h, res, err := drv1.Spawn(ctx, makeOpKey("op-codex-reattach-spawn"), helperSpawnSpec("codex-reattach-1", nil))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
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
	drv2 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"))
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

	// 4. 负例：socket 已失效或不存在时 Reattach 必须真实报错，严禁假成功。
	drv3 := codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode("owner-r", "node-r"))
	deadHandle := h
	deadHandle.HolderUDS = filepath.Join(t.TempDir(), "missing-holder.sock")
	if err := drv3.Reattach(ctx, deadHandle, closed1.Offset); err == nil {
		t.Fatal("不可达 holder.sock 的 Reattach 必须报错，严禁假成功")
	}
}
