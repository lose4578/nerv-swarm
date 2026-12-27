package sdk_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/sdk"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func TestSDKDriver_ReattachLiveAndDeadHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()

	// 使用独立 OS 保活 holder（测试自身二进制的 holder / sdk-worker 子命令）。
	drv1 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	h, res, err := drv1.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-spawn"}, spi.SpawnSpec{
		InstanceID: "sdk-reattach-1",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	s1, err := drv1.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := drv1.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-t1"}, &nervv1.DeliveryFrame{
		DeliveryId: "d-r1",
		Payload:    []byte("before-reattach"),
	}); err != nil {
		t.Fatal(err)
	}
	var lastOff spi.EventOffset
	for {
		f := <-s1.Events()
		if f.Kind == spi.FactTurnClosed {
			lastOff = f.Offset
			break
		}
	}
	_ = s1.Close()

	if _, err := drv1.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-det"}, spi.CloseDetach); err != nil {
		t.Fatal(err)
	}

	// 全新空 Driver 实例重附着活 holder.sock 并执行新回合 + 彻底终止。
	drv2 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	if err := drv2.Reattach(ctx, h, lastOff); err != nil {
		t.Fatalf("Reattach 活 SDK holder 失败: %v", err)
	}
	t.Cleanup(func() {
		_, _ = drv2.Close(context.Background(), h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-clean"}, spi.CloseTerminateOwned)
	})

	s2, err := drv2.StreamEvents(ctx, h, lastOff)
	if err != nil {
		t.Fatalf("Reattach 后 StreamEvents 失败: %v", err)
	}
	defer s2.Close()

	if _, err := drv2.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-t2"}, &nervv1.DeliveryFrame{
		DeliveryId: "d-r2",
		Payload:    []byte("after-reattach"),
	}); err != nil {
		t.Fatal(err)
	}
	sawOut := false
	dl := time.After(5 * time.Second)
	for {
		select {
		case f := <-s2.Events():
			if f.Kind == spi.FactSurfaceChunk && string(f.SurfacePayload) == "ok:after-reattach" {
				sawOut = true
			}
			if f.Kind == spi.FactTurnClosed {
				if !sawOut {
					t.Fatal("Reattach 后未收到预期输出 ok:after-reattach")
				}
				goto terminate
			}
		case <-dl:
			t.Fatal("Reattach 后等待 TurnClosed 超时")
		}
	}

terminate:
	clRes, clErr := drv2.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-r-term"}, spi.CloseTerminateOwned)
	if clErr != nil || clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Reattach 后 TerminateOwned 失败: res=%+v err=%v", clRes, clErr)
	}

	// 负例：不可达 socket 必须真实报错。
	drv3 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	deadHandle := h
	deadHandle.HolderUDS = filepath.Join(t.TempDir(), "missing-holder.sock")
	if err := drv3.Reattach(ctx, deadHandle, lastOff); err == nil {
		t.Fatal("不可达 holder.sock 的 Reattach 必须报错")
	}
}
