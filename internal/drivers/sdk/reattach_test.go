package sdk_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/sdk"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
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

	// 负例：不可达 socket 必须返回 ErrHolderGoneAfterRestart。
	drv3 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	deadHandle := h
	deadHandle.HolderUDS = filepath.Join(t.TempDir(), "missing-holder.sock")
	if err := drv3.Reattach(ctx, deadHandle, lastOff); !errors.Is(err, spi.ErrHolderGoneAfterRestart) {
		t.Fatalf("不可达 holder.sock 的 Reattach 必须返回 ErrHolderGoneAfterRestart，实际: %v", err)
	}
}

func TestSDKDriver_ReattachMetaMissingTerminatesOwnedHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()

	drv1 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	h, res, err := drv1.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-mm-spawn"}, spi.SpawnSpec{
		InstanceID: "sdk-meta-miss-1",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	if _, err := drv1.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-mm-det"}, spi.CloseDetach); err != nil {
		t.Fatal(err)
	}

	probeCli, _, err := holder.ReattachLive(ctx, h.HolderUDS, h.InstanceID, h.ControlRev, 0, "test-probe")
	if err != nil {
		t.Fatalf("探测活 SDK holder PID 失败: %v", err)
	}
	childPID := int(probeCli.SelfCheck().GetChildPid())
	holderPID := int(probeCli.SelfCheck().GetHolderPid())
	_ = probeCli.Close()
	if childPID <= 0 || holderPID <= 0 {
		t.Fatalf("期望拿到有效子进程与 holder PID，实际 child=%d holder=%d", childPID, holderPID)
	}

	// 删除 reattach-meta：Reattach 必须主动终止受管进程树，且独立 holder 进程随之退出零孤儿。
	metaPath := filepath.Join(stateDir, "reattach-sdk-meta-miss-1-1.json")
	if err := os.Remove(metaPath); err != nil {
		t.Fatalf("删除 sdk reattach-meta 失败: %v", err)
	}

	drv2 := sdk.New(sdk.WithStateRootDir(stateDir), sdk.WithHolderBinary(exe), sdk.WithOwnerNode("owner-r", "node-r"))
	err = drv2.Reattach(ctx, h, 0)
	if !errors.Is(err, spi.ErrReattachMetaMissing) {
		t.Fatalf("缺少 reattach-meta 时应返回 ErrReattachMetaMissing，实际: %v", err)
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		liveChild, obsC, _ := holder.InspectProcessTree(childPID, childPID)
		liveHolder, obsH, _ := holder.InspectProcessTree(holderPID, holderPID)
		if obsC && obsH && len(liveChild) == 0 && len(liveHolder) == 0 {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("SDK 缺 reattach-meta 放弃接管后仍有孤儿进程存活: child=%d holder=%d", childPID, holderPID)
}
