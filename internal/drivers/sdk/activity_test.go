package sdk_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/sdk"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// TestSDKDriver_StructuredActivityAndInspectHolder 验证 SDK 驱动发射标准化结构化活动（emit_activity）
// 以及 spi.HolderInspector 返回真实非空 HolderVersion / ProcessGroupID / LiveChildPIDs / StateDir。
func TestSDKDriver_StructuredActivityAndInspectHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner_alice", "node-sdk"),
	)
	opKey := func(id string) *nervv1.OpKey {
		return &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "hub/swarm/sw-sdk", OpId: id}
	}

	h, res, err := drv.Spawn(ctx, opKey("spawn-act"), testWorkerSpawnSpec(t, "inst-sdk-act"))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn SDK 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-act"), spi.CloseTerminateOwned)
	}()

	// 1. 验证 InspectHolder 返回真实 holder 版本、进程组 PGID、活跃子进程与状态目录
	info, err := drv.InspectHolder(ctx, h)
	if err != nil {
		t.Fatalf("InspectHolder 失败: %v", err)
	}
	if info.HolderVersion == "" || info.ProcessGroupID <= 0 || len(info.LiveChildPIDs) == 0 || info.StateDir == "" {
		t.Fatalf("InspectHolder 返回空字段: %+v", info)
	}

	// 2. 验证 emit_activity 指令发射结构化 ActivityEvent
	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if _, err := drv.SubmitTurn(ctx, h, opKey("turn-act"), &nervv1.DeliveryFrame{
		DeliveryId: "del-act-1",
		Payload:    []byte("emit_activity:tool_call:run_checks:go test ./..."),
	}); err != nil {
		t.Fatalf("SubmitTurn 失败: %v", err)
	}

	var sawAct bool
	dl := time.After(5 * time.Second)
	for !sawAct {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactSurfaceChunk && f.Activity != nil &&
				f.Activity.Kind == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL &&
				f.Activity.Title == "run_checks" &&
				strings.Contains(f.Activity.Detail, "go test") {
				sawAct = true
			}
		case <-dl:
			t.Fatal("等待 SDK 结构化 Activity 事件超时")
		}
	}
}
