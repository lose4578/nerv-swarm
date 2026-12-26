package sdk_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

const envWorkerHelper = "NERV_SDK_TEST_WORKER_HELPER"

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "sdk-worker" {
		if err := sdk.RunCLI(context.Background(), os.Args[2:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if len(os.Args) >= 2 && os.Args[1] == "holder" {
		if err := holder.RunCLI(context.Background(), os.Args[2:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if os.Getenv(envWorkerHelper) == "1" {
		if pidFile := os.Getenv("NERV_SDK_TEST_PID_FILE"); pidFile != "" {
			_ = os.WriteFile(pidFile, []byte(fmt.Sprintf("%d", os.Getpid())), 0o600)
		}
		if err := sdk.RunWorkerProcess(context.Background(), sdk.DefaultReferenceHandler()); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func testWorkerSpawnSpec(t *testing.T, id string) spi.SpawnSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制路径失败: %v", err)
	}
	return spi.SpawnSpec{
		InstanceID: id,
		RunEpoch:   1,
		Binary:     exe,
		Mode:       "sdk-stdio",
		ExtraEnv:   map[string]string{envWorkerHelper: "1"},
	}
}

func TestSDKDriver_ComplianceSuiteAndFakeEquivalence(t *testing.T) {
	// 1. 真实受管子进程 SDK 驱动（NativeSteer=true）通过黑盒合规套件
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := sdk.New(sdk.WithStateRootDir(t.TempDir()), sdk.WithNativeSteer(true))
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec:          spi.ProbeSpec{Binary: "nerv-sdk-worker", Mode: "sdk-stdio"},
			SpawnSpec:          testWorkerSpawnSpec(t, "sdk-comp-1"),
			SupportsSteer:      true,
			SupportsPermission: true,
		}
	})

	// 2. 与 FakeDriver 跑同一套合规断言，验证 Fake–Real 零偏差
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := sdk.New(sdk.WithStateRootDir(t.TempDir()), sdk.WithNativeSteer(false))
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec:          spi.ProbeSpec{Binary: "nerv-sdk-worker", Mode: "sdk-stdio"},
			SpawnSpec:          testWorkerSpawnSpec(t, "sdk-comp-nosteer"),
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		fd := fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:        "fake",
			Binary:            "nerv-sdk-worker",
			Mode:              "sdk-stdio",
			SupportsSteer:     false,
			SupportsPerm:      true,
			AutoCompleteTurns: true,
		})
		return fd, compliance.DriverComplianceConfig{
			ProbeSpec:          spi.ProbeSpec{Binary: "nerv-sdk-worker", Mode: "sdk-stdio"},
			SpawnSpec:          spi.SpawnSpec{InstanceID: "fake-comp-nosteer", RunEpoch: 1},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

func TestSDKDriver_PermissionCancelSteerAndQuiesceLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-1"),
		sdk.WithNativeSteer(true),
	)

	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn"}
	h, res, err := drv.Spawn(ctx, spawnKey, testWorkerSpawnSpec(t, "sdk-life-1"))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 场景 1：权限回调 -> 10 元组 RequestKey 校验 -> APPLIED -> TurnClosed(COMPLETED)
	turn1Key := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-t1"}
	t1Res, err := drv.SubmitTurn(ctx, h, turn1Key, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-1",
		Payload:    []byte("require_permission:req-alpha"),
	})
	if err != nil || t1Res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(permission) 失败: res=%+v err=%v", t1Res, err)
	}

	var pendingReq *spi.PendingNativeRequest
	for pendingReq == nil {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending {
				pendingReq = f.PendingRequest
			}
		case <-ctx.Done():
			t.Fatal("等待 FactNativeRequestPending 超时")
		}
	}

	// ListPending 必须包含该未决请求
	pendList, err := drv.ListPending(ctx, h)
	if err != nil || len(pendList) != 1 || pendList[0].RequestKey.GetNativeRequestId() != "req-alpha" {
		t.Fatalf("ListPending 异常: %+v err=%v", pendList, err)
	}

	// 正常 10 元组 RequestKey 回送 -> 收到原生 Worker permission_ack 后晋升真 L4 EFFECT_CONFIRMED
	replyKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-perm-ok"}
	pRes, err := drv.ForwardPermissionReply(ctx, replyKey, pendingReq.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || pRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForwardPermissionReply 失败: res=%+v err=%v", pRes, err)
	}
	if pRes.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("SDK Worker 返回 permission_ack 后应晋升 L4 EFFECT_CONFIRMED，实际: %v", pRes.GetReceipt().GetEvidenceLevel())
	}

	waitForTurnClosed := func(wantReason nervv1.TurnCloseReason) {
		t.Helper()
		for {
			select {
			case f := <-stream.Events():
				if f.Kind == spi.FactTurnClosed {
					if f.CloseReason != wantReason {
						t.Fatalf("TurnClosed 原因不符: got=%v want=%v", f.CloseReason, wantReason)
					}
					return
				}
			case <-ctx.Done():
				t.Fatalf("等待 TurnClosed(%v) 超时", wantReason)
			}
		}
	}
	waitForTurnClosed(nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	// 场景 2：挂权限卡期间显式 CancelTurn 必须非阻塞立即中止回合
	turn2Key := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-t2"}
	t2Res, err := drv.SubmitTurn(ctx, h, turn2Key, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-2",
		Payload:    []byte("require_permission:req-cancel-me"),
	})
	if err != nil || t2Res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn(t2) 失败: %+v %v", t2Res, err)
	}
	turn2ID := spi.TurnID(t2Res.GetReceipt().GetEffectEvidence().GetEffectRef())
	// 等权限挂起
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending && f.PendingRequest.RequestKey.GetNativeRequestId() == "req-cancel-me" {
				goto doCancel
			}
		case <-ctx.Done():
			t.Fatal("等待第二张权限卡超时")
		}
	}
doCancel:
	cancelKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-cancel-t2"}
	cRes, err := drv.CancelTurn(ctx, h, cancelKey, turn2ID)
	if err != nil || cRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("挂权限卡期间 CancelTurn 失败: %+v %v", cRes, err)
	}
	waitForTurnClosed(nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)

	// 场景 3：派发后台 sleep 300 后主回合关闭，Quiesce 必须观测到 BACKGROUND_ACTIVE，随后 Close(TerminateOwned) 清零
	turn3Key := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-t3"}
	_, err = drv.SubmitTurn(ctx, h, turn3Key, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-3",
		Payload:    []byte("spawn_bg_sleep"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(bg) 失败: %v", err)
	}
	waitForTurnClosed(nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED)

	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("后台 sleep 300 存活时 Quiesce 应为 BACKGROUND_ACTIVE，实际: %v err=%v", q, err)
	}

	closeKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close"}
	clRes, err := drv.Close(ctx, h, closeKey, spi.CloseTerminateOwned)
	if err != nil || clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Close(TerminateOwned) 失败: %+v %v", clRes, err)
	}
	if rem := clRes.GetReceipt().GetEffectEvidence().GetCloseReport().GetRemainingChildPids(); len(rem) != 0 {
		t.Fatalf("Close 后仍有残留子进程: %v", rem)
	}

	// 场景 4：Close 后无存活 Handle 仍可通过 Lookup 核对全部历史操作
	lookRes, err := drv.Lookup(ctx, replyKey)
	if err != nil || lookRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("无存活 Handle 时 Lookup 失败: %+v %v", lookRes, err)
	}
}

func TestSDKDriver_DetachedHolderSurvivesClientReconnectAndCleansUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制路径失败: %v", err)
	}

	// 通过 WithHolderBinary 真正派生独立 OS nerv-holder 进程（与当前进程隔离）
	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithHolderBinary(exe),
		sdk.WithOwnerNode("owner-alice", "node-detached"),
	)
	spec := testWorkerSpawnSpec(t, "sdk-detached-1")
	spec.UseHolder = true

	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-detached"}
	h, res, err := drv.Spawn(ctx, spawnKey, spec)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("独立 holder 模式 Spawn 失败: res=%+v err=%v", res, err)
	}
	if h.HolderUDS == "" {
		t.Fatal("Spawn 返回 Handle 缺少 HolderUDS")
	}

	// 1. CloseDetach 模拟 nervd 崩溃/重启断连：独立 holder 与受管 worker 子进程必须继续存活
	detachKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-detach"}
	dRes, err := drv.Close(ctx, h, detachKey, spi.CloseDetach)
	if err != nil || dRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CloseDetach 失败: res=%+v err=%v", dRes, err)
	}

	// 2. 重连独立 holder UDS：校验 holder 为独立 OS 进程、control_rev 递增且 conn_epoch 不变、子进程存活
	reClient, attachResp, err := holder.DialAndAttach(ctx, h.HolderUDS, &holderv1.AttachRequest{
		InstanceId:         h.InstanceID,
		ExpectedControlRev: h.ControlRev,
		LastEventOffset:    0,
		CallerId:           "restarted-nervd",
	})
	if err != nil {
		t.Fatalf("重启重连独立 holder 失败: %v", err)
	}
	if attachResp.GetGrantedControlRev() != h.ControlRev+1 {
		t.Fatalf("重附着 control_rev 应递增为 %d，实际: %d", h.ControlRev+1, attachResp.GetGrantedControlRev())
	}
	if attachResp.GetConnEpoch() != h.ConnEpoch {
		t.Fatalf("重附着绝不能递增 conn_epoch: want=%d got=%d", h.ConnEpoch, attachResp.GetConnEpoch())
	}

	selfCheck := reClient.SelfCheck()
	holderPID := int(selfCheck.GetHolderPid())
	childPID := int(selfCheck.GetChildPid())
	if holderPID <= 0 || holderPID == os.Getpid() {
		t.Fatalf("独立 holder PID 应为独立 OS 进程且不同于当前进程(%d)，实际: %d", os.Getpid(), holderPID)
	}
	if childPID <= 0 {
		t.Fatalf("受管子进程 PID 应大于 0，实际: %d", childPID)
	}

	qResp, err := reClient.QueryProcessGroup(ctx)
	if err != nil || !qResp.GetObservable() || len(qResp.GetLiveChildPids()) == 0 {
		t.Fatalf("重连后受管子进程应持续存活可观测: resp=%+v err=%v", qResp, err)
	}

	// 3. 终止受管进程组并断开连接：校验受管进程清零且独立 holder 进程自动收敛退出（零残留）
	sigResp, err := reClient.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 2000)
	if err != nil || !sigResp.GetAllExited() || len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("SignalProcessGroup(SIGTERM) 未清零子进程: resp=%+v err=%v", sigResp, err)
	}
	_ = reClient.Close()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(holderPID, 0)
		if err == syscall.ESRCH {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("受管子进程退出并断连后，独立 holder 进程 (pid=%d) 未在超时内自动退出", holderPID)
}

// TestSDKDriver_ProcExitedOffsetStrictlyGreaterThanTurnOpened 回归验证第 4 轮 R4-P1-01：
// 真实 Worker 在回合开启（TurnOpened@2）后异常退出时，FactProcExited 必须拥有严格大于此前全部事实的单调 Offset（绝不与 TurnOpened@2 碰撞）。
func TestSDKDriver_ProcExitedOffsetStrictlyGreaterThanTurnOpened(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pidFile := filepath.Join(t.TempDir(), "worker.pid")
	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-r4"),
	)

	spec := testWorkerSpawnSpec(t, "sdk-r4-offset-1")
	spec.ExtraEnv["NERV_SDK_TEST_PID_FILE"] = pidFile

	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-r4-offset"}
	h, res, err := drv.Spawn(ctx, spawnKey, spec)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-r4-offset"}, spi.CloseTerminateOwned)
	}()

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 开启一个长挂回合，使 TurnOpened 以 holder offset=2 发出（因为 ready 是 offset=1）
	turnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-turn-r4-offset"}
	tRes, err := drv.SubmitTurn(ctx, h, turnKey, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-r4-1",
		Payload:    []byte("wait_steer:hold-open"),
	})
	if err != nil || tRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: res=%+v err=%v", tRes, err)
	}

	var openOffset spi.EventOffset
	for openOffset == 0 {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactTurnOpened {
				openOffset = f.Offset
			}
		case <-ctx.Done():
			t.Fatal("等待 FactTurnOpened 超时")
		}
	}

	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("读取 Worker PID 文件失败: %v", err)
	}
	workerPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || workerPID <= 0 {
		t.Fatalf("解析 Worker PID 失败: %q (%v)", string(rawPID), err)
	}

	// 强杀真实 Worker 触发 FactProcExited
	if err := syscall.Kill(workerPID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL Worker (pid=%d) 失败: %v", workerPID, err)
	}

	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactProcExited {
				if f.Offset <= openOffset {
					t.Fatalf("FactProcExited.Offset(%d) 必须严格大于 TurnOpened.Offset(%d)，否则会被 Runtime 当作重复偏移跳过", f.Offset, openOffset)
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("等待 FactProcExited 超时")
		}
	}
}

// TestSDKDriver_CloseTerminateOwnedReturnsUnknownWhenControlPreempted 回归验证第 5 轮 P0-05 反例 B：
// 当 holder 的 control_rev 被新控制端正常抢占接管（1->2）后，旧连接执行 Close(CloseTerminateOwned) 及其同键重试
// 严禁吞错伪造 L4 EFFECT_CONFIRMED，必须诚实返回 OUTCOME_STATUS_UNKNOWN 且不谎报已清理。
func TestSDKDriver_CloseTerminateOwnedReturnsUnknownWhenControlPreempted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制路径失败: %v", err)
	}

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithHolderBinary(exe),
		sdk.WithOwnerNode("owner-alice", "node-r5-p005"),
	)
	spec := testWorkerSpawnSpec(t, "sdk-r5-preempt-1")
	spec.UseHolder = true

	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-r5-preempt"}
	h, res, err := drv.Spawn(ctx, spawnKey, spec)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	// 新控制端正常 Attach 抢占 control_rev（1 -> 2），使旧控制连接失效
	reClient, attachResp, err := holder.DialAndAttach(ctx, h.HolderUDS, &holderv1.AttachRequest{
		InstanceId:         h.InstanceID,
		ExpectedControlRev: h.ControlRev,
		LastEventOffset:    0,
		CallerId:           "new-controller",
	})
	if err != nil || attachResp.GetGrantedControlRev() != h.ControlRev+1 {
		t.Fatalf("抢占 Attach 失败: resp=%+v err=%v", attachResp, err)
	}
	defer func() {
		_, _ = reClient.SignalProcessGroup(context.Background(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1500)
		_ = reClient.Close()
	}()

	// 等待旧连接感知到被服务端踢下线
	time.Sleep(100 * time.Millisecond)

	// 旧控制端执行 CloseTerminateOwned 及同键重试：均须诚实返回 UNKNOWN（严禁伪造 ACCEPTED/L4）
	closeKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-r5-preempt"}
	for attempt := 1; attempt <= 2; attempt++ {
		clRes, clErr := drv.Close(ctx, h, closeKey, spi.CloseTerminateOwned)
		if clErr != nil {
			t.Fatalf("第 %d 次 Close 返回意外 Go 错误: %v", attempt, clErr)
		}
		if clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
			t.Fatalf("第 %d 次 Close 控制连接已失效，必须返回 UNKNOWN 绝不可伪造 ACCEPTED/L4，实际: %+v", attempt, clRes)
		}
		if clRes.GetReceipt() != nil {
			t.Fatalf("UNKNOWN 结果不应伪造 L4 Receipt: %+v", clRes)
		}
	}

	// 核验受管 Worker 与独立 holder 确实仍然存活（证明旧连接未静默越权杀进程，由新控制端清理）
	qResp, err := reClient.QueryProcessGroup(ctx)
	if err != nil || !qResp.GetObservable() || len(qResp.GetLiveChildPids()) == 0 {
		t.Fatalf("新控制端观测受管子进程应仍存活: resp=%+v err=%v", qResp, err)
	}
}

// TestSDKDriver_LosslessFactStreamNeverDropsProcExitedUnderBackpressure 回归验证第 5 轮 R4-P1-01：
// 订阅消费端长时间不排空且并发产生超过 320 条事实（远超旧 256 通道缓冲）后强杀 Worker，
// 消费端恢复读取仍必须 100% 无损收到包含 FactProcExited 在内的全部单调递增事实。
func TestSDKDriver_LosslessFactStreamNeverDropsProcExitedUnderBackpressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pidFile := filepath.Join(t.TempDir(), "worker-bp.pid")
	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-r5-bp"),
	)
	spec := testWorkerSpawnSpec(t, "sdk-r5-bp-1")
	spec.ExtraEnv["NERV_SDK_TEST_PID_FILE"] = pidFile

	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-r5-bp"}
	h, res, err := drv.Spawn(ctx, spawnKey, spec)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-r5-bp"}, spi.CloseTerminateOwned)
	}()

	// 模拟短暂受阻的生产事实泵订阅流：先不读取任何事件
	slowStream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents(slow) 失败: %v", err)
	}
	defer slowStream.Close()

	// 辅助观测流用于确认 150 个回合（300 条事实 > 256）已全部产出
	obsStream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents(obs) 失败: %v", err)
	}
	defer obsStream.Close()

	const totalTurns = 150
	for i := 1; i <= totalTurns; i++ {
		tKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: fmt.Sprintf("op-bp-t-%d", i)}
		tRes, err := drv.SubmitTurn(ctx, h, tKey, &nervv1.DeliveryFrame{
			DeliveryId: fmt.Sprintf("dlv-bp-%d", i),
			Payload:    []byte(fmt.Sprintf("quick-%d", i)),
		})
		if err != nil || tRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("SubmitTurn(%d) 失败: res=%+v err=%v", i, tRes, err)
		}
		for {
			select {
			case f := <-obsStream.Events():
				if f.Kind == spi.FactTurnClosed {
					goto nextTurn
				}
			case <-ctx.Done():
				t.Fatalf("等待第 %d 个回合闭环超时", i)
			}
		}
	nextTurn:
	}

	// 再发起一个挂起回合并强杀 Worker，确保 FactProcExited 紧随 >300 条积压事实之后产生
	holdKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-bp-hold"}
	if _, err := drv.SubmitTurn(ctx, h, holdKey, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-bp-hold",
		Payload:    []byte("wait_steer:hold"),
	}); err != nil {
		t.Fatalf("SubmitTurn(hold) 失败: %v", err)
	}
	for {
		select {
		case f := <-obsStream.Events():
			if f.Kind == spi.FactTurnOpened {
				goto killWorker
			}
		case <-ctx.Done():
			t.Fatal("等待 hold 回合 TurnOpened 超时")
		}
	}
killWorker:
	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("读取 Worker PID 失败: %v", err)
	}
	workerPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || workerPID <= 0 {
		t.Fatalf("解析 Worker PID 失败: %q (%v)", string(rawPID), err)
	}
	if err := syscall.Kill(workerPID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL Worker 失败: %v", err)
	}

	// 等待 obsStream 确认 FactProcExited 已产生后，再开始排空一直未读的 slowStream
	for {
		select {
		case f := <-obsStream.Events():
			if f.Kind == spi.FactProcExited {
				goto drainSlow
			}
		case <-ctx.Done():
			t.Fatal("obsStream 等待 FactProcExited 超时")
		}
	}
drainSlow:
	var prevOffset spi.EventOffset
	closedCount := 0
	for {
		select {
		case f := <-slowStream.Events():
			if f.Offset <= prevOffset {
				t.Fatalf("slowStream 偏移未严格单调递增: prev=%d cur=%d", prevOffset, f.Offset)
			}
			prevOffset = f.Offset
			if f.Kind == spi.FactTurnClosed {
				closedCount++
			}
			if f.Kind == spi.FactProcExited {
				if closedCount != totalTurns {
					t.Fatalf("受阻订阅流存在事实丢失: want %d TurnClosed, got %d", totalTurns, closedCount)
				}
				return
			}
		case <-ctx.Done():
			t.Fatalf("slowStream 在排空 %d 个 TurnClosed 后仍未收到 FactProcExited（疑似被丢弃）", closedCount)
		}
	}
}

// TestSDKDriver_ForwardPermissionReplyRejectsOldOpKeyOnNewGeneration 回归验证第 5 轮 NEW-P1-04：
// 同 NativeRequestId 但不同 request_generation / RequestDigest 的第二张权限卡使用旧 OpKey 回送时，
// 必须返回 IDEMPOTENCY_CONFLICT（严禁复用上一张卡的旧 L4 缓存），且第二张卡仍在 pending 集合中。
func TestSDKDriver_ForwardPermissionReplyRejectsOldOpKeyOnNewGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-r5-perm"),
	)
	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-r5-perm"}
	h, res, err := drv.Spawn(ctx, spawnKey, testWorkerSpawnSpec(t, "sdk-r5-perm-1"))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-r5-perm"}, spi.CloseTerminateOwned)
	}()

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	waitPending := func() *spi.PendingNativeRequest {
		for {
			select {
			case f := <-stream.Events():
				if f.Kind == spi.FactNativeRequestPending {
					return f.PendingRequest
				}
			case <-ctx.Done():
				t.Fatal("等待 FactNativeRequestPending 超时")
			}
		}
	}
	waitClosed := func() {
		for {
			select {
			case f := <-stream.Events():
				if f.Kind == spi.FactTurnClosed {
					return
				}
			case <-ctx.Done():
				t.Fatal("等待 FactTurnClosed 超时")
			}
		}
	}

	// 第 1 次权限请求（generation=1）
	if _, err := drv.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-perm-t1"}, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-perm-1",
		Payload:    []byte("require_permission:shared-native-id"),
	}); err != nil {
		t.Fatalf("SubmitTurn(1) 失败: %v", err)
	}
	req1 := waitPending()
	if req1.RequestKey.GetRequestGeneration() != 1 {
		t.Fatalf("首次请求 generation 应为 1，实际: %d", req1.RequestKey.GetRequestGeneration())
	}

	reusedOpKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-perm-reply-1"}
	r1, err := drv.ForwardPermissionReply(ctx, reusedOpKey, req1.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || r1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		r1.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("首次权限回复应获 L4 EFFECT_CONFIRMED: res=%+v err=%v", r1, err)
	}
	waitClosed()

	// 第 2 次权限请求（同 NativeRequestId，但 generation=2 且 RequestDigest 因 turn_id 变化而不同）
	if _, err := drv.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-perm-t2"}, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-perm-2",
		Payload:    []byte("require_permission:shared-native-id"),
	}); err != nil {
		t.Fatalf("SubmitTurn(2) 失败: %v", err)
	}
	req2 := waitPending()
	if req2.RequestKey.GetRequestGeneration() != 2 {
		t.Fatalf("第二次请求 generation 应为 2，实际: %d", req2.RequestKey.GetRequestGeneration())
	}

	// 复用旧 OpKey 回送第 2 张卡：必须返回 IDEMPOTENCY_CONFLICT，绝不可返回第 1 张卡的旧 L4！
	rConflict, err := drv.ForwardPermissionReply(ctx, reusedOpKey, req2.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil {
		t.Fatalf("冲突回送不应返 Go 错误: %v", err)
	}
	if rConflict.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		rConflict.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("跨 generation 复用旧 OpKey 必须返回 REJECTED(IDEMPOTENCY_CONFLICT)，实际: %+v", rConflict)
	}

	// 第 2 张卡必须仍在 pending 集合中
	pendingList, err := drv.ListPending(ctx, h)
	if err != nil || len(pendingList) != 1 || pendingList[0].RequestKey.GetRequestGeneration() != 2 {
		t.Fatalf("冲突拒绝后第 2 张卡应仍处于 pending: list=%+v err=%v", pendingList, err)
	}

	// 使用新 OpKey 正常完成第 2 张卡回送并闭环
	freshOpKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-perm-reply-2"}
	r2, err := drv.ForwardPermissionReply(ctx, freshOpKey, req2.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || r2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		r2.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("使用新 OpKey 回复第 2 张卡应获 L4 EFFECT_CONFIRMED: res=%+v err=%v", r2, err)
	}
	waitClosed()
}

// TestSDKDriver_ForwardPermissionReplyAbortsZeroBytesOnCanceledContext 回归验证第 6 轮 P0-04 协同：
// 当传入已取消上下文调用 ForwardPermissionReply 时，必须在向 holder 写入首字节前中止返回错误，
// 零字节下发至真实 Worker，且原未决权限请求仍完整保留于 ListPending。
func TestSDKDriver_ForwardPermissionReplyAbortsZeroBytesOnCanceledContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-r6-cancel"),
	)
	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-r6-cancel"}
	h, res, err := drv.Spawn(ctx, spawnKey, testWorkerSpawnSpec(t, "sdk-r6-cancel-1"))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-r6-cancel"}, spi.CloseTerminateOwned)
	}()

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	if _, err := drv.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-r6-perm-t1"}, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-r6-cancel-1",
		Payload:    []byte("require_permission:req-r6-zero-bytes"),
	}); err != nil {
		t.Fatalf("SubmitTurn 失败: %v", err)
	}

	var pendingReq *spi.PendingNativeRequest
	for pendingReq == nil {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending {
				pendingReq = f.PendingRequest
			}
		case <-ctx.Done():
			t.Fatal("等待 FactNativeRequestPending 超时")
		}
	}

	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()

	cancelKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-r6-canceled-reply"}
	rCancel, cancelErr := drv.ForwardPermissionReply(canceledCtx, cancelKey, pendingReq.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if !errors.Is(cancelErr, context.Canceled) || rCancel != nil {
		t.Fatalf("已取消上下文必须中止写入并返回 context.Canceled，实际: res=%+v err=%v", rCancel, cancelErr)
	}

	// 确认零字节下发至 Worker：短暂等待后回合仍未关闭，且请求仍在 ListPending 中
	select {
	case f := <-stream.Events():
		if f.Kind == spi.FactTurnClosed {
			t.Fatalf("已取消上下文竟导致 Worker 收到权限回复并关闭回合: %+v", f)
		}
	case <-time.After(150 * time.Millisecond):
	}

	pendingList, err := drv.ListPending(ctx, h)
	if err != nil || len(pendingList) != 1 || pendingList[0].RequestKey.GetNativeRequestId() != "req-r6-zero-bytes" {
		t.Fatalf("取消中止后原未决请求应完整保留于 ListPending: list=%+v err=%v", pendingList, err)
	}

	// 使用正常上下文仍可完整闭环
	okRes, err := drv.ForwardPermissionReply(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-r6-valid-reply"}, pendingReq.RequestKey, spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || okRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		okRes.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("后续正常回复应获 L4 EFFECT_CONFIRMED: res=%+v err=%v", okRes, err)
	}
}

// TestSDKDriver_SurfaceChunksAndFreeTextAnswerQuestion 验证 B-06 L2 FactSurfaceChunk 与 G-26 AnswerText 自由文本回送。
func TestSDKDriver_SurfaceChunksAndFreeTextAnswerQuestion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithOwnerNode("owner-alice", "node-surface"),
	)
	h, res, err := drv.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-surf"}, testWorkerSpawnSpec(t, "sdk-surf-1"))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-surf"}, spi.CloseTerminateOwned)
	}()

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 1. 验证显式 L2 tool_diff 与 token_delta FactSurfaceChunk 透传
	if _, err := drv.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-surf-1"}, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-surf-1",
		Payload:    []byte("emit_surface:tool_diff:--- a/foo\n+++ b/foo"),
	}); err != nil {
		t.Fatalf("SubmitTurn(emit_surface) 失败: %v", err)
	}

	sawToolDiff := false
	sawTokenDelta := false
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactSurfaceChunk {
				if f.SurfaceChunkKind == "tool_diff" && string(f.SurfacePayload) == "--- a/foo\n+++ b/foo" {
					sawToolDiff = true
				}
				if f.SurfaceChunkKind == "token_delta" && string(f.SurfacePayload) == "surface:tool_diff" {
					sawTokenDelta = true
				}
			}
			if f.Kind == spi.FactTurnClosed {
				goto checkSurf1
			}
		case <-ctx.Done():
			t.Fatal("等待 emit_surface 回合闭环超时")
		}
	}
checkSurf1:
	if !sawToolDiff || !sawTokenDelta {
		t.Fatalf("L2 FactSurfaceChunk 未完整收到: sawToolDiff=%v sawTokenDelta=%v", sawToolDiff, sawTokenDelta)
	}

	// 2. 验证 G-26 AnswerQuestion 自由文本 AnswerText 经 ForwardPermissionReply 透传至真实 Worker 并产出对应输出
	if _, err := drv.SubmitTurn(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-ask-1"}, &nervv1.DeliveryFrame{
		DeliveryId: "dlv-ask-1",
		Payload:    []byte("ask_question:q-free-1"),
	}); err != nil {
		t.Fatalf("SubmitTurn(ask_question) 失败: %v", err)
	}

	var pendingReq *spi.PendingNativeRequest
	for pendingReq == nil {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactNativeRequestPending {
				pendingReq = f.PendingRequest
			}
		case <-ctx.Done():
			t.Fatal("等待 ask_question 挂起请求超时")
		}
	}
	if pendingReq.Kind != nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		t.Fatalf("ask_question 必须分类为 BLOCKED_KIND_QUESTION，实际: %v", pendingReq.Kind)
	}

	const freeAnswer = "请改用 SQLite WAL 模式"
	ansRes, err := drv.ForwardPermissionReply(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-ans-1"}, pendingReq.RequestKey, spi.PermissionDecision{
		OptionID:   "allow_once",
		Scope:      nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		AnswerText: freeAnswer,
	})
	if err != nil || ansRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		ansRes.GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("自由文本 AnswerText 回送失败: res=%+v err=%v", ansRes, err)
	}

	sawAnswerChunk := false
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactSurfaceChunk && f.SurfaceChunkKind == "token_delta" && string(f.SurfacePayload) == "answer:"+freeAnswer {
				sawAnswerChunk = true
			}
			if f.Kind == spi.FactTurnClosed {
				if !sawAnswerChunk {
					t.Fatal("真实 Worker 未收到或未回显自由文本 AnswerText")
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("等待 ask_question 闭环超时")
		}
	}
}

// TestSDKDriver_DefaultWorkerFromHolderBinarySubcommand 验证 S2-P1-06：
// 仅配置 WithHolderBinary（省略 SpawnSpec.Binary）时自动调用 "<holderBinary> sdk-worker" 正常启动真实 Worker。
func TestSDKDriver_DefaultWorkerFromHolderBinarySubcommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制失败: %v", err)
	}
	drv := sdk.New(
		sdk.WithStateRootDir(t.TempDir()),
		sdk.WithHolderBinary(exe),
		sdk.WithOwnerNode("owner-alice", "node-default-sdk"),
	)
	h, res, err := drv.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-spawn-def-sdk"}, spi.SpawnSpec{
		InstanceID: "sdk-default-bin-1",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("省略 SpawnSpec.Binary 时默认走 <holderBinary> sdk-worker 应成功: res=%+v err=%v", res, err)
	}
	clRes, clErr := drv.Close(ctx, h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-close-def-sdk"}, spi.CloseTerminateOwned)
	if clErr != nil || clRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("关闭默认 SDK Worker 失败: res=%+v err=%v", clRes, clErr)
	}
}
