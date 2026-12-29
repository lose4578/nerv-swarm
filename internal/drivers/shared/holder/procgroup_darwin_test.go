//go:build darwin

package holder

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

// TestDarwinSignalTree_ReparentedGrandchildNeverReportsFalseAllExited 回归验证 Stage-1 S1-P1-07：
// 当父进程退出导致经 setsid 脱离 PGID 的孙进程重挂至 PID 1 时，SignalTree 必须持续追踪已确认的后代 PID，
// 绝不可因后代脱离原 ppid/pgid 树而误报 AllExited=true。
func TestDarwinSignalTree_ReparentedGrandchildNeverReportsFalseAllExited(t *testing.T) {
	orig := snapshotDarwinProcsFn
	t.Cleanup(func() { snapshotDarwinProcsFn = orig })

	var calls atomic.Int32
	snapshotDarwinProcsFn = func() (map[int]darwinProcInfo, map[int][]int, error) {
		n := calls.Add(1)
		if n == 1 {
			// 初始快照：子进程 999991（pgid=999991）与 setsid 孙进程 999992（ppid=999991, pgid=999992）
			byPID := map[int]darwinProcInfo{
				999991: {pid: 999991, ppid: 1, pgid: 999991, stat: "S"},
				999992: {pid: 999992, ppid: 999991, pgid: 999992, stat: "Ss"},
			}
			children := map[int][]int{
				1:      {999991},
				999991: {999992},
			}
			return byPID, children, nil
		}
		// 后续快照：父进程 999991 已退出，孙进程 999992 重挂至 PID 1 且仍存活
		byPID := map[int]darwinProcInfo{
			999992: {pid: 999992, ppid: 1, pgid: 999992, stat: "Ss"},
		}
		children := map[int][]int{
			1: {999992},
		}
		return byPID, children, nil
	}

	rem, allExited, err := SignalTree(999991, 999991, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 90*time.Millisecond)
	if err != nil {
		t.Fatalf("重挂存活场景不应返错: %v", err)
	}
	if allExited {
		t.Fatalf("重挂至 PID 1 的存活孙进程 999992 存在时，严禁误报 AllExited=true (rem=%v)", rem)
	}
	if !slices.Contains(rem, int32(999992)) {
		t.Fatalf("剩余存活列表必须包含重挂孙进程 999992，实际: %v", rem)
	}
}

// TestDarwinSignalTree_ObservationFailureNeverReportsAllExited 回归验证 Stage-1 S1-P1-07：
// 当 /bin/ps 观测失败时，InspectProcessTree 必须返回 observable=false，
// 且 SignalTree 严禁误报 AllExited=true，必须返回 AllExited=false 及明确错误。
func TestDarwinSignalTree_ObservationFailureNeverReportsAllExited(t *testing.T) {
	origPS := psBinaryPath
	origFn := snapshotDarwinProcsFn
	t.Cleanup(func() {
		psBinaryPath = origPS
		snapshotDarwinProcsFn = origFn
	})

	// 1. 真实 ps 路径不可执行场景
	psBinaryPath = "/nonexistent/nerv-missing-ps-binary"
	snapshotDarwinProcsFn = snapshotDarwinProcs
	if pids, obs, reason := InspectProcessTree(999991, 999991); obs || len(pids) != 0 || reason == "" {
		t.Fatalf("ps 失败时 InspectProcessTree 必须返回 observable=false 且附原因: pids=%v obs=%v reason=%q", pids, obs, reason)
	}
	_, allExited, err := SignalTree(999991, 999991, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if allExited || err == nil {
		t.Fatalf("ps 观测失败时严禁误报 AllExited=true: allExited=%v err=%v", allExited, err)
	}

	// 2. 初始观测成功、后续轮询阶段 ps 故障场景
	var calls atomic.Int32
	snapshotDarwinProcsFn = func() (map[int]darwinProcInfo, map[int][]int, error) {
		if calls.Add(1) == 1 {
			return map[int]darwinProcInfo{
				999993: {pid: 999993, ppid: 1, pgid: 999993, stat: "S"},
			}, map[int][]int{1: {999993}}, nil
		}
		return nil, nil, errors.New("simulated ps failure")
	}
	rem, allExited, err := SignalTree(999993, 999993, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if allExited || err == nil {
		t.Fatalf("轮询观测失败时严禁误报 AllExited=true: rem=%v allExited=%v err=%v", rem, allExited, err)
	}
	if !slices.Contains(rem, int32(999993)) {
		t.Fatalf("观测失败时应保留最近已知未确认退出的 PID 999993，实际: %v", rem)
	}
}

// TestDarwinSignalTree_TwoPhaseTermThenKillPreservesReparentedGrandchild 回归验证 Stage-2 S1-P1-07：
// 模拟 TerminateOwned 两阶段 SIGTERM -> SIGKILL：TERM 期间父进程退出导致 setsid 孙进程重挂至 PID 1，
// 随后第二阶段 SIGKILL 期间孙进程依然存活时，严禁丢失追踪并误报 rem=[] allExited=true err=nil。
func TestDarwinSignalTree_TwoPhaseTermThenKillPreservesReparentedGrandchild(t *testing.T) {
	orig := snapshotDarwinProcsFn
	t.Cleanup(func() {
		snapshotDarwinProcsFn = orig
		ClearTrackedProcessTree(888881, 888881)
	})

	var phase atomic.Int32 // 0=初始双进程, 1=TERM后孙重挂存活, 2=彻底退出
	snapshotDarwinProcsFn = func() (map[int]darwinProcInfo, map[int][]int, error) {
		switch phase.Load() {
		case 0:
			phase.Store(1)
			return map[int]darwinProcInfo{
				888881: {pid: 888881, ppid: 1, pgid: 888881, stat: "S"},
				888882: {pid: 888882, ppid: 888881, pgid: 888882, stat: "Ss"},
			}, map[int][]int{1: {888881}, 888881: {888882}}, nil
		case 1:
			return map[int]darwinProcInfo{
				888882: {pid: 888882, ppid: 1, pgid: 888882, stat: "Ss"},
			}, map[int][]int{1: {888882}}, nil
		default:
			return map[int]darwinProcInfo{}, map[int][]int{}, nil
		}
	}

	// 阶段 1：SIGTERM -> 父退出、孙重挂 PID 1 仍存活
	rem1, ok1, err1 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if err1 != nil || ok1 || !slices.Contains(rem1, int32(888882)) {
		t.Fatalf("TERM 阶段应报告孙进程 888882 仍存活: rem=%v ok=%v err=%v", rem1, ok1, err1)
	}

	// 阶段 2：SIGKILL -> 孙进程仍存活时绝不可误报 AllExited=true
	rem2, ok2, err2 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 60*time.Millisecond)
	if err2 != nil || ok2 || !slices.Contains(rem2, int32(888882)) {
		t.Fatalf("KILL 阶段孙进程 888882 仍存活，绝不可误报 AllExited=true: rem=%v ok=%v err=%v", rem2, ok2, err2)
	}

	// 阶段 3：孙进程真正退出后返回 AllExited=true 并清理缓存
	phase.Store(2)
	rem3, ok3, err3 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 60*time.Millisecond)
	if err3 != nil || !ok3 || len(rem3) != 0 {
		t.Fatalf("孙进程彻底退出后应返回 AllExited=true: rem=%v ok=%v err=%v", rem3, ok3, err3)
	}
}

// TestDarwinSignalTree_InitialObservationFailureNeverReportsAllExited 回归验证 Stage-2 S1-P1-07：
// 首次观测失败但后续快照返回空表时，由于无法证实未漏掉逃逸后代，严禁返回 AllExited=true。
func TestDarwinSignalTree_InitialObservationFailureNeverReportsAllExited(t *testing.T) {
	orig := snapshotDarwinProcsFn
	t.Cleanup(func() {
		snapshotDarwinProcsFn = orig
		ClearTrackedProcessTree(888891, 888891)
	})

	var calls atomic.Int32
	snapshotDarwinProcsFn = func() (map[int]darwinProcInfo, map[int][]int, error) {
		if calls.Add(1) == 1 {
			return nil, nil, errors.New("initial ps failure")
		}
		return map[int]darwinProcInfo{}, map[int][]int{}, nil
	}

	rem, allExited, err := SignalTree(888891, 888891, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if allExited || err == nil {
		t.Fatalf("首次观测失败后即便后续快照为空也严禁误报 AllExited=true: rem=%v allExited=%v err=%v", rem, allExited, err)
	}
}
