//go:build linux

package holder

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

// TestLinuxSignalTree_ReparentedGrandchildNeverReportsFalseAllExited 验证 Linux 同步具备 S1-P1-07 强不变量：
// 父进程先退导致 setsid 孙进程重挂至 PID 1 时，SignalTree 必须持续核验已追踪后代 PID，绝不误报 AllExited=true。
func TestLinuxSignalTree_ReparentedGrandchildNeverReportsFalseAllExited(t *testing.T) {
	orig := snapshotLinuxProcsFn
	t.Cleanup(func() { snapshotLinuxProcsFn = orig })

	var calls atomic.Int32
	snapshotLinuxProcsFn = func() (map[int]procStatInfo, map[int][]int, error) {
		if calls.Add(1) == 1 {
			return map[int]procStatInfo{
				999991: {pid: 999991, ppid: 1, pgid: 999991, state: 'S'},
				999992: {pid: 999992, ppid: 999991, pgid: 999992, state: 'S'},
			}, map[int][]int{1: {999991}, 999991: {999992}}, nil
		}
		return map[int]procStatInfo{
			999992: {pid: 999992, ppid: 1, pgid: 999992, state: 'S'},
		}, map[int][]int{1: {999992}}, nil
	}

	rem, allExited, err := SignalTree(999991, 999991, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 90*time.Millisecond)
	if err != nil {
		t.Fatalf("重挂存活场景不应返错: %v", err)
	}
	if allExited || !slices.Contains(rem, int32(999992)) {
		t.Fatalf("重挂存活孙进程 999992 存在时严禁误报 AllExited=true: rem=%v allExited=%v", rem, allExited)
	}
}

// TestLinuxSignalTree_ObservationFailureNeverReportsAllExited 验证 /proc 观测失败时绝不误报 AllExited=true。
func TestLinuxSignalTree_ObservationFailureNeverReportsAllExited(t *testing.T) {
	orig := snapshotLinuxProcsFn
	t.Cleanup(func() { snapshotLinuxProcsFn = orig })

	var calls atomic.Int32
	snapshotLinuxProcsFn = func() (map[int]procStatInfo, map[int][]int, error) {
		if calls.Add(1) == 1 {
			return map[int]procStatInfo{
				999993: {pid: 999993, ppid: 1, pgid: 999993, state: 'S'},
			}, map[int][]int{1: {999993}}, nil
		}
		return nil, nil, errors.New("simulated /proc read error")
	}

	rem, allExited, err := SignalTree(999993, 999993, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if allExited || err == nil {
		t.Fatalf("/proc 观测失败时严禁误报 AllExited=true: rem=%v allExited=%v err=%v", rem, allExited, err)
	}
	if !slices.Contains(rem, int32(999993)) {
		t.Fatalf("观测失败时应保留最近已知未确认退出 PID 999993，实际: %v", rem)
	}
}

// TestLinuxSignalTree_TwoPhaseTermThenKillPreservesReparentedGrandchild 回归验证 Stage-2 S1-P1-07（Linux 双阶段）。
func TestLinuxSignalTree_TwoPhaseTermThenKillPreservesReparentedGrandchild(t *testing.T) {
	orig := snapshotLinuxProcsFn
	t.Cleanup(func() {
		snapshotLinuxProcsFn = orig
		ClearTrackedProcessTree(888881, 888881)
	})

	var phase atomic.Int32
	snapshotLinuxProcsFn = func() (map[int]procStatInfo, map[int][]int, error) {
		switch phase.Load() {
		case 0:
			phase.Store(1)
			return map[int]procStatInfo{
				888881: {pid: 888881, ppid: 1, pgid: 888881, state: 'S'},
				888882: {pid: 888882, ppid: 888881, pgid: 888882, state: 'S'},
			}, map[int][]int{1: {888881}, 888881: {888882}}, nil
		case 1:
			return map[int]procStatInfo{
				888882: {pid: 888882, ppid: 1, pgid: 888882, state: 'S'},
			}, map[int][]int{1: {888882}}, nil
		default:
			return map[int]procStatInfo{}, map[int][]int{}, nil
		}
	}

	rem1, ok1, err1 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if err1 != nil || ok1 || !slices.Contains(rem1, int32(888882)) {
		t.Fatalf("TERM 阶段应报告孙进程 888882 仍存活: rem=%v ok=%v err=%v", rem1, ok1, err1)
	}

	rem2, ok2, err2 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 60*time.Millisecond)
	if err2 != nil || ok2 || !slices.Contains(rem2, int32(888882)) {
		t.Fatalf("KILL 阶段孙进程 888882 仍存活，绝不可误报 AllExited=true: rem=%v ok=%v err=%v", rem2, ok2, err2)
	}

	phase.Store(2)
	rem3, ok3, err3 := SignalTree(888881, 888881, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 60*time.Millisecond)
	if err3 != nil || !ok3 || len(rem3) != 0 {
		t.Fatalf("孙进程彻底退出后应返回 AllExited=true: rem=%v ok=%v err=%v", rem3, ok3, err3)
	}
}

// TestLinuxSignalTree_InitialObservationFailureNeverReportsAllExited 回归验证首次 /proc 观测失败绝不误报 AllExited=true。
func TestLinuxSignalTree_InitialObservationFailureNeverReportsAllExited(t *testing.T) {
	orig := snapshotLinuxProcsFn
	t.Cleanup(func() {
		snapshotLinuxProcsFn = orig
		ClearTrackedProcessTree(888891, 888891)
	})

	var calls atomic.Int32
	snapshotLinuxProcsFn = func() (map[int]procStatInfo, map[int][]int, error) {
		if calls.Add(1) == 1 {
			return nil, nil, errors.New("initial /proc failure")
		}
		return map[int]procStatInfo{}, map[int][]int{}, nil
	}

	rem, allExited, err := SignalTree(888891, 888891, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 60*time.Millisecond)
	if allExited || err == nil {
		t.Fatalf("首次观测失败后即便后续快照为空也严禁误报 AllExited=true: rem=%v allExited=%v err=%v", rem, allExited, err)
	}
}
