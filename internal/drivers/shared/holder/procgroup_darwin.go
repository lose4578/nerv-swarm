//go:build darwin

package holder

import (
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

type darwinProcInfo struct {
	pid  int
	ppid int
	pgid int
	stat string
}

type procRootKey struct {
	childPID  int
	childPGID int
}

// psBinaryPath 与 snapshotDarwinProcsFn 供单测注入 ps 观测失败或重挂场景。
var (
	psBinaryPath          = "/bin/ps"
	snapshotDarwinProcsFn = snapshotDarwinProcs

	darwinTrackedMu    sync.Mutex
	darwinTrackedTrees = make(map[procRootKey]map[int]struct{})
)

func loadTrackedDarwin(childPID, childPGID int, extra []int) map[int]struct{} {
	key := procRootKey{childPID: childPID, childPGID: childPGID}
	out := make(map[int]struct{})
	selfPID := os.Getpid()
	if childPID > 0 && childPID != selfPID {
		out[childPID] = struct{}{}
	}
	for _, pid := range extra {
		if pid > 0 && pid != selfPID {
			out[pid] = struct{}{}
		}
	}
	darwinTrackedMu.Lock()
	if prev, ok := darwinTrackedTrees[key]; ok {
		for pid := range prev {
			if pid > 0 && pid != selfPID {
				out[pid] = struct{}{}
			}
		}
	}
	darwinTrackedMu.Unlock()
	return out
}

func saveTrackedDarwin(childPID, childPGID int, tracked map[int]struct{}) {
	key := procRootKey{childPID: childPID, childPGID: childPGID}
	cp := make(map[int]struct{}, len(tracked))
	for pid := range tracked {
		cp[pid] = struct{}{}
	}
	darwinTrackedMu.Lock()
	darwinTrackedTrees[key] = cp
	darwinTrackedMu.Unlock()
}

// ClearTrackedProcessTree 在受管进程彻底退出或 holder 关闭时清理该根进程的持久后代追踪集合。
func ClearTrackedProcessTree(childPID, childPGID int) {
	key := procRootKey{childPID: childPID, childPGID: childPGID}
	darwinTrackedMu.Lock()
	delete(darwinTrackedTrees, key)
	darwinTrackedMu.Unlock()
}

// InspectProcessTree 在 macOS（无 /proc）上通过 /bin/ps 快照并 BFS 遍历目标进程组及后代进程树，
// 同时覆盖同 PGID 进程与经 setsid() 脱离 PGID 的直系后代进程，过滤僵尸进程（Z）。
func InspectProcessTree(childPID, childPGID int) (livePIDs []int32, observable bool, reason string) {
	return InspectProcessTreeWithTracked(childPID, childPGID, nil)
}

// InspectProcessTreeWithTracked 联合当前进程树快照与历史已确认后代集合观测存活进程（覆盖重挂至 PID 1 的后代）。
func InspectProcessTreeWithTracked(childPID, childPGID int, extraTracked []int) (livePIDs []int32, observable bool, reason string) {
	if childPID <= 0 && childPGID <= 0 {
		return nil, false, "受管子进程尚未启动或 PID 无效"
	}
	byPID, childrenOf, err := snapshotDarwinProcsFn()
	if err != nil {
		return nil, false, fmt.Sprintf("执行 %s 观测进程树失败: %v", psBinaryPath, err)
	}
	tracked := loadTrackedDarwin(childPID, childPGID, extraTracked)
	pids := collectRemainingDarwin(childPID, childPGID, byPID, childrenOf, tracked)
	if len(pids) > 0 {
		saveTrackedDarwin(childPID, childPGID, tracked)
	}
	return pids, true, ""
}

// SignalTree 向 macOS 受管子进程组（-pgid）及所有后代逃逸子进程发送信号，等待 grace 后返回剩余存活 PID。
// 强不变量（S1-P1-07）：
// 1. 跨 SIGTERM -> SIGKILL 完整终止周期持久保留已观测确认的全部后代 PID，重挂至 PID 1 后仍持续核验与清理；
// 2. 首次观测失败或轮询观测失败时，严禁误报 AllExited=true，必须返回 AllExited=false 及明确错误。
func SignalTree(childPID, childPGID int, sigKind holderv1.SignalKind, grace time.Duration) ([]int32, bool, error) {
	return SignalTreeWithTracked(childPID, childPGID, nil, sigKind, grace)
}

// SignalTreeWithTracked 携带调用方持久追踪的 PID 集合执行进程树信号清理与退出核验。
func SignalTreeWithTracked(childPID, childPGID int, extraTracked []int, sigKind holderv1.SignalKind, grace time.Duration) ([]int32, bool, error) {
	sig, err := mapSignalKind(sigKind)
	if err != nil {
		return nil, false, err
	}

	selfPID := os.Getpid()
	selfPGRP := syscall.Getpgrp()
	trackedPIDs := loadTrackedDarwin(childPID, childPGID, extraTracked)

	byPID, childrenOf, initialSnapErr := snapshotDarwinProcsFn()
	var beforePIDs []int32
	if initialSnapErr == nil {
		beforePIDs = collectRemainingDarwin(childPID, childPGID, byPID, childrenOf, trackedPIDs)
		saveTrackedDarwin(childPID, childPGID, trackedPIDs)
	} else {
		// 首次观测失败时仍对所有已知追踪 PID 尽最大努力发信号，但绝不允许本次调用报告 AllExited=true
		for pid := range trackedPIDs {
			beforePIDs = append(beforePIDs, int32(pid))
		}
		slices.Sort(beforePIDs)
	}

	sendSignals := func(pids []int32, snap map[int]darwinProcInfo) {
		pgids := make(map[int]struct{})
		if childPGID > 0 && childPGID != selfPGRP {
			pgids[childPGID] = struct{}{}
		}
		for _, pid := range pids {
			if info, ok := snap[int(pid)]; ok && info.pgid > 0 && info.pgid != selfPGRP {
				pgids[info.pgid] = struct{}{}
			}
		}
		for pgid := range pgids {
			_ = syscall.Kill(-pgid, sig)
		}
		for _, pid := range pids {
			if int(pid) > 0 && int(pid) != selfPID {
				_ = syscall.Kill(int(pid), sig)
			}
		}
		if len(pids) == 0 && childPID > 0 && childPID != selfPID {
			_ = syscall.Kill(childPID, sig)
		}
	}

	sendSignals(beforePIDs, byPID)

	// 非终止信号（如 SIGSTOP）无需等待退出，但仍要求真实观测成功
	if sig == syscall.SIGSTOP {
		if initialSnapErr != nil {
			return beforePIDs, false, fmt.Errorf("首次观测进程树失败: %w", initialSnapErr)
		}
		curByPID, curChildren, curErr := snapshotDarwinProcsFn()
		if curErr != nil {
			return beforePIDs, false, fmt.Errorf("无法观测进程树状态: %w", curErr)
		}
		rem := collectRemainingDarwin(childPID, childPGID, curByPID, curChildren, trackedPIDs)
		saveTrackedDarwin(childPID, childPGID, trackedPIDs)
		return rem, len(rem) == 0, nil
	}

	lastKnownRem := beforePIDs
	var lastSnapErr error
	deadline := time.Now().Add(grace)
	for {
		curByPID, curChildren, curErr := snapshotDarwinProcsFn()
		if curErr != nil {
			lastSnapErr = curErr
		} else {
			lastSnapErr = nil
			rem := collectRemainingDarwin(childPID, childPGID, curByPID, curChildren, trackedPIDs)
			lastKnownRem = rem
			saveTrackedDarwin(childPID, childPGID, trackedPIDs)
			if len(rem) == 0 {
				if initialSnapErr != nil {
					// 首次观测失败期间可能有未知 setsid 后代逃逸重挂，严禁谎报 AllExited=true
					return nil, false, fmt.Errorf("首次观测进程树失败，无法证实全部后代已退出: %w", initialSnapErr)
				}
				ClearTrackedProcessTree(childPID, childPGID)
				return nil, true, nil
			}
			// 对尚未退出或刚重挂的后代继续补发信号（防派生竞态）
			sendSignals(rem, curByPID)
		}
		if time.Now().After(deadline) {
			if lastSnapErr != nil {
				return lastKnownRem, false, fmt.Errorf("无法观测进程树退出状态（禁止误报 AllExited）: %w", lastSnapErr)
			}
			if initialSnapErr != nil {
				return lastKnownRem, false, fmt.Errorf("首次观测进程树失败且存在未确认退出进程: %w", initialSnapErr)
			}
			return lastKnownRem, false, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func collectRemainingDarwin(childPID, childPGID int, snap map[int]darwinProcInfo, children map[int][]int, trackedPIDs map[int]struct{}) []int32 {
	treePIDs := collectProcessTree(childPID, childPGID, snap, children)
	aliveSet := make(map[int]struct{}, len(treePIDs)+len(trackedPIDs))
	for _, pid := range treePIDs {
		trackedPIDs[int(pid)] = struct{}{}
		aliveSet[int(pid)] = struct{}{}
	}
	for pid := range trackedPIDs {
		if _, alive := snap[pid]; alive {
			aliveSet[pid] = struct{}{}
		}
	}
	rem := make([]int32, 0, len(aliveSet))
	for pid := range aliveSet {
		rem = append(rem, int32(pid))
	}
	slices.Sort(rem)
	return rem
}

func snapshotDarwinProcs() (map[int]darwinProcInfo, map[int][]int, error) {
	out, err := exec.Command(psBinaryPath, "-axo", "pid=,ppid=,pgid=,stat=").Output()
	if err != nil {
		return nil, nil, err
	}
	selfPID := os.Getpid()
	byPID := make(map[int]darwinProcInfo, 256)
	childrenOf := make(map[int][]int, 64)

	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		pgid, err3 := strconv.Atoi(fields[2])
		stat := fields[3]
		if err1 != nil || err2 != nil || err3 != nil || pid <= 0 || pid == selfPID {
			continue
		}
		// 跳过已终止待回收的僵尸进程
		if strings.HasPrefix(stat, "Z") {
			continue
		}
		byPID[pid] = darwinProcInfo{
			pid:  pid,
			ppid: ppid,
			pgid: pgid,
			stat: stat,
		}
		childrenOf[ppid] = append(childrenOf[ppid], pid)
	}
	return byPID, childrenOf, nil
}

func collectProcessTree(childPID, childPGID int, byPID map[int]darwinProcInfo, childrenOf map[int][]int) []int32 {
	found := make(map[int]struct{})
	if childPGID > 0 {
		for pid, info := range byPID {
			if info.pgid == childPGID {
				found[pid] = struct{}{}
			}
		}
	}
	queue := make([]int, 0, len(found)+1)
	if childPID > 0 {
		if _, alive := byPID[childPID]; alive {
			found[childPID] = struct{}{}
		}
		queue = append(queue, childPID)
	}
	for pid := range found {
		queue = append(queue, pid)
	}
	visited := make(map[int]bool, len(queue))
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		for _, ch := range childrenOf[cur] {
			if _, ok := found[ch]; !ok {
				found[ch] = struct{}{}
			}
			if !visited[ch] {
				queue = append(queue, ch)
			}
		}
	}

	pids := make([]int32, 0, len(found))
	for pid := range found {
		pids = append(pids, int32(pid))
	}
	slices.Sort(pids)
	return pids
}

func mapSignalKind(k holderv1.SignalKind) (syscall.Signal, error) {
	switch k {
	case holderv1.SignalKind_SIGNAL_KIND_SIGTERM:
		return syscall.SIGTERM, nil
	case holderv1.SignalKind_SIGNAL_KIND_SIGKILL:
		return syscall.SIGKILL, nil
	case holderv1.SignalKind_SIGNAL_KIND_SIGSTOP:
		return syscall.SIGSTOP, nil
	case holderv1.SignalKind_SIGNAL_KIND_SIGINT:
		return syscall.SIGINT, nil
	default:
		return 0, fmt.Errorf("未指定或不支持的信号类型: %v", k)
	}
}
