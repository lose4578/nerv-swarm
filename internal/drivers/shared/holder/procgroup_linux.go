//go:build linux

package holder

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

type procStatInfo struct {
	pid   int
	ppid  int
	pgid  int
	state byte
}

type procRootKey struct {
	childPID  int
	childPGID int
}

var (
	snapshotLinuxProcsFn = snapshotLinuxProcs

	linuxTrackedMu    sync.Mutex
	linuxTrackedTrees = make(map[procRootKey]map[int]struct{})
)

func loadTrackedLinux(childPID, childPGID int, extra []int) map[int]struct{} {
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
	linuxTrackedMu.Lock()
	if prev, ok := linuxTrackedTrees[key]; ok {
		for pid := range prev {
			if pid > 0 && pid != selfPID {
				out[pid] = struct{}{}
			}
		}
	}
	linuxTrackedMu.Unlock()
	return out
}

func saveTrackedLinux(childPID, childPGID int, tracked map[int]struct{}) {
	key := procRootKey{childPID: childPID, childPGID: childPGID}
	cp := make(map[int]struct{}, len(tracked))
	for pid := range tracked {
		cp[pid] = struct{}{}
	}
	linuxTrackedMu.Lock()
	linuxTrackedTrees[key] = cp
	linuxTrackedMu.Unlock()
}

// ClearTrackedProcessTree 在受管进程彻底退出或 holder 关闭时清理该根进程的持久后代追踪集合。
func ClearTrackedProcessTree(childPID, childPGID int) {
	key := procRootKey{childPID: childPID, childPGID: childPGID}
	linuxTrackedMu.Lock()
	delete(linuxTrackedTrees, key)
	linuxTrackedMu.Unlock()
}

// InspectProcessTree 扫描 /proc，返回目标进程组及受管子进程后代树中的全部存活非僵尸进程 PID。
// 同时覆盖同 PGID 进程与经 setsid() 脱离 PGID 的直系后代（如 agy run_command 后台进程），消除观测盲区。
func InspectProcessTree(childPID, childPGID int) (livePIDs []int32, observable bool, reason string) {
	return InspectProcessTreeWithTracked(childPID, childPGID, nil)
}

// InspectProcessTreeWithTracked 联合当前 /proc 快照与历史已确认后代集合观测存活进程（覆盖重挂至 PID 1 的后代）。
func InspectProcessTreeWithTracked(childPID, childPGID int, extraTracked []int) (livePIDs []int32, observable bool, reason string) {
	if childPID <= 0 && childPGID <= 0 {
		return nil, false, "受管子进程尚未启动或 PID 无效"
	}
	byPID, childrenOf, err := snapshotLinuxProcsFn()
	if err != nil {
		return nil, false, fmt.Sprintf("无法读取 /proc: %v", err)
	}
	tracked := loadTrackedLinux(childPID, childPGID, extraTracked)
	pids := collectRemainingLinux(childPID, childPGID, byPID, childrenOf, tracked)
	if len(pids) > 0 {
		saveTrackedLinux(childPID, childPGID, tracked)
	}
	return pids, true, ""
}

// SignalTree 向受管子进程组（-pgid）及所有后代逃逸子进程发送信号，等待 grace 后返回剩余存活 PID。
// 同步保持 S1-P1-07 强不变量：跨 SIGTERM -> SIGKILL 持久追踪已确认后代 PID（覆盖重挂至 PID 1），且首次/轮询观测失败绝不误报 AllExited=true。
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
	trackedPIDs := loadTrackedLinux(childPID, childPGID, extraTracked)

	byPID, childrenOf, initialSnapErr := snapshotLinuxProcsFn()
	var beforePIDs []int32
	if initialSnapErr == nil {
		beforePIDs = collectRemainingLinux(childPID, childPGID, byPID, childrenOf, trackedPIDs)
		saveTrackedLinux(childPID, childPGID, trackedPIDs)
	} else {
		for pid := range trackedPIDs {
			beforePIDs = append(beforePIDs, int32(pid))
		}
		slices.Sort(beforePIDs)
	}

	sendSignals := func(pids []int32, snap map[int]procStatInfo) {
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

	// 非终止信号（如 SIGSTOP）无需等待退出，但仍要求观测成功
	if sig == syscall.SIGSTOP {
		if initialSnapErr != nil {
			return beforePIDs, false, fmt.Errorf("首次观测进程树失败: %w", initialSnapErr)
		}
		curByPID, curChildren, curErr := snapshotLinuxProcsFn()
		if curErr != nil {
			return beforePIDs, false, fmt.Errorf("无法观测进程树状态: %w", curErr)
		}
		rem := collectRemainingLinux(childPID, childPGID, curByPID, curChildren, trackedPIDs)
		saveTrackedLinux(childPID, childPGID, trackedPIDs)
		return rem, len(rem) == 0, nil
	}

	lastKnownRem := beforePIDs
	var lastSnapErr error
	deadline := time.Now().Add(grace)
	for {
		curByPID, curChildren, curErr := snapshotLinuxProcsFn()
		if curErr != nil {
			lastSnapErr = curErr
		} else {
			lastSnapErr = nil
			rem := collectRemainingLinux(childPID, childPGID, curByPID, curChildren, trackedPIDs)
			lastKnownRem = rem
			saveTrackedLinux(childPID, childPGID, trackedPIDs)
			if len(rem) == 0 {
				if initialSnapErr != nil {
					return nil, false, fmt.Errorf("首次观测进程树失败，无法证实全部后代已退出: %w", initialSnapErr)
				}
				ClearTrackedProcessTree(childPID, childPGID)
				return nil, true, nil
			}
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
		time.Sleep(20 * time.Millisecond)
	}
}

func collectRemainingLinux(childPID, childPGID int, snap map[int]procStatInfo, children map[int][]int, trackedPIDs map[int]struct{}) []int32 {
	treePIDs := collectLinuxProcessTree(childPID, childPGID, snap, children)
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

func snapshotLinuxProcs() (map[int]procStatInfo, map[int][]int, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, nil, err
	}
	selfPID := os.Getpid()
	byPID := make(map[int]procStatInfo, 256)
	childrenOf := make(map[int][]int, 64)

	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		info, ok := readProcStat(pid)
		if !ok || info.state == 'Z' || info.state == 'X' {
			continue
		}
		byPID[pid] = info
		childrenOf[info.ppid] = append(childrenOf[info.ppid], pid)
	}
	return byPID, childrenOf, nil
}

func collectLinuxProcessTree(childPID, childPGID int, byPID map[int]procStatInfo, childrenOf map[int][]int) []int32 {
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

func readProcStat(pid int) (procStatInfo, bool) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return procStatInfo{}, false
	}
	s := string(raw)
	rp := strings.LastIndexByte(s, ')')
	if rp < 0 || rp+2 >= len(s) {
		return procStatInfo{}, false
	}
	fields := strings.Fields(s[rp+2:])
	if len(fields) < 3 {
		return procStatInfo{}, false
	}
	state := fields[0][0]
	ppid, err1 := strconv.Atoi(fields[1])
	pgid, err2 := strconv.Atoi(fields[2])
	if err1 != nil || err2 != nil {
		return procStatInfo{}, false
	}
	return procStatInfo{
		pid:   pid,
		ppid:  ppid,
		pgid:  pgid,
		state: state,
	}, true
}
