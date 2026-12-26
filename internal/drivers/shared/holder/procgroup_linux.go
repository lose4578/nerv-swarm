//go:build linux

package holder

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
)

type procStatInfo struct {
	pid   int
	ppid  int
	pgid  int
	state byte
}

// InspectProcessTree 扫描 /proc，返回目标进程组及受管子进程后代树中的全部存活非僵尸进程 PID。
// 同时覆盖同 PGID 进程与经 setsid() 脱离 PGID 的直系后代（如 agy run_command 后台进程），消除观测盲区。
func InspectProcessTree(childPID, childPGID int) (livePIDs []int32, observable bool, reason string) {
	if childPID <= 0 && childPGID <= 0 {
		return nil, false, "受管子进程尚未启动或 PID 无效"
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, false, fmt.Sprintf("无法读取 /proc: %v", err)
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

	found := make(map[int]struct{})
	// 1. 命中同一进程组（PGID）的全部存活成员
	if childPGID > 0 {
		for pid, info := range byPID {
			if info.pgid == childPGID {
				found[pid] = struct{}{}
			}
		}
	}
	// 2. BFS 遍历受管子进程及其后代树（捕获 setsid 逃逸的后台命令/子代理）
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
	return pids, true, ""
}

// SignalTree 向受管子进程组（-pgid）及所有后代逃逸子进程发送信号，等待 grace 后返回剩余存活 PID。
func SignalTree(childPID, childPGID int, sigKind holderv1.SignalKind, grace time.Duration) ([]int32, bool, error) {
	sig, err := mapSignalKind(sigKind)
	if err != nil {
		return nil, false, err
	}

	// 先采集当前进程树快照，覆盖 setsid 逃逸的子进程组
	beforePIDs, _, _ := InspectProcessTree(childPID, childPGID)
	pgids := make(map[int]struct{})
	if childPGID > 0 {
		pgids[childPGID] = struct{}{}
	}
	for _, pid := range beforePIDs {
		if info, ok := readProcStat(int(pid)); ok && info.pgid > 0 && info.pgid != syscall.Getpgrp() {
			pgids[info.pgid] = struct{}{}
		}
	}

	for pgid := range pgids {
		_ = syscall.Kill(-pgid, sig)
	}
	for _, pid := range beforePIDs {
		_ = syscall.Kill(int(pid), sig)
	}

	// 非终止信号（如 SIGSTOP）无需等待退出
	if sig == syscall.SIGSTOP {
		rem, _, _ := InspectProcessTree(childPID, childPGID)
		return rem, len(rem) == 0, nil
	}

	deadline := time.Now().Add(grace)
	for {
		rem, _, _ := InspectProcessTree(childPID, childPGID)
		if len(rem) == 0 {
			return nil, true, nil
		}
		if time.Now().After(deadline) {
			return rem, false, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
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
	// comm 字段可能包含空格和括号，因此定位最后一个 ')'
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
