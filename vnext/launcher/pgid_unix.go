//go:build unix

package launcher

import (
	"context"
	"os/exec"
	"syscall"
	"time"
)

func setProcessGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }

// signalAndKillGroup 向进程组先发 firstSig，若 grace 内未退出则兜底发 SIGKILL。
func signalAndKillGroup(ctx context.Context, pid int, done <-chan struct{}, firstSig syscall.Signal, grace time.Duration) {
	if pid <= 0 {
		return
	}
	_ = syscall.Kill(-pid, firstSig)
	if grace <= 0 {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		select {
		case <-done:
		case <-ctx.Done():
		}
		return
	}
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-done:
		return
	case <-t.C:
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	case <-ctx.Done():
		go func() {
			fallback := time.NewTimer(grace)
			defer fallback.Stop()
			select {
			case <-done:
			case <-fallback.C:
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
		}()
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func interruptProcessGroup(ctx context.Context, pid int, done <-chan struct{}, grace time.Duration) {
	signalAndKillGroup(ctx, pid, done, syscall.SIGINT, grace)
}

func terminateProcessGroup(ctx context.Context, pid int, done <-chan struct{}, grace time.Duration) {
	signalAndKillGroup(ctx, pid, done, syscall.SIGTERM, grace)
}
