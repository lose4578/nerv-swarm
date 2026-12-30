//go:build !unix

package launcher

import (
	"context"
	"os"
	"os/exec"
	"time"
)

func setProcessGroup(_ *exec.Cmd) {}

func interruptProcessGroup(ctx context.Context, pid int, done <-chan struct{}, grace time.Duration) {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return
	}
	_ = proc.Signal(os.Interrupt)
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		_ = proc.Kill()
	case <-ctx.Done():
		go func() {
			f := time.NewTimer(grace)
			defer f.Stop()
			select {
			case <-done:
			case <-f.C:
				_ = proc.Kill()
			}
		}()
	}
}

func terminateProcessGroup(ctx context.Context, pid int, done <-chan struct{}, _ time.Duration) {
	if proc, err := os.FindProcess(pid); err == nil {
		_ = proc.Kill()
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}
