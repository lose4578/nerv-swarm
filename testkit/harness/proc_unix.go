//go:build unix

package harness

import (
	"os"
	"os/exec"
	"syscall"
)

func configureProcessGroup(cmd *exec.Cmd) {
	// 独立进程组，便于测试清理或模拟进程崩溃时彻底回收。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func killHardProcess(proc *os.Process) error {
	return proc.Signal(syscall.SIGKILL)
}

func terminateProcessGroup(proc *os.Process) {
	_ = syscall.Kill(-proc.Pid, syscall.SIGTERM)
}

func forceKillProcessGroup(proc *os.Process) {
	_ = syscall.Kill(-proc.Pid, syscall.SIGKILL)
}
