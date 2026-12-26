//go:build windows

package harness

import (
	"os"
	"os/exec"
	"syscall"
)

func configureProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

func killHardProcess(proc *os.Process) error {
	return proc.Kill()
}

func terminateProcessGroup(proc *os.Process) {
	_ = proc.Kill()
}

func forceKillProcessGroup(proc *os.Process) {
	_ = proc.Kill()
}
