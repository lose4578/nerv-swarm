//go:build unix

package holder

import (
	"os/exec"
	"syscall"
)

func configureChildProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func resolveChildPGID(childPID int) int {
	if pgid, err := syscall.Getpgid(childPID); err == nil && pgid > 0 {
		return pgid
	}
	return childPID
}

func killProcessGroupHard(childPGID int) {
	if childPGID > 0 {
		_ = syscall.Kill(-childPGID, syscall.SIGKILL)
	}
}

func extractExitStatus(exitErr *exec.ExitError) (exitCode int32, signalName string) {
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok {
		if ws.Signaled() {
			return -1, ws.Signal().String()
		}
		return int32(ws.ExitStatus()), ""
	}
	return int32(exitErr.ExitCode()), ""
}
