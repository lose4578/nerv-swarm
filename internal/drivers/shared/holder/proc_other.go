//go:build !unix

package holder

import "os/exec"

func configureChildProcAttr(_ *exec.Cmd) {}

func resolveChildPGID(childPID int) int {
	return childPID
}

func killProcessGroupHard(_ int) {}

func extractExitStatus(exitErr *exec.ExitError) (exitCode int32, signalName string) {
	return int32(exitErr.ExitCode()), ""
}
