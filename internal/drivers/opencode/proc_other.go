//go:build !unix

package opencode

import "os/exec"

func configureServeProcAttr(_ *exec.Cmd) {}

func extractServeSignalName(_ *exec.ExitError) string { return "" }
