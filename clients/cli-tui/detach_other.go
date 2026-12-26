//go:build !unix

package clitui

import "syscall"

func detachSysProcAttr() *syscall.SysProcAttr {
	return nil
}
