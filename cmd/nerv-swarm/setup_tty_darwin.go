//go:build darwin

package main

import "golang.org/x/sys/unix"

const (
	setupIoctlGetTermios = unix.TIOCGETA
	setupIoctlSetTermios = unix.TIOCSETA
)
