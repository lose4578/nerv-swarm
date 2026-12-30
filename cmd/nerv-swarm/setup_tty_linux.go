//go:build linux

package main

import "golang.org/x/sys/unix"

const (
	setupIoctlGetTermios = unix.TCGETS
	setupIoctlSetTermios = unix.TCSETS
)
