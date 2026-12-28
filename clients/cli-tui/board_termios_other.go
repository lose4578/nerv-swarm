//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd

package clitui

import "os"

func enterRawTerminal(_ int) (func(), error) {
	return func() {}, nil
}

func queryTerminalSize(_ int) (int, int) {
	return 100, 30
}

func notifyResizeSignal(_ chan<- os.Signal) {}
