//go:build !linux && !darwin

package main

import "os"

func enableRawTTY(_ *os.File) (func(), bool) {
	return func() {}, false
}

func hasPendingTTYBytes(_ *os.File, _ int) bool {
	return false
}
