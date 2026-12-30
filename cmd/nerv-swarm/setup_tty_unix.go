//go:build linux || darwin

package main

import (
	"os"

	"golang.org/x/sys/unix"
)

// enableRawTTY 将终端输入切为逐键原始模式（保留 OPOST 换行处理），返回恢复函数。
func enableRawTTY(f *os.File) (func(), bool) {
	if f == nil {
		return func() {}, false
	}
	fd := int(f.Fd())
	orig, err := unix.IoctlGetTermios(fd, setupIoctlGetTermios)
	if err != nil {
		return func() {}, false
	}
	raw := *orig
	// 关闭行缓冲、回显、扩展输入与信号拦截（Ctrl+C 由上层读取 0x03 后优雅恢复终端）
	raw.Lflag &^= unix.ICANON | unix.ECHO | unix.IEXTEN | unix.ISIG
	raw.Iflag &^= unix.IXON | unix.ICRNL
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, setupIoctlSetTermios, &raw); err != nil {
		return func() {}, false
	}
	return func() {
		_ = unix.IoctlSetTermios(fd, setupIoctlSetTermios, orig)
	}, true
}

// hasPendingTTYBytes 在指定毫秒内探测 fd 是否紧跟后续转义字节（用于区分方向键与单独 Esc）。
func hasPendingTTYBytes(f *os.File, timeoutMs int) bool {
	if f == nil {
		return false
	}
	fds := []unix.PollFd{{
		Fd:     int32(f.Fd()),
		Events: unix.POLLIN,
	}}
	n, err := unix.Poll(fds, timeoutMs)
	return err == nil && n > 0 && (fds[0].Revents&unix.POLLIN) != 0
}
