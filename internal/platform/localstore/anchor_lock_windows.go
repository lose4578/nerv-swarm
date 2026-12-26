//go:build windows

package localstore

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

type anchorFileIdentity struct {
	exists bool
	dev    uint64
	ino    uint64
}

func verifyAnchorPathSingleLink(path string) (anchorFileIdentity, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return anchorFileIdentity{}, nil
		}
		return anchorFileIdentity{}, err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return anchorFileIdentity{}, fmt.Errorf("%w: external anchor path %q must not be a symlink", ErrRecoveryRequired, path)
	}
	if !fi.Mode().IsRegular() {
		return anchorFileIdentity{}, fmt.Errorf("%w: external anchor path %q must be a regular file", ErrRecoveryRequired, path)
	}
	f, err := os.Open(path)
	if err != nil {
		return anchorFileIdentity{}, err
	}
	defer f.Close()
	var info syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info); err != nil {
		return anchorFileIdentity{}, err
	}
	if info.NumberOfLinks > 1 {
		return anchorFileIdentity{}, fmt.Errorf("%w: external anchor path %q has %d hard links (alias fork forbidden)", ErrRecoveryRequired, path, info.NumberOfLinks)
	}
	ino := (uint64(info.FileIndexHigh) << 32) | uint64(info.FileIndexLow)
	return anchorFileIdentity{exists: true, dev: uint64(info.VolumeSerialNumber), ino: ino}, nil
}

func verifyOpenFileMatchesPath(f *os.File, path string) error {
	fstat, err := f.Stat()
	if err != nil {
		return err
	}
	pstat, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if pstat.Mode()&os.ModeSymlink != 0 || !pstat.Mode().IsRegular() {
		return fmt.Errorf("%w: lock file %q must be a regular non-symlink file", ErrRecoveryRequired, path)
	}
	if !os.SameFile(fstat, pstat) {
		return fmt.Errorf("%w: lock file %q identity changed while locking", ErrRecoveryRequired, path)
	}
	var info syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(syscall.Handle(f.Fd()), &info); err == nil && info.NumberOfLinks > 1 {
		return fmt.Errorf("%w: lock file %q has %d hard links", ErrRecoveryRequired, path, info.NumberOfLinks)
	}
	return nil
}

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002
)

func lockAnchorFile(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, err := procLockFileEx.Call(
		f.Fd(),
		uintptr(lockfileExclusiveLock),
		0,
		uintptr(^uint32(0)),
		uintptr(^uint32(0)),
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return err
	}
	return nil
}

func unlockAnchorFile(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, err := procUnlockFileEx.Call(
		f.Fd(),
		0,
		uintptr(^uint32(0)),
		uintptr(^uint32(0)),
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return err
	}
	return nil
}

// tryLockAnchorOwnerFile 非阻塞获取跨进程独占活跃写者锁（Windows LockFileEx FAIL_IMMEDIATELY，P0-03/P0-05）。
func tryLockAnchorOwnerFile(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, err := procLockFileEx.Call(
		f.Fd(),
		uintptr(lockfileExclusiveLock|lockfileFailImmediately),
		0,
		uintptr(^uint32(0)),
		uintptr(^uint32(0)),
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return err
	}
	return nil
}

func unlockAnchorOwnerFile(f *os.File) error {
	return unlockAnchorFile(f)
}

// syncDir 在 Windows 上目录句柄不支持通用 FlushFileBuffers；文件本身已在 rename 前完成 fsync。
func syncDir(_ string) error {
	return nil
}
