//go:build unix

package localstore

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

type anchorFileIdentity struct {
	exists bool
	dev    uint64
	ino    uint64
}

// verifyAnchorPathSingleLink 校验目标路径若存在则必须是普通文件（非符号链接）且硬链接数 Nlink == 1，返回稳定 (Dev, Ino)（根治 P0-03）。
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
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return anchorFileIdentity{}, fmt.Errorf("%w: cannot inspect link count for %q", ErrRecoveryRequired, path)
	}
	if st.Nlink > 1 {
		return anchorFileIdentity{}, fmt.Errorf("%w: external anchor path %q has %d hard links (alias fork forbidden)", ErrRecoveryRequired, path, st.Nlink)
	}
	return anchorFileIdentity{exists: true, dev: uint64(st.Dev), ino: uint64(st.Ino)}, nil
}

// verifyOpenFileMatchesPath 持锁后核验已打开锁文件与路径指向同一普通单链接文件，防止持锁前被替换或建硬链别名。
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
	if st, ok := pstat.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		return fmt.Errorf("%w: lock file %q has %d hard links", ErrRecoveryRequired, path, st.Nlink)
	}
	return nil
}

func lockAnchorFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
}

func unlockAnchorFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// tryLockAnchorOwnerFile 非阻塞获取跨进程独占活跃写者锁（确保同外锚全机单一活跃实例，P0-03/P0-05）。
func tryLockAnchorOwnerFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

func unlockAnchorOwnerFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	closeErr := d.Close()
	if err != nil {
		return err
	}
	return closeErr
}
