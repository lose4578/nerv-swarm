//go:build unix

package launcher

import (
	"fmt"
	"syscall"
)

func rlimInfinity() uint64 {
	inf := int64(syscall.RLIM_INFINITY)
	return uint64(inf)
}

func queryAddressSpaceLimit() (addressSpaceLimit, error) {
	return queryAddressSpaceLimitWith(syscall.Getrlimit)
}

func queryAddressSpaceLimitWith(getFn func(int, *syscall.Rlimit) error) (addressSpaceLimit, error) {
	var rl syscall.Rlimit
	if err := getFn(syscall.RLIMIT_AS, &rl); err != nil {
		return addressSpaceLimit{}, err
	}
	inf := rlimInfinity()
	return addressSpaceLimit{true, rl.Cur == inf, rl.Max == inf, rl.Cur, rl.Max}, nil
}

func ensureAddressSpaceLimit() error {
	return ensureAddressSpaceLimitWith(syscall.Getrlimit, syscall.Setrlimit)
}

// ensureAddressSpaceLimitWith 在软限低于阈值但硬限允许时自动拉高软限至硬限，否则返回中文诊断错误。
func ensureAddressSpaceLimitWith(getFn, setFn func(int, *syscall.Rlimit) error) error {
	lim, err := queryAddressSpaceLimitWith(getFn)
	if err != nil {
		return fmt.Errorf("读取进程 RLIMIT_AS 失败: %w", err)
	}
	if !lim.supported || lim.unlimited || lim.curBytes >= MinCodexAddressSpaceBytes {
		return nil
	}
	if lim.maxUnlimited || lim.maxBytes >= MinCodexAddressSpaceBytes {
		target := lim.maxBytes
		if lim.maxUnlimited {
			target = rlimInfinity()
		}
		if setErr := setFn(syscall.RLIMIT_AS, &syscall.Rlimit{Cur: target, Max: target}); setErr != nil {
			return fmt.Errorf("自动拉高 RLIMIT_AS 软限失败 (%v): %w", setErr, validateAddressSpaceLimit(lim))
		}
		lim.unlimited, lim.curBytes = lim.maxUnlimited, target
	}
	return validateAddressSpaceLimit(lim)
}
