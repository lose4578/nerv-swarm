//go:build unix

package codex

import (
	"fmt"
	"syscall"
)

func rlimInfinity() uint64 {
	inf := int64(syscall.RLIM_INFINITY)
	return uint64(inf)
}

func queryAddressSpaceLimit() (AddressSpaceLimit, error) {
	return queryAddressSpaceLimitWith(syscall.Getrlimit)
}

func queryAddressSpaceLimitWith(getFn func(int, *syscall.Rlimit) error) (AddressSpaceLimit, error) {
	var rl syscall.Rlimit
	if err := getFn(syscall.RLIMIT_AS, &rl); err != nil {
		return AddressSpaceLimit{}, err
	}
	inf := rlimInfinity()
	return AddressSpaceLimit{
		Supported:    true,
		Unlimited:    rl.Cur == inf,
		CurBytes:     rl.Cur,
		MaxUnlimited: rl.Max == inf,
		MaxBytes:     rl.Max,
	}, nil
}

func ensureAddressSpaceLimit() error {
	return ensureAddressSpaceLimitWith(syscall.Getrlimit, syscall.Setrlimit)
}

// ensureAddressSpaceLimitWith 在检测到软限低于阈值且硬限允许（RLIM_INFINITY 或 >= 阈值）时，
// 先自动尝试通过 Setrlimit 将软限提升至硬限（rl.Max），提升成功即放行；
// 仅当硬限也低于阈值或 Setrlimit 失败时返回清晰诊断错误。
func ensureAddressSpaceLimitWith(
	getFn func(int, *syscall.Rlimit) error,
	setFn func(int, *syscall.Rlimit) error,
) error {
	lim, err := queryAddressSpaceLimitWith(getFn)
	if err != nil {
		return fmt.Errorf("读取进程 RLIMIT_AS 失败: %w", err)
	}
	if !lim.Supported || lim.Unlimited || lim.CurBytes >= MinCodexAddressSpaceBytes {
		return nil
	}
	if lim.MaxUnlimited || lim.MaxBytes >= MinCodexAddressSpaceBytes {
		target := lim.MaxBytes
		if lim.MaxUnlimited {
			target = rlimInfinity()
		}
		next := syscall.Rlimit{Cur: target, Max: target}
		if setErr := setFn(syscall.RLIMIT_AS, &next); setErr != nil {
			return fmt.Errorf("自动拉高 RLIMIT_AS 软限失败 (%v): %w", setErr, validateAddressSpaceLimit(lim))
		}
		lim.Unlimited = lim.MaxUnlimited
		lim.CurBytes = target
		return validateAddressSpaceLimit(lim)
	}
	return validateAddressSpaceLimit(lim)
}
