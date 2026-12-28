//go:build unix

package clitui

import "syscall"

func queryAddressSpaceLimit() (AddressSpaceLimit, error) {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_AS, &rl); err != nil {
		return AddressSpaceLimit{}, err
	}
	rlimInf := int64(syscall.RLIM_INFINITY)
	return AddressSpaceLimit{
		Supported: true,
		Unlimited: rl.Cur == uint64(rlimInf),
		CurBytes:  rl.Cur,
	}, nil
}
