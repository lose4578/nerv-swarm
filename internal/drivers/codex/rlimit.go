package codex

import "fmt"

// MinCodexAddressSpaceBytes 为 codex-code-mode-host 内嵌 V8 Sandbox 所需的最低虚拟地址空间上限（1600 GiB，高于实测 1.385 TiB 虚拟地址保留峰值）。
const MinCodexAddressSpaceBytes uint64 = 1600 << 30

// AddressSpaceLimit 表示当前进程可继承的 RLIMIT_AS 软硬限状态。
type AddressSpaceLimit struct {
	Supported    bool   // 当前平台是否支持 RLIMIT_AS 查询
	Unlimited    bool   // Cur == RLIM_INFINITY
	CurBytes     uint64 // 当前软限字节数（仅在 Supported && !Unlimited 时有效）
	MaxUnlimited bool   // Max == RLIM_INFINITY
	MaxBytes     uint64 // 当前硬限字节数（仅在 Supported && !MaxUnlimited 时有效）
}

// AddressSpaceChecker 用于在拉起 codex 进程前校验虚拟地址空间上限（RLIMIT_AS）。
type AddressSpaceChecker func() error

// WithAddressSpaceChecker 注入自定义 RLIMIT_AS 预检函数（默认执行系统 CheckAddressSpaceLimit；传 nil 可在 mock 单测中跳过宿主限制）。
func WithAddressSpaceChecker(fn AddressSpaceChecker) Option {
	return func(d *Driver) {
		d.rlimitCheck = fn
	}
}

// QueryAddressSpaceLimit 只读查询当前进程 RLIMIT_AS 软硬限状态（不修改进程限制）。
func QueryAddressSpaceLimit() (AddressSpaceLimit, error) {
	return queryAddressSpaceLimit()
}

// CheckAddressSpaceLimit 读取当前进程 RLIMIT_AS；当软限低于阈值但硬限充足时自动尝试拉高软限，
// 仅当硬限也低于阈值或无法拉高时返回带修复建议的错误。
func CheckAddressSpaceLimit() error {
	return ensureAddressSpaceLimit()
}

func validateAddressSpaceLimit(lim AddressSpaceLimit) error {
	if !lim.Supported || lim.Unlimited || lim.CurBytes >= MinCodexAddressSpaceBytes {
		return nil
	}
	curGiB := float64(lim.CurBytes) / float64(uint64(1)<<30)
	curKiB := lim.CurBytes / 1024
	maxDesc := ""
	if lim.MaxUnlimited {
		maxDesc = "，硬限 unlimited"
	} else if lim.MaxBytes > 0 {
		maxDesc = fmt.Sprintf("，硬限 %.1f GiB / %d KiB", float64(lim.MaxBytes)/float64(uint64(1)<<30), lim.MaxBytes/1024)
	}
	return fmt.Errorf(
		"当前进程虚拟地址空间上限 RLIMIT_AS 过低（软限 %.1f GiB / %d KiB%s < 1600 GiB）："+
			"codex-code-mode-host 内嵌 V8 Sandbox 需 RLIMIT_AS >= 1.5 TiB / unlimited，"+
			"否则会在工具调用时触发 mmap ENOMEM/SIGSEGV 并静默表现为 h2 BrokenPipe；"+
			"可临时通过 `systemd-run --user --wait --pipe --collect --setenv=PATH=\"$PATH\" <命令>` 在干净用户单元中运行，"+
			"或执行 `ulimit -v` 检查并在 `/etc/security/limits.conf` 中移除 `as` 限制（或调至 >= 4194304000 KiB / unlimited）后重启服务",
		curGiB, curKiB, maxDesc,
	)
}
