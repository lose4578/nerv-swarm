package codex

import "fmt"

// MinCodexAddressSpaceBytes 为 codex-code-mode-host 内嵌 V8 Sandbox 所需的最低虚拟地址空间上限（1600 GiB，高于实测 1.385 TiB 虚拟地址保留峰值）。
const MinCodexAddressSpaceBytes uint64 = 1600 << 30

// AddressSpaceLimit 表示当前进程可继承的 RLIMIT_AS 软限状态。
type AddressSpaceLimit struct {
	Supported bool   // 当前平台是否支持 RLIMIT_AS 查询
	Unlimited bool   // Cur == RLIM_INFINITY
	CurBytes  uint64 // 当前软限字节数（仅在 Supported && !Unlimited 时有效）
}

// AddressSpaceChecker 用于在拉起 codex 进程前校验虚拟地址空间上限（RLIMIT_AS）。
type AddressSpaceChecker func() error

// WithAddressSpaceChecker 注入自定义 RLIMIT_AS 预检函数（默认执行系统 CheckAddressSpaceLimit；传 nil 可在 mock 单测中跳过宿主限制）。
func WithAddressSpaceChecker(fn AddressSpaceChecker) Option {
	return func(d *Driver) {
		d.rlimitCheck = fn
	}
}

// CheckAddressSpaceLimit 读取当前进程 RLIMIT_AS 并校验是否满足 codex-code-mode-host 启动要求。
func CheckAddressSpaceLimit() error {
	lim, err := queryAddressSpaceLimit()
	if err != nil {
		return fmt.Errorf("读取进程 RLIMIT_AS 失败: %w", err)
	}
	return validateAddressSpaceLimit(lim)
}

func validateAddressSpaceLimit(lim AddressSpaceLimit) error {
	if !lim.Supported || lim.Unlimited || lim.CurBytes >= MinCodexAddressSpaceBytes {
		return nil
	}
	curGiB := float64(lim.CurBytes) / float64(uint64(1)<<30)
	curKiB := lim.CurBytes / 1024
	return fmt.Errorf(
		"当前进程虚拟地址空间上限 RLIMIT_AS 过低（%.1f GiB / %d KiB < 1600 GiB）："+
			"codex-code-mode-host 内嵌 V8 Sandbox 需 RLIMIT_AS >= 1.5 TiB / unlimited，"+
			"否则会在工具调用时触发 mmap ENOMEM/SIGSEGV 并静默表现为 h2 BrokenPipe；"+
			"请执行 `ulimit -v` 检查并在 `/etc/security/limits.conf` 中移除 `as` 限制（或调至 >= 4194304000 KiB / unlimited）后重启服务",
		curGiB, curKiB,
	)
}
