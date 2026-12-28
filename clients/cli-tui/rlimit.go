package clitui

import "fmt"

// MinCodexAddressSpaceBytes 与 codex 驱动保持同口径（1600 GiB），用于检测 RLIMIT_AS 是否足以支撑 V8 Sandbox（>= 1.5 TiB / unlimited）。
const MinCodexAddressSpaceBytes uint64 = 1600 << 30

// AddressSpaceLimit 表示当前进程 RLIMIT_AS 软限探测结果。
type AddressSpaceLimit struct {
	Supported bool
	Unlimited bool
	CurBytes  uint64
}

// evaluateAddressSpaceLimit 对 RLIMIT_AS 给出 doctor 诊断状态、详情与修复建议。
func evaluateAddressSpaceLimit(lim AddressSpaceLimit, err error) (status, detail, hint string) {
	if err != nil {
		return "warn", fmt.Sprintf("读取 RLIMIT_AS 失败: %v", err), "请运行 `ulimit -v` 手动核查虚拟地址空间上限"
	}
	if !lim.Supported {
		return "ok", "当前平台无 RLIMIT_AS 限制", ""
	}
	if lim.Unlimited {
		return "ok", "unlimited", ""
	}
	curGiB := float64(lim.CurBytes) / float64(uint64(1)<<30)
	curKiB := lim.CurBytes / 1024
	if lim.CurBytes < MinCodexAddressSpaceBytes {
		return "warn",
			fmt.Sprintf("当前 RLIMIT_AS 仅 %.1f GiB (%d KiB) < 1600 GiB，codex-code-mode-host 内嵌 V8 Sandbox 需 >= 1.5 TiB / unlimited（否则会触发 mmap ENOMEM/SIGSEGV 导致 h2 BrokenPipe）", curGiB, curKiB),
			"请执行 `ulimit -v` 核查，移除 `/etc/security/limits.conf` 中的 `as` 限制（或至少调至 >= 4194304000 KiB / unlimited）后重启服务"
	}
	return "ok", fmt.Sprintf("%.1f GiB (%d KiB)", curGiB, curKiB), ""
}
