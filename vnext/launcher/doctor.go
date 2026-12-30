package launcher

import (
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// MinCodexAddressSpaceBytes 为 codex 内嵌 V8 Sandbox 所需的最低虚拟地址空间上限（1600 GiB）。
const MinCodexAddressSpaceBytes uint64 = 1600 << 30

var builtinHarnesses = []string{"antigravity", "claude", "codex", "dsh", "opencode", "pi"}

// KnownHarnesses 返回内置支持的 6 套 Harness 名称副本（按字典序）。
func KnownHarnesses() []string { return append([]string(nil), builtinHarnesses...) }

// SupportsNativeFork 诚实报告仅 claude 与 codex 支持原生会话分叉。
func SupportsNativeFork(harness string) bool {
	h := normalizeHarnessName(harness)
	return h == "claude" || h == "codex"
}

type addressSpaceLimit struct {
	supported, unlimited, maxUnlimited bool
	curBytes, maxBytes                 uint64
}

// AddressSpaceLimitStatus 表示当前进程 RLIMIT_AS 软硬限只读体检状态。
type AddressSpaceLimitStatus struct {
	Supported     bool   `json:"supported"`
	SoftUnlimited bool   `json:"soft_unlimited"`
	SoftBytes     uint64 `json:"soft_bytes"`
	HardUnlimited bool   `json:"hard_unlimited"`
	HardBytes     uint64 `json:"hard_bytes"`
	MinBytes      uint64 `json:"min_bytes"`
	Sufficient    bool   `json:"sufficient"`
	CanAutoRaise  bool   `json:"can_auto_raise"`
}

// BinaryCheck 描述单个 Harness 默认二进制的可用性与版本探测结果。
type BinaryCheck struct {
	Harness   string `json:"harness"`
	Binary    string `json:"binary"`
	Available bool   `json:"available"`
	Path      string `json:"path,omitempty"`
	Version   string `json:"version,omitempty"`
}

// QueryAddressSpaceLimitStatus 只读查询当前进程 RLIMIT_AS 软硬限与 codex 阈值对比状态。
func QueryAddressSpaceLimitStatus() (AddressSpaceLimitStatus, error) {
	lim, err := queryAddressSpaceLimit()
	if err != nil {
		return AddressSpaceLimitStatus{}, err
	}
	sufficient := !lim.supported || lim.unlimited || lim.curBytes >= MinCodexAddressSpaceBytes
	canAutoRaise := !sufficient && (lim.maxUnlimited || lim.maxBytes >= MinCodexAddressSpaceBytes)
	return AddressSpaceLimitStatus{
		Supported: lim.supported, SoftUnlimited: lim.unlimited, SoftBytes: lim.curBytes,
		HardUnlimited: lim.maxUnlimited, HardBytes: lim.maxBytes,
		MinBytes: MinCodexAddressSpaceBytes, Sufficient: sufficient, CanAutoRaise: canAutoRaise,
	}, nil
}

// CheckAddressSpaceLimit 校验当前进程 RLIMIT_AS；软限不足且硬限充足时自动拉高，否则返回中文诊断错误。
func CheckAddressSpaceLimit() error { return ensureAddressSpaceLimit() }

func validateAddressSpaceLimit(lim addressSpaceLimit) error {
	if !lim.supported || lim.unlimited || lim.curBytes >= MinCodexAddressSpaceBytes {
		return nil
	}
	maxDesc := ""
	if lim.maxUnlimited {
		maxDesc = "，硬限 unlimited"
	} else if lim.maxBytes > 0 {
		maxDesc = fmt.Sprintf("，硬限 %.1f GiB / %d KiB", float64(lim.maxBytes)/float64(uint64(1)<<30), lim.maxBytes/1024)
	}
	return fmt.Errorf("当前进程 RLIMIT_AS 过低（软限 %.1f GiB / %d KiB%s < 1600 GiB）：codex V8 Sandbox 需 RLIMIT_AS >= 1.5 TiB / unlimited，可用 `systemd-run --user --wait --pipe --collect --setenv=PATH=\"$PATH\" <命令>` 或在 `/etc/security/limits.conf` 解除 as 限制",
		float64(lim.curBytes)/float64(uint64(1)<<30), lim.curBytes/1024, maxDesc)
}

// ProbeDoctorBinaries 并发只读探测内置 6 套 Harness 默认二进制的可用性与版本。
func ProbeDoctorBinaries(ctx context.Context) []BinaryCheck {
	targets := [][2]string{
		{"claude", "claude"}, {"codex", "codex"}, {"antigravity", "agy"},
		{"opencode", "opencode"}, {"pi", "pi"}, {"dsh", "dsh"},
	}
	out := make([]BinaryCheck, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func(idx int, harnessName, binName string) {
			defer wg.Done()
			path, ver, installed := detectBinaryVersion(ctx, binName, nil, "--version")
			out[idx] = BinaryCheck{Harness: harnessName, Binary: binName, Available: installed}
			if installed {
				out[idx].Path, out[idx].Version = path, ver
			}
		}(i, t[0], t[1])
	}
	wg.Wait()
	return out
}

func defaultBinaryForHarness(harness string) string {
	if h := normalizeHarnessName(harness); h == "antigravity" {
		return "agy"
	} else {
		return h
	}
}

// detectBinaryVersion 只读探测二进制路径与版本号（有界读取，禁用 bufio.Scanner）。
func detectBinaryVersion(ctx context.Context, binary string, env []string, versionArgs ...string) (string, string, bool) {
	resolved, err := exec.LookPath(strings.TrimSpace(binary))
	if err != nil {
		return "", "not-installed", false
	}
	if len(versionArgs) == 0 {
		versionArgs = []string{"--version"}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	run := func(combine bool) string {
		cmd := exec.CommandContext(probeCtx, resolved, versionArgs...)
		cmd.Env = env
		buf := limitedBuffer{max: 64 * 1024}
		cmd.Stdout = &buf
		if combine {
			cmd.Stderr = &buf
		} else {
			cmd.Stderr = io.Discard
		}
		_ = cmd.Run()
		return buf.String()
	}
	out := run(false)
	if strings.TrimSpace(out) == "" {
		out = run(true)
	}
	for _, line := range strings.Split(out, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			return resolved, t, true
		}
	}
	return resolved, "unknown", true
}
