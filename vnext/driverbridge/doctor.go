package driverbridge

import (
	"context"
	"sync"

	"github.com/lose4578/nerv-swarm/internal/drivers/codex"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
)

// AddressSpaceLimitStatus 表示当前进程 RLIMIT_AS 软硬限只读体检状态（零内部类型泄漏）。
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

// QueryAddressSpaceLimitStatus 只读查询当前进程 RLIMIT_AS 软硬限与 codex 启动阈值对比状态。
func QueryAddressSpaceLimitStatus() (AddressSpaceLimitStatus, error) {
	lim, err := codex.QueryAddressSpaceLimit()
	if err != nil {
		return AddressSpaceLimitStatus{}, err
	}
	sufficient := !lim.Supported || lim.Unlimited || lim.CurBytes >= codex.MinCodexAddressSpaceBytes
	canAutoRaise := !sufficient && (lim.MaxUnlimited || lim.MaxBytes >= codex.MinCodexAddressSpaceBytes)
	return AddressSpaceLimitStatus{
		Supported:     lim.Supported,
		SoftUnlimited: lim.Unlimited,
		SoftBytes:     lim.CurBytes,
		HardUnlimited: lim.MaxUnlimited,
		HardBytes:     lim.MaxBytes,
		MinBytes:      codex.MinCodexAddressSpaceBytes,
		Sufficient:    sufficient,
		CanAutoRaise:  canAutoRaise,
	}, nil
}

// ProbeDoctorBinaries 并发只读探测主流 Harness 默认二进制可用性与版本（绝不修改任何用户配置）。
func ProbeDoctorBinaries(ctx context.Context) []BinaryCheck {
	targets := []struct {
		harness string
		binary  string
	}{
		{harness: "claude", binary: "claude"},
		{harness: "codex", binary: "codex"},
		{harness: "antigravity", binary: "agy"},
		{harness: "opencode", binary: "opencode"},
		{harness: "pi", binary: "pi"},
		{harness: "dsh", binary: "dsh"},
	}
	out := make([]BinaryCheck, len(targets))
	var wg sync.WaitGroup
	for i, target := range targets {
		wg.Add(1)
		go func(idx int, harnessName, binName string) {
			defer wg.Done()
			path, ver, installed := shared.DetectBinaryVersion(ctx, binName, "--version")
			item := BinaryCheck{
				Harness:   harnessName,
				Binary:    binName,
				Available: installed,
			}
			if installed {
				item.Path = path
				item.Version = ver
			}
			out[idx] = item
		}(i, target.harness, target.binary)
	}
	wg.Wait()
	return out
}
