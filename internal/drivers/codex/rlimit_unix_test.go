//go:build unix

package codex

import (
	"errors"
	"strings"
	"syscall"
	"testing"
)

// TestCodex_RLimitAutoRaiseSoftLimit 验证 RLIMIT_AS 软限自动拉高与硬限不足诊断行为。
func TestCodex_RLimitAutoRaiseSoftLimit(t *testing.T) {
	inf := rlimInfinity()
	lowBytes := uint64(1050000000) * 1024 // ~1001.4 GiB < 1600 GiB

	t.Run("软限已达标时不调用 Setrlimit 直接放行", func(t *testing.T) {
		setCalled := false
		err := ensureAddressSpaceLimitWith(
			func(resource int, rl *syscall.Rlimit) error {
				if resource != syscall.RLIMIT_AS {
					t.Fatalf("期望查询 RLIMIT_AS，实际 resource=%d", resource)
				}
				rl.Cur = MinCodexAddressSpaceBytes
				rl.Max = inf
				return nil
			},
			func(_ int, _ *syscall.Rlimit) error {
				setCalled = true
				return nil
			},
		)
		if err != nil {
			t.Fatalf("软限达标应直接放行，实际错误: %v", err)
		}
		if setCalled {
			t.Fatal("软限已达标时不应调用 Setrlimit")
		}
	})

	t.Run("软限偏低且硬限为 RLIM_INFINITY 时自动抬升软限并放行", func(t *testing.T) {
		var gotResource int
		var gotRL syscall.Rlimit
		setCalls := 0
		err := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = lowBytes
				rl.Max = inf
				return nil
			},
			func(resource int, rl *syscall.Rlimit) error {
				setCalls++
				gotResource = resource
				gotRL = *rl
				return nil
			},
		)
		if err != nil {
			t.Fatalf("硬限为 RLIM_INFINITY 且 Setrlimit 成功时应放行，实际错误: %v", err)
		}
		if setCalls != 1 || gotResource != syscall.RLIMIT_AS || gotRL.Cur != inf || gotRL.Max != inf {
			t.Fatalf("Setrlimit 参数不符: calls=%d resource=%d rl=%+v", setCalls, gotResource, gotRL)
		}
	})

	t.Run("软限偏低且硬限为有限大值(>=Min)时自动抬升软限至硬限并放行", func(t *testing.T) {
		highHard := uint64(2048) << 30 // 2048 GiB
		var gotRL syscall.Rlimit
		setCalls := 0
		err := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = lowBytes
				rl.Max = highHard
				return nil
			},
			func(_ int, rl *syscall.Rlimit) error {
				setCalls++
				gotRL = *rl
				return nil
			},
		)
		if err != nil {
			t.Fatalf("硬限充足且 Setrlimit 成功时应放行，实际错误: %v", err)
		}
		if setCalls != 1 || gotRL.Cur != highHard || gotRL.Max != highHard {
			t.Fatalf("Setrlimit 应将软限提升至硬限 %d，实际 calls=%d rl=%+v", highHard, setCalls, gotRL)
		}
	})

	t.Run("软限偏低且硬限充足但 Setrlimit 失败时返回包含 systemd-run 建议的错误", func(t *testing.T) {
		err := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = lowBytes
				rl.Max = inf
				return nil
			},
			func(_ int, _ *syscall.Rlimit) error {
				return syscall.EPERM
			},
		)
		if err == nil {
			t.Fatal("Setrlimit 返回 EPERM 时必须报错")
		}
		msg := err.Error()
		for _, kw := range []string{
			"自动拉高 RLIMIT_AS 软限失败",
			"systemd-run --user --wait --pipe --collect --setenv=PATH=\"$PATH\"",
			"ulimit -v",
		} {
			if !strings.Contains(msg, kw) {
				t.Fatalf("错误信息缺少关键指引 %q: %s", kw, msg)
			}
		}
	})

	t.Run("软硬限均低于阈值时不尝试 Setrlimit 并返回 systemd-run 诊断建议", func(t *testing.T) {
		setCalled := false
		err := ensureAddressSpaceLimitWith(
			func(_ int, rl *syscall.Rlimit) error {
				rl.Cur = lowBytes
				rl.Max = lowBytes
				return nil
			},
			func(_ int, _ *syscall.Rlimit) error {
				setCalled = true
				return nil
			},
		)
		if err == nil {
			t.Fatal("硬限也低于阈值时必须返回错误")
		}
		if setCalled {
			t.Fatal("硬限低于阈值时不应无效调用 Setrlimit")
		}
		msg := err.Error()
		for _, kw := range []string{
			"RLIMIT_AS",
			"软限",
			"硬限",
			"systemd-run --user --wait --pipe --collect --setenv=PATH=\"$PATH\"",
			"ulimit -v",
			"/etc/security/limits.conf",
			"h2 BrokenPipe",
		} {
			if !strings.Contains(msg, kw) {
				t.Fatalf("硬限不足报错缺少关键诊断项 %q: %s", kw, msg)
			}
		}
	})

	t.Run("Getrlimit 失败时透传错误", func(t *testing.T) {
		wantErr := errors.New("mock getrlimit failed")
		err := ensureAddressSpaceLimitWith(
			func(_ int, _ *syscall.Rlimit) error { return wantErr },
			func(_ int, _ *syscall.Rlimit) error { return nil },
		)
		if !errors.Is(err, wantErr) {
			t.Fatalf("应透传 Getrlimit 错误，实际: %v", err)
		}
	})

	t.Run("QueryAddressSpaceLimit 真实返回当前进程软硬限", func(t *testing.T) {
		var raw syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_AS, &raw); err != nil {
			t.Fatalf("syscall.Getrlimit 失败: %v", err)
		}
		lim, err := QueryAddressSpaceLimit()
		if err != nil {
			t.Fatalf("QueryAddressSpaceLimit 失败: %v", err)
		}
		if !lim.Supported || lim.CurBytes != raw.Cur || lim.MaxBytes != raw.Max {
			t.Fatalf("QueryAddressSpaceLimit 与系统值不一致: got=%+v raw=%+v", lim, raw)
		}
		if lim.Unlimited != (raw.Cur == inf) || lim.MaxUnlimited != (raw.Max == inf) {
			t.Fatalf("Unlimited 标志与系统值不一致: got=%+v raw=%+v", lim, raw)
		}
	})
}
