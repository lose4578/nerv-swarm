package app

import (
	"context"
	"os/signal"
	"syscall"

	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// RunHolder 是 nervd holder 的最先分流入口，在任何配置/网络/SQLite 初始化前直接委派 M5 holder.RunCLI。
func RunHolder(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return holder.RunCLI(ctx, args)
}

// RunConnectArgs 是 nervd connect（--via 短命无 Tailscale 云沙箱接入）入口。
// 按 Doc 03 §3.3 锁定口径：--via 属于 Wave 2/3 特性，在完成 ViaAttestation / EphemeralDelegation 前置 RFC 前诚实拒绝。
func RunConnectArgs(_ context.Context, _ []string) error {
	return spi.NewError(
		nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
		"nervd connect (--via) 属于 Wave 2/3 特性，须待 ViaAttestation 与 EphemeralDelegation 前置信任契约 RFC 完成后启用",
	)
}
