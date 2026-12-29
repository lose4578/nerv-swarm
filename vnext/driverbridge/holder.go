// Package driverbridge 是 NERV vNext 唯一允许桥接现仓 8 套异构驱动、pkg/spi 与 pkg/nervpb 的窄桥层。
// 本包对外公开 API 严格只暴露 Go 标准库与 vnext/core 类型，零泄漏 OpKey / OpResult / RequestKey / protobuf 类型。
package driverbridge

import (
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
)

// RunHolderCLI 复用现仓 nerv-holder OS 级跨重启保活入口，供 cmd/nerv-next 首行分流直接调用。
func RunHolderCLI(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return holder.RunCLI(ctx, args)
}

func resolveHolderBinary(explicit string) string {
	if bin := strings.TrimSpace(explicit); bin != "" {
		return bin
	}
	if envBin := strings.TrimSpace(os.Getenv("NERV_HOLDER_BINARY")); envBin != "" {
		return envBin
	}
	if exe, err := os.Executable(); err == nil {
		base := filepath.Base(exe)
		switch base {
		case "nerv-next", "nerv-next.exe", "nervd", "nervd.exe":
			return exe
		}
	}
	return ""
}
