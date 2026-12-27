//go:build !linux && !darwin

package app

import (
	"context"
	"fmt"
	"io"
	"runtime"
)

func runPlatformService(_ context.Context, _ serviceSpec, _ io.Writer, _ serviceCmdRunner) error {
	return fmt.Errorf("当前操作系统 %s 不支持 nervd service 系统服务托管（仅支持 linux systemd 与 darwin launchd）", runtime.GOOS)
}
