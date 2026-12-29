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
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	"google.golang.org/protobuf/proto"
)

// RunHolderCLI 复用现仓 nerv-holder OS 级跨重启保活入口，供 cmd/nerv-next 首行分流直接调用。
// 在拉起受管子进程前先消费 HarnessEnv.Unset 清单并真正执行 os.Unsetenv，避免空值残留或继承父进程代理/密钥。
func RunHolderCLI(args []string) error {
	applyHolderUnsetEnvFromArgs(args)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return holder.RunCLI(ctx, args)
}

func applyHolderUnsetEnvFromArgs(args []string) {
	specPath := parseHolderSpecArg(args)
	if specPath == "" {
		return
	}
	raw, err := os.ReadFile(specPath)
	if err != nil {
		return
	}
	spec := new(holderv1.HolderSpawnSpec)
	if err := proto.Unmarshal(raw, spec); err != nil {
		return
	}
	injected := spec.GetInjectedEnv()
	rawList := strings.TrimSpace(injected[envUnsetKeysMarker])
	if rawList == "" {
		return
	}
	delete(injected, envUnsetKeysMarker)
	for _, item := range strings.Split(rawList, ",") {
		key := strings.TrimSpace(item)
		if key == "" {
			continue
		}
		_ = os.Unsetenv(key)
		if v, exists := injected[key]; exists && v == "" {
			delete(injected, key)
		}
	}
	if updated, err := proto.Marshal(spec); err == nil {
		_ = os.WriteFile(specPath, updated, 0o600)
	}
}

func parseHolderSpecArg(args []string) string {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--spec" || arg == "-spec":
			if i+1 < len(args) {
				return strings.TrimSpace(args[i+1])
			}
		case strings.HasPrefix(arg, "--spec="):
			return strings.TrimSpace(strings.TrimPrefix(arg, "--spec="))
		case strings.HasPrefix(arg, "-spec="):
			return strings.TrimSpace(strings.TrimPrefix(arg, "-spec="))
		}
	}
	return ""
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
