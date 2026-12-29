// Package driverbridge 是 NERV vNext 唯一允许桥接现仓 8 套异构驱动、pkg/spi 与 pkg/nervpb 的窄桥层。
// 本包对外公开 API 严格只暴露 Go 标准库与 vnext/core 类型，零泄漏 OpKey / OpResult / RequestKey / protobuf 类型。
package driverbridge

import (
	"context"
	"errors"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	"google.golang.org/protobuf/proto"
)

const holderSocketProbeTimeout = 50 * time.Millisecond

// HolderSocketStatus 描述默认 holder UDS 运行期目录中的套接字健康统计。
type HolderSocketStatus struct {
	Dir   string `json:"dir"`
	Total int    `json:"total"`
	Live  int    `json:"live"`
	Stale int    `json:"stale"`
}

// HolderUDSDir 返回本机默认 holder UDS 运行期目录（优先 $XDG_RUNTIME_DIR/nerv，回退 <TempDir>/nerv-<uid>）。
func HolderUDSDir() string {
	return holder.RuntimeUDSDir()
}

// InspectHolderSockets 只读扫描默认 holder UDS 目录下的 nh-*.sock，统计存活与陈旧套接字数量（不删除任何文件）。
func InspectHolderSockets() HolderSocketStatus {
	return inspectHolderSocketsInDir(holder.RuntimeUDSDir())
}

// CleanupStaleHolderSockets 扫描默认 holder UDS 目录下的 nh-*.sock，
// 以极短超时（50ms）尝试 unix dial，仅删除无法连上的陈旧死套接字（活套接字绝不误删），返回实际删除数量。
func CleanupStaleHolderSockets() int {
	return cleanupStaleHolderSocketsInDir(holder.RuntimeUDSDir())
}

func inspectHolderSocketsInDir(dir string) HolderSocketStatus {
	status := HolderSocketStatus{Dir: dir}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return status
	}
	for _, entry := range entries {
		if entry.IsDir() || !isHolderSocketFilename(entry.Name()) {
			continue
		}
		status.Total++
		if isHolderSocketLive(filepath.Join(dir, entry.Name())) {
			status.Live++
		} else {
			status.Stale++
		}
	}
	return status
}

func cleanupStaleHolderSocketsInDir(dir string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	removed := 0
	for _, entry := range entries {
		if entry.IsDir() || !isHolderSocketFilename(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if isHolderSocketLive(path) {
			continue
		}
		if err := os.Remove(path); err == nil {
			removed++
		}
	}
	return removed
}

func removeHolderUDS(udsPath string) {
	p := strings.TrimSpace(udsPath)
	if p == "" {
		return
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return
	}
}

func isHolderSocketFilename(name string) bool {
	return strings.HasPrefix(name, "nh-") && strings.HasSuffix(name, ".sock")
}

func isHolderSocketLive(path string) bool {
	conn, err := net.DialTimeout("unix", path, holderSocketProbeTimeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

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
