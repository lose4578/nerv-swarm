//go:build !linux && !darwin

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

// HolderVersion 当前同二进制 nerv-holder 版本标识。
const HolderVersion = "nerv-holder/v3.2.1"

// LaunchOptions 描述派生独立 OS 保活 nerv-holder 进程的参数。
type LaunchOptions struct {
	HolderBinary   string
	UDSPath        string
	StateDir       string
	Spec           *holderv1.HolderSpawnSpec
	DisableSystemd bool
	ReadyTimeout   time.Duration
}

// LaunchResult 记录派生后的 holder 进程与连接路径。
type LaunchResult struct {
	UDSPath        string
	StateDir       string
	UsedSystemdRun bool
	UsedLaunchd    bool
	UnitName       string
}

// DetectSystemdUser 在非 Linux/Darwin 平台固定返回 false。
func DetectSystemdUser(_ context.Context) bool { return false }

// LaunchDetachedHolder 在非 Linux/Darwin 平台诚实返回不支持错误。
func LaunchDetachedHolder(_ context.Context, _ LaunchOptions) (*LaunchResult, error) {
	return nil, fmt.Errorf("当前操作系统平台暂不支持独立 OS nerv-holder 保活派生")
}

// ApplySelfKeepalive 在非 Linux/Darwin 平台返回基础自检报告。
func ApplySelfKeepalive(_ string, _ bool) (*holderv1.StartupSelfCheckReport, error) {
	return &holderv1.StartupSelfCheckReport{
		HolderPid:     int32(os.Getpid()),
		HolderVersion: HolderVersion,
		Current:       true,
	}, nil
}

// cleanupSelfKeepalive 非 Linux/Darwin 平台空实现。
func cleanupSelfKeepalive() {}

// RuntimeUDSDir 返回非 Linux/Darwin 平台的运行期 UDS 目录。
func RuntimeUDSDir() string {
	if xdg := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); xdg != "" && filepath.IsAbs(xdg) {
		return filepath.Join(xdg, "nerv")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("nerv-%d", os.Getuid()))
}

// HolderUDSPath 按 stateDir 确定性生成位于本地运行期目录的 holder UDS 路径。
func HolderUDSPath(stateDir string) string {
	clean := filepath.Clean(strings.TrimSpace(stateDir))
	sum := sha256.Sum256([]byte(clean))
	return filepath.Join(RuntimeUDSDir(), "nh-"+hex.EncodeToString(sum[:8])+".sock")
}

// NormalizeUDSPath 将 holder UDS 路径规范化至本地运行期目录。
func NormalizeUDSPath(udsPath string) string {
	raw := strings.TrimSpace(udsPath)
	if raw == "" {
		return ""
	}
	clean := filepath.Clean(raw)
	runDir := filepath.Clean(RuntimeUDSDir())
	if filepath.Dir(clean) == runDir {
		return clean
	}
	hashKey := clean
	if filepath.Base(clean) == "holder.sock" {
		hashKey = filepath.Dir(clean)
	}
	sum := sha256.Sum256([]byte(hashKey))
	return filepath.Join(runDir, "nh-"+hex.EncodeToString(sum[:8])+".sock")
}

func resolveDialUDSPath(udsPath string) string {
	raw := strings.TrimSpace(udsPath)
	if raw == "" {
		return ""
	}
	norm := NormalizeUDSPath(raw)
	if norm == raw {
		return norm
	}
	if _, err := os.Stat(norm); err == nil {
		return norm
	}
	if _, err := os.Stat(raw); err == nil {
		return raw
	}
	return norm
}

func ensureUDSDir(udsPath string) error {
	return os.MkdirAll(filepath.Dir(udsPath), 0o700)
}

// TerminateDetachedClient 在非 Linux/Darwin 平台尽最大努力发送 SIGKILL 并关闭客户端。
func TerminateDetachedClient(cli *Client) {
	if cli == nil {
		return
	}
	killCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = cli.SignalProcessGroup(killCtx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	cancel()
	_ = cli.Close()
}

// TerminateDetachedUDS 在非 Linux/Darwin 平台执行连接清理。
func TerminateDetachedUDS(udsPath string) {
	if udsPath == "" {
		return
	}
	target := resolveDialUDSPath(udsPath)
	dialCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	cli, err := dialAndAttachForCleanup(dialCtx, target)
	cancel()
	if err == nil && cli != nil {
		TerminateDetachedClient(cli)
	}
	_ = os.Remove(target)
}

// ClearTrackedProcessTree 非 Linux/Darwin 平台空实现。
func ClearTrackedProcessTree(_, _ int) {}

// InspectProcessTree 在非 Linux/Darwin 平台诚实返回不可观测。
func InspectProcessTree(_, _ int) (livePIDs []int32, observable bool, reason string) {
	return nil, false, "当前平台不支持原生进程树观测"
}

// InspectProcessTreeWithTracked 在非 Linux/Darwin 平台诚实返回不可观测。
func InspectProcessTreeWithTracked(_, _ int, _ []int) (livePIDs []int32, observable bool, reason string) {
	return nil, false, "当前平台不支持原生进程树观测"
}

// SignalTree 在非 Linux/Darwin 平台绝不误报 AllExited=true，诚实返回错误。
func SignalTree(_, _ int, _ holderv1.SignalKind, _ time.Duration) ([]int32, bool, error) {
	return nil, false, fmt.Errorf("当前平台不支持原生进程组清理观测")
}

// SignalTreeWithTracked 在非 Linux/Darwin 平台绝不误报 AllExited=true，诚实返回错误。
func SignalTreeWithTracked(_, _ int, _ []int, _ holderv1.SignalKind, _ time.Duration) ([]int32, bool, error) {
	return nil, false, fmt.Errorf("当前平台不支持原生进程组清理观测")
}
