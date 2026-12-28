package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
)

// defaultShutdownTimeout 为守护进程优雅停机有界超时上限（严格小于 systemd TimeoutStopSec=15s）。
const defaultShutdownTimeout = 10 * time.Second

// maxDefaultUDSPathLen 保留 sockaddr_un.sun_path 安全长度约束（<100 字节）。
const maxDefaultUDSPathLen = 100

// shutdownHTTPServerWithFallback 优先执行优雅 Shutdown，超时或报错时强制 Close 兜底，防止长流无限阻塞停机。
func shutdownHTTPServerWithFallback(ctx context.Context, srv *http.Server) error {
	if srv == nil {
		return nil
	}
	if err := srv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = srv.Close()
		return err
	}
	return nil
}

// fallbackRuntimeUDSPath 基于角色与 dataDir 在本地运行期目录（holder.RuntimeUDSDir）生成确定性短 UDS 路径，
// 彻底规避 FUSE/CPFS 挂载盘不支持 bind() 及 sun_path >= 100 字节限制。
func fallbackRuntimeUDSPath(role Role, dataDir string) string {
	key := strings.TrimSpace(dataDir)
	if key == "" {
		key = string(role)
	} else {
		key = filepath.Clean(key)
	}
	sum := sha256.Sum256([]byte(string(role) + "\x00" + key))
	// 文件名固定 24 字节（nd-<16hex>.sock），与 holder.RuntimeUDSDir() 25 字节预算严格对齐。
	return filepath.Join(holder.RuntimeUDSDir(), "nd-"+hex.EncodeToString(sum[:8])+".sock")
}

// probeDirSupportsUDS 在既有目录（或其最近可写祖先目录）探测文件系统是否支持 Unix Domain Socket bind()；
// 仅当明确命中 EOPNOTSUPP/ENOTSUP/EROFS 等不支持错误时返回 false，绝不在参数解析阶段创建额外目录。
func probeDirSupportsUDS(dir string) bool {
	cur := filepath.Clean(strings.TrimSpace(dir))
	if cur == "" {
		return true
	}
	for {
		info, err := os.Stat(cur)
		if err == nil && info.IsDir() {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return true
		}
		cur = parent
	}
	probePath := filepath.Join(cur, fmt.Sprintf(".nerv-uds-probe-%d-%d.sock", os.Getpid(), time.Now().UnixNano()))
	if len(probePath) >= maxDefaultUDSPathLen {
		return true
	}
	ln, err := net.Listen("unix", probePath)
	if err == nil {
		_ = ln.Close()
		_ = os.Remove(probePath)
		return true
	}
	_ = os.Remove(probePath)
	return !isUDSUnsupportedFSErr(err)
}

func openUDSListener(sockPath string) (net.Listener, error) {
	dir := filepath.Dir(sockPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 UDS 目录 %s 失败: %w", dir, err)
	}
	if filepath.Clean(dir) == filepath.Clean(holder.RuntimeUDSDir()) {
		if err := os.Chmod(dir, 0o700); err != nil {
			return nil, fmt.Errorf("设置运行期 UDS 目录权限 0700 失败 (%s): %w", dir, err)
		}
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("监听 UDS %s 失败: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		return nil, fmt.Errorf("设置 UDS 权限 0600 失败 (%s): %w", sockPath, err)
	}
	return ln, nil
}

// startGatewayUDS 同步绑定网关 Unix Domain Socket 并启动服务协程：
// - 严禁静默吞错或打印不存在的 uds= 路径；
// - 若非显式指定的默认路径因 FUSE/CPFS（EOPNOTSUPP）或超长路径绑定失败，自动回退至本地运行期目录重试；
// - 显式指定路径或回退目录仍失败时直接返回明确错误。
func startGatewayUDS(
	baseCtx context.Context,
	gw *gwserver.Server,
	role Role,
	cfg *CommonFlags,
	wg *sync.WaitGroup,
) (*http.Server, string, error) {
	sockPath := strings.TrimSpace(cfg.UDSPath)
	if sockPath == "" {
		return nil, "", nil
	}

	ln, err := openUDSListener(sockPath)
	actualPath := sockPath
	if err != nil {
		if cfg.UDSAutoDefault && (isUDSFallbackableErr(err) || len(sockPath) >= maxDefaultUDSPathLen) {
			fb := fallbackRuntimeUDSPath(role, cfg.DataDir)
			if fb != sockPath {
				fbLn, fbErr := openUDSListener(fb)
				if fbErr != nil {
					return nil, "", fmt.Errorf("默认 UDS(%s) 不可用（%v），回退至运行期目录(%s) 亦失败: %w", sockPath, err, fb, fbErr)
				}
				fmt.Fprintf(os.Stderr, "[nerv] 提示: 默认 UDS 路径 %s 无法监听（%v），已自动回退至本地运行期路径 %s\n", sockPath, err, fb)
				ln = fbLn
				actualPath = fb
				cfg.UDSPath = fb
			} else {
				return nil, "", err
			}
		} else {
			return nil, "", err
		}
	}

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:           gw.UDSHandler(),
		Protocols:         &protocols,
		ReadHeaderTimeout: 15 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer os.Remove(actualPath)
		_ = srv.Serve(ln)
	}()
	return srv, actualPath, nil
}
