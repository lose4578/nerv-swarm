//go:build linux || darwin

package holder

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func maxUDSSunPathLen() int {
	if runtime.GOOS == "darwin" {
		return 96
	}
	return 100
}

// RuntimeUDSDir 返回本机运行期 UDS 目录（优先 $XDG_RUNTIME_DIR/nerv，回退 <TempDir>/nerv-<uid>），
// 确保存放于支持 Unix Domain Socket 的本地文件系统且路径短于 sockaddr_un.sun_path 上限。
func RuntimeUDSDir() string {
	// 文件名固定为 "nh-" + 16 hex + ".sock"（24 字节），加路径分隔符共 25 字节
	const sockNameBudget = 25
	limit := maxUDSSunPathLen()
	uid := os.Getuid()

	if xdg := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); xdg != "" && filepath.IsAbs(xdg) {
		cand := filepath.Join(xdg, "nerv")
		if len(cand)+sockNameBudget < limit {
			return cand
		}
	}
	cand := filepath.Join(os.TempDir(), fmt.Sprintf("nerv-%d", uid))
	if len(cand)+sockNameBudget < limit {
		return cand
	}
	return filepath.Join("/tmp", fmt.Sprintf("nerv-%d", uid))
}

// HolderUDSPath 按 stateDir 确定性生成位于本地运行期目录的 holder UDS 路径（nh-<sha256[:16]>.sock），
// 禁止将临时 socket 放进可能位于 FUSE/CPFS/NFS 的持久化 data_dir。
func HolderUDSPath(stateDir string) string {
	clean := filepath.Clean(strings.TrimSpace(stateDir))
	sum := sha256.Sum256([]byte(clean))
	return filepath.Join(RuntimeUDSDir(), "nh-"+hex.EncodeToString(sum[:8])+".sock")
}

// NormalizeUDSPath 将 holder UDS 路径统一规范化至本地运行期目录（幂等）：
// - 已位于 RuntimeUDSDir() 且未超长的路径原样返回；
// - 形如 <stateDir>/holder.sock 的路径按 sha256(stateDir) 映射，与 HolderUDSPath(stateDir) 严格一致；
// - 其余路径按 sha256(cleanPath) 确定性映射至本地运行期目录，彻底规避 FUSE 挂载盘与 sun_path 长度限制。
func NormalizeUDSPath(udsPath string) string {
	raw := strings.TrimSpace(udsPath)
	if raw == "" {
		return ""
	}
	clean := filepath.Clean(raw)
	runDir := filepath.Clean(RuntimeUDSDir())
	if filepath.Dir(clean) == runDir && len(clean) < maxUDSSunPathLen() {
		return clean
	}
	hashKey := clean
	if filepath.Base(clean) == "holder.sock" {
		hashKey = filepath.Dir(clean)
	}
	sum := sha256.Sum256([]byte(hashKey))
	return filepath.Join(runDir, "nh-"+hex.EncodeToString(sum[:8])+".sock")
}

// resolveDialUDSPath 解析待连接/清理的 holder UDS 路径：
// 优先使用规范化的本地运行期路径；若其不存在但原始路径已存在（兼容升级前仍在旧路径存活的 holder），回退原路径。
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

// ensureUDSDir 确保 UDS 所在目录存在；对运行期目录强制 0700 权限。
func ensureUDSDir(udsPath string) error {
	dir := filepath.Dir(udsPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建 holder UDS 运行期目录失败 (%s): %w", dir, err)
	}
	if filepath.Clean(dir) == filepath.Clean(RuntimeUDSDir()) {
		if err := os.Chmod(dir, 0o700); err != nil {
			return fmt.Errorf("设置 holder UDS 运行期目录权限 0700 失败 (%s): %w", dir, err)
		}
	}
	return nil
}

// holderSystemdDisabledByEnv 判断是否通过 NERV_HOLDER_DISABLE_SYSTEMD 显式禁用了 systemd/launchd 逃逸启动。
func holderSystemdDisabledByEnv() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("NERV_HOLDER_DISABLE_SYSTEMD")))
	return v == "1" || v == "true" || v == "yes"
}
