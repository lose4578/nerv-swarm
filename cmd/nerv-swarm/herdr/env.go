// Package herdr 提供纯 Go 标准库的 herdr-core 会话桥接能力。
// 通过 Unix Socket JSON-RPC 2.0 协议与 nerv-swarm 公共 HTTP/SSE API，
// 将蜂群子成员以父子拓扑方式无侵入投影为 Herdr 桌面端受管子终端。
package herdr

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	envTerminalSocket = "HC_TERMINAL_SOCKET"
	envTerminalID     = "HC_TERMINAL_ID"
	envScope          = "HC_SCOPE"
)

// Env 描述从当前进程环境探测到的 herdr-core 宿主终端上下文。
type Env struct {
	SocketPath string
	TerminalID string
	Scope      string
}

// DetectEnv 从当前进程环境变量探测 herdr-core 运行时（不探测旧版 herdr TUI）。
// 仅当 HC_TERMINAL_SOCKET 与 HC_TERMINAL_ID 同时非空时返回 true。
func DetectEnv() (Env, bool) {
	return DetectEnvFrom(os.Getenv)
}

// DetectEnvFrom 使用自定义环境变量读取函数探测 herdr-core 运行时上下文。
func DetectEnvFrom(getenv func(string) string) (Env, bool) {
	if getenv == nil {
		return Env{}, false
	}
	sock := strings.TrimSpace(getenv(envTerminalSocket))
	tid := strings.TrimSpace(getenv(envTerminalID))
	if sock == "" || tid == "" {
		return Env{}, false
	}
	return Env{
		SocketPath: sock,
		TerminalID: tid,
		Scope:      strings.TrimSpace(getenv(envScope)),
	}, true
}

// ResolveBoardBin 解析 nerv-board 可执行文件路径：
// 优先使用显式路径，其次查找当前可执行文件同目录，最后回退到 PATH 与默认命令名。
func ResolveBoardBin(explicit string) string {
	return resolveBoardBinWith(explicit, os.Executable, exec.LookPath)
}

func resolveBoardBinWith(explicit string, executable func() (string, error), lookPath func(string) (string, error)) string {
	if bin := strings.TrimSpace(explicit); bin != "" {
		return bin
	}
	binName := "nerv-board"
	if runtime.GOOS == "windows" {
		binName = "nerv-board.exe"
	}
	if executable != nil {
		if exe, err := executable(); err == nil && exe != "" {
			if resolved, rerr := filepath.EvalSymlinks(exe); rerr == nil && resolved != "" {
				exe = resolved
			}
			candidate := filepath.Join(filepath.Dir(exe), binName)
			if isExecutableFile(candidate) {
				return candidate
			}
		}
	}
	if lookPath != nil {
		if found, err := lookPath(binName); err == nil && found != "" {
			return found
		}
	}
	return binName
}

func isExecutableFile(path string) bool {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return false
	}
	if runtime.GOOS == "windows" {
		return true
	}
	return info.Mode()&0o111 != 0
}
