// Package webembed 提供物理隔离的双 go:embed 静态前端资源（Web Console 与 TCB 独立分目录、分变量）。
package webembed

import (
	"embed"
	"io/fs"
)

//go:embed all:console
var consoleRawFS embed.FS

// ConsoleFS 返回内嵌 Web Console 只读文件系统；若未包含有效构建产物（或检出违规文件）返回 (nil, false)。
func ConsoleFS() (fs.FS, bool) {
	sub, err := fs.Sub(consoleRawFS, "console")
	if err != nil {
		return nil, false
	}
	if !ValidateConsoleFS(sub) {
		return nil, false
	}
	return sub, true
}

// ValidateConsoleFS 校验主控台静态文件系统具备入口页与主脚本，且绝不含独立 TCB 脚本。
func ValidateConsoleFS(root fs.FS) bool {
	if root == nil {
		return false
	}
	for _, req := range []string{"index.html", "assets/app.js"} {
		info, err := fs.Stat(root, req)
		if err != nil || info.IsDir() {
			return false
		}
	}
	if _, err := fs.Stat(root, "assets/tcb.js"); err == nil {
		return false
	}
	return true
}
