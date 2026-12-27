package webembed

import (
	"embed"
	"io/fs"
	"path"
)

//go:embed all:tcb
var tcbRawFS embed.FS

// TCBFS 返回物理隔离的内嵌 TCB 确认页文件系统；
// 强检必含 confirm/index.html 与 assets/tcb.js，且绝不含 app.js 或 tokens.css。
func TCBFS() (fs.FS, bool) {
	sub, err := fs.Sub(tcbRawFS, "tcb")
	if err != nil {
		return nil, false
	}
	if !ValidateTCBFS(sub) {
		return nil, false
	}
	return sub, true
}

// ValidateTCBFS 强制核验 TCB 静态 FS 满足物理隔离红线（必含核心 TCB 产物，绝不含主控台资产）。
func ValidateTCBFS(root fs.FS) bool {
	if root == nil {
		return false
	}
	for _, req := range []string{"confirm/index.html", "assets/tcb.js"} {
		info, err := fs.Stat(root, req)
		if err != nil || info.IsDir() {
			return false
		}
	}
	clean := true
	err := fs.WalkDir(root, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		base := path.Base(p)
		if base == "app.js" || base == "tokens.css" {
			clean = false
			return fs.SkipAll
		}
		return nil
	})
	return err == nil && clean
}
