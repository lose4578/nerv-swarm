package server

import (
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/webembed"
)

// resolveWebFS 解析主控台静态资源文件系统：显式磁盘 WebDistDir 优先覆盖，否则回落至可选注入的 WebDistFS。
func resolveWebFS(cfg gateway.Config) (fs.FS, bool) {
	if dir := strings.TrimSpace(cfg.WebDistDir); dir != "" {
		return os.DirFS(dir), true
	}
	if cfg.WebDistFS != nil {
		return cfg.WebDistFS, true
	}
	return nil, false
}

// resolveTCBFS 解析独立 TCB 静态资源文件系统：
// 1. 若显式配置磁盘 TCBDistDir，严格校验与 WebDistDir 物理无重叠（冲突则 fail-closed，绝不静默回落）；
// 2. 未配置 TCBDistDir 时，仅在显式注入合法隔离 TCBDistFS（经 ValidateTCBFS 强检）时放行；
// 3. 否则返回 (nil, false) 触发 503 fail-closed。
func resolveTCBFS(cfg gateway.Config) (fs.FS, bool) {
	if strings.TrimSpace(cfg.TCBDistDir) != "" {
		distDir, isolated := resolveIsolatedTCBDir(cfg.TCBDistDir, cfg.WebDistDir)
		if !isolated {
			return nil, false
		}
		return os.DirFS(distDir), true
	}
	if cfg.TCBDistFS != nil && webembed.ValidateTCBFS(cfg.TCBDistFS) {
		return cfg.TCBDistFS, true
	}
	return nil, false
}

func canonicalDirPath(dir string) string {
	d := strings.TrimSpace(dir)
	if d == "" {
		return ""
	}
	abs, err := filepath.Abs(d)
	if err != nil {
		return filepath.Clean(d)
	}
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(real)
	}
	return filepath.Clean(abs)
}

// resolveIsolatedTCBDir 核验 TCBDistDir 已配置且与 WebDistDir 在规范化真实路径下完全物理分离（严禁同路径或双向父子重叠）。
func resolveIsolatedTCBDir(tcbDir, webDir string) (string, bool) {
	tcbCanon := canonicalDirPath(tcbDir)
	if tcbCanon == "" {
		return "", false
	}
	webCanon := canonicalDirPath(webDir)
	if webCanon != "" {
		if tcbCanon == webCanon {
			return "", false
		}
		sep := string(filepath.Separator)
		// 双向父子重叠均拒收：既禁 WebDistDir 位于 TCBDistDir 内部，也禁 TCBDistDir 位于 WebDistDir 子目录内！
		if strings.HasPrefix(webCanon, tcbCanon+sep) || strings.HasPrefix(tcbCanon, webCanon+sep) {
			return "", false
		}
	}
	return tcbCanon, true
}

// serveTCBFromFS 严守 NEW-P1-01 TCB 物理路由隔离：
// /tcb/confirm 与 /tcb/assets/* 100% 仅由独立 TCB 文件系统独占托管，绝不回落至主控台。
func serveTCBFromFS(w http.ResponseWriter, r *http.Request, rootFS fs.FS) {
	cleaned := path.Clean("/" + r.URL.Path)
	rel := strings.TrimPrefix(cleaned, "/")

	stripped := strings.TrimPrefix(rel, "tcb/")
	stripped = strings.TrimPrefix(stripped, "tcb")
	stripped = strings.TrimPrefix(stripped, "/")

	var candidates []string
	// 静态资源路径 /tcb/assets/* 绝不回落至 HTML，缺失即 404。
	if strings.HasPrefix(stripped, "assets/") {
		candidates = append(candidates, rel, stripped)
	} else {
		if stripped != "" {
			candidates = append(candidates, rel, stripped, path.Join(rel, "index.html"), path.Join(stripped, "index.html"))
		}
		candidates = append(candidates, "tcb/confirm/index.html", "confirm/index.html")
	}

	for _, c := range candidates {
		if c == "" {
			continue
		}
		if info, err := fs.Stat(rootFS, c); err == nil && !info.IsDir() {
			http.ServeFileFS(w, r, rootFS, c)
			return
		}
	}
	http.NotFound(w, r)
}

// serveSPAFromFS 静态托管主控台 SPA（主路由 /），静态资产缺失返回 404，其余路由回落至 index.html。
func serveSPAFromFS(w http.ResponseWriter, r *http.Request, rootFS fs.FS, reqPath string) {
	cleaned := path.Clean("/" + reqPath)
	rel := strings.TrimPrefix(cleaned, "/")
	if rel == "" {
		rel = "index.html"
	}

	if info, err := fs.Stat(rootFS, rel); err == nil && !info.IsDir() {
		http.ServeFileFS(w, r, rootFS, rel)
		return
	}
	// 静态构建资源缺失返回 404，避免误将 HTML 当作 JS/CSS 下发。
	if strings.HasPrefix(rel, "assets/") {
		http.NotFound(w, r)
		return
	}
	if _, err := fs.Stat(rootFS, "index.html"); err == nil {
		http.ServeFileFS(w, r, rootFS, "index.html")
		return
	}
	http.NotFound(w, r)
}
