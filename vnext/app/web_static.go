package app

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const webIndexFilename = "index.html"

// webStaticServer 托管本地静态前端构建目录（仅响应 GET/HEAD，零 go:embed、零前端源码耦合）。
// 底层通过 os.Root 实施内核级目录囚禁，配合请求路径前置校验双重阻断路径穿越与越界软链。
type webStaticServer struct {
	dir  string
	root *os.Root
}

// newWebStaticServer 校验并打开静态前端构建目录；rawDir 为空时返回 (nil, nil) 以保持纯 Headless 零改动。
func newWebStaticServer(rawDir string) (*webStaticServer, error) {
	trimmed := strings.TrimSpace(rawDir)
	if trimmed == "" {
		return nil, nil
	}
	absDir, err := resolveWebDirPath(trimmed)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(absDir)
	if err != nil {
		return nil, fmt.Errorf("%w: 静态前端目录不可用 %s: %w", core.ErrInvalidArgument, absDir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: 静态前端路径不是目录: %s", core.ErrInvalidArgument, absDir)
	}

	root, err := os.OpenRoot(absDir)
	if err != nil {
		return nil, fmt.Errorf("%w: 打开静态前端目录失败 %s: %w", core.ErrInvalidArgument, absDir, err)
	}
	indexInfo, err := root.Stat(webIndexFilename)
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("%w: 静态前端目录缺少 %s (%s): %w", core.ErrInvalidArgument, webIndexFilename, filepath.Join(absDir, webIndexFilename), err)
	}
	if indexInfo.IsDir() || !indexInfo.Mode().IsRegular() {
		_ = root.Close()
		return nil, fmt.Errorf("%w: 静态前端入口 %s 不是普通文件", core.ErrInvalidArgument, filepath.Join(absDir, webIndexFilename))
	}

	return &webStaticServer{
		dir:  absDir,
		root: root,
	}, nil
}

func resolveWebDirPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("解析用户主目录失败: %w", err)
		}
		p = filepath.Join(home, p[2:])
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("%w: 解析静态前端目录路径 %s 失败: %w", core.ErrInvalidArgument, raw, err)
	}
	return filepath.Clean(abs), nil
}

func (s *webStaticServer) Dir() string {
	if s == nil {
		return ""
	}
	return s.dir
}

func (s *webStaticServer) Close() error {
	if s == nil || s.root == nil {
		return nil
	}
	return s.root.Close()
}

// wrapWithWebStatic 在启用 WebDir 时将后端 API/MCP 路由与静态前端托管清晰分流：
// 1. 任何路径穿越或非法路径字符一律优先在静态层硬拦截，避免被 http.ServeMux 301 重定向后落入 SPA 回退；
// 2. 后端路由（/mcp/*、/v1/*、/healthz、/status、/artifacts/*）始终拥有最高优先级，绝不被静态处理器截胡；
// 3. 其余路径交由 webStaticServer 提供静态资源与无扩展名 SPA 回退。
func wrapWithWebStatic(backend http.Handler, web *webStaticServer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isUnsafeRequestPath(r) {
			web.rejectUnsafePath(w)
			return
		}
		if isBackendRequestPath(r.URL.Path) {
			backend.ServeHTTP(w, r)
			return
		}
		web.ServeHTTP(w, r)
	})
}

func (s *webStaticServer) rejectUnsafePath(w http.ResponseWriter) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	http.Error(w, "非法路径：禁止路径穿越或非法分隔符", http.StatusBadRequest)
}

func (s *webStaticServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if isUnsafeRequestPath(r) {
		http.Error(w, "非法路径：禁止路径穿越或非法分隔符", http.StatusBadRequest)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "静态前端仅支持 GET 或 HEAD 请求", http.StatusMethodNotAllowed)
		return
	}

	cleanPath := path.Clean("/" + r.URL.Path)
	relPath := strings.TrimPrefix(cleanPath, "/")
	if relPath == "" {
		s.serveIndex(w, r)
		return
	}

	f, err := s.root.Open(relPath)
	if err == nil {
		info, statErr := f.Stat()
		if statErr != nil {
			_ = f.Close()
			http.Error(w, "读取静态资源元信息失败", http.StatusInternalServerError)
			return
		}
		if !info.IsDir() {
			defer f.Close()
			if relPath == webIndexFilename {
				w.Header().Set("Cache-Control", "no-cache")
			}
			http.ServeContent(w, r, info.Name(), info.ModTime(), f)
			return
		}
		_ = f.Close()

		// 命中目录时绝不输出目录列表：优先尝试目录内 index.html，否则按 SPA 规则处理。
		if s.tryServeFile(w, r, path.Join(relPath, webIndexFilename)) {
			return
		}
		if path.Ext(cleanPath) == "" {
			s.serveIndex(w, r)
			return
		}
		http.NotFound(w, r)
		return
	}

	if !errors.Is(err, os.ErrNotExist) {
		http.Error(w, "禁止访问该路径", http.StatusForbidden)
		return
	}

	// 未命中真实静态文件：无扩展名路径按 SPA History 路由回退至 index.html；带扩展名路径直接返回 404。
	if path.Ext(cleanPath) == "" {
		s.serveIndex(w, r)
		return
	}
	http.NotFound(w, r)
}

func (s *webStaticServer) tryServeFile(w http.ResponseWriter, r *http.Request, relPath string) bool {
	f, err := s.root.Open(relPath)
	if err != nil {
		return false
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil || info.IsDir() {
		return false
	}
	if path.Base(relPath) == webIndexFilename {
		w.Header().Set("Cache-Control", "no-cache")
	}
	http.ServeContent(w, r, info.Name(), info.ModTime(), f)
	return true
}

func (s *webStaticServer) serveIndex(w http.ResponseWriter, r *http.Request) {
	if !s.tryServeFile(w, r, webIndexFilename) {
		http.Error(w, "静态前端入口 index.html 不可用", http.StatusInternalServerError)
	}
}

func isBackendRequestPath(rawPath string) bool {
	cleaned := path.Clean("/" + rawPath)
	return cleaned == "/healthz" || strings.HasPrefix(cleaned, "/healthz/") ||
		cleaned == "/status" || strings.HasPrefix(cleaned, "/status/") ||
		cleaned == "/mcp" || strings.HasPrefix(cleaned, "/mcp/") ||
		cleaned == "/v1" || strings.HasPrefix(cleaned, "/v1/") ||
		cleaned == "/artifacts" || strings.HasPrefix(cleaned, "/artifacts/")
}

func isUnsafeRequestPath(r *http.Request) bool {
	for _, candidate := range []string{r.URL.Path, r.URL.RawPath} {
		if candidate == "" {
			continue
		}
		if containsUnsafePathToken(candidate) {
			return true
		}
		if strings.ContainsRune(candidate, '%') {
			if unescaped, err := url.PathUnescape(candidate); err == nil && containsUnsafePathToken(unescaped) {
				return true
			}
		}
	}
	return false
}

func containsUnsafePathToken(p string) bool {
	if strings.ContainsRune(p, 0) || strings.ContainsRune(p, '\\') {
		return true
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}
