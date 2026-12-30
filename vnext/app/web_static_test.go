package app_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

func createTestWebDir(t *testing.T) (parentDir, webDir string) {
	t.Helper()
	parentDir = t.TempDir()
	secretPath := filepath.Join(parentDir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("TOP_SECRET_OUTSIDE_WEBDIR"), 0o600); err != nil {
		t.Fatalf("写入外部敏感测试文件失败: %v", err)
	}

	webDir = filepath.Join(parentDir, "dist")
	assetsDir := filepath.Join(webDir, "assets")
	if err := os.MkdirAll(assetsDir, 0o755); err != nil {
		t.Fatalf("创建测试静态目录失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><html><body>NERV_SPA_INDEX</body></html>"), 0o644); err != nil {
		t.Fatalf("写入 index.html 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(assetsDir, "app.js"), []byte("console.log('nerv-web-console');"), 0o644); err != nil {
		t.Fatalf("写入 app.js 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(assetsDir, "style.css"), []byte("body { color: #0f0; }"), 0o644); err != nil {
		t.Fatalf("写入 style.css 失败: %v", err)
	}
	return parentDir, webDir
}

func newTestWebRuntime(t *testing.T, webDir, authToken string) *app.Runtime {
	t.Helper()
	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "web-static-node",
		AuthToken:  authToken,
		WebDir:     webDir,
		Runner:     driverbridge.NewMockBridgeRunner(),
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败 (webDir=%q): %v", webDir, err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)
	})
	return rt
}

func TestWebStaticDisabledZeroBehaviorChange(t *testing.T) {
	rt := newTestWebRuntime(t, "", "")
	if rt.WebDir() != "" {
		t.Fatalf("未设置 WebDir 时 rt.WebDir() 应为空，实际: %q", rt.WebDir())
	}

	client := &http.Client{Timeout: 5 * time.Second}

	for _, p := range []string{"/", "/rooms", "/overview"} {
		resp, err := client.Get(rt.BaseURL() + p)
		if err != nil {
			t.Fatalf("请求 %s 失败: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("未设置 WebDir 时 %s 应保持纯 Headless 返回 404，实际: %d", p, resp.StatusCode)
		}
	}

	for _, p := range []string{"/healthz", "/status", "/v1/status"} {
		resp, err := client.Get(rt.BaseURL() + p)
		if err != nil {
			t.Fatalf("请求 %s 失败: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("未设置 WebDir 时后端路径 %s 应返回 200，实际: %d", p, resp.StatusCode)
		}
	}
}

func TestWebStaticInvalidWebDirFailsFast(t *testing.T) {
	notExist := filepath.Join(t.TempDir(), "does-not-exist")

	regularFile := filepath.Join(t.TempDir(), "not-a-dir.txt")
	if err := os.WriteFile(regularFile, []byte("hello"), 0o644); err != nil {
		t.Fatalf("创建普通文件失败: %v", err)
	}

	missingIndexDir := t.TempDir()

	indexIsDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(indexIsDir, "index.html"), 0o755); err != nil {
		t.Fatalf("创建 index.html 目录失败: %v", err)
	}

	outsideFile := filepath.Join(t.TempDir(), "outside.html")
	if err := os.WriteFile(outsideFile, []byte("outside"), 0o644); err != nil {
		t.Fatalf("创建外部 HTML 失败: %v", err)
	}
	symlinkIndexDir := t.TempDir()
	if err := os.Symlink(outsideFile, filepath.Join(symlinkIndexDir, "index.html")); err != nil {
		t.Fatalf("创建越界软链 index.html 失败: %v", err)
	}

	cases := []struct {
		name   string
		webDir string
	}{
		{"目录不存在", notExist},
		{"路径是普通文件而非目录", regularFile},
		{"目录缺少 index.html", missingIndexDir},
		{"index.html 是目录", indexIsDir},
		{"index.html 软链逃逸出目录", symlinkIndexDir},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt, err := app.New(context.Background(), app.Config{
				DataDir:    t.TempDir(),
				WorkDir:    t.TempDir(),
				ListenAddr: "127.0.0.1:0",
				WebDir:     tc.webDir,
				Runner:     driverbridge.NewMockBridgeRunner(),
			})
			if err == nil {
				_ = rt.Close(context.Background())
				t.Fatalf("无效 WebDir(%s) 必须直接报错，不能静默放行", tc.webDir)
			}
			if !errors.Is(err, core.ErrInvalidArgument) {
				t.Fatalf("无效 WebDir(%s) 应包装 core.ErrInvalidArgument，实际错误: %v", tc.webDir, err)
			}
		})
	}
}

func TestWebStaticServingSPAAndBackendPriority(t *testing.T) {
	_, webDir := createTestWebDir(t)
	rt := newTestWebRuntime(t, webDir, "")
	if rt.WebDir() != filepath.Clean(webDir) {
		t.Fatalf("rt.WebDir() 不匹配: got=%q want=%q", rt.WebDir(), filepath.Clean(webDir))
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// 1. 根路径、index.html 与全部无扩展名 SPA 路由均返回 index.html，带 X-Content-Type-Options: nosniff。
	spaPaths := []string{
		"/",
		"/index.html",
		"/overview",
		"/map",
		"/board",
		"/rooms",
		"/rooms/",
		"/rooms/rm-123",
		"/forums",
		"/forums/th-456",
		"/agents",
		"/nodes",
	}
	for _, p := range spaPaths {
		resp, err := client.Get(rt.BaseURL() + p)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", p, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s 期望 200，实际 %d (body=%q)", p, resp.StatusCode, string(body))
		}
		if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Fatalf("GET %s 缺少 X-Content-Type-Options: nosniff，实际 %q", p, got)
		}
		if !strings.Contains(string(body), "NERV_SPA_INDEX") {
			t.Fatalf("GET %s 应返回 index.html，实际 body=%q", p, string(body))
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(strings.ToLower(ct), "text/html") {
			t.Fatalf("GET %s 期望 text/html Content-Type，实际 %q", p, ct)
		}
	}

	// 2. HEAD / 与静态资产文件 /assets/app.js、/assets/style.css。
	headResp, err := client.Head(rt.BaseURL() + "/")
	if err != nil {
		t.Fatalf("HEAD / 失败: %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 {
		t.Fatalf("HEAD / 期望 200 空响应体，实际 status=%d len=%d", headResp.StatusCode, len(headBody))
	}
	if got := headResp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("HEAD / 缺少 nosniff: %q", got)
	}

	jsResp, err := client.Get(rt.BaseURL() + "/assets/app.js")
	if err != nil {
		t.Fatalf("GET /assets/app.js 失败: %v", err)
	}
	jsBody, _ := io.ReadAll(jsResp.Body)
	_ = jsResp.Body.Close()
	if jsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /assets/app.js 期望 200，实际 %d", jsResp.StatusCode)
	}
	if got := jsResp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("GET /assets/app.js 缺少 nosniff: %q", got)
	}
	if !strings.Contains(string(jsBody), "nerv-web-console") {
		t.Fatalf("GET /assets/app.js 内容不匹配: %q", string(jsBody))
	}

	// 3. 带扩展名但不存在的文件返回 404（不回退 index.html）；目录不泄露文件列表。
	for _, missing := range []string{"/assets/missing.js", "/favicon.ico"} {
		resp, err := client.Get(rt.BaseURL() + missing)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", missing, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("缺失静态文件 %s 期望 404，实际 %d (body=%q)", missing, resp.StatusCode, string(body))
		}
		if strings.Contains(string(body), "NERV_SPA_INDEX") {
			t.Fatalf("缺失带扩展名资源 %s 不应回退 index.html", missing)
		}
	}

	dirResp, err := client.Get(rt.BaseURL() + "/assets/")
	if err != nil {
		t.Fatalf("GET /assets/ 失败: %v", err)
	}
	dirBody, _ := io.ReadAll(dirResp.Body)
	_ = dirResp.Body.Close()
	if strings.Contains(string(dirBody), "app.js") || strings.Contains(string(dirBody), "style.css") {
		t.Fatalf("GET /assets/ 严禁泄露目录列表: %q", string(dirBody))
	}

	// 4. 非 GET/HEAD 方法请求前端路径返回 405。
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		req, _ := http.NewRequest(method, rt.BaseURL()+"/rooms", nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s /rooms 失败: %v", method, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("%s /rooms 期望 405，实际 %d", method, resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); !strings.Contains(allow, "GET") || !strings.Contains(allow, "HEAD") {
			t.Fatalf("%s /rooms 缺少 Allow: GET, HEAD，实际 %q", method, allow)
		}
	}

	// 5. 后端 API/MCP 路由优先级：/v1/status、/healthz、/status、/mcp/* 正常响应，未知 /v1/* 与 /artifacts/* 绝不回退 index.html。
	healthResp, err := client.Get(rt.BaseURL() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz 失败: %v", err)
	}
	healthBody, _ := io.ReadAll(healthResp.Body)
	_ = healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK || !strings.Contains(string(healthBody), `"ok":true`) {
		t.Fatalf("GET /healthz 响应异常: status=%d body=%s", healthResp.StatusCode, string(healthBody))
	}

	v1StatusResp, err := client.Get(rt.BaseURL() + "/v1/status")
	if err != nil {
		t.Fatalf("GET /v1/status 失败: %v", err)
	}
	var parsedV1 api.StatusResponse
	if err := json.NewDecoder(v1StatusResp.Body).Decode(&parsedV1); err != nil {
		_ = v1StatusResp.Body.Close()
		t.Fatalf("解码 /v1/status JSON 失败: %v", err)
	}
	_ = v1StatusResp.Body.Close()
	if v1StatusResp.StatusCode != http.StatusOK || parsedV1.NodeID != "web-static-node" {
		t.Fatalf("GET /v1/status 结果异常: status=%d parsed=%+v", v1StatusResp.StatusCode, parsedV1)
	}

	legacyStatusResp, err := client.Get(rt.BaseURL() + "/status")
	if err != nil {
		t.Fatalf("GET /status 失败: %v", err)
	}
	var parsedLegacy app.StatusResponse
	if err := json.NewDecoder(legacyStatusResp.Body).Decode(&parsedLegacy); err != nil {
		_ = legacyStatusResp.Body.Close()
		t.Fatalf("解码 /status JSON 失败: %v", err)
	}
	_ = legacyStatusResp.Body.Close()
	if legacyStatusResp.StatusCode != http.StatusOK || parsedLegacy.NodeID != "web-static-node" {
		t.Fatalf("GET /status 结果异常: status=%d parsed=%+v", legacyStatusResp.StatusCode, parsedLegacy)
	}

	// /v1/swarms/no-such-swarm 走 apiServer 返回 404 JSON。
	notFoundSwarmResp, err := client.Get(rt.BaseURL() + "/v1/swarms/no-such-swarm")
	if err != nil {
		t.Fatalf("GET /v1/swarms/no-such-swarm 失败: %v", err)
	}
	notFoundSwarmBody, _ := io.ReadAll(notFoundSwarmResp.Body)
	_ = notFoundSwarmResp.Body.Close()
	if notFoundSwarmResp.StatusCode != http.StatusNotFound || !strings.Contains(notFoundSwarmResp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("/v1/swarms/no-such-swarm 应由 apiServer 返回 404 JSON，实际 status=%d ct=%q body=%s",
			notFoundSwarmResp.StatusCode, notFoundSwarmResp.Header.Get("Content-Type"), string(notFoundSwarmBody))
	}

	// 未知 /v1/*、/artifacts/*、/mcp/* 路径绝不被静态前端截胡返回 index.html。
	for _, backend404 := range []string{"/v1/unknown-endpoint", "/artifacts/nonexistent", "/mcp/nonexistent"} {
		resp, err := client.Get(rt.BaseURL() + backend404)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", backend404, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("后端未知路径 %s 期望 404，实际 %d (body=%q)", backend404, resp.StatusCode, string(body))
		}
		if strings.Contains(string(body), "NERV_SPA_INDEX") {
			t.Fatalf("后端路径 %s 绝不能被静态前端截胡返回 index.html", backend404)
		}
	}

	// /mcp/coordinator POST 正常处理 JSON-RPC 请求。
	mcpResp, err := client.Post(
		rt.BaseURL()+mcp.PathCoordinator,
		"application/json",
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	)
	if err != nil {
		t.Fatalf("POST %s 失败: %v", mcp.PathCoordinator, err)
	}
	mcpBody, _ := io.ReadAll(mcpResp.Body)
	_ = mcpResp.Body.Close()
	if mcpResp.StatusCode != http.StatusOK || !strings.Contains(string(mcpBody), `"tools"`) {
		t.Fatalf("POST %s 响应异常: status=%d body=%s", mcp.PathCoordinator, mcpResp.StatusCode, string(mcpBody))
	}
}

func TestWebStaticAuthIsolation(t *testing.T) {
	_, webDir := createTestWebDir(t)
	rt := newTestWebRuntime(t, webDir, "secret-api-token")
	client := &http.Client{Timeout: 5 * time.Second}

	// 静态前端资源与 SPA 页面无需 Bearer 令牌即可由浏览器加载。
	for _, p := range []string{"/", "/rooms", "/assets/app.js"} {
		resp, err := client.Get(rt.BaseURL() + p)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("开启 AuthToken 时前端路径 %s 仍应返回 200，实际 %d", p, resp.StatusCode)
		}
	}

	// /v1/status 与 /status 仍严格校验 AuthToken。
	for _, p := range []string{"/v1/status", "/status"} {
		unauthResp, err := client.Get(rt.BaseURL() + p)
		if err != nil {
			t.Fatalf("无令牌 GET %s 失败: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, unauthResp.Body)
		_ = unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("无令牌访问 %s 期望 401，实际 %d", p, unauthResp.StatusCode)
		}

		req, _ := http.NewRequest(http.MethodGet, rt.BaseURL()+p, nil)
		req.Header.Set("Authorization", "Bearer secret-api-token")
		authResp, err := client.Do(req)
		if err != nil {
			t.Fatalf("携带令牌 GET %s 失败: %v", p, err)
		}
		_, _ = io.Copy(io.Discard, authResp.Body)
		_ = authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK {
			t.Fatalf("携带合法令牌访问 %s 期望 200，实际 %d", p, authResp.StatusCode)
		}
	}
}

func TestWebStaticPathTraversalAndSymlinkEscapeBlocked(t *testing.T) {
	parentDir, webDir := createTestWebDir(t)
	secretPath := filepath.Join(parentDir, "secret.txt")

	// 在 webDir 内构造指向外部敏感文件的符号链接（含带扩展名与无扩展名两种）。
	if err := os.Symlink(secretPath, filepath.Join(webDir, "escape.txt")); err != nil {
		t.Fatalf("创建逃逸软链 escape.txt 失败: %v", err)
	}
	if err := os.Symlink(secretPath, filepath.Join(webDir, "escape")); err != nil {
		t.Fatalf("创建无扩展名逃逸软链 escape 失败: %v", err)
	}

	rt := newTestWebRuntime(t, webDir, "")

	traversalPaths := []string{
		"/../secret.txt",
		"/../../etc/passwd",
		"/assets/../../secret.txt",
		"/%2e%2e/secret.txt",
		"/..%2fsecret.txt",
		"/%252e%252e/secret.txt",
		"/assets/..%5csecret.txt",
		"/v1/../../etc/passwd",
		"/assets/app.js%00.png",
	}

	// 1. 通过真实 TCP 原始请求校验，确保不会被 ServeMux 301 重定向后落入 SPA 回退。
	for _, rawTarget := range traversalPaths {
		statusCode, headers, body := sendRawHTTPGet(t, rt.ListenAddr(), rawTarget)
		if statusCode != http.StatusBadRequest {
			t.Fatalf("原始路径穿越请求 %q 期望 400，实际 %d (body=%q)", rawTarget, statusCode, body)
		}
		if got := headers.Get("X-Content-Type-Options"); got != "nosniff" {
			t.Fatalf("路径穿越响应 %q 缺少 nosniff: %q", rawTarget, got)
		}
		if strings.Contains(body, "TOP_SECRET_OUTSIDE_WEBDIR") || strings.Contains(body, "NERV_SPA_INDEX") {
			t.Fatalf("路径穿越请求 %q 响应泄露敏感内容或误回退 index.html: %q", rawTarget, body)
		}
	}

	// 2. 直接经 rt.Handler() 验证包含反斜杠与双点段的请求。
	for _, rawTarget := range []string{"/../secret.txt", `/assets\..\..\secret.txt`} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "http://example.local/", nil)
		req.URL.Path = rawTarget
		rt.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("直调 Handler 路径穿越 %q 期望 400，实际 %d (body=%q)", rawTarget, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "TOP_SECRET_OUTSIDE_WEBDIR") {
			t.Fatalf("直调 Handler 路径穿越 %q 泄露外部文件内容", rawTarget)
		}
	}

	// 3. 验证目录内越界符号链接被 os.Root 内核级硬拒绝（403 且绝不回退 index.html）。
	client := &http.Client{Timeout: 5 * time.Second}
	for _, symPath := range []string{"/escape.txt", "/escape"} {
		resp, err := client.Get(rt.BaseURL() + symPath)
		if err != nil {
			t.Fatalf("GET %s 失败: %v", symPath, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("越界软链 %s 期望 403，实际 %d (body=%q)", symPath, resp.StatusCode, string(body))
		}
		if strings.Contains(string(body), "TOP_SECRET_OUTSIDE_WEBDIR") || strings.Contains(string(body), "NERV_SPA_INDEX") {
			t.Fatalf("越界软链 %s 不得泄露内容或回退 index.html: %q", symPath, string(body))
		}
	}
}

func sendRawHTTPGet(t *testing.T, addr, rawTarget string) (int, http.Header, string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("连接测试服务 %s 失败: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	rawReq := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", rawTarget, addr)
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("发送原始 HTTP 请求 %q 失败: %v", rawTarget, err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("解析原始 HTTP 响应 %q 失败: %v", rawTarget, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取原始 HTTP 响应体 %q 失败: %v", rawTarget, err)
	}
	return resp.StatusCode, resp.Header, string(body)
}
