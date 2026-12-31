package clitui

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestRunAPI_MethodsAndRawPassthrough(t *testing.T) {
	type capturedReq struct {
		Method      string
		RequestURI  string
		ContentType string
		Auth        string
		NervToken   string
		Body        string
	}
	var (
		mu   sync.Mutex
		reqs []capturedReq
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		reqs = append(reqs, capturedReq{
			Method:      r.Method,
			RequestURI:  r.URL.RequestURI(),
			ContentType: r.Header.Get("Content-Type"),
			Auth:        r.Header.Get("Authorization"),
			NervToken:   r.Header.Get("X-Nerv-Token"),
			Body:        string(body),
		})
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			// 刻意不带末尾换行，验证原样透传不做二次格式化。
			_, _ = io.WriteString(w, `{"ok":true,"node":"local"}`)
		case http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"created":true,"echo":`+string(body)+`}`)
		case http.MethodPatch:
			_, _ = io.WriteString(w, `{"patched":true}`)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	// 1. GET 带查询串，选项位于 <METHOD> <PATH> 之后
	var out, errBuf bytes.Buffer
	code := Run(context.Background(), []string{
		"api", "get", "/v1/status?include=agents",
		"--addr", srv.URL,
		"--token", "tok-secret",
	}, IOStreams{Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("GET 透传退出码异常: code=%d stderr=%s", code, errBuf.String())
	}
	if out.String() != `{"ok":true,"node":"local"}` {
		t.Fatalf("GET 响应体未原样输出: got=%q", out.String())
	}

	// 2. POST 内联 --data JSON
	out.Reset()
	errBuf.Reset()
	code = Run(context.Background(), []string{
		"api", "POST", "/v1/swarms/sw-1/chat",
		"--addr", srv.URL,
		"--data", `{"text":"你好"}`,
	}, IOStreams{Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("POST 透传退出码异常: code=%d stderr=%s", code, errBuf.String())
	}
	if out.String() != `{"created":true,"echo":{"text":"你好"}}` {
		t.Fatalf("POST 响应体异常: got=%q", out.String())
	}

	// 3. PATCH 使用 --data @- 从标准输入读取，且选项写在位置参数前
	out.Reset()
	errBuf.Reset()
	code = Run(context.Background(), []string{
		"api", "--addr", srv.URL, "--data", "@-",
		"PATCH", "/v1/forum/threads/th-1",
	}, IOStreams{
		In:  strings.NewReader(`{"status":"resolved"}`),
		Out: &out,
		Err: &errBuf,
	})
	if code != 0 {
		t.Fatalf("PATCH @- 退出码异常: code=%d stderr=%s", code, errBuf.String())
	}
	if out.String() != `{"patched":true}` {
		t.Fatalf("PATCH 响应体异常: got=%q", out.String())
	}

	// 4. DELETE 无响应体
	out.Reset()
	errBuf.Reset()
	code = Run(context.Background(), []string{
		"api", "DELETE", "/v1/swarms/sw-1", "--addr", srv.URL,
	}, IOStreams{Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("DELETE 退出码异常: code=%d stderr=%s", code, errBuf.String())
	}
	if out.Len() != 0 {
		t.Fatalf("204 响应不应输出额外字符: got=%q", out.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 4 {
		t.Fatalf("服务端收到请求数异常: got=%d want=4", len(reqs))
	}
	if reqs[0].Method != "GET" || reqs[0].RequestURI != "/v1/status?include=agents" {
		t.Fatalf("第 1 次请求方法或路径异常: %+v", reqs[0])
	}
	if reqs[0].Auth != "Bearer tok-secret" || reqs[0].NervToken != "tok-secret" {
		t.Fatalf("鉴权头未正确透传: %+v", reqs[0])
	}
	if reqs[1].Method != "POST" || reqs[1].ContentType != "application/json" || reqs[1].Body != `{"text":"你好"}` {
		t.Fatalf("第 2 次 POST 请求异常: %+v", reqs[1])
	}
	if reqs[2].Method != "PATCH" || reqs[2].ContentType != "application/json" || reqs[2].Body != `{"status":"resolved"}` {
		t.Fatalf("第 3 次 PATCH 请求异常: %+v", reqs[2])
	}
	if reqs[3].Method != "DELETE" || reqs[3].RequestURI != "/v1/swarms/sw-1" {
		t.Fatalf("第 4 次 DELETE 请求异常: %+v", reqs[3])
	}
}

func TestRunAPI_DiscoverServeAddrAndLoopbackNoProxy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer env-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"code":"unauthorized","error":"缺少令牌"}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	}))
	defer srv.Close()

	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "serve.addr"), []byte(srv.URL+"\n"), 0o600); err != nil {
		t.Fatalf("写入 serve.addr 失败: %v", err)
	}

	t.Setenv("NERV_SWARM_ADDR", "")
	t.Setenv("NERV_SWARM_DATA_DIR", dataDir)
	t.Setenv("NERV_SWARM_TOKEN", "env-tok")
	// 注入无效代理验证回环免代理保护生效
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

	var out, errBuf bytes.Buffer
	code := Run(context.Background(), []string{"api", "GET", "/v1/status"}, IOStreams{Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("serve.addr 自动发现与回环免代理请求失败: code=%d stderr=%s", code, errBuf.String())
	}
	if out.String() != `{"status":"ok"}` {
		t.Fatalf("响应体不匹配: got=%q", out.String())
	}
}

func TestRunAPI_HTTP4xx5xxWritesStderrAndExitsNonZero(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/missing" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"not_found","error":"蜂群不存在"}`)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "internal boom")
	}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	code := Run(context.Background(), []string{"api", "GET", "/v1/missing", "--addr", srv.URL}, IOStreams{Out: &out, Err: &errBuf})
	if code == 0 {
		t.Fatalf("HTTP 404 应返回非零退出码")
	}
	if out.Len() != 0 {
		t.Fatalf("HTTP 404 时 stdout 必须保持为空，实际: %q", out.String())
	}
	if !strings.Contains(errBuf.String(), "HTTP 404 (not_found): 蜂群不存在") {
		t.Fatalf("stderr 未包含预期结构化错误信息: %q", errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = Run(context.Background(), []string{"api", "GET", "/v1/boom", "--addr", srv.URL}, IOStreams{Out: &out, Err: &errBuf})
	if code == 0 {
		t.Fatalf("HTTP 500 应返回非零退出码")
	}
	if out.Len() != 0 {
		t.Fatalf("HTTP 500 时 stdout 必须保持为空，实际: %q", out.String())
	}
	if !strings.Contains(errBuf.String(), "HTTP 500: internal boom") {
		t.Fatalf("stderr 未包含预期 500 错误信息: %q", errBuf.String())
	}
}

func TestRunAPI_ValidationAndHelp(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "缺少参数", args: []string{"api", "GET"}, wantErr: "两个位置参数"},
		{name: "多余参数", args: []string{"api", "GET", "/v1/status", "extra"}, wantErr: "两个位置参数"},
		{name: "非法方法", args: []string{"api", "PUT", "/v1/status"}, wantErr: "不支持的 HTTP 方法"},
		{name: "路径缺少前导斜杠", args: []string{"api", "GET", "v1/status"}, wantErr: "必须以单个 '/' 开头"},
		{name: "路径双斜杠拒绝", args: []string{"api", "GET", "//evil.example/x"}, wantErr: "必须以单个 '/' 开头"},
		{name: "路径含空白", args: []string{"api", "GET", "/v1/a b"}, wantErr: "非法空白"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := Run(context.Background(), tc.args, IOStreams{Out: &out, Err: &errBuf})
			if code == 0 {
				t.Fatalf("用例 %q 预期返回非零退出码", tc.name)
			}
			if !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("用例 %q stderr 不符合预期: got=%q wantSub=%q", tc.name, errBuf.String(), tc.wantErr)
			}
		})
	}

	for _, helpArgs := range [][]string{{"api", "--help"}, {"help", "api"}} {
		var out, errBuf bytes.Buffer
		code := Run(context.Background(), helpArgs, IOStreams{Out: &out, Err: &errBuf})
		if code != 0 {
			t.Fatalf("帮助参数 %v 应返回 0，实际 %d stderr=%s", helpArgs, code, errBuf.String())
		}
		if !strings.Contains(out.String(), "nerv-board api") {
			t.Fatalf("帮助参数 %v 输出异常: %q", helpArgs, out.String())
		}
	}
}
