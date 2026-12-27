package server

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestIsHTTPSRequestReverseProxyHeaders(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(r *http.Request)
		wantTLS bool
	}{
		{
			name:    "纯本地 HTTP 无反代头",
			setup:   func(_ *http.Request) {},
			wantTLS: false,
		},
		{
			name:    "直连 TLS",
			setup:   func(r *http.Request) { r.TLS = &tls.ConnectionState{} },
			wantTLS: true,
		},
		{
			name:    "Caddy X-Forwarded-Proto: https",
			setup:   func(r *http.Request) { r.Header.Set("X-Forwarded-Proto", "https") },
			wantTLS: true,
		},
		{
			name:    "多跳反代 X-Forwarded-Proto: https, http",
			setup:   func(r *http.Request) { r.Header.Set("X-Forwarded-Proto", "https, http") },
			wantTLS: true,
		},
		{
			name:    "Cloudflare Tunnel Cf-Visitor https",
			setup:   func(r *http.Request) { r.Header.Set("Cf-Visitor", `{"scheme":"https"}`) },
			wantTLS: true,
		},
		{
			name:    "Cloudflare Tunnel Cf-Visitor http",
			setup:   func(r *http.Request) { r.Header.Set("Cf-Visitor", `{"scheme":"http"}`) },
			wantTLS: false,
		},
		{
			name:    "非法 Cf-Visitor JSON 不误判",
			setup:   func(r *http.Request) { r.Header.Set("Cf-Visitor", `{bad-json`) },
			wantTLS: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", nil)
			tc.setup(req)
			if got := isHTTPSRequest(req); got != tc.wantTLS {
				t.Fatalf("isHTTPSRequest() = %v, want %v", got, tc.wantTLS)
			}
		})
	}
}

func TestLoginRateLimiterSlidingWindowAndClientIP(t *testing.T) {
	// 1. 客户端 IP 提取：仅信任来自本机/内网反代的转发头，拒绝公网直连伪造
	proxyReq := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", nil)
	proxyReq.RemoteAddr = "127.0.0.1:45678"
	proxyReq.Header.Set("CF-Connecting-IP", "203.0.113.10")
	proxyReq.Header.Set("X-Forwarded-For", "203.0.113.99, 127.0.0.1")
	if got := loginClientIP(proxyReq); got != "203.0.113.10" {
		t.Fatalf("本机反代应优先使用 CF-Connecting-IP，实际=%q", got)
	}

	caddyReq := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", nil)
	caddyReq.RemoteAddr = "127.0.0.1:45678"
	caddyReq.Header.Set("X-Forwarded-For", "198.51.100.22, 10.0.0.2")
	if got := loginClientIP(caddyReq); got != "198.51.100.22" {
		t.Fatalf("本机 Caddy 反代应提取 X-Forwarded-For 首跳，实际=%q", got)
	}

	spoofReq := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", nil)
	spoofReq.RemoteAddr = "198.51.100.7:54321"
	spoofReq.Header.Set("CF-Connecting-IP", "1.1.1.1")
	spoofReq.Header.Set("X-Forwarded-For", "2.2.2.2")
	if got := loginClientIP(spoofReq); got != "198.51.100.7" {
		t.Fatalf("公网直连绝不可信任伪造转发头，实际=%q", got)
	}

	// 2. 按 IP 滑动窗口限流与窗口过期恢复
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	limiter := newLoginRateLimiter(time.Minute, 3)
	limiter.nowFn = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		if ok, _ := limiter.allow("203.0.113.1"); !ok {
			t.Fatalf("窗口内第 %d 次请求应放行", i+1)
		}
	}
	if ok, retry := limiter.allow("203.0.113.1"); ok || retry <= 0 {
		t.Fatalf("超限第 4 次请求应被拦截并返回正 Retry-After，实际 ok=%v retry=%v", ok, retry)
	}
	// 其他 IP 拥有独立配额
	if ok, _ := limiter.allow("203.0.113.2"); !ok {
		t.Fatal("不同 IP 不应受限")
	}

	// 推进时钟越过滑动窗口后恢复放行
	now = now.Add(61 * time.Second)
	if ok, _ := limiter.allow("203.0.113.1"); !ok {
		t.Fatal("滑动窗口过期后应自动恢复放行")
	}
}
