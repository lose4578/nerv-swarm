package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/mockserver"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

func TestTCBMuxDualOriginCookieAuthIsolationAndRateLimit(t *testing.T) {
	kv := mockserver.NewMemKV()
	authStore := gateway.NewTokenAuthStore(kv, "hub-prod")
	devStub := &stubDeviceAuthBackend{}
	backend := mockserver.NewBackend("hub-prod", "Prod Hub")

	webDir := t.TempDir()
	tcbDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(webDir, "index.html"), []byte("<!doctype html><title>Console</title>"), 0o644)
	_ = os.MkdirAll(filepath.Join(tcbDir, "confirm"), 0o755)
	_ = os.WriteFile(filepath.Join(tcbDir, "confirm", "index.html"), []byte("<!doctype html><title>TCB</title>"), 0o644)

	srv := server.New(gateway.Config{
		AuthorityID:    "hub-prod",
		AuthorityName:  "Prod Hub",
		LocalTrustOnly: false,
		WebDistDir:     webDir,
		TCBDistDir:     tcbDir,
		ConsoleOrigin:  "https://nerv.traly.org",
		TCBOrigin:      "https://nerv-tcb.traly.org",
		AllowedHosts:   []string{"nerv.traly.org", "nerv-tcb.traly.org"},
		AllowedOrigins: []string{"https://nerv.traly.org"},
	}, server.Deps{
		KV:         kv,
		Inbox:      backend,
		DeviceAuth: devStub,
		AuthStore:  authStore,
	})

	bootSecret, _, err := authStore.CreateToken(context.Background(), gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindBootstrap,
		Label:         "bootstrap",
		Issuer:        "hub-prod",
		SubjectID:     "human:alice",
		OwnerID:       "owner_alice",
		PrincipalKind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
	})
	if err != nil {
		t.Fatalf("签发引导令牌失败: %v", err)
	}

	tcbHandler := srv.TCBHandler()
	mainHandler := srv.Handler()

	// 1. 独立 TCB 域匿名访问 GET /auth/me 必须返回 401（提示前端弹出令牌登录框）
	anonMe := httptest.NewRequest(http.MethodGet, "http://nerv-tcb.traly.org/auth/me", nil)
	anonMe.Host = "nerv-tcb.traly.org"
	anonMeRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(anonMeRec, anonMe)
	if anonMeRec.Code != http.StatusUnauthorized {
		t.Fatalf("独立 TCB 域匿名 GET /auth/me 应返回 401，实际=%d body=%s", anonMeRec.Code, anonMeRec.Body.String())
	}

	// 2. 跨源主控台 Origin 调用 TCB /auth/login 必须被硬拒 403 且零 CORS 头
	crossLogin := httptest.NewRequest(http.MethodPost, "http://nerv-tcb.traly.org/auth/login", strings.NewReader(`{"token":"`+bootSecret+`"}`))
	crossLogin.Host = "nerv-tcb.traly.org"
	crossLogin.Header.Set("Origin", "https://nerv.traly.org")
	crossRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(crossRec, crossLogin)
	if crossRec.Code != http.StatusForbidden || crossRec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("跨源 Origin 访问 TCB /auth/login 必须 403 且零 CORS，实际 code=%d acao=%q",
			crossRec.Code, crossRec.Header().Get("Access-Control-Allow-Origin"))
	}

	// 3. Cloudflare Tunnel 反代本地 HTTP + Cf-Visitor: {"scheme":"https"} 同源登录 TCB：
	//    必须签发 Host-only（Domain == ""）且 HttpOnly; Secure; SameSite=Strict 的 nerv_session Cookie
	loginPayload, _ := json.Marshal(map[string]any{"token": bootSecret})
	tcbLogin := httptest.NewRequest(http.MethodPost, "http://nerv-tcb.traly.org/auth/login", bytes.NewReader(loginPayload))
	tcbLogin.Host = "nerv-tcb.traly.org"
	tcbLogin.RemoteAddr = "127.0.0.1:51000"
	tcbLogin.Header.Set("Origin", "https://nerv-tcb.traly.org")
	tcbLogin.Header.Set("Cf-Visitor", `{"scheme":"https"}`)
	tcbLogin.Header.Set("CF-Connecting-IP", "203.0.113.50")
	tcbLoginRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(tcbLoginRec, tcbLogin)
	if tcbLoginRec.Code != http.StatusOK {
		t.Fatalf("TCB 同源 POST /auth/login 失败: code=%d body=%s", tcbLoginRec.Code, tcbLoginRec.Body.String())
	}
	var tcbCookie *http.Cookie
	for _, c := range tcbLoginRec.Result().Cookies() {
		if c.Name == gateway.SessionCookieName {
			tcbCookie = c
		}
	}
	if tcbCookie == nil || !tcbCookie.HttpOnly || !tcbCookie.Secure || tcbCookie.SameSite != http.SameSiteStrictMode || tcbCookie.Domain != "" {
		t.Fatalf("TCB 登录 Cookie 必须为 Host-only + HttpOnly + Secure + SameSite=Strict，实际: %+v", tcbCookie)
	}

	// 4. 携带 TCB 专属 Cookie 访问 GET /auth/me 与 BeginWebAuthnRegister 必须全部通过
	meReq := httptest.NewRequest(http.MethodGet, "http://nerv-tcb.traly.org/auth/me", nil)
	meReq.Host = "nerv-tcb.traly.org"
	meReq.AddCookie(tcbCookie)
	meRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusOK || !strings.Contains(meRec.Body.String(), `"owner_alice"`) {
		t.Fatalf("TCB 携带 Cookie 访问 GET /auth/me 失败: code=%d body=%s", meRec.Code, meRec.Body.String())
	}

	tcbTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Host = "nerv-tcb.traly.org"
		tcbHandler.ServeHTTP(w, r)
	}))
	defer tcbTS.Close()
	tcbDevCli := nervv1alpha1connect.NewDeviceAuthServiceClient(tcbTS.Client(), tcbTS.URL)
	beginReq := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{})
	beginReq.Header().Set("Cookie", tcbCookie.Name+"="+tcbCookie.Value)
	if _, err := tcbDevCli.BeginWebAuthnRegister(context.Background(), beginReq); err != nil || !devStub.beginCalled {
		t.Fatalf("携带 TCB Cookie 调用 BeginWebAuthnRegister 失败: err=%v called=%v", err, devStub.beginCalled)
	}

	// 5. 严守最小面隔离：tcbMux 绝不暴露 /auth/tokens、/auth/tokens/{id}、/auth/logout，也不应 307 重定向这些路径
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/auth/tokens"},
		{http.MethodPost, "/auth/tokens"},
		{http.MethodDelete, "/auth/tokens/tok_123"},
		{http.MethodPost, "/auth/logout"},
	} {
		req := httptest.NewRequest(tc.method, "http://nerv-tcb.traly.org"+tc.path, strings.NewReader(`{}`))
		req.Host = "nerv-tcb.traly.org"
		req.AddCookie(tcbCookie)
		rec := httptest.NewRecorder()
		tcbHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("tcbMux 严禁暴露 %s %s，期望 404，实际=%d loc=%q", tc.method, tc.path, rec.Code, rec.Header().Get("Location"))
		}
	}

	// 仅根路径 GET / 重定向回主控台
	rootReq := httptest.NewRequest(http.MethodGet, "http://nerv-tcb.traly.org/", nil)
	rootReq.Host = "nerv-tcb.traly.org"
	rootRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(rootRec, rootReq)
	if rootRec.Code != http.StatusTemporaryRedirect || rootRec.Header().Get("Location") != "https://nerv.traly.org" {
		t.Fatalf("TCB 根路径应 307 重定向至主控台，实际 code=%d loc=%q", rootRec.Code, rootRec.Header().Get("Location"))
	}

	// 6. 已吊销旧 Cookie 在 TCB 域下：/auth/me 返 403，但 /tcb/confirm 静态页与 POST /auth/login 重登仍可恢复
	if err := authStore.RevokeBySecret(context.Background(), tcbCookie.Value); err != nil {
		t.Fatalf("吊销 TCB 会话失败: %v", err)
	}
	staleMe := httptest.NewRequest(http.MethodGet, "http://nerv-tcb.traly.org/auth/me", nil)
	staleMe.Host = "nerv-tcb.traly.org"
	staleMe.AddCookie(tcbCookie)
	staleMeRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(staleMeRec, staleMe)
	if staleMeRec.Code != http.StatusForbidden {
		t.Fatalf("已吊销 Cookie 访问 TCB /auth/me 应返回 403，实际=%d", staleMeRec.Code)
	}

	stalePage := httptest.NewRequest(http.MethodGet, "http://nerv-tcb.traly.org/tcb/confirm", nil)
	stalePage.Host = "nerv-tcb.traly.org"
	stalePage.AddCookie(tcbCookie)
	stalePageRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(stalePageRec, stalePage)
	if stalePageRec.Code != http.StatusOK {
		t.Fatalf("携带已吊销旧 Cookie 打开 /tcb/confirm 仍应返回 200 静态页，实际=%d", stalePageRec.Code)
	}

	relogin := httptest.NewRequest(http.MethodPost, "http://nerv-tcb.traly.org/auth/login", bytes.NewReader(loginPayload))
	relogin.Host = "nerv-tcb.traly.org"
	relogin.RemoteAddr = "127.0.0.1:51001"
	relogin.Header.Set("CF-Connecting-IP", "203.0.113.51")
	relogin.Header.Set("X-Forwarded-Proto", "https, http")
	relogin.AddCookie(tcbCookie)
	reloginRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(reloginRec, relogin)
	if reloginRec.Code != http.StatusOK {
		t.Fatalf("携带已吊销旧 Cookie 在 TCB 域重登必须成功，实际 code=%d body=%s", reloginRec.Code, reloginRec.Body.String())
	}

	// 7. 主域与 TCB 域共用按 IP 登录爆破限流：同 IP 连续 10 次失败后第 11 次返回 429 Too Many Requests
	for i := 0; i < 10; i++ {
		badReq := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", strings.NewReader(`{"token":"nbt_wrong"}`))
		badReq.Host = "nerv.traly.org"
		badReq.RemoteAddr = "127.0.0.1:52000"
		badReq.Header.Set("CF-Connecting-IP", "198.51.100.88")
		badRec := httptest.NewRecorder()
		mainHandler.ServeHTTP(badRec, badReq)
		if badRec.Code != http.StatusUnauthorized {
			t.Fatalf("第 %d 次错误令牌应返回 401，实际=%d", i+1, badRec.Code)
		}
	}
	blockedReq := httptest.NewRequest(http.MethodPost, "http://nerv-tcb.traly.org/auth/login", strings.NewReader(`{"token":"nbt_wrong"}`))
	blockedReq.Host = "nerv-tcb.traly.org"
	blockedReq.RemoteAddr = "127.0.0.1:52001"
	blockedReq.Header.Set("CF-Connecting-IP", "198.51.100.88")
	blockedRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(blockedRec, blockedReq)
	if blockedRec.Code != http.StatusTooManyRequests || blockedRec.Header().Get("Retry-After") == "" {
		t.Fatalf("同一 IP 触发爆破限流后应返回 429 并附带 Retry-After，实际 code=%d retry=%q",
			blockedRec.Code, blockedRec.Header().Get("Retry-After"))
	}

	// 其他正常用户 IP 不受攻击者 IP 限流影响
	cleanReq := httptest.NewRequest(http.MethodPost, "http://nerv.traly.org/auth/login", bytes.NewReader(loginPayload))
	cleanReq.Host = "nerv.traly.org"
	cleanReq.RemoteAddr = "127.0.0.1:52002"
	cleanReq.Header.Set("CF-Connecting-IP", "203.0.113.77")
	cleanReq.Header.Set("Cf-Visitor", `{"scheme":"https"}`)
	cleanRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(cleanRec, cleanReq)
	if cleanRec.Code != http.StatusOK {
		t.Fatalf("不同 IP 正常登录不应受限，实际 code=%d body=%s", cleanRec.Code, cleanRec.Body.String())
	}
}
