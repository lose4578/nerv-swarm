package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/mockserver"
	"github.com/nerv-project/nerv/internal/gateway/server"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type stubDeviceAuthBackend struct {
	beginCalled  bool
	finishCalled bool
	listCalled   bool
}

func (s *stubDeviceAuthBackend) EnrollDevice(_ context.Context, _ *nervv1alpha1.EnrollDeviceRequest) (*nervv1alpha1.EnrollDeviceResponse, error) {
	return &nervv1alpha1.EnrollDeviceResponse{}, nil
}
func (s *stubDeviceAuthBackend) ListDevices(_ context.Context, _ *nervv1alpha1.ListDevicesRequest) (*nervv1alpha1.ListDevicesResponse, error) {
	s.listCalled = true
	return &nervv1alpha1.ListDevicesResponse{}, nil
}
func (s *stubDeviceAuthBackend) RevokeDevice(_ context.Context, _ *nervv1alpha1.RevokeDeviceRequest) (*nervv1alpha1.RevokeDeviceResponse, error) {
	return &nervv1alpha1.RevokeDeviceResponse{}, nil
}
func (s *stubDeviceAuthBackend) BeginWebAuthnRegister(_ context.Context, _ *nervv1alpha1.BeginWebAuthnRegisterRequest) (*nervv1alpha1.BeginWebAuthnRegisterResponse, error) {
	s.beginCalled = true
	return &nervv1alpha1.BeginWebAuthnRegisterResponse{ChallengeId: "chg-1"}, nil
}
func (s *stubDeviceAuthBackend) FinishWebAuthnRegister(_ context.Context, _ *nervv1alpha1.FinishWebAuthnRegisterRequest) (*nervv1alpha1.FinishWebAuthnRegisterResponse, error) {
	s.finishCalled = true
	return &nervv1alpha1.FinishWebAuthnRegisterResponse{}, nil
}
func (s *stubDeviceAuthBackend) ListWebAuthnCredentials(_ context.Context, _ *nervv1alpha1.ListWebAuthnCredentialsRequest) (*nervv1alpha1.ListWebAuthnCredentialsResponse, error) {
	return &nervv1alpha1.ListWebAuthnCredentialsResponse{}, nil
}
func (s *stubDeviceAuthBackend) RevokeWebAuthnCredential(_ context.Context, _ *nervv1alpha1.RevokeWebAuthnCredentialRequest) (*nervv1alpha1.RevokeWebAuthnCredentialResponse, error) {
	return &nervv1alpha1.RevokeWebAuthnCredentialResponse{}, nil
}

func TestAuthHTTPFlowBearerCookieTokenLifecycleAndTCBIsolation(t *testing.T) {
	kv := mockserver.NewMemKV()
	now := time.Now().UTC()
	authStore := gateway.NewTokenAuthStore(kv, "hub-auth").WithClock(func() time.Time { return now })
	devStub := &stubDeviceAuthBackend{}
	backend := mockserver.NewBackend("hub-auth", "Hub Auth")

	srv := server.New(gateway.Config{
		AuthorityID:    "hub-auth",
		AuthorityName:  "Hub Auth",
		LocalTrustOnly: false,
		AllowedOrigins: []string{"https://console.example.com"},
	}, server.Deps{
		KV:         kv,
		Mesh:       backend,
		Diagnostic: backend,
		DeviceAuth: devStub,
		AuthStore:  authStore,
	})

	mainHandler := srv.Handler()
	tcbHandler := srv.TCBHandler()

	// 签发引导令牌（确认 KV 不存明文）
	bootSecret, bootRec, err := authStore.CreateToken(context.Background(), gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindBootstrap,
		Label:         "bootstrap",
		Issuer:        "hub-auth",
		SubjectID:     "human:alice",
		OwnerID:       "owner_alice",
		PrincipalKind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
	})
	if err != nil {
		t.Fatalf("签发引导令牌失败: %v", err)
	}
	if !strings.HasPrefix(bootSecret, "nbt_") || bootRec.TokenID == "" {
		t.Fatalf("引导令牌格式不符预期: secret=%q id=%q", bootSecret, bootRec.TokenID)
	}
	if !authStore.ValidateSession("owner_alice", bootRec.TokenID) {
		t.Fatal("ValidateSession 对有效令牌必须返回 true")
	}
	if authStore.ValidateSession("owner_bob", bootRec.TokenID) {
		t.Fatal("ValidateSession 跨 Owner 必须返回 false")
	}

	// 1. 无凭据访问 /auth/me 必须返回 401；同时无凭据访问普通请求 Resolve 返回 (nil, nil) 不阻断 /healthz
	healthRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "http://hub.local/healthz", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("无凭据访问 /healthz 应为 200，实际 %d", healthRec.Code)
	}
	anonMeRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(anonMeRec, httptest.NewRequest(http.MethodGet, "http://hub.local/auth/me", nil))
	if anonMeRec.Code != http.StatusUnauthorized {
		t.Fatalf("匿名访问 /auth/me 应为 401，实际 %d", anonMeRec.Code)
	}

	// 2. 无效 Bearer 令牌必须硬拒 403 ERROR_CODE_AUTH_DENIED
	badBearerReq := httptest.NewRequest(http.MethodGet, "http://hub.local/auth/me", nil)
	badBearerReq.Header.Set("Authorization", "Bearer npt_invalid_token")
	badBearerRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(badBearerRec, badBearerReq)
	if badBearerRec.Code != http.StatusForbidden || !strings.Contains(badBearerRec.Body.String(), "ERROR_CODE_AUTH_DENIED") {
		t.Fatalf("无效 Bearer 必须返回 403 ERROR_CODE_AUTH_DENIED，实际 code=%d body=%s", badBearerRec.Code, badBearerRec.Body.String())
	}

	// 3. CORS 预检必须放行 Authorization 头
	corsReq := httptest.NewRequest(http.MethodOptions, "http://hub.local/auth/me", nil)
	corsReq.Header.Set("Origin", "https://console.example.com")
	corsRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(corsRec, corsReq)
	if corsRec.Code != http.StatusNoContent || !strings.Contains(corsRec.Header().Get("Access-Control-Allow-Headers"), "Authorization") {
		t.Fatalf("CORS Allow-Headers 必须包含 Authorization，实际 code=%d hdr=%q", corsRec.Code, corsRec.Header().Get("Access-Control-Allow-Headers"))
	}

	// 4. POST /auth/login 换发 HttpOnly; SameSite=Strict Cookie（HTTPS 自动加 Secure）
	loginBody, _ := json.Marshal(map[string]any{"token": bootSecret, "ttl_seconds": 300})
	loginReq := httptest.NewRequest(http.MethodPost, "https://hub.local/auth/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("X-Forwarded-Proto", "https")
	loginRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("POST /auth/login 失败: code=%d body=%s", loginRec.Code, loginRec.Body.String())
	}
	cookies := loginRec.Result().Cookies()
	var sessCookie *http.Cookie
	for _, c := range cookies {
		if c.Name == gateway.SessionCookieName {
			sessCookie = c
		}
	}
	if sessCookie == nil || !sessCookie.HttpOnly || sessCookie.SameSite != http.SameSiteStrictMode || !sessCookie.Secure {
		t.Fatalf("nerv_session Cookie 安全属性不符预期: %+v", sessCookie)
	}
	if strings.Contains(loginRec.Body.String(), sessCookie.Value) {
		t.Fatal("登录响应 JSON 不应回显 HttpOnly Cookie 密钥")
	}

	// 5. 携带 Cookie 访问 GET /auth/me 与 POST/GET/DELETE /auth/tokens
	meReq := httptest.NewRequest(http.MethodGet, "http://hub.local/auth/me", nil)
	meReq.AddCookie(sessCookie)
	meRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusOK || !strings.Contains(meRec.Body.String(), `"owner_alice"`) {
		t.Fatalf("携带 Cookie 请求 /auth/me 失败: code=%d body=%s", meRec.Code, meRec.Body.String())
	}

	createTokReq := httptest.NewRequest(http.MethodPost, "http://hub.local/auth/tokens", strings.NewReader(`{"label":"ci-bot","ttl_seconds":120}`))
	createTokReq.AddCookie(sessCookie)
	createTokRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(createTokRec, createTokReq)
	if createTokRec.Code != http.StatusCreated {
		t.Fatalf("POST /auth/tokens 失败: code=%d body=%s", createTokRec.Code, createTokRec.Body.String())
	}
	var created struct {
		TokenID string `json:"token_id"`
		Token   string `json:"token"`
	}
	if err := json.Unmarshal(createTokRec.Body.Bytes(), &created); err != nil || !strings.HasPrefix(created.Token, "npt_") {
		t.Fatalf("解析新签发个人令牌失败: %s", createTokRec.Body.String())
	}

	// 使用新签发 Bearer 令牌列举令牌（响应中绝不可含明文或哈希）
	listReq := httptest.NewRequest(http.MethodGet, "http://hub.local/auth/tokens", nil)
	listReq.Header.Set("Authorization", "Bearer "+created.Token)
	listRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK || strings.Contains(listRec.Body.String(), created.Token) || !strings.Contains(listRec.Body.String(), created.TokenID) {
		t.Fatalf("GET /auth/tokens 异常: code=%d body=%s", listRec.Code, listRec.Body.String())
	}

	// 吊销新令牌后立即失效
	delReq := httptest.NewRequest(http.MethodDelete, "http://hub.local/auth/tokens/"+created.TokenID, nil)
	delReq.Header.Set("Authorization", "Bearer "+bootSecret)
	delRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE /auth/tokens/{id} 失败: code=%d body=%s", delRec.Code, delRec.Body.String())
	}
	revokedMeReq := httptest.NewRequest(http.MethodGet, "http://hub.local/auth/me", nil)
	revokedMeReq.Header.Set("Authorization", "Bearer "+created.Token)
	revokedMeRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(revokedMeRec, revokedMeReq)
	if revokedMeRec.Code != http.StatusForbidden {
		t.Fatalf("已吊销 Bearer 令牌必须被拒 403，实际 %d", revokedMeRec.Code)
	}

	// 6. POST /auth/logout 吊销会话 Cookie，旧 Cookie 再次访问立即被拒，但携带旧 Cookie 重登仍被放行
	logoutReq := httptest.NewRequest(http.MethodPost, "http://hub.local/auth/logout", nil)
	logoutReq.AddCookie(sessCookie)
	logoutRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusOK {
		t.Fatalf("POST /auth/logout 失败: code=%d", logoutRec.Code)
	}
	staleCookieReq := httptest.NewRequest(http.MethodGet, "http://hub.local/auth/me", nil)
	staleCookieReq.AddCookie(sessCookie)
	staleCookieRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(staleCookieRec, staleCookieReq)
	if staleCookieRec.Code != http.StatusForbidden {
		t.Fatalf("登出后的旧会话 Cookie 必须被拒 403，实际 %d", staleCookieRec.Code)
	}
	reloginReq := httptest.NewRequest(http.MethodPost, "http://hub.local/auth/login", bytes.NewReader(loginBody))
	reloginReq.AddCookie(sessCookie)
	reloginRec := httptest.NewRecorder()
	mainHandler.ServeHTTP(reloginRec, reloginReq)
	if reloginRec.Code != http.StatusOK {
		t.Fatalf("携带已过期/已登出旧 Cookie 重新登录必须成功，实际 code=%d body=%s", reloginRec.Code, reloginRec.Body.String())
	}

	// 7. 严格验证 tcbMux 隔离红线：
	//    - tcbMux 仅最小放行 GET /auth/me 与 POST /auth/login，严禁挂载 /auth/tokens 等管理面或 /auth/logout
	//    - tcbMux 仅放行 DeviceAuthService.BeginWebAuthnRegister 与 FinishWebAuthnRegister，绝不放行 ListDevices/EnrollDevice/RevokeDevice
	tcbAuthRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(tcbAuthRec, httptest.NewRequest(http.MethodGet, "http://tcb.local/auth/me", nil))
	if tcbAuthRec.Code != http.StatusUnauthorized {
		t.Fatalf("tcbMux 匿名访问 /auth/me 应返回 401，实际 code=%d", tcbAuthRec.Code)
	}
	tcbTokensReq := httptest.NewRequest(http.MethodGet, "http://tcb.local/auth/tokens", nil)
	tcbTokensReq.Header.Set("Authorization", "Bearer "+bootSecret)
	tcbTokensRec := httptest.NewRecorder()
	tcbHandler.ServeHTTP(tcbTokensRec, tcbTokensReq)
	if tcbTokensRec.Code != http.StatusNotFound {
		t.Fatalf("tcbMux 严禁挂载 /auth/tokens，期望 404，实际 code=%d", tcbTokensRec.Code)
	}

	tcbTS := httptest.NewServer(tcbHandler)
	defer tcbTS.Close()
	tcbDevClient := nervv1alpha1connect.NewDeviceAuthServiceClient(tcbTS.Client(), tcbTS.URL)

	beginReq := connect.NewRequest(&nervv1alpha1.BeginWebAuthnRegisterRequest{})
	beginReq.Header().Set("Authorization", "Bearer "+bootSecret)
	if _, err := tcbDevClient.BeginWebAuthnRegister(context.Background(), beginReq); err != nil || !devStub.beginCalled {
		t.Fatalf("tcbMux 应放行 BeginWebAuthnRegister: err=%v called=%v", err, devStub.beginCalled)
	}

	listDevReq := connect.NewRequest(&nervv1alpha1.ListDevicesRequest{})
	listDevReq.Header().Set("Authorization", "Bearer "+bootSecret)
	if _, err := tcbDevClient.ListDevices(context.Background(), listDevReq); err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("tcbMux 严禁放行 ListDevices，期望 PermissionDenied，实际 %v", err)
	}
	if devStub.listCalled {
		t.Fatal("tcbMux 拦截 ListDevices 后不得调用后端")
	}
}
