package clitui

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type stubAuthAndDeviceServer struct {
	mu           sync.Mutex
	validTokens  map[string]string // secret -> token_id
	tokenLabels  map[string]string // token_id -> label
	revokedTok   map[string]bool
	devices      map[string]*nervv1alpha1.EnrolledDeviceRecord
	lastAuthHdr  string
	nervv1alpha1connect.UnimplementedDeviceAuthServiceHandler
}

func newStubAuthAndDeviceServer() *stubAuthAndDeviceServer {
	return &stubAuthAndDeviceServer{
		validTokens: map[string]string{
			"nbt_test_bootstrap_secret": "tok_boot_1",
		},
		tokenLabels: map[string]string{
			"tok_boot_1": "bootstrap",
		},
		revokedTok: make(map[string]bool),
		devices:    make(map[string]*nervv1alpha1.EnrolledDeviceRecord),
	}
}

func (s *stubAuthAndDeviceServer) checkAuth(authHeader string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAuthHdr = authHeader
	tok := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	if !strings.HasPrefix(authHeader, "Bearer ") || tok == "" {
		return "", false
	}
	tid, ok := s.validTokens[tok]
	if !ok || s.revokedTok[tid] {
		return "", false
	}
	return tid, true
}

func (s *stubAuthAndDeviceServer) EnrollDevice(_ context.Context, req *connect.Request[nervv1alpha1.EnrollDeviceRequest]) (*connect.Response[nervv1alpha1.EnrollDeviceResponse], error) {
	if _, ok := s.checkAuth(req.Header().Get("Authorization")); !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errText("ERROR_CODE_AUTH_DENIED"))
	}
	sum := sha256.Sum256(req.Msg.GetPublicKey())
	rec := &nervv1alpha1.EnrolledDeviceRecord{
		DeviceId:             req.Msg.GetDeviceId(),
		OwnerId:              "owner_alice",
		NodeId:               req.Msg.GetNodeId(),
		PublicKey:            req.Msg.GetPublicKey(),
		PublicKeyFingerprint: hex.EncodeToString(sum[:]),
		Label:                req.Msg.GetLabel(),
	}
	s.mu.Lock()
	s.devices[rec.DeviceId] = rec
	s.mu.Unlock()
	return connect.NewResponse(&nervv1alpha1.EnrollDeviceResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Device: rec,
	}), nil
}

func (s *stubAuthAndDeviceServer) ListDevices(_ context.Context, req *connect.Request[nervv1alpha1.ListDevicesRequest]) (*connect.Response[nervv1alpha1.ListDevicesResponse], error) {
	if _, ok := s.checkAuth(req.Header().Get("Authorization")); !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errText("ERROR_CODE_AUTH_DENIED"))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*nervv1alpha1.EnrolledDeviceRecord
	for _, d := range s.devices {
		if !req.Msg.GetIncludeRevoked() && d.GetRevoked() {
			continue
		}
		list = append(list, d)
	}
	return connect.NewResponse(&nervv1alpha1.ListDevicesResponse{Devices: list}), nil
}

func (s *stubAuthAndDeviceServer) RevokeDevice(_ context.Context, req *connect.Request[nervv1alpha1.RevokeDeviceRequest]) (*connect.Response[nervv1alpha1.RevokeDeviceResponse], error) {
	if _, ok := s.checkAuth(req.Header().Get("Authorization")); !ok {
		return nil, connect.NewError(connect.CodePermissionDenied, errText("ERROR_CODE_AUTH_DENIED"))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.devices[req.Msg.GetDeviceId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errText("not found"))
	}
	d.Revoked = true
	return connect.NewResponse(&nervv1alpha1.RevokeDeviceResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Device: d,
	}), nil
}

type errText string

func (e errText) Error() string { return string(e) }

func (s *stubAuthAndDeviceServer) serveAuthHTTP(mux *http.ServeMux) {
	mux.HandleFunc("/auth/me", func(w http.ResponseWriter, r *http.Request) {
		tid, ok := s.checkAuth(r.Header.Get("Authorization"))
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "ERROR_CODE_AUTH_DENIED", "message": "无效令牌"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"authenticated": true,
			"authority_id":  "hub-cli",
			"authority_name": "CLI Test Hub",
			"token_id":      tid,
			"principal": map[string]string{
				"issuer":     "hub-cli",
				"subject_id": "human:alice",
				"owner_id":   "owner_alice",
				"kind":       "PRINCIPAL_KIND_HUMAN",
			},
		})
	})
	mux.HandleFunc("/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		tid, ok := s.checkAuth(r.Header.Get("Authorization"))
		if ok {
			s.mu.Lock()
			s.revokedTok[tid] = true
			s.mu.Unlock()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"logged_out": true})
	})
	mux.HandleFunc("/auth/tokens", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := s.checkAuth(r.Header.Get("Authorization")); !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.Method {
		case http.MethodPost:
			var req struct {
				Label string `json:"label"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			s.mu.Lock()
			s.validTokens["npt_created_secret_1"] = "tok_api_1"
			s.tokenLabels["tok_api_1"] = req.Label
			s.mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token_id":   "tok_api_1",
				"token":      "npt_created_secret_1",
				"kind":       "api",
				"label":      req.Label,
				"owner_id":   "owner_alice",
				"subject_id": "human:alice",
			})
		case http.MethodGet:
			s.mu.Lock()
			var list []map[string]any
			for _, tid := range s.validTokens {
				list = append(list, map[string]any{
					"token_id": tid,
					"kind":     "api",
					"label":    s.tokenLabels[tid],
					"owner_id": "owner_alice",
					"revoked":  s.revokedTok[tid],
				})
			}
			s.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"tokens": list})
		}
	})
	mux.HandleFunc("/auth/tokens/", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := s.checkAuth(r.Header.Get("Authorization")); !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		tid := strings.TrimPrefix(r.URL.Path, "/auth/tokens/")
		s.mu.Lock()
		s.revokedTok[tid] = true
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"revoked": true, "token_id": tid})
	})
}

func TestCLIAuthCredentialsAndDeviceEnrollFlow(t *testing.T) {
	t.Setenv("NERV_TOKEN", "")
	stub := newStubAuthAndDeviceServer()
	mux := http.NewServeMux()
	stub.serveAuthHTTP(mux)
	mux.Handle(nervv1alpha1connect.NewDeviceAuthServiceHandler(stub))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	homeDir := t.TempDir()
	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := NewApp(IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
		app.HTTPClient = ts.Client()
		full := append([]string{"--endpoint", ts.URL, "--json"}, args...)
		code := app.Run(context.Background(), full)
		return code, out.String(), errBuf.String()
	}

	// 1. 未登录时 whoami 必须返回 ExitPolicyDenied
	if code, _, _ := run("auth", "whoami", "--home", homeDir); code != ExitPolicyDenied {
		t.Fatalf("未登录 auth whoami 期望 ExitPolicyDenied(%d)，实际 %d", ExitPolicyDenied, code)
	}

	// 2. auth login 验证令牌并 0600 落盘 ~/.nerv/credentials.json
	code, out, errOut := run("auth", "login", "--token", "nbt_test_bootstrap_secret", "--home", homeDir)
	if code != ExitOK {
		t.Fatalf("auth login 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	if strings.Contains(out, "nbt_test_bootstrap_secret") {
		t.Fatal("auth login 输出不应泄露明文令牌")
	}
	credPath := filepath.Join(homeDir, ".nerv", "credentials.json")
	info, err := os.Stat(credPath)
	if err != nil {
		t.Fatalf("缺少 credentials.json: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("credentials.json 权限必须为 0600，实际 %o", perm)
	}

	// 3. auth whoami 自动读取 credentials.json 注入 Authorization: Bearer
	code, out, errOut = run("auth", "whoami", "--home", homeDir)
	if code != ExitOK || !strings.Contains(out, `"owner_alice"`) {
		t.Fatalf("auth whoami 失败: code=%d err=%s out=%s", code, errOut, out)
	}

	// 4. auth token create | list | revoke
	code, out, errOut = run("auth", "token", "create", "--label", "laptop", "--home", homeDir)
	if code != ExitOK || !strings.Contains(out, "npt_created_secret_1") {
		t.Fatalf("auth token create 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	code, out, errOut = run("auth", "token", "list", "--home", homeDir)
	if code != ExitOK || !strings.Contains(out, "tok_api_1") {
		t.Fatalf("auth token list 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	code, out, errOut = run("auth", "token", "revoke", "tok_api_1", "--home", homeDir)
	if code != ExitOK || !strings.Contains(out, `"revoked": true`) {
		t.Fatalf("auth token revoke 失败: code=%d err=%s out=%s", code, errOut, out)
	}

	// 5. device init -> device enroll（自动注入 Bearer）-> device list -> device revoke
	if code, _, errOut := run("device", "init", "--device-id", "dev-cli-1", "--home", homeDir); code != ExitOK {
		t.Fatalf("device init 失败: code=%d err=%s", code, errOut)
	}
	code, out, errOut = run("device", "enroll", "--home", homeDir, "--label", "MacBook", "--node-id", "node-laptop")
	if code != ExitOK || !strings.Contains(out, "dev-cli-1") {
		t.Fatalf("device enroll 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	if stub.lastAuthHdr != "Bearer nbt_test_bootstrap_secret" {
		t.Fatalf("ConnectRPC 必须自动注入 Authorization: Bearer，实际 %q", stub.lastAuthHdr)
	}
	code, out, errOut = run("device", "list", "--home", homeDir)
	if code != ExitOK || !strings.Contains(out, "dev-cli-1") {
		t.Fatalf("device list 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	code, out, errOut = run("device", "revoke", "dev-cli-1", "--reason", "lost", "--home", homeDir)
	if code != ExitOK {
		t.Fatalf("device revoke 失败: code=%d err=%s out=%s", code, errOut, out)
	}
	var revResp struct {
		Device struct {
			DeviceID string `json:"device_id"`
			Revoked  bool   `json:"revoked"`
		} `json:"device"`
	}
	if err := json.Unmarshal([]byte(out), &revResp); err != nil || !revResp.Device.Revoked || revResp.Device.DeviceID != "dev-cli-1" {
		t.Fatalf("device revoke JSON 响应不符预期: err=%v out=%s", err, out)
	}
	code, out, errOut = run("device", "list", "--home", homeDir)
	if code != ExitOK || strings.Contains(out, "dev-cli-1") {
		t.Fatalf("吊销后默认 device list 不应再显示已吊销设备: code=%d err=%s out=%s", code, errOut, out)
	}

	// 6. auth logout 清除本地凭据，随后 whoami 失败；设置 NERV_TOKEN 后恢复认证
	code, _, errOut = run("auth", "logout", "--home", homeDir)
	if code != ExitOK {
		t.Fatalf("auth logout 失败: code=%d err=%s", code, errOut)
	}
	if code, _, _ := run("auth", "whoami", "--home", homeDir); code != ExitPolicyDenied {
		t.Fatalf("logout 后 auth whoami 应返回 ExitPolicyDenied(%d)，实际 %d", ExitPolicyDenied, code)
	}
	t.Setenv("NERV_TOKEN", "nbt_test_bootstrap_secret")
	if code, out, errOut := run("auth", "whoami", "--home", homeDir); code != ExitOK || !strings.Contains(out, `"owner_alice"`) {
		t.Fatalf("NERV_TOKEN 环境变量应自动生效: code=%d err=%s out=%s", code, errOut, out)
	}
}

type multiHubStub struct {
	issuer        string
	subject       string
	owner         string
	token         string
	requireAuth   bool
	mu            sync.Mutex
	lastAuth      string
	lastIssuer    string
	lastSubject   string
	lastOwner     string
	lastScopeRef  string
	nervv1connect.UnimplementedSwarmServiceHandler
	nervv1connect.UnimplementedCollabServiceHandler
	nervv1connect.UnimplementedDiagnosticServiceHandler
}

func (s *multiHubStub) record(h http.Header) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAuth = h.Get("Authorization")
	s.lastIssuer = h.Get(HeaderIssuer)
	s.lastSubject = h.Get(HeaderSubject)
	s.lastOwner = h.Get(HeaderOwner)
	if !s.requireAuth {
		return true
	}
	return s.lastAuth == "Bearer "+s.token
}

func (s *multiHubStub) ListSwarms(_ context.Context, req *connect.Request[nervv1.ListSwarmsRequest]) (*connect.Response[nervv1.ListSwarmsResponse], error) {
	if !s.record(req.Header()) {
		return nil, connect.NewError(connect.CodePermissionDenied, errText("ERROR_CODE_AUTH_DENIED"))
	}
	return connect.NewResponse(&nervv1.ListSwarmsResponse{
		Swarms: []*nervv1.Swarm{{SwarmId: "sw-" + s.issuer, ProjectId: "demo"}},
	}), nil
}

func (s *multiHubStub) ReadMessages(_ context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
	if !s.record(req.Header()) {
		return nil, connect.NewError(connect.CodePermissionDenied, errText("ERROR_CODE_AUTH_DENIED"))
	}
	s.mu.Lock()
	s.lastScopeRef = req.Msg.GetScopeRef()
	s.mu.Unlock()
	return connect.NewResponse(&nervv1.ReadMessagesResponse{}), nil
}

func (s *multiHubStub) GetCapabilities(_ context.Context, req *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	s.record(req.Header())
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion: "nerv/1",
		AuthorityId:     s.issuer,
		AuthorityName:   "Hub " + s.issuer,
	}), nil
}

func newMultiHubTestServer(t *testing.T, stub *multiHubStub) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/me", func(w http.ResponseWriter, r *http.Request) {
		if !stub.record(r.Header) {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "ERROR_CODE_AUTH_DENIED", "message": "无效令牌"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"authenticated": true,
			"authority_id":  stub.issuer,
			"authority_name": "Hub " + stub.issuer,
			"principal": map[string]string{
				"issuer":     stub.issuer,
				"subject_id": stub.subject,
				"owner_id":   stub.owner,
				"kind":       "PRINCIPAL_KIND_HUMAN",
			},
		})
	})
	mux.Handle(nervv1connect.NewSwarmServiceHandler(stub))
	mux.Handle(nervv1connect.NewCollabServiceHandler(stub))
	mux.Handle(nervv1connect.NewDiagnosticServiceHandler(stub))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return ts
}

func TestCredentialsCurrentEndpointFallbackAndPrecedence(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("NERV_ENDPOINT", "")
	t.Setenv("NERV_ISSUER", "")
	t.Setenv("NERV_SUBJECT", "")
	t.Setenv("NERV_OWNER", "")
	t.Setenv("NERV_TOKEN", "")

	hubA := &multiHubStub{issuer: "hub-a", subject: "owner_a", owner: "owner_a", token: "tok-a", requireAuth: true}
	hubB := &multiHubStub{issuer: "hub-b", subject: "owner_b", owner: "owner_b", token: "tok-b", requireAuth: true}
	hubC := &multiHubStub{issuer: "hub-c", requireAuth: false}
	tsA := newMultiHubTestServer(t, hubA)
	tsB := newMultiHubTestServer(t, hubB)
	tsC := newMultiHubTestServer(t, hubC)

	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		app := NewApp(IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
		app.HTTPClient = &http.Client{Transport: &http.Transport{}}
		code := app.Run(context.Background(), append([]string{"--json"}, args...))
		return code, out.String(), errBuf.String()
	}

	// 1. 先登录 hubB 再登录 hubA，使 current_endpoint 指向 hubA
	if code, _, errOut := run("auth", "login", "--endpoint", tsB.URL, "--token", "tok-b"); code != ExitOK {
		t.Fatalf("登录 hubB 失败: code=%d err=%s", code, errOut)
	}
	if code, _, errOut := run("auth", "login", "--endpoint", tsA.URL, "--token", "tok-a"); code != ExitOK {
		t.Fatalf("登录 hubA 失败: code=%d err=%s", code, errOut)
	}

	// 2. 不传 --endpoint / NERV_ENDPOINT 时，swarm list 与 chat 均自动回退到 current_endpoint (hubA) 及其 issuer/token
	code, out, errOut := run("swarm", "list")
	if code != ExitOK || !strings.Contains(out, `"sw-hub-a"`) {
		t.Fatalf("无 --endpoint 时应自动使用 current_endpoint(hubA): code=%d out=%s err=%s", code, out, errOut)
	}
	if hubA.lastIssuer != "hub-a" || hubA.lastOwner != "owner_a" || hubA.lastSubject != "owner_a" || hubA.lastAuth != "Bearer tok-a" {
		t.Fatalf("hubA 收到身份头异常: issuer=%q subject=%q owner=%q auth=%q", hubA.lastIssuer, hubA.lastSubject, hubA.lastOwner, hubA.lastAuth)
	}

	code, _, errOut = run("chat", "sw-1", "read")
	if code != ExitOK || hubA.lastScopeRef != "board://hub-a/sw-1/1" {
		t.Fatalf("chat 简写应使用已登录 issuer(hub-a): code=%d scope=%q err=%s", code, hubA.lastScopeRef, errOut)
	}

	// 3. 显式 --endpoint 切换到 hubB（前置或后置均可），应匹配 hubB 凭据而不泄漏 hubA 的 issuer
	for _, argv := range [][]string{
		{"--endpoint", tsB.URL, "swarm", "list"},
		{"swarm", "list", "--endpoint", tsB.URL},
	} {
		code, out, errOut = run(argv...)
		if code != ExitOK || !strings.Contains(out, `"sw-hub-b"`) {
			t.Fatalf("显式切换 hubB 失败 (%v): code=%d out=%s err=%s", argv, code, out, errOut)
		}
		if hubB.lastIssuer != "hub-b" || hubB.lastOwner != "owner_b" || hubB.lastAuth != "Bearer tok-b" {
			t.Fatalf("hubB 身份头不应受 hubA 污染 (%v): issuer=%q owner=%q auth=%q", argv, hubB.lastIssuer, hubB.lastOwner, hubB.lastAuth)
		}
	}

	// 4. 显式指向未登录端点 hubC 时，issuer 回落为 local 且不附带其他端点令牌
	code, _, errOut = run("--endpoint", tsC.URL, "swarm", "list")
	if code != ExitOK {
		t.Fatalf("访问未登录端点 hubC 失败: code=%d err=%s", code, errOut)
	}
	if hubC.lastIssuer != "local" || hubC.lastAuth != "" {
		t.Fatalf("未登录端点不应继承 current_endpoint 身份: issuer=%q auth=%q", hubC.lastIssuer, hubC.lastAuth)
	}

	// 5. NERV_ENDPOINT 环境变量优先级高于 credentials.json current_endpoint
	t.Setenv("NERV_ENDPOINT", tsB.URL)
	code, out, errOut = run("swarm", "list")
	if code != ExitOK || !strings.Contains(out, `"sw-hub-b"`) || hubB.lastIssuer != "hub-b" {
		t.Fatalf("NERV_ENDPOINT 应覆盖 current_endpoint: code=%d out=%s issuer=%q err=%s", code, out, hubB.lastIssuer, errOut)
	}
	t.Setenv("NERV_ENDPOINT", "")

	// 6. nervctl up 在未显式指定端点时必须始终探测本机 UDS，绝不误把远端 current_endpoint 当成本机 standalone
	code, out, errOut = run("up", "--no-spawn")
	if code != ExitUnknown || !strings.Contains(errOut, "nervd.sock") {
		t.Fatalf("nervctl up 无端点时应探测本机 UDS 而非远端 hubA: code=%d out=%s err=%s", code, out, errOut)
	}

	// 7. 无 --endpoint 执行 auth logout 应注销 current_endpoint (hubA) 并恢复默认本机 UDS
	code, out, errOut = run("auth", "logout")
	if code != ExitOK || !strings.Contains(out, tsA.URL) {
		t.Fatalf("无 --endpoint auth logout 应注销 current_endpoint: code=%d out=%s err=%s", code, out, errOut)
	}
	if got := DefaultGlobalConfig().Endpoint; !strings.HasPrefix(got, "unix://") {
		t.Fatalf("logout 后默认端点应回退为本机 UDS，实际 %q", got)
	}
}
