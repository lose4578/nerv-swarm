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
