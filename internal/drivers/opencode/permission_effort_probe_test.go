package opencode

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestOpenCode_PermissionConfigAndEffortVariant(t *testing.T) {
	// 1. 即使 McpEndpointURL == ""，只要 PermissionMode != UNSPECIFIED 也必须写入 OPENCODE_CONFIG_CONTENT["permission"]
	cases := []struct {
		mode     nervv1alpha1.PermissionMode
		wantPerm map[string]string
	}{
		{
			mode:     nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
			wantPerm: map[string]string{"*": "deny", "read": "allow", "glob": "allow", "grep": "allow", "list": "allow"},
		},
		{
			mode:     nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK,
			wantPerm: map[string]string{"*": "ask", "read": "allow", "glob": "allow", "grep": "allow", "list": "allow"},
		},
		{
			mode:     nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
			wantPerm: map[string]string{"*": "allow", "external_directory": "ask"},
		},
		{
			mode:     nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
			wantPerm: map[string]string{"*": "allow", "external_directory": "allow"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.mode.String(), func(t *testing.T) {
			env, err := buildIsolatedEnv([]string{"PATH=/usr/bin"}, t.TempDir(), spi.SpawnSpec{
				InstanceID:     "oc-perm-1",
				PermissionMode: tc.mode,
			}, 210000)
			if err != nil {
				t.Fatalf("buildIsolatedEnv 失败: %v", err)
			}
			rawCfg := ""
			for _, kv := range env {
				if k, v, ok := strings.Cut(kv, "="); ok && k == "OPENCODE_CONFIG_CONTENT" {
					rawCfg = v
				}
			}
			if rawCfg == "" {
				t.Fatal("McpEndpointURL 为空但 PermissionMode 非 UNSPECIFIED 时必须写入 OPENCODE_CONFIG_CONTENT")
			}
			var parsed struct {
				Permission map[string]string `json:"permission"`
			}
			if err := json.Unmarshal([]byte(rawCfg), &parsed); err != nil {
				t.Fatalf("解析 OPENCODE_CONFIG_CONTENT 失败: %v", err)
			}
			if len(parsed.Permission) != len(tc.wantPerm) {
				t.Fatalf("permission 映射长度不符: got=%+v want=%+v", parsed.Permission, tc.wantPerm)
			}
			for k, want := range tc.wantPerm {
				if parsed.Permission[k] != want {
					t.Fatalf("permission[%q] 不符: got=%q want=%q", k, parsed.Permission[k], want)
				}
			}
		})
	}

	// UNSPECIFIED + 无 MCP 不应写入 OPENCODE_CONFIG_CONTENT
	envDefault, err := buildIsolatedEnv([]string{"PATH=/usr/bin"}, t.TempDir(), spi.SpawnSpec{InstanceID: "oc-def"}, 210000)
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range envDefault {
		if strings.HasPrefix(kv, "OPENCODE_CONFIG_CONTENT=") {
			t.Fatalf("UNSPECIFIED 且无 MCP 时不应写入 OPENCODE_CONFIG_CONTENT: %s", kv)
		}
	}

	// 2. 验证 promptAsyncRequest 透传 Variant（Effort）
	var mu sync.Mutex
	var gotPrompt promptAsyncRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/global/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"healthy":true,"version":"1.1.51"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/session":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ses_variant_1"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/event":
			w.Header().Set("Content-Type", "text/event-stream")
			if fl, ok := w.(http.Flusher); ok {
				_, _ = w.Write([]byte(": ready\n\n"))
				fl.Flush()
			}
			<-r.Context().Done()
		case r.Method == http.MethodPost && r.URL.Path == "/session/ses_variant_1/prompt_async":
			var req promptAsyncRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			gotPrompt = req
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"msg_srv_1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := New(WithEndpoint(srv.URL))
	okKey := func(id string) *nervv1.OpKey {
		return &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: id}
	}
	h, res, err := drv.Spawn(ctx, okKey("spawn-var"), spi.SpawnSpec{
		InstanceID: "oc-var-1",
		RunEpoch:   1,
		Model:      "opencode/big-pickle",
		Effort:     "high",
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, okKey("close-var"), spi.CloseDetach)
	}()

	subRes, err := drv.SubmitTurn(ctx, h, okKey("turn-var"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-var",
		Payload:    []byte("ping"),
	})
	if err != nil || subRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: res=%+v err=%v", subRes, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPrompt.Variant != "high" {
		t.Fatalf("prompt_async 必须透传 variant=\"high\"，实际: %+v", gotPrompt)
	}
	if gotPrompt.Model == nil || gotPrompt.Model.ProviderID != "opencode" || gotPrompt.Model.ModelID != "big-pickle" {
		t.Fatalf("prompt_async model 不符: %+v", gotPrompt.Model)
	}
}

func TestOpenCode_ProbeModelsIsolationAndParsing(t *testing.T) {
	fakeHome := t.TempDir()
	keepData := filepath.Join(fakeHome, "keep-data")
	keepCache := filepath.Join(fakeHome, "keep-cache")
	userCfgDir := filepath.Join(fakeHome, ".config", "opencode")
	if err := os.MkdirAll(userCfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	userCfg := `{
		"model": "opencode/big-pickle",
		"plugin": ["moshi-hooks.ts"],
		"provider": {"custom": {"options": {"apiKey": "sk-never-return"}}}
	}`
	if err := os.WriteFile(filepath.Join(userCfgDir, "opencode.json"), []byte(userCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("HOME", fakeHome)
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("OPENCODE_CONFIG_DIR", "")
	t.Setenv("XDG_DATA_HOME", keepData)
	t.Setenv("XDG_CACHE_HOME", keepCache)
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:17846")

	mockBin := filepath.Join(t.TempDir(), "opencode")
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.1.51"
  exit 0
fi
exec python3 -u -c '
import os, json, sys
assert not os.environ.get("ALL_PROXY"), "socks5 proxy must be stripped"
assert os.environ.get("XDG_DATA_HOME") == sys.argv[1], "XDG_DATA_HOME must be preserved"
assert os.environ.get("XDG_CACHE_HOME") == sys.argv[2], "XDG_CACHE_HOME must be preserved"
cfg_path = os.path.join(os.environ["OPENCODE_CONFIG_DIR"], "opencode.json")
cfg = json.load(open(cfg_path))
assert "plugin" not in cfg, "plugin key must be stripped to prevent crash"
print("opencode/big-pickle")
print(json.dumps({
    "id": "big-pickle",
    "providerID": "opencode",
    "name": "Big Pickle",
    "headers": {"Authorization": "Bearer sk-never-return"},
    "variants": {"high": {"reasoningEffort": "high"}, "low": {"reasoningEffort": "low"}, "medium": {"reasoningEffort": "medium"}}
}))
print("anthropic/claude-sonnet-5")
print(json.dumps({
    "id": "claude-sonnet-5",
    "providerID": "anthropic",
    "name": "Claude Sonnet 5",
    "variants": {}
}))
' "` + keepData + `" "` + keepCache + `"
`
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cat, err := New(WithBinary(mockBin)).ProbeModels(ctx)
	if err != nil {
		t.Fatalf("ProbeModels 失败: %v", err)
	}
	if !cat.GetInstalled() || cat.GetVersion() != "1.1.51" || cat.GetDefaultModel() != "opencode/big-pickle" {
		t.Fatalf("opencode 探测基础字段不符: %+v", cat)
	}
	if len(cat.GetModels()) != 2 {
		t.Fatalf("期望 2 个模型，实际: %+v", cat.GetModels())
	}
	if cat.GetModels()[0].GetId() != "opencode/big-pickle" ||
		cat.GetModels()[0].GetProvider() != "opencode" ||
		!slices.Equal(cat.GetModels()[0].GetEffortLevels(), []string{"low", "medium", "high"}) {
		t.Fatalf("opencode/big-pickle 解析不符: %+v", cat.GetModels()[0])
	}
	if cat.GetModels()[1].GetId() != "anthropic/claude-sonnet-5" || len(cat.GetModels()[1].GetEffortLevels()) != 0 {
		t.Fatalf("anthropic/claude-sonnet-5 解析不符: %+v", cat.GetModels()[1])
	}
	if strings.Contains(cat.String(), "sk-never-return") {
		t.Fatal("ProbeModels 严禁泄露任何 API Key 或请求头凭据")
	}

	missing, err := New(WithBinary("nonexistent-opencode-xyz")).ProbeModels(ctx)
	if err != nil || missing.GetInstalled() || missing.GetVersion() != "not-installed" {
		t.Fatalf("未安装探测不符: %+v err=%v", missing, err)
	}
}
