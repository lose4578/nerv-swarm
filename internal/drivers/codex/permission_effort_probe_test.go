package codex

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestCodex_PermissionModeMapping(t *testing.T) {
	cases := []struct {
		mode         nervv1alpha1.PermissionMode
		wantSandbox  string
		wantApproval string
		wantOK       bool
	}{
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, "", "", false},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, "read-only", "on-request", true},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, "workspace-write", "on-request", true},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, "workspace-write", "never", true},
		{nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, "danger-full-access", "never", true},
	}
	for _, tc := range cases {
		sb, ap, ok := mapCodexPermissionMode(tc.mode)
		if ok != tc.wantOK || sb != tc.wantSandbox || ap != tc.wantApproval {
			t.Fatalf("mode=%v 映射不符: got=(%q,%q,%v) want=(%q,%q,%v)", tc.mode, sb, ap, ok, tc.wantSandbox, tc.wantApproval, tc.wantOK)
		}
	}
}

func TestCodex_PermissionEffortRPCAndDigest(t *testing.T) {
	dir := t.TempDir()
	rpcLog := filepath.Join(dir, "rpc.jsonl")
	fakeBin := filepath.Join(dir, "codex")

	// 轻量 mock codex：校验 args[0:2]==["app-server","--stdio"]，记录 thread/start、thread/resume、turn/start 参数
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "codex-cli 0.180.0"
  exit 0
fi
if [ "$1" != "app-server" ] || [ "$2" != "--stdio" ]; then
  echo "bad args: $*" >&2
  exit 2
fi
exec python3 -u -c '
import sys, json, os
log_path = os.environ["MOCK_CODEX_RPC_LOG"]
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    with open(log_path, "a") as f:
        f.write(line + "\n")
    m = msg.get("method", "")
    mid = msg.get("id")
    if m == "initialize":
        print(json.dumps({"id": mid, "result": {"userAgent": "mock-codex/0.180.0"}}), flush=True)
    elif m in ("thread/start", "thread/resume"):
        tid = msg.get("params", {}).get("threadId", "thr-1")
        print(json.dumps({"id": mid, "result": {"thread": {"id": tid}}}), flush=True)
    elif m == "turn/start":
        print(json.dumps({"id": mid, "result": {"turn": {"id": "turn-1"}}}), flush=True)
        print(json.dumps({"method": "turn/completed", "params": {"threadId": "thr-1", "turn": {"id": "turn-1", "status": "completed"}}}), flush=True)
'
`
	if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
		t.Fatalf("写入 mock codex 失败: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := New(WithStateRootDir(t.TempDir()), WithBinary(fakeBin), WithAddressSpaceChecker(nil))
	opKey := func(id string) *nervv1.OpKey {
		return &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: id}
	}

	h, res, err := drv.Spawn(ctx, opKey("spawn-pe"), spi.SpawnSpec{
		InstanceID:     "codex-pe-1",
		RunEpoch:       1,
		Binary:         fakeBin,
		WorkDir:        dir,
		Model:          "gpt-6.3-astra",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		Effort:         "xhigh",
		ExtraEnv:       map[string]string{"MOCK_CODEX_RPC_LOG": rpcLog},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-pe"), spi.CloseTerminateOwned)
	}()

	// 同 OpKey 不同 PermissionMode/Effort 必须触发语义冲突拒绝（验证纳入 SemanticDigest）
	if _, conflictRes, conflictErr := drv.Spawn(ctx, opKey("spawn-pe"), spi.SpawnSpec{
		InstanceID:     "codex-pe-1",
		RunEpoch:       1,
		Binary:         fakeBin,
		WorkDir:        dir,
		Model:          "gpt-6.3-astra",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
		Effort:         "low",
	}); conflictErr != nil || conflictRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		conflictRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("PermissionMode/Effort 变化时同 OpKey 重放必须返回 IDEMPOTENCY_CONFLICT，实际: res=%+v err=%v", conflictRes, conflictErr)
	}

	subRes, err := drv.SubmitTurn(ctx, h, opKey("turn-pe"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-1",
		Payload:    []byte("hello codex"),
	})
	if err != nil || subRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 失败: res=%+v err=%v", subRes, err)
	}

	// 验证 thread/resume 同样注入 sandbox/approvalPolicy/config
	hRes, rRes, err := drv.Resume(ctx, opKey("resume-pe"), spi.ResumeSpec{
		NativeSessionID: "thr-existing",
		Spawn: spi.SpawnSpec{
			InstanceID:     "codex-pe-res",
			RunEpoch:       1,
			Binary:         fakeBin,
			WorkDir:        dir,
			PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
			Effort:         "medium",
			ExtraEnv:       map[string]string{"MOCK_CODEX_RPC_LOG": rpcLog},
		},
	})
	if err != nil || rRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Resume 失败: res=%+v err=%v", rRes, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), hRes, opKey("close-res"), spi.CloseTerminateOwned)
	}()

	rawLog, err := os.ReadFile(rpcLog)
	if err != nil {
		t.Fatalf("读取 RPC 日志失败: %v", err)
	}
	var gotThreadStart, gotTurnStart, gotThreadResume map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(rawLog)), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		params, _ := m["params"].(map[string]any)
		switch m["method"] {
		case "thread/start":
			gotThreadStart = params
		case "turn/start":
			gotTurnStart = params
		case "thread/resume":
			gotThreadResume = params
		}
	}

	if gotThreadStart["sandbox"] != "workspace-write" || gotThreadStart["approvalPolicy"] != "never" {
		t.Fatalf("thread/start 权限参数不符: %+v", gotThreadStart)
	}
	cfgMap, _ := gotThreadStart["config"].(map[string]any)
	if cfgMap["model_reasoning_effort"] != "xhigh" {
		t.Fatalf("thread/start config.model_reasoning_effort 不符: %+v", gotThreadStart)
	}
	if gotTurnStart["effort"] != "xhigh" {
		t.Fatalf("turn/start 顶层 effort 不符: %+v", gotTurnStart)
	}
	if gotThreadResume["sandbox"] != "read-only" || gotThreadResume["approvalPolicy"] != "on-request" {
		t.Fatalf("thread/resume 权限参数不符: %+v", gotThreadResume)
	}
	resCfg, _ := gotThreadResume["config"].(map[string]any)
	if resCfg["model_reasoning_effort"] != "medium" {
		t.Fatalf("thread/resume config.model_reasoning_effort 不符: %+v", gotThreadResume)
	}
}

func TestCodex_ProbeModelsCacheAndFallback(t *testing.T) {
	// 1. config.toml 顶层解析（遇到子表立即停止，绝不触碰子表）
	tomlData := `
# comment
model = "gpt-6.3-astra"
model_reasoning_effort = "high" # inline comment

[model_providers.custom]
model = "must-not-override"
api_key = "sk-secret"
`
	dm, de := parseCodexConfigDefaults([]byte(tomlData))
	if dm != "gpt-6.3-astra" || de != "high" {
		t.Fatalf("parseCodexConfigDefaults 不符: model=%q effort=%q", dm, de)
	}

	// 2. 优先直读 ~/.codex/models_cache.json（过滤 visibility=="list"）
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	codexDir := filepath.Join(fakeHome, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte(tomlData), 0o600)
	cacheJSON := `{
		"models": [
			{
				"slug": "gpt-6.3-astra",
				"display_name": "GPT-6.3-Astra",
				"visibility": "list",
				"default_reasoning_level": "medium",
				"supported_reasoning_levels": [{"effort": "high"}, {"effort": "low"}, {"effort": "xhigh"}]
			},
			{
				"slug": "hidden-internal",
				"display_name": "Hidden",
				"visibility": "hide",
				"default_reasoning_level": "low",
				"supported_reasoning_levels": [{"effort": "low"}]
			}
		]
	}`
	_ = os.WriteFile(filepath.Join(codexDir, "models_cache.json"), []byte(cacheJSON), 0o600)

	// mock 二进制仅响应 --version；若误走 app-server 会直接退出失败
	mockDir := t.TempDir()
	cacheBin := filepath.Join(mockDir, "codex-cache")
	_ = os.WriteFile(cacheBin, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'codex-cli 0.180.0'; exit 0; fi\nexit 9\n"), 0o755)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	drv := New(WithBinary(cacheBin))
	cat, err := drv.ProbeModels(ctx)
	if err != nil {
		t.Fatalf("缓存路径 ProbeModels 失败: %v", err)
	}
	if !cat.GetInstalled() || cat.GetDefaultModel() != "gpt-6.3-astra" || cat.GetDefaultEffort() != "high" {
		t.Fatalf("缓存探测基础字段不符: %+v", cat)
	}
	if len(cat.GetModels()) != 1 || cat.GetModels()[0].GetId() != "gpt-6.3-astra" ||
		cat.GetModels()[0].GetDefaultEffort() != "medium" ||
		!slices.Equal(cat.GetModels()[0].GetEffortLevels(), []string{"low", "high", "xhigh"}) {
		t.Fatalf("缓存模型解析不符: %+v", cat.GetModels())
	}

	// 3. 缓存缺失时回退瞬启 app-server --stdio 调 model/list(includeHidden=false)
	_ = os.Remove(filepath.Join(codexDir, "models_cache.json"))
	fallbackBin := filepath.Join(mockDir, "codex-fallback")
	fallbackScript := `#!/bin/sh
if [ "$1" = "--version" ]; then echo 'codex-cli 0.180.0'; exit 0; fi
exec python3 -u -c '
import sys, json
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method", "")
    if m == "initialize":
        print(json.dumps({"id": msg["id"], "result": {}}), flush=True)
    elif m == "model/list":
        assert msg["params"]["includeHidden"] is False
        print(json.dumps({"id": msg["id"], "result": {"data": [
            {"id": "gpt-6-luna", "model": "gpt-6-luna", "displayName": "GPT-6-Luna", "hidden": False, "defaultReasoningEffort": "medium", "supportedReasoningEfforts": [{"reasoningEffort": "max"}, {"reasoningEffort": "low"}]},
            {"id": "hidden-m", "model": "hidden-m", "displayName": "Hidden", "hidden": True}
        ]}}), flush=True)
        break
'
`
	_ = os.WriteFile(fallbackBin, []byte(fallbackScript), 0o755)

	drvFallback := New(WithBinary(fallbackBin))
	cat2, err := drvFallback.ProbeModels(ctx)
	if err != nil {
		t.Fatalf("回退 app-server ProbeModels 失败: %v", err)
	}
	if len(cat2.GetModels()) != 1 || cat2.GetModels()[0].GetId() != "gpt-6-luna" ||
		!slices.Equal(cat2.GetModels()[0].GetEffortLevels(), []string{"low", "max"}) {
		t.Fatalf("回退 model/list 解析不符: %+v", cat2.GetModels())
	}

	// 4. 二进制未安装时诚实返回 Installed=false
	catMissing, err := New(WithBinary("nonexistent-codex-xyz")).ProbeModels(ctx)
	if err != nil || catMissing.GetInstalled() || catMissing.GetVersion() != "not-installed" {
		t.Fatalf("未安装探测不符: %+v err=%v", catMissing, err)
	}
}
