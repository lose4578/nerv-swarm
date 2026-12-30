package claude

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestClaude_PermissionModeAndEffortArgs(t *testing.T) {
	baseSpec := spi.SpawnSpec{
		InstanceID: "cc-perm-1",
		RunEpoch:   1,
		WorkDir:    "/workspace/demo",
		Model:      "sonnet",
	}

	cases := []struct {
		name         string
		mode         nervv1alpha1.PermissionMode
		effort       string
		wantContains []string
		wantAbsent   []string
	}{
		{
			name:         "UNSPECIFIED 零额外参数",
			mode:         nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED,
			wantContains: []string{"--verbose", "--permission-prompt-tool", "stdio", "--model", "sonnet"},
			wantAbsent:   []string{"--permission-mode", "--dangerously-skip-permissions", "--effort"},
		},
		{
			name:         "READ_ONLY + effort",
			mode:         nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
			effort:       "xhigh",
			wantContains: []string{"--verbose", "--permission-prompt-tool", "stdio", "--effort", "xhigh", "--permission-mode", "default", "--disallowed-tools=Edit,Write,NotebookEdit,ExitPlanMode"},
			wantAbsent:   []string{"--dangerously-skip-permissions", "plan"},
		},
		{
			name:         "ASK 不追加模式参数",
			mode:         nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK,
			effort:       "medium",
			wantContains: []string{"--verbose", "--permission-prompt-tool", "stdio", "--effort", "medium"},
			wantAbsent:   []string{"--permission-mode", "--dangerously-skip-permissions"},
		},
		{
			name:         "AUTO_WORKSPACE 映射 acceptEdits",
			mode:         nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
			wantContains: []string{"--verbose", "--permission-prompt-tool", "stdio", "--permission-mode", "acceptEdits"},
			wantAbsent:   []string{"--dangerously-skip-permissions"},
		},
		{
			name:         "FULL_AUTO 映射 dangerously-skip-permissions",
			mode:         nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
			effort:       "max",
			wantContains: []string{"--verbose", "--permission-prompt-tool", "stdio", "--effort", "max", "--dangerously-skip-permissions"},
			wantAbsent:   []string{"--permission-mode"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec
			spec.PermissionMode = tc.mode
			spec.Effort = tc.effort
			hSpec := buildHolderSpawnSpec(spec, 1, "", "", false)
			args := hSpec.GetArgs()

			for _, want := range tc.wantContains {
				if !slices.Contains(args, want) {
					t.Fatalf("参数缺少 %q: %v", want, args)
				}
			}
			for _, absent := range tc.wantAbsent {
				if slices.Contains(args, absent) {
					t.Fatalf("参数不应包含 %q: %v", absent, args)
				}
			}
		})
	}
}

func TestClaude_ProbeModelsAndZeroEnvLeak(t *testing.T) {
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	claudeDir := filepath.Join(fakeHome, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	const secretVal = "sk-ant-secret-never-leak-999"
	settingsJSON := `{
		"model": "opus",
		"effortLevel": "high",
		"modelSettings": {
			"claude-fable-5-2": {"effortLevel": "xhigh"}
		},
		"env": {
			"ANTHROPIC_API_KEY": "` + secretVal + `"
		}
	}`
	if err := os.WriteFile(filepath.Join(claudeDir, "settings.json"), []byte(settingsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	mockBin := filepath.Join(t.TempDir(), "claude")
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "2.1.358 (Claude Code)"
  exit 0
fi
# 校验必须携带 --safe-mode 与 --verbose
has_safe=0
has_verbose=0
for a in "$@"; do
  [ "$a" = "--safe-mode" ] && has_safe=1
  [ "$a" = "--verbose" ] && has_verbose=1
done
if [ "$has_safe" != "1" ] || [ "$has_verbose" != "1" ]; then
  echo "missing required flags: $*" >&2
  exit 3
fi
exec python3 -u -c '
import sys, json
for line in sys.stdin:
    req = json.loads(line)
    if req.get("type") == "control_request" and req.get("request", {}).get("subtype") == "initialize":
        print(json.dumps({
            "type": "control_response",
            "response": {
                "subtype": "success",
                "request_id": req["request_id"],
                "response": {
                    "models": [
                        {"value": "default", "resolvedModel": "claude-opus-5-6", "displayName": "Default (recommended)", "supportsEffort": True, "supportedEffortLevels": ["low", "medium", "high", "xhigh", "max"]},
                        {"value": "fable", "resolvedModel": "claude-fable-5-2", "displayName": "Fable", "supportsEffort": True, "supportedEffortLevels": ["max", "low", "high", "xhigh", "medium"]}
                    ]
                }
            }
        }), flush=True)
        break
'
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
	if !cat.GetInstalled() || cat.GetDefaultModel() != "opus" || cat.GetDefaultEffort() != "high" {
		t.Fatalf("claude 探测目录基础字段不符: %+v", cat)
	}
	if len(cat.GetModels()) != 2 {
		t.Fatalf("期望 2 个模型，实际: %+v", cat.GetModels())
	}
	if cat.GetModels()[1].GetId() != "fable" ||
		cat.GetModels()[1].GetDefaultEffort() != "xhigh" ||
		!slices.Equal(cat.GetModels()[1].GetEffortLevels(), []string{"low", "medium", "high", "xhigh", "max"}) {
		t.Fatalf("fable 模型或 modelSettings 默认 effort 解析不符: %+v", cat.GetModels()[1])
	}
	if strings.Contains(cat.String(), secretVal) {
		t.Fatal("ProbeModels 严禁泄露 settings.json 中的 env 密钥明文")
	}

	// 未安装场景
	missing, err := New(WithBinary("nonexistent-claude-xyz")).ProbeModels(ctx)
	if err != nil || missing.GetInstalled() || missing.GetVersion() != "not-installed" {
		t.Fatalf("未安装探测不符: %+v err=%v", missing, err)
	}
}
