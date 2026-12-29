package antigravity_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/antigravity"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestAntigravity_PermissionFlagsAndProbeModels(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试二进制失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cases := []struct {
		name       string
		mode       nervv1alpha1.PermissionMode
		wantFlag   string
		absentFlag string
	}{
		{
			name:       "READ_ONLY 追加 --sandbox",
			mode:       nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY,
			wantFlag:   "--sandbox",
			absentFlag: "--dangerously-skip-permissions",
		},
		{
			name:       "FULL_AUTO 追加 --dangerously-skip-permissions",
			mode:       nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
			wantFlag:   "--dangerously-skip-permissions",
			absentFlag: "--sandbox",
		},
		{
			name:       "AUTO_WORKSPACE 不追加危险 CLI flag",
			mode:       nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
			absentFlag: "--dangerously-skip-permissions",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recFile := filepath.Join(t.TempDir(), "rec.json")
			drv := antigravity.New(
				antigravity.WithDefaultBinary(exe),
				antigravity.WithStateRootDir(t.TempDir()),
			)
			h, res, err := drv.Spawn(ctx, opKey("spawn-perm-"+tc.mode.String()), spi.SpawnSpec{
				InstanceID:     "agy-perm-" + tc.mode.String(),
				RunEpoch:       1,
				WorkDir:        t.TempDir(),
				PermissionMode: tc.mode,
				ExtraEnv: map[string]string{
					"NERV_MOCK_AGY_HELPER": "1",
					"MOCK_AGY_RECORD_FILE": recFile,
				},
			})
			if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
			}
			defer func() {
				_, _ = drv.Close(context.Background(), h, opKey("close-perm-"+tc.mode.String()), spi.CloseTerminateOwned)
			}()

			raw, err := os.ReadFile(recFile)
			if err != nil {
				t.Fatalf("读取参数记录失败: %v", err)
			}
			var rec agyRecord
			if err := json.Unmarshal(raw, &rec); err != nil {
				t.Fatalf("解析参数记录失败: %v", err)
			}
			if tc.wantFlag != "" && !slices.Contains(rec.Args, tc.wantFlag) {
				t.Fatalf("期望参数含 %q，实际: %v", tc.wantFlag, rec.Args)
			}
			if tc.absentFlag != "" && slices.Contains(rec.Args, tc.absentFlag) {
				t.Fatalf("参数不应包含 %q，实际: %v", tc.absentFlag, rec.Args)
			}
		})
	}

	// ProbeModels 测试：聚类 -low/-medium/-high/-xhigh 后缀
	mockAgy := filepath.Join(t.TempDir(), "agy")
	script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "agy 1.6.4"
  exit 0
fi
if [ "$1" = "models" ]; then
  printf 'gemini-4-neon-high\tGemini Neon (High)\n'
  printf 'gemini-4-neon-xhigh\tGemini Neon (XHigh)\n'
  printf 'gemini-4-neon-low\tGemini Neon (Low)\n'
  printf 'gemini-pro-orchestrator\tOrchestrator (Carbon)\n'
  exit 0
fi
exit 1
`
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cat, err := antigravity.New(antigravity.WithDefaultBinary(mockAgy)).ProbeModels(ctx)
	if err != nil {
		t.Fatalf("ProbeModels 失败: %v", err)
	}
	if !cat.GetInstalled() || cat.GetHarness() != "antigravity" || len(cat.GetModels()) != 2 {
		t.Fatalf("Antigravity ProbeModels 结果不符: %+v", cat)
	}
	if cat.GetModels()[0].GetId() != "gemini-4-neon" ||
		!slices.Equal(cat.GetModels()[0].GetEffortLevels(), []string{"low", "high", "xhigh"}) {
		t.Fatalf("gemini-4-neon 聚类不符: %+v", cat.GetModels()[0])
	}
	if cat.GetModels()[1].GetId() != "gemini-pro-orchestrator" || len(cat.GetModels()[1].GetEffortLevels()) != 0 {
		t.Fatalf("gemini-pro-orchestrator 解析不符: %+v", cat.GetModels()[1])
	}
}
