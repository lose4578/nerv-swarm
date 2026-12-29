package pi_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/pi"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestPi_WorkDirHolderSpecAndPermissionEnv(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	workDir := t.TempDir()
	recFile := filepath.Join(t.TempDir(), "pi-rec.json")
	mockBin := filepath.Join(t.TempDir(), "mock-pi")
	script := `#!/bin/sh
exec python3 -u -c '
import os, sys, json
rec = {"pwd": os.getcwd(), "perm": os.environ.get("NERV_PERMISSION_MODE", ""), "args": sys.argv[1:]}
open(os.environ["MOCK_PI_REC_FILE"], "w").write(json.dumps(rec))
for line in sys.stdin:
    pass
' "$@"
`
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	drv := pi.New(pi.WithDefaultBinary(mockBin), pi.WithStateRootDir(t.TempDir()))
	h, res, err := drv.Spawn(ctx, opKey("spawn-pi-wd"), spi.SpawnSpec{
		InstanceID:     "pi-wd-1",
		RunEpoch:       1,
		Binary:         mockBin,
		WorkDir:        workDir,
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		HolderSpec: &holderv1.HolderSpawnSpec{
			Command: mockBin,
			Args:    []string{"--mode", "rpc"},
			WorkDir: "",
			InjectedEnv: map[string]string{
				"MOCK_PI_REC_FILE": recFile,
			},
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, opKey("close-pi-wd"), spi.CloseTerminateOwned)
	}()

	var rec struct {
		PWD  string   `json:"pwd"`
		Perm string   `json:"perm"`
		Args []string `json:"args"`
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		raw, rErr := os.ReadFile(recFile)
		if rErr == nil && json.Unmarshal(raw, &rec) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 mock pi 写入记录超时: %v", rErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	evalWant, _ := filepath.EvalSymlinks(workDir)
	evalGot, _ := filepath.EvalSymlinks(rec.PWD)
	if evalGot != evalWant {
		t.Fatalf("HolderSpec.WorkDir 补写失败: got=%q want=%q", rec.PWD, workDir)
	}
	if rec.Perm != "auto_workspace" {
		t.Fatalf("NERV_PERMISSION_MODE 期望 auto_workspace，实际: %q", rec.Perm)
	}
	if len(rec.Args) != 2 || rec.Args[0] != "--mode" || rec.Args[1] != "rpc" {
		t.Fatalf("Pi 不得伪造额外权限 CLI 参数，实际: %v", rec.Args)
	}
}
