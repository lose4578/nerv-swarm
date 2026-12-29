package sdk_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/sdk"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestSDK_WorkDirPermissionModelEffortInitAndEnv(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. 验证 RunWorkerLoop 将 DownMsg("init") 中的 work_dir/permission_mode/model/effort 注入 TurnContext
	var inBuf, outBuf bytes.Buffer
	writeLine := func(m sdk.DownMsg) {
		raw, _ := json.Marshal(m)
		inBuf.Write(raw)
		inBuf.WriteByte('\n')
	}
	writeLine(sdk.DownMsg{
		Type:           "init",
		InstanceID:     "sdk-init-1",
		RunEpoch:       1,
		WorkDir:        "/workspace/repo",
		PermissionMode: "read_only",
		Model:          "custom-model-v1",
		Effort:         "xhigh",
	})
	writeLine(sdk.DownMsg{
		Type:    "submit_turn",
		TurnID:  "t-1",
		Payload: "inspect",
	})

	captured := make(chan struct {
		wd, pm, mdl, eff string
	}, 1)
	handler := sdk.WorkerHandlerFunc(func(tc *sdk.TurnContext) (string, string) {
		captured <- struct{ wd, pm, mdl, eff string }{
			wd:  tc.WorkDir,
			pm:  tc.PermissionMode,
			mdl: tc.Model,
			eff: tc.Effort,
		}
		return "ok", "completed"
	})

	if err := sdk.RunWorkerLoop(ctx, &inBuf, &outBuf, handler); err != nil {
		t.Fatalf("RunWorkerLoop 失败: %v", err)
	}
	select {
	case got := <-captured:
		if got.wd != "/workspace/repo" || got.pm != "read_only" || got.mdl != "custom-model-v1" || got.eff != "xhigh" {
			t.Fatalf("TurnContext 未收到 init 透传字段: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待 WorkerHandler 执行超时")
	}

	// 2. 验证真实 Driver.Spawn 在 HolderSpec != nil 且 WorkDir=="" 时补写 WorkDir、注入 NERV_PERMISSION_MODE 且 init 帧含全量字段
	workDir := t.TempDir()
	recFile := filepath.Join(t.TempDir(), "sdk-init.json")
	mockWorker := filepath.Join(t.TempDir(), "mock-sdk-worker")
	script := `#!/bin/sh
exec python3 -u -c '
import os, sys, json
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("type") == "init":
        rec = {
            "pwd": os.getcwd(),
            "perm_env": os.environ.get("NERV_PERMISSION_MODE", ""),
            "init": msg,
        }
        open(os.environ["MOCK_SDK_REC_FILE"], "w").write(json.dumps(rec))
        print(json.dumps({"type": "ready", "session_id": "sdk-s-1"}), flush=True)
'
`
	if err := os.WriteFile(mockWorker, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	drv := sdk.New(sdk.WithStateRootDir(t.TempDir()))
	spawnKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-init-fields"}
	h, res, err := drv.Spawn(ctx, spawnKey, spi.SpawnSpec{
		InstanceID:     "sdk-wd-1",
		RunEpoch:       1,
		Binary:         mockWorker,
		WorkDir:        workDir,
		Model:          "my-sdk-model",
		Effort:         "high",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
		HolderSpec: &holderv1.HolderSpawnSpec{
			Command: mockWorker,
			WorkDir: "",
			InjectedEnv: map[string]string{
				"MOCK_SDK_REC_FILE": recFile,
			},
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), h, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw/ag", OpId: "op-sdk-close-fields"}, spi.CloseTerminateOwned)
	}()

	raw, err := os.ReadFile(recFile)
	if err != nil {
		t.Fatalf("读取 mock sdk worker 记录失败: %v", err)
	}
	var rec struct {
		PWD     string      `json:"pwd"`
		PermEnv string      `json:"perm_env"`
		Init    sdk.DownMsg `json:"init"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("解析记录失败: %v", err)
	}
	evalWant, _ := filepath.EvalSymlinks(workDir)
	evalGot, _ := filepath.EvalSymlinks(rec.PWD)
	if evalGot != evalWant {
		t.Fatalf("SDK HolderSpec.WorkDir 补写失败: got=%q want=%q", rec.PWD, workDir)
	}
	if rec.PermEnv != "full_auto" {
		t.Fatalf("NERV_PERMISSION_MODE 期望 full_auto，实际: %q", rec.PermEnv)
	}
	if strings.TrimSpace(rec.Init.WorkDir) != workDir ||
		rec.Init.PermissionMode != "full_auto" ||
		rec.Init.Model != "my-sdk-model" ||
		rec.Init.Effort != "high" {
		t.Fatalf("SDK init 帧字段不符: %+v", rec.Init)
	}
}
