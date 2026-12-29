package acp_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/acp"
)

func TestACP_ProbeModelsAgyAndCustom(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. 当目标二进制为 agy 时复用 acpclient.ProbeAgyModels 聚类基础模型与 effort_levels
	agyBin := filepath.Join(t.TempDir(), "agy")
	agyScript := `#!/bin/sh
if [ "$1" = "--version" ]; then echo "agy 1.6.4"; exit 0; fi
if [ "$1" = "models" ]; then
  printf 'claude-opus-5-5-high\tClaude Opus 5.5 (High)\n'
  printf 'claude-opus-5-5-low\tClaude Opus 5.5 (Low)\n'
  exit 0
fi
exit 1
`
	if err := os.WriteFile(agyBin, []byte(agyScript), 0o755); err != nil {
		t.Fatal(err)
	}

	cat, err := acp.New(acp.WithDefaultBinary(agyBin)).ProbeModels(ctx)
	if err != nil {
		t.Fatalf("ACP(agy) ProbeModels 失败: %v", err)
	}
	if !cat.GetInstalled() || cat.GetHarness() != "acp" || len(cat.GetModels()) != 1 {
		t.Fatalf("ACP(agy) 探测结果不符: %+v", cat)
	}
	if cat.GetModels()[0].GetId() != "claude-opus-5-5" ||
		!slices.Equal(cat.GetModels()[0].GetEffortLevels(), []string{"low", "high"}) {
		t.Fatalf("ACP(agy) 模型聚类不符: %+v", cat.GetModels()[0])
	}

	// 2. 非 agy 的自定义 ACP 二进制诚实探测安装态并返回空模型列表
	customBin := filepath.Join(t.TempDir(), "codex-acp")
	if err := os.WriteFile(customBin, []byte("#!/bin/sh\necho 'codex-acp 0.1.0'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	catCustom, err := acp.New(acp.WithDefaultBinary(customBin)).ProbeModels(ctx)
	if err != nil || !catCustom.GetInstalled() || len(catCustom.GetModels()) != 0 {
		t.Fatalf("自定义 ACP 二进制应返回 Installed=true 且空模型列表: %+v err=%v", catCustom, err)
	}
}
