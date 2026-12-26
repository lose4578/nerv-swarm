package main

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestHubDRDrill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	outDir := t.TempDir()
	report, err := RunHubDRDrill(ctx, outDir, "test-dr-run")
	if err != nil {
		t.Fatalf("RunHubDRDrill 失败: %v", err)
	}
	if report["outcome"] != "PASS" {
		t.Fatalf("期望 DR 演练结果为 PASS，实际为 %v", report["outcome"])
	}
	fi, err := os.Stat(outDir + "/hub-dr-drill.json")
	if err != nil || fi.Size() == 0 {
		t.Fatalf("期望产出非空 hub-dr-drill.json: err=%v", err)
	}
}
