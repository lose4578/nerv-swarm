package main

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestAllNATSProbes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	outDir := t.TempDir()
	const runID = "test-run"

	if _, err := RunFsyncProbe(ctx, outDir, runID); err != nil {
		t.Fatalf("RunFsyncProbe 失败: %v", err)
	}
	if _, err := RunCASProbe(ctx, outDir, runID); err != nil {
		t.Fatalf("RunCASProbe 失败: %v", err)
	}
	if _, err := RunMirrorPromotionProbe(ctx, outDir, runID); err != nil {
		t.Fatalf("RunMirrorPromotionProbe 失败: %v", err)
	}
	if _, err := RunTruncationDivergenceProbe(ctx, outDir, runID); err != nil {
		t.Fatalf("RunTruncationDivergenceProbe 失败: %v", err)
	}

	for _, name := range []string{
		"sync-interval-fsync.jsonl",
		"expected-last-seq.jsonl",
		"mirror-promotion.jsonl",
		"truncation-divergence.jsonl",
	} {
		fi, err := os.Stat(outDir + "/" + name)
		if err != nil || fi.Size() == 0 {
			t.Fatalf("期望产出非空轨迹文件 %s: err=%v", name, err)
		}
	}
}
