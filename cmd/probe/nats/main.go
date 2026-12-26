package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

func main() {
	outBase := flag.String("out", "testdata/traces/nats", "轨迹输出根目录")
	runID := flag.String("run-id", "", "运行标识（默认 UTC 时间戳-主机标签）")
	only := flag.String("only", "", "仅运行指定探针：fsync|cas|mirror|truncation（空为全部运行）")
	flag.Parse()

	rid := *runID
	if rid == "" {
		rid = time.Now().UTC().Format("20060102T150405Z") + "-" + runtime.GOOS + "01"
	}
	outDir := filepath.Join(*outBase, server.VERSION, runtime.GOOS+"-"+runtime.GOARCH, rid)
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "创建输出目录失败: %v\n", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	summary := map[string]any{
		"nats_version": server.VERSION,
		"os_arch":      runtime.GOOS + "-" + runtime.GOARCH,
		"run_id":       rid,
		"out_dir":      outDir,
		"results":      map[string]any{},
	}
	results := summary["results"].(map[string]any)

	probes := []struct {
		name string
		fn   func(context.Context, string, string) (map[string]any, error)
	}{
		{"fsync", RunFsyncProbe},
		{"cas", RunCASProbe},
		{"mirror", RunMirrorPromotionProbe},
		{"truncation", RunTruncationDivergenceProbe},
	}

	for _, p := range probes {
		if *only != "" && *only != p.name {
			continue
		}
		res, err := p.fn(ctx, outDir, rid)
		if err != nil {
			fmt.Fprintf(os.Stderr, "探针 [%s] 失败: %v\n", p.name, err)
			os.Exit(1)
		}
		results[p.name] = res
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(summary); err != nil {
		fmt.Fprintf(os.Stderr, "输出汇总失败: %v\n", err)
		os.Exit(1)
	}
}
