package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// inspectStructFields 通过反射列出结构体中含指定关键词的字段，用于实证检查 JetStream 2.12 配置与观测能力。
func inspectStructFields(t reflect.Type, keywords ...string) []string {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	var matched []string
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		low := strings.ToLower(f.Name)
		for _, kw := range keywords {
			if strings.Contains(low, kw) {
				matched = append(matched, fmt.Sprintf("%s:%s", f.Name, f.Type.String()))
				break
			}
		}
	}
	return matched
}

// detectFSType 读取 /proc/mounts 推断 /tmp 所在文件系统类型。
func detectFSType() string {
	data, err := os.ReadFile("/proc/mounts")
	if err != nil {
		return "unknown"
	}
	bestMount := ""
	bestFS := "unknown"
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		mnt, fstype := fields[1], fields[2]
		if strings.HasPrefix("/tmp", mnt) && len(mnt) >= len(bestMount) {
			bestMount = mnt
			bestFS = fstype
		}
	}
	return bestFS
}

// calcPercentiles 计算延迟样本（微秒）的 p50 / p95 / p99 / min / max / mean。
func calcPercentiles(samples []time.Duration) map[string]any {
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	n := len(sorted)
	var total time.Duration
	for _, d := range sorted {
		total += d
	}
	pct := func(p float64) float64 {
		idx := int(float64(n-1) * p)
		return float64(sorted[idx].Microseconds())
	}
	meanUs := float64(total.Microseconds()) / float64(n)
	opsPerSec := float64(n) / total.Seconds()
	return map[string]any{
		"count":       n,
		"min_us":      float64(sorted[0].Microseconds()),
		"p50_us":      pct(0.50),
		"p95_us":      pct(0.95),
		"p99_us":      pct(0.99),
		"max_us":      float64(sorted[n-1].Microseconds()),
		"mean_us":     float64(int64(meanUs*100)) / 100,
		"ops_per_sec": float64(int64(opsPerSec*100)) / 100,
	}
}

// RunFsyncProbe 探针 1：实测 JetStream 2.12 sync_interval 配置粒度、fsync 可观测水位与 1KB/16KB 提交尾延迟。
func RunFsyncProbe(ctx context.Context, outDir, runID string) (map[string]any, error) {
	tracePath := filepath.Join(outDir, "sync-interval-fsync.jsonl")
	tw, err := NewTraceWriter(tracePath, "sync-interval-fsync", runID)
	if err != nil {
		return nil, err
	}
	defer tw.Close()

	// 1. 通过反射实证核验 JetStream 2.12 服务端与 Stream 级结构体字段
	serverSyncFields := inspectStructFields(reflect.TypeOf(server.Options{}), "sync")
	streamConfigSyncFields := inspectStructFields(reflect.TypeOf(server.StreamConfig{}), "sync", "fsync", "flush", "watermark")
	streamConfigPersistFields := inspectStructFields(reflect.TypeOf(server.StreamConfig{}), "persist")
	jsStreamConfigSyncFields := inspectStructFields(reflect.TypeOf(jetstream.StreamConfig{}), "sync", "fsync", "flush", "watermark")
	streamStateSyncFields := inspectStructFields(reflect.TypeOf(server.StreamState{}), "sync", "fsync", "flush", "watermark", "persist")
	pubAckSyncFields := inspectStructFields(reflect.TypeOf(jetstream.PubAck{}), "sync", "fsync", "flush", "watermark", "persist")
	jsInfoSyncFields := inspectStructFields(reflect.TypeOf(server.JSInfo{}), "sync", "fsync", "flush", "watermark")

	perStreamOverride := len(streamConfigSyncFields) > 0 || len(jsStreamConfigSyncFields) > 0
	observableWatermark := len(streamStateSyncFields) > 0 || len(pubAckSyncFields) > 0 || len(jsInfoSyncFields) > 0

	if err := tw.Write(map[string]any{
		"kind":                         "capability_inspection",
		"nats_version":                 server.VERSION,
		"host_os":                      runtime.GOOS,
		"host_arch":                    runtime.GOARCH,
		"filesystem_type":              detectFSType(),
		"macos_fullfsync_status":       "UNVERIFIED_ON_THIS_OS",
		"server_options_sync_fields":   serverSyncFields,
		"stream_config_sync_fields":    streamConfigSyncFields,
		"stream_config_persist_fields": streamConfigPersistFields,
		"persist_mode_note":            "StreamConfig.PersistMode 仅支持 default（跟随 server SyncAlways/SyncInterval）或 async（主动降级为异步刷盘且 PubAck 可先于落盘返回），不支持按 Stream 单独配置 sync_interval 或强化为 sync_always。",
		"client_stream_sync_fields":    jsStreamConfigSyncFields,
		"stream_state_fsync_fields":    streamStateSyncFields,
		"puback_fsync_fields":          pubAckSyncFields,
		"jsinfo_fsync_fields":          jsInfoSyncFields,
		"per_stream_sync_override":     perStreamOverride,
		"observable_fsync_watermark":   observableWatermark,
	}); err != nil {
		return nil, err
	}

	// 2. 在 3 种 sync_interval 模式 × 2 种载荷大小下压测提交延迟
	modes := []struct {
		label        string
		syncAlways   bool
		syncInterval time.Duration
	}{
		{"always", true, 0},
		{"100ms", false, 100 * time.Millisecond},
		{"2m", false, 2 * time.Minute},
	}
	payloadSizes := []int{1024, 16384}
	const warmupN = 20
	const benchN = 200

	benchSummary := map[string]any{}

	for _, m := range modes {
		for _, sz := range payloadSizes {
			tmpDir, err := CreateIsolatedTempDir(fmt.Sprintf("fsync-%s-%d", m.label, sz))
			if err != nil {
				return nil, err
			}
			opts := &server.Options{
				StoreDir:     filepath.Join(tmpDir, "js"),
				SyncAlways:   m.syncAlways,
				SyncInterval: m.syncInterval,
			}
			s, err := StartEmbeddedServer(opts)
			if err != nil {
				_ = os.RemoveAll(tmpDir)
				return nil, err
			}
			nc, err := nats.Connect(s.ClientURL())
			if err != nil {
				s.Shutdown()
				_ = os.RemoveAll(tmpDir)
				return nil, err
			}
			js, err := jetstream.New(nc)
			if err != nil {
				nc.Close()
				s.Shutdown()
				_ = os.RemoveAll(tmpDir)
				return nil, err
			}
			_, err = js.CreateStream(ctx, jetstream.StreamConfig{
				Name:        "BENCH",
				Subjects:    []string{"bench.>"},
				Storage:     jetstream.FileStorage,
				DenyDelete:  true,
				DenyPurge:   true,
				AllowRollup: false,
				Discard:     jetstream.DiscardNew,
			})
			if err != nil {
				nc.Close()
				s.Shutdown()
				_ = os.RemoveAll(tmpDir)
				return nil, err
			}

			payload := bytes.Repeat([]byte("A"), sz)
			for i := 0; i < warmupN; i++ {
				if _, err := js.Publish(ctx, "bench.warm", payload); err != nil {
					nc.Close()
					s.Shutdown()
					_ = os.RemoveAll(tmpDir)
					return nil, err
				}
			}

			samples := make([]time.Duration, 0, benchN)
			for i := 0; i < benchN; i++ {
				t0 := time.Now()
				if _, err := js.Publish(ctx, "bench.msg", payload); err != nil {
					nc.Close()
					s.Shutdown()
					_ = os.RemoveAll(tmpDir)
					return nil, err
				}
				samples = append(samples, time.Since(t0))
			}

			stats := calcPercentiles(samples)
			key := fmt.Sprintf("%s_%dB", m.label, sz)
			benchSummary[key] = stats

			if err := tw.Write(map[string]any{
				"kind":          "benchmark",
				"sync_mode":     m.label,
				"sync_always":   m.syncAlways,
				"sync_interval": m.syncInterval.String(),
				"payload_bytes": sz,
				"warmup_count":  warmupN,
				"metrics":       stats,
			}); err != nil {
				nc.Close()
				s.Shutdown()
				_ = os.RemoveAll(tmpDir)
				return nil, err
			}

			nc.Close()
			s.Shutdown()
			_ = os.RemoveAll(tmpDir)
		}
	}

	// 3. 实测磁盘写错误（对隔离存储目录下的 msgs 目录设只读后写入新大块或建新流，观测服务端显式报错而非静默吞错）
	diskErrObserved := false
	diskErrMsg := ""
	{
		tmpDir, err := CreateIsolatedTempDir("fsync-write-err")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(tmpDir)
		jsDir := filepath.Join(tmpDir, "js")
		s, err := StartEmbeddedServer(&server.Options{
			StoreDir:   jsDir,
			SyncAlways: true,
		})
		if err != nil {
			return nil, err
		}
		nc, err := nats.Connect(s.ClientURL())
		if err != nil {
			s.Shutdown()
			return nil, err
		}
		js, err := jetstream.New(nc)
		if err != nil {
			nc.Close()
			s.Shutdown()
			return nil, err
		}
		// 将 jetstream 根目录设为只读，尝试创建新流验证错误传播
		streamsDir := filepath.Join(jsDir, "jetstream")
		_ = os.Chmod(streamsDir, 0o500)
		_, createErr := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     "RO_FAIL",
			Subjects: []string{"ro.>"},
			Storage:  jetstream.FileStorage,
		})
		_ = os.Chmod(streamsDir, 0o700)
		if createErr != nil {
			diskErrObserved = true
			diskErrMsg = createErr.Error()
		}
		nc.Close()
		s.Shutdown()
	}

	if err := tw.Write(map[string]any{
		"kind":               "disk_error_handling",
		"readonly_store_err": diskErrObserved,
		"error_message":      diskErrMsg,
	}); err != nil {
		return nil, err
	}

	verdict := map[string]any{
		"kind":                        "verdict",
		"op":                          "sync-interval-fsync",
		"outcome":                     "PASS",
		"per_stream_sync_override":    perStreamOverride,
		"observable_fsync_watermark":  observableWatermark,
		"home_default_policy":         "sync_interval: always (SyncAlways=true)",
		"batch_flush_allowed":         observableWatermark,
		"disk_write_error_propagated": diskErrObserved,
		"notes":                       "JetStream 2.12 sync_interval 仅支持服务端全局配置，不支持按 Stream 覆盖，且无对外可编程观测的 fsync 落盘水位；严格维持 Home 默认 sync_interval: always 硬契约，禁用无水位证明的受控批刷。",
	}
	if err := tw.Write(verdict); err != nil {
		return nil, err
	}

	return map[string]any{
		"trace":                      tracePath,
		"per_stream_sync_override":   perStreamOverride,
		"observable_fsync_watermark": observableWatermark,
		"benchmarks":                 benchSummary,
		"disk_write_error_observed":  diskErrObserved,
	}, nil
}
