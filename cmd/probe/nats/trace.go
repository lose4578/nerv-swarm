package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/nats-io/nats-server/v2/server"
)

// isolatedSentinel 破坏性实验隔离目录哨兵文件名，防止误操作非临时目录。
const isolatedSentinel = ".nerv-probe-isolated-copy"

// TraceHeader 脱敏轨迹 JSONL 首行元数据头（对齐 Doc 05 §1.0）。
type TraceHeader struct {
	Kind            string `json:"kind"`
	Domain          string `json:"domain"`
	Component       string `json:"component"`
	BinaryVersion   string `json:"binary_version"`
	OS              string `json:"os"`
	Mode            string `json:"mode"`
	Bridge          string `json:"bridge"`
	SecurityProfile string `json:"security_profile"`
	RunID           string `json:"run_id"`
	Scrubbed        bool   `json:"scrubbed"`
	RecordedAt      string `json:"recorded_at"`
}

// TraceWriter 负责将探针观测记录逐行写入脱敏 JSONL 文件。
type TraceWriter struct {
	f    *os.File
	enc  *json.Encoder
	seq  int
	path string
}

// NewTraceWriter 创建 JSONL 文件并立刻写入标准元数据头。
func NewTraceWriter(path, component, runID string) (*TraceWriter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	enc := json.NewEncoder(f)
	enc.SetEscapeHTML(false)
	tw := &TraceWriter{f: f, enc: enc, path: path}
	hdr := TraceHeader{
		Kind:            "trace_header",
		Domain:          "nats",
		Component:       component,
		BinaryVersion:   server.VERSION,
		OS:              runtime.GOOS + "/" + runtime.GOARCH,
		Mode:            "embedded-nats-server",
		Bridge:          "none",
		SecurityProfile: "isolated-tmp",
		RunID:           runID,
		Scrubbed:        true,
		RecordedAt:      time.Now().UTC().Format(time.RFC3339),
	}
	if err := tw.enc.Encode(hdr); err != nil {
		_ = f.Close()
		return nil, err
	}
	return tw, nil
}

// Write 写入一条 JSONL 观测记录。
func (tw *TraceWriter) Write(rec map[string]any) error {
	tw.seq++
	if _, ok := rec["seq"]; !ok {
		rec["seq"] = tw.seq
	}
	if _, ok := rec["ts"]; !ok {
		rec["ts"] = time.Now().UTC().Format(time.RFC3339Nano)
	}
	return tw.enc.Encode(rec)
}

// Close 关闭底层文件。
func (tw *TraceWriter) Close() error {
	return tw.f.Close()
}

// GenesisDigest 返回权威流链式摘要的创世种子：SHA-256("nerv.genesis.v1" || streamKey)。
func GenesisDigest(streamKey string) string {
	h := sha256.New()
	h.Write([]byte("nerv.genesis.v1|"))
	h.Write([]byte(streamKey))
	return hex.EncodeToString(h.Sum(nil))
}

// ChainDigest 计算链式事件摘要：H(prev_digest || canonical(seq, subject, payload))。
func ChainDigest(prevDigest string, seq uint64, subject string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(prevDigest))
	h.Write([]byte("|"))
	_, _ = fmt.Fprintf(h, "%d|%s|", seq, subject)
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

// CreateIsolatedTempDir 在 /tmp 下创建带哨兵标记的独立临时目录，严禁触碰任何真实数据目录。
func CreateIsolatedTempDir(prefix string) (string, error) {
	dir, err := os.MkdirTemp("/tmp", "nerv-probe-nats-"+prefix+"-")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, isolatedSentinel), []byte("isolated-probe-copy\n"), 0o600); err != nil {
		return "", err
	}
	return dir, nil
}

// AssertIsolatedDir 破坏性操作前强制校验目录位于 /tmp 且携带哨兵文件。
func AssertIsolatedDir(dir string) error {
	clean := filepath.Clean(dir)
	if len(clean) < len("/tmp/nerv-probe-nats-") || clean[:len("/tmp/nerv-probe-nats-")] != "/tmp/nerv-probe-nats-" {
		return fmt.Errorf("拒绝破坏性操作：目录不在允许的隔离前缀下: %s", clean)
	}
	if _, err := os.Stat(filepath.Join(clean, isolatedSentinel)); err != nil {
		return fmt.Errorf("拒绝破坏性操作：缺少隔离副本哨兵文件 %s: %w", isolatedSentinel, err)
	}
	return nil
}

// StartEmbeddedServer 启动带 JetStream 的嵌入式 NATS 2.12 服务器。
func StartEmbeddedServer(opts *server.Options) (*server.Server, error) {
	if opts.Host == "" {
		opts.Host = "127.0.0.1"
	}
	if opts.Port == 0 {
		opts.Port = -1 // 随机空闲端口
	}
	opts.JetStream = true
	opts.NoLog = true
	opts.NoSigs = true
	s, err := server.NewServer(opts)
	if err != nil {
		return nil, err
	}
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		s.Shutdown()
		return nil, fmt.Errorf("nats-server 启动超时")
	}
	return s, nil
}
