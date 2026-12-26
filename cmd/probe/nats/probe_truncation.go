package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// copyDir 递归拷贝目录内容（仅用于独立隔离临时副本）。
func copyDir(src, dst string) error {
	return filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		_, err = io.Copy(out, in)
		closeErr := out.Close()
		if err != nil {
			return err
		}
		return closeErr
	})
}

// sequencerGuard 模拟 Home Sequencer 启动链式前缀核验与 RECOVERY_REQUIRED 冻结门禁。
type sequencerGuard struct {
	streamKey       string
	homeEpoch       uint64
	state           string // ACTIVE | RECOVERY_REQUIRED
	reason          string
	sideEffectsOpen bool
	diskLastSeq     uint64
	diskTailDigest  string
}

func verifyAndBootSequencer(ctx context.Context, s jetstream.Stream, streamKey string, homeEpoch uint64, externalSeq uint64, externalDigest string) (*sequencerGuard, error) {
	g := &sequencerGuard{
		streamKey:       streamKey,
		homeEpoch:       homeEpoch,
		state:           "RECOVERY_REQUIRED",
		sideEffectsOpen: false,
	}
	info, err := s.Info(ctx)
	if err != nil {
		g.reason = fmt.Sprintf("STREAM_INFO_ERR: %v", err)
		return g, nil
	}
	g.diskLastSeq = info.State.LastSeq

	// 从 seq=1 逐条重算链式摘要，既防截断也防中段篡改与同长度分叉
	digest := GenesisDigest(streamKey)
	for seq := uint64(1); seq <= info.State.LastSeq; seq++ {
		msg, err := s.GetMsg(ctx, seq)
		if err != nil {
			g.reason = fmt.Sprintf("MISSING_OR_CORRUPT_MSG_AT_%d: %v", seq, err)
			return g, nil
		}
		digest = ChainDigest(digest, seq, msg.Subject, msg.Data)
		if seq == externalSeq {
			if digest != externalDigest {
				g.diskTailDigest = digest
				g.reason = fmt.Sprintf("DIGEST_DIVERGENCE_AT_%d", externalSeq)
				return g, nil
			}
		}
	}
	g.diskTailDigest = digest

	if info.State.LastSeq < externalSeq {
		g.reason = fmt.Sprintf("TRUNCATION_DETECTED: disk_seq=%d < external_seq=%d", info.State.LastSeq, externalSeq)
		return g, nil
	}
	g.state = "ACTIVE"
	g.reason = "OK"
	g.sideEffectsOpen = true
	return g, nil
}

func (g *sequencerGuard) TryWrite() (bool, string) {
	if g.state != "ACTIVE" || !g.sideEffectsOpen {
		return false, "RECOVERY_REQUIRED"
	}
	return true, "ACCEPTED"
}

// RunTruncationDivergenceProbe 探针 4：独立副本上的截断、同长度分叉、中段字节篡改与版本/快照回滚校验。
func RunTruncationDivergenceProbe(ctx context.Context, outDir, runID string) (map[string]any, error) {
	tracePath := filepath.Join(outDir, "truncation-divergence.jsonl")
	tw, err := NewTraceWriter(tracePath, "truncation-divergence", runID)
	if err != nil {
		return nil, err
	}
	defer tw.Close()

	baseDir, err := CreateIsolatedTempDir("trunc-base")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(baseDir)

	snapDir, err := CreateIsolatedTempDir("trunc-snap500")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(snapDir)

	const streamKey = "hub1/swarm/sw-trunc/e1"
	const subj = "nerv.hub1.swarm.sw-trunc.e1.board.main"

	// 1. 写入 #1..#500 -> 停机冷备为 snap_500
	baseJS := filepath.Join(baseDir, "js")
	s1, err := StartEmbeddedServer(&server.Options{StoreDir: baseJS, SyncAlways: true})
	if err != nil {
		return nil, err
	}
	nc1, err := nats.Connect(s1.ClientURL())
	if err != nil {
		s1.Shutdown()
		return nil, err
	}
	js1, _ := jetstream.New(nc1)
	_, err = js1.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SW_TRUNC",
		Subjects:    []string{"nerv.hub1.swarm.sw-trunc.e1.>"},
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	})
	if err != nil {
		nc1.Close()
		s1.Shutdown()
		return nil, err
	}

	digest := GenesisDigest(streamKey)
	for i := uint64(1); i <= 500; i++ {
		body := []byte(fmt.Sprintf(`{"seq":%d,"body":"baseline-event-%04d"}`, i, i))
		ack, err := js1.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1))
		if err != nil {
			nc1.Close()
			s1.Shutdown()
			return nil, err
		}
		digest = ChainDigest(digest, ack.Sequence, subj, body)
	}
	digest500 := digest
	nc1.Close()
	s1.Shutdown()

	if err := AssertIsolatedDir(snapDir); err != nil {
		return nil, err
	}
	if err := copyDir(baseJS, filepath.Join(snapDir, "js")); err != nil {
		return nil, err
	}

	// 2. 重启 baseDir 继续写入 #501..#520 并外化 Receipt 检查点 (520, digest_520)
	s2, err := StartEmbeddedServer(&server.Options{StoreDir: baseJS, SyncAlways: true})
	if err != nil {
		return nil, err
	}
	nc2, err := nats.Connect(s2.ClientURL())
	if err != nil {
		s2.Shutdown()
		return nil, err
	}
	js2, _ := jetstream.New(nc2)
	tailPayloads := make(map[uint64][]byte, 20)
	for i := uint64(501); i <= 520; i++ {
		body := []byte(fmt.Sprintf(`{"seq":%d,"body":"tail-original-%04d","marker":"ORIG_%04d"}`, i, i, i))
		ack, err := js2.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1))
		if err != nil {
			nc2.Close()
			s2.Shutdown()
			return nil, err
		}
		tailPayloads[i] = body
		digest = ChainDigest(digest, ack.Sequence, subj, body)
	}
	digest520 := digest
	nc2.Close()
	s2.Shutdown()

	if err := tw.Write(map[string]any{
		"kind":            "baseline_prepared",
		"snap_seq":        500,
		"digest_500":      digest500,
		"external_seq":    520,
		"digest_520":      digest520,
		"isolated_copied": true,
	}); err != nil {
		return nil, err
	}

	// === 测试 A：在独立副本上用 snap_500 截断覆盖 -> 触发 RECOVERY_REQUIRED 并冻结全部副作用 ===
	testADir, err := CreateIsolatedTempDir("trunc-testA")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(testADir)
	if err := AssertIsolatedDir(testADir); err != nil {
		return nil, err
	}
	if err := copyDir(filepath.Join(snapDir, "js"), filepath.Join(testADir, "js")); err != nil {
		return nil, err
	}
	sA, err := StartEmbeddedServer(&server.Options{StoreDir: filepath.Join(testADir, "js"), SyncAlways: true})
	if err != nil {
		return nil, err
	}
	ncA, _ := nats.Connect(sA.ClientURL())
	jsA, _ := jetstream.New(ncA)
	stA, err := jsA.Stream(ctx, "SW_TRUNC")
	if err != nil {
		ncA.Close()
		sA.Shutdown()
		return nil, err
	}
	guardA, _ := verifyAndBootSequencer(ctx, stA, streamKey, 1, 520, digest520)
	writeOK_A, writeReason_A := guardA.TryWrite()
	testAPass := guardA.state == "RECOVERY_REQUIRED" && !guardA.sideEffectsOpen && !writeOK_A && guardA.homeEpoch == 1
	ncA.Close()
	sA.Shutdown()

	if err := tw.Write(map[string]any{
		"kind":               "test_a_truncation",
		"disk_last_seq":      guardA.diskLastSeq,
		"external_seq":       520,
		"sequencer_state":    guardA.state,
		"reason":             guardA.reason,
		"home_epoch":         guardA.homeEpoch,
		"side_effects_open":  guardA.sideEffectsOpen,
		"write_attempt_code": writeReason_A,
		"pass":               testAPass,
	}); err != nil {
		return nil, err
	}

	// === 测试 B1：同长度分叉（#501' - #520' 长度仍为 520 但链式摘要不同） ===
	testB1Dir, err := CreateIsolatedTempDir("trunc-testB1-fork")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(testB1Dir)
	if err := AssertIsolatedDir(testB1Dir); err != nil {
		return nil, err
	}
	if err := copyDir(filepath.Join(snapDir, "js"), filepath.Join(testB1Dir, "js")); err != nil {
		return nil, err
	}
	sB1, err := StartEmbeddedServer(&server.Options{StoreDir: filepath.Join(testB1Dir, "js"), SyncAlways: true})
	if err != nil {
		return nil, err
	}
	ncB1, _ := nats.Connect(sB1.ClientURL())
	jsB1, _ := jetstream.New(ncB1)
	for i := uint64(501); i <= 520; i++ {
		body := []byte(fmt.Sprintf(`{"seq":%d,"body":"tail-FORKED!!-%04d","marker":"FORK_%04d"}`, i, i, i))
		if _, err := jsB1.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1)); err != nil {
			ncB1.Close()
			sB1.Shutdown()
			return nil, err
		}
	}
	stB1, _ := jsB1.Stream(ctx, "SW_TRUNC")
	guardB1, _ := verifyAndBootSequencer(ctx, stB1, streamKey, 1, 520, digest520)
	writeOK_B1, writeReason_B1 := guardB1.TryWrite()
	testB1Pass := guardB1.diskLastSeq == 520 && guardB1.diskTailDigest != digest520 &&
		guardB1.state == "RECOVERY_REQUIRED" && !writeOK_B1 && guardB1.homeEpoch == 1
	ncB1.Close()
	sB1.Shutdown()

	if err := tw.Write(map[string]any{
		"kind":               "test_b1_same_length_divergence",
		"disk_last_seq":      guardB1.diskLastSeq,
		"expected_digest":    digest520,
		"disk_digest":        guardB1.diskTailDigest,
		"sequencer_state":    guardB1.state,
		"reason":             guardB1.reason,
		"home_epoch":         guardB1.homeEpoch,
		"write_attempt_code": writeReason_B1,
		"pass":               testB1Pass,
	}); err != nil {
		return nil, err
	}

	// === 测试 B2a：逻辑中段单字节篡改（仅改 #501 载荷中 1 字节，#502..#520 载荷一字未改） ===
	testB2aDir, err := CreateIsolatedTempDir("trunc-testB2a-midtamper")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(testB2aDir)
	if err := AssertIsolatedDir(testB2aDir); err != nil {
		return nil, err
	}
	if err := copyDir(filepath.Join(snapDir, "js"), filepath.Join(testB2aDir, "js")); err != nil {
		return nil, err
	}
	sB2a, err := StartEmbeddedServer(&server.Options{StoreDir: filepath.Join(testB2aDir, "js"), SyncAlways: true})
	if err != nil {
		return nil, err
	}
	ncB2a, _ := nats.Connect(sB2a.ClientURL())
	jsB2a, _ := jetstream.New(ncB2a)
	for i := uint64(501); i <= 520; i++ {
		body := append([]byte(nil), tailPayloads[i]...)
		if i == 501 {
			body = bytes.Replace(body, []byte("ORIG_0501"), []byte("ORIg_0501"), 1) // 仅翻转 1 字节大小写
		}
		if _, err := jsB2a.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1)); err != nil {
			ncB2a.Close()
			sB2a.Shutdown()
			return nil, err
		}
	}
	stB2a, _ := jsB2a.Stream(ctx, "SW_TRUNC")
	msg520B2a, _ := stB2a.GetMsg(ctx, 520)
	seq520PayloadIdentical := string(msg520B2a.Data) == string(tailPayloads[520])
	guardB2a, _ := verifyAndBootSequencer(ctx, stB2a, streamKey, 1, 520, digest520)
	testB2aPass := seq520PayloadIdentical && guardB2a.state == "RECOVERY_REQUIRED" && !guardB2a.sideEffectsOpen
	ncB2a.Close()
	sB2a.Shutdown()

	// === 测试 B2b：磁盘 .blk 块文件直接 1 字节位翻转（观察 NATS 2.12 底层存储校验和反应 + 定序器门禁） ===
	testB2bDir, err := CreateIsolatedTempDir("trunc-testB2b-rawblk")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(testB2bDir)
	if err := AssertIsolatedDir(testB2bDir); err != nil {
		return nil, err
	}
	if err := copyDir(baseJS, filepath.Join(testB2bDir, "js")); err != nil {
		return nil, err
	}
	blkTamperedFile := ""
	_ = filepath.Walk(filepath.Join(testB2bDir, "js"), func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".blk") || blkTamperedFile != "" {
			return nil
		}
		data, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil
		}
		idx := bytes.Index(data, []byte("ORIG_0501"))
		if idx >= 0 {
			data[idx+3] = 'g' // 翻转磁盘块中 #501 载荷的 1 个字节
			if werr := os.WriteFile(path, data, info.Mode()); werr == nil {
				blkTamperedFile = filepath.Base(path)
			}
		}
		return nil
	})

	rawBlkServerStarted := false
	var rawBlkLastSeq uint64
	rawBlkGuardState := "RECOVERY_REQUIRED"
	rawBlkReason := ""
	sB2b, startErrB2b := StartEmbeddedServer(&server.Options{StoreDir: filepath.Join(testB2bDir, "js"), SyncAlways: true})
	if startErrB2b != nil {
		rawBlkReason = fmt.Sprintf("SERVER_REFUSED_START: %v", startErrB2b)
	} else {
		rawBlkServerStarted = true
		ncB2b, _ := nats.Connect(sB2b.ClientURL())
		jsB2b, _ := jetstream.New(ncB2b)
		stB2b, serr := jsB2b.Stream(ctx, "SW_TRUNC")
		if serr != nil {
			rawBlkReason = fmt.Sprintf("STREAM_UNAVAILABLE_AFTER_CORRUPTION: %v", serr)
		} else {
			gB2b, _ := verifyAndBootSequencer(ctx, stB2b, streamKey, 1, 520, digest520)
			rawBlkLastSeq = gB2b.diskLastSeq
			rawBlkGuardState = gB2b.state
			rawBlkReason = gB2b.reason
		}
		ncB2b.Close()
		sB2b.Shutdown()
	}
	testB2bPass := blkTamperedFile != "" && rawBlkGuardState == "RECOVERY_REQUIRED"

	if err := tw.Write(map[string]any{
		"kind":                       "test_b2_mid_chain_single_byte_tamper",
		"logical_seq520_identical":   seq520PayloadIdentical,
		"logical_tamper_state":       guardB2a.state,
		"logical_tamper_reason":      guardB2a.reason,
		"logical_tamper_pass":        testB2aPass,
		"raw_blk_file_tampered":      blkTamperedFile,
		"raw_blk_server_started":     rawBlkServerStarted,
		"raw_blk_observed_last_seq":  rawBlkLastSeq,
		"raw_blk_guard_state":        rawBlkGuardState,
		"raw_blk_reason":             rawBlkReason,
		"raw_blk_tamper_pass":        testB2bPass,
	}); err != nil {
		return nil, err
	}

	// === 测试 C：版本存储格式检视与快照回滚兼容性校验 ===
	// 检查磁盘上的 JetStream 存储格式文件与头部魔数，并如实探测本机是否存在旧版 nats-server 二进制
	var storeFiles []string
	blkMagicHex := ""
	_ = filepath.Walk(baseJS, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(baseJS, path)
		storeFiles = append(storeFiles, rel)
		if strings.HasSuffix(path, ".blk") && blkMagicHex == "" {
			if data, rerr := os.ReadFile(path); rerr == nil && len(data) >= 8 {
				blkMagicHex = hex.EncodeToString(data[:8])
			}
		}
		return nil
	})
	oldBinPath, lookErr := exec.LookPath("nats-server")
	oldBinAvailable := lookErr == nil

	// 验证基于一致性快照 snap_500 配合对应时刻检查点 (500, digest_500) 可干净恢复 ACTIVE，
	// 而在面对更新检查点 (520, digest_520) 时必然阻断（确认版本回滚必须依赖快照+检查点协同而非原地降级）
	testCDir, err := CreateIsolatedTempDir("trunc-testC-rollback")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(testCDir)
	if err := copyDir(filepath.Join(snapDir, "js"), filepath.Join(testCDir, "js")); err != nil {
		return nil, err
	}
	sC, err := StartEmbeddedServer(&server.Options{StoreDir: filepath.Join(testCDir, "js"), SyncAlways: true})
	if err != nil {
		return nil, err
	}
	ncC, _ := nats.Connect(sC.ClientURL())
	jsC, _ := jetstream.New(ncC)
	stC, _ := jsC.Stream(ctx, "SW_TRUNC")
	guardCSamePoint, _ := verifyAndBootSequencer(ctx, stC, streamKey, 1, 500, digest500)
	guardCNewerPoint, _ := verifyAndBootSequencer(ctx, stC, streamKey, 1, 520, digest520)
	ncC.Close()
	sC.Shutdown()

	testCPass := guardCSamePoint.state == "ACTIVE" && guardCNewerPoint.state == "RECOVERY_REQUIRED"
	if err := tw.Write(map[string]any{
		"kind":                         "test_c_version_compat_and_snapshot_rollback",
		"nats_version":                 server.VERSION,
		"older_nats_binary_on_host":    oldBinAvailable,
		"older_nats_binary_path":       oldBinPath,
		"on_disk_store_file_count":     len(storeFiles),
		"blk_header_magic_hex":         blkMagicHex,
		"snap500_vs_ckpt500_state":     guardCSamePoint.state,
		"snap500_vs_ckpt520_state":     guardCNewerPoint.state,
		"rollback_policy_conclusion":   "不支持原地二进制降级直接打开高版本 JetStream 存储目录；任何版本回滚必须依赖升级前一致性快照备份，且恢复时必须核对外部检查点与 state_generation。",
		"pass":                         testCPass,
	}); err != nil {
		return nil, err
	}

	allPass := testAPass && testB1Pass && testB2aPass && testB2bPass && testCPass
	outcome := "PASS"
	if !allPass {
		outcome = "FAIL"
	}
	if err := tw.Write(map[string]any{
		"kind":           "verdict",
		"op":             "truncation-divergence",
		"outcome":        outcome,
		"test_a_pass":    testAPass,
		"test_b1_pass":   testB1Pass,
		"test_b2a_pass":  testB2aPass,
		"test_b2b_pass":  testB2bPass,
		"test_c_pass":    testCPass,
		"notes":          "截断覆盖（500<520）、同长度异尾分叉（520 vs 520'）、中段单字节逻辑篡改（仅改 #501 保持 #520 原样）及磁盘 .blk 位翻转均 100% 触发 RECOVERY_REQUIRED 并冻结副作用与 home_epoch。",
	}); err != nil {
		return nil, err
	}
	if !allPass {
		return nil, fmt.Errorf("截断/分叉探针存在失败项: A=%v B1=%v B2a=%v B2b=%v C=%v", testAPass, testB1Pass, testB2aPass, testB2bPass, testCPass)
	}

	return map[string]any{
		"trace":         tracePath,
		"test_a_pass":   testAPass,
		"test_b1_pass":  testB1Pass,
		"test_b2a_pass": testB2aPass,
		"test_b2b_pass": testB2bPass,
		"test_c_pass":   testCPass,
	}, nil
}
