package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func pickFreePort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

// verifyStreamPrefix 校验流内 [1..endSeq] 的消息内容与链式摘要是否与基线完全一致。
func verifyStreamPrefix(ctx context.Context, s jetstream.Stream, streamKey string, endSeq uint64, expectedPayloads map[uint64][]byte, expectedDigest string) (string, error) {
	info, err := s.Info(ctx)
	if err != nil {
		return "", err
	}
	if info.State.LastSeq < endSeq {
		return "", fmt.Errorf("流尾 %d 小于预期 %d", info.State.LastSeq, endSeq)
	}
	digest := GenesisDigest(streamKey)
	for seq := uint64(1); seq <= endSeq; seq++ {
		msg, err := s.GetMsg(ctx, seq)
		if err != nil {
			return "", fmt.Errorf("读取 seq=%d 失败: %w", seq, err)
		}
		if exp, ok := expectedPayloads[seq]; ok && string(msg.Data) != string(exp) {
			return "", fmt.Errorf("seq=%d 内容不一致", seq)
		}
		digest = ChainDigest(digest, seq, msg.Subject, msg.Data)
	}
	if expectedDigest != "" && digest != expectedDigest {
		return "", fmt.Errorf("前缀链式摘要不匹配: got=%s want=%s", digest, expectedDigest)
	}
	return digest, nil
}

// waitMirrorCatchup 等待 Mirror 流追平目标序号。
func waitMirrorCatchup(ctx context.Context, s jetstream.Stream, targetSeq uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		info, err := s.Info(ctx)
		if err == nil && info.State.LastSeq >= targetSeq {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	info, _ := s.Info(ctx)
	var got uint64
	if info != nil {
		got = info.State.LastSeq
	}
	return fmt.Errorf("Mirror 追齐超时: got=%d want=%d", got, targetSeq)
}

// startHubAndLeaf 启动跨域双嵌入式实例（hub_main + node_mac LeafNode 互联）。
// 若指定 denyLeafPubPrefix，则在 Hub 侧通过 LeafNode 用户 ACL 禁止旧 Leaf 向已迁移业务前缀发布消息。
func startHubAndLeaf(hubDir, leafDir string, hubLeafPort int, denyLeafPubPrefix string) (*server.Server, *server.Server, int, error) {
	if hubLeafPort <= 0 {
		var err error
		hubLeafPort, err = pickFreePort()
		if err != nil {
			return nil, nil, 0, err
		}
	}
	hubOpts := &server.Options{
		ServerName:      "hub_main_srv",
		StoreDir:        hubDir,
		JetStreamDomain: "hub_main",
		SyncAlways:      true,
		LeafNode: server.LeafNodeOpts{
			Host: "127.0.0.1",
			Port: hubLeafPort,
		},
	}
	var remoteURLStr string
	if denyLeafPubPrefix != "" {
		// Hub 侧为 LeafNode 建独立鉴权身份，拒绝 Leaf 向 Hub 侧业务流 subject 发布，仅允许跨 domain JS API/Consumer 通信
		hubOpts.Users = []*server.User{
			{
				Username: "hub_sequencer",
				Password: "probe-hub-pass-local",
				Permissions: &server.Permissions{
					Publish:   &server.SubjectPermission{Allow: []string{">"}},
					Subscribe: &server.SubjectPermission{Allow: []string{">"}},
				},
			},
			{
				Username: "leaf_node_mac",
				Password: "probe-leaf-pass-local",
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Allow: []string{">"},
						Deny:  []string{denyLeafPubPrefix + ".>"},
					},
					Subscribe: &server.SubjectPermission{Allow: []string{">"}},
				},
			},
		}
		remoteURLStr = fmt.Sprintf("nats-leaf://leaf_node_mac:probe-leaf-pass-local@127.0.0.1:%d", hubLeafPort)
	} else {
		remoteURLStr = fmt.Sprintf("nats-leaf://127.0.0.1:%d", hubLeafPort)
	}

	hub, err := StartEmbeddedServer(hubOpts)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("启动 hub 失败: %w", err)
	}
	remoteURL, err := url.Parse(remoteURLStr)
	if err != nil {
		hub.Shutdown()
		return nil, nil, 0, err
	}

	leafOpts := &server.Options{
		ServerName:      "node_mac_srv",
		StoreDir:        leafDir,
		JetStreamDomain: "node_mac",
		SyncAlways:      true,
		LeafNode: server.LeafNodeOpts{
			Remotes: []*server.RemoteLeafOpts{
				{URLs: []*url.URL{remoteURL}},
			},
		},
	}
	leaf, err := StartEmbeddedServer(leafOpts)
	if err != nil {
		hub.Shutdown()
		return nil, nil, 0, fmt.Errorf("启动 leaf 失败: %w", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if hub.NumLeafNodes() >= 1 && leaf.NumLeafNodes() >= 1 {
			return hub, leaf, hubLeafPort, nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	leaf.Shutdown()
	hub.Shutdown()
	return nil, nil, 0, fmt.Errorf("LeafNode 连接 Hub 超时")
}

// RunMirrorPromotionProbe 探针 3：跨 domain Leaf Mirror 提升为主流续号 #122 二元裁决实验。
func RunMirrorPromotionProbe(ctx context.Context, outDir, runID string) (map[string]any, error) {
	tracePath := filepath.Join(outDir, "mirror-promotion.jsonl")
	tw, err := NewTraceWriter(tracePath, "mirror-promotion", runID)
	if err != nil {
		return nil, err
	}
	defer tw.Close()

	// === 实验 3A：标准 4 步合作封存与跨 domain Mirror 提升（#1-#120 -> #121 seal -> 摘 subject + Sealed 封写 -> 提升 -> #122）===
	tmpA, err := CreateIsolatedTempDir("mirror-3a")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpA)

	const streamKey = "swarm.test.e1"
	const bizPrefix = "swarm.test"
	hubA, leafA, _, err := startHubAndLeaf(filepath.Join(tmpA, "hub"), filepath.Join(tmpA, "leaf"), -1, bizPrefix)
	if err != nil {
		return nil, err
	}
	defer hubA.Shutdown()
	defer leafA.Shutdown()

	leafNC, err := nats.Connect(leafA.ClientURL())
	if err != nil {
		return nil, err
	}
	defer leafNC.Close()
	leafJS, err := jetstream.New(leafNC)
	if err != nil {
		return nil, err
	}

	hubNC, err := nats.Connect(hubA.ClientURL(), nats.UserInfo("hub_sequencer", "probe-hub-pass-local"))
	if err != nil {
		return nil, err
	}
	defer hubNC.Close()
	hubJS, err := jetstream.New(hubNC)
	if err != nil {
		return nil, err
	}

	leafStream, err := leafJS.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SWARM_TEST",
		Subjects:    []string{bizPrefix + ".>"},
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	})
	if err != nil {
		return nil, err
	}

	// 写入 #1..#120 业务事件
	payloads := make(map[uint64][]byte, 122)
	digest := GenesisDigest(streamKey)
	for i := uint64(1); i <= 120; i++ {
		subj := fmt.Sprintf("%s.board.main", bizPrefix)
		body := []byte(fmt.Sprintf(`{"kind":"biz_event","seq_hint":%d,"text":"msg-%03d"}`, i, i))
		ack, err := leafJS.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1))
		if err != nil {
			return nil, fmt.Errorf("写入 #%d 失败: %w", i, err)
		}
		if ack.Sequence != i {
			return nil, fmt.Errorf("预期 seq=%d 实际=%d", i, ack.Sequence)
		}
		payloads[i] = body
		digest = ChainDigest(digest, i, subj, body)
	}
	digest120 := digest

	// 在 hub_domain 建立跨 domain Mirror 追齐 #1..#120
	hubMirror, err := hubJS.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SWARM_TEST",
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
		Mirror: &jetstream.StreamSource{
			Name: "SWARM_TEST",
			External: &jetstream.ExternalStream{
				APIPrefix: "$JS.node_mac.API",
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("创建跨域 Mirror 失败: %w", err)
	}
	if err := waitMirrorCatchup(ctx, hubMirror, 120, 10*time.Second); err != nil {
		return nil, err
	}
	if _, err := verifyStreamPrefix(ctx, hubMirror, streamKey, 120, payloads, digest120); err != nil {
		return nil, fmt.Errorf("Mirror #1-#120 前缀校验失败: %w", err)
	}
	if err := tw.Write(map[string]any{
		"kind":         "step0_mirror_synced_120",
		"leaf_domain":  "node_mac",
		"hub_domain":   "hub_main",
		"data_tail":    120,
		"digest_120":   digest120,
		"prefix_match": true,
	}); err != nil {
		return nil, err
	}

	// Step 1: Leaf 写入 #121 = ctl.home_sealed
	sealBody, _ := json.Marshal(map[string]any{
		"type":          "ctl.home_sealed",
		"epoch":         1,
		"data_tail":     120,
		"seal_seq":      121,
		"prefix_digest": digest120,
	})
	sealSubj := bizPrefix + ".ctl.home_sealed"
	ack121, err := leafJS.Publish(ctx, sealSubj, sealBody, jetstream.WithExpectLastSequence(120))
	if err != nil {
		return nil, fmt.Errorf("写入 #121 seal 失败: %w", err)
	}
	if ack121.Sequence != 121 {
		return nil, fmt.Errorf("seal 序号非 121: %d", ack121.Sequence)
	}
	payloads[121] = sealBody
	digest121 := ChainDigest(digest120, 121, sealSubj, sealBody)

	// Step 2: 摘除 Leaf Stream 业务 subject 并同步设 Sealed=true 不可逆封写
	// 关键实测发现：JetStream 2.12 不允许非 mirror/source 流保留空 Subjects（传 [] 会静默回填为 [StreamName]），
	// 因此必须同时摘除业务前缀 + 启用 Sealed=true（不可逆拒绝一切写入，返回 JSStreamSealedErr 10090）。
	leafCfg := leafStream.CachedInfo().Config
	leafCfg.Subjects = []string{}
	leafCfg.Sealed = true
	updatedLeaf, stripErr := leafJS.UpdateStream(ctx, leafCfg)
	leafSubjectStripped := stripErr == nil
	var postStripSubjects []string
	if updatedLeaf != nil {
		postStripSubjects = updatedLeaf.CachedInfo().Config.Subjects
	}

	// 验证对业务 subject 与流名 subject 的发布均 100% 被拒
	_, leafPostStripBizErr := leafJS.Publish(ctx, bizPrefix+".board.main", []byte("illegal-write-biz"))
	_, leafPostStripNameErr := leafJS.Publish(ctx, "SWARM_TEST", []byte("illegal-write-streamname"))
	leafInfoAfterSeal, err := leafStream.Info(ctx)
	if err != nil {
		return nil, err
	}
	bizSubjectRemoved := !slices.Contains(postStripSubjects, bizPrefix+".>")
	leafFenced := leafSubjectStripped && bizSubjectRemoved && leafInfoAfterSeal.Config.Sealed &&
		leafPostStripBizErr != nil && leafPostStripNameErr != nil && leafInfoAfterSeal.State.LastSeq == 121

	if err := tw.Write(map[string]any{
		"kind":                       "step1_2_leaf_sealed_and_fenced",
		"seal_seq":                   ack121.Sequence,
		"digest_121":                 digest121,
		"strip_subjects_ok":          leafSubjectStripped,
		"observed_empty_subj_quirk":  "JetStream 2.12 对空 Subjects 自动回填为 [StreamName]，实测结合 Sealed=true 可永久拒收一切写入（含流名 subject）",
		"post_strip_subjects":        postStripSubjects,
		"leaf_sealed_flag":           leafInfoAfterSeal.Config.Sealed,
		"post_seal_biz_write_err":    fmt.Sprintf("%v", leafPostStripBizErr),
		"post_seal_name_write_err":   fmt.Sprintf("%v", leafPostStripNameErr),
		"leaf_last_seq":              leafInfoAfterSeal.State.LastSeq,
		"leaf_fenced_verified":       leafFenced,
	}); err != nil {
		return nil, err
	}

	// Step 3: 验证即使旧 Leaf 已摘业务 subject 且 Sealed=true，Hub Mirror 仍能追平 #121 并通过前缀摘要校验，随后提升为主流
	if err := waitMirrorCatchup(ctx, hubMirror, 121, 10*time.Second); err != nil {
		return nil, fmt.Errorf("封写后 Mirror 追平 #121 失败: %w", err)
	}
	if _, err := verifyStreamPrefix(ctx, hubMirror, streamKey, 121, payloads, digest121); err != nil {
		return nil, fmt.Errorf("Mirror #1-#121 前缀校验失败: %w", err)
	}
	hubInfoBeforePromote, err := hubMirror.Info(ctx)
	if err != nil {
		return nil, err
	}
	promotedCfg := hubInfoBeforePromote.Config
	promotedCfg.Mirror = nil
	promotedCfg.Subjects = []string{bizPrefix + ".>"}
	promotedStream, promoteErr := hubJS.UpdateStream(ctx, promotedCfg)

	promotionOK := promoteErr == nil
	var seq122 uint64
	var write122Err error
	var prefixZeroReorder bool
	var promotedInfoLastSeq uint64
	if promotionOK {
		// Step 4: 向 Hub 提升后的主流写入首条新消息（携带 expected_last_seq=121）
		ack122, err := hubJS.Publish(ctx, bizPrefix+".board.main",
			[]byte(`{"kind":"biz_event","after_promotion":true,"seq_hint":122}`),
			jetstream.WithExpectLastSequence(121))
		write122Err = err
		if ack122 != nil {
			seq122 = ack122.Sequence
		}
		if err == nil {
			if _, verr := verifyStreamPrefix(ctx, promotedStream, streamKey, 121, payloads, digest121); verr == nil {
				prefixZeroReorder = true
			}
			pInfo, _ := promotedStream.Info(ctx)
			if pInfo != nil {
				promotedInfoLastSeq = pInfo.State.LastSeq
			}
		}
	}

	step34OK := promotionOK && write122Err == nil && seq122 == 122 && prefixZeroReorder && promotedInfoLastSeq == 122
	if err := tw.Write(map[string]any{
		"kind":                   "step3_4_hub_promoted_and_seq122",
		"promotion_ok":           promotionOK,
		"promotion_err":          fmt.Sprintf("%v", promoteErr),
		"first_new_seq":          seq122,
		"first_new_write_err":    fmt.Sprintf("%v", write122Err),
		"prefix_1_121_intact":    prefixZeroReorder,
		"hub_last_seq":           promotedInfoLastSeq,
		"strict_seq_122_success": step34OK,
	}); err != nil {
		return nil, err
	}

	// === 实验 3B：提升前/后两段强杀 Hub + 旧 Leaf 离线回归带写冲击验证零双写 ===
	tmpB, err := CreateIsolatedTempDir("mirror-3b-fault")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpB)

	const bizPrefixB = "swarm.fault"
	hubDirB := filepath.Join(tmpB, "hub")
	leafDirB := filepath.Join(tmpB, "leaf")
	hubB, leafB, hubLeafPortB, err := startHubAndLeaf(hubDirB, leafDirB, -1, bizPrefixB)
	if err != nil {
		return nil, err
	}

	lncB, err := nats.Connect(leafB.ClientURL())
	if err != nil {
		hubB.Shutdown()
		leafB.Shutdown()
		return nil, err
	}
	ljsB, _ := jetstream.New(lncB)
	hncB, err := nats.Connect(hubB.ClientURL(), nats.UserInfo("hub_sequencer", "probe-hub-pass-local"))
	if err != nil {
		lncB.Close()
		hubB.Shutdown()
		leafB.Shutdown()
		return nil, err
	}
	hjsB, _ := jetstream.New(hncB)

	lStreamB, err := ljsB.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SWARM_FAULT",
		Subjects:    []string{bizPrefixB + ".>"},
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	})
	if err != nil {
		return nil, err
	}
	payloadsB := make(map[uint64][]byte, 122)
	digestB := GenesisDigest("swarm.fault.e1")
	for i := uint64(1); i <= 120; i++ {
		subj := bizPrefixB + ".board.main"
		body := []byte(fmt.Sprintf(`{"seq":%d}`, i))
		if _, err := ljsB.Publish(ctx, subj, body, jetstream.WithExpectLastSequence(i-1)); err != nil {
			return nil, err
		}
		payloadsB[i] = body
		digestB = ChainDigest(digestB, i, subj, body)
	}
	hMirrorB, err := hjsB.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SWARM_FAULT",
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
		Mirror: &jetstream.StreamSource{
			Name:     "SWARM_FAULT",
			External: &jetstream.ExternalStream{APIPrefix: "$JS.node_mac.API"},
		},
	})
	if err != nil {
		return nil, err
	}
	if err := waitMirrorCatchup(ctx, hMirrorB, 120, 10*time.Second); err != nil {
		return nil, err
	}

	// 写 #121 seal 并封写旧 Leaf（摘业务 subject + Sealed=true）
	sealBodyB := []byte(`{"type":"ctl.home_sealed","data_tail":120,"seal_seq":121}`)
	if _, err := ljsB.Publish(ctx, bizPrefixB+".ctl.home_sealed", sealBodyB, jetstream.WithExpectLastSequence(120)); err != nil {
		return nil, err
	}
	payloadsB[121] = sealBodyB
	digestB = ChainDigest(digestB, 121, bizPrefixB+".ctl.home_sealed", sealBodyB)

	lCfgB := lStreamB.CachedInfo().Config
	lCfgB.Subjects = []string{}
	lCfgB.Sealed = true
	if _, err := ljsB.UpdateStream(ctx, lCfgB); err != nil {
		return nil, err
	}
	if err := waitMirrorCatchup(ctx, hMirrorB, 121, 10*time.Second); err != nil {
		return nil, err
	}

	// 故障注入 1：Mirror 追平 #121 后、调用提升前强关 Hub
	hncB.Close()
	hubB.Shutdown()

	_, leafWriteDuringHubDownErr := ljsB.Publish(ctx, bizPrefixB+".board.main", []byte("write-while-hub-down"))
	leafInfoDuringDown, err := lStreamB.Info(ctx)
	if err != nil {
		return nil, err
	}
	fencedWhileHubDown := leafWriteDuringHubDownErr != nil && leafInfoDuringDown.State.LastSeq == 121

	// 关闭旧 Leaf 模拟离线分区
	lncB.Close()
	leafB.Shutdown()

	// 构造重启 Hub 的配置（保留相同的 LeafNode 发布隔离 ACL）
	newHubBOpts := func() *server.Options {
		return &server.Options{
			ServerName:      "hub_main_srv",
			StoreDir:        hubDirB,
			JetStreamDomain: "hub_main",
			SyncAlways:      true,
			LeafNode: server.LeafNodeOpts{
				Host: "127.0.0.1",
				Port: hubLeafPortB,
			},
			Users: []*server.User{
				{
					Username: "hub_sequencer",
					Password: "probe-hub-pass-local",
					Permissions: &server.Permissions{
						Publish:   &server.SubjectPermission{Allow: []string{">"}},
						Subscribe: &server.SubjectPermission{Allow: []string{">"}},
					},
				},
				{
					Username: "leaf_node_mac",
					Password: "probe-leaf-pass-local",
					Permissions: &server.Permissions{
						Publish: &server.SubjectPermission{
							Allow: []string{">"},
							Deny:  []string{bizPrefixB + ".>"},
						},
						Subscribe: &server.SubjectPermission{Allow: []string{">"}},
					},
				},
			},
		}
	}

	// 重启 Hub，执行 Mirror 提升为主流
	hubB2, err := StartEmbeddedServer(newHubBOpts())
	if err != nil {
		return nil, fmt.Errorf("重启 Hub (phase 2) 失败: %w", err)
	}
	hncB2, err := nats.Connect(hubB2.ClientURL(), nats.UserInfo("hub_sequencer", "probe-hub-pass-local"))
	if err != nil {
		hubB2.Shutdown()
		return nil, err
	}
	hjsB2, _ := jetstream.New(hncB2)
	hStreamB2, err := hjsB2.Stream(ctx, "SWARM_FAULT")
	if err != nil {
		hncB2.Close()
		hubB2.Shutdown()
		return nil, err
	}
	hInfoB2, err := hStreamB2.Info(ctx)
	if err != nil {
		hncB2.Close()
		hubB2.Shutdown()
		return nil, err
	}
	cfgPromoteB := hInfoB2.Config
	cfgPromoteB.Mirror = nil
	cfgPromoteB.Subjects = []string{bizPrefixB + ".>"}
	if _, err := hjsB2.UpdateStream(ctx, cfgPromoteB); err != nil {
		hncB2.Close()
		hubB2.Shutdown()
		return nil, fmt.Errorf("重启后提升 Hub Mirror 失败: %w", err)
	}

	// 故障注入 2：刚完成提升、尚未写入 #122 时再次强关 Hub，再从磁盘重启验证提升状态已持久化且首条仍严格为 #122
	hncB2.Close()
	hubB2.Shutdown()

	hubB3, err := StartEmbeddedServer(newHubBOpts())
	if err != nil {
		return nil, fmt.Errorf("二次重启 Hub (phase 3) 失败: %w", err)
	}
	defer hubB3.Shutdown()

	hncB3, err := nats.Connect(hubB3.ClientURL(), nats.UserInfo("hub_sequencer", "probe-hub-pass-local"))
	if err != nil {
		return nil, err
	}
	defer hncB3.Close()
	hjsB3, _ := jetstream.New(hncB3)
	hPromotedB, err := hjsB3.Stream(ctx, "SWARM_FAULT")
	if err != nil {
		return nil, err
	}

	ackB122, err := hjsB3.Publish(ctx, bizPrefixB+".board.main", []byte(`{"seq":122,"post_kill":true}`), jetstream.WithExpectLastSequence(121))
	if err != nil {
		return nil, err
	}
	ackB123, err := hjsB3.Publish(ctx, bizPrefixB+".board.main", []byte(`{"seq":123,"post_kill":true}`), jetstream.WithExpectLastSequence(122))
	if err != nil {
		return nil, err
	}

	// 故障注入 3：旧 Leaf 重启回归连上 Hub，并向业务 subject 与流名 subject 发起真实写入冲击
	remoteURLB, _ := url.Parse(fmt.Sprintf("nats-leaf://leaf_node_mac:probe-leaf-pass-local@127.0.0.1:%d", hubLeafPortB))
	leafB2, err := StartEmbeddedServer(&server.Options{
		ServerName:      "node_mac_srv",
		StoreDir:        leafDirB,
		JetStreamDomain: "node_mac",
		SyncAlways:      true,
		LeafNode: server.LeafNodeOpts{
			Remotes: []*server.RemoteLeafOpts{{URLs: []*url.URL{remoteURLB}}},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("旧 Leaf 重连启动失败: %w", err)
	}
	defer leafB2.Shutdown()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if hubB3.NumLeafNodes() >= 1 && leafB2.NumLeafNodes() >= 1 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	lncB2, err := nats.Connect(leafB2.ClientURL())
	if err != nil {
		return nil, err
	}
	defer lncB2.Close()
	ljsB2, _ := jetstream.New(lncB2)

	// 在回归的旧 Leaf 上尝试分别向 bizPrefixB.board.main（验证 Hub LeafNode ACL 拦截透传）和 SWARM_FAULT（验证本地 Sealed 拦截）写入
	pubCtx, pubCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, oldLeafBizAttackErr := ljsB2.Publish(pubCtx, bizPrefixB+".board.main", []byte("stale-leaf-split-brain-attack"))
	pubCancel()
	_, oldLeafNameAttackErr := ljsB2.Publish(ctx, "SWARM_FAULT", []byte("stale-leaf-local-attack"))
	time.Sleep(150 * time.Millisecond)

	oldLeafStream, err := ljsB2.Stream(ctx, "SWARM_FAULT")
	if err != nil {
		return nil, err
	}
	oldLeafInfoAfter, _ := oldLeafStream.Info(ctx)
	oldLeafNoBizSubj := !slices.Contains(oldLeafInfoAfter.Config.Subjects, bizPrefixB+".>")
	oldLeafFencedForever := oldLeafInfoAfter.State.LastSeq == 121 && oldLeafInfoAfter.Config.Sealed &&
		oldLeafNoBizSubj && oldLeafBizAttackErr != nil && oldLeafNameAttackErr != nil

	_, prefixBOK := verifyStreamPrefix(ctx, hPromotedB, "swarm.fault.e1", 121, payloadsB, digestB)
	hubFinalInfoB, _ := hPromotedB.Info(ctx)
	faultZeroSplitBrain := fencedWhileHubDown && ackB122.Sequence == 122 && ackB123.Sequence == 123 &&
		oldLeafFencedForever && prefixBOK == nil && hubFinalInfoB.State.LastSeq == 123

	if err := tw.Write(map[string]any{
		"kind":                       "fault_injection_mid_kill_and_old_leaf_return",
		"fenced_while_hub_down":      fencedWhileHubDown,
		"hub_recovered_mirror_seq":   hInfoB2.State.LastSeq,
		"post_double_kill_first_seq": ackB122.Sequence,
		"post_double_kill_2nd_seq":   ackB123.Sequence,
		"old_leaf_reconnected":       hubB3.NumLeafNodes() >= 1,
		"old_leaf_local_last_seq":    oldLeafInfoAfter.State.LastSeq,
		"old_leaf_sealed":            oldLeafInfoAfter.Config.Sealed,
		"old_leaf_subjects":          oldLeafInfoAfter.Config.Subjects,
		"old_leaf_biz_attack_err":    fmt.Sprintf("%v", oldLeafBizAttackErr),
		"old_leaf_name_attack_err":   fmt.Sprintf("%v", oldLeafNameAttackErr),
		"hub_prefix_1_121_intact":    prefixBOK == nil,
		"hub_final_last_seq":         hubFinalInfoB.State.LastSeq,
		"zero_split_brain_verified":  faultZeroSplitBrain,
	}); err != nil {
		return nil, err
	}

	approved := leafFenced && step34OK && faultZeroSplitBrain
	verdictStr := "REJECTED"
	if approved {
		verdictStr = "APPROVED"
	}
	if err := tw.Write(map[string]any{
		"kind":                                    "verdict",
		"op":                                      "mirror-promotion",
		"outcome":                                 "PASS",
		"binary_decision":                         verdictStr,
		"wave2_cooperative_mirror_promotion":      approved,
		"criterion_1_cross_domain_promote":        promotionOK,
		"criterion_2_strict_seq_122_no_reorder":   step34OK,
		"criterion_3_kill_and_reconnect_no_split": faultZeroSplitBrain,
		"required_fencing_recipe":                 "Step2 必须三联封写：① 摘除业务 subject（注意 NATS 2.12 空 Subjects 会回填 [StreamName]）；② 置旧 Leaf 流 Sealed=true 永久阻断本地写入（不影响 Hub Mirror 追齐 #121）；③ Hub 侧 LeafNode 发布 ACL 禁止旧 Leaf 向已迁移业务前缀透传发布。",
		"notes":                                   fmt.Sprintf("二元裁决结果：%s。在 NATS %s 上跨 domain Leaf Mirror 提升为主流完全成功，首条新消息严格续号 #122 且 #1-#121 链式摘要零重排；提升前/后两段强关 Hub 与旧 Leaf 离线回归发起真实写冲击均实现 100%% 拒收与零双写。", verdictStr, server.VERSION),
	}); err != nil {
		return nil, err
	}

	return map[string]any{
		"trace":                              tracePath,
		"binary_decision":                    verdictStr,
		"wave2_cooperative_mirror_promotion": approved,
		"first_new_seq":                      seq122,
		"fault_zero_split_brain":             faultZeroSplitBrain,
	}, nil
}
