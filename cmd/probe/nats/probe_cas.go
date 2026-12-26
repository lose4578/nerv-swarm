package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// opKey 对应 M3 永久幂等账本的 4 元组唯一键。
type opKey struct {
	Issuer      string `json:"issuer"`
	SubjectID   string `json:"subject_id"`
	TargetScope string `json:"target_scope"`
	OpID        string `json:"op_id"`
}

// ledgerEntry 记录首次提交的规范意图摘要与权威序号回执。
type ledgerEntry struct {
	IntentDigest string `json:"intent_digest"`
	Seq          uint64 `json:"seq"`
}

// ingressIntent 客户端发往无流 ingress subject 的写意图。
type ingressIntent struct {
	Key     opKey  `json:"key"`
	To      string `json:"to"`
	Payload string `json:"payload"`
}

// ingressReply 定序器返回的权威回执。
type ingressReply struct {
	Status     string `json:"status"` // ACCEPTED | REJECTED
	Reason     string `json:"reason,omitempty"`
	Seq        uint64 `json:"seq,omitempty"`
	Idempotent bool   `json:"idempotent,omitempty"`
}

func computeIntentDigest(in ingressIntent) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s", in.Key.Issuer, in.Key.SubjectID, in.Key.TargetScope, in.To, in.Payload)
	return hex.EncodeToString(h.Sum(nil))
}

// RunCASProbe 探针 2：无流 ingress + 流写 ACL 隔离、8 并发 CAS 竞争、过期写者首条拦截与短去重窗过期重发复现。
func RunCASProbe(ctx context.Context, outDir, runID string) (map[string]any, error) {
	tracePath := filepath.Join(outDir, "expected-last-seq.jsonl")
	tw, err := NewTraceWriter(tracePath, "expected-last-seq", runID)
	if err != nil {
		return nil, err
	}
	defer tw.Close()

	tmpDir, err := CreateIsolatedTempDir("cas")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	// 配置严格 ACL：仅 sequencer 允许发布流 subject，client_agent 仅允许发布无流 ingress subject。
	streamSubjectPrefix := "nerv.hub1.swarm.sw1.e1"
	ingressSubject := "nerv.hub1.ingress.sw1"
	users := []*server.User{
		{
			Username: "sequencer",
			Password: "probe-seq-pass-local",
			Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: []string{">"}},
				Subscribe: &server.SubjectPermission{Allow: []string{">"}},
			},
		},
		{
			Username: "client_agent",
			Password: "probe-cli-pass-local",
			Permissions: &server.Permissions{
				Publish: &server.SubjectPermission{
					Allow: []string{ingressSubject},
					Deny:  []string{streamSubjectPrefix + ".>", "$JS.API.>"},
				},
				Subscribe: &server.SubjectPermission{
					Allow: []string{"_INBOX.>", streamSubjectPrefix + ".>"},
				},
			},
		},
	}

	s, err := StartEmbeddedServer(&server.Options{
		StoreDir:   filepath.Join(tmpDir, "js"),
		SyncAlways: true,
		Users:      users,
	})
	if err != nil {
		return nil, err
	}
	defer s.Shutdown()

	seqConn, err := nats.Connect(s.ClientURL(), nats.UserInfo("sequencer", "probe-seq-pass-local"))
	if err != nil {
		return nil, err
	}
	defer seqConn.Close()

	seqJS, err := jetstream.New(seqConn)
	if err != nil {
		return nil, err
	}

	stream, err := seqJS.CreateStream(ctx, jetstream.StreamConfig{
		Name:        "SWARM_SW1",
		Subjects:    []string{streamSubjectPrefix + ".>"},
		Storage:     jetstream.FileStorage,
		Duplicates:  5 * time.Second, // 故意设置 5s 短去重窗用于后续复现过期穿透
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	})
	if err != nil {
		return nil, err
	}

	// 启动模拟 Home Sequencer（持有永久 OpKey + intent_digest 账本）
	var seqMu sync.Mutex
	var lastSeq uint64
	ledger := map[opKey]ledgerEntry{}

	sub, err := seqConn.Subscribe(ingressSubject, func(msg *nats.Msg) {
		var in ingressIntent
		if err := json.Unmarshal(msg.Data, &in); err != nil {
			b, _ := json.Marshal(ingressReply{Status: "REJECTED", Reason: "INVALID_INTENT"})
			_ = msg.Respond(b)
			return
		}
		digest := computeIntentDigest(in)
		seqMu.Lock()
		defer seqMu.Unlock()
		if existing, ok := ledger[in.Key]; ok {
			if existing.IntentDigest == digest {
				b, _ := json.Marshal(ingressReply{Status: "ACCEPTED", Seq: existing.Seq, Idempotent: true})
				_ = msg.Respond(b)
				return
			}
			b, _ := json.Marshal(ingressReply{Status: "REJECTED", Reason: "IDEMPOTENCY_CONFLICT"})
			_ = msg.Respond(b)
			return
		}
		ack, err := seqJS.Publish(ctx, streamSubjectPrefix+".board.main", msg.Data,
			jetstream.WithExpectLastSequence(lastSeq),
			jetstream.WithMsgID(in.Key.OpID),
		)
		if err != nil {
			b, _ := json.Marshal(ingressReply{Status: "REJECTED", Reason: err.Error()})
			_ = msg.Respond(b)
			return
		}
		lastSeq = ack.Sequence
		ledger[in.Key] = ledgerEntry{IntentDigest: digest, Seq: ack.Sequence}
		b, _ := json.Marshal(ingressReply{Status: "ACCEPTED", Seq: ack.Sequence})
		_ = msg.Respond(b)
	})
	if err != nil {
		return nil, err
	}
	defer sub.Unsubscribe()
	if err := seqConn.Flush(); err != nil {
		return nil, err
	}

	// --- 子实验 2A：无流 ingress 正常提交 + 绕过定序器直接发布流 subject 100% 被拒 ---
	var permViolationMu sync.Mutex
	var permViolations []string
	cliConn, err := nats.Connect(s.ClientURL(),
		nats.UserInfo("client_agent", "probe-cli-pass-local"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			permViolationMu.Lock()
			permViolations = append(permViolations, err.Error())
			permViolationMu.Unlock()
		}),
	)
	if err != nil {
		return nil, err
	}
	defer cliConn.Close()

	// 经无流 ingress 正常提交
	reqBytes, _ := json.Marshal(ingressIntent{
		Key:     opKey{Issuer: "hub1", SubjectID: "agent-a", TargetScope: "hub1/swarm/sw1", OpID: "op-ingress-1"},
		To:      "@all",
		Payload: "hello via streamless ingress",
	})
	respMsg, err := cliConn.Request(ingressSubject, reqBytes, 3*time.Second)
	if err != nil {
		return nil, fmt.Errorf("ingress 正常请求失败: %w", err)
	}
	var rep ingressReply
	if err := json.Unmarshal(respMsg.Data, &rep); err != nil {
		return nil, err
	}
	if rep.Status != "ACCEPTED" || rep.Seq != 1 {
		return nil, fmt.Errorf("ingress 首次写入预期 seq=1，实际 %+v", rep)
	}

	// 客户端尝试绕过定序器直接向流 subject 发布（既测带期望序号的 JetStream Publish，也测裸 Core Publish）
	cliJS, err := jetstream.New(cliConn)
	if err != nil {
		return nil, err
	}
	const bypassAttempts = 10
	bypassRejected := 0
	for i := 0; i < bypassAttempts; i++ {
		if i < 5 {
			// JetStream Publish（带最新流尾序号 expected_last_seq=1）
			pubCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			_, pubErr := cliJS.Publish(pubCtx, streamSubjectPrefix+".board.main", []byte("bypass-js"),
				jetstream.WithExpectLastSequence(1))
			cancel()
			if pubErr != nil {
				bypassRejected++
			}
		} else {
			// 裸 NATS Publish（异步触发服务端 Permissions Violation）
			_ = cliConn.Publish(streamSubjectPrefix+".board.main", []byte("bypass-core"))
			_ = cliConn.Flush()
		}
	}
	time.Sleep(150 * time.Millisecond)

	infoAfterBypass, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	permViolationMu.Lock()
	pvCount := len(permViolations)
	samplePV := ""
	if pvCount > 0 {
		samplePV = permViolations[0]
	}
	permViolationMu.Unlock()
	// 所有 10 次绕过必须 0 条入流，且服务端触发权限违规错误
	aclIsolated := infoAfterBypass.State.LastSeq == 1 && bypassRejected == 5 && pvCount >= 5

	if err := tw.Write(map[string]any{
		"kind":                       "acl_isolation",
		"ingress_accepted_seq":       rep.Seq,
		"bypass_attempts":            bypassAttempts,
		"js_bypass_errors":           bypassRejected,
		"server_perm_violations":     pvCount,
		"sample_perm_violation":      samplePV,
		"stream_last_seq_after_test": infoAfterBypass.State.LastSeq,
		"acl_isolated_100pct":        aclIsolated,
	}); err != nil {
		return nil, err
	}
	if !aclIsolated {
		return nil, fmt.Errorf("ACL 隔离校验失败：last_seq=%d, js_err=%d, pv=%d", infoAfterBypass.State.LastSeq, bypassRejected, pvCount)
	}

	// --- 子实验 2B：8 并发 Goroutine 同 Nats-Expected-Last-Sequence CAS 竞争（连续 3 轮，每轮严格 1 胜 7 冲突） ---
	const goroutines = 8
	const rounds = 3
	casAllStrict := true
	roundRecords := make([]map[string]any, 0, rounds)

	for r := 1; r <= rounds; r++ {
		info, err := stream.Info(ctx)
		if err != nil {
			return nil, err
		}
		expected := info.State.LastSeq
		startCh := make(chan struct{})
		var wg sync.WaitGroup
		type outcome struct {
			worker int
			seq    uint64
			err    error
		}
		ch := make(chan outcome, goroutines)
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-startCh
				ack, err := seqJS.Publish(ctx, streamSubjectPrefix+".ctl.claim",
					[]byte(fmt.Sprintf(`{"round":%d,"worker":%d}`, r, id)),
					jetstream.WithExpectLastSequence(expected),
				)
				var s uint64
				if ack != nil {
					s = ack.Sequence
				}
				ch <- outcome{worker: id, seq: s, err: err}
			}(g)
		}
		close(startCh)
		wg.Wait()
		close(ch)

		wins := 0
		conflicts := 0
		otherErrs := 0
		var winSeq uint64
		var sampleConflictErr string
		for o := range ch {
			if o.err == nil {
				wins++
				winSeq = o.seq
			} else {
				var apiErr *jetstream.APIError
				if errors.As(o.err, &apiErr) && apiErr.ErrorCode == 10071 {
					conflicts++
					if sampleConflictErr == "" {
						sampleConflictErr = apiErr.Error()
					}
				} else {
					otherErrs++
				}
			}
		}
		strict := wins == 1 && conflicts == goroutines-1 && otherErrs == 0 && winSeq == expected+1
		if !strict {
			casAllStrict = false
		}
		rec := map[string]any{
			"kind":                "cas_contention",
			"round":               r,
			"expected_last_seq":   expected,
			"goroutines":          goroutines,
			"wins":                wins,
			"conflicts_10071":     conflicts,
			"other_errors":        otherErrs,
			"winner_seq":          winSeq,
			"sample_conflict_err": sampleConflictErr,
			"strict_1_win_7_loss": strict,
		}
		roundRecords = append(roundRecords, rec)
		if err := tw.Write(rec); err != nil {
			return nil, err
		}
	}
	if !casAllStrict {
		return nil, fmt.Errorf("8 并发 CAS 竞争未满足严格 1 胜 7 冲突")
	}

	// --- 子实验 2C：过期写者首条写入拦截 ---
	infoNow, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	staleExpected := uint64(1) // 远落后于当前流尾
	_, staleErr := seqJS.Publish(ctx, streamSubjectPrefix+".board.main", []byte("stale-writer-msg"),
		jetstream.WithExpectLastSequence(staleExpected))
	var staleAPIErr *jetstream.APIError
	staleRejected := errors.As(staleErr, &staleAPIErr) && staleAPIErr.ErrorCode == 10071
	infoAfterStale, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	staleFirstWriteBlocked := staleRejected && infoAfterStale.State.LastSeq == infoNow.State.LastSeq
	if err := tw.Write(map[string]any{
		"kind":               "stale_writer_rejection",
		"current_tail":       infoNow.State.LastSeq,
		"stale_expected_seq": staleExpected,
		"rejected_10071":     staleRejected,
		"error":              staleErr.Error(),
		"tail_unchanged":     infoAfterStale.State.LastSeq == infoNow.State.LastSeq,
	}); err != nil {
		return nil, err
	}
	if !staleFirstWriteBlocked {
		return nil, fmt.Errorf("过期写者首条拦截失败: err=%v", staleErr)
	}

	// --- 子实验 2D：短去重窗（5s）过期重发穿透复现 + 永久 OpKey/intent_digest 账本拦截 ---
	// 同步更新模拟定序器流尾指针，确保与实际流尾一致
	seqMu.Lock()
	lastSeq = infoAfterStale.State.LastSeq
	seqMu.Unlock()

	msgID := "op-dedup-window-test"
	ack1, err := seqJS.Publish(ctx, streamSubjectPrefix+".board.main", []byte("dedup-payload"),
		jetstream.WithMsgID(msgID))
	if err != nil {
		return nil, err
	}
	// 窗内重发：应被 JetStream 原生去重
	ackInWindow, err := seqJS.Publish(ctx, streamSubjectPrefix+".board.main", []byte("dedup-payload"),
		jetstream.WithMsgID(msgID))
	if err != nil {
		return nil, err
	}
	// 等待超过 5s 去重窗口，模拟丢 PubAck 后超时重发
	time.Sleep(5500 * time.Millisecond)
	ackPostWindow, err := seqJS.Publish(ctx, streamSubjectPrefix+".board.main", []byte("dedup-payload"),
		jetstream.WithMsgID(msgID))
	if err != nil {
		return nil, err
	}
	dedupWindowPenetrated := ackInWindow.Duplicate && ackInWindow.Sequence == ack1.Sequence &&
		!ackPostWindow.Duplicate && ackPostWindow.Sequence == ack1.Sequence+1

	// 验证 M3 永久 OpKey 账本：对同一 OpKey（op-ingress-1，已远超 5s 去重窗）重发同文与异文
	// 1) 同 OpKey + 同 intent_digest → 幂等返回原回执 seq=1，不追加新事件
	respSame, err := cliConn.Request(ingressSubject, reqBytes, 3*time.Second)
	if err != nil {
		return nil, err
	}
	var repSame ingressReply
	_ = json.Unmarshal(respSame.Data, &repSame)

	// 2) 同 OpKey + 改目标/改载荷（不同 intent_digest）→ 永久拒绝 IDEMPOTENCY_CONFLICT
	conflictReq, _ := json.Marshal(ingressIntent{
		Key:     opKey{Issuer: "hub1", SubjectID: "agent-a", TargetScope: "hub1/swarm/sw1", OpID: "op-ingress-1"},
		To:      "@other-target",
		Payload: "hello via streamless ingress",
	})
	respConflict, err := cliConn.Request(ingressSubject, conflictReq, 3*time.Second)
	if err != nil {
		return nil, err
	}
	var repConflict ingressReply
	_ = json.Unmarshal(respConflict.Data, &repConflict)

	infoFinal, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	permanentLedgerVerified := repSame.Status == "ACCEPTED" && repSame.Idempotent && repSame.Seq == 1 &&
		repConflict.Status == "REJECTED" && repConflict.Reason == "IDEMPOTENCY_CONFLICT" &&
		infoFinal.State.LastSeq == ackPostWindow.Sequence

	if err := tw.Write(map[string]any{
		"kind":                       "dedup_window_and_permanent_opkey",
		"stream_dedup_window":        "5s",
		"first_publish_seq":          ack1.Sequence,
		"in_window_dup":              ackInWindow.Duplicate,
		"in_window_seq":              ackInWindow.Sequence,
		"post_window_wait_ms":        5500,
		"post_window_dup":            ackPostWindow.Duplicate,
		"post_window_new_seq":        ackPostWindow.Sequence,
		"native_dedup_penetrated":    dedupWindowPenetrated,
		"opkey_same_intent_reply":    repSame,
		"opkey_conflict_reply":       repConflict,
		"permanent_ledger_verified":  permanentLedgerVerified,
		"stream_tail_unchanged":      infoFinal.State.LastSeq == ackPostWindow.Sequence,
	}); err != nil {
		return nil, err
	}
	if !dedupWindowPenetrated || !permanentLedgerVerified {
		return nil, fmt.Errorf("去重窗复现或永久 OpKey 校验失败: penetrated=%v ledger=%v", dedupWindowPenetrated, permanentLedgerVerified)
	}

	if err := tw.Write(map[string]any{
		"kind":                    "verdict",
		"op":                      "expected-last-seq",
		"outcome":                 "PASS",
		"acl_isolated_100pct":     aclIsolated,
		"cas_1_win_7_conflict":    casAllStrict,
		"stale_writer_blocked":    staleFirstWriteBlocked,
		"native_dedup_penetrated": dedupWindowPenetrated,
		"permanent_opkey_proven":  permanentLedgerVerified,
		"notes":                   "无流 ingress + 流写 ACL 实现 100% 绕过拒收；8 并发 CAS 连续 3 轮严格 1 胜 7 冲突（错误码 10071）；过期写者首条即拒；5s 原生 Nats-Msg-Id 去重窗过期后重发直接穿透并分配新序号，实证 M3 永久 OpKey + 全语义 intent_digest 账本不可或缺。",
	}); err != nil {
		return nil, err
	}

	return map[string]any{
		"trace":                   tracePath,
		"acl_isolated_100pct":     aclIsolated,
		"cas_rounds":              len(roundRecords),
		"cas_strict_1_win_7_loss": casAllStrict,
		"stale_writer_blocked":    staleFirstWriteBlocked,
		"native_dedup_penetrated": dedupWindowPenetrated,
		"permanent_opkey_proven":  permanentLedgerVerified,
	}, nil
}
