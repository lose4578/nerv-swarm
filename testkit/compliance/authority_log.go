// Package compliance 提供 nerv 平台 M1–M5 跨模块黑盒合规测试套件。
// 严格遵循 Doc 05 §2.1「Fake–Real 零偏差」铁律：Fake 与 Real 实现均必须通过同一套断言。
// 本包仅允许在 *_test.go 中导入，严禁进入生产二进制依赖闭包。
package compliance

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// AssertFakeRealEquivalence 运行 Fake 与 Real 同源合规套件，强校验两者均通过（零“Fake 过而 Real 挂”偏差）。
func AssertFakeRealEquivalence(t *testing.T, suiteName string, runFake, runReal func(t *testing.T)) {
	t.Helper()
	t.Run(suiteName+"/Fake", runFake)
	t.Run(suiteName+"/Real", runReal)
}

// RunAuthorityLogComplianceSuite 校验任意 spi.AuthorityLog 实现的防裁切配置、条件追加 CAS、读取与链式流尾不变量。
func RunAuthorityLogComplianceSuite(t *testing.T, newLog func(t *testing.T) spi.AuthorityLog) {
	t.Helper()

	t.Run("StreamConfigInvariants", func(t *testing.T) {
		ctx := context.Background()
		log := newLog(t)
		sk := sampleStreamKey("hub-comp", "sw-invariants", 1)

		// 违反防裁切不变量的配置必须被硬拒绝
		badCases := []spi.AuthorityStreamConfig{
			{StreamKey: sk, DenyDelete: false, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: true},
			{StreamKey: sk, DenyDelete: true, DenyPurge: false, AllowRollup: false, DiscardNew: true, SyncAlways: true},
			{StreamKey: sk, DenyDelete: true, DenyPurge: true, AllowRollup: true, DiscardNew: true, SyncAlways: true},
			{StreamKey: sk, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: false, SyncAlways: true},
			{StreamKey: sk, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: false},
		}
		for i, bad := range badCases {
			if err := log.EnsureStream(ctx, bad); err == nil {
				t.Fatalf("不合规流配置 #%d 必须被拒绝", i)
			}
		}

		good := validStreamConfig(sk)
		if err := log.EnsureStream(ctx, good); err != nil {
			t.Fatalf("合规权威流 EnsureStream 失败: %v", err)
		}
	})

	t.Run("ConditionalAppendReadAndTailChain", func(t *testing.T) {
		ctx := context.Background()
		log := newLog(t)
		sk := sampleStreamKey("hub-comp", "sw-append", 1)
		if err := log.EnsureStream(ctx, validStreamConfig(sk)); err != nil {
			t.Fatalf("EnsureStream 失败: %v", err)
		}

		genesis, err := spi.GenesisDigest(sk)
		if err != nil {
			t.Fatalf("GenesisDigest 失败: %v", err)
		}

		prev := genesis
		var refs []*nervv1.EventRef
		for seq := uint64(1); seq <= 3; seq++ {
			env := makeComplianceEnvelope(sk, "op-seq-"+string(rune('0'+seq)), []byte("body-"+string(rune('0'+seq))))
			env.Ref = &nervv1.EventRef{StreamKey: sk, Seq: seq}
			digest, err := spi.ComputeEventDigest(prev, env)
			if err != nil {
				t.Fatalf("ComputeEventDigest #%d 失败: %v", seq, err)
			}
			env.Ref.EventDigest = digest

			ref, err := log.Append(ctx, sk, seq-1, env)
			if err != nil {
				t.Fatalf("Append #%d 失败: %v", seq, err)
			}
			if ref.GetSeq() != seq {
				t.Fatalf("Append #%d 返回序号=%d，期望=%d", seq, ref.GetSeq(), seq)
			}
			if !bytes.Equal(ref.GetEventDigest(), digest) {
				t.Fatalf("Append #%d 返回 event_digest 与链式摘要不一致", seq)
			}
			prev = digest
			refs = append(refs, ref)
		}

		// 过期 expectedLastSeq 必须返回 EXPECTED_SEQ_MISMATCH
		staleEnv := makeComplianceEnvelope(sk, "op-stale", []byte("stale"))
		if _, err := log.Append(ctx, sk, 1, staleEnv); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH {
			t.Fatalf("过期 expectedLastSeq 必须返回 EXPECTED_SEQ_MISMATCH，实际: %v", err)
		}

		// Tail 必须返回最新链尾
		tail, err := log.Tail(ctx, sk)
		if err != nil {
			t.Fatalf("Tail 失败: %v", err)
		}
		if tail.GetSeq() != 3 || !bytes.Equal(tail.GetEventDigest(), refs[2].GetEventDigest()) {
			t.Fatalf("Tail 不匹配: got seq=%d, want seq=3", tail.GetSeq())
		}

		// Read 顺序读取并校验整条哈希链
		events, err := log.Read(ctx, sk, 0, 10)
		if err != nil {
			t.Fatalf("Read 失败: %v", err)
		}
		if len(events) != 3 {
			t.Fatalf("Read 条数=%d，期望=3", len(events))
		}
		if _, err := spi.VerifyEventChain(genesis, 1, events); err != nil {
			t.Fatalf("VerifyEventChain 校验失败: %v", err)
		}

		// ReadBySeqs 定点稀疏读取
		sparse, err := log.ReadBySeqs(ctx, sk, []uint64{1, 3})
		if err != nil {
			t.Fatalf("ReadBySeqs 失败: %v", err)
		}
		if len(sparse) != 2 || sparse[0].GetRef().GetSeq() != 1 || sparse[1].GetRef().GetSeq() != 3 {
			t.Fatalf("ReadBySeqs 返回结果异常: len=%d", len(sparse))
		}
	})

	t.Run("ConcurrentCASOneWinner", func(t *testing.T) {
		ctx := context.Background()
		log := newLog(t)
		sk := sampleStreamKey("hub-comp", "sw-race", 1)
		if err := log.EnsureStream(ctx, validStreamConfig(sk)); err != nil {
			t.Fatalf("EnsureStream 失败: %v", err)
		}

		const workers = 8
		var wins atomic.Int32
		var conflicts atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})

		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				env := makeComplianceEnvelope(sk, "op-race-"+string(rune('a'+idx)), []byte("race"))
				_, err := log.Append(ctx, sk, 0, env)
				if err == nil {
					wins.Add(1)
					return
				}
				if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH {
					conflicts.Add(1)
					return
				}
				t.Errorf("并发 CAS 竞争返回非预期错误: %v", err)
			}(i)
		}

		close(start)
		wg.Wait()

		if wins.Load() != 1 || conflicts.Load() != workers-1 {
			t.Fatalf("并发 CAS 必须严格 1 胜 %d 冲突，实际 wins=%d conflicts=%d", workers-1, wins.Load(), conflicts.Load())
		}
	})
}

func sampleStreamKey(authority, scopeID string, epoch uint64) *nervv1.StreamKey {
	return &nervv1.StreamKey{
		AuthorityId: authority,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     scopeID,
		HomeEpoch:   epoch,
	}
}

func validStreamConfig(sk *nervv1.StreamKey) spi.AuthorityStreamConfig {
	return spi.AuthorityStreamConfig{
		StreamKey:   sk,
		Subjects:    []string{"nerv." + sk.GetAuthorityId() + ".swarm." + sk.GetScopeId() + ".e1.>"},
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}
}

func makeComplianceEnvelope(sk *nervv1.StreamKey, opID string, payload []byte) *nervv1.CanonicalEnvelope {
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    sk,
		OpId:            opID,
		Principal: &nervv1.Principal{
			Issuer:    sk.GetAuthorityId(),
			SubjectId: "agent-alpha",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-alice",
			NodeId:    "node-1",
		},
		AuthorityId:    sk.GetAuthorityId(),
		AuthEpoch:      1,
		SubjectSubpath: "board.main",
		From:           "@alpha",
		To:             "@beta",
		PayloadType:    "nerv.v1.MessagePostedEvent",
		Payload:        payload,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		panic(err)
	}
	env.IntentDigest = digest
	return env
}
