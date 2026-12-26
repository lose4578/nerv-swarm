package chaos_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"github.com/nerv-project/nerv/testkit/harness"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestWave2_DualProcessCooperativeMirrorPromotion120To122 验证 Wave 2 真实双进程 Hub+Node 合作式跨 domain Mirror Promotion：
//  1. 独立 OS `nervd hub` 进程 + 独立 JetStream 域（node_mac）LeafNode 建立真实 LeafNode 互联；
//  2. LeafNode 写入 #1..#120 真实链式权威事件；
//  3. Hub 建立跨域 Mirror 并由 LeafNode 执行三联封写（#121 HomeSealedEvent + 摘业务 subject + Sealed=true）；
//  4. 核验旧 Leaf 封写后任何新写立即被拒（零双写）；
//  5. Hub 追齐 #121、全量验真 #1..#121 链式 event_digest 并提升为主流；
//  6. Hub 写入首条新权威事件严格续号 #122，全链 #1..#122 摘要验真通过，且旧 Leaf 仍彻底禁写。
func TestWave2_DualProcessCooperativeMirrorPromotion120To122(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	dBin, _ := buildChaosBinaries(t)
	hubAddr := harness.ReserveLoopbackPort(t)
	natsAddr := harness.ReserveLoopbackPort(t)
	leafAddr := harness.ReserveLoopbackPort(t)
	seqUser := "nerv_sequencer"
	seqPass := "w2-mirror-pass"
	authorityID := "hub-w2-mig"

	hubProc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
		Name:   "nervd-hub-w2-mirror",
		Binary: dBin,
		Args: []string{
			"hub",
			"--data-dir", t.TempDir(),
			"--listen", hubAddr,
			"--nats-listen", natsAddr,
			"--leaf-listen", leafAddr,
			"--nats-user", seqUser,
			"--nats-pass", seqPass,
			"--authority-id", authorityID,
			"--authority-name", "Wave2 Mirror Hub",
			"--node-id", "hub-w2-proc",
			"--owner-id", "owner-alice",
			"--local-trust-only",
		},
		ReadyAddr:  hubAddr,
		ReadyDelay: 10 * time.Second,
	})
	wCtx, wCancel := context.WithTimeout(ctx, 8*time.Second)
	defer wCancel()
	if err := harness.WaitTCPReady(wCtx, leafAddr); err != nil {
		t.Fatalf("等待双进程 Hub LeafNode 就绪失败: %v\nstderr=%s", err, hubProc.Stderr())
	}

	leafURL := fmt.Sprintf("nats-leaf://%s:%s@%s", seqUser, seqPass, leafAddr)
	leafTr, err := mesh.NewTransport(mesh.Config{
		Role:            mesh.RoleNode,
		NodeID:          "node-mac-w2",
		OwnerID:         "owner-alice",
		AuthorityID:     "node_mac_w2",
		JetStreamDomain: "node_mac_w2",
		StoreDir:        t.TempDir(),
		LeafRemotes:     []mesh.LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建 Leaf Transport 失败: %v", err)
	}
	if err := leafTr.Start(ctx); err != nil {
		t.Fatalf("启动 Leaf Transport 失败: %v", err)
	}
	defer leafTr.Close(context.Background())

	// 直连独立 OS Hub 进程的嵌入式 JetStream 管理上下文
	hubNATSURL := fmt.Sprintf("nats://%s:%s@%s", seqUser, seqPass, natsAddr)
	hubNC, err := nats.Connect(hubNATSURL, nats.Timeout(5*time.Second))
	if err != nil {
		t.Fatalf("连接独立 Hub NATS 失败: %v", err)
	}
	defer hubNC.Close()
	hubJS, err := jetstream.New(hubNC)
	if err != nil {
		t.Fatalf("创建 Hub JetStream 失败: %v", err)
	}

	sk := &nervv1.StreamKey{
		AuthorityId: "node_mac_w2",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-w2-mirror",
		HomeEpoch:   1,
	}
	stableScope, err := spi.StableStreamTargetScope(sk)
	if err != nil {
		t.Fatalf("StableStreamTargetScope 失败: %v", err)
	}
	leafLog := leafTr.ConcreteAuthorityLog()
	if err := leafLog.EnsureStream(ctx, spi.AuthorityStreamConfig{
		StreamKey:   sk,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}); err != nil {
		t.Fatalf("Leaf EnsureStream 失败: %v", err)
	}

	makeBizEnv := func(seqHint uint64, opID, body string) *nervv1.CanonicalEnvelope {
		t.Helper()
		payload, _ := proto.Marshal(&nervv1.MessagePostedEvent{
			Body: body,
		})
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    sk,
			OpId:            opID,
			OpKey: &nervv1.OpKey{
				Issuer:      sk.GetAuthorityId(),
				SubjectId:   "owner-alice",
				TargetScope: stableScope,
				OpId:        opID,
			},
			Principal: &nervv1.Principal{
				Issuer:    sk.GetAuthorityId(),
				SubjectId: "owner-alice",
				Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
				OwnerId:   "owner-alice",
			},
			AuthorityId:    sk.GetAuthorityId(),
			SubjectSubpath: "board.main",
			From:           "owner-alice",
			PayloadType:    "nerv.v1.MessagePostedEvent",
			Payload:        payload,
		}
		d, err := spi.ComputeIntentDigest(env)
		if err != nil {
			t.Fatalf("ComputeIntentDigest(#%d) 失败: %v", seqHint, err)
		}
		env.IntentDigest = d
		return env
	}

	// 1. LeafNode 写入 #1..#120 真实链式权威事件
	for i := uint64(1); i <= 120; i++ {
		ref, err := leafLog.Append(ctx, sk, i-1, makeBizEnv(i, fmt.Sprintf("op-w2-mig-%03d", i), fmt.Sprintf("msg-%03d", i)))
		if err != nil || ref.GetSeq() != i {
			t.Fatalf("Leaf Append #%d 失败: ref=%+v err=%v", i, ref, err)
		}
	}

	// 2. 在独立 Hub OS 进程创建跨域 Mirror 同步 #1..#120
	streamName := mesh.StreamNameForKey(sk, false)
	if _, err := mesh.CreateCrossDomainMirror(ctx, hubJS, streamName, streamName, "node_mac_w2"); err != nil {
		t.Fatalf("CreateCrossDomainMirror 失败: %v", err)
	}

	// 3. LeafNode 执行合作式三联封写：写入 #121 HomeSealedEvent + 摘业务 subject + Sealed=true
	sealPrincipal := &nervv1.Principal{
		Issuer:    sk.GetAuthorityId(),
		SubjectId: "sequencer",
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE,
		OwnerId:   "owner-alice",
	}
	sealRes, err := mesh.SealLeafStreamForMigration(ctx, leafLog, sk, sealPrincipal, "op-w2-seal-121", authorityID)
	if err != nil || sealRes.SealSeq != 121 || sealRes.NextSeq != 122 || len(sealRes.SealDigest121) != 32 {
		t.Fatalf("SealLeafStreamForMigration(#121) 异常: res=%+v err=%v", sealRes, err)
	}

	// 4. 零双写断言 #1：旧 Leaf 封写后，本地流不可逆置 Sealed=true 且已摘除业务前缀（JetStream 2.12 空 Subjects 回填 [StreamName]），任何续写立即被拒！
	bizPrefix := mesh.SubjectPrefixForKey(sk, false)
	leafSt, err := leafTr.SequencerJetStream().Stream(ctx, streamName)
	if err != nil {
		t.Fatalf("读取旧 Leaf 流状态失败: %v", err)
	}
	leafInfoBefore, err := leafSt.Info(ctx)
	if err != nil || !leafInfoBefore.Config.Sealed || slices.Contains(leafInfoBefore.Config.Subjects, bizPrefix+".>") || leafInfoBefore.State.LastSeq != 121 {
		t.Fatalf("旧 Leaf 封写后应满足 Sealed=true、摘除业务前缀 %s.>、LastSeq=121，实际 info=%+v err=%v", bizPrefix, leafInfoBefore, err)
	}
	if _, sealWriteErr := leafLog.Append(ctx, sk, 121, makeBizEnv(122, "op-illegal-leaf-122", "must-fail-sealed")); sealWriteErr == nil {
		t.Fatal("零双写违例：旧 Leaf 封写 Sealed=true 后仍接受了新写入！")
	} else if !errors.Is(sealWriteErr, jetstream.ErrNoStreamResponse) &&
		!strings.Contains(strings.ToLower(sealWriteErr.Error()), "no response from stream") &&
		!strings.Contains(strings.ToLower(sealWriteErr.Error()), "sealed") {
		t.Fatalf("旧 Leaf 封写拒写应返回 ErrNoStreamResponse/sealed，实际 err=%v", sealWriteErr)
	}

	// 5. 独立 Hub 追齐 #121、全链核验 #1..#121 event_digest 并原地提升为主流
	promoted, err := mesh.WaitVerifyAndPromoteMirror(ctx, hubJS, streamName, sk, sealRes.SealSeq, sealRes.SealDigest121, []string{bizPrefix + ".>"}, 12*time.Second)
	if err != nil {
		t.Fatalf("WaitVerifyAndPromoteMirror(#121) 失败: %v", err)
	}

	// 6. 提升后的 Hub 新主流经标准 AuthorityLog 追加首条新消息，严格续号 #122！
	hubLog := mesh.NewNATSAuthorityLog(hubJS)
	ref122, err := hubLog.Append(ctx, sk, 121, makeBizEnv(122, "op-w2-hub-122", "post-promote-msg-122"))
	if err != nil || ref122.GetSeq() != 122 {
		t.Fatalf("提升后首条新事件必须严格续号 #122，实际 ref=%+v err=%v", ref122, err)
	}

	// 7. 零双写断言 #2：旧 Leaf 仍不可逆封存在 LastSeq=121；以旧尾号 121 续写必遭 CAS 拒绝（EXPECTED_SEQ_MISMATCH），Hub 新主流精确 122 条、#121 为 HomeSealedEvent 且全链 #1..#122 摘要连续无篡改！
	if _, postPromoteErr := leafLog.Append(ctx, sk, 121, makeBizEnv(122, "op-illegal-leaf-after-promote", "still-sealed")); postPromoteErr == nil {
		t.Fatal("零双写违例：Hub 提升后旧 Leaf 仍能按旧尾号 121 写入！")
	} else if spi.ErrorCodeOf(postPromoteErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH &&
		!strings.Contains(strings.ToLower(postPromoteErr.Error()), "no responders") &&
		!strings.Contains(strings.ToLower(postPromoteErr.Error()), "sealed") {
		t.Fatalf("Hub 提升后按旧尾号 121 写入应返 EXPECTED_SEQ_MISMATCH 或封写错误，实际 err=%v", postPromoteErr)
	}
	leafInfoAfter, err := leafSt.Info(ctx)
	if err != nil || !leafInfoAfter.Config.Sealed || slices.Contains(leafInfoAfter.Config.Subjects, bizPrefix+".>") || leafInfoAfter.State.LastSeq != 121 || leafInfoAfter.State.Msgs != 121 {
		t.Fatalf("旧 Leaf 本地流必须永久封死在 Sealed=true、摘除业务前缀、LastSeq=121、Msgs=121，实际 info=%+v err=%v", leafInfoAfter, err)
	}
	info, err := promoted.Info(ctx)
	if err != nil || info.State.LastSeq != 122 || info.State.Msgs != 122 {
		t.Fatalf("Hub 新主流状态应为 LastSeq=122 Msgs=122，实际 info=%+v err=%v", info, err)
	}

	allEnvs, err := hubLog.Read(ctx, sk, 0, 200)
	if err != nil || len(allEnvs) != 122 {
		t.Fatalf("读取提升后 Hub 全流失败: len=%d err=%v", len(allEnvs), err)
	}
	if allEnvs[120].GetPayloadType() != "nerv.v1.HomeSealedEvent" || !bytes.Equal(allEnvs[120].GetRef().GetEventDigest(), sealRes.SealDigest121) {
		t.Fatalf("#121 应为与 Leaf 封存摘要一致的 HomeSealedEvent，实际 type=%q", allEnvs[120].GetPayloadType())
	}
	genesis, err := spi.GenesisDigest(sk)
	if err != nil {
		t.Fatalf("GenesisDigest 失败: %v", err)
	}
	if _, err := spi.VerifyEventChainAtTail(sk, genesis, 1, allEnvs, ref122); err != nil {
		t.Fatalf("全链 #1..#122 链式摘要核验失败: %v", err)
	}
}

// TestWave3_AttenuatedCapabilityProofAndFailClosedUnknownKind 验证 Wave 3 M2+M3 真实联调：
//  1. 真实嵌入式 JetStream + M3 CollabEngine + M2 PolicyEngine（配置 CapRootKeys 启用 nerv.attenuated_cap.v1）；
//  2. 合法两跳 Ed25519 衰减链（根块 2 流 -> 衰减块收窄为 1 流 + 缩短 TTL + 绑定单 op_id）提交成功落盘；
//  3. 越权作用域放宽、跨 op_id 重放、过期令牌与未知 proof_kind 一律严格 fail-closed 拒收（ERROR_CODE_AUTH_DENIED）。
func TestWave3_AttenuatedCapabilityProofAndFailClosedUnknownKind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	authorityID := "hub-w3-cap"
	ownerID := "owner-alice"
	tr := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-w3-cap",
		OwnerID:     ownerID,
		AuthorityID: authorityID,
		StoreDir:    t.TempDir(),
	})
	defer tr.Close(context.Background())

	dir := t.TempDir()
	ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "state.anchor")),
		Migrations: collab.LocalStateMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer ls.Close()
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir, "projection.db"),
		Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection 失败: %v", err)
	}
	defer proj.Close()

	rootPub, rootPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hop1Pub, hop1Priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hop2Pub, hop2Priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	pe := policy.NewEngine(policy.Config{
		CapRootKeys: map[string]policy.RootCapKey{
			"root-k1": {
				KeyID:       "root-k1",
				AuthorityID: authorityID,
				PublicKey:   rootPub,
			},
		},
	})
	ce, err := collab.NewEngine(collab.Config{
		AuthorityID:  authorityID,
		LocalNodeID:  "node-w3-cap",
		AuthorityLog: tr.AuthorityLog(),
		Policy:       pe,
		LocalState:   ls,
		Projection:   proj,
		ControlBus:   tr.ControlBus(),
		PeerTransfer: tr.PeerTransfer(),
		ArtifactDir:  filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("collab.NewEngine 失败: %v", err)
	}

	skAllowed := &nervv1.StreamKey{
		AuthorityId: authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-cap-a",
		HomeEpoch:   1,
	}
	skOther := &nervv1.StreamKey{
		AuthorityId: authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-cap-b",
		HomeEpoch:   1,
	}
	stableA, _ := spi.StableStreamTargetScope(skAllowed)
	stableB, _ := spi.StableStreamTargetScope(skOther)
	descA := policy.CanonicalStreamDescriptor(skAllowed)
	descB := policy.CanonicalStreamDescriptor(skOther)

	buildSignedIntent := func(sk *nervv1.StreamKey, stableScope, opID, body string, proofKind nervv1.ProofKind, bindFn func(env *nervv1.CanonicalEnvelope) ([]byte, error)) *nervv1.SignedIntent {
		t.Helper()
		payload, _ := proto.Marshal(&nervv1.MessagePostedEvent{Body: body})
		principal := &nervv1.Principal{
			Issuer:    authorityID,
			SubjectId: "agent-worker",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   ownerID,
		}
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    sk,
			OpId:            opID,
			OpKey: &nervv1.OpKey{
				Issuer:      authorityID,
				SubjectId:   "agent-worker",
				TargetScope: stableScope,
				OpId:        opID,
			},
			Principal:      principal,
			AuthorityId:    authorityID,
			AuthEpoch:      1,
			SubjectSubpath: "board.main",
			From:           "agent-worker",
			PayloadType:    collab.PayloadMessagePosted,
			Payload:        payload,
			ProofKind:      proofKind,
		}
		d, err := spi.ComputeIntentDigest(env)
		if err != nil {
			t.Fatalf("ComputeIntentDigest 失败: %v", err)
		}
		env.IntentDigest = d
		if bindFn != nil {
			pb, err := bindFn(env)
			if err != nil {
				t.Fatalf("构造 proof_bytes 失败: %v", err)
			}
			env.ProofBytes = pb
		}
		raw, _ := proto.Marshal(env)
		return &nervv1.SignedIntent{
			ProtocolVersion:  "1.0.0",
			OpKey:            env.OpKey,
			IntentDigest:     env.IntentDigest,
			RawEnvelopeBytes: raw,
			Signer:           principal,
		}
	}

	now := time.Now()
	// 1. 根块授权 2 个流（sw-cap-a + sw-cap-b），衰减跳收窄至仅允许 sw-cap-a 且更短有效期
	rootTok, err := policy.IssueAttenuatedCap("root-k1", rootPriv, policy.CapScope{
		AuthorityID:         authorityID,
		OwnerID:             ownerID,
		MinAuthEpoch:        1,
		AllowedStreams:      []string{descA, descB},
		AllowedPayloadTypes: []string{collab.PayloadMessagePosted},
		AllowedSubjects:     []string{"agent-worker", "agent-backup"},
		ExpiresAtUnixNs:     now.Add(10 * time.Minute).UnixNano(),
	}, hop1Pub)
	if err != nil {
		t.Fatalf("IssueAttenuatedCap 失败: %v", err)
	}
	narrowTok, err := policy.AttenuateCap(rootTok, hop1Priv, policy.CapScope{
		AuthorityID:         authorityID,
		OwnerID:             ownerID,
		MinAuthEpoch:        1,
		AllowedStreams:      []string{descA},
		AllowedPayloadTypes: []string{collab.PayloadMessagePosted},
		AllowedSubjects:     []string{"agent-worker"},
		ExpiresAtUnixNs:     now.Add(5 * time.Minute).UnixNano(),
	}, hop2Pub)
	if err != nil {
		t.Fatalf("AttenuateCap 失败: %v", err)
	}

	// 正例：合法两跳衰减链提交至 sw-cap-a 必须成功落盘
	okIntent := buildSignedIntent(skAllowed, stableA, "op-cap-ok-1", "authorized-narrowed-msg",
		nervv1.ProofKind_PROOF_KIND_BISCUIT_V3,
		func(env *nervv1.CanonicalEnvelope) ([]byte, error) {
			return policy.BindAttenuatedCapToEnvelope(narrowTok, hop2Priv, env)
		},
	)
	okRes, err := ce.Submit(ctx, okIntent)
	if err != nil || okRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("合法两跳 Ed25519 衰减能力证明应放行落盘，实际 res=%+v err=%v", okRes, err)
	}

	// 负例 1：试图用已收窄至 sw-cap-a 的令牌访问 sw-cap-b -> 必须传输无错且业务拒收 ERROR_CODE_AUTH_DENIED
	outOfScopeIntent := buildSignedIntent(skOther, stableB, "op-cap-oos-2", "forbidden-other-stream",
		nervv1.ProofKind_PROOF_KIND_BISCUIT_V3,
		func(env *nervv1.CanonicalEnvelope) ([]byte, error) {
			return policy.BindAttenuatedCapToEnvelope(narrowTok, hop2Priv, env)
		},
	)
	oosRes, oosErr := ce.Submit(ctx, outOfScopeIntent)
	if oosErr != nil || oosRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || oosRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("越界访问未授权流必须返回 err=nil 且 REJECTED/ERROR_CODE_AUTH_DENIED，实际 res=%+v err=%v", oosRes, oosErr)
	}

	// 负例 2：试图在衰减跳放宽作用域（把 sw-cap-b 重新加回）-> AttenuateCap 即刻拒绝
	if _, widenErr := policy.AttenuateCap(narrowTok, hop2Priv, policy.CapScope{
		AuthorityID:         authorityID,
		OwnerID:             ownerID,
		MinAuthEpoch:        1,
		AllowedStreams:      []string{descA, descB},
		AllowedPayloadTypes: []string{collab.PayloadMessagePosted},
		AllowedSubjects:     []string{"agent-worker"},
		ExpiresAtUnixNs:     now.Add(5 * time.Minute).UnixNano(),
	}, hop1Pub); widenErr == nil {
		t.Fatal("尝试放宽作用域的衰减块必须被拒绝")
	}

	// 负例 2b：把绑定至 op-cap-ok-1 的合法 proof_bytes 重放至不同 op_id 的新信封 -> M3+M2 必须精确拒收 AUTH_DENIED
	okEnvCopy := &nervv1.CanonicalEnvelope{}
	if err := proto.Unmarshal(okIntent.GetRawEnvelopeBytes(), okEnvCopy); err != nil {
		t.Fatalf("解包 okIntent 失败: %v", err)
	}
	replayedOpIntent := buildSignedIntent(skAllowed, stableA, "op-cap-replay-2b", "replayed-proof-different-op",
		nervv1.ProofKind_PROOF_KIND_BISCUIT_V3,
		func(_ *nervv1.CanonicalEnvelope) ([]byte, error) {
			return bytes.Clone(okEnvCopy.GetProofBytes()), nil
		},
	)
	repRes, repErr := ce.Submit(ctx, replayedOpIntent)
	if repErr != nil || repRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || repRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("跨 op_id 重放绑定能力证明必须返回 err=nil 且 REJECTED/ERROR_CODE_AUTH_DENIED，实际 res=%+v err=%v", repRes, repErr)
	}

	// 负例 3：过期能力令牌 -> 必须传输无错且业务拒收 ERROR_CODE_AUTH_DENIED
	expiredTok, err := policy.IssueAttenuatedCap("root-k1", rootPriv, policy.CapScope{
		AuthorityID:         authorityID,
		OwnerID:             ownerID,
		MinAuthEpoch:        1,
		AllowedStreams:      []string{descA},
		AllowedPayloadTypes: []string{collab.PayloadMessagePosted},
		AllowedSubjects:     []string{"agent-worker"},
		ExpiresAtUnixNs:     now.Add(-1 * time.Minute).UnixNano(),
	}, hop1Pub)
	if err != nil {
		t.Fatalf("构造过期测试令牌失败: %v", err)
	}
	expIntent := buildSignedIntent(skAllowed, stableA, "op-cap-exp-3", "expired-msg",
		nervv1.ProofKind_PROOF_KIND_BISCUIT_V3,
		func(env *nervv1.CanonicalEnvelope) ([]byte, error) {
			return policy.BindAttenuatedCapToEnvelope(expiredTok, hop1Priv, env)
		},
	)
	expRes, expErr := ce.Submit(ctx, expIntent)
	if expErr != nil || expRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || expRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("过期能力证明必须返回 err=nil 且 REJECTED/ERROR_CODE_AUTH_DENIED，实际 res=%+v err=%v", expRes, expErr)
	}

	// 负例 4：未知 proof_kind -> 必须传输无错且严格 fail-closed 拒收 ERROR_CODE_AUTH_DENIED
	unknownIntent := buildSignedIntent(skAllowed, stableA, "op-cap-unk-4", "unknown-proof-kind",
		nervv1.ProofKind_PROOF_KIND_UNSPECIFIED,
		func(_ *nervv1.CanonicalEnvelope) ([]byte, error) {
			return []byte(`{"proof_kind":"nerv.unknown_future_zk.v9","payload":"opaque"}`), nil
		},
	)
	unkRes, unkErr := ce.Submit(ctx, unknownIntent)
	if unkErr != nil || unkRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || unkRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("未知 proof_kind 必须返回 err=nil 且严格 fail-closed 返 REJECTED/ERROR_CODE_AUTH_DENIED，实际 res=%+v err=%v", unkRes, unkErr)
	}

	// 权威流持久化核验：仅合法 op-cap-ok-1 落盘于 skAllowed，被拒事件零污染，skOther 零落盘。
	allowedEnvs, err := tr.AuthorityLog().Read(ctx, skAllowed, 0, 20)
	if err != nil || len(allowedEnvs) != 1 || allowedEnvs[0].GetOpId() != "op-cap-ok-1" {
		t.Fatalf("skAllowed 应仅包含合法 op-cap-ok-1 一条事件，实际 len=%d err=%v", len(allowedEnvs), err)
	}
	if otherEnvs, oErr := tr.AuthorityLog().Read(ctx, skOther, 0, 20); oErr == nil && len(otherEnvs) != 0 {
		t.Fatalf("未授权流 skOther 严禁有任何落盘事件，实际 len=%d", len(otherEnvs))
	}
}

// TestWave2_GlobalForumAndPromoteNoBlindCommit 验证 Wave 2 GlobalForumService + nervctl forum CLI + 盲评毕业回帖 + 禁论坛 blind_commit：
//  1. 经 GlobalForumService.PostGlobalForum 发中文帖，核验 BrowseGlobalForum 与 CJK FTS5 SearchGlobalForum 命中；
//  2. 经真实 nervctl forum browse/search/post CLI 命令端到端读写；
//  3. 创建 blind_round 会议室揭晓后经 promote_to_forum 毕业至 forum://<authority>/global/1 并可读；
//  4. 负测：直接向 forum://<authority>/global/1 提交盲评 INTENT_KIND_ROUND_ENTRY 必须被硬拒（永久禁止论坛 blind_commit）。
func TestWave2_GlobalForumAndPromoteNoBlindCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, cBin := buildChaosBinaries(t)
	authorityID := "hub-w2-gforum"
	ownerID := "owner-alice"
	globalScopeRef := fmt.Sprintf("forum://%s/global/1", authorityID)
	stableGlobal, err := spi.StableScopeFromURI(globalScopeRef)
	if err != nil {
		t.Fatalf("StableScopeFromURI 失败: %v", err)
	}

	hub, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    authorityID,
		AuthorityName:  "Wave2 Global Forum Hub",
		NodeID:         "hub-w2-gforum-node",
		OwnerID:        ownerID,
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	httpCli := &http.Client{Timeout: 8 * time.Second}
	gfCli := nervv1alpha1connect.NewGlobalForumServiceClient(httpCli, hub.ListenURL)
	collabCli := nervv1connect.NewCollabServiceClient(httpCli, hub.ListenURL)
	setAlice := func(h http.Header) {
		h.Set("X-Nerv-Issuer", authorityID)
		h.Set("X-Nerv-Subject", ownerID)
		h.Set("X-Nerv-Owner", ownerID)
	}

	// 1. 发公开中文帖 + Browse + CJK FTS5 Search
	postReq := connect.NewRequest(&nervv1alpha1.PostGlobalForumRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   ownerID,
			TargetScope: stableGlobal,
			OpId:        "op-w2-gforum-post-1",
		},
		Title: "架构演进备忘",
		Body:  "分布式协作神经网络已完成第一里程碑锁定，支持跨项目知识沉淀。",
	})
	setAlice(postReq.Header())
	postResp, err := gfCli.PostGlobalForum(ctx, postReq)
	if err != nil || postResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("PostGlobalForum 失败: resp=%+v err=%v", postResp, err)
	}
	postRef := postResp.Msg.GetResult().GetReceipt().GetEventRef()

	browseReq := connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{MinEventRef: postRef, Limit: 20})
	setAlice(browseReq.Header())
	browseResp, err := gfCli.BrowseGlobalForum(ctx, browseReq)
	if err != nil || len(browseResp.Msg.GetPosts()) == 0 {
		t.Fatalf("BrowseGlobalForum 失败: resp=%+v err=%v", browseResp, err)
	}

	searchReq := connect.NewRequest(&nervv1alpha1.SearchGlobalForumRequest{Query: "协作神经", MinEventRef: postRef, Limit: 10})
	setAlice(searchReq.Header())
	searchResp, err := gfCli.SearchGlobalForum(ctx, searchReq)
	if err != nil || len(searchResp.Msg.GetMatches()) == 0 {
		t.Fatalf("SearchGlobalForum(CJK) 未命中: resp=%+v err=%v", searchResp, err)
	}

	// 2. 真实 nervctl forum CLI 验证（post + browse + search）
	cliEnv := append(os.Environ(), "NERV_ENDPOINT="+hub.ListenURL)
	if out, errOut, code := runCLI(t, cBin, cliEnv, "forum", "post", "--endpoint", hub.ListenURL,
		"--title", "CLI公告", "--body", "通过命令行发布的跨项目公告内容"); code != 0 {
		t.Fatalf("nervctl forum post 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	if out, errOut, code := runCLI(t, cBin, cliEnv, "forum", "browse", "--endpoint", hub.ListenURL); code != 0 || !strings.Contains(out, "CLI公告") {
		t.Fatalf("nervctl forum browse 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	if out, errOut, code := runCLI(t, cBin, cliEnv, "forum", "search", "--endpoint", hub.ListenURL, "--query", "跨项目公告"); code != 0 || !strings.Contains(out, "跨项目公告") {
		t.Fatalf("nervctl forum search 失败: code=%d out=%s err=%s", code, out, errOut)
	}

	// 3. blind_round Room 真实盲交 + 显式揭晓核验 + promote_to_forum 毕业至 Global Forum
	roomID := "room-w2-grad"
	createReq := connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/room/" + roomID, OpId: "op-w2-grad-room"},
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          "grad to global forum",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: ownerID, Principal: &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: ownerID, OwnerId: ownerID}, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
			},
		},
	})
	setAlice(createReq.Header())
	createResp, err := collabCli.CreateRoom(ctx, createReq)
	if err != nil || createResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CreateRoom 失败: resp=%+v err=%v", createResp, err)
	}
	roomRef := createResp.Msg.GetRoomScopeRef()
	stableRoom, _ := spi.StableScopeFromURI(roomRef)

	openReq := connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: stableRoom, OpId: "op-w2-grad-open"},
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
		Round:        1,
		RoundSpec: &nervv1.BlindRoundOpenSpec{
			Round: 1, PhaseRev: 1, PromptRef: "p1", Voters: []string{ownerID}, MinQuorum: 1,
			Deadline: timestamppb.New(time.Now().Add(5 * time.Minute)), OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	})
	setAlice(openReq.Header())
	if r, err := collabCli.ControlRoom(ctx, openReq); err != nil || r.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("OpenRound 失败: resp=%+v err=%v", r, err)
	}
	entryReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: stableRoom, OpId: "op-w2-grad-entry"},
		ScopeRef: roomRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
		Round:    1,
		Body:     "盲评最终决议结论",
	})
	setAlice(entryReq.Header())
	if r, err := collabCli.PostMessage(ctx, entryReq); err != nil || r.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交盲卷失败: resp=%+v err=%v", r, err)
	}

	// 唯一投票人提交后即满员自动揭晓：核验 GetRoom 进入 REVEALED、my_commit_ref 非空且会议室流可读出揭晓正文
	getRoomReq := connect.NewRequest(&nervv1.GetRoomRequest{RoomScopeRef: roomRef})
	setAlice(getRoomReq.Header())
	roomDetail, err := collabCli.GetRoom(ctx, getRoomReq)
	if err != nil || roomDetail.Msg.GetRoom().GetState().GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED ||
		roomDetail.Msg.GetRoom().GetState().GetMyCommitRef() == "" {
		t.Fatalf("全员交卷后会议室应已自动揭晓且回填 my_commit_ref，实际 resp=%+v err=%v", roomDetail, err)
	}
	roomMsgsReq := connect.NewRequest(&nervv1.ReadMessagesRequest{ScopeRef: roomRef, Limit: 20})
	setAlice(roomMsgsReq.Header())
	roomMsgs, err := collabCli.ReadMessages(ctx, roomMsgsReq)
	if err != nil {
		t.Fatalf("读取揭晓后会议室消息失败: %v", err)
	}
	foundRevealedBody := false
	for _, m := range roomMsgs.Msg.GetMessages() {
		if strings.Contains(m.GetBody(), "盲评最终决议结论") {
			foundRevealedBody = true
			break
		}
	}
	if !foundRevealedBody {
		t.Fatalf("揭晓后会议室流中未找到盲卷正文，实际 messages=%+v", roomMsgs.Msg.GetMessages())
	}

	promReq := connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:          &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: stableRoom, OpId: "op-w2-grad-prom"},
		RoomScopeRef:   roomRef,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: globalScopeRef,
		SummaryTitle:   "盲评毕业结论",
		SummaryBody:    "经会议室盲评揭晓后正式沉淀至公共广场论坛",
	})
	setAlice(promReq.Header())
	promResp, err := collabCli.ControlRoom(ctx, promReq)
	if err != nil || promResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("promote_to_forum 至 Global Forum 失败: resp=%+v err=%v", promResp, err)
	}

	browseAfterReq := connect.NewRequest(&nervv1alpha1.BrowseGlobalForumRequest{Limit: 20})
	setAlice(browseAfterReq.Header())
	browseAfterResp, err := gfCli.BrowseGlobalForum(ctx, browseAfterReq)
	if err != nil {
		t.Fatalf("毕业后 BrowseGlobalForum 失败: %v", err)
	}
	foundGrad := false
	for _, p := range browseAfterResp.Msg.GetPosts() {
		if strings.Contains(p.GetBody(), "正式沉淀至公共广场论坛") && p.GetRef().GetSeq() > 0 {
			foundGrad = true
			break
		}
	}
	if !foundGrad {
		t.Fatalf("毕业帖未出现在 Global Forum 中: %+v", browseAfterResp.Msg.GetPosts())
	}

	// 4. 负测：严禁直接在 Global Forum 提交盲评 ROUND_ENTRY（必须精确返 REJECTED + ERROR_CODE_UNSUPPORTED_FEATURE）
	badBlindReq := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: stableGlobal, OpId: "op-w2-bad-forum-blind"},
		ScopeRef: globalScopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
		Round:    1,
		Body:     "forbidden-forum-blind-commit",
	})
	setAlice(badBlindReq.Header())
	badResp, badErr := collabCli.PostMessage(ctx, badBlindReq)
	if badErr != nil || badResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		badResp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Global Forum 提交 ROUND_ENTRY 必须返回 err=nil 且 REJECTED/ERROR_CODE_UNSUPPORTED_FEATURE，实际 resp=%+v err=%v", badResp, badErr)
	}
}

// TestWave2_SurfaceDetailCrossOwnerIsolationAndMonotonicRev 验证 Wave 2 L2 SurfaceDetailService：
//  1. Owner Alice 订阅自有 Agent 的 L2 实时详细流，收到 initial_barriers 与后续 PTY/Token chunk；
//  2. interest_rev 严格单调递增（1 -> 2 放行，重放 2 或回退 1 必拒）；
//  3. 严格跨 Owner 隔离：Owner Bob 试图订阅 Alice 的 Agent 或更新 Alice 的订阅一律返 PermissionDenied / AUTH_DENIED，
//     且向 Alice 推送的 L2 PTY 视口块绝不泄漏给 Bob 的订阅流。
func TestWave2_SurfaceDetailCrossOwnerIsolationAndMonotonicRev(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	authorityID := "hub-w2-surf"
	nodeData := t.TempDir()
	realSDK := sdk.New(sdk.WithStateRootDir(filepath.Join(nodeData, "sdk")), sdk.WithOwnerNode("owner-alice", "node-w2-surf"))
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", realSDK)

	inst, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        nodeData,
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    authorityID,
		AuthorityName:  "Wave2 Surface Hub",
		NodeID:         "node-w2-surf",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer inst.Close(context.Background())

	// 在节点上启动归属 owner-alice 与 owner-bob 的两个真实 SDK Worker 子进程（端到端验证 B-06 生产链路，零手工 Emit 注入）
	startRealWorker := func(agentID, swarmID, ownerID, instID, opID string) {
		t.Helper()
		_, startRes, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/swarm/" + swarmID, OpId: opID,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId:    agentID,
				SwarmId:    swarmID,
				OwnerId:    ownerID,
				NodeId:     "node-w2-surf",
				Role:       "worker",
				Harness:    "sdk",
				Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
				TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
			SpawnSpec:  testSDKWorkerSpawnSpec(t, instID),
			McpBaseURL: inst.MCPURL,
		})
		if err != nil || startRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("StartAgent(%s) 失败: res=%+v err=%v", agentID, startRes, err)
		}
		t.Cleanup(func() {
			_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
				Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "op-surf-cleanup-" + agentID,
			}, agentID, spi.CloseTerminateOwned)
		})
		kvDL := time.Now().Add(4 * time.Second)
		for time.Now().Before(kvDL) {
			if entry, kErr := inst.Transport.KVStore().Get(ctx, "nerv_agents", agentID); kErr == nil && len(entry.Value) > 0 {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("等待 %s 放置同步至权威 KV 超时", agentID)
	}
	startRealWorker("ag-alice", "sw-alice", "owner-alice", "inst-surf-alice", "op-surf-start-alice")
	startRealWorker("ag-bob", "sw-bob", "owner-bob", "inst-surf-bob", "op-surf-start-bob")

	surfCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(&http.Client{Timeout: 10 * time.Second}, inst.ListenURL)
	setOwner := func(h http.Header, owner string) {
		h.Set("X-Nerv-Issuer", authorityID)
		h.Set("X-Nerv-Subject", owner)
		h.Set("X-Nerv-Owner", owner)
	}

	// 1. 跨 Owner 负例：Bob 订阅 Alice 的 ag-alice 必须立即被拒 PermissionDenied
	bobBadReq := connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-evil",
		InterestRev:    1,
		AgentIds:       []string{"ag-alice"},
	})
	setOwner(bobBadReq.Header(), "owner-bob")
	bobBadStream, bobBadErr := surfCli.WatchSurfaceDetail(ctx, bobBadReq)
	if bobBadErr == nil {
		if bobBadStream.Receive() {
			t.Fatalf("跨 Owner 违例：Bob 竟成功订阅了 Alice 的 L2 详细流")
		}
		bobBadErr = bobBadStream.Err()
		_ = bobBadStream.Close()
	}
	if bobBadErr == nil || connect.CodeOf(bobBadErr) != connect.CodePermissionDenied {
		t.Fatalf("Bob 订阅 Alice L2 详细流必须返 CodePermissionDenied，实际 err=%v", bobBadErr)
	}

	// 2. 正例：Alice 订阅自有 ag-alice 并收到 initial_barriers 与 PTY 视口块
	aliceStreamCtx, aliceStreamCancel := context.WithCancel(ctx)
	defer aliceStreamCancel()
	aliceReq := connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    1,
		AgentIds:       []string{"ag-alice"},
	})
	setOwner(aliceReq.Header(), "owner-alice")
	aliceStream, err := surfCli.WatchSurfaceDetail(aliceStreamCtx, aliceReq)
	if err != nil {
		t.Fatalf("Alice WatchSurfaceDetail 失败: %v", err)
	}
	defer aliceStream.Close()

	if !aliceStream.Receive() || aliceStream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("Alice 首帧应为 initial_barriers，实际 msg=%+v err=%v", aliceStream.Msg(), aliceStream.Err())
	}

	// 3. 单调 interest_rev：2 放行，重放 2 与回退 1 必拒；Bob 篡改 Alice 订阅必拒
	upd2Req := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    2,
		AgentIds:       []string{"ag-alice"},
	})
	setOwner(upd2Req.Header(), "owner-alice")
	upd2Resp, err := surfCli.UpdateSurfaceInterest(ctx, upd2Req)
	if err != nil || upd2Resp.Msg.GetAcceptedInterestRev() != 2 {
		t.Fatalf("UpdateSurfaceInterest(rev=2) 应成功，实际 resp=%+v err=%v", upd2Resp, err)
	}

	for _, badRev := range []uint64{2, 1} {
		staleUpd := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
			SubscriptionId: "sub-alice-1",
			InterestRev:    badRev,
			AgentIds:       []string{"ag-alice"},
		})
		setOwner(staleUpd.Header(), "owner-alice")
		if _, err := surfCli.UpdateSurfaceInterest(ctx, staleUpd); err == nil {
			t.Fatalf("非严格递增 interest_rev=%d 必须被拒绝", badRev)
		}
	}

	bobHijack := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    3,
		AgentIds:       []string{"ag-bob"},
	})
	setOwner(bobHijack.Header(), "owner-bob")
	if _, err := surfCli.UpdateSurfaceInterest(ctx, bobHijack); err == nil || connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Bob 修改 Alice 订阅必须返 CodePermissionDenied，实际 err=%v", err)
	}

	// 4. 真实生产数据源（SDK Worker -> FactSurfaceChunk -> Runner OnSurfaceDetailChunk -> WatchSurfaceDetail）
	//    + 确定性跨 Owner 隔离见证（Bob 收到自有哨兵帧且严禁混入 Alice 秘密块）+ B-05 空兴趣集零匹配验证！
	bobOwnCtx, bobOwnCancel := context.WithCancel(ctx)
	defer bobOwnCancel()
	bobOwnReq := connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-own",
		InterestRev:    1,
		AgentIds:       []string{"ag-bob"},
	})
	setOwner(bobOwnReq.Header(), "owner-bob")
	bobOwnStream, err := surfCli.WatchSurfaceDetail(bobOwnCtx, bobOwnReq)
	if err != nil {
		t.Fatalf("Bob 自有 WatchSurfaceDetail 失败: %v", err)
	}
	defer bobOwnStream.Close()
	if !bobOwnStream.Receive() || bobOwnStream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("Bob 首帧应为 initial_barriers，实际 msg=%+v err=%v", bobOwnStream.Msg(), bobOwnStream.Err())
	}

	aliceChunks := make(chan *nervv1alpha1.WatchSurfaceDetailResponse, 16)
	go func() {
		for aliceStream.Receive() {
			if aliceStream.Msg().GetChunk() != nil {
				aliceChunks <- proto.Clone(aliceStream.Msg()).(*nervv1alpha1.WatchSurfaceDetailResponse)
			}
		}
	}()
	bobChunks := make(chan *nervv1alpha1.WatchSurfaceDetailResponse, 16)
	go func() {
		for bobOwnStream.Receive() {
			if bobOwnStream.Msg().GetChunk() != nil {
				bobChunks <- proto.Clone(bobOwnStream.Msg()).(*nervv1alpha1.WatchSurfaceDetailResponse)
			}
		}
	}()

	deliverRealWorkerTurn := func(agentID, ownerID, swarmID, seqTag string, seq uint64, payload string) {
		t.Helper()
		sk := &nervv1.StreamKey{AuthorityId: authorityID, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: swarmID, HomeEpoch: 1}
		if err := inst.Runtime.Runner.EnqueueEvent(ctx, agentID, &nervv1.DeliveryFrame{
			FrameVersion:   "v1",
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
			From:           ownerID,
			OwnerId:        ownerID,
			Trust:          "same_owner_open",
			ContentKind:    "board_message",
			EventRef:       &nervv1.EventRef{StreamKey: sk, Seq: seq},
			EventUri:       fmt.Sprintf("board://%s/%s/1", authorityID, swarmID),
			Payload:        []byte(payload),
			DeliveryId:     seqTag,
		}); err != nil {
			t.Fatalf("向真实 SDK Worker %s 投递回合失败: %v", agentID, err)
		}
	}

	// 4a. 向真实 SDK Worker ag-alice 投递 emit_surface 指令（绝不手工调用 EmitSurfaceDetailChunk）
	deliverRealWorkerTurn("ag-alice", "owner-alice", "sw-alice", "del-alice-1", 1, "emit_surface:pty_viewport:alice-private-pty-secret")

	waitChunk := func(ch <-chan *nervv1alpha1.WatchSurfaceDetailResponse, wantKind, wantPayload string, forbidSubstr string, wantRev uint64) {
		t.Helper()
		deadline := time.After(6 * time.Second)
		for {
			select {
			case msg := <-ch:
				c := msg.GetChunk()
				body := string(c.GetPayload())
				if forbidSubstr != "" && strings.Contains(body, forbidSubstr) {
					t.Fatalf("隔离违例：流收到禁止出现的内容 %q: msg=%+v", forbidSubstr, msg)
				}
				if c.GetChunkKind() == wantKind && body == wantPayload {
					if wantRev > 0 && msg.GetInterestRev() != wantRev {
						t.Fatalf("L2 帧 interest_rev 不符：期望 %d 实际 %d", wantRev, msg.GetInterestRev())
					}
					return
				}
			case <-deadline:
				t.Fatalf("等待真实驱动 L2 块超时: kind=%q payload=%q", wantKind, wantPayload)
			}
		}
	}
	waitChunk(aliceChunks, "pty_viewport", "alice-private-pty-secret", "", 2)

	// 4b. 确定性跨 Owner 隔离见证：紧接着驱动真实 ag-bob 发射哨兵块，Bob 必先/必仅收到自有哨兵而零收到 Alice 块！
	deliverRealWorkerTurn("ag-bob", "owner-bob", "sw-bob", "del-bob-1", 1, "emit_surface:token_delta:bob-sentinel-marker")
	waitChunk(bobChunks, "token_delta", "bob-sentinel-marker", "alice-private-pty-secret", 1)

	// 4c. B-05 空兴趣集确定性验证：Alice 将兴趣集置空（rev=3）期间 ag-alice 真实产出的块必须被过滤；恢复订阅（rev=4）后的新哨兵块正常送达！
	updEmpty := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    3,
	})
	setOwner(updEmpty.Header(), "owner-alice")
	if r, err := surfCli.UpdateSurfaceInterest(ctx, updEmpty); err != nil || r.Msg.GetAcceptedInterestRev() != 3 {
		t.Fatalf("UpdateSurfaceInterest(empty, rev=3) 失败: resp=%+v err=%v", r, err)
	}
	deliverRealWorkerTurn("ag-alice", "owner-alice", "sw-alice", "del-alice-2", 2, "emit_surface:token_delta:alice-empty-interest-filtered")
	// 等待 ag-alice 真实完成该空兴趣集回合（turn_open 恢复 false），超时直接显式失败（S2-P2-05）
	turnDone := false
	turnDoneDL := time.Now().Add(4 * time.Second)
	for time.Now().Before(turnDoneDL) {
		exp, eErr := inst.Runtime.Runner.Explain(ctx, "ag-alice")
		if eErr == nil && !exp.GetTurnOpen() && exp.GetWaitGeneration() >= 2 {
			turnDone = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !turnDone {
		t.Fatalf("等待 ag-alice 完成空兴趣集回合超时（turn_open 未回到 false 或 wait_generation < 2）")
	}

	updRestore := connect.NewRequest(&nervv1alpha1.UpdateSurfaceInterestRequest{
		SubscriptionId: "sub-alice-1",
		InterestRev:    4,
		AgentIds:       []string{"ag-alice"},
	})
	setOwner(updRestore.Header(), "owner-alice")
	if r, err := surfCli.UpdateSurfaceInterest(ctx, updRestore); err != nil || r.Msg.GetAcceptedInterestRev() != 4 {
		t.Fatalf("UpdateSurfaceInterest(restore, rev=4) 失败: resp=%+v err=%v", r, err)
	}
	deliverRealWorkerTurn("ag-alice", "owner-alice", "sw-alice", "del-alice-3", 3, "emit_surface:token_delta:alice-rev4-marker")
	waitChunk(aliceChunks, "token_delta", "alice-rev4-marker", "alice-empty-interest-filtered", 4)
}

// TestWave2_OperatorMCPFlagIsolationAndGoldenPurity 验证 Wave 2 `/mcp/v1/operator` 显式开关隔离与 Wave 1 7/8/10/13 纯净性：
//  1. 默认 EnableOperatorMCP=false：/mcp/v1/operator 不可用（404），且 Wave 1 四大静态角色端点工具数严格保持 7 / 8 / 10 / 13；
//  2. 显式 EnableOperatorMCP=true：/mcp/v1/operator 正常响应 JSON-RPC tools/list 返回非空 Operator 工具集。
func TestWave2_OperatorMCPFlagIsolationAndGoldenPurity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	listTools := func(url string) (int, []string, error) {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
		resp, err := http.Post(url, "application/json", strings.NewReader(body))
		if err != nil {
			return 0, nil, err
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return resp.StatusCode, nil, nil
		}
		var out struct {
			Result struct {
				Tools []struct {
					Name string `json:"name"`
				} `json:"tools"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return resp.StatusCode, nil, err
		}
		names := make([]string, 0, len(out.Result.Tools))
		for _, tl := range out.Result.Tools {
			names = append(names, tl.Name)
		}
		return resp.StatusCode, names, nil
	}

	// 1. 默认关闭（Wave 1 模式）
	nodeOff, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir: t.TempDir(), ListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", NATSAddr: "127.0.0.1:0",
		AuthorityID: "hub-mcp-off", NodeID: "node-mcp-off", OwnerID: "owner-alice", LocalTrustOnly: true,
		EnableOperatorMCP: false,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone(OperatorMCP=false) 失败: %v", err)
	}
	defer nodeOff.Close(context.Background())

	if status, _, err := listTools(nodeOff.MCPURL + mcp.PathOperator); err != nil || status != http.StatusNotFound {
		t.Fatalf("默认关闭时 /mcp/v1/operator 必须严格返回 404，实际 status=%d err=%v", status, err)
	}
	wantCounts := map[string]int{
		mcp.PathWorker:       7,
		mcp.PathWorkerSearch: 8,
		mcp.PathGardener:     10,
		mcp.PathGatekeeper:   13,
	}
	offToolLists := make(map[string][]string, len(wantCounts))
	for p, want := range wantCounts {
		status, tools, err := listTools(nodeOff.MCPURL + p)
		if err != nil || status != http.StatusOK || len(tools) != want {
			t.Fatalf("Wave 1 端点 %s 期望 200 且 %d 工具，实际 status=%d count=%d err=%v", p, want, status, len(tools), err)
		}
		slices.Sort(tools)
		offToolLists[p] = tools
	}

	// 2. 显式开启（Wave 2 --enable-operator-mcp）
	nodeOn, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir: t.TempDir(), ListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", NATSAddr: "127.0.0.1:0",
		AuthorityID: "hub-mcp-on", NodeID: "node-mcp-on", OwnerID: "owner-alice", LocalTrustOnly: true,
		EnableOperatorMCP: true,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone(OperatorMCP=true) 失败: %v", err)
	}
	defer nodeOn.Close(context.Background())

	status, opTools, err := listTools(nodeOn.MCPURL + mcp.PathOperator)
	if err != nil || status != http.StatusOK || len(opTools) == 0 {
		t.Fatalf("显式开启 --enable-operator-mcp 后 /mcp/v1/operator 应返回 200 且工具非空，实际 status=%d tools=%v err=%v", status, opTools, err)
	}
	// 开启 Operator 端点后，Wave 1 四个冻结端点的工具清单必须逐项完全不变（零污染）
	for p, wantList := range offToolLists {
		st, tools, err := listTools(nodeOn.MCPURL + p)
		slices.Sort(tools)
		if err != nil || st != http.StatusOK || !slices.Equal(tools, wantList) {
			t.Fatalf("开启 Operator 后冻结端点 %s 工具清单发生漂移: status=%d got=%v want=%v err=%v", p, st, tools, wantList, err)
		}
	}
}

type chaosTestCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newChaosTestCA(t *testing.T, cn string) *chaosTestCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cn, Organization: []string{cn}},
		NotBefore:             time.Now().Add(-1 * time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &chaosTestCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *chaosTestCA) issueCert(t *testing.T, cn, org string, isServer bool, notBefore, notAfter time.Time) (tls.Certificate, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	extUsage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	var ips []net.IP
	if isServer {
		extUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		ips = []net.IP{net.ParseIP("127.0.0.1")}
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: cn, Organization: []string{org}},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  extUsage,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return pair, certPEM, keyPEM
}

func writeChaosPEM(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestWave3_DualOperatorMTLSFederationAndCrossOperatorT10Revocation 验证 Wave 3 双独立 Operator mTLS 联邦与跨 Operator T10 撤权提交线：
//  1. 两个独立管理域 Operator Hub A（CA-A）与 Operator Hub B（CA-B）经真实 PEM 证书双向 mTLS 对接；
//  2. 非可信 CA（CA-Rogue）与过期客户端证书均在 TLS 握手层直接被拒；
//  3. 合法 mTLS 证书主体（CN=owner-bob）冒充 Signer.OwnerId="owner-alice" 被业务鉴权硬拒；
//  4. 合法 CA-B 客户端证书提交 nerv.v1.SignedIntent 至 Hub A 落盘并返回真实权威 Receipt，且 SyncAuthorizedStream 可读；
//  5. 跨 Operator T10 撤权提交线（ACTIVE(1) -> DENIED(2)）：Hub A 撤权 owner-bob 后，旧代与新代再次 SubmitSignedIntent 与 SyncAuthorizedStream 均立刻失败关闭拒绝；同时 Alice 同主权私域写入零受影响！
func TestWave3_DualOperatorMTLSFederationAndCrossOperatorT10Revocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	certDir := t.TempDir()
	now := time.Now()
	caA := newChaosTestCA(t, "operator-a-ca")
	caB := newChaosTestCA(t, "operator-b-ca")
	caRogue := newChaosTestCA(t, "rogue-ca")

	_, srvACertPEM, srvAKeyPEM := caA.issueCert(t, "hub-op-a", "op-a", true, now.Add(-time.Hour), now.Add(24*time.Hour))
	_, srvBCertPEM, srvBKeyPEM := caB.issueCert(t, "hub-op-b", "op-b", true, now.Add(-time.Hour), now.Add(24*time.Hour))
	cliAValid, _, _ := caA.issueCert(t, "owner-alice", "op-a", false, now.Add(-time.Hour), now.Add(24*time.Hour))
	cliBValid, _, _ := caB.issueCert(t, "owner-bob", "op-b", false, now.Add(-time.Hour), now.Add(24*time.Hour))
	cliBExpired, _, _ := caB.issueCert(t, "owner-bob", "op-b", false, now.Add(-48*time.Hour), now.Add(-24*time.Hour))
	cliRogue, _, _ := caRogue.issueCert(t, "owner-bob", "rogue", false, now.Add(-time.Hour), now.Add(24*time.Hour))

	hubA, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:                    t.TempDir(),
		ListenAddr:                 "127.0.0.1:0",
		NATSAddr:                   "127.0.0.1:0",
		LeafListenAddr:             "127.0.0.1:0",
		AuthorityID:                "hub-op-a",
		AuthorityName:              "Operator A Hub",
		NodeID:                     "node-op-a",
		OwnerID:                    "owner-alice",
		LocalTrustOnly:             true,
		FederationMTLSListenAddr:   "127.0.0.1:0",
		FederationMTLSCertFile:     writeChaosPEM(t, certDir, "a-srv.crt", srvACertPEM),
		FederationMTLSKeyFile:      writeChaosPEM(t, certDir, "a-srv.key", srvAKeyPEM),
		FederationMTLSClientCAFile: writeChaosPEM(t, certDir, "b-ca.crt", caB.certPEM),
	})
	if err != nil {
		t.Fatalf("启动 Operator Hub A 失败: %v", err)
	}
	defer hubA.Close(context.Background())

	hubB, err := app.StartHub(ctx, app.CommonFlags{
		DataDir:                    t.TempDir(),
		ListenAddr:                 "127.0.0.1:0",
		NATSAddr:                   "127.0.0.1:0",
		LeafListenAddr:             "127.0.0.1:0",
		AuthorityID:                "hub-op-b",
		AuthorityName:              "Operator B Hub",
		NodeID:                     "node-op-b",
		OwnerID:                    "owner-bob",
		LocalTrustOnly:             true,
		FederationMTLSListenAddr:   "127.0.0.1:0",
		FederationMTLSCertFile:     writeChaosPEM(t, certDir, "b-srv.crt", srvBCertPEM),
		FederationMTLSKeyFile:      writeChaosPEM(t, certDir, "b-srv.key", srvBKeyPEM),
		FederationMTLSClientCAFile: writeChaosPEM(t, certDir, "a-ca.crt", caA.certPEM),
	})
	if err != nil {
		t.Fatalf("启动 Operator Hub B 失败: %v", err)
	}
	defer hubB.Close(context.Background())

	if hubA.FederationMTLSURL == "" || hubB.FederationMTLSURL == "" {
		t.Fatalf("双 Operator Hub 必须暴露独立 mTLS 地址: A=%q B=%q", hubA.FederationMTLSURL, hubB.FederationMTLSURL)
	}

	makeMTLSClient := func(serverCAPEM []byte, clientCert tls.Certificate) *http.Client {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(serverCAPEM)
		return &http.Client{
			Timeout: 8 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion:   tls.VersionTLS12,
					RootCAs:      pool,
					Certificates: []tls.Certificate{clientCert},
				},
			},
		}
	}

	sharedSK := &nervv1.StreamKey{
		AuthorityId: "hub-op-a",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-fed-a",
		HomeEpoch:   1,
	}
	stableFed, _ := spi.StableStreamTargetScope(sharedSK)

	makeFedIntent := func(signerOwner, opID, body string, authEpoch uint64) *nervv1.SignedIntent {
		payload, _ := proto.Marshal(&nervv1.MessagePostedEvent{Body: body})
		p := &nervv1.Principal{
			Issuer:    "op-b",
			SubjectId: "operator:" + signerOwner,
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE,
			OwnerId:   signerOwner,
		}
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    sharedSK,
			OpId:            opID,
			OpKey: &nervv1.OpKey{
				Issuer:      "op-b",
				SubjectId:   p.SubjectId,
				TargetScope: stableFed,
				OpId:        opID,
			},
			Principal:      p,
			AuthorityId:    "hub-op-a",
			AuthEpoch:      authEpoch,
			SubjectSubpath: "board.main",
			From:           p.SubjectId,
			PayloadType:    collab.PayloadMessagePosted,
			Payload:        payload,
		}
		d, _ := spi.ComputeIntentDigest(env)
		env.IntentDigest = d
		raw, _ := proto.Marshal(env)
		return &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             env.OpKey,
			IntentDigest:      env.IntentDigest,
			RawEnvelopeBytes:  raw,
			Signer:            p,
			TargetAuthorityId: "hub-op-a",
		}
	}

	// 1. 非可信 Rogue CA 证书 -> TLS 握手层拒连
	rogueCli := nervv1alpha1connect.NewFederationMtlsServiceClient(makeMTLSClient(caA.certPEM, cliRogue), hubA.FederationMTLSURL)
	if _, err := rogueCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: makeFedIntent("owner-bob", "op-rogue-1", "rogue", 1),
	})); err == nil {
		t.Fatal("非可信 CA 客户端证书必须在 TLS 握手层被拒绝")
	}

	// 2. 过期客户端证书 -> TLS 握手层拒连
	expCli := nervv1alpha1connect.NewFederationMtlsServiceClient(makeMTLSClient(caA.certPEM, cliBExpired), hubA.FederationMTLSURL)
	if _, err := expCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: makeFedIntent("owner-bob", "op-expired-1", "expired", 1),
	})); err == nil {
		t.Fatal("过期客户端证书必须在 TLS 握手层被拒绝")
	}

	// 3. 合法 CA-B 证书（CN=owner-bob）试图冒充 owner-alice -> 鉴权硬拒 PermissionDenied
	validCli := nervv1alpha1connect.NewFederationMtlsServiceClient(makeMTLSClient(caA.certPEM, cliBValid), hubA.FederationMTLSURL)
	if _, spoofErr := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: makeFedIntent("owner-alice", "op-spoof-1", "spoof", 1),
	})); spoofErr == nil || connect.CodeOf(spoofErr) != connect.CodePermissionDenied {
		t.Fatalf("mTLS 证书 CN=owner-bob 冒充 Signer.OwnerId=owner-alice 必须返 CodePermissionDenied，实际 err=%v", spoofErr)
	}

	// 4. 双向 mTLS 正常业务往返：Operator B -> Hub A 与 Operator A -> Hub B 均可落盘并返回真实权威 Receipt，且 SyncAuthorizedStream 零错误读回
	okResp, err := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: makeFedIntent("owner-bob", "op-fed-ok-1", "hello-from-operator-b", 1),
	}))
	if err != nil || okResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		okResp.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("合法双 Operator mTLS SubmitSignedIntent(B->A) 失败: resp=%+v err=%v", okResp, err)
	}

	syncStream, err := validCli.SyncAuthorizedStream(ctx, connect.NewRequest(&nervv1alpha1.SyncAuthorizedStreamRequest{
		StreamKey: sharedSK,
		AuthEpoch: 1,
	}))
	if err != nil {
		t.Fatalf("SyncAuthorizedStream 失败: %v", err)
	}
	synced := 0
	for syncStream.Receive() {
		if syncStream.Msg().GetEnvelope().GetRef().GetSeq() == 1 {
			synced++
		}
	}
	syncErr := syncStream.Err()
	_ = syncStream.Close()
	if syncErr != nil || synced != 1 {
		t.Fatalf("SyncAuthorizedStream 应零错误同步到 seq=1 事件，实际 synced=%d err=%v", synced, syncErr)
	}

	// 反向验证：Operator A（CA-A 客户端证书）-> Hub B mTLS 正常提交
	sharedSKB := &nervv1.StreamKey{AuthorityId: "hub-op-b", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-fed-b", HomeEpoch: 1}
	stableFedB, _ := spi.StableStreamTargetScope(sharedSKB)
	payloadA2B, _ := proto.Marshal(&nervv1.MessagePostedEvent{Body: "hello-from-operator-a-to-b"})
	principalA := &nervv1.Principal{Issuer: "op-a", SubjectId: "operator:owner-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE, OwnerId: "owner-alice"}
	envA2B := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    sharedSKB,
		OpId:            "op-fed-a-to-b-1",
		OpKey:           &nervv1.OpKey{Issuer: "op-a", SubjectId: principalA.SubjectId, TargetScope: stableFedB, OpId: "op-fed-a-to-b-1"},
		Principal:       principalA,
		AuthorityId:     "hub-op-b",
		AuthEpoch:       1,
		SubjectSubpath:  "board.main",
		From:            principalA.SubjectId,
		PayloadType:     collab.PayloadMessagePosted,
		Payload:         payloadA2B,
	}
	dA2B, _ := spi.ComputeIntentDigest(envA2B)
	envA2B.IntentDigest = dA2B
	rawA2B, _ := proto.Marshal(envA2B)
	cliAToB := nervv1alpha1connect.NewFederationMtlsServiceClient(makeMTLSClient(caB.certPEM, cliAValid), hubB.FederationMTLSURL)
	respA2B, err := cliAToB.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
		Intent: &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             envA2B.OpKey,
			IntentDigest:      envA2B.IntentDigest,
			RawEnvelopeBytes:  rawA2B,
			Signer:            principalA,
			TargetAuthorityId: "hub-op-b",
		},
	}))
	if err != nil || respA2B.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		respA2B.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("合法双向 mTLS SubmitSignedIntent(A->B) 失败: resp=%+v err=%v", respA2B, err)
	}

	// 5. 跨 Operator T10 撤权提交线（ACTIVE(1) -> DENIED(2)）：撤权后旧代与新代全部即刻被拒，且 Alice 私域零受影响！
	httpCli := &http.Client{Timeout: 8 * time.Second}
	fedCliA := nervv1connect.NewFederationServiceClient(httpCli, hubA.ListenURL)
	collabCliA := nervv1connect.NewCollabServiceClient(httpCli, hubA.ListenURL)
	revReq := connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      "hub-op-a",
			SubjectId:   "owner-alice",
			TargetScope: "hub-op-a/peer/owner-bob",
			OpId:        "op-w3-t10-revoke-bob",
		},
		PeerOwnerId:       "owner-bob",
		ExpectedAuthEpoch: 1,
		Reason:            "cross-operator T10 revocation commit line",
	})
	revReq.Header().Set("X-Nerv-Issuer", "hub-op-a")
	revReq.Header().Set("X-Nerv-Subject", "owner-alice")
	revReq.Header().Set("X-Nerv-Owner", "owner-alice")
	revResp, err := fedCliA.RevokePeer(ctx, revReq)
	if err != nil || revResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		!revResp.Msg.GetStatus().GetAccessClosed() || revResp.Msg.GetStatus().GetAuthEpoch() < 2 {
		t.Fatalf("Hub A RevokePeer(owner-bob) 失败: resp=%+v err=%v", revResp, err)
	}
	statusReq := connect.NewRequest(&nervv1.GetRevocationStatusRequest{PeerOwnerId: "owner-bob"})
	statusReq.Header().Set("X-Nerv-Issuer", "hub-op-a")
	statusReq.Header().Set("X-Nerv-Subject", "owner-alice")
	statusReq.Header().Set("X-Nerv-Owner", "owner-alice")
	statusResp, err := fedCliA.GetRevocationStatus(ctx, statusReq)
	if err != nil || !statusResp.Msg.GetStatus().GetAccessClosed() || statusResp.Msg.GetStatus().GetAuthEpoch() < 2 {
		t.Fatalf("GetRevocationStatus 应确认撤权已生效（AccessClosed=true, epoch>=2），实际 resp=%+v err=%v", statusResp, err)
	}

	// 撤权后 Bob 以旧代(1)与新代(2)再次提交与同步均必须严格返 CodePermissionDenied（或明确业务 AUTH_DENIED）拒绝！
	for _, epoch := range []uint64{1, 2} {
		resp, submitErr := validCli.SubmitSignedIntent(ctx, connect.NewRequest(&nervv1alpha1.SubmitSignedIntentRequest{
			Intent: makeFedIntent("owner-bob", fmt.Sprintf("op-fed-after-revoke-e%d", epoch), "blocked", epoch),
		}))
		if submitErr != nil {
			if connect.CodeOf(submitErr) != connect.CodePermissionDenied {
				t.Fatalf("跨 Operator T10：撤权后 auth_epoch=%d SubmitSignedIntent 应返 CodePermissionDenied，实际 err=%v", epoch, submitErr)
			}
		} else if resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			resp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			t.Fatalf("跨 Operator T10：撤权后 auth_epoch=%d SubmitSignedIntent 应返 REJECTED/AUTH_DENIED，实际 resp=%+v", epoch, resp.Msg)
		}

		postRevSync, syncRevErr := validCli.SyncAuthorizedStream(ctx, connect.NewRequest(&nervv1alpha1.SyncAuthorizedStreamRequest{
			StreamKey: sharedSK,
			AuthEpoch: epoch,
		}))
		if syncRevErr == nil {
			if postRevSync.Receive() {
				t.Fatalf("跨 Operator T10 违例：撤权后 auth_epoch=%d SyncAuthorizedStream 仍吐出事件", epoch)
			}
			syncRevErr = postRevSync.Err()
			_ = postRevSync.Close()
		}
		if syncRevErr == nil || connect.CodeOf(syncRevErr) != connect.CodePermissionDenied {
			t.Fatalf("跨 Operator T10：撤权后 auth_epoch=%d SyncAuthorizedStream 必须返 CodePermissionDenied，实际 err=%v", epoch, syncRevErr)
		}
	}

	// 6. 对照验证：Alice 同主权私域提交零误拒
	aliceScope := "board://hub-op-a/sw-alice-private/1"
	aliceStable, _ := spi.StableScopeFromURI(aliceScope)
	alicePost := connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey: &nervv1.OpKey{
			Issuer: "hub-op-a", SubjectId: "owner-alice", TargetScope: aliceStable, OpId: "op-alice-private-after-revoke",
		},
		ScopeRef: aliceScope,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "alice private stream unaffected by bob revocation",
	})
	alicePost.Header().Set("X-Nerv-Issuer", "hub-op-a")
	alicePost.Header().Set("X-Nerv-Subject", "owner-alice")
	alicePost.Header().Set("X-Nerv-Owner", "owner-alice")
	aliceResp, err := collabCliA.PostMessage(ctx, alicePost)
	if err != nil || aliceResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Alice 同主权私域流在撤权 Bob 后应零受影响，实际 resp=%+v err=%v", aliceResp, err)
	}
}
