package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testPrincipal(owner, subject string) *nervv1.Principal {
	return &nervv1.Principal{
		Issuer:    "hub1",
		SubjectId: subject,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:   owner,
		NodeId:    "node1",
	}
}

func makeEnvelope(sk *nervv1.StreamKey, opID, subpath, payload string) *nervv1.CanonicalEnvelope {
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    proto.Clone(sk).(*nervv1.StreamKey),
		OpId:            opID,
		Principal:       testPrincipal("alice", "agent-a"),
		AuthorityId:     sk.GetAuthorityId(),
		SubjectSubpath:  subpath,
		From:            "@agent-a",
		To:              "@all",
		PayloadType:     "nerv.v1.MessagePostedEvent",
		Payload:         []byte(payload),
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		panic(err)
	}
	env.IntentDigest = digest
	return env
}

func startStandaloneTransport(t *testing.T, pub ed25519.PublicKey, priv ed25519.PrivateKey) *Transport {
	t.Helper()
	tr, err := NewTransport(Config{
		Role:            RoleStandalone,
		NodeID:          "node-test",
		OwnerID:         "alice",
		AuthorityID:     "hub1",
		StoreDir:        t.TempDir(),
		HubVerifyPubKey: pub,
		HubSignPrivKey:  priv,
	})
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	ctx := context.Background()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("Start 失败: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close(context.Background()) })
	return tr
}

func TestAuthorityLogInvariantsCASAndRecovery(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tr := startStandaloneTransport(t, pub, priv)
	ctx := context.Background()
	log := tr.ConcreteAuthorityLog()

	sk := &nervv1.StreamKey{
		AuthorityId: "hub1",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw1",
		HomeEpoch:   1,
	}

	// 1. 必须拒绝任何削弱防裁切不变量的流配置
	badCfg := spi.AuthorityStreamConfig{
		StreamKey:   sk,
		DenyDelete:  false,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}
	if err := log.EnsureStream(ctx, badCfg); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("期望削弱配置被拒 PROFILE_POLICY_VIOLATION，实际: %v", err)
	}

	// 2. 合法配置创建权威流
	goodCfg := spi.AuthorityStreamConfig{
		StreamKey:   sk,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}
	if err := log.EnsureStream(ctx, goodCfg); err != nil {
		t.Fatalf("EnsureStream 失败: %v", err)
	}

	// 3. 验证普通客户端连接（clientConn）严禁绕过定序器直接发布流 subject
	cliJS, err := jetstream.New(tr.clientConn)
	if err != nil {
		t.Fatalf("创建 client JetStream 失败: %v", err)
	}
	pubCtx, pubCancel := context.WithTimeout(ctx, 400*time.Millisecond)
	_, bypassErr := cliJS.Publish(pubCtx, SubjectPrefixForKey(sk, false)+".board.main", []byte("bypass"))
	pubCancel()
	if bypassErr == nil {
		t.Fatalf("期望普通客户端绕过定序器发布流 subject 被 ACL 拒绝")
	}

	// 4. 8 并发 CAS Append 竞争：严格 1 胜 7 EXPECTED_SEQ_MISMATCH
	const workers = 8
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			_, err := log.Append(ctx, sk, 0, makeEnvelope(sk, "op-cas-"+string(rune('a'+idx)), "board.main", "msg"))
			errs <- err
		}(i)
	}
	close(startCh)
	wg.Wait()
	close(errs)

	wins, conflicts := 0, 0
	for err := range errs {
		if err == nil {
			wins++
		} else if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH {
			conflicts++
		} else {
			t.Fatalf("CAS 竞争出现非预期错误: %v", err)
		}
	}
	if wins != 1 || conflicts != workers-1 {
		t.Fatalf("期望严格 1 胜 7 冲突，实际 wins=%d conflicts=%d", wins, conflicts)
	}

	// 追加第 2、3 条并验证 Read / ReadBySeqs / Tail
	ref2, err := log.Append(ctx, sk, 1, makeEnvelope(sk, "op-2", "board.main", "msg-2"))
	if err != nil || ref2.GetSeq() != 2 {
		t.Fatalf("追加 #2 失败: ref=%v err=%v", ref2, err)
	}
	ref3, err := log.Append(ctx, sk, 2, makeEnvelope(sk, "op-3", "board.main", "msg-3"))
	if err != nil || ref3.GetSeq() != 3 {
		t.Fatalf("追加 #3 失败: ref=%v err=%v", ref3, err)
	}
	evs, err := log.Read(ctx, sk, 1, 10)
	if err != nil || len(evs) != 2 || evs[0].GetRef().GetSeq() != 2 || evs[1].GetRef().GetSeq() != 3 {
		t.Fatalf("Read 结果异常: len=%d err=%v", len(evs), err)
	}
	bySeq, err := log.ReadBySeqs(ctx, sk, []uint64{1, 3})
	if err != nil || len(bySeq) != 2 || bySeq[1].GetRef().GetSeq() != 3 {
		t.Fatalf("ReadBySeqs 异常: %v", err)
	}
	tail, err := log.Tail(ctx, sk)
	if err != nil || tail.GetSeq() != 3 || !bytes.Equal(tail.GetEventDigest(), ref3.GetEventDigest()) {
		t.Fatalf("Tail 不一致: %v err=%v", tail, err)
	}

	// 5. VerifyStartupChain 正常通过后，再注入截断检查点 (seq=5 > disk=3) 验证触发 RECOVERY_REQUIRED 并冻结写入
	if err := log.VerifyStartupChain(ctx, sk, ref3); err != nil {
		t.Fatalf("正常检查点启动校验失败: %v", err)
	}
	fakeAhead := &nervv1.EventRef{StreamKey: sk, Seq: 5, EventDigest: ref3.GetEventDigest()}
	if err := log.VerifyStartupChain(ctx, sk, fakeAhead); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("期望截断检测触发 RECOVERY_REQUIRED，实际: %v", err)
	}
	if _, err := log.Append(ctx, sk, 3, makeEnvelope(sk, "op-4", "board.main", "blocked")); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("RECOVERY_REQUIRED 状态必须冻结全部新写入，实际: %v", err)
	}
}

func TestKVStoreCASAndWatch(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tr := startStandaloneTransport(t, pub, priv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv := tr.KVStore()

	if _, err := kv.Get(ctx, "seen", "k1"); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("期望不存在键返 NOT_FOUND，实际: %v", err)
	}

	watchCh, err := kv.Watch(ctx, "seen", ">")
	if err != nil {
		t.Fatalf("Watch 失败: %v", err)
	}

	rev1, err := kv.Create(ctx, "seen", "k1", []byte("v1"))
	if err != nil || rev1 == 0 {
		t.Fatalf("Create 失败: rev=%d err=%v", rev1, err)
	}
	if _, err := kv.Create(ctx, "seen", "k1", []byte("dup")); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("重复 Create 期望 EXPECTED_REV_MISMATCH，实际: %v", err)
	}

	rev2, err := kv.Update(ctx, "seen", "k1", []byte("v2"), rev1)
	if err != nil || rev2 <= rev1 {
		t.Fatalf("Update 失败: rev2=%d err=%v", rev2, err)
	}
	if _, err := kv.Update(ctx, "seen", "k1", []byte("stale"), rev1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("过期版本 Update 期望 EXPECTED_REV_MISMATCH，实际: %v", err)
	}

	got, err := kv.Get(ctx, "seen", "k1")
	if err != nil || string(got.Value) != "v2" || got.Revision != rev2 {
		t.Fatalf("Get 结果异常: %+v err=%v", got, err)
	}

	if err := kv.Delete(ctx, "seen", "k1", rev1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("过期版本 Delete 期望 EXPECTED_REV_MISMATCH，实际: %v", err)
	}
	if err := kv.Delete(ctx, "seen", "k1", rev2); err != nil {
		t.Fatalf("精确版本 Delete 失败: %v", err)
	}

	// 验证 Watch 收到更新与删除事件
	sawDelete := false
	deadline := time.After(3 * time.Second)
	for !sawDelete {
		select {
		case ev := <-watchCh:
			if ev.Entry.Key == "k1" && ev.Deleted {
				sawDelete = true
			}
		case <-deadline:
			t.Fatalf("等待 KV Watch 删除通知超时")
		}
	}

	// P1-11 回归：Watch("owner/") 严守精确键匹配语义，绝不把斜杠尾缀自动扩展为前缀匹配 "owner/alice"
	slashCh, err := kv.Watch(ctx, "seen", "owner/")
	if err != nil {
		t.Fatalf("Watch owner/ 失败: %v", err)
	}
	if _, err := kv.Put(ctx, "seen", "owner/alice", []byte("child")); err != nil {
		t.Fatalf("Put owner/alice 失败: %v", err)
	}
	select {
	case ev := <-slashCh:
		t.Fatalf("Watch(\"owner/\") 不应匹配前缀子键 owner/alice，实际收到: %+v", ev)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestControlBusIngressAndDurableSub(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tr := startStandaloneTransport(t, pub, priv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bus := tr.ConcreteControlBus()

	ingressSubj := "nerv.hub1.ingress.sw1"
	unsub, err := bus.RegisterIngressHandler(ingressSubj, func(_ context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		return &nervv1.OpResult{
			Key:    intent.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Receipt: &nervv1.Receipt{
				OpKey:         intent.GetOpKey(),
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				AuthorityId:   "hub1",
			},
		}, nil
	})
	if err != nil {
		t.Fatalf("注册 ingress 失败: %v", err)
	}
	defer unsub()

	intent := &nervv1.SignedIntent{
		ProtocolVersion: "1.0.0",
		OpKey: &nervv1.OpKey{
			Issuer:      "hub1",
			SubjectId:   "agent-a",
			TargetScope: "hub1/swarm/sw1",
			OpId:        "op-bus-1",
		},
		Signer:            testPrincipal("alice", "agent-a"),
		TargetAuthorityId: "hub1",
		AuthEpoch:         1,
	}
	res, err := bus.Submit(ctx, ingressSubj, intent)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Submit 失败: res=%v err=%v", res, err)
	}

	// 跨进程控制事件持久发布与 per-node subject 过滤订阅
	sub, err := bus.SubscribeControl(ctx, "node1-ctl", "nerv.ctl.node1.>")
	if err != nil {
		t.Fatalf("SubscribeControl 失败: %v", err)
	}
	defer sub.Close()

	sk := &nervv1.StreamKey{AuthorityId: "hub1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw1", HomeEpoch: 1}
	if err := bus.PublishControl(ctx, "nerv.ctl.node1.card.decided", makeEnvelope(sk, "op-ctl-1", "ctl.card.decided", "allow")); err != nil {
		t.Fatalf("PublishControl 失败: %v", err)
	}
	if err := bus.PublishControl(ctx, "nerv.ctl.node2.card.decided", makeEnvelope(sk, "op-ctl-2", "ctl.card.decided", "other-node")); err != nil {
		t.Fatalf("PublishControl node2 失败: %v", err)
	}

	select {
	case cm := <-sub.Events():
		if cm.Subject != "nerv.ctl.node1.card.decided" || cm.Envelope.GetOpId() != "op-ctl-1" {
			t.Fatalf("收到意外控制事件: %+v", cm)
		}
		if err := sub.Ack(ctx, cm); err != nil {
			t.Fatalf("Ack 失败: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("等待控制事件超时")
	}

	// 验证不会串收 node2 的控制事件
	select {
	case extra := <-sub.Events():
		t.Fatalf("per-node 过滤消费者不应收到其他节点事件: %+v", extra)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestPeerTransferFailClosedAndArtifacts(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tr := startStandaloneTransport(t, pub, priv)
	ctx := context.Background()
	pt := tr.ConcretePeerTransfer()
	pt.RegisterPeerAddr("node-self", "http://"+pt.ListenAddr())
	pt.SetGitBundleProvider(func(_ context.Context, b *nervv1.WorkspaceBinding) ([]byte, error) {
		return []byte("GIT-BUNDLE:" + b.GetRepoId() + ":" + b.GetTreeDigest()), nil
	})

	makeCred := func(state nervv1.NodeLifecycleState, epoch uint64, exp time.Time, sign bool) *nervv1.NodeAdmissionCred {
		c := &nervv1.NodeAdmissionCred{
			OwnerId:        "alice",
			NodeId:         "node-self",
			NodePubkey:     pub,
			AllowedScopes:  []string{"board://hub1/sw1/1"},
			NodeState:      state,
			NodeStateEpoch: epoch,
			ExpiresAt:      timestamppb.New(exp),
		}
		if sign {
			if err := SignAdmissionCred(priv, c); err != nil {
				t.Fatalf("签名失败: %v", err)
			}
		}
		return c
	}

	payload := []byte("nerv-artifact-payload-verified")
	sum := sha256.Sum256(payload)
	shaHex := hex.EncodeToString(sum[:])

	// 1. 负向准入矩阵（缺凭证 / PENDING / QUARANTINED / 过期 / 旧代 / 伪造签名 100% 拒收）
	if err := pt.VerifyAdmission(ctx, nil, 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("缺凭证必须拒收: %v", err)
	}
	if err := pt.VerifyAdmission(ctx, makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING, 1, time.Now().Add(time.Hour), true), 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("PENDING 节点必须拒收: %v", err)
	}
	if err := pt.VerifyAdmission(ctx, makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED, 1, time.Now().Add(time.Hour), true), 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("QUARANTINED 节点必须拒收: %v", err)
	}
	if err := pt.VerifyAdmission(ctx, makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, 1, time.Now().Add(-time.Minute), true), 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
		t.Fatalf("过期凭证必须拒收: %v", err)
	}
	if err := pt.VerifyAdmission(ctx, makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, 1, time.Now().Add(time.Hour), true), 2); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
		t.Fatalf("旧 node_state_epoch 必须拒收: %v", err)
	}
	if err := pt.VerifyAdmission(ctx, makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, 2, time.Now().Add(time.Hour), false), 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("无签名凭证必须拒收: %v", err)
	}

	// 2. 有效 ACTIVE 凭证：PushArtifact -> FetchArtifact -> FetchGitBundle 全通
	validCred := makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, 2, time.Now().Add(time.Hour), true)
	if err := pt.PushArtifact(ctx, "node-self", validCred, shaHex, payload); err != nil {
		t.Fatalf("PushArtifact 失败: %v", err)
	}
	got, err := pt.FetchArtifact(ctx, "node-self", validCred, shaHex)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("FetchArtifact 异常: got=%q err=%v", string(got), err)
	}
	bundle, err := pt.FetchGitBundle(ctx, "node-self", validCred, &nervv1.WorkspaceBinding{
		RepoId:     "repo-1",
		TreeDigest: "tree-abc",
	})
	if err != nil || string(bundle) != "GIT-BUNDLE:repo-1:tree-abc" {
		t.Fatalf("FetchGitBundle 异常: got=%q err=%v", string(bundle), err)
	}

	// 3. PENDING 凭证调用 HTTP 端点必须被对端 403 拒收（不凭 RemoteAddr=127.0.0.1 放行！）
	pendingCred := makeCred(nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING, 2, time.Now().Add(time.Hour), true)
	if _, err := pt.FetchArtifact(ctx, "node-self", pendingCred, shaHex); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("127.0.0.1 回环请求持 PENDING 凭证必须被 403 拒收，实际: %v", err)
	}
}

func TestMultiOwnerAccountsAndRevocationDisconnect(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)

	// 1. 权威写前缀交叠必须拒绝启动
	_, err := NewTransport(Config{
		Role:        RoleHub,
		NodeID:      "hub-overlap",
		OwnerID:     "alice",
		AuthorityID: "hub1",
		StoreDir:    t.TempDir(),
		OwnerAccounts: []OwnerAccountConfig{
			{OwnerID: "alice", AllowedAuthorityPrefixes: []string{"nerv.hub1.swarm.>"}},
			{OwnerID: "bob", AllowedAuthorityPrefixes: []string{"nerv.hub1.swarm.sw1.>"}},
		},
	})
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("交叠前缀必须拒启，实际: %v", err)
	}

	// 2. 非交叠双 Owner 账户正常启动并验证 DisconnectPeerSessions 断开 Bob 不影响 Alice
	tr, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-multi",
		OwnerID:         "alice",
		AuthorityID:     "hub1",
		StoreDir:        t.TempDir(),
		HubVerifyPubKey: pub,
		HubSignPrivKey:  priv,
		OwnerAccounts: []OwnerAccountConfig{
			{
				OwnerID:                  "alice",
				SequencerUser:            "seq_alice",
				SequencerPassword:        "p1",
				ClientUser:               "cli_alice",
				ClientPassword:           "p2",
				AllowedAuthorityPrefixes: []string{"nerv.alice.>"},
			},
			{
				OwnerID:                  "bob",
				SequencerUser:            "seq_bob",
				SequencerPassword:        "p3",
				ClientUser:               "cli_bob",
				ClientPassword:           "p4",
				AllowedAuthorityPrefixes: []string{"nerv.bob.>"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	ctx := context.Background()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("Start 失败: %v", err)
	}
	defer tr.Close(ctx)

	bobDisc := make(chan struct{}, 1)
	bobConn, err := nats.Connect(tr.ClientURL(),
		nats.UserInfo("cli_bob", "p4"),
		nats.NoReconnect(),
		nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) {
			select {
			case bobDisc <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatalf("Bob 连接失败: %v", err)
	}
	defer bobConn.Close()

	aliceConn, err := tr.DialWithOwnerAccount("cli_alice", "p2")
	if err != nil {
		t.Fatalf("Alice 连接失败: %v", err)
	}
	defer aliceConn.Close()

	receipt, err := tr.DisconnectPeerSessions(ctx, "bob", 2)
	if err != nil || !receipt.GetConfirmed() {
		t.Fatalf("DisconnectPeerSessions 失败: receipt=%v err=%v", receipt, err)
	}
	select {
	case <-bobDisc:
	case <-time.After(3 * time.Second):
		t.Fatalf("期望 Bob 活跃会话被立即断开")
	}
	if err := aliceConn.Flush(); err != nil {
		t.Fatalf("撤权 Bob 不应影响 Alice 同主权会话: %v", err)
	}
	// 验证同 Hub 多 Owner 模式下 Alice 独立 Account 的 JetStream KV 正常可用
	if _, err := tr.KVStore().Put(ctx, "alice_seen", "k1", []byte("ok")); err != nil {
		t.Fatalf("多 Owner Account 下 Alice JetStream KV 应正常可用: %v", err)
	}
}

func TestDualTransportHubNodeControlBusAndKV(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	hub, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-dual",
		OwnerID:         "alice",
		AuthorityID:     "hub_dual",
		JetStreamDomain: "hub_dual",
		StoreDir:        t.TempDir(),
		LeafListenPort:  -1,
	})
	if err != nil {
		t.Fatalf("创建 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(ctx)

	leafURL := "nats-leaf://" + hub.cfg.SequencerUser + ":" + hub.cfg.SequencerPassword + "@127.0.0.1:" + itoaPort(hub.LeafNodePort())
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-worker-1",
		OwnerID:            "alice",
		AuthorityID:        "node_worker_1",
		JetStreamDomain:    "leaf_worker_1",
		HubJetStreamDomain: "hub_dual",
		HubAuthorityID:     "hub_dual",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建 Node 失败: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("启动 Node 失败: %v", err)
	}
	defer node.Close(ctx)

	// 1. Hub 注册无流 ingress，Node 跨 LeafNode 提交 SignedIntent 并拿到权威 OpResult
	ingressSubj := "nerv.hub_dual.ingress.sw1"
	unsub, err := hub.ConcreteControlBus().RegisterIngressHandler(ingressSubj, func(_ context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		return &nervv1.OpResult{
			Key:    in.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Receipt: &nervv1.Receipt{
				OpKey:         in.GetOpKey(),
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				AuthorityId:   "hub_dual",
			},
		}, nil
	})
	if err != nil {
		t.Fatalf("Hub 注册 ingress 失败: %v", err)
	}
	defer unsub()

	// 等待 Hub 订阅兴趣经 LeafNode 异步传播至 Node 侧
	time.Sleep(100 * time.Millisecond)

	res, err := node.ControlBus().Submit(ctx, ingressSubj, &nervv1.SignedIntent{
		ProtocolVersion:   "1.0.0",
		OpKey:             &nervv1.OpKey{Issuer: "hub_dual", SubjectId: "agent-w1", TargetScope: "hub_dual/swarm/sw1", OpId: "op-cross-1"},
		Signer:            testPrincipal("alice", "agent-w1"),
		TargetAuthorityId: "hub_dual",
		AuthEpoch:         1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Node 跨 LeafNode Submit 失败: res=%v err=%v", res, err)
	}

	// 2. Hub -> Node 下发 card.decided，Node -> Hub 回传 card.result（双向跨进程 ControlBus 闭环）
	nodeSub, err := node.ControlBus().SubscribeControl(ctx, "worker1-ctl", "nerv.ctl.node-worker-1.>")
	if err != nil {
		t.Fatalf("Node SubscribeControl 失败: %v", err)
	}
	defer nodeSub.Close()

	hubSub, err := hub.ControlBus().SubscribeControl(ctx, "hub-ctl", "nerv.ctl.hub.>")
	if err != nil {
		t.Fatalf("Hub SubscribeControl 失败: %v", err)
	}
	defer hubSub.Close()

	sk := &nervv1.StreamKey{AuthorityId: "hub_dual", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw1", HomeEpoch: 1}
	if err := hub.ControlBus().PublishControl(ctx, "nerv.ctl.node-worker-1.card.decided", makeEnvelope(sk, "op-card-decided", "ctl.card.decided", "approved")); err != nil {
		t.Fatalf("Hub PublishControl 失败: %v", err)
	}

	select {
	case cm := <-nodeSub.Events():
		if cm.Envelope.GetOpId() != "op-card-decided" {
			t.Fatalf("Node 收到意外事件: %+v", cm)
		}
		if err := nodeSub.Ack(ctx, cm); err != nil {
			t.Fatalf("Node Ack 失败: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Node 等待 Hub 下发 card.decided 超时")
	}

	if err := node.ControlBus().PublishControl(ctx, "nerv.ctl.hub.card.result", makeEnvelope(sk, "op-card-result", "ctl.card.result", "applied")); err != nil {
		t.Fatalf("Node PublishControl 失败: %v", err)
	}

	select {
	case cm := <-hubSub.Events():
		if cm.Envelope.GetOpId() != "op-card-result" {
			t.Fatalf("Hub 收到意外事件: %+v", cm)
		}
		if err := hubSub.Ack(ctx, cm); err != nil {
			t.Fatalf("Hub Ack 失败: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("Hub 等待 Node 回传 card.result 超时")
	}

	// 3. 验证 Node 与 Hub 经 LeafNode 共享 JetStream KVStore
	if _, err := hub.KVStore().Put(ctx, "shared_kv", "seen.u1", []byte("42")); err != nil {
		t.Fatalf("Hub KV Put 失败: %v", err)
	}
	entry, err := node.KVStore().Get(ctx, "shared_kv", "seen.u1")
	if err != nil || string(entry.Value) != "42" {
		t.Fatalf("Node 跨 LeafNode 读取 Hub KV 失败: entry=%+v err=%v", entry, err)
	}

	// 4. NEW-P0-01：Node 仅订阅自身 nerv.ctl.node.<nodeID>.>，必须自动收到 Hub 广播的
	// nerv.ctl.node.all.emergency_stop 与发往自身的 cancel_turn，且绝不串收其他节点消息。
	w1Sub, err := node.ControlBus().SubscribeControl(ctx, "worker1-node-ctl", "nerv.ctl.node.node-worker-1.>")
	if err != nil {
		t.Fatalf("Node 订阅单节点控制主题失败: %v", err)
	}
	defer w1Sub.Close()

	if err := hub.ControlBus().PublishControl(ctx, "nerv.ctl.node.all.emergency_stop", makeEnvelope(sk, "op-bcast-stop", "ctl.emergency_stop", "stop-all")); err != nil {
		t.Fatalf("Hub 广播 emergency_stop 失败: %v", err)
	}
	if err := hub.ControlBus().PublishControl(ctx, "nerv.ctl.node.node-worker-1.cancel_turn", makeEnvelope(sk, "op-w1-cancel", "ctl.cancel_turn", "cancel-w1")); err != nil {
		t.Fatalf("Hub 定向 cancel_turn 失败: %v", err)
	}
	if err := hub.ControlBus().PublishControl(ctx, "nerv.ctl.node.node-worker-2.cancel_turn", makeEnvelope(sk, "op-w2-cancel", "ctl.cancel_turn", "cancel-w2")); err != nil {
		t.Fatalf("Hub 发往 node-worker-2 的 cancel_turn 失败: %v", err)
	}

	gotOps := map[string]bool{}
	deadline := time.After(3 * time.Second)
	for len(gotOps) < 2 {
		select {
		case cm := <-w1Sub.Events():
			if cm.Envelope.GetOpId() == "op-w2-cancel" {
				t.Fatalf("node-worker-1 不应串收 node-worker-2 的控制事件: %+v", cm)
			}
			gotOps[cm.Envelope.GetOpId()] = true
			if err := w1Sub.Ack(ctx, cm); err != nil {
				t.Fatalf("Ack 失败: %v", err)
			}
		case <-deadline:
			t.Fatalf("Node 等待广播 emergency_stop 与自身 cancel_turn 超时，已收到: %v", gotOps)
		}
	}
	if !gotOps["op-bcast-stop"] || !gotOps["op-w1-cancel"] {
		t.Fatalf("预期同时收到 op-bcast-stop 与 op-w1-cancel，实际: %v", gotOps)
	}
	select {
	case extra := <-w1Sub.Events():
		t.Fatalf("不应收到多余或他节点事件: %+v", extra)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestListAuthorityStreamsAcrossRestartAndAtomicBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	storeDir := t.TempDir()

	skSwarm := &nervv1.StreamKey{AuthorityId: "hub-r", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-1", HomeEpoch: 1}
	// NEW-P0-03 回归：普通流名含 "_ESCROW_ROOM_" 子串（如 team_ESCROW_ROOM_notes）绝不得被误判跳过！
	skTricky := &nervv1.StreamKey{AuthorityId: "hub-r", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "team_ESCROW_ROOM_notes", HomeEpoch: 1}
	skRoom := &nervv1.StreamKey{AuthorityId: "hub-r", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-1", HomeEpoch: 1}
	skEscrow := &nervv1.StreamKey{AuthorityId: "hub-r", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-1", HomeEpoch: 1}

	// 1. 首次启动：创建公开权威流（含易误判流名 team_ESCROW_ROOM_notes）+ 私有盲评托管流 + KV 桶 + 控制流，并用 AppendBatch 原子写入 3 条事件
	tr1, err := NewTransport(Config{
		Role:        RoleHub,
		NodeID:      "hub-r",
		OwnerID:     "alice",
		AuthorityID: "hub-r",
		StoreDir:    storeDir,
	})
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	if err := tr1.Start(ctx); err != nil {
		t.Fatalf("Start 1 失败: %v", err)
	}

	log1 := tr1.ConcreteAuthorityLog()
	for _, cfg := range []spi.AuthorityStreamConfig{
		{StreamKey: skSwarm, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: true},
		{StreamKey: skTricky, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: true},
		{StreamKey: skRoom, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: true},
		{StreamKey: skEscrow, DenyDelete: true, DenyPurge: true, AllowRollup: false, DiscardNew: true, SyncAlways: true, PrivateEscrow: true},
	} {
		if err := log1.EnsureStream(ctx, cfg); err != nil {
			t.Fatalf("EnsureStream 失败: %v", err)
		}
	}
	if _, err := log1.Append(ctx, skTricky, 0, makeEnvelope(skTricky, "op-tricky-1", "board.main", "tricky")); err != nil {
		t.Fatalf("Append skTricky 失败: %v", err)
	}
	// 同时写入 KV 桶和控制流，验证 ListAuthorityStreams 精准过滤掉 KV_ / NERV_CTL_ / ESCROW_ROOM
	if _, err := tr1.KVStore().Put(ctx, "seen", "k1", []byte("1")); err != nil {
		t.Fatalf("KV Put 失败: %v", err)
	}
	if err := tr1.ControlBus().PublishControl(ctx, "nerv.ctl.node.n1.ping", makeEnvelope(skSwarm, "op-ctl", "ctl.ping", "ping")); err != nil {
		t.Fatalf("PublishControl 失败: %v", err)
	}

	// P1-15：原子批提交 3 条事件 -> 全部落盘 #1..#3 且链式摘要有效
	batchRefs, err := log1.AppendBatch(ctx, skSwarm, 0, []*nervv1.CanonicalEnvelope{
		makeEnvelope(skSwarm, "op-b-1", "board.main", "m1"),
		makeEnvelope(skSwarm, "op-b-2", "board.main", "m2"),
		makeEnvelope(skSwarm, "op-b-3", "board.main", "m3"),
	})
	if err != nil || len(batchRefs) != 3 || batchRefs[2].GetSeq() != 3 {
		t.Fatalf("AppendBatch 3 条失败: refs=%v err=%v", batchRefs, err)
	}

	// P1-15 原子中止：过期 expectedLastSeq=1 触发整批中止，流尾严格保持 3（零半提交！）
	if _, err := log1.AppendBatch(ctx, skSwarm, 1, []*nervv1.CanonicalEnvelope{
		makeEnvelope(skSwarm, "op-bad-1", "board.main", "bad1"),
		makeEnvelope(skSwarm, "op-bad-2", "board.main", "bad2"),
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH {
		t.Fatalf("过期 expectedLastSeq 的 AppendBatch 必须报 EXPECTED_SEQ_MISMATCH，实际: %v", err)
	}
	tailBefore, err := log1.Tail(ctx, skSwarm)
	if err != nil || tailBefore.GetSeq() != 3 {
		t.Fatalf("批提交失败后流尾必须严格保持 3，实际: %v err=%v", tailBefore, err)
	}

	// P1-15 容量超限整批中止：建小容量流，第 2 条触发 MaxBytes 超限时第 1 条也绝不落盘
	skSmall := &nervv1.StreamKey{AuthorityId: "hub-r", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-small", HomeEpoch: 1}
	if err := log1.EnsureStream(ctx, spi.AuthorityStreamConfig{
		StreamKey:   skSmall,
		MaxBytes:    512,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}); err != nil {
		t.Fatalf("EnsureStream skSmall 失败: %v", err)
	}
	bigPayload := string(bytes.Repeat([]byte("X"), 600))
	if _, err := log1.AppendBatch(ctx, skSmall, 0, []*nervv1.CanonicalEnvelope{
		makeEnvelope(skSmall, "op-s-1", "board.main", "small"),
		makeEnvelope(skSmall, "op-s-2", "board.main", bigPayload),
	}); err == nil {
		t.Fatalf("超 MaxBytes 的原子批提交必须失败")
	}
	smallTail, err := log1.Tail(ctx, skSmall)
	if err != nil || smallTail.GetSeq() != 0 {
		t.Fatalf("超容量批提交中止后流尾必须严格为 0（零半提交），实际: %v err=%v", smallTail, err)
	}

	if err := tr1.Close(ctx); err != nil {
		t.Fatalf("Close 1 失败: %v", err)
	}

	// 2. NEW-P0-03：同目录重启全新 Hub 实例，直接调 ListAuthorityStreams 枚举全部持久化权威流并逐流校验链尾
	tr2, err := NewTransport(Config{
		Role:        RoleHub,
		NodeID:      "hub-r",
		OwnerID:     "alice",
		AuthorityID: "hub-r",
		StoreDir:    storeDir,
	})
	if err != nil {
		t.Fatalf("NewTransport 2 失败: %v", err)
	}
	if err := tr2.Start(ctx); err != nil {
		t.Fatalf("Start 2 失败: %v", err)
	}
	defer tr2.Close(ctx)

	log2 := tr2.ConcreteAuthorityLog()
	listed, err := log2.ListAuthorityStreams(ctx)
	if err != nil {
		t.Fatalf("重启后 ListAuthorityStreams 失败: %v", err)
	}
	gotIDs := make(map[string]bool, len(listed))
	for _, sk := range listed {
		gotIDs[StreamKeyID(sk)] = true
	}
	if len(listed) != 4 || !gotIDs[StreamKeyID(skSwarm)] || !gotIDs[StreamKeyID(skTricky)] || !gotIDs[StreamKeyID(skRoom)] || !gotIDs[StreamKeyID(skSmall)] {
		t.Fatalf("重启枚举期望 4 条非托管权威流 (sw-1/team_ESCROW_ROOM_notes/rm-1/sw-small)，实际 len=%d ids=%v", len(listed), gotIDs)
	}
	// 无元数据旧流回退校验：普通流名含 _ESCROW_ROOM_ 仍不应被 isPrivateEscrowStream 误判，真 escrow subject 必判为 true
	if isPrivateEscrowStream(&jetstream.StreamInfo{Config: jetstream.StreamConfig{
		Name:     "NERV_hub-r_SWARM_team_ESCROW_ROOM_notes_E1",
		Subjects: []string{"nerv.hub-r.swarm.team_ESCROW_ROOM_notes.e1.>"},
	}}) {
		t.Fatalf("无元数据旧普通流名含 _ESCROW_ROOM_ 不得误判为私有托管流")
	}
	if !isPrivateEscrowStream(&jetstream.StreamInfo{Config: jetstream.StreamConfig{
		Name:     "NERV_hub-r_ESCROW_ROOM_rm-1_E1",
		Subjects: []string{"nerv.hub-r.escrow.room.rm-1.e1.>"},
	}}) {
		t.Fatalf("无元数据真 escrow.room 流必须识别为私有托管流")
	}
	if err := log2.VerifyStartupChain(ctx, skSwarm, batchRefs[2]); err != nil {
		t.Fatalf("重启后 VerifyStartupChain 校验 3 条批提交事件链失败: %v", err)
	}
}

func TestHubNodeLeafAndCooperativeMirrorPromotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	hub, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-main",
		OwnerID:         "alice",
		AuthorityID:     "hub_main",
		JetStreamDomain: "hub_main",
		StoreDir:        t.TempDir(),
		LeafListenPort:  -1,
	})
	if err != nil {
		t.Fatalf("创建 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(ctx)

	leafURL := "nats-leaf://" + hub.cfg.SequencerUser + ":" + hub.cfg.SequencerPassword + "@127.0.0.1:" + itoaPort(hub.LeafNodePort())
	leaf, err := NewTransport(Config{
		Role:            RoleNode,
		NodeID:          "node-mac",
		OwnerID:         "alice",
		AuthorityID:     "node_mac",
		JetStreamDomain: "node_mac",
		StoreDir:        t.TempDir(),
		LeafRemotes:     []LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建 Leaf 失败: %v", err)
	}
	if err := leaf.Start(ctx); err != nil {
		t.Fatalf("启动 Leaf 失败: %v", err)
	}
	defer leaf.Close(ctx)

	sk := &nervv1.StreamKey{
		AuthorityId: "node_mac",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-mig",
		HomeEpoch:   1,
	}
	leafLog := leaf.ConcreteAuthorityLog()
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

	// 写入 #1..#10
	for i := uint64(0); i < 10; i++ {
		if _, err := leafLog.Append(ctx, sk, i, makeEnvelope(sk, "op-m-"+itoaPort(int(i+1)), "board.main", "mig")); err != nil {
			t.Fatalf("Leaf Append #%d 失败: %v", i+1, err)
		}
	}

	streamName := StreamNameForKey(sk, false)
	if _, err := CreateCrossDomainMirror(ctx, hub.SequencerJetStream(), streamName, streamName, "node_mac"); err != nil {
		t.Fatalf("CreateCrossDomainMirror 失败: %v", err)
	}

	// Step 1 & 2: Leaf 写 #11 seal + 摘业务 subject + Sealed=true
	sealRes, err := SealLeafStreamForMigration(ctx, leafLog, sk, testPrincipal("alice", "seq"), "op-seal-11", "hub_main")
	if err != nil || sealRes.SealSeq != 11 || sealRes.NextSeq != 12 {
		t.Fatalf("SealLeafStreamForMigration 异常: %+v err=%v", sealRes, err)
	}

	// 验证旧 Leaf 已被封写
	if _, err := leafLog.Append(ctx, sk, 11, makeEnvelope(sk, "op-illegal", "board.main", "bad")); err == nil {
		t.Fatalf("封写后旧 Leaf 必须拒绝新写入")
	}

	// Step 3: Hub 追齐 #11、核验链式摘要并提升为主流
	bizPrefix := SubjectPrefixForKey(sk, false)
	promoted, err := WaitVerifyAndPromoteMirror(ctx, hub.SequencerJetStream(), streamName, sk, sealRes.SealSeq, sealRes.SealDigest121, []string{bizPrefix + ".>"}, 10*time.Second)
	if err != nil {
		t.Fatalf("WaitVerifyAndPromoteMirror 失败: %v", err)
	}

	// Step 4: 在 Hub 新主流写入首条新消息，严格续号 #12
	ack12, err := hub.SequencerJetStream().Publish(ctx, bizPrefix+".board.main", []byte("post-promote-12"), jetstream.WithExpectLastSequence(11))
	if err != nil || ack12.Sequence != 12 {
		t.Fatalf("提升后首条新消息预期 #12，实际 ack=%v err=%v", ack12, err)
	}
	info, _ := promoted.Info(ctx)
	if info.State.LastSeq != 12 {
		t.Fatalf("Hub 新主流流尾预期 12，实际 %d", info.State.LastSeq)
	}
}

func TestSocks5ProxyDialer(t *testing.T) {
	// 启动本地最小 RFC 1928 SOCKS5 代理 + 目标回显服务器，验证 l20x-2 SOCKS5 拨号链路
	targetLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer targetLn.Close()
	go func() {
		conn, err := targetLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = conn.Write([]byte("SOCKS5_OK"))
	}()

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()
	go func() {
		c, err := proxyLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 262)
		if _, err := c.Read(buf[:3]); err != nil {
			return
		}
		_, _ = c.Write([]byte{0x05, 0x00}) // 无认证
		if _, err := c.Read(buf[:10]); err != nil {
			return
		}
		up, err := net.Dial("tcp", targetLn.Addr().String())
		if err != nil {
			return
		}
		defer up.Close()
		_, _ = c.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
		data := make([]byte, 16)
		n, _ := up.Read(data)
		_, _ = c.Write(data[:n])
	}()

	dialCtx, err := buildContextDialer("socks5://"+proxyLn.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatalf("buildContextDialer 失败: %v", err)
	}
	c, err := dialCtx(context.Background(), "tcp", targetLn.Addr().String())
	if err != nil {
		t.Fatalf("经 SOCKS5 拨号失败: %v", err)
	}
	defer c.Close()
	got := make([]byte, 16)
	n, err := c.Read(got)
	if err != nil || string(got[:n]) != "SOCKS5_OK" {
		t.Fatalf("SOCKS5 转发内容异常: %q err=%v", string(got[:n]), err)
	}
}

func TestLeafNodeViaSocks5Proxy(t *testing.T) {
	if isLoopbackHost("100.126.211.29") {
		t.Fatalf("Tailscale CGNAT 地址 100.126.211.29 不应被判为 loopback")
	}
	if !isLoopbackHost("127.0.0.1") || !isLoopbackHost("localhost") {
		t.Fatalf("127.0.0.1 与 localhost 必须被判为 loopback")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	hub, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-socks",
		OwnerID:         "alice",
		AuthorityID:     "hub_socks",
		JetStreamDomain: "hub_socks",
		StoreDir:        t.TempDir(),
		LeafListenPort:  -1,
	})
	if err != nil {
		t.Fatalf("创建 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(ctx)

	// 启动完整双向 RFC 1928 SOCKS5 代理并统计穿透连接数
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()

	var proxiedCount atomic.Int32
	go func() {
		for {
			c, err := proxyLn.Accept()
			if err != nil {
				return
			}
			go func(cli net.Conn) {
				defer cli.Close()
				hdr := make([]byte, 2)
				if _, err := io.ReadFull(cli, hdr); err != nil || hdr[0] != 0x05 {
					return
				}
				methods := make([]byte, int(hdr[1]))
				if _, err := io.ReadFull(cli, methods); err != nil {
					return
				}
				_, _ = cli.Write([]byte{0x05, 0x00})

				req := make([]byte, 4)
				if _, err := io.ReadFull(cli, req); err != nil || req[0] != 0x05 || req[1] != 0x01 {
					return
				}
				var host string
				switch req[3] {
				case 0x01: // IPv4
					ip := make([]byte, 4)
					if _, err := io.ReadFull(cli, ip); err != nil {
						return
					}
					host = net.IP(ip).String()
				case 0x03: // Domain
					ln := make([]byte, 1)
					if _, err := io.ReadFull(cli, ln); err != nil {
						return
					}
					dom := make([]byte, int(ln[0]))
					if _, err := io.ReadFull(cli, dom); err != nil {
						return
					}
					host = string(dom)
				default:
					return
				}
				portBuf := make([]byte, 2)
				if _, err := io.ReadFull(cli, portBuf); err != nil {
					return
				}
				port := binary.BigEndian.Uint16(portBuf)
				up, err := net.DialTimeout("tcp", net.JoinHostPort(host, itoaPort(int(port))), 5*time.Second)
				if err != nil {
					return
				}
				defer up.Close()
				proxiedCount.Add(1)
				_, _ = cli.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, cli); done <- struct{}{} }()
				go func() { _, _ = io.Copy(cli, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	leafURL := "nats-leaf://" + hub.cfg.SequencerUser + ":" + hub.cfg.SequencerPassword + "@127.0.0.1:" + itoaPort(hub.LeafNodePort())
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-socks",
		OwnerID:            "alice",
		AuthorityID:        "node_socks",
		JetStreamDomain:    "leaf_socks",
		HubJetStreamDomain: "hub_socks",
		HubAuthorityID:     "hub_socks",
		Socks5ProxyURL:     "socks5://" + proxyLn.Addr().String(),
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建 Node 失败: %v", err)
	}
	node.forceLeafProxyForLoopback = true
	if err := node.Start(ctx); err != nil {
		t.Fatalf("经 SOCKS5 启动 Node LeafNode 失败: %v", err)
	}
	defer node.Close(ctx)

	if proxiedCount.Load() < 1 {
		t.Fatalf("期望 LeafNode 外拨经由 SOCKS5 代理建链，实际 proxiedCount=%d", proxiedCount.Load())
	}

	// 验证经 SOCKS5 建链后共享 KVStore 与 ControlBus 全通
	if _, err := hub.KVStore().Put(ctx, "socks_kv", "k1", []byte("via-socks5")); err != nil {
		t.Fatalf("Hub KV Put 失败: %v", err)
	}
	got, err := node.KVStore().Get(ctx, "socks_kv", "k1")
	if err != nil || string(got.Value) != "via-socks5" {
		t.Fatalf("经 SOCKS5 跨 LeafNode 读取 Hub KV 失败: %+v err=%v", got, err)
	}
}

func TestLeafNodeHighRTTInterestReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-hirtt",
		OwnerID:         "alice",
		AuthorityID:     "hub_hirtt",
		JetStreamDomain: "hub_hirtt",
		StoreDir:        t.TempDir(),
		LeafListenPort:  -1,
	})
	if err != nil {
		t.Fatalf("创建 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(ctx)

	// 注入双向 350ms 单程延迟（~700ms RTT，模拟 DERP(hkg) 跨海高延迟链路）
	delayLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer delayLn.Close()
	hubLeafAddr := "127.0.0.1:" + itoaPort(hub.LeafNodePort())
	go func() {
		for {
			c, err := delayLn.Accept()
			if err != nil {
				return
			}
			go func(cli net.Conn) {
				defer cli.Close()
				time.Sleep(350 * time.Millisecond)
				up, err := net.DialTimeout("tcp", hubLeafAddr, 5*time.Second)
				if err != nil {
					return
				}
				defer up.Close()
				pipeDelay := func(dst, src net.Conn) {
					buf := make([]byte, 32*1024)
					for {
						n, rerr := src.Read(buf)
						if n > 0 {
							time.Sleep(150 * time.Millisecond)
							if _, werr := dst.Write(buf[:n]); werr != nil {
								return
							}
						}
						if rerr != nil {
							return
						}
					}
				}
				done := make(chan struct{}, 2)
				go func() { pipeDelay(up, cli); done <- struct{}{} }()
				go func() { pipeDelay(cli, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	leafURL := "nats-leaf://" + hub.cfg.SequencerUser + ":" + hub.cfg.SequencerPassword + "@" + delayLn.Addr().String()
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-tr-mac",
		OwnerID:            "alice",
		AuthorityID:        "node_tr_mac",
		JetStreamDomain:    "leaf_tr_mac",
		HubJetStreamDomain: "hub_hirtt",
		HubAuthorityID:     "hub_hirtt",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建高 RTT Node 失败: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("高 RTT Node Start 失败: %v", err)
	}
	defer node.Close(ctx)

	// Start 返回瞬间立刻调用 SubscribeControl（真实 StartNode -> rt.Start 路径），必须一次成功零超时
	sub, err := node.ControlBus().SubscribeControl(ctx, "tr-mac-ctl", "nerv.ctl.node.node-tr-mac.>")
	if err != nil {
		t.Fatalf("高 RTT Start 返回后立即 SubscribeControl 失败: %v", err)
	}
	defer sub.Close()

	sk := &nervv1.StreamKey{AuthorityId: "hub_hirtt", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-rt", HomeEpoch: 1}
	if err := hub.ControlBus().PublishControl(ctx, "nerv.ctl.node.node-tr-mac.card_decided", makeEnvelope(sk, "op-hirtt-1", "ctl.card", "ok")); err != nil {
		t.Fatalf("Hub PublishControl 失败: %v", err)
	}
	select {
	case cm := <-sub.Events():
		if cm.Envelope.GetOpId() != "op-hirtt-1" {
			t.Fatalf("收到意外事件: %+v", cm)
		}
		if err := sub.Ack(ctx, cm); err != nil {
			t.Fatalf("Ack 失败: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatalf("高 RTT 下等待控制事件超时")
	}
}

func TestControlBusIdempotentSetupTransientRetry(t *testing.T) {
	ctx := context.Background()

	// 1. 瞬态超时/无响应在前 2 次失败、第 3 次成功时应自动自愈
	attempts := 0
	val, err := retryIdempotentControlSetup(ctx, func(_ context.Context) (string, error) {
		attempts++
		if attempts == 1 {
			return "", context.DeadlineExceeded
		}
		if attempts == 2 {
			return "", nats.ErrNoResponders
		}
		return "ok", nil
	})
	if err != nil || val != "ok" || attempts != 3 {
		t.Fatalf("期望瞬态错误在第 3 次自愈，实际 val=%q err=%v attempts=%d", val, err, attempts)
	}

	// 2. 非瞬态业务/权限错误必须立即在第 1 次返回，绝不盲重试
	nonTransientAttempts := 0
	wantErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "permission denied")
	_, err = retryIdempotentControlSetup(ctx, func(_ context.Context) (string, error) {
		nonTransientAttempts++
		return "", wantErr
	})
	if err != wantErr || nonTransientAttempts != 1 {
		t.Fatalf("非瞬态错误必须 1 次即报错返回，实际 err=%v attempts=%d", err, nonTransientAttempts)
	}

	// 3. 父 ctx 已取消时立即停止重试
	cCtx, cCancel := context.WithCancel(ctx)
	cCancel()
	canceledAttempts := 0
	_, err = retryIdempotentControlSetup(cCtx, func(_ context.Context) (string, error) {
		canceledAttempts++
		return "", context.DeadlineExceeded
	})
	if err != context.Canceled || canceledAttempts != 0 {
		t.Fatalf("父 ctx 已取消时不应发起调用，实际 err=%v attempts=%d", err, canceledAttempts)
	}
}

func TestKVStoreConcurrentPerBucketEnsureAndWatch(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	tr := startStandaloneTransport(t, pub, priv)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv := tr.KVStore()

	// 8 个不同桶并发冷启 Watch + Get + Put，验证 per-bucket 锁零互锁与 -race 安全
	buckets := []string{"agents", "swarms", "proposals", "revocations", "stop_resumed", "cards", "nodes", "seen"}
	var wg sync.WaitGroup
	errCh := make(chan error, len(buckets)*2)
	for _, b := range buckets {
		bucket := b
		wg.Add(2)
		go func() {
			defer wg.Done()
			wch, err := kv.Watch(ctx, bucket, ">")
			if err != nil {
				errCh <- err
				return
			}
			select {
			case <-wch:
			case <-time.After(3 * time.Second):
			}
		}()
		go func() {
			defer wg.Done()
			// 不存在的键应立即返 NOT_FOUND，不触发瞬态重试
			if _, err := kv.Get(ctx, bucket, "missing_key"); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				errCh <- err
				return
			}
			if _, err := kv.Put(ctx, bucket, "ready", []byte("1")); err != nil {
				errCh <- err
				return
			}
			e, err := kv.Get(ctx, bucket, "ready")
			if err != nil || string(e.Value) != "1" {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("并发多桶 KV 操作失败: %v", err)
		}
	}
}

// TestLeafNodeKVJetStreamTargetsHubSharedDomain 验证联网 LeafNode Worker 下
// KVJetStream() 指向 Hub 共享域（可准确枚举 Hub KV 桶键），而 SequencerJetStream() 仍指向本地域（R20-P0-01）。
func TestLeafNodeKVJetStreamTargetsHubSharedDomain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	hub, err := NewTransport(Config{
		Role:            RoleHub,
		NodeID:          "hub-kvjs",
		OwnerID:         "alice",
		AuthorityID:     "hub_kvjs",
		JetStreamDomain: "hub_kvjs",
		StoreDir:        t.TempDir(),
		LeafListenPort:  -1,
	})
	if err != nil {
		t.Fatalf("创建 Hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("启动 Hub 失败: %v", err)
	}
	defer hub.Close(ctx)

	leafURL := "nats-leaf://" + hub.cfg.SequencerUser + ":" + hub.cfg.SequencerPassword + "@127.0.0.1:" + itoaPort(hub.LeafNodePort())
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "worker-kvjs",
		OwnerID:            "alice",
		AuthorityID:        "worker_kvjs",
		JetStreamDomain:    "leaf_kvjs",
		HubJetStreamDomain: "hub_kvjs",
		HubAuthorityID:     "hub_kvjs",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
	})
	if err != nil {
		t.Fatalf("创建 Node 失败: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("启动 Node 失败: %v", err)
	}
	defer node.Close(ctx)

	// Hub 侧在共享 KV 桶写入两条记录
	if _, err := hub.KVStore().Put(ctx, "shared_enum", "peer.alpha", []byte("a")); err != nil {
		t.Fatalf("Hub KV Put peer.alpha 失败: %v", err)
	}
	if _, err := hub.KVStore().Put(ctx, "shared_enum", "peer.beta", []byte("b")); err != nil {
		t.Fatalf("Hub KV Put peer.beta 失败: %v", err)
	}

	// Worker 通过本地 SequencerJetStream() 查不到 Hub 共享桶
	if _, err := node.SequencerJetStream().KeyValue(ctx, "shared_enum"); err == nil {
		t.Fatalf("Worker 本地 SequencerJetStream() 不应命中 Hub 共享 KV 桶")
	}

	// Worker 通过 KVJetStream() 必须命中 Hub 共享域并完整枚举出全部键
	if node.KVJetStream() == nil {
		t.Fatalf("Worker KVJetStream() 不能为空")
	}
	kv, err := node.KVJetStream().KeyValue(ctx, "shared_enum")
	if err != nil {
		t.Fatalf("Worker KVJetStream().KeyValue(shared_enum) 失败: %v", err)
	}
	lister, err := kv.ListKeys(ctx)
	if err != nil {
		t.Fatalf("Worker KVJetStream ListKeys 失败: %v", err)
	}
	got := map[string]bool{}
	for k := range lister.Keys() {
		got[k] = true
	}
	if !got["peer.alpha"] || !got["peer.beta"] || len(got) != 2 {
		t.Fatalf("期望经 KVJetStream() 枚举到 peer.alpha 与 peer.beta，实际: %v", got)
	}

	// Hub 侧 KVJetStream() 亦与本地共享域一致
	if hub.KVJetStream() != hub.SequencerJetStream() {
		t.Fatalf("Hub 侧 KVJetStream() 应与 SequencerJetStream() 指向同一域")
	}
}

func itoaPort(p int) string {
	if p == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for p > 0 {
		i--
		digits[i] = byte('0' + p%10)
		p /= 10
	}
	return string(digits[i:])
}
