package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestFakeMeshTransportFullSurface(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	ft := NewFakeMeshTransport("node-1", "alice", pub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := ft.Start(ctx); err != nil {
		t.Fatalf("Start 失败: %v", err)
	}
	defer ft.Close(ctx)

	// 1. AuthorityLog CAS + Read + Tail
	sk := &nervv1.StreamKey{AuthorityId: "hub1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw1", HomeEpoch: 1}
	if err := ft.AuthorityLog().EnsureStream(ctx, spi.AuthorityStreamConfig{
		StreamKey:   sk,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}); err != nil {
		t.Fatalf("EnsureStream 失败: %v", err)
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    proto.Clone(sk).(*nervv1.StreamKey),
		OpId:            "op-1",
		Principal:       &nervv1.Principal{Issuer: "hub1", SubjectId: "a", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "alice"},
		AuthorityId:     "hub1",
		SubjectSubpath:  "board.main",
		PayloadType:     "nerv.v1.MessagePostedEvent",
		Payload:         []byte("hello"),
	}
	env.IntentDigest, _ = spi.ComputeIntentDigest(env)
	ref1, err := ft.AuthorityLog().Append(ctx, sk, 0, env)
	if err != nil || ref1.GetSeq() != 1 {
		t.Fatalf("Append 失败: %v %v", ref1, err)
	}
	if _, err := ft.AuthorityLog().Append(ctx, sk, 0, env); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH {
		t.Fatalf("重复 expected=0 必须报 EXPECTED_SEQ_MISMATCH，实际: %v", err)
	}
	// FakeAuthorityLog 的 ListAuthorityStreams 与 AppendBatch 对等性
	listed, err := ft.FakeLog().ListAuthorityStreams(ctx)
	if err != nil || len(listed) != 1 || listed[0].GetScopeId() != "sw1" {
		t.Fatalf("Fake ListAuthorityStreams 异常: %v %v", listed, err)
	}
	brefs, err := ft.FakeLog().AppendBatch(ctx, sk, 1, []*nervv1.CanonicalEnvelope{env, env})
	if err != nil || len(brefs) != 2 || brefs[1].GetSeq() != 3 {
		t.Fatalf("Fake AppendBatch 失败: %v %v", brefs, err)
	}

	// 2. KVStore CAS + Watch
	wch, err := ft.KVStore().Watch(ctx, "seen", ">")
	if err != nil {
		t.Fatalf("Watch 失败: %v", err)
	}
	r1, err := ft.KVStore().Create(ctx, "seen", "a", []byte("1"))
	if err != nil {
		t.Fatalf("Create 失败: %v", err)
	}
	if _, err := ft.KVStore().Update(ctx, "seen", "a", []byte("2"), r1); err != nil {
		t.Fatalf("Update 失败: %v", err)
	}
	select {
	case ev := <-wch:
		if ev.Entry.Key != "a" {
			t.Fatalf("Watch 异常: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("Watch 超时")
	}
	slashCh, err := ft.KVStore().Watch(ctx, "seen", "owner/")
	if err != nil {
		t.Fatalf("Fake Watch owner/ 失败: %v", err)
	}
	if _, err := ft.KVStore().Put(ctx, "seen", "owner/alice", []byte("x")); err != nil {
		t.Fatalf("Fake Put owner/alice 失败: %v", err)
	}
	select {
	case ev := <-slashCh:
		t.Fatalf("Fake Watch(\"owner/\") 不应匹配子键 owner/alice: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}

	// 3. ControlBus Submit + PublishControl + SubscribeControl
	ft.FakeBus().RegisterIngressHandler("nerv.hub1.ingress.sw1", func(_ context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		return &nervv1.OpResult{Key: in.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
	})
	res, err := ft.ControlBus().Submit(ctx, "nerv.hub1.ingress.sw1", &nervv1.SignedIntent{
		ProtocolVersion: "1.0.0",
		OpKey:           &nervv1.OpKey{Issuer: "hub1", SubjectId: "a", TargetScope: "hub1/swarm/sw1", OpId: "op-2"},
		Signer:          env.Principal,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Submit 失败: %v %v", res, err)
	}

	sub, err := ft.ControlBus().SubscribeControl(ctx, "c1", "nerv.ctl.node1.>")
	if err != nil {
		t.Fatalf("SubscribeControl 失败: %v", err)
	}
	defer sub.Close()
	if err := ft.ControlBus().PublishControl(ctx, "nerv.ctl.node1.card.decided", env); err != nil {
		t.Fatalf("PublishControl 失败: %v", err)
	}
	select {
	case cm := <-sub.Events():
		if err := sub.Ack(ctx, cm); err != nil {
			t.Fatalf("Ack 失败: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatalf("未收到控制消息")
	}

	// 4. PeerTransfer fail-closed + Push/Fetch + DisconnectPeerSessions
	cred := &nervv1.NodeAdmissionCred{
		OwnerId:        "alice",
		NodeId:         "node-1",
		NodePubkey:     pub,
		NodeState:      nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
		NodeStateEpoch: 1,
		ExpiresAt:      timestamppb.New(time.Now().Add(time.Hour)),
	}
	cred.HubSignature = ed25519.Sign(priv, fakeCanonicalAdmissionBytes(cred))
	data := []byte("artifact-bytes")
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])

	if err := ft.PeerTransfer().PushArtifact(ctx, "node-1", cred, shaHex, data); err != nil {
		t.Fatalf("PushArtifact 失败: %v", err)
	}
	got, err := ft.PeerTransfer().FetchArtifact(ctx, "node-1", cred, shaHex)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("FetchArtifact 异常: %v", err)
	}
	if _, err := ft.DisconnectPeerSessions(ctx, "alice", 2); err != nil {
		t.Fatalf("DisconnectPeerSessions 失败: %v", err)
	}
	if err := ft.PeerTransfer().VerifyAdmission(ctx, cred, 1); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("撤权后准入必须被拒，实际: %v", err)
	}
}
