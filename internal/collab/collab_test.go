package collab

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// memAuthorityLog 仅用于 collab 包内单测的内存 spi.AuthorityLog，严格校验防裁切不变量与 CAS 序号。
type memAuthorityLog struct {
	mu      sync.Mutex
	configs map[string]spi.AuthorityStreamConfig
	streams map[string][]*nervv1.CanonicalEnvelope
}

func newMemAuthorityLog() *memAuthorityLog {
	return &memAuthorityLog{
		configs: make(map[string]spi.AuthorityStreamConfig),
		streams: make(map[string][]*nervv1.CanonicalEnvelope),
	}
}

func (m *memAuthorityLog) EnsureStream(_ context.Context, cfg spi.AuthorityStreamConfig) error {
	if err := spi.ValidateAuthorityStreamConfig(cfg); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.configs[streamKeyID(cfg.StreamKey)] = cfg
	return nil
}

func (m *memAuthorityLog) Append(_ context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := streamKeyID(stream)
	cur := uint64(len(m.streams[id]))
	if cur != expectedLastSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "expected=%d actual=%d", expectedLastSeq, cur)
	}
	cp := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	m.streams[id] = append(m.streams[id], cp)
	return proto.Clone(cp.GetRef()).(*nervv1.EventRef), nil
}

// AppendBatch 提供全有或全无原子批量追加（满足 spi.AtomicBatchAuthorityLog）。
func (m *memAuthorityLog) AppendBatch(_ context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, envs []*nervv1.CanonicalEnvelope) ([]*nervv1.EventRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := streamKeyID(stream)
	cur := uint64(len(m.streams[id]))
	if cur != expectedLastSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "expected=%d actual=%d", expectedLastSeq, cur)
	}
	refs := make([]*nervv1.EventRef, 0, len(envs))
	cloned := make([]*nervv1.CanonicalEnvelope, 0, len(envs))
	for _, env := range envs {
		cp := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		cloned = append(cloned, cp)
		refs = append(refs, proto.Clone(cp.GetRef()).(*nervv1.EventRef))
	}
	m.streams[id] = append(m.streams[id], cloned...)
	return refs, nil
}

func (m *memAuthorityLog) Read(_ context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	all := m.streams[streamKeyID(stream)]
	var out []*nervv1.CanonicalEnvelope
	for _, ev := range all {
		if ev.GetRef().GetSeq() > afterSeq {
			out = append(out, proto.Clone(ev).(*nervv1.CanonicalEnvelope))
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *memAuthorityLog) ReadBySeqs(_ context.Context, stream *nervv1.StreamKey, seqs []uint64) ([]*nervv1.CanonicalEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	want := make(map[uint64]bool, len(seqs))
	for _, s := range seqs {
		want[s] = true
	}
	var out []*nervv1.CanonicalEnvelope
	for _, ev := range m.streams[streamKeyID(stream)] {
		if want[ev.GetRef().GetSeq()] {
			out = append(out, proto.Clone(ev).(*nervv1.CanonicalEnvelope))
		}
	}
	return out, nil
}

func (m *memAuthorityLog) Tail(_ context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	all := m.streams[streamKeyID(stream)]
	if len(all) == 0 {
		return &nervv1.EventRef{StreamKey: proto.Clone(stream).(*nervv1.StreamKey), Seq: 0}, nil
	}
	return proto.Clone(all[len(all)-1].GetRef()).(*nervv1.EventRef), nil
}

// stubPolicy 用于验证 M3 严格委托 M2 纯函数 Evaluate/Decide/Apply（零 M2 存储）。
type stubPolicy struct {
	mu            sync.Mutex
	denySubject   string
	appliedEvents int
}

func (p *stubPolicy) Evaluate(_ *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.denySubject != "" && intent.GetPrincipal().GetSubjectId() == p.denySubject {
		return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, Reason: "blocked by policy"}
	}
	return spi.PolicyDecision{Allowed: true}
}

func (p *stubPolicy) Decide(_ *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{intent}}
}

func (p *stubPolicy) Apply(snapshot *spi.PolicyStateSnapshot, _ *nervv1.CanonicalEnvelope) (*spi.PolicyStateSnapshot, error) {
	p.mu.Lock()
	p.appliedEvents++
	p.mu.Unlock()
	return snapshot, nil
}

func (p *stubPolicy) VerifyPresence(_ *nervv1.PendingConfirmationCard, _ *nervv1.PresenceProof, _ time.Time) error {
	return nil
}

func newTestEngine(t *testing.T, authID string, policy spi.PolicyEngine, nowFn func() time.Time) (*Engine, *memAuthorityLog) {
	t.Helper()
	dir := t.TempDir()
	ls, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Migrations: LocalStateMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState failed: %v", err)
	}
	t.Cleanup(func() { _ = ls.Close() })

	proj, err := localstore.OpenProjection(context.Background(), localstore.ProjectionConfig{
		Path:       filepath.Join(dir, "projection.db"),
		Migrations: ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection failed: %v", err)
	}
	t.Cleanup(func() { _ = proj.Close() })

	log := newMemAuthorityLog()
	eng, err := NewEngine(Config{
		AuthorityID:  authID,
		LocalNodeID:  "node-local",
		AuthorityLog: log,
		Policy:       policy,
		LocalState:   ls,
		Projection:   proj,
		ArtifactDir:  filepath.Join(dir, "artifacts"),
		FanoutBudget: 3,
		Now:          nowFn,
	})
	if err != nil {
		t.Fatalf("NewEngine failed: %v", err)
	}
	return eng, log
}

func makeSignedIntent(t *testing.T, sk *nervv1.StreamKey, principal *nervv1.Principal, opID, payloadType string, payload proto.Message, mutate func(*nervv1.CanonicalEnvelope)) *nervv1.SignedIntent {
	t.Helper()
	pBytes, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    proto.Clone(sk).(*nervv1.StreamKey),
		OpId:            opID,
		Principal:       proto.Clone(principal).(*nervv1.Principal),
		AuthorityId:     sk.GetAuthorityId(),
		AuthEpoch:       1,
		SubjectSubpath:  "board.main",
		From:            principal.GetSubjectId(),
		PayloadType:     payloadType,
		Payload:         pBytes,
	}
	if mutate != nil {
		mutate(env)
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		t.Fatalf("ComputeIntentDigest: %v", err)
	}
	env.IntentDigest = digest
	raw, err := proto.Marshal(env)
	if err != nil {
		t.Fatalf("marshal env: %v", err)
	}
	stableScope, err := spi.StableStreamTargetScope(sk)
	if err != nil {
		t.Fatalf("StableStreamTargetScope: %v", err)
	}
	return &nervv1.SignedIntent{
		ProtocolVersion:   "1.0.0",
		OpKey:             &nervv1.OpKey{Issuer: principal.GetIssuer(), SubjectId: principal.GetSubjectId(), TargetScope: stableScope, OpId: opID},
		IntentDigest:      digest,
		RawEnvelopeBytes:  raw,
		Signer:            principal,
		TargetAuthorityId: sk.GetAuthorityId(),
		AuthEpoch:         1,
		ProofKind:         nervv1.ProofKind_PROOF_KIND_ED25519_GRANT,
		ProofBytes:        []byte("sig"),
	}
}

// 1. 跑通官方 Lane A 合规套件，保证 Real 与 Fake 零偏差。
func TestRealCollabComplianceSuite(t *testing.T) {
	compliance.RunCollabComplianceSuite(t, func(t *testing.T) (spi.CollabEngine, spi.RefResolver, spi.WorkspaceManager) {
		eng, _ := newTestEngine(t, "hub-comp", nil, nil)
		return eng, eng, eng
	})
}

// 2. 验证 M2 策略委托、永久 OpKey 跨主体同号隔离、Swarm 扇出预算、DM 隔离、T3 截断/篡改 RECOVERY_REQUIRED。
func TestSequencerPolicyDelegationFanoutDMAndRecovery(t *testing.T) {
	ctx := context.Background()
	pol := &stubPolicy{denySubject: "agent-banned"}
	eng, log := newTestEngine(t, "hub-1", pol, nil)

	sk := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-alpha", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	bob := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-b"}
	banned := &nervv1.Principal{Issuer: "hub-1", SubjectId: "agent-banned", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-x"}

	// M2 策略拒收
	resDeny, err := eng.Submit(ctx, makeSignedIntent(t, sk, banned, "op-deny", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "nope"}, nil))
	if err != nil || resDeny.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || resDeny.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("expected M2 AUTH_DENIED, got %+v err=%v", resDeny, err)
	}

	// M2 策略控制事件（CardDecided）走 Decide/Apply
	resCard, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-card-1", "nerv.v1.CardDecidedEvent", &nervv1.CardDecidedEvent{CardId: "c1", CardRev: 1}, nil))
	if err != nil || resCard.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || pol.appliedEvents != 1 {
		t.Fatalf("expected M2 CardDecided applied=1, got res=%+v applied=%d err=%v", resCard, pol.appliedEvents, err)
	}

	// 跨主体同号（alice 与 bob 同 op_id="op-shared"）互不冲突且 Lookup 同范围鉴权
	rA, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-shared", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "from alice"}, func(e *nervv1.CanonicalEnvelope) {
		e.ExplicitMentions = []string{"@w1", "@w2", "@w3", "@w4", "@w5"} // FanoutBudget=3 -> 3 granted, 2 suppressed
	}))
	if err != nil || rA.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("alice submit failed: %+v err=%v", rA, err)
	}
	rB, err := eng.Submit(ctx, makeSignedIntent(t, sk, bob, "op-shared", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "from bob"}, nil))
	if err != nil || rB.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("bob same op_id should succeed independently: %+v err=%v", rB, err)
	}
	if rA.GetReceipt().GetEventRef().GetSeq() == rB.GetReceipt().GetEventRef().GetSeq() {
		t.Fatalf("alice and bob should get distinct seqs")
	}

	// 验证 Layer 1 扇出预算：5 个 mentions 在预算=3 时仅获批 3 个，并产生 FanoutDecisionEvent。
	scopeRef, _ := spi.FormatScopeRef(sk)
	readResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef})
	if err != nil || len(readResp.GetMessages()) != 2 {
		t.Fatalf("ReadMessages failed: %+v err=%v", readResp, err)
	}
	if len(readResp.GetMessages()[0].GetResolvedMentions()) != 3 {
		t.Fatalf("expected 3 granted mentions under budget=3, got %v", readResp.GetMessages()[0].GetResolvedMentions())
	}

	// 群内 DM 物理隔离：绝不暴露于 ReadMessages 或 ResolveRef。
	rDM, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-dm-1", PayloadDirectMessage, &nervv1.DirectMessageSentEvent{PairId: "a_b", Body: "secret dm"}, func(e *nervv1.CanonicalEnvelope) {
		e.SubjectSubpath = "dm.a_b"
		e.To = "agent-bob"
	}))
	if err != nil || rDM.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("DM submit failed: %+v err=%v", rDM, err)
	}
	dmURI, _ := spi.FormatEventRefURI(rDM.GetReceipt().GetEventRef())
	if _, err := eng.ResolveRef(ctx, bob, dmURI, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("DM must NOT be readable via external ResolveRef, got err=%v", err)
	}

	// T3：篡改流内事件中段字节，RecoverStream 必须捕获并置位 RECOVERY_REQUIRED 冻结写入。
	log.mu.Lock()
	log.streams[streamKeyID(sk)][0].From = "tampered-sender"
	log.mu.Unlock()
	if err := eng.RecoverStream(ctx, sk, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("expected RECOVERY_REQUIRED on mid-chain tamper, got: %v", err)
	}
	if !eng.IsRecoveryRequired() {
		t.Fatal("expected IsRecoveryRequired() == true")
	}
	resFrozen, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-after-freeze", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "blocked"}, nil))
	if err != nil || resFrozen.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("writes must be frozen under RECOVERY_REQUIRED, got %+v err=%v", resFrozen, err)
	}
}

// 3. 验证 4 宫格：direct_link_room 单点扣额、blind_round 私有托管+首交即定+原子揭晓+VOID 失败关闭+毕业去重+论坛禁盲评+CJK FTS5。
func TestBlindRoundDirectLinkAndForumSpaces(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	eng, log := newTestEngine(t, "hub-1", nil, func() time.Time { return curTime })

	a1 := &nervv1.Principal{Issuer: "hub-1", SubjectId: "codex-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	a2 := &nervv1.Principal{Issuer: "hub-1", SubjectId: "opencode-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	obs := &nervv1.Principal{Issuer: "hub-1", SubjectId: "observer-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	outsider := &nervv1.Principal{Issuer: "hub-1", SubjectId: "outsider-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	// Wave 1 moderated 必须返 UNSUPPORTED_FEATURE。
	modSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "r-mod", HomeEpoch: 1}
	resMod, _ := eng.Submit(ctx, makeSignedIntent(t, modSK, a1, "op-mod", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{Preset: "room_free_floor", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "r-mod", Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_MODERATED},
	}, nil))
	if resMod.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("expected UNSUPPORTED_FEATURE for moderated room, got %+v", resMod)
	}

	// direct_link_room 两人预设：max_msgs=2 单点扣额。
	dlSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "dl-1", HomeEpoch: 1}
	resDL, err := eng.Submit(ctx, makeSignedIntent(t, dlSK, a1, "op-dl-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "direct_link_room",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "dl-1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			MaxMsgs:        2,
			TtlSeconds:     3600,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "codex-1", Principal: a1, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "opencode-1", Principal: a2, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil))
	if err != nil || resDL.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create direct_link_room failed: %+v err=%v", resDL, err)
	}
	for i := 1; i <= 2; i++ {
		r, _ := eng.Submit(ctx, makeSignedIntent(t, dlSK, a1, fmt.Sprintf("op-dl-m%d", i), PayloadMessagePosted, &nervv1.MessagePostedEvent{Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "ping"}, nil))
		if r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("direct_link msg %d failed: %+v", i, r)
		}
	}
	rOver, _ := eng.Submit(ctx, makeSignedIntent(t, dlSK, a2, "op-dl-m3", PayloadMessagePosted, &nervv1.MessagePostedEvent{Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: "over quota"}, nil))
	if rOver.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("expected QUOTA_EXCEEDED on 3rd direct_link msg, got %+v", rOver)
	}

	// 创建 blind_round 会议室（T13）。
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "blind-1", HomeEpoch: 1}
	roomURI, _ := spi.FormatScopeRef(roomSK)
	resRoom, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-br-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "codex-1", Principal: a1, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "opencode-1", Principal: a2, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "observer-1", Principal: obs, Role: nervv1.RoomRole_ROOM_ROLE_OBSERVER},
			},
		},
	}, nil))
	if err != nil || resRoom.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create blind_round failed: %+v err=%v", resRoom, err)
	}

	// 开第 1 轮盲评。
	resOpen1, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-r1-open", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			Voters:      []string{"codex-1", "opencode-1"},
			MinQuorum:   2,
			Deadline:    timestamppb.New(curTime.Add(10 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
		},
	}, nil))
	if err != nil || resOpen1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("open round 1 failed: %+v err=%v", resOpen1, err)
	}

	// Observer 严禁提交盲稿。
	resObs, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, obs, "op-obs-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "observer secret",
	}, nil))
	if resObs.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("observer must be denied round_entry, got %+v", resObs)
	}

	// Agent 1 提交盲稿，检查公开扇出流与 projection.db 零明文泄漏！
	secretDraft := "CONFIDENTIAL_BLIND_PROPOSAL_ALPHA_9981"
	resC1, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-r1-a1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: secretDraft,
	}, nil))
	if err != nil || resC1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("a1 commit failed: %+v err=%v", resC1, err)
	}

	// 首交即定：a1 用新 op_id 再次提交必须返回 ALREADY_COMMITTED。
	resC1Dup, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-r1-a1-second", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "revised",
	}, nil))
	if resC1Dup.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("expected ALREADY_COMMITTED on second commit, got %+v", resC1Dup)
	}

	// 验证公开扇出流不含明文，仅含加盐 commitment；Home 私有托管流标记 PrivateEscrow=true。
	pubEvents, _ := log.Read(ctx, roomSK, 0, 100)
	for _, ev := range pubEvents {
		if bytes.Contains(ev.GetPayload(), []byte(secretDraft)) {
			t.Fatal("LEAK: blind_round plaintext found in public fanout stream before reveal!")
		}
	}
	if !log.configs[streamKeyID(escrowStreamKey(roomSK))].PrivateEscrow {
		t.Fatal("escrow stream must have PrivateEscrow=true")
	}
	// 揭晓前 ReadMessages 与 FTS5 均不可见。
	preRead, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(preRead.GetMessages()) != 0 {
		t.Fatalf("expected 0 visible messages before reveal, got %d", len(preRead.GetMessages()))
	}
	if hits, _ := eng.cfg.Projection.SearchFTS(ctx, "CONFIDENTIAL", 10); len(hits) != 0 {
		t.Fatalf("LEAK: unrevealed draft appeared in FTS5: %+v", hits)
	}

	// Agent 2 提交盲稿 -> 全员交齐触发原子两步揭晓（room.reveal_body -> ctl.room_round_revealed）。
	resC2, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, a2, "op-r1-a2", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "方案二：采用原子两步揭晓协议",
	}, nil))
	if err != nil || resC2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("a2 commit + atomic reveal failed: %+v err=%v", resC2, err)
	}

	postRead, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if err != nil || len(postRead.GetMessages()) != 2 {
		t.Fatalf("expected 2 revealed messages after atomic flip, got %d err=%v", len(postRead.GetMessages()), err)
	}
	// 非受邀外部成员经 ResolveRef 读取会议室消息必须被拒。
	if _, err := eng.ResolveRef(ctx, outsider, postRead.GetMessages()[0].GetEventUri(), nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("outsider must be denied room ref_get, got err=%v", err)
	}

	// 开第 2 轮：仅 1 人提交至超时不足 min_quorum=2 -> 失败关闭 VOID，正文永不公开！
	_, _ = eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-r2-open", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       2,
			PhaseRev:    2,
			Voters:      []string{"codex-1", "opencode-1"},
			MinQuorum:   2,
			Deadline:    timestamppb.New(curTime.Add(5 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
		},
	}, nil))
	_, _ = eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-r2-a1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 2, Body: "NEVER_REVEAL_VOID_SECRET_777",
	}, nil))

	curTime = curTime.Add(10 * time.Minute)
	voidRefs, err := eng.EvaluateBlindRoundDeadlines(ctx)
	if err != nil || len(voidRefs) != 1 {
		t.Fatalf("expected 1 VOID event on deadline shortfall, got %d err=%v", len(voidRefs), err)
	}
	afterVoidRead, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(afterVoidRead.GetMessages()) != 2 {
		t.Fatalf("VOID round draft must never be revealed, got total msgs=%d", len(afterVoidRead.GetMessages()))
	}

	// 毕业外发至 Project Forum（promote_to_forum）+ 重复毕业去重 + CJK FTS5 检索 + 论坛严禁 blind_commit。
	forumSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "core", HomeEpoch: 1}
	forumURI, _ := spi.FormatScopeRef(forumSK)

	// 论坛禁止 blind_commit / ROUND_ENTRY
	resForumBlind, _ := eng.Submit(ctx, makeSignedIntent(t, forumSK, a1, "op-forum-blind", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Body: "illegal forum blind",
	}, nil))
	if resForumBlind.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("forum blind_commit must be rejected with UNSUPPORTED_FEATURE, got %+v", resForumBlind)
	}

	gradReq := &nervv1.ControlRoomRequest{
		RoomScopeRef:   roomURI,
		Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: forumURI,
		SummaryTitle:   "盲评最终架构结论",
		SummaryBody:    "采用原子两步揭晓协议与受管发布门禁",
	}
	resGrad1, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-grad-1", PayloadRoomRevealReq, gradReq, nil))
	if err != nil || resGrad1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("promote_to_forum failed: %+v err=%v", resGrad1, err)
	}
	resGrad2, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, a1, "op-grad-2", PayloadRoomRevealReq, gradReq, nil))
	if resGrad2.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("duplicate graduation must be deduplicated, got %+v", resGrad2)
	}

	searchResp, err := eng.SearchForum(ctx, &nervv1.SearchForumRequest{ScopeRef: forumURI, Query: "原子两步"})
	if err != nil || len(searchResp.GetMatches()) != 1 || !strings.Contains(searchResp.GetMatches()[0].GetTitle(), "架构结论") {
		t.Fatalf("SearchForum CJK FTS5 mismatch: %+v err=%v", searchResp, err)
	}

	// 删库纯净重建（T1）后，Room 与 Forum 查询结果 100% 保持一致且 VOID 盲稿依然不可见。
	if err := eng.RebuildProjection(ctx, []*nervv1.StreamKey{roomSK, forumSK}); err != nil {
		t.Fatalf("RebuildProjection failed: %v", err)
	}
	rebuiltForum, err := eng.SearchForum(ctx, &nervv1.SearchForumRequest{ScopeRef: forumURI, Query: "原子两步"})
	if err != nil || len(rebuiltForum.GetMatches()) != 1 {
		t.Fatalf("rebuilt SearchForum mismatch: %+v err=%v", rebuiltForum, err)
	}
	rebuiltRoom, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(rebuiltRoom.GetMessages()) != 2 {
		t.Fatalf("rebuilt room must still have exactly 2 revealed msgs, got %d", len(rebuiltRoom.GetMessages()))
	}
}

// 4. 验证 T11：受管 git update-ref --stdin CAS 4 项单变量独立拒收 + Artifact 字节可达 on_artifact 点火门禁 + on_stall 排除 awaiting_human。
func TestWorkspaceGitCASAndTriggerGates(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	eng, _ := newTestEngine(t, "hub-1", nil, func() time.Time { return curTime })

	// 在临时目录初始化真实 git 仓库并构造 H0 与 H1 两个 commit。
	repoDir := t.TempDir()
	mustGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	mustGit("init", "-b", "main")
	mustGit("config", "user.email", "test@nerv.local")
	mustGit("config", "user.name", "nerv-test")
	_ = os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("v0\n"), 0o644)
	mustGit("add", "a.txt")
	mustGit("commit", "-m", "init")
	h0 := mustGit("rev-parse", "HEAD")

	_ = os.WriteFile(filepath.Join(repoDir, "a.txt"), []byte("v1\n"), 0o644)
	mustGit("add", "a.txt")
	mustGit("commit", "-m", "v1")
	h1 := mustGit("rev-parse", "HEAD")
	t1 := mustGit("rev-parse", h1+"^{tree}")
	// 重置 refs/heads/nerv/main 到 h0，准备测试受管发布到 h1。
	mustGit("update-ref", "refs/heads/nerv/main", h0)

	eng.RegisterRepo("repo-main", repoDir)

	lease, lres, err := eng.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey:     &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "op-lease-1"},
		Action:    nervv1.LeaseAction_LEASE_ACTION_ACQUIRE,
		RepoId:    "repo-main",
		TargetRef: "refs/heads/nerv/main",
	})
	if err != nil || lres.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || lease.GetAdvisoryOnly() {
		t.Fatalf("acquire managed lease failed: lease=%+v res=%+v err=%v", lease, lres, err)
	}

	validVerifyRef := &nervv1.EventRef{
		StreamKey:   &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw1", HomeEpoch: 1},
		Seq:         7,
		EventDigest: bytes.Repeat([]byte{0x11}, 32),
	}

	// 单变量负测 1：旧 grant_epoch
	r1, _ := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "pub-1"}, RepoId: "repo-main", TargetRef: "refs/heads/nerv/main",
		ExpectedHead: h0, NewCommit: h1, TreeDigest: t1, GrantEpoch: 99, VerificationRef: validVerifyRef,
	})
	if r1.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE {
		t.Fatalf("expected GRANT_EPOCH_STALE, got %+v", r1)
	}

	// 单变量负测 2：缺失 verification_ref
	r2, _ := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "pub-2"}, RepoId: "repo-main", TargetRef: "refs/heads/nerv/main",
		ExpectedHead: h0, NewCommit: h1, TreeDigest: t1, GrantEpoch: lease.GetGrantEpoch(),
	})
	if r2.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("expected AUTH_DENIED on missing verification_ref, got %+v", r2)
	}

	// 单变量负测 3：错误 tree_digest
	r3, _ := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "pub-3"}, RepoId: "repo-main", TargetRef: "refs/heads/nerv/main",
		ExpectedHead: h0, NewCommit: h1, TreeDigest: "0000000000000000000000000000000000000000", GrantEpoch: lease.GetGrantEpoch(), VerificationRef: validVerifyRef,
	})
	if r3.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("expected EXPECTED_REV_MISMATCH on wrong tree_digest, got %+v", r3)
	}

	// 单变量负测 4：旧基线 expected_head
	r4, _ := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "pub-4"}, RepoId: "repo-main", TargetRef: "refs/heads/nerv/main",
		ExpectedHead: h1, NewCommit: h1, TreeDigest: t1, GrantEpoch: lease.GetGrantEpoch(), VerificationRef: validVerifyRef,
	})
	if r4.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("expected EXPECTED_REV_MISMATCH on stale expected_head, got %+v", r4)
	}

	// 合法发布：原子推进 refs/heads/nerv/main 从 h0 -> h1！
	rOK, err := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "repo-main", OpId: "pub-ok"}, RepoId: "repo-main", TargetRef: "refs/heads/nerv/main",
		ExpectedHead: h0, NewCommit: h1, TreeDigest: t1, GrantEpoch: lease.GetGrantEpoch(), VerificationRef: validVerifyRef,
	})
	if err != nil || rOK.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("valid PublishRef failed: %+v err=%v", rOK, err)
	}
	if got := mustGit("rev-parse", "refs/heads/nerv/main"); got != h1 {
		t.Fatalf("expected refs/heads/nerv/main == %s, got %s", h1, got)
	}

	// Artifact 字节可达点火门禁（T11）：字节未到达前 on_artifact 点火数=0；到达后精确点火 1 次，重复评估不双火！
	artBytes := []byte("verified-diff-patch-payload")
	artSum := sha256.Sum256(artBytes)
	artURI, _ := spi.FormatArtifactURI(hex.EncodeToString(artSum[:]))

	_, err = eng.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "coord", TargetScope: "sw1", OpId: "op-rule-art"},
		Rule: &nervv1.TriggerRule{
			RuleId:     "verify-on-art",
			Kind:       nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT,
			TargetRole: "verifier",
			Enabled:    true,
		},
	})
	if err != nil {
		t.Fatalf("UpsertRule failed: %v", err)
	}
	evWithArt := &nervv1.CanonicalEnvelope{
		Ref:     validVerifyRef,
		RefUris: []string{artURI},
	}
	if fires, err := eng.EvaluateOnEvent(ctx, evWithArt); err != nil || len(fires) != 0 {
		t.Fatalf("expected 0 fires before artifact bytes arrive, got %d err=%v", len(fires), err)
	}
	if _, _, err := eng.PutArtifact(ctx, &nervv1.PutArtifactRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "agent-a", TargetScope: "art", OpId: "op-put-art"},
		Data:  artBytes,
	}); err != nil {
		t.Fatalf("PutArtifact failed: %v", err)
	}
	if fires, err := eng.EvaluateOnEvent(ctx, evWithArt); err != nil || len(fires) != 1 {
		t.Fatalf("expected exactly 1 fire after artifact bytes arrive, got %d err=%v", len(fires), err)
	}
	// 再次评估必须经 local-state.db 去重，绝不双火！
	if fires, err := eng.EvaluateOnEvent(ctx, evWithArt); err != nil || len(fires) != 0 {
		t.Fatalf("expected 0 duplicate fires on re-evaluation, got %d err=%v", len(fires), err)
	}

	// on_stall 排除 BLOCKED(awaiting_human)
	_, _ = eng.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-1", SubjectId: "coord", TargetScope: "sw1", OpId: "op-rule-stall"},
		Rule:  &nervv1.TriggerRule{RuleId: "stall-watch", Kind: nervv1.TriggerKind_TRIGGER_KIND_ON_STALL, TargetRole: "monitor", Enabled: true},
	})
	eng.UpdateStallInfo("sw1", AgentStallInfo{LastActivity: curTime.Add(-20 * time.Minute), AwaitingHuman: true, StallThreshold: 5 * time.Minute})
	if fire, err := eng.EvaluateOnStall(ctx, "sw1", curTime); err != nil || fire != nil {
		t.Fatalf("on_stall must exclude BLOCKED(awaiting_human), got %+v err=%v", fire, err)
	}
	eng.UpdateStallInfo("sw1", AgentStallInfo{LastActivity: curTime.Add(-20 * time.Minute), AwaitingHuman: false, StallThreshold: 5 * time.Minute})
	if fire, err := eng.EvaluateOnStall(ctx, "sw1", curTime); err != nil || fire == nil {
		t.Fatalf("on_stall should fire when stalled and not awaiting human, got %+v err=%v", fire, err)
	}
}

// 5. 回归验证 P1-06（QueryTrace 与定序并发零死锁）与 P1-15（扇出预算按排序集合确定性分配）。
func TestP1_06_And_P1_15_QueryTraceConcurrencyAndSortedFanout(t *testing.T) {
	ctx := context.Background()
	eng, _ := newTestEngine(t, "hub-1", nil, nil)
	sk := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-race", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	// P1-15：输入顺序倒序的 mentions 在预算=3 时仍按字典序选中 @a, @b, @c（而非 @z, @y, @x）。
	res, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-sorted", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "hi"}, func(e *nervv1.CanonicalEnvelope) {
		e.TraceId = "trace-conc"
		e.ExplicitMentions = []string{"@z", "@b", "@y", "@a", "@c", "@a"}
	}))
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Submit failed: %+v err=%v", res, err)
	}
	scopeRef, _ := spi.FormatScopeRef(sk)
	readResp, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef})
	gotMentions := readResp.GetMessages()[0].GetResolvedMentions()
	if strings.Join(gotMentions, ",") != "@a,@b,@c" {
		t.Fatalf("P1-15 regression: expected sorted deterministic mentions @a,@b,@c, got %v", gotMentions)
	}

	// P1-06：并发交替执行 Submit（持 seqMu -> Projection）与 QueryTrace（Projection -> seqMu），限时 3s 零死锁。
	runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			_, _ = eng.Submit(runCtx, makeSignedIntent(t, sk, alice, fmt.Sprintf("op-conc-%d", i), PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "msg"}, func(e *nervv1.CanonicalEnvelope) {
				e.TraceId = "trace-conc"
			}))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			_, _ = eng.QueryTrace(runCtx, alice, &nervv1.QueryTraceRequest{TraceId: "trace-conc"})
		}
	}()
	wg.Wait()
	if runCtx.Err() != nil {
		t.Fatalf("P1-06 regression: QueryTrace + Submit deadlocked: %v", runCtx.Err())
	}
}

// nonAtomicOnlyLog 仅实现 spi.AuthorityLog（刻意不实现 AtomicBatchAuthorityLog），用于验证 P1-15 严禁静默拆分多事件。
type nonAtomicOnlyLog struct {
	inner *memAuthorityLog
}

func (n *nonAtomicOnlyLog) EnsureStream(ctx context.Context, cfg spi.AuthorityStreamConfig) error {
	return n.inner.EnsureStream(ctx, cfg)
}
func (n *nonAtomicOnlyLog) Append(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	return n.inner.Append(ctx, stream, expectedLastSeq, env)
}
func (n *nonAtomicOnlyLog) Read(ctx context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	return n.inner.Read(ctx, stream, afterSeq, limit)
}
func (n *nonAtomicOnlyLog) ReadBySeqs(ctx context.Context, stream *nervv1.StreamKey, seqs []uint64) ([]*nervv1.CanonicalEnvelope, error) {
	return n.inner.ReadBySeqs(ctx, stream, seqs)
}
func (n *nonAtomicOnlyLog) Tail(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	return n.inner.Tail(ctx, stream)
}

// failBatchAuthorityLog 模拟原子批提交失败（全有或全无回滚，零半提交）。
type failBatchAuthorityLog struct {
	*memAuthorityLog
	failBatch bool
}

func (f *failBatchAuthorityLog) AppendBatch(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, envs []*nervv1.CanonicalEnvelope) ([]*nervv1.EventRef, error) {
	if f.failBatch {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW, "injected batch failure")
	}
	return f.memAuthorityLog.AppendBatch(ctx, stream, expectedLastSeq, envs)
}

// multiEventPolicy 模拟单次 Decide 返回 2 条策略事件的场景（用于验证 P1-15 原子批边界与零半提交入账）。
type multiEventPolicy struct {
	stubPolicy
}

func (p *multiEventPolicy) Decide(_ *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	ev1 := proto.Clone(intent).(*nervv1.CanonicalEnvelope)
	ev2 := proto.Clone(intent).(*nervv1.CanonicalEnvelope)
	ev2.OpId = intent.GetOpId() + ":follow"
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{ev1, ev2}}
}

// 6. 回归验证 P1-15（二轮红队）：多事件决定在非原子日志上必须硬拒、批失败时零半提交且绝不向 opLedger 入账 ACCEPTED。
func TestP1_15_AtomicBatchRequiredAndNoHalfCommitOpLedger(t *testing.T) {
	ctx := context.Background()
	sk := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-p115", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	intent := makeSignedIntent(t, sk, alice, "op-multi-1", "nerv.v1.CardDecidedEvent", &nervv1.CardDecidedEvent{CardId: "c-multi", CardRev: 1}, nil)

	buildEngineWithLog := func(log spi.AuthorityLog) *Engine {
		t.Helper()
		dir := t.TempDir()
		ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		t.Cleanup(func() { _ = ls.Close() })
		proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
		if err != nil {
			t.Fatalf("OpenProjection: %v", err)
		}
		t.Cleanup(func() { _ = proj.Close() })
		eng, err := NewEngine(Config{
			AuthorityID:  "hub-1",
			LocalNodeID:  "node-local",
			AuthorityLog: log,
			Policy:       &multiEventPolicy{},
			LocalState:   ls,
			Projection:   proj,
			ArtifactDir:  filepath.Join(dir, "art"),
		})
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		return eng
	}

	// 场景 A：底层未实现 AtomicBatchAuthorityLog，必须直接拒收 UNSUPPORTED_FEATURE，零事件落盘，Lookup 不得返 ACCEPTED。
	rawInner := newMemAuthorityLog()
	engNonAtomic := buildEngineWithLog(&nonAtomicOnlyLog{inner: rawInner})
	resA, err := engNonAtomic.Submit(ctx, intent)
	if err != nil || resA.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || resA.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("P1-15 regression: non-atomic log must reject multi-event decide with UNSUPPORTED_FEATURE, got res=%+v err=%v", resA, err)
	}
	if evs, _ := rawInner.Read(ctx, sk, 0, 10); len(evs) != 0 {
		t.Fatalf("P1-15 regression: non-atomic log must have 0 events appended, got %d", len(evs))
	}
	if lk, _ := engNonAtomic.Lookup(ctx, intent.GetOpKey()); lk.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("P1-15 regression: failed multi-event op must NOT appear ACCEPTED in Lookup: %+v", lk)
	}

	// 场景 B：底层实现 AtomicBatchAuthorityLog，但 AppendBatch 失败回滚；必须零事件落盘、零 opLedger 入账，同键重试不被误判 ACCEPTED。
	fbLog := &failBatchAuthorityLog{memAuthorityLog: newMemAuthorityLog(), failBatch: true}
	engAtomic := buildEngineWithLog(fbLog)
	resB, err := engAtomic.Submit(ctx, intent)
	if err != nil || resB.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || resB.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW {
		t.Fatalf("P1-15 regression: failed batch must reject with STORAGE_FULL_DISCARD_NEW, got res=%+v err=%v", resB, err)
	}
	if evs, _ := fbLog.Read(ctx, sk, 0, 10); len(evs) != 0 {
		t.Fatalf("P1-15 regression: failed atomic batch must leave 0 events in log, got %d", len(evs))
	}
	if lk, _ := engAtomic.Lookup(ctx, intent.GetOpKey()); lk.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("P1-15 regression: failed atomic batch must NOT enter opLedger as ACCEPTED: %+v", lk)
	}

	// 场景 C：恢复存储后同 OpKey 重试，原子批全部落盘成功，2 条事件链路完整且 Lookup 返 ACCEPTED。
	fbLog.failBatch = false
	resC, err := engAtomic.Submit(ctx, intent)
	if err != nil || resC.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("retry after batch recovery should succeed: res=%+v err=%v", resC, err)
	}
	evs, _ := fbLog.Read(ctx, sk, 0, 10)
	if len(evs) != 2 {
		t.Fatalf("expected exactly 2 atomically committed events, got %d", len(evs))
	}
	if lk, _ := engAtomic.Lookup(ctx, intent.GetOpKey()); lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || lk.GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("expected Lookup ACCEPTED at primary seq=1, got %+v", lk)
	}
}

// 7. 回归验证三轮 P1-14（重放恢复强制校验 required_features）与 P2-02（投影读取与 ResolveRef 完整还原 32B EventDigest + Parents + Basis）。
func TestRound3_P1_14_And_P2_02_RecoveryRequiredFeaturesAndProjectionEventRefs(t *testing.T) {
	ctx := context.Background()
	sk := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-r3", HomeEpoch: 1}
	scopeRef, _ := spi.FormatScopeRef(sk)
	alice := &nervv1.Principal{Issuer: "hub-1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	// --- P2-02：Parents / Basis 与 32B EventDigest 在投影 ReadMessages / QueryTrace / ResolveRef 中完整无损还原 ---
	eng, _ := newTestEngine(t, "hub-1", nil, nil)
	r1, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-parent", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "parent msg"}, func(e *nervv1.CanonicalEnvelope) {
		e.TraceId = "trace-r3"
	}))
	if err != nil || r1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("submit parent failed: %+v err=%v", r1, err)
	}
	parentRef := r1.GetReceipt().GetEventRef()
	if err := spi.ValidateEventRef(parentRef); err != nil {
		t.Fatalf("parent EventRef invalid: %v", err)
	}

	r2, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-child", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "child msg"}, func(e *nervv1.CanonicalEnvelope) {
		e.TraceId = "trace-r3"
		e.Parents = []*nervv1.EventRef{parentRef}
		e.Basis = []*nervv1.EventRef{parentRef}
	}))
	if err != nil || r2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("submit child failed: %+v err=%v", r2, err)
	}

	readResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef})
	if err != nil || len(readResp.GetMessages()) != 2 {
		t.Fatalf("ReadMessages failed: %+v err=%v", readResp, err)
	}
	childMsg := readResp.GetMessages()[1]
	if err := spi.ValidateEventRef(childMsg.GetRef()); err != nil {
		t.Fatalf("P2-02 regression: projected ReadMessages EventRef missing valid 32B digest: %v", err)
	}
	if len(childMsg.GetParents()) != 1 || len(childMsg.GetBasis()) != 1 {
		t.Fatalf("P2-02 regression: projected Parents/Basis lost: parents=%d basis=%d", len(childMsg.GetParents()), len(childMsg.GetBasis()))
	}
	if err := spi.ValidateEventRef(childMsg.GetParents()[0]); err != nil {
		t.Fatalf("P2-02 regression: projected Parent EventRef invalid: %v", err)
	}
	if err := spi.ValidateEventRef(childMsg.GetBasis()[0]); err != nil {
		t.Fatalf("P2-02 regression: projected Basis EventRef invalid: %v", err)
	}

	// ResolveRef 必须同样返回带 32B EventDigest 且保留 Parents/Basis 的完整消息。
	resolved, err := eng.ResolveRef(ctx, alice, childMsg.GetEventUri(), nil)
	if err != nil {
		t.Fatalf("ResolveRef failed: %v", err)
	}
	if err := spi.ValidateEventRef(resolved.GetMessage().GetRef()); err != nil {
		t.Fatalf("P2-02 regression: ResolveRef EventRef failed ValidateEventRef: %v", err)
	}
	if len(resolved.GetMessage().GetParents()) != 1 || len(resolved.GetMessage().GetBasis()) != 1 {
		t.Fatalf("P2-02 regression: ResolveRef lost Parents/Basis: %+v", resolved.GetMessage())
	}

	// QueryTrace 同样必须保留 32B EventDigest、Parents 与 Basis。
	tr, err := eng.QueryTrace(ctx, alice, &nervv1.QueryTraceRequest{TraceId: "trace-r3"})
	if err != nil || len(tr.GetEvents()) != 2 || len(tr.GetEvents()[1].GetParents()) != 1 {
		t.Fatalf("P2-02 regression: QueryTrace lost Parents/EventRef: %+v err=%v", tr, err)
	}

	// --- P1-14：带不支持 required_features 的历史事件在 RecoverStream 重放时必须拒收并禁止进入 opLedger ---
	sharedLog := newMemAuthorityLog()
	newEngineOnLog := func(feats []string) *Engine {
		dir := t.TempDir()
		ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		t.Cleanup(func() { _ = ls.Close() })
		proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
		if err != nil {
			t.Fatalf("OpenProjection: %v", err)
		}
		t.Cleanup(func() { _ = proj.Close() })
		e, err := NewEngine(Config{
			AuthorityID:       "hub-1",
			LocalNodeID:       "node-local",
			AuthorityLog:      sharedLog,
			LocalState:        ls,
			Projection:        proj,
			ArtifactDir:       filepath.Join(dir, "art"),
			SupportedFeatures: feats,
		})
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		return e
	}

	engV2 := newEngineOnLog([]string{"future.feat.v2"})
	featIntent := makeSignedIntent(t, sk, alice, "op-feat-v2", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "needs v2"}, func(e *nervv1.CanonicalEnvelope) {
		e.RequiredFeatures = []string{"future.feat.v2"}
	})
	featIntent.RequiredFeatures = []string{"future.feat.v2"}
	if res, err := engV2.Submit(ctx, featIntent); err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("engV2 submit failed: %+v err=%v", res, err)
	}

	// 旧版引擎（不支持 future.feat.v2）重放同一权威流必须报 UNSUPPORTED_REQUIRED_FEATURE 且 Lookup 绝不可返 ACCEPTED！
	engOld := newEngineOnLog(nil)
	if err := engOld.RecoverStream(ctx, sk, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE {
		t.Fatalf("P1-14 regression: RecoverStream must reject unsupported required_features, got err=%v", err)
	}
	if !engOld.IsRecoveryRequired() {
		t.Fatal("P1-14 regression: engine must freeze in recoveryRequired after unsupported feature on replay")
	}
	if lk, _ := engOld.Lookup(ctx, featIntent.GetOpKey()); lk.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("P1-14 regression: unsupported historical event must NOT appear ACCEPTED in opLedger: %+v", lk)
	}
}

// 8. 回归验证四轮 NEW-P0-03 协作侧纵深防线：非空权威流即使跳过启动 RecoverStream 直接进入 Submit，
// 也必须先全量重建永久 opLedger 再判重，同完整 OpKey 严禁重复落盘产生 seq=2！
func TestRound4_NEW_P0_03_NonEmptyUnrecoveredStreamRebuildsOpLedgerBeforeSubmit(t *testing.T) {
	ctx := context.Background()
	sharedLog := newMemAuthorityLog()
	sk := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "team_ESCROW_ROOM_notes", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	buildEngine := func() *Engine {
		dir := t.TempDir()
		ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		t.Cleanup(func() { _ = ls.Close() })
		proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
		if err != nil {
			t.Fatalf("OpenProjection: %v", err)
		}
		t.Cleanup(func() { _ = proj.Close() })
		e, err := NewEngine(Config{
			AuthorityID:  "hub-1",
			LocalNodeID:  "node-local",
			AuthorityLog: sharedLog,
			LocalState:   ls,
			Projection:   proj,
			ArtifactDir:  filepath.Join(dir, "art"),
		})
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		return e
	}

	intent := makeSignedIntent(t, sk, alice, "op-perm-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{Body: "first commit"}, nil)
	eng1 := buildEngine()
	r1, err := eng1.Submit(ctx, intent)
	if err != nil || r1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || r1.GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("first submit failed: %+v err=%v", r1, err)
	}

	// 模拟重启后未对该流调用 RecoverStream，直接收到同完整 OpKey 重试提交！
	eng2 := buildEngine()
	r2, err := eng2.Submit(ctx, intent)
	if err != nil || r2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("retry submit after restart failed: %+v err=%v", r2, err)
	}
	if r2.GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("NEW-P0-03 regression: retry on unrecovered non-empty stream produced duplicate seq=%d (want 1)", r2.GetReceipt().GetEventRef().GetSeq())
	}
	if evs, _ := sharedLog.Read(ctx, sk, 0, 10); len(evs) != 1 {
		t.Fatalf("NEW-P0-03 regression: expected exactly 1 event in AuthorityLog, got %d", len(evs))
	}
}

// 9. 回归验证五轮 NEW-P0-03 / P1-13：盲评主持人提前揭晓在 Hub 重启后必须保留永久 OpKey 幂等账本，
// 同键重投第 1 轮返回原回执绝不跨轮揭晓第 2 轮，新键跨轮请求亦必返 ROUND_MISMATCH！
func TestRound5_NEW_P0_03_BlindRoundEarlyRevealPermanentIdempotencyAcrossRestart(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 26, 14, 0, 0, 0, time.UTC)
	sharedLog := newMemAuthorityLog()
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "blind-r5", HomeEpoch: 1}
	roomURI, _ := spi.FormatScopeRef(roomSK)
	mod := &nervv1.Principal{Issuer: "hub-1", SubjectId: "mod-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	voter := &nervv1.Principal{Issuer: "hub-1", SubjectId: "voter-2", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	buildEngine := func() *Engine {
		dir := t.TempDir()
		ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
		if err != nil {
			t.Fatalf("OpenLocalState: %v", err)
		}
		t.Cleanup(func() { _ = ls.Close() })
		proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
		if err != nil {
			t.Fatalf("OpenProjection: %v", err)
		}
		t.Cleanup(func() { _ = proj.Close() })
		e, err := NewEngine(Config{
			AuthorityID:  "hub-1",
			LocalNodeID:  "node-local",
			AuthorityLog: sharedLog,
			LocalState:   ls,
			Projection:   proj,
			ArtifactDir:  filepath.Join(dir, "art"),
			Now:          func() time.Time { return curTime },
		})
		if err != nil {
			t.Fatalf("NewEngine: %v", err)
		}
		return e
	}

	eng1 := buildEngine()
	// 建盲评会议室（允许兼任投票者的主持人交卷后早揭）
	if r, err := eng1.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-r5",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "mod-1", Principal: mod, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "voter-2", Principal: voter, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create blind room: %+v err=%v", r, err)
	}

	// 开第 1 轮并由主持人交卷（min_quorum=1），随后提前揭晓第 1 轮
	_, _ = eng1.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-open-r1", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			Voters:      []string{"mod-1", "voter-2"},
			MinQuorum:   1,
			Deadline:    timestamppb.New(curTime.Add(10 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	}, nil))
	_, _ = eng1.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-c-r1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "r1-draft",
	}, nil))

	revealR1Intent := makeSignedIntent(t, roomSK, mod, "op-reveal-r1", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 1,
	}, nil)
	r1Rev, err := eng1.Submit(ctx, revealR1Intent)
	if err != nil || r1Rev.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("early reveal r1 failed: %+v err=%v", r1Rev, err)
	}
	origSeq := r1Rev.GetReceipt().GetEventRef().GetSeq()

	// 模拟 Hub 重启：新 Engine 恢复流 -> Lookup(op-reveal-r1) 必须找回原回执 origSeq！
	eng2 := buildEngine()
	if err := eng2.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("RecoverStream after restart: %v", err)
	}
	lk, err := eng2.Lookup(ctx, revealR1Intent.GetOpKey())
	if err != nil || lk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || lk.GetReceipt().GetEventRef().GetSeq() != origSeq {
		t.Fatalf("NEW-P0-03 regression: Lookup(op-reveal-r1) after restart must return ACCEPTED@%d, got %+v err=%v", origSeq, lk, err)
	}

	// 开启第 2 轮并由主持人交卷（尚未揭晓）
	if r, err := eng2.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-open-r2", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       2,
			PhaseRev:    2,
			Voters:      []string{"mod-1", "voter-2"},
			MinQuorum:   1,
			Deadline:    timestamppb.New(curTime.Add(20 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("open r2 failed: %+v err=%v", r, err)
	}
	_, _ = eng2.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-c-r2", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 2, Body: "SECRET_ROUND_2_MUST_STAY_HIDDEN",
	}, nil))

	// 1. 原封不动重投第 1 轮揭晓请求：必须幂等返回原回执 origSeq，绝不可揭晓第 2 轮！
	replayRes, err := eng2.Submit(ctx, revealR1Intent)
	if err != nil || replayRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || replayRes.GetReceipt().GetEventRef().GetSeq() != origSeq {
		t.Fatalf("NEW-P0-03 regression: replaying r1 reveal must return original seq=%d, got %+v err=%v", origSeq, replayRes, err)
	}
	msgs, _ := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(msgs.GetMessages()) != 1 {
		t.Fatalf("NEW-P0-03 regression: Round 2 was leaked/revealed by replaying Round 1 reveal! visible=%d", len(msgs.GetMessages()))
	}

	// 2. 用新 OpKey 携带 Round=1 请求揭晓当前活动第 2 轮：必须返回 ROUND_MISMATCH，第 2 轮仍保密！
	crossRoundRes, err := eng2.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-reveal-r1-newkey", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 1,
	}, nil))
	if err != nil || crossRoundRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH {
		t.Fatalf("NEW-P0-03 regression: Round=1 reveal while Round 2 active must return ROUND_MISMATCH, got %+v err=%v", crossRoundRes, err)
	}
	msgs2, _ := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(msgs2.GetMessages()) != 1 {
		t.Fatalf("NEW-P0-03 regression: Round 2 leaked after cross-round reveal attempt! visible=%d", len(msgs2.GetMessages()))
	}

	// 3. 六轮 NEW-P0-03 回归：新 OpKey 省略目标轮次（Round=0）请求揭晓必须返回 ROUND_MISMATCH，绝不可揭晓当前第 2 轮！
	zeroRoundRes, err := eng2.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-reveal-zero-round", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 0,
	}, nil))
	if err != nil || zeroRoundRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH {
		t.Fatalf("Round 6 NEW-P0-03 regression: Round=0 reveal must return ROUND_MISMATCH, got %+v err=%v", zeroRoundRes, err)
	}
	msgs3, _ := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(msgs3.GetMessages()) != 1 {
		t.Fatalf("Round 6 NEW-P0-03 regression: Round 2 leaked after Round=0 reveal attempt! visible=%d", len(msgs3.GetMessages()))
	}

	// 4. 显式携带 Round=2 正常揭晓当前第 2 轮。
	r2Rev, err := eng2.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-reveal-r2-explicit", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 2,
	}, nil))
	if err != nil || r2Rev.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("explicit Round=2 reveal failed: %+v err=%v", r2Rev, err)
	}
	msgs4, _ := eng2.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(msgs4.GetMessages()) != 2 {
		t.Fatalf("expected 2 visible messages after explicit Round=2 reveal, got %d", len(msgs4.GetMessages()))
	}
}

// TestRound7_BlindRoundTwoVotersAutoRevealCommitRefAndAuthorPrincipal 回归验证七轮附加项：
// 两名投票人先后交卷触发自动揭晓时：
// 1. 两份 RoomRevealBodyEvent 的 CommitRef.Seq 均非零，且严格对应各自 room.commit 的真实定序 seq；
// 2. 每条 room.reveal_body 信封的 From 与 Principal.SubjectId 严格归属原作者，绝不误填成最后触发揭晓的投票人。
func TestRound7_BlindRoundTwoVotersAutoRevealCommitRefAndAuthorPrincipal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	log := newMemAuthorityLog()
	curTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	t.Cleanup(func() { _ = ls.Close() })
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
	if err != nil {
		t.Fatalf("OpenProjection: %v", err)
	}
	t.Cleanup(func() { _ = proj.Close() })
	eng, err := NewEngine(Config{
		AuthorityID:  "h1",
		LocalNodeID:  "node-local",
		AuthorityLog: log,
		LocalState:   ls,
		Projection:   proj,
		ArtifactDir:  filepath.Join(dir, "art"),
		Now:          func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	roomSK := &nervv1.StreamKey{
		AuthorityId: "h1",
		HomeEpoch:   1,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "blind-two-voters-r7",
	}
	voterA := &nervv1.Principal{Issuer: "h1", SubjectId: "mod-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	voterB := &nervv1.Principal{Issuer: "h1", SubjectId: "voter-2", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, voterA, "op-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-two-voters-r7",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "mod-1", Principal: voterA, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "voter-2", Principal: voterB, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create blind room: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, voterA, "op-open-r1", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			Voters:      []string{"mod-1", "voter-2"},
			MinQuorum:   2,
			Deadline:    timestamppb.New(curTime.Add(10 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("open r1: %+v err=%v", r, err)
	}

	// Voter A 先交卷，Voter B 后交卷触发自动翻面
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, voterA, "op-commit-a", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "entry-from-mod-1",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("commit A: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, voterB, "op-commit-b", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "entry-from-voter-2",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("commit B: %+v err=%v", r, err)
	}

	rawEvts, err := log.Read(ctx, roomSK, 0, 100)
	if err != nil {
		t.Fatalf("AuthorityLog.Read: %v", err)
	}
	commitSeqs := make(map[string]uint64)
	revealCount := 0
	var revealedEv *nervv1.RoomRoundRevealedEvent
	var revealTriggerSub string
	for _, ev := range rawEvts {
		switch ev.GetPayloadType() {
		case PayloadRoomCommit:
			rc := &nervv1.RoomCommitEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rc); err != nil {
				t.Fatalf("unmarshal commit: %v", err)
			}
			commitSeqs[rc.GetParticipantId()] = ev.GetRef().GetSeq()
		case PayloadRoomRevealBody:
			revealCount++
			rb := &nervv1.RoomRevealBodyEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rb); err != nil {
				t.Fatalf("unmarshal reveal body: %v", err)
			}
			pid := rb.GetParticipantId()
			wantCommitSeq := commitSeqs[pid]
			if wantCommitSeq == 0 || rb.GetCommitRef().GetSeq() != wantCommitSeq {
				t.Fatalf("Round 7 regression: reveal body for %q has commit_ref.seq=%d, want commit seq=%d", pid, rb.GetCommitRef().GetSeq(), wantCommitSeq)
			}
			if ev.GetFrom() != pid {
				t.Fatalf("Round 7 regression: reveal body From=%q != participant_id=%q", ev.GetFrom(), pid)
			}
			if ev.GetPrincipal().GetSubjectId() != pid {
				t.Fatalf("Round 7 regression: reveal body Principal.SubjectId=%q != original author %q", ev.GetPrincipal().GetSubjectId(), pid)
			}
		case PayloadRoomRevealed:
			rev := &nervv1.RoomRoundRevealedEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rev); err != nil {
				t.Fatalf("unmarshal revealed: %v", err)
			}
			revealedEv = rev
			revealTriggerSub = ev.GetPrincipal().GetSubjectId()
		}
	}
	if revealCount != 2 || revealedEv == nil || len(revealedEv.GetIncludedRefs()) != 2 {
		t.Fatalf("expected 2 reveal bodies and RoomRoundRevealed with 2 included_refs, got revealCount=%d revealed=%+v", revealCount, revealedEv)
	}
	if revealTriggerSub != "voter-2" {
		t.Fatalf("expected RoomRoundRevealed trigger principal='voter-2', got %q", revealTriggerSub)
	}
}

// TestWebConsoleV3_VoidRoundG22AndReadDirectMessages 覆盖 #231 M3 改动：
// B-09 VOID_ROUND（仅作废当前轮次至 VOIDED、严禁归档房间、强验 MODERATOR、随后可开下一轮）、
// B-08 RoomCommitRef 辅助、G-22 ReadMessages before_ref/latest 升序翻页与互斥校验、G-24 ReadDirectMessages 双方隔离读取。
func TestWebConsoleV3_VoidRoundG22AndReadDirectMessages(t *testing.T) {
	ctx := context.Background()
	curTime := time.Date(2026, 12, 26, 14, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	log := newMemAuthorityLog()
	ls, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: filepath.Join(dir, "ls.db"), Migrations: LocalStateMigrations()})
	if err != nil {
		t.Fatalf("OpenLocalState: %v", err)
	}
	t.Cleanup(func() { _ = ls.Close() })
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{Path: filepath.Join(dir, "proj.db"), Migrations: ProjectionMigrations()})
	if err != nil {
		t.Fatalf("OpenProjection: %v", err)
	}
	t.Cleanup(func() { _ = proj.Close() })
	eng, err := NewEngine(Config{
		AuthorityID:  "h1",
		LocalNodeID:  "node-local",
		AuthorityLog: log,
		LocalState:   ls,
		Projection:   proj,
		ArtifactDir:  filepath.Join(dir, "art"),
		Now:          func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// -------- 1. B-09 VOID_ROUND 仅作废本轮 + 强验 MODERATOR + 不归档房间可续开 R2 --------
	roomSK := &nervv1.StreamKey{
		AuthorityId: "h1",
		HomeEpoch:   1,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "blind-void-b09",
	}
	roomScopeRef, _ := spi.FormatScopeRef(roomSK)
	mod := &nervv1.Principal{Issuer: "h1", SubjectId: "mod-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-a"}
	voter := &nervv1.Principal{Issuer: "h1", SubjectId: "voter-2", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	obs := &nervv1.Principal{Issuer: "h1", SubjectId: "obs-3", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-void-b09",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "mod-1", Principal: mod, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "voter-2", Principal: voter, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "obs-3", Principal: obs, Role: nervv1.RoomRole_ROOM_ROLE_OBSERVER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create blind room: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-r1-open", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			Voters:      []string{"mod-1", "voter-2"},
			MinQuorum:   2,
			Deadline:    timestamppb.New(curTime.Add(10 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("open r1: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, voter, "op-r1-commit", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "secret-blind-entry-r1",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("voter commit r1: %+v err=%v", r, err)
	}
	// B-08 辅助验证：RoomCommitRef 仅返回已提交者承诺 URI
	if ref := eng.RoomCommitRef(roomScopeRef, "voter-2"); ref == "" {
		t.Fatal("已提交者 voter-2 的 RoomCommitRef 不应为空")
	}
	if ref := eng.RoomCommitRef(roomScopeRef, "mod-1"); ref != "" {
		t.Fatalf("未提交者 mod-1 的 RoomCommitRef 应为空，实际 %q", ref)
	}

	// 非主持人（voter / observer）或直接偷渡 RoomRoundVoidedEvent 或错误轮次均必须被拒
	for _, tc := range []struct {
		name     string
		actor    *nervv1.Principal
		pt       string
		msg      proto.Message
		wantCode nervv1.ErrorCode
	}{
		{
			name:     "VOTER不可VOID_ROUND",
			actor:    voter,
			pt:       PayloadRoomRevealReq,
			msg:      &nervv1.ControlRoomRequest{RoomScopeRef: roomScopeRef, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND, Round: 1},
			wantCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		},
		{
			name:     "OBSERVER不可VOID_ROUND",
			actor:    obs,
			pt:       PayloadRoomRevealReq,
			msg:      &nervv1.ControlRoomRequest{RoomScopeRef: roomScopeRef, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND, Round: 1},
			wantCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		},
		{
			name:     "禁止直接偷渡PayloadRoomVoided绕过主持人校验",
			actor:    voter,
			pt:       PayloadRoomVoided,
			msg:      &nervv1.RoomRoundVoidedEvent{Round: 1},
			wantCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		},
		{
			name:     "错误轮次号拒绝VOID_ROUND",
			actor:    mod,
			pt:       PayloadRoomRevealReq,
			msg:      &nervv1.ControlRoomRequest{RoomScopeRef: roomScopeRef, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND, Round: 99},
			wantCode: nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH,
		},
	} {
		if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, tc.actor, "op-void-neg-"+tc.name, tc.pt, tc.msg, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || r.GetErrorCode() != tc.wantCode {
			t.Fatalf("[%s] 期望 REJECTED(%v)，实际 r=%+v err=%v", tc.name, tc.wantCode, r, err)
		}
	}

	// 主持人合法执行 VOID_ROUND -> 产出 RoomRoundVoidedEvent（绝非 RoomArchivedEvent），房间未归档，盲稿明文零泄露
	voidRes, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-r1-void", PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomScopeRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND,
		Round:        1,
	}, nil))
	if err != nil || voidRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("主持人 VOID_ROUND 应成功: %+v err=%v", voidRes, err)
	}
	rawEvts, _ := log.Read(ctx, roomSK, 0, 100)
	sawVoided := false
	for _, ev := range rawEvts {
		if ev.GetPayloadType() == PayloadRoomArchived {
			t.Fatal("B-09 违例：VOID_ROUND 严禁写入 RoomArchivedEvent 归档整个房间")
		}
		if ev.GetPayloadType() == PayloadRoomVoided {
			sawVoided = true
		}
	}
	if !sawVoided {
		t.Fatal("VOID_ROUND 必须写入 RoomRoundVoidedEvent")
	}

	rmRead, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomScopeRef, Limit: 20})
	if err != nil {
		t.Fatalf("ReadMessages(room): %v", err)
	}
	if rmRead.GetRoomState().GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_VOIDED {
		t.Fatalf("VOID_ROUND 后房间阶段应为 VOIDED，实际: %v", rmRead.GetRoomState().GetPhase())
	}
	if len(rmRead.GetMessages()) != 0 {
		t.Fatalf("作废盲评轮后盲稿正文绝不可进入可见消息，实际 len=%d", len(rmRead.GetMessages()))
	}

	// 不能重复开启已作废的 R1，但必须可以继续开启 R2（证明房间未被归档）
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-r1-reopen", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{Round: 1, PhaseRev: 2, Voters: []string{"mod-1", "voter-2"}, MinQuorum: 2, Deadline: timestamppb.New(curTime.Add(20 * time.Minute))},
	}, nil)); err != nil || r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH {
		t.Fatalf("禁止重复开启已作废的第 1 轮，实际: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, mod, "op-r2-open", PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{Round: 2, PhaseRev: 2, Voters: []string{"mod-1", "voter-2"}, MinQuorum: 2, Deadline: timestamppb.New(curTime.Add(20 * time.Minute))},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("VOID_ROUND 后应可开启第 2 轮（房间未归档）: %+v err=%v", r, err)
	}
	rmRead2, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomScopeRef, Limit: 20})
	if rmRead2.GetRoomState().GetRound() != 2 || rmRead2.GetRoomState().GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING ||
		rmRead2.GetRoomState().GetVoterCount() != 2 || rmRead2.GetRoomState().GetMinQuorum() != 2 {
		t.Fatalf("开启 R2 后房间头应为 R2/COMMITTING(voters=2,quorum=2)，实际: %+v", rmRead2.GetRoomState())
	}
	// S1-P1-03：验证 RoomStateForViewer 同步返回最新第 2 轮 COMMITTING（绝不回退旧 VOIDED），且个人视角字段精确
	modHdr, archived2, err := eng.RoomStateForViewer(ctx, roomScopeRef, mod)
	if err != nil || archived2 || modHdr.GetRound() != 2 || modHdr.GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING ||
		modHdr.GetMyRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR || modHdr.GetMyCommitRef() != "" {
		t.Fatalf("S1-P1-03 RoomStateForViewer(mod) 异常: hdr=%+v archived=%v err=%v", modHdr, archived2, err)
	}
	// S2-P1-11：新开盲评轮 voters=[] 或含 observer 或 min_quorum > len(voters) 必须硬拒 INVALID_SCOPE_REF
	roomSK2 := &nervv1.StreamKey{AuthorityId: "h1", HomeEpoch: 1, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "blind-guard-s2p111"}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK2, mod, "op-rm2-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset: "room_blind_round", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "blind-guard-s2p111",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE, WakePolicy: nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND, EscrowEnabled: true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "mod-1", Principal: mod, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "obs-3", Principal: obs, Role: nervv1.RoomRole_ROOM_ROLE_OBSERVER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("create blind-guard room: %+v err=%v", r, err)
	}
	for _, tc := range []struct {
		name string
		spec *nervv1.BlindRoundOpenSpec
	}{
		{name: "空voters", spec: &nervv1.BlindRoundOpenSpec{Round: 1, Voters: nil, MinQuorum: 1}},
		{name: "observer入voters", spec: &nervv1.BlindRoundOpenSpec{Round: 1, Voters: []string{"mod-1", "obs-3"}, MinQuorum: 1}},
		{name: "min_quorum大于voters数", spec: &nervv1.BlindRoundOpenSpec{Round: 1, Voters: []string{"mod-1"}, MinQuorum: 2}},
	} {
		if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK2, mod, "op-bad-open-"+tc.name, PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{Spec: tc.spec}, nil)); err != nil || r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
			t.Fatalf("S2-P1-11 [%s] 必须拒收 INVALID_SCOPE_REF，实际: %+v err=%v", tc.name, r, err)
		}
	}

	// -------- 2. G-22 ReadMessages before_ref / latest / 互斥校验 --------
	swarmSK := &nervv1.StreamKey{
		AuthorityId: "h1",
		HomeEpoch:   1,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-g22",
	}
	swarmRef, _ := spi.FormatScopeRef(swarmSK)
	alice := &nervv1.Principal{Issuer: "h1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-a"}
	bob := &nervv1.Principal{Issuer: "h1", SubjectId: "bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	carol := &nervv1.Principal{Issuer: "h1", SubjectId: "carol", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}

	for i := 1; i <= 5; i++ {
		if r, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, alice, fmt.Sprintf("op-m-%d", i), PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE, Body: fmt.Sprintf("msg-%d", i),
		}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("post msg %d: %+v err=%v", i, r, err)
		}
	}
	latestResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmRef, Latest: true, Limit: 2})
	if err != nil || len(latestResp.GetMessages()) != 2 ||
		latestResp.GetMessages()[0].GetBody() != "msg-4" || latestResp.GetMessages()[1].GetBody() != "msg-5" {
		t.Fatalf("G-22 latest=true,limit=2 应按升序返回 msg-4,msg-5，实际: %+v err=%v", latestResp.GetMessages(), err)
	}
	beforeResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:  swarmRef,
		BeforeRef: latestResp.GetMessages()[0].GetRef(), // before #4 -> #2, #3
		Limit:     2,
	})
	if err != nil || len(beforeResp.GetMessages()) != 2 ||
		beforeResp.GetMessages()[0].GetBody() != "msg-2" || beforeResp.GetMessages()[1].GetBody() != "msg-3" {
		t.Fatalf("G-22 before_ref=#4,limit=2 应按升序返回 msg-2,msg-3，实际: %+v err=%v", beforeResp.GetMessages(), err)
	}
	if _, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:  swarmRef,
		BeforeRef: latestResp.GetMessages()[0].GetRef(),
		Latest:    true,
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("G-22 同时填 before_ref 与 latest 必须拒绝 INVALID_SCOPE_REF，实际 err=%v", err)
	}

	// -------- 3. G-24 ReadDirectMessages 双方隔离与翻页 --------
	postDM := func(opID string, from *nervv1.Principal, to, pairID, body string) {
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    swarmSK,
			OpId:            opID,
			Principal:       from,
			AuthorityId:     "h1",
			SubjectSubpath:  "dm." + pairID,
			From:            from.GetSubjectId(),
			To:              to,
			PayloadType:     PayloadDirectMessage,
		}
		b, _ := proto.Marshal(&nervv1.DirectMessageSentEvent{PairId: pairID, Body: body})
		env.Payload = b
		dig, _ := spi.ComputeIntentDigest(env)
		rawEnv, _ := proto.Marshal(env)
		stableScope, _ := spi.StableStreamTargetScope(swarmSK)
		r, err := eng.Submit(ctx, &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             &nervv1.OpKey{Issuer: from.GetIssuer(), SubjectId: from.GetSubjectId(), TargetScope: stableScope, OpId: opID},
			IntentDigest:      dig,
			RawEnvelopeBytes:  rawEnv,
			Signer:            from,
			TargetAuthorityId: "h1",
		})
		if err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("submit DM %s failed: %+v err=%v", opID, r, err)
		}
	}
	postDM("op-dm-1", alice, "bob", "alice_bob", "dm-ab-1")
	postDM("op-dm-2", bob, "alice", "alice_bob", "dm-ab-2")
	postDM("op-dm-3", carol, "bob", "bob_carol", "dm-cb-secret")
	postDM("op-dm-4", alice, "bob", "alice_bob", "dm-ab-3")

	wantABChannel, err := spi.FormatDMChannel("alice", "bob")
	if err != nil {
		t.Fatalf("FormatDMChannel(alice,bob): %v", err)
	}
	dmLatest, err := eng.ReadDirectMessages(ctx, alice, &nervv1.ReadDirectMessagesRequest{
		SwarmId: "sw-g22",
		Peer:    "bob",
		Latest:  true,
		Limit:   2,
	})
	if err != nil || len(dmLatest.GetMessages()) != 2 ||
		dmLatest.GetMessages()[0].GetBody() != "dm-ab-2" || dmLatest.GetMessages()[1].GetBody() != "dm-ab-3" ||
		dmLatest.GetMessages()[0].GetChannel() != wantABChannel {
		t.Fatalf("G-24 ReadDirectMessages(alice,bob,latest=2) 异常: wantCh=%q got=%+v err=%v", wantABChannel, dmLatest.GetMessages(), err)
	}
	// S2-P1-09 黄金向量：含下划线与冒号的合法主体 human:alice_1 <-> human:bob 必须双方可逆读写
	aliceUnderscore := &nervv1.Principal{Issuer: "h1", SubjectId: "human:alice_1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-a"}
	bobColon := &nervv1.Principal{Issuer: "h1", SubjectId: "human:bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-b"}
	v2Pair, err := spi.FormatDMPairID("human:alice_1", "human:bob")
	if err != nil {
		t.Fatalf("FormatDMPairID: %v", err)
	}
	postDM("op-dm-u1", aliceUnderscore, "human:bob", v2Pair, "dm-underscore-1")
	const goldenCh = "dm.v2.68756d616e3a616c6963655f31_68756d616e3a626f62"
	for _, tc := range []struct {
		viewer *nervv1.Principal
		peer   string
	}{
		{viewer: aliceUnderscore, peer: "human:bob"},
		{viewer: bobColon, peer: "human:alice_1"},
	} {
		resp, err := eng.ReadDirectMessages(ctx, tc.viewer, &nervv1.ReadDirectMessagesRequest{SwarmId: "sw-g22", Peer: tc.peer})
		if err != nil || len(resp.GetMessages()) != 1 || resp.GetMessages()[0].GetChannel() != goldenCh || resp.GetMessages()[0].GetBody() != "dm-underscore-1" {
			t.Fatalf("S2-P1-09 含下划线主体 DM 读取失败(viewer=%s): resp=%+v err=%v", tc.viewer.GetSubjectId(), resp, err)
		}
		p1, p2, pErr := spi.ParseDMChannel(resp.GetMessages()[0].GetChannel())
		if pErr != nil || p1 != "human:alice_1" || p2 != "human:bob" {
			t.Fatalf("S2-P1-09 ParseDMChannel 反向解码失配: p1=%q p2=%q err=%v", p1, p2, pErr)
		}
	}
	dmBefore, err := eng.ReadDirectMessages(ctx, bob, &nervv1.ReadDirectMessagesRequest{
		SwarmId:   "sw-g22",
		Peer:      "alice",
		BeforeRef: dmLatest.GetMessages()[0].GetRef(),
		Limit:     5,
	})
	if err != nil || len(dmBefore.GetMessages()) != 1 || dmBefore.GetMessages()[0].GetBody() != "dm-ab-1" {
		t.Fatalf("G-24 ReadDirectMessages(bob,alice,before_ref) 异常: %+v err=%v", dmBefore.GetMessages(), err)
	}
	// 第三方 Carol 绝对看不到 Alice<->Bob 的私信
	dmCarol, err := eng.ReadDirectMessages(ctx, carol, &nervv1.ReadDirectMessagesRequest{
		SwarmId: "sw-g22",
		Peer:    "alice",
	})
	if err != nil || len(dmCarol.GetMessages()) != 0 {
		t.Fatalf("G-24 第三方 Carol 绝不能读到 Alice<->Bob 私信: %+v err=%v", dmCarol.GetMessages(), err)
	}
	// DM 绝不泄露到公共 ReadMessages
	pubMsgs, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmRef, Limit: 50})
	for _, m := range pubMsgs.GetMessages() {
		if m.GetBody() == "dm-ab-1" || m.GetBody() == "dm-cb-secret" {
			t.Fatalf("私信违规泄露到公共 ReadMessages: %+v", m)
		}
	}
}

func TestReadMessagesSwarmMainIncludesLegacyEmptyChannel(t *testing.T) {
	ctx := context.Background()
	eng, _ := newTestEngine(t, "h1", nil, nil)

	swarmSK := &nervv1.StreamKey{
		AuthorityId: "h1",
		HomeEpoch:   1,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-legacy-ch",
	}
	swarmRef, _ := spi.FormatScopeRef(swarmSK)
	alice := &nervv1.Principal{Issuer: "h1", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner-a"}

	postWithChannel := func(opID, ch, body string) {
		t.Helper()
		payload, _ := proto.Marshal(&nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:   body,
		})
		stableScope, _ := spi.StableStreamTargetScope(swarmSK)
		opKey := &nervv1.OpKey{Issuer: alice.GetIssuer(), SubjectId: alice.GetSubjectId(), TargetScope: stableScope, OpId: opID}
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    swarmSK,
			OpId:            opID,
			OpKey:           opKey,
			Principal:       alice,
			AuthorityId:     "h1",
			SubjectSubpath:  "board.post",
			From:            alice.GetSubjectId(),
			Channel:         ch,
			PayloadType:     PayloadMessagePosted,
			Payload:         payload,
		}
		dig, _ := spi.ComputeIntentDigest(env)
		env.IntentDigest = dig
		rawEnv, _ := proto.Marshal(env)
		res, err := eng.Submit(ctx, &nervv1.SignedIntent{
			ProtocolVersion:   "1.0.0",
			OpKey:             opKey,
			IntentDigest:      dig,
			RawEnvelopeBytes:  rawEnv,
			Signer:            alice,
			TargetAuthorityId: "h1",
		})
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("提交测试消息(%s)失败: res=%+v err=%v", opID, res, err)
		}
	}

	postWithChannel("op-main-1", "main", "main-msg")
	postWithChannel("op-empty-2", "", "legacy-empty-msg")
	postWithChannel("op-arch-3", "arch", "arch-msg")

	// 查询 Swarm 主频道 "main" 必须同时匹配 channel="main" 与历史 channel=""，且排除 "arch"。
	mainResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef: swarmRef,
		Channel:  "main",
		Limit:    20,
	})
	if err != nil {
		t.Fatalf("ReadMessages(main) 失败: %v", err)
	}
	if len(mainResp.GetMessages()) != 2 ||
		mainResp.GetMessages()[0].GetBody() != "main-msg" ||
		mainResp.GetMessages()[1].GetBody() != "legacy-empty-msg" {
		t.Fatalf("ReadMessages(main) 期望 [main-msg, legacy-empty-msg]，实际 %+v", mainResp.GetMessages())
	}

	// 查询自定义频道 "arch" 绝不混入 channel="" 或 "main"。
	archResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef: swarmRef,
		Channel:  "arch",
		Limit:    20,
	})
	if err != nil {
		t.Fatalf("ReadMessages(arch) 失败: %v", err)
	}
	if len(archResp.GetMessages()) != 1 || archResp.GetMessages()[0].GetBody() != "arch-msg" {
		t.Fatalf("ReadMessages(arch) 期望仅返回 [arch-msg]，实际 %+v", archResp.GetMessages())
	}
}
