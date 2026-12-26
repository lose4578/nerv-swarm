package compliance_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
)

// TestComplianceSuitesSelfCheck 使用最小内存合规参考实现验证全部 6 套合规套件自身逻辑无误。
func TestComplianceSuitesSelfCheck(t *testing.T) {
	compliance.AssertFakeRealEquivalence(t, "AuthorityLog",
		func(t *testing.T) {
			compliance.RunAuthorityLogComplianceSuite(t, func(t *testing.T) spi.AuthorityLog {
				return newMemAuthorityLog()
			})
		},
		func(t *testing.T) {
			compliance.RunAuthorityLogComplianceSuite(t, func(t *testing.T) spi.AuthorityLog {
				return newMemAuthorityLog()
			})
		},
	)

	compliance.RunKVStoreComplianceSuite(t, func(t *testing.T) spi.KVStore {
		return newMemKVStore()
	})

	compliance.RunTransportComplianceSuite(t, func(t *testing.T) spi.MeshTransport {
		return &memTransport{
			log: newMemAuthorityLog(),
			kv:  newMemKVStore(),
			bus: newMemControlBus(),
			pt:  &memPeerTransfer{},
		}
	})

	compliance.RunPolicyComplianceSuite(t, func(t *testing.T) (spi.PolicyEngine, spi.ProfileLoader, spi.BudgetGuard) {
		p := &memPolicy{}
		return p, p, p
	})

	compliance.RunCollabComplianceSuite(t, func(t *testing.T) (spi.CollabEngine, spi.RefResolver, spi.WorkspaceManager) {
		c := newMemCollab()
		return c, c, c
	})

	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		return newMemDriver(), compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{Binary: "mem-harness", Mode: "stdio", Bridge: "none", SecurityProfile: "open"},
			SpawnSpec: spi.SpawnSpec{InstanceID: "inst-1", RunEpoch: 1, Binary: "mem-harness", Mode: "stdio"},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

// ---------- 最小测试参考桩（仅存于 *_test.go） ----------

type memAuthorityLog struct {
	mu      sync.Mutex
	streams map[string][]*nervv1.CanonicalEnvelope
}

func newMemAuthorityLog() *memAuthorityLog {
	return &memAuthorityLog{streams: make(map[string][]*nervv1.CanonicalEnvelope)}
}

func streamKeyStr(sk *nervv1.StreamKey) string {
	s, _ := spi.FormatScopeRef(sk)
	return s
}

func (m *memAuthorityLog) EnsureStream(_ context.Context, cfg spi.AuthorityStreamConfig) error {
	if err := spi.ValidateAuthorityStreamConfig(cfg); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := streamKeyStr(cfg.StreamKey)
	if _, ok := m.streams[k]; !ok {
		m.streams[k] = nil
	}
	return nil
}

func (m *memAuthorityLog) Append(_ context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := streamKeyStr(stream)
	list := m.streams[k]
	lastSeq := uint64(len(list))
	if expectedLastSeq != lastSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "expected %d got %d", expectedLastSeq, lastSeq)
	}
	cp := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	nextSeq := lastSeq + 1
	if cp.Ref == nil {
		cp.Ref = &nervv1.EventRef{StreamKey: stream, Seq: nextSeq}
	}
	cp.Ref.Seq = nextSeq
	if len(cp.Ref.EventDigest) == 0 {
		prev, err := spi.GenesisDigest(stream)
		if err != nil {
			return nil, err
		}
		if lastSeq > 0 {
			prev = list[lastSeq-1].GetRef().GetEventDigest()
		}
		d, err := spi.ComputeEventDigest(prev, cp)
		if err != nil {
			return nil, err
		}
		cp.Ref.EventDigest = d
	}
	m.streams[k] = append(list, cp)
	return proto.Clone(cp.Ref).(*nervv1.EventRef), nil
}

func (m *memAuthorityLog) Read(_ context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.streams[streamKeyStr(stream)]
	var out []*nervv1.CanonicalEnvelope
	for _, ev := range list {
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
	list := m.streams[streamKeyStr(stream)]
	want := make(map[uint64]bool, len(seqs))
	for _, s := range seqs {
		want[s] = true
	}
	var out []*nervv1.CanonicalEnvelope
	for _, ev := range list {
		if want[ev.GetRef().GetSeq()] {
			out = append(out, proto.Clone(ev).(*nervv1.CanonicalEnvelope))
		}
	}
	return out, nil
}

func (m *memAuthorityLog) Tail(_ context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := m.streams[streamKeyStr(stream)]
	if len(list) == 0 {
		gen, err := spi.GenesisDigest(stream)
		if err != nil {
			return nil, err
		}
		return &nervv1.EventRef{StreamKey: stream, Seq: 0, EventDigest: gen}, nil
	}
	return proto.Clone(list[len(list)-1].GetRef()).(*nervv1.EventRef), nil
}

type memKVStore struct {
	mu       sync.Mutex
	data     map[string]map[string]spi.KVEntry
	watchers map[string][]chan spi.KVWatchEvent
}

func newMemKVStore() *memKVStore {
	return &memKVStore{
		data:     make(map[string]map[string]spi.KVEntry),
		watchers: make(map[string][]chan spi.KVWatchEvent),
	}
}

func (k *memKVStore) Get(_ context.Context, bucket, key string) (spi.KVEntry, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.data[bucket]
	if b == nil {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
	}
	e, ok := b[key]
	if !ok {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
	}
	e.Value = bytes.Clone(e.Value)
	return e, nil
}

func (k *memKVStore) Create(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.data[bucket] == nil {
		k.data[bucket] = make(map[string]spi.KVEntry)
	}
	if _, exists := k.data[bucket][key]; exists {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "exists")
	}
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: 1, UpdatedAt: time.Now()}
	k.data[bucket][key] = e
	k.notifyLocked(bucket, spi.KVWatchEvent{Entry: e})
	return 1, nil
}

func (k *memKVStore) Update(_ context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	cur, ok := k.data[bucket][key]
	if !ok || cur.Revision != expectedRev {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "rev mismatch")
	}
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: cur.Revision + 1, UpdatedAt: time.Now()}
	k.data[bucket][key] = e
	k.notifyLocked(bucket, spi.KVWatchEvent{Entry: e})
	return e.Revision, nil
}

func (k *memKVStore) Put(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.data[bucket] == nil {
		k.data[bucket] = make(map[string]spi.KVEntry)
	}
	nextRev := k.data[bucket][key].Revision + 1
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: nextRev, UpdatedAt: time.Now()}
	k.data[bucket][key] = e
	k.notifyLocked(bucket, spi.KVWatchEvent{Entry: e})
	return nextRev, nil
}

func (k *memKVStore) Delete(_ context.Context, bucket, key string, expectedRev uint64) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	cur, ok := k.data[bucket][key]
	if !ok || cur.Revision != expectedRev {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "rev mismatch")
	}
	delete(k.data[bucket], key)
	k.notifyLocked(bucket, spi.KVWatchEvent{Entry: cur, Deleted: true})
	return nil
}

func (k *memKVStore) Watch(ctx context.Context, bucket, _ string) (<-chan spi.KVWatchEvent, error) {
	ch := make(chan spi.KVWatchEvent, 16)
	k.mu.Lock()
	k.watchers[bucket] = append(k.watchers[bucket], ch)
	k.mu.Unlock()
	go func() {
		<-ctx.Done()
	}()
	return ch, nil
}

func (k *memKVStore) notifyLocked(bucket string, ev spi.KVWatchEvent) {
	for _, ch := range k.watchers[bucket] {
		select {
		case ch <- ev:
		default:
		}
	}
}

type memSub struct {
	ch chan spi.ControlMessage
}

func (s *memSub) Events() <-chan spi.ControlMessage       { return s.ch }
func (s *memSub) Ack(context.Context, spi.ControlMessage) error { return nil }
func (s *memSub) Close() error                            { return nil }

type memControlBus struct {
	mu   sync.Mutex
	subs []*memSub
}

func newMemControlBus() *memControlBus { return &memControlBus{} }

func (b *memControlBus) Submit(_ context.Context, _ string, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: intent.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (b *memControlBus) PublishControl(_ context.Context, subject string, env *nervv1.CanonicalEnvelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.subs {
		s.ch <- spi.ControlMessage{Subject: subject, Envelope: proto.Clone(env).(*nervv1.CanonicalEnvelope), ReceivedAt: time.Now()}
	}
	return nil
}

func (b *memControlBus) SubscribeControl(_ context.Context, _, _ string) (spi.ControlSubscription, error) {
	s := &memSub{ch: make(chan spi.ControlMessage, 8)}
	b.mu.Lock()
	b.subs = append(b.subs, s)
	b.mu.Unlock()
	return s, nil
}

type memPeerTransfer struct{}

func (m *memPeerTransfer) VerifyAdmission(_ context.Context, cred *nervv1.NodeAdmissionCred, observedStateEpoch uint64) error {
	if cred == nil || cred.GetNodeState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE ||
		cred.GetExpiresAt() == nil || cred.GetExpiresAt().AsTime().Before(time.Now()) ||
		cred.GetNodeStateEpoch() < observedStateEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "admission denied")
	}
	return nil
}

func (m *memPeerTransfer) FetchArtifact(context.Context, string, *nervv1.NodeAdmissionCred, string) ([]byte, error) {
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
}
func (m *memPeerTransfer) PushArtifact(context.Context, string, *nervv1.NodeAdmissionCred, string, []byte) error {
	return nil
}
func (m *memPeerTransfer) FetchGitBundle(context.Context, string, *nervv1.NodeAdmissionCred, *nervv1.WorkspaceBinding) ([]byte, error) {
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
}

type memTransport struct {
	log spi.AuthorityLog
	kv  spi.KVStore
	bus spi.ControlBus
	pt  spi.PeerTransfer
}

func (t *memTransport) Start(context.Context) error { return nil }
func (t *memTransport) Close(context.Context) error { return nil }
func (t *memTransport) LocalNode(context.Context) (*nervv1.Node, error) {
	return &nervv1.Node{NodeId: "node-1", OwnerId: "owner-alice"}, nil
}
func (t *memTransport) AuthorityLog() spi.AuthorityLog { return t.log }
func (t *memTransport) KVStore() spi.KVStore           { return t.kv }
func (t *memTransport) ControlBus() spi.ControlBus     { return t.bus }
func (t *memTransport) PeerTransfer() spi.PeerTransfer { return t.pt }
func (t *memTransport) SendBeacon(context.Context, *nervv1.NodeBeacon) error { return nil }
func (t *memTransport) WatchBeacons(context.Context) (<-chan *nervv1.NodeBeacon, error) {
	return make(chan *nervv1.NodeBeacon), nil
}
func (t *memTransport) DisconnectPeerSessions(_ context.Context, peer string, epoch uint64) (*nervv1.CleanupPointReceipt, error) {
	return &nervv1.CleanupPointReceipt{PeerOwnerId: peer, AuthEpoch: epoch, Confirmed: true}, nil
}

type memPolicy struct{}

func (p *memPolicy) Evaluate(snap *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.PolicyDecision {
	for _, feat := range intent.GetRequiredFeatures() {
		if feat != "chained-digest-v1" {
			return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE}
		}
	}
	if minEpoch, ok := snap.PeerAuthEpochs[intent.GetPrincipal().GetOwnerId()]; ok && intent.GetAuthEpoch() < minEpoch {
		return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE}
	}
	return spi.PolicyDecision{Allowed: true}
}

func (p *memPolicy) Decide(snap *spi.PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) spi.DecideOutcome {
	dec := p.Evaluate(snap, intent)
	if !dec.Allowed {
		return spi.DecideOutcome{Rejected: true, ErrorCode: dec.ErrorCode, Reason: dec.Reason}
	}
	return spi.DecideOutcome{Events: []*nervv1.CanonicalEnvelope{intent}}
}

func (p *memPolicy) Apply(snap *spi.PolicyStateSnapshot, _ *nervv1.CanonicalEnvelope) (*spi.PolicyStateSnapshot, error) {
	cp := *snap
	cp.PolicyRev++
	return &cp, nil
}

func (p *memPolicy) VerifyPresence(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) error {
	if card.GetExpiresAt() != nil && now.After(card.GetExpiresAt().AsTime()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "expired")
	}
	if card.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_VERIFIED && proof.GetTier() != nervv1.PresenceTier_PRESENCE_TIER_VERIFIED {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "presence tier insufficient")
	}
	return nil
}

func (p *memPolicy) LoadAndFreezePlan(_, repoBytes []byte, _ bool) (*spi.EffectiveLaunchPlan, error) {
	txt := string(repoBytes)
	for _, banned := range []string{"prompt_mode", "prompt_append", "role_overrides"} {
		if strings.Contains(txt, banned) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "forbidden key %s", banned)
		}
	}
	return &spi.EffectiveLaunchPlan{ProfileName: "local"}, nil
}

func (p *memPolicy) CheckBudget(snap *spi.PolicyStateSnapshot, _, ownerID string, cost int64) spi.PolicyDecision {
	for _, d := range snap.Delegations {
		if d.GetOwnerId() == ownerID && d.GetQuota().GetMaxUsdWindow().GetMaxAmountMicros() < cost {
			return spi.PolicyDecision{Allowed: false, ErrorCode: nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED}
		}
	}
	return spi.PolicyDecision{Allowed: true}
}

type memCollab struct {
	mu        sync.Mutex
	seq       uint64
	idem      map[string]struct {
		digest  []byte
		receipt *nervv1.Receipt
	}
	artifacts map[string][]byte
}

func newMemCollab() *memCollab {
	return &memCollab{
		idem: make(map[string]struct {
			digest  []byte
			receipt *nervv1.Receipt
		}),
		artifacts: make(map[string][]byte),
	}
}

func opKeyStr(k *nervv1.OpKey) string {
	return k.GetIssuer() + "|" + k.GetSubjectId() + "|" + k.GetTargetScope() + "|" + k.GetOpId()
}

func (c *memCollab) Submit(_ context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := opKeyStr(intent.GetOpKey())
	if prev, ok := c.idem[k]; ok {
		if !bytes.Equal(prev.digest, intent.GetIntentDigest()) {
			return &nervv1.OpResult{
				Key:       intent.GetOpKey(),
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
			}, nil
		}
		return &nervv1.OpResult{Key: intent.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: prev.receipt}, nil
	}
	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(intent.GetRawEnvelopeBytes(), &env); err != nil {
		return nil, err
	}
	c.seq++
	ref := &nervv1.EventRef{StreamKey: env.GetTargetStream(), Seq: c.seq, EventDigest: bytes.Repeat([]byte{byte(c.seq)}, 32)}
	rec := &nervv1.Receipt{OpKey: intent.GetOpKey(), EventRef: ref, IntentDigest: intent.GetIntentDigest(), EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED}
	c.idem[k] = struct {
		digest  []byte
		receipt *nervv1.Receipt
	}{digest: bytes.Clone(intent.GetIntentDigest()), receipt: rec}
	return &nervv1.OpResult{Key: intent.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: rec}, nil
}

func (c *memCollab) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.idem[opKeyStr(key)]; ok {
		return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: prev.receipt}, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_NOT_FOUND}, nil
}

func (c *memCollab) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	seq := c.seq
	c.mu.Unlock()
	return &nervv1.ReadMessagesResponse{
		AppliedThrough: []*nervv1.EventRef{{StreamKey: parsed.StreamKey, Seq: seq}},
	}, nil
}

func (c *memCollab) SearchForum(context.Context, *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	return &nervv1.SearchForumResponse{}, nil
}
func (c *memCollab) QueryTrace(context.Context, *nervv1.Principal, *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	return &nervv1.QueryTraceResponse{}, nil
}
func (c *memCollab) AppliedThrough(_ context.Context, sk *nervv1.StreamKey) (*nervv1.EventRef, error) {
	return &nervv1.EventRef{StreamKey: sk, Seq: c.seq}, nil
}
func (c *memCollab) ResolveRef(_ context.Context, _ *nervv1.Principal, uri string, _ *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	if _, err := spi.ParseRefGetURI(uri); err != nil {
		return nil, err
	}
	return &nervv1.ResolveRefResponse{Uri: uri}, nil
}
func (c *memCollab) OperateLease(_ context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error) {
	return &nervv1.LeaseRecord{RepoId: req.GetRepoId(), TargetRef: req.GetTargetRef(), GrantEpoch: 1}, &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (c *memCollab) PublishRef(_ context.Context, req *nervv1.PublishRefRequest) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: req.GetKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (c *memCollab) PutArtifact(_ context.Context, req *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error) {
	sum := sha256.Sum256(req.GetData())
	h := hex.EncodeToString(sum[:])
	uri, _ := spi.FormatArtifactURI(h)
	c.mu.Lock()
	c.artifacts[uri] = bytes.Clone(req.GetData())
	c.mu.Unlock()
	desc := &nervv1.ArtifactDescriptor{Uri: uri, Sha256: h, SizeBytes: uint64(len(req.GetData())), MediaType: req.GetMediaType()}
	return desc, &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (c *memCollab) GetArtifact(_ context.Context, _ *nervv1.Principal, uri string) (*nervv1.ArtifactDescriptor, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.artifacts[uri]
	if !ok {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "missing")
	}
	return &nervv1.ArtifactDescriptor{Uri: uri, SizeBytes: uint64(len(b))}, bytes.Clone(b), nil
}
func (c *memCollab) CheckArtifactReachable(_ context.Context, _, uri string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.artifacts[uri]
	return ok, nil
}

type memFactStream struct{ ch chan spi.DriverFact }

func (s *memFactStream) Events() <-chan spi.DriverFact { return s.ch }
func (s *memFactStream) Err() error                    { return nil }
func (s *memFactStream) Close() error                  { return nil }

type memDriver struct {
	mu      sync.Mutex
	results map[string]*nervv1.OpResult
	stream  *memFactStream
}

func newMemDriver() *memDriver {
	return &memDriver{
		results: make(map[string]*nervv1.OpResult),
		stream:  &memFactStream{ch: make(chan spi.DriverFact, 16)},
	}
}

func (d *memDriver) Probe(_ context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	return &nervv1.CapabilityEvidence{Binary: spec.Binary, Version: "0.1.0", Mode: spec.Mode, Bridge: spec.Bridge, SecurityProfile: spec.SecurityProfile}, nil
}
func (d *memDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	d.mu.Lock()
	d.results[opKeyStr(key)] = res
	d.mu.Unlock()
	return spi.Handle{DriverName: "mem", InstanceID: spec.InstanceID, RunEpoch: spec.RunEpoch, ConnEpoch: 1, ControlRev: 1, Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED}, res, nil
}
func (d *memDriver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE}, nil
}
func (d *memDriver) Bridge(_ context.Context, key *nervv1.OpKey, _ spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE}, nil
}
func (d *memDriver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.Spawn(ctx, key, spec.Spawn)
}
func (d *memDriver) Observe(context.Context, spi.SessionLocator) (spi.ObserverHandle, error) {
	return spi.ObserverHandle{DriverName: "mem", ReadOnly: true}, nil
}
func (d *memDriver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.Spawn(ctx, key, spec.Spawn)
}
func (d *memDriver) SubmitTurn(_ context.Context, h spi.Handle, key *nervv1.OpKey, _ *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	d.stream.ch <- spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, InstanceID: h.InstanceID, RunEpoch: h.RunEpoch, ConnEpoch: h.ConnEpoch, TurnID: "t1"}
	d.stream.ch <- spi.DriverFact{Offset: 2, Kind: spi.FactTurnClosed, InstanceID: h.InstanceID, RunEpoch: h.RunEpoch, ConnEpoch: h.ConnEpoch, TurnID: "t1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (d *memDriver) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE}, nil
}
func (d *memDriver) CancelTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.TurnID) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (d *memDriver) StreamEvents(context.Context, spi.Handle, spi.EventOffset) (spi.DriverFactsStream, error) {
	return d.stream, nil
}
func (d *memDriver) ListPending(context.Context, spi.Handle) ([]spi.PendingNativeRequest, error) {
	return nil, nil
}
func (d *memDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, _ spi.PermissionDecision) (*nervv1.OpResult, error) {
	if reqKey.GetConnEpoch() != 1 {
		return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH}, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (d *memDriver) Quiesce(context.Context, spi.Handle) (nervv1.QuiesceState, error) {
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}
func (d *memDriver) Close(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.CloseMode) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (d *memDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if res, ok := d.results[opKeyStr(key)]; ok {
		return res, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_NOT_FOUND}, nil
}
