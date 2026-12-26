// Package fakecollab 提供 M3（collab-engine）确定性内存 Fake，由 Lane B2 自维护，
// 与真实 internal/collab 同步跑通 testkit/compliance 守住「Fake 通过而 Real 失败 = 0」红线。
package fakecollab

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// 编译期 SPI 接口完整性断言。
var (
	_ spi.CollabEngine     = (*FakeCollab)(nil)
	_ spi.RefResolver      = (*FakeCollab)(nil)
	_ spi.WorkspaceManager = (*FakeCollab)(nil)
	_ spi.TriggerScheduler = (*FakeCollab)(nil)
)

type ledgerRec struct {
	opKey        *nervv1.OpKey
	intentDigest []byte
	result       *nervv1.OpResult
}

type FakeCollab struct {
	mu          sync.Mutex
	authorityID string
	nodeID      string
	now         func() time.Time

	tails      map[string]uint64
	tailDigest map[string][]byte
	messages   map[string][]*nervv1.BoardMessage
	rooms      map[string]*nervv1.ScopeConfig
	ledger     map[string]*ledgerRec
	artifacts  map[string]*fakeArtifact
	leases     map[string]*nervv1.LeaseRecord
	rules      map[string]*nervv1.TriggerRule
	firedKeys  map[string]bool
	stalled    map[string]bool
}

type fakeArtifact struct {
	desc *nervv1.ArtifactDescriptor
	data []byte
}

// New 创建确定性内存 FakeCollab 实例。
func New(authorityID, nodeID string) *FakeCollab {
	if authorityID == "" {
		authorityID = "auth-fake"
	}
	if nodeID == "" {
		nodeID = "node-fake"
	}
	return &FakeCollab{
		authorityID: authorityID,
		nodeID:      nodeID,
		now:         time.Now,
		tails:       make(map[string]uint64),
		tailDigest:  make(map[string][]byte),
		messages:    make(map[string][]*nervv1.BoardMessage),
		rooms:       make(map[string]*nervv1.ScopeConfig),
		ledger:      make(map[string]*ledgerRec),
		artifacts:   make(map[string]*fakeArtifact),
		leases:      make(map[string]*nervv1.LeaseRecord),
		rules:       make(map[string]*nervv1.TriggerRule),
		firedKeys:   make(map[string]bool),
		stalled:     make(map[string]bool),
	}
}

func (f *FakeCollab) Submit(_ context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	if intent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "signed_intent 不能为空")
	}
	if err := spi.ValidateOpKey(intent.GetOpKey()); err != nil {
		return fakeReject(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	if len(intent.GetRequiredFeatures()) > 0 {
		return fakeReject(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, "不支持未知必选特性"), nil
	}

	env := &nervv1.CanonicalEnvelope{}
	if err := proto.Unmarshal(intent.GetRawEnvelopeBytes(), env); err != nil {
		return fakeReject(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error()), nil
	}
	if len(env.GetRequiredFeatures()) > 0 {
		return fakeReject(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, "不支持未知必选特性"), nil
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return fakeReject(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	env.IntentDigest = digest

	f.mu.Lock()
	defer f.mu.Unlock()

	okey := fakeOpKey(intent.GetOpKey())
	if prev, ok := f.ledger[okey]; ok {
		if bytes.Equal(prev.intentDigest, digest) {
			return proto.Clone(prev.result).(*nervv1.OpResult), nil
		}
		return fakeReject(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "同 OpKey 语义摘要冲突"), nil
	}

	sk := env.GetTargetStream()
	scopeRef, err := spi.FormatScopeRef(sk)
	if err != nil {
		return fakeReject(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}

	if env.GetPayloadType() == "nerv.v1.RoomCreatedEvent" {
		rc := &nervv1.RoomCreatedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), rc); err != nil {
			return fakeReject(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, err.Error()), nil
		}
		if err := spi.ValidateScopeConfig(rc.GetConfig()); err != nil {
			return fakeReject(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
		}
		f.rooms[scopeRef] = proto.Clone(rc.GetConfig()).(*nervv1.ScopeConfig)
	}

	prevDigest, ok := f.tailDigest[scopeRef]
	if !ok {
		prevDigest, err = spi.GenesisDigest(sk)
		if err != nil {
			return nil, err
		}
	}
	nextSeq := f.tails[scopeRef] + 1
	env.Ref = &nervv1.EventRef{StreamKey: proto.Clone(sk).(*nervv1.StreamKey), Seq: nextSeq}
	evDigest, err := spi.ComputeEventDigest(prevDigest, env)
	if err != nil {
		return nil, err
	}
	env.Ref.EventDigest = evDigest
	f.tails[scopeRef] = nextSeq
	f.tailDigest[scopeRef] = evDigest

	if env.GetPayloadType() == "nerv.v1.MessagePostedEvent" {
		mp := &nervv1.MessagePostedEvent{}
		err := proto.Unmarshal(env.GetPayload(), mp)
		if err != nil {
			err = protojson.Unmarshal(env.GetPayload(), mp)
		}
		if err == nil {
			evURI, _ := spi.FormatEventRefURI(env.GetRef())
			f.messages[scopeRef] = append(f.messages[scopeRef], &nervv1.BoardMessage{
				Ref:              proto.Clone(env.GetRef()).(*nervv1.EventRef),
				ScopeRef:         scopeRef,
				EventUri:         evURI,
				Channel:          env.GetChannel(),
				From:             env.GetFrom(),
				Principal:        proto.Clone(env.GetPrincipal()).(*nervv1.Principal),
				Intent:           mp.GetIntent(),
				Title:            mp.GetTitle(),
				Body:             mp.GetBody(),
				ExplicitMentions: env.GetExplicitMentions(),
				ResolvedMentions: env.GetExplicitMentions(),
				RefUris:          env.GetRefUris(),
				Round:            mp.GetRound(),
				CreatedAt:        timestamppb.New(f.now()),
			})
		}
	}

	res := &nervv1.OpResult{
		Key:    proto.Clone(intent.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(intent.GetOpKey()).(*nervv1.OpKey),
			EventRef:      proto.Clone(env.GetRef()).(*nervv1.EventRef),
			IntentDigest:  bytes.Clone(digest),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   f.authorityID,
			IssuedAt:      timestamppb.New(f.now()),
		},
	}
	f.ledger[okey] = &ledgerRec{
		opKey:        proto.Clone(intent.GetOpKey()).(*nervv1.OpKey),
		intentDigest: bytes.Clone(digest),
		result:       proto.Clone(res).(*nervv1.OpResult),
	}
	return res, nil
}

func (f *FakeCollab) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.ledger[fakeOpKey(key)]
	if !ok {
		return fakeReject(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到操作记录"), nil
	}
	return proto.Clone(rec.result).(*nervv1.OpResult), nil
}

func (f *FakeCollab) AppliedThrough(_ context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	scopeRef, err := spi.FormatScopeRef(stream)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return &nervv1.EventRef{
		StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
		Seq:         f.tails[scopeRef],
		EventDigest: bytes.Clone(f.tailDigest[scopeRef]),
	}, nil
}

func (f *FakeCollab) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if req.GetMinEventRef() != nil && req.GetMinEventRef().GetSeq() > f.tails[req.GetScopeRef()] {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROJECTION_LAGGING, "投影落后")
	}

	seqSet := make(map[uint64]bool, len(req.GetSeqs()))
	for _, s := range req.GetSeqs() {
		seqSet[s] = true
	}

	var out []*nervv1.BoardMessage
	for _, m := range f.messages[req.GetScopeRef()] {
		if req.GetChannel() != "" && m.GetChannel() != req.GetChannel() {
			continue
		}
		if req.GetAfterRef() != nil && m.GetRef().GetSeq() <= req.GetAfterRef().GetSeq() {
			continue
		}
		if len(seqSet) > 0 && !seqSet[m.GetRef().GetSeq()] {
			continue
		}
		out = append(out, proto.Clone(m).(*nervv1.BoardMessage))
		if req.GetLimit() > 0 && uint32(len(out)) >= req.GetLimit() {
			break
		}
	}
	return &nervv1.ReadMessagesResponse{
		Messages: out,
		AppliedThrough: []*nervv1.EventRef{
			{StreamKey: parsed.StreamKey, Seq: f.tails[req.GetScopeRef()], EventDigest: bytes.Clone(f.tailDigest[req.GetScopeRef()])},
		},
	}, nil
}

func (f *FakeCollab) SearchForum(_ context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != spi.SchemeForum {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "仅支持 forum://")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var matches []*nervv1.BoardMessage
	for _, m := range f.messages[req.GetScopeRef()] {
		if strings.Contains(m.GetTitle(), req.GetQuery()) || strings.Contains(m.GetBody(), req.GetQuery()) {
			matches = append(matches, proto.Clone(m).(*nervv1.BoardMessage))
		}
	}
	return &nervv1.SearchForumResponse{
		Matches: matches,
		AppliedThrough: []*nervv1.EventRef{
			{StreamKey: parsed.StreamKey, Seq: f.tails[req.GetScopeRef()], EventDigest: bytes.Clone(f.tailDigest[req.GetScopeRef()])},
		},
	}, nil
}

func (f *FakeCollab) QueryTrace(_ context.Context, _ *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	if req == nil || req.GetTraceId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "trace_id 不能为空")
	}
	return &nervv1.QueryTraceResponse{TraceId: req.GetTraceId()}, nil
}

func (f *FakeCollab) ResolveRef(ctx context.Context, viewer *nervv1.Principal, uri string, minEventRef *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	parsed, err := spi.ParseRefGetURI(uri)
	if err != nil {
		return nil, err
	}
	if parsed.IsArtifact() {
		desc, data, err := f.GetArtifact(ctx, viewer, uri)
		if err != nil {
			return nil, err
		}
		return &nervv1.ResolveRefResponse{
			Uri:            uri,
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
			Artifact:       desc,
			ArtifactBytes:  data,
		}, nil
	}
	scopeRef, _ := spi.FormatScopeRef(parsed.StreamKey)
	resp, err := f.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:    scopeRef,
		Seqs:        []uint64{parsed.Seq},
		MinEventRef: minEventRef,
	})
	if err != nil {
		return nil, err
	}
	if len(resp.GetMessages()) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到事件: %s", uri)
	}
	return &nervv1.ResolveRefResponse{
		Uri:            uri,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		Message:        resp.GetMessages()[0],
		AppliedThrough: resp.GetAppliedThrough(),
	}, nil
}

func (f *FakeCollab) PutArtifact(_ context.Context, req *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, fakeReject(req.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	sum := sha256.Sum256(req.GetData())
	hexSum := hex.EncodeToString(sum[:])
	uri, _ := spi.FormatArtifactURI(hexSum)

	f.mu.Lock()
	defer f.mu.Unlock()
	desc := &nervv1.ArtifactDescriptor{
		Uri:             uri,
		Sha256:          hexSum,
		SizeBytes:       uint64(len(req.GetData())),
		MediaType:       req.GetMediaType(),
		ProviderNodeIds: []string{f.nodeID},
		CreatedAt:       timestamppb.New(f.now()),
	}
	f.artifacts[hexSum] = &fakeArtifact{desc: desc, data: bytes.Clone(req.GetData())}
	return proto.Clone(desc).(*nervv1.ArtifactDescriptor), &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			AuthorityId:   f.authorityID,
		},
	}, nil
}

func (f *FakeCollab) GetArtifact(_ context.Context, _ *nervv1.Principal, uri string) (*nervv1.ArtifactDescriptor, []byte, error) {
	parsed, err := spi.ParseArtifactURI(uri)
	if err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.artifacts[parsed.SHA256]
	if !ok {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "制品不可达: %s", uri)
	}
	return proto.Clone(a.desc).(*nervv1.ArtifactDescriptor), bytes.Clone(a.data), nil
}

func (f *FakeCollab) CheckArtifactReachable(_ context.Context, _ string, uri string) (bool, error) {
	parsed, err := spi.ParseArtifactURI(uri)
	if err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.artifacts[parsed.SHA256]
	return ok, nil
}

func (f *FakeCollab) OperateLease(_ context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, fakeReject(req.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lk := req.GetRepoId() + "\x00" + req.GetTargetRef()
	cur := f.leases[lk]
	var epoch uint64 = 1
	if cur != nil {
		epoch = cur.GetGrantEpoch() + 1
	}
	rec := &nervv1.LeaseRecord{
		RepoId:     req.GetRepoId(),
		TargetRef:  req.GetTargetRef(),
		Holder:     &nervv1.Principal{Issuer: req.GetOpKey().GetIssuer(), SubjectId: req.GetOpKey().GetSubjectId()},
		GrantEpoch: epoch,
		ExpiresAt:  timestamppb.New(f.now().Add(5 * time.Minute)),
	}
	f.leases[lk] = rec
	return proto.Clone(rec).(*nervv1.LeaseRecord), &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
	}, nil
}

func (f *FakeCollab) PublishRef(_ context.Context, req *nervv1.PublishRefRequest) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(req.GetKey()); err != nil {
		return fakeReject(req.GetKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	cur := f.leases[req.GetRepoId()+"\x00"+req.GetTargetRef()]
	if cur == nil || cur.GetGrantEpoch() != req.GetGrantEpoch() {
		return fakeReject(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE, "租约代次失配"), nil
	}
	if req.GetVerificationRef() == nil || req.GetVerificationRef().GetSeq() == 0 {
		return fakeReject(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少验证回执"), nil
	}
	return &nervv1.OpResult{
		Key:    proto.Clone(req.GetKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
	}, nil
}

func (f *FakeCollab) UpsertRule(_ context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.OpResult, error) {
	if req == nil || req.GetRule() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "rule 不能为空")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	r := proto.Clone(req.GetRule()).(*nervv1.TriggerRule)
	if r.GetRuleRev() == 0 {
		r.RuleRev = 1
	}
	f.rules[r.GetRuleId()] = r
	return &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
	}, nil
}

func (f *FakeCollab) EvaluateOnEvent(ctx context.Context, decidedEvent *nervv1.CanonicalEnvelope) ([]*nervv1.TriggerFiredEvent, error) {
	if decidedEvent == nil || decidedEvent.GetRef() == nil {
		return nil, nil
	}
	srcURI, _ := spi.FormatEventRefURI(decidedEvent.GetRef())
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*nervv1.TriggerFiredEvent
	for _, r := range f.rules {
		if !r.GetEnabled() {
			continue
		}
		if r.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT {
			var art string
			for _, u := range decidedEvent.GetRefUris() {
				if strings.HasPrefix(u, "artifact://") {
					art = u
					break
				}
			}
			if art == "" {
				continue
			}
			parsed, err := spi.ParseArtifactURI(art)
			if err != nil {
				continue
			}
			if _, ok := f.artifacts[parsed.SHA256]; !ok {
				continue
			}
		} else if r.GetKind() != nervv1.TriggerKind_TRIGGER_KIND_ON_EVENT {
			continue
		}
		fk := fmt.Sprintf("%s|%d|%s", r.GetRuleId(), r.GetRuleRev(), srcURI)
		if f.firedKeys[fk] {
			continue
		}
		f.firedKeys[fk] = true
		out = append(out, &nervv1.TriggerFiredEvent{
			HomeAuthorityId: f.authorityID,
			RuleId:          r.GetRuleId(),
			RuleRev:         r.GetRuleRev(),
			SourceRef:       proto.Clone(decidedEvent.GetRef()).(*nervv1.EventRef),
			DerivedOpId:     "fake-fire-" + fk,
			TargetRole:      r.GetTargetRole(),
		})
	}
	_ = ctx
	return out, nil
}

func (f *FakeCollab) EvaluateOnStall(_ context.Context, swarmID string, now time.Time) (*nervv1.TriggerFiredEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.stalled[swarmID] {
		return nil, nil
	}
	for _, r := range f.rules {
		if r.GetEnabled() && r.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_STALL {
			return &nervv1.TriggerFiredEvent{
				HomeAuthorityId: f.authorityID,
				RuleId:          r.GetRuleId(),
				RuleRev:         r.GetRuleRev(),
				ScheduledSlot:   now.UTC().Format(time.RFC3339),
				DerivedOpId:     "fake-stall-" + swarmID,
			}, nil
		}
	}
	return nil, nil
}

func fakeOpKey(k *nervv1.OpKey) string {
	return k.GetIssuer() + "\x00" + k.GetSubjectId() + "\x00" + k.GetTargetScope() + "\x00" + k.GetOpId()
}

func fakeReject(k *nervv1.OpKey, code nervv1.ErrorCode, reason string) *nervv1.OpResult {
	var ck *nervv1.OpKey
	if k != nil {
		ck = proto.Clone(k).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:       ck,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorCode: code,
		Reason:    reason,
	}
}
