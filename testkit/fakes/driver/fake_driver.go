// Package driver 提供与真实 M5 驱动语义严格对齐的内存 FakeDriver，
// 用于快速单元测试及与 Real 驱动同步通过 testkit/compliance 零偏差校验。
package driver

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.HarnessDriver = (*FakeDriver)(nil)

// Config 控制 FakeDriver 的能力声明与确定性行为，用于覆盖支持/不支持/权限挂起/Gap/外输等测试场景。
type Config struct {
	DriverName        string
	Binary            string
	Version           string
	Mode              string
	SupportsSteer     bool
	SupportsAdopt     bool
	AdoptExclusivity  spi.AdoptExclusivity
	SupportsBridge    bool
	SupportsPerm      bool
	AutoCompleteTurns bool
	TurnDelay         time.Duration
	DefaultQuiesce    nervv1.QuiesceState
	OwnerID           string
	NodeID            string
}

type fakeSession struct {
	handle       spi.Handle
	quiesce      nervv1.QuiesceState
	closed       bool
	turnSeq      atomic.Uint64
	reqGen       atomic.Uint64
	activeTurnID spi.TurnID
	turnOpen     bool

	mu            sync.Mutex
	pendingPerms  map[string]spi.PendingNativeRequest
	permDecisions []RecordedPermissionReply
	facts         []spi.DriverFact
	subs          map[*fakeFactStream]struct{}
	turnCancelCh  map[spi.TurnID]chan struct{}
}

// RecordedPermissionReply 记录 FakeDriver 收到的原生权限/自由文本提问应答，供测试断言 AnswerText 透传。
type RecordedPermissionReply struct {
	InstanceID      string
	NativeRequestID string
	Decision        spi.PermissionDecision
}

type fakeFactStream struct {
	sess   *fakeSession
	ch     chan spi.DriverFact
	closed atomic.Bool
}

func (f *fakeFactStream) Events() <-chan spi.DriverFact { return f.ch }
func (f *fakeFactStream) Err() error                    { return nil }
func (f *fakeFactStream) Close() error {
	if f.closed.CompareAndSwap(false, true) {
		f.sess.mu.Lock()
		delete(f.sess.subs, f)
		f.sess.mu.Unlock()
		close(f.ch)
	}
	return nil
}

type fakeOpRecord struct {
	opName string
	result *nervv1.OpResult
}

// FakeDriver 实现精确 16 方法 spi.HarnessDriver 内存替身。
type FakeDriver struct {
	cfg      Config
	mu       sync.RWMutex
	sessions map[string]*fakeSession
	ops      map[string]fakeOpRecord
}

// NewFakeDriver 创建确定性内存 FakeDriver。
func NewFakeDriver(cfg Config) *FakeDriver {
	if cfg.DriverName == "" {
		cfg.DriverName = "fake"
	}
	if cfg.Binary == "" {
		cfg.Binary = "fake-harness"
	}
	if cfg.Version == "" {
		cfg.Version = "1.0.0-fake"
	}
	if cfg.Mode == "" {
		cfg.Mode = "stdio"
	}
	if cfg.DefaultQuiesce == nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED {
		cfg.DefaultQuiesce = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
	}
	if cfg.OwnerID == "" {
		cfg.OwnerID = "owner-fake"
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "node-fake"
	}
	return &FakeDriver{
		cfg:      cfg,
		sessions: make(map[string]*fakeSession),
		ops:      make(map[string]fakeOpRecord),
	}
}

func opKeyStr(k *nervv1.OpKey) string {
	return fmt.Sprintf("%s|%s|%s|%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

func (d *FakeDriver) checkOrRecord(key *nervv1.OpKey, opName string) (*nervv1.OpResult, bool, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, false, err
	}
	id := opKeyStr(key)
	d.mu.RLock()
	rec, ok := d.ops[id]
	d.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	if rec.opName != opName {
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
			Reason:    "OpKey 语义冲突",
		}, true, nil
	}
	return proto.Clone(rec.result).(*nervv1.OpResult), true, nil
}

func (d *FakeDriver) saveOp(key *nervv1.OpKey, opName string, res *nervv1.OpResult) {
	d.mu.Lock()
	d.ops[opKeyStr(key)] = fakeOpRecord{
		opName: opName,
		result: proto.Clone(res).(*nervv1.OpResult),
	}
	d.mu.Unlock()
}

func accepted(key *nervv1.OpKey, level nervv1.EvidenceLevel, ev *nervv1.EffectEvidence) *nervv1.OpResult {
	kc := proto.Clone(key).(*nervv1.OpKey)
	return &nervv1.OpResult{
		Key:    kc,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:          kc,
			EvidenceLevel:  level,
			IssuedAt:       timestamppb.Now(),
			EffectEvidence: ev,
		},
	}
}

func rejected(key *nervv1.OpKey, code nervv1.ErrorCode, reason string) *nervv1.OpResult {
	kc := proto.Clone(key).(*nervv1.OpKey)
	return &nervv1.OpResult{
		Key:       kc,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorCode: code,
		Reason:    reason,
	}
}

// 1. Probe
func (d *FakeDriver) Probe(_ context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	bin := spec.Binary
	if bin == "" {
		bin = d.cfg.Binary
	}
	mode := spec.Mode
	if mode == "" {
		mode = d.cfg.Mode
	}
	bridge := spec.Bridge
	if bridge == "" {
		bridge = "none"
	}
	sec := spec.SecurityProfile
	if sec == "" {
		sec = "open"
	}
	steerSt := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED
	if d.cfg.SupportsSteer {
		steerSt = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}
	adoptSt := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED
	if d.cfg.SupportsAdopt {
		adoptSt = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}
	permSt := nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED
	if d.cfg.SupportsPerm {
		permSt = nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
	}
	return &nervv1.CapabilityEvidence{
		Binary:          bin,
		Version:         d.cfg.Version,
		Mode:            mode,
		Bridge:          bridge,
		SecurityProfile: sec,
		ProbedAt:        timestamppb.Now(),
		Entries: []*nervv1.CapabilityEntry{
			{Capability: "Spawn", Status: nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED},
			{Capability: "SubmitTurn", Status: nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED},
			{Capability: "CancelTurn", Status: nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED},
			{Capability: "Steer", Status: steerSt},
			{Capability: "Adopt", Status: adoptSt},
			{Capability: "PermissionCallback", Status: permSt},
		},
	}, nil
}

// 2. Spawn
func (d *FakeDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	opTag := "spawn:" + spec.InstanceID
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		d.mu.RLock()
		s := d.sessions[spec.InstanceID]
		d.mu.RUnlock()
		if s != nil {
			return s.handle, prev, nil
		}
		return spi.Handle{}, prev, nil
	}

	if spec.InstanceID == "" {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "InstanceID 不能为空")
		d.saveOp(key, opTag, res)
		return spi.Handle{}, res, nil
	}
	if spec.RunEpoch == 0 {
		spec.RunEpoch = 1
	}

	h := spi.Handle{
		DriverName: d.cfg.DriverName,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}
	sess := &fakeSession{
		handle:       h,
		quiesce:      d.cfg.DefaultQuiesce,
		pendingPerms: make(map[string]spi.PendingNativeRequest),
		subs:         make(map[*fakeFactStream]struct{}),
		turnCancelCh: make(map[spi.TurnID]chan struct{}),
	}
	d.mu.Lock()
	d.sessions[spec.InstanceID] = sess
	d.mu.Unlock()

	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     spec.InstanceID,
	})
	d.saveOp(key, opTag, res)
	return h, res, nil
}

// 3. Adopt
func (d *FakeDriver) Adopt(_ context.Context, key *nervv1.OpKey, ep spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	opTag := "adopt:" + ep.Address + ":" + ep.SessionID
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return spi.AdoptResult{}, nil, err
	} else if found {
		return spi.AdoptResult{Exclusivity: d.cfg.AdoptExclusivity}, prev, nil
	}
	if !d.cfg.SupportsAdopt {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "FakeDriver 未启用 Adopt")
		d.saveOp(key, opTag, res)
		return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported}, res, nil
	}
	excl := d.cfg.AdoptExclusivity
	if excl == "" {
		excl = spi.AdoptExclusive
	}
	id := ep.SessionID
	if id == "" {
		id = "adopted-1"
	}
	h := spi.Handle{
		DriverName: d.cfg.DriverName,
		InstanceID: id,
		RunEpoch:   1,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED,
	}
	d.mu.Lock()
	d.sessions[id] = &fakeSession{
		handle:       h,
		quiesce:      d.cfg.DefaultQuiesce,
		pendingPerms: make(map[string]spi.PendingNativeRequest),
		subs:         make(map[*fakeFactStream]struct{}),
		turnCancelCh: make(map[spi.TurnID]chan struct{}),
	}
	d.mu.Unlock()

	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     id,
	})
	d.saveOp(key, opTag, res)
	return spi.AdoptResult{Handle: h, Exclusivity: excl}, res, nil
}

// 4. Bridge
func (d *FakeDriver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	opTag := "bridge:" + hs.InstanceID
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return spi.Handle{}, nil, err
	} else if found {
		return spi.Handle{}, prev, nil
	}
	if !d.cfg.SupportsBridge {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "FakeDriver 未启用 Bridge")
		d.saveOp(key, opTag, res)
		return spi.Handle{}, res, nil
	}
	h := spi.Handle{
		DriverName: d.cfg.DriverName,
		InstanceID: hs.InstanceID,
		RunEpoch:   maxUint64(hs.RunEpoch, 1),
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
	}
	d.mu.Lock()
	d.sessions[hs.InstanceID] = &fakeSession{
		handle:       h,
		quiesce:      nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE,
		pendingPerms: make(map[string]spi.PendingNativeRequest),
		subs:         make(map[*fakeFactStream]struct{}),
		turnCancelCh: make(map[spi.TurnID]chan struct{}),
	}
	d.mu.Unlock()
	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     hs.HostSessionID,
	})
	d.saveOp(key, opTag, res)
	return h, res, nil
}

// 5. ForkFromHandoff
func (d *FakeDriver) ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return d.Spawn(ctx, key, spec.Spawn)
}

// 6. Observe
func (d *FakeDriver) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	if loc.SessionID == "" {
		return spi.ObserverHandle{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SessionID 不能为空")
	}
	return spi.ObserverHandle{
		DriverName: d.cfg.DriverName,
		SessionID:  loc.SessionID,
		ReadOnly:   true,
	}, nil
}

// 7. Resume
func (d *FakeDriver) Resume(ctx context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	if spec.NativeSessionID == "" {
		return spi.Handle{}, rejected(key, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NativeSessionID 不能为空"), nil
	}
	return d.Spawn(ctx, key, spec.Spawn)
}

// 8. SubmitTurn
func (d *FakeDriver) SubmitTurn(_ context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	opTag := fmt.Sprintf("submit:%s:%s:%s", h.InstanceID, frame.GetDeliveryId(), string(frame.GetPayload()))
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return nil, err
	} else if found {
		return prev, nil
	}
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.saveOp(key, opTag, res)
		return res, nil
	}
	if h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Bridged 会话不支持下行 SubmitTurn")
		d.saveOp(key, opTag, res)
		return res, nil
	}

	turnID := spi.TurnID(fmt.Sprintf("fake-turn-%d", sess.turnSeq.Add(1)))
	cancelCh := make(chan struct{})
	sess.mu.Lock()
	sess.activeTurnID = turnID
	sess.turnOpen = true
	sess.turnCancelCh[turnID] = cancelCh
	sess.mu.Unlock()

	sess.emit(spi.DriverFact{
		Kind:       spi.FactTurnOpened,
		InstanceID: h.InstanceID,
		RunEpoch:   h.RunEpoch,
		ConnEpoch:  h.ConnEpoch,
		TurnID:     turnID,
		ObservedAt: time.Now(),
	})

	if d.cfg.AutoCompleteTurns {
		delay := d.cfg.TurnDelay
		go func() {
			reason := nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-cancelCh:
					reason = nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
				}
			}
			sess.mu.Lock()
			if !sess.turnOpen || sess.activeTurnID != turnID {
				sess.mu.Unlock()
				return
			}
			sess.turnOpen = false
			delete(sess.turnCancelCh, turnID)
			sess.mu.Unlock()
			sess.emit(spi.DriverFact{
				Kind:        spi.FactTurnClosed,
				InstanceID:  h.InstanceID,
				RunEpoch:    h.RunEpoch,
				ConnEpoch:   h.ConnEpoch,
				TurnID:      turnID,
				CloseReason: reason,
				ObservedAt:  time.Now(),
			})
		}()
	}

	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		DeliveryId:    frame.GetDeliveryId(),
		DeliveryStage: "driver_accepted",
		EffectRef:     string(turnID),
	})
	d.saveOp(key, opTag, res)
	return res, nil
}

// 9. Steer
func (d *FakeDriver) Steer(_ context.Context, h spi.Handle, key *nervv1.OpKey, payload spi.SteerPayload) (*nervv1.OpResult, error) {
	opTag := fmt.Sprintf("steer:%s:%s", h.InstanceID, payload.TurnID)
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return nil, err
	} else if found {
		return prev, nil
	}
	if !d.cfg.SupportsSteer {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "FakeDriver 不支持原生 Steer")
		d.saveOp(key, opTag, res)
		return res, nil
	}
	if _, err := d.getSession(h.InstanceID); err != nil {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.saveOp(key, opTag, res)
		return res, nil
	}
	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		EffectRef:     string(payload.TurnID),
	})
	d.saveOp(key, opTag, res)
	return res, nil
}

// 10. CancelTurn
func (d *FakeDriver) CancelTurn(_ context.Context, h spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	opTag := fmt.Sprintf("cancel:%s:%s", h.InstanceID, turnID)
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return nil, err
	} else if found {
		return prev, nil
	}
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.saveOp(key, opTag, res)
		return res, nil
	}

	var emitClosed bool
	var closedID spi.TurnID
	sess.mu.Lock()
	if sess.turnOpen && (turnID == "" || sess.activeTurnID == turnID) {
		closedID = sess.activeTurnID
		if ch, ok := sess.turnCancelCh[closedID]; ok {
			close(ch)
			delete(sess.turnCancelCh, closedID)
		}
		sess.turnOpen = false
		emitClosed = true
	}
	sess.mu.Unlock()
	if emitClosed {
		sess.emit(spi.DriverFact{
			Kind:        spi.FactTurnClosed,
			InstanceID:  h.InstanceID,
			RunEpoch:    h.RunEpoch,
			ConnEpoch:   h.ConnEpoch,
			TurnID:      closedID,
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED,
			ObservedAt:  time.Now(),
		})
	}

	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     string(turnID),
	})
	d.saveOp(key, opTag, res)
	return res, nil
}

// 11. StreamEvents
func (d *FakeDriver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nil, err
	}
	fs := &fakeFactStream{
		sess: sess,
		ch:   make(chan spi.DriverFact, 256),
	}
	sess.mu.Lock()
	for _, f := range sess.facts {
		if f.Offset > after {
			fs.ch <- f
		}
	}
	sess.subs[fs] = struct{}{}
	sess.mu.Unlock()
	return fs, nil
}

// 12. ListPending
func (d *FakeDriver) ListPending(_ context.Context, h spi.Handle) ([]spi.PendingNativeRequest, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nil, err
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	out := make([]spi.PendingNativeRequest, 0, len(sess.pendingPerms))
	for _, req := range sess.pendingPerms {
		out = append(out, req)
	}
	return out, nil
}

// 13. ForwardPermissionReply
func (d *FakeDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	opTag := fmt.Sprintf("perm:%s:%s:%d:%s:%s", reqKey.GetInstanceId(), reqKey.GetNativeRequestId(), reqKey.GetCardRev(), decision.OptionID, decision.AnswerText)
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return nil, err
	} else if found {
		return prev, nil
	}
	if err := spi.ValidateRequestKey(reqKey); err != nil {
		res := rejected(key, spi.ErrorCodeOf(err), err.Error())
		d.saveOp(key, opTag, res)
		return res, nil
	}
	sess, err := d.getSession(reqKey.GetInstanceId())
	if err != nil {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, err.Error())
		d.saveOp(key, opTag, res)
		return res, nil
	}

	sess.mu.Lock()
	pending, ok := sess.pendingPerms[reqKey.GetNativeRequestId()]
	if !ok {
		sess.mu.Unlock()
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到挂起的原生权限请求")
		d.saveOp(key, opTag, res)
		return res, nil
	}
	if pending.RequestKey.GetConnEpoch() != reqKey.GetConnEpoch() ||
		pending.RequestKey.GetRunEpoch() != reqKey.GetRunEpoch() ||
		pending.RequestKey.GetCardRev() != reqKey.GetCardRev() {
		sess.mu.Unlock()
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "RequestKey 代次不匹配")
		d.saveOp(key, opTag, res)
		return res, nil
	}
	delete(sess.pendingPerms, reqKey.GetNativeRequestId())
	sess.permDecisions = append(sess.permDecisions, RecordedPermissionReply{
		InstanceID:      reqKey.GetInstanceId(),
		NativeRequestID: reqKey.GetNativeRequestId(),
		Decision:        decision,
	})
	sess.mu.Unlock()

	effectRef := "APPLIED:" + decision.OptionID
	if decision.AnswerText != "" {
		effectRef = "APPLIED_ANSWER:" + decision.AnswerText
	}
	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     effectRef,
	})
	d.saveOp(key, opTag, res)
	return res, nil
}

// RecordedPermissionReplies 返回指定实例收到的全部权限/提问自由文本应答记录。
func (d *FakeDriver) RecordedPermissionReplies(instanceID string) []RecordedPermissionReply {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return nil
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	out := make([]RecordedPermissionReply, len(sess.permDecisions))
	copy(out, sess.permDecisions)
	return out
}

// EmitSurfaceChunk 向指定实例的事实流发射有界 L2 FactSurfaceChunk（token_delta | tool_diff | pty_viewport）。
func (d *FakeDriver) EmitSurfaceChunk(instanceID string, turnID spi.TurnID, kind string, payload []byte) error {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return err
	}
	if len(payload) > 64*1024 {
		payload = payload[:64*1024]
	}
	cp := append([]byte(nil), payload...)
	sess.emit(spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       sess.handle.InstanceID,
		RunEpoch:         sess.handle.RunEpoch,
		ConnEpoch:        sess.handle.ConnEpoch,
		TurnID:           turnID,
		SurfaceChunkKind: kind,
		SurfacePayload:   cp,
		ObservedAt:       time.Now(),
	})
	return nil
}

// 14. Quiesce
func (d *FakeDriver) Quiesce(_ context.Context, h spi.Handle) (nervv1.QuiesceState, error) {
	sess, err := d.getSession(h.InstanceID)
	if err != nil {
		return nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE, err
	}
	sess.mu.Lock()
	q := sess.quiesce
	sess.mu.Unlock()
	return q, nil
}

// 15. Close
func (d *FakeDriver) Close(_ context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	opTag := fmt.Sprintf("close:%s:%s", h.InstanceID, mode)
	if prev, found, err := d.checkOrRecord(key, opTag); err != nil {
		return nil, err
	} else if found {
		return prev, nil
	}
	if (h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED || h.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED) &&
		mode == spi.CloseTerminateOwned {
		res := rejected(key, nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "Adopted/Bridged 客座会话仅允许 Detach")
		d.saveOp(key, opTag, res)
		return res, nil
	}
	d.mu.Lock()
	if sess, ok := d.sessions[h.InstanceID]; ok {
		sess.mu.Lock()
		sess.closed = true
		sess.mu.Unlock()
		if mode == spi.CloseTerminateOwned {
			delete(d.sessions, h.InstanceID)
		}
	}
	d.mu.Unlock()

	res := accepted(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		CloseReport: &nervv1.CloseReport{
			OwnershipMode: h.Ownership.String(),
			CloseMode:     string(mode),
			OutcomeNote:   "fake closed",
		},
	})
	d.saveOp(key, opTag, res)
	return res, nil
}

// 16. Lookup
func (d *FakeDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	d.mu.RLock()
	rec, ok := d.ops[opKeyStr(key)]
	d.mu.RUnlock()
	if !ok {
		return rejected(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到 OpKey 记录"), nil
	}
	return proto.Clone(rec.result).(*nervv1.OpResult), nil
}

// --- 测试辅助注入接口 ---

// InjectPendingPermission 向指定会话注入待答原生权限请求并发射 FactNativeRequestPending。
func (d *FakeDriver) InjectPendingPermission(instanceID string, req spi.PendingNativeRequest) error {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return err
	}
	sess.mu.Lock()
	sess.pendingPerms[req.RequestKey.GetNativeRequestId()] = req
	sess.mu.Unlock()
	sess.emit(spi.DriverFact{
		Kind:           spi.FactNativeRequestPending,
		InstanceID:     sess.handle.InstanceID,
		RunEpoch:       sess.handle.RunEpoch,
		ConnEpoch:      sess.handle.ConnEpoch,
		PendingRequest: &req,
		ObservedAt:     time.Now(),
	})
	return nil
}

// InjectGap 向指定会话发射 FactGap 事实，用于验证 M4 进入 BLOCKED(turn_state_unknown)。
func (d *FakeDriver) InjectGap(instanceID string, gap *holderv1.GapNotice) error {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return err
	}
	sess.emit(spi.DriverFact{
		Kind:       spi.FactGap,
		InstanceID: sess.handle.InstanceID,
		RunEpoch:   sess.handle.RunEpoch,
		ConnEpoch:  sess.handle.ConnEpoch,
		Gap:        gap,
		ObservedAt: time.Now(),
	})
	return nil
}

// InjectForeignInput 向指定会话发射 FactForeignInputDetected 事实。
func (d *FakeDriver) InjectForeignInput(instanceID string) error {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return err
	}
	sess.emit(spi.DriverFact{
		Kind:       spi.FactForeignInputDetected,
		InstanceID: sess.handle.InstanceID,
		RunEpoch:   sess.handle.RunEpoch,
		ConnEpoch:  sess.handle.ConnEpoch,
		ObservedAt: time.Now(),
	})
	return nil
}

// SetQuiesceState 动态调整指定会话的 Quiesce 状态。
func (d *FakeDriver) SetQuiesceState(instanceID string, state nervv1.QuiesceState) error {
	sess, err := d.getSession(instanceID)
	if err != nil {
		return err
	}
	sess.mu.Lock()
	sess.quiesce = state
	sess.mu.Unlock()
	return nil
}

func (d *FakeDriver) getSession(instanceID string) (*fakeSession, error) {
	d.mu.RLock()
	sess := d.sessions[instanceID]
	d.mu.RUnlock()
	if sess == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Fake 会话 %q 不存在", instanceID)
	}
	return sess, nil
}

func (s *fakeSession) emit(fact spi.DriverFact) {
	s.mu.Lock()
	fact.Offset = spi.EventOffset(len(s.facts) + 1)
	s.facts = append(s.facts, fact)
	for sub := range s.subs {
		if !sub.closed.Load() {
			select {
			case sub.ch <- fact:
			default:
			}
		}
	}
	s.mu.Unlock()
}

func maxUint64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
