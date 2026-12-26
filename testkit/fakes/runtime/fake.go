// Package runtimefake 提供 Lane D1（M4: internal/runtime）自维护的确定性测试替身，
// 完整实现 spi.AgentRunner 与 spi.Supervisor，供 M6/M7/harness 等跨模块测试零偏差使用。
package runtimefake

import (
	"context"
	"fmt"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const defaultDraftCap = 60 * time.Second

type fakeAgent struct {
	agent          *nervv1.Agent
	waitGeneration uint64
	currentTurnID  string
	lastClose      nervv1.TurnCloseReason
	inbox          []*nervv1.DeliveryFrame
	pendingReqs    []*nervv1.RequestKey
	watches        []spi.WatchScope
	mentionsOnly   bool
}

type fakeDraft struct {
	active         bool
	firstBlockedAt time.Time
	released       bool
}

// FakeAgentRunner 是 spi.AgentRunner 的内存确定性替身（严格保持双谓词与 60s draft_wait 语义）。
type FakeAgentRunner struct {
	mu           sync.Mutex
	authorityID  string
	draftHardCap time.Duration
	now          func() time.Time
	agents       map[string]*fakeAgent
	ops          map[string]*nervv1.OpResult
	drafts       map[string]*fakeDraft
	stopped      map[string]uint64
	steers       []spi.SteerPayload
	cancels      []spi.TurnID
}

var _ spi.AgentRunner = (*FakeAgentRunner)(nil)

// NewFakeAgentRunner 构造 FakeAgentRunner。
func NewFakeAgentRunner() *FakeAgentRunner {
	return &FakeAgentRunner{
		authorityID:  "fake-authority",
		draftHardCap: defaultDraftCap,
		now:          time.Now,
		agents:       make(map[string]*fakeAgent),
		ops:          make(map[string]*nervv1.OpResult),
		drafts:       make(map[string]*fakeDraft),
		stopped:      make(map[string]uint64),
	}
}

// SetClock 注入确定性测试时钟。
func (f *FakeAgentRunner) SetClock(fn func() time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = fn
}

// Lookup 核查指定 OpKey 的操作结果。
func (f *FakeAgentRunner) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	res, ok := f.ops[opKeyStr(key)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "op_key 未找到")
	}
	return proto.Clone(res).(*nervv1.OpResult), nil
}

// StartAgent 在内存中注册并启动 Agent。
func (f *FakeAgentRunner) StartAgent(_ context.Context, key *nervv1.OpKey, spec spi.AgentStartSpec) (*nervv1.Agent, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, nil, err
	}
	if spec.Agent == nil || spec.Agent.GetAgentId() == "" {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "缺少 agent_id")
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	if existing, ok := f.ops[opKeyStr(key)]; ok {
		a := f.agents[spec.Agent.GetAgentId()]
		return proto.Clone(a.agent).(*nervv1.Agent), proto.Clone(existing).(*nervv1.OpResult), nil
	}
	if ep, stopped := f.stopped[spec.Agent.GetAgentId()]; stopped {
		return nil, &nervv1.OpResult{
			Key:       key,
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
			Reason:    fmt.Sprintf("stopped at epoch %d", ep),
		}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "Agent 已处于 STOP 锁")
	}

	ag := proto.Clone(spec.Agent).(*nervv1.Agent)
	if ag.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_UNSPECIFIED {
		ag.Ownership = nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED
	}
	if ag.GetTrustTier() == nervv1.TrustTier_TRUST_TIER_UNSPECIFIED {
		ag.TrustTier = nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN
	}
	if ag.GetRunEpoch() == 0 {
		ag.RunEpoch = 1
	}
	if ag.GetInstanceId() == "" {
		ag.InstanceId = fmt.Sprintf("fake-inst-%s-%d", ag.GetAgentId(), ag.GetRunEpoch())
	}
	ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
	ag.TurnOpen = false
	if ag.GetQuiesceState() == nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED {
		ag.QuiesceState = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
	}
	f.agents[ag.GetAgentId()] = &fakeAgent{agent: ag, mentionsOnly: true}

	res := &nervv1.OpResult{
		Key:    key,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         key,
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			AuthorityId:   f.authorityID,
			IssuedAt:      timestamppb.New(f.now()),
		},
	}
	f.ops[opKeyStr(key)] = res
	return proto.Clone(ag).(*nervv1.Agent), proto.Clone(res).(*nervv1.OpResult), nil
}

// EnqueueEvent 将事件压入目标 Agent 本地收件箱。
func (f *FakeAgentRunner) EnqueueEvent(_ context.Context, agentID string, frame *nervv1.DeliveryFrame) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.agents[agentID]
	if !ok {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	a.inbox = append(a.inbox, proto.Clone(frame).(*nervv1.DeliveryFrame))
	if a.agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !a.agent.GetTurnOpen() {
		if !f.isDraftDeferredLocked(agentID) {
			a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING
		}
	}
	return nil
}

// Park 执行判空与严格单调 wait_generation 分配；Bridged 会话返回 quiet。
func (f *FakeAgentRunner) Park(_ context.Context, agentID string, req spi.ParkRequest) (spi.ParkResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.agents[agentID]
	if !ok {
		return spi.ParkResult{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	a.watches = req.Watches
	a.mentionsOnly = req.MentionsOnly
	if len(a.inbox) > 0 {
		frames := a.inbox
		a.inbox = nil
		return spi.ParkResult{
			Status:         spi.ParkStatusImmediateMessages,
			WaitGeneration: a.waitGeneration,
			Frames:         frames,
		}, nil
	}
	if a.agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		return spi.ParkResult{
			Status:         spi.ParkStatusQuiet,
			WaitGeneration: a.waitGeneration,
		}, nil
	}
	if a.agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED || a.waitGeneration == 0 {
		a.waitGeneration++
	}
	a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_ARMED
	return spi.ParkResult{
		Status:         spi.ParkStatusArmed,
		WaitGeneration: a.waitGeneration,
	}, nil
}

// HandleDriverFact 消费客观事实推进双谓词状态机。
func (f *FakeAgentRunner) HandleDriverFact(_ context.Context, agentID string, fact spi.DriverFact) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.agents[agentID]
	if !ok {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	switch fact.Kind {
	case spi.FactTurnOpened:
		a.agent.TurnOpen = true
		a.currentTurnID = string(fact.TurnID)
		a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
	case spi.FactTurnClosed:
		a.agent.TurnOpen = false
		a.currentTurnID = ""
		a.lastClose = fact.CloseReason
		switch fact.CloseReason {
		case nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED:
			if len(a.inbox) > 0 && !f.isDraftDeferredLocked(agentID) {
				a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING
			} else {
				a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
			}
		case nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED:
			a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			a.agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			a.agent.BlockedReason = "redelivery_pending"
		default:
			a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			a.agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			a.agent.BlockedReason = "turn_state_unknown"
		}
	case spi.FactNativeRequestPending:
		if fact.PendingRequest != nil && fact.PendingRequest.RequestKey != nil {
			a.pendingReqs = append(a.pendingReqs, fact.PendingRequest.RequestKey)
		}
		a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
		a.agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
		a.agent.BlockedReason = "awaiting_human"
	case spi.FactGap:
		a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
		a.agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
		a.agent.BlockedReason = "turn_state_unknown"
	case spi.FactProcExited:
		a.agent.TurnOpen = false
		a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
	case spi.FactProcessGroupStatus:
		a.agent.QuiesceState = fact.Quiesce
	}
	return nil
}

// CancelTurn 取消指定在途回合（非阻塞）。
func (f *FakeAgentRunner) CancelTurn(_ context.Context, key *nervv1.OpKey, agentID string, turnID spi.TurnID) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.agents[agentID]; !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	f.cancels = append(f.cancels, turnID)
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	f.ops[opKeyStr(key)] = res
	return res, nil
}

// Steer 记录回合中途转向请求。
func (f *FakeAgentRunner) Steer(_ context.Context, key *nervv1.OpKey, agentID string, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.agents[agentID]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	f.steers = append(f.steers, spi.SteerPayload{TurnID: spi.TurnID(a.currentTurnID), Frame: frame})
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	f.ops[opKeyStr(key)] = res
	return res, nil
}

// UpdateDraft 维护 60 秒非续期硬上限的按键草稿避让态。
func (f *FakeAgentRunner) UpdateDraft(_ context.Context, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := req.GetTargetAgentId()
	if !req.GetActive() {
		delete(f.drafts, id)
		return &nervv1.DraftState{
			TargetScopeRef: req.GetTargetScopeRef(),
			TargetAgentId:  id,
			ClientId:       req.GetClientId(),
			Active:         false,
		}, nil
	}
	d, ok := f.drafts[id]
	if !ok || d.released {
		d = &fakeDraft{active: true}
		f.drafts[id] = d
	}
	rem := uint32(f.draftHardCap.Milliseconds())
	if !d.firstBlockedAt.IsZero() {
		elapsed := f.now().Sub(d.firstBlockedAt)
		if elapsed >= f.draftHardCap {
			rem = 0
		} else {
			rem = uint32((f.draftHardCap - elapsed).Milliseconds())
		}
	}
	return &nervv1.DraftState{
		TargetScopeRef:     req.GetTargetScopeRef(),
		TargetAgentId:      id,
		ClientId:           req.GetClientId(),
		Active:             true,
		HardCapRemainingMs: rem,
	}, nil
}

// Explain 返回结构化 Agent 诊断视图。
func (f *FakeAgentRunner) Explain(_ context.Context, agentID string) (*nervv1.AgentExplanation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.agents[agentID]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在: %q", agentID)
	}
	d := f.drafts[agentID]
	draftActive := d != nil && d.active && !d.released
	return &nervv1.AgentExplanation{
		AgentId:               a.agent.GetAgentId(),
		SwarmId:               a.agent.GetSwarmId(),
		NodeId:                a.agent.GetNodeId(),
		InstanceId:            a.agent.GetInstanceId(),
		RunEpoch:              a.agent.GetRunEpoch(),
		Ownership:             a.agent.GetOwnership(),
		RuntimeState:          a.agent.GetRuntimeState(),
		TurnOpen:              a.agent.GetTurnOpen(),
		QuiesceState:          a.agent.GetQuiesceState(),
		WaitGeneration:        a.waitGeneration,
		StopEpoch:             f.stopped[agentID],
		DraftWaitActive:       draftActive,
		LastTurnCloseReason:   a.lastClose,
		BlockedKind:           a.agent.GetBlockedKind(),
		BlockedReason:         a.agent.GetBlockedReason(),
		TrustTier:             a.agent.GetTrustTier(),
		Role:                  a.agent.GetRole(),
		PendingNativeRequests: append([]*nervv1.RequestKey(nil), a.pendingReqs...),
	}, nil
}

// MarkStopped 供测试或 FakeSupervisor 联动模拟 STOP 锁。
func (f *FakeAgentRunner) MarkStopped(agentID string, stopEpoch uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped[agentID] = stopEpoch
	if a, ok := f.agents[agentID]; ok {
		a.agent.StopEpoch = stopEpoch
		a.agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
		a.agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
		a.agent.BlockedReason = "stop_locked"
		a.inbox = nil
	}
}

func (f *FakeAgentRunner) isDraftDeferredLocked(agentID string) bool {
	d, ok := f.drafts[agentID]
	if !ok || !d.active || d.released {
		return false
	}
	now := f.now()
	if d.firstBlockedAt.IsZero() {
		d.firstBlockedAt = now
		return true
	}
	if now.Sub(d.firstBlockedAt) >= f.draftHardCap {
		d.released = true
		return false
	}
	return true
}

// FakeSupervisor 是 spi.Supervisor 的内存确定性替身，支持故障注入钩子与调用审计。
type FakeSupervisor struct {
	mu              sync.Mutex
	ReconcileCalls  int
	DecidedCards    []*nervv1.CardDecidedEvent
	EmergencyStops  []*nervv1.EmergencyStopIssuedEvent
	TriggerFires    []*nervv1.TriggerFiredEvent
	stopEpoch       uint64
	Runner          *FakeAgentRunner
	OnCardDecided   func(ctx context.Context, ev *nervv1.CardDecidedEvent) error
	OnEmergencyStop func(ctx context.Context, ev *nervv1.EmergencyStopIssuedEvent) (*nervv1.EmergencyStopResponse, error)
	OnTriggerFire   func(ctx context.Context, ev *nervv1.TriggerFiredEvent) (*nervv1.OpResult, error)
}

var _ spi.Supervisor = (*FakeSupervisor)(nil)

// NewFakeSupervisor 构造 FakeSupervisor。
func NewFakeSupervisor(runner *FakeAgentRunner) *FakeSupervisor {
	return &FakeSupervisor{Runner: runner}
}

func (s *FakeSupervisor) ReconcileOnStartup(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ReconcileCalls++
	return nil
}

func (s *FakeSupervisor) HandleCardDecided(ctx context.Context, ev *nervv1.CardDecidedEvent) error {
	s.mu.Lock()
	s.DecidedCards = append(s.DecidedCards, proto.Clone(ev).(*nervv1.CardDecidedEvent))
	hook := s.OnCardDecided
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx, ev)
	}
	return nil
}

func (s *FakeSupervisor) HandleEmergencyStop(ctx context.Context, ev *nervv1.EmergencyStopIssuedEvent) (*nervv1.EmergencyStopResponse, error) {
	s.mu.Lock()
	s.EmergencyStops = append(s.EmergencyStops, proto.Clone(ev).(*nervv1.EmergencyStopIssuedEvent))
	s.stopEpoch++
	ep := s.stopEpoch
	hook := s.OnEmergencyStop
	runner := s.Runner
	s.mu.Unlock()

	if runner != nil && ev.GetTargetAgentId() != "" {
		runner.MarkStopped(ev.GetTargetAgentId(), ep)
	}
	if hook != nil {
		return hook(ctx, ev)
	}
	return &nervv1.EmergencyStopResponse{
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:    ep,
		Result: &nervv1.OpResult{
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		},
	}, nil
}

func (s *FakeSupervisor) HandleTriggerFire(ctx context.Context, ev *nervv1.TriggerFiredEvent) (*nervv1.OpResult, error) {
	s.mu.Lock()
	s.TriggerFires = append(s.TriggerFires, proto.Clone(ev).(*nervv1.TriggerFiredEvent))
	hook := s.OnTriggerFire
	s.mu.Unlock()
	if hook != nil {
		return hook(ctx, ev)
	}
	return &nervv1.OpResult{
		Key: &nervv1.OpKey{
			Issuer:      "fake-authority",
			SubjectId:   "fake-supervisor",
			TargetScope: "trigger:" + ev.GetRuleId(),
			OpId:        ev.GetDerivedOpId(),
		},
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
	}, nil
}

func opKeyStr(k *nervv1.OpKey) string {
	return fmt.Sprintf("%s|%s|%s|%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}
