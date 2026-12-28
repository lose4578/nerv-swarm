package supervisor

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type supMockDriver struct {
	mu                   sync.Mutex
	name                 string
	permCalls            int
	permStatus           nervv1.OutcomeStatus
	permEvidenceLevel    nervv1.EvidenceLevel
	permDelay            time.Duration
	permEntered          chan struct{}
	closeDelay           time.Duration
	cancelCalls          int
	closeModes           []spi.CloseMode
	closeHandles         []spi.Handle
	closeOpKeys          []*nervv1.OpKey
	closeStatus          nervv1.OutcomeStatus
	closeEvidenceLevel   nervv1.EvidenceLevel
	closeOmitReport      bool
	submitCalls          int
	lookupByOpID         map[string]*nervv1.OpResult
	lastPermReqKey       *nervv1.RequestKey
	lastPermDecision     spi.PermissionDecision
	remainingPIDsOnClose []int32
}

func newSupMockDriver(name string) *supMockDriver {
	return &supMockDriver{
		name:               name,
		permStatus:         nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		permEvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		closeStatus:        nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		closeEvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		lookupByOpID:       make(map[string]*nervv1.OpResult),
	}
}

func (m *supMockDriver) Probe(context.Context, spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	return &nervv1.CapabilityEvidence{Binary: m.name}, nil
}

func (m *supMockDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{
		DriverName: m.name,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return spi.AdoptResult{}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{
		DriverName: m.name,
		InstanceID: hs.InstanceID,
		RunEpoch:   hs.RunEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
	}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) ForkFromHandoff(_ context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{DriverName: m.name, InstanceID: spec.Spawn.InstanceID, RunEpoch: spec.Spawn.RunEpoch, ConnEpoch: 1, ControlRev: 1},
		&nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) Observe(context.Context, spi.SessionLocator) (spi.ObserverHandle, error) {
	return spi.ObserverHandle{ReadOnly: true}, nil
}

func (m *supMockDriver) Resume(_ context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{DriverName: m.name, InstanceID: spec.Spawn.InstanceID, RunEpoch: spec.Spawn.RunEpoch, ConnEpoch: 1, ControlRev: 1},
		&nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) Close(_ context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	m.mu.Lock()
	delay := m.closeDelay
	m.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeModes = append(m.closeModes, mode)
	m.closeHandles = append(m.closeHandles, h)
	m.closeOpKeys = append(m.closeOpKeys, proto.Clone(key).(*nervv1.OpKey))
	st := m.closeStatus
	if st == nervv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED {
		st = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	}
	if st != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return &nervv1.OpResult{
			Key:       key,
			Status:    st,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "holder control_rev preempted",
		}, nil
	}
	evLevel := m.closeEvidenceLevel
	if len(m.remainingPIDsOnClose) > 0 && evLevel == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		evLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
	}
	var closeReport *nervv1.CloseReport
	if !m.closeOmitReport {
		closeReport = &nervv1.CloseReport{
			CloseMode:          string(mode),
			RemainingChildPids: append([]int32(nil), m.remainingPIDsOnClose...),
		}
	}
	return &nervv1.OpResult{
		Key:    key,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         key,
			EvidenceLevel: evLevel,
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: evLevel,
				CloseReport:   closeReport,
			},
		},
	}, nil
}

func (m *supMockDriver) SubmitTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.submitCalls++
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	m.lookupByOpID[key.GetOpId()] = res
	return res, nil
}

func (m *supMockDriver) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE}, nil
}

func (m *supMockDriver) CancelTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.TurnID) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancelCalls++
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *supMockDriver) ListPending(context.Context, spi.Handle) ([]spi.PendingNativeRequest, error) {
	return nil, nil
}

func (m *supMockDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	m.mu.Lock()
	delay := m.permDelay
	entered := m.permEntered
	status := m.permStatus
	evLevel := m.permEvidenceLevel
	m.permCalls++
	m.lastPermReqKey = reqKey
	m.lastPermDecision = decision
	m.mu.Unlock()

	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	res := &nervv1.OpResult{
		Key:    key,
		Status: status,
		Receipt: &nervv1.Receipt{
			OpKey:         key,
			EvidenceLevel: evLevel,
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: evLevel,
			},
		},
	}
	m.mu.Lock()
	m.lookupByOpID[key.GetOpId()] = res
	m.mu.Unlock()
	return res, nil
}

func (m *supMockDriver) StreamEvents(context.Context, spi.Handle, spi.EventOffset) (spi.DriverFactsStream, error) {
	return nil, nil
}

func (m *supMockDriver) Quiesce(context.Context, spi.Handle) (nervv1.QuiesceState, error) {
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

func (m *supMockDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if res, ok := m.lookupByOpID[key.GetOpId()]; ok {
		return res, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN, ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN}, nil
}

type supRegistry struct {
	drivers map[string]spi.HarnessDriver
}

func (r *supRegistry) Register(n string, d spi.HarnessDriver) error { r.drivers[n] = d; return nil }
func (r *supRegistry) Get(n string) (spi.HarnessDriver, bool)       { d, ok := r.drivers[n]; return d, ok }
func (r *supRegistry) List() []string                               { return nil }

type mockControlSub struct {
	ch     chan spi.ControlMessage
	closed chan struct{}
	once   sync.Once
	mu     sync.Mutex
	acks   int
}

func (s *mockControlSub) Events() <-chan spi.ControlMessage { return s.ch }
func (s *mockControlSub) Ack(context.Context, spi.ControlMessage) error {
	s.mu.Lock()
	s.acks++
	s.mu.Unlock()
	return nil
}
func (s *mockControlSub) ackCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acks
}
func (s *mockControlSub) Close() error {
	s.once.Do(func() { close(s.ch); close(s.closed) })
	return nil
}

type mockControlBus struct {
	mu              sync.Mutex
	published       []*nervv1.CanonicalEnvelope
	publishErr      error
	publishDelay    time.Duration
	publishFailures int
	sub             *mockControlSub
}

func (b *mockControlBus) Submit(context.Context, string, *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (b *mockControlBus) PublishControl(_ context.Context, _ string, env *nervv1.CanonicalEnvelope) error {
	b.mu.Lock()
	delay := b.publishDelay
	b.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.publishErr != nil {
		b.publishFailures++
		return b.publishErr
	}
	b.published = append(b.published, proto.Clone(env).(*nervv1.CanonicalEnvelope))
	return nil
}

func (b *mockControlBus) publishFailureCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.publishFailures
}

func (b *mockControlBus) SubscribeControl(context.Context, string, string) (spi.ControlSubscription, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sub = &mockControlSub{ch: make(chan spi.ControlMessage, 16), closed: make(chan struct{})}
	return b.sub, nil
}

func (b *mockControlBus) cardResults() []*nervv1.CardResultReportedEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []*nervv1.CardResultReportedEvent
	for _, env := range b.published {
		if env.GetPayloadType() == PayloadTypeCardResult {
			ev := &nervv1.CardResultReportedEvent{}
			if proto.Unmarshal(env.GetPayload(), ev) == nil {
				out = append(out, ev)
			}
		}
	}
	return out
}

type mockWorkspace struct {
	reachable bool
}

func (w *mockWorkspace) Lookup(context.Context, *nervv1.OpKey) (*nervv1.OpResult, error) {
	return nil, nil
}
func (w *mockWorkspace) OperateLease(context.Context, *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error) {
	return nil, nil, nil
}
func (w *mockWorkspace) PublishRef(context.Context, *nervv1.PublishRefRequest) (*nervv1.OpResult, error) {
	return nil, nil
}
func (w *mockWorkspace) PutArtifact(context.Context, *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error) {
	return nil, nil, nil
}
func (w *mockWorkspace) GetArtifact(context.Context, *nervv1.Principal, string) (*nervv1.ArtifactDescriptor, []byte, error) {
	return nil, nil, nil
}
func (w *mockWorkspace) CheckArtifactReachable(context.Context, string, string) (bool, error) {
	return w.reachable, nil
}

func makeValidRequestKey(instanceID string, runEpoch, connEpoch, cardRev uint64) *nervv1.RequestKey {
	rd := sha256.Sum256([]byte("run ls -la"))
	od := sha256.Sum256([]byte("allow_once|deny"))
	return &nervv1.RequestKey{
		OwnerId:           "alice",
		NodeId:            "node-1",
		InstanceId:        instanceID,
		RunEpoch:          runEpoch,
		ConnEpoch:         connEpoch,
		NativeRequestId:   "req-1",
		RequestGeneration: 1,
		RequestDigest:     rd[:],
		OptionsDigest:     od[:],
		CardRev:           cardRev,
	}
}

func setupSupervisorEnv(t *testing.T, drv *supMockDriver, ws *mockWorkspace, maxWakeups uint32) (*Supervisor, *delivery.Runner, *localstore.LocalStateDB, *mockControlBus) {
	t.Helper()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	lim := interlock.New(interlock.Config{MaxWakeupsPerWindow: maxWakeups})
	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{drv.name: drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
		Interlock:   lim,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })

	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
		Workspace:   ws,
		Interlock:   lim,
	})
	if err != nil {
		t.Fatalf("NewSupervisor 失败: %v", err)
	}
	t.Cleanup(func() { _ = sup.Close() })
	return sup, runner, db, bus
}

func TestCrossProcessCardDecidedToCardResultAndNonBlockingCancel(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, db, bus := setupSupervisorEnv(t, drv, nil, 10)

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w1", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. M5 上报原生权限弹窗挂起。
	rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
	if err := runner.HandleDriverFact(ctx, "w1", spi.DriverFact{
		Offset: 1,
		Kind:   spi.FactTurnOpened,
		TurnID: "turn-perm",
	}); err != nil {
		t.Fatalf("TurnOpened 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w1", spi.DriverFact{
		Offset: 2,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "run ls",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	// 2. 挂卡期间同时执行慢速权限回送与 CancelTurn，验证绝不死锁阻塞！
	drv.permDelay = 40 * time.Millisecond
	drv.permEntered = make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId:           "card-1",
			CardRev:          1,
			OwnerId:          "alice",
			TargetNodeId:     "node-1",
			RequestKey:       rk,
			DecisionOptionId: "allow_once",
			ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()

	// 等待慢速权限回送进入驱动后立即并发调用 CancelTurn，确保真正覆盖在途非阻塞取消路径。
	<-drv.permEntered
	cancelStart := time.Now()
	if _, err := runner.CancelTurn(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w1", OpId: "cancel-1"}, "w1", "turn-perm"); err != nil {
		t.Fatalf("挂卡期间 CancelTurn 失败: %v", err)
	}
	if time.Since(cancelStart) > 25*time.Millisecond && drv.cancelCalls != 1 {
		t.Fatalf("CancelTurn 不应被挂卡权限回送阻塞")
	}
	wg.Wait()

	// 3. 验证 ForwardPermissionReply 被准确携带 10 元组 RequestKey 调用一次，且 card.result 上报 APPLIED，本地 DISPATCHING 清空。
	if drv.permCalls != 1 || drv.lastPermDecision.OptionID != "allow_once" {
		t.Fatalf("权限回送次数或选项错误: calls=%d decision=%+v", drv.permCalls, drv.lastPermDecision)
	}
	pendingDispatches, err := db.ListPendingDispatches(ctx)
	if err != nil || len(pendingDispatches) != 0 {
		t.Fatalf("完成后不应残留挂起 DISPATCHING，实际 %d err=%v", len(pendingDispatches), err)
	}
	results := bus.cardResults()
	if len(results) != 1 || results[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("应上报 1 条 CARD_STATE_APPLIED，实际 %+v", results)
	}

	// 4. 重复投递同一 (card-1, rev=1) 幂等忽略，绝不二次调用驱动。
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-1",
		CardRev:          1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("幂等重复 HandleCardDecided 报错: %v", err)
	}
	if drv.permCalls != 1 {
		t.Fatalf("重复 card.decided 严禁二次调用 ForwardPermissionReply，实际 %d", drv.permCalls)
	}

	// 5. 错代 conn_epoch 或已过期卡片直接返 STALE / EXPIRED，绝不调驱动。
	staleRK := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 99, 2)
	_ = sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-stale",
		CardRev:          2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       staleRK,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	})
	_ = sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-expired",
		CardRev:          1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(-1 * time.Minute)),
	})
	results = bus.cardResults()
	if len(results) != 3 || results[1].GetFinalState() != nervv1.CardState_CARD_STATE_STALE || results[2].GetFinalState() != nervv1.CardState_CARD_STATE_EXPIRED {
		t.Fatalf("错代与过期卡片应分别返 STALE 与 EXPIRED，实际 %+v", results)
	}
}

func TestReconcileOnStartupPendingDispatchAndStopAntiResurrection(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, db, bus := setupSupervisorEnv(t, drv, nil, 10)

	ag1, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-crash", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent w-crash 失败: %v", err)
	}
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-2", OpId: "s2"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-stopped", SwarmId: "sw-2", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent w-stopped 失败: %v", err)
	}

	// 1. 模拟崩溃遗留一条处于 DISPATCHING 且驱动 Lookup 返 UNKNOWN 的记录。
	rk := makeValidRequestKey(ag1.GetInstanceId(), ag1.GetRunEpoch(), 1, 1)
	rkJSON, _ := json.Marshal(rk)
	if err := db.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID:            "card-crashed",
		CardRev:           1,
		OpKey:             "hub-alice|node-1|card:card-crashed|card-dispatch-card-crashed-r1",
		ScopeKey:          "agent:w-crash",
		ExpectedStopEpoch: 0,
		RequestKeyJSON:    rkJSON,
	}); err != nil {
		t.Fatalf("注入挂起 DISPATCHING 失败: %v", err)
	}

	// 2. 对 w-stopped 执行 EmergencyStop（持久落盘 STOP 锁并终止受管进程组），
	// 同时构造一个“仅落盘 STOP 锁但进程尚未终止即崩溃”的 w-stop-surviving 实例，随后模拟重启调用 ReconcileOnStartup。
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-3", OpId: "s3"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-stop-surviving", SwarmId: "sw-3", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent w-stop-surviving 失败: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:sw-3", "crash right after TriggerStop"); err != nil {
		t.Fatalf("TriggerStop 失败: %v", err)
	}

	stopResp, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		TargetAgentId: "w-stopped",
		Reason:        "operator emergency stop",
	})
	if err != nil || stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("HandleEmergencyStop 失败: resp=%v err=%v", stopResp, err)
	}

	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("ReconcileOnStartup 失败: %v", err)
	}

	// 验证挂起 DISPATCHING 被安全收口为 UNKNOWN（绝不重发 ForwardPermissionReply），且 Agent 落 permission_unknown。
	if drv.permCalls != 0 {
		t.Fatalf("启动对账绝不可静默重发权限批准，实际 permCalls=%d", drv.permCalls)
	}
	results := bus.cardResults()
	if len(results) != 1 || results[0].GetFinalState() != nervv1.CardState_CARD_STATE_UNKNOWN {
		t.Fatalf("启动对账未知回执应上报 CARD_STATE_UNKNOWN，实际 %+v", results)
	}
	expCrash, _ := runner.Explain(ctx, "w-crash")
	if expCrash.GetBlockedReason() != "permission_unknown" {
		t.Fatalf("崩溃未知权限回执后 Agent 应处于 permission_unknown，实际 %q", expCrash.GetBlockedReason())
	}

	// 验证已终止 STOP 任务保持 DEAD + stop_locked 且禁止重新 StartAgent 复活；
	// 崩溃前仅落 TriggerStop 的存活任务在启动对账后自动锁定为 BLOCKED(stop_locked)，绝不唤醒。
	expStop, _ := runner.Explain(ctx, "w-stopped")
	if expStop.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD || expStop.GetBlockedReason() != "stop_locked" {
		t.Fatalf("已终止 STOP 任务应保持 DEAD + stop_locked，实际 state=%v reason=%q", expStop.GetRuntimeState(), expStop.GetBlockedReason())
	}
	expSurv, _ := runner.Explain(ctx, "w-stop-surviving")
	if expSurv.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED || expSurv.GetBlockedReason() != "stop_locked" {
		t.Fatalf("命中 STOP 持久锁的未终结任务启动对账后应锁为 BLOCKED(stop_locked)，实际 state=%v reason=%q", expSurv.GetRuntimeState(), expSurv.GetBlockedReason())
	}
	if drv.submitCalls != 0 {
		t.Fatalf("STOP 锁生效期间重启对账绝不可唤醒任务，实际 submitCalls=%d", drv.submitCalls)
	}
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-2", OpId: "revive"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-stopped", SwarmId: "sw-2", OwnerId: "alice", NodeId: "node-1", Harness: "codex"},
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("STOP 锁生效时应严禁复活任务，实际 %v", err)
	}
}

func TestEmergencyStopBridgedNeverKillsAndTriggerFireInterlock(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	ws := &mockWorkspace{reachable: false}
	sup, runner, _, _ := setupSupervisorEnv(t, drv, ws, 1)

	_, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "sb"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "bridged-tui", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED},
	})
	if err != nil {
		t.Fatalf("StartAgent Bridged 失败: %v", err)
	}

	// Bridged 急停只能 Detach 且诚实报 PARTIAL，严禁 TerminateOwned 强杀人类终端。
	stopResp, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{TargetAgentId: "bridged-tui", Reason: "stop"})
	if err != nil || stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL {
		t.Fatalf("Bridged 急停应返 PARTIAL，实际 %+v err=%v", stopResp, err)
	}
	if len(drv.closeModes) != 1 || drv.closeModes[0] != spi.CloseDetach {
		t.Fatalf("Bridged 急停只能调用 CloseDetach，实际 %+v", drv.closeModes)
	}

	// 启动另一个 Spawned Agent 测试触发器字节可达门禁 + 幂等 + 防风暴回路联锁。
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-trig", OpId: "st"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-trig", SwarmId: "sw-trig", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "verifier", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent w-trig 失败: %v", err)
	}

	// 1. 制品不可达 -> 拒发并落 BLOCKED(waiting_for_bytes)。
	fire1 := &nervv1.TriggerFiredEvent{
		HomeAuthorityId: "hub-alice",
		RuleId:          "rule-art",
		RuleRev:         1,
		ScheduledSlot:   "slot-1",
		TargetRole:      "verifier",
		ArtifactUri:     "artifact://" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	res1, err := sup.HandleTriggerFire(ctx, fire1)
	if err != nil || res1.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE {
		t.Fatalf("制品字节未达应返 ARTIFACT_UNREACHABLE，实际 res=%v err=%v", res1, err)
	}

	// 2. 制品就绪后第 1 次 Fire 成功；重复同一 FireKey 幂等返回；第 2 个不同 Fire 命中联锁上限（maxWakeups=1）！
	ws.reachable = true
	_ = runner.UpdateAgentBlockState(ctx, "w-trig", nervv1.RuntimeState_RUNTIME_STATE_WAITING, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, "")
	resOk, err := sup.HandleTriggerFire(ctx, fire1)
	if err != nil || resOk.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("制品就绪后触发器应成功，实际 res=%v err=%v", resOk, err)
	}
	resDup, err := sup.HandleTriggerFire(ctx, fire1)
	if err != nil || resDup.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || drv.submitCalls != 1 {
		t.Fatalf("同一 FireKey 重放应幂等不二次派发，实际 submitCalls=%d res=%v err=%v", drv.submitCalls, resDup, err)
	}
	fire2 := &nervv1.TriggerFiredEvent{
		HomeAuthorityId: "hub-alice",
		RuleId:          "rule-art",
		RuleRev:         1,
		ScheduledSlot:   "slot-2",
		TargetRole:      "verifier",
	}
	resStorm, err := sup.HandleTriggerFire(ctx, fire2)
	if err != nil || resStorm.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("触发器风暴超窗应被联锁拦截返 QUOTA_EXCEEDED，实际 res=%v err=%v", resStorm, err)
	}
}

type mockFactStream struct {
	ch chan spi.DriverFact
}

func (s *mockFactStream) Events() <-chan spi.DriverFact { return s.ch }
func (s *mockFactStream) Err() error                    { return nil }
func (s *mockFactStream) Close() error                  { return nil }

type gapDriver struct {
	*supMockDriver
	gapEvents []spi.DriverFact
}

func (g *gapDriver) StreamEvents(context.Context, spi.Handle, spi.EventOffset) (spi.DriverFactsStream, error) {
	ch := make(chan spi.DriverFact, len(g.gapEvents))
	for _, ev := range g.gapEvents {
		ch <- ev
	}
	close(ch)
	return &mockFactStream{ch: ch}, nil
}

func TestControlBusStartLoopAndReconcileArmedAndGap(t *testing.T) {
	ctx := context.Background()
	baseDrv := newSupMockDriver("codex")
	drv := &gapDriver{
		supMockDriver: baseDrv,
		gapEvents: []spi.DriverFact{
			{Offset: 10, Kind: spi.FactGap},
		},
	}

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
	})
	if err != nil {
		t.Fatalf("NewSupervisor 失败: %v", err)
	}
	defer sup.Close()

	// 1. 创建处于 WORKING 的 Agent，并在启动对账时模拟 holder 上报 FactGap -> 立即锁 BLOCKED(turn_state_unknown)。
	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "sg1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-gap", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	_ = runner.HandleDriverFact(ctx, "w-gap", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-open"})

	if err := sup.Start(ctx); err != nil {
		t.Fatalf("Supervisor.Start 失败: %v", err)
	}
	expGap, _ := runner.Explain(ctx, "w-gap")
	if expGap.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED || expGap.GetBlockedReason() != "turn_state_unknown" {
		t.Fatalf("启动对账捕获 Gap 应锁为 BLOCKED(turn_state_unknown)，实际 state=%v reason=%q", expGap.GetRuntimeState(), expGap.GetBlockedReason())
	}

	// 2. 通过 ControlBus 消费循环异步投递 card.decided，验证端到端消费与 card.result 上报。
	rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
	_ = runner.HandleDriverFact(ctx, "w-gap", spi.DriverFact{
		Offset: 11,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "allow test",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	})
	decidedBytes, _ := proto.Marshal(&nervv1.CardDecidedEvent{
		CardId:           "card-bus-1",
		CardRev:          1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	})
	bus.sub.ch <- spi.ControlMessage{
		Subject: "nerv.ctl.node.node-1.card.decided",
		Envelope: &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1",
			PayloadType:     PayloadTypeCardDecided,
			Payload:         decidedBytes,
		},
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if res := bus.cardResults(); len(res) == 1 && res[0].GetFinalState() == nervv1.CardState_CARD_STATE_APPLIED {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("ControlBus 消费循环未在时限内完成 card.decided -> card.result(APPLIED)，实际结果 %+v", bus.cardResults())
}

func TestP1_07_UnreportedCardResultRetryAndNoFalseAckAndCardRevCheck(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, _, bus := setupSupervisorEnv(t, drv, nil, 10)

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "sp1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-p107", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
	_ = runner.HandleDriverFact(ctx, "w-p107", spi.DriverFact{
		Offset: 1,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "run test",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	})

	// 1. P1-12：request_key.card_rev 与本地挂起记录失配必须被拒绝返 STALE，绝不调驱动。
	badCardRevRK := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 99)
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-bad-rev",
		CardRev:          99,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       badCardRevRK,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("错 card_rev 处理失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("card_rev 漂移严禁调用驱动，实际 permCalls=%d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("card_rev 漂移应返 STALE，实际 %+v", res)
	}

	// 2. P1-07：模拟发布 card.result 瞬间 ControlBus 故障 -> 返回错误、consumeLoop 绝不误 Ack、重启对账重发且严禁二次调用驱动！
	bus.mu.Lock()
	bus.publishErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "simulated nats outage")
	bus.mu.Unlock()

	if err := sup.Start(ctx); err != nil {
		t.Fatalf("Supervisor.Start 失败: %v", err)
	}
	decidedBytes, _ := proto.Marshal(&nervv1.CardDecidedEvent{
		CardId:           "card-p107",
		CardRev:          1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	})
	bus.sub.ch <- spi.ControlMessage{
		Subject: "nerv.ctl.node.node-1.card.decided",
		Envelope: &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1",
			PayloadType:     PayloadTypeCardDecided,
			Payload:         decidedBytes,
		},
	}

	// R2-P2-01：确定性等待驱动完成 1 次 ForwardPermissionReply、本地终态已落盘(reported=false)且 ControlBus 真实捕获至少 1 次发布失败，
	// 再关闭旧消费循环模拟故障恢复后执行 ReconcileOnStartup，彻底消除固定 30ms sleep 与后台 consumeLoop 的竞态。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		drv.mu.Lock()
		calls := drv.permCalls
		drv.mu.Unlock()
		_, found, reported, _ := runner.LoadCardResult(ctx, "card-p107", 1)
		if calls == 1 && found && !reported && bus.publishFailureCount() >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if bus.publishFailureCount() < 1 {
		t.Fatalf("等待模拟 ControlBus 发布失败超时")
	}
	if bus.sub.ackCount() != 0 {
		t.Fatalf("publishCardResult 失败时严禁误 Ack，实际 ackCount=%d", bus.sub.ackCount())
	}
	if err := sup.Close(); err != nil {
		t.Fatalf("关闭旧消费循环失败: %v", err)
	}

	// 恢复 ControlBus 后执行 ReconcileOnStartup：必须补发 card.result(APPLIED) 且绝不二次调用 ForwardPermissionReply！
	bus.mu.Lock()
	bus.publishErr = nil
	bus.mu.Unlock()

	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("恢复后 ReconcileOnStartup 失败: %v", err)
	}
	if drv.permCalls != 1 {
		t.Fatalf("启动补发 card.result 严禁二次执行 ForwardPermissionReply，实际 permCalls=%d", drv.permCalls)
	}
	results := bus.cardResults()
	if len(results) != 2 || results[1].GetCardId() != "card-p107" || results[1].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("启动对账应补发 card-p107 的 APPLIED 结果，实际 %+v", results)
	}
	// 再次对账不应重复发送已回报的结果。
	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("二次 ReconcileOnStartup 失败: %v", err)
	}
	if len(bus.cardResults()) != 2 {
		t.Fatalf("已回报的 card.result 不应被重复发送，实际 %d 条", len(bus.cardResults()))
	}
}

func TestP1_12_VersionBindingDriftAndP0_05_MultiScopeStopAndUnreportedDispatch(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	curResRev, curPolRev, curPairEpoch := uint64(5), uint64(3), uint64(2)
	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			return curResRev, curPolRev, curPairEpoch
		},
	})
	if err != nil {
		t.Fatalf("NewSupervisor 失败: %v", err)
	}
	defer sup.Close()

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-1", OpId: "sp12"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-vbind", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
	_ = runner.HandleDriverFact(ctx, "w-vbind", spi.DriverFact{
		Offset: 1,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "check binding",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	})

	// 1. P1-12：policy_rev 漂移（decided=2 != current=3）必须拒收返 STALE，绝不调驱动！
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-pol-drift",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        2,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided 漂移处理失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("policy_rev 漂移严禁调用驱动，实际 permCalls=%d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("policy_rev 漂移应返 STALE，实际 %+v", res)
	}

	// 2. P1-12：open_card_rev=1 匹配本地 pending 且 card_rev=2 >= open_card_rev，且全部版本匹配 -> 放行 APPLIED！
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-vbind-ok",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        3,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("完整版本匹配应成功: %v", err)
	}
	if drv.permCalls != 1 {
		t.Fatalf("版本完全匹配应调用驱动 1 次，实际 %d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 2 || res[1].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("版本完全匹配应返 APPLIED，实际 %+v", res)
	}

	// 3. P1-07：模拟 localstore._localstore_dispatch_locks 存在终态但 result_reported=0 的记录，重启对账自动补发并置 reported=1。
	rkJSON, _ := json.Marshal(rk)
	if err := db.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID:         "card-ls-unrep",
		CardRev:        1,
		OpKey:          "hub-alice|node-1|card:card-ls-unrep|card-dispatch-ls-1",
		ScopeKey:       "agent:w-vbind",
		RequestKeyJSON: rkJSON,
	}); err != nil {
		t.Fatalf("BeginDispatch 失败: %v", err)
	}
	if err := db.CompleteDispatchWithDetail(ctx, "card-ls-unrep", 1, localstore.DispatchApplied, 0, "crash before report"); err != nil {
		t.Fatalf("CompleteDispatchWithDetail 失败: %v", err)
	}
	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("ReconcileOnStartup 补发 localstore 未回报终态失败: %v", err)
	}
	if drv.permCalls != 1 {
		t.Fatalf("补发未回报终态绝不可二次调用驱动，实际 %d", drv.permCalls)
	}
	if unrep, err := db.ListUnreportedDispatches(ctx); err != nil || len(unrep) != 0 {
		t.Fatalf("补发后 ListUnreportedDispatches 应清零，实际 %d err=%v", len(unrep), err)
	}
	if res := bus.cardResults(); len(res) != 3 || res[2].GetCardId() != "card-ls-unrep" || res[2].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("应补发 card-ls-unrep APPLIED，实际 %+v", res)
	}

	// 4. P0-05：Swarm 级 STOP 经 TriggerStopAtomic 同事务压制 Agent 后，该 Agent 后续权限卡派发必返 STALE(STOP_EPOCH_ACTIVE)。
	if _, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		TargetSwarmId: "sw-1",
		Reason:        "swarm emergency stop",
	}); err != nil {
		t.Fatalf("Swarm HandleEmergencyStop 失败: %v", err)
	}
	_ = runner.HandleDriverFact(ctx, "w-vbind", spi.DriverFact{
		Offset: 2,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "after stop",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	})
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-after-swarm-stop",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        3,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("Swarm STOP 后 HandleCardDecided 失败: %v", err)
	}
	if drv.permCalls != 1 {
		t.Fatalf("Swarm 级 STOP 后严禁调用驱动，实际 %d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 4 || res[3].GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("Swarm 级 STOP 后应返 STOP_EPOCH_ACTIVE，实际 %+v", res)
	}
}

func TestRound2AuditRegressions_P1_07_AppliedPreserved_ChaosT8_P1_12_ZeroBypass_L3Guard_CrossCancel(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			return 5, 3, 2
		},
	})
	if err != nil {
		t.Fatalf("NewSupervisor 失败: %v", err)
	}
	defer sup.Close()

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r2", OpId: "sr2"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-r2", SwarmId: "sw-r2", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. P1-07 根治复现：runtime_card_results 已落 APPLIED(reported=0)，但 _localstore_dispatch_locks 仍为 DISPATCHING 且 driver.Lookup 返 UNKNOWN。
	// ReconcileOnStartup 必须发布 APPLIED（绝不降级为 UNKNOWN）并将 _localstore_dispatch_locks 同步为 APPLIED+reported=1！
	rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
	rkJSON, _ := json.Marshal(rk)
	opKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "card:card-keep-applied", OpId: "card-dispatch-card-keep-applied-r1"}
	if err := db.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID:         "card-keep-applied",
		CardRev:        1,
		OpKey:          formatStoredOpKey(opKey),
		ScopeKey:       "agent:w-r2",
		RequestKeyJSON: rkJSON,
	}); err != nil {
		t.Fatalf("BeginDispatch 失败: %v", err)
	}
	if err := runner.RecordCardResultWithState(ctx, "", nil, opKey, &nervv1.OpResult{Key: opKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, &nervv1.CardResultReportedEvent{
		CardId:        "card-keep-applied",
		CardRev:       1,
		NodeId:        "node-1",
		DispatchOpKey: opKey,
		FinalState:    nervv1.CardState_CARD_STATE_APPLIED,
		Detail:        "persisted before crash",
		ReportedAt:    timestamppb.New(time.Now()),
	}); err != nil {
		t.Fatalf("预写 APPLIED 失败: %v", err)
	}
	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("ReconcileOnStartup 失败: %v", err)
	}
	if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("P1-07 违背：本地已存 APPLIED 恢复后绝不可对外发布 UNKNOWN，实际 %+v", res)
	}

	// 2. Chaos T8 + P1-12：跨 conn_epoch(1->2) 迟到批准与零值版本绕过均必须落本地持久化 STALE 且绝不销毁活挂起请求。
	rkEpoch2 := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 2, 1)
	_ = runner.HandleDriverFact(ctx, "w-r2", spi.DriverFact{
		Offset:    1,
		Kind:      spi.FactNativeRequestPending,
		ConnEpoch: 2,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rkEpoch2,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "live epoch 2",
			CreatedAt:  time.Now(),
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	})
	// 2a. 旧 conn_epoch=1 迟到批准 -> 落本地 STALE 且不伤 epoch=2 活请求。
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-t8-stale",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        3,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("跨 conn_epoch 处理失败: %v", err)
	}
	if saved, ok, reported, err := runner.LoadCardResult(ctx, "card-t8-stale", 2); err != nil || !ok || !reported || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("Chaos T8：STALE 终态必须持久化到 runtime_card_results，实际 saved=%+v ok=%v reported=%v err=%v", saved, ok, reported, err)
	}
	// 2b. P1-12 零值绕过（policy_rev=0）必须拒收返 STALE。
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-zero-bypass",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        0,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rkEpoch2,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("零值版本绕过处理失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("零值 policy_rev 绕过严禁调用驱动，实际 %d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-zero-bypass", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("零值 policy_rev 应落 STALE，实际 %+v ok=%v", saved, ok)
	}

	// 3. NEW-P1-04：驱动仅返回 L3 DELIVERED（如 holder WRITTEN@up_offset）绝不可升格为 APPLIED，必须落 UNKNOWN！
	drv.permEvidenceLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-l3-only",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      5,
		PolicyRev:        3,
		PairingEpoch:     2,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rkEpoch2,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("L3 回执处理失败: %v", err)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-l3-only", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_UNKNOWN {
		t.Fatalf("NEW-P1-04：L3 DELIVERED 严禁升格 APPLIED，应落 UNKNOWN，实际 %+v ok=%v", saved, ok)
	}

	// 4. NEW-P0-01：ControlBus 下发跨进程 CancelTurnRequest 真实路由到驱动 CancelTurn。
	if err := sup.Start(ctx); err != nil {
		t.Fatalf("Supervisor.Start 失败: %v", err)
	}
	cancelPayload, _ := proto.Marshal(&nervv1.CancelTurnRequest{
		OpKey:   &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "human-alice", TargetScope: "agent:w-r2", OpId: "cancel-bus-1"},
		AgentId: "w-r2",
		TurnId:  "t-cross",
	})
	bus.sub.ch <- spi.ControlMessage{
		Subject: "nerv.ctl.node.node-1.cancel_turn",
		Envelope: &nervv1.CanonicalEnvelope{
			ProtocolVersion: "v1",
			PayloadType:     PayloadTypeCancelTurn,
			Payload:         cancelPayload,
		},
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		drv.mu.Lock()
		cc := drv.cancelCalls
		drv.mu.Unlock()
		if cc == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("跨进程 CancelTurn 未经 ControlBus 触达驱动")
}

func TestRound3AuditRegressions_StopDedup_SymmetricVersion_RequiredFeatures_StrictL4(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := newSupMockDriver("sdk")
	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
	bus := &mockControlBus{}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 模拟生产早期 (0, 1, 0) 版本提供器，验证双向精确校验严防 (90, 1, 91) 绕过。
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
		VersionProvider: func(_ context.Context, _ string) (uint64, uint64, uint64) {
			return 0, 1, 0
		},
	})
	if err != nil {
		t.Fatalf("New Supervisor 失败: %v", err)
	}
	defer sup.Close()

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r3", OpId: "start-r3",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r3", SwarmId: "sw-r3", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	reqDigest := sha256.Sum256([]byte("req-r3"))
	optDigest := sha256.Sum256([]byte("opt-r3"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(),
		ConnEpoch: 1, NativeRequestId: "nr-r3", RequestGeneration: 1,
		RequestDigest: reqDigest[:], OptionsDigest: optDigest[:], CardRev: 1,
	}
	if err := runner.HandleDriverFact(ctx, "w-r3", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	// 1. P1-12 双向零值防护：节点当前版本 (0,1,0) 时，携带 (90,1,91) 的决定必须拒收返 STALE 且零驱动调用！
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId: "card-r3-ver", CardRev: 2, OpenCardRev: 1,
		ResourceRev: 90, PolicyRev: 1, PairingEpoch: 91,
		OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
		DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided(P1-12) 失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P1-12 违背：(90,1,91) 漂移决定严禁调用驱动，实际 permCalls=%d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r3-ver", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("P1-12 期望 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}

	// 2. NEW-P1-04：驱动返回 ACCEPTED 但缺失证据等级（UNSPECIFIED）严禁升格 APPLIED，必须诚实落 UNKNOWN！
	drv.permEvidenceLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_UNSPECIFIED
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId: "card-r3-noev", CardRev: 2, OpenCardRev: 1,
		ResourceRev: 0, PolicyRev: 1, PairingEpoch: 0,
		OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
		DecisionOptionId: "allow_once", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided(NEW-P1-04) 失败: %v", err)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r3-noev", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_UNKNOWN {
		t.Fatalf("NEW-P1-04 违背：缺失证据等级的 ACCEPTED 严禁升格 APPLIED，期望 UNKNOWN，实际 %+v ok=%v", saved, ok)
	}

	// 3. P1-14：控制消费端遇未知 required_features 必须拒绝且零副作用！
	stopEv := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:     1,
		TargetSwarmId: "sw-r3",
		IssuedBy:      "alice",
		Reason:        "r3 stop test",
		IssuedAt:      timestamppb.New(time.Unix(1770000000, 123)),
	}
	stopPayload, _ := proto.Marshal(stopEv)
	stopOpKey := &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r3", OpId: "stop-r3-op-1",
	}
	if err := sup.HandleControlEnvelope(ctx, &nervv1.CanonicalEnvelope{
		ProtocolVersion:  "v1",
		RequiredFeatures: []string{"future_unimplemented_feature_v99"},
		OpKey:            stopOpKey,
		PayloadType:      PayloadTypeEmergencyStop,
		Payload:          stopPayload,
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE {
		t.Fatalf("P1-14 违背：控制信封未知 required_features 应返 UNSUPPORTED_REQUIRED_FEATURE，实际 %v", err)
	}
	if _, exists, _ := db.GetStopState(ctx, "swarm:sw-r3"); exists {
		t.Fatalf("P1-14 违背：被拒绝的未知特性控制事件不应产生任何 STOP 锁写入")
	}

	// 4. NEW-P0-01：同一 Hub STOP 经定向（带 OpKey）与广播（裸 HandleEmergencyStop）双路投递，
	//    节点 stop_epoch 必须严格保持为 1，绝不推进到 2！
	if err := sup.HandleControlEnvelope(ctx, &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		OpKey:           stopOpKey,
		PayloadType:     PayloadTypeEmergencyStop,
		Payload:         stopPayload,
	}); err != nil {
		t.Fatalf("定向 STOP 执行失败: %v", err)
	}
	respDup, err := sup.HandleEmergencyStop(ctx, stopEv)
	if err != nil {
		t.Fatalf("广播重复 STOP 处理失败: %v", err)
	}
	if respDup.GetStopEpoch() != 1 {
		t.Fatalf("NEW-P0-01 违背：重复广播 STOP 应复用 stop_epoch=1，实际 %d", respDup.GetStopEpoch())
	}
	st, ok, err := db.GetStopState(ctx, "swarm:sw-r3")
	if err != nil || !ok || st.StopEpoch != 1 {
		t.Fatalf("NEW-P0-01 违背：local-state.db stop_epoch 应严格为 1，实际 st=%+v ok=%v err=%v", st, ok, err)
	}

	// 5. P0-05：HandleCardDecided 在 Registry.Get 处暂停 -> Swarm STOP -> 恢复后 ForwardPermissionReply 调用数严格为 0 且返 STALE！
	drv2 := newSupMockDriver("sdk")
	pausedGet := make(chan struct{}, 1)
	releaseGet := make(chan struct{})
	pReg := &pausingSupRegistry{
		drivers: map[string]spi.HarnessDriver{"sdk": drv2},
	}
	runner2, err := delivery.NewRunner(delivery.Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Drivers: pReg,
	})
	if err != nil {
		t.Fatalf("NewRunner2 失败: %v", err)
	}
	defer runner2.Close()
	sup2, err := New(Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Runner: runner2, Drivers: pReg, ControlBus: &mockControlBus{},
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) { return 0, 1, 0 },
	})
	if err != nil {
		t.Fatalf("New Supervisor2 失败: %v", err)
	}
	defer sup2.Close()

	ag2, _, err := runner2.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-perm-stop", OpId: "start-perm-stop",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-perm-stop", SwarmId: "sw-perm-stop", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent w-perm-stop 失败: %v", err)
	}
	rk2 := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: ag2.GetInstanceId(), RunEpoch: ag2.GetRunEpoch(),
		ConnEpoch: 1, NativeRequestId: "nr-perm-stop", RequestGeneration: 1,
		RequestDigest: reqDigest[:], OptionsDigest: optDigest[:], CardRev: 1,
	}
	if err := runner2.HandleDriverFact(ctx, "w-perm-stop", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk2, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, ExpiresAt: time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	pReg.onGet = func(string) {
		pausedGet <- struct{}{}
		<-releaseGet
	}
	cardDone := make(chan error, 1)
	go func() {
		cardDone <- sup2.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-perm-stop", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 0, PolicyRev: 1, PairingEpoch: 0,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk2,
			DecisionOptionId: "allow_once", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()
	<-pausedGet
	pReg.onGet = nil
	if _, err := sup2.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch: 1, TargetSwarmId: "sw-perm-stop", IssuedBy: "alice", Reason: "stop before perm reply",
		IssuedAt: timestamppb.New(time.Unix(1770000100, 0)),
	}); err != nil {
		t.Fatalf("HandleEmergencyStop(sw-perm-stop) 失败: %v", err)
	}
	close(releaseGet)
	if err := <-cardDone; err != nil {
		t.Fatalf("HandleCardDecided(perm-stop) 返回错误: %v", err)
	}
	if drv2.permCalls != 0 {
		t.Fatalf("P0-05 违背：STOP 后严禁调用 ForwardPermissionReply，实际 permCalls=%d", drv2.permCalls)
	}
	if saved, ok, _, _ := runner2.LoadCardResult(ctx, "card-perm-stop", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("P0-05 期望权限卡在 STOP 后落 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}
}

type pausingSupRegistry struct {
	drivers map[string]spi.HarnessDriver
	onGet   func(name string)
}

func (r *pausingSupRegistry) Register(n string, d spi.HarnessDriver) error {
	r.drivers[n] = d
	return nil
}
func (r *pausingSupRegistry) Get(n string) (spi.HarnessDriver, bool) {
	if r.onGet != nil {
		r.onGet(n)
	}
	d, ok := r.drivers[n]
	return d, ok
}
func (r *pausingSupRegistry) List() []string { return nil }

func TestRound4AuditRegressions_PartialStopRetry_LateVersionRevalidate_StrictL4Keys_CardOptionsMeta(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	// 1. NEW-P1-04 严格分类契约测试：
	//    - 未知枚举 99 -> UNKNOWN
	//    - L4 缺双键 -> UNKNOWN
	//    - L4 外层键错且回执缺键 -> UNKNOWN
	//    - L4 外层键对但回执缺键 -> UNKNOWN
	//    - L4 双键均完整匹配 -> APPLIED
	wantKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "card:c1", OpId: "op-1"}
	wrongKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "card:c1", OpId: "op-other"}
	badCases := []struct {
		name string
		res  *nervv1.OpResult
	}{
		{
			name: "unknown_enum_99",
			res: &nervv1.OpResult{
				Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{OpKey: wantKey, EvidenceLevel: nervv1.EvidenceLevel(99)},
			},
		},
		{
			name: "l4_missing_both_keys",
			res: &nervv1.OpResult{
				Status:  nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED},
			},
		},
		{
			name: "l4_wrong_outer_key_missing_receipt_key",
			res: &nervv1.OpResult{
				Key: wrongKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED},
			},
		},
		{
			name: "l4_missing_receipt_key",
			res: &nervv1.OpResult{
				Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{
					EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
					EffectEvidence: &nervv1.EffectEvidence{EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED},
				},
			},
		},
		{
			name: "l4_outer_contradicts_l3_inner_effect_evidence",
			res: &nervv1.OpResult{
				Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{
					OpKey:          wantKey,
					EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
					EffectEvidence: &nervv1.EffectEvidence{EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, DeliveryStage: "holder_written"},
				},
			},
		},
		{
			name: "l4_outer_contradicts_unknown_99_inner_effect_evidence",
			res: &nervv1.OpResult{
				Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{
					OpKey:          wantKey,
					EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
					EffectEvidence: &nervv1.EffectEvidence{EvidenceLevel: nervv1.EvidenceLevel(99), DeliveryStage: "holder_written"},
				},
			},
		},
		{
			name: "l4_outer_missing_effect_evidence",
			res: &nervv1.OpResult{
				Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{
					OpKey:         wantKey,
					EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				},
			},
		},
	}
	for _, tc := range badCases {
		_, st, _, _ := classifyPermissionOpResult(wantKey, tc.res)
		if st != nervv1.CardState_CARD_STATE_UNKNOWN {
			t.Fatalf("NEW-P1-04(%s) 期望 CARD_STATE_UNKNOWN，实际 %v", tc.name, st)
		}
	}
	_, okSt, _, _ := classifyPermissionOpResult(wantKey, &nervv1.OpResult{
		Key: wantKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:          wantKey,
			EvidenceLevel:  nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			EffectEvidence: &nervv1.EffectEvidence{EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED},
		},
	})
	if okSt != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("NEW-P1-04 显式 L4+完整双键期望 CARD_STATE_APPLIED，实际 %v", okSt)
	}

	// 2. NEW-P0-01：首次 STOP 残留 PID 返回 PARTIAL -> 同键重投绝不漂白成 STOPPED 且不推进 stop_epoch；
	//    残留 PID 清零后再次同键重试收敛为 STOPPED 且 stop_epoch 仍为 1！
	drv := newSupMockDriver("sdk")
	drv.remainingPIDsOnClose = []int32{9999}
	pausedGet := make(chan struct{}, 1)
	releaseGet := make(chan struct{})
	pReg := &pausingSupRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
	bus := &mockControlBus{}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Drivers: pReg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	var curPolicyRev uint64 = 1
	var verMu sync.Mutex
	sup, err := New(Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Runner: runner, Drivers: pReg, ControlBus: bus,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			verMu.Lock()
			defer verMu.Unlock()
			return 1, curPolicyRev, 1
		},
	})
	if err != nil {
		t.Fatalf("New Supervisor 失败: %v", err)
	}
	defer sup.Close()

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r4", OpId: "start-r4",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r4", SwarmId: "sw-r4", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 3. P1-12：在 BeginDispatch 之后、Registry.Get 阻塞期间发生 policy_rev 变更 (1 -> 2)，
	//    驱动起发前最终复核必须拦截并落 STALE，ForwardPermissionReply 调用数严格为 0！
	reqDigest := sha256.Sum256([]byte("req-r4"))
	optDigest := sha256.Sum256([]byte("opt-r4"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(),
		ConnEpoch: 1, NativeRequestId: "nr-r4", RequestGeneration: 1,
		RequestDigest: reqDigest[:], OptionsDigest: optDigest[:], CardRev: 1,
	}
	if err := runner.HandleDriverFact(ctx, "w-r4", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, ExpiresAt: time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	pReg.onGet = func(string) {
		pausedGet <- struct{}{}
		<-releaseGet
	}
	cardDone := make(chan error, 1)
	go func() {
		cardDone <- sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-r4-late-drift", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()
	<-pausedGet
	pReg.onGet = nil
	verMu.Lock()
	curPolicyRev = 2 // 在前置校验之后、驱动起发之前推进 policy_rev！
	verMu.Unlock()
	close(releaseGet)
	if err := <-cardDone; err != nil {
		t.Fatalf("HandleCardDecided 返回异常: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P1-12 违背：起发前 policy_rev 漂移严禁调用 ForwardPermissionReply，实际 permCalls=%d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r4-late-drift", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("P1-12 期望起发前漂移落 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}

	// 4. NEW-P0-01 PARTIAL STOP 同键重试不漂白验证。
	stopKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r4", OpId: "stop-r4-partial"}
	stopEv := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch: 1, TargetSwarmId: "sw-r4", IssuedBy: "alice", Reason: "partial stop test",
		IssuedAt: timestamppb.New(time.Unix(1770000200, 0)),
	}
	r1, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, stopEv)
	if err != nil {
		t.Fatalf("首次 HandleEmergencyStopWithOpKey 失败: %v", err)
	}
	if r1.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL || r1.GetStopEpoch() != 1 || len(r1.GetTargets()) != 1 {
		t.Fatalf("首次残留 PID STOP 应返 PARTIAL@1(targets=1)，实际 %+v", r1)
	}
	r2, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, stopEv)
	if err != nil {
		t.Fatalf("同键重试 PARTIAL STOP 失败: %v", err)
	}
	if r2.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL || r2.GetStopEpoch() != 1 || len(r2.GetTargets()) != 1 || len(r2.GetTargets()[0].GetRemainingChildPids()) != 1 {
		t.Fatalf("NEW-P0-01 违背：PARTIAL STOP 同键重试绝不能漂白为 STOPPED 或丢 Targets，实际 %+v", r2)
	}
	// 模拟残留子进程清零后再同键重试：应收敛为 STOPPED 且 stop_epoch 仍严格保持 1！
	drv.mu.Lock()
	drv.remainingPIDsOnClose = nil
	drv.mu.Unlock()
	r3, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, stopEv)
	if err != nil {
		t.Fatalf("清零后同键重试 STOP 失败: %v", err)
	}
	if r3.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED || r3.GetStopEpoch() != 1 || len(r3.GetTargets()) != 1 {
		t.Fatalf("残留 PID 清零后重试应收敛 STOPPED@1(targets=1)，实际 %+v", r3)
	}

	// 5. NEW-P0-02：ReportNativeRequestOpenWithOptions 经信封 Meta 完整透传选项清单。
	if err := sup.ReportNativeRequestOpenWithOptions(ctx, &nervv1.CardOpenedEvent{
		CardId: "card-opts", CardRev: 1, RequestKey: rk,
	}, []*nervv1.PermissionOption{
		{OptionId: "allow_once", Label: "Allow once", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "allow_always", Label: "Always allow", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE, RequiresSovereignSignoff: true},
		{OptionId: "deny", Label: "Deny", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}); err != nil {
		t.Fatalf("ReportNativeRequestOpenWithOptions 失败: %v", err)
	}
	bus.mu.Lock()
	var openMeta string
	for _, env := range bus.published {
		if env.GetPayloadType() == PayloadTypeCardOpened {
			openMeta = env.GetMeta()[MetaKeyCardOptions]
		}
	}
	bus.mu.Unlock()
	if openMeta == "" || !json.Valid([]byte(openMeta)) {
		t.Fatalf("card.open 信封 Meta 缺少有效 %s JSON，实际 %q", MetaKeyCardOptions, openMeta)
	}
}

func TestRound5AuditRegressions_PartialStopNeverKillsSuccessor_SharedConvergenceBudget_DoubleReadVersionFence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := newSupMockDriver("sdk")
	drv.remainingPIDsOnClose = []int32{8888}
	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Drivers: reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 模拟多键快照撕裂：第 1 次与第 2 次读取之间 policy_rev 发生并发漂移（1 -> 2）。
	var vpMu sync.Mutex
	vpCalls := 0
	tearOnFinalCheck := false
	sup, err := New(Config{
		NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Runner: runner, Drivers: reg, ControlBus: &mockControlBus{},
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			vpMu.Lock()
			defer vpMu.Unlock()
			vpCalls++
			// 前置校验（第 1 读）返回 (1,1,1)；起发前最终复核（第 2 读）返回 (1,2,1) 模拟跨栅栏并发漂移！
			if tearOnFinalCheck && vpCalls >= 2 {
				return 1, 2, 1
			}
			return 1, 1, 1
		},
	})
	if err != nil {
		t.Fatalf("New Supervisor 失败: %v", err)
	}
	defer sup.Close()

	// 1. P0-05 反例 C：首次 STOP 返回 PARTIAL@1 -> 显式 ClearStop -> 启动 run_epoch=2 新实例 -> 重放原 STOP OpKey。
	//    严禁误杀 run_epoch=2 新实例！
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-succ", OpId: "start-succ-1",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-succ", SwarmId: "sw-succ", OwnerId: "alice", NodeId: "node-1",
			RunEpoch: 1, InstanceId: "inst-w-succ-1", Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent run_epoch=1 失败: %v", err)
	}
	stopKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-succ", OpId: "stop-succ-1"}
	stopEv := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch: 1, TargetSwarmId: "sw-succ", IssuedBy: "alice", Reason: "stop epoch 1",
		IssuedAt: timestamppb.New(time.Unix(1770000300, 0)),
	}
	r1, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, stopEv)
	if err != nil || r1.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL {
		t.Fatalf("首次 STOP 应返 PARTIAL@1，实际 r1=%+v err=%v", r1, err)
	}
	if err := runner.ClearStopScope(ctx, "swarm:sw-succ", 1); err != nil {
		t.Fatalf("ClearStopScope 失败: %v", err)
	}
	// P0-05：在 run_epoch=1 仍残留子进程 8888 未确认退出前，严禁覆盖启动 run_epoch=2！
	if _, _, earlyErr := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-succ", OpId: "start-succ-2-too-early",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-succ", SwarmId: "sw-succ", OwnerId: "alice", NodeId: "node-1",
			RunEpoch: 2, InstanceId: "inst-w-succ-2", Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); spi.ErrorCodeOf(earlyErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("P0-05 违背：旧代残留子进程未退出前不得启动新代，实际 %v", earlyErr)
	}
	// 旧代随后真实退出（FactProcExited -> DEAD），此时再合法启动 run_epoch=2。
	if err := runner.HandleDriverFact(ctx, "w-succ", spi.DriverFact{
		Offset: 10, Kind: spi.FactProcExited, InstanceID: "inst-w-succ-1", RunEpoch: 1, ConnEpoch: 1,
	}); err != nil {
		t.Fatalf("FactProcExited(run=1) 失败: %v", err)
	}
	drv.mu.Lock()
	drv.remainingPIDsOnClose = nil
	closeCountBeforeNew := len(drv.closeModes)
	drv.mu.Unlock()

	ag2, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-succ", OpId: "start-succ-2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-succ", SwarmId: "sw-succ", OwnerId: "alice", NodeId: "node-1",
			RunEpoch: 2, InstanceId: "inst-w-succ-2", Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent run_epoch=2 失败: %v", err)
	}

	// 同时发起一个新在途起发，再重放历史 PARTIAL STOP OpKey：既严禁误杀 run_epoch=2，也严禁误取消新在途起发！
	newLaunchCtx, newLaunch, err := runner.BeginOutboundLaunch(ctx, "node-1", "sw-succ", "w-succ", db.ControlGeneration(), "")
	if err != nil {
		t.Fatalf("BeginOutboundLaunch(解停后新起发) 失败: %v", err)
	}
	defer runner.EndOutboundLaunch(newLaunch)

	rReplay, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, stopEv)
	if err != nil || rReplay.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL || rReplay.GetStopEpoch() != 1 {
		t.Fatalf("历史 PARTIAL STOP 重放应如实保留历史 PARTIAL@1，实际 %+v err=%v", rReplay, err)
	}
	if newLaunchCtx.Err() != nil || newLaunch.Stopped() {
		t.Fatalf("P0-05 反例 C 违背：重放历史 STOP 严禁误取消解停后的新在途起发: err=%v stopped=%v", newLaunchCtx.Err(), newLaunch.Stopped())
	}
	drv.mu.Lock()
	closeCountAfterReplay := len(drv.closeModes)
	drv.mu.Unlock()
	if closeCountAfterReplay != closeCountBeforeNew {
		t.Fatalf("P0-05 反例 C 违背：重放历史 PARTIAL STOP 严禁调用 Close 误杀新实例，closeCalls %d -> %d", closeCountBeforeNew, closeCountAfterReplay)
	}
	recAfter, err := runner.GetAgent(ctx, "w-succ")
	if err != nil || recAfter.Agent.GetRunEpoch() != 2 || recAfter.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("P0-05 反例 C 违背：新实例 run_epoch=2 必须保持 WAITING 存活，实际 rec=%+v err=%v", recAfter, err)
	}

	// 2. P1-12：双读一致性快照栅栏检出读取中途 policy_rev 撕裂（1->2），拒绝派发且 0 次调驱动！
	reqDigest := sha256.Sum256([]byte("req-r5-tear"))
	optDigest := sha256.Sum256([]byte("opt-r5-tear"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: ag2.GetInstanceId(), RunEpoch: ag2.GetRunEpoch(),
		ConnEpoch: 1, NativeRequestId: "nr-r5-tear", RequestGeneration: 1,
		RequestDigest: reqDigest[:], OptionsDigest: optDigest[:], CardRev: 1,
	}
	if err := runner.HandleDriverFact(ctx, "w-succ", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, ExpiresAt: time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}
	vpMu.Lock()
	vpCalls = 0
	tearOnFinalCheck = true
	vpMu.Unlock()
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId: "card-r5-tear", CardRev: 2, OpenCardRev: 1,
		ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
		OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
		DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided(tear) 失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P1-12 违背：双读检出快照撕裂严禁调用 ForwardPermissionReply，实际 permCalls=%d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r5-tear", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("P1-12 快照撕裂应落 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}

	// 3. §8.3 共享收敛截止时间：3 个不退出的在途起发并行存在时，STOP 共享单个 400ms 预算（总耗时远低于 1s）且诚实返 PARTIAL！
	ctrlGen := db.ControlGeneration()
	var launches []*delivery.OutboundLaunch
	for i := 0; i < 3; i++ {
		_, l, lErr := runner.BeginOutboundLaunch(ctx, "node-1", "sw-budget", "w-b", ctrlGen, "")
		if lErr != nil {
			t.Fatalf("BeginOutboundLaunch #%d 失败: %v", i, lErr)
		}
		launches = append(launches, l)
	}
	defer func() {
		for _, l := range launches {
			runner.EndOutboundLaunch(l)
		}
	}()
	t0 := time.Now()
	bResp, err := sup.HandleEmergencyStopWithOpKey(ctx,
		&nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-budget", OpId: "stop-budget-1"},
		&nervv1.EmergencyStopIssuedEvent{StopEpoch: 1, TargetSwarmId: "sw-budget", IssuedBy: "alice", Reason: "budget", IssuedAt: timestamppb.New(time.Unix(1770000400, 0))},
	)
	elapsed := time.Since(t0)
	if err != nil || bResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL {
		t.Fatalf("未收敛多起发 STOP 应返 PARTIAL，实际 resp=%+v err=%v", bResp, err)
	}
	if elapsed > 700*time.Millisecond {
		t.Fatalf("§8.3 违背：3 个在途起发必须共享单个 400ms 截止预算，实际耗时 %v", elapsed)
	}
}

func TestRound6AuditRegressions_P0_05_CrossScopeStopAndUnknownEvidence(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	sup, runner, _, _ := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	// 1. P0-05 跨作用域 stop_epoch=1 碰撞回归：
	//    先停 swarm:sw-r6 得 STOPPED@1 -> 解停 -> 换代 run_epoch=2 启动同 agent w1 -> 以全新 OpKey 首次停 agent:w1（本地 stop_epoch 亦为 1）。
	//    必须派生全新 Close OpKey 真实关闭 run_epoch=2 实例，绝不可命中旧缓存回执！
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r6", OpId: "start-r6-1",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w1", SwarmId: "sw-r6", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-r1", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent(run=1) 失败: %v", err)
	}

	r1, err := sup.HandleEmergencyStopWithOpKey(ctx,
		&nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r6", OpId: "stop-swarm-1"},
		&nervv1.EmergencyStopIssuedEvent{TargetSwarmId: "sw-r6", IssuedBy: "alice", Reason: "stop run 1"},
	)
	if err != nil || r1.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED || r1.GetStopEpoch() != 1 {
		t.Fatalf("首次 Swarm STOP 应返 STOPPED@1，实际 resp=%+v err=%v", r1, err)
	}
	if r1.GetResult().GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("STOPPED 应具备 L4 EFFECT_CONFIRMED，实际 %v", r1.GetResult().GetReceipt().GetEvidenceLevel())
	}

	if err := runner.ClearStopScope(ctx, "swarm:sw-r6", 1); err != nil {
		t.Fatalf("ClearStopScope 失败: %v", err)
	}
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r6", OpId: "start-r6-2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w1", SwarmId: "sw-r6", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-r2", RunEpoch: 2,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent(run=2) 失败: %v", err)
	}

	// 新作用域 agent:w1 首次停止（本地 stop_epoch 同样为 1！）
	r2, err := sup.HandleEmergencyStopWithOpKey(ctx,
		&nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w1", OpId: "stop-agent-run2"},
		&nervv1.EmergencyStopIssuedEvent{TargetAgentId: "w1", IssuedBy: "alice", Reason: "stop run 2"},
	)
	if err != nil || r2.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED || r2.GetStopEpoch() != 1 {
		t.Fatalf("二次 Agent STOP 应真实关闭 run=2 并返 STOPPED@1，实际 resp=%+v err=%v", r2, err)
	}
	drv.mu.Lock()
	closeCount := len(drv.closeHandles)
	var h1, h2 spi.Handle
	var k1, k2 *nervv1.OpKey
	if closeCount >= 2 {
		h1, h2 = drv.closeHandles[0], drv.closeHandles[1]
		k1, k2 = drv.closeOpKeys[0], drv.closeOpKeys[1]
	}
	drv.mu.Unlock()
	if closeCount != 2 || h1.InstanceID != "inst-r1" || h2.InstanceID != "inst-r2" || h2.RunEpoch != 2 {
		t.Fatalf("P0-05 违背：跨作用域 stop_epoch=1 必须真实调用驱动关闭 run=2，实际 closeCount=%d h1=%+v h2=%+v", closeCount, h1, h2)
	}
	if proto.Equal(k1, k2) {
		t.Fatalf("P0-05 违背：跨作用域/跨实例内部 Close OpKey 发生碰撞: %+v", k1)
	}
	rec, err := runner.GetAgent(ctx, "w1")
	if err != nil || rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("run=2 应已确认 DEAD，实际 rec=%+v err=%v", rec, err)
	}

	// 2. P0-05 反例 B（控制连接抢占 Close 返 UNKNOWN）：
	//    顶层 OpResult 绝不伪造双 L4/ACCEPTED，且 Agent 绝不标 DEAD！
	if err := runner.ClearStopScope(ctx, "agent:w1", 1); err != nil {
		t.Fatalf("ClearStopScope(agent:w1) 失败: %v", err)
	}
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r6", OpId: "start-r6-3",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w1", SwarmId: "sw-r6", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-r3", RunEpoch: 3,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent(run=3) 失败: %v", err)
	}
	drv.mu.Lock()
	drv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	drv.mu.Unlock()

	unkStopKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w1", OpId: "stop-agent-run3-unk"}
	unkEv := &nervv1.EmergencyStopIssuedEvent{TargetAgentId: "w1", IssuedBy: "alice", Reason: "preempted"}
	r3, err := sup.HandleEmergencyStopWithOpKey(ctx, unkStopKey, unkEv)
	if err != nil {
		t.Fatalf("HandleEmergencyStopWithOpKey(UNKNOWN) 不应返 Go error: %v", err)
	}
	if r3.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN {
		t.Fatalf("P0-05 违背：控制抢占应返 STOP_PHASE_UNKNOWN，实际 %v", r3.GetOverallPhase())
	}
	if r3.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("P0-05 违背：STOP_PHASE_UNKNOWN 顶层 OpResult.Status 必须为 UNKNOWN，实际 %v", r3.GetResult().GetStatus())
	}
	if r3.GetResult().GetReceipt().GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED ||
		r3.GetResult().GetReceipt().GetEffectEvidence().GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("P0-05 违背：STOP_PHASE_UNKNOWN 严禁伪造 L4 EFFECT_CONFIRMED，实际 receipt=%v effect=%v",
			r3.GetResult().GetReceipt().GetEvidenceLevel(), r3.GetResult().GetReceipt().GetEffectEvidence().GetEvidenceLevel())
	}
	rec3, _ := runner.GetAgent(ctx, "w1")
	if rec3.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("P0-05 违背：Close 返回 UNKNOWN 时 Agent 严禁标 DEAD，实际 %v", rec3.Agent.GetRuntimeState())
	}
	// 同键重试仍不得漂白为 L4，且在残留 PID 场景下 PARTIAL 也严格低于 L4。
	r3Retry, err := sup.HandleEmergencyStopWithOpKey(ctx, unkStopKey, unkEv)
	if err != nil || r3Retry.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN ||
		r3Retry.GetResult().GetReceipt().GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("同键重试仍应保持 UNKNOWN 且非 L4，实际 resp=%+v err=%v", r3Retry, err)
	}

	drv.mu.Lock()
	drv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	drv.remainingPIDsOnClose = []int32{9988}
	drv.mu.Unlock()
	r3Partial, err := sup.HandleEmergencyStopWithOpKey(ctx, unkStopKey, unkEv)
	if err != nil || r3Partial.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_PARTIAL {
		t.Fatalf("残留 PID 重试应返 PARTIAL，实际 resp=%+v err=%v", r3Partial, err)
	}
	if r3Partial.GetResult().GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED ||
		r3Partial.GetResult().GetReceipt().GetEffectEvidence().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED {
		t.Fatalf("P0-05 违背：PARTIAL 必须仅授 L3 DELIVERED 严禁双 L4，实际 receipt=%v effect=%v",
			r3Partial.GetResult().GetReceipt().GetEvidenceLevel(), r3Partial.GetResult().GetReceipt().GetEffectEvidence().GetEvidenceLevel())
	}
}

func TestRound6AuditRegressions_P0_04_And_P1_12_FinalReadCloseAndVersionFence(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	entered4th := make(chan struct{}, 1)
	release4th := make(chan struct{})
	var callCount int
	var mu sync.Mutex
	ignoreCtx := false

	vp := func(vCtx context.Context, _ string) (uint64, uint64, uint64) {
		mu.Lock()
		callCount++
		n := callCount
		ign := ignoreCtx
		mu.Unlock()
		if n == 2 {
			select {
			case entered4th <- struct{}{}:
			default:
			}
			if ign {
				<-release4th
			} else {
				select {
				case <-release4th:
				case <-vCtx.Done():
					return ^uint64(0), ^uint64(0), ^uint64(0)
				}
			}
		}
		return 1, 1, 1
	}

	sup, runner, db, _ := setupSupervisorEnv(t, drv, nil, 10)
	sup.versionProvider = vp
	defer sup.Close()
	defer runner.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "swarm:sw-r6-p", OpId: "start-p",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-p", SwarmId: "sw-r6-p", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-p", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	reqDigest := sha256.Sum256([]byte("r6-perm"))
	optDigest := sha256.Sum256([]byte("r6-opts"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: "inst-p",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "nr-r6-1", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	if err := runner.HandleDriverFact(ctx, "w-p", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, ExpiresAt: time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	// 1. P0-04：在末次（第 4 次）VersionProvider 读取暂停期间直接调 db.CloseAdmissionErr(ctx)，
	//    同步关闸钩子必须即时取消 opCtx 打断读取并收敛，严禁发出任何 ForwardPermissionReply！
	done1 := make(chan error, 1)
	go func() {
		done1 <- sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-r6-close-1", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()
	<-entered4th
	if err := db.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("可取消读取下 CloseAdmissionErr 应同步收敛并返回 nil，实际 %v", err)
	}
	if err := <-done1; err != nil {
		t.Fatalf("HandleCardDecided(close-1) 返回错误: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P0-04 违背：关闸后严禁调用 ForwardPermissionReply，实际 permCalls=%d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r6-close-1", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("关闸中止的卡片应落 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}

	// 2. P0-04 兜底：即便外部 VersionProvider 忽略 opCtx 取消，Runner.CloseAdmission 超时必须返回明确非 nil 错误，
	//    且放行后 VerifyLaunchActive 仍拦截在写帧之前，permCalls 保持 0！
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-r6-p", DesiredState: "running"},
			{ScopeKey: "agent:w-p", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}
	mu.Lock()
	callCount = 0
	ignoreCtx = true
	mu.Unlock()
	done2 := make(chan error, 1)
	go func() {
		done2 <- sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-r6-close-2", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()
	<-entered4th
	shortCtx, shortCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	closeErr := runner.CloseAdmission(shortCtx)
	shortCancel()
	if closeErr == nil {
		t.Fatalf("P0-04 违背：在途权限派发未在 80ms 内收敛时 Runner.CloseAdmission 必须返回非 nil 错误！")
	}
	close(release4th)
	if err := <-done2; err != nil {
		t.Fatalf("HandleCardDecided(close-2) 返回错误: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P0-04 违背：放行后 VerifyLaunchActive 必须阻断写帧，实际 permCalls=%d", drv.permCalls)
	}

	// 3. P1-12：在第 4 次读取期间经 ObserveAuthorityVersions 推送 policy_rev=2，必须即时打断并拒发！
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-r6-p", DesiredState: "running"},
			{ScopeKey: "agent:w-p", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission #2 失败: %v", err)
	}
	release4th = make(chan struct{})
	mu.Lock()
	callCount = 0
	ignoreCtx = false
	mu.Unlock()
	done3 := make(chan error, 1)
	go func() {
		done3 <- sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-r6-pol-3", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "deny", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		})
	}()
	<-entered4th
	runner.ObserveAuthorityVersions("w-p", 1, 2, 1)
	if err := <-done3; err != nil {
		t.Fatalf("HandleCardDecided(pol-3) 返回错误: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("P1-12 违背：第 4 次读取期间策略升版后严禁调用驱动，实际 permCalls=%d", drv.permCalls)
	}
	if saved, ok, _, _ := runner.LoadCardResult(ctx, "card-r6-pol-3", 2); !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("P1-12 策略升版后应落 CARD_STATE_STALE，实际 %+v ok=%v", saved, ok)
	}
}

func TestRound6AuditRegressions_NEW_P1_04_ContradictoryL3DeliveryStageRejected(t *testing.T) {
	wantKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "card:c-stage", OpId: "card-dispatch-c-stage-r2"}
	for _, stage := range []string{"holder_written", "driver_accepted", "offered"} {
		res := &nervv1.OpResult{
			Key:    wantKey,
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Receipt: &nervv1.Receipt{
				OpKey:         wantKey,
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				EffectEvidence: &nervv1.EffectEvidence{
					EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
					DeliveryStage: stage,
				},
			},
		}
		out, st, code, _ := classifyPermissionOpResult(wantKey, res)
		if out != localstore.DispatchUnknown || st != nervv1.CardState_CARD_STATE_UNKNOWN || code != nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN {
			t.Fatalf("NEW-P1-04 违背：双 L4 但 DeliveryStage=%q 必须拒收并落 UNKNOWN，实际 out=%s st=%v code=%v", stage, out, st, code)
		}
	}
	// 合法 native_permission_ack + 双 L4 + 双键匹配必须正常升格 APPLIED。
	okRes := &nervv1.OpResult{
		Key:    wantKey,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         wantKey,
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				DeliveryStage: "native_permission_ack",
			},
		},
	}
	if out, st, _, _ := classifyPermissionOpResult(wantKey, okRes); out != localstore.DispatchApplied || st != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("合法双 L4 + native_permission_ack 应升格 APPLIED，实际 out=%s st=%v", out, st)
	}
}

func TestRound7AuditRegressions_P0_05_CrossKindStopKeyAndMissingCloseReport(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	sup, runner, _, _ := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	// 1. 预占 Supervisor 将要派生的内部 Close OpKey 作为 StartAgent 的 startKey（复现 r7_stop_test.go crossKind）：
	//    STOP 绝不可命中 start 回执返回假 STOPPED/L4，必须切内部唯一键真实调用驱动关闭并使 Agent 转 DEAD！
	stopKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-ck", OpId: "stop-ck-1"}
	dummyRec := &delivery.AgentRecord{
		Agent:  &nervv1.Agent{AgentId: "w-ck", InstanceId: "r7a", RunEpoch: 1},
		Handle: spi.Handle{ControlRev: 1, ConnEpoch: 1},
	}
	predictedCloseKey := sup.deriveStopChildOpKey(stopKey, "agent:w-ck", 1, dummyRec, "close", "")
	if _, _, err := runner.StartAgent(ctx, predictedCloseKey, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-ck", SwarmId: "sw-ck", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7a", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent(predictedCloseKey) 失败: %v", err)
	}

	// 同时验证若直接把 startKey 传给 EmergencyStop 也必须硬拒 IDEMPOTENCY_CONFLICT，绝不把 start 回执当 STOP。
	if _, crossStopErr := sup.HandleEmergencyStopWithOpKey(ctx, predictedCloseKey, &nervv1.EmergencyStopIssuedEvent{
		TargetAgentId: "w-ck", IssuedBy: "alice", Reason: "cross-kind caller key",
	}); spi.ErrorCodeOf(crossStopErr) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P0-05 违背：将 start OpKey 传给 EmergencyStop 必须返 IDEMPOTENCY_CONFLICT，实际 %v", crossStopErr)
	}

	resp, err := sup.HandleEmergencyStopWithOpKey(ctx, stopKey, &nervv1.EmergencyStopIssuedEvent{
		TargetAgentId: "w-ck", IssuedBy: "alice", Reason: "stop with polluted derived key",
	})
	if err != nil || resp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("派生键被 start 预占时 STOP 应避让并真实终止，实际 resp=%+v err=%v", resp, err)
	}
	drv.mu.Lock()
	nClose := len(drv.closeHandles)
	drv.mu.Unlock()
	if nClose != 1 {
		t.Fatalf("P0-05 违背：STOP 必须真实调用 driver.Close 一次而非命中 start 缓存，实际 nClose=%d", nClose)
	}
	if rec, _ := runner.GetAgent(ctx, "w-ck"); rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("真实 Close 后 w-ck 应为 DEAD，实际 %v", rec.Agent.GetRuntimeState())
	}

	// 2. driver.Close 缺失 CloseReport 时，即使双 L4 也必须判 STOP_PHASE_UNKNOWN + L1 COMMITTED，严禁伪造 STOPPED/L4 或标 DEAD！
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-norep", OpId: "start-norep",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-norep", SwarmId: "sw-norep", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7n", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent(w-norep) 失败: %v", err)
	}
	drv.mu.Lock()
	drv.closeOmitReport = true
	drv.mu.Unlock()
	noRepResp, err := sup.HandleEmergencyStopWithOpKey(ctx,
		&nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-norep", OpId: "stop-norep"},
		&nervv1.EmergencyStopIssuedEvent{TargetAgentId: "w-norep", IssuedBy: "alice", Reason: "missing report"},
	)
	if err != nil {
		t.Fatalf("HandleEmergencyStopWithOpKey(missing report) 返回错误: %v", err)
	}
	if noRepResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_UNKNOWN ||
		noRepResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN ||
		noRepResp.GetResult().GetReceipt().GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("P0-05 违背：缺失 CloseReport 时 STOP 必须返 UNKNOWN 且非 L4，实际 resp=%+v", noRepResp)
	}
	if rec, _ := runner.GetAgent(ctx, "w-norep"); rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("P0-05 违背：缺失 CloseReport 时严禁标 DEAD，实际 %v", rec.Agent.GetRuntimeState())
	}
}

func TestG26_AnswerQuestionForwardsAnswerTextToDriver(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	sup, runner, _, _ := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-q", OpId: "start-q",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-q", SwarmId: "sw-q", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-q", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	reqDigest := sha256.Sum256([]byte("question-req"))
	optDigest := sha256.Sum256([]byte("question-opts"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: "inst-q",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "nr-q-1", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	if err := runner.HandleDriverFact(ctx, "w-q", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-q", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
			Summary:    "是否保留向后兼容？",
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending(QUESTION) 失败: %v", err)
	}

	wantAnswer := "采用方案 B 并保留向后兼容"
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:       "card-q-1",
		CardRev:      2,
		OpenCardRev:  1,
		OwnerId:      "alice",
		TargetNodeId: "node-1",
		RequestKey:   rk,
		AnswerText:   wantAnswer,
		ExpiresAt:    timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided(AnswerQuestion) 失败: %v", err)
	}

	drv.mu.Lock()
	gotDec := drv.lastPermDecision
	calls := drv.permCalls
	drv.mu.Unlock()
	if calls != 1 || gotDec.AnswerText != wantAnswer || gotDec.OptionID != "" {
		t.Fatalf("G-26 违背：ForwardPermissionReply 必须完整透传 AnswerText，实际 calls=%d decision=%+v", calls, gotDec)
	}
	saved, ok, _, err := runner.LoadCardResult(ctx, "card-q-1", 2)
	if err != nil || !ok || saved.GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("AnswerQuestion 回送后应落 CARD_STATE_APPLIED，实际 %+v ok=%v err=%v", saved, ok, err)
	}
	rec, _ := runner.GetAgent(ctx, "w-q")
	if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED {
		t.Fatalf("AnswerQuestion 生效后 Agent 应脱离 BLOCKED(awaiting_human)，实际 %v", rec.Agent.GetRuntimeState())
	}
}

func TestS2P105_AnswerQuestionControlEnvelopeAndCardResultDispatchKey(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	sup, runner, _, bus := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-q2", OpId: "start-q2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-q2", SwarmId: "sw-q2", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-q2", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-q2", spi.DriverFact{
		Offset: 1, Kind: spi.FactTurnOpened, InstanceID: "inst-q2", RunEpoch: 1, ConnEpoch: 1, TurnID: "turn-q2",
	}); err != nil {
		t.Fatalf("FactTurnOpened 失败: %v", err)
	}

	reqDigest := sha256.Sum256([]byte("question-req-2"))
	optDigest := sha256.Sum256([]byte("question-opts-2"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-1", InstanceId: "inst-q2",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "nr-q-2", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	if err := runner.HandleDriverFact(ctx, "w-q2", spi.DriverFact{
		Offset: 2, Kind: spi.FactNativeRequestPending, InstanceID: "inst-q2", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
			Summary:    "请选择部署策略",
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending(QUESTION) 失败: %v", err)
	}
	recBlocked, err := runner.GetAgent(ctx, "w-q2")
	if err != nil || recBlocked.Agent.GetBlockedKind() != nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		t.Fatalf("原生提问挂起后 BlockedKind 必须为 BLOCKED_KIND_QUESTION，实际 %+v err=%v", recBlocked.Agent.GetBlockedKind(), err)
	}

	// 1. 验证 card.open 完整透传 BLOCKED_KIND_QUESTION。
	if err := sup.ReportNativeRequestOpenWithOptions(ctx, &nervv1.CardOpenedEvent{
		CardId:       "card-q-2",
		CardRev:      1,
		Kind:         nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
		OwnerId:      "alice",
		TargetNodeId: "node-1",
		RequestKey:   rk,
	}, nil); err != nil {
		t.Fatalf("ReportNativeRequestOpenWithOptions 失败: %v", err)
	}

	// 2. 模拟 Hub AnswerQuestion 发出的 ControlBus 信封（DecisionOptionId="answer_text" + AnswerText + SESSION_ONLY）。
	wantAnswer := "先灰度发布 10% 观察 15 分钟"
	decidedEv := &nervv1.CardDecidedEvent{
		CardId:           "card-q-2",
		CardRev:          2,
		OpenCardRev:      1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "answer_text",
		AnswerText:       wantAnswer,
		VerifiedPresence: nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}
	rawEv, err := proto.Marshal(decidedEv)
	if err != nil {
		t.Fatalf("Marshal CardDecidedEvent 失败: %v", err)
	}
	if err := sup.HandleControlEnvelope(ctx, &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     "hub-alice",
		PayloadType:     PayloadTypeCardDecided,
		Payload:         rawEv,
	}); err != nil {
		t.Fatalf("HandleControlEnvelope(CardDecidedEvent) 失败: %v", err)
	}

	// 3. 核验驱动收到精确 OptionID="answer_text" + AnswerText。
	drv.mu.Lock()
	gotDec := drv.lastPermDecision
	calls := drv.permCalls
	drv.mu.Unlock()
	if calls != 1 || gotDec.OptionID != "answer_text" || gotDec.AnswerText != wantAnswer {
		t.Fatalf("S2-P1-05 违背：驱动必须收到 answer_text 与自由文本，实际 calls=%d decision=%+v", calls, gotDec)
	}

	// 4. 核验上报至 ControlBus 的 card.result 携带确定性 DispatchOpKey 与 CARD_STATE_APPLIED。
	wantDispatchKey := CardDispatchOpKey("hub-alice", "node-1", "card-q-2", 2)
	results := bus.cardResults()
	if len(results) != 1 {
		t.Fatalf("预期上报 1 条 card.result，实际 %d", len(results))
	}
	resEv := results[0]
	if resEv.GetCardId() != "card-q-2" || resEv.GetCardRev() != 2 || resEv.GetNodeId() != "node-1" ||
		resEv.GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("card.result 状态不符: %+v", resEv)
	}
	if !proto.Equal(resEv.GetDispatchOpKey(), wantDispatchKey) {
		t.Fatalf("S2-P1-05 违背：card.result DispatchOpKey 不匹配，want=%+v got=%+v", wantDispatchKey, resEv.GetDispatchOpKey())
	}

	// 5. 核验本地挂起请求已清除，且 Agent 恢复 WORKING。
	pendingReqs, err := runner.ListPendingRequestEntries(ctx, "w-q2")
	if err != nil || len(pendingReqs) != 0 {
		t.Fatalf("AnswerQuestion 应用后应清空本地挂起请求，实际 len=%d err=%v", len(pendingReqs), err)
	}
	recAfter, err := runner.GetAgent(ctx, "w-q2")
	if err != nil || recAfter.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WORKING ||
		recAfter.Agent.GetBlockedKind() != nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED {
		t.Fatalf("AnswerQuestion 应用后 Agent 应恢复 WORKING，实际 state=%v blocked=%v err=%v",
			recAfter.Agent.GetRuntimeState(), recAfter.Agent.GetBlockedKind(), err)
	}
}

func TestS1P102_SupervisorStopAlignsIncomingEpochAfterMissedDelivery(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, db, _ := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	// 1. 复现 Round 3 时间线：late@1 延迟未达，newer@2 先行到达 → local=stopped@2 → resume@2 → local=running@2。
	resp2, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    2,
		TargetNodeId: "node-1",
		IssuedBy:     "alice",
		Reason:       "newer-2",
		IssuedAt:     timestamppb.New(time.Unix(1770001000, 0)),
	})
	if err != nil || resp2.GetStopEpoch() != 2 {
		t.Fatalf("newer-2 期望 stop_epoch=2，实际 resp=%+v err=%v", resp2, err)
	}
	if err := runner.ClearStopScope(ctx, "node:node-1", 2); err != nil {
		t.Fatalf("解停 epoch=2 失败: %v", err)
	}

	// 解停后新启一个活跃 Agent，验证晚到 late@1 绝不误杀在跑实例或抬高本地 stop_epoch！
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-post-resume", OpId: "start-post-resume",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-post-resume", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", InstanceId: "inst-pr", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("解停后启动 Agent 失败: %v", err)
	}

	// 2. 经 ControlBus 补发晚到的 late@1：必须被幂等忽略，local 仍保持 running@2，新启 Agent 零受影响！
	latePayload, _ := proto.Marshal(&nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    1,
		TargetNodeId: "node-1",
		IssuedBy:     "alice",
		Reason:       "late-1",
		IssuedAt:     timestamppb.New(time.Unix(1770000990, 0)),
	})
	if err := sup.HandleControlEnvelope(ctx, &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     "hub-alice",
		PayloadType:     PayloadTypeEmergencyStop,
		Payload:         latePayload,
	}); err != nil {
		t.Fatalf("处理晚到 late@1 广播信封失败: %v", err)
	}
	stAfterLate, ok, err := db.GetStopState(ctx, "node:node-1")
	if err != nil || !ok || stAfterLate.StopEpoch != 2 || stAfterLate.DesiredState != "running" {
		t.Fatalf("S1-P1-02 违背：晚到 late@1 严禁改写或抬高本地锁，期望 running@2，实际 %+v ok=%v err=%v", stAfterLate, ok, err)
	}
	recAfterLate, err := runner.GetAgent(ctx, "w-post-resume")
	if err != nil || recAfterLate.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("晚到 late@1 严禁停掉解停后新启 Agent，实际 state=%v err=%v", recAfterLate.Agent.GetRuntimeState(), err)
	}

	// 3. 随后 third@3 到达：精确对齐 stopped@3，按 Hub 回执 epoch=3 解停成功（绝不报 EXPECTED_REV_MISMATCH）！
	resp3, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    3,
		TargetNodeId: "node-1",
		IssuedBy:     "alice",
		Reason:       "third-3",
		IssuedAt:     timestamppb.New(time.Unix(1770001010, 0)),
	})
	if err != nil || resp3.GetStopEpoch() != 3 {
		t.Fatalf("third-3 期望 stop_epoch=3，实际 resp=%+v err=%v", resp3, err)
	}
	st3, ok, err := db.GetStopState(ctx, "node:node-1")
	if err != nil || !ok || st3.StopEpoch != 3 || st3.DesiredState != "stopped" {
		t.Fatalf("本地 STOP 锁期望 stopped@3，实际 %+v ok=%v err=%v", st3, ok, err)
	}
	if err := runner.ClearStopScope(ctx, "node:node-1", 3); err != nil {
		t.Fatalf("按 Hub 回执 epoch=3 解停必须成功，实际 err=%v", err)
	}

	// 4. 跳代对齐：epoch=4 投递丢失后直接收到 epoch=5 → 精确对齐 stopped@5 并解停成功！
	resp5, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    5,
		TargetNodeId: "node-1",
		IssuedBy:     "alice",
		Reason:       "skip-4-to-5",
		IssuedAt:     timestamppb.New(time.Unix(1770001020, 0)),
	})
	if err != nil || resp5.GetStopEpoch() != 5 {
		t.Fatalf("跳代 epoch=5 期望 stop_epoch=5，实际 resp=%+v err=%v", resp5, err)
	}
	if err := runner.ClearStopScope(ctx, "node:node-1", 5); err != nil {
		t.Fatalf("按 Hub 回执 epoch=5 解停必须成功，实际 err=%v", err)
	}

	// 5. 本地无代次急停（StopEpoch=0）继续严格单调递增至 6。
	resp6, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    0,
		TargetNodeId: "node-1",
		IssuedBy:     "alice",
		Reason:       "local-0",
		IssuedAt:     timestamppb.New(time.Unix(1770001030, 0)),
	})
	if err != nil || resp6.GetStopEpoch() != 6 {
		t.Fatalf("本地 StopEpoch=0 必须单调递增至 6，实际 resp=%+v err=%v", resp6, err)
	}
}

func TestR3P001_ForeignNodeDirectStopRejectedWhileBroadcastIgnored(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, db, _ := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	foreignEv := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:    1,
		TargetNodeId: "worker-node-d",
		IssuedBy:     "alice",
		Reason:       "stop-other-node",
		IssuedAt:     timestamppb.New(time.Unix(1770002000, 0)),
	}
	opKey := &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "node:worker-node-d", OpId: "stop-d-via-c",
	}

	// 1. 直调 HandleEmergencyStopWithOpKey / HandleEmergencyStop 指向非本节点：必须显式报错拒绝，绝不返回假 STOPPED！
	if resp, err := sup.HandleEmergencyStopWithOpKey(ctx, opKey, foreignEv); err == nil || spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("R3-P0-01 违背：直调跨节点 HandleEmergencyStopWithOpKey 必须返 INVALID_SCOPE_REF，实际 resp=%+v err=%v", resp, err)
	}
	if resp, err := sup.HandleEmergencyStop(ctx, foreignEv); err == nil || spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("R3-P0-01 违背：直调跨节点 HandleEmergencyStop 必须返 INVALID_SCOPE_REF，实际 resp=%+v err=%v", resp, err)
	}

	// 2. ControlBus 广播通道收到指向其他节点的 STOP：本节点无害忽略（err==nil），且绝不误在本机落锁或抬高本机 stop_epoch！
	rawForeign, _ := proto.Marshal(foreignEv)
	if err := sup.HandleControlEnvelope(ctx, &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     "hub-alice",
		PayloadType:     PayloadTypeEmergencyStop,
		Payload:         rawForeign,
	}); err != nil {
		t.Fatalf("ControlBus 广播收到其他节点 STOP 应无害忽略，实际 err=%v", err)
	}
	if _, ok, err := db.GetStopState(ctx, "node:node-1"); err != nil || ok {
		t.Fatalf("其他节点 STOP 广播绝不可在本节点落锁，实际 ok=%v err=%v", ok, err)
	}
	if _, ok, err := db.GetStopState(ctx, "node:worker-node-d"); err != nil || ok {
		t.Fatalf("其他节点 STOP 广播绝不可在本节点写入他节点锁，实际 ok=%v err=%v", ok, err)
	}
}

func TestR2P201_ConcurrentPublishAndReconcileSingleFlight(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, _, bus := setupSupervisorEnv(t, drv, nil, 10)
	defer sup.Close()
	defer runner.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-r2", OpId: "start-r2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r2", SwarmId: "sw-r2", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", InstanceId: "inst-r2", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	rk := makeValidRequestKey("inst-r2", 1, 1, 1)
	if err := runner.HandleDriverFact(ctx, "w-r2", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-r2", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "concurrent report dedup",
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	// 先制造一次发布失败，使终态 APPLIED 落盘但 reported=false。
	bus.mu.Lock()
	bus.publishErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "transient publish fail")
	bus.mu.Unlock()
	decidedEv := &nervv1.CardDecidedEvent{
		CardId:           "card-r2-dedup",
		CardRev:          1,
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}
	if err := sup.HandleCardDecided(ctx, decidedEv); err == nil {
		t.Fatalf("模拟发布失败时 HandleCardDecided 应返回错误")
	}

	// 恢复总线并人为拉长发布耗时，同时并发触发 4 个 ReconcileOnStartup + 4 个 HandleCardDecided 重投：
	// 单飞槽位必须确保仅发布精确 1 条 APPLIED 回执，且绝不二次调用驱动！
	bus.mu.Lock()
	bus.publishErr = nil
	bus.publishDelay = 15 * time.Millisecond
	bus.mu.Unlock()

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			errCh <- sup.ReconcileOnStartup(ctx)
		}()
		go func() {
			defer wg.Done()
			errCh <- sup.HandleCardDecided(ctx, decidedEv)
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("并发补发不应失败: %v", err)
		}
	}

	if drv.permCalls != 1 {
		t.Fatalf("并发补发严禁二次执行 ForwardPermissionReply，实际 permCalls=%d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("R2-P2-01 违背：并发补发与实时回送仅允许发布 1 条 APPLIED 回执，实际 %d 条: %+v", len(res), res)
	}
}

func TestCardOpenAndDecideRejectFailClosedSentinelVersions(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("sdk")
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     reg,
		ControlBus:  bus,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			return ^uint64(0), ^uint64(0), ^uint64(0)
		},
	})
	if err != nil {
		t.Fatalf("New Supervisor 失败: %v", err)
	}
	defer sup.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-sent", OpId: "start-sent",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-sent", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-sent", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	rk := makeValidRequestKey("inst-sent", 1, 1, 1)
	if err := runner.HandleDriverFact(ctx, "w-sent", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-sent", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "sentinel test",
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}

	// 1. ReportNativeRequestOpenWithOptions 必须硬拒携带 ^uint64(0) 的毒卡，绝不写入 ControlBus！
	if err := sup.ReportNativeRequestOpenWithOptions(ctx, &nervv1.CardOpenedEvent{
		CardId:       "card-poison",
		CardRev:      1,
		Kind:         nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		OwnerId:      "alice",
		TargetNodeId: "node-1",
		RequestKey:   rk,
		ResourceRev:  ^uint64(0),
		PolicyRev:    1,
		PairingEpoch: 1,
	}, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
		t.Fatalf("#307 违背：携带 ^uint64(0) 的 card.open 必须返 HOME_UNAVAILABLE，实际 err=%v", err)
	}
	bus.mu.Lock()
	pubCount := len(bus.published)
	bus.mu.Unlock()
	if pubCount != 0 {
		t.Fatalf("毒卡被拒后 ControlBus 必须零发布，实际 %d", pubCount)
	}

	// 2. 即使卡片与 VersionProvider 同时出现 ^uint64(0)，validateCardBinding 亦必须拒收 STALE（0 次驱动调用）！
	if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
		CardId:           "card-poison",
		CardRev:          2,
		OpenCardRev:      1,
		ResourceRev:      ^uint64(0),
		PolicyRev:        ^uint64(0),
		PairingEpoch:     ^uint64(0),
		OwnerId:          "alice",
		TargetNodeId:     "node-1",
		RequestKey:       rk,
		DecisionOptionId: "allow_once",
		ExpiresAt:        timestamppb.New(time.Now().Add(5 * time.Minute)),
	}); err != nil {
		t.Fatalf("HandleCardDecided 失败: %v", err)
	}
	if drv.permCalls != 0 {
		t.Fatalf("#307 违背：^uint64(0) 与 ^uint64(0) 绝不可误相等放行，实际 permCalls=%d", drv.permCalls)
	}
	if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("哨兵版本卡片必须落 CARD_STATE_STALE，实际 %+v", res)
	}
}

func TestCardDecidedTransientFailClosedRetriesAndReducesVersionReads(t *testing.T) {
	ctx := context.Background()

	newEnv := func(t *testing.T, vp VersionProvider, auth DispatchAuthorizer) (*Supervisor, *delivery.Runner, *localstore.LocalStateDB, *supMockDriver, *mockControlBus, *nervv1.RequestKey) {
		t.Helper()
		dir := t.TempDir()
		db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
			Path:       filepath.Join(dir, "local-state.db"),
			Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
			Migrations: delivery.Migrations(),
		})
		if err != nil {
			t.Fatalf("OpenLocalState 失败: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		drv := newSupMockDriver("sdk")
		reg := &supRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
		runner, err := delivery.NewRunner(delivery.Config{
			NodeID: "node-1", AuthorityID: "hub-alice", Store: db, Drivers: reg,
		})
		if err != nil {
			t.Fatalf("NewRunner 失败: %v", err)
		}
		t.Cleanup(func() { _ = runner.Close() })

		bus := &mockControlBus{}
		sup, err := New(Config{
			NodeID:            "node-1",
			AuthorityID:       "hub-alice",
			Store:             db,
			Runner:            runner,
			Drivers:           reg,
			ControlBus:        bus,
			VersionProvider:   vp,
			AuthorizeDispatch: auth,
		})
		if err != nil {
			t.Fatalf("New Supervisor 失败: %v", err)
		}
		t.Cleanup(func() { _ = sup.Close() })

		if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-323", OpId: "start-323",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-323", SwarmId: "sw-323", OwnerId: "alice", NodeId: "node-1",
				Harness: "sdk", InstanceId: "inst-323", RunEpoch: 1,
				Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		}); err != nil {
			t.Fatalf("StartAgent 失败: %v", err)
		}
		rk := makeValidRequestKey("inst-323", 1, 1, 1)
		if err := runner.HandleDriverFact(ctx, "w-323", spi.DriverFact{
			Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-323", RunEpoch: 1, ConnEpoch: 1,
			PendingRequest: &spi.PendingNativeRequest{
				RequestKey: rk,
				Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary:    "wan-323",
				ExpiresAt:  time.Now().Add(5 * time.Minute),
			},
		}); err != nil {
			t.Fatalf("FactNativeRequestPending 失败: %v", err)
		}
		return sup, runner, db, drv, bus, rk
	}

	// 1. 装配 AuthorizeDispatch 时单张正常 card.decided 仅触发 1 次 VersionProvider + 1 次 AuthorizeDispatch（共 2 次权威读，绝非 5 次！）。
	t.Run("ProductionTwoReadBudget", func(t *testing.T) {
		var vpCalls, authCalls int
		sup, _, _, drv, bus, rk := newEnv(t,
			func(context.Context, string) (uint64, uint64, uint64) {
				vpCalls++
				return 1, 1, 1
			},
			func(context.Context, *nervv1.CardDecidedEvent) (func(), error) {
				authCalls++
				return func() {}, nil
			},
		)
		if err := sup.HandleCardDecided(ctx, &nervv1.CardDecidedEvent{
			CardId: "card-budget", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "allow_once", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		}); err != nil {
			t.Fatalf("HandleCardDecided 失败: %v", err)
		}
		if vpCalls != 1 || authCalls != 1 {
			t.Fatalf("#323 违背：生产路径单张卡权威读应严格为 vp=1 + auth=1，实际 vp=%d auth=%d", vpCalls, authCalls)
		}
		if drv.permCalls != 1 || len(bus.cardResults()) != 1 || bus.cardResults()[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
			t.Fatalf("期望 APPLIED 且 permCalls=1，实际 permCalls=%d results=%+v", drv.permCalls, bus.cardResults())
		}
	})

	// 2. #323：有效卡在首读或二读遇瞬态 ^uint64(0) 时必须返回 HOME_UNAVAILABLE（不落 STALE、不占 DISPATCHING），恢复后重试成功 APPLIED！
	t.Run("TransientFailClosedRetriedNotKilledAsStale", func(t *testing.T) {
		var calls int
		sup, runner, db, drv, bus, rk := newEnv(t,
			func(context.Context, string) (uint64, uint64, uint64) {
				calls++
				if calls == 1 || calls == 3 {
					// 第 1 次（首读）与第 3 次（第二次投递的二读）均模拟跨广域网瞬态超时 ^uint64(0)！
					return ^uint64(0), ^uint64(0), ^uint64(0)
				}
				return 1, 1, 1
			},
			nil,
		)
		ev := &nervv1.CardDecidedEvent{
			CardId: "card-transient", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "allow_once", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		}

		// 第 1 次投递（首读 ^uint64(0)）→ 返回 HOME_UNAVAILABLE，0 STALE，0 DISPATCHING。
		if err := sup.HandleCardDecided(ctx, ev); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
			t.Fatalf("首读瞬态 ^uint64(0) 必须返 HOME_UNAVAILABLE，实际 %v", err)
		}
		// 第 2 次投递（首读 1/1/1，二读 ^uint64(0)）→ 同样返回 HOME_UNAVAILABLE，0 STALE，0 DISPATCHING。
		if err := sup.HandleCardDecided(ctx, ev); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
			t.Fatalf("二读瞬态 ^uint64(0) 必须返 HOME_UNAVAILABLE，实际 %v", err)
		}
		if _, found, _, _ := runner.LoadCardResult(ctx, "card-transient", 2); found {
			t.Fatalf("#323 违背：瞬态超时严禁写入永久 CARD_STATE_STALE")
		}
		if disps, _ := db.ListPendingDispatches(ctx); len(disps) != 0 {
			t.Fatalf("#323 违背：瞬态超时严禁残留挂起 DISPATCHING，实际 %d", len(disps))
		}
		if drv.permCalls != 0 || len(bus.cardResults()) != 0 {
			t.Fatalf("瞬态超时期间严禁调用驱动或上报 STALE，实际 permCalls=%d results=%+v", drv.permCalls, bus.cardResults())
		}

		// 第 3 次投递（网络恢复，双读均为 1/1/1）→ 正常执行并上报 CARD_STATE_APPLIED！
		if err := sup.HandleCardDecided(ctx, ev); err != nil {
			t.Fatalf("网络恢复后重试应成功，实际 err=%v", err)
		}
		if drv.permCalls != 1 {
			t.Fatalf("恢复后应调用驱动 1 次，实际 %d", drv.permCalls)
		}
		if res := bus.cardResults(); len(res) != 1 || res[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
			t.Fatalf("恢复后应上报 1 条 CARD_STATE_APPLIED，实际 %+v", res)
		}
	})

	// 3. #323：AuthorizeDispatch 返回瞬态 HOME_UNAVAILABLE 同样保留重试不写死 STALE，恢复后 APPLIED！
	t.Run("AuthorizeDispatchTransientHomeUnavailableRetries", func(t *testing.T) {
		var authCalls int
		sup, runner, db, drv, bus, rk := newEnv(t,
			func(context.Context, string) (uint64, uint64, uint64) { return 1, 1, 1 },
			func(context.Context, *nervv1.CardDecidedEvent) (func(), error) {
				authCalls++
				if authCalls == 1 {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "simulated WAN auth timeout")
				}
				return func() {}, nil
			},
		)
		ev := &nervv1.CardDecidedEvent{
			CardId: "card-auth-transient", CardRev: 2, OpenCardRev: 1,
			ResourceRev: 1, PolicyRev: 1, PairingEpoch: 1,
			OwnerId: "alice", TargetNodeId: "node-1", RequestKey: rk,
			DecisionOptionId: "allow_once", ExpiresAt: timestamppb.New(time.Now().Add(5 * time.Minute)),
		}
		if err := sup.HandleCardDecided(ctx, ev); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
			t.Fatalf("AuthorizeDispatch 瞬态超时应返 HOME_UNAVAILABLE，实际 %v", err)
		}
		if _, found, _, _ := runner.LoadCardResult(ctx, "card-auth-transient", 2); found {
			t.Fatalf("AuthorizeDispatch 瞬态超时严禁写死 STALE")
		}
		if disps, _ := db.ListPendingDispatches(ctx); len(disps) != 0 {
			t.Fatalf("AuthorizeDispatch 瞬态超时严禁残留 DISPATCHING")
		}
		if err := sup.HandleCardDecided(ctx, ev); err != nil {
			t.Fatalf("恢复后重试应成功，实际 err=%v", err)
		}
		if drv.permCalls != 1 || len(bus.cardResults()) != 1 || bus.cardResults()[0].GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
			t.Fatalf("恢复后应 APPLIED，实际 permCalls=%d results=%+v", drv.permCalls, bus.cardResults())
		}
	})
}

func TestConcurrentEmergencyStopMultiAgentsAndPendingCleanup(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	drv.closeDelay = 120 * time.Millisecond
	sup, runner, _, bus := setupSupervisorEnv(t, drv, nil, 10)

	var mu sync.Mutex
	var closedCards []delivery.PendingRequestClosure
	runner.SetOnPendingRequestClosed(func(cbCtx context.Context, closures []delivery.PendingRequestClosure) {
		mu.Lock()
		closedCards = append(closedCards, closures...)
		mu.Unlock()
		_ = sup.ReportPendingRequestClosed(cbCtx, closures)
	})

	agentIDs := []string{"par-1", "par-2", "par-3", "par-4"}
	for i, id := range agentIDs {
		ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-par", OpId: "start-" + id,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: id, SwarmId: "sw-par", OwnerId: "alice", NodeId: "node-1",
				Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		if err != nil {
			t.Fatalf("StartAgent(%s) 失败: %v", id, err)
		}
		if i == 0 {
			// 给第一个 Agent 挂载一条未决原生权限请求，验证急停时同步清理并上报 CARD_STATE_CANCELLED。
			rk := makeValidRequestKey(ag.GetInstanceId(), ag.GetRunEpoch(), 1, 1)
			if err := runner.HandleDriverFact(ctx, id, spi.DriverFact{
				Offset: 1,
				Kind:   spi.FactNativeRequestPending,
				PendingRequest: &spi.PendingNativeRequest{
					RequestKey: rk,
					Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
					Summary:    "MCP Tool board_read",
				},
			}); err != nil {
				t.Fatalf("FactNativeRequestPending 失败: %v", err)
			}
		}
	}

	start := time.Now()
	resp, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		TargetSwarmId: "sw-par",
		Reason:        "concurrent emergency stop test",
	})
	elapsed := time.Since(start)
	if err != nil || resp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("并发急停应返回 STOPPED，实际 resp=%+v err=%v", resp, err)
	}
	if len(resp.GetTargets()) != len(agentIDs) {
		t.Fatalf("期望 4 个急停目标，实际 %d", len(resp.GetTargets()))
	}
	// 4 个 Agent 各耗时 120ms，串行需 >=480ms；并发执行应远低于 380ms。
	if elapsed >= 380*time.Millisecond {
		t.Fatalf("多 Agent 急停未并发执行，总耗时 %v（4x120ms 串行阈值 380ms）", elapsed)
	}
	// 急停后 par-1 的 runtime_pending_requests 必须已清空，并已回调上报 CARD_STATE_CANCELLED。
	if entries, _ := runner.ListPendingRequestEntries(ctx, "par-1"); len(entries) != 0 {
		t.Fatalf("急停后不应残留 runtime_pending_requests，实际 %d 条", len(entries))
	}
	mu.Lock()
	gotClosed := append([]delivery.PendingRequestClosure(nil), closedCards...)
	mu.Unlock()
	if len(gotClosed) != 1 || gotClosed[0].FinalState != nervv1.CardState_CARD_STATE_CANCELLED || gotClosed[0].CardID == "" {
		t.Fatalf("急停应触发 OnPendingRequestClosed(CANCELLED)，实际 %+v", gotClosed)
	}
	results := bus.cardResults()
	if len(results) != 1 || results[0].GetFinalState() != nervv1.CardState_CARD_STATE_CANCELLED || results[0].GetCardId() != gotClosed[0].CardID {
		t.Fatalf("ReportPendingRequestClosed 应上报 CARD_STATE_CANCELLED，实际 %+v", results)
	}
}

func TestReconcileOnStartupPurgesDeadAndExpiredPendingRequests(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	nowMu := sync.Mutex{}
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	drv := newSupMockDriver("codex")
	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
		Now:         nowFn,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })

	bus := &mockControlBus{}
	sup, err := New(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Runner:      runner,
		Drivers:     &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
		ControlBus:  bus,
		Now:         nowFn,
	})
	if err != nil {
		t.Fatalf("supervisor.New 失败: %v", err)
	}

	// 1. 启动两个 Agent：ag-dead 模拟历史遗留 DEAD 但表中仍有挂起请求；ag-alive 有一条即将过期 + 一条未过期请求。
	agDead, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-rec", OpId: "s-dead"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "ag-dead", SwarmId: "sw-rec", OwnerId: "alice", NodeId: "node-1", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent(ag-dead) 失败: %v", err)
	}
	agAlive, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-rec", OpId: "s-alive"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "ag-alive", SwarmId: "sw-rec", OwnerId: "alice", NodeId: "node-1", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent(ag-alive) 失败: %v", err)
	}

	// 先置 ag-dead 为 DEAD，再用 AttachCardToPendingRequest 模拟升级前残留的孤儿 pending 行。
	if err := runner.UpdateAgentBlockState(ctx, "ag-dead", nervv1.RuntimeState_RUNTIME_STATE_DEAD, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, ""); err != nil {
		t.Fatalf("置 DEAD 失败: %v", err)
	}
	rkDead := makeValidRequestKey(agDead.GetInstanceId(), agDead.GetRunEpoch(), 1, 1)
	if err := runner.AttachCardToPendingRequest(ctx, "ag-dead", "card-dead-stale", spi.PendingNativeRequest{
		RequestKey: rkDead,
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    "dead agent orphan card",
		CreatedAt:  now,
		ExpiresAt:  now.Add(10 * time.Minute),
	}); err != nil {
		t.Fatalf("写入 ag-dead 孤儿请求失败: %v", err)
	}

	// ag-alive 挂两条：rkExp（2 分钟后过期）与 rkFresh（10 分钟后过期）。
	rkExp := makeValidRequestKey(agAlive.GetInstanceId(), agAlive.GetRunEpoch(), 1, 1)
	rkExp.NativeRequestId = "req-exp"
	if err := runner.HandleDriverFact(ctx, "ag-alive", spi.DriverFact{
		Offset: 1,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rkExp,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "soon expired",
			CreatedAt:  now,
			ExpiresAt:  now.Add(2 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("写入 rkExp 失败: %v", err)
	}
	rkFresh := makeValidRequestKey(agAlive.GetInstanceId(), agAlive.GetRunEpoch(), 1, 2)
	rkFresh.NativeRequestId = "req-fresh"
	if err := runner.HandleDriverFact(ctx, "ag-alive", spi.DriverFact{
		Offset: 2,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rkFresh,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "still valid",
			CreatedAt:  now,
			ExpiresAt:  now.Add(10 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("写入 rkFresh 失败: %v", err)
	}

	// 推进时钟 3 分钟，使 rkExp 过期而 rkFresh 仍有效。
	nowMu.Lock()
	now = now.Add(3 * time.Minute)
	nowMu.Unlock()

	runner.SetOnPendingRequestClosed(func(cbCtx context.Context, closures []delivery.PendingRequestClosure) {
		_ = sup.ReportPendingRequestClosed(cbCtx, closures)
	})

	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("ReconcileOnStartup 失败: %v", err)
	}

	// 验证 ag-dead 挂起请求已清空，ag-alive 仅保留未过期的 rkFresh。
	if ents, _ := runner.ListPendingRequestEntries(ctx, "ag-dead"); len(ents) != 0 {
		t.Fatalf("ReconcileOnStartup 应清理 DEAD Agent 残留请求，实际剩余 %d", len(ents))
	}
	aliveEnts, _ := runner.ListPendingRequestEntries(ctx, "ag-alive")
	if len(aliveEnts) != 1 || aliveEnts[0].RequestKey.GetNativeRequestId() != "req-fresh" {
		t.Fatalf("ReconcileOnStartup 应仅保留未过期请求 req-fresh，实际 %+v", aliveEnts)
	}

	results := bus.cardResults()
	if len(results) != 2 {
		t.Fatalf("期望上报 2 条关闭卡片结果（1 STALE + 1 EXPIRED），实际 %d: %+v", len(results), results)
	}
	var sawStale, sawExpired bool
	for _, r := range results {
		if r.GetCardId() == "card-dead-stale" && r.GetFinalState() == nervv1.CardState_CARD_STATE_STALE {
			sawStale = true
		}
		if r.GetCardId() == delivery.DeterministicNativeCardID(rkExp) && r.GetFinalState() == nervv1.CardState_CARD_STATE_EXPIRED {
			sawExpired = true
		}
	}
	if !sawStale || !sawExpired {
		t.Fatalf("上报卡片终态不符: sawStale=%v sawExpired=%v results=%+v", sawStale, sawExpired, results)
	}
}

func TestReportPendingRequestClosedPersistsAndRetriesOnReconnect(t *testing.T) {
	ctx := context.Background()
	drv := newSupMockDriver("codex")
	sup, runner, _, bus := setupSupervisorEnv(t, drv, nil, 10)

	// 1. 模拟节点与 Hub 瞬断：ReportPendingRequestClosed 必须先落盘 runtime_card_results(reported=0)，并返回发布错误。
	bus.mu.Lock()
	bus.publishErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "simulated hub disconnect")
	bus.mu.Unlock()

	rk := makeValidRequestKey("inst-retry-1", 1, 1, 1)
	cardID := delivery.DeterministicNativeCardID(rk)
	err := sup.ReportPendingRequestClosed(ctx, []delivery.PendingRequestClosure{{
		AgentID:    "ag-retry",
		CardID:     cardID,
		RequestKey: rk,
		FinalState: nervv1.CardState_CARD_STATE_CANCELLED,
		Reason:     "turn cancelled during hub outage",
		ClosedAt:   time.Date(2026, 12, 28, 12, 10, 0, 0, time.UTC),
	}})
	if err == nil {
		t.Fatalf("Hub 瞬断时 ReportPendingRequestClosed 应返回发布错误")
	}

	unreported, err := runner.ListUnreportedCardResults(ctx)
	if err != nil || len(unreported) != 1 || unreported[0].GetCardId() != cardID || unreported[0].GetFinalState() != nervv1.CardState_CARD_STATE_CANCELLED {
		t.Fatalf("瞬断失败后必须留在 runtime_card_results 待重试，实际 unreported=%+v err=%v", unreported, err)
	}
	if len(bus.cardResults()) != 0 {
		t.Fatalf("瞬断期间不应有成功上报记录，实际 %+v", bus.cardResults())
	}

	// 2. 保护首条终态：若已有已持久化终态（如 APPLIED），迟到清理回调绝不可覆写原终态。
	rkApplied := makeValidRequestKey("inst-retry-1", 1, 1, 1)
	rkApplied.NativeRequestId = "req-already-applied"
	appliedCardID := delivery.DeterministicNativeCardID(rkApplied)
	if err := runner.RecordCardResultWithState(ctx, "", nil, nil, nil, &nervv1.CardResultReportedEvent{
		CardId:     appliedCardID,
		CardRev:    1,
		NodeId:     "node-1",
		FinalState: nervv1.CardState_CARD_STATE_APPLIED,
		Detail:     "permission reply applied",
	}); err != nil {
		t.Fatalf("预置 APPLIED 失败: %v", err)
	}
	if err := runner.MarkCardResultReported(ctx, appliedCardID, 1); err != nil {
		t.Fatalf("标记已上报失败: %v", err)
	}

	// 3. 恢复 ControlBus 连接：迟到清理回调不覆写也不重发 APPLIED，且 ReconcileOnStartup 自动补报瞬断期间未上报的 CANCELLED。
	bus.mu.Lock()
	bus.publishErr = nil
	bus.mu.Unlock()

	if err := sup.ReportPendingRequestClosed(ctx, []delivery.PendingRequestClosure{{
		AgentID:    "ag-retry",
		CardID:     appliedCardID,
		RequestKey: rkApplied,
		FinalState: nervv1.CardState_CARD_STATE_CANCELLED,
		Reason:     "late cleanup",
	}}); err != nil {
		t.Fatalf("已回报 APPLIED 卡的迟到清理不应报错: %v", err)
	}
	if saved, found, reported, lErr := runner.LoadCardResult(ctx, appliedCardID, 1); lErr != nil || !found || !reported || saved.GetFinalState() != nervv1.CardState_CARD_STATE_APPLIED {
		t.Fatalf("迟到清理绝不可覆写 APPLIED 终态: saved=%+v found=%v reported=%v err=%v", saved, found, reported, lErr)
	}

	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("恢复后 ReconcileOnStartup 补报失败: %v", err)
	}
	results := bus.cardResults()
	if len(results) != 1 || results[0].GetCardId() != cardID || results[0].GetFinalState() != nervv1.CardState_CARD_STATE_CANCELLED {
		t.Fatalf("ReconcileOnStartup 应精准补报 1 条 CANCELLED，实际 %+v", results)
	}
	if left, err := runner.ListUnreportedCardResults(ctx); err != nil || len(left) != 0 {
		t.Fatalf("补报成功后 runtime_card_results 不应残留未上报记录: left=%+v err=%v", left, err)
	}

	// 二次 ReconcileOnStartup 严格幂等，绝不重复上报。
	if err := sup.ReconcileOnStartup(ctx); err != nil {
		t.Fatalf("二次 ReconcileOnStartup 失败: %v", err)
	}
	if len(bus.cardResults()) != 1 {
		t.Fatalf("二次 ReconcileOnStartup 不应重复上报，实际 %d 条", len(bus.cardResults()))
	}
}

func TestReconcileOnStartupPropagatesPurgePendingError(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	nowMu := sync.Mutex{}
	nowFn := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	openWithInject := func(t *testing.T) (*Supervisor, *delivery.Runner, func()) {
		t.Helper()
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "local-state.db")
		db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
			Path:       dbPath,
			Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
			Migrations: delivery.Migrations(),
		})
		if err != nil {
			t.Fatalf("OpenLocalState 失败: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })

		drv := newSupMockDriver("codex")
		runner, err := delivery.NewRunner(delivery.Config{
			NodeID:      "node-1",
			AuthorityID: "hub-alice",
			Store:       db,
			Drivers:     &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
			Now:         nowFn,
		})
		if err != nil {
			t.Fatalf("NewRunner 失败: %v", err)
		}
		t.Cleanup(func() { _ = runner.Close() })

		sup, err := New(Config{
			NodeID:      "node-1",
			AuthorityID: "hub-alice",
			Store:       db,
			Runner:      runner,
			Drivers:     &supRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
			ControlBus:  &mockControlBus{},
			Now:         nowFn,
		})
		if err != nil {
			t.Fatalf("supervisor.New 失败: %v", err)
		}
		inject := func() {
			rawDB, err := sql.Open("sqlite", dbPath)
			if err != nil {
				t.Fatalf("sql.Open 失败: %v", err)
			}
			defer rawDB.Close()
			if _, err := rawDB.ExecContext(ctx, `
CREATE TRIGGER test_fail_purge_pending
BEFORE DELETE ON runtime_pending_requests
BEGIN
	SELECT RAISE(ABORT, 'injected purge pending error');
END;`); err != nil {
				t.Fatalf("注入 SQLite 触发器失败: %v", err)
			}
		}
		return sup, runner, inject
	}

	// 1. DEAD Agent 清理挂起请求失败时必须上抛错误
	sup1, runner1, inject1 := openWithInject(t)
	agDead, _, err := runner1.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-err1", OpId: "s-err-dead",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "ag-err-dead", SwarmId: "sw-err1", OwnerId: "alice", NodeId: "node-1", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	if err := runner1.UpdateAgentBlockState(ctx, "ag-err-dead", nervv1.RuntimeState_RUNTIME_STATE_DEAD, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, ""); err != nil {
		t.Fatalf("置 DEAD 失败: %v", err)
	}
	if err := runner1.AttachCardToPendingRequest(ctx, "ag-err-dead", "card-err-dead", spi.PendingNativeRequest{
		RequestKey: makeValidRequestKey(agDead.GetInstanceId(), agDead.GetRunEpoch(), 1, 1),
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    "orphan",
	}); err != nil {
		t.Fatalf("预置挂起请求失败: %v", err)
	}
	inject1()
	if err := sup1.ReconcileOnStartup(ctx); err == nil || !strings.Contains(err.Error(), "injected purge pending error") {
		t.Fatalf("DEAD 路径 PurgePendingRequests 报错必须上抛，实际 err=%v", err)
	}

	// 2. 存活 Agent 清理过期挂起请求失败时同样必须上抛错误
	sup2, runner2, inject2 := openWithInject(t)
	agAlive, _, err := runner2.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-err2", OpId: "s-err-alive",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "ag-err-alive", SwarmId: "sw-err2", OwnerId: "alice", NodeId: "node-1", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	if err := runner2.HandleDriverFact(ctx, "ag-err-alive", spi.DriverFact{
		Offset: 1,
		Kind:   spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: makeValidRequestKey(agAlive.GetInstanceId(), agAlive.GetRunEpoch(), 1, 1),
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "expired",
			CreatedAt:  now,
			ExpiresAt:  now.Add(time.Minute),
		},
	}); err != nil {
		t.Fatalf("写入即将过期请求失败: %v", err)
	}
	nowMu.Lock()
	now = now.Add(2 * time.Minute)
	nowMu.Unlock()
	inject2()
	if err := sup2.ReconcileOnStartup(ctx); err == nil || !strings.Contains(err.Error(), "injected purge pending error") {
		t.Fatalf("ALIVE 过期路径 PurgePendingRequests 报错必须上抛，实际 err=%v", err)
	}
}
