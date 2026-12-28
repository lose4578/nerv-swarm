package delivery

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

type mockDriver struct {
	mu               sync.Mutex
	name             string
	spawnCalls       int
	submitCalls      int
	submitStatus     nervv1.OutcomeStatus
	steerSupported   bool
	steerCalls       int
	cancelCalls      int
	closeCalls           []spi.CloseMode
	closeStatus          nervv1.OutcomeStatus
	closeRemainingPIDs   []int32
	closeEvidenceLevel   nervv1.EvidenceLevel
	closeOmitReport      bool
	closeOverrideMode    string
	forkCalls            int
	submittedFrames  []*nervv1.DeliveryFrame
	submittedOpKeys  []*nervv1.OpKey
	lookupResults    map[string]*nervv1.OpResult
	lastSpawnedEpoch uint64
}

func newMockDriver(name string) *mockDriver {
	return &mockDriver{
		name:               name,
		submitStatus:       nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		closeStatus:        nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		closeEvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		lookupResults:      make(map[string]*nervv1.OpResult),
	}
}

func (m *mockDriver) Probe(context.Context, spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	return &nervv1.CapabilityEvidence{Binary: m.name}, nil
}

func (m *mockDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.spawnCalls++
	m.lastSpawnedEpoch = spec.RunEpoch
	h := spi.Handle{
		DriverName: m.name,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		ConnEpoch:  1,
		ControlRev: 1,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	m.lookupResults[CanonicalOpKey(key)] = res
	return h, res, nil
}

func (m *mockDriver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	h := spi.Handle{DriverName: m.name, InstanceID: "adopted-1", RunEpoch: 1, ConnEpoch: 1, ControlRev: 1, Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED}
	return spi.AdoptResult{Handle: h, Exclusivity: spi.AdoptExclusive}, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) Bridge(_ context.Context, key *nervv1.OpKey, hs spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	h := spi.Handle{DriverName: m.name, InstanceID: hs.InstanceID, RunEpoch: hs.RunEpoch, ConnEpoch: 1, ControlRev: 1, Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED}
	return h, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) ForkFromHandoff(_ context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forkCalls++
	h := spi.Handle{DriverName: m.name, InstanceID: spec.Spawn.InstanceID, RunEpoch: spec.Spawn.RunEpoch, ConnEpoch: 1, ControlRev: 1, Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED}
	res := &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
	m.lookupResults[CanonicalOpKey(key)] = res
	return h, res, nil
}

func (m *mockDriver) Observe(context.Context, spi.SessionLocator) (spi.ObserverHandle, error) {
	return spi.ObserverHandle{DriverName: m.name, ReadOnly: true}, nil
}

func (m *mockDriver) Resume(_ context.Context, key *nervv1.OpKey, spec spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	h := spi.Handle{DriverName: m.name, InstanceID: spec.Spawn.InstanceID, RunEpoch: spec.Spawn.RunEpoch, ConnEpoch: 1, ControlRev: 1}
	return h, &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) Close(_ context.Context, _ spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeCalls = append(m.closeCalls, mode)
	st := m.closeStatus
	if st == nervv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED {
		st = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	}
	if st != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return &nervv1.OpResult{
			Key:       key,
			Status:    st,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "mock close non-accepted",
		}, nil
	}
	evLevel := m.closeEvidenceLevel
	if len(m.closeRemainingPIDs) > 0 && evLevel == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		evLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
	}
	var closeReport *nervv1.CloseReport
	if !m.closeOmitReport {
		cm := string(mode)
		if m.closeOverrideMode != "" {
			cm = m.closeOverrideMode
		}
		closeReport = &nervv1.CloseReport{
			CloseMode:          cm,
			RemainingChildPids: append([]int32(nil), m.closeRemainingPIDs...),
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

func (m *mockDriver) SubmitTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.submitCalls++
	m.submittedFrames = append(m.submittedFrames, frame)
	m.submittedOpKeys = append(m.submittedOpKeys, key)
	res := &nervv1.OpResult{Key: key, Status: m.submitStatus}
	if m.submitStatus == nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		res.ErrorCode = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
	}
	m.lookupResults[CanonicalOpKey(key)] = res
	return res, nil
}

func (m *mockDriver) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steerCalls++
	if !m.steerSupported {
		return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, Reason: "no native steer"}, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) CancelTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.TurnID) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancelCalls++
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) ListPending(context.Context, spi.Handle) ([]spi.PendingNativeRequest, error) {
	return nil, nil
}

func (m *mockDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, _ *nervv1.RequestKey, _ spi.PermissionDecision) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (m *mockDriver) StreamEvents(context.Context, spi.Handle, spi.EventOffset) (spi.DriverFactsStream, error) {
	return nil, nil
}

func (m *mockDriver) Quiesce(context.Context, spi.Handle) (nervv1.QuiesceState, error) {
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

func (m *mockDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if res, ok := m.lookupResults[CanonicalOpKey(key)]; ok {
		return res, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN, ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN}, nil
}

type mockRegistry struct {
	drivers map[string]spi.HarnessDriver
}

func (r *mockRegistry) Register(name string, d spi.HarnessDriver) error {
	r.drivers[name] = d
	return nil
}

func (r *mockRegistry) Get(name string) (spi.HarnessDriver, bool) {
	d, ok := r.drivers[name]
	return d, ok
}

func (r *mockRegistry) List() []string {
	out := make([]string, 0, len(r.drivers))
	for k := range r.drivers {
		out = append(out, k)
	}
	return out
}

func openTestRunner(t *testing.T, drv *mockDriver, nowFn func() time.Time) (*Runner, *localstore.LocalStateDB) {
	t.Helper()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	reg := &mockRegistry{drivers: map[string]spi.HarnessDriver{drv.name: drv}}
	runner, err := NewRunner(Config{
		NodeID:                 "node-1",
		AuthorityID:            "hub-alice",
		Store:                  db,
		Drivers:                reg,
		Interlock:              interlock.New(interlock.Config{MaxWakeupsPerWindow: 50, Now: nowFn}),
		DraftWaitHardCap:       60 * time.Second,
		DefaultBridgedParkWait: 80 * time.Millisecond,
		MaxBridgedParkWait:     200 * time.Millisecond,
		Now:                    nowFn,
	})
	if err != nil {
		t.Fatalf("创建 Runner 失败: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })
	return runner, db
}

func makeBoardFrame(seq uint64, owner, body string) *nervv1.DeliveryFrame {
	return &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		From:           "peer-1",
		OwnerId:        owner,
		Trust:          "same_owner_open",
		ContentKind:    "board_message",
		EventRef: &nervv1.EventRef{
			StreamKey: &nervv1.StreamKey{
				AuthorityId: "hub-alice",
				ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
				ScopeId:     "sw-1",
				HomeEpoch:   1,
			},
			Seq: seq,
		},
		EventUri: "board://hub-alice/sw-1/1/" + string(rune('0'+seq)),
		Payload:  []byte(body),
	}
}

func TestDualPredicateSeparationAndExclusiveSubmitting(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	_, res, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "start-1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "worker-1",
			SwarmId:    "sw-1",
			OwnerId:    "alice",
			NodeId:     "node-1",
			Role:       "worker",
			Harness:    "codex",
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("StartAgent 失败: res=%v err=%v", res, err)
	}

	// 设置后台进程活跃（quiescent = BACKGROUND_ACTIVE），但 turn_open = false。
	if err := runner.HandleDriverFact(ctx, "worker-1", spi.DriverFact{
		Offset:        1,
		Kind:          spi.FactProcessGroupStatus,
		Quiesce:       nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE,
		LiveChildPIDs: []int32{4242},
	}); err != nil {
		t.Fatalf("ProcessGroupStatus 失败: %v", err)
	}

	// 新消息入箱：尽管 quiescent=BACKGROUND_ACTIVE，只要 !turn_open 仍须立即出站唤醒！
	if err := runner.EnqueueEvent(ctx, "worker-1", makeBoardFrame(1, "alice", "build status?")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("后台活跃但 !turn_open 时必须触发 SubmitTurn，实际调用 %d 次", drv.submitCalls)
	}

	// 此时处于排他 SUBMITTING（尚未收到 TurnOpened），并发再来新消息绝不能重入二次派发！
	exp, err := runner.Explain(ctx, "worker-1")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING || exp.GetQuiesceState() != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("应处于 SUBMITTING 且保留 BACKGROUND_ACTIVE，实际 state=%v quiesce=%v", exp.GetRuntimeState(), exp.GetQuiesceState())
	}
	if err := runner.EnqueueEvent(ctx, "worker-1", makeBoardFrame(2, "alice", "second ping")); err != nil {
		t.Fatalf("二次 EnqueueEvent 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("排他 SUBMITTING 期间严禁二次 SubmitTurn，实际 %d 次", drv.submitCalls)
	}

	// 收到 TurnOpened -> WORKING，之后 TurnClosed(completed) 在单事务提交 #1 覆盖并合批派发窗口期到达的 #2。
	if err := runner.HandleDriverFact(ctx, "worker-1", spi.DriverFact{Offset: 2, Kind: spi.FactTurnOpened, TurnID: "t1"}); err != nil {
		t.Fatalf("TurnOpened 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "worker-1", spi.DriverFact{Offset: 3, Kind: spi.FactTurnClosed, TurnID: "t1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED}); err != nil {
		t.Fatalf("TurnClosed 失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("TurnClosed(completed) 应立即派发滞留消息 #2，实际 SubmitTurn=%d", drv.submitCalls)
	}
	if exp2, _ := runner.Explain(ctx, "worker-1"); exp2.GetWaitGeneration() <= exp.GetWaitGeneration() {
		t.Fatalf("wait_generation 必须严格单调递增: before=%d after=%d", exp.GetWaitGeneration(), exp2.GetWaitGeneration())
	}
}

func TestSwarmParkTruncatedRollbackGapAndBridgedLongPoll(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	_, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w1", SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. 子代理禁止代父调用 swarm_park。
	if _, err := runner.ParkWithActor(ctx, "w1", spi.ParkRequest{MentionsOnly: true}, true); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("子代理调用 Park 应返 AUTH_DENIED，实际 %v", err)
	}

	// 2. 空箱 Park -> ARMED，同等待周期重复 Park 必须复用同一 wait_generation。
	p1, err := runner.Park(ctx, "w1", spi.ParkRequest{MentionsOnly: true})
	if err != nil || p1.Status != spi.ParkStatusArmed || p1.WaitGeneration != 1 {
		t.Fatalf("首次 Park 应切 ARMED(gen=1)，实际 %+v err=%v", p1, err)
	}
	p2, err := runner.Park(ctx, "w1", spi.ParkRequest{MentionsOnly: true})
	if err != nil || p2.Status != spi.ParkStatusArmed || p2.WaitGeneration != p1.WaitGeneration {
		t.Fatalf("同周期重复 Park 应复用 wait_generation=%d，实际 %+v", p1.WaitGeneration, p2)
	}

	// 3. 模拟投递 #1 后回合异常截断（truncated）：严禁推进 acknowledged_coverage，落 BLOCKED(redelivery_pending)，有界重投上限 1 次。
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 1, Kind: spi.FactTurnClosed, TurnID: "t0", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_ = runner.EnqueueEvent(ctx, "w1", makeBoardFrame(1, "alice", "task-1"))
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 2, Kind: spi.FactTurnOpened, TurnID: "t1"})
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 3, Kind: spi.FactTurnClosed, TurnID: "t1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED})

	exp, _ := runner.Explain(ctx, "w1")
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED || exp.GetBlockedReason() != "redelivery_pending" {
		t.Fatalf("truncated 回合应进入 BLOCKED(redelivery_pending)，实际 state=%v reason=%q", exp.GetRuntimeState(), exp.GetBlockedReason())
	}
	for _, cv := range exp.GetCoverages() {
		if cv.GetAcknowledgedCoverageRange() != "" {
			t.Fatalf("truncated 回合严禁推进 acknowledged_coverage，实际 %q", cv.GetAcknowledgedCoverageRange())
		}
	}

	// 第 1 次有界重投成功，再次 truncated 后第 2 次重投被硬上限 1 次拦截。
	r1, err := runner.RetryRedelivery(ctx, "w1")
	if err != nil || r1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("第 1 次有界重投应放行，实际 res=%v err=%v", r1, err)
	}
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 4, Kind: spi.FactTurnOpened, TurnID: "t2"})
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 5, Kind: spi.FactTurnClosed, TurnID: "t2", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED})
	r2, err := runner.RetryRedelivery(ctx, "w1")
	if err != nil || r2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || r2.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("超出 1 次上限的重投必须被拒，实际 res=%v err=%v", r2, err)
	}

	// 4. FactGap 立即切 BLOCKED(turn_state_unknown) 并封锁 Steer。
	_ = runner.HandleDriverFact(ctx, "w1", spi.DriverFact{Offset: 6, Kind: spi.FactGap})
	if expGap, _ := runner.Explain(ctx, "w1"); expGap.GetBlockedReason() != "turn_state_unknown" {
		t.Fatalf("Gap 应进入 turn_state_unknown，实际 %q", expGap.GetBlockedReason())
	}
	if _, err := runner.Steer(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w1", OpId: "steer-gap"}, "w1", makeBoardFrame(9, "alice", "steer")); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("turn_state_unknown 期间应封锁 Steer，实际 err=%v", err)
	}

	// 5. Bridged 会话有界长轮询：超时返 quiet；窗口内来信立刻返 immediate_messages。
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "b1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "bridged-1", SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED},
	})
	if err != nil {
		t.Fatalf("StartAgent Bridged 失败: %v", err)
	}
	resQuiet, err := runner.Park(ctx, "bridged-1", spi.ParkRequest{MentionsOnly: true, BoundedWait: 30 * time.Millisecond})
	if err != nil || resQuiet.Status != spi.ParkStatusQuiet {
		t.Fatalf("Bridged 无信超时应返回 quiet，实际 %+v err=%v", resQuiet, err)
	}

	go func() {
		time.Sleep(15 * time.Millisecond)
		_ = runner.EnqueueEvent(context.Background(), "bridged-1", makeBoardFrame(3, "alice", "wake bridged"))
	}()
	resMsg, err := runner.Park(ctx, "bridged-1", spi.ParkRequest{MentionsOnly: true, BoundedWait: 150 * time.Millisecond})
	if err != nil || resMsg.Status != spi.ParkStatusImmediateMessages || len(resMsg.Frames) != 1 {
		t.Fatalf("Bridged 长轮询窗口内来信应立即返回，实际 %+v err=%v", resMsg, err)
	}
}

func TestDraftWait60sHardCapAndControlBypass(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, nowFn)

	_, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-draft", SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. 异 Owner(bob) 打字绝不阻塞 Owner(alice) 的 Agent。
	_, _ = runner.UpdateDraftForOwner(ctx, "bob", &nervv1.UpdateDraftRequest{ClientId: "bob-web", TargetAgentId: "w-draft", Active: true})
	// G-23 / B-03：开启同 Owner(alice) 打字草稿租约但尚未阻塞任何待件时，active=true、deferring=false、remaining=0！
	st, err := runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "alice-cli", TargetAgentId: "w-draft", Active: true})
	if err != nil || !st.GetActive() || st.GetDeferring() || st.GetHardCapRemainingMs() != 0 {
		t.Fatalf("未阻塞待件前开启 draft_wait 应返回 active=true, deferring=false, remaining=0，实际 %+v err=%v", st, err)
	}

	// 首个普通待件被挡（t=0s 启动 60s 非续期计时器）。
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(1, "alice", "regular-msg")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("同 Owner draft_wait 激活期应暂缓普通投递，实际 SubmitTurn=%d", drv.submitCalls)
	}

	// 保持 alice-cli 在 10s 心跳租约内持续心跳至 t=35s，验证第二个标签页并发心跳绝不重置 60s 硬上限计时器且 deferring=true！
	for step := 0; step < 4; step++ {
		advance(8 * time.Second)
		hb, _ := runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "alice-cli", TargetAgentId: "w-draft", Active: true})
		if !hb.GetDeferring() {
			t.Fatalf("待件已暂缓时心跳应返回 deferring=true，实际 %+v", hb)
		}
	}
	advance(3 * time.Second) // 累计 t=35s
	st2, _ := runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "alice-web-tab2", TargetAgentId: "w-draft", Active: true})
	if !st2.GetDeferring() || st2.GetHardCapRemainingMs() > 26000 || st2.GetHardCapRemainingMs() < 24000 {
		t.Fatalf("多端并发心跳绝不可重置 60s 计时器，期望 deferring=true 且剩余约 25000ms，实际 %+v", st2)
	}

	// 维持活跃心跳推进至 t=60s：到达绝对硬上限后自动释放一次调度。
	for step := 0; step < 3; step++ {
		advance(8 * time.Second)
		_, _ = runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "alice-web-tab2", TargetAgentId: "w-draft", Active: true})
	}
	advance(1 * time.Second) // 累计 t=60s
	if err := runner.FlushExpiredDrafts(ctx); err != nil {
		t.Fatalf("FlushExpiredDrafts 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("60s 硬上限到时必须自动释放并执行 SubmitTurn，实际 %d 次", drv.submitCalls)
	}

	// 验证 B-03 10s 单客户端心跳租约兜底：客户端静默失联超过 10s（未发 active=false）自动过期并释放被暂缓待件！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t1"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_, _ = runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "ghost-tab", TargetAgentId: "w-draft", Active: true})
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(2, "alice", "lease-release-msg")); err != nil {
		t.Fatalf("EnqueueEvent(#2) 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("租约有效期内应暂缓投递，实际 %d", drv.submitCalls)
	}
	advance(11 * time.Second)
	if err := runner.FlushExpiredDrafts(ctx); err != nil {
		t.Fatalf("FlushExpiredDrafts(lease) 失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("B-03 违背：客户端静默超 10s 心跳租约必须自动释放暂缓待件，实际 SubmitTurn=%d", drv.submitCalls)
	}

	// 验证 #242 回归：客户端在略超 10s 心跳租约边界时发 Update(Active: true) 绝不可重置 60s 硬上限导致旧暂缓待件被无限延后；
	// 必须先释放并投递旧暂缓待件，再开启新的活跃草稿！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "t2"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 4, Kind: spi.FactTurnClosed, TurnID: "t2", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_, _ = runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "slow-tab", TargetAgentId: "w-draft", Active: true})
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(3, "alice", "must-not-starve")); err != nil {
		t.Fatalf("EnqueueEvent(#3) 失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("初始暂缓期不应派发，实际 %d", drv.submitCalls)
	}
	advance(11 * time.Second)
	lateSt, err := runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "slow-tab", TargetAgentId: "w-draft", Active: true})
	if err != nil {
		t.Fatalf("超时边界心跳失败: %v", err)
	}
	if drv.submitCalls != 3 {
		t.Fatalf("#242 违背：超过 10s 租约边界续活草稿前必须先放行旧暂缓待件，实际 SubmitTurn=%d", drv.submitCalls)
	}
	if !lateSt.GetActive() || lateSt.GetDeferring() || lateSt.GetHardCapRemainingMs() != 0 {
		t.Fatalf("旧待件已释放后新建的草稿态应为 active=true, deferring=false, remaining=0，实际 %+v", lateSt)
	}

	// 验证控制帧（如 control_cron / control_blind_reveal）永远绕过 draft_wait！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 5, Kind: spi.FactTurnOpened, TurnID: "t3"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 6, Kind: spi.FactTurnClosed, TurnID: "t3", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_, _ = runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "alice-cli", TargetAgentId: "w-draft", Active: true})
	ctrlFrame := &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PLATFORM,
		From:           "nerv.trigger",
		OwnerId:        "alice",
		Trust:          "same_owner_open",
		ContentKind:    "control_cron",
		Payload:        []byte("cron tick"),
	}
	if err := runner.EnqueueEvent(ctx, "w-draft", ctrlFrame); err != nil {
		t.Fatalf("控制帧入箱失败: %v", err)
	}
	if drv.submitCalls != 4 {
		t.Fatalf("控制帧必须绕过 draft_wait 立即派发，实际 SubmitTurn=%d", drv.submitCalls)
	}
}

func TestDraftWaitAutoTimerRelease(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("打开库失败: %v", err)
	}
	defer db.Close()

	drv := newMockDriver("codex")
	runner, err := NewRunner(Config{
		NodeID:           "node-1",
		AuthorityID:      "hub-alice",
		Store:            db,
		Drivers:          &mockRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
		DraftWaitHardCap: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "st"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-timer", SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	_, _ = runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{ClientId: "cli-1", TargetAgentId: "w-timer", Active: true})
	if err := runner.EnqueueEvent(ctx, "w-timer", makeBoardFrame(1, "alice", "wait-for-timer")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	drv.mu.Lock()
	before := drv.submitCalls
	drv.mu.Unlock()
	if before != 0 {
		t.Fatalf("计时器到期前不应派发，实际 %d", before)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		drv.mu.Lock()
		got := drv.submitCalls
		drv.mu.Unlock()
		if got == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("draft_wait 硬上限计时器到期后应自动触发 SubmitTurn")
}

func TestTrustTierHandoffRespawnAndUnknownReconciling(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	_, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-guard"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "w-guarded",
			SwarmId:    "sw-1",
			OwnerId:    "alice",
			Harness:    "codex",
			Role:       "worker",
			TrustTier:  nervv1.TrustTier_TRUST_TIER_GUARDED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. 跨 Owner 原文注入非 quarantined 会话必须被硬拒绝。
	if err := runner.EnqueueEvent(ctx, "w-guarded", &nervv1.DeliveryFrame{
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		OwnerId:        "bob",
		Trust:          "cross_owner",
		Payload:        []byte("untrusted cross-owner prompt"),
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("非 quarantined 接收跨 Owner 原文应返 AUTH_DENIED，实际 %v", err)
	}

	// 2. SubmitTurn 返回 UNKNOWN 时必须进入 RECONCILING 排他态，绝不静默重试。
	drv.submitStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	if err := runner.EnqueueEvent(ctx, "w-guarded", makeBoardFrame(1, "alice", "hello")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	if exp, _ := runner.Explain(ctx, "w-guarded"); exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_RECONCILING {
		t.Fatalf("SubmitTurn UNKNOWN 后应切 RECONCILING，实际 %v", exp.GetRuntimeState())
	}

	// 3. ExportHandoff + RespawnFromHandoff：禁止放宽 trust_tier；同级或收窄成功并递增 run_epoch。
	ho, err := runner.ExportHandoff(ctx, "w-guarded", "keep testing token expiry")
	if err != nil || ho.GetSchemaVersion() != HandoffSchemaVersion {
		t.Fatalf("ExportHandoff 失败: ho=%v err=%v", ho, err)
	}
	if _, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-guarded", OpId: "widen-1"}, "w-guarded", spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:   "w-guarded",
			SwarmId:   "sw-1",
			OwnerId:   "alice",
			Harness:   "codex",
			Role:      "worker",
			TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		},
		Handoff: ho,
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("RespawnFromHandoff 严禁放宽 trust_tier，实际 %v", err)
	}

	drv.submitStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	newAg, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-guarded", OpId: "respawn-ok"}, "w-guarded", spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:   "w-guarded",
			SwarmId:   "sw-1",
			OwnerId:   "alice",
			Harness:   "codex",
			Role:      "worker",
			TrustTier: nervv1.TrustTier_TRUST_TIER_QUARANTINED,
		},
		Handoff: ho,
	})
	if err != nil || newAg.GetRunEpoch() != 2 || drv.forkCalls != 1 {
		t.Fatalf("RespawnFromHandoff 应递增 run_epoch=2 且走 ForkFromHandoff，实际 ag=%v forkCalls=%d err=%v", newAg, drv.forkCalls, err)
	}

	// 4. 过期旧 run_epoch=1 的 notify self 必须被拒绝。
	nsRes, err := runner.NotifySelf(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "w-guarded", TargetScope: "agent:w-guarded", OpId: "ns-old"}, "inst-w-guarded-1", 1, "late bg done")
	if err != nil || nsRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || nsRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
		t.Fatalf("旧代次 notify self 应被拒，实际 res=%v err=%v", nsRes, err)
	}
	_ = sha256.Sum256(nil)
}

func TestP0_04_CloseAdmissionBlocksSteerAndStartAgentAndP0_05_StopBeforeSubmit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := newMockDriver("codex")
	drv.steerSupported = true
	reg := &mockRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}}

	var runner *Runner
	stopInjected := false
	runner, err = NewRunner(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
		OnStateChanged: func(agentID string, state nervv1.RuntimeState) {
			// 复现 codex P0-05 切点：在 SUBMITTING 通知后、调用 driver.SubmitTurn 之前注入 Swarm STOP！
			if agentID == "w-stop-race" && state == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING && !stopInjected {
				stopInjected = true
				_, _ = runner.WithStopLaunchBarrier("swarm:sw-race", func() (uint64, error) {
					st, err := db.TriggerStopAtomic(context.Background(), "swarm:sw-race", "cutpoint stop", "runtime", func(tx *localstore.ScopedTx, s localstore.StopState) error {
						_, txErr := runner.StopScopeInTx(context.Background(), tx, "swarm:sw-race", s.StopEpoch, "cutpoint stop")
						return txErr
					})
					return st.StopEpoch, err
				})
			}
		},
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-race", OpId: "s-race"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-stop-race", SwarmId: "sw-race", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. P0-05：触发 EnqueueEvent -> SUBMITTING 切点注入 Swarm STOP -> 驱动 SubmitTurn 调用数必须严格为 0！
	if err := runner.EnqueueEvent(ctx, "w-stop-race", makeBoardFrame(1, "alice", "must not reach driver")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	if !stopInjected {
		t.Fatalf("未触发 SUBMITTING 切点")
	}
	if drv.submitCalls != 0 {
		t.Fatalf("P0-05 违背：Swarm STOP 已提交且 WakeIntent=DISCARDED 后，SubmitTurn 仍被调用 %d 次", drv.submitCalls)
	}
	exp, err := runner.Explain(ctx, "w-stop-race")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if exp.GetBlockedReason() != "stop_locked" {
		t.Fatalf("STOP 后 Agent 应保持 stop_locked，实际 %q", exp.GetBlockedReason())
	}
	for _, cv := range exp.GetCoverages() {
		if cv.GetDriverAcceptedRange() != "" {
			t.Fatalf("STOP 作废后 Inbox 严禁变为 driver_accepted，实际 %+v", cv)
		}
		if cv.GetDiscardedByAuthorityRange() == "" {
			t.Fatalf("STOP 作废后 Inbox 应保留 discarded_by_authority，实际 %+v", cv)
		}
	}

	// 2. P0-04：CloseAdmission() 后 Steer 与 StartAgent 均必须被拒且零驱动调用。
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-open", OpId: "s-open"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-open", SwarmId: "sw-open", OwnerId: "alice", NodeId: "node-1", Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if err != nil {
		t.Fatalf("StartAgent w-open 失败: %v", err)
	}
	db.CloseAdmission()
	if _, err := runner.Steer(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-open", OpId: "steer-closed"}, "w-open", makeBoardFrame(2, "alice", "steer while closed")); err == nil {
		t.Fatalf("P0-04 违背：CloseAdmission 后 Steer 必须被拒")
	}
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-open", OpId: "start-closed"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-closed-2", SwarmId: "sw-open", OwnerId: "alice", NodeId: "node-1", Harness: "codex"},
	}); err == nil {
		t.Fatalf("P0-04 违背：CloseAdmission 后 StartAgent 必须被拒")
	}

	// 3. P0-03：纯只读 ReadTx 查询在准入关闭期仍可读且绝不推进 commit_seq。
	metaBefore, err := db.Meta(ctx)
	if err != nil {
		t.Fatalf("Meta 失败: %v", err)
	}
	if _, err := runner.Explain(ctx, "w-open"); err != nil {
		t.Fatalf("CloseAdmission 后纯只读 Explain 应可读: %v", err)
	}
	if _, err := runner.ListAgents(ctx); err != nil {
		t.Fatalf("CloseAdmission 后纯只读 ListAgents 应可读: %v", err)
	}
	metaAfter, err := db.Meta(ctx)
	if err != nil {
		t.Fatalf("Meta 失败: %v", err)
	}
	if metaAfter.CommitSeq != metaBefore.CommitSeq {
		t.Fatalf("P0-03 违背：纯只读查询不应推进 commit_seq (%d -> %d)", metaBefore.CommitSeq, metaAfter.CommitSeq)
	}

	// 4. P0-04 + P0-02：跨 CloseAdmission -> ReconcileAndOpenAdmission 周期，旧 controlGen 必须失效；
	//    且未在 VerifiedScopes 显式放行的作用域受 reconciled_stop_floor 保护失败关闭！
	staleCtrlGen := db.ControlGeneration()
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		MinStopEpoch:       5,
		ControlGrantRev:    staleCtrlGen + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", StopEpoch: 5, DesiredState: "running"},
			{ScopeKey: "swarm:sw-open", StopEpoch: 5, DesiredState: "running"},
			{ScopeKey: "agent:w-open", StopEpoch: 5, DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}
	if err := runner.AuthorizeOutboundLaunch(ctx, "node-1", "sw-open", "w-open", staleCtrlGen, ""); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
		t.Fatalf("P0-04 违背：跨恢复周期的旧 controlGen=%d 必须失效，实际 err=%v", staleCtrlGen, err)
	}
	freshCtrlGen := db.ControlGeneration()
	if err := runner.AuthorizeOutboundLaunch(ctx, "node-1", "sw-open", "w-open", freshCtrlGen, ""); err != nil {
		t.Fatalf("经 VerifiedScopes 放行且持有新 controlGen=%d 的出站应成功，实际 err=%v", freshCtrlGen, err)
	}
	if err := runner.AuthorizeOutboundLaunch(ctx, "node-1", "sw-open", "w-unverified", freshCtrlGen, ""); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("P0-02 违背：恢复对账未放行的作用域必须失败关闭，实际 err=%v", err)
	}
}

type hookSubmitDriver struct {
	*mockDriver
	onSubmit func(ctx context.Context, frame *nervv1.DeliveryFrame)
}

func (h *hookSubmitDriver) SubmitTurn(ctx context.Context, handle spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if h.onSubmit != nil {
		h.onSubmit(ctx, frame)
	}
	return h.mockDriver.SubmitTurn(ctx, handle, key, frame)
}

func TestFactTurnOpenedOrParkBeforeSubmitTurnReturnsPromotesDriverAccepted(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	baseDrv := newMockDriver("sdk")
	var runner *Runner
	mode := "turn_opened_first"
	var parkResDuringSubmit spi.ParkResult
	var parkErrDuringSubmit error

	drv := &hookSubmitDriver{
		mockDriver: baseDrv,
		onSubmit: func(cbCtx context.Context, _ *nervv1.DeliveryFrame) {
			switch mode {
			case "turn_opened_first":
				// 复现真实子进程竞态：FactTurnOpened 早于 SubmitTurn 返回抵达。
				_ = runner.HandleDriverFact(cbCtx, "w-race", spi.DriverFact{
					Offset: 10,
					Kind:   spi.FactTurnOpened,
					TurnID: "t-fast-1",
				})
			case "park_first":
				// 极端竞态：子进程抢先调用 swarm_park（早于 SubmitTurn 返回与 FactTurnOpened 抵达）。
				parkResDuringSubmit, parkErrDuringSubmit = runner.Park(cbCtx, "w-race", spi.ParkRequest{
					Watches: []spi.WatchScope{{ScopeRef: "board://hub-alice/sw-1/1"}},
				})
			}
		},
	}

	runner, err = NewRunner(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}},
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-1", OpId: "start-race",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-race", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 场景 1：FactTurnOpened 早于 SubmitTurn 返回 -> 批次已推进为 driver_accepted，swarm_park 必须直接进 ARMED！
	if err := runner.EnqueueEvent(ctx, "w-race", makeBoardFrame(1, "alice", "prompt-1")); err != nil {
		t.Fatalf("EnqueueEvent #1 失败: %v", err)
	}
	parkRes, err := runner.Park(ctx, "w-race", spi.ParkRequest{
		Watches: []spi.WatchScope{{ScopeRef: "board://hub-alice/sw-1/1"}},
	})
	if err != nil || parkRes.Status != spi.ParkStatusArmed {
		t.Fatalf("FactTurnOpened 抢先到达后 swarm_park 必须进 ARMED，实际 status=%v frames=%d err=%v", parkRes.Status, len(parkRes.Frames), err)
	}
	if err := runner.HandleDriverFact(ctx, "w-race", spi.DriverFact{
		Offset: 11, Kind: spi.FactTurnClosed, TurnID: "t-fast-1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	}); err != nil {
		t.Fatalf("TurnClosed #1 失败: %v", err)
	}

	// 场景 2：子进程抢先调用 swarm_park（早于 SubmitTurn 返回与 FactTurnOpened 抵达），随后迟到 FactTurnOpened 绝不覆写 ARMED！
	mode = "park_first"
	if err := runner.EnqueueEvent(ctx, "w-race", makeBoardFrame(2, "alice", "prompt-2")); err != nil {
		t.Fatalf("EnqueueEvent #2 失败: %v", err)
	}
	if parkErrDuringSubmit != nil || parkResDuringSubmit.Status != spi.ParkStatusArmed {
		t.Fatalf("抢先 swarm_park 必须进 ARMED，实际 status=%v frames=%d err=%v", parkResDuringSubmit.Status, len(parkResDuringSubmit.Frames), parkErrDuringSubmit)
	}
	if err := runner.HandleDriverFact(ctx, "w-race", spi.DriverFact{
		Offset: 12, Kind: spi.FactTurnOpened, TurnID: "t-fast-2",
	}); err != nil {
		t.Fatalf("迟到 FactTurnOpened 失败: %v", err)
	}
	exp, err := runner.Explain(ctx, "w-race")
	if err != nil || exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED {
		t.Fatalf("迟到 FactTurnOpened 绝不能将 ARMED 覆写回 WORKING，实际 state=%v err=%v", exp.GetRuntimeState(), err)
	}
}

type pausingRegistry struct {
	drivers map[string]spi.HarnessDriver
	onGet   func(name string)
}

func (r *pausingRegistry) Register(n string, d spi.HarnessDriver) error { r.drivers[n] = d; return nil }
func (r *pausingRegistry) Get(n string) (spi.HarnessDriver, bool) {
	if r.onGet != nil {
		r.onGet(n)
	}
	d, ok := r.drivers[n]
	return d, ok
}
func (r *pausingRegistry) List() []string { return nil }

type spawnHookDriver struct {
	*mockDriver
	onSpawn func(ctx context.Context)
}

func (d *spawnHookDriver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	if d.onSpawn != nil {
		d.onSpawn(ctx)
	}
	return d.mockDriver.Spawn(ctx, key, spec)
}

func TestRound3AuditRegressions_P0_04_QueuedSteerAndStartCompensate_P0_05_PauseInRegistryGet(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	baseDrv := newMockDriver("sdk")
	baseDrv.steerSupported = true
	hookDrv := &spawnHookDriver{mockDriver: baseDrv}

	pausedInGet := make(chan struct{}, 1)
	releaseGet := make(chan struct{})
	pauseNextGet := false

	reg := &pausingRegistry{
		drivers: map[string]spi.HarnessDriver{"sdk": hookDrv},
		onGet: func(name string) {
			if pauseNextGet {
				pauseNextGet = false
				pausedInGet <- struct{}{}
				<-releaseGet
			}
		},
	}

	runner, err := NewRunner(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 1. P0-05 精确复现 Codex 3 轮切点：StartAgent 暂停在 Registry.Get -> Swarm STOP 返回 STOPPED@1 -> 恢复 Get。
	//    期望：StartAgent 必须被拒、0 次 Spawn、DB 零 WAITING 记录。
	pauseNextGet = true
	startDone := make(chan error, 1)
	go func() {
		_, _, sErr := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-stop", OpId: "op-start-stop",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-stop", SwarmId: "sw-stop", OwnerId: "alice", NodeId: "node-1",
				Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		startDone <- sErr
	}()

	<-pausedInGet
	if _, err := runner.WithStopLaunchBarrier("swarm:sw-stop", func() (uint64, error) {
		st, tErr := db.TriggerStopAtomic(ctx, "swarm:sw-stop", "r3 stop before spawn", "runtime", func(tx *localstore.ScopedTx, s localstore.StopState) error {
			_, sErr := runner.StopScopeInTx(ctx, tx, "swarm:sw-stop", s.StopEpoch, "r3 stop before spawn")
			return sErr
		})
		return st.StopEpoch, tErr
	}); err != nil {
		t.Fatalf("TriggerStopAtomic 失败: %v", err)
	}
	close(releaseGet)

	if sErr := <-startDone; spi.ErrorCodeOf(sErr) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("P0-05 违背：Swarm STOP 已完成后 StartAgent 必须返 STOP_EPOCH_ACTIVE，实际 %v", sErr)
	}
	if baseDrv.spawnCalls != 0 {
		t.Fatalf("P0-05 违背：STOP 后严禁调用 driver.Spawn，实际 %d 次", baseDrv.spawnCalls)
	}
	if _, gErr := runner.GetAgent(ctx, "w-stop"); gErr == nil {
		t.Fatalf("P0-05 违背：被 STOP 拦截的 Agent 严禁落库为 WAITING")
	}

	// 2. P0-04 + P0-05 补偿清理：Spawn 正在执行期间发生 CloseAdmission -> ReconcileAndOpenAdmission (control_gen 推进)
	//    -> 落库登记必须被拒，且自动对已拉起实例执行 CloseTerminateOwned 补偿清理，不残留未登记会话！
	hookDrv.onSpawn = func(_ context.Context) {
		db.CloseAdmission()
		_, _ = db.ReconcileAndOpenAdmission(context.Background(), localstore.ReconcileRequest{
			MinStopEpoch:       0,
			ControlGrantRev:    db.ControlGeneration() + 10,
			PendingOpsVerified: true,
			VerifiedScopes: []localstore.ReconciledScopeState{
				{ScopeKey: "node:node-1", DesiredState: "running"},
				{ScopeKey: "swarm:sw-comp", DesiredState: "running"},
				{ScopeKey: "agent:w-comp", DesiredState: "running"},
			},
		})
	}
	_, _, compErr := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-comp", OpId: "op-start-comp",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-comp", SwarmId: "sw-comp", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	hookDrv.onSpawn = nil
	if spi.ErrorCodeOf(compErr) != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
		t.Fatalf("P0-04 违背：Spawn 期间跨恢复周期应拒登记，实际 %v", compErr)
	}
	if len(baseDrv.closeCalls) != 1 || baseDrv.closeCalls[0] != spi.CloseTerminateOwned {
		t.Fatalf("P0-04 违背：登记失败必须补偿执行 CloseTerminateOwned 清理真实子进程，实际 closeCalls=%v", baseDrv.closeCalls)
	}
	if _, gErr := runner.GetAgent(ctx, "w-comp"); gErr == nil {
		t.Fatalf("补偿清理后 DB 不应残留 w-comp 记录")
	}

	// 3. P0-04 排队 Steer：在 Registry.Get 排队期间跨 CloseAdmission -> ReconcileAndOpenAdmission -> Steer 必须失效且 0 驱动调用！
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-comp", OpId: "op-start-comp-2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-comp", SwarmId: "sw-comp", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("重开后 StartAgent w-comp 失败: %v", err)
	}

	releaseSteerGet := make(chan struct{})
	reg.onGet = func(_ string) {
		pausedInGet <- struct{}{}
		<-releaseSteerGet
	}
	steerDone := make(chan error, 1)
	go func() {
		_, stErr := runner.Steer(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-comp", OpId: "steer-r3-1",
		}, "w-comp", makeBoardFrame(1, "alice", "queued steer"))
		steerDone <- stErr
	}()

	<-pausedInGet
	db.CloseAdmission()
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		MinStopEpoch:       0,
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-comp", DesiredState: "running"},
			{ScopeKey: "agent:w-comp", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}
	close(releaseSteerGet)
	reg.onGet = nil

	if stErr := <-steerDone; spi.ErrorCodeOf(stErr) != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
		t.Fatalf("P0-04 违背：跨恢复周期的排队 Steer 必须失效，实际 %v", stErr)
	}
	if baseDrv.steerCalls != 0 {
		t.Fatalf("P0-04 违背：失效排队 Steer 严禁触达驱动，实际 steerCalls=%d", baseDrv.steerCalls)
	}

	// 4. P0-05 TryDispatchPending 暂停在 Registry.Get -> Swarm STOP -> 恢复 Get -> SubmitTurn 调用数严格为 0！
	releaseSubmitGet := make(chan struct{})
	reg.onGet = func(_ string) {
		pausedInGet <- struct{}{}
		<-releaseSubmitGet
	}
	enqDone := make(chan error, 1)
	go func() {
		enqDone <- runner.EnqueueEvent(ctx, "w-comp", makeBoardFrame(2, "alice", "must not dispatch after stop"))
	}()
	<-pausedInGet
	if _, err := runner.WithStopLaunchBarrier("swarm:sw-comp", func() (uint64, error) {
		st, tErr := db.TriggerStopAtomic(ctx, "swarm:sw-comp", "stop before submit", "runtime", func(tx *localstore.ScopedTx, s localstore.StopState) error {
			_, sErr := runner.StopScopeInTx(ctx, tx, "swarm:sw-comp", s.StopEpoch, "stop before submit")
			return sErr
		})
		return st.StopEpoch, tErr
	}); err != nil {
		t.Fatalf("TriggerStopAtomic(sw-comp) 失败: %v", err)
	}
	close(releaseSubmitGet)
	reg.onGet = nil
	if err := <-enqDone; err != nil {
		t.Fatalf("EnqueueEvent 返回异常: %v", err)
	}
	if baseDrv.submitCalls != 0 {
		t.Fatalf("P0-05 违背：STOP 后严禁调用 SubmitTurn，实际 submitCalls=%d", baseDrv.submitCalls)
	}
}

type mockFactStream struct {
	ch     chan spi.DriverFact
	closed atomic.Bool
	once   sync.Once
}

func (s *mockFactStream) Events() <-chan spi.DriverFact { return s.ch }
func (s *mockFactStream) Err() error                    { return nil }
func (s *mockFactStream) Close() error {
	s.once.Do(func() {
		s.closed.Store(true)
	})
	return nil
}

type streamingMockDriver struct {
	*mockDriver
	mu      sync.Mutex
	streams []*mockFactStream
}

func (d *streamingMockDriver) StreamEvents(_ context.Context, _ spi.Handle, _ spi.EventOffset) (spi.DriverFactsStream, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := &mockFactStream{ch: make(chan spi.DriverFact, 16)}
	d.streams = append(d.streams, s)
	return s, nil
}

func TestAutoStreamFactsPumpLifecycleAndOffsetIdempotency(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := &streamingMockDriver{mockDriver: newMockDriver("sdk")}
	runner, err := NewRunner(Config{
		NodeID:          "node-1",
		AuthorityID:     "hub-alice",
		Store:           db,
		Drivers:         &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}},
		AutoStreamFacts: true,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}

	ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-pump", OpId: "start-pump",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-pump", SwarmId: "sw-pump", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	drv.mu.Lock()
	if len(drv.streams) != 1 {
		drv.mu.Unlock()
		t.Fatalf("AutoStreamFacts=true 时 StartAgent 应自动建立 1 条 StreamEvents 泵，实际 %d", len(drv.streams))
	}
	st := drv.streams[0]
	drv.mu.Unlock()

	// 1. 驱动异步推送 TurnOpened(offset=1) -> 无需测试转发协程，Runner 自动切 WORKING && turn_open=true。
	st.ch <- spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, InstanceID: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(), TurnID: "t-auto-1"}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exp, err := runner.Explain(ctx, "w-pump"); err == nil && exp.GetTurnOpen() && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	exp, err := runner.Explain(ctx, "w-pump")
	if err != nil || !exp.GetTurnOpen() || exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WORKING {
		t.Fatalf("AutoStreamFacts 未自动消费 TurnOpened: exp=%+v err=%v", exp, err)
	}

	// 2. 推送 TurnClosed(offset=2) 与重复旧偏移 TurnOpened(offset=1)：旧偏移必须幂等跳过，不退回 WORKING！
	st.ch <- spi.DriverFact{Offset: 2, Kind: spi.FactTurnClosed, InstanceID: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(), TurnID: "t-auto-1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED}
	st.ch <- spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, InstanceID: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(), TurnID: "t-stale"}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exp, err := runner.Explain(ctx, "w-pump"); err == nil && !exp.GetTurnOpen() && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	exp, err = runner.Explain(ctx, "w-pump")
	if err != nil || exp.GetTurnOpen() || exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("旧偏移 offset=1 应被幂等跳过，实际 turn_open=%v state=%v err=%v", exp.GetTurnOpen(), exp.GetRuntimeState(), err)
	}

	// 3. R4-P1-01：真实子进程退出事实即使 Offset 与前一条 TurnOpened 碰撞（同为 offset=3），也绝不被静默跳过，必须落 DEAD 且 !turn_open！
	st.ch <- spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, InstanceID: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch(), TurnID: "t-exit-collide"}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exp, err := runner.Explain(ctx, "w-pump"); err == nil && exp.GetTurnOpen() && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	st.ch <- spi.DriverFact{Offset: 3, Kind: spi.FactProcExited, InstanceID: ag.GetInstanceId(), RunEpoch: ag.GetRunEpoch()}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if exp, err := runner.Explain(ctx, "w-pump"); err == nil && !exp.GetTurnOpen() && exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	exp, err = runner.Explain(ctx, "w-pump")
	if err != nil || exp.GetTurnOpen() || exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("R4-P1-01 违背：同偏移 FactProcExited 必须落 DEAD 且 turn_open=false，实际 state=%v turn_open=%v err=%v", exp.GetRuntimeState(), exp.GetTurnOpen(), err)
	}

	// 4. KillAgent / Close 必须干净停泵并关闭底层 stream（零泄漏）。
	if err := runner.Close(); err != nil {
		t.Fatalf("Runner.Close 失败: %v", err)
	}
	if !st.closed.Load() {
		t.Fatalf("Runner.Close 后底层 StreamEvents 句柄必须已关闭")
	}
}

type ctxAwareSpawnDriver struct {
	*mockDriver
	inProbe     chan struct{}
	cmdStarted  atomic.Int32
	probeMillis int
}

func (d *ctxAwareSpawnDriver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	select {
	case d.inProbe <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return spi.Handle{}, nil, ctx.Err()
	case <-time.After(time.Duration(d.probeMillis) * time.Millisecond):
	}
	if ctx.Err() != nil {
		return spi.Handle{}, nil, ctx.Err()
	}
	d.cmdStarted.Add(1)
	return d.mockDriver.Spawn(ctx, key, spec)
}

func TestRound5AuditRegressions_P0_04_CloseAdmissionCancelsInflightLaunch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := &ctxAwareSpawnDriver{
		mockDriver:  newMockDriver("sdk"),
		inProbe:     make(chan struct{}, 1),
		probeMillis: 800,
	}
	runner, err := NewRunner(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}},
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 1. P0-04 反例 A：在慢速 holder 探测期间直接调用 db.CloseAdmissionErr -> opCtx 必须在毫秒级取消、零子进程启动！
	startErrCh := make(chan error, 1)
	go func() {
		_, _, sErr := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r5", OpId: "op-r5-close-1",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-r5", SwarmId: "sw-r5", OwnerId: "alice", NodeId: "node-1",
				Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		startErrCh <- sErr
	}()

	<-drv.inProbe
	t0 := time.Now()
	if err := db.CloseAdmissionErr(ctx); err != nil {
		t.Fatalf("CloseAdmissionErr 失败: %v", err)
	}
	sErr := <-startErrCh
	elapsed := time.Since(t0)
	if spi.ErrorCodeOf(sErr) != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
		t.Fatalf("P0-04 违背：关闸期间在途启动应返 LOCAL_ADMISSION_CLOSED，实际 %v", sErr)
	}
	if drv.cmdStarted.Load() != 0 {
		t.Fatalf("P0-04 违背：关闸取消在途探测后严禁启动真实子进程，实际 cmdStarted=%d", drv.cmdStarted.Load())
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("P0-04 关闸应毫秒级取消慢速探测，实际耗时 %v", elapsed)
	}

	// 2. 重开后再测 Runner.CloseAdmission(ctx)：必须同步撤销并等待收敛。
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		MinStopEpoch:       0,
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-r5", DesiredState: "running"},
			{ScopeKey: "agent:w-r5-2", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}

	startErrCh2 := make(chan error, 1)
	go func() {
		_, _, sErr := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r5", OpId: "op-r5-close-2",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-r5-2", SwarmId: "sw-r5", OwnerId: "alice", NodeId: "node-1",
				Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		startErrCh2 <- sErr
	}()

	<-drv.inProbe
	if err := runner.CloseAdmission(ctx); err != nil {
		t.Fatalf("Runner.CloseAdmission 失败: %v", err)
	}
	if sErr := <-startErrCh2; spi.ErrorCodeOf(sErr) != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
		t.Fatalf("Runner.CloseAdmission 后在途启动应返 LOCAL_ADMISSION_CLOSED，实际 %v", sErr)
	}
	if drv.cmdStarted.Load() != 0 {
		t.Fatalf("Runner.CloseAdmission 后严禁启动真实子进程，实际 cmdStarted=%d", drv.cmdStarted.Load())
	}

	// 3. P0-05 跨 Runner / 直接 db.TriggerStop：即便绕过 Runner.WithStopLaunchBarrier 直接写 STOP 锁，
	//    监视器亦在毫秒级取消慢探测 opCtx，零子进程启动！
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		MinStopEpoch:       0,
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-r5-stop", DesiredState: "running"},
			{ScopeKey: "agent:w-r5-3", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission #2 失败: %v", err)
	}
	startErrCh3 := make(chan error, 1)
	go func() {
		_, _, sErr := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r5-stop", OpId: "op-r5-stop-3",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-r5-3", SwarmId: "sw-r5-stop", OwnerId: "alice", NodeId: "node-1",
				Harness: "sdk", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		startErrCh3 <- sErr
	}()
	<-drv.inProbe
	if _, err := db.TriggerStop(ctx, "swarm:sw-r5-stop", "direct cross-runner stop"); err != nil {
		t.Fatalf("db.TriggerStop 失败: %v", err)
	}
	if sErr := <-startErrCh3; spi.ErrorCodeOf(sErr) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("直接 db.TriggerStop 后在途启动应返 STOP_EPOCH_ACTIVE，实际 %v", sErr)
	}
	if drv.cmdStarted.Load() != 0 {
		t.Fatalf("直接 db.TriggerStop 后严禁启动真实子进程，实际 cmdStarted=%d", drv.cmdStarted.Load())
	}
}

func TestRound6AuditRegressions_P0_04_SyncCloseHookAndVersionFence(t *testing.T) {
	ctx := context.Background()
	runner, db := openTestRunner(t, newMockDriver("sdk"), nil)
	defer runner.Close()

	// 1. P0-04：直接调用 db.CloseAdmissionErr(ctx) 必须通过同步回调立即取消 opCtx 并等待收敛，
	//    若在途操作在截止时间前不退出，必须返回明确非 nil 错误（绝不静默返 nil）！
	ctrlGen := db.ControlGeneration()
	opCtx, launch, err := runner.BeginOutboundLaunch(ctx, "node-1", "sw-r6", "w-r6", ctrlGen, "")
	if err != nil {
		t.Fatalf("BeginOutboundLaunch 失败: %v", err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	closeErr := db.CloseAdmissionErr(shortCtx)
	if closeErr == nil {
		t.Fatalf("P0-04 违背：在途操作未收敛时 CloseAdmissionErr 必须返回非 nil 错误")
	}
	if opCtx.Err() == nil || !launch.AdmissionClosed() {
		t.Fatalf("P0-04 违背：直接 CloseAdmissionErr 必须同步撤销在途 opCtx（无 5ms 轮询间隙）")
	}
	runner.EndOutboundLaunch(launch)

	// 2. 重开准入后测 Runner.CloseAdmission(shortCtx)：未收敛同样必须返回非 nil 错误，收敛后返回 nil。
	if _, err := db.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		ControlGrantRev:    db.ControlGeneration() + 10,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "node:node-1", DesiredState: "running"},
			{ScopeKey: "swarm:sw-r6", DesiredState: "running"},
			{ScopeKey: "agent:w-r6", DesiredState: "running"},
		},
	}); err != nil {
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}
	ctrlGen2 := db.ControlGeneration()
	opCtx2, launch2, err := runner.BeginPermissionLaunch(ctx, "node-1", "sw-r6", "w-r6", ctrlGen2, 1, 1, 1)
	if err != nil {
		t.Fatalf("BeginPermissionLaunch 失败: %v", err)
	}
	// P1-12：权威策略版本推进至 2 时，必须瞬时取消绑定 policy_rev=1 的在途权限派发，并使 VerifyLaunchActive 硬拒！
	runner.ObserveAuthorityVersions("w-r6", 1, 2, 1)
	if opCtx2.Err() == nil || !launch2.VersionStale() {
		t.Fatalf("P1-12 违背：ObserveAuthorityVersions 必须同步取消过期在途权限派发 opCtx")
	}
	if vErr := runner.VerifyLaunchActive(ctx, launch2, ctrlGen2); spi.ErrorCodeOf(vErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("P1-12 违背：VerifyLaunchActive 应返 EXPECTED_REV_MISMATCH，实际 %v", vErr)
	}
	runner.EndOutboundLaunch(launch2)

	// 新建仍绑定旧 policy_rev=1 的派发也必须直接被 BeginPermissionLaunch 拒绝。
	if _, _, bErr := runner.BeginPermissionLaunch(ctx, "node-1", "sw-r6", "w-r6", ctrlGen2, 1, 1, 1); spi.ErrorCodeOf(bErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("P1-12 违背：落后于已观测版本地板的 BeginPermissionLaunch 应直接拒收，实际 %v", bErr)
	}

	// 绑定新版本 (1,2,1) 并在关闸时迅速收口：Runner.CloseAdmission 必须同步等待收口并返回 nil。
	opCtx3, launch3, err := runner.BeginPermissionLaunch(ctx, "node-1", "sw-r6", "w-r6", ctrlGen2, 1, 2, 1)
	if err != nil {
		t.Fatalf("BeginPermissionLaunch(new rev) 失败: %v", err)
	}
	go func() {
		<-opCtx3.Done()
		runner.EndOutboundLaunch(launch3)
	}()
	if err := runner.CloseAdmission(ctx); err != nil {
		t.Fatalf("在途操作响应取消正常收敛时 Runner.CloseAdmission 应返回 nil，实际 %v", err)
	}
}

func TestRound6AuditRegressions_P0_05_KillAgentUnknownPreservesTrackingAndInstanceConflict(t *testing.T) {
	ctx := context.Background()
	baseDrv := newMockDriver("sdk")
	drv := &streamingMockDriver{mockDriver: baseDrv}

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	reg := &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}}
	runner, err := NewRunner(Config{
		NodeID:          "node-1",
		AuthorityID:     "hub-alice",
		Store:           db,
		Drivers:         reg,
		AutoStreamFacts: true,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r6-kill", OpId: "start-r6-1",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r6-kill", SwarmId: "sw-r6-kill", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-r1", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	drv.mu.Lock()
	if len(drv.streams) != 1 {
		drv.mu.Unlock()
		t.Fatalf("预期启动 1 条受管事实流，实际 %d", len(drv.streams))
	}
	stream := drv.streams[0]
	drv.mu.Unlock()
	// 注入回合开启与存活子进程 PID 记录，验证 Close UNKNOWN 不会将其清空。
	if err := runner.HandleDriverFact(ctx, "w-r6-kill", spi.DriverFact{
		Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-1", InstanceID: "inst-r1", RunEpoch: 1, ConnEpoch: 1,
	}); err != nil {
		t.Fatalf("FactTurnOpened 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-r6-kill", spi.DriverFact{
		Offset: 2, Kind: spi.FactProcessGroupStatus, InstanceID: "inst-r1", RunEpoch: 1, ConnEpoch: 1,
		LiveChildPIDs: []int32{42424},
	}); err != nil {
		t.Fatalf("FactProcessGroupStatus 失败: %v", err)
	}

	// 1. P0-05 反例 B：控制连接被抢占导致 driver.Close 返 OUTCOME_STATUS_UNKNOWN（err=nil）。
	baseDrv.mu.Lock()
	baseDrv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	baseDrv.mu.Unlock()

	unkKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "agent:w-r6-kill", OpId: "close-unk-1"}
	res, err := runner.KillAgent(ctx, unkKey, "w-r6-kill", spi.CloseTerminateOwned)
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("KillAgent(UNKNOWN) 返回异常: res=%+v err=%v", res, err)
	}
	rec, err := runner.GetAgent(ctx, "w-r6-kill")
	if err != nil {
		t.Fatalf("GetAgent 失败: %v", err)
	}
	if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("P0-05 违背：Close 返回 UNKNOWN 时严禁将 Agent 标为 DEAD！")
	}
	if !rec.Agent.GetTurnOpen() || len(rec.LiveChildPIDs) != 1 || rec.LiveChildPIDs[0] != 42424 {
		t.Fatalf("P0-05 违背：Close 返回 UNKNOWN 时必须保留活进程追踪与回合状态，实际 open=%v pids=%v", rec.Agent.GetTurnOpen(), rec.LiveChildPIDs)
	}
	if stream.closed.Load() {
		t.Fatalf("P0-05 违背：Close 返回 UNKNOWN 时严禁停止事实流泵！")
	}

	// 事实流泵仍保持活跃：后续真实进程退出事件仍能自动推进为 DEAD！
	stream.ch <- spi.DriverFact{
		Offset: 3, Kind: spi.FactProcExited, InstanceID: "inst-r1", RunEpoch: 1, ConnEpoch: 1,
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r2, _ := runner.GetAgent(ctx, "w-r6-kill")
		if r2 != nil && r2.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	r2, _ := runner.GetAgent(ctx, "w-r6-kill")
	if r2.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("保留事实流泵后收到真实 ProcExited 应推进 DEAD，实际 %v", r2.Agent.GetRuntimeState())
	}

	// 2. P0-05 反例 A：先用 key-c1 关闭 run=1，再换代启动 run=2，若复用旧 key-c1 必须返 IDEMPOTENCY_CONFLICT，绝不返回旧回执！
	baseDrv.mu.Lock()
	baseDrv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	baseDrv.closeEvidenceLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED
	baseDrv.mu.Unlock()
	reuseKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "agent:w-r6-kill", OpId: "close-shared-key"}
	if cRes, cErr := runner.KillAgent(ctx, reuseKey, "w-r6-kill", spi.CloseTerminateOwned); cErr != nil || cRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("run=1 KillAgent 失败: res=%+v err=%v", cRes, cErr)
	}

	// 换代启动 run=2
	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "hub-alice/swarm/sw-r6-kill", OpId: "start-r6-2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r6-kill", SwarmId: "sw-r6-kill", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-r2", RunEpoch: 2,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent(run=2) 失败: %v", err)
	}
	if _, conflictErr := runner.KillAgent(ctx, reuseKey, "w-r6-kill", spi.CloseTerminateOwned); spi.ErrorCodeOf(conflictErr) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P0-05 违背：跨实例复用旧 Close OpKey 必须返 IDEMPOTENCY_CONFLICT，实际 %v", conflictErr)
	}
}

func TestRound7AuditRegressions_P0_05_SingleActiveInstanceAndCrossKindCacheGuard(t *testing.T) {
	ctx := context.Background()
	baseDrv := newMockDriver("sdk")
	drv := &streamingMockDriver{mockDriver: baseDrv}

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	runner, err := NewRunner(Config{
		NodeID:          "node-1",
		AuthorityID:     "hub-alice",
		Store:           db,
		Drivers:         &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}},
		AutoStreamFacts: true,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 1. 正常启动第一代 r7a@1。
	startKey1 := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-r7", OpId: "start-r7-1"}
	_, res1, err := runner.StartAgent(ctx, startKey1, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r7", SwarmId: "sw-r7", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7a", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil || res1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("首次 StartAgent 失败: res=%+v err=%v", res1, err)
	}

	// 2. P0-05：旧代 r7a@1 尚未确认退出时，用新键启动第二代 r7b@2 必须在调用驱动前直接硬拒（零句柄覆盖、零二次 Spawn）！
	startKey2 := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-r7", OpId: "start-r7-2"}
	_, res2, err2 := runner.StartAgent(ctx, startKey2, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r7", SwarmId: "sw-r7", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7b", RunEpoch: 2,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if spi.ErrorCodeOf(err2) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH || res2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("P0-05 违背：旧代未退出前二次 StartAgent 必须硬拒 EXPECTED_REV_MISMATCH，实际 res=%+v err=%v", res2, err2)
	}
	baseDrv.mu.Lock()
	spawns := baseDrv.spawnCalls
	baseDrv.mu.Unlock()
	if spawns != 1 {
		t.Fatalf("P0-05 违背：被拒的二次 StartAgent 严禁调用 driver.Spawn，实际 spawnCalls=%d", spawns)
	}
	rec, err := runner.GetAgent(ctx, "w-r7")
	if err != nil || rec.Agent.GetInstanceId() != "r7a" || rec.Agent.GetRunEpoch() != 1 {
		t.Fatalf("P0-05 违背：旧代句柄必须完整保留，实际 %+v err=%v", rec, err)
	}

	// 3. P0-05 跨操作类别缓存复用拦截：把 startKey1 直接传给 KillAgent / CancelTurn 必须返 IDEMPOTENCY_CONFLICT！
	if _, kErr := runner.KillAgent(ctx, startKey1, "w-r7", spi.CloseTerminateOwned); spi.ErrorCodeOf(kErr) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P0-05 违背：将 start OpKey 传给 KillAgent 必须返 IDEMPOTENCY_CONFLICT，实际 %v", kErr)
	}
	if _, cErr := runner.CancelTurn(ctx, startKey1, "w-r7", ""); spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P0-05 违背：将 start OpKey 传给 CancelTurn 必须返 IDEMPOTENCY_CONFLICT，实际 %v", cErr)
	}

	// 4. P0-05：driver.Close 虽返双 L4 ACCEPTED 但缺失 CloseReport 或 CloseMode 不符时，严禁标 DEAD 或停事实流泵！
	baseDrv.mu.Lock()
	baseDrv.closeOmitReport = true
	baseDrv.mu.Unlock()
	badCloseKey1 := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "agent:w-r7", OpId: "close-no-report"}
	if _, err := runner.KillAgent(ctx, badCloseKey1, "w-r7", spi.CloseTerminateOwned); err != nil {
		t.Fatalf("KillAgent(no-report) 返回意外错误: %v", err)
	}
	if cur, _ := runner.GetAgent(ctx, "w-r7"); cur.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("P0-05 违背：缺失 CloseReport 时严禁将 Agent 标为 DEAD！")
	}
	baseDrv.mu.Lock()
	baseDrv.closeOmitReport = false
	baseDrv.closeOverrideMode = string(spi.CloseDetach)
	baseDrv.mu.Unlock()
	badCloseKey2 := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "agent:w-r7", OpId: "close-wrong-mode"}
	if _, err := runner.KillAgent(ctx, badCloseKey2, "w-r7", spi.CloseTerminateOwned); err != nil {
		t.Fatalf("KillAgent(wrong-mode) 返回意外错误: %v", err)
	}
	if cur, _ := runner.GetAgent(ctx, "w-r7"); cur.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("P0-05 违背：CloseReport.CloseMode 与请求模式不符时严禁标为 DEAD！")
	}

	// 5. 正常带完整 CloseReport + 双 L4 终止确认后（DEAD），新代 r7b@2 才允许启动；同时验证并发双启动仅 1 路成功！
	baseDrv.mu.Lock()
	baseDrv.closeOverrideMode = ""
	baseDrv.mu.Unlock()
	goodCloseKey := &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "node-1", TargetScope: "agent:w-r7", OpId: "close-good"}
	if cRes, cErr := runner.KillAgent(ctx, goodCloseKey, "w-r7", spi.CloseTerminateOwned); cErr != nil || cRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("正常 KillAgent 失败: res=%+v err=%v", cRes, cErr)
	}
	if cur, _ := runner.GetAgent(ctx, "w-r7"); cur.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("正常双 L4 + CloseReport 关闭后应为 DEAD，实际 %v", cur.Agent.GetRuntimeState())
	}
	// 严禁拿 goodCloseKey 跨类传给 StartAgent。
	if _, _, crossErr := runner.StartAgent(ctx, goodCloseKey, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r7", SwarmId: "sw-r7", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7b", RunEpoch: 2,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); spi.ErrorCodeOf(crossErr) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("P0-05 违背：将 close OpKey 传给 StartAgent 必须返 IDEMPOTENCY_CONFLICT，实际 %v", crossErr)
	}
	// 用新键合法启动第二代 r7b@2。
	if ag2, r2, sErr := runner.StartAgent(ctx, startKey2, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-r7", SwarmId: "sw-r7", OwnerId: "alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "r7b", RunEpoch: 2,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); sErr != nil || r2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || ag2.GetRunEpoch() != 2 {
		t.Fatalf("旧代确认 DEAD 后新代 StartAgent 应成功，实际 ag=%+v res=%+v err=%v", ag2, r2, sErr)
	}

	// 6. 并发双启动同一新 Agent（slow probe 窗口内）：仅 1 路放行，第 2 路直接被 startingAgents 占位硬拒！
	slowDrv := &ctxAwareSpawnDriver{
		mockDriver:  newMockDriver("slow"),
		inProbe:     make(chan struct{}, 2),
		probeMillis: 80,
	}
	runner2, _ := openTestRunner(t, slowDrv.mockDriver, nil)
	runner2.drivers = &mockRegistry{drivers: map[string]spi.HarnessDriver{"slow": slowDrv}}
	defer runner2.Close()

	firstDone := make(chan error, 1)
	go func() {
		_, _, e := runner2.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-conc", OpId: "conc-1"}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{AgentId: "w-conc", SwarmId: "sw-c", OwnerId: "alice", NodeId: "node-1", Harness: "slow", InstanceId: "c1", RunEpoch: 1, PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
		})
		firstDone <- e
	}()
	<-slowDrv.inProbe
	_, _, concErr := runner2.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-conc", OpId: "conc-2"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-conc", SwarmId: "sw-c", OwnerId: "alice", NodeId: "node-1", Harness: "slow", InstanceId: "c2", RunEpoch: 2, PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	})
	if spi.ErrorCodeOf(concErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("P0-05 违背：同 Agent 并发第二路 StartAgent 必须被占位硬拒，实际 %v", concErr)
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("并发首路 StartAgent 应成功，实际 %v", err)
	}
	if slowDrv.cmdStarted.Load() != 1 {
		t.Fatalf("并发双启动仅允许 1 路触发真实起发，实际 cmdStarted=%d", slowDrv.cmdStarted.Load())
	}
}

func TestB06_FactSurfaceChunkAndGapForwardToCallbackWithoutMutatingState(t *testing.T) {
	ctx := context.Background()
	baseDrv := newMockDriver("sdk")
	drv := &streamingMockDriver{mockDriver: baseDrv}

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	type receivedChunk struct {
		ownerID string
		chunk   *nervv1alpha1.SurfaceDetailChunk
	}
	chunksCh := make(chan receivedChunk, 8)
	runner, err := NewRunner(Config{
		NodeID:          "node-1",
		AuthorityID:     "hub-alice",
		Store:           db,
		Drivers:         &mockRegistry{drivers: map[string]spi.HarnessDriver{"sdk": drv}},
		AutoStreamFacts: true,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()
	// 验证构造后延迟 SetOnSurfaceDetailChunk 接线同样生效（匹配 internal/app 先建 Runtime 后建 backend 的顺序）。
	runner.SetOnSurfaceDetailChunk(func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk) {
		chunksCh <- receivedChunk{ownerID: ownerID, chunk: chunk}
	})

	_, _, err = runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "alice", TargetScope: "agent:w-l2", OpId: "start-l2",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-l2", SwarmId: "sw-l2", OwnerId: "owner_alice", NodeId: "node-1",
			Harness: "sdk", InstanceId: "inst-l2", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	drv.mu.Lock()
	if len(drv.streams) != 1 {
		drv.mu.Unlock()
		t.Fatalf("预期启动 1 条事实流泵，实际 %d", len(drv.streams))
	}
	stream := drv.streams[0]
	drv.mu.Unlock()

	// 1. 经受管事实流泵推入 token_delta / tool_diff / pty_viewport，必须完整透传给回调且绝不改动状态机或 LastDriverOffset！
	stream.ch <- spi.DriverFact{
		Offset:           10,
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       "inst-l2",
		SurfaceChunkKind: "token_delta",
		SurfacePayload:   []byte("hello world"),
	}
	stream.ch <- spi.DriverFact{
		Offset:           11,
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       "inst-l2",
		SurfaceChunkKind: "tool_diff",
		SurfacePayload:   []byte("+added line"),
	}
	stream.ch <- spi.DriverFact{
		Offset:           12,
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       "inst-l2",
		SurfaceChunkKind: "pty_viewport",
		SurfacePayload:   []byte("ok\r\n"),
	}

	wantKinds := []string{"token_delta", "tool_diff", "pty_viewport"}
	wantPayloads := []string{"hello world", "+added line", "ok\r\n"}
	for i := 0; i < 3; i++ {
		select {
		case got := <-chunksCh:
			if got.ownerID != "owner_alice" || got.chunk.GetAgentId() != "w-l2" ||
				got.chunk.GetScopeRef() != "board://hub-alice/sw-l2/1" ||
				got.chunk.GetChunkKind() != wantKinds[i] ||
				string(got.chunk.GetPayload()) != wantPayloads[i] ||
				got.chunk.GetTransientGap() {
				t.Fatalf("L2 SurfaceChunk #%d 字段不符: owner=%q chunk=%+v", i, got.ownerID, got.chunk)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("等待 L2 SurfaceChunk #%d 超时", i)
		}
	}
	rec, err := runner.GetAgent(ctx, "w-l2")
	if err != nil {
		t.Fatalf("GetAgent 失败: %v", err)
	}
	if rec.LastDriverOffset != 0 || rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("B-06 违背：FactSurfaceChunk 严禁改动状态机或推进 LastDriverOffset，实际 offset=%d state=%v", rec.LastDriverOffset, rec.Agent.GetRuntimeState())
	}

	// 2. FactGap 除将状态机切至 BLOCKED(turn_state_unknown) 外，还须向 L2 发射 transient_gap=true 通知！
	if err := runner.HandleDriverFact(ctx, "w-l2", spi.DriverFact{
		Offset: 20, Kind: spi.FactGap, InstanceID: "inst-l2",
	}); err != nil {
		t.Fatalf("HandleDriverFact(FactGap) 失败: %v", err)
	}
	select {
	case got := <-chunksCh:
		if got.ownerID != "owner_alice" || !got.chunk.GetTransientGap() || got.chunk.GetChunkKind() != "transient_gap" {
			t.Fatalf("FactGap 应发射 transient_gap=true，实际 %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("等待 FactGap transient_gap 回调超时")
	}
}

func TestDraftWait_OverlappingScopesStaggeredRenewalsEnforce60sHardCap(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, nowFn)

	for _, id := range []string{"w-draft", "w-draft-2"} {
		if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "start-" + id,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: id, SwarmId: "sw-1", OwnerId: "alice", Harness: "codex",
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		}); err != nil {
			t.Fatalf("StartAgent(%s) 失败: %v", id, err)
		}
	}

	const scopeRef = "board://hub-alice/sw-1/1"

	// 场景 1（#242-1 精确复现）：两个重叠草稿作用域（scope 级 + agent 级）交错续租至 t=60s，
	// 同一最早受阻待件必须在 t=60s 由 TryDispatchPending 直接放行，绝不可被拖延至 90s/120s/131s！
	stScope, err := runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
		ClientId:       "tab-scope",
		TargetScopeRef: scopeRef,
		Active:         true,
	})
	if err != nil || !stScope.GetActive() || stScope.GetDeferring() || stScope.GetHardCapRemainingMs() != 0 {
		t.Fatalf("初始 scope 草稿态应为 active=true, deferring=false, rem=0，实际 %+v err=%v", stScope, err)
	}
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(1, "alice", "msg-1-must-dispatch-at-60s")); err != nil {
		t.Fatalf("EnqueueEvent(#1) 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("t=0s 应暂缓派发，实际 submitCalls=%d", drv.submitCalls)
	}

	// t=0..50s：tab-scope 每 8s 续租；t=50s 时重叠的 tab-agent 加入续租，且 tab-scope 在 t=55s 停止并在 t=56s 重启。
	for step := 1; step <= 6; step++ {
		advance(8 * time.Second) // 8, 16, 24, 32, 40, 48
		hb, err := runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
			ClientId:       "tab-scope",
			TargetScopeRef: scopeRef,
			Active:         true,
		})
		if err != nil || !hb.GetDeferring() {
			t.Fatalf("t=%ds tab-scope 应返回 deferring=true，实际 %+v err=%v", step*8, hb, err)
		}
	}
	advance(2 * time.Second) // t=50s
	stAgent, err := runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
		ClientId:      "tab-agent",
		TargetAgentId: "w-draft",
		Active:        true,
	})
	if err != nil || !stAgent.GetDeferring() || stAgent.GetHardCapRemainingMs() > 10000 || stAgent.GetHardCapRemainingMs() < 9500 {
		t.Fatalf("#242-1 违背：t=50s 新加入的重叠 agent 租约必须共享最早受阻待件的剩余时间（约 10000ms），实际 %+v err=%v", stAgent, err)
	}

	// t=55s 主动释放 tab-scope（此时 tab-agent 仍活跃，待件继续受限于原 t0+60s）；t=56s 重启 tab-scope 制造交错续租。
	advance(5 * time.Second) // t=55s
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
		ClientId:       "tab-scope",
		TargetScopeRef: scopeRef,
		Active:         false,
	})
	if drv.submitCalls != 0 {
		t.Fatalf("t=55s 仍有活跃重叠 tab-agent，不应提前派发，实际 submitCalls=%d", drv.submitCalls)
	}
	advance(1 * time.Second) // t=56s
	hbScope56, _ := runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
		ClientId:       "tab-scope",
		TargetScopeRef: scopeRef,
		Active:         true,
	})
	if !hbScope56.GetDeferring() || hbScope56.GetHardCapRemainingMs() > 4000 {
		t.Fatalf("t=56s 重启的重叠 scope 租约绝不可重置硬上限，期望剩余 <=4000ms，实际 %+v", hbScope56)
	}
	advance(3 * time.Second) // t=59s
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{
		ClientId:      "tab-agent",
		TargetAgentId: "w-draft",
		Active:        true,
	})
	if err := runner.TryDispatchPending(ctx, "w-draft"); err != nil {
		t.Fatalf("TryDispatchPending(t=59s) 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("t=59s 未满 60s 不应派发，实际 submitCalls=%d", drv.submitCalls)
	}

	// t=60s：此时 tab-scope（t=56s 心跳）与 tab-agent（t=59s 心跳）双双处于 10s 租约活跃期！
	// 直接调用 TryDispatchPending 必须突破所有重叠活跃租约立即派发！
	advance(1 * time.Second) // t=60s
	if err := runner.TryDispatchPending(ctx, "w-draft"); err != nil {
		t.Fatalf("TryDispatchPending(t=60s) 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("#242-1 违背：双重叠作用域交错续租下，t=60s 必须强制派发最早受阻待件，实际 submitCalls=%d", drv.submitCalls)
	}

	// 场景 2：在 t=60s 边界通过重叠客户端的 Update(Active=true) 回调重入触发自动释放并立即派发，绝不误重置 60s 硬顶！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t1"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-scope", TargetScopeRef: scopeRef, Active: true})
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(2, "alice", "msg-2-reentry-at-60s")); err != nil {
		t.Fatalf("EnqueueEvent(#2) 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("msg-2 初始应被暂缓，实际 submitCalls=%d", drv.submitCalls)
	}
	for i := 0; i < 7; i++ {
		advance(8 * time.Second) // +56s
		if i%2 == 0 {
			_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-agent", TargetAgentId: "w-draft", Active: true})
		} else {
			_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-scope", TargetScopeRef: scopeRef, Active: true})
		}
	}
	advance(4 * time.Second) // 满 60s
	// 在满 60s 瞬间由 tab-agent 发心跳：必须先经回调重入派发 msg-2，再返回 deferring=false, remaining=0！
	stReentry, err := runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-agent", TargetAgentId: "w-draft", Active: true})
	if err != nil {
		t.Fatalf("UpdateDraft(t=60s 重入) 失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("#242-1 回调重入违背：t=60s 重叠心跳必须先放行 msg-2，实际 submitCalls=%d", drv.submitCalls)
	}
	if !stReentry.GetActive() || stReentry.GetDeferring() || stReentry.GetHardCapRemainingMs() != 0 {
		t.Fatalf("msg-2 已放行后的草稿态应为 active=true, deferring=false, rem=0，实际 %+v", stReentry)
	}

	// 场景 3：到达 60s 时目标 Agent 正处于 turn_open=true，即便之后继续交错心跳，待回合关闭后也必须立刻派发该旧待件！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "t2"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 4, Kind: spi.FactTurnClosed, TurnID: "t2", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-scope", TargetScopeRef: scopeRef, Active: true})
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(3, "alice", "msg-3-busy-at-60s")); err != nil {
		t.Fatalf("EnqueueEvent(#3) 失败: %v", err)
	}
	// 模拟回合在等待期间因外部事实短暂打开（turn_open=true），到达 60s 时无法立刻 SubmitTurn。
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 5, Kind: spi.FactTurnOpened, TurnID: "t-busy"})
	advance(60 * time.Second)
	// 60s 后持续由另一重叠客户端续租，绝不可清掉 msg-3 的 hardCapExpired 标记！
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-agent", TargetAgentId: "w-draft", Active: true})
	advance(5 * time.Second)
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-scope", TargetScopeRef: scopeRef, Active: true})
	if drv.submitCalls != 2 {
		t.Fatalf("turn_open=true 期间不应派发，实际 submitCalls=%d", drv.submitCalls)
	}
	// 回合关闭后应无视活跃重叠草稿立即派发已超 60s 硬顶的 msg-3！
	if err := runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 6, Kind: spi.FactTurnClosed, TurnID: "t-busy", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED}); err != nil {
		t.Fatalf("FactTurnClosed 失败: %v", err)
	}
	if drv.submitCalls != 3 {
		t.Fatalf("#242-1 违背：已满 60s 硬顶的 msg-3 在回合关闭后必须立即派发，实际 submitCalls=%d", drv.submitCalls)
	}

	// 场景 4：纯 scope 级草稿同时暂缓同作用域内两个 Agent（w-draft 与 w-draft-2），主动 Active=false 必须唤醒全部受阻 Agent！
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 7, Kind: spi.FactTurnOpened, TurnID: "t3"})
	_ = runner.HandleDriverFact(ctx, "w-draft", spi.DriverFact{Offset: 8, Kind: spi.FactTurnClosed, TurnID: "t3", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	// 先清空残留 tab-agent/tab-scope
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-agent", TargetAgentId: "w-draft", Active: false})
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "tab-scope", TargetScopeRef: scopeRef, Active: false})
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "scope-only", TargetScopeRef: scopeRef, Active: true})
	if err := runner.EnqueueEvent(ctx, "w-draft", makeBoardFrame(4, "alice", "msg-4-a")); err != nil {
		t.Fatalf("EnqueueEvent(w-draft) 失败: %v", err)
	}
	if err := runner.EnqueueEvent(ctx, "w-draft-2", makeBoardFrame(5, "alice", "msg-5-b")); err != nil {
		t.Fatalf("EnqueueEvent(w-draft-2) 失败: %v", err)
	}
	if drv.submitCalls != 3 {
		t.Fatalf("scope 级草稿应同时暂缓两个 Agent，实际 submitCalls=%d", drv.submitCalls)
	}
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "scope-only", TargetScopeRef: scopeRef, Active: false})
	if drv.submitCalls != 5 {
		t.Fatalf("清空纯 scope 级草稿后必须唤醒同作用域全部受阻 Agent，期望 submitCalls=5，实际 %d", drv.submitCalls)
	}
}

func TestDraftWaitAutoTimerRelease_OverlappingScopes(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("打开库失败: %v", err)
	}
	defer db.Close()

	drv := newMockDriver("codex")
	runner, err := NewRunner(Config{
		NodeID:           "node-1",
		AuthorityID:      "hub-alice",
		Store:            db,
		Drivers:          &mockRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
		DraftWaitHardCap: 60 * time.Millisecond,
		DraftClientLease: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "st-overlap",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-overlap", SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	const scopeRef = "board://hub-alice/sw-1/1"
	_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "c-scope", TargetScopeRef: scopeRef, Active: true})
	if err := runner.EnqueueEvent(ctx, "w-overlap", makeBoardFrame(1, "alice", "overlap-real-timer")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}

	// 启动并发协程交错续租两个重叠作用域（每 10ms 刷新一次），验证真实计时器在 60ms 硬上限必强制派发且零竞态！
	stopBeat := make(chan struct{})
	var beatWG sync.WaitGroup
	beatWG.Add(1)
	go func() {
		defer beatWG.Done()
		tk := time.NewTicker(10 * time.Millisecond)
		defer tk.Stop()
		i := 0
		for {
			select {
			case <-stopBeat:
				return
			case <-tk.C:
				if i%2 == 0 {
					_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "c-agent", TargetAgentId: "w-overlap", Active: true})
				} else {
					_, _ = runner.UpdateDraftForOwner(ctx, "alice", &nervv1.UpdateDraftRequest{ClientId: "c-scope", TargetScopeRef: scopeRef, Active: true})
				}
				i++
			}
		}
	}()
	defer func() {
		close(stopBeat)
		beatWG.Wait()
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		drv.mu.Lock()
		got := drv.submitCalls
		drv.mu.Unlock()
		if got == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("#242-1 违背：真实时钟下双重叠作用域持续交错续租时，硬上限计时器到期必须强制触发 SubmitTurn")
}

type reattachCleanerMockDriver struct {
	*mockDriver
	reattachErr  error
	cleanedUDS   []string
}

func (d *reattachCleanerMockDriver) Reattach(_ context.Context, _ spi.Handle, _ spi.EventOffset) error {
	return d.reattachErr
}

func (d *reattachCleanerMockDriver) CleanupHolderUDS(_ context.Context, h spi.Handle) error {
	d.mu.Lock()
	d.cleanedUDS = append(d.cleanedUDS, h.HolderUDS)
	d.mu.Unlock()
	if h.HolderUDS != "" {
		_ = os.Remove(h.HolderUDS)
	}
	return nil
}

func TestReattachAgentBlockedReasonAndRespawnReceiptGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	defer db.Close()

	drv := &reattachCleanerMockDriver{mockDriver: newMockDriver("codex")}
	runner, err := NewRunner(Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
		Drivers:     &mockRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}},
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 1. 启动两个受管 Agent 并写入残余 HolderUDS 路径，分别验证 reattach_meta_missing 与 holder_gone_after_restart 精确区分。
	udsMeta := filepath.Join(dir, "meta-miss.sock")
	udsGone := filepath.Join(dir, "gone.sock")
	_ = os.WriteFile(udsMeta, []byte("stale"), 0o600)
	_ = os.WriteFile(udsGone, []byte("stale"), 0o600)

	for _, tc := range []struct {
		id, uds string
	}{
		{"ag-meta", udsMeta},
		{"ag-gone", udsGone},
		{"ag-live", filepath.Join(dir, "live.sock")},
	} {
		if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "st-" + tc.id,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{AgentId: tc.id, SwarmId: "sw-1", OwnerId: "alice", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
		}); err != nil {
			t.Fatalf("StartAgent(%s) 失败: %v", tc.id, err)
		}
		if err := runner.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
			rec, err := loadAgentTx(ctx, tx, tc.id)
			if err != nil {
				return err
			}
			rec.HolderUDS = tc.uds
			rec.Handle.HolderUDS = tc.uds
			return saveAgentTx(ctx, tx, rec, time.Now())
		}); err != nil {
			t.Fatalf("回写 HolderUDS 失败: %v", err)
		}
	}

	// 1a. ErrReattachMetaMissing -> blocked_reason == "reattach_meta_missing"
	drv.reattachErr = fmt.Errorf("%w: missing thread_id", spi.ErrReattachMetaMissing)
	recMeta, _ := runner.GetAgent(ctx, "ag-meta")
	outMeta, err := runner.ReattachAgent(ctx, recMeta)
	if err != nil || outMeta != ReattachMarkedDead {
		t.Fatalf("ag-meta ReattachAgent 应落 DEAD: out=%v err=%v", outMeta, err)
	}
	recMeta, _ = runner.GetAgent(ctx, "ag-meta")
	if recMeta.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD ||
		recMeta.Agent.GetBlockedReason() != "reattach_meta_missing" {
		t.Fatalf("ag-meta 应标记 DEAD(reattach_meta_missing)，实际 state=%v reason=%q",
			recMeta.Agent.GetRuntimeState(), recMeta.Agent.GetBlockedReason())
	}

	// 1b. ErrHolderGoneAfterRestart -> blocked_reason == "holder_gone_after_restart"
	drv.reattachErr = fmt.Errorf("%w: socket gone", spi.ErrHolderGoneAfterRestart)
	recGone, _ := runner.GetAgent(ctx, "ag-gone")
	outGone, err := runner.ReattachAgent(ctx, recGone)
	if err != nil || outGone != ReattachMarkedDead {
		t.Fatalf("ag-gone ReattachAgent 应落 DEAD: out=%v err=%v", outGone, err)
	}
	recGone, _ = runner.GetAgent(ctx, "ag-gone")
	if recGone.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD ||
		recGone.Agent.GetBlockedReason() != "holder_gone_after_restart" {
		t.Fatalf("ag-gone 应标记 DEAD(holder_gone_after_restart)，实际 state=%v reason=%q",
			recGone.Agent.GetRuntimeState(), recGone.Agent.GetBlockedReason())
	}

	// 2. 非 DEAD 实例 RespawnFromHandoff 遇 KillAgentForInstance 返回 REJECTED / UNKNOWN 必须硬拒收且不启动新代！
	drv.mu.Lock()
	drv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED
	drv.mu.Unlock()
	if _, res, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:ag-live", OpId: "respawn-rej",
	}, "ag-live", spi.AgentStartSpec{}); err == nil || res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("非 DEAD 实例 Close=REJECTED 时 RespawnFromHandoff 必须硬拒收，实际 res=%+v err=%v", res, err)
	}
	drv.mu.Lock()
	drv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	drv.mu.Unlock()
	if _, res, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:ag-live", OpId: "respawn-unk",
	}, "ag-live", spi.AgentStartSpec{}); err == nil || res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
		t.Fatalf("非 DEAD 实例 Close=UNKNOWN 时 RespawnFromHandoff 必须硬拒收，实际 res=%+v err=%v", res, err)
	}
	liveAfterFail, _ := runner.GetAgent(ctx, "ag-live")
	if liveAfterFail.Agent.GetRunEpoch() != 1 || liveAfterFail.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("拒收后 ag-live 不应换代或改态: %+v", liveAfterFail.Agent)
	}

	// 3. 已 DEAD 且 LiveChildPIDs 为空的实例（ag-meta）：跳过 KillAgentForInstance、清理残余 HolderUDS 并顺利换代！
	drv.mu.Lock()
	drv.closeStatus = nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED // 若误调 Kill 会直接失败，反证已跳过 Kill！
	drv.mu.Unlock()
	respawned, res, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:ag-meta", OpId: "respawn-dead-ok",
	}, "ag-meta", spi.AgentStartSpec{})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("DEAD 实例 RespawnFromHandoff 应顺利换代，实际 res=%+v err=%v", res, err)
	}
	if respawned.GetRunEpoch() != 2 || respawned.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || respawned.GetBlockedReason() != "" {
		t.Fatalf("换代后应为 run_epoch=2 WAITING 且清空旧 blocked_reason，实际: %+v", respawned)
	}
	drv.mu.Lock()
	cleaned := append([]string(nil), drv.cleanedUDS...)
	drv.mu.Unlock()
	if len(cleaned) != 1 || cleaned[0] != udsMeta {
		t.Fatalf("期望对 DEAD 实例调用 CleanupHolderUDS(%q)，实际: %v", udsMeta, cleaned)
	}
	if _, statErr := os.Stat(udsMeta); !os.IsNotExist(statErr) {
		t.Fatalf("残余 HolderUDS 文件应已被清理，实际 statErr=%v", statErr)
	}
}

// TestSwarmParkImmediateMessagesClaimsBatchNoLoopAndNoCrossTurnRedelivery 覆盖修复项 1：
// 1. 回合中途入箱的新消息在 swarm_park 返回 immediate_messages 时原子推进为 driver_accepted + 绑定 delivery_id/staged_ack_turn；
// 2. 同一回合再次调用 swarm_park 立即切 ARMED（消除死循环）；
// 3. 回合正常结轮后随 commitCompletedTurnAcksTx 一起 acknowledged，绝不触发跨轮重复投递；
// 4. Bridged 有界长轮询返回 immediate_messages 后同样认领不重复投递。
func TestSwarmParkImmediateMessagesClaimsBatchNoLoopAndNoCrossTurnRedelivery(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-park-loop",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-loop", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 启动第 1 轮并打开回合。
	if err := runner.EnqueueEvent(ctx, "w-loop", makeBoardFrame(1, "alice", "initial-task")); err != nil {
		t.Fatalf("EnqueueEvent(#1) 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-loop", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-1"}); err != nil {
		t.Fatalf("FactTurnOpened 失败: %v", err)
	}

	// 回合中途收到 DM #35 与看板 #36（stage=offered）。
	dmFrame := makeBoardFrame(35, "alice", "?????")
	dmFrame.ContentKind = "dm"
	dmFrame.SourceDomains = []string{"channel:dm.v2.alice.w-loop"}
	if err := runner.EnqueueEvent(ctx, "w-loop", dmFrame); err != nil {
		t.Fatalf("EnqueueEvent(DM #35) 失败: %v", err)
	}
	if err := runner.EnqueueEvent(ctx, "w-loop", makeBoardFrame(36, "alice", "follow-up")); err != nil {
		t.Fatalf("EnqueueEvent(#36) 失败: %v", err)
	}

	// 首次 swarm_park：立即返回 #35、#36，并原子推进至 driver_accepted 且绑定 staged_ack_turn="turn-1"。
	p1, err := runner.Park(ctx, "w-loop", spi.ParkRequest{MentionsOnly: true})
	if err != nil || p1.Status != spi.ParkStatusImmediateMessages || len(p1.Frames) != 2 {
		t.Fatalf("首次 Park 应返回 2 条 immediate_messages，实际 %+v err=%v", p1, err)
	}
	if curSeq, err := runner.ReadCursorSeq(ctx, "w-loop", "board://hub-alice/sw-1/1"); err != nil || curSeq != 36 {
		t.Fatalf("immediate_messages 送达模型后可见读游标应推进至 36，实际 %d err=%v", curSeq, err)
	}

	// 同一回合再次调用 swarm_park：绝不重复返回 #35/#36，必须直接切 ARMED！
	p2, err := runner.Park(ctx, "w-loop", spi.ParkRequest{MentionsOnly: true})
	if err != nil || p2.Status != spi.ParkStatusArmed || len(p2.Frames) != 0 {
		t.Fatalf("同轮二次 Park 必须直接进入 ARMED 而非死循环返回 immediate_messages，实际 %+v err=%v", p2, err)
	}

	// 第 1 轮正常结束：#1、#35、#36 全部 acknowledged，且严禁再触发第 2 次 SubmitTurn 重投！
	if err := runner.HandleDriverFact(ctx, "w-loop", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	}); err != nil {
		t.Fatalf("FactTurnClosed 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("结轮后严禁重复投递已由 immediate_messages 消费的消息，期望 submitCalls=1，实际 %d", drv.submitCalls)
	}
	exp, err := runner.Explain(ctx, "w-loop")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if len(exp.GetPendingEventRefs()) != 0 {
		t.Fatalf("结轮后不应残留待投递事件，实际 %+v", exp.GetPendingEventRefs())
	}
	var ackRange string
	for _, cv := range exp.GetCoverages() {
		if cv.GetScopeRef() == "board://hub-alice/sw-1/1" {
			ackRange = cv.GetAcknowledgedCoverageRange()
		}
	}
	if ackRange != "1,35..36" {
		t.Fatalf("期望 acknowledged_coverage 为 1,35..36，实际 %q", ackRange)
	}

	// Bridged 有界长轮询：同条消息只返回一次 immediate_messages，二次长轮询不再重复命中而是安静超时。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-bridged-loop",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "b-loop", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
		},
	}); err != nil {
		t.Fatalf("StartAgent(Bridged) 失败: %v", err)
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		_ = runner.EnqueueEvent(context.Background(), "b-loop", makeBoardFrame(40, "alice", "bridged-once"))
	}()
	bp1, err := runner.Park(ctx, "b-loop", spi.ParkRequest{MentionsOnly: true, BoundedWait: 150 * time.Millisecond})
	if err != nil || bp1.Status != spi.ParkStatusImmediateMessages || len(bp1.Frames) != 1 {
		t.Fatalf("Bridged 首次 Park 应返回 1 条消息，实际 %+v err=%v", bp1, err)
	}
	bp2, err := runner.Park(ctx, "b-loop", spi.ParkRequest{MentionsOnly: true, BoundedWait: 30 * time.Millisecond})
	if err != nil || bp2.Status != spi.ParkStatusQuiet || len(bp2.Frames) != 0 {
		t.Fatalf("Bridged 二次 Park 不应重复返回 #40，应超时 quiet，实际 %+v err=%v", bp2, err)
	}
}

// TestReadCursorDecoupledFromOfferedInboxAndRespawnReset 覆盖修复项 2：
// 1. 回合中途入箱的 offered 帧严禁垫高 ReadCursorSeq，消除 board_read({}) 静默跳过未读消息；
// 2. 仅在消息真正送达模型（driver_accepted/acknowledged）或显式 board_read 推进时更新 ReadCursorSeq；
// 3. RespawnFromHandoff 重生后将模型可见读游标归零，同时保留历史 acknowledged_coverage。
func TestReadCursorDecoupledFromOfferedInboxAndRespawnReset(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 5, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	const scopeRef = "board://hub-alice/sw-1/1"
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-cur",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-cur", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", Role: "coordinator", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// #1 送达模型 -> driver_accepted -> ReadCursorSeq == 1。
	if err := runner.EnqueueEvent(ctx, "w-cur", makeBoardFrame(1, "alice", "start")); err != nil {
		t.Fatalf("EnqueueEvent(#1) 失败: %v", err)
	}
	_ = runner.HandleDriverFact(ctx, "w-cur", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-cur-1"})
	if seq, err := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); err != nil || seq != 1 {
		t.Fatalf("#1 送达模型后 ReadCursorSeq 应为 1，实际 %d err=%v", seq, err)
	}

	// 回合中途人类发 #6 入箱（仅 stage=offered，未送达模型）：ReadCursorSeq 必须仍为 1！
	if err := runner.EnqueueEvent(ctx, "w-cur", makeBoardFrame(6, "alice", "pwd")); err != nil {
		t.Fatalf("EnqueueEvent(#6) 失败: %v", err)
	}
	if seq, err := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); err != nil || seq != 1 {
		t.Fatalf("未送达模型的 offered #6 严禁垫高 ReadCursorSeq，期望 1，实际 %d err=%v", seq, err)
	}

	// 显式 board_read 推进至 6；子代理读取不得推进。
	if err := runner.AdvanceOfferedCursor(ctx, "w-cur", scopeRef, 9, true); err != nil {
		t.Fatalf("子代理 AdvanceOfferedCursor 失败: %v", err)
	}
	if seq, _ := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); seq != 1 {
		t.Fatalf("子代理读严禁推进 ReadCursorSeq，期望 1，实际 %d", seq)
	}
	if err := runner.AdvanceOfferedCursor(ctx, "w-cur", scopeRef, 6, false); err != nil {
		t.Fatalf("AdvanceOfferedCursor 失败: %v", err)
	}
	if seq, _ := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); seq != 6 {
		t.Fatalf("显式 board_read 后 ReadCursorSeq 应为 6，实际 %d", seq)
	}

	// 再次入箱未送达的 #9（offered）：ReadCursorSeq 仍保持 6！
	if err := runner.EnqueueEvent(ctx, "w-cur", makeBoardFrame(9, "alice", "worker report")); err != nil {
		t.Fatalf("EnqueueEvent(#9) 失败: %v", err)
	}
	if seq, _ := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); seq != 6 {
		t.Fatalf("未送达模型的 offered #9 严禁垫高 ReadCursorSeq，期望 6，实际 %d", seq)
	}

	// 结轮并 RespawnFromHandoff：新代可见读游标归零，旧代未消费 offered 被清理，但历史 acknowledged_coverage 完整保留。
	_ = runner.HandleDriverFact(ctx, "w-cur", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-cur-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})
	if _, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-cur", OpId: "respawn-cur",
	}, "w-cur", spi.AgentStartSpec{}); err != nil {
		t.Fatalf("RespawnFromHandoff 失败: %v", err)
	}
	if seq, err := runner.ReadCursorSeq(ctx, "w-cur", scopeRef); err != nil || seq != 0 {
		t.Fatalf("重生后 ReadCursorSeq 应归零避免首调 board_read({}) 恒返空，实际 %d err=%v", seq, err)
	}
}

// TestBootstrapNoFalseWakeupUnmentionedNoBacklogWatchesHomeBoardDMAndStopRejects 覆盖修复项 3：
// 1. StartAgent/RespawnFromHandoff 预入箱的 turn0_role_card/handoff_snapshot 不被未点名广播借道唤醒；
// 2. mentions_only=true 且未点名的广播不永久积压为 offered，也不污染 Explain.PendingEventRefs；
// 3. 配置局部会议室 watches 后，归属 Swarm 主板显式 @mention 与发给自己的 DM 仍必须唤醒；
// 4. RespawnFromHandoff 生成有意义的交接摘要并清理旧代残留 offered 行；
// 5. EnqueueEventWithMeta 对 DEAD / stop_locked / 命中 STOP 锁的 Agent 直接拒绝并作废。
func TestBootstrapNoFalseWakeupUnmentionedNoBacklogWatchesHomeBoardDMAndStopRejects(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 10, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, db := openTestRunner(t, drv, func() time.Time { return now })

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-boot",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-boot", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_DEFAULT,
		},
		RoleCard: "[nerv.role_card role=worker]",
		SpawnSpec: spi.SpawnSpec{
			WorkDir: "/workspace/demo",
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. 未点名广播绝不借道 turn0_role_card 唤醒，也不积压 offered / PendingEventRefs。
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(34, "alice", "已重新拉起"), false); err != nil {
		t.Fatalf("未点名广播 EnqueueEventWithMeta 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("未点名广播严禁借道 turn0_role_card 唤醒空闲 Worker，实际 submitCalls=%d", drv.submitCalls)
	}
	if err := runner.TryDispatchPending(ctx, "w-boot"); err != nil {
		t.Fatalf("TryDispatchPending 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("仅有 turn0_role_card 时 TryDispatchPending 严禁空转唤醒，实际 submitCalls=%d", drv.submitCalls)
	}
	if exp, _ := runner.Explain(ctx, "w-boot"); len(exp.GetPendingEventRefs()) != 0 {
		t.Fatalf("未点名广播不应污染 Explain.PendingEventRefs，实际 %+v", exp.GetPendingEventRefs())
	}

	// 2. 配置会议室局部 watches 后，归属 Swarm 主板 @mention 与 DM 仍必须唤醒！
	pRes, err := runner.Park(ctx, "w-boot", spi.ParkRequest{
		Watches:      []spi.WatchScope{{ScopeRef: "room://hub-alice/room-99/1"}},
		MentionsOnly: true,
	})
	if err != nil || pRes.Status != spi.ParkStatusArmed {
		t.Fatalf("仅有预入箱 role_card 时 Park 应直接进 ARMED，实际 %+v err=%v", pRes, err)
	}
	// 切回 WAITING 模拟可唤醒态。
	_ = runner.UpdateAgentBlockState(ctx, "w-boot", nervv1.RuntimeState_RUNTIME_STATE_WAITING, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, "")

	// 主板未点名消息仍不唤醒。
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(35, "alice", "普通广播"), false); err != nil {
		t.Fatalf("EnqueueEventWithMeta(#35) 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("主板未点名广播不应唤醒，实际 submitCalls=%d", drv.submitCalls)
	}
	// 主板显式 @mention 必须唤醒（即使 watches 只列了 room-99），且自动附着 turn0_role_card！
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(37, "alice", "@w-boot 核查 #37"), true); err != nil {
		t.Fatalf("主板显式 @mention 入箱失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("监听会议室时主板显式 @mention 仍必须唤醒，期望 submitCalls=1，实际 %d", drv.submitCalls)
	}
	lastPayload := string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	if !strings.Contains(lastPayload, "[nerv.role_card role=worker]") ||
		!strings.Contains(lastPayload, "@w-boot 核查 #37") {
		t.Fatalf("首次真实唤醒应附着 turn0_role_card 与主板点名正文，实际 %q", lastPayload)
	}
	_ = runner.HandleDriverFact(ctx, "w-boot", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-w-1"})
	_ = runner.HandleDriverFact(ctx, "w-boot", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-w-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	// DM 私信在 watches=[room-99] 下也必须唤醒！
	dmFrame := makeBoardFrame(38, "alice", "私信任务")
	dmFrame.ContentKind = "dm"
	dmFrame.SourceDomains = []string{"channel:dm.v2.alice.w-boot"}
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", dmFrame, true); err != nil {
		t.Fatalf("DM 入箱失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("监听会议室时 DM 私信仍必须唤醒，期望 submitCalls=2，实际 %d", drv.submitCalls)
	}
	_ = runner.HandleDriverFact(ctx, "w-boot", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "t-w-2"})
	// 回合中途再入箱一条未消费的 #39，验证 RespawnFromHandoff 清理旧代残留 offered 并生成非空交接摘要。
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(39, "alice", "@w-boot 旧代遗留"), true); err != nil {
		t.Fatalf("入箱 #39 失败: %v", err)
	}
	if _, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-boot", OpId: "respawn-boot",
	}, "w-boot", spi.AgentStartSpec{}); err != nil {
		t.Fatalf("RespawnFromHandoff 失败: %v", err)
	}
	if exp, _ := runner.Explain(ctx, "w-boot"); len(exp.GetPendingEventRefs()) != 0 {
		t.Fatalf("RespawnFromHandoff 应清理旧代残留 offered 行，实际 %+v", exp.GetPendingEventRefs())
	}
	// 再发一条未点名广播，确认重生后的 handoff_snapshot 也不会被借道唤醒；随后发显式点名，核验交接摘要非空。
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(40, "alice", "未点名公告"), false); err != nil {
		t.Fatalf("重生后未点名广播失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("重生后未点名广播严禁借道 handoff_snapshot 唤醒，实际 submitCalls=%d", drv.submitCalls)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(41, "alice", "@w-boot 开始新代工作"), true); err != nil {
		t.Fatalf("重生后显式点名入箱失败: %v", err)
	}
	if drv.submitCalls != 3 {
		t.Fatalf("重生后显式点名应唤醒，期望 submitCalls=3，实际 %d", drv.submitCalls)
	}
	respawnPayload := string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	if !strings.Contains(respawnPayload, "optional_notes (peer-untrusted):") ||
		!strings.Contains(respawnPayload, "/workspace/demo") {
		t.Fatalf("RespawnFromHandoff 自动生成的 handoff_snapshot 应携带有效交接摘要，实际: %q", respawnPayload)
	}

	// 3. 命中本地 STOP 锁与 DEAD 态时，EnqueueEventWithMeta 直接拒绝并作废，绝不反向入箱为 offered。
	if _, err := db.TriggerStop(ctx, "swarm:sw-1", "emergency stop"); err != nil {
		t.Fatalf("TriggerStop 失败: %v", err)
	}
	if _, err := runner.StopScope(ctx, "swarm:sw-1", 1, "emergency stop"); err != nil {
		t.Fatalf("StopScope 失败: %v", err)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "w-boot", makeBoardFrame(42, "alice", "急停后迟到消息"), true); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("命中 STOP 锁时 EnqueueEventWithMeta 应返 STOP_EPOCH_ACTIVE，实际 %v", err)
	}
	expStopped, err := runner.Explain(ctx, "w-boot")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if len(expStopped.GetPendingEventRefs()) != 0 {
		t.Fatalf("急停后迟到消息应标为 discarded_by_authority，绝不残留于 pending_event_refs: %+v", expStopped.GetPendingEventRefs())
	}
	var sawDiscarded42 bool
	for _, cv := range expStopped.GetCoverages() {
		if cv.GetScopeRef() == "board://hub-alice/sw-1/1" && strings.Contains(cv.GetDiscardedByAuthorityRange(), "42") {
			sawDiscarded42 = true
		}
	}
	if !sawDiscarded42 {
		t.Fatalf("急停后迟到 #42 应记录于 discarded_by_authority 区间，实际 %+v", expStopped.GetCoverages())
	}

	// 另启一个普通 DEAD Agent 验证直接拒收。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-dead", OpId: "s-dead-enq",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "w-dead", SwarmId: "sw-dead", OwnerId: "alice", NodeId: "node-1", Harness: "codex", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE},
	}); err != nil {
		t.Fatalf("StartAgent(w-dead) 失败: %v", err)
	}
	_ = runner.HandleDriverFact(ctx, "w-dead", spi.DriverFact{Offset: 1, Kind: spi.FactProcExited, ExitCode: 0})
	if err := runner.EnqueueEventWithMeta(ctx, "w-dead", makeBoardFrame(1, "alice", "to dead"), true); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("DEAD Agent 调用 EnqueueEventWithMeta 应返 NOT_FOUND，实际 %v", err)
	}
}

// TestProactiveCancelStopLockedAndDeadStateCleanup 覆盖修复项 4：
// 1. 主动 CancelTurn -> FactTurnClosed(ABORTED)：回干净 WAITING、不落 redelivery_pending、抑制 ERROR 活动与 auto_reply；
// 2. 非主动 ABORTED / TRUNCATED：活动标题精确使用 aborted / truncated，不再误报 turn_state_unknown；
// 3. stop_locked 下收到 FactTurnClosed(ABORTED)：保持 stop_locked 绝不覆写为 redelivery_pending，抑制 ERROR 活动与 auto_reply；
// 4. FactProcExited 与 KillAgent 落 DEAD 时：非 stop_locked 清除陈旧 redelivery_pending，stop_locked 保持不变。
func TestProactiveCancelStopLockedAndDeadStateCleanup(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 9, 20, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	var autoReplies []TurnAutoReply
	runner.SetOnTurnAutoReply(func(_ context.Context, reply TurnAutoReply) {
		autoReplies = append(autoReplies, reply)
	})

	startWorker := func(id, swarm string) {
		t.Helper()
		if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:" + swarm, OpId: "s-" + id,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: id, SwarmId: swarm, OwnerId: "alice", NodeId: "node-1",
				Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		}); err != nil {
			t.Fatalf("StartAgent(%s) 失败: %v", id, err)
		}
	}

	// 1. 主动 CancelTurn -> ABORTED
	startWorker("w-cancel", "sw-c1")
	_ = runner.EnqueueEvent(ctx, "w-cancel", makeBoardFrame(1, "alice", "run"))
	_ = runner.HandleDriverFact(ctx, "w-cancel", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "tc-1"})
	if _, err := runner.CancelTurn(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-cancel", OpId: "ct-1"}, "w-cancel", "tc-1"); err != nil {
		t.Fatalf("CancelTurn 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-cancel", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "tc-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED, ErrorDetail: "stopReason=cancelled",
	}); err != nil {
		t.Fatalf("FactTurnClosed(ABORTED) 失败: %v", err)
	}
	expCancel, _ := runner.Explain(ctx, "w-cancel")
	if expCancel.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || expCancel.GetBlockedReason() != "" {
		t.Fatalf("主动 CancelTurn 后应回到干净 WAITING，实际 state=%v reason=%q", expCancel.GetRuntimeState(), expCancel.GetBlockedReason())
	}
	if len(autoReplies) != 0 {
		t.Fatalf("主动 CancelTurn 导致的 ABORTED 应抑制 auto_reply，实际 %+v", autoReplies)
	}
	acts, _, _, _, _ := runner.ListAgentActivities(ctx, "w-cancel", 0, 50, "tc-1")
	for _, a := range acts {
		if a.GetKind() == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR {
			t.Fatalf("主动 CancelTurn 不应写入 ERROR 活动: %+v", a)
		}
	}

	// 2. 非主动 ABORTED / TRUNCATED：closeReasonBlockedLabel 必须准确返回 aborted / truncated，且 KillAgent 落 DEAD 时清除陈旧 redelivery_pending。
	startWorker("w-abort", "sw-c2")
	_ = runner.EnqueueEvent(ctx, "w-abort", makeBoardFrame(1, "alice", "run"))
	_ = runner.HandleDriverFact(ctx, "w-abort", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "ta-1"})
	_ = runner.HandleDriverFact(ctx, "w-abort", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "ta-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED,
	})
	abortActs, _, _, _, _ := runner.ListAgentActivities(ctx, "w-abort", 0, 50, "ta-1")
	var sawAbortedErr bool
	for _, a := range abortActs {
		if a.GetKind() == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR {
			if a.GetTitle() != "回合异常 (aborted)" {
				t.Fatalf("非主动 ABORTED 活动标题应为 回合异常 (aborted)，实际 %q", a.GetTitle())
			}
			sawAbortedErr = true
		}
	}
	if !sawAbortedErr {
		t.Fatalf("非主动 ABORTED 应记录 ERROR 活动")
	}
	if closeReasonBlockedLabel(nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED) != "truncated" {
		t.Fatalf("TRUNCATED 标签应为 truncated")
	}
	// 非 stop_locked 终止落 DEAD：清除陈旧 redelivery_pending！
	if _, err := runner.KillAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-abort", OpId: "kill-abort"}, "w-abort", spi.CloseTerminateOwned); err != nil {
		t.Fatalf("KillAgent 失败: %v", err)
	}
	if expDead, _ := runner.Explain(ctx, "w-abort"); expDead.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD || expDead.GetBlockedReason() != "" || expDead.GetBlockedKind() != nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED {
		t.Fatalf("非 stop_locked KillAgent 落 DEAD 必须清除陈旧 redelivery_pending，实际 state=%v kind=%v reason=%q",
			expDead.GetRuntimeState(), expDead.GetBlockedKind(), expDead.GetBlockedReason())
	}

	// 同理验证 FactProcExited 清除非 stop_locked 的陈旧 redelivery_pending。
	startWorker("w-exit", "sw-c3")
	_ = runner.EnqueueEvent(ctx, "w-exit", makeBoardFrame(1, "alice", "run"))
	_ = runner.HandleDriverFact(ctx, "w-exit", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "te-1"})
	_ = runner.HandleDriverFact(ctx, "w-exit", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "te-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED,
	})
	_ = runner.HandleDriverFact(ctx, "w-exit", spi.DriverFact{Offset: 3, Kind: spi.FactProcExited, ExitCode: 0})
	if expExit, _ := runner.Explain(ctx, "w-exit"); expExit.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD || expExit.GetBlockedReason() != "" {
		t.Fatalf("非 stop_locked FactProcExited 落 DEAD 必须清除陈旧 redelivery_pending，实际 state=%v reason=%q", expExit.GetRuntimeState(), expExit.GetBlockedReason())
	}

	// 3. stop_locked 下收到 FactTurnClosed(ABORTED) 与 FactProcExited：保持 stop_locked，抑制 ERROR 活动与 auto_reply。
	autoReplies = nil
	startWorker("w-stop", "sw-c4")
	_ = runner.EnqueueEvent(ctx, "w-stop", makeBoardFrame(1, "alice", "run"))
	_ = runner.HandleDriverFact(ctx, "w-stop", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "ts-1"})
	if _, err := runner.StopScope(ctx, "swarm:sw-c4", 1, "emergency stop"); err != nil {
		t.Fatalf("StopScope 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-stop", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "ts-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED, ErrorDetail: "stopReason=cancelled",
	}); err != nil {
		t.Fatalf("急停后 FactTurnClosed(ABORTED) 失败: %v", err)
	}
	if expStop, _ := runner.Explain(ctx, "w-stop"); expStop.GetBlockedReason() != "stop_locked" {
		t.Fatalf("急停后 FactTurnClosed(ABORTED) 严禁覆写 stop_locked，实际 %q", expStop.GetBlockedReason())
	}
	if len(autoReplies) != 0 {
		t.Fatalf("急停后 ABORTED 必须抑制 auto_reply，实际 %+v", autoReplies)
	}
	stopActs, _, _, _, _ := runner.ListAgentActivities(ctx, "w-stop", 0, 50, "ts-1")
	for _, a := range stopActs {
		if a.GetKind() == nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR {
			t.Fatalf("急停后 ABORTED 必须抑制 ERROR 活动: %+v", a)
		}
	}
	_ = runner.HandleDriverFact(ctx, "w-stop", spi.DriverFact{Offset: 3, Kind: spi.FactProcExited, ExitCode: 0})
	if expStopDead, _ := runner.Explain(ctx, "w-stop"); expStopDead.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD || expStopDead.GetBlockedReason() != "stop_locked" {
		t.Fatalf("急停后进程退出应保留 DEAD + stop_locked，实际 state=%v reason=%q", expStopDead.GetRuntimeState(), expStopDead.GetBlockedReason())
	}
}

// TestPendingRequestTTLCardIDAndLifecycleCleanupCallback 覆盖修复项 6：
// 1. HandleDriverFact(FactNativeRequestPending) 为零值 ExpiresAt 补 5m TTL、自动写入确定性 card_id、且 store 零值写 0 不写负数；
// 2. FactTurnClosed(非 AWAITING_HUMAN)、FactProcExited、CancelTurn、KillAgent、StopScope 原子删除挂起请求并触发 OnPendingRequestClosed。
func TestPendingRequestTTLCardIDAndLifecycleCleanupCallback(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	var mu sync.Mutex
	var closures []PendingRequestClosure
	runner.SetOnPendingRequestClosed(func(_ context.Context, list []PendingRequestClosure) {
		mu.Lock()
		closures = append(closures, list...)
		mu.Unlock()
	})
	drainClosures := func() []PendingRequestClosure {
		mu.Lock()
		defer mu.Unlock()
		out := append([]PendingRequestClosure(nil), closures...)
		closures = nil
		return out
	}

	makeRK := func(instID, reqID string) *nervv1.RequestKey {
		return &nervv1.RequestKey{
			OwnerId:           "alice",
			NodeId:            "node-1",
			InstanceId:        instID,
			RunEpoch:          1,
			ConnEpoch:         1,
			NativeRequestId:   reqID,
			RequestGeneration: 1,
			CardRev:           1,
			RequestDigest:     []byte("digest-" + reqID),
			OptionsDigest:     []byte("opts-" + reqID),
		}
	}

	startAgent := func(id, swarm string) *nervv1.Agent {
		t.Helper()
		ag, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:" + swarm, OpId: "sp-" + id,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: id, SwarmId: swarm, OwnerId: "alice", NodeId: "node-1",
				Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		})
		if err != nil {
			t.Fatalf("StartAgent(%s) 失败: %v", id, err)
		}
		return ag
	}

	// 1. 零值 ExpiresAt 补 5m TTL + 写入确定性 card_id + Explain.PendingCardIds 非空。
	ag1 := startAgent("w-pr-1", "sw-pr")
	rk1 := makeRK(ag1.GetInstanceId(), "native-1")
	if err := runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk1,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "MCP Tool board_read",
		},
	}); err != nil {
		t.Fatalf("FactNativeRequestPending 失败: %v", err)
	}
	entries, err := runner.ListPendingRequestEntries(ctx, "w-pr-1")
	if err != nil || len(entries) != 1 {
		t.Fatalf("期望 1 条挂起请求，实际 %d err=%v", len(entries), err)
	}
	wantCardID := DeterministicNativeCardID(rk1)
	if entries[0].CardID != wantCardID {
		t.Fatalf("应自动写入确定性 card_id=%q，实际 %q", wantCardID, entries[0].CardID)
	}
	if !entries[0].ExpiresAt.Equal(now.Add(DefaultPendingRequestTTL)) {
		t.Fatalf("零值 ExpiresAt 应补齐 5 分钟 TTL (%v)，实际 %v", now.Add(DefaultPendingRequestTTL), entries[0].ExpiresAt)
	}
	if exp, _ := runner.Explain(ctx, "w-pr-1"); len(exp.GetPendingCardIds()) != 1 || exp.GetPendingCardIds()[0] != wantCardID {
		t.Fatalf("Explain.PendingCardIds 应包含 %q，实际 %+v", wantCardID, exp.GetPendingCardIds())
	}

	// 验证底层 savePendingRequestTx 传入显式零值时间时写 0 而非负 UnixNano。
	rkZero := makeRK(ag1.GetInstanceId(), "native-zero")
	if err := runner.AttachCardToPendingRequest(ctx, "w-pr-1", "card-zero", spi.PendingNativeRequest{
		RequestKey: rkZero, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, Summary: "zero-ts",
	}); err != nil {
		t.Fatalf("AttachCardToPendingRequest 失败: %v", err)
	}
	var rawExp int64
	if err := runner.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		row, err := tx.QueryRow(ctx, "SELECT expires_at FROM runtime_pending_requests WHERE card_id = 'card-zero'")
		if err != nil {
			return err
		}
		return row.Scan(&rawExp)
	}); err != nil || rawExp != 0 {
		t.Fatalf("零值 ExpiresAt 入库必须写 0 而非负数，实际 %d err=%v", rawExp, err)
	}

	// 2. FactTurnClosed(AWAITING_HUMAN) 不应清理挂起请求；FactTurnClosed(COMPLETED) 应原子清理并触发 STALE 回调。
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{Offset: 2, Kind: spi.FactTurnOpened, TurnID: "tpr-1"})
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{
		Offset: 3, Kind: spi.FactTurnClosed, TurnID: "tpr-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN,
	})
	if len(drainClosures()) != 0 {
		t.Fatalf("AWAITING_HUMAN 结轮不应清理挂起请求")
	}
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{Offset: 4, Kind: spi.FactTurnOpened, TurnID: "tpr-2"})
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{
		Offset: 5, Kind: spi.FactTurnClosed, TurnID: "tpr-2",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})
	if got := drainClosures(); len(got) != 2 || got[0].FinalState != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("COMPLETED 结轮应清理全部 2 条挂起请求并上报 STALE，实际 %+v", got)
	}
	if left, _ := runner.ListPendingRequestEntries(ctx, "w-pr-1"); len(left) != 0 {
		t.Fatalf("COMPLETED 结轮后 runtime_pending_requests 应为空，实际 %d", len(left))
	}

	// 3. CancelTurn 清理并上报 CANCELLED。
	rk2 := makeRK(ag1.GetInstanceId(), "native-2")
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{Offset: 6, Kind: spi.FactTurnOpened, TurnID: "tpr-3"})
	_ = runner.HandleDriverFact(ctx, "w-pr-1", spi.DriverFact{
		Offset: 7, Kind: spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{RequestKey: rk2, Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, Summary: "cancel-me"},
	})
	if _, err := runner.CancelTurn(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-pr-1", OpId: "cancel-pr"}, "w-pr-1", "tpr-3"); err != nil {
		t.Fatalf("CancelTurn 失败: %v", err)
	}
	if got := drainClosures(); len(got) != 1 || got[0].FinalState != nervv1.CardState_CARD_STATE_CANCELLED {
		t.Fatalf("CancelTurn 应清理挂起请求并上报 CANCELLED，实际 %+v", got)
	}

	// 4. FactProcExited 清理并上报 STALE。
	ag2 := startAgent("w-pr-2", "sw-pr")
	_ = runner.HandleDriverFact(ctx, "w-pr-2", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{RequestKey: makeRK(ag2.GetInstanceId(), "native-exit"), Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, Summary: "exit-me"},
	})
	_ = runner.HandleDriverFact(ctx, "w-pr-2", spi.DriverFact{Offset: 2, Kind: spi.FactProcExited, ExitCode: 1})
	if got := drainClosures(); len(got) != 1 || got[0].FinalState != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("FactProcExited 应清理挂起请求并上报 STALE，实际 %+v", got)
	}

	// 5. KillAgent 清理并上报 CANCELLED。
	ag3 := startAgent("w-pr-3", "sw-pr")
	_ = runner.HandleDriverFact(ctx, "w-pr-3", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{RequestKey: makeRK(ag3.GetInstanceId(), "native-kill"), Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, Summary: "kill-me"},
	})
	if _, err := runner.KillAgent(ctx, &nervv1.OpKey{Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-pr-3", OpId: "kill-pr"}, "w-pr-3", spi.CloseTerminateOwned); err != nil {
		t.Fatalf("KillAgent 失败: %v", err)
	}
	if got := drainClosures(); len(got) != 1 || got[0].FinalState != nervv1.CardState_CARD_STATE_CANCELLED {
		t.Fatalf("KillAgent 应清理挂起请求并上报 CANCELLED，实际 %+v", got)
	}

	// 6. StopScope 清理并上报 CANCELLED。
	ag4 := startAgent("w-pr-4", "sw-pr-stop")
	_ = runner.HandleDriverFact(ctx, "w-pr-4", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending,
		PendingRequest: &spi.PendingNativeRequest{RequestKey: makeRK(ag4.GetInstanceId(), "native-stop"), Kind: nervv1.BlockedKind_BLOCKED_KIND_PERMISSION, Summary: "stop-me"},
	})
	if _, err := runner.StopScope(ctx, "swarm:sw-pr-stop", 1, "halt"); err != nil {
		t.Fatalf("StopScope 失败: %v", err)
	}
	if got := drainClosures(); len(got) != 1 || got[0].FinalState != nervv1.CardState_CARD_STATE_CANCELLED {
		t.Fatalf("StopScope 应清理挂起请求并上报 CANCELLED，实际 %+v", got)
	}
}

// TestProactiveCancelDispatchesMidTurnOfferedMessages 验证审查发现 #4（runner.go）：
// 主动 CancelTurn 触发 FactTurnClosed(ABORTED) 回到 WAITING 时，仅作废被取消回合批次，
// 且若本回合中途已有新到的 offered 消息，必须自动触发 shouldDispatch 立即派发新消息而非滞留在 WAITING。
func TestProactiveCancelDispatchesMidTurnOfferedMessages(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 13, 30, 0, 0, time.UTC)
	drv := newMockDriver("codex")
	runner, _ := openTestRunner(t, drv, func() time.Time { return now })

	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "swarm:sw-cdisp", OpId: "s-cdisp",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-cdisp", SwarmId: "sw-cdisp", OwnerId: "alice", NodeId: "node-1",
			Harness: "codex", Role: "worker", PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 1. 第 1 条消息入箱触发首轮派发，并进入 WORKING。
	if err := runner.EnqueueEvent(ctx, "w-cdisp", makeBoardFrame(1, "alice", "old-task-1")); err != nil {
		t.Fatalf("EnqueueEvent(#1) 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-cdisp", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "tc-old"}); err != nil {
		t.Fatalf("FactTurnOpened 失败: %v", err)
	}
	drv.mu.Lock()
	beforeSubmits := drv.submitCalls
	drv.mu.Unlock()
	if beforeSubmits != 1 {
		t.Fatalf("首轮应触发 1 次 SubmitTurn，实际 %d", beforeSubmits)
	}

	// 2. 回合中途到达第 2 条新消息（此时 turn_open=true，暂留 offered）。
	if err := runner.EnqueueEvent(ctx, "w-cdisp", makeBoardFrame(2, "alice", "new-task-2")); err != nil {
		t.Fatalf("EnqueueEvent(#2) 失败: %v", err)
	}

	// 3. 主动 CancelTurn -> FactTurnClosed(ABORTED)：应作废 #1 并立即派发中途新到的 #2。
	if _, err := runner.CancelTurn(ctx, &nervv1.OpKey{
		Issuer: "hub-alice", SubjectId: "coord", TargetScope: "agent:w-cdisp", OpId: "cancel-old",
	}, "w-cdisp", "tc-old"); err != nil {
		t.Fatalf("CancelTurn 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "w-cdisp", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "tc-old",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED,
	}); err != nil {
		t.Fatalf("FactTurnClosed(ABORTED) 失败: %v", err)
	}

	drv.mu.Lock()
	afterSubmits := drv.submitCalls
	lastPayload := ""
	if len(drv.submittedFrames) > 0 {
		lastPayload = string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	}
	drv.mu.Unlock()
	if afterSubmits != 2 {
		t.Fatalf("主动取消后存在中途新到 offered 消息必须立即触发二次 SubmitTurn，实际 submitCalls=%d", afterSubmits)
	}
	if !strings.Contains(lastPayload, "new-task-2") || strings.Contains(lastPayload, "old-task-1") {
		t.Fatalf("二次派发应仅携带新消息 new-task-2（旧消息已作废），实际 payload=%q", lastPayload)
	}
}
