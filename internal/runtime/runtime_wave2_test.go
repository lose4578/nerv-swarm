package runtime

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

type fakeCardLifecycleBus struct {
	mu      sync.Mutex
	opened  []*nervv1.CardOpenedEvent
	results []*nervv1.CardResultReportedEvent
}

func (b *fakeCardLifecycleBus) Submit(context.Context, string, *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (b *fakeCardLifecycleBus) PublishControl(_ context.Context, _ string, env *nervv1.CanonicalEnvelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch env.GetPayloadType() {
	case supervisor.PayloadTypeCardOpened:
		var ev nervv1.CardOpenedEvent
		if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
			return err
		}
		b.opened = append(b.opened, &ev)
	case supervisor.PayloadTypeCardResult:
		var ev nervv1.CardResultReportedEvent
		if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
			return err
		}
		b.results = append(b.results, &ev)
	}
	return nil
}

func (b *fakeCardLifecycleBus) SubscribeControl(context.Context, string, string) (spi.ControlSubscription, error) {
	return &noopControlSub{ch: make(chan spi.ControlMessage)}, nil
}

func (b *fakeCardLifecycleBus) snapshot() ([]*nervv1.CardOpenedEvent, []*nervv1.CardResultReportedEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	op := append([]*nervv1.CardOpenedEvent(nil), b.opened...)
	rs := append([]*nervv1.CardResultReportedEvent(nil), b.results...)
	return op, rs
}

// TestRuntimePendingRequestCardIDDefaultTTLAndClosedReporting 验证：
// 1. 驱动上报零值 ExpiresAt 的挂起原生请求时，本地自动补齐 5m 默认 TTL 并落盘一致的确定性 card_id；
// 2. 回合取消/进程退出清理挂起请求时，SetOnPendingRequestClosed -> Supervisor.ReportPendingRequestClosed 自动向 Hub 上报 card.result。
func TestRuntimePendingRequestCardIDDefaultTTLAndClosedReporting(t *testing.T) {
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

	baseNow := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	bus := &fakeCardLifecycleBus{}
	rt, err := New(Config{
		NodeID:      "node-w2",
		AuthorityID: "hub-w2",
		Store:       db,
		Drivers:     fakeRuntimeRegistry{d: fakeRuntimeDriver{}},
		ControlBus:  bus,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			return 1, 1, 1
		},
		Now: func() time.Time { return baseNow },
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	defer rt.Close()

	if _, _, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-w2", SubjectId: "alice", TargetScope: "agent:w-perm", OpId: "start-perm",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-perm", SwarmId: "sw-w2", OwnerId: "alice", NodeId: "node-w2",
			Harness: "sdk", InstanceId: "inst-w-perm-1", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	reqDigest := sha256.Sum256([]byte("run-ls"))
	optDigest := sha256.Sum256([]byte("allow_once|reject_once"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-w2", InstanceId: "inst-w-perm-1",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "perm-1", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	wantCardID := delivery.DeterministicNativeCardID(rk)

	// 故意传入零值 ExpiresAt，验证自动补齐 DefaultPendingRequestTTL 且 card_id 对齐。
	if err := rt.Runner.HandleDriverFact(ctx, "w-perm", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-w-perm-1", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "execute shell",
		},
	}); err != nil {
		t.Fatalf("HandleDriverFact(Pending) 失败: %v", err)
	}

	entries, err := rt.Runner.ListPendingRequestEntries(ctx, "w-perm")
	if err != nil || len(entries) != 1 {
		t.Fatalf("期望本地存在 1 条挂起请求，实际 entries=%+v err=%v", entries, err)
	}
	if entries[0].CardID != wantCardID {
		t.Fatalf("本地挂起请求 card_id 应为 %q，实际 %q", wantCardID, entries[0].CardID)
	}
	wantExpiry := baseNow.Add(delivery.DefaultPendingRequestTTL)
	if !entries[0].ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("本地挂起请求 ExpiresAt 应补齐默认 5m (%v)，实际 %v", wantExpiry, entries[0].ExpiresAt)
	}

	opened, results := bus.snapshot()
	if len(opened) != 1 || opened[0].GetCardId() != wantCardID || !opened[0].GetExpiresAt().AsTime().Equal(wantExpiry) {
		t.Fatalf("card.open 卡片 ID 或过期时间不符: %+v", opened)
	}
	if len(results) != 0 {
		t.Fatalf("挂起期间不应上报 card.result，实际 %+v", results)
	}

	// 模拟进程退出触发本地挂起请求清理，必须经 SetOnPendingRequestClosed 上报 card.result(STALE)。
	if err := rt.Runner.HandleDriverFact(ctx, "w-perm", spi.DriverFact{
		Offset: 2, Kind: spi.FactProcExited, InstanceID: "inst-w-perm-1", RunEpoch: 1, ConnEpoch: 1,
	}); err != nil {
		t.Fatalf("HandleDriverFact(ProcExited) 失败: %v", err)
	}

	_, results = bus.snapshot()
	if len(results) != 1 {
		t.Fatalf("进程退出清理挂起请求后应上报 1 条 card.result，实际 %d 条: %+v", len(results), results)
	}
	if results[0].GetCardId() != wantCardID || results[0].GetFinalState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("上报的 card.result 不符预期: got=%+v wantCardID=%q wantState=STALE", results[0], wantCardID)
	}
}

// TestRuntimeStartupReconcileReportsExpiredPendingRequestsToHub 验证接线顺序（#28）：
// SetOnPendingRequestClosed 在 rt.Start -> ReconcileOnStartup 之前注册，启动期清理的过期挂起权限卡立即上报 Hub。
func TestRuntimeStartupReconcileReportsExpiredPendingRequestsToHub(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	anchorPath := filepath.Join(dir, "anchor.json")

	// 1. 首次启动并在本地写入一条带 5m TTL 的挂起请求，然后关闭运行时（模拟重启前残留）。
	t0 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	db1, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       dbPath,
		Anchor:     localstore.NewFileAnchor(anchorPath),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState(1) 失败: %v", err)
	}
	rt1, err := New(Config{
		NodeID:      "node-reconcile",
		AuthorityID: "hub-reconcile",
		Store:       db1,
		Drivers:     fakeRuntimeRegistry{d: fakeRuntimeDriver{}},
		ControlBus:  &fakeCardLifecycleBus{},
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			return 1, 1, 1
		},
		Now: func() time.Time { return t0 },
	})
	if err != nil {
		t.Fatalf("runtime.New(1) 失败: %v", err)
	}
	if _, _, err := rt1.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-reconcile", SubjectId: "alice", TargetScope: "agent:w-rec", OpId: "start-rec",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-rec", SwarmId: "sw-rec", OwnerId: "alice", NodeId: "node-reconcile",
			Harness: "sdk", InstanceId: "inst-w-rec-1", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	reqDigest := sha256.Sum256([]byte("expired-op"))
	optDigest := sha256.Sum256([]byte("allow_once"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-reconcile", InstanceId: "inst-w-rec-1",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "perm-exp-startup", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	wantCardID := delivery.DeterministicNativeCardID(rk)
	if err := rt1.Runner.HandleDriverFact(ctx, "w-rec", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-w-rec-1", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "will expire before restart",
			ExpiresAt:  t0.Add(time.Minute),
		},
	}); err != nil {
		t.Fatalf("HandleDriverFact 失败: %v", err)
	}
	_ = rt1.Close()
	_ = db1.Close()

	// 2. 模拟 10 分钟后节点重启，rt2.Start(ctx) 执行 ReconcileOnStartup 必须触发 card.result 上报。
	t1 := t0.Add(10 * time.Minute)
	db2, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       dbPath,
		Anchor:     localstore.NewFileAnchor(anchorPath),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState(2) 失败: %v", err)
	}
	defer db2.Close()

	bus2 := &fakeCardLifecycleBus{}
	rt2, err := New(Config{
		NodeID:      "node-reconcile",
		AuthorityID: "hub-reconcile",
		Store:       db2,
		Drivers:     fakeRuntimeRegistry{d: fakeRuntimeDriver{}},
		ControlBus:  bus2,
		Now:         func() time.Time { return t1 },
	})
	if err != nil {
		t.Fatalf("runtime.New(2) 失败: %v", err)
	}
	defer rt2.Close()

	if err := rt2.Start(ctx); err != nil {
		t.Fatalf("rt2.Start(ReconcileOnStartup) 失败: %v", err)
	}

	_, results := bus2.snapshot()
	if len(results) == 0 {
		t.Fatalf("启动对账清理过期/死亡挂起请求后，必须通过已接线的 OnPendingRequestClosed 上报 card.result，实际 0 条")
	}
	if results[0].GetCardId() != wantCardID {
		t.Fatalf("启动对账上报的 card_id 应为 %q，实际 %q", wantCardID, results[0].GetCardId())
	}
}
