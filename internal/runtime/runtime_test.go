package runtime

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

type fakeCardOpenBus struct {
	mu           sync.Mutex
	failNext     int
	published    []*nervv1.CardOpenedEvent
	publishCalls int
}

func (b *fakeCardOpenBus) Submit(context.Context, string, *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (b *fakeCardOpenBus) PublishControl(_ context.Context, _ string, env *nervv1.CanonicalEnvelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.publishCalls++
	if b.failNext > 0 {
		b.failNext--
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "simulated WAN DERP jitter")
	}
	if env.GetPayloadType() == supervisor.PayloadTypeCardOpened {
		ev := &nervv1.CardOpenedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil {
			return err
		}
		b.published = append(b.published, ev)
	}
	return nil
}

func (b *fakeCardOpenBus) SubscribeControl(context.Context, string, string) (spi.ControlSubscription, error) {
	return &noopControlSub{ch: make(chan spi.ControlMessage)}, nil
}

func (b *fakeCardOpenBus) openedCards() []*nervv1.CardOpenedEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*nervv1.CardOpenedEvent, len(b.published))
	copy(out, b.published)
	return out
}

type noopControlSub struct {
	ch   chan spi.ControlMessage
	once sync.Once
}

func (s *noopControlSub) Events() <-chan spi.ControlMessage     { return s.ch }
func (s *noopControlSub) Ack(context.Context, spi.ControlMessage) error { return nil }
func (s *noopControlSub) Close() error {
	s.once.Do(func() { close(s.ch) })
	return nil
}

type fakeRuntimeDriver struct{}

func (fakeRuntimeDriver) Probe(context.Context, spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	return &nervv1.CapabilityEvidence{Binary: "sdk"}, nil
}
func (fakeRuntimeDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{DriverName: "sdk", InstanceID: spec.InstanceID, RunEpoch: spec.RunEpoch, ConnEpoch: 1, ControlRev: 1},
		&nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) Adopt(context.Context, *nervv1.OpKey, spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return spi.AdoptResult{}, nil, nil
}
func (fakeRuntimeDriver) Bridge(context.Context, *nervv1.OpKey, spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, nil, nil
}
func (fakeRuntimeDriver) ForkFromHandoff(context.Context, *nervv1.OpKey, spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, nil, nil
}
func (fakeRuntimeDriver) Observe(context.Context, spi.SessionLocator) (spi.ObserverHandle, error) {
	return spi.ObserverHandle{}, nil
}
func (fakeRuntimeDriver) Resume(context.Context, *nervv1.OpKey, spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, nil, nil
}
func (fakeRuntimeDriver) Close(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.CloseMode) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) SubmitTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) CancelTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.TurnID) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) ListPending(context.Context, spi.Handle) ([]spi.PendingNativeRequest, error) {
	return nil, nil
}
func (fakeRuntimeDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, _ *nervv1.RequestKey, _ spi.PermissionDecision) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (fakeRuntimeDriver) StreamEvents(context.Context, spi.Handle, spi.EventOffset) (spi.DriverFactsStream, error) {
	return nil, nil
}
func (fakeRuntimeDriver) Quiesce(context.Context, spi.Handle) (nervv1.QuiesceState, error) {
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}
func (fakeRuntimeDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN}, nil
}

type fakeRuntimeRegistry struct{ d spi.HarnessDriver }

func (r fakeRuntimeRegistry) Register(string, spi.HarnessDriver) error { return nil }
func (r fakeRuntimeRegistry) Get(string) (spi.HarnessDriver, bool)     { return r.d, true }
func (r fakeRuntimeRegistry) List() []string                           { return []string{"sdk"} }

func TestRuntimeFacadeWiringAndBaselineExports(t *testing.T) {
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

	rt, err := New(Config{
		NodeID:      "node-local",
		AuthorityID: "hub-local",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	defer rt.Close()

	if err := rt.Start(ctx); err != nil {
		t.Fatalf("rt.Start 失败: %v", err)
	}

	if got := len(rt.MCPPool.ActiveEndpoints()); got != 4 {
		t.Fatalf("Wave 1 默认活跃 MCP 端点数应为 4，实际 %d", got)
	}
	hashes, err := GoldenHashes()
	if err != nil || len(hashes) != 4 {
		t.Fatalf("GoldenHashes 异常: len=%d err=%v", len(hashes), err)
	}
	hdr, err := RenderTurn0Header("coordinator", nervv1.PromptMode_PROMPT_MODE_DEFAULT, "")
	if err != nil || hdr == "" {
		t.Fatalf("RenderTurn0Header 失败: hdr=%q err=%v", hdr, err)
	}
	if ExportSkillMarkdown() == "" || BaselineDigest() == "" {
		t.Fatalf("ExportSkillMarkdown 或 BaselineDigest 为空")
	}
	if ep, sha := rt.MCPPool.EndpointMeta(nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER); ep != mcp.PathGatekeeper || sha != hashes[mcp.PathGatekeeper] {
		t.Fatalf("EndpointMeta 与 Golden 哈希不匹配: ep=%q sha=%q", ep, sha)
	}
}

func TestCardOpenNeverPublishesFailClosedSentinelAndRetriesIdempotently(t *testing.T) {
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

	var verCalls atomic.Int32
	bus := &fakeCardOpenBus{failNext: 1} // 第 1 次真实发布也模拟 DERP 抖动失败，验证确定性 CardId 退避重试。
	rt, err := New(Config{
		NodeID:                      "node-tr-mac",
		AuthorityID:                 "hub-cs8000d",
		Store:                       db,
		Drivers:                     fakeRuntimeRegistry{d: fakeRuntimeDriver{}},
		ControlBus:                  bus,
		CardOpenRetryInitialBackoff: 10 * time.Millisecond,
		CardOpenRetryMaxAttempts:    10,
		VersionProvider: func(context.Context, string) (uint64, uint64, uint64) {
			n := verCalls.Add(1)
			if n <= 2 {
				// 模拟冷启跨广域网超时返回的 ^uint64(0) fail-closed 哨兵值！
				return ^uint64(0), ^uint64(0), ^uint64(0)
			}
			return 2, 3, 4
		},
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	defer rt.Close()

	if _, _, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-cs8000d", SubjectId: "alice", TargetScope: "agent:w-mac", OpId: "start-mac",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "w-mac", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-tr-mac",
			Harness: "sdk", InstanceId: "inst-mac", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	reqDigest := sha256.Sum256([]byte("exec-cmd"))
	optDigest := sha256.Sum256([]byte("allow_once|deny"))
	rk := &nervv1.RequestKey{
		OwnerId: "alice", NodeId: "node-tr-mac", InstanceId: "inst-mac",
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "nr-wan-1", RequestGeneration: 1,
		CardRev: 1, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
	}
	if err := rt.Runner.HandleDriverFact(ctx, "w-mac", spi.DriverFact{
		Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-mac", RunEpoch: 1, ConnEpoch: 1,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: rk,
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "run tool",
			ExpiresAt:  time.Now().Add(5 * time.Minute),
		},
	}); err != nil {
		t.Fatalf("HandleDriverFact 失败: %v", err)
	}

	// 首次同步尝试命中 ^uint64(0) 哨兵值，严禁立刻向 ControlBus 发出毒卡！
	if got := bus.openedCards(); len(got) != 0 {
		t.Fatalf("#307 违背：VersionProvider 返回 ^uint64(0) 时严禁发布任何 card.open，实际发出 %+v", got)
	}

	// 等待受管后台退避重试自动恢复（越过 2 次 ^uint64(0) + 1 次 PublishControl 抖动）后成功上报有效卡。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(bus.openedCards()) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cards := bus.openedCards()
	if len(cards) != 1 {
		t.Fatalf("期望后台退避重试最终成功发布 1 张有效 card.open，实际 %d 张 (verCalls=%d)", len(cards), verCalls.Load())
	}
	ev := cards[0]
	wantCardID := deterministicNativeCardID(rk)
	if ev.GetCardId() != wantCardID || !strings.HasPrefix(ev.GetCardId(), "card_") {
		t.Fatalf("CardId 必须为基于 RequestKey 的确定性 ID(%q)，实际 %q", wantCardID, ev.GetCardId())
	}
	if ev.GetResourceRev() != 2 || ev.GetPolicyRev() != 3 || ev.GetPairingEpoch() != 4 {
		t.Fatalf("有效卡片版本应为 2/3/4，实际 %d/%d/%d", ev.GetResourceRev(), ev.GetPolicyRev(), ev.GetPairingEpoch())
	}
}

func TestCardOpenRetryRevalidatesExpirySupersededCardRevAndResolvedPending(t *testing.T) {
	ctx := context.Background()

	makeRK := func(nativeID string, cardRev uint64) *nervv1.RequestKey {
		reqDigest := sha256.Sum256([]byte("exec-" + nativeID))
		optDigest := sha256.Sum256([]byte("allow_once|deny"))
		return &nervv1.RequestKey{
			OwnerId: "alice", NodeId: "node-r7", InstanceId: "inst-r7",
			RunEpoch: 1, ConnEpoch: 1, NativeRequestId: nativeID, RequestGeneration: 1,
			CardRev: cardRev, RequestDigest: reqDigest[:], OptionsDigest: optDigest[:],
		}
	}

	setupRT := func(t *testing.T, nowFn func() time.Time, vp supervisor.VersionProvider) (*Runtime, *fakeCardOpenBus) {
		t.Helper()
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

		bus := &fakeCardOpenBus{}
		rt, err := New(Config{
			NodeID:                      "node-r7",
			AuthorityID:                 "hub-r7",
			Store:                       db,
			Drivers:                     fakeRuntimeRegistry{d: fakeRuntimeDriver{}},
			ControlBus:                  bus,
			CardOpenRetryInitialBackoff: 5 * time.Millisecond,
			CardOpenRetryMaxAttempts:    6,
			VersionProvider:             vp,
			Now:                         nowFn,
		})
		if err != nil {
			t.Fatalf("runtime.New 失败: %v", err)
		}
		t.Cleanup(func() { _ = rt.Close() })

		if _, _, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: "hub-r7", SubjectId: "alice", TargetScope: "agent:w-r7", OpId: "start-r7",
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId: "w-r7", SwarmId: "sw-1", OwnerId: "alice", NodeId: "node-r7",
				Harness: "sdk", InstanceId: "inst-r7", RunEpoch: 1,
				Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
		}); err != nil {
			t.Fatalf("StartAgent 失败: %v", err)
		}
		return rt, bus
	}

	// 场景 1（R7-P1-08）：重试读取权威版本期间跨过原生到期时间 -> 严禁发布过期 OPEN 卡！
	t.Run("ExpiryDuringVersionRead", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		var calls atomic.Int32
		enteredRetry := make(chan struct{})
		releaseRetry := make(chan struct{})
		rt, bus := setupRT(t, nowFn, func(context.Context, string) (uint64, uint64, uint64) {
			n := calls.Add(1)
			if n == 1 {
				return ^uint64(0), ^uint64(0), ^uint64(0)
			}
			if n == 2 {
				close(enteredRetry)
				<-releaseRetry
			}
			return 2, 3, 4
		})

		rk := makeRK("nr-exp", 1)
		if err := rt.Runner.HandleDriverFact(ctx, "w-r7", spi.DriverFact{
			Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-r7", RunEpoch: 1, ConnEpoch: 1,
			PendingRequest: &spi.PendingNativeRequest{
				RequestKey: rk,
				Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary:    "expires mid version read",
				ExpiresAt:  nowFn().Add(30 * time.Second),
			},
		}); err != nil {
			t.Fatalf("HandleDriverFact 失败: %v", err)
		}

		<-enteredRetry
		advance(31 * time.Second) // 在 VersionProvider 阻塞期间跨过 expires_at！
		close(releaseRetry)
		time.Sleep(50 * time.Millisecond)

		if got := bus.openedCards(); len(got) != 0 {
			t.Fatalf("R7-P1-08 违背：版本读取期间已过期时严禁上报 OPEN 卡，实际发出 %+v", got)
		}
		if calls.Load() != 2 {
			t.Fatalf("过期后必须立即停止重试（预期 2 次 VersionProvider），实际 %d 次", calls.Load())
		}
	})

	// 场景 2（R7-P1-08）：旧 rev1 重试读取版本期间本地已被 rev2 取代 -> 仅允许发出 rev2 的单张 OPEN 卡，严禁双 OPEN 卡！
	t.Run("SupersededByNewerCardRevDuringVersionRead", func(t *testing.T) {
		var calls atomic.Int32
		enteredRev1Retry := make(chan struct{})
		releaseRev1Retry := make(chan struct{})
		rt, bus := setupRT(t, nil, func(context.Context, string) (uint64, uint64, uint64) {
			n := calls.Add(1)
			if n == 1 {
				return ^uint64(0), ^uint64(0), ^uint64(0) // rev1 首次命中哨兵进入后台重试
			}
			if n == 2 {
				close(enteredRev1Retry)
				<-releaseRev1Retry
				return 2, 3, 4
			}
			return 2, 3, 4 // rev2 首次直接成功
		})

		rk1 := makeRK("nr-rev", 1)
		if err := rt.Runner.HandleDriverFact(ctx, "w-r7", spi.DriverFact{
			Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-r7", RunEpoch: 1, ConnEpoch: 1,
			PendingRequest: &spi.PendingNativeRequest{
				RequestKey: rk1,
				Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary:    "rev1",
				ExpiresAt:  time.Now().Add(5 * time.Minute),
			},
		}); err != nil {
			t.Fatalf("HandleDriverFact(rev1) 失败: %v", err)
		}

		<-enteredRev1Retry
		// 在 rev1 后台重试卡在 VersionProvider 期间，本地写入更新的 rev2 并立即成功上报。
		rk2 := makeRK("nr-rev", 2)
		if err := rt.Runner.HandleDriverFact(ctx, "w-r7", spi.DriverFact{
			Offset: 2, Kind: spi.FactNativeRequestPending, InstanceID: "inst-r7", RunEpoch: 1, ConnEpoch: 1,
			PendingRequest: &spi.PendingNativeRequest{
				RequestKey: rk2,
				Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary:    "rev2",
				ExpiresAt:  time.Now().Add(5 * time.Minute),
			},
		}); err != nil {
			t.Fatalf("HandleDriverFact(rev2) 失败: %v", err)
		}
		close(releaseRev1Retry)
		time.Sleep(50 * time.Millisecond)

		got := bus.openedCards()
		if len(got) != 1 || got[0].GetCardRev() != 2 || got[0].GetCardId() != deterministicNativeCardID(rk2) {
			t.Fatalf("R7-P1-08 违背：rev1 被 rev2 取代后仅允许发出 rev2 的单张 OPEN 卡，实际 %+v", got)
		}
	})

	// 场景 3（R7-P1-08）：重试读取版本期间本地挂起请求已结束清除 -> 严禁补发孤儿 OPEN 卡！
	t.Run("ResolvedDuringVersionRead", func(t *testing.T) {
		var calls atomic.Int32
		enteredRetry := make(chan struct{})
		releaseRetry := make(chan struct{})
		rt, bus := setupRT(t, nil, func(context.Context, string) (uint64, uint64, uint64) {
			n := calls.Add(1)
			if n == 1 {
				return ^uint64(0), ^uint64(0), ^uint64(0)
			}
			if n == 2 {
				close(enteredRetry)
				<-releaseRetry
			}
			return 2, 3, 4
		})

		rk := makeRK("nr-done", 1)
		if err := rt.Runner.HandleDriverFact(ctx, "w-r7", spi.DriverFact{
			Offset: 1, Kind: spi.FactNativeRequestPending, InstanceID: "inst-r7", RunEpoch: 1, ConnEpoch: 1,
			PendingRequest: &spi.PendingNativeRequest{
				RequestKey: rk,
				Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary:    "resolved mid version read",
				ExpiresAt:  time.Now().Add(5 * time.Minute),
			},
		}); err != nil {
			t.Fatalf("HandleDriverFact 失败: %v", err)
		}

		<-enteredRetry
		// 在 VersionProvider 阻塞期间，本地请求已终结并从 runtime_pending_requests 删除。
		opKey := &nervv1.OpKey{Issuer: "hub-r7", SubjectId: "node-r7", TargetScope: "card:card-done", OpId: "disp-done"}
		if err := rt.Runner.RecordCardResultWithState(ctx, "w-r7", rk, opKey, &nervv1.OpResult{
			Key: opKey, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		}, &nervv1.CardResultReportedEvent{
			CardId: "card-done", CardRev: 1, NodeId: "node-r7", DispatchOpKey: opKey,
			FinalState: nervv1.CardState_CARD_STATE_APPLIED,
		}); err != nil {
			t.Fatalf("RecordCardResultWithState 失败: %v", err)
		}
		close(releaseRetry)
		time.Sleep(50 * time.Millisecond)

		if got := bus.openedCards(); len(got) != 0 {
			t.Fatalf("R7-P1-08 违背：本地请求已结束后严禁再发 card.open，实际发出 %+v", got)
		}
		if calls.Load() != 2 {
			t.Fatalf("请求已结束后必须立即停止重试（预期 2 次 VersionProvider），实际 %d 次", calls.Load())
		}
	})
}
