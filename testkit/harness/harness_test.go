package harness_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/harness"
)

// TestManagedProcessLifecycle 验证受管测试 OS 子进程启动、重启与退出清理零残留。
func TestManagedProcessLifecycle(t *testing.T) {
	layout := harness.NewDualProcessLayout(t)
	if layout.HubNATSAddr == layout.HubGatewayAddr || layout.HubGatewayAddr == layout.NodeGatewayAddr {
		t.Fatalf("双进程回环端口必须互不冲突: %+v", layout)
	}

	proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
		Name:    "sleep-probe",
		Binary:  "sh",
		Args:    []string{"-c", "echo ready; exec sleep 30"},
		WorkDir: layout.HubDataDir,
	})
	pid1 := proc.PID()
	if pid1 <= 0 {
		t.Fatalf("进程 PID 应大于 0，实际 %d", pid1)
	}
	if err := proc.Restart(); err != nil {
		t.Fatalf("Restart 失败: %v", err)
	}
	pid2 := proc.PID()
	if pid2 <= 0 || pid2 == pid1 {
		t.Fatalf("重启后应分配新 PID: pid1=%d pid2=%d", pid1, pid2)
	}
	if err := proc.Stop(2 * time.Second); err != nil {
		t.Fatalf("Stop 失败: %v", err)
	}
}

// TestSkeletonE2ESuiteSelfCheck 使用内存桩自检 Gate W0 双形态 skeleton-e2e 断言逻辑。
func TestSkeletonE2ESuiteSelfCheck(t *testing.T) {
	harness.RunSkeletonE2ESuite(t, harness.ModeStandalone, func(t *testing.T) harness.SkeletonEnv {
		return newStubSkeletonEnv()
	})
	harness.RunSkeletonE2ESuite(t, harness.ModeDualProcess, func(t *testing.T) harness.SkeletonEnv {
		return newStubSkeletonEnv()
	})
}

type stubSkeletonEnv struct {
	mu           sync.Mutex
	sk           *nervv1.StreamKey
	seq          uint64
	msgs         []*nervv1.BoardMessage
	idem         map[string]struct {
		body    string
		receipt *nervv1.Receipt
	}
	commitCount  map[string]int
	waitGen      uint64
	turnClosed   bool
	wakeCh       chan harness.WakeupObservation
	cards        map[string]*nervv1.PendingConfirmationCard
	activeTurn   string
	cancelled    map[string]bool
	stopEpoch    uint64
	stopped      bool
}

var _ harness.CancelEffectObserver = (*stubSkeletonEnv)(nil)

func newStubSkeletonEnv() *stubSkeletonEnv {
	return &stubSkeletonEnv{
		sk: &nervv1.StreamKey{
			AuthorityId: "hub-e2e",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-e2e",
			HomeEpoch:   1,
		},
		idem: make(map[string]struct {
			body    string
			receipt *nervv1.Receipt
		}),
		commitCount: make(map[string]int),
		wakeCh:      make(chan harness.WakeupObservation, 4),
		cards:       make(map[string]*nervv1.PendingConfirmationCard),
		cancelled:   make(map[string]bool),
	}
}

func (e *stubSkeletonEnv) SwarmScopeRef() string {
	s, _ := spi.FormatScopeRef(e.sk)
	return s
}

func (e *stubSkeletonEnv) WorkerAgentID() string { return "worker-1" }

func (e *stubSkeletonEnv) PostMessage(_ context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	opID := req.GetOpKey().GetOpId()
	if prev, ok := e.idem[opID]; ok {
		if prev.body != req.GetBody() {
			return &nervv1.PostMessageResponse{
				Result: &nervv1.OpResult{
					Key:       req.GetOpKey(),
					Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
					ErrorCode: nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
				},
			}, nil
		}
		return &nervv1.PostMessageResponse{
			Result: &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: prev.receipt},
		}, nil
	}
	e.seq++
	ref := &nervv1.EventRef{StreamKey: e.sk, Seq: e.seq, EventDigest: bytes.Repeat([]byte{byte(e.seq)}, 32)}
	rec := &nervv1.Receipt{OpKey: req.GetOpKey(), EventRef: ref, EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED}
	msg := &nervv1.BoardMessage{Ref: ref, ScopeRef: req.GetScopeRef(), Body: req.GetBody(), ExplicitMentions: req.GetExplicitMentions()}
	e.msgs = append(e.msgs, msg)
	e.idem[opID] = struct {
		body    string
		receipt *nervv1.Receipt
	}{body: req.GetBody(), receipt: rec}
	e.commitCount[opID]++

	for _, m := range req.GetExplicitMentions() {
		if m == e.WorkerAgentID() && e.turnClosed && e.waitGen > 0 {
			e.wakeCh <- harness.WakeupObservation{
				AgentID:        e.WorkerAgentID(),
				WaitGeneration: e.waitGen,
				WokeFrame:      &nervv1.DeliveryFrame{FrameVersion: "v1", AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER, EventRef: ref, Payload: []byte(req.GetBody())},
				TurnReopened:   true,
			}
		}
	}
	return &nervv1.PostMessageResponse{
		Result:  &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: rec},
		Message: msg,
	}, nil
}

func (e *stubSkeletonEnv) ReadMessages(_ context.Context, _ *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return &nervv1.ReadMessagesResponse{
		Messages:       e.msgs,
		AppliedThrough: []*nervv1.EventRef{{StreamKey: e.sk, Seq: e.seq}},
	}, nil
}

func (e *stubSkeletonEnv) ParkWorker(_ context.Context, _ spi.ParkRequest) (spi.ParkResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.waitGen++
	return spi.ParkResult{Status: spi.ParkStatusArmed, WaitGeneration: e.waitGen}, nil
}

func (e *stubSkeletonEnv) CompleteWorkerTurn(_ context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.turnClosed = true
	return nil
}

func (e *stubSkeletonEnv) WaitWorkerWakeup(ctx context.Context) (harness.WakeupObservation, error) {
	select {
	case obs := <-e.wakeCh:
		return obs, nil
	case <-ctx.Done():
		return harness.WakeupObservation{}, ctx.Err()
	}
}

func (e *stubSkeletonEnv) TriggerNativePermission(_ context.Context, summary string) (*nervv1.PendingConfirmationCard, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	ad, _ := spi.ComputeActionDigest("native_permission", []byte(summary), 1, 1, []byte("n1"), time.Now().Add(time.Minute).UnixNano())
	card := &nervv1.PendingConfirmationCard{
		CardId:           "card-1",
		CardRev:          1,
		Kind:             nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		State:            nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:          "owner-alice",
		AuthorityId:      "hub-e2e",
		ActionDigest:     ad,
		Nonce:            []byte("n1"),
		RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		RequestKey: &nervv1.RequestKey{
			OwnerId:           "owner-alice",
			NodeId:            "node-1",
			InstanceId:        "inst-1",
			RunEpoch:          1,
			ConnEpoch:         1,
			NativeRequestId:   "req-1",
			RequestGeneration: 1,
			RequestDigest:     bytes.Repeat([]byte{0x11}, 32),
			OptionsDigest:     bytes.Repeat([]byte{0x22}, 32),
			CardRev:           1,
		},
	}
	e.cards[card.CardId] = card
	e.activeTurn = "stub-turn-1"
	return card, nil
}

func (e *stubSkeletonEnv) DecideCardOnHub(_ context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	card := e.cards[req.GetCardId()]
	card.State = nervv1.CardState_CARD_STATE_APPLIED
	card.CardRev++
	return &nervv1.DecideCardResponse{
		Result:     &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		CardState:  nervv1.CardState_CARD_STATE_DECIDED,
		NewCardRev: card.CardRev,
	}, nil
}

func (e *stubSkeletonEnv) WaitCardStateOnHub(_ context.Context, cardID string, _ nervv1.CardState) (*nervv1.PendingConfirmationCard, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cards[cardID], nil
}

func (e *stubSkeletonEnv) SubmitWithDroppedReceipt(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.OpResult, error) {
	_, err := e.PostMessage(ctx, req)
	if err != nil {
		return nil, err
	}
	// 模拟已落盘但回执在返回路上丢失 -> 必须诚实返 UNKNOWN
	return &nervv1.OpResult{
		Key:       req.GetOpKey(),
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
	}, nil
}

func (e *stubSkeletonEnv) LookupOperation(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if prev, ok := e.idem[key.GetOpId()]; ok {
		return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED, Receipt: prev.receipt}, nil
	}
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED, ErrorCode: nervv1.ErrorCode_ERROR_CODE_NOT_FOUND}, nil
}

func (e *stubSkeletonEnv) AuthoritativeCommitCount(_ context.Context, opID string) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.commitCount[opID], nil
}

func (e *stubSkeletonEnv) ActiveTurnID(_ context.Context) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.activeTurn == "" {
		return "", fmt.Errorf("当前无活跃回合")
	}
	return e.activeTurn, nil
}

func (e *stubSkeletonEnv) WaitTurnCancelled(_ context.Context, turnID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.cancelled[turnID] || e.activeTurn == turnID {
		return fmt.Errorf("回合 %q 尚未取消关闭", turnID)
	}
	return nil
}

func (e *stubSkeletonEnv) CancelWorkerTurn(_ context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	tid := req.GetTurnId()
	if tid == "" || tid != e.activeTurn {
		return &nervv1.CancelTurnResponse{Result: &nervv1.OpResult{
			Key:    req.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Receipt: &nervv1.Receipt{
				OpKey:         req.GetOpKey(),
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			},
		}}, nil
	}
	e.cancelled[tid] = true
	e.activeTurn = ""
	return &nervv1.CancelTurnResponse{Result: &nervv1.OpResult{
		Key:    req.GetOpKey(),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         req.GetOpKey(),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				DeliveryStage: "native_cancel_ack",
				EffectRef:     tid,
			},
		},
	}}, nil
}

func (e *stubSkeletonEnv) EmergencyStopNode(_ context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.stopEpoch++
	e.stopped = true
	return &nervv1.EmergencyStopResponse{
		Result:       &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:    e.stopEpoch,
	}, nil
}

func (e *stubSkeletonEnv) RestartNode(_ context.Context) error { return nil }

func (e *stubSkeletonEnv) AttemptSubmitAfterStop(_ context.Context) (*nervv1.OpResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped {
		return &nervv1.OpResult{
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
		}, nil
	}
	return &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
