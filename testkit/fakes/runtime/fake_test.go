package runtimefake

import (
	"context"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func TestFakeAgentRunnerAndSupervisorLifecycle(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	runner := NewFakeAgentRunner()
	runner.SetClock(func() time.Time { return now })
	sup := NewFakeSupervisor(runner)

	key := &nervv1.OpKey{Issuer: "hub", SubjectId: "coord", TargetScope: "swarm:s1", OpId: "start-1"}
	ag, res, err := runner.StartAgent(ctx, key, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "worker-1", SwarmId: "s1", Role: "worker"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || ag.GetAgentId() != "worker-1" {
		t.Fatalf("StartAgent 失败: ag=%v res=%v err=%v", ag, res, err)
	}

	// 验证双谓词与严格单调 wait_generation。
	pr1, err := runner.Park(ctx, "worker-1", spi.ParkRequest{MentionsOnly: true})
	if err != nil || pr1.Status != spi.ParkStatusArmed || pr1.WaitGeneration != 1 {
		t.Fatalf("首次 Park 应切 ARMED 且 gen=1，实际 %+v err=%v", pr1, err)
	}
	if err := runner.HandleDriverFact(ctx, "worker-1", spi.DriverFact{
		Kind:    spi.FactProcessGroupStatus,
		Quiesce: nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE,
	}); err != nil {
		t.Fatalf("处理 ProcessGroupStatus 失败: %v", err)
	}
	if err := runner.HandleDriverFact(ctx, "worker-1", spi.DriverFact{
		Kind:        spi.FactTurnClosed,
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	}); err != nil {
		t.Fatalf("处理 TurnClosed 失败: %v", err)
	}

	// 验证 60s draft_wait 避让与到时释放。
	if _, err := runner.UpdateDraft(ctx, &nervv1.UpdateDraftRequest{
		ClientId:      "cli-1",
		TargetAgentId: "worker-1",
		Active:        true,
	}); err != nil {
		t.Fatalf("UpdateDraft 失败: %v", err)
	}
	if err := runner.EnqueueEvent(ctx, "worker-1", &nervv1.DeliveryFrame{Payload: []byte("msg-1")}); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	exp, err := runner.Explain(ctx, "worker-1")
	if err != nil || exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("草稿避让期不应派发 SUBMITTING，实际 %v err=%v", exp, err)
	}
	now = now.Add(61 * time.Second)
	if err := runner.EnqueueEvent(ctx, "worker-1", &nervv1.DeliveryFrame{Payload: []byte("msg-2")}); err != nil {
		t.Fatalf("60s 后 EnqueueEvent 失败: %v", err)
	}
	exp, _ = runner.Explain(ctx, "worker-1")
	if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING {
		t.Fatalf("超过 60s 硬上限后应自动放行至 SUBMITTING，实际 %v", exp.GetRuntimeState())
	}

	// 验证 Supervisor STOP 防复活。
	stopResp, err := sup.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		TargetAgentId: "worker-1",
		Reason:        "urgent stop",
	})
	if err != nil || stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("EmergencyStop 失败: resp=%v err=%v", stopResp, err)
	}
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "coord", TargetScope: "swarm:s1", OpId: "revive-1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{AgentId: "worker-1", SwarmId: "s1"},
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("STOP 锁生效时应禁止复活，实际 err=%v", err)
	}
}
