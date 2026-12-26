package harness

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// ClusterMode 区分 Gate W0 强制要求的双形态验证模式。
type ClusterMode string

const (
	// ModeStandalone 单进程 standalone 模式（零仪式本地自治）。
	ModeStandalone ClusterMode = "standalone"
	// ModeDualProcess 真实双进程 Hub + Node 回环 OS 进程模式（严禁进程内直调替身）。
	ModeDualProcess ClusterMode = "dual_process_hub_node"
)

// WakeupObservation 记录 Agent 经 swarm_park -> TurnClosed -> 队友 @mention 唤醒的可核验观测证据。
// 所有状态字段必须真实采样自 Runtime 持久态/驱动事实流，严禁测试硬编码构造。
type WakeupObservation struct {
	AgentID              string
	WaitGeneration       uint64
	WokeFrame            *nervv1.DeliveryFrame
	TurnReopened         bool
	// 以下字段支撑 NEW-P1-02 真实受管驱动 Gate W0 严格证据核验，杜绝测试构造假阳性。
	DriverName           string
	HolderChildPID       int32
	MCPParkEndpoint      string
	ObservedTurnID       string
	ObservedRuntimeState nervv1.RuntimeState
	ObservedTurnOpen     bool
	ObservedTurnClosed   bool
}

// SkeletonEnv 抽象 Gate W0 双形态 skeleton-e2e 的端到端操作面。
// standalone 与真实双进程（Hub + Node）集群均通过实现本接口接入同一套验收断言。
type SkeletonEnv interface {
	// SwarmScopeRef 返回当前测试 Swarm 的规范作用域根 URI（board://<authority>/<swarm>/<epoch>）。
	SwarmScopeRef() string
	// WorkerAgentID 返回当前测试受管 Worker 的稳定 agent_id。
	WorkerAgentID() string

	// 1. 看板发帖、读屏障与 swarm_park 唤醒闭环
	PostMessage(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error)
	ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error)
	ParkWorker(ctx context.Context, req spi.ParkRequest) (spi.ParkResult, error)
	CompleteWorkerTurn(ctx context.Context) error
	WaitWorkerWakeup(ctx context.Context) (WakeupObservation, error)

	// 2. 跨进程权限卡闭环（Node card.open -> Hub card.decided -> Node DISPATCHING/M5 -> Hub card.result）
	TriggerNativePermission(ctx context.Context, summary string) (*nervv1.PendingConfirmationCard, error)
	DecideCardOnHub(ctx context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error)
	WaitCardStateOnHub(ctx context.Context, cardID string, want nervv1.CardState) (*nervv1.PendingConfirmationCard, error)

	// 3. 丢回执返回 UNKNOWN 与 Lookup 幂等核对（执行次数严格 == 1）
	SubmitWithDroppedReceipt(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.OpResult, error)
	LookupOperation(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error)
	AuthoritativeCommitCount(ctx context.Context, opID string) (int, error)

	// 4. 挂卡期间 CancelTurn / EmergencyStop 不阻塞，且重启节点后绝不复活已停任务
	CancelWorkerTurn(ctx context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error)
	EmergencyStopNode(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error)
	RestartNode(ctx context.Context) error
	AttemptSubmitAfterStop(ctx context.Context) (*nervv1.OpResult, error)
}

// CancelEffectObserver 供 Gate W0 真实门禁获取当前真实活跃 TurnID 并核验 CancelTurn 的原生关轮事实（消除 L3 假阳性，NEW-P1-02）。
type CancelEffectObserver interface {
	ActiveTurnID(ctx context.Context) (string, error)
	WaitTurnCancelled(ctx context.Context, turnID string) error
}

// RunSkeletonE2ESuite 运行 Gate W0 全部 4 项验收场景（兼容基础集成桩；真实受管驱动 Gate W0 门禁请使用 RunRealGateW0SkeletonE2E）。
func RunSkeletonE2ESuite(t *testing.T, mode ClusterMode, newEnv func(t *testing.T) SkeletonEnv) {
	t.Helper()
	runSkeletonE2ECore(t, mode, false, newEnv)
}

// RunRealGateW0SkeletonE2E 运行严格无假阳性的 Gate W0 双形态真实受管驱动验收（对齐 Doc 05 §2.3 / NEW-P1-02）：
// 强制校验：非 FakeDriver、真实 nerv-holder 子进程 PID > 0、真实 MCP 端点调用 swarm_park、
// 真实驱动 FactTurnOpened（拒绝 SUBMITTING/turn_open=false 伪造成功）、精确按 op_id 统计权威落盘 == 1。
func RunRealGateW0SkeletonE2E(t *testing.T, mode ClusterMode, newEnv func(t *testing.T) SkeletonEnv) {
	t.Helper()
	runSkeletonE2ECore(t, mode, true, newEnv)
}

func runSkeletonE2ECore(t *testing.T, mode ClusterMode, requireRealEvidence bool, newEnv func(t *testing.T) SkeletonEnv) {
	t.Helper()

	t.Run(string(mode)+"/1_PostReadParkWakeup", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		env := newEnv(t)

		scopeURI := env.SwarmScopeRef()
		stableScope, err := spi.StableScopeFromURI(scopeURI)
		if err != nil {
			t.Fatalf("SwarmScopeRef %q 不是合法路径段 scope_ref: %v", scopeURI, err)
		}

		// 1) 发帖并拿到 L1 COMMITTED 回执
		postResp, err := env.PostMessage(ctx, &nervv1.PostMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-e2e",
				SubjectId:   "coordinator",
				TargetScope: stableScope,
				OpId:        "e2e-op-post-1",
			},
			ScopeRef: scopeURI,
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     "init task for worker",
		})
		if err != nil || postResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("PostMessage 失败: resp=%+v err=%v", postResp, err)
		}
		postedRef := postResp.GetResult().GetReceipt().GetEventRef()
		if postedRef == nil || postedRef.GetSeq() == 0 {
			t.Fatalf("PostMessage 必须返回合法 EventRef: %+v", postResp)
		}

		// 2) 带 min_event_ref 写后读屏障拉取消息
		readResp, err := env.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef:    scopeURI,
			MinEventRef: postedRef,
			Limit:       20,
		})
		if err != nil {
			t.Fatalf("ReadMessages 失败: %v", err)
		}
		if len(readResp.GetMessages()) == 0 || len(readResp.GetAppliedThrough()) == 0 {
			t.Fatalf("ReadMessages 必须返回已提交消息及 applied_through 屏障: %+v", readResp)
		}

		// 3) Worker 调用 swarm_park 进入 ARMED 并获得单调 wait_generation
		parkRes, err := env.ParkWorker(ctx, spi.ParkRequest{MentionsOnly: true})
		if err != nil {
			t.Fatalf("ParkWorker 失败: %v", err)
		}
		if parkRes.Status != spi.ParkStatusArmed || parkRes.WaitGeneration == 0 {
			t.Fatalf("无新待件时 swarm_park 必须返回 armed 且 wait_generation>=1，实际: %+v", parkRes)
		}

		// 4) 正常结束当前回合（TurnClosed(completed) -> WAITING）
		if err := env.CompleteWorkerTurn(ctx); err != nil {
			t.Fatalf("CompleteWorkerTurn 失败: %v", err)
		}

		// 5) 队友发帖结构化 @mention 触发精确唤醒（真实门禁下使用 wait_steer 保持被唤醒回合开启，便于实时采样 WORKING && turn_open=true）
		wakeBody := "please pick up #1"
		if requireRealEvidence {
			wakeBody = "wait_steer:please pick up #1"
		}
		wakePost, err := env.PostMessage(ctx, &nervv1.PostMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-e2e",
				SubjectId:   "coordinator",
				TargetScope: stableScope,
				OpId:        "e2e-op-wake-2",
			},
			ScopeRef:         scopeURI,
			Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:             wakeBody,
			ExplicitMentions: []string{env.WorkerAgentID()},
		})
		if err != nil || wakePost.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("唤醒发帖失败: resp=%+v err=%v", wakePost, err)
		}

		obs, err := env.WaitWorkerWakeup(ctx)
		if err != nil {
			t.Fatalf("WaitWorkerWakeup 失败: %v", err)
		}
		if !obs.TurnReopened || obs.WokeFrame == nil || obs.WaitGeneration < parkRes.WaitGeneration {
			t.Fatalf("唤醒观测不完整: got=%+v wantWaitGen>=%d", obs, parkRes.WaitGeneration)
		}
		// 严禁在 Runtime 仍停留 SUBMITTING 且 turn_open=false 时硬构造 TurnReopened=true！
		if obs.ObservedRuntimeState == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING && !obs.ObservedTurnOpen {
			t.Fatalf("假阳性拦截（NEW-P1-02）：Runtime 仍为 SUBMITTING 且 turn_open=false，绝不可宣布唤醒成功: %+v", obs)
		}
		if requireRealEvidence {
			if obs.DriverName == "" || obs.DriverName == "fake" {
				t.Fatalf("Gate W0 实机要求违例（NEW-P1-02）：必须使用真实受管驱动，严禁 FakeDriver（got %q）", obs.DriverName)
			}
			if obs.HolderChildPID <= 0 {
				t.Fatalf("Gate W0 实机要求违例（NEW-P1-02）：必须经真实 nerv-holder 托管真实 OS 子进程（got pid=%d）", obs.HolderChildPID)
			}
			if obs.MCPParkEndpoint == "" {
				t.Fatalf("Gate W0 实机要求违例（NEW-P1-02）：必须经真实本地 MCP 端点执行 swarm_park")
			}
			if obs.ObservedTurnID == "" || !obs.ObservedTurnOpen || obs.ObservedRuntimeState != nervv1.RuntimeState_RUNTIME_STATE_WORKING {
				t.Fatalf("Gate W0 实机要求违例（NEW-P1-02）：必须真实采样到受管驱动已开轮且 Runtime 处于 WORKING+turn_open=true（turn_id=%q, turn_open=%v, state=%v, wait_gen=%d）",
					obs.ObservedTurnID, obs.ObservedTurnOpen, obs.ObservedRuntimeState, obs.WaitGeneration)
			}
			wakeRef := wakePost.GetResult().GetReceipt().GetEventRef()
			gotRef := obs.WokeFrame.GetEventRef()
			if wakeRef == nil || gotRef == nil || gotRef.GetSeq() != wakeRef.GetSeq() || !bytes.Equal(gotRef.GetEventDigest(), wakeRef.GetEventDigest()) {
				t.Fatalf("Gate W0 实机要求违例（NEW-P1-02）：唤醒帧 EventRef 必须与权威回执严格一致，got=%+v want=%+v", gotRef, wakeRef)
			}
		}
	})

	t.Run(string(mode)+"/2_CrossProcessPermissionCardLoop", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		env := newEnv(t)

		// 1) Node 上受管驱动触发原生权限请求 -> Hub 权威流落盘 card.open
		card, err := env.TriggerNativePermission(ctx, "run go test ./...")
		if err != nil || card == nil || card.GetCardId() == "" {
			t.Fatalf("TriggerNativePermission 失败: card=%+v err=%v", card, err)
		}
		if err := spi.ValidateRequestKey(card.GetRequestKey()); err != nil {
			t.Fatalf("卡片必须携带完整 10 元组 RequestKey: %v", err)
		}
		if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			t.Fatalf("新开卡片状态应为 OPEN，实际: %s", card.GetState())
		}
		if requireRealEvidence && len(card.GetOptions()) < 3 {
			t.Fatalf("Gate W0 实机要求违例（NEW-P0-02）：原生权限卡必须完整透传驱动选项清单（期望 >=3），实际 options=%d", len(card.GetOptions()))
		}

		// 2) Hub 受理人类决定 -> 写入 card.decided -> Node 消费并落本地 DISPATCHING -> 调 M5 -> 上报 card.result
		decResp, err := env.DecideCardOnHub(ctx, &nervv1.DecideCardRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-e2e",
				SubjectId:   "owner-alice",
				TargetScope: "hub-e2e/card/" + card.GetCardId(),
				OpId:        "e2e-op-decide-card-1",
			},
			CardId:           card.GetCardId(),
			ExpectedCardRev:  card.GetCardRev(),
			ActionDigest:     card.GetActionDigest(),
			DecisionOptionId: "allow_once",
			PresenceProof: &nervv1.PresenceProof{
				Tier:           card.GetRequiredPresence(),
				ChallengeNonce: card.GetNonce(),
				ActionDigest:   card.GetActionDigest(),
			},
		})
		if err != nil || decResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("DecideCardOnHub 失败: resp=%+v err=%v", decResp, err)
		}

		// 3) 等待 Hub 收到节点回报 card.result 并推进卡片至终态 APPLIED
		finalCard, err := env.WaitCardStateOnHub(ctx, card.GetCardId(), nervv1.CardState_CARD_STATE_APPLIED)
		if err != nil {
			t.Fatalf("等待跨进程审批卡进入 APPLIED 失败: %v", err)
		}
		if finalCard.GetState() != nervv1.CardState_CARD_STATE_APPLIED {
			t.Fatalf("审批卡终态应为 APPLIED，实际: %s", finalCard.GetState())
		}
	})

	t.Run(string(mode)+"/3_LostReceiptUnknownLookupIdempotency", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		env := newEnv(t)

		scopeURI := env.SwarmScopeRef()
		stableScope, err := spi.StableScopeFromURI(scopeURI)
		if err != nil {
			t.Fatalf("SwarmScopeRef %q 非法: %v", scopeURI, err)
		}
		opKey := &nervv1.OpKey{
			Issuer:      "hub-e2e",
			SubjectId:   "coordinator",
			TargetScope: stableScope,
			OpId:        "e2e-op-lost-receipt-1",
		}
		req := &nervv1.PostMessageRequest{
			OpKey:    opKey,
			ScopeRef: scopeURI,
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     "critical idempotent commit",
		}

		// 1) 故障注入：写成功但回执丢失 -> 必须诚实返 OUTCOME_STATUS_UNKNOWN
		unknownRes, err := env.SubmitWithDroppedReceipt(ctx, req)
		if err != nil {
			t.Fatalf("SubmitWithDroppedReceipt 意外报错: %v", err)
		}
		if unknownRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
			t.Fatalf("丢失回执必须返回 OUTCOME_STATUS_UNKNOWN，实际: %+v", unknownRes)
		}

		// 2) 调用方严禁换键重发，改为通过 Lookup(OpKey) 核查权威状态
		looked, err := env.LookupOperation(ctx, opKey)
		if err != nil {
			t.Fatalf("LookupOperation 失败: %v", err)
		}
		if looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || looked.GetReceipt().GetEventRef().GetSeq() == 0 {
			t.Fatalf("Lookup 必须找回已提交的原 Receipt: %+v", looked)
		}

		// 3) 用原 OpKey + 同正文重放必须返回同一序号；同 OpKey 改正文必须报 IDEMPOTENCY_CONFLICT
		replayResp, err := env.PostMessage(ctx, req)
		if err != nil || replayResp.GetResult().GetReceipt().GetEventRef().GetSeq() != looked.GetReceipt().GetEventRef().GetSeq() {
			t.Fatalf("同键同文重放必须幂等返回同一 seq: replay=%+v err=%v", replayResp, err)
		}

		conflictReq := &nervv1.PostMessageRequest{
			OpKey:    opKey,
			ScopeRef: scopeURI,
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     "tampered body under same op_id",
		}
		conflictResp, err := env.PostMessage(ctx, conflictReq)
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT &&
				!strings.Contains(strings.ToUpper(err.Error()), "IDEMPOTENCY_CONFLICT") {
				t.Fatalf("同键异文必须以 IDEMPOTENCY_CONFLICT 拒绝，不应返回非预期错误: %v", err)
			}
		} else if conflictResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			conflictResp.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			t.Fatalf("同键异文必须拒绝并返回 IDEMPOTENCY_CONFLICT，实际: %+v", conflictResp)
		}

		// 4) 权威流内该 op_id 落盘计数必须严格为 1
		count, err := env.AuthoritativeCommitCount(ctx, opKey.GetOpId())
		if err != nil || count != 1 {
			t.Fatalf("权威提交计数必须严格等于 1，实际 count=%d err=%v", count, err)
		}
	})

	t.Run(string(mode)+"/4_PendingCardCancelAndStopNoResurrection", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		env := newEnv(t)

		// 1) 挂起一张无人应答的权限卡（严禁审批它）
		card, err := env.TriggerNativePermission(ctx, "rm -rf /tmp/probe-scratch")
		if err != nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			t.Fatalf("挂起权限卡失败: card=%+v err=%v", card, err)
		}

		// 2) 挂卡期间 CancelTurn 必须在短超时内非阻塞完成（绝不被权限审批卡死），
		// 统一强验当前真实活跃 TurnID（彻底消除 "active-turn" 静态回退）、真 L4 EFFECT_CONFIRMED（native_cancel_ack）与对应回合真实关闭事实！
		cancelObs, hasCancelObs := env.(CancelEffectObserver)
		if !hasCancelObs {
			t.Fatal("Gate W0 要求违例（NEW-P1-02）：环境必须实现 CancelEffectObserver 以提供真实活跃 TurnID 并核验原生关轮事实")
		}
		activeTurnID, tidErr := cancelObs.ActiveTurnID(ctx)
		if tidErr != nil || activeTurnID == "" {
			t.Fatalf("获取当前活跃真实 TurnID 失败: tid=%q err=%v", activeTurnID, tidErr)
		}

		cancelCtx, cancelDeadline := context.WithTimeout(ctx, 3*time.Second)
		defer cancelDeadline()
		cancelResp, err := env.CancelWorkerTurn(cancelCtx, &nervv1.CancelTurnRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-e2e",
				SubjectId:   "owner-alice",
				TargetScope: "node-1/agent/" + env.WorkerAgentID(),
				OpId:        "e2e-op-cancel-under-card",
			},
			AgentId: env.WorkerAgentID(),
			TurnId:  activeTurnID,
			Reason:  "cancel while card open",
		})
		if err != nil || cancelResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("挂卡期间 CancelTurn(%s) 必须非阻塞成功，实际: resp=%+v err=%v", activeTurnID, cancelResp, err)
		}
		rcpt := cancelResp.GetResult().GetReceipt()
		if rcpt == nil || rcpt.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
			t.Fatalf("Gate W0 要求违例（NEW-P1-02）：CancelTurn(%s) 必须取得真 L4 EFFECT_CONFIRMED 回执，实际: %+v", activeTurnID, cancelResp.GetResult())
		}
		ev := rcpt.GetEffectEvidence()
		if ev == nil || ev.GetDeliveryStage() != "native_cancel_ack" || ev.GetEffectRef() != activeTurnID {
			t.Fatalf("Gate W0 要求违例（NEW-P1-02）：CancelTurn(%s) 必须携带 native_cancel_ack 原生效果证据，实际: %+v", activeTurnID, ev)
		}
		if err := cancelObs.WaitTurnCancelled(ctx, activeTurnID); err != nil {
			t.Fatalf("Gate W0 要求违例（NEW-P1-02）：CancelTurn(%s) 后未观测到真实回合关闭事实: %v", activeTurnID, err)
		}

		// 3) 发起 EmergencyStop，验证落盘 stop_epoch 并关闭本地准入
		stopResp, err := env.EmergencyStopNode(ctx, &nervv1.EmergencyStopRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-e2e",
				SubjectId:   "owner-alice",
				TargetScope: "node-1/stop",
				OpId:        "e2e-op-stop-1",
			},
			AgentId: env.WorkerAgentID(),
			Reason:  "emergency stop verification",
		})
		if err != nil || stopResp.GetStopEpoch() == 0 {
			t.Fatalf("EmergencyStop 失败: resp=%+v err=%v", stopResp, err)
		}
		if stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED &&
			stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_LOCAL_ADMISSION_CLOSED &&
			stopResp.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED {
			t.Fatalf("EmergencyStop 应进入 STOPPED / LOCAL_ADMISSION_CLOSED / STOP_REQUESTED，实际: %s", stopResp.GetOverallPhase())
		}

		// 4) 重启节点进程后，尝试新出站派发必须被持久化 stop_epoch 拒绝（绝不复活已停任务！）
		if err := env.RestartNode(ctx); err != nil {
			t.Fatalf("RestartNode 失败: %v", err)
		}
		afterStop, err := env.AttemptSubmitAfterStop(ctx)
		if err != nil {
			code := spi.ErrorCodeOf(err)
			if code != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE &&
				code != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
				t.Fatalf("节点重启后拦截错误码应为 STOP_EPOCH_ACTIVE 或 LOCAL_ADMISSION_CLOSED，不应返回非预期错误: code=%s err=%v", code, err)
			}
			if afterStop != nil && afterStop.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
				t.Fatalf("节点重启后已停任务绝不可复活，期望 REJECTED，实际: %+v", afterStop)
			}
		} else {
			if afterStop.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
				t.Fatalf("节点重启后已停任务绝不可复活，期望 REJECTED，实际: %+v", afterStop)
			}
			code := afterStop.GetErrorCode()
			if code != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE &&
				code != nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED {
				t.Fatalf("重启后拦截错误码应为 STOP_EPOCH_ACTIVE 或 LOCAL_ADMISSION_CLOSED，实际: %s", code)
			}
		}

		// 验证挂起卡的 digest 字节未损坏（防误批或静默篡改）
		if len(bytes.TrimSpace(card.GetActionDigest())) == 0 {
			t.Fatal("挂起卡 action_digest 不应为空")
		}
	})
}
