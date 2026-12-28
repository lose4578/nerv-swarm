// Package supervisor 实现节点侧 M4 生命周期监督与跨进程控制事件消费者（spi.Supervisor）。
// 经 ControlBus 消费 Hub 下发的 card.decided / emergency_stop / trigger.fire，
// 并在 local-state.db 中原子持久化 DISPATCHING 与 STOP 停止锁，实现崩溃启动对账与防复活闭环。
package supervisor

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// PayloadTypeCardOpened / CardDecided / CardResult / EmergencyStop / TriggerFire 为 ControlBus 控制信封类型名。
	PayloadTypeCardOpened    = "nerv.v1.CardOpenedEvent"
	PayloadTypeCardDecided   = "nerv.v1.CardDecidedEvent"
	PayloadTypeCardResult    = "nerv.v1.CardResultReportedEvent"
	PayloadTypeEmergencyStop = "nerv.v1.EmergencyStopIssuedEvent"
	PayloadTypeTriggerFire   = "nerv.v1.TriggerFiredEvent"
	PayloadTypeCancelTurn    = "nerv.v1.CancelTurnRequest"

	// MetaKeyCardOptions 为 card.open 控制信封 Meta 中透传的非明文权限选项清单键名（NEW-P0-02）。
	MetaKeyCardOptions = "nerv.card.options"
	// detailTypeStopRecord 为 runtime_op_results 持久化带实例绑定元数据的完整 STOP 记录标识（P0-05 + NEW-P0-01）。
	detailTypeStopRecord = "nerv.v1.StoredEmergencyStopRecord"
	// detailTypeStopResponse 兼容旧版仅含 EmergencyStopResponse 的历史记录解码。
	detailTypeStopResponse = "nerv.v1.EmergencyStopResponse"
	// inflightStopConvergeTimeout 为 STOP 等待全部在途驱动起发完成取消收敛的共享总截止时限，超时诚实返 PARTIAL。
	inflightStopConvergeTimeout = 400 * time.Millisecond
	// versionFailClosedSentinel 与权威版本快照读取器 fail-closed 哨兵值（^uint64(0)）严格一致，严禁出现在 card.open 或通过版本校验（#307）。
	versionFailClosedSentinel = ^uint64(0)
)

type storedStopTarget struct {
	AgentID            string  `json:"agent_id"`
	InstanceID         string  `json:"instance_id,omitempty"`
	RunEpoch           uint64  `json:"run_epoch,omitempty"`
	ControlRev         uint64  `json:"control_rev,omitempty"`
	Phase              int32   `json:"phase"`
	RemainingChildPids []int32 `json:"remaining_child_pids,omitempty"`
	Detail             string  `json:"detail,omitempty"`
}

type storedStopRecord struct {
	ScopeKey     string             `json:"scope_key"`
	StopEpoch    uint64             `json:"stop_epoch"`
	OverallPhase int32              `json:"overall_phase"`
	Targets      []storedStopTarget `json:"targets,omitempty"`
}

// DefaultSupportedFeatures 为 M4 控制消费端默认支持的 Wave 1 协议必选特性集合（P1-14）。
var DefaultSupportedFeatures = []string{
	"event_ref_barriers",
	"blind_round_escrow",
	"device_bound_sign",
	"draft_wait_60s",
	"op_key_lookup",
	"tcb_csp_isolation",
}

// VersionProvider 查询当前节点所知的权威资源版本、策略版本与配对代（供 P1-12 派发前防漂移校验）。
type VersionProvider func(ctx context.Context, agentID string) (resourceRev, policyRev, pairingEpoch uint64)

// DispatchAuthorizer 在实际调用驱动回送权限前由权威/组合根提供串行化的最终派发资格租约，
// 以便与策略升版或撤权更新串行执行；返回的 release 函数在驱动调用完成后调用（P1-12）。
type DispatchAuthorizer func(ctx context.Context, ev *nervv1.CardDecidedEvent) (release func(), err error)

// Config 配置节点侧 M4 Supervisor。
type Config struct {
	NodeID              string
	AuthorityID         string
	Store               *localstore.LocalStateDB
	Runner              *delivery.Runner
	Drivers             spi.DriverRegistry
	ControlBus          spi.ControlBus
	Workspace           spi.WorkspaceManager
	Interlock           *interlock.Limiter
	VersionProvider     VersionProvider
	AuthorizeDispatch   DispatchAuthorizer
	SupportedFeatures   []string
	ControlConsumerName string
	ControlSubject      string
	CardResultSubject   string
	CardOpenSubject     string
	Now                 func() time.Time
}

// Supervisor 实现 spi.Supervisor，负责启动对账、跨进程审批闭环、急停与触发器防风暴。
type Supervisor struct {
	nodeID            string
	authorityID       string
	store             *localstore.LocalStateDB
	scoped            *localstore.ScopedStore
	runner            *delivery.Runner
	drivers           spi.DriverRegistry
	controlBus        spi.ControlBus
	workspace         spi.WorkspaceManager
	interlock         *interlock.Limiter
	versionProvider   VersionProvider
	authorizeDispatch DispatchAuthorizer
	supportedFeatures map[string]struct{}
	consumerName      string
	controlSubject    string
	cardResultSubject string
	cardOpenSubject   string
	now               func() time.Time

	mu             sync.Mutex
	sub            spi.ControlSubscription
	cancel         context.CancelFunc
	done           chan struct{}
	reportMu       sync.Mutex
	reportingCards map[string]chan struct{}
}

var _ spi.Supervisor = (*Supervisor)(nil)

// New 构造节点侧 M4 Supervisor。
func New(cfg Config) (*Supervisor, error) {
	if cfg.Store == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Supervisor 缺少 LocalStateDB")
	}
	if cfg.Runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "Supervisor 缺少 delivery.Runner")
	}
	scoped, err := cfg.Store.Scope("runtime")
	if err != nil {
		return nil, err
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "local-node"
	}
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "local-authority"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Interlock == nil {
		cfg.Interlock = interlock.New(interlock.Config{Now: cfg.Now})
	}
	if cfg.ControlConsumerName == "" {
		cfg.ControlConsumerName = "nerv-runtime-" + cfg.NodeID
	}
	if cfg.ControlSubject == "" {
		cfg.ControlSubject = fmt.Sprintf("nerv.ctl.node.%s.>", cfg.NodeID)
	}
	if cfg.CardResultSubject == "" {
		cfg.CardResultSubject = fmt.Sprintf("nerv.ctl.card.result.%s", cfg.NodeID)
	}
	if cfg.CardOpenSubject == "" {
		cfg.CardOpenSubject = fmt.Sprintf("nerv.ctl.card.open.%s", cfg.NodeID)
	}
	feats := cfg.SupportedFeatures
	if len(feats) == 0 {
		feats = DefaultSupportedFeatures
	}
	featSet := make(map[string]struct{}, len(feats))
	for _, f := range feats {
		featSet[f] = struct{}{}
	}
	return &Supervisor{
		nodeID:            cfg.NodeID,
		authorityID:       cfg.AuthorityID,
		store:             cfg.Store,
		scoped:            scoped,
		runner:            cfg.Runner,
		drivers:           cfg.Drivers,
		controlBus:        cfg.ControlBus,
		workspace:         cfg.Workspace,
		interlock:         cfg.Interlock,
		versionProvider:   cfg.VersionProvider,
		authorizeDispatch: cfg.AuthorizeDispatch,
		supportedFeatures: featSet,
		consumerName:      cfg.ControlConsumerName,
		controlSubject:    cfg.ControlSubject,
		cardResultSubject: cfg.CardResultSubject,
		cardOpenSubject:   cfg.CardOpenSubject,
		now:               cfg.Now,
		reportingCards:    make(map[string]chan struct{}),
	}, nil
}

// Start 先执行启动对账，再启动 ControlBus 跨进程控制事件消费循环。
func (s *Supervisor) Start(ctx context.Context) error {
	if err := s.ReconcileOnStartup(ctx); err != nil {
		return err
	}
	if s.controlBus == nil {
		return nil
	}
	sub, err := s.controlBus.SubscribeControl(ctx, s.consumerName, s.controlSubject)
	if err != nil {
		return err
	}

	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.mu.Lock()
	s.sub = sub
	s.cancel = cancel
	s.done = done
	s.mu.Unlock()

	go s.consumeLoop(loopCtx, sub, done)
	return nil
}

// Close 停止 ControlBus 消费循环并关闭订阅。
func (s *Supervisor) Close() error {
	s.mu.Lock()
	cancel := s.cancel
	sub := s.sub
	done := s.done
	s.cancel = nil
	s.sub = nil
	s.done = nil
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var err error
	if sub != nil {
		err = sub.Close()
	}
	if done != nil {
		<-done
	}
	return err
}

func (s *Supervisor) consumeLoop(ctx context.Context, sub spi.ControlSubscription, done chan struct{}) {
	defer close(done)
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-sub.Events():
			if !ok {
				return
			}
			// P1-07 根治：仅当控制事件及回执发布完整成功时才 Ack，发布失败严禁误 Ack 丢结果。
			if err := s.dispatchControlMessage(ctx, msg); err == nil {
				_ = sub.Ack(ctx, msg)
			}
		}
	}
}

func (s *Supervisor) dispatchControlMessage(ctx context.Context, msg spi.ControlMessage) error {
	return s.HandleControlEnvelope(ctx, msg.Envelope)
}

// HandleControlEnvelope 统一校验控制信封的 required_features（P1-14）并按完整 OpKey 路由分发至对应处理器。
func (s *Supervisor) HandleControlEnvelope(ctx context.Context, env *nervv1.CanonicalEnvelope) error {
	if env == nil {
		return nil
	}
	// P1-14：消费任何控制事件前必须先核验必选特性集合，遇未知特性立即失败关闭。
	if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), s.supportedFeatures); err != nil {
		return err
	}
	switch env.GetPayloadType() {
	case PayloadTypeCardDecided:
		ev := &nervv1.CardDecidedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil {
			return err
		}
		return s.HandleCardDecided(ctx, ev)
	case PayloadTypeEmergencyStop:
		ev := &nervv1.EmergencyStopIssuedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil {
			return err
		}
		// ControlBus 广播通道对指向其他节点的 STOP 无害忽略，绝不误抬高本机 stop_epoch（R3-P0-01）。
		_, err := s.handleEmergencyStopWithOpKey(ctx, env.GetOpKey(), ev, true)
		return err
	case PayloadTypeTriggerFire:
		ev := &nervv1.TriggerFiredEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil {
			return err
		}
		_, err := s.HandleTriggerFire(ctx, ev)
		return err
	case PayloadTypeCancelTurn:
		req := &nervv1.CancelTurnRequest{}
		if err := proto.Unmarshal(env.GetPayload(), req); err != nil {
			return err
		}
		if req.GetAgentId() == "" || req.GetOpKey() == nil {
			return nil
		}
		// 仅本节点托管的目标 Agent 执行取消；非本节点静默跳过。
		if _, err := s.runner.GetAgent(ctx, req.GetAgentId()); err != nil {
			return nil
		}
		_, err := s.runner.CancelTurn(ctx, req.GetOpKey(), req.GetAgentId(), spi.TurnID(req.GetTurnId()))
		return err
	default:
		return nil
	}
}

// ReconcileOnStartup 启动时扫描 local-state.db 挂起 DISPATCHING 锁、STOP 持久锁与未终结实例：
// 1. 对每条挂起 DISPATCHING 调用驱动 Lookup(OpKey) 闭环核查，不确定一律转 UNKNOWN，绝不静默重发 Allow；
// 2. 命中 STOP 持久锁的实例强制保持 stop_locked，绝不复活已停任务；
// 3. 对 WORKING / SUBMITTING / ARMED / RECONCILING 实例先切 RECONCILING 核查原回合真实状态，严禁盲发二次 SubmitTurn。
func (s *Supervisor) ReconcileOnStartup(ctx context.Context) error {
	// 1. 核查崩溃前残留的 DISPATCHING 权限回送记录。
	pendingDispatches, err := s.store.ListPendingDispatches(ctx)
	if err != nil {
		return err
	}
	for _, rec := range pendingDispatches {
		if err := s.reconcilePendingDispatch(ctx, rec); err != nil {
			return err
		}
	}

	// 1b. P1-07 根治：重发已落终态但尚未成功发布至 ControlBus 的 card.result（绝不重新调用驱动）。
	// 同时扫描 runtime_card_results 与 localstore._localstore_dispatch_locks 防止任何跨表崩溃窗口遗漏。
	unreported, err := s.runner.ListUnreportedCardResults(ctx)
	if err != nil {
		return err
	}
	reportedSet := make(map[string]bool, len(unreported))
	for _, ev := range unreported {
		if err := s.publishAndMarkCardResult(ctx, ev); err != nil {
			return err
		}
		reportedSet[fmt.Sprintf("%s#%d", ev.GetCardId(), ev.GetCardRev())] = true
	}
	unreportedDispatches, err := s.store.ListUnreportedDispatches(ctx)
	if err != nil {
		return err
	}
	for _, rec := range unreportedDispatches {
		key := fmt.Sprintf("%s#%d", rec.CardID, rec.CardRev)
		if reportedSet[key] {
			continue
		}
		var ev *nervv1.CardResultReportedEvent
		if savedEv, found, reported, lErr := s.runner.LoadCardResult(ctx, rec.CardID, rec.CardRev); lErr == nil && found {
			if reported {
				_ = s.store.MarkDispatchResultReported(ctx, rec.CardID, rec.CardRev)
				continue
			}
			ev = savedEv
		} else {
			ev = &nervv1.CardResultReportedEvent{
				CardId:        rec.CardID,
				CardRev:       rec.CardRev,
				NodeId:        s.nodeID,
				DispatchOpKey: parseStoredOpKey(rec.OpKey),
				FinalState:    dispatchOutcomeToCardState(rec.Outcome),
				ErrorCode:     nervv1.ErrorCode(rec.ResultErrorCode),
				Detail:        rec.ResultDetail,
				ReportedAt:    timestamppb.New(s.now()),
			}
			_ = s.runner.RecordCardResultWithState(ctx, "", nil, ev.GetDispatchOpKey(), &nervv1.OpResult{
				Key:       ev.GetDispatchOpKey(),
				Status:    cardStateToOutcomeStatus(ev.GetFinalState()),
				ErrorCode: ev.GetErrorCode(),
				Reason:    ev.GetDetail(),
			}, ev)
		}
		if err := s.publishAndMarkCardResult(ctx, ev); err != nil {
			return err
		}
	}

	// 2. 扫描全部非终结 Agent 实例，先对持有 HolderUDS 的实例重附着活 holder，再核对 STOP 持久锁与原回合真实状态。
	agents, err := s.runner.ListAgents(ctx)
	if err != nil {
		return err
	}
	for _, rec := range agents {
		state := rec.Agent.GetRuntimeState()
		if state == nervv1.RuntimeState_RUNTIME_STATE_DEAD || state == nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
			// 已终止/挂起的旧实例仍可能残留崩溃前未收口的 runtime_pending_requests，启动对账同步清理并通知上层。
			if _, err := s.runner.PurgePendingRequests(ctx, rec.Agent.GetAgentId(), false, nervv1.CardState_CARD_STATE_STALE, "reconcile startup: agent already dead or suspended"); err != nil {
				return err
			}
			continue
		}

		// 重启恢复持有 HolderUDS 的受管 Agent：活 holder 恢复内存句柄，失联/已退出诚实落 DEAD，绝不留半活幽灵。
		reattachOutcome, err := s.runner.ReattachAgent(ctx, rec)
		if err != nil {
			return err
		}
		if reattachOutcome == delivery.ReattachMarkedDead {
			continue
		}

		// 检查持久 STOP 锁（node / swarm / agent）：命中即强封锁，严禁复活。
		if stopped, stopEpoch, reason, err := s.checkAgentStopped(ctx, rec.Agent); err != nil {
			return err
		} else if stopped {
			if _, err := s.runner.StopScope(ctx, stopScopeForAgent(rec.Agent, stopEpoch, ctx, s.store), stopEpoch, reason); err != nil {
				return err
			}
			if reattachOutcome == delivery.ReattachSucceeded {
				s.runner.EnsureFactPump(rec.Agent.GetAgentId(), rec.DriverName, rec.Handle, spi.EventOffset(rec.LastDriverOffset))
			}
			continue
		}

		// 清理存活 Agent 本地已超过 expires_at 的过期原生权限/提问请求并触发上层关闭通知。
		if _, err := s.runner.PurgePendingRequests(ctx, rec.Agent.GetAgentId(), true, nervv1.CardState_CARD_STATE_EXPIRED, "reconcile startup: pending request expired"); err != nil {
			return err
		}

		// 对 WORKING / SUBMITTING / ARMED / RECONCILING 先切 RECONCILING 核查在途 OpKey 与原生状态。
		switch state {
		case nervv1.RuntimeState_RUNTIME_STATE_WORKING,
			nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING,
			nervv1.RuntimeState_RUNTIME_STATE_ARMED,
			nervv1.RuntimeState_RUNTIME_STATE_RECONCILING:
			if err := s.reconcileInflightAgent(ctx, rec); err != nil {
				return err
			}
		case nervv1.RuntimeState_RUNTIME_STATE_WAITING:
			// WAITING 且未 STOP 的实例先挂起事实流泵再扫描滞留待件，不漏首条开轮/输出/结束事实。
			s.runner.EnsureFactPump(rec.Agent.GetAgentId(), rec.DriverName, rec.Handle, spi.EventOffset(rec.LastDriverOffset))
			if !s.store.AdmissionClosed() {
				_ = s.runner.TryDispatchPending(ctx, rec.Agent.GetAgentId())
			}
		}

		// 若启用 AutoStreamFacts，对重启后仍存活的受管 Agent 从最新 LastDriverOffset 续泵事实流。
		if latest, lErr := s.runner.GetAgent(ctx, rec.Agent.GetAgentId()); lErr == nil && latest != nil {
			lst := latest.Agent.GetRuntimeState()
			if lst != nervv1.RuntimeState_RUNTIME_STATE_DEAD && lst != nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
				s.runner.EnsureFactPump(latest.Agent.GetAgentId(), latest.DriverName, latest.Handle, spi.EventOffset(latest.LastDriverOffset))
			}
		}
	}
	return nil
}

func (s *Supervisor) reconcilePendingDispatch(ctx context.Context, rec localstore.DispatchRecord) error {
	// P1-07 根治：若本地 runtime_card_results 已经落盘终态（例如 APPLIED 落库后在 CompleteDispatch 前崩溃），
	// 必须以本地已持久化终态为唯一真相源补齐 _localstore_dispatch_locks 并补发，严禁降级成 UNKNOWN 覆报！
	if savedEv, found, reported, err := s.runner.LoadCardResult(ctx, rec.CardID, rec.CardRev); err != nil {
		return err
	} else if found {
		outcome := cardStateToDispatchOutcome(savedEv.GetFinalState())
		if cErr := s.store.CompleteDispatchWithDetail(ctx, rec.CardID, rec.CardRev, outcome, int32(savedEv.GetErrorCode()), savedEv.GetDetail()); cErr != nil && !errors.Is(cErr, localstore.ErrRevisionConflict) {
			return cErr
		}
		if !reported {
			return s.publishAndMarkCardResult(ctx, savedEv)
		}
		_ = s.store.MarkDispatchResultReported(ctx, rec.CardID, rec.CardRev)
		return nil
	}

	rk := &nervv1.RequestKey{}
	if len(rec.RequestKeyJSON) > 0 {
		_ = json.Unmarshal(rec.RequestKeyJSON, rk)
	}
	opKey := parseStoredOpKey(rec.OpKey)

	var agentID string
	var driver spi.HarnessDriver
	if rk.GetInstanceId() != "" && rk.GetRunEpoch() > 0 {
		if aRec, err := s.runner.GetAgentByInstance(ctx, rk.GetInstanceId(), rk.GetRunEpoch()); err == nil {
			agentID = aRec.Agent.GetAgentId()
			if s.drivers != nil {
				driver, _ = s.drivers.Get(aRec.DriverName)
			}
		}
	}

	outcome := localstore.DispatchUnknown
	finalCardState := nervv1.CardState_CARD_STATE_UNKNOWN
	errCode := nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
	detail := "reconcile startup: dispatch outcome unknown, refuse blind resend"

	if driver != nil && opKey != nil {
		res, err := driver.Lookup(ctx, opKey)
		if err == nil && res != nil {
			outcome, finalCardState, errCode, detail = classifyPermissionOpResult(opKey, res)
		}
	}

	resultEv := &nervv1.CardResultReportedEvent{
		CardId:        rec.CardID,
		CardRev:       rec.CardRev,
		NodeId:        s.nodeID,
		DispatchOpKey: opKey,
		FinalState:    finalCardState,
		ErrorCode:     errCode,
		Detail:        detail,
		ReportedAt:    timestamppb.New(s.now()),
	}
	return s.finalizeCardResult(ctx, agentID, rk, opKey, resultEv, true, outcome)
}

func (s *Supervisor) reconcileInflightAgent(ctx context.Context, rec *delivery.AgentRecord) error {
	agentID := rec.Agent.GetAgentId()
	origState := rec.Agent.GetRuntimeState()
	if err := s.runner.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_RECONCILING, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, "startup_reconcile"); err != nil {
		return err
	}

	var driver spi.HarnessDriver
	if s.drivers != nil {
		driver, _ = s.drivers.Get(rec.DriverName)
	}
	if driver == nil {
		// 无法核实原回合状态时诚实落 BLOCKED(turn_state_unknown)，绝不盲发第二次 SubmitTurn。
		return s.runner.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED, "turn_state_unknown")
	}

	// 1. 通过 Lookup(OpKey) 核查全部未决唤醒意图，绝不盲重试。
	wakes, err := s.runner.ListPendingWakeIntents(ctx, agentID)
	if err != nil {
		return err
	}
	for _, w := range wakes {
		res, lookupErr := driver.Lookup(ctx, w.OpKey)
		if lookupErr != nil || res == nil || res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
			_ = s.runner.MarkWakeIntentStatus(ctx, w.DeliveryID, "UNKNOWN")
			return s.runner.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED, "turn_state_unknown")
		}
		switch res.GetStatus() {
		case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
			_ = s.runner.MarkWakeIntentStatus(ctx, w.DeliveryID, "DONE")
		case nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:
			_ = s.runner.MarkWakeIntentStatus(ctx, w.DeliveryID, "DISCARDED")
		}
	}

	// 2. 通过 ListPending 同步原生未决权限/提问请求。
	if pendingReqs, err := driver.ListPending(ctx, rec.Handle); err == nil {
		for _, pr := range pendingReqs {
			prCopy := pr
			if err := s.runner.HandleDriverFact(ctx, agentID, spi.DriverFact{
				Kind:           spi.FactNativeRequestPending,
				InstanceID:     rec.Handle.InstanceID,
				RunEpoch:       rec.Handle.RunEpoch,
				ConnEpoch:      rec.Handle.ConnEpoch,
				PendingRequest: &prCopy,
				ObservedAt:     s.now(),
			}); err != nil {
				return err
			}
		}
		if len(pendingReqs) > 0 {
			return nil
		}
	}

	// 3. 尝试从上次消费偏移续传 holder 事实流，捕获 Gap 或已关闭的 TurnClosed。
	sawFact := false
	if stream, err := driver.StreamEvents(ctx, rec.Handle, spi.EventOffset(rec.LastDriverOffset)); err == nil && stream != nil {
		defer stream.Close()
	drainLoop:
		for {
			select {
			case fact, ok := <-stream.Events():
				if !ok {
					break drainLoop
				}
				sawFact = true
				if err := s.runner.HandleDriverFact(ctx, agentID, fact); err != nil {
					return err
				}
			default:
				break drainLoop
			}
		}
	}
	if sawFact {
		return nil
	}

	// 未见 Gap 且原回合仍开时，恢复原 ARMED/WORKING 等待其自然 TurnClosed，绝不双发唤醒。
	if rec.Agent.GetTurnOpen() && (origState == nervv1.RuntimeState_RUNTIME_STATE_ARMED || origState == nervv1.RuntimeState_RUNTIME_STATE_WORKING) {
		return s.runner.UpdateAgentBlockState(ctx, agentID, origState, nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED, "")
	}
	return s.runner.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED, "turn_state_unknown")
}

// CardDispatchOpKey 构造节点侧回送卡片决定（含权限批准与 G-26 提问文本回答）的确定性派发关联键，
// 与 Hub 端 card.result 校验契约严格同源（P1-07 / S2-P1-05）。
func CardDispatchOpKey(authorityID, nodeID, cardID string, decidedCardRev uint64) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      authorityID,
		SubjectId:   nodeID,
		TargetScope: "card:" + cardID,
		OpId:        fmt.Sprintf("card-dispatch-%s-r%d", cardID, decidedCardRev),
	}
}

// HandleCardDecided 消费跨进程 card.decided：
// 校验过期/STOP/10 元组 RequestKey 漂移 → localstore.BeginDispatch 落盘 DISPATCHING
// → 调 M5 ForwardPermissionReply → CompleteDispatch → 上报 card.result。
// 执行期绝不持有任何阻塞 CancelTurn 或 EmergencyStop 的锁。
func (s *Supervisor) HandleCardDecided(ctx context.Context, ev *nervv1.CardDecidedEvent) error {
	if ev == nil || ev.GetCardId() == "" || ev.GetCardRev() == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CardDecidedEvent 缺少 card_id 或 card_rev")
	}
	if ev.GetTargetNodeId() != "" && ev.GetTargetNodeId() != s.nodeID {
		return nil
	}
	rk := ev.GetRequestKey()
	if err := spi.ValidateRequestKey(rk); err != nil {
		return err
	}
	// P0-04：在任何查库或排队前立即绑定当前控制代次！
	capturedCtrlGen := s.store.ControlGeneration()

	dispatchOpKey := CardDispatchOpKey(s.authorityID, s.nodeID, ev.GetCardId(), ev.GetCardRev())

	// 0. 幂等查重（P1-07）：若该 (card_id, card_rev) 已有终态结果，绝不二次调驱动；
	// 若之前发布 ControlBus 失败（reported=false），仅安全补发已落盘的 card.result。
	if savedEv, found, reported, err := s.runner.LoadCardResult(ctx, ev.GetCardId(), ev.GetCardRev()); err != nil {
		return err
	} else if found {
		if !reported {
			return s.publishAndMarkCardResult(ctx, savedEv)
		}
		return nil
	}
	if existing, err := s.runner.Lookup(ctx, dispatchOpKey); err == nil && existing != nil {
		return nil
	}

	// 1. 派发前先检查是否已过期（DECIDED -> EXPIRED，严禁延迟执行过期批准，且落本地终态 P1-07）。
	if ev.GetExpiresAt() != nil && !s.now().Before(ev.GetExpiresAt().AsTime()) {
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_EXPIRED,
			ErrorCode:     nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
			Detail:        "卡片在派发前已超过 expires_at，拒绝执行",
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchExpired)
	}

	// 2. P1-12 前置绑定校验：验证实例、10 元组 RequestKey、open_card_rev/card_rev、原生 TTL 与首轮权威版本；
	//    #323：若 VersionProvider 因跨广域网瞬态超时返回 ^uint64(0)（HOME_UNAVAILABLE），直接返回瞬态错误留待重试，
	//    绝不误判为永久版本漂移写死 STALE，也不提前占用本地 DISPATCHING 锁！
	rec, err := s.runner.GetAgentByInstance(ctx, rk.GetInstanceId(), rk.GetRunEpoch())
	if err != nil {
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_STALE,
			ErrorCode:     nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
			Detail:        "目标实例已退出或 run_epoch 漂移",
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchStale)
	}
	firstSnap, bindErr := s.validateCardBinding(ctx, rec, ev, true, nil)
	if bindErr != nil {
		if spi.ErrorCodeOf(bindErr) == nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
			return bindErr
		}
		finalSt := nervv1.CardState_CARD_STATE_STALE
		finalCode := nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
		dispOut := localstore.DispatchStale
		if spi.ErrorCodeOf(bindErr) == nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
			finalSt = nervv1.CardState_CARD_STATE_EXPIRED
			finalCode = nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE
			dispOut = localstore.DispatchExpired
		}
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    finalSt,
			ErrorCode:     finalCode,
			Detail:        bindErr.Error(),
			ReportedAt:    timestamppb.New(s.now()),
		}, false, dispOut)
	}

	// 3. P0-05：收集 Node / Swarm / Agent 三级停止锁期望代次，供后续 BeginDispatch 单事务原子核验。
	agentScope := "agent:" + rec.Agent.GetAgentId()
	agentStopEpoch, extraChecks, stopped, stopReason, err := s.collectMultiScopeStopChecks(ctx, rec.Agent)
	if err != nil {
		return err
	}
	if stopped {
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_STALE,
			ErrorCode:     nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
			Detail:        "本地 STOP 锁生效，拒绝回送权限批准: " + stopReason,
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchStale)
	}

	// 4. (P0-04 + P0-05 + P1-12 + #323): 先解析驱动，再过与 STOP/关闸/权威版本推进共享串行边界的权限起发栅栏，
	// 并全程使用可被关闸/STOP/版本推进立即取消的 opCtx 执行驱动前终检（未装配 AuthorizeDispatch 时复核 versionProvider，
	// 已装配 AuthorizeDispatch 时由其执行写前最终权威版本复核，将单卡 WAN 版本读从 5 次压至 2 次！）。
	var driver spi.HarnessDriver
	if s.drivers != nil {
		driver, _ = s.drivers.Get(rec.DriverName)
	}
	opCtx, launch, authErr := s.runner.BeginPermissionLaunch(
		ctx,
		rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), rec.Agent.GetAgentId(),
		capturedCtrlGen,
		ev.GetResourceRev(), ev.GetPolicyRev(), ev.GetPairingEpoch(),
	)
	if authErr != nil {
		finalCode := spi.ErrorCodeOf(authErr)
		if finalCode == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			finalCode = nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE
		}
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_STALE,
			ErrorCode:     finalCode,
			Detail:        authErr.Error(),
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchStale)
	}
	defer s.runner.EndOutboundLaunch(launch)

	// P1-12 + P0-04 驱动起发前最终复核：使用 opCtx 确保关闸/STOP/版本推进可瞬时打断阻塞读取，零延迟收敛。
	if ev.GetExpiresAt() != nil && !s.now().Before(ev.GetExpiresAt().AsTime()) {
		s.runner.EndOutboundLaunch(launch)
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_EXPIRED,
			ErrorCode:     nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
			Detail:        "卡片在驱动起发前已超过 expires_at，拒绝执行",
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchExpired)
	}
	recheckVersion := s.authorizeDispatch == nil
	if _, rebindErr := s.validateCardBinding(opCtx, rec, ev, recheckVersion, &firstSnap); rebindErr != nil {
		s.runner.EndOutboundLaunch(launch)
		// #323：若非因关闸/STOP/真实版本升版被中断，而是纯跨广域网瞬态超时返回 HOME_UNAVAILABLE，
		// 直接返回瞬态错误留待重试，绝不写死 STALE！
		if !launch.AdmissionClosed() && !launch.Stopped() && !launch.VersionStale() &&
			spi.ErrorCodeOf(rebindErr) == nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
			return rebindErr
		}
		finalSt := nervv1.CardState_CARD_STATE_STALE
		finalCode := nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
		dispOut := localstore.DispatchStale
		if launch.AdmissionClosed() {
			finalCode = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
		} else if launch.Stopped() {
			finalCode = nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE
		} else if spi.ErrorCodeOf(rebindErr) == nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
			finalSt = nervv1.CardState_CARD_STATE_EXPIRED
			finalCode = nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE
			dispOut = localstore.DispatchExpired
		}
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    finalSt,
			ErrorCode:     finalCode,
			Detail:        rebindErr.Error(),
			ReportedAt:    timestamppb.New(s.now()),
		}, false, dispOut)
	}

	var releaseDispatch func()
	if s.authorizeDispatch != nil {
		var grantErr error
		releaseDispatch, grantErr = s.authorizeDispatch(opCtx, ev)
		if grantErr != nil {
			s.runner.EndOutboundLaunch(launch)
			if !launch.AdmissionClosed() && !launch.Stopped() && !launch.VersionStale() &&
				spi.ErrorCodeOf(grantErr) == nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE {
				return grantErr
			}
			finalSt := nervv1.CardState_CARD_STATE_STALE
			finalCode := spi.ErrorCodeOf(grantErr)
			dispOut := localstore.DispatchStale
			if finalCode == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				finalCode = nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
			}
			if finalCode == nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
				finalSt = nervv1.CardState_CARD_STATE_EXPIRED
				dispOut = localstore.DispatchExpired
			}
			return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
				CardId:        ev.GetCardId(),
				CardRev:       ev.GetCardRev(),
				NodeId:        s.nodeID,
				DispatchOpKey: dispatchOpKey,
				FinalState:    finalSt,
				ErrorCode:     finalCode,
				Detail:        grantErr.Error(),
				ReportedAt:    timestamppb.New(s.now()),
			}, false, dispOut)
		}
	}
	releaseAuth := func() {
		if releaseDispatch != nil {
			fn := releaseDispatch
			releaseDispatch = nil
			fn()
		}
	}
	defer releaseAuth()

	// 将卡片剩余有效期绑定到驱动调用上下文，避免在途阻塞越过 expires_at。
	callCtx := opCtx
	var callCancel context.CancelFunc
	if ev.GetExpiresAt() != nil {
		rem := ev.GetExpiresAt().AsTime().Sub(s.now())
		if rem <= 0 {
			releaseAuth()
			s.runner.EndOutboundLaunch(launch)
			return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
				CardId:        ev.GetCardId(),
				CardRev:       ev.GetCardRev(),
				NodeId:        s.nodeID,
				DispatchOpKey: dispatchOpKey,
				FinalState:    nervv1.CardState_CARD_STATE_EXPIRED,
				ErrorCode:     nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
				Detail:        "卡片在驱动起发前已超过 expires_at，拒绝执行",
				ReportedAt:    timestamppb.New(s.now()),
			}, false, localstore.DispatchExpired)
		}
		callCtx, callCancel = context.WithTimeout(opCtx, rem)
		defer callCancel()
	}

	// P0-04 + P0-05 + P1-12 落盘 DISPATCHING 前原子终检：若在版本复核期间发生关闸、STOP 或权威版本漂移，直接转 STALE 零写盘零调用驱动。
	if vErr := s.runner.VerifyLaunchActive(opCtx, launch, capturedCtrlGen); vErr != nil || callCtx.Err() != nil {
		releaseAuth()
		s.runner.EndOutboundLaunch(launch)
		finalCode := spi.ErrorCodeOf(vErr)
		detail := ""
		if vErr != nil {
			detail = vErr.Error()
		} else {
			detail = callCtx.Err().Error()
		}
		if finalCode == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			if launch.AdmissionClosed() || s.store.AdmissionClosed() {
				finalCode = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
			} else if launch.Stopped() {
				finalCode = nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE
			} else {
				finalCode = nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
			}
		}
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_STALE,
			ErrorCode:     finalCode,
			Detail:        detail,
			ReportedAt:    timestamppb.New(s.now()),
		}, false, localstore.DispatchStale)
	}

	// 4.5 在驱动写首字节前于本地 local-state.db 单事务原子核验 Node/Swarm/Agent 三级 STOP 锁并落盘 DISPATCHING（#323：确保瞬态网络读失败绝不遗留僵尸 DISPATCHING）。
	rkJSON, err := json.Marshal(rk)
	if err != nil {
		releaseAuth()
		s.runner.EndOutboundLaunch(launch)
		return err
	}
	beginErr := s.store.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID:             ev.GetCardId(),
		CardRev:            ev.GetCardRev(),
		OpKey:              formatStoredOpKey(dispatchOpKey),
		ScopeKey:           agentScope,
		ExpectedStopEpoch:  agentStopEpoch,
		ExpectedControlGen: capturedCtrlGen,
		AdditionalScopes:   extraChecks,
		RequestKeyJSON:     rkJSON,
	})
	if beginErr != nil {
		releaseAuth()
		s.runner.EndOutboundLaunch(launch)
		if errors.Is(beginErr, localstore.ErrKeyExists) {
			// 同一 (card_id, card_rev) 重复投递：幂等忽略，严禁二次调用驱动。
			return nil
		}
		if errors.Is(beginErr, localstore.ErrStopped) || errors.Is(beginErr, localstore.ErrRevisionConflict) {
			return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
				CardId:        ev.GetCardId(),
				CardRev:       ev.GetCardRev(),
				NodeId:        s.nodeID,
				DispatchOpKey: dispatchOpKey,
				FinalState:    nervv1.CardState_CARD_STATE_STALE,
				ErrorCode:     nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
				Detail:        beginErr.Error(),
				ReportedAt:    timestamppb.New(s.now()),
			}, false, localstore.DispatchStale)
		}
		return beginErr
	}

	// P0-04 + P0-05 + P1-12 写首字节前最后一道原子终检：拦截 BeginDispatch 返回瞬间发生的关闸、STOP 或权威版本漂移，绝不调用驱动写帧！
	if vErr := s.runner.VerifyLaunchActive(opCtx, launch, capturedCtrlGen); vErr != nil || callCtx.Err() != nil {
		releaseAuth()
		s.runner.EndOutboundLaunch(launch)
		finalCode := spi.ErrorCodeOf(vErr)
		detail := ""
		if vErr != nil {
			detail = vErr.Error()
		} else {
			detail = callCtx.Err().Error()
		}
		if finalCode == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			if launch.AdmissionClosed() || s.store.AdmissionClosed() {
				finalCode = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
			} else if launch.Stopped() {
				finalCode = nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE
			} else {
				finalCode = nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH
			}
		}
		return s.finalizeCardResult(ctx, "", nil, dispatchOpKey, &nervv1.CardResultReportedEvent{
			CardId:        ev.GetCardId(),
			CardRev:       ev.GetCardRev(),
			NodeId:        s.nodeID,
			DispatchOpKey: dispatchOpKey,
			FinalState:    nervv1.CardState_CARD_STATE_STALE,
			ErrorCode:     finalCode,
			Detail:        detail,
			ReportedAt:    timestamppb.New(s.now()),
		}, true, localstore.DispatchStale)
	}

	// 5. 在无锁状态下经可被 STOP/关闸/TTL/版本失效取消的 callCtx 调用 M5 ForwardPermissionReply（带 10 元组 RequestKey），并严格核验显式 L4 证据级别（NEW-P1-04）。
	outcome := localstore.DispatchUnknown
	finalState := nervv1.CardState_CARD_STATE_UNKNOWN
	errCode := nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
	detail := ""

	if driver == nil {
		detail = fmt.Sprintf("未找到驱动 %q", rec.DriverName)
	} else {
		res, callErr := driver.ForwardPermissionReply(callCtx, dispatchOpKey, rk, spi.PermissionDecision{
			OptionID:   ev.GetDecisionOptionId(),
			AnswerText: ev.GetAnswerText(),
		})
		if callErr != nil || res == nil {
			outcome = localstore.DispatchUnknown
			finalState = nervv1.CardState_CARD_STATE_UNKNOWN
			errCode = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			if callErr != nil {
				detail = callErr.Error()
			} else {
				detail = "ForwardPermissionReply returned nil result"
			}
		} else {
			outcome, finalState, errCode, detail = classifyPermissionOpResult(dispatchOpKey, res)
		}
	}
	// 驱动调用已彻底结束，立即释放派发资格与在途出站标记，避免 CloseAdmission/STOP 等待 ControlBus 上报。
	releaseAuth()
	s.runner.EndOutboundLaunch(launch)

	// 6. 同源终态落盘、推进 DISPATCHING 终态并经 ControlBus 上报 card.result（P1-07）。
	resultEv := &nervv1.CardResultReportedEvent{
		CardId:        ev.GetCardId(),
		CardRev:       ev.GetCardRev(),
		NodeId:        s.nodeID,
		DispatchOpKey: dispatchOpKey,
		FinalState:    finalState,
		ErrorCode:     errCode,
		Detail:        detail,
		ReportedAt:    timestamppb.New(s.now()),
	}
	return s.finalizeCardResult(ctx, rec.Agent.GetAgentId(), rk, dispatchOpKey, resultEv, true, outcome)
}

// HandleEmergencyStop 经 Runner.WithStopLaunchBarrierTracking + localstore.TriggerStopAtEpochAtomic 在与出站起发共享的串行边界与
// 同一原子 SQLite 事务内落盘 STOP 持久锁、压制 desired_state 与作废未起发 WakeIntent（根治 P0-05），
// 同时按完整 OpKey 与权威 STOP 事件指纹永久去重，确保定向+广播双投仅推进 stop_epoch 一次（NEW-P0-01）。
func (s *Supervisor) HandleEmergencyStop(ctx context.Context, ev *nervv1.EmergencyStopIssuedEvent) (*nervv1.EmergencyStopResponse, error) {
	return s.handleEmergencyStopWithOpKey(ctx, nil, ev, false)
}

// HandleEmergencyStopWithOpKey 供同进程 Node/Standalone 入口透传调用方完整 OpKey，保证同键重试严格幂等（NEW-P0-01）。
// 直接本机调用指向其他节点时显式报错拒绝，严禁静默返回 STOPPED 制造假成功回执（R3-P0-01）。
func (s *Supervisor) HandleEmergencyStopWithOpKey(ctx context.Context, callerOpKey *nervv1.OpKey, ev *nervv1.EmergencyStopIssuedEvent) (*nervv1.EmergencyStopResponse, error) {
	return s.handleEmergencyStopWithOpKey(ctx, callerOpKey, ev, false)
}

func (s *Supervisor) handleEmergencyStopWithOpKey(ctx context.Context, callerOpKey *nervv1.OpKey, ev *nervv1.EmergencyStopIssuedEvent, ignoreForeignNode bool) (*nervv1.EmergencyStopResponse, error) {
	if ev == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStopIssuedEvent 不能为空")
	}
	if ev.GetTargetNodeId() != "" && ev.GetTargetNodeId() != s.nodeID {
		if ignoreForeignNode {
			// ControlBus 广播通道收到指向其他节点的 STOP：本节点无害忽略，避免误抬高本机 stop_epoch。
			return &nervv1.EmergencyStopResponse{OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED}, nil
		}
		// R3-P0-01：直接本机调用指向非本节点时必须显式拒返，绝不静默伪造 STOPPED 供上层落盘假回执！
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"目标节点 %q 非本节点 %q，禁止在本节点直调跨节点 EmergencyStop，请经 Hub 执行",
			ev.GetTargetNodeId(), s.nodeID,
		)
	}
	scopeKey := stopScopeKeyFromEvent(ev, s.nodeID)

	var validCallerKey *nervv1.OpKey
	if callerOpKey != nil && spi.ValidateOpKey(callerOpKey) == nil {
		validCallerKey = callerOpKey
	}
	eventDedupKey := stopEventDedupOpKey(s.authorityID, s.nodeID, scopeKey, ev)

	// 1 & 2. P0-05 + NEW-P0-01 + S1-P1-02 根治：与出站起发共享串行边界 + 同事务原子去重/晚到旧代次过滤/落盘 STOP 锁/压制 Agent/作废 WakeIntent！
	var affected []*delivery.AgentRecord
	var stopClosures []delivery.PendingRequestClosure
	var stopSt localstore.StopState
	var dupResult *nervv1.OpResult
	var dupEpoch uint64
	var staleIgnored bool

	_, cancelledInflight, err := s.runner.WithStopLaunchBarrierTracking(scopeKey, func() (uint64, bool, error) {
		// 串行边界内检查完整 OpKey 与 STOP 事件指纹幂等账本（强制核验 op_kind == "emergency_stop"，严禁跨类复用），
		// 消除定向+广播双投把 stop_epoch 推高为 2；命中历史重复记录时返回 applied=false，绝不误取消解停后新发起的在途启动！
		if validCallerKey != nil {
			if existing, _, cachedKind, _, found, lErr := s.runner.LookupEntry(ctx, validCallerKey); lErr == nil && found && existing != nil {
				if cachedKind != "emergency_stop" {
					return 0, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "EmergencyStop OpKey 已绑定不同操作类型 %q，拒绝跨类复用", cachedKind)
				}
				dupResult = existing
			}
		}
		if dupResult == nil && eventDedupKey != nil {
			if existing, _, cachedKind, _, found, lErr := s.runner.LookupEntry(ctx, eventDedupKey); lErr == nil && found && existing != nil {
				if cachedKind != "emergency_stop" {
					return 0, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "EmergencyStop 去重键已绑定不同操作类型 %q，拒绝跨类复用", cachedKind)
				}
				dupResult = existing
				if validCallerKey != nil {
					_ = s.runner.RecordOpResult(ctx, validCallerKey, "", "emergency_stop", existing)
				}
			}
		}
		if dupResult != nil {
			if st, ok, err := s.store.GetStopState(ctx, scopeKey); err == nil && ok {
				dupEpoch = st.StopEpoch
			}
			return dupEpoch, false, nil
		}

		var applied bool
		var txErr error
		stopSt, applied, txErr = s.store.TriggerStopAtEpochAtomic(ctx, scopeKey, ev.GetReason(), ev.GetStopEpoch(), "runtime", func(tx *localstore.ScopedTx, st localstore.StopState) error {
			var sErr error
			affected, stopClosures, sErr = s.runner.StopScopeWithClosuresInTx(ctx, tx, scopeKey, st.StopEpoch, ev.GetReason())
			if sErr != nil {
				return sErr
			}
			primaryKey := validCallerKey
			if primaryKey == nil {
				primaryKey = &nervv1.OpKey{
					Issuer:      s.authorityID,
					SubjectId:   s.nodeID,
					TargetScope: scopeKey,
					OpId:        fmt.Sprintf("emergency-stop-%d", st.StopEpoch),
				}
			}
			recRes := buildStopOpResult(primaryKey, s.authorityID, s.now(), &storedStopRecord{
				ScopeKey:     scopeKey,
				StopEpoch:    st.StopEpoch,
				OverallPhase: int32(nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED),
			})
			if validCallerKey != nil {
				if err := s.runner.SaveOpResultInTx(ctx, tx, validCallerKey, "", "emergency_stop", recRes); err != nil {
					return err
				}
			}
			if eventDedupKey != nil {
				if err := s.runner.SaveOpResultInTx(ctx, tx, eventDedupKey, "", "emergency_stop", recRes); err != nil {
					return err
				}
			}
			return nil
		})
		if txErr != nil {
			return 0, false, txErr
		}
		if !applied {
			staleIgnored = true
			return stopSt.StopEpoch, false, nil
		}
		return stopSt.StopEpoch, true, nil
	})
	if err != nil {
		return nil, err
	}

	if staleIgnored {
		// S1-P1-02：晚到旧 STOP（incomingEpoch <= curEpoch）已幂等忽略，绝不触碰解停后新启实例或改写本地锁！
		phase := nervv1.StopPhase_STOP_PHASE_RUNNING
		if stopSt.DesiredState == "stopped" {
			phase = nervv1.StopPhase_STOP_PHASE_STOPPED
		}
		return &nervv1.EmergencyStopResponse{
			OverallPhase: phase,
			StopEpoch:    stopSt.StopEpoch,
		}, nil
	}

	// NEW-P0-01 + P0-05 根治：同键重投绝不漂白既有 PARTIAL/UNKNOWN 结果，且严格绑定原 (instance_id, run_epoch, control_rev, stop_epoch)：
	// - 若前次已完整收敛为 STOPPED，直接返回精确保存的响应；
	// - 若当前作用域已被显式解停（desired_state != "stopped"）或已被更新停止代取代（curStop.StopEpoch != prevRec.StopEpoch），
	//   严禁触碰任何在跑后继实例，直接返回历史记录的客观状态；
	// - 仅当作用域仍停在原 stop_epoch 且当前 Agent 实例严格等于原 (instance_id, run_epoch, control_rev) 时，
	//   才对未收敛目标继续清理并回写最新状态，绝不误杀解停后新启的 run_epoch=2 实例！
	if dupResult != nil {
		prevRec := decodeStoredStopRecord(dupResult, scopeKey, dupEpoch)
		if nervv1.StopPhase(prevRec.OverallPhase) == nervv1.StopPhase_STOP_PHASE_STOPPED {
			resp := prevRec.toResponse(dupResult)
			return resp, nil
		}
		curStop, hasCurStop, _ := s.store.GetStopState(ctx, scopeKey)
		scopeStillLockedAtOrigEpoch := hasCurStop && curStop.DesiredState == "stopped" && curStop.StopEpoch == prevRec.StopEpoch
		if !scopeStillLockedAtOrigEpoch {
			return prevRec.toResponse(dupResult), nil
		}

		retryTargets := make([]storedStopTarget, 0, len(prevRec.Targets))
		overall := nervv1.StopPhase_STOP_PHASE_STOPPED
		attemptTag := fmt.Sprintf("retry-%d", s.now().UnixNano())
		finalKey := dupResult.GetKey()
		if finalKey == nil && validCallerKey != nil {
			finalKey = validCallerKey
		}
		if finalKey == nil && eventDedupKey != nil {
			finalKey = eventDedupKey
		}
		for _, prevT := range prevRec.Targets {
			if nervv1.StopPhase(prevT.Phase) == nervv1.StopPhase_STOP_PHASE_STOPPED {
				retryTargets = append(retryTargets, prevT)
				continue
			}
			rec, gErr := s.runner.GetAgent(ctx, prevT.AgentID)
			if gErr != nil || !targetMatchesInstance(rec, prevT) {
				// 实例已切换至后继代次或已退出：严禁误杀新实例，保留历史客观目标状态。
				retryTargets = append(retryTargets, prevT)
				overall = worseStopPhase(overall, nervv1.StopPhase(prevT.Phase))
				continue
			}
			outcome := s.stopSingleAgent(ctx, finalKey, scopeKey, prevRec.StopEpoch, rec, attemptTag)
			overall = worseStopPhase(overall, outcome.GetPhase())
			retryTargets = append(retryTargets, storedStopTarget{
				AgentID:            prevT.AgentID,
				InstanceID:         prevT.InstanceID,
				RunEpoch:           prevT.RunEpoch,
				ControlRev:         prevT.ControlRev,
				Phase:              int32(outcome.GetPhase()),
				RemainingChildPids: append([]int32(nil), outcome.GetRemainingChildPids()...),
				Detail:             outcome.GetDetail(),
			})
		}
		if len(retryTargets) == 0 && nervv1.StopPhase(prevRec.OverallPhase) != nervv1.StopPhase_STOP_PHASE_STOPPED {
			overall = nervv1.StopPhase(prevRec.OverallPhase)
		}
		updatedRec := &storedStopRecord{
			ScopeKey:     scopeKey,
			StopEpoch:    prevRec.StopEpoch,
			OverallPhase: int32(overall),
			Targets:      retryTargets,
		}
		updatedRes := buildStopOpResult(finalKey, s.authorityID, s.now(), updatedRec)
		s.persistStopOutcome(ctx, validCallerKey, eventDedupKey, updatedRes)
		return updatedRec.toResponse(updatedRes), nil
	}
	if len(stopClosures) > 0 {
		s.runner.NotifyPendingRequestClosed(ctx, stopClosures)
	}
	s.runner.EmitStoppedStates(affected)

	opKey := validCallerKey
	if opKey == nil {
		if eventDedupKey != nil {
			opKey = eventDedupKey
		} else {
			opKey = &nervv1.OpKey{
				Issuer:      s.authorityID,
				SubjectId:   s.nodeID,
				TargetScope: scopeKey,
				OpId:        fmt.Sprintf("emergency-stop-%d", stopSt.StopEpoch),
			}
		}
	}

	// 3. 并发撤销全部受影响 Agent 的在途回合，并按所有权三分法执行进程组清理或 Detach，
	// 消除多 Agent 串行急停导致的 1 秒以上尾延迟，同时保持结果顺序确定与精确实例绑定（P0-05）。
	overall := nervv1.StopPhase_STOP_PHASE_STOPPED
	storedTargets := make([]storedStopTarget, len(affected), len(affected)+len(cancelledInflight))

	var stopWG sync.WaitGroup
	for i, rec := range affected {
		stopWG.Add(1)
		go func(idx int, agentRec *delivery.AgentRecord) {
			defer stopWG.Done()
			targetOutcome := s.stopSingleAgent(ctx, opKey, scopeKey, stopSt.StopEpoch, agentRec, "")
			storedTargets[idx] = storedStopTarget{
				AgentID:            agentRec.Agent.GetAgentId(),
				InstanceID:         agentRec.Agent.GetInstanceId(),
				RunEpoch:           agentRec.Agent.GetRunEpoch(),
				ControlRev:         agentRec.Handle.ControlRev,
				Phase:              int32(targetOutcome.GetPhase()),
				RemainingChildPids: append([]int32(nil), targetOutcome.GetRemainingChildPids()...),
				Detail:             targetOutcome.GetDetail(),
			}
		}(i, rec)
	}
	stopWG.Wait()
	for _, t := range storedTargets {
		overall = worseStopPhase(overall, nervv1.StopPhase(t.Phase))
	}

	// 3.5 (P0-05 + §8.3): 全部在途驱动起发共享同一个截止上下文等待收敛，杜绝 N 个起发重复等待超 1s；超时仍未收敛诚实标 PARTIAL！
	if len(cancelledInflight) > 0 {
		waitCtx, waitCancel := context.WithTimeout(ctx, inflightStopConvergeTimeout)
		for _, l := range cancelledInflight {
			doneCh := l.Done()
			if doneCh == nil {
				continue
			}
			select {
			case <-doneCh:
			case <-waitCtx.Done():
				detail := "inflight outbound launch cancellation still converging"
				if ctx.Err() != nil {
					detail = "stop caller context done before inflight launch converged"
				}
				overall = worseStopPhase(overall, nervv1.StopPhase_STOP_PHASE_PARTIAL)
				storedTargets = append(storedTargets, storedStopTarget{
					AgentID: l.AgentID(),
					Phase:   int32(nervv1.StopPhase_STOP_PHASE_PARTIAL),
					Detail:  detail,
				})
			}
		}
		waitCancel()
	}

	finalRec := &storedStopRecord{
		ScopeKey:     scopeKey,
		StopEpoch:    stopSt.StopEpoch,
		OverallPhase: int32(overall),
		Targets:      storedTargets,
	}
	finalRes := buildStopOpResult(opKey, s.authorityID, s.now(), finalRec)
	s.persistStopOutcome(ctx, validCallerKey, eventDedupKey, finalRes)
	return finalRec.toResponse(finalRes), nil
}

func (s *Supervisor) deriveStopChildOpKey(parentKey *nervv1.OpKey, scopeKey string, stopEpoch uint64, rec *delivery.AgentRecord, action, attemptTag string) *nervv1.OpKey {
	agentID := rec.Agent.GetAgentId()
	h := sha256.New()
	if parentKey != nil {
		fmt.Fprintf(h, "parent=%s|%s|%s|%s\n", parentKey.GetIssuer(), parentKey.GetSubjectId(), parentKey.GetTargetScope(), parentKey.GetOpId())
	}
	fmt.Fprintf(h, "scope=%s|stop_epoch=%d|action=%s|attempt=%s\n", scopeKey, stopEpoch, action, attemptTag)
	fmt.Fprintf(h, "target=%s|inst=%s|run=%d|ctrl=%d|conn=%d\n",
		agentID, rec.Agent.GetInstanceId(), rec.Agent.GetRunEpoch(), rec.Handle.ControlRev, rec.Handle.ConnEpoch)
	fp := hex.EncodeToString(h.Sum(nil)[:12])
	return &nervv1.OpKey{
		Issuer:      s.authorityID,
		SubjectId:   s.nodeID,
		TargetScope: "agent:" + agentID,
		OpId:        fmt.Sprintf("stop-%d-%s-%s-%s", stopEpoch, action, agentID, fp),
	}
}

func (s *Supervisor) stopSingleAgent(ctx context.Context, parentKey *nervv1.OpKey, scopeKey string, stopEpoch uint64, rec *delivery.AgentRecord, attemptTag string) *nervv1.StopTargetOutcome {
	agentID := rec.Agent.GetAgentId()
	instID := rec.Agent.GetInstanceId()
	runEpoch := rec.Agent.GetRunEpoch()
	ctrlRev := rec.Handle.ControlRev
	targetOutcome := &nervv1.StopTargetOutcome{
		TargetId:   agentID,
		Phase:      nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:  stopEpoch,
		TargetKind: "agent",
	}

	// 若存在在途回合，先经非阻塞通道按实例绑定 CancelTurnForInstance；若派生键被非 cancel 操作占用则切唯一内部键执行。
	if rec.Agent.GetTurnOpen() || rec.CurrentTurnID != "" {
		cancelKey := s.deriveStopChildOpKey(parentKey, scopeKey, stopEpoch, rec, "cancel", attemptTag)
		if _, cErr := s.runner.CancelTurnForInstance(ctx, cancelKey, agentID, instID, runEpoch, ctrlRev, spi.TurnID(rec.CurrentTurnID)); spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
			disambigCancel := s.deriveStopChildOpKey(parentKey, scopeKey, stopEpoch, rec, "cancel", fmt.Sprintf("disambig-%d", s.now().UnixNano()))
			_, _ = s.runner.CancelTurnForInstance(ctx, disambigCancel, agentID, instID, runEpoch, ctrlRev, spi.TurnID(rec.CurrentTurnID))
		}
	}

	closeMode := spi.CloseDetach
	if rec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		closeMode = spi.CloseTerminateOwned
	}
	closeKey := s.deriveStopChildOpKey(parentKey, scopeKey, stopEpoch, rec, "close", attemptTag)
	closeRes, closeErr := s.runner.KillAgentForInstance(ctx, closeKey, agentID, instID, runEpoch, ctrlRev, closeMode)
	if spi.ErrorCodeOf(closeErr) == nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		// P0-05：若派生内部终止键已被外部非 close 操作（如 startKey）预占，严禁复用旧回执，切唯一内部终止键真实清理进程！
		disambigClose := s.deriveStopChildOpKey(parentKey, scopeKey, stopEpoch, rec, "close", fmt.Sprintf("disambig-%d", s.now().UnixNano()))
		closeKey = disambigClose
		closeRes, closeErr = s.runner.KillAgentForInstance(ctx, closeKey, agentID, instID, runEpoch, ctrlRev, closeMode)
	}
	if closeErr != nil || closeRes == nil {
		targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_UNKNOWN
		if closeErr != nil {
			targetOutcome.Detail = closeErr.Error()
		}
		return targetOutcome
	}

	switch closeRes.GetStatus() {
	case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
		receipt := closeRes.GetReceipt()
		ee := receipt.GetEffectEvidence()
		cr := ee.GetCloseReport()
		// P0-05：必须携带与本次 CloseMode 严格相符的 CloseReport，缺报告或模式不符严禁判 STOPPED/L4！
		if receipt == nil || ee == nil || cr == nil || cr.GetCloseMode() != string(closeMode) {
			targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_UNKNOWN
			targetOutcome.Detail = "驱动 Close 回执缺失相符 CloseReport，拒绝确认进程退出"
			return targetOutcome
		}
		targetOutcome.RemainingChildPids = append([]int32(nil), cr.GetRemainingChildPids()...)
		targetOutcome.Detail = cr.GetOutcomeNote()
		if len(targetOutcome.RemainingChildPids) > 0 || rec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
			targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_PARTIAL
		} else if closeMode == spi.CloseTerminateOwned {
			// P0-05：Spawned 受管进程组终止必须具备严格双 L4 EFFECT_CONFIRMED 证据才可报告 STOPPED。
			if receipt.GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED &&
				ee.GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
				targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_STOPPED
			} else {
				targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_PARTIAL
				if targetOutcome.Detail == "" {
					targetOutcome.Detail = "驱动 Close 回执未达双 L4 EFFECT_CONFIRMED 退出证据"
				}
			}
		} else {
			targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_STOPPED
		}
	case nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN:
		targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_UNKNOWN
		targetOutcome.Detail = closeRes.GetReason()
	default:
		targetOutcome.Phase = nervv1.StopPhase_STOP_PHASE_PARTIAL
		targetOutcome.Detail = closeRes.GetReason()
	}
	return targetOutcome
}

func (s *Supervisor) persistStopOutcome(ctx context.Context, validCallerKey, eventDedupKey *nervv1.OpKey, res *nervv1.OpResult) {
	if validCallerKey != nil {
		_ = s.runner.RecordOpResult(ctx, validCallerKey, "", "emergency_stop", res)
	}
	if eventDedupKey != nil {
		_ = s.runner.RecordOpResult(ctx, eventDedupKey, "", "emergency_stop", res)
	}
}

func targetMatchesInstance(rec *delivery.AgentRecord, prev storedStopTarget) bool {
	if rec == nil || rec.Agent == nil || prev.InstanceID == "" || prev.RunEpoch == 0 {
		return false
	}
	if rec.Agent.GetInstanceId() != prev.InstanceID || rec.Agent.GetRunEpoch() != prev.RunEpoch {
		return false
	}
	if prev.ControlRev > 0 && rec.Handle.ControlRev != prev.ControlRev {
		return false
	}
	return true
}

func (r *storedStopRecord) toResponse(res *nervv1.OpResult) *nervv1.EmergencyStopResponse {
	targets := make([]*nervv1.StopTargetOutcome, 0, len(r.Targets))
	for _, t := range r.Targets {
		targets = append(targets, &nervv1.StopTargetOutcome{
			TargetId:           t.AgentID,
			Phase:              nervv1.StopPhase(t.Phase),
			RemainingChildPids: append([]int32(nil), t.RemainingChildPids...),
			Detail:             t.Detail,
			StopEpoch:          r.StopEpoch,
			TargetKind:         "agent",
		})
	}
	return &nervv1.EmergencyStopResponse{
		Result:       res,
		OverallPhase: nervv1.StopPhase(r.OverallPhase),
		StopEpoch:    r.StopEpoch,
		Targets:      targets,
	}
}

func buildStopOpResult(opKey *nervv1.OpKey, authorityID string, now time.Time, rec *storedStopRecord) *nervv1.OpResult {
	var detailBytes []byte
	phase := nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED
	if rec != nil {
		detailBytes, _ = json.Marshal(rec)
		phase = nervv1.StopPhase(rec.OverallPhase)
	}

	// P0-05 反例 B 根治：严格区分「停止意图/停止锁已持久提交」与「受管进程实际退出已确证」：
	// 仅当全部目标均获确证退出（STOP_PHASE_STOPPED）才授予双 L4 EFFECT_CONFIRMED；
	// PARTIAL 仅授 L3 DELIVERED；UNKNOWN 与 STOP_REQUESTED 顶层诚实返回 OUTCOME_STATUS_UNKNOWN + L1 COMMITTED，绝不伪造 L4！
	status := nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	errCode := nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
	reason := "停止锁已持久化提交，待确认受管进程退出"
	receiptLevel := nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED
	effectLevel := nervv1.EvidenceLevel_EVIDENCE_LEVEL_UNSPECIFIED
	stage := "stop_intent_committed"

	switch phase {
	case nervv1.StopPhase_STOP_PHASE_STOPPED:
		status = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
		errCode = nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED
		reason = ""
		receiptLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED
		effectLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED
		stage = "stop_effect_confirmed"
	case nervv1.StopPhase_STOP_PHASE_PARTIAL:
		status = nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
		errCode = nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED
		reason = ""
		receiptLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
		effectLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED
		stage = "stop_intent_committed_partial"
	case nervv1.StopPhase_STOP_PHASE_UNKNOWN:
		status = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
		errCode = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
		reason = stopUnknownReason(rec)
		receiptLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED
		effectLevel = nervv1.EvidenceLevel_EVIDENCE_LEVEL_UNSPECIFIED
		stage = "stop_intent_committed_exit_unknown"
	}

	return &nervv1.OpResult{
		Key:       opKey,
		Status:    status,
		ErrorCode: errCode,
		Reason:    reason,
		Receipt: &nervv1.Receipt{
			OpKey:         opKey,
			EvidenceLevel: receiptLevel,
			AuthorityId:   authorityID,
			IssuedAt:      timestamppb.New(now),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: effectLevel,
				DeliveryStage: stage,
				DetailType:    detailTypeStopRecord,
				DetailBytes:   detailBytes,
			},
		},
	}
}

func stopUnknownReason(rec *storedStopRecord) string {
	if rec != nil {
		for _, t := range rec.Targets {
			if nervv1.StopPhase(t.Phase) == nervv1.StopPhase_STOP_PHASE_UNKNOWN && t.Detail != "" {
				return fmt.Sprintf("停止锁已持久化提交，但目标 %s 退出结果未明: %s", t.AgentID, t.Detail)
			}
		}
	}
	return "停止锁已持久化提交，但受管进程退出结果未明"
}

func decodeStoredStopRecord(res *nervv1.OpResult, fallbackScope string, fallbackEpoch uint64) *storedStopRecord {
	if ee := res.GetReceipt().GetEffectEvidence(); ee != nil && len(ee.GetDetailBytes()) > 0 {
		switch ee.GetDetailType() {
		case detailTypeStopRecord:
			out := &storedStopRecord{}
			if err := json.Unmarshal(ee.GetDetailBytes(), out); err == nil {
				if out.StopEpoch == 0 {
					out.StopEpoch = fallbackEpoch
				}
				if out.ScopeKey == "" {
					out.ScopeKey = fallbackScope
				}
				return out
			}
		case detailTypeStopResponse:
			legacy := &nervv1.EmergencyStopResponse{}
			if err := proto.Unmarshal(ee.GetDetailBytes(), legacy); err == nil {
				ep := legacy.GetStopEpoch()
				if ep == 0 {
					ep = fallbackEpoch
				}
				targets := make([]storedStopTarget, 0, len(legacy.GetTargets()))
				for _, t := range legacy.GetTargets() {
					targets = append(targets, storedStopTarget{
						AgentID:            t.GetTargetId(),
						Phase:              int32(t.GetPhase()),
						RemainingChildPids: append([]int32(nil), t.GetRemainingChildPids()...),
						Detail:             t.GetDetail(),
					})
				}
				return &storedStopRecord{
					ScopeKey:     fallbackScope,
					StopEpoch:    ep,
					OverallPhase: int32(legacy.GetOverallPhase()),
					Targets:      targets,
				}
			}
		}
	}
	return &storedStopRecord{
		ScopeKey:     fallbackScope,
		StopEpoch:    fallbackEpoch,
		OverallPhase: int32(nervv1.StopPhase_STOP_PHASE_UNKNOWN),
	}
}

// HandleTriggerFire 按 FireKey 派生确定性执行 OpKey 响应权威触发决定，并执行制品字节可达门禁与回路防风暴联锁。
func (s *Supervisor) HandleTriggerFire(ctx context.Context, ev *nervv1.TriggerFiredEvent) (*nervv1.OpResult, error) {
	if ev == nil || ev.GetRuleId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "TriggerFiredEvent 缺少 rule_id")
	}

	fireKey := canonicalFireKey(ev)
	derivedOpID := ev.GetDerivedOpId()
	if derivedOpID == "" {
		sum := sha256.Sum256([]byte(fireKey))
		derivedOpID = "fire-" + hex.EncodeToString(sum[:12])
	}
	opKey := &nervv1.OpKey{
		Issuer:      s.authorityID,
		SubjectId:   s.nodeID,
		TargetScope: fmt.Sprintf("trigger:%s", ev.GetRuleId()),
		OpId:        derivedOpID,
	}

	// 1. 幂等查账：同一 FireKey 至多执行一次（纯只读 ReadTx，P0-03）。
	var existing *nervv1.OpResult
	if err := s.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		row, err := tx.QueryRow(ctx, "SELECT result_pb FROM runtime_trigger_fires WHERE fire_key = ?", fireKey)
		if err != nil {
			return err
		}
		var pb []byte
		if err := row.Scan(&pb); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return err
		}
		res := &nervv1.OpResult{}
		if err := proto.Unmarshal(pb, res); err != nil {
			return err
		}
		existing = res
		return nil
	}); err != nil {
		return nil, err
	}
	if existing != nil {
		return existing, nil
	}

	// 2. 定位匹配目标角色的活跃 Agent。
	target, err := s.findTriggerTarget(ctx, ev)
	if err != nil {
		res := &nervv1.OpResult{
			Key:       opKey,
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: spi.ErrorCodeOf(err),
			Reason:    err.Error(),
		}
		return res, nil
	}

	// 3. 检查本地持久 STOP 锁。
	if stopped, stopEpoch, reason, err := s.checkAgentStopped(ctx, target.Agent); err != nil {
		return nil, err
	} else if stopped {
		res := &nervv1.OpResult{
			Key:       opKey,
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
			Reason:    fmt.Sprintf("STOP 锁(epoch=%d)生效，拒绝触发器点火: %s", stopEpoch, reason),
		}
		return res, nil
	}

	// 4. 若触发器依赖制品，先校验执行侧字节可达门禁（Doc 01/02）。
	if ev.GetArtifactUri() != "" && s.workspace != nil {
		reachable, err := s.workspace.CheckArtifactReachable(ctx, s.nodeID, ev.GetArtifactUri())
		if err != nil {
			return nil, err
		}
		if !reachable {
			_ = s.runner.UpdateAgentBlockState(ctx, target.Agent.GetAgentId(), nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED, "waiting_for_bytes")
			res := &nervv1.OpResult{
				Key:       opKey,
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE,
				Reason:    fmt.Sprintf("制品 %s 在节点 %s 字节未就绪", ev.GetArtifactUri(), s.nodeID),
			}
			return res, nil
		}
	}

	// 5. 防风暴回路联锁检查（Layer A 每 Agent 滑动窗）。
	ilKey := interlock.Key{
		OwnerID: target.Agent.GetOwnerId(),
		NodeID:  target.Agent.GetNodeId(),
		AgentID: target.Agent.GetAgentId(),
	}
	dec := s.interlock.Allow(ilKey, 1)
	if !dec.Allowed {
		_ = s.runner.UpdateAgentBlockState(ctx, target.Agent.GetAgentId(), nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_LOOP_INTERLOCK, fmt.Sprintf("trigger loop_interlock: %s (aggregated=%d)", dec.Reason, dec.AggregatedCount))
		res := &nervv1.OpResult{
			Key:       opKey,
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
			Reason:    dec.Reason,
		}
		return res, nil
	}

	// 6. 构造控制触发帧入箱并尝试唤醒（cron 触发绕过 draft_wait）。
	contentKind := "control_trigger"
	if ev.GetScheduledSlot() != "" {
		contentKind = "control_cron"
	}
	payload := fmt.Sprintf("trigger rule=%s rev=%d slot=%s artifact=%s", ev.GetRuleId(), ev.GetRuleRev(), ev.GetScheduledSlot(), ev.GetArtifactUri())
	frame := &nervv1.DeliveryFrame{
		FrameVersion:   delivery.DeliveryFrameVersion,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PLATFORM,
		From:           "nerv.trigger",
		OwnerId:        target.Agent.GetOwnerId(),
		Trust:          "same_owner_open",
		ContentKind:    contentKind,
		EventRef:       ev.GetSourceRef(),
		MaxBytes:       delivery.DefaultFrameMaxBytes,
		Payload:        []byte(payload),
	}
	if err := s.runner.EnqueueEvent(ctx, target.Agent.GetAgentId(), frame); err != nil {
		return nil, err
	}

	res := &nervv1.OpResult{
		Key:    opKey,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         opKey,
			EventRef:      ev.GetSourceRef(),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			AuthorityId:   s.authorityID,
			IssuedAt:      timestamppb.New(s.now()),
		},
	}

	// 7. 持久化触发器幂等执行账本。
	pb, err := proto.Marshal(res)
	if err != nil {
		return nil, err
	}
	if err := s.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		_, err := tx.Exec(ctx,
			"INSERT OR REPLACE INTO runtime_trigger_fires (fire_key, derived_op_id, result_pb, created_at) VALUES (?, ?, ?, ?)",
			fireKey, derivedOpID, pb, s.now().UnixNano(),
		)
		return err
	}); err != nil {
		return nil, err
	}
	return res, nil
}

// ReportPendingRequestClosed 将节点运行时清理的挂起原生请求先落盘至 runtime_card_results，
// 再经 ControlBus 上报 card.result 并在确认发布成功后标记已上报；
// 若节点与 Hub 瞬断导致发布失败，未上报记录留在 runtime_card_results 中由 ListUnreportedCardResults 启动对账幂等补报。
func (s *Supervisor) ReportPendingRequestClosed(ctx context.Context, closures []delivery.PendingRequestClosure) error {
	var firstErr error
	for _, c := range closures {
		if c.CardID == "" || c.RequestKey == nil {
			continue
		}
		cardRev := c.RequestKey.GetCardRev()
		if cardRev == 0 {
			cardRev = 1
		}
		finalState := c.FinalState
		if finalState == nervv1.CardState_CARD_STATE_UNSPECIFIED {
			finalState = nervv1.CardState_CARD_STATE_CANCELLED
		}
		closedAt := c.ClosedAt
		if closedAt.IsZero() {
			closedAt = s.now()
		}
		ev := &nervv1.CardResultReportedEvent{
			CardId:     c.CardID,
			CardRev:    cardRev,
			NodeId:     s.nodeID,
			FinalState: finalState,
			Detail:     c.Reason,
			ReportedAt: timestamppb.New(closedAt),
		}
		if err := s.runner.RecordCardResultWithState(ctx, "", nil, nil, nil, ev); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		// 以本地首条已落盘终态为唯一真相源（防止迟到清理覆盖已记录的 APPLIED 终态）。
		authoritative := ev
		if savedEv, found, _, lErr := s.runner.LoadCardResult(ctx, ev.GetCardId(), ev.GetCardRev()); lErr != nil {
			if firstErr == nil {
				firstErr = lErr
			}
			continue
		} else if found {
			authoritative = savedEv
		}
		if err := s.publishAndMarkCardResult(ctx, authoritative); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ReportNativeRequestOpen 将节点侧原生弹窗事件通过 ControlBus 上报至 Hub（Node->Hub card.open）。
func (s *Supervisor) ReportNativeRequestOpen(ctx context.Context, ev *nervv1.CardOpenedEvent) error {
	return s.ReportNativeRequestOpenWithOptions(ctx, ev, nil)
}

// ReportNativeRequestOpenWithOptions 上报 card.open 并于信封 Meta 透传非明文权限选项清单（供 Hub 校验允许选项与主权升格，NEW-P0-02）。
func (s *Supervisor) ReportNativeRequestOpenWithOptions(ctx context.Context, ev *nervv1.CardOpenedEvent, options []*nervv1.PermissionOption) error {
	if ev == nil {
		return nil
	}
	// #307：严禁将 fail-closed 哨兵版本(^uint64(0)) 经 ControlBus 发往 Hub 制造无法应用的毒卡。
	if ev.GetResourceRev() == versionFailClosedSentinel ||
		ev.GetPolicyRev() == versionFailClosedSentinel ||
		ev.GetPairingEpoch() == versionFailClosedSentinel {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE,
			"拒绝上报携带 fail-closed 哨兵版本(%d/%d/%d)的 card.open",
			ev.GetResourceRev(), ev.GetPolicyRev(), ev.GetPairingEpoch())
	}
	// R7-P1-08：严禁将已超过 expires_at 的过期 card.open 发往 Hub 污染人类收件箱。
	if ev.GetExpiresAt() != nil && !s.now().Before(ev.GetExpiresAt().AsTime()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "拒绝上报已超过 expires_at 的过期 card.open")
	}
	if s.controlBus == nil {
		return nil
	}
	payload, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	var meta map[string]string
	if len(options) > 0 {
		type optionMeta struct {
			OptionID                 string `json:"option_id"`
			Label                    string `json:"label,omitempty"`
			Scope                    int32  `json:"scope,omitempty"`
			RequiresSovereignSignoff bool   `json:"requires_sovereign_signoff,omitempty"`
		}
		items := make([]optionMeta, 0, len(options))
		for _, opt := range options {
			if opt == nil || opt.GetOptionId() == "" {
				continue
			}
			items = append(items, optionMeta{
				OptionID:                 opt.GetOptionId(),
				Label:                    opt.GetLabel(),
				Scope:                    int32(opt.GetScope()),
				RequiresSovereignSignoff: opt.GetRequiresSovereignSignoff(),
			})
		}
		if len(items) > 0 {
			if rawOpts, err := json.Marshal(items); err == nil {
				meta = map[string]string{MetaKeyCardOptions: string(rawOpts)}
			}
		}
	}
	return s.controlBus.PublishControl(ctx, s.cardOpenSubject, &nervv1.CanonicalEnvelope{
		ProtocolVersion:  "v1",
		RequiredFeatures: spi.RequiredFeaturesFromContext(ctx),
		AuthorityId:      s.authorityID,
		PayloadType:      PayloadTypeCardOpened,
		Payload:          payload,
		Meta:             meta,
	})
}

func (s *Supervisor) finalizeCardResult(
	ctx context.Context,
	agentID string,
	rkToDelete *nervv1.RequestKey,
	opKey *nervv1.OpKey,
	ev *nervv1.CardResultReportedEvent,
	hasDispatchLock bool,
	outcome localstore.DispatchOutcome,
) error {
	if err := s.runner.RecordCardResultWithState(ctx, agentID, rkToDelete, opKey, &nervv1.OpResult{
		Key:       opKey,
		Status:    cardStateToOutcomeStatus(ev.GetFinalState()),
		ErrorCode: ev.GetErrorCode(),
		Reason:    ev.GetDetail(),
	}, ev); err != nil {
		return err
	}
	// 以本地已持久化的首条终态为唯一真相源（防迟到结果覆盖已记录的 APPLIED）。
	authoritative := ev
	if savedEv, found, _, lErr := s.runner.LoadCardResult(ctx, ev.GetCardId(), ev.GetCardRev()); lErr == nil && found {
		authoritative = savedEv
		outcome = cardStateToDispatchOutcome(savedEv.GetFinalState())
	}
	if hasDispatchLock {
		if cErr := s.store.CompleteDispatchWithDetail(ctx, authoritative.GetCardId(), authoritative.GetCardRev(), outcome, int32(authoritative.GetErrorCode()), authoritative.GetDetail()); cErr != nil && !errors.Is(cErr, localstore.ErrRevisionConflict) {
			return cErr
		}
	}
	return s.publishAndMarkCardResult(ctx, authoritative)
}

func (s *Supervisor) acquireCardReportSlot(ctx context.Context, cardID string, cardRev uint64) (func(), error) {
	key := fmt.Sprintf("%s#%d", cardID, cardRev)
	for {
		s.reportMu.Lock()
		waitCh, busy := s.reportingCards[key]
		if !busy {
			ch := make(chan struct{})
			s.reportingCards[key] = ch
			s.reportMu.Unlock()
			return func() {
				s.reportMu.Lock()
				delete(s.reportingCards, key)
				close(ch)
				s.reportMu.Unlock()
			}, nil
		}
		s.reportMu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *Supervisor) publishAndMarkCardResult(ctx context.Context, ev *nervv1.CardResultReportedEvent) error {
	if ev == nil {
		return nil
	}
	release, err := s.acquireCardReportSlot(ctx, ev.GetCardId(), ev.GetCardRev())
	if err != nil {
		return err
	}
	defer release()

	// R2-P2-01：在同卡单飞槽位内复核本地回报标记，杜绝实时回送与 ReconcileOnStartup 并发竞争造成重复发布 APPLIED。
	if _, found, reported, lErr := s.runner.LoadCardResult(ctx, ev.GetCardId(), ev.GetCardRev()); lErr == nil && found && reported {
		_ = s.store.MarkDispatchResultReported(ctx, ev.GetCardId(), ev.GetCardRev())
		return nil
	}
	if err := s.publishCardResult(ctx, ev); err != nil {
		return err
	}
	_ = s.store.MarkDispatchResultReported(ctx, ev.GetCardId(), ev.GetCardRev())
	return s.runner.MarkCardResultReported(ctx, ev.GetCardId(), ev.GetCardRev())
}

func (s *Supervisor) publishCardResult(ctx context.Context, ev *nervv1.CardResultReportedEvent) error {
	if s.controlBus == nil {
		return nil
	}
	payload, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	return s.controlBus.PublishControl(ctx, s.cardResultSubject, &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		AuthorityId:     s.authorityID,
		PayloadType:     PayloadTypeCardResult,
		Payload:         payload,
	})
}

type versionSnapshot struct {
	set          bool
	resourceRev  uint64
	policyRev    uint64
	pairingEpoch uint64
}

func (s *Supervisor) validateCardBinding(ctx context.Context, rec *delivery.AgentRecord, ev *nervv1.CardDecidedEvent, checkVersion bool, prev *versionSnapshot) (versionSnapshot, error) {
	rk := ev.GetRequestKey()
	if rec.Agent.GetOwnerId() != rk.GetOwnerId() ||
		rec.Agent.GetNodeId() != rk.GetNodeId() ||
		rec.Handle.ConnEpoch != rk.GetConnEpoch() {
		return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标实例 owner/node/conn_epoch 与 RequestKey 失配")
	}
	entries, err := s.runner.ListPendingRequestEntries(ctx, rec.Agent.GetAgentId())
	if err != nil || len(entries) == 0 {
		return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "本地不存在匹配的挂起原生请求")
	}
	// #307：卡片自身携带 fail-closed 哨兵值属于非法毒卡，永久拒收 STALE。
	if ev.GetResourceRev() == versionFailClosedSentinel ||
		ev.GetPolicyRev() == versionFailClosedSentinel ||
		ev.GetPairingEpoch() == versionFailClosedSentinel {
		return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "CardDecidedEvent 携带非法 fail-closed 哨兵版本，拒绝派发")
	}

	var curResRev, curPolRev, curPairEpoch uint64
	var snap versionSnapshot
	if checkVersion {
		if s.versionProvider != nil {
			// P1-12 + #323：单次读取权威版本快照（上层在前置检查与驱动前终检各执行一次构成跨栅栏双读，
			// 避免单卡叠加 30 次跨广域网 kv.Get）；若遇跨广域网瞬态超时返回 ^uint64(0) 哨兵值，
			// 严格返回 HOME_UNAVAILABLE 留待重试，绝不误判为永久版本漂移写死 CARD_STATE_STALE！
			curResRev, curPolRev, curPairEpoch = s.versionProvider(ctx, rec.Agent.GetAgentId())
			if curResRev == versionFailClosedSentinel || curPolRev == versionFailClosedSentinel || curPairEpoch == versionFailClosedSentinel {
				return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "权威版本快照瞬态不可用(fail-closed)，保留重试")
			}
			if prev != nil && prev.set && (curResRev != prev.resourceRev || curPolRev != prev.policyRev || curPairEpoch != prev.pairingEpoch) {
				return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "权威版本快照读取期间发生并发漂移(%d/%d/%d -> %d/%d/%d)，拒绝派发",
					prev.resourceRev, prev.policyRev, prev.pairingEpoch, curResRev, curPolRev, curPairEpoch)
			}
			if ev.GetResourceRev() != curResRev {
				return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "CardDecidedEvent resource_rev(%d) 与当前节点权威版本(%d) 不匹配", ev.GetResourceRev(), curResRev)
			}
			if ev.GetPolicyRev() != curPolRev {
				return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "CardDecidedEvent policy_rev(%d) 与当前节点权威版本(%d) 不匹配", ev.GetPolicyRev(), curPolRev)
			}
			if ev.GetPairingEpoch() != curPairEpoch {
				return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "CardDecidedEvent pairing_epoch(%d) 与当前节点权威版本(%d) 不匹配", ev.GetPairingEpoch(), curPairEpoch)
			}
			snap = versionSnapshot{set: true, resourceRev: curResRev, policyRev: curPolRev, pairingEpoch: curPairEpoch}
		} else if ev.GetResourceRev() > 0 || ev.GetPolicyRev() > 0 || ev.GetPairingEpoch() > 0 {
			// 卡片携带非零版本绑定但节点未装配权威 VersionProvider 时失败关闭，绝不跳过核验。
			return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "节点未装配 VersionProvider，无法核验非零版本绑定(%d/%d/%d)", ev.GetResourceRev(), ev.GetPolicyRev(), ev.GetPairingEpoch())
		}
	} else if prev != nil && prev.set {
		curResRev, curPolRev, curPairEpoch = prev.resourceRev, prev.policyRev, prev.pairingEpoch
		snap = *prev
	}

	var lastErr error
	for _, entry := range entries {
		p := entry.RequestKey
		if p.GetNativeRequestId() != rk.GetNativeRequestId() {
			continue
		}
		if !entry.ExpiresAt.IsZero() && !s.now().Before(entry.ExpiresAt) {
			return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "本地原生权限请求已超过原生 expires_at")
		}
		if err := spi.ValidateCardDecidedBinding(ev, p, curResRev, curPolRev, curPairEpoch); err == nil {
			return snap, nil
		} else {
			lastErr = err
		}
	}
	if lastErr != nil {
		return versionSnapshot{}, lastErr
	}
	return versionSnapshot{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "10 元组 RequestKey 校验失配")
}

func classifyPermissionOpResult(expectedOpKey *nervv1.OpKey, res *nervv1.OpResult) (localstore.DispatchOutcome, nervv1.CardState, nervv1.ErrorCode, string) {
	switch res.GetStatus() {
	case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
		// NEW-P1-04 根治：
		// 1. Receipt.EvidenceLevel 与 Receipt.EffectEvidence.EvidenceLevel 两者均必须严格等于 L4 EFFECT_CONFIRMED
		//    （禁止 >= 防未知枚举 99，且绝不允许内外矛盾如 Receipt=L4 / EffectEvidence=L3 或 99）；
		// 2. 结果外层 res.Key 与 res.Receipt.OpKey 均必须非空且与 expectedOpKey 完整 4 元组精确相等！
		receipt := res.GetReceipt()
		if receipt == nil {
			return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				"驱动回执缺失 Receipt，拒绝升格 APPLIED"
		}
		if receipt.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
			return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				fmt.Sprintf("驱动回执 EvidenceLevel=%s(%d) 非严格 L4 EFFECT_CONFIRMED，拒绝升格 APPLIED", receipt.GetEvidenceLevel().String(), int32(receipt.GetEvidenceLevel()))
		}
		eff := receipt.GetEffectEvidence()
		if eff == nil || eff.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
			got := nervv1.EvidenceLevel_EVIDENCE_LEVEL_UNSPECIFIED
			if eff != nil {
				got = eff.GetEvidenceLevel()
			}
			return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				fmt.Sprintf("驱动 EffectEvidence.EvidenceLevel=%s(%d) 非严格 L4 EFFECT_CONFIRMED（缺失或与外层矛盾），拒绝升格 APPLIED", got.String(), int32(got))
		}
		// NEW-P1-04 阶段一致性防线：纯 L3 投递/写管阶段与双 L4 声明自相矛盾，严禁升格 APPLIED。
		switch strings.ToLower(strings.TrimSpace(eff.GetDeliveryStage())) {
		case "holder_written", "driver_accepted", "offered":
			return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				fmt.Sprintf("驱动 EffectEvidence.DeliveryStage=%q 仅代表未确认终点的写管/投递阶段，与 L4 EFFECT_CONFIRMED 矛盾，拒绝升格 APPLIED", eff.GetDeliveryStage())
		}
		if expectedOpKey != nil {
			if res.GetKey() == nil || !proto.Equal(res.GetKey(), expectedOpKey) {
				return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
					"驱动结果 OpKey 缺失或与本次权限派发不匹配，拒绝升格 APPLIED"
			}
			if receipt.GetOpKey() == nil || !proto.Equal(receipt.GetOpKey(), expectedOpKey) {
				return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
					"驱动回执 Receipt.OpKey 缺失或与本次权限派发不匹配，拒绝升格 APPLIED"
			}
		}
		return localstore.DispatchApplied, nervv1.CardState_CARD_STATE_APPLIED, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "permission reply applied"
	case nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:
		if res.GetErrorCode() == nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE {
			return localstore.DispatchExpired, nervv1.CardState_CARD_STATE_EXPIRED, res.GetErrorCode(), res.GetReason()
		}
		return localstore.DispatchStale, nervv1.CardState_CARD_STATE_STALE, res.GetErrorCode(), res.GetReason()
	default:
		return localstore.DispatchUnknown, nervv1.CardState_CARD_STATE_UNKNOWN, nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, res.GetReason()
	}
}

func stopEventDedupOpKey(authorityID, nodeID, scopeKey string, ev *nervv1.EmergencyStopIssuedEvent) *nervv1.OpKey {
	if ev == nil || (ev.GetStopEpoch() == 0 && ev.GetIssuedAt() == nil) {
		return nil
	}
	var sec int64
	var nanos int32
	if ts := ev.GetIssuedAt(); ts != nil {
		sec = ts.GetSeconds()
		nanos = ts.GetNanos()
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s|%s|%d.%d", scopeKey, ev.GetStopEpoch(), ev.GetIssuedBy(), ev.GetReason(), sec, nanos)))
	return &nervv1.OpKey{
		Issuer:      authorityID,
		SubjectId:   nodeID,
		TargetScope: "stop-dedup:" + scopeKey,
		OpId:        "stop-ev-" + hex.EncodeToString(sum[:12]),
	}
}

func cardStateToDispatchOutcome(st nervv1.CardState) localstore.DispatchOutcome {
	switch st {
	case nervv1.CardState_CARD_STATE_APPLIED:
		return localstore.DispatchApplied
	case nervv1.CardState_CARD_STATE_EXPIRED:
		return localstore.DispatchExpired
	case nervv1.CardState_CARD_STATE_STALE, nervv1.CardState_CARD_STATE_CANCELLED:
		return localstore.DispatchStale
	default:
		return localstore.DispatchUnknown
	}
}

func (s *Supervisor) collectMultiScopeStopChecks(ctx context.Context, agent *nervv1.Agent) (agentEpoch uint64, extra []localstore.ScopeStopCheck, stopped bool, reason string, err error) {
	checkOne := func(scopeKey string) (uint64, bool, string, error) {
		st, ok, gErr := s.store.GetStopState(ctx, scopeKey)
		if gErr != nil {
			return 0, false, "", gErr
		}
		if !ok {
			return 0, false, "", nil
		}
		if st.DesiredState == "stopped" {
			return st.StopEpoch, true, st.Reason, nil
		}
		return st.StopEpoch, false, "", nil
	}

	if agentEpoch, stopped, reason, err = checkOne("agent:" + agent.GetAgentId()); err != nil || stopped {
		return
	}
	if agent.GetSwarmId() != "" {
		var ep uint64
		if ep, stopped, reason, err = checkOne("swarm:" + agent.GetSwarmId()); err != nil || stopped {
			return
		}
		extra = append(extra, localstore.ScopeStopCheck{ScopeKey: "swarm:" + agent.GetSwarmId(), ExpectedStopEpoch: ep})
	}
	if agent.GetNodeId() != "" {
		var ep uint64
		if ep, stopped, reason, err = checkOne("node:" + agent.GetNodeId()); err != nil || stopped {
			return
		}
		extra = append(extra, localstore.ScopeStopCheck{ScopeKey: "node:" + agent.GetNodeId(), ExpectedStopEpoch: ep})
	}
	return agentEpoch, extra, false, "", nil
}

func dispatchOutcomeToCardState(o localstore.DispatchOutcome) nervv1.CardState {
	switch o {
	case localstore.DispatchApplied:
		return nervv1.CardState_CARD_STATE_APPLIED
	case localstore.DispatchStale:
		return nervv1.CardState_CARD_STATE_STALE
	case localstore.DispatchExpired:
		return nervv1.CardState_CARD_STATE_EXPIRED
	default:
		return nervv1.CardState_CARD_STATE_UNKNOWN
	}
}

func (s *Supervisor) checkAgentStopped(ctx context.Context, agent *nervv1.Agent) (bool, uint64, string, error) {
	for _, sc := range []string{
		"node:" + agent.GetNodeId(),
		"swarm:" + agent.GetSwarmId(),
		"agent:" + agent.GetAgentId(),
	} {
		st, ok, err := s.store.GetStopState(ctx, sc)
		if err != nil {
			return false, 0, "", err
		}
		if ok && st.DesiredState == "stopped" {
			return true, st.StopEpoch, st.Reason, nil
		}
	}
	return false, 0, "", nil
}

func stopScopeForAgent(agent *nervv1.Agent, _ uint64, ctx context.Context, store *localstore.LocalStateDB) string {
	for _, sc := range []string{
		"agent:" + agent.GetAgentId(),
		"swarm:" + agent.GetSwarmId(),
		"node:" + agent.GetNodeId(),
	} {
		if st, ok, err := store.GetStopState(ctx, sc); err == nil && ok && st.DesiredState == "stopped" {
			return sc
		}
	}
	return "agent:" + agent.GetAgentId()
}

func stopScopeKeyFromEvent(ev *nervv1.EmergencyStopIssuedEvent, defaultNodeID string) string {
	if ev.GetTargetAgentId() != "" {
		return "agent:" + ev.GetTargetAgentId()
	}
	if ev.GetTargetSwarmId() != "" {
		return "swarm:" + ev.GetTargetSwarmId()
	}
	if ev.GetTargetNodeId() != "" {
		return "node:" + ev.GetTargetNodeId()
	}
	return "node:" + defaultNodeID
}

func (s *Supervisor) findTriggerTarget(ctx context.Context, ev *nervv1.TriggerFiredEvent) (*delivery.AgentRecord, error) {
	agents, err := s.runner.ListAgents(ctx)
	if err != nil {
		return nil, err
	}
	wantSwarm := ""
	if sk := ev.GetSourceRef().GetStreamKey(); sk != nil && sk.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
		wantSwarm = sk.GetScopeId()
	}
	for _, rec := range agents {
		st := rec.Agent.GetRuntimeState()
		if st == nervv1.RuntimeState_RUNTIME_STATE_DEAD || st == nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
			continue
		}
		// on_stall 等触发器严格排除合法等人的 BLOCKED(awaiting_human / sovereign_signoff)。
		if st == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
			(rec.Agent.GetBlockedReason() == "awaiting_human" || rec.Agent.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF) {
			continue
		}
		if wantSwarm != "" && rec.Agent.GetSwarmId() != wantSwarm {
			continue
		}
		if ev.GetTargetRole() != "" && rec.Agent.GetRole() != ev.GetTargetRole() && rec.Agent.GetAgentId() != ev.GetTargetRole() {
			continue
		}
		return rec, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到匹配触发目标 role=%q swarm=%q 的活跃 Agent", ev.GetTargetRole(), wantSwarm)
}

func canonicalFireKey(ev *nervv1.TriggerFiredEvent) string {
	sourcePart := ev.GetScheduledSlot()
	if ref := ev.GetSourceRef(); ref != nil {
		if uri, err := spi.FormatEventRefURI(ref); err == nil {
			sourcePart = uri
		}
	}
	return fmt.Sprintf("%s|%s|%d|%s", ev.GetHomeAuthorityId(), ev.GetRuleId(), ev.GetRuleRev(), sourcePart)
}

func formatStoredOpKey(k *nervv1.OpKey) string {
	if k == nil {
		return ""
	}
	return fmt.Sprintf("%s|%s|%s|%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

func parseStoredOpKey(raw string) *nervv1.OpKey {
	parts := strings.Split(raw, "|")
	if len(parts) != 4 {
		return nil
	}
	return &nervv1.OpKey{
		Issuer:      parts[0],
		SubjectId:   parts[1],
		TargetScope: parts[2],
		OpId:        parts[3],
	}
}

func cardStateToOutcomeStatus(st nervv1.CardState) nervv1.OutcomeStatus {
	switch st {
	case nervv1.CardState_CARD_STATE_APPLIED:
		return nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	case nervv1.CardState_CARD_STATE_STALE, nervv1.CardState_CARD_STATE_EXPIRED, nervv1.CardState_CARD_STATE_CANCELLED:
		return nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED
	default:
		return nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
	}
}

func worseStopPhase(a, b nervv1.StopPhase) nervv1.StopPhase {
	rank := func(p nervv1.StopPhase) int {
		switch p {
		case nervv1.StopPhase_STOP_PHASE_UNKNOWN:
			return 3
		case nervv1.StopPhase_STOP_PHASE_PARTIAL:
			return 2
		default:
			return 1
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}
