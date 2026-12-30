package arbiter

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

const (
	// DefaultContinueTurnExtension 为 continue 裁决默认顺延的软回合预算。
	DefaultContinueTurnExtension = 10
	// DefaultContinueDurationExtension 为 continue 裁决默认顺延的软时长预算。
	DefaultContinueDurationExtension = 10 * time.Minute
	// MaxNudgeLines 为 nudge 外部点拨的最大行数上限。
	MaxNudgeLines = 3
	// PathArbiterMCP 为受管只读白纸裁判静态 MCP 端点路径。
	PathArbiterMCP = "/mcp/arbiter"
	// PathWorkerMCP 为受管 Worker 静态 MCP 端点路径。
	PathWorkerMCP = "/mcp/worker"
)

// ArbiterRequest 描述下发给一次性白纸只读裁判的完整运行参数。
type ArbiterRequest struct {
	SwarmID      string
	ArbiterID    string
	ArbiterName  string
	Harness      string
	Model        string
	Effort       string
	WorkDir      string
	MCPEndpoint  string
	SystemPrompt string
	Prompt       string
	Pack         GroundTruthPack
}

// ArbiterExecutor 执行一次性白纸裁判并返回结构化裁决；生产默认使用 Runner + MCP verdict 回调。
type ArbiterExecutor func(ctx context.Context, req ArbiterRequest) (core.ArbiterVerdict, error)

// RecordStatus 描述单次 Arbiter 裁决记录的最终落盘状态。
type RecordStatus string

const (
	RecordStatusApplied   RecordStatus = "applied"
	RecordStatusDegraded  RecordStatus = "degraded"
	RecordStatusEscalated RecordStatus = "escalated"
)

// Record 为 core.ArbiterRecord 的包内兼容别名，统一使用 vnext/core 持久化模型。
type Record = core.ArbiterRecord

// Escalation 为 core.ArbiterEscalation 的包内兼容别名，统一使用 vnext/core 持久化模型。
type Escalation = core.ArbiterEscalation

// HandleResult 描述一次 Alert 或 RunnerEvent 经过 Guard 与裁决执行后的返回值。
type HandleResult struct {
	Action             GuardAction          `json:"action"`
	Status             RecordStatus         `json:"status,omitempty"`
	Record             *core.ArbiterRecord  `json:"record,omitempty"`
	Verdict            *core.ArbiterVerdict `json:"verdict,omitempty"`
	AutoEscalated      bool                 `json:"auto_escalated,omitempty"`
	OldWorktreeCleaned bool                 `json:"old_worktree_cleaned,omitempty"`
	CoalescedCount     int                  `json:"coalesced_count,omitempty"`
	Coalesced          bool                 `json:"coalesced,omitempty"`
	Suppressed         bool                 `json:"suppressed,omitempty"`
	Reason             string               `json:"reason,omitempty"`
}

// Config 定义 Fresh Arbiter 动态裁决引擎的装配参数。
type Config struct {
	Store                     core.Store
	Runner                    core.Runner
	Bus                       core.EventBus
	Worktree                  core.WorktreeManager
	Executor                  ArbiterExecutor
	Monitor                   *Monitor
	Guard                     *Guard
	MonitorConfig             MonitorConfig
	GuardConfig               GuardConfig
	MCPBaseURL                string
	ArbiterEndpointFunc       func(swarmID, arbiterName string) (endpointURL string, cleanup func())
	WorkerEndpointFunc        func(swarmID, agentName string, role core.AgentRole, ownerID string) (endpointURL string, cleanup func())
	OnEscalation              func(ctx context.Context, esc core.ArbiterEscalation)
	DefaultArbiterHarness     string
	ArbiterModel              string
	ArbiterEffort             string
	ContinueTurnExtension     int
	ContinueDurationExtension time.Duration
	Logger                    func(format string, args ...any)
	Now                       func() time.Time
}

// Engine 统筹三层旁路腐化监测、反套娃硬护栏、白纸裁判调用与四选一裁决确定性执行。
type Engine struct {
	store                     core.Store
	runner                    core.Runner
	bus                       core.EventBus
	worktree                  core.WorktreeManager
	executor                  ArbiterExecutor
	monitor                   *Monitor
	guard                     *Guard
	mcpBaseURL                string
	arbiterEndpointFunc       func(swarmID, arbiterName string) (endpointURL string, cleanup func())
	workerEndpointFunc        func(swarmID, agentName string, role core.AgentRole, ownerID string) (endpointURL string, cleanup func())
	onEscalation              func(ctx context.Context, esc core.ArbiterEscalation)
	defaultArbiterHarness     string
	arbiterModel              string
	arbiterEffort             string
	continueTurnExtension     int
	continueDurationExtension time.Duration
	logger                    func(format string, args ...any)
	now                       func() time.Time

	mu             sync.RWMutex
	sessions       map[string]core.SessionHandle
	pendingVerdict map[string]chan core.ArbiterVerdict
	records        map[string][]core.ArbiterRecord
	escalations    map[string][]core.ArbiterEscalation
}

// NewEngine 创建 Fresh Arbiter 动态裁决引擎；Store 不能为空，其余未提供组件使用安全默认值。
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: arbiter.Engine 必须提供非空 core.Store", core.ErrInvalidArgument)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	mon := cfg.Monitor
	if mon == nil {
		mcfg := cfg.MonitorConfig
		if mcfg.Now == nil {
			mcfg.Now = nowFn
		}
		var err error
		mon, err = NewMonitor(mcfg)
		if err != nil {
			return nil, err
		}
	}

	grd := cfg.Guard
	if grd == nil {
		gcfg := cfg.GuardConfig
		if gcfg.Now == nil {
			gcfg.Now = nowFn
		}
		var err error
		grd, err = NewGuard(gcfg)
		if err != nil {
			return nil, err
		}
	}

	bus := cfg.Bus
	if bus == nil {
		var err error
		bus, err = core.NewMemoryBus(0)
		if err != nil {
			return nil, err
		}
	}

	turnExt := cfg.ContinueTurnExtension
	if turnExt < 0 {
		return nil, fmt.Errorf("%w: ContinueTurnExtension 不能为负数 (%d)", core.ErrInvalidArgument, turnExt)
	}
	if turnExt == 0 {
		turnExt = DefaultContinueTurnExtension
	}
	durExt := cfg.ContinueDurationExtension
	if durExt < 0 {
		return nil, fmt.Errorf("%w: ContinueDurationExtension 不能为负数", core.ErrInvalidArgument)
	}
	if durExt == 0 {
		durExt = DefaultContinueDurationExtension
	}

	eng := &Engine{
		store:                     cfg.Store,
		runner:                    cfg.Runner,
		bus:                       bus,
		worktree:                  cfg.Worktree,
		executor:                  cfg.Executor,
		monitor:                   mon,
		guard:                     grd,
		mcpBaseURL:                strings.TrimRight(strings.TrimSpace(cfg.MCPBaseURL), "/"),
		arbiterEndpointFunc:       cfg.ArbiterEndpointFunc,
		workerEndpointFunc:        cfg.WorkerEndpointFunc,
		onEscalation:              cfg.OnEscalation,
		defaultArbiterHarness:     strings.TrimSpace(cfg.DefaultArbiterHarness),
		arbiterModel:              strings.TrimSpace(cfg.ArbiterModel),
		arbiterEffort:             strings.TrimSpace(cfg.ArbiterEffort),
		continueTurnExtension:     turnExt,
		continueDurationExtension: durExt,
		logger:                    cfg.Logger,
		now:                       nowFn,
		sessions:                  make(map[string]core.SessionHandle),
		pendingVerdict:            make(map[string]chan core.ArbiterVerdict),
		records:                   make(map[string][]core.ArbiterRecord),
		escalations:               make(map[string][]core.ArbiterEscalation),
	}

	// 启动时从持久化存储恢复历史裁决记录、升级项与 Guard 换血计数，保证进程重启后零失忆。
	if persistedRecs, err := cfg.Store.ListArbiterRecords(context.Background(), ""); err == nil && len(persistedRecs) > 0 {
		for _, rec := range persistedRecs {
			eng.records[rec.SwarmID] = append(eng.records[rec.SwarmID], rec)
		}
		if cfg.Guard == nil {
			grd.RestoreFromRecords(persistedRecs)
		}
	}
	if persistedEscs, err := cfg.Store.ListEscalations(context.Background(), "", true); err == nil && len(persistedEscs) > 0 {
		for _, esc := range persistedEscs {
			eng.escalations[esc.SwarmID] = append(eng.escalations[esc.SwarmID], cloneEscalation(esc))
		}
	}

	return eng, nil
}

// Monitor 返回引擎内置的三层旁路监测器。
func (e *Engine) Monitor() *Monitor { return e.monitor }

// Guard 返回引擎内置的反套娃与全局成本硬护栏。
func (e *Engine) Guard() *Guard { return e.guard }

// SetSwarmGoal 登记指定蜂群的原始顶层 Goal。
func (e *Engine) SetSwarmGoal(swarmID, goal string) {
	e.monitor.SetSwarmGoal(swarmID, goal)
}

// TrackAgent 登记受管 Worker 的元数据与会话句柄；Arbiter 角色按防递归铁律自动忽略。
func (e *Engine) TrackAgent(meta AgentMeta, handle *core.SessionHandle) {
	if meta.Role == core.AgentRoleArbiter {
		return
	}
	e.monitor.RegisterAgent(meta)
	if handle != nil {
		e.setSession(meta.SwarmID, meta.AgentName, *handle)
	}
}

// UntrackAgent 移除已终止 Agent 的监测轨迹与会话句柄。
func (e *Engine) UntrackAgent(swarmID, agentName string) {
	e.monitor.UnregisterAgent(swarmID, agentName)
	e.deleteSession(swarmID, agentName)
}

// MarkDonePosted 标记指定成员已通过 post(done=true) 正式结单，后续正常退出不误触发 SignalAbnormalExit。
func (e *Engine) MarkDonePosted(swarmID, agentName string) {
	if e != nil && e.monitor != nil {
		e.monitor.MarkDonePosted(swarmID, agentName)
	}
}

// RecordProgress 记录切片有效进展，同时同步重置监测器震荡计数与 Guard 冷却窗。
func (e *Engine) RecordProgress(swarmID, agentName string, report ProgressReport) {
	e.monitor.RecordProgress(swarmID, agentName, report)
	sliceID := strings.ToLower(strings.TrimSpace(agentName))
	if meta, ok := e.monitor.AgentSnapshot(swarmID, agentName); ok && meta.SliceID != "" {
		sliceID = meta.SliceID
	}
	e.guard.NotifyProgress(swarmID, sliceID)
}

// ObserveEvent 消费单条 core.RunnerEvent；若触发 L2/L3 旁路告警则自动进入 Guard 与 Fresh Arbiter 裁决流程。
func (e *Engine) ObserveEvent(ctx context.Context, swarmID, agentName string, ev core.RunnerEvent) (HandleResult, error) {
	alert, triggered := e.monitor.Observe(swarmID, agentName, ev)
	if !triggered {
		return HandleResult{Suppressed: true}, nil
	}
	return e.HandleAlert(ctx, *alert)
}

// RecordDiffStat 消费一次客观 WorktreeDiff；若检测到回滚震荡则自动进入 Guard 与 Fresh Arbiter 裁决流程。
func (e *Engine) RecordDiffStat(ctx context.Context, swarmID, agentName string, diff core.WorktreeDiff) (HandleResult, error) {
	alert, triggered := e.monitor.RecordDiffStat(swarmID, agentName, diff)
	if !triggered {
		if diff.Dirty && (diff.Insertions > 0 || diff.Deletions > 0) {
			sliceID := strings.ToLower(strings.TrimSpace(agentName))
			if meta, ok := e.monitor.AgentSnapshot(swarmID, agentName); ok && meta.SliceID != "" {
				sliceID = meta.SliceID
			}
			e.guard.NotifyProgress(swarmID, sliceID)
		}
		return HandleResult{Suppressed: true}, nil
	}
	return e.HandleAlert(ctx, *alert)
}

// EvaluateDue 主动评估所有活跃成员的时间类 L2/L3 信号并执行对应裁决。
func (e *Engine) EvaluateDue(ctx context.Context) ([]HandleResult, error) {
	alerts := e.monitor.EvaluateAll(e.now().UTC())
	if len(alerts) == 0 {
		return nil, nil
	}
	results := make([]HandleResult, 0, len(alerts))
	var errs []error
	for _, alert := range alerts {
		res, err := e.HandleAlert(ctx, alert)
		results = append(results, res)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return results, errors.Join(errs...)
}

// ReceiveVerdict 接收来自受管 /mcp/arbiter 端点 verdict 工具回调的结构化裁决并唤醒等待中的裁判调用。
func (e *Engine) ReceiveVerdict(_ context.Context, swarmID, arbiterName string, verdict core.ArbiterVerdict) error {
	if verdict.Decision == core.ArbiterDecisionReplaceWithGroundTruth && verdict.ReplaceBase == "" {
		verdict.ReplaceBase = core.ReplaceBaseSnapshot
	}
	if err := verdict.Validate(); err != nil {
		return err
	}
	if verdict.IssuedAt.IsZero() {
		verdict.IssuedAt = e.now().UTC()
	}

	key := pendingVerdictKey(swarmID, arbiterName)
	e.mu.RLock()
	ch, ok := e.pendingVerdict[key]
	e.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: 未找到等待中的裁判会话 %s/%s", core.ErrNotFound, swarmID, arbiterName)
	}
	select {
	case ch <- verdict:
		return nil
	default:
		return fmt.Errorf("%w: 裁判会话 %s/%s 已提交过裁决", core.ErrAlreadyExists, swarmID, arbiterName)
	}
}

// Records 返回指定蜂群的持久化 Arbiter 裁决历史（优先读取 core.Store，支持重启恢复）。
// 当 swarmID 为空时返回全部蜂群的裁决历史。
func (e *Engine) Records(swarmID string) []core.ArbiterRecord {
	id := strings.TrimSpace(swarmID)
	if e.store != nil {
		if recs, err := e.store.ListArbiterRecords(context.Background(), id); err == nil {
			if recs == nil {
				return []core.ArbiterRecord{}
			}
			return recs
		}
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	if id != "" {
		return cloneRecords(e.records[id])
	}
	all := make([]core.ArbiterRecord, 0)
	for _, list := range e.records {
		all = append(all, cloneRecords(list)...)
	}
	slices.SortFunc(all, func(a, b core.ArbiterRecord) int {
		if a.CreatedAt.Before(b.CreatedAt) {
			return -1
		}
		if a.CreatedAt.After(b.CreatedAt) {
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	return all
}

// ListEscalations 查询指定蜂群的持久化升级事项列表（swarmID 为空时聚合全部蜂群）。
func (e *Engine) ListEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	if e.store != nil {
		list, err := e.store.ListEscalations(ctx, strings.TrimSpace(swarmID), includeResolved)
		if err != nil {
			return nil, err
		}
		if list == nil {
			return []core.ArbiterEscalation{}, nil
		}
		return list, nil
	}
	return e.escalationsFromMemory(strings.TrimSpace(swarmID), includeResolved), nil
}

// Escalations 返回指定蜂群聚合后的持久化升级事项列表拷贝（含已解决与待处理项，支持重启恢复）。
func (e *Engine) Escalations(swarmID string) []core.ArbiterEscalation {
	list, err := e.ListEscalations(context.Background(), swarmID, true)
	if err == nil {
		return list
	}
	return e.escalationsFromMemory(strings.TrimSpace(swarmID), true)
}

func (e *Engine) escalationsFromMemory(swarmID string, includeResolved bool) []core.ArbiterEscalation {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var raw []core.ArbiterEscalation
	if swarmID != "" {
		raw = e.escalations[swarmID]
	} else {
		for _, list := range e.escalations {
			raw = append(raw, list...)
		}
	}
	out := make([]core.ArbiterEscalation, 0, len(raw))
	for _, esc := range raw {
		if !includeResolved && esc.Resolved {
			continue
		}
		out = append(out, cloneEscalation(esc))
	}
	return out
}

// HandleAlert 对单条旁路告警依次执行：反套娃/防误报/单飞/成本硬护栏 → Ground-Truth Pack 组装 →
// Fresh Arbiter 异构白纸裁决（超时或异常保守降级绝不递归）→ 四选一裁决确定性执行与历史广播。
func (e *Engine) HandleAlert(ctx context.Context, alert Alert) (HandleResult, error) {
	if alert.AgentRole == core.AgentRoleArbiter {
		return HandleResult{
			Action:     GuardRejectedArbiterRole,
			Suppressed: true,
			Reason:     "防递归铁律：Arbiter 角色绝不触发裁决流程",
		}, nil
	}
	if strings.TrimSpace(alert.SwarmID) == "" || strings.TrimSpace(alert.AgentName) == "" {
		return HandleResult{}, fmt.Errorf("%w: Alert 必须提供 SwarmID 与 AgentName", core.ErrInvalidArgument)
	}

	now := alert.ObservedAt.UTC()
	if now.IsZero() {
		now = e.now().UTC()
		alert.ObservedAt = now
	}
	sliceID := firstNonEmpty(alert.SliceID, strings.ToLower(strings.TrimSpace(alert.AgentName)))
	if meta, ok := e.monitor.AgentSnapshot(alert.SwarmID, alert.AgentName); ok {
		if meta.SliceID != "" {
			sliceID = meta.SliceID
		}
		if alert.StartedAt.IsZero() {
			alert.StartedAt = meta.StartedAt
		}
		if alert.AgentID == "" {
			alert.AgentID = meta.AgentID
		}
		if alert.Harness == "" {
			alert.Harness = meta.Harness
		}
		if !alert.AgentRole.Valid() {
			alert.AgentRole = meta.Role
		}
	}
	alert.SliceID = sliceID

	decision := e.guard.TryAcquire(GuardRequest{
		SwarmID:   alert.SwarmID,
		SliceID:   sliceID,
		AgentID:   alert.AgentID,
		AgentName: alert.AgentName,
		Role:      alert.AgentRole,
		Hard:      alert.Hard,
		AgeTurns:  alert.AgeTurns,
		StartedAt: alert.StartedAt,
		Signals:   alert.Signals,
		Now:       now,
	})

	switch decision.Action {
	case GuardCoalesced:
		// 等待正在执行的单飞裁决结束，共享其最终记录，保证零重复启动 Arbiter。
		if decision.WaitCh != nil {
			select {
			case <-decision.WaitCh:
				if decision.ReadSharedResult != nil {
					rawRes, sharedErr := decision.ReadSharedResult()
					if hr, ok := rawRes.(HandleResult); ok {
						hr.Action = GuardCoalesced
						hr.Coalesced = true
						return hr, sharedErr
					}
					return HandleResult{
						Action:    GuardCoalesced,
						Coalesced: true,
						Reason:    decision.Reason,
					}, sharedErr
				}
			case <-ctx.Done():
				return HandleResult{
					Action:    GuardCoalesced,
					Coalesced: true,
					Reason:    decision.Reason,
				}, ctx.Err()
			}
		}
		return HandleResult{
			Action:    GuardCoalesced,
			Coalesced: true,
			Reason:    decision.Reason,
		}, nil

	case GuardEscalateHuman:
		return e.handleAutoEscalation(ctx, alert, decision)

	case GuardAllow:
		return e.handleAllowedAlert(ctx, alert, decision)

	default:
		return HandleResult{
			Action:     decision.Action,
			Suppressed: true,
			Reason:     decision.Reason,
		}, nil
	}
}

func (e *Engine) handleAutoEscalation(ctx context.Context, alert Alert, decision GuardDecision) (HandleResult, error) {
	wallStart := time.Now()
	createdAt := e.now().UTC()
	verdict := *decision.EscalationVerdict

	pack, err := BuildGroundTruthPack(ctx, GroundTruthDeps{
		Store:             e.store,
		Worktree:          e.worktree,
		Monitor:           e.monitor,
		PriorReplacements: decision.PriorReplacements,
		MaxReplacements:   e.guard.MaxReplacementsPerSlice(),
		Now:               e.now,
	}, alert)
	if err != nil {
		pack = GroundTruthPack{
			SwarmID:     alert.SwarmID,
			SliceID:     decision.SliceID,
			TargetAgent: alert.AgentName,
		}
	}

	trigLayer, trigKind, trigReason := extractPrimaryTrigger(alert.Signals)
	rec := core.ArbiterRecord{
		ID:            newArbiterID("arbrec"),
		SwarmID:       alert.SwarmID,
		SliceID:       decision.SliceID,
		TargetAgent:   alert.AgentName,
		ArbiterName:   "arbiter-guard",
		TriggerLayer:  trigLayer,
		TriggerKind:   trigKind,
		TriggerReason: trigReason,
		Decision:      verdict.Decision,
		Reason:        verdict.Reason,
		CreatedAt:     createdAt,
	}

	execErr := e.executeEscalation(ctx, alert, pack, verdict, &rec)
	completedAt := e.now().UTC()
	rec.DurationMs = max(time.Since(wallStart).Milliseconds(), 0)
	if execErr != nil {
		rec.Error = execErr.Error()
	}

	e.appendRecord(ctx, rec)
	e.publishArbiterEvent(alert.SwarmID, rec, nil)

	recCopy := rec
	verdictCopy := verdict
	res := HandleResult{
		Action:         GuardEscalateHuman,
		Status:         RecordStatusEscalated,
		Record:         &recCopy,
		Verdict:        &verdictCopy,
		AutoEscalated:  true,
		CoalescedCount: decision.Lease.MergedCount(),
		Reason:         decision.Reason,
	}
	decision.Lease.SetResult(res, execErr)
	decision.Lease.Release(GuardOutcome{
		Applied:     execErr == nil,
		Replaced:    false,
		Reason:      verdict.Reason,
		CompletedAt: completedAt,
	})
	return res, execErr
}

func (e *Engine) handleAllowedAlert(ctx context.Context, alert Alert, decision GuardDecision) (HandleResult, error) {
	wallStart := time.Now()
	createdAt := e.now().UTC()
	arbiterID := newArbiterID("arb")
	arbiterName := "arbiter-" + arbiterID[len(arbiterID)-6:]

	pack, err := BuildGroundTruthPack(ctx, GroundTruthDeps{
		Store:             e.store,
		Worktree:          e.worktree,
		Monitor:           e.monitor,
		PriorReplacements: decision.PriorReplacements,
		MaxReplacements:   e.guard.MaxReplacementsPerSlice(),
		Now:               e.now,
	}, alert)
	if err != nil {
		return e.degradeArbiter(ctx, alert, decision, arbiterName, "", nil, createdAt, wallStart, fmt.Errorf("组装一手地面真相包失败: %w", err))
	}

	arbiterHarness := e.selectArbiterHarness(ctx, pack.TargetHarness)
	arbiterCard, _ := skills.Get("arbiter")
	mcpEndpoint := ""
	if e.mcpBaseURL != "" {
		mcpEndpoint = e.mcpBaseURL + PathArbiterMCP
	}

	arbReq := ArbiterRequest{
		SwarmID:      alert.SwarmID,
		ArbiterID:    arbiterID,
		ArbiterName:  arbiterName,
		Harness:      arbiterHarness,
		Model:        e.arbiterModel,
		Effort:       e.arbiterEffort,
		WorkDir:      pack.TargetWorkDir,
		MCPEndpoint:  mcpEndpoint,
		SystemPrompt: arbiterCard,
		Prompt:       pack.FormatPrompt(),
		Pack:         pack,
	}

	// 硬超时保护（默认 90s）：超时或异常严格保守降级，绝不拉起新 Arbiter 监管 Arbiter。
	arbCtx, cancel := context.WithTimeout(ctx, e.guard.ArbiterTimeout())
	verdict, arbErr := e.invokeArbiter(arbCtx, arbReq)
	cancel()

	if arbErr != nil {
		return e.degradeArbiter(ctx, alert, decision, arbiterName, arbiterHarness, &pack, createdAt, wallStart, arbErr)
	}
	if verdict.Decision == core.ArbiterDecisionReplaceWithGroundTruth && verdict.ReplaceBase == "" {
		verdict.ReplaceBase = core.ReplaceBaseSnapshot
	}
	if err := verdict.Validate(); err != nil {
		return e.degradeArbiter(ctx, alert, decision, arbiterName, arbiterHarness, &pack, createdAt, wallStart, fmt.Errorf("白纸裁判返回非法裁决: %w", err))
	}
	if verdict.IssuedAt.IsZero() {
		verdict.IssuedAt = e.now().UTC()
	}

	// 客观物理守卫：对 SignalAbnormalExit 且未结单（!donePosted）的已死进程，
	// 若 Arbiter 误判为 continue/nudge（死进程物理上无法继续），自动纠正为基于快照的 replace_with_ground_truth。
	if isDeadUnfinishedAlert(alert, pack) &&
		(verdict.Decision == core.ArbiterDecisionContinue || verdict.Decision == core.ArbiterDecisionNudge) {
		origDecision := verdict.Decision
		origReason := strings.TrimSpace(verdict.Reason)
		brief := firstNonEmpty(pack.SliceBrief, fmt.Sprintf("继续完成切片 %s 的剩余任务", decision.SliceID))
		if nudge := strings.TrimSpace(verdict.NudgeText); nudge != "" {
			brief = brief + "\n补充提示：" + nudge
		}
		verdict = core.ArbiterVerdict{
			Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
			Reason:           fmt.Sprintf("目标进程已异常退出且未结单，自动将 %s 纠正为 replace_with_ground_truth（原判：%s）", origDecision, origReason),
			ReplaceBase:      core.ReplaceBaseSnapshot,
			GroundTruthBrief: brief,
			IssuedAt:         e.now().UTC(),
		}
	}

	// 二次防线：若裁决要求换血但切片累计换血已达上限，自动转为向父级管理节点逐级升格。
	autoEscalated := false
	if verdict.Decision == core.ArbiterDecisionReplaceWithGroundTruth &&
		e.guard.Replacements(alert.SwarmID, decision.SliceID) >= e.guard.MaxReplacementsPerSlice() {
		verdict = e.guard.BuildAggregatedEscalation(alert.SwarmID, decision.SliceID, alert.AgentName, alert.Signals, e.now().UTC())
		autoEscalated = true
	}

	allSignals := slices.Clone(alert.Signals)
	if merged := decision.Lease.MergedSignals(); len(merged) > 0 {
		allSignals = append(allSignals, merged...)
	}
	trigLayer, trigKind, trigReason := extractPrimaryTrigger(allSignals)

	rec := core.ArbiterRecord{
		ID:             newArbiterID("arbrec"),
		SwarmID:        alert.SwarmID,
		SliceID:        decision.SliceID,
		TargetAgent:    alert.AgentName,
		ArbiterName:    arbiterName,
		ArbiterHarness: arbiterHarness,
		TriggerLayer:   trigLayer,
		TriggerKind:    trigKind,
		TriggerReason:  trigReason,
		Decision:       verdict.Decision,
		Reason:         verdict.Reason,
		ReplaceBase:    verdict.ReplaceBase,
		CreatedAt:      createdAt,
	}
	status := RecordStatusApplied
	if autoEscalated || verdict.Decision == core.ArbiterDecisionEscalateHuman {
		status = RecordStatusEscalated
	}

	replaced := false
	oldWorktreeCleaned := false
	var targetAgentForEvent *core.AgentInfo
	var execErr error
	switch verdict.Decision {
	case core.ArbiterDecisionContinue:
		e.executeContinue(alert.SwarmID, alert.AgentName)
	case core.ArbiterDecisionNudge:
		execErr = e.executeNudge(ctx, alert.SwarmID, alert.AgentName, arbiterID, arbiterName, verdict)
	case core.ArbiterDecisionReplaceWithGroundTruth:
		var newAgent core.AgentInfo
		newAgent, oldWorktreeCleaned, execErr = e.executeReplaceWithGroundTruth(ctx, pack, verdict, decision.PriorReplacements+1, &rec)
		if execErr == nil {
			replaced = true
			cp := newAgent
			targetAgentForEvent = &cp
		}
	case core.ArbiterDecisionEscalateHuman:
		execErr = e.executeEscalation(ctx, alert, pack, verdict, &rec)
	}

	completedAt := e.now().UTC()
	rec.DurationMs = max(time.Since(wallStart).Milliseconds(), 0)
	if execErr != nil {
		status = RecordStatusDegraded
		rec.Error = execErr.Error()
		e.logf("[arbiter] 执行裁决 %s 失败（swarm=%s agent=%s）: %v", verdict.Decision, alert.SwarmID, alert.AgentName, execErr)
	}

	e.appendRecord(ctx, rec)
	if targetAgentForEvent == nil {
		if ag, err := e.store.GetAgent(ctx, alert.SwarmID, alert.AgentName); err == nil {
			cp := ag
			targetAgentForEvent = &cp
		}
	}
	e.publishArbiterEvent(alert.SwarmID, rec, targetAgentForEvent)

	recCopy := rec
	verdictCopy := verdict
	res := HandleResult{
		Action:             GuardAllow,
		Status:             status,
		Record:             &recCopy,
		Verdict:            &verdictCopy,
		AutoEscalated:      autoEscalated,
		OldWorktreeCleaned: oldWorktreeCleaned,
		CoalescedCount:     decision.Lease.MergedCount(),
	}
	decision.Lease.SetResult(res, execErr)
	decision.Lease.Release(GuardOutcome{
		Applied:     execErr == nil,
		Replaced:    replaced,
		Reason:      verdict.Reason,
		CompletedAt: completedAt,
	})
	return res, execErr
}

// degradeArbiter 在白纸裁判超时或异常时执行保守降级：仅记日志、写入降级记录并发送温和非中断通知，
// 绝不终止原 Worker，绝不拉起新 Arbiter 监管 Arbiter。
func (e *Engine) degradeArbiter(
	ctx context.Context,
	alert Alert,
	decision GuardDecision,
	arbiterName, arbiterHarness string,
	_ *GroundTruthPack,
	createdAt time.Time,
	wallStart time.Time,
	cause error,
) (HandleResult, error) {
	completedAt := e.now().UTC()
	e.logf("[arbiter degraded] swarm=%s slice=%s agent=%s arbiter=%s(%s) err=%v（保守降级，未递归拉起新裁判）",
		alert.SwarmID, decision.SliceID, alert.AgentName, arbiterName, arbiterHarness, cause)

	allSignals := slices.Clone(alert.Signals)
	if merged := decision.Lease.MergedSignals(); len(merged) > 0 {
		allSignals = append(allSignals, merged...)
	}
	trigLayer, trigKind, trigReason := extractPrimaryTrigger(allSignals)
	rec := core.ArbiterRecord{
		ID:             newArbiterID("arbrec"),
		SwarmID:        alert.SwarmID,
		SliceID:        decision.SliceID,
		TargetAgent:    alert.AgentName,
		ArbiterName:    arbiterName,
		ArbiterHarness: arbiterHarness,
		TriggerLayer:   trigLayer,
		TriggerKind:    trigKind,
		TriggerReason:  trigReason,
		DurationMs:     max(time.Since(wallStart).Milliseconds(), 0),
		Error:          cause.Error(),
		CreatedAt:      createdAt,
	}

	// 写入一条温和的无 @mention 群板留痕通知，不中断主控也不刷屏人类主对话。
	ownerID := core.DefaultOwnerID
	if sw, err := e.store.GetSwarm(ctx, alert.SwarmID); err == nil && strings.TrimSpace(sw.OwnerID) != "" {
		ownerID = sw.OwnerID
	}
	noticeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	savedMsg, msgErr := e.store.AppendMessage(noticeCtx, core.Message{
		SwarmID:    alert.SwarmID,
		SenderName: "arbiter",
		ActorID:    arbiterName,
		OwnerID:    ownerID,
		Text: fmt.Sprintf("[arbiter degraded] 针对成员 %s（切片 %s）的白纸裁决超时或异常（%s），已保守保留原会话继续运行，未递归拉起新裁判。",
			alert.AgentName, decision.SliceID, trimStringBytes(cause.Error(), 200)),
		CreatedAt: completedAt,
	})
	cancel()
	if msgErr == nil {
		e.bus.Publish(core.NewMessageEvent(savedMsg))
	}

	e.appendRecord(context.Background(), rec)
	e.publishArbiterEvent(alert.SwarmID, rec, nil)

	recCopy := rec
	res := HandleResult{
		Action:         GuardAllow,
		Status:         RecordStatusDegraded,
		Record:         &recCopy,
		CoalescedCount: decision.Lease.MergedCount(),
		Reason:         "白纸裁判异常或超时，已保守降级",
	}
	decision.Lease.SetResult(res, nil)
	decision.Lease.Release(GuardOutcome{
		Applied:     false,
		Replaced:    false,
		Reason:      cause.Error(),
		CompletedAt: completedAt,
	})
	return res, nil
}

func (e *Engine) selectArbiterHarness(ctx context.Context, targetHarness string) string {
	target := strings.TrimSpace(targetHarness)
	if e.runner != nil {
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			targetFamily := resolveTargetHarnessFamily(caps, target)
			primary, fallback := partitionAndRankArbiterHarnesses(caps)
			for _, c := range primary {
				if targetFamily == "" || arbiterHarnessFamily(c) != targetFamily {
					return strings.TrimSpace(c.Name)
				}
			}
			if len(primary) > 0 {
				return strings.TrimSpace(primary[0].Name)
			}
			for _, c := range fallback {
				if targetFamily == "" || arbiterHarnessFamily(c) != targetFamily {
					return strings.TrimSpace(c.Name)
				}
			}
			if len(fallback) > 0 {
				return strings.TrimSpace(fallback[0].Name)
			}
		}
	}
	return firstNonEmpty(e.defaultArbiterHarness, target, "codex")
}

func resolveTargetHarnessFamily(caps []core.HarnessCapability, target string) string {
	if target == "" {
		return ""
	}
	for _, c := range caps {
		if strings.EqualFold(strings.TrimSpace(c.Name), target) {
			return arbiterHarnessFamily(c)
		}
	}
	return arbiterHarnessFamily(core.HarnessCapability{Name: target})
}

func partitionAndRankArbiterHarnesses(caps []core.HarnessCapability) (primary []core.HarnessCapability, fallback []core.HarnessCapability) {
	for _, c := range caps {
		if !c.Available || strings.TrimSpace(c.Name) == "" {
			continue
		}
		if isArbiterFallbackOnlyHarness(c) {
			fallback = append(fallback, c)
		} else {
			primary = append(primary, c)
		}
	}
	return dedupeAndRankArbiterByFamily(primary), dedupeAndRankArbiterByFamily(fallback)
}

func dedupeAndRankArbiterByFamily(caps []core.HarnessCapability) []core.HarnessCapability {
	if len(caps) == 0 {
		return nil
	}
	byFamily := make(map[string]core.HarnessCapability, len(caps))
	order := make([]string, 0, len(caps))
	for _, c := range caps {
		fam := arbiterHarnessFamily(c)
		if existing, ok := byFamily[fam]; ok {
			if strings.EqualFold(strings.TrimSpace(c.Name), fam) && !strings.EqualFold(strings.TrimSpace(existing.Name), fam) {
				byFamily[fam] = c
			}
			continue
		}
		byFamily[fam] = c
		order = append(order, fam)
	}
	out := make([]core.HarnessCapability, 0, len(order))
	for _, fam := range order {
		out = append(out, byFamily[fam])
	}
	slices.SortStableFunc(out, func(a, b core.HarnessCapability) int {
		pa := arbiterFamilyPriority(arbiterHarnessFamily(a))
		pb := arbiterFamilyPriority(arbiterHarnessFamily(b))
		if pa < pb {
			return -1
		}
		if pa > pb {
			return 1
		}
		return 0
	})
	return out
}

func isArbiterFallbackOnlyHarness(c core.HarnessCapability) bool {
	name := strings.ToLower(strings.TrimSpace(c.Name))
	if name == "acp" {
		return true
	}
	if name == "sdk" {
		bin := strings.TrimSpace(c.Binary)
		if bin == "" {
			return true
		}
		return strings.EqualFold(filepath.Base(bin), "nerv-sdk-worker")
	}
	return false
}

func arbiterHarnessFamily(c core.HarnessCapability) string {
	name := strings.ToLower(strings.TrimSpace(c.Name))
	binBase := ""
	if b := strings.TrimSpace(c.Binary); b != "" {
		binBase = strings.ToLower(filepath.Base(b))
	}
	switch binBase {
	case "agy", "antigravity":
		return "antigravity"
	case "claude":
		return "claude"
	case "codex":
		return "codex"
	case "opencode":
		return "opencode"
	case "pi":
		return "pi"
	case "dsh":
		return "dsh"
	}
	switch name {
	case "antigravity", "acp":
		if binBase != "" && binBase != "agy" && binBase != "antigravity" {
			return "bin:" + binBase
		}
		return "antigravity"
	case "claude", "codex", "opencode", "pi", "dsh":
		return name
	default:
		if binBase != "" {
			return "bin:" + binBase
		}
		return name
	}
}

func arbiterFamilyPriority(family string) int {
	switch family {
	case "claude":
		return 0
	case "codex":
		return 1
	case "antigravity":
		return 2
	case "opencode":
		return 3
	case "pi":
		return 4
	case "dsh":
		return 5
	default:
		return 10
	}
}

func (e *Engine) invokeArbiter(ctx context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
	if e.executor != nil {
		return e.executor(ctx, req)
	}
	return e.runArbiterViaRunner(ctx, req)
}

func (e *Engine) runArbiterViaRunner(ctx context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
	if e.runner == nil {
		return core.ArbiterVerdict{}, fmt.Errorf("%w: 未配置 ArbiterExecutor 或 core.Runner，无法启动白纸裁判", core.ErrUnsupported)
	}

	verdictCh := make(chan core.ArbiterVerdict, 1)
	key := pendingVerdictKey(req.SwarmID, req.ArbiterName)
	e.mu.Lock()
	e.pendingVerdict[key] = verdictCh
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		delete(e.pendingVerdict, key)
		e.mu.Unlock()
	}()

	mcpEndpoint := req.MCPEndpoint
	if e.arbiterEndpointFunc != nil {
		dynamicURL, cleanup := e.arbiterEndpointFunc(req.SwarmID, req.ArbiterName)
		if cleanup != nil {
			defer cleanup()
		}
		if trimmed := strings.TrimSpace(dynamicURL); trimmed != "" {
			mcpEndpoint = trimmed
		}
	}

	// 置空 InitialPrompt，先完成 Events 订阅再由下方 SendTurn 单次下发地面真相包，避免重复提交首回合。
	handle, err := e.runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:        req.SwarmID,
		AgentID:        req.ArbiterID,
		AgentName:      req.ArbiterName,
		Role:           core.AgentRoleArbiter,
		Harness:        req.Harness,
		Model:          req.Model,
		Effort:         req.Effort,
		WorkDir:        req.WorkDir,
		MCPEndpointURL: mcpEndpoint,
		SystemPrompt:   req.SystemPrompt,
		UseHolder:      false,
		ReadOnly:       true,
	})
	if err != nil {
		return core.ArbiterVerdict{}, fmt.Errorf("启动一次性只读裁判 %s(%s) 失败: %w", req.ArbiterName, req.Harness, err)
	}
	defer func() {
		killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = e.runner.Kill(killCtx, handle)
	}()

	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evCh, err := e.runner.Events(evCtx, handle)
	if err != nil {
		return core.ArbiterVerdict{}, fmt.Errorf("订阅裁判 %s 事件流失败: %w", req.ArbiterName, err)
	}

	turnID, err := e.runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: req.Prompt})
	if err != nil {
		return core.ArbiterVerdict{}, fmt.Errorf("向裁判 %s 下发地面真相包失败: %w", req.ArbiterName, err)
	}

	for {
		select {
		case v := <-verdictCh:
			return v, nil

		case <-ctx.Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = e.runner.CancelTurn(cancelCtx, handle, turnID)
			cancel()
			return core.ArbiterVerdict{}, fmt.Errorf("白纸裁判 %s 超时或已取消: %w", req.ArbiterName, ctx.Err())

		case ev, ok := <-evCh:
			if !ok {
				select {
				case v := <-verdictCh:
					return v, nil
				default:
					return core.ArbiterVerdict{}, fmt.Errorf("白纸裁判 %s 事件流结束且未通过 verdict 工具提交裁决", req.ArbiterName)
				}
			}
			if ev.TurnID != "" && turnID != "" && ev.TurnID != turnID {
				continue
			}
			switch ev.Kind {
			case core.RunnerEventTurnDone:
				select {
				case v := <-verdictCh:
					return v, nil
				default:
					return core.ArbiterVerdict{}, fmt.Errorf("白纸裁判 %s 回合已结束但未提交结构化 verdict", req.ArbiterName)
				}
			case core.RunnerEventTurnFailed:
				select {
				case v := <-verdictCh:
					return v, nil
				default:
					return core.ArbiterVerdict{}, fmt.Errorf("白纸裁判 %s 回合失败: %s", req.ArbiterName, ev.Error)
				}
			case core.RunnerEventExited:
				select {
				case v := <-verdictCh:
					return v, nil
				default:
					return core.ArbiterVerdict{}, fmt.Errorf("白纸裁判 %s 提前退出: %s", req.ArbiterName, firstNonEmpty(ev.Error, fmt.Sprintf("exit_code=%d", ev.ExitCode)))
				}
			}
		}
	}
}

func (e *Engine) executeContinue(swarmID, agentName string) {
	e.monitor.ExtendBudget(swarmID, agentName, e.continueTurnExtension, e.continueDurationExtension)
}

func (e *Engine) executeNudge(
	ctx context.Context,
	swarmID, targetAgent, arbiterID, arbiterName string,
	verdict core.ArbiterVerdict,
) error {
	nudgeText := ClampLines(verdict.NudgeText, MaxNudgeLines)
	if nudgeText == "" {
		return fmt.Errorf("%w: nudge_text 裁剪后为空", core.ErrInvalidArgument)
	}

	if handle, ok := e.getSession(swarmID, targetAgent); ok && e.runner != nil {
		if _, err := e.runner.SendTurn(ctx, handle, core.TurnRequest{
			Prompt:     nudgeText,
			SystemNote: "Fresh Arbiter 外部点拨",
		}); err != nil {
			return fmt.Errorf("向 %s 投递 nudge 回合失败: %w", targetAgent, err)
		}
	}

	ownerID := core.DefaultOwnerID
	if sw, err := e.store.GetSwarm(ctx, swarmID); err == nil && strings.TrimSpace(sw.OwnerID) != "" {
		ownerID = sw.OwnerID
	}
	now := e.now().UTC()
	savedMsg, err := e.store.AppendMessage(ctx, core.Message{
		SwarmID:    swarmID,
		SenderName: arbiterName,
		ActorID:    arbiterID,
		OwnerID:    ownerID,
		Mentions:   []string{strings.ToLower(targetAgent)},
		Text:       fmt.Sprintf("@%s [arbiter nudge]\n%s", targetAgent, nudgeText),
		CreatedAt:  now,
	})
	if err != nil {
		return fmt.Errorf("写入 nudge 群板消息失败: %w", err)
	}
	e.bus.Publish(core.NewMessageEvent(savedMsg))
	return nil
}

// executeReplaceWithGroundTruth 严格按脏 Worktree 保护现场四步协议完成换血：
// 1. Kill 旧进程；2. 若为 worktree 模式执行 SnapshotDirty 并将完整 diff 存入对象柜；
// 3. 按 replace_base（snapshot 或 base_commit）BranchFrom 开全新独立 worktree 分支；
// 4. 仅凭一手原始目标 + GroundTruthBrief + 新分支 + 快照 diff 指针派生干净新 Worker，并安全回收已 clean 旧 worktree。
func (e *Engine) executeReplaceWithGroundTruth(
	ctx context.Context,
	pack GroundTruthPack,
	verdict core.ArbiterVerdict,
	replacementSeq int,
	rec *core.ArbiterRecord,
) (core.AgentInfo, bool, error) {
	swarm, err := e.store.GetSwarm(ctx, pack.SwarmID)
	if err != nil {
		return core.AgentInfo{}, false, fmt.Errorf("读取蜂群 %s 失败: %w", pack.SwarmID, err)
	}
	oldAgent, err := e.store.GetAgent(ctx, pack.SwarmID, pack.TargetAgent)
	if err != nil {
		return core.AgentInfo{}, false, fmt.Errorf("读取待换血成员 %s 失败: %w", pack.TargetAgent, err)
	}

	oldMeta, _ := e.monitor.AgentSnapshot(pack.SwarmID, oldAgent.Name)
	sliceID := firstNonEmpty(pack.SliceID, oldMeta.SliceID, strings.ToLower(oldAgent.Name))
	originalBrief := firstNonEmpty(oldMeta.OriginalBrief, pack.SliceBrief, oldAgent.Brief)
	activeBrief := firstNonEmpty(verdict.GroundTruthBrief, originalBrief)
	sliceBaseCommit := strings.TrimSpace(oldMeta.BaseCommit)

	replaceBase := verdict.ReplaceBase
	if replaceBase == "" {
		replaceBase = core.ReplaceBaseSnapshot
	}

	// Step 1: 终止旧进程并停止监测旧会话，防止退出事件反向触发。
	e.monitor.UnregisterAgent(pack.SwarmID, oldAgent.Name)
	oldHandle, hasHandle := e.popSession(pack.SwarmID, oldAgent.Name)
	if !hasHandle {
		oldHandle = core.SessionHandle{
			AgentID:   oldAgent.ID,
			Harness:   oldAgent.Harness,
			SessionID: oldAgent.SessionID,
		}
	}
	if e.runner != nil {
		if err := e.runner.Kill(ctx, oldHandle); err != nil && !errors.Is(err, core.ErrNotFound) {
			return core.AgentInfo{}, false, fmt.Errorf("换血第一步终止旧成员 %s 进程失败: %w", oldAgent.Name, err)
		}
	}

	now := e.now().UTC()
	oldAgent.State = core.AgentStateKilled
	oldAgent.HolderUDS = ""
	oldAgent.UpdatedAt = now
	if err := e.store.SaveAgent(ctx, oldAgent); err != nil {
		return core.AgentInfo{}, false, fmt.Errorf("标记旧成员 %s 为 killed 失败: %w", oldAgent.Name, err)
	}
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     pack.SwarmID,
		Sender:      rec.ArbiterName,
		Agent:       &oldAgent,
		PublishedAt: now,
	})

	// Step 2: 若旧 Worker 处于 worktree 模式，强制执行 SnapshotDirty 保护现场并将完整 diff 存入对象柜。
	var snapshotCommit string
	var snapshotArtifactURI string
	inWorktreeMode := oldAgent.Workspace == core.WorkspaceModeWorktree &&
		strings.TrimSpace(oldAgent.WorkDir) != "" &&
		e.worktree != nil

	if inWorktreeMode {
		snap, snapErr := e.worktree.SnapshotDirty(ctx, oldAgent.WorkDir, oldAgent.Name)
		if snapErr != nil {
			return core.AgentInfo{}, false, fmt.Errorf("换血第二步保护脏工作树现场失败: %w", snapErr)
		}
		snapshotCommit = snap.CommitSHA
		rec.SnapshotCommit = snapshotCommit

		if snap.Dirty || snap.Diff != "" {
			sum := sha256.Sum256([]byte(snap.Diff))
			shaHex := hex.EncodeToString(sum[:])
			art, putErr := e.store.PutArtifact(ctx, core.Artifact{
				SHA256:      shaHex,
				URI:         core.ArtifactURI(shaHex),
				SwarmID:     pack.SwarmID,
				OwnerID:     firstNonEmpty(oldAgent.OwnerID, swarm.OwnerID, core.DefaultOwnerID),
				ContentType: "text/x-diff; charset=utf-8",
				Filename:    fmt.Sprintf("arbiter-snapshot-%s.diff", oldAgent.Name),
				Size:        int64(len(snap.Diff)),
				Data:        []byte(snap.Diff),
				CreatedAt:   now,
			})
			if putErr != nil {
				return core.AgentInfo{}, false, fmt.Errorf("换血第二步写入快照 diff 对象柜失败: %w", putErr)
			}
			snapshotArtifactURI = firstNonEmpty(art.URI, core.ArtifactURI(shaHex))
			rec.SnapshotArtifact = snapshotArtifactURI
		}
	}

	// Step 3: 按裁决 replace_base（snapshot 或 base_commit）开全新独立 worktree 分支。
	newName, err := e.allocateReplacementName(ctx, pack.SwarmID, sliceID, replacementSeq)
	if err != nil {
		return core.AgentInfo{}, false, err
	}

	newWorkspace := oldAgent.Workspace
	newWorkDir := oldAgent.WorkDir
	newBranch := ""
	newBaseCommit := sliceBaseCommit
	repoDir := swarm.WorkDir

	if inWorktreeMode {
		baseRef := snapshotCommit
		if replaceBase == core.ReplaceBaseBaseCommit {
			baseRef = firstNonEmpty(sliceBaseCommit, "HEAD")
		} else if baseRef == "" {
			baseRef = firstNonEmpty(sliceBaseCommit, "HEAD")
		}

		newWT, wtErr := e.worktree.BranchFrom(ctx, repoDir, baseRef, pack.SwarmID, newName)
		if wtErr != nil {
			return core.AgentInfo{}, false, fmt.Errorf("换血第三步基于 %s(%s) 创建独立 worktree 失败: %w", replaceBase, baseRef, wtErr)
		}
		newWorkspace = core.WorkspaceModeWorktree
		newWorkDir = newWT.Dir
		newBranch = newWT.Branch
		newBaseCommit = newWT.BaseCommit
		if sliceBaseCommit == "" && replaceBase == core.ReplaceBaseBaseCommit {
			sliceBaseCommit = newWT.BaseCommit
		}
	}

	// Step 4: 仅凭一手地面真相派生全新干净 Worker，严禁复制旧对话自由总结。
	newAgentID := newArbiterID("agent")
	newPrompt := FormatReplacementPrompt(ReplacementPromptParams{
		SwarmID:             pack.SwarmID,
		SliceID:             sliceID,
		NewAgentName:        newName,
		OldAgentName:        oldAgent.Name,
		Role:                oldAgent.Role,
		Depth:               oldAgent.Depth,
		Workspace:           newWorkspace,
		WorkDir:             newWorkDir,
		Branch:              newBranch,
		BaseCommit:          newBaseCommit,
		ReplaceBase:         replaceBase,
		Goal:                pack.Goal,
		OriginalBrief:       originalBrief,
		GroundTruthBrief:    verdict.GroundTruthBrief,
		SnapshotArtifactURI: snapshotArtifactURI,
	})

	workerCard, _ := skills.Get("worker")
	ownerID := firstNonEmpty(oldAgent.OwnerID, swarm.OwnerID, core.DefaultOwnerID)
	workerMCPURL := ""
	var cleanupWorkerEndpoint func()
	if e.workerEndpointFunc != nil {
		url, cleanup := e.workerEndpointFunc(pack.SwarmID, newName, oldAgent.Role, ownerID)
		cleanupWorkerEndpoint = cleanup
		if trimmed := strings.TrimSpace(url); trimmed != "" {
			workerMCPURL = trimmed
		}
	}
	if workerMCPURL == "" && e.mcpBaseURL != "" {
		workerMCPURL = e.mcpBaseURL + PathWorkerMCP
	}

	// 先绑定新成员至同一逻辑切片 SliceID 再派生进程，并同步刷新现行指令为 ground_truth_brief。
	e.monitor.RegisterAgent(AgentMeta{
		SwarmID:        pack.SwarmID,
		SliceID:        sliceID,
		AgentID:        newAgentID,
		AgentName:      newName,
		Role:           oldAgent.Role,
		Harness:        oldAgent.Harness,
		WorkDir:        newWorkDir,
		WorktreeBranch: newBranch,
		BaseCommit:     firstNonEmpty(sliceBaseCommit, newBaseCommit),
		OriginalBrief:  activeBrief,
		StartedAt:      now,
	})
	if snapshotArtifactURI != "" {
		e.monitor.RecordProgress(pack.SwarmID, newName, ProgressReport{
			Kind:        "snapshot_handoff",
			ArtifactURI: snapshotArtifactURI,
			ObservedAt:  now,
		})
	}

	var newHandle core.SessionHandle
	if e.runner != nil {
		var spawnErr error
		newHandle, spawnErr = e.runner.Spawn(ctx, core.SpawnRequest{
			SwarmID:        pack.SwarmID,
			AgentID:        newAgentID,
			AgentName:      newName,
			Role:           oldAgent.Role,
			Harness:        oldAgent.Harness,
			Model:          oldAgent.Model,
			Effort:         oldAgent.Effort,
			WorkDir:        newWorkDir,
			MCPEndpointURL: workerMCPURL,
			SystemPrompt:   workerCard,
			InitialPrompt:  newPrompt,
			UseHolder:      true,
			ReadOnly:       oldAgent.Role == core.AgentRoleVerifier,
		})
		if spawnErr != nil {
			if cleanupWorkerEndpoint != nil {
				cleanupWorkerEndpoint()
			}
			e.monitor.UnregisterAgent(pack.SwarmID, newName)
			if newWorkspace == core.WorkspaceModeWorktree && e.worktree != nil && newWorkDir != "" && newBranch != "" {
				_ = e.worktree.Cleanup(ctx, repoDir, newWorkDir, newBranch, true)
			}
			return core.AgentInfo{}, false, fmt.Errorf("换血第四步派生干净成员 %s 失败: %w", newName, spawnErr)
		}
		e.setSession(pack.SwarmID, newName, newHandle)
	}

	newAgent := core.AgentInfo{
		ID:             newAgentID,
		SwarmID:        pack.SwarmID,
		Name:           newName,
		Role:           oldAgent.Role,
		State:          core.AgentStateWorking,
		ParentName:     oldAgent.ParentName,
		Depth:          oldAgent.Depth,
		OwnerID:        ownerID,
		NodeID:         firstNonEmpty(newHandle.NodeID, oldAgent.NodeID),
		Harness:        oldAgent.Harness,
		Model:          oldAgent.Model,
		Effort:         oldAgent.Effort,
		Workspace:      newWorkspace,
		WorkDir:        newWorkDir,
		WorktreeBranch: newBranch,
		SessionID:      newHandle.SessionID,
		HolderUDS:      newHandle.HolderUDS,
		ForkFrom:       oldAgent.Name,
		ForkMode:       core.ForkModeGroundTruthHandoff,
		Brief:          activeBrief,
		Footprint:      &core.ContextFootprint{Badge: core.HealthBadgeFresh},
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := e.store.SaveAgent(ctx, newAgent); err != nil {
		if cleanupWorkerEndpoint != nil {
			cleanupWorkerEndpoint()
		}
		e.monitor.UnregisterAgent(pack.SwarmID, newName)
		if e.runner != nil && (newHandle.AgentID != "" || newHandle.SessionID != "") {
			e.deleteSession(pack.SwarmID, newName)
			_ = e.runner.Kill(context.Background(), newHandle)
		}
		return core.AgentInfo{}, false, fmt.Errorf("保存换血新成员 %s 失败: %w", newName, err)
	}
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     pack.SwarmID,
		Sender:      rec.ArbiterName,
		Agent:       &newAgent,
		PublishedAt: now,
	})

	// 在群板发布清晰干净的交接 Brief（仅唤醒新成员）。
	var refs []string
	if snapshotArtifactURI != "" {
		refs = []string{snapshotArtifactURI}
	}
	handoffMsg, msgErr := e.store.AppendMessage(ctx, core.Message{
		SwarmID:    pack.SwarmID,
		SenderName: firstNonEmpty(rec.ArbiterName, "arbiter"),
		ActorID:    firstNonEmpty(rec.ArbiterName, "arbiter"),
		OwnerID:    newAgent.OwnerID,
		Mentions:   []string{strings.ToLower(newName)},
		Text:       fmt.Sprintf("@%s [arbiter replace_with_ground_truth base=%s]\n%s", newName, replaceBase, verdict.GroundTruthBrief),
		Refs:       refs,
		Links:      refs,
		CreatedAt:  now,
	})
	if msgErr == nil {
		e.bus.Publish(core.NewMessageEvent(handoffMsg))
	}

	rec.ReplacementAgent = newName
	rec.ReplacementBranch = newBranch

	// 旧 worktree 若已 clean（快照提交后必为 clean）则安全回收目录；保留未合并快照分支供回溯。
	oldWorktreeCleaned := false
	if inWorktreeMode && oldAgent.WorkDir != newWorkDir {
		if cleanErr := e.worktree.Cleanup(ctx, repoDir, oldAgent.WorkDir, oldAgent.WorktreeBranch, false); cleanErr == nil {
			oldWorktreeCleaned = true
		} else if !errors.Is(cleanErr, core.ErrDirtyWorktree) {
			e.logf("[arbiter] 安全清理旧 worktree %s 失败（已保留现场）: %v", oldAgent.WorkDir, cleanErr)
		}
	}
	return newAgent, oldWorktreeCleaned, nil
}

// resolveEscalationTarget 按层级管理树确定升格目标：
// 1. 若目标有明确父级管理节点（ParentName != ""），逐级升格给 ParentName（如 Helper -> Worker）；
// 2. 否则若目标自身不是最顶层 coordinator，升格给 "coordinator"；
// 3. 仅最顶层 coordinator 自身无上级可升格时，才落为 "human"。
func resolveEscalationTarget(target core.AgentInfo) string {
	parent := strings.TrimSpace(target.ParentName)
	if parent != "" && !strings.EqualFold(parent, strings.TrimSpace(target.Name)) {
		return parent
	}
	if target.Role != core.AgentRoleCoordinator && !strings.EqualFold(strings.TrimSpace(target.Name), "coordinator") {
		return "coordinator"
	}
	return "human"
}

// executeEscalation 按层级管理树逐级升格：持久化 core.ArbiterEscalation，
// 当 EscalatedTo != "human" 时通过公告板/事件总线自动 @<EscalatedTo> 唤醒父级管理节点动态决策，
// 仅无上级可升格时落为 human 可见升级项。
func (e *Engine) executeEscalation(ctx context.Context, alert Alert, pack GroundTruthPack, verdict core.ArbiterVerdict, rec *core.ArbiterRecord) error {
	now := e.now().UTC()
	ownerID := core.DefaultOwnerID
	if sw, err := e.store.GetSwarm(ctx, pack.SwarmID); err == nil && strings.TrimSpace(sw.OwnerID) != "" {
		ownerID = sw.OwnerID
	}

	targetAgent, err := e.store.GetAgent(ctx, pack.SwarmID, pack.TargetAgent)
	if err != nil {
		targetAgent = core.AgentInfo{
			SwarmID: pack.SwarmID,
			Name:    pack.TargetAgent,
			Role:    alert.AgentRole,
		}
	}
	escalatedTo := resolveEscalationTarget(targetAgent)
	rec.EscalatedTo = escalatedTo

	question := firstNonEmpty(verdict.HumanQuestion, verdict.Reason, "切片受阻，请上级管理节点动态决策")
	esc := core.ArbiterEscalation{
		ID:           newArbiterID("esc"),
		SwarmID:      pack.SwarmID,
		SliceID:      pack.SliceID,
		TargetAgent:  pack.TargetAgent,
		EscalatedTo:  escalatedTo,
		Question:     question,
		Reason:       verdict.Reason,
		ArtifactRefs: slices.Clone(pack.ArtifactRefs),
		Resolved:     false,
		CreatedAt:    now,
	}
	if err := e.store.SaveEscalation(ctx, esc); err != nil {
		return fmt.Errorf("持久化升级事项失败: %w", err)
	}

	e.mu.Lock()
	e.escalations[pack.SwarmID] = append(e.escalations[pack.SwarmID], cloneEscalation(esc))
	e.mu.Unlock()

	var b strings.Builder
	var mentions []string
	if !strings.EqualFold(escalatedTo, "human") {
		fmt.Fprintf(&b, "@%s [arbiter escalate] slice=%s agent=%s\n", escalatedTo, pack.SliceID, pack.TargetAgent)
		mentions = []string{strings.ToLower(escalatedTo)}
	} else {
		fmt.Fprintf(&b, "[arbiter escalate -> human] slice=%s agent=%s\n", pack.SliceID, pack.TargetAgent)
	}
	fmt.Fprintf(&b, "原因：%s\n", verdict.Reason)
	fmt.Fprintf(&b, "待决策问题：%s", question)
	if len(pack.ArtifactRefs) > 0 {
		fmt.Fprintf(&b, "\n参考制品：%s", strings.Join(pack.ArtifactRefs, ", "))
	}

	savedMsg, err := e.store.AppendMessage(ctx, core.Message{
		SwarmID:    pack.SwarmID,
		SenderName: firstNonEmpty(rec.ArbiterName, "arbiter"),
		ActorID:    firstNonEmpty(rec.ArbiterName, "arbiter"),
		OwnerID:    ownerID,
		Mentions:   mentions,
		Text:       b.String(),
		Refs:       slices.Clone(pack.ArtifactRefs),
		Links:      slices.Clone(pack.ArtifactRefs),
		CreatedAt:  now,
	})
	if err != nil {
		return fmt.Errorf("发送升格汇总帖至 %s 失败: %w", escalatedTo, err)
	}
	e.bus.Publish(core.NewMessageEvent(savedMsg))

	if e.onEscalation != nil {
		e.onEscalation(ctx, cloneEscalation(esc))
	}
	return nil
}

func (e *Engine) allocateReplacementName(ctx context.Context, swarmID, sliceID string, seq int) (string, error) {
	existing, err := e.store.ListAgents(ctx, swarmID)
	if err != nil {
		return "", fmt.Errorf("查询现有成员列表失败: %w", err)
	}
	used := make(map[string]bool, len(existing))
	for _, a := range existing {
		used[strings.ToLower(a.Name)] = true
	}

	base := sanitizeAgentBase(sliceID)
	for attempt := seq; attempt < seq+100; attempt++ {
		suffix := fmt.Sprintf("-r%d", attempt)
		prefix := base
		if maxBase := 24 - len(suffix); len(prefix) > maxBase {
			prefix = strings.TrimRight(prefix[:maxBase], "-_")
		}
		if prefix == "" {
			prefix = "w"
		}
		candidate := prefix + suffix
		if !used[candidate] {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("%w: 无法为切片 %s 分配不冲突的换血成员名", core.ErrAlreadyExists, sliceID)
}

func sanitizeAgentBase(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" || out == "coordinator" || strings.HasPrefix(out, "coordinator-") || out == "all" || out == "system" {
		return "worker"
	}
	return out
}

func (e *Engine) publishArbiterEvent(swarmID string, rec core.ArbiterRecord, agent *core.AgentInfo) {
	if e.bus == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	arbiterName := firstNonEmpty(rec.ArbiterName, "arbiter")
	reason := rec.Reason
	if reason == "" {
		reason = rec.Error
	}
	payload := &core.ArbiterEventPayload{
		RecordID:         rec.ID,
		TargetAgent:      rec.TargetAgent,
		ArbiterName:      arbiterName,
		Decision:         rec.Decision,
		Reason:           reason,
		ReplaceBase:      rec.ReplaceBase,
		SnapshotArtifact: rec.SnapshotArtifact,
		ReplacementAgent: rec.ReplacementAgent,
	}
	publishedAt := e.now().UTC()
	if publishedAt.IsZero() {
		publishedAt = rec.CreatedAt
	}
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventArbiter,
		SwarmID:     swarmID,
		Sender:      arbiterName,
		Agent:       agent,
		Arbiter:     payload,
		PublishedAt: publishedAt,
	})
}

func (e *Engine) appendRecord(ctx context.Context, rec core.ArbiterRecord) {
	if e.store != nil {
		saveCtx := ctx
		if saveCtx == nil || saveCtx.Err() != nil {
			var cancel context.CancelFunc
			saveCtx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
		}
		if err := e.store.SaveArbiterRecord(saveCtx, rec); err != nil {
			e.logf("[arbiter] 持久化裁决记录 %s 失败: %v", rec.ID, err)
		}
	}
	e.mu.Lock()
	e.records[rec.SwarmID] = append(e.records[rec.SwarmID], rec)
	e.mu.Unlock()
}

func extractPrimaryTrigger(signals []Signal) (layer, kind, reason string) {
	if len(signals) == 0 {
		return "", "", ""
	}
	picked := signals[0]
	for _, s := range signals {
		if s.Layer == SignalLayerL2 || s.Layer == SignalLayerL3 {
			picked = s
			break
		}
	}
	var details []string
	for _, s := range signals {
		if d := strings.TrimSpace(s.Detail); d != "" {
			details = appendUniqueString(details, d)
		}
	}
	return string(picked.Layer), string(picked.Kind), strings.Join(details, "; ")
}

func isDeadUnfinishedAlert(alert Alert, pack GroundTruthPack) bool {
	if pack.DonePosted || alert.DonePosted {
		return false
	}
	for _, s := range alert.Signals {
		if s.Kind == SignalAbnormalExit {
			return true
		}
	}
	return false
}

func (e *Engine) setSession(swarmID, agentName string, handle core.SessionHandle) {
	e.mu.Lock()
	e.sessions[sessionMapKey(swarmID, agentName)] = handle
	e.mu.Unlock()
}

func (e *Engine) getSession(swarmID, agentName string) (core.SessionHandle, bool) {
	e.mu.RLock()
	h, ok := e.sessions[sessionMapKey(swarmID, agentName)]
	e.mu.RUnlock()
	return h, ok
}

func (e *Engine) popSession(swarmID, agentName string) (core.SessionHandle, bool) {
	e.mu.Lock()
	k := sessionMapKey(swarmID, agentName)
	h, ok := e.sessions[k]
	delete(e.sessions, k)
	e.mu.Unlock()
	return h, ok
}

func (e *Engine) deleteSession(swarmID, agentName string) {
	e.mu.Lock()
	delete(e.sessions, sessionMapKey(swarmID, agentName))
	e.mu.Unlock()
}

func (e *Engine) logf(format string, args ...any) {
	if e.logger != nil {
		e.logger(format, args...)
	}
}

func sessionMapKey(swarmID, agentName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.ToLower(strings.TrimSpace(agentName))
}

func pendingVerdictKey(swarmID, arbiterName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.ToLower(strings.TrimSpace(arbiterName))
}

func newArbiterID(prefix string) string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return prefix + "-" + hex.EncodeToString(buf[:])
}

func cloneRecords(list []core.ArbiterRecord) []core.ArbiterRecord {
	if len(list) == 0 {
		return []core.ArbiterRecord{}
	}
	return slices.Clone(list)
}

func cloneEscalation(esc core.ArbiterEscalation) core.ArbiterEscalation {
	cp := esc
	if len(esc.ArtifactRefs) > 0 {
		cp.ArtifactRefs = slices.Clone(esc.ArtifactRefs)
	}
	if esc.ResolvedAt != nil {
		t := *esc.ResolvedAt
		cp.ResolvedAt = &t
	}
	return cp
}
