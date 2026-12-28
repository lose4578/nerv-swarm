package delivery

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// DefaultBridgedParkWait 经 Pre-Wave-0 探针 11（claude 60s / agy 180s）标定的 Bridged 有界长轮询默认上限。
	DefaultBridgedParkWait = 45 * time.Second
	// DefaultMaxBridgedParkWait 经探针 11 标定的 Bridged 有界长轮询硬顶（严格低于 claude 60s 超时）。
	DefaultMaxBridgedParkWait = 50 * time.Second
	// DefaultMaxAutoRedeliveries 回合 truncated/aborted 后的默认有界重投次数上限（Doc 02 §4.3）。
	DefaultMaxAutoRedeliveries = 1
	// DefaultPendingRequestTTL 驱动未显式设置原生请求过期时间时的统一默认有效期。
	DefaultPendingRequestTTL = 5 * time.Minute
)

// PendingRequestClosure 描述节点侧原子清理的一条挂起原生请求，供上层向 Hub 上报终态（CANCELLED/EXPIRED/STALE）。
type PendingRequestClosure struct {
	AgentID    string
	CardID     string
	RequestKey *nervv1.RequestKey
	FinalState nervv1.CardState
	Reason     string
	ClosedAt   time.Time
}

// DeterministicNativeCardID 基于 10 元组 RequestKey 生成确定性卡片 ID（与 internal/runtime.deterministicNativeCardID 同源）。
func DeterministicNativeCardID(rk *nervv1.RequestKey) string {
	if rk == nil {
		return ""
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s\x1f%s\x1f%s\x1f%d\x1f%d\x1f%s\x1f%d\x1f%d\x1f%x\x1f%x",
		rk.GetOwnerId(),
		rk.GetNodeId(),
		rk.GetInstanceId(),
		rk.GetRunEpoch(),
		rk.GetConnEpoch(),
		rk.GetNativeRequestId(),
		rk.GetRequestGeneration(),
		rk.GetCardRev(),
		rk.GetRequestDigest(),
		rk.GetOptionsDigest(),
	)
	return "card_" + hex.EncodeToString(h.Sum(nil)[:8])
}

// Config 配置 M4 双谓词投递状态机 Runner。
type Config struct {
	NodeID                 string
	AuthorityID            string
	Store                  *localstore.LocalStateDB
	Drivers                spi.DriverRegistry
	Interlock              *interlock.Limiter
	DraftWaitHardCap       time.Duration
	DraftClientLease       time.Duration
	DefaultBridgedParkWait time.Duration
	MaxBridgedParkWait     time.Duration
	MaxAutoRedeliveries    int
	// AutoStreamFacts 为 true 时（生产 nervd 启用），StartAgent 与启动对账自动订阅 driver.StreamEvents
	// 持续泵入 HandleDriverFact，KillAgent 与 Runner.Close 干净回收零泄漏。
	AutoStreamFacts        bool
	Now                    func() time.Time
	OnPendingNativeRequest func(ctx context.Context, agentID string, req spi.PendingNativeRequest)
	// OnPendingRequestClosed 在回合关闭、取消、进程退出、终止、急停或启动对账清理本地挂起权限/提问请求时回调，
	// 供上层（Wave 2 internal/app / Supervisor）向 Hub 上报 CARD_STATE_CANCELLED / EXPIRED / STALE。
	OnPendingRequestClosed func(ctx context.Context, closures []PendingRequestClosure)
	// CardIDFunc 可选覆盖确定性原生卡片 ID 生成算法；留空默认使用 DeterministicNativeCardID。
	CardIDFunc     func(rk *nervv1.RequestKey) string
	OnStateChanged func(agentID string, state nervv1.RuntimeState)
	// OnTurnAutoReply 在回合正常结束且未主动调用 board_post/dm_send、或异常终结未回板时回调，
	// 由运行时桥接提交至原作用域对话板，彻底消除模型跑完不回板与报错静默吞噬。
	OnTurnAutoReply func(ctx context.Context, reply TurnAutoReply)
	// OnSurfaceDetailChunk 在收到驱动发射的 L2 实时详细流事实（FactSurfaceChunk / FactGap）时回调组合根，
	// 供 internal/app 推入 EmitSurfaceDetailChunk（B-06，仅做同 Owner 遥测展示，绝不驱动状态机）。
	OnSurfaceDetailChunk func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk)
	EndpointMetaFunc     func(role nervv1.McpEndpointRole) (path string, sha256Hex string)
	RoleHeaderFunc       func(role string, mode nervv1.PromptMode, custom string) (string, error)
	// ProjectIDFunc 可选按 swarm_id 查询所属 project_id，供 Turn-0 [self ...] 补全 project 与 forum=project.<id>。
	ProjectIDFunc func(ctx context.Context, swarmID string) string
}

// Runner 是 M4（runtime-mcp）独占双谓词投递状态机与 spi.AgentRunner 的完整实现。
type Runner struct {
	nodeID                 string
	authorityID            string
	store                  *localstore.LocalStateDB
	scoped                 *localstore.ScopedStore
	drivers                spi.DriverRegistry
	interlock              *interlock.Limiter
	drafts                 *DraftTracker
	defaultBridgedParkWait time.Duration
	maxBridgedParkWait     time.Duration
	maxAutoRedeliveries    int
	autoStreamFacts        bool
	now                    func() time.Time

	onPendingNativeRequest func(ctx context.Context, agentID string, req spi.PendingNativeRequest)
	pendingCloseMu         sync.RWMutex
	onPendingRequestClosed func(ctx context.Context, closures []PendingRequestClosure)
	cardIDFunc             func(rk *nervv1.RequestKey) string
	onStateChanged         func(agentID string, state nervv1.RuntimeState)
	stateCbMu              sync.RWMutex
	onAgentStateChanged    func(agentID string)
	endpointMetaFunc       func(role nervv1.McpEndpointRole) (path string, sha256Hex string)
	roleHeaderFunc         func(role string, mode nervv1.PromptMode, custom string) (string, error)
	projectIDMu            sync.RWMutex
	projectIDFunc          func(ctx context.Context, swarmID string) string

	// launchMu 与 STOP/CloseAdmission/权威版本推进共享最终出站起发串行边界（仅持微秒级校验锁，绝不跨网络/管道 I/O 持有）；
	// inflight 追踪所有已放行尚未收口的驱动起发，startingAgents 按 agent_id 串行占位禁止同 Agent 并发/覆盖双启动（P0-04 + P0-05 + P1-12）。
	launchMu            sync.Mutex
	inflight            map[uint64]*OutboundLaunch
	startingAgents      map[string]uint64
	nextLaunchID        uint64
	minPolicyRev        uint64
	minPairingEpoch     uint64
	minAgentResRev      map[string]uint64
	unregisterCloseHook func()

	// 受管 per-agent 驱动事实流生产泵（仅 AutoStreamFacts=true 时启用，KillAgent/Close 零泄漏回收）。
	factPumpMu     sync.Mutex
	factPumps      map[string]*factPumpEntry
	factPumpClosed bool
	factPumpWG     sync.WaitGroup

	// 唤醒 Bridged 会话有界阻塞长轮询的通知通道表。
	waitersMu sync.Mutex
	waiters   map[string]map[uint64]chan struct{}
	nextWID   uint64

	// 缓存每个驱动最近一次 Probe 能力证据（供 ExplainAgent 输出）。
	probeMu    sync.RWMutex
	probeCache map[string]*nervv1.CapabilityEvidence

	// B-06：L2 SurfaceDetail 实时遥测回调与轻量 Agent 元数据缓存（零 SQLite 写事务开销）。
	surfaceMu            sync.RWMutex
	onSurfaceDetailChunk func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk)
	agentSurfaceMeta     map[string]agentSurfaceMeta

	// 回合文本自动回板与失败可见汇报追踪表（按 agent_id + turn_id 聚合助手正文与主动回板状态）。
	turnMu          sync.RWMutex
	onTurnAutoReply func(ctx context.Context, reply TurnAutoReply)
	turnStates      map[string]*agentTurnState

	// 节点侧结构化活动流式段聚合器（避免单字符 token_delta/reasoning_delta 刷爆 500 条 SQLite 上限）。
	actMu  sync.Mutex
	actAgg map[string]*agentActivityAgg
}

type agentSurfaceMeta struct {
	ownerID string
	swarmID string
}

// OutboundLaunch 表示一次已过串行授权栅栏的在途驱动起发，支持 STOP/关闸/权威版本失效立即取消上下文、收敛等待与补偿清理（P0-04 + P0-05 + P1-12）。
type OutboundLaunch struct {
	id                uint64
	nodeID            string
	swarmID           string
	agentID           string
	cancel            context.CancelFunc
	done              chan struct{}
	reservesStartSlot bool
	hasVersionFence   bool
	expectedResRev    uint64
	expectedPolRev    uint64
	expectedPairEpoch uint64
	stopped           atomic.Bool
	admissionClosed   atomic.Bool
	versionStale      atomic.Bool
}

// Done 返回在途起发完成收敛（含补偿清理）后关闭的通道。
func (l *OutboundLaunch) Done() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.done
}

// AgentID 返回该在途起发关联的 Agent ID。
func (l *OutboundLaunch) AgentID() string {
	if l == nil {
		return ""
	}
	return l.agentID
}

type factPumpEntry struct {
	instanceID string
	runEpoch   uint64
	cancel     context.CancelFunc
	done       chan struct{}
}

// Stopped 返回该在途起发在执行期间是否已被同作用域 STOP 中断。
func (l *OutboundLaunch) Stopped() bool {
	return l != nil && l.stopped.Load()
}

// AdmissionClosed 返回该在途起发在执行期间是否因本地准入关闸或控制代推进被撤销。
func (l *OutboundLaunch) AdmissionClosed() bool {
	return l != nil && l.admissionClosed.Load()
}

// VersionStale 返回该在途权限派发在执行期间是否因权威资源/策略/配对版本推进而失效（P1-12）。
func (l *OutboundLaunch) VersionStale() bool {
	return l != nil && l.versionStale.Load()
}

var _ spi.AgentRunner = (*Runner)(nil)

// NewRunner 构造并初始化 M4 AgentRunner。
func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Store == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "LocalStateDB 不能为空")
	}
	scoped, err := cfg.Store.Scope(runtimeStoreScope)
	if err != nil {
		return nil, err
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Interlock == nil {
		cfg.Interlock = interlock.New(interlock.Config{Now: cfg.Now})
	}
	if cfg.DraftWaitHardCap <= 0 {
		cfg.DraftWaitHardCap = DefaultDraftWaitHardCap
	}
	if cfg.DraftClientLease <= 0 {
		cfg.DraftClientLease = DefaultDraftClientLease
	}
	if cfg.DefaultBridgedParkWait <= 0 {
		cfg.DefaultBridgedParkWait = DefaultBridgedParkWait
	}
	if cfg.MaxBridgedParkWait <= 0 {
		cfg.MaxBridgedParkWait = DefaultMaxBridgedParkWait
	}
	if cfg.MaxAutoRedeliveries <= 0 {
		cfg.MaxAutoRedeliveries = DefaultMaxAutoRedeliveries
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "local-node"
	}
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "local-authority"
	}

	r := &Runner{
		nodeID:                 cfg.NodeID,
		authorityID:            cfg.AuthorityID,
		store:                  cfg.Store,
		scoped:                 scoped,
		drivers:                cfg.Drivers,
		interlock:              cfg.Interlock,
		defaultBridgedParkWait: cfg.DefaultBridgedParkWait,
		maxBridgedParkWait:     cfg.MaxBridgedParkWait,
		maxAutoRedeliveries:    cfg.MaxAutoRedeliveries,
		autoStreamFacts:        cfg.AutoStreamFacts,
		now:                    cfg.Now,
		onPendingNativeRequest: cfg.OnPendingNativeRequest,
		onPendingRequestClosed: cfg.OnPendingRequestClosed,
		cardIDFunc:             cfg.CardIDFunc,
		onStateChanged:         cfg.OnStateChanged,
		endpointMetaFunc:       cfg.EndpointMetaFunc,
		roleHeaderFunc:         cfg.RoleHeaderFunc,
		projectIDFunc:          cfg.ProjectIDFunc,
		inflight:               make(map[uint64]*OutboundLaunch),
		startingAgents:         make(map[string]uint64),
		minAgentResRev:         make(map[string]uint64),
		factPumps:              make(map[string]*factPumpEntry),
		waiters:                make(map[string]map[uint64]chan struct{}),
		probeCache:             make(map[string]*nervv1.CapabilityEvidence),
		onSurfaceDetailChunk:   cfg.OnSurfaceDetailChunk,
		agentSurfaceMeta:       make(map[string]agentSurfaceMeta),
		onTurnAutoReply:        cfg.OnTurnAutoReply,
		turnStates:             make(map[string]*agentTurnState),
		actAgg:                 make(map[string]*agentActivityAgg),
	}
	// P0-04：向 LocalStateDB 注册同步关闸回调，确保直接调用 CloseAdmissionErr 与 Runner.CloseAdmission
	// 共用完全一致的同步撤销与收敛等待路径，彻底消除轮询间隙。
	r.unregisterCloseHook = cfg.Store.RegisterAdmissionCloseHook(r.cancelAndWaitInflightForClose)
	r.drafts = NewDraftTrackerWithLease(cfg.DraftWaitHardCap, cfg.DraftClientLease, cfg.Now, func(agentID string) {
		// 60s 硬上限或 10s 客户端心跳租约到期时自动释放一次调度并复核 turn_open 与 stop_epoch。
		_ = r.TryDispatchPending(context.Background(), agentID)
	})
	return r, nil
}

// SetOnSurfaceDetailChunk 线程安全地注册或替换 L2 实时详细流推送回调（供 internal/app 在实例化 backend 后接线，B-06）。
func (r *Runner) SetOnSurfaceDetailChunk(fn func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk)) {
	r.surfaceMu.Lock()
	r.onSurfaceDetailChunk = fn
	r.surfaceMu.Unlock()
}

// SetOnPendingRequestClosed 线程安全地注册或替换本地挂起原生请求清理回调，供上层向 Hub 同步关闭失效卡片。
func (r *Runner) SetOnPendingRequestClosed(fn func(ctx context.Context, closures []PendingRequestClosure)) {
	r.pendingCloseMu.Lock()
	r.onPendingRequestClosed = fn
	r.pendingCloseMu.Unlock()
}

// SetProjectIDFunc 线程安全地注册或替换 swarm_id -> project_id 查询回调，供 Turn-0 [self ...] 补全项目与论坛作用域。
func (r *Runner) SetProjectIDFunc(fn func(ctx context.Context, swarmID string) string) {
	r.projectIDMu.Lock()
	r.projectIDFunc = fn
	r.projectIDMu.Unlock()
}

func (r *Runner) resolveSelfContext(ctx context.Context, agent *nervv1.Agent, spawn spi.SpawnSpec) SelfContext {
	selfCtx := BuildSelfContext(agent, spawn, "")
	if selfCtx.ProjectID == "" && selfCtx.SwarmID != "" {
		r.projectIDMu.RLock()
		fn := r.projectIDFunc
		r.projectIDMu.RUnlock()
		if fn != nil {
			if pid := strings.TrimSpace(fn(ctx, selfCtx.SwarmID)); pid != "" {
				selfCtx = BuildSelfContext(agent, spawn, pid)
			}
		}
	}
	// 将解析到的 project_id / forum_scope 同步保留到 DisplayMeta.Tokens，确保 RespawnFromHandoff 换代后零丢失。
	if agent != nil && (selfCtx.ProjectID != "" || selfCtx.ForumScope != "") {
		if agent.DisplayMeta == nil {
			agent.DisplayMeta = &nervv1.AgentDisplayMeta{}
		}
		if agent.DisplayMeta.Tokens == nil {
			agent.DisplayMeta.Tokens = make(map[string]string)
		}
		if selfCtx.ProjectID != "" && strings.TrimSpace(agent.DisplayMeta.Tokens[MetaKeyProjectID]) == "" {
			agent.DisplayMeta.Tokens[MetaKeyProjectID] = selfCtx.ProjectID
		}
		if selfCtx.ForumScope != "" && strings.TrimSpace(agent.DisplayMeta.Tokens[MetaKeyForumScope]) == "" {
			agent.DisplayMeta.Tokens[MetaKeyForumScope] = selfCtx.ForumScope
		}
	}
	return selfCtx
}

func inheritRespawnAgentIdentity(dst, old *nervv1.Agent) {
	if dst == nil || old == nil {
		return
	}
	if strings.TrimSpace(dst.Name) == "" {
		dst.Name = old.GetName()
	}
	if strings.TrimSpace(dst.Role) == "" {
		dst.Role = old.GetRole()
	}
	if strings.TrimSpace(dst.SwarmId) == "" {
		dst.SwarmId = old.GetSwarmId()
	}
	if strings.TrimSpace(dst.NodeId) == "" {
		dst.NodeId = old.GetNodeId()
	}
	if strings.TrimSpace(dst.Harness) == "" {
		dst.Harness = old.GetHarness()
	}
	if strings.TrimSpace(dst.Model) == "" {
		dst.Model = old.GetModel()
	}
	if dst.PromptMode == nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
		dst.PromptMode = old.GetPromptMode()
	}
	if oldTokens := old.GetDisplayMeta().GetTokens(); len(oldTokens) > 0 {
		if dst.DisplayMeta == nil {
			dst.DisplayMeta = &nervv1.AgentDisplayMeta{}
		}
		if dst.DisplayMeta.Tokens == nil {
			dst.DisplayMeta.Tokens = make(map[string]string, len(oldTokens))
		}
		for k, v := range oldTokens {
			if strings.TrimSpace(dst.DisplayMeta.Tokens[k]) == "" && strings.TrimSpace(v) != "" {
				dst.DisplayMeta.Tokens[k] = v
			}
		}
	}
}

// NotifyPendingRequestClosed 在事务提交后安全触发 OnPendingRequestClosed 回调（供 Supervisor 等复合事务调用方复用）。
func (r *Runner) NotifyPendingRequestClosed(ctx context.Context, closures []PendingRequestClosure) {
	if len(closures) == 0 {
		return
	}
	r.pendingCloseMu.RLock()
	cb := r.onPendingRequestClosed
	r.pendingCloseMu.RUnlock()
	if cb != nil {
		cb(ctx, closures)
	}
}

func (r *Runner) resolvePendingCardID(rk *nervv1.RequestKey) string {
	if rk == nil {
		return ""
	}
	if r.cardIDFunc != nil {
		if id := strings.TrimSpace(r.cardIDFunc(rk)); id != "" {
			return id
		}
	}
	return DeterministicNativeCardID(rk)
}

func isStopLockedReason(reason string) bool {
	return strings.HasPrefix(strings.TrimSpace(reason), "stop_locked")
}

func (r *Runner) cacheAgentSurfaceMeta(agentID, ownerID, swarmID string) {
	if agentID == "" || ownerID == "" {
		return
	}
	r.surfaceMu.Lock()
	r.agentSurfaceMeta[agentID] = agentSurfaceMeta{ownerID: ownerID, swarmID: swarmID}
	r.surfaceMu.Unlock()
}

func (r *Runner) emitSurfaceChunk(ctx context.Context, agentID, turnID, chunkKind string, payload []byte, transientGap bool, observedAt time.Time) {
	r.surfaceMu.RLock()
	cb := r.onSurfaceDetailChunk
	meta, ok := r.agentSurfaceMeta[agentID]
	r.surfaceMu.RUnlock()
	if cb == nil || agentID == "" {
		return
	}
	if !ok {
		rec, err := r.GetAgent(ctx, agentID)
		if err != nil || rec == nil || rec.Agent == nil || rec.Agent.GetOwnerId() == "" {
			return
		}
		meta = agentSurfaceMeta{
			ownerID: rec.Agent.GetOwnerId(),
			swarmID: rec.Agent.GetSwarmId(),
		}
		r.cacheAgentSurfaceMeta(agentID, meta.ownerID, meta.swarmID)
	}
	if meta.ownerID == "" {
		return
	}
	kind := strings.TrimSpace(chunkKind)
	if kind == "" {
		if transientGap {
			kind = "transient_gap"
		} else {
			kind = "token_delta"
		}
	}
	if kind == "transient_gap" {
		transientGap = true
	}
	scopeRef := ""
	if meta.swarmID != "" {
		scopeRef = fmt.Sprintf("board://%s/%s/1", r.authorityID, meta.swarmID)
	}
	ts := observedAt
	if ts.IsZero() {
		ts = r.now()
	}
	cb(meta.ownerID, &nervv1alpha1.SurfaceDetailChunk{
		ScopeRef:     scopeRef,
		AgentId:      agentID,
		ChunkKind:    kind,
		Payload:      append([]byte(nil), payload...),
		TransientGap: transientGap,
		EmittedAt:    timestamppb.New(ts),
		Kind:         SurfaceChunkKindFromString(kind),
		TurnId:       strings.TrimSpace(turnID),
	})
}

// Close 停止全部受管驱动事实流泵并释放关闸回调、草稿计时器与等待通道（零协程泄漏）。
func (r *Runner) Close() error {
	if r.unregisterCloseHook != nil {
		r.unregisterCloseHook()
		r.unregisterCloseHook = nil
	}
	r.stopAllFactPumps()
	r.drafts.Close()
	r.waitersMu.Lock()
	for id, subs := range r.waiters {
		for wid, ch := range subs {
			close(ch)
			delete(subs, wid)
		}
		delete(r.waiters, id)
	}
	r.waitersMu.Unlock()
	return nil
}

// EnsureFactPump 在 AutoStreamFacts=true 时确保目标 Agent 拥有一条受管 driver.StreamEvents -> HandleDriverFact 生产泵；
// 同一 (instance_id, run_epoch) 幂等复用，切代后自动替换旧泵。
func (r *Runner) EnsureFactPump(agentID, driverName string, handle spi.Handle, fromOffset spi.EventOffset) {
	if !r.autoStreamFacts || agentID == "" || driverName == "" {
		return
	}
	driver, err := r.resolveDriver(driverName)
	if err != nil {
		return
	}

	r.factPumpMu.Lock()
	if r.factPumpClosed {
		r.factPumpMu.Unlock()
		return
	}
	if existing, ok := r.factPumps[agentID]; ok {
		if existing.instanceID == handle.InstanceID && existing.runEpoch == handle.RunEpoch {
			r.factPumpMu.Unlock()
			return
		}
		delete(r.factPumps, agentID)
		existing.cancel()
	}
	r.factPumpMu.Unlock()

	pumpCtx, cancel := context.WithCancel(context.Background())
	stream, err := driver.StreamEvents(pumpCtx, handle, fromOffset)
	if err != nil || stream == nil {
		cancel()
		return
	}

	entry := &factPumpEntry{
		instanceID: handle.InstanceID,
		runEpoch:   handle.RunEpoch,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
	r.factPumpMu.Lock()
	if r.factPumpClosed {
		r.factPumpMu.Unlock()
		cancel()
		_ = stream.Close()
		close(entry.done)
		return
	}
	if existing, ok := r.factPumps[agentID]; ok {
		if existing.instanceID == handle.InstanceID && existing.runEpoch == handle.RunEpoch {
			r.factPumpMu.Unlock()
			cancel()
			_ = stream.Close()
			close(entry.done)
			return
		}
		existing.cancel()
	}
	r.factPumps[agentID] = entry
	r.factPumpWG.Add(1)
	r.factPumpMu.Unlock()

	go func() {
		defer close(entry.done)
		defer r.factPumpWG.Done()
		defer func() { _ = stream.Close() }()
		defer func() {
			r.factPumpMu.Lock()
			if cur, ok := r.factPumps[agentID]; ok && cur == entry {
				delete(r.factPumps, agentID)
			}
			r.factPumpMu.Unlock()
		}()
		for {
			select {
			case <-pumpCtx.Done():
				return
			case fact, ok := <-stream.Events():
				if !ok {
					return
				}
				if fact.InstanceID != "" && fact.InstanceID != handle.InstanceID {
					continue
				}
				if fact.Kind == spi.FactProcExited {
					// R4-P1-01：终态进程退出事实必须确认持久化成功才退出泵循环，失败带退避重试，绝不丢死态！
					for attempt := 0; ; attempt++ {
						pCtx, pCancel := context.WithTimeout(context.Background(), 2*time.Second)
						hErr := r.HandleDriverFact(pCtx, agentID, fact)
						pCancel()
						if hErr == nil || errors.Is(hErr, localstore.ErrNotFound) || spi.ErrorCodeOf(hErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
							return
						}
						backoff := time.Duration(attempt+1) * 20 * time.Millisecond
						if backoff > 200*time.Millisecond {
							backoff = 200 * time.Millisecond
						}
						select {
						case <-pumpCtx.Done():
							return
						case <-time.After(backoff):
						}
					}
				}
				_ = r.HandleDriverFact(pumpCtx, agentID, fact)
			}
		}
	}()
}

// StopFactPump 停止并等待指定 Agent 的驱动事实流生产泵退出。
func (r *Runner) StopFactPump(agentID string) {
	r.factPumpMu.Lock()
	entry, ok := r.factPumps[agentID]
	if ok {
		delete(r.factPumps, agentID)
		entry.cancel()
	}
	r.factPumpMu.Unlock()
	if ok && entry != nil {
		<-entry.done
	}
}

// StopFactPumpForInstance 仅当当前事实流泵仍属于指定 (instanceID, runEpoch) 时才停止，防历史关闭误杀新实例泵（P0-05）。
func (r *Runner) StopFactPumpForInstance(agentID, instanceID string, runEpoch uint64) {
	r.factPumpMu.Lock()
	entry, ok := r.factPumps[agentID]
	if ok && entry.instanceID == instanceID && entry.runEpoch == runEpoch {
		delete(r.factPumps, agentID)
		entry.cancel()
	} else {
		ok = false
		entry = nil
	}
	r.factPumpMu.Unlock()
	if ok && entry != nil {
		<-entry.done
	}
}

func (r *Runner) stopAllFactPumps() {
	r.factPumpMu.Lock()
	r.factPumpClosed = true
	for id, entry := range r.factPumps {
		entry.cancel()
		delete(r.factPumps, id)
	}
	r.factPumpMu.Unlock()
	r.factPumpWG.Wait()
}

// Lookup 核查指定 OpKey 在 M4 本地运行态中的幂等执行结果（不依赖存活 Handle）。
func (r *Runner) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	var found *nervv1.OpResult
	var ok bool
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		found, ok, err = loadOpResultTx(ctx, tx, key)
		return err
	})
	if err != nil {
		return nil, err
	}
	if ok {
		return found, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到操作记录 op_id=%q", key.GetOpId())
}

// StartAgent 按不可变出生规格启动或纳管 Agent，锁定 trust_tier 并按需注入 Turn-0 单角色静态头。
func (r *Runner) StartAgent(ctx context.Context, key *nervv1.OpKey, spec spi.AgentStartSpec) (*nervv1.Agent, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, nil, err
	}
	if spec.Agent == nil || spec.Agent.GetAgentId() == "" {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "AgentStartSpec 缺少有效 agent_id")
	}
	// P0-04：在任何可能阻塞的查库或驱动解析之前立即绑定当前准入控制代次！
	ctrlGen := r.store.ControlGeneration()

	// 1. 幂等查重（强制校验操作类型 op_kind == "start" 与目标 Agent/实例一致，严禁跨操作类别缓存复用，P0-05）。
	if existing, cachedAgentID, cachedKind, cachedTag, found, err := r.LookupEntry(ctx, key); err == nil && found && existing != nil {
		if cachedKind != "start" {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "StartAgent OpKey 已绑定操作类型 %q，禁止跨操作类别复用", cachedKind)
			return nil, rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		if cachedAgentID != "" && cachedAgentID != spec.Agent.GetAgentId() {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "StartAgent OpKey 已绑定其他 Agent %q，与 %q 冲突", cachedAgentID, spec.Agent.GetAgentId())
			return nil, rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		if spec.Agent.GetInstanceId() != "" && cachedTag != "" && !strings.HasPrefix(cachedTag, spec.Agent.GetInstanceId()+"@") {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "StartAgent OpKey 已绑定实例 %q，与请求实例 %q 冲突", cachedTag, spec.Agent.GetInstanceId())
			return nil, rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		rec, getErr := r.GetAgent(ctx, spec.Agent.GetAgentId())
		if getErr == nil {
			return proto.Clone(rec.Agent).(*nervv1.Agent), existing, nil
		}
		return proto.Clone(spec.Agent).(*nervv1.Agent), existing, nil
	}

	agent := proto.Clone(spec.Agent).(*nervv1.Agent)
	if agent.GetNodeId() == "" {
		agent.NodeId = r.nodeID
	}
	if strings.TrimSpace(agent.GetModel()) == "" && strings.TrimSpace(spec.SpawnSpec.Model) != "" {
		agent.Model = strings.TrimSpace(spec.SpawnSpec.Model)
	}
	if agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_UNSPECIFIED {
		agent.Ownership = nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED
	}
	if agent.GetTrustTier() == nervv1.TrustTier_TRUST_TIER_UNSPECIFIED {
		agent.TrustTier = nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN
	}
	if agent.GetRunEpoch() == 0 {
		agent.RunEpoch = 1
	}
	if agent.GetInstanceId() == "" {
		agent.InstanceId = fmt.Sprintf("inst-%s-%d", agent.GetAgentId(), agent.GetRunEpoch())
	}

	// Adopted / Bridged 默认 prompt_mode=none（Doc 02 §3.4）。
	if agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED || agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
		if agent.GetPromptMode() == nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
			agent.PromptMode = nervv1.PromptMode_PROMPT_MODE_NONE
		}
	} else if agent.GetPromptMode() == nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
		agent.PromptMode = nervv1.PromptMode_PROMPT_MODE_DEFAULT
	}

	// 2. 校验交接 trust_tier 只允许继承或收窄，绝不放宽。
	if spec.Handoff != nil {
		if err := ValidateHandoffTrustNarrowing(spec.Handoff.GetTrustTier(), agent.GetTrustTier()); err != nil {
			return nil, rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
		}
	}

	// 3. 先解析驱动并备妥规格，再进入与 STOP/CloseAdmission 共享的串行出站起发栅栏（彻底消灭 resolveDriver→Spawn 竞态窗口，P0-04 + P0-05）。
	driver, err := r.resolveDriver(agent.GetHarness())
	if err != nil {
		return nil, rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}
	spawnSpec := spec.SpawnSpec
	if spawnSpec.InstanceID == "" {
		spawnSpec.InstanceID = agent.GetInstanceId()
	}
	if spawnSpec.RunEpoch == 0 {
		spawnSpec.RunEpoch = agent.GetRunEpoch()
	}
	if spawnSpec.McpEndpointURL == "" && spec.McpBaseURL != "" {
		epPath := endpointPathForRole(agent.GetMcpRole())
		spawnSpec.McpEndpointURL = strings.TrimRight(spec.McpBaseURL, "/") + epPath
	}

	// 预先构建并校验新生 Spawned 会话的 Turn-0 角色卡帧（首行注入 [self ...] 自描述环境头）；
	// 避免角色卡非法时误拉起子进程再补偿关闭，且不在 SQLite 写事务内调用外部回调。
	var turn0Frame *nervv1.DeliveryFrame
	if agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED && agent.GetPromptMode() != nervv1.PromptMode_PROMPT_MODE_NONE {
		selfCtx := r.resolveSelfContext(ctx, agent, spawnSpec)
		header := spec.RoleCard
		if header == "" && r.roleHeaderFunc != nil {
			h, hErr := r.roleHeaderFunc(agent.GetRole(), agent.GetPromptMode(), "")
			if hErr != nil {
				return nil, rejectedResult(key, spi.ErrorCodeOf(hErr), hErr.Error()), hErr
			}
			header = h
		}
		if strings.TrimSpace(header) != "" || FormatSelfContextLine(selfCtx) != "" {
			f, fErr := BuildRoleCardFrame(agent, selfCtx, header, "")
			if fErr != nil {
				return nil, rejectedResult(key, spi.ErrorCodeOf(fErr), fErr.Error()), fErr
			}
			turn0Frame = f
		}
	}

	// 3.5 (P0-04 + P0-05): 原子校验准入、STOP 锁与同 Agent 单活实例约束，并在调用驱动前独占该 agent_id 启动占位；
	// 若既有实例尚未确认退出（state != DEAD 或仍有存活子进程）或已有同 Agent 在途启动，直接硬拒零起发，彻底消灭句柄覆盖！
	opCtx, launch, err := r.beginStartAgentLaunch(ctx, agent.GetNodeId(), agent.GetSwarmId(), agent.GetAgentId(), ctrlGen)
	if err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
		}
		return nil, rejectedResult(key, code, err.Error()), err
	}
	defer r.EndOutboundLaunch(launch)

	// 4. 在可被 STOP 立即取消的 opCtx 下调用 M5 驱动派生或恢复（绝不在 DB 事务内调用外部驱动）。
	var handle spi.Handle
	var opRes *nervv1.OpResult
	if spec.Handoff != nil {
		handle, opRes, err = driver.ForkFromHandoff(opCtx, key, spi.HandoffSpawnSpec{
			Spawn:   spawnSpec,
			Handoff: spec.Handoff,
		})
	} else {
		switch agent.GetOwnership() {
		case nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED:
			handle, opRes, err = driver.Bridge(opCtx, key, spi.BridgeHandshake{
				InstanceID: agent.GetInstanceId(),
				RunEpoch:   agent.GetRunEpoch(),
			})
		case nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED:
			var adoptRes spi.AdoptResult
			adoptRes, opRes, err = driver.Adopt(opCtx, key, spi.Endpoint{
				Address: spec.McpBaseURL,
				WorkDir: spawnSpec.WorkDir,
			})
			handle = adoptRes.Handle
		default:
			handle, opRes, err = driver.Spawn(opCtx, key, spawnSpec)
		}
	}
	if err != nil {
		if launch.Stopped() {
			stopErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "StartAgent 起发期间命中 STOP 已取消")
			return nil, rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, stopErr.Error()), stopErr
		}
		if launch.AdmissionClosed() {
			closeErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "StartAgent 起发期间本地准入已关闭或控制代推进，已取消起发")
			return nil, rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, closeErr.Error()), closeErr
		}
		return nil, opRes, err
	}
	if opRes == nil {
		opRes = acceptedResult(key, r.authorityID, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, "")
	}
	if opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		_ = r.persistOpResult(ctx, key, agent.GetAgentId(), "start", fmt.Sprintf("%s@%d@0", agent.GetInstanceId(), agent.GetRunEpoch()), opRes)
		return nil, opRes, nil
	}

	if handle.DriverName == "" {
		handle.DriverName = agent.GetHarness()
	}
	if handle.InstanceID == "" {
		handle.InstanceID = agent.GetInstanceId()
	}
	if handle.RunEpoch == 0 {
		handle.RunEpoch = agent.GetRunEpoch()
	}
	if handle.ConnEpoch == 0 {
		handle.ConnEpoch = 1
	}
	if handle.ControlRev == 0 {
		handle.ControlRev = 1
	}
	handle.Ownership = agent.GetOwnership()

	compensateClose := func() {
		closeMode := spi.CloseDetach
		if agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			closeMode = spi.CloseTerminateOwned
		}
		cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cCancel()
		cKey := &nervv1.OpKey{
			Issuer:      key.GetIssuer(),
			SubjectId:   key.GetSubjectId(),
			TargetScope: key.GetTargetScope(),
			OpId:        key.GetOpId() + ":rollback-close",
		}
		_, _ = driver.Close(cCtx, handle, cKey, closeMode)
	}

	agent.InstanceId = handle.InstanceID
	agent.RunEpoch = handle.RunEpoch
	agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
	agent.TurnOpen = false
	if agent.GetQuiesceState() == nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED {
		agent.QuiesceState = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
	}

	epPath := endpointPathForRole(agent.GetMcpRole())
	toolsSHA := ""
	if r.endpointMetaFunc != nil {
		p, sha := r.endpointMetaFunc(agent.GetMcpRole())
		if p != "" {
			epPath = p
		}
		toolsSHA = sha
	}

	var holderInfo spi.HolderRuntimeInfo
	if inspector, ok := driver.(spi.HolderInspector); ok {
		iCtx, iCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if info, iErr := inspector.InspectHolder(iCtx, handle); iErr == nil {
			holderInfo = info
		}
		iCancel()
	}

	rec := &AgentRecord{
		Agent:           agent,
		Handle:          handle,
		DriverName:      handle.DriverName,
		HolderVersion:   holderInfo.HolderVersion,
		HolderDraining:  holderInfo.HolderDraining,
		HolderUDS:       handle.HolderUDS,
		PGID:            holderInfo.ProcessGroupID,
		LiveChildPIDs:   append([]int32(nil), holderInfo.LiveChildPIDs...),
		WorkDir:         spawnSpec.WorkDir,
		PermissionMode:  spawnSpec.PermissionMode,
		Effort:          spawnSpec.Effort,
		MentionsOnly:    true,
		McpEndpointPath: epPath,
		ToolsListSHA256: toolsSHA,
	}

	// 5. 原子落库登记前在同一串行栅栏与 SQLite 事务内复核准入、control_gen 与三级 STOP 锁；
	// 若期间发生 STOP 或关闸导致登记被拒，立即对已拉起的真实子进程执行补偿 Close（绝不残留孤儿进程或 WAITING 记录！）。
	now := r.now()
	r.launchMu.Lock()
	var commitErr error
	if launch.Stopped() {
		commitErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "StartAgent 落库登记前命中 STOP，执行补偿清理")
	} else if launch.AdmissionClosed() {
		commitErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "StartAgent 落库登记前准入关闸或控制代漂移，执行补偿清理")
	} else {
		var checks []localstore.ScopeStopCheck
		checks, commitErr = r.collectStopChecks(ctx, agent.GetNodeId(), agent.GetSwarmId(), agent.GetAgentId())
		if commitErr == nil {
			commitErr = r.store.AuthorizeOutboundAction(ctx, ctrlGen, checks, runtimeStoreScope, func(tx *localstore.ScopedTx) error {
				if err := checkAgentStartSlotTx(ctx, tx, agent.GetAgentId()); err != nil {
					return err
				}
				if err := saveAgentTx(ctx, tx, rec, now); err != nil {
					return err
				}
				if err := saveOpResultTx(ctx, tx, key, agent.GetAgentId(), "start", agentInstanceTag(rec), opRes, now); err != nil {
					return err
				}
				// 新生 Spawned 会话注入 Turn-0 自描述环境头与单角色静态头（authority_class=PLATFORM）；Adopted/Bridged/prompt_mode=none 增量为 0。
				if turn0Frame != nil {
					if _, _, err := enqueueInboxTx(ctx, tx, agent.GetAgentId(), turn0Frame, true, now); err != nil {
						return err
					}
				}
				if spec.Handoff != nil {
					handoffFrame := BuildHandoffPeerFrame(spec.Handoff, agent.GetOwnerId())
					if _, _, err := enqueueInboxTx(ctx, tx, agent.GetAgentId(), handoffFrame, true, now); err != nil {
						return err
					}
				}
				return nil
			})
		}
	}
	r.launchMu.Unlock()
	if commitErr != nil {
		compensateClose()
		mapped := mapOutboundAuthErr(commitErr)
		return nil, rejectedResult(key, spi.ErrorCodeOf(mapped), mapped.Error()), mapped
	}

	// 6. AutoStreamFacts=true 时在落库完成后立即建立生产级驱动事实流泵（保证不漏首条开轮/权限事实），并缓存 L2 元数据。
	r.cacheAgentSurfaceMeta(agent.GetAgentId(), agent.GetOwnerId(), agent.GetSwarmId())
	r.EnsureFactPump(agent.GetAgentId(), handle.DriverName, handle, 0)
	_ = r.RecordActivity(ctx, agent.GetAgentId(), &nervv1alpha1.AgentActivityItem{
		AgentId:         agent.GetAgentId(),
		Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_STATE_CHANGE,
		Title:           "Agent 已就绪",
		Summary:         fmt.Sprintf("已通过 %s 启动进入 WAITING（instance=%s）", handle.DriverName, handle.InstanceID),
		Status:          "ok",
		CreatedAtUnixNs: now.UnixNano(),
	})
	r.emitState(agent.GetAgentId(), agent.GetRuntimeState())

	return proto.Clone(agent).(*nervv1.Agent), opRes, nil
}

// EnqueueEvent 将可重放事件与输入位点同事务落入 local-state.db runtime_inbox，并在就绪时自动唤醒。
func (r *Runner) EnqueueEvent(ctx context.Context, agentID string, frame *nervv1.DeliveryFrame) error {
	return r.EnqueueEventWithMeta(ctx, agentID, frame, true)
}

// EnqueueEventWithMeta 允许调用方显式标明该帧是否在结构化 mentions[] 中点名了目标 Agent。
func (r *Runner) EnqueueEventWithMeta(ctx context.Context, agentID string, frame *nervv1.DeliveryFrame, mentionsAgent bool) error {
	// 1. 先只读加载目标 Agent 并核验准入红线与终态/本地 STOP 锁（绝不在 SQLite 写事务内重入 GetStopState）。
	rec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return err
	}
	if err := ValidateFrameAdmission(rec.Agent, frame); err != nil {
		return err
	}
	if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		if isStopLockedReason(rec.Agent.GetBlockedReason()) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "Agent %q 已急停终止（DEAD/stop_locked），拒绝入箱", agentID)
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %q 已处于 DEAD 终态，拒绝入箱", agentID)
	}
	preStopped, stopEpoch, stopReason, err := r.checkStopped(ctx, rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), agentID)
	if err != nil {
		return err
	}

	now := r.now()
	isControl := IsControlFrame(frame)
	isBootstrap := IsBootstrapContextFrame(frame)
	candidate := inboxRow{
		AgentID:       agentID,
		ScopeRef:      FrameScopeRef(frame),
		IsControl:     isControl,
		MentionsAgent: mentionsAgent || isControl,
		Frame:         frame,
	}

	if preStopped || isStopLockedReason(rec.Agent.GetBlockedReason()) {
		// 命中 STOP 锁：直接记为 discarded_by_authority 并拒绝，杜绝急停后反向入箱污染 pending_event_refs。
		if err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
			cur, lErr := loadAgentTx(ctx, tx, agentID)
			if lErr != nil {
				return lErr
			}
			if cur.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				return nil
			}
			_, _, eErr := enqueueInboxWithStageTx(ctx, tx, agentID, frame, mentionsAgent, StageDiscardedByAuthority, now)
			return eErr
		}); err != nil {
			return err
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "Agent %q 命中 STOP 锁(epoch=%d:%s)，消息已作废（discarded_by_authority）", agentID, stopEpoch, stopReason)
	}

	var rejectedErr error
	var shouldWake bool
	if err := r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		cur, lErr := loadAgentTx(ctx, tx, agentID)
		if lErr != nil {
			return lErr
		}
		rec = cur
		if err := ValidateFrameAdmission(cur.Agent, frame); err != nil {
			return err
		}
		if cur.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			rejectedErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %q 已处于 DEAD 终态，拒绝入箱", agentID)
			return nil
		}
		if isStopLockedReason(cur.Agent.GetBlockedReason()) {
			if _, _, eErr := enqueueInboxWithStageTx(ctx, tx, agentID, frame, mentionsAgent, StageDiscardedByAuthority, now); eErr != nil {
				return eErr
			}
			rejectedErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "Agent %q 处于 stop_locked，消息已作废（discarded_by_authority）", agentID)
			return nil
		}
		matchesPolicy := isControl || (!isBootstrap && matchesWatchPolicyForAgent(candidate, cur.Watches, cur.MentionsOnly, cur.Agent.GetSwarmId()))
		// 对 mentions_only=true 且未被点名的普通广播，直接旁路不落盘 offered，避免永久积压污染 ExplainAgent。
		if !isControl && !isBootstrap && !mentionsAgent && !matchesPolicy {
			return nil
		}
		if _, _, eErr := enqueueInboxTx(ctx, tx, agentID, frame, mentionsAgent, now); eErr != nil {
			return eErr
		}
		shouldWake = matchesPolicy
		return nil
	}); err != nil {
		return err
	}
	if rejectedErr != nil {
		return rejectedErr
	}
	// 仅当本次入箱帧本身满足唤醒策略时才通知长轮询与触发 TryDispatchPending，杜绝未点名广播借道预入箱控制帧误唤醒。
	if !shouldWake {
		return nil
	}

	// 唤醒任何阻塞于有界长轮询的 Bridged 会话。
	r.notifyWaiters(agentID)

	// 若 Agent 当前处于 WAITING 且 !turn_open，立即尝试按双谓词 + stop_epoch + draft_wait + interlock 派发。
	if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !rec.Agent.GetTurnOpen() {
		return r.TryDispatchPending(ctx, agentID)
	}
	return nil
}

// Park 执行单事务暂存确认与判空；无待件则切 ARMED 并严格单调复用唯一 wait_generation。
func (r *Runner) Park(ctx context.Context, agentID string, req spi.ParkRequest) (spi.ParkResult, error) {
	return r.ParkWithActor(ctx, agentID, req, false)
}

// ParkWithActor 支持子代理隔离守卫：子代理严禁代父执行暂存确认或休眠父会话（Doc 02 §4.4 #4）。
func (r *Runner) ParkWithActor(ctx context.Context, agentID string, req spi.ParkRequest, isSubagent bool) (spi.ParkResult, error) {
	if isSubagent {
		return spi.ParkResult{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "子代理共享父通道，严禁代父调用 swarm_park 或推进父游标")
	}
	for _, w := range req.Watches {
		if w.ScopeRef == "" {
			return spi.ParkResult{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_park watch 项缺少 scope_ref")
		}
		if _, err := spi.ParseScopeRef(w.ScopeRef); err != nil {
			return spi.ParkResult{}, err
		}
	}

	var rec *AgentRecord
	var matched []inboxRow
	var isBridged bool
	now := r.now()

	err := r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		isBridged = rec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED

		// 若真实子进程收到本轮唤醒后抢先调用 swarm_park（早于 SubmitTurn 同步返回或 FactTurnOpened 抵达），
		// 先在同事务内将本轮 ActiveDeliveryID 从 offered 推进至 driver_accepted，避免把当前回合自身提示词误判为新未读。
		if rec.ActiveDeliveryID != "" && rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING {
			intentStatus, found, err := getWakeIntentStatusTx(ctx, tx, rec.ActiveDeliveryID)
			if err != nil {
				return err
			}
			if found && (intentStatus == "SUBMITTING" || intentStatus == "DONE") {
				if err := updateWakeIntentStatusTx(ctx, tx, rec.ActiveDeliveryID, "DONE", now); err != nil {
					return err
				}
				if err := promoteDeliveryToDriverAcceptedTx(ctx, tx, agentID, rec.ActiveDeliveryID, now); err != nil {
					return err
				}
			}
		}

		// 1. 本轮 swarm_park 视为对本轮已收批次的暂存确认（暂不推进 acknowledged_coverage）。
		if err := stageTurnAcksTx(ctx, tx, agentID, rec.CurrentTurnID, now); err != nil {
			return err
		}

		// 2. 在单事务内判空（控制事件与归属主板 @mention / DM 自动满足唤醒策略）。
		matched, err = queryPendingInboxTx(ctx, tx, agentID, req.Watches, req.MentionsOnly, false, rec.Agent.GetSwarmId())
		if err != nil {
			return err
		}
		if len(matched) > 0 {
			// 有匹配未读待件：返回 immediate_messages 前在同一写事务内原子推进至 driver_accepted、
			// 绑定 delivery_id 与 staged_ack_turn，杜绝同轮后续 swarm_park 死循环与跨轮重复投递。
			stagedTurn := ""
			if rec.Agent.GetTurnOpen() || rec.ActiveDeliveryID != "" {
				stagedTurn = rec.CurrentTurnID
				if stagedTurn == "" {
					stagedTurn = "turn-staging"
				}
			}
			if err := acceptImmediateParkBatchTx(ctx, tx, agentID, matched, rec.ActiveDeliveryID, stagedTurn, now); err != nil {
				return err
			}
			rec.Watches = req.Watches
			rec.MentionsOnly = req.MentionsOnly
			return saveAgentTx(ctx, tx, rec, now)
		}
		if isBridged {
			// Bridged 无下行 SubmitTurn 口，稍后在事务外执行有界阻塞长轮询，不切 ARMED。
			rec.Watches = req.Watches
			rec.MentionsOnly = req.MentionsOnly
			return saveAgentTx(ctx, tx, rec, now)
		}

		// 3. 无未读待件：同等待周期（已是 ARMED）复用唯一 wait_generation；否则严格单调分配新代。
		if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED || rec.WaitGeneration == 0 {
			rec.WaitGeneration++
		}
		rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_ARMED
		rec.Watches = req.Watches
		rec.MentionsOnly = req.MentionsOnly
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err != nil {
		return spi.ParkResult{}, err
	}

	if len(matched) > 0 {
		r.markTurnSegmentBoundary(agentID, rec.CurrentTurnID)
		return spi.ParkResult{
			Status:         spi.ParkStatusImmediateMessages,
			WaitGeneration: rec.WaitGeneration,
			Frames:         extractFrames(matched),
		}, nil
	}

	// Bridged 会话：执行有界阻塞长轮询（受探针 11 上限约束），超时诚实返回 ParkStatusQuiet。
	if isBridged {
		return r.bridgedBoundedPark(ctx, agentID, req)
	}

	// 记录本回合已显式 swarm_park 切入 ARMED 静默，抑制回合结束时 auto_reply 刷屏。
	r.MarkTurnParked(agentID, rec.CurrentTurnID)

	// 将严格单调 wait_generation 同步写入 localstore 单调计数器（防跨重启回退）。
	_ = r.store.AdvanceMonotonic(ctx, "wait_generation", agentID, rec.WaitGeneration, nil)
	r.emitState(agentID, nervv1.RuntimeState_RUNTIME_STATE_ARMED)

	return spi.ParkResult{
		Status:         spi.ParkStatusArmed,
		WaitGeneration: rec.WaitGeneration,
	}, nil
}

func (r *Runner) bridgedBoundedPark(ctx context.Context, agentID string, req spi.ParkRequest) (spi.ParkResult, error) {
	waitDur := req.BoundedWait
	if waitDur <= 0 {
		waitDur = r.defaultBridgedParkWait
	}
	if waitDur > r.maxBridgedParkWait {
		waitDur = r.maxBridgedParkWait
	}

	wid, ch := r.registerWaiter(agentID)
	defer r.unregisterWaiter(agentID, wid)

	timer := time.NewTimer(waitDur)
	defer timer.Stop()

	for {
		var matched []inboxRow
		var waitGen uint64
		err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
			rec, err := loadAgentTx(ctx, tx, agentID)
			if err != nil {
				return err
			}
			waitGen = rec.WaitGeneration
			matched, err = queryPendingInboxTx(ctx, tx, agentID, req.Watches, req.MentionsOnly, false, rec.Agent.GetSwarmId())
			return err
		})
		if err != nil {
			return spi.ParkResult{}, err
		}
		if len(matched) > 0 {
			// 在写事务内原子认领并推进至 driver_accepted，避免 Bridged 连续长轮询重复收到同一批消息。
			var claimed []inboxRow
			var curTurnID string
			now := r.now()
			err = r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
				rec, err := loadAgentTx(ctx, tx, agentID)
				if err != nil {
					return err
				}
				waitGen = rec.WaitGeneration
				curTurnID = rec.CurrentTurnID
				claimed, err = queryPendingInboxTx(ctx, tx, agentID, req.Watches, req.MentionsOnly, false, rec.Agent.GetSwarmId())
				if err != nil || len(claimed) == 0 {
					return err
				}
				stagedTurn := ""
				if rec.Agent.GetTurnOpen() || rec.ActiveDeliveryID != "" {
					stagedTurn = rec.CurrentTurnID
					if stagedTurn == "" {
						stagedTurn = "turn-staging"
					}
				}
				return acceptImmediateParkBatchTx(ctx, tx, agentID, claimed, rec.ActiveDeliveryID, stagedTurn, now)
			})
			if err != nil {
				return spi.ParkResult{}, err
			}
			if len(claimed) > 0 {
				r.markTurnSegmentBoundary(agentID, curTurnID)
				return spi.ParkResult{
					Status:         spi.ParkStatusImmediateMessages,
					WaitGeneration: waitGen,
					Frames:         extractFrames(claimed),
				}, nil
			}
		}

		select {
		case <-ctx.Done():
			return spi.ParkResult{}, ctx.Err()
		case <-timer.C:
			r.MarkTurnParked(agentID, "")
			return spi.ParkResult{
				Status:         spi.ParkStatusQuiet,
				WaitGeneration: waitGen,
			}, nil
		case _, ok := <-ch:
			if !ok {
				r.MarkTurnParked(agentID, "")
				return spi.ParkResult{Status: spi.ParkStatusQuiet, WaitGeneration: waitGen}, nil
			}
		}
	}
}

// HandleDriverFact 消费 M5 发射的纯客观事实事件，在同一 local-state.db 事务内推进 offset 与双谓词状态机。
func (r *Runner) HandleDriverFact(ctx context.Context, agentID string, fact spi.DriverFact) error {
	// B-06：FactSurfaceChunk（token_delta / tool_diff / pty_viewport / transient_gap 等）仅作同 Owner L2 实时遥测、
	// 本轮正文聚合与有界活动落盘，严禁驱动状态机或推进 LastDriverOffset。
	if fact.Kind == spi.FactSurfaceChunk {
		r.appendTurnSurfaceChunk(agentID, string(fact.TurnID), fact.SurfaceChunkKind, fact.SurfacePayload)
		r.recordSurfaceChunkActivity(ctx, agentID, fact)
		r.emitSurfaceChunk(ctx, agentID, string(fact.TurnID), fact.SurfaceChunkKind, fact.SurfacePayload, fact.SurfaceChunkKind == "transient_gap", fact.ObservedAt)
		return nil
	}

	var shouldDispatch bool
	var pendingToReport *spi.PendingNativeRequest
	var closedPendingReqs []PendingRequestClosure
	var nextState nervv1.RuntimeState
	var ownerID, nodeID, swarmID, instanceID string
	var runEpoch uint64
	var openedTurnID string
	var closedTurnID, closedDeliveryID string
	var closedReason nervv1.TurnCloseReason
	var closedErrDetail string
	var turnClosedFresh bool
	var closedByStop bool
	var closedByCancel bool
	var procExited bool
	var skipped bool
	now := r.now()

	// 在开启 SQLite 写事务前先检查本地 STOP 锁，避免在 ControlTx 内重入 GetStopState。
	var preStopped bool
	if fact.Kind == spi.FactTurnClosed || fact.Kind == spi.FactProcExited {
		if preRec, gErr := r.GetAgent(ctx, agentID); gErr == nil && preRec != nil && preRec.Agent != nil {
			if st, _, _, sErr := r.checkStopped(ctx, preRec.Agent.GetNodeId(), preRec.Agent.GetSwarmId(), agentID); sErr == nil {
				preStopped = st
			}
		}
	}

	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		rec, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		ownerID = rec.Agent.GetOwnerId()
		nodeID = rec.Agent.GetNodeId()
		swarmID = rec.Agent.GetSwarmId()
		instanceID = rec.Agent.GetInstanceId()
		runEpoch = rec.Agent.GetRunEpoch()
		// 对已处理过的非零驱动事实偏移做幂等跳过（支持重启续泵重放，保留 Offset==0 合成事实兼容）；
		// R4-P1-01：终态 FactProcExited 与 FactGap 绝不因偏移碰撞被静默跳过！
		if fact.Kind != spi.FactProcExited && fact.Kind != spi.FactGap && fact.Offset > 0 && uint64(fact.Offset) <= rec.LastDriverOffset {
			skipped = true
			return nil
		}
		if uint64(fact.Offset) > rec.LastDriverOffset {
			rec.LastDriverOffset = uint64(fact.Offset)
		}
		if fact.ConnEpoch > 0 {
			rec.Handle.ConnEpoch = fact.ConnEpoch
		}

		switch fact.Kind {
		case spi.FactTurnOpened:
			rec.Agent.TurnOpen = true
			rec.CurrentTurnID = string(fact.TurnID)
			openedTurnID = string(fact.TurnID)
			if err := promoteStagingTurnAcksTx(ctx, tx, agentID, openedTurnID, now); err != nil {
				return err
			}
			// 若同轮子进程已抢先完成 swarm_park 切至 ARMED，或已命中 stop_locked，保留原态避免迟到 TurnOpened 覆盖。
			if !isStopLockedReason(rec.Agent.GetBlockedReason()) {
				if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_ARMED {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
				}
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
			}
			if rec.ActiveDeliveryID != "" {
				intentStatus, found, err := getWakeIntentStatusTx(ctx, tx, rec.ActiveDeliveryID)
				if err != nil {
					return err
				}
				if found && (intentStatus == "SUBMITTING" || intentStatus == "DONE") {
					if err := updateWakeIntentStatusTx(ctx, tx, rec.ActiveDeliveryID, "DONE", now); err != nil {
						return err
					}
					if err := promoteDeliveryToDriverAcceptedTx(ctx, tx, agentID, rec.ActiveDeliveryID, now); err != nil {
						return err
					}
				}
			}

		case spi.FactTurnClosed:
			// 按 (instance_id, run_epoch, turn_id) 去重。
			if fact.TurnID != "" && string(fact.TurnID) == rec.LastClosedTurnID && !rec.Agent.GetTurnOpen() {
				return saveAgentTx(ctx, tx, rec, now)
			}
			turnID := string(fact.TurnID)
			if turnID == "" {
				turnID = rec.CurrentTurnID
			}
			closedDeliveryID = rec.ActiveDeliveryID
			closedTurnID = turnID
			closedReason = fact.CloseReason
			closedErrDetail = strings.TrimSpace(fact.ErrorDetail)
			turnClosedFresh = true

			wasCancelled := r.consumeTurnCancelled(agentID, turnID)
			isStopLocked := preStopped || isStopLockedReason(rec.Agent.GetBlockedReason())
			closedByStop = isStopLocked
			closedByCancel = !isStopLocked && fact.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED && wasCancelled

			rec.Agent.TurnOpen = false
			rec.LastClosedTurnID = turnID
			rec.CurrentTurnID = ""
			rec.LastTurnCloseReason = fact.CloseReason

			// 非 AWAITING_HUMAN 结轮时原子清理本 Agent 残留的挂起原生请求，防止权限卡永久滞留。
			if fact.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN {
				closeCardState := nervv1.CardState_CARD_STATE_STALE
				closeCardReason := "turn closed: " + fact.CloseReason.String()
				if isStopLocked {
					closeCardState = nervv1.CardState_CARD_STATE_CANCELLED
					closeCardReason = "turn closed under emergency stop"
				} else if closedByCancel || fact.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED {
					closeCardState = nervv1.CardState_CARD_STATE_CANCELLED
					closeCardReason = "turn cancelled"
				}
				closedPendingReqs, err = clearPendingRequestsForAgentTx(ctx, tx, agentID, closeCardState, closeCardReason, now)
				if err != nil {
					return err
				}
			}

			if isStopLocked {
				// 急停锁生效时严禁将 stop_locked 覆写为 redelivery_pending 或其他阻塞原因。
				if err := discardPendingInboxTx(ctx, tx, agentID, now); err != nil {
					return err
				}
				rec.ActiveDeliveryID = ""
				if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
				}
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
				if !isStopLockedReason(rec.Agent.GetBlockedReason()) {
					rec.Agent.BlockedReason = "stop_locked"
				}
			} else if closedByCancel {
				// 主动 CancelTurn 触发的 ABORTED：作废被取消回合批次并回到干净 WAITING，不误落 redelivery_pending；
				// 同时检查本回合中途新入箱的 offered 待件，非空则事务外继续触发出站派发。
				if err := discardActiveDeliveryTx(ctx, tx, agentID, turnID, rec.ActiveDeliveryID, now); err != nil {
					return err
				}
				rec.ActiveDeliveryID = ""
				rec.RedeliveryCount = 0
				pending, err := queryPendingInboxTx(ctx, tx, agentID, rec.Watches, rec.MentionsOnly, false, rec.Agent.GetSwarmId())
				if err != nil {
					return err
				}
				if rec.WaitGeneration == 0 {
					rec.WaitGeneration++
				}
				rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
				if len(pending) > 0 {
					shouldDispatch = true
				}
			} else {
				switch fact.CloseReason {
				case nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED:
					// 单事务严格三步（Doc 02 §4.3）：
					// 1. 提交暂存确认与本轮可靠完成批次覆盖；
					if err := commitCompletedTurnAcksTx(ctx, tx, agentID, turnID, rec.ActiveDeliveryID, now); err != nil {
						return err
					}
					rec.ActiveDeliveryID = ""
					rec.RedeliveryCount = 0

					// 2. 基于最新覆盖评估剩余待件；
					pending, err := queryPendingInboxTx(ctx, tx, agentID, rec.Watches, rec.MentionsOnly, false, rec.Agent.GetSwarmId())
					if err != nil {
						return err
					}

					// 3. 判空原子迁移 WAITING，非空则保留 wait_generation 并在事务外执行出站派发。
					if rec.WaitGeneration == 0 {
						rec.WaitGeneration++
					}
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
					rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
					rec.Agent.BlockedReason = ""
					if len(pending) > 0 {
						shouldDispatch = true
					}

				case nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN:
					if err := rollbackStagedAcksTx(ctx, tx, agentID, now); err != nil {
						return err
					}
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
					if rec.Agent.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED {
						rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
					}
					rec.Agent.BlockedReason = "awaiting_human"

				case nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED:
					// 异常终结立即撤销暂存确认，严禁推进 acknowledged_coverage，落 BLOCKED(redelivery_pending)。
					if err := rollbackStagedAcksTx(ctx, tx, agentID, now); err != nil {
						return err
					}
					rec.ActiveDeliveryID = ""
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
					rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
					rec.Agent.BlockedReason = "redelivery_pending"

				default:
					if err := rollbackStagedAcksTx(ctx, tx, agentID, now); err != nil {
						return err
					}
					rec.ActiveDeliveryID = ""
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
					rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
					label := closeReasonBlockedLabel(fact.CloseReason)
					if closedErrDetail != "" {
						rec.Agent.BlockedReason = label + ": " + closedErrDetail
					} else {
						rec.Agent.BlockedReason = label
					}
				}
			}

		case spi.FactNativeRequestPending:
			if fact.PendingRequest == nil || fact.PendingRequest.RequestKey == nil {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "FactNativeRequestPending 缺少 PendingRequest/RequestKey")
			}
			reqCopy := *fact.PendingRequest
			if reqCopy.CreatedAt.IsZero() {
				reqCopy.CreatedAt = now
			}
			if reqCopy.ExpiresAt.IsZero() {
				reqCopy.ExpiresAt = now.Add(DefaultPendingRequestTTL)
			}
			cardID := r.resolvePendingCardID(reqCopy.RequestKey)
			if err := savePendingRequestTx(ctx, tx, agentID, cardID, reqCopy); err != nil {
				return err
			}
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			kind := reqCopy.Kind
			if kind == nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED {
				kind = nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
			}
			rec.Agent.BlockedKind = kind
			rec.Agent.BlockedReason = "awaiting_human"
			pendingToReport = &reqCopy

		case spi.FactGap:
			// holder 下行环溢出：立即进入 BLOCKED(turn_state_unknown)，封锁 SubmitTurn 与 Steer。
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			rec.Agent.BlockedReason = "turn_state_unknown"

		case spi.FactProcExited:
			rec.Agent.TurnOpen = false
			rec.CurrentTurnID = ""
			rec.ActiveDeliveryID = ""
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
			rec.Agent.QuiesceState = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
			rec.LiveChildPIDs = nil
			stopLocked := preStopped || isStopLockedReason(rec.Agent.GetBlockedReason())
			if !stopLocked {
				// 非急停退出落 DEAD 时清除陈旧 redelivery_pending / awaiting_human 等阻塞状态。
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
			}
			exitCardState := nervv1.CardState_CARD_STATE_STALE
			if stopLocked {
				exitCardState = nervv1.CardState_CARD_STATE_CANCELLED
			}
			closedPendingReqs, err = clearPendingRequestsForAgentTx(ctx, tx, agentID, exitCardState, "agent process exited", now)
			if err != nil {
				return err
			}
			procExited = true

		case spi.FactForeignInputDetected:
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED
			rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			rec.Agent.BlockedReason = "foreign_input_detected"

		case spi.FactProcessGroupStatus:
			// 仅更新正交 quiescent 谓词与活跃子进程列表，绝不改动 turn_open 或阻断 SubmitTurn。
			if fact.Quiesce != nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED {
				rec.Agent.QuiesceState = fact.Quiesce
			}
			rec.LiveChildPIDs = append([]int32(nil), fact.LiveChildPIDs...)
		}

		nextState = rec.Agent.GetRuntimeState()
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err != nil || skipped {
		return err
	}

	if len(closedPendingReqs) > 0 {
		r.NotifyPendingRequestClosed(ctx, closedPendingReqs)
	}
	r.cacheAgentSurfaceMeta(agentID, ownerID, swarmID)
	if openedTurnID != "" {
		r.onTurnOpenedTrack(agentID, openedTurnID)
		r.actMu.Lock()
		agg := r.ensureActivityAggLocked(agentID)
		agg.turnID = openedTurnID
		r.actMu.Unlock()
		_ = r.RecordActivity(ctx, agentID, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			TurnId:          openedTurnID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START,
			Title:           "开始回合",
			Summary:         fmt.Sprintf("回合 %s 已启动", openedTurnID),
			Status:          "running",
			CreatedAtUnixNs: now.UnixNano(),
		})
	}
	if procExited {
		r.clearAgentTurnTracks(agentID)
		exitStatus := "ok"
		if fact.ExitCode != 0 || fact.SignalName != "" {
			exitStatus = "error"
		}
		r.flushAndRecordActivities(ctx, agentID, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_STATE_CHANGE,
			Title:           "进程退出",
			Summary:         fmt.Sprintf("受管进程已退出 (exit=%d, signal=%s)", fact.ExitCode, fact.SignalName),
			Status:          exitStatus,
			CreatedAtUnixNs: now.UnixNano(),
		})
	}
	r.emitState(agentID, nextState)
	if fact.Kind == spi.FactGap {
		r.emitSurfaceChunk(ctx, agentID, "", "transient_gap", nil, true, fact.ObservedAt)
		reason := "holder 事件流缺口"
		if fact.Gap != nil && strings.TrimSpace(fact.Gap.GetReason()) != "" {
			reason = fact.Gap.GetReason()
		}
		r.flushAndRecordActivities(ctx, agentID, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR,
			Title:           "事件流缺口",
			Summary:         truncateActivityUTF8(reason, 240),
			Detail:          reason,
			Status:          "error",
			CreatedAtUnixNs: now.UnixNano(),
		})
	}
	if fact.Kind == spi.FactForeignInputDetected {
		r.flushAndRecordActivities(ctx, agentID, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_STATE_CHANGE,
			Title:           "检测到外部输入",
			Summary:         "外部终端直接输入，会话已挂起（SUSPENDED）",
			Status:          "aborted",
			CreatedAtUnixNs: now.UnixNano(),
		})
	}
	if pendingToReport != nil {
		title := "等待权限审批"
		if pendingToReport.Kind == nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
			title = "等待人工提问"
		}
		r.flushAndRecordActivities(ctx, agentID, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			TurnId:          string(fact.TurnID),
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_STATE_CHANGE,
			Title:           title,
			Summary:         truncateActivityUTF8(pendingToReport.Summary, 240),
			Detail:          pendingToReport.Summary,
			Status:          "running",
			CreatedAtUnixNs: now.UnixNano(),
		})
	}
	if turnClosedFresh {
		var extras []*nervv1alpha1.AgentActivityItem
		isCompleted := closedReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
		isFailure := !isCompleted &&
			closedReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN &&
			closedReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNSPECIFIED
		suppressErrorAndAutoReply := closedByStop || closedByCancel
		endStatus := "ok"
		if closedReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED || closedByStop {
			endStatus = "aborted"
		} else if isFailure {
			endStatus = "error"
		}
		if !suppressErrorAndAutoReply && (isFailure || closedErrDetail != "") {
			errSummary := closedErrDetail
			if errSummary == "" {
				errSummary = closeReasonBlockedLabel(closedReason)
			}
			extras = append(extras, &nervv1alpha1.AgentActivityItem{
				AgentId:         agentID,
				TurnId:          closedTurnID,
				Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR,
				Title:           "回合异常 (" + closeReasonBlockedLabel(closedReason) + ")",
				Summary:         truncateActivityUTF8(errSummary, 240),
				Detail:          errSummary,
				Status:          "error",
				CreatedAtUnixNs: now.UnixNano(),
			})
		}
		extras = append(extras, &nervv1alpha1.AgentActivityItem{
			AgentId:         agentID,
			TurnId:          closedTurnID,
			Kind:            nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END,
			Title:           "回合结束",
			Summary:         fmt.Sprintf("回合 %s 已结束 (%s)", closedTurnID, closedReason.String()),
			Status:          endStatus,
			CreatedAtUnixNs: now.UnixNano(),
		})
		r.flushAndRecordActivities(ctx, agentID, extras...)
		r.actMu.Lock()
		if agg := r.actAgg[agentID]; agg != nil {
			agg.recordedDispatchTask = false
		}
		r.actMu.Unlock()

		target, assistantText, posted, parked := r.finishTurnTrack(agentID, closedTurnID)
		scopeRef := target.scopeRef
		if scopeRef == "" && !target.controlOnly && !target.ambiguous && swarmID != "" && r.authorityID != "" {
			scopeRef = fmt.Sprintf("board://%s/%s/1", r.authorityID, swarmID)
		}
		// 主动取消、急停、已显式回板、已主动 swarm_park 静默或混合多作用域目标不唯一时，抑制 auto_reply。
		if scopeRef != "" && !posted && !target.ambiguous && !suppressErrorAndAutoReply {
			if (isCompleted && !parked && strings.TrimSpace(assistantText) != "") || isFailure {
				delID := target.deliveryID
				if delID == "" {
					delID = closedDeliveryID
				}
				r.emitTurnAutoReply(ctx, TurnAutoReply{
					AgentID:       agentID,
					OwnerID:       ownerID,
					NodeID:        nodeID,
					SwarmID:       swarmID,
					InstanceID:    instanceID,
					RunEpoch:      runEpoch,
					DeliveryID:    delID,
					TurnID:        closedTurnID,
					ScopeRef:      scopeRef,
					Channel:       target.channel,
					TriggerFrom:   target.triggerFrom,
					CloseReason:   closedReason,
					ErrorDetail:   closedErrDetail,
					AssistantText: assistantText,
					PostedByTool:  posted,
				})
			}
		}
	}
	if pendingToReport != nil && r.onPendingNativeRequest != nil {
		r.onPendingNativeRequest(ctx, agentID, *pendingToReport)
	}
	if shouldDispatch {
		return r.TryDispatchPending(ctx, agentID)
	}
	return nil
}

// TryDispatchPending 在满足全部出站栅栏（!turn_open、非排他态、无 STOP、无活跃同 Owner draft_wait、联锁放行）时，
// 原子占有排他 SUBMITTING(delivery_id) 并出站调用 M5 SubmitTurn。
func (r *Runner) TryDispatchPending(ctx context.Context, agentID string) error {
	// P0-04：在任何查库或排队操作之前立即绑定准入控制代次！
	capturedCtrlGen := r.store.ControlGeneration()
	if r.store.AdmissionClosed() {
		return localstore.ErrAdmissionClosed
	}

	// Step 1: 读取 Agent 与匹配待件，先做无副作用栅栏检查（STOP / draft_wait / interlock）。
	var rec *AgentRecord
	var pending []inboxRow
	var queriedPending bool
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		if rec.Agent.GetTurnOpen() {
			return nil
		}
		if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			return nil
		}
		if rec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED {
			return nil
		}
		queriedPending = true
		pending, err = queryPendingInboxTx(ctx, tx, agentID, rec.Watches, rec.MentionsOnly, false, rec.Agent.GetSwarmId())
		return err
	})
	if err != nil || rec == nil {
		return err
	}
	if len(pending) == 0 {
		if queriedPending {
			r.drafts.ClearDeferral(rec.Agent.GetOwnerId(), agentID, "")
		}
		return nil
	}

	// 核验本地持久 STOP 锁（node / swarm / agent 任一命中即封锁出站）。
	stopped, stopEpoch, reason, err := r.checkStopped(ctx, rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), agentID)
	if err != nil {
		return err
	}
	if stopped {
		return r.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED, fmt.Sprintf("stop_locked(epoch=%d:%s)", stopEpoch, reason))
	}

	// 控制帧绕过 draft_wait；非控制帧将 60s 非续期硬上限绑定到最早受阻待件（pending[0].ID），
	// 防止多个重叠作用域客户端交错续租或回调重入无限推迟投递（#242-1）。
	hasControl := false
	for _, p := range pending {
		if p.IsControl {
			hasControl = true
			break
		}
	}
	if !hasControl {
		earliestID := pending[0].ID
		earliestKey := fmt.Sprintf("inbox:%d", earliestID)
		if deferNow, _ := r.drafts.ShouldDeferForPending(rec.Agent.GetOwnerId(), pending[0].ScopeRef, agentID, earliestKey, earliestID); deferNow {
			return nil
		}
	}

	// Layer A 每 Agent 本地时间窗回路联锁检查（控制帧豁免）。
	if !hasControl {
		ilKey := interlock.Key{
			OwnerID: rec.Agent.GetOwnerId(),
			NodeID:  rec.Agent.GetNodeId(),
			AgentID: agentID,
		}
		dec := r.interlock.Allow(ilKey, 1)
		if !dec.Allowed {
			return r.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_LOOP_INTERLOCK, fmt.Sprintf("loop_interlock: %s (aggregated=%d)", dec.Reason, dec.AggregatedCount))
		}
	}

	// Step 2: 在单事务内原子占有排他 SUBMITTING 态与唯一 delivery_id（绑定严格单调 wait_generation 与入口控制代次）。
	var deliveryID string
	var opKey *nervv1.OpKey
	var batchFrame *nervv1.DeliveryFrame
	var batchTarget turnTarget
	var batchIDs []int64
	var handle spi.Handle
	var driverName string
	var agentNodeID, agentSwarmID string
	var emptiedInTx bool
	now := r.now()

	err = r.scoped.InTxWithControlGen(ctx, capturedCtrlGen, func(tx *localstore.ScopedTx) error {
		cur, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		// 事务内复核双谓词与排他态，防并发双发。
		if cur.Agent.GetTurnOpen() || cur.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			return nil
		}
		pendingNow, err := queryPendingInboxTx(ctx, tx, agentID, cur.Watches, cur.MentionsOnly, false, cur.Agent.GetSwarmId())
		if err != nil {
			return err
		}
		if len(pendingNow) == 0 {
			emptiedInTx = true
			return nil
		}

		// 若该 wait_generation 已分配过唤醒意图，递增 wait_generation 确保严格单调且永不复用旧唤醒。
		cur.WaitGeneration++
		waitGen := cur.WaitGeneration
		deliveryID = fmt.Sprintf("del-%s-%d-%d", cur.Agent.GetInstanceId(), cur.Agent.GetRunEpoch(), waitGen)
		opKey = &nervv1.OpKey{
			Issuer:      r.authorityID,
			SubjectId:   agentID,
			TargetScope: fmt.Sprintf("agent:%s", agentID),
			OpId:        deliveryID,
		}
		if err := insertWakeIntentTx(ctx, tx, WakeIntentRecord{
			DeliveryID:     deliveryID,
			AgentID:        agentID,
			InstanceID:     cur.Agent.GetInstanceId(),
			RunEpoch:       cur.Agent.GetRunEpoch(),
			WaitGeneration: waitGen,
			OpKey:          opKey,
			Status:         "SUBMITTING",
		}, now); err != nil {
			return err
		}

		for _, row := range pendingNow {
			batchIDs = append(batchIDs, row.ID)
		}
		batchFrame = coalesceDeliveryBatch(pendingNow, deliveryID)
		batchTarget = extractBatchTarget(pendingNow, deliveryID, cur.Agent.GetSwarmId(), r.authorityID)
		if err := markDeliveryBatchTx(ctx, tx, agentID, batchIDs, deliveryID, StageOffered, now); err != nil {
			return err
		}

		cur.ActiveDeliveryID = deliveryID
		cur.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING
		handle = cur.Handle
		driverName = cur.DriverName
		agentNodeID = cur.Agent.GetNodeId()
		agentSwarmID = cur.Agent.GetSwarmId()
		return saveAgentTx(ctx, tx, cur, now)
	})
	if err != nil {
		return err
	}
	if emptiedInTx {
		r.drafts.ClearDeferral(rec.Agent.GetOwnerId(), agentID, "")
		return nil
	}
	if deliveryID == "" {
		return nil
	}
	var maxBatchID int64
	for _, id := range batchIDs {
		if id > maxBatchID {
			maxBatchID = id
		}
	}
	r.drafts.ClearDeferralUpToInboxID(rec.Agent.GetOwnerId(), agentID, maxBatchID)

	r.emitState(agentID, nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING)

	// Step 2.5 (P0-05 + P0-04 根治): 先解析驱动，再进入与 STOP 共享串行边界的授权栅栏内核验：
	//   - 本地准入未关且持久化 control_gen 未漂移
	//   - Node/Swarm/Agent 三级 STOP 锁与恢复对账地板均放行
	//   - 该 deliveryID 对应的 WakeIntent 仍为 SUBMITTING（未被 STOP 作废为 DISCARDED）
	// 任一失配立即中止，绝不触碰外部驱动 SubmitTurn！
	driver, err := r.resolveDriver(driverName)
	if err != nil {
		return r.handleSubmitOutcome(ctx, agentID, deliveryID, batchIDs, opKey, unknownResult(opKey, err.Error()))
	}
	opCtx, launch, authErr := r.BeginOutboundLaunch(ctx, agentNodeID, agentSwarmID, agentID, capturedCtrlGen, deliveryID)
	if authErr != nil {
		return nil
	}
	defer r.EndOutboundLaunch(launch)

	// 在调用驱动 SubmitTurn 之前登记本轮投递目标并记录入站任务活动，避免子进程抢先回板或发块丢失上下文。
	r.recordDispatchTarget(agentID, batchTarget)
	r.recordDispatchTaskActivity(ctx, agentID, batchTarget, batchFrame)

	// Step 3: 在事务外经可被 STOP 取消的 opCtx 调用 M5 SubmitTurn（严禁在 SQLite 事务内阻塞等待管道/网络 I/O）。
	res, callErr := driver.SubmitTurn(opCtx, handle, opKey, batchFrame)
	if launch.Stopped() && res != nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		cCtx, cCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = driver.CancelTurn(cCtx, handle, &nervv1.OpKey{
			Issuer:      opKey.GetIssuer(),
			SubjectId:   opKey.GetSubjectId(),
			TargetScope: opKey.GetTargetScope(),
			OpId:        opKey.GetOpId() + ":stop-cancel",
		}, "")
		cCancel()
	}
	if callErr != nil || res == nil {
		reason := "submit_turn transport error"
		if callErr != nil {
			reason = callErr.Error()
		}
		return r.handleSubmitOutcome(ctx, agentID, deliveryID, batchIDs, opKey, unknownResult(opKey, reason))
	}
	return r.handleSubmitOutcome(ctx, agentID, deliveryID, batchIDs, opKey, res)
}

func (r *Runner) handleSubmitOutcome(ctx context.Context, agentID, deliveryID string, batchIDs []int64, opKey *nervv1.OpKey, res *nervv1.OpResult) error {
	now := r.now()
	var nextState nervv1.RuntimeState
	var emit bool

	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		rec, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		if err := saveOpResultTx(ctx, tx, opKey, agentID, "submit_turn", deliveryID, res, now); err != nil {
			return err
		}

		// P0-05 迟到回包 CAS 保护：若 STOP 或权威已将该 WakeIntent 作废（status != 'SUBMITTING'），
		// 严禁将 discarded_by_authority 的收件箱覆写回 driver_accepted，亦严禁覆盖 stop_locked/DEAD 状态！
		intentStatus, found, err := getWakeIntentStatusTx(ctx, tx, deliveryID)
		if err != nil {
			return err
		}
		if !found || intentStatus != "SUBMITTING" {
			return nil
		}

		switch res.GetStatus() {
		case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
			if err := markDeliveryBatchTx(ctx, tx, agentID, batchIDs, deliveryID, StageDriverAccepted, now); err != nil {
				return err
			}
			// 维持排他 SUBMITTING 直到 M5 发射 FactTurnOpened（若 FactTurnOpened 已提前切 WORKING 则保留）。
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING {
				nextState = nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING
			} else {
				nextState = rec.Agent.GetRuntimeState()
			}

		case nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:
			_ = updateWakeIntentStatusTx(ctx, tx, deliveryID, "DISCARDED", now)
			rec.ActiveDeliveryID = ""
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING {
				rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
			}
			nextState = rec.Agent.GetRuntimeState()
			r.clearPendingDispatch(agentID, deliveryID)

		default:
			// UNKNOWN 严禁盲重发：立即切排他 RECONCILING 等待 Lookup/ListPending 核实。
			_ = updateWakeIntentStatusTx(ctx, tx, deliveryID, "UNKNOWN", now)
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_RECONCILING
			nextState = nervv1.RuntimeState_RUNTIME_STATE_RECONCILING
		}
		emit = true
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err != nil {
		return err
	}
	if emit {
		r.emitState(agentID, nextState)
	}
	return nil
}

// RetryRedelivery 针对 BLOCKED(redelivery_pending) 执行受控有界重投（默认硬上限 1 次，超限交人类核查）。
func (r *Runner) RetryRedelivery(ctx context.Context, agentID string) (*nervv1.OpResult, error) {
	now := r.now()
	var canRetry bool
	var rec *AgentRecord
	err := r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED || rec.Agent.GetBlockedReason() != "redelivery_pending" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "Agent 当前不处于 BLOCKED(redelivery_pending)")
		}
		if rec.RedeliveryCount >= r.maxAutoRedeliveries {
			canRetry = false
			return nil
		}
		rec.RedeliveryCount++
		rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
		rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
		rec.Agent.BlockedReason = ""
		canRetry = true
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err != nil {
		return nil, err
	}

	opKey := &nervv1.OpKey{
		Issuer:      r.authorityID,
		SubjectId:   agentID,
		TargetScope: fmt.Sprintf("agent:%s", agentID),
		OpId:        fmt.Sprintf("redeliver-%s-%d", agentID, rec.RedeliveryCount),
	}
	if !canRetry {
		return rejectedResult(opKey, nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, fmt.Sprintf("已达默认重投上限 %d 次，需人类核查", r.maxAutoRedeliveries)), nil
	}
	r.emitState(agentID, nervv1.RuntimeState_RUNTIME_STATE_WAITING)
	if err := r.TryDispatchPending(ctx, agentID); err != nil {
		return nil, err
	}
	return acceptedResult(opKey, r.authorityID, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, rec.ActiveDeliveryID), nil
}

// CancelTurn 显式取消在途回合；挂权限卡期间严禁被审批队列阻塞死锁。
func (r *Runner) CancelTurn(ctx context.Context, key *nervv1.OpKey, agentID string, turnID spi.TurnID) (*nervv1.OpResult, error) {
	return r.cancelTurnInternal(ctx, key, agentID, "", 0, 0, turnID)
}

// CancelTurnForInstance 严格校验当前实例 (instanceID, runEpoch, controlRev) 后取消在途回合（P0-05）。
func (r *Runner) CancelTurnForInstance(ctx context.Context, key *nervv1.OpKey, agentID, expectedInstID string, expectedRunEpoch, expectedControlRev uint64, turnID spi.TurnID) (*nervv1.OpResult, error) {
	return r.cancelTurnInternal(ctx, key, agentID, expectedInstID, expectedRunEpoch, expectedControlRev, turnID)
}

func (r *Runner) cancelTurnInternal(ctx context.Context, key *nervv1.OpKey, agentID, expectedInstID string, expectedRunEpoch, expectedControlRev uint64, turnID spi.TurnID) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	rec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if err := verifyAgentInstanceMatch(rec, expectedInstID, expectedRunEpoch, expectedControlRev); err != nil {
		return rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}
	curTag := agentInstanceTag(rec)
	if existing, cachedAgentID, cachedKind, cachedTag, found, err := r.LookupEntry(ctx, key); err == nil && found && existing != nil {
		if cachedKind != "cancel_turn" || (cachedAgentID != "" && cachedAgentID != agentID) || cachedTag == "" || cachedTag != curTag {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "CancelTurn OpKey 已绑定不同操作/实例（kind=%q agent=%q tag=%q），与当前实例 %s 冲突", cachedKind, cachedAgentID, cachedTag, curTag)
			return rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		return existing, nil
	}

	if turnID == "" {
		turnID = spi.TurnID(rec.CurrentTurnID)
	}
	driver, err := r.resolveDriver(rec.DriverName)
	if err != nil {
		return nil, err
	}

	// 在调用驱动 CancelTurn 前登记主动取消标记，避免异步 FactTurnClosed(ABORTED) 先到而误落 redelivery_pending。
	r.markTurnCancelled(agentID, string(turnID))

	// 直接走非阻塞控制通道取消，绝不等待任何挂起的权限卡。
	res, callErr := driver.CancelTurn(ctx, rec.Handle, key, turnID)
	if callErr != nil {
		r.unmarkTurnCancelled(agentID, string(turnID))
		return nil, callErr
	}
	if res == nil {
		res = unknownResult(key, "driver.CancelTurn returned nil result")
	}
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		r.unmarkTurnCancelled(agentID, string(turnID))
	}
	now := r.now()
	var closedPending []PendingRequestClosure
	if err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		if err := saveOpResultTx(ctx, tx, key, agentID, "cancel_turn", curTag, res, now); err != nil {
			return err
		}
		if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			var cErr error
			closedPending, cErr = clearPendingRequestsForAgentTx(ctx, tx, agentID, nervv1.CardState_CARD_STATE_CANCELLED, "turn cancelled", now)
			if cErr != nil {
				return cErr
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(closedPending) > 0 {
		r.NotifyPendingRequestClosed(ctx, closedPending)
	}
	return res, nil
}

// Steer 执行回合中途原生转向；严格执行 STOP、trust_tier、draft_wait、联锁检查，不支持原生转向的驱动诚实返 REJECTED。
func (r *Runner) Steer(ctx context.Context, key *nervv1.OpKey, agentID string, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	// P0-04：在任何可能阻塞的查库之前立即绑定入口控制代次，跨关闸恢复周期旧排队 Steer 必失效！
	ctrlGen := r.store.ControlGeneration()

	rec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	curTag := agentInstanceTag(rec)
	if existing, cachedAgentID, cachedKind, cachedTag, found, err := r.LookupEntry(ctx, key); err == nil && found && existing != nil {
		if cachedKind != "steer" || (cachedAgentID != "" && cachedAgentID != agentID) || cachedTag == "" || cachedTag != curTag {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "Steer OpKey 已绑定不同操作/实例（kind=%q agent=%q tag=%q），与当前实例 %s 冲突", cachedKind, cachedAgentID, cachedTag, curTag)
			return rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		return existing, nil
	}
	if err := ValidateFrameAdmission(rec.Agent, frame); err != nil {
		return rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}
	// BLOCKED(turn_state_unknown) 封锁一切 Steer。
	if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED && rec.Agent.GetBlockedReason() == "turn_state_unknown" {
		res := rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Agent 处于 BLOCKED(turn_state_unknown)，封锁 Steer")
		return res, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", res.GetReason())
	}

	// 检查准入开放、控制代次与三级 STOP 锁（P0-04 + P0-05）。
	if err := r.AuthorizeOutboundLaunch(ctx, rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), agentID, ctrlGen, ""); err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
		}
		return rejectedResult(key, code, err.Error()), err
	}

	// 非控制帧受同 Owner draft_wait 避让与 Layer A 回路联锁约束。
	if !IsControlFrame(frame) {
		steerKey := "steer:" + CanonicalOpKey(key)
		if deferNow, remMs := r.drafts.ShouldDeferForPending(rec.Agent.GetOwnerId(), FrameScopeRef(frame), agentID, steerKey, 0); deferNow {
			res := rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_LOCAL_QUEUED, fmt.Sprintf("命中同 Owner draft_wait 避让（剩余 %dms）", remMs))
			return res, nil
		}
		r.drafts.ClearDeferral(rec.Agent.GetOwnerId(), agentID, steerKey)
		dec := r.interlock.Allow(interlock.Key{
			OwnerID: rec.Agent.GetOwnerId(),
			NodeID:  rec.Agent.GetNodeId(),
			AgentID: agentID,
		}, 1)
		if !dec.Allowed {
			_ = r.UpdateAgentBlockState(ctx, agentID, nervv1.RuntimeState_RUNTIME_STATE_BLOCKED, nervv1.BlockedKind_BLOCKED_KIND_LOOP_INTERLOCK, dec.Reason)
			return rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, dec.Reason), nil
		}
	}

	driver, err := r.resolveDriver(rec.DriverName)
	if err != nil {
		return nil, err
	}
	// 先解析驱动再过最终串行起发栅栏，拦截排队及解析期间发生的关闸或 STOP（P0-04 + P0-05）。
	opCtx, launch, err := r.BeginOutboundLaunch(ctx, rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), agentID, ctrlGen, "")
	if err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED
		}
		return rejectedResult(key, code, err.Error()), err
	}
	defer r.EndOutboundLaunch(launch)

	res, callErr := driver.Steer(opCtx, rec.Handle, key, spi.SteerPayload{
		TurnID: spi.TurnID(rec.CurrentTurnID),
		Frame:  frame,
	})
	if callErr != nil {
		return nil, callErr
	}
	if err := r.persistOpResult(ctx, key, agentID, "steer", curTag, res); err != nil {
		return nil, err
	}
	return res, nil
}

// UpdateDraft 处理按键驱动的 draft_wait 租约（自动解析目标 Agent 归属 Owner；未找到时回退默认空 Owner）。
func (r *Runner) UpdateDraft(ctx context.Context, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error) {
	if req == nil || req.GetClientId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateDraftRequest 缺少 client_id")
	}
	ownerID := ""
	if req.GetTargetAgentId() != "" {
		if rec, err := r.GetAgent(ctx, req.GetTargetAgentId()); err == nil {
			ownerID = rec.Agent.GetOwnerId()
		}
	}
	return r.UpdateDraftForOwner(ctx, ownerID, req)
}

// UpdateDraftForOwner 以显式鉴权 Owner 更新同 Owner 的按键驱动 draft_wait 状态（绝不阻塞其他 Owner）。
func (r *Runner) UpdateDraftForOwner(ctx context.Context, ownerID string, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error) {
	if req == nil || req.GetClientId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateDraftRequest 缺少 client_id")
	}
	st := r.drafts.Update(ownerID, req)
	// 当客户端显式清空草稿态时，立即尝试释放被暂缓的待件。
	if !req.GetActive() && req.GetTargetAgentId() != "" {
		_ = r.TryDispatchPending(ctx, req.GetTargetAgentId())
	}
	return st, nil
}

// FlushExpiredDrafts 主动扫描并释放已到达 60 秒非续期硬上限的草稿租约。
func (r *Runner) FlushExpiredDrafts(ctx context.Context) error {
	released := r.drafts.FlushExpired()
	for _, agentID := range released {
		if err := r.TryDispatchPending(ctx, agentID); err != nil {
			return err
		}
	}
	return nil
}

// Explain 输出 nervctl agent explain --json 完整 5 组白盒诊断证据链（Doc 02 §5.3）。
func (r *Runner) Explain(ctx context.Context, agentID string) (*nervv1.AgentExplanation, error) {
	var rec *AgentRecord
	var coverages []*nervv1.CoverageView
	var pendingEventRefs []*nervv1.EventRef
	var pendingOpKeys []*nervv1.OpKey
	var pendingReqs []*nervv1.RequestKey
	var pendingCardIDs []string

	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		coverages, err = listCoveragesTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		pendingInbox, err := queryPendingInboxTx(ctx, tx, agentID, rec.Watches, rec.MentionsOnly, true, rec.Agent.GetSwarmId())
		if err != nil {
			return err
		}
		for _, item := range pendingInbox {
			if item.Frame.GetEventRef() != nil {
				pendingEventRefs = append(pendingEventRefs, item.Frame.GetEventRef())
			}
		}
		wakes, err := listPendingWakeIntentsTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		for _, w := range wakes {
			pendingOpKeys = append(pendingOpKeys, w.OpKey)
		}
		pendingReqs, pendingCardIDs, err = listPendingRequestsTx(ctx, tx, agentID)
		return err
	})
	if err != nil {
		return nil, err
	}

	_, stopEpoch, _, _ := r.checkStopped(ctx, rec.Agent.GetNodeId(), rec.Agent.GetSwarmId(), agentID)
	if rec.Agent.GetStopEpoch() > stopEpoch {
		stopEpoch = rec.Agent.GetStopEpoch()
	}
	draftActive, draftRemMs := r.drafts.Status(rec.Agent.GetOwnerId(), agentID)
	remWakeups := r.interlock.Remaining(interlock.Key{
		OwnerID: rec.Agent.GetOwnerId(),
		NodeID:  rec.Agent.GetNodeId(),
		AgentID: agentID,
	})

	r.probeMu.RLock()
	capEvidence := r.probeCache[rec.DriverName]
	r.probeMu.RUnlock()

	holderVersion := rec.HolderVersion
	holderDraining := rec.HolderDraining
	pgid := rec.PGID
	liveChildPIDs := append([]int32(nil), rec.LiveChildPIDs...)

	// 针对运行中实例实时补齐 holder 版本/PGID/存活子进程与驱动能力探测缓存，消除 ExplainAgent 空字段。
	if rec.DriverName != "" {
		if drv, dErr := r.resolveDriver(rec.DriverName); dErr == nil {
			if rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				if inspector, ok := drv.(spi.HolderInspector); ok {
					iCtx, iCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
					if info, iErr := inspector.InspectHolder(iCtx, rec.Handle); iErr == nil {
						if info.HolderVersion != "" {
							holderVersion = info.HolderVersion
						}
						if info.HolderDraining {
							holderDraining = true
						}
						if info.ProcessGroupID > 0 {
							pgid = info.ProcessGroupID
						}
						if len(info.LiveChildPIDs) > 0 {
							liveChildPIDs = append([]int32(nil), info.LiveChildPIDs...)
						}
					}
					iCancel()
				}
			}
			if capEvidence == nil {
				pCtx, pCancel := context.WithTimeout(ctx, 2*time.Second)
				if probed, pErr := drv.Probe(pCtx, spi.ProbeSpec{}); pErr == nil && probed != nil {
					capEvidence = probed
					r.CacheProbeEvidence(rec.DriverName, probed)
				}
				pCancel()
			}
		}
	}

	return &nervv1.AgentExplanation{
		AgentId:                rec.Agent.GetAgentId(),
		SwarmId:                rec.Agent.GetSwarmId(),
		NodeId:                 rec.Agent.GetNodeId(),
		InstanceId:             rec.Agent.GetInstanceId(),
		RunEpoch:               rec.Agent.GetRunEpoch(),
		Ownership:              rec.Agent.GetOwnership(),
		HolderVersion:          holderVersion,
		HolderDraining:         holderDraining,
		ControlRev:             rec.Handle.ControlRev,
		ConnEpoch:              rec.Handle.ConnEpoch,
		ProcessGroupId:         pgid,
		LiveChildPids:          liveChildPIDs,
		CapabilityEvidence:     capEvidence,
		RuntimeState:           rec.Agent.GetRuntimeState(),
		TurnOpen:               rec.Agent.GetTurnOpen(),
		QuiesceState:           rec.Agent.GetQuiesceState(),
		WaitGeneration:         rec.WaitGeneration,
		StopEpoch:              stopEpoch,
		DraftWaitActive:        draftActive,
		DraftWaitRemainingMs:   draftRemMs,
		LastTurnCloseReason:    rec.LastTurnCloseReason,
		BlockedKind:            rec.Agent.GetBlockedKind(),
		BlockedReason:          rec.Agent.GetBlockedReason(),
		Coverages:              coverages,
		PendingEventRefs:       pendingEventRefs,
		PendingOpKeys:          pendingOpKeys,
		TrustTier:              rec.Agent.GetTrustTier(),
		Role:                   rec.Agent.GetRole(),
		PromptMode:             rec.Agent.GetPromptMode(),
		BaselineRev:            rec.Agent.GetBaselineRev(),
		McpEndpointPath:        rec.McpEndpointPath,
		ToolsListSha256:        rec.ToolsListSHA256,
		RemainingWindowWakeups: remWakeups,
		PendingNativeRequests:  pendingReqs,
		PendingCardIds:         pendingCardIDs,
	}, nil
}

// KillAgent 按进程所有权规则关闭 Agent（Adopted/Bridged 严禁 TerminateOwned，仅允许 Detach）。
func (r *Runner) KillAgent(ctx context.Context, key *nervv1.OpKey, agentID string, mode spi.CloseMode) (*nervv1.OpResult, error) {
	return r.killAgentInternal(ctx, key, agentID, "", 0, 0, mode)
}

// KillAgentForInstance 严格绑定目标实例 (instanceID, runEpoch, controlRev) 执行关闭，
// 在查缓存、发信号与状态回写三阶段均核验实例一致性；未获确证退出（如 UNKNOWN/残留 PID/非 L4）绝不标 DEAD 或停事实泵（P0-05）。
func (r *Runner) KillAgentForInstance(ctx context.Context, key *nervv1.OpKey, agentID, expectedInstID string, expectedRunEpoch, expectedControlRev uint64, mode spi.CloseMode) (*nervv1.OpResult, error) {
	return r.killAgentInternal(ctx, key, agentID, expectedInstID, expectedRunEpoch, expectedControlRev, mode)
}

func (r *Runner) killAgentInternal(ctx context.Context, key *nervv1.OpKey, agentID, expectedInstID string, expectedRunEpoch, expectedControlRev uint64, mode spi.CloseMode) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	rec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	if err := verifyAgentInstanceMatch(rec, expectedInstID, expectedRunEpoch, expectedControlRev); err != nil {
		return rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}
	if mode == "" {
		if rec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			mode = spi.CloseTerminateOwned
		} else {
			mode = spi.CloseDetach
		}
	}
	curTag := agentInstanceTag(rec)
	wantCloseTag := closeOpTag(rec, mode)
	if existing, cachedAgentID, cachedKind, cachedTag, found, err := r.LookupEntry(ctx, key); err == nil && found && existing != nil {
		if cachedKind != "close" || (cachedAgentID != "" && cachedAgentID != agentID) || cachedTag == "" || cachedTag != wantCloseTag {
			conflictErr := spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "Close OpKey 已绑定不同操作/实例（kind=%q agent=%q tag=%q），与当前关闭目标 %s 冲突", cachedKind, cachedAgentID, cachedTag, wantCloseTag)
			return rejectedResult(key, spi.ErrorCodeOf(conflictErr), conflictErr.Error()), conflictErr
		}
		return existing, nil
	}
	if mode == spi.CloseTerminateOwned && rec.Agent.GetOwnership() != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		err := spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "非 Spawned 会话（%v）严禁 TerminateOwned，仅允许 Detach", rec.Agent.GetOwnership())
		return rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}

	driver, err := r.resolveDriver(rec.DriverName)
	if err != nil {
		return nil, err
	}
	res, err := driver.Close(ctx, rec.Handle, key, mode)
	if err != nil {
		return nil, err
	}
	if res == nil {
		res = unknownResult(key, "driver.Close returned nil result")
	}

	confirmed, remainingPIDs := isCloseConfirmed(key, mode, res)
	now := r.now()
	nextState := nervv1.RuntimeState_RUNTIME_STATE_DEAD
	if mode == spi.CloseDetach {
		nextState = nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED
	}
	var shouldStopPump, shouldEmit bool
	var closedPending []PendingRequestClosure
	if err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		if err := saveOpResultTx(ctx, tx, key, agentID, "close", wantCloseTag, res, now); err != nil {
			return err
		}
		cur, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		// 仅当实例代次未发生切换时才更新运行态，绝不污染并发重启后的新实例。
		if agentInstanceTag(cur) != curTag {
			return nil
		}
		if confirmed {
			cur.Agent.TurnOpen = false
			cur.CurrentTurnID = ""
			cur.ActiveDeliveryID = ""
			cur.Agent.RuntimeState = nextState
			cur.LiveChildPIDs = nil
			if nextState == nervv1.RuntimeState_RUNTIME_STATE_DEAD && !isStopLockedReason(cur.Agent.GetBlockedReason()) {
				// 非急停终止落 DEAD 时清除陈旧 redelivery_pending / awaiting_human 等阻塞状态。
				cur.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				cur.Agent.BlockedReason = ""
			}
			closeCardState := nervv1.CardState_CARD_STATE_CANCELLED
			if mode == spi.CloseDetach {
				closeCardState = nervv1.CardState_CARD_STATE_STALE
			}
			closedPending, err = clearPendingRequestsForAgentTx(ctx, tx, agentID, closeCardState, "agent closed ("+string(mode)+")", now)
			if err != nil {
				return err
			}
			shouldStopPump = true
			shouldEmit = true
			return saveAgentTx(ctx, tx, cur, now)
		}
		// P0-05 反例 B 根治：Close 返回 UNKNOWN/REJECTED/残留 PID 或未达 L4 确认时，
		// 严禁伪标 DEAD、严禁清空 LiveChildPIDs、严禁停事实流泵，完整保留活进程追踪！
		if len(remainingPIDs) > 0 {
			cur.LiveChildPIDs = remainingPIDs
			return saveAgentTx(ctx, tx, cur, now)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if len(closedPending) > 0 {
		r.NotifyPendingRequestClosed(ctx, closedPending)
	}
	if shouldStopPump {
		r.clearAgentTurnTracks(agentID)
		r.StopFactPumpForInstance(agentID, rec.Agent.GetInstanceId(), rec.Agent.GetRunEpoch())
	}
	if shouldEmit {
		r.emitState(agentID, nextState)
	}
	return res, nil
}

func agentInstanceTag(rec *AgentRecord) string {
	if rec == nil || rec.Agent == nil {
		return ""
	}
	return fmt.Sprintf("%s@%d@%d", rec.Agent.GetInstanceId(), rec.Agent.GetRunEpoch(), rec.Handle.ControlRev)
}

func closeOpTag(rec *AgentRecord, mode spi.CloseMode) string {
	return fmt.Sprintf("%s|%s", agentInstanceTag(rec), mode)
}

func verifyAgentInstanceMatch(rec *AgentRecord, expectedInstID string, expectedRunEpoch, expectedControlRev uint64) error {
	if rec == nil || rec.Agent == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 记录为空")
	}
	if expectedInstID != "" && rec.Agent.GetInstanceId() != expectedInstID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "Agent %s 当前实例已切换为 %s，拒绝跨代操作历史实例 %s", rec.Agent.GetAgentId(), rec.Agent.GetInstanceId(), expectedInstID)
	}
	if expectedRunEpoch > 0 && rec.Agent.GetRunEpoch() != expectedRunEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "Agent %s 当前 run_epoch=%d，拒绝跨代操作历史 run_epoch=%d", rec.Agent.GetAgentId(), rec.Agent.GetRunEpoch(), expectedRunEpoch)
	}
	if expectedControlRev > 0 && rec.Handle.ControlRev != expectedControlRev {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "Agent %s 当前 control_rev=%d，拒绝跨代操作历史 control_rev=%d", rec.Agent.GetAgentId(), rec.Handle.ControlRev, expectedControlRev)
	}
	return nil
}

func isCloseConfirmed(key *nervv1.OpKey, mode spi.CloseMode, res *nervv1.OpResult) (bool, []int32) {
	if res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return false, nil
	}
	receipt := res.GetReceipt()
	if receipt == nil {
		return false, nil
	}
	if key != nil {
		if res.GetKey() == nil || !proto.Equal(res.GetKey(), key) {
			return false, nil
		}
		if receipt.GetOpKey() == nil || !proto.Equal(receipt.GetOpKey(), key) {
			return false, nil
		}
	}
	ee := receipt.GetEffectEvidence()
	cr := ee.GetCloseReport()
	// P0-05：必须具备与当前 CloseMode 相符的非空 CloseReport，彻底杜绝 start 等非关闭回执冒充退出确认！
	if cr == nil || cr.GetCloseMode() != string(mode) {
		return false, nil
	}
	remaining := append([]int32(nil), cr.GetRemainingChildPids()...)
	if len(remaining) > 0 {
		return false, remaining
	}
	if mode == spi.CloseDetach {
		return true, nil
	}
	// CloseTerminateOwned 必须严格同时持有 Receipt 与 EffectEvidence 双 L4 EFFECT_CONFIRMED 才可认定彻底退出。
	if receipt.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		return false, nil
	}
	if ee.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		return false, nil
	}
	return true, nil
}

// LookupEntry 返回 runtime_op_results 中指定 OpKey 的完整结果及绑定元数据 (agentID, opKind, tag)，供跨类冲突校验（P0-05）。
func (r *Runner) LookupEntry(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, string, string, string, bool, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, "", "", "", false, err
	}
	var (
		res     *nervv1.OpResult
		agentID string
		opKind  string
		tag     string
		found   bool
	)
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var lErr error
		res, agentID, opKind, tag, found, lErr = loadOpResultEntryTx(ctx, tx, key)
		return lErr
	})
	return res, agentID, opKind, tag, found, err
}

// ExportHandoff 导出厂商无关的客观交接快照 handoff.json（含 role/prompt_mode/baseline_rev 与已确认覆盖）。
func (r *Runner) ExportHandoff(ctx context.Context, agentID, optionalNotes string) (*nervv1.HandoffSnapshot, error) {
	var rec *AgentRecord
	var coverages []*nervv1.CoverageView
	if err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		coverages, err = listCoveragesTx(ctx, tx, agentID)
		return err
	}); err != nil {
		return nil, err
	}

	ackMap := make(map[string]string, len(coverages))
	for _, c := range coverages {
		if c.GetAcknowledgedCoverageRange() != "" {
			ackMap[c.GetScopeRef()] = c.GetAcknowledgedCoverageRange()
		}
	}
	now := r.now()
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", agentID, rec.Agent.GetRunEpoch(), now.UnixNano())))
	return &nervv1.HandoffSnapshot{
		SchemaVersion:        HandoffSchemaVersion,
		HandoffId:            "ho-" + hex.EncodeToString(sum[:8]),
		CreatedAt:            timestamppb.New(now),
		SourceAgentId:        rec.Agent.GetAgentId(),
		Role:                 rec.Agent.GetRole(),
		PromptMode:           rec.Agent.GetPromptMode(),
		BaselineRev:          rec.Agent.GetBaselineRev(),
		Harness:              rec.Agent.GetHarness(),
		Model:                rec.Agent.GetModel(),
		NodeId:               rec.Agent.GetNodeId(),
		TrustTier:            rec.Agent.GetTrustTier(),
		WorkspaceBinding:     rec.Agent.GetWorkspaceBinding(),
		AcknowledgedCoverage: ackMap,
		OptionalNotes:        optionalNotes,
	}, nil
}

// RespawnFromHandoff 实现卡住处置四件套中的 kill + respawn --from-handoff：
// 导出客观交接快照、停止/分离旧实例、递增 run_epoch 并经 ForkFromHandoff 启动干净新会话。
func (r *Runner) RespawnFromHandoff(ctx context.Context, key *nervv1.OpKey, agentID string, spec spi.AgentStartSpec) (*nervv1.Agent, *nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, nil, err
	}
	oldRec, err := r.GetAgent(ctx, agentID)
	if err != nil {
		return nil, nil, err
	}
	handoff := spec.Handoff
	if handoff == nil {
		notes := r.buildAutoHandoffNotes(ctx, oldRec)
		handoff, err = r.ExportHandoff(ctx, agentID, notes)
		if err != nil {
			return nil, nil, err
		}
	}

	// 先校验交接 trust_tier 绝不放宽，再执行旧实例关闭（避免被拒的非法交接误杀原活跃实例）。
	nextAgent := spec.Agent
	if nextAgent == nil {
		nextAgent = proto.Clone(oldRec.Agent).(*nervv1.Agent)
		// 新代实例从干净态起步，绝不继承旧实例的死亡/阻塞原因。
		nextAgent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
		nextAgent.BlockedReason = ""
		nextAgent.TurnOpen = false
		nextAgent.QuiesceState = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
	} else {
		nextAgent = proto.Clone(nextAgent).(*nervv1.Agent)
		inheritRespawnAgentIdentity(nextAgent, oldRec.Agent)
	}
	if err := ValidateHandoffTrustNarrowing(handoff.GetTrustTier(), nextAgent.GetTrustTier()); err != nil {
		return nil, rejectedResult(key, spi.ErrorCodeOf(err), err.Error()), err
	}

	oldDead := oldRec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD && len(oldRec.LiveChildPIDs) == 0
	if oldDead {
		// 旧实例已是 DEAD 且无存活子进程：对 SPAWNED 实例最佳努力清理残余 HolderUDS 后直接换代启动。
		r.bestEffortCleanupDeadHolderUDS(ctx, oldRec)
	} else {
		// 按当前实例代次关闭旧实例（遵守所有权 CloseMode 红线）；仅当旧实例明确返回 ACCEPTED 且达成退出确认后新代才允许起发。
		closeKey := &nervv1.OpKey{
			Issuer:      key.GetIssuer(),
			SubjectId:   key.GetSubjectId(),
			TargetScope: key.GetTargetScope(),
			OpId:        key.GetOpId() + ":close-old",
		}
		closeMode := spi.CloseDetach
		if oldRec.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
			closeMode = spi.CloseTerminateOwned
		}
		closeRes, closeErr := r.KillAgentForInstance(ctx, closeKey, agentID, oldRec.Agent.GetInstanceId(), oldRec.Agent.GetRunEpoch(), oldRec.Handle.ControlRev, closeMode)
		if closeErr != nil {
			return nil, closeRes, closeErr
		}
		if closeRes == nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			code := closeRes.GetErrorCode()
			if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				if closeRes == nil || closeRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
					code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
				} else {
					code = nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED
				}
			}
			reason := strings.TrimSpace(closeRes.GetReason())
			if reason == "" {
				reason = fmt.Sprintf("关闭旧实例 %s@%d 未获 ACCEPTED 回执 (status=%s)",
					oldRec.Agent.GetInstanceId(), oldRec.Agent.GetRunEpoch(), closeRes.GetStatus().String())
			}
			err := spi.NewError(code, "RespawnFromHandoff 拒绝换代：%s", reason)
			if closeRes == nil || closeRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
				return nil, unknownResult(key, err.Error()), err
			}
			return nil, rejectedResult(key, code, err.Error()), err
		}
		if confirmed, remPIDs := isCloseConfirmed(closeKey, closeMode, closeRes); !confirmed {
			err := spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				"RespawnFromHandoff 拒绝换代：旧实例 %s@%d 关闭未达成退出确认 (remaining_pids=%v)",
				oldRec.Agent.GetInstanceId(), oldRec.Agent.GetRunEpoch(), remPIDs)
			return nil, unknownResult(key, err.Error()), err
		}
	}

	// 换代前收敛旧 run_epoch 残留的 offered/driver_accepted 收件箱行，并将模型可见读游标归零，
	// 防止重生新会话继承旧游标导致首次 board_read({}) 恒返空或旧待办倒灌。
	if err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return convergeStaleInboxOnRespawnTx(ctx, tx, agentID, r.now())
	}); err != nil {
		return nil, nil, err
	}

	nextAgent.RunEpoch = oldRec.Agent.GetRunEpoch() + 1
	nextAgent.InstanceId = fmt.Sprintf("inst-%s-%d", nextAgent.GetAgentId(), nextAgent.GetRunEpoch())
	spec.Agent = nextAgent
	spec.Handoff = handoff
	spec.SpawnSpec.InstanceID = nextAgent.InstanceId
	spec.SpawnSpec.RunEpoch = nextAgent.RunEpoch
	if spec.SpawnSpec.Model == "" {
		spec.SpawnSpec.Model = nextAgent.GetModel()
	}
	if spec.SpawnSpec.WorkDir == "" {
		spec.SpawnSpec.WorkDir = oldRec.WorkDir
	}
	if spec.SpawnSpec.PermissionMode == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		spec.SpawnSpec.PermissionMode = oldRec.PermissionMode
	}
	if spec.SpawnSpec.Effort == "" {
		spec.SpawnSpec.Effort = oldRec.Effort
	}
	return r.StartAgent(ctx, key, spec)
}

// NotifySelf 承接后台命令尾部 `nervctl notify self` 的结构化自唤醒事件；
// 过期旧 instance_id / 旧 run_epoch 的迟到通知绝不自动转投给继任实例（Doc 02 §4.5）。
func (r *Runner) NotifySelf(ctx context.Context, key *nervv1.OpKey, instanceID string, runEpoch uint64, note string) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	if existing, err := r.Lookup(ctx, key); err == nil && existing != nil {
		return existing, nil
	}

	rec, err := r.GetAgentByInstance(ctx, instanceID, runEpoch)
	if err != nil {
		res := rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "过期或未知实例代次的 notify self，严禁自动转投继任实例")
		_ = r.persistOpResult(ctx, key, "", "notify_self", "", res)
		return res, nil
	}
	frame := &nervv1.DeliveryFrame{
		FrameVersion:   DeliveryFrameVersion,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		From:           rec.Agent.GetAgentId(),
		OwnerId:        rec.Agent.GetOwnerId(),
		Trust:          trustLabelForTier(rec.Agent.GetTrustTier()),
		ContentKind:    "notify_self",
		MaxBytes:       DefaultFrameMaxBytes,
		Payload:        []byte(note),
	}
	if err := r.EnqueueEvent(ctx, rec.Agent.GetAgentId(), frame); err != nil {
		return nil, err
	}
	res := acceptedResult(key, r.authorityID, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, "")
	if err := r.persistOpResult(ctx, key, rec.Agent.GetAgentId(), "notify_self", "", res); err != nil {
		return nil, err
	}
	return res, nil
}

// StopScope 压制目标作用域（node:/swarm:/agent:）下全部 Agent 的 desired_state、落 stop_locked 并作废未起发待件。
func (r *Runner) StopScope(ctx context.Context, scopeKey string, stopEpoch uint64, reason string) ([]*AgentRecord, error) {
	var affected []*AgentRecord
	var closures []PendingRequestClosure
	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		affected, closures, err = r.StopScopeWithClosuresInTx(ctx, tx, scopeKey, stopEpoch, reason)
		return err
	})
	if err != nil {
		return nil, err
	}
	r.NotifyPendingRequestClosed(ctx, closures)
	r.EmitStoppedStates(affected)
	return affected, nil
}

// StopScopeInTx 在调用方持有的复合控制事务（如 localstore.TriggerStopAtomic）内原子压制 Agent、作废未起发待件并清理挂起请求（P0-05）。
func (r *Runner) StopScopeInTx(ctx context.Context, tx *localstore.ScopedTx, scopeKey string, stopEpoch uint64, reason string) ([]*AgentRecord, error) {
	affected, _, err := r.StopScopeWithClosuresInTx(ctx, tx, scopeKey, stopEpoch, reason)
	return affected, err
}

// StopScopeWithClosuresInTx 在调用方持有的复合控制事务内原子压制 Agent、作废未起发待件并清理挂起原生请求，
// 返回被清理的挂起请求清单，由调用方在事务提交后经 NotifyPendingRequestClosed 通知上层关闭 Hub 卡片。
func (r *Runner) StopScopeWithClosuresInTx(ctx context.Context, tx *localstore.ScopedTx, scopeKey string, stopEpoch uint64, reason string) ([]*AgentRecord, []PendingRequestClosure, error) {
	var affected []*AgentRecord
	var closures []PendingRequestClosure
	now := r.now()
	agents, err := listAgentsTx(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	closeReason := "emergency_stop"
	if strings.TrimSpace(reason) != "" {
		closeReason = "emergency_stop: " + strings.TrimSpace(reason)
	}
	for _, rec := range agents {
		if !agentMatchesStopScope(rec.Agent, scopeKey) {
			continue
		}
		if err := discardPendingInboxTx(ctx, tx, rec.Agent.GetAgentId(), now); err != nil {
			return nil, nil, err
		}
		cleared, err := clearPendingRequestsForAgentTx(ctx, tx, rec.Agent.GetAgentId(), nervv1.CardState_CARD_STATE_CANCELLED, closeReason, now)
		if err != nil {
			return nil, nil, err
		}
		closures = append(closures, cleared...)
		rec.Agent.StopEpoch = stopEpoch
		rec.ActiveDeliveryID = ""
		if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD && len(rec.LiveChildPIDs) == 0 {
			if err := saveAgentTx(ctx, tx, rec, now); err != nil {
				return nil, nil, err
			}
			continue
		}
		rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
		rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
		rec.Agent.BlockedReason = "stop_locked"
		if err := saveAgentTx(ctx, tx, rec, now); err != nil {
			return nil, nil, err
		}
		affected = append(affected, rec)
	}
	return affected, closures, nil
}

// EmitStoppedStates 在原子 STOP 事务提交后向观察者发送 BLOCKED 状态变更通知。
func (r *Runner) EmitStoppedStates(affected []*AgentRecord) {
	for _, rec := range affected {
		r.emitState(rec.Agent.GetAgentId(), nervv1.RuntimeState_RUNTIME_STATE_BLOCKED)
	}
}

// ClearStopScope 按 CAS expectedStopEpoch 解除本地 STOP 锁并将被锁 Agent 恢复至 WAITING。
func (r *Runner) ClearStopScope(ctx context.Context, scopeKey string, expectedStopEpoch uint64) error {
	if err := r.store.ClearStop(ctx, scopeKey, expectedStopEpoch); err != nil {
		return err
	}
	now := r.now()
	var resumed []string
	if err := r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		agents, err := listAgentsTx(ctx, tx)
		if err != nil {
			return err
		}
		for _, rec := range agents {
			if !agentMatchesStopScope(rec.Agent, scopeKey) {
				continue
			}
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
				strings.HasPrefix(rec.Agent.GetBlockedReason(), "stop_locked") {
				rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
				if err := saveAgentTx(ctx, tx, rec, now); err != nil {
					return err
				}
				resumed = append(resumed, rec.Agent.GetAgentId())
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, id := range resumed {
		r.emitState(id, nervv1.RuntimeState_RUNTIME_STATE_WAITING)
	}
	return nil
}

// ReadCursorSeq 返回指定 (agent_id, scope_ref) 当前模型可见读游标水位（read_cursor_seq，已与未送达入箱水位解耦）。
func (r *Runner) ReadCursorSeq(ctx context.Context, agentID, scopeRef string) (uint64, error) {
	var seq uint64
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		seq, err = readCursorSeqTx(ctx, tx, agentID, scopeRef)
		return err
	})
	return seq, err
}

// AdvanceOfferedCursor 仅推进模型可见读游标水位（read_cursor_seq），绝不推进 acknowledged_coverage；
// 子代理读取（isSubagent=true）严禁推进父会话游标（保留旧名向后兼容，等价于 AdvanceReadCursor）。
func (r *Runner) AdvanceOfferedCursor(ctx context.Context, agentID, scopeRef string, seq uint64, isSubagent bool) error {
	return r.AdvanceReadCursor(ctx, agentID, scopeRef, seq, isSubagent)
}

// AdvanceReadCursor 显式推进指定 (agent_id, scope_ref) 的模型可见读游标（read_cursor_seq），
// 子代理读取（isSubagent=true）严禁推进父会话游标。
func (r *Runner) AdvanceReadCursor(ctx context.Context, agentID, scopeRef string, seq uint64, isSubagent bool) error {
	if isSubagent || agentID == "" || scopeRef == "" || seq == 0 {
		return nil
	}
	return r.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		return advanceReadCursorTx(ctx, tx, agentID, scopeRef, seq, r.now())
	})
}

// ResetReadCursor 将指定 Agent（或特定 scopeRef；为空时覆盖该 Agent 全部作用域）的模型可见读游标归零。
func (r *Runner) ResetReadCursor(ctx context.Context, agentID, scopeRef string) error {
	if agentID == "" {
		return nil
	}
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return resetReadCursorTx(ctx, tx, agentID, scopeRef, r.now())
	})
}

// ReadUnread 供 MCP board_read 按服务端托管游标读取未读批次（生成读响应仅记 offered，绝不推进 acknowledged_coverage；
// 子代理读绝不修改父会话任何游标状态）。
func (r *Runner) ReadUnread(ctx context.Context, agentID, scopeRef string, limit int, isSubagent bool) ([]*nervv1.DeliveryFrame, error) {
	if limit <= 0 {
		limit = 20
	}
	var out []*nervv1.DeliveryFrame
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var swarmID string
		if rec, lErr := loadAgentTx(ctx, tx, agentID); lErr == nil && rec != nil && rec.Agent != nil {
			swarmID = rec.Agent.GetSwarmId()
		}
		var watches []spi.WatchScope
		if scopeRef != "" {
			watches = []spi.WatchScope{{ScopeRef: scopeRef}}
		}
		rows, err := queryPendingInboxTx(ctx, tx, agentID, watches, false, true, swarmID)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if len(out) >= limit {
				break
			}
			out = append(out, row.Frame)
		}
		// 无论是父会话还是子代理，board_read 均绝不推进 acknowledged_coverage；子代理额外不写任何状态。
		_ = isSubagent
		return nil
	})
	return out, err
}

// CacheProbeEvidence 记录某驱动的实测 Probe 能力证据供 ExplainAgent 展示。
func (r *Runner) CacheProbeEvidence(driverName string, ev *nervv1.CapabilityEvidence) {
	r.probeMu.Lock()
	defer r.probeMu.Unlock()
	r.probeCache[driverName] = ev
}

// GetAgent 读取单个 Agent 的最新持久化记录。
func (r *Runner) GetAgent(ctx context.Context, agentID string) (*AgentRecord, error) {
	var rec *AgentRecord
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentTx(ctx, tx, agentID)
		return err
	})
	return rec, err
}

// GetAgentByInstance 按 (instance_id, run_epoch) 精确查找运行实例。
func (r *Runner) GetAgentByInstance(ctx context.Context, instanceID string, runEpoch uint64) (*AgentRecord, error) {
	var rec *AgentRecord
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rec, err = loadAgentByInstanceTx(ctx, tx, instanceID, runEpoch)
		return err
	})
	return rec, err
}

// ListAgents 列出 local-state.db 中的全部 Agent 记录（供 Supervisor 启动对账与状态查询使用）。
func (r *Runner) ListAgents(ctx context.Context) ([]*AgentRecord, error) {
	var out []*AgentRecord
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		out, err = listAgentsTx(ctx, tx)
		return err
	})
	return out, err
}

// ReattachOutcome 表示启动恢复阶段对持有 HolderUDS 的 Agent 执行驱动重附着的结果。
type ReattachOutcome int

const (
	// ReattachNotApplicable 表示无需重附着（无 HolderUDS、已终结或驱动未实现 HolderReattacher）。
	ReattachNotApplicable ReattachOutcome = iota
	// ReattachSucceeded 表示成功重连存活 holder.sock 并恢复内存句柄。
	ReattachSucceeded
	// ReattachMarkedDead 表示 holder.sock 不可达或受管子进程已退出，已诚实落 DEAD。
	ReattachMarkedDead
)

// ReattachAgent 在启动恢复阶段尝试重连非 DEAD 且持有 HolderUDS 的受管 Agent：
// 若驱动实现 spi.HolderReattacher 且重连成功，缓存 L2 元数据并返回 ReattachSucceeded；
// 若 holder.sock 已失效或子进程已退出，诚实将记录置 DEAD（blocked_reason="holder_gone_after_restart"），绝不残留半活幽灵。
func (r *Runner) ReattachAgent(ctx context.Context, rec *AgentRecord) (ReattachOutcome, error) {
	if rec == nil || rec.Agent == nil {
		return ReattachNotApplicable, nil
	}
	state := rec.Agent.GetRuntimeState()
	if state == nervv1.RuntimeState_RUNTIME_STATE_DEAD || state == nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
		return ReattachNotApplicable, nil
	}
	holderUDS := strings.TrimSpace(rec.HolderUDS)
	if holderUDS == "" {
		holderUDS = strings.TrimSpace(rec.Handle.HolderUDS)
	}
	if holderUDS == "" {
		return ReattachNotApplicable, nil
	}
	driver, err := r.resolveDriver(rec.DriverName)
	if err != nil {
		return ReattachNotApplicable, nil
	}
	reattacher, ok := driver.(spi.HolderReattacher)
	if !ok {
		return ReattachNotApplicable, nil
	}

	handle := rec.Handle
	if handle.DriverName == "" {
		handle.DriverName = rec.DriverName
	}
	if handle.InstanceID == "" {
		handle.InstanceID = rec.Agent.GetInstanceId()
	}
	if handle.RunEpoch == 0 {
		handle.RunEpoch = rec.Agent.GetRunEpoch()
	}
	if handle.Ownership == nervv1.OwnershipMode_OWNERSHIP_MODE_UNSPECIFIED {
		handle.Ownership = rec.Agent.GetOwnership()
	}
	handle.HolderUDS = holderUDS

	if err := reattacher.Reattach(ctx, handle, spi.EventOffset(rec.LastDriverOffset)); err != nil {
		reason := reattachFailureBlockedReason(err)
		if mErr := r.markReattachFailedAfterRestart(ctx, rec.Agent.GetAgentId(), reason); mErr != nil {
			return ReattachMarkedDead, mErr
		}
		return ReattachMarkedDead, nil
	}

	// 重附着成功后回写 holder SelfCheck/PGID/LiveChildPIDs 元信息并冷启动回捞 ring/*.seg 历史活动。
	var stateDirHint string
	if inspector, ok := driver.(spi.HolderInspector); ok {
		iCtx, iCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		if info, iErr := inspector.InspectHolder(iCtx, handle); iErr == nil {
			stateDirHint = info.StateDir
			now := r.now()
			_ = r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
				cur, lErr := loadAgentTx(ctx, tx, rec.Agent.GetAgentId())
				if lErr != nil {
					return lErr
				}
				if info.HolderVersion != "" {
					cur.HolderVersion = info.HolderVersion
					rec.HolderVersion = info.HolderVersion
				}
				cur.HolderDraining = info.HolderDraining
				rec.HolderDraining = info.HolderDraining
				if info.ProcessGroupID > 0 {
					cur.PGID = info.ProcessGroupID
					rec.PGID = info.ProcessGroupID
				}
				if len(info.LiveChildPIDs) > 0 {
					cur.LiveChildPIDs = append([]int32(nil), info.LiveChildPIDs...)
					rec.LiveChildPIDs = append([]int32(nil), info.LiveChildPIDs...)
				}
				if info.ConnEpoch > 0 {
					cur.Handle.ConnEpoch = info.ConnEpoch
					rec.Handle.ConnEpoch = info.ConnEpoch
				}
				if info.ControlRev > 0 {
					cur.Handle.ControlRev = info.ControlRev
					rec.Handle.ControlRev = info.ControlRev
				}
				return saveAgentTx(ctx, tx, cur, now)
			})
		}
		iCancel()
	}
	_, _ = r.BackfillActivitiesFromHolderRing(ctx, rec, stateDirHint)

	r.cacheAgentSurfaceMeta(rec.Agent.GetAgentId(), rec.Agent.GetOwnerId(), rec.Agent.GetSwarmId())
	return ReattachSucceeded, nil
}

func reattachFailureBlockedReason(err error) string {
	if errors.Is(err, spi.ErrReattachMetaMissing) {
		return spi.ErrReattachMetaMissing.Error()
	}
	return spi.ErrHolderGoneAfterRestart.Error()
}

func (r *Runner) bestEffortCleanupDeadHolderUDS(ctx context.Context, rec *AgentRecord) {
	if rec == nil || rec.Agent == nil || rec.Agent.GetOwnership() != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		return
	}
	holderUDS := strings.TrimSpace(rec.HolderUDS)
	if holderUDS == "" {
		holderUDS = strings.TrimSpace(rec.Handle.HolderUDS)
	}
	if holderUDS == "" {
		return
	}
	if driver, err := r.resolveDriver(rec.DriverName); err == nil {
		if cleaner, ok := driver.(spi.HolderCleaner); ok {
			handle := rec.Handle
			if handle.InstanceID == "" {
				handle.InstanceID = rec.Agent.GetInstanceId()
			}
			if handle.RunEpoch == 0 {
				handle.RunEpoch = rec.Agent.GetRunEpoch()
			}
			handle.Ownership = rec.Agent.GetOwnership()
			handle.HolderUDS = holderUDS
			_ = cleaner.CleanupHolderUDS(ctx, handle)
			return
		}
	}
	_ = os.Remove(holderUDS)
}

func (r *Runner) markReattachFailedAfterRestart(ctx context.Context, agentID, blockedReason string) error {
	if strings.TrimSpace(blockedReason) == "" {
		blockedReason = spi.ErrHolderGoneAfterRestart.Error()
	}
	now := r.now()
	var closedPending []PendingRequestClosure
	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		cur, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		cur.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
		cur.Agent.TurnOpen = false
		cur.CurrentTurnID = ""
		cur.ActiveDeliveryID = ""
		cur.Agent.QuiesceState = nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT
		cur.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
		cur.Agent.BlockedReason = blockedReason
		cur.LiveChildPIDs = nil
		closedPending, err = clearPendingRequestsForAgentTx(ctx, tx, agentID, nervv1.CardState_CARD_STATE_STALE, blockedReason, now)
		if err != nil {
			return err
		}
		return saveAgentTx(ctx, tx, cur, now)
	})
	if err == nil {
		if len(closedPending) > 0 {
			r.NotifyPendingRequestClosed(ctx, closedPending)
		}
		r.clearAgentTurnTracks(agentID)
		r.StopFactPump(agentID)
		r.emitState(agentID, nervv1.RuntimeState_RUNTIME_STATE_DEAD)
	}
	return err
}

// PurgePendingRequests 原子清理指定 Agent 的全部（onlyExpired=false）或已过期（onlyExpired=true）挂起原生请求，
// 提交后自动触发 OnPendingRequestClosed 回调并返回被清理的请求清单。
func (r *Runner) PurgePendingRequests(
	ctx context.Context,
	agentID string,
	onlyExpired bool,
	finalState nervv1.CardState,
	reason string,
) ([]PendingRequestClosure, error) {
	if agentID == "" {
		return nil, nil
	}
	now := r.now()
	var closures []PendingRequestClosure
	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		var cErr error
		if onlyExpired {
			closures, cErr = clearExpiredPendingRequestsTx(ctx, tx, agentID, reason, now)
		} else {
			closures, cErr = clearPendingRequestsForAgentTx(ctx, tx, agentID, finalState, reason, now)
		}
		return cErr
	})
	if err != nil {
		return nil, err
	}
	if len(closures) > 0 {
		r.NotifyPendingRequestClosed(ctx, closures)
	}
	return closures, nil
}

// buildAutoHandoffNotes 为未显式提供交接摘要的 RespawnFromHandoff 构造精简客观交接摘要，
// 包含前代状态、工作目录、已确认覆盖与最近关键活动，避免重生后仅收到空白交接帧。
func (r *Runner) buildAutoHandoffNotes(ctx context.Context, oldRec *AgentRecord) string {
	if oldRec == nil || oldRec.Agent == nil {
		return ""
	}
	var parts []string
	parts = append(parts, fmt.Sprintf("previous_instance=%s@%d state=%s",
		oldRec.Agent.GetInstanceId(), oldRec.Agent.GetRunEpoch(), oldRec.Agent.GetRuntimeState().String()))
	if oldRec.WorkDir != "" {
		parts = append(parts, "work_dir="+oldRec.WorkDir)
	}
	if oldRec.LastTurnCloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNSPECIFIED {
		parts = append(parts, "last_close="+oldRec.LastTurnCloseReason.String())
	}
	if br := strings.TrimSpace(oldRec.Agent.GetBlockedReason()); br != "" {
		parts = append(parts, "blocked="+br)
	}
	var coverages []*nervv1.CoverageView
	var recentActs []*nervv1alpha1.AgentActivityItem
	_ = r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		coverages, _ = listCoveragesTx(ctx, tx, oldRec.Agent.GetAgentId())
		rows, err := tx.Query(ctx, `
SELECT kind, title, summary, status FROM runtime_agent_activities
WHERE agent_id = ?
ORDER BY activity_seq DESC LIMIT 8`, oldRec.Agent.GetAgentId())
		if err != nil {
			return nil
		}
		defer rows.Close()
		for rows.Next() {
			var it nervv1alpha1.AgentActivityItem
			var k int32
			if rows.Scan(&k, &it.Title, &it.Summary, &it.Status) == nil {
				it.Kind = nervv1alpha1.AgentActivityKind(k)
				recentActs = append(recentActs, &it)
			}
		}
		return nil
	})
	var ackParts []string
	for _, cv := range coverages {
		if cv.GetAcknowledgedCoverageRange() != "" && !strings.HasPrefix(cv.GetScopeRef(), "control://") {
			ackParts = append(ackParts, cv.GetScopeRef()+"#"+cv.GetAcknowledgedCoverageRange())
		}
	}
	if len(ackParts) > 0 {
		parts = append(parts, "acked="+strings.Join(ackParts, ", "))
	}
	var actSummaries []string
	for i := len(recentActs) - 1; i >= 0; i-- {
		it := recentActs[i]
		switch it.GetKind() {
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR,
			nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT:
			line := strings.TrimSpace(it.GetSummary())
			if line == "" {
				line = strings.TrimSpace(it.GetTitle())
			}
			if line != "" {
				actSummaries = append(actSummaries, truncateActivityUTF8(line, 120))
			}
		}
		if len(actSummaries) >= 4 {
			break
		}
	}
	if len(actSummaries) > 0 {
		parts = append(parts, "recent="+strings.Join(actSummaries, " | "))
	}
	return truncateActivityUTF8(strings.Join(parts, "; "), 2048)
}

// UpdateAgentBlockState 在控制事务内更新 Agent 的运行态与阻塞原因。
func (r *Runner) UpdateAgentBlockState(ctx context.Context, agentID string, state nervv1.RuntimeState, kind nervv1.BlockedKind, reason string) error {
	now := r.now()
	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		rec, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		rec.Agent.RuntimeState = state
		rec.Agent.BlockedKind = kind
		rec.Agent.BlockedReason = reason
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err == nil {
		r.emitState(agentID, state)
	}
	return err
}

// AttachCardToPendingRequest 将 Hub 分配的 card_id 关联到本机已登记的原生权限请求。
func (r *Runner) AttachCardToPendingRequest(ctx context.Context, agentID, cardID string, req spi.PendingNativeRequest) error {
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return savePendingRequestTx(ctx, tx, agentID, cardID, req)
	})
}

// ResolvePendingRequest 在跨进程权限回送终结后清理本地待决请求，并按终态迁移 Agent 运行态。
func (r *Runner) ResolvePendingRequest(ctx context.Context, agentID string, rk *nervv1.RequestKey, finalState nervv1.CardState) error {
	now := r.now()
	var nextState nervv1.RuntimeState
	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		rec, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		if rk != nil && finalState != nervv1.CardState_CARD_STATE_UNKNOWN {
			if err := deletePendingRequestTx(ctx, tx, rk); err != nil {
				return err
			}
		}
		switch finalState {
		case nervv1.CardState_CARD_STATE_APPLIED:
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED && rec.Agent.GetBlockedReason() == "awaiting_human" {
				if rec.Agent.GetTurnOpen() {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
				} else {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
				}
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
			}
		case nervv1.CardState_CARD_STATE_UNKNOWN:
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			rec.Agent.BlockedReason = "permission_unknown"
		}
		nextState = rec.Agent.GetRuntimeState()
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err == nil {
		r.emitState(agentID, nextState)
	}
	return err
}

// WithStopLaunchBarrier 在与出站起发共享的串行边界内执行 STOP 事务，并立即取消同作用域全部在途驱动起发上下文（P0-05）。
// 注意：回调仅执行本地 SQLite 事务，绝不包含外部驱动 I/O。
func (r *Runner) WithStopLaunchBarrier(scopeKey string, fn func() (uint64, error)) (uint64, error) {
	ep, _, err := r.WithStopLaunchBarrierTracking(scopeKey, func() (uint64, bool, error) {
		e, err := fn()
		return e, err == nil, err
	})
	return ep, err
}

// WithStopLaunchBarrierTracking 在串行边界内执行 STOP 事务；仅当本次真正提交了新 STOP（applied=true）时才取消在途起发，
// 历史重复重放（applied=false）绝不误伤解停后新发起的在途启动（P0-05 反例 C）。
func (r *Runner) WithStopLaunchBarrierTracking(scopeKey string, fn func() (uint64, bool, error)) (uint64, []*OutboundLaunch, error) {
	r.launchMu.Lock()
	defer r.launchMu.Unlock()
	ep, applied, err := fn()
	if err != nil || !applied {
		return ep, nil, err
	}
	var cancelled []*OutboundLaunch
	for _, l := range r.inflight {
		if launchMatchesStopScope(l, scopeKey) {
			l.stopped.Store(true)
			if l.cancel != nil {
				l.cancel()
			}
			cancelled = append(cancelled, l)
		}
	}
	return ep, cancelled, nil
}

// AuthorizeOutboundLaunch 在最终调用外部驱动前，于与 STOP/CloseAdmission 共享的串行栅栏内，
// 经 localstore.AuthorizeOutboundAction 单事务原子核验准入开放、控制代次、恢复对账地板、三级 STOP 锁与 WakeIntent（P0-02/P0-04/P0-05）。
func (r *Runner) AuthorizeOutboundLaunch(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen uint64, deliveryID string) error {
	r.launchMu.Lock()
	defer r.launchMu.Unlock()
	return r.authorizeOutboundLaunchLocked(ctx, nodeID, swarmID, agentID, expectedCtrlGen, deliveryID)
}

// CloseAdmission 与 LocalStateDB.CloseAdmissionErr 共用同步关闸与在途撤销等待路径；
// 若等待截止时仍有未收敛在途操作，必须返回明确非 nil 错误（P0-04）。
func (r *Runner) CloseAdmission(ctx context.Context) error {
	closeErr := r.store.CloseAdmissionErr(ctx)
	if closeErr != nil {
		r.cancelInflightForCloseOnly()
		return closeErr
	}
	return r.cancelAndWaitInflightForClose(ctx)
}

func (r *Runner) cancelInflightForCloseOnly() {
	r.launchMu.Lock()
	for _, l := range r.inflight {
		l.admissionClosed.Store(true)
		if l.cancel != nil {
			l.cancel()
		}
	}
	r.launchMu.Unlock()
}

func (r *Runner) cancelAndWaitInflightForClose(ctx context.Context) error {
	r.launchMu.Lock()
	cancelled := make([]*OutboundLaunch, 0, len(r.inflight))
	for _, l := range r.inflight {
		l.admissionClosed.Store(true)
		if l.cancel != nil {
			l.cancel()
		}
		cancelled = append(cancelled, l)
	}
	r.launchMu.Unlock()

	if len(cancelled) == 0 {
		return nil
	}
	waitCtx := ctx
	var waitCancel context.CancelFunc
	if _, hasDL := ctx.Deadline(); !hasDL {
		waitCtx, waitCancel = context.WithTimeout(ctx, 400*time.Millisecond)
		defer waitCancel()
	}
	for i, l := range cancelled {
		select {
		case <-l.Done():
		case <-waitCtx.Done():
			remaining := 0
			for _, rest := range cancelled[i:] {
				select {
				case <-rest.Done():
				default:
					remaining++
				}
			}
			if remaining > 0 {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "本地准入已关闸，但仍有 %d 项在途出站操作未在截止时限内收敛", remaining)
			}
			return nil
		}
	}
	return nil
}

// ObserveAuthorityVersions 单调抬升本节点观察到的权威版本地板，并在串行栅栏内立即取消所有绑定版本已过期的在途权限派发（P1-12）。
func (r *Runner) ObserveAuthorityVersions(agentID string, minResourceRev, minPolicyRev, minPairingEpoch uint64) {
	r.launchMu.Lock()
	defer r.launchMu.Unlock()

	if minPolicyRev > r.minPolicyRev {
		r.minPolicyRev = minPolicyRev
	}
	if minPairingEpoch > r.minPairingEpoch {
		r.minPairingEpoch = minPairingEpoch
	}
	if agentID != "" && minResourceRev > r.minAgentResRev[agentID] {
		r.minAgentResRev[agentID] = minResourceRev
	}
	for _, l := range r.inflight {
		if !l.hasVersionFence {
			continue
		}
		if r.isVersionStaleLocked(l.agentID, l.expectedResRev, l.expectedPolRev, l.expectedPairEpoch) {
			l.versionStale.Store(true)
			if l.cancel != nil {
				l.cancel()
			}
		}
	}
}

func (r *Runner) isVersionStaleLocked(agentID string, expectedResRev, expectedPolRev, expectedPairEpoch uint64) bool {
	if expectedPolRev > 0 && r.minPolicyRev > expectedPolRev {
		return true
	}
	if expectedPairEpoch > 0 && r.minPairingEpoch > expectedPairEpoch {
		return true
	}
	if agentID != "" && expectedResRev > 0 && r.minAgentResRev[agentID] > expectedResRev {
		return true
	}
	return false
}

// BeginOutboundLaunch 原子核验出站授权并登记可被 STOP、直接 CloseAdmission 或控制代推进立即取消的在途起发上下文（P0-04 + P0-05）。
func (r *Runner) BeginOutboundLaunch(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen uint64, deliveryID string) (context.Context, *OutboundLaunch, error) {
	return r.beginOutboundLaunchInternal(ctx, nodeID, swarmID, agentID, expectedCtrlGen, deliveryID, false, false, 0, 0, 0)
}

// BeginPermissionLaunch 原子核验出站授权与权威版本地板，并登记可被 STOP、关闸或权威版本推进实时取消的在途权限派发（P0-04 + P1-12）。
func (r *Runner) BeginPermissionLaunch(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen, expectedResRev, expectedPolRev, expectedPairEpoch uint64) (context.Context, *OutboundLaunch, error) {
	return r.beginOutboundLaunchInternal(ctx, nodeID, swarmID, agentID, expectedCtrlGen, "", false, true, expectedResRev, expectedPolRev, expectedPairEpoch)
}

// beginStartAgentLaunch 在调用驱动 Spawn/Fork/Adopt/Bridge 前按 agent_id 原子占位并校验单活实例约束（P0-05）。
func (r *Runner) beginStartAgentLaunch(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen uint64) (context.Context, *OutboundLaunch, error) {
	return r.beginOutboundLaunchInternal(ctx, nodeID, swarmID, agentID, expectedCtrlGen, "", true, false, 0, 0, 0)
}

func (r *Runner) beginOutboundLaunchInternal(
	ctx context.Context,
	nodeID, swarmID, agentID string,
	expectedCtrlGen uint64,
	deliveryID string,
	reserveStartSlot bool,
	hasVersionFence bool,
	expectedResRev, expectedPolRev, expectedPairEpoch uint64,
) (context.Context, *OutboundLaunch, error) {
	r.launchMu.Lock()
	defer r.launchMu.Unlock()
	if reserveStartSlot {
		if _, busy := r.startingAgents[agentID]; busy {
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "Agent %s 已有在途启动占位，禁止并发重复启动", agentID)
		}
	}
	if err := r.authorizeOutboundLaunchWithHookLocked(ctx, nodeID, swarmID, agentID, expectedCtrlGen, deliveryID, reserveStartSlot); err != nil {
		return nil, nil, err
	}
	if hasVersionFence && r.isVersionStaleLocked(agentID, expectedResRev, expectedPolRev, expectedPairEpoch) {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "权限派发绑定的权威版本(%d/%d/%d)已落后于节点已观测版本地板", expectedResRev, expectedPolRev, expectedPairEpoch)
	}
	opCtx, cancel := context.WithCancel(ctx)
	r.nextLaunchID++
	l := &OutboundLaunch{
		id:                r.nextLaunchID,
		nodeID:            nodeID,
		swarmID:           swarmID,
		agentID:           agentID,
		cancel:            cancel,
		done:              make(chan struct{}),
		reservesStartSlot: reserveStartSlot,
		hasVersionFence:   hasVersionFence,
		expectedResRev:    expectedResRev,
		expectedPolRev:    expectedPolRev,
		expectedPairEpoch: expectedPairEpoch,
	}
	r.inflight[l.id] = l
	if reserveStartSlot {
		r.startingAgents[agentID] = l.id
	}
	// 轻量实时监视（跨句柄 STOP/关闸兜底，同句柄由同步关闸回调即时触发，随 EndOutboundLaunch 退出零泄漏，P0-04 + P0-05）。
	go func(expectedGen uint64, launch *OutboundLaunch) {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-launch.done:
				return
			case <-ticker.C:
				if r.store.AdmissionClosed() || (expectedGen > 0 && r.store.ControlGeneration() != expectedGen) {
					launch.admissionClosed.Store(true)
					launch.cancel()
					return
				}
				cCtx, cCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				stopped, _, _, sErr := r.checkStopped(cCtx, launch.nodeID, launch.swarmID, launch.agentID)
				cCancel()
				if sErr == nil && stopped {
					launch.stopped.Store(true)
					launch.cancel()
					return
				}
			}
		}
	}(expectedCtrlGen, l)
	return opCtx, l, nil
}

// VerifyLaunchActive 在真正调用外部驱动写首字节前一刻，于串行栅栏内原子复核准入开放、控制代、STOP 锁与权威版本地板（P0-04 + P0-05 + P1-12）。
func (r *Runner) VerifyLaunchActive(ctx context.Context, l *OutboundLaunch, expectedCtrlGen uint64) error {
	if l == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "在途出站起发句柄为空")
	}
	r.launchMu.Lock()
	defer r.launchMu.Unlock()

	if l.Stopped() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "出站起发已命中 STOP 停止锁")
	}
	if l.AdmissionClosed() || r.store.AdmissionClosed() || (expectedCtrlGen > 0 && r.store.ControlGeneration() != expectedCtrlGen) {
		l.admissionClosed.Store(true)
		if l.cancel != nil {
			l.cancel()
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "本地准入已关闸或控制代已推进，禁止执行外部写帧")
	}
	if l.hasVersionFence && (l.VersionStale() || r.isVersionStaleLocked(l.agentID, l.expectedResRev, l.expectedPolRev, l.expectedPairEpoch)) {
		l.versionStale.Store(true)
		if l.cancel != nil {
			l.cancel()
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "权威版本在起发前已漂移，禁止执行权限回送")
	}
	if stopped, ep, reason, err := r.checkStopped(ctx, l.nodeID, l.swarmID, l.agentID); err != nil {
		return err
	} else if stopped {
		l.stopped.Store(true)
		if l.cancel != nil {
			l.cancel()
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "目标作用域已进入 STOP(epoch=%d, reason=%s)", ep, reason)
	}
	return nil
}

// EndOutboundLaunch 释放并反注册一次在途驱动起发（含 Agent 启动占位），并通知等待收敛的 STOP 流程。
func (r *Runner) EndOutboundLaunch(l *OutboundLaunch) {
	if l == nil {
		return
	}
	if l.cancel != nil {
		l.cancel()
	}
	r.launchMu.Lock()
	_, existed := r.inflight[l.id]
	delete(r.inflight, l.id)
	if l.reservesStartSlot && r.startingAgents[l.agentID] == l.id {
		delete(r.startingAgents, l.agentID)
	}
	r.launchMu.Unlock()
	if existed && l.done != nil {
		close(l.done)
	}
}

func (r *Runner) authorizeOutboundLaunchLocked(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen uint64, deliveryID string) error {
	return r.authorizeOutboundLaunchWithHookLocked(ctx, nodeID, swarmID, agentID, expectedCtrlGen, deliveryID, false)
}

func (r *Runner) authorizeOutboundLaunchWithHookLocked(ctx context.Context, nodeID, swarmID, agentID string, expectedCtrlGen uint64, deliveryID string, checkStartSlot bool) error {
	checks, err := r.collectStopChecks(ctx, nodeID, swarmID, agentID)
	if err != nil {
		return err
	}

	var txCheck func(tx *localstore.ScopedTx) error
	if deliveryID != "" || checkStartSlot {
		txCheck = func(tx *localstore.ScopedTx) error {
			if checkStartSlot {
				if err := checkAgentStartSlotTx(ctx, tx, agentID); err != nil {
					return err
				}
			}
			if deliveryID != "" {
				status, found, err := getWakeIntentStatusTx(ctx, tx, deliveryID)
				if err != nil {
					return err
				}
				if !found || status != "SUBMITTING" {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "唤醒意图 %s 状态已变为 %q，取消驱动起发", deliveryID, status)
				}
			}
			return nil
		}
	}

	if err := r.store.AuthorizeOutboundAction(ctx, expectedCtrlGen, checks, runtimeStoreScope, txCheck); err != nil {
		return mapOutboundAuthErr(err)
	}
	return nil
}

// checkAgentStartSlotTx 强制单活实例不变量（P0-05）：在既有实例确认退出并清空存活子进程前，
// 严禁对同一 agent_id 启动第二代覆盖旧句柄。
func checkAgentStartSlotTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) error {
	existing, err := loadAgentTx(ctx, tx, agentID)
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil
		}
		return err
	}
	if existing.Agent.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
		if existing.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD || len(existing.LiveChildPIDs) > 0 {
			return spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
				"Agent %s 仍存在未确认退出的受管实例 %s@%d（state=%s, live_pids=%d），禁止覆盖句柄重复启动，请先终止确认退出",
				agentID, existing.Agent.GetInstanceId(), existing.Agent.GetRunEpoch(),
				existing.Agent.GetRuntimeState().String(), len(existing.LiveChildPIDs),
			)
		}
		return nil
	}
	if existing.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
		existing.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED {
		return spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"Agent %s 仍存在活跃实例 %s@%d（state=%s），禁止覆盖句柄重复启动，请先分离或关闭",
			agentID, existing.Agent.GetInstanceId(), existing.Agent.GetRunEpoch(),
			existing.Agent.GetRuntimeState().String(),
		)
	}
	return nil
}

func (r *Runner) collectStopChecks(ctx context.Context, nodeID, swarmID, agentID string) ([]localstore.ScopeStopCheck, error) {
	rawScopes := make([]string, 0, 3)
	if nodeID != "" {
		rawScopes = append(rawScopes, "node:"+nodeID)
	}
	if swarmID != "" {
		rawScopes = append(rawScopes, "swarm:"+swarmID)
	}
	if agentID != "" {
		rawScopes = append(rawScopes, "agent:"+agentID)
	}

	checks := make([]localstore.ScopeStopCheck, 0, len(rawScopes))
	for _, sc := range rawScopes {
		st, ok, err := r.store.GetStopState(ctx, sc)
		if err != nil {
			return nil, err
		}
		if ok && st.DesiredState == "stopped" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "存在生效 STOP 锁(scope=%s epoch=%d): %s", sc, st.StopEpoch, st.Reason)
		}
		var expectedEpoch uint64
		if ok {
			expectedEpoch = st.StopEpoch
		}
		checks = append(checks, localstore.ScopeStopCheck{
			ScopeKey:          sc,
			ExpectedStopEpoch: expectedEpoch,
		})
	}
	return checks, nil
}

func mapOutboundAuthErr(err error) error {
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return err
	}
	if errors.Is(err, localstore.ErrAdmissionClosed) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED, "%s", err.Error())
	}
	if errors.Is(err, localstore.ErrStopped) || errors.Is(err, localstore.ErrRevisionConflict) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE, "%s", err.Error())
	}
	return err
}

func launchMatchesStopScope(l *OutboundLaunch, scopeKey string) bool {
	switch {
	case l.nodeID != "" && scopeKey == "node:"+l.nodeID:
		return true
	case l.swarmID != "" && scopeKey == "swarm:"+l.swarmID:
		return true
	case l.agentID != "" && scopeKey == "agent:"+l.agentID:
		return true
	default:
		return false
	}
}

// SaveOpResultInTx 在调用方持有的复合控制事务（如 TriggerStopAtomic）内原子记录操作幂等结果（NEW-P0-01）。
func (r *Runner) SaveOpResultInTx(ctx context.Context, tx *localstore.ScopedTx, key *nervv1.OpKey, agentID, opKind string, res *nervv1.OpResult) error {
	return saveOpResultTx(ctx, tx, key, agentID, opKind, "", res, r.now())
}

// ListPendingRequestEntries 列出指定 Agent 当前挂起的全部原生请求条目（含原生过期时间）。
func (r *Runner) ListPendingRequestEntries(ctx context.Context, agentID string) ([]PendingRequestEntry, error) {
	var out []PendingRequestEntry
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		out, err = listPendingRequestEntriesTx(ctx, tx, agentID)
		return err
	})
	return out, err
}

// ListPendingRequests 列出指定 Agent 当前挂起的全部原生权限请求键与卡片 ID。
func (r *Runner) ListPendingRequests(ctx context.Context, agentID string) ([]*nervv1.RequestKey, []string, error) {
	var rks []*nervv1.RequestKey
	var cids []string
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		rks, cids, err = listPendingRequestsTx(ctx, tx, agentID)
		return err
	})
	return rks, cids, err
}

// ListPendingWakeIntents 列出指定 Agent 处于 PENDING/SUBMITTING/UNKNOWN 的唤醒意图供启动对账。
func (r *Runner) ListPendingWakeIntents(ctx context.Context, agentID string) ([]WakeIntentRecord, error) {
	var out []WakeIntentRecord
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		out, err = listPendingWakeIntentsTx(ctx, tx, agentID)
		return err
	})
	return out, err
}

// MarkWakeIntentStatus 更新唤醒意图状态（供启动对账收口）。
func (r *Runner) MarkWakeIntentStatus(ctx context.Context, deliveryID, status string) error {
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return updateWakeIntentStatusTx(ctx, tx, deliveryID, status, r.now())
	})
}

// ResetInterlock 人工清除某 Agent 的时间窗联锁阻塞。
func (r *Runner) ResetInterlock(ownerID, nodeID, agentID string) {
	r.interlock.Reset(interlock.Key{OwnerID: ownerID, NodeID: nodeID, AgentID: agentID})
}

func (r *Runner) checkStopped(ctx context.Context, nodeID, swarmID, agentID string) (bool, uint64, string, error) {
	scopes := make([]string, 0, 3)
	if nodeID != "" {
		scopes = append(scopes, "node:"+nodeID)
	}
	if swarmID != "" {
		scopes = append(scopes, "swarm:"+swarmID)
	}
	if agentID != "" {
		scopes = append(scopes, "agent:"+agentID)
	}
	for _, sc := range scopes {
		st, ok, err := r.store.GetStopState(ctx, sc)
		if err != nil {
			return false, 0, "", err
		}
		if ok && st.DesiredState == "stopped" {
			return true, st.StopEpoch, st.Reason, nil
		}
	}
	return false, 0, "", nil
}

func agentMatchesStopScope(agent *nervv1.Agent, scopeKey string) bool {
	if agent == nil {
		return false
	}
	switch {
	case scopeKey == "node:"+agent.GetNodeId():
		return true
	case scopeKey == "swarm:"+agent.GetSwarmId():
		return true
	case scopeKey == "agent:"+agent.GetAgentId():
		return true
	default:
		return false
	}
}

func (r *Runner) resolveDriver(name string) (spi.HarnessDriver, error) {
	if r.drivers == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "DriverRegistry 未装配")
	}
	d, ok := r.drivers.Get(name)
	if !ok || d == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未注册 HarnessDriver：%q", name)
	}
	return d, nil
}

// RecordCardResultWithState 在单个本地控制事务内原子持久化待回报 card.result、操作幂等账本与挂起请求收口（P1-07）。
func (r *Runner) RecordCardResultWithState(
	ctx context.Context,
	agentID string,
	rk *nervv1.RequestKey,
	opKey *nervv1.OpKey,
	opRes *nervv1.OpResult,
	ev *nervv1.CardResultReportedEvent,
) error {
	now := r.now()
	var nextState nervv1.RuntimeState
	var stateChanged bool

	err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		if err := savePendingCardResultTx(ctx, tx, ev, now); err != nil {
			return err
		}
		if opKey != nil && opRes != nil {
			if err := saveOpResultTx(ctx, tx, opKey, agentID, "card_dispatch", "", opRes, now); err != nil {
				return err
			}
		}
		if agentID == "" {
			return nil
		}
		rec, err := loadAgentTx(ctx, tx, agentID)
		if err != nil {
			return err
		}
		if rk != nil && ev.GetFinalState() != nervv1.CardState_CARD_STATE_UNKNOWN {
			if err := deletePendingRequestTx(ctx, tx, rk); err != nil {
				return err
			}
		}
		switch ev.GetFinalState() {
		case nervv1.CardState_CARD_STATE_APPLIED:
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED && rec.Agent.GetBlockedReason() == "awaiting_human" {
				if rec.Agent.GetTurnOpen() {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
				} else {
					rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_WAITING
				}
				rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
				rec.Agent.BlockedReason = ""
			}
		case nervv1.CardState_CARD_STATE_UNKNOWN:
			rec.Agent.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
			rec.Agent.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
			rec.Agent.BlockedReason = "permission_unknown"
		}
		nextState = rec.Agent.GetRuntimeState()
		stateChanged = true
		return saveAgentTx(ctx, tx, rec, now)
	})
	if err == nil && stateChanged {
		r.emitState(agentID, nextState)
	}
	return err
}

// MarkCardResultReported 在 ControlBus 确认发布成功后标记该 card.result 已回报。
func (r *Runner) MarkCardResultReported(ctx context.Context, cardID string, cardRev uint64) error {
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return markCardResultReportedTx(ctx, tx, cardID, cardRev, r.now())
	})
}

// LoadCardResult 查询已落盘的 card.result 及其回报状态（用于幂等重发未回报终态，严禁重调驱动）。
func (r *Runner) LoadCardResult(ctx context.Context, cardID string, cardRev uint64) (*nervv1.CardResultReportedEvent, bool, bool, error) {
	var ev *nervv1.CardResultReportedEvent
	var found, reported bool
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		ev, found, reported, err = loadPendingCardResultTx(ctx, tx, cardID, cardRev)
		return err
	})
	return ev, found, reported, err
}

// ListUnreportedCardResults 列出全部已决但尚未成功上报 ControlBus 的 card.result（供启动对账重发）。
func (r *Runner) ListUnreportedCardResults(ctx context.Context) ([]*nervv1.CardResultReportedEvent, error) {
	var out []*nervv1.CardResultReportedEvent
	err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		var err error
		out, err = listUnreportedCardResultsTx(ctx, tx)
		return err
	})
	return out, err
}

// RecordOpResult 持久化某项操作键的终态回执（供 Supervisor 跨进程权限回送等幂等去重）。
func (r *Runner) RecordOpResult(ctx context.Context, key *nervv1.OpKey, agentID, opKind string, res *nervv1.OpResult) error {
	return r.persistOpResult(ctx, key, agentID, opKind, "", res)
}

func (r *Runner) persistOpResult(ctx context.Context, key *nervv1.OpKey, agentID, opKind, deliveryID string, res *nervv1.OpResult) error {
	return r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		return saveOpResultTx(ctx, tx, key, agentID, opKind, deliveryID, res, r.now())
	})
}

func (r *Runner) registerWaiter(agentID string) (uint64, chan struct{}) {
	ch := make(chan struct{}, 1)
	r.waitersMu.Lock()
	r.nextWID++
	id := r.nextWID
	if r.waiters[agentID] == nil {
		r.waiters[agentID] = make(map[uint64]chan struct{})
	}
	r.waiters[agentID][id] = ch
	r.waitersMu.Unlock()
	return id, ch
}

func (r *Runner) unregisterWaiter(agentID string, wid uint64) {
	r.waitersMu.Lock()
	if subs := r.waiters[agentID]; subs != nil {
		delete(subs, wid)
		if len(subs) == 0 {
			delete(r.waiters, agentID)
		}
	}
	r.waitersMu.Unlock()
}

func (r *Runner) notifyWaiters(agentID string) {
	r.waitersMu.Lock()
	defer r.waitersMu.Unlock()
	for _, ch := range r.waiters[agentID] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (r *Runner) emitState(agentID string, state nervv1.RuntimeState) {
	if r.onStateChanged != nil {
		r.onStateChanged(agentID, state)
	}
	r.stateCbMu.RLock()
	cb := r.onAgentStateChanged
	r.stateCbMu.RUnlock()
	if cb != nil && agentID != "" {
		cb(agentID)
	}
}

func extractFrames(rows []inboxRow) []*nervv1.DeliveryFrame {
	out := make([]*nervv1.DeliveryFrame, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.Frame)
	}
	return out
}

func coalesceDeliveryBatch(rows []inboxRow, deliveryID string) *nervv1.DeliveryFrame {
	if len(rows) == 1 {
		cp := proto.Clone(rows[0].Frame).(*nervv1.DeliveryFrame)
		cp.DeliveryId = deliveryID
		cp.Payload = formatInboxRowPayload(rows[0])
		return cp
	}
	var payload []byte
	var lastEventRef *nervv1.EventRef
	var lastEventURI string
	var metaFrame *nervv1.DeliveryFrame
	for i, row := range rows {
		if i > 0 {
			payload = append(payload, '\n')
		}
		payload = append(payload, formatInboxRowPayload(row)...)
		if row.Frame.GetEventRef() != nil {
			lastEventRef = row.Frame.GetEventRef()
		}
		if row.Frame.GetEventUri() != "" {
			lastEventURI = row.Frame.GetEventUri()
		}
		if row.Frame.GetContentKind() != "turn0_role_card" && row.Frame.GetContentKind() != "handoff_snapshot" {
			metaFrame = row.Frame
		}
	}
	if metaFrame == nil {
		metaFrame = rows[0].Frame
	}
	return &nervv1.DeliveryFrame{
		FrameVersion:   DeliveryFrameVersion,
		AuthorityClass: metaFrame.GetAuthorityClass(),
		From:           metaFrame.GetFrom(),
		OwnerId:        metaFrame.GetOwnerId(),
		Trust:          metaFrame.GetTrust(),
		SourceDomains:  append([]string(nil), metaFrame.GetSourceDomains()...),
		ContentKind:    "coalesced_batch",
		EventRef:       lastEventRef,
		EventUri:       lastEventURI,
		MaxBytes:       DefaultFrameMaxBytes,
		DeliveryId:     deliveryID,
		Payload:        payload,
	}
}

func endpointPathForRole(role nervv1.McpEndpointRole) string {
	switch role {
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER_SEARCH:
		return "/mcp/v1/worker-search"
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GARDENER:
		return "/mcp/v1/gardener"
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER:
		return "/mcp/v1/gatekeeper"
	default:
		return "/mcp/v1/worker"
	}
}

func closeReasonBlockedLabel(r nervv1.TurnCloseReason) string {
	switch r {
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED:
		return "aborted"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED:
		return "truncated"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED:
		return "limit_reached"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CONTEXT_OVERFLOW:
		return "context_overflow"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED:
		return "crashed"
	default:
		return "turn_state_unknown"
	}
}

func acceptedResult(key *nervv1.OpKey, authorityID string, level nervv1.EvidenceLevel, deliveryID string) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:    key,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         key,
			EvidenceLevel: level,
			AuthorityId:   authorityID,
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: level,
				DeliveryId:    deliveryID,
			},
		},
	}
}

func rejectedResult(key *nervv1.OpKey, code nervv1.ErrorCode, reason string) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:       key,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorCode: code,
		Reason:    reason,
	}
}

func unknownResult(key *nervv1.OpKey, reason string) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:       key,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
		Reason:    reason,
	}
}
