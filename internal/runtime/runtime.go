// Package runtime 是 M4（runtime-mcp）的统一装配门面，向 internal/app 组合根导出：
//   - Migrations()：M4 独占表 Schema 迁移
//   - New(Config)：一键组装共享 local-state.db、回路联锁、双谓词 AgentRunner、Supervisor 与静态 MCP 7/8/10/13 端点池
//   - NewRunner / NewSupervisor / NewMCPPool：独立子组件构造入口
//   - RenderTurn0Header / ExportSkillMarkdown / GoldenHashes：与 nervctl --skill 同源的基线导出
package runtime

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// versionFailClosedSentinel 与 internal/app/node.go resolveAuthoritativeVersions 的 fail-closed 哨兵值严格一致；
	// 严禁写入 CardOpenedEvent 发出毒卡（#307）。
	versionFailClosedSentinel = ^uint64(0)
	defaultCardOpenRetryBase  = 200 * time.Millisecond
	defaultCardOpenRetryCap   = 2 * time.Second
	defaultCardOpenRetryMax   = 16
	cardOpenAttemptTimeout    = 15 * time.Second
)

// errCardOpenObsolete 表示本地挂起请求已过期、已结束或已被更新 CardRev 取代，立即终止 card.open 重试（R7-P1-08）。
var errCardOpenObsolete = errors.New("pending native request expired, resolved, or superseded")

// Config 配置完整的节点侧 M4 运行时栈（Runner + Supervisor + MCP Pool）。
type Config struct {
	NodeID                 string
	AuthorityID            string
	Store                  *localstore.LocalStateDB
	Drivers                spi.DriverRegistry
	ControlBus             spi.ControlBus
	Collab                 spi.CollabEngine
	RefResolver            spi.RefResolver
	Workspace              spi.WorkspaceManager
	EnableOperatorEndpoint bool
	AllowedOrigins         []string
	SwarmEnvelope          mcp.SwarmEnvelopePolicy
	DraftWaitHardCap       time.Duration
	DraftClientLease       time.Duration
	DefaultBridgedParkWait time.Duration
	MaxBridgedParkWait     time.Duration
	AutoStreamFacts        bool
	OnSurfaceDetailChunk   func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk)
	Interlock              interlock.Config
	VersionProvider        supervisor.VersionProvider
	AuthorizeDispatch      supervisor.DispatchAuthorizer
	SupportedFeatures      []string
	ControlConsumerName    string
	ControlSubject         string
	CardResultSubject           string
	CardOpenSubject             string
	CardOpenRetryInitialBackoff time.Duration
	CardOpenRetryMaxAttempts    int
	Now                         func() time.Time
}

// Runtime 持有已互相接线的 M4 核心实例，供 internal/app 组合根托管生命周期。
type Runtime struct {
	Runner              *delivery.Runner
	Supervisor          *supervisor.Supervisor
	MCPPool             *mcp.Pool
	Interlock           *interlock.Limiter
	stopCardOpenRetries func()
}

// Migrations 返回 M4 在 local-state.db 中的独占表迁移列表。
func Migrations() []localstore.Migration {
	return delivery.Migrations()
}

// New 一键创建并互相接线 M4 AgentRunner、Supervisor 与 MCP 7/8/10/13 静态端点池。
func New(cfg Config) (*Runtime, error) {
	if cfg.Now != nil && cfg.Interlock.Now == nil {
		cfg.Interlock.Now = cfg.Now
	}
	lim := interlock.New(cfg.Interlock)

	// 先构建 MCP 端点池（延迟绑定 Runner 指针），以将 EndpointMeta 与 RoleHeader 接入 Runner。
	poolCfg := mcp.PoolConfig{
		AuthorityID:            cfg.AuthorityID,
		NodeID:                 cfg.NodeID,
		EnableOperatorEndpoint: cfg.EnableOperatorEndpoint,
		AllowedOrigins:         cfg.AllowedOrigins,
		Store:                  cfg.Store,
		Collab:                 cfg.Collab,
		RefResolver:            cfg.RefResolver,
		Workspace:              cfg.Workspace,
		SwarmEnvelope:          cfg.SwarmEnvelope,
		Now:                    cfg.Now,
	}

	var supRef *supervisor.Supervisor
	var poolRef *mcp.Pool
	var runnerRef *delivery.Runner

	retryBase := cfg.CardOpenRetryInitialBackoff
	if retryBase <= 0 {
		retryBase = defaultCardOpenRetryBase
	}
	retryCap := defaultCardOpenRetryCap
	if retryBase > retryCap {
		retryCap = retryBase
	}
	retryMax := cfg.CardOpenRetryMaxAttempts
	if retryMax <= 0 {
		retryMax = defaultCardOpenRetryMax
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	retryCtx, retryCancel := context.WithCancel(context.Background())
	var retryMu sync.Mutex
	retryClosed := false
	var retryWG sync.WaitGroup
	stopRetries := func() {
		retryMu.Lock()
		if !retryClosed {
			retryClosed = true
			retryCancel()
		}
		retryMu.Unlock()
		retryWG.Wait()
	}

	isCardOpenStillValid := func(callCtx context.Context, agentID string, rk *nervv1.RequestKey, expiresAt time.Time) error {
		now := nowFn()
		if !expiresAt.IsZero() && !now.Before(expiresAt) {
			return errCardOpenObsolete
		}
		if runnerRef == nil {
			return nil
		}
		entries, lErr := runnerRef.ListPendingRequestEntries(callCtx, agentID)
		if lErr != nil {
			return lErr
		}
		if !hasMatchingPendingRequest(entries, rk, now) {
			return errCardOpenObsolete
		}
		return nil
	}

	tryReportCardOpen := func(callCtx context.Context, agentID string, cardID string, rk *nervv1.RequestKey, kind nervv1.BlockedKind, expiresAt time.Time, options []*nervv1.PermissionOption) error {
		if supRef == nil || rk == nil {
			return nil
		}
		// R7-P1-08：版本读取前先校验请求仍未过期且仍在本地挂起（含完整 10 元组 CardRev）。
		if err := isCardOpenStillValid(callCtx, agentID, rk, expiresAt); err != nil {
			return err
		}
		ev := &nervv1.CardOpenedEvent{
			CardId:        cardID,
			CardRev:       rk.GetCardRev(),
			Kind:          kind,
			OwnerId:       rk.GetOwnerId(),
			AuthorityId:   cfg.AuthorityID,
			RequestKey:    rk,
			RequestDigest: rk.GetRequestDigest(),
			OptionsDigest: rk.GetOptionsDigest(),
			TargetNodeId:  cfg.NodeID,
		}
		if cfg.VersionProvider != nil {
			resRev, polRev, pairEpoch := cfg.VersionProvider(callCtx, agentID)
			// #307：跨广域网瞬态超时返回 ^uint64(0) fail-closed 哨兵值时严禁写入 CardOpenedEvent 发出毒卡！
			if resRev == versionFailClosedSentinel || polRev == versionFailClosedSentinel || pairEpoch == versionFailClosedSentinel {
				return errors.New("version provider returned fail-closed sentinel")
			}
			ev.ResourceRev = resRev
			ev.PolicyRev = polRev
			ev.PairingEpoch = pairEpoch
		}
		// R7-P1-08：高延迟 VersionProvider 返回之后、真正上报 card.open 之前必须二次复核未过期、未结束且未被新 CardRev 取代！
		if err := isCardOpenStillValid(callCtx, agentID, rk, expiresAt); err != nil {
			return err
		}
		pubCtx := callCtx
		var pubCancel context.CancelFunc
		if !expiresAt.IsZero() {
			rem := expiresAt.Sub(nowFn())
			if rem <= 0 {
				return errCardOpenObsolete
			}
			ev.ExpiresAt = timestamppb.New(expiresAt)
			pubCtx, pubCancel = context.WithTimeout(callCtx, rem)
			defer pubCancel()
		}
		return supRef.ReportNativeRequestOpenWithOptions(pubCtx, ev, options)
	}

	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:                 cfg.NodeID,
		AuthorityID:            cfg.AuthorityID,
		Store:                  cfg.Store,
		Drivers:                cfg.Drivers,
		Interlock:              lim,
		DraftWaitHardCap:       cfg.DraftWaitHardCap,
		DraftClientLease:       cfg.DraftClientLease,
		DefaultBridgedParkWait: cfg.DefaultBridgedParkWait,
		MaxBridgedParkWait:     cfg.MaxBridgedParkWait,
		AutoStreamFacts:        cfg.AutoStreamFacts,
		OnSurfaceDetailChunk:   cfg.OnSurfaceDetailChunk,
		OnTurnAutoReply: func(callCtx context.Context, reply delivery.TurnAutoReply) {
			if cfg.Collab == nil {
				return
			}
			_ = submitTurnAutoReplyWithRunner(callCtx, cfg.AuthorityID, cfg.NodeID, cfg.Collab, runnerRef, nowFn, reply)
		},
		Now:                    cfg.Now,
		CardIDFunc:             delivery.DeterministicNativeCardID,
		RoleHeaderFunc:         mcp.RenderTurn0Header,
		EndpointMetaFunc: func(role nervv1.McpEndpointRole) (string, string) {
			if poolRef != nil {
				return poolRef.EndpointMeta(role)
			}
			ep := mcp.EndpointPathForRole(role)
			sha, _ := mcp.EndpointToolsSHA256(ep)
			return ep, sha
		},
		OnPendingNativeRequest: func(ctx context.Context, agentID string, req spi.PendingNativeRequest) {
			if supRef == nil || req.RequestKey == nil {
				return
			}
			rkCopy := proto.Clone(req.RequestKey).(*nervv1.RequestKey)
			optsCopy := make([]*nervv1.PermissionOption, len(req.Options))
			for i, o := range req.Options {
				if o != nil {
					optsCopy[i] = proto.Clone(o).(*nervv1.PermissionOption)
				}
			}
			reqCopy := req
			reqCopy.RequestKey = rkCopy
			reqCopy.Options = optsCopy
			if reqCopy.ExpiresAt.IsZero() {
				reqCopy.ExpiresAt = nowFn().Add(delivery.DefaultPendingRequestTTL)
			}
			cardID := delivery.DeterministicNativeCardID(rkCopy)
			if runnerRef != nil && cardID != "" {
				needAttach := true
				if entries, lErr := runnerRef.ListPendingRequestEntries(ctx, agentID); lErr == nil {
					for _, ent := range entries {
						if ent.RequestKey != nil && samePendingRequestKey(ent.RequestKey, rkCopy) {
							if ent.CardID == cardID && !ent.ExpiresAt.IsZero() {
								needAttach = false
							}
							break
						}
					}
				}
				if needAttach {
					_ = runnerRef.AttachCardToPendingRequest(ctx, agentID, cardID, reqCopy)
				}
			}
			if err := tryReportCardOpen(ctx, agentID, cardID, rkCopy, reqCopy.Kind, reqCopy.ExpiresAt, optsCopy); err == nil || errors.Is(err, errCardOpenObsolete) {
				return
			}

			// #307 + R7-P1-08：首次上报因跨广域网瞬态哨兵或传输错误失败时，在受管后台协程内按确定性 CardId 退避幂等重试，
			// 遇过期、已结束或已被更新 CardRev 取代立即终止，绝不发出毒卡、过期卡或双 OPEN 卡！
			retryMu.Lock()
			if retryClosed {
				retryMu.Unlock()
				return
			}
			retryWG.Add(1)
			retryMu.Unlock()

			go func() {
				defer retryWG.Done()
				backoff := retryBase
				for attempt := 0; attempt < retryMax; attempt++ {
					timer := time.NewTimer(backoff)
					select {
					case <-retryCtx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
					attemptCtx, cancel := context.WithTimeout(retryCtx, cardOpenAttemptTimeout)
					err := tryReportCardOpen(attemptCtx, agentID, cardID, rkCopy, reqCopy.Kind, reqCopy.ExpiresAt, optsCopy)
					cancel()
					if err == nil || errors.Is(err, errCardOpenObsolete) {
						return
					}
					backoff *= 2
					if backoff > retryCap {
						backoff = retryCap
					}
				}
			}()
		},
	})
	if err != nil {
		stopRetries()
		return nil, err
	}
	runnerRef = runner

	poolCfg.Runner = runner
	pool, err := mcp.NewPool(poolCfg)
	if err != nil {
		stopRetries()
		_ = runner.Close()
		return nil, err
	}
	poolRef = pool

	sup, err := supervisor.New(supervisor.Config{
		NodeID:              cfg.NodeID,
		AuthorityID:         cfg.AuthorityID,
		Store:               cfg.Store,
		Runner:              runner,
		Drivers:             cfg.Drivers,
		ControlBus:          cfg.ControlBus,
		Workspace:           cfg.Workspace,
		Interlock:           lim,
		VersionProvider:     cfg.VersionProvider,
		AuthorizeDispatch:   cfg.AuthorizeDispatch,
		SupportedFeatures:   cfg.SupportedFeatures,
		ControlConsumerName: cfg.ControlConsumerName,
		ControlSubject:      cfg.ControlSubject,
		CardResultSubject:   cfg.CardResultSubject,
		CardOpenSubject:     cfg.CardOpenSubject,
		Now:                 cfg.Now,
	})
	if err != nil {
		stopRetries()
		_ = runner.Close()
		return nil, err
	}
	supRef = sup

	// 在 rt.Start -> ReconcileOnStartup 执行前完成挂起权限请求关闭回调接线，
	// 确保启动期对账清理及运行期取消/退出清理的挂起权限卡均第一时间上报 Hub 收口。
	runner.SetOnPendingRequestClosed(func(cCtx context.Context, closures []delivery.PendingRequestClosure) {
		if len(closures) == 0 {
			return
		}
		_ = sup.ReportPendingRequestClosed(cCtx, closures)
	})

	return &Runtime{
		Runner:              runner,
		Supervisor:          sup,
		MCPPool:             pool,
		Interlock:           lim,
		stopCardOpenRetries: stopRetries,
	}, nil
}

// Start 执行启动对账并启动跨进程 ControlBus 消费循环。
func (rt *Runtime) Start(ctx context.Context) error {
	return rt.Supervisor.Start(ctx)
}

// SetOnSurfaceDetailChunk 线程安全地注册 L2 实时详细流推送回调，供组合根在实例化后端后接入 EmitSurfaceDetailChunk（B-06）。
func (rt *Runtime) SetOnSurfaceDetailChunk(fn func(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk)) {
	if rt != nil && rt.Runner != nil {
		rt.Runner.SetOnSurfaceDetailChunk(fn)
	}
}

// SetOnAgentStateChanged 线程安全地注册轻量 Agent 状态变更回调（在状态变更/回合开闭/阻塞时触发），
// 供组合根即时将节点运行态同步至 Hub KV。
func (rt *Runtime) SetOnAgentStateChanged(fn func(agentID string)) {
	if rt != nil && rt.Runner != nil {
		rt.Runner.SetOnAgentStateChanged(fn)
	}
}

// Close 有序停止 card.open 后台重试协程并关闭 Supervisor 与 Runner 内部资源。
func (rt *Runtime) Close() error {
	if rt.stopCardOpenRetries != nil {
		rt.stopCardOpenRetries()
	}
	supErr := rt.Supervisor.Close()
	runErr := rt.Runner.Close()
	if supErr != nil {
		return supErr
	}
	return runErr
}

// deterministicNativeCardID 复用 delivery.DeterministicNativeCardID，确保本地挂起表与 Hub 卡片 ID 字节级一致。
func deterministicNativeCardID(rk *nervv1.RequestKey) string {
	return delivery.DeterministicNativeCardID(rk)
}

func samePendingRequestKey(a, b *nervv1.RequestKey) bool {
	if a == nil || b == nil {
		return false
	}
	return a.GetOwnerId() == b.GetOwnerId() &&
		a.GetNodeId() == b.GetNodeId() &&
		a.GetInstanceId() == b.GetInstanceId() &&
		a.GetRunEpoch() == b.GetRunEpoch() &&
		a.GetConnEpoch() == b.GetConnEpoch() &&
		a.GetNativeRequestId() == b.GetNativeRequestId() &&
		a.GetRequestGeneration() == b.GetRequestGeneration() &&
		a.GetCardRev() == b.GetCardRev() &&
		bytes.Equal(a.GetRequestDigest(), b.GetRequestDigest()) &&
		bytes.Equal(a.GetOptionsDigest(), b.GetOptionsDigest())
}

func hasMatchingPendingRequest(entries []delivery.PendingRequestEntry, want *nervv1.RequestKey, now time.Time) bool {
	if want == nil {
		return false
	}
	for _, ent := range entries {
		p := ent.RequestKey
		if p == nil {
			continue
		}
		if !ent.ExpiresAt.IsZero() && !now.Before(ent.ExpiresAt) {
			continue
		}
		// R7-P1-08：严格比对完整 10 元组 RequestKey（含 OwnerId / NodeId / CardRev），杜绝旧 rev1 被 rev2 取代后发出双 OPEN 卡。
		if samePendingRequestKey(p, want) {
			return true
		}
	}
	return false
}

// 以下是供 internal/app 按需独立装配的薄构造与导出入口。

func NewRunner(cfg delivery.Config) (*delivery.Runner, error) {
	return delivery.NewRunner(cfg)
}

func NewSupervisor(cfg supervisor.Config) (*supervisor.Supervisor, error) {
	return supervisor.New(cfg)
}

func NewMCPPool(cfg mcp.PoolConfig) (*mcp.Pool, error) {
	return mcp.NewPool(cfg)
}

func RenderTurn0Header(role string, mode nervv1.PromptMode, customOverride string) (string, error) {
	return mcp.RenderTurn0Header(role, mode, customOverride)
}

func ExportSkillMarkdown() string {
	return mcp.ExportSkillMarkdown()
}

func GoldenHashes() (map[string]string, error) {
	return mcp.GoldenHashes()
}

func BaselineDigest() string {
	return mcp.BaselineDigest()
}
