// Package runtime 是 M4（runtime-mcp）的统一装配门面，向 internal/app 组合根导出：
//   - Migrations()：M4 独占表 Schema 迁移
//   - New(Config)：一键组装共享 local-state.db、回路联锁、双谓词 AgentRunner、Supervisor 与静态 MCP 7/8/10/13 端点池
//   - NewRunner / NewSupervisor / NewMCPPool：独立子组件构造入口
//   - RenderTurn0Header / ExportSkillMarkdown / GoldenHashes：与 nervctl --skill 同源的基线导出
package runtime

import (
	"context"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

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
	DefaultBridgedParkWait time.Duration
	MaxBridgedParkWait     time.Duration
	AutoStreamFacts        bool
	Interlock              interlock.Config
	VersionProvider        supervisor.VersionProvider
	AuthorizeDispatch      supervisor.DispatchAuthorizer
	SupportedFeatures      []string
	ControlConsumerName    string
	ControlSubject         string
	CardResultSubject      string
	CardOpenSubject        string
	Now                    func() time.Time
}

// Runtime 持有已互相接线的 M4 核心实例，供 internal/app 组合根托管生命周期。
type Runtime struct {
	Runner     *delivery.Runner
	Supervisor *supervisor.Supervisor
	MCPPool    *mcp.Pool
	Interlock  *interlock.Limiter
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

	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:                 cfg.NodeID,
		AuthorityID:            cfg.AuthorityID,
		Store:                  cfg.Store,
		Drivers:                cfg.Drivers,
		Interlock:              lim,
		DraftWaitHardCap:       cfg.DraftWaitHardCap,
		DefaultBridgedParkWait: cfg.DefaultBridgedParkWait,
		MaxBridgedParkWait:     cfg.MaxBridgedParkWait,
		AutoStreamFacts:        cfg.AutoStreamFacts,
		Now:                    cfg.Now,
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
			ev := &nervv1.CardOpenedEvent{
				CardRev:       req.RequestKey.GetCardRev(),
				Kind:          req.Kind,
				OwnerId:       req.RequestKey.GetOwnerId(),
				AuthorityId:   cfg.AuthorityID,
				RequestKey:    req.RequestKey,
				RequestDigest: req.RequestKey.GetRequestDigest(),
				OptionsDigest: req.RequestKey.GetOptionsDigest(),
				TargetNodeId:  cfg.NodeID,
			}
			if cfg.VersionProvider != nil {
				ev.ResourceRev, ev.PolicyRev, ev.PairingEpoch = cfg.VersionProvider(ctx, agentID)
			}
			if !req.ExpiresAt.IsZero() {
				ev.ExpiresAt = timestamppb.New(req.ExpiresAt)
			}
			_ = supRef.ReportNativeRequestOpenWithOptions(ctx, ev, req.Options)
		},
	})
	if err != nil {
		return nil, err
	}

	poolCfg.Runner = runner
	pool, err := mcp.NewPool(poolCfg)
	if err != nil {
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
		_ = runner.Close()
		return nil, err
	}
	supRef = sup

	return &Runtime{
		Runner:     runner,
		Supervisor: sup,
		MCPPool:    pool,
		Interlock:  lim,
	}, nil
}

// Start 执行启动对账并启动跨进程 ControlBus 消费循环。
func (rt *Runtime) Start(ctx context.Context) error {
	return rt.Supervisor.Start(ctx)
}

// Close 有序关闭 Supervisor 与 Runner 内部资源。
func (rt *Runtime) Close() error {
	supErr := rt.Supervisor.Close()
	runErr := rt.Runner.Close()
	if supErr != nil {
		return supErr
	}
	return runErr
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
