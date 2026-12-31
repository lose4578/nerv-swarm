package app

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/arbiter"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/launcher"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
	"github.com/lose4578/nerv-swarm/vnext/storage"
	"github.com/lose4578/nerv-swarm/vnext/transport"
	"github.com/lose4578/nerv-swarm/vnext/worktree"
)

// Version 为 nerv-swarm 单二进制与 Headless 运行时版本号。
const Version = "v0.1.5"

const defaultArbiterEvalInterval = 30 * time.Second

// Config 定义 Runtime 组合根初始化配置。
type Config struct {
	DataDir      string
	WorkDir      string
	ListenAddr   string
	NodeID       string
	OwnerID      string
	Runner       core.Runner
	Auth         core.Authenticator
	Authorizer   core.Authorizer
	DebateRunner mcp.DebateRunner
	WaitTimeout  time.Duration

	// 可选装配扩展字段（零值均走默认行为）。
	WorktreeBaseDir    string
	DefaultHarness     string
	DefaultModel       string
	DefaultEffort      string
	DebateRoundTimeout time.Duration
	SpillThreshold     int
	TempDir            string
	VerdictHandler     mcp.VerdictHandler
	PoolProvider       mcp.PoolProvider
	LauncherConfig     launcher.Config
	HarnessEnv         map[string]launcher.HarnessEnvSpec
	CustomLaunchers    map[string]launcher.CustomSpec

	// Cut 3：Fresh Arbiter 动态裁决装配选项。
	ArbiterConfig       arbiter.Config
	ArbiterExecutor     arbiter.ArbiterExecutor
	ArbiterEvalInterval time.Duration

	// Cut 4：纯 Headless 玻璃观察窗 API 与可插拔 Auth 配置。
	AuthToken            string
	CORSAllowOrigin      string
	WebDir               string    // 可选：本地静态前端构建目录路径（留空则保持纯 Headless 零改动）
	LogWriter            io.Writer // 可选简洁运维生命周期日志输出（默认 io.Discard，确保测试与 mcp stdio 静默）
	DetachHoldersOnClose bool      // 退出时仅断开 holder 控制连接并保留受管进程树存活（默认 false，保持 killAll）

	// Cut 4：单机默认零开销或嵌入式 NATS/LeafNode 透明多机池配置。
	PoolMode             string // "" / "local"（默认零 NATS 开销）| "hub" | "leaf"
	LeafListenAddr       string
	HubURL               string
	PoolToken            string
	AdvertiseHTTPAddr    string
	PoolClientListenAddr string
	PoolMaxAgents        int
	PoolAnnounceInterval time.Duration
	PoolNodeTTL          time.Duration
}

// SwarmStatusView 描述只读 /status 响应中单个蜂群的实时视图。
type SwarmStatusView struct {
	Swarm   core.SwarmInfo   `json:"swarm"`
	Head    int64            `json:"head"`
	Members []core.AgentInfo `json:"members"`
	Debates []core.Debate    `json:"debates"`
}

// StatusResponse 描述只读 /status JSON 观察窗快照。
type StatusResponse struct {
	Version      string            `json:"version"`
	NodeID       string            `json:"node_id"`
	OwnerID      string            `json:"owner_id"`
	WorkDir      string            `json:"work_dir"`
	ListenAddr   string            `json:"listen_addr"`
	StartedAt    time.Time         `json:"started_at"`
	ActiveAgents int               `json:"active_agents"`
	Swarms       []SwarmStatusView `json:"swarms"`
}

// DefaultDataDir 返回默认单机状态目录：优先读取 NERV_SWARM_DATA_DIR，
// 其次回退 NERV_DATA_DIR，均未设置时使用 ~/.nerv-swarm。
func DefaultDataDir() (string, error) {
	for _, envKey := range []string{"NERV_SWARM_DATA_DIR", "NERV_DATA_DIR"} {
		if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" {
			if strings.HasPrefix(raw, "~/") {
				home, err := os.UserHomeDir()
				if err != nil {
					return "", fmt.Errorf("解析用户主目录失败: %w", err)
				}
				return filepath.Join(home, raw[2:]), nil
			}
			return raw, nil
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("解析用户主目录失败: %w", err)
	}
	return filepath.Join(home, ".nerv-swarm"), nil
}

// Runtime 是 NERV vNext 纯 Headless 运行时的极薄组合根，统一装配存储、事件总线、
// 工作树隔离、纯标准库超薄执行器、透明单机/多机资源池、Fresh Arbiter、MCP 内核与观测 API。
type Runtime struct {
	dataDir              string
	workDir              string
	nodeID               string
	ownerID              string
	listenAddr           string
	baseURL              string
	mcpBaseURL           string
	authToken            string
	defaultModel         string
	defaultEffort        string
	spillThreshold       int
	detachHoldersOnClose bool
	startedAt            time.Time

	rawStore     *storage.SQLiteStore
	store        core.Store
	rawBus       *core.MemoryBus
	bus          *deliveryBus
	traceHub     *core.TraceHub
	delivery     *deliveryPump
	wtAdapter    *WorktreeAdapter
	worktree     core.WorktreeManager
	rawRunner     core.Runner
	poolRunner    core.Runner
	ownedLauncher *launcher.Launcher
	runner        *observingRunner
	pool         transport.Pool
	localPool    *transport.LocalPool
	meshPool     *transport.MeshPool
	poolProvider mcp.PoolProvider
	auth         core.Authenticator
	authz        core.Authorizer
	arbiter      *arbiter.Engine
	engine       *mcp.Engine
	apiServer    *api.Server
	webDir       string
	webStatic    *webStaticServer
	handler      http.Handler
	httpServer   *http.Server
	httpWG       sync.WaitGroup

	tracker *footprintTracker

	logMu      sync.Mutex
	logWriter  io.Writer
	seenSwarms map[string]struct{}

	reviveMu       sync.Mutex
	reviveInFlight map[string]*reviveFlight
	sliceMetaMu    sync.Mutex
	savedSliceMeta map[string]savedSliceMeta

	watchCtx    context.Context
	watchCancel context.CancelFunc
	watchWG     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// New 装配 SQLiteStore、MemoryBus、WorktreeAdapter、TransportPool、Arbiter、MCP Engine 与 Headless HTTP/API 服务。
func New(ctx context.Context, cfg Config) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.ArbiterEvalInterval < 0 {
		return nil, fmt.Errorf("%w: ArbiterEvalInterval 不能为负数 (%s)", core.ErrInvalidArgument, cfg.ArbiterEvalInterval)
	}
	waitTimeout, err := resolveWaitTimeout(cfg.WaitTimeout)
	if err != nil {
		return nil, err
	}
	evalInterval := cfg.ArbiterEvalInterval
	if evalInterval == 0 {
		evalInterval = defaultArbiterEvalInterval
	}

	dataDir, err := resolveDataDir(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	workDir, err := resolveWorkDir(cfg.WorkDir)
	if err != nil {
		return nil, err
	}
	webStatic, err := newWebStaticServer(cfg.WebDir)
	if err != nil {
		return nil, err
	}
	cleanupWebStatic := true
	defer func() {
		if cleanupWebStatic && webStatic != nil {
			_ = webStatic.Close()
		}
	}()

	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = "local"
	}
	ownerID := strings.TrimSpace(cfg.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}

	auth, authz, artifactAuth, artifactAuthz, artifactClientToken, err := resolveAuthComponents(cfg, ownerID)
	if err != nil {
		return nil, err
	}

	rawStore, err := storage.OpenSQLiteStore(ctx, dataDir)
	if err != nil {
		return nil, fmt.Errorf("初始化存储底座失败: %w", err)
	}
	cleanupStore := true
	defer func() {
		if cleanupStore {
			_ = rawStore.Close()
		}
	}()

	rawBus, err := core.NewMemoryBus(0)
	if err != nil {
		return nil, fmt.Errorf("初始化内存事件总线失败: %w", err)
	}
	bus := &deliveryBus{MemoryBus: rawBus}
	traceHub := core.NewTraceHub(0)

	wtAdapter := NewWorktreeAdapter(worktree.NewManager(cfg.WorktreeBaseDir))

	rawRunner := cfg.Runner
	var ownedLauncher *launcher.Launcher
	if rawRunner == nil {
		lcfg := cfg.LauncherConfig
		if strings.TrimSpace(lcfg.StateDir) == "" {
			lcfg.StateDir = filepath.Join(dataDir, "runtime")
		}
		if strings.TrimSpace(lcfg.NodeID) == "" {
			lcfg.NodeID = nodeID
		}
		if len(cfg.HarnessEnv) > 0 {
			mergedEnv := make(map[string]launcher.HarnessEnvSpec, len(lcfg.HarnessEnv)+len(cfg.HarnessEnv))
			maps.Copy(mergedEnv, lcfg.HarnessEnv)
			maps.Copy(mergedEnv, cfg.HarnessEnv)
			lcfg.HarnessEnv = mergedEnv
		}
		if len(cfg.CustomLaunchers) > 0 {
			mergedCustom := make(map[string]launcher.CustomSpec, len(lcfg.CustomSpecs)+len(cfg.CustomLaunchers))
			maps.Copy(mergedCustom, lcfg.CustomSpecs)
			maps.Copy(mergedCustom, cfg.CustomLaunchers)
			lcfg.CustomSpecs = mergedCustom
		}
		ownedLauncher, err = launcher.New(lcfg)
		if err != nil {
			return nil, fmt.Errorf("初始化执行器失败: %w", err)
		}
		rawRunner = ownedLauncher
	}
	cleanupLauncher := true
	defer func() {
		if cleanupLauncher && ownedLauncher != nil {
			_ = ownedLauncher.Close(context.Background())
		}
	}()

	listenAddr := strings.TrimSpace(cfg.ListenAddr)
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("监听 HTTP 地址 %s 失败: %w", listenAddr, err)
	}
	cleanupListener := true
	defer func() {
		if cleanupListener {
			_ = ln.Close()
		}
	}()

	actualAddr := ln.Addr().String()
	baseURL := "http://" + normalizeConnectAddr(actualAddr)
	mcpBaseURL := resolveMCPBaseURL(cfg.AdvertiseHTTPAddr, baseURL)

	watchCtx, watchCancel := context.WithCancel(context.Background())
	cleanupWatch := true
	defer func() {
		if cleanupWatch {
			watchCancel()
		}
	}()

	logWriter := cfg.LogWriter
	if logWriter == nil {
		logWriter = io.Discard
	}

	tracker := newFootprintTracker(rawStore, wtAdapter)
	bus.tracker = tracker
	rt := &Runtime{
		dataDir:              dataDir,
		workDir:              workDir,
		nodeID:               nodeID,
		ownerID:              ownerID,
		listenAddr:           actualAddr,
		baseURL:              baseURL,
		mcpBaseURL:           mcpBaseURL,
		authToken:            strings.TrimSpace(cfg.AuthToken),
		defaultModel:         strings.TrimSpace(cfg.DefaultModel),
		defaultEffort:        strings.TrimSpace(cfg.DefaultEffort),
		spillThreshold:       cfg.SpillThreshold,
		detachHoldersOnClose: cfg.DetachHoldersOnClose,
		startedAt:            time.Now().UTC(),
		rawStore:             rawStore,
		rawBus:               rawBus,
		bus:                  bus,
		traceHub:             traceHub,
		wtAdapter:            wtAdapter,
		worktree:             wtAdapter,
		rawRunner:            rawRunner,
		ownedLauncher:        ownedLauncher,
		poolProvider:         cfg.PoolProvider,
		auth:                 auth,
		authz:                authz,
		tracker:              tracker,
		logWriter:            logWriter,
		seenSwarms:           make(map[string]struct{}),
		reviveInFlight:       make(map[string]*reviveFlight),
		savedSliceMeta:       make(map[string]savedSliceMeta),
		watchCtx:             watchCtx,
		watchCancel:          watchCancel,
	}

	pool, localPool, meshPool, err := buildTransportPool(
		cfg, nodeID, baseURL, artifactClientToken, rawRunner, rawStore,
		func() int {
			if rt.runner == nil {
				return 0
			}
			return rt.runner.activeCount()
		},
	)
	if err != nil {
		return nil, err
	}
	rt.pool = pool
	rt.localPool = localPool
	rt.meshPool = meshPool
	rt.poolRunner = pool.Runner()

	var resolveAgentNode func(string) (string, bool)
	if meshPool != nil {
		resolveAgentNode = meshPool.PooledRunner().NodeOf
	}
	bus.onSwarmEvent = rt.handleSwarmEvent
	baseStore := &footprintStore{
		Store:            pool.Store(),
		tracker:          tracker,
		resolveAgentNode: resolveAgentNode,
		onAgentSaved: func(ag core.AgentInfo) {
			if rt.runner != nil {
				rt.runner.syncAgentMeta(ag)
			}
			if rt.delivery != nil {
				rt.delivery.syncAgentMeta(ag)
			}
			switch ag.State {
			case core.AgentStateKilled:
				rt.clearSavedSliceMeta(ag.SwarmID, ag.Name)
				if rt.arbiter != nil {
					rt.arbiter.UntrackAgent(ag.SwarmID, ag.Name)
				}
			case core.AgentStateStopped:
				rt.rememberSliceMetaFromArbiter(ag.SwarmID, ag.Name)
				if rt.arbiter != nil {
					rt.arbiter.UntrackAgent(ag.SwarmID, ag.Name)
				}
			}
		},
		onMessageDone: func(msg core.Message) {
			if rt.arbiter == nil {
				return
			}
			rt.arbiter.RecordProgress(msg.SwarmID, msg.SenderName, arbiter.ProgressReport{
				Kind:        "post_done",
				ArtifactURI: firstArtifactURI(msg.SpilledURI, msg.Refs),
				ObservedAt:  msg.CreatedAt,
			})
		},
	}
	rt.store = &turnActivityStore{
		Store: baseStore,
		onAgentPosted: func(swarmID, agentName string, done bool) {
			if rt.runner != nil {
				rt.runner.markPosted(swarmID, agentName, done)
			}
		},
		onBoardMessage: func(msg core.Message) {
			if rt.traceHub == nil || rt.runner == nil {
				return
			}
			if agentID, ok := rt.runner.agentIDFor(msg.SwarmID, msg.SenderName); ok {
				text := msg.Text
				if msg.Summary != "" {
					text = msg.Summary
				}
				rt.traceHub.Publish(core.TraceEvent{
					SwarmID:   msg.SwarmID,
					AgentID:   agentID,
					AgentName: msg.SenderName,
					Kind:      core.TraceKindBoardPost,
					Text:      text,
					TS:        msg.CreatedAt,
				})
			}
		},
	}

	rt.runner = &observingRunner{
		Runner:     rt.poolRunner,
		rt:         rt,
		sessions:   make(map[string]trackedSession),
		turnStates: make(map[string]*workerTurnState),
	}

	rt.delivery = newDeliveryPump(watchCtx, rawBus, rt.runner, func(swarmID, agentName string) bool {
		return rt.engine != nil && rt.engine.IsWaiting(swarmID, agentName)
	})
	rt.delivery.onReviveNeeded = rt.reviveAgent
	rt.delivery.onTargetStopped = rt.markTargetStoppedAfterDeliveryFailure
	rt.delivery.logf = rt.logf
	bus.pump = rt.delivery

	arbCfg := cfg.ArbiterConfig
	if arbCfg.Store == nil {
		arbCfg.Store = rt.store
	}
	if arbCfg.Runner == nil {
		arbCfg.Runner = rt.runner
	}
	if arbCfg.Bus == nil {
		arbCfg.Bus = bus
	}
	if arbCfg.Worktree == nil {
		arbCfg.Worktree = wtAdapter
	}
	if strings.TrimSpace(arbCfg.MCPBaseURL) == "" {
		arbCfg.MCPBaseURL = mcpBaseURL
	}
	arbMCPBase := strings.TrimRight(strings.TrimSpace(arbCfg.MCPBaseURL), "/")
	if arbCfg.ArbiterEndpointFunc == nil && arbMCPBase != "" {
		arbCfg.ArbiterEndpointFunc = func(swarmID, arbiterName string) (string, func()) {
			if rt.engine == nil {
				return "", nil
			}
			effOwner := rt.ownerID
			if sw, swErr := rt.rawStore.GetSwarm(context.Background(), swarmID); swErr == nil && strings.TrimSpace(sw.OwnerID) != "" {
				effOwner = sw.OwnerID
			}
			tok := rt.engine.RegisterSessionToken(mcp.SessionBinding{
				SwarmID:   swarmID,
				AgentName: arbiterName,
				Role:      core.AgentRoleArbiter,
				OwnerID:   effOwner,
			})
			return arbMCPBase + mcp.AttributedHTTPPath(tok, mcp.RoleArbiter), func() {
				rt.engine.RevokeSessionToken(tok)
			}
		}
	}
	if arbCfg.WorkerEndpointFunc == nil && arbMCPBase != "" {
		arbCfg.WorkerEndpointFunc = func(swarmID, agentName string, role core.AgentRole, ownerID string) (string, func()) {
			if rt.engine == nil {
				return "", nil
			}
			effRole := role
			if effRole != core.AgentRoleVerifier {
				effRole = core.AgentRoleWorker
			}
			effOwner := strings.TrimSpace(ownerID)
			if effOwner == "" {
				effOwner = rt.ownerID
			}
			tok := rt.engine.RegisterSessionToken(mcp.SessionBinding{
				SwarmID:   swarmID,
				AgentName: agentName,
				Role:      effRole,
				OwnerID:   effOwner,
			})
			return arbMCPBase + mcp.AttributedHTTPPath(tok, mcp.RoleWorker), func() {
				rt.engine.RevokeSessionToken(tok)
			}
		}
	}
	if arbCfg.Executor == nil {
		arbCfg.Executor = cfg.ArbiterExecutor
	}
	if arbCfg.Logger == nil {
		arbCfg.Logger = rt.logf
	}
	arbEngine, err := arbiter.NewEngine(arbCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化 Fresh Arbiter 引擎失败: %w", err)
	}
	rt.arbiter = arbEngine
	if existingSwarms, listErr := rawStore.ListSwarms(ctx); listErr == nil {
		for _, sw := range existingSwarms {
			rt.markSwarmSeen(sw.ID)
			if strings.TrimSpace(sw.Title) != "" {
				arbEngine.SetSwarmGoal(sw.ID, sw.Title)
			}
		}
	}

	debateRunner := cfg.DebateRunner
	if debateRunner == nil {
		debateRunner = rt.defaultDebateRunner
	}
	verdictHandler := cfg.VerdictHandler
	if verdictHandler == nil {
		verdictHandler = func(vctx context.Context, call mcp.CallContext, verdict core.ArbiterVerdict) error {
			return rt.arbiter.ReceiveVerdict(vctx, call.SwarmID, call.AgentName, verdict)
		}
	}

	eng, err := mcp.NewEngine(mcp.Config{
		Store:                 rt.store,
		Runner:                rt.runner,
		Bus:                   bus,
		Worktree:              wtAdapter,
		Authenticator:         auth,
		Authorizer:            authz,
		DebateRunner:          debateRunner,
		VerdictHandler:        verdictHandler,
		PoolProvider:          rt.PoolNodes,
		OnMemberCursorAdvance: rt.delivery.advanceSeen,
		OnMemberSeqsSeen:      rt.delivery.markSeqsSeen,
		OnAgentDone: func(swarmID, agentName string) {
			if rt.runner != nil {
				rt.runner.markPosted(swarmID, agentName, true)
			}
			if rt.arbiter != nil {
				rt.arbiter.MarkDonePosted(swarmID, agentName)
			}
		},
		MCPBaseURL:         mcpBaseURL,
		LocalNodeID:        nodeID,
		DefaultHarness:     cfg.DefaultHarness,
		DefaultModel:       cfg.DefaultModel,
		DefaultEffort:      cfg.DefaultEffort,
		DefaultWorkDir:     workDir,
		TempDir:            cfg.TempDir,
		SpillThreshold:     cfg.SpillThreshold,
		WaitTimeout:        waitTimeout,
		DebateRoundTimeout: cfg.DebateRoundTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("初始化 MCP 内核失败: %w", err)
	}
	rt.engine = eng

	apiSrv, err := api.NewServer(api.Deps{
		Store:              rt.store,
		Bus:                bus,
		TraceHub:           rt.traceHub,
		Auth:               auth,
		Authorizer:         authz,
		SwarmController:    &runtimeSwarmController{rt: rt},
		WorktreeDiff:       wtAdapter,
		WorktreePatch:      wtAdapter,
		Pool:               api.PoolReaderFunc(rt.PoolNodes),
		Arbiter:                 api.ArbiterReaderFunc(rt.listArbiterRecords),
		Escalations:             api.EscalationReaderFunc(rt.listEscalations),
		ResolveEscalations:      api.EscalationResolverFunc(rt.resolveEscalationsBefore),
		ResolveEscalationsByIDs: rt.resolveEscalationsByIDs,
		StartBlindRoom: func(sctx context.Context, req api.StartBlindRoomRequest) (core.Room, error) {
			room, _, sErr := eng.StartBlindRoom(sctx, mcp.StartBlindRoomRequest{
				SwarmID:      req.SwarmID,
				OwnerID:      req.OwnerID,
				CreatedBy:    req.CreatedBy,
				AuthorType:   req.AuthorType,
				Topic:        req.Topic,
				ContextRefs:  req.ContextRefs,
				Participants: req.Participants,
				Rounds:       req.Rounds,
				Blind:        true,
			})
			return room, sErr
		},
		NotifyMentions:   rt.notifyAsyncMentions,
		Version:          Version,
		NodeID:           nodeID,
		DefaultWorkDir:   workDir,
		DefaultProjectID: mcp.ProjectIDForWorkDir(workDir),
		CORSAllowOrigin:  cfg.CORSAllowOrigin,
		SpillThreshold:   cfg.SpillThreshold,
	})
	if err != nil {
		_ = eng.Close()
		return nil, fmt.Errorf("初始化观测 API 服务失败: %w", err)
	}
	rt.apiServer = apiSrv
	rt.webStatic = webStatic
	if webStatic != nil {
		rt.webDir = webStatic.Dir()
	}

	rt.handler = rt.buildHTTPHandler(artifactAuth, artifactAuthz)
	rt.httpServer = &http.Server{
		Handler:           rt.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	cleanupWebStatic = false
	cleanupStore = false
	cleanupLauncher = false
	cleanupListener = false
	cleanupWatch = false

	rt.httpWG.Add(1)
	go func() {
		defer rt.httpWG.Done()
		_ = rt.httpServer.Serve(ln)
	}()

	if rt.meshPool != nil {
		if err := rt.meshPool.Start(ctx); err != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = rt.Close(closeCtx)
			cancel()
			return nil, fmt.Errorf("启动多机 MeshPool(%s) 失败: %w", rt.meshPool.Mode(), err)
		}
	}

	if err := rt.recoverActiveSwarms(ctx); err != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rt.Close(closeCtx)
		cancel()
		return nil, fmt.Errorf("启动恢复活跃蜂群成员失败: %w", err)
	}

	rt.delivery.Start()
	rt.startArbiterLoop(evalInterval, arbCfg.Now)
	return rt, nil
}

// BaseURL 返回面向本机受管子进程可达的 HTTP 基地址（如 http://127.0.0.1:7620）。
func (r *Runtime) BaseURL() string { return r.baseURL }

// ListenAddr 返回实际绑定的 TCP 地址。
func (r *Runtime) ListenAddr() string { return r.listenAddr }

// Handler 返回挂载 /mcp/{worker,coordinator,arbiter}、/v1/* API、/healthz 与 /status 的 HTTP 处理器。
func (r *Runtime) Handler() http.Handler { return r.handler }

// Engine 返回共享 MCP 执行内核。
func (r *Runtime) Engine() *mcp.Engine { return r.engine }

// Arbiter 返回装配好的 Fresh Arbiter 动态裁决引擎。
func (r *Runtime) Arbiter() *arbiter.Engine { return r.arbiter }

// APIServer 返回装配好的纯 Headless 玻璃观察窗 HTTP/SSE API 实例。
func (r *Runtime) APIServer() *api.Server { return r.apiServer }

// WebDir 返回已挂载的静态前端构建目录绝对路径（未启用时返回空字符串）。
func (r *Runtime) WebDir() string { return r.webDir }

// Pool 返回底层单机 LocalPool 或多机 MeshPool 门面。
func (r *Runtime) Pool() transport.Pool { return r.pool }

// LeafURL 返回 Hub 模式下的 LeafNode 接入地址（非 hub 模式返回空字符串）。
func (r *Runtime) LeafURL() string {
	if r.meshPool == nil {
		return ""
	}
	return r.meshPool.LeafURL()
}

// LeafListenAddr 返回 Hub 模式下实际绑定的 LeafNode host:port 地址（非 hub 模式返回空字符串）。
func (r *Runtime) LeafListenAddr() string {
	if r.meshPool == nil {
		return ""
	}
	return r.meshPool.LeafListenAddr()
}

// PoolNodes 返回单机或全集群在线节点快照，供 MCP agent(pool) 与 /v1/status 共享消费。
func (r *Runtime) PoolNodes(ctx context.Context) ([]core.PoolNode, error) {
	if r.poolProvider != nil {
		return r.poolProvider(ctx)
	}
	if r.meshPool != nil {
		return r.meshPool.PoolNodes(ctx)
	}
	if r.localPool != nil {
		return r.localPool.PoolNodes(ctx)
	}
	return []core.PoolNode{}, nil
}

// Store 返回带旁路足迹融合与可选跨机透明拉取的存储接口。
func (r *Runtime) Store() core.Store { return r.store }

// Bus 返回零轮询事件总线。
func (r *Runtime) Bus() core.EventBus { return r.bus }

// TraceHub 返回与主事件总线物理隔离的旁路 Trace 汇聚中心。
func (r *Runtime) TraceHub() *core.TraceHub { return r.traceHub }

// Runner 返回经旁路观测封装的执行器接口。
func (r *Runtime) Runner() core.Runner { return r.runner }

// ServeStdio 启动外部单对话宿主的 Stdio JSON-RPC 2.0 入口。
func (r *Runtime) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	actor, err := r.auth.Authenticate(ctx, core.AuthMetadata{
		Token:     r.authToken,
		ActorHint: "coordinator",
	})
	if err != nil {
		return fmt.Errorf("Stdio 身份认证失败: %w", err)
	}
	return mcp.ServeStdio(ctx, in, out, mcp.StdioOptions{
		Engine:         r.engine,
		Actor:          actor,
		AgentName:      "coordinator",
		DefaultWorkDir: r.workDir,
	})
}

// Close 幂等且优雅地关闭活跃 SSE 流、HTTP 服务、Arbiter 周期循环、后台辩论、活跃会话、MeshPool 与 SQLite。
// 默认保持 killAll 彻底终止受管子进程；仅当 Config.DetachHoldersOnClose 为 true 时执行热重启分离。
func (r *Runtime) Close(ctx context.Context) error {
	return r.closeInternal(ctx, r.detachHoldersOnClose)
}

// CloseDetach 显式以热重启分离模式优雅关闭 Runtime：断开 holder 控制连接并保留受管进程树与套接字存活，
// 供新进程启动时经 Reattach 无损接管（单次关闭与 Close 共用幂等锁）。
func (r *Runtime) CloseDetach(ctx context.Context) error {
	return r.closeInternal(ctx, true)
}

func (r *Runtime) closeInternal(ctx context.Context, detachHolders bool) error {
	r.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}
		var errs []error

		// 先关闭 SSE 长连接与取消后台监测/投递泵/Arbiter 循环，避免 HTTP Shutdown 阻塞。
		if r.apiServer != nil {
			r.apiServer.Close()
		}
		if r.delivery != nil {
			r.delivery.BeginClose()
		}
		r.watchCancel()

		if r.httpServer != nil {
			if err := r.httpServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs = append(errs, fmt.Errorf("关闭 HTTP 服务失败: %w", err))
			}
			r.httpWG.Wait()
		}
		if r.webStatic != nil {
			if err := r.webStatic.Close(); err != nil {
				errs = append(errs, fmt.Errorf("关闭静态前端目录句柄失败: %w", err))
			}
		}
		if r.engine != nil {
			if err := r.engine.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		// 等待全部旁路事件监听、投递泵、EvaluateDue 与在途 HandleAlert 退出，避免继续写 SQLite。
		r.watchWG.Wait()
		if r.delivery != nil {
			r.delivery.Wait()
		}

		// 在关闭 MeshPool 之前分离或终止残留会话，确保远端 RPC 可正常送达。
		if r.runner != nil {
			if detachHolders {
				if err := r.runner.detachAll(ctx); err != nil {
					errs = append(errs, err)
				}
			} else {
				if err := r.runner.killAll(ctx); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if r.pool != nil {
			if err := r.pool.Close(); err != nil {
				errs = append(errs, fmt.Errorf("关闭资源池失败: %w", err))
			}
		}
		if r.ownedLauncher != nil {
			if err := r.ownedLauncher.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if r.rawStore != nil {
			if err := r.rawStore.Close(); err != nil {
				errs = append(errs, fmt.Errorf("关闭 SQLite 存储失败: %w", err))
			}
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

func (r *Runtime) startArbiterLoop(interval time.Duration, nowFn func() time.Time) {
	if r.arbiter == nil || interval <= 0 {
		return
	}
	r.watchWG.Add(1)
	go func() {
		defer r.watchWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-r.watchCtx.Done():
				return
			case <-ticker.C:
				var at time.Time
				if nowFn != nil {
					at = nowFn().UTC()
				}
				alerts := r.arbiter.Monitor().EvaluateAll(at)
				for _, alert := range alerts {
					r.logArbiterAlert(alert)
					res, err := r.arbiter.HandleAlert(r.watchCtx, alert)
					r.logArbiterResult(alert.SwarmID, alert.AgentName, res, err)
				}
			}
		}
	}()
}

func (r *Runtime) dispatchArbiterAlert(alert arbiter.Alert) {
	if r.arbiter == nil || r.watchCtx.Err() != nil {
		return
	}
	r.logArbiterAlert(alert)
	r.watchWG.Add(1)
	go func() {
		defer r.watchWG.Done()
		res, err := r.arbiter.HandleAlert(r.watchCtx, alert)
		r.logArbiterResult(alert.SwarmID, alert.AgentName, res, err)
	}()
}

var singleLineReplacer = strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ")

func (r *Runtime) logf(format string, args ...any) {
	if r == nil || r.logWriter == nil || r.logWriter == io.Discard {
		return
	}
	msg := singleLineReplacer.Replace(strings.TrimSpace(fmt.Sprintf(format, args...)))
	if msg == "" {
		return
	}
	ts := time.Now().Format("2006-01-02 15:04:05")
	r.logMu.Lock()
	_, _ = fmt.Fprintf(r.logWriter, "[nerv-swarm] %s %s\n", ts, msg)
	r.logMu.Unlock()
}

func (r *Runtime) markSwarmSeen(swarmID string) bool {
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return false
	}
	r.logMu.Lock()
	defer r.logMu.Unlock()
	if _, exists := r.seenSwarms[id]; exists {
		return false
	}
	r.seenSwarms[id] = struct{}{}
	return true
}

// handleSwarmEvent 统一消费 EventBus 上的 BusEventSwarm，收口运维日志、Arbiter 目标、投递槽位与旁路 Trace 清理。
func (r *Runtime) handleSwarmEvent(sw core.SwarmInfo) {
	if r.markSwarmSeen(sw.ID) {
		if title := strings.TrimSpace(sw.Title); title != "" {
			r.logf("新建蜂群 swarm=%s title=%q work_dir=%s", sw.ID, title, sw.WorkDir)
		} else {
			r.logf("新建蜂群 swarm=%s work_dir=%s", sw.ID, sw.WorkDir)
		}
	}
	if sw.Status == core.SwarmStatusStopped {
		if r.delivery != nil {
			r.delivery.unregisterSwarm(sw.ID)
		}
		if r.traceHub != nil {
			r.traceHub.CloseSwarm(sw.ID)
		}
	}
	if r.arbiter != nil && strings.TrimSpace(sw.Title) != "" {
		r.arbiter.SetSwarmGoal(sw.ID, sw.Title)
	}
}

func (r *Runtime) logArbiterAlert(alert arbiter.Alert) {
	parts := make([]string, 0, len(alert.Signals))
	for _, s := range alert.Signals {
		parts = append(parts, fmt.Sprintf("%s/%s", s.Layer, s.Kind))
	}
	r.logf("Arbiter 触发告警 swarm=%s agent=%s signals=%s", alert.SwarmID, alert.AgentName, strings.Join(parts, ","))
}

func (r *Runtime) logArbiterResult(swarmID, agentName string, res arbiter.HandleResult, err error) {
	if res.Record != nil {
		rec := res.Record
		sw := rec.SwarmID
		if sw == "" {
			sw = swarmID
		}
		ag := rec.TargetAgent
		if ag == "" {
			ag = agentName
		}
		decision := string(rec.Decision)
		if decision == "" {
			decision = string(res.Status)
		}
		var extra strings.Builder
		if rec.ReplacementAgent != "" {
			fmt.Fprintf(&extra, " replacement=%s", rec.ReplacementAgent)
		}
		if rec.EscalatedTo != "" {
			fmt.Fprintf(&extra, " escalated_to=%s", rec.EscalatedTo)
		}
		if rec.Error != "" {
			fmt.Fprintf(&extra, " err=%s", rec.Error)
		}
		r.logf("Arbiter 裁决结果 swarm=%s agent=%s decision=%s status=%s duration=%dms%s",
			sw, ag, decision, res.Status, rec.DurationMs, extra.String())
		return
	}
	if err != nil {
		r.logf("Arbiter 裁决失败 swarm=%s agent=%s err=%v", swarmID, agentName, err)
		return
	}
	if res.Suppressed {
		r.logf("Arbiter 护栏抑制告警 swarm=%s agent=%s action=%s reason=%s", swarmID, agentName, res.Action, res.Reason)
	}
}

func (r *Runtime) listArbiterRecords(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error) {
	if r.store != nil {
		recs, err := r.store.ListArbiterRecords(ctx, swarmID)
		if err != nil {
			return nil, err
		}
		if recs == nil {
			return []core.ArbiterRecord{}, nil
		}
		return recs, nil
	}
	if r.arbiter == nil {
		return []core.ArbiterRecord{}, nil
	}
	return r.arbiter.Records(swarmID), nil
}

func (r *Runtime) listEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	if r.store != nil {
		escs, err := r.store.ListEscalations(ctx, swarmID, includeResolved)
		if err != nil {
			return nil, err
		}
		if escs == nil {
			return []core.ArbiterEscalation{}, nil
		}
		return escs, nil
	}
	if r.arbiter == nil {
		return []core.ArbiterEscalation{}, nil
	}
	return r.arbiter.ListEscalations(ctx, swarmID, includeResolved)
}

func (r *Runtime) resolveEscalationsBefore(ctx context.Context, swarmID string, before time.Time) (int, error) {
	if r.store == nil {
		return 0, nil
	}
	return r.store.ResolveEscalationsBefore(ctx, swarmID, before)
}

func (r *Runtime) resolveEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error) {
	if r.rawStore == nil {
		return 0, nil
	}
	return r.rawStore.ResolveEscalationsByIDs(ctx, swarmID, ids)
}

func (r *Runtime) buildHTTPHandler(artifactAuth core.Authenticator, artifactAuthz core.Authorizer) http.Handler {
	mux := http.NewServeMux()
	mcpHandler := mcp.NewHTTPHandler(r.engine)
	mux.Handle(mcp.PathWorker, mcpHandler)
	mux.Handle(mcp.PathCoordinator, mcpHandler)
	mux.Handle(mcp.PathArbiter, mcpHandler)
	mux.Handle(mcp.PathAttributedPrefix, mcpHandler)
	mux.HandleFunc("/status", r.handleStatus)
	if r.meshPool != nil {
		mux.Handle(transport.ArtifactHTTPPathPrefix, r.meshPool.ArtifactHandler(artifactAuth, artifactAuthz))
	}
	mux.Handle("/", r.apiServer)
	if r.webStatic != nil {
		return wrapWithWebStatic(mux, r.webStatic)
	}
	return mux
}

func (r *Runtime) handleStatus(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "仅支持只读 GET 请求", http.StatusMethodNotAllowed)
		return
	}
	actor, err := r.auth.Authenticate(req.Context(), core.AuthMetadata{
		Token:      extractHTTPBearer(req),
		RemoteAddr: req.RemoteAddr,
		ActorHint:  "observer",
	})
	if err != nil {
		http.Error(w, fmt.Sprintf("身份认证失败: %v", err), http.StatusUnauthorized)
		return
	}
	if err := r.authz.Authorize(req.Context(), actor, "runtime.status", "status"); err != nil {
		http.Error(w, fmt.Sprintf("无权读取状态: %v", err), http.StatusForbidden)
		return
	}

	swarms, err := r.store.ListSwarms(req.Context())
	if err != nil {
		http.Error(w, fmt.Sprintf("读取蜂群列表失败: %v", err), http.StatusInternalServerError)
		return
	}
	views := make([]SwarmStatusView, 0, len(swarms))
	for _, sw := range swarms {
		head, err := r.store.HeadSeq(req.Context(), sw.ID)
		if err != nil {
			http.Error(w, fmt.Sprintf("读取蜂群游标失败: %v", err), http.StatusInternalServerError)
			return
		}
		members, err := r.store.ListAgents(req.Context(), sw.ID)
		if err != nil {
			http.Error(w, fmt.Sprintf("读取成员列表失败: %v", err), http.StatusInternalServerError)
			return
		}
		debates, err := r.store.ListDebates(req.Context(), sw.ID)
		if err != nil {
			http.Error(w, fmt.Sprintf("读取辩论列表失败: %v", err), http.StatusInternalServerError)
			return
		}
		if members == nil {
			members = []core.AgentInfo{}
		}
		if debates == nil {
			debates = []core.Debate{}
		}
		views = append(views, SwarmStatusView{
			Swarm:   sw,
			Head:    head,
			Members: members,
			Debates: debates,
		})
	}

	writeJSON(w, http.StatusOK, StatusResponse{
		Version:      Version,
		NodeID:       r.nodeID,
		OwnerID:      r.ownerID,
		WorkDir:      r.workDir,
		ListenAddr:   r.listenAddr,
		StartedAt:    r.startedAt,
		ActiveAgents: r.runner.activeCount(),
		Swarms:       views,
	})
}

// defaultDebateRunner 基于底层池化 Runner 为单个参评者启动临时只读孤立会话（无 MCP 入口、盲评互不可见），
// 收集其本轮立场并确保无论成功/失败/超时均立即回收子进程。
func (r *Runtime) defaultDebateRunner(ctx context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
	runner := r.poolRunner
	if runner == nil {
		runner = r.rawRunner
	}
	if runner == nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("%w: 未配置 Runner，无法执行异步盲评", core.ErrUnsupported)
	}
	workDir := r.workDir
	if sw, err := r.store.GetSwarm(ctx, req.SwarmID); err == nil && strings.TrimSpace(sw.WorkDir) != "" {
		workDir = sw.WorkDir
	}
	harness := strings.TrimSpace(req.Participant.Harness)
	if harness == "" {
		harness = r.firstAvailableHarness(ctx)
	}
	model := r.resolveDebateModel(ctx, runner, "", harness, req.Participant.Model)

	prompt := r.buildDebatePrompt(ctx, req)
	agentID := fmt.Sprintf("debp-%s-r%d-%s-%s", req.DebateID, req.Round, req.Participant.Name, shortHex())
	handle, err := runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:      req.SwarmID,
		AgentID:      agentID,
		AgentName:    req.Participant.Name,
		Role:         core.AgentRoleVerifier,
		Harness:      harness,
		Model:        model,
		Effort:       req.Participant.Effort,
		WorkDir:      workDir,
		SystemPrompt: "你是独立只读评审员。仅基于议题与参考信息独立给出立场、关键依据与风险权衡，严禁修改文件。",
		UseHolder:    false,
		ReadOnly:     true,
	})
	if err != nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("启动盲评审员 %s(%s) 失败: %w", req.Participant.Name, harness, err)
	}
	defer func() {
		killCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Kill(killCtx, handle)
	}()

	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evCh, err := runner.Events(evCtx, handle)
	if err != nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("订阅盲评审员 %s 事件失败: %w", req.Participant.Name, err)
	}

	turnID, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: prompt})
	if err != nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("下发盲评审题至 %s 失败: %w", req.Participant.Name, err)
	}

	actualHarness := strings.TrimSpace(handle.Harness)
	if actualHarness == "" {
		actualHarness = harness
	}
	finalizeResult := func(pos string) mcp.DebateParticipantResult {
		return mcp.DebateParticipantResult{
			Position: pos,
			Harness:  actualHarness,
			Model:    r.resolveDebateModel(ctx, runner, handle.AgentID, actualHarness, model),
		}
	}

	var out strings.Builder
	for {
		select {
		case <-ctx.Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = runner.CancelTurn(cancelCtx, handle, turnID)
			cancel()
			return mcp.DebateParticipantResult{}, ctx.Err()
		case ev, ok := <-evCh:
			if !ok {
				pos := strings.TrimSpace(out.String())
				if pos == "" {
					return mcp.DebateParticipantResult{}, fmt.Errorf("盲评审员 %s 事件流提前关闭且无立场输出", req.Participant.Name)
				}
				return finalizeResult(pos), nil
			}
			if ev.TurnID != "" && turnID != "" && ev.TurnID != turnID {
				continue
			}
			switch ev.Kind {
			case core.RunnerEventOutputDelta:
				out.WriteString(ev.Text)
			case core.RunnerEventTurnDone:
				if out.Len() == 0 && ev.Text != "" {
					out.WriteString(ev.Text)
				}
				return finalizeResult(strings.TrimSpace(out.String())), nil
			case core.RunnerEventTurnFailed:
				return mcp.DebateParticipantResult{}, fmt.Errorf("盲评审员 %s 回合失败: %s", req.Participant.Name, ev.Error)
			case core.RunnerEventExited:
				pos := strings.TrimSpace(out.String())
				if pos != "" {
					return finalizeResult(pos), nil
				}
				return mcp.DebateParticipantResult{}, fmt.Errorf("盲评审员 %s 意外退出: %s", req.Participant.Name, ev.Error)
			}
		}
	}
}

type sessionModelQuerier interface {
	SessionModel(agentID string) string
}

func (r *Runtime) resolveDebateModel(ctx context.Context, runner core.Runner, agentID, harness, existing string) string {
	if strings.TrimSpace(agentID) != "" {
		if q, ok := runner.(sessionModelQuerier); ok {
			if m := strings.TrimSpace(q.SessionModel(agentID)); m != "" {
				return m
			}
		}
		if r.rawRunner != nil && r.rawRunner != runner {
			if q, ok := r.rawRunner.(sessionModelQuerier); ok {
				if m := strings.TrimSpace(q.SessionModel(agentID)); m != "" {
					return m
				}
			}
		}
	}
	if m := strings.TrimSpace(existing); m != "" {
		return m
	}
	if runner != nil {
		if caps, err := runner.Harnesses(ctx); err == nil {
			for _, c := range caps {
				if strings.EqualFold(strings.TrimSpace(c.Name), strings.TrimSpace(harness)) && len(c.Models) > 0 {
					if m := strings.TrimSpace(c.Models[0]); m != "" {
						return m
					}
				}
			}
		}
	}
	return ""
}

const maxDebateContextRefBytes = 8 * 1024

func (r *Runtime) firstAvailableHarness(ctx context.Context) string {
	runner := r.poolRunner
	if runner == nil {
		runner = r.rawRunner
	}
	if runner != nil {
		if caps, err := runner.Harnesses(ctx); err == nil {
			if best := selectPreferredHarness(caps); best != "" {
				return best
			}
		}
	}
	return "codex"
}

// selectPreferredHarness 优先选择真实异构主驱动（claude / codex / antigravity 及其他非别名驱动），
// 仅在没有任何真实主驱动可用时才退回 sdk / acp，避免 acp 字典序第一顶掉真实驱动。
func selectPreferredHarness(caps []core.HarnessCapability) string {
	var primary, fallback []core.HarnessCapability
	for _, c := range caps {
		if !c.Available || strings.TrimSpace(c.Name) == "" {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(c.Name))
		if name == "acp" || name == "sdk" {
			fallback = append(fallback, c)
		} else {
			primary = append(primary, c)
		}
	}
	if len(primary) > 0 {
		slices.SortStableFunc(primary, func(a, b core.HarnessCapability) int {
			pa := preferredHarnessPriority(a.Name)
			pb := preferredHarnessPriority(b.Name)
			if pa < pb {
				return -1
			}
			if pa > pb {
				return 1
			}
			return 0
		})
		return strings.TrimSpace(primary[0].Name)
	}
	if len(fallback) > 0 {
		// 仅剩退化候选时优先选 sdk，其次 acp。
		for _, c := range fallback {
			if strings.EqualFold(strings.TrimSpace(c.Name), "sdk") {
				return strings.TrimSpace(c.Name)
			}
		}
		return strings.TrimSpace(fallback[0].Name)
	}
	return ""
}

func preferredHarnessPriority(name string) int {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "claude":
		return 0
	case "codex":
		return 1
	case "antigravity":
		return 2
	default:
		return 10
	}
}

func (r *Runtime) buildDebatePrompt(ctx context.Context, req mcp.DebateParticipantRequest) string {
	var b strings.Builder
	fmt.Fprintf(&b, "议题：%s\n轮次：%d", req.Topic, req.Round)
	if req.Blind && req.Round == 1 {
		b.WriteString("（独立盲评：请勿假设其他评审员立场）")
	}
	if len(req.ContextRefs) > 0 {
		fmt.Fprintf(&b, "\n参考引用：%s", strings.Join(req.ContextRefs, ", "))
		if expanded := expandDebateContextRefs(ctx, r.store, req.SwarmID, req.ContextRefs, maxDebateContextRefBytes); expanded != "" {
			fmt.Fprintf(&b, "\n\n参考材料（已只读内联展开）：\n%s", expanded)
		}
	}
	if strings.TrimSpace(req.PreviousSummary) != "" {
		fmt.Fprintf(&b, "\n\n前序已齐揭立场：\n%s", req.PreviousSummary)
	}
	return b.String()
}

func expandDebateContextRefs(ctx context.Context, store core.Store, swarmID string, refs []string, maxBytesPerRef int) string {
	if len(refs) == 0 {
		return ""
	}
	var b strings.Builder
	idx := 0
	for _, rawRef := range refs {
		ref := strings.TrimSpace(rawRef)
		if ref == "" {
			continue
		}
		idx++
		if idx > 1 {
			b.WriteByte('\n')
		}
		header, body := resolveDebateContextRef(ctx, store, swarmID, ref, maxBytesPerRef)
		fmt.Fprintf(&b, "--- [%d] %s ---\n%s\n--- [/%d] ---", idx, header, body, idx)
	}
	return b.String()
}

func resolveDebateContextRef(ctx context.Context, store core.Store, swarmID, ref string, maxBytes int) (header, body string) {
	if store == nil {
		return ref, "[缺失: 未配置存储底座，无法读取参考材料]"
	}
	switch {
	case strings.HasPrefix(ref, "artifact://"):
		if _, err := core.ParseArtifactURI(ref); err != nil {
			return ref, fmt.Sprintf("[缺失: 非法 artifact 引用 (%v)]", err)
		}
		art, err := store.GetArtifact(ctx, ref)
		if err != nil {
			return ref, fmt.Sprintf("[缺失: 无法读取对象 %s (%v)]", ref, err)
		}
		meta := make([]string, 0, 3)
		if fn := strings.TrimSpace(art.Filename); fn != "" {
			meta = append(meta, "file="+fn)
		}
		if ct := strings.TrimSpace(art.ContentType); ct != "" {
			meta = append(meta, ct)
		}
		meta = append(meta, fmt.Sprintf("%dB", len(art.Data)))
		hdr := fmt.Sprintf("%s (%s)", ref, strings.Join(meta, ", "))

		var content string
		if utf8.Valid(art.Data) {
			content = string(art.Data)
		} else {
			content = "[base64] " + base64.StdEncoding.EncodeToString(art.Data)
		}
		return hdr, truncateContextText(content, maxBytes)

	case strings.HasPrefix(ref, "msg://"):
		seqStr := strings.TrimSpace(strings.TrimPrefix(ref, "msg://"))
		seq, err := strconv.ParseInt(seqStr, 10, 64)
		if err != nil || seq <= 0 {
			return ref, fmt.Sprintf("[缺失: 非法消息引用 %s]", ref)
		}
		res, err := store.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID: swarmID,
			Seqs:    []int64{seq},
		})
		if err != nil {
			return ref, fmt.Sprintf("[缺失: 读取消息 %s 失败 (%v)]", ref, err)
		}
		if len(res.Messages) == 0 {
			return ref, fmt.Sprintf("[缺失: 未找到消息 %s]", ref)
		}
		m := res.Messages[0]
		hdr := fmt.Sprintf("%s (sender=%s", ref, m.SenderName)
		if ch := strings.TrimSpace(m.Channel); ch != "" {
			hdr += ", channel=" + ch
		}
		hdr += ")"

		content := m.Text
		if uri := strings.TrimSpace(m.SpilledURI); uri != "" {
			if art, aErr := store.GetArtifact(ctx, uri); aErr == nil && utf8.Valid(art.Data) {
				content = string(art.Data)
			}
		}
		return hdr, truncateContextText(content, maxBytes)

	case strings.HasPrefix(ref, "mem://"):
		id := strings.TrimSpace(strings.TrimPrefix(ref, "mem://"))
		if id == "" {
			return ref, fmt.Sprintf("[缺失: 非法记忆引用 %s]", ref)
		}
		entry, err := store.GetMemory(ctx, id)
		if err != nil {
			return ref, fmt.Sprintf("[缺失: 未找到项目记忆 %s (%v)]", ref, err)
		}
		hdr := ref
		if author := strings.TrimSpace(entry.Author); author != "" {
			hdr = fmt.Sprintf("%s (author=%s)", ref, author)
		}
		var mb strings.Builder
		mb.WriteString(entry.Note)
		if len(entry.SourceRefs) > 0 {
			fmt.Fprintf(&mb, "\nsource_refs: %s", strings.Join(entry.SourceRefs, ", "))
		}
		return hdr, truncateContextText(mb.String(), maxBytes)

	case strings.HasPrefix(ref, "room://"):
		idPart, _, _ := strings.Cut(strings.TrimSpace(strings.TrimPrefix(ref, "room://")), "#")
		idPart = strings.TrimSpace(idPart)
		if idPart == "" {
			return ref, fmt.Sprintf("[缺失: 非法会议室引用 %s]", ref)
		}
		room, err := store.GetRoom(ctx, idPart)
		if err != nil {
			return ref, fmt.Sprintf("[缺失: 未找到会议室 %s (%v)]", ref, err)
		}
		msgs, _, _ := store.ListRoomMessages(ctx, room.ID, 0, 20)
		var rb strings.Builder
		fmt.Fprintf(&rb, "议题: %s (%s/%s)", room.Topic, room.Mode, room.Status)
		if room.Summary != "" {
			fmt.Fprintf(&rb, "\n总结: %s", room.Summary)
		}
		for _, m := range msgs {
			fmt.Fprintf(&rb, "\n#%d %s: %s", m.Seq, m.Author, m.Body)
		}
		return fmt.Sprintf("%s (topic=%s)", ref, room.Topic), truncateContextText(rb.String(), maxBytes)

	case strings.HasPrefix(ref, "forum://"):
		idPart, _, _ := strings.Cut(strings.TrimSpace(strings.TrimPrefix(ref, "forum://")), "#")
		idPart = strings.TrimSpace(idPart)
		if idPart == "" {
			return ref, fmt.Sprintf("[缺失: 非法论坛引用 %s]", ref)
		}
		thread, err := store.GetForumThread(ctx, idPart)
		if err != nil {
			return ref, fmt.Sprintf("[缺失: 未找到论坛帖子 %s (%v)]", ref, err)
		}
		replies, _, _ := store.ListForumReplies(ctx, thread.ID, 0, 20)
		var fb strings.Builder
		fmt.Fprintf(&fb, "标题: %s [%s/%s]\n%s", thread.Title, thread.Category, thread.Status, thread.Body)
		for _, rp := range replies {
			fmt.Fprintf(&fb, "\n#%d %s: %s", rp.Seq, rp.Author, rp.Body)
		}
		return fmt.Sprintf("%s (title=%s)", ref, thread.Title), truncateContextText(fb.String(), maxBytes)

	default:
		return ref, fmt.Sprintf("[未展开: 不支持的参考引用协议 %s]", ref)
	}
}

func truncateContextText(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return fmt.Sprintf("%s\n... [已截断：展示前 %d / 共 %d 字节]", s[:cut], cut, len(s))
}

// turnActivityStore 轻量包裹存储层，在受管成员成功向主板、会议室或论坛发帖后标记本回合已发帖，
// 配合 observingRunner 精准识别无发帖静默中止回合且对正常回合保持零额外消息噪音。
type turnActivityStore struct {
	core.Store
	onAgentPosted  func(swarmID, agentName string, done bool)
	onBoardMessage func(core.Message)
}

func (s *turnActivityStore) AppendMessage(ctx context.Context, msg core.Message) (core.Message, error) {
	saved, err := s.Store.AppendMessage(ctx, msg)
	if err != nil {
		return core.Message{}, err
	}
	if !strings.EqualFold(strings.TrimSpace(saved.SenderName), "system") {
		if s.onAgentPosted != nil {
			s.onAgentPosted(saved.SwarmID, saved.SenderName, saved.Done)
		}
		if s.onBoardMessage != nil {
			s.onBoardMessage(saved)
		}
	}
	return saved, nil
}

func (s *turnActivityStore) AppendRoomMessage(ctx context.Context, msg core.RoomMessage) (core.RoomMessage, error) {
	saved, err := s.Store.AppendRoomMessage(ctx, msg)
	if err != nil {
		return core.RoomMessage{}, err
	}
	if s.onAgentPosted != nil && saved.AuthorType != core.AuthorTypeHuman {
		s.onAgentPosted(saved.SwarmID, saved.Author, false)
	}
	return saved, nil
}

func (s *turnActivityStore) SaveForumThread(ctx context.Context, thread core.ForumThread) error {
	if err := s.Store.SaveForumThread(ctx, thread); err != nil {
		return err
	}
	if s.onAgentPosted != nil &&
		thread.AuthorType != core.AuthorTypeHuman &&
		thread.Status == core.ForumStatusOpen &&
		thread.ReplyCount == 0 &&
		(thread.CreatedAt.IsZero() || thread.UpdatedAt.Equal(thread.CreatedAt)) {
		s.onAgentPosted(thread.SwarmID, thread.Author, false)
	}
	return nil
}

func (s *turnActivityStore) AppendForumReply(ctx context.Context, reply core.ForumReply) (core.ForumReply, error) {
	saved, err := s.Store.AppendForumReply(ctx, reply)
	if err != nil {
		return core.ForumReply{}, err
	}
	if s.onAgentPosted != nil && saved.AuthorType != core.AuthorTypeHuman {
		swarmID := ""
		if th, gErr := s.Store.GetForumThread(ctx, saved.ThreadID); gErr == nil {
			swarmID = th.SwarmID
		}
		s.onAgentPosted(swarmID, saved.Author, false)
	}
	return saved, nil
}

type workerTurnState struct {
	swarmID           string
	agentName         string
	role              core.AgentRole
	parentName        string
	ownerID           string
	turnActive        bool
	postedInTurn      bool
	donePosted        bool
	cancelRequested   bool
	pendingTurnStarts int
}

type silentTurnAlertTarget struct {
	swarmID    string
	agentName  string
	parentName string
	ownerID    string
}

type trackedSession struct {
	handle      core.SessionHandle
	swarmID     string
	agentName   string
	role        core.AgentRole
	watchCancel context.CancelFunc
}

type observingRunner struct {
	core.Runner
	rt         *Runtime
	mu         sync.Mutex
	sessions   map[string]trackedSession
	turnStates map[string]*workerTurnState
}

func isManagedWorkerRole(role core.AgentRole) bool {
	return role != core.AgentRoleArbiter && role != core.AgentRoleCoordinator
}

func (o *observingRunner) registerTurnState(req core.SpawnRequest, agentID string) {
	if agentID == "" || !isManagedWorkerRole(req.Role) {
		return
	}
	initialActive := strings.TrimSpace(req.InitialPrompt) != ""
	pendingStarts := 0
	if initialActive {
		pendingStarts = 1
	}
	o.mu.Lock()
	o.turnStates[agentID] = &workerTurnState{
		swarmID:           strings.TrimSpace(req.SwarmID),
		agentName:         strings.TrimSpace(req.AgentName),
		role:              req.Role,
		turnActive:        initialActive,
		pendingTurnStarts: pendingStarts,
	}
	o.mu.Unlock()
}

func (o *observingRunner) reconcileTurnStateID(req core.SpawnRequest, preID, actualID string) {
	if !isManagedWorkerRole(req.Role) || actualID == "" || preID == actualID {
		return
	}
	o.mu.Lock()
	if preID != "" {
		if st, ok := o.turnStates[preID]; ok {
			delete(o.turnStates, preID)
			o.turnStates[actualID] = st
			o.mu.Unlock()
			return
		}
	}
	initialActive := strings.TrimSpace(req.InitialPrompt) != ""
	pendingStarts := 0
	if initialActive {
		pendingStarts = 1
	}
	o.turnStates[actualID] = &workerTurnState{
		swarmID:           strings.TrimSpace(req.SwarmID),
		agentName:         strings.TrimSpace(req.AgentName),
		role:              req.Role,
		turnActive:        initialActive,
		pendingTurnStarts: pendingStarts,
	}
	o.mu.Unlock()
}

func (o *observingRunner) removeTurnState(agentID string) {
	if agentID == "" {
		return
	}
	o.mu.Lock()
	delete(o.turnStates, agentID)
	o.mu.Unlock()
}

func (o *observingRunner) syncAgentMeta(ag core.AgentInfo) {
	if strings.TrimSpace(ag.ID) == "" {
		return
	}
	o.mu.Lock()
	if st := o.turnStates[ag.ID]; st != nil {
		if p := strings.TrimSpace(ag.ParentName); p != "" {
			st.parentName = p
		}
		if owner := strings.TrimSpace(ag.OwnerID); owner != "" {
			st.ownerID = owner
		}
		if ag.State == core.AgentStateKilled || ag.State == core.AgentStateStopped {
			st.cancelRequested = true
		}
	}
	o.mu.Unlock()
}

func (o *observingRunner) markPosted(swarmID, agentName string, done bool) {
	name := strings.TrimSpace(agentName)
	sid := strings.TrimSpace(swarmID)
	if name == "" || strings.EqualFold(name, "coordinator") || strings.EqualFold(name, "system") {
		return
	}
	o.mu.Lock()
	for _, st := range o.turnStates {
		if !isManagedWorkerRole(st.role) {
			continue
		}
		if !strings.EqualFold(st.agentName, name) {
			continue
		}
		if sid != "" && st.swarmID != sid {
			continue
		}
		st.postedInTurn = true
		if done {
			st.donePosted = true
		}
	}
	o.mu.Unlock()
}

func (o *observingRunner) onTurnStartedEvent(agentID string) {
	o.mu.Lock()
	if st := o.turnStates[agentID]; st != nil {
		if st.pendingTurnStarts > 0 {
			st.pendingTurnStarts--
			st.turnActive = true
		} else {
			st.turnActive = true
			st.postedInTurn = false
			st.donePosted = false
			st.cancelRequested = false
		}
	}
	o.mu.Unlock()
}

func (o *observingRunner) consumeSilentTurnAlert(agentID string) (silentTurnAlertTarget, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	st := o.turnStates[agentID]
	if st == nil || !isManagedWorkerRole(st.role) {
		return silentTurnAlertTarget{}, false
	}
	shouldAlert := st.turnActive && !st.postedInTurn && !st.donePosted && !st.cancelRequested
	target := silentTurnAlertTarget{
		swarmID:    st.swarmID,
		agentName:  st.agentName,
		parentName: st.parentName,
		ownerID:    st.ownerID,
	}
	st.turnActive = false
	st.postedInTurn = false
	st.cancelRequested = false
	st.pendingTurnStarts = 0
	return target, shouldAlert
}

func (o *observingRunner) emitSilentTurnAlert(ctx context.Context, target silentTurnAlertTarget, ev core.RunnerEvent) {
	if ctx.Err() != nil || target.swarmID == "" || target.agentName == "" {
		return
	}
	parentName := strings.TrimSpace(target.parentName)
	ownerID := strings.TrimSpace(target.ownerID)

	if ag, err := o.rt.rawStore.GetAgent(ctx, target.swarmID, target.agentName); err == nil {
		if ag.State == core.AgentStateKilled || ag.State == core.AgentStateStopped {
			return
		}
		if parentName == "" {
			parentName = strings.TrimSpace(ag.ParentName)
		}
		if ownerID == "" {
			ownerID = strings.TrimSpace(ag.OwnerID)
		}
	}
	if sw, err := o.rt.rawStore.GetSwarm(ctx, target.swarmID); err == nil {
		if sw.Status != core.SwarmStatusActive {
			return
		}
		if ownerID == "" {
			ownerID = strings.TrimSpace(sw.OwnerID)
		}
	}

	parent := strings.ToLower(strings.TrimSpace(parentName))
	if parent == "" || strings.EqualFold(parent, target.agentName) {
		parent = "coordinator"
	}
	if ownerID == "" {
		ownerID = o.rt.ownerID
	}

	reason := strings.TrimSpace(singleLineReplacer.Replace(ev.Error))
	if runes := []rune(reason); len(runes) > 240 {
		reason = string(runes[:240]) + "..."
	}
	stateDetail := "state=waiting"
	if reason != "" {
		stateDetail = fmt.Sprintf("state=waiting, reason=%s", reason)
	}
	text := fmt.Sprintf("[system] @%s 成员 %s 本回合已结束但未发帖汇报（%s），可能受权限拒绝或回合中断影响，请核查状态或追催。", parent, target.agentName, stateDetail)

	now := ev.ObservedAt
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	saved, err := o.rt.store.AppendMessage(ctx, core.Message{
		SwarmID:    target.swarmID,
		SenderName: "system",
		ActorID:    "system",
		OwnerID:    ownerID,
		Mentions:   []string{parent},
		Text:       text,
		CreatedAt:  now,
	})
	if err != nil {
		return
	}
	o.rt.bus.Publish(core.NewMessageEvent(saved))
	if reason != "" {
		o.rt.logf("成员静默结束回合未发帖 swarm=%s agent=%s parent=%s state=waiting reason=%s", target.swarmID, target.agentName, parent, reason)
	} else {
		o.rt.logf("成员静默结束回合未发帖 swarm=%s agent=%s parent=%s state=waiting", target.swarmID, target.agentName, parent)
	}
}

func (o *observingRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	if err := o.validateSingleNodeTarget(req.NodeID); err != nil {
		return core.SessionHandle{}, err
	}
	req = o.attachAuthTokenEnv(req)
	preAgentID := strings.TrimSpace(req.AgentID)
	o.registerTurnState(req, preAgentID)
	handle, err := o.Runner.Spawn(ctx, req)
	if err != nil {
		o.removeTurnState(preAgentID)
		return core.SessionHandle{}, err
	}
	if strings.TrimSpace(handle.NodeID) == "" {
		handle.NodeID = o.rt.nodeID
	}
	actualAgentID := preAgentID
	if actualAgentID == "" {
		actualAgentID = handle.AgentID
	}
	o.reconcileTurnStateID(req, preAgentID, actualAgentID)
	harness := strings.TrimSpace(handle.Harness)
	if harness == "" {
		harness = strings.TrimSpace(req.Harness)
	}
	if model := strings.TrimSpace(req.Model); model != "" {
		o.rt.logf("派生成员 swarm=%s agent=%s role=%s harness=%s model=%s node=%s", req.SwarmID, req.AgentName, req.Role, harness, model, handle.NodeID)
	} else {
		o.rt.logf("派生成员 swarm=%s agent=%s role=%s harness=%s node=%s", req.SwarmID, req.AgentName, req.Role, harness, handle.NodeID)
	}
	if req.Role == core.AgentRoleArbiter {
		o.mu.Lock()
		o.sessions[handle.AgentID] = trackedSession{
			handle:    handle,
			swarmID:   req.SwarmID,
			agentName: req.AgentName,
			role:      req.Role,
		}
		o.mu.Unlock()
		return handle, nil
	}
	o.startWatching(req, handle)
	return handle, nil
}

func (o *observingRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	if err := o.validateSingleNodeTarget(req.Spawn.NodeID); err != nil {
		return core.SessionHandle{}, err
	}
	req.Spawn = o.attachAuthTokenEnv(req.Spawn)
	preAgentID := strings.TrimSpace(req.Spawn.AgentID)
	o.registerTurnState(req.Spawn, preAgentID)
	handle, err := o.Runner.Fork(ctx, req)
	if err != nil {
		o.removeTurnState(preAgentID)
		return core.SessionHandle{}, err
	}
	if strings.TrimSpace(handle.NodeID) == "" {
		handle.NodeID = o.rt.nodeID
	}
	actualAgentID := preAgentID
	if actualAgentID == "" {
		actualAgentID = handle.AgentID
	}
	o.reconcileTurnStateID(req.Spawn, preAgentID, actualAgentID)
	harness := strings.TrimSpace(handle.Harness)
	if harness == "" {
		harness = strings.TrimSpace(req.Spawn.Harness)
	}
	if model := strings.TrimSpace(req.Spawn.Model); model != "" {
		o.rt.logf("派生成员 swarm=%s agent=%s role=%s harness=%s model=%s fork_mode=%s node=%s", req.Spawn.SwarmID, req.Spawn.AgentName, req.Spawn.Role, harness, model, handle.ForkMode, handle.NodeID)
	} else {
		o.rt.logf("派生成员 swarm=%s agent=%s role=%s harness=%s fork_mode=%s node=%s", req.Spawn.SwarmID, req.Spawn.AgentName, req.Spawn.Role, harness, handle.ForkMode, handle.NodeID)
	}
	o.startWatching(req.Spawn, handle)
	return handle, nil
}

func (o *observingRunner) SendTurn(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	var prevActive bool
	o.mu.Lock()
	if st := o.turnStates[handle.AgentID]; st != nil && isManagedWorkerRole(st.role) {
		prevActive = st.turnActive
		st.turnActive = true
		st.postedInTurn = false
		st.donePosted = false
		st.cancelRequested = false
		st.pendingTurnStarts++
	}
	o.mu.Unlock()

	turnID, err := o.Runner.SendTurn(ctx, handle, req)
	if err != nil {
		o.mu.Lock()
		if st := o.turnStates[handle.AgentID]; st != nil {
			if st.pendingTurnStarts > 0 {
				st.pendingTurnStarts--
			}
			if !prevActive && st.pendingTurnStarts == 0 {
				st.turnActive = false
			}
		}
		o.mu.Unlock()
		return "", err
	}
	return turnID, nil
}

func (o *observingRunner) CancelTurn(ctx context.Context, handle core.SessionHandle, turnID string) error {
	o.mu.Lock()
	if st := o.turnStates[handle.AgentID]; st != nil {
		st.cancelRequested = true
	}
	o.mu.Unlock()
	return o.Runner.CancelTurn(ctx, handle, turnID)
}

func (o *observingRunner) validateSingleNodeTarget(nodeID string) error {
	if o.rt.meshPool != nil {
		return nil
	}
	target := strings.TrimSpace(nodeID)
	if target != "" && target != o.rt.nodeID {
		return fmt.Errorf("%w: 目标节点 %q 不存在或已离线", core.ErrNotFound, target)
	}
	return nil
}

func (o *observingRunner) Kill(ctx context.Context, handle core.SessionHandle) error {
	o.mu.Lock()
	ts, ok := o.sessions[handle.AgentID]
	delete(o.sessions, handle.AgentID)
	if st := o.turnStates[handle.AgentID]; st != nil {
		st.cancelRequested = true
		delete(o.turnStates, handle.AgentID)
	}
	o.mu.Unlock()

	// 严格按「先取消 watcher -> 再注销 Arbiter 追踪 -> 最后 Kill 进程」顺序执行，
	// 防止主动终止产生的非零退出事件穿透 watcher 复活僵尸追踪或误触发 SignalAbnormalExit。
	if ok && ts.watchCancel != nil {
		ts.watchCancel()
	}
	if ok && o.rt.delivery != nil {
		o.rt.delivery.unregister(ts.swarmID, ts.agentName, ts.handle.AgentID)
	}
	if ok && ts.role != core.AgentRoleArbiter && o.rt.arbiter != nil {
		o.rt.arbiter.UntrackAgent(ts.swarmID, ts.agentName)
	}

	err := o.Runner.Kill(ctx, handle)
	if err == nil && ok {
		o.rt.logf("终止成员 swarm=%s agent=%s role=%s id=%s", ts.swarmID, ts.agentName, ts.role, handle.AgentID)
	}
	return err
}

func (o *observingRunner) sessionForAgent(agentID string) (core.SessionHandle, bool) {
	o.mu.Lock()
	ts, ok := o.sessions[agentID]
	o.mu.Unlock()
	if !ok {
		return core.SessionHandle{}, false
	}
	return ts.handle, true
}

func (o *observingRunner) agentIDFor(swarmID, agentName string) (string, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for id, ts := range o.sessions {
		if ts.swarmID == swarmID && strings.EqualFold(ts.agentName, agentName) {
			return id, true
		}
	}
	return "", false
}

func (o *observingRunner) activeCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.sessions)
}

func (o *observingRunner) dropDeadSession(agentID string) {
	id := strings.TrimSpace(agentID)
	if id == "" {
		return
	}
	o.mu.Lock()
	ts, ok := o.sessions[id]
	if ok {
		delete(o.sessions, id)
	}
	o.mu.Unlock()
	if ok && ts.watchCancel != nil {
		ts.watchCancel()
	}
}

func (o *observingRunner) detachAll(ctx context.Context) error {
	o.mu.Lock()
	list := make([]trackedSession, 0, len(o.sessions))
	for id, ts := range o.sessions {
		list = append(list, ts)
		delete(o.sessions, id)
	}
	o.mu.Unlock()

	var errs []error
	for _, ts := range list {
		if ts.role != core.AgentRoleArbiter && o.rt.arbiter != nil {
			o.rt.arbiter.UntrackAgent(ts.swarmID, ts.agentName)
		}
		if ts.watchCancel != nil {
			ts.watchCancel()
		}
		if ts.role != core.AgentRoleArbiter {
			if det, ok := o.rt.sessionDetacherForNode(ts.handle.NodeID); ok {
				if err := det.Detach(ctx, ts.handle); err != nil && !errors.Is(err, core.ErrNotFound) {
					errs = append(errs, err)
				} else if err == nil {
					o.rt.logf("分离保活成员 swarm=%s agent=%s role=%s id=%s", ts.swarmID, ts.agentName, ts.role, ts.handle.AgentID)
				}
				continue
			}
		}
		if o.rt.meshPool != nil {
			if ownerNode, ok := o.rt.meshPool.PooledRunner().NodeOf(ts.handle.AgentID); ok && ownerNode != o.rt.nodeID && !o.rt.isPoolNodeOnline(ownerNode) {
				continue
			}
		}
		if err := o.Runner.Kill(ctx, ts.handle); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (o *observingRunner) killAll(ctx context.Context) error {
	o.mu.Lock()
	list := make([]trackedSession, 0, len(o.sessions))
	for id, ts := range o.sessions {
		list = append(list, ts)
		delete(o.sessions, id)
	}
	for id, st := range o.turnStates {
		st.cancelRequested = true
		delete(o.turnStates, id)
	}
	o.mu.Unlock()

	var errs []error
	for _, ts := range list {
		if o.rt.delivery != nil {
			o.rt.delivery.unregister(ts.swarmID, ts.agentName, ts.handle.AgentID)
		}
		if ts.role != core.AgentRoleArbiter && o.rt.arbiter != nil {
			o.rt.arbiter.UntrackAgent(ts.swarmID, ts.agentName)
		}
		if ts.watchCancel != nil {
			ts.watchCancel()
		}
		if o.rt.meshPool != nil {
			if ownerNode, ok := o.rt.meshPool.PooledRunner().NodeOf(ts.handle.AgentID); ok && ownerNode != o.rt.nodeID && !o.rt.isPoolNodeOnline(ownerNode) {
				continue
			}
		}
		if err := o.Runner.Kill(ctx, ts.handle); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		} else if err == nil {
			o.rt.logf("终止成员 swarm=%s agent=%s role=%s id=%s", ts.swarmID, ts.agentName, ts.role, ts.handle.AgentID)
		}
	}
	return errors.Join(errs...)
}

func (r *Runtime) isPoolNodeOnline(nodeID string) bool {
	if r.meshPool == nil {
		return nodeID == r.nodeID
	}
	for _, n := range r.meshPool.ListNodes() {
		if n.NodeID == nodeID {
			return n.Online
		}
	}
	return false
}

func (o *observingRunner) attachAuthTokenEnv(req core.SpawnRequest) core.SpawnRequest {
	if o.rt.authToken == "" {
		return req
	}
	if req.Env != nil && strings.TrimSpace(req.Env["NERV_TOKEN"]) != "" {
		return req
	}
	cp := req
	if len(req.Env) > 0 {
		cp.Env = maps.Clone(req.Env)
	} else {
		cp.Env = make(map[string]string, 1)
	}
	cp.Env["NERV_TOKEN"] = o.rt.authToken
	return cp
}

type sessionHandleQuerier interface {
	SessionHandle(agentID string) (core.SessionHandle, error)
}

func (o *observingRunner) queryLiveSessionHandle(agentID string) (core.SessionHandle, bool) {
	if q, ok := o.Runner.(sessionHandleQuerier); ok {
		if h, err := q.SessionHandle(agentID); err == nil {
			return h, true
		}
	}
	if o.rt.rawRunner != nil && o.rt.rawRunner != o.Runner {
		if q, ok := o.rt.rawRunner.(sessionHandleQuerier); ok {
			if h, err := q.SessionHandle(agentID); err == nil {
				return h, true
			}
		}
	}
	return core.SessionHandle{}, false
}

func (o *observingRunner) syncLiveSessionID(ctx context.Context, swarmID, agentName, agentID string, handle *core.SessionHandle) {
	live, ok := o.queryLiveSessionHandle(agentID)
	if !ok {
		return
	}
	sid := strings.TrimSpace(live.SessionID)
	if sid == "" {
		return
	}
	if handle != nil && handle.SessionID != sid {
		handle.SessionID = sid
		o.mu.Lock()
		if cur, exists := o.sessions[handle.AgentID]; exists && cur.handle.AgentID == handle.AgentID {
			cur.handle.SessionID = sid
			o.sessions[handle.AgentID] = cur
		}
		o.mu.Unlock()
	}
	o.rt.tracker.syncSessionID(ctx, swarmID, agentName, agentID, sid)
}

type watchSessionOptions struct {
	swarmID        string
	agentID        string
	agentName      string
	role           core.AgentRole
	harness        string
	model          string
	workDir        string
	worktreeBranch string
	baseCommit     string
	sliceID        string
	brief          string
	initialPrompt  string
	handle         core.SessionHandle
	initialState   core.AgentState
	lastSeq        int64
	seedFootprint  *core.ContextFootprint
	seedUsage      *core.UsageSummary
	isRevive       bool
	skipArbiter    bool
}

func (o *observingRunner) startWatching(req core.SpawnRequest, handle core.SessionHandle) {
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = handle.AgentID
	}
	harness := strings.TrimSpace(handle.Harness)
	if harness == "" {
		harness = strings.TrimSpace(req.Harness)
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		if q, ok := o.Runner.(sessionModelQuerier); ok {
			model = strings.TrimSpace(q.SessionModel(agentID))
		}
	}
	o.startWatchingWithOptions(watchSessionOptions{
		swarmID:       req.SwarmID,
		agentID:       agentID,
		agentName:     req.AgentName,
		role:          req.Role,
		harness:       harness,
		model:         model,
		workDir:       req.WorkDir,
		sliceID:       strings.ToLower(strings.TrimSpace(req.AgentName)),
		brief:         extractBriefFromInitialPrompt(req.InitialPrompt),
		initialPrompt: req.InitialPrompt,
		handle:        handle,
		skipArbiter:   isArbiterReplacementPrompt(req.InitialPrompt),
	})
}

func (o *observingRunner) startWatchingWithOptions(opts watchSessionOptions) {
	agentID := strings.TrimSpace(opts.agentID)
	if agentID == "" {
		agentID = opts.handle.AgentID
	}
	harness := strings.TrimSpace(opts.harness)
	if harness == "" {
		harness = strings.TrimSpace(opts.handle.Harness)
	}
	model := strings.TrimSpace(opts.model)
	if model == "" {
		if q, ok := o.Runner.(sessionModelQuerier); ok {
			model = strings.TrimSpace(q.SessionModel(agentID))
		}
	}
	handle := opts.handle
	if strings.TrimSpace(handle.AgentID) == "" {
		handle.AgentID = agentID
	}

	// 若同一 (swarmID, agentName) 或 agentID 仍有旧 watcher 残留，先取消避免旧流交叉污染。
	o.mu.Lock()
	var oldCancels []context.CancelFunc
	for id, ts := range o.sessions {
		if id == handle.AgentID || (ts.swarmID == opts.swarmID && strings.EqualFold(ts.agentName, opts.agentName)) {
			if ts.watchCancel != nil {
				oldCancels = append(oldCancels, ts.watchCancel)
			}
			delete(o.sessions, id)
		}
	}
	o.mu.Unlock()
	for _, cancel := range oldCancels {
		cancel()
	}

	if opts.isRevive {
		o.rt.tracker.reactivate(opts.swarmID, opts.agentName, agentID, harness, model, opts.initialState, opts.seedFootprint, opts.seedUsage)
	} else {
		o.rt.tracker.reset(opts.swarmID, opts.agentName, agentID, harness, model)
	}

	// 同步登记受管 Worker 到 Fresh Arbiter（换血派生由 arbiter.Engine 自行保留 SliceID 登记，复活时保留原 SliceID 不重置换血计数）。
	if o.rt.arbiter != nil &&
		!opts.skipArbiter &&
		opts.role != core.AgentRoleArbiter &&
		opts.role != core.AgentRoleCoordinator {
		wtInfo, _ := o.rt.wtAdapter.Lookup(opts.workDir)
		branch := firstNonEmptyStr(opts.worktreeBranch, wtInfo.Branch)
		baseCommit := firstNonEmptyStr(opts.baseCommit, wtInfo.BaseCommit)
		sliceID := firstNonEmptyStr(opts.sliceID, strings.ToLower(strings.TrimSpace(opts.agentName)))
		o.rt.arbiter.TrackAgent(arbiter.AgentMeta{
			SwarmID:        opts.swarmID,
			SliceID:        sliceID,
			AgentID:        agentID,
			AgentName:      opts.agentName,
			Role:           opts.role,
			Harness:        harness,
			WorkDir:        opts.workDir,
			WorktreeBranch: branch,
			BaseCommit:     baseCommit,
			OriginalBrief:  opts.brief,
			StartedAt:      time.Now().UTC(),
		}, &handle)
	}

	sessCtx, sessCancel := context.WithCancel(o.rt.watchCtx)
	evCh, err := o.Runner.Events(sessCtx, handle)
	if err != nil {
		sessCancel()
		o.mu.Lock()
		o.sessions[handle.AgentID] = trackedSession{
			handle:    handle,
			swarmID:   opts.swarmID,
			agentName: opts.agentName,
			role:      opts.role,
		}
		o.mu.Unlock()
		if opts.isRevive && o.rt.delivery != nil {
			o.rt.delivery.activateTarget(opts.swarmID, opts.agentName, agentID, opts.role, handle, opts.initialState == core.AgentStateWorking, opts.lastSeq)
		}
		return
	}

	o.mu.Lock()
	o.sessions[handle.AgentID] = trackedSession{
		handle:      handle,
		swarmID:     opts.swarmID,
		agentName:   opts.agentName,
		role:        opts.role,
		watchCancel: sessCancel,
	}
	o.mu.Unlock()

	if o.rt.delivery != nil {
		if opts.isRevive {
			o.rt.delivery.activateTarget(opts.swarmID, opts.agentName, agentID, opts.role, handle, opts.initialState == core.AgentStateWorking, opts.lastSeq)
		} else {
			o.rt.delivery.register(core.SpawnRequest{
				SwarmID:       opts.swarmID,
				AgentID:       agentID,
				AgentName:     opts.agentName,
				Role:          opts.role,
				Harness:       harness,
				WorkDir:       opts.workDir,
				InitialPrompt: opts.initialPrompt,
			}, handle)
		}
	}

	o.rt.watchWG.Add(1)
	go func() {
		defer o.rt.watchWG.Done()
		defer sessCancel()

		var lastDiffSig string
		for {
			select {
			case <-sessCtx.Done():
				return
			case ev, ok := <-evCh:
				if !ok || sessCtx.Err() != nil {
					return
				}
				if o.rt.traceHub != nil {
					o.rt.traceHub.Publish(core.TraceEventFromRunner(opts.swarmID, opts.agentName, agentID, ev))
				}
				switch ev.Kind {
				case core.RunnerEventTurnStarted, core.RunnerEventTurnDone, core.RunnerEventUsage:
					o.syncLiveSessionID(sessCtx, opts.swarmID, opts.agentName, agentID, &handle)
				}
				diff, stateChanged := o.rt.tracker.applyEvent(sessCtx, opts.swarmID, opts.agentName, agentID, opts.workDir, ev)
				if stateChanged != nil {
					publishedAt := ev.ObservedAt
					if publishedAt.IsZero() {
						publishedAt = time.Now().UTC()
					} else {
						publishedAt = publishedAt.UTC()
					}
					o.rt.bus.Publish(core.BusEvent{
						Kind:        core.BusEventAgentState,
						SwarmID:     opts.swarmID,
						Sender:      opts.agentName,
						Agent:       stateChanged,
						PublishedAt: publishedAt,
					})
				}

				switch ev.Kind {
				case core.RunnerEventTurnStarted:
					o.onTurnStartedEvent(agentID)
					if o.rt.delivery != nil {
						o.rt.delivery.onTurnStarted(opts.swarmID, opts.agentName, agentID)
					}
				case core.RunnerEventTurnDone, core.RunnerEventTurnFailed:
					if target, shouldAlert := o.consumeSilentTurnAlert(agentID); shouldAlert {
						o.emitSilentTurnAlert(sessCtx, target, ev)
					}
					if o.rt.delivery != nil {
						o.rt.delivery.onTurnIdle(opts.swarmID, opts.agentName, agentID)
					}
				case core.RunnerEventExited:
					// 成员退出进入 stopped 时留驻 dormant 可复活槽位（仅 killed 永久注销），并提前留存 SliceID。
					o.rt.rememberSliceMetaFromArbiter(opts.swarmID, opts.agentName)
					if o.rt.delivery != nil {
						o.rt.delivery.markDormant(opts.swarmID, opts.agentName, agentID)
					}
					if errMsg := strings.TrimSpace(ev.Error); errMsg != "" {
						o.rt.logf("成员退出 swarm=%s agent=%s exit_code=%d err=%s", opts.swarmID, opts.agentName, ev.ExitCode, errMsg)
					} else {
						o.rt.logf("成员退出 swarm=%s agent=%s exit_code=%d", opts.swarmID, opts.agentName, ev.ExitCode)
					}
				}

				if o.rt.arbiter != nil && opts.role != core.AgentRoleArbiter && opts.role != core.AgentRoleCoordinator {
					if alert, triggered := o.rt.arbiter.Monitor().Observe(opts.swarmID, opts.agentName, ev); triggered {
						o.rt.dispatchArbiterAlert(*alert)
					}
					if ev.Kind == core.RunnerEventTurnDone && diff != nil {
						sig := diffSignature(*diff)
						if sig != lastDiffSig {
							lastDiffSig = sig
							if diffAlert, diffTriggered := o.rt.arbiter.Monitor().RecordDiffStat(opts.swarmID, opts.agentName, *diff); diffTriggered {
								o.rt.dispatchArbiterAlert(*diffAlert)
							} else if diff.Insertions > 0 || diff.Deletions > 0 || (diff.Dirty && len(diff.ChangedFiles) > 0) {
								o.rt.arbiter.RecordProgress(opts.swarmID, opts.agentName, arbiter.ProgressReport{
									Kind:         "worktree_diff",
									TouchedPaths: diff.ChangedFiles,
									ObservedAt:   ev.ObservedAt,
								})
							}
						}
					}
				}

				if ev.Kind == core.RunnerEventExited {
					o.mu.Lock()
					if cur, ok := o.sessions[handle.AgentID]; ok && cur.handle.SessionID == handle.SessionID {
						delete(o.sessions, handle.AgentID)
					}
					delete(o.turnStates, agentID)
					o.mu.Unlock()
					if o.rt.engine != nil {
						o.rt.engine.UnbindSessionIfMatch(opts.swarmID, opts.agentName, handle.AgentID)
					}
					return
				}
			}
		}
	}()
}

func resolveDataDir(raw string) (string, error) {
	dir := strings.TrimSpace(raw)
	if dir == "" {
		var err error
		dir, err = DefaultDataDir()
		if err != nil {
			return "", err
		}
	} else if strings.HasPrefix(dir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("解析用户主目录失败: %w", err)
		}
		dir = filepath.Join(home, dir[2:])
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("解析数据目录失败 %s: %w", raw, err)
	}
	return filepath.Clean(abs), nil
}

func resolveWaitTimeout(explicit time.Duration) (time.Duration, error) {
	if explicit < 0 {
		return 0, fmt.Errorf("%w: WaitTimeout 不能为负数 (%s)", core.ErrInvalidArgument, explicit)
	}
	if explicit > 0 {
		return explicit, nil
	}
	raw := strings.TrimSpace(os.Getenv("NERV_SWARM_WAIT_TIMEOUT_SEC"))
	if raw == "" {
		return 0, nil
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec < mcp.MinWaitTimeoutSec || sec > mcp.MaxWaitTimeoutSec {
		return 0, fmt.Errorf("%w: 环境变量 NERV_SWARM_WAIT_TIMEOUT_SEC 必须为 %d..%d 的整数 (%q)", core.ErrInvalidArgument, mcp.MinWaitTimeoutSec, mcp.MaxWaitTimeoutSec, raw)
	}
	return time.Duration(sec) * time.Second, nil
}

func resolveWorkDir(raw string) (string, error) {
	dir := strings.TrimSpace(raw)
	if dir == "" {
		var err error
		dir, err = os.Getwd()
		if err != nil {
			return "", fmt.Errorf("获取当前工作目录失败: %w", err)
		}
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("解析工作目录失败 %s: %w", raw, err)
	}
	return filepath.Clean(abs), nil
}

func normalizeConnectAddr(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// resolveMCPBaseURL 优先使用显式配置的对外可达 AdvertiseHTTPAddr（支持跨物理机 Tailscale/LAN），
// 仅为空时回退至本机 baseURL。
func resolveMCPBaseURL(advertiseHTTPAddr, baseURL string) string {
	addr := strings.TrimRight(strings.TrimSpace(advertiseHTTPAddr), "/")
	if addr == "" {
		return strings.TrimRight(strings.TrimSpace(baseURL), "/")
	}
	lower := strings.ToLower(addr)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		addr = "http://" + addr
	}
	return addr
}

func extractHTTPBearer(r *http.Request) string {
	if tok := strings.TrimSpace(r.Header.Get(mcp.HeaderToken)); tok != "" {
		return tok
	}
	if authz := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(authz), "bearer ") {
		return strings.TrimSpace(authz[7:])
	}
	return ""
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func shortHex() string {
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return hex.EncodeToString(buf[:])
}
