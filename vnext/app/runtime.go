package app

import (
	"context"
	"crypto/rand"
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
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/vnext/api"
	"github.com/nerv-project/nerv/vnext/arbiter"
	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/driverbridge"
	"github.com/nerv-project/nerv/vnext/mcp"
	"github.com/nerv-project/nerv/vnext/storage"
	"github.com/nerv-project/nerv/vnext/transport"
	"github.com/nerv-project/nerv/vnext/worktree"
)

// Version 为 NERV vNext 单二进制与 Headless 运行时版本号。
const Version = "v0.1.0-vnext"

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
	DriverConfig       driverbridge.Config

	// Cut 3：Fresh Arbiter 动态裁决装配选项。
	ArbiterConfig       arbiter.Config
	ArbiterExecutor     arbiter.ArbiterExecutor
	ArbiterEvalInterval time.Duration

	// Cut 4：纯 Headless 玻璃观察窗 API 与可插拔 Auth 配置。
	AuthToken       string
	CORSAllowOrigin string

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

// DefaultDataDir 返回默认单机状态目录（~/.nerv-next）。
func DefaultDataDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("解析用户主目录失败: %w", err)
	}
	return filepath.Join(home, ".nerv-next"), nil
}

// Runtime 是 NERV vNext 纯 Headless 运行时的极薄组合根，统一装配存储、事件总线、
// 工作树隔离、异构驱动桥、透明单机/多机资源池、Fresh Arbiter、MCP 内核与观测 API。
type Runtime struct {
	dataDir        string
	workDir        string
	nodeID         string
	ownerID        string
	listenAddr     string
	baseURL        string
	authToken      string
	defaultModel   string
	defaultEffort  string
	spillThreshold int
	startedAt      time.Time

	rawStore     *storage.SQLiteStore
	store        core.Store
	bus          *core.MemoryBus
	wtAdapter    *WorktreeAdapter
	worktree     core.WorktreeManager
	rawRunner    core.Runner
	poolRunner   core.Runner
	ownedBridge  *driverbridge.BridgeRunner
	runner       *observingRunner
	pool         transport.Pool
	localPool    *transport.LocalPool
	meshPool     *transport.MeshPool
	poolProvider mcp.PoolProvider
	auth         core.Authenticator
	authz        core.Authorizer
	arbiter      *arbiter.Engine
	engine       *mcp.Engine
	apiServer    *api.Server
	handler      http.Handler
	httpServer   *http.Server
	httpWG       sync.WaitGroup

	tracker *footprintTracker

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

	bus, err := core.NewMemoryBus(0)
	if err != nil {
		return nil, fmt.Errorf("初始化内存事件总线失败: %w", err)
	}

	wtAdapter := NewWorktreeAdapter(worktree.NewManager(cfg.WorktreeBaseDir))

	rawRunner := cfg.Runner
	var ownedBridge *driverbridge.BridgeRunner
	if rawRunner == nil {
		dcfg := cfg.DriverConfig
		if strings.TrimSpace(dcfg.StateDir) == "" {
			dcfg.StateDir = filepath.Join(dataDir, "runtime")
		}
		if strings.TrimSpace(dcfg.OwnerID) == "" {
			dcfg.OwnerID = ownerID
		}
		if strings.TrimSpace(dcfg.NodeID) == "" {
			dcfg.NodeID = nodeID
		}
		ownedBridge, err = driverbridge.NewBridgeRunner(dcfg)
		if err != nil {
			return nil, fmt.Errorf("初始化驱动桥失败: %w", err)
		}
		rawRunner = ownedBridge
	}
	cleanupBridge := true
	defer func() {
		if cleanupBridge && ownedBridge != nil {
			_ = ownedBridge.Close(context.Background())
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

	watchCtx, watchCancel := context.WithCancel(context.Background())
	cleanupWatch := true
	defer func() {
		if cleanupWatch {
			watchCancel()
		}
	}()

	tracker := newFootprintTracker(rawStore, wtAdapter)
	rt := &Runtime{
		dataDir:        dataDir,
		workDir:        workDir,
		nodeID:         nodeID,
		ownerID:        ownerID,
		listenAddr:     actualAddr,
		baseURL:        baseURL,
		authToken:      strings.TrimSpace(cfg.AuthToken),
		defaultModel:   strings.TrimSpace(cfg.DefaultModel),
		defaultEffort:  strings.TrimSpace(cfg.DefaultEffort),
		spillThreshold: cfg.SpillThreshold,
		startedAt:      time.Now().UTC(),
		rawStore:       rawStore,
		bus:            bus,
		wtAdapter:      wtAdapter,
		worktree:       wtAdapter,
		rawRunner:      rawRunner,
		ownedBridge:    ownedBridge,
		poolProvider:   cfg.PoolProvider,
		auth:           auth,
		authz:          authz,
		tracker:        tracker,
		watchCtx:       watchCtx,
		watchCancel:    watchCancel,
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
	rt.store = &footprintStore{
		Store:            pool.Store(),
		tracker:          tracker,
		resolveAgentNode: resolveAgentNode,
		onSwarmSaved: func(sw core.SwarmInfo) {
			if rt.arbiter != nil && strings.TrimSpace(sw.Title) != "" {
				rt.arbiter.SetSwarmGoal(sw.ID, sw.Title)
			}
		},
		onAgentSaved: func(ag core.AgentInfo) {
			if rt.arbiter != nil && (ag.State == core.AgentStateKilled || ag.State == core.AgentStateStopped) {
				rt.arbiter.UntrackAgent(ag.SwarmID, ag.Name)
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

	rt.runner = &observingRunner{
		Runner:   rt.poolRunner,
		rt:       rt,
		sessions: make(map[string]trackedSession),
	}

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
		arbCfg.MCPBaseURL = baseURL
	}
	if arbCfg.Executor == nil {
		arbCfg.Executor = cfg.ArbiterExecutor
	}
	arbEngine, err := arbiter.NewEngine(arbCfg)
	if err != nil {
		return nil, fmt.Errorf("初始化 Fresh Arbiter 引擎失败: %w", err)
	}
	rt.arbiter = arbEngine
	if existingSwarms, listErr := rawStore.ListSwarms(ctx); listErr == nil {
		for _, sw := range existingSwarms {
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
		Store:              rt.store,
		Runner:             rt.runner,
		Bus:                bus,
		Worktree:           wtAdapter,
		Authenticator:      auth,
		Authorizer:         authz,
		DebateRunner:       debateRunner,
		VerdictHandler:     verdictHandler,
		PoolProvider:       rt.PoolNodes,
		MCPBaseURL:         baseURL,
		LocalNodeID:        nodeID,
		DefaultHarness:     cfg.DefaultHarness,
		DefaultModel:       cfg.DefaultModel,
		DefaultEffort:      cfg.DefaultEffort,
		DefaultWorkDir:     workDir,
		TempDir:            cfg.TempDir,
		SpillThreshold:     cfg.SpillThreshold,
		WaitTimeout:        cfg.WaitTimeout,
		DebateRoundTimeout: cfg.DebateRoundTimeout,
	})
	if err != nil {
		return nil, fmt.Errorf("初始化 MCP 内核失败: %w", err)
	}
	rt.engine = eng

	apiSrv, err := api.NewServer(api.Deps{
		Store:           rt.store,
		Bus:             bus,
		Auth:            auth,
		Authorizer:      authz,
		SwarmController: &runtimeSwarmController{rt: rt},
		WorktreeDiff:    wtAdapter,
		Pool:            api.PoolReaderFunc(rt.PoolNodes),
		Arbiter:         api.ArbiterReaderFunc(rt.listArbiterRecords),
		Version:         Version,
		NodeID:          nodeID,
		DefaultWorkDir:  workDir,
		CORSAllowOrigin: cfg.CORSAllowOrigin,
	})
	if err != nil {
		_ = eng.Close()
		return nil, fmt.Errorf("初始化观测 API 服务失败: %w", err)
	}
	rt.apiServer = apiSrv

	rt.handler = rt.buildHTTPHandler(artifactAuth, artifactAuthz)
	rt.httpServer = &http.Server{
		Handler:           rt.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	cleanupStore = false
	cleanupBridge = false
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

	rt.startArbiterLoop(evalInterval)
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
func (r *Runtime) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}
		var errs []error

		// 先关闭 SSE 长连接与取消后台监测/Arbiter 循环，避免 HTTP Shutdown 阻塞。
		if r.apiServer != nil {
			r.apiServer.Close()
		}
		r.watchCancel()

		if r.httpServer != nil {
			if err := r.httpServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errs = append(errs, fmt.Errorf("关闭 HTTP 服务失败: %w", err))
			}
			r.httpWG.Wait()
		}
		if r.engine != nil {
			if err := r.engine.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		// 等待全部旁路事件监听、EvaluateDue 与在途 HandleAlert 退出，避免继续写 SQLite。
		r.watchWG.Wait()

		// 在关闭 MeshPool 之前终止残留会话，确保远端 kill RPC 可正常送达。
		if r.runner != nil {
			if err := r.runner.killAll(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if r.pool != nil {
			if err := r.pool.Close(); err != nil {
				errs = append(errs, fmt.Errorf("关闭资源池失败: %w", err))
			}
		}
		if r.ownedBridge != nil {
			if err := r.ownedBridge.Close(ctx); err != nil {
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

func (r *Runtime) startArbiterLoop(interval time.Duration) {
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
				_, _ = r.arbiter.EvaluateDue(r.watchCtx)
			}
		}
	}()
}

func (r *Runtime) dispatchArbiterAlert(alert arbiter.Alert) {
	if r.arbiter == nil || r.watchCtx.Err() != nil {
		return
	}
	r.watchWG.Add(1)
	go func() {
		defer r.watchWG.Done()
		_, _ = r.arbiter.HandleAlert(r.watchCtx, alert)
	}()
}

func (r *Runtime) listArbiterRecords(_ context.Context, swarmID string) ([]api.ArbiterRecord, error) {
	if r.arbiter == nil {
		return []api.ArbiterRecord{}, nil
	}
	return mapArbiterRecords(r.arbiter.Records(swarmID)), nil
}

func (r *Runtime) buildHTTPHandler(artifactAuth core.Authenticator, artifactAuthz core.Authorizer) http.Handler {
	mux := http.NewServeMux()
	mcpHandler := mcp.NewHTTPHandler(r.engine)
	mux.Handle(mcp.PathWorker, mcpHandler)
	mux.Handle(mcp.PathCoordinator, mcpHandler)
	mux.Handle(mcp.PathArbiter, mcpHandler)
	mux.HandleFunc("/status", r.handleStatus)
	if r.meshPool != nil {
		mux.Handle(transport.ArtifactHTTPPathPrefix, r.meshPool.ArtifactHandler(artifactAuth, artifactAuthz))
	}
	mux.Handle("/", r.apiServer)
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

	prompt := buildDebatePrompt(req)
	agentID := fmt.Sprintf("debp-%s-r%d-%s-%s", req.DebateID, req.Round, req.Participant.Name, shortHex())
	handle, err := runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:      req.SwarmID,
		AgentID:      agentID,
		AgentName:    req.Participant.Name,
		Role:         core.AgentRoleVerifier,
		Harness:      harness,
		Model:        req.Participant.Model,
		Effort:       req.Participant.Effort,
		WorkDir:      workDir,
		SystemPrompt: "你是独立只读评审员。仅基于议题与参考信息独立给出简洁立场、关键依据与风险权衡，严禁修改文件。",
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
				return mcp.DebateParticipantResult{
					Position: pos,
					Harness:  harness,
					Model:    req.Participant.Model,
				}, nil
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
				return mcp.DebateParticipantResult{
					Position: strings.TrimSpace(out.String()),
					Harness:  harness,
					Model:    req.Participant.Model,
				}, nil
			case core.RunnerEventTurnFailed:
				return mcp.DebateParticipantResult{}, fmt.Errorf("盲评审员 %s 回合失败: %s", req.Participant.Name, ev.Error)
			case core.RunnerEventExited:
				pos := strings.TrimSpace(out.String())
				if pos != "" {
					return mcp.DebateParticipantResult{
						Position: pos,
						Harness:  harness,
						Model:    req.Participant.Model,
					}, nil
				}
				return mcp.DebateParticipantResult{}, fmt.Errorf("盲评审员 %s 意外退出: %s", req.Participant.Name, ev.Error)
			}
		}
	}
}

func (r *Runtime) firstAvailableHarness(ctx context.Context) string {
	runner := r.poolRunner
	if runner == nil {
		runner = r.rawRunner
	}
	if runner != nil {
		if caps, err := runner.Harnesses(ctx); err == nil {
			for _, c := range caps {
				if c.Available && c.Name != "" {
					return c.Name
				}
			}
		}
	}
	return "codex"
}

func buildDebatePrompt(req mcp.DebateParticipantRequest) string {
	var b strings.Builder
	fmt.Fprintf(&b, "议题：%s\n轮次：%d", req.Topic, req.Round)
	if req.Blind && req.Round == 1 {
		b.WriteString("（独立盲评：请勿假设其他评审员立场）")
	}
	if len(req.ContextRefs) > 0 {
		fmt.Fprintf(&b, "\n参考引用：%s", strings.Join(req.ContextRefs, ", "))
	}
	if strings.TrimSpace(req.PreviousSummary) != "" {
		fmt.Fprintf(&b, "\n\n前序已齐揭立场：\n%s", req.PreviousSummary)
	}
	return b.String()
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
	rt       *Runtime
	mu       sync.Mutex
	sessions map[string]trackedSession
}

func (o *observingRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	if err := o.validateSingleNodeTarget(req.NodeID); err != nil {
		return core.SessionHandle{}, err
	}
	req = o.attachAuthTokenEnv(req)
	handle, err := o.Runner.Spawn(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	if strings.TrimSpace(handle.NodeID) == "" {
		handle.NodeID = o.rt.nodeID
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
	handle, err := o.Runner.Fork(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	if strings.TrimSpace(handle.NodeID) == "" {
		handle.NodeID = o.rt.nodeID
	}
	o.startWatching(req.Spawn, handle)
	return handle, nil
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
	o.mu.Unlock()

	// 严格按「先取消 watcher -> 再注销 Arbiter 追踪 -> 最后 Kill 进程」顺序执行，
	// 防止主动终止产生的非零退出事件穿透 watcher 复活僵尸追踪或误触发 SignalAbnormalExit。
	if ok && ts.watchCancel != nil {
		ts.watchCancel()
	}
	if ok && ts.role != core.AgentRoleArbiter && o.rt.arbiter != nil {
		o.rt.arbiter.UntrackAgent(ts.swarmID, ts.agentName)
	}

	return o.Runner.Kill(ctx, handle)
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

func (o *observingRunner) activeCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.sessions)
}

func (o *observingRunner) killAll(ctx context.Context) error {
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

func (o *observingRunner) startWatching(req core.SpawnRequest, handle core.SessionHandle) {
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = handle.AgentID
	}
	o.rt.tracker.reset(req.SwarmID, req.AgentName, agentID)

	// 同步登记受管 Worker 到 Fresh Arbiter（换血派生由 arbiter.Engine 自行保留 SliceID 登记，避免覆写切片标识）。
	if o.rt.arbiter != nil &&
		req.Role != core.AgentRoleArbiter &&
		req.Role != core.AgentRoleCoordinator &&
		!isArbiterReplacementPrompt(req.InitialPrompt) {
		wtInfo, _ := o.rt.wtAdapter.Lookup(req.WorkDir)
		o.rt.arbiter.TrackAgent(arbiter.AgentMeta{
			SwarmID:        req.SwarmID,
			SliceID:        strings.ToLower(strings.TrimSpace(req.AgentName)),
			AgentID:        agentID,
			AgentName:      req.AgentName,
			Role:           req.Role,
			Harness:        req.Harness,
			WorkDir:        req.WorkDir,
			WorktreeBranch: wtInfo.Branch,
			BaseCommit:     wtInfo.BaseCommit,
			OriginalBrief:  extractBriefFromInitialPrompt(req.InitialPrompt),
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
			swarmID:   req.SwarmID,
			agentName: req.AgentName,
			role:      req.Role,
		}
		o.mu.Unlock()
		return
	}

	o.mu.Lock()
	o.sessions[handle.AgentID] = trackedSession{
		handle:      handle,
		swarmID:     req.SwarmID,
		agentName:   req.AgentName,
		role:        req.Role,
		watchCancel: sessCancel,
	}
	o.mu.Unlock()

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
				diff := o.rt.tracker.applyEvent(sessCtx, req.SwarmID, req.AgentName, agentID, req.WorkDir, ev)

				if o.rt.arbiter != nil && req.Role != core.AgentRoleArbiter && req.Role != core.AgentRoleCoordinator {
					if alert, triggered := o.rt.arbiter.Monitor().Observe(req.SwarmID, req.AgentName, ev); triggered {
						o.rt.dispatchArbiterAlert(*alert)
					}
					if ev.Kind == core.RunnerEventTurnDone && diff != nil {
						sig := diffSignature(*diff)
						if sig != lastDiffSig {
							lastDiffSig = sig
							if diffAlert, diffTriggered := o.rt.arbiter.Monitor().RecordDiffStat(req.SwarmID, req.AgentName, *diff); diffTriggered {
								o.rt.dispatchArbiterAlert(*diffAlert)
							} else if diff.Dirty && (diff.Insertions > 0 || diff.Deletions > 0 || len(diff.ChangedFiles) > 0) {
								o.rt.arbiter.RecordProgress(req.SwarmID, req.AgentName, arbiter.ProgressReport{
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
					o.mu.Unlock()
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
