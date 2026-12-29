package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/driverbridge"
	"github.com/nerv-project/nerv/vnext/mcp"
	"github.com/nerv-project/nerv/vnext/storage"
	"github.com/nerv-project/nerv/vnext/worktree"
)

// Version 为 NERV vNext 单二进制与 Headless 运行时版本号。
const Version = "v0.1.0-vnext"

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

// Runtime 是 NERV vNext 纯 Headless 单机运行时的极薄组合根。
type Runtime struct {
	dataDir    string
	workDir    string
	nodeID     string
	ownerID    string
	listenAddr string
	baseURL    string
	startedAt  time.Time

	rawStore    *storage.SQLiteStore
	store       core.Store
	bus         *core.MemoryBus
	worktree    core.WorktreeManager
	rawRunner   core.Runner
	ownedBridge *driverbridge.BridgeRunner
	runner      *observingRunner
	auth        core.Authenticator
	authz       core.Authorizer
	engine      *mcp.Engine
	handler     http.Handler
	httpServer  *http.Server
	httpWG      sync.WaitGroup

	tracker *footprintTracker

	watchCtx    context.Context
	watchCancel context.CancelFunc
	watchWG     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// New 装配 SQLiteStore、MemoryBus、WorktreeAdapter、Runner、MCP Engine 与 Headless HTTP 服务。
func New(ctx context.Context, cfg Config) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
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
	auth := cfg.Auth
	if auth == nil {
		auth = core.NoopAuth{DefaultOwnerID: ownerID}
	}
	authz := cfg.Authorizer
	if authz == nil {
		authz = core.NoopAuth{DefaultOwnerID: ownerID}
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
	tracker := newFootprintTracker(rawStore, wtAdapter)
	rt := &Runtime{
		dataDir:     dataDir,
		workDir:     workDir,
		nodeID:      nodeID,
		ownerID:     ownerID,
		listenAddr:  actualAddr,
		baseURL:     baseURL,
		startedAt:   time.Now().UTC(),
		rawStore:    rawStore,
		store:       &footprintStore{Store: rawStore, tracker: tracker},
		bus:         bus,
		worktree:    wtAdapter,
		rawRunner:   rawRunner,
		ownedBridge: ownedBridge,
		auth:        auth,
		authz:       authz,
		tracker:     tracker,
		watchCtx:    watchCtx,
		watchCancel: watchCancel,
	}
	rt.runner = &observingRunner{
		Runner:   rawRunner,
		rt:       rt,
		sessions: make(map[string]trackedSession),
	}

	debateRunner := cfg.DebateRunner
	if debateRunner == nil {
		debateRunner = rt.defaultDebateRunner
	}

	eng, err := mcp.NewEngine(mcp.Config{
		Store:              rt.store,
		Runner:             rt.runner,
		Bus:                bus,
		Worktree:           wtAdapter,
		Authenticator:      auth,
		Authorizer:         authz,
		DebateRunner:       debateRunner,
		VerdictHandler:     cfg.VerdictHandler,
		PoolProvider:       cfg.PoolProvider,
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
		watchCancel()
		return nil, fmt.Errorf("初始化 MCP 内核失败: %w", err)
	}
	rt.engine = eng
	rt.handler = rt.buildHTTPHandler()
	rt.httpServer = &http.Server{
		Handler:           rt.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	cleanupStore = false
	cleanupBridge = false
	cleanupListener = false

	rt.httpWG.Add(1)
	go func() {
		defer rt.httpWG.Done()
		_ = rt.httpServer.Serve(ln)
	}()

	return rt, nil
}

// BaseURL 返回面向本机受管子进程可达的 HTTP 基地址（如 http://127.0.0.1:7620）。
func (r *Runtime) BaseURL() string { return r.baseURL }

// ListenAddr 返回实际绑定的 TCP 地址。
func (r *Runtime) ListenAddr() string { return r.listenAddr }

// Handler 返回挂载 /mcp/{worker,coordinator,arbiter}、/healthz 与 /status 的 HTTP 处理器。
func (r *Runtime) Handler() http.Handler { return r.handler }

// Engine 返回共享 MCP 执行内核。
func (r *Runtime) Engine() *mcp.Engine { return r.engine }

// Store 返回带旁路足迹融合视图的存储接口。
func (r *Runtime) Store() core.Store { return r.store }

// Bus 返回零轮询事件总线。
func (r *Runtime) Bus() core.EventBus { return r.bus }

// Runner 返回经旁路观测封装的执行器接口。
func (r *Runtime) Runner() core.Runner { return r.runner }

// ServeStdio 启动外部单对话宿主的 Stdio JSON-RPC 2.0 入口。
func (r *Runtime) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	actor, err := r.auth.Authenticate(ctx, core.AuthMetadata{ActorHint: "coordinator"})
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

// Close 幂等且优雅地关闭 HTTP、停止后台辩论与旁路观测、终止全部活跃会话并关闭 SQLite。
func (r *Runtime) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
		}
		var errs []error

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

		// 先取消旁路事件监听并等待退出，避免关停期间继续写 SQLite 或残留订阅协程。
		r.watchCancel()
		r.watchWG.Wait()

		if err := r.runner.killAll(ctx); err != nil {
			errs = append(errs, err)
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

func (r *Runtime) buildHTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mcpHandler := mcp.NewHTTPHandler(r.engine)
	mux.Handle(mcp.PathWorker, mcpHandler)
	mux.Handle(mcp.PathCoordinator, mcpHandler)
	mux.Handle(mcp.PathArbiter, mcpHandler)
	mux.HandleFunc("/healthz", r.handleHealthz)
	mux.HandleFunc("/status", r.handleStatus)
	return mux
}

func (r *Runtime) handleHealthz(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "仅支持 GET/HEAD 请求", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"node_id": r.nodeID,
		"version": Version,
	})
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

// defaultDebateRunner 基于底层 Runner 为单个参评者启动临时只读孤立会话（无 MCP 入口、盲评互不可见），
// 收集其本轮立场并确保无论成功/失败/超时均立即回收子进程。
func (r *Runtime) defaultDebateRunner(ctx context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
	if r.rawRunner == nil {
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
	handle, err := r.rawRunner.Spawn(ctx, core.SpawnRequest{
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
		_ = r.rawRunner.Kill(killCtx, handle)
	}()

	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evCh, err := r.rawRunner.Events(evCtx, handle)
	if err != nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("订阅盲评审员 %s 事件失败: %w", req.Participant.Name, err)
	}

	turnID, err := r.rawRunner.SendTurn(ctx, handle, core.TurnRequest{Prompt: prompt})
	if err != nil {
		return mcp.DebateParticipantResult{}, fmt.Errorf("下发盲评审题至 %s 失败: %w", req.Participant.Name, err)
	}

	var out strings.Builder
	for {
		select {
		case <-ctx.Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = r.rawRunner.CancelTurn(cancelCtx, handle, turnID)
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
	if caps, err := r.rawRunner.Harnesses(ctx); err == nil {
		for _, c := range caps {
			if c.Available && c.Name != "" {
				return c.Name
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
	watchCancel context.CancelFunc
}

type observingRunner struct {
	core.Runner
	rt       *Runtime
	mu       sync.Mutex
	sessions map[string]trackedSession
}

func (o *observingRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	handle, err := o.Runner.Spawn(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	o.startWatching(req, handle)
	return handle, nil
}

func (o *observingRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	handle, err := o.Runner.Fork(ctx, req)
	if err != nil {
		return core.SessionHandle{}, err
	}
	o.startWatching(req.Spawn, handle)
	return handle, nil
}

func (o *observingRunner) Kill(ctx context.Context, handle core.SessionHandle) error {
	o.mu.Lock()
	ts, ok := o.sessions[handle.AgentID]
	delete(o.sessions, handle.AgentID)
	o.mu.Unlock()

	err := o.Runner.Kill(ctx, handle)
	if ok && ts.watchCancel != nil {
		ts.watchCancel()
	}
	return err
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
		if ts.watchCancel != nil {
			ts.watchCancel()
		}
		if err := o.Runner.Kill(ctx, ts.handle); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (o *observingRunner) startWatching(req core.SpawnRequest, handle core.SessionHandle) {
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = handle.AgentID
	}
	o.rt.tracker.reset(req.SwarmID, req.AgentName, agentID)

	sessCtx, sessCancel := context.WithCancel(o.rt.watchCtx)
	evCh, err := o.Runner.Events(sessCtx, handle)
	if err != nil {
		sessCancel()
		o.mu.Lock()
		o.sessions[handle.AgentID] = trackedSession{handle: handle}
		o.mu.Unlock()
		return
	}

	o.mu.Lock()
	o.sessions[handle.AgentID] = trackedSession{handle: handle, watchCancel: sessCancel}
	o.mu.Unlock()

	o.rt.watchWG.Add(1)
	go func() {
		defer o.rt.watchWG.Done()
		defer sessCancel()
		defer func() {
			o.mu.Lock()
			if cur, ok := o.sessions[handle.AgentID]; ok && cur.handle.SessionID == handle.SessionID {
				delete(o.sessions, handle.AgentID)
			}
			o.mu.Unlock()
		}()

		for {
			select {
			case <-sessCtx.Done():
				return
			case ev, ok := <-evCh:
				if !ok {
					return
				}
				o.rt.tracker.applyEvent(sessCtx, req.SwarmID, req.AgentName, agentID, req.WorkDir, ev)
				if ev.Kind == core.RunnerEventExited {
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
