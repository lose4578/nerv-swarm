package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nerv-project/nerv/vnext/core"
)

const (
	// DefaultSSEHeartbeat 为 SSE 流默认心跳注释发送周期。
	DefaultSSEHeartbeat = 15 * time.Second
	// DefaultMaxBodyBytes 为单次 JSON 请求体默认大小上限（2 MiB）。
	DefaultMaxBodyBytes int64 = 2 * 1024 * 1024
)

// StartSwarmRequest 描述通过 API 启动新蜂群的输入载荷。
type StartSwarmRequest struct {
	Title   string `json:"title,omitempty"`
	WorkDir string `json:"work_dir,omitempty"`
}

// ChatRequest 描述人类通过唯一干净主对话入口投递给 Coordinator 的指令。
type ChatRequest struct {
	Text string   `json:"text"`
	Refs []string `json:"refs,omitempty"`
}

// SwarmController 为可选的蜂群生命周期与人类主对话控制扩展接口。
// 若未注入，Server 自动使用 Deps.Store + Deps.Bus 执行基础创建、停止与消息投递唤醒。
// 注入该接口时，实现方全权负责持久化与 EventBus 唤醒，Server 不再重复写入。
type SwarmController interface {
	StartSwarm(ctx context.Context, actor core.Actor, req StartSwarmRequest) (core.SwarmInfo, error)
	StopSwarm(ctx context.Context, actor core.Actor, swarmID string) (core.SwarmInfo, error)
	SendHumanMessage(ctx context.Context, actor core.Actor, swarmID string, req ChatRequest) (core.Message, error)
}

// WorktreeDiffReader 按工作树目录读取实时 Git 变更摘要（core.WorktreeManager 天然满足此接口）。
type WorktreeDiffReader interface {
	DiffStat(ctx context.Context, worktreeDir string) (core.WorktreeDiff, error)
}

// PoolReader 返回单机或跨机算力池节点快照。
type PoolReader interface {
	ListNodes(ctx context.Context) ([]core.PoolNode, error)
}

// PoolReaderFunc 允许直接使用函数适配 PoolReader。
type PoolReaderFunc func(ctx context.Context) ([]core.PoolNode, error)

// ListNodes 调用底层节点读取函数。
func (f PoolReaderFunc) ListNodes(ctx context.Context) ([]core.PoolNode, error) {
	return f(ctx)
}

// ArbiterRecord 描述单次 Fresh Arbiter 裁决的观测摘要，避免 vnext/api 强耦合 vnext/arbiter。
type ArbiterRecord struct {
	ID               string              `json:"id"`
	SwarmID          string              `json:"swarm_id"`
	AgentName        string              `json:"agent_name"`
	Trigger          string              `json:"trigger,omitempty"`
	Signals          []string            `json:"signals,omitempty"`
	ArbiterHarness   string              `json:"arbiter_harness,omitempty"`
	Verdict          core.ArbiterVerdict `json:"verdict"`
	SnapshotArtifact string              `json:"snapshot_artifact,omitempty"`
	ReplacementAgent string              `json:"replacement_agent,omitempty"`
	Error            string              `json:"error,omitempty"`
	CreatedAt        time.Time           `json:"created_at"`
}

// ArbiterReader 返回指定蜂群近期的 Fresh Arbiter 裁决摘要列表。
type ArbiterReader interface {
	ListArbiterRecords(ctx context.Context, swarmID string) ([]ArbiterRecord, error)
}

// ArbiterReaderFunc 允许直接使用函数适配 ArbiterReader。
type ArbiterReaderFunc func(ctx context.Context, swarmID string) ([]ArbiterRecord, error)

// ListArbiterRecords 调用底层裁决记录读取函数。
func (f ArbiterReaderFunc) ListArbiterRecords(ctx context.Context, swarmID string) ([]ArbiterRecord, error) {
	return f(ctx, swarmID)
}

// Deps 聚合纯 Headless 玻璃观察窗与单对话控制 API 所需的极简可注入依赖。
type Deps struct {
	Store           core.Store
	Bus             core.EventBus
	Auth            core.Authenticator
	Authorizer      core.Authorizer
	SwarmController SwarmController
	WorktreeDiff    WorktreeDiffReader
	Pool            PoolReader
	Arbiter         ArbiterReader

	// 可选运行时展示与传输参数（零值均走安全默认值）。
	Version          string
	NodeID           string
	DefaultWorkDir   string
	DefaultProjectID string
	CORSAllowOrigin  string
	SSEHeartbeat     time.Duration
	MaxBodyBytes     int64
	Now              func() time.Time
}

// SwarmSummary 描述单条蜂群的轻量观测摘要。
type SwarmSummary struct {
	ID           string           `json:"id"`
	Title        string           `json:"title,omitempty"`
	WorkDir      string           `json:"work_dir"`
	OwnerID      string           `json:"owner_id"`
	Status       core.SwarmStatus `json:"status"`
	Head         int64            `json:"head"`
	AgentCount   int              `json:"agent_count"`
	ActiveAgents int              `json:"active_agents"`
	DebateCount  int              `json:"debate_count"`
	CreatedAt    time.Time        `json:"created_at"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

// StatusResponse 描述 GET /v1/status 的全局节点池与活跃蜂群摘要响应。
type StatusResponse struct {
	NodeID       string          `json:"node_id,omitempty"`
	Version      string          `json:"version,omitempty"`
	Nodes        []core.PoolNode `json:"nodes"`
	Swarms       []SwarmSummary  `json:"swarms"`
	ActiveSwarms int             `json:"active_swarms"`
	TotalSwarms  int             `json:"total_swarms"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

// ListSwarmsResponse 描述 GET /v1/swarms 响应体。
type ListSwarmsResponse struct {
	Swarms []SwarmSummary `json:"swarms"`
}

// SwarmResponse 描述创建或停止蜂群的返回结构。
type SwarmResponse struct {
	Swarm core.SwarmInfo `json:"swarm"`
}

// AgentView 在 core.AgentInfo（含 ContextFootprint）基础上附加可选实时 worktree_diff。
type AgentView struct {
	core.AgentInfo
	WorktreeDiff      *core.WorktreeDiff `json:"worktree_diff,omitempty"`
	WorktreeDiffError string             `json:"worktree_diff_error,omitempty"`
}

// SwarmDetailResponse 描述 GET /v1/swarms/{id} 的完整观察窗快照。
type SwarmDetailResponse struct {
	Swarm          core.SwarmInfo  `json:"swarm"`
	Agents         []AgentView     `json:"agents"`
	Debates        []core.Debate   `json:"debates"`
	ArbiterRecords []ArbiterRecord `json:"arbiter_records"`
	Head           int64           `json:"head"`
}

// MessagesResponse 描述 GET /v1/swarms/{id}/messages 响应，恒返权威 head 与 truncated。
type MessagesResponse struct {
	Messages  []core.Message `json:"messages"`
	Head      int64          `json:"head"`
	Truncated bool           `json:"truncated"`
}

// ChatResponse 描述 POST /v1/swarms/{id}/chat 的定序消息回包。
type ChatResponse struct {
	Message core.Message `json:"message"`
	Head    int64        `json:"head"`
}

// MemorySearchResponse 描述 GET /v1/memory 的项目活记忆检索结果。
type MemorySearchResponse struct {
	ProjectID string             `json:"project_id"`
	Query     string             `json:"query,omitempty"`
	Entries   []core.MemoryEntry `json:"entries"`
}

// Server 提供纯 Headless 玻璃观察窗 REST/JSON 与 SSE 实时事件流 http.Handler。
type Server struct {
	store           core.Store
	bus             core.EventBus
	authMW          *AuthMiddleware
	controller      SwarmController
	worktreeDiff    WorktreeDiffReader
	pool            PoolReader
	arbiter         ArbiterReader
	version          string
	nodeID           string
	defaultWorkDir   string
	defaultProjectID string
	corsAllowOrigin  string
	sseHeartbeat    time.Duration
	maxBodyBytes    int64
	now             func() time.Time

	handler       http.Handler
	closeCh       chan struct{}
	closeOnce     sync.Once
	activeStreams atomic.Int64
}

var _ http.Handler = (*Server)(nil)

// NewServer 校验并装配纯 Headless HTTP API 服务。
// Store 为必填项；Bus、Auth、Authorizer 为空时分别默认装配 MemoryBus 与 core.NoopAuth{}。
func NewServer(deps Deps) (*Server, error) {
	if deps.Store == nil {
		return nil, fmt.Errorf("%w: Deps.Store 不能为空", core.ErrInvalidArgument)
	}
	if deps.SSEHeartbeat < 0 {
		return nil, fmt.Errorf("%w: Deps.SSEHeartbeat 不能为负数 (%v)", core.ErrInvalidArgument, deps.SSEHeartbeat)
	}
	if deps.MaxBodyBytes < 0 {
		return nil, fmt.Errorf("%w: Deps.MaxBodyBytes 不能为负数 (%d)", core.ErrInvalidArgument, deps.MaxBodyBytes)
	}

	bus := deps.Bus
	if bus == nil {
		var err error
		bus, err = core.NewMemoryBus(0)
		if err != nil {
			return nil, fmt.Errorf("初始化默认事件总线失败: %w", err)
		}
	}

	heartbeat := deps.SSEHeartbeat
	if heartbeat == 0 {
		heartbeat = DefaultSSEHeartbeat
	}
	maxBody := deps.MaxBodyBytes
	if maxBody == 0 {
		maxBody = DefaultMaxBodyBytes
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &Server{
		store:           deps.Store,
		bus:             bus,
		authMW:          NewAuthMiddleware(deps.Auth, deps.Authorizer),
		controller:      deps.SwarmController,
		worktreeDiff:    deps.WorktreeDiff,
		pool:            deps.Pool,
		arbiter:         deps.Arbiter,
		version:          strings.TrimSpace(deps.Version),
		nodeID:           strings.TrimSpace(deps.NodeID),
		defaultWorkDir:   strings.TrimSpace(deps.DefaultWorkDir),
		defaultProjectID: strings.TrimSpace(deps.DefaultProjectID),
		corsAllowOrigin:  strings.TrimSpace(deps.CORSAllowOrigin),
		sseHeartbeat:    heartbeat,
		maxBodyBytes:    maxBody,
		now:             nowFn,
		closeCh:         make(chan struct{}),
	}
	s.handler = s.buildHandler()
	return s, nil
}

// ServeHTTP 实现标准 http.Handler 接口。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// Close 主动终止所有活跃 SSE 长连接以便服务优雅停机（幂等）。
func (s *Server) Close() {
	s.closeOnce.Do(func() {
		close(s.closeCh)
	})
}

// ActiveStreams 返回当前仍在运行中的 SSE 订阅流数量（便于可观测性与测试验证零泄漏）。
func (s *Server) ActiveStreams() int64 {
	return s.activeStreams.Load()
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	constResource := func(res string) func(*http.Request) string {
		return func(*http.Request) string { return res }
	}
	swarmIDFromPath := func(r *http.Request) string {
		return strings.TrimSpace(r.PathValue("id"))
	}
	swarmResource := func(r *http.Request) string {
		return "swarm:" + strings.TrimSpace(r.PathValue("id"))
	}
	artifactResource := func(r *http.Request) string {
		raw := strings.TrimSpace(r.PathValue("sha256"))
		if sha, err := core.ParseArtifactURI(raw); err == nil {
			return "artifact:" + sha
		}
		return "artifact:" + raw
	}
	memoryResource := func(r *http.Request) string {
		pid := strings.TrimSpace(r.URL.Query().Get("project_id"))
		if pid == "" {
			pid = s.defaultProjectID
		}
		if pid == "" {
			return "memory"
		}
		return "memory:" + pid
	}

	// 免鉴权探活端点（Go 1.22+ ServeMux 中 GET 自动同时匹配 HEAD）。
	mux.HandleFunc("GET /healthz", s.handleHealthz)

	mux.Handle("GET /v1/status",
		s.authMW.WrapFunc(ActionStatusRead, constResource("status"), nil, s.handleStatus))

	mux.Handle("GET /v1/swarms",
		s.authMW.WrapFunc(ActionSwarmsList, constResource("swarms"), nil, s.handleListSwarms))
	mux.Handle("POST /v1/swarms",
		s.authMW.WrapFunc(ActionSwarmsCreate, constResource("swarms"), nil, s.handleCreateSwarm))

	mux.Handle("GET /v1/swarms/{id}",
		s.authMW.WrapFunc(ActionSwarmsRead, swarmResource, swarmIDFromPath, s.handleGetSwarm))
	mux.Handle("POST /v1/swarms/{id}/stop",
		s.authMW.WrapFunc(ActionSwarmsStop, swarmResource, swarmIDFromPath, s.handleStopSwarm))
	mux.Handle("GET /v1/swarms/{id}/messages",
		s.authMW.WrapFunc(ActionMessagesRead, swarmResource, swarmIDFromPath, s.handleGetMessages))
	mux.Handle("POST /v1/swarms/{id}/chat",
		s.authMW.WrapFunc(ActionChatSend, swarmResource, swarmIDFromPath, s.handlePostChat))
	mux.Handle("GET /v1/swarms/{id}/events",
		s.authMW.WrapFunc(ActionEventsSubscribe, swarmResource, swarmIDFromPath, s.handleSwarmEvents))

	mux.Handle("GET /v1/artifacts/{sha256}",
		s.authMW.WrapFunc(ActionArtifactsRead, artifactResource, nil, s.handleGetArtifact))
	mux.Handle("GET /v1/memory",
		s.authMW.WrapFunc(ActionMemoryRead, memoryResource, nil, s.handleSearchMemory))

	if s.corsAllowOrigin != "" {
		return s.withCORS(mux)
	}
	return mux
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", s.corsAllowOrigin)
		if s.corsAllowOrigin != "*" {
			w.Header().Add("Vary", "Origin")
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Last-Event-ID, X-Nerv-Token, X-Nerv-Actor, X-Nerv-Owner")
		w.Header().Set("Access-Control-Expose-Headers", "Content-Type, X-Nerv-Artifact-SHA256, X-Nerv-Artifact-URI")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	resp := map[string]any{
		"ok":   true,
		"time": s.now().UTC(),
	}
	if s.nodeID != "" {
		resp["node_id"] = s.nodeID
	}
	if s.version != "" {
		resp["version"] = s.version
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	nodes := []core.PoolNode{}
	if s.pool != nil {
		list, err := s.pool.ListNodes(ctx)
		if err != nil {
			writeAPIError(w, fmt.Errorf("读取节点池状态失败: %w", err))
			return
		}
		if list != nil {
			nodes = list
		}
	}

	swarms, err := s.store.ListSwarms(ctx)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群列表失败: %w", err))
		return
	}

	activeSummaries := make([]SwarmSummary, 0, len(swarms))
	for _, sw := range swarms {
		if sw.Status == core.SwarmStatusStopped {
			continue
		}
		summary, err := s.buildSwarmSummary(ctx, sw)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		activeSummaries = append(activeSummaries, summary)
	}

	writeJSON(w, http.StatusOK, StatusResponse{
		NodeID:       s.nodeID,
		Version:      s.version,
		Nodes:        nodes,
		Swarms:       activeSummaries,
		ActiveSwarms: len(activeSummaries),
		TotalSwarms:  len(swarms),
		UpdatedAt:    s.now().UTC(),
	})
}

func (s *Server) handleListSwarms(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rawStatus := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("status")))
	if rawStatus != "" && rawStatus != string(core.SwarmStatusActive) && rawStatus != string(core.SwarmStatusStopped) {
		writeError(w, http.StatusBadRequest, "invalid_argument", fmt.Sprintf("非法 status 过滤值 %q，仅支持 active 或 stopped", rawStatus))
		return
	}

	swarms, err := s.store.ListSwarms(ctx)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群列表失败: %w", err))
		return
	}

	summaries := make([]SwarmSummary, 0, len(swarms))
	for _, sw := range swarms {
		if rawStatus != "" && string(sw.Status) != rawStatus {
			continue
		}
		summary, err := s.buildSwarmSummary(ctx, sw)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		summaries = append(summaries, summary)
	}

	writeJSON(w, http.StatusOK, ListSwarmsResponse{Swarms: summaries})
}

func (s *Server) handleCreateSwarm(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)

	var req StartSwarmRequest
	if err := s.decodeJSONBody(r, &req, true); err != nil {
		writeBodyDecodeError(w, err)
		return
	}

	if strings.TrimSpace(req.WorkDir) == "" {
		req.WorkDir = s.defaultWorkDir
	}

	if s.controller != nil {
		sw, err := s.controller.StartSwarm(ctx, actor, req)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, SwarmResponse{Swarm: sw})
		return
	}

	workDir := strings.TrimSpace(req.WorkDir)
	if workDir == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "work_dir 不能为空")
		return
	}
	workDir = filepath.Clean(workDir)

	now := s.now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}

	swarmID, err := newRandomID("swarm")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	coordID, err := newRandomID("agent")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	sw := core.SwarmInfo{
		ID:        swarmID,
		Title:     strings.TrimSpace(req.Title),
		WorkDir:   workDir,
		OwnerID:   ownerID,
		Status:    core.SwarmStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := s.store.SaveSwarm(ctx, sw); err != nil {
		writeAPIError(w, fmt.Errorf("保存新建蜂群失败: %w", err))
		return
	}

	coord := core.AgentInfo{
		ID:        coordID,
		SwarmID:   sw.ID,
		Name:      "coordinator",
		Role:      core.AgentRoleCoordinator,
		State:     core.AgentStateWaiting,
		Depth:     0,
		OwnerID:   ownerID,
		NodeID:    s.nodeID,
		Workspace: core.WorkspaceModeInherit,
		WorkDir:   workDir,
		Footprint: &core.ContextFootprint{Badge: core.HealthBadgeFresh},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := s.store.SaveAgent(ctx, coord); err != nil {
		writeAPIError(w, fmt.Errorf("注册主控成员失败: %w", err))
		return
	}

	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     sw.ID,
		Agent:       &coord,
		PublishedAt: now,
	})
	writeJSON(w, http.StatusCreated, SwarmResponse{Swarm: sw})
}

func (s *Server) handleStopSwarm(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 不能为空")
		return
	}

	if s.controller != nil {
		sw, err := s.controller.StopSwarm(ctx, actor, swarmID)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, SwarmResponse{Swarm: sw})
		return
	}

	sw, err := s.store.GetSwarm(ctx, swarmID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	sw.Status = core.SwarmStatusStopped
	sw.UpdatedAt = s.now().UTC()
	if err := s.store.SaveSwarm(ctx, sw); err != nil {
		writeAPIError(w, fmt.Errorf("更新蜂群停止状态失败: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, SwarmResponse{Swarm: sw})
}

func (s *Server) handleGetSwarm(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 不能为空")
		return
	}

	sw, err := s.store.GetSwarm(ctx, swarmID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	agents, err := s.store.ListAgents(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群成员失败: %w", err))
		return
	}
	debates, err := s.store.ListDebates(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群辩论记录失败: %w", err))
		return
	}
	head, err := s.store.HeadSeq(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群消息游标失败: %w", err))
		return
	}

	arbiterRecords := []ArbiterRecord{}
	if s.arbiter != nil {
		recs, err := s.arbiter.ListArbiterRecords(ctx, swarmID)
		if err != nil {
			writeAPIError(w, fmt.Errorf("读取 Arbiter 裁决摘要失败: %w", err))
			return
		}
		if recs != nil {
			arbiterRecords = recs
		}
	}

	agentViews := make([]AgentView, 0, len(agents))
	for _, a := range agents {
		view := AgentView{AgentInfo: a}
		if s.shouldReadWorktreeDiff(a) {
			diff, diffErr := s.worktreeDiff.DiffStat(ctx, a.WorkDir)
			if diffErr == nil {
				view.WorktreeDiff = &diff
			} else if !errors.Is(diffErr, core.ErrNotFound) && !errors.Is(diffErr, core.ErrNotGitRepo) && !errors.Is(diffErr, os.ErrNotExist) {
				view.WorktreeDiffError = diffErr.Error()
			}
		}
		agentViews = append(agentViews, view)
	}

	if debates == nil {
		debates = []core.Debate{}
	}

	writeJSON(w, http.StatusOK, SwarmDetailResponse{
		Swarm:          sw,
		Agents:         agentViews,
		Debates:        debates,
		ArbiterRecords: arbiterRecords,
		Head:           head,
	})
}

func (s *Server) shouldReadWorktreeDiff(a core.AgentInfo) bool {
	if s.worktreeDiff == nil {
		return false
	}
	if a.State == core.AgentStateKilled {
		return false
	}
	if strings.TrimSpace(a.WorkDir) == "" {
		return false
	}
	return a.Workspace == core.WorkspaceModeWorktree || strings.TrimSpace(a.WorktreeBranch) != ""
}

func (s *Server) handleGetMessages(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 不能为空")
		return
	}
	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}

	q := r.URL.Query()
	since, err := parseNonNegInt64Query(q.Get("since"), "since")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	tail, err := parseNonNegIntQuery(q.Get("tail"), "tail")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	limit, err := parseNonNegIntQuery(q.Get("limit"), "limit")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	res, err := s.store.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: swarmID,
		Channel: strings.TrimSpace(q.Get("channel")),
		Since:   since,
		Tail:    tail,
		Limit:   limit,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}

	msgs := res.Messages
	if msgs == nil {
		msgs = []core.Message{}
	}
	writeJSON(w, http.StatusOK, MessagesResponse{
		Messages:  msgs,
		Head:      res.Head,
		Truncated: res.Truncated,
	})
}

func (s *Server) handlePostChat(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	actor, _ := core.ActorFromContext(ctx)
	if actor.Kind != core.ActorKindHuman {
		writeError(w, http.StatusForbidden, "forbidden", "仅允许人类主体通过主对话入口向主控投递指令")
		return
	}

	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 不能为空")
		return
	}

	var req ChatRequest
	if err := s.decodeJSONBody(r, &req, false); err != nil {
		writeBodyDecodeError(w, err)
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "chat.text 不能为空")
		return
	}

	if s.controller != nil {
		saved, err := s.controller.SendHumanMessage(ctx, actor, swarmID, req)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, ChatResponse{
			Message: saved,
			Head:    saved.Seq,
		})
		return
	}

	sw, err := s.store.GetSwarm(ctx, swarmID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if sw.Status == core.SwarmStatusStopped {
		writeError(w, http.StatusConflict, "swarm_stopped", "目标蜂群已停止，无法投递人类指令")
		return
	}

	now := s.now().UTC()
	ownerID := strings.TrimSpace(actor.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	actorID := strings.TrimSpace(actor.ID)
	if actorID == "" {
		actorID = ownerID
	}
	senderName := resolveHumanSenderName(actor)
	mentions := dedupeStrings(append([]string{"coordinator"}, core.ExtractMentions(req.Text)...))
	refs := dedupeStrings(req.Refs)

	plan, err := core.PlanInlineOrSpill(req.Text, core.SpillOptions{})
	if err != nil {
		writeAPIError(w, err)
		return
	}

	msg := core.Message{
		SwarmID:    swarmID,
		SenderName: senderName,
		ActorID:    actorID,
		OwnerID:    ownerID,
		Mentions:   mentions,
		Text:       plan.InlineText,
		Refs:       refs,
		CreatedAt:  now,
	}
	if plan.Spilled {
		art, putErr := s.store.PutArtifact(ctx, core.Artifact{
			SHA256:      plan.SHA256,
			URI:         plan.URI,
			SwarmID:     swarmID,
			OwnerID:     ownerID,
			ContentType: "text/plain; charset=utf-8",
			Filename:    "human-chat-spill.txt",
			Size:        int64(len(req.Text)),
			Data:        []byte(req.Text),
			CreatedAt:   now,
		})
		if putErr != nil {
			writeAPIError(w, fmt.Errorf("写入聊天溢出对象失败: %w", putErr))
			return
		}
		msg.Summary = plan.Summary
		msg.SpilledURI = art.URI
		msg.Links = dedupeStrings(append([]string{art.URI}, refs...))
	} else if len(refs) > 0 {
		msg.Links = refs
	}

	saved, err := s.store.AppendMessage(ctx, msg)
	if err != nil {
		writeAPIError(w, fmt.Errorf("定序写入人类指令失败: %w", err))
		return
	}

	s.bus.Publish(core.NewMessageEvent(saved))

	writeJSON(w, http.StatusCreated, ChatResponse{
		Message: saved,
		Head:    saved.Seq,
	})
}

func (s *Server) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	shaHex, err := core.ParseArtifactURI(r.PathValue("sha256"))
	if err != nil {
		writeAPIError(w, err)
		return
	}

	metaOnly, err := parseBoolFlagQuery(r.URL.Query().Get("meta"), "meta")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	art, err := s.store.GetArtifact(ctx, shaHex)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	if metaOnly {
		writeJSON(w, http.StatusOK, art)
		return
	}

	contentType := strings.TrimSpace(art.ContentType)
	if contentType == "" {
		if len(art.Data) == 0 {
			contentType = "application/octet-stream"
		} else {
			contentType = http.DetectContentType(art.Data)
		}
	}
	artSHA := strings.TrimSpace(art.SHA256)
	if artSHA == "" {
		artSHA = shaHex
	}
	artURI := strings.TrimSpace(art.URI)
	if artURI == "" {
		artURI = core.ArtifactURI(artSHA)
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Nerv-Artifact-SHA256", artSHA)
	w.Header().Set("X-Nerv-Artifact-URI", artURI)
	w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
	w.Header().Set("Content-Length", strconv.Itoa(len(art.Data)))
	if name := strings.TrimSpace(art.Filename); name != "" {
		if disp := mime.FormatMediaType("inline", map[string]string{"filename": filepath.Base(name)}); disp != "" {
			w.Header().Set("Content-Disposition", disp)
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(art.Data)
}

func (s *Server) handleSearchMemory(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	q := r.URL.Query()
	projectID := strings.TrimSpace(q.Get("project_id"))
	if projectID == "" {
		projectID = s.defaultProjectID
	}
	if projectID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "project_id 不能为空")
		return
	}

	limit, err := parseNonNegIntQuery(q.Get("limit"), "limit")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	queryText := strings.TrimSpace(q.Get("q"))
	entries, err := s.store.SearchMemory(ctx, projectID, queryText, limit)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if entries == nil {
		entries = []core.MemoryEntry{}
	}

	writeJSON(w, http.StatusOK, MemorySearchResponse{
		ProjectID: projectID,
		Query:     queryText,
		Entries:   entries,
	})
}

func (s *Server) buildSwarmSummary(ctx context.Context, sw core.SwarmInfo) (SwarmSummary, error) {
	head, err := s.store.HeadSeq(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, fmt.Errorf("读取蜂群 %s 游标失败: %w", sw.ID, err)
	}
	agents, err := s.store.ListAgents(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, fmt.Errorf("读取蜂群 %s 成员失败: %w", sw.ID, err)
	}
	debates, err := s.store.ListDebates(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, fmt.Errorf("读取蜂群 %s 辩论列表失败: %w", sw.ID, err)
	}
	activeAgents := 0
	for _, a := range agents {
		if a.State == core.AgentStateWorking || a.State == core.AgentStateWaiting {
			activeAgents++
		}
	}
	return SwarmSummary{
		ID:           sw.ID,
		Title:        sw.Title,
		WorkDir:      sw.WorkDir,
		OwnerID:      sw.OwnerID,
		Status:       sw.Status,
		Head:         head,
		AgentCount:   len(agents),
		ActiveAgents: activeAgents,
		DebateCount:  len(debates),
		CreatedAt:    sw.CreatedAt,
		UpdatedAt:    sw.UpdatedAt,
	}, nil
}

var errBodyTooLarge = errors.New("请求体超过大小上限")

func (s *Server) decodeJSONBody(r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%w: 请求体不能为空", core.ErrInvalidArgument)
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, s.maxBodyBytes+1))
	if err != nil {
		return fmt.Errorf("%w: 读取请求体失败: %v", core.ErrInvalidArgument, err)
	}
	if int64(len(raw)) > s.maxBodyBytes {
		return errBodyTooLarge
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%w: 请求体不能为空", core.ErrInvalidArgument)
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: 非法 JSON 请求体: %v", core.ErrInvalidArgument, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("%w: JSON 请求体包含多余数据", core.ErrInvalidArgument)
	}
	return nil
}

func writeBodyDecodeError(w http.ResponseWriter, err error) {
	if errors.Is(err, errBodyTooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", err.Error())
		return
	}
	writeAPIError(w, err)
}

func parseNonNegInt64Query(raw, name string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: 参数 %s 必须为非负整数 (%q)", core.ErrInvalidArgument, name, raw)
	}
	return v, nil
}

func parseNonNegIntQuery(raw, name string) (int, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: 参数 %s 必须为非负整数 (%q)", core.ErrInvalidArgument, name, raw)
	}
	return v, nil
}

func parseBoolFlagQuery(raw, name string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "0", "false":
		return false, nil
	case "1", "true":
		return true, nil
	default:
		return false, fmt.Errorf("%w: 参数 %s 仅支持 0|1|true|false (%q)", core.ErrInvalidArgument, name, raw)
	}
}

func resolveHumanSenderName(actor core.Actor) string {
	if name := strings.TrimSpace(actor.Name); name != "" && !strings.EqualFold(name, "coordinator") {
		return name
	}
	if id := strings.TrimSpace(actor.ID); id != "" && !strings.EqualFold(id, "coordinator") {
		return id
	}
	return "human"
}

func dedupeStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, item := range in {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func newRandomID(prefix string) (string, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("生成随机标识失败: %w", err)
	}
	return prefix + "-" + hex.EncodeToString(buf[:]), nil
}
