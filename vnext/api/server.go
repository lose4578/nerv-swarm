package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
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
	Text                 string   `json:"text"`
	Refs                 []string `json:"refs,omitempty"`
	ResolveEscalationIDs []string `json:"resolve_escalation_ids,omitempty"`
}

// ResolveEscalationResponse 描述 POST /v1/swarms/{id}/escalations/{esc_id}/resolve 的逐条消解响应。
type ResolveEscalationResponse struct {
	SwarmID       string                 `json:"swarm_id"`
	EscalationID  string                 `json:"escalation_id"`
	ResolvedCount int                    `json:"resolved_count"`
	Escalation    core.ArbiterEscalation `json:"escalation"`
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

// WorktreePatchReader 按工作树目录导出只读 unified diff（core.WorktreeManager 天然满足此接口）。
type WorktreePatchReader interface {
	DiffPatch(ctx context.Context, worktreeDir, baseRef, file string, maxBytes int) (core.WorktreePatch, error)
}

// PoolReader 返回单机或跨机算力池节点快照。
type PoolReader interface {
	ListNodes(ctx context.Context) ([]core.PoolNode, error)
}

// TraceReader 定义按 (swarmID, agentName) 读取有界历史 Trace 与订阅实时 Trace 流的只读接口（*core.TraceHub 天然满足）。
type TraceReader interface {
	Tail(swarmID, agentName string, tail int, afterSeq uint64) []core.TraceEvent
	Subscribe(swarmID, agentName string) (<-chan core.TraceEvent, func())
}

// PoolReaderFunc 允许直接使用函数适配 PoolReader。
type PoolReaderFunc func(ctx context.Context) ([]core.PoolNode, error)

// ListNodes 调用底层节点读取函数。
func (f PoolReaderFunc) ListNodes(ctx context.Context) ([]core.PoolNode, error) {
	return f(ctx)
}

// ArbiterRecord 为 core.ArbiterRecord 的契约类型别名，与持久化存储及 TUI 严格对齐。
type ArbiterRecord = core.ArbiterRecord

// ArbiterEscalation 为 core.ArbiterEscalation 的契约类型别名。
type ArbiterEscalation = core.ArbiterEscalation

// ArbiterReader 返回指定蜂群持久化的 Fresh Arbiter 裁决记录列表。
type ArbiterReader interface {
	ListArbiterRecords(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error)
}

// ArbiterReaderFunc 允许直接使用函数适配 ArbiterReader。
type ArbiterReaderFunc func(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error)

// ListArbiterRecords 调用底层裁决记录读取函数。
func (f ArbiterReaderFunc) ListArbiterRecords(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error) {
	return f(ctx, swarmID)
}

// EscalationReader 返回指定蜂群的 Fresh Arbiter 升级事项列表。
type EscalationReader interface {
	ListEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error)
}

// EscalationReaderFunc 允许直接使用函数适配 EscalationReader。
type EscalationReaderFunc func(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error)

// ListEscalations 调用底层升级事项读取函数。
func (f EscalationReaderFunc) ListEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	return f(ctx, swarmID, includeResolved)
}

// EscalationResolver 批量消解指定蜂群在给定时间之前的未解决升级事项。
type EscalationResolver interface {
	ResolveEscalationsBefore(ctx context.Context, swarmID string, before time.Time) (int, error)
}

// EscalationResolverFunc 允许直接使用函数适配 EscalationResolver。
type EscalationResolverFunc func(ctx context.Context, swarmID string, before time.Time) (int, error)

// ResolveEscalationsBefore 调用底层升级事项消解函数。
func (f EscalationResolverFunc) ResolveEscalationsBefore(ctx context.Context, swarmID string, before time.Time) (int, error) {
	return f(ctx, swarmID, before)
}

// EscalationByIDResolver 按指定 ID 列表逐条消解指定蜂群下尚未解决的升级事项。
type EscalationByIDResolver interface {
	ResolveEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error)
}

// Deps 聚合纯 Headless 玻璃观察窗与单对话控制 API 所需的极简可注入依赖。
type Deps struct {
	Store                   core.Store
	Bus                     core.EventBus
	TraceHub                TraceReader
	Auth                    core.Authenticator
	Authorizer              core.Authorizer
	SwarmController         SwarmController
	WorktreeDiff            WorktreeDiffReader
	WorktreePatch           WorktreePatchReader
	Pool                    PoolReader
	Arbiter                 ArbiterReader
	Escalations             EscalationReader
	ResolveEscalations      EscalationResolver
	ResolveEscalationsByIDs func(ctx context.Context, swarmID string, ids []string) (int, error)
	StartBlindRoom          func(ctx context.Context, req StartBlindRoomRequest) (core.Room, error)
	NotifyMentions          func(ctx context.Context, notice MentionNotice) error

	// 可选运行时展示与传输参数（零值均走安全默认值）。
	Version          string
	NodeID           string
	DefaultWorkDir   string
	DefaultProjectID string
	CORSAllowOrigin  string
	SSEHeartbeat     time.Duration
	MaxBodyBytes     int64
	SpillThreshold   int
	Now              func() time.Time
}

// SwarmSummary 描述单条蜂群的轻量观测摘要。
type SwarmSummary struct {
	ID                 string           `json:"id"`
	Title              string           `json:"title,omitempty"`
	WorkDir            string           `json:"work_dir"`
	ProjectID          string           `json:"project_id"`
	OwnerID            string           `json:"owner_id"`
	Status             core.SwarmStatus `json:"status"`
	Head               int64            `json:"head"`
	AgentCount         int              `json:"agent_count"`
	ActiveAgents       int              `json:"active_agents"`
	WorkingAgents      int              `json:"working_agents"`
	WaitingAgents      int              `json:"waiting_agents"`
	PendingEscalations int                `json:"pending_escalations"`
	DebateCount        int                `json:"debate_count"`
	Usage              *core.UsageSummary `json:"usage,omitempty"`
	CreatedAt          time.Time          `json:"created_at"`
	UpdatedAt          time.Time          `json:"updated_at"`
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

// ListSwarmsResponse 描述 GET /v1/swarms 响应体（传 include=agents 时附加轻量全量成员）。
type ListSwarmsResponse struct {
	Swarms []SwarmSummary   `json:"swarms"`
	Agents []core.AgentInfo `json:"agents,omitempty"`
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

// AgentDiffResponse 描述 GET /v1/swarms/{id}/agents/{name}/diff 的只读 unified diff 响应。
type AgentDiffResponse struct {
	BaseCommit string `json:"base_commit"`
	File       string `json:"file"`
	Patch      string `json:"patch"`
	Truncated  bool   `json:"truncated"`
	Dirty      bool   `json:"dirty"`
}

// SwarmDetailResponse 描述 GET /v1/swarms/{id} 的完整观察窗快照。
type SwarmDetailResponse struct {
	Swarm          core.SwarmInfo           `json:"swarm"`
	Agents         []AgentView              `json:"agents"`
	Debates        []core.Debate            `json:"debates"`
	Rooms          []core.Room              `json:"rooms"`
	ArbiterRecords []core.ArbiterRecord     `json:"arbiter_records"`
	Escalations    []core.ArbiterEscalation `json:"escalations"`
	Usage          *core.UsageSummary       `json:"usage,omitempty"`
	Head           int64                    `json:"head"`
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
	store              core.Store
	bus                core.EventBus
	traceHub           TraceReader
	authMW             *AuthMiddleware
	controller         SwarmController
	worktreeDiff       WorktreeDiffReader
	worktreePatch      WorktreePatchReader
	pool               PoolReader
	arbiter                 ArbiterReader
	escalations             EscalationReader
	resolveEscalations      EscalationResolver
	resolveEscalationsByIDs func(ctx context.Context, swarmID string, ids []string) (int, error)
	startBlindRoom          func(ctx context.Context, req StartBlindRoomRequest) (core.Room, error)
	notifyMentions     func(ctx context.Context, notice MentionNotice) error
	version            string
	nodeID             string
	defaultWorkDir     string
	defaultProjectID   string
	corsAllowOrigin    string
	sseHeartbeat       time.Duration
	maxBodyBytes       int64
	spillThreshold     int
	now                func() time.Time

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
	if deps.SpillThreshold < 0 {
		return nil, fmt.Errorf("%w: Deps.SpillThreshold 不能为负数 (%d)", core.ErrInvalidArgument, deps.SpillThreshold)
	}

	bus := deps.Bus
	if bus == nil {
		var err error
		bus, err = core.NewMemoryBus(0)
		if err != nil {
			return nil, fmt.Errorf("初始化默认事件总线失败: %w", err)
		}
	}
	traceHub := deps.TraceHub
	if traceHub == nil {
		traceHub = core.NewTraceHub(0)
	}

	heartbeat := deps.SSEHeartbeat
	if heartbeat == 0 {
		heartbeat = DefaultSSEHeartbeat
	}
	maxBody := deps.MaxBodyBytes
	if maxBody == 0 {
		maxBody = DefaultMaxBodyBytes
	}
	spillThreshold := deps.SpillThreshold
	if spillThreshold == 0 {
		spillThreshold = core.DefaultSpillThresholdBytes
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	worktreePatch := deps.WorktreePatch
	if worktreePatch == nil && deps.WorktreeDiff != nil {
		if pr, ok := deps.WorktreeDiff.(WorktreePatchReader); ok {
			worktreePatch = pr
		}
	}

	s := &Server{
		store:              deps.Store,
		bus:                bus,
		traceHub:           traceHub,
		authMW:             NewAuthMiddleware(deps.Auth, deps.Authorizer),
		controller:         deps.SwarmController,
		worktreeDiff:       deps.WorktreeDiff,
		worktreePatch:      worktreePatch,
		pool:               deps.Pool,
		arbiter:                 deps.Arbiter,
		escalations:             deps.Escalations,
		resolveEscalations:      deps.ResolveEscalations,
		resolveEscalationsByIDs: deps.ResolveEscalationsByIDs,
		startBlindRoom:          deps.StartBlindRoom,
		notifyMentions:     deps.NotifyMentions,
		version:            strings.TrimSpace(deps.Version),
		nodeID:             strings.TrimSpace(deps.NodeID),
		defaultWorkDir:     strings.TrimSpace(deps.DefaultWorkDir),
		defaultProjectID:   strings.TrimSpace(deps.DefaultProjectID),
		corsAllowOrigin:    strings.TrimSpace(deps.CORSAllowOrigin),
		sseHeartbeat:       heartbeat,
		maxBodyBytes:       maxBody,
		spillThreshold:     spillThreshold,
		now:                nowFn,
		closeCh:            make(chan struct{}),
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
	agentDiffResource := func(r *http.Request) string {
		return "swarm:" + strings.TrimSpace(r.PathValue("id")) + ":agent:" + strings.TrimSpace(r.PathValue("name")) + ":diff"
	}
	agentTraceResource := func(r *http.Request) string {
		return "swarm:" + strings.TrimSpace(r.PathValue("id")) + ":agent:" + strings.TrimSpace(r.PathValue("name")) + ":trace"
	}
	escalationResource := func(r *http.Request) string {
		return "swarm:" + strings.TrimSpace(r.PathValue("id")) + ":escalation:" + strings.TrimSpace(r.PathValue("esc_id"))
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

	mux.Handle("GET /v1/events",
		s.authMW.WrapFunc(ActionEventsSubscribe, constResource("events"), nil, s.handleGlobalEvents))

	mux.Handle("GET /v1/swarms/{id}",
		s.authMW.WrapFunc(ActionSwarmsRead, swarmResource, swarmIDFromPath, s.handleGetSwarm))
	mux.Handle("POST /v1/swarms/{id}/stop",
		s.authMW.WrapFunc(ActionSwarmsStop, swarmResource, swarmIDFromPath, s.handleStopSwarm))
	mux.Handle("GET /v1/swarms/{id}/messages",
		s.authMW.WrapFunc(ActionMessagesRead, swarmResource, swarmIDFromPath, s.handleGetMessages))
	mux.Handle("POST /v1/swarms/{id}/chat",
		s.authMW.WrapFunc(ActionChatSend, swarmResource, swarmIDFromPath, s.handlePostChat))
	mux.Handle("POST /v1/swarms/{id}/escalations/{esc_id}/resolve",
		s.authMW.WrapFunc(ActionEscalationsResolve, escalationResource, swarmIDFromPath, s.handleResolveEscalation))
	mux.Handle("GET /v1/swarms/{id}/agents/{name}/diff",
		s.authMW.WrapFunc(ActionAgentDiffRead, agentDiffResource, swarmIDFromPath, s.handleGetAgentDiff))
	mux.Handle("GET /v1/swarms/{id}/agents/{name}/trace",
		s.authMW.WrapFunc(ActionEventsSubscribe, agentTraceResource, swarmIDFromPath, s.handleAgentTrace))
	mux.Handle("GET /v1/swarms/{id}/events",
		s.authMW.WrapFunc(ActionEventsSubscribe, swarmResource, swarmIDFromPath, s.handleSwarmEvents))

	mux.Handle("GET /v1/artifacts/{sha256}",
		s.authMW.WrapFunc(ActionArtifactsRead, artifactResource, nil, s.handleGetArtifact))
	mux.Handle("GET /v1/memory",
		s.authMW.WrapFunc(ActionMemoryRead, memoryResource, nil, s.handleSearchMemory))

	s.registerCollabRoutes(mux)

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
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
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
		summary, _, err := s.buildSwarmSummary(ctx, sw)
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
	includeAgents, err := parseIncludeAgentsQuery(r.URL.Query().Get("include"))
	if err != nil {
		writeAPIError(w, err)
		return
	}

	swarms, err := s.store.ListSwarms(ctx)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群列表失败: %w", err))
		return
	}

	summaries := make([]SwarmSummary, 0, len(swarms))
	var allAgents []core.AgentInfo
	if includeAgents {
		allAgents = []core.AgentInfo{}
	}
	for _, sw := range swarms {
		if rawStatus != "" && string(sw.Status) != rawStatus {
			continue
		}
		summary, agents, err := s.buildSwarmSummary(ctx, sw)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		summaries = append(summaries, summary)
		if includeAgents && len(agents) > 0 {
			allAgents = append(allAgents, agents...)
		}
	}

	if includeAgents {
		// 显式请求 include=agents 时即使当前无成员也稳定返回 `"agents": []`。
		writeJSON(w, http.StatusOK, struct {
			Swarms []SwarmSummary   `json:"swarms"`
			Agents []core.AgentInfo `json:"agents"`
		}{
			Swarms: summaries,
			Agents: allAgents,
		})
		return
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

	swCopy := sw
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     sw.ID,
		Swarm:       &swCopy,
		PublishedAt: now,
	})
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
	swCopy := sw
	s.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     sw.ID,
		Swarm:       &swCopy,
		PublishedAt: sw.UpdatedAt,
	})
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
	rooms, err := s.store.ListRooms(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群会议室列表失败: %w", err))
		return
	}
	head, err := s.store.HeadSeq(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群消息游标失败: %w", err))
		return
	}

	includeResolved := true
	if rawIncRes := strings.TrimSpace(r.URL.Query().Get("include_resolved")); rawIncRes != "" {
		v, pErr := parseBoolFlagQuery(rawIncRes, "include_resolved")
		if pErr != nil {
			writeAPIError(w, pErr)
			return
		}
		includeResolved = v
	}

	arbiterRecords, err := s.listArbiterRecords(ctx, swarmID)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取 Arbiter 裁决记录失败: %w", err))
		return
	}
	escalations, err := s.listEscalations(ctx, swarmID, includeResolved)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取 Arbiter 升级事项失败: %w", err))
		return
	}

	swarmUsage, usageByAgent := s.resolveSwarmUsage(ctx, swarmID, agents)

	agentViews := make([]AgentView, 0, len(agents))
	for _, a := range agents {
		agentViews = append(agentViews, s.buildAgentView(ctx, a, usageByAgent))
	}

	if debates == nil {
		debates = []core.Debate{}
	}
	if rooms == nil {
		rooms = []core.Room{}
	}

	writeJSON(w, http.StatusOK, SwarmDetailResponse{
		Swarm:          sw,
		Agents:         agentViews,
		Debates:        debates,
		Rooms:          rooms,
		ArbiterRecords: arbiterRecords,
		Escalations:    escalations,
		Usage:          &swarmUsage,
		Head:           head,
	})
}

func (s *Server) handleGetAgentDiff(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	agentName := strings.TrimSpace(r.PathValue("name"))
	if swarmID == "" || agentName == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 与 agent name 不能为空")
		return
	}

	cleanFile, err := validatePatchFileQuery(r.URL.Query().Get("file"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	maxBytes, err := parseNonNegIntQuery(r.URL.Query().Get("max_bytes"), "max_bytes")
	if err != nil {
		writeAPIError(w, err)
		return
	}

	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}
	agent, err := s.store.GetAgent(ctx, swarmID, agentName)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if strings.TrimSpace(agent.WorkDir) == "" {
		writeError(w, http.StatusNotFound, "not_found", fmt.Sprintf("成员 %s 未绑定有效工作树目录", agent.Name))
		return
	}
	if s.worktreePatch == nil {
		writeError(w, http.StatusNotFound, "not_found", "当前服务端未启用只读工作树 diff 导出能力")
		return
	}

	patch, err := s.worktreePatch.DiffPatch(ctx, agent.WorkDir, "", cleanFile, maxBytes)
	if err != nil {
		switch {
		case errors.Is(err, core.ErrInvalidArgument):
			writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
		case errors.Is(err, core.ErrNotFound), errors.Is(err, core.ErrNotGitRepo), errors.Is(err, os.ErrNotExist):
			writeError(w, http.StatusNotFound, "not_found", err.Error())
		default:
			writeAPIError(w, fmt.Errorf("导出成员 %s 工作树 diff 失败: %w", agent.Name, err))
		}
		return
	}

	writeJSON(w, http.StatusOK, AgentDiffResponse{
		BaseCommit: patch.BaseCommit,
		File:       patch.File,
		Patch:      patch.Patch,
		Truncated:  patch.Truncated,
		Dirty:      patch.Dirty,
	})
}

func (s *Server) buildAgentView(ctx context.Context, a core.AgentInfo, usageByAgent map[string]core.UsageSummary) AgentView {
	if u, ok := usageByAgent[a.Name]; ok && u.Turns > 0 {
		uCopy := u
		a.Usage = &uCopy
	}
	view := AgentView{AgentInfo: a}
	if s.shouldReadWorktreeDiff(a) {
		diff, diffErr := s.worktreeDiff.DiffStat(ctx, a.WorkDir)
		if diffErr == nil {
			view.WorktreeDiff = &diff
		} else if !errors.Is(diffErr, core.ErrNotFound) && !errors.Is(diffErr, core.ErrNotGitRepo) && !errors.Is(diffErr, os.ErrNotExist) {
			view.WorktreeDiffError = diffErr.Error()
		}
	}
	return view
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

	if ids := dedupeStrings(req.ResolveEscalationIDs); len(ids) > 0 {
		if _, err := s.resolveSwarmEscalationsByIDs(ctx, swarmID, ids); err != nil {
			writeAPIError(w, fmt.Errorf("按指定 ID 消解升级事项失败: %w", err))
			return
		}
	}
	s.bus.Publish(core.NewMessageEvent(saved))

	writeJSON(w, http.StatusCreated, ChatResponse{
		Message: saved,
		Head:    saved.Seq,
	})
}

func (s *Server) handleResolveEscalation(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	escID := strings.TrimSpace(r.PathValue("esc_id"))
	if swarmID == "" || escID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 与 esc_id 不能为空")
		return
	}
	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}

	allEscs, err := s.listEscalations(ctx, swarmID, true)
	if err != nil {
		writeAPIError(w, fmt.Errorf("读取蜂群升级事项失败: %w", err))
		return
	}
	var target *core.ArbiterEscalation
	for i := range allEscs {
		if allEscs[i].ID == escID {
			cp := allEscs[i]
			target = &cp
			break
		}
	}
	if target == nil {
		writeAPIError(w, fmt.Errorf("%w: 升级事项 %s 不存在", core.ErrNotFound, escID))
		return
	}

	resolvedCount, err := s.resolveSwarmEscalationsByIDs(ctx, swarmID, []string{escID})
	if err != nil {
		writeAPIError(w, fmt.Errorf("消解升级事项 %s 失败: %w", escID, err))
		return
	}

	// 回读最新状态以便返回准确 resolved_at。
	updated := *target
	if afterEscs, rErr := s.listEscalations(ctx, swarmID, true); rErr == nil {
		for i := range afterEscs {
			if afterEscs[i].ID == escID {
				updated = afterEscs[i]
				break
			}
		}
	}

	writeJSON(w, http.StatusOK, ResolveEscalationResponse{
		SwarmID:       swarmID,
		EscalationID:  escID,
		ResolvedCount: resolvedCount,
		Escalation:    updated,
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

func (s *Server) listArbiterRecords(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error) {
	var (
		recs []core.ArbiterRecord
		err  error
	)
	if s.arbiter != nil {
		recs, err = s.arbiter.ListArbiterRecords(ctx, swarmID)
	} else {
		recs, err = s.store.ListArbiterRecords(ctx, swarmID)
	}
	if err != nil {
		return nil, err
	}
	if recs == nil {
		return []core.ArbiterRecord{}, nil
	}
	return recs, nil
}

func (s *Server) listEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	var (
		escs []core.ArbiterEscalation
		err  error
	)
	if s.escalations != nil {
		escs, err = s.escalations.ListEscalations(ctx, swarmID, includeResolved)
	} else {
		escs, err = s.store.ListEscalations(ctx, swarmID, includeResolved)
	}
	if err != nil {
		return nil, err
	}
	if escs == nil {
		return []core.ArbiterEscalation{}, nil
	}
	return escs, nil
}

func (s *Server) resolveSwarmEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error) {
	cleanIDs := dedupeStrings(ids)
	if len(cleanIDs) == 0 {
		return 0, nil
	}
	if s.resolveEscalationsByIDs != nil {
		return s.resolveEscalationsByIDs(ctx, swarmID, cleanIDs)
	}
	if r, ok := s.store.(EscalationByIDResolver); ok {
		return r.ResolveEscalationsByIDs(ctx, swarmID, cleanIDs)
	}
	// 兼容仅实现基础 core.Store 的极简测试存储：基于 ListEscalations + SaveEscalation 精确逐条消解。
	pending, err := s.store.ListEscalations(ctx, swarmID, false)
	if err != nil {
		return 0, err
	}
	want := make(map[string]struct{}, len(cleanIDs))
	for _, id := range cleanIDs {
		want[id] = struct{}{}
	}
	now := s.now().UTC()
	resolved := 0
	for _, esc := range pending {
		if _, ok := want[esc.ID]; !ok {
			continue
		}
		esc.Resolved = true
		rt := now
		esc.ResolvedAt = &rt
		if err := s.store.SaveEscalation(ctx, esc); err != nil {
			return resolved, err
		}
		resolved++
	}
	return resolved, nil
}

func (s *Server) resolveSwarmUsage(ctx context.Context, swarmID string, agents []core.AgentInfo) (core.UsageSummary, map[string]core.UsageSummary) {
	if us, ok := s.store.(core.UsageStore); ok {
		if sum, byAgent, err := us.GetSwarmUsage(ctx, swarmID); err == nil && sum.Turns > 0 {
			return sum, byAgent
		}
	}
	byAgent := make(map[string]core.UsageSummary)
	var total core.UsageSummary
	for _, a := range agents {
		if a.Usage == nil || a.Usage.Turns <= 0 {
			continue
		}
		u := *a.Usage
		if !u.UsageCoverage.Valid() {
			u.UsageCoverage = core.ComputeUsageCoverage(u.Turns, u.UsageReportedTurns)
		}
		if u.AvgDurationMs == 0 && u.TotalDurationMs > 0 {
			u.AvgDurationMs = u.TotalDurationMs / int64(u.Turns)
		}
		byAgent[a.Name] = u

		total.Turns += u.Turns
		total.UsageReportedTurns += u.UsageReportedTurns
		total.BillableInputTokens += u.BillableInputTokens
		total.BillableOutputTokens += u.BillableOutputTokens
		total.CacheReadTokens += u.CacheReadTokens
		total.CacheWriteTokens += u.CacheWriteTokens
		total.KnownCostUSD += u.KnownCostUSD
		total.CostKnownTurns += u.CostKnownTurns
		total.CostUnknownTurns += u.CostUnknownTurns
		total.TotalDurationMs += u.TotalDurationMs
	}
	if total.Turns > 0 {
		total.AvgDurationMs = total.TotalDurationMs / int64(total.Turns)
	}
	total.UsageCoverage = core.ComputeUsageCoverage(total.Turns, total.UsageReportedTurns)
	return total, byAgent
}

func (s *Server) buildSwarmSummary(ctx context.Context, sw core.SwarmInfo) (SwarmSummary, []core.AgentInfo, error) {
	head, err := s.store.HeadSeq(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, nil, fmt.Errorf("读取蜂群 %s 游标失败: %w", sw.ID, err)
	}
	agents, err := s.store.ListAgents(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, nil, fmt.Errorf("读取蜂群 %s 成员失败: %w", sw.ID, err)
	}
	debates, err := s.store.ListDebates(ctx, sw.ID)
	if err != nil {
		return SwarmSummary{}, nil, fmt.Errorf("读取蜂群 %s 辩论列表失败: %w", sw.ID, err)
	}
	pendingEscs, err := s.listEscalations(ctx, sw.ID, false)
	if err != nil {
		return SwarmSummary{}, nil, fmt.Errorf("读取蜂群 %s 待处理升级项失败: %w", sw.ID, err)
	}
	workingAgents := 0
	waitingAgents := 0
	for _, a := range agents {
		switch a.State {
		case core.AgentStateWorking:
			workingAgents++
		case core.AgentStateWaiting:
			waitingAgents++
		}
	}
	swarmUsage, usageByAgent := s.resolveSwarmUsage(ctx, sw.ID, agents)
	for i := range agents {
		if u, ok := usageByAgent[agents[i].Name]; ok && u.Turns > 0 {
			uCopy := u
			agents[i].Usage = &uCopy
		}
	}
	return SwarmSummary{
		ID:                 sw.ID,
		Title:              sw.Title,
		WorkDir:            sw.WorkDir,
		ProjectID:          projectIDForWorkDir(sw.WorkDir),
		OwnerID:            sw.OwnerID,
		Status:             sw.Status,
		Head:               head,
		AgentCount:         len(agents),
		ActiveAgents:       workingAgents + waitingAgents,
		WorkingAgents:      workingAgents,
		WaitingAgents:      waitingAgents,
		PendingEscalations: len(pendingEscs),
		DebateCount:        len(debates),
		Usage:              &swarmUsage,
		CreatedAt:          sw.CreatedAt,
		UpdatedAt:          sw.UpdatedAt,
	}, agents, nil
}

// projectIDForWorkDir 与 mcp.ProjectIDForWorkDir 保持字节级一致的确定性项目隔离 ID 算法。
func projectIDForWorkDir(workDir string) string {
	cleaned := filepath.Clean(strings.TrimSpace(workDir))
	if cleaned == "" || cleaned == "." {
		return "project.default"
	}
	sum := sha256.Sum256([]byte(cleaned))
	return "project." + hex.EncodeToString(sum[:8])
}

func parseIncludeAgentsQuery(raw string) (bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false, nil
	}
	includeAgents := false
	for _, part := range strings.Split(trimmed, ",") {
		tok := strings.ToLower(strings.TrimSpace(part))
		if tok == "" {
			continue
		}
		if tok == "agents" {
			includeAgents = true
			continue
		}
		return false, fmt.Errorf("%w: 不支持的 include 参数值 %q（仅支持 agents）", core.ErrInvalidArgument, part)
	}
	return includeAgents, nil
}

func validatePatchFileQuery(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", fmt.Errorf("%w: file 参数包含非法 NUL 字节", core.ErrInvalidArgument)
	}
	if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "\\") {
		return "", fmt.Errorf("%w: file 参数必须为相对路径，拒绝绝对路径 %q", core.ErrInvalidArgument, raw)
	}
	if len(trimmed) >= 2 && trimmed[1] == ':' && ((trimmed[0] >= 'a' && trimmed[0] <= 'z') || (trimmed[0] >= 'A' && trimmed[0] <= 'Z')) {
		return "", fmt.Errorf("%w: file 参数包含非法盘符前缀 %q", core.ErrInvalidArgument, raw)
	}
	normalized := strings.ReplaceAll(trimmed, "\\", "/")
	cleaned := path.Clean(normalized)
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("%w: file 参数存在非法目录穿越 %q", core.ErrInvalidArgument, raw)
	}
	if cleaned == ".git" || strings.HasPrefix(cleaned, ".git/") {
		return "", fmt.Errorf("%w: 拒绝读取 .git 内部元数据路径 %q", core.ErrInvalidArgument, raw)
	}
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == ".git" {
			return "", fmt.Errorf("%w: 拒绝读取 .git 内部元数据路径 %q", core.ErrInvalidArgument, raw)
		}
	}
	return cleaned, nil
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
