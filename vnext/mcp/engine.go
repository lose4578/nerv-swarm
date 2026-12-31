package mcp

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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

const (
	// ProtocolVersion 为 MCP JSON-RPC 2.0 握手协议版本。
	ProtocolVersion = "2025-03-26"
	// DefaultWaitTimeout 为 wait 默认休眠心跳超时（5 分钟，搭配 MCP notifications/progress 协议保活）。
	DefaultWaitTimeout = 300 * time.Second
	// AntigravityDefaultWaitTimeout 与 AntigravityMaxWaitTimeoutSec 为 Antigravity 宿主安全休眠上限（稳妥低于其不可续期的 180s MCP 硬超时）。
	AntigravityDefaultWaitTimeout = 120 * time.Second
	AntigravityMaxWaitTimeoutSec  = 150
	// MinWaitTimeoutSec 与 MaxWaitTimeoutSec 为 wait.timeout_sec 的合法秒数范围（1 秒至 30 分钟）。
	MinWaitTimeoutSec = 1
	MaxWaitTimeoutSec = 1800
	// DefaultDebateRoundTimeout 为异步盲评单轮硬超时。
	DefaultDebateRoundTimeout = 120 * time.Second
	// MaxAgentDepth 为 Worker 派生 Helper 的最大递归深度（Coordinator=0, Worker=1, Helper=2）。
	MaxAgentDepth = 2
	// DefaultMaxAttachFileBytes 为 attach_paths 单文件默认最大字节上限（16 MiB，防大文件读取 OOM）。
	DefaultMaxAttachFileBytes int64 = 16 * 1024 * 1024
)

// DebateParticipantRequest 描述异步盲评/辩论中下发给单名只读参评者的输入。
type DebateParticipantRequest struct {
	DebateID        string
	SwarmID         string
	Topic           string
	Round           int
	Blind           bool
	Participant     core.DebateParticipant
	ContextRefs     []string
	PreviousSummary string // 第 2 轮或非盲评可见的前序齐揭立场
}

// DebateParticipantResult 描述单名参评者产出的本轮立场。
type DebateParticipantResult struct {
	Position string
	Harness  string
	Model    string
}

// DebateRunner 执行单个只读参评者的一轮立场产出（可注入单测桩或真实 Runner 回调）。
type DebateRunner func(ctx context.Context, req DebateParticipantRequest) (DebateParticipantResult, error)

// VerdictHandler 在 Fresh Arbiter 提交合法裁决后触发（供上层 Arbiter 控制器接管）。
type VerdictHandler func(ctx context.Context, call CallContext, verdict core.ArbiterVerdict) error

// PoolProvider 返回全集群节点与异构驱动能力快照；未注入时自动由本地 Runner 构造。
type PoolProvider func(ctx context.Context) ([]core.PoolNode, error)

// Config 配置单一 MCP 执行内核 Engine。
type Config struct {
	Store              core.Store
	Runner             core.Runner
	Bus                core.EventBus
	Worktree           core.WorktreeManager
	Authenticator      core.Authenticator
	Authorizer         core.Authorizer
	DebateRunner          DebateRunner
	VerdictHandler        VerdictHandler
	PoolProvider          PoolProvider
	OnMemberCursorAdvance func(swarmID, agentName string, seq int64)
	OnMemberSeqsSeen      func(swarmID, agentName string, seqs []int64)
	OnAgentDone           func(swarmID, agentName string)
	MCPBaseURL            string
	LocalNodeID        string
	DefaultHarness     string
	DefaultModel       string
	DefaultEffort      string
	DefaultWorkDir     string
	TempDir            string // 可选覆盖受限 attach_paths 临时目录（空则用 os.TempDir()）
	SpillThreshold     int
	MaxAttachBytes     int64 // 可选单附件字节上限（0 使用 DefaultMaxAttachFileBytes）
	WaitTimeout        time.Duration
	DebateRoundTimeout time.Duration
	Now                func() time.Time
}

// SessionBinding 描述受管静态 HTTP MCP 归因令牌绑定的会话身份。
type SessionBinding struct {
	SwarmID   string
	AgentName string
	Role      core.AgentRole
	OwnerID   string
}

// CallContext 承载单次工具调用的归因身份与作用域上下文。
type CallContext struct {
	SwarmID       string
	AgentName     string
	Role          EndpointRole
	AgentRole     core.AgentRole
	Actor         core.Actor
	WorkDir       string
	ClientHarness string
}

// Engine 是受管静态 HTTP 端点池与外部宿主 Stdio 共用的唯一 MCP 执行内核。
type Engine struct {
	store              core.Store
	runner             core.Runner
	bus                core.EventBus
	worktree           core.WorktreeManager
	auth               core.Authenticator
	authz              core.Authorizer
	debateRunner          DebateRunner
	verdictHandler        VerdictHandler
	poolProvider          PoolProvider
	onMemberCursorAdvance func(swarmID, agentName string, seq int64)
	onMemberSeqsSeen      func(swarmID, agentName string, seqs []int64)
	onAgentDone           func(swarmID, agentName string)
	mcpBaseURL            string
	localNodeID        string
	defaultHarness     string
	defaultModel       string
	defaultEffort      string
	defaultWorkDir     string
	tempDir            string
	spillThreshold     int
	maxAttachBytes     int64
	waitTimeout        time.Duration
	debateRoundTimeout time.Duration
	now                func() time.Time

	mu                  sync.RWMutex
	sessions            map[string]core.SessionHandle
	sessionTokens       map[string]SessionBinding
	worktreeBaseCommits map[string]string
	memberSeenSeq       map[string]int64

	waitMu     sync.RWMutex
	waitCounts map[string]int

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

// NewEngine 创建单一 MCP 执行内核；Store 不能为空，Bus/Authenticator/Authorizer 为空时使用默认实现。
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: Engine 必须提供非空 core.Store", core.ErrInvalidArgument)
	}
	bus := cfg.Bus
	if bus == nil {
		var err error
		bus, err = core.NewMemoryBus(0)
		if err != nil {
			return nil, err
		}
	}
	auth := cfg.Authenticator
	if auth == nil {
		auth = core.NoopAuth{}
	}
	authz := cfg.Authorizer
	if authz == nil {
		authz = core.NoopAuth{}
	}
	localNode := strings.TrimSpace(cfg.LocalNodeID)
	if localNode == "" {
		localNode = "local"
	}
	spillThreshold := cfg.SpillThreshold
	if spillThreshold < 0 {
		return nil, fmt.Errorf("%w: SpillThreshold 不能为负数 (%d)", core.ErrInvalidArgument, spillThreshold)
	}
	if spillThreshold == 0 {
		spillThreshold = core.DefaultSpillThresholdBytes
	}
	maxAttachBytes := cfg.MaxAttachBytes
	if maxAttachBytes < 0 {
		return nil, fmt.Errorf("%w: MaxAttachBytes 不能为负数 (%d)", core.ErrInvalidArgument, maxAttachBytes)
	}
	if maxAttachBytes == 0 {
		maxAttachBytes = DefaultMaxAttachFileBytes
	}
	waitTimeout := cfg.WaitTimeout
	if waitTimeout < 0 {
		return nil, fmt.Errorf("%w: WaitTimeout 不能为负数", core.ErrInvalidArgument)
	}
	if waitTimeout == 0 {
		waitTimeout = DefaultWaitTimeout
	}
	debateTimeout := cfg.DebateRoundTimeout
	if debateTimeout < 0 {
		return nil, fmt.Errorf("%w: DebateRoundTimeout 不能为负数", core.ErrInvalidArgument)
	}
	if debateTimeout == 0 {
		debateTimeout = DefaultDebateRoundTimeout
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Engine{
		store:              cfg.Store,
		runner:             cfg.Runner,
		bus:                bus,
		worktree:           cfg.Worktree,
		auth:               auth,
		authz:              authz,
		debateRunner:          cfg.DebateRunner,
		verdictHandler:        cfg.VerdictHandler,
		poolProvider:          cfg.PoolProvider,
		onMemberCursorAdvance: cfg.OnMemberCursorAdvance,
		onMemberSeqsSeen:      cfg.OnMemberSeqsSeen,
		onAgentDone:           cfg.OnAgentDone,
		mcpBaseURL:            strings.TrimRight(strings.TrimSpace(cfg.MCPBaseURL), "/"),
		localNodeID:        localNode,
		defaultHarness:     strings.TrimSpace(cfg.DefaultHarness),
		defaultModel:       strings.TrimSpace(cfg.DefaultModel),
		defaultEffort:      strings.TrimSpace(cfg.DefaultEffort),
		defaultWorkDir:     strings.TrimSpace(cfg.DefaultWorkDir),
		tempDir:            strings.TrimSpace(cfg.TempDir),
		spillThreshold:     spillThreshold,
		maxAttachBytes:     maxAttachBytes,
		waitTimeout:        waitTimeout,
		debateRoundTimeout: debateTimeout,
		now:                nowFn,
		sessions:            make(map[string]core.SessionHandle),
		sessionTokens:       make(map[string]SessionBinding),
		worktreeBaseCommits: make(map[string]string),
		memberSeenSeq:       make(map[string]int64),
		waitCounts:          make(map[string]int),
		bgCtx:              bgCtx,
		bgCancel:           bgCancel,
	}, nil
}

// Close 取消并等待全部后台异步辩论协程退出。
func (e *Engine) Close() error {
	e.bgCancel()
	e.bgWG.Wait()
	return nil
}

// Store 返回引擎绑定的底层存储接口。
func (e *Engine) Store() core.Store { return e.store }

// Bus 返回引擎绑定的零轮询事件总线。
func (e *Engine) Bus() core.EventBus { return e.bus }

// Authenticator 返回引擎绑定的可插拔认证器。
func (e *Engine) Authenticator() core.Authenticator { return e.auth }

// Authorizer 返回引擎绑定的可插拔授权器。
func (e *Engine) Authorizer() core.Authorizer { return e.authz }

// RegisterSessionToken 为受管会话登记随机短十六进制归因令牌（并发安全，零密码学开销）。
func (e *Engine) RegisterSessionToken(binding SessionBinding) string {
	b := SessionBinding{
		SwarmID:   strings.TrimSpace(binding.SwarmID),
		AgentName: strings.TrimSpace(binding.AgentName),
		Role:      binding.Role,
		OwnerID:   strings.TrimSpace(binding.OwnerID),
	}
	if b.OwnerID == "" {
		b.OwnerID = core.DefaultOwnerID
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for {
		var buf [12]byte
		_, _ = rand.Read(buf[:])
		tok := hex.EncodeToString(buf[:])
		if _, dup := e.sessionTokens[tok]; !dup {
			e.sessionTokens[tok] = b
			return tok
		}
	}
}

// RevokeSessionToken 吊销指定归因令牌（幂等）。
func (e *Engine) RevokeSessionToken(token string) {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return
	}
	e.mu.Lock()
	delete(e.sessionTokens, tok)
	e.mu.Unlock()
}

func (e *Engine) lookupSessionToken(token string) (SessionBinding, bool) {
	tok := strings.TrimSpace(token)
	if tok == "" {
		return SessionBinding{}, false
	}
	e.mu.RLock()
	b, ok := e.sessionTokens[tok]
	e.mu.RUnlock()
	return b, ok
}

// RevokeAgentTokens 吊销指定成员的全部非 Arbiter 会话归因令牌（复活重签令牌前调用）。
func (e *Engine) RevokeAgentTokens(swarmID, agentName string) {
	e.revokeAgentTokens(swarmID, agentName)
}

// RevokeAgentTokensExcept 吊销指定成员除 keepToken 外的全部旧非 Arbiter 归因令牌，
// 确保新进程启动成功后再原子吊销旧令牌，避免启动失败或 Reattach 存活进程时误伤。
func (e *Engine) RevokeAgentTokensExcept(swarmID, agentName, keepToken string) {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	keep := strings.TrimSpace(keepToken)
	if sid == "" || name == "" {
		return
	}
	e.mu.Lock()
	for tok, b := range e.sessionTokens {
		if tok == keep {
			continue
		}
		if b.SwarmID == sid && strings.EqualFold(b.AgentName, name) && b.Role != core.AgentRoleArbiter {
			delete(e.sessionTokens, tok)
		}
	}
	e.mu.Unlock()
}

func (e *Engine) revokeAgentTokens(swarmID, agentName string) {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return
	}
	e.mu.Lock()
	for tok, b := range e.sessionTokens {
		if b.SwarmID == sid && strings.EqualFold(b.AgentName, name) && b.Role != core.AgentRoleArbiter {
			delete(e.sessionTokens, tok)
		}
	}
	e.mu.Unlock()
}

// IsWaiting 报告指定成员当前是否正阻塞在 MCP wait 调用内，供上层投递调度器避免重复 SendTurn。
func (e *Engine) IsWaiting(swarmID, agentName string) bool {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return false
	}
	e.waitMu.RLock()
	n := e.waitCounts[sessionKey(sid, name)]
	e.waitMu.RUnlock()
	return n > 0
}

func (e *Engine) incWaitCount(swarmID, agentName string) {
	k := sessionKey(swarmID, agentName)
	e.waitMu.Lock()
	e.waitCounts[k]++
	e.waitMu.Unlock()
}

func (e *Engine) decWaitCount(swarmID, agentName string) {
	k := sessionKey(swarmID, agentName)
	e.waitMu.Lock()
	if n := e.waitCounts[k]; n <= 1 {
		delete(e.waitCounts, k)
	} else {
		e.waitCounts[k] = n - 1
	}
	e.waitMu.Unlock()
}

func (e *Engine) getMemberSeenSeq(ctx context.Context, swarmID, agentName string) int64 {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return 0
	}
	k := sessionKey(sid, name)
	e.mu.RLock()
	seen := e.memberSeenSeq[k]
	e.mu.RUnlock()
	if a, found, err := e.lookupCallerAgent(ctx, sid, name); err == nil && found && a.LastSeq > seen {
		seen = a.LastSeq
	}
	return seen
}

func (e *Engine) advanceMemberCursor(swarmID, agentName string, seq int64) {
	if seq <= 0 {
		return
	}
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return
	}
	k := sessionKey(sid, name)
	e.mu.Lock()
	if seq > e.memberSeenSeq[k] {
		e.memberSeenSeq[k] = seq
	}
	e.mu.Unlock()
	if e.onMemberCursorAdvance != nil {
		e.onMemberCursorAdvance(sid, name, seq)
	}
}

func (e *Engine) markMemberSeqsSeen(swarmID, agentName string, seqs []int64) {
	if len(seqs) == 0 || e.onMemberSeqsSeen == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return
	}
	e.onMemberSeqsSeen(sid, name, seqs)
}

// isToolCallPermitted 统一裁决端点角色是否允许调用指定工具（直接对齐角色静态工具集）。
func isToolCallPermitted(role EndpointRole, toolName string) bool {
	return IsToolAllowed(role, toolName)
}

// ProjectIDForWorkDir 基于规范化工作目录推导确定性项目隔离 ID，使同仓库多蜂群共享项目活记忆。
func ProjectIDForWorkDir(workDir string) string {
	cleaned := filepath.Clean(strings.TrimSpace(workDir))
	if cleaned == "" || cleaned == "." {
		return "project.default"
	}
	sum := sha256.Sum256([]byte(cleaned))
	return "project." + hex.EncodeToString(sum[:8])
}

// InvokeTool 统一校验端点权限与可插拔授权，并派发至对应工具实现（HTTP 与 Stdio 100% 共用）。
func (e *Engine) InvokeTool(ctx context.Context, call CallContext, toolName string, rawArgs json.RawMessage) (any, error) {
	if !call.Role.Valid() {
		return nil, fmt.Errorf("%w: 非法端点角色 %q", core.ErrInvalidArgument, call.Role)
	}
	// 允许 Coordinator 端点调用 nerv(start|attach|status|stop)，其余工具严格受角色静态工具集约束。
	if !isToolCallPermitted(call.Role, toolName) {
		return nil, fmt.Errorf("%w: 端点角色 %q 不允许调用工具 %q", core.ErrUnauthorized, call.Role, toolName)
	}

	call = e.normalizeCallContext(call)
	resource := call.SwarmID
	if resource == "" {
		resource = string(call.Role)
	}
	if err := e.authz.Authorize(ctx, call.Actor, "mcp.tool:"+toolName, resource); err != nil {
		return nil, err
	}

	switch toolName {
	case "nerv":
		return e.handleNerv(ctx, call, rawArgs)
	case "agent":
		return e.handleAgent(ctx, call, rawArgs)
	case "post":
		return e.handlePost(ctx, call, rawArgs)
	case "read":
		return e.handleRead(ctx, call, rawArgs)
	case "wait":
		return e.handleWait(ctx, call, rawArgs)
	case "recall":
		return e.handleRecall(ctx, call, rawArgs)
	case "room":
		return e.handleRoom(ctx, call, rawArgs)
	case "forum":
		return e.handleForum(ctx, call, rawArgs)
	case "debate":
		return e.handleDebate(ctx, call, rawArgs)
	case "verdict":
		return e.handleVerdict(ctx, call, rawArgs)
	default:
		return nil, fmt.Errorf("%w: 未知工具 %q", core.ErrInvalidArgument, toolName)
	}
}

func (e *Engine) normalizeCallContext(call CallContext) CallContext {
	call.ClientHarness = strings.ToLower(strings.TrimSpace(call.ClientHarness))
	if strings.TrimSpace(call.Actor.OwnerID) == "" {
		call.Actor.OwnerID = core.DefaultOwnerID
	}
	if strings.TrimSpace(call.AgentName) == "" {
		switch call.Role {
		case RoleCoordinator, RolePreSwarm:
			call.AgentName = "coordinator"
		case RoleArbiter:
			call.AgentName = "arbiter"
		default:
			if call.Actor.Name != "" {
				call.AgentName = call.Actor.Name
			} else {
				call.AgentName = "worker"
			}
		}
	}
	if strings.TrimSpace(call.Actor.ID) == "" {
		call.Actor.ID = call.AgentName
	}
	if strings.TrimSpace(call.Actor.Name) == "" {
		call.Actor.Name = call.AgentName
	}
	if !call.Actor.Kind.Valid() {
		switch call.Role {
		case RoleArbiter:
			call.Actor.Kind = core.ActorKindArbiter
		case RoleWorker:
			call.Actor.Kind = core.ActorKindAgent
		default:
			call.Actor.Kind = core.ActorKindHuman
		}
	}
	if !call.AgentRole.Valid() {
		switch call.Role {
		case RoleCoordinator, RolePreSwarm:
			call.AgentRole = core.AgentRoleCoordinator
		case RoleArbiter:
			call.AgentRole = core.AgentRoleArbiter
		default:
			call.AgentRole = core.AgentRoleWorker
		}
	}
	return call
}

type nervArgs struct {
	Action  string `json:"action"`
	Title   string `json:"title,omitempty"`
	WorkDir string `json:"work_dir,omitempty"`
	SwarmID string `json:"swarm_id,omitempty"`
}

func (e *Engine) handleNerv(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args nervArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(args.Action)) {
	case "start":
		return e.handleNervStart(ctx, call, args)
	case "attach":
		return e.handleNervAttach(ctx, call, args)
	case "status":
		return e.handleNervStatus(ctx, call, args)
	case "stop":
		return e.handleNervStop(ctx, call, args)
	default:
		return nil, fmt.Errorf("%w: nerv.action 仅支持 start|attach|status|stop，收到 %q", core.ErrInvalidArgument, args.Action)
	}
}

func (e *Engine) handleNervStart(ctx context.Context, call CallContext, args nervArgs) (any, error) {
	workDir, err := e.resolveStartWorkDir(args.WorkDir, call.WorkDir)
	if err != nil {
		return nil, err
	}
	now := e.now().UTC()
	swarm := core.SwarmInfo{
		ID:        newRandomID("swarm"),
		Title:     strings.TrimSpace(args.Title),
		WorkDir:   workDir,
		OwnerID:   call.Actor.OwnerID,
		Status:    core.SwarmStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := e.store.SaveSwarm(ctx, swarm); err != nil {
		return nil, fmt.Errorf("保存新建蜂群失败: %w", err)
	}

	coord := core.AgentInfo{
		ID:        newRandomID("agent"),
		SwarmID:   swarm.ID,
		Name:      "coordinator",
		Role:      core.AgentRoleCoordinator,
		State:     core.AgentStateWorking,
		Depth:     0,
		OwnerID:   call.Actor.OwnerID,
		NodeID:    e.localNodeID,
		Harness:   e.resolveCoordinatorHarness(ctx, call.ClientHarness),
		Model:     e.defaultModel,
		Effort:    e.defaultEffort,
		Workspace: core.WorkspaceModeInherit,
		WorkDir:   workDir,
		Footprint: &core.ContextFootprint{Badge: core.HealthBadgeFresh},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := e.store.SaveAgent(ctx, coord); err != nil {
		return nil, fmt.Errorf("注册主控成员失败: %w", err)
	}
	swCopy := swarm
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Swarm:       &swCopy,
		PublishedAt: now,
	})
	coordCopy := coord
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Agent:       &coordCopy,
		PublishedAt: now,
	})

	resp := map[string]any{
		"swarm_id":       swarm.ID,
		"title":          swarm.Title,
		"work_dir":       swarm.WorkDir,
		"status":         swarm.Status,
		"unlocked_tools": []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate"},
	}
	if highlights := e.buildForumHighlights(ctx, ProjectIDForWorkDir(swarm.WorkDir), 5); len(highlights) > 0 {
		resp["forum_highlights"] = highlights
	}
	if coreGuide, ok := skills.Get("nerv-core"); ok {
		resp["guide"] = coreGuide
	}
	return resp, nil
}

type forumHighlight struct {
	ID         string                 `json:"id"`
	Status     core.ForumThreadStatus `json:"status"`
	Category   string                 `json:"category"`
	Title      string                 `json:"title"`
	AuthorType core.AuthorType        `json:"author_type"`
	ReplyCount int                    `json:"reply_count"`
}

// buildForumHighlights 在启群首回合返回项目/全局置顶与未结活跃论坛摘要（空则省略，零 Token 浪费）。
func (e *Engine) buildForumHighlights(ctx context.Context, projectID string, limit int) []forumHighlight {
	threads, err := e.store.ListForumThreads(ctx, projectID, "", "", limit*2)
	if err != nil || len(threads) == 0 {
		return nil
	}
	out := make([]forumHighlight, 0, min(limit, len(threads)))
	for _, th := range threads {
		if th.Status == core.ForumStatusResolved {
			continue
		}
		out = append(out, forumHighlight{
			ID:         th.ID,
			Status:     th.Status,
			Category:   th.Category,
			Title:      th.Title,
			AuthorType: th.AuthorType,
			ReplyCount: th.ReplyCount,
		})
		if len(out) >= limit {
			break
		}
	}
	return out
}

func (e *Engine) handleNervAttach(ctx context.Context, call CallContext, args nervArgs) (any, error) {
	swarm, err := e.findTargetSwarm(ctx, call, args, true)
	if err != nil {
		return nil, err
	}
	head, err := e.store.HeadSeq(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	agents, err := e.store.ListAgents(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"swarm_id":       swarm.ID,
		"title":          swarm.Title,
		"work_dir":       swarm.WorkDir,
		"status":         swarm.Status,
		"head":           head,
		"members_count":  len(agents),
		"unlocked_tools": []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate"},
	}, nil
}

func (e *Engine) handleNervStatus(ctx context.Context, call CallContext, args nervArgs) (any, error) {
	targetID := strings.TrimSpace(args.SwarmID)
	if targetID == "" {
		targetID = strings.TrimSpace(call.SwarmID)
	}
	if targetID != "" {
		swarm, err := e.store.GetSwarm(ctx, targetID)
		if err != nil {
			return nil, err
		}
		head, err := e.store.HeadSeq(ctx, swarm.ID)
		if err != nil {
			return nil, err
		}
		agents, err := e.store.ListAgents(ctx, swarm.ID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"swarm":         swarm,
			"head":          head,
			"members_count": len(agents),
		}, nil
	}
	swarms, err := e.store.ListSwarms(ctx)
	if err != nil {
		return nil, err
	}
	if swarms == nil {
		swarms = []core.SwarmInfo{}
	}
	return map[string]any{
		"swarms": swarms,
	}, nil
}

func (e *Engine) handleNervStop(ctx context.Context, call CallContext, args nervArgs) (any, error) {
	swarm, err := e.findTargetSwarm(ctx, call, args, true)
	if err != nil {
		return nil, err
	}
	now := e.now().UTC()
	agents, err := e.store.ListAgents(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	for _, a := range agents {
		if a.Name == "coordinator" || a.State == core.AgentStateKilled || a.State == core.AgentStateStopped {
			continue
		}
		if handle, ok := e.popSession(swarm.ID, a.Name); ok && e.runner != nil {
			_ = e.runner.Kill(ctx, handle)
		}
		e.revokeAgentTokens(swarm.ID, a.Name)
		a.State = core.AgentStateStopped
		a.UpdatedAt = now
		if err := e.store.SaveAgent(ctx, a); err != nil {
			return nil, err
		}
		cp := a
		e.bus.Publish(core.BusEvent{
			Kind:        core.BusEventAgentState,
			SwarmID:     swarm.ID,
			Sender:      call.AgentName,
			Agent:       &cp,
			PublishedAt: now,
		})
	}
	swarm.Status = core.SwarmStatusStopped
	swarm.UpdatedAt = now
	if err := e.store.SaveSwarm(ctx, swarm); err != nil {
		return nil, err
	}
	swCopy := swarm
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Swarm:       &swCopy,
		PublishedAt: now,
	})
	return map[string]any{
		"swarm_id": swarm.ID,
		"status":   swarm.Status,
	}, nil
}

func (e *Engine) findTargetSwarm(ctx context.Context, call CallContext, args nervArgs, activeOnly bool) (core.SwarmInfo, error) {
	if id := strings.TrimSpace(args.SwarmID); id != "" {
		return e.store.GetSwarm(ctx, id)
	}
	if id := strings.TrimSpace(call.SwarmID); id != "" && strings.TrimSpace(args.Title) == "" && strings.TrimSpace(args.WorkDir) == "" {
		return e.store.GetSwarm(ctx, id)
	}
	swarms, err := e.store.ListSwarms(ctx)
	if err != nil {
		return core.SwarmInfo{}, err
	}
	wantTitle := strings.TrimSpace(args.Title)
	wantDir := ""
	if rawWD := strings.TrimSpace(args.WorkDir); rawWD != "" {
		resolved, rErr := e.resolveStartWorkDir(rawWD, call.WorkDir)
		if rErr != nil {
			return core.SwarmInfo{}, rErr
		}
		wantDir = resolved
	}

	var matched *core.SwarmInfo
	for i := range swarms {
		s := swarms[i]
		if activeOnly && s.Status != core.SwarmStatusActive {
			continue
		}
		if wantTitle != "" && s.ID != wantTitle && s.Title != wantTitle {
			continue
		}
		if wantDir != "" && filepath.Clean(s.WorkDir) != wantDir {
			continue
		}
		if matched == nil || s.UpdatedAt.After(matched.UpdatedAt) {
			cp := s
			matched = &cp
		}
	}
	if matched == nil {
		return core.SwarmInfo{}, fmt.Errorf("%w: 未找到匹配的活跃蜂群", core.ErrNotFound)
	}
	return *matched, nil
}

func (e *Engine) resolveStartWorkDir(argDir, callDir string) (string, error) {
	dir := strings.TrimSpace(argDir)
	base := strings.TrimSpace(callDir)
	if base == "" {
		base = e.defaultWorkDir
	}
	switch {
	case dir == "":
		dir = base
	case !filepath.IsAbs(dir) && base != "":
		dir = filepath.Join(base, dir)
	}
	if dir == "" {
		var err error
		dir, err = os.Getwd()
		if err != nil {
			return "", fmt.Errorf("获取当前工作目录失败: %w", err)
		}
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("解析工作目录失败: %w", err)
	}
	return filepath.Clean(abs), nil
}

func (e *Engine) resolveCoordinatorHarness(ctx context.Context, clientHarness string) string {
	ch := strings.ToLower(strings.TrimSpace(clientHarness))
	if ch != "" {
		if e.runner == nil {
			return ch
		}
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			for _, c := range caps {
				if c.Available && strings.EqualFold(strings.TrimSpace(c.Name), ch) {
					return strings.TrimSpace(c.Name)
				}
			}
		}
	}
	return e.resolveDefaultHarness(ctx)
}

func (e *Engine) resolveDefaultHarness(ctx context.Context) string {
	if e.defaultHarness != "" {
		return e.defaultHarness
	}
	if e.runner != nil {
		if caps, err := e.runner.Harnesses(ctx); err == nil {
			if best := selectBestDefaultHarness(caps); best != "" {
				return best
			}
		}
	}
	return "codex"
}

func (e *Engine) requireSwarm(ctx context.Context, swarmID string) (core.SwarmInfo, error) {
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return core.SwarmInfo{}, fmt.Errorf("%w: 缺少蜂群标识 swarm_id", core.ErrInvalidArgument)
	}
	return e.store.GetSwarm(ctx, id)
}

func sessionKey(swarmID, agentName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.ToLower(strings.TrimSpace(agentName))
}

// BindSession 登记或刷新成员对应的运行时会话句柄（供重启恢复与复活四表同步调用）。
func (e *Engine) BindSession(swarmID, agentName string, handle core.SessionHandle) {
	e.setSession(swarmID, agentName, handle)
}

// UnbindSession 注销成员对应的运行时会话句柄。
func (e *Engine) UnbindSession(swarmID, agentName string) {
	e.popSession(swarmID, agentName)
}

// UnbindSessionIfMatch 仅当当前绑定会话的 AgentID 一致时注销，防止迟到退出事件误删已复活的新会话。
func (e *Engine) UnbindSessionIfMatch(swarmID, agentName, agentID string) {
	id := strings.TrimSpace(agentID)
	if id == "" {
		return
	}
	k := sessionKey(swarmID, agentName)
	e.mu.Lock()
	if cur, ok := e.sessions[k]; ok && cur.AgentID == id {
		delete(e.sessions, k)
	}
	e.mu.Unlock()
}

func (e *Engine) setSession(swarmID, agentName string, handle core.SessionHandle) {
	e.mu.Lock()
	e.sessions[sessionKey(swarmID, agentName)] = handle
	e.mu.Unlock()
}

func (e *Engine) getSession(swarmID, agentName string) (core.SessionHandle, bool) {
	e.mu.RLock()
	h, ok := e.sessions[sessionKey(swarmID, agentName)]
	e.mu.RUnlock()
	return h, ok
}

func (e *Engine) popSession(swarmID, agentName string) (core.SessionHandle, bool) {
	e.mu.Lock()
	k := sessionKey(swarmID, agentName)
	h, ok := e.sessions[k]
	delete(e.sessions, k)
	e.mu.Unlock()
	return h, ok
}

func (e *Engine) setWorktreeBaseCommit(workDir, baseCommit string) {
	dir := strings.TrimSpace(workDir)
	commit := strings.TrimSpace(baseCommit)
	if dir == "" || commit == "" {
		return
	}
	e.mu.Lock()
	e.worktreeBaseCommits[filepath.Clean(dir)] = commit
	e.mu.Unlock()
}

func (e *Engine) getWorktreeBaseCommit(workDir string) string {
	dir := strings.TrimSpace(workDir)
	if dir == "" {
		return ""
	}
	e.mu.RLock()
	commit := e.worktreeBaseCommits[filepath.Clean(dir)]
	e.mu.RUnlock()
	return commit
}

func (e *Engine) deleteWorktreeBaseCommit(workDir string) {
	dir := strings.TrimSpace(workDir)
	if dir == "" {
		return
	}
	e.mu.Lock()
	delete(e.worktreeBaseCommits, filepath.Clean(dir))
	e.mu.Unlock()
}

func decodeStrictArgs(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: 参数解析失败: %v", core.ErrInvalidArgument, err)
	}
	// 确认尾部无多余 JSON 令牌。
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: 参数包含多余尾随内容", core.ErrInvalidArgument)
	}
	return nil
}

func newRandomID(prefix string) string {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return prefix + "-" + hex.EncodeToString(buf[:])
}

func dedupeStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
