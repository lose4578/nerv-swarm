// Package collab 实现 M3（collab-engine）：Home 单写定序器、4 宫格通信空间、
// 零副作用 projection.db 投影器、统一 RefResolver、受管仓库与 Artifact CAS、以及五类一等触发器。
// 严格遵守 Rule G2/G5/G6：仅依赖 pkg/nervpb、pkg/spi 与 internal/platform/localstore，零横向导入其他业务模块。
package collab

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// 编译期 SPI 接口完整性断言。
var (
	_ spi.CollabEngine     = (*Engine)(nil)
	_ spi.RefResolver      = (*Engine)(nil)
	_ spi.WorkspaceManager = (*Engine)(nil)
	_ spi.TriggerScheduler = (*Engine)(nil)
)

// 开放注册载荷类型常量（对齐 proto/nerv/v1/collab_events.proto）。
const (
	PayloadMessagePosted    = "nerv.v1.MessagePostedEvent"
	PayloadDirectMessage    = "nerv.v1.DirectMessageSentEvent"
	PayloadChannelChanged   = "nerv.v1.ChannelChangedEvent"
	PayloadRoomCreated      = "nerv.v1.RoomCreatedEvent"
	PayloadRoomRoundOpened  = "nerv.v1.RoomRoundOpenedEvent"
	PayloadRoomCommit       = "nerv.v1.RoomCommitEvent"
	PayloadRoomEscrow       = "nerv.v1.RoomEscrowEntry"
	PayloadRoomRevealBody   = "nerv.v1.RoomRevealBodyEvent"
	PayloadRoomRevealed     = "nerv.v1.RoomRoundRevealedEvent"
	PayloadRoomVoided       = "nerv.v1.RoomRoundVoidedEvent"
	PayloadRoomGraduated    = "nerv.v1.RoomGraduatedEvent"
	PayloadRoomArchived     = "nerv.v1.RoomArchivedEvent"
	PayloadFanoutDecision   = "nerv.v1.FanoutDecisionEvent"
	PayloadTriggerFired     = "nerv.v1.TriggerFiredEvent"
	PayloadHomeSealed       = "nerv.v1.HomeSealedEvent"
	PayloadLeaseChanged     = "nerv.v1.LeaseChangedEvent"
	PayloadRefPublished     = "nerv.v1.RefPublishedEvent"
	PayloadRoomRevealReq    = "nerv.v1.ControlRoomRequest"
)

// MentionResolveContext 描述定序阶段解析成员 @mention 所需的作用域上下文。
type MentionResolveContext struct {
	Stream         *nervv1.StreamKey
	ScopeRef       string
	OwnerID        string
	ParticipantIDs []string // 会议室场景下由 M3 权威参会者名单提供，用于精确消歧同名成员
}

// MentionResolver 在定序阶段将单条原始 mention（已去除前导 "@" 与首尾空白）解析为规范成员 ID（如 agent_id）；
// 未命中时返回 ("", false)，定序器保留原始 mention 以保持向后兼容。
type MentionResolver func(ctx context.Context, scope MentionResolveContext, rawMention string) (string, bool)

// AgentRoleResolver 查询指定 Swarm 内成员 ID 对应的角色（如 "coordinator" / "worker"）；未知时返回空串。
type AgentRoleResolver func(ctx context.Context, swarmID, agentID string) string

// AgentDirectory 统一聚合定序阶段成员名称解析与自动任务同步的角色查询能力（供组合根 internal/app 注入）。
type AgentDirectory interface {
	ResolveMention(ctx context.Context, scope MentionResolveContext, rawMention string) (string, bool)
	AgentRole(ctx context.Context, swarmID, agentID string) string
}

// Config 配置 M3 协作引擎的依赖注入项（由 internal/app 组合根装配）。
type Config struct {
	AuthorityID       string
	LocalNodeID       string
	AuthorityLog      spi.AuthorityLog
	Policy            spi.PolicyEngine // 可选；非空时所有写入强制经过 Evaluate/Decide/Apply
	LocalState        *localstore.LocalStateDB
	Projection        *localstore.ProjectionDB
	ControlBus        spi.ControlBus   // 可选；用于广播跨进程控制事件
	PeerTransfer      spi.PeerTransfer // 可选；用于远端节点 Artifact 字节拉取校验
	ArtifactDir       string           // 本地位置无关 Artifact CAS 目录
	RepoPaths         map[string]string
	SupportedFeatures []string
	FanoutBudget      uint32
	Now               func() time.Time
	AgentDirectory    AgentDirectory    // 可选；统一提供 Mention 解析与角色查询
	MentionResolver   MentionResolver   // 可选；覆盖 AgentDirectory.ResolveMention
	AgentRoleResolver AgentRoleResolver // 可选；覆盖 AgentDirectory.AgentRole
}

// Engine 为 M3 单写定序、4 宫格空间、投影、制品/仓库与触发器的统一实现。
type Engine struct {
	cfg               Config
	now               func() time.Time
	supportedFeatures map[string]bool
	recoveryRequired  atomic.Bool
	recoveryReason    string

	dirMu             sync.RWMutex
	agentDir          AgentDirectory
	mentionResolver   MentionResolver
	agentRoleResolver AgentRoleResolver

	seqMu         sync.Mutex
	policySnap    *spi.PolicyStateSnapshot
	streamTails   map[string]*streamTail
	opLedger      map[string]*opLedgerEntry
	rooms         map[string]*roomRuntime
	tasks         map[string]map[string]bool // streamKeyID -> taskID -> exists
	graduations   map[string]string          // dedupKey -> graduated event URI
	fanoutBudgets map[string]uint32

	wsMu      sync.Mutex
	repoPaths map[string]string
	leases    map[string]*nervv1.LeaseRecord
	artifacts map[string]*nervv1.ArtifactDescriptor

	trigMu            sync.Mutex
	rules             map[string]*nervv1.TriggerRule
	stallStates       map[string]AgentStallInfo // swarmID -> 外部更新的阻塞摘要
	triggerWindowHits map[string][]time.Time    // ruleID -> 最近 1 分钟点火时间（回路防风暴）
}

// AgentStallInfo 供 M4/外部向 M3 汇报当前 Swarm 是否处于等待人类或活动状态，
// 供 on_stall 显式排除 BLOCKED(awaiting_human)。
type AgentStallInfo struct {
	LastActivity   time.Time
	AwaitingHuman  bool
	StallThreshold time.Duration
}

type streamTail struct {
	seq    uint64
	digest []byte
}

type opLedgerEntry struct {
	issuer       string
	subjectID    string
	targetScope  string
	intentDigest []byte
	result       *nervv1.OpResult
}

type roomRuntime struct {
	scopeRef           string
	streamKey          *nervv1.StreamKey
	escrowStream       *nervv1.StreamKey
	config             *nervv1.ScopeConfig
	participants       map[string]*nervv1.RoomParticipant
	createdByOwnerID   string
	createdBySubjectID string
	archived           bool
	msgCount           uint32
	createdAt          time.Time
	activeRound        *blindRoundRuntime
	completedRound     map[uint32]nervv1.BlindRoundPhase
}

type blindRoundRuntime struct {
	spec       *nervv1.BlindRoundOpenSpec
	phase      nervv1.BlindRoundPhase
	voters     map[string]bool
	commits    map[string]*blindCommitRecord // participantID -> commit
	revealRefs []*nervv1.EventRef
}

type blindCommitRecord struct {
	participantID string
	commitRef     *nervv1.EventRef
	escrow        *nervv1.RoomEscrowEntry
}

// ProjectionMigrations 返回 M3 独占的 projection.db 派生表迁移定义（供 internal/app 传入 OpenProjection）。
func ProjectionMigrations() []localstore.Migration {
	return []localstore.Migration{
		{
			Scope:   "collab",
			Version: 1,
			SQL: `
CREATE TABLE IF NOT EXISTS collab_messages (
	stream_key TEXT NOT NULL,
	seq INTEGER NOT NULL,
	scope_ref TEXT NOT NULL,
	event_uri TEXT NOT NULL,
	channel TEXT NOT NULL,
	subpath TEXT NOT NULL,
	sender TEXT NOT NULL,
	issuer TEXT NOT NULL,
	subject_id TEXT NOT NULL,
	owner_id TEXT NOT NULL,
	intent INTEGER NOT NULL,
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	explicit_mentions_json TEXT NOT NULL,
	resolved_mentions_json TEXT NOT NULL,
	parents_json TEXT NOT NULL,
	basis_json TEXT NOT NULL,
	ref_uris_json TEXT NOT NULL,
	round INTEGER NOT NULL,
	trace_id TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	PRIMARY KEY (stream_key, seq)
);

CREATE INDEX IF NOT EXISTS idx_collab_messages_scope ON collab_messages (scope_ref, seq);
CREATE INDEX IF NOT EXISTS idx_collab_messages_trace ON collab_messages (trace_id, seq);

CREATE TABLE IF NOT EXISTS collab_blind_pending (
	stream_key TEXT NOT NULL,
	round INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	event_uri TEXT NOT NULL,
	participant_id TEXT NOT NULL,
	body TEXT NOT NULL,
	artifact_uri TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	PRIMARY KEY (stream_key, round, seq)
);

CREATE TABLE IF NOT EXISTS collab_dm_messages (
	stream_key TEXT NOT NULL,
	seq INTEGER NOT NULL,
	pair_id TEXT NOT NULL,
	sender TEXT NOT NULL,
	to_addr TEXT NOT NULL,
	body TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	PRIMARY KEY (stream_key, seq)
);

CREATE TABLE IF NOT EXISTS collab_rooms (
	scope_ref TEXT PRIMARY KEY,
	rhythm INTEGER NOT NULL,
	archived INTEGER NOT NULL,
	active_round INTEGER NOT NULL,
	round_phase INTEGER NOT NULL,
	committed_count INTEGER NOT NULL,
	deadline_ns INTEGER NOT NULL
);
`,
		},
		{
			Scope:   "collab",
			Version: 2,
			SQL: `
ALTER TABLE collab_messages ADD COLUMN event_digest BLOB NOT NULL DEFAULT X'';
ALTER TABLE collab_blind_pending ADD COLUMN event_digest BLOB NOT NULL DEFAULT X'';
`,
		},
		{
			Scope:   "collab",
			Version: 3,
			SQL: `
CREATE TABLE IF NOT EXISTS collab_tasks (
	stream_key TEXT NOT NULL,
	task_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL,
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	status INTEGER NOT NULL,
	priority INTEGER NOT NULL,
	workstream TEXT NOT NULL DEFAULT '',
	assignee_agent_id TEXT NOT NULL DEFAULT '',
	channel TEXT NOT NULL DEFAULT 'main',
	source_event_uri TEXT NOT NULL DEFAULT '',
	result_event_uri TEXT NOT NULL DEFAULT '',
	blocked_reason TEXT NOT NULL DEFAULT '',
	created_by TEXT NOT NULL DEFAULT '',
	created_at_unix_ns INTEGER NOT NULL,
	updated_at_unix_ns INTEGER NOT NULL,
	PRIMARY KEY (stream_key, task_id)
);

CREATE INDEX IF NOT EXISTS idx_collab_tasks_swarm ON collab_tasks (swarm_id, status, updated_at_unix_ns DESC);
CREATE INDEX IF NOT EXISTS idx_collab_tasks_source_uri ON collab_tasks (stream_key, source_event_uri);
`,
		},
		{
			Scope:   "collab",
			Version: 4,
			SQL: `
ALTER TABLE collab_messages ADD COLUMN principal_kind INTEGER NOT NULL DEFAULT 0;
ALTER TABLE collab_tasks ADD COLUMN origin TEXT NOT NULL DEFAULT 'authority';
CREATE INDEX IF NOT EXISTS idx_collab_tasks_result_uri ON collab_tasks (stream_key, result_event_uri);
CREATE INDEX IF NOT EXISTS idx_collab_tasks_assignee ON collab_tasks (stream_key, assignee_agent_id, status, updated_at_unix_ns DESC);
CREATE TABLE IF NOT EXISTS collab_task_backfill (
	stream_key TEXT PRIMARY KEY,
	backfilled_through INTEGER NOT NULL
);
`,
		},
	}
}

// LocalStateMigrations 返回 M3 独占的 local-state.db 迁移定义（供 internal/app 传入 OpenLocalState）。
func LocalStateMigrations() []localstore.Migration {
	return []localstore.Migration{
		{
			Scope:   "collab",
			Version: 1,
			SQL: `
CREATE TABLE IF NOT EXISTS collab_trigger_fires (
	fire_key TEXT PRIMARY KEY,
	rule_id TEXT NOT NULL,
	rule_rev INTEGER NOT NULL,
	derived_op_id TEXT NOT NULL,
	fired_at_ns INTEGER NOT NULL
);
`,
		},
	}
}

// NewEngine 构造 M3 协作引擎实例（负责单写定序、4 宫格、投影、RefResolver、WorkspaceManager 与 TriggerScheduler）。
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.AuthorityID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "collab.Config.AuthorityID 不能为空")
	}
	if cfg.AuthorityLog == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "collab.Config.AuthorityLog 不能为空")
	}
	if cfg.Projection == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "collab.Config.Projection 不能为空")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.FanoutBudget == 0 {
		cfg.FanoutBudget = 64
	}
	if cfg.ArtifactDir == "" {
		cfg.ArtifactDir = filepath.Join(".", ".nerv-artifacts")
	}

	feats := make(map[string]bool, len(cfg.SupportedFeatures))
	for _, f := range cfg.SupportedFeatures {
		feats[f] = true
	}
	repos := make(map[string]string, len(cfg.RepoPaths))
	for k, v := range cfg.RepoPaths {
		repos[k] = v
	}

	e := &Engine{
		cfg:               cfg,
		now:               cfg.Now,
		supportedFeatures: feats,
		agentDir:          cfg.AgentDirectory,
		mentionResolver:   cfg.MentionResolver,
		agentRoleResolver: cfg.AgentRoleResolver,
		policySnap: &spi.PolicyStateSnapshot{
			AuthorityID:    cfg.AuthorityID,
			PeerAuthEpochs: make(map[string]uint64),
			Nodes:          make(map[string]*nervv1.Node),
			Delegations:    make(map[string]*nervv1.Delegation),
			Cards:          make(map[string]*nervv1.PendingConfirmationCard),
			Proposals:      make(map[string]*nervv1.ProposalChange),
			Swarms:         make(map[string]*nervv1.Swarm),
			Agents:         make(map[string]*nervv1.Agent),
		},
		streamTails:       make(map[string]*streamTail),
		opLedger:          make(map[string]*opLedgerEntry),
		rooms:             make(map[string]*roomRuntime),
		tasks:             make(map[string]map[string]bool),
		graduations:       make(map[string]string),
		fanoutBudgets:     make(map[string]uint32),
		repoPaths:         repos,
		leases:            make(map[string]*nervv1.LeaseRecord),
		artifacts:         make(map[string]*nervv1.ArtifactDescriptor),
		rules:             make(map[string]*nervv1.TriggerRule),
		stallStates:       make(map[string]AgentStallInfo),
		triggerWindowHits: make(map[string][]time.Time),
	}
	return e, nil
}

// SetAgentDirectory 注入统一的成员目录实现（同时提供定序期 @name -> agent_id 解析与任务同步角色查询）。
func (e *Engine) SetAgentDirectory(dir AgentDirectory) {
	e.dirMu.Lock()
	defer e.dirMu.Unlock()
	e.agentDir = dir
}

// SetMentionResolver 注入或替换定序阶段的 @name -> agent_id 解析回调（传 nil 时回退至 AgentDirectory 或透传原值）。
func (e *Engine) SetMentionResolver(fn MentionResolver) {
	e.dirMu.Lock()
	defer e.dirMu.Unlock()
	e.mentionResolver = fn
}

// SetAgentRoleResolver 注入或替换自动任务同步使用的成员角色查询回调（传 nil 时回退至 AgentDirectory）。
func (e *Engine) SetAgentRoleResolver(fn AgentRoleResolver) {
	e.dirMu.Lock()
	defer e.dirMu.Unlock()
	e.agentRoleResolver = fn
}

func (e *Engine) mentionResolverFunc() MentionResolver {
	e.dirMu.RLock()
	fn := e.mentionResolver
	dir := e.agentDir
	e.dirMu.RUnlock()
	if fn != nil {
		return fn
	}
	if dir != nil {
		return dir.ResolveMention
	}
	return nil
}

func (e *Engine) agentRoleResolverFunc() AgentRoleResolver {
	e.dirMu.RLock()
	fn := e.agentRoleResolver
	dir := e.agentDir
	e.dirMu.RUnlock()
	if fn != nil {
		return fn
	}
	if dir != nil {
		return dir.AgentRole
	}
	return nil
}

// RegisterRepo 注册受管本地 Git 仓库路径（供 PublishRef 执行 git update-ref CAS）。
func (e *Engine) RegisterRepo(repoID, gitDir string) {
	e.wsMu.Lock()
	defer e.wsMu.Unlock()
	e.repoPaths[repoID] = gitDir
}

// UpdateStallInfo 更新某 Swarm 的运行态活性信息（供 on_stall 排除 BLOCKED(awaiting_human)）。
func (e *Engine) UpdateStallInfo(swarmID string, info AgentStallInfo) {
	e.trigMu.Lock()
	defer e.trigMu.Unlock()
	e.stallStates[swarmID] = info
}

// IsRecoveryRequired 返回引擎是否因截断或链式摘要分叉而处于副作用冻结态。
func (e *Engine) IsRecoveryRequired() bool {
	return e.recoveryRequired.Load()
}

func streamKeyID(sk *nervv1.StreamKey) string {
	return fmt.Sprintf("%s|%d|%s|%d", sk.GetAuthorityId(), sk.GetScopeKind(), sk.GetScopeId(), sk.GetHomeEpoch())
}

func opKeyID(k *nervv1.OpKey) string {
	return fmt.Sprintf("%s\x00%s\x00%s\x00%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

func escrowStreamKey(roomSK *nervv1.StreamKey) *nervv1.StreamKey {
	return &nervv1.StreamKey{
		AuthorityId: roomSK.GetAuthorityId(),
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "escrow-" + roomSK.GetScopeId(),
		HomeEpoch:   roomSK.GetHomeEpoch(),
	}
}
