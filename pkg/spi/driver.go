package spi

import (
	"context"
	"errors"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
)

var (
	// ErrHolderGoneAfterRestart 表示节点重启后目标 holder.sock 不可达或受管根子进程已退出。
	ErrHolderGoneAfterRestart = errors.New("holder_gone_after_restart")
	// ErrReattachMetaMissing 表示存活 holder 缺少或损坏持久化 reattach 元数据，已放弃接管并回收受管进程树。
	ErrReattachMetaMissing = errors.New("reattach_meta_missing")
)

// EventOffset 表示 nerv-holder 下行帧对齐环形日志中的单调事件偏移。
type EventOffset uint64

// TurnID 表示原生 Harness 回合唯一标识。
type TurnID string

// Handle 表示受管/纳管/桥接会话的运行时引用（Lookup 严禁依赖存活 Handle）。
type Handle struct {
	DriverName string
	InstanceID string
	RunEpoch   uint64
	ConnEpoch  uint64
	ControlRev uint64
	Ownership  nervv1.OwnershipMode
	HolderUDS  string
}

// ObserverHandle 表示只读旁观会话句柄（绝不接管写权）。
type ObserverHandle struct {
	DriverName string
	SessionID  string
	ReadOnly   bool
}

// ProbeSpec 定义驱动能力探测五元组 (binary, version, mode, bridge, security_profile)。
type ProbeSpec struct {
	Binary          string
	Mode            string
	Bridge          string
	SecurityProfile string
	WorkDir         string
}

// SpawnSpec 定义平台受管派生（Spawned）参数。
type SpawnSpec struct {
	InstanceID      string
	RunEpoch        uint64
	Binary          string
	Mode            string
	Model           string
	WorkDir         string
	McpEndpointURL  string
	AgentUDS        string
	ExtraEnv        map[string]string
	UseHolder       bool
	HolderSpec      *holderv1.HolderSpawnSpec
	SecurityProfile nervv1.TrustMode
	PermissionMode  nervv1alpha1.PermissionMode
	Effort          string
}

// Endpoint 描述待纳管外部多客户端服务端（典型如 opencode serve）。
type Endpoint struct {
	Address    string
	SessionID  string
	AuthHeader string
	WorkDir    string
}

// AdoptExclusivity 诚实区分外部端点的排他写控制权状态。
type AdoptExclusivity string

const (
	AdoptExclusive   AdoptExclusivity = "Exclusive"
	AdoptShared      AdoptExclusivity = "Shared"
	AdoptUnsupported AdoptExclusivity = "Unsupported"
	AdoptBusy        AdoptExclusivity = "Busy"
)

// AdoptResult 为 Adopt 的结构化纳管结果。
type AdoptResult struct {
	Handle      Handle
	Exclusivity AdoptExclusivity
	Detail      string
}

// BridgeHandshake 描述宿主进程内扩展/插件（Pi TS Ext / dsh Cordis）上行握手信息。
type BridgeHandshake struct {
	InstanceID     string
	RunEpoch       uint64
	HostSessionID  string
	BridgeProtocol string
	UplinkEndpoint string
}

// HandoffSpawnSpec 描述基于厂商无关 handoff.json 派生干净新会话的参数。
type HandoffSpawnSpec struct {
	Spawn   SpawnSpec
	Handoff *nervv1.HandoffSnapshot
}

// SessionLocator 定位现存会话供只读 Observe 使用。
type SessionLocator struct {
	SessionID string
	Endpoint  string
	WorkDir   string
}

// ResumeSpec 描述同厂商同 Harness 原生会话恢复参数（保 Prompt Cache）。
type ResumeSpec struct {
	Spawn           SpawnSpec
	NativeSessionID string
}

// SteerPayload 描述回合中途原生转向载荷（仅 NativeSteer=true 时支持）。
type SteerPayload struct {
	TurnID TurnID
	Frame  *nervv1.DeliveryFrame
}

// CloseMode 显式区分释放连接与终止受管进程树（Adopted/Bridged 仅允许 CloseDetach）。
type CloseMode string

const (
	CloseDetach         CloseMode = "Detach"
	CloseTerminateOwned CloseMode = "TerminateOwned"
)

// PermissionDecision 表示经 M2 裁决后下发给原生 Harness 的权限答复。
type PermissionDecision struct {
	OptionID   string
	Scope      nervv1.PermissionOptionScope
	Reason     string
	AnswerText string
}

// PendingNativeRequest 表示底层 Harness 当前挂起的原生权限或提问请求。
type PendingNativeRequest struct {
	RequestKey   *nervv1.RequestKey
	Kind         nervv1.BlockedKind
	Summary      string
	RawPayload   []byte
	Options      []*nervv1.PermissionOption
	CreatedAt    time.Time
	ExpiresAt    time.Time
	LocalOnly    bool
	Unobservable bool
}

// DriverFactKind 严格限定 M5 允许发射的纯客观事实事件集合（已永久删除 IDLE）。
type DriverFactKind string

const (
	FactTurnOpened           DriverFactKind = "TurnOpened"
	FactTurnClosed           DriverFactKind = "TurnClosed"
	FactNativeRequestPending DriverFactKind = "NativeRequestPending"
	FactProcExited           DriverFactKind = "ProcExited"
	FactForeignInputDetected DriverFactKind = "ForeignInputDetected"
	FactProcessGroupStatus   DriverFactKind = "ProcessGroupStatus"
	FactGap                  DriverFactKind = "Gap"
	// FactSurfaceChunk 承载 Wave 2 L2 按需实时详细流块（token_delta | tool_diff | pty_viewport），仅用于遥测展示绝不驱动状态机。
	FactSurfaceChunk DriverFactKind = "SurfaceChunk"
	// DriverFactContextCompacted 承载驱动原生上下文压缩边界事件（如 Claude compact_boundary、Codex thread/compacted），仅用于旁路观测绝不驱动状态机。
	DriverFactContextCompacted DriverFactKind = "ContextCompacted"
	// DriverFactUsage 承载驱动原生 Token 用量快照或整回合累计计费事实（绝非文本流 token_delta 估算），未知字段恒为 0/nil，仅用于旁路观测绝不驱动状态机。
	DriverFactUsage DriverFactKind = "Usage"
)

const (
	// UsageScopeContextSnapshot 表示单次模型请求的实时上下文窗口占用快照（用于计算 FillRatio）。
	UsageScopeContextSnapshot = "context_snapshot"
	// UsageScopeTurnTotal 表示整回合累计计费口径（拆分非缓存输入、缓存读/写、输出与原生美元费用）。
	UsageScopeTurnTotal = "turn_total"
)

// ActivityEvent 承载驱动提取的结构化活动语义（供 M4 有界持久化与活动时间线展示，绝不驱动状态机）。
type ActivityEvent struct {
	Kind      nervv1alpha1.AgentActivityKind
	Title     string
	Summary   string
	Detail    string
	Status    string
	SourceRef string
}

// DriverFact 表示 M5 通过 StreamEvents 向上发射的单条客观事实。
type DriverFact struct {
	Offset         EventOffset
	Kind           DriverFactKind
	InstanceID     string
	RunEpoch       uint64
	ConnEpoch      uint64
	TurnID           TurnID
	CloseReason      nervv1.TurnCloseReason
	// ErrorDetail 记录回合失败或异常关闭时的真实错误摘要，供运行时持久化与对话板可见汇报。
	ErrorDetail      string
	PendingRequest   *PendingNativeRequest
	ExitCode       int
	SignalName     string
	Quiesce        nervv1.QuiesceState
	LiveChildPIDs    []int32
	Gap              *holderv1.GapNotice
	SurfaceChunkKind string
	SurfacePayload   []byte
	Activity         *ActivityEvent
	// CompactCount 记录驱动上报的上下文压缩计数（>0 表示驱动已给出的累计次数；0 表示单次压缩边界事件，由下游按会话累计）。
	CompactCount int
	// InputTokens 记录驱动原生上报的输入 Token 占用（含缓存创建/读取等上下文占用，未知为 0）。
	InputTokens int64
	// OutputTokens 记录驱动原生上报的输出 Token 数量（未知为 0）。
	OutputTokens int64
	// ContextWindow 记录驱动原生上报的模型上下文窗口上限（未知为 0）。
	ContextWindow int64
	// UsageScope 区分上下文占用快照（context_snapshot）与整回合累计计费（turn_total）；空值兼容旧上下文快照语义。
	UsageScope string
	// BillableInputTokens 记录驱动原生上报的非缓存计费输入 Token 数量（未知为 0）。
	BillableInputTokens int64
	// BillableOutputTokens 记录驱动原生上报的计费输出 Token 数量（未知为 0）。
	BillableOutputTokens int64
	// CacheReadTokens 记录驱动原生上报的 Prompt Cache 命中读取 Token 数量（未知为 0）。
	CacheReadTokens int64
	// CacheWriteTokens 记录驱动原生上报的 Prompt Cache 创建写入 Token 数量（未知为 0）。
	CacheWriteTokens int64
	// CostUSD 记录驱动原生上报的美元费用；nil 表示未上报，绝不伪造。
	CostUSD          *float64
	ObservedAt       time.Time
}

// DriverFactsStream 表示非阻塞客观事实事件流（读循环严禁阻塞等待人类审批或下游消费）。
type DriverFactsStream interface {
	Events() <-chan DriverFact
	Err() error
	Close() error
}

// ============================================================================
// HarnessDriver 16 项正交能力 SPI（按能力组可组合拆分，全部副作用统一 OpKey + *nervv1.OpResult）
// 包含显式 CancelTurn 与不依赖存活 Handle 的全域统一 Lookup(ctx, OpKey)。
// ============================================================================

// LifecycleDriver 覆盖驱动探测与 7 项生命周期/接入能力（8 方法）。
// 端口分类：inproc / submit。
type LifecycleDriver interface {
	// 1. 按 (binary, version, mode, bridge, security_profile) 实测能力，绝不跨模式拼装假表。
	Probe(ctx context.Context, spec ProbeSpec) (*nervv1.CapabilityEvidence, error)
	// 2. 平台创建受管会话（Spawned，经 nerv-holder 托管进程组、帧对齐日志与上行写日志）。
	Spawn(ctx context.Context, key *nervv1.OpKey, spec SpawnSpec) (Handle, *nervv1.OpResult, error)
	// 3. 纳管既有外部服务端；如实区分 Exclusive | Shared | Unsupported | Busy。
	Adopt(ctx context.Context, key *nervv1.OpKey, endpoint Endpoint) (AdoptResult, *nervv1.OpResult, error)
	// 4. 承接宿主进程内扩展/插件上行握手（Bridged 客座会话）。
	Bridge(ctx context.Context, key *nervv1.OpKey, hs BridgeHandshake) (Handle, *nervv1.OpResult, error)
	// 5. 基于厂商无关 handoff.json 派生干净新会话（nervctl promote 默认核心路径）。
	ForkFromHandoff(ctx context.Context, key *nervv1.OpKey, spec HandoffSpawnSpec) (Handle, *nervv1.OpResult, error)
	// 6. 只读旁观现存会话供看板与投影使用，严禁接管写权。
	Observe(ctx context.Context, loc SessionLocator) (ObserverHandle, error)
	// 7. 同厂商同 Harness 原生会话恢复（保 Prompt Cache）。
	Resume(ctx context.Context, key *nervv1.OpKey, spec ResumeSpec) (Handle, *nervv1.OpResult, error)
	// 15. 显式区分 Detach 与 TerminateOwned（Adopted/Bridged 仅允许 Detach）。
	Close(ctx context.Context, h Handle, key *nervv1.OpKey, mode CloseMode) (*nervv1.OpResult, error)
}

// TurnDriver 覆盖回合投递、原生转向与显式取消（3 方法）。
// 端口分类：submit。
type TurnDriver interface {
	// 8. 投递结构化 DeliveryFrame 开启新回合。
	SubmitTurn(ctx context.Context, h Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error)
	// 9. 回合中途原生转向（不支持时明确返回 Rejected/UNSUPPORTED_FEATURE，绝不静默伪造）。
	Steer(ctx context.Context, h Handle, key *nervv1.OpKey, payload SteerPayload) (*nervv1.OpResult, error)
	// 10. 显式取消指定在途回合（v3.2.1 新增第 16 项能力；挂权限卡时仍须经非阻塞通道响应）。
	CancelTurn(ctx context.Context, h Handle, key *nervv1.OpKey, turnID TurnID) (*nervv1.OpResult, error)
}

// PermissionDriver 覆盖原生未决权限列举与强绑定回送（2 方法）。
// 端口分类：inproc / submit。
type PermissionDriver interface {
	// 12. 重连后列举原生端当前所有未决交互/权限请求（用于 Inbox 对账与 Gap 重同步）。
	ListPending(ctx context.Context, h Handle) ([]PendingNativeRequest, error)
	// 13. 严格按 10 元组 RequestKey 回送人类权限决定（不确定必须返 OutcomeUnknown，绝不盲重试）。
	ForwardPermissionReply(ctx context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision PermissionDecision) (*nervv1.OpResult, error)
}

// FactStreamDriver 覆盖从指定偏移续传纯客观事实事件流（1 方法）。
// 端口分类：consume。
type FactStreamDriver interface {
	// 11. 续传客观事实流；超过 holder 帧对齐环形日志范围时发射 FactGap。
	StreamEvents(ctx context.Context, h Handle, after EventOffset) (DriverFactsStream, error)
}

// ObservationDriver 覆盖受管进程组静止状态探测（1 方法）。
// 端口分类：inproc。
type ObservationDriver interface {
	// 14. 探测受管进程组与后台活动静止状态，驱动 M4 quiescent 谓词。
	Quiesce(ctx context.Context, h Handle) (nervv1.QuiesceState, error)
}

// HarnessDriver 组合全部 6 个能力子接口，共精确 16 个方法（含 EffectAuthority.Lookup）。
// 端口分类：inproc + submit + consume。
type HarnessDriver interface {
	LifecycleDriver
	TurnDriver
	PermissionDriver
	FactStreamDriver
	ObservationDriver
	EffectAuthority
}

// ModelCatalogProber 为驱动可选能力接口，用于探测节点上该驱动实装的可用模型与 Effort 档位目录。
// 端口分类：inproc（独立于 HarnessDriver 16 项规范方法，由节点按需探测并缓存）。
type ModelCatalogProber interface {
	ProbeModels(ctx context.Context) (*nervv1alpha1.HarnessModelCatalog, error)
}

// HolderReattacher 为持有独立 nerv-holder 的驱动提供的可选重启接管接口，
// 供节点重启后重连存活的 holder.sock 并从 lastOffset 续读事件环（独立于 HarnessDriver 16 项规范方法）。
type HolderReattacher interface {
	Reattach(ctx context.Context, handle Handle, lastOffset EventOffset) error
}

// HolderCleaner 为持有独立 nerv-holder 的驱动提供的可选残余清理接口，
// 供已 DEAD 实例在换代重启前最佳努力回收残余 holder.sock 与孤儿进程树（独立于 HarnessDriver 16 项规范方法）。
type HolderCleaner interface {
	CleanupHolderUDS(ctx context.Context, handle Handle) error
}

// HolderRuntimeInfo 描述受管 nerv-holder 进程与状态目录的实时诊断元信息（供 ExplainAgent 与冷启动 ring 回捞使用）。
type HolderRuntimeInfo struct {
	HolderVersion  string
	HolderDraining bool
	ProcessGroupID int32
	LiveChildPIDs  []int32
	ConnEpoch      uint64
	ControlRev     uint64
	StateDir       string
}

// HolderInspector 为持有独立 nerv-holder 或受管进程组的驱动提供的可选诊断元信息接口（独立于 HarnessDriver 16 项规范方法）。
type HolderInspector interface {
	InspectHolder(ctx context.Context, handle Handle) (HolderRuntimeInfo, error)
}

// DriverRegistry 管理 M5 各零互赖子驱动的注册与查找。
// 端口分类：inproc。
type DriverRegistry interface {
	Register(name string, driver HarnessDriver) error
	Get(name string) (HarnessDriver, bool)
	List() []string
}
