package spi

import (
	"context"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// WatchScope 表示 swarm_park 可选作用域监听项。
type WatchScope struct {
	ScopeRef     string
	Selector     string
	MentionsOnly *bool
}

// ParkRequest 对应极简模型入参 swarm_park(watches?, mentions_only?)——无模型侧 since/ack_batch。
type ParkRequest struct {
	Watches      []WatchScope
	MentionsOnly bool
	// Bridged 会话有界阻塞长轮询上限（受探针 11 标定）。
	BoundedWait time.Duration
}

// ParkStatus 表示 swarm_park 的确定性返回态。
type ParkStatus string

const (
	ParkStatusArmed             ParkStatus = "armed"
	ParkStatusImmediateMessages ParkStatus = "immediate_messages"
	// 仅限无下行 SubmitTurn 口的 Bridged 会话有界长轮询超时返回。
	ParkStatusQuiet ParkStatus = "quiet"
)

// ParkResult 为 swarm_park 的结构化返回结果。
type ParkResult struct {
	Status         ParkStatus
	WaitGeneration uint64
	Frames         []*nervv1.DeliveryFrame
}

// AgentStartSpec 描述 M4 启动或纳管单个 Agent 的不可变参数。
type AgentStartSpec struct {
	Agent      *nervv1.Agent
	RoleCard   string
	SpawnSpec  SpawnSpec
	Handoff    *nervv1.HandoffSnapshot
	McpBaseURL string
}

// AgentRunner 为 M4（runtime-mcp）独占双谓词投递状态机、MCP 工具面路由与 60s draft_wait 的端口。
// 端口分类：inproc + submit + consume。
type AgentRunner interface {
	EffectAuthority
	StartAgent(ctx context.Context, key *nervv1.OpKey, spec AgentStartSpec) (*nervv1.Agent, *nervv1.OpResult, error)
	// EnqueueEvent 将可重放事件与输入位点同事务落入本机 local-state.db runtime_inbox。
	EnqueueEvent(ctx context.Context, agentID string, frame *nervv1.DeliveryFrame) error
	// Park 执行单事务暂存确认与判空；无待件切 ARMED 并复用唯一 wait_generation。
	Park(ctx context.Context, agentID string, req ParkRequest) (ParkResult, error)
	// HandleDriverFact 消费 M5 发射的纯客观事实事件，驱动双谓词与 SUBMITTING/RECONCILING/BLOCKED 状态迁移。
	HandleDriverFact(ctx context.Context, agentID string, fact DriverFact) error
	CancelTurn(ctx context.Context, key *nervv1.OpKey, agentID string, turnID TurnID) (*nervv1.OpResult, error)
	Steer(ctx context.Context, key *nervv1.OpKey, agentID string, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error)
	// UpdateDraft 处理按键驱动的 draft_wait 避让（自首个被挡待件起 60 秒非续期硬上限）。
	UpdateDraft(ctx context.Context, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error)
	Explain(ctx context.Context, agentID string) (*nervv1.AgentExplanation, error)
}

// Supervisor 是节点侧 M4 生命周期监督与跨进程控制事件消费者。
// 经 ControlBus 消费来自 Hub 的 card.decided / EmergencyStop / Fire，并在 local-state.db 同事务落盘 DISPATCHING 与 STOP 停止锁。
// 端口分类：inproc + consume。
type Supervisor interface {
	// ReconcileOnStartup 启动时扫描全部未终结实例与未决原生请求，先经 holder 续传事实再决定是否唤醒。
	ReconcileOnStartup(ctx context.Context) error
	// HandleCardDecided 消费跨进程 card.decided，本地落盘 DISPATCHING 后调 M5 回送并上报 card.result。
	HandleCardDecided(ctx context.Context, ev *nervv1.CardDecidedEvent) error
	// HandleEmergencyStop 同事务推进 stop_epoch、压制 desired_state 并清理受管进程组。
	HandleEmergencyStop(ctx context.Context, ev *nervv1.EmergencyStopIssuedEvent) (*nervv1.EmergencyStopResponse, error)
	// HandleTriggerFire 按 FireKey 派生确定性执行 OpKey 响应权威触发决定。
	HandleTriggerFire(ctx context.Context, ev *nervv1.TriggerFiredEvent) (*nervv1.OpResult, error)
}
