package mcp

import (
	"context"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// SwarmNodeInfo 描述集群中单个节点的状态与已探测 Harness/Model/Effort 能力摘要，供 Gatekeeper 编排决策。
type SwarmNodeInfo struct {
	NodeID    string                              `json:"node_id"`
	Hostname  string                              `json:"hostname,omitempty"`
	OS        string                              `json:"os,omitempty"`
	Arch      string                              `json:"arch,omitempty"`
	State     string                              `json:"state"`
	Online    bool                                `json:"online"`
	Harnesses []string                            `json:"harnesses,omitempty"`
	Models    []*nervv1alpha1.HarnessModelCatalog `json:"models,omitempty"`
}

// PendingCardBrief 描述关联 Swarm 成员的未决审批卡精简视图，供 swarm_ctl(status/list) 直出阻塞态。
type PendingCardBrief struct {
	CardID     string `json:"card_id"`
	Kind       string `json:"kind"`
	AgentID    string `json:"agent_id,omitempty"`
	InstanceID string `json:"instance_id,omitempty"`
	ActionType string `json:"action_type,omitempty"`
	Summary    string `json:"summary,omitempty"`
	ShortCode  string `json:"short_code,omitempty"`
}

// SwarmWorkerStartRequest 描述 Gatekeeper swarm_ctl(add) 的跨节点声明式拉起参数。
type SwarmWorkerStartRequest struct {
	OpKey          *nervv1.OpKey
	Caller         *nervv1.Principal
	SwarmID        string
	NodeID         string
	Name           string
	Role           string
	Harness        string
	Model          string
	Effort         string
	WorkDir        string
	Workspace      string // 工作区隔离模式："inherit" | "worktree" | "share"
	PermissionMode nervv1alpha1.PermissionMode
	Template       string
	Brief          string
}

// SwarmWorkerControlRequest 描述 Gatekeeper swarm_ctl 对指定成员发起的跨节点管控请求。
type SwarmWorkerControlRequest struct {
	OpKey     *nervv1.OpKey
	Caller    *nervv1.Principal
	SwarmID   string
	Target    string // 成员 agent_id 或 name
	Action    nervv1.AgentControlAction
	TurnID    string
	SteerBody string
}

// SwarmController 为组合根向 M4 MCP Pool 注入的跨节点编排回调接口（严守 M4 零跨层导入）。
type SwarmController interface {
	ListNodes(ctx context.Context, caller *nervv1.Principal) ([]SwarmNodeInfo, error)
	ListMembers(ctx context.Context, caller *nervv1.Principal, swarmID string) ([]*nervv1.Agent, error)
	StartWorker(ctx context.Context, req SwarmWorkerStartRequest) (*nervv1.Agent, *nervv1.OpResult, error)
	ControlWorker(ctx context.Context, req SwarmWorkerControlRequest) (*nervv1.Agent, *nervv1.OpResult, error)
}

func parsePermissionModeArg(raw string) (nervv1alpha1.PermissionMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "unspecified":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, nil
	case "read_only":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, nil
	case "ask":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, nil
	case "auto_workspace":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, nil
	case "full_auto":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, nil
	default:
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"非法 swarm_ctl.permission_mode=%q",
			raw,
		)
	}
}
