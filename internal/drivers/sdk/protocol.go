// Package sdk 提供 nerv Worker SDK 与基于真实受管子进程（经 nerv-holder 托管）的参考 HarnessDriver 实现。
// 既服务自定义 Worker 开发者（Go/TS/Py），也为 Wave 0 skeleton-e2e 与混沌测试提供 100% 确定性的真实进程靶机。
package sdk

import (
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// DownMsg 表示驱动经 holder 上行写入 Worker stdin 的标准 NDJSON 指令帧。
type DownMsg struct {
	Type            string `json:"type"`
	InstanceID      string `json:"instance_id,omitempty"`
	RunEpoch        uint64 `json:"run_epoch,omitempty"`
	WorkDir         string `json:"work_dir,omitempty"`
	PermissionMode  string `json:"permission_mode,omitempty"`
	Model           string `json:"model,omitempty"`
	Effort          string `json:"effort,omitempty"`
	ResumeSessionID string `json:"resume_session_id,omitempty"`
	HandoffID       string `json:"handoff_id,omitempty"`
	HandoffNotes    string `json:"handoff_notes,omitempty"`
	McpEndpointURL  string `json:"mcp_endpoint_url,omitempty"`
	TurnID          string `json:"turn_id,omitempty"`
	DeliveryID      string `json:"delivery_id,omitempty"`
	AuthorityClass  string `json:"authority_class,omitempty"`
	From            string `json:"from,omitempty"`
	Payload         string `json:"payload,omitempty"`
	NativeRequestID string `json:"native_request_id,omitempty"`
	OptionID        string `json:"option_id,omitempty"`
	Scope           string `json:"scope,omitempty"`
	Reason          string `json:"reason,omitempty"`
	AnswerText      string `json:"answer_text,omitempty"`
}

// WirePermissionOption 描述 Worker 发起原生权限回调时的结构化选项。
type WirePermissionOption struct {
	OptionID string `json:"option_id"`
	Label    string `json:"label"`
	// once | persistent_session | persistent_workspace | persistent_global | deny | unknown
	Scope string `json:"scope"`
}

// UpMsg 表示 Worker 写向 stdout（由 holder 帧对齐环形日志采集）的标准 NDJSON 事件帧。
type UpMsg struct {
	Type            string                 `json:"type"`
	SessionID       string                 `json:"session_id,omitempty"`
	TurnID          string                 `json:"turn_id,omitempty"`
	CloseReason     string                 `json:"close_reason,omitempty"`
	Output          string                 `json:"output,omitempty"`
	NativeRequestID string                 `json:"native_request_id,omitempty"`
	RequestKind     string                 `json:"request_kind,omitempty"`
	Summary         string                 `json:"summary,omitempty"`
	RawPayload      string                 `json:"raw_payload,omitempty"`
	Options         []WirePermissionOption `json:"options,omitempty"`
	Accepted        bool                   `json:"accepted,omitempty"`
	Reason          string                 `json:"reason,omitempty"`
	ChunkKind       string                 `json:"chunk_kind,omitempty"`
	ChunkPayload    string                 `json:"chunk_payload,omitempty"`
	ActivityTitle   string                 `json:"activity_title,omitempty"`
	ActivitySummary string                 `json:"activity_summary,omitempty"`
	ActivityStatus  string                 `json:"activity_status,omitempty"`
}

func mapWireScope(s string) (nervv1.PermissionOptionScope, bool) {
	switch s {
	case "once":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE, false
	case "persistent_session":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION, true
	case "persistent_workspace":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE, true
	case "persistent_global":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL, true
	case "deny":
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY, false
	default:
		return nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNKNOWN, true
	}
}

func mapWireCloseReason(r string) nervv1.TurnCloseReason {
	switch r {
	case "completed":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
	case "awaiting_human":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN
	case "truncated":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED
	case "aborted":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	case "limit_reached":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED
	case "context_overflow":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CONTEXT_OVERFLOW
	case "crashed":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
	default:
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}
