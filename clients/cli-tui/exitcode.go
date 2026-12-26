// Package clitui 实现 nervctl 统一命令行客户端与管道自适应输出，仅消费 Headless ConnectRPC 契约。
package clitui

import (
	"errors"
	"fmt"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// Doc 04 §1.5 确定性退出码常量表。
const (
	ExitOK                       = 0
	ExitInvalidArgument          = 2
	ExitNotFound                 = 3
	ExitPreconditionFailed       = 4
	ExitSovereignSignoffRequired = 5
	ExitPolicyDenied             = 6
	ExitIdempotencyConflict      = 7
	ExitRecoveryRequired         = 8
	ExitLocalQueued              = 9
	ExitUnknown                  = 10
)

// CLIError 表示绑定确定性退出码与结构化 JSON 错误负载的 CLI 错误。
type CLIError struct {
	Code      int    `json:"-"`
	Kind      string `json:"kind"`
	Message   string `json:"message"`
	Hint      string `json:"hint,omitempty"`
	ActionRef string `json:"action_ref,omitempty"`
}

func (e *CLIError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Kind, e.Message)
}

type errorEnvelope struct {
	Error *CLIError `json:"error"`
}

// NewCLIError 构造确定性 CLIError。
func NewCLIError(code int, kind, message, hint, actionRef string) *CLIError {
	return &CLIError{
		Code:      code,
		Kind:      kind,
		Message:   message,
		Hint:      hint,
		ActionRef: actionRef,
	}
}

// FormatOpKey 将 OpKey 格式化为人类与脚本统一的查账引用。
func FormatOpKey(k *nervv1.OpKey) string {
	if k == nil {
		return ""
	}
	return fmt.Sprintf("%s/%s/%s/%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

// CheckOpResult 检查副作用 RPC 返回的唯一三态 OpResult；ACCEPTED 返回 nil，其余映射确定性退出码。
func CheckOpResult(res *nervv1.OpResult) *CLIError {
	if res == nil {
		return NewCLIError(ExitUnknown, "unknown", "服务端未返回 OpResult", "请使用 nervctl operation get 核查操作结果，严禁静默盲重试", "")
	}
	switch res.GetStatus() {
	case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
		return nil
	case nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN:
		ref := FormatOpKey(res.GetKey())
		msg := res.GetReason()
		if msg == "" {
			msg = "操作跨越故障边界结果未明（OUTCOME_STATUS_UNKNOWN）"
		}
		return NewCLIError(ExitUnknown, "unknown", msg, "严禁静默盲重试，请先执行 nervctl operation get 核查结果", ref)
	case nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:
		return ErrorFromProtoCode(res.GetErrorCode(), res.GetReason(), FormatOpKey(res.GetKey()))
	default:
		return NewCLIError(ExitUnknown, "unknown", "未知的 OpResult 状态", "请使用 nervctl operation get 核查", FormatOpKey(res.GetKey()))
	}
}

// ErrorFromProtoCode 将附录 A 规范 ErrorCode 映射到 Doc 04 §1.5 确定性退出码。
func ErrorFromProtoCode(code nervv1.ErrorCode, reason, actionRef string) *CLIError {
	msg := reason
	if msg == "" {
		msg = code.String()
	}
	switch code {
	case nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE,
		nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE:
		return NewCLIError(ExitInvalidArgument, "unsupported_feature", msg, "请检查目标端点能力（nervctl api schema --json）或升级版本", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
		nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF,
		nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", msg, "请核对命令参数、规范 URI 或轮次号", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
		nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE:
		return NewCLIError(ExitNotFound, "not_found", msg, "请确认目标资源 ID 或 URI 存在且当前主体有可见权限", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED,
		nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED,
		nervv1.ErrorCode_ERROR_CODE_QUORUM_SHORTFALL,
		nervv1.ErrorCode_ERROR_CODE_EARLY_REVEAL_DENIED,
		nervv1.ErrorCode_ERROR_CODE_FLOOR_NOT_HELD,
		nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE,
		nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
		nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
		nervv1.ErrorCode_ERROR_CODE_HOME_MOVED,
		nervv1.ErrorCode_ERROR_CODE_PROJECTION_LAGGING,
		nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED:
		return NewCLIError(ExitPreconditionFailed, "precondition_failed", msg, "前置条件冲突或目标处于阻塞/避让期，请刷新状态后重试（不提供 --force 绕过）", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED:
		return NewCLIError(ExitSovereignSignoffRequired, "sovereign_signoff_required", msg, "请在已绑定的独立可信确认端核对短码与 action_digest 后完成主权签字", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		nervv1.ErrorCode_ERROR_CODE_DLP_BLOCKED,
		nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION:
		return NewCLIError(ExitPolicyDenied, "policy_denied", msg, "触发策略拦截，请检查 ACL、Delegation 或 Owner Profile 配置", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW:
		return NewCLIError(ExitPolicyDenied, "budget_exceeded", msg, "已触发配额、存储或预算硬顶限制", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT:
		return NewCLIError(ExitIdempotencyConflict, "idempotency_conflict", msg, "相同 OpKey 对应的意图摘要不一致，请使用新 op_id 或检查原请求", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED:
		return NewCLIError(ExitRecoveryRequired, "recovery_required", msg, "检测到存储异常或摘要分叉，副作用已冻结，请执行人工恢复流程", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_LOCAL_STATE_LOST:
		return NewCLIError(ExitRecoveryRequired, "local_state_lost", msg, "本地状态库损坏或丢失，请按恢复文档重建节点状态", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_LOCAL_QUEUED:
		return NewCLIError(ExitLocalQueued, "local_queued", msg, "意图已落入本机 Outbox 等待定序回执，请使用 nervctl operation get 追踪", actionRef)

	case nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
		nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE:
		return NewCLIError(ExitUnknown, "unknown", msg, "结果未明或 Home 暂不可达，请先用 nervctl operation get 核查，严禁静默盲重试", actionRef)

	default:
		return NewCLIError(ExitUnknown, "unknown", msg, "请检查操作回执或服务端日志", actionRef)
	}
}

// ErrorFromRPC 将 ConnectRPC 调用错误映射为确定性 CLIError。
func ErrorFromRPC(err error, actionRef string) *CLIError {
	if err == nil {
		return nil
	}
	var cliErr *CLIError
	if errors.As(err, &cliErr) {
		return cliErr
	}
	var connErr *connect.Error
	if errors.As(err, &connErr) {
		msg := connErr.Message()
		if msg == "" {
			msg = connErr.Error()
		}
		switch connErr.Code() {
		case connect.CodeInvalidArgument, connect.CodeOutOfRange:
			return NewCLIError(ExitInvalidArgument, "invalid_argument", msg, "请检查请求参数", actionRef)
		case connect.CodeUnimplemented:
			return NewCLIError(ExitInvalidArgument, "unsupported_feature", msg, "目标服务端未实现该特性", actionRef)
		case connect.CodeNotFound:
			return NewCLIError(ExitNotFound, "not_found", msg, "目标资源不存在", actionRef)
		case connect.CodeFailedPrecondition, connect.CodeAborted, connect.CodeAlreadyExists:
			return NewCLIError(ExitPreconditionFailed, "precondition_failed", msg, "前置条件不满足或资源版本冲突", actionRef)
		case connect.CodePermissionDenied, connect.CodeUnauthenticated:
			return NewCLIError(ExitPolicyDenied, "policy_denied", msg, "权限不足或认证失败", actionRef)
		case connect.CodeResourceExhausted:
			return NewCLIError(ExitPolicyDenied, "budget_exceeded", msg, "配额、速率或预算超限", actionRef)
		case connect.CodeDataLoss:
			return NewCLIError(ExitRecoveryRequired, "recovery_required", msg, "底层存储损坏，需人工恢复", actionRef)
		default:
			return NewCLIError(ExitUnknown, "unknown", msg, "网络或服务端结果未明，请用 nervctl operation get 核查", actionRef)
		}
	}
	return NewCLIError(ExitUnknown, "unknown", err.Error(), "连接异常或结果未明，请检查 endpoint 与操作状态", actionRef)
}
