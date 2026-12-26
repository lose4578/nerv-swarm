package localstore

import (
	"errors"
	"fmt"
	"strings"
)

// 结构化哨兵错误，严格对齐 Doc 01/04/05 故障码语义。
var (
	ErrLocalStateLost      = errors.New("LOCAL_STATE_LOST")
	ErrRecoveryRequired    = errors.New("RECOVERY_REQUIRED")
	ErrAdmissionClosed     = errors.New("LOCAL_ADMISSION_CLOSED")
	ErrRevisionConflict    = errors.New("REVISION_CONFLICT")
	ErrKeyExists           = errors.New("KEY_EXISTS")
	ErrNotFound            = errors.New("NOT_FOUND")
	ErrIdempotencyConflict = errors.New("IDEMPOTENCY_CONFLICT")
	ErrStopped             = errors.New("STOPPED")
	ErrOutboxBlocked       = errors.New("OUTBOX_BLOCKED_UNKNOWN")
	ErrMonotonicRegression = errors.New("MONOTONIC_REGRESSION")
	ErrProjectionLagging   = errors.New("PROJECTION_LAGGING")
	ErrProjectionClosed    = errors.New("PROJECTION_CLOSED")
	ErrCheckpointGap       = errors.New("CHECKPOINT_GAP")
	ErrScopeViolation      = errors.New("SCOPE_VIOLATION")
	ErrWatchOverflow       = errors.New("WATCH_OVERFLOW")
)

// DefaultDamagedCategories 列出 local-state.db 损坏或回滚时受影响的不可重建本地状态类别。
var DefaultDamagedCategories = []string{
	"outbox",
	"cursors",
	"stop_lock",
	"native_callbacks",
}

// LocalStateLostError 携带 local-state.db 丢失、损毁或旧备回滚的完整诊断信息。
type LocalStateLostError struct {
	Reason             string
	DamagedCategories  []string
	ExpectedGeneration uint64
	ActualGeneration   uint64
	Hint               string
	RecoveryRequired   bool
	Cause              error
}

func (e *LocalStateLostError) Error() string {
	code := ErrLocalStateLost.Error()
	if e.RecoveryRequired {
		code = ErrLocalStateLost.Error() + "/" + ErrRecoveryRequired.Error()
	}
	return fmt.Sprintf("%s: %s (expected_gen=%d actual_gen=%d damaged=[%s] hint=%s)",
		code, e.Reason, e.ExpectedGeneration, e.ActualGeneration,
		strings.Join(e.DamagedCategories, ","), e.Hint)
}

func (e *LocalStateLostError) Unwrap() []error {
	errs := []error{ErrLocalStateLost}
	if e.RecoveryRequired {
		errs = append(errs, ErrRecoveryRequired)
	}
	if e.Cause != nil {
		errs = append(errs, e.Cause)
	}
	return errs
}
