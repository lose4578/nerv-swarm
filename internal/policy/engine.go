// Package policy 是 nerv 平台 M2（auth-policy）零存储纯策略状态机的顶层导出包。
// 严格遵守架构红线：零 SQLite/localstore/NATS/磁盘/网络 I/O，所有状态均通过不可变 spi.PolicyStateSnapshot 进出。
package policy

import (
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/internal/policy/dlp"
	"github.com/nerv-project/nerv/internal/policy/evaluator"
	"github.com/nerv-project/nerv/internal/policy/inbox"
	"github.com/nerv-project/nerv/internal/policy/presence"
	"github.com/nerv-project/nerv/internal/policy/profile"
	"github.com/nerv-project/nerv/internal/policy/proposal"
	"github.com/nerv-project/nerv/internal/policy/revoke"
)

// 编译期 SPI 契约断言，确保导出实现 100% 满足 pkg/spi 定义。
var (
	_ spi.PolicyEngine  = (*Engine)(nil)
	_ spi.ProfileLoader = (*ProfileLoader)(nil)
	_ spi.BudgetGuard   = (*BudgetGuard)(nil)
)

// 导出类型别名，供 internal/app 组合根直接装配 M2 组件，无需跨子包拼装。
type (
	Engine              = evaluator.Engine
	Config              = evaluator.Config
	ProfileLoader       = profile.Loader
	BudgetGuard         = dlp.Guard
	BudgetConfig        = dlp.BudgetConfig
	BudgetRule          = dlp.BudgetRule
	DLPScanner          = dlp.Scanner
	DLPScanResult       = dlp.ScanResult
	PresenceConfig      = presence.Config
	EnrolledDevice      = presence.EnrolledDevice
	WebAuthnCredential  = presence.WebAuthnCredential
	InboxConfig         = inbox.Config
	HubMode             = inbox.HubMode
	ProposalConfig      = proposal.Config
	GovernanceRule      = proposal.GovernanceRule
	RevokeConfig        = revoke.Config
)

const (
	HubModePersonal = inbox.HubModePersonal
	HubModeShared   = inbox.HubModeShared
)

// NewEngine 创建零存储纯函数 spi.PolicyEngine（供 internal/app 组合根装配注入 M3/M6）。
func NewEngine(cfg Config) *Engine {
	return evaluator.New(cfg)
}

// NewProfileLoader 创建零磁盘 I/O 的 Owner Profile 白名单与仓库 nerv.toml 供应链防注入校验器。
func NewProfileLoader() *ProfileLoader {
	return profile.NewLoader()
}

// NewBudgetGuard 创建纯内存虚拟 Key / Token / 回合预算护栏（spi.BudgetGuard）。
func NewBudgetGuard(cfg BudgetConfig) *BudgetGuard {
	return dlp.NewBudgetGuard(cfg)
}

// NewDLPScanner 创建出站密文/凭据防外泄扫描器与本机路径虚拟化器。
func NewDLPScanner(workspaceRoots ...string) *DLPScanner {
	return dlp.NewScanner(workspaceRoots...)
}

// CloneSnapshot 深拷贝不可变策略快照。
func CloneSnapshot(s *spi.PolicyStateSnapshot) *spi.PolicyStateSnapshot {
	return evaluator.CloneSnapshot(s)
}
