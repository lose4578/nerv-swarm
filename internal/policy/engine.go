// Package policy 是 nerv 平台 M2（auth-policy）零存储纯策略状态机的顶层导出包。
// 严格遵守架构红线：零 SQLite/localstore/NATS/磁盘/网络 I/O，所有状态均通过不可变 spi.PolicyStateSnapshot 进出。
package policy

import (
	"crypto/ed25519"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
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

// 导出类型别名，供 internal/app 组合根与 Wave 3 能力证明扩展直接装配 M2 组件，无需跨子包拼装。
type (
	Engine                = evaluator.Engine
	Config                = evaluator.Config
	ProfileLoader         = profile.Loader
	BudgetGuard           = dlp.Guard
	BudgetConfig          = dlp.BudgetConfig
	BudgetRule            = dlp.BudgetRule
	DLPScanner            = dlp.Scanner
	DLPScanResult         = dlp.ScanResult
	PresenceConfig        = presence.Config
	DynamicRegistry       = presence.DynamicRegistry
	EnrolledDevice        = presence.EnrolledDevice
	WebAuthnCredential    = presence.WebAuthnCredential
	ProofVerifier         = presence.ProofVerifier
	ProofVerifierFunc     = presence.ProofVerifierFunc
	ProofVerifierRegistry = presence.ProofVerifierRegistry
	ProofVerifyRequest    = presence.ProofVerifyRequest
	RootCapKey            = presence.RootCapKey
	CapScope              = presence.CapScope
	CapBlock              = presence.CapBlock
	AttenuatedCapToken    = presence.AttenuatedCapToken
	AttenuatedCapVerifier = presence.AttenuatedCapVerifier
	InboxConfig           = inbox.Config
	HubMode               = inbox.HubMode
	ProposalConfig        = proposal.Config
	GovernanceRule        = proposal.GovernanceRule
	RevokeConfig          = revoke.Config
	AgentLaunchSpec       = profile.AgentLaunchSpec
)

const (
	HubModePersonal             = inbox.HubModePersonal
	HubModeShared               = inbox.HubModeShared
	ProofKindAttenuatedCapV1    = presence.ProofKindAttenuatedCapV1
	ProofKindEd25519GrantV1     = presence.ProofKindEd25519GrantV1
	ProofKindMTLSSignedIntentV1 = presence.ProofKindMTLSSignedIntentV1
	ProofKindSpiffeJWTV1        = presence.ProofKindSpiffeJWTV1
)

// NewDynamicRegistry 创建纯内存、零存储的在线设备与 WebAuthn 凭证热更新注册表。
func NewDynamicRegistry() *DynamicRegistry {
	return presence.NewDynamicRegistry()
}

// IsTrustedWebAuthnOrigin 校验 WebAuthn origin 是否为公信非 localhost HTTPS 源。
func IsTrustedWebAuthnOrigin(origin string) bool {
	return presence.IsTrustedWebAuthnOrigin(origin)
}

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

// NewProofVerifierRegistry 创建 Wave 3 可插拔能力证明注册表（内置 nerv.attenuated_cap.v1，未知类型默认 fail-closed）。
func NewProofVerifierRegistry(rootKeys map[string]RootCapKey) *ProofVerifierRegistry {
	return presence.NewProofVerifierRegistry(rootKeys)
}

// NewAttenuatedCapVerifier 创建内置 Ed25519 多跳衰减能力证明校验器。
func NewAttenuatedCapVerifier(rootKeys map[string]RootCapKey) *AttenuatedCapVerifier {
	return presence.NewAttenuatedCapVerifier(rootKeys)
}

// IssueAttenuatedCap 使用权威根私钥签发第 0 跳根能力令牌。
func IssueAttenuatedCap(keyID string, rootPriv ed25519.PrivateKey, scope CapScope, nextPub ed25519.PublicKey) (*AttenuatedCapToken, error) {
	return presence.IssueAttenuatedCap(keyID, rootPriv, scope, nextPub)
}

// AttenuateCap 在不持有根私钥的情况下离线追加单向收窄的衰减块。
func AttenuateCap(parent *AttenuatedCapToken, prevHolderPriv ed25519.PrivateKey, narrowedScope CapScope, nextPub ed25519.PublicKey) (*AttenuatedCapToken, error) {
	return presence.AttenuateCap(parent, prevHolderPriv, narrowedScope, nextPub)
}

// BindAttenuatedCapToEnvelope 使用链尾持有人私钥将能力令牌密码学绑定到目标信封，编码为 proof_bytes。
func BindAttenuatedCapToEnvelope(token *AttenuatedCapToken, tailHolderPriv ed25519.PrivateKey, env *nervv1.CanonicalEnvelope) ([]byte, error) {
	return presence.BindAttenuatedCapToEnvelope(token, tailHolderPriv, env)
}

// CanonicalStreamDescriptor 返回用于能力证明边界匹配的稳定流描述符。
func CanonicalStreamDescriptor(sk *nervv1.StreamKey) string {
	return presence.CanonicalStreamDescriptor(sk)
}

// ResolveEnvelopeProofKind 将冻结的 CanonicalEnvelope.proof_kind 枚举与 proof_bytes 自描述头解析为注册表键。
func ResolveEnvelopeProofKind(enumKind nervv1.ProofKind, proofBytes []byte) (string, error) {
	return presence.ResolveEnvelopeProofKind(enumKind, proofBytes)
}

// FindProposalForCard 按密码学 action_digest 绑定查找指定 sovereign_signoff 卡片对应的多签提案。
func FindProposalForCard(snapshot *spi.PolicyStateSnapshot, card *nervv1.PendingConfirmationCard) (*nervv1.ProposalChange, bool) {
	return proposal.FindProposalForCard(snapshot, card)
}

// SignerCardIDForProposal 查找指定提案下归属某签字人的 sovereign_signoff 卡片 ID（供 G-27 my_card_ids 使用）。
func SignerCardIDForProposal(snapshot *spi.PolicyStateSnapshot, changeID, signerOwner string) (string, bool) {
	return proposal.SignerCardIDForProposal(snapshot, changeID, signerOwner)
}

// ResolveProposalRule 按统一 M2 治理规则解析 4 类受治理资源的法定签字人集合与 K-of-N 阈值（S2-P1-02）。
func ResolveProposalRule(
	cfg ProposalConfig,
	snapshot *spi.PolicyStateSnapshot,
	kind nervv1.GovernedResourceKind,
	resourceKey string,
	typedDelta []byte,
	proposerOwner string,
) (GovernanceRule, bool, error) {
	return proposal.ResolveRuleForProposal(cfg, snapshot, kind, resourceKey, typedDelta, proposerOwner)
}

// CheckProposalQuorum 按统一 M2 治理规则核验多签提案是否满足法定票数（S2-P1-01/02）。
func CheckProposalQuorum(cfg ProposalConfig, snapshot *spi.PolicyStateSnapshot, prop *nervv1.ProposalChange, signedBy []string) bool {
	return proposal.QuorumMet(cfg, snapshot, prop, signedBy)
}

// CanWithdrawProposal 核验调用主体是否具备撤回多签提案的资格（S2-P1-02）。
func CanWithdrawProposal(cfg ProposalConfig, prop *nervv1.ProposalChange, principal *nervv1.Principal) bool {
	return proposal.CanWithdrawProposal(cfg, prop, principal)
}

// ComputeEffectivePlanDigest 基于完整 EffectiveLaunchPlan 计算 32 字节确定性摘要（S2-P1-06）。
func ComputeEffectivePlanDigest(plan *spi.EffectiveLaunchPlan) []byte {
	return profile.ComputeEffectivePlanDigest(plan)
}

// ComputeAgentLaunchPlanDigest 合并完整 EffectiveLaunchPlan 与单次启动上下文计算 32 字节确定性摘要（S2-P1-06）。
func ComputeAgentLaunchPlanDigest(plan *spi.EffectiveLaunchPlan, spec AgentLaunchSpec) []byte {
	return profile.ComputeAgentLaunchPlanDigest(plan, spec)
}
