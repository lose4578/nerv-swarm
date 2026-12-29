package spi

import (
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// PolicyStateSnapshot 是由 M3 Home 定序器在内存中维护并传递给 M2 纯函数的不可变权威折叠快照。
// M2 严禁直接访问 SQLite / localstore 或发起任何网络 I/O（零存储纯状态机，T-1 定案）。
type PolicyStateSnapshot struct {
	AuthorityID    string
	PolicyRev      uint64
	GovernanceRev  uint64
	SignerSetRev   uint64
	MembershipRev  uint64
	LocalTrustOnly bool
	// 按 peer_owner_id 索引的 (authority_id, peer_owner_id) 撤权配对代次。
	PeerAuthEpochs map[string]uint64
	Nodes          map[string]*nervv1.Node
	Delegations    map[string]*nervv1.Delegation
	Cards          map[string]*nervv1.PendingConfirmationCard
	Proposals      map[string]*nervv1.ProposalChange
	Swarms         map[string]*nervv1.Swarm
	Agents         map[string]*nervv1.Agent
}

// PolicyDecision 是 PolicyEngine.Evaluate 的纯判定输出。
type PolicyDecision struct {
	Allowed          bool
	ErrorCode        nervv1.ErrorCode
	Reason           string
	RequireCard      bool
	RequiredPresence nervv1.PresenceTier
	MatchedRules     []string
}

// DecideOutcome 是 M2 纯状态机 Decide(snapshot, intent) 的确定性输出。
// 原子性约束：同一业务裁决中必须原子同生效的状态变化（如消息+扇出预算、提案 READY->COMMITTED）
// 应优先编码为单条权威事件（len(Events)==1）；若返回多条事件，宿主定序器仅可通过 AtomicBatchAuthorityLog 原子提交，
// 严禁在无批量原子保证时拆分为多次独立 Append 造成半提交撕裂。
type DecideOutcome struct {
	Events    []*nervv1.CanonicalEnvelope
	Rejected  bool
	ErrorCode nervv1.ErrorCode
	Reason    string
}

// PolicyEngine 是 M2（auth-policy）全域零存储纯状态机端口。
// 覆盖权限求值、Card / Proposal / Delegation / Revocation 全部领域转换与在场证明校验。
// 端口分类：inproc（严格无 I/O、无存储、纯确定性）。
type PolicyEngine interface {
	// Evaluate 基于不可变权威折叠快照做纯函数策略求值。
	Evaluate(snapshot *PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) PolicyDecision
	// Decide 在不可变快照上裁决业务/控制意图，产出待原子追加的已决事件列表或确定性拒绝。
	Decide(snapshot *PolicyStateSnapshot, intent *nervv1.CanonicalEnvelope) DecideOutcome
	// Apply 将单条已决事件确定性折叠进权威快照，用于实时推进与启动重放（绝不触发副作用）。
	Apply(snapshot *PolicyStateSnapshot, decidedEvent *nervv1.CanonicalEnvelope) (*PolicyStateSnapshot, error)
	// VerifyPresence 校验人类物理在场证明是否满足卡片声明的动作下限与挑战绑定。
	VerifyPresence(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) error
}

// PlannedAgentSpec 描述从 Owner Profile 展开冻结后的单个 Agent 启动计划。
type PlannedAgentSpec struct {
	Name       string
	Role       string
	RoleFlags  []string
	Harness    string
	Model      string
	NodeID     string
	McpRole    nervv1.McpEndpointRole
	TrustTier  nervv1.TrustTier
	PromptMode nervv1.PromptMode
	RoleCard   string
}

// EffectiveLaunchPlan 是签字与无人在场执行绑定的冻结展开计划（执行期绝不重读磁盘文件）。
type EffectiveLaunchPlan struct {
	ProfileName         string
	OwnerProfileDigest  string
	RepoConfigDigest    string
	EffectivePlanDigest []byte
	OriginNodes         []string
	TargetNodes         []string
	ResourceOwner       string
	BillingPayer        string
	TrustMode           nervv1.TrustMode
	PromptMode          nervv1.PromptMode
	BaselineRev         uint64
	Agents              []PlannedAgentSpec
}

// ProfileLoader 自 M3 移入 M2 的纯字节 Profile 白名单解析与供应链防注入校验器。
// 强制拒绝仓库级 nerv.toml 中任何提示词文本、模板路径、prompt_mode / role_overrides / prompt_append 或越权字段。
// 端口分类：inproc（调用方负责读取原始字节，校验器本身零磁盘 I/O）。
type ProfileLoader interface {
	LoadAndFreezePlan(ownerProfileBytes, repoConfigBytes []byte, cliNoDefaultPrompt bool) (*EffectiveLaunchPlan, error)
}

// BudgetGuard 在纯内存快照上执行费用硬顶与配额护栏判定。
// 端口分类：inproc。
type BudgetGuard interface {
	CheckBudget(snapshot *PolicyStateSnapshot, swarmID, peerOwnerID string, estimatedCostMicros int64) PolicyDecision
}
