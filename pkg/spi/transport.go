package spi

import (
	"context"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// AuthorityStreamConfig 声明权威 JetStream 流的防裁切配置不变量（Doc 01 §3.1）。
// 实现方必须拒绝违反 DenyDelete / DenyPurge / No MaxAge / No Rollup / DiscardNew / SyncAlways 的配置。
type AuthorityStreamConfig struct {
	StreamKey     *nervv1.StreamKey
	Subjects      []string
	MaxBytes      int64
	DenyDelete    bool // 必须为 true
	DenyPurge     bool // 必须为 true
	AllowRollup   bool // 必须为 false
	DiscardNew    bool // 满盘停写返 STORAGE_FULL_DISCARD_NEW，严禁 DiscardOld
	SyncAlways    bool // 默认为 true（Pre-Wave-0 实证 NATS 2.12.15 无可观测 fsync 水位）
	PrivateEscrow bool // 仅 blind_round Home 私有托管流为 true，严禁 Export/Mirror/节点订阅
}

// ValidateAuthorityStreamConfig 校验权威流配置不变量，发现任何削弱历史的设置立即报错。
func ValidateAuthorityStreamConfig(cfg AuthorityStreamConfig) error {
	if cfg.StreamKey == nil || cfg.StreamKey.GetAuthorityId() == "" || cfg.StreamKey.GetHomeEpoch() == 0 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "权威流配置缺少合法 StreamKey")
	}
	if !cfg.DenyDelete || !cfg.DenyPurge || cfg.AllowRollup || !cfg.DiscardNew || !cfg.SyncAlways {
		return NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "权威流必须启用 DenyDelete/DenyPurge/DiscardNew/SyncAlways 且禁用 AllowRollup")
	}
	return nil
}

// AuthorityLog 专为 Home 单写定序器提供条件追加、读取与流尾核查端口。
// 端口分类：inproc / submit（仅 Home 定序器身份拥有流 subject 发布 ACL）。
type AuthorityLog interface {
	// EnsureStream 按防裁切不变量创建或校验权威流。
	EnsureStream(ctx context.Context, cfg AuthorityStreamConfig) error
	// Append 携带 Nats-Expected-Last-Sequence 条件追加已决事件；失配返回 EXPECTED_SEQ_MISMATCH。
	Append(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error)
	// Read 顺序读取 afterSeq 之后的已决事件，用于权威折叠恢复与只读投影。
	Read(ctx context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error)
	// ReadBySeqs 按精确序号集合随机拉取已决事件。
	ReadBySeqs(ctx context.Context, stream *nervv1.StreamKey, seqs []uint64) ([]*nervv1.CanonicalEnvelope, error)
	// Tail 返回流尾最新 (StreamKey, seq, event_digest)，用于启动前缀防分叉核验。
	Tail(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error)
}

// AtomicBatchAuthorityLog 是可选的原子批量追加扩展端口。
// 凡业务不变量要求原子同生效的决定，优先编码为单条权威事件（如 MessagePostedEvent.fanout_decision）；
// 若确需多事件原子生效，仅当底层日志实现本接口提供全成/全败原子语义时方可批量提交，严禁静默拆分为多次非原子 Append。
// 端口分类：inproc / submit。
type AtomicBatchAuthorityLog interface {
	AuthorityLog
	AppendBatch(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, envs []*nervv1.CanonicalEnvelope) ([]*nervv1.EventRef, error)
}

// KVEntry 表示 KVStore 单条带修订号的键值记录。
type KVEntry struct {
	Bucket    string
	Key       string
	Value     []byte
	Revision  uint64
	UpdatedAt time.Time
}

// KVWatchEvent 表示 KVStore 键值变更通知。
type KVWatchEvent struct {
	Entry   KVEntry
	Deleted bool
}

// KVStore 通用带版本 CAS 键值存储端口（由 M1 基于 JetStream KV 实现，也可由 localstore 适配）。
// 承载每客户端 seen、grant_epoch、节点登记与 Wave 2 UserPreferenceDoc，使 M6 严格零本地存储。
// 端口分类：inproc / submit。
type KVStore interface {
	Get(ctx context.Context, bucket, key string) (KVEntry, error)
	Create(ctx context.Context, bucket, key string, value []byte) (uint64, error)
	Update(ctx context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error)
	Put(ctx context.Context, bucket, key string, value []byte) (uint64, error)
	Delete(ctx context.Context, bucket, key string, expectedRev uint64) error
	Watch(ctx context.Context, bucket, keyPattern string) (<-chan KVWatchEvent, error)
}

// ControlMessage 表示经跨进程认证控制总线收到的单条消息。
type ControlMessage struct {
	Subject      string
	Envelope     *nervv1.CanonicalEnvelope
	SignedIntent *nervv1.SignedIntent
	ReceivedAt   time.Time
}

// ControlSubscription 表示 per-node subject 过滤持久消费者句柄。
type ControlSubscription interface {
	Events() <-chan ControlMessage
	Ack(ctx context.Context, msg ControlMessage) error
	Close() error
}

// ControlBus 显式跨进程认证控制总线。
// 承接客户端->Home 无流 ingress 提交，以及 Hub<->Node 之间的 card.open/card.decided/card.result/STOP/Fire。
// 端口分类：submit + consume。
type ControlBus interface {
	// Submit 向不绑定流的 ingress subject 提交不可变签名意图并等待权威 OpResult。
	Submit(ctx context.Context, ingressSubject string, intent *nervv1.SignedIntent) (*nervv1.OpResult, error)
	// PublishControl 发布已决跨进程控制事件（仅受权组件可调用）。
	PublishControl(ctx context.Context, subject string, env *nervv1.CanonicalEnvelope) error
	// SubscribeControl 以 per-node subject 过滤持久消费者订阅定向控制事件。
	SubscribeControl(ctx context.Context, consumerName, subjectFilter string) (ControlSubscription, error)
}

// PeerTransfer 同主权 P2P 直传端口（Artifact CAS 与 git bundle）。
// 所有监听端强制核验 Hub 签发的短期 NodeAdmissionCred 与 node_state_epoch，封堵 autogroup:self 旁路。
// 端口分类：submit + consume。
type PeerTransfer interface {
	VerifyAdmission(ctx context.Context, cred *nervv1.NodeAdmissionCred, observedStateEpoch uint64) error
	FetchArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string) ([]byte, error)
	PushArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string, data []byte) error
	FetchGitBundle(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, binding *nervv1.WorkspaceBinding) ([]byte, error)
}

// MeshTransport 为 M1（mesh-transport）的顶层传输与组网门面。
// 端口分类：inproc + submit + consume。
type MeshTransport interface {
	Start(ctx context.Context) error
	Close(ctx context.Context) error
	LocalNode(ctx context.Context) (*nervv1.Node, error)
	AuthorityLog() AuthorityLog
	KVStore() KVStore
	ControlBus() ControlBus
	PeerTransfer() PeerTransfer
	SendBeacon(ctx context.Context, beacon *nervv1.NodeBeacon) error
	WatchBeacons(ctx context.Context) (<-chan *nervv1.NodeBeacon, error)
	// DisconnectPeerSessions 供撤权清理执行：推送 Account Claims 更新并立即断开旧代对端会话。
	DisconnectPeerSessions(ctx context.Context, peerOwnerID string, deniedAuthEpoch uint64) (*nervv1.CleanupPointReceipt, error)
}
