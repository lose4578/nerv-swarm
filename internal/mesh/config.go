// Package mesh 实现 nerv 的 M1（mesh-transport）模块：
// 嵌入式 NATS JetStream 2.12.15 传输管理器、单写者 AuthorityLog、JetStream KVStore、
// 认证跨进程 ControlBus 与强制 fail-closed 准入校验的 P2P PeerTransfer。
package mesh

import (
	"crypto/ed25519"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// Role 定义嵌入式 M1 传输节点在拓扑中的运行角色。
type Role string

const (
	RoleHub        Role = "hub"
	RoleNode       Role = "node"
	RoleStandalone Role = "standalone"
)

// OwnerAccountConfig 描述同 Hub 多自然人隔离时的单 Owner 独立 NATS Account 配置。
type OwnerAccountConfig struct {
	OwnerID           string
	AccountName       string
	SequencerUser     string
	SequencerPassword string
	ClientUser        string
	ClientPassword    string
	// AllowedAuthorityPrefixes 声明该 Owner 账户允许发布的权威流 subject 前缀（用于重叠启动自检）。
	AllowedAuthorityPrefixes []string
}

// LeafRemoteConfig 描述 Node 侧嵌入式 LeafNode 连接上游 Hub 的远端配置。
type LeafRemoteConfig struct {
	// URL 形如 nats-leaf://[user:pass@]host:port。
	URL string
}

// Config 定义 M1 MeshTransport 的完整初始化参数。
type Config struct {
	Role        Role
	NodeID      string
	OwnerID     string
	AuthorityID string
	Track       nervv1.NodeTrack
	StoreDir    string

	// JetStreamDomain 独立 JetStream 域标识（默认按角色生成 hub_<id> 或 leaf_<id>）。
	JetStreamDomain string
	// HubJetStreamDomain 仅 Node 角色可选：指定上游 Hub 的 JetStream 域，使 Node 的 ControlBus 与 KVStore
	// 经 LeafNode 透明对接 Hub 的共享控制流与 KV 桶（本地 AuthorityLog 仍保留在 Node 本地域）。
	HubJetStreamDomain string
	// HubAuthorityID 仅 Node 角色配合 HubJetStreamDomain 使用，指定 Hub 控制流命名所用的权威 ID（默认回退 AuthorityID）。
	HubAuthorityID string

	// ListenHost / ListenPort 控制嵌入式 NATS 客户端监听地址（ListenPort=0 表示随机空闲端口）。
	ListenHost string
	ListenPort int

	// LeafListenHost / LeafListenPort 仅 Hub 角色使用，>0 或 -1 时开启 LeafNode 服务端监听。
	LeafListenHost string
	LeafListenPort int

	// LeafRemotes 仅 Node 角色使用，指向 Hub 的 LeafNode 地址。
	LeafRemotes []LeafRemoteConfig

	// Socks5ProxyURL 可选 SOCKS5 代理地址（如 l20x-2 userspace-networking 下的 "127.0.0.1:1055"）。
	// 同时作用于 NATS 客户端/Leaf 拨号与 PeerTransfer P2P HTTP 拨号。
	Socks5ProxyURL string

	// TLS 可选 NATS Client 与 LeafNode 传输层 TLS 配置（默认 nil 保持明文兼容）。
	TLS *TLSOptions

	// SyncAlways 硬默认开启（Doc 01 §3.4 & Pre-Wave-0 实证 NATS 2.12.15 无可观测 fsync 水位）。
	// 零值将在构建时强制纠正为 true；仅允许通过 AllowUnsafeDisableSyncAlways 显式关闭（测试基准专用）。
	SyncAlways                 bool
	AllowUnsafeDisableSyncAlways bool

	// ControlStreamPrefix 控制总线 JetStream 持久化主题前缀，默认 "nerv.ctl"。
	ControlStreamPrefix string

	// OwnerAccounts 同 Hub 多自然人账户列表（为空时使用默认单账户 + sequencer/client 用户 ACL）。
	OwnerAccounts []OwnerAccountConfig

	// SequencerUser / SequencerPassword 权威定序器专属 NATS 写身份（拥有流 subject 发布 ACL）。
	SequencerUser     string
	SequencerPassword string
	// ClientUser / ClientPassword 普通客户端/Agent 身份（仅允许发布无流 ingress，严禁直发流 subject）。
	ClientUser     string
	ClientPassword string
	// IngressSubjectPrefix 允许普通客户端发布的无流 ingress subject 前缀（默认 "nerv.<authority>.ingress.>"）。
	IngressSubjectPrefix string

	// PeerListenAddr P2P PeerTransfer HTTP 监听地址（空或 ":0" 自动分配 "127.0.0.1:0"）。
	PeerListenAddr string
	// HubVerifyPubKey 验签 NodeAdmissionCred 所用的 Hub Ed25519 公钥（Hub 模式下可由 HubSignPrivKey 推导）。
	HubVerifyPubKey ed25519.PublicKey
	// HubSignPrivKey Hub 签发 NodeAdmissionCred 所用的 Ed25519 私钥（可选）。
	HubSignPrivKey ed25519.PrivateKey
	// MaxTransferBytes P2P 制品/Git Bundle 单次传输硬上限（默认 64 MiB，使用有界读绝不用 bufio.Scanner）。
	MaxTransferBytes int64
	// RequestTimeout ControlBus Submit 与 PeerTransfer 请求超时（默认 10s）。
	RequestTimeout time.Duration
}

// normalizeAndValidate 补齐安全默认值并执行启动前红线校验（含权威写 Subject 交叠自检）。
func (c *Config) normalizeAndValidate() error {
	if c.Role == "" {
		c.Role = RoleStandalone
	}
	if c.NodeID == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "mesh.Config.NodeID 不能为空")
	}
	if c.OwnerID == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "mesh.Config.OwnerID 不能为空")
	}
	if c.AuthorityID == "" {
		c.AuthorityID = c.NodeID
	}
	if c.StoreDir == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "mesh.Config.StoreDir 不能为空")
	}
	if c.Track == nervv1.NodeTrack_NODE_TRACK_UNSPECIFIED {
		if c.Role == RoleStandalone {
			c.Track = nervv1.NodeTrack_NODE_TRACK_STANDALONE
		} else if c.Role == RoleHub {
			c.Track = nervv1.NodeTrack_NODE_TRACK_TAGGED
		} else {
			c.Track = nervv1.NodeTrack_NODE_TRACK_USER_OWNED
		}
	}
	if c.JetStreamDomain == "" {
		if c.Role == RoleHub {
			c.JetStreamDomain = sanitizeDomain("hub_" + c.AuthorityID)
		} else {
			c.JetStreamDomain = sanitizeDomain("leaf_" + c.NodeID)
		}
	}
	if c.ListenHost == "" {
		c.ListenHost = "127.0.0.1"
	}
	if c.ListenPort == 0 {
		c.ListenPort = -1
	}
	if !c.AllowUnsafeDisableSyncAlways {
		c.SyncAlways = true
	}
	if c.ControlStreamPrefix == "" {
		c.ControlStreamPrefix = "nerv.ctl"
	}
	if c.IngressSubjectPrefix == "" {
		c.IngressSubjectPrefix = "nerv.*.ingress.>"
	}
	if c.SequencerUser == "" {
		c.SequencerUser = "nerv_sequencer"
	}
	if c.SequencerPassword == "" {
		c.SequencerPassword = "seq-" + c.NodeID + "-local"
	}
	if c.ClientUser == "" {
		c.ClientUser = "nerv_client"
	}
	if c.ClientPassword == "" {
		c.ClientPassword = "cli-" + c.NodeID + "-local"
	}
	if c.MaxTransferBytes <= 0 {
		c.MaxTransferBytes = 64 << 20 // 64 MiB
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = 10 * time.Second
	}
	if len(c.HubVerifyPubKey) == 0 && len(c.HubSignPrivKey) == ed25519.PrivateKeySize {
		c.HubVerifyPubKey = c.HubSignPrivKey.Public().(ed25519.PublicKey)
	}
	// 强制启动自检：不同 OwnerAccount 声明的权威写 Subject 严禁交叠（Doc 01 §3.1 红线）
	if err := checkNonOverlappingPrefixes(c.OwnerAccounts); err != nil {
		return err
	}
	return nil
}

func sanitizeDomain(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// checkNonOverlappingPrefixes 校验多账户/多权威写前缀是否交叠，发现交叠拒绝启动。
func checkNonOverlappingPrefixes(accounts []OwnerAccountConfig) error {
	type item struct {
		owner  string
		prefix string
	}
	var all []item
	for _, acc := range accounts {
		for _, p := range acc.AllowedAuthorityPrefixes {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			for _, prev := range all {
				if prev.owner == acc.OwnerID {
					continue
				}
				if subjectPrefixesOverlap(prev.prefix, p) {
					return spi.NewError(
						nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION,
						"检测到权威写 subject 交叠，拒绝启动：owner %q(%s) 与 owner %q(%s)",
						prev.owner, prev.prefix, acc.OwnerID, p,
					)
				}
			}
			all = append(all, item{owner: acc.OwnerID, prefix: p})
		}
	}
	return nil
}

// subjectPrefixesOverlap 判断两个 NATS subject 通配模板是否存在交集。
func subjectPrefixesOverlap(a, b string) bool {
	ta := strings.Split(a, ".")
	tb := strings.Split(b, ".")
	for i := 0; i < len(ta) && i < len(tb); i++ {
		if ta[i] == ">" || tb[i] == ">" {
			return true
		}
		if ta[i] != "*" && tb[i] != "*" && ta[i] != tb[i] {
			return false
		}
	}
	return len(ta) == len(tb)
}
