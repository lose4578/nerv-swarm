// Package app 是 nerv 平台唯一的多角色组合根（Composition Root）。
// 仅允许本包跨接 M1–M6 与 localstore；严禁在此堆砌业务领域逻辑。
// 进程物理边界铁律：nervd hub / nervhub 仅挂载 M1 + M2 + M3 + M6，严禁挂载 M4/M5。
package app

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/policy"
)

// Role 标识单二进制 nervd 的运行角色。
type Role string

const (
	RoleHub        Role = "hub"
	RoleNode       Role = "node"
	RoleStandalone Role = "standalone"
	RoleHolder     Role = "holder"
	RoleConnect    Role = "connect"
	RoleSDKWorker  Role = "sdk-worker"
	RoleService    Role = "service"
)

// CommonFlags 汇总多角色共用的基础运行参数。
type CommonFlags struct {
	ConfigFile          string
	NoWeb               bool
	DataDir             string
	ListenAddr          string
	MCPListenAddr       string
	UDSPath             string
	UDSAutoDefault      bool
	NATSAddr            string
	NATSUser            string
	NATSPass            string
	LeafListenAddr      string
	HubNATSURL          string
	HubJetStreamDomain  string
	HubHTTPURL          string
	JoinToken           string
	BeaconInterval      time.Duration
	HubVerifyPubKey     ed25519.PublicKey
	Socks5ProxyURL      string
	NATSTLS             bool
	NATSTLSCertFile     string
	NATSTLSKeyFile      string
	NATSTLSCAFile       string
	NATSTLSSANs         []string
	HubNATSCAFile       string
	HubNATSCAPEM        []byte
	BootstrapToken      string
	EnrolledDevicesFile string
	EnrolledDevices     map[string]policy.EnrolledDevice
	AuthorityID         string
	AuthorityName       string
	NodeID              string
	OwnerID             string
	WebDistDir          string
	TCBDistDir          string
	WebDistFS           fs.FS
	TCBDistFS           fs.FS
	AllowUDSNativeReply        bool
	LocalTrustOnly             bool
	RequireTCBApproval         bool
	TrustIdentityHeaders       bool
	RequireExisting            bool
	EnableOperatorMCP          bool
	TCBListenAddr              string
	TCBOrigin                  string
	ConsoleOrigin              string
	AllowedHosts               []string
	AllowedOrigins             []string
	AllowedWebAuthnOrigins     []string
	WebAuthnRPID               string
	WebAuthnCredentials        map[string][]policy.WebAuthnCredential
	SessionValidator           func(ownerID, sessionTokenID string) bool
	FederationMTLSListenAddr   string
	FederationMTLSCertFile     string
	FederationMTLSKeyFile      string
	FederationMTLSClientCAFile string
	FederationMTLSServerTLS    *tls.Config
	// DriverGlobalEnv 与 DriverEnv 承载 node.toml [drivers.env] 与 [drivers.<harness>.env] 声明式驱动环境变量。
	DriverGlobalEnv map[string]string
	DriverEnv       map[string]map[string]string
}

// Run 按首个子命令分派 nervd 多角色入口（hub | node | standalone | holder | connect | sdk-worker）。
func Run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("请指定运行角色：nervd <hub|node|standalone|holder|connect|sdk-worker> [flags]")
	}
	role := Role(args[0])
	rest := args[1:]
	switch role {
	case RoleHolder:
		return RunHolder(rest)
	case RoleSDKWorker:
		return sdk.RunCLI(ctx, rest)
	case RoleHub:
		return RunHubArgs(ctx, rest)
	case RoleNode:
		return RunNodeArgs(ctx, rest)
	case RoleStandalone:
		return RunStandaloneArgs(ctx, rest)
	case RoleConnect:
		return RunConnectArgs(ctx, rest)
	case RoleService:
		return RunServiceArgs(ctx, rest)
	default:
		return fmt.Errorf("不支持的 nervd 角色 %q（可选：hub | node | standalone | holder | connect | sdk-worker）", args[0])
	}
}

func defaultDataDir(role Role) string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), "nerv-"+string(role))
	}
	return filepath.Join(home, ".local", "state", "nerv", string(role))
}

func parseRoleFlags(role Role, args []string) (CommonFlags, error) {
	fs := flag.NewFlagSet("nervd-"+string(role), flag.ContinueOnError)
	cfg := CommonFlags{}
	defaultAddr := "127.0.0.1:7420"
	if role == RoleNode {
		defaultAddr = "127.0.0.1:7421"
	}
	defaultNATS := "127.0.0.1:4222"
	if role == RoleNode || role == RoleStandalone {
		defaultNATS = "127.0.0.1:0"
	}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "local-node"
	}

	var endpoint string
	fs.StringVar(&cfg.ConfigFile, "config", "", "声明式 TOML 配置文件路径（默认自动探测 ~/.config/nerv/{<role>,nervd}.toml）")
	fs.BoolVar(&cfg.NoWeb, "no-web", false, "禁用 Web Console 与 TCB 静态页面托管")
	fs.StringVar(&endpoint, "endpoint", "", "统一端点地址（http://host:port 或 unix:///path.sock），自动映射到 --listen / --uds")
	fs.StringVar(&cfg.DataDir, "data-dir", defaultDataDir(role), "持久化数据目录")
	fs.StringVar(&cfg.ListenAddr, "listen", defaultAddr, "HTTP/h2c ConnectRPC 监听地址")
	fs.StringVar(&cfg.MCPListenAddr, "mcp-listen", "127.0.0.1:0", "节点侧本地 MCP 静态端点池监听地址（仅 node/standalone）")
	fs.StringVar(&cfg.UDSPath, "uds", "", "可选 Unix Domain Socket 监听路径")
	fs.StringVar(&cfg.NATSAddr, "nats-listen", defaultNATS, "嵌入式 NATS JetStream 监听地址")
	fs.StringVar(&cfg.NATSUser, "nats-user", "", "可选 NATS 定序器/Leaf 认证用户名")
	fs.StringVar(&cfg.NATSPass, "nats-pass", "", "可选 NATS 定序器/Leaf 认证密码")
	fs.StringVar(&cfg.LeafListenAddr, "leaf-listen", "127.0.0.1:0", "Hub 侧 NATS LeafNode 监听地址（仅 hub）")
	fs.StringVar(&cfg.HubNATSURL, "hub-nats", "", "Node 角色连接 Hub 的 NATS Leaf 地址")
	fs.StringVar(&cfg.HubJetStreamDomain, "hub-js-domain", "", "Node 角色对接 Hub 的 JetStream 域（默认按 authority-id 推导）")
	fs.StringVar(&cfg.HubHTTPURL, "hub", "", "Node 角色连接 Hub 的 HTTP 入口地址（用于一次性 Join Token 兑换）")
	fs.StringVar(&cfg.JoinToken, "join-token", "", "Node 角色一次性入网令牌（njt_...，启动前自动兑换并落盘 node-join.json）")
	fs.DurationVar(&cfg.BeaconInterval, "beacon-interval", defaultBeaconInterval, "Node 角色自动心跳信标与能力探测周期")
	fs.StringVar(&cfg.Socks5ProxyURL, "socks5", "", "可选 SOCKS5 代理地址（如 127.0.0.1:1055 或 socks5://127.0.0.1:1055，默认读 NERV_SOCKS5_PROXY）")
	var natsTLSSANsRaw string
	fs.BoolVar(&cfg.NATSTLS, "nats-tls", false, "启用嵌入式 NATS Client/LeafNode TLS（未提供自定义证书时自动生成持久集群 CA 与服务端证书）")
	fs.StringVar(&cfg.NATSTLSCertFile, "nats-tls-cert", "", "自定义 NATS TLS 服务端证书 PEM 路径")
	fs.StringVar(&cfg.NATSTLSKeyFile, "nats-tls-key", "", "自定义 NATS TLS 服务端私钥 PEM 路径")
	fs.StringVar(&cfg.NATSTLSCAFile, "nats-tls-ca", "", "自定义 NATS TLS Root CA PEM 路径")
	fs.StringVar(&natsTLSSANsRaw, "nats-tls-san", "", "逗号分隔的 NATS TLS 附加 DNS/IP SAN 列表")
	fs.StringVar(&cfg.HubNATSCAFile, "hub-nats-ca", "", "Node 侧连接上游加密 Hub LeafNode 所用的 Root CA PEM 路径")
	fs.StringVar(&cfg.BootstrapToken, "bootstrap-token", "", "Hub 首次启动时使用的自定义管理员引导令牌（默认读 NERV_BOOTSTRAP_TOKEN 或自动生成 nbt_...）")
	fs.StringVar(&cfg.EnrolledDevicesFile, "enrolled-devices", "", "已登记独立设备 JSON 文件路径（[{device_id, owner_id, node_id, public_key_hex}]）")
	fs.StringVar(&cfg.AuthorityID, "authority-id", "hub-local", "权威域不可变标识")
	fs.StringVar(&cfg.AuthorityName, "authority-name", "Nerv Local Authority", "权威域展示名")
	fs.StringVar(&cfg.NodeID, "node-id", sanitizeSegment(hostname), "当前物理节点标识")
	fs.StringVar(&cfg.OwnerID, "owner-id", "owner_local", "当前节点归属 Owner ID")
	fs.StringVar(&cfg.WebDistDir, "web-dist", "", "静态托管 Web Console 目录")
	fs.StringVar(&cfg.TCBDistDir, "tcb-dist", "", "独立 TCB 确认页静态目录")
	fs.BoolVar(&cfg.AllowUDSNativeReply, "allow-uds-native-reply", false, "FA-6：仅在显式 SESSION_ONLY 时允许本机 UDS 应答原生弹窗")
	fs.BoolVar(&cfg.LocalTrustOnly, "local-trust-only", role == RoleStandalone, "显式标记 LOCAL_TRUST_ONLY（standalone 默认 true）")
	fs.BoolVar(&cfg.RequireTCBApproval, "require-tcb-approval", false, "启用严格 TCB 二次认证模式（默认 false：登录网页即可直批；设为 true 时须前往独立 /tcb/confirm 签字）")
	fs.BoolVar(&cfg.TrustIdentityHeaders, "trust-identity-headers", false, "显式信任北向 X-Nerv-* 身份头（跨机非本地信任模式默认 false 保持 fail-closed）")
	fs.BoolVar(&cfg.RequireExisting, "require-existing", false, "强制要求已有 local-state.db 与外锚存在（防双失归零，P1-01）")
	fs.BoolVar(&cfg.EnableOperatorMCP, "enable-operator-mcp", false, "Wave 2 开关：显式启用 /mcp/v1/operator 运维端点（默认 false 保持 Wave 1 Golden 4 端点纯净）")
	var allowedHostsRaw, allowedOriginsRaw, webauthnOriginsRaw string
	fs.StringVar(&cfg.TCBListenAddr, "tcb-listen", "", "S-04：独立 TCB origin 监听地址（如 127.0.0.1:7421，零 CORS，仅提供签字最小面）")
	fs.StringVar(&cfg.TCBOrigin, "tcb-origin", "", "S-04：对外公开的独立 TCB origin（如 https://tcb.example.com 或 http://127.0.0.1:7421）")
	fs.StringVar(&cfg.ConsoleOrigin, "console-origin", "", "S-04：主控台公开 origin（供 TCB 监听器根路径重定向）")
	fs.StringVar(&allowedHostsRaw, "allowed-hosts", "", "S-01：逗号分隔的显式 Host 白名单（与 --allowed-origins 独立双重校验）")
	fs.StringVar(&allowedOriginsRaw, "allowed-origins", "", "S-01：逗号分隔的显式 CORS Origin 白名单（严禁反射任意外部 Origin）")
	fs.StringVar(&webauthnOriginsRaw, "webauthn-origins", "", "S-06：逗号分隔的公信 HTTPS WebAuthn Origin 白名单")
	fs.StringVar(&cfg.WebAuthnRPID, "webauthn-rp-id", "", "S-06：WebAuthn RP ID（留空时从合法 HTTPS origin 主机名提取）")
	fs.StringVar(&cfg.FederationMTLSListenAddr, "federation-mtls-listen", "", "Wave 3 跨 Operator mTLS 应用网关监听地址（仅 hub，如 0.0.0.0:7443）")
	fs.StringVar(&cfg.FederationMTLSCertFile, "federation-mtls-cert", "", "Wave 3 mTLS 服务端证书 PEM 文件路径（仅 hub）")
	fs.StringVar(&cfg.FederationMTLSKeyFile, "federation-mtls-key", "", "Wave 3 mTLS 服务端私钥 PEM 文件路径（仅 hub）")
	fs.StringVar(&cfg.FederationMTLSClientCAFile, "federation-mtls-client-ca", "", "Wave 3 mTLS 对端 Operator 客户端 Root CA PEM 文件路径（仅 hub）")

	if err := fs.Parse(args); err != nil {
		return CommonFlags{}, err
	}
	if strings.TrimSpace(natsTLSSANsRaw) != "" {
		for _, san := range strings.Split(natsTLSSANsRaw, ",") {
			if s := strings.TrimSpace(san); s != "" {
				cfg.NATSTLSSANs = append(cfg.NATSTLSSANs, s)
			}
		}
	}
	if strings.TrimSpace(allowedHostsRaw) != "" {
		for _, h := range strings.Split(allowedHostsRaw, ",") {
			if s := strings.TrimSpace(h); s != "" {
				cfg.AllowedHosts = append(cfg.AllowedHosts, s)
			}
		}
	}
	if strings.TrimSpace(allowedOriginsRaw) != "" {
		for _, o := range strings.Split(allowedOriginsRaw, ",") {
			if s := strings.TrimSpace(o); s != "" {
				cfg.AllowedOrigins = append(cfg.AllowedOrigins, s)
			}
		}
	}
	if strings.TrimSpace(webauthnOriginsRaw) != "" {
		for _, o := range strings.Split(webauthnOriginsRaw, ",") {
			if s := strings.TrimSpace(o); s != "" {
				cfg.AllowedWebAuthnOrigins = append(cfg.AllowedWebAuthnOrigins, s)
			}
		}
	}

	explicitFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicitFlags[f.Name] = true
	})

	// 优先级：CLI flag > 环境变量 > TOML > 默认值
	if err := mergeTOMLConfig(&cfg, role, explicitFlags); err != nil {
		return CommonFlags{}, err
	}
	if err := applyEnvConfig(&cfg, explicitFlags); err != nil {
		return CommonFlags{}, err
	}

	if ep := strings.TrimSpace(endpoint); ep != "" {
		switch {
		case strings.HasPrefix(ep, "unix://"):
			sock := strings.TrimPrefix(ep, "unix://")
			if sock == "" {
				return CommonFlags{}, fmt.Errorf("非法 --endpoint %q：unix:// 路径不能为空", ep)
			}
			cfg.UDSPath = sock
			if !explicitFlags["listen"] {
				cfg.ListenAddr = "127.0.0.1:0"
			}
		case strings.HasPrefix(ep, "http://"), strings.HasPrefix(ep, "https://"):
			u, err := url.Parse(ep)
			if err != nil || u.Host == "" {
				return CommonFlags{}, fmt.Errorf("非法 --endpoint %q: %v", ep, err)
			}
			if !explicitFlags["listen"] {
				cfg.ListenAddr = u.Host
			}
		default:
			return CommonFlags{}, fmt.Errorf("不支持的 --endpoint 协议 %q（仅支持 http://、https:// 或 unix://）", ep)
		}
	}

	mountEmbeddedWeb(&cfg)
	applySmartOriginDefaults(&cfg)
	resolveDefaultUDSPath(role, &cfg)
	if role == RoleNode && !explicitFlags["node-id"] && strings.TrimSpace(cfg.JoinToken) != "" {
		cfg.NodeID = ""
	}
	return cfg, nil
}

func sanitizeSegment(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "local-node"
	}
	return out
}

type enrolledDeviceRecord struct {
	DeviceID     string `json:"device_id"`
	OwnerID      string `json:"owner_id"`
	NodeID       string `json:"node_id,omitempty"`
	PublicKeyHex string `json:"public_key_hex"`
	Revoked      bool   `json:"revoked,omitempty"`
}

func loadEnrolledDevices(path string, extra map[string]policy.EnrolledDevice) (map[string]policy.EnrolledDevice, error) {
	if strings.TrimSpace(path) == "" && len(extra) == 0 {
		return nil, nil
	}
	out := make(map[string]policy.EnrolledDevice, len(extra))
	if p := strings.TrimSpace(path); p != "" {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("读取已登记设备文件 %s 失败: %w", p, err)
		}
		var list []enrolledDeviceRecord
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, fmt.Errorf("解析已登记设备 JSON %s 失败: %w", p, err)
		}
		for i, rec := range list {
			if rec.DeviceID == "" || rec.OwnerID == "" {
				return nil, fmt.Errorf("已登记设备[%d]缺少 device_id 或 owner_id", i)
			}
			pub, err := hex.DecodeString(strings.TrimSpace(rec.PublicKeyHex))
			if err != nil || len(pub) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("已登记设备 %q 的 public_key_hex 必须是合法 32 字节 Ed25519 公钥", rec.DeviceID)
			}
			out[rec.DeviceID] = policy.EnrolledDevice{
				DeviceID:  rec.DeviceID,
				OwnerID:   rec.OwnerID,
				NodeID:    rec.NodeID,
				PublicKey: ed25519.PublicKey(pub),
				Revoked:   rec.Revoked,
			}
		}
	}
	for id, dev := range extra {
		out[id] = dev
	}
	return out, nil
}

const nodeEnrolledMarkerFile = ".nerv-node-enrolled"

type nodeEnrolledMarker struct {
	Role        Role   `json:"role"`
	AuthorityID string `json:"authority_id"`
	NodeID      string `json:"node_id"`
	OwnerID     string `json:"owner_id"`
	EnrolledAt  string `json:"enrolled_at"`
}

// hasPriorLocalStateRegistration 检测数据目录是否存在既有初始化登记标记或已有伴生持久化产物（P1-01）。
// 必须在 MeshTransport.Start 之前调用，避免将首次初始化新建的 nats 目录误判为历史安装。
func hasPriorLocalStateRegistration(dataDir string) bool {
	if strings.TrimSpace(dataDir) == "" {
		return false
	}
	for _, p := range []string{
		filepath.Join(dataDir, nodeEnrolledMarkerFile),
		filepath.Join(dataDir, "projection.db"),
		filepath.Join(dataDir, "artifacts"),
	} {
		if _, err := os.Stat(p); err == nil {
			return true
		}
	}
	if entries, err := os.ReadDir(filepath.Join(dataDir, "nats", "jetstream")); err == nil && len(entries) > 0 {
		return true
	}
	return false
}

// writeLocalStateRegistration 在首次成功打开 local-state.db 后写入独立持久化登记哨兵文件（P1-01），
// 确保后续即使 local-state.db 与 state.anchor 同时丢失，重启也能识别为既有节点并触发 LOCAL_STATE_LOST 关闸。
func writeLocalStateRegistration(dataDir string, role Role, cfg CommonFlags) error {
	if strings.TrimSpace(dataDir) == "" {
		return nil
	}
	markerPath := filepath.Join(dataDir, nodeEnrolledMarkerFile)
	if _, err := os.Stat(markerPath); err == nil {
		return nil
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(nodeEnrolledMarker{
		Role:        role,
		AuthorityID: cfg.AuthorityID,
		NodeID:      cfg.NodeID,
		OwnerID:     cfg.OwnerID,
		EnrolledAt:  time.Now().UTC().Format(time.RFC3339),
	}, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := markerPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(raw, '\n')); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, markerPath)
}
