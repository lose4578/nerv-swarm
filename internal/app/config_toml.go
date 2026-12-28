package app

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/nerv-project/nerv/internal/gateway/webembed"
)

// NervdTOMLConfig 定义 nervd.toml 声明式配置文件结构（优先级：CLI flag > 环境变量 > TOML > 默认值）。
type NervdTOMLConfig struct {
	DataDir        string             `toml:"data_dir"`
	AuthorityID    string             `toml:"authority_id"`
	AuthorityName  string             `toml:"authority_name"`
	NodeID         string             `toml:"node_id"`
	OwnerID        string             `toml:"owner_id"`
	HubHTTPURL     string             `toml:"hub_http_url"`
	BeaconInterval string             `toml:"beacon_interval"`
	Server         ServerTOMLConfig   `toml:"server"`
	NATS           NATSTOMLConfig     `toml:"nats"`
	Security       SecurityTOMLConfig        `toml:"security"`
	Federation     FedTOMLConfig             `toml:"federation"`
	Drivers        map[string]toml.Primitive `toml:"drivers"`
}

// DriverOverrideTOMLConfig 定义 [drivers.<harness>] 子表，支持按驱动注入专属环境变量（[drivers.<harness>.env]）。
type DriverOverrideTOMLConfig struct {
	Env map[string]string `toml:"env"`
}

// ServerTOMLConfig 定义 HTTP/UDS/Web/TCB 监听与静态资源配置段。
type ServerTOMLConfig struct {
	Listen         string   `toml:"listen"`
	UDS            string   `toml:"uds"`
	MCPListen      string   `toml:"mcp_listen"`
	WebDist        string   `toml:"web_dist"`
	TCBDist        string   `toml:"tcb_dist"`
	NoWeb          *bool    `toml:"no_web"`
	TCBListen      string   `toml:"tcb_listen"`
	TCBOrigin      string   `toml:"tcb_origin"`
	ConsoleOrigin  string   `toml:"console_origin"`
	AllowedHosts   []string `toml:"allowed_hosts"`
	AllowedOrigins []string `toml:"allowed_origins"`
}

// NATSTOMLConfig 定义嵌入式 NATS / LeafNode 与代理配置段。
type NATSTOMLConfig struct {
	Listen      string   `toml:"listen"`
	User        string   `toml:"user"`
	Pass        string   `toml:"pass"`
	LeafListen  string   `toml:"leaf_listen"`
	HubNATS     string   `toml:"hub_nats"`
	HubJSDomain string   `toml:"hub_js_domain"`
	Socks5      string   `toml:"socks5"`
	TLS         *bool    `toml:"tls"`
	TLSCert     string   `toml:"tls_cert"`
	TLSKey      string   `toml:"tls_key"`
	TLSCA       string   `toml:"tls_ca"`
	TLSSAN      []string `toml:"tls_san"`
	HubNATSCA   string   `toml:"hub_nats_ca"`
}

// SecurityTOMLConfig 定义信任模式、设备登记与 WebAuthn 安全配置段。
type SecurityTOMLConfig struct {
	EnrolledDevices      string   `toml:"enrolled_devices"`
	BootstrapToken       string   `toml:"bootstrap_token"`
	AllowUDSNativeReply  *bool    `toml:"allow_uds_native_reply"`
	LocalTrustOnly       *bool    `toml:"local_trust_only"`
	RequireTCBApproval   *bool    `toml:"require_tcb_approval"`
	TrustIdentityHeaders *bool    `toml:"trust_identity_headers"`
	RequireExisting      *bool    `toml:"require_existing"`
	EnableOperatorMCP    *bool    `toml:"enable_operator_mcp"`
	WebAuthnOrigins      []string `toml:"webauthn_origins"`
	WebAuthnRPID         string   `toml:"webauthn_rp_id"`
}

// FedTOMLConfig 定义跨 Operator mTLS 联邦配置段。
type FedTOMLConfig struct {
	MTLSListen   string `toml:"mtls_listen"`
	MTLSCert     string `toml:"mtls_cert"`
	MTLSKey      string `toml:"mtls_key"`
	MTLSClientCA string `toml:"mtls_client_ca"`
}

// resolveConfigPath 按 --config / NERV_CONFIG 显式路径优先，否则自动探测 ~/.config/nerv/{<role>,nervd}.toml。
func resolveConfigPath(role Role, explicitPath string) (string, bool, error) {
	if p := strings.TrimSpace(explicitPath); p != "" {
		expanded := expandHomePath(p)
		if _, err := os.Stat(expanded); err != nil {
			return "", false, fmt.Errorf("读取配置文件 %s 失败: %w", expanded, err)
		}
		return expanded, true, nil
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return "", false, nil
	}
	cfgDir := filepath.Join(home, ".config", "nerv")
	for _, name := range []string{string(role) + ".toml", "nervd.toml"} {
		cand := filepath.Join(cfgDir, name)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand, true, nil
		}
	}
	return "", false, nil
}

// mergeTOMLConfig 加载并合并 TOML 配置，仅填充未被 CLI 显式指定的字段。
func mergeTOMLConfig(cfg *CommonFlags, role Role, explicitFlags map[string]bool) error {
	explicitPath := cfg.ConfigFile
	if !explicitFlags["config"] && explicitPath == "" {
		explicitPath = strings.TrimSpace(os.Getenv("NERV_CONFIG"))
	}
	path, found, err := resolveConfigPath(role, explicitPath)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}

	var doc NervdTOMLConfig
	md, err := toml.DecodeFile(path, &doc)
	if err != nil {
		return fmt.Errorf("解析配置文件 %s 失败: %w", path, err)
	}
	// 先解码动态 [drivers.env] 与 [drivers.<harness>.env] 子表，再统一检查未识别配置项。
	driverGlobalEnv, driverEnv, err := decodeDriversTOML(&md, doc.Drivers)
	if err != nil {
		return fmt.Errorf("解析配置文件 %s [drivers] 段失败: %w", path, err)
	}
	if undecoded := md.Undecoded(); len(undecoded) > 0 {
		return fmt.Errorf("配置文件 %s 含未识别配置项: %v", path, undecoded)
	}
	cfg.ConfigFile = path

	setStr := func(flagName string, dst *string, val string) {
		if !explicitFlags[flagName] && strings.TrimSpace(val) != "" {
			*dst = strings.TrimSpace(val)
		}
	}
	setPath := func(flagName string, dst *string, val string) {
		if !explicitFlags[flagName] && strings.TrimSpace(val) != "" {
			*dst = expandHomePath(strings.TrimSpace(val))
		}
	}
	setBool := func(flagName string, dst *bool, val *bool) {
		if !explicitFlags[flagName] && val != nil {
			*dst = *val
		}
	}
	setSlice := func(flagName string, dst *[]string, val []string) {
		if !explicitFlags[flagName] && len(val) > 0 {
			out := make([]string, 0, len(val))
			for _, item := range val {
				if s := strings.TrimSpace(item); s != "" {
					out = append(out, s)
				}
			}
			if len(out) > 0 {
				*dst = out
			}
		}
	}

	setPath("data-dir", &cfg.DataDir, doc.DataDir)
	setStr("authority-id", &cfg.AuthorityID, doc.AuthorityID)
	setStr("authority-name", &cfg.AuthorityName, doc.AuthorityName)
	setStr("node-id", &cfg.NodeID, doc.NodeID)
	setStr("owner-id", &cfg.OwnerID, doc.OwnerID)
	setStr("hub", &cfg.HubHTTPURL, doc.HubHTTPURL)
	if !explicitFlags["beacon-interval"] && strings.TrimSpace(doc.BeaconInterval) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(doc.BeaconInterval))
		if err != nil || d <= 0 {
			return fmt.Errorf("配置文件 %s 中 beacon_interval 非法 %q", path, doc.BeaconInterval)
		}
		cfg.BeaconInterval = d
	}

	setStr("listen", &cfg.ListenAddr, doc.Server.Listen)
	setPath("uds", &cfg.UDSPath, doc.Server.UDS)
	setStr("mcp-listen", &cfg.MCPListenAddr, doc.Server.MCPListen)
	setPath("web-dist", &cfg.WebDistDir, doc.Server.WebDist)
	setPath("tcb-dist", &cfg.TCBDistDir, doc.Server.TCBDist)
	setBool("no-web", &cfg.NoWeb, doc.Server.NoWeb)
	setStr("tcb-listen", &cfg.TCBListenAddr, doc.Server.TCBListen)
	setStr("tcb-origin", &cfg.TCBOrigin, doc.Server.TCBOrigin)
	setStr("console-origin", &cfg.ConsoleOrigin, doc.Server.ConsoleOrigin)
	setSlice("allowed-hosts", &cfg.AllowedHosts, doc.Server.AllowedHosts)
	setSlice("allowed-origins", &cfg.AllowedOrigins, doc.Server.AllowedOrigins)

	setStr("nats-listen", &cfg.NATSAddr, doc.NATS.Listen)
	setStr("nats-user", &cfg.NATSUser, doc.NATS.User)
	setStr("nats-pass", &cfg.NATSPass, doc.NATS.Pass)
	setStr("leaf-listen", &cfg.LeafListenAddr, doc.NATS.LeafListen)
	setStr("hub-nats", &cfg.HubNATSURL, doc.NATS.HubNATS)
	setStr("hub-js-domain", &cfg.HubJetStreamDomain, doc.NATS.HubJSDomain)
	setStr("socks5", &cfg.Socks5ProxyURL, doc.NATS.Socks5)
	setBool("nats-tls", &cfg.NATSTLS, doc.NATS.TLS)
	setPath("nats-tls-cert", &cfg.NATSTLSCertFile, doc.NATS.TLSCert)
	setPath("nats-tls-key", &cfg.NATSTLSKeyFile, doc.NATS.TLSKey)
	setPath("nats-tls-ca", &cfg.NATSTLSCAFile, doc.NATS.TLSCA)
	setSlice("nats-tls-san", &cfg.NATSTLSSANs, doc.NATS.TLSSAN)
	setPath("hub-nats-ca", &cfg.HubNATSCAFile, doc.NATS.HubNATSCA)

	setPath("enrolled-devices", &cfg.EnrolledDevicesFile, doc.Security.EnrolledDevices)
	setStr("bootstrap-token", &cfg.BootstrapToken, doc.Security.BootstrapToken)
	setBool("allow-uds-native-reply", &cfg.AllowUDSNativeReply, doc.Security.AllowUDSNativeReply)
	setBool("local-trust-only", &cfg.LocalTrustOnly, doc.Security.LocalTrustOnly)
	setBool("require-tcb-approval", &cfg.RequireTCBApproval, doc.Security.RequireTCBApproval)
	setBool("trust-identity-headers", &cfg.TrustIdentityHeaders, doc.Security.TrustIdentityHeaders)
	setBool("require-existing", &cfg.RequireExisting, doc.Security.RequireExisting)
	setBool("enable-operator-mcp", &cfg.EnableOperatorMCP, doc.Security.EnableOperatorMCP)
	setSlice("webauthn-origins", &cfg.AllowedWebAuthnOrigins, doc.Security.WebAuthnOrigins)
	setStr("webauthn-rp-id", &cfg.WebAuthnRPID, doc.Security.WebAuthnRPID)

	setStr("federation-mtls-listen", &cfg.FederationMTLSListenAddr, doc.Federation.MTLSListen)
	setPath("federation-mtls-cert", &cfg.FederationMTLSCertFile, doc.Federation.MTLSCert)
	setPath("federation-mtls-key", &cfg.FederationMTLSKeyFile, doc.Federation.MTLSKey)
	setPath("federation-mtls-client-ca", &cfg.FederationMTLSClientCAFile, doc.Federation.MTLSClientCA)

	if len(driverGlobalEnv) > 0 {
		cfg.DriverGlobalEnv = driverGlobalEnv
	}
	if len(driverEnv) > 0 {
		cfg.DriverEnv = driverEnv
	}

	return nil
}

// decodeDriversTOML 解析 [drivers.env]（全局驱动环境变量）与 [drivers.<harness>.env]（单驱动覆写）。
func decodeDriversTOML(md *toml.MetaData, raw map[string]toml.Primitive) (map[string]string, map[string]map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil, nil
	}
	var globalEnv map[string]string
	var perDriver map[string]map[string]string
	for key, prim := range raw {
		norm := strings.ToLower(strings.TrimSpace(key))
		if norm == "" {
			continue
		}
		if norm == "env" {
			var envMap map[string]string
			if err := md.PrimitiveDecode(prim, &envMap); err != nil {
				return nil, nil, fmt.Errorf("[drivers.env] 必须为 string 键值表: %w", err)
			}
			if len(envMap) > 0 {
				globalEnv = cleanEnvMap(envMap)
			}
			continue
		}
		var ov DriverOverrideTOMLConfig
		if err := md.PrimitiveDecode(prim, &ov); err != nil {
			return nil, nil, fmt.Errorf("[drivers.%s] 解析失败: %w", key, err)
		}
		if len(ov.Env) > 0 {
			if perDriver == nil {
				perDriver = make(map[string]map[string]string)
			}
			perDriver[norm] = cleanEnvMap(ov.Env)
		}
	}
	return globalEnv, perDriver, nil
}

func cleanEnvMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		if tk := strings.TrimSpace(k); tk != "" {
			out[tk] = v
		}
	}
	return out
}

// resolveDriverExtraEnv 合并 [drivers.env] 与 [drivers.<harness>.env] 写入 SpawnSpec.ExtraEnv；
// 若结果含任一非空 HTTP_PROXY/HTTPS_PROXY/ALL_PROXY（大小写不敏感），自动保底 NO_PROXY 与 no_proxy 含本机回环，
// 防止受管驱动回连本机 MCP 能力端点时被代理劫持。
func resolveDriverExtraEnv(cfg CommonFlags, harness string) map[string]string {
	merged := make(map[string]string)
	for k, v := range cfg.DriverGlobalEnv {
		if tk := strings.TrimSpace(k); tk != "" {
			merged[tk] = v
		}
	}
	if h := strings.ToLower(strings.TrimSpace(harness)); h != "" && len(cfg.DriverEnv) > 0 {
		for drvKey, drvEnv := range cfg.DriverEnv {
			if strings.ToLower(strings.TrimSpace(drvKey)) != h {
				continue
			}
			for k, v := range drvEnv {
				if tk := strings.TrimSpace(k); tk != "" {
					merged[tk] = v
				}
			}
		}
	}
	if len(merged) == 0 {
		return nil
	}
	ensureLoopbackNoProxy(merged)
	return merged
}

func ensureLoopbackNoProxy(env map[string]string) {
	hasProxy := false
	for k, v := range env {
		if strings.TrimSpace(v) == "" {
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(k)) {
		case "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY":
			hasProxy = true
		}
	}
	if !hasProxy {
		return
	}

	seen := make(map[string]struct{})
	var entries []string
	addCSV := func(raw string) {
		for _, part := range strings.Split(raw, ",") {
			item := strings.TrimSpace(part)
			if item == "" {
				continue
			}
			lower := strings.ToLower(item)
			if _, ok := seen[lower]; ok {
				continue
			}
			seen[lower] = struct{}{}
			entries = append(entries, item)
		}
	}
	addCSV(env["NO_PROXY"])
	addCSV(env["no_proxy"])
	for _, required := range []string{"127.0.0.1", "localhost", "::1"} {
		addCSV(required)
	}
	joined := strings.Join(entries, ",")
	env["NO_PROXY"] = joined
	env["no_proxy"] = joined
}

// applyEnvConfig 将环境变量覆盖到配置中（在 TOML 之后、CLI 显式 flag 之下执行，实现 CLI > 环境变量 > TOML > 默认值）。
func applyEnvConfig(cfg *CommonFlags, explicitFlags map[string]bool) error {
	envStr := func(envKey, flagName string, dst *string) {
		if explicitFlags[flagName] {
			return
		}
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			*dst = v
		}
	}
	envPath := func(envKey, flagName string, dst *string) {
		if explicitFlags[flagName] {
			return
		}
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			*dst = expandHomePath(v)
		}
	}
	envCSV := func(envKey, flagName string, dst *[]string) {
		if explicitFlags[flagName] {
			return
		}
		if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" {
			var list []string
			for _, part := range strings.Split(raw, ",") {
				if s := strings.TrimSpace(part); s != "" {
					list = append(list, s)
				}
			}
			if len(list) > 0 {
				*dst = list
			}
		}
	}
	envBool := func(envKey, flagName string, dst *bool) error {
		if explicitFlags[flagName] {
			return nil
		}
		raw := strings.TrimSpace(os.Getenv(envKey))
		if raw == "" {
			return nil
		}
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return fmt.Errorf("环境变量 %s 布尔值非法 %q: %w", envKey, raw, err)
		}
		*dst = parsed
		return nil
	}

	envPath("NERV_DATA_DIR", "data-dir", &cfg.DataDir)
	envStr("NERV_LISTEN", "listen", &cfg.ListenAddr)
	envPath("NERV_UDS", "uds", &cfg.UDSPath)
	envStr("NERV_MCP_LISTEN", "mcp-listen", &cfg.MCPListenAddr)
	envStr("NERV_NATS_LISTEN", "nats-listen", &cfg.NATSAddr)
	envStr("NERV_NATS_USER", "nats-user", &cfg.NATSUser)
	envStr("NERV_NATS_PASS", "nats-pass", &cfg.NATSPass)
	envStr("NERV_LEAF_LISTEN", "leaf-listen", &cfg.LeafListenAddr)
	envStr("NERV_HUB_NATS", "hub-nats", &cfg.HubNATSURL)
	envStr("NERV_HUB_JS_DOMAIN", "hub-js-domain", &cfg.HubJetStreamDomain)
	envStr("NERV_HUB_HTTP_URL", "hub", &cfg.HubHTTPURL)
	envStr("NERV_JOIN_TOKEN", "join-token", &cfg.JoinToken)
	if !explicitFlags["beacon-interval"] {
		if raw := strings.TrimSpace(os.Getenv("NERV_BEACON_INTERVAL")); raw != "" {
			d, err := time.ParseDuration(raw)
			if err != nil || d <= 0 {
				return fmt.Errorf("环境变量 NERV_BEACON_INTERVAL 非法 %q", raw)
			}
			cfg.BeaconInterval = d
		}
	}
	envStr("NERV_SOCKS5_PROXY", "socks5", &cfg.Socks5ProxyURL)
	envPath("NERV_NATS_TLS_CERT", "nats-tls-cert", &cfg.NATSTLSCertFile)
	envPath("NERV_NATS_TLS_KEY", "nats-tls-key", &cfg.NATSTLSKeyFile)
	envPath("NERV_NATS_TLS_CA", "nats-tls-ca", &cfg.NATSTLSCAFile)
	envCSV("NERV_NATS_TLS_SAN", "nats-tls-san", &cfg.NATSTLSSANs)
	envPath("NERV_HUB_NATS_CA", "hub-nats-ca", &cfg.HubNATSCAFile)
	envStr("NERV_BOOTSTRAP_TOKEN", "bootstrap-token", &cfg.BootstrapToken)
	envPath("NERV_ENROLLED_DEVICES", "enrolled-devices", &cfg.EnrolledDevicesFile)
	envStr("NERV_AUTHORITY_ID", "authority-id", &cfg.AuthorityID)
	envStr("NERV_AUTHORITY_NAME", "authority-name", &cfg.AuthorityName)
	envStr("NERV_NODE_ID", "node-id", &cfg.NodeID)
	envStr("NERV_OWNER_ID", "owner-id", &cfg.OwnerID)
	envPath("NERV_WEB_DIST", "web-dist", &cfg.WebDistDir)
	envPath("NERV_TCB_DIST", "tcb-dist", &cfg.TCBDistDir)
	envStr("NERV_TCB_LISTEN", "tcb-listen", &cfg.TCBListenAddr)
	envStr("NERV_TCB_ORIGIN", "tcb-origin", &cfg.TCBOrigin)
	envStr("NERV_CONSOLE_ORIGIN", "console-origin", &cfg.ConsoleOrigin)
	envCSV("NERV_ALLOWED_HOSTS", "allowed-hosts", &cfg.AllowedHosts)
	envCSV("NERV_ALLOWED_ORIGINS", "allowed-origins", &cfg.AllowedOrigins)
	envCSV("NERV_WEBAUTHN_ORIGINS", "webauthn-origins", &cfg.AllowedWebAuthnOrigins)
	envStr("NERV_WEBAUTHN_RP_ID", "webauthn-rp-id", &cfg.WebAuthnRPID)
	envStr("NERV_FEDERATION_MTLS_LISTEN", "federation-mtls-listen", &cfg.FederationMTLSListenAddr)
	envPath("NERV_FEDERATION_MTLS_CERT", "federation-mtls-cert", &cfg.FederationMTLSCertFile)
	envPath("NERV_FEDERATION_MTLS_KEY", "federation-mtls-key", &cfg.FederationMTLSKeyFile)
	envPath("NERV_FEDERATION_MTLS_CLIENT_CA", "federation-mtls-client-ca", &cfg.FederationMTLSClientCAFile)

	for _, b := range []struct {
		envKey   string
		flagName string
		dst      *bool
	}{
		{"NERV_NO_WEB", "no-web", &cfg.NoWeb},
		{"NERV_NATS_TLS", "nats-tls", &cfg.NATSTLS},
		{"NERV_LOCAL_TRUST_ONLY", "local-trust-only", &cfg.LocalTrustOnly},
		{"NERV_REQUIRE_TCB_APPROVAL", "require-tcb-approval", &cfg.RequireTCBApproval},
		{"NERV_TRUST_IDENTITY_HEADERS", "trust-identity-headers", &cfg.TrustIdentityHeaders},
		{"NERV_ALLOW_UDS_NATIVE_REPLY", "allow-uds-native-reply", &cfg.AllowUDSNativeReply},
		{"NERV_REQUIRE_EXISTING", "require-existing", &cfg.RequireExisting},
		{"NERV_ENABLE_OPERATOR_MCP", "enable-operator-mcp", &cfg.EnableOperatorMCP},
	} {
		if err := envBool(b.envKey, b.flagName, b.dst); err != nil {
			return err
		}
	}
	return nil
}

// mountEmbeddedWeb 在未显式关闭 Web 且未指定磁盘目录时，自动挂载内嵌物理隔离 Web Console 与 TCB 文件系统。
func mountEmbeddedWeb(cfg *CommonFlags) {
	if cfg.NoWeb {
		cfg.WebDistDir = ""
		cfg.TCBDistDir = ""
		cfg.WebDistFS = nil
		cfg.TCBDistFS = nil
		return
	}
	if strings.TrimSpace(cfg.WebDistDir) == "" && cfg.WebDistFS == nil {
		if cfs, ok := webembed.ConsoleFS(); ok {
			cfg.WebDistFS = cfs
		}
	}
	if strings.TrimSpace(cfg.TCBDistDir) == "" && cfg.TCBDistFS == nil {
		if tfs, ok := webembed.TCBFS(); ok {
			cfg.TCBDistFS = tfs
		}
	}
}

// applySmartOriginDefaults 执行安全默认推导：
// 仅当回环监听（明确端口 1..65534）且具备 TCB 产物时，自动推导主端口 +1 为 tcb-listen 与 console-origin/tcb-origin；
// 非回环监听（如 0.0.0.0 / 公网 / Tailscale IP）或随机端口 :0 绝不瞎猜外部域名与端口。
func applySmartOriginDefaults(cfg *CommonFlags) {
	if cfg.NoWeb {
		return
	}
	hasTCB := strings.TrimSpace(cfg.TCBDistDir) != "" || cfg.TCBDistFS != nil
	if !hasTCB {
		return
	}
	host, port, ok := parseConcreteLoopbackAddr(cfg.ListenAddr)
	if !ok || port >= 65535 {
		return
	}
	if strings.TrimSpace(cfg.ConsoleOrigin) == "" {
		cfg.ConsoleOrigin = "http://" + net.JoinHostPort(host, strconv.Itoa(port))
	}
	if strings.TrimSpace(cfg.TCBListenAddr) == "" {
		cfg.TCBListenAddr = net.JoinHostPort(host, strconv.Itoa(port+1))
	}
	if strings.TrimSpace(cfg.TCBOrigin) == "" {
		if tcbHost, tcbPort, tcbOK := parseConcreteLoopbackAddr(cfg.TCBListenAddr); tcbOK {
			cfg.TCBOrigin = "http://" + net.JoinHostPort(tcbHost, strconv.Itoa(tcbPort))
		}
	}
}

// resolveDefaultUDSPath 统一 standalone 默认 UDS 与 nervctl 对齐（~/.nerv/nervd.sock），
// 当默认路径 >=100 字节或所在文件系统不支持 UDS bind()（如 FUSE/CPFS）时，自动迁移至本地运行期目录。
func resolveDefaultUDSPath(role Role, cfg *CommonFlags) {
	if strings.TrimSpace(cfg.UDSPath) != "" {
		cfg.UDSPath = expandHomePath(strings.TrimSpace(cfg.UDSPath))
		cfg.UDSAutoDefault = false
		return
	}
	var cand string
	if role == RoleStandalone {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			cand = filepath.Join(home, ".nerv", "nervd.sock")
		}
	}
	if cand == "" && cfg.DataDir != "" {
		cand = filepath.Join(cfg.DataDir, "nervd.sock")
	}
	if cand != "" && len(cand) < maxDefaultUDSPathLen && probeDirSupportsUDS(filepath.Dir(cand)) {
		cfg.UDSPath = cand
		cfg.UDSAutoDefault = true
		return
	}
	if cand != "" || cfg.DataDir != "" {
		cfg.UDSPath = fallbackRuntimeUDSPath(role, cfg.DataDir)
		cfg.UDSAutoDefault = true
	}
}

func parseConcreteLoopbackAddr(addr string) (string, int, bool) {
	host, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return "", 0, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, false
	}
	if !isLoopbackListenHost(host) {
		return "", 0, false
	}
	return host, port, true
}

func isLoopbackListenHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "" {
		return false
	}
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func expandHomePath(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// logDaemonReady 在守护进程完成监听后向 stderr 输出一行简洁的启动摘要（供 nervctl logs 查阅）。
func logDaemonReady(role Role, listenURL, tcbURL, udsPath, cfgFile string) {
	parts := []string{fmt.Sprintf("nervd[%s] 就绪: web=%s", role, listenURL)}
	if tcbURL != "" {
		parts = append(parts, "tcb="+tcbURL+"/tcb/confirm")
	}
	if udsPath != "" {
		parts = append(parts, "uds="+udsPath)
	}
	if cfgFile != "" {
		parts = append(parts, "config="+cfgFile)
	}
	fmt.Fprintln(os.Stderr, strings.Join(parts, " "))
}
