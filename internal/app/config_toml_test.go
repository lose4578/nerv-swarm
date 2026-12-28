package app

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
)

func TestTOMLConfigDiscoveryAndPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	// 清理可能干扰测试的环境变量
	for _, k := range []string{
		"NERV_CONFIG", "NERV_LISTEN", "NERV_AUTHORITY_ID", "NERV_OWNER_ID",
		"NERV_SOCKS5_PROXY", "NERV_NO_WEB", "NERV_ALLOWED_HOSTS",
	} {
		t.Setenv(k, "")
	}

	cfgDir := filepath.Join(home, ".config", "nerv")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. 先仅放通用 nervd.toml，验证自动探测命中
	genericTOML := `
authority_id = "hub-generic"
authority_name = "Generic Authority"
owner_id = "owner_toml"

[server]
listen = "127.0.0.1:8100"
allowed_hosts = ["toml.local"]

[nats]
socks5 = "127.0.0.1:1055"
`
	if err := os.WriteFile(filepath.Join(cfgDir, "nervd.toml"), []byte(genericTOML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg1, err := parseRoleFlags(RoleStandalone, nil)
	if err != nil {
		t.Fatalf("自动探测 nervd.toml 失败: %v", err)
	}
	if cfg1.AuthorityID != "hub-generic" || cfg1.ListenAddr != "127.0.0.1:8100" || cfg1.Socks5ProxyURL != "127.0.0.1:1055" {
		t.Fatalf("TOML 字段未生效: %+v", cfg1)
	}
	if len(cfg1.AllowedHosts) != 1 || cfg1.AllowedHosts[0] != "toml.local" {
		t.Fatalf("TOML 数组字段未生效: %+v", cfg1.AllowedHosts)
	}

	// 2. 放入角色专属 standalone.toml，验证优先于 nervd.toml
	roleTOML := `
authority_id = "hub-standalone-role"
owner_id = "owner_role"

[server]
listen = "127.0.0.1:8200"
`
	if err := os.WriteFile(filepath.Join(cfgDir, "standalone.toml"), []byte(roleTOML), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg2, err := parseRoleFlags(RoleStandalone, nil)
	if err != nil {
		t.Fatalf("自动探测 standalone.toml 失败: %v", err)
	}
	if cfg2.AuthorityID != "hub-standalone-role" || cfg2.ListenAddr != "127.0.0.1:8200" {
		t.Fatalf("角色专属 TOML 应优先于 nervd.toml: %+v", cfg2)
	}

	// 3. 验证严格优先级：CLI flag > 环境变量 > TOML > 默认值
	t.Setenv("NERV_LISTEN", "127.0.0.1:8300")
	t.Setenv("NERV_OWNER_ID", "owner_env")
	t.Setenv("NERV_ALLOWED_HOSTS", "env1.local,env2.local")

	cfg3, err := parseRoleFlags(RoleStandalone, []string{"--listen", "127.0.0.1:8400"})
	if err != nil {
		t.Fatalf("优先级合并失败: %v", err)
	}
	if cfg3.ListenAddr != "127.0.0.1:8400" {
		t.Fatalf("CLI flag 应覆盖环境变量与 TOML，期望 127.0.0.1:8400，实际 %s", cfg3.ListenAddr)
	}
	if cfg3.OwnerID != "owner_env" {
		t.Fatalf("环境变量应覆盖 TOML，期望 owner_env，实际 %s", cfg3.OwnerID)
	}
	if cfg3.AuthorityID != "hub-standalone-role" {
		t.Fatalf("未设 CLI/环境变量的项应保留 TOML 值，期望 hub-standalone-role，实际 %s", cfg3.AuthorityID)
	}
	if len(cfg3.AllowedHosts) != 2 || cfg3.AllowedHosts[0] != "env1.local" || cfg3.AllowedHosts[1] != "env2.local" {
		t.Fatalf("环境变量 CSV 应覆盖 TOML，实际 %+v", cfg3.AllowedHosts)
	}

	// 4. 显式 --config 不存在或包含未知配置项必须直接报错
	if _, err := parseRoleFlags(RoleStandalone, []string{"--config", filepath.Join(home, "missing.toml")}); err == nil {
		t.Fatal("显式 --config 指向不存在文件时应报错")
	}
	badTOML := filepath.Join(home, "bad.toml")
	if err := os.WriteFile(badTOML, []byte("unknown_typo_key = 123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parseRoleFlags(RoleStandalone, []string{"--config", badTOML}); err == nil {
		t.Fatal("包含未识别键的 TOML 必须报错")
	}
}

func TestApplySmartOriginDefaults(t *testing.T) {
	validTCB := fstest.MapFS{
		"confirm/index.html": {Data: []byte("ok")},
		"assets/tcb.js":      {Data: []byte("ok")},
	}

	// 1. 回环 IPv4 + 具备 TCB 产物 -> 自动推导主端口 +1 为 tcb-listen 与 origin
	cfg := CommonFlags{
		ListenAddr: "127.0.0.1:7420",
		TCBDistFS:  validTCB,
	}
	applySmartOriginDefaults(&cfg)
	if cfg.TCBListenAddr != "127.0.0.1:7421" || cfg.ConsoleOrigin != "http://127.0.0.1:7420" || cfg.TCBOrigin != "http://127.0.0.1:7421" {
		t.Fatalf("回环智能推导不符预期: listen=%s tcbListen=%s console=%s tcb=%s",
			cfg.ListenAddr, cfg.TCBListenAddr, cfg.ConsoleOrigin, cfg.TCBOrigin)
	}

	// 2. 回环 IPv6 [::1]:8420 -> 推导 [::1]:8421
	cfgV6 := CommonFlags{
		ListenAddr: "[::1]:8420",
		TCBDistDir: "/tmp/tcb",
	}
	applySmartOriginDefaults(&cfgV6)
	if cfgV6.TCBListenAddr != "[::1]:8421" || cfgV6.ConsoleOrigin != "http://[::1]:8420" || cfgV6.TCBOrigin != "http://[::1]:8421" {
		t.Fatalf("IPv6 回环推导不符预期: %+v", cfgV6)
	}

	// 3. 非回环监听（0.0.0.0 / 私网 IP）绝不瞎猜域名与端口
	for _, addr := range []string{"0.0.0.0:7420", "[::]:7420", "100.64.0.10:7420", "127.0.0.1:0"} {
		c := CommonFlags{ListenAddr: addr, TCBDistFS: validTCB}
		applySmartOriginDefaults(&c)
		if c.TCBListenAddr != "" || c.TCBOrigin != "" || c.ConsoleOrigin != "" {
			t.Fatalf("非回环或随机端口 %s 不应自动推导 origin/tcb-listen: %+v", addr, c)
		}
	}

	// 4. 缺少 TCB 产物或启用 --no-web 时不推导
	noTCB := CommonFlags{ListenAddr: "127.0.0.1:7420"}
	applySmartOriginDefaults(&noTCB)
	if noTCB.TCBListenAddr != "" || noTCB.TCBOrigin != "" {
		t.Fatalf("无 TCB 产物时不应推导 TCB 监听: %+v", noTCB)
	}
	noWeb := CommonFlags{ListenAddr: "127.0.0.1:7420", TCBDistFS: validTCB, NoWeb: true}
	applySmartOriginDefaults(&noWeb)
	if noWeb.TCBListenAddr != "" || noWeb.TCBOrigin != "" || noWeb.ConsoleOrigin != "" {
		t.Fatalf("--no-web 时不应推导任何 Web/TCB origin: %+v", noWeb)
	}

	// 5. 显式配置的 tcb-origin 与 tcb-listen 不被覆盖
	explicit := CommonFlags{
		ListenAddr:    "127.0.0.1:7420",
		TCBListenAddr: "127.0.0.1:9421",
		TCBOrigin:     "https://tcb.example.com",
		ConsoleOrigin: "https://console.example.com",
		TCBDistFS:     validTCB,
	}
	applySmartOriginDefaults(&explicit)
	if explicit.TCBListenAddr != "127.0.0.1:9421" || explicit.TCBOrigin != "https://tcb.example.com" || explicit.ConsoleOrigin != "https://console.example.com" {
		t.Fatalf("显式配置不应被推导逻辑覆盖: %+v", explicit)
	}
}

func TestStandaloneDefaultUDSAlignmentAndLengthGuard(t *testing.T) {
	// 短路径 HOME：standalone 默认 UDS 必须对齐 ~/.nerv/nervd.sock
	shortHome := t.TempDir()
	t.Setenv("HOME", shortHome)
	cfg := CommonFlags{DataDir: filepath.Join(shortHome, ".local", "state", "nerv", "standalone")}
	resolveDefaultUDSPath(RoleStandalone, &cfg)
	want := filepath.Join(shortHome, ".nerv", "nervd.sock")
	if len(want) < 100 && cfg.UDSPath != want {
		t.Fatalf("standalone 默认 UDS 应对齐 %s，实际 %s", want, cfg.UDSPath)
	}

	// 超长路径 HOME（>=100 字节）：必须自动迁移至本地运行期目录（<100 字节确定性路径），绝不写出超长 UDS
	longHome := filepath.Join(shortHome, strings.Repeat("a", 95))
	t.Setenv("HOME", longHome)
	cfgLong := CommonFlags{DataDir: filepath.Join(longHome, "data")}
	resolveDefaultUDSPath(RoleStandalone, &cfgLong)
	if cfgLong.UDSPath == "" || len(cfgLong.UDSPath) >= maxDefaultUDSPathLen {
		t.Fatalf("路径 >=100 字节时应回退到运行期短 UDS 路径，实际 %q (len=%d)", cfgLong.UDSPath, len(cfgLong.UDSPath))
	}
	if filepath.Dir(cfgLong.UDSPath) != filepath.Clean(holder.RuntimeUDSDir()) {
		t.Fatalf("超长路径应迁移至运行期目录 %q，实际 %q", holder.RuntimeUDSDir(), cfgLong.UDSPath)
	}
	if !cfgLong.UDSAutoDefault {
		t.Fatalf("自动回退的默认 UDS 应标记 UDSAutoDefault=true")
	}
}

func TestTOMLConfigJoinAndNATSTLSFields(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, k := range []string{
		"NERV_CONFIG", "NERV_HUB_HTTP_URL", "NERV_JOIN_TOKEN", "NERV_BEACON_INTERVAL",
		"NERV_NATS_TLS", "NERV_HUB_NATS_CA", "NERV_BOOTSTRAP_TOKEN",
	} {
		t.Setenv(k, "")
	}

	cfgPath := filepath.Join(home, "node.toml")
	tomlContent := `
hub_http_url = "https://hub.example.com:7420"
beacon_interval = "8s"

[nats]
tls = true
tls_san = ["hub.example.com", "10.0.0.10"]
hub_nats_ca = "~/certs/hub-nats-ca.pem"

[security]
bootstrap_token = "nbt_from_toml"
`
	if err := os.WriteFile(cfgPath, []byte(tomlContent), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := parseRoleFlags(RoleNode, []string{"--config", cfgPath})
	if err != nil {
		t.Fatalf("解析含 Join/TLS 字段的 TOML 失败: %v", err)
	}
	wantCA := filepath.Join(home, "certs", "hub-nats-ca.pem")
	if cfg.HubHTTPURL != "https://hub.example.com:7420" || cfg.BeaconInterval != 8*time.Second {
		t.Fatalf("TOML hub_http_url/beacon_interval 未生效: hub=%q interval=%v", cfg.HubHTTPURL, cfg.BeaconInterval)
	}
	if !cfg.NATSTLS || cfg.HubNATSCAFile != wantCA || len(cfg.NATSTLSSANs) != 2 || cfg.BootstrapToken != "nbt_from_toml" {
		t.Fatalf("TOML NATS TLS / bootstrap_token 未生效: tls=%v ca=%q sans=%v boot=%q",
			cfg.NATSTLS, cfg.HubNATSCAFile, cfg.NATSTLSSANs, cfg.BootstrapToken)
	}

	// 环境变量覆盖 TOML，CLI flag 覆盖环境变量
	t.Setenv("NERV_HUB_HTTP_URL", "https://env-hub.example.com")
	t.Setenv("NERV_BEACON_INTERVAL", "5s")
	t.Setenv("NERV_NATS_TLS", "false")
	t.Setenv("NERV_HUB_NATS_CA", filepath.Join(home, "env-ca.pem"))
	t.Setenv("NERV_JOIN_TOKEN", "njt_from_env")

	cfgEnv, err := parseRoleFlags(RoleNode, []string{"--config", cfgPath, "--hub", "https://cli-hub.example.com"})
	if err != nil {
		t.Fatalf("环境变量与 CLI 覆盖失败: %v", err)
	}
	if cfgEnv.HubHTTPURL != "https://cli-hub.example.com" || cfgEnv.BeaconInterval != 5*time.Second ||
		cfgEnv.NATSTLS || cfgEnv.HubNATSCAFile != filepath.Join(home, "env-ca.pem") || cfgEnv.JoinToken != "njt_from_env" {
		t.Fatalf("优先级合并异常: %+v", cfgEnv)
	}

	// 非法 beacon_interval 必须直接报错
	badCfg := filepath.Join(home, "bad-beacon.toml")
	if err := os.WriteFile(badCfg, []byte("beacon_interval = \"not-a-duration\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := parseRoleFlags(RoleNode, []string{"--config", badCfg}); err == nil {
		t.Fatal("非法 beacon_interval 必须报错")
	}
}
