package mesh

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// TLSOptions 控制嵌入式 NATS Client 与 LeafNode 的传输层 TLS 配置。
// 当 mesh.Config.TLS 为 nil 时保持明文模式，兼容全部现有本地部署与单测。
type TLSOptions struct {
	// Enabled 开启本机嵌入式 NATS 服务端与 LeafNode 服务端 TLS。
	// 若 CertFile 与 KeyFile 均留空，则在 <StoreDir>/tls/ 自动生成持久 ECDSA P-256 Root CA 与 Server 证书。
	Enabled bool
	// CertFile / KeyFile / CAFile 自定义服务端证书、私钥与根 CA PEM 文件路径。
	CertFile string
	KeyFile  string
	CAFile   string
	// ExtraSANs 附加写入自动签发 Server 证书的 DNS/IP SAN 列表（对应 --nats-tls-san）。
	ExtraSANs []string
	// HubCAFile Node 侧外拨 Hub LeafNode 时用于 fail-closed 校验证书的 Root CA PEM 文件路径（--hub-nats-ca）。
	HubCAFile string
	// HubCAPEM Node 侧直接注入的上游 Hub Root CA PEM 字节（如由 Join Token 自动下发）。
	HubCAPEM []byte
}

type resolvedTLS struct {
	serverTLS      *tls.Config
	localClientTLS *tls.Config
	caPEM          []byte
	hubRootCAs     *x509.CertPool
}

// resolveTLSConfig 根据 TLSOptions 准备服务端/本机客户端/LeafNode 外拨 TLS 配置。
func resolveTLSConfig(cfg Config) (*resolvedTLS, error) {
	opt := cfg.TLS
	if opt == nil {
		return nil, nil
	}

	res := &resolvedTLS{}

	hasCustomCert := strings.TrimSpace(opt.CertFile) != "" || strings.TrimSpace(opt.KeyFile) != ""
	if opt.Enabled || hasCustomCert {
		var (
			cert  tls.Certificate
			caPEM []byte
			err   error
		)
		if hasCustomCert {
			cert, caPEM, err = loadCustomServerTLS(opt.CertFile, opt.KeyFile, opt.CAFile)
		} else {
			cert, caPEM, err = ensureAutoServerTLS(cfg, opt.ExtraSANs)
		}
		if err != nil {
			return nil, err
		}

		rootPool := x509.NewCertPool()
		if !rootPool.AppendCertsFromPEM(caPEM) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "解析 NATS TLS CA PEM 失败")
		}

		res.caPEM = slices.Clone(caPEM)
		res.serverTLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}
		res.localClientTLS = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    rootPool,
			ServerName: localDialServerName(cfg.ListenHost),
		}
	}

	// Node 外拨 Hub LeafNode 的 Root CA 校验池（fail-closed）
	var hubCAPEM []byte
	if len(opt.HubCAPEM) > 0 {
		hubCAPEM = slices.Clone(opt.HubCAPEM)
	} else if caFile := strings.TrimSpace(opt.HubCAFile); caFile != "" {
		raw, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("读取 --hub-nats-ca 文件 %s 失败: %w", caFile, err)
		}
		hubCAPEM = raw
	}
	if len(hubCAPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(hubCAPEM) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "解析 Hub NATS CA PEM 失败（非有效 X.509 PEM）")
		}
		res.hubRootCAs = pool
	}

	if res.serverTLS == nil && res.hubRootCAs == nil {
		return nil, nil
	}
	return res, nil
}

func loadCustomServerTLS(certFile, keyFile, caFile string) (tls.Certificate, []byte, error) {
	cf := strings.TrimSpace(certFile)
	kf := strings.TrimSpace(keyFile)
	if cf == "" || kf == "" {
		return tls.Certificate{}, nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"自定义 NATS TLS 模式必须同时提供 --nats-tls-cert 与 --nats-tls-key",
		)
	}
	cert, err := tls.LoadX509KeyPair(cf, kf)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("加载自定义 NATS TLS 证书/私钥失败: %w", err)
	}
	var caPEM []byte
	if ca := strings.TrimSpace(caFile); ca != "" {
		caPEM, err = os.ReadFile(ca)
		if err != nil {
			return tls.Certificate{}, nil, fmt.Errorf("读取自定义 NATS TLS CA %s 失败: %w", ca, err)
		}
	} else {
		// 未单独提供 CA 时回退读取服务端证书链（适配自签名证书场景）
		caPEM, err = os.ReadFile(cf)
		if err != nil {
			return tls.Certificate{}, nil, fmt.Errorf("读取服务端证书 %s 失败: %w", cf, err)
		}
	}
	return cert, caPEM, nil
}

// ensureAutoServerTLS 在 <StoreDir>/tls/ 下自动生成或复用持久 ECDSA P-256 Root CA 与 Server 证书。
func ensureAutoServerTLS(cfg Config, extraSANs []string) (tls.Certificate, []byte, error) {
	tlsDir := filepath.Join(cfg.StoreDir, "tls")
	if err := os.MkdirAll(tlsDir, 0o700); err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("创建 NATS TLS 目录失败: %w", err)
	}

	caCertPath := filepath.Join(tlsDir, "ca.crt")
	caKeyPath := filepath.Join(tlsDir, "ca.key")
	srvCertPath := filepath.Join(tlsDir, "server.crt")
	srvKeyPath := filepath.Join(tlsDir, "server.key")

	dnsSANs, ipSANs := collectServerSANs(cfg, extraSANs)

	// 若持久化的 CA 与 Server 证书均存在且覆盖所需 SAN，直接复用（保证集群重启信任链不漂移）
	if cert, caPEM, ok := tryLoadExistingAutoTLS(caCertPath, caKeyPath, srvCertPath, srvKeyPath, extraSANs); ok {
		return cert, caPEM, nil
	}

	caCert, caKey, caPEM, err := loadOrGenerateRootCA(caCertPath, caKeyPath, cfg.AuthorityID)
	if err != nil {
		return tls.Certificate{}, nil, err
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("生成 NATS Server ECDSA 私钥失败: %w", err)
	}
	serial, err := randomSerialNumber()
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   cfg.NodeID,
			Organization: []string{"nerv-mesh"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(3 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsSANs,
		IPAddresses:           ipSANs,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("签发 NATS Server 证书失败: %w", err)
	}
	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("编码 NATS Server 私钥失败: %w", err)
	}
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := writeFileMode(srvCertPath, srvCertPEM, 0o644); err != nil {
		return tls.Certificate{}, nil, err
	}
	if err := writeFileMode(srvKeyPath, srvKeyPEM, 0o600); err != nil {
		return tls.Certificate{}, nil, err
	}

	cert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("装载 NATS Server 证书对失败: %w", err)
	}
	return cert, caPEM, nil
}

func tryLoadExistingAutoTLS(caCertPath, caKeyPath, srvCertPath, srvKeyPath string, requiredExtraSANs []string) (tls.Certificate, []byte, bool) {
	caPEM, err := os.ReadFile(caCertPath)
	if err != nil {
		return tls.Certificate{}, nil, false
	}
	if _, err := os.Stat(caKeyPath); err != nil {
		return tls.Certificate{}, nil, false
	}
	cert, err := tls.LoadX509KeyPair(srvCertPath, srvKeyPath)
	if err != nil || len(cert.Certificate) == 0 {
		return tls.Certificate{}, nil, false
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return tls.Certificate{}, nil, false
	}
	now := time.Now().UTC()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter.Add(-24*time.Hour)) {
		return tls.Certificate{}, nil, false
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return tls.Certificate{}, nil, false
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:       pool,
		CurrentTime: now,
		KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return tls.Certificate{}, nil, false
	}
	// 若用户新增了 --nats-tls-san，则沿用同一 Root CA 重签 Server 证书以覆盖新 SAN
	for _, san := range requiredExtraSANs {
		s := strings.TrimSpace(san)
		if s == "" {
			continue
		}
		if err := leaf.VerifyHostname(s); err != nil {
			return tls.Certificate{}, nil, false
		}
	}
	return cert, caPEM, true
}

func loadOrGenerateRootCA(caCertPath, caKeyPath, authorityID string) (*x509.Certificate, *ecdsa.PrivateKey, []byte, error) {
	if caPEM, err := os.ReadFile(caCertPath); err == nil {
		if keyPEM, kErr := os.ReadFile(caKeyPath); kErr == nil {
			certBlock, _ := pem.Decode(caPEM)
			keyBlock, _ := pem.Decode(keyPEM)
			if certBlock != nil && keyBlock != nil {
				if caCert, cErr := x509.ParseCertificate(certBlock.Bytes); cErr == nil {
					if caKey, pkErr := parseECPrivateKey(keyBlock.Bytes); pkErr == nil {
						return caCert, caKey, caPEM, nil
					}
				}
			}
		}
	}

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("生成 NATS Root CA 私钥失败: %w", err)
	}
	serial, err := randomSerialNumber()
	if err != nil {
		return nil, nil, nil, err
	}
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "nerv-nats-ca-" + authorityID,
			Organization: []string{"nerv-mesh"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("自签 NATS Root CA 失败: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, nil, nil, err
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caKeyDER, err := x509.MarshalECPrivateKey(caKey)
	if err != nil {
		return nil, nil, nil, err
	}
	caKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: caKeyDER})

	if err := writeFileMode(caCertPath, caPEM, 0o644); err != nil {
		return nil, nil, nil, err
	}
	if err := writeFileMode(caKeyPath, caKeyPEM, 0o600); err != nil {
		return nil, nil, nil, err
	}
	return caCert, caKey, caPEM, nil
}

func parseECPrivateKey(der []byte) (*ecdsa.PrivateKey, error) {
	if k, err := x509.ParseECPrivateKey(der); err == nil {
		return k, nil
	}
	anyKey, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, err
	}
	ecKey, ok := anyKey.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("CA 私钥不是 ECDSA 密钥")
	}
	return ecKey, nil
}

func collectServerSANs(cfg Config, extraSANs []string) ([]string, []net.IP) {
	dnsSet := make(map[string]struct{})
	ipSet := make(map[string]net.IP)

	addEntry := func(raw string) {
		s := strings.TrimSpace(raw)
		if s == "" {
			return
		}
		if ip := net.ParseIP(s); ip != nil {
			if ip.IsUnspecified() {
				return
			}
			ipSet[ip.String()] = ip
			return
		}
		dnsSet[s] = struct{}{}
	}

	addEntry("localhost")
	addEntry("127.0.0.1")
	addEntry("::1")
	addEntry(cfg.NodeID)
	addEntry(cfg.ListenHost)
	addEntry(cfg.LeafListenHost)
	if hostname, err := os.Hostname(); err == nil {
		addEntry(hostname)
	}
	if ifAddrs, err := net.InterfaceAddrs(); err == nil {
		for _, a := range ifAddrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil && !ipNet.IP.IsUnspecified() {
				ipSet[ipNet.IP.String()] = ipNet.IP
			}
		}
	}
	for _, s := range extraSANs {
		addEntry(s)
	}

	dnsList := make([]string, 0, len(dnsSet))
	for d := range dnsSet {
		dnsList = append(dnsList, d)
	}
	slices.Sort(dnsList)

	ipList := make([]net.IP, 0, len(ipSet))
	ipKeys := make([]string, 0, len(ipSet))
	for k := range ipSet {
		ipKeys = append(ipKeys, k)
	}
	slices.Sort(ipKeys)
	for _, k := range ipKeys {
		ipList = append(ipList, ipSet[k])
	}
	return dnsList, ipList
}

func localDialServerName(listenHost string) string {
	h := strings.TrimSpace(listenHost)
	if h == "" {
		return "127.0.0.1"
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsUnspecified() {
		return "127.0.0.1"
	}
	return h
}

func randomSerialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("生成证书随机序列号失败: %w", err)
	}
	if n.Sign() <= 0 {
		n.SetInt64(1)
	}
	return n, nil
}

func writeFileMode(path string, data []byte, mode os.FileMode) error {
	if err := os.WriteFile(path, data, mode); err != nil {
		return err
	}
	return os.Chmod(path, mode)
}
