package mesh

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestAutoNATSTLSLeafNodePersistenceAndWrongCAReject(t *testing.T) {
	ctx := context.Background()
	hubStore := t.TempDir()

	// 1. Hub 自动生成 ECDSA P-256 Root CA + Server 证书
	hub, err := NewTransport(Config{
		Role:           RoleHub,
		NodeID:         "hub-tls",
		OwnerID:        "owner-tls",
		AuthorityID:    "auth-tls",
		StoreDir:       hubStore,
		LeafListenHost: "127.0.0.1",
		LeafListenPort: -1,
		TLS:            &TLSOptions{Enabled: true},
	})
	if err != nil {
		t.Fatalf("NewTransport hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("Start hub TLS 失败: %v", err)
	}
	caPEM1 := hub.TLSCAPEM()
	if len(caPEM1) == 0 {
		t.Fatal("启用 TLS 后 TLSCAPEM() 不得为空")
	}
	// 验证私钥文件权限为 0600
	for _, keyName := range []string{"ca.key", "server.key"} {
		info, err := os.Stat(filepath.Join(hubStore, "tls", keyName))
		if err != nil {
			t.Fatalf("缺少持久化密钥 %s: %v", keyName, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("密钥 %s 权限必须为 0600，实际 %o", keyName, perm)
		}
	}

	// 2. 重启 Hub 必须复用既有 CA 与 Server 证书
	srvCertBefore, err := os.ReadFile(filepath.Join(hubStore, "tls", "server.crt"))
	if err != nil {
		t.Fatal(err)
	}
	_ = hub.Close(ctx)

	hub2, err := NewTransport(Config{
		Role:           RoleHub,
		NodeID:         "hub-tls",
		OwnerID:        "owner-tls",
		AuthorityID:    "auth-tls",
		StoreDir:       hubStore,
		LeafListenHost: "127.0.0.1",
		LeafListenPort: -1,
		TLS:            &TLSOptions{Enabled: true},
	})
	if err != nil {
		t.Fatalf("重启 NewTransport hub 失败: %v", err)
	}
	if err := hub2.Start(ctx); err != nil {
		t.Fatalf("重启 Start hub TLS 失败: %v", err)
	}
	defer func() { _ = hub2.Close(context.Background()) }()

	if !bytes.Equal(caPEM1, hub2.TLSCAPEM()) {
		t.Fatal("Hub 重启后必须复用同一持久化 Root CA")
	}
	srvCertAfter, err := os.ReadFile(filepath.Join(hubStore, "tls", "server.crt"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(srvCertBefore, srvCertAfter) {
		t.Fatal("Hub 重启后必须复用同一持久化 Server 证书")
	}

	leafURL := fmt.Sprintf("nats-leaf://%s:%s@127.0.0.1:%d", hub2.cfg.SequencerUser, hub2.cfg.SequencerPassword, hub2.LeafNodePort())

	// 3. Node 携带正确 Hub CA 文件（--hub-nats-ca）连接加密 LeafNode 应成功并互通 KV
	caFile := filepath.Join(t.TempDir(), "hub-ca.pem")
	if err := os.WriteFile(caFile, hub2.TLSCAPEM(), 0o644); err != nil {
		t.Fatal(err)
	}
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-tls-1",
		OwnerID:            "owner-tls",
		AuthorityID:        "auth-tls",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
		HubJetStreamDomain: hub2.cfg.JetStreamDomain,
		HubAuthorityID:     hub2.cfg.AuthorityID,
		TLS:                &TLSOptions{HubCAFile: caFile},
	})
	if err != nil {
		t.Fatalf("NewTransport node 失败: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("Node 携带正确 CA 连接 TLS LeafNode 失败: %v", err)
	}
	defer func() { _ = node.Close(context.Background()) }()

	if _, err := hub2.KVStore().Put(ctx, "tls_verify_bucket", "k1", []byte("encrypted-ok")); err != nil {
		t.Fatalf("Hub 写 KV 失败: %v", err)
	}
	ent, err := node.KVStore().Get(ctx, "tls_verify_bucket", "k1")
	if err != nil || string(ent.Value) != "encrypted-ok" {
		t.Fatalf("Node 经 TLS LeafNode 读 Hub KV 异常: ent=%+v err=%v", ent, err)
	}

	// 4. 错误 CA 必须 fail-closed 拒绝建链
	wrongCAPEM := generateUntrustedCAPEM(t)
	badNode, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-tls-bad",
		OwnerID:            "owner-tls",
		AuthorityID:        "auth-tls",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
		HubJetStreamDomain: hub2.cfg.JetStreamDomain,
		HubAuthorityID:     hub2.cfg.AuthorityID,
		RequestTimeout:     500 * time.Millisecond,
		TLS:                &TLSOptions{HubCAPEM: wrongCAPEM},
	})
	if err != nil {
		t.Fatalf("NewTransport badNode 失败: %v", err)
	}
	badCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	if err := badNode.Start(badCtx); err == nil {
		_ = badNode.Close(context.Background())
		t.Fatal("错误 Root CA 连接 TLS LeafNode 必须 fail-closed 失败")
	}
}

func TestCustomNATSTLSAndSOCKS5SNIPreservation(t *testing.T) {
	ctx := context.Background()
	certDir := t.TempDir()
	// 签发仅含特定 DNS SAN "hub.sni.test"（不含 127.0.0.1）的自定义证书，
	// 严格证明经 SOCKS5 代理重写到 127.0.0.1 桥接端口时，RemoteLeafOpts.TLSConfig.ServerName 仍保持原始主机名！
	caPEM, srvCertPEM, srvKeyPEM := generateCustomCertBundle(t, []string{"hub.sni.test", "localhost"}, nil)
	caPath := filepath.Join(certDir, "ca.crt")
	certPath := filepath.Join(certDir, "server.crt")
	keyPath := filepath.Join(certDir, "server.key")
	if err := os.WriteFile(caPath, caPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, srvCertPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, srvKeyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	hub, err := NewTransport(Config{
		Role:           RoleHub,
		NodeID:         "hub-sni",
		OwnerID:        "owner-sni",
		AuthorityID:    "auth-sni",
		StoreDir:       t.TempDir(),
		ListenHost:     "localhost",
		LeafListenHost: "127.0.0.1",
		LeafListenPort: -1,
		TLS: &TLSOptions{
			CertFile: certPath,
			KeyFile:  keyPath,
			CAFile:   caPath,
		},
	})
	if err != nil {
		t.Fatalf("NewTransport custom TLS hub 失败: %v", err)
	}
	if err := hub.Start(ctx); err != nil {
		t.Fatalf("Start custom TLS hub 失败: %v", err)
	}
	defer func() { _ = hub.Close(context.Background()) }()

	// 启动本地测试 SOCKS5 代理：把目标 "hub.sni.test:<leafPort>" 转发至真实 Hub 127.0.0.1:<leafPort>
	realLeafAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(hub.LeafNodePort()))
	proxyAddr := startMappingSOCKS5Server(t, map[string]string{
		net.JoinHostPort("hub.sni.test", strconv.Itoa(hub.LeafNodePort())): realLeafAddr,
	})

	leafURL := fmt.Sprintf("nats-leaf://%s:%s@hub.sni.test:%d", hub.cfg.SequencerUser, hub.cfg.SequencerPassword, hub.LeafNodePort())
	node, err := NewTransport(Config{
		Role:               RoleNode,
		NodeID:             "node-sni-1",
		OwnerID:            "owner-sni",
		AuthorityID:        "auth-sni",
		StoreDir:           t.TempDir(),
		LeafRemotes:        []LeafRemoteConfig{{URL: leafURL}},
		HubJetStreamDomain: hub.cfg.JetStreamDomain,
		HubAuthorityID:     hub.cfg.AuthorityID,
		Socks5ProxyURL:     proxyAddr,
		TLS:                &TLSOptions{HubCAPEM: hub.TLSCAPEM()},
	})
	if err != nil {
		t.Fatalf("NewTransport node 失败: %v", err)
	}
	if err := node.Start(ctx); err != nil {
		t.Fatalf("经 SOCKS5 代理连接自定义 SNI TLS LeafNode 失败（若 ServerName 被改写为 127.0.0.1 将必败）: %v", err)
	}
	defer func() { _ = node.Close(context.Background()) }()

	if _, err := hub.KVStore().Put(ctx, "sni_bucket", "ok", []byte("yes")); err != nil {
		t.Fatal(err)
	}
	ent, err := node.KVStore().Get(ctx, "sni_bucket", "ok")
	if err != nil || string(ent.Value) != "yes" {
		t.Fatalf("SOCKS5 + TLS LeafNode 读写异常: ent=%+v err=%v", ent, err)
	}
}

func generateUntrustedCAPEM(t *testing.T) []byte {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(999),
		Subject:               pkix.Name{CommonName: "untrusted-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func generateCustomCertBundle(t *testing.T, dnsNames []string, ips []net.IP) (caPEM, certPEM, keyPEM []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(100),
		Subject:               pkix.Name{CommonName: "custom-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(101),
		Subject:               pkix.Name{CommonName: "hub.sni.test"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})
}

// startMappingSOCKS5Server 启动最小无认证 SOCKS5 服务器，支持将域名目标映射到测试真实地址。
func startMappingSOCKS5Server(t *testing.T, rewrites map[string]string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				hdr := make([]byte, 2)
				if _, err := io.ReadFull(conn, hdr); err != nil || hdr[0] != 0x05 {
					return
				}
				methods := make([]byte, int(hdr[1]))
				if _, err := io.ReadFull(conn, methods); err != nil {
					return
				}
				_, _ = conn.Write([]byte{0x05, 0x00})

				req := make([]byte, 4)
				if _, err := io.ReadFull(conn, req); err != nil || req[0] != 0x05 || req[1] != 0x01 {
					return
				}
				var host string
				switch req[3] {
				case 0x01:
					b := make([]byte, 4)
					if _, err := io.ReadFull(conn, b); err != nil {
						return
					}
					host = net.IP(b).String()
				case 0x03:
					lb := make([]byte, 1)
					if _, err := io.ReadFull(conn, lb); err != nil {
						return
					}
					b := make([]byte, int(lb[0]))
					if _, err := io.ReadFull(conn, b); err != nil {
						return
					}
					host = string(b)
				case 0x04:
					b := make([]byte, 16)
					if _, err := io.ReadFull(conn, b); err != nil {
						return
					}
					host = net.IP(b).String()
				default:
					return
				}
				pb := make([]byte, 2)
				if _, err := io.ReadFull(conn, pb); err != nil {
					return
				}
				port := binary.BigEndian.Uint16(pb)
				target := net.JoinHostPort(host, strconv.Itoa(int(port)))
				if mapped, ok := rewrites[target]; ok {
					target = mapped
				}
				up, err := net.DialTimeout("tcp", target, 5*time.Second)
				if err != nil {
					_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
					return
				}
				defer up.Close()
				_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, conn); done <- struct{}{} }()
				go func() { _, _ = io.Copy(conn, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()
	return ln.Addr().String()
}
