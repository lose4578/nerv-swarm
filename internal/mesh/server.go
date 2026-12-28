package mesh

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.MeshTransport = (*Transport)(nil)

const (
	beaconSubjectPrefix = "nerv.mesh.beacon."
	beaconKVBucket      = "nerv_mesh_beacons"
)

// Transport 实现 M1 顶层 spi.MeshTransport 门面，托管嵌入式 NATS JetStream 2.12.15、
// AuthorityLog、KVStore、ControlBus 与 PeerTransfer。
type Transport struct {
	cfg Config

	mu          sync.RWMutex
	started     bool
	closed      bool
	srv         *server.Server
	leafPort    int
	seqConn     *nats.Conn
	clientConn  *nats.Conn
	seqJS       jetstream.JetStream
	sharedJS    jetstream.JetStream
	authLog     *NATSAuthorityLog
	kvStore     *NATSKVStore
	controlBus  *NATSControlBus
	peerXfer    *HTTPPeerTransfer
	localNode   *nervv1.Node
	ownerToAcct map[string]string // owner_id -> NATS Account Name
	leafProxies []*leafProxyBridge
	tlsState    *resolvedTLS
	// forceLeafProxyForLoopback 仅供单元测试在 127.0.0.1 上验证完整 LeafNode->SOCKS5 转发链路。
	forceLeafProxyForLoopback bool
}

// NewTransport 校验配置并创建未启动的 M1 Transport 实例（供 internal/app 组合根调用）。
func NewTransport(cfg Config) (*Transport, error) {
	if err := cfg.normalizeAndValidate(); err != nil {
		return nil, err
	}
	pt, err := NewHTTPPeerTransfer(cfg.PeerListenAddr, cfg.HubVerifyPubKey, cfg.Socks5ProxyURL, cfg.MaxTransferBytes, cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}
	hostname, _ := os.Hostname()
	t := &Transport{
		cfg:         cfg,
		peerXfer:    pt,
		ownerToAcct: make(map[string]string),
		localNode: &nervv1.Node{
			NodeId:         cfg.NodeID,
			OwnerId:        cfg.OwnerID,
			Track:          cfg.Track,
			State:          nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
			NodeStateEpoch: 1,
			Online:         false,
			LocalTrustOnly: cfg.Role == RoleStandalone,
			Beacon: &nervv1.NodeBeacon{
				NodeId:          cfg.NodeID,
				Hostname:        hostname,
				Os:              runtime.GOOS,
				Arch:            runtime.GOARCH,
				ProtocolVersion: "1.0.0",
			},
		},
	}
	return t, nil
}

// Start 启动嵌入式 NATS JetStream 2.12.15 服务器、内部连接、ControlBus 与 PeerTransfer 监听器。
func (t *Transport) Start(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.started {
		return nil
	}
	if t.closed {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "MeshTransport 已关闭，不可重复启动")
	}

	jsDir := filepath.Join(t.cfg.StoreDir, "jetstream")
	if err := os.MkdirAll(jsDir, 0o700); err != nil {
		return err
	}

	tlsState, err := resolveTLSConfig(t.cfg)
	if err != nil {
		return err
	}
	t.tlsState = tlsState

	opts, leafPort, leafProxies, err := t.buildServerOptions(jsDir)
	if err != nil {
		return err
	}
	closeLeafProxies := func() {
		for _, lp := range leafProxies {
			_ = lp.Close()
		}
	}

	srv, err := server.NewServer(opts)
	if err != nil {
		closeLeafProxies()
		return err
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		closeLeafProxies()
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "嵌入式 NATS JetStream 启动超时")
	}

	// 同 Hub 多自然人账户模式下，为每个 Owner 独立 Account 启用隔离 JetStream 存储域
	for _, acctName := range t.ownerToAcct {
		acc, err := srv.LookupAccount(acctName)
		if err != nil {
			srv.Shutdown()
			closeLeafProxies()
			return fmt.Errorf("查找 Owner Account %q 失败: %w", acctName, err)
		}
		if !acc.JetStreamEnabled() {
			if err := acc.EnableJetStream(nil, nil); err != nil {
				srv.Shutdown()
				closeLeafProxies()
				return fmt.Errorf("为 Owner Account %q 启用 JetStream 失败: %w", acctName, err)
			}
		}
	}

	seqUser, seqPass, cliUser, cliPass := t.primaryCredentials()
	dialOpts, err := t.clientDialOptions()
	if err != nil {
		srv.Shutdown()
		closeLeafProxies()
		return err
	}

	seqConnOpts := append([]nats.Option{nats.UserInfo(seqUser, seqPass)}, dialOpts...)
	seqConn, err := nats.Connect(srv.ClientURL(), seqConnOpts...)
	if err != nil {
		srv.Shutdown()
		closeLeafProxies()
		return fmt.Errorf("连接定序器 NATS 会话失败: %w", err)
	}

	cliConnOpts := append([]nats.Option{nats.UserInfo(cliUser, cliPass)}, dialOpts...)
	cliConn, err := nats.Connect(srv.ClientURL(), cliConnOpts...)
	if err != nil {
		seqConn.Close()
		srv.Shutdown()
		closeLeafProxies()
		return fmt.Errorf("连接受限客户端 NATS 会话失败: %w", err)
	}

	seqJS, err := jetstream.New(seqConn, jetstream.WithDefaultTimeout(t.cfg.RequestTimeout))
	if err != nil {
		cliConn.Close()
		seqConn.Close()
		srv.Shutdown()
		closeLeafProxies()
		return err
	}

	if err := t.peerXfer.Start(); err != nil {
		cliConn.Close()
		seqConn.Close()
		srv.Shutdown()
		closeLeafProxies()
		return err
	}

	// 若配置了 LeafRemotes（Node 角色），等待 LeafNode 建链成功（兼容高 RTT DERP/SOCKS5 冷链）
	leafReadyBudget := max(20*time.Second, t.cfg.RequestTimeout*2)
	if len(t.cfg.LeafRemotes) > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, leafReadyBudget)
		defer cancel()
		for srv.NumLeafNodes() < 1 {
			select {
			case <-waitCtx.Done():
				_ = t.peerXfer.Close(context.Background())
				cliConn.Close()
				seqConn.Close()
				srv.Shutdown()
				closeLeafProxies()
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "LeafNode 连接上游 Hub 超时")
			case <-time.After(30 * time.Millisecond):
			}
		}
	}

	// Node 角色若声明了 HubJetStreamDomain，则 ControlBus 与 KVStore 经 LeafNode 透明对接 Hub 域
	sharedJS := seqJS
	ctlAuthID := t.cfg.AuthorityID
	if t.cfg.Role == RoleNode && t.cfg.HubJetStreamDomain != "" {
		crossDomainTimeout := max(15*time.Second, t.cfg.RequestTimeout)
		sharedJS, err = jetstream.NewWithDomain(seqConn, t.cfg.HubJetStreamDomain, jetstream.WithDefaultTimeout(crossDomainTimeout))
		if err != nil {
			_ = t.peerXfer.Close(context.Background())
			cliConn.Close()
			seqConn.Close()
			srv.Shutdown()
			closeLeafProxies()
			return fmt.Errorf("初始化跨 Hub 域 %q JetStream 失败: %w", t.cfg.HubJetStreamDomain, err)
		}
		// 强制等待上游 Hub 的 $JS.<HubDomain>.API.> 兴趣与 _INBOX.> 回包路由完成异步传播，
		// 彻底消除高 RTT（如 DERP 400-1100ms）下首条跨域 JetStream API 请求静默丢包超时。
		if err := waitHubJetStreamReady(ctx, sharedJS, leafReadyBudget); err != nil {
			_ = t.peerXfer.Close(context.Background())
			cliConn.Close()
			seqConn.Close()
			srv.Shutdown()
			closeLeafProxies()
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "等待上游 Hub JetStream 域 %q 兴趣就绪超时: %v", t.cfg.HubJetStreamDomain, err)
		}
		if t.cfg.HubAuthorityID != "" {
			ctlAuthID = t.cfg.HubAuthorityID
		}
	}

	t.srv = srv
	t.leafPort = leafPort
	t.leafProxies = leafProxies
	t.seqConn = seqConn
	t.clientConn = cliConn
	t.seqJS = seqJS
	t.sharedJS = sharedJS
	t.authLog = NewNATSAuthorityLog(seqJS)
	t.kvStore = NewNATSKVStore(sharedJS)
	t.controlBus = NewNATSControlBus(seqConn, cliConn, sharedJS, ctlAuthID, t.cfg.ControlStreamPrefix, t.cfg.RequestTimeout)
	t.localNode.Online = true
	t.localNode.UpdatedAt = timestamppb.Now()
	t.started = true
	return nil
}

// waitHubJetStreamReady 在总预算内以短单次探测轮询上游 Hub JetStream AccountInfo，
// 实证 $JS.<HubDomain>.API.> 订阅兴趣与 _INBOX.> 回包路由均已传播就绪后才放行 Start 返回。
func waitHubJetStreamReady(ctx context.Context, js jetstream.JetStream, budget time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	var lastErr error
	for {
		probeCtx, probeCancel := context.WithTimeout(waitCtx, 3*time.Second)
		_, err := js.AccountInfo(probeCtx)
		probeCancel()
		if err == nil {
			return nil
		}
		lastErr = err
		select {
		case <-waitCtx.Done():
			if lastErr != nil {
				return lastErr
			}
			return waitCtx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// Close 优雅关闭 P2P 监听器、NATS 连接与嵌入式 JetStream 服务器。
func (t *Transport) Close(ctx context.Context) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.started = false
	if t.localNode != nil {
		t.localNode.Online = false
	}
	srv := t.srv
	seqConn := t.seqConn
	cliConn := t.clientConn
	px := t.peerXfer
	leafProxies := t.leafProxies
	t.leafProxies = nil
	t.mu.Unlock()

	if px != nil {
		_ = px.Close(ctx)
	}
	if cliConn != nil {
		cliConn.Close()
	}
	if seqConn != nil {
		seqConn.Close()
	}
	if srv != nil {
		srv.Shutdown()
	}
	for _, lp := range leafProxies {
		_ = lp.Close()
	}
	return nil
}

func (t *Transport) buildServerOptions(jsDir string) (*server.Options, int, []*leafProxyBridge, error) {
	opts := &server.Options{
		ServerName:      sanitizeDomain("nerv_" + t.cfg.NodeID),
		Host:            t.cfg.ListenHost,
		Port:            t.cfg.ListenPort,
		JetStream:       true,
		StoreDir:        jsDir,
		JetStreamDomain: t.cfg.JetStreamDomain,
		SyncAlways:      t.cfg.SyncAlways,
		NoLog:           true,
		NoSigs:          true,
	}

	if t.tlsState != nil && t.tlsState.serverTLS != nil {
		opts.TLS = true
		opts.TLSConfig = t.tlsState.serverTLS.Clone()
		opts.TLSTimeout = 10
	}

	var leafPort int
	if t.cfg.Role == RoleHub && t.cfg.LeafListenPort != 0 {
		host := t.cfg.LeafListenHost
		if host == "" {
			host = "127.0.0.1"
		}
		port := t.cfg.LeafListenPort
		if port < 0 {
			ln, err := net.Listen("tcp", host+":0")
			if err != nil {
				return nil, 0, nil, err
			}
			port = ln.Addr().(*net.TCPAddr).Port
			_ = ln.Close()
		}
		opts.LeafNode.Host = host
		opts.LeafNode.Port = port
		if t.tlsState != nil && t.tlsState.serverTLS != nil {
			opts.LeafNode.TLSConfig = t.tlsState.serverTLS.Clone()
			opts.LeafNode.TLSTimeout = 10
		}
		leafPort = port
	}

	var leafProxies []*leafProxyBridge
	cleanupProxies := func() {
		for _, lp := range leafProxies {
			_ = lp.Close()
		}
	}

	if len(t.cfg.LeafRemotes) > 0 {
		var socksDial func(ctx context.Context, network, addr string) (net.Conn, error)
		if strings.TrimSpace(t.cfg.Socks5ProxyURL) != "" {
			var derr error
			socksDial, derr = buildContextDialer(t.cfg.Socks5ProxyURL, t.cfg.RequestTimeout)
			if derr != nil {
				return nil, 0, nil, derr
			}
		}

		remotes := make([]*server.RemoteLeafOpts, 0, len(t.cfg.LeafRemotes))
		for _, r := range t.cfg.LeafRemotes {
			u, err := url.Parse(r.URL)
			if err != nil {
				cleanupProxies()
				return nil, 0, nil, fmt.Errorf("解析 LeafRemote URL %q 失败: %w", r.URL, err)
			}
			// 在任何 SOCKS5 代理桥地址重写前捕获原始 Hub 主机名，用于固定 TLS SNI 与证书 SAN 校验。
			origHost := u.Hostname()
			// 当配置了 SOCKS5 代理且目标为非回环地址时，起本机 TCP->SOCKS5 桥接转发，
			// 让嵌入式 nats-server 外拨 LeafNode 透明穿透 SOCKS5（如 l20x-2 127.0.0.1:1055）。
			if socksDial != nil && (t.forceLeafProxyForLoopback || !isLoopbackHost(origHost)) {
				targetHostPort := u.Host
				if _, _, splitErr := net.SplitHostPort(targetHostPort); splitErr != nil {
					targetHostPort = net.JoinHostPort(origHost, "7422")
				}
				bridge, berr := startLeafProxyBridge(targetHostPort, socksDial)
				if berr != nil {
					cleanupProxies()
					return nil, 0, nil, fmt.Errorf("启动 LeafNode SOCKS5 转发桥失败: %w", berr)
				}
				leafProxies = append(leafProxies, bridge)
				rewritten := *u
				rewritten.Host = bridge.Addr()
				u = &rewritten
			}
			remoteOpt := &server.RemoteLeafOpts{URLs: []*url.URL{u}}
			if t.tlsState != nil && t.tlsState.hubRootCAs != nil {
				remoteOpt.TLS = true
				remoteOpt.TLSTimeout = 10
				remoteOpt.TLSConfig = &tls.Config{
					MinVersion: tls.VersionTLS12,
					RootCAs:    t.tlsState.hubRootCAs,
					ServerName: origHost,
				}
			}
			remotes = append(remotes, remoteOpt)
		}
		opts.LeafNode.Remotes = remotes
	}

	// 配置单 Hub 多 Owner NATS Account 隔离，或默认单账户流写 ACL 隔离
	if len(t.cfg.OwnerAccounts) > 0 {
		var accounts []*server.Account
		var users []*server.User
		for _, oa := range t.cfg.OwnerAccounts {
			acctName := oa.AccountName
			if acctName == "" {
				acctName = sanitizeDomain("owner_" + oa.OwnerID)
			}
			acc := server.NewAccount(acctName)
			accounts = append(accounts, acc)
			t.ownerToAcct[oa.OwnerID] = acctName

			seqU := oa.SequencerUser
			if seqU == "" {
				seqU = "seq_" + oa.OwnerID
			}
			cliU := oa.ClientUser
			if cliU == "" {
				cliU = "cli_" + oa.OwnerID
			}
			users = append(users,
				&server.User{
					Username: seqU,
					Password: oa.SequencerPassword,
					Account:  acc,
					Permissions: &server.Permissions{
						Publish:   &server.SubjectPermission{Allow: []string{">"}},
						Subscribe: &server.SubjectPermission{Allow: []string{">"}},
					},
				},
				&server.User{
					Username: cliU,
					Password: oa.ClientPassword,
					Account:  acc,
					Permissions: &server.Permissions{
						Publish: &server.SubjectPermission{
							Allow: []string{"nerv.*.ingress.>", beaconSubjectPrefix + ">", "_INBOX.>"},
							Deny:  []string{"nerv.*.swarm.>", "nerv.*.room.>", "nerv.*.forum.>", "nerv.*.escrow.>", "$JS.API.>"},
						},
						Subscribe: &server.SubjectPermission{
							Allow: []string{"_INBOX.>", beaconSubjectPrefix + ">"},
						},
					},
				},
			)
		}
		opts.Accounts = accounts
		opts.Users = users
		// 默认首个账户作为系统/主账户开启 JetStream
		if len(accounts) > 0 {
			opts.SystemAccount = ""
		}
	} else {
		denyStreamSubjects := []string{
			"nerv.*.swarm.>",
			"nerv.*.room.>",
			"nerv.*.forum.>",
			"nerv.*.escrow.>",
			"$JS.API.>",
		}
		opts.Users = []*server.User{
			{
				Username: t.cfg.SequencerUser,
				Password: t.cfg.SequencerPassword,
				Permissions: &server.Permissions{
					Publish:   &server.SubjectPermission{Allow: []string{">"}},
					Subscribe: &server.SubjectPermission{Allow: []string{">"}},
				},
			},
			{
				Username: t.cfg.ClientUser,
				Password: t.cfg.ClientPassword,
				Permissions: &server.Permissions{
					Publish: &server.SubjectPermission{
						Allow: []string{t.cfg.IngressSubjectPrefix, beaconSubjectPrefix + ">", "_INBOX.>"},
						Deny:  denyStreamSubjects,
					},
					Subscribe: &server.SubjectPermission{
						Allow: []string{"_INBOX.>", beaconSubjectPrefix + ">"},
					},
				},
			},
		}
	}

	return opts, leafPort, leafProxies, nil
}

func (t *Transport) primaryCredentials() (seqUser, seqPass, cliUser, cliPass string) {
	if len(t.cfg.OwnerAccounts) > 0 {
		oa := t.cfg.OwnerAccounts[0]
		seqUser = oa.SequencerUser
		if seqUser == "" {
			seqUser = "seq_" + oa.OwnerID
		}
		seqPass = oa.SequencerPassword
		cliUser = oa.ClientUser
		if cliUser == "" {
			cliUser = "cli_" + oa.OwnerID
		}
		cliPass = oa.ClientPassword
		return
	}
	return t.cfg.SequencerUser, t.cfg.SequencerPassword, t.cfg.ClientUser, t.cfg.ClientPassword
}

// clientDialOptions 返回本机 NATS 客户端连接所需的可选 TLS 与 SOCKS5 拨号选项。
func (t *Transport) clientDialOptions() ([]nats.Option, error) {
	var opts []nats.Option
	if t.tlsState != nil && t.tlsState.localClientTLS != nil {
		opts = append(opts, nats.Secure(t.tlsState.localClientTLS.Clone()))
	}
	if strings.TrimSpace(t.cfg.Socks5ProxyURL) != "" {
		dialCtx, err := buildContextDialer(t.cfg.Socks5ProxyURL, t.cfg.RequestTimeout)
		if err != nil {
			return nil, err
		}
		opts = append(opts, nats.SetCustomDialer(&smartProxyDialer{
			proxyDial:  dialCtx,
			directDial: (&net.Dialer{Timeout: t.cfg.RequestTimeout}).DialContext,
		}))
	}
	return opts, nil
}

// TLSCAPEM 返回当前节点 NATS 服务端使用的 Root CA PEM 副本（未启用 TLS 时返回 nil）。
func (t *Transport) TLSCAPEM() []byte {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.tlsState == nil || len(t.tlsState.caPEM) == 0 {
		return nil
	}
	return slices.Clone(t.tlsState.caPEM)
}

// smartProxyDialer 对 127.0.0.1/::1/localhost 直连，对远端地址经 SOCKS5 拨号（兼容 l20x-2 userspace-networking）。
type smartProxyDialer struct {
	proxyDial  func(ctx context.Context, network, addr string) (net.Conn, error)
	directDial func(ctx context.Context, network, addr string) (net.Conn, error)
}

func (d *smartProxyDialer) Dial(network, address string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		if host == "localhost" || host == "127.0.0.1" || host == "::1" {
			return d.directDial(context.Background(), network, address)
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			return d.directDial(context.Background(), network, address)
		}
	}
	return d.proxyDial(context.Background(), network, address)
}

// LocalNode 返回当前节点登记快照。
func (t *Transport) LocalNode(_ context.Context) (*nervv1.Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return proto.Clone(t.localNode).(*nervv1.Node), nil
}

// AuthorityLog 返回单写者权威日志实现。
func (t *Transport) AuthorityLog() spi.AuthorityLog {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authLog
}

// KVStore 返回 JetStream KVStore 实现。
func (t *Transport) KVStore() spi.KVStore {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.kvStore
}

// ControlBus 返回跨进程认证控制总线实现。
func (t *Transport) ControlBus() spi.ControlBus {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.controlBus
}

// PeerTransfer 返回 P2P 传输与准入核验实现。
func (t *Transport) PeerTransfer() spi.PeerTransfer {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.peerXfer
}

// ConcreteAuthorityLog / ConcreteControlBus / ConcretePeerTransfer 供 internal/app 组合根装配扩展钩子。
func (t *Transport) ConcreteAuthorityLog() *NATSAuthorityLog {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authLog
}

func (t *Transport) ConcreteControlBus() *NATSControlBus {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.controlBus
}

func (t *Transport) ConcretePeerTransfer() *HTTPPeerTransfer {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.peerXfer
}

// ClientURL 返回嵌入式 NATS 客户端连接 URL。
func (t *Transport) ClientURL() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.srv == nil {
		return ""
	}
	return t.srv.ClientURL()
}

// LeafNodePort 返回 Hub 侧实际监听的 LeafNode 端口（非 Hub 或未开启时为 0）。
func (t *Transport) LeafNodePort() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.leafPort
}

// SequencerJetStream 返回定序器内部 JetStream 上下文（供 Mirror Promotion 与备份管理使用）。
func (t *Transport) SequencerJetStream() jetstream.JetStream {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.seqJS
}

// KVJetStream 返回与 KVStore/ControlBus 对齐的共享域 JetStream 上下文：
// Hub/Standalone 返回本地 seqJS；联网 LeafNode Worker 返回指向 HubJetStreamDomain 的 sharedJS，
// 确保上层枚举共享 KV 桶键时命中正确域（R20-P0-01 / R20-P1-01）。
func (t *Transport) KVJetStream() jetstream.JetStream {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.sharedJS
}

// SendBeacon 广播节点存活心跳信标并写入 KV 快照。
func (t *Transport) SendBeacon(ctx context.Context, beacon *nervv1.NodeBeacon) error {
	if beacon == nil || beacon.GetNodeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NodeBeacon 缺少 node_id")
	}
	cloned := proto.Clone(beacon).(*nervv1.NodeBeacon)
	if cloned.ReportedAt == nil {
		cloned.ReportedAt = timestamppb.Now()
	}
	raw, err := proto.Marshal(cloned)
	if err != nil {
		return err
	}

	t.mu.RLock()
	conn := t.seqConn
	kv := t.kvStore
	t.mu.RUnlock()
	if conn == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "MeshTransport 尚未启动")
	}

	if _, err := kv.Put(ctx, beaconKVBucket, cloned.GetNodeId(), raw); err != nil {
		return err
	}
	if err := conn.Publish(beaconSubjectPrefix+cloned.GetNodeId(), raw); err != nil {
		return err
	}
	return conn.Flush()
}

// WatchBeacons 订阅网格节点心跳信标流。
// 使用同步订阅并在单一消费者协程内收发与关闭 ch，彻底消除 ctx.Done() 关 channel 与 NATS 回调写 channel 之间的数据竞态。
func (t *Transport) WatchBeacons(ctx context.Context) (<-chan *nervv1.NodeBeacon, error) {
	t.mu.RLock()
	conn := t.seqConn
	t.mu.RUnlock()
	if conn == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "MeshTransport 尚未启动")
	}

	sub, err := conn.SubscribeSync(beaconSubjectPrefix + ">")
	if err != nil {
		return nil, err
	}
	if err := conn.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return nil, err
	}

	ch := make(chan *nervv1.NodeBeacon, 32)
	go func() {
		defer close(ch)
		defer func() { _ = sub.Unsubscribe() }()
		for {
			msg, err := sub.NextMsgWithContext(ctx)
			if err != nil {
				return
			}
			var b nervv1.NodeBeacon
			if err := proto.Unmarshal(msg.Data, &b); err != nil {
				continue
			}
			select {
			case ch <- &b:
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch, nil
}

// DisconnectPeerSessions 执行撤权清理点动作：在控制总线与 P2P 监听器侧立即拒绝旧代准入，
// 并在嵌入式 NATS 服务器中主动断开该 peerOwnerID 关联账户/用户的活跃会话，返回结构化回执。
func (t *Transport) DisconnectPeerSessions(_ context.Context, peerOwnerID string, deniedAuthEpoch uint64) (*nervv1.CleanupPointReceipt, error) {
	if peerOwnerID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "peerOwnerID 不能为空")
	}
	t.mu.RLock()
	srv := t.srv
	cb := t.controlBus
	px := t.peerXfer
	acctName := t.ownerToAcct[peerOwnerID]
	t.mu.RUnlock()

	if cb != nil {
		cb.MarkOwnerRevoked(peerOwnerID, deniedAuthEpoch)
	}
	if px != nil {
		px.RevokeOwner(peerOwnerID, deniedAuthEpoch)
	}

	disconnected := 0
	if srv != nil {
		connz, err := srv.Connz(&server.ConnzOptions{Username: true})
		if err != nil {
			return &nervv1.CleanupPointReceipt{
				PeerOwnerId:   peerOwnerID,
				AuthEpoch:     deniedAuthEpoch,
				Component:     "mesh-transport",
				ObservedState: "ERROR",
				Confirmed:     false,
				ReportedAt:    timestamppb.Now(),
				ErrorMessage:  err.Error(),
			}, err
		}
		for _, ci := range connz.Conns {
			matchAcct := acctName != "" && ci.Account == acctName
			matchUser := strings.Contains(ci.AuthorizedUser, peerOwnerID)
			if matchAcct || matchUser {
				srv.DisconnectClientByID(ci.Cid)
				disconnected++
			}
		}
	}

	return &nervv1.CleanupPointReceipt{
		PeerOwnerId:   peerOwnerID,
		AuthEpoch:     deniedAuthEpoch,
		Component:     "mesh-transport",
		ObservedState: fmt.Sprintf("REVOKED_AND_DISCONNECTED(%d)", disconnected),
		Confirmed:     true,
		ReportedAt:    timestamppb.Now(),
	}, nil
}

// DialWithOwnerAccount 供多自然人隔离测试或外部客户端以指定 Owner 账号连接本嵌入式 Hub。
func (t *Transport) DialWithOwnerAccount(username, password string) (*nats.Conn, error) {
	t.mu.RLock()
	srv := t.srv
	tlsState := t.tlsState
	t.mu.RUnlock()
	if srv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "MeshTransport 尚未启动")
	}
	opts := []nats.Option{nats.UserInfo(username, password)}
	if tlsState != nil && tlsState.localClientTLS != nil {
		opts = append(opts, nats.Secure(tlsState.localClientTLS.Clone()))
	}
	return nats.Connect(srv.ClientURL(), opts...)
}
