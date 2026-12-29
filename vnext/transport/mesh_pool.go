package transport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// Mode 标识 MeshPool 节点的嵌入式 NATS 拓扑启动模式。
type Mode string

const (
	// ModeHub 在本机启动嵌入式 NATS Server 并开放 LeafNode 端口接受远端节点接入。
	ModeHub Mode = "hub"
	// ModeLeaf 在本机启动嵌入式 NATS Server 并通过 LeafNode 主动外拨至远端 Hub，断线自动重连。
	ModeLeaf Mode = "leaf"
)

const (
	// SubjectPoolAnnounce 为各节点周期广播心跳信息的 NATS 主题。
	SubjectPoolAnnounce = "vnext.pool.announce"
	// SubjectPoolDiscover 为主动触发全集群立即汇报心跳的 NATS 主题。
	SubjectPoolDiscover = "vnext.pool.discover"

	defaultAnnounceInterval      = 3 * time.Second
	defaultNodeTTL               = 10 * time.Second
	defaultRPCTimeout            = 30 * time.Second
	defaultLeafConnectTimeout    = 10 * time.Second
	defaultLeafReconnectInterval = 500 * time.Millisecond

	leafTokenUsername = "nerv"
)

func rpcSubject(nodeID, op string) string {
	return fmt.Sprintf("vnext.node.%s.rpc.%s", nodeID, op)
}

func eventSubject(nodeID, agentID string) string {
	return fmt.Sprintf("vnext.node.%s.events.%s", nodeID, agentID)
}

// NodeAnnouncement 是节点经 vnext.pool.announce 广播的发现与心跳载荷，
// 内嵌 core.PoolNode 并附加用于跨机对象按需拉取的 ArtifactHTTPAddr。
type NodeAnnouncement struct {
	core.PoolNode
	ArtifactHTTPAddr string `json:"artifact_http_addr,omitempty"`
}

// MeshConfig 配置基于嵌入式 NATS/LeafNode 的透明多机资源池。
// 网络层安全交由外层 Tailscale/WireGuard 承担，NATS 侧仅提供可选轻量 Token 与 TLS。
type MeshConfig struct {
	Mode   Mode   // ModeHub 或 ModeLeaf（必填）
	NodeID string // 集群内唯一节点 ID（必填，不得包含空白或 NATS 通配符 . * >）
	Name   string // 节点可读名称（可选，默认同 NodeID）

	// ClientListenAddr 为本地嵌入式 NATS 客户端监听地址（默认 "127.0.0.1:0"）。
	ClientListenAddr string
	// LeafListenAddr 仅 ModeHub 生效，LeafNode 监听地址（默认 "127.0.0.1:0"，支持 ":0" 临时端口）。
	LeafListenAddr string
	// HubURL 仅 ModeLeaf 必填，远端 Hub 的 LeafNode 地址（如 "nats-leaf://127.0.0.1:7422" 或 "127.0.0.1:7422"）。
	HubURL string

	// Token 为可选轻量共享认证令牌（为空表示零配置直通）。
	Token string
	// LeafTLS 为可选轻量 LeafNode TLS 配置（ModeHub 作服务端证书，ModeLeaf 作客户端校验）。
	LeafTLS *tls.Config

	// LocalRunner 为本机执行器（必填）。
	LocalRunner core.Runner
	// LocalStore 为本机存储（可选；配置后自动通过 TransparentStore 支持跨机对象按需拉取与缓存）。
	LocalStore core.Store
	// ArtifactHTTPAddr 为本机 ArtifactHandler 对外可达基地址（如 "http://127.0.0.1:18080"）。
	ArtifactHTTPAddr string
	// ArtifactClient 为可选跨机对象拉取客户端（为空时自动创建默认 64 MiB 客户端）。
	ArtifactClient *PeerArtifactClient

	MaxAgents             int
	AnnounceInterval      time.Duration // 默认 3s
	NodeTTL               time.Duration // 默认 10s，必须大于 AnnounceInterval
	RPCTimeout            time.Duration // 默认 30s
	LeafConnectTimeout    time.Duration // 默认 10s
	LeafReconnectInterval time.Duration // 默认 500ms
}

type peerEntry struct {
	node             core.PoolNode
	artifactHTTPAddr string
	lastObserved     time.Time
	online           bool
}

// MeshPool 管理嵌入式 NATS/LeafNode 节点拓扑、周期心跳与主动发现、
// 透明多机调度执行器 PooledRunner 以及透明跨机对象存储 TransparentStore。
type MeshPool struct {
	cfg MeshConfig

	localRunner    core.Runner
	localStore     core.Store
	artifactClient *PeerArtifactClient
	transStore     *TransparentStore
	pooled         *PooledRunner

	mu               sync.RWMutex
	started          bool
	closed           bool
	srv              *server.Server
	conn             *nats.Conn
	subs             []*nats.Subscription
	leafListenAddr   string
	leafURL          string
	artifactHTTPAddr string
	cachedHarnesses  []core.HarnessCapability
	peers            map[string]*peerEntry

	announceKick chan struct{}
	stopCtx      context.Context
	stopCancel   context.CancelFunc
	bgWG         sync.WaitGroup
}

var _ Pool = (*MeshPool)(nil)

// NewMeshPool 校验配置并构造未启动的嵌入式 NATS/LeafNode 透明资源池。
func NewMeshPool(cfg MeshConfig) (*MeshPool, error) {
	if err := normalizeMeshConfig(&cfg); err != nil {
		return nil, err
	}

	artClient := cfg.ArtifactClient
	if artClient == nil {
		var err error
		artClient, err = NewPeerArtifactClient(PeerArtifactClientConfig{
			Token:     cfg.Token,
			ActorHint: cfg.NodeID,
		})
		if err != nil {
			return nil, err
		}
	}

	p := &MeshPool{
		cfg:              cfg,
		localRunner:      cfg.LocalRunner,
		localStore:       cfg.LocalStore,
		artifactClient:   artClient,
		artifactHTTPAddr: strings.TrimSpace(cfg.ArtifactHTTPAddr),
		peers:            make(map[string]*peerEntry),
		announceKick:     make(chan struct{}, 1),
	}
	p.pooled = newPooledRunner(p)

	if cfg.LocalStore != nil {
		ts, err := NewTransparentStore(cfg.LocalStore, p.OnlinePeerArtifactAddrs, artClient)
		if err != nil {
			return nil, err
		}
		p.transStore = ts
	}
	return p, nil
}

func normalizeMeshConfig(cfg *MeshConfig) error {
	switch cfg.Mode {
	case ModeHub, ModeLeaf:
	default:
		return fmt.Errorf("%w: MeshConfig.Mode 必须为 %q 或 %q，收到 %q", core.ErrInvalidArgument, ModeHub, ModeLeaf, cfg.Mode)
	}

	cfg.NodeID = strings.TrimSpace(cfg.NodeID)
	if err := validateSubjectToken("NodeID", cfg.NodeID); err != nil {
		return err
	}
	cfg.Name = strings.TrimSpace(cfg.Name)
	if cfg.Name == "" {
		cfg.Name = cfg.NodeID
	}
	if cfg.LocalRunner == nil {
		return fmt.Errorf("%w: MeshConfig.LocalRunner 不能为空", core.ErrInvalidArgument)
	}
	if cfg.MaxAgents < 0 {
		return fmt.Errorf("%w: MeshConfig.MaxAgents 不能为负数 (%d)", core.ErrInvalidArgument, cfg.MaxAgents)
	}
	if cfg.ClientListenAddr == "" {
		cfg.ClientListenAddr = "127.0.0.1:0"
	}
	if cfg.Mode == ModeHub && strings.TrimSpace(cfg.LeafListenAddr) == "" {
		cfg.LeafListenAddr = "127.0.0.1:0"
	}
	if cfg.Mode == ModeLeaf {
		if strings.TrimSpace(cfg.HubURL) == "" {
			return fmt.Errorf("%w: ModeLeaf 必须指定 HubURL", core.ErrInvalidArgument)
		}
		if _, err := parseRemoteLeafURL(cfg.HubURL, cfg.Token); err != nil {
			return err
		}
	}
	if cfg.AnnounceInterval < 0 || cfg.NodeTTL < 0 || cfg.RPCTimeout < 0 || cfg.LeafConnectTimeout < 0 || cfg.LeafReconnectInterval < 0 {
		return fmt.Errorf("%w: 超时或间隔参数不能为负数", core.ErrInvalidArgument)
	}
	if cfg.AnnounceInterval == 0 {
		cfg.AnnounceInterval = defaultAnnounceInterval
	}
	if cfg.NodeTTL == 0 {
		cfg.NodeTTL = max(3*cfg.AnnounceInterval, defaultNodeTTL)
	}
	if cfg.NodeTTL <= cfg.AnnounceInterval {
		return fmt.Errorf("%w: NodeTTL(%s) 必须大于 AnnounceInterval(%s)", core.ErrInvalidArgument, cfg.NodeTTL, cfg.AnnounceInterval)
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	if cfg.LeafConnectTimeout == 0 {
		cfg.LeafConnectTimeout = defaultLeafConnectTimeout
	}
	if cfg.LeafReconnectInterval == 0 {
		cfg.LeafReconnectInterval = defaultLeafReconnectInterval
	}
	return nil
}

func validateSubjectToken(field, val string) error {
	if val == "" {
		return fmt.Errorf("%w: %s 不能为空", core.ErrInvalidArgument, field)
	}
	if strings.ContainsAny(val, " \t\r\n.*>") {
		return fmt.Errorf("%w: %s (%q) 不得包含空白或 NATS 主题保留字符(. * >)", core.ErrInvalidArgument, field, val)
	}
	return nil
}

// Start 启动嵌入式 NATS Server、建立本地连接、注册发现与 RPC 订阅，并在 ModeLeaf 下等待 LeafNode 建链。
func (p *MeshPool) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	if p.closed {
		p.mu.Unlock()
		return fmt.Errorf("%w: MeshPool 已关闭，不可重复启动", core.ErrInvalidArgument)
	}
	p.mu.Unlock()

	opts, err := p.buildServerOptions()
	if err != nil {
		return err
	}

	srv, err := server.NewServer(opts)
	if err != nil {
		return fmt.Errorf("初始化嵌入式 NATS Server 失败: %w", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		srv.WaitForShutdown()
		return fmt.Errorf("嵌入式 NATS Server 启动超时")
	}

	cleanup := func(conn *nats.Conn, subs []*nats.Subscription) {
		for _, sub := range subs {
			_ = sub.Unsubscribe()
		}
		if conn != nil {
			conn.Close()
		}
		srv.Shutdown()
		srv.WaitForShutdown()
	}

	var leafListenAddr, leafURL string
	if p.cfg.Mode == ModeHub {
		varz, verr := srv.Varz(nil)
		if verr != nil {
			cleanup(nil, nil)
			return fmt.Errorf("读取 Hub LeafNode 监听端口失败: %w", verr)
		}
		host := varz.LeafNode.Host
		if host == "" {
			host = "127.0.0.1"
		}
		port := varz.LeafNode.Port
		if port <= 0 {
			cleanup(nil, nil)
			return fmt.Errorf("Hub LeafNode 监听端口解析异常: %d", port)
		}
		leafListenAddr = net.JoinHostPort(host, strconv.Itoa(port))
		connectHost := normalizeConnectHost(host)
		leafURL = "nats-leaf://" + net.JoinHostPort(connectHost, strconv.Itoa(port))
	}

	dialOpts := []nats.Option{
		nats.Name("vnext-" + p.cfg.NodeID),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(100 * time.Millisecond),
	}
	if p.cfg.Token != "" {
		dialOpts = append(dialOpts, nats.Token(p.cfg.Token))
	}
	conn, err := nats.Connect(srv.ClientURL(), dialOpts...)
	if err != nil {
		cleanup(nil, nil)
		return fmt.Errorf("连接本地嵌入式 NATS 失败: %w", err)
	}

	// 预先刷新本机 Harness 能力，确保首次心跳与 discover 响应立即可用。
	if caps, herr := p.localRunner.Harnesses(ctx); herr == nil {
		p.mu.Lock()
		p.cachedHarnesses = cloneCapabilities(caps)
		p.mu.Unlock()
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())
	p.mu.Lock()
	p.srv = srv
	p.conn = conn
	p.leafListenAddr = leafListenAddr
	p.leafURL = leafURL
	p.stopCtx = stopCtx
	p.stopCancel = stopCancel
	p.mu.Unlock()

	var subs []*nats.Subscription
	annSub, err := conn.Subscribe(SubjectPoolAnnounce, p.handleAnnounceMsg)
	if err != nil {
		stopCancel()
		cleanup(conn, subs)
		p.resetAfterStartFail()
		return fmt.Errorf("订阅 %s 失败: %w", SubjectPoolAnnounce, err)
	}
	subs = append(subs, annSub)

	discSub, err := conn.Subscribe(SubjectPoolDiscover, p.handleDiscoverMsg)
	if err != nil {
		stopCancel()
		cleanup(conn, subs)
		p.resetAfterStartFail()
		return fmt.Errorf("订阅 %s 失败: %w", SubjectPoolDiscover, err)
	}
	subs = append(subs, discSub)

	rpcSubs, err := p.pooled.registerRPCHandlers(conn)
	if err != nil {
		stopCancel()
		cleanup(conn, subs)
		p.resetAfterStartFail()
		return err
	}
	subs = append(subs, rpcSubs...)

	if err := conn.FlushTimeout(5 * time.Second); err != nil {
		stopCancel()
		cleanup(conn, subs)
		p.resetAfterStartFail()
		return fmt.Errorf("刷新本地 NATS 订阅兴趣失败: %w", err)
	}

	if p.cfg.Mode == ModeLeaf {
		waitCtx, cancel := context.WithTimeout(ctx, p.cfg.LeafConnectTimeout)
		defer cancel()
		for srv.NumLeafNodes() < 1 {
			select {
			case <-waitCtx.Done():
				stopCancel()
				cleanup(conn, subs)
				p.resetAfterStartFail()
				return fmt.Errorf("LeafNode 连接远端 Hub (%s) 超时: %w", p.cfg.HubURL, waitCtx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}

	p.mu.Lock()
	p.subs = subs
	p.started = true
	p.mu.Unlock()

	// 立即广播自身心跳并触发一次主动发现。
	_ = p.publishAnnounce(ctx, true)
	_ = p.Discover()

	p.bgWG.Add(1)
	go p.announceLoop(stopCtx)

	return nil
}

func (p *MeshPool) resetAfterStartFail() {
	p.mu.Lock()
	p.srv = nil
	p.conn = nil
	p.subs = nil
	p.leafListenAddr = ""
	p.leafURL = ""
	p.stopCtx = nil
	p.stopCancel = nil
	p.mu.Unlock()
}

// Close 优雅退出：先停止心跳与托管会话并将本机 ActiveAgents 归零，再发送离线通告，
// 最后关闭 NATS 连接并等待嵌入式服务完全停机。
func (p *MeshPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	wasStarted := p.started
	p.started = false
	stopCancel := p.stopCancel
	conn := p.conn
	srv := p.srv
	subs := p.subs
	p.subs = nil
	p.mu.Unlock()

	if stopCancel != nil {
		stopCancel()
	}
	p.bgWG.Wait()

	for _, sub := range subs {
		_ = sub.Unsubscribe()
	}
	p.pooled.close()

	if wasStarted && conn != nil && !conn.IsClosed() {
		// 此时心跳与托管会话均已停止且本机 ActiveAgents 已归零，再尽力广播下线通知，
		// 让对端节点秒级感知 Online=false 且 ActiveAgents=0，且不会被并发心跳覆写。
		_ = p.publishAnnounceWithConn(conn, false)
		_ = conn.FlushTimeout(200 * time.Millisecond)
	}

	if conn != nil {
		conn.Close()
	}
	if srv != nil {
		srv.Shutdown()
		srv.WaitForShutdown()
	}
	if p.artifactClient != nil {
		p.artifactClient.CloseIdleConnections()
	}
	return nil
}

// Discover 主动向 vnext.pool.discover 广播探测请求，触发所有在线节点立即回播心跳。
func (p *MeshPool) Discover() error {
	conn, err := p.natsConn()
	if err != nil {
		return err
	}
	if err := conn.Publish(SubjectPoolDiscover, []byte(p.cfg.NodeID)); err != nil {
		return fmt.Errorf("发送集群发现广播失败: %w", err)
	}
	return conn.FlushTimeout(2 * time.Second)
}

// NodeID 返回本节点唯一标识。
func (p *MeshPool) NodeID() string {
	return p.cfg.NodeID
}

// Mode 返回本节点的拓扑模式（ModeHub / ModeLeaf）。
func (p *MeshPool) Mode() Mode {
	return p.cfg.Mode
}

// ClientURL 返回本地嵌入式 NATS 客户端连接 URL。
func (p *MeshPool) ClientURL() string {
	p.mu.RLock()
	srv := p.srv
	p.mu.RUnlock()
	if srv == nil {
		return ""
	}
	return srv.ClientURL()
}

// LeafListenAddr 返回 Hub 实际绑定的 LeafNode host:port 地址（非 Hub 或未启动时为空）。
func (p *MeshPool) LeafListenAddr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.leafListenAddr
}

// LeafURL 返回供远端 ModeLeaf 连接的 nats-leaf:// 地址（非 Hub 或未启动时为空）。
func (p *MeshPool) LeafURL() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.leafURL
}

// ArtifactHTTPAddr 返回本节点当前对外宣告的跨机对象 HTTP 地址。
func (p *MeshPool) ArtifactHTTPAddr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.artifactHTTPAddr
}

// SetArtifactHTTPAddr 更新本节点的跨机对象 HTTP 基地址，并在已启动时立即触发心跳重播。
func (p *MeshPool) SetArtifactHTTPAddr(addr string) {
	p.mu.Lock()
	p.artifactHTTPAddr = strings.TrimSpace(addr)
	started := p.started
	p.mu.Unlock()
	if started {
		p.triggerAnnounce()
	}
}

// Runner 返回完整实现 core.Runner 的透明跨节点调度器。
func (p *MeshPool) Runner() core.Runner {
	return p.pooled
}

// PooledRunner 返回具体 *PooledRunner 以使用 SpawnOnNode / NodeOf 等池扩展方法。
func (p *MeshPool) PooledRunner() *PooledRunner {
	return p.pooled
}

// Store 返回包装本机存储的透明跨机存储接口（若未配置 LocalStore 则返回 nil）。
func (p *MeshPool) Store() core.Store {
	if p.transStore == nil {
		return nil
	}
	return p.transStore
}

// TransparentStore 返回具体 *TransparentStore（若未配置 LocalStore 则返回 nil）。
func (p *MeshPool) TransparentStore() *TransparentStore {
	return p.transStore
}

// ArtifactHandler 暴露本节点本地存储的轻量跨机只读对象 HTTP 接口。
func (p *MeshPool) ArtifactHandler(auth core.Authenticator, authz core.Authorizer) http.Handler {
	return ArtifactHandler(p.localStore, auth, authz)
}

// ListNodes 返回当前全部已知节点（本机排首位，远端节点按 NodeID 字典序排列；超时自动标记 Online=false）。
func (p *MeshPool) ListNodes() []core.PoolNode {
	now := time.Now()
	p.mu.RLock()
	localNode := p.buildLocalPoolNodeLocked(now.UTC(), true)
	out := make([]core.PoolNode, 0, 1+len(p.peers))
	out = append(out, localNode)
	for _, rec := range p.peers {
		cp := rec.node
		cp.Local = false
		cp.Online = rec.online && now.Sub(rec.lastObserved) <= p.cfg.NodeTTL
		cp.Harnesses = cloneCapabilities(rec.node.Harnesses)
		out = append(out, cp)
	}
	p.mu.RUnlock()

	if len(out) > 2 {
		slices.SortFunc(out[1:], func(a, b core.PoolNode) int {
			return strings.Compare(a.NodeID, b.NodeID)
		})
	}
	return out
}

// PoolNodes 返回全集群节点快照（签名直接兼容 mcp.PoolProvider）。
func (p *MeshPool) PoolNodes(_ context.Context) ([]core.PoolNode, error) {
	return p.ListNodes(), nil
}

// PeerNodes 返回全部远端节点的完整心跳快照（含 ArtifactHTTPAddr 与实时 Online 状态）。
func (p *MeshPool) PeerNodes() []NodeAnnouncement {
	now := time.Now()
	p.mu.RLock()
	out := make([]NodeAnnouncement, 0, len(p.peers))
	for _, rec := range p.peers {
		cp := rec.node
		cp.Local = false
		cp.Online = rec.online && now.Sub(rec.lastObserved) <= p.cfg.NodeTTL
		cp.Harnesses = cloneCapabilities(rec.node.Harnesses)
		out = append(out, NodeAnnouncement{
			PoolNode:         cp,
			ArtifactHTTPAddr: rec.artifactHTTPAddr,
		})
	}
	p.mu.RUnlock()

	slices.SortFunc(out, func(a, b NodeAnnouncement) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return out
}

// OnlinePeerArtifactAddrs 返回所有当前在线且宣告了 ArtifactHTTPAddr 的远端节点基地址列表。
func (p *MeshPool) OnlinePeerArtifactAddrs() []string {
	now := time.Now()
	p.mu.RLock()
	type item struct {
		nodeID string
		addr   string
	}
	var items []item
	for _, rec := range p.peers {
		if !rec.online || now.Sub(rec.lastObserved) > p.cfg.NodeTTL {
			continue
		}
		if rec.artifactHTTPAddr == "" {
			continue
		}
		items = append(items, item{nodeID: rec.node.NodeID, addr: rec.artifactHTTPAddr})
	}
	p.mu.RUnlock()

	slices.SortFunc(items, func(a, b item) int {
		return strings.Compare(a.nodeID, b.nodeID)
	})
	addrs := make([]string, 0, len(items))
	for _, it := range items {
		addrs = append(addrs, it.addr)
	}
	return addrs
}

func (p *MeshPool) buildServerOptions() (*server.Options, error) {
	cliHost, cliPort, err := parseListenAddr(p.cfg.ClientListenAddr)
	if err != nil {
		return nil, fmt.Errorf("解析 ClientListenAddr 失败: %w", err)
	}

	opts := &server.Options{
		ServerName:    "vnext_" + p.cfg.NodeID,
		Host:          cliHost,
		Port:          cliPort,
		NoLog:         true,
		NoSigs:        true,
		Authorization: p.cfg.Token,
	}

	switch p.cfg.Mode {
	case ModeHub:
		leafHost, leafPort, err := parseListenAddr(p.cfg.LeafListenAddr)
		if err != nil {
			return nil, fmt.Errorf("解析 LeafListenAddr 失败: %w", err)
		}
		opts.LeafNode.Host = leafHost
		opts.LeafNode.Port = leafPort
		if p.cfg.Token != "" {
			opts.LeafNode.Username = leafTokenUsername
			opts.LeafNode.Password = p.cfg.Token
		}
		if p.cfg.LeafTLS != nil {
			opts.LeafNode.TLSConfig = p.cfg.LeafTLS.Clone()
			opts.LeafNode.TLSTimeout = 5
		}

	case ModeLeaf:
		u, err := parseRemoteLeafURL(p.cfg.HubURL, p.cfg.Token)
		if err != nil {
			return nil, err
		}
		remote := &server.RemoteLeafOpts{
			URLs: []*url.URL{u},
		}
		if p.cfg.LeafTLS != nil {
			remote.TLS = true
			remote.TLSConfig = p.cfg.LeafTLS.Clone()
			remote.TLSTimeout = 5
		}
		opts.LeafNode.ReconnectInterval = p.cfg.LeafReconnectInterval
		opts.LeafNode.Remotes = []*server.RemoteLeafOpts{remote}
	}

	return opts, nil
}

func parseListenAddr(raw string) (string, int, error) {
	host, portStr, err := net.SplitHostPort(strings.TrimSpace(raw))
	if err != nil {
		return "", 0, fmt.Errorf("%w: 非法监听地址 %q: %v", core.ErrInvalidArgument, raw, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return "", 0, fmt.Errorf("%w: 非法监听端口 %q", core.ErrInvalidArgument, portStr)
	}
	if port == 0 {
		port = server.RANDOM_PORT
	}
	return host, port, nil
}

func parseRemoteLeafURL(rawURL, token string) (*url.URL, error) {
	raw := strings.TrimSpace(rawURL)
	if raw == "" {
		return nil, fmt.Errorf("%w: HubURL 不能为空", core.ErrInvalidArgument)
	}
	if !strings.Contains(raw, "://") {
		raw = "nats-leaf://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("%w: 非法 HubURL %q", core.ErrInvalidArgument, rawURL)
	}
	if u.User == nil && token != "" {
		u.User = url.UserPassword(leafTokenUsername, token)
	}
	return u, nil
}

func normalizeConnectHost(host string) string {
	switch strings.TrimSpace(host) {
	case "", "0.0.0.0", "::":
		return "127.0.0.1"
	default:
		return host
	}
}

func (p *MeshPool) announceLoop(ctx context.Context) {
	defer p.bgWG.Done()

	// 启动后做一次短暂预热广播与发现，消除 LeafNode 刚建链时 LS+ 兴趣传播竞态窗口。
	warmup := time.NewTimer(60 * time.Millisecond)
	defer warmup.Stop()

	ticker := time.NewTicker(p.cfg.AnnounceInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-warmup.C:
			_ = p.publishAnnounce(ctx, true)
			_ = p.Discover()
		case <-p.announceKick:
			_ = p.publishAnnounce(ctx, true)
		case <-ticker.C:
			_ = p.publishAnnounce(ctx, true)
		}
	}
}

func (p *MeshPool) triggerAnnounce() {
	select {
	case p.announceKick <- struct{}{}:
	default:
	}
}

func (p *MeshPool) publishAnnounce(ctx context.Context, online bool) error {
	if online {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if caps, err := p.localRunner.Harnesses(probeCtx); err == nil {
			p.mu.Lock()
			p.cachedHarnesses = cloneCapabilities(caps)
			p.mu.Unlock()
		}
		cancel()
	}
	conn, err := p.natsConn()
	if err != nil {
		return err
	}
	return p.publishAnnounceWithConn(conn, online)
}

func (p *MeshPool) publishAnnounceWithConn(conn *nats.Conn, online bool) error {
	now := time.Now().UTC()
	p.mu.RLock()
	node := p.buildLocalPoolNodeLocked(now, online)
	node.Local = false
	ann := NodeAnnouncement{
		PoolNode:         node,
		ArtifactHTTPAddr: p.artifactHTTPAddr,
	}
	p.mu.RUnlock()

	raw, err := json.Marshal(ann)
	if err != nil {
		return err
	}
	return conn.Publish(SubjectPoolAnnounce, raw)
}

func (p *MeshPool) handleAnnounceMsg(msg *nats.Msg) {
	var ann NodeAnnouncement
	if err := json.Unmarshal(msg.Data, &ann); err != nil {
		return
	}
	if ann.NodeID == "" || ann.NodeID == p.cfg.NodeID {
		return
	}
	ann.Local = false
	now := time.Now()
	if ann.LastSeenAt.IsZero() {
		ann.LastSeenAt = now.UTC()
	}

	p.mu.Lock()
	p.peers[ann.NodeID] = &peerEntry{
		node:             ann.PoolNode,
		artifactHTTPAddr: strings.TrimSpace(ann.ArtifactHTTPAddr),
		lastObserved:     now,
		online:           ann.Online,
	}
	p.mu.Unlock()
}

func (p *MeshPool) handleDiscoverMsg(msg *nats.Msg) {
	// 收到任一节点发现请求时立即回播自身最新状态。
	if string(msg.Data) == p.cfg.NodeID {
		return
	}
	conn, err := p.natsConn()
	if err != nil {
		return
	}
	_ = p.publishAnnounceWithConn(conn, true)
}

func (p *MeshPool) buildLocalPoolNodeLocked(now time.Time, online bool) core.PoolNode {
	activeAgents := p.pooled.localActiveCount()
	if !online {
		activeAgents = 0
	}
	return core.PoolNode{
		NodeID:       p.cfg.NodeID,
		Name:         p.cfg.Name,
		Local:        true,
		Online:       online,
		OS:           runtime.GOOS,
		Arch:         runtime.GOARCH,
		Harnesses:    cloneCapabilities(p.cachedHarnesses),
		ActiveAgents: activeAgents,
		MaxAgents:    p.cfg.MaxAgents,
		LastSeenAt:   now,
	}
}

func (p *MeshPool) natsConn() (*nats.Conn, error) {
	p.mu.RLock()
	conn := p.conn
	closed := p.closed
	p.mu.RUnlock()
	if closed || conn == nil {
		return nil, fmt.Errorf("MeshPool 尚未启动或已关闭")
	}
	return conn, nil
}

func (p *MeshPool) stopContext() context.Context {
	p.mu.RLock()
	ctx := p.stopCtx
	p.mu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (p *MeshPool) rpcTimeout() time.Duration {
	return p.cfg.RPCTimeout
}

func (p *MeshPool) localHarnessesSnapshot(ctx context.Context) ([]core.HarnessCapability, error) {
	caps, err := p.localRunner.Harnesses(ctx)
	if err != nil {
		return nil, err
	}
	cloned := cloneCapabilities(caps)
	p.mu.Lock()
	p.cachedHarnesses = cloneCapabilities(cloned)
	p.mu.Unlock()
	return cloned, nil
}

func (p *MeshPool) onlinePeersSnapshot() []core.PoolNode {
	now := time.Now()
	p.mu.RLock()
	out := make([]core.PoolNode, 0, len(p.peers))
	for _, rec := range p.peers {
		if !rec.online || now.Sub(rec.lastObserved) > p.cfg.NodeTTL {
			continue
		}
		cp := rec.node
		cp.Local = false
		cp.Online = true
		cp.Harnesses = cloneCapabilities(rec.node.Harnesses)
		out = append(out, cp)
	}
	p.mu.RUnlock()

	slices.SortFunc(out, func(a, b core.PoolNode) int {
		return strings.Compare(a.NodeID, b.NodeID)
	})
	return out
}

func (p *MeshPool) isPeerOnline(nodeID string) (core.PoolNode, bool) {
	now := time.Now()
	p.mu.RLock()
	rec, ok := p.peers[nodeID]
	if !ok {
		p.mu.RUnlock()
		return core.PoolNode{}, false
	}
	online := rec.online && now.Sub(rec.lastObserved) <= p.cfg.NodeTTL
	cp := rec.node
	cp.Local = false
	cp.Online = online
	cp.Harnesses = cloneCapabilities(rec.node.Harnesses)
	p.mu.RUnlock()
	return cp, online
}
