package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	// ArtifactHTTPPathPrefix 为跨机内部对象拉取的唯一 HTTP 路径前缀。
	ArtifactHTTPPathPrefix = "/v1/internal/artifacts/"
	// DefaultMaxArtifactBytes 为跨机对象读取默认上限（64 MiB）。
	DefaultMaxArtifactBytes int64 = 64 << 20
	// DefaultArtifactTimeout 为单次跨机对象拉取默认超时时间。
	DefaultArtifactTimeout = 30 * time.Second

	headerToken            = "X-Nerv-Token"
	headerActor            = "X-Nerv-Actor"
	headerArtifactSHA256   = "X-Nerv-Artifact-SHA256"
	headerArtifactFilename = "X-Nerv-Artifact-Filename"
	headerArtifactSwarmID  = "X-Nerv-Artifact-SwarmID"
	headerArtifactOwnerID  = "X-Nerv-Artifact-OwnerID"
)

var (
	// ErrArtifactCorrupted 表示跨机下载的对象字节与目标 SHA-256 不一致或发生截断。
	ErrArtifactCorrupted = errors.New("跨机对象完整性校验失败")
	// ErrArtifactTooLarge 表示跨机对象体积超过允许的最大传输上限。
	ErrArtifactTooLarge = errors.New("跨机对象超出传输上限")
)

// ArtifactHandler 返回轻量跨机对象只读 HTTP 处理器：
// 仅接受 GET /v1/internal/artifacts/{sha256}，强校验 SHA-256 格式，并通过可插拔
// Authenticator / Authorizer（默认 core.NoopAuth 零开销直通）鉴权后从 store 读取返回。
func ArtifactHandler(store core.Store, auth core.Authenticator, authz core.Authorizer) http.Handler {
	if auth == nil {
		auth = core.NoopAuth{}
	}
	if authz == nil {
		authz = core.NoopAuth{}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if store == nil {
			http.Error(w, "对象存储未配置", http.StatusInternalServerError)
			return
		}
		if !strings.HasPrefix(r.URL.Path, ArtifactHTTPPathPrefix) {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "仅支持 GET 请求", http.StatusMethodNotAllowed)
			return
		}

		rawSHA := strings.TrimPrefix(r.URL.Path, ArtifactHTTPPathPrefix)
		if rawSHA == "" || strings.Contains(rawSHA, "/") {
			http.Error(w, "非法对象路径：必须为 /v1/internal/artifacts/{sha256}", http.StatusBadRequest)
			return
		}
		shaHex, err := core.ParseArtifactURI(rawSHA)
		if err != nil {
			http.Error(w, fmt.Sprintf("非法对象摘要: %v", err), http.StatusBadRequest)
			return
		}

		meta := buildAuthMetadata(r)
		actor, err := auth.Authenticate(r.Context(), meta)
		if err != nil {
			http.Error(w, fmt.Sprintf("身份认证失败: %v", err), http.StatusUnauthorized)
			return
		}
		if err := authz.Authorize(r.Context(), actor, "artifact.read", core.ArtifactURI(shaHex)); err != nil {
			http.Error(w, fmt.Sprintf("权限校验拒绝: %v", err), http.StatusForbidden)
			return
		}

		art, err := store.GetArtifact(core.WithActor(r.Context(), actor), shaHex)
		if err != nil {
			switch {
			case errors.Is(err, core.ErrNotFound):
				http.Error(w, fmt.Sprintf("对象不存在: %s", shaHex), http.StatusNotFound)
			case errors.Is(err, core.ErrInvalidArgument):
				http.Error(w, fmt.Sprintf("对象参数非法: %v", err), http.StatusBadRequest)
			default:
				http.Error(w, fmt.Sprintf("读取对象失败: %v", err), http.StatusInternalServerError)
			}
			return
		}

		contentType := strings.TrimSpace(art.ContentType)
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set(headerArtifactSHA256, shaHex)
		if v := sanitizeHeaderValue(art.Filename); v != "" {
			w.Header().Set(headerArtifactFilename, v)
		}
		if v := sanitizeHeaderValue(art.SwarmID); v != "" {
			w.Header().Set(headerArtifactSwarmID, v)
		}
		if v := sanitizeHeaderValue(art.OwnerID); v != "" {
			w.Header().Set(headerArtifactOwnerID, v)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(art.Data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(art.Data)
	})
}

func buildAuthMetadata(r *http.Request) core.AuthMetadata {
	headers := make(map[string]string, len(r.Header))
	for k, vals := range r.Header {
		if len(vals) > 0 {
			headers[k] = vals[0]
		}
	}
	token := strings.TrimSpace(r.Header.Get(headerToken))
	if token == "" {
		if authHdr := strings.TrimSpace(r.Header.Get("Authorization")); len(authHdr) > 7 && strings.EqualFold(authHdr[:7], "bearer ") {
			token = strings.TrimSpace(authHdr[7:])
		}
	}
	return core.AuthMetadata{
		Token:      token,
		RemoteAddr: r.RemoteAddr,
		Headers:    headers,
		ActorHint:  strings.TrimSpace(r.Header.Get(headerActor)),
	}
}

func sanitizeHeaderValue(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || strings.ContainsAny(s, "\r\n") {
		return ""
	}
	return s
}

// PeerArtifactClientConfig 配置跨机对象拉取客户端。
type PeerArtifactClientConfig struct {
	MaxBytes   int64         // 单对象最大字节上限（默认 64 MiB）
	Timeout    time.Duration // 单次拉取超时（默认 30s）
	Token      string        // 可选轻量鉴权令牌
	ActorHint  string        // 可选调用方主体标识
	HTTPClient *http.Client  // 可选自定义 HTTP 客户端（用于自定义 TLS/拨号器）
}

// PeerArtifactClient 负责向远端节点的 ArtifactHandler 执行有界 HTTP 拉取，
// 并在客户端强制重算 SHA-256 防止截断或篡改。
type PeerArtifactClient struct {
	maxBytes  int64
	token     string
	actorHint string
	client    *http.Client
}

// NewPeerArtifactClient 构造带大小上限与完整性校验的跨机对象客户端。
func NewPeerArtifactClient(cfg PeerArtifactClientConfig) (*PeerArtifactClient, error) {
	if cfg.MaxBytes < 0 {
		return nil, fmt.Errorf("%w: MaxBytes 不能为负数 (%d)", core.ErrInvalidArgument, cfg.MaxBytes)
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("%w: Timeout 不能为负数 (%s)", core.ErrInvalidArgument, cfg.Timeout)
	}
	maxBytes := cfg.MaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxArtifactBytes
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = DefaultArtifactTimeout
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = newLoopbackSafeHTTPClient(timeout)
	}
	return &PeerArtifactClient{
		maxBytes:  maxBytes,
		token:     strings.TrimSpace(cfg.Token),
		actorHint: strings.TrimSpace(cfg.ActorHint),
		client:    hc,
	}, nil
}

// newLoopbackSafeHTTPClient 构造对回环地址强制直连绕过代理的 HTTP 客户端，
// 防止宿主设置 http_proxy=socks5://... 且缺少 NO_PROXY 时劫持同机/隧道回环对象拉取。
func newLoopbackSafeHTTPClient(timeout time.Duration) *http.Client {
	return newLoopbackSafeHTTPClientWithFallbackProxy(timeout, http.ProxyFromEnvironment)
}

func newLoopbackSafeHTTPClientWithFallbackProxy(timeout time.Duration, fallback func(*http.Request) (*url.URL, error)) *http.Client {
	var tr *http.Transport
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = dt.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = newLoopbackBypassProxy(fallback)
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}
}

func newLoopbackBypassProxy(fallback func(*http.Request) (*url.URL, error)) func(*http.Request) (*url.URL, error) {
	if fallback == nil {
		fallback = http.ProxyFromEnvironment
	}
	return func(req *http.Request) (*url.URL, error) {
		if req != nil && req.URL != nil && isLoopbackHost(req.URL.Hostname()) {
			return nil, nil
		}
		return fallback(req)
	}
}

func loopbackBypassProxy(req *http.Request) (*url.URL, error) {
	if req != nil && req.URL != nil && isLoopbackHost(req.URL.Hostname()) {
		return nil, nil
	}
	return http.ProxyFromEnvironment(req)
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// Fetch 从指定对端基地址按内容寻址拉取对象，执行有界读取并强制重算 SHA-256。
func (c *PeerArtifactClient) Fetch(ctx context.Context, peerBaseURL, sha256OrURI string) (core.Artifact, error) {
	shaHex, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}
	base, err := normalizeHTTPBaseURL(peerBaseURL)
	if err != nil {
		return core.Artifact{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+ArtifactHTTPPathPrefix+shaHex, nil)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("构造跨机对象拉取请求失败: %w", err)
	}
	if c.token != "" {
		req.Header.Set(headerToken, c.token)
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if c.actorHint != "" {
		req.Header.Set(headerActor, c.actorHint)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("向对端 %s 拉取对象 %s 失败: %w", base, shaHex, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return core.Artifact{}, fmt.Errorf("%w: 对端 %s 不存在对象 %s", core.ErrNotFound, base, shaHex)
	case http.StatusUnauthorized:
		return core.Artifact{}, fmt.Errorf("%w: 对端 %s 拒绝认证（HTTP 401）", core.ErrUnauthenticated, base)
	case http.StatusForbidden:
		return core.Artifact{}, fmt.Errorf("%w: 对端 %s 拒绝访问（HTTP 403）", core.ErrUnauthorized, base)
	default:
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return core.Artifact{}, fmt.Errorf("对端 %s 返回异常状态码 %d: %s", base, resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	if resp.ContentLength > c.maxBytes {
		return core.Artifact{}, fmt.Errorf("%w: 对端声明长度 %d 超过上限 %d 字节", ErrArtifactTooLarge, resp.ContentLength, c.maxBytes)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return core.Artifact{}, fmt.Errorf("%w: 读取对端 %s 对象 %s 时连接意外截断: %v", ErrArtifactCorrupted, base, shaHex, err)
		}
		return core.Artifact{}, fmt.Errorf("读取对端 %s 对象 %s 响应体失败: %w", base, shaHex, err)
	}
	if int64(len(data)) > c.maxBytes {
		return core.Artifact{}, fmt.Errorf("%w: 实际字节数超出上限 %d 字节", ErrArtifactTooLarge, c.maxBytes)
	}
	if resp.ContentLength >= 0 && int64(len(data)) != resp.ContentLength {
		return core.Artifact{}, fmt.Errorf("%w: 响应截断，声明 %d 字节但仅收到 %d 字节", ErrArtifactCorrupted, resp.ContentLength, len(data))
	}

	sum := sha256.Sum256(data)
	actual := hex.EncodeToString(sum[:])
	if actual != shaHex {
		return core.Artifact{}, fmt.Errorf("%w: 对端 %s 返回内容被篡改或损坏（期望 %s，实际 %s）", ErrArtifactCorrupted, base, shaHex, actual)
	}

	return core.Artifact{
		SHA256:      shaHex,
		URI:         core.ArtifactURI(shaHex),
		SwarmID:     strings.TrimSpace(resp.Header.Get(headerArtifactSwarmID)),
		OwnerID:     strings.TrimSpace(resp.Header.Get(headerArtifactOwnerID)),
		ContentType: strings.TrimSpace(resp.Header.Get("Content-Type")),
		Filename:    strings.TrimSpace(resp.Header.Get(headerArtifactFilename)),
		Size:        int64(len(data)),
		Data:        data,
		CreatedAt:   time.Now().UTC(),
	}, nil
}

// CloseIdleConnections 释放底层 HTTP 连接池中的空闲连接。
func (c *PeerArtifactClient) CloseIdleConnections() {
	if c != nil && c.client != nil {
		c.client.CloseIdleConnections()
	}
}

func normalizeHTTPBaseURL(raw string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(raw), "/")
	if base == "" {
		return "", fmt.Errorf("%w: 对端 ArtifactHTTPAddr 不能为空", core.ErrInvalidArgument)
	}
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	return base, nil
}

// PeerAddrProvider 返回当前在线远端节点的 ArtifactHTTPAddr 列表。
type PeerAddrProvider func() []string

// TransparentStore 包装本地 core.Store 并实现完整 core.Store 接口：
// GetArtifact 优先命中本机缓存；本机未命中时向集群在线远端节点的 ArtifactHTTPAddr
// 按需拉取，SHA-256 校验通过后自动 PutArtifact 落盘缓存至本机再返回。
type TransparentStore struct {
	core.Store
	peers  PeerAddrProvider
	client *PeerArtifactClient
}

var _ core.Store = (*TransparentStore)(nil)

// NewTransparentStore 构造支持跨机透明按需拉取与自动本地缓存的存储包装器。
func NewTransparentStore(local core.Store, peers PeerAddrProvider, client *PeerArtifactClient) (*TransparentStore, error) {
	if local == nil {
		return nil, fmt.Errorf("%w: TransparentStore 本地 store 不能为空", core.ErrInvalidArgument)
	}
	if client == nil {
		var err error
		client, err = NewPeerArtifactClient(PeerArtifactClientConfig{})
		if err != nil {
			return nil, err
		}
	}
	return &TransparentStore{
		Store:  local,
		peers:  peers,
		client: client,
	}, nil
}

// GetArtifact 先查本机存储；若本机返回 core.ErrNotFound，则向在线远端节点按需拉取并缓存至本机。
// 若远端返回的内容未通过 SHA-256 校验，硬报错且绝不写入本地缓存。
func (s *TransparentStore) GetArtifact(ctx context.Context, sha256OrURI string) (core.Artifact, error) {
	shaHex, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}

	art, err := s.Store.GetArtifact(ctx, shaHex)
	if err == nil {
		return art, nil
	}
	if !errors.Is(err, core.ErrNotFound) {
		return core.Artifact{}, err
	}

	if s.peers == nil {
		return core.Artifact{}, err
	}
	addrs := dedupeNonEmptyStrings(s.peers())
	if len(addrs) == 0 {
		return core.Artifact{}, err
	}

	fetched, fetchErr := s.fetchFromPeers(ctx, addrs, shaHex)
	if fetchErr != nil {
		return core.Artifact{}, fetchErr
	}

	cached, putErr := s.Store.PutArtifact(ctx, fetched)
	if putErr != nil {
		return core.Artifact{}, fmt.Errorf("跨机对象 %s 写入本机缓存失败: %w", shaHex, putErr)
	}
	if len(cached.Data) == 0 && len(fetched.Data) > 0 {
		cached.Data = fetched.Data
	}
	return cached, nil
}

// Close 释放 HTTP 客户端空闲连接并关闭底层本地存储。
func (s *TransparentStore) Close() error {
	s.client.CloseIdleConnections()
	return s.Store.Close()
}

func (s *TransparentStore) fetchFromPeers(ctx context.Context, addrs []string, shaHex string) (core.Artifact, error) {
	if len(addrs) == 1 {
		return s.client.Fetch(ctx, addrs[0], shaHex)
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type peerResult struct {
		art core.Artifact
		err error
	}
	results := make([]peerResult, len(addrs))
	var wg sync.WaitGroup
	var winOnce sync.Once
	var winner core.Artifact
	found := false

	for i, addr := range addrs {
		wg.Add(1)
		go func(idx int, baseURL string) {
			defer wg.Done()
			art, err := s.client.Fetch(fetchCtx, baseURL, shaHex)
			results[idx] = peerResult{art: art, err: err}
			if err == nil {
				winOnce.Do(func() {
					winner = art
					found = true
					cancel()
				})
			}
		}(i, addr)
	}
	wg.Wait()

	if found {
		return winner, nil
	}

	// 严格按严重级别汇总错误：完整性篡改 > 体积超限 > 认证授权拒绝 > 其他网络错误 > 全部 404。
	var tooLargeErr, authErr, otherErr, notFoundErr error
	for _, r := range results {
		if r.err == nil {
			continue
		}
		switch {
		case errors.Is(r.err, ErrArtifactCorrupted):
			return core.Artifact{}, r.err
		case errors.Is(r.err, ErrArtifactTooLarge):
			if tooLargeErr == nil {
				tooLargeErr = r.err
			}
		case errors.Is(r.err, core.ErrUnauthenticated), errors.Is(r.err, core.ErrUnauthorized):
			if authErr == nil {
				authErr = r.err
			}
		case errors.Is(r.err, core.ErrNotFound):
			if notFoundErr == nil {
				notFoundErr = r.err
			}
		default:
			if otherErr == nil {
				otherErr = r.err
			}
		}
	}
	switch {
	case tooLargeErr != nil:
		return core.Artifact{}, tooLargeErr
	case authErr != nil:
		return core.Artifact{}, authErr
	case otherErr != nil:
		return core.Artifact{}, otherErr
	case notFoundErr != nil:
		return core.Artifact{}, notFoundErr
	default:
		return core.Artifact{}, fmt.Errorf("%w: artifact %s", core.ErrNotFound, shaHex)
	}
}

func dedupeNonEmptyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, v := range in {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}
