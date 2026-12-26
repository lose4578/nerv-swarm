package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"golang.org/x/net/proxy"
	"google.golang.org/protobuf/proto"
)

var _ spi.PeerTransfer = (*HTTPPeerTransfer)(nil)

const (
	headerAdmissionCred = "X-Nerv-Admission-Cred"
	domainAdmissionV1   = "nerv.node_admission.v1\x00"
)

// GitBundleProvider 由上层组合根注入，按 WorkspaceBinding 生成本地 git bundle 字节流。
type GitBundleProvider func(ctx context.Context, binding *nervv1.WorkspaceBinding) ([]byte, error)

// canonicalAdmissionBytes 构造 NodeAdmissionCred 的规范待签字节（跨语言确定性，排除 hub_signature）。
func canonicalAdmissionBytes(cred *nervv1.NodeAdmissionCred) []byte {
	var buf bytes.Buffer
	writeStr := func(s string) {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(s)))
		buf.WriteString(s)
	}
	writeBytes := func(b []byte) {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(b)))
		buf.Write(b)
	}
	buf.WriteString(domainAdmissionV1)
	writeStr(cred.GetOwnerId())
	writeStr(cred.GetNodeId())
	writeBytes(cred.GetNodePubkey())
	scopes := slices.Clone(cred.GetAllowedScopes())
	slices.Sort(scopes)
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(scopes)))
	for _, sc := range scopes {
		writeStr(sc)
	}
	_ = binary.Write(&buf, binary.BigEndian, uint32(cred.GetNodeState()))
	_ = binary.Write(&buf, binary.BigEndian, cred.GetNodeStateEpoch())
	var expNs int64
	if cred.GetExpiresAt() != nil {
		expNs = cred.GetExpiresAt().AsTime().UTC().UnixNano()
	}
	_ = binary.Write(&buf, binary.BigEndian, uint64(expNs))
	return buf.Bytes()
}

// SignAdmissionCred 使用 Hub Ed25519 私钥为同主权短期节点准入凭证签名。
func SignAdmissionCred(hubPrivKey ed25519.PrivateKey, cred *nervv1.NodeAdmissionCred) error {
	if len(hubPrivKey) != ed25519.PrivateKeySize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Hub Ed25519 私钥长度非法")
	}
	if cred == nil || cred.GetOwnerId() == "" || cred.GetNodeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "NodeAdmissionCred 缺少 owner_id 或 node_id")
	}
	msg := canonicalAdmissionBytes(cred)
	cred.HubSignature = ed25519.Sign(hubPrivKey, msg)
	return nil
}

// HTTPPeerTransfer 实现强制 fail-closed 准入校验的 P2P 制品与 Git Bundle 传输层。
// 严格遵循 #15 实机发现：绝不仅凭 RemoteAddr + WhoIs 鉴权，所有入站请求强制验签短期 NodeAdmissionCred；
// 拨号端支持 SOCKS5 代理（兼容 l20x-2 Tailscale userspace-networking），且全程使用有界流式读（零 bufio.Scanner）。
type HTTPPeerTransfer struct {
	hubVerifyPubKey  ed25519.PublicKey
	maxTransferBytes int64
	httpClient       *http.Client
	listenAddr       string

	mu             sync.RWMutex
	ln             net.Listener
	srv            *http.Server
	peerAddrs      map[string]string // peerNodeID -> http://host:port
	artifacts      map[string][]byte // sha256Hex -> raw bytes
	bundleProvider GitBundleProvider
	minNodeEpoch   map[string]uint64 // node_id -> observed_state_epoch
	revokedOwners  map[string]uint64 // owner_id -> denied_auth_epoch
}

// NewHTTPPeerTransfer 构造 P2P 传输服务与客户端。
func NewHTTPPeerTransfer(listenAddr string, hubVerifyPubKey ed25519.PublicKey, socks5ProxyURL string, maxTransferBytes int64, timeout time.Duration) (*HTTPPeerTransfer, error) {
	if maxTransferBytes <= 0 {
		maxTransferBytes = 64 << 20
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	dialCtx, err := buildContextDialer(socks5ProxyURL, timeout)
	if err != nil {
		return nil, err
	}
	pt := &HTTPPeerTransfer{
		hubVerifyPubKey:  bytes.Clone(hubVerifyPubKey),
		maxTransferBytes: maxTransferBytes,
		listenAddr:       listenAddr,
		httpClient: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				DialContext: dialCtx,
			},
		},
		peerAddrs:     make(map[string]string),
		artifacts:     make(map[string][]byte),
		minNodeEpoch:  make(map[string]uint64),
		revokedOwners: make(map[string]uint64),
	}
	return pt, nil
}

// buildContextDialer 构建可选 SOCKS5 代理拨号器（用于 l20x-2 等 userspace-networking 节点）。
func buildContextDialer(socks5Addr string, timeout time.Duration) (func(ctx context.Context, network, addr string) (net.Conn, error), error) {
	baseDialer := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	if strings.TrimSpace(socks5Addr) == "" {
		return baseDialer.DialContext, nil
	}
	addr := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(socks5Addr), "socks5://"), "socks5h://")
	d, err := proxy.SOCKS5("tcp", addr, nil, baseDialer)
	if err != nil {
		return nil, fmt.Errorf("初始化 SOCKS5 拨号器 %q 失败: %w", socks5Addr, err)
	}
	if cd, ok := d.(proxy.ContextDialer); ok {
		return cd.DialContext, nil
	}
	return func(_ context.Context, network, target string) (net.Conn, error) {
		return d.Dial(network, target)
	}, nil
}

// Start 启动 P2P HTTP 监听端。
func (p *HTTPPeerTransfer) Start() error {
	addr := p.listenAddr
	if addr == "" || addr == ":0" {
		addr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/artifacts/", p.handleArtifact)
	mux.HandleFunc("/v1/git-bundle", p.handleGitBundle)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	p.mu.Lock()
	p.ln = ln
	p.srv = srv
	p.listenAddr = ln.Addr().String()
	p.mu.Unlock()

	go func() { _ = srv.Serve(ln) }()
	return nil
}

// Close 优雅关闭 P2P 监听器与连接池。
func (p *HTTPPeerTransfer) Close(ctx context.Context) error {
	p.mu.RLock()
	srv := p.srv
	p.mu.RUnlock()
	p.httpClient.CloseIdleConnections()
	if srv != nil {
		return srv.Shutdown(ctx)
	}
	return nil
}

// ListenAddr 返回实际监听的 host:port 地址。
func (p *HTTPPeerTransfer) ListenAddr() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.listenAddr
}

// RegisterPeerAddr 登记目标节点的 P2P 访问基地址（如 "http://127.0.0.1:18443"）。
func (p *HTTPPeerTransfer) RegisterPeerAddr(peerNodeID, baseURL string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.peerAddrs[peerNodeID] = strings.TrimRight(baseURL, "/")
}

// SetGitBundleProvider 注入本地 Git Bundle 生成回调。
func (p *HTTPPeerTransfer) SetGitBundleProvider(fn GitBundleProvider) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bundleProvider = fn
}

// PutLocalArtifact 将通过 SHA-256 验真的字节存入本机制品区。
func (p *HTTPPeerTransfer) PutLocalArtifact(sha256Hex string, data []byte) error {
	if _, err := spi.FormatArtifactURI(sha256Hex); err != nil {
		return err
	}
	if int64(len(data)) > p.maxTransferBytes {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "制品大小 %d 超出传输上限 %d", len(data), p.maxTransferBytes)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha256Hex {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "制品字节 SHA-256 与声明摘要 %s 不一致", sha256Hex)
	}
	p.mu.Lock()
	p.artifacts[sha256Hex] = bytes.Clone(data)
	p.mu.Unlock()
	return nil
}

// GetLocalArtifact 读取本机制品字节副本。
func (p *HTTPPeerTransfer) GetLocalArtifact(sha256Hex string) ([]byte, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	b, ok := p.artifacts[sha256Hex]
	if !ok {
		return nil, false
	}
	return bytes.Clone(b), true
}

// AdvanceObservedNodeEpoch 推进本机记录的某节点最小允许 node_state_epoch（旧代凭证立即失效）。
func (p *HTTPPeerTransfer) AdvanceObservedNodeEpoch(nodeID string, epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch > p.minNodeEpoch[nodeID] {
		p.minNodeEpoch[nodeID] = epoch
	}
}

// RevokeOwner 在 P2P 监听器侧立即拒绝指定 Owner 的一切后续传输并关闭空闲连接。
func (p *HTTPPeerTransfer) RevokeOwner(ownerID string, deniedAuthEpoch uint64) {
	p.mu.Lock()
	if cur, ok := p.revokedOwners[ownerID]; !ok || deniedAuthEpoch > cur {
		p.revokedOwners[ownerID] = deniedAuthEpoch
	}
	p.mu.Unlock()
	p.httpClient.CloseIdleConnections()
}

// VerifyAdmission 严格执行 fail-closed 节点准入核验（绝不退回 RemoteAddr/WhoIs 放行）。
func (p *HTTPPeerTransfer) VerifyAdmission(_ context.Context, cred *nervv1.NodeAdmissionCred, observedStateEpoch uint64) error {
	if cred == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少 Hub 签发的 NodeAdmissionCred，拒绝准入")
	}
	if len(p.hubVerifyPubKey) != ed25519.PublicKeySize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未配置可信 Hub Ed25519 验签公钥（fail-closed）")
	}
	if cred.GetOwnerId() == "" || cred.GetNodeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证缺少 owner_id 或 node_id")
	}

	p.mu.RLock()
	_, ownerRevoked := p.revokedOwners[cred.GetOwnerId()]
	localMin := p.minNodeEpoch[cred.GetNodeId()]
	p.mu.RUnlock()

	if ownerRevoked {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Owner %q 已被撤权，拒绝 P2P 准入", cred.GetOwnerId())
	}
	if cred.GetNodeState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "节点 %q 状态为 %s（非 ACTIVE），拒绝准入", cred.GetNodeId(), cred.GetNodeState().String())
	}
	if cred.GetExpiresAt() == nil || time.Now().UTC().After(cred.GetExpiresAt().AsTime().UTC()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "节点 %q 准入凭证已过期", cred.GetNodeId())
	}
	minEpoch := max(observedStateEpoch, localMin)
	if cred.GetNodeStateEpoch() < minEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "节点 %q 准入凭证代次 %d 低于已观测代次 %d", cred.GetNodeId(), cred.GetNodeStateEpoch(), minEpoch)
	}
	if len(cred.GetHubSignature()) != ed25519.SignatureSize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证缺少合法 Ed25519 签名")
	}
	if !ed25519.Verify(p.hubVerifyPubKey, canonicalAdmissionBytes(cred), cred.GetHubSignature()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证 Hub Ed25519 验签失败")
	}
	return nil
}

func (p *HTTPPeerTransfer) verifyRequestCred(r *http.Request) error {
	hdr := r.Header.Get(headerAdmissionCred)
	if hdr == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "HTTP 请求缺少 %s 准入凭证头", headerAdmissionCred)
	}
	raw, err := base64.StdEncoding.DecodeString(hdr)
	if err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证头 Base64 解码失败")
	}
	var cred nervv1.NodeAdmissionCred
	if err := proto.Unmarshal(raw, &cred); err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证反序列化失败")
	}
	return p.VerifyAdmission(r.Context(), &cred, 0)
}

func (p *HTTPPeerTransfer) readBounded(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, p.maxTransferBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > p.maxTransferBytes {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "P2P 载荷超出上限 %d 字节", p.maxTransferBytes)
	}
	return data, nil
}

func (p *HTTPPeerTransfer) handleArtifact(w http.ResponseWriter, r *http.Request) {
	if err := p.verifyRequestCred(r); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	shaHex := strings.TrimPrefix(r.URL.Path, "/v1/artifacts/")
	if _, err := spi.FormatArtifactURI(shaHex); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		data, ok := p.GetLocalArtifact(shaHex)
		if !ok {
			http.Error(w, "artifact not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
	case http.MethodPut:
		data, err := p.readBounded(r.Body)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
				http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := p.PutLocalArtifact(shaHex, data); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (p *HTTPPeerTransfer) handleGitBundle(w http.ResponseWriter, r *http.Request) {
	if err := p.verifyRequestCred(r); err != nil {
		http.Error(w, err.Error(), http.StatusForbidden)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw, err := p.readBounded(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var binding nervv1.WorkspaceBinding
	if err := proto.Unmarshal(raw, &binding); err != nil {
		http.Error(w, "invalid WorkspaceBinding", http.StatusBadRequest)
		return
	}
	p.mu.RLock()
	provider := p.bundleProvider
	p.mu.RUnlock()
	if provider == nil {
		http.Error(w, "git bundle provider not configured", http.StatusNotFound)
		return
	}
	bundle, err := provider(r.Context(), &binding)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if int64(len(bundle)) > p.maxTransferBytes {
		http.Error(w, "bundle exceeds limit", http.StatusRequestEntityTooLarge)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(bundle)
}

func (p *HTTPPeerTransfer) peerBaseURL(peerNodeID string) (string, error) {
	p.mu.RLock()
	base, ok := p.peerAddrs[peerNodeID]
	p.mu.RUnlock()
	if !ok || base == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "未登记节点 %q 的 P2P 地址", peerNodeID)
	}
	return base, nil
}

func encodeCredHeader(cred *nervv1.NodeAdmissionCred) (string, error) {
	if cred == nil {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "发送 P2P 请求必须携带 NodeAdmissionCred")
	}
	raw, err := proto.Marshal(cred)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// FetchArtifact 携带短期准入凭证向对端拉取内容寻址制品，并在本地强制复验 SHA-256。
func (p *HTTPPeerTransfer) FetchArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string) ([]byte, error) {
	if _, err := spi.FormatArtifactURI(sha256Hex); err != nil {
		return nil, err
	}
	base, err := p.peerBaseURL(peerNodeID)
	if err != nil {
		return nil, err
	}
	hdr, err := encodeCredHeader(cred)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/artifacts/"+sha256Hex, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set(headerAdmissionCred, hdr)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "拉取制品失败: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "对端拒绝 P2P 准入（HTTP 403）")
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "对端不存在制品 %s", sha256Hex)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "对端返回非预期状态码 %d", resp.StatusCode)
	}
	data, err := p.readBounded(resp.Body)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha256Hex {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "拉取的制品字节 SHA-256 校验失败")
	}
	return data, nil
}

// PushArtifact 携带短期准入凭证向对端推送内容寻址制品。
func (p *HTTPPeerTransfer) PushArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string, data []byte) error {
	if _, err := spi.FormatArtifactURI(sha256Hex); err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha256Hex {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "待推送字节与声明 SHA-256 %s 不一致", sha256Hex)
	}
	base, err := p.peerBaseURL(peerNodeID)
	if err != nil {
		return err
	}
	hdr, err := encodeCredHeader(cred)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/v1/artifacts/"+sha256Hex, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set(headerAdmissionCred, hdr)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "推送制品失败: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "对端拒绝 P2P 准入（HTTP 403）")
	}
	if resp.StatusCode == http.StatusRequestEntityTooLarge {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "制品超出对端上限")
	}
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "推送制品对端返回状态码 %d", resp.StatusCode)
	}
	return nil
}

// FetchGitBundle 携带短期准入凭证按 WorkspaceBinding 从对端拉取隔离工作树 git bundle。
func (p *HTTPPeerTransfer) FetchGitBundle(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, binding *nervv1.WorkspaceBinding) ([]byte, error) {
	if binding == nil || binding.GetRepoId() == "" || binding.GetTreeDigest() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "WorkspaceBinding 必须包含 repo_id 与 tree_digest")
	}
	base, err := p.peerBaseURL(peerNodeID)
	if err != nil {
		return nil, err
	}
	hdr, err := encodeCredHeader(cred)
	if err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(binding)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/git-bundle", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set(headerAdmissionCred, hdr)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "拉取 git bundle 失败: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusForbidden {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "对端拒绝 P2P 准入（HTTP 403）")
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "对端未提供 git bundle")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "拉取 git bundle 失败，状态码 %d", resp.StatusCode)
	}
	data, err := p.readBounded(resp.Body)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "git bundle 流意外截断")
		}
		return nil, err
	}
	return data, nil
}
