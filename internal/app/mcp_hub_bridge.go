package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	payloadTypeQueryReadMessages       = "nerv.v1.ReadMessagesRequest"
	payloadTypeQueryReadDirectMessages = "nerv.v1.ReadDirectMessagesRequest"
	payloadTypeQuerySearchForum        = "nerv.v1.SearchForumRequest"
	payloadTypeQueryResolveRef         = "nerv.v1.ResolveRefRequest"
	payloadTypeQueryTrace              = "nerv.v1.QueryTraceRequest"
	payloadTypeQueryLookupOpKey        = "nerv.v1.LookupOpKeyRequest"
	payloadTypeQueryAppliedThrough     = "nerv.v1.AppliedThroughRequest"

	effectDetailTypeReadMessages       = "nerv.v1.ReadMessagesResponse"
	effectDetailTypeReadDirectMessages = "nerv.v1.ReadDirectMessagesResponse"
	effectDetailTypeSearchForum        = "nerv.v1.SearchForumResponse"
	effectDetailTypeResolveRef         = "nerv.v1.ResolveRefResponse"
	effectDetailTypeQueryTrace         = "nerv.v1.QueryTraceResponse"
	effectDetailTypeAppliedThrough     = "nerv.v1.EventRef"
)

// ---------------- 1. per-agent 能力路径 MCP 代理与端口持久化 ----------------

type mcpAgentBinding struct {
	AgentID    string `json:"agent_id"`
	InstanceID string `json:"instance_id,omitempty"`
	RunEpoch   uint64 `json:"run_epoch,omitempty"`
}

type persistedMCPTokens struct {
	Tokens map[string]mcpAgentBinding `json:"tokens"`
}

// listenPersistentMCP 监听本地静态 MCP 端点池：
// 当配置为随机端口（如默认 127.0.0.1:0）且 dataDir 非空时，优先复用 <data-dir>/mcp-listen.addr 保存的上次监听地址；
// 若该端口已被外部占用则回退配置地址并原子更新持久地址文件，保障重启后存活 Agent 继续调通 MCP。
func listenPersistentMCP(dataDir, configuredAddr string) (net.Listener, error) {
	addr := strings.TrimSpace(configuredAddr)
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	host, port, splitErr := net.SplitHostPort(addr)
	isEphemeral := splitErr == nil && (port == "0" || port == "")
	addrFile := ""
	if isEphemeral && strings.TrimSpace(dataDir) != "" {
		addrFile = filepath.Join(dataDir, "mcp-listen.addr")
		if raw, err := os.ReadFile(addrFile); err == nil {
			if saved := strings.TrimSpace(string(raw)); saved != "" {
				if savedHost, savedPort, sErr := net.SplitHostPort(saved); sErr == nil && savedPort != "" && savedPort != "0" && (host == "" || savedHost == host) {
					if ln, lErr := net.Listen("tcp", saved); lErr == nil {
						return ln, nil
					}
				}
			}
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if addrFile != "" {
		_ = os.MkdirAll(filepath.Dir(addrFile), 0o700)
		_ = writeFileAtomic0600(addrFile, []byte(ln.Addr().String()+"\n"))
	}
	return ln, nil
}

// mcpCapabilityProxy 包装静态 MCP 端点池，提供 /a/<token>/mcp/v1/<role> 能力路径：
// 校验随机令牌后强制注入不可伪造的 X-Nerv-Agent-Id / Instance-Id / Run-Epoch 再转发 rt.MCPPool，
// 并以 0600 权限原子持久化至 <data-dir>/mcp-tokens.json 支持节点重启自动恢复。
type mcpCapabilityProxy struct {
	baseURL   string
	pool      *mcp.Pool
	tokenFile string

	mu      sync.RWMutex
	tokens  map[string]mcpAgentBinding
	byAgent map[string]string
	saveMu  sync.Mutex
}

func newMCPCapabilityProxy(baseURL string, pool *mcp.Pool, tokenFile string) *mcpCapabilityProxy {
	p := &mcpCapabilityProxy{
		baseURL:   strings.TrimRight(baseURL, "/"),
		pool:      pool,
		tokenFile: strings.TrimSpace(tokenFile),
		tokens:    make(map[string]mcpAgentBinding),
		byAgent:   make(map[string]string),
	}
	p.loadPersisted()
	return p
}

func (p *mcpCapabilityProxy) loadPersisted() {
	if p.tokenFile == "" {
		return
	}
	raw, err := os.ReadFile(p.tokenFile)
	if err != nil {
		return
	}
	var stored persistedMCPTokens
	if err := json.Unmarshal(raw, &stored); err != nil {
		return
	}
	for tok, binding := range stored.Tokens {
		tok = strings.TrimSpace(tok)
		binding.AgentID = strings.TrimSpace(binding.AgentID)
		if tok == "" || binding.AgentID == "" {
			continue
		}
		p.tokens[tok] = binding
		p.byAgent[binding.AgentID] = tok
	}
}

func (p *mcpCapabilityProxy) persist() {
	if p == nil || p.tokenFile == "" {
		return
	}
	p.saveMu.Lock()
	defer p.saveMu.Unlock()

	p.mu.RLock()
	snap := make(map[string]mcpAgentBinding, len(p.tokens))
	for tok, b := range p.tokens {
		snap[tok] = b
	}
	p.mu.RUnlock()

	raw, err := json.MarshalIndent(persistedMCPTokens{Tokens: snap}, "", "  ")
	if err != nil {
		return
	}
	_ = os.MkdirAll(filepath.Dir(p.tokenFile), 0o700)
	_ = writeFileAtomic0600(p.tokenFile, raw)
}

// EnsureBaseURL 在目标 (agentID, instanceID, runEpoch) 已有有效令牌时幂等复用，避免 StartAgent 重试吊销运行中实例的 MCP 令牌；
// 若尚未签发或实例/代次已变更则签发新令牌。
func (p *mcpCapabilityProxy) EnsureBaseURL(agentID, instanceID string, runEpoch uint64) string {
	if p == nil || p.baseURL == "" || strings.TrimSpace(agentID) == "" {
		return ""
	}
	p.mu.RLock()
	if tok, ok := p.byAgent[agentID]; ok {
		b := p.tokens[tok]
		if b.InstanceID == instanceID && b.RunEpoch == runEpoch {
			p.mu.RUnlock()
			return p.baseURL + "/a/" + tok
		}
	}
	p.mu.RUnlock()
	return p.IssueBaseURL(agentID, instanceID, runEpoch)
}

// IssueBaseURL 为指定 Agent 实例签发独占能力路径前缀（形如 http://127.0.0.1:<port>/a/<token>）。
func (p *mcpCapabilityProxy) IssueBaseURL(agentID, instanceID string, runEpoch uint64) string {
	if p == nil || p.baseURL == "" || strings.TrimSpace(agentID) == "" {
		return ""
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		tok := strings.ReplaceAll(uuid.NewString(), "-", "")
		return p.bindToken(tok, agentID, instanceID, runEpoch)
	}
	return p.bindToken(hex.EncodeToString(raw[:]), agentID, instanceID, runEpoch)
}

func (p *mcpCapabilityProxy) bindToken(token, agentID, instanceID string, runEpoch uint64) string {
	p.mu.Lock()
	if oldTok, ok := p.byAgent[agentID]; ok {
		delete(p.tokens, oldTok)
	}
	p.tokens[token] = mcpAgentBinding{
		AgentID:    agentID,
		InstanceID: instanceID,
		RunEpoch:   runEpoch,
	}
	p.byAgent[agentID] = token
	p.mu.Unlock()
	p.persist()
	return p.baseURL + "/a/" + token
}

// HasAgent 返回指定 Agent 当前是否持有已签发的 MCP 能力令牌。
func (p *mcpCapabilityProxy) HasAgent(agentID string) bool {
	if p == nil || agentID == "" {
		return false
	}
	p.mu.RLock()
	_, ok := p.byAgent[agentID]
	p.mu.RUnlock()
	return ok
}

// RevokeAgent 立即吊销指定 Agent 的 MCP 能力令牌并更新持久化文件。
func (p *mcpCapabilityProxy) RevokeAgent(agentID string) {
	if p == nil || agentID == "" {
		return
	}
	p.mu.Lock()
	tok, ok := p.byAgent[agentID]
	if ok {
		delete(p.byAgent, agentID)
		delete(p.tokens, tok)
	}
	p.mu.Unlock()
	if ok {
		p.persist()
	}
}

// RevokeInstance 仅当当前令牌仍绑定于目标 (instanceID, runEpoch) 时才吊销，避免 RespawnFromHandoff 误删新代令牌。
func (p *mcpCapabilityProxy) RevokeInstance(agentID, instanceID string, runEpoch uint64) {
	if p == nil || agentID == "" {
		return
	}
	p.mu.Lock()
	tok, ok := p.byAgent[agentID]
	removed := false
	if ok {
		b := p.tokens[tok]
		sameInst := instanceID == "" || b.InstanceID == "" || b.InstanceID == instanceID
		sameEpoch := runEpoch == 0 || b.RunEpoch == 0 || b.RunEpoch == runEpoch
		if sameInst && sameEpoch {
			delete(p.byAgent, agentID)
			delete(p.tokens, tok)
			removed = true
		}
	}
	p.mu.Unlock()
	if removed {
		p.persist()
	}
}

// PruneExcept 清理不在存活集合中或实例代次已过期的历史 MCP 能力令牌并同步落盘。
func (p *mcpCapabilityProxy) PruneExcept(live map[string]mcpAgentBinding) {
	if p == nil {
		return
	}
	p.mu.Lock()
	changed := false
	for tok, b := range p.tokens {
		cur, ok := live[b.AgentID]
		if !ok ||
			(cur.InstanceID != "" && b.InstanceID != "" && cur.InstanceID != b.InstanceID) ||
			(cur.RunEpoch > 0 && b.RunEpoch > 0 && cur.RunEpoch != b.RunEpoch) {
			delete(p.tokens, tok)
			if p.byAgent[b.AgentID] == tok {
				delete(p.byAgent, b.AgentID)
			}
			changed = true
		}
	}
	p.mu.Unlock()
	if changed {
		p.persist()
	}
}

func (p *mcpCapabilityProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/a/") {
		rest := strings.TrimPrefix(r.URL.Path, "/a/")
		token, subPath, ok := strings.Cut(rest, "/")
		if !ok || token == "" || subPath == "" {
			http.NotFound(w, r)
			return
		}
		p.mu.RLock()
		binding, exists := p.tokens[token]
		p.mu.RUnlock()
		if !exists {
			http.Error(w, "invalid mcp capability token", http.StatusUnauthorized)
			return
		}
		r2 := r.Clone(r.Context())
		u2 := *r.URL
		u2.Path = "/" + subPath
		r2.URL = &u2
		// 强制覆盖归因请求头，防止客户端伪造其他 Agent 身份。
		r2.Header = r.Header.Clone()
		r2.Header.Set(mcp.HeaderAgentID, binding.AgentID)
		if binding.InstanceID != "" {
			r2.Header.Set(mcp.HeaderInstanceID, binding.InstanceID)
		} else {
			r2.Header.Del(mcp.HeaderInstanceID)
		}
		if binding.RunEpoch > 0 {
			r2.Header.Set(mcp.HeaderRunEpoch, strconv.FormatUint(binding.RunEpoch, 10))
		} else {
			r2.Header.Del(mcp.HeaderRunEpoch)
		}
		p.pool.ServeHTTP(w, r2)
		return
	}
	p.pool.ServeHTTP(w, r)
}

// ---------------- 2. hubProxyCollabEngine（Worker Node 上联 Hub 协作代理） ----------------

var (
	_ spi.CollabEngine = (*hubProxyCollabEngine)(nil)
	_ spi.RefResolver  = (*hubProxyCollabEngine)(nil)
)

// hubProxyCollabEngine 在 RoleNode 上联 Hub 时替代本地 collab.Engine 注入 M4 MCPPool：
// 写入经 nerv.<auth>.ingress.submit 直发 Hub 权威流，只读查询经 nerv.<auth>.ingress.collab_query 查回。
type hubProxyCollabEngine struct {
	authorityID string
	nodeID      string
	ownerID     string
	bus         spi.ControlBus
}

func newHubProxyCollabEngine(authorityID, nodeID, ownerID string, bus spi.ControlBus) *hubProxyCollabEngine {
	return &hubProxyCollabEngine{
		authorityID: authorityID,
		nodeID:      nodeID,
		ownerID:     ownerID,
		bus:         bus,
	}
}

func (e *hubProxyCollabEngine) submitSubject() string {
	return fmt.Sprintf("nerv.%s.ingress.submit", e.authorityID)
}

func (e *hubProxyCollabEngine) querySubject() string {
	return fmt.Sprintf("nerv.%s.ingress.collab_query", e.authorityID)
}

func (e *hubProxyCollabEngine) defaultCaller() *nervv1.Principal {
	return &nervv1.Principal{
		Issuer:    e.authorityID,
		SubjectId: "node:" + e.nodeID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_NODE,
		OwnerId:   e.ownerID,
		NodeId:    e.nodeID,
	}
}

func (e *hubProxyCollabEngine) Submit(ctx context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	if e.bus == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "ControlBus 未就绪，无法提交至 Hub")
	}
	return e.bus.Submit(ctx, e.submitSubject(), intent)
}

func (e *hubProxyCollabEngine) Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if e.bus == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "ControlBus 未就绪")
	}
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	rawKey, err := proto.Marshal(key)
	if err != nil {
		return nil, err
	}
	caller := e.defaultCaller()
	opKey := &nervv1.OpKey{
		Issuer:      e.authorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: e.authorityID + "/collab_query/lookup",
		OpId:        "q-lookup-" + uuid.NewString(),
	}
	intent, err := e.buildQueryIntent(opKey, caller, payloadTypeQueryLookupOpKey, rawKey)
	if err != nil {
		return nil, err
	}
	return e.bus.Submit(ctx, e.querySubject(), intent)
}

func (e *hubProxyCollabEngine) ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	var out nervv1.ReadMessagesResponse
	if err := e.queryRPC(ctx, e.defaultCaller(), "read", payloadTypeQueryReadMessages, req, effectDetailTypeReadMessages, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ReadDirectMessages 经 Hub 只读查询入口透传调用方 Principal 读取隔离私信表 collab_dm_messages。
func (e *hubProxyCollabEngine) ReadDirectMessages(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error) {
	if viewer == nil {
		viewer = e.defaultCaller()
	}
	var out nervv1.ReadDirectMessagesResponse
	if err := e.queryRPC(ctx, viewer, "dm_read", payloadTypeQueryReadDirectMessages, req, effectDetailTypeReadDirectMessages, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (e *hubProxyCollabEngine) SearchForum(ctx context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	var out nervv1.SearchForumResponse
	if err := e.queryRPC(ctx, e.defaultCaller(), "search", payloadTypeQuerySearchForum, req, effectDetailTypeSearchForum, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (e *hubProxyCollabEngine) QueryTrace(ctx context.Context, viewer *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	if viewer == nil {
		viewer = e.defaultCaller()
	}
	var out nervv1.QueryTraceResponse
	if err := e.queryRPC(ctx, viewer, "trace", payloadTypeQueryTrace, req, effectDetailTypeQueryTrace, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (e *hubProxyCollabEngine) AppliedThrough(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	var out nervv1.EventRef
	if err := e.queryRPC(ctx, e.defaultCaller(), "applied", payloadTypeQueryAppliedThrough, stream, effectDetailTypeAppliedThrough, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (e *hubProxyCollabEngine) ResolveRef(ctx context.Context, viewer *nervv1.Principal, uri string, minRef *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	if viewer == nil {
		viewer = e.defaultCaller()
	}
	var out nervv1.ResolveRefResponse
	if err := e.queryRPC(ctx, viewer, "ref", payloadTypeQueryResolveRef, &nervv1.ResolveRefRequest{
		Uri:         uri,
		MinEventRef: minRef,
	}, effectDetailTypeResolveRef, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (e *hubProxyCollabEngine) buildQueryIntent(opKey *nervv1.OpKey, caller *nervv1.Principal, payloadType string, rawPayload []byte) (*nervv1.SignedIntent, error) {
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: gateway.DefaultProtocolVersion,
		OpId:            opKey.GetOpId(),
		OpKey:           proto.Clone(opKey).(*nervv1.OpKey),
		AuthorityId:     e.authorityID,
		Principal:       caller,
		PayloadType:     payloadType,
		Payload:         rawPayload,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	return &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		OpKey:             proto.Clone(opKey).(*nervv1.OpKey),
		RawEnvelopeBytes:  rawEnv,
		Signer:            caller,
		TargetAuthorityId: e.authorityID,
		SignedAt:          timestamppb.Now(),
	}, nil
}

func (e *hubProxyCollabEngine) queryRPC(
	ctx context.Context,
	caller *nervv1.Principal,
	kind string,
	payloadType string,
	reqMsg proto.Message,
	expectDetailType string,
	outMsg proto.Message,
) error {
	if e.bus == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "ControlBus 未就绪")
	}
	rawReq, err := proto.Marshal(reqMsg)
	if err != nil {
		return err
	}
	opKey := &nervv1.OpKey{
		Issuer:      e.authorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: e.authorityID + "/collab_query/" + kind,
		OpId:        "q-" + kind + "-" + uuid.NewString(),
	}
	intent, err := e.buildQueryIntent(opKey, caller, payloadType, rawReq)
	if err != nil {
		return err
	}
	opRes, err := e.bus.Submit(ctx, e.querySubject(), intent)
	if err != nil {
		return err
	}
	if opRes == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "Hub 只读查询未返回响应")
	}
	if opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		code := opRes.GetErrorCode()
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
		}
		return spi.NewError(code, "%s", opRes.GetReason())
	}
	ee := opRes.GetReceipt().GetEffectEvidence()
	if ee == nil || ee.GetDetailType() != expectDetailType || len(ee.GetDetailBytes()) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "Hub 只读查询缺少载荷 %s", expectDetailType)
	}
	return proto.Unmarshal(ee.GetDetailBytes(), outMsg)
}

// registerHubCollabQueryIngress 在 Hub 侧注册只读 ControlBus 查询入口，服务 Worker Node 的 hubProxyCollabEngine。
func (b *appBackend) registerHubCollabQueryIngress(cb *mesh.NATSControlBus, authorityID string) (func() error, error) {
	if cb == nil || b.collabEngine == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册 Hub 只读查询入口缺少 ControlBus 或 CollabEngine")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.collab_query", authorityID)
	return cb.RegisterIngressHandler(subj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		if !b.isReady() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Hub 权威流恢复尚未完成，拒绝查询")
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 collab_query 信封失败: %v", err)
		}
		viewer := env.GetPrincipal()
		if viewer == nil {
			viewer = in.GetSigner()
		}

		switch env.GetPayloadType() {
		case payloadTypeQueryReadMessages:
			var req nervv1.ReadMessagesRequest
			if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ReadMessagesRequest 失败: %v", err)
			}
			resp, err := b.collabEngine.ReadMessages(hCtx, &req)
			if err != nil {
				return nil, err
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeReadMessages, resp)

		case payloadTypeQueryReadDirectMessages:
			var req nervv1.ReadDirectMessagesRequest
			if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ReadDirectMessagesRequest 失败: %v", err)
			}
			resp, err := b.collabEngine.ReadDirectMessages(hCtx, viewer, &req)
			if err != nil {
				return nil, err
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeReadDirectMessages, resp)

		case payloadTypeQuerySearchForum:
			var req nervv1.SearchForumRequest
			if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SearchForumRequest 失败: %v", err)
			}
			resp, err := b.collabEngine.SearchForum(hCtx, &req)
			if err != nil {
				return nil, err
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeSearchForum, resp)

		case payloadTypeQueryResolveRef:
			var req nervv1.ResolveRefRequest
			if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ResolveRefRequest 失败: %v", err)
			}
			resp, err := b.collabEngine.ResolveRef(hCtx, viewer, req.GetUri(), req.GetMinEventRef())
			if err != nil {
				return nil, err
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeResolveRef, resp)

		case payloadTypeQueryTrace:
			var req nervv1.QueryTraceRequest
			if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 QueryTraceRequest 失败: %v", err)
			}
			resp, err := b.collabEngine.QueryTrace(hCtx, viewer, &req)
			if err != nil {
				return nil, err
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeQueryTrace, resp)

		case payloadTypeQueryLookupOpKey:
			var key nervv1.OpKey
			if err := proto.Unmarshal(env.GetPayload(), &key); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 OpKey 失败: %v", err)
			}
			return b.collabEngine.Lookup(hCtx, &key)

		case payloadTypeQueryAppliedThrough:
			var sk nervv1.StreamKey
			if err := proto.Unmarshal(env.GetPayload(), &sk); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 StreamKey 失败: %v", err)
			}
			ref, err := b.collabEngine.AppliedThrough(hCtx, &sk)
			if err != nil {
				return nil, err
			}
			if ref == nil {
				ref = &nervv1.EventRef{StreamKey: &sk}
			}
			return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeAppliedThrough, ref)

		default:
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "不支持的 collab_query 类型: %q", env.GetPayloadType())
		}
	})
}

// onHubIngressCommitted 在 Hub ingress.submit 成功写入权威流后同步广播公开消息至 streamHub、
// 触发全集群投递泵并同步 kvBucketRooms，确保网页主控台与全网节点实时可见。
func (b *appBackend) onHubIngressCommitted(ctx context.Context, env *nervv1.CanonicalEnvelope, ref *nervv1.EventRef) {
	if b == nil || env == nil || ref == nil || ref.GetStreamKey() == nil {
		return
	}
	sk := ref.GetStreamKey()
	scopeRef, _ := spi.FormatScopeRef(sk)

	b.mu.RLock()
	streamHub := b.streams
	b.mu.RUnlock()

	switch env.GetPayloadType() {
	case collab.PayloadMessagePosted:
		bm := b.broadcastCommittedAfterSeq(ctx, sk, ref.GetSeq())
		if streamHub != nil && bm != nil && bm.GetBody() != "" {
			streamHub.PublishScopeMessage(bm)
		}

	case collab.PayloadDirectMessage:
		b.broadcastCommittedAfterSeq(ctx, sk, ref.GetSeq())
		if streamHub != nil {
			var dm nervv1.DirectMessageSentEvent
			if proto.Unmarshal(env.GetPayload(), &dm) == nil && dm.GetBody() != "" {
				from := env.GetFrom()
				if from == "" && env.GetPrincipal() != nil {
					from = env.GetPrincipal().GetSubjectId()
				}
				to := strings.TrimSpace(env.GetTo())
				if to == "" && strings.HasPrefix(env.GetChannel(), "dm.") {
					to = strings.TrimPrefix(env.GetChannel(), "dm.")
				}
				ch := env.GetChannel()
				if from != "" && to != "" {
					if canonCh, err := spi.FormatDMChannel(from, to); err == nil {
						ch = canonCh
					}
				}
				uri, _ := spi.FormatEventRefURI(ref)
				streamHub.PublishScopeMessage(&nervv1.BoardMessage{
					Ref:              ref,
					ScopeRef:         scopeRef,
					EventUri:         uri,
					Channel:          ch,
					From:             from,
					Body:             dm.GetBody(),
					ExplicitMentions: []string{to},
					CreatedAt:        timestamppb.Now(),
				})
			}
		}

	case collab.PayloadRoomCreated:
		var rc nervv1.RoomCreatedEvent
		if proto.Unmarshal(env.GetPayload(), &rc) == nil && rc.GetConfig() != nil && scopeRef != "" {
			b.saveRoomSummaryMeta(ctx, &nervv1.RoomSummary{
				RoomScopeRef: scopeRef,
				Config:       proto.Clone(rc.GetConfig()).(*nervv1.ScopeConfig),
				CreatedBy:    env.GetPrincipal(),
				ProjectId:    rc.GetProjectId(),
				Closed:       false,
				CreatedAt:    timestamppb.Now(),
			})
		}

	case collab.PayloadRoomRoundOpened:
		var ro nervv1.RoomRoundOpenedEvent
		if proto.Unmarshal(env.GetPayload(), &ro) == nil && scopeRef != "" {
			b.updateRoomMetaOnControl(ctx, &nervv1.ControlRoomRequest{
				RoomScopeRef: scopeRef,
				Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
				RoundSpec:    ro.GetSpec(),
			})
			b.publishHubRoomState(ctx, streamHub, scopeRef)
		}

	case collab.PayloadRoomArchived:
		if scopeRef != "" {
			b.updateRoomMetaOnControl(ctx, &nervv1.ControlRoomRequest{
				RoomScopeRef: scopeRef,
				Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
			})
			b.publishHubRoomState(ctx, streamHub, scopeRef)
		}

	case collab.PayloadRoomRevealed:
		b.broadcastCommittedAfterSeq(ctx, sk, ref.GetSeq())
		b.publishHubRoomState(ctx, streamHub, scopeRef)

	case collab.PayloadRoomRevealReq:
		var ctl nervv1.ControlRoomRequest
		if proto.Unmarshal(env.GetPayload(), &ctl) == nil {
			if ctl.GetRoomScopeRef() == "" {
				ctl.RoomScopeRef = scopeRef
			}
			b.updateRoomMetaOnControl(ctx, &ctl)
			b.broadcastCommittedAfterSeq(ctx, sk, ref.GetSeq())
			if ctl.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
				ctl.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_BOARD {
				b.publishGraduatedTargetPost(ctx, sk, ref.GetSeq())
			}
			b.publishHubRoomState(ctx, streamHub, ctl.GetRoomScopeRef())
		}
	}
}

// publishGraduatedTargetPost 在会议室毕业（promote_to_forum / promote_to_board）提交后，
// 将目标论坛/看板流登记至 kvBucketStreams（确保重启 RecoverAllStreams 恢复），
// 并经 broadcastCommittedAfterSeq（内部调用 broadcastCommittedEnvelope）与 streamHub 实时广播目标新帖。
func (b *appBackend) publishGraduatedTargetPost(ctx context.Context, roomSK *nervv1.StreamKey, gradSeq uint64) {
	if b == nil || roomSK == nil || gradSeq == 0 || b.transport == nil || b.transport.AuthorityLog() == nil {
		return
	}
	evs, err := b.transport.AuthorityLog().Read(ctx, roomSK, gradSeq-1, 1)
	if err != nil || len(evs) == 0 || evs[0].GetPayloadType() != collab.PayloadRoomGraduated {
		return
	}
	var grad nervv1.RoomGraduatedEvent
	if err := proto.Unmarshal(evs[0].GetPayload(), &grad); err != nil {
		return
	}
	targetRef := grad.GetTargetEventRef()
	if targetRef == nil || targetRef.GetStreamKey() == nil || targetRef.GetSeq() == 0 {
		return
	}
	targetSK := targetRef.GetStreamKey()
	_ = b.ensureAuthorityStream(ctx, targetSK)
	bm := b.broadcastCommittedAfterSeq(ctx, targetSK, targetRef.GetSeq())
	b.mu.RLock()
	streamHub := b.streams
	b.mu.RUnlock()
	if streamHub != nil && bm != nil && (bm.GetBody() != "" || bm.GetTitle() != "") {
		streamHub.PublishScopeMessage(bm)
	}
}

func (b *appBackend) publishHubRoomState(ctx context.Context, streamHub interface {
	PublishRoomState(scopeRef string, header *nervv1.RoomStateHeader)
}, scopeRef string) {
	if streamHub == nil || b.collabEngine == nil || scopeRef == "" {
		return
	}
	if rs, _, err := b.collabEngine.RoomStateForViewer(ctx, scopeRef, nil); err == nil && rs != nil {
		streamHub.PublishRoomState(scopeRef, rs)
	}
}

// postInitialTaskMessage 发送 StartAgent 附带的初始任务并显式点名新 Agent：
// Worker Node 经 hubCollab 直送 Hub 权威流，Hub/Standalone 直接落权威流并推送 streamHub；
// 失败时显式返回错误，绝不静默吞掉。
func (b *appBackend) postInitialTaskMessage(
	ctx context.Context,
	caller *nervv1.Principal,
	startOpKey *nervv1.OpKey,
	swarmID, agentID, body string,
	refURIs []string,
) error {
	body = strings.TrimSpace(body)
	if body == "" {
		return nil
	}
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentID) == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "发送初始简报缺少 swarm_id 或 agent_id")
	}
	taskOpKey := &nervv1.OpKey{
		Issuer:      startOpKey.GetIssuer(),
		SubjectId:   startOpKey.GetSubjectId(),
		TargetScope: fmt.Sprintf("%s/swarm/%s", b.cfg.AuthorityID, swarmID),
		OpId:        startOpKey.GetOpId() + ":initial_task",
	}
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	if caller == nil {
		caller = b.principalFor(ctx, taskOpKey)
	}

	if b.hubCollab != nil {
		rawPayload, err := proto.Marshal(&nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:   body,
		})
		if err != nil {
			return err
		}
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion:  gateway.DefaultProtocolVersion,
			TargetStream:     sk,
			OpId:             taskOpKey.GetOpId(),
			OpKey:            taskOpKey,
			Principal:        caller,
			AuthorityId:      b.cfg.AuthorityID,
			SubjectSubpath:   collab.SubpathInitialTask,
			From:             caller.GetSubjectId(),
			Channel:          "main",
			ExplicitMentions: []string{agentID},
			RefUris:          refURIs,
			PayloadType:      collab.PayloadMessagePosted,
			Payload:          rawPayload,
		}
		digest, err := spi.ComputeIntentDigest(env)
		if err != nil {
			return err
		}
		env.IntentDigest = digest
		rawEnv, err := proto.Marshal(env)
		if err != nil {
			return err
		}
		res, err := b.hubCollab.Submit(ctx, &nervv1.SignedIntent{
			ProtocolVersion:   gateway.DefaultProtocolVersion,
			OpKey:             taskOpKey,
			IntentDigest:      digest,
			RawEnvelopeBytes:  rawEnv,
			Signer:            caller,
			TargetAuthorityId: b.cfg.AuthorityID,
			SignedAt:          timestamppb.Now(),
		})
		if err != nil {
			return err
		}
		if res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			code := res.GetErrorCode()
			if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			}
			return spi.NewError(code, "Hub 拒绝写入初始任务简报: %s", res.GetReason())
		}
		return nil
	}

	if b.collabEngine == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "CollabEngine 未就绪，无法写入初始任务简报")
	}
	authCtx := ctx
	if _, hasAuth := gateway.AuthFromContext(ctx); !hasAuth && caller != nil {
		authCtx = gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
	}
	res, err := b.submitToCollab(
		authCtx,
		taskOpKey,
		sk,
		collab.SubpathInitialTask,
		caller.GetSubjectId(),
		"",
		"main",
		[]string{agentID},
		refURIs,
		nil,
		nil,
		nil,
		collab.PayloadMessagePosted,
		&nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:   body,
		},
	)
	if err != nil {
		return err
	}
	if res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		code := res.GetErrorCode()
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
		}
		return spi.NewError(code, "写入初始任务简报被拒绝: %s", res.GetReason())
	}
	if res.GetReceipt().GetEventRef() != nil {
		msg := b.broadcastCommittedAfterSeq(authCtx, sk, res.GetReceipt().GetEventRef().GetSeq())
		if msg != nil && msg.GetBody() != "" {
			b.mu.RLock()
			streamHub := b.streams
			b.mu.RUnlock()
			if streamHub != nil {
				streamHub.PublishScopeMessage(msg)
			}
		}
	}
	return nil
}

// ---------------- 3. appSwarmController（Gatekeeper 跨节点编排实现） ----------------

var _ mcp.SwarmController = (*appSwarmController)(nil)

type appSwarmController struct {
	backend *appBackend
}

func newAppSwarmController(b *appBackend) mcp.SwarmController {
	return &appSwarmController{backend: b}
}

// resolveExternalCaller 当外部宿主 Coordinator 经 MCP 能力路径调 swarm_ctl 且不在本地 Runner 中时，
// 从 kvBucketAgents 补齐其真实 OwnerId / NodeId / SwarmId，替代 MCPPool 缺省回落的 local-owner / default-swarm。
func (c *appSwarmController) resolveExternalCaller(ctx context.Context, caller *nervv1.Principal, swarmID string) (*nervv1.Principal, string) {
	if c == nil || c.backend == nil || c.backend.kvStore() == nil || caller == nil {
		return caller, swarmID
	}
	sub := strings.TrimSpace(caller.GetSubjectId())
	if sub == "" {
		return caller, swarmID
	}
	var kvAg nervv1.Agent
	if err := c.backend.getProtoKV(ctx, kvBucketAgents, sub, &kvAg); err != nil || !isExternalHostAgent(&kvAg) {
		return caller, swarmID
	}
	effCaller := proto.Clone(caller).(*nervv1.Principal)
	if kvAg.GetOwnerId() != "" && (effCaller.GetOwnerId() == "" || effCaller.GetOwnerId() == "local-owner") {
		effCaller.OwnerId = kvAg.GetOwnerId()
	}
	if kvAg.GetNodeId() != "" && effCaller.GetNodeId() == "" {
		effCaller.NodeId = kvAg.GetNodeId()
	}
	effSwarm := strings.TrimSpace(swarmID)
	if (effSwarm == "" || effSwarm == "default-swarm") && kvAg.GetSwarmId() != "" {
		effSwarm = kvAg.GetSwarmId()
	}
	return effCaller, effSwarm
}

func (c *appSwarmController) ListNodes(ctx context.Context, caller *nervv1.Principal) ([]mcp.SwarmNodeInfo, error) {
	caller, _ = c.resolveExternalCaller(ctx, caller, "")
	ownerID := ""
	if caller != nil {
		ownerID = caller.GetOwnerId()
	}
	resp, err := c.backend.ListNodes(ctx, &nervv1.ListNodesRequest{OwnerId: ownerID})
	if err != nil {
		return nil, err
	}
	out := make([]mcp.SwarmNodeInfo, 0, len(resp.GetNodes()))
	for _, n := range resp.GetNodes() {
		if n == nil || n.GetNodeId() == "" {
			continue
		}
		info := mcp.SwarmNodeInfo{
			NodeID:    n.GetNodeId(),
			Hostname:  n.GetBeacon().GetHostname(),
			OS:        n.GetBeacon().GetOs(),
			Arch:      n.GetBeacon().GetArch(),
			State:     n.GetState().String(),
			Online:    n.GetOnline(),
			Harnesses: append([]string(nil), n.GetBeacon().GetHarnesses()...),
		}
		if n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE && n.GetOnline() {
			if mResp, mErr := c.backend.ListNodeHarnessModels(ctx, caller, &nervv1alpha1.ListNodeHarnessModelsRequest{
				NodeId:  n.GetNodeId(),
				Refresh: false,
			}); mErr == nil && mResp != nil {
				info.Models = mResp.GetHarnesses()
			}
		}
		out = append(out, info)
	}
	return out, nil
}

func (c *appSwarmController) ListMembers(ctx context.Context, caller *nervv1.Principal, swarmID string) ([]*nervv1.Agent, error) {
	caller, swarmID = c.resolveExternalCaller(ctx, caller, swarmID)
	resp, err := c.backend.ListAgents(ctx, caller, &nervv1.ListAgentsRequest{SwarmId: swarmID})
	if err != nil {
		return nil, err
	}
	return resp.GetAgents(), nil
}

// GetSwarmProjectID 查询指定 Swarm 所属的 project_id，供 swarm_ctl(status/list) 补齐项目元信息。
func (c *appSwarmController) GetSwarmProjectID(ctx context.Context, caller *nervv1.Principal, swarmID string) string {
	_, swarmID = c.resolveExternalCaller(ctx, caller, swarmID)
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || c.backend == nil || c.backend.kvStore() == nil {
		return ""
	}
	var sw nervv1.Swarm
	if err := c.backend.getProtoKV(ctx, kvBucketSwarms, swarmID, &sw); err == nil {
		return strings.TrimSpace(sw.GetProjectId())
	}
	return ""
}

// ResolveExternalCaller 为 MCP Pool 还原外部宿主 Coordinator 的真实 Principal 与 SwarmId。
func (c *appSwarmController) ResolveExternalCaller(ctx context.Context, agentID string) (*nervv1.Principal, string, bool) {
	if c == nil || c.backend == nil || c.backend.kvStore() == nil {
		return nil, "", false
	}
	sub := strings.TrimSpace(agentID)
	if sub == "" {
		return nil, "", false
	}
	var kvAg nervv1.Agent
	if err := c.backend.getProtoKV(ctx, kvBucketAgents, sub, &kvAg); err != nil || !isExternalHostAgent(&kvAg) {
		return nil, "", false
	}
	ownerID := kvAg.GetOwnerId()
	if ownerID == "" {
		ownerID = c.backend.cfg.OwnerID
	}
	return &nervv1.Principal{
		Issuer:     c.backend.cfg.AuthorityID,
		SubjectId:  kvAg.GetAgentId(),
		Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:    ownerID,
		NodeId:     kvAg.GetNodeId(),
		InstanceId: kvAg.GetInstanceId(),
		RunEpoch:   kvAg.GetRunEpoch(),
	}, kvAg.GetSwarmId(), true
}

// ListOpenCardsForSwarm 返回与目标 Swarm 成员关联的未决审批卡摘要，供 swarm_ctl(status/list) 显式标注阻塞态。
func (c *appSwarmController) ListOpenCardsForSwarm(ctx context.Context, caller *nervv1.Principal, swarmID string) ([]mcp.PendingCardBrief, error) {
	if c == nil || c.backend == nil {
		return nil, nil
	}
	caller, swarmID = c.resolveExternalCaller(ctx, caller, swarmID)
	authCtx := ctx
	if caller != nil {
		authCtx = gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
	}
	members, err := c.ListMembers(ctx, caller, swarmID)
	if err != nil {
		return nil, err
	}
	agentByInstance := make(map[string]string, len(members))
	for _, ag := range members {
		if inst := strings.TrimSpace(ag.GetInstanceId()); inst != "" {
			agentByInstance[inst] = ag.GetAgentId()
		}
	}
	inbox, err := c.backend.ListInbox(authCtx, &nervv1.ListInboxRequest{IncludeResolved: false})
	if err != nil {
		return nil, err
	}
	var out []mcp.PendingCardBrief
	for _, item := range inbox.GetItems() {
		card := item.GetCard()
		if card == nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		inst := strings.TrimSpace(card.GetRequestKey().GetInstanceId())
		agID := ""
		if inst != "" {
			matchedAgent, ok := agentByInstance[inst]
			if !ok {
				continue
			}
			agID = matchedAgent
		}
		out = append(out, mcp.PendingCardBrief{
			CardID:     card.GetCardId(),
			Kind:       card.GetKind().String(),
			AgentID:    agID,
			InstanceID: inst,
			ActionType: card.GetActionType(),
			Summary:    card.GetOperatorSummaryUnsigned(),
			ShortCode:  card.GetShortCode(),
		})
	}
	return out, nil
}

// ListRooms 列出当前调用方可见的活跃会议室摘要，供 room_ctl(action="list") 透传。
func (c *appSwarmController) ListRooms(ctx context.Context, caller *nervv1.Principal, projectID string) ([]*nervv1.RoomSummary, error) {
	if c == nil || c.backend == nil {
		return nil, nil
	}
	caller, _ = c.resolveExternalCaller(ctx, caller, "")
	resp, err := c.backend.ListRooms(ctx, caller, &nervv1.ListRoomsRequest{
		ProjectId:     strings.TrimSpace(projectID),
		IncludeClosed: false,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetRooms(), nil
}

func (c *appSwarmController) StartWorker(ctx context.Context, req mcp.SwarmWorkerStartRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	caller, swarmID := c.resolveExternalCaller(ctx, req.Caller, req.SwarmID)
	authCtx := ctx
	if caller != nil {
		authCtx = gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
	}
	if ws := strings.TrimSpace(req.Workspace); ws != "" {
		authCtx = WithWorkspaceMode(authCtx, ws)
	}
	// 保留空 node_id / harness / work_dir / model / effort / permission_mode，交由 StartAgent 统一执行同 Swarm 默认值继承与推导。
	resp, err := c.backend.StartAgent(authCtx, &nervv1alpha1.StartAgentRequest{
		OpKey:           req.OpKey,
		SwarmId:         swarmID,
		NodeId:          strings.TrimSpace(req.NodeID),
		Name:            req.Name,
		Role:            req.Role,
		Harness:         req.Harness,
		Model:           req.Model,
		Effort:          req.Effort,
		WorkDir:         req.WorkDir,
		PermissionMode:  req.PermissionMode,
		InitialTaskBody: req.Brief,
	})
	if err != nil {
		return nil, nil, err
	}
	return resp.GetAgent(), resp.GetResult(), nil
}

func (c *appSwarmController) ControlWorker(ctx context.Context, req mcp.SwarmWorkerControlRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	caller, swarmID := c.resolveExternalCaller(ctx, req.Caller, req.SwarmID)
	authCtx := ctx
	if caller != nil {
		authCtx = gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
	}
	targetID := strings.TrimSpace(req.Target)
	if agentsResp, err := c.backend.ListAgents(authCtx, caller, &nervv1.ListAgentsRequest{SwarmId: swarmID}); err == nil {
		var byNameMatch string
		exact := false
		for _, ag := range agentsResp.GetAgents() {
			if ag.GetAgentId() == targetID {
				exact = true
				break
			}
			if ag.GetName() == targetID {
				if byNameMatch == "" || ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
					byNameMatch = ag.GetAgentId()
				}
			}
		}
		if !exact && byNameMatch != "" {
			targetID = byNameMatch
		}
	}
	resp, err := c.backend.ControlAgent(authCtx, &nervv1.ControlAgentRequest{
		OpKey:     req.OpKey,
		AgentId:   targetID,
		Action:    req.Action,
		TurnId:    req.TurnID,
		SteerBody: req.SteerBody,
	})
	if err != nil {
		return nil, nil, err
	}
	return resp.GetAgent(), resp.GetResult(), nil
}
