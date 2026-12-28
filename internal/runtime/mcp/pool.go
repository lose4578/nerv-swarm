package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/refget"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// directMessageReader 为可选扩展接口：支持 board_read(selector="dm.*") 路由至隔离私信表 ReadDirectMessages。
type directMessageReader interface {
	ReadDirectMessages(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error)
}

// swarmProjectResolver 为可选扩展接口：支持 swarm_ctl(status/list) 与 forum_* 推导 Swarm 关联的 project_id。
type swarmProjectResolver interface {
	GetSwarmProjectID(ctx context.Context, caller *nervv1.Principal, swarmID string) string
}

// externalCallerResolver 为可选扩展接口：支持外部宿主 Coordinator 经 MCP 能力路径调用时还原真实主体与 SwarmID。
type externalCallerResolver interface {
	ResolveExternalCaller(ctx context.Context, agentID string) (*nervv1.Principal, string, bool)
}

// pendingCardResolver 为可选扩展接口：支持 swarm_ctl(status/list) 显式标注成员的未决审批卡阻塞态。
type pendingCardResolver interface {
	ListOpenCardsForSwarm(ctx context.Context, caller *nervv1.Principal, swarmID string) ([]PendingCardBrief, error)
}

// roomLister 为可选扩展接口：支持 room_ctl(action="list") 列出当前可见活跃会议室。
type roomLister interface {
	ListRooms(ctx context.Context, caller *nervv1.Principal, projectID string) ([]*nervv1.RoomSummary, error)
}

// SwarmEnvelopePolicy 定义 Gatekeeper swarm_ctl(add) 的 Owner Profile 包络约束。
type SwarmEnvelopePolicy struct {
	MaxMembers       int
	AllowedTemplates map[string]bool
}

// PoolConfig 配置分角色静态 MCP 2026-07-28 端点池。
type PoolConfig struct {
	AuthorityID string
	NodeID      string
	// EnableOperatorEndpoint 为 Wave 2 开关，Wave 1 默认 false 确保 4 活跃端点 Golden 哈希纯净。
	EnableOperatorEndpoint bool
	// AllowedOrigins 允许跨域 Origin 白名单（默认仅放行回环与无 Origin 的本机客户端，防 DNS Rebinding）。
	AllowedOrigins []string
	Store          *localstore.LocalStateDB
	Runner         *delivery.Runner
	Collab         spi.CollabEngine
	RefResolver    spi.RefResolver
	Workspace      spi.WorkspaceManager
	SwarmEnvelope  SwarmEnvelopePolicy
	Now            func() time.Time
}

// Pool 是共享单个低内存 HTTP 服务的按角色静态 MCP 端点池（7/8/10/13 + 可选 Wave 2 operator）。
type Pool struct {
	authorityID            string
	nodeID                 string
	enableOperatorEndpoint bool
	allowedOrigins         map[string]bool
	runner                 *delivery.Runner
	collab                 spi.CollabEngine
	refGuard               *refget.Guard
	workspace              spi.WorkspaceManager
	opDeriver              *OpIDDeriver
	envelope               SwarmEnvelopePolicy
	now                    func() time.Time
	ctlMu                  sync.RWMutex
	swarmCtl               SwarmController

	// 启动即冻结各活跃端点工具允许集与规范 JSON 字节。
	allowedTools map[string]map[string]bool
	toolsJSON    map[string][]byte
	toolsSHA     map[string]string
}

// NewPool 创建并预冻结静态 MCP 端点池。
func NewPool(cfg PoolConfig) (*Pool, error) {
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "local-authority"
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "local-node"
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	deriver, err := NewOpIDDeriver(cfg.Store, cfg.Now)
	if err != nil {
		return nil, err
	}

	origins := make(map[string]bool, len(cfg.AllowedOrigins))
	for _, o := range cfg.AllowedOrigins {
		origins[strings.ToLower(strings.TrimRight(o, "/"))] = true
	}

	p := &Pool{
		authorityID:            cfg.AuthorityID,
		nodeID:                 cfg.NodeID,
		enableOperatorEndpoint: cfg.EnableOperatorEndpoint,
		allowedOrigins:         origins,
		runner:                 cfg.Runner,
		collab:                 cfg.Collab,
		refGuard:               refget.NewGuard(cfg.RefResolver),
		workspace:              cfg.Workspace,
		opDeriver:              deriver,
		envelope:               cfg.SwarmEnvelope,
		now:                    cfg.Now,
		allowedTools:           make(map[string]map[string]bool),
		toolsJSON:              make(map[string][]byte),
		toolsSHA:               make(map[string]string),
	}

	paths := Wave1EndpointPaths()
	if cfg.EnableOperatorEndpoint {
		paths = append(paths, PathOperator)
	}
	for _, ep := range paths {
		raw, err := CanonicalToolsListJSON(ep)
		if err != nil {
			return nil, err
		}
		sha, err := EndpointToolsSHA256(ep)
		if err != nil {
			return nil, err
		}
		p.toolsJSON[ep] = raw
		p.toolsSHA[ep] = sha
		set := make(map[string]bool)
		for _, t := range ToolsForEndpoint(ep) {
			set[t.Name] = true
		}
		p.allowedTools[ep] = set
	}
	return p, nil
}

// SetSwarmController 线程安全地注入跨节点编排控制器（由组合根装配；未注入时自动回退本地 Runner）。
func (p *Pool) SetSwarmController(ctl SwarmController) {
	p.ctlMu.Lock()
	p.swarmCtl = ctl
	p.ctlMu.Unlock()
}

func (p *Pool) swarmController() SwarmController {
	p.ctlMu.RLock()
	ctl := p.swarmCtl
	p.ctlMu.RUnlock()
	return ctl
}

// ActiveEndpoints 返回当前已挂载的全部活跃静态端点路径。
func (p *Pool) ActiveEndpoints() []string {
	paths := Wave1EndpointPaths()
	if p.enableOperatorEndpoint {
		paths = append(paths, PathOperator)
	}
	return paths
}

// EndpointMeta 返回指定角色对应的静态端点路径与冻结 tools/list SHA-256（供 ExplainAgent 展示）。
func (p *Pool) EndpointMeta(role nervv1.McpEndpointRole) (string, string) {
	ep := EndpointPathForRole(role)
	return ep, p.toolsSHA[ep]
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// ServeHTTP 实现双栈 MCP 2026-07-28 + 旧 initialize/server/discover 握手处理器。
func (p *Pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 1. Origin 强校验（防浏览器 DNS Rebinding 攻击，Doc 02 §3.1 #2）。
	if origin := r.Header.Get("Origin"); origin != "" && !p.isAllowedOrigin(origin) {
		http.Error(w, "forbidden origin", http.StatusForbidden)
		return
	}

	ep := r.URL.Path
	if _, ok := p.allowedTools[ep]; !ok {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, DefaultBridgeMaxFrameBytes+1))
	if err != nil {
		writeRPCError(w, nil, -32700, "读取请求失败: "+err.Error(), nil)
		return
	}
	if len(body) > DefaultBridgeMaxFrameBytes {
		writeRPCError(w, nil, -32600, "请求超过最大帧限制", map[string]string{"error_code": nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE.String()})
		return
	}

	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeRPCError(w, nil, -32700, "非法 JSON-RPC 载荷: "+err.Error(), nil)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("MCP-Protocol-Version", ProtocolVersion20260728)

	// 2. 双栈协议分发：
	//   - 经 Pre-Wave-0 探针 11（#61/#63）实证：codex stdio 首帧发 server/discover 且强校验 resultType，
	//     返回 -32601 可使 codex/claude/agy/opencode 四家统一确定性回退至 initialize 握手；
	//   - 同时完全支持 MCP 2026-07-28 无状态直调 tools/list 与 tools/call（停启重连免重握手）。
	switch req.Method {
	case "server/discover":
		writeRPCError(w, req.ID, -32601, "server/discover not enabled in dual-stack compat mode; use initialize or stateless tools/list", nil)
	case "initialize":
		// 兼容旧 MCP 客户端（Pre-Wave-0 探针 11 实证 claude/agy/opencode 2025-11-25 与 codex 2025-06-18）。
		var initParams struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &initParams)
		negotiated := ProtocolVersion20260728
		switch initParams.ProtocolVersion {
		case ProtocolVersionLegacyCompat, "2025-06-18", "2024-11-05":
			negotiated = initParams.ProtocolVersion
		}
		writeRPCResult(w, req.ID, map[string]any{
			"protocolVersion": negotiated,
			"serverInfo":      map[string]any{"name": "nerv-mcp", "version": "1.0.0"},
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
		})
	case "notifications/initialized", "notifications/roots/list_changed":
		// 纯通知帧无需返回结果。
		w.WriteHeader(http.StatusAccepted)
	case "ping":
		writeRPCResult(w, req.ID, map[string]any{})
	case "resources/list":
		writeRPCResult(w, req.ID, map[string]any{"resources": []any{}})
	case "resources/templates/list":
		writeRPCResult(w, req.ID, map[string]any{"resourceTemplates": []any{}})
	case "prompts/list":
		writeRPCResult(w, req.ID, map[string]any{"prompts": []any{}})
	case "tools/list":
		// 直接输出预冻结的规范字节，100% 保护 Prompt Cache 字节不变性。
		writeRPCResult(w, req.ID, json.RawMessage(p.toolsJSON[ep]))
	case "tools/call":
		p.handleToolsCall(w, r, ep, req)
	default:
		writeRPCError(w, req.ID, -32601, "未支持的方法: "+req.Method, nil)
	}
}

func (p *Pool) handleToolsCall(w http.ResponseWriter, r *http.Request, ep string, req rpcRequest) {
	var params struct {
		Name       string          `json:"name"`
		Arguments  json.RawMessage `json:"arguments"`
		ToolCallID string          `json:"tool_call_id,omitempty"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		writeRPCError(w, req.ID, -32602, "非法 tools/call 参数: "+err.Error(), nil)
		return
	}
	if !p.allowedTools[ep][params.Name] {
		writeRPCError(w, req.ID, -32601, fmt.Sprintf("端点 %s 未暴露工具 %q", ep, params.Name), map[string]string{
			"error_code": nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(),
		})
		return
	}

	attr := parseAttributionFromRequest(r)
	if attr.ToolCallID == "" && params.ToolCallID != "" {
		attr.ToolCallID = params.ToolCallID
	}

	result, err := p.executeTool(r.Context(), ep, attr, params.Name, params.Arguments)
	if err != nil {
		code := spi.ErrorCodeOf(err)
		writeRPCError(w, req.ID, -32000, err.Error(), map[string]string{
			"error_code": code.String(),
		})
		return
	}

	encoded, err := json.Marshal(result)
	if err != nil {
		writeRPCError(w, req.ID, -32603, err.Error(), nil)
		return
	}
	writeRPCResult(w, req.ID, map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": string(encoded)},
		},
		"structuredContent": result,
	})
}

func (p *Pool) executeTool(ctx context.Context, ep string, attr CallAttribution, toolName string, rawArgs json.RawMessage) (any, error) {
	if len(rawArgs) == 0 {
		rawArgs = []byte("{}")
	}

	switch toolName {
	case "board_post":
		return p.toolBoardPost(ctx, ep, attr, rawArgs)
	case "board_read":
		return p.toolBoardRead(ctx, attr, rawArgs)
	case "swarm_park":
		return p.toolSwarmPark(ctx, attr, rawArgs)
	case "dm_send":
		return p.toolDMSend(ctx, attr, rawArgs)
	case "ref_get":
		return p.toolRefGet(ctx, attr, rawArgs)
	case "artifact_put":
		return p.toolArtifactPut(ctx, attr, rawArgs)
	case "lease_op":
		return p.toolLeaseOp(ctx, attr, rawArgs)
	case "nerv_skill":
		return p.toolNervSkill(rawArgs)
	case "forum_browse":
		return p.toolForumBrowse(ctx, attr, rawArgs)
	case "forum_search":
		return p.toolForumSearch(ctx, attr, rawArgs)
	case "forum_post":
		return p.toolForumPost(ctx, attr, rawArgs)
	case "grant_direct_link":
		return p.toolGrantDirectLink(ctx, attr, rawArgs)
	case "swarm_ctl":
		return p.toolSwarmCtl(ctx, attr, rawArgs)
	case "room_ctl":
		return p.toolRoomCtl(ctx, attr, rawArgs)
	case "mesh_overview":
		if ep != PathOperator {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅 operator 端点可用")
		}
		return p.toolOperatorOverview(ctx)
	case "draft_sign_card":
		if ep != PathOperator {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅 operator 端点可用")
		}
		return map[string]any{"status": "drafted_pending_human_signoff"}, nil
	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "未知工具 %q", toolName)
	}
}

func (p *Pool) toolNervSkill(rawArgs json.RawMessage) (any, error) {
	var args struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	return ExecuteNervSkill(args.Name)
}

func (p *Pool) toolBoardPost(ctx context.Context, ep string, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		ScopeRef string   `json:"scope_ref"`
		Selector string   `json:"selector"`
		Intent   string   `json:"intent"`
		Body     string   `json:"body"`
		Mentions []string `json:"mentions"`
		Parents  []string `json:"parents"`
		Round    uint32   `json:"round"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.Body == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "board_post 缺少 body")
	}

	intentKind := nervv1.IntentKind_INTENT_KIND_MESSAGE
	switch args.Intent {
	case "", "message":
		intentKind = nervv1.IntentKind_INTENT_KIND_MESSAGE
	case "done":
		intentKind = nervv1.IntentKind_INTENT_KIND_DONE
	case "round_entry":
		intentKind = nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY
		if args.Round == 0 {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, "round_entry 必须提供有效的当前开放盲评 round >= 1")
		}
	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 board_post.intent=%q", args.Intent)
	}

	principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	scopeRef := strings.TrimSpace(args.ScopeRef)
	if scopeRef == "" {
		scopeRef = fmt.Sprintf("board://%s/%s/1", p.authorityID, swarmID)
	}
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	if parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT ||
		parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL {
		if ep == PathWorker || ep == PathWorkerSearch {
			return nil, spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				`worker 无论坛写入权限，严禁对 board_post 传 scope_ref="forum://..."；请先在主板汇报结论，由 gardener 或 coordinator 通过 forum_post 发布`,
			)
		}
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			`严禁对 board_post 传 scope_ref="forum://..."，请改用专用工具 forum_post`,
		)
	}

	opID, err := p.deriveOpID(ctx, attr, "board_post", rawArgs)
	if err != nil {
		return nil, err
	}
	payloadBytes, err := proto.Marshal(&nervv1.MessagePostedEvent{
		Intent: intentKind,
		Body:   args.Body,
		Round:  args.Round,
	})
	if err != nil {
		return nil, err
	}

	parentRefs, err := p.resolveEventRefURIs(ctx, attr, principal, normalizeScopeEventRefURIs(scopeRef, args.Parents))
	if err != nil {
		return nil, err
	}

	channel := strings.TrimSpace(args.Selector)
	if channel == "" && parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
		// Swarm 主对话未传 selector 时优先沿用当前活跃回合的公开触发频道，兜底归属主频道 "main"。
		if p.runner != nil && attr.AgentID != "" {
			if activeCh := strings.TrimSpace(p.runner.ActiveTurnChannel(attr.AgentID, attr.TurnID)); activeCh != "" && !strings.HasPrefix(activeCh, "dm.") {
				channel = activeCh
			}
		}
		if channel == "" {
			channel = "main"
		}
	}

	res, err := p.submitEnvelope(ctx, principal, opID, parsed.StreamKey, channel, args.Mentions, parentRefs, nil, "nerv.v1.MessagePostedEvent", payloadBytes)
	if err == nil && res != nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && p.runner != nil && attr.AgentID != "" {
		p.runner.MarkTurnPosted(attr.AgentID, attr.TurnID)
		sourceRef := ""
		if ref := res.GetReceipt().GetEventRef(); ref != nil {
			sourceRef, _ = spi.FormatEventRefURI(ref)
		}
		p.runner.RecordBoardPostActivity(ctx, attr.AgentID, attr.TurnID, channel, args.Body, sourceRef)
	}
	return res, err
}

func (p *Pool) toolBoardRead(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		ScopeRef string   `json:"scope_ref"`
		Selector string   `json:"selector"`
		Seqs     []uint64 `json:"seqs"`
		Tail     uint32   `json:"tail"`
		Limit    uint32   `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if len(args.Seqs) > 0 && args.Tail > 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "board_read 不能同时指定 seqs 与 tail")
	}
	if args.Limit == 0 {
		args.Limit = 20
	}

	principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	scopeRef := strings.TrimSpace(args.ScopeRef)
	if scopeRef == "" && swarmID != "" {
		scopeRef = fmt.Sprintf("board://%s/%s/1", p.authorityID, swarmID)
	}

	selector := strings.TrimSpace(args.Selector)
	if strings.HasPrefix(selector, "dm.") {
		return p.readDirectMessagesViaBoardRead(ctx, attr, principal, scopeRef, swarmID, selector, args.Seqs, args.Tail, args.Limit)
	}

	// 定点 seqs[] 拉取：直走 CollabEngine.ReadMessages，绝不推进服务端增量游标！
	if len(args.Seqs) > 0 {
		if p.collab == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
		}
		resp, err := p.collab.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: scopeRef,
			Channel:  selector,
			Seqs:     args.Seqs,
			Limit:    args.Limit,
		})
		if err != nil {
			return nil, err
		}
		head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), resp.GetMessages())
		return map[string]any{
			"messages":        resp.GetMessages(),
			"head":            head,
			"applied_through": resp.GetAppliedThrough(),
			"room_state":      resp.GetRoomState(),
			"cursor_advanced": false,
		}, nil
	}

	// tail=N 拉取最近 N 条（升序返回，不推进服务端读游标，解决重生或半路入群读空问题）。
	if args.Tail > 0 {
		if p.collab == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
		}
		resp, err := p.collab.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: scopeRef,
			Channel:  selector,
			Latest:   true,
			Limit:    args.Tail,
		})
		if err != nil {
			return nil, err
		}
		msgs := resp.GetMessages()
		if len(msgs) > int(args.Tail) {
			msgs = msgs[len(msgs)-int(args.Tail):]
		}
		head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), msgs)
		return map[string]any{
			"messages":        msgs,
			"head":            head,
			"applied_through": resp.GetAppliedThrough(),
			"room_state":      resp.GetRoomState(),
			"cursor_advanced": false,
		}, nil
	}

	// 不带 seqs/tail：按已与入箱解耦的模型可见读游标（read_cursor_seq）翻页未读批次，模型无需手填 since；
	// 子代理读绝不推进父会话游标，且生成读响应绝不推进 acknowledged_coverage。
	if p.collab != nil {
		var afterRef *nervv1.EventRef
		if p.runner != nil && attr.AgentID != "" && scopeRef != "" {
			if lastSeq, err := p.runner.ReadCursorSeq(ctx, attr.AgentID, scopeRef); err == nil && lastSeq > 0 {
				if parsed, pErr := spi.ParseScopeRef(scopeRef); pErr == nil {
					afterRef = &nervv1.EventRef{StreamKey: parsed.StreamKey, Seq: lastSeq}
				}
			}
		}
		resp, err := p.collab.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: scopeRef,
			Channel:  selector,
			AfterRef: afterRef,
			Limit:    args.Limit,
		})
		if err != nil {
			return nil, err
		}
		var maxSeq uint64
		for _, m := range resp.GetMessages() {
			if s := m.GetRef().GetSeq(); s > maxSeq {
				maxSeq = s
			}
		}
		advanced := false
		if !attr.IsSubagent && maxSeq > 0 && p.runner != nil && attr.AgentID != "" {
			if err := p.runner.AdvanceReadCursor(ctx, attr.AgentID, scopeRef, maxSeq, false); err == nil {
				advanced = true
			}
		}
		head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), resp.GetMessages())
		return map[string]any{
			"messages":        resp.GetMessages(),
			"head":            head,
			"applied_through": resp.GetAppliedThrough(),
			"room_state":      resp.GetRoomState(),
			"subagent_read":   attr.IsSubagent,
			"cursor_advanced": advanced,
		}, nil
	}
	if p.runner != nil && attr.AgentID != "" {
		frames, err := p.runner.ReadUnread(ctx, attr.AgentID, scopeRef, int(args.Limit), attr.IsSubagent)
		if err != nil {
			return nil, err
		}
		var head uint64
		for _, f := range frames {
			if s := f.GetEventRef().GetSeq(); s > head {
				head = s
			}
		}
		return map[string]any{
			"frames":          frames,
			"head":            head,
			"scope_ref":       scopeRef,
			"subagent_read":   attr.IsSubagent,
			"cursor_advanced": false,
		}, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
}

func (p *Pool) toolSwarmPark(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	if p.runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "AgentRunner 未装配")
	}
	if attr.AgentID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "swarm_park 缺少 Agent 归因身份")
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(rawArgs, &rawMap); err != nil {
		return nil, err
	}
	var watches []spi.WatchScope
	if rawWatches, hasWatches := rawMap["watches"]; hasWatches && string(rawWatches) != "null" {
		var parsed []struct {
			ScopeRef     string `json:"scope_ref"`
			Selector     string `json:"selector"`
			MentionsOnly *bool  `json:"mentions_only"`
		}
		if err := json.Unmarshal(rawWatches, &parsed); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 watches 格式: %v", err)
		}
		// 显式传空列表 watches:[] 按 Doc 02 §3.2 显式拒绝。
		if len(parsed) == 0 {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "watches 不允许为空列表，省略该参数即监听全部已授权订阅")
		}
		for _, item := range parsed {
			watches = append(watches, spi.WatchScope{
				ScopeRef:     item.ScopeRef,
				Selector:     item.Selector,
				MentionsOnly: item.MentionsOnly,
			})
		}
	}

	mentionsOnly := true
	if rawMO, ok := rawMap["mentions_only"]; ok && string(rawMO) != "null" {
		if err := json.Unmarshal(rawMO, &mentionsOnly); err != nil {
			return nil, err
		}
	}

	res, err := p.runner.ParkWithActor(ctx, attr.AgentID, spi.ParkRequest{
		Watches:      watches,
		MentionsOnly: mentionsOnly,
	}, attr.IsSubagent)
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"status":          string(res.Status),
		"wait_generation": res.WaitGeneration,
		"frames":          res.Frames,
	}
	if strings.EqualFold(string(res.Status), "quiet") {
		out["hint"] = "45 秒有界心跳窗口到期无新消息，属正常心跳状态；若仍在等待请直接续调 swarm_park"
	}
	return out, nil
}

func (p *Pool) toolDMSend(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		To   string `json:"to"`
		Body string `json:"body"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.To == "" || args.Body == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "dm_send 必须指定 to 与 body")
	}
	principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	opID, err := p.deriveOpID(ctx, attr, "dm_send", rawArgs)
	if err != nil {
		return nil, err
	}
	sk := &nervv1.StreamKey{
		AuthorityId: p.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	payloadBytes, err := proto.Marshal(&nervv1.DirectMessageSentEvent{
		PairId: fmt.Sprintf("%s:%s", principal.GetSubjectId(), args.To),
		Body:   args.Body,
	})
	if err != nil {
		return nil, err
	}
	res, err := p.submitEnvelope(ctx, principal, opID, sk, "dm."+args.To, nil, nil, nil, "nerv.v1.DirectMessageSentEvent", payloadBytes)
	if err == nil && res != nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && p.runner != nil && attr.AgentID != "" {
		p.runner.MarkTurnPosted(attr.AgentID, attr.TurnID)
	}
	return res, err
}

func (p *Pool) toolRefGet(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	principal, _, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	return p.refGuard.Resolve(ctx, refget.CallerContext{
		Viewer:        principal,
		TrustTier:     p.callerTrustTier(ctx, attr),
		HomeAuthority: p.authorityID,
	}, args.URI, nil)
}

func (p *Pool) toolArtifactPut(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	if p.workspace == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "WorkspaceManager 未装配")
	}
	var args struct {
		Bytes      string `json:"bytes"`
		ContentRef string `json:"content_ref"`
		MediaType  string `json:"media_type"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	principal, _, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	opID, err := p.deriveOpID(ctx, attr, "artifact_put", rawArgs)
	if err != nil {
		return nil, err
	}
	desc, opRes, err := p.workspace.PutArtifact(ctx, &nervv1.PutArtifactRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      principal.GetIssuer(),
			SubjectId:   principal.GetSubjectId(),
			TargetScope: "artifact:cas",
			OpId:        opID,
		},
		Data:      []byte(args.Bytes),
		MediaType: args.MediaType,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"descriptor": desc, "result": opRes}, nil
}

func (p *Pool) toolLeaseOp(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	if p.workspace == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "WorkspaceManager 未装配")
	}
	var args struct {
		Action          string `json:"action"`
		RepoID          string `json:"repo_id"`
		TargetRef       string `json:"target_ref"`
		ExpectedHead    string `json:"expected_head"`
		NewCommit       string `json:"new_commit"`
		TreeDigest      string `json:"tree_digest"`
		VerificationRef string `json:"verification_ref"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	principal, _, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	opID, err := p.deriveOpID(ctx, attr, "lease_op", rawArgs)
	if err != nil {
		return nil, err
	}
	opKey := &nervv1.OpKey{
		Issuer:      principal.GetIssuer(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: fmt.Sprintf("repo:%s:%s", args.RepoID, args.TargetRef),
		OpId:        opID,
	}

	var verRef *nervv1.EventRef
	if args.VerificationRef != "" {
		verRef, err = p.resolveEventRefURI(ctx, attr, principal, args.VerificationRef)
		if err != nil {
			return nil, err
		}
	}

	// v3.2.1：publish 动作直连 WorkspaceManager.PublishRef 受管 git update-ref CAS。
	if args.Action == "publish" {
		res, err := p.workspace.PublishRef(ctx, &nervv1.PublishRefRequest{
			Key:             opKey,
			RepoId:          args.RepoID,
			TargetRef:       args.TargetRef,
			ExpectedHead:    args.ExpectedHead,
			NewCommit:       args.NewCommit,
			TreeDigest:      args.TreeDigest,
			VerificationRef: verRef,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"result": res}, nil
	}

	var action nervv1.LeaseAction
	switch args.Action {
	case "acquire":
		action = nervv1.LeaseAction_LEASE_ACTION_ACQUIRE
	case "renew":
		action = nervv1.LeaseAction_LEASE_ACTION_RENEW
	case "release":
		action = nervv1.LeaseAction_LEASE_ACTION_RELEASE
	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 lease_op.action=%q", args.Action)
	}
	rec, res, err := p.workspace.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey:           opKey,
		Action:          action,
		RepoId:          args.RepoID,
		TargetRef:       args.TargetRef,
		ExpectedHead:    args.ExpectedHead,
		NewCommit:       args.NewCommit,
		TreeDigest:      args.TreeDigest,
		VerificationRef: verRef,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"lease": rec, "result": res}, nil
}

func (p *Pool) toolForumBrowse(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	if p.collab == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
	}
	var args struct {
		Scope string `json:"scope"`
		Limit uint32 `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := p.resolveForumScopeRef(ctx, attr, args.Scope)
	if err != nil {
		return nil, err
	}
	if args.Limit == 0 {
		args.Limit = 20
	}
	return p.collab.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef, Limit: args.Limit})
}

func (p *Pool) toolForumSearch(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	if p.collab == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
	}
	var args struct {
		Scope string `json:"scope"`
		Query string `json:"query"`
		Limit uint32 `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := p.resolveForumScopeRef(ctx, attr, args.Scope)
	if err != nil {
		return nil, err
	}
	if args.Limit == 0 {
		args.Limit = 20
	}
	return p.collab.SearchForum(ctx, &nervv1.SearchForumRequest{ScopeRef: scopeRef, Query: args.Query, Limit: args.Limit})
}

func (p *Pool) toolForumPost(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Scope      string   `json:"scope"`
		Title      string   `json:"title"`
		Body       string   `json:"body"`
		Parents    []string `json:"parents"`
		SourceRefs []string `json:"source_refs"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := p.resolveForumScopeRef(ctx, attr, args.Scope)
	if err != nil {
		return nil, err
	}
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	principal, _, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	parentRefs, err := p.resolveEventRefURIs(ctx, attr, principal, normalizeScopeEventRefURIs(scopeRef, args.Parents))
	if err != nil {
		return nil, err
	}
	for _, su := range args.SourceRefs {
		if _, err := spi.ParseRefGetURI(su); err != nil {
			return nil, err
		}
	}
	opID, err := p.deriveOpID(ctx, attr, "forum_post", rawArgs)
	if err != nil {
		return nil, err
	}
	payloadBytes, err := proto.Marshal(&nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:  args.Title,
		Body:   args.Body,
	})
	if err != nil {
		return nil, err
	}
	return p.submitEnvelope(ctx, principal, opID, parsed.StreamKey, "", nil, parentRefs, args.SourceRefs, "nerv.v1.MessagePostedEvent", payloadBytes)
}

func (p *Pool) toolGrantDirectLink(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		PeerRef string `json:"peer_ref"`
		TTL     uint64 `json:"ttl"`
		MaxMsgs uint32 `json:"max_msgs"`
		Reason  string `json:"reason"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	principal, _, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	// 底层统一收口为两人 free_floor Room 预设（direct_link_room），经 spi.ValidateScopeConfig 强制校验。
	roomID := fmt.Sprintf("dl-%s-%s", sanitizeSegment(principal.GetSubjectId()), sanitizeSegment(args.PeerRef))
	cfg := &nervv1.ScopeConfig{
		Preset:         "direct_link_room",
		ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:        roomID,
		Topic:          args.Reason,
		MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
		WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
		Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
		EscrowEnabled:  false,
		MaxMsgs:        args.MaxMsgs,
		TtlSeconds:     args.TTL,
		Participants: []*nervv1.RoomParticipant{
			{ParticipantId: principal.GetSubjectId(), Principal: principal, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			{ParticipantId: args.PeerRef, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
		},
	}
	if err := spi.ValidateScopeConfig(cfg); err != nil {
		return nil, err
	}
	opID, err := p.deriveOpID(ctx, attr, "grant_direct_link", rawArgs)
	if err != nil {
		return nil, err
	}
	sk := &nervv1.StreamKey{
		AuthorityId: p.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     roomID,
		HomeEpoch:   1,
	}
	payloadBytes, err := proto.Marshal(&nervv1.RoomCreatedEvent{Config: cfg})
	if err != nil {
		return nil, err
	}
	return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.RoomCreatedEvent", payloadBytes)
}

func (p *Pool) toolSwarmCtl(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	// 严禁接受原始 OS PID 或任意 argv 命令（Doc 02 §3.2 C）。
	var rawMap map[string]any
	if err := json.Unmarshal(rawArgs, &rawMap); err != nil {
		return nil, err
	}
	for _, forbidden := range []string{"pid", "pgid", "argv", "command", "cmd"} {
		if _, ok := rawMap[forbidden]; ok {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "swarm_ctl 严禁接受原始进程参数 %q", forbidden)
		}
	}

	var args struct {
		Action         string `json:"action"`
		Name           string `json:"name"`
		Template       string `json:"template"`
		Brief          string `json:"brief"`
		TurnID         string `json:"turn_id"`
		NodeID         string `json:"node_id"`
		Harness        string `json:"harness"`
		Model          string `json:"model"`
		Effort         string `json:"effort"`
		WorkDir        string `json:"work_dir"`
		Workspace      string `json:"workspace"`
		PermissionMode string `json:"permission_mode"`
		Role           string `json:"role"`
		SteerBody      string `json:"steer_body"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}

	ctl := p.swarmController()
	if ctl == nil && p.runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "AgentRunner 未装配")
	}
	principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}

	switch args.Action {
	case "nodes":
		if ctl != nil {
			nodes, err := ctl.ListNodes(ctx, principal)
			if err != nil {
				return nil, err
			}
			return map[string]any{"nodes": nodes}, nil
		}
		return map[string]any{
			"nodes": []SwarmNodeInfo{{
				NodeID: p.nodeID,
				State:  nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE.String(),
				Online: true,
			}},
		}, nil

	case "status", "list":
		projectID := p.resolveSwarmProjectID(ctx, attr, principal, swarmID)
		headSeq := p.boardHeadSeq(ctx, swarmID)
		var openCards []PendingCardBrief
		cardByAgent := make(map[string]PendingCardBrief)
		cardByInstance := make(map[string]PendingCardBrief)
		if ctl != nil {
			if cr, ok := ctl.(pendingCardResolver); ok && swarmID != "" {
				if cards, cErr := cr.ListOpenCardsForSwarm(ctx, principal, swarmID); cErr == nil && len(cards) > 0 {
					openCards = cards
					for _, c := range cards {
						if c.AgentID != "" {
							cardByAgent[c.AgentID] = c
						}
						if c.InstanceID != "" {
							cardByInstance[c.InstanceID] = c
						}
					}
				}
			}
		}

		buildMemberSummary := func(ag *nervv1.Agent, mSwarmID, mProjectID, effort, workDir, permMode string) (map[string]any, string) {
			tokens := ag.GetDisplayMeta().GetTokens()
			wsMode := strings.TrimSpace(tokens["workspace_mode"])
			if wsMode == "" {
				wsMode = "inherit"
			}
			wtPath := strings.TrimSpace(tokens["worktree_path"])
			wtBranch := strings.TrimSpace(tokens["worktree_branch"])
			wtFallback := strings.TrimSpace(tokens["workspace_fallback_reason"])

			var pendingCard *PendingCardBrief
			if c, ok := cardByAgent[ag.GetAgentId()]; ok {
				cp := c
				pendingCard = &cp
			} else if inst := strings.TrimSpace(ag.GetInstanceId()); inst != "" {
				if c, ok := cardByInstance[inst]; ok {
					cp := c
					pendingCard = &cp
				}
			}

			stateLabel := compactRuntimeState(ag.GetRuntimeState())
			if pendingCard != nil {
				stateLabel = fmt.Sprintf("blocked(pending_card=%s)", pendingCard.CardID)
			} else if ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED && ag.GetBlockedReason() != "" {
				stateLabel = fmt.Sprintf("blocked(%s)", ag.GetBlockedReason())
			}

			entry := map[string]any{
				"agent_id":        ag.GetAgentId(),
				"name":            ag.GetName(),
				"swarm_id":        mSwarmID,
				"project_id":      mProjectID,
				"node_id":         ag.GetNodeId(),
				"role":            ag.GetRole(),
				"harness":         ag.GetHarness(),
				"model":           ag.GetModel(),
				"effort":          effort,
				"work_dir":        workDir,
				"permission_mode": permMode,
				"workspace_mode":  wsMode,
				"ownership":       ag.GetOwnership().String(),
				"runtime_state":   ag.GetRuntimeState().String(),
				"state":           stateLabel,
				"turn_open":       ag.GetTurnOpen(),
				"quiesce_state":   ag.GetQuiesceState().String(),
				"blocked_reason":  ag.GetBlockedReason(),
			}
			if wtPath != "" {
				entry["worktree_path"] = wtPath
			}
			if wtBranch != "" {
				entry["worktree_branch"] = wtBranch
			}
			if wtFallback != "" {
				entry["workspace_fallback_reason"] = wtFallback
			}
			if pendingCard != nil {
				entry["pending_card"] = pendingCard.CardID
				if pendingCard.Summary != "" {
					entry["pending_card_summary"] = pendingCard.Summary
				}
			}

			displayName := ag.GetName()
			if displayName == "" {
				displayName = ag.GetAgentId()
			}
			line := fmt.Sprintf("%s(%s) %s", displayName, ag.GetRole(), stateLabel)
			if wtBranch != "" {
				line += " worktree=" + wtBranch
			} else if wsMode != "inherit" {
				line += " workspace=" + wsMode
			}
			return entry, line
		}

		var summaries []map[string]any
		var briefLines []string
		if ctl != nil {
			members, err := ctl.ListMembers(ctx, principal, swarmID)
			if err != nil {
				return nil, err
			}
			summaries = make([]map[string]any, 0, len(members))
			briefLines = make([]string, 0, len(members))
			for _, ag := range members {
				mSwarmID := ag.GetSwarmId()
				if mSwarmID == "" {
					mSwarmID = swarmID
				}
				mProjectID := projectID
				if mSwarmID != swarmID {
					if pr, ok := ctl.(swarmProjectResolver); ok {
						mProjectID = pr.GetSwarmProjectID(ctx, principal, mSwarmID)
					}
				}
				tokens := ag.GetDisplayMeta().GetTokens()
				entry, line := buildMemberSummary(ag, mSwarmID, mProjectID, tokens["effort"], tokens["work_dir"], tokens["permission_mode"])
				summaries = append(summaries, entry)
				briefLines = append(briefLines, line)
			}
		} else {
			agents, err := p.runner.ListAgents(ctx)
			if err != nil {
				return nil, err
			}
			summaries = make([]map[string]any, 0, len(agents))
			briefLines = make([]string, 0, len(agents))
			for _, a := range agents {
				tokens := a.Agent.GetDisplayMeta().GetTokens()
				effort := tokens["effort"]
				if effort == "" {
					effort = a.Effort
				}
				workDir := tokens["work_dir"]
				if workDir == "" {
					workDir = a.WorkDir
				}
				permMode := tokens["permission_mode"]
				if permMode == "" && a.PermissionMode != 0 {
					permMode = a.PermissionMode.String()
				}
				mSwarmID := a.Agent.GetSwarmId()
				if mSwarmID == "" {
					mSwarmID = swarmID
				}
				entry, line := buildMemberSummary(a.Agent, mSwarmID, projectID, effort, workDir, permMode)
				summaries = append(summaries, entry)
				briefLines = append(briefLines, line)
			}
		}
		out := map[string]any{
			"swarm_id":   swarmID,
			"project_id": projectID,
			"head":       headSeq,
			"members":    summaries,
			"summary":    strings.Join(briefLines, " | "),
		}
		if projectID != "" {
			out["forum_scope"] = "project." + strings.TrimPrefix(projectID, "project.")
		}
		if len(openCards) > 0 {
			out["pending_cards"] = openCards
		}
		return out, nil

	case "add":
		// 严格执行 Owner Profile 包络限制：超最大人数或非白名单模板强制转主权待签卡。
		var memberCount int
		if ctl != nil {
			members, err := ctl.ListMembers(ctx, principal, swarmID)
			if err != nil {
				return nil, err
			}
			for _, m := range members {
				if m.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
					memberCount++
				}
			}
		} else {
			agents, err := p.runner.ListAgents(ctx)
			if err != nil {
				return nil, err
			}
			memberCount = len(agents)
		}
		if p.envelope.MaxMembers > 0 && memberCount >= p.envelope.MaxMembers {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED, "swarm_ctl add 超出 Owner Profile 最大成员包络(%d)，需主权签字卡片", p.envelope.MaxMembers)
		}
		tplKey := strings.TrimSpace(args.Template)
		if tplKey == "" {
			tplKey = strings.TrimSpace(args.Role)
		}
		if len(p.envelope.AllowedTemplates) > 0 && !p.envelope.AllowedTemplates[tplKey] {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED, "模板 %q 不在 Owner Profile 白名单包络内，需主权签字卡片", tplKey)
		}
		permMode, err := parsePermissionModeArg(args.PermissionMode)
		if err != nil {
			return nil, err
		}
		wsMode := strings.ToLower(strings.TrimSpace(args.Workspace))
		switch wsMode {
		case "", "inherit", "worktree", "share":
		default:
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 swarm_ctl.workspace=%q（可选：inherit | worktree）", args.Workspace)
		}
		if ctl == nil {
			return map[string]any{"status": "admitted_within_profile_envelope", "name": args.Name, "template": args.Template, "workspace": wsMode}, nil
		}
		opID, err := p.deriveOpID(ctx, attr, "swarm_ctl", rawArgs)
		if err != nil {
			return nil, err
		}
		role := strings.TrimSpace(args.Role)
		if role == "" {
			role = strings.TrimSpace(args.Template)
		}
		if role == "" {
			role = "worker"
		}
		ag, opRes, err := ctl.StartWorker(ctx, SwarmWorkerStartRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      principal.GetIssuer(),
				SubjectId:   principal.GetSubjectId(),
				TargetScope: fmt.Sprintf("%s/swarm/%s", p.authorityID, swarmID),
				OpId:        opID,
			},
			Caller:         principal,
			SwarmID:        swarmID,
			NodeID:         strings.TrimSpace(args.NodeID),
			Name:           strings.TrimSpace(args.Name),
			Role:           role,
			Harness:        strings.TrimSpace(args.Harness),
			Model:          strings.TrimSpace(args.Model),
			Effort:         strings.TrimSpace(args.Effort),
			WorkDir:        strings.TrimSpace(args.WorkDir),
			Workspace:      wsMode,
			PermissionMode: permMode,
			Template:       strings.TrimSpace(args.Template),
			Brief:          args.Brief,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status":   "started",
			"agent_id": ag.GetAgentId(),
			"name":     ag.GetName(),
			"node_id":  ag.GetNodeId(),
			"agent":    ag,
			"result":   opRes,
		}, nil

	case "steer", "cancel_turn", "respawn", "retire", "kill":
		target := strings.TrimSpace(args.Name)
		if target == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_ctl %s 必须指定目标 name 或 agent_id", args.Action)
		}
		steerBody := args.SteerBody
		if steerBody == "" {
			steerBody = args.Brief
		}
		if args.Action == "steer" && strings.TrimSpace(steerBody) == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_ctl steer 必须指定 steer_body")
		}
		opID, err := p.deriveOpID(ctx, attr, "swarm_ctl", rawArgs)
		if err != nil {
			return nil, err
		}
		opKey := &nervv1.OpKey{
			Issuer:      principal.GetIssuer(),
			SubjectId:   principal.GetSubjectId(),
			TargetScope: "agent:" + target,
			OpId:        opID,
		}
		if ctl != nil {
			var ctrlAction nervv1.AgentControlAction
			switch args.Action {
			case "steer":
				ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER
			case "cancel_turn":
				ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN
			case "respawn":
				ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF
			case "retire":
				ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE
			case "kill":
				ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL
			}
			ag, res, err := ctl.ControlWorker(ctx, SwarmWorkerControlRequest{
				OpKey:     opKey,
				Caller:    principal,
				SwarmID:   swarmID,
				Target:    target,
				Action:    ctrlAction,
				TurnID:    strings.TrimSpace(args.TurnID),
				SteerBody: steerBody,
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"status": "ok",
				"action": args.Action,
				"agent":  ag,
				"result": res,
			}, nil
		}

		// 未注入跨节点控制器时回退原本地 Runner 逻辑，保障既有单测零破坏。
		switch args.Action {
		case "cancel_turn":
			return p.runner.CancelTurn(ctx, opKey, target, spi.TurnID(args.TurnID))
		case "steer":
			return p.runner.Steer(ctx, opKey, target, &nervv1.DeliveryFrame{
				FrameVersion:   "v1",
				AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
				From:           principal.GetSubjectId(),
				OwnerId:        principal.GetOwnerId(),
				Payload:        []byte(steerBody),
			})
		case "respawn":
			ag, res, err := p.runner.RespawnFromHandoff(ctx, opKey, target, spi.AgentStartSpec{})
			if err != nil {
				return nil, err
			}
			return map[string]any{"agent": ag, "result": res}, nil
		default:
			return p.runner.KillAgent(ctx, opKey, target, "")
		}

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 swarm_ctl.action=%q", args.Action)
	}
}

func (p *Pool) toolRoomCtl(ctx context.Context, attr CallAttribution, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Action       string   `json:"action"`
		RoomID       string   `json:"room_id"`
		Rhythm       string   `json:"rhythm"`
		Kind         string   `json:"kind"` // 兼容别名（等价于 rhythm）
		Topic        string   `json:"topic"`
		Participants []string `json:"participants"`
		Round        uint32   `json:"round"`
		Rounds       uint32   `json:"rounds"`
		Deadline     string   `json:"deadline"`
		TargetForum  string   `json:"target_forum"`
		SummaryTitle string   `json:"summary_title"`
		SummaryBody  string   `json:"summary_body"`
		IncludedRefs []string `json:"included_refs"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	rhythm := strings.TrimSpace(args.Rhythm)
	if rhythm == "" {
		rhythm = strings.TrimSpace(args.Kind)
	}
	// Wave 1 显式拒绝 moderated 持麦模式与授麦动作。
	if rhythm == "moderated" || args.Action == "grant_floor" || args.Action == "revoke_floor" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Wave 1 未启用 moderated 持麦模式")
	}

	principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
	if err != nil {
		return nil, err
	}
	roundNum := args.Round
	if roundNum == 0 {
		roundNum = args.Rounds
	}

	if args.Action == "list" {
		ctl := p.swarmController()
		lister, ok := ctl.(roomLister)
		if !ok || lister == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "当前控制器不支持列出会议室（room_ctl.list）")
		}
		rooms, err := lister.ListRooms(ctx, principal, "")
		if err != nil {
			return nil, err
		}
		items := make([]map[string]any, 0, len(rooms))
		for _, rm := range rooms {
			if rm == nil {
				continue
			}
			item := map[string]any{
				"room_id":        rm.GetConfig().GetScopeId(),
				"room_scope_ref": rm.GetRoomScopeRef(),
				"topic":          rm.GetConfig().GetTopic(),
				"rhythm":         rm.GetConfig().GetRhythm().String(),
				"project_id":     rm.GetProjectId(),
				"closed":         rm.GetClosed(),
			}
			if st := rm.GetState(); st != nil {
				item["round"] = st.GetRound()
				item["phase"] = st.GetPhase().String()
			}
			if parts := rm.GetConfig().GetParticipants(); len(parts) > 0 {
				ids := make([]string, 0, len(parts))
				for _, pt := range parts {
					ids = append(ids, pt.GetParticipantId())
				}
				item["participants"] = ids
			}
			items = append(items, item)
		}
		return map[string]any{"rooms": items}, nil
	}

	opID, err := p.deriveOpID(ctx, attr, "room_ctl", rawArgs)
	if err != nil {
		return nil, err
	}

	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		roomID = fmt.Sprintf("room-%d", p.now().Unix())
	}
	sk := &nervv1.StreamKey{
		AuthorityId: p.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     roomID,
		HomeEpoch:   1,
	}
	if strings.Contains(roomID, "://") {
		parsed, pErr := spi.ParseScopeRef(roomID)
		if pErr != nil || parsed.StreamKey == nil || parsed.StreamKey.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法会议室 scope_ref: %q", roomID)
		}
		sk = parsed.StreamKey
		roomID = sk.GetScopeId()
	}
	switch args.Action {
	case "create":
		effRhythm := rhythm
		if effRhythm == "" {
			effRhythm = "free_floor"
		}
		if effRhythm != "free_floor" && effRhythm != "blind_round" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 room_ctl.rhythm=%q（可选：free_floor | blind_round）", effRhythm)
		}
		cfg := &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          strings.TrimSpace(args.Topic),
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			EscrowEnabled:  false,
		}
		if effRhythm == "blind_round" {
			cfg.Preset = "room_blind_round"
			cfg.WakePolicy = nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS
			cfg.Rhythm = nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND
			cfg.EscrowEnabled = true
		}

		seen := make(map[string]struct{}, len(args.Participants)+1)
		voterIDs := make([]string, 0, len(args.Participants))
		resolvedIDs := make([]string, 0, len(args.Participants)+1)
		callerIncluded := false

		for _, rawPID := range args.Participants {
			trimmed := strings.TrimSpace(rawPID)
			if trimmed == "" {
				continue
			}
			canonID, resolvedAg := p.resolveParticipantAgent(ctx, principal, swarmID, trimmed)
			if _, dup := seen[canonID]; dup {
				continue
			}
			seen[canonID] = struct{}{}
			role := nervv1.RoomRole_ROOM_ROLE_VOTER
			if canonID == principal.GetSubjectId() {
				role = nervv1.RoomRole_ROOM_ROLE_MODERATOR
				callerIncluded = true
			}
			cfg.Participants = append(cfg.Participants, p.buildRoomParticipantWithAgent(ctx, principal, canonID, resolvedAg, role))
			voterIDs = append(voterIDs, canonID)
			resolvedIDs = append(resolvedIDs, canonID)
		}
		// 若创建者未在 participants 列出自己，自动以 MODERATOR 加入，避免后续 open_round/reveal/close 报 AUTH_DENIED。
		if !callerIncluded && principal.GetSubjectId() != "" {
			cfg.Participants = append(cfg.Participants, p.buildRoomParticipantWithAgent(ctx, principal, principal.GetSubjectId(), nil, nervv1.RoomRole_ROOM_ROLE_MODERATOR))
			resolvedIDs = append(resolvedIDs, principal.GetSubjectId())
		}
		if err := spi.ValidateScopeConfig(cfg); err != nil {
			return nil, err
		}
		projectID := p.resolveSwarmProjectID(ctx, attr, principal, swarmID)
		payloadBytes, err := proto.Marshal(&nervv1.RoomCreatedEvent{Config: cfg, ProjectId: projectID})
		if err != nil {
			return nil, err
		}
		createRes, err := p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.RoomCreatedEvent", payloadBytes)
		if err != nil {
			return nil, err
		}
		roomRef, _ := spi.FormatScopeRef(sk)
		out := map[string]any{
			"status":         "created",
			"room_id":        roomID,
			"room_scope_ref": roomRef,
			"rhythm":         effRhythm,
			"topic":          cfg.Topic,
			"participants":   resolvedIDs,
			"result":         createRes,
		}
		// blind_round 建房成功后自动开启第 1 轮，把 6 步盲评流程压缩为 3 步。
		if effRhythm == "blind_round" && createRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && len(voterIDs) > 0 {
			spec := &nervv1.BlindRoundOpenSpec{
				Round:       1,
				PhaseRev:    1,
				PromptRef:   cfg.Topic,
				Voters:      voterIDs,
				MinQuorum:   uint32(len(voterIDs)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
			}
			if args.Deadline != "" {
				ts, parseErr := time.Parse(time.RFC3339, args.Deadline)
				if parseErr != nil {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 deadline（须为 RFC3339）: %v", parseErr)
				}
				spec.Deadline = timestamppb.New(ts)
			}
			openBytes, err := proto.Marshal(&nervv1.RoomRoundOpenedEvent{Spec: spec})
			if err != nil {
				return nil, err
			}
			openRes, err := p.submitEnvelope(ctx, principal, opID+":open_round_1", sk, "", nil, nil, nil, "nerv.v1.RoomRoundOpenedEvent", openBytes)
			if err != nil {
				return nil, err
			}
			out["round_opened"] = uint32(1)
			out["voters"] = voterIDs
			out["open_round_result"] = openRes
		}
		return out, nil

	case "open_round":
		if roundNum == 0 {
			roundNum = 1
		}
		voters := make([]string, 0, len(args.Participants))
		seen := make(map[string]struct{}, len(args.Participants))
		for _, rawPID := range args.Participants {
			trimmed := strings.TrimSpace(rawPID)
			if trimmed == "" {
				continue
			}
			canonID, _ := p.resolveParticipantAgent(ctx, principal, swarmID, trimmed)
			if _, dup := seen[canonID]; dup {
				continue
			}
			seen[canonID] = struct{}{}
			voters = append(voters, canonID)
		}
		spec := &nervv1.BlindRoundOpenSpec{
			Round:       roundNum,
			PhaseRev:    1,
			PromptRef:   strings.TrimSpace(args.Topic),
			Voters:      voters,
			MinQuorum:   uint32(len(voters)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
		}
		if args.Deadline != "" {
			ts, parseErr := time.Parse(time.RFC3339, args.Deadline)
			if parseErr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 deadline（须为 RFC3339）: %v", parseErr)
			}
			spec.Deadline = timestamppb.New(ts)
		}
		payloadBytes, err := proto.Marshal(&nervv1.RoomRoundOpenedEvent{Spec: spec})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.RoomRoundOpenedEvent", payloadBytes)

	case "reveal_round":
		if roundNum == 0 {
			roundNum = 1
		}
		roomRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			return nil, err
		}
		payloadBytes, err := proto.Marshal(&nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND,
			Round:        roundNum,
		})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.ControlRoomRequest", payloadBytes)

	case "void_round":
		// B-09：void_round 仅作废当前盲评轮次（phase -> VOIDED），严禁提交 RoomArchivedEvent 归档整个会议室；
		// 经 ControlRoomRequest 路由至 M3 定序器强制校验 MODERATOR 角色与活动轮次。
		roomRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			return nil, err
		}
		payloadBytes, err := proto.Marshal(&nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND,
			Round:        roundNum,
			SummaryBody:  args.SummaryBody,
		})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.ControlRoomRequest", payloadBytes)

	case "promote_to_forum":
		roomRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			return nil, err
		}
		targetRef, err := p.resolveForumScopeRef(ctx, attr, args.TargetForum)
		if err != nil {
			return nil, err
		}
		includedRefs, err := p.resolveEventRefURIs(ctx, attr, principal, normalizeRoomIncludedRefURIs(roomRef, args.IncludedRefs))
		if err != nil {
			return nil, err
		}
		summaryTitle := strings.TrimSpace(args.SummaryTitle)
		if summaryTitle == "" {
			summaryTitle = extractMarkdownHeadingTitle(args.SummaryBody)
		}
		payloadBytes, err := proto.Marshal(&nervv1.ControlRoomRequest{
			RoomScopeRef:   roomRef,
			Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
			TargetScopeRef: targetRef,
			SummaryTitle:   summaryTitle,
			SummaryBody:    args.SummaryBody,
			IncludedRefs:   includedRefs,
		})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.ControlRoomRequest", payloadBytes)

	case "invite":
		if len(args.Participants) == 0 {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "room_ctl invite 必须指定至少 1 名 participants")
		}
		roomRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			return nil, err
		}
		parts := make([]*nervv1.RoomParticipant, 0, len(args.Participants))
		seen := make(map[string]struct{}, len(args.Participants))
		for _, pid := range args.Participants {
			trimmed := strings.TrimSpace(pid)
			if trimmed == "" {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "room_ctl invite 的 participant_id 不能为空")
			}
			canonID, resolvedAg := p.resolveParticipantAgent(ctx, principal, swarmID, trimmed)
			if _, dup := seen[canonID]; dup {
				continue
			}
			seen[canonID] = struct{}{}
			parts = append(parts, p.buildRoomParticipantWithAgent(ctx, principal, canonID, resolvedAg, nervv1.RoomRole_ROOM_ROLE_VOTER))
		}
		payloadBytes, err := proto.Marshal(&nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE,
			Participants: parts,
		})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.ControlRoomRequest", payloadBytes)

	case "close":
		// 统一走 ControlRoomRequest(CLOSE) 经 M3 定序器强制校验主持人（MODERATOR）权限。
		roomRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			return nil, err
		}
		payloadBytes, err := proto.Marshal(&nervv1.ControlRoomRequest{
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
		})
		if err != nil {
			return nil, err
		}
		return p.submitEnvelope(ctx, principal, opID, sk, "", nil, nil, nil, "nerv.v1.ControlRoomRequest", payloadBytes)

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 room_ctl.action=%q", args.Action)
	}
}

// resolveParticipantAgent 将会议室参会者标识（成员 name 或 agent_id）解析为规范 agent_id 与对应 Agent 快照。
func (p *Pool) resolveParticipantAgent(ctx context.Context, caller *nervv1.Principal, swarmID, raw string) (string, *nervv1.Agent) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == caller.GetSubjectId() {
		return trimmed, nil
	}
	if ctl := p.swarmController(); ctl != nil {
		if members, err := ctl.ListMembers(ctx, caller, swarmID); err == nil {
			var byName *nervv1.Agent
			for _, ag := range members {
				if ag == nil {
					continue
				}
				if ag.GetAgentId() == trimmed {
					return ag.GetAgentId(), ag
				}
				if ag.GetName() == trimmed {
					if byName == nil || ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
						byName = ag
					}
				}
			}
			if byName != nil {
				return byName.GetAgentId(), byName
			}
		}
	}
	if p.runner != nil {
		if rec, err := p.runner.GetAgent(ctx, trimmed); err == nil && rec != nil && rec.Agent != nil {
			return rec.Agent.GetAgentId(), rec.Agent
		}
		if agents, err := p.runner.ListAgents(ctx); err == nil {
			var byName *nervv1.Agent
			for _, a := range agents {
				if a.Agent == nil {
					continue
				}
				if a.Agent.GetName() == trimmed {
					if byName == nil || a.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
						byName = a.Agent
					}
				}
			}
			if byName != nil {
				return byName.GetAgentId(), byName
			}
		}
	}
	return trimmed, nil
}

// buildRoomParticipantWithAgent 构造带完整 Principal（含 OwnerId）的会议室参会者记录。
func (p *Pool) buildRoomParticipantWithAgent(ctx context.Context, caller *nervv1.Principal, pid string, resolved *nervv1.Agent, role nervv1.RoomRole) *nervv1.RoomParticipant {
	partPrincipal := &nervv1.Principal{
		Issuer:    caller.GetIssuer(),
		SubjectId: pid,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:   caller.GetOwnerId(),
	}
	if pid == caller.GetSubjectId() {
		partPrincipal = proto.Clone(caller).(*nervv1.Principal)
	} else if resolved != nil {
		ownerID := resolved.GetOwnerId()
		if ownerID == "" {
			ownerID = caller.GetOwnerId()
		}
		partPrincipal = &nervv1.Principal{
			Issuer:     p.authorityID,
			SubjectId:  resolved.GetAgentId(),
			Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:    ownerID,
			NodeId:     resolved.GetNodeId(),
			InstanceId: resolved.GetInstanceId(),
			RunEpoch:   resolved.GetRunEpoch(),
		}
	} else if p.runner != nil {
		if rec, err := p.runner.GetAgent(ctx, pid); err == nil && rec != nil && rec.Agent != nil {
			ownerID := rec.Agent.GetOwnerId()
			if ownerID == "" {
				ownerID = caller.GetOwnerId()
			}
			partPrincipal = &nervv1.Principal{
				Issuer:     p.authorityID,
				SubjectId:  rec.Agent.GetAgentId(),
				Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				OwnerId:    ownerID,
				NodeId:     rec.Agent.GetNodeId(),
				InstanceId: rec.Agent.GetInstanceId(),
				RunEpoch:   rec.Agent.GetRunEpoch(),
			}
		}
	}
	return &nervv1.RoomParticipant{
		ParticipantId: pid,
		Principal:     partPrincipal,
		Role:          role,
	}
}

// normalizeScopeEventRefURIs 将 "#<seq>" 短引用按当前作用域 scopeRef 展开为规范 4 段事件 URI（<scopeRef>/<seq>）。
func normalizeScopeEventRefURIs(scopeRef string, rawRefs []string) []string {
	if len(rawRefs) == 0 {
		return nil
	}
	base := strings.TrimRight(strings.TrimSpace(scopeRef), "/")
	out := make([]string, 0, len(rawRefs))
	for _, raw := range rawRefs {
		s := strings.TrimSpace(raw)
		if strings.HasPrefix(s, "#") && base != "" {
			if seq, ok := parsePositiveRoomSeq(s); ok {
				out = append(out, fmt.Sprintf("%s/%d", base, seq))
				continue
			}
		}
		out = append(out, s)
	}
	return out
}

// resolveDMSelectorPeer 解析并校验 board_read 的 dm.* 选择器，确保调用方必须是该私信频道的合法当事人。
func resolveDMSelectorPeer(self, selector string) (peer string, canonChannel string, err error) {
	self = strings.TrimSpace(self)
	if self == "" {
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "读取私信需要有效的调用方主体身份")
	}
	if strings.HasPrefix(selector, spi.DMChannelV2Prefix) {
		if p1, p2, pErr := spi.ParseDMChannel(selector); pErr == nil {
			switch self {
			case p1:
				return p2, selector, nil
			case p2:
				return p1, selector, nil
			default:
				return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权读取非本人参与的私信频道 %q", selector)
			}
		}
		// 兼容形如 dm.v2.<partyA>.<partyB> 的人类可读私信频道选择器。
		rest := strings.TrimPrefix(selector, spi.DMChannelV2Prefix)
		a, b, ok := strings.Cut(rest, ".")
		if !ok || a == "" || b == "" || strings.Contains(b, ".") {
			return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法私信频道选择器: %q", selector)
		}
		switch self {
		case a:
			peer = b
		case b:
			peer = a
		default:
			return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权读取非本人参与的私信频道 %q", selector)
		}
		ch, cErr := spi.FormatDMChannel(self, peer)
		if cErr != nil {
			return "", "", cErr
		}
		return peer, ch, nil
	}

	peer = strings.TrimSpace(strings.TrimPrefix(selector, "dm."))
	if peer == "" || peer == self {
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法私信频道选择器: %q", selector)
	}
	ch, cErr := spi.FormatDMChannel(self, peer)
	if cErr != nil {
		return "", "", cErr
	}
	return peer, ch, nil
}

// readDirectMessagesViaBoardRead 处理 board_read(selector="dm.*")，严格鉴权后路由至隔离私信查询 ReadDirectMessages。
func (p *Pool) readDirectMessagesViaBoardRead(
	ctx context.Context,
	attr CallAttribution,
	principal *nervv1.Principal,
	scopeRef, swarmID, selector string,
	seqs []uint64,
	tail uint32,
	limit uint32,
) (any, error) {
	if p.collab == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
	}
	dmReader, ok := p.collab.(directMessageReader)
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "当前 CollabEngine 不支持私信回读（ReadDirectMessages）")
	}
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	if parsed.StreamKey.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "私信频道仅支持 Swarm 作用域，收到 %q", scopeRef)
	}
	dmSwarmID := parsed.StreamKey.GetScopeId()
	if dmSwarmID == "" {
		dmSwarmID = swarmID
	}
	peer, canonChannel, err := resolveDMSelectorPeer(principal.GetSubjectId(), selector)
	if err != nil {
		return nil, err
	}

	// 定点 seqs[] 回查：不推进读游标，从私信记录按 seq 集合精确过滤。
	if len(seqs) > 0 {
		seqSet := make(map[uint64]struct{}, len(seqs))
		var maxWanted uint64
		for _, s := range seqs {
			seqSet[s] = struct{}{}
			if s > maxWanted {
				maxWanted = s
			}
		}
		queryLimit := limit
		if queryLimit < 200 {
			queryLimit = 200
		}
		req := &nervv1.ReadDirectMessagesRequest{
			SwarmId: dmSwarmID,
			Peer:    peer,
			Limit:   queryLimit,
		}
		if maxWanted > 0 {
			req.BeforeRef = &nervv1.EventRef{StreamKey: parsed.StreamKey, Seq: maxWanted + 1}
		}
		resp, err := dmReader.ReadDirectMessages(ctx, principal, req)
		if err != nil {
			return nil, err
		}
		var matched []*nervv1.BoardMessage
		for _, m := range resp.GetMessages() {
			if _, hit := seqSet[m.GetRef().GetSeq()]; hit {
				matched = append(matched, m)
			}
		}
		head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), resp.GetMessages())
		return map[string]any{
			"messages":        matched,
			"head":            head,
			"applied_through": resp.GetAppliedThrough(),
			"cursor_advanced": false,
		}, nil
	}

	// tail=N 拉取最近 N 条私信（不推进私信游标）。
	if tail > 0 {
		resp, err := dmReader.ReadDirectMessages(ctx, principal, &nervv1.ReadDirectMessagesRequest{
			SwarmId: dmSwarmID,
			Peer:    peer,
			Latest:  true,
			Limit:   tail,
		})
		if err != nil {
			return nil, err
		}
		msgs := resp.GetMessages()
		if len(msgs) > int(tail) {
			msgs = msgs[len(msgs)-int(tail):]
		}
		head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), msgs)
		return map[string]any{
			"messages":        msgs,
			"head":            head,
			"applied_through": resp.GetAppliedThrough(),
			"cursor_advanced": false,
		}, nil
	}

	// 未指定 seqs/tail：使用独立私信读游标（<scopeRef>#<canonDMChannel>）拉取未读私信，与公开看板游标隔离。
	dmCursorScope := scopeRef + "#" + canonChannel
	var afterRef *nervv1.EventRef
	if p.runner != nil && attr.AgentID != "" {
		if lastSeq, cErr := p.runner.ReadCursorSeq(ctx, attr.AgentID, dmCursorScope); cErr == nil && lastSeq > 0 {
			afterRef = &nervv1.EventRef{StreamKey: parsed.StreamKey, Seq: lastSeq}
		}
	}
	resp, err := dmReader.ReadDirectMessages(ctx, principal, &nervv1.ReadDirectMessagesRequest{
		SwarmId:  dmSwarmID,
		Peer:     peer,
		AfterRef: afterRef,
		Limit:    limit,
	})
	if err != nil {
		return nil, err
	}
	var maxSeq uint64
	for _, m := range resp.GetMessages() {
		if s := m.GetRef().GetSeq(); s > maxSeq {
			maxSeq = s
		}
	}
	advanced := false
	if !attr.IsSubagent && maxSeq > 0 && p.runner != nil && attr.AgentID != "" {
		if err := p.runner.AdvanceReadCursor(ctx, attr.AgentID, dmCursorScope, maxSeq, false); err == nil {
			advanced = true
		}
	}
	head := p.computeHeadSeq(ctx, scopeRef, resp.GetAppliedThrough(), resp.GetMessages())
	return map[string]any{
		"messages":        resp.GetMessages(),
		"head":            head,
		"applied_through": resp.GetAppliedThrough(),
		"subagent_read":   attr.IsSubagent,
		"cursor_advanced": advanced,
	}, nil
}

// normalizeRoomIncludedRefURIs 将会议室毕业引用中的纯序号或 "#<seq>" 相对引用展开为标准 room://.../<seq> URI。
func normalizeRoomIncludedRefURIs(roomScopeRef string, rawRefs []string) []string {
	if len(rawRefs) == 0 {
		return nil
	}
	out := make([]string, 0, len(rawRefs))
	for _, raw := range rawRefs {
		s := strings.TrimSpace(raw)
		if seq, ok := parsePositiveRoomSeq(s); ok {
			out = append(out, fmt.Sprintf("%s/%d", roomScopeRef, seq))
			continue
		}
		out = append(out, s)
	}
	return out
}

func parsePositiveRoomSeq(s string) (uint64, bool) {
	trimmed := strings.TrimPrefix(s, "#")
	if trimmed == "" {
		return 0, false
	}
	var seq uint64
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		seq = seq*10 + uint64(c-'0')
	}
	return seq, seq > 0
}

// extractMarkdownHeadingTitle 在调用方未显式传 summary_title 时，尝试从正文首个 Markdown 标题行提取标题。
func extractMarkdownHeadingTitle(body string) string {
	for _, line := range strings.Split(body, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			title := strings.TrimSpace(strings.TrimLeft(trimmed, "#"))
			if title != "" {
				return title
			}
		}
		return ""
	}
	return ""
}

func (p *Pool) toolOperatorOverview(ctx context.Context) (any, error) {
	if p.runner == nil {
		return map[string]any{"agents": 0}, nil
	}
	agents, err := p.runner.ListAgents(ctx)
	if err != nil {
		return nil, err
	}
	return map[string]any{"agents": len(agents)}, nil
}

func (p *Pool) callerTrustTier(ctx context.Context, attr CallAttribution) nervv1.TrustTier {
	trustTier := nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN
	if p.runner != nil && attr.AgentID != "" {
		if rec, err := p.runner.GetAgent(ctx, attr.AgentID); err == nil {
			trustTier = rec.Agent.GetTrustTier()
		}
	}
	return trustTier
}

// resolveEventRefURI 经 refGuard/RefResolver 只读解析事件 URI 并补齐 32B 链式 event_digest（P2-02 父引用完整性）。
func (p *Pool) resolveEventRefURI(ctx context.Context, attr CallAttribution, principal *nervv1.Principal, rawURI string) (*nervv1.EventRef, error) {
	pr, err := spi.ParseEventRefURI(rawURI)
	if err != nil {
		return nil, err
	}
	resp, err := p.refGuard.Resolve(ctx, refget.CallerContext{
		Viewer:        principal,
		TrustTier:     p.callerTrustTier(ctx, attr),
		HomeAuthority: p.authorityID,
	}, rawURI, nil)
	if err != nil {
		return nil, err
	}
	ref := resp.GetMessage().GetRef()
	if ref == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "事件引用 %q 未解析出有效 EventRef", rawURI)
	}
	if err := spi.ValidateEventRef(ref); err != nil {
		return nil, err
	}
	if ref.GetSeq() != pr.Seq || !proto.Equal(ref.GetStreamKey(), pr.StreamKey) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "事件引用 %q 解析出的 StreamKey/Seq 与目标 URI 不一致", rawURI)
	}
	return proto.Clone(ref).(*nervv1.EventRef), nil
}

func (p *Pool) resolveEventRefURIs(ctx context.Context, attr CallAttribution, principal *nervv1.Principal, rawURIs []string) ([]*nervv1.EventRef, error) {
	if len(rawURIs) == 0 {
		return nil, nil
	}
	out := make([]*nervv1.EventRef, 0, len(rawURIs))
	for _, uri := range rawURIs {
		ref, err := p.resolveEventRefURI(ctx, attr, principal, uri)
		if err != nil {
			return nil, err
		}
		out = append(out, ref)
	}
	return out, nil
}

func (p *Pool) submitEnvelope(
	ctx context.Context,
	principal *nervv1.Principal,
	opID string,
	stream *nervv1.StreamKey,
	channel string,
	mentions []string,
	parents []*nervv1.EventRef,
	refURIs []string,
	payloadType string,
	payload []byte,
) (*nervv1.OpResult, error) {
	if p.collab == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "CollabEngine 未装配")
	}
	targetScope, err := spi.StableStreamTargetScope(stream)
	if err != nil {
		return nil, err
	}
	opKey := &nervv1.OpKey{
		Issuer:      principal.GetIssuer(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: targetScope,
		OpId:        opID,
	}
	if err := spi.ValidateOpKey(opKey); err != nil {
		return nil, err
	}
	toAddr := ""
	subjectSubpath := ""
	switch payloadType {
	case "nerv.v1.MessagePostedEvent":
		switch stream.GetScopeKind() {
		case nervv1.ScopeKind_SCOPE_KIND_SWARM,
			nervv1.ScopeKind_SCOPE_KIND_ROOM,
			nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT,
			nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
			subjectSubpath = "board.post"
		}
	case "nerv.v1.DirectMessageSentEvent":
		subjectSubpath = "dm"
		if strings.HasPrefix(channel, "dm.") {
			toAddr = strings.TrimPrefix(channel, "dm.")
		}
	}
	reqFeatures := spi.RequiredFeaturesFromContext(ctx)
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  "v1",
		RequiredFeatures: reqFeatures,
		TargetStream:     stream,
		OpId:             opID,
		OpKey:            opKey,
		Parents:          parents,
		Principal:        principal,
		AuthorityId:      stream.GetAuthorityId(),
		SubjectSubpath:   subjectSubpath,
		From:             principal.GetSubjectId(),
		To:               toAddr,
		Channel:          channel,
		ExplicitMentions: mentions,
		RefUris:          refURIs,
		PayloadType:      payloadType,
		Payload:          payload,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return nil, err
	}
	env.IntentDigest = digest
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	signed := &nervv1.SignedIntent{
		ProtocolVersion:   "v1",
		RequiredFeatures:  reqFeatures,
		OpKey:             opKey,
		IntentDigest:      digest,
		RawEnvelopeBytes:  rawEnv,
		Signer:            principal,
		TargetAuthorityId: stream.GetAuthorityId(),
		SignedAt:          timestamppb.New(p.now()),
	}
	return p.collab.Submit(ctx, signed)
}

func (p *Pool) resolveCallerIdentity(ctx context.Context, attr CallAttribution) (*nervv1.Principal, string, error) {
	if p.runner != nil && attr.AgentID != "" {
		if rec, err := p.runner.GetAgent(ctx, attr.AgentID); err == nil {
			return &nervv1.Principal{
				Issuer:     p.authorityID,
				SubjectId:  rec.Agent.GetAgentId(),
				Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				OwnerId:    rec.Agent.GetOwnerId(),
				NodeId:     rec.Agent.GetNodeId(),
				InstanceId: rec.Agent.GetInstanceId(),
				RunEpoch:   rec.Agent.GetRunEpoch(),
			}, rec.Agent.GetSwarmId(), nil
		}
	}
	if attr.AgentID != "" {
		if ext, ok := p.swarmController().(externalCallerResolver); ok && ext != nil {
			if pr, sid, found := ext.ResolveExternalCaller(ctx, attr.AgentID); found && pr != nil {
				return pr, sid, nil
			}
		}
	}
	sub := attr.AgentID
	if sub == "" {
		sub = "anonymous-agent"
	}
	return &nervv1.Principal{
		Issuer:     p.authorityID,
		SubjectId:  sub,
		Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:    "local-owner",
		NodeId:     p.nodeID,
		InstanceId: attr.InstanceID,
		RunEpoch:   attr.RunEpoch,
	}, "default-swarm", nil
}

func (p *Pool) resolveSwarmProjectID(ctx context.Context, attr CallAttribution, principal *nervv1.Principal, swarmID string) string {
	if ctl := p.swarmController(); ctl != nil {
		if pr, ok := ctl.(swarmProjectResolver); ok && swarmID != "" {
			if pid := strings.TrimSpace(pr.GetSwarmProjectID(ctx, principal, swarmID)); pid != "" {
				return pid
			}
		}
	}
	if p.runner != nil && attr.AgentID != "" {
		if rec, err := p.runner.GetAgent(ctx, attr.AgentID); err == nil && rec != nil && rec.Agent != nil {
			if pid := strings.TrimSpace(rec.Agent.GetDisplayMeta().GetTokens()["project_id"]); pid != "" {
				return pid
			}
		}
	}
	return ""
}

func (p *Pool) resolveForumScopeRef(ctx context.Context, attr CallAttribution, rawScope string) (string, error) {
	scope := strings.TrimSpace(rawScope)
	if scope == "" {
		principal, swarmID, err := p.resolveCallerIdentity(ctx, attr)
		if err != nil {
			return "", err
		}
		projectID := p.resolveSwarmProjectID(ctx, attr, principal, swarmID)
		if projectID == "" {
			return "", spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
				`当前 Swarm 未绑定 project_id，无法自动推导默认论坛作用域；请显式传入 scope（如 "project.<id>" 或 "global"）`,
			)
		}
		scope = "project." + strings.TrimPrefix(projectID, "project.")
	}
	return p.normalizeForumScopeRef(scope)
}

func (p *Pool) computeHeadSeq(ctx context.Context, scopeRef string, appliedThrough []*nervv1.EventRef, msgs []*nervv1.BoardMessage) uint64 {
	var head uint64
	for _, ref := range appliedThrough {
		if s := ref.GetSeq(); s > head {
			head = s
		}
	}
	for _, m := range msgs {
		if s := m.GetRef().GetSeq(); s > head {
			head = s
		}
	}
	if head == 0 && p.collab != nil && scopeRef != "" {
		if parsed, err := spi.ParseScopeRef(scopeRef); err == nil && parsed.StreamKey != nil {
			if ref, err := p.collab.AppliedThrough(ctx, parsed.StreamKey); err == nil && ref != nil && ref.GetSeq() > head {
				head = ref.GetSeq()
			}
		}
	}
	return head
}

func (p *Pool) boardHeadSeq(ctx context.Context, swarmID string) uint64 {
	if p.collab == nil || strings.TrimSpace(swarmID) == "" {
		return 0
	}
	sk := &nervv1.StreamKey{
		AuthorityId: p.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	if ref, err := p.collab.AppliedThrough(ctx, sk); err == nil && ref != nil {
		return ref.GetSeq()
	}
	return 0
}

func compactRuntimeState(st nervv1.RuntimeState) string {
	switch st {
	case nervv1.RuntimeState_RUNTIME_STATE_WORKING:
		return "working"
	case nervv1.RuntimeState_RUNTIME_STATE_ARMED:
		return "armed"
	case nervv1.RuntimeState_RUNTIME_STATE_WAITING:
		return "waiting"
	case nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING:
		return "submitting"
	case nervv1.RuntimeState_RUNTIME_STATE_RECONCILING:
		return "reconciling"
	case nervv1.RuntimeState_RUNTIME_STATE_BLOCKED:
		return "blocked"
	case nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED:
		return "suspended"
	case nervv1.RuntimeState_RUNTIME_STATE_DEAD:
		return "dead"
	default:
		return "unknown"
	}
}

func (p *Pool) deriveOpID(ctx context.Context, attr CallAttribution, toolName string, rawArgs json.RawMessage) (string, error) {
	if p.opDeriver == nil {
		tmp := &OpIDDeriver{now: p.now}
		return tmp.Derive(ctx, attr, toolName, rawArgs)
	}
	return p.opDeriver.Derive(ctx, attr, toolName, rawArgs)
}

func (p *Pool) normalizeForumScopeRef(scope string) (string, error) {
	if strings.HasPrefix(scope, "forum://") {
		if _, err := spi.ParseScopeRef(scope); err != nil {
			return "", err
		}
		return scope, nil
	}
	if scope == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "论坛 scope 不能为空")
	}
	full := fmt.Sprintf("forum://%s/%s/1", p.authorityID, scope)
	if _, err := spi.ParseScopeRef(full); err != nil {
		return "", err
	}
	return full, nil
}

func (p *Pool) isAllowedOrigin(origin string) bool {
	norm := strings.ToLower(strings.TrimRight(origin, "/"))
	if p.allowedOrigins[norm] {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func sanitizeSegment(s string) string {
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func writeRPCResult(w http.ResponseWriter, id json.RawMessage, result any) {
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func writeRPCError(w http.ResponseWriter, id json.RawMessage, code int, msg string, data any) {
	resp := rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &rpcError{
			Code:    code,
			Message: msg,
			Data:    data,
		},
	}
	_ = json.NewEncoder(w).Encode(resp)
}
