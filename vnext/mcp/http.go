package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	// 受管静态 HTTP MCP 端点的归因身份请求头。
	HeaderSwarm         = "X-Nerv-Swarm"
	HeaderAgent         = "X-Nerv-Agent"
	HeaderRole          = "X-Nerv-Role"
	HeaderToken         = "X-Nerv-Token"
	HeaderClientHarness = "X-Nerv-Client-Harness"

	maxHTTPBodyBytes = 4 * 1024 * 1024

	rpcCodeParseError     = -32700
	rpcCodeInvalidRequest = -32600
	rpcCodeMethodNotFound = -32601
	rpcCodeInvalidParams  = -32602
	rpcCodeForbidden      = -32003
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type mcpClientInfo struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

type mcpInitializeParams struct {
	ProtocolVersion string         `json:"protocolVersion,omitempty"`
	ClientInfo      *mcpClientInfo `json:"clientInfo,omitempty"`
}

type mcpToolCallMeta struct {
	ProgressToken json.RawMessage `json:"progressToken,omitempty"`
}

type mcpToolCallParams struct {
	Name      string           `json:"name"`
	Arguments json.RawMessage  `json:"arguments,omitempty"`
	Meta      *mcpToolCallMeta `json:"_meta,omitempty"`
}

type mcpProgressParams struct {
	ProgressToken json.RawMessage `json:"progressToken"`
	Progress      int             `json:"progress"`
	Message       string          `json:"message"`
}

type mcpTextContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type mcpToolCallResult struct {
	Content []mcpTextContent `json:"content"`
	IsError bool             `json:"isError,omitempty"`
}

// HTTPHandler 在单个 HTTP 处理器中挂载 /mcp/{worker,coordinator,arbiter}
// 以及零头依赖的路径归因路由 /mcp/a/{token}/{worker,coordinator,arbiter}，
// 双栈支持无状态直调与 initialize 握手，所有工具逻辑 100% 委派给共享 Engine。
type HTTPHandler struct {
	engine *Engine
}

// NewHTTPHandler 创建基于共享 Engine 的受管静态 HTTP MCP 端点池处理器。
func NewHTTPHandler(engine *Engine) *HTTPHandler {
	return &HTTPHandler{engine: engine}
}

// ServeHTTP 处理 /mcp/{worker,coordinator,arbiter} 与 /mcp/a/{token}/{worker,coordinator,arbiter} 的 JSON-RPC 2.0 请求。
func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	endpointRole, pathToken, attributed, ok := parseHTTPMCPPath(r.URL.Path)
	if !ok {
		http.Error(w, "未知 MCP 端点路径", http.StatusNotFound)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "仅支持 POST JSON-RPC 请求", http.StatusMethodNotAllowed)
		return
	}

	var (
		callCtx    CallContext
		statusCode int
		err        error
	)
	if attributed {
		callCtx, statusCode, err = h.authenticateAttributedHTTP(endpointRole, pathToken)
	} else {
		callCtx, statusCode, err = h.authenticateHTTP(r, endpointRole)
	}
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxHTTPBodyBytes+1))
	if err != nil {
		writeHTTPJSON(w, http.StatusBadRequest, rpcErrorResponse(nil, rpcCodeParseError, "读取请求体失败"))
		return
	}
	if len(body) > maxHTTPBodyBytes {
		writeHTTPJSON(w, http.StatusRequestEntityTooLarge, rpcErrorResponse(nil, rpcCodeInvalidRequest, "请求体超过大小上限"))
		return
	}

	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeHTTPJSON(w, http.StatusOK, rpcErrorResponse(nil, rpcCodeParseError, "非法 JSON-RPC 负载"))
		return
	}
	if req.Method == "" {
		writeHTTPJSON(w, http.StatusOK, rpcErrorResponse(req.ID, rpcCodeInvalidRequest, "缺少 JSON-RPC method"))
		return
	}

	// JSON-RPC 通知（无 id，例如 notifications/initialized）无需响应体。
	if len(req.ID) == 0 || string(req.ID) == "null" {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	resp := h.dispatchStaticRPC(r.Context(), callCtx, req)
	writeHTTPJSON(w, http.StatusOK, resp)
}

func parseHTTPMCPPath(path string) (role EndpointRole, token string, attributed bool, ok bool) {
	if r, matched := RoleForHTTPPath(path); matched {
		return r, "", false, true
	}
	if !strings.HasPrefix(path, PathAttributedPrefix) {
		return "", "", false, false
	}
	rest := strings.TrimPrefix(path, PathAttributedPrefix)
	tok, roleSeg, hasSlash := strings.Cut(rest, "/")
	if !hasSlash || tok == "" || roleSeg == "" || strings.Contains(roleSeg, "/") {
		return "", "", false, false
	}
	r, matched := RoleForHTTPPath("/mcp/" + roleSeg)
	if !matched {
		return "", "", false, false
	}
	return r, tok, true, true
}

// authenticateAttributedHTTP 校验路径归因令牌存在且绑定角色与端点路径严格一致（越权或失效硬拒 HTTP 403），
// 彻底摆脱对各 CLI 自定义 HTTP Header 透传能力的依赖。
func (h *HTTPHandler) authenticateAttributedHTTP(endpointRole EndpointRole, pathToken string) (CallContext, int, error) {
	binding, ok := h.engine.lookupSessionToken(pathToken)
	if !ok {
		return CallContext{}, http.StatusForbidden, fmt.Errorf("%w: 无效或已吊销的 MCP 归因令牌", core.ErrUnauthorized)
	}
	if err := verifyBindingRoleForEndpoint(endpointRole, binding.Role); err != nil {
		return CallContext{}, http.StatusForbidden, err
	}

	ownerID := strings.TrimSpace(binding.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	agentName := strings.TrimSpace(binding.AgentName)
	actorID := agentName
	if actorID == "" {
		actorID = string(endpointRole)
	}
	actorKind := core.ActorKindAgent
	switch endpointRole {
	case RoleArbiter:
		actorKind = core.ActorKindArbiter
	case RoleCoordinator:
		actorKind = core.ActorKindHuman
	}

	return CallContext{
		SwarmID:   binding.SwarmID,
		AgentName: agentName,
		Role:      endpointRole,
		AgentRole: binding.Role,
		Actor: core.Actor{
			ID:      actorID,
			Kind:    actorKind,
			OwnerID: ownerID,
			Name:    actorID,
		},
	}, http.StatusOK, nil
}

func verifyBindingRoleForEndpoint(endpointRole EndpointRole, boundRole core.AgentRole) error {
	switch endpointRole {
	case RoleWorker:
		if boundRole == core.AgentRoleWorker || boundRole == core.AgentRoleVerifier {
			return nil
		}
	case RoleCoordinator:
		if boundRole == core.AgentRoleCoordinator {
			return nil
		}
	case RoleArbiter:
		if boundRole == core.AgentRoleArbiter {
			return nil
		}
	}
	return fmt.Errorf("%w: 归因令牌绑定角色 %q 与端点 %q 不匹配", core.ErrUnauthorized, boundRole, endpointRole)
}

func (h *HTTPHandler) authenticateHTTP(r *http.Request, endpointRole EndpointRole) (CallContext, int, error) {
	swarmID := strings.TrimSpace(r.Header.Get(HeaderSwarm))
	agentName := strings.TrimSpace(r.Header.Get(HeaderAgent))
	rawRole := strings.ToLower(strings.TrimSpace(r.Header.Get(HeaderRole)))
	clientHarness := strings.ToLower(strings.TrimSpace(r.Header.Get(HeaderClientHarness)))

	agentRole, err := verifyEndpointRoleHeader(endpointRole, rawRole)
	if err != nil {
		return CallContext{}, http.StatusForbidden, err
	}

	token := strings.TrimSpace(r.Header.Get(HeaderToken))
	if token == "" {
		if authz := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(authz), "bearer ") {
			token = strings.TrimSpace(authz[7:])
		}
	}

	headers := map[string]string{
		HeaderSwarm: swarmID,
		HeaderAgent: agentName,
		HeaderRole:  rawRole,
	}
	if clientHarness != "" {
		headers[HeaderClientHarness] = clientHarness
	}
	actor, err := h.engine.auth.Authenticate(r.Context(), core.AuthMetadata{
		Token:      token,
		RemoteAddr: r.RemoteAddr,
		Headers:    headers,
		SwarmID:    swarmID,
		ActorHint:  agentName,
	})
	if err != nil {
		return CallContext{}, http.StatusUnauthorized, fmt.Errorf("身份认证失败: %w", err)
	}

	return CallContext{
		SwarmID:       swarmID,
		AgentName:     agentName,
		Role:          endpointRole,
		AgentRole:     agentRole,
		Actor:         actor,
		ClientHarness: clientHarness,
	}, http.StatusOK, nil
}

func verifyEndpointRoleHeader(endpointRole EndpointRole, headerRole string) (core.AgentRole, error) {
	switch endpointRole {
	case RoleWorker:
		switch headerRole {
		case "", "worker":
			return core.AgentRoleWorker, nil
		case "verifier":
			return core.AgentRoleVerifier, nil
		default:
			return "", fmt.Errorf("%w: 请求头 X-Nerv-Role=%q 与 /mcp/worker 端点不匹配", core.ErrUnauthorized, headerRole)
		}
	case RoleCoordinator:
		if headerRole == "" || headerRole == "coordinator" {
			return core.AgentRoleCoordinator, nil
		}
		return "", fmt.Errorf("%w: 请求头 X-Nerv-Role=%q 无权访问 /mcp/coordinator 端点", core.ErrUnauthorized, headerRole)
	case RoleArbiter:
		if headerRole == "" || headerRole == "arbiter" {
			return core.AgentRoleArbiter, nil
		}
		return "", fmt.Errorf("%w: 请求头 X-Nerv-Role=%q 无权访问 /mcp/arbiter 端点", core.ErrUnauthorized, headerRole)
	default:
		return "", fmt.Errorf("%w: 不支持的 HTTP 端点角色 %q", core.ErrInvalidArgument, endpointRole)
	}
}

func (h *HTTPHandler) dispatchStaticRPC(ctx context.Context, call CallContext, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		return rpcSuccessResponse(req.ID, buildInitializeResult(req.Params, false, roleSupportsCoordinatorPrompt(call.Role)))

	case "ping":
		return rpcSuccessResponse(req.ID, map[string]any{})

	case "prompts/list":
		return rpcSuccessResponse(req.ID, buildPromptsListResult(call.Role))

	case "prompts/get":
		res, rpcErr := buildPromptsGetResult(call.Role, req.Params)
		if rpcErr != nil {
			return rpcErrorResponse(req.ID, rpcErr.Code, rpcErr.Message)
		}
		return rpcSuccessResponse(req.ID, res)

	case "tools/list":
		if err := h.engine.authz.Authorize(ctx, call.Actor, "mcp.tools_list", string(call.Role)); err != nil {
			return rpcErrorResponse(req.ID, rpcCodeForbidden, err.Error())
		}
		raw, err := CanonicalToolsListJSON(call.Role)
		if err != nil {
			return rpcErrorResponse(req.ID, rpcCodeInvalidRequest, err.Error())
		}
		return rpcSuccessResponse(req.ID, json.RawMessage(raw))

	case "tools/call":
		var params mcpToolCallParams
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
			return rpcErrorResponse(req.ID, rpcCodeInvalidParams, "tools/call 缺少有效工具名 name")
		}
		if !isToolCallPermitted(call.Role, params.Name) {
			return rpcErrorResponse(req.ID, rpcCodeForbidden, fmt.Sprintf("端点 %q 不允许调用工具 %q", call.Role, params.Name))
		}
		result, err := h.engine.InvokeTool(ctx, call, params.Name, params.Arguments)
		if err != nil {
			if errors.Is(err, core.ErrUnauthorized) && strings.Contains(err.Error(), "不允许调用工具") {
				return rpcErrorResponse(req.ID, rpcCodeForbidden, err.Error())
			}
			return rpcSuccessResponse(req.ID, mcpToolErrorResult(err))
		}
		return rpcSuccessResponse(req.ID, mcpToolSuccessResult(result))

	default:
		return rpcErrorResponse(req.ID, rpcCodeMethodNotFound, fmt.Sprintf("不支持的 MCP 方法 %q", req.Method))
	}
}

func buildInitializeResult(rawParams json.RawMessage, listChanged, exposePrompts bool) map[string]any {
	var p mcpInitializeParams
	_ = json.Unmarshal(rawParams, &p)
	ver := strings.TrimSpace(p.ProtocolVersion)
	if ver == "" {
		ver = ProtocolVersion
	}
	caps := map[string]any{
		"tools": map[string]any{
			"listChanged": listChanged,
		},
	}
	if exposePrompts {
		caps["prompts"] = map[string]any{}
	}
	return map[string]any{
		"protocolVersion": ver,
		"capabilities":    caps,
		"serverInfo": map[string]any{
			"name":    "nerv-swarm",
			"version": "0.1.5",
		},
	}
}

func mcpToolSuccessResult(data any) mcpToolCallResult {
	b, err := json.Marshal(data)
	if err != nil {
		return mcpToolErrorResult(fmt.Errorf("序列化工具输出失败: %w", err))
	}
	return mcpToolCallResult{
		Content: []mcpTextContent{{Type: "text", Text: string(b)}},
	}
}

func mcpToolErrorResult(err error) mcpToolCallResult {
	return mcpToolCallResult{
		Content: []mcpTextContent{{Type: "text", Text: err.Error()}},
		IsError: true,
	}
}

func rpcSuccessResponse(id json.RawMessage, result any) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	}
}

func rpcErrorResponse(id json.RawMessage, code int, msg string) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	}
}

func writeHTTPJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
