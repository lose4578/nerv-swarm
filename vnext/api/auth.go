// Package api 提供 NERV vNext 纯 Headless 玻璃观察窗 REST/JSON + SSE API
// 与极薄可插拔 Auth/Identity 中间件。本包严禁内嵌任何前端资源、Cookie 或旧仓重依赖。
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	// HeaderAuthorization 为标准 HTTP Bearer 令牌请求头。
	HeaderAuthorization = "Authorization"
	// HeaderToken 为 NERV 自定义访问令牌请求头（当未提供 Bearer Authorization 时回退使用）。
	HeaderToken = "X-Nerv-Token"
	// HeaderActor 为调用方身份提示请求头。
	HeaderActor = "X-Nerv-Actor"
	// HeaderOwner 为调用方归属租户/所有者提示请求头。
	HeaderOwner = "X-Nerv-Owner"
)

// API 授权动作常量，供自定义 core.Authorizer 精确匹配。
const (
	ActionStatusRead      = "api.status.read"
	ActionSwarmsList      = "api.swarms.list"
	ActionSwarmsCreate    = "api.swarms.create"
	ActionSwarmsRead      = "api.swarms.read"
	ActionSwarmsStop      = "api.swarms.stop"
	ActionMessagesRead       = "api.messages.read"
	ActionChatSend           = "api.chat.send"
	ActionEscalationsResolve = "api.escalations.resolve"
	ActionAgentDiffRead      = "api.agent_diff.read"
	ActionArtifactsRead   = "api.artifacts.read"
	ActionMemoryRead      = "api.memory.read"
	ActionEventsSubscribe = "api.events.subscribe"
	ActionRoomsList       = "api.rooms.list"
	ActionRoomsCreate     = "api.rooms.create"
	ActionRoomsRead       = "api.rooms.read"
	ActionRoomsPost       = "api.rooms.post"
	ActionRoomsClose      = "api.rooms.close"
	ActionForumList       = "api.forum.list"
	ActionForumCreate     = "api.forum.create"
	ActionForumRead       = "api.forum.read"
	ActionForumReply      = "api.forum.reply"
	ActionForumUpdate     = "api.forum.update"
)

// ErrorResponse 为全 API 统一的 JSON 错误响应结构。
type ErrorResponse struct {
	Code  string `json:"code"`
	Error string `json:"error"`
}

// ExtractAuthMetadata 从 HTTP 请求提取标准化 core.AuthMetadata（令牌、身份提示与来源地址）。
func ExtractAuthMetadata(r *http.Request, swarmID string) core.AuthMetadata {
	authz := strings.TrimSpace(r.Header.Get(HeaderAuthorization))
	xToken := strings.TrimSpace(r.Header.Get(HeaderToken))
	actorHint := strings.TrimSpace(r.Header.Get(HeaderActor))
	ownerHint := strings.TrimSpace(r.Header.Get(HeaderOwner))

	token := parseBearerToken(authz)
	if token == "" {
		token = xToken
	}

	headers := make(map[string]string, 4)
	if authz != "" {
		headers[HeaderAuthorization] = authz
	}
	if xToken != "" {
		headers[HeaderToken] = xToken
	}
	if actorHint != "" {
		headers[HeaderActor] = actorHint
	}
	if ownerHint != "" {
		headers[HeaderOwner] = ownerHint
	}

	return core.AuthMetadata{
		Token:      token,
		RemoteAddr: r.RemoteAddr,
		Headers:    headers,
		SwarmID:    strings.TrimSpace(swarmID),
		ActorHint:  actorHint,
	}
}

func parseBearerToken(header string) string {
	if len(header) < len("bearer ") {
		return ""
	}
	if !strings.EqualFold(header[:len("bearer ")], "bearer ") {
		return ""
	}
	return strings.TrimSpace(header[len("bearer "):])
}

// AuthMiddleware 封装极薄可插拔身份认证与权限裁决中间件，默认回退至 core.NoopAuth{}。
type AuthMiddleware struct {
	Authenticator core.Authenticator
	Authorizer    core.Authorizer
}

// NewAuthMiddleware 构造可插拔认证与授权中间件；未传入依赖时默认装配 core.NoopAuth{}。
func NewAuthMiddleware(auth core.Authenticator, authz core.Authorizer) *AuthMiddleware {
	if auth == nil {
		auth = core.NoopAuth{}
	}
	if authz == nil {
		authz = core.NoopAuth{}
	}
	return &AuthMiddleware{
		Authenticator: auth,
		Authorizer:    authz,
	}
}

// Wrap 包装下游 http.Handler：提取凭据 -> Authenticate -> 注入 core.WithActor -> Authorize。
// 未通过认证返回 401 JSON，无权访问返回 403 JSON。
func (m *AuthMiddleware) Wrap(action string, resourceFn func(*http.Request) string, swarmIDFn func(*http.Request) string, next http.Handler) http.Handler {
	auth := m.Authenticator
	if auth == nil {
		auth = core.NoopAuth{}
	}
	authz := m.Authorizer
	if authz == nil {
		authz = core.NoopAuth{}
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		swarmID := ""
		if swarmIDFn != nil {
			swarmID = strings.TrimSpace(swarmIDFn(r))
		}
		meta := ExtractAuthMetadata(r, swarmID)

		actor, err := auth.Authenticate(r.Context(), meta)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "unauthenticated", fmt.Sprintf("身份认证失败: %v", err))
			return
		}

		ctx := core.WithActor(r.Context(), actor)
		resource := ""
		if resourceFn != nil {
			resource = resourceFn(r)
		}
		if err := authz.Authorize(ctx, actor, action, resource); err != nil {
			writeError(w, http.StatusForbidden, "forbidden", fmt.Sprintf("无权执行操作 %s: %v", action, err))
			return
		}

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// WrapFunc 是 Wrap 的 http.HandlerFunc 便捷封装。
func (m *AuthMiddleware) WrapFunc(action string, resourceFn func(*http.Request) string, swarmIDFn func(*http.Request) string, next http.HandlerFunc) http.Handler {
	return m.Wrap(action, resourceFn, swarmIDFn, next)
}

type tokenBinding struct {
	token []byte
	actor core.Actor
}

// TokenAuth 是面向公网或多人部署的轻量静态 Bearer Token 认证器（常量时间比对，零外部依赖）。
type TokenAuth struct {
	bindings []tokenBinding
}

var (
	_ core.Authenticator = (*TokenAuth)(nil)
	_ core.Authorizer    = (*TokenAuth)(nil)
)

// NewTokenAuth 基于静态 token -> core.Actor 映射构建 TokenAuth。
// 映射为空、存在空令牌或空 Actor.ID 时直接返回参数错误。
func NewTokenAuth(tokens map[string]core.Actor) (*TokenAuth, error) {
	if len(tokens) == 0 {
		return nil, fmt.Errorf("%w: TokenAuth 令牌映射不能为空", core.ErrInvalidArgument)
	}

	bindings := make([]tokenBinding, 0, len(tokens))
	seen := make(map[string]struct{}, len(tokens))
	for rawTok, actor := range tokens {
		tok := strings.TrimSpace(rawTok)
		if tok == "" {
			return nil, fmt.Errorf("%w: TokenAuth 包含空令牌键", core.ErrInvalidArgument)
		}
		if _, dup := seen[tok]; dup {
			return nil, fmt.Errorf("%w: TokenAuth 存在归一化后重复的令牌键", core.ErrInvalidArgument)
		}
		seen[tok] = struct{}{}

		actor.ID = strings.TrimSpace(actor.ID)
		if actor.ID == "" {
			return nil, fmt.Errorf("%w: TokenAuth 对应主体的 Actor.ID 不能为空", core.ErrInvalidArgument)
		}
		if actor.Kind == "" {
			actor.Kind = core.ActorKindHuman
		} else if !actor.Kind.Valid() {
			return nil, fmt.Errorf("%w: TokenAuth 对应主体的 Actor.Kind 非法 (%q)", core.ErrInvalidArgument, actor.Kind)
		}
		actor.OwnerID = strings.TrimSpace(actor.OwnerID)
		if actor.OwnerID == "" {
			actor.OwnerID = core.DefaultOwnerID
		}
		actor.Name = strings.TrimSpace(actor.Name)
		if actor.Name == "" {
			actor.Name = actor.ID
		}

		bindings = append(bindings, tokenBinding{
			token: []byte(tok),
			actor: actor,
		})
	}
	return &TokenAuth{bindings: bindings}, nil
}

// Authenticate 以常量时间遍历校验 Bearer Token 并返回绑定的不可伪造 Actor。
func (t *TokenAuth) Authenticate(_ context.Context, meta core.AuthMetadata) (core.Actor, error) {
	raw := strings.TrimSpace(meta.Token)
	if raw == "" {
		return core.Actor{}, fmt.Errorf("%w: 缺少访问令牌", core.ErrUnauthenticated)
	}
	candidate := []byte(raw)

	var matched core.Actor
	found := false
	for _, b := range t.bindings {
		if subtle.ConstantTimeCompare(candidate, b.token) == 1 {
			matched = b.actor
			found = true
		}
	}
	if !found {
		return core.Actor{}, fmt.Errorf("%w: 访问令牌无效", core.ErrUnauthenticated)
	}
	return matched, nil
}

// Authorize 放行已具备有效身份的主体；缺少主体 ID 时返回未授权错误。
func (t *TokenAuth) Authorize(_ context.Context, actor core.Actor, _, _ string) error {
	if strings.TrimSpace(actor.ID) == "" {
		return fmt.Errorf("%w: 缺少已认证主体", core.ErrUnauthorized)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, ErrorResponse{
		Code:  code,
		Error: msg,
	})
}

func writeAPIError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, core.ErrUnauthenticated):
		writeError(w, http.StatusUnauthorized, "unauthenticated", err.Error())
	case errors.Is(err, core.ErrUnauthorized):
		writeError(w, http.StatusForbidden, "forbidden", err.Error())
	case errors.Is(err, core.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, core.ErrInvalidArgument):
		writeError(w, http.StatusBadRequest, "invalid_argument", err.Error())
	case errors.Is(err, core.ErrAlreadyExists):
		writeError(w, http.StatusConflict, "already_exists", err.Error())
	case errors.Is(err, core.ErrUnsupported):
		writeError(w, http.StatusNotImplemented, "unsupported", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
	}
}
