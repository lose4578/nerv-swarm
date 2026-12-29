// Package core 定义 NERV vNext 纯标准库核心领域契约、可插拔身份鉴权、
// 精准 @mention 提取、Inline & Spill 裁剪工具以及零轮询内存事件总线。
// 本包严禁引入任何外部依赖或仓内 internal/*、pkg/* 包。
package core

import (
	"context"
	"errors"
	"strings"
)

// DefaultOwnerID 为默认单机无认证模式下的所有者标识。
const DefaultOwnerID = "local"

var (
	// ErrUnauthenticated 表示请求缺少或未通过身份认证。
	ErrUnauthenticated = errors.New("未通过身份认证")
	// ErrUnauthorized 表示已认证主体无权执行目标操作。
	ErrUnauthorized = errors.New("无权执行该操作")
)

// ActorKind 标识操作主体的角色类别（人类、受管 Agent 或白纸裁判 Arbiter）。
type ActorKind string

const (
	ActorKindHuman   ActorKind = "human"
	ActorKindAgent   ActorKind = "agent"
	ActorKindArbiter ActorKind = "arbiter"
)

// Valid 报告 ActorKind 是否为已定义枚举值。
func (k ActorKind) Valid() bool {
	switch k {
	case ActorKindHuman, ActorKindAgent, ActorKindArbiter:
		return true
	default:
		return false
	}
}

// Actor 描述经过认证的调用主体及其归属隔离边界。
type Actor struct {
	ID      string    `json:"id"`
	Kind    ActorKind `json:"kind"`
	OwnerID string    `json:"owner_id"`
	Name    string    `json:"name,omitempty"`
}

// AuthMetadata 承载入站请求可供认证器提取的轻量化凭据上下文。
type AuthMetadata struct {
	Token      string            `json:"token,omitempty"`
	RemoteAddr string            `json:"remote_addr,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	SwarmID    string            `json:"swarm_id,omitempty"`
	ActorHint  string            `json:"actor_hint,omitempty"`
}

// Authenticator 定义可插拔的身份认证契约（外层网络接入多人鉴权时实现此接口）。
type Authenticator interface {
	Authenticate(ctx context.Context, meta AuthMetadata) (Actor, error)
}

// Authorizer 定义可插拔的权限裁决契约。
type Authorizer interface {
	Authorize(ctx context.Context, actor Actor, action, resource string) error
}

// NoopAuth 为单机默认零认证直通实现，统一归属 OwnerID="local"。
type NoopAuth struct {
	// DefaultOwnerID 为空时默认使用 DefaultOwnerID("local")。
	DefaultOwnerID string
}

var (
	_ Authenticator = NoopAuth{}
	_ Authorizer    = NoopAuth{}
)

// Authenticate 默认放行并返回本地主体；若提供 ActorHint 则沿用其作为 ID 与 Name。
func (n NoopAuth) Authenticate(_ context.Context, meta AuthMetadata) (Actor, error) {
	owner := strings.TrimSpace(n.DefaultOwnerID)
	if owner == "" {
		owner = DefaultOwnerID
	}
	name := strings.TrimSpace(meta.ActorHint)
	if name == "" {
		name = owner
	}
	return Actor{
		ID:      name,
		Kind:    ActorKindHuman,
		OwnerID: owner,
		Name:    name,
	}, nil
}

// Authorize 默认无条件放行。
func (NoopAuth) Authorize(_ context.Context, _ Actor, _, _ string) error {
	return nil
}

type actorContextKey struct{}

// WithActor 将已认证 Actor 绑定至上下文。
func WithActor(ctx context.Context, actor Actor) context.Context {
	return context.WithValue(ctx, actorContextKey{}, actor)
}

// ActorFromContext 从上下文读取已绑定的 Actor。
func ActorFromContext(ctx context.Context) (Actor, bool) {
	if ctx == nil {
		return Actor{}, false
	}
	actor, ok := ctx.Value(actorContextKey{}).(Actor)
	return actor, ok
}
