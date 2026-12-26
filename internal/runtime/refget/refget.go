// Package refget 实现统一只读 ref_get(uri) 解析门禁：
// 1. 严格校验路径段规范 URI（禁 #seq、禁 dm://、禁带位置前缀的 artifact://）；
// 2. 强制执行出生锁定 trust_tier 跨域原文准入红线（非 quarantined 会话绝不可接收外域/跨 Owner 原文）；
// 3. 100% 只读，绝不推进任何服务端消费游标或 acknowledged_coverage。
package refget

import (
	"context"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// CallerContext 描述发起 ref_get 调用的 Agent 身份与出生锁定信任层级。
type CallerContext struct {
	Viewer        *nervv1.Principal
	TrustTier     nervv1.TrustTier
	HomeAuthority string
}

// Guard 封装 spi.RefResolver 并在解析前后执行 URI 校验与 trust_tier 边界门禁。
type Guard struct {
	resolver spi.RefResolver
}

// NewGuard 创建统一只读 ref_get 解析守卫。
func NewGuard(resolver spi.RefResolver) *Guard {
	return &Guard{resolver: resolver}
}

// Resolve 按规范 URI 只读解析帖子或制品，绝不推进任何消费游标。
func (g *Guard) Resolve(ctx context.Context, caller CallerContext, rawURI string, minEventRef *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	if g.resolver == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "RefResolver 未装配")
	}
	if err := spi.ValidatePrincipal(caller.Viewer); err != nil {
		return nil, err
	}
	parsed, err := spi.ParseRefGetURI(rawURI)
	if err != nil {
		return nil, err
	}

	// 跨权威域引用在调用后端前先检查出生锁定 trust_tier。
	if parsed.IsEventRef() && caller.HomeAuthority != "" && parsed.StreamKey.GetAuthorityId() != caller.HomeAuthority {
		if caller.TrustTier != nervv1.TrustTier_TRUST_TIER_QUARANTINED {
			return nil, spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
				"非 quarantined 会话严禁经 ref_get 拉取外域权威 %q 的原文",
				parsed.StreamKey.GetAuthorityId(),
			)
		}
	}

	resp, err := g.resolver.ResolveRef(ctx, caller.Viewer, rawURI, minEventRef)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "引用不存在：%q", rawURI)
	}

	// 二次核验：即使同 Hub 多人场景，跨 Owner 原文仍严禁进入非 quarantined 满权限会话。
	if msg := resp.GetMessage(); msg != nil && msg.GetPrincipal() != nil {
		if msg.GetPrincipal().GetOwnerId() != "" && msg.GetPrincipal().GetOwnerId() != caller.Viewer.GetOwnerId() {
			if caller.TrustTier != nervv1.TrustTier_TRUST_TIER_QUARANTINED {
				return nil, spi.NewError(
					nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
					"非 quarantined 会话严禁经 ref_get 读取跨 Owner(%s) 原文",
					msg.GetPrincipal().GetOwnerId(),
				)
			}
		}
	}

	// 强制确保所有通过 ref_get 返回的内容权威等级降级为 peer（绝不伪造 platform/owner）。
	if resp.AuthorityClass != nervv1.AuthorityClass_AUTHORITY_CLASS_PEER {
		resp.AuthorityClass = nervv1.AuthorityClass_AUTHORITY_CLASS_PEER
	}
	return resp, nil
}
