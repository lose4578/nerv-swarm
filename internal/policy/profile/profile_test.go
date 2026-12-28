package profile_test

import (
	"strings"
	"testing"

	"github.com/nerv-project/nerv/internal/policy/profile"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
)

// TestProfileUsesSkillsSSOT 校验 profile 包角色卡与基线常量与 pkg/spi/skills 单一真源严格一致。
func TestProfileUsesSkillsSSOT(t *testing.T) {
	if profile.DefaultBaselineRev != skills.BaselineRev {
		t.Fatalf("DefaultBaselineRev=%d 与 skills.BaselineRev=%d 不一致", profile.DefaultBaselineRev, skills.BaselineRev)
	}
	if profile.MaxRoleCardLines != skills.MaxRoleCardLines ||
		profile.MaxRoleCardBytes != skills.MaxRoleCardBytes ||
		profile.MaxTurn0HeaderBytes != skills.MaxTurn0HeaderBytes {
		t.Fatalf("profile 角色卡预算常量与 skills 单一真源漂移")
	}

	cards := profile.BuiltinRoleCards()
	roles := skills.RoleNames()
	if len(cards) != len(roles) {
		t.Fatalf("BuiltinRoleCards 数量=%d，期望 %d", len(cards), len(roles))
	}
	for _, r := range roles {
		if cards[r] != skills.RoleCard(r) {
			t.Fatalf("角色 %q 的 BuiltinRoleCards 与 skills.RoleCard 不一致", r)
		}
	}

	loader := profile.NewLoader()
	plan, err := loader.LoadAndFreezePlan(profile.BuiltinLocalProfileTOML(), nil, false)
	if err != nil {
		t.Fatalf("加载内置 local profile 失败: %v", err)
	}
	if plan.BaselineRev != skills.BaselineRev {
		t.Fatalf("内置 local profile BaselineRev=%d，期望 %d", plan.BaselineRev, skills.BaselineRev)
	}
	for _, ag := range plan.Agents {
		if ag.RoleCard != skills.RoleCard(ag.Role) {
			t.Fatalf("展开后角色 %q 的 RoleCard 未引用 skills 真源", ag.Role)
		}
	}

	// 验证超限 role_overrides 仍被硬拒绝
	oversized := strings.Repeat("行内容\n", profile.MaxRoleCardLines+2)
	ownerWithOversized := []byte("name = \"too-long\"\n[role_overrides]\nworker = '''" + oversized + "'''\n")
	if _, err := loader.LoadAndFreezePlan(ownerWithOversized, nil, false); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("超限 role_overrides 必须返回 PROFILE_POLICY_VIOLATION，实际: %v", err)
	}
}
