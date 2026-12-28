package app_test

import (
	"maps"
	"slices"
	"testing"

	spiskills "github.com/nerv-project/nerv/pkg/spi/skills"
	sdkskills "github.com/nerv-project/nerv/sdk/go/skills"
)

// TestSkillsParity 强检 sdk/go/skills 与 pkg/spi/skills 逐字节完全一致，彻底杜绝双源漂移。
func TestSkillsParity(t *testing.T) {
	if sdkskills.BaselineRev != spiskills.BaselineRev {
		t.Fatalf("BaselineRev 漂移: sdk=%d spi=%d", sdkskills.BaselineRev, spiskills.BaselineRev)
	}
	if sdkskills.MinCoordinatorSkillLines != spiskills.MinCoordinatorSkillLines ||
		sdkskills.MaxCoordinatorSkillLines != spiskills.MaxCoordinatorSkillLines ||
		sdkskills.MinSubSkillLines != spiskills.MinSubSkillLines ||
		sdkskills.MaxSubSkillLines != spiskills.MaxSubSkillLines ||
		sdkskills.MaxRoleCardLines != spiskills.MaxRoleCardLines ||
		sdkskills.MaxRoleCardBytes != spiskills.MaxRoleCardBytes ||
		sdkskills.MaxTurn0HeaderBytes != spiskills.MaxTurn0HeaderBytes {
		t.Fatal("预算上限常量在 sdk/go/skills 与 pkg/spi/skills 间发生漂移")
	}

	if got, want := sdkskills.HygieneRules(), spiskills.HygieneRules(); !slices.Equal(got, want) {
		t.Fatalf("HygieneRules 漂移:\nsdk=%q\nspi=%q", got, want)
	}

	if got, want := sdkskills.RoleNames(), spiskills.RoleNames(); !slices.Equal(got, want) {
		t.Fatalf("RoleNames 漂移: sdk=%v spi=%v", got, want)
	}

	sdkCards := sdkskills.AllRoleCards()
	spiCards := spiskills.AllRoleCards()
	if !maps.Equal(sdkCards, spiCards) {
		t.Fatalf("AllRoleCards 漂移: sdk 数量=%d spi 数量=%d", len(sdkCards), len(spiCards))
	}
	for _, role := range spiskills.RoleNames() {
		if got, want := sdkskills.RoleCard(role), spiskills.RoleCard(role); got != want {
			t.Fatalf("角色 %q 角色卡逐字节不一致", role)
		}
	}

	if got, want := sdkskills.CoordinatorSkillMarkdown(), spiskills.CoordinatorSkillMarkdown(); got != want {
		t.Fatalf("CoordinatorSkillMarkdown 逐字节不一致 (sdk len=%d, spi len=%d)", len(got), len(want))
	}

	sdkSubs := sdkskills.AllSubSkills()
	spiSubs := spiskills.AllSubSkills()
	if len(sdkSubs) != len(spiSubs) {
		t.Fatalf("AllSubSkills 数量漂移: sdk=%d spi=%d", len(sdkSubs), len(spiSubs))
	}
	for i := range spiSubs {
		if sdkSubs[i].Name != spiSubs[i].Name ||
			sdkSubs[i].Title != spiSubs[i].Title ||
			sdkSubs[i].WhenToLoad != spiSubs[i].WhenToLoad ||
			sdkSubs[i].Content != spiSubs[i].Content {
			t.Fatalf("第 %d 个 L4 子 Skill (%s vs %s) 逐字节不一致", i, sdkSubs[i].Name, spiSubs[i].Name)
		}
		gotSub, ok := sdkskills.SubSkill(spiSubs[i].Name)
		if !ok || gotSub.Content != spiSubs[i].Content {
			t.Fatalf("sdk/go/skills.SubSkill(%q) 与 pkg/spi/skills 不一致", spiSubs[i].Name)
		}
	}

	if got, want := sdkskills.ExportCLISkillMarkdown(), spiskills.ExportCLISkillMarkdown(); got != want {
		t.Fatalf("ExportCLISkillMarkdown 逐字节不一致 (sdk len=%d, spi len=%d)", len(got), len(want))
	}
}
