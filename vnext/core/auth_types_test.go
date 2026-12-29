package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestNoopAuthAndActorContext(t *testing.T) {
	ctx := context.Background()
	auth := NoopAuth{}

	actor, err := auth.Authenticate(ctx, AuthMetadata{})
	if err != nil {
		t.Fatalf("NoopAuth 默认认证不应失败: %v", err)
	}
	if actor.OwnerID != DefaultOwnerID || actor.ID != DefaultOwnerID || actor.Name != DefaultOwnerID || actor.Kind != ActorKindHuman {
		t.Fatalf("NoopAuth 默认主体不符合预期: %+v", actor)
	}

	hinted, err := auth.Authenticate(ctx, AuthMetadata{ActorHint: "  coordinator  "})
	if err != nil {
		t.Fatalf("NoopAuth 带 ActorHint 认证不应失败: %v", err)
	}
	if hinted.ID != "coordinator" || hinted.Name != "coordinator" || hinted.OwnerID != DefaultOwnerID {
		t.Fatalf("NoopAuth ActorHint 绑定不符合预期: %+v", hinted)
	}

	custom := NoopAuth{DefaultOwnerID: "team-a"}
	teamActor, err := custom.Authenticate(ctx, AuthMetadata{})
	if err != nil {
		t.Fatalf("自定义 OwnerID 认证不应失败: %v", err)
	}
	if teamActor.OwnerID != "team-a" {
		t.Fatalf("期望 OwnerID=team-a，实际为 %q", teamActor.OwnerID)
	}

	if err := auth.Authorize(ctx, actor, "agent:spawn", "swarm-1"); err != nil {
		t.Fatalf("NoopAuth 授权应直通放行: %v", err)
	}

	if _, ok := ActorFromContext(nil); ok {
		t.Fatal("nil context 不应提取出 Actor")
	}
	if _, ok := ActorFromContext(ctx); ok {
		t.Fatal("未绑定 Actor 的 context 不应返回 ok=true")
	}

	boundCtx := WithActor(ctx, hinted)
	got, ok := ActorFromContext(boundCtx)
	if !ok || got != hinted {
		t.Fatalf("从 context 提取 Actor 失败: ok=%v got=%+v want=%+v", ok, got, hinted)
	}
}

func TestDomainEnumsAndWorkspaceNormalization(t *testing.T) {
	if !ActorKindHuman.Valid() || !ActorKindAgent.Valid() || !ActorKindArbiter.Valid() || ActorKind("bot").Valid() {
		t.Fatal("ActorKind.Valid 判定异常")
	}
	if !AgentStateWorking.Valid() || !AgentStateWaiting.Valid() || !AgentStateStopped.Valid() || !AgentStateKilled.Valid() || AgentState("idle").Valid() {
		t.Fatal("AgentState.Valid 判定异常")
	}
	if !AgentRoleCoordinator.Valid() || !AgentRoleWorker.Valid() || !AgentRoleVerifier.Valid() || !AgentRoleArbiter.Valid() || AgentRole("admin").Valid() {
		t.Fatal("AgentRole.Valid 判定异常")
	}
	if !ForkModeNativeSession.Valid() || !ForkModeGroundTruthHandoff.Valid() || ForkMode("copy").Valid() {
		t.Fatal("ForkMode.Valid 判定异常")
	}
	if !WorkspaceModeWorktree.Valid() || !WorkspaceModeInherit.Valid() || WorkspaceMode("branch").Valid() {
		t.Fatal("WorkspaceMode.Valid 判定异常")
	}
	if !HealthBadgeFresh.Valid() || !HealthBadgeWarm.Valid() || !HealthBadgeAging.Valid() || !HealthBadgeStale.Valid() || HealthBadge("OK").Valid() {
		t.Fatal("HealthBadge.Valid 判定异常")
	}
	if !DebateStatusRunning.Valid() || !DebateStatusDone.Valid() || !DebateStatusFailed.Valid() || !DebateStatusTimedOut.Valid() || DebateStatus("open").Valid() {
		t.Fatal("DebateStatus.Valid 判定异常")
	}

	tests := []struct {
		raw     string
		want    WorkspaceMode
		wantErr bool
	}{
		{"", WorkspaceModeInherit, false},
		{"inherit", WorkspaceModeInherit, false},
		{" WORKTREE ", WorkspaceModeWorktree, false},
		{"share", WorkspaceModeWorktree, false},
		{"invalid", "", true},
	}
	for _, tc := range tests {
		got, err := NormalizeWorkspaceMode(tc.raw)
		if tc.wantErr {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("NormalizeWorkspaceMode(%q) 期望 ErrInvalidArgument，实际 err=%v", tc.raw, err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("NormalizeWorkspaceMode(%q) = (%q, %v)，期望 (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
}

func TestContextFootprintUnknownPointersJSON(t *testing.T) {
	unknownFP := ContextFootprint{
		OwnedScope: "vnext/core",
		AgeTurns:   4,
		Badge:      HealthBadgeFresh,
	}
	rawUnknown, err := json.Marshal(unknownFP)
	if err != nil {
		t.Fatalf("序列化未知指标 ContextFootprint 失败: %v", err)
	}
	if strings.Contains(string(rawUnknown), "compact_count") || strings.Contains(string(rawUnknown), "fill_ratio") {
		t.Fatalf("CompactCount/FillRatio 为 nil 时不应输出伪造值: %s", rawUnknown)
	}

	zeroCompact := 0
	ratio := 0.42
	knownFP := ContextFootprint{
		AgeTurns:     10,
		CompactCount: &zeroCompact,
		FillRatio:    &ratio,
		Badge:        HealthBadgeWarm,
	}
	rawKnown, err := json.Marshal(knownFP)
	if err != nil {
		t.Fatalf("序列化已知指标 ContextFootprint 失败: %v", err)
	}
	var decoded ContextFootprint
	if err := json.Unmarshal(rawKnown, &decoded); err != nil {
		t.Fatalf("反序列化 ContextFootprint 失败: %v", err)
	}
	if decoded.CompactCount == nil || *decoded.CompactCount != 0 {
		t.Fatalf("期望反序列化 CompactCount=0，实际 %v", decoded.CompactCount)
	}
	if decoded.FillRatio == nil || *decoded.FillRatio != 0.42 {
		t.Fatalf("期望反序列化 FillRatio=0.42，实际 %v", decoded.FillRatio)
	}
}

func TestArtifactAndMemoryURI(t *testing.T) {
	hex64 := strings.Repeat("a1", 32)
	uri := ArtifactURI(strings.ToUpper(hex64))
	if uri != "artifact://"+hex64 {
		t.Fatalf("ArtifactURI 输出不符合预期: %s", uri)
	}

	got, err := ParseArtifactURI(uri)
	if err != nil || got != hex64 {
		t.Fatalf("ParseArtifactURI(%q) = (%q, %v)，期望 (%q, nil)", uri, got, err, hex64)
	}
	gotBare, err := ParseArtifactURI(strings.ToUpper(hex64))
	if err != nil || gotBare != hex64 {
		t.Fatalf("ParseArtifactURI 裸摘要解析失败: (%q, %v)", gotBare, err)
	}

	for _, bad := range []string{"", "artifact://short", strings.Repeat("z", 64)} {
		if _, err := ParseArtifactURI(bad); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("ParseArtifactURI(%q) 期望 ErrInvalidArgument，实际 %v", bad, err)
		}
	}

	if got := MemoryURI(" mem-42 "); got != "mem://mem-42" {
		t.Fatalf("MemoryURI 输出不符合预期: %q", got)
	}
}

func TestArbiterVerdictValidate(t *testing.T) {
	validCases := []ArbiterVerdict{
		{Decision: ArbiterDecisionContinue, Reason: "仍在推进有效单测"},
		{Decision: ArbiterDecisionNudge, Reason: "陷入局部循环", NudgeText: "先检查接口签名差异"},
		{Decision: ArbiterDecisionReplaceWithGroundTruth, Reason: "上下文腐化严重", ReplaceBase: ReplaceBaseSnapshot, GroundTruthBrief: "一手失败单测列表"},
		{Decision: ArbiterDecisionReplaceWithGroundTruth, Reason: "修改跑偏需回滚", ReplaceBase: ReplaceBaseBaseCommit, GroundTruthBrief: "回到基线重做"},
		{Decision: ArbiterDecisionEscalateHuman, Reason: "换血超限且需求存在歧义", HumanQuestion: "请确认是否保留兼容字段？"},
	}
	for _, v := range validCases {
		if err := v.Validate(); err != nil {
			t.Fatalf("合法裁决 %+v 校验不应失败: %v", v, err)
		}
	}

	invalidCases := []ArbiterVerdict{
		{Decision: "invalid", Reason: "x"},
		{Decision: ArbiterDecisionContinue, Reason: "   "},
		{Decision: ArbiterDecisionNudge, Reason: "缺少提示"},
		{Decision: ArbiterDecisionReplaceWithGroundTruth, Reason: "缺少交接包", ReplaceBase: ReplaceBaseSnapshot},
		{Decision: ArbiterDecisionReplaceWithGroundTruth, Reason: "非法基线", ReplaceBase: "head", GroundTruthBrief: "x"},
		{Decision: ArbiterDecisionEscalateHuman, Reason: "缺少人工问题"},
	}
	for _, v := range invalidCases {
		if err := v.Validate(); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("非法裁决 %+v 期望 ErrInvalidArgument，实际 %v", v, err)
		}
	}
}
