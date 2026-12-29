package core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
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

func TestObservableDomainTypesJSON(t *testing.T) {
	now := time.Date(2026, 12, 29, 15, 0, 0, 0, time.UTC)
	resolvedAt := now.Add(2 * time.Minute)

	// 1. DebateParticipant.DurationMs 支持 omitempty 与非零往返
	pZero := DebateParticipant{Name: "p1", Harness: "claude"}
	rawZero, err := json.Marshal(pZero)
	if err != nil {
		t.Fatalf("序列化零耗时 DebateParticipant 失败: %v", err)
	}
	if strings.Contains(string(rawZero), "duration_ms") {
		t.Fatalf("DurationMs 为 0 时应触发 omitempty，实际: %s", rawZero)
	}
	pTimed := DebateParticipant{Name: "p2", Harness: "codex", DurationMs: 4321, SubmittedAt: &now}
	rawTimed, err := json.Marshal(pTimed)
	if err != nil {
		t.Fatalf("序列化 DebateParticipant 失败: %v", err)
	}
	var pDecoded DebateParticipant
	if err := json.Unmarshal(rawTimed, &pDecoded); err != nil {
		t.Fatalf("反序列化 DebateParticipant 失败: %v", err)
	}
	if pDecoded.DurationMs != 4321 {
		t.Fatalf("DebateParticipant.DurationMs 往返不匹配: got=%d want=4321", pDecoded.DurationMs)
	}

	// 2. ArbiterRecord 完整字段 JSON 往返
	rec := ArbiterRecord{
		ID:                "arb-1",
		SwarmID:           "sw-1",
		SliceID:           "slice-core",
		TargetAgent:       "worker-1",
		ArbiterName:       "arbiter-1",
		ArbiterHarness:    "codex",
		TriggerLayer:      "L2",
		TriggerKind:       "error_streak",
		TriggerReason:     "连续 3 次同类单测报错",
		Decision:          ArbiterDecisionReplaceWithGroundTruth,
		Reason:            "上下文腐化需基于快照换血",
		ReplaceBase:       ReplaceBaseSnapshot,
		SnapshotCommit:    "abc1234",
		SnapshotArtifact:  "artifact://" + strings.Repeat("aa", 32),
		ReplacementAgent:  "worker-1-fresh",
		ReplacementBranch: "nerv-swarm/sw-1/worker-1-fresh-deadbeef",
		EscalatedTo:       "coordinator",
		DurationMs:        1850,
		Error:             "",
		CreatedAt:         now,
	}
	rawRec, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("序列化 ArbiterRecord 失败: %v", err)
	}
	var gotRec ArbiterRecord
	if err := json.Unmarshal(rawRec, &gotRec); err != nil {
		t.Fatalf("反序列化 ArbiterRecord 失败: %v", err)
	}
	if gotRec != rec {
		t.Fatalf("ArbiterRecord JSON 往返不一致:\n got = %+v\n want= %+v", gotRec, rec)
	}

	// 3. ArbiterEscalation 完整字段 JSON 往返
	esc := ArbiterEscalation{
		ID:           "esc-1",
		SwarmID:      "sw-1",
		SliceID:      "slice-core",
		TargetAgent:  "worker-1",
		EscalatedTo:  "parent",
		Question:     "是否允许修改历史迁移脚本？",
		Reason:       "换血次数超限",
		ArtifactRefs: []string{"artifact://" + strings.Repeat("bb", 32)},
		Resolved:     true,
		ResolvedAt:   &resolvedAt,
		CreatedAt:    now,
	}
	rawEsc, err := json.Marshal(esc)
	if err != nil {
		t.Fatalf("序列化 ArbiterEscalation 失败: %v", err)
	}
	var gotEsc ArbiterEscalation
	if err := json.Unmarshal(rawEsc, &gotEsc); err != nil {
		t.Fatalf("反序列化 ArbiterEscalation 失败: %v", err)
	}
	if gotEsc.ID != esc.ID || gotEsc.EscalatedTo != "parent" || !gotEsc.Resolved ||
		gotEsc.ResolvedAt == nil || !gotEsc.ResolvedAt.Equal(resolvedAt) ||
		!slices.Equal(gotEsc.ArtifactRefs, esc.ArtifactRefs) {
		t.Fatalf("ArbiterEscalation JSON 往返不一致: %+v", gotEsc)
	}

	// 4. WorktreePatch JSON 往返
	patch := WorktreePatch{
		BaseCommit: "deadbeef",
		File:       "pkg/calc.go",
		Patch:      "diff --git a/pkg/calc.go b/pkg/calc.go\n",
		Truncated:  true,
		Dirty:      true,
	}
	rawPatch, err := json.Marshal(patch)
	if err != nil {
		t.Fatalf("序列化 WorktreePatch 失败: %v", err)
	}
	var gotPatch WorktreePatch
	if err := json.Unmarshal(rawPatch, &gotPatch); err != nil {
		t.Fatalf("反序列化 WorktreePatch 失败: %v", err)
	}
	if gotPatch != patch {
		t.Fatalf("WorktreePatch JSON 往返不一致:\n got = %+v\n want= %+v", gotPatch, patch)
	}
}
