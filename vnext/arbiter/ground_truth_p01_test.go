package arbiter

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestP01GroundTruthPackMatchesCanonicalDMInBothPositions 验证 messageBelongsToAlertSlice
// 通过 core.ParseDMChannel 同时识别规范双段 dm:<a>:<b> 的两个位置（含同切片祖先）、兼容历史单段，
// 且严格隔离无关成员的规范私聊附件。
func TestP01GroundTruthPackMatchesCanonicalDMInBothPositions(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC))
	store := newMemStore()
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}

	const swarmID = "sw-p01-gt"
	_ = store.SaveSwarm(ctx, core.SwarmInfo{
		ID: swarmID, Title: "规范双段 DM 地面真相隔离", WorkDir: t.TempDir(), Status: core.SwarmStatusActive,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-relay", SwarmID: swarmID, Name: "relay-worker-r1", Role: core.AgentRoleWorker,
		State: core.AgentStateWorking, Brief: "修复 relay",
	})
	mon.RegisterAgent(AgentMeta{
		SwarmID: swarmID, SliceID: "relay-worker", AgentID: "ag-relay", AgentName: "relay-worker-r1",
		Role: core.AgentRoleWorker, Harness: "claude", OriginalBrief: "修复 relay", StartedAt: clk.Now(),
	})

	artPosB := core.ArtifactURI(strings.Repeat("a", 64))      // dm:coordinator:relay-worker-r1（b 命中目标）
	artPosA := core.ArtifactURI(strings.Repeat("b", 64))      // dm:relay-worker-r1:verifier（a 命中目标）
	artAncestor := core.ArtifactURI(strings.Repeat("c", 64))  // dm:coordinator:relay-worker（b 命中同切片初代）
	artLegacy := core.ArtifactURI(strings.Repeat("d", 64))    // 历史单段 dm:relay-worker-r1
	artOtherDM := core.ArtifactURI(strings.Repeat("e", 64))   // 无关第三方私聊 dm:bridge-fixer:verifier（必须隔离）

	messages := []core.Message{
		{SwarmID: swarmID, Channel: "dm:coordinator:relay-worker-r1", SenderName: "coordinator", Refs: []string{artPosB}},
		{SwarmID: swarmID, Channel: "dm:relay-worker-r1:verifier", SenderName: "verifier", Refs: []string{artPosA}},
		{SwarmID: swarmID, Channel: "dm:coordinator:relay-worker", SenderName: "coordinator", Refs: []string{artAncestor}},
		{SwarmID: swarmID, Channel: "dm:relay-worker-r1", SenderName: "coordinator", Refs: []string{artLegacy}},
		{SwarmID: swarmID, Channel: "dm:bridge-fixer:verifier", SenderName: "bridge-fixer", Refs: []string{artOtherDM}},
	}
	for _, m := range messages {
		if _, err := store.AppendMessage(ctx, m); err != nil {
			t.Fatalf("写入测试消息失败: %v", err)
		}
	}

	pack, err := BuildGroundTruthPack(ctx, GroundTruthDeps{
		Store:   store,
		Monitor: mon,
		Now:     clk.Now,
	}, Alert{
		SwarmID:    swarmID,
		SliceID:    "relay-worker",
		AgentID:    "ag-relay",
		AgentName:  "relay-worker-r1",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "claude",
		ObservedAt: clk.Now(),
	})
	if err != nil {
		t.Fatalf("BuildGroundTruthPack 失败: %v", err)
	}

	if slices.Contains(pack.ArtifactRefs, artOtherDM) {
		t.Fatalf("第三方规范私聊附件 %s 不得泄漏进 GroundTruthPack: %v", artOtherDM, pack.ArtifactRefs)
	}
	for _, want := range []string{artPosB, artPosA, artAncestor, artLegacy} {
		if !slices.Contains(pack.ArtifactRefs, want) {
			t.Fatalf("同切片私聊附件 %s 缺失于 GroundTruthPack: %v", want, pack.ArtifactRefs)
		}
	}
}
