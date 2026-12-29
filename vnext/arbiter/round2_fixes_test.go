package arbiter

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestRound2GroundTruthIsolatesArtifactRefsBySlice 验证 R2-7：
// BuildGroundTruthPack 仅保留与当前 alert.AgentName / SliceID / 同切片历史换血成员 / 所属频道相关的 artifact:// 引用，
// 绝不把并行无关切片的附件塞进 Arbiter 上下文。
func TestRound2GroundTruthIsolatesArtifactRefsBySlice(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("初始化 Monitor 失败: %v", err)
	}

	swarmID := "sw-slice-iso"
	_ = store.SaveSwarm(ctx, core.SwarmInfo{
		ID:      swarmID,
		Title:   "并行多切片隔离验证",
		WorkDir: t.TempDir(),
		OwnerID: "local",
		Status:  core.SwarmStatusActive,
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID:      "ag-relay",
		SwarmID: swarmID,
		Name:    "relay-worker-r1",
		Role:    core.AgentRoleWorker,
		State:   core.AgentStateWorking,
		Harness: "antigravity",
		Brief:   "修复 relay 图像裁剪",
		Footprint: &core.ContextFootprint{
			ActiveChannels: []string{"#relay-ch"},
			Badge:          core.HealthBadgeWarm,
		},
	})
	mon.SetSwarmGoal(swarmID, "并行多切片隔离验证")
	mon.RegisterAgent(AgentMeta{
		SwarmID:       swarmID,
		SliceID:       "relay-worker",
		AgentID:       "ag-relay",
		AgentName:     "relay-worker-r1",
		Role:          core.AgentRoleWorker,
		Harness:       "antigravity",
		OriginalBrief: "修复 relay 图像裁剪",
		StartedAt:     clk.Now().Add(-5 * time.Minute),
	})

	artBridge := core.ArtifactURI(strings.Repeat("1", 64))          // 并行无关切片 bridge-fixer（必须过滤）
	artOtherChan := core.ArtifactURI(strings.Repeat("2", 64))       // 无关频道消息（必须过滤）
	artAllMention := core.ArtifactURI(strings.Repeat("3", 64))      // 无关成员 @all 广播（必须过滤）
	artSelf := core.ArtifactURI(strings.Repeat("4", 64))            // 当前目标成员发言（必须保留）
	artMentioned := core.ArtifactURI(strings.Repeat("5", 64))       // @relay-worker-r1 点名（必须保留）
	artOrigSlice := core.ArtifactURI(strings.Repeat("6", 64))       // 同切片初代 relay-worker 发言（必须保留）
	artDM := core.ArtifactURI(strings.Repeat("7", 64))              // dm:relay-worker-r1 私聊（必须保留）
	artActiveChannel := core.ArtifactURI(strings.Repeat("8", 64))   // 目标活跃频道 #relay-ch（必须保留）

	messages := []core.Message{
		{SwarmID: swarmID, SenderName: "bridge-fixer", Mentions: []string{"coordinator"}, Refs: []string{artBridge}},
		{SwarmID: swarmID, Channel: "#other-ch", SenderName: "other-worker", Links: []string{artOtherChan}},
		{SwarmID: swarmID, SenderName: "bridge-fixer", Mentions: []string{"all"}, SpilledURI: artAllMention},
		{SwarmID: swarmID, SenderName: "relay-worker-r1", Refs: []string{artSelf}},
		{SwarmID: swarmID, SenderName: "coordinator", Mentions: []string{"relay-worker-r1"}, Links: []string{artMentioned}},
		{SwarmID: swarmID, SenderName: "relay-worker", SpilledURI: artOrigSlice},
		{SwarmID: swarmID, Channel: "dm:relay-worker-r1", SenderName: "coordinator", Refs: []string{artDM}},
		{SwarmID: swarmID, Channel: "#relay-ch", SenderName: "verifier", Refs: []string{artActiveChannel}},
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
		Harness:    "antigravity",
		ObservedAt: clk.Now(),
	})
	if err != nil {
		t.Fatalf("BuildGroundTruthPack 失败: %v", err)
	}

	for _, forbidden := range []string{artBridge, artOtherChan, artAllMention} {
		if slices.Contains(pack.ArtifactRefs, forbidden) {
			t.Fatalf("并行无关切片附件 %s 泄漏进 GroundTruthPack.ArtifactRefs: %v", forbidden, pack.ArtifactRefs)
		}
	}
	for _, want := range []string{artSelf, artMentioned, artOrigSlice, artDM, artActiveChannel} {
		if !slices.Contains(pack.ArtifactRefs, want) {
			t.Fatalf("同切片相关附件 %s 缺失于 GroundTruthPack.ArtifactRefs: %v", want, pack.ArtifactRefs)
		}
	}
}

// TestRound2SingleEnrichedArbiterBusEvent 验证 R2-7：
// arbiter.Engine 执行裁决后仅发布 1 条 BusEventArbiter，且携带完整 ArbiterEventPayload
// （RecordID/TargetAgent/ArbiterName/Decision/Reason/ReplaceBase/SnapshotArtifact/ReplacementAgent），
// 同时校验 MemoryBus 对 Arbiter 载荷执行防御性深拷贝。
func TestRound2SingleEnrichedArbiterBusEvent(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 4, 1, 11, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("初始化 MemoryBus 失败: %v", err)
	}
	runner := newMockRunner(
		core.HarnessCapability{Name: "antigravity", Available: true},
		core.HarnessCapability{Name: "claude", Available: true},
	)

	repoDir, baseCommit := initTestGitRepo(t)
	wt := newRealGitWorktree(filepath.Join(t.TempDir(), "worktrees"))
	oldWT, err := wt.Create(ctx, repoDir, "sw-ev", "relay-worker")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(oldWT.Dir, "wip.go"), []byte("package demo\n\nfunc WIP() int { return 7 }\n"), 0o644); err != nil {
		t.Fatalf("写入脏文件失败: %v", err)
	}

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-ev", Title: "Arbiter 事件载荷验证", WorkDir: repoDir, OwnerID: "local", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-old", SwarmID: "sw-ev", Name: "relay-worker", Role: core.AgentRoleWorker, State: core.AgentStateWorking,
		Harness: "antigravity", Workspace: core.WorkspaceModeWorktree, WorkDir: oldWT.Dir, WorktreeBranch: oldWT.Branch,
		Brief: "完成 relay 裁剪",
	})

	eng, err := NewEngine(Config{
		Store:    store,
		Runner:   runner,
		Bus:      bus,
		Worktree: wt,
		Now:      clk.Now,
		Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
			return core.ArbiterVerdict{
				Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
				Reason:           "进程异常退出，保留脏快照换血续跑",
				ReplaceBase:      core.ReplaceBaseSnapshot,
				GroundTruthBrief: "基于快照继续完善 wip.go 并补齐测试",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("初始化 Engine 失败: %v", err)
	}
	eng.TrackAgent(AgentMeta{
		SwarmID:        "sw-ev",
		SliceID:        "relay-worker",
		AgentID:        "ag-old",
		AgentName:      "relay-worker",
		Role:           core.AgentRoleWorker,
		Harness:        "antigravity",
		WorkDir:        oldWT.Dir,
		WorktreeBranch: oldWT.Branch,
		BaseCommit:     baseCommit,
		OriginalBrief:  "完成 relay 裁剪",
		StartedAt:      clk.Now().Add(-10 * time.Minute),
	}, nil)

	evCh1, unsub1 := bus.Subscribe("sw-ev")
	defer unsub1()
	evCh2, unsub2 := bus.Subscribe("sw-ev")
	defer unsub2()

	res, err := eng.HandleAlert(ctx, Alert{
		SwarmID:    "sw-ev",
		SliceID:    "relay-worker",
		AgentID:    "ag-old",
		AgentName:  "relay-worker",
		AgentRole:  core.AgentRoleWorker,
		Harness:    "antigravity",
		Hard:       true,
		ObservedAt: clk.Now(),
		Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Hard: true, Detail: "SIGKILL"}},
	})
	if err != nil {
		t.Fatalf("HandleAlert 失败: %v", err)
	}

	collectArbiterEvents := func(ch <-chan core.BusEvent) []core.BusEvent {
		var list []core.BusEvent
		timer := time.NewTimer(80 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case ev := <-ch:
				if ev.Kind == core.BusEventArbiter {
					list = append(list, ev)
				}
			case <-timer.C:
				return list
			}
		}
	}

	events1 := collectArbiterEvents(evCh1)
	events2 := collectArbiterEvents(evCh2)
	if len(events1) != 1 || len(events2) != 1 {
		t.Fatalf("单次裁决必须严格仅发 1 条 BusEventArbiter，实际 sub1=%d sub2=%d", len(events1), len(events2))
	}

	payload := events1[0].Arbiter
	if payload == nil {
		t.Fatalf("BusEventArbiter 缺少 Arbiter 载荷: %+v", events1[0])
	}
	if payload.RecordID != res.Record.ID ||
		payload.TargetAgent != "relay-worker" ||
		payload.ArbiterName == "" ||
		payload.Decision != core.ArbiterDecisionReplaceWithGroundTruth ||
		payload.Reason != "进程异常退出，保留脏快照换血续跑" ||
		payload.ReplaceBase != core.ReplaceBaseSnapshot ||
		!strings.HasPrefix(payload.SnapshotArtifact, "artifact://") ||
		payload.ReplacementAgent != "relay-worker-r1" {
		t.Fatalf("BusEventArbiter.Arbiter 字段不完整或不匹配: got=%+v record=%+v", payload, res.Record)
	}

	// 验证 MemoryBus 深拷贝隔离：篡改订阅者 1 的载荷不得影响订阅者 2。
	payload.Reason = "mutated"
	if events2[0].Arbiter == nil || events2[0].Arbiter.Reason != "进程异常退出，保留脏快照换血续跑" {
		t.Fatalf("MemoryBus 未对 BusEvent.Arbiter 做防御性深拷贝: %+v", events2[0].Arbiter)
	}
}
