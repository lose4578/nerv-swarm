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

// TestWave2MonitorDonePostedSuppressesAbnormalExitAndResetsOnNewTurn 验证：
// 1. 成员 post(done=true) 后正常退出（即使 exit_code!=0）静默归档，绝不误报 SignalAbnormalExit；
// 2. 下次 RunnerEventTurnStarted 自动重置 donePosted=false，之后崩溃必须正常上报 SignalAbnormalExit。
func TestWave2MonitorDonePostedSuppressesAbnormalExitAndResetsOnNewTurn(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	mon, err := NewMonitor(MonitorConfig{Now: clk.Now})
	if err != nil {
		t.Fatalf("创建 Monitor 失败: %v", err)
	}

	mon.RegisterAgent(AgentMeta{
		SwarmID: "sw-done", SliceID: "w-clean", AgentID: "ag-clean", AgentName: "w-clean",
		Role: core.AgentRoleWorker, Harness: "codex", StartedAt: clk.Now(),
	})
	mon.MarkDonePosted("sw-done", "w-clean")
	alive, donePosted, ok := mon.RuntimeStatus("sw-done", "w-clean")
	if !ok || !alive || !donePosted {
		t.Fatalf("MarkDonePosted 后状态应为 alive=true donePosted=true，实际 ok=%v alive=%v done=%v", ok, alive, donePosted)
	}

	// 已结单成员即使收到非零退出事件，也必须静默归档且不触发告警。
	if alert, triggered := mon.Observe("sw-done", "w-clean", core.RunnerEvent{
		Kind:       core.RunnerEventExited,
		AgentID:    "ag-clean",
		ExitCode:   143,
		Error:      "signal:terminated",
		ObservedAt: clk.Now(),
	}); triggered || alert != nil {
		t.Fatalf("已 donePosted 成员退出不得误触发 SignalAbnormalExit: %+v", alert)
	}
	if _, _, exists := mon.RuntimeStatus("sw-done", "w-clean"); exists {
		t.Fatal("已结单退出成员应已被静默归档移除")
	}

	// 第二名成员：post(done=true) 后收到新回合 TurnStarted -> donePosted 重置为 false -> 崩溃必须触发 SignalAbnormalExit。
	mon.RegisterAgent(AgentMeta{
		SwarmID: "sw-done", SliceID: "w-reused", AgentID: "ag-reused", AgentName: "w-reused",
		Role: core.AgentRoleWorker, Harness: "codex", StartedAt: clk.Now(),
	})
	mon.MarkDonePosted("sw-done", "w-reused")
	mon.Observe("sw-done", "w-reused", core.RunnerEvent{
		Kind:       core.RunnerEventTurnStarted,
		AgentID:    "ag-reused",
		ObservedAt: clk.Now(),
	})
	_, doneAfterTurnStart, _ := mon.RuntimeStatus("sw-done", "w-reused")
	if doneAfterTurnStart {
		t.Fatal("RunnerEventTurnStarted 必须重置 donePosted=false")
	}

	alert, triggered := mon.Observe("sw-done", "w-reused", core.RunnerEvent{
		Kind:       core.RunnerEventExited,
		AgentID:    "ag-reused",
		ExitCode:   137,
		Error:      "signal:SIGKILL",
		ObservedAt: clk.Now(),
	})
	if !triggered || alert == nil || alert.DonePosted {
		t.Fatalf("新回合重置 donePosted 后异常退出必须触发 SignalAbnormalExit，实际: triggered=%v alert=%+v", triggered, alert)
	}
	foundAbnormal := false
	for _, s := range alert.Signals {
		if s.Kind == SignalAbnormalExit {
			foundAbnormal = true
		}
	}
	if !foundAbnormal {
		t.Fatalf("告警必须包含 SignalAbnormalExit: %+v", alert.Signals)
	}
}

// TestWave2GroundTruthObjectiveStatusLinesAndBriefSync 验证：
// 1. GroundTruthPack.FormatPrompt 仅包含 2 行客观状态事实（进程状态 + 结单状态）；
// 2. 换血提示词明确区分历史任务摘要（原 Brief）与现行指令（ground_truth_brief），并同步刷新 AgentInfo.Brief。
func TestWave2GroundTruthObjectiveStatusLinesAndBriefSync(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-gt", Title: "地面真相验证", WorkDir: t.TempDir(), Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-gt", SwarmID: "sw-gt", Name: "worker-gt", Role: core.AgentRoleWorker,
		State: core.AgentStateWorking, Harness: "codex", Workspace: core.WorkspaceModeInherit, Brief: "旧初始任务摘要",
	})

	var capturedPrompt string
	eng, err := NewEngine(Config{
		Store:  store,
		Runner: runner,
		Bus:    bus,
		Now:    clk.Now,
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			capturedPrompt = req.Prompt
			return core.ArbiterVerdict{
				Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
				Reason:           "换人按新现行指令推进",
				GroundTruthBrief: "现行精确指令：仅修复 parser.go 的边界检查",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	started := clk.Now().Add(-10 * time.Minute)
	eng.TrackAgent(AgentMeta{
		SwarmID: "sw-gt", SliceID: "worker-gt", AgentID: "ag-gt", AgentName: "worker-gt",
		Role: core.AgentRoleWorker, Harness: "codex", OriginalBrief: "旧初始任务摘要", StartedAt: started,
	}, nil)

	res, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-gt", SliceID: "worker-gt", AgentID: "ag-gt", AgentName: "worker-gt",
		AgentRole: core.AgentRoleWorker, Harness: "codex", AgeTurns: 6, StartedAt: started,
		ObservedAt: clk.Now(),
		Signals:    []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "重复失败"}},
	})
	if err != nil || res.Record == nil || res.Record.ReplacementAgent == "" {
		t.Fatalf("换血失败: res=%+v err=%v", res, err)
	}

	if !strings.Contains(capturedPrompt, "- 进程状态: alive\n") || !strings.Contains(capturedPrompt, "- 结单状态: done_posted=false\n") {
		t.Fatalf("GroundTruthPack 必须输出客观进程状态与结单状态两行:\n%s", capturedPrompt)
	}

	// 验证换血后的 AgentInfo.Brief 已刷新为现行 ground_truth_brief。
	newAg, err := store.GetAgent(ctx, "sw-gt", res.Record.ReplacementAgent)
	if err != nil {
		t.Fatalf("读取新成员失败: %v", err)
	}
	if newAg.Brief != "现行精确指令：仅修复 parser.go 的边界检查" {
		t.Fatalf("换人成功后 AgentInfo.Brief 必须刷新为现行 ground_truth_brief，实际: %q", newAg.Brief)
	}

	// 验证新成员 InitialPrompt 明确区分历史任务摘要与现行指令。
	runner.mu.Lock()
	var replPrompt string
	for _, sp := range runner.spawned {
		if sp.AgentName == res.Record.ReplacementAgent {
			replPrompt = sp.InitialPrompt
		}
	}
	runner.mu.Unlock()
	if !strings.Contains(replPrompt, "历史任务摘要（原 Brief") || !strings.Contains(replPrompt, "现行指令（Fresh Arbiter 地面真相交接") {
		t.Fatalf("换人启动提示词应明确区分历史任务摘要与现行指令:\n%s", replPrompt)
	}
}

// TestWave2DeadUnfinishedAutoCorrectsContinueAndNudge 验证：
// 对 SignalAbnormalExit 且 !donePosted 的已死未结单进程，Arbiter 误判 continue/nudge 时自动纠正为
// replace_with_ground_truth（基于脏 worktree 快照）；替换预算耗尽时自动升格父级管理节点。
func TestWave2DeadUnfinishedAutoCorrectsContinueAndNudge(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	repoDir, _ := initTestGitRepo(t)
	wt := newRealGitWorktree(t.TempDir())
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	runner := newMockRunner(core.HarnessCapability{Name: "codex", Available: true})

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-dead", Title: "死进程纠正验证", WorkDir: repoDir, Status: core.SwarmStatusActive})
	wt1, err := wt.Create(ctx, repoDir, "sw-dead", "worker-dead")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wt1.Dir, "wip.go"), []byte("package demo\n// dead-process-wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-dead", SwarmID: "sw-dead", Name: "worker-dead", Role: core.AgentRoleWorker,
		ParentName: "lead-mgr", Depth: 2, State: core.AgentStateStopped, Harness: "codex",
		Workspace: core.WorkspaceModeWorktree, WorkDir: wt1.Dir, WorktreeBranch: wt1.Branch,
		Brief: "完成 wip.go 功能",
	})

	callIdx := 0
	eng, err := NewEngine(Config{
		Store:    store,
		Runner:   runner,
		Bus:      bus,
		Worktree: wt,
		Now:      clk.Now,
		GuardConfig: GuardConfig{
			Cooldown:                time.Minute,
			MaxReplacementsPerSlice: 2,
			Now:                     clk.Now,
		},
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			callIdx++
			if !strings.Contains(req.Prompt, "- 进程状态: stopped\n") {
				t.Errorf("异常退出告警的 GroundTruthPack 必须标明进程状态为 stopped:\n%s", req.Prompt)
			}
			if callIdx == 1 {
				// 第 1 次误判 continue，必须被自动纠正为 snapshot 换人！
				return core.ArbiterVerdict{Decision: core.ArbiterDecisionContinue, Reason: "误判继续"}, nil
			}
			// 第 2 次误判 nudge，也必须被自动纠正为 snapshot 换人！
			return core.ArbiterVerdict{Decision: core.ArbiterDecisionNudge, Reason: "误判点拨", NudgeText: "记得运行测试"}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}

	started := clk.Now().Add(-10 * time.Minute)
	eng.TrackAgent(AgentMeta{
		SwarmID: "sw-dead", SliceID: "worker-dead", AgentID: "ag-dead", AgentName: "worker-dead",
		Role: core.AgentRoleWorker, Harness: "codex", WorkDir: wt1.Dir, WorktreeBranch: wt1.Branch,
		BaseCommit: wt1.BaseCommit, OriginalBrief: "完成 wip.go 功能", StartedAt: started,
	}, nil)

	// 1. 误判 continue -> 自动纠正为 replace_with_ground_truth(snapshot) 且脏改动零丢失。
	r1, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-dead", SliceID: "worker-dead", AgentID: "ag-dead", AgentName: "worker-dead",
		AgentRole: core.AgentRoleWorker, Harness: "codex", Hard: true, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Hard: true, Detail: "exit_code=137"}},
	})
	if err != nil {
		t.Fatalf("第 1 次死进程纠正失败: %v", err)
	}
	if r1.Record == nil || r1.Record.Decision != core.ArbiterDecisionReplaceWithGroundTruth ||
		r1.Record.ReplaceBase != core.ReplaceBaseSnapshot || r1.Record.ReplacementAgent != "worker-dead-r1" {
		t.Fatalf("死进程误判 continue 必须自动纠正为 snapshot 换人，实际: %+v", r1.Record)
	}
	agR1, err := store.GetAgent(ctx, "sw-dead", "worker-dead-r1")
	if err != nil {
		t.Fatalf("读取 worker-dead-r1 失败: %v", err)
	}
	wipData, err := os.ReadFile(filepath.Join(agR1.WorkDir, "wip.go"))
	if err != nil || !strings.Contains(string(wipData), "dead-process-wip") {
		t.Fatalf("自动纠正换人必须保留脏 worktree 快照文件，err=%v data=%q", err, string(wipData))
	}

	// 2. 误判 nudge -> 自动纠正为 replace_with_ground_truth(snapshot) 且保留 nudge 提示。
	clk.Advance(2 * time.Minute)
	r2, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-dead", SliceID: "worker-dead", AgentID: agR1.ID, AgentName: "worker-dead-r1",
		AgentRole: core.AgentRoleWorker, Harness: "codex", Hard: true, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Hard: true, Detail: "SIGSEGV"}},
	})
	if err != nil {
		t.Fatalf("第 2 次死进程纠正失败: %v", err)
	}
	if r2.Record == nil || r2.Record.Decision != core.ArbiterDecisionReplaceWithGroundTruth || r2.Record.ReplacementAgent != "worker-dead-r2" {
		t.Fatalf("死进程误判 nudge 必须自动纠正为换人，实际: %+v", r2.Record)
	}
	agR2, _ := store.GetAgent(ctx, "sw-dead", "worker-dead-r2")
	if !strings.Contains(agR2.Brief, "记得运行测试") {
		t.Fatalf("误判 nudge 纠正后应保留补充提示，实际 Brief=%q", agR2.Brief)
	}

	// 3. 第 3 次异常退出：替换预算耗尽 -> 逐级升格给父级管理节点 lead-mgr（绝不写死卡等人工！）。
	clk.Advance(2 * time.Minute)
	r3, err := eng.HandleAlert(ctx, Alert{
		SwarmID: "sw-dead", SliceID: "worker-dead", AgentID: agR2.ID, AgentName: "worker-dead-r2",
		AgentRole: core.AgentRoleWorker, Harness: "codex", Hard: true, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalAbnormalExit, Hard: true, Detail: "OOM"}},
	})
	if err != nil {
		t.Fatalf("第 3 次超限升格失败: %v", err)
	}
	if r3.Record == nil || r3.Record.EscalatedTo != "lead-mgr" {
		t.Fatalf("替换预算耗尽必须逐级升格至 ParentName=lead-mgr，实际: %+v", r3.Record)
	}
	escs := eng.Escalations("sw-dead")
	if len(escs) != 1 || escs[0].EscalatedTo != "lead-mgr" || escs[0].Resolved {
		t.Fatalf("持久化升级项 EscalatedTo 必须为 lead-mgr，实际: %+v", escs)
	}
	msgs, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-dead"})
	wokeParent := false
	for _, m := range msgs.Messages {
		if strings.Contains(m.Text, "@lead-mgr [arbiter escalate]") && slices.Equal(m.Mentions, []string{"lead-mgr"}) {
			wokeParent = true
		}
	}
	if !wokeParent {
		t.Fatalf("超限升格必须发帖 @lead-mgr 唤醒父级管理节点，实际消息: %+v", msgs.Messages)
	}
}

// TestWave2HierarchicalEscalationTreeAndRestartRecovery 验证：
// 1. resolveEscalationTarget 全三层树（Helper->Parent, Worker->coordinator, Coordinator->human）；
// 2. 持久化到 core.Store 后，新建 Engine 重启恢复历史 ArbiterRecord、ArbiterEscalation 与 Guard 换血配额。
func TestWave2HierarchicalEscalationTreeAndRestartRecovery(t *testing.T) {
	// 1. 纯函数三层路由校验
	if got := resolveEscalationTarget(core.AgentInfo{Name: "helper-1", Role: core.AgentRoleWorker, ParentName: "worker-a"}); got != "worker-a" {
		t.Fatalf("Helper 应升格至 ParentName=worker-a，实际 %q", got)
	}
	if got := resolveEscalationTarget(core.AgentInfo{Name: "worker-a", Role: core.AgentRoleWorker, ParentName: "coordinator"}); got != "coordinator" {
		t.Fatalf("Worker(ParentName=coordinator) 应升格至 coordinator，实际 %q", got)
	}
	if got := resolveEscalationTarget(core.AgentInfo{Name: "worker-b", Role: core.AgentRoleWorker}); got != "coordinator" {
		t.Fatalf("无 ParentName 的 Worker 应升格至 coordinator，实际 %q", got)
	}
	if got := resolveEscalationTarget(core.AgentInfo{Name: "coordinator", Role: core.AgentRoleCoordinator}); got != "human" {
		t.Fatalf("顶层 coordinator 无上级可升格时应落为 human，实际 %q", got)
	}

	// 2. 顶层 coordinator 升格落为 human（不发 @coordinator 自环，持久化 EscalatedTo="human"）+ 回调触发。
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC))
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-hier", Title: "分层升格与重启恢复", WorkDir: t.TempDir(), Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-c", SwarmID: "sw-hier", Name: "coordinator", Role: core.AgentRoleCoordinator, State: core.AgentStateWorking})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-w", SwarmID: "sw-hier", Name: "worker-1", Role: core.AgentRoleWorker, ParentName: "coordinator", State: core.AgentStateWorking, Harness: "codex"})

	var hookEscs []core.ArbiterEscalation
	eng1, err := NewEngine(Config{
		Store: store,
		Bus:   bus,
		Now:   clk.Now,
		GuardConfig: GuardConfig{
			Cooldown:                time.Minute,
			MaxReplacementsPerSlice: 1,
			Now:                     clk.Now,
		},
		OnEscalation: func(_ context.Context, esc core.ArbiterEscalation) {
			hookEscs = append(hookEscs, esc)
		},
		Executor: func(_ context.Context, req ArbiterRequest) (core.ArbiterVerdict, error) {
			if req.Pack.TargetAgent == "coordinator" {
				return core.ArbiterVerdict{
					Decision:      core.ArbiterDecisionEscalateHuman,
					Reason:        "顶层架构方案需人类拍板",
					HumanQuestion: "是否切换主协议为方案 B？",
				}, nil
			}
			return core.ArbiterVerdict{
				Decision:         core.ArbiterDecisionReplaceWithGroundTruth,
				Reason:           "首轮换血",
				GroundTruthBrief: "重跑 worker-1",
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建 eng1 失败: %v", err)
	}

	started := clk.Now().Add(-10 * time.Minute)
	rCoord, err := eng1.HandleAlert(ctx, Alert{
		SwarmID: "sw-hier", SliceID: "coordinator", AgentID: "ag-c", AgentName: "coordinator",
		AgentRole: core.AgentRoleCoordinator, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "top-level blocked"}},
	})
	if err != nil || rCoord.Record == nil || rCoord.Record.EscalatedTo != "human" {
		t.Fatalf("顶层 coordinator 升格目标必须为 human，实际: res=%+v err=%v", rCoord, err)
	}
	if len(hookEscs) != 1 || hookEscs[0].EscalatedTo != "human" {
		t.Fatalf("OnEscalation 回调应收到 human 升级项，实际: %+v", hookEscs)
	}
	msgs, _ := store.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-hier"})
	for _, m := range msgs.Messages {
		if len(m.Mentions) > 0 {
			t.Fatalf("human 级升格不应产生 @mention 自环，实际消息: %+v", m)
		}
	}

	// 在 eng1 上对 worker-1 完成 1 次换血（达到上限 MaxReplacementsPerSlice=1）。
	rRep, err := eng1.HandleAlert(ctx, Alert{
		SwarmID: "sw-hier", SliceID: "worker-1", AgentID: "ag-w", AgentName: "worker-1",
		AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "w1-fail"}},
	})
	if err != nil || rRep.Record.ReplacementAgent != "worker-1-r1" {
		t.Fatalf("eng1 换血失败: res=%+v err=%v", rRep, err)
	}

	// 模拟进程重启：用同一 store 构造全新 eng2，验证历史裁决、升级项与 Guard 换血计数全部无损恢复！
	clk.Advance(5 * time.Minute)
	eng2, err := NewEngine(Config{
		Store: store,
		Bus:   bus,
		Now:   clk.Now,
		GuardConfig: GuardConfig{
			Cooldown:                time.Minute,
			MaxReplacementsPerSlice: 1,
			Now:                     clk.Now,
		},
		Executor: func(_ context.Context, _ ArbiterRequest) (core.ArbiterVerdict, error) {
			t.Fatal("重启恢复后 worker-1 已达换血上限 1，绝不应再次拉起白纸裁判")
			return core.ArbiterVerdict{}, nil
		},
	})
	if err != nil {
		t.Fatalf("创建重启后 eng2 失败: %v", err)
	}
	if len(eng2.Records("sw-hier")) != 2 {
		t.Fatalf("重启后应恢复 2 条 ArbiterRecord，实际 %d", len(eng2.Records("sw-hier")))
	}
	if len(eng2.Escalations("sw-hier")) != 1 {
		t.Fatalf("重启后应恢复 1 条 ArbiterEscalation，实际 %d", len(eng2.Escalations("sw-hier")))
	}
	if eng2.Guard().Replacements("sw-hier", "worker-1") != 1 {
		t.Fatalf("重启后 Guard 应恢复 worker-1 换血计数=1，实际 %d", eng2.Guard().Replacements("sw-hier", "worker-1"))
	}

	// 重启后 worker-1-r1 再次告警，因换血预算已从存储恢复为 1/1，直接自动升格至 coordinator。
	rPostRestart, err := eng2.HandleAlert(ctx, Alert{
		SwarmID: "sw-hier", SliceID: "worker-1", AgentName: "worker-1-r1",
		AgentRole: core.AgentRoleWorker, AgeTurns: 6, StartedAt: started, ObservedAt: clk.Now(),
		Signals: []Signal{{Layer: SignalLayerL2, Kind: SignalErrorStreak, Detail: "after-restart-fail"}},
	})
	if err != nil || rPostRestart.Action != GuardEscalateHuman || rPostRestart.Record.EscalatedTo != "coordinator" {
		t.Fatalf("重启后超限必须自动升格至 coordinator，实际: res=%+v err=%v", rPostRestart, err)
	}
}
