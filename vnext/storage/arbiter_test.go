package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

func TestArbiterRecordsPersistenceOrderUpsertAndValidation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 29, 14, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Second)
	t2 := t1.Add(30 * time.Second)

	rec1 := core.ArbiterRecord{
		ID:                "arb-1",
		SwarmID:           "sw-a",
		SliceID:           "slice-storage",
		TargetAgent:       "worker-1",
		ArbiterName:       "arbiter-1",
		ArbiterHarness:    "codex",
		TriggerLayer:      "L2",
		TriggerKind:       "error_streak",
		TriggerReason:     "同错误连撞 3 次",
		Decision:          core.ArbiterDecisionReplaceWithGroundTruth,
		Reason:            "上下文腐化需快照换血",
		ReplaceBase:       core.ReplaceBaseSnapshot,
		SnapshotCommit:    "1111aaaa",
		SnapshotArtifact:  "artifact://" + strings.Repeat("ab", 32),
		ReplacementAgent:  "worker-1-r1",
		ReplacementBranch: "nerv-swarm/sw-a/worker-1-r1-00112233",
		EscalatedTo:       "coordinator",
		DurationMs:        2450,
		Error:             "",
		CreatedAt:         t1,
	}
	rec0 := core.ArbiterRecord{
		ID:             "arb-0",
		SwarmID:        "sw-a",
		SliceID:        "slice-core",
		TargetAgent:    "worker-0",
		ArbiterName:    "arbiter-0",
		ArbiterHarness: "claude",
		TriggerLayer:   "L1",
		TriggerKind:    "aging_turns",
		TriggerReason:  "回合数达到衰老基线",
		Decision:       core.ArbiterDecisionContinue,
		Reason:         "仍在稳定推进单测",
		DurationMs:     910,
		CreatedAt:      t0,
	}
	recOther := core.ArbiterRecord{
		ID:          "arb-b",
		SwarmID:     "sw-b",
		TargetAgent: "worker-b",
		Decision:    core.ArbiterDecisionEscalateHuman,
		Reason:      "换血超限升级",
		EscalatedTo: "parent",
		DurationMs:  500,
		Error:       "timeout fallback",
		CreatedAt:   t2,
	}

	// 故意乱序写入，验证查询按 created_at ASC, id ASC 稳定排序
	for _, r := range []core.ArbiterRecord{rec1, rec0, recOther} {
		if err := st.SaveArbiterRecord(ctx, r); err != nil {
			t.Fatalf("SaveArbiterRecord(%s) 失败: %v", r.ID, err)
		}
	}

	// 幂等更新 rec1（省略 CreatedAt 时保留原创建时间）
	updated := rec1
	updated.Reason = "更新后的换血说明"
	updated.DurationMs = 2600
	updated.CreatedAt = time.Time{}
	if err := st.SaveArbiterRecord(ctx, updated); err != nil {
		t.Fatalf("幂等更新 SaveArbiterRecord 失败: %v", err)
	}

	listA, err := st.ListArbiterRecords(ctx, "sw-a")
	if err != nil {
		t.Fatalf("ListArbiterRecords(sw-a) 失败: %v", err)
	}
	if len(listA) != 2 || listA[0].ID != "arb-0" || listA[1].ID != "arb-1" {
		t.Fatalf("sw-a 裁决记录排序或隔离异常: %+v", listA)
	}
	wantRec1 := rec1
	wantRec1.Reason = "更新后的换血说明"
	wantRec1.DurationMs = 2600
	if listA[1] != wantRec1 {
		t.Fatalf("arb-1 全字段持久化不一致:\n got = %+v\n want= %+v", listA[1], wantRec1)
	}

	// swarmID 为空聚合返回全部蜂群记录
	all, err := st.ListArbiterRecords(ctx, "")
	if err != nil {
		t.Fatalf("ListArbiterRecords(\"\") 失败: %v", err)
	}
	if len(all) != 3 || all[0].ID != "arb-0" || all[1].ID != "arb-1" || all[2].ID != "arb-b" {
		t.Fatalf("跨蜂群聚合裁决记录异常: %+v", all)
	}

	// 参数校验失败直接报错
	badRecords := []core.ArbiterRecord{
		{SwarmID: "sw-a", TargetAgent: "w"},
		{ID: "x", TargetAgent: "w"},
		{ID: "x", SwarmID: "sw-a"},
		{ID: "x", SwarmID: "sw-a", TargetAgent: "w", Decision: "invalid"},
		{ID: "x", SwarmID: "sw-a", TargetAgent: "w", ReplaceBase: "head"},
		{ID: "x", SwarmID: "sw-a", TargetAgent: "w", DurationMs: -1},
	}
	for _, br := range badRecords {
		if err := st.SaveArbiterRecord(ctx, br); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法 ArbiterRecord %+v 期望 ErrInvalidArgument，实际: %v", br, err)
		}
	}
}

func TestEscalationsLifecycleResolveBeforeAndIsolation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 29, 15, 0, 0, 0, time.UTC)
	t1 := t0.Add(1 * time.Minute)
	t2 := t0.Add(2 * time.Minute)
	t3 := t0.Add(3 * time.Minute)
	preResolvedAt := t0.Add(30 * time.Second)

	refs := []string{"artifact://" + strings.Repeat("11", 32), "msg://sw-esc/12"}
	escs := []core.ArbiterEscalation{
		{
			ID:           "esc-1",
			SwarmID:      "sw-esc",
			SliceID:      "slice-1",
			TargetAgent:  "worker-1",
			EscalatedTo:  "parent",
			Question:     "是否回滚工作树基线？",
			Reason:       "连续震荡",
			ArtifactRefs: refs,
			Resolved:     false,
			CreatedAt:    t0,
		},
		{
			ID:          "esc-2",
			SwarmID:     "sw-esc",
			SliceID:     "slice-2",
			TargetAgent: "worker-2",
			EscalatedTo: "coordinator",
			Question:    "是否放宽超时阈值？",
			Reason:      "预算耗尽",
			Resolved:    false,
			CreatedAt:   t1,
		},
		{
			ID:          "esc-3",
			SwarmID:     "sw-esc",
			SliceID:     "slice-3",
			TargetAgent: "worker-3",
			EscalatedTo: "coordinator",
			Question:    "后续新产生的升级问题",
			Reason:      "异常退出",
			Resolved:    false,
			CreatedAt:   t3,
		},
		{
			ID:          "esc-already",
			SwarmID:     "sw-esc",
			TargetAgent: "worker-0",
			EscalatedTo: "coordinator",
			Question:    "已提前解决的历史事项",
			Resolved:    true,
			ResolvedAt:  &preResolvedAt,
			CreatedAt:   t0,
		},
		{
			ID:          "esc-other-swarm",
			SwarmID:     "sw-other",
			TargetAgent: "worker-x",
			EscalatedTo: "coordinator",
			Question:    "其他蜂群待问事项",
			Resolved:    false,
			CreatedAt:   t0,
		},
	}

	for _, e := range escs {
		if err := st.SaveEscalation(ctx, e); err != nil {
			t.Fatalf("SaveEscalation(%s) 失败: %v", e.ID, err)
		}
	}
	// 验证 ArtifactRefs 防御拷贝
	refs[0] = "mutated"

	// 1. includeResolved=false 仅返回未解决项
	unresolved, err := st.ListEscalations(ctx, "sw-esc", false)
	if err != nil {
		t.Fatalf("ListEscalations(unresolved) 失败: %v", err)
	}
	if len(unresolved) != 3 || unresolved[0].ID != "esc-1" || unresolved[1].ID != "esc-2" || unresolved[2].ID != "esc-3" {
		t.Fatalf("未解决升级列表异常: %+v", unresolved)
	}
	if !slices.Equal(unresolved[0].ArtifactRefs, []string{"artifact://" + strings.Repeat("11", 32), "msg://sw-esc/12"}) ||
		unresolved[0].Resolved || unresolved[0].ResolvedAt != nil || unresolved[0].EscalatedTo != "parent" {
		t.Fatalf("esc-1 字段持久化异常: %+v", unresolved[0])
	}

	// 2. includeResolved=true 返回全部 4 项（含已解决项与原 resolved_at）
	allSw, err := st.ListEscalations(ctx, "sw-esc", true)
	if err != nil {
		t.Fatalf("ListEscalations(includeResolved=true) 失败: %v", err)
	}
	if len(allSw) != 4 {
		t.Fatalf("期望 sw-esc 共 4 条升级记录，实际 %d", len(allSw))
	}

	// 3. ResolveEscalationsBefore(t2) 仅解决 esc-1(t0) 与 esc-2(t1)，保留 esc-3(t3)、esc-other-swarm 以及 esc-already 原 resolved_at
	resolvedCount, err := st.ResolveEscalationsBefore(ctx, "sw-esc", t2)
	if err != nil {
		t.Fatalf("ResolveEscalationsBefore 失败: %v", err)
	}
	if resolvedCount != 2 {
		t.Fatalf("期望本次解决 2 条升级事项，实际: %d", resolvedCount)
	}
	// 幂等重调应返回 0
	againCount, err := st.ResolveEscalationsBefore(ctx, "sw-esc", t2)
	if err != nil || againCount != 0 {
		t.Fatalf("重复调用 ResolveEscalationsBefore 期望返回 0，实际 count=%d err=%v", againCount, err)
	}

	remaining, err := st.ListEscalations(ctx, "sw-esc", false)
	if err != nil {
		t.Fatalf("解决后查询未解决列表失败: %v", err)
	}
	if len(remaining) != 1 || remaining[0].ID != "esc-3" {
		t.Fatalf("期望仅剩 esc-3 未解决，实际: %+v", remaining)
	}

	// 校验已解决项 resolved_at 准确写入且 esc-already 原时间未被覆盖
	afterAll, err := st.ListEscalations(ctx, "sw-esc", true)
	if err != nil {
		t.Fatalf("解决后全量查询失败: %v", err)
	}
	byID := make(map[string]core.ArbiterEscalation, len(afterAll))
	for _, e := range afterAll {
		byID[e.ID] = e
	}
	if !byID["esc-1"].Resolved || byID["esc-1"].ResolvedAt == nil || !byID["esc-1"].ResolvedAt.Equal(t2) {
		t.Fatalf("esc-1 解决时间戳异常: %+v", byID["esc-1"])
	}
	if !byID["esc-already"].Resolved || byID["esc-already"].ResolvedAt == nil || !byID["esc-already"].ResolvedAt.Equal(preResolvedAt) {
		t.Fatalf("已提前解决的 esc-already 原 resolved_at 不应被覆盖: %+v", byID["esc-already"])
	}

	// 其他蜂群完全不受影响
	otherRemaining, err := st.ListEscalations(ctx, "sw-other", false)
	if err != nil || len(otherRemaining) != 1 || otherRemaining[0].ID != "esc-other-swarm" {
		t.Fatalf("其他蜂群升级项不应受影响: list=%+v err=%v", otherRemaining, err)
	}

	// 参数校验
	if _, err := st.ResolveEscalationsBefore(ctx, "   ", t2); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 swarmID 调用 ResolveEscalationsBefore 期望 ErrInvalidArgument，实际: %v", err)
	}
	for _, bad := range []core.ArbiterEscalation{
		{SwarmID: "sw", TargetAgent: "w", Question: "q"},
		{ID: "e", TargetAgent: "w", Question: "q"},
		{ID: "e", SwarmID: "sw", Question: "q"},
		{ID: "e", SwarmID: "sw", TargetAgent: "w"},
	} {
		if err := st.SaveEscalation(ctx, bad); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("非法 Escalation %+v 期望 ErrInvalidArgument，实际: %v", bad, err)
		}
	}
}

func TestArbiterMigrationUpgradeFromV1AndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. 模拟仅运行过 vnext@1 迁移的历史旧库并写入 v1 数据
	v1Migrations := storageMigrations()[:1]
	projV1, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir, dbFilename),
		Migrations: v1Migrations,
	})
	if err != nil {
		t.Fatalf("创建历史 v1 数据库失败: %v", err)
	}
	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	if err := projV1.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		if _, err := tx.Exec(ctx,
			"INSERT INTO vnext_swarms (id, title, work_dir, owner_id, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
			"sw-legacy", "旧版蜂群", "/repo", "local", "active", t0.UnixNano(), t0.UnixNano(),
		); err != nil {
			return err
		}
		_, err := tx.Exec(ctx,
			"INSERT INTO vnext_messages (swarm_id, seq, sender_name, text, created_at) VALUES (?, ?, ?, ?, ?)",
			"sw-legacy", 1, "coordinator", "升级前历史消息", t0.UnixNano(),
		)
		return err
	}); err != nil {
		t.Fatalf("写入历史 v1 数据失败: %v", err)
	}
	if err := projV1.Close(); err != nil {
		t.Fatalf("关闭历史 v1 库失败: %v", err)
	}

	// 2. 使用新版 OpenSQLiteStore 无缝升级至 v2，校验旧数据零破坏且新表可用
	st, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("从 v1 升级打开 SQLiteStore 失败: %v", err)
	}
	sw, err := st.GetSwarm(ctx, "sw-legacy")
	if err != nil || sw.Title != "旧版蜂群" {
		t.Fatalf("升级后历史 Swarm 丢失或损坏: sw=%+v err=%v", sw, err)
	}
	msgs, err := st.ReadMessages(ctx, core.ReadMessagesQuery{SwarmID: "sw-legacy"})
	if err != nil || msgs.Head != 1 || len(msgs.Messages) != 1 || msgs.Messages[0].Text != "升级前历史消息" {
		t.Fatalf("升级后历史消息丢失或损坏: res=%+v err=%v", msgs, err)
	}

	if err := st.SaveArbiterRecord(ctx, core.ArbiterRecord{
		ID:          "arb-upgrade",
		SwarmID:     "sw-legacy",
		TargetAgent: "worker-1",
		Decision:    core.ArbiterDecisionNudge,
		Reason:      "轻量点拨",
		DurationMs:  320,
		CreatedAt:   t0,
	}); err != nil {
		t.Fatalf("升级后 SaveArbiterRecord 失败: %v", err)
	}
	if err := st.SaveEscalation(ctx, core.ArbiterEscalation{
		ID:          "esc-upgrade",
		SwarmID:     "sw-legacy",
		TargetAgent: "worker-1",
		EscalatedTo: "coordinator",
		Question:    "升级后待问",
		CreatedAt:   t0,
	}); err != nil {
		t.Fatalf("升级后 SaveEscalation 失败: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("关闭升级后 SQLiteStore 失败: %v", err)
	}

	// 3. 再次重启打开，验证裁决记录与升级事项完整恢复
	reopened, err := OpenSQLiteStore(ctx, dir)
	if err != nil {
		t.Fatalf("重启重开 SQLiteStore 失败: %v", err)
	}
	defer func() {
		if cerr := reopened.Close(); cerr != nil {
			t.Errorf("关闭重开 SQLiteStore 失败: %v", cerr)
		}
	}()

	recs, err := reopened.ListArbiterRecords(ctx, "sw-legacy")
	if err != nil || len(recs) != 1 || recs[0].ID != "arb-upgrade" || recs[0].DurationMs != 320 {
		t.Fatalf("重启后 ArbiterRecord 恢复异常: recs=%+v err=%v", recs, err)
	}
	escs, err := reopened.ListEscalations(ctx, "sw-legacy", false)
	if err != nil || len(escs) != 1 || escs[0].ID != "esc-upgrade" || escs[0].Resolved {
		t.Fatalf("重启后 ArbiterEscalation 恢复异常: escs=%+v err=%v", escs, err)
	}
}

func TestArbiterPersistenceConcurrentRaceSafe(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	const workers = 6
	const perWorker = 10
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("r-%d-%d", idx, i)
				if err := st.SaveArbiterRecord(ctx, core.ArbiterRecord{
					ID:          id,
					SwarmID:     "sw-race",
					TargetAgent: fmt.Sprintf("w-%d", idx),
					Decision:    core.ArbiterDecisionContinue,
					DurationMs:  int64(i + 1),
				}); err != nil {
					t.Errorf("并发 SaveArbiterRecord 失败: %v", err)
				}
				if err := st.SaveEscalation(ctx, core.ArbiterEscalation{
					ID:          "e-" + id,
					SwarmID:     "sw-race",
					TargetAgent: fmt.Sprintf("w-%d", idx),
					Question:    "并发问题 " + id,
				}); err != nil {
					t.Errorf("并发 SaveEscalation 失败: %v", err)
				}
				if _, err := st.ListArbiterRecords(ctx, "sw-race"); err != nil {
					t.Errorf("并发 ListArbiterRecords 失败: %v", err)
				}
				if _, err := st.ListEscalations(ctx, "sw-race", true); err != nil {
					t.Errorf("并发 ListEscalations 失败: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()

	recs, err := st.ListArbiterRecords(ctx, "sw-race")
	if err != nil || len(recs) != workers*perWorker {
		t.Fatalf("并发落盘 ArbiterRecord 总数不符: len=%d want=%d err=%v", len(recs), workers*perWorker, err)
	}
	resolved, err := st.ResolveEscalationsBefore(ctx, "sw-race", time.Time{})
	if err != nil || resolved != workers*perWorker {
		t.Fatalf("零值 before 批量解决并发升级事项数不符: resolved=%d want=%d err=%v", resolved, workers*perWorker, err)
	}
}

// TestResolveEscalationsByIDsSelectiveAndIdempotent 验证 P0-4 逐条消解升级项：
// 仅消解当前蜂群中匹配且未解决的指定 ID，不影响同群其他待处理项及其他蜂群，幂等且去重。
func TestResolveEscalationsByIDsSelectiveAndIdempotent(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	t0 := time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC)
	for _, e := range []core.ArbiterEscalation{
		{ID: "esc-1", SwarmID: "sw-a", TargetAgent: "w1", Question: "问题1", CreatedAt: t0},
		{ID: "esc-2", SwarmID: "sw-a", TargetAgent: "w2", Question: "问题2", CreatedAt: t0.Add(time.Second)},
		{ID: "esc-3", SwarmID: "sw-a", TargetAgent: "w3", Question: "问题3", CreatedAt: t0.Add(2 * time.Second)},
		{ID: "esc-b1", SwarmID: "sw-b", TargetAgent: "wb", Question: "群B问题", CreatedAt: t0},
	} {
		if err := st.SaveEscalation(ctx, e); err != nil {
			t.Fatalf("SaveEscalation(%s) 失败: %v", e.ID, err)
		}
	}

	// 传入重复 ID、空字符串、不存在 ID 及其他蜂群 ID，应仅消解 sw-a 的 esc-1 与 esc-3
	n, err := st.ResolveEscalationsByIDs(ctx, "sw-a", []string{" esc-1 ", "esc-1", "", "esc-3", "esc-missing", "esc-b1"})
	if err != nil || n != 2 {
		t.Fatalf("ResolveEscalationsByIDs 期望消解 2 条，实际 n=%d err=%v", n, err)
	}
	// 幂等重调返回 0
	if n2, err := st.ResolveEscalationsByIDs(ctx, "sw-a", []string{"esc-1", "esc-3"}); err != nil || n2 != 0 {
		t.Fatalf("幂等重调 ResolveEscalationsByIDs 期望返回 0，实际 n=%d err=%v", n2, err)
	}
	// 空列表返回 0 且不报错
	if n0, err := st.ResolveEscalationsByIDs(ctx, "sw-a", []string{" ", ""}); err != nil || n0 != 0 {
		t.Fatalf("空列表 ResolveEscalationsByIDs 期望返回 0，实际 n=%d err=%v", n0, err)
	}

	remA, err := st.ListEscalations(ctx, "sw-a", false)
	if err != nil || len(remA) != 1 || remA[0].ID != "esc-2" {
		t.Fatalf("sw-a 应仅保留未消解的 esc-2，实际: %+v err=%v", remA, err)
	}
	remB, err := st.ListEscalations(ctx, "sw-b", false)
	if err != nil || len(remB) != 1 || remB[0].ID != "esc-b1" {
		t.Fatalf("sw-b 的升级项绝不能被 sw-a 消解影响，实际: %+v err=%v", remB, err)
	}

	if _, err := st.ResolveEscalationsByIDs(ctx, " ", []string{"esc-2"}); !errors.Is(err, core.ErrInvalidArgument) {
		t.Fatalf("空 swarmID 期望 ErrInvalidArgument，实际: %v", err)
	}
}
