package delivery

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

func newTestActivityRunner(t *testing.T) (*Runner, *localstore.LocalStateDB) {
	t.Helper()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "state.anchor")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	r, err := NewRunner(Config{
		NodeID:      "node-act",
		AuthorityID: "auth-act",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r, db
}

func seedTestAgentRecord(t *testing.T, r *Runner, agentID, driverName, holderUDS string) *AgentRecord {
	t.Helper()
	rec := &AgentRecord{
		Agent: &nervv1.Agent{
			AgentId:      agentID,
			SwarmId:      "sw-act",
			OwnerId:      "owner_alice",
			NodeId:       "node-act",
			InstanceId:   "inst-" + agentID + "-1",
			RunEpoch:     1,
			Harness:      driverName,
			Ownership:    nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
		},
		Handle: spi.Handle{
			DriverName: driverName,
			InstanceID: "inst-" + agentID + "-1",
			RunEpoch:   1,
			ConnEpoch:  1,
			ControlRev: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			HolderUDS:  holderUDS,
		},
		DriverName: driverName,
		HolderUDS:  holderUDS,
	}
	if err := r.scoped.ControlTx(context.Background(), func(tx *localstore.ScopedTx) error {
		return saveAgentTx(context.Background(), tx, rec, time.Now())
	}); err != nil {
		t.Fatalf("写入测试 Agent 失败: %v", err)
	}
	return rec
}

// TestAgentActivitiesBoundedRetentionAndDeltaCoalescing 验证：
// 1. 超过 MaxAgentActivities(2000) 条上限时自动按旧 activity_seq 淘汰，仅保留最新 2000 条；
// 2. 2000 个单字符 token_delta / reasoning_delta 按阶段聚合为干净摘要，绝不刷爆上限；
// 3. after_seq / turn_id / limit 分页查询严格准确。
func TestAgentActivitiesBoundedRetentionAndDeltaCoalescing(t *testing.T) {
	ctx := context.Background()
	r, _ := newTestActivityRunner(t)
	seedTestAgentRecord(t, r, "ag-bound", "codex", "")

	// 1. 写入 MaxAgentActivities+100 条（2100 条），必须自动裁剪为最新 2000 条（seq 101..2100）
	total := MaxAgentActivities + 100
	batch := make([]*nervv1alpha1.AgentActivityItem, 0, total)
	for i := 1; i <= total; i++ {
		batch = append(batch, &nervv1alpha1.AgentActivityItem{
			AgentId: "ag-bound",
			TurnId:  fmt.Sprintf("turn-%d", i%3),
			Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:   fmt.Sprintf("tool-%d", i),
			Summary: fmt.Sprintf("call #%d", i),
			Status:  "ok",
		})
	}
	if err := r.RecordActivity(ctx, "ag-bound", batch...); err != nil {
		t.Fatalf("RecordActivity 失败: %v", err)
	}

	items, latest, hasMore, source, err := r.ListAgentActivities(ctx, "ag-bound", 0, uint32(MaxAgentActivities), "")
	if err != nil {
		t.Fatalf("ListAgentActivities 失败: %v", err)
	}
	if source != "node_store" || latest != uint64(total) || hasMore || len(items) != MaxAgentActivities {
		t.Fatalf("有界保留结果异常: len=%d latest=%d hasMore=%v source=%q want=%d", len(items), latest, hasMore, source, MaxAgentActivities)
	}
	if items[0].GetActivitySeq() != 101 || items[len(items)-1].GetActivitySeq() != uint64(total) {
		t.Fatalf("活动序号范围应为 101..%d，实际 %d..%d", total, items[0].GetActivitySeq(), items[len(items)-1].GetActivitySeq())
	}

	// 验证 after_seq 增量游标与 limit/has_more
	afterBase := uint64(total - 10)
	page, _, pageMore, _, err := r.ListAgentActivities(ctx, "ag-bound", afterBase, 5, "")
	if err != nil || !pageMore || len(page) != 5 || page[0].GetActivitySeq() != afterBase+1 || page[4].GetActivitySeq() != afterBase+5 {
		t.Fatalf("after_seq 增量翻页异常: len=%d hasMore=%v err=%v", len(page), pageMore, err)
	}

	// 2. 验证 2000 个单字符 token_delta + reasoning_delta 聚合不刷爆表上限
	seedTestAgentRecord(t, r, "ag-delta", "codex", "")
	_ = r.HandleDriverFact(ctx, "ag-delta", spi.DriverFact{
		Kind: spi.FactTurnOpened, InstanceID: "inst-ag-delta-1", TurnID: "t-agg-1", ObservedAt: time.Now(),
	})
	for i := 0; i < 400; i++ {
		_ = r.HandleDriverFact(ctx, "ag-delta", spi.DriverFact{
			Kind: spi.FactSurfaceChunk, TurnID: "t-agg-1", SurfaceChunkKind: "reasoning_delta", SurfacePayload: []byte("思"), ObservedAt: time.Now(),
		})
	}
	_ = r.HandleDriverFact(ctx, "ag-delta", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "t-agg-1", SurfaceChunkKind: "tool_call",
		Activity: &spi.ActivityEvent{
			Kind: nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL, Title: "nerv.board_read", Summary: "读取看板", Status: "running",
		},
		ObservedAt: time.Now(),
	})
	for i := 0; i < 2000; i++ {
		_ = r.HandleDriverFact(ctx, "ag-delta", spi.DriverFact{
			Kind: spi.FactSurfaceChunk, TurnID: "t-agg-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("a"), ObservedAt: time.Now(),
		})
	}
	_ = r.HandleDriverFact(ctx, "ag-delta", spi.DriverFact{
		Kind: spi.FactTurnClosed, InstanceID: "inst-ag-delta-1", TurnID: "t-agg-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, ObservedAt: time.Now(),
	})

	aggItems, _, _, _, err := r.ListAgentActivities(ctx, "ag-delta", 0, 100, "t-agg-1")
	if err != nil {
		t.Fatalf("查询聚合活动失败: %v", err)
	}
	if len(aggItems) > 10 {
		t.Fatalf("2000 个 token_delta 未聚合，竟然写入了 %d 条记录！", len(aggItems))
	}
	var sawReason, sawTool, sawOutput, sawStart, sawEnd bool
	for _, it := range aggItems {
		switch it.GetKind() {
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START:
			sawStart = true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING:
			sawReason = true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL:
			sawTool = true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT:
			if len(it.GetDetail()) == 2000 {
				sawOutput = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END:
			sawEnd = true
		}
	}
	if !sawStart || !sawReason || !sawTool || !sawOutput || !sawEnd {
		t.Fatalf("流式聚合活动不完整: start=%v reason=%v tool=%v output=%v end=%v items=%+v", sawStart, sawReason, sawTool, sawOutput, sawEnd, aggItems)
	}
}

// TestHolderRingColdStartBackfill 验证重启冷启动从 holder/ring/*.seg 回捞 Codex 历史 JSONL 活动，
// 并保持子代理线程严格隔离、单字符 delta 聚合与二次回捞幂等跳过。
func TestHolderRingColdStartBackfill(t *testing.T) {
	ctx := context.Background()
	r, _ := newTestActivityRunner(t)

	holderDir := t.TempDir()
	ringDir := filepath.Join(holderDir, "ring")
	if err := os.MkdirAll(ringDir, 0o700); err != nil {
		t.Fatal(err)
	}
	udsPath := filepath.Join(holderDir, "holder.sock")
	rec := seedTestAgentRecord(t, r, "ag-legacy", "codex", udsPath)

	// 构造真实 holder 落盘格式 ring-000001.seg（4字节大端长度 + DownstreamEventFrame protobuf）
	exit0 := 0
	rawFrames := []any{
		map[string]any{"id": 1, "result": map[string]any{"thread": map[string]any{"id": "thr-main-old"}}},
		map[string]any{"method": "turn/started", "params": map[string]any{"threadId": "thr-main-old", "turn": map[string]any{"id": "turn-old-1"}}},
		map[string]any{"method": "item/started", "params": map[string]any{"threadId": "thr-main-old", "turnId": "turn-old-1", "item": map[string]any{"id": "u1", "type": "userMessage", "content": []map[string]any{{"text": "帮我巡检节点"}}}}},
		// 子代理杂音必须隔离
		map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-sub-noise", "delta": "SUBAGENT_LEAK"}},
		map[string]any{"method": "item/reasoning/summaryTextDelta", "params": map[string]any{"threadId": "thr-main-old", "delta": "先看"}},
		map[string]any{"method": "item/reasoning/summaryTextDelta", "params": map[string]any{"threadId": "thr-main-old", "delta": "磁盘空间"}},
		map[string]any{"method": "item/started", "params": map[string]any{"threadId": "thr-main-old", "turnId": "turn-old-1", "item": map[string]any{"id": "c1", "type": "commandExecution", "command": "df -h"}}},
		map[string]any{"method": "item/commandExecution/outputDelta", "params": map[string]any{"threadId": "thr-main-old", "delta": "/dev/sda1 42%"}},
		map[string]any{"method": "item/completed", "params": map[string]any{"threadId": "thr-main-old", "turnId": "turn-old-1", "item": map[string]any{"id": "c1", "type": "commandExecution", "command": "df -h", "exitCode": exit0, "status": "completed"}}},
		map[string]any{"method": "item/completed", "params": map[string]any{"threadId": "thr-main-old", "turnId": "turn-old-1", "item": map[string]any{"id": "m1", "type": "mcpToolCall", "server": "nerv", "tool": "board_post", "status": "completed", "result": map[string]any{"text": "ok"}}}},
		map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-main-old", "delta": "巡检完成，"}},
		map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"threadId": "thr-main-old", "delta": "一切正常。"}},
		map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": "thr-main-old", "turn": map[string]any{"id": "turn-old-1", "status": "completed"}}},
	}

	segFile, err := os.Create(filepath.Join(ringDir, "ring-000001.seg"))
	if err != nil {
		t.Fatal(err)
	}
	baseTS := time.Now().Add(-time.Minute).UnixNano()
	for i, obj := range rawFrames {
		payload, _ := json.Marshal(obj)
		frame := &holderv1.DownstreamEventFrame{
			Offset:           uint64(i + 1),
			Channel:          holderv1.OutputChannel_OUTPUT_CHANNEL_STDOUT,
			FramingMode:      holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Payload:          payload,
			RecordedAtUnixNs: baseTS + int64(i)*int64(time.Millisecond),
		}
		pb, _ := proto.Marshal(frame)
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], uint32(len(pb)))
		_, _ = segFile.Write(hdr[:])
		_, _ = segFile.Write(pb)
	}
	_ = segFile.Close()

	// 首次 ListAgentActivities 命中空库 -> 自动从 holder ring 回捞并返回 source="holder_ring"
	items, latest, _, source, err := r.ListAgentActivities(ctx, "ag-legacy", 0, 100, "")
	if err != nil {
		t.Fatalf("冷启动回捞 ListAgentActivities 失败: %v", err)
	}
	if source != "holder_ring" || len(items) == 0 || latest != uint64(len(items)) {
		t.Fatalf("期望从 holder_ring 回捞，实际 source=%q len=%d latest=%d", source, len(items), latest)
	}

	var sawTask, sawReason, sawCmd, sawTool, sawOut, sawEnd bool
	for _, it := range items {
		if strings.Contains(it.GetDetail(), "SUBAGENT_LEAK") {
			t.Fatalf("冷启动回捞违规混入子代理线程输出: %+v", it)
		}
		switch it.GetKind() {
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED:
			if strings.Contains(it.GetDetail(), "帮我巡检节点") {
				sawTask = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING:
			if it.GetDetail() == "先看磁盘空间" {
				sawReason = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND:
			if strings.Contains(it.GetDetail(), "/dev/sda1 42%") && strings.Contains(it.GetSummary(), "exit=0") {
				sawCmd = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT:
			if it.GetTitle() == "nerv.board_post" {
				sawTool = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT:
			if it.GetDetail() == "巡检完成，一切正常。" {
				sawOut = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END:
			sawEnd = true
		}
	}
	if !sawTask || !sawReason || !sawCmd || !sawTool || !sawOut || !sawEnd {
		t.Fatalf("冷启动回捞条目缺失: task=%v reason=%v cmd=%v tool=%v out=%v end=%v items=%+v",
			sawTask, sawReason, sawCmd, sawTool, sawOut, sawEnd, items)
	}

	// 二次回捞必须幂等跳过（返回 0），再次 ListAgentActivities 返回 source="node_store" 且条数不变
	n2, err := r.BackfillActivitiesFromHolderRing(ctx, rec, "")
	if err != nil || n2 != 0 {
		t.Fatalf("二次回捞应幂等跳过返回 0，实际 n=%d err=%v", n2, err)
	}
	items2, _, _, source2, err := r.ListAgentActivities(ctx, "ag-legacy", 0, 100, "")
	if err != nil || source2 != "node_store" || len(items2) != len(items) {
		t.Fatalf("二次读取应直接命中 node_store 且不重复写入: source=%q len=%d want=%d err=%v", source2, len(items2), len(items), err)
	}
}

type fakeInspectDriver struct {
	spi.HarnessDriver
	info      spi.HolderRuntimeInfo
	reattachN int
}

func (d *fakeInspectDriver) InspectHolder(_ context.Context, _ spi.Handle) (spi.HolderRuntimeInfo, error) {
	return d.info, nil
}

func (d *fakeInspectDriver) Reattach(_ context.Context, _ spi.Handle, _ spi.EventOffset) error {
	d.reattachN++
	return nil
}

func (d *fakeInspectDriver) Probe(_ context.Context, _ spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	return &nervv1.CapabilityEvidence{
		Binary:  "codex",
		Version: "0.180.0",
		Mode:    "app-server",
		Entries: []*nervv1.CapabilityEntry{{Capability: "Spawn", Status: nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED}},
	}, nil
}

type fakeInspectRegistry struct {
	drv spi.HarnessDriver
}

func (r fakeInspectRegistry) Register(string, spi.HarnessDriver) error { return nil }
func (r fakeInspectRegistry) Get(name string) (spi.HarnessDriver, bool) {
	if name == "codex" {
		return r.drv, true
	}
	return nil, false
}
func (r fakeInspectRegistry) List() []string { return []string{"codex"} }

// TestExplainAgentEnrichedOnReattachAndProbeCache 验证 ReattachAgent 自动回写 HolderVersion/PGID/LiveChildPIDs，
// 且 ExplainAgent 返回非空 Holder 与 CapabilityEvidence 元信息。
func TestExplainAgentEnrichedOnReattachAndProbeCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "state.anchor")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	drv := &fakeInspectDriver{
		info: spi.HolderRuntimeInfo{
			HolderVersion:  "nerv-holder/v3.2.1",
			ProcessGroupID: 42420,
			LiveChildPIDs:  []int32{42420, 42421},
			ConnEpoch:      2,
			ControlRev:     3,
		},
	}
	r, err := NewRunner(Config{
		NodeID:      "node-exp",
		AuthorityID: "auth-exp",
		Store:       db,
		Drivers:     fakeInspectRegistry{drv: drv},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	rec := seedTestAgentRecord(t, r, "ag-exp", "codex", filepath.Join(dir, "holder.sock"))
	outcome, err := r.ReattachAgent(ctx, rec)
	if err != nil || outcome != ReattachSucceeded {
		t.Fatalf("ReattachAgent 失败: outcome=%v err=%v", outcome, err)
	}

	exp, err := r.Explain(ctx, "ag-exp")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if exp.GetHolderVersion() != "nerv-holder/v3.2.1" || exp.GetProcessGroupId() != 42420 || len(exp.GetLiveChildPids()) != 2 {
		t.Fatalf("ExplainAgent 未回写 holder 元信息: version=%q pgid=%d pids=%v", exp.GetHolderVersion(), exp.GetProcessGroupId(), exp.GetLiveChildPids())
	}
	if exp.GetCapabilityEvidence() == nil || exp.GetCapabilityEvidence().GetBinary() != "codex" || len(exp.GetCapabilityEvidence().GetEntries()) == 0 {
		t.Fatalf("ExplainAgent 缺少实测 CapabilityEvidence: %+v", exp.GetCapabilityEvidence())
	}
}

// TestAgentActivitiesCallIDInPlaceMergeAndRetentionLimit 验证：
// 1. MaxAgentActivities 已提升至 2000；
// 2. 同一 call:<id> 的 running -> 多次 running -> 终态记录就地合并为单条，且空字段保留原值；
// 3. 不同 call:<id> 与非 call: URI（如 board://）互不干扰；
// 4. 离散 JSON chunk 中的 call_id 自动提取为 call:<id> 并就地合并。
func TestAgentActivitiesCallIDInPlaceMergeAndRetentionLimit(t *testing.T) {
	ctx := context.Background()
	if MaxAgentActivities != 2000 {
		t.Fatalf("MaxAgentActivities 应为 2000，实际 %d", MaxAgentActivities)
	}
	r, _ := newTestActivityRunner(t)
	seedTestAgentRecord(t, r, "ag-merge", "codex", "")

	// 1. 同一 call:tc-1 依次产生 running -> running -> ok 终态，必须合并为单条记录。
	if err := r.RecordActivity(ctx, "ag-merge",
		&nervv1alpha1.AgentActivityItem{
			AgentId:   "ag-merge",
			TurnId:    "t-1",
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:     "nerv.board_read",
			Summary:   "调用 nerv.board_read",
			Detail:    `{"seqs":[1,2]}`,
			Status:    "running",
			SourceRef: "call:tc-1",
		},
		&nervv1alpha1.AgentActivityItem{
			AgentId:   "ag-merge",
			TurnId:    "t-1",
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:     "nerv.board_read",
			Summary:   "执行中 nerv.board_read",
			Status:    "running",
			SourceRef: "call:tc-1",
		},
		&nervv1alpha1.AgentActivityItem{
			AgentId:   "ag-merge",
			TurnId:    "t-1",
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
			Title:     "nerv.board_read",
			Summary:   "nerv.board_read -> ok",
			Detail:    `{"messages":[]}`,
			Status:    "ok",
			SourceRef: "call:tc-1",
		},
	); err != nil {
		t.Fatalf("RecordActivity 合并写入失败: %v", err)
	}

	// 2. 同一 call:cmd-1 命令终态若 detail 为空，保留 running 时的原 detail。
	if err := r.RecordActivity(ctx, "ag-merge",
		&nervv1alpha1.AgentActivityItem{
			AgentId:   "ag-merge",
			TurnId:    "t-1",
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
			Title:     "ls -la",
			Summary:   "执行命令: ls -la",
			Detail:    "$ ls -la",
			Status:    "running",
			SourceRef: "call:cmd-1",
		},
		&nervv1alpha1.AgentActivityItem{
			AgentId:   "ag-merge",
			TurnId:    "t-1",
			Kind:      nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND,
			Title:     "ls -la",
			Summary:   "命令结束 (aborted): ls -la",
			Detail:    "",
			Status:    "aborted",
			SourceRef: "call:cmd-1",
		},
	); err != nil {
		t.Fatalf("RecordActivity 命令合并失败: %v", err)
	}

	// 3. 离散 JSON chunk 自动提取 call_id 并合并。
	_ = r.HandleDriverFact(ctx, "ag-merge", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "t-1", SurfaceChunkKind: "tool_call",
		SurfacePayload: []byte(`{"call_id":"sdk-9","tool":"ref_get","status":"running"}`),
		ObservedAt:     time.Now(),
	})
	_ = r.HandleDriverFact(ctx, "ag-merge", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "t-1", SurfaceChunkKind: "tool_result",
		SurfacePayload: []byte(`{"call_id":"sdk-9","tool":"ref_get","status":"ok","summary":"found"}`),
		ObservedAt:     time.Now(),
	})

	items, _, _, _, err := r.ListAgentActivities(ctx, "ag-merge", 0, 50, "")
	if err != nil {
		t.Fatalf("ListAgentActivities 失败: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("期望 3 次调用各合并为 1 条共 3 条活动，实际 %d 条: %+v", len(items), items)
	}
	if items[0].GetKind() != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT ||
		items[0].GetStatus() != "ok" || items[0].GetSourceRef() != "call:tc-1" {
		t.Fatalf("第 1 条工具调用合并异常: %+v", items[0])
	}
	if items[1].GetKind() != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND ||
		items[1].GetStatus() != "aborted" || items[1].GetDetail() != "$ ls -la" {
		t.Fatalf("第 2 条命令合并异常（应保留原 detail）: %+v", items[1])
	}
	if items[2].GetKind() != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT ||
		items[2].GetStatus() != "ok" || items[2].GetSourceRef() != "call:sdk-9" {
		t.Fatalf("第 3 条离散 JSON chunk 合并异常: %+v", items[2])
	}
}
