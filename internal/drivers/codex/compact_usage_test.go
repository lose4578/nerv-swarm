package codex

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func newTestCodexSession(threadID string) *codexSession {
	return &codexSession{
		instanceID:  "inst-codex-cu",
		runEpoch:    1,
		connEpoch:   1,
		threadID:    threadID,
		openedTurns: make(map[spi.TurnID]bool),
		pending:     make(map[string]*pendingApproval),
		facts:       shared.NewFactBroadcaster(),
	}
}

func pushCodexFrame(t *testing.T, sess *codexSession, offset uint64, obj any) {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("序列化 Codex 测试帧失败: %v", err)
	}
	sess.handleDownstreamFrame(&holderv1.DownstreamEventFrame{Offset: offset, Payload: raw})
}

func drainCodexFacts(t *testing.T, stream spi.DriverFactsStream, count int) []spi.DriverFact {
	t.Helper()
	out := make([]spi.DriverFact, 0, count)
	deadline := time.After(2 * time.Second)
	for len(out) < count {
		select {
		case f, ok := <-stream.Events():
			if !ok {
				t.Fatalf("事件流提前关闭，期望 %d 条，仅收到 %d 条: %+v", count, len(out), out)
			}
			out = append(out, f)
		case <-deadline:
			t.Fatalf("等待 Codex 事实超时，期望 %d 条，仅收到 %d 条: %+v", count, len(out), out)
		}
	}
	select {
	case extra := <-stream.Events():
		t.Fatalf("收到预期之外的多余事实: %+v", extra)
	case <-time.After(30 * time.Millisecond):
	}
	return out
}

// TestCodexCompactAndTokenUsageExtraction 验证 Codex thread/compacted、item/completed(contextCompaction)
// 与 thread/tokenUsage/updated（last 优先、total 回退、modelContextWindow）解析，且绝不误将 token_delta 当作 Token 用量。
func TestCodexCompactAndTokenUsageExtraction(t *testing.T) {
	sess := newTestCodexSession("thr-main")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	// Turn 1
	pushCodexFrame(t, sess, 1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-1"}},
	})
	// 文本增量绝不发射 DriverFactUsage
	pushCodexFrame(t, sess, 2, map[string]any{
		"method": "item/agentMessage/delta",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1", "delta": "处理完成"},
	})
	// thread/tokenUsage/updated：同时存在 last 与 total 时优先采用 last（实时上下文占用），不重复叠加 cachedInputTokens
	pushCodexFrame(t, sess, 3, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-main",
			"turnId":   "turn-1",
			"tokenUsage": map[string]any{
				"last": map[string]any{
					"inputTokens":           45000,
					"cachedInputTokens":     30000,
					"outputTokens":          1200,
					"reasoningOutputTokens": 400,
					"totalTokens":           46200,
				},
				"total": map[string]any{
					"inputTokens":           180000,
					"cachedInputTokens":     120000,
					"outputTokens":          8000,
					"reasoningOutputTokens": 2000,
					"totalTokens":           188000,
				},
				"modelContextWindow": 200000,
			},
		},
	})
	// last 全零且 modelContextWindow 为 null 时，回退 total 且 ContextWindow 保持 0
	pushCodexFrame(t, sess, 4, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-main",
			"turnId":   "turn-1",
			"tokenUsage": map[string]any{
				"last": map[string]any{
					"inputTokens":  0,
					"outputTokens": 0,
				},
				"total": map[string]any{
					"inputTokens":  64000,
					"outputTokens": 1500,
				},
				"modelContextWindow": nil,
			},
		},
	})
	// 旧版 thread/compacted 触发第 1 次压缩
	pushCodexFrame(t, sess, 5, map[string]any{
		"method": "thread/compacted",
		"params": map[string]any{"threadId": "thr-main", "turnId": "turn-1"},
	})
	pushCodexFrame(t, sess, 6, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-1", "status": "completed"}},
	})

	// Turn 2：新版 item/completed(type=="contextCompaction") 触发第 2 次压缩
	pushCodexFrame(t, sess, 7, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-2"}},
	})
	pushCodexFrame(t, sess, 8, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thr-main",
			"turnId":   "turn-2",
			"item": map[string]any{
				"id":   "cmp-item-1",
				"type": "contextCompaction",
			},
		},
	})
	pushCodexFrame(t, sess, 9, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-2", "status": "completed"}},
	})

	facts := drainCodexFacts(t, stream, 11)

	if facts[0].Kind != spi.FactTurnOpened || facts[0].TurnID != "turn-1" {
		t.Fatalf("f[0] 应为 turn-1 TurnOpened，实际: %+v", facts[0])
	}
	if facts[1].Kind != spi.FactSurfaceChunk || facts[1].SurfaceChunkKind != "token_delta" || facts[1].InputTokens != 0 {
		t.Fatalf("f[1] 应为纯文本 token_delta 且不携带用量，实际: %+v", facts[1])
	}
	if facts[2].Kind != spi.DriverFactUsage || facts[2].UsageScope != spi.UsageScopeContextSnapshot || facts[2].TurnID != "turn-1" ||
		facts[2].InputTokens != 45000 || facts[2].OutputTokens != 1200 || facts[2].ContextWindow != 200000 {
		t.Fatalf("f[2] 应优先采用 last 用量与 modelContextWindow 作为 context_snapshot，实际: %+v", facts[2])
	}
	if facts[3].Kind != spi.DriverFactUsage || facts[3].UsageScope != spi.UsageScopeTurnTotal || facts[3].TurnID != "turn-1" ||
		facts[3].BillableInputTokens != 60000 || facts[3].CacheReadTokens != 120000 || facts[3].BillableOutputTokens != 8000 || facts[3].CostUSD != nil {
		t.Fatalf("f[3] 应从 usage.Total 拆分出 turn_total 计费事实，实际: %+v", facts[3])
	}
	if facts[4].Kind != spi.DriverFactUsage || facts[4].UsageScope != spi.UsageScopeContextSnapshot || facts[4].TurnID != "turn-1" ||
		facts[4].InputTokens != 64000 || facts[4].OutputTokens != 1500 || facts[4].ContextWindow != 0 {
		t.Fatalf("f[4] last 全零时应回退 total 且 null 窗口保持 0，实际: %+v", facts[4])
	}
	if facts[5].Kind != spi.DriverFactUsage || facts[5].UsageScope != spi.UsageScopeTurnTotal || facts[5].TurnID != "turn-1" ||
		facts[5].BillableInputTokens != 64000 || facts[5].BillableOutputTokens != 1500 {
		t.Fatalf("f[5] total 重置后应输出修正后的 turn_total，实际: %+v", facts[5])
	}
	if facts[6].Kind != spi.DriverFactContextCompacted || facts[6].TurnID != "turn-1" || facts[6].CompactCount != 1 {
		t.Fatalf("f[6] thread/compacted 解析不符合预期: %+v", facts[6])
	}
	if facts[7].Kind != spi.FactTurnClosed || facts[7].TurnID != "turn-1" || facts[7].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("f[7] 应为 turn-1 TurnClosed，实际: %+v", facts[7])
	}
	if facts[8].Kind != spi.FactTurnOpened || facts[8].TurnID != "turn-2" {
		t.Fatalf("f[8] 应为 turn-2 TurnOpened，实际: %+v", facts[8])
	}
	if facts[9].Kind != spi.DriverFactContextCompacted || facts[9].TurnID != "turn-2" || facts[9].CompactCount != 2 {
		t.Fatalf("f[9] item/completed(contextCompaction) 解析不符合预期: %+v", facts[9])
	}
	if facts[10].Kind != spi.FactTurnClosed || facts[10].TurnID != "turn-2" {
		t.Fatalf("f[10] 应为 turn-2 TurnClosed，实际: %+v", facts[10])
	}
}

// TestCodexDualCompactNotificationDeduplication 验证同一回合同时到达新版 item/completed(contextCompaction)
// 与弃用通知 thread/compacted 时按对称配对去重，避免单次压缩被误计为两次。
func TestCodexDualCompactNotificationDeduplication(t *testing.T) {
	sess := newTestCodexSession("thr-dup")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	pushCodexFrame(t, sess, 1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-dup", "turn": map[string]any{"id": "t-dup-1"}},
	})
	// 先 item/completed 后 thread/compacted：仅计 1 次
	pushCodexFrame(t, sess, 2, map[string]any{
		"method": "item/completed",
		"params": map[string]any{"threadId": "thr-dup", "turnId": "t-dup-1", "item": map[string]any{"id": "c1", "type": "contextCompaction"}},
	})
	pushCodexFrame(t, sess, 3, map[string]any{
		"method": "thread/compacted",
		"params": map[string]any{"threadId": "thr-dup", "turnId": "t-dup-1"},
	})
	// 同一回合第 2 次压缩（先 thread/compacted 后 item/completed）：仅再计 1 次，累计为 2
	pushCodexFrame(t, sess, 4, map[string]any{
		"method": "thread/compacted",
		"params": map[string]any{"threadId": "thr-dup", "turnId": "t-dup-1"},
	})
	pushCodexFrame(t, sess, 5, map[string]any{
		"method": "item/completed",
		"params": map[string]any{"threadId": "thr-dup", "turnId": "t-dup-1", "item": map[string]any{"id": "c2", "type": "contextCompaction"}},
	})
	pushCodexFrame(t, sess, 6, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-dup", "turn": map[string]any{"id": "t-dup-1", "status": "completed"}},
	})

	facts := drainCodexFacts(t, stream, 4)
	if facts[1].Kind != spi.DriverFactContextCompacted || facts[1].CompactCount != 1 {
		t.Fatalf("第 1 次双通知去重后应为 CompactCount=1，实际: %+v", facts[1])
	}
	if facts[2].Kind != spi.DriverFactContextCompacted || facts[2].CompactCount != 2 {
		t.Fatalf("第 2 次双通知去重后应为 CompactCount=2，实际: %+v", facts[2])
	}
	if facts[3].Kind != spi.FactTurnClosed {
		t.Fatalf("最后一条应为 FactTurnClosed，实际: %+v", facts[3])
	}
}

// TestCodexSubagentCompactAndUsageIsolated 验证子代理线程的压缩与用量通知绝不污染主线程。
func TestCodexSubagentCompactAndUsageIsolated(t *testing.T) {
	sess := newTestCodexSession("thr-main")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	pushCodexFrame(t, sess, 1, map[string]any{
		"method": "thread/compacted",
		"params": map[string]any{"threadId": "thr-subagent", "turnId": "turn-sub"},
	})
	pushCodexFrame(t, sess, 2, map[string]any{
		"method": "item/completed",
		"params": map[string]any{"threadId": "thr-subagent", "turnId": "turn-sub", "item": map[string]any{"id": "sub-c", "type": "contextCompaction"}},
	})
	pushCodexFrame(t, sess, 3, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-subagent",
			"turnId":   "turn-sub",
			"tokenUsage": map[string]any{
				"last":               map[string]any{"inputTokens": 99000, "outputTokens": 500},
				"modelContextWindow": 100000,
			},
		},
	})
	pushCodexFrame(t, sess, 4, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-main", "turn": map[string]any{"id": "turn-main-1", "status": "completed"}},
	})

	facts := drainCodexFacts(t, stream, 1)
	if facts[0].Kind != spi.FactTurnClosed || facts[0].TurnID != "turn-main-1" {
		t.Fatalf("子代理压缩与用量必须完全隔离，应仅收到主线程 FactTurnClosed，实际: %+v", facts[0])
	}
}

// TestCodexTokenUsageSnakeCaseAndInvalidPayloads 验证蛇形字段兼容及空/负数用量静默忽略。
func TestCodexTokenUsageSnakeCaseAndInvalidPayloads(t *testing.T) {
	sess := newTestCodexSession("thr-snake")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	// 全零与负数必须忽略
	pushCodexFrame(t, sess, 1, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-snake",
			"tokenUsage": map[string]any{
				"last":  map[string]any{"inputTokens": 0, "outputTokens": 0},
				"total": map[string]any{"inputTokens": 0, "outputTokens": 0},
			},
		},
	})
	pushCodexFrame(t, sess, 2, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-snake",
			"tokenUsage": map[string]any{
				"last": map[string]any{"inputTokens": -1, "outputTokens": 10},
			},
		},
	})
	// 蛇形字段正常解析
	pushCodexFrame(t, sess, 3, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"thread_id": "thr-snake",
			"turn_id":   "t-snake-1",
			"token_usage": map[string]any{
				"last":                 map[string]any{"input_tokens": 12000, "output_tokens": 350},
				"model_context_window": 128000,
			},
		},
	})

	facts := drainCodexFacts(t, stream, 1)
	if facts[0].Kind != spi.DriverFactUsage || facts[0].UsageScope != spi.UsageScopeContextSnapshot || facts[0].TurnID != "t-snake-1" ||
		facts[0].InputTokens != 12000 || facts[0].OutputTokens != 350 || facts[0].ContextWindow != 128000 {
		t.Fatalf("蛇形 token_usage 解析失败: %+v", facts[0])
	}
}

// TestCodexDualScopeTurnTotalDeltaNoDoubleCounting 验证 Codex 拆离 usage.Last 与 usage.Total：
// 1. 单回合内多步更新保持同一 turn 基线（下游按 TurnID 覆盖无双计）；
// 2. 跨回合切换到新 turn 时，以旧回合最终 total 为基线计算增量，两回合汇总精确等于线程累计 total，绝无双计。
func TestCodexDualScopeTurnTotalDeltaNoDoubleCounting(t *testing.T) {
	sess := newTestCodexSession("thr-bill")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	// Turn 1 Step 1
	pushCodexFrame(t, sess, 1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-1"}},
	})
	pushCodexFrame(t, sess, 2, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-bill",
			"turnId":   "t-1",
			"tokenUsage": map[string]any{
				"last":               map[string]any{"inputTokens": 10000, "cachedInputTokens": 6000, "outputTokens": 200},
				"total":              map[string]any{"inputTokens": 10000, "cachedInputTokens": 6000, "outputTokens": 200},
				"modelContextWindow": 200000,
			},
		},
	})
	// Turn 1 Step 2（同回合内二次模型调用，total 累加到 25000）
	pushCodexFrame(t, sess, 3, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-bill",
			"turnId":   "t-1",
			"tokenUsage": map[string]any{
				"last":               map[string]any{"inputTokens": 15000, "cachedInputTokens": 11000, "outputTokens": 300},
				"total":              map[string]any{"inputTokens": 25000, "cachedInputTokens": 17000, "outputTokens": 500},
				"modelContextWindow": 200000,
			},
		},
	})
	pushCodexFrame(t, sess, 4, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-1", "status": "completed"}},
	})

	// Turn 2 Step 1（消耗后以 status="failed" 失败结束：本回合净增 20000 输入、15000 缓存读、400 输出）
	pushCodexFrame(t, sess, 5, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-2"}},
	})
	pushCodexFrame(t, sess, 6, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-bill",
			"turnId":   "t-2",
			"tokenUsage": map[string]any{
				"last":               map[string]any{"inputTokens": 20000, "cachedInputTokens": 15000, "outputTokens": 400},
				"total":              map[string]any{"inputTokens": 45000, "cachedInputTokens": 32000, "outputTokens": 900},
				"modelContextWindow": 200000,
			},
		},
	})
	pushCodexFrame(t, sess, 7, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-2", "status": "failed", "error": "upstream rate limit"}},
	})

	// Turn 3 Step 1（失败回合后的后续正常回合：total=55000，本回合净增 10000 输入、7000 缓存读、250 输出，无双计/无负值）
	pushCodexFrame(t, sess, 8, map[string]any{
		"method": "turn/started",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-3"}},
	})
	pushCodexFrame(t, sess, 9, map[string]any{
		"method": "thread/tokenUsage/updated",
		"params": map[string]any{
			"threadId": "thr-bill",
			"turnId":   "t-3",
			"tokenUsage": map[string]any{
				"last":               map[string]any{"inputTokens": 10000, "cachedInputTokens": 7000, "outputTokens": 250},
				"total":              map[string]any{"inputTokens": 55000, "cachedInputTokens": 39000, "outputTokens": 1150},
				"modelContextWindow": 200000,
			},
		},
	})
	pushCodexFrame(t, sess, 10, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{"threadId": "thr-bill", "turn": map[string]any{"id": "t-3", "status": "completed"}},
	})

	facts := drainCodexFacts(t, stream, 14)
	latestTurnTotal := make(map[spi.TurnID]spi.DriverFact)
	var snapshots []spi.DriverFact
	var sawT2Failed bool
	for _, f := range facts {
		if f.Kind == spi.FactTurnClosed && f.TurnID == "t-2" && f.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED {
			sawT2Failed = true
		}
		if f.Kind != spi.DriverFactUsage {
			continue
		}
		switch f.UsageScope {
		case spi.UsageScopeContextSnapshot:
			snapshots = append(snapshots, f)
		case spi.UsageScopeTurnTotal:
			latestTurnTotal[f.TurnID] = f
		default:
			t.Fatalf("未知 UsageScope: %+v", f)
		}
	}
	if !sawT2Failed {
		t.Fatal("未观测到 t-2 的失败 TurnClosed(CRASHED)")
	}
	if len(snapshots) != 4 || snapshots[0].InputTokens != 10000 || snapshots[1].InputTokens != 15000 || snapshots[2].InputTokens != 20000 || snapshots[3].InputTokens != 10000 {
		t.Fatalf("context_snapshot 应严格取 usage.Last，实际: %+v", snapshots)
	}
	t1 := latestTurnTotal["t-1"]
	t2 := latestTurnTotal["t-2"]
	t3 := latestTurnTotal["t-3"]
	if t1.BillableInputTokens != 8000 || t1.CacheReadTokens != 17000 || t1.BillableOutputTokens != 500 || t1.CostUSD != nil {
		t.Fatalf("t-1 最终 turn_total 不符: %+v", t1)
	}
	if t2.BillableInputTokens != 5000 || t2.CacheReadTokens != 15000 || t2.BillableOutputTokens != 400 || t2.CostUSD != nil {
		t.Fatalf("t-2 失败回合增量 turn_total 不符: %+v", t2)
	}
	if t3.BillableInputTokens != 3000 || t3.CacheReadTokens != 7000 || t3.BillableOutputTokens != 250 || t3.CostUSD != nil {
		t.Fatalf("t-3 续接回合增量 turn_total 不符: %+v", t3)
	}
	// 三回合（含失败回合）合并总和必须严格等于线程最终 total（55000 = 16000 非缓存 + 39000 缓存读，1150 输出）
	sumBillableIn := t1.BillableInputTokens + t2.BillableInputTokens + t3.BillableInputTokens
	sumCacheRead := t1.CacheReadTokens + t2.CacheReadTokens + t3.CacheReadTokens
	sumOut := t1.BillableOutputTokens + t2.BillableOutputTokens + t3.BillableOutputTokens
	if sumBillableIn != 16000 || sumCacheRead != 39000 || sumOut != 1150 {
		t.Fatalf("跨回合汇总（含失败回合）发生双计或漏计: billableIn=%d cacheRead=%d out=%d", sumBillableIn, sumCacheRead, sumOut)
	}
}
