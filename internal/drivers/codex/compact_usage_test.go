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

	facts := drainCodexFacts(t, stream, 9)

	if facts[0].Kind != spi.FactTurnOpened || facts[0].TurnID != "turn-1" {
		t.Fatalf("f[0] 应为 turn-1 TurnOpened，实际: %+v", facts[0])
	}
	if facts[1].Kind != spi.FactSurfaceChunk || facts[1].SurfaceChunkKind != "token_delta" || facts[1].InputTokens != 0 {
		t.Fatalf("f[1] 应为纯文本 token_delta 且不携带用量，实际: %+v", facts[1])
	}
	if facts[2].Kind != spi.DriverFactUsage || facts[2].TurnID != "turn-1" ||
		facts[2].InputTokens != 45000 || facts[2].OutputTokens != 1200 || facts[2].ContextWindow != 200000 {
		t.Fatalf("f[2] 应优先采用 last 用量与 modelContextWindow，实际: %+v", facts[2])
	}
	if facts[3].Kind != spi.DriverFactUsage || facts[3].TurnID != "turn-1" ||
		facts[3].InputTokens != 64000 || facts[3].OutputTokens != 1500 || facts[3].ContextWindow != 0 {
		t.Fatalf("f[3] last 全零时应回退 total 且 null 窗口保持 0，实际: %+v", facts[3])
	}
	if facts[4].Kind != spi.DriverFactContextCompacted || facts[4].TurnID != "turn-1" || facts[4].CompactCount != 1 {
		t.Fatalf("f[4] thread/compacted 解析不符合预期: %+v", facts[4])
	}
	if facts[5].Kind != spi.FactTurnClosed || facts[5].TurnID != "turn-1" || facts[5].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("f[5] 应为 turn-1 TurnClosed，实际: %+v", facts[5])
	}
	if facts[6].Kind != spi.FactTurnOpened || facts[6].TurnID != "turn-2" {
		t.Fatalf("f[6] 应为 turn-2 TurnOpened，实际: %+v", facts[6])
	}
	if facts[7].Kind != spi.DriverFactContextCompacted || facts[7].TurnID != "turn-2" || facts[7].CompactCount != 2 {
		t.Fatalf("f[7] item/completed(contextCompaction) 解析不符合预期: %+v", facts[7])
	}
	if facts[8].Kind != spi.FactTurnClosed || facts[8].TurnID != "turn-2" {
		t.Fatalf("f[8] 应为 turn-2 TurnClosed，实际: %+v", facts[8])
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
	if facts[0].Kind != spi.DriverFactUsage || facts[0].TurnID != "t-snake-1" ||
		facts[0].InputTokens != 12000 || facts[0].OutputTokens != 350 || facts[0].ContextWindow != 128000 {
		t.Fatalf("蛇形 token_usage 解析失败: %+v", facts[0])
	}
}
