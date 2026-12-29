package claude

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

func newTestClaudeSession(activeTurn spi.TurnID) *claudeSession {
	return &claudeSession{
		instanceID:   "inst-claude-cu",
		runEpoch:     1,
		connEpoch:    1,
		sessionID:    "sess-cu-1",
		activeTurnID: activeTurn,
		initCh:       make(chan initOutcome, 1),
		ctrlWaiters:  make(map[string]chan controlResponseBody),
		pending:      make(map[string]*pendingPermission),
		facts:        shared.NewFactBroadcaster(),
	}
}

func pushClaudeFrame(t *testing.T, sess *claudeSession, offset uint64, obj any) {
	t.Helper()
	raw, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("序列化 Claude 测试帧失败: %v", err)
	}
	sess.handleDownstreamFrame(&holderv1.DownstreamEventFrame{Offset: offset, Payload: raw})
}

func drainClaudeFacts(t *testing.T, stream spi.DriverFactsStream, count int) []spi.DriverFact {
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
			t.Fatalf("等待 Claude 事实超时，期望 %d 条，仅收到 %d 条: %+v", count, len(out), out)
		}
	}
	select {
	case extra := <-stream.Events():
		t.Fatalf("收到预期之外的多余事实: %+v", extra)
	case <-time.After(30 * time.Millisecond):
	}
	return out
}

// TestClaudeCompactBoundaryAndUsageExtraction 验证 Claude stream-json 原生 compact_boundary、
// assistant.message.usage 与 result.usage/modelUsage 精确解析，且绝不把 token_delta 误判为用量。
func TestClaudeCompactBoundaryAndUsageExtraction(t *testing.T) {
	sess := newTestClaudeSession("turn-1")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	// 1. system/init 记录主模型但不发射额外事实
	pushClaudeFrame(t, sess, 1, map[string]any{
		"type":       "system",
		"subtype":    "init",
		"session_id": "sess-cu-1",
		"model":      "claude-sonnet-4-6",
	})

	// 2. stream_event 文本增量仅发 token_delta，绝不伪造 DriverFactUsage
	pushClaudeFrame(t, sess, 2, map[string]any{
		"type": "stream_event",
		"event": map[string]any{
			"type":  "content_block_delta",
			"delta": map[string]any{"type": "text_delta", "text": "正在分析"},
		},
	})

	// 3. assistant.message.usage 在未观测到 modelUsage 前，ContextWindow 必须诚实为 0
	pushClaudeFrame(t, sess, 3, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"model":   "claude-sonnet-4-6",
			"content": []map[string]any{{"type": "text", "text": "正在分析"}},
			"usage": map[string]any{
				"input_tokens":                120,
				"cache_creation_input_tokens": 880,
				"cache_read_input_tokens":     19000,
				"output_tokens":               240,
			},
		},
	})

	// 4. system/compact_boundary 触发第 1 次压缩事实
	pushClaudeFrame(t, sess, 4, map[string]any{
		"type":       "system",
		"subtype":    "compact_boundary",
		"session_id": "sess-cu-1",
		"compact_metadata": map[string]any{
			"trigger":    "auto",
			"pre_tokens": 165000,
		},
	})

	// 5. result 同时携带 usage 与多模型 modelUsage：主模型优先取 claude-sonnet-4-6 的 contextWindow=200000
	pushClaudeFrame(t, sess, 5, map[string]any{
		"type":       "result",
		"subtype":    "success",
		"is_error":   false,
		"session_id": "sess-cu-1",
		"result":     "完成",
		"usage": map[string]any{
			"input_tokens":                4,
			"cache_creation_input_tokens": 100,
			"cache_read_input_tokens":     23422,
			"output_tokens":               13,
		},
		"modelUsage": map[string]any{
			"claude-haiku-5-5": map[string]any{
				"inputTokens":   10,
				"outputTokens":  5,
				"contextWindow": 1000000,
			},
			"claude-sonnet-4-6": map[string]any{
				"inputTokens":          4,
				"cacheReadInputTokens": 23422,
				"outputTokens":         13,
				"contextWindow":        200000,
			},
		},
	})

	// 6. 开启第 2 回合：验证第 2 次 compact_boundary 累计为 2，且后续同模型 assistant 复用已实测的 contextWindow，未见模型仍为 0
	sess.stateMu.Lock()
	sess.activeTurnID = "turn-2"
	sess.stateMu.Unlock()

	pushClaudeFrame(t, sess, 6, map[string]any{
		"type":       "system",
		"subtype":    "compact_boundary",
		"session_id": "sess-cu-1",
	})
	pushClaudeFrame(t, sess, 7, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"model": "claude-sonnet-4-6",
			"usage": map[string]any{
				"input_tokens":                500,
				"cache_creation_input_tokens": 500,
				"cache_read_input_tokens":     49000,
				"output_tokens":               300,
			},
		},
	})
	pushClaudeFrame(t, sess, 8, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"model": "claude-opus-unseen",
			"usage": map[string]any{
				"input_tokens":  1000,
				"output_tokens": 50,
			},
		},
	})

	facts := drainClaudeFacts(t, stream, 8)

	// f[0]: token_delta
	if facts[0].Kind != spi.FactSurfaceChunk || facts[0].SurfaceChunkKind != "token_delta" || facts[0].InputTokens != 0 || facts[0].ContextWindow != 0 {
		t.Fatalf("f[0] 应为纯文本 token_delta 且不携带用量，实际: %+v", facts[0])
	}
	// f[1]: assistant usage (ContextWindow 未知为 0)
	if facts[1].Kind != spi.DriverFactUsage || facts[1].TurnID != "turn-1" ||
		facts[1].InputTokens != 20000 || facts[1].OutputTokens != 240 || facts[1].ContextWindow != 0 {
		t.Fatalf("f[1] assistant usage 解析不符合预期: %+v", facts[1])
	}
	// f[2]: 第 1 次 compact_boundary
	if facts[2].Kind != spi.DriverFactContextCompacted || facts[2].TurnID != "turn-1" || facts[2].CompactCount != 1 {
		t.Fatalf("f[2] 第 1 次 compact_boundary 不符合预期: %+v", facts[2])
	}
	// f[3]: result usage (含 modelUsage.contextWindow)
	if facts[3].Kind != spi.DriverFactUsage || facts[3].TurnID != "turn-1" ||
		facts[3].InputTokens != 23526 || facts[3].OutputTokens != 13 || facts[3].ContextWindow != 200000 {
		t.Fatalf("f[3] result usage 解析不符合预期: %+v", facts[3])
	}
	// f[4]: TurnClosed
	if facts[4].Kind != spi.FactTurnClosed || facts[4].TurnID != "turn-1" || facts[4].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("f[4] 应为正常 TurnClosed，实际: %+v", facts[4])
	}
	// f[5]: 第 2 次 compact_boundary
	if facts[5].Kind != spi.DriverFactContextCompacted || facts[5].TurnID != "turn-2" || facts[5].CompactCount != 2 {
		t.Fatalf("f[5] 第 2 次 compact_boundary 累计计数不符: %+v", facts[5])
	}
	// f[6]: 同模型 assistant usage 复用已实测 contextWindow
	if facts[6].Kind != spi.DriverFactUsage || facts[6].TurnID != "turn-2" ||
		facts[6].InputTokens != 50000 || facts[6].OutputTokens != 300 || facts[6].ContextWindow != 200000 {
		t.Fatalf("f[6] 第 2 回合同模型 assistant usage 不符: %+v", facts[6])
	}
	// f[7]: 未见模型 assistant usage 绝不借用其他模型窗口
	if facts[7].Kind != spi.DriverFactUsage || facts[7].TurnID != "turn-2" ||
		facts[7].InputTokens != 1000 || facts[7].OutputTokens != 50 || facts[7].ContextWindow != 0 {
		t.Fatalf("f[7] 未见模型 ContextWindow 必须保持 0，实际: %+v", facts[7])
	}
}

// TestClaudeZeroAndMalformedUsageDoesNotEmitFakeFacts 验证全零 usage、非法负数与纯文本增量均不发射伪造用量事件。
func TestClaudeZeroAndMalformedUsageDoesNotEmitFakeFacts(t *testing.T) {
	sess := newTestClaudeSession("turn-err")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	// 非法负数 usage 忽略
	pushClaudeFrame(t, sess, 1, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"usage": map[string]any{
				"input_tokens":  -10,
				"output_tokens": 5,
			},
		},
	})
	// 错误 result 带全零 usage 仅发 FactTurnClosed
	pushClaudeFrame(t, sess, 2, map[string]any{
		"type":     "result",
		"subtype":  "error_during_execution",
		"is_error": true,
		"errors":   []string{"transient upstream error"},
		"usage": map[string]any{
			"input_tokens":                0,
			"cache_creation_input_tokens": 0,
			"cache_read_input_tokens":     0,
			"output_tokens":               0,
		},
	})

	facts := drainClaudeFacts(t, stream, 1)
	if facts[0].Kind != spi.FactTurnClosed || facts[0].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED {
		t.Fatalf("全零/非法 usage 不应发射 DriverFactUsage，应仅收到 FactTurnClosed，实际: %+v", facts[0])
	}
}

// TestClaudeResultFallbackToModelUsageWhenUsageOmitted 验证当 result 省略顶层 usage 仅提供 modelUsage 时仍可提取真实用量与窗口。
func TestClaudeResultFallbackToModelUsageWhenUsageOmitted(t *testing.T) {
	sess := newTestClaudeSession("turn-mu")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	pushClaudeFrame(t, sess, 1, map[string]any{
		"type":     "result",
		"subtype":  "success",
		"is_error": false,
		"modelUsage": map[string]any{
			"claude-haiku-5-5": map[string]any{
				"inputTokens":              100,
				"cacheCreationInputTokens": 200,
				"cacheReadInputTokens":     3000,
				"outputTokens":             80,
				"contextWindow":            1000000,
			},
		},
	})

	facts := drainClaudeFacts(t, stream, 2)
	if facts[0].Kind != spi.DriverFactUsage || facts[0].InputTokens != 3300 || facts[0].OutputTokens != 80 || facts[0].ContextWindow != 1000000 {
		t.Fatalf("从 modelUsage 回退提取真实用量失败: %+v", facts[0])
	}
	if facts[1].Kind != spi.FactTurnClosed {
		t.Fatalf("第 2 条应为 FactTurnClosed，实际: %+v", facts[1])
	}
}
