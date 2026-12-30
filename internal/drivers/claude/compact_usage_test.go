package claude

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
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

	// 5. result 同时携带 usage、total_cost_usd 与多模型 modelUsage：主模型优先取 claude-sonnet-4-6 的 contextWindow=200000
	pushClaudeFrame(t, sess, 5, map[string]any{
		"type":           "result",
		"subtype":        "success",
		"is_error":       false,
		"session_id":     "sess-cu-1",
		"result":         "完成",
		"total_cost_usd": 0.0123,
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

	facts := drainClaudeFacts(t, stream, 9)

	// f[0]: token_delta
	if facts[0].Kind != spi.FactSurfaceChunk || facts[0].SurfaceChunkKind != "token_delta" || facts[0].InputTokens != 0 || facts[0].ContextWindow != 0 {
		t.Fatalf("f[0] 应为纯文本 token_delta 且不携带用量，实际: %+v", facts[0])
	}
	// f[1]: assistant usage (ContextWindow 未知为 0)
	if facts[1].Kind != spi.DriverFactUsage || facts[1].UsageScope != spi.UsageScopeContextSnapshot || facts[1].TurnID != "turn-1" ||
		facts[1].InputTokens != 20000 || facts[1].OutputTokens != 240 || facts[1].ContextWindow != 0 {
		t.Fatalf("f[1] assistant usage 解析不符合预期: %+v", facts[1])
	}
	// f[2]: 第 1 次 compact_boundary
	if facts[2].Kind != spi.DriverFactContextCompacted || facts[2].TurnID != "turn-1" || facts[2].CompactCount != 1 {
		t.Fatalf("f[2] 第 1 次 compact_boundary 不符合预期: %+v", facts[2])
	}
	// f[3]: result 阶段上下文占用快照优先复用本回合最后一次单请求 assistant.usage（20000/240）+ contextWindow=200000
	if facts[3].Kind != spi.DriverFactUsage || facts[3].UsageScope != spi.UsageScopeContextSnapshot || facts[3].TurnID != "turn-1" ||
		facts[3].InputTokens != 20000 || facts[3].OutputTokens != 240 || facts[3].ContextWindow != 200000 {
		t.Fatalf("f[3] result context_snapshot 解析不符合预期: %+v", facts[3])
	}
	// f[4]: result 独立发射 turn_total 计费事实（拆分非缓存输入/缓存建/缓存读/输出/原生美元）
	if facts[4].Kind != spi.DriverFactUsage || facts[4].UsageScope != spi.UsageScopeTurnTotal || facts[4].TurnID != "turn-1" ||
		facts[4].BillableInputTokens != 4 || facts[4].CacheWriteTokens != 100 || facts[4].CacheReadTokens != 23422 ||
		facts[4].BillableOutputTokens != 13 || facts[4].CostUSD == nil || *facts[4].CostUSD != 0.0123 {
		t.Fatalf("f[4] result turn_total 计费事实不符合预期: %+v", facts[4])
	}
	// f[5]: TurnClosed
	if facts[5].Kind != spi.FactTurnClosed || facts[5].TurnID != "turn-1" || facts[5].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("f[5] 应为正常 TurnClosed，实际: %+v", facts[5])
	}
	// f[6]: 第 2 次 compact_boundary
	if facts[6].Kind != spi.DriverFactContextCompacted || facts[6].TurnID != "turn-2" || facts[6].CompactCount != 2 {
		t.Fatalf("f[6] 第 2 次 compact_boundary 累计计数不符: %+v", facts[6])
	}
	// f[7]: 同模型 assistant usage 复用已实测 contextWindow
	if facts[7].Kind != spi.DriverFactUsage || facts[7].UsageScope != spi.UsageScopeContextSnapshot || facts[7].TurnID != "turn-2" ||
		facts[7].InputTokens != 50000 || facts[7].OutputTokens != 300 || facts[7].ContextWindow != 200000 {
		t.Fatalf("f[7] 第 2 回合同模型 assistant usage 不符: %+v", facts[7])
	}
	// f[8]: 未见模型 assistant usage 绝不借用其他模型窗口
	if facts[8].Kind != spi.DriverFactUsage || facts[8].UsageScope != spi.UsageScopeContextSnapshot || facts[8].TurnID != "turn-2" ||
		facts[8].InputTokens != 1000 || facts[8].OutputTokens != 50 || facts[8].ContextWindow != 0 {
		t.Fatalf("f[8] 未见模型 ContextWindow 必须保持 0，实际: %+v", facts[8])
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

	facts := drainClaudeFacts(t, stream, 3)
	if facts[0].Kind != spi.DriverFactUsage || facts[0].UsageScope != spi.UsageScopeContextSnapshot ||
		facts[0].InputTokens != 3300 || facts[0].OutputTokens != 80 || facts[0].ContextWindow != 1000000 {
		t.Fatalf("从 modelUsage 回退提取上下文占用快照失败: %+v", facts[0])
	}
	if facts[1].Kind != spi.DriverFactUsage || facts[1].UsageScope != spi.UsageScopeTurnTotal ||
		facts[1].BillableInputTokens != 100 || facts[1].CacheWriteTokens != 200 || facts[1].CacheReadTokens != 3000 ||
		facts[1].BillableOutputTokens != 80 || facts[1].CostUSD != nil {
		t.Fatalf("从 modelUsage 回退提取 turn_total 计费事实失败: %+v", facts[1])
	}
	if facts[2].Kind != spi.FactTurnClosed {
		t.Fatalf("第 3 条应为 FactTurnClosed，实际: %+v", facts[2])
	}
}

// TestClaudeMultiStepToolTurnUsesLastAssistantUsageNotCumulativeResult 验证多步工具调用回合中：
// result.usage 为累计计费口径（可能虚高 2-30 倍），handleResultUsage 必须优先采用本轮最后一次单请求 assistant.usage
// 搭配 modelUsage.contextWindow，仅当本轮无 assistant usage 时才回退 result.usage。
func TestClaudeMultiStepToolTurnUsesLastAssistantUsageNotCumulativeResult(t *testing.T) {
	sess := newTestClaudeSession("turn-multi")
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	pushClaudeFrame(t, sess, 1, map[string]any{
		"type":       "system",
		"subtype":    "init",
		"session_id": "f926ecf7-55ba-4c14-b3f4-4a892ae7b1ce",
		"model":      "claude-sonnet-4-6",
	})
	// 第 1 次 API 请求：单次上下文 18,000
	pushClaudeFrame(t, sess, 2, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"model": "claude-sonnet-4-6",
			"usage": map[string]any{
				"input_tokens":                500,
				"cache_creation_input_tokens": 500,
				"cache_read_input_tokens":     17000,
				"output_tokens":               100,
			},
		},
	})
	// 第 2 次 API 请求：单次上下文 25,572（本轮最后一次单请求占用）
	pushClaudeFrame(t, sess, 3, map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"model": "claude-sonnet-4-6",
			"usage": map[string]any{
				"input_tokens":                572,
				"cache_creation_input_tokens": 1000,
				"cache_read_input_tokens":     24000,
				"output_tokens":               220,
			},
		},
	})
	// result.usage 累计了多次 API 调用达到 50,887（虚高约 2 倍），同时携带原生 total_cost_usd
	pushClaudeFrame(t, sess, 4, map[string]any{
		"type":           "result",
		"subtype":        "success",
		"is_error":       false,
		"session_id":     "f926ecf7-55ba-4c14-b3f4-4a892ae7b1ce",
		"total_cost_usd": 0.0418,
		"usage": map[string]any{
			"input_tokens":                1072,
			"cache_creation_input_tokens": 1500,
			"cache_read_input_tokens":     48315,
			"output_tokens":               320,
		},
		"modelUsage": map[string]any{
			"claude-sonnet-4-6": map[string]any{
				"inputTokens":              1072,
				"cacheCreationInputTokens": 1500,
				"cacheReadInputTokens":     48315,
				"outputTokens":             320,
				"contextWindow":            1000000,
			},
		},
	})

	// 第 2 回合无 assistant usage 时，应正常回退 result.usage 且同时发 turn_total
	sess.stateMu.Lock()
	sess.activeTurnID = "turn-fallback"
	sess.stateMu.Unlock()
	pushClaudeFrame(t, sess, 5, map[string]any{
		"type":     "result",
		"subtype":  "success",
		"is_error": false,
		"usage": map[string]any{
			"input_tokens":  3000,
			"output_tokens": 90,
		},
		"modelUsage": map[string]any{
			"claude-sonnet-4-6": map[string]any{
				"contextWindow": 1000000,
			},
		},
	})

	facts := drainClaudeFacts(t, stream, 8)
	// f[0]: assistant#1 (contextWindow 尚未知)
	if facts[0].Kind != spi.DriverFactUsage || facts[0].UsageScope != spi.UsageScopeContextSnapshot || facts[0].InputTokens != 18000 || facts[0].ContextWindow != 0 {
		t.Fatalf("f[0] assistant#1 用量不符: %+v", facts[0])
	}
	// f[1]: assistant#2 (contextWindow 尚未知)
	if facts[1].Kind != spi.DriverFactUsage || facts[1].UsageScope != spi.UsageScopeContextSnapshot || facts[1].InputTokens != 25572 || facts[1].ContextWindow != 0 {
		t.Fatalf("f[1] assistant#2 用量不符: %+v", facts[1])
	}
	// f[2]: result 阶段上下文占用快照必须使用最后一次单请求 assistant#2（25572/220）+ contextWindow=1000000，绝非累计 50887
	if facts[2].Kind != spi.DriverFactUsage || facts[2].UsageScope != spi.UsageScopeContextSnapshot ||
		facts[2].InputTokens != 25572 || facts[2].OutputTokens != 220 || facts[2].ContextWindow != 1000000 {
		t.Fatalf("f[2] 多步回合 result 上下文快照不得被累计口径覆写，实际: %+v", facts[2])
	}
	// f[3]: result 独立发射 turn_total 计费事实，不再因 lastAssistantValid==true 而丢弃累计计费
	if facts[3].Kind != spi.DriverFactUsage || facts[3].UsageScope != spi.UsageScopeTurnTotal ||
		facts[3].BillableInputTokens != 1072 || facts[3].CacheWriteTokens != 1500 || facts[3].CacheReadTokens != 48315 ||
		facts[3].BillableOutputTokens != 320 || facts[3].CostUSD == nil || *facts[3].CostUSD != 0.0418 ||
		facts[3].InputTokens != 0 || facts[3].ContextWindow != 0 {
		t.Fatalf("f[3] 多步回合 result turn_total 计费事实不符: %+v", facts[3])
	}
	if facts[4].Kind != spi.FactTurnClosed {
		t.Fatalf("f[4] 应为 TurnClosed，实际: %+v", facts[4])
	}
	// f[5]: 无 assistant usage 回合回退 result.usage 作为上下文快照
	if facts[5].Kind != spi.DriverFactUsage || facts[5].UsageScope != spi.UsageScopeContextSnapshot ||
		facts[5].TurnID != "turn-fallback" || facts[5].InputTokens != 3000 || facts[5].OutputTokens != 90 || facts[5].ContextWindow != 1000000 {
		t.Fatalf("f[5] 无 assistant usage 回合未正确回退 result.usage 快照: %+v", facts[5])
	}
	// f[6]: 无 assistant usage 回合同样发射 turn_total（无 total_cost_usd 时 CostUSD 必须保持 nil）
	if facts[6].Kind != spi.DriverFactUsage || facts[6].UsageScope != spi.UsageScopeTurnTotal ||
		facts[6].TurnID != "turn-fallback" || facts[6].BillableInputTokens != 3000 || facts[6].BillableOutputTokens != 90 || facts[6].CostUSD != nil {
		t.Fatalf("f[6] 无 assistant usage 回合 turn_total 不符: %+v", facts[6])
	}
	if facts[7].Kind != spi.FactTurnClosed {
		t.Fatalf("f[7] 应为 TurnClosed，实际: %+v", facts[7])
	}
}

// TestClaudeLateSystemInitUpdatesRealSessionIDAndReattachMeta 验证 P1-3：
// 当 control_response(initialize) 先以 instanceID 占位解除 init 等待，后续首回合才到达真实 system/init UUID 时，
// 会话 sessionID、Driver.NativeSessionID 与持久化 reattach-*.json 必须全部刷新为真实 UUID。
func TestClaudeLateSystemInitUpdatesRealSessionIDAndReattachMeta(t *testing.T) {
	stateRoot := t.TempDir()
	drv := New(WithStateRootDir(stateRoot), WithOwnerNode("owner-p13", "node-p13"))

	sess := newTestClaudeSession("")
	sess.instanceID = "agent-a270234c3123b5f4"
	sess.runEpoch = 1
	sess.sessionID = ""

	// 1. 模拟 control_response(initialize) 抢先解除 init，使用 instanceID 临时占位
	sess.resolveInit(initOutcome{sessionID: sess.instanceID})

	drv.mu.Lock()
	drv.sessions[sess.instanceID] = sess
	drv.mu.Unlock()
	drv.saveReattachMeta(sess.instanceID, sess.runEpoch, claudeReattachMeta{
		SessionID: sess.instanceID,
	})

	if got := drv.NativeSessionID(sess.instanceID); got != sess.instanceID {
		t.Fatalf("收到真实 system/init 前应返回占位 session_id %q，实际 %q", sess.instanceID, got)
	}

	// 2. 首回合到达真实 system/init（携带真实 UUID）
	realUUID := "f926ecf7-55ba-4c14-b3f4-4a892ae7b1ce"
	pushClaudeFrame(t, sess, 10, map[string]any{
		"type":       "system",
		"subtype":    "init",
		"session_id": realUUID,
		"model":      "claude-sonnet-4-6",
	})

	if got := drv.NativeSessionID(sess.instanceID); got != realUUID {
		t.Fatalf("收到 system/init 后 NativeSessionID 必须更新为真实 UUID %q，实际 %q", realUUID, got)
	}

	// 3. 验证持久化 reattach 元数据也已同步更新为真实 UUID
	meta, err := drv.loadReattachMeta(sess.instanceID, sess.runEpoch)
	if err != nil {
		t.Fatalf("读取刷新后的 reattach 元数据失败: %v", err)
	}
	if meta.SessionID != realUUID {
		t.Fatalf("reattach 元数据中的 session_id 应更新为真实 UUID %q，实际 %q", realUUID, meta.SessionID)
	}
}
