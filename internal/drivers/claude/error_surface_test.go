package claude

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestClaudeErrorDetailAndTextExtraction(t *testing.T) {
	sess := &claudeSession{
		instanceID:   "inst-claude-err",
		runEpoch:     1,
		connEpoch:    1,
		sessionID:    "sess-1",
		activeTurnID: "turn-1",
		pending:      make(map[string]*pendingPermission),
		facts:        shared.NewFactBroadcaster(),
	}
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	push := func(offset uint64, obj any) {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		sess.handleDownstreamFrame(&holderv1.DownstreamEventFrame{Offset: offset, Payload: raw})
	}

	// 1. 验证 stream_event 仅将 text_delta 归为 token_delta，thinking_delta 归为 reasoning_delta，且后续错误 result 透传 ErrorDetail。
	push(1, map[string]any{
		"type":  "stream_event",
		"event": map[string]any{"type": "content_block_delta", "delta": map[string]any{"type": "thinking_delta", "thinking": "chain of thought"}},
	})
	push(2, map[string]any{
		"type":  "stream_event",
		"event": map[string]any{"type": "content_block_delta", "delta": map[string]any{"type": "text_delta", "text": "部分回答"}},
	})
	push(3, map[string]any{
		"type":     "result",
		"subtype":  "error_during_execution",
		"is_error": true,
		"errors":   []string{"API rate limit reached"},
	})

	f1 := <-stream.Events()
	f2 := <-stream.Events()
	f3 := <-stream.Events()
	if f1.SurfaceChunkKind != "reasoning_delta" || string(f1.SurfacePayload) != "chain of thought" {
		t.Fatalf("thinking_delta 分类不符: %+v", f1)
	}
	if f2.SurfaceChunkKind != "token_delta" || string(f2.SurfacePayload) != "部分回答" {
		t.Fatalf("text_delta 提取不符: %+v", f2)
	}
	if f3.Kind != spi.FactTurnClosed || f3.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED || !strings.Contains(f3.ErrorDetail, "API rate limit reached") {
		t.Fatalf("Claude result 失败未透传 ErrorDetail: %+v", f3)
	}
}
