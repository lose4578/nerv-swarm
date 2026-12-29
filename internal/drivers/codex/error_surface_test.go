package codex

import (
	"encoding/json"
	"testing"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestCodexTurnErrorDetailAndSurfaceChunkSeparation(t *testing.T) {
	sess := &codexSession{
		instanceID:  "inst-codex-err",
		runEpoch:    1,
		connEpoch:   1,
		openedTurns: make(map[spi.TurnID]bool),
		pending:     make(map[string]*pendingApproval),
		facts:       shared.NewFactBroadcaster(),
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

	push(1, map[string]any{"method": "turn/started", "params": map[string]any{"turn": map[string]any{"id": "t-err-1"}}})
	push(2, map[string]any{"method": "item/reasoning/textDelta", "params": map[string]any{"delta": "思考中"}})
	push(3, map[string]any{"method": "item/agentMessage/delta", "params": map[string]any{"delta": "你好世界"}})
	push(4, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{
			"turn": map[string]any{
				"id":     "t-err-1",
				"status": "failed",
				"error": map[string]any{
					"message":           "workspace routing discovery failed",
					"additionalDetails": "403 Forbidden",
				},
			},
		},
	})

	var gotReasoning, gotToken string
	var closedFact spi.DriverFact
	for range 4 {
		f := <-stream.Events()
		switch f.Kind {
		case spi.FactSurfaceChunk:
			if f.SurfaceChunkKind == "reasoning_delta" {
				gotReasoning += string(f.SurfacePayload)
			}
			if f.SurfaceChunkKind == "token_delta" {
				gotToken += string(f.SurfacePayload)
			}
		case spi.FactTurnClosed:
			closedFact = f
		}
	}
	if gotReasoning != "思考中" {
		t.Fatalf("reasoning_delta 提取不符: %q", gotReasoning)
	}
	if gotToken != "你好世界" {
		t.Fatalf("token_delta 应仅含纯助手文本，实际: %q", gotToken)
	}
	if closedFact.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED {
		t.Fatalf("failed 状态应映射 CRASHED，实际 %v", closedFact.CloseReason)
	}
	if closedFact.ErrorDetail != "workspace routing discovery failed (403 Forbidden)" {
		t.Fatalf("ErrorDetail 透传不符: %q", closedFact.ErrorDetail)
	}
}
