package opencode

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestOpenCodeErrorDetailAndCumulativePartDedup(t *testing.T) {
	sess := &ocSession{
		handle:            spi.Handle{InstanceID: "inst-oc-err", RunEpoch: 1, ConnEpoch: 1},
		nativeSessionID:   "oc-sess-1",
		activeTurnID:      "oc-turn-1",
		turnOpen:          true,
		turnOpenedEmitted: true,
		submittedMsgIDs:   map[string]struct{}{"msg-user-1": {}},
		seenUserMsgIDs:    make(map[string]struct{}),
		partTextLen:       make(map[string]int),
		partDeltaSeen:     make(map[string]bool),
		facts:             shared.NewBoundedFactBroadcaster(64),
	}
	stream := sess.facts.Subscribe(0)
	defer func() { _ = stream.Close() }()

	push := func(evType string, props any) {
		raw, err := json.Marshal(map[string]any{"type": evType, "properties": props})
		if err != nil {
			t.Fatal(err)
		}
		sess.handleSSEData(raw)
	}

	// 用户消息回显与 reasoning 严禁混入 token_delta；助手累计 part.updated 必须去重只发增量！
	push("message.part.updated", map[string]any{
		"part": map[string]any{"id": "p-user", "sessionID": "oc-sess-1", "messageID": "msg-user-1", "type": "text", "text": "用户提问"},
	})
	push("message.part.updated", map[string]any{
		"part": map[string]any{"id": "p-reason", "sessionID": "oc-sess-1", "messageID": "msg-asst-1", "type": "reasoning", "text": "内部推理"},
	})
	push("message.part.updated", map[string]any{
		"part": map[string]any{"id": "p-text", "sessionID": "oc-sess-1", "messageID": "msg-asst-1", "type": "text", "text": "你好"},
	})
	push("message.part.updated", map[string]any{
		"part": map[string]any{"id": "p-text", "sessionID": "oc-sess-1", "messageID": "msg-asst-1", "type": "text", "text": "你好世界"},
	})
	push("session.error", map[string]any{
		"sessionID": "oc-sess-1",
		"error": map[string]any{
			"name": "APIError",
			"data": map[string]any{"message": "provider gateway timeout", "statusCode": 504},
		},
	})

	var gotToken string
	var gotReason string
	var closed spi.DriverFact
	for range 4 {
		f := <-stream.Events()
		switch f.Kind {
		case spi.FactSurfaceChunk:
			if f.SurfaceChunkKind == "token_delta" {
				gotToken += string(f.SurfacePayload)
			}
			if f.SurfaceChunkKind == "reasoning_delta" {
				gotReason += string(f.SurfacePayload)
			}
		case spi.FactTurnClosed:
			closed = f
		}
	}
	if gotToken != "你好世界" {
		t.Fatalf("累计 message.part.updated 增量去重不符: got=%q want=%q", gotToken, "你好世界")
	}
	if gotReason != "内部推理" {
		t.Fatalf("reasoning 分离不符: got=%q", gotReason)
	}
	if closed.CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED ||
		!strings.Contains(closed.ErrorDetail, "APIError") ||
		!strings.Contains(closed.ErrorDetail, "provider gateway timeout") ||
		!strings.Contains(closed.ErrorDetail, "504") {
		t.Fatalf("OpenCode session.error 未完整透传 ErrorDetail: %+v", closed)
	}
}
