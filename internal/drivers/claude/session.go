// Package claude 实现面向 claude stream-json 无头模式的 M5 HarnessDriver。
package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

type streamFrame struct {
	Type      string          `json:"type"`
	Subtype   string          `json:"subtype,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	Model     string          `json:"model,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
	Errors    []string        `json:"errors,omitempty"`
	Result    string          `json:"result,omitempty"`
	Request   json.RawMessage `json:"request,omitempty"`
	Response  json.RawMessage `json:"response,omitempty"`
}

type controlResponseBody struct {
	Subtype   string          `json:"subtype"`
	RequestID string          `json:"request_id"`
	Error     string          `json:"error,omitempty"`
	ErrorCode string          `json:"error_code,omitempty"`
	Response  json.RawMessage `json:"response,omitempty"`
}

type canUseToolRequest struct {
	Subtype               string              `json:"subtype"`
	ToolName              string              `json:"tool_name"`
	DisplayName           string              `json:"display_name,omitempty"`
	Input                 json.RawMessage     `json:"input,omitempty"`
	PermissionSuggestions []map[string]any    `json:"permission_suggestions,omitempty"`
	ToolUseID             string              `json:"tool_use_id,omitempty"`
}

type pendingPermission struct {
	requestID   string
	toolName    string
	rawInput    json.RawMessage
	suggestions []map[string]any
	req         spi.PendingNativeRequest
}

type initOutcome struct {
	sessionID string
	errMsg    string
}

type claudeSession struct {
	ownerID       string
	nodeID        string
	instanceID    string
	runEpoch      uint64
	connEpoch     uint64
	controlRev    uint64
	udsPath       string
	sessionID     string
	mcpConfigPath string
	handoffID     string

	server *holder.Server
	client *holder.Client

	ctrlSeq atomic.Uint64
	turnSeq atomic.Uint64
	reqGen  atomic.Uint64
	factSeq atomic.Uint64

	initOnce sync.Once
	initCh   chan initOutcome

	ctrlMu      sync.Mutex
	ctrlWaiters map[string]chan controlResponseBody

	stateMu              sync.Mutex
	activeTurnID         spi.TurnID
	cancelRequested      bool
	turnStreamedText     bool
	turnEmittedText      bool
	turnLastUsageValid   bool
	turnLastUsageTurnID  spi.TurnID
	turnLastInputTokens  int64
	turnLastOutputTokens int64
	persistedSessionID   string
	modelName            string
	compactCount         int
	modelContextWindows  map[string]int64
	pending              map[string]*pendingPermission
	facts                *shared.FactBroadcaster

	doneCh chan struct{}
}

func newClaudeSession(ownerID, nodeID, instanceID string, runEpoch uint64, mcpConfigPath, udsPath string, srv *holder.Server, cli *holder.Client) *claudeSession {
	return newClaudeSessionFrom(ownerID, nodeID, instanceID, runEpoch, mcpConfigPath, udsPath, srv, cli, 0)
}

func newClaudeSessionFrom(ownerID, nodeID, instanceID string, runEpoch uint64, mcpConfigPath, udsPath string, srv *holder.Server, cli *holder.Client, lastOffset spi.EventOffset) *claudeSession {
	s := &claudeSession{
		ownerID:       ownerID,
		nodeID:        nodeID,
		instanceID:    instanceID,
		runEpoch:      runEpoch,
		connEpoch:     cli.ConnEpoch(),
		controlRev:    cli.ControlRev(),
		udsPath:       udsPath,
		mcpConfigPath: mcpConfigPath,
		server:        srv,
		client:        cli,
		initCh:        make(chan initOutcome, 1),
		ctrlWaiters:   make(map[string]chan controlResponseBody),
		pending:       make(map[string]*pendingPermission),
		facts:         shared.NewFactBroadcasterFrom(lastOffset),
		doneCh:        make(chan struct{}),
	}
	if lastOffset > 0 {
		s.factSeq.Store(uint64(lastOffset))
	}
	if cli.ControlRev() > 1 {
		baseSeq := cli.ControlRev() * 100000
		s.ctrlSeq.Store(baseSeq)
		s.turnSeq.Store(baseSeq)
		s.reqGen.Store(baseSeq)
	}
	go s.readLoop()
	return s
}

func (s *claudeSession) resolveInit(out initOutcome) {
	s.initOnce.Do(func() {
		if out.sessionID != "" {
			s.stateMu.Lock()
			if s.sessionID == "" || s.sessionID == s.instanceID {
				s.sessionID = out.sessionID
			}
			s.stateMu.Unlock()
		}
		s.initCh <- out
		close(s.initCh)
	})
}

func (s *claudeSession) updateRealSessionID(sid string) {
	trimmed := strings.TrimSpace(sid)
	if trimmed == "" {
		return
	}
	s.stateMu.Lock()
	s.sessionID = trimmed
	s.stateMu.Unlock()
}

func (s *claudeSession) currentSessionIDForPersist() (sid string, needPersist bool) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	sid = s.sessionID
	if sid != "" && sid != s.instanceID && sid != s.persistedSessionID {
		s.persistedSessionID = sid
		needPersist = true
	}
	return sid, needPersist
}

// NativeSessionID 返回指定实例当前已知的真实 Claude 会话 ID（后续 system/init 到达后自动更新为真实 UUID），
// 并在真实 UUID 变更时同步刷新持久化 reattach 元数据。
func (d *Driver) NativeSessionID(instanceID string) string {
	sess := d.getSession(instanceID)
	if sess == nil {
		return ""
	}
	sid, needPersist := sess.currentSessionIDForPersist()
	if needPersist {
		d.saveReattachMeta(sess.instanceID, sess.runEpoch, claudeReattachMeta{
			SessionID:     sid,
			MCPConfigPath: sess.mcpConfigPath,
			HandoffID:     sess.handoffID,
		})
	}
	return sid
}

func (s *claudeSession) readLoop() {
	defer close(s.doneCh)
	for item := range s.client.Events() {
		switch {
		case item.Gap != nil:
			s.emitFact(spi.DriverFact{
				Offset:     s.nextOffset(0),
				Kind:       spi.FactGap,
				InstanceID: s.instanceID,
				RunEpoch:   s.runEpoch,
				ConnEpoch:  s.connEpoch,
				Gap:        item.Gap,
				ObservedAt: time.Now(),
			})
		case item.Exited != nil:
			s.resolveInit(initOutcome{errMsg: fmt.Sprintf("claude 进程在完成初始化前退出 (exit=%d, signal=%s)", item.Exited.GetExitCode(), item.Exited.GetSignalName())})
			s.emitFact(spi.DriverFact{
				Offset:     s.nextOffset(0),
				Kind:       spi.FactProcExited,
				InstanceID: s.instanceID,
				RunEpoch:   s.runEpoch,
				ConnEpoch:  s.connEpoch,
				ExitCode:   int(item.Exited.GetExitCode()),
				SignalName: item.Exited.GetSignalName(),
				ObservedAt: time.Now(),
			})
		case item.Event != nil:
			s.handleDownstreamFrame(item.Event)
		}
	}

	s.resolveInit(initOutcome{errMsg: "holder 连接已关闭"})
	s.ctrlMu.Lock()
	for id, ch := range s.ctrlWaiters {
		close(ch)
		delete(s.ctrlWaiters, id)
	}
	s.ctrlMu.Unlock()
}

func (s *claudeSession) handleDownstreamFrame(frame *holderv1.DownstreamEventFrame) {
	raw := frame.GetPayload()
	var sf streamFrame
	if err := json.Unmarshal(raw, &sf); err != nil {
		return
	}

	switch sf.Type {
	case "system":
		switch sf.Subtype {
		case "init":
			if model := strings.TrimSpace(sf.Model); model != "" {
				s.stateMu.Lock()
				s.modelName = model
				s.stateMu.Unlock()
			}
			sid := strings.TrimSpace(sf.SessionID)
			if sid != "" {
				// 即使此前已由 control_response(initialize) 抢先解除 init 等待，
				// 收到真实 system/init 时仍必须覆盖为真实 UUID session_id。
				s.updateRealSessionID(sid)
			} else {
				sid = s.instanceID
			}
			s.resolveInit(initOutcome{sessionID: sid})
		case "compact_boundary":
			s.handleCompactBoundary(frame.GetOffset())
		}

	case "control_response":
		var body controlResponseBody
		if err := json.Unmarshal(sf.Response, &body); err != nil {
			return
		}
		s.ctrlMu.Lock()
		ch, ok := s.ctrlWaiters[body.RequestID]
		if ok {
			delete(s.ctrlWaiters, body.RequestID)
		}
		s.ctrlMu.Unlock()
		if ok {
			ch <- body
			close(ch)
		}

	case "control_request":
		s.handleControlRequest(frame.GetOffset(), raw, sf)

	case "stream_event":
		s.handleStreamEventChunk(frame.GetOffset(), raw)

	case "assistant":
		s.handleAssistantChunk(frame.GetOffset(), raw)
		s.handleAssistantUsage(frame.GetOffset(), raw)

	case "user":
		s.handleUserToolResults(frame.GetOffset(), raw)

	case "result":
		if sid := strings.TrimSpace(sf.SessionID); sid != "" {
			s.stateMu.Lock()
			if s.sessionID == "" || s.sessionID == s.instanceID {
				s.sessionID = sid
			}
			s.stateMu.Unlock()
		}
		errDetail := extractClaudeResultError(sf)
		// 若尚未收到 system/init 且直接收到错误 result（如 --resume 传非法 session_id），立即解除 init 等待
		if sf.IsError && sf.Subtype == "error_during_execution" {
			errMsg := errDetail
			if errMsg == "" {
				errMsg = "claude 执行初始化失败 (error_during_execution)"
			}
			s.stateMu.Lock()
			hasSession := s.sessionID != ""
			activeTurn := s.activeTurnID
			s.stateMu.Unlock()
			if !hasSession && activeTurn == "" {
				s.resolveInit(initOutcome{errMsg: errMsg})
				return
			}
		}

		s.stateMu.Lock()
		turnID := s.activeTurnID
		wasCancelled := s.cancelRequested
		emittedAnyText := s.turnStreamedText || s.turnEmittedText
		lastUsageValid := s.turnLastUsageValid && s.turnLastUsageTurnID == turnID
		lastInTokens := s.turnLastInputTokens
		lastOutTokens := s.turnLastOutputTokens
		s.activeTurnID = ""
		s.cancelRequested = false
		s.turnStreamedText = false
		s.turnEmittedText = false
		s.turnLastUsageValid = false
		s.turnLastUsageTurnID = ""
		s.turnLastInputTokens = 0
		s.turnLastOutputTokens = 0
		s.stateMu.Unlock()

		reason := mapClaudeResultSubtype(sf.Subtype, sf.IsError, wasCancelled)
		// 若正常结束且本轮尚未发射过文本块，但 result.result 含最终助手正文，则补发一次纯文本 token_delta。
		if reason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
			if !emittedAnyText && strings.TrimSpace(sf.Result) != "" {
				if payload := shared.BoundSurfacePayload([]byte(sf.Result)); len(payload) > 0 {
					s.emitFact(spi.DriverFact{
						Offset:           s.nextOffset(frame.GetOffset()),
						Kind:             spi.FactSurfaceChunk,
						InstanceID:       s.instanceID,
						RunEpoch:         s.runEpoch,
						ConnEpoch:        s.connEpoch,
						TurnID:           turnID,
						SurfaceChunkKind: "token_delta",
						SurfacePayload:   payload,
						ObservedAt:       time.Now(),
					})
				}
			}
			errDetail = ""
		}
		s.handleResultUsage(frame.GetOffset(), turnID, raw, lastUsageValid, lastInTokens, lastOutTokens)
		s.emitFact(spi.DriverFact{
			Offset:      s.nextOffset(frame.GetOffset()),
			Kind:        spi.FactTurnClosed,
			InstanceID:  s.instanceID,
			RunEpoch:    s.runEpoch,
			ConnEpoch:   s.connEpoch,
			TurnID:      turnID,
			CloseReason: reason,
			ErrorDetail: errDetail,
			ObservedAt:  time.Now(),
		})
	}
}

func (s *claudeSession) handleControlRequest(frameOffset uint64, rawPayload []byte, sf streamFrame) {
	var req canUseToolRequest
	if err := json.Unmarshal(sf.Request, &req); err != nil {
		return
	}
	if req.Subtype != "can_use_tool" {
		return
	}
	reqID := sf.RequestID
	if reqID == "" {
		return
	}

	options := []*nervv1.PermissionOption{
		{
			OptionId: "allow_once",
			Label:    "仅本次允许",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			OptionId:                "allow_always",
			Label:                   "本会话内免询问放行 (destination=session)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
			RequiresSovereignSignoff: true,
		},
		{
			OptionId: "deny",
			Label:    "拒绝本次调用",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
	}

	reqDigest, optsDigest := shared.ComputeRequestKeyDigests(rawPayload, options)
	gen := s.reqGen.Add(1)
	rk := &nervv1.RequestKey{
		OwnerId:           s.ownerID,
		NodeId:            s.nodeID,
		InstanceId:        s.instanceID,
		RunEpoch:          s.runEpoch,
		ConnEpoch:         s.connEpoch,
		NativeRequestId:   reqID,
		RequestGeneration: gen,
		RequestDigest:     reqDigest,
		OptionsDigest:     optsDigest,
		CardRev:           1,
	}

	summary := fmt.Sprintf("can_use_tool: %s", req.ToolName)
	if req.DisplayName != "" && req.DisplayName != req.ToolName {
		summary = fmt.Sprintf("can_use_tool: %s (%s)", req.DisplayName, req.ToolName)
	}
	now := time.Now()
	pendingReq := spi.PendingNativeRequest{
		RequestKey: rk,
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    summary,
		RawPayload: append([]byte(nil), rawPayload...),
		Options:    options,
		CreatedAt:  now,
	}

	inputCopy := append(json.RawMessage(nil), req.Input...)
	if len(inputCopy) == 0 {
		inputCopy = json.RawMessage(`{}`)
	}

	s.stateMu.Lock()
	s.pending[reqID] = &pendingPermission{
		requestID:   reqID,
		toolName:    req.ToolName,
		rawInput:    inputCopy,
		suggestions: req.PermissionSuggestions,
		req:         pendingReq,
	}
	s.stateMu.Unlock()

	reqCopy := pendingReq
	s.emitFact(spi.DriverFact{
		Offset:         s.nextOffset(frameOffset),
		Kind:           spi.FactNativeRequestPending,
		InstanceID:     s.instanceID,
		RunEpoch:       s.runEpoch,
		ConnEpoch:      s.connEpoch,
		PendingRequest: &reqCopy,
		ObservedAt:     now,
	})
}

func (s *claudeSession) waitInit(ctx context.Context, key *nervv1.OpKey) (string, error) {
	// 先短等子进程主动输出 system/init；若未主动发出，再按需发一条轻量 initialize 控制握手
	select {
	case out := <-s.initCh:
		if out.errMsg != "" {
			return "", errors.New(out.errMsg)
		}
		return out.sessionID, nil
	case <-time.After(150 * time.Millisecond):
	case <-ctx.Done():
		return "", ctx.Err()
	}

	reqID := fmt.Sprintf("init-%d", s.ctrlSeq.Add(1))
	ch := make(chan controlResponseBody, 1)
	s.ctrlMu.Lock()
	s.ctrlWaiters[reqID] = ch
	s.ctrlMu.Unlock()

	initPayload, _ := json.Marshal(map[string]any{
		"type":       "control_request",
		"request_id": reqID,
		"request": map[string]any{
			"subtype": "initialize",
		},
	})
	initPayload = append(initPayload, '\n')
	_, _ = s.client.WriteUpstream(ctx, subOpKey(key, "init"), initPayload)

	select {
	case out := <-s.initCh:
		s.ctrlMu.Lock()
		delete(s.ctrlWaiters, reqID)
		s.ctrlMu.Unlock()
		if out.errMsg != "" {
			return "", errors.New(out.errMsg)
		}
		return out.sessionID, nil
	case resp, ok := <-ch:
		if ok && resp.Subtype == "success" {
			// 若控制握手响应自带 session_id 则优先采用，否则先以 instanceID 临时占位，
			// 待首回合真实 system/init 到达后由 updateRealSessionID 自动刷新为真实 UUID。
			var initResp struct {
				SessionID string `json:"session_id"`
			}
			_ = json.Unmarshal(resp.Response, &initResp)
			sid := strings.TrimSpace(initResp.SessionID)
			if sid == "" {
				sid = s.instanceID
			}
			s.resolveInit(initOutcome{sessionID: sid})
			out := <-s.initCh
			if out.errMsg != "" {
				return "", errors.New(out.errMsg)
			}
			return out.sessionID, nil
		}
		// 若不支持 initialize，仍继续等 system/init 或错误结果
		select {
		case out := <-s.initCh:
			if out.errMsg != "" {
				return "", errors.New(out.errMsg)
			}
			return out.sessionID, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	case <-ctx.Done():
		s.ctrlMu.Lock()
		delete(s.ctrlWaiters, reqID)
		s.ctrlMu.Unlock()
		return "", ctx.Err()
	}
}

func (s *claudeSession) sendControlRequest(ctx context.Context, key *nervv1.OpKey, subtype string) (controlResponseBody, *holderv1.UpstreamWriteResponse, error) {
	reqID := fmt.Sprintf("ctrl-%d", s.ctrlSeq.Add(1))
	raw, err := json.Marshal(map[string]any{
		"type":       "control_request",
		"request_id": reqID,
		"request": map[string]any{
			"subtype": subtype,
		},
	})
	if err != nil {
		return controlResponseBody{}, nil, fmt.Errorf("编码 control_request(%s) 失败: %w", subtype, err)
	}
	raw = append(raw, '\n')

	ch := make(chan controlResponseBody, 1)
	s.ctrlMu.Lock()
	s.ctrlWaiters[reqID] = ch
	s.ctrlMu.Unlock()

	wResp, err := s.client.WriteUpstream(ctx, key, raw)
	if err != nil {
		s.ctrlMu.Lock()
		delete(s.ctrlWaiters, reqID)
		s.ctrlMu.Unlock()
		return controlResponseBody{}, nil, err
	}
	if wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		s.ctrlMu.Lock()
		delete(s.ctrlWaiters, reqID)
		s.ctrlMu.Unlock()
		return controlResponseBody{}, wResp, nil
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return controlResponseBody{}, wResp, errors.New("等待 control_response 期间 holder 连接已关闭")
		}
		return resp, wResp, nil
	case <-ctx.Done():
		s.ctrlMu.Lock()
		delete(s.ctrlWaiters, reqID)
		s.ctrlMu.Unlock()
		return controlResponseBody{}, wResp, ctx.Err()
	}
}

func (s *claudeSession) nextOffset(hint uint64) spi.EventOffset {
	for {
		cur := s.factSeq.Load()
		next := cur + 1
		if hint > next {
			next = hint
		}
		if s.factSeq.CompareAndSwap(cur, next) {
			return spi.EventOffset(next)
		}
	}
}

func (s *claudeSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

func (s *claudeSession) subscribe(after spi.EventOffset) spi.DriverFactsStream {
	return s.facts.Subscribe(after)
}

func (s *claudeSession) listPending() []spi.PendingNativeRequest {
	s.stateMu.Lock()
	out := make([]spi.PendingNativeRequest, 0, len(s.pending))
	for _, p := range s.pending {
		out = append(out, p.req)
	}
	s.stateMu.Unlock()
	slices.SortFunc(out, func(a, b spi.PendingNativeRequest) int {
		ag, bg := a.RequestKey.GetRequestGeneration(), b.RequestKey.GetRequestGeneration()
		if ag < bg {
			return -1
		}
		if ag > bg {
			return 1
		}
		return 0
	})
	return out
}

func mapClaudeResultSubtype(subtype string, isError bool, wasCancelled bool) nervv1.TurnCloseReason {
	switch strings.ToLower(strings.TrimSpace(subtype)) {
	case "success":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
	case "error_max_turns", "error_max_budget_usd":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED
	case "error_during_execution":
		if wasCancelled {
			return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
		}
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
	default:
		if isError {
			return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
		}
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}

func (s *claudeSession) emitChunk(frameOffset uint64, chunkKind string, raw []byte) {
	payload := shared.BoundSurfacePayload(raw)
	if len(payload) == 0 {
		return
	}
	s.stateMu.Lock()
	turnID := s.activeTurnID
	s.stateMu.Unlock()
	s.emitFact(spi.DriverFact{
		Offset:           s.nextOffset(frameOffset),
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       s.instanceID,
		RunEpoch:         s.runEpoch,
		ConnEpoch:        s.connEpoch,
		TurnID:           turnID,
		SurfaceChunkKind: chunkKind,
		SurfacePayload:   payload,
		ObservedAt:       time.Now(),
	})
}

func (s *claudeSession) handleStreamEventChunk(frameOffset uint64, raw []byte) {
	var ev struct {
		Event struct {
			Type  string `json:"type"`
			Delta struct {
				Type     string `json:"type"`
				Text     string `json:"text"`
				Thinking string `json:"thinking"`
			} `json:"delta"`
		} `json:"event"`
	}
	if json.Unmarshal(raw, &ev) != nil {
		return
	}
	switch ev.Event.Delta.Type {
	case "text_delta":
		if ev.Event.Delta.Text != "" {
			s.stateMu.Lock()
			s.turnStreamedText = true
			s.stateMu.Unlock()
			s.emitChunk(frameOffset, "token_delta", []byte(ev.Event.Delta.Text))
		}
	case "thinking_delta":
		if ev.Event.Delta.Thinking != "" {
			s.emitChunk(frameOffset, "reasoning_delta", []byte(ev.Event.Delta.Thinking))
		}
	case "input_json_delta":
		s.emitChunk(frameOffset, "tool_diff", raw)
	}
}

func (s *claudeSession) handleAssistantChunk(frameOffset uint64, raw []byte) {
	var frame struct {
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(raw, &frame) != nil || len(frame.Message.Content) == 0 {
		return
	}
	var asStr string
	if json.Unmarshal(frame.Message.Content, &asStr) == nil {
		if asStr != "" {
			s.stateMu.Lock()
			streamed := s.turnStreamedText
			if !streamed {
				s.turnEmittedText = true
			}
			s.stateMu.Unlock()
			if !streamed {
				s.emitChunk(frameOffset, "token_delta", []byte(asStr))
			}
		}
		return
	}
	var blocks []claudeContentBlock
	if json.Unmarshal(frame.Message.Content, &blocks) != nil {
		return
	}
	var texts []string
	var thinkings []string
	for _, b := range blocks {
		switch b.Type {
		case "text":
			if b.Text != "" {
				texts = append(texts, b.Text)
			}
		case "thinking":
			if b.Thinking != "" {
				thinkings = append(thinkings, b.Thinking)
			}
		case "tool_use":
			s.emitClaudeToolUse(frameOffset, b)
		case "tool_result":
			s.emitClaudeToolResult(frameOffset, b)
		}
	}
	if len(thinkings) > 0 {
		s.emitChunk(frameOffset, "reasoning_delta", []byte(strings.Join(thinkings, "\n")))
	}
	if len(texts) > 0 {
		s.stateMu.Lock()
		streamed := s.turnStreamedText
		if !streamed {
			s.turnEmittedText = true
		}
		s.stateMu.Unlock()
		if !streamed {
			s.emitChunk(frameOffset, "token_delta", []byte(strings.Join(texts, "\n")))
		}
	}
}

func extractClaudeResultError(sf streamFrame) string {
	var parts []string
	for _, e := range sf.Errors {
		if t := strings.TrimSpace(e); t != "" {
			parts = append(parts, t)
		}
	}
	if res := strings.TrimSpace(sf.Result); res != "" && (sf.IsError || sf.Subtype != "success") {
		if len(parts) == 0 || !strings.Contains(strings.Join(parts, "; "), res) {
			parts = append(parts, res)
		}
	}
	if len(parts) == 0 && sf.Subtype != "" && sf.Subtype != "success" {
		parts = append(parts, sf.Subtype)
	}
	out := strings.Join(parts, "; ")
	if len(out) > 512 {
		r := []rune(out)
		if len(r) > 256 {
			return string(r[:256]) + "..."
		}
		return out[:512]
	}
	return out
}

type claudeTokenUsage struct {
	InputTokens              int64 `json:"input_tokens"`
	CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
	OutputTokens             int64 `json:"output_tokens"`
}

type claudeModelUsageEntry struct {
	InputTokens              int64    `json:"inputTokens"`
	OutputTokens             int64    `json:"outputTokens"`
	CacheCreationInputTokens int64    `json:"cacheCreationInputTokens"`
	CacheReadInputTokens     int64    `json:"cacheReadInputTokens"`
	ContextWindow            int64    `json:"contextWindow"`
	CostUSD                  *float64 `json:"costUSD,omitempty"`
}

func (s *claudeSession) handleCompactBoundary(frameOffset uint64) {
	s.stateMu.Lock()
	s.compactCount++
	count := s.compactCount
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	s.emitFact(spi.DriverFact{
		Offset:       s.nextOffset(frameOffset),
		Kind:         spi.DriverFactContextCompacted,
		InstanceID:   s.instanceID,
		RunEpoch:     s.runEpoch,
		ConnEpoch:    s.connEpoch,
		TurnID:       turnID,
		CompactCount: count,
		ObservedAt:   time.Now(),
	})
}

func (s *claudeSession) handleAssistantUsage(frameOffset uint64, raw []byte) {
	var frame struct {
		Message struct {
			Model string            `json:"model"`
			Usage *claudeTokenUsage `json:"usage"`
		} `json:"message"`
		ModelUsage map[string]claudeModelUsageEntry `json:"modelUsage"`
	}
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	model := strings.TrimSpace(frame.Message.Model)
	s.stateMu.Lock()
	if model != "" {
		s.modelName = model
	}
	preferredModel := model
	if preferredModel == "" {
		preferredModel = s.modelName
	}
	turnID := s.activeTurnID
	s.stateMu.Unlock()

	contextWindow := s.recordAndSelectClaudeContextWindow(preferredModel, frame.ModelUsage)
	if frame.Message.Usage == nil {
		return
	}
	inTokens, outTokens, ok := computeClaudeUsageTokens(*frame.Message.Usage)
	if !ok {
		return
	}
	s.stateMu.Lock()
	s.turnLastUsageValid = true
	s.turnLastUsageTurnID = turnID
	s.turnLastInputTokens = inTokens
	s.turnLastOutputTokens = outTokens
	s.stateMu.Unlock()
	s.emitUsageFact(frameOffset, turnID, inTokens, outTokens, contextWindow)
}

func (s *claudeSession) handleResultUsage(frameOffset uint64, turnID spi.TurnID, raw []byte, lastAssistantValid bool, lastAssistantIn, lastAssistantOut int64) {
	var frame struct {
		Usage        *claudeTokenUsage                `json:"usage"`
		ModelUsage   map[string]claudeModelUsageEntry `json:"modelUsage"`
		TotalCostUSD *float64                         `json:"total_cost_usd"`
		CostUSD      *float64                         `json:"cost_usd"`
	}
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	s.stateMu.Lock()
	preferredModel := s.modelName
	s.stateMu.Unlock()

	contextWindow := s.recordAndSelectClaudeContextWindow(preferredModel, frame.ModelUsage)

	// 1. 上下文占用快照（用于 FillRatio）：优先使用本回合最后一次单请求 assistant.message.usage，
	// 仅当本回合无 assistant usage 时回退 result.usage/modelUsage，避免多步工具回合虚高。
	var snapIn, snapOut int64
	var snapOK bool
	if lastAssistantValid {
		snapIn, snapOut, snapOK = lastAssistantIn, lastAssistantOut, true
	} else {
		if frame.Usage != nil {
			snapIn, snapOut, snapOK = computeClaudeUsageTokens(*frame.Usage)
		}
		if !snapOK && len(frame.ModelUsage) > 0 {
			snapIn, snapOut, snapOK = extractClaudeModelUsageTokens(preferredModel, frame.ModelUsage)
		}
	}
	if snapOK {
		s.emitUsageFact(frameOffset, turnID, snapIn, snapOut, contextWindow)
	}

	// 2. 整回合累计计费口径（turn_total）：无论 lastAssistantValid 是否为 true 均独立发射，
	// 完整保留非缓存输入、缓存建、缓存读、输出及原生美元费用，绝不污染 FillRatio。
	billableIn, billableOut, cacheRead, cacheWrite, hasBilling := extractClaudeTurnBilling(frame.Usage, frame.ModelUsage)
	costUSD := extractClaudeResultCostUSD(frame.TotalCostUSD, frame.CostUSD, frame.ModelUsage)
	if hasBilling || (costUSD != nil && *costUSD > 0) {
		s.emitTurnTotalUsageFact(frameOffset, turnID, billableIn, billableOut, cacheRead, cacheWrite, costUSD)
	}
}

func (s *claudeSession) emitUsageFact(frameOffset uint64, turnID spi.TurnID, inTokens, outTokens, contextWindow int64) {
	s.emitFact(spi.DriverFact{
		Offset:        s.nextOffset(frameOffset),
		Kind:          spi.DriverFactUsage,
		InstanceID:    s.instanceID,
		RunEpoch:      s.runEpoch,
		ConnEpoch:     s.connEpoch,
		TurnID:        turnID,
		UsageScope:    spi.UsageScopeContextSnapshot,
		InputTokens:   inTokens,
		OutputTokens:  outTokens,
		ContextWindow: contextWindow,
		ObservedAt:    time.Now(),
	})
}

func (s *claudeSession) emitTurnTotalUsageFact(frameOffset uint64, turnID spi.TurnID, billableIn, billableOut, cacheRead, cacheWrite int64, costUSD *float64) {
	s.emitFact(spi.DriverFact{
		Offset:               s.nextOffset(frameOffset),
		Kind:                 spi.DriverFactUsage,
		InstanceID:           s.instanceID,
		RunEpoch:             s.runEpoch,
		ConnEpoch:            s.connEpoch,
		TurnID:               turnID,
		UsageScope:           spi.UsageScopeTurnTotal,
		BillableInputTokens:  billableIn,
		BillableOutputTokens: billableOut,
		CacheReadTokens:      cacheRead,
		CacheWriteTokens:     cacheWrite,
		CostUSD:              costUSD,
		ObservedAt:           time.Now(),
	})
}

func extractClaudeTurnBilling(usage *claudeTokenUsage, modelUsage map[string]claudeModelUsageEntry) (billableIn, billableOut, cacheRead, cacheWrite int64, ok bool) {
	if usage != nil {
		if usage.InputTokens >= 0 && usage.OutputTokens >= 0 &&
			usage.CacheReadInputTokens >= 0 && usage.CacheCreationInputTokens >= 0 {
			total := usage.InputTokens + usage.OutputTokens + usage.CacheReadInputTokens + usage.CacheCreationInputTokens
			if total > 0 {
				return usage.InputTokens, usage.OutputTokens, usage.CacheReadInputTokens, usage.CacheCreationInputTokens, true
			}
		}
	}
	if len(modelUsage) == 0 {
		return 0, 0, 0, 0, false
	}
	keys := make([]string, 0, len(modelUsage))
	for k := range modelUsage {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		e := modelUsage[k]
		if e.InputTokens < 0 || e.OutputTokens < 0 || e.CacheReadInputTokens < 0 || e.CacheCreationInputTokens < 0 {
			continue
		}
		if e.InputTokens+e.OutputTokens+e.CacheReadInputTokens+e.CacheCreationInputTokens == 0 {
			continue
		}
		billableIn += e.InputTokens
		billableOut += e.OutputTokens
		cacheRead += e.CacheReadInputTokens
		cacheWrite += e.CacheCreationInputTokens
		ok = true
	}
	return billableIn, billableOut, cacheRead, cacheWrite, ok
}

func extractClaudeResultCostUSD(totalCost, legacyCost *float64, modelUsage map[string]claudeModelUsageEntry) *float64 {
	if v, ok := validNonNegCost(totalCost); ok {
		return &v
	}
	if v, ok := validNonNegCost(legacyCost); ok {
		return &v
	}
	if len(modelUsage) == 0 {
		return nil
	}
	var sum float64
	hasAny := false
	for _, e := range modelUsage {
		hasTokens := e.InputTokens > 0 || e.OutputTokens > 0 || e.CacheReadInputTokens > 0 || e.CacheCreationInputTokens > 0
		if v, ok := validNonNegCost(e.CostUSD); ok {
			sum += v
			hasAny = true
		} else if hasTokens {
			// 若存在有效 Token 用量的模型未上报费用，则不拼装残缺总价，保持 nil。
			return nil
		}
	}
	if !hasAny {
		return nil
	}
	return &sum
}

func validNonNegCost(ptr *float64) (float64, bool) {
	if ptr == nil {
		return 0, false
	}
	v := *ptr
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, false
	}
	return v, true
}

func computeClaudeUsageTokens(u claudeTokenUsage) (inputTokens, outputTokens int64, ok bool) {
	if u.InputTokens < 0 || u.CacheCreationInputTokens < 0 || u.CacheReadInputTokens < 0 || u.OutputTokens < 0 {
		return 0, 0, false
	}
	inputTokens = u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens
	outputTokens = u.OutputTokens
	if inputTokens == 0 && outputTokens == 0 {
		return 0, 0, false
	}
	return inputTokens, outputTokens, true
}

func extractClaudeModelUsageTokens(preferredModel string, modelUsage map[string]claudeModelUsageEntry) (inputTokens, outputTokens int64, ok bool) {
	if preferredModel != "" {
		if entry, exists := modelUsage[preferredModel]; exists {
			if in, out, valid := computeClaudeModelEntryTokens(entry); valid {
				return in, out, true
			}
		}
	}
	keys := make([]string, 0, len(modelUsage))
	for k := range modelUsage {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var bestTotal int64
	for _, k := range keys {
		in, out, valid := computeClaudeModelEntryTokens(modelUsage[k])
		if !valid {
			continue
		}
		if !ok || in+out > bestTotal {
			inputTokens, outputTokens, bestTotal, ok = in, out, in+out, true
		}
	}
	return inputTokens, outputTokens, ok
}

func computeClaudeModelEntryTokens(e claudeModelUsageEntry) (inputTokens, outputTokens int64, ok bool) {
	if e.InputTokens < 0 || e.CacheCreationInputTokens < 0 || e.CacheReadInputTokens < 0 || e.OutputTokens < 0 {
		return 0, 0, false
	}
	inputTokens = e.InputTokens + e.CacheCreationInputTokens + e.CacheReadInputTokens
	outputTokens = e.OutputTokens
	if inputTokens == 0 && outputTokens == 0 {
		return 0, 0, false
	}
	return inputTokens, outputTokens, true
}

// recordAndSelectClaudeContextWindow 仅依据原生 modelUsage 上报记录并选择当前会话的真实上下文窗口上限，未知返回 0。
func (s *claudeSession) recordAndSelectClaudeContextWindow(preferredModel string, modelUsage map[string]claudeModelUsageEntry) int64 {
	if len(modelUsage) > 0 {
		keys := make([]string, 0, len(modelUsage))
		for k := range modelUsage {
			keys = append(keys, k)
		}
		slices.Sort(keys)

		s.stateMu.Lock()
		if s.modelContextWindows == nil {
			s.modelContextWindows = make(map[string]int64, len(keys))
		}
		for _, k := range keys {
			if w := modelUsage[k].ContextWindow; w > 0 {
				s.modelContextWindows[k] = w
			}
		}
		s.stateMu.Unlock()

		if preferredModel != "" {
			if entry, exists := modelUsage[preferredModel]; exists && entry.ContextWindow > 0 {
				return entry.ContextWindow
			}
		}
		var bestWindow int64
		var bestTotal int64 = -1
		for _, k := range keys {
			entry := modelUsage[k]
			if entry.ContextWindow <= 0 {
				continue
			}
			total := entry.InputTokens + entry.CacheCreationInputTokens + entry.CacheReadInputTokens + entry.OutputTokens
			if total > bestTotal {
				bestTotal = total
				bestWindow = entry.ContextWindow
			}
		}
		if bestWindow > 0 {
			return bestWindow
		}
	}

	if preferredModel != "" {
		s.stateMu.Lock()
		w := s.modelContextWindows[preferredModel]
		s.stateMu.Unlock()
		return w
	}
	return 0
}
