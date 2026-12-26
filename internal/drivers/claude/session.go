// Package claude 实现面向 claude stream-json 无头模式的 M5 HarnessDriver。
package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

type streamFrame struct {
	Type      string          `json:"type"`
	Subtype   string          `json:"subtype,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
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

	stateMu         sync.Mutex
	activeTurnID    spi.TurnID
	cancelRequested bool
	pending         map[string]*pendingPermission
	facts           *shared.FactBroadcaster

	doneCh chan struct{}
}

func newClaudeSession(ownerID, nodeID, instanceID string, runEpoch uint64, mcpConfigPath, udsPath string, srv *holder.Server, cli *holder.Client) *claudeSession {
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
		facts:         shared.NewFactBroadcaster(),
		doneCh:        make(chan struct{}),
	}
	go s.readLoop()
	return s
}

func (s *claudeSession) resolveInit(out initOutcome) {
	s.initOnce.Do(func() {
		if out.sessionID != "" {
			s.stateMu.Lock()
			s.sessionID = out.sessionID
			s.stateMu.Unlock()
		}
		s.initCh <- out
		close(s.initCh)
	})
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
		if sf.Subtype == "init" {
			sid := sf.SessionID
			if sid == "" {
				sid = s.instanceID
			}
			s.resolveInit(initOutcome{sessionID: sid})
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

	case "assistant", "stream_event":
		chunkKind := "token_delta"
		if strings.Contains(string(raw), `"tool_use"`) || strings.Contains(string(raw), `"tool_result"`) {
			chunkKind = "tool_diff"
		}
		if payload := shared.BoundSurfacePayload(raw); len(payload) > 0 {
			s.stateMu.Lock()
			turnID := s.activeTurnID
			s.stateMu.Unlock()
			s.emitFact(spi.DriverFact{
				Offset:           s.nextOffset(frame.GetOffset()),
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

	case "result":
		// 若尚未收到 system/init 且直接收到错误 result（如 --resume 传非法 session_id），立即解除 init 等待
		if sf.IsError && sf.Subtype == "error_during_execution" {
			errMsg := sf.Result
			if errMsg == "" && len(sf.Errors) > 0 {
				errMsg = strings.Join(sf.Errors, "; ")
			}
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
		s.activeTurnID = ""
		s.cancelRequested = false
		s.stateMu.Unlock()

		reason := mapClaudeResultSubtype(sf.Subtype, sf.IsError, wasCancelled)
		s.emitFact(spi.DriverFact{
			Offset:      s.nextOffset(frame.GetOffset()),
			Kind:        spi.FactTurnClosed,
			InstanceID:  s.instanceID,
			RunEpoch:    s.runEpoch,
			ConnEpoch:   s.connEpoch,
			TurnID:      turnID,
			CloseReason: reason,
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
			// 若 mock 仅回复 control_response(initialize) 而未额外吐 system/init，也视作就绪
			s.resolveInit(initOutcome{sessionID: s.instanceID})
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
