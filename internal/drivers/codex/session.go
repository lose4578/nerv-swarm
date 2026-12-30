// Package codex 实现面向 codex app-server --stdio 的 M5 HarnessDriver。
package codex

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

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("JSON-RPC 错误(%d): %s", e.Code, e.Message)
}

type rpcEnvelope struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type pendingApproval struct {
	rawID            json.RawMessage
	nativeID         string
	method           string
	amendmentPayload json.RawMessage
	req              spi.PendingNativeRequest
}

type codexUsageTotals struct {
	input       int64
	cachedInput int64
	output      int64
}

type codexSession struct {
	ownerID    string
	nodeID     string
	instanceID string
	runEpoch   uint64
	connEpoch  uint64
	controlRev uint64
	udsPath    string
	threadID   string
	handoffID  string
	model      string
	effort     string

	server *holder.Server
	client *holder.Client

	rpcSeq  atomic.Uint64
	reqGen  atomic.Uint64
	factSeq atomic.Uint64

	rpcMu      sync.Mutex
	rpcWaiters map[string]chan rpcEnvelope

	stateMu                 sync.Mutex
	activeTurnID            spi.TurnID
	openedTurns             map[spi.TurnID]bool
	turnEmittedText         bool
	agentMsgPhases          map[string]string
	commentaryEmitted       map[string]bool
	reasoningItems          map[string]bool
	userMsgItems            map[string]bool
	compactCount            int
	unpairedThreadCompacted map[spi.TurnID]int
	unpairedItemCompacted   map[spi.TurnID]int
	lastSeenTotal           codexUsageTotals
	hasLastSeenTotal        bool
	turnUsageTurnID         spi.TurnID
	turnUsageBase           codexUsageTotals
	turnUsageBaseSet        bool
	pending                 map[string]*pendingApproval
	resolvedWaiters         map[string]chan struct{}
	facts                   *shared.FactBroadcaster
	closed                  bool

	doneCh chan struct{}
}

func newCodexSession(ownerID, nodeID, instanceID string, runEpoch uint64, udsPath string, srv *holder.Server, cli *holder.Client) *codexSession {
	return newCodexSessionFrom(ownerID, nodeID, instanceID, runEpoch, udsPath, srv, cli, 0, "")
}

func newCodexSessionFrom(ownerID, nodeID, instanceID string, runEpoch uint64, udsPath string, srv *holder.Server, cli *holder.Client, lastOffset spi.EventOffset, threadID string) *codexSession {
	s := &codexSession{
		ownerID:         ownerID,
		nodeID:          nodeID,
		instanceID:      instanceID,
		runEpoch:        runEpoch,
		connEpoch:       cli.ConnEpoch(),
		controlRev:      cli.ControlRev(),
		udsPath:         udsPath,
		threadID:        threadID,
		server:          srv,
		client:          cli,
		rpcWaiters:      make(map[string]chan rpcEnvelope),
		openedTurns:     make(map[spi.TurnID]bool),
		pending:         make(map[string]*pendingApproval),
		resolvedWaiters: make(map[string]chan struct{}),
		facts:           shared.NewFactBroadcasterFrom(lastOffset),
		doneCh:          make(chan struct{}),
	}
	if lastOffset > 0 {
		s.factSeq.Store(uint64(lastOffset))
	}
	if cli.ControlRev() > 1 {
		baseSeq := cli.ControlRev() * 100000
		s.rpcSeq.Store(baseSeq)
		s.reqGen.Store(baseSeq)
	}
	go s.readLoop()
	return s
}

func (s *codexSession) readLoop() {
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

	// 连接关闭，唤醒全部等待中的 RPC 调用，避免阻塞死锁
	s.rpcMu.Lock()
	for id, ch := range s.rpcWaiters {
		close(ch)
		delete(s.rpcWaiters, id)
	}
	s.rpcMu.Unlock()
}

func (s *codexSession) handleDownstreamFrame(frame *holderv1.DownstreamEventFrame) {
	raw := frame.GetPayload()
	var env rpcEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return
	}

	hasID := len(env.ID) > 0 && string(env.ID) != "null"
	// 1. 服务端发回的 JSON-RPC 响应（含 id 且无 method）
	if hasID && env.Method == "" {
		idKey := canonicalJSONID(env.ID)
		s.rpcMu.Lock()
		ch, ok := s.rpcWaiters[idKey]
		if ok {
			delete(s.rpcWaiters, idKey)
		}
		s.rpcMu.Unlock()
		if ok {
			ch <- env
			close(ch)
		}
		return
	}

	// 2. 服务端发起的 JSON-RPC 请求（含 id 与 method）：识别命令/补丁审批及 MCP elicitation 请求
	if hasID && env.Method != "" {
		lowerMethod := strings.ToLower(env.Method)
		if strings.Contains(lowerMethod, "approval") || strings.Contains(lowerMethod, "permission") || strings.Contains(lowerMethod, "elicitation") {
			s.handleApprovalRequest(frame.GetOffset(), raw, env)
		}
		return
	}

	// 3. 服务端推送的通知（无 id，有 method）
	if env.Method == "serverRequest/resolved" {
		var params struct {
			RequestID json.RawMessage `json:"requestId"`
		}
		if json.Unmarshal(env.Params, &params) == nil && len(params.RequestID) > 0 {
			reqID := canonicalJSONID(params.RequestID)
			s.stateMu.Lock()
			delete(s.pending, reqID)
			if ch, ok := s.resolvedWaiters[reqID]; ok {
				close(ch)
				delete(s.resolvedWaiters, reqID)
			}
			s.stateMu.Unlock()
		}
		return
	}

	// 隔离 Codex 内部子代理线程通知：当通知携带非空 threadId/thread_id 且与主线程不一致时直接忽略，
	// 防止子代理输出污染正文或提前关闭主线程回合（兼容未填 threadId 的旧 mock 帧）。
	if !s.matchesMainThread(env.Params) {
		return
	}

	switch env.Method {
	case "turn/started":
		var params struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		if json.Unmarshal(env.Params, &params) == nil && params.Turn.ID != "" {
			s.emitTurnOpenedOnce(frame.GetOffset(), spi.TurnID(params.Turn.ID))
		}

	case "turn/completed":
		var params struct {
			ThreadID string `json:"threadId"`
			Turn     struct {
				ID     string          `json:"id"`
				Status string          `json:"status"`
				Error  json.RawMessage `json:"error"`
			} `json:"turn"`
		}
		if err := json.Unmarshal(env.Params, &params); err != nil {
			return
		}
		turnID := spi.TurnID(params.Turn.ID)
		s.stateMu.Lock()
		if turnID == "" {
			turnID = s.activeTurnID
		}
		if s.activeTurnID == turnID {
			s.activeTurnID = ""
		}
		s.turnEmittedText = false
		s.agentMsgPhases = nil
		s.commentaryEmitted = nil
		delete(s.unpairedThreadCompacted, turnID)
		delete(s.unpairedItemCompacted, turnID)
		s.stateMu.Unlock()

		reason := mapCodexTurnStatus(params.Turn.Status)
		errDetail := ""
		if reason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
			errDetail = extractCodexTurnError(params.Turn.Error)
		}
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

	case "item/agentMessage/delta":
		if delta := extractCodexDeltaPayload(env.Params); len(delta) > 0 {
			itemID, phase := s.resolveAgentMessageDeltaPhase(env.Params)
			if phase == "commentary" {
				if itemID != "" {
					s.stateMu.Lock()
					if s.commentaryEmitted == nil {
						s.commentaryEmitted = make(map[string]bool)
					}
					s.commentaryEmitted[itemID] = true
					s.stateMu.Unlock()
				}
				s.emitSurfaceChunk(frame.GetOffset(), "reasoning_delta", delta)
			} else {
				s.stateMu.Lock()
				s.turnEmittedText = true
				s.stateMu.Unlock()
				s.emitSurfaceChunk(frame.GetOffset(), "token_delta", delta)
			}
		}

	case "item/started":
		s.handleCodexItemEvent(frame.GetOffset(), false, env.Params)

	case "item/completed":
		if s.handleCodexContextCompactionItem(frame.GetOffset(), env.Params) {
			return
		}
		s.handleCodexItemEvent(frame.GetOffset(), true, env.Params)

	case "thread/compacted":
		s.handleCodexThreadCompacted(frame.GetOffset(), env.Params)

	case "thread/tokenUsage/updated":
		s.handleCodexTokenUsageUpdated(frame.GetOffset(), env.Params)

	case "item/reasoning/textDelta", "item/reasoning/summaryTextDelta":
		var p struct {
			ItemID string `json:"itemId"`
		}
		if json.Unmarshal(env.Params, &p) == nil && p.ItemID != "" {
			s.stateMu.Lock()
			if s.reasoningItems == nil {
				s.reasoningItems = make(map[string]bool)
			}
			s.reasoningItems[p.ItemID] = true
			s.stateMu.Unlock()
		}
		s.emitSurfaceChunk(frame.GetOffset(), "reasoning_delta", extractCodexDeltaPayload(env.Params))

	case "item/fileChange/outputDelta", "turn/diff/updated", "item/plan/delta":
		if diff := extractCodexDiffText(env.Params); len(diff) > 0 {
			s.emitSurfaceChunk(frame.GetOffset(), "tool_diff", diff)
		}

	case "item/commandExecution/outputDelta", "item/commandExecution/terminalInteraction":
		if txt := extractCodexTerminalText(env.Params); len(txt) > 0 {
			s.emitSurfaceChunk(frame.GetOffset(), "pty_viewport", txt)
		}

	case "error":
		s.handleCodexErrorNotif(frame.GetOffset(), env.Params)
	}
}

func (s *codexSession) setThreadID(id string) {
	s.stateMu.Lock()
	s.threadID = id
	s.stateMu.Unlock()
}

func (s *codexSession) currentThreadID() string {
	s.stateMu.Lock()
	id := s.threadID
	s.stateMu.Unlock()
	return id
}

func (s *codexSession) matchesMainThread(params json.RawMessage) bool {
	mainThreadID := s.currentThreadID()
	if mainThreadID == "" {
		return true
	}
	notifThreadID := extractCodexNotificationThreadID(params)
	if notifThreadID == "" {
		return true
	}
	return notifThreadID == mainThreadID
}

// extractCodexNotificationThreadID 提取通知参数中的线程标识（兼容 threadId 与 thread_id）。
func extractCodexNotificationThreadID(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var p struct {
		ThreadID      string `json:"threadId"`
		ThreadIDSnake string `json:"thread_id"`
	}
	if json.Unmarshal(raw, &p) != nil {
		return ""
	}
	if id := strings.TrimSpace(p.ThreadID); id != "" {
		return id
	}
	return strings.TrimSpace(p.ThreadIDSnake)
}

func (s *codexSession) emitSurfaceChunk(frameOffset uint64, chunkKind string, raw []byte) {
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

func (s *codexSession) handleApprovalRequest(frameOffset uint64, rawPayload []byte, env rpcEnvelope) {
	var params struct {
		Kind               string            `json:"kind"`
		Command            string            `json:"command"`
		Cwd                string            `json:"cwd"`
		AvailableDecisions []json.RawMessage `json:"availableDecisions"`
	}
	_ = json.Unmarshal(env.Params, &params)

	var amendment json.RawMessage
	options := buildCodexPermissionOptions(params.AvailableDecisions, &amendment)
	reqDigest, optsDigest := shared.ComputeRequestKeyDigests(rawPayload, options)

	nativeID := canonicalJSONID(env.ID)
	gen := s.reqGen.Add(1)
	rk := &nervv1.RequestKey{
		OwnerId:           s.ownerID,
		NodeId:            s.nodeID,
		InstanceId:        s.instanceID,
		RunEpoch:          s.runEpoch,
		ConnEpoch:         s.connEpoch,
		NativeRequestId:   nativeID,
		RequestGeneration: gen,
		RequestDigest:     reqDigest,
		OptionsDigest:     optsDigest,
		CardRev:           1,
	}

	summary := env.Method
	if params.Command != "" {
		summary = fmt.Sprintf("%s: %s", env.Method, params.Command)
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

	rawIDCopy := append(json.RawMessage(nil), env.ID...)
	s.stateMu.Lock()
	s.pending[nativeID] = &pendingApproval{
		rawID:            rawIDCopy,
		nativeID:         nativeID,
		method:           env.Method,
		amendmentPayload: amendment,
		req:              pendingReq,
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

func (s *codexSession) emitTurnOpenedOnce(frameOffset uint64, turnID spi.TurnID) {
	if turnID == "" {
		return
	}
	s.stateMu.Lock()
	if s.openedTurns[turnID] {
		s.stateMu.Unlock()
		return
	}
	s.openedTurns[turnID] = true
	s.activeTurnID = turnID
	s.turnEmittedText = false
	s.agentMsgPhases = nil
	s.commentaryEmitted = nil
	s.stateMu.Unlock()

	s.emitFact(spi.DriverFact{
		Offset:     s.nextOffset(frameOffset),
		Kind:       spi.FactTurnOpened,
		InstanceID: s.instanceID,
		RunEpoch:   s.runEpoch,
		ConnEpoch:  s.connEpoch,
		TurnID:     turnID,
		ObservedAt: time.Now(),
	})
}

func (s *codexSession) nextOffset(hint uint64) spi.EventOffset {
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

func (s *codexSession) emitFact(fact spi.DriverFact) {
	s.facts.Emit(fact)
}

func (s *codexSession) subscribe(after spi.EventOffset) spi.DriverFactsStream {
	return s.facts.Subscribe(after)
}

func (s *codexSession) listPending() []spi.PendingNativeRequest {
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

// callRPC 经 holder.WriteUpstream 发送 JSON-RPC 请求并等待同 ID 响应。
func (s *codexSession) callRPC(ctx context.Context, key *nervv1.OpKey, method string, params any) (rpcEnvelope, *holderv1.UpstreamWriteResponse, error) {
	id := s.rpcSeq.Add(1)
	idKey := fmt.Sprintf("%d", id)

	reqObj := map[string]any{
		"id":     id,
		"method": method,
	}
	if params != nil {
		reqObj["params"] = params
	}
	raw, err := json.Marshal(reqObj)
	if err != nil {
		return rpcEnvelope{}, nil, fmt.Errorf("编码 JSON-RPC 请求 %s 失败: %w", method, err)
	}
	raw = append(raw, '\n')

	ch := make(chan rpcEnvelope, 1)
	s.rpcMu.Lock()
	s.rpcWaiters[idKey] = ch
	s.rpcMu.Unlock()

	wResp, err := s.client.WriteUpstream(ctx, key, raw)
	if err != nil {
		s.rpcMu.Lock()
		delete(s.rpcWaiters, idKey)
		s.rpcMu.Unlock()
		return rpcEnvelope{}, nil, err
	}
	if wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN {
		s.rpcMu.Lock()
		delete(s.rpcWaiters, idKey)
		s.rpcMu.Unlock()
		return rpcEnvelope{}, wResp, nil
	}

	select {
	case env, ok := <-ch:
		if !ok {
			return rpcEnvelope{}, wResp, errors.New("等待 JSON-RPC 响应期间 holder 连接已关闭")
		}
		return env, wResp, nil
	case <-ctx.Done():
		s.rpcMu.Lock()
		delete(s.rpcWaiters, idKey)
		s.rpcMu.Unlock()
		return rpcEnvelope{}, wResp, ctx.Err()
	}
}

// sendNotification 发送无 id 的 JSON-RPC 通知帧。
func (s *codexSession) sendNotification(ctx context.Context, key *nervv1.OpKey, method string, params any) (*holderv1.UpstreamWriteResponse, error) {
	reqObj := map[string]any{
		"method": method,
	}
	if params != nil {
		reqObj["params"] = params
	}
	raw, err := json.Marshal(reqObj)
	if err != nil {
		return nil, fmt.Errorf("编码 JSON-RPC 通知 %s 失败: %w", method, err)
	}
	raw = append(raw, '\n')
	return s.client.WriteUpstream(ctx, key, raw)
}

func buildCodexPermissionOptions(available []json.RawMessage, amendmentOut *json.RawMessage) []*nervv1.PermissionOption {
	hasOnce := false
	hasSession := false
	hasAlways := false
	hasDecline := false
	hasCancel := false

	for _, item := range available {
		var s string
		if json.Unmarshal(item, &s) == nil {
			switch s {
			case "accept":
				hasOnce = true
			case "acceptForSession":
				hasSession = true
			case "decline":
				hasDecline = true
			case "cancel":
				hasCancel = true
			}
			continue
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(item, &obj) == nil {
			if _, ok := obj["acceptWithExecpolicyAmendment"]; ok {
				hasAlways = true
				if amendmentOut != nil {
					*amendmentOut = append(json.RawMessage(nil), item...)
				}
			}
		}
	}

	var opts []*nervv1.PermissionOption
	if hasOnce || len(available) == 0 {
		opts = append(opts, &nervv1.PermissionOption{
			OptionId: "allow_once",
			Label:    "仅本次允许 (accept)",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		})
	}
	if hasSession || len(available) == 0 {
		opts = append(opts, &nervv1.PermissionOption{
			OptionId:                "allow_session",
			Label:                   "本会话内允许 (acceptForSession)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
			RequiresSovereignSignoff: true,
		})
	}
	if hasAlways {
		opts = append(opts, &nervv1.PermissionOption{
			OptionId:                "allow_always",
			Label:                   "永久放行策略 (acceptWithExecpolicyAmendment)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE,
			RequiresSovereignSignoff: true,
		})
	}
	if hasDecline {
		opts = append(opts, &nervv1.PermissionOption{
			OptionId: "decline",
			Label:    "拒绝但继续回合 (decline)",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		})
	}
	if hasCancel || len(available) == 0 {
		opts = append(opts, &nervv1.PermissionOption{
			OptionId: "deny",
			Label:    "拒绝并中断 (cancel)",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		})
	}
	return opts
}

func mapCodexTurnStatus(status string) nervv1.TurnCloseReason {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED
	case "interrupted", "cancelled", "canceled":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	case "failed", "error":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
	case "truncated":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED
	default:
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}

func canonicalJSONID(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return strings.TrimSpace(string(raw))
}

// resolveAgentMessageDeltaPhase 提取 item/agentMessage/delta 关联的 itemId 与阶段（commentary / final_answer）。
func (s *codexSession) resolveAgentMessageDeltaPhase(raw json.RawMessage) (string, string) {
	var p struct {
		ItemID      string `json:"itemId"`
		ItemIDSnake string `json:"item_id"`
		Phase       string `json:"phase"`
	}
	_ = json.Unmarshal(raw, &p)
	itemID := strings.TrimSpace(p.ItemID)
	if itemID == "" {
		itemID = strings.TrimSpace(p.ItemIDSnake)
	}
	phase := strings.ToLower(strings.TrimSpace(p.Phase))
	if phase == "" && itemID != "" {
		s.stateMu.Lock()
		phase = s.agentMsgPhases[itemID]
		s.stateMu.Unlock()
	}
	return itemID, phase
}

// extractCodexDeltaPayload 从 codex 增量通知参数提取纯文本载荷，无法解析时回退原字节。
func extractCodexDeltaPayload(raw json.RawMessage) []byte {
	var p struct {
		Delta string `json:"delta"`
		Text  string `json:"text"`
	}
	if json.Unmarshal(raw, &p) == nil {
		if p.Delta != "" {
			return []byte(p.Delta)
		}
		if p.Text != "" {
			return []byte(p.Text)
		}
	}
	return raw
}

// extractCodexTurnError 从 codex turn/completed 的 turn.error 提取可读错误摘要。
func extractCodexTurnError(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed == "{}" {
		return ""
	}
	var asStr string
	if json.Unmarshal(raw, &asStr) == nil {
		return truncateErrorDetail(asStr)
	}
	var obj struct {
		Message           string `json:"message"`
		Error             string `json:"error"`
		Detail            string `json:"detail"`
		AdditionalDetails string `json:"additionalDetails"`
		CodexErrorInfo    any    `json:"codexErrorInfo"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		mainMsg := strings.TrimSpace(obj.Message)
		if mainMsg == "" {
			mainMsg = strings.TrimSpace(obj.Error)
		}
		if mainMsg == "" {
			mainMsg = strings.TrimSpace(obj.Detail)
		}
		extra := strings.TrimSpace(obj.AdditionalDetails)
		if mainMsg != "" && extra != "" && !strings.Contains(mainMsg, extra) {
			return truncateErrorDetail(mainMsg + " (" + extra + ")")
		}
		if mainMsg != "" {
			return truncateErrorDetail(mainMsg)
		}
		if extra != "" {
			return truncateErrorDetail(extra)
		}
		if obj.CodexErrorInfo != nil {
			if b, err := json.Marshal(obj.CodexErrorInfo); err == nil {
				return truncateErrorDetail(string(b))
			}
		}
	}
	return truncateErrorDetail(trimmed)
}

func truncateErrorDetail(s string) string {
	s = strings.TrimSpace(s)
	const maxLen = 512
	if len(s) <= maxLen {
		return s
	}
	r := []rune(s)
	if len(r) > 256 {
		return string(r[:256]) + "..."
	}
	return s[:maxLen]
}

type codexTokenBreakdown struct {
	InputTokens            int64 `json:"inputTokens"`
	InputTokensSnake       int64 `json:"input_tokens"`
	CachedInputTokens      int64 `json:"cachedInputTokens"`
	CachedInputTokensSnake int64 `json:"cached_input_tokens"`
	OutputTokens           int64 `json:"outputTokens"`
	OutputTokensSnake      int64 `json:"output_tokens"`
}

func (b codexTokenBreakdown) normalized() (inputTokens, cachedInputTokens, outputTokens int64, ok bool) {
	in := b.InputTokens
	if in == 0 {
		in = b.InputTokensSnake
	}
	cached := b.CachedInputTokens
	if cached == 0 {
		cached = b.CachedInputTokensSnake
	}
	out := b.OutputTokens
	if out == 0 {
		out = b.OutputTokensSnake
	}
	if in < 0 || cached < 0 || out < 0 || (in == 0 && out == 0) {
		return 0, 0, 0, false
	}
	if cached > in {
		cached = in
	}
	return in, cached, out, true
}

type codexThreadTokenUsage struct {
	Last                    *codexTokenBreakdown `json:"last"`
	Total                   *codexTokenBreakdown `json:"total"`
	ModelContextWindow      *int64               `json:"modelContextWindow"`
	ModelContextWindowSnake *int64               `json:"model_context_window"`
}

func (s *codexSession) handleCodexThreadCompacted(frameOffset uint64, rawParams json.RawMessage) {
	var p struct {
		TurnID      string `json:"turnId"`
		TurnIDSnake string `json:"turn_id"`
	}
	_ = json.Unmarshal(rawParams, &p)
	turnID := spi.TurnID(strings.TrimSpace(p.TurnID))
	if turnID == "" {
		turnID = spi.TurnID(strings.TrimSpace(p.TurnIDSnake))
	}
	s.emitCodexCompacted(frameOffset, turnID, false)
}

func (s *codexSession) handleCodexContextCompactionItem(frameOffset uint64, rawParams json.RawMessage) bool {
	var p struct {
		TurnID      string `json:"turnId"`
		TurnIDSnake string `json:"turn_id"`
		Item        struct {
			Type string `json:"type"`
		} `json:"item"`
	}
	if json.Unmarshal(rawParams, &p) != nil || p.Item.Type != "contextCompaction" {
		return false
	}
	turnID := spi.TurnID(strings.TrimSpace(p.TurnID))
	if turnID == "" {
		turnID = spi.TurnID(strings.TrimSpace(p.TurnIDSnake))
	}
	s.emitCodexCompacted(frameOffset, turnID, true)
	return true
}

func (s *codexSession) emitCodexCompacted(frameOffset uint64, turnHint spi.TurnID, fromItem bool) {
	s.stateMu.Lock()
	turnID := turnHint
	if turnID == "" {
		turnID = s.activeTurnID
	}
	// 当同回合同时收到新版 item/completed(contextCompaction) 与弃用通知 thread/compacted 时对称配对去重，避免单次压缩双计。
	if turnID != "" {
		if fromItem {
			if s.unpairedThreadCompacted[turnID] > 0 {
				s.unpairedThreadCompacted[turnID]--
				s.stateMu.Unlock()
				return
			}
			if s.unpairedItemCompacted == nil {
				s.unpairedItemCompacted = make(map[spi.TurnID]int)
			}
			s.unpairedItemCompacted[turnID]++
		} else {
			if s.unpairedItemCompacted[turnID] > 0 {
				s.unpairedItemCompacted[turnID]--
				s.stateMu.Unlock()
				return
			}
			if s.unpairedThreadCompacted == nil {
				s.unpairedThreadCompacted = make(map[spi.TurnID]int)
			}
			s.unpairedThreadCompacted[turnID]++
		}
	}
	s.compactCount++
	count := s.compactCount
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

func (s *codexSession) handleCodexTokenUsageUpdated(frameOffset uint64, rawParams json.RawMessage) {
	var p struct {
		TurnID          string                 `json:"turnId"`
		TurnIDSnake     string                 `json:"turn_id"`
		TokenUsage      *codexThreadTokenUsage `json:"tokenUsage"`
		TokenUsageSnake *codexThreadTokenUsage `json:"token_usage"`
	}
	if json.Unmarshal(rawParams, &p) != nil {
		return
	}
	usage := p.TokenUsage
	if usage == nil {
		usage = p.TokenUsageSnake
	}
	if usage == nil {
		return
	}

	var ctxWindow int64
	if usage.ModelContextWindow != nil && *usage.ModelContextWindow > 0 {
		ctxWindow = *usage.ModelContextWindow
	} else if usage.ModelContextWindowSnake != nil && *usage.ModelContextWindowSnake > 0 {
		ctxWindow = *usage.ModelContextWindowSnake
	}

	turnID := spi.TurnID(strings.TrimSpace(p.TurnID))
	if turnID == "" {
		turnID = spi.TurnID(strings.TrimSpace(p.TurnIDSnake))
	}
	if turnID == "" {
		s.stateMu.Lock()
		turnID = s.activeTurnID
		s.stateMu.Unlock()
	}

	// 1. 上下文占用快照（context_snapshot）：优先采用 usage.Last（最近一次模型调用实时占用），
	// 若 last 缺失或全零再回退 usage.Total。
	var snapIn, snapOut int64
	var snapOK bool
	if usage.Last != nil {
		snapIn, _, snapOut, snapOK = usage.Last.normalized()
	}
	var totIn, totCached, totOut int64
	var totOK bool
	if usage.Total != nil {
		totIn, totCached, totOut, totOK = usage.Total.normalized()
	}
	if !snapOK && totOK {
		snapIn, snapOut, snapOK = totIn, totOut, true
	}
	if snapOK {
		s.emitFact(spi.DriverFact{
			Offset:        s.nextOffset(frameOffset),
			Kind:          spi.DriverFactUsage,
			InstanceID:    s.instanceID,
			RunEpoch:      s.runEpoch,
			ConnEpoch:     s.connEpoch,
			TurnID:        turnID,
			UsageScope:    spi.UsageScopeContextSnapshot,
			InputTokens:   snapIn,
			OutputTokens:  snapOut,
			ContextWindow: ctxWindow,
			ObservedAt:    time.Now(),
		})
	}

	// 2. 整回合累计计费口径（turn_total）：usage.Total 为线程累计值，按 turnID 基线求本回合增量，
	// 同回合内多次更新以同一基线重算（供下游按 TurnID 覆盖），跨回合切基线防止双计。
	if totOK {
		s.stateMu.Lock()
		if !s.turnUsageBaseSet || (turnID != "" && turnID != s.turnUsageTurnID) {
			if s.hasLastSeenTotal && totIn >= s.lastSeenTotal.input && totOut >= s.lastSeenTotal.output {
				s.turnUsageBase = s.lastSeenTotal
			} else {
				s.turnUsageBase = codexUsageTotals{}
			}
			s.turnUsageTurnID = turnID
			s.turnUsageBaseSet = true
		}
		if totIn < s.turnUsageBase.input || totOut < s.turnUsageBase.output {
			s.turnUsageBase = codexUsageTotals{}
		}
		deltaIn := totIn - s.turnUsageBase.input
		deltaOut := totOut - s.turnUsageBase.output
		deltaCached := totCached - s.turnUsageBase.cachedInput
		if deltaCached < 0 {
			deltaCached = 0
		}
		if deltaCached > deltaIn {
			deltaCached = deltaIn
		}
		billableIn := deltaIn - deltaCached
		s.lastSeenTotal = codexUsageTotals{
			input:       totIn,
			cachedInput: totCached,
			output:      totOut,
		}
		s.hasLastSeenTotal = true
		s.stateMu.Unlock()

		if deltaIn > 0 || deltaOut > 0 {
			s.emitFact(spi.DriverFact{
				Offset:               s.nextOffset(frameOffset),
				Kind:                 spi.DriverFactUsage,
				InstanceID:           s.instanceID,
				RunEpoch:             s.runEpoch,
				ConnEpoch:            s.connEpoch,
				TurnID:               turnID,
				UsageScope:           spi.UsageScopeTurnTotal,
				BillableInputTokens:  billableIn,
				BillableOutputTokens: deltaOut,
				CacheReadTokens:      deltaCached,
				ObservedAt:           time.Now(),
			})
		}
	}
}
