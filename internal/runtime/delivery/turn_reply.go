package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// MaxTurnReplyBytes 单回合自动桥接回板的助手正文上限（64 KiB），防超长输出撑爆内存与消息流。
const MaxTurnReplyBytes = 64 * 1024

// TurnAutoReply 描述回合结束时触发自动桥接回板或失败可见汇报的上下文载荷。
type TurnAutoReply struct {
	AgentID       string
	OwnerID       string
	NodeID        string
	SwarmID       string
	InstanceID    string
	RunEpoch      uint64
	DeliveryID    string
	TurnID        string
	ScopeRef      string
	Channel       string
	TriggerFrom   string
	CloseReason   nervv1.TurnCloseReason
	ErrorDetail   string
	AssistantText string
	PostedByTool  bool
}

type turnTarget struct {
	deliveryID  string
	scopeRef    string
	channel     string
	triggerFrom string
	swarmID     string
	controlOnly bool
	ambiguous   bool
}

type turnTrack struct {
	turnID        string
	target        turnTarget
	hasTarget     bool
	text          strings.Builder
	posted        bool
	parked        bool
	segmentBroken bool
}

type agentTurnState struct {
	activeTurnID     string
	pending          *turnTrack
	turns            map[string]*turnTrack
	postedBeforeOpen bool
	parkedBeforeOpen bool
	cancelledTurns   map[string]bool
	cancelRequested  bool
}

// SetOnTurnAutoReply 线程安全地注册或替换回合结束自动回板/失败汇报回调。
func (r *Runner) SetOnTurnAutoReply(fn func(ctx context.Context, reply TurnAutoReply)) {
	r.turnMu.Lock()
	r.onTurnAutoReply = fn
	r.turnMu.Unlock()
}

// SetOnAgentStateChanged 线程安全地注册或替换轻量 Agent 状态变更回调（在状态变更/回合开闭/阻塞时触发），
// 供组合根即时将节点运行态同步至 Hub KV。
func (r *Runner) SetOnAgentStateChanged(fn func(agentID string)) {
	r.stateCbMu.Lock()
	r.onAgentStateChanged = fn
	r.stateCbMu.Unlock()
}

// MarkTurnPosted 标记目标 Agent 指定回合已主动通过 board_post / dm_send 回板，避免回合结束时重复自动发帖。
// 当 turnID 为空时（如经 HTTP MCP 代理仅携带 AgentID），自动归因至该 Agent 当前活跃或在途回合。
func (r *Runner) MarkTurnPosted(agentID, turnID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.ensureAgentTurnStateLocked(agentID)
	if turnID != "" {
		track := st.turns[turnID]
		if track == nil {
			if st.pending != nil {
				track = st.pending
				st.pending = nil
				track.turnID = turnID
			} else {
				track = &turnTrack{turnID: turnID}
			}
			st.turns[turnID] = track
		}
		track.posted = true
		return
	}

	marked := false
	if st.activeTurnID != "" {
		if track := st.turns[st.activeTurnID]; track != nil {
			track.posted = true
			marked = true
		}
	}
	if st.pending != nil {
		st.pending.posted = true
		marked = true
	}
	if !marked {
		st.postedBeforeOpen = true
	}
}

// MarkAgentPosted 标记目标 Agent 当前回合已主动回板（等价于 MarkTurnPosted(agentID, "")）。
func (r *Runner) MarkAgentPosted(agentID string) {
	r.MarkTurnPosted(agentID, "")
}

// MarkTurnParked 标记目标 Agent 指定回合已主动调用 swarm_park 进入静默/休眠，抑制回合结束时自动回板刷屏。
func (r *Runner) MarkTurnParked(agentID, turnID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.ensureAgentTurnStateLocked(agentID)
	if turnID != "" {
		track := st.turns[turnID]
		if track == nil {
			if st.pending != nil {
				track = st.pending
				st.pending = nil
				track.turnID = turnID
			} else {
				track = &turnTrack{turnID: turnID}
			}
			st.turns[turnID] = track
		}
		track.parked = true
		return
	}

	marked := false
	if st.activeTurnID != "" {
		if track := st.turns[st.activeTurnID]; track != nil {
			track.parked = true
			marked = true
		}
	}
	if st.pending != nil {
		st.pending.parked = true
		marked = true
	}
	if !marked {
		st.parkedBeforeOpen = true
	}
}

func (r *Runner) markTurnSegmentBoundary(agentID, turnID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.turnStates[agentID]
	if st == nil {
		return
	}
	tid := turnID
	if tid == "" {
		tid = st.activeTurnID
	}
	var track *turnTrack
	if tid != "" {
		track = st.turns[tid]
	}
	if track == nil {
		track = st.pending
	}
	if track != nil && track.text.Len() > 0 {
		track.segmentBroken = true
	}
}

func (r *Runner) markTurnCancelled(agentID, turnID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.ensureAgentTurnStateLocked(agentID)
	if st.cancelledTurns == nil {
		st.cancelledTurns = make(map[string]bool)
	}
	if turnID != "" {
		st.cancelledTurns[turnID] = true
	}
	if st.activeTurnID != "" {
		st.cancelledTurns[st.activeTurnID] = true
	}
	if turnID == "" {
		st.cancelRequested = true
	}
}

func (r *Runner) unmarkTurnCancelled(agentID, turnID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.turnStates[agentID]
	if st == nil {
		return
	}
	if turnID != "" {
		delete(st.cancelledTurns, turnID)
	}
	if turnID == "" {
		st.cancelRequested = false
	}
}

func (r *Runner) consumeTurnCancelled(agentID, turnID string) bool {
	if agentID == "" {
		return false
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.turnStates[agentID]
	if st == nil {
		return false
	}
	matched := st.cancelRequested
	if turnID != "" && st.cancelledTurns[turnID] {
		matched = true
		delete(st.cancelledTurns, turnID)
	}
	st.cancelRequested = false
	return matched
}

// ActiveTurnChannel 返回指定 Agent 当前活跃或在途回合的触发频道，无活跃回合或未记录频道时返回空串。
func (r *Runner) ActiveTurnChannel(agentID, turnID string) string {
	if agentID == "" {
		return ""
	}
	r.turnMu.RLock()
	defer r.turnMu.RUnlock()

	st := r.turnStates[agentID]
	if st == nil {
		return ""
	}
	if turnID != "" {
		if track := st.turns[turnID]; track != nil && track.hasTarget && track.target.channel != "" {
			return track.target.channel
		}
	}
	if st.activeTurnID != "" {
		if track := st.turns[st.activeTurnID]; track != nil && track.hasTarget && track.target.channel != "" {
			return track.target.channel
		}
	}
	if st.pending != nil && st.pending.hasTarget && st.pending.target.channel != "" {
		return st.pending.target.channel
	}
	return ""
}

func (r *Runner) ensureAgentTurnStateLocked(agentID string) *agentTurnState {
	st := r.turnStates[agentID]
	if st == nil {
		st = &agentTurnState{
			turns:          make(map[string]*turnTrack),
			cancelledTurns: make(map[string]bool),
		}
		r.turnStates[agentID] = st
	}
	return st
}

func (r *Runner) recordDispatchTarget(agentID string, target turnTarget) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	st := r.ensureAgentTurnStateLocked(agentID)
	st.pending = &turnTrack{
		target:    target,
		hasTarget: true,
	}
	st.postedBeforeOpen = false
	st.parkedBeforeOpen = false
	st.cancelRequested = false
	r.turnMu.Unlock()
}

func (r *Runner) clearPendingDispatch(agentID, deliveryID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	if st := r.turnStates[agentID]; st != nil && st.pending != nil {
		if deliveryID == "" || st.pending.target.deliveryID == deliveryID {
			st.pending = nil
		}
	}
	r.turnMu.Unlock()
}

func (r *Runner) onTurnOpenedTrack(agentID, turnID string) {
	if agentID == "" || turnID == "" {
		return
	}
	r.turnMu.Lock()
	st := r.ensureAgentTurnStateLocked(agentID)
	if existing := st.turns[turnID]; existing != nil {
		if !existing.hasTarget && st.pending != nil {
			mergePendingIntoTrack(existing, st.pending)
			st.pending = nil
		}
	} else if st.pending != nil {
		track := st.pending
		st.pending = nil
		track.turnID = turnID
		st.turns[turnID] = track
	} else {
		st.turns[turnID] = &turnTrack{turnID: turnID}
	}
	if st.postedBeforeOpen {
		st.turns[turnID].posted = true
		st.postedBeforeOpen = false
	}
	if st.parkedBeforeOpen {
		st.turns[turnID].parked = true
		st.parkedBeforeOpen = false
	}
	st.activeTurnID = turnID
	r.turnMu.Unlock()
}

func (r *Runner) appendTurnSurfaceChunk(agentID, turnID, chunkKind string, payload []byte) {
	if agentID == "" {
		return
	}
	// 非正文活动块（工具调用/结果/思维链/终端输出等）标志着前后输出分段边界，避免两段话首尾粘连。
	if chunkKind != "token_delta" {
		switch chunkKind {
		case "tool_call", "tool_result", "tool_diff", "pty_viewport", "reasoning_delta", "turn_event":
			r.markTurnSegmentBoundary(agentID, turnID)
		}
		return
	}
	if len(payload) == 0 {
		return
	}
	txt := extractAssistantChunkText(payload)
	if txt == "" {
		return
	}
	isStandaloneBlock := isStandaloneAssistantChunk(payload)

	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.ensureAgentTurnStateLocked(agentID)
	tid := turnID
	if tid == "" {
		tid = st.activeTurnID
	}
	var track *turnTrack
	if tid != "" {
		track = st.turns[tid]
		if track == nil {
			if st.pending != nil {
				track = st.pending
				st.pending = nil
				track.turnID = tid
				if st.activeTurnID == "" {
					st.activeTurnID = tid
				}
			} else {
				track = &turnTrack{turnID: tid}
			}
			if st.postedBeforeOpen {
				track.posted = true
				st.postedBeforeOpen = false
			}
			if st.parkedBeforeOpen {
				track.parked = true
				st.parkedBeforeOpen = false
			}
			st.turns[tid] = track
		}
	} else {
		if st.pending == nil {
			st.pending = &turnTrack{}
		}
		track = st.pending
	}
	if (track.segmentBroken || isStandaloneBlock) && track.text.Len() > 0 {
		existing := track.text.String()
		if !strings.HasSuffix(existing, "\n") && !strings.HasPrefix(txt, "\n") {
			appendBoundedUTF8(&track.text, "\n", MaxTurnReplyBytes)
		}
		track.segmentBroken = false
	}
	appendBoundedUTF8(&track.text, txt, MaxTurnReplyBytes)
}

func (r *Runner) finishTurnTrack(agentID, turnID string) (turnTarget, string, bool, bool) {
	if agentID == "" {
		return turnTarget{}, "", false, false
	}
	r.turnMu.Lock()
	defer r.turnMu.Unlock()

	st := r.turnStates[agentID]
	if st == nil {
		return turnTarget{}, "", false, false
	}
	tid := turnID
	if tid == "" {
		tid = st.activeTurnID
	}
	var track *turnTrack
	if tid != "" {
		track = st.turns[tid]
		delete(st.turns, tid)
		if st.activeTurnID == tid {
			st.activeTurnID = ""
		}
	}
	if track == nil && st.pending != nil {
		track = st.pending
		st.pending = nil
	} else if track != nil && !track.hasTarget && st.pending != nil {
		mergePendingIntoTrack(track, st.pending)
		st.pending = nil
	}

	posted := st.postedBeforeOpen
	st.postedBeforeOpen = false
	parked := st.parkedBeforeOpen
	st.parkedBeforeOpen = false
	if track == nil {
		return turnTarget{}, "", posted, parked
	}
	posted = posted || track.posted
	parked = parked || track.parked
	return track.target, track.text.String(), posted, parked
}

func (r *Runner) clearAgentTurnTracks(agentID string) {
	if agentID == "" {
		return
	}
	r.turnMu.Lock()
	delete(r.turnStates, agentID)
	r.turnMu.Unlock()
}

func (r *Runner) emitTurnAutoReply(ctx context.Context, reply TurnAutoReply) {
	r.turnMu.RLock()
	cb := r.onTurnAutoReply
	r.turnMu.RUnlock()
	if cb == nil {
		return
	}
	cb(ctx, reply)
}

func mergePendingIntoTrack(dst, pending *turnTrack) {
	if dst == nil || pending == nil {
		return
	}
	if !dst.hasTarget && pending.hasTarget {
		dst.target = pending.target
		dst.hasTarget = true
	}
	dst.posted = dst.posted || pending.posted
	dst.parked = dst.parked || pending.parked
	if pending.text.Len() > 0 && dst.text.Len() == 0 {
		dst.text.WriteString(pending.text.String())
		dst.segmentBroken = pending.segmentBroken
	}
}

// extractBatchTarget 从即将投递的收件箱批次提取本轮回板目标 (scopeRef, channel, triggerFrom, swarmID)。
// 若批次同时混合多个不同作用域或频道（如 board 与 room、公开板与 DM），标记 ambiguous=true 以抑制跨作用域错投。
func extractBatchTarget(rows []inboxRow, deliveryID, swarmID, authorityID string) turnTarget {
	target := turnTarget{
		deliveryID: deliveryID,
		swarmID:    swarmID,
	}
	seenKeys := make(map[string]struct{})
	hasExplicit := false
	for _, row := range rows {
		if row.IsControl || IsBootstrapContextFrame(row.Frame) {
			continue
		}
		if strings.HasPrefix(row.ScopeRef, "board://") || strings.HasPrefix(row.ScopeRef, "room://") {
			hasExplicit = true
			ch := FrameChannel(row.Frame)
			normCh := ch
			if normCh == "" && strings.HasPrefix(row.ScopeRef, "board://") {
				normCh = "main"
			}
			seenKeys[row.ScopeRef+"\x1f"+normCh] = struct{}{}
			target.scopeRef = row.ScopeRef
			target.channel = ch
			target.triggerFrom = row.Frame.GetFrom()
		}
	}
	if hasExplicit {
		if len(seenKeys) > 1 {
			target.scopeRef = ""
			target.channel = ""
			target.triggerFrom = ""
			target.ambiguous = true
		}
		return target
	}
	// 无显式 board:// 或 room:// 时，检查是否包含非控制业务帧（如测试/Steer 直接投递）并回退本群看板。
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if row.IsControl || IsBootstrapContextFrame(row.Frame) {
			continue
		}
		if swarmID != "" && authorityID != "" {
			target.scopeRef = fmt.Sprintf("board://%s/%s/1", authorityID, swarmID)
			target.channel = FrameChannel(row.Frame)
			target.triggerFrom = row.Frame.GetFrom()
			return target
		}
	}
	target.controlOnly = true
	return target
}

// formatInboxRowPayload 为来自看板/会议室/私信的入模消息补充单行结构化上下文头，
// 保留原始正文且跳过 Turn-0 角色卡、交接快照与系统控制帧。
func formatInboxRowPayload(row inboxRow) []byte {
	f := row.Frame
	if f == nil {
		return nil
	}
	raw := f.GetPayload()
	if row.IsControl || IsBootstrapContextFrame(f) {
		return raw
	}
	if !strings.HasPrefix(row.ScopeRef, "board://") && !strings.HasPrefix(row.ScopeRef, "room://") {
		return raw
	}
	trimmed := bytes.TrimLeft(raw, " \t\r\n")
	if bytes.HasPrefix(trimmed, []byte("[nerv.")) || bytes.HasPrefix(trimmed, []byte("[handoff:")) {
		return raw
	}

	var hdr strings.Builder
	hdr.WriteString("[nerv.message scope=")
	hdr.WriteString(row.ScopeRef)
	eventURI := strings.TrimSpace(row.EventURI)
	if eventURI == "" {
		eventURI = strings.TrimSpace(f.GetEventUri())
	}
	if eventURI != "" {
		hdr.WriteString(" uri=")
		hdr.WriteString(eventURI)
	}
	if ch := FrameChannel(f); ch != "" {
		hdr.WriteString(" channel=")
		hdr.WriteString(ch)
	}
	if row.Seq > 0 {
		fmt.Fprintf(&hdr, " seq=#%d", row.Seq)
	}
	if from := strings.TrimSpace(f.GetFrom()); from != "" {
		hdr.WriteString(" from=")
		hdr.WriteString(from)
	}
	hdr.WriteString("]\n")

	out := make([]byte, 0, hdr.Len()+len(raw))
	out = append(out, hdr.String()...)
	out = append(out, raw...)
	if maxBytes := f.GetMaxBytes(); maxBytes > 0 && uint32(len(out)) > maxBytes {
		return raw
	}
	return out
}

func isStandaloneAssistantChunk(payload []byte) bool {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var obj struct {
		Type string `json:"type"`
	}
	return json.Unmarshal(trimmed, &obj) == nil && obj.Type == "assistant"
}

// extractAssistantChunkText 从 FactSurfaceChunk(token_delta) 提取纯助手正文文本，
// 严格过滤思维链、工具调用与控制元事件，防协议噪音混入对话板。
func extractAssistantChunkText(payload []byte) string {
	if len(payload) == 0 {
		return ""
	}
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return ""
	}
	// 非 JSON 对象（如驱动已抽取的纯文本或 SDK 文本输出）直接原样保留。
	if trimmed[0] != '{' {
		return string(payload)
	}
	var generic map[string]json.RawMessage
	if json.Unmarshal(trimmed, &generic) != nil {
		return string(payload)
	}

	// 1. ACP session/update 原始 JSON
	if rawUpd, ok := generic["update"]; ok {
		var upd struct {
			SessionUpdate string `json:"sessionUpdate"`
			Content       struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if json.Unmarshal(rawUpd, &upd) == nil {
			if upd.SessionUpdate != "" && upd.SessionUpdate != "agent_message_chunk" {
				return ""
			}
			if upd.Content.Type != "" && upd.Content.Type != "text" {
				return ""
			}
			return upd.Content.Text
		}
		return ""
	}

	// 2. Claude stream_event / assistant 原始 JSON
	if rawType, ok := generic["type"]; ok {
		var typ string
		if json.Unmarshal(rawType, &typ) == nil {
			switch typ {
			case "stream_event":
				var ev struct {
					Event struct {
						Delta struct {
							Type string `json:"type"`
							Text string `json:"text"`
						} `json:"delta"`
					} `json:"event"`
				}
				if json.Unmarshal(trimmed, &ev) == nil && ev.Event.Delta.Type == "text_delta" {
					return ev.Event.Delta.Text
				}
				return ""
			case "assistant":
				var msg struct {
					Message struct {
						Content []struct {
							Type string `json:"type"`
							Text string `json:"text"`
						} `json:"content"`
					} `json:"message"`
				}
				if json.Unmarshal(trimmed, &msg) == nil {
					var parts []string
					for _, b := range msg.Message.Content {
						if b.Type == "text" && b.Text != "" {
							parts = append(parts, b.Text)
						}
					}
					return strings.Join(parts, "\n")
				}
				return ""
			case "tool_use", "tool_result", "thinking", "reasoning":
				return ""
			}
		}
	}

	// 3. OpenCode message.part.updated 原始 JSON
	if rawPart, ok := generic["part"]; ok {
		var part struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(rawPart, &part) == nil {
			if part.Type == "text" {
				return part.Text
			}
			return ""
		}
		return ""
	}

	// 4. Codex / OpenCode / Pi 通用文本增量 JSON
	var simple struct {
		Field string `json:"field"`
		Delta string `json:"delta"`
		Text  string `json:"text"`
	}
	if json.Unmarshal(trimmed, &simple) == nil {
		if simple.Field != "" && simple.Field != "text" {
			return ""
		}
		if simple.Delta != "" {
			return simple.Delta
		}
		if simple.Text != "" {
			return simple.Text
		}
	}
	return ""
}

func appendBoundedUTF8(b *strings.Builder, s string, limit int) {
	rem := limit - b.Len()
	if rem <= 0 || s == "" {
		return
	}
	if len(s) <= rem {
		b.WriteString(s)
		return
	}
	// 按 UTF-8 字符边界截断，避免切坏中文多字节序列。
	cut := rem
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	if cut > 0 {
		b.WriteString(s[:cut])
	}
}
