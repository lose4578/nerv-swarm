package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	headerLastEventID = "Last-Event-ID"
	defaultTraceTail  = 100
	maxTraceTail      = core.DefaultTraceBufferSize
)

// SSESnapshotPayload 描述 GET /v1/swarms/{id}/events 在 Last-Event-ID 补发完成后推送的一帧状态同步快照。
type SSESnapshotPayload struct {
	SwarmID string           `json:"swarm_id"`
	Agents  []core.AgentInfo `json:"agents"`
	Debates []core.Debate    `json:"debates"`
	Rooms   []core.Room      `json:"rooms"`
	Head    int64            `json:"head"`
}

// handleGlobalEvents 提供 GET /v1/events 全局级实时 SSE 事件流（订阅全部蜂群）。
// 仅推送实时 message|agent_state|swarm|debate|arbiter|room|forum 事件与 : ping 心跳，不回放历史消息。
func (s *Server) handleGlobalEvents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unsupported", "当前 HTTP 响应写入器不支持流式刷新")
		return
	}

	select {
	case <-s.closeCh:
		writeError(w, http.StatusServiceUnavailable, "server_closed", "服务正在关闭，拒绝新的事件流订阅")
		return
	default:
	}

	evCh, unsubscribe := s.bus.Subscribe("")
	defer unsubscribe()

	s.activeStreams.Add(1)
	defer s.activeStreams.Add(-1)

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ticker := time.NewTicker(s.sseHeartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, ok := <-evCh:
			if !ok {
				return
			}
			if !isSupportedSSEEventKind(ev.Kind) {
				continue
			}
			if err := writeSSEEvent(w, ev); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// handleSwarmEvents 提供 GET /v1/swarms/{id}/events 实时 SSE 事件流。
// 先订阅 EventBus 再按 Last-Event-ID 补发历史消息，避免断连重连期间丢消息或重复推送；
// 同时支持可配置心跳注释（: ping\n\n）与客户端断连/服务关停时的零泄漏资源回收。
func (s *Server) handleSwarmEvents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	if swarmID == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 不能为空")
		return
	}

	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}

	lastSeq, hasLastEventID, err := parseLastEventID(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unsupported", "当前 HTTP 响应写入器不支持流式刷新")
		return
	}

	select {
	case <-s.closeCh:
		writeError(w, http.StatusServiceUnavailable, "server_closed", "服务正在关闭，拒绝新的事件流订阅")
		return
	default:
	}

	// 必须先订阅实时总线再读取历史回放，消除订阅空窗导致的漏消息竞态；
	// 订阅全局流并在下方按当前 swarmID 过滤，以同时透传不绑定特定蜂群的全局 event: forum。
	evCh, unsubscribe := s.bus.Subscribe("")
	defer unsubscribe()

	s.activeStreams.Add(1)
	defer s.activeStreams.Add(-1)

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	highWaterSeq := lastSeq
	if hasLastEventID {
		var replayErr error
		highWaterSeq, replayErr = s.replayMissedMessages(ctx, w, flusher, swarmID, lastSeq)
		if replayErr != nil {
			return
		}
		if snapErr := s.writeSwarmSnapshotFrame(ctx, w, flusher, swarmID, highWaterSeq); snapErr != nil {
			return
		}
	}

	ticker := time.NewTicker(s.sseHeartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, ok := <-evCh:
			if !ok {
				return
			}
			if !isSupportedSSEEventKind(ev.Kind) {
				continue
			}
			// 仅放行当前蜂群事件，以及未绑定特定蜂群的全局论坛事件（SwarmID == ""）。
			if ev.SwarmID != swarmID && !(ev.Kind == core.BusEventForum && ev.SwarmID == "") {
				continue
			}
			if ev.Kind == core.BusEventMessage {
				seq := eventMessageSeq(ev)
				if seq > 0 && seq <= highWaterSeq {
					continue
				}
				if seq > highWaterSeq {
					highWaterSeq = seq
				}
			}
			if err := writeSSEEvent(w, ev); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// replayMissedMessages 按游标分页补发 seq > lastSeq 的全部历史消息，遵循截断游标铁律。
func (s *Server) replayMissedMessages(ctx context.Context, w http.ResponseWriter, flusher http.Flusher, swarmID string, lastSeq int64) (int64, error) {
	cursor := lastSeq
	highWater := lastSeq

	for {
		select {
		case <-ctx.Done():
			return highWater, ctx.Err()
		case <-s.closeCh:
			return highWater, context.Canceled
		default:
		}
		res, err := s.store.ReadMessages(ctx, core.ReadMessagesQuery{
			SwarmID: swarmID,
			Since:   cursor,
		})
		if err != nil {
			return highWater, err
		}

		for _, msg := range res.Messages {
			if msg.Seq <= highWater {
				continue
			}
			if err := writeSSEEvent(w, core.NewMessageEvent(msg)); err != nil {
				return highWater, err
			}
			highWater = msg.Seq
			cursor = msg.Seq
		}
		if len(res.Messages) > 0 {
			flusher.Flush()
		}

		if !res.Truncated || len(res.Messages) == 0 || cursor >= res.Head {
			break
		}
	}
	return highWater, nil
}

func parseLastEventID(r *http.Request) (int64, bool, error) {
	raw := strings.TrimSpace(r.Header.Get(headerLastEventID))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("last_event_id"))
	}
	if raw == "" {
		return 0, false, nil
	}
	seq, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || seq < 0 {
		return 0, false, fmt.Errorf("%w: Last-Event-ID 必须为非负整数 (%q)", core.ErrInvalidArgument, raw)
	}
	return seq, true, nil
}

func isSupportedSSEEventKind(kind core.BusEventKind) bool {
	switch kind {
	case core.BusEventMessage, core.BusEventAgentState, core.BusEventSwarm, core.BusEventDebate, core.BusEventArbiter, core.BusEventRoom, core.BusEventForum:
		return true
	default:
		return false
	}
}

func eventMessageSeq(ev core.BusEvent) int64 {
	if ev.Seq > 0 {
		return ev.Seq
	}
	if ev.Message != nil && ev.Message.Seq > 0 {
		return ev.Message.Seq
	}
	return 0
}

func writeSSEEvent(w io.Writer, ev core.BusEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("序列化 SSE 事件失败: %w", err)
	}

	var sb strings.Builder
	sb.Grow(len(payload) + 64)
	if ev.Kind == core.BusEventMessage {
		if seq := eventMessageSeq(ev); seq > 0 {
			sb.WriteString("id: ")
			sb.WriteString(strconv.FormatInt(seq, 10))
			sb.WriteByte('\n')
		}
	}
	sb.WriteString("event: ")
	sb.WriteString(string(ev.Kind))
	sb.WriteString("\ndata: ")
	sb.Write(payload)
	sb.WriteString("\n\n")

	_, err = io.WriteString(w, sb.String())
	return err
}

func (s *Server) writeSwarmSnapshotFrame(ctx context.Context, w io.Writer, flusher http.Flusher, swarmID string, minHead int64) error {
	agents, err := s.store.ListAgents(ctx, swarmID)
	if err != nil {
		return err
	}
	debates, err := s.store.ListDebates(ctx, swarmID)
	if err != nil {
		return err
	}
	rooms, err := s.store.ListRooms(ctx, swarmID)
	if err != nil {
		return err
	}
	head, err := s.store.HeadSeq(ctx, swarmID)
	if err != nil {
		return err
	}
	if minHead > head {
		head = minHead
	}
	if agents == nil {
		agents = []core.AgentInfo{}
	}
	if debates == nil {
		debates = []core.Debate{}
	}
	if rooms == nil {
		rooms = []core.Room{}
	}
	payload, err := json.Marshal(SSESnapshotPayload{
		SwarmID: swarmID,
		Agents:  agents,
		Debates: debates,
		Rooms:   rooms,
		Head:    head,
	})
	if err != nil {
		return fmt.Errorf("序列化 SSE snapshot 帧失败: %w", err)
	}
	var sb strings.Builder
	sb.Grow(len(payload) + 32)
	sb.WriteString("event: snapshot\ndata: ")
	sb.Write(payload)
	sb.WriteString("\n\n")
	if _, err := io.WriteString(w, sb.String()); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

// handleAgentTrace 提供 GET /v1/swarms/{id}/agents/{name}/trace 实时旁路 Trace SSE 事件流：
//   - 支持 ?tail=<n>（默认 100，上限 512）与 Last-Event-ID / ?last_event_id=<seq> 增量补发；
//   - 建连后先推 1 帧 event: agent_state（AgentView JSON），再回放缓冲历史并持续推送
//     id: <seq>\nevent: trace\ndata: <TraceEvent JSON>\n\n，每 15s（默认）推送 : ping 心跳。
func (s *Server) handleAgentTrace(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	swarmID := strings.TrimSpace(r.PathValue("id"))
	agentName := strings.TrimSpace(r.PathValue("name"))
	if swarmID == "" || agentName == "" {
		writeError(w, http.StatusBadRequest, "invalid_argument", "swarm id 与 agent name 不能为空")
		return
	}

	tail, explicitZeroTail, err := parseTraceTailQuery(r.URL.Query().Get("tail"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	lastSeq, hasLastEventID, err := parseLastEventIDUint64(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	if _, err := s.store.GetSwarm(ctx, swarmID); err != nil {
		writeAPIError(w, err)
		return
	}
	agent, err := s.store.GetAgent(ctx, swarmID, agentName)
	if err != nil {
		writeAPIError(w, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming_unsupported", "当前 HTTP 响应写入器不支持流式刷新")
		return
	}

	select {
	case <-s.closeCh:
		writeError(w, http.StatusServiceUnavailable, "server_closed", "服务正在关闭，拒绝新的事件流订阅")
		return
	default:
	}

	// 先订阅旁路 TraceHub 再读取环形缓冲历史，消除订阅空窗期的漏事件竞态。
	traceCh, unsubscribe := s.traceHub.Subscribe(swarmID, agent.Name)
	defer unsubscribe()

	s.activeStreams.Add(1)
	defer s.activeStreams.Add(-1)

	_, usageByAgent := s.resolveSwarmUsage(ctx, swarmID, []core.AgentInfo{agent})
	initialView := s.buildAgentView(ctx, agent, usageByAgent)

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	if err := writeSSEAgentStateFrame(w, initialView); err != nil {
		return
	}
	flusher.Flush()

	var (
		history      []core.TraceEvent
		highWaterSeq uint64
	)
	if hasLastEventID {
		highWaterSeq = lastSeq
		history = s.traceHub.Tail(swarmID, agent.Name, 0, lastSeq)
	} else if !explicitZeroTail {
		history = s.traceHub.Tail(swarmID, agent.Name, tail, 0)
	}
	for _, ev := range history {
		if ev.Seq > 0 && ev.Seq <= highWaterSeq {
			continue
		}
		if err := writeSSETraceEvent(w, ev); err != nil {
			return
		}
		if ev.Seq > highWaterSeq {
			highWaterSeq = ev.Seq
		}
	}
	if len(history) > 0 {
		flusher.Flush()
	}

	ticker := time.NewTicker(s.sseHeartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, ok := <-traceCh:
			if !ok {
				return
			}
			if ev.Seq > 0 && ev.Seq <= highWaterSeq {
				continue
			}
			if ev.Seq > highWaterSeq {
				highWaterSeq = ev.Seq
			}
			if err := writeSSETraceEvent(w, ev); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func parseTraceTailQuery(raw string) (tail int, explicitZero bool, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return defaultTraceTail, false, nil
	}
	v, err := parseNonNegIntQuery(s, "tail")
	if err != nil {
		return 0, false, err
	}
	if v == 0 {
		return 0, true, nil
	}
	if v > maxTraceTail {
		v = maxTraceTail
	}
	return v, false, nil
}

func parseLastEventIDUint64(r *http.Request) (uint64, bool, error) {
	raw := strings.TrimSpace(r.Header.Get(headerLastEventID))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("last_event_id"))
	}
	if raw == "" {
		return 0, false, nil
	}
	seq, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("%w: Last-Event-ID 必须为非负整数 (%q)", core.ErrInvalidArgument, raw)
	}
	return seq, true, nil
}

func writeSSEAgentStateFrame(w io.Writer, view AgentView) error {
	payload, err := json.Marshal(view)
	if err != nil {
		return fmt.Errorf("序列化 SSE agent_state 帧失败: %w", err)
	}
	var sb strings.Builder
	sb.Grow(len(payload) + 32)
	sb.WriteString("event: agent_state\ndata: ")
	sb.Write(payload)
	sb.WriteString("\n\n")
	_, err = io.WriteString(w, sb.String())
	return err
}

func writeSSETraceEvent(w io.Writer, ev core.TraceEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("序列化 SSE trace 事件失败: %w", err)
	}
	var sb strings.Builder
	sb.Grow(len(payload) + 48)
	if ev.Seq > 0 {
		sb.WriteString("id: ")
		sb.WriteString(strconv.FormatUint(ev.Seq, 10))
		sb.WriteByte('\n')
	}
	sb.WriteString("event: trace\ndata: ")
	sb.Write(payload)
	sb.WriteString("\n\n")
	_, err = io.WriteString(w, sb.String())
	return err
}
