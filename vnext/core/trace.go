package core

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultTraceBufferSize 为 TraceHub 每个 (swarmID, agentName) 默认维护的有界环形缓冲容量。
	DefaultTraceBufferSize = 512
	defaultTraceSubBuf     = 128
)

// TraceEvent 合法 kind 常量，覆盖全部 RunnerEventKind 及成员公告板发帖事件。
const (
	TraceKindTurnStarted = "turn_started"
	TraceKindOutputDelta = "output_delta"
	TraceKindToolCall    = "tool_call"
	TraceKindUsage       = "usage"
	TraceKindTurnDone    = "turn_done"
	TraceKindTurnFailed  = "turn_failed"
	TraceKindExited      = "exited"
	TraceKindCompacted   = "compacted"
	TraceKindBoardPost   = "board_post"
)

// TokenUsage 描述单条 Trace usage 事件携带的 Token 与费用遥测快照。
type TokenUsage struct {
	UsageScope           UsageScope `json:"usage_scope,omitempty"`
	InputTokens          int64      `json:"input_tokens,omitempty"`
	OutputTokens         int64      `json:"output_tokens,omitempty"`
	ContextWindow        int64      `json:"context_window,omitempty"`
	BillableInputTokens  int64      `json:"billable_input_tokens,omitempty"`
	BillableOutputTokens int64      `json:"billable_output_tokens,omitempty"`
	CacheReadTokens      int64      `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens     int64      `json:"cache_write_tokens,omitempty"`
	FillRatio            *float64   `json:"fill_ratio,omitempty"`
	CostUSD              *float64   `json:"cost_usd,omitempty"`
}

// TraceEvent 表示与主 MemoryBus 物理隔离的单条高频实时 Trace 事件。
type TraceEvent struct {
	Seq       uint64      `json:"seq,omitempty"`
	SwarmID   string      `json:"swarm_id,omitempty"`
	AgentID   string      `json:"agent_id,omitempty"`
	AgentName string      `json:"agent_name,omitempty"`
	TurnID    string      `json:"turn_id,omitempty"`
	Kind      string      `json:"kind,omitempty"`
	Text      string      `json:"text,omitempty"`
	ToolName  string      `json:"tool_name,omitempty"`
	ToolArgs  string      `json:"tool_args,omitempty"`
	Error     string      `json:"error,omitempty"`
	Usage     *TokenUsage `json:"usage,omitempty"`
	TS        time.Time   `json:"ts,omitzero"`
}

// TraceEventFromRunner 将底层驱动上报的 RunnerEvent 转换为标准化旁路 TraceEvent。
func TraceEventFromRunner(swarmID, agentName, agentID string, ev RunnerEvent) TraceEvent {
	id := strings.TrimSpace(agentID)
	if id == "" {
		id = strings.TrimSpace(ev.AgentID)
	}
	ts := ev.ObservedAt
	if ts.IsZero() {
		ts = time.Now().UTC()
	} else {
		ts = ts.UTC()
	}

	out := TraceEvent{
		SwarmID:   strings.TrimSpace(swarmID),
		AgentID:   id,
		AgentName: strings.TrimSpace(agentName),
		TurnID:    strings.TrimSpace(ev.TurnID),
		Kind:      string(ev.Kind),
		Text:      ev.Text,
		ToolName:  ev.ToolName,
		ToolArgs:  ev.ToolArgs,
		Error:     ev.Error,
		TS:        ts,
	}

	switch ev.Kind {
	case RunnerEventUsage:
		u := &TokenUsage{
			UsageScope:           ev.UsageScope,
			InputTokens:          ev.InputTokens,
			OutputTokens:         ev.OutputTokens,
			ContextWindow:        ev.ContextWindow,
			BillableInputTokens:  ev.BillableInputTokens,
			BillableOutputTokens: ev.BillableOutputTokens,
			CacheReadTokens:      ev.CacheReadTokens,
			CacheWriteTokens:     ev.CacheWriteTokens,
		}
		if ev.FillRatio != nil {
			v := *ev.FillRatio
			u.FillRatio = &v
		}
		if ev.CostUSD != nil {
			v := *ev.CostUSD
			u.CostUSD = &v
		}
		out.Usage = u
	case RunnerEventCompacted:
		if out.Text == "" && ev.CompactCount != nil {
			out.Text = fmt.Sprintf("compact_count=%d", *ev.CompactCount)
		}
	case RunnerEventExited:
		if ev.ExitCode != 0 && strings.TrimSpace(out.Error) == "" {
			out.Error = fmt.Sprintf("exit_code=%d", ev.ExitCode)
		} else if out.Text == "" && strings.TrimSpace(out.Error) == "" {
			out.Text = fmt.Sprintf("exit_code=%d", ev.ExitCode)
		}
	}
	return out
}

type traceSubscriber struct {
	ch     chan TraceEvent
	closed bool
}

type traceStream struct {
	buf     []TraceEvent
	head    int
	count   int
	nextSeq uint64
	subs    map[uint64]*traceSubscriber
}

// TraceHub 是与主 MemoryBus 完全物理隔离的高频 Trace 旁路汇聚中心：
// 按 (swarmID, agentName) 维护有界环形缓冲、单调递增 seq 与非阻塞多订阅扇出。
type TraceHub struct {
	mu      sync.Mutex
	bufSize int
	streams map[string]*traceStream
	bySwarm map[string]map[string]struct{}
	nextSub uint64
}

// NewTraceHub 创建旁路 TraceHub；bufferSize<=0 时使用默认容量 DefaultTraceBufferSize（512）。
func NewTraceHub(bufferSize int) *TraceHub {
	if bufferSize <= 0 {
		bufferSize = DefaultTraceBufferSize
	}
	return &TraceHub{
		bufSize: bufferSize,
		streams: make(map[string]*traceStream),
		bySwarm: make(map[string]map[string]struct{}),
	}
}

func (h *TraceHub) ensureInitLocked() {
	if h.bufSize <= 0 {
		h.bufSize = DefaultTraceBufferSize
	}
	if h.streams == nil {
		h.streams = make(map[string]*traceStream)
	}
	if h.bySwarm == nil {
		h.bySwarm = make(map[string]map[string]struct{})
	}
}

func traceKey(swarmID, agentName string) string {
	return swarmID + "\x00" + strings.ToLower(agentName)
}

func (h *TraceHub) getOrCreateStreamLocked(swarmID, key string) *traceStream {
	if st, ok := h.streams[key]; ok {
		return st
	}
	st := &traceStream{
		subs: make(map[uint64]*traceSubscriber),
	}
	h.streams[key] = st
	if h.bySwarm[swarmID] == nil {
		h.bySwarm[swarmID] = make(map[string]struct{})
	}
	h.bySwarm[swarmID][key] = struct{}{}
	return st
}

func (h *TraceHub) deleteStreamLocked(swarmID, key string) {
	delete(h.streams, key)
	if set := h.bySwarm[swarmID]; set != nil {
		delete(set, key)
		if len(set) == 0 {
			delete(h.bySwarm, swarmID)
		}
	}
}

// Publish 为事件分配单调递增 seq、写入对应 (swarmID, agentName) 的有界环形缓冲并向所有订阅者非阻塞扇出。
func (h *TraceHub) Publish(ev TraceEvent) TraceEvent {
	swarmID := strings.TrimSpace(ev.SwarmID)
	agentName := strings.TrimSpace(ev.AgentName)
	if swarmID == "" || agentName == "" {
		return TraceEvent{}
	}

	cp := cloneTraceEvent(ev)
	cp.SwarmID = swarmID
	cp.AgentName = agentName
	if cp.TS.IsZero() {
		cp.TS = time.Now().UTC()
	} else {
		cp.TS = cp.TS.UTC()
	}

	key := traceKey(swarmID, agentName)

	h.mu.Lock()
	h.ensureInitLocked()
	st := h.getOrCreateStreamLocked(swarmID, key)

	st.nextSeq++
	cp.Seq = st.nextSeq

	if len(st.buf) < h.bufSize {
		st.buf = append(st.buf, cp)
		st.count = len(st.buf)
	} else {
		st.buf[st.head] = cp
		st.head = (st.head + 1) % h.bufSize
		st.count = h.bufSize
	}

	for _, sub := range st.subs {
		if sub.closed {
			continue
		}
		select {
		case sub.ch <- cloneTraceEvent(cp):
		default:
		}
	}
	h.mu.Unlock()

	return cloneTraceEvent(cp)
}

// Tail 返回指定 (swarmID, agentName) 环形缓冲中 seq > afterSeq 的事件快照（按 seq 升序）。
// 当 tail > 0 时仅保留末尾最多 tail 条；tail <= 0 时返回全部满足 afterSeq 条件的缓冲事件。
func (h *TraceHub) Tail(swarmID, agentName string, tail int, afterSeq uint64) []TraceEvent {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		return nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	st := h.streams[traceKey(sid, name)]
	if st == nil || st.count == 0 {
		return nil
	}

	bufLen := len(st.buf)
	matchedStart := -1
	for i := 0; i < st.count; i++ {
		if st.buf[(st.head+i)%bufLen].Seq > afterSeq {
			matchedStart = i
			break
		}
	}
	if matchedStart < 0 {
		return nil
	}

	start := matchedStart
	if tail > 0 && st.count-start > tail {
		start = st.count - tail
	}

	out := make([]TraceEvent, 0, st.count-start)
	for i := start; i < st.count; i++ {
		out = append(out, cloneTraceEvent(st.buf[(st.head+i)%bufLen]))
	}
	return out
}

// Subscribe 订阅指定 (swarmID, agentName) 的实时 Trace 事件流；调用返回的取消函数幂等退订并关闭通道。
func (h *TraceHub) Subscribe(swarmID, agentName string) (<-chan TraceEvent, func()) {
	sid := strings.TrimSpace(swarmID)
	name := strings.TrimSpace(agentName)
	if sid == "" || name == "" {
		ch := make(chan TraceEvent)
		close(ch)
		return ch, func() {}
	}

	key := traceKey(sid, name)

	h.mu.Lock()
	h.ensureInitLocked()
	st := h.getOrCreateStreamLocked(sid, key)
	h.nextSub++
	subID := h.nextSub
	sub := &traceSubscriber{
		ch: make(chan TraceEvent, defaultTraceSubBuf),
	}
	st.subs[subID] = sub
	h.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			if !sub.closed {
				sub.closed = true
				close(sub.ch)
			}
			if cur, ok := h.streams[key]; ok {
				delete(cur.subs, subID)
				if cur.count == 0 && cur.nextSeq == 0 && len(cur.subs) == 0 {
					h.deleteStreamLocked(sid, key)
				}
			}
			h.mu.Unlock()
		})
	}
	return sub.ch, cancel
}

// CloseSwarm 主动关闭指定蜂群下全部活跃 Trace 订阅通道并释放该蜂群的环形缓冲内存。
func (h *TraceHub) CloseSwarm(swarmID string) {
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	keys := h.bySwarm[sid]
	for key := range keys {
		if st, ok := h.streams[key]; ok {
			for id, sub := range st.subs {
				if !sub.closed {
					sub.closed = true
					close(sub.ch)
				}
				delete(st.subs, id)
			}
			delete(h.streams, key)
		}
	}
	delete(h.bySwarm, sid)
}

func cloneTraceEvent(ev TraceEvent) TraceEvent {
	cp := ev
	if ev.Usage != nil {
		u := *ev.Usage
		if u.FillRatio != nil {
			v := *u.FillRatio
			u.FillRatio = &v
		}
		if u.CostUSD != nil {
			v := *u.CostUSD
			u.CostUSD = &v
		}
		cp.Usage = &u
	}
	return cp
}
