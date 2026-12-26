// Package streaming 实现 Wave 1 L1 WatchMeshSummary、TailScope 有界流扇出、
// 分作用域 EventRef 屏障 MissedEvents 过载失效契约与 60s 非续期硬上限 draft_wait 追踪器。
package streaming

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultBufferSize 是单条订阅通道的默认有界容量；慢消费者溢窗即发 MissedEvents 并终止流。
	DefaultBufferSize = 64
	// DraftHardCap 是按键驱动 draft_wait 自首次激活起算的非续期绝对硬上限（60 秒）。
	DraftHardCap = 60 * time.Second
)

// BarrierProvider 提供当前各权威作用域的最新 EventRef 屏障向量与控制面版本号快照。
type BarrierProvider interface {
	CurrentBarriers(ctx context.Context) ([]*nervv1.EventRef, map[string]uint64)
}

// SummarySub 表示一条 L1 WatchMeshSummary 订阅句柄。
type SummarySub struct {
	ID      string
	ch      chan *nervv1.WatchMeshSummaryResponse
	hub     *Hub
	mu      sync.Mutex
	closed  bool
	missed  bool
	reason  string
	done    chan struct{}
}

// Channel 返回供 ConnectRPC ServerStream 消费的有序帧通道。
func (s *SummarySub) Channel() <-chan *nervv1.WatchMeshSummaryResponse {
	return s.ch
}

// Close 取消订阅并释放资源。
func (s *SummarySub) Close() {
	s.hub.removeSummary(s.ID)
}

// ScopeSub 表示一条按作用域过滤的 TailScope 订阅句柄。
type ScopeSub struct {
	ID       string
	ScopeRef string
	ChannelName string
	ch       chan *nervv1.TailScopeResponse
	hub      *Hub
	mu       sync.Mutex
	closed   bool
	missed   bool
	done     chan struct{}
}

// Channel 返回供 ConnectRPC ServerStream 消费的有序帧通道。
func (s *ScopeSub) Channel() <-chan *nervv1.TailScopeResponse {
	return s.ch
}

// Close 取消订阅并释放资源。
func (s *ScopeSub) Close() {
	s.hub.removeScope(s.ID)
}

// Hub 是 M6 网关内存态无持久化事件扇出中枢（零本地存储）。
type Hub struct {
	mu          sync.RWMutex
	bufferSize  int
	barriers    map[string]*nervv1.EventRef
	controlRevs map[string]uint64
	provider    BarrierProvider
	summarySubs map[string]*SummarySub
	scopeSubs   map[string]*ScopeSub
}

// NewHub 创建有界扇出流中枢。
func NewHub(bufferSize int, provider BarrierProvider) *Hub {
	if bufferSize <= 0 {
		bufferSize = DefaultBufferSize
	}
	return &Hub{
		bufferSize:  bufferSize,
		barriers:    make(map[string]*nervv1.EventRef),
		controlRevs: make(map[string]uint64),
		provider:    provider,
		summarySubs: make(map[string]*SummarySub),
		scopeSubs:   make(map[string]*ScopeSub),
	}
}

// RecordBarrier 记录某作用域最新已投影 EventRef 屏障（按 StreamKey 分作用域维护，禁止全局标量）。
func (h *Hub) RecordBarrier(ref *nervv1.EventRef) {
	if ref == nil || ref.GetStreamKey() == nil {
		return
	}
	key, err := spi.FormatScopeRef(ref.GetStreamKey())
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	prev := h.barriers[key]
	if prev == nil || ref.GetSeq() >= prev.GetSeq() {
		h.barriers[key] = proto.Clone(ref).(*nervv1.EventRef)
	}
}

// SetControlRev 更新控制面版本号（如 card_rev / membership_rev / node_state_epoch）。
func (h *Hub) SetControlRev(name string, rev uint64) {
	if name == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if rev > h.controlRevs[name] {
		h.controlRevs[name] = rev
	}
}

func (h *Hub) snapshotBarriers(ctx context.Context, filterScope string) ([]*nervv1.EventRef, map[string]uint64) {
	var refs []*nervv1.EventRef
	revs := make(map[string]uint64)

	if h.provider != nil {
		pRefs, pRevs := h.provider.CurrentBarriers(ctx)
		for _, r := range pRefs {
			if r == nil || r.GetStreamKey() == nil {
				continue
			}
			if filterScope != "" {
				if s, err := spi.FormatScopeRef(r.GetStreamKey()); err != nil || s != filterScope {
					continue
				}
			}
			refs = append(refs, proto.Clone(r).(*nervv1.EventRef))
		}
		maps.Copy(revs, pRevs)
	}

	h.mu.RLock()
	defer h.mu.RUnlock()
	seen := make(map[string]int, len(refs))
	for i, r := range refs {
		if s, err := spi.FormatScopeRef(r.GetStreamKey()); err == nil {
			seen[s] = i
		}
	}
	for scope, r := range h.barriers {
		if filterScope != "" && scope != filterScope {
			continue
		}
		if idx, ok := seen[scope]; ok {
			if r.GetSeq() > refs[idx].GetSeq() {
				refs[idx] = proto.Clone(r).(*nervv1.EventRef)
			}
		} else {
			refs = append(refs, proto.Clone(r).(*nervv1.EventRef))
		}
	}
	for k, v := range h.controlRevs {
		if v > revs[k] {
			revs[k] = v
		}
	}
	return refs, revs
}

// SubscribeSummary 创建 L1 WatchMeshSummary 订阅并立即注入首帧 initial_barriers。
func (h *Hub) SubscribeSummary(ctx context.Context, bufSize int) *SummarySub {
	if bufSize <= 0 {
		bufSize = h.bufferSize
	}
	id := "sub_" + uuid.NewString()
	// 额外预留 2 槽给 initial_barriers 与终结 MissedEvents 帧。
	sub := &SummarySub{
		ID:   id,
		ch:   make(chan *nervv1.WatchMeshSummaryResponse, bufSize+2),
		hub:  h,
		done: make(chan struct{}),
	}
	refs, revs := h.snapshotBarriers(ctx, "")
	sub.ch <- &nervv1.WatchMeshSummaryResponse{
		SubscriptionId: id,
		Frame: &nervv1.WatchMeshSummaryResponse_InitialBarriers{
			InitialBarriers: &nervv1.MissedEvents{
				SubscriptionId: id,
				ScopeBarriers:  refs,
				ControlRevs:    revs,
				Reason:         "initial_barriers",
			},
		},
	}

	h.mu.Lock()
	h.summarySubs[id] = sub
	h.mu.Unlock()
	return sub
}

// SubscribeScope 创建按作用域过滤的 TailScope 订阅并立即注入首帧 initial_barriers。
func (h *Hub) SubscribeScope(ctx context.Context, scopeRef, channel string, bufSize int) *ScopeSub {
	if bufSize <= 0 {
		bufSize = h.bufferSize
	}
	id := "scope_" + uuid.NewString()
	sub := &ScopeSub{
		ID:          id,
		ScopeRef:    scopeRef,
		ChannelName: channel,
		ch:          make(chan *nervv1.TailScopeResponse, bufSize+2),
		hub:         h,
		done:        make(chan struct{}),
	}
	refs, revs := h.snapshotBarriers(ctx, scopeRef)
	sub.ch <- &nervv1.TailScopeResponse{
		SubscriptionId: id,
		Frame: &nervv1.TailScopeResponse_InitialBarriers{
			InitialBarriers: &nervv1.MissedEvents{
				SubscriptionId: id,
				ScopeBarriers:  refs,
				ControlRevs:    revs,
				Reason:         "initial_barriers",
			},
		},
	}

	h.mu.Lock()
	h.scopeSubs[id] = sub
	h.mu.Unlock()
	return sub
}

// PublishSummary 向所有 L1 订阅者扇出轻量元数据事件；慢消费者溢窗即发 MissedEvents 并关闭该流。
func (h *Hub) PublishSummary(ev *nervv1.MeshSummaryEvent) {
	if ev == nil {
		return
	}
	if ev.GetBarrier() != nil {
		h.RecordBarrier(ev.GetBarrier())
	}
	h.mu.RLock()
	subs := make([]*SummarySub, 0, len(h.summarySubs))
	for _, s := range h.summarySubs {
		subs = append(subs, s)
	}
	h.mu.RUnlock()

	for _, s := range subs {
		frame := &nervv1.WatchMeshSummaryResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.WatchMeshSummaryResponse_Summary{
				Summary: proto.Clone(ev).(*nervv1.MeshSummaryEvent),
			},
		}
		h.deliverSummary(s, frame)
	}
}

// PublishInboxUpdate 向所有 L1 订阅者扇出 Attention Inbox 变更事件。
func (h *Hub) PublishInboxUpdate(item *nervv1.InboxItem) {
	if item == nil {
		return
	}
	if item.GetCard() != nil && item.GetCard().GetCardRev() > 0 {
		h.SetControlRev("card_rev", item.GetCard().GetCardRev())
	}
	h.mu.RLock()
	subs := make([]*SummarySub, 0, len(h.summarySubs))
	for _, s := range h.summarySubs {
		subs = append(subs, s)
	}
	h.mu.RUnlock()

	for _, s := range subs {
		frame := &nervv1.WatchMeshSummaryResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.WatchMeshSummaryResponse_InboxUpdate{
				InboxUpdate: proto.Clone(item).(*nervv1.InboxItem),
			},
		}
		h.deliverSummary(s, frame)
	}
}

// PublishScopeMessage 向匹配 scopeRef/channel 的 TailScope 订阅者扇出已决消息。
func (h *Hub) PublishScopeMessage(msg *nervv1.BoardMessage) {
	if msg == nil {
		return
	}
	if msg.GetRef() != nil {
		h.RecordBarrier(msg.GetRef())
	}
	h.mu.RLock()
	subs := make([]*ScopeSub, 0, len(h.scopeSubs))
	for _, s := range h.scopeSubs {
		if s.ScopeRef == msg.GetScopeRef() && (s.ChannelName == "" || s.ChannelName == msg.GetChannel()) {
			subs = append(subs, s)
		}
	}
	h.mu.RUnlock()

	for _, s := range subs {
		frame := &nervv1.TailScopeResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.TailScopeResponse_Message{
				Message: proto.Clone(msg).(*nervv1.BoardMessage),
			},
		}
		h.deliverScope(s, frame)
	}
}

// PublishRoomState 向匹配 scopeRef 的 TailScope 订阅者扇出房间状态头更新。
func (h *Hub) PublishRoomState(scopeRef string, header *nervv1.RoomStateHeader) {
	if scopeRef == "" || header == nil {
		return
	}
	h.mu.RLock()
	subs := make([]*ScopeSub, 0, len(h.scopeSubs))
	for _, s := range h.scopeSubs {
		if s.ScopeRef == scopeRef {
			subs = append(subs, s)
		}
	}
	h.mu.RUnlock()

	for _, s := range subs {
		frame := &nervv1.TailScopeResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.TailScopeResponse_RoomState{
				RoomState: proto.Clone(header).(*nervv1.RoomStateHeader),
			},
		}
		h.deliverScope(s, frame)
	}
}

// InvalidateAll 因权限收窄或撤权主动使所有活跃订阅失效（发送 MissedEvents 并关闭流）。
func (h *Hub) InvalidateAll(reason string) {
	h.mu.RLock()
	sSubs := make([]*SummarySub, 0, len(h.summarySubs))
	for _, s := range h.summarySubs {
		sSubs = append(sSubs, s)
	}
	scSubs := make([]*ScopeSub, 0, len(h.scopeSubs))
	for _, s := range h.scopeSubs {
		scSubs = append(scSubs, s)
	}
	h.mu.RUnlock()

	for _, s := range sSubs {
		h.failSummaryWithMissed(s, reason)
	}
	for _, s := range scSubs {
		h.failScopeWithMissed(s, reason)
	}
}

func (h *Hub) deliverSummary(sub *SummarySub, frame *nervv1.WatchMeshSummaryResponse) {
	sub.mu.Lock()
	if sub.closed || sub.missed {
		sub.mu.Unlock()
		return
	}
	// 始终为终结 MissedEvents 预留至少 1 槽。
	if len(sub.ch) >= cap(sub.ch)-1 {
		sub.mu.Unlock()
		h.failSummaryWithMissed(sub, "slow_consumer_overflow")
		return
	}
	sub.ch <- frame
	sub.mu.Unlock()
}

func (h *Hub) failSummaryWithMissed(sub *SummarySub, reason string) {
	refs, revs := h.snapshotBarriers(context.Background(), "")
	sub.mu.Lock()
	if sub.closed || sub.missed {
		sub.mu.Unlock()
		return
	}
	sub.missed = true
	sub.reason = reason
	missedFrame := &nervv1.WatchMeshSummaryResponse{
		SubscriptionId: sub.ID,
		Frame: &nervv1.WatchMeshSummaryResponse_Missed{
			Missed: &nervv1.MissedEvents{
				SubscriptionId: sub.ID,
				ScopeBarriers:  refs,
				ControlRevs:    revs,
				Reason:         reason,
			},
		},
	}
	// 若队列已满，腾出尾槽以确保 MissedEvents 诚实发出后立即关闭流。
	select {
	case sub.ch <- missedFrame:
	default:
		select {
		case <-sub.ch:
		default:
		}
		select {
		case sub.ch <- missedFrame:
		default:
		}
	}
	sub.closed = true
	close(sub.ch)
	close(sub.done)
	sub.mu.Unlock()

	h.mu.Lock()
	delete(h.summarySubs, sub.ID)
	h.mu.Unlock()
}

func (h *Hub) removeSummary(id string) {
	h.mu.Lock()
	sub, ok := h.summarySubs[id]
	if ok {
		delete(h.summarySubs, id)
	}
	h.mu.Unlock()
	if !ok {
		return
	}
	sub.mu.Lock()
	if !sub.closed {
		sub.closed = true
		close(sub.ch)
		close(sub.done)
	}
	sub.mu.Unlock()
}

func (h *Hub) deliverScope(sub *ScopeSub, frame *nervv1.TailScopeResponse) {
	sub.mu.Lock()
	if sub.closed || sub.missed {
		sub.mu.Unlock()
		return
	}
	if len(sub.ch) >= cap(sub.ch)-1 {
		sub.mu.Unlock()
		h.failScopeWithMissed(sub, "slow_consumer_overflow")
		return
	}
	sub.ch <- frame
	sub.mu.Unlock()
}

func (h *Hub) failScopeWithMissed(sub *ScopeSub, reason string) {
	refs, revs := h.snapshotBarriers(context.Background(), sub.ScopeRef)
	sub.mu.Lock()
	if sub.closed || sub.missed {
		sub.mu.Unlock()
		return
	}
	sub.missed = true
	missedFrame := &nervv1.TailScopeResponse{
		SubscriptionId: sub.ID,
		Frame: &nervv1.TailScopeResponse_Missed{
			Missed: &nervv1.MissedEvents{
				SubscriptionId: sub.ID,
				ScopeBarriers:  refs,
				ControlRevs:    revs,
				Reason:         reason,
			},
		},
	}
	select {
	case sub.ch <- missedFrame:
	default:
		select {
		case <-sub.ch:
		default:
		}
		select {
		case sub.ch <- missedFrame:
		default:
		}
	}
	sub.closed = true
	close(sub.ch)
	close(sub.done)
	sub.mu.Unlock()

	h.mu.Lock()
	delete(h.scopeSubs, sub.ID)
	h.mu.Unlock()
}

func (h *Hub) removeScope(id string) {
	h.mu.Lock()
	sub, ok := h.scopeSubs[id]
	if ok {
		delete(h.scopeSubs, id)
	}
	h.mu.Unlock()
	if !ok {
		return
	}
	sub.mu.Lock()
	if !sub.closed {
		sub.closed = true
		close(sub.ch)
		close(sub.done)
	}
	sub.mu.Unlock()
}

// Close 关闭全部活跃流订阅，供网关优雅停机时立刻解除长连接阻塞。
func (h *Hub) Close() {
	h.mu.Lock()
	sSubs := make([]*SummarySub, 0, len(h.summarySubs))
	for id, sub := range h.summarySubs {
		sSubs = append(sSubs, sub)
		delete(h.summarySubs, id)
	}
	scSubs := make([]*ScopeSub, 0, len(h.scopeSubs))
	for id, sub := range h.scopeSubs {
		scSubs = append(scSubs, sub)
		delete(h.scopeSubs, id)
	}
	h.mu.Unlock()

	for _, sub := range sSubs {
		sub.mu.Lock()
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
			close(sub.done)
		}
		sub.mu.Unlock()
	}
	for _, sub := range scSubs {
		sub.mu.Lock()
		if !sub.closed {
			sub.closed = true
			close(sub.ch)
			close(sub.done)
		}
		sub.mu.Unlock()
	}
}

type draftKey struct {
	ownerID string
	scope   string
	agentID string
	client  string
}

type draftRecord struct {
	startedAt time.Time
	deadline  time.Time
}

// DraftTracker 实现 60 秒非续期绝对硬上限的按键草稿避让态追踪器。
type DraftTracker struct {
	mu      sync.Mutex
	hardCap time.Duration
	nowFn   func() time.Time
	entries map[draftKey]draftRecord
}

// NewDraftTracker 创建草稿避让追踪器（默认 60s 非续期硬上限）。
func NewDraftTracker(hardCap time.Duration, nowFn func() time.Time) *DraftTracker {
	if hardCap <= 0 {
		hardCap = DraftHardCap
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &DraftTracker{
		hardCap: hardCap,
		nowFn:   nowFn,
		entries: make(map[draftKey]draftRecord),
	}
}

// UpdateDraft 更新指定客户端草稿状态；重复发送 active=true 严禁续期 60s 绝对截止时间。
func (t *DraftTracker) UpdateDraft(_ context.Context, ownerID string, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error) {
	if req == nil || req.GetClientId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpdateDraft 必须提供 client_id")
	}
	now := t.nowFn()
	key := draftKey{
		ownerID: ownerID,
		scope:   req.GetTargetScopeRef(),
		agentID: req.GetTargetAgentId(),
		client:  req.GetClientId(),
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if !req.GetActive() {
		delete(t.entries, key)
		return &nervv1.DraftState{
			OwnerId:            ownerID,
			TargetScopeRef:     req.GetTargetScopeRef(),
			TargetAgentId:      req.GetTargetAgentId(),
			ClientId:           req.GetClientId(),
			Active:             false,
			HardCapRemainingMs: 0,
		}, nil
	}

	rec, exists := t.entries[key]
	if !exists {
		rec = draftRecord{
			startedAt: now,
			deadline:  now.Add(t.hardCap),
		}
		t.entries[key] = rec
	}

	remaining := rec.deadline.Sub(now)
	if remaining <= 0 {
		delete(t.entries, key)
		return &nervv1.DraftState{
			OwnerId:            ownerID,
			TargetScopeRef:     req.GetTargetScopeRef(),
			TargetAgentId:      req.GetTargetAgentId(),
			ClientId:           req.GetClientId(),
			Active:             false,
			HardCapRemainingMs: 0,
		}, nil
	}

	return &nervv1.DraftState{
		OwnerId:            ownerID,
		TargetScopeRef:     req.GetTargetScopeRef(),
		TargetAgentId:      req.GetTargetAgentId(),
		ClientId:           req.GetClientId(),
		Active:             true,
		HardCapRemainingMs: uint32(remaining.Milliseconds()),
	}, nil
}
