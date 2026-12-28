// Package streaming 实现 Wave 1 L1 WatchMeshSummary、TailScope 有界流扇出、
// 分作用域 EventRef 屏障 MissedEvents 过载失效契约与 60s 非续期硬上限 draft_wait 追踪器。
package streaming

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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
	OwnerID string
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
	ID          string
	OwnerID     string
	ScopeRef    string
	ChannelName string
	ch          chan *nervv1.TailScopeResponse
	hub         *Hub
	mu          sync.Mutex
	closed      bool
	missed      bool
	done        chan struct{}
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
	mu            sync.RWMutex
	bufferSize    int
	barriers      map[string]*nervv1.EventRef
	controlRevs   map[string]uint64
	stopSummaries map[string]*nervv1.MeshSummaryEvent // 按 scopeKey 缓存最新 stop_state 控制事件，供 L1 重连补发
	stopSyncSeq   uint64                              // 单调递增的停机回放结束屏障序号（stop_state:SYNC_COMPLETE:global:<seq>）
	provider      BarrierProvider
	summarySubs   map[string]*SummarySub
	scopeSubs     map[string]*ScopeSub
}

// NewHub 创建有界扇出流中枢。
func NewHub(bufferSize int, provider BarrierProvider) *Hub {
	if bufferSize <= 0 {
		bufferSize = DefaultBufferSize
	}
	return &Hub{
		bufferSize:    bufferSize,
		barriers:      make(map[string]*nervv1.EventRef),
		controlRevs:   make(map[string]uint64),
		stopSummaries: make(map[string]*nervv1.MeshSummaryEvent),
		provider:      provider,
		summarySubs:   make(map[string]*SummarySub),
		scopeSubs:     make(map[string]*ScopeSub),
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
	h.recordBarrierKeyLocked(key, ref)
	h.mu.Unlock()
}

func (h *Hub) recordBarrierKeyLocked(key string, ref *nervv1.EventRef) {
	prev := h.barriers[key]
	if prev == nil || ref.GetSeq() >= prev.GetSeq() {
		h.barriers[key] = proto.Clone(ref).(*nervv1.EventRef)
	}
}

// SetControlRev 更新控制面版本号（如 card_rev / membership_rev / node_state_epoch）。
func (h *Hub) SetControlRev(name string, rev uint64) {
	_ = h.AdvanceControlRev(name, rev)
}

// AdvanceControlRev 仅当 rev 严格大于既有控制版本号时更新并返回 true（R10-P1-03：区分首次撤权生效与幂等重放）。
func (h *Hub) AdvanceControlRev(name string, rev uint64) bool {
	if name == "" || rev == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if rev > h.controlRevs[name] {
		h.controlRevs[name] = rev
		return true
	}
	return false
}

// SnapshotBarriers 返回当前所有已记录的分作用域 EventRef 屏障副本（R10-P1-02：供 GetMeshOverview 与 WatchMeshSummary 对齐屏障域）。
func (h *Hub) SnapshotBarriers(ctx context.Context) []*nervv1.EventRef {
	refs, _ := h.snapshotBarriers(ctx, "")
	return refs
}

func parseStopStateBadge(badge string) (scopeKey string, epoch uint64, phaseOrder int, ok bool) {
	if !strings.HasPrefix(badge, "stop_state:") {
		return "", 0, 0, false
	}
	rest := strings.TrimPrefix(badge, "stop_state:")
	firstColon := strings.IndexByte(rest, ':')
	lastColon := strings.LastIndexByte(rest, ':')
	if firstColon <= 0 || lastColon <= firstColon+1 || lastColon >= len(rest)-1 {
		return "", 0, 0, false
	}
	phaseStr := rest[:firstColon]
	scopeKey = rest[firstColon+1 : lastColon]
	var ep uint64
	for _, ch := range rest[lastColon+1:] {
		if ch < '0' || ch > '9' {
			return "", 0, 0, false
		}
		ep = ep*10 + uint64(ch-'0')
	}
	switch phaseStr {
	case "STOP_REQUESTED":
		phaseOrder = 1
	case "PARTIAL":
		phaseOrder = 2
	case "STOPPED":
		phaseOrder = 3
	case "RUNNING":
		phaseOrder = 4
	default:
		return "", 0, 0, false
	}
	return scopeKey, ep, phaseOrder, true
}

func (h *Hub) fetchProviderBarriers(ctx context.Context, filterScope string) ([]*nervv1.EventRef, map[string]uint64) {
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
	return refs, revs
}

func (h *Hub) mergeBarriersLocked(refs []*nervv1.EventRef, revs map[string]uint64, filterScope string) ([]*nervv1.EventRef, map[string]uint64) {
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

func (h *Hub) snapshotBarriers(ctx context.Context, filterScope string) ([]*nervv1.EventRef, map[string]uint64) {
	refs, revs := h.fetchProviderBarriers(ctx, filterScope)
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.mergeBarriersLocked(refs, revs, filterScope)
}

// SubscribeSummary 创建 L1 WatchMeshSummary 订阅并立即注入首帧 initial_barriers。
func (h *Hub) SubscribeSummary(ctx context.Context, bufSize int) *SummarySub {
	return h.SubscribeSummaryForOwner(ctx, "", bufSize)
}

// SubscribeSummaryForOwner 创建带 Owner 隔离标识的 L1 WatchMeshSummary 订阅（S-03：InboxUpdate 仅推同 Owner）。
func (h *Hub) SubscribeSummaryForOwner(ctx context.Context, ownerID string, bufSize int) *SummarySub {
	return h.SubscribeSummaryAfterBarriers(ctx, ownerID, nil, bufSize)
}

// SubscribeSummaryAfterBarriers 创建带 after_barriers 滞后检测的 L1 WatchMeshSummary 订阅。
// 发送顺序：initial_barriers -> 缓存的最新 stop_state:* -> stop_state:SYNC_COMPLETE:global:<seq> -> 可选滞后 MissedEvents。
func (h *Hub) SubscribeSummaryAfterBarriers(ctx context.Context, ownerID string, afterBarriers []*nervv1.EventRef, bufSize int) *SummarySub {
	if bufSize <= 0 {
		bufSize = h.bufferSize
	}
	id := "sub_" + uuid.NewString()
	pRefs, pRevs := h.fetchProviderBarriers(ctx, "")

	h.mu.Lock()
	refs, revs := h.mergeBarriersLocked(pRefs, pRevs, "")

	stopKeys := make([]string, 0, len(h.stopSummaries))
	for k := range h.stopSummaries {
		stopKeys = append(stopKeys, k)
	}
	slices.Sort(stopKeys)
	initialStops := make([]*nervv1.MeshSummaryEvent, 0, len(stopKeys))
	for _, k := range stopKeys {
		initialStops = append(initialStops, proto.Clone(h.stopSummaries[k]).(*nervv1.MeshSummaryEvent))
	}

	// 预留槽位给 initial_barriers、缓存的 stop_state:*、SYNC_COMPLETE、可选滞后 MissedEvents 与终结 MissedEvents。
	sub := &SummarySub{
		ID:      id,
		OwnerID: ownerID,
		ch:      make(chan *nervv1.WatchMeshSummaryResponse, bufSize+len(initialStops)+4),
		hub:     h,
		done:    make(chan struct{}),
	}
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
	for _, stEv := range initialStops {
		sub.ch <- &nervv1.WatchMeshSummaryResponse{
			SubscriptionId: id,
			Frame: &nervv1.WatchMeshSummaryResponse_Summary{
				Summary: stEv,
			},
		}
	}
	h.stopSyncSeq++
	syncSeq := h.stopSyncSeq
	sub.ch <- &nervv1.WatchMeshSummaryResponse{
		SubscriptionId: id,
		Frame: &nervv1.WatchMeshSummaryResponse_Summary{
			Summary: &nervv1.MeshSummaryEvent{
				StatusBadge: fmt.Sprintf("stop_state:SYNC_COMPLETE:global:%d", syncSeq),
				EmittedAt:   timestamppb.Now(),
			},
		},
	}

	// 检查客户端声明的 after_barriers 是否落后于当前权威屏障。
	if len(afterBarriers) > 0 && len(refs) > 0 {
		curByScope := make(map[string]uint64, len(refs))
		for _, r := range refs {
			if sr, err := spi.FormatScopeRef(r.GetStreamKey()); err == nil {
				curByScope[sr] = r.GetSeq()
			}
		}
		lagging := false
		for _, ab := range afterBarriers {
			if ab == nil || ab.GetStreamKey() == nil {
				continue
			}
			if sr, err := spi.FormatScopeRef(ab.GetStreamKey()); err == nil {
				if curSeq, ok := curByScope[sr]; ok && ab.GetSeq() < curSeq {
					lagging = true
					break
				}
			}
		}
		if lagging {
			sub.ch <- &nervv1.WatchMeshSummaryResponse{
				SubscriptionId: id,
				Frame: &nervv1.WatchMeshSummaryResponse_Missed{
					Missed: &nervv1.MissedEvents{
						SubscriptionId: id,
						ScopeBarriers:  refs,
						ControlRevs:    revs,
						Reason:         "after_barriers_lagging",
					},
				},
			}
		}
	}

	h.summarySubs[id] = sub
	h.mu.Unlock()
	return sub
}

// SubscribeScope 创建按作用域过滤的 TailScope 订阅并立即注入首帧 initial_barriers。
func (h *Hub) SubscribeScope(ctx context.Context, scopeRef, channel string, bufSize int) *ScopeSub {
	return h.SubscribeScopeForOwner(ctx, "", scopeRef, channel, bufSize)
}

// SubscribeScopeForOwner 创建带 Owner 标识的 TailScope 订阅（用于 G-08 本 Owner 私有 draft_state 帧隔离推送）。
func (h *Hub) SubscribeScopeForOwner(ctx context.Context, ownerID, scopeRef, channel string, bufSize int) *ScopeSub {
	if bufSize <= 0 {
		bufSize = h.bufferSize
	}
	id := "scope_" + uuid.NewString()
	sub := &ScopeSub{
		ID:          id,
		OwnerID:     ownerID,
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
// R11-P0-01 C：在同一 h.mu.Lock() 临界区内原子完成“屏障/停机权威态更新 + 订阅者非阻塞入队”，
// 与 SubscribeSummaryAfterBarriers 构成严格全序，数学上杜绝重连建流漏发并发 stop_state 帧！
func (h *Hub) PublishSummary(ev *nervv1.MeshSummaryEvent) {
	if ev == nil {
		return
	}
	var barrierKey string
	if ref := ev.GetBarrier(); ref != nil && ref.GetStreamKey() != nil {
		if key, err := spi.FormatScopeRef(ref.GetStreamKey()); err == nil {
			barrierKey = key
		}
	}
	scopeKey, ep, order, isStopState := parseStopStateBadge(ev.GetStatusBadge())

	var overflowSubs []*SummarySub
	h.mu.Lock()
	if barrierKey != "" {
		h.recordBarrierKeyLocked(barrierKey, ev.GetBarrier())
	}
	if isStopState {
		prev := h.stopSummaries[scopeKey]
		shouldStore := true
		if prev != nil {
			if _, prevEp, prevOrd, pOk := parseStopStateBadge(prev.GetStatusBadge()); pOk {
				if ep < prevEp || (ep == prevEp && order < prevOrd) {
					shouldStore = false
				}
			}
		}
		if !shouldStore {
			h.mu.Unlock()
			return
		}
		h.stopSummaries[scopeKey] = proto.Clone(ev).(*nervv1.MeshSummaryEvent)
	}
	for _, s := range h.summarySubs {
		frame := &nervv1.WatchMeshSummaryResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.WatchMeshSummaryResponse_Summary{
				Summary: proto.Clone(ev).(*nervv1.MeshSummaryEvent),
			},
		}
		s.mu.Lock()
		if !s.closed && !s.missed {
			if len(s.ch) >= cap(s.ch)-1 {
				overflowSubs = append(overflowSubs, s)
			} else {
				s.ch <- frame
			}
		}
		s.mu.Unlock()
	}
	h.mu.Unlock()

	for _, s := range overflowSubs {
		h.failSummaryWithMissed(s, "slow_consumer_overflow")
	}
}

// PublishInboxUpdate 向归属同一 Owner 的 L1 订阅者扇出 Attention Inbox 变更事件（S-03 严格防跨 Owner 整卡广播）。
func (h *Hub) PublishInboxUpdate(item *nervv1.InboxItem) {
	if item == nil {
		return
	}
	targetOwner := ""
	var overflowSubs []*SummarySub

	h.mu.Lock()
	if card := item.GetCard(); card != nil {
		if card.GetCardRev() > h.controlRevs["card_rev"] {
			h.controlRevs["card_rev"] = card.GetCardRev()
		}
		targetOwner = card.GetOwnerId()
	}
	for _, s := range h.summarySubs {
		if targetOwner != "" && s.OwnerID != "" && s.OwnerID != targetOwner {
			continue
		}
		frame := &nervv1.WatchMeshSummaryResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.WatchMeshSummaryResponse_InboxUpdate{
				InboxUpdate: proto.Clone(item).(*nervv1.InboxItem),
			},
		}
		s.mu.Lock()
		if !s.closed && !s.missed {
			if len(s.ch) >= cap(s.ch)-1 {
				overflowSubs = append(overflowSubs, s)
			} else {
				s.ch <- frame
			}
		}
		s.mu.Unlock()
	}
	h.mu.Unlock()

	for _, s := range overflowSubs {
		h.failSummaryWithMissed(s, "slow_consumer_overflow")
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
		if s.ScopeRef == msg.GetScopeRef() && scopeChannelMatches(s.ChannelName, msg) {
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

func scopeChannelMatches(subChannel string, msg *nervv1.BoardMessage) bool {
	if subChannel == "" || subChannel == msg.GetChannel() {
		return true
	}
	// 兼容历史未显式落盘频道的 Swarm 公开消息（仅限 board:// 且订阅主频道 "main"）。
	return subChannel == "main" && msg.GetChannel() == "" && isSwarmBoardMessage(msg)
}

func isSwarmBoardMessage(msg *nervv1.BoardMessage) bool {
	if sk := msg.GetRef().GetStreamKey(); sk != nil {
		return sk.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM
	}
	return strings.HasPrefix(msg.GetScopeRef(), "board://")
}

// PublishRoomState 向匹配 scopeRef 的 TailScope 订阅者扇出房间状态头更新（B-08：广播前剥离单人私有视角字段防跨人泄露）。
func (h *Hub) PublishRoomState(scopeRef string, header *nervv1.RoomStateHeader) {
	if scopeRef == "" || header == nil {
		return
	}
	publicHeader := proto.Clone(header).(*nervv1.RoomStateHeader)
	publicHeader.MyRole = nervv1.RoomRole_ROOM_ROLE_UNSPECIFIED
	publicHeader.MyCommitRef = ""
	publicHeader.AllowedActions = nil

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
				RoomState: proto.Clone(publicHeader).(*nervv1.RoomStateHeader),
			},
		}
		h.deliverScope(s, frame)
	}
}

// PublishAgentPresence 向匹配 scopeRef 的 TailScope 订阅者扇出 Agent 实时状态变化帧（G-08）。
func (h *Hub) PublishAgentPresence(scopeRef string, presence *nervv1.AgentPresence) {
	if scopeRef == "" || presence == nil {
		return
	}
	if presence.GetBarrier() != nil {
		h.RecordBarrier(presence.GetBarrier())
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
			Frame: &nervv1.TailScopeResponse_AgentPresence{
				AgentPresence: proto.Clone(presence).(*nervv1.AgentPresence),
			},
		}
		h.deliverScope(s, frame)
	}
}

// PublishDraftState 向匹配 scopeRef 且严格归属同一 ownerID 的 TailScope 订阅者扇出 draft_wait 倒计时帧（G-08）。
func (h *Hub) PublishDraftState(scopeRef, ownerID string, state *nervv1.DraftState) {
	if scopeRef == "" || ownerID == "" || state == nil {
		return
	}
	h.mu.RLock()
	subs := make([]*ScopeSub, 0, len(h.scopeSubs))
	for _, s := range h.scopeSubs {
		if s.ScopeRef == scopeRef && s.OwnerID == ownerID {
			subs = append(subs, s)
		}
	}
	h.mu.RUnlock()

	for _, s := range subs {
		frame := &nervv1.TailScopeResponse{
			SubscriptionId: s.ID,
			Frame: &nervv1.TailScopeResponse_DraftState{
				DraftState: proto.Clone(state).(*nervv1.DraftState),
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
