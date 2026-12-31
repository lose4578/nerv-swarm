package core

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultBusHistoryLimit 为 MemoryBus 每个蜂群默认保留的事件历史上限。
	DefaultBusHistoryLimit = 4096
	defaultSubscriberBuf   = 64
)

type busWaiter struct {
	filter WaitFilter
	ch     chan struct{}
}

type busSubscriber struct {
	swarmID string
	ch      chan BusEvent
	closed  bool
}

// MemoryBus 是纯内存、并发安全的 EventBus 实现，支持零轮询阻塞等待与按蜂群广播。
type MemoryBus struct {
	mu           sync.Mutex
	historyLimit int
	history      map[string][]BusEvent
	waiters      map[uint64]*busWaiter
	subs         map[uint64]*busSubscriber
	nextID       uint64
}

var _ EventBus = (*MemoryBus)(nil)

// NewMemoryBus 创建内存事件总线；historyLimit==0 使用默认值，负数直接报错。
func NewMemoryBus(historyLimit int) (*MemoryBus, error) {
	if historyLimit < 0 {
		return nil, fmt.Errorf("%w: MemoryBus 历史上限不能为负数 (%d)", ErrInvalidArgument, historyLimit)
	}
	if historyLimit == 0 {
		historyLimit = DefaultBusHistoryLimit
	}
	return &MemoryBus{
		historyLimit: historyLimit,
		history:      make(map[string][]BusEvent),
		waiters:      make(map[uint64]*busWaiter),
		subs:         make(map[uint64]*busSubscriber),
	}, nil
}

func (b *MemoryBus) ensureInitLocked() {
	if b.historyLimit <= 0 {
		b.historyLimit = DefaultBusHistoryLimit
	}
	if b.history == nil {
		b.history = make(map[string][]BusEvent)
	}
	if b.waiters == nil {
		b.waiters = make(map[uint64]*busWaiter)
	}
	if b.subs == nil {
		b.subs = make(map[uint64]*busSubscriber)
	}
}

// Publish 写入事件历史，即时唤醒匹配的 Wait 调用方并向订阅者非阻塞广播。
// BusEventForum 允许不绑定特定 SwarmID（跨项目全局论坛事件），直接广播至全局订阅者。
func (b *MemoryBus) Publish(event BusEvent) {
	swarmID := strings.TrimSpace(event.SwarmID)
	if swarmID == "" && event.Kind != BusEventForum {
		return
	}
	ev := cloneBusEvent(event)
	ev.SwarmID = swarmID
	if ev.PublishedAt.IsZero() {
		ev.PublishedAt = time.Now().UTC()
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	b.ensureInitLocked()

	if swarmID != "" {
		hist := append(b.history[swarmID], ev)
		if len(hist) > b.historyLimit {
			hist = append([]BusEvent(nil), hist[len(hist)-b.historyLimit:]...)
		}
		b.history[swarmID] = hist

		for _, w := range b.waiters {
			if MatchesWaitFilter(ev, w.filter) {
				select {
				case w.ch <- struct{}{}:
				default:
				}
			}
		}
	}

	for _, sub := range b.subs {
		if sub.closed {
			continue
		}
		if sub.swarmID != "" && sub.swarmID != ev.SwarmID {
			continue
		}
		select {
		case sub.ch <- cloneBusEvent(ev):
		default:
		}
	}
}

// Wait 阻塞等待满足 filter 条件的新消息事件；若历史中已存在 Seq > Since 的匹配事件则立即返回。
func (b *MemoryBus) Wait(ctx context.Context, filter WaitFilter) ([]BusEvent, error) {
	if strings.TrimSpace(filter.SwarmID) == "" {
		return nil, fmt.Errorf("%w: WaitFilter.SwarmID 不能为空", ErrInvalidArgument)
	}
	if filter.Since < 0 {
		return nil, fmt.Errorf("%w: WaitFilter.Since 不能为负数 (%d)", ErrInvalidArgument, filter.Since)
	}
	if filter.MentionsOnly && strings.TrimSpace(filter.MemberName) == "" {
		return nil, fmt.Errorf("%w: MentionsOnly 为 true 时 MemberName 不能为空", ErrInvalidArgument)
	}

	b.mu.Lock()
	b.ensureInitLocked()
	if matched := b.collectMatchedLocked(filter); len(matched) > 0 {
		b.mu.Unlock()
		return matched, nil
	}
	if err := ctx.Err(); err != nil {
		b.mu.Unlock()
		return nil, err
	}

	b.nextID++
	id := b.nextID
	w := &busWaiter{
		filter: filter,
		ch:     make(chan struct{}, 1),
	}
	b.waiters[id] = w
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		delete(b.waiters, id)
		b.mu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w.ch:
			b.mu.Lock()
			matched := b.collectMatchedLocked(filter)
			b.mu.Unlock()
			if len(matched) > 0 {
				return matched, nil
			}
		}
	}
}

// Subscribe 订阅指定蜂群（swarmID 为空时订阅全部蜂群）的实时事件流；调用返回函数取消订阅并关闭通道。
func (b *MemoryBus) Subscribe(swarmID string) (<-chan BusEvent, func()) {
	b.mu.Lock()
	b.ensureInitLocked()
	b.nextID++
	id := b.nextID
	sub := &busSubscriber{
		swarmID: swarmID,
		ch:      make(chan BusEvent, defaultSubscriberBuf),
	}
	b.subs[id] = sub
	b.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			if cur, ok := b.subs[id]; ok {
				cur.closed = true
				delete(b.subs, id)
				close(cur.ch)
			}
			b.mu.Unlock()
		})
	}
	return sub.ch, cancel
}

// MinBufferedSeq 返回内存总线当前为指定蜂群保留的最小消息事件 Seq；
// 若该蜂群缓冲为空（冷启动）或不含任何消息事件，返回 0，供 wait 触发存储回查。
func (b *MemoryBus) MinBufferedSeq(swarmID string) int64 {
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var minSeq int64
	for _, ev := range b.history[id] {
		if ev.Kind != BusEventMessage || ev.Seq <= 0 {
			continue
		}
		if minSeq == 0 || ev.Seq < minSeq {
			minSeq = ev.Seq
		}
	}
	return minSeq
}

func (b *MemoryBus) collectMatchedLocked(filter WaitFilter) []BusEvent {
	var matched []BusEvent
	for _, ev := range b.history[filter.SwarmID] {
		if MatchesWaitFilter(ev, filter) {
			matched = append(matched, cloneBusEvent(ev))
		}
	}
	return matched
}

// MatchesWaitFilter 判定单条事件是否命中等待过滤条件（含 DM 参与者读侧隔离、组前缀匹配与主控结单唤醒）。
func MatchesWaitFilter(ev BusEvent, f WaitFilter) bool {
	if ev.Kind != BusEventMessage {
		return false
	}
	if ev.SwarmID != f.SwarmID || ev.Seq <= f.Since {
		return false
	}
	if f.Channel != "" && !channelMatchesWaitFilter(ev.Channel, ev.Sender, f.Channel) {
		return false
	}
	if f.MemberName != "" && strings.EqualFold(ev.Sender, f.MemberName) {
		return false
	}
	// 非主控成员绝不能通过 wait（含 mentions_only=false）窃听第三方私聊。
	if IsDMChannel(ev.Channel) && f.MemberName != "" && !strings.EqualFold(f.MemberName, "coordinator") {
		if !DMChannelInvolves(ev.Channel, ev.Sender, f.MemberName) {
			return false
		}
	}
	if !f.MentionsOnly {
		return true
	}
	if strings.EqualFold(f.MemberName, "coordinator") && ev.Message != nil && ev.Message.Done {
		return true
	}
	if DMChannelInvolves(ev.Channel, ev.Sender, f.MemberName) {
		return true
	}
	for _, m := range ev.Mentions {
		if strings.EqualFold(m, "all") || strings.EqualFold(m, f.MemberName) || matchesGroupPrefix(f.MemberName, m) {
			return true
		}
	}
	return false
}

// channelMatchesWaitFilter 判定事件频道是否命中等待过滤频道，支持规范双段私聊兼容历史单段行。
func channelMatchesWaitFilter(evChannel, evSender, filterChannel string) bool {
	if evChannel == filterChannel {
		return true
	}
	a, b, canonical := ParseDMChannel(filterChannel)
	if !canonical {
		return false
	}
	ea, eb, ec := ParseDMChannel(evChannel)
	if ea == "" {
		return false
	}
	if ec {
		return ea == a && eb == b
	}
	sender := strings.ToLower(strings.TrimSpace(evSender))
	return (ea == a && sender == b) || (ea == b && sender == a)
}

// matchesGroupPrefix 判定形如 worker-1 的编号成员是否命中组前缀 @worker。
func matchesGroupPrefix(memberName, mention string) bool {
	member := strings.ToLower(memberName)
	prefix := strings.ToLower(mention) + "-"
	if !strings.HasPrefix(member, prefix) {
		return false
	}
	suffix := member[len(prefix):]
	if suffix == "" {
		return false
	}
	for i := 0; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return false
		}
	}
	return true
}

func cloneBusEvent(ev BusEvent) BusEvent {
	cp := ev
	if len(ev.Mentions) > 0 {
		cp.Mentions = append([]string(nil), ev.Mentions...)
	}
	if ev.Message != nil {
		m := *ev.Message
		if len(m.Mentions) > 0 {
			m.Mentions = append([]string(nil), m.Mentions...)
		}
		if len(m.Links) > 0 {
			m.Links = append([]string(nil), m.Links...)
		}
		if len(m.Refs) > 0 {
			m.Refs = append([]string(nil), m.Refs...)
		}
		cp.Message = &m
	}
	if ev.Agent != nil {
		a := *ev.Agent
		if a.Footprint != nil {
			fp := *a.Footprint
			if len(fp.TouchedPaths) > 0 {
				fp.TouchedPaths = append([]string(nil), fp.TouchedPaths...)
			}
			if len(fp.ActiveChannels) > 0 {
				fp.ActiveChannels = append([]string(nil), fp.ActiveChannels...)
			}
			if fp.CompactCount != nil {
				v := *fp.CompactCount
				fp.CompactCount = &v
			}
			if fp.FillRatio != nil {
				v := *fp.FillRatio
				fp.FillRatio = &v
			}
			if fp.LastProgressAt != nil {
				t := *fp.LastProgressAt
				fp.LastProgressAt = &t
			}
			a.Footprint = &fp
		}
		cp.Agent = &a
	}
	if ev.Swarm != nil {
		sw := *ev.Swarm
		cp.Swarm = &sw
	}
	if ev.Debate != nil {
		d := *ev.Debate
		if len(d.ContextRefs) > 0 {
			d.ContextRefs = append([]string(nil), d.ContextRefs...)
		}
		if len(d.Participants) > 0 {
			d.Participants = append([]DebateParticipant(nil), d.Participants...)
		}
		if d.CompletedAt != nil {
			t := *d.CompletedAt
			d.CompletedAt = &t
		}
		cp.Debate = &d
	}
	if ev.Arbiter != nil {
		arb := *ev.Arbiter
		cp.Arbiter = &arb
	}
	if ev.Room != nil {
		r := *ev.Room
		if r.ClosedAt != nil {
			t := *r.ClosedAt
			r.ClosedAt = &t
		}
		cp.Room = &r
	}
	if ev.RoomMessage != nil {
		rm := *ev.RoomMessage
		if len(rm.Refs) > 0 {
			rm.Refs = append([]string(nil), rm.Refs...)
		}
		if len(rm.Mentions) > 0 {
			rm.Mentions = append([]string(nil), rm.Mentions...)
		}
		cp.RoomMessage = &rm
	}
	if ev.ForumThread != nil {
		ft := *ev.ForumThread
		if len(ft.Tags) > 0 {
			ft.Tags = append([]string(nil), ft.Tags...)
		}
		if len(ft.Refs) > 0 {
			ft.Refs = append([]string(nil), ft.Refs...)
		}
		cp.ForumThread = &ft
	}
	if ev.ForumReply != nil {
		fr := *ev.ForumReply
		if len(fr.Refs) > 0 {
			fr.Refs = append([]string(nil), fr.Refs...)
		}
		if len(fr.Mentions) > 0 {
			fr.Mentions = append([]string(nil), fr.Mentions...)
		}
		cp.ForumReply = &fr
	}
	return cp
}
