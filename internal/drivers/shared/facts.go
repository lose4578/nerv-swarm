package shared

import (
	"sync"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// MaxSurfacePayloadBytes 限定单条 L2 FactSurfaceChunk 遥测载荷上限（64 KiB），避免大报文拖垮流扇出。
const MaxSurfacePayloadBytes = 64 * 1024

// BoundSurfacePayload 复制并按 MaxSurfacePayloadBytes 截断单条 L2 遥测片段载荷。
func BoundSurfacePayload(raw []byte) []byte {
	if len(raw) == 0 {
		return nil
	}
	if len(raw) > MaxSurfacePayloadBytes {
		raw = raw[:MaxSurfacePayloadBytes]
	}
	out := make([]byte, len(raw))
	copy(out, raw)
	return out
}

// FactBroadcaster 为单个受管会话提供严格单调 EventOffset 与无损多订阅扇出：
// 1. Emit 永不阻塞调用方（holder/SSE 读循环零反压）；
// 2. 每个订阅者拥有独立游标泵，即使消费端短暂受阻导致通道缓冲满，也不会静默丢弃 FactProcExited/FactGap 或任何业务事实；
// 3. 当启用有限窗口 maxHistory > 0 且慢订阅者落出窗口时，明确发射 FactGap，并永久兜底保留终态 FactProcExited 确保必达；
// 4. 只有泵协程写/关闭 ch，Close 取消后同步等待泵退出，彻底杜绝关闭后发送数据竞态。
type FactBroadcaster struct {
	mu         sync.Mutex
	lastOffset spi.EventOffset
	baseIdx    uint64
	maxHistory int
	history    []spi.DriverFact
	exitedFact *spi.DriverFact
	subs       map[*losslessFactStream]struct{}
}

// NewFactBroadcaster 创建无界会话级无损事实广播器。
func NewFactBroadcaster() *FactBroadcaster {
	return NewBoundedFactBroadcaster(0)
}

// NewFactBroadcasterFrom 创建以指定已消费偏移为起点的事实广播器（供重启 Reattach 续读使用，确保新事实偏移严格单调递增）。
func NewFactBroadcasterFrom(after spi.EventOffset) *FactBroadcaster {
	return &FactBroadcaster{
		lastOffset: after,
		subs:       make(map[*losslessFactStream]struct{}),
	}
}

// NewBoundedFactBroadcaster 创建带可选历史窗口上限的事实广播器（maxHistory <= 0 表示无界）。
func NewBoundedFactBroadcaster(maxHistory int) *FactBroadcaster {
	return &FactBroadcaster{
		maxHistory: maxHistory,
		subs:       make(map[*losslessFactStream]struct{}),
	}
}

// Emit 分配严格单调递增的 EventOffset（至少为 max(lastOffset+1, fact.Offset)），持久化至会话历史并唤醒全部订阅者。
func (b *FactBroadcaster) Emit(fact spi.DriverFact) {
	b.mu.Lock()
	if fact.Offset <= b.lastOffset {
		fact.Offset = b.lastOffset + 1
	}
	b.lastOffset = fact.Offset
	if fact.Kind == spi.FactProcExited {
		copied := fact
		b.exitedFact = &copied
	}
	b.history = append(b.history, fact)
	if b.maxHistory > 0 && len(b.history) > b.maxHistory {
		drop := len(b.history) - b.maxHistory
		b.history = append([]spi.DriverFact(nil), b.history[drop:]...)
		b.baseIdx += uint64(drop)
	}
	for sub := range b.subs {
		select {
		case sub.notify <- struct{}{}:
		default:
		}
	}
	b.mu.Unlock()
}

// Subscribe 创建从 after（不含）开始消费的无损事实事件流。
func (b *FactBroadcaster) Subscribe(after spi.EventOffset) spi.DriverFactsStream {
	sub := &losslessFactStream{
		b:      b,
		ch:     make(chan spi.DriverFact, 64),
		notify: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	b.mu.Lock()
	b.subs[sub] = struct{}{}
	b.mu.Unlock()

	go sub.pump(after)
	return sub
}

// CloseAll 关闭当前所有活跃订阅流并等待各自泵协程退出。
func (b *FactBroadcaster) CloseAll() {
	b.mu.Lock()
	subs := make([]*losslessFactStream, 0, len(b.subs))
	for sub := range b.subs {
		subs = append(subs, sub)
	}
	b.mu.Unlock()
	for _, sub := range subs {
		_ = sub.Close()
	}
}

type losslessFactStream struct {
	b         *FactBroadcaster
	ch        chan spi.DriverFact
	notify    chan struct{}
	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

func (s *losslessFactStream) Events() <-chan spi.DriverFact { return s.ch }
func (s *losslessFactStream) Err() error                    { return nil }

func (s *losslessFactStream) Close() error {
	s.closeOnce.Do(func() {
		s.b.mu.Lock()
		delete(s.b.subs, s)
		s.b.mu.Unlock()
		close(s.stopCh)
		<-s.doneCh
	})
	return nil
}

func (s *losslessFactStream) pump(after spi.EventOffset) {
	defer close(s.doneCh)
	defer close(s.ch)

	initialized := false
	var nextLogical uint64
	lastDelivered := after
	exitedDelivered := false

	for {
		var batch []spi.DriverFact

		s.b.mu.Lock()
		if len(s.b.history) > 0 {
			first := s.b.history[0]
			if !initialized {
				initialized = true
				if s.b.baseIdx > 0 && after > 0 && uint64(after)+1 < uint64(first.Offset) {
					batch = append(batch, spi.DriverFact{
						Offset:     first.Offset - 1,
						Kind:       spi.FactGap,
						InstanceID: first.InstanceID,
						RunEpoch:   first.RunEpoch,
						ConnEpoch:  first.ConnEpoch,
						Gap: &holderv1.GapNotice{
							RequestedOffset:      uint64(after),
							FirstAvailableOffset: uint64(first.Offset),
							Reason:               "请求偏移已早于内存事实环形缓冲窗口",
						},
						ObservedAt: time.Now(),
					})
				}
				nextLogical = s.b.baseIdx
			} else if nextLogical < s.b.baseIdx {
				// 慢订阅者在历史窗口截断前尚未读完：明确发射 FactGap 绝不静默丢事件
				batch = append(batch, spi.DriverFact{
					Offset:     first.Offset - 1,
					Kind:       spi.FactGap,
					InstanceID: first.InstanceID,
					RunEpoch:   first.RunEpoch,
					ConnEpoch:  first.ConnEpoch,
					Gap: &holderv1.GapNotice{
						RequestedOffset:      uint64(lastDelivered),
						FirstAvailableOffset: uint64(first.Offset),
						Reason:               "慢订阅者已落出内存事实窗口，已跳过被截断事实",
					},
					ObservedAt: time.Now(),
				})
				nextLogical = s.b.baseIdx
			}

			endLogical := s.b.baseIdx + uint64(len(s.b.history))
			if nextLogical < endLogical {
				start := int(nextLogical - s.b.baseIdx)
				for _, f := range s.b.history[start:] {
					if f.Offset > after {
						batch = append(batch, f)
					}
				}
				nextLogical = endLogical
			}
		}

		// 终态 FactProcExited 兜底：即使窗口极端截断或历史为空，也确保终态退出事实 100% 必达
		if s.b.exitedFact != nil && !exitedDelivered && s.b.exitedFact.Offset > after {
			alreadyQueued := false
			for _, f := range batch {
				if f.Kind == spi.FactProcExited && f.Offset == s.b.exitedFact.Offset {
					alreadyQueued = true
					break
				}
			}
			if !alreadyQueued {
				batch = append(batch, *s.b.exitedFact)
			}
		}
		s.b.mu.Unlock()

		for _, fact := range batch {
			select {
			case s.ch <- fact:
				if fact.Offset > lastDelivered {
					lastDelivered = fact.Offset
				}
				if fact.Kind == spi.FactProcExited {
					exitedDelivered = true
				}
			case <-s.stopCh:
				return
			}
		}

		s.b.mu.Lock()
		hasMore := (len(s.b.history) > 0 && (!initialized || nextLogical < s.b.baseIdx+uint64(len(s.b.history)))) ||
			(s.b.exitedFact != nil && !exitedDelivered && s.b.exitedFact.Offset > after)
		s.b.mu.Unlock()
		if hasMore {
			continue
		}

		select {
		case <-s.notify:
		case <-s.stopCh:
			return
		}
	}
}
