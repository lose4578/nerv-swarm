package clitui

import (
	"context"
	"sync"
	"time"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// streamStatusMsg 通知 TUI 当前实时事件流是否处于在线直连态（● LIVE / ○ POLL）。
type streamStatusMsg struct {
	live bool
}

// streamEventMsg 表示从 WatchMeshSummary 或 TailScope 收到实时变更信号，驱动快照刷新。
type streamEventMsg struct {
	source string
}

// tuiStreamManager 管理全局 WatchMeshSummary 与当前选中 Swarm 的 TailScope 订阅生命周期。
// 切群或退出时严格取消上下文并等待 goroutine 回收，杜绝泄漏；不可用时平滑退回轮询模式。
type tuiStreamManager struct {
	clients  *Clients
	clientID string
	send     func(any)

	rootCtx    context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup

	publishMu sync.Mutex // 串行化「计算在线态 → 投递」，避免多协程乱序投递留下过期状态

	mu            sync.Mutex
	summaryLive   bool
	scopeLive     bool
	lastLive      bool
	lastEmitAt    time.Time
	trailingTimer *time.Timer
	scopeRef      string
	scopeCancel   context.CancelFunc
	scopeWG       sync.WaitGroup
}

func newTUIStreamManager(parent context.Context, clients *Clients, clientID string, send func(any)) *tuiStreamManager {
	rootCtx, rootCancel := context.WithCancel(parent)
	return &tuiStreamManager{
		clients:    clients,
		clientID:   firstNonEmpty(clientID, "nervctl"),
		send:       send,
		rootCtx:    rootCtx,
		rootCancel: rootCancel,
	}
}

// Start 启动全局 WatchMeshSummary 订阅，并按初始作用域启动 TailScope 订阅。
func (sm *tuiStreamManager) Start(initialScopeRef string) {
	if sm == nil || sm.clients == nil || sm.clients.Stream == nil {
		return
	}
	sm.wg.Add(1)
	go sm.runMeshSummaryLoop()
	if initialScopeRef != "" {
		sm.SwitchScope(initialScopeRef)
	}
}

// SwitchScope 在切换蜂群时严格取消旧 TailScope 订阅并建立新作用域流。
// 它由界面的 Update 同步调用，而 send 会等待同一个消息循环取走消息，因此状态投递一律放到后台协程，避免自锁。
func (sm *tuiStreamManager) SwitchScope(scopeRef string) {
	if sm == nil || sm.clients == nil || sm.clients.Stream == nil {
		return
	}
	sm.mu.Lock()
	if sm.scopeRef == scopeRef && sm.scopeCancel != nil {
		sm.mu.Unlock()
		return
	}
	prevCancel := sm.scopeCancel
	sm.scopeRef = scopeRef
	sm.scopeLive = false
	var sCtx context.Context
	sm.scopeCancel = nil
	if scopeRef != "" {
		sCtx, sm.scopeCancel = context.WithCancel(sm.rootCtx)
	}
	sm.scopeWG.Add(1)
	sm.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	go func() {
		defer sm.scopeWG.Done()
		sm.publishLiveState()
		if scopeRef != "" {
			sm.runTailScopeLoop(sCtx, scopeRef)
		}
	}()
}

// Close 停止全部流订阅并等待后台协程彻底退出。
func (sm *tuiStreamManager) Close() {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	if sm.trailingTimer != nil {
		sm.trailingTimer.Stop()
		sm.trailingTimer = nil
	}
	if sm.scopeCancel != nil {
		sm.scopeCancel()
		sm.scopeCancel = nil
	}
	sm.mu.Unlock()
	sm.rootCancel()
	sm.scopeWG.Wait()
	sm.wg.Wait()
}

func (sm *tuiStreamManager) setSummaryLive(live bool) {
	sm.mu.Lock()
	sm.summaryLive = live
	sm.mu.Unlock()
	sm.publishLiveState()
}

func (sm *tuiStreamManager) setScopeLive(live bool) {
	sm.mu.Lock()
	sm.scopeLive = live
	sm.mu.Unlock()
	sm.publishLiveState()
}

func (sm *tuiStreamManager) publishLiveState() {
	sm.publishMu.Lock()
	defer sm.publishMu.Unlock()
	sm.mu.Lock()
	nowLive := sm.summaryLive || sm.scopeLive
	changed := nowLive != sm.lastLive
	sm.lastLive = nowLive
	sm.mu.Unlock()
	if changed && sm.send != nil {
		sm.send(streamStatusMsg{live: nowLive})
	}
}

// emitThrottledEvent 对高频流事件执行 180ms 前缘+尾缘节流合并，避免突发消息风暴又绝不漏刷尾部变更。
func (sm *tuiStreamManager) emitThrottledEvent(source string) {
	const window = 180 * time.Millisecond
	now := time.Now()
	sm.mu.Lock()
	if sm.rootCtx.Err() != nil {
		sm.mu.Unlock()
		return
	}
	elapsed := now.Sub(sm.lastEmitAt)
	if sm.lastEmitAt.IsZero() || elapsed >= window {
		sm.lastEmitAt = now
		if sm.trailingTimer != nil {
			sm.trailingTimer.Stop()
			sm.trailingTimer = nil
		}
		sm.mu.Unlock()
		if sm.send != nil {
			sm.send(streamEventMsg{source: source})
		}
		return
	}
	if sm.trailingTimer == nil {
		wait := window - elapsed
		sm.trailingTimer = time.AfterFunc(wait, func() {
			sm.mu.Lock()
			sm.trailingTimer = nil
			if sm.rootCtx.Err() != nil {
				sm.mu.Unlock()
				return
			}
			sm.lastEmitAt = time.Now()
			sm.mu.Unlock()
			if sm.send != nil {
				sm.send(streamEventMsg{source: source})
			}
		})
	}
	sm.mu.Unlock()
}

func (sm *tuiStreamManager) runMeshSummaryLoop() {
	defer sm.wg.Done()
	backoff := 800 * time.Millisecond
	const maxBackoff = 8 * time.Second

	for {
		if sm.rootCtx.Err() != nil {
			sm.setSummaryLive(false)
			return
		}
		stream, err := sm.clients.Stream.WatchMeshSummary(sm.rootCtx, connect.NewRequest(&nervv1.WatchMeshSummaryRequest{
			ClientId: sm.clientID,
		}))
		if err != nil {
			sm.setSummaryLive(false)
			if isStreamPermanentUnavailable(err) {
				return
			}
			if !sleepCtx(sm.rootCtx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		// 成功建立流连接后逐帧读取；收到首帧屏障即标为 LIVE。
		receivedAny := false
		for stream.Receive() {
			if !receivedAny {
				receivedAny = true
				backoff = 800 * time.Millisecond
				sm.setSummaryLive(true)
			}
			msg := stream.Msg()
			switch msg.GetFrame().(type) {
			case *nervv1.WatchMeshSummaryResponse_Summary,
				*nervv1.WatchMeshSummaryResponse_InboxUpdate,
				*nervv1.WatchMeshSummaryResponse_Missed:
				sm.emitThrottledEvent("mesh_summary")
			}
		}
		sErr := stream.Err()
		_ = stream.Close()
		sm.setSummaryLive(false)

		if sm.rootCtx.Err() != nil || isStreamPermanentUnavailable(sErr) {
			return
		}
		if !sleepCtx(sm.rootCtx, backoff) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (sm *tuiStreamManager) runTailScopeLoop(ctx context.Context, scopeRef string) {
	backoff := 800 * time.Millisecond
	const maxBackoff = 8 * time.Second

	for {
		if ctx.Err() != nil {
			sm.setScopeLive(false)
			return
		}
		stream, err := sm.clients.Stream.TailScope(ctx, connect.NewRequest(&nervv1.TailScopeRequest{
			ScopeRef:       scopeRef,
			MaxBufferItems: 64,
		}))
		if err != nil {
			sm.setScopeLive(false)
			if isStreamPermanentUnavailable(err) {
				return
			}
			if !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}

		receivedAny := false
		for stream.Receive() {
			if !receivedAny {
				receivedAny = true
				backoff = 800 * time.Millisecond
				sm.setScopeLive(true)
			}
			msg := stream.Msg()
			switch msg.GetFrame().(type) {
			case *nervv1.TailScopeResponse_Message,
				*nervv1.TailScopeResponse_RoomState,
				*nervv1.TailScopeResponse_AgentPresence,
				*nervv1.TailScopeResponse_Missed:
				sm.emitThrottledEvent("tail_scope")
			}
		}
		sErr := stream.Err()
		_ = stream.Close()
		sm.setScopeLive(false)

		if ctx.Err() != nil || isStreamPermanentUnavailable(sErr) {
			return
		}
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func isStreamPermanentUnavailable(err error) bool {
	if err == nil {
		return false
	}
	code := connect.CodeOf(err)
	return code == connect.CodeUnimplemented || code == connect.CodeNotFound
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
