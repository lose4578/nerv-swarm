package delivery

import (
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// DefaultDraftWaitHardCap 为人类打字草稿避让自首个被挡待件起算的非续期绝对硬上限（60 秒，Doc 02 §4.5）。
const DefaultDraftWaitHardCap = 60 * time.Second

type draftTargetKey struct {
	ownerID        string
	targetScopeRef string
	targetAgentID  string
}

type draftEntry struct {
	activeClients  map[string]time.Time
	firstBlockedAt time.Time
	released       bool
	timer          *time.Timer
}

// DraftTracker 维护按键驱动的同 Owner draft_wait 避让状态，并在 60s 硬上限到时自动释放一次调度。
type DraftTracker struct {
	mu        sync.Mutex
	wg        sync.WaitGroup
	hardCap   time.Duration
	now       func() time.Time
	entries   map[draftTargetKey]*draftEntry
	onRelease func(agentID string)
	closed    bool
}

// NewDraftTracker 创建 draft_wait 跟踪器。
func NewDraftTracker(hardCap time.Duration, nowFn func() time.Time, onRelease func(agentID string)) *DraftTracker {
	if hardCap <= 0 {
		hardCap = DefaultDraftWaitHardCap
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &DraftTracker{
		hardCap:   hardCap,
		now:       nowFn,
		entries:   make(map[draftTargetKey]*draftEntry),
		onRelease: onRelease,
	}
}

// Update 处理客户端按键驱动的草稿活跃租约；多端并发心跳绝不重置 firstBlockedAt 硬上限计时器。
func (d *DraftTracker) Update(ownerID string, req *nervv1.UpdateDraftRequest) *nervv1.DraftState {
	d.mu.Lock()
	defer d.mu.Unlock()

	key := draftTargetKey{
		ownerID:        ownerID,
		targetScopeRef: req.GetTargetScopeRef(),
		targetAgentID:  req.GetTargetAgentId(),
	}
	now := d.now()

	if !req.GetActive() {
		if ent, ok := d.entries[key]; ok {
			delete(ent.activeClients, req.GetClientId())
			if len(ent.activeClients) == 0 {
				d.stopEntryTimerLocked(ent)
				delete(d.entries, key)
			}
		}
		return &nervv1.DraftState{
			OwnerId:        ownerID,
			TargetScopeRef: req.GetTargetScopeRef(),
			TargetAgentId:  req.GetTargetAgentId(),
			ClientId:       req.GetClientId(),
			Active:         false,
		}
	}

	ent, ok := d.entries[key]
	if !ok {
		ent = &draftEntry{activeClients: make(map[string]time.Time)}
		d.entries[key] = ent
	}
	// 上一轮到达 60s 强制释放后，仅在收到新一轮按键激活时才允许开启下一轮草稿租约。
	if ent.released {
		ent.firstBlockedAt = time.Time{}
		ent.released = false
	}
	ent.activeClients[req.GetClientId()] = now

	remMs := d.remainingMsLocked(ent, now)
	return &nervv1.DraftState{
		OwnerId:            ownerID,
		TargetScopeRef:     req.GetTargetScopeRef(),
		TargetAgentId:      req.GetTargetAgentId(),
		ClientId:           req.GetClientId(),
		Active:             true,
		HardCapRemainingMs: remMs,
	}
}

// ShouldDefer 判断面向指定 (ownerID, scopeRef, agentID) 的非控制投递是否应暂缓。
// 首个被挡待件到达时启动非续期 60s 硬上限；到达上限自动清除当前避让并放行一次调度。
func (d *DraftTracker) ShouldDefer(ownerID, scopeRef, agentID string) (deferNow bool, remainingMs uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.now()
	matched := d.findMatchingEntriesLocked(ownerID, scopeRef, agentID)
	if len(matched) == 0 {
		return false, 0
	}

	var maxRem uint32
	anyDeferred := false
	for _, item := range matched {
		ent := item.entry
		if len(ent.activeClients) == 0 || ent.released {
			continue
		}
		if ent.firstBlockedAt.IsZero() {
			ent.firstBlockedAt = now
			d.armHardCapTimerLocked(item.key, ent, agentID)
		}
		elapsed := now.Sub(ent.firstBlockedAt)
		if elapsed >= d.hardCap {
			d.stopEntryTimerLocked(ent)
			ent.released = true
			continue
		}
		anyDeferred = true
		rem := uint32((d.hardCap - elapsed).Milliseconds())
		if rem > maxRem {
			maxRem = rem
		}
	}
	return anyDeferred, maxRem
}

// Status 查询指定 Agent 当前草稿避让态与 60s 非续期剩余时间（供 ExplainAgent 展示）。
func (d *DraftTracker) Status(ownerID, agentID string) (active bool, remainingMs uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.now()
	for k, ent := range d.entries {
		if k.ownerID != ownerID || (k.targetAgentID != "" && k.targetAgentID != agentID) {
			continue
		}
		if len(ent.activeClients) == 0 || ent.released {
			continue
		}
		if !ent.firstBlockedAt.IsZero() && now.Sub(ent.firstBlockedAt) >= d.hardCap {
			d.stopEntryTimerLocked(ent)
			ent.released = true
			continue
		}
		active = true
		rem := d.remainingMsLocked(ent, now)
		if rem > remainingMs {
			remainingMs = rem
		}
	}
	return active, remainingMs
}

// FlushExpired 扫描并释放所有已到 60s 硬上限的草稿租约，返回被释放的 Agent 列表（便于确定性测试）。
func (d *DraftTracker) FlushExpired() []string {
	d.mu.Lock()
	now := d.now()
	var releasedAgents []string
	for k, ent := range d.entries {
		if len(ent.activeClients) == 0 || ent.released || ent.firstBlockedAt.IsZero() {
			continue
		}
		if now.Sub(ent.firstBlockedAt) >= d.hardCap {
			d.stopEntryTimerLocked(ent)
			ent.released = true
			if k.targetAgentID != "" {
				releasedAgents = append(releasedAgents, k.targetAgentID)
			}
		}
	}
	cb := d.onRelease
	d.mu.Unlock()

	if cb != nil {
		for _, id := range releasedAgents {
			cb(id)
		}
	}
	return releasedAgents
}

// Close 停止全部活跃硬上限计时器，并等待所有已在途的释放回调彻底完成后再返回（零收尾竞态）。
func (d *DraftTracker) Close() {
	d.mu.Lock()
	d.closed = true
	for _, ent := range d.entries {
		d.stopEntryTimerLocked(ent)
	}
	d.entries = make(map[draftTargetKey]*draftEntry)
	d.mu.Unlock()
	d.wg.Wait()
}

type matchedDraft struct {
	key   draftTargetKey
	entry *draftEntry
}

func (d *DraftTracker) findMatchingEntriesLocked(ownerID, scopeRef, agentID string) []matchedDraft {
	var out []matchedDraft
	for k, ent := range d.entries {
		if k.ownerID != ownerID {
			continue
		}
		agentMatch := k.targetAgentID == "" || k.targetAgentID == agentID
		scopeMatch := k.targetScopeRef == "" || scopeRef == "" || k.targetScopeRef == scopeRef
		if agentMatch && scopeMatch {
			out = append(out, matchedDraft{key: k, entry: ent})
		}
	}
	return out
}

func (d *DraftTracker) remainingMsLocked(ent *draftEntry, now time.Time) uint32 {
	if ent.firstBlockedAt.IsZero() {
		return uint32(d.hardCap.Milliseconds())
	}
	elapsed := now.Sub(ent.firstBlockedAt)
	if elapsed >= d.hardCap {
		return 0
	}
	return uint32((d.hardCap - elapsed).Milliseconds())
}

func (d *DraftTracker) armHardCapTimerLocked(key draftTargetKey, ent *draftEntry, agentID string) {
	if d.closed || d.onRelease == nil {
		return
	}
	d.stopEntryTimerLocked(ent)
	ent.timer = time.AfterFunc(d.hardCap, func() {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return
		}
		cur, ok := d.entries[key]
		if !ok || cur != ent || cur.released {
			d.mu.Unlock()
			return
		}
		cur.released = true
		cur.timer = nil
		cb := d.onRelease
		runCB := cb != nil && agentID != ""
		if runCB {
			d.wg.Add(1)
		}
		d.mu.Unlock()
		if runCB {
			defer d.wg.Done()
			cb(agentID)
		}
	})
}

func (d *DraftTracker) stopEntryTimerLocked(ent *draftEntry) {
	if ent.timer != nil {
		ent.timer.Stop()
		ent.timer = nil
	}
}
