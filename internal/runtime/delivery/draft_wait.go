package delivery

import (
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

const (
	// DefaultDraftWaitHardCap 为人类打字草稿避让自首个被挡待件起算的非续期绝对硬上限（60 秒，Doc 02 §4.5）。
	DefaultDraftWaitHardCap = 60 * time.Second
	// DefaultDraftClientLease 为单客户端按键心跳兜底租约（10 秒，RFC B-03：标签页静默关闭后自动过期，避免误卡 60 秒）。
	DefaultDraftClientLease = 10 * time.Second
)

type draftTargetKey struct {
	ownerID        string
	targetScopeRef string
	targetAgentID  string
}

type clientLeaseBeat struct {
	lastBeat time.Time
	seq      uint64
}

type draftLease struct {
	activeClients map[string]clientLeaseBeat
	leaseTimer    *time.Timer
}

type agentDraftKey struct {
	ownerID string
	agentID string
}

// agentDeferWindow 将 60 秒非续期绝对硬上限绑定到单个 (owner, agent) 的最早受阻待件，
// 与各个客户端/作用域租约彻底解耦，确保任意多个重叠作用域交错续租或回调重入均绝不可推迟硬上限。
type agentDeferWindow struct {
	scopeRef        string
	earliestItemKey string
	earliestInboxID int64
	firstBlockedAt  time.Time
	hardCapExpired  bool
	hardCapTimer    *time.Timer
}

// DraftTracker 维护按键驱动的同 Owner draft_wait 避让状态，并在 60s 硬上限或 10s 心跳租约到期时自动释放调度。
type DraftTracker struct {
	mu          sync.Mutex
	wg          sync.WaitGroup
	hardCap     time.Duration
	clientLease time.Duration
	now         func() time.Time
	customClock bool
	seq         uint64
	leases      map[draftTargetKey]*draftLease
	defers      map[agentDraftKey]*agentDeferWindow
	releasedSeq map[agentDraftKey]uint64
	onRelease   func(agentID string)
	closed      bool
}

// NewDraftTracker 创建 draft_wait 跟踪器（默认 10 秒客户端心跳租约）。
func NewDraftTracker(hardCap time.Duration, nowFn func() time.Time, onRelease func(agentID string)) *DraftTracker {
	return NewDraftTrackerWithLease(hardCap, DefaultDraftClientLease, nowFn, onRelease)
}

// NewDraftTrackerWithLease 创建可显式配置硬上限与单客户端心跳租约的 draft_wait 跟踪器（G-23 / B-03）。
func NewDraftTrackerWithLease(hardCap, clientLease time.Duration, nowFn func() time.Time, onRelease func(agentID string)) *DraftTracker {
	if hardCap <= 0 {
		hardCap = DefaultDraftWaitHardCap
	}
	if clientLease <= 0 {
		clientLease = DefaultDraftClientLease
	}
	customClock := nowFn != nil
	if nowFn == nil {
		nowFn = time.Now
	}
	return &DraftTracker{
		hardCap:     hardCap,
		clientLease: clientLease,
		now:         nowFn,
		customClock: customClock,
		leases:      make(map[draftTargetKey]*draftLease),
		defers:      make(map[agentDraftKey]*agentDeferWindow),
		releasedSeq: make(map[agentDraftKey]uint64),
		onRelease:   onRelease,
	}
}

// Update 处理客户端按键驱动的草稿活跃租约；多端与多重叠作用域交错心跳绝不重置最早受阻待件的 60s 非续期硬上限。
// G-23 / B-03：仅当确有待件已被草稿暂缓时返回 deferring=true 与剩余硬上限毫秒数；未阻塞任何待件时 deferring=false 且 remaining=0。
// 若已有租约或受阻窗口到达 10s 心跳超时或 60s 硬上限，必须先解锁触发释放回调放行旧暂缓待件，再登记新的活跃草稿。
func (d *DraftTracker) Update(ownerID string, req *nervv1.UpdateDraftRequest) *nervv1.DraftState {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return &nervv1.DraftState{
			OwnerId:        ownerID,
			TargetScopeRef: req.GetTargetScopeRef(),
			TargetAgentId:  req.GetTargetAgentId(),
			ClientId:       req.GetClientId(),
			Active:         false,
			Deferring:      false,
		}
	}
	now := d.now()
	expiredAgents := d.pruneAndCollectReleasesLocked(now)
	cb := d.onRelease

	if len(expiredAgents) > 0 && cb != nil {
		d.wg.Add(1)
		d.mu.Unlock()
		d.invokeReleaseCallbacks(cb, expiredAgents)
		d.wg.Done()

		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return &nervv1.DraftState{
				OwnerId:        ownerID,
				TargetScopeRef: req.GetTargetScopeRef(),
				TargetAgentId:  req.GetTargetAgentId(),
				ClientId:       req.GetClientId(),
				Active:         false,
				Deferring:      false,
			}
		}
		now = d.now()
	}

	key := draftTargetKey{
		ownerID:        ownerID,
		targetScopeRef: req.GetTargetScopeRef(),
		targetAgentID:  req.GetTargetAgentId(),
	}

	if !req.GetActive() {
		if lease, ok := d.leases[key]; ok {
			delete(lease.activeClients, req.GetClientId())
			if len(lease.activeClients) == 0 {
				stopTimer(&lease.leaseTimer)
				delete(d.leases, key)
			} else {
				d.armClientLeaseTimerLocked(key, lease, now)
			}
		}
		releasedAfterClear := d.pruneAndCollectReleasesLocked(now)
		runCB := cb != nil && len(releasedAfterClear) > 0
		if runCB {
			d.wg.Add(1)
		}
		d.mu.Unlock()
		if runCB {
			defer d.wg.Done()
			d.invokeReleaseCallbacks(cb, releasedAfterClear)
		}
		return &nervv1.DraftState{
			OwnerId:        ownerID,
			TargetScopeRef: req.GetTargetScopeRef(),
			TargetAgentId:  req.GetTargetAgentId(),
			ClientId:       req.GetClientId(),
			Active:         false,
			Deferring:      false,
		}
	}

	lease, ok := d.leases[key]
	if !ok {
		lease = &draftLease{
			activeClients: make(map[string]clientLeaseBeat),
		}
		d.leases[key] = lease
	}
	d.seq++
	lease.activeClients[req.GetClientId()] = clientLeaseBeat{
		lastBeat: now,
		seq:      d.seq,
	}
	d.armClientLeaseTimerLocked(key, lease, now)

	deferring, remMs := d.deferringStatusForKeyLocked(key, now)
	d.mu.Unlock()

	return &nervv1.DraftState{
		OwnerId:            ownerID,
		TargetScopeRef:     req.GetTargetScopeRef(),
		TargetAgentId:      req.GetTargetAgentId(),
		ClientId:           req.GetClientId(),
		Active:             true,
		HardCapRemainingMs: remMs,
		Deferring:          deferring,
	}
}

// ShouldDefer 判断面向指定 (ownerID, scopeRef, agentID) 的非控制投递是否应暂缓（兼容无具名待件 ID 的调用）。
func (d *DraftTracker) ShouldDefer(ownerID, scopeRef, agentID string) (deferNow bool, remainingMs uint32) {
	return d.ShouldDeferForPending(ownerID, scopeRef, agentID, "", 0)
}

// ShouldDeferForPending 按最早受阻待件（inboxID / itemKey）绑定 60 秒非续期硬上限并判定是否暂缓投递。
// 同一待件（或更早待件）一经首次受阻即锁死绝对硬截止时间；即使多个重叠作用域客户端交错激活、过期或回调重入，
// 到达 60s 硬上限后必定返回 deferNow=false 强制放行，直到该待件真正离队（ClearDeferral）为止。
func (d *DraftTracker) ShouldDeferForPending(ownerID, scopeRef, agentID, itemKey string, inboxID int64) (deferNow bool, remainingMs uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.now()
	d.pruneExpiredLeasesOnlyLocked(now)

	ak := agentDraftKey{ownerID: ownerID, agentID: agentID}
	w := d.defers[ak]

	if w != nil {
		if isSameOrEarlierPending(w, itemKey, inboxID) {
			if w.hardCapExpired || (!w.firstBlockedAt.IsZero() && now.Sub(w.firstBlockedAt) >= d.hardCap) {
				if !w.hardCapExpired {
					w.hardCapExpired = true
					stopTimer(&w.hardCapTimer)
					d.releasedSeq[ak] = d.seq
				}
				if inboxID == 0 && itemKey == "" {
					delete(d.defers, ak)
				}
				return false, 0
			}
			if !d.hasMatchingLeaseLocked(ownerID, scopeRef, agentID, d.releasedSeq[ak]) {
				return false, 0
			}
			if scopeRef != "" {
				w.scopeRef = scopeRef
			}
			if inboxID > 0 && (w.earliestInboxID == 0 || inboxID < w.earliestInboxID) {
				w.earliestInboxID = inboxID
				w.earliestItemKey = itemKey
			}
			return true, remainingDurationMs(w.firstBlockedAt, d.hardCap, now)
		}

		// 若当前已有活跃收件箱受阻窗口，后续 Steer（inboxID==0）绝不覆盖或延后收件箱的 60s 硬上限。
		if w.earliestInboxID > 0 && inboxID == 0 {
			if w.hardCapExpired || (!w.firstBlockedAt.IsZero() && now.Sub(w.firstBlockedAt) >= d.hardCap) {
				if !w.hardCapExpired {
					w.hardCapExpired = true
					stopTimer(&w.hardCapTimer)
					d.releasedSeq[ak] = d.seq
				}
				return false, 0
			}
			if !d.hasMatchingLeaseLocked(ownerID, scopeRef, agentID, d.releasedSeq[ak]) {
				return false, 0
			}
			return true, remainingDurationMs(w.firstBlockedAt, d.hardCap, now)
		}

		// 旧最早受阻待件已离队（如被消费/丢弃后队列头推进到更大的 inboxID）：清理旧窗再评估新待件。
		stopTimer(&w.hardCapTimer)
		delete(d.defers, ak)
		w = nil
	}

	if !d.hasMatchingLeaseLocked(ownerID, scopeRef, agentID, d.releasedSeq[ak]) {
		return false, 0
	}

	w = &agentDeferWindow{
		scopeRef:        scopeRef,
		earliestItemKey: itemKey,
		earliestInboxID: inboxID,
		firstBlockedAt:  now,
	}
	d.defers[ak] = w
	d.armHardCapTimerLocked(ak, w)
	return true, uint32(d.hardCap.Milliseconds())
}

// ClearDeferral 在目标待件已离队或收件箱已清空时清理对应的受阻窗口；itemKey 非空时仅清理完全匹配的具名窗口。
func (d *DraftTracker) ClearDeferral(ownerID, agentID, itemKey string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	ak := agentDraftKey{ownerID: ownerID, agentID: agentID}
	w, ok := d.defers[ak]
	if !ok {
		return
	}
	if itemKey != "" && w.earliestItemKey != itemKey {
		return
	}
	stopTimer(&w.hardCapTimer)
	delete(d.defers, ak)
}

// ClearDeferralUpToInboxID 在一批收件箱待件原子进入 SUBMITTING 后，仅清理绑定待件 ID <= maxInboxID 的受阻窗口。
func (d *DraftTracker) ClearDeferralUpToInboxID(ownerID, agentID string, maxInboxID int64) {
	d.mu.Lock()
	defer d.mu.Unlock()

	ak := agentDraftKey{ownerID: ownerID, agentID: agentID}
	w, ok := d.defers[ak]
	if !ok {
		return
	}
	if maxInboxID > 0 && w.earliestInboxID > maxInboxID {
		return
	}
	stopTimer(&w.hardCapTimer)
	delete(d.defers, ak)
}

// Status 查询指定 Agent 当前草稿避让态与 60s 非续期剩余时间（供 ExplainAgent 展示）。
func (d *DraftTracker) Status(ownerID, agentID string) (active bool, remainingMs uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.now()
	d.pruneExpiredLeasesOnlyLocked(now)

	ak := agentDraftKey{ownerID: ownerID, agentID: agentID}
	w := d.defers[ak]
	if w != nil && !w.hardCapExpired && !w.firstBlockedAt.IsZero() && now.Sub(w.firstBlockedAt) >= d.hardCap {
		w.hardCapExpired = true
		stopTimer(&w.hardCapTimer)
		d.releasedSeq[ak] = d.seq
	}
	scopeRef := ""
	if w != nil {
		scopeRef = w.scopeRef
	}
	if !d.hasMatchingLeaseLocked(ownerID, scopeRef, agentID, d.releasedSeq[ak]) {
		return false, 0
	}
	active = true
	if w != nil && !w.hardCapExpired && !w.firstBlockedAt.IsZero() {
		remainingMs = remainingDurationMs(w.firstBlockedAt, d.hardCap, now)
	}
	return active, remainingMs
}

// FlushExpired 扫描并释放所有已到 60s 硬上限或 10s 客户端心跳租约超时的草稿避让，返回被释放的 Agent 列表（便于确定性测试）。
func (d *DraftTracker) FlushExpired() []string {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	now := d.now()
	releasedAgents := d.pruneAndCollectReleasesLocked(now)
	cb := d.onRelease
	runCB := cb != nil && len(releasedAgents) > 0
	if runCB {
		d.wg.Add(1)
	}
	d.mu.Unlock()

	if runCB {
		defer d.wg.Done()
		d.invokeReleaseCallbacks(cb, releasedAgents)
	}
	return releasedAgents
}

// Close 停止全部活跃硬上限与心跳租约计时器，并等待所有已在途的释放回调彻底完成后再返回（零收尾竞态）。
func (d *DraftTracker) Close() {
	d.mu.Lock()
	d.closed = true
	for _, lease := range d.leases {
		stopTimer(&lease.leaseTimer)
	}
	for _, w := range d.defers {
		stopTimer(&w.hardCapTimer)
	}
	d.leases = make(map[draftTargetKey]*draftLease)
	d.defers = make(map[agentDraftKey]*agentDeferWindow)
	d.mu.Unlock()
	d.wg.Wait()
}

func isSameOrEarlierPending(w *agentDeferWindow, itemKey string, inboxID int64) bool {
	if w.earliestInboxID > 0 && inboxID > 0 {
		return inboxID <= w.earliestInboxID
	}
	if w.earliestInboxID == 0 && inboxID > 0 {
		// 先前由 Steer 启动的未到期窗口可被后续收件箱待件继承更早的 firstBlockedAt（只缩短不延后）。
		return !w.hardCapExpired
	}
	if w.earliestInboxID == 0 && inboxID == 0 {
		if itemKey == w.earliestItemKey {
			return true
		}
		return !w.hardCapExpired
	}
	return false
}

func leaseMatches(k draftTargetKey, ownerID, scopeRef, agentID string) bool {
	if k.ownerID != ownerID {
		return false
	}
	agentMatch := k.targetAgentID == "" || agentID == "" || k.targetAgentID == agentID
	scopeMatch := k.targetScopeRef == "" || scopeRef == "" || k.targetScopeRef == scopeRef
	return agentMatch && scopeMatch
}

func (d *DraftTracker) hasMatchingLeaseLocked(ownerID, scopeRef, agentID string, minSeq uint64) bool {
	for k, lease := range d.leases {
		if !leaseMatches(k, ownerID, scopeRef, agentID) {
			continue
		}
		for _, beat := range lease.activeClients {
			if beat.seq > minSeq {
				return true
			}
		}
	}
	return false
}

func (d *DraftTracker) deferringStatusForKeyLocked(key draftTargetKey, now time.Time) (deferring bool, remMs uint32) {
	lease := d.leases[key]
	if lease == nil || len(lease.activeClients) == 0 {
		return false, 0
	}
	var maxLeaseSeq uint64
	for _, beat := range lease.activeClients {
		if beat.seq > maxLeaseSeq {
			maxLeaseSeq = beat.seq
		}
	}

	var minRem uint32
	found := false
	for ak, w := range d.defers {
		if ak.ownerID != key.ownerID {
			continue
		}
		if w == nil || w.hardCapExpired || w.firstBlockedAt.IsZero() {
			continue
		}
		if now.Sub(w.firstBlockedAt) >= d.hardCap {
			continue
		}
		if maxLeaseSeq <= d.releasedSeq[ak] {
			continue
		}
		if !leaseMatches(key, ak.ownerID, w.scopeRef, ak.agentID) {
			continue
		}
		rem := remainingDurationMs(w.firstBlockedAt, d.hardCap, now)
		if !found || rem < minRem {
			minRem = rem
			found = true
		}
	}
	return found, minRem
}

func remainingDurationMs(firstBlockedAt time.Time, hardCap time.Duration, now time.Time) uint32 {
	if firstBlockedAt.IsZero() {
		return 0
	}
	elapsed := now.Sub(firstBlockedAt)
	if elapsed >= hardCap {
		return 0
	}
	return uint32((hardCap - elapsed).Milliseconds())
}

func (d *DraftTracker) pruneExpiredLeasesOnlyLocked(now time.Time) {
	for k, lease := range d.leases {
		for cid, beat := range lease.activeClients {
			if now.Sub(beat.lastBeat) >= d.clientLease {
				delete(lease.activeClients, cid)
			}
		}
		if len(lease.activeClients) == 0 {
			stopTimer(&lease.leaseTimer)
			delete(d.leases, k)
		}
	}
}

func (d *DraftTracker) pruneAndCollectReleasesLocked(now time.Time) []string {
	d.pruneExpiredLeasesOnlyLocked(now)

	var released []string
	seen := make(map[string]struct{})
	addRelease := func(agentID string) {
		if agentID == "" {
			return
		}
		if _, dup := seen[agentID]; !dup {
			seen[agentID] = struct{}{}
			released = append(released, agentID)
		}
	}

	for ak, w := range d.defers {
		if w == nil || w.firstBlockedAt.IsZero() {
			continue
		}
		if !w.hardCapExpired && now.Sub(w.firstBlockedAt) >= d.hardCap {
			w.hardCapExpired = true
			stopTimer(&w.hardCapTimer)
			d.releasedSeq[ak] = d.seq
			addRelease(ak.agentID)
			continue
		}
		if w.hardCapExpired {
			addRelease(ak.agentID)
			continue
		}
		if !d.hasMatchingLeaseLocked(ak.ownerID, w.scopeRef, ak.agentID, d.releasedSeq[ak]) {
			addRelease(ak.agentID)
		}
	}
	return released
}

func (d *DraftTracker) armHardCapTimerLocked(ak agentDraftKey, w *agentDeferWindow) {
	if d.closed || d.onRelease == nil {
		return
	}
	stopTimer(&w.hardCapTimer)
	wait := d.hardCap - d.now().Sub(w.firstBlockedAt)
	if wait <= 0 {
		wait = time.Millisecond
	}
	w.hardCapTimer = time.AfterFunc(wait, func() {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return
		}
		cur, ok := d.defers[ak]
		if !ok || cur != w || cur.hardCapExpired {
			d.mu.Unlock()
			return
		}
		// 受控测试时钟尚未推进满 hardCap 时不提前误触发；真实时钟到点直接标记放行（免疫微秒级 OS 计时抖动）。
		if d.customClock && d.now().Sub(cur.firstBlockedAt) < d.hardCap {
			cur.hardCapTimer = nil
			d.mu.Unlock()
			return
		}
		cur.hardCapExpired = true
		cur.hardCapTimer = nil
		d.releasedSeq[ak] = d.seq
		cb := d.onRelease
		runCB := cb != nil && ak.agentID != ""
		if runCB {
			d.wg.Add(1)
		}
		d.mu.Unlock()
		if runCB {
			defer d.wg.Done()
			cb(ak.agentID)
		}
	})
}

func (d *DraftTracker) armClientLeaseTimerLocked(key draftTargetKey, lease *draftLease, now time.Time) {
	if d.closed || d.clientLease <= 0 {
		return
	}
	stopTimer(&lease.leaseTimer)
	// 计算当前条目中最晚到期的活跃客户端租约，确保全部活跃客户端静默断连超过 clientLease 后自动释放。
	var latest time.Time
	for _, beat := range lease.activeClients {
		if beat.lastBeat.After(latest) {
			latest = beat.lastBeat
		}
	}
	if latest.IsZero() {
		return
	}
	wait := d.clientLease - now.Sub(latest)
	if wait <= 0 {
		wait = time.Millisecond
	}
	lease.leaseTimer = time.AfterFunc(wait, func() {
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return
		}
		cur, ok := d.leases[key]
		if !ok || cur != lease {
			d.mu.Unlock()
			return
		}
		cur.leaseTimer = nil
		nowTick := d.now()
		released := d.pruneAndCollectReleasesLocked(nowTick)
		// 若仍有更晚刷新的客户端存活，续设下一次租约检查计时器（受控冻结时钟避免空转）。
		if still, exists := d.leases[key]; exists && still == cur && len(still.activeClients) > 0 {
			if !d.customClock || nowTick.After(now) {
				d.armClientLeaseTimerLocked(key, still, nowTick)
			}
		}
		cb := d.onRelease
		runCB := cb != nil && len(released) > 0
		if runCB {
			d.wg.Add(1)
		}
		d.mu.Unlock()
		if runCB {
			defer d.wg.Done()
			for _, id := range released {
				cb(id)
			}
		}
	})
}

func stopTimer(t **time.Timer) {
	if *t != nil {
		(*t).Stop()
		*t = nil
	}
}

func (d *DraftTracker) invokeReleaseCallbacks(cb func(agentID string), agents []string) {
	if cb == nil || len(agents) == 0 {
		return
	}
	for _, id := range agents {
		cb(id)
	}
}
