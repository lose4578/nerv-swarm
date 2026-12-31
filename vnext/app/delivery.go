package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	defaultDeliverySendTimeout  = 10 * time.Second
	defaultDeliveryRetryBase    = 200 * time.Millisecond
	defaultDeliveryMaxRetries   = 3
	maxWaitHandledSeqsPerAgent  = 64
	maxExplicitSeenSeqsPerAgent = 256
)

// deliveryBus 是 core.EventBus 的极薄包装：在底层 MemoryBus.Publish 唤醒阻塞中的 MCP wait
// 之前同步采样 Engine.IsWaiting，彻底消除「wait 先唤醒归零计数 -> 投递泵慢半拍误判未等待」的竞态双投递。
type deliveryBus struct {
	*core.MemoryBus
	pump         *deliveryPump
	tracker      *footprintTracker
	onSwarmEvent func(core.SwarmInfo)
}

func (b *deliveryBus) Publish(event core.BusEvent) {
	if b.pump != nil && event.Kind == core.BusEventMessage && event.Message != nil {
		b.pump.noteWaitingBeforePublish(event)
	}
	if b.tracker != nil && event.Kind == core.BusEventAgentState && event.Agent != nil {
		cp := *event.Agent
		b.tracker.overlayLocked(&cp)
		event.Agent = &cp
	}
	b.MemoryBus.Publish(event)
	if b.onSwarmEvent != nil && event.Kind == core.BusEventSwarm && event.Swarm != nil {
		b.onSwarmEvent(*event.Swarm)
	}
}

type deliveryTarget struct {
	swarmID      string
	agentName    string
	agentID      string
	role         core.AgentRole
	handle       core.SessionHandle
	dormant      bool
	reviving     bool
	working      bool
	sending      bool
	idlePending  bool
	retryPending bool
	retryCount   int
	retryGen     uint64
	queue        []core.Message
	lastSeq      int64
	seenSeq      int64

	// 用于识别并跳过 Spawn / Arbiter 换血已通过 InitialPrompt 直接下发的同名群板公开回显。
	initialBrief        string
	isReplacement       bool
	initialEchoConsumed bool
	parentName          string
	createdAt           time.Time

	// 记录发布瞬间已由活跃 MCP wait 接管的消息 seq，防止异步消费时重复 SendTurn。
	waitHandled map[int64]struct{}
	// 记录通过局部读精确确认已读的单条 seq（严禁推高全局 seenSeq 吞掉其他未读）。
	seenSeqs map[int64]struct{}
}

// deliveryPump 订阅 EventBus 的 BusEventMessage，为所有活跃及 dormant stopped 受管 Worker/Verifier 提供确定性 @mention / DM 推送唤醒：
// - 若目标正阻塞在 MCP wait（IsWaiting == true），不调用 SendTurn；
// - 若目标处于 waiting 空闲态，立即异步 SendTurn 推送紧凑消息帧（失败回插队首并指数退避重试，耗尽降级 stopped）；
// - 若目标处于 working 忙碌态，按 seq 有序排队并在 TurnDone/TurnFailed 转入 waiting 时合并为 1 条批量帧推送；
// - 若目标处于 dormant stopped 态，入队消息并异步触发单飞复活，复活完成后自动投递积压批次。
type deliveryPump struct {
	bus             *core.MemoryBus
	runner          core.Runner
	isWaiting       func(swarmID, agentName string) bool
	onReviveNeeded  func(ctx context.Context, swarmID, agentName string) error
	onTargetStopped func(ctx context.Context, swarmID, agentName, agentID, reason string)
	logf            func(format string, args ...any)
	retryBaseDelay  time.Duration
	maxRetries      int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	closed  bool
	unsub   func()
	targets map[string]*deliveryTarget // key: fpKey(swarmID, agentName)
	bySwarm map[string]map[string]struct{}
}

func newDeliveryPump(parentCtx context.Context, bus *core.MemoryBus, runner core.Runner, isWaiting func(swarmID, agentName string) bool) *deliveryPump {
	ctx, cancel := context.WithCancel(parentCtx)
	return &deliveryPump{
		bus:            bus,
		runner:         runner,
		isWaiting:      isWaiting,
		retryBaseDelay: defaultDeliveryRetryBase,
		maxRetries:     defaultDeliveryMaxRetries,
		ctx:            ctx,
		cancel:         cancel,
		targets:        make(map[string]*deliveryTarget),
		bySwarm:        make(map[string]map[string]struct{}),
	}
}

func (p *deliveryPump) Start() {
	if p == nil || p.bus == nil {
		return
	}
	ch, unsub := p.bus.Subscribe("")

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		unsub()
		return
	}
	p.unsub = unsub
	p.wg.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.wg.Done()
		for {
			select {
			case <-p.ctx.Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				if ev.Kind != core.BusEventMessage || ev.Message == nil {
					continue
				}
				p.handleMessage(*ev.Message)
			}
		}
	}()
}

// BeginClose 立即停止接收新事件并取消在途异步 SendTurn（不阻塞等待，避免与 watcher 关停顺序相互等待）。
func (p *deliveryPump) BeginClose() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	unsub := p.unsub
	p.unsub = nil
	p.mu.Unlock()

	p.cancel()
	if unsub != nil {
		unsub()
	}
}

// Wait 阻塞等待投递泵主循环与全部在途 SendTurn 协程优雅退出，确保零协程泄漏。
func (p *deliveryPump) Wait() {
	if p == nil {
		return
	}
	p.BeginClose()
	p.wg.Wait()
}

func (p *deliveryPump) register(req core.SpawnRequest, handle core.SessionHandle) {
	if p == nil || req.Role == core.AgentRoleArbiter || req.Role == core.AgentRoleCoordinator {
		return
	}
	swarmID := strings.TrimSpace(req.SwarmID)
	agentName := strings.TrimSpace(req.AgentName)
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = handle.AgentID
	}
	if swarmID == "" || agentName == "" || agentID == "" {
		return
	}
	key := fpKey(swarmID, agentName)
	initialWorking := strings.TrimSpace(req.InitialPrompt) != ""

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.targets[key] = &deliveryTarget{
		swarmID:       swarmID,
		agentName:     agentName,
		agentID:       agentID,
		role:          req.Role,
		handle:        handle,
		working:       initialWorking,
		initialBrief:  extractBriefFromInitialPrompt(req.InitialPrompt),
		isReplacement: isArbiterReplacementPrompt(req.InitialPrompt),
	}
	if p.bySwarm[swarmID] == nil {
		p.bySwarm[swarmID] = make(map[string]struct{})
	}
	p.bySwarm[swarmID][key] = struct{}{}
}

// registerDormant 将 stopped 成员登记为可点名复活的休眠投递槽位（若已有槽位则保留队列与游标）。
func (p *deliveryPump) registerDormant(ag core.AgentInfo) {
	if p == nil || ag.Role == core.AgentRoleArbiter || ag.Role == core.AgentRoleCoordinator {
		return
	}
	swarmID := strings.TrimSpace(ag.SwarmID)
	agentName := strings.TrimSpace(ag.Name)
	if swarmID == "" || agentName == "" {
		return
	}
	key := fpKey(swarmID, agentName)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if cur, exists := p.targets[key]; exists {
		cur.dormant = true
		cur.working = false
		cur.sending = false
		cur.idlePending = false
		cur.retryPending = false
		cur.retryCount = 0
		if ag.LastSeq > cur.seenSeq {
			cur.seenSeq = ag.LastSeq
			p.pruneSeenLocked(cur)
		}
		return
	}
	p.targets[key] = &deliveryTarget{
		swarmID:    swarmID,
		agentName:  agentName,
		agentID:    strings.TrimSpace(ag.ID),
		role:       ag.Role,
		dormant:    true,
		seenSeq:    ag.LastSeq,
		parentName: strings.TrimSpace(ag.ParentName),
		createdAt:  ag.CreatedAt.UTC(),
	}
	if p.bySwarm[swarmID] == nil {
		p.bySwarm[swarmID] = make(map[string]struct{})
	}
	p.bySwarm[swarmID][key] = struct{}{}
}

// markDormant 将退出或失联的成员保留为 dormant 可复活槽位，绝不丢弃队列与已读水位（仅 killed 永久注销）。
func (p *deliveryPump) markDormant(swarmID, agentName, agentID string) {
	if p == nil {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok {
		return
	}
	if agentID != "" && t.agentID != agentID {
		return
	}
	t.dormant = true
	t.working = false
	t.sending = false
	t.idlePending = false
	t.retryPending = false
	t.retryCount = 0
	t.retryGen++
}

// activateTarget 在启动恢复重附着或复活成功后将目标切回活跃态，完整保留既有积压队列并立即投递唤醒。
func (p *deliveryPump) activateTarget(swarmID, agentName, agentID string, role core.AgentRole, handle core.SessionHandle, working bool, lastSeq int64) {
	if p == nil || role == core.AgentRoleArbiter || role == core.AgentRoleCoordinator {
		return
	}
	swarmID = strings.TrimSpace(swarmID)
	agentName = strings.TrimSpace(agentName)
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		agentID = handle.AgentID
	}
	if swarmID == "" || agentName == "" || agentID == "" {
		return
	}
	key := fpKey(swarmID, agentName)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	t, ok := p.targets[key]
	if !ok {
		t = &deliveryTarget{
			swarmID:   swarmID,
			agentName: agentName,
		}
		p.targets[key] = t
		if p.bySwarm[swarmID] == nil {
			p.bySwarm[swarmID] = make(map[string]struct{})
		}
		p.bySwarm[swarmID][key] = struct{}{}
	}
	t.agentID = agentID
	t.role = role
	t.handle = handle
	t.dormant = false
	t.reviving = false
	t.working = working
	t.sending = false
	t.idlePending = false
	t.retryPending = false
	t.retryCount = 0
	t.retryGen++
	if lastSeq > t.seenSeq {
		t.seenSeq = lastSeq
		p.pruneSeenLocked(t)
	}
	if !t.working {
		p.flushLocked(t)
	}
}

// hasQueued 报告目标成员当前是否有待投递的积压唤醒消息。
func (p *deliveryPump) hasQueued(swarmID, agentName string) bool {
	if p == nil {
		return false
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	return ok && len(t.queue) > 0
}

// unregisterSwarm 在整群进入 stopped 时清理该蜂群全部投递槽位。
func (p *deliveryPump) unregisterSwarm(swarmID string) {
	if p == nil {
		return
	}
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for key := range p.bySwarm[id] {
		delete(p.targets, key)
	}
	delete(p.bySwarm, id)
}

func (p *deliveryPump) syncAgentMeta(ag core.AgentInfo) {
	if p == nil {
		return
	}
	key := fpKey(ag.SwarmID, ag.Name)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if ag.State == core.AgentStateKilled {
		if ok && (ag.ID == "" || t.agentID == ag.ID) {
			p.deleteTargetLocked(key, t.swarmID)
		}
		return
	}
	if ag.State == core.AgentStateStopped {
		if !ok {
			if !p.closed && (ag.Role == core.AgentRoleWorker || ag.Role == core.AgentRoleVerifier) {
				swarmID := strings.TrimSpace(ag.SwarmID)
				agentName := strings.TrimSpace(ag.Name)
				if swarmID != "" && agentName != "" {
					p.targets[key] = &deliveryTarget{
						swarmID:    swarmID,
						agentName:  agentName,
						agentID:    strings.TrimSpace(ag.ID),
						role:       ag.Role,
						dormant:    true,
						seenSeq:    ag.LastSeq,
						parentName: strings.TrimSpace(ag.ParentName),
						createdAt:  ag.CreatedAt.UTC(),
					}
					if p.bySwarm[swarmID] == nil {
						p.bySwarm[swarmID] = make(map[string]struct{})
					}
					p.bySwarm[swarmID][key] = struct{}{}
				}
			}
			return
		}
		if ag.ID != "" && t.agentID != ag.ID {
			return
		}
		t.dormant = true
		t.working = false
		t.sending = false
		t.idlePending = false
		t.retryPending = false
		t.retryCount = 0
		if ag.LastSeq > t.seenSeq {
			t.seenSeq = ag.LastSeq
			p.pruneSeenLocked(t)
		}
		return
	}
	if !ok || t.agentID != ag.ID {
		return
	}
	if !ag.CreatedAt.IsZero() && t.createdAt.IsZero() {
		t.createdAt = ag.CreatedAt.UTC()
	}
	if t.parentName == "" && strings.TrimSpace(ag.ParentName) != "" {
		t.parentName = strings.TrimSpace(ag.ParentName)
	}
	if ag.LastSeq > t.seenSeq {
		t.seenSeq = ag.LastSeq
		p.pruneSeenLocked(t)
	}
}

// advanceSeen 在目标成员主动调用 MCP 无过滤连续 read / post / wait 消费或产出消息后推进已见游标，
// 并立即剪除队列中所有 seq <= seenSeq 的陈旧待投递项，避免回合结束时重复唤醒。
func (p *deliveryPump) advanceSeen(swarmID, agentName string, seq int64) {
	if p == nil || seq <= 0 {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok {
		return
	}
	if seq > t.seenSeq {
		t.seenSeq = seq
	}
	p.pruneSeenLocked(t)
}

// markSeqsSeen 仅从待投递队列精确摘除本次局部读返回的 seq 集合，绝不推高连续水位 t.seenSeq，
// 防止带 channel/seqs/tail 或跳号 since 的局部读吞掉其他未读消息。
func (p *deliveryPump) markSeqsSeen(swarmID, agentName string, seqs []int64) {
	if p == nil || len(seqs) == 0 {
		return
	}
	seenSet := make(map[int64]struct{}, len(seqs))
	for _, seq := range seqs {
		if seq > 0 {
			seenSet[seq] = struct{}{}
		}
	}
	if len(seenSet) == 0 {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok {
		return
	}
	if len(t.queue) > 0 {
		kept := t.queue[:0]
		for _, m := range t.queue {
			if _, drop := seenSet[m.Seq]; drop {
				continue
			}
			kept = append(kept, m)
		}
		for i := len(kept); i < len(t.queue); i++ {
			t.queue[i] = core.Message{}
		}
		if len(kept) == 0 {
			t.queue = nil
		} else {
			t.queue = kept
		}
	}
	for seq := range seenSet {
		if seq <= t.seenSeq {
			continue
		}
		if t.seenSeqs == nil {
			t.seenSeqs = make(map[int64]struct{}, len(seenSet))
		}
		if len(t.seenSeqs) >= maxExplicitSeenSeqsPerAgent {
			clear(t.seenSeqs)
		}
		t.seenSeqs[seq] = struct{}{}
	}
}

func (p *deliveryPump) pruneSeenLocked(t *deliveryTarget) {
	if t.seenSeq <= 0 {
		return
	}
	for s := range t.seenSeqs {
		if s <= t.seenSeq {
			delete(t.seenSeqs, s)
		}
	}
	if len(t.queue) == 0 {
		return
	}
	kept := t.queue[:0]
	for _, m := range t.queue {
		if m.Seq > 0 && m.Seq <= t.seenSeq {
			continue
		}
		kept = append(kept, m)
	}
	for i := len(kept); i < len(t.queue); i++ {
		t.queue[i] = core.Message{}
	}
	if len(kept) == 0 {
		t.queue = nil
	} else {
		t.queue = kept
	}
}

func (p *deliveryPump) unregister(swarmID, agentName, agentID string) {
	if p == nil {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok {
		return
	}
	if agentID != "" && t.agentID != agentID {
		return
	}
	p.deleteTargetLocked(key, t.swarmID)
}

func (p *deliveryPump) deleteTargetLocked(key, swarmID string) {
	delete(p.targets, key)
	if set := p.bySwarm[swarmID]; set != nil {
		delete(set, key)
		if len(set) == 0 {
			delete(p.bySwarm, swarmID)
		}
	}
}

func (p *deliveryPump) onTurnStarted(swarmID, agentName, agentID string) {
	if p == nil {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok || t.agentID != agentID {
		return
	}
	t.working = true
	t.idlePending = false
}

// onTurnIdle 在受管会话收到 RunnerEventTurnDone / RunnerEventTurnFailed 转入 waiting 时调用：
// 若待投递队列非空，则二次检查 !IsWaiting 后合并为 1 条批量帧立即异步 SendTurn。
func (p *deliveryPump) onTurnIdle(swarmID, agentName, agentID string) {
	if p == nil {
		return
	}
	key := fpKey(swarmID, agentName)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	t, ok := p.targets[key]
	if !ok || t.agentID != agentID || t.dormant {
		return
	}
	if t.sending {
		// 极快回合在 SendTurn 尚未返回前已结束，待 SendTurn 返回后立即衔接排空队列。
		t.idlePending = true
		return
	}
	t.working = false
	if !t.retryPending {
		p.flushLocked(t)
	}
}

// noteWaitingBeforePublish 在 MemoryBus.Publish 唤醒 wait 前同步记录哪些目标成员正阻塞在 MCP wait。
func (p *deliveryPump) noteWaitingBeforePublish(ev core.BusEvent) {
	if p == nil || p.isWaiting == nil || ev.Message == nil {
		return
	}
	msg := *ev.Message
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	keys := p.bySwarm[msg.SwarmID]
	if len(keys) == 0 {
		return
	}
	for key := range keys {
		t := p.targets[key]
		if t == nil || !messageMatchesAgent(msg, t.agentName) {
			continue
		}
		if p.isWaiting(t.swarmID, t.agentName) {
			if t.waitHandled == nil {
				t.waitHandled = make(map[int64]struct{}, 4)
			}
			if len(t.waitHandled) >= maxWaitHandledSeqsPerAgent {
				clear(t.waitHandled)
			}
			t.waitHandled[msg.Seq] = struct{}{}
		}
	}
}

func (p *deliveryPump) handleMessage(msg core.Message) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	keys := p.bySwarm[msg.SwarmID]
	if len(keys) == 0 {
		return
	}
	for key := range keys {
		t := p.targets[key]
		if t == nil {
			continue
		}
		if !messageMatchesAgent(msg, t.agentName) {
			continue
		}
		if isAlreadyPushedBoardEcho(t, msg) {
			continue
		}
		if t.waitHandled != nil {
			if _, handled := t.waitHandled[msg.Seq]; handled {
				delete(t.waitHandled, msg.Seq)
				continue
			}
		}
		if t.seenSeqs != nil {
			if _, alreadySeen := t.seenSeqs[msg.Seq]; alreadySeen {
				delete(t.seenSeqs, msg.Seq)
				continue
			}
		}
		if p.isWaiting != nil && p.isWaiting(t.swarmID, t.agentName) {
			continue
		}
		if msg.Seq > 0 && (msg.Seq <= t.lastSeq || msg.Seq <= t.seenSeq) {
			continue
		}
		if msg.Seq > t.lastSeq {
			t.lastSeq = msg.Seq
		}
		t.queue = append(t.queue, msg)
		if t.dormant {
			p.triggerReviveLocked(key, t)
			continue
		}
		if !t.working && !t.sending && !t.retryPending {
			p.flushLocked(t)
		}
	}
}

func (p *deliveryPump) triggerReviveLocked(key string, t *deliveryTarget) {
	if p.closed || t.reviving || p.onReviveNeeded == nil {
		return
	}
	t.reviving = true
	swarmID := t.swarmID
	agentName := t.agentName

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		err := p.onReviveNeeded(p.ctx, swarmID, agentName)

		p.mu.Lock()
		defer p.mu.Unlock()
		cur, ok := p.targets[key]
		if !ok {
			return
		}
		cur.reviving = false
		if err != nil {
			if p.logf != nil && p.ctx.Err() == nil {
				p.logf("唤醒复活 stopped 成员失败 swarm=%s agent=%s err=%v", swarmID, agentName, err)
			}
			return
		}
		if !cur.dormant && !cur.working && !cur.sending && !cur.retryPending {
			p.flushLocked(cur)
		}
	}()
}

func (p *deliveryPump) flushLocked(t *deliveryTarget) {
	p.pruneSeenLocked(t)
	if p.closed || len(t.queue) == 0 || t.dormant || t.working || t.sending || t.retryPending || p.runner == nil {
		return
	}
	// 二次防双投递校验：若目标此刻已阻塞在 MCP wait 中，直接由 EventBus 唤醒，不重复 SendTurn。
	if p.isWaiting != nil && p.isWaiting(t.swarmID, t.agentName) {
		t.queue = nil
		return
	}

	batch := t.queue
	t.queue = nil
	t.working = true
	t.sending = true
	t.idlePending = false

	handle := t.handle
	key := fpKey(t.swarmID, t.agentName)
	agentID := t.agentID
	frame := formatDeliveryFrame(batch)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		sendCtx, cancel := context.WithTimeout(p.ctx, defaultDeliverySendTimeout)
		_, err := p.runner.SendTurn(sendCtx, handle, core.TurnRequest{Prompt: frame})
		cancel()

		p.mu.Lock()
		defer p.mu.Unlock()
		cur, ok := p.targets[key]
		if !ok || cur.agentID != agentID {
			return
		}
		cur.sending = false
		if err != nil {
			cur.working = false
			cur.idlePending = false
			// 失败绝不静默丢批次：保序去重回插队首，并剪除在途已被成员主动读过的消息。
			cur.queue = prependBatchOrdered(batch, cur.queue)
			p.pruneSeenLocked(cur)
			if p.closed || p.ctx.Err() != nil {
				return
			}
			if len(cur.queue) == 0 {
				cur.retryCount = 0
				return
			}
			maxRetries := p.maxRetries
			if maxRetries <= 0 {
				maxRetries = defaultDeliveryMaxRetries
			}
			baseDelay := p.retryBaseDelay
			if baseDelay <= 0 {
				baseDelay = defaultDeliveryRetryBase
			}
			if !errors.Is(err, core.ErrNotFound) && cur.retryCount < maxRetries {
				cur.retryCount++
				cur.retryGen++
				attempt := cur.retryCount
				gen := cur.retryGen
				delay := baseDelay << (attempt - 1)
				cur.retryPending = true
				if p.logf != nil {
					p.logf("投递唤醒失败，已回插队首并将进行第 %d/%d 次指数退避重试(%s) swarm=%s agent=%s pending=%d err=%v",
						attempt, maxRetries, delay, cur.swarmID, cur.agentName, len(cur.queue), err)
				}
				p.scheduleRetryLocked(key, agentID, gen, delay)
				return
			}

			// 重试耗尽或遇到 core.ErrNotFound：保留积压批次并转为 dormant stopped 可复活态，同时落盘告警。
			cur.dormant = true
			cur.retryPending = false
			cur.retryCount = 0
			cur.retryGen++
			reason := fmt.Sprintf("投递 SendTurn 连续重试 %d 次失败: %v", maxRetries, err)
			if errors.Is(err, core.ErrNotFound) {
				reason = fmt.Sprintf("投递目标会话失联: %v", err)
			}
			if p.logf != nil {
				p.logf("投递唤醒耗尽或会话失联，成员转入 stopped 可复活态（保留 %d 条待投递消息） swarm=%s agent=%s reason=%s",
					len(cur.queue), cur.swarmID, cur.agentName, reason)
			}
			if p.onTargetStopped != nil {
				swarmID, agentName := cur.swarmID, cur.agentName
				p.wg.Add(1)
				go func() {
					defer p.wg.Done()
					p.onTargetStopped(p.ctx, swarmID, agentName, agentID, reason)
				}()
			}
			return
		}
		cur.retryCount = 0
		cur.retryPending = false
		if cur.idlePending {
			cur.idlePending = false
			cur.working = false
			p.flushLocked(cur)
		}
	}()
}

func (p *deliveryPump) scheduleRetryLocked(key, agentID string, gen uint64, delay time.Duration) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-p.ctx.Done():
			return
		case <-timer.C:
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.closed {
			return
		}
		cur, ok := p.targets[key]
		if !ok || cur.agentID != agentID || cur.retryGen != gen {
			return
		}
		cur.retryPending = false
		if !cur.dormant && !cur.working && !cur.sending {
			p.flushLocked(cur)
		}
	}()
}

// prependBatchOrdered 将发送失败的批次保序去重回插至队列头部，避免后到消息超车或批次丢失。
func prependBatchOrdered(batch, existing []core.Message) []core.Message {
	if len(batch) == 0 {
		return existing
	}
	seen := make(map[int64]struct{}, len(batch)+len(existing))
	out := make([]core.Message, 0, len(batch)+len(existing))
	appendUnique := func(m core.Message) {
		if m.Seq > 0 {
			if _, dup := seen[m.Seq]; dup {
				return
			}
			seen[m.Seq] = struct{}{}
		}
		out = append(out, m)
	}
	for _, m := range batch {
		appendUnique(m)
	}
	for _, m := range existing {
		appendUnique(m)
	}
	slices.SortStableFunc(out, func(a, b core.Message) int {
		if a.Seq == b.Seq {
			return 0
		}
		if a.Seq < b.Seq {
			return -1
		}
		return 1
	})
	return out
}

// messageMatchesAgent 判定一条群板消息是否应唤醒目标受管成员：
// 发送者本人跳过；私聊频道仅由 core.DMChannelInvolves 裁决参与者；非私聊频道命中 @all、@<name> 或数字后缀组前缀 @<prefix> 返回 true。
func messageMatchesAgent(msg core.Message, agentName string) bool {
	name := strings.TrimSpace(agentName)
	if name == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(msg.SenderName), name) {
		return false
	}
	if core.IsDMChannel(msg.Channel) {
		return core.DMChannelInvolves(msg.Channel, msg.SenderName, name)
	}
	for _, m := range msg.Mentions {
		if strings.EqualFold(m, "all") || strings.EqualFold(m, name) || matchesGroupPrefix(name, m) {
			return true
		}
	}
	return false
}

// matchesGroupPrefix 判定形如 worker-1 的编号成员是否命中组前缀 @worker。
func matchesGroupPrefix(memberName, mention string) bool {
	member := strings.ToLower(strings.TrimSpace(memberName))
	prefix := strings.ToLower(strings.TrimSpace(mention)) + "-"
	if prefix == "-" || !strings.HasPrefix(member, prefix) {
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

// isAlreadyPushedBoardEcho 识别已通过 Spawn.InitialPrompt 或 Arbiter SendTurn 直接下发过的群板公开记录，
// 避免新派生 Worker 或被 Nudge 的 Worker 收到重复首回合/重复点拨。
func isAlreadyPushedBoardEcho(t *deliveryTarget, msg core.Message) bool {
	if strings.TrimSpace(msg.Channel) != "" {
		return false
	}
	// 1. agent(spawn) 写入的同名初始 Brief 公开记录（与 AgentInfo.CreatedAt 纳秒级同戳，每成员至多跳过一次）。
	if !t.initialEchoConsumed && t.initialBrief != "" && msg.SpilledURI == "" && len(msg.Refs) == 0 &&
		!t.createdAt.IsZero() && msg.CreatedAt.Equal(t.createdAt) &&
		(t.parentName == "" || strings.EqualFold(msg.SenderName, t.parentName)) &&
		msg.Text == "@"+t.agentName+" "+t.initialBrief {
		t.initialEchoConsumed = true
		return true
	}
	// 2. Arbiter replace_with_ground_truth 写入的换血公开交接记录（已通过 InitialPrompt 下发）。
	if !t.initialEchoConsumed && t.isReplacement &&
		!t.createdAt.IsZero() && msg.CreatedAt.Equal(t.createdAt) &&
		strings.HasPrefix(msg.Text, "@"+t.agentName+" [arbiter replace_with_ground_truth ") {
		t.initialEchoConsumed = true
		return true
	}
	// 3. Arbiter nudge 在直接 SendTurn 后留档的群板点拨记录。
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(msg.SenderName)), "arbiter") &&
		strings.HasPrefix(strings.ToLower(msg.Text), "@"+strings.ToLower(t.agentName)+" [arbiter nudge]\n") {
		return true
	}
	return false
}

// formatDeliveryFrame 将 1 条或多条排队消息组装为紧凑、高信噪比的投递唤醒帧。
func formatDeliveryFrame(msgs []core.Message) string {
	var b strings.Builder
	if len(msgs) == 1 {
		b.WriteString("[board] 收到新消息：\n")
	} else {
		fmt.Fprintf(&b, "[board] 收到 %d 条合并消息（#%d..#%d）：\n", len(msgs), msgs[0].Seq, msgs[len(msgs)-1].Seq)
	}
	for i, m := range msgs {
		if i > 0 {
			b.WriteString("\n---\n")
		}
		fmt.Fprintf(&b, "#%d", m.Seq)
		if ch := strings.TrimSpace(m.Channel); ch != "" {
			fmt.Fprintf(&b, " [ch:%s]", ch)
		}
		fmt.Fprintf(&b, " %s:", strings.TrimSpace(m.SenderName))

		body := strings.TrimSpace(m.Text)
		if body == "" {
			body = strings.TrimSpace(m.Summary)
		}
		if body != "" {
			b.WriteByte('\n')
			b.WriteString(body)
		}
		if uri := strings.TrimSpace(m.SpilledURI); uri != "" {
			fmt.Fprintf(&b, "\nspilled_uri: %s", uri)
		}
		if len(m.Links) > 0 {
			fmt.Fprintf(&b, "\nlinks: %s", strings.Join(m.Links, ", "))
		}
		if len(m.Refs) > 0 {
			fmt.Fprintf(&b, "\nrefs: %s", strings.Join(m.Refs, ", "))
		}
	}
	return b.String()
}
