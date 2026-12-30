package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	defaultDeliverySendTimeout  = 10 * time.Second
	maxWaitHandledSeqsPerAgent  = 64
	maxExplicitSeenSeqsPerAgent = 256
)

// deliveryBus 是 core.EventBus 的极薄包装：在底层 MemoryBus.Publish 唤醒阻塞中的 MCP wait
// 之前同步采样 Engine.IsWaiting，彻底消除「wait 先唤醒归零计数 -> 投递泵慢半拍误判未等待」的竞态双投递。
type deliveryBus struct {
	*core.MemoryBus
	pump    *deliveryPump
	tracker *footprintTracker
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
}

type deliveryTarget struct {
	swarmID     string
	agentName   string
	agentID     string
	role        core.AgentRole
	handle      core.SessionHandle
	working     bool
	sending     bool
	idlePending bool
	queue       []core.Message
	lastSeq     int64
	seenSeq     int64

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

// deliveryPump 订阅 EventBus 的 BusEventMessage，为所有活跃受管 Worker/Verifier 提供确定性 @mention / DM 推送唤醒：
// - 若目标正阻塞在 MCP wait（IsWaiting == true），不调用 SendTurn；
// - 若目标处于 waiting 空闲态，立即异步 SendTurn 推送紧凑消息帧；
// - 若目标处于 working 忙碌态，按 seq 有序排队并在 TurnDone/TurnFailed 转入 waiting 时合并为 1 条批量帧推送。
type deliveryPump struct {
	bus       *core.MemoryBus
	runner    core.Runner
	isWaiting func(swarmID, agentName string) bool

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
		bus:       bus,
		runner:    runner,
		isWaiting: isWaiting,
		ctx:       ctx,
		cancel:    cancel,
		targets:   make(map[string]*deliveryTarget),
		bySwarm:   make(map[string]map[string]struct{}),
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

func (p *deliveryPump) syncAgentMeta(ag core.AgentInfo) {
	if p == nil {
		return
	}
	key := fpKey(ag.SwarmID, ag.Name)
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.targets[key]
	if !ok || t.agentID != ag.ID {
		return
	}
	if ag.State == core.AgentStateKilled || ag.State == core.AgentStateStopped {
		p.deleteTargetLocked(key, t.swarmID)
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
	if len(t.seenSeqs) > 0 {
		for s := range t.seenSeqs {
			if s <= t.seenSeq {
				delete(t.seenSeqs, s)
			}
		}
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
	if len(t.queue) == 0 || t.seenSeq <= 0 {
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
	if !ok || t.agentID != agentID {
		return
	}
	if t.sending {
		// 极快回合在 SendTurn 尚未返回前已结束，待 SendTurn 返回后立即衔接排空队列。
		t.idlePending = true
		return
	}
	t.working = false
	p.flushLocked(t)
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
		if !t.working && !t.sending {
			p.flushLocked(t)
		}
	}
}

func (p *deliveryPump) flushLocked(t *deliveryTarget) {
	p.pruneSeenLocked(t)
	if p.closed || len(t.queue) == 0 || t.working || t.sending || p.runner == nil {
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
			if errors.Is(err, core.ErrNotFound) {
				p.deleteTargetLocked(key, cur.swarmID)
			}
			return
		}
		if cur.idlePending {
			cur.idlePending = false
			cur.working = false
			p.flushLocked(cur)
		}
	}()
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
