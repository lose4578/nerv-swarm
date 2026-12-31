package herdr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	labelManaged = "nerv.managed"
	labelSwarm   = "nerv.swarm"
	labelAgent   = "nerv.agent"
	labelParent  = "nerv.parent"
	labelRole    = "nerv.role"
	labelHarness = "nerv.harness"
	labelModel   = "nerv.model"
	labelRev     = "nerv.rev"

	envSwarmToken = "NERV_SWARM_TOKEN"

	defaultRevDebounce   = 300 * time.Millisecond
	defaultReconnectWait = 500 * time.Millisecond
	maxReconnectWait     = 5 * time.Second
	cleanupTimeout       = 5 * time.Second
	maxTerminalNameLen   = 32
)

// BridgeConfig 描述 Herdr 会话桥接器的初始化参数。
type BridgeConfig struct {
	BaseURL       string
	AuthToken     string
	BoardBin      string
	Env           Env
	HTTPClient    *http.Client
	Client        *Client
	RevDebounce   time.Duration
	ReconnectWait time.Duration
	Logf          func(format string, args ...any)
}

// Bridge 负责在单个 nerv-swarm mcp 会话生命周期内，将当前绑定的蜂群实时投影到 herdr-core。
// 对外仅暴露 NewBridge / SetSwarm / Close 三个极简方法。
type Bridge struct {
	api           *swarmAPIClient
	client        *Client
	env           Env
	boardBin      string
	baseURL       string
	authToken     string
	revDebounce   time.Duration
	reconnectWait time.Duration
	logf          func(format string, args ...any)

	mu          sync.Mutex
	closed      bool
	activeSwarm string
	session     *swarmSession
}

// NewBridge 创建纯标准库 herdr-core 会话桥接器。
func NewBridge(cfg BridgeConfig) *Bridge {
	client := cfg.Client
	if client == nil {
		client = NewClient(cfg.Env.SocketPath)
	}
	revDebounce := cfg.RevDebounce
	if revDebounce <= 0 {
		revDebounce = defaultRevDebounce
	}
	reconnectWait := cfg.ReconnectWait
	if reconnectWait <= 0 {
		reconnectWait = defaultReconnectWait
	}
	baseURL := normalizeBaseURL(cfg.BaseURL)
	return &Bridge{
		api:           newSwarmAPIClient(baseURL, cfg.AuthToken, cfg.HTTPClient),
		client:        client,
		env:           cfg.Env,
		boardBin:      ResolveBoardBin(cfg.BoardBin),
		baseURL:       baseURL,
		authToken:     strings.TrimSpace(cfg.AuthToken),
		revDebounce:   revDebounce,
		reconnectWait: reconnectWait,
		logf:          cfg.Logf,
	}
}

func (b *Bridge) log(format string, args ...any) {
	if b.logf != nil {
		b.logf(format, args...)
	}
}

// SetSwarm 响应 MCP 会话绑定的蜂群切换：
// 离开旧蜂群时清理该蜂群受管子终端并复位主终端标注，进入新蜂群时立即标注并启动双向对账。
func (b *Bridge) SetSwarm(prevSwarmID, nextSwarmID string) {
	prev := strings.TrimSpace(prevSwarmID)
	next := strings.TrimSpace(nextSwarmID)

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}

	if next != "" && next == b.activeSwarm && b.session != nil {
		select {
		case <-b.session.done:
			// 旧会话已因蜂群停止退出，允许重新绑定。
		default:
			return
		}
	}

	oldSwarm := b.activeSwarm
	if oldSwarm == "" {
		oldSwarm = prev
	}

	var knownAddrs map[string]struct{}
	if b.session != nil {
		sess := b.session
		b.session = nil
		b.activeSwarm = ""
		sess.stop()
		knownAddrs = sess.snapshotKnownAddrs()
		if sess.cleanedByStop() && oldSwarm == sess.swarmID {
			oldSwarm = ""
		}
	}

	if oldSwarm != "" && oldSwarm != next {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		b.cleanupSwarmTerminals(ctx, oldSwarm, knownAddrs)
		if next == "" {
			b.clearRootLabels(ctx)
		}
		cancel()
	} else if next == "" && prev != "" {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		b.clearRootLabels(ctx)
		cancel()
	}

	if next == "" {
		return
	}

	sess := newSwarmSession(b, next)
	b.activeSwarm = next
	b.session = sess
	sess.start()
}

// Close 停止桥接器后台事件流与防抖定时器并等待所有协程退出（幂等）。
// 不会强制销毁仍在运行中蜂群的子终端，以便桥接器重启后通过四步对账无缝复用。
func (b *Bridge) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	if b.session != nil {
		sess := b.session
		b.session = nil
		b.activeSwarm = ""
		sess.stop()
	}
}

func (b *Bridge) clearRootLabels(ctx context.Context) {
	if b.env.TerminalID == "" {
		return
	}
	if _, err := b.client.TerminalLabel(ctx, b.env.TerminalID, map[string]string{
		labelSwarm: "",
		labelRev:   "",
	}); err != nil && !IsErrorKind(err, "not_found") {
		b.log("清除主终端 %s 标注失败: %v", b.env.TerminalID, err)
	}
}

func (b *Bridge) cleanupSwarmTerminals(ctx context.Context, swarmID string, knownAddrs map[string]struct{}) {
	terminals, err := b.client.TerminalList(ctx, true, map[string]string{
		labelManaged: "1",
		labelSwarm:   swarmID,
	})
	if err != nil {
		b.log("清理蜂群 %s 列出受管终端失败: %v", swarmID, err)
		return
	}
	owned, depthByAddr := filterOwnedTerminals(terminals, b.env.TerminalID, knownAddrs)
	sortByDepthDesc(owned, depthByAddr)
	for _, t := range owned {
		b.killAndRemove(ctx, t, nil)
	}
}

func (b *Bridge) killAndRemove(ctx context.Context, t Terminal, selfKilled map[string]struct{}) {
	if t.State == "live" {
		if selfKilled != nil {
			selfKilled[t.Address] = struct{}{}
		}
		if _, err := b.client.TerminalKill(ctx, t.Address); err != nil && !IsErrorKind(err, "not_found") {
			b.log("终止受管终端 %s 失败: %v", t.Address, err)
			return
		}
	}
	if err := b.client.TerminalRemove(ctx, t.Address); err != nil && !IsErrorKind(err, "not_found") {
		b.log("移除受管终端 %s 失败: %v", t.Address, err)
	}
}

// swarmSession 封装单个活跃蜂群的双向订阅、幂等对账与防抖状态机（单协程拥有全部可变状态）。
type swarmSession struct {
	bridge  *Bridge
	swarmID string

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	sseCh            chan sseFrame
	sseReconnectCh   chan struct{}
	herdrCh          chan Event
	herdrReconnectCh chan struct{}

	// 以下字段由 run() 协程独占访问，结束前写回结果供外部只读读取。
	knownAddrs      map[string]struct{}
	addrToAgent     map[string]string
	liveByAddr      map[string]string
	selfKilled      map[string]struct{}
	dismissedAgents map[string]struct{}
	prevState       map[string]string
	rev             int64
	revPending      bool
	cleaned         bool

	metaMu sync.Mutex
}

func newSwarmSession(b *Bridge, swarmID string) *swarmSession {
	ctx, cancel := context.WithCancel(context.Background())
	return &swarmSession{
		bridge:           b,
		swarmID:          swarmID,
		ctx:              ctx,
		cancel:           cancel,
		done:             make(chan struct{}),
		sseCh:            make(chan sseFrame, 64),
		sseReconnectCh:   make(chan struct{}, 1),
		herdrCh:          make(chan Event, 64),
		herdrReconnectCh: make(chan struct{}, 1),
		knownAddrs:       make(map[string]struct{}),
		addrToAgent:      make(map[string]string),
		liveByAddr:       make(map[string]string),
		selfKilled:       make(map[string]struct{}),
		dismissedAgents:  make(map[string]struct{}),
		prevState:        make(map[string]string),
	}
}

func (s *swarmSession) start() {
	go s.run()
}

func (s *swarmSession) stop() {
	s.cancel()
	<-s.done
}

func (s *swarmSession) cleanedByStop() bool {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	return s.cleaned
}

func (s *swarmSession) snapshotKnownAddrs() map[string]struct{} {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	out := make(map[string]struct{}, len(s.knownAddrs))
	for k := range s.knownAddrs {
		out[k] = struct{}{}
	}
	return out
}

func (s *swarmSession) run() {
	defer close(s.done)

	// 1. 启群即给主终端打上 nerv.swarm 与初始 nerv.rev=1。
	s.rev = 1
	if s.bridge.env.TerminalID != "" {
		if _, err := s.bridge.client.TerminalLabel(s.ctx, s.bridge.env.TerminalID, map[string]string{
			labelSwarm: s.swarmID,
			labelRev:   "1",
		}); err != nil && s.ctx.Err() == nil {
			s.bridge.log("设置主终端 %s 标注失败: %v", s.bridge.env.TerminalID, err)
		}
	}

	// 2. 启动后立即执行首轮四步幂等对账。
	if stopped := s.reconcile(); stopped {
		return
	}

	// 3. 并发启动 nerv-swarm SSE 与 herdr-core 事件流读取协程，并由 WaitGroup 确保干净收敛。
	var readersWG sync.WaitGroup
	readersWG.Add(2)
	go func() {
		defer readersWG.Done()
		s.sseReadLoop()
	}()
	go func() {
		defer readersWG.Done()
		s.herdrReadLoop()
	}()
	defer func() {
		s.cancel()
		readersWG.Wait()
	}()

	var revTimer *time.Timer
	var revTimerCh <-chan time.Time
	scheduleRev := func() {
		s.revPending = true
		if revTimer == nil {
			revTimer = time.NewTimer(s.bridge.revDebounce)
			revTimerCh = revTimer.C
			return
		}
		if !revTimer.Stop() {
			select {
			case <-revTimer.C:
			default:
			}
		}
		revTimer.Reset(s.bridge.revDebounce)
		revTimerCh = revTimer.C
	}
	stopRevTimer := func() {
		s.revPending = false
		if revTimer != nil {
			if !revTimer.Stop() {
				select {
				case <-revTimer.C:
				default:
				}
			}
			revTimerCh = nil
		}
	}
	defer stopRevTimer()

	for {
		select {
		case <-s.ctx.Done():
			return

		case frame := <-s.sseCh:
			switch frame.Event {
			case "swarm":
				if parseSwarmStopped(frame.Data) {
					stopRevTimer()
					s.handleSwarmStopped()
					return
				}
				scheduleRev()
			case "agent_state", "snapshot":
				scheduleRev()
				if stopped := s.reconcile(); stopped {
					stopRevTimer()
					return
				}
			case "message", "escalation", "arbiter", "debate", "room":
				scheduleRev()
			}

		case <-s.sseReconnectCh:
			if stopped := s.reconcile(); stopped {
				stopRevTimer()
				return
			}

		case hev := <-s.herdrCh:
			if s.handleHerdrEvent(hev) {
				if stopped := s.reconcile(); stopped {
					stopRevTimer()
					return
				}
			}

		case <-s.herdrReconnectCh:
			if stopped := s.reconcile(); stopped {
				stopRevTimer()
				return
			}

		case <-revTimerCh:
			revTimerCh = nil
			if !s.revPending {
				continue
			}
			s.revPending = false
			s.rev++
			if s.bridge.env.TerminalID != "" {
				if _, err := s.bridge.client.TerminalLabel(s.ctx, s.bridge.env.TerminalID, map[string]string{
					labelRev: strconv.FormatInt(s.rev, 10),
				}); err != nil && s.ctx.Err() == nil {
					s.bridge.log("更新主终端 %s nerv.rev=%d 失败: %v", s.bridge.env.TerminalID, s.rev, err)
				}
			}
		}
	}
}

func (s *swarmSession) sseReadLoop() {
	backoff := s.bridge.reconnectWait
	lastID := ""
	firstConnect := true

	for {
		if s.ctx.Err() != nil {
			return
		}
		err := s.bridge.api.StreamSwarmEvents(s.ctx, s.swarmID, lastID, func() {
			backoff = s.bridge.reconnectWait
			if !firstConnect {
				select {
				case s.sseReconnectCh <- struct{}{}:
				default:
				}
			}
			firstConnect = false
		}, func(frame sseFrame) {
			if frame.ID != "" {
				lastID = frame.ID
			}
			select {
			case s.sseCh <- frame:
			case <-s.ctx.Done():
			}
		})
		if s.ctx.Err() != nil {
			return
		}
		if err != nil {
			s.bridge.log("蜂群 %s SSE 流中断，准备重连: %v", s.swarmID, err)
		}
		if !sleepWithContext(s.ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

func (s *swarmSession) herdrReadLoop() {
	backoff := s.bridge.reconnectWait
	firstConnect := true

	for {
		if s.ctx.Err() != nil {
			return
		}
		stream, err := s.bridge.client.SubscribeEvents(s.ctx, SubscribeRequest{
			Labels: map[string]string{
				labelManaged: "1",
				labelSwarm:   s.swarmID,
			},
		})
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			s.bridge.log("订阅 herdr-core 事件流失败，准备重试: %v", err)
			if !sleepWithContext(s.ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		backoff = s.bridge.reconnectWait
		if !firstConnect {
			select {
			case s.herdrReconnectCh <- struct{}{}:
			default:
			}
		}
		firstConnect = false

		for ev := range stream.Events() {
			select {
			case s.herdrCh <- ev:
			case <-s.ctx.Done():
				_ = stream.Close()
				return
			}
		}
		_ = stream.Close()
		if s.ctx.Err() != nil {
			return
		}
		if !sleepWithContext(s.ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

// handleHerdrEvent 处理单条 herdr-core 事件通知；返回 true 表示需要触发一次全量幂等对账。
func (s *swarmSession) handleHerdrEvent(ev Event) bool {
	switch ev.Method {
	case "missed":
		return true
	case "event":
		switch ev.Type {
		case "created":
			if t, ok := ev.CreatedTerminal(); ok {
				if isDirectOrKnownChild(t, s.bridge.env.TerminalID, s.knownAddrs) {
					s.recordKnown(t)
				}
			}
		case "finished":
			addr := ev.Terminal
			if addr == "" {
				return false
			}
			if _, ok := s.selfKilled[addr]; ok {
				delete(s.selfKilled, addr)
				delete(s.liveByAddr, addr)
				return false
			}
			agentKey, known := s.addrToAgent[addr]
			delete(s.liveByAddr, addr)
			if !known || agentKey == "" {
				return false
			}
			fd, _ := ev.FinishedData()
			// 用户在 Herdr 桌面端手动 kill/关闭子终端：记入 dismissedAgents，避免无限重建循环。
			if fd.Reason == "killed" || fd.Reason == "signaled" {
				if isAgentActive(s.prevState[agentKey]) {
					s.dismissedAgents[agentKey] = struct{}{}
				}
				return false
			}
			// 代理进程异常退出而成员仍活跃：触发对账清理 finished 并重拉。
			if isAgentActive(s.prevState[agentKey]) {
				return true
			}
		case "removed":
			addr := ev.Terminal
			if addr == "" {
				return false
			}
			if _, ok := s.selfKilled[addr]; ok {
				delete(s.selfKilled, addr)
				delete(s.liveByAddr, addr)
				return false
			}
			if agentKey, wasLive := s.liveByAddr[addr]; wasLive {
				delete(s.liveByAddr, addr)
				if isAgentActive(s.prevState[agentKey]) {
					s.dismissedAgents[agentKey] = struct{}{}
				}
			}
		}
	}
	return false
}

func (s *swarmSession) recordKnown(t Terminal) {
	s.metaMu.Lock()
	s.knownAddrs[t.Address] = struct{}{}
	s.metaMu.Unlock()
	if ak := strings.TrimSpace(t.Labels[labelAgent]); ak != "" {
		s.addrToAgent[t.Address] = ak
		if t.State == "live" {
			s.liveByAddr[t.Address] = ak
		}
	}
}

func (s *swarmSession) handleSwarmStopped() {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	s.bridge.cleanupSwarmTerminals(ctx, s.swarmID, s.snapshotKnownAddrs())
	s.bridge.clearRootLabels(ctx)
	s.metaMu.Lock()
	s.cleaned = true
	s.metaMu.Unlock()
}

// reconcile 执行四步幂等对账；返回 true 表示蜂群已停止并完成清理，当前会话应退出。
func (s *swarmSession) reconcile() bool {
	if s.ctx.Err() != nil {
		return false
	}

	// 第 1 步：拉取双侧真源（nerv-swarm 公共 API + herdr-core terminal.list）。
	detail, err := s.bridge.api.GetSwarmDetail(s.ctx, s.swarmID)
	if err != nil {
		if s.ctx.Err() == nil {
			s.bridge.log("拉取蜂群 %s 快照失败: %v", s.swarmID, err)
		}
		return false
	}
	if strings.EqualFold(detail.Swarm.Status, "stopped") {
		s.handleSwarmStopped()
		return true
	}

	terminals, err := s.bridge.client.TerminalList(s.ctx, true, map[string]string{
		labelManaged: "1",
		labelSwarm:   s.swarmID,
	})
	if err != nil {
		if s.ctx.Err() == nil {
			s.bridge.log("列出蜂群 %s 受管终端失败: %v", s.swarmID, err)
		}
		return false
	}

	owned, depthByAddr := filterOwnedTerminals(terminals, s.bridge.env.TerminalID, s.snapshotKnownAddrs())
	actualByAgent := make(map[string][]Terminal)
	var orphans []Terminal
	for _, t := range owned {
		s.recordKnown(t)
		ak := strings.TrimSpace(t.Labels[labelAgent])
		if ak == "" {
			orphans = append(orphans, t)
			continue
		}
		actualByAgent[ak] = append(actualByAgent[ak], t)
	}

	// 过滤出需要投影的成员（跳过 coordinator）并按父子拓扑排序，确保父 Agent 先挂载。
	desiredAgents := topoSortAgents(filterProjectableAgents(detail.Agents))
	desiredByKey := make(map[string]agentDTO, len(desiredAgents))
	for _, a := range desiredAgents {
		desiredByKey[agentKey(a)] = a
	}

	// 预置已存活父终端索引，再按父子顺序对齐。
	liveByAgentID := make(map[string]string, len(desiredAgents))
	liveByAgentName := make(map[string]string, len(desiredAgents))
	for _, a := range desiredAgents {
		key := agentKey(a)
		if !isAgentActive(a.State) {
			continue
		}
		liveTerms, _ := splitLiveAndFinished(actualByAgent[key])
		if len(liveTerms) > 0 {
			if a.ID != "" {
				liveByAgentID[a.ID] = liveTerms[0].Address
			}
			if a.Name != "" {
				liveByAgentName[a.Name] = liveTerms[0].Address
			}
		}
	}

	var toCleanup []Terminal

	// 第 2 步：活跃与已终止成员逐一幂等对齐。
	for _, a := range desiredAgents {
		key := agentKey(a)
		prev := s.prevState[key]
		if prev == "stopped" && isAgentActive(a.State) {
			// 成员被显式复活（stopped -> working/waiting），解除先前的手动关闭标记。
			delete(s.dismissedAgents, key)
		}
		s.prevState[key] = a.State

		liveTerms, finishedTerms := splitLiveAndFinished(actualByAgent[key])

		switch {
		case isAgentActive(a.State):
			if _, dismissed := s.dismissedAgents[key]; dismissed {
				// 用户手动关闭了该子终端，保留沉默不重建；但清理多余重复项。
				if len(liveTerms) > 1 {
					toCleanup = append(toCleanup, liveTerms[1:]...)
				}
				continue
			}

			if len(liveTerms) > 0 {
				// 复用最新 live 终端，仅做增量 nerv.* 标签同步。
				keep := liveTerms[0]
				if a.ID != "" {
					liveByAgentID[a.ID] = keep.Address
				}
				if a.Name != "" {
					liveByAgentName[a.Name] = keep.Address
				}
				s.liveByAddr[keep.Address] = key

				desiredLabels := buildAgentLabels(s.swarmID, key, keep.Parent, a)
				if diff := diffNervLabels(keep.Labels, desiredLabels); len(diff) > 0 {
					if _, err := s.bridge.client.TerminalLabel(s.ctx, keep.Address, diff); err != nil && s.ctx.Err() == nil {
						s.bridge.log("增量更新终端 %s 标签失败: %v", keep.Address, err)
					}
				}
				if len(liveTerms) > 1 {
					toCleanup = append(toCleanup, liveTerms[1:]...)
				}
				if len(finishedTerms) > 0 {
					toCleanup = append(toCleanup, finishedTerms...)
				}
				continue
			}

			// 无 live 终端：若存在旧 finished 终端则先移除再重拉。
			for _, ft := range finishedTerms {
				if err := s.bridge.client.TerminalRemove(s.ctx, ft.Address); err != nil && !IsErrorKind(err, "not_found") && s.ctx.Err() == nil {
					s.bridge.log("移除旧 finished 终端 %s 失败: %v", ft.Address, err)
				}
			}

			parentAddr := resolveParentAddr(a, s.bridge.env.TerminalID, liveByAgentID, liveByAgentName)
			created, ok := s.spawnAgentTerminal(detail.Swarm, a, key, parentAddr)
			if ok {
				s.recordKnown(created)
				if a.ID != "" {
					liveByAgentID[a.ID] = created.Address
				}
				if a.Name != "" {
					liveByAgentName[a.Name] = created.Address
				}
			}

		case a.State == "stopped":
			// 正常完成：不新拉终端，保留单个 finished 终端供桌面端复盘；清理多余副本。
			if len(liveTerms) > 1 {
				toCleanup = append(toCleanup, liveTerms[1:]...)
			}
			if len(liveTerms) == 1 && len(finishedTerms) > 0 {
				toCleanup = append(toCleanup, finishedTerms...)
			}
			if len(liveTerms) == 0 && len(finishedTerms) > 1 {
				toCleanup = append(toCleanup, finishedTerms[1:]...)
			}

		default:
			// killed 或其他终态：彻底 kill + rm 摘除。
			toCleanup = append(toCleanup, liveTerms...)
			toCleanup = append(toCleanup, finishedTerms...)
		}
	}

	// 第 3 步：收集不在当前成员列表中的孤儿终端。
	for ak, terms := range actualByAgent {
		if _, exists := desiredByKey[ak]; !exists {
			orphans = append(orphans, terms...)
		}
	}
	toCleanup = append(toCleanup, orphans...)

	// 按自底向上（子先于父）顺序清理，保证多级嵌套场景下先摘叶子再摘父节点。
	sortByDepthDesc(toCleanup, depthByAddr)
	for _, t := range toCleanup {
		delete(s.liveByAddr, t.Address)
		s.bridge.killAndRemove(s.ctx, t, s.selfKilled)
	}
	return false
}

func (s *swarmSession) spawnAgentTerminal(swarm swarmInfoDTO, a agentDTO, key, parentAddr string) (Terminal, bool) {
	cwd := strings.TrimSpace(a.WorkDir)
	if cwd == "" {
		cwd = strings.TrimSpace(swarm.WorkDir)
	}
	argv := []string{
		s.bridge.boardBin,
		"follow",
		"--swarm", s.swarmID,
		"--agent", a.Name,
		"--addr", s.bridge.baseURL,
		"--osc-status=on",
	}
	var envMap map[string]string
	if s.bridge.authToken != "" {
		envMap = map[string]string{
			envSwarmToken: s.bridge.authToken,
		}
	}
	labels := buildAgentLabels(s.swarmID, key, parentAddr, a)
	baseName := formatTerminalName(a.Name, key)

	candidates := []string{
		baseName,
		withNameSuffix(baseName, shortHash(s.swarmID+":"+key, 4)),
		withNameSuffix(baseName, shortHash(s.swarmID+":"+key+":2", 6)),
		"",
	}

	for i, name := range candidates {
		req := RunRequest{
			Argv:          argv,
			Cwd:           cwd,
			Parent:        parentAddr,
			Name:          name,
			NoNotify:      true,
			OutliveParent: false,
			Wait:          false,
			RemoveOnExit:  false,
			Env:           envMap,
			Labels:        labels,
		}
		term, err := s.bridge.client.TerminalRun(s.ctx, req)
		if err == nil {
			return term, true
		}
		if !IsErrorKind(err, "name_taken") {
			if s.ctx.Err() == nil {
				s.bridge.log("创建成员 %s 子终端失败: %v", a.Name, err)
			}
			return Terminal{}, false
		}
		// 首次 name_taken 先重查列表：若已被并发创建为同成员 live 终端则幂等认领。
		if i == 0 {
			if claimed, ok := s.tryClaimExistingLive(key); ok {
				return claimed, true
			}
		}
	}
	return Terminal{}, false
}

func (s *swarmSession) tryClaimExistingLive(key string) (Terminal, bool) {
	terms, err := s.bridge.client.TerminalList(s.ctx, false, map[string]string{
		labelManaged: "1",
		labelSwarm:   s.swarmID,
	})
	if err != nil {
		return Terminal{}, false
	}
	owned, _ := filterOwnedTerminals(terms, s.bridge.env.TerminalID, s.snapshotKnownAddrs())
	var matched []Terminal
	for _, t := range owned {
		if strings.TrimSpace(t.Labels[labelAgent]) == key {
			matched = append(matched, t)
		}
	}
	live, _ := splitLiveAndFinished(matched)
	if len(live) == 0 {
		return Terminal{}, false
	}
	return live[0], true
}

func filterProjectableAgents(agents []agentDTO) []agentDTO {
	out := make([]agentDTO, 0, len(agents))
	for _, a := range agents {
		role := strings.ToLower(strings.TrimSpace(a.Role))
		if role == "coordinator" || (role == "" && strings.EqualFold(strings.TrimSpace(a.Name), "coordinator")) {
			continue
		}
		out = append(out, a)
	}
	return out
}

// topoSortAgents 将成员按父子依赖做确定性拓扑排序（父在子前，环或缺失父安全兜底）。
func topoSortAgents(agents []agentDTO) []agentDTO {
	if len(agents) <= 1 {
		return agents
	}
	sorted := append([]agentDTO(nil), agents...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Depth != sorted[j].Depth {
			return sorted[i].Depth < sorted[j].Depth
		}
		if !sorted[i].CreatedAt.Equal(sorted[j].CreatedAt) {
			return sorted[i].CreatedAt.Before(sorted[j].CreatedAt)
		}
		return sorted[i].Name < sorted[j].Name
	})

	byID := make(map[string]int, len(sorted))
	byName := make(map[string]int, len(sorted))
	for i, a := range sorted {
		if a.ID != "" {
			byID[a.ID] = i
		}
		if a.Name != "" {
			byName[a.Name] = i
		}
	}

	parentIdx := func(i int) (int, bool) {
		a := sorted[i]
		if a.ParentAgentID != "" {
			if idx, ok := byID[a.ParentAgentID]; ok && idx != i {
				return idx, true
			}
		}
		if a.ParentName != "" {
			if idx, ok := byName[a.ParentName]; ok && idx != i {
				return idx, true
			}
		}
		return -1, false
	}

	visited := make([]uint8, len(sorted)) // 0=未访问, 1=访问中, 2=已完成
	out := make([]agentDTO, 0, len(sorted))
	var visit func(int)
	visit = func(i int) {
		if visited[i] != 0 {
			return
		}
		visited[i] = 1
		if p, ok := parentIdx(i); ok && visited[p] != 1 {
			visit(p)
		}
		visited[i] = 2
		out = append(out, sorted[i])
	}
	for i := range sorted {
		visit(i)
	}
	return out
}

func resolveParentAddr(a agentDTO, rootID string, liveByID, liveByName map[string]string) string {
	if a.ParentAgentID != "" {
		if addr := liveByID[a.ParentAgentID]; addr != "" {
			return addr
		}
	}
	if a.ParentName != "" {
		if addr := liveByName[a.ParentName]; addr != "" {
			return addr
		}
	}
	return rootID
}

// filterOwnedTerminals 结合 t.Parent 祖先链与已知受管地址集筛选属于当前 rootID 拓扑树的终端。
func filterOwnedTerminals(terminals []Terminal, rootID string, knownAddrs map[string]struct{}) ([]Terminal, map[string]int) {
	byAddr := make(map[string]Terminal, len(terminals))
	for _, t := range terminals {
		byAddr[t.Address] = t
	}

	depthByAddr := make(map[string]int, len(terminals))
	owned := make([]Terminal, 0, len(terminals))

	for _, t := range terminals {
		if t.Labels[labelManaged] != "1" {
			continue
		}
		depth, ok := ancestryDepth(t, rootID, byAddr, knownAddrs)
		if !ok {
			continue
		}
		depthByAddr[t.Address] = depth
		owned = append(owned, t)
	}
	return owned, depthByAddr
}

func ancestryDepth(t Terminal, rootID string, byAddr map[string]Terminal, knownAddrs map[string]struct{}) (int, bool) {
	if rootID == "" || t.Parent == "" {
		return 0, false
	}
	cur := t.Parent
	seen := make(map[string]struct{}, 4)
	depth := 1
	for cur != "" {
		if cur == rootID {
			return depth, true
		}
		if _, loop := seen[cur]; loop {
			return 0, false
		}
		seen[cur] = struct{}{}
		parentTerm, exists := byAddr[cur]
		if !exists {
			// 中间父终端已被回收时，仅当其地址曾由本桥接器追踪过才归属本树。
			if knownAddrs != nil {
				if _, known := knownAddrs[cur]; known {
					return depth + 1, true
				}
			}
			return 0, false
		}
		cur = parentTerm.Parent
		depth++
	}
	return 0, false
}

func isDirectOrKnownChild(t Terminal, rootID string, knownAddrs map[string]struct{}) bool {
	if t.Labels[labelManaged] != "1" || t.Parent == "" {
		return false
	}
	if t.Parent == rootID {
		return true
	}
	_, ok := knownAddrs[t.Parent]
	return ok
}

func splitLiveAndFinished(terms []Terminal) (live []Terminal, finished []Terminal) {
	for _, t := range terms {
		if t.State == "live" {
			live = append(live, t)
		} else {
			finished = append(finished, t)
		}
	}
	sortNewestFirst(live)
	sortNewestFirst(finished)
	return live, finished
}

func sortNewestFirst(terms []Terminal) {
	sort.Slice(terms, func(i, j int) bool {
		if terms[i].CreatedMs != terms[j].CreatedMs {
			return terms[i].CreatedMs > terms[j].CreatedMs
		}
		return terms[i].Address > terms[j].Address
	})
}

func sortByDepthDesc(terms []Terminal, depthByAddr map[string]int) {
	sort.SliceStable(terms, func(i, j int) bool {
		di := depthByAddr[terms[i].Address]
		dj := depthByAddr[terms[j].Address]
		if di != dj {
			return di > dj
		}
		return terms[i].Address < terms[j].Address
	})
}

func buildAgentLabels(swarmID, key, parentAddr string, a agentDTO) map[string]string {
	labels := map[string]string{
		labelManaged: "1",
		labelSwarm:   swarmID,
		labelAgent:   key,
		labelParent:  parentAddr,
	}
	if v := strings.TrimSpace(a.Role); v != "" {
		labels[labelRole] = v
	}
	if v := strings.TrimSpace(a.Harness); v != "" {
		labels[labelHarness] = v
	}
	if v := strings.TrimSpace(a.Model); v != "" {
		labels[labelModel] = v
	}
	return labels
}

// diffNervLabels 仅比对 nerv.* 命名空间标签差异，严禁触碰 herdr.* 或 where 等非自有标签。
func diffNervLabels(actual, desired map[string]string) map[string]string {
	diff := make(map[string]string)
	for k, dv := range desired {
		if !strings.HasPrefix(k, "nerv.") {
			continue
		}
		if actual[k] != dv {
			diff[k] = dv
		}
	}
	for k, av := range actual {
		if !strings.HasPrefix(k, "nerv.") {
			continue
		}
		if _, ok := desired[k]; !ok && av != "" {
			diff[k] = ""
		}
	}
	return diff
}

func agentKey(a agentDTO) string {
	if id := strings.TrimSpace(a.ID); id != "" {
		return id
	}
	return strings.TrimSpace(a.Name)
}

func isAgentActive(state string) bool {
	return state == "working" || state == "waiting"
}

// formatTerminalName 将成员名规范化为 herdr-core 合法活名（1..32 字符，仅限 a-z 0-9 - _）。
func formatTerminalName(agentName, fallbackKey string) string {
	slug := sanitizeNameSlug(agentName)
	if slug == "" {
		slug = sanitizeNameSlug(fallbackKey)
	}
	if slug == "" {
		slug = "agent"
	}
	name := "nerv-" + slug
	if len(name) > maxTerminalNameLen {
		name = strings.TrimRight(name[:maxTerminalNameLen], "-_")
	}
	if name == "" {
		return "nerv-agent"
	}
	return name
}

func sanitizeNameSlug(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	lastDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_':
			b.WriteRune(r)
			lastDash = false
		case r == '-' || r == ' ' || r == '.' || r == '/' || r == ':':
			if b.Len() > 0 && !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	return strings.Trim(b.String(), "-_")
}

func withNameSuffix(base, suffix string) string {
	if suffix == "" {
		return base
	}
	maxBase := maxTerminalNameLen - 1 - len(suffix)
	if maxBase < 1 {
		if len(suffix) > maxTerminalNameLen {
			return suffix[:maxTerminalNameLen]
		}
		return suffix
	}
	if len(base) > maxBase {
		base = strings.TrimRight(base[:maxBase], "-_")
		if base == "" {
			base = "n"
		}
	}
	return fmt.Sprintf("%s-%s", base, suffix)
}

func shortHash(input string, hexLen int) string {
	sum := sha256.Sum256([]byte(input))
	encoded := hex.EncodeToString(sum[:])
	if hexLen <= 0 || hexLen >= len(encoded) {
		return encoded
	}
	return encoded[:hexLen]
}

type swarmEventPayload struct {
	Status string        `json:"status"`
	Swarm  *swarmInfoDTO `json:"swarm"`
}

func parseSwarmStopped(data string) bool {
	var p swarmEventPayload
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		return false
	}
	if p.Swarm != nil && strings.EqualFold(p.Swarm.Status, "stopped") {
		return true
	}
	return strings.EqualFold(p.Status, "stopped")
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextBackoff(cur time.Duration) time.Duration {
	next := cur * 2
	if next > maxReconnectWait {
		return maxReconnectWait
	}
	return next
}
