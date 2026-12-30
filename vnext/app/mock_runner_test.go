package app_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/launcher"
)

var _ core.Runner = (*MockBridgeRunner)(nil)

// MockTurnHandler 允许测试定制 MockBridgeRunner 单回合执行逻辑（支持流式输出与取消响应）。
type MockTurnHandler func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error

// MockOption 配置 MockBridgeRunner 测试行为。
type MockOption func(*MockBridgeRunner)

// WithMockTurnHandler 设置自定义回合处理器。
func WithMockTurnHandler(fn MockTurnHandler) MockOption {
	return func(m *MockBridgeRunner) {
		m.turnHandler = fn
	}
}

// WithMockHarnesses 覆盖 MockBridgeRunner 报告的 Harness 能力列表。
func WithMockHarnesses(caps []core.HarnessCapability) MockOption {
	return func(m *MockBridgeRunner) {
		m.harnesses = append([]core.HarnessCapability(nil), caps...)
	}
}

type mockEventSub struct {
	ch     chan core.RunnerEvent
	notify chan struct{}
}

type mockSession struct {
	handle              core.SessionHandle
	mu                  sync.Mutex
	pendingSystemPrompt string
	lastTurnID          string
	turns               []core.TurnRequest
	activeCancels       map[string]context.CancelFunc
	history             []core.RunnerEvent
	subs                map[*mockEventSub]struct{}
	killed              bool
	exited              bool
	wg                  sync.WaitGroup
}

func (s *mockSession) emit(ev core.RunnerEvent) {
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = time.Now()
	}
	if ev.AgentID == "" {
		ev.AgentID = s.handle.AgentID
	}
	if ev.Harness == "" {
		ev.Harness = s.handle.Harness
	}
	s.mu.Lock()
	s.history = append(s.history, ev)
	if ev.Kind == core.RunnerEventExited {
		s.exited = true
	}
	for sub := range s.subs {
		select {
		case sub.notify <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *mockSession) subscribe(ctx context.Context) <-chan core.RunnerEvent {
	sub := &mockEventSub{
		ch:     make(chan core.RunnerEvent, 64),
		notify: make(chan struct{}, 1),
	}
	s.mu.Lock()
	s.subs[sub] = struct{}{}
	s.mu.Unlock()

	go func() {
		defer close(sub.ch)
		defer func() {
			s.mu.Lock()
			delete(s.subs, sub)
			s.mu.Unlock()
		}()

		cursor := 0
		for {
			s.mu.Lock()
			var batch []core.RunnerEvent
			if cursor < len(s.history) {
				batch = append(batch, s.history[cursor:]...)
				cursor = len(s.history)
			}
			done := s.exited && cursor == len(s.history)
			s.mu.Unlock()

			for _, ev := range batch {
				select {
				case sub.ch <- ev:
				case <-ctx.Done():
					return
				}
				if ev.Kind == core.RunnerEventExited {
					return
				}
			}
			if done {
				return
			}
			select {
			case <-sub.notify:
			case <-ctx.Done():
				return
			}
		}
	}()

	return sub.ch
}

// MockBridgeRunner 是零外部二进制依赖的内存测试 Runner，实现与 launcher.Launcher 一致的契约与诚实退化语义，
// 仅编译进 vnext/app 测试二进制，零生产二进制膨胀。
type MockBridgeRunner struct {
	mu          sync.RWMutex
	harnesses   []core.HarnessCapability
	turnHandler MockTurnHandler
	sessions    map[string]*mockSession
	spawns      []core.SpawnRequest
	forks       []core.ForkRequest
	seq         atomic.Uint64
}

// NewMockBridgeRunner 创建零外部依赖的内存测试 Runner（默认内置 6 套启动器能力声明）。
func NewMockBridgeRunner(opts ...MockOption) *MockBridgeRunner {
	m := &MockBridgeRunner{
		harnesses:   defaultMockHarnesses(),
		turnHandler: defaultMockTurnHandler,
		sessions:    make(map[string]*mockSession),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

// SupportsNativeFork 与 launcher 保持一致：仅 claude 与 codex 返回 true。
func (m *MockBridgeRunner) SupportsNativeFork(harness string) bool {
	return launcher.SupportsNativeFork(harness)
}

// Harnesses 返回按名称排序的模拟驱动能力列表。
func (m *MockBridgeRunner) Harnesses(_ context.Context) ([]core.HarnessCapability, error) {
	m.mu.RLock()
	out := make([]core.HarnessCapability, len(m.harnesses))
	for i, c := range m.harnesses {
		copied := c
		if len(c.Models) > 0 {
			copied.Models = append([]string(nil), c.Models...)
		}
		out[i] = copied
	}
	m.mu.RUnlock()
	slices.SortFunc(out, func(a, b core.HarnessCapability) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

// Spawn 创建内存模拟会话；若携带 InitialPrompt 则自动投递首回合。
func (m *MockBridgeRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	harness := mockNormalizeHarness(req.Harness)
	if harness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: harness 不能为空", core.ErrInvalidArgument)
	}
	if !m.hasHarness(harness) {
		return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, req.Harness)
	}
	agentID := mockResolveAgentID(req)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}

	reqCopy := req
	reqCopy.Harness = harness
	reqCopy.AgentID = agentID
	if len(req.Env) > 0 {
		reqCopy.Env = maps.Clone(req.Env)
	}

	sessionID := fmt.Sprintf("mock-%s-%d", harness, m.seq.Add(1))
	handle := core.SessionHandle{
		AgentID:   agentID,
		Harness:   harness,
		SessionID: sessionID,
	}
	sess := &mockSession{
		handle:              handle,
		pendingSystemPrompt: strings.TrimSpace(req.SystemPrompt),
		activeCancels:       make(map[string]context.CancelFunc),
		subs:                make(map[*mockEventSub]struct{}),
	}

	m.mu.Lock()
	if _, exists := m.sessions[agentID]; exists {
		m.mu.Unlock()
		return core.SessionHandle{}, fmt.Errorf("%w: 会话 %q 已存在", core.ErrAlreadyExists, agentID)
	}
	m.sessions[agentID] = sess
	m.spawns = append(m.spawns, reqCopy)
	m.mu.Unlock()

	if strings.TrimSpace(req.InitialPrompt) != "" {
		if _, err := m.SendTurn(ctx, handle, core.TurnRequest{Prompt: req.InitialPrompt}); err != nil {
			_ = m.Kill(context.Background(), handle)
			return core.SessionHandle{}, err
		}
	}
	return handle, nil
}

// Fork 严格遵循诚实退化语义：同驱动且 SupportsNativeFork 且源 SessionID 非空返回 native_session，否则退化为 ground_truth_handoff。
func (m *MockBridgeRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	spawnReq := req.Spawn
	targetHarness := mockNormalizeHarness(spawnReq.Harness)
	sourceHarness := mockNormalizeHarness(req.Source.Harness)
	if targetHarness == "" {
		targetHarness = sourceHarness
		spawnReq.Harness = targetHarness
	}
	if targetHarness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: fork 目标 harness 不能为空", core.ErrInvalidArgument)
	}

	forkCopy := req
	forkCopy.Spawn = spawnReq
	m.mu.Lock()
	m.forks = append(m.forks, forkCopy)
	m.mu.Unlock()

	canNativeFork := sourceHarness != "" &&
		sourceHarness == targetHarness &&
		m.SupportsNativeFork(targetHarness) &&
		strings.TrimSpace(req.Source.SessionID) != ""

	if canNativeFork {
		handle, err := m.Spawn(ctx, spawnReq)
		if err != nil {
			return core.SessionHandle{}, err
		}
		handle.ForkMode = core.ForkModeNativeSession
		return handle, nil
	}

	degraded := mockInjectGroundTruthHandoff(spawnReq, req.Source, req.HandoffBrief)
	handle, err := m.Spawn(ctx, degraded)
	if err != nil {
		return core.SessionHandle{}, err
	}
	handle.ForkMode = core.ForkModeGroundTruthHandoff
	return handle, nil
}

// SendTurn 异步执行单个模拟回合并发射标准 RunnerEvent 生命周期事件。
func (m *MockBridgeRunner) SendTurn(_ context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.SystemNote) == "" {
		return "", fmt.Errorf("%w: 回合提示词 prompt 不能为空", core.ErrInvalidArgument)
	}
	sess, err := m.getSession(handle.AgentID)
	if err != nil {
		return "", err
	}

	turnID := fmt.Sprintf("mock-turn-%d", m.seq.Add(1))
	turnCtx, cancel := context.WithCancel(context.Background())

	sess.mu.Lock()
	if sess.killed {
		sess.mu.Unlock()
		cancel()
		return "", fmt.Errorf("%w: 会话 %q 已终止", core.ErrNotFound, handle.AgentID)
	}
	sys := sess.pendingSystemPrompt
	sess.pendingSystemPrompt = ""
	effectiveReq := req
	effectiveReq.Prompt = mockComposeTurnPayload(sys, req.SystemNote, req.Prompt)
	sess.lastTurnID = turnID
	sess.turns = append(sess.turns, effectiveReq)
	sess.activeCancels[turnID] = cancel
	sess.wg.Add(1)
	sess.mu.Unlock()

	handler := m.turnHandler
	sess.emit(core.RunnerEvent{
		Kind:   core.RunnerEventTurnStarted,
		TurnID: turnID,
	})

	go func() {
		defer sess.wg.Done()
		defer func() {
			cancel()
			sess.mu.Lock()
			delete(sess.activeCancels, turnID)
			sess.mu.Unlock()
		}()

		err := handler(turnCtx, sess.handle, turnID, effectiveReq, func(ev core.RunnerEvent) {
			if ev.TurnID == "" {
				ev.TurnID = turnID
			}
			sess.emit(ev)
		})
		if err != nil {
			sess.emit(core.RunnerEvent{
				Kind:   core.RunnerEventTurnFailed,
				TurnID: turnID,
				Error:  err.Error(),
			})
			return
		}
		if turnCtx.Err() != nil {
			sess.emit(core.RunnerEvent{
				Kind:   core.RunnerEventTurnFailed,
				TurnID: turnID,
				Error:  "aborted",
			})
			return
		}
		sess.emit(core.RunnerEvent{
			Kind:   core.RunnerEventTurnDone,
			TurnID: turnID,
		})
	}()

	return turnID, nil
}

// CancelTurn 取消指定模拟回合（turnID 为空时取消最近提交回合）。
func (m *MockBridgeRunner) CancelTurn(_ context.Context, handle core.SessionHandle, turnID string) error {
	sess, err := m.getSession(handle.AgentID)
	if err != nil {
		return err
	}
	sess.mu.Lock()
	tid := strings.TrimSpace(turnID)
	if tid == "" {
		tid = sess.lastTurnID
	}
	cancel := sess.activeCancels[tid]
	sess.mu.Unlock()
	if tid == "" {
		return fmt.Errorf("%w: turn_id 不能为空", core.ErrInvalidArgument)
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

// Kill 终止模拟会话、取消所有在途回合、发射 RunnerEventExited 并清理会话表。
func (m *MockBridgeRunner) Kill(_ context.Context, handle core.SessionHandle) error {
	sess, err := m.getSession(handle.AgentID)
	if err != nil {
		return err
	}

	sess.mu.Lock()
	sess.killed = true
	cancels := make([]context.CancelFunc, 0, len(sess.activeCancels))
	for _, c := range sess.activeCancels {
		cancels = append(cancels, c)
	}
	sess.mu.Unlock()

	for _, c := range cancels {
		c()
	}
	sess.wg.Wait()
	sess.emit(core.RunnerEvent{
		Kind: core.RunnerEventExited,
	})

	m.mu.Lock()
	if cur, ok := m.sessions[handle.AgentID]; ok && cur == sess {
		delete(m.sessions, handle.AgentID)
	}
	m.mu.Unlock()
	return nil
}

// Events 订阅指定模拟会话的标准化事件流。
func (m *MockBridgeRunner) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	sess, err := m.getSession(handle.AgentID)
	if err != nil {
		return nil, err
	}
	return sess.subscribe(ctx), nil
}

// EmitEvent 供测试向指定存活会话手动注入任意标准化事件（如 context_overflow、tool_call、compacted、usage）。
func (m *MockBridgeRunner) EmitEvent(agentID string, ev core.RunnerEvent) error {
	sess, err := m.getSession(agentID)
	if err != nil {
		return err
	}
	sess.emit(ev)
	return nil
}

// RecordedSpawns 返回迄今记录的全部 SpawnRequest 快照。
func (m *MockBridgeRunner) RecordedSpawns() []core.SpawnRequest {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]core.SpawnRequest, len(m.spawns))
	for i, s := range m.spawns {
		copied := s
		if len(s.Env) > 0 {
			copied.Env = maps.Clone(s.Env)
		}
		out[i] = copied
	}
	return out
}

// RecordedForks 返回迄今记录的全部 ForkRequest 快照。
func (m *MockBridgeRunner) RecordedForks() []core.ForkRequest {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]core.ForkRequest(nil), m.forks...)
}

// RecordedTurns 返回指定会话收到的全部回合请求副本。
func (m *MockBridgeRunner) RecordedTurns(agentID string) []core.TurnRequest {
	sess, err := m.getSession(agentID)
	if err != nil {
		return nil
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return append([]core.TurnRequest(nil), sess.turns...)
}

func (m *MockBridgeRunner) getSession(agentID string) (*mockSession, error) {
	id := strings.TrimSpace(agentID)
	if id == "" {
		return nil, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	m.mu.RLock()
	sess := m.sessions[id]
	m.mu.RUnlock()
	if sess == nil {
		return nil, fmt.Errorf("%w: 会话 %q 不存在或已终止", core.ErrNotFound, id)
	}
	return sess, nil
}

func (m *MockBridgeRunner) hasHarness(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, h := range m.harnesses {
		if strings.EqualFold(h.Name, name) {
			return true
		}
	}
	return slices.Contains(launcher.KnownHarnesses(), name)
}

func defaultMockHarnesses() []core.HarnessCapability {
	known := launcher.KnownHarnesses()
	out := make([]core.HarnessCapability, 0, len(known))
	for _, name := range known {
		out = append(out, core.HarnessCapability{
			Name:       name,
			Available:  true,
			Binary:     "mock-" + name,
			Version:    "mock-1.0.0",
			Models:     []string{"mock-default"},
			NativeFork: launcher.SupportsNativeFork(name),
		})
	}
	return out
}

func defaultMockTurnHandler(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
	if strings.HasPrefix(strings.TrimSpace(req.Prompt), "wait_cancel") {
		<-ctx.Done()
		return nil
	}
	emit(core.RunnerEvent{
		Kind:   core.RunnerEventOutputDelta,
		TurnID: turnID,
		Text:   fmt.Sprintf("mock[%s]: %s", handle.Harness, req.Prompt),
	})
	return nil
}

func mockNormalizeHarness(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func mockResolveAgentID(req core.SpawnRequest) string {
	if id := strings.TrimSpace(req.AgentID); id != "" {
		return id
	}
	return strings.TrimSpace(req.AgentName)
}

func mockComposeTurnPayload(systemPrompt, systemNote, prompt string) string {
	var parts []string
	if sys := strings.TrimSpace(systemPrompt); sys != "" {
		parts = append(parts, sys)
	}
	if note := strings.TrimSpace(systemNote); note != "" {
		parts = append(parts, "[System Note]\n"+note)
	}
	if strings.TrimSpace(prompt) != "" {
		parts = append(parts, prompt)
	}
	if len(parts) == 0 {
		return prompt
	}
	return strings.Join(parts, "\n\n")
}

func mockInjectGroundTruthHandoff(req core.SpawnRequest, src core.SessionHandle, handoffBrief string) core.SpawnRequest {
	out := req
	if len(req.Env) > 0 {
		out.Env = maps.Clone(req.Env)
	}
	lines := []string{"[ground_truth_handoff]"}
	for _, kv := range [][2]string{
		{"source_agent", src.AgentID},
		{"source_harness", src.Harness},
		{"source_session", src.SessionID},
	} {
		if v := strings.TrimSpace(kv[1]); v != "" {
			lines = append(lines, kv[0]+": "+v)
		}
	}
	block := strings.Join(append(lines, "mode: ground_truth_handoff（干净新会话，不含原会话全量历史）"), "\n")
	if brief := strings.TrimSpace(handoffBrief); brief != "" {
		block += "\n\n" + brief
	}
	switch {
	case strings.TrimSpace(req.InitialPrompt) != "":
		out.InitialPrompt = block + "\n\n" + strings.TrimSpace(req.InitialPrompt)
	case strings.TrimSpace(handoffBrief) != "":
		out.InitialPrompt = block
	case strings.TrimSpace(req.SystemPrompt) != "":
		out.SystemPrompt = strings.TrimSpace(req.SystemPrompt) + "\n\n" + block
	default:
		out.SystemPrompt = block
	}
	return out
}
