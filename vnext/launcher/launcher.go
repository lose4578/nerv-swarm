// Package launcher 实现 100% 纯 Go 标准库（仅依赖 vnext/core）的超薄单回合/原生续聊 CLI 执行器。
// 零常驻空闲进程、零 OS holder、零权限审批代理，仅负责按会话串行拉起、原生 --resume 唤醒、进程组中断与清理。
package launcher

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

var (
	_ core.Runner         = (*Launcher)(nil)
	_ core.SessionResumer = (*Launcher)(nil)
)

const (
	defaultCancelGrace   = 2 * time.Second
	defaultKillGrace     = 500 * time.Millisecond
	maxEventHistoryItems = 128
	eventSubBufSize      = 256
)

// Config 定义 Launcher 初始化配置。
type Config struct {
	StateDir    string                    // 临时工作目录根路径（存放单会话 MCP JSON 与隔离 gemini-dir）
	NodeID      string                    // 本机节点标识（默认 "local-node"）
	ExtraEnv    map[string]string         // 可选全局附加环境变量（单次 SpawnRequest.Env 同名键优先）
	HarnessEnv  map[string]HarnessEnvSpec // 可选按 Harness 隔离的环境变量与代理覆写规则
	CustomSpecs map[string]CustomSpec     // 可选自定义启动器配置（通常来自 launchers.json）
	Binaries    map[string]string         // 可选可执行文件路径覆写（便于单测或定制路径）
}

// Launcher 完整实现 vnext/core.Runner 与 vnext/core.SessionResumer。
type Launcher struct {
	stateDir, nodeID string
	extraEnv         map[string]string
	harnessEnv       map[string]HarnessEnvSpec
	customSpecs      map[string]CustomSpec
	binaries         map[string]string
	codexRlimitCheck func() error

	sessSeq, turnSeq atomic.Uint64
	mu               sync.RWMutex
	sessions         map[string]*managedSession
}

// New 创建纯标准库 Launcher 实例。
func New(cfg Config) (*Launcher, error) {
	stateDir := firstNonEmpty(cfg.StateDir, filepath.Join(os.TempDir(), "nerv-swarm-launcher"))
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 launcher 状态目录失败 %s: %w", stateDir, err)
	}
	bins := make(map[string]string, len(cfg.Binaries))
	for k, v := range cfg.Binaries {
		if nk := normalizeHarnessName(k); nk != "" && strings.TrimSpace(v) != "" {
			bins[nk] = strings.TrimSpace(v)
		}
	}
	return &Launcher{
		stateDir: stateDir, nodeID: firstNonEmpty(cfg.NodeID, "local-node"),
		extraEnv: maps.Clone(cfg.ExtraEnv), harnessEnv: cloneHarnessEnvMap(cfg.HarnessEnv),
		customSpecs: cloneCustomSpecs(cfg.CustomSpecs), binaries: bins,
		codexRlimitCheck: CheckAddressSpaceLimit, sessions: make(map[string]*managedSession),
	}, nil
}

// SupportsNativeFork 诚实报告仅 claude 与 codex 支持原生会话分叉。
func (l *Launcher) SupportsNativeFork(harness string) bool { return SupportsNativeFork(harness) }

// Harnesses 并发探测内置 6 套与已注册自定义启动器的可用性与能力（按名称字典序）。
func (l *Launcher) Harnesses(ctx context.Context) ([]core.HarnessCapability, error) {
	names := append([]string(nil), builtinHarnesses...)
	for h := range l.customSpecs {
		if !slices.Contains(names, h) {
			names = append(names, h)
		}
	}
	slices.Sort(names)

	out := make([]core.HarnessCapability, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func(idx int, h string) {
			defer wg.Done()
			bin, cs := l.resolveBinary(h), l.customSpecs[h]
			env := buildProcessEnv(nil, l.extraEnv, cs.Env, nil, l.harnessEnv[h], nil)
			if h == "antigravity" {
				env = stripAntigravityEnv(env)
			}
			_, ver, installed := detectBinaryVersion(ctx, bin, env, cs.ProbeArgs...)
			item := core.HarnessCapability{Name: h, Available: installed, Binary: bin, Version: ver, NativeFork: l.SupportsNativeFork(h)}
			if !installed {
				item.UnavailableReason = fmt.Sprintf("CLI %s 未安装或不可执行", bin)
			} else if h == "codex" && l.codexRlimitCheck != nil {
				if err := l.codexRlimitCheck(); err != nil {
					item.Available, item.UnavailableReason = false, strings.TrimSpace(err.Error())
				}
			}
			out[idx] = item
		}(i, name)
	}
	wg.Wait()
	return out, nil
}

// Spawn 校验驱动并登记受管会话；若提供 InitialPrompt 则立刻异步拉起首回合。
func (l *Launcher) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	return l.createSession(ctx, req, "", "", "")
}

// Fork 同驱动且支持原生分叉且源 SessionID 非空时走原生 fork；否则诚实注入 HandoffBrief 走干净 Spawn。
func (l *Launcher) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	spawnReq := req.Spawn
	target, source := normalizeHarnessName(spawnReq.Harness), normalizeHarnessName(req.Source.Harness)
	if target == "" {
		target, spawnReq.Harness = source, source
	}
	if target == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: fork 目标 harness 不能为空", core.ErrInvalidArgument)
	}
	sourceSID := strings.TrimSpace(req.Source.SessionID)
	if srcSess, err := l.lookupSession(req.Source.AgentID); err == nil {
		if liveSID := srcSess.handleSnapshot().SessionID; liveSID != "" {
			sourceSID = liveSID
		}
	}
	if source != "" && source == target && l.SupportsNativeFork(target) && sourceSID != "" {
		return l.createSession(ctx, spawnReq, "", sourceSID, core.ForkModeNativeSession)
	}
	return l.createSession(ctx, injectGroundTruthHandoff(spawnReq, req.Source, req.HandoffBrief), "", "", core.ForkModeGroundTruthHandoff)
}

// Resume 用持久化原生 SessionID 重新登记会话，下一条 SendTurn 自动以原生 --resume 唤醒。
func (l *Launcher) Resume(ctx context.Context, req core.ResumeRequest) (core.SessionHandle, error) {
	if strings.TrimSpace(req.NativeSessionID) == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: native_session_id 不能为空", core.ErrInvalidArgument)
	}
	return l.createSession(ctx, req.Spawn, req.NativeSessionID, "", "")
}

// Reattach 轻量化 launcher 不使用常驻 OS holder，明确返回 core.ErrUnsupported。
func (l *Launcher) Reattach(_ context.Context, _ core.ReattachRequest) (core.SessionHandle, error) {
	return core.SessionHandle{}, fmt.Errorf("%w: 轻量化 launcher 不使用 holder 重附着", core.ErrUnsupported)
}

// SendTurn 按会话串行入队并异步执行下一回合，自动携带首回合获取的原生 session_id 续聊。
func (l *Launcher) SendTurn(_ context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.SystemNote) == "" {
		return "", fmt.Errorf("%w: 回合提示词 prompt 不能为空", core.ErrInvalidArgument)
	}
	sess, err := l.lookupSession(handle.AgentID)
	if err != nil {
		return "", err
	}
	return sess.enqueueTurn(fmt.Sprintf("turn-%d", l.turnSeq.Add(1)), req.SystemNote, req.Prompt)
}

// CancelTurn 中断当前在途回合进程组（SIGINT，2s 后兜底 SIGKILL）。
func (l *Launcher) CancelTurn(ctx context.Context, handle core.SessionHandle, turnID string) error {
	sess, err := l.lookupSession(handle.AgentID)
	if err != nil {
		return err
	}
	return sess.cancelTurn(ctx, strings.TrimSpace(turnID))
}

// Kill 终止当前在途进程组、清理该会话临时目录、广播 RunnerEventExited 并摘除会话。
func (l *Launcher) Kill(ctx context.Context, handle core.SessionHandle) error {
	id := strings.TrimSpace(handle.AgentID)
	if id == "" {
		return fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	l.mu.Lock()
	sess, ok := l.sessions[id]
	delete(l.sessions, id)
	l.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, id)
	}
	sess.kill(ctx)
	return nil
}

// Events 订阅指定受管会话的标准化旁路事件流（支持多订阅者扇出与历史回放）。
func (l *Launcher) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	sess, err := l.lookupSession(handle.AgentID)
	if err != nil {
		return nil, err
	}
	return sess.subscribe(ctx), nil
}

// SessionHandle 返回指定受管会话的最新句柄（包含首回合捕获后的真实原生 SessionID）。
func (l *Launcher) SessionHandle(agentID string) (core.SessionHandle, error) {
	sess, err := l.lookupSession(agentID)
	if err != nil {
		return core.SessionHandle{}, err
	}
	return sess.handleSnapshot(), nil
}

// SessionModel 返回指定受管会话已知的客观模型名（未知返回空串）。
func (l *Launcher) SessionModel(agentID string) string {
	sess, err := l.lookupSession(agentID)
	if err != nil {
		return ""
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.model
}

// Close 终止所有存活受管会话并清理临时目录。
func (l *Launcher) Close(ctx context.Context) error {
	l.mu.RLock()
	handles := make([]core.SessionHandle, 0, len(l.sessions))
	for _, sess := range l.sessions {
		handles = append(handles, sess.handleSnapshot())
	}
	l.mu.RUnlock()
	var errs []error
	for _, h := range handles {
		if err := l.Kill(ctx, h); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (l *Launcher) createSession(ctx context.Context, req core.SpawnRequest, presetSID, forkSrc string, forkMode core.ForkMode) (core.SessionHandle, error) {
	if err := ctx.Err(); err != nil {
		return core.SessionHandle{}, err
	}
	harness := normalizeHarnessName(req.Harness)
	if harness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: harness 不能为空", core.ErrInvalidArgument)
	}
	if _, isCustom := l.customSpecs[harness]; !isCustom && !slices.Contains(builtinHarnesses, harness) {
		return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, req.Harness)
	}
	agentID := firstNonEmpty(req.AgentID, req.AgentName)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	if harness == "codex" && l.codexRlimitCheck != nil {
		if err := l.codexRlimitCheck(); err != nil {
			return core.SessionHandle{}, err
		}
	}
	tempDir := filepath.Join(l.stateDir, fmt.Sprintf("sess-%s-%d", sanitizePathSeg(agentID), l.sessSeq.Add(1)))
	if err := os.MkdirAll(tempDir, 0o700); err != nil {
		return core.SessionHandle{}, fmt.Errorf("创建会话临时目录失败: %w", err)
	}

	reqCopy := req
	reqCopy.AgentID, reqCopy.Harness = agentID, harness
	reqCopy.AgentName, reqCopy.SwarmID = strings.TrimSpace(req.AgentName), strings.TrimSpace(req.SwarmID)
	reqCopy.WorkDir, reqCopy.MCPEndpointURL, reqCopy.Effort = strings.TrimSpace(req.WorkDir), strings.TrimSpace(req.MCPEndpointURL), strings.TrimSpace(req.Effort)
	reqCopy.Env = maps.Clone(req.Env)

	sessCtx, sessCancel := context.WithCancel(context.Background())
	sess := &managedSession{
		launcher: l, req: reqCopy, tempDir: tempDir, forkMode: forkMode,
		sessionID: strings.TrimSpace(presetSID), pendingForkSourceID: strings.TrimSpace(forkSrc),
		model: strings.TrimSpace(req.Model), pendingSystemPrompt: strings.TrimSpace(req.SystemPrompt),
		sessCtx: sessCtx, sessCancel: sessCancel,
		wakeCh: make(chan struct{}, 1), loopDone: make(chan struct{}),
		evClosedCh: make(chan struct{}), subs: make(map[chan core.RunnerEvent]struct{}),
	}
	l.mu.Lock()
	if _, exists := l.sessions[agentID]; exists {
		l.mu.Unlock()
		sessCancel()
		_ = os.RemoveAll(tempDir)
		return core.SessionHandle{}, fmt.Errorf("%w: 会话 %q 已存在", core.ErrAlreadyExists, agentID)
	}
	l.sessions[agentID] = sess
	l.mu.Unlock()

	go sess.turnLoop()
	if strings.TrimSpace(req.InitialPrompt) != "" {
		if _, err := sess.enqueueTurn(fmt.Sprintf("turn-%d", l.turnSeq.Add(1)), "", req.InitialPrompt); err != nil {
			_ = l.Kill(context.Background(), sess.handleSnapshot())
			return core.SessionHandle{}, err
		}
	}
	return sess.handleSnapshot(), nil
}

func (l *Launcher) resolveBinary(harness string) string {
	if b := l.binaries[harness]; b != "" {
		return b
	}
	if cs, ok := l.customSpecs[harness]; ok && cs.Command != "" {
		return cs.Command
	}
	return defaultBinaryForHarness(harness)
}

func (l *Launcher) lookupSession(agentID string) (*managedSession, error) {
	id := strings.TrimSpace(agentID)
	if id == "" {
		return nil, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	l.mu.RLock()
	sess, ok := l.sessions[id]
	l.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: 会话 %q 不存在", core.ErrNotFound, id)
	}
	return sess, nil
}

// ---------------- 单会话串行状态机与事件扇出 ----------------

type queuedTurn struct{ id, prompt string }
type runningProc struct {
	pid  int
	done <-chan struct{}
}

type managedSession struct {
	launcher                                                   *Launcher
	req                                                        core.SpawnRequest
	tempDir                                                    string
	forkMode                                                   core.ForkMode
	sessCtx                                                    context.Context
	sessCancel                                                 context.CancelFunc
	wakeCh, loopDone, evClosedCh                               chan struct{}
	mu                                                         sync.Mutex
	killed, activeTurnCancelled                                bool
	sessionID, pendingForkSourceID, model, pendingSystemPrompt string
	queue                                                      []queuedTurn
	activeTurnID, lastTurnID                                   string
	activeTurnCancel                                           context.CancelFunc
	activeProc                                                 *runningProc
	evMu                                                       sync.Mutex
	evDone                                                     bool
	history                                                    []core.RunnerEvent
	subs                                                       map[chan core.RunnerEvent]struct{}
}

func (s *managedSession) handleSnapshot() core.SessionHandle {
	s.mu.Lock()
	defer s.mu.Unlock()
	return core.SessionHandle{AgentID: s.req.AgentID, NodeID: s.launcher.nodeID, Harness: s.req.Harness, SessionID: s.sessionID, ForkMode: s.forkMode}
}

func (s *managedSession) setSessionID(sid string) {
	if t := strings.TrimSpace(sid); t != "" {
		s.mu.Lock()
		s.sessionID = t
		s.mu.Unlock()
	}
}

func (s *managedSession) setObservedModel(m string) {
	if t := strings.TrimSpace(m); t != "" {
		s.mu.Lock()
		if s.model == "" {
			s.model = t
		}
		s.mu.Unlock()
	}
}

func (s *managedSession) emitDelta(turnID, text string) {
	if text != "" {
		s.emitKind(core.RunnerEventOutputDelta, turnID, text, "", false)
	}
}

func (s *managedSession) emitToolCall(turnID, toolName, toolArgs, errStr string) {
	name := strings.TrimSpace(toolName)
	if name == "" {
		return
	}
	s.emitEvent(core.RunnerEvent{
		Kind:       core.RunnerEventToolCall,
		AgentID:    s.req.AgentID,
		Harness:    s.req.Harness,
		TurnID:     turnID,
		ToolName:   name,
		ToolArgs:   strings.TrimSpace(toolArgs),
		Error:      strings.TrimSpace(errStr),
		ObservedAt: time.Now(),
	}, false)
}

func (s *managedSession) emitUsage(turnID string, ev core.RunnerEvent) {
	ev.Kind, ev.AgentID, ev.Harness, ev.TurnID = core.RunnerEventUsage, s.req.AgentID, s.req.Harness, turnID
	if ev.ObservedAt.IsZero() {
		ev.ObservedAt = time.Now()
	}
	s.emitEvent(ev, false)
}

func (s *managedSession) emitKind(kind core.RunnerEventKind, turnID, text, errStr string, closeSubs bool) {
	s.emitEvent(core.RunnerEvent{
		Kind: kind, AgentID: s.req.AgentID, Harness: s.req.Harness,
		TurnID: turnID, Text: text, Error: errStr, ObservedAt: time.Now(),
	}, closeSubs)
}

func (s *managedSession) bindProc(pid int, done <-chan struct{}) func() {
	proc := &runningProc{pid: pid, done: done}
	s.mu.Lock()
	s.activeProc = proc
	killed, cancelled := s.killed, s.activeTurnCancelled
	s.mu.Unlock()
	if killed {
		go terminateProcessGroup(context.Background(), pid, done, defaultKillGrace)
	} else if cancelled {
		go interruptProcessGroup(context.Background(), pid, done, defaultCancelGrace)
	}
	return func() {
		s.mu.Lock()
		if s.activeProc == proc {
			s.activeProc = nil
		}
		s.mu.Unlock()
	}
}

func (s *managedSession) enqueueTurn(turnID, systemNote, prompt string) (string, error) {
	s.mu.Lock()
	if s.killed {
		s.mu.Unlock()
		return "", fmt.Errorf("%w: 会话 %q 已终止", core.ErrNotFound, s.req.AgentID)
	}
	sys := s.pendingSystemPrompt
	s.pendingSystemPrompt = ""
	s.queue = append(s.queue, queuedTurn{id: turnID, prompt: composeTurnPayload(sys, systemNote, prompt)})
	s.lastTurnID = turnID
	s.mu.Unlock()
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
	return turnID, nil
}

func (s *managedSession) cancelTurn(ctx context.Context, targetTurnID string) error {
	s.mu.Lock()
	if s.killed {
		s.mu.Unlock()
		return fmt.Errorf("%w: 会话 %q 已终止", core.ErrNotFound, s.req.AgentID)
	}
	tid := firstNonEmpty(targetTurnID, s.activeTurnID, s.lastTurnID)
	if tid == "" {
		s.mu.Unlock()
		return fmt.Errorf("%w: 当前无在途或待执行回合", core.ErrInvalidArgument)
	}
	for i, q := range s.queue {
		if q.id == tid {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			s.mu.Unlock()
			s.emitKind(core.RunnerEventTurnFailed, tid, "", "aborted: 回合已取消", false)
			return nil
		}
	}
	if s.activeTurnID != tid {
		s.mu.Unlock()
		return nil
	}
	s.activeTurnCancelled = true
	cancelFn, proc := s.activeTurnCancel, s.activeProc
	s.mu.Unlock()
	if cancelFn != nil {
		cancelFn()
	}
	if proc != nil {
		interruptProcessGroup(ctx, proc.pid, proc.done, defaultCancelGrace)
	}
	return nil
}

func (s *managedSession) kill(ctx context.Context) {
	s.mu.Lock()
	if s.killed {
		s.mu.Unlock()
		return
	}
	s.killed, s.queue, s.activeTurnCancelled = true, nil, true
	turnCancel, proc := s.activeTurnCancel, s.activeProc
	s.mu.Unlock()
	if turnCancel != nil {
		turnCancel()
	}
	s.sessCancel()
	if proc != nil {
		terminateProcessGroup(ctx, proc.pid, proc.done, defaultKillGrace)
	}
	select {
	case <-s.loopDone:
	case <-ctx.Done():
		s.mu.Lock()
		p := s.activeProc
		s.mu.Unlock()
		if p != nil {
			terminateProcessGroup(context.Background(), p.pid, p.done, 0)
		}
		select {
		case <-s.loopDone:
		case <-time.After(2 * time.Second):
		}
	}
	_ = os.RemoveAll(s.tempDir)
	s.emitKind(core.RunnerEventExited, "", "", "", true)
}

func (s *managedSession) turnLoop() {
	defer close(s.loopDone)
	for {
		s.mu.Lock()
		if s.killed {
			s.mu.Unlock()
			return
		}
		if len(s.queue) == 0 {
			s.mu.Unlock()
			select {
			case <-s.sessCtx.Done():
				return
			case <-s.wakeCh:
				continue
			}
		}
		turn := s.queue[0]
		s.queue = s.queue[1:]
		turnCtx, turnCancel := context.WithCancel(s.sessCtx)
		s.activeTurnID, s.activeTurnCancel, s.activeTurnCancelled = turn.id, turnCancel, false
		sid, forkSrc, model := s.sessionID, s.pendingForkSourceID, s.model
		s.pendingForkSourceID = ""
		s.mu.Unlock()

		s.emitKind(core.RunnerEventTurnStarted, turn.id, "", "", false)
		err := s.executeTurn(turnCtx, turn, sid, forkSrc, model)
		turnCancel()

		s.mu.Lock()
		wasKilled, wasCancelled := s.killed, s.activeTurnCancelled
		s.activeTurnID, s.activeTurnCancel, s.activeTurnCancelled, s.activeProc = "", nil, false, nil
		s.mu.Unlock()
		if wasKilled {
			return
		}
		if err != nil || wasCancelled {
			msg := "aborted: 回合已取消"
			if err != nil {
				msg = strings.TrimSpace(err.Error())
				if wasCancelled && !strings.Contains(strings.ToLower(msg), "aborted") {
					msg = "aborted: " + msg
				}
			}
			s.emitKind(core.RunnerEventTurnFailed, turn.id, "", msg, false)
			continue
		}
		s.emitKind(core.RunnerEventTurnDone, turn.id, "", "", false)
	}
}

func (s *managedSession) executeTurn(ctx context.Context, turn queuedTurn, sessionID, forkFromSession, model string) error {
	metaEnv := map[string]string{"NERV_AGENT_ID": s.req.AgentID}
	if s.req.SwarmID != "" {
		metaEnv["NERV_SWARM_ID"] = s.req.SwarmID
	}
	if s.req.AgentName != "" {
		metaEnv["NERV_AGENT_NAME"] = s.req.AgentName
	}
	if s.req.Role != "" {
		metaEnv["NERV_AGENT_ROLE"] = string(s.req.Role)
	}
	customSpec, isCustom := s.launcher.customSpecs[s.req.Harness]
	in := turnExecInput{
		turnID: turn.id, prompt: turn.prompt, sessionID: sessionID, forkFromSession: forkFromSession,
		binary: s.launcher.resolveBinary(s.req.Harness), workDir: s.req.WorkDir, mcpURL: s.req.MCPEndpointURL,
		model: model, effort: s.req.Effort, agentName: s.req.AgentName, swarmID: s.req.SwarmID, tempDir: s.tempDir,
		env: buildProcessEnv(nil, s.launcher.extraEnv, customSpec.Env, metaEnv, s.launcher.harnessEnv[s.req.Harness], s.req.Env),
	}
	if isCustom {
		return runCustomTurn(ctx, s, customSpec, in)
	}
	switch s.req.Harness {
	case "claude":
		return runClaudeTurn(ctx, s, in)
	case "codex":
		return runCodexTurn(ctx, s, in, s.launcher.codexRlimitCheck)
	case "antigravity":
		return runAntigravityTurn(ctx, s, in)
	case "opencode":
		return runOpenCodeTurn(ctx, s, in)
	case "pi", "dsh":
		return runSimpleCLITurn(ctx, s, s.req.Harness, in)
	default:
		return fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, s.req.Harness)
	}
}

func (s *managedSession) emitEvent(ev core.RunnerEvent, closeSubs bool) {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	if s.evDone {
		return
	}
	if len(s.history) >= maxEventHistoryItems {
		copy(s.history, s.history[1:])
		s.history[len(s.history)-1] = ev
	} else {
		s.history = append(s.history, ev)
	}
	for ch := range s.subs {
		select {
		case ch <- ev:
		default:
			if closeSubs {
				select {
				case <-ch:
				default:
				}
				select {
				case ch <- ev:
				default:
				}
			}
		}
		if closeSubs {
			close(ch)
			delete(s.subs, ch)
		}
	}
	if closeSubs {
		s.evDone = true
		close(s.evClosedCh)
	}
}

func (s *managedSession) subscribe(ctx context.Context) <-chan core.RunnerEvent {
	ch := make(chan core.RunnerEvent, eventSubBufSize)
	s.evMu.Lock()
	for _, ev := range s.history {
		ch <- ev
	}
	if s.evDone {
		close(ch)
		s.evMu.Unlock()
		return ch
	}
	s.subs[ch] = struct{}{}
	s.evMu.Unlock()
	go func() {
		select {
		case <-ctx.Done():
			s.evMu.Lock()
			if _, ok := s.subs[ch]; ok {
				delete(s.subs, ch)
				close(ch)
			}
			s.evMu.Unlock()
		case <-s.evClosedCh:
		}
	}()
	return ch
}

// ---------------- 公共辅助函数 ----------------

func injectGroundTruthHandoff(req core.SpawnRequest, src core.SessionHandle, handoffBrief string) core.SpawnRequest {
	out := req
	out.Env = maps.Clone(req.Env)
	lines := []string{"[ground_truth_handoff]"}
	for _, kv := range [][2]string{{"source_agent", src.AgentID}, {"source_harness", src.Harness}, {"source_session", src.SessionID}} {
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

func composeTurnPayload(systemPrompt, systemNote, prompt string) string {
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

func normalizeHarnessName(raw string) string { return strings.ToLower(strings.TrimSpace(raw)) }

func sanitizePathSeg(raw string) string {
	return firstNonEmpty(strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, strings.TrimSpace(raw)), "agent")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
