package driverbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/acp"
	"github.com/lose4578/nerv-swarm/internal/drivers/antigravity"
	"github.com/lose4578/nerv-swarm/internal/drivers/claude"
	"github.com/lose4578/nerv-swarm/internal/drivers/codex"
	"github.com/lose4578/nerv-swarm/internal/drivers/dsh"
	"github.com/lose4578/nerv-swarm/internal/drivers/opencode"
	"github.com/lose4578/nerv-swarm/internal/drivers/pi"
	"github.com/lose4578/nerv-swarm/internal/drivers/sdk"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

var (
	_ core.Runner          = (*BridgeRunner)(nil)
	_ core.SessionResumer  = (*BridgeRunner)(nil)
	_ core.SessionDetacher = (*BridgeRunner)(nil)
)

// knownHarnesses 按字典序列出全仓 8 套原生异构 Harness 驱动名。
var knownHarnesses = []string{
	"acp",
	"antigravity",
	"claude",
	"codex",
	"dsh",
	"opencode",
	"pi",
	"sdk",
}

// KnownHarnesses 返回全仓支持注册的 8 套异构 Harness 名称副本（按字典序）。
func KnownHarnesses() []string {
	return append([]string(nil), knownHarnesses...)
}

// SupportsNativeFork 诚实报告指定驱动是否实测支持原生会话分叉。
// 仅 claude（--resume + --fork-session）与 opencode（POST /session/{id}/fork）返回 true，其余一律返回 false。
func SupportsNativeFork(harness string) bool {
	switch normalizeHarnessName(harness) {
	case "claude", "opencode":
		return true
	default:
		return false
	}
}

// Config 定义 BridgeRunner 初始化配置（仅含纯标准库字段，不暴露任何旧 SPI 或 protobuf 类型）。
type Config struct {
	StateDir     string                    // 驱动状态与 nerv-holder UDS 根目录（为空时默认系统临时目录子目录）
	OwnerID      string                    // 归属 OwnerID（为空时默认 core.DefaultOwnerID）
	NodeID       string                    // 本机节点标识（为空时默认 "local-node"）
	HolderBinary string                    // 可选 nerv-holder 二进制路径（为空时自动按环境变量与当前进程解析）
	SDKBinary    string                    // 可选 sdk 驱动默认 Worker 二进制路径
	SDKArgs      []string                  // 可选 sdk 驱动默认 Worker 启动参数
	ProbeModels  bool                      // 是否在 Harnesses() 中同步探测可用模型列表（默认 false）
	ExtraEnv     map[string]string         // 可选全局附加环境变量（单次 SpawnRequest.Env 同名键优先）
	HarnessEnv   map[string]HarnessEnvSpec // 可选按 Harness 隔离的环境变量与代理覆写规则
}

type nativeSessionIDProvider interface {
	NativeSessionID(instanceID string) string
}

type managedSession struct {
	agentID   string
	harness   string
	driver    spi.HarnessDriver
	spiHandle spi.Handle
	readOnly  bool
	forkMode  core.ForkMode

	mu                  sync.Mutex
	sessionID           string
	pendingSystemPrompt string
	lastTurnID          string
	handledPerms        map[string]struct{}

	exited   atomic.Bool
	detached atomic.Bool
	bgCtx    context.Context
	bgCancel context.CancelFunc

	killOnce sync.Once
	killedCh chan struct{}
}

func (s *managedSession) getSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionID
}

func (s *managedSession) setSessionID(id string) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return
	}
	s.mu.Lock()
	s.sessionID = trimmed
	s.mu.Unlock()
}

func (s *managedSession) needsSessionIDSync() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionID == "" || s.sessionID == s.spiHandle.InstanceID
}

func (s *managedSession) tryClaimPermission(reqKey *nervv1.RequestKey) bool {
	if reqKey == nil {
		return false
	}
	key := fmt.Sprintf("%s#%d", reqKey.GetNativeRequestId(), reqKey.GetRequestGeneration())
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handledPerms == nil {
		s.handledPerms = make(map[string]struct{})
	}
	if _, exists := s.handledPerms[key]; exists {
		return false
	}
	s.handledPerms[key] = struct{}{}
	return true
}

func (s *managedSession) takeSystemPrompt() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pendingSystemPrompt
	s.pendingSystemPrompt = ""
	return p
}

func (s *managedSession) setLastTurnID(id string) {
	s.mu.Lock()
	s.lastTurnID = id
	s.mu.Unlock()
}

func (s *managedSession) getLastTurnID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastTurnID
}

func (s *managedSession) markKilled() {
	s.killOnce.Do(func() {
		close(s.killedCh)
		if s.bgCancel != nil {
			s.bgCancel()
		}
	})
}

// BridgeRunner 零修改封装现仓 8 套异构 HarnessDriver，对外完整实现 vnext/core.Runner。
type BridgeRunner struct {
	ownerID          string
	nodeID           string
	probeModels      bool
	sdkBinary        string
	holderBinary     string
	extraEnv         map[string]string
	harnessEnv       map[string]HarnessEnvSpec
	codexRlimitCheck func() error

	registry  spi.DriverRegistry
	bootNonce int64
	opSeq     atomic.Uint64

	mu        sync.RWMutex
	sessions  map[string]*managedSession
	spawning  map[string]struct{}
	runEpochs map[string]uint64
}

// NewBridgeRunner 构造并注册全仓 8 套原生异构驱动（codex/claude/opencode/acp/antigravity/pi/dsh/sdk）。
func NewBridgeRunner(cfg Config) (*BridgeRunner, error) {
	ownerID := strings.TrimSpace(cfg.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = "local-node"
	}
	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir == "" {
		stateDir = filepath.Join(os.TempDir(), "nerv-swarm-drivers")
	}
	driverRoot := filepath.Join(stateDir, "drivers")
	if err := os.MkdirAll(driverRoot, 0o700); err != nil {
		return nil, fmt.Errorf("创建驱动状态目录失败 %s: %w", driverRoot, err)
	}
	holderBin := resolveHolderBinary(cfg.HolderBinary)

	sdkOpts := []sdk.Option{
		sdk.WithStateRootDir(filepath.Join(driverRoot, "sdk")),
		sdk.WithOwnerNode(ownerID, nodeID),
		sdk.WithHolderBinary(holderBin),
	}
	if strings.TrimSpace(cfg.SDKBinary) != "" {
		sdkOpts = append(sdkOpts, sdk.WithDefaultCommand(strings.TrimSpace(cfg.SDKBinary), cfg.SDKArgs...))
	}

	reg := shared.NewRegistry()
	entries := []struct {
		name   string
		driver spi.HarnessDriver
	}{
		{"sdk", sdk.New(sdkOpts...)},
		{"codex", codex.New(codex.WithStateRootDir(filepath.Join(driverRoot, "codex")), codex.WithOwnerNode(ownerID, nodeID), codex.WithHolderBinary(holderBin))},
		{"opencode", opencode.New(opencode.WithStateRootDir(filepath.Join(driverRoot, "opencode")), opencode.WithOwnerNode(ownerID, nodeID))},
		{"acp", acp.New(acp.WithStateRootDir(filepath.Join(driverRoot, "acp")), acp.WithOwnerID(ownerID), acp.WithNodeID(nodeID), acp.WithHolderBinary(holderBin))},
		{"claude", claude.New(claude.WithStateRootDir(filepath.Join(driverRoot, "claude")), claude.WithOwnerNode(ownerID, nodeID), claude.WithHolderBinary(holderBin))},
		{"antigravity", antigravity.New(antigravity.WithStateRootDir(filepath.Join(driverRoot, "antigravity")), antigravity.WithOwnerID(ownerID), antigravity.WithNodeID(nodeID), antigravity.WithHolderBinary(holderBin))},
		{"pi", pi.New(pi.WithStateRootDir(filepath.Join(driverRoot, "pi")), pi.WithOwnerID(ownerID), pi.WithNodeID(nodeID), pi.WithHolderBinary(holderBin))},
		{"dsh", dsh.New(dsh.WithStateRootDir(filepath.Join(driverRoot, "dsh")), dsh.WithOwnerID(ownerID), dsh.WithNodeID(nodeID), dsh.WithHolderBinary(holderBin))},
	}
	for _, e := range entries {
		if err := reg.Register(e.name, e.driver); err != nil {
			return nil, fmt.Errorf("注册驱动 %s 失败: %w", e.name, err)
		}
	}

	cfg.OwnerID = ownerID
	cfg.NodeID = nodeID
	cfg.HolderBinary = holderBin
	return newBridgeRunnerWithRegistry(cfg, reg), nil
}

// newBridgeRunnerWithRegistry 供包内测试注入自定义驱动注册表，不对外暴露任何 spi 类型。
func newBridgeRunnerWithRegistry(cfg Config, reg spi.DriverRegistry) *BridgeRunner {
	ownerID := strings.TrimSpace(cfg.OwnerID)
	if ownerID == "" {
		ownerID = core.DefaultOwnerID
	}
	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = "local-node"
	}
	var envCopy map[string]string
	if len(cfg.ExtraEnv) > 0 {
		envCopy = maps.Clone(cfg.ExtraEnv)
	}
	return &BridgeRunner{
		ownerID:          ownerID,
		nodeID:           nodeID,
		probeModels:      cfg.ProbeModels,
		sdkBinary:        strings.TrimSpace(cfg.SDKBinary),
		holderBinary:     strings.TrimSpace(cfg.HolderBinary),
		extraEnv:         envCopy,
		harnessEnv:       cloneHarnessEnvMap(cfg.HarnessEnv),
		codexRlimitCheck: codex.CheckAddressSpaceLimit,
		registry:         reg,
		bootNonce:        time.Now().UnixNano(),
		sessions:         make(map[string]*managedSession),
		spawning:         make(map[string]struct{}),
		runEpochs:        make(map[string]uint64),
	}
}

func (b *BridgeRunner) reserveAgentSlot(agentID string) (uint64, func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.sessions[agentID]; exists {
		return 0, nil, fmt.Errorf("%w: 会话 %q 已存在", core.ErrAlreadyExists, agentID)
	}
	if _, busy := b.spawning[agentID]; busy {
		return 0, nil, fmt.Errorf("%w: 会话 %q 正在启动中", core.ErrAlreadyExists, agentID)
	}
	b.spawning[agentID] = struct{}{}
	runEpoch := b.runEpochs[agentID] + 1
	b.runEpochs[agentID] = runEpoch
	release := func() {
		b.mu.Lock()
		delete(b.spawning, agentID)
		b.mu.Unlock()
	}
	return runEpoch, release, nil
}

// SupportsNativeFork 诚实声明仅 claude 与 opencode 原生支持会话分叉。
func (b *BridgeRunner) SupportsNativeFork(harness string) bool {
	return SupportsNativeFork(harness)
}

// Spawn 启动受管异构 Harness 会话；若提供 InitialPrompt 则立刻投递首回合。
func (b *BridgeRunner) Spawn(ctx context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	harness := normalizeHarnessName(req.Harness)
	if harness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: harness 不能为空", core.ErrInvalidArgument)
	}
	drv, ok := b.registry.Get(harness)
	if !ok {
		return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, req.Harness)
	}
	agentID := resolveAgentID(req)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}

	runEpoch, releaseSlot, err := b.reserveAgentSlot(agentID)
	if err != nil {
		return core.SessionHandle{}, err
	}
	defer releaseSlot()

	spec := b.buildSpawnSpec(req, agentID, runEpoch, nil)
	opKey := b.newOpKey("spawn", agentID)
	spiHandle, opRes, err := drv.Spawn(ctx, opKey, spec)
	if err := opResultError("Spawn", opRes, err); err != nil {
		return core.SessionHandle{}, err
	}

	return b.registerAndKickoffSession(ctx, req, agentID, harness, drv, spiHandle, opRes, "")
}

// Fork 仅在同驱动且支持原生 Fork（claude/opencode）且源 SessionID 非空时走驱动原生 Fork 并返回 ForkModeNativeSession；
// 否则或跨驱动时，诚实返回 ForkModeGroundTruthHandoff 并通过 Spawn 注入地面真相上下文交接包。
func (b *BridgeRunner) Fork(ctx context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	spawnReq := req.Spawn
	targetHarness := normalizeHarnessName(spawnReq.Harness)
	sourceHarness := normalizeHarnessName(req.Source.Harness)
	if targetHarness == "" {
		targetHarness = sourceHarness
		spawnReq.Harness = targetHarness
	}
	if targetHarness == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: fork 目标 harness 不能为空", core.ErrInvalidArgument)
	}
	agentID := resolveAgentID(spawnReq)
	if agentID == "" {
		return core.SessionHandle{}, fmt.Errorf("%w: fork 目标 agent_id 不能为空", core.ErrInvalidArgument)
	}

	sourceSessionID := strings.TrimSpace(req.Source.SessionID)
	if srcAgentID := strings.TrimSpace(req.Source.AgentID); srcAgentID != "" {
		if srcSess, err := b.lookupSession(srcAgentID); err == nil {
			if latest := b.syncSessionID(srcSess); latest != "" &&
				(sourceSessionID == "" || sourceSessionID == srcAgentID || sourceSessionID == srcSess.spiHandle.InstanceID || latest != srcSess.spiHandle.InstanceID) {
				sourceSessionID = latest
			}
		}
	}
	canNativeFork := sourceHarness != "" &&
		sourceHarness == targetHarness &&
		b.SupportsNativeFork(targetHarness) &&
		sourceSessionID != ""

	if canNativeFork {
		drv, ok := b.registry.Get(targetHarness)
		if !ok {
			return core.SessionHandle{}, fmt.Errorf("%w: 未注册驱动 %q", core.ErrUnsupported, targetHarness)
		}

		runEpoch, releaseSlot, err := b.reserveAgentSlot(agentID)
		if err != nil {
			return core.SessionHandle{}, err
		}
		defer releaseSlot()

		var extra map[string]string
		if targetHarness == "opencode" {
			extra = map[string]string{"NERV_OPENCODE_SOURCE_SESSION_ID": sourceSessionID}
		}
		spec := b.buildSpawnSpec(spawnReq, agentID, runEpoch, extra)
		handoff := &nervv1.HandoffSnapshot{
			SchemaVersion: "v1",
			HandoffId:     b.nextID("handoff"),
			SourceAgentId: sourceSessionID,
			Role:          string(spawnReq.Role),
			Harness:       targetHarness,
			Model:         spec.Model,
			NodeId:        b.nodeID,
			OptionalNotes: strings.TrimSpace(req.HandoffBrief),
		}
		opKey := b.newOpKey("fork", agentID)
		spiHandle, opRes, err := drv.ForkFromHandoff(ctx, opKey, spi.HandoffSpawnSpec{
			Spawn:   spec,
			Handoff: handoff,
		})
		if err := opResultError("Fork", opRes, err); err != nil {
			return core.SessionHandle{}, err
		}
		return b.registerAndKickoffSession(ctx, spawnReq, agentID, targetHarness, drv, spiHandle, opRes, core.ForkModeNativeSession)
	}

	// 诚实退化：跨驱动、非原生 Fork 驱动或缺少源 SessionID 时，以干净 Spawn 注入地面真相上下文交接包。
	degradedReq := injectGroundTruthHandoff(spawnReq, req.Source, req.HandoffBrief)
	handle, err := b.Spawn(ctx, degradedReq)
	if err != nil {
		return core.SessionHandle{}, err
	}
	handle.ForkMode = core.ForkModeGroundTruthHandoff
	return handle, nil
}

// SendTurn 向受管会话发送单个回合，返回底层驱动分配的 turnID。
func (b *BridgeRunner) SendTurn(ctx context.Context, handle core.SessionHandle, req core.TurnRequest) (string, error) {
	if strings.TrimSpace(req.Prompt) == "" && strings.TrimSpace(req.SystemNote) == "" {
		return "", fmt.Errorf("%w: 回合提示词 prompt 不能为空", core.ErrInvalidArgument)
	}
	sess, err := b.lookupSession(handle.AgentID)
	if err != nil {
		return "", err
	}
	payload := composeTurnPayload(sess.takeSystemPrompt(), req.SystemNote, req.Prompt)
	return b.submitTurnLockedFree(ctx, sess, payload)
}

// CancelTurn 取消受管会话的在途回合；turnID 为空时默认取消该会话最近一次提交的回合。
func (b *BridgeRunner) CancelTurn(ctx context.Context, handle core.SessionHandle, turnID string) error {
	sess, err := b.lookupSession(handle.AgentID)
	if err != nil {
		return err
	}
	tid := strings.TrimSpace(turnID)
	if tid == "" {
		tid = sess.getLastTurnID()
	}
	if tid == "" {
		return fmt.Errorf("%w: turn_id 不能为空", core.ErrInvalidArgument)
	}
	opKey := b.newOpKey("cancel", sess.agentID)
	opRes, err := sess.driver.CancelTurn(ctx, sess.spiHandle, opKey, spi.TurnID(tid))
	return opResultError("CancelTurn", opRes, err)
}

// SessionHandle 返回指定受管会话当前的最新句柄（包含首回合 system/init 到达后刷新的真实 SessionID）。
func (b *BridgeRunner) SessionHandle(agentID string) (core.SessionHandle, error) {
	sess, err := b.lookupSession(agentID)
	if err != nil {
		return core.SessionHandle{}, err
	}
	sid := b.syncSessionID(sess)
	return core.SessionHandle{
		AgentID:   sess.agentID,
		Harness:   sess.harness,
		SessionID: sid,
		ForkMode:  sess.forkMode,
		HolderUDS: sess.spiHandle.HolderUDS,
	}, nil
}

// Kill 终止受管会话及其底层受管进程树，并通知所有事件订阅方退出。
// 当底层进程已退出或 holder 控制连接已 EOF 关闭时，干净摘除会话并视为已终止，不再返回伪失败。
func (b *BridgeRunner) Kill(ctx context.Context, handle core.SessionHandle) error {
	sess, err := b.lookupSession(handle.AgentID)
	if err != nil {
		return err
	}
	opKey := b.newOpKey("kill", sess.agentID)
	opRes, closeErr := sess.driver.Close(ctx, sess.spiHandle, opKey, spi.CloseTerminateOwned)
	err = opResultError("Kill", opRes, closeErr)
	alreadyExited := err != nil && isSessionAlreadyExitedError(sess, opRes, err)
	if err != nil && !alreadyExited {
		return err
	}

	b.removeSession(sess)
	sess.markKilled()
	if alreadyExited || len(opRes.GetReceipt().GetEffectEvidence().GetCloseReport().GetRemainingChildPids()) == 0 {
		removeHolderUDS(firstNonEmpty(sess.spiHandle.HolderUDS, handle.HolderUDS))
	}
	return nil
}

// Events 订阅指定受管会话的标准化旁路事件流；上下文取消或会话退出后自动关闭通道并释放底层订阅。
func (b *BridgeRunner) Events(ctx context.Context, handle core.SessionHandle) (<-chan core.RunnerEvent, error) {
	sess, err := b.lookupSession(handle.AgentID)
	if err != nil {
		return nil, err
	}
	factStream, err := sess.driver.StreamEvents(ctx, sess.spiHandle, 0)
	if err != nil {
		return nil, wrapDriverError("Events", err)
	}

	out := make(chan core.RunnerEvent, 64)
	go func() {
		defer close(out)
		defer func() { _ = factStream.Close() }()

		emitExitFallback := func() {
			ev := core.RunnerEvent{
				Kind:       core.RunnerEventExited,
				AgentID:    sess.agentID,
				Harness:    sess.harness,
				ObservedAt: time.Now(),
			}
			select {
			case out <- ev:
			case <-ctx.Done():
			}
		}

		for {
			select {
			case <-ctx.Done():
				return
			case fact, ok := <-factStream.Events():
				if !ok {
					return
				}
				if fact.Kind == spi.FactNativeRequestPending {
					b.dispatchHeadlessPermission(sess, fact.PendingRequest)
				}
				if fact.Kind == spi.FactTurnOpened || fact.Kind == spi.FactTurnClosed || fact.Kind == spi.FactSurfaceChunk {
					if sess.needsSessionIDSync() {
						b.syncSessionID(sess)
					}
				}
				ev, emit := translateDriverFact(sess.agentID, sess.harness, fact)
				if emit {
					select {
					case out <- ev:
					case <-ctx.Done():
						return
					}
				}
				if fact.Kind == spi.FactProcExited {
					b.markSessionExited(sess)
					return
				}
			case <-sess.killedCh:
				// Kill 后短暂排空可能紧随其后到达的 FactProcExited，确保既不漏报也不泄漏协程。
				drainTimer := time.NewTimer(150 * time.Millisecond)
				defer drainTimer.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case fact, ok := <-factStream.Events():
						if !ok {
							emitExitFallback()
							return
						}
						ev, emit := translateDriverFact(sess.agentID, sess.harness, fact)
						if emit {
							select {
							case out <- ev:
							case <-ctx.Done():
								return
							}
						}
						if fact.Kind == spi.FactProcExited {
							b.markSessionExited(sess)
							return
						}
					case <-drainTimer.C:
						emitExitFallback()
						return
					}
				}
			}
		}
	}()

	return out, nil
}

// Harnesses 并发探测全部已注册异构驱动的可用性与实测能力（按名称字典序返回）。
// 对 sdk（无 SDKBinary）、codex（宿主 RLIMIT_AS 不达标）与 acp（与可用 antigravity 重复指向同一 agy）做诚实裁剪与去重。
func (b *BridgeRunner) Harnesses(ctx context.Context) ([]core.HarnessCapability, error) {
	names := b.registry.List()
	results := make([]core.HarnessCapability, len(names))
	drivers := make([]spi.HarnessDriver, len(names))
	errs := make([]error, len(names))

	var wg sync.WaitGroup
	for i, name := range names {
		drv, ok := b.registry.Get(name)
		if !ok {
			continue
		}
		drivers[i] = drv
		wg.Add(1)
		go func(idx int, harnessName string, d spi.HarnessDriver) {
			defer wg.Done()
			ev, err := d.Probe(ctx, spi.ProbeSpec{})
			if err != nil {
				errs[idx] = wrapDriverError("Probe("+harnessName+")", err)
				return
			}
			capItem := capabilityFromEvidence(harnessName, ev)
			switch harnessName {
			case "sdk":
				if b.sdkBinary == "" {
					capItem.Available = false
					capItem.UnavailableReason = "未配置 sdk worker 二进制"
				}
			case "codex":
				if capItem.Available && b.codexRlimitCheck != nil {
					if err := b.codexRlimitCheck(); err != nil {
						capItem.Available = false
						capItem.UnavailableReason = strings.TrimSpace(err.Error())
					}
				}
			}
			if !capItem.Available && strings.TrimSpace(capItem.UnavailableReason) == "" {
				capItem.UnavailableReason = "CLI 未安装或不可执行"
			}
			results[idx] = capItem
		}(i, name, drv)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}

	// 去重：当 antigravity 已可用且 acp 解析到同一二进制（如 agy）时，
	// 保留隔离完备的 antigravity 为主驱动，将 acp 标为不可用，防止字典序顶掉真异构驱动并污染 ~/.gemini/。
	acpIdx, agyIdx := -1, -1
	for i, c := range results {
		switch c.Name {
		case "acp":
			acpIdx = i
		case "antigravity":
			agyIdx = i
		}
	}
	if acpIdx >= 0 && agyIdx >= 0 && results[agyIdx].Available && results[acpIdx].Available &&
		sameHarnessBinary(results[acpIdx].Binary, results[agyIdx].Binary) {
		results[acpIdx].Available = false
		results[acpIdx].UnavailableReason = "已由原生 antigravity 驱动接管（同一二进制）"
	}

	if b.probeModels {
		var mwg sync.WaitGroup
		for i := range results {
			if !results[i].Available || drivers[i] == nil {
				continue
			}
			prober, ok := drivers[i].(spi.ModelCatalogProber)
			if !ok {
				continue
			}
			mwg.Add(1)
			go func(idx int, p spi.ModelCatalogProber) {
				defer mwg.Done()
				if cat, mErr := p.ProbeModels(ctx); mErr == nil && cat != nil {
					for _, m := range cat.GetModels() {
						if id := strings.TrimSpace(m.GetId()); id != "" {
							results[idx].Models = append(results[idx].Models, id)
						}
					}
				}
			}(i, prober)
		}
		mwg.Wait()
	}

	return results, nil
}

// Close 尽力终止所有仍存活的受管会话，供进程退出或测试清理使用。
func (b *BridgeRunner) Close(ctx context.Context) error {
	b.mu.RLock()
	handles := make([]core.SessionHandle, 0, len(b.sessions))
	for _, sess := range b.sessions {
		handles = append(handles, core.SessionHandle{
			AgentID:   sess.agentID,
			Harness:   sess.harness,
			SessionID: sess.getSessionID(),
			HolderUDS: sess.spiHandle.HolderUDS,
		})
	}
	b.mu.RUnlock()

	var errs []error
	for _, h := range handles {
		if err := b.Kill(ctx, h); err != nil && !errors.Is(err, core.ErrNotFound) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *BridgeRunner) registerAndKickoffSession(
	ctx context.Context,
	req core.SpawnRequest,
	agentID, harness string,
	drv spi.HarnessDriver,
	spiHandle spi.Handle,
	opRes *nervv1.OpResult,
	forkMode core.ForkMode,
) (core.SessionHandle, error) {
	sessionID := strings.TrimSpace(opRes.GetReceipt().GetEffectEvidence().GetEffectRef())
	if sessionID == "" {
		sessionID = spiHandle.InstanceID
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	sess := &managedSession{
		agentID:             agentID,
		harness:             harness,
		driver:              drv,
		spiHandle:           spiHandle,
		readOnly:            req.ReadOnly,
		forkMode:            forkMode,
		sessionID:           sessionID,
		pendingSystemPrompt: strings.TrimSpace(req.SystemPrompt),
		bgCtx:               bgCtx,
		bgCancel:            bgCancel,
		killedCh:            make(chan struct{}),
	}

	b.mu.Lock()
	b.sessions[agentID] = sess
	b.mu.Unlock()

	// 先启动单会话后台事实监督器，确保 InitialPrompt 首回合触发的权限请求与异常退出立即可被闭环处理。
	b.startSessionSupervisor(sess)

	handle := core.SessionHandle{
		AgentID:   agentID,
		Harness:   harness,
		SessionID: b.syncSessionID(sess),
		ForkMode:  forkMode,
		HolderUDS: spiHandle.HolderUDS,
	}

	if strings.TrimSpace(req.InitialPrompt) != "" {
		payload := composeTurnPayload(sess.takeSystemPrompt(), "", req.InitialPrompt)
		if _, err := b.submitTurnLockedFree(ctx, sess, payload); err != nil {
			_ = b.Kill(context.Background(), handle)
			return core.SessionHandle{}, fmt.Errorf("发送首回合 InitialPrompt 失败: %w", err)
		}
		handle.SessionID = b.syncSessionID(sess)
	}

	return handle, nil
}

func (b *BridgeRunner) startSessionSupervisor(sess *managedSession) {
	factStream, err := sess.driver.StreamEvents(sess.bgCtx, sess.spiHandle, 0)
	if err != nil {
		return
	}
	go func() {
		defer func() { _ = factStream.Close() }()
		for {
			select {
			case <-sess.killedCh:
				return
			case <-sess.bgCtx.Done():
				return
			case fact, ok := <-factStream.Events():
				if !ok {
					b.markSessionExited(sess)
					return
				}
				switch fact.Kind {
				case spi.FactNativeRequestPending:
					b.dispatchHeadlessPermission(sess, fact.PendingRequest)
				case spi.FactTurnOpened, spi.FactTurnClosed, spi.FactSurfaceChunk:
					if sess.needsSessionIDSync() {
						b.syncSessionID(sess)
					}
				case spi.FactProcExited:
					b.markSessionExited(sess)
					return
				}
			}
		}
	}()
}

func (b *BridgeRunner) dispatchHeadlessPermission(sess *managedSession, pending *spi.PendingNativeRequest) {
	if sess == nil || pending == nil || pending.RequestKey == nil {
		return
	}
	if !sess.tryClaimPermission(pending.RequestKey) {
		return
	}
	reqCopy := *pending
	go func() {
		replyCtx, cancel := context.WithTimeout(sess.bgCtx, 10*time.Second)
		defer cancel()
		decision := decideHeadlessPermission(sess.readOnly, &reqCopy)
		opKey := b.newOpKey("perm", sess.agentID)
		_, _ = sess.driver.ForwardPermissionReply(replyCtx, opKey, reqCopy.RequestKey, decision)
	}()
}

func (b *BridgeRunner) syncSessionID(sess *managedSession) string {
	if sess == nil {
		return ""
	}
	if prov, ok := sess.driver.(nativeSessionIDProvider); ok {
		if sid := strings.TrimSpace(prov.NativeSessionID(sess.spiHandle.InstanceID)); sid != "" {
			sess.setSessionID(sid)
			return sid
		}
	}
	return sess.getSessionID()
}

func (b *BridgeRunner) removeSession(sess *managedSession) {
	if sess == nil {
		return
	}
	b.mu.Lock()
	if cur, ok := b.sessions[sess.agentID]; ok && cur == sess {
		delete(b.sessions, sess.agentID)
	}
	b.mu.Unlock()
}

func (b *BridgeRunner) markSessionExited(sess *managedSession) {
	if sess == nil || sess.detached.Load() {
		return
	}
	sess.exited.Store(true)
	b.removeSession(sess)
	if sess.bgCancel != nil {
		sess.bgCancel()
	}
	removeHolderUDS(sess.spiHandle.HolderUDS)
}

func (b *BridgeRunner) submitTurnLockedFree(ctx context.Context, sess *managedSession, payload string) (string, error) {
	deliveryID := b.nextID("deliv")
	frame := &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           b.ownerID,
		OwnerId:        b.ownerID,
		Trust:          "same_owner_open",
		ContentKind:    "vnext_turn",
		DeliveryId:     deliveryID,
		Payload:        []byte(payload),
	}
	opKey := b.newOpKey("turn", sess.agentID)
	opRes, err := sess.driver.SubmitTurn(ctx, sess.spiHandle, opKey, frame)
	if err := opResultError("SendTurn", opRes, err); err != nil {
		return "", err
	}
	turnID := strings.TrimSpace(opRes.GetReceipt().GetEffectEvidence().GetEffectRef())
	if turnID == "" {
		turnID = deliveryID
	}
	sess.setLastTurnID(turnID)
	return turnID, nil
}

func (b *BridgeRunner) buildSpawnSpec(req core.SpawnRequest, agentID string, runEpoch uint64, extra map[string]string) spi.SpawnSpec {
	harness := normalizeHarnessName(req.Harness)
	metaEnv := make(map[string]string, 4)
	if strings.TrimSpace(req.SwarmID) != "" {
		metaEnv["NERV_SWARM_ID"] = strings.TrimSpace(req.SwarmID)
	}
	metaEnv["NERV_AGENT_ID"] = agentID
	if strings.TrimSpace(req.AgentName) != "" {
		metaEnv["NERV_AGENT_NAME"] = strings.TrimSpace(req.AgentName)
	}
	if req.Role != "" {
		metaEnv["NERV_AGENT_ROLE"] = string(req.Role)
	}

	usesDetachedHolder := harness != "opencode" &&
		(b.holderBinary != "" || (req.UseHolder && strings.TrimSpace(os.Getenv("NERV_HOLDER_BINARY")) != ""))
	env := composeSpawnEnv(b.extraEnv, metaEnv, b.harnessEnv[harness], req.Env, extra, usesDetachedHolder)

	permMode := nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE
	if req.ReadOnly {
		permMode = nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY
	}

	return spi.SpawnSpec{
		InstanceID:     agentID,
		RunEpoch:       runEpoch,
		Model:          strings.TrimSpace(req.Model),
		Effort:         strings.TrimSpace(req.Effort),
		WorkDir:        strings.TrimSpace(req.WorkDir),
		McpEndpointURL: strings.TrimSpace(req.MCPEndpointURL),
		ExtraEnv:       env,
		UseHolder:      req.UseHolder,
		PermissionMode: permMode,
	}
}

func sameHarnessBinary(binA, binB string) bool {
	a := strings.TrimSpace(binA)
	b := strings.TrimSpace(binB)
	if a == "" || b == "" {
		return false
	}
	if strings.EqualFold(a, b) {
		return true
	}
	pa := resolveCanonicalBinaryPath(a)
	pb := resolveCanonicalBinaryPath(b)
	return pa != "" && pb != "" && pa == pb
}

func resolveCanonicalBinaryPath(bin string) string {
	path, err := exec.LookPath(bin)
	if err != nil {
		return ""
	}
	if real, err := filepath.EvalSymlinks(path); err == nil {
		return real
	}
	return filepath.Clean(path)
}

func isSessionAlreadyExitedError(sess *managedSession, opRes *nervv1.OpResult, err error) bool {
	if sess != nil && sess.exited.Load() {
		return true
	}
	if errors.Is(err, core.ErrNotFound) || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.ESRCH) {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	if opRes != nil {
		if reason := strings.ToLower(strings.TrimSpace(opRes.GetReason())); reason != "" {
			msg = msg + " " + reason
		}
	}
	if strings.Contains(msg, "拒绝 sigterm") || strings.Contains(msg, "拒绝 sigkill") {
		return false
	}
	for _, needle := range []string{
		"holder 客户端连接已关闭",
		"等待 holder 响应期间连接关闭",
		"等待 holder 响应期间连接中断",
		": eof",
		"broken pipe",
		"connection reset by peer",
		"no such process",
		"process already finished",
		"不存在或已关闭",
		"不存在或已退出",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func (b *BridgeRunner) lookupSession(agentID string) (*managedSession, error) {
	id := strings.TrimSpace(agentID)
	if id == "" {
		return nil, fmt.Errorf("%w: agent_id 不能为空", core.ErrInvalidArgument)
	}
	b.mu.RLock()
	sess := b.sessions[id]
	b.mu.RUnlock()
	if sess == nil {
		return nil, fmt.Errorf("%w: 会话 %q 不存在或已终止", core.ErrNotFound, id)
	}
	return sess, nil
}

func (b *BridgeRunner) newOpKey(op, targetAgentID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "vnext-driverbridge",
		SubjectId:   b.ownerID,
		TargetScope: "agent:" + sanitizeScopeSegment(targetAgentID),
		OpId:        b.nextID(op),
	}
}

func (b *BridgeRunner) nextID(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, b.bootNonce, b.opSeq.Add(1))
}

func capabilityFromEvidence(harness string, ev *nervv1.CapabilityEvidence) core.HarnessCapability {
	out := core.HarnessCapability{
		Name:       harness,
		NativeFork: SupportsNativeFork(harness),
	}
	if ev == nil {
		out.UnavailableReason = "CLI 未安装或不可执行"
		return out
	}
	out.Binary = strings.TrimSpace(ev.GetBinary())
	out.Version = strings.TrimSpace(ev.GetVersion())
	spawnVerified := false
	var spawnStatus nervv1.CapabilityStatus
	var spawnNote string
	for _, entry := range ev.GetEntries() {
		if entry == nil {
			continue
		}
		capName := strings.TrimSpace(entry.GetCapability())
		verified := entry.GetStatus() == nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED
		if capName == "Spawn" {
			spawnVerified = verified
			spawnStatus = entry.GetStatus()
			spawnNote = strings.TrimSpace(entry.GetNote())
		}
		if (capName == "Steer" || capName == "NativeSteer") && verified {
			out.NativeSteer = true
		}
	}
	out.Available = spawnVerified && out.Version != "" && !strings.EqualFold(out.Version, "not-installed")
	if !out.Available {
		if spawnNote != "" && (spawnStatus == nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED || isUnavailableReasonNote(spawnNote)) {
			out.UnavailableReason = spawnNote
		} else {
			out.UnavailableReason = "CLI 未安装或不可执行"
		}
	}
	return out
}

func isUnavailableReasonNote(note string) bool {
	lower := strings.ToLower(strings.TrimSpace(note))
	if lower == "" {
		return false
	}
	for _, kw := range []string{
		"未安装", "不可执行", "不可用", "不支持", "未配置", "失败", "错误", "缺失",
		"not installed", "not found", "unavailable", "unsupported", "failed", "error", "missing",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func injectGroundTruthHandoff(req core.SpawnRequest, src core.SessionHandle, handoffBrief string) core.SpawnRequest {
	out := req
	if len(req.Env) > 0 {
		out.Env = maps.Clone(req.Env)
	}
	handoffBlock := buildGroundTruthHandoffBlock(src, handoffBrief)
	brief := strings.TrimSpace(handoffBrief)
	initial := strings.TrimSpace(req.InitialPrompt)

	switch {
	case initial != "":
		out.InitialPrompt = handoffBlock + "\n\n" + initial
	case brief != "":
		out.InitialPrompt = handoffBlock
	default:
		if strings.TrimSpace(out.SystemPrompt) != "" {
			out.SystemPrompt = strings.TrimSpace(out.SystemPrompt) + "\n\n" + handoffBlock
		} else {
			out.SystemPrompt = handoffBlock
		}
	}
	return out
}

func buildGroundTruthHandoffBlock(src core.SessionHandle, handoffBrief string) string {
	var b strings.Builder
	b.WriteString("[ground_truth_handoff]\n")
	if strings.TrimSpace(src.AgentID) != "" {
		b.WriteString("source_agent: ")
		b.WriteString(strings.TrimSpace(src.AgentID))
		b.WriteByte('\n')
	}
	if strings.TrimSpace(src.Harness) != "" {
		b.WriteString("source_harness: ")
		b.WriteString(strings.TrimSpace(src.Harness))
		b.WriteByte('\n')
	}
	if strings.TrimSpace(src.SessionID) != "" {
		b.WriteString("source_session: ")
		b.WriteString(strings.TrimSpace(src.SessionID))
		b.WriteByte('\n')
	}
	b.WriteString("mode: ground_truth_handoff（干净新会话，不含原会话全量历史）")
	if brief := strings.TrimSpace(handoffBrief); brief != "" {
		b.WriteString("\n\n")
		b.WriteString(brief)
	}
	return b.String()
}

func composeTurnPayload(systemPrompt, systemNote, prompt string) string {
	sys := strings.TrimSpace(systemPrompt)
	note := strings.TrimSpace(systemNote)
	if sys == "" && note == "" {
		return prompt
	}
	parts := make([]string, 0, 3)
	if sys != "" {
		parts = append(parts, sys)
	}
	if note != "" {
		parts = append(parts, "[System Note]\n"+note)
	}
	if strings.TrimSpace(prompt) != "" {
		parts = append(parts, prompt)
	}
	return strings.Join(parts, "\n\n")
}

func resolveAgentID(req core.SpawnRequest) string {
	if id := strings.TrimSpace(req.AgentID); id != "" {
		return id
	}
	return strings.TrimSpace(req.AgentName)
}

func normalizeHarnessName(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func sanitizeScopeSegment(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for _, r := range trimmed {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if out == "" {
		return "agent"
	}
	return out
}

func opResultError(op string, res *nervv1.OpResult, err error) error {
	if err != nil {
		return wrapDriverError(op, err)
	}
	if res == nil {
		return fmt.Errorf("%s 失败: 驱动未返回操作回执", op)
	}
	switch res.GetStatus() {
	case nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED:
		return nil
	case nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED:
		base := mapSPIErrorCode(res.GetErrorCode())
		reason := firstNonEmpty(res.GetReason(), res.GetErrorCode().String())
		if base != nil {
			return fmt.Errorf("%s 被驱动拒绝 (%w): %s", op, base, reason)
		}
		return fmt.Errorf("%s 被驱动拒绝: %s", op, reason)
	case nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN:
		reason := firstNonEmpty(res.GetReason(), "操作结果未明")
		return fmt.Errorf("%s 结果未明: %s", op, reason)
	default:
		return fmt.Errorf("%s 返回异常状态 %s: %s", op, res.GetStatus().String(), strings.TrimSpace(res.GetReason()))
	}
}

func wrapDriverError(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s 失败: %w", op, err)
	}
	if base := mapSPIErrorCode(spi.ErrorCodeOf(err)); base != nil {
		return fmt.Errorf("%s 失败 (%w): %s", op, base, err.Error())
	}
	return fmt.Errorf("%s 失败: %s", op, err.Error())
}

func mapSPIErrorCode(code nervv1.ErrorCode) error {
	switch code {
	case nervv1.ErrorCode_ERROR_CODE_NOT_FOUND:
		return core.ErrNotFound
	case nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
		nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT:
		return core.ErrInvalidArgument
	case nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
		nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE:
		return core.ErrUnsupported
	default:
		return nil
	}
}

func isKnownHarness(harness string) bool {
	return slices.Contains(knownHarnesses, normalizeHarnessName(harness))
}
