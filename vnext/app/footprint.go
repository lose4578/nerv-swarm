package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/storage"
)

type turnUsageState struct {
	turnID               string
	harness              string
	model                string
	startedAt            time.Time
	completed            bool
	failed               bool
	durationMs           int64
	usageReported        bool
	billableInputTokens  int64
	billableOutputTokens int64
	cacheReadTokens      int64
	cacheWriteTokens     int64
	costUSD              *float64
	costSource           string
	createdAt            time.Time
	updatedAt            time.Time
}

type footprintEntry struct {
	agentID            string
	harness            string
	model              string
	fp                 core.ContextFootprint
	hasUsage           bool
	baseUsage          core.UsageSummary
	usage              core.UsageSummary
	activeTurnID       string
	syntheticTurnSeq   int
	turns              map[string]*turnUsageState
	hasState           bool
	state              core.AgentState
	sessionID          string
	sessionIDPersisted bool
	turnHadToolError   bool
	turnHadToolSuccess bool
	turnHadOutput      bool
}

// footprintTracker 维护活跃 Agent 的客观旁路 ContextFootprint（绝不伪造 CompactCount/FillRatio），
// 严格遵守锁顺序 persistMu -> mu，消除与 MCP Engine 并发 SaveAgent 时的覆写竞态。
type footprintTracker struct {
	rawStore  *storage.SQLiteStore
	worktree  core.WorktreeManager
	persistMu sync.Mutex
	mu        sync.Mutex
	entries   map[string]*footprintEntry
}

func newFootprintTracker(rawStore *storage.SQLiteStore, wt core.WorktreeManager) *footprintTracker {
	return &footprintTracker{
		rawStore: rawStore,
		worktree: wt,
		entries:  make(map[string]*footprintEntry),
	}
}

func fpKey(swarmID, agentName string) string {
	return swarmID + "\x00" + strings.ToLower(strings.TrimSpace(agentName))
}

func (t *footprintTracker) reset(swarmID, agentName, agentID, harness, model string) {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return
	}
	t.mu.Lock()
	t.entries[fpKey(swarmID, agentName)] = &footprintEntry{
		agentID: agentID,
		harness: strings.TrimSpace(harness),
		model:   strings.TrimSpace(model),
		fp:      core.ContextFootprint{Badge: core.HealthBadgeFresh},
		turns:   make(map[string]*turnUsageState),
	}
	t.mu.Unlock()
}

// reactivate 在启动恢复重附着或 stopped 复活时切回活跃态，防止旧 stopped 内存条目覆盖新状态，
// 同时以历史累计 Usage 为基线、同步推进 syntheticTurnSeq 防止无 TurnID 驱动撞覆旧台账主键。
func (t *footprintTracker) reactivate(
	swarmID, agentName, agentID, harness, model string,
	state core.AgentState,
	seedFootprint *core.ContextFootprint,
	seedUsage *core.UsageSummary,
) {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return
	}
	fp := core.ContextFootprint{Badge: core.HealthBadgeFresh}
	if seedFootprint != nil {
		fp = mergeFootprint(seedFootprint, nil)
	}
	var baseUsage core.UsageSummary
	if seedUsage != nil && seedUsage.Turns > 0 {
		baseUsage = *seedUsage
	} else if t.rawStore != nil {
		if _, byAgent, err := t.rawStore.GetSwarmUsage(context.Background(), swarmID); err == nil {
			if u, ok := byAgent[agentName]; ok && u.Turns > 0 {
				baseUsage = u
			}
		}
	}
	baseSeq := baseUsage.Turns
	if seedFootprint != nil && seedFootprint.AgeTurns > baseSeq {
		baseSeq = seedFootprint.AgeTurns
	}
	ent := &footprintEntry{
		agentID:          agentID,
		harness:          strings.TrimSpace(harness),
		model:            strings.TrimSpace(model),
		fp:               fp,
		baseUsage:        baseUsage,
		turns:            make(map[string]*turnUsageState),
		syntheticTurnSeq: baseSeq,
		hasState:         state.Valid(),
		state:            state,
	}
	if baseUsage.Turns > 0 {
		ent.usage = baseUsage
		ent.hasUsage = true
	}
	t.mu.Lock()
	t.entries[fpKey(swarmID, agentName)] = ent
	t.mu.Unlock()
}

func (t *footprintTracker) applyEvent(ctx context.Context, swarmID, agentName, agentID, workDir string, ev core.RunnerEvent) (*core.WorktreeDiff, *core.AgentInfo) {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return nil, nil
	}
	observed := ev.ObservedAt
	if observed.IsZero() {
		observed = time.Now().UTC()
	} else {
		observed = observed.UTC()
	}

	var diffSnap *core.WorktreeDiff
	var diffFiles []string
	if ev.Kind == core.RunnerEventTurnDone && t.worktree != nil && isLinkedWorktree(workDir) {
		diffCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		if diff, err := t.worktree.DiffStat(diffCtx, workDir); err == nil {
			d := diff
			diffSnap = &d
			diffFiles = normalizeTouchedPaths(diff.ChangedFiles, workDir)
		}
		cancel()
	}

	t.mu.Lock()
	key := fpKey(swarmID, agentName)
	ent := t.entries[key]
	if ent == nil {
		ent = &footprintEntry{
			agentID: agentID,
			harness: strings.TrimSpace(ev.Harness),
			fp:      core.ContextFootprint{Badge: core.HealthBadgeFresh},
			turns:   make(map[string]*turnUsageState),
		}
		t.entries[key] = ent
	}
	if ent.agentID != agentID {
		t.mu.Unlock()
		return diffSnap, nil
	}
	if ent.harness == "" && strings.TrimSpace(ev.Harness) != "" {
		ent.harness = strings.TrimSpace(ev.Harness)
	}

	fpChanged := false
	usageChanged := false
	stateEvent := false
	var usageRec *core.UsageRecord
	switch ev.Kind {
	case core.RunnerEventTurnStarted:
		ent.turnHadToolError = false
		ent.turnHadToolSuccess = false
		ent.turnHadOutput = false
		ts := resolveTurnUsageState(ent, ev.TurnID, observed, true)
		if ts.startedAt.IsZero() {
			ts.startedAt = observed
		}
		if !(ent.hasState && (ent.state == core.AgentStateKilled || ent.state == core.AgentStateStopped)) {
			ent.state = core.AgentStateWorking
			ent.hasState = true
			stateEvent = true
		}

	case core.RunnerEventTurnDone:
		ent.fp.AgeTurns++
		hasOutput := ent.turnHadOutput || strings.TrimSpace(ev.Text) != ""
		hasEffectiveActivity := hasOutput || ent.turnHadToolSuccess || len(diffFiles) > 0
		// 若本轮发生过工具错误或紧接无产出的空回合 TurnDone，保留 error_streak 不被误清零。
		if !ent.turnHadToolError && hasEffectiveActivity {
			ent.fp.ErrorStreak = 0
			ent.fp.LastErrorFingerprint = ""
		}
		ent.turnHadToolError = false
		ent.turnHadToolSuccess = false
		ent.turnHadOutput = false
		ts := observed
		ent.fp.LastProgressAt = &ts
		if len(diffFiles) > 0 {
			ent.fp.TouchedPaths = mergePaths(ent.fp.TouchedPaths, diffFiles)
		}
		fpChanged = true

		turnSt := resolveTurnUsageState(ent, ev.TurnID, observed, false)
		turnSt.completed = true
		turnSt.updatedAt = observed
		if !turnSt.startedAt.IsZero() {
			if dur := observed.Sub(turnSt.startedAt).Milliseconds(); dur > 0 {
				turnSt.durationMs = dur
			}
		}
		if ent.activeTurnID == turnSt.turnID {
			ent.activeTurnID = ""
		}
		rec := buildUsageRecord(swarmID, agentName, agentID, turnSt)
		usageRec = &rec
		ent.usage, ent.hasUsage = rebuildUsageSummary(ent.baseUsage, ent.turns)
		usageChanged = true

		if !(ent.hasState && (ent.state == core.AgentStateKilled || ent.state == core.AgentStateStopped)) {
			ent.state = core.AgentStateWaiting
			ent.hasState = true
			stateEvent = true
		}

	case core.RunnerEventTurnFailed:
		ent.fp.AgeTurns++
		ent.turnHadToolError = true
		ent.turnHadToolSuccess = false
		ent.turnHadOutput = false
		recordErrorFingerprint(&ent.fp, ev.Error)
		fpChanged = true

		turnSt := resolveTurnUsageState(ent, ev.TurnID, observed, false)
		turnSt.completed = true
		turnSt.failed = true
		turnSt.updatedAt = observed
		if !turnSt.startedAt.IsZero() {
			if dur := observed.Sub(turnSt.startedAt).Milliseconds(); dur > 0 {
				turnSt.durationMs = dur
			}
		}
		if ent.activeTurnID == turnSt.turnID {
			ent.activeTurnID = ""
		}
		rec := buildUsageRecord(swarmID, agentName, agentID, turnSt)
		usageRec = &rec
		ent.usage, ent.hasUsage = rebuildUsageSummary(ent.baseUsage, ent.turns)
		usageChanged = true

		if !(ent.hasState && (ent.state == core.AgentStateKilled || ent.state == core.AgentStateStopped)) {
			ent.state = core.AgentStateWaiting
			ent.hasState = true
			stateEvent = true
		}

	case core.RunnerEventExited:
		if !(ent.hasState && ent.state == core.AgentStateKilled) {
			ent.state = core.AgentStateStopped
			ent.hasState = true
			stateEvent = true
		}

	case core.RunnerEventOutputDelta:
		ts := observed
		ent.fp.LastProgressAt = &ts
		if strings.TrimSpace(ev.Text) != "" {
			ent.turnHadOutput = true
		}
		fpChanged = true

	case core.RunnerEventToolCall:
		if paths := extractTouchedPaths(ev, workDir); len(paths) > 0 {
			ent.fp.TouchedPaths = mergePaths(ent.fp.TouchedPaths, paths)
		}
		if strings.TrimSpace(ev.Error) != "" {
			ent.turnHadToolError = true
			ent.turnHadOutput = false
			recordErrorFingerprint(&ent.fp, ev.Error)
		} else {
			ent.turnHadToolSuccess = true
			ts := observed
			ent.fp.LastProgressAt = &ts
		}
		fpChanged = true

	case core.RunnerEventCompacted:
		if ev.CompactCount != nil && *ev.CompactCount >= 0 {
			v := *ev.CompactCount
			ent.fp.CompactCount = &v
			fpChanged = true
		}

	case core.RunnerEventUsage:
		// 1. 仅上下文占用快照（或未标明口径的旧快照）更新 FillRatio，turn_total 绝不污染 FillRatio。
		if ev.UsageScope != core.UsageScopeTurnTotal && ev.FillRatio != nil && *ev.FillRatio >= 0 && *ev.FillRatio <= 1 {
			v := *ev.FillRatio
			ent.fp.FillRatio = &v
			fpChanged = true
		}
		// 2. turn_total 计费事实按 TurnID 去重覆写并落盘，防单回合多条事件双计。
		if ev.UsageScope == core.UsageScopeTurnTotal {
			turnSt := resolveTurnUsageState(ent, ev.TurnID, observed, false)
			if h := strings.TrimSpace(ev.Harness); h != "" {
				turnSt.harness = h
			}
			if turnSt.model == "" {
				turnSt.model = ent.model
			}
			turnSt.usageReported = true
			turnSt.billableInputTokens = ev.BillableInputTokens
			turnSt.billableOutputTokens = ev.BillableOutputTokens
			turnSt.cacheReadTokens = ev.CacheReadTokens
			turnSt.cacheWriteTokens = ev.CacheWriteTokens
			if ev.CostUSD != nil {
				v := *ev.CostUSD
				turnSt.costUSD = &v
				turnSt.costSource = "native"
			} else if est, ok := core.EstimateCost(turnSt.model, turnSt.billableInputTokens, turnSt.billableOutputTokens, turnSt.cacheReadTokens, turnSt.cacheWriteTokens); ok {
				turnSt.costUSD = &est
				turnSt.costSource = "estimated"
			} else {
				turnSt.costUSD = nil
				turnSt.costSource = ""
			}
			turnSt.updatedAt = observed
			rec := buildUsageRecord(swarmID, agentName, agentID, turnSt)
			usageRec = &rec
			ent.usage, ent.hasUsage = rebuildUsageSummary(ent.baseUsage, ent.turns)
			usageChanged = true
		}
	}

	if fpChanged {
		ent.fp.Badge = computeHealthBadge(&ent.fp)
	}
	t.mu.Unlock()

	if (!fpChanged && !usageChanged && !stateEvent) || ctx.Err() != nil {
		return diffSnap, nil
	}
	stateChanged := t.persist(ctx, swarmID, agentName, agentID, observed, stateEvent, usageRec)
	return diffSnap, stateChanged
}

func (t *footprintTracker) persist(ctx context.Context, swarmID, agentName, agentID string, observed time.Time, stateEvent bool, usageRec *core.UsageRecord) *core.AgentInfo {
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if ctx.Err() != nil {
		return nil
	}
	if usageRec != nil && t.rawStore != nil {
		_ = t.rawStore.RecordUsage(ctx, *usageRec)
	}
	agent, err := t.rawStore.GetAgent(ctx, swarmID, agentName)
	if err != nil || agent.ID != agentID {
		return nil
	}
	if agent.State == core.AgentStateKilled {
		// 已显式标记为 killed 的成员绝不被后续迟到事件覆盖为 stopped/waiting/working。
		t.markTerminalState(swarmID, agentName, agentID, core.AgentStateKilled)
		return nil
	}
	prevState := agent.State
	t.overlayLocked(&agent)
	if observed.IsZero() {
		agent.UpdatedAt = time.Now().UTC()
	} else {
		agent.UpdatedAt = observed.UTC()
	}
	if err := t.rawStore.SaveAgent(ctx, agent); err != nil {
		return nil
	}
	if stateEvent && agent.State != prevState {
		cp := agent
		return &cp
	}
	return nil
}

func (t *footprintTracker) markTerminalState(swarmID, agentName, agentID string, state core.AgentState) {
	if state != core.AgentStateKilled && state != core.AgentStateStopped {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ent := t.entries[fpKey(swarmID, agentName)]
	if ent == nil || (ent.agentID != "" && agentID != "" && ent.agentID != agentID) {
		return
	}
	if ent.hasState && ent.state == core.AgentStateKilled && state == core.AgentStateStopped {
		return
	}
	ent.state = state
	ent.hasState = true
}

func (t *footprintTracker) overlayLocked(agent *core.AgentInfo) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ent := t.entries[fpKey(agent.SwarmID, agent.Name)]
	if ent == nil || (ent.agentID != "" && agent.ID != "" && ent.agentID != agent.ID) {
		return
	}
	merged := mergeFootprint(agent.Footprint, &ent.fp)
	agent.Footprint = &merged
	if ent.hasUsage {
		u := ent.usage
		agent.Usage = &u
	}
	if ent.sessionID != "" && agent.SessionID != ent.sessionID {
		agent.SessionID = ent.sessionID
	}
	if ent.hasState && agent.State != core.AgentStateKilled {
		if agent.State == core.AgentStateStopped && ent.state != core.AgentStateKilled {
			return
		}
		agent.State = ent.state
	}
}

// syncSessionID 原子记录底层驱动异步刷新出的真实 SessionID，并在与 SQLite 已存值不同时立即落盘。
// 严格遵守 persistMu -> mu 锁序，避免与并发 SaveAgent 发生覆写竞态或死锁。
func (t *footprintTracker) syncSessionID(ctx context.Context, swarmID, agentName, agentID, sessionID string) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return
	}
	key := fpKey(swarmID, agentName)
	t.mu.Lock()
	ent := t.entries[key]
	if ent == nil {
		ent = &footprintEntry{agentID: agentID, fp: core.ContextFootprint{Badge: core.HealthBadgeFresh}}
		t.entries[key] = ent
	}
	if ent.agentID != agentID {
		t.mu.Unlock()
		return
	}
	if ent.sessionID == sid && ent.sessionIDPersisted {
		t.mu.Unlock()
		return
	}
	ent.sessionID = sid
	ent.sessionIDPersisted = false
	t.mu.Unlock()

	if ctx.Err() != nil {
		return
	}
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	agent, err := t.rawStore.GetAgent(ctx, swarmID, agentName)
	if err != nil || agent.ID != agentID {
		return
	}
	if agent.SessionID == sid {
		t.markSessionIDPersisted(swarmID, agentName, agentID, sid)
		return
	}
	agent.SessionID = sid
	t.overlayLocked(&agent)
	agent.UpdatedAt = time.Now().UTC()
	if err := t.rawStore.SaveAgent(ctx, agent); err == nil {
		t.markSessionIDPersisted(swarmID, agentName, agentID, sid)
	}
}

func (t *footprintTracker) markSessionIDPersisted(swarmID, agentName, agentID, sessionID string) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return
	}
	t.mu.Lock()
	ent := t.entries[fpKey(swarmID, agentName)]
	if ent != nil && (ent.agentID == "" || agentID == "" || ent.agentID == agentID) && ent.sessionID == sid {
		ent.sessionIDPersisted = true
	}
	t.mu.Unlock()
}

type footprintStore struct {
	core.Store
	tracker          *footprintTracker
	onSwarmSaved     func(core.SwarmInfo)
	onAgentSaved     func(core.AgentInfo)
	onMessageDone    func(core.Message)
	resolveAgentNode func(agentID string) (string, bool)
}

var _ core.UsageStore = (*footprintStore)(nil)

func (s *footprintStore) RecordUsage(ctx context.Context, rec core.UsageRecord) error {
	if s.tracker != nil && s.tracker.rawStore != nil {
		return s.tracker.rawStore.RecordUsage(ctx, rec)
	}
	if us, ok := s.Store.(core.UsageStore); ok {
		return us.RecordUsage(ctx, rec)
	}
	return nil
}

func (s *footprintStore) GetSwarmUsage(ctx context.Context, swarmID string) (core.UsageSummary, map[string]core.UsageSummary, error) {
	if s.tracker != nil && s.tracker.rawStore != nil {
		return s.tracker.rawStore.GetSwarmUsage(ctx, swarmID)
	}
	if us, ok := s.Store.(core.UsageStore); ok {
		return us.GetSwarmUsage(ctx, swarmID)
	}
	return core.UsageSummary{UsageCoverage: core.UsageCoverageNone}, map[string]core.UsageSummary{}, nil
}

func (s *footprintStore) ListUsageRecords(ctx context.Context, swarmID, agentName string) ([]core.UsageRecord, error) {
	if s.tracker != nil && s.tracker.rawStore != nil {
		return s.tracker.rawStore.ListUsageRecords(ctx, swarmID, agentName)
	}
	if us, ok := s.Store.(core.UsageStore); ok {
		return us.ListUsageRecords(ctx, swarmID, agentName)
	}
	return nil, nil
}

func (s *footprintStore) ResolveEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error) {
	if s.tracker != nil && s.tracker.rawStore != nil {
		return s.tracker.rawStore.ResolveEscalationsByIDs(ctx, swarmID, ids)
	}
	type byIDResolver interface {
		ResolveEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error)
	}
	if r, ok := s.Store.(byIDResolver); ok {
		return r.ResolveEscalationsByIDs(ctx, swarmID, ids)
	}
	return 0, nil
}

func resolveTurnUsageState(ent *footprintEntry, rawTurnID string, observed time.Time, startNew bool) *turnUsageState {
	if ent.turns == nil {
		ent.turns = make(map[string]*turnUsageState)
	}
	tid := strings.TrimSpace(rawTurnID)
	if startNew {
		if tid == "" {
			ent.syntheticTurnSeq++
			tid = fmt.Sprintf("turn-%d", ent.syntheticTurnSeq)
		}
		ent.activeTurnID = tid
	} else if tid == "" {
		if ent.activeTurnID != "" {
			tid = ent.activeTurnID
		} else {
			ent.syntheticTurnSeq++
			tid = fmt.Sprintf("turn-%d", ent.syntheticTurnSeq)
			ent.activeTurnID = tid
		}
	}
	st := ent.turns[tid]
	if st == nil {
		st = &turnUsageState{
			turnID:    tid,
			harness:   ent.harness,
			model:     ent.model,
			createdAt: observed,
			updatedAt: observed,
		}
		ent.turns[tid] = st
	}
	return st
}

func buildUsageRecord(swarmID, agentName, agentID string, ts *turnUsageState) core.UsageRecord {
	var costPtr *float64
	if ts.costUSD != nil {
		v := *ts.costUSD
		costPtr = &v
	}
	return core.UsageRecord{
		SwarmID:              swarmID,
		AgentName:            agentName,
		AgentID:              agentID,
		TurnID:               ts.turnID,
		Harness:              ts.harness,
		Model:                ts.model,
		UsageReported:        ts.usageReported,
		BillableInputTokens:  ts.billableInputTokens,
		BillableOutputTokens: ts.billableOutputTokens,
		CacheReadTokens:      ts.cacheReadTokens,
		CacheWriteTokens:     ts.cacheWriteTokens,
		CostUSD:              costPtr,
		CostSource:           ts.costSource,
		DurationMs:           ts.durationMs,
		Failed:               ts.failed,
		CreatedAt:            ts.createdAt,
		UpdatedAt:            ts.updatedAt,
	}
}

func rebuildUsageSummary(base core.UsageSummary, turns map[string]*turnUsageState) (core.UsageSummary, bool) {
	sum := base
	for _, ts := range turns {
		if !ts.completed && !ts.usageReported {
			continue
		}
		sum.Turns++
		if ts.usageReported {
			sum.UsageReportedTurns++
			sum.BillableInputTokens += ts.billableInputTokens
			sum.BillableOutputTokens += ts.billableOutputTokens
			sum.CacheReadTokens += ts.cacheReadTokens
			sum.CacheWriteTokens += ts.cacheWriteTokens
		}
		if ts.costUSD != nil {
			sum.KnownCostUSD += *ts.costUSD
			sum.CostKnownTurns++
		} else {
			sum.CostUnknownTurns++
		}
		sum.TotalDurationMs += ts.durationMs
	}
	if sum.Turns == 0 {
		return core.UsageSummary{UsageCoverage: core.UsageCoverageNone}, false
	}
	sum.AvgDurationMs = sum.TotalDurationMs / int64(sum.Turns)
	sum.UsageCoverage = core.ComputeUsageCoverage(sum.Turns, sum.UsageReportedTurns)
	return sum, true
}

func (s *footprintStore) SaveSwarm(ctx context.Context, swarm core.SwarmInfo) error {
	if err := s.Store.SaveSwarm(ctx, swarm); err != nil {
		return err
	}
	if s.onSwarmSaved != nil {
		s.onSwarmSaved(swarm)
	}
	return nil
}

func (s *footprintStore) AppendMessage(ctx context.Context, msg core.Message) (core.Message, error) {
	saved, err := s.Store.AppendMessage(ctx, msg)
	if err != nil {
		return core.Message{}, err
	}
	if saved.Done && s.onMessageDone != nil {
		s.onMessageDone(saved)
	}
	return saved, nil
}

func (s *footprintStore) SaveAgent(ctx context.Context, agent core.AgentInfo) error {
	s.tracker.persistMu.Lock()
	defer s.tracker.persistMu.Unlock()
	if agent.State == core.AgentStateKilled || agent.State == core.AgentStateStopped {
		s.tracker.markTerminalState(agent.SwarmID, agent.Name, agent.ID, agent.State)
	}
	s.tracker.overlayLocked(&agent)
	s.overlayNode(&agent)
	if err := s.Store.SaveAgent(ctx, agent); err != nil {
		return err
	}
	s.tracker.markSessionIDPersisted(agent.SwarmID, agent.Name, agent.ID, agent.SessionID)
	if s.onAgentSaved != nil {
		s.onAgentSaved(agent)
	}
	return nil
}

func (s *footprintStore) GetAgent(ctx context.Context, swarmID, name string) (core.AgentInfo, error) {
	agent, err := s.Store.GetAgent(ctx, swarmID, name)
	if err != nil {
		return core.AgentInfo{}, err
	}
	s.tracker.overlayLocked(&agent)
	s.overlayNode(&agent)
	return agent, nil
}

func (s *footprintStore) ListAgents(ctx context.Context, swarmID string) ([]core.AgentInfo, error) {
	agents, err := s.Store.ListAgents(ctx, swarmID)
	if err != nil {
		return nil, err
	}
	for i := range agents {
		s.tracker.overlayLocked(&agents[i])
		s.overlayNode(&agents[i])
	}
	return agents, nil
}

func (s *footprintStore) overlayNode(agent *core.AgentInfo) {
	if s.resolveAgentNode == nil || strings.TrimSpace(agent.ID) == "" {
		return
	}
	if nodeID, ok := s.resolveAgentNode(agent.ID); ok && nodeID != "" {
		agent.NodeID = nodeID
	}
}

func mergeFootprint(base, sideband *core.ContextFootprint) core.ContextFootprint {
	var out core.ContextFootprint
	if base != nil {
		out.OwnedScope = base.OwnedScope
		out.ActiveChannels = append([]string(nil), base.ActiveChannels...)
		out.TouchedPaths = append([]string(nil), base.TouchedPaths...)
		out.AgeTurns = base.AgeTurns
		if base.LastProgressAt != nil {
			t := *base.LastProgressAt
			out.LastProgressAt = &t
		}
		if base.CompactCount != nil {
			v := *base.CompactCount
			out.CompactCount = &v
		}
		if base.FillRatio != nil {
			v := *base.FillRatio
			out.FillRatio = &v
		}
	}
	if sideband != nil {
		out.TouchedPaths = mergePaths(out.TouchedPaths, sideband.TouchedPaths)
		if sideband.AgeTurns > out.AgeTurns {
			out.AgeTurns = sideband.AgeTurns
		}
		out.ErrorStreak = sideband.ErrorStreak
		out.LastErrorFingerprint = sideband.LastErrorFingerprint
		if sideband.LastProgressAt != nil && (out.LastProgressAt == nil || sideband.LastProgressAt.After(*out.LastProgressAt)) {
			t := *sideband.LastProgressAt
			out.LastProgressAt = &t
		}
		if sideband.CompactCount != nil {
			v := *sideband.CompactCount
			out.CompactCount = &v
		}
		if sideband.FillRatio != nil {
			v := *sideband.FillRatio
			out.FillRatio = &v
		}
	}
	out.Badge = computeHealthBadge(&out)
	return out
}

func computeHealthBadge(fp *core.ContextFootprint) core.HealthBadge {
	if fp.ErrorStreak >= 3 || fp.AgeTurns >= 25 ||
		(fp.CompactCount != nil && *fp.CompactCount >= 2) ||
		(fp.FillRatio != nil && *fp.FillRatio >= 0.85) {
		return core.HealthBadgeStale
	}
	if fp.ErrorStreak >= 2 || fp.AgeTurns >= 12 ||
		(fp.CompactCount != nil && *fp.CompactCount >= 1) ||
		(fp.FillRatio != nil && *fp.FillRatio >= 0.65) {
		return core.HealthBadgeAging
	}
	if fp.AgeTurns >= 5 || len(fp.TouchedPaths) > 0 || (fp.FillRatio != nil && *fp.FillRatio >= 0.35) {
		return core.HealthBadgeWarm
	}
	return core.HealthBadgeFresh
}

func recordErrorFingerprint(fp *core.ContextFootprint, errText string) {
	sig := errorFingerprint(errText)
	if sig == "" {
		fp.ErrorStreak++
		return
	}
	if fp.LastErrorFingerprint == sig {
		fp.ErrorStreak++
	} else {
		fp.LastErrorFingerprint = sig
		fp.ErrorStreak = 1
	}
}

func errorFingerprint(raw string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(raw), "\n")
	fields := strings.Fields(strings.ToLower(line))
	if len(fields) == 0 {
		return ""
	}
	sum := sha256.Sum256([]byte(strings.Join(fields, " ")))
	return hex.EncodeToString(sum[:8])
}

// truncatedToolArgPathRe 兜底提取因 >2048B 硬截断而破坏 JSON 结构的 Write/Edit 顶层路径字段，
// 前置边界 (?:^|[{,\s]) 避免误匹配嵌入在代码正文字符串中转义过的 \"path\" 字段。
var truncatedToolArgPathRe = regexp.MustCompile(`(?:^|[{,\s])"(?:file_path|path|target_file|absolute_path|file)"\s*:\s*"((?:[^"\\]|\\.)+)"`)

func extractTouchedPaths(ev core.RunnerEvent, workDir string) []string {
	var paths []string
	args := strings.TrimSpace(ev.ToolArgs)
	if strings.HasPrefix(args, "{") {
		paths = append(paths, extractPathFromToolArgs(args, workDir)...)
	}
	for _, line := range strings.Split(args, "\n") {
		trimmed := strings.TrimSpace(line)
		var raw string
		switch {
		case strings.HasPrefix(trimmed, "+++ b/"):
			raw = strings.TrimPrefix(trimmed, "+++ b/")
		case strings.HasPrefix(trimmed, "--- a/"):
			raw = strings.TrimPrefix(trimmed, "--- a/")
		}
		if clean := normalizeTouchedPath(raw, workDir); clean != "" {
			paths = append(paths, clean)
		}
	}
	return mergePaths(nil, paths)
}

func extractPathFromToolArgs(args, workDir string) []string {
	var paths []string
	var obj struct {
		Path         string   `json:"path"`
		File         string   `json:"file"`
		FilePath     string   `json:"file_path"`
		TargetFile   string   `json:"target_file"`
		AbsolutePath string   `json:"absolute_path"`
		Paths        []string `json:"paths"`
	}
	if json.Unmarshal([]byte(args), &obj) == nil {
		for _, p := range append([]string{obj.Path, obj.File, obj.FilePath, obj.TargetFile, obj.AbsolutePath}, obj.Paths...) {
			if clean := normalizeTouchedPath(p, workDir); clean != "" {
				paths = append(paths, clean)
			}
		}
		return paths
	}
	// JSON 因大文件写入被驱动硬截断时，使用轻量正则精准提取路径字段并统一经 workDir 相对化过滤。
	for _, m := range truncatedToolArgPathRe.FindAllStringSubmatch(args, -1) {
		if len(m) < 2 {
			continue
		}
		raw := m[1]
		if unquoted, err := strconv.Unquote(`"` + raw + `"`); err == nil {
			raw = unquoted
		}
		if clean := normalizeTouchedPath(raw, workDir); clean != "" {
			paths = append(paths, clean)
		}
	}
	return paths
}

func normalizeTouchedPaths(rawPaths []string, workDir string) []string {
	if len(rawPaths) == 0 {
		return nil
	}
	out := make([]string, 0, len(rawPaths))
	for _, p := range rawPaths {
		if clean := normalizeTouchedPath(p, workDir); clean != "" {
			out = append(out, clean)
		}
	}
	return mergePaths(nil, out)
}

// normalizeTouchedPath 将工具调用或 diff 中提取的文件路径统一相对化到 Agent 的 workDir，
// 彻底过滤 workDir 之外的只读配置/内部路径与 .git/ 内部元数据锁文件，消除绝对与相对路径重复。
func normalizeTouchedPath(raw, workDir string) string {
	p := strings.TrimSpace(raw)
	if p == "" || p == "/dev/null" {
		return ""
	}
	if isGitMetadataPath(p) {
		return ""
	}
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			p = filepath.Join(home, p[2:])
		} else {
			return ""
		}
	}

	wd := strings.TrimSpace(workDir)
	if filepath.IsAbs(p) {
		if wd == "" {
			return ""
		}
		rel, ok := relativizeWithinDir(wd, p)
		if !ok || isGitMetadataPath(rel) {
			return ""
		}
		return rel
	}

	cleaned := filepath.ToSlash(filepath.Clean(p))
	cleaned = strings.TrimPrefix(cleaned, "./")
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || isGitMetadataPath(cleaned) {
		return ""
	}
	return cleaned
}

// isGitMetadataPath 识别 .git 内部目录与常见 Git 锁/状态文件（index.lock/ORIG_HEAD/COMMIT_EDITMSG/FETCH_HEAD 等），
// 防止观测器将 Git 内部元数据噪音误记为 Agent 业务改动文件。
func isGitMetadataPath(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	norm := strings.ReplaceAll(trimmed, "\\", "/")
	norm = strings.TrimPrefix(norm, "/")
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".git" {
			return true
		}
	}
	base := filepath.Base(norm)
	switch base {
	case "index.lock", "ORIG_HEAD", "COMMIT_EDITMSG", "FETCH_HEAD",
		"MERGE_HEAD", "MERGE_MSG", "CHERRY_PICK_HEAD", "REVERT_HEAD", "HEAD.lock":
		return true
	}
	return false
}

func relativizeWithinDir(baseDir, absPath string) (string, bool) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return "", false
	}
	absBase = filepath.Clean(absBase)
	absTarget := filepath.Clean(absPath)

	if rel, ok := strictRelPath(absBase, absTarget); ok {
		return rel, true
	}

	// 兼容 /tmp、/var 等软链接工作区路径：解析真实目录后再做一次严格包含校验。
	realBase, err := filepath.EvalSymlinks(absBase)
	if err != nil || realBase == absBase {
		return "", false
	}
	realTarget := evalPathWithMissingLeaf(absTarget)
	return strictRelPath(filepath.Clean(realBase), filepath.Clean(realTarget))
}

func strictRelPath(baseDir, targetPath string) (string, bool) {
	rel, err := filepath.Rel(baseDir, targetPath)
	if err != nil {
		return "", false
	}
	rel = filepath.ToSlash(filepath.Clean(rel))
	if rel == "" || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return "", false
	}
	return rel, true
}

func evalPathWithMissingLeaf(absPath string) string {
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		return resolved
	}
	var tail []string
	cur := absPath
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return absPath
		}
		tail = append(tail, filepath.Base(cur))
		if resolved, err := filepath.EvalSymlinks(parent); err == nil {
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, resolved)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...)
		}
		cur = parent
	}
}

func mergePaths(existing, incoming []string) []string {
	if len(existing) == 0 && len(incoming) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(existing)+len(incoming))
	out := make([]string, 0, len(existing)+len(incoming))
	for _, list := range [][]string{existing, incoming} {
		for _, p := range list {
			if p == "" || isGitMetadataPath(p) {
				continue
			}
			if _, ok := seen[p]; !ok {
				seen[p] = struct{}{}
				out = append(out, p)
			}
		}
	}
	slices.Sort(out)
	const maxTrackedPaths = 128
	if len(out) > maxTrackedPaths {
		out = out[:maxTrackedPaths]
	}
	return out
}

func isLinkedWorktree(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(dir, ".git"))
	return err == nil && !info.IsDir()
}
