// Package arbiter 实现 NERV vNext 的三层旁路腐化监测、反套娃成本硬护栏
// 与 Fresh Arbiter 白纸动态裁决及脏 Worktree 地面真相换血协议。
// 本包仅依赖 Go 标准库、vnext/core 与 vnext/skills，严禁引入旧仓模块或第三方依赖。
package arbiter

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	// DefaultCompactThreshold 为 L1 原生 Compact 衰老基线默认阈值。
	DefaultCompactThreshold = 2
	// DefaultAgeTurnThreshold 为 L1 代理指标回合数衰老基线默认阈值。
	DefaultAgeTurnThreshold = 25
	// DefaultErrorStreakThreshold 为 L2 同命令+错误指纹连撞默认阈值。
	DefaultErrorStreakThreshold = 3
	// DefaultOscillationThreshold 为 L2 同文件连续反复改写默认阈值。
	DefaultOscillationThreshold = 3
	// DefaultSoftTurnBudget 为 L2 默认软回合预算上限。
	DefaultSoftTurnBudget = 30
	// DefaultSoftDurationBudget 为 L2 默认软时长预算上限。
	DefaultSoftDurationBudget = 20 * time.Minute
	// DefaultStallDuration 为判定无新有效产出的默认停滞时长。
	DefaultStallDuration = 10 * time.Minute
	// DefaultStallTurns 为软回合超限时判定无新产出的最小连续无进展回合数。
	DefaultStallTurns = 3
	// DefaultAuditDuration 为 L3 定期外部抽检默认软时长阈值。
	DefaultAuditDuration = 20 * time.Minute
	// DefaultMaxRecentErrors 为单个 Agent 保留的最近客观报错证据上限。
	DefaultMaxRecentErrors = 5

	maxTrackedTouchedPaths = 128
	maxRawErrorBytes       = 512
)

// SignalLayer 标识三层旁路腐化监测中的信号层级。
type SignalLayer string

const (
	SignalLayerL1 SignalLayer = "L1"
	SignalLayerL2 SignalLayer = "L2"
	SignalLayerL3 SignalLayer = "L3"
)

// SignalKind 标识具体的客观旁路触发信号类别。
type SignalKind string

const (
	SignalAgingCompact    SignalKind = "aging_compact"
	SignalAgingTurns      SignalKind = "aging_turns"
	SignalErrorStreak     SignalKind = "error_streak"
	SignalEditOscillation SignalKind = "edit_oscillation"
	SignalBudgetStalled   SignalKind = "budget_stalled"
	SignalContextOverflow SignalKind = "context_overflow"
	SignalLimitReached    SignalKind = "limit_reached"
	SignalAbnormalExit    SignalKind = "abnormal_exit"
	SignalPeriodicAudit   SignalKind = "periodic_audit"
)

// Signal 描述一条可序列化的客观旁路健康信号。
type Signal struct {
	Layer      SignalLayer `json:"layer"`
	Kind       SignalKind  `json:"kind"`
	Detail     string      `json:"detail"`
	Hard       bool        `json:"hard,omitempty"`
	ObservedAt time.Time   `json:"observed_at"`
}

// ErrorEvidence 记录单条客观错误事实（命令、归一化指纹、原始报错摘录与时间）。
type ErrorEvidence struct {
	Command     string    `json:"command,omitempty"`
	Fingerprint string    `json:"fingerprint"`
	RawError    string    `json:"raw_error"`
	ObservedAt  time.Time `json:"observed_at"`
}

// Alert 表示旁路监测器向 Guard 与 Fresh Arbiter 发起的一次客观告警。
type Alert struct {
	SwarmID         string                `json:"swarm_id"`
	SliceID         string                `json:"slice_id"`
	AgentID         string                `json:"agent_id"`
	AgentName       string                `json:"agent_name"`
	AgentRole       core.AgentRole        `json:"agent_role"`
	Harness         string                `json:"harness,omitempty"`
	Signals         []Signal              `json:"signals"`
	Hard            bool                  `json:"hard,omitempty"`
	AgeTurns        int                   `json:"age_turns"`
	StartedAt       time.Time             `json:"started_at"`
	ObservedAt      time.Time             `json:"observed_at"`
	Footprint       core.ContextFootprint `json:"footprint"`
	RecentErrors    []ErrorEvidence       `json:"recent_errors,omitempty"`
	OscillatingPath string                `json:"oscillating_path,omitempty"`
	DonePosted      bool                  `json:"done_posted,omitempty"`
}

// AgentMeta 描述被监测 Agent 的身份、切片归属与工作区基线信息。
type AgentMeta struct {
	SwarmID        string
	SliceID        string
	AgentID        string
	AgentName      string
	Role           core.AgentRole
	Harness        string
	WorkDir        string
	WorktreeBranch string
	BaseCommit     string
	OriginalBrief  string
	StartedAt      time.Time
}

// ProgressReport 描述一次客观有效进展（新 diff、新产出对象或通过验证测试）。
type ProgressReport struct {
	Kind         string
	ArtifactURI  string
	TouchedPaths []string
	ObservedAt   time.Time
}

// MonitorConfig 配置三层旁路腐化监测的各项软硬阈值。
type MonitorConfig struct {
	CompactThreshold     int
	AgeTurnThreshold     int
	ErrorStreakThreshold int
	OscillationThreshold int
	SoftTurnBudget       int
	SoftDurationBudget   time.Duration
	StallDuration        time.Duration
	StallTurns           int
	AuditDuration        time.Duration
	MaxRecentErrors      int
	Now                  func() time.Time
}

// DefaultMonitorConfig 返回批准规范定义的默认三层监测配置。
func DefaultMonitorConfig() MonitorConfig {
	return MonitorConfig{
		CompactThreshold:     DefaultCompactThreshold,
		AgeTurnThreshold:     DefaultAgeTurnThreshold,
		ErrorStreakThreshold: DefaultErrorStreakThreshold,
		OscillationThreshold: DefaultOscillationThreshold,
		SoftTurnBudget:       DefaultSoftTurnBudget,
		SoftDurationBudget:   DefaultSoftDurationBudget,
		StallDuration:        DefaultStallDuration,
		StallTurns:           DefaultStallTurns,
		AuditDuration:        DefaultAuditDuration,
		MaxRecentErrors:      DefaultMaxRecentErrors,
		Now:                  time.Now,
	}
}

func normalizeMonitorConfig(cfg MonitorConfig) (MonitorConfig, error) {
	def := DefaultMonitorConfig()
	if cfg.CompactThreshold < 0 || cfg.AgeTurnThreshold < 0 || cfg.ErrorStreakThreshold < 0 ||
		cfg.OscillationThreshold < 0 || cfg.SoftTurnBudget < 0 || cfg.SoftDurationBudget < 0 ||
		cfg.StallDuration < 0 || cfg.StallTurns < 0 || cfg.AuditDuration < 0 || cfg.MaxRecentErrors < 0 {
		return MonitorConfig{}, fmt.Errorf("%w: MonitorConfig 阈值不能为负数", core.ErrInvalidArgument)
	}
	if cfg.CompactThreshold == 0 {
		cfg.CompactThreshold = def.CompactThreshold
	}
	if cfg.AgeTurnThreshold == 0 {
		cfg.AgeTurnThreshold = def.AgeTurnThreshold
	}
	if cfg.ErrorStreakThreshold == 0 {
		cfg.ErrorStreakThreshold = def.ErrorStreakThreshold
	}
	if cfg.OscillationThreshold == 0 {
		cfg.OscillationThreshold = def.OscillationThreshold
	}
	if cfg.SoftTurnBudget == 0 {
		cfg.SoftTurnBudget = def.SoftTurnBudget
	}
	if cfg.SoftDurationBudget == 0 {
		cfg.SoftDurationBudget = def.SoftDurationBudget
	}
	if cfg.StallDuration == 0 {
		cfg.StallDuration = min(def.StallDuration, cfg.SoftDurationBudget)
	}
	if cfg.StallTurns == 0 {
		cfg.StallTurns = def.StallTurns
	}
	if cfg.AuditDuration == 0 {
		cfg.AuditDuration = def.AuditDuration
	}
	if cfg.MaxRecentErrors == 0 {
		cfg.MaxRecentErrors = def.MaxRecentErrors
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return cfg, nil
}

type agentTrack struct {
	meta AgentMeta
	fp   core.ContextFootprint

	startedAt                time.Time
	lastEffectiveProgressAt  time.Time
	turnsSinceEffectiveProg  int
	softTurnBudget           int
	softDurationBudget       time.Duration
	auditAnchor              time.Time
	lastStallAlertAt         time.Time
	lastErrorCommand         string
	turnHadError             bool
	donePosted               bool
	doneAt                   time.Time
	exited                   bool
	hardTriggered            bool
	recentErrors             []ErrorEvidence
	artifactRefs             []string
	lastDiffSignature        string
	seenDiffSignatures       map[string]int
	lastEditedPath           string
	consecutiveSamePathEdits int
	pathEditsSinceProgress   map[string]int
	pathHasRevert            map[string]bool
	pathContentHashes        map[string][]string
	oscillatingPath          string
	oscillationDetected      bool
}

// Monitor 消费 core.RunnerEvent 与客观差异快照，维护单 Agent 健康轨迹并产出三层告警信号。
// 严格遵守：不伪造 CompactCount/FillRatio（未收到原生事件恒保持 nil）、永不监测 Arbiter 角色。
type Monitor struct {
	cfg MonitorConfig

	mu         sync.Mutex
	agents     map[string]*agentTrack
	swarmGoals map[string]string
}

// NewMonitor 创建三层旁路腐化监测器。
func NewMonitor(cfg MonitorConfig) (*Monitor, error) {
	norm, err := normalizeMonitorConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Monitor{
		cfg:        norm,
		agents:     make(map[string]*agentTrack),
		swarmGoals: make(map[string]string),
	}, nil
}

func monitorAgentKey(swarmID, agentName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + strings.ToLower(strings.TrimSpace(agentName))
}

// SetSwarmGoal 记录指定蜂群的原始顶层目标，供 Ground-Truth Pack 组装器使用。
func (m *Monitor) SetSwarmGoal(swarmID, goal string) {
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return
	}
	m.mu.Lock()
	m.swarmGoals[id] = strings.TrimSpace(goal)
	m.mu.Unlock()
}

// SwarmGoal 返回指定蜂群登记的原始顶层目标。
func (m *Monitor) SwarmGoal(swarmID string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.swarmGoals[strings.TrimSpace(swarmID)]
}

// RegisterAgent 注册或重置被监测 Agent 的初始轨迹；若角色为 Arbiter 则按防递归铁律直接忽略。
func (m *Monitor) RegisterAgent(meta AgentMeta) {
	if meta.Role == core.AgentRoleArbiter {
		return
	}
	swarmID := strings.TrimSpace(meta.SwarmID)
	name := strings.TrimSpace(meta.AgentName)
	if swarmID == "" || name == "" {
		return
	}
	now := meta.StartedAt.UTC()
	if now.IsZero() {
		now = m.cfg.Now().UTC()
	}
	meta.SwarmID = swarmID
	meta.AgentName = name
	if strings.TrimSpace(meta.SliceID) == "" {
		meta.SliceID = strings.ToLower(name)
	}
	if !meta.Role.Valid() {
		meta.Role = core.AgentRoleWorker
	}
	meta.StartedAt = now

	track := &agentTrack{
		meta:                    meta,
		fp:                      core.ContextFootprint{Badge: core.HealthBadgeFresh},
		startedAt:               now,
		lastEffectiveProgressAt: now,
		softTurnBudget:          m.cfg.SoftTurnBudget,
		softDurationBudget:      m.cfg.SoftDurationBudget,
		auditAnchor:             now,
		seenDiffSignatures:      make(map[string]int),
		pathEditsSinceProgress:  make(map[string]int),
		pathHasRevert:           make(map[string]bool),
		pathContentHashes:       make(map[string][]string),
	}
	for _, uri := range extractArtifactURIs(meta.OriginalBrief) {
		track.artifactRefs = appendUniqueString(track.artifactRefs, uri)
	}

	m.mu.Lock()
	m.agents[monitorAgentKey(swarmID, name)] = track
	m.mu.Unlock()
}

// UnregisterAgent 移除已终止 Agent 的活跃监测轨迹，避免后续进程退出事件误触发。
func (m *Monitor) UnregisterAgent(swarmID, agentName string) {
	m.mu.Lock()
	delete(m.agents, monitorAgentKey(swarmID, agentName))
	m.mu.Unlock()
}

// MarkDonePosted 标记指定成员已通过 post(done=true) 正式结单；
// 已结单待机期间不触发停滞或定期抽检告警，正常退出将静默归档不误报 SignalAbnormalExit，
// 下次新回合启动时自动扣除空闲待机时长并重置结单状态。
func (m *Monitor) MarkDonePosted(swarmID, agentName string) {
	m.mu.Lock()
	if tr := m.agents[monitorAgentKey(swarmID, agentName)]; tr != nil {
		tr.donePosted = true
		tr.doneAt = m.cfg.Now().UTC()
	}
	m.mu.Unlock()
}

// RuntimeStatus 返回指定成员当前的客观进程存活态与结单状态。
func (m *Monitor) RuntimeStatus(swarmID, agentName string) (alive bool, donePosted bool, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, exists := m.agents[monitorAgentKey(swarmID, agentName)]
	if !exists {
		return false, false, false
	}
	return !tr.exited, tr.donePosted, true
}

// AgentSnapshot 返回指定 Agent 当前登记的元数据快照。
func (m *Monitor) AgentSnapshot(swarmID, agentName string) (AgentMeta, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.agents[monitorAgentKey(swarmID, agentName)]
	if !ok {
		return AgentMeta{}, false
	}
	return tr.meta, true
}

// Footprint 返回指定 Agent 的客观 ContextFootprint 深拷贝快照（绝不伪造未知指标）。
func (m *Monitor) Footprint(swarmID, agentName string) (core.ContextFootprint, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.agents[monitorAgentKey(swarmID, agentName)]
	if !ok {
		return core.ContextFootprint{}, false
	}
	return cloneFootprint(tr.fp), true
}

// RecentErrors 返回指定 Agent 最近保留的客观错误证据拷贝（最多 MaxRecentErrors 条）。
func (m *Monitor) RecentErrors(swarmID, agentName string) []ErrorEvidence {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.agents[monitorAgentKey(swarmID, agentName)]
	if !ok || len(tr.recentErrors) == 0 {
		return nil
	}
	return slices.Clone(tr.recentErrors)
}

// ArtifactRefs 返回监测轨迹中记录的客观 artifact:// 指针列表拷贝。
func (m *Monitor) ArtifactRefs(swarmID, agentName string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr, ok := m.agents[monitorAgentKey(swarmID, agentName)]
	if !ok || len(tr.artifactRefs) == 0 {
		return nil
	}
	return slices.Clone(tr.artifactRefs)
}

// RecordProgress 记录一次明确的客观有效进展（新对象/有效提交/测试通过），重置震荡与停滞计时。
func (m *Monitor) RecordProgress(swarmID, agentName string, report ProgressReport) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.agents[monitorAgentKey(swarmID, agentName)]
	if tr == nil || tr.meta.Role == core.AgentRoleArbiter {
		return
	}
	at := report.ObservedAt.UTC()
	if at.IsZero() {
		at = m.cfg.Now().UTC()
	}
	tr.markEffectiveProgressLocked(at)
	if len(report.TouchedPaths) > 0 {
		tr.fp.TouchedPaths = mergeTrackedPaths(tr.fp.TouchedPaths, report.TouchedPaths)
	}
	if uri := strings.TrimSpace(report.ArtifactURI); uri != "" {
		if sha, err := core.ParseArtifactURI(uri); err == nil {
			tr.artifactRefs = appendUniqueString(tr.artifactRefs, core.ArtifactURI(sha))
		}
	}
	tr.fp.Badge = tr.computeBadgeLocked(m.cfg)
}

// ExtendBudget 在 Arbiter 作出 continue 裁决后顺延该 Agent 的软回合与软时长预算并刷新 L3 抽检锚点。
func (m *Monitor) ExtendBudget(swarmID, agentName string, extraTurns int, extraDuration time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.agents[monitorAgentKey(swarmID, agentName)]
	if tr == nil {
		return
	}
	now := m.cfg.Now().UTC()
	if extraTurns > 0 {
		tr.softTurnBudget = max(tr.softTurnBudget, tr.fp.AgeTurns) + extraTurns
	}
	if extraDuration > 0 {
		elapsed := max(now.Sub(tr.startedAt), time.Duration(0))
		tr.softDurationBudget = max(tr.softDurationBudget, elapsed) + extraDuration
	}
	tr.auditAnchor = now
	tr.lastStallAlertAt = now
	tr.turnsSinceEffectiveProg = 0
}

// RecordDiffStat 消费一次客观 WorktreeManager.DiffStat 摘要，判定是否有净增量进展或回滚震荡。
func (m *Monitor) RecordDiffStat(swarmID, agentName string, diff core.WorktreeDiff) (*Alert, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.agents[monitorAgentKey(swarmID, agentName)]
	if tr == nil || tr.meta.Role == core.AgentRoleArbiter {
		return nil, false
	}
	now := m.cfg.Now().UTC()
	if len(diff.ChangedFiles) > 0 {
		tr.fp.TouchedPaths = mergeTrackedPaths(tr.fp.TouchedPaths, diff.ChangedFiles)
	}

	sig := fmt.Sprintf("%s|+%d|-%d|%v", strings.Join(diff.ChangedFiles, ","), diff.Insertions, diff.Deletions, diff.Dirty)
	var triggers []Signal
	if sig != tr.lastDiffSignature {
		if prevCount := tr.seenDiffSignatures[sig]; prevCount > 0 && len(diff.ChangedFiles) <= 1 {
			// diff 回到历史状态且仅在单文件范围内来回变更，记为回滚震荡信号。
			target := tr.lastEditedPath
			if target == "" && len(diff.ChangedFiles) == 1 {
				target = normalizePath(diff.ChangedFiles[0])
			}
			if target != "" {
				tr.pathHasRevert[target] = true
				tr.pathEditsSinceProgress[target]++
				if tr.pathEditsSinceProgress[target] >= 2 {
					tr.oscillatingPath = target
					tr.oscillationDetected = true
					triggers = append(triggers, Signal{
						Layer:      SignalLayerL2,
						Kind:       SignalEditOscillation,
						Detail:     fmt.Sprintf("文件 %s 的工作树 diff 反复回退至历史状态", target),
						ObservedAt: now,
					})
				}
			}
		} else if diff.Dirty && (diff.Insertions > 0 || diff.Deletions > 0 || len(diff.ChangedFiles) > 0) {
			// 新出现的非空差异记为有效进展。
			tr.markEffectiveProgressLocked(now)
		}
		tr.lastDiffSignature = sig
		tr.seenDiffSignatures[sig]++
	}

	tr.fp.Badge = tr.computeBadgeLocked(m.cfg)
	if len(triggers) == 0 {
		return nil, false
	}
	return tr.buildAlertLocked(m.cfg, triggers, now), true
}

// Observe 消费单条标准化 core.RunnerEvent，更新客观 ContextFootprint 并在命中 L2/L3 时返回告警。
// 注意：纯 L1 衰老信号（如原生 Auto-Compact >= 2）仅更新标牌并作为上下文基线，不单独触发强杀告警。
func (m *Monitor) Observe(swarmID, agentName string, ev core.RunnerEvent) (*Alert, bool) {
	swarmID = strings.TrimSpace(swarmID)
	agentName = strings.TrimSpace(agentName)
	if swarmID == "" || agentName == "" {
		return nil, false
	}

	observed := ev.ObservedAt.UTC()
	if observed.IsZero() {
		observed = m.cfg.Now().UTC()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	key := monitorAgentKey(swarmID, agentName)
	tr := m.agents[key]
	if tr == nil {
		// 未追踪或已主动注销的成员收到退出事件时绝不复活僵尸轨迹；名称显式为 arbiter 时直接拒绝。
		if ev.Kind == core.RunnerEventExited || strings.HasPrefix(strings.ToLower(agentName), "arbiter") {
			return nil, false
		}
		tr = &agentTrack{
			meta: AgentMeta{
				SwarmID:   swarmID,
				SliceID:   strings.ToLower(agentName),
				AgentID:   ev.AgentID,
				AgentName: agentName,
				Role:      core.AgentRoleWorker,
				Harness:   ev.Harness,
				StartedAt: observed,
			},
			fp:                      core.ContextFootprint{Badge: core.HealthBadgeFresh},
			startedAt:               observed,
			lastEffectiveProgressAt: observed,
			softTurnBudget:          m.cfg.SoftTurnBudget,
			softDurationBudget:      m.cfg.SoftDurationBudget,
			auditAnchor:             observed,
			seenDiffSignatures:      make(map[string]int),
			pathEditsSinceProgress:  make(map[string]int),
			pathHasRevert:           make(map[string]bool),
			pathContentHashes:       make(map[string][]string),
		}
		m.agents[key] = tr
	}
	if tr.meta.Role == core.AgentRoleArbiter {
		return nil, false
	}
	if tr.meta.AgentID != "" && ev.AgentID != "" && tr.meta.AgentID != ev.AgentID {
		return nil, false
	}
	if tr.meta.Harness == "" && ev.Harness != "" {
		tr.meta.Harness = ev.Harness
	}

	for _, uri := range extractArtifactURIs(ev.Text) {
		tr.artifactRefs = appendUniqueString(tr.artifactRefs, uri)
	}

	var triggers []Signal
	switch ev.Kind {
	case core.RunnerEventTurnStarted:
		tr.turnHadError = false
		if tr.donePosted && !tr.doneAt.IsZero() {
			idleDur := max(observed.Sub(tr.doneAt), time.Duration(0))
			tr.softDurationBudget += idleDur
			tr.auditAnchor = tr.auditAnchor.Add(idleDur)
			tr.lastEffectiveProgressAt = observed
			tr.turnsSinceEffectiveProg = 0
		}
		tr.donePosted = false
		tr.doneAt = time.Time{}
		tr.exited = false

	case core.RunnerEventTurnDone:
		tr.fp.AgeTurns++
		tr.turnsSinceEffectiveProg++
		ts := observed
		tr.fp.LastProgressAt = &ts
		if !tr.turnHadError {
			tr.fp.ErrorStreak = 0
			tr.fp.LastErrorFingerprint = ""
			tr.lastErrorCommand = ""
		}
		tr.turnHadError = false
		triggers = append(triggers, tr.checkBudgetAndAuditLocked(m.cfg, observed)...)

	case core.RunnerEventTurnFailed:
		tr.fp.AgeTurns++
		tr.turnsSinceEffectiveProg++
		tr.turnHadError = true
		if hardSig, ok := classifyHardError(ev.Error, observed); ok {
			tr.hardTriggered = true
			tr.recordErrorLocked(m.cfg, tr.lastErrorCommand, ev.Error, observed)
			triggers = append(triggers, hardSig)
		} else {
			if streakSig, ok := tr.recordErrorLocked(m.cfg, tr.lastErrorCommand, ev.Error, observed); ok {
				triggers = append(triggers, streakSig)
			}
		}
		triggers = append(triggers, tr.checkBudgetAndAuditLocked(m.cfg, observed)...)

	case core.RunnerEventToolCall:
		paths := extractPathsFromToolEvent(ev)
		if len(paths) > 0 {
			tr.fp.TouchedPaths = mergeTrackedPaths(tr.fp.TouchedPaths, paths)
		}
		cmd := extractCommandFromToolEvent(ev)
		if strings.TrimSpace(ev.Error) != "" {
			tr.turnHadError = true
			if hardSig, ok := classifyHardError(ev.Error, observed); ok {
				tr.hardTriggered = true
				tr.recordErrorLocked(m.cfg, cmd, ev.Error, observed)
				triggers = append(triggers, hardSig)
			} else if streakSig, ok := tr.recordErrorLocked(m.cfg, cmd, ev.Error, observed); ok {
				triggers = append(triggers, streakSig)
			}
		} else {
			ts := observed
			tr.fp.LastProgressAt = &ts
			if isVerificationCommand(ev.ToolName, cmd) {
				// 测试或构建命令成功视为正增量进展，清空错误连撞与震荡计数。
				tr.markEffectiveProgressLocked(observed)
				tr.fp.ErrorStreak = 0
				tr.fp.LastErrorFingerprint = ""
				tr.lastErrorCommand = ""
			} else if cmd != "" && tr.lastErrorCommand != "" && normalizeCommand(cmd) == tr.lastErrorCommand {
				tr.fp.ErrorStreak = 0
				tr.fp.LastErrorFingerprint = ""
				tr.lastErrorCommand = ""
			}
			if oscSig, ok := tr.recordEditActivityLocked(m.cfg, ev, paths, observed); ok {
				triggers = append(triggers, oscSig)
			}
		}

	case core.RunnerEventCompacted:
		// 严格仅消费驱动真实原生 CompactCount 指针，绝不伪造。
		if ev.CompactCount != nil && *ev.CompactCount >= 0 {
			v := *ev.CompactCount
			tr.fp.CompactCount = &v
			triggers = append(triggers, tr.checkBudgetAndAuditLocked(m.cfg, observed)...)
		}

	case core.RunnerEventUsage:
		// 严格仅消费驱动真实原生 FillRatio 指针，绝不凭文本长度估算。
		if ev.FillRatio != nil && *ev.FillRatio >= 0 && *ev.FillRatio <= 1 {
			v := *ev.FillRatio
			tr.fp.FillRatio = &v
		}

	case core.RunnerEventExited:
		tr.exited = true
		if tr.donePosted {
			// 已通过 post(done=true) 正式结单后的正常退出：静默归档，绝不误报 SignalAbnormalExit。
			delete(m.agents, key)
			return nil, false
		}
		if ev.ExitCode != 0 || strings.TrimSpace(ev.Error) != "" {
			tr.hardTriggered = true
			detail := strings.TrimSpace(ev.Error)
			if detail == "" {
				detail = fmt.Sprintf("进程异常退出 exit_code=%d", ev.ExitCode)
			}
			tr.recordErrorLocked(m.cfg, "process", detail, observed)
			triggers = append(triggers, Signal{
				Layer:      SignalLayerL2,
				Kind:       SignalAbnormalExit,
				Detail:     detail,
				Hard:       true,
				ObservedAt: observed,
			})
		}

	case core.RunnerEventOutputDelta:
		// 文本增量输出仅更新外部活动时间，不视为有效代码/测试进展，也不伪造 token 用量。
		ts := observed
		tr.fp.LastProgressAt = &ts
	}

	tr.fp.Badge = tr.computeBadgeLocked(m.cfg)
	if len(triggers) == 0 {
		return nil, false
	}
	return tr.buildAlertLocked(m.cfg, triggers, observed), true
}

// Evaluate 在指定时间点主动检查单个 Agent 是否命中时间类 L2（软时长超限停滞）或 L3（定期抽检）信号。
func (m *Monitor) Evaluate(swarmID, agentName string, at time.Time) (*Alert, bool) {
	if at.IsZero() {
		at = m.cfg.Now().UTC()
	} else {
		at = at.UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.agents[monitorAgentKey(swarmID, agentName)]
	if tr == nil || tr.meta.Role == core.AgentRoleArbiter {
		return nil, false
	}
	triggers := tr.checkBudgetAndAuditLocked(m.cfg, at)
	tr.fp.Badge = tr.computeBadgeLocked(m.cfg)
	if len(triggers) == 0 {
		return nil, false
	}
	return tr.buildAlertLocked(m.cfg, triggers, at), true
}

// EvaluateAll 扫描全部活跃非 Arbiter 成员，返回所有在 at 时刻命中 L2/L3 信号的新告警。
func (m *Monitor) EvaluateAll(at time.Time) []Alert {
	if at.IsZero() {
		at = m.cfg.Now().UTC()
	} else {
		at = at.UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	var alerts []Alert
	for _, tr := range m.agents {
		if tr.meta.Role == core.AgentRoleArbiter {
			continue
		}
		triggers := tr.checkBudgetAndAuditLocked(m.cfg, at)
		tr.fp.Badge = tr.computeBadgeLocked(m.cfg)
		if len(triggers) > 0 {
			alerts = append(alerts, *tr.buildAlertLocked(m.cfg, triggers, at))
		}
	}
	return alerts
}

// ComputeHealthBadge 根据客观 ContextFootprint 与配置阈值计算确定性健康标牌。
func ComputeHealthBadge(fp core.ContextFootprint, cfg MonitorConfig) core.HealthBadge {
	norm, err := normalizeMonitorConfig(cfg)
	if err != nil {
		norm = DefaultMonitorConfig()
	}
	if fp.ErrorStreak >= norm.ErrorStreakThreshold ||
		fp.AgeTurns >= norm.AgeTurnThreshold ||
		(fp.CompactCount != nil && *fp.CompactCount >= norm.CompactThreshold) ||
		(fp.FillRatio != nil && *fp.FillRatio >= 0.85) {
		return core.HealthBadgeStale
	}
	if fp.ErrorStreak >= 2 ||
		fp.AgeTurns >= 12 ||
		(fp.CompactCount != nil && *fp.CompactCount >= 1) ||
		(fp.FillRatio != nil && *fp.FillRatio >= 0.65) {
		return core.HealthBadgeAging
	}
	if fp.AgeTurns >= 5 || len(fp.TouchedPaths) > 0 || (fp.FillRatio != nil && *fp.FillRatio >= 0.35) {
		return core.HealthBadgeWarm
	}
	return core.HealthBadgeFresh
}

func (tr *agentTrack) computeBadgeLocked(cfg MonitorConfig) core.HealthBadge {
	if tr.hardTriggered || tr.oscillationDetected {
		return core.HealthBadgeStale
	}
	return ComputeHealthBadge(tr.fp, cfg)
}

func (tr *agentTrack) markEffectiveProgressLocked(at time.Time) {
	ts := at
	tr.fp.LastProgressAt = &ts
	tr.lastEffectiveProgressAt = at
	tr.turnsSinceEffectiveProg = 0
	tr.lastEditedPath = ""
	tr.consecutiveSamePathEdits = 0
	tr.oscillatingPath = ""
	tr.oscillationDetected = false
	clear(tr.pathEditsSinceProgress)
	clear(tr.pathHasRevert)
	clear(tr.pathContentHashes)
}

func (tr *agentTrack) recordErrorLocked(cfg MonitorConfig, command, rawErr string, observed time.Time) (Signal, bool) {
	normCmd := normalizeCommand(command)
	fp := NormalizeErrorFingerprint(normCmd, rawErr)
	if fp == "" {
		return Signal{}, false
	}
	if tr.fp.LastErrorFingerprint == fp {
		tr.fp.ErrorStreak++
	} else {
		tr.fp.LastErrorFingerprint = fp
		tr.fp.ErrorStreak = 1
	}
	tr.lastErrorCommand = normCmd

	ev := ErrorEvidence{
		Command:     normCmd,
		Fingerprint: fp,
		RawError:    trimStringBytes(strings.TrimSpace(rawErr), maxRawErrorBytes),
		ObservedAt:  observed,
	}
	tr.recentErrors = append(tr.recentErrors, ev)
	if len(tr.recentErrors) > cfg.MaxRecentErrors {
		tr.recentErrors = append([]ErrorEvidence(nil), tr.recentErrors[len(tr.recentErrors)-cfg.MaxRecentErrors:]...)
	}

	if tr.fp.ErrorStreak >= cfg.ErrorStreakThreshold {
		return Signal{
			Layer:      SignalLayerL2,
			Kind:       SignalErrorStreak,
			Detail:     fmt.Sprintf("同命令+错误指纹 %s 连续命中 %d 次（命令=%s）", fp, tr.fp.ErrorStreak, firstNonEmpty(normCmd, "unknown")),
			ObservedAt: observed,
		}, true
	}
	return Signal{}, false
}

func (tr *agentTrack) recordEditActivityLocked(cfg MonitorConfig, ev core.RunnerEvent, paths []string, observed time.Time) (Signal, bool) {
	isEdit, isRevert := classifyEditTool(ev)
	if !isEdit && !isRevert {
		return Signal{}, false
	}
	if len(paths) == 0 {
		return Signal{}, false
	}

	contentHash := hashEditContent(ev.ToolArgs)
	for _, p := range paths {
		if p == tr.lastEditedPath {
			tr.consecutiveSamePathEdits++
		} else {
			tr.lastEditedPath = p
			tr.consecutiveSamePathEdits = 1
		}
		tr.pathEditsSinceProgress[p]++
		if isRevert {
			tr.pathHasRevert[p] = true
		}

		if contentHash != "" {
			hist := tr.pathContentHashes[p]
			// A -> B -> A 内容回环检测：出现非相邻重复内容哈希视为来回震荡。
			if len(hist) >= 2 && slices.Contains(hist[:len(hist)-1], contentHash) {
				tr.pathHasRevert[p] = true
			}
			hist = append(hist, contentHash)
			if len(hist) > 8 {
				hist = hist[len(hist)-8:]
			}
			tr.pathContentHashes[p] = hist
		}

		if tr.consecutiveSamePathEdits >= cfg.OscillationThreshold ||
			(tr.pathHasRevert[p] && tr.pathEditsSinceProgress[p] >= 2) {
			tr.oscillatingPath = p
			tr.oscillationDetected = true
			return Signal{
				Layer:      SignalLayerL2,
				Kind:       SignalEditOscillation,
				Detail:     fmt.Sprintf("文件 %s 在无正增量进展下发生来回改写/回滚震荡（连续=%d，累计=%d，回滚=%v）", p, tr.consecutiveSamePathEdits, tr.pathEditsSinceProgress[p], tr.pathHasRevert[p]),
				ObservedAt: observed,
			}, true
		}
	}
	return Signal{}, false
}

func (tr *agentTrack) checkBudgetAndAuditLocked(cfg MonitorConfig, now time.Time) []Signal {
	if tr.donePosted || tr.exited {
		return nil
	}
	var out []Signal
	elapsed := now.Sub(tr.startedAt)
	sinceProgress := now.Sub(tr.lastEffectiveProgressAt)

	turnBudgetExceeded := tr.fp.AgeTurns >= tr.softTurnBudget && tr.turnsSinceEffectiveProg >= cfg.StallTurns
	durBudgetExceeded := elapsed >= tr.softDurationBudget && sinceProgress >= cfg.StallDuration
	if (turnBudgetExceeded || durBudgetExceeded) && (tr.lastStallAlertAt.IsZero() || now.Sub(tr.lastStallAlertAt) >= cfg.StallDuration) {
		tr.lastStallAlertAt = now
		out = append(out, Signal{
			Layer: SignalLayerL2,
			Kind:  SignalBudgetStalled,
			Detail: fmt.Sprintf("软预算超限且自上次有效进展无新产出（age_turns=%d/%d, elapsed=%s/%s, since_progress=%s）",
				tr.fp.AgeTurns, tr.softTurnBudget, elapsed.Round(time.Second), tr.softDurationBudget.Round(time.Second), sinceProgress.Round(time.Second)),
			ObservedAt: now,
		})
	}

	// L3 定期外部抽检：已处于 L1 衰老基线（多次 Compact 或 age_turns>=25）且运行超过 AuditDuration。
	if tr.hasL1AgingLocked(cfg) && now.Sub(tr.auditAnchor) >= cfg.AuditDuration {
		tr.auditAnchor = now
		out = append(out, Signal{
			Layer:      SignalLayerL3,
			Kind:       SignalPeriodicAudit,
			Detail:     fmt.Sprintf("已达 L1 衰老基线且运行超过定期抽检阈值 %s，触发外部只读抽检", cfg.AuditDuration.Round(time.Second)),
			ObservedAt: now,
		})
	}

	return out
}

func (tr *agentTrack) hasL1AgingLocked(cfg MonitorConfig) bool {
	if tr.fp.CompactCount != nil && *tr.fp.CompactCount >= cfg.CompactThreshold {
		return true
	}
	return tr.fp.AgeTurns >= cfg.AgeTurnThreshold
}

func (tr *agentTrack) l1SignalsLocked(cfg MonitorConfig, at time.Time) []Signal {
	var out []Signal
	if tr.fp.CompactCount != nil && *tr.fp.CompactCount >= cfg.CompactThreshold {
		out = append(out, Signal{
			Layer:      SignalLayerL1,
			Kind:       SignalAgingCompact,
			Detail:     fmt.Sprintf("原生 Auto-Compact 次数已达 %d（基线阈值 %d）", *tr.fp.CompactCount, cfg.CompactThreshold),
			ObservedAt: at,
		})
	}
	if tr.fp.AgeTurns >= cfg.AgeTurnThreshold {
		out = append(out, Signal{
			Layer:      SignalLayerL1,
			Kind:       SignalAgingTurns,
			Detail:     fmt.Sprintf("累计会话回合数已达 %d（代理阈值 %d）", tr.fp.AgeTurns, cfg.AgeTurnThreshold),
			ObservedAt: at,
		})
	}
	return out
}

func (tr *agentTrack) buildAlertLocked(cfg MonitorConfig, triggers []Signal, at time.Time) *Alert {
	signals := append(tr.l1SignalsLocked(cfg, at), triggers...)
	hard := false
	for _, s := range signals {
		if s.Hard {
			hard = true
			break
		}
	}
	return &Alert{
		SwarmID:         tr.meta.SwarmID,
		SliceID:         tr.meta.SliceID,
		AgentID:         tr.meta.AgentID,
		AgentName:       tr.meta.AgentName,
		AgentRole:       tr.meta.Role,
		Harness:         tr.meta.Harness,
		Signals:         signals,
		Hard:            hard,
		AgeTurns:        tr.fp.AgeTurns,
		StartedAt:       tr.startedAt,
		ObservedAt:      at,
		Footprint:       cloneFootprint(tr.fp),
		RecentErrors:    slices.Clone(tr.recentErrors),
		OscillatingPath: tr.oscillatingPath,
		DonePosted:      tr.donePosted,
	}
}

var (
	reISO8601  = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}[tT ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[zZ]|[+-]\d{2}:?\d{2})?\b`)
	reHexAddr  = regexp.MustCompile(`\b0x[0-9a-fA-F]+\b`)
	reDuration = regexp.MustCompile(`\b\d+(?:\.\d+)?(?:ns|us|µs|ms|s)\b`)
	rePID      = regexp.MustCompile(`\bpid[=:\s]+\d+\b`)
	reTmpPath  = regexp.MustCompile(`/tmp/[A-Za-z0-9._-]+/`)
	reArtifact = regexp.MustCompile(`artifact://[0-9a-fA-F]{64}`)
)

// NormalizeErrorFingerprint 对「命令 + 原始报错」做确定性归一化与去噪，返回 16 位 SHA-256 指纹。
func NormalizeErrorFingerprint(command, rawErr string) string {
	normCmd := normalizeCommand(command)
	normErr := normalizeErrorText(rawErr)
	if normCmd == "" && normErr == "" {
		return ""
	}
	payload := normErr
	if normCmd != "" {
		payload = normCmd + "\x00" + normErr
	}
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:8])
}

func normalizeCommand(cmd string) string {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(cmd)))
	return strings.Join(fields, " ")
}

func normalizeErrorText(raw string) string {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	var picked []string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		picked = append(picked, trimmed)
		// 若首行仅为笼统退出码（如 "exit status 1"），补采下一有效行提高区分度。
		if len(picked) == 1 && !strings.HasPrefix(strings.ToLower(trimmed), "exit status") &&
			!strings.HasPrefix(strings.ToLower(trimmed), "command failed") {
			break
		}
		if len(picked) >= 2 {
			break
		}
	}
	if len(picked) == 0 {
		return ""
	}
	s := strings.ToLower(strings.Join(picked, " | "))
	s = reISO8601.ReplaceAllString(s, "<ts>")
	s = reHexAddr.ReplaceAllString(s, "<hex>")
	s = reDuration.ReplaceAllString(s, "<dur>")
	s = rePID.ReplaceAllString(s, "pid=<n>")
	s = reTmpPath.ReplaceAllString(s, "<tmp>/")
	return strings.Join(strings.Fields(s), " ")
}

func classifyHardError(rawErr string, observed time.Time) (Signal, bool) {
	lower := strings.ToLower(strings.TrimSpace(rawErr))
	if lower == "" {
		return Signal{}, false
	}
	switch {
	case strings.Contains(lower, "context_overflow") ||
		strings.Contains(lower, "context overflow") ||
		strings.Contains(lower, "context length exceeded") ||
		strings.Contains(lower, "maximum context length"):
		return Signal{
			Layer:      SignalLayerL2,
			Kind:       SignalContextOverflow,
			Detail:     trimStringBytes(strings.TrimSpace(rawErr), 256),
			Hard:       true,
			ObservedAt: observed,
		}, true
	case strings.Contains(lower, "limit_reached") ||
		strings.Contains(lower, "limit reached") ||
		strings.Contains(lower, "max_turns") ||
		strings.Contains(lower, "turn_limit"):
		return Signal{
			Layer:      SignalLayerL2,
			Kind:       SignalLimitReached,
			Detail:     trimStringBytes(strings.TrimSpace(rawErr), 256),
			Hard:       true,
			ObservedAt: observed,
		}, true
	case strings.Contains(lower, "crashed") || strings.Contains(lower, "sigsegv") || strings.Contains(lower, "sigkill"):
		return Signal{
			Layer:      SignalLayerL2,
			Kind:       SignalAbnormalExit,
			Detail:     trimStringBytes(strings.TrimSpace(rawErr), 256),
			Hard:       true,
			ObservedAt: observed,
		}, true
	default:
		return Signal{}, false
	}
}

func extractCommandFromToolEvent(ev core.RunnerEvent) string {
	args := strings.TrimSpace(ev.ToolArgs)
	if strings.HasPrefix(args, "{") {
		var obj struct {
			Command string `json:"command"`
			Cmd     string `json:"cmd"`
			Script  string `json:"script"`
		}
		if json.Unmarshal([]byte(args), &obj) == nil {
			if c := firstNonEmpty(obj.Command, obj.Cmd, obj.Script); c != "" {
				return c
			}
		}
	}
	tool := strings.ToLower(strings.TrimSpace(ev.ToolName))
	if tool == "bash" || tool == "shell" || tool == "command" || tool == "run_command" || tool == "exec" {
		if args != "" {
			line, _, _ := strings.Cut(args, "\n")
			return strings.TrimSpace(line)
		}
	}
	return strings.TrimSpace(ev.ToolName)
}

func isVerificationCommand(toolName, command string) bool {
	lower := strings.ToLower(strings.TrimSpace(command))
	if lower == "" {
		lower = strings.ToLower(strings.TrimSpace(toolName))
	}
	for _, kw := range []string{
		"go test", "go build", "pytest", "npm test", "pnpm test", "pnpm -r test",
		"cargo test", "jest", "vitest", "make test", "make build", "mvn test", "gradle test",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func classifyEditTool(ev core.RunnerEvent) (isEdit bool, isRevert bool) {
	tool := strings.ToLower(strings.TrimSpace(ev.ToolName))
	cmd := strings.ToLower(extractCommandFromToolEvent(ev))

	if strings.Contains(tool, "revert") || strings.Contains(tool, "restore") ||
		strings.Contains(cmd, "git checkout --") || strings.Contains(cmd, "git restore") ||
		strings.Contains(cmd, "git reset --hard") {
		return true, true
	}

	for _, ro := range []string{"read", "view", "grep", "search", "find", "glob", "list", "stat", "ls"} {
		if tool == ro || strings.HasPrefix(tool, ro+"_") || strings.HasSuffix(tool, "_"+ro) {
			return false, false
		}
	}

	for _, kw := range []string{"edit", "write", "patch", "replace", "file_change", "tool_diff", "modify", "update_file", "create_file"} {
		if strings.Contains(tool, kw) {
			return true, false
		}
	}

	if strings.Contains(ev.ToolArgs, "+++ b/") || strings.Contains(ev.ToolArgs, "--- a/") {
		return true, false
	}
	return false, false
}

func extractPathsFromToolEvent(ev core.RunnerEvent) []string {
	var paths []string
	args := strings.TrimSpace(ev.ToolArgs)
	if strings.HasPrefix(args, "{") {
		var obj struct {
			Path       string   `json:"path"`
			File       string   `json:"file"`
			FilePath   string   `json:"file_path"`
			TargetFile string   `json:"target_file"`
			Paths      []string `json:"paths"`
			Command    string   `json:"command"`
			Cmd        string   `json:"cmd"`
		}
		if json.Unmarshal([]byte(args), &obj) == nil {
			for _, p := range append([]string{obj.Path, obj.File, obj.FilePath, obj.TargetFile}, obj.Paths...) {
				if norm := normalizePath(p); norm != "" {
					paths = append(paths, norm)
				}
			}
			for _, c := range []string{obj.Command, obj.Cmd} {
				paths = append(paths, extractGitRevertPaths(c)...)
			}
		}
	} else {
		paths = append(paths, extractGitRevertPaths(args)...)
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
		if norm := normalizePath(raw); norm != "" {
			paths = append(paths, norm)
		}
	}
	return mergeTrackedPaths(nil, paths)
}

func extractGitRevertPaths(cmd string) []string {
	lower := strings.ToLower(strings.TrimSpace(cmd))
	if !strings.Contains(lower, "git checkout --") && !strings.Contains(lower, "git restore") {
		return nil
	}
	fields := strings.Fields(cmd)
	var out []string
	afterDoubleDash := false
	inRestore := false
	for i := 0; i < len(fields); i++ {
		f := fields[i]
		if f == "--" {
			afterDoubleDash = true
			continue
		}
		if i > 0 && strings.EqualFold(fields[i-1], "git") && strings.EqualFold(f, "restore") {
			inRestore = true
			continue
		}
		if afterDoubleDash || (inRestore && !strings.HasPrefix(f, "-")) {
			if norm := normalizePath(f); norm != "" {
				out = append(out, norm)
			}
		}
	}
	return out
}

func hashEditContent(toolArgs string) string {
	trimmed := strings.TrimSpace(toolArgs)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "{") {
		var obj struct {
			Content     string `json:"content"`
			NewString   string `json:"new_string"`
			Replacement string `json:"replacement"`
			Diff        string `json:"diff"`
			Patch       string `json:"patch"`
		}
		if json.Unmarshal([]byte(trimmed), &obj) == nil {
			body := firstNonEmpty(obj.Content, obj.NewString, obj.Replacement, obj.Diff, obj.Patch)
			if body != "" {
				sum := sha256.Sum256([]byte(body))
				return hex.EncodeToString(sum[:8])
			}
		}
	}
	sum := sha256.Sum256([]byte(trimmed))
	return hex.EncodeToString(sum[:8])
}

func normalizePath(raw string) string {
	p := strings.TrimSpace(strings.Trim(raw, `"'`))
	if p == "" || p == "/dev/null" {
		return ""
	}
	p = filepath.ToSlash(filepath.Clean(p))
	p = strings.TrimPrefix(p, "./")
	if p == "." || isGitMetadataPath(p) {
		return ""
	}
	return p
}

// isGitMetadataPath 过滤 .git 内部元数据与锁文件，避免干扰 touched_paths 与编辑震荡判定。
func isGitMetadataPath(p string) bool {
	norm := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(p)), "/")
	if norm == "" {
		return false
	}
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".git" {
			return true
		}
	}
	switch filepath.Base(norm) {
	case "index.lock", "ORIG_HEAD", "COMMIT_EDITMSG", "FETCH_HEAD",
		"MERGE_HEAD", "MERGE_MSG", "CHERRY_PICK_HEAD", "REVERT_HEAD", "HEAD.lock":
		return true
	}
	return false
}

func mergeTrackedPaths(existing, incoming []string) []string {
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
	if len(out) > maxTrackedTouchedPaths {
		out = out[:maxTrackedTouchedPaths]
	}
	return out
}

func extractArtifactURIs(text string) []string {
	if !strings.Contains(text, "artifact://") {
		return nil
	}
	matches := reArtifact.FindAllString(text, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []string
	for _, m := range matches {
		if sha, err := core.ParseArtifactURI(m); err == nil {
			out = appendUniqueString(out, core.ArtifactURI(sha))
		}
	}
	return out
}

func appendUniqueString(list []string, val string) []string {
	if val == "" || slices.Contains(list, val) {
		return list
	}
	return append(list, val)
}

func cloneFootprint(fp core.ContextFootprint) core.ContextFootprint {
	cp := fp
	if len(fp.TouchedPaths) > 0 {
		cp.TouchedPaths = slices.Clone(fp.TouchedPaths)
	}
	if len(fp.ActiveChannels) > 0 {
		cp.ActiveChannels = slices.Clone(fp.ActiveChannels)
	}
	if fp.LastProgressAt != nil {
		t := *fp.LastProgressAt
		cp.LastProgressAt = &t
	}
	if fp.CompactCount != nil {
		v := *fp.CompactCount
		cp.CompactCount = &v
	}
	if fp.FillRatio != nil {
		v := *fp.FillRatio
		cp.FillRatio = &v
	}
	return cp
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func trimStringBytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// 保证在 UTF-8 字符边界安全截断。
	cut := maxBytes
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut] + "..."
}
