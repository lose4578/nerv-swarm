package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/storage"
)

type footprintEntry struct {
	agentID string
	fp      core.ContextFootprint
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

func (t *footprintTracker) reset(swarmID, agentName, agentID string) {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return
	}
	t.mu.Lock()
	t.entries[fpKey(swarmID, agentName)] = &footprintEntry{
		agentID: agentID,
		fp:      core.ContextFootprint{Badge: core.HealthBadgeFresh},
	}
	t.mu.Unlock()
}

func (t *footprintTracker) applyEvent(ctx context.Context, swarmID, agentName, agentID, workDir string, ev core.RunnerEvent) *core.WorktreeDiff {
	if strings.TrimSpace(swarmID) == "" || strings.TrimSpace(agentName) == "" {
		return nil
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
			diffFiles = diff.ChangedFiles
		}
		cancel()
	}

	t.mu.Lock()
	key := fpKey(swarmID, agentName)
	ent := t.entries[key]
	if ent == nil {
		ent = &footprintEntry{agentID: agentID, fp: core.ContextFootprint{Badge: core.HealthBadgeFresh}}
		t.entries[key] = ent
	}
	if ent.agentID != agentID {
		t.mu.Unlock()
		return diffSnap
	}

	changed := false
	switch ev.Kind {
	case core.RunnerEventTurnDone:
		ent.fp.AgeTurns++
		ent.fp.ErrorStreak = 0
		ent.fp.LastErrorFingerprint = ""
		ts := observed
		ent.fp.LastProgressAt = &ts
		if len(diffFiles) > 0 {
			ent.fp.TouchedPaths = mergePaths(ent.fp.TouchedPaths, diffFiles)
		}
		changed = true

	case core.RunnerEventTurnFailed:
		ent.fp.AgeTurns++
		recordErrorFingerprint(&ent.fp, ev.Error)
		changed = true

	case core.RunnerEventOutputDelta:
		ts := observed
		ent.fp.LastProgressAt = &ts
		changed = true

	case core.RunnerEventToolCall:
		if paths := extractTouchedPaths(ev); len(paths) > 0 {
			ent.fp.TouchedPaths = mergePaths(ent.fp.TouchedPaths, paths)
		}
		if strings.TrimSpace(ev.Error) != "" {
			recordErrorFingerprint(&ent.fp, ev.Error)
		} else {
			ts := observed
			ent.fp.LastProgressAt = &ts
		}
		changed = true

	case core.RunnerEventCompacted:
		if ev.CompactCount != nil && *ev.CompactCount >= 0 {
			v := *ev.CompactCount
			ent.fp.CompactCount = &v
			changed = true
		}

	case core.RunnerEventUsage:
		if ev.FillRatio != nil && *ev.FillRatio >= 0 && *ev.FillRatio <= 1 {
			v := *ev.FillRatio
			ent.fp.FillRatio = &v
			changed = true
		}
	}

	if changed {
		ent.fp.Badge = computeHealthBadge(&ent.fp)
	}
	t.mu.Unlock()

	if !changed || ctx.Err() != nil {
		return diffSnap
	}
	t.persist(ctx, swarmID, agentName, agentID)
	return diffSnap
}

func (t *footprintTracker) persist(ctx context.Context, swarmID, agentName, agentID string) {
	t.persistMu.Lock()
	defer t.persistMu.Unlock()
	if ctx.Err() != nil {
		return
	}
	agent, err := t.rawStore.GetAgent(ctx, swarmID, agentName)
	if err != nil || agent.ID != agentID {
		return
	}
	t.overlayLocked(&agent)
	agent.UpdatedAt = time.Now().UTC()
	_ = t.rawStore.SaveAgent(ctx, agent)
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
}

type footprintStore struct {
	core.Store
	tracker          *footprintTracker
	onSwarmSaved     func(core.SwarmInfo)
	onAgentSaved     func(core.AgentInfo)
	onMessageDone    func(core.Message)
	resolveAgentNode func(agentID string) (string, bool)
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
	s.tracker.overlayLocked(&agent)
	s.overlayNode(&agent)
	if err := s.Store.SaveAgent(ctx, agent); err != nil {
		return err
	}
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

func extractTouchedPaths(ev core.RunnerEvent) []string {
	var paths []string
	args := strings.TrimSpace(ev.ToolArgs)
	if strings.HasPrefix(args, "{") {
		var obj struct {
			Path       string   `json:"path"`
			File       string   `json:"file"`
			FilePath   string   `json:"file_path"`
			TargetFile string   `json:"target_file"`
			Paths      []string `json:"paths"`
		}
		if json.Unmarshal([]byte(args), &obj) == nil {
			for _, p := range append([]string{obj.Path, obj.File, obj.FilePath, obj.TargetFile}, obj.Paths...) {
				if clean := normalizeTouchedPath(p); clean != "" {
					paths = append(paths, clean)
				}
			}
		}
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
		if clean := normalizeTouchedPath(raw); clean != "" {
			paths = append(paths, clean)
		}
	}
	return mergePaths(nil, paths)
}

func normalizeTouchedPath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" || p == "/dev/null" {
		return ""
	}
	p = filepath.ToSlash(filepath.Clean(p))
	p = strings.TrimPrefix(p, "./")
	if p == "." {
		return ""
	}
	return p
}

func mergePaths(existing, incoming []string) []string {
	if len(existing) == 0 && len(incoming) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(existing)+len(incoming))
	out := make([]string, 0, len(existing)+len(incoming))
	for _, list := range [][]string{existing, incoming} {
		for _, p := range list {
			if _, ok := seen[p]; !ok && p != "" {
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
