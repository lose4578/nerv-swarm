package app

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

type reviveFlight struct {
	done chan struct{}
	err  error
}

type savedSliceMeta struct {
	SliceID       string
	BaseCommit    string
	OriginalBrief string
}

func (r *Runtime) rememberSliceMetaFromArbiter(swarmID, agentName string) {
	if r == nil || r.arbiter == nil {
		return
	}
	meta, ok := r.arbiter.Monitor().AgentSnapshot(swarmID, agentName)
	if !ok {
		return
	}
	if strings.TrimSpace(meta.SliceID) == "" && strings.TrimSpace(meta.BaseCommit) == "" && strings.TrimSpace(meta.OriginalBrief) == "" {
		return
	}
	r.sliceMetaMu.Lock()
	if r.savedSliceMeta == nil {
		r.savedSliceMeta = make(map[string]savedSliceMeta)
	}
	r.savedSliceMeta[fpKey(swarmID, agentName)] = savedSliceMeta{
		SliceID:       strings.TrimSpace(meta.SliceID),
		BaseCommit:    strings.TrimSpace(meta.BaseCommit),
		OriginalBrief: strings.TrimSpace(meta.OriginalBrief),
	}
	r.sliceMetaMu.Unlock()
}

func (r *Runtime) clearSavedSliceMeta(swarmID, agentName string) {
	if r == nil {
		return
	}
	r.sliceMetaMu.Lock()
	delete(r.savedSliceMeta, fpKey(swarmID, agentName))
	r.sliceMetaMu.Unlock()
}

func (r *Runtime) resolveSliceMeta(swarmID string, ag core.AgentInfo) savedSliceMeta {
	if r.arbiter != nil {
		if meta, ok := r.arbiter.Monitor().AgentSnapshot(swarmID, ag.Name); ok && strings.TrimSpace(meta.SliceID) != "" {
			return savedSliceMeta{
				SliceID:       strings.TrimSpace(meta.SliceID),
				BaseCommit:    strings.TrimSpace(meta.BaseCommit),
				OriginalBrief: firstNonEmptyStr(meta.OriginalBrief, ag.Brief),
			}
		}
	}
	r.sliceMetaMu.Lock()
	cached, ok := r.savedSliceMeta[fpKey(swarmID, ag.Name)]
	r.sliceMetaMu.Unlock()
	if ok && cached.SliceID != "" {
		if cached.OriginalBrief == "" {
			cached.OriginalBrief = strings.TrimSpace(ag.Brief)
		}
		return cached
	}
	if r.arbiter != nil {
		recs := r.arbiter.Records(swarmID)
		for i := len(recs) - 1; i >= 0; i-- {
			rec := recs[i]
			if strings.TrimSpace(rec.SliceID) == "" {
				continue
			}
			if strings.EqualFold(rec.ReplacementAgent, ag.Name) || strings.EqualFold(rec.TargetAgent, ag.Name) {
				return savedSliceMeta{
					SliceID:       strings.TrimSpace(rec.SliceID),
					OriginalBrief: strings.TrimSpace(ag.Brief),
				}
			}
		}
	}
	return savedSliceMeta{
		SliceID:       strings.ToLower(strings.TrimSpace(ag.Name)),
		OriginalBrief: strings.TrimSpace(ag.Brief),
	}
}

func (r *Runtime) sessionResumerForNode(nodeID string) (core.SessionResumer, bool) {
	if sr, ok := r.poolRunner.(core.SessionResumer); ok {
		return sr, true
	}
	nid := strings.TrimSpace(nodeID)
	if (nid == "" || nid == r.nodeID) && r.rawRunner != nil {
		if sr, ok := r.rawRunner.(core.SessionResumer); ok {
			return sr, true
		}
	}
	return nil, false
}

func (r *Runtime) sessionDetacherForNode(nodeID string) (core.SessionDetacher, bool) {
	if sd, ok := r.poolRunner.(core.SessionDetacher); ok {
		return sd, true
	}
	nid := strings.TrimSpace(nodeID)
	if (nid == "" || nid == r.nodeID) && r.rawRunner != nil {
		if sd, ok := r.rawRunner.(core.SessionDetacher); ok {
			return sd, true
		}
	}
	return nil, false
}

// recoverActiveSwarms 在 Runtime 启动时扫描全部 active 蜂群的非 killed 成员：
// 若持久化了有效 HolderUDS 且 Reattach 成功，直接接回四套运行态表；
// 否则落盘为 stopped 并在 deliveryPump 登记为 dormant 可点名复活槽位。
func (r *Runtime) recoverActiveSwarms(ctx context.Context) error {
	if r.rawStore == nil {
		return nil
	}
	swarms, err := r.rawStore.ListSwarms(ctx)
	if err != nil {
		return err
	}
	for _, sw := range swarms {
		if sw.Status != core.SwarmStatusActive {
			continue
		}
		agents, err := r.rawStore.ListAgents(ctx, sw.ID)
		if err != nil {
			return err
		}
		for _, ag := range agents {
			if ag.Role == core.AgentRoleCoordinator || ag.Role == core.AgentRoleArbiter || ag.State == core.AgentStateKilled {
				continue
			}
			r.recoverOneAgent(ctx, sw, ag)
		}
	}
	return nil
}

func (r *Runtime) recoverOneAgent(ctx context.Context, sw core.SwarmInfo, ag core.AgentInfo) {
	if uds := strings.TrimSpace(ag.HolderUDS); uds != "" {
		if resumer, ok := r.sessionResumerForNode(ag.NodeID); ok {
			handle, err := resumer.Reattach(ctx, core.ReattachRequest{
				SwarmID:   sw.ID,
				AgentID:   ag.ID,
				AgentName: ag.Name,
				Role:      ag.Role,
				NodeID:    ag.NodeID,
				Harness:   ag.Harness,
				SessionID: ag.SessionID,
				HolderUDS: uds,
				ReadOnly:  ag.Role == core.AgentRoleVerifier,
			})
			if err == nil {
				sliceMeta := r.resolveSliceMeta(sw.ID, ag)
				workDir := firstNonEmptyStr(ag.WorkDir, sw.WorkDir, r.workDir)
				baseCommit := r.resolveWorktreeBaseCommit(workDir, sliceMeta.BaseCommit)
				now := time.Now().UTC()

				updated := ag
				updated.ID = firstNonEmptyStr(handle.AgentID, ag.ID)
				updated.State = core.AgentStateWaiting
				updated.NodeID = firstNonEmptyStr(handle.NodeID, ag.NodeID, r.nodeID)
				updated.Harness = firstNonEmptyStr(handle.Harness, ag.Harness)
				updated.SessionID = firstNonEmptyStr(handle.SessionID, ag.SessionID)
				updated.HolderUDS = firstNonEmptyStr(handle.HolderUDS, uds)
				updated.UpdatedAt = now

				r.tracker.reactivate(sw.ID, ag.Name, updated.ID, updated.Harness, updated.Model, updated.State, ag.Footprint, ag.Usage)
				if saveErr := r.store.SaveAgent(ctx, updated); saveErr != nil {
					r.logf("启动恢复重附着写库失败 swarm=%s agent=%s err=%v", sw.ID, ag.Name, saveErr)
				}
				if r.engine != nil {
					r.engine.BindSession(sw.ID, ag.Name, handle)
				}
				r.runner.startWatchingWithOptions(watchSessionOptions{
					swarmID:        sw.ID,
					agentID:        updated.ID,
					agentName:      ag.Name,
					role:           ag.Role,
					harness:        updated.Harness,
					model:          updated.Model,
					workDir:        workDir,
					worktreeBranch: ag.WorktreeBranch,
					baseCommit:     baseCommit,
					sliceID:        sliceMeta.SliceID,
					brief:          sliceMeta.OriginalBrief,
					handle:         handle,
					initialState:   updated.State,
					lastSeq:        updated.LastSeq,
					seedFootprint:  ag.Footprint,
					seedUsage:      ag.Usage,
					isRevive:       true,
				})
				r.logf("启动恢复重附着成功 swarm=%s agent=%s id=%s slice=%s uds=%s", sw.ID, ag.Name, updated.ID, sliceMeta.SliceID, updated.HolderUDS)
				return
			}
			r.logf("启动恢复重附着失败，降级为 stopped 可复活态 swarm=%s agent=%s uds=%s err=%v", sw.ID, ag.Name, uds, err)
		}
	}

	if ag.State != core.AgentStateStopped || strings.TrimSpace(ag.HolderUDS) != "" {
		ag.State = core.AgentStateStopped
		ag.HolderUDS = ""
		ag.UpdatedAt = time.Now().UTC()
		if err := r.rawStore.SaveAgent(ctx, ag); err != nil {
			r.logf("启动恢复落盘 stopped 状态失败 swarm=%s agent=%s err=%v", sw.ID, ag.Name, err)
		}
	}
	if r.delivery != nil {
		r.delivery.registerDormant(ag)
	}
}

// reviveAgent 以 per-(swarmID, agentName) 单飞锁复活 stopped 成员，防止并发 @mention 触发双重复活。
func (r *Runtime) reviveAgent(ctx context.Context, swarmID, agentName string) (retErr error) {
	key := fpKey(swarmID, agentName)
	r.reviveMu.Lock()
	if r.reviveInFlight == nil {
		r.reviveInFlight = make(map[string]*reviveFlight)
	}
	if flight, ok := r.reviveInFlight[key]; ok {
		r.reviveMu.Unlock()
		select {
		case <-flight.done:
			return flight.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	flight := &reviveFlight{done: make(chan struct{})}
	r.reviveInFlight[key] = flight
	r.reviveMu.Unlock()

	defer func() {
		r.reviveMu.Lock()
		flight.err = retErr
		delete(r.reviveInFlight, key)
		close(flight.done)
		r.reviveMu.Unlock()
	}()

	return r.doReviveAgent(ctx, swarmID, agentName)
}

func (r *Runtime) doReviveAgent(ctx context.Context, swarmID, agentName string) error {
	if r.watchCtx.Err() != nil {
		return r.watchCtx.Err()
	}
	if ctx == nil {
		ctx = r.watchCtx
	}
	sw, err := r.store.GetSwarm(ctx, swarmID)
	if err != nil {
		return fmt.Errorf("查询蜂群 %s 失败: %w", swarmID, err)
	}
	if sw.Status != core.SwarmStatusActive {
		return fmt.Errorf("%w: 蜂群 %s 未处于活跃态，拒绝复活成员 %s", core.ErrInvalidArgument, swarmID, agentName)
	}

	ag, err := r.store.GetAgent(ctx, swarmID, agentName)
	if err != nil {
		return fmt.Errorf("查询待复活成员 %s 失败: %w", agentName, err)
	}
	if ag.Role == core.AgentRoleCoordinator || ag.Role == core.AgentRoleArbiter {
		return nil
	}
	if ag.State == core.AgentStateKilled {
		if r.delivery != nil {
			r.delivery.unregister(swarmID, ag.Name, "")
		}
		return fmt.Errorf("%w: 成员 %s 已永久终止 (killed)，不可复活", core.ErrInvalidArgument, ag.Name)
	}
	if liveHandle, live := r.runner.sessionForAgent(ag.ID); live {
		if r.delivery != nil {
			r.delivery.activateTarget(swarmID, ag.Name, ag.ID, ag.Role, liveHandle, ag.State == core.AgentStateWorking, ag.LastSeq)
		}
		return nil
	}

	// ① 准备复活元数据，优先尝试 Reattach 存活 holder（保持原进程 MCP 归因令牌不断链，避免误吊销）；
	// 仅当 Reattach 跳过或失败、即将以 Resume/Spawn 拉起新进程时，才重签新归因令牌并在提交后原子吊销旧令牌。
	ownerID := firstNonEmptyStr(ag.OwnerID, sw.OwnerID, r.ownerID)
	effRole := ag.Role
	if effRole != core.AgentRoleVerifier {
		effRole = core.AgentRoleWorker
	}
	workDir := firstNonEmptyStr(ag.WorkDir, sw.WorkDir, r.workDir)
	harness := firstNonEmptyStr(ag.Harness, r.firstAvailableHarness(ctx))
	readOnly := ag.Role == core.AgentRoleVerifier
	targetNode := strings.TrimSpace(ag.NodeID)
	if r.meshPool == nil && targetNode != "" && targetNode != r.nodeID {
		targetNode = r.nodeID
	}
	sliceMeta := r.resolveSliceMeta(swarmID, ag)
	baseCommit := r.resolveWorktreeBaseCommit(workDir, sliceMeta.BaseCommit)

	var (
		handle         core.SessionHandle
		reviveMode     string
		agentID        string
		initialWorking bool
		newToken       string
		mcpURL         string
	)
	committed := false
	defer func() {
		if !committed && newToken != "" && r.engine != nil {
			r.engine.RevokeSessionToken(newToken)
		}
	}()

	// ② 依次尝试 Reattach → 重签新令牌 + Resume(SessionID)（保缓存）→ 原 WorkDir/WorktreeBranch + ground_truth_handoff 重新 Spawn
	resumer, hasResumer := r.sessionResumerForNode(targetNode)
	if hasResumer && strings.TrimSpace(ag.HolderUDS) != "" {
		h, rErr := resumer.Reattach(ctx, core.ReattachRequest{
			SwarmID:   swarmID,
			AgentID:   ag.ID,
			AgentName: ag.Name,
			Role:      effRole,
			NodeID:    targetNode,
			Harness:   harness,
			SessionID: ag.SessionID,
			HolderUDS: ag.HolderUDS,
			ReadOnly:  readOnly,
		})
		if rErr == nil {
			handle = h
			reviveMode = "reattach"
			agentID = firstNonEmptyStr(h.AgentID, ag.ID)
		} else {
			r.logf("复活 Reattach 失败，继续降级 Resume/Spawn swarm=%s agent=%s err=%v", swarmID, ag.Name, rErr)
		}
	}

	if reviveMode == "" && r.engine != nil && r.mcpBaseURL != "" {
		newToken = r.engine.RegisterSessionToken(mcp.SessionBinding{
			SwarmID:   swarmID,
			AgentName: ag.Name,
			Role:      effRole,
			OwnerID:   ownerID,
		})
		mcpURL = r.mcpBaseURL + mcp.AttributedHTTPPath(newToken, mcp.RoleWorker)
	}

	if reviveMode == "" && hasResumer && strings.TrimSpace(ag.SessionID) != "" {
		newID := "agent-" + shortHex() + shortHex()
		resumeReq := core.ResumeRequest{
			Spawn: r.runner.attachAuthTokenEnv(core.SpawnRequest{
				SwarmID:        swarmID,
				AgentID:        newID,
				AgentName:      ag.Name,
				Role:           effRole,
				NodeID:         targetNode,
				Harness:        harness,
				Model:          ag.Model,
				Effort:         ag.Effort,
				WorkDir:        workDir,
				MCPEndpointURL: mcpURL,
				UseHolder:      true,
				ReadOnly:       readOnly,
			}),
			NativeSessionID: ag.SessionID,
		}
		h, resErr := resumer.Resume(ctx, resumeReq)
		if resErr == nil {
			handle = h
			reviveMode = "resume"
			agentID = firstNonEmptyStr(h.AgentID, newID)
		} else {
			r.logf("复活 Resume 失败，降级 ground_truth_handoff 重新 Spawn swarm=%s agent=%s session=%s err=%v", swarmID, ag.Name, ag.SessionID, resErr)
		}
	}

	if reviveMode == "" {
		if r.poolRunner == nil {
			return fmt.Errorf("%w: 未配置执行器，无法复活成员 %s", core.ErrUnsupported, ag.Name)
		}
		newID := "agent-" + shortHex() + shortHex()
		workerCard, _ := skills.Get("worker")
		handoffPrompt := buildReviveHandoffPrompt(ag, workDir, baseCommit, sliceMeta.OriginalBrief)
		hasQueued := r.delivery != nil && r.delivery.hasQueued(swarmID, ag.Name)

		spawnReq := core.SpawnRequest{
			SwarmID:        swarmID,
			AgentID:        newID,
			AgentName:      ag.Name,
			Role:           effRole,
			NodeID:         targetNode,
			Harness:        harness,
			Model:          ag.Model,
			Effort:         ag.Effort,
			WorkDir:        workDir,
			MCPEndpointURL: mcpURL,
			UseHolder:      true,
			ReadOnly:       readOnly,
		}
		if hasQueued {
			// 队列中已有待投递唤醒消息时，将 handoff 注入 SystemPrompt 并由 deliveryPump 立即合并首回合投递，避免空烧额外一轮。
			if strings.TrimSpace(workerCard) != "" {
				spawnReq.SystemPrompt = strings.TrimSpace(workerCard) + "\n\n" + handoffPrompt
			} else {
				spawnReq.SystemPrompt = handoffPrompt
			}
		} else {
			spawnReq.SystemPrompt = workerCard
			spawnReq.InitialPrompt = handoffPrompt
			initialWorking = true
		}
		spawnReq = r.runner.attachAuthTokenEnv(spawnReq)
		h, spawnErr := r.poolRunner.Spawn(ctx, spawnReq)
		if spawnErr != nil {
			return fmt.Errorf("复活重新派生成员 %s 失败: %w", ag.Name, spawnErr)
		}
		handle = h
		reviveMode = "spawn"
		agentID = firstNonEmptyStr(h.AgentID, newID)
	}

	if strings.TrimSpace(handle.AgentID) == "" {
		handle.AgentID = agentID
	}
	if strings.TrimSpace(handle.NodeID) == "" {
		handle.NodeID = firstNonEmptyStr(targetNode, r.nodeID)
	}
	if strings.TrimSpace(handle.Harness) == "" {
		handle.Harness = harness
	}

	// ③ 统一刷新 Store.SaveAgent、mcp.Engine.sessions、observingRunner.sessions（重启 watcher）、
	// arbiter.Engine.TrackAgent（保留原 SliceID 不重置换血计数）与 deliveryPump.targets（切回活跃并投递积压唤醒）。
	now := time.Now().UTC()
	newState := core.AgentStateWaiting
	if initialWorking {
		newState = core.AgentStateWorking
	}
	updated := ag
	updated.ID = agentID
	updated.State = newState
	updated.NodeID = handle.NodeID
	updated.Harness = handle.Harness
	updated.SessionID = firstNonEmptyStr(handle.SessionID, ag.SessionID)
	updated.HolderUDS = handle.HolderUDS
	if reviveMode == "spawn" {
		updated.ForkMode = core.ForkModeGroundTruthHandoff
	}
	updated.UpdatedAt = now

	var seedFP *core.ContextFootprint
	if reviveMode == "spawn" {
		freshFP := &core.ContextFootprint{Badge: core.HealthBadgeFresh}
		if ag.Footprint != nil {
			freshFP.OwnedScope = ag.Footprint.OwnedScope
			if len(ag.Footprint.ActiveChannels) > 0 {
				freshFP.ActiveChannels = append([]string(nil), ag.Footprint.ActiveChannels...)
			}
		}
		seedFP = freshFP
		updated.Footprint = freshFP
	} else {
		seedFP = ag.Footprint
	}

	r.tracker.reactivate(swarmID, ag.Name, agentID, updated.Harness, updated.Model, newState, seedFP, ag.Usage)
	if saveErr := r.store.SaveAgent(ctx, updated); saveErr != nil {
		if reviveMode == "reattach" {
			if det, ok := r.sessionDetacherForNode(handle.NodeID); ok {
				_ = det.Detach(context.Background(), handle)
			}
		} else if r.poolRunner != nil {
			_ = r.poolRunner.Kill(context.Background(), handle)
		}
		return fmt.Errorf("复活保存成员 %s 状态失败: %w", ag.Name, saveErr)
	}
	committed = true
	if reviveMode != "reattach" && r.engine != nil {
		// 仅新进程（Resume/Spawn）落盘生效后原子吊销旧归因令牌；Reattach 保留原进程持有的旧令牌不断链。
		r.engine.RevokeAgentTokensExcept(swarmID, ag.Name, newToken)
	}

	if r.engine != nil {
		r.engine.BindSession(swarmID, ag.Name, handle)
	}
	r.runner.startWatchingWithOptions(watchSessionOptions{
		swarmID:        swarmID,
		agentID:        agentID,
		agentName:      ag.Name,
		role:           effRole,
		harness:        updated.Harness,
		model:          updated.Model,
		workDir:        workDir,
		worktreeBranch: ag.WorktreeBranch,
		baseCommit:     baseCommit,
		sliceID:        sliceMeta.SliceID,
		brief:          sliceMeta.OriginalBrief,
		handle:         handle,
		initialState:   newState,
		lastSeq:        updated.LastSeq,
		seedFootprint:  seedFP,
		seedUsage:      ag.Usage,
		isRevive:       true,
	})

	cp := updated
	r.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     swarmID,
		Sender:      ag.Name,
		Agent:       &cp,
		PublishedAt: now,
	})
	r.logf("复活成员成功 swarm=%s agent=%s mode=%s id=%s slice=%s", swarmID, ag.Name, reviveMode, agentID, sliceMeta.SliceID)
	return nil
}

// markTargetStoppedAfterDeliveryFailure 在投递唤醒耗尽重试或遇到 ErrNotFound 后同步清理死会话并落盘 stopped。
func (r *Runtime) markTargetStoppedAfterDeliveryFailure(ctx context.Context, swarmID, agentName, agentID, reason string) {
	if r == nil || r.watchCtx.Err() != nil {
		return
	}
	if ctx == nil || ctx.Err() != nil {
		ctx = r.watchCtx
	}
	r.runner.dropDeadSession(agentID)
	if r.engine != nil {
		r.engine.UnbindSessionIfMatch(swarmID, agentName, agentID)
	}
	r.rememberSliceMetaFromArbiter(swarmID, agentName)
	if r.arbiter != nil {
		r.arbiter.UntrackAgent(swarmID, agentName)
	}
	ag, err := r.store.GetAgent(ctx, swarmID, agentName)
	if err != nil || ag.ID != agentID || ag.State == core.AgentStateKilled {
		return
	}
	now := time.Now().UTC()
	ag.State = core.AgentStateStopped
	ag.HolderUDS = ""
	ag.UpdatedAt = now
	if err := r.store.SaveAgent(ctx, ag); err != nil {
		r.logf("投递失败后持久化 stopped 状态失败 swarm=%s agent=%s err=%v", swarmID, agentName, err)
		return
	}
	cp := ag
	r.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     swarmID,
		Sender:      agentName,
		Agent:       &cp,
		PublishedAt: now,
	})
	r.logf("成员因投递失败转为 stopped 可复活态 swarm=%s agent=%s id=%s reason=%s", swarmID, agentName, agentID, reason)
}

func (r *Runtime) resolveWorktreeBaseCommit(workDir, fallback string) string {
	if strings.TrimSpace(fallback) != "" {
		return strings.TrimSpace(fallback)
	}
	dir := strings.TrimSpace(workDir)
	if dir == "" {
		return ""
	}
	if r.wtAdapter != nil {
		if info, ok := r.wtAdapter.Lookup(dir); ok && strings.TrimSpace(info.BaseCommit) != "" {
			return strings.TrimSpace(info.BaseCommit)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, ".git"))
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(strings.TrimSpace(string(raw)), "\n")
	if !strings.HasPrefix(line, "gitdir:") {
		return ""
	}
	gitDir := strings.TrimSpace(strings.TrimPrefix(line, "gitdir:"))
	if gitDir == "" {
		return ""
	}
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(dir, gitDir)
	}
	meta, err := os.ReadFile(filepath.Join(filepath.Clean(gitDir), "nerv-base-commit"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(meta))
}

func buildReviveHandoffPrompt(ag core.AgentInfo, workDir, baseCommit, brief string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[self swarm=%s name=%s role=%s depth=%d work_dir=%s workspace=%s",
		ag.SwarmID, ag.Name, ag.Role, ag.Depth, workDir, ag.Workspace)
	if strings.TrimSpace(ag.WorktreeBranch) != "" {
		fmt.Fprintf(&b, " worktree_branch=%s", strings.TrimSpace(ag.WorktreeBranch))
	}
	if strings.TrimSpace(baseCommit) != "" {
		fmt.Fprintf(&b, " base_commit=%s", strings.TrimSpace(baseCommit))
	}
	b.WriteString("]\n")
	b.WriteString("[ground_truth_handoff]\n")
	fmt.Fprintf(&b, "revived_agent: %s\n", ag.Name)
	if strings.TrimSpace(ag.Harness) != "" {
		fmt.Fprintf(&b, "source_harness: %s\n", strings.TrimSpace(ag.Harness))
	}
	if strings.TrimSpace(ag.SessionID) != "" {
		fmt.Fprintf(&b, "previous_session: %s\n", strings.TrimSpace(ag.SessionID))
	}
	fmt.Fprintf(&b, "work_dir: %s\n", workDir)
	if strings.TrimSpace(ag.WorktreeBranch) != "" {
		fmt.Fprintf(&b, "worktree_branch: %s\n", strings.TrimSpace(ag.WorktreeBranch))
	}
	b.WriteString("mode: ground_truth_handoff（成员由 stopped 复活为干净新会话，沿用原工作区目录与分支，请先核对现场与群板最新消息后再继续推进）")
	if trimmed := strings.TrimSpace(brief); trimmed != "" {
		b.WriteString("\n\n原始任务交接：\n")
		b.WriteString(trimmed)
	}
	return b.String()
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
