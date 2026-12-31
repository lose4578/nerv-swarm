package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

type agentArgs struct {
	Action    string   `json:"action"`
	Name      string   `json:"name,omitempty"`
	Title     string   `json:"title,omitempty"`
	Role      string   `json:"role,omitempty"`
	Brief     string   `json:"brief,omitempty"`
	Tasks     []string `json:"tasks,omitempty"`
	N         int      `json:"n,omitempty"`
	ForkFrom  string   `json:"fork_from,omitempty"`
	Workspace string   `json:"workspace,omitempty"`
	Node      string   `json:"node,omitempty"`
	Harness   string   `json:"harness,omitempty"`
	Model     string   `json:"model,omitempty"`
	Effort    string   `json:"effort,omitempty"`
}

func (e *Engine) handleAgent(ctx context.Context, call CallContext, rawArgs json.RawMessage) (any, error) {
	var args agentArgs
	if err := decodeStrictArgs(rawArgs, &args); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(args.Action)) {
	case "spawn":
		return e.handleAgentSpawn(ctx, call, args)
	case "status":
		return e.handleAgentStatus(ctx, call)
	case "cancel":
		return e.handleAgentCancel(ctx, call, args)
	case "kill":
		return e.handleAgentKill(ctx, call, args)
	case "pool":
		return e.handleAgentPool(ctx, call)
	case "title":
		return e.handleAgentTitle(ctx, call, args)
	default:
		return nil, fmt.Errorf("%w: agent.action 仅支持 spawn|status|cancel|kill|pool|title，收到 %q", core.ErrInvalidArgument, args.Action)
	}
}

type spawnTarget struct {
	name  string
	brief string
}

func (e *Engine) handleAgentSpawn(ctx context.Context, call CallContext, args agentArgs) (any, error) {
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}

	callerAgent, callerFound, err := e.lookupCallerAgent(ctx, swarm.ID, call.AgentName)
	if err != nil {
		return nil, err
	}
	callerDepth := 0
	if callerFound {
		callerDepth = callerAgent.Depth
	} else if call.Role == RoleWorker {
		// 未显式入库的 Worker 默认视为深度 1，确保递归边界严格受控。
		callerDepth = 1
	}
	if callerDepth >= MaxAgentDepth {
		return nil, fmt.Errorf("%w: 当前成员 %q 深度为 %d，已达 max_depth=%d 上限，禁止继续派生 Helper", core.ErrUnauthorized, call.AgentName, callerDepth, MaxAgentDepth)
	}

	targetRole, err := parseSpawnRole(args.Role)
	if err != nil {
		return nil, err
	}
	targets, err := buildSpawnTargets(args.Name, args.Brief, args.N, args.Tasks)
	if err != nil {
		return nil, err
	}

	// 预先检查重名冲突，避免部分派生后中途失败。
	existingAgents, err := e.store.ListAgents(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	existingStates := make(map[string]core.AgentState, len(existingAgents))
	for _, a := range existingAgents {
		if a.State != core.AgentStateKilled {
			existingStates[strings.ToLower(a.Name)] = a.State
		}
	}
	for _, t := range targets {
		if st, exists := existingStates[t.name]; exists {
			if st == core.AgentStateStopped {
				return nil, fmt.Errorf("%w: 成员 %q 处于 stopped，可直接 @%s 复活或先 agent(kill) 后重建", core.ErrAlreadyExists, t.name, t.name)
			}
			return nil, fmt.Errorf("%w: 成员 %q 已存在且未终止", core.ErrAlreadyExists, t.name)
		}
	}

	// 默认继承：省略 node / harness / model / effort / work_dir 时自动继承调用方与蜂群默认值。
	inheritWorkDir := swarm.WorkDir
	if callerFound && strings.TrimSpace(callerAgent.WorkDir) != "" {
		inheritWorkDir = callerAgent.WorkDir
	}
	explicitNode := strings.TrimSpace(args.Node)
	nodeID := firstNonEmpty(explicitNode, callerAgent.NodeID, e.localNodeID)
	harness := firstNonEmpty(args.Harness, callerAgent.Harness, e.resolveDefaultHarness(ctx))
	model := firstNonEmpty(args.Model, callerAgent.Model, e.defaultModel)
	effort := firstNonEmpty(args.Effort, callerAgent.Effort, e.defaultEffort)

	// 确定默认工作区与只读档位：verifier 默认 inherit + read_only；多作者默认 worktree。
	readOnly := targetRole == core.AgentRoleVerifier
	wantWorkspace, err := resolveSpawnWorkspace(args.Workspace, targetRole)
	if err != nil {
		return nil, err
	}

	// 解析 fork_from 源成员。
	var forkSource *core.AgentInfo
	var forkSourceHandle core.SessionHandle
	if srcName := strings.TrimSpace(args.ForkFrom); srcName != "" {
		src, err := e.store.GetAgent(ctx, swarm.ID, srcName)
		if err != nil {
			return nil, fmt.Errorf("查询分叉源成员 %q 失败: %w", srcName, err)
		}
		forkSource = &src
		if h, ok := e.getSession(swarm.ID, src.Name); ok {
			forkSourceHandle = h
			if sid := strings.TrimSpace(src.SessionID); sid != "" {
				forkSourceHandle.SessionID = sid
			}
		} else {
			forkSourceHandle = core.SessionHandle{
				AgentID:   src.ID,
				Harness:   src.Harness,
				SessionID: src.SessionID,
			}
		}
	}

	workerCard, _ := skills.Get("worker")

	now := e.now().UTC()
	spawned := make([]map[string]any, 0, len(targets))
	var latestHead int64

	for _, t := range targets {
		actualWorkspace := wantWorkspace
		actualWorkDir := inheritWorkDir
		worktreeBranch := ""
		worktreeBaseCommit := ""
		workspaceFallback := ""

		if actualWorkspace == core.WorkspaceModeWorktree {
			if e.worktree == nil {
				actualWorkspace = core.WorkspaceModeInherit
				workspaceFallback = "worktree_manager_unavailable"
			} else {
				wtInfo, wtErr := e.worktree.Create(ctx, swarm.WorkDir, swarm.ID, t.name)
				if wtErr != nil {
					if errors.Is(wtErr, core.ErrNotGitRepo) {
						actualWorkspace = core.WorkspaceModeInherit
						workspaceFallback = "not_git_repo"
					} else {
						return nil, fmt.Errorf("为 %q 创建隔离 worktree 失败: %w", t.name, wtErr)
					}
				} else {
					actualWorkDir = wtInfo.Dir
					worktreeBranch = wtInfo.Branch
					worktreeBaseCommit = strings.TrimSpace(wtInfo.BaseCommit)
					e.setWorktreeBaseCommit(actualWorkDir, worktreeBaseCommit)
				}
			}
		}

		agentID := newRandomID("agent")
		childDepth := callerDepth + 1
		var selfHeader strings.Builder
		fmt.Fprintf(&selfHeader, "[self swarm=%s name=%s role=%s depth=%d work_dir=%s workspace=%s",
			swarm.ID, t.name, targetRole, childDepth, actualWorkDir, actualWorkspace)
		if worktreeBranch != "" {
			fmt.Fprintf(&selfHeader, " worktree_branch=%s", worktreeBranch)
		}
		if worktreeBaseCommit != "" {
			fmt.Fprintf(&selfHeader, " base_commit=%s", worktreeBaseCommit)
		}
		selfHeader.WriteString("]\n")
		selfHeader.WriteString(t.brief)
		initialPrompt := selfHeader.String()

		mcpURL := ""
		sessionToken := ""
		if e.mcpBaseURL != "" {
			sessionToken = e.RegisterSessionToken(SessionBinding{
				SwarmID:   swarm.ID,
				AgentName: t.name,
				Role:      targetRole,
				OwnerID:   call.Actor.OwnerID,
			})
			mcpURL = e.mcpBaseURL + AttributedHTTPPath(sessionToken, RoleWorker)
		}

		spawnReq := core.SpawnRequest{
			SwarmID:        swarm.ID,
			AgentID:        agentID,
			AgentName:      t.name,
			Role:           targetRole,
			NodeID:         explicitNode,
			Harness:        harness,
			Model:          model,
			Effort:         effort,
			WorkDir:        actualWorkDir,
			MCPEndpointURL: mcpURL,
			SystemPrompt:   workerCard,
			InitialPrompt:  initialPrompt,
			UseHolder:      true,
			ReadOnly:       readOnly,
		}

		var handle core.SessionHandle
		var forkMode core.ForkMode
		if forkSource != nil {
			if e.runner != nil {
				var forkErr error
				handle, forkErr = e.runner.Fork(ctx, core.ForkRequest{
					Source:       forkSourceHandle,
					Spawn:        spawnReq,
					HandoffBrief: buildGroundTruthHandoffBrief(*forkSource, t.brief),
				})
				if forkErr != nil {
					e.RevokeSessionToken(sessionToken)
					e.cleanupCreatedWorktree(ctx, swarm.WorkDir, actualWorkspace, actualWorkDir, worktreeBranch)
					return nil, fmt.Errorf("分叉派生 %q 失败: %w", t.name, forkErr)
				}
				forkMode = handle.ForkMode
				if !forkMode.Valid() {
					if strings.EqualFold(forkSource.Harness, harness) && e.runner.SupportsNativeFork(harness) {
						forkMode = core.ForkModeNativeSession
					} else {
						forkMode = core.ForkModeGroundTruthHandoff
					}
				}
			} else {
				forkMode = core.ForkModeGroundTruthHandoff
			}
		} else if e.runner != nil {
			var spawnErr error
			handle, spawnErr = e.runner.Spawn(ctx, spawnReq)
			if spawnErr != nil {
				e.RevokeSessionToken(sessionToken)
				e.cleanupCreatedWorktree(ctx, swarm.WorkDir, actualWorkspace, actualWorkDir, worktreeBranch)
				return nil, fmt.Errorf("启动成员 %q 失败: %w", t.name, spawnErr)
			}
		}

		if handle.AgentID != "" || handle.SessionID != "" {
			e.setSession(swarm.ID, t.name, handle)
		}

		actualNodeID := firstNonEmpty(handle.NodeID, nodeID)
		info := core.AgentInfo{
			ID:             agentID,
			SwarmID:        swarm.ID,
			Name:           t.name,
			Role:           targetRole,
			State:          core.AgentStateWorking,
			ParentName:     call.AgentName,
			Depth:          childDepth,
			OwnerID:        call.Actor.OwnerID,
			NodeID:         actualNodeID,
			Harness:        harness,
			Model:          model,
			Effort:         effort,
			Workspace:      actualWorkspace,
			WorkDir:        actualWorkDir,
			WorktreeBranch: worktreeBranch,
			SessionID:      handle.SessionID,
			HolderUDS:      handle.HolderUDS,
			ForkMode:       forkMode,
			Brief:          t.brief,
			Footprint:      &core.ContextFootprint{Badge: core.HealthBadgeFresh},
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		if forkSource != nil {
			info.ForkFrom = forkSource.Name
		}
		if err := e.store.SaveAgent(ctx, info); err != nil {
			e.RevokeSessionToken(sessionToken)
			return nil, fmt.Errorf("保存成员 %q 状态失败: %w", t.name, err)
		}
		e.bus.Publish(core.BusEvent{
			Kind:        core.BusEventAgentState,
			SwarmID:     swarm.ID,
			Sender:      call.AgentName,
			Agent:       &info,
			PublishedAt: now,
		})

		// 将 Brief 公开写入群板，仅归属目标成员自身，绝不对 brief 正文提取 @mention 误唤醒其他成员。
		briefText := fmt.Sprintf("@%s %s", t.name, t.brief)
		mentions := []string{t.name}
		savedMsg, err := e.store.AppendMessage(ctx, core.Message{
			SwarmID:    swarm.ID,
			SenderName: call.AgentName,
			ActorID:    call.Actor.ID,
			OwnerID:    call.Actor.OwnerID,
			Mentions:   mentions,
			Text:       briefText,
			CreatedAt:  now,
		})
		if err != nil {
			return nil, fmt.Errorf("写入 %q 公开 Brief 失败: %w", t.name, err)
		}
		e.bus.Publish(core.NewMessageEvent(savedMsg))
		latestHead = savedMsg.Seq

		item := map[string]any{
			"agent_id":        info.ID,
			"name":            info.Name,
			"role":            info.Role,
			"state":           info.State,
			"parent_name":     info.ParentName,
			"depth":           info.Depth,
			"node_id":         info.NodeID,
			"harness":         info.Harness,
			"model":           info.Model,
			"effort":          info.Effort,
			"workspace":       info.Workspace,
			"work_dir":        info.WorkDir,
			"worktree_branch": info.WorktreeBranch,
			"read_only":       readOnly,
			"brief_seq":       savedMsg.Seq,
		}
		if worktreeBaseCommit != "" {
			item["base_commit"] = worktreeBaseCommit
		}
		if info.ForkFrom != "" {
			item["fork_from"] = info.ForkFrom
			item["fork_mode"] = info.ForkMode
		}
		if workspaceFallback != "" {
			item["workspace_fallback"] = workspaceFallback
		}
		spawned = append(spawned, item)
	}

	return map[string]any{
		"agents": spawned,
		"head":   latestHead,
	}, nil
}

func (e *Engine) handleAgentStatus(ctx context.Context, call CallContext) (any, error) {
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	agents, err := e.store.ListAgents(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	debates, err := e.store.ListDebates(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}
	head, err := e.store.HeadSeq(ctx, swarm.ID)
	if err != nil {
		return nil, err
	}

	slices.SortFunc(agents, func(a, b core.AgentInfo) int {
		if a.Name == "coordinator" && b.Name != "coordinator" {
			return -1
		}
		if b.Name == "coordinator" && a.Name != "coordinator" {
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})

	swarmUsage, usageByAgent := e.resolveStatusUsage(ctx, swarm.ID, agents)

	members := make([]map[string]any, 0, len(agents))
	for _, a := range agents {
		fp := a.Footprint
		if fp == nil {
			fp = &core.ContextFootprint{Badge: core.HealthBadgeFresh}
		}
		row := map[string]any{
			"name":        a.Name,
			"role":        a.Role,
			"state":       a.State,
			"parent_name": a.ParentName,
			"depth":       a.Depth,
			"node_id":     a.NodeID,
			"harness":     a.Harness,
			"model":       a.Model,
			"effort":      a.Effort,
			"workspace":   a.Workspace,
			"work_dir":    a.WorkDir,
			"footprint":   fp,
		}
		if u, ok := usageByAgent[a.Name]; ok && u.Turns > 0 {
			row["usage"] = u
			row["usage_coverage"] = u.UsageCoverage
		} else if a.Usage != nil && a.Usage.Turns > 0 {
			uCopy := *a.Usage
			if !uCopy.UsageCoverage.Valid() {
				uCopy.UsageCoverage = core.ComputeUsageCoverage(uCopy.Turns, uCopy.UsageReportedTurns)
			}
			row["usage"] = uCopy
			row["usage_coverage"] = uCopy.UsageCoverage
		} else {
			row["usage_coverage"] = core.UsageCoverageNone
		}
		if a.WorktreeBranch != "" {
			row["branch"] = a.WorktreeBranch
			row["worktree_branch"] = a.WorktreeBranch
		}
		if a.Workspace == core.WorkspaceModeWorktree || a.WorktreeBranch != "" {
			if baseCommit := e.resolveWorktreeBaseCommit(a.WorkDir); baseCommit != "" {
				row["base_commit"] = baseCommit
			}
		}
		if a.ForkMode != "" {
			row["fork_from"] = a.ForkFrom
			row["fork_mode"] = a.ForkMode
		}
		members = append(members, row)
	}

	debateSummaries := make([]map[string]any, 0, len(debates))
	for _, d := range debates {
		debateSummaries = append(debateSummaries, map[string]any{
			"debate_id":          d.ID,
			"topic":              d.Topic,
			"status":             d.Status,
			"channel":            d.Channel,
			"blind":              d.Blind,
			"rounds":             d.Rounds,
			"participants_count": len(d.Participants),
			"result_uri":         d.ResultURI,
		})
	}

	return map[string]any{
		"swarm_id":       swarm.ID,
		"title":          swarm.Title,
		"status":         swarm.Status,
		"work_dir":       swarm.WorkDir,
		"head":           head,
		"members":        members,
		"debates":        debateSummaries,
		"usage":          swarmUsage,
		"usage_coverage": swarmUsage.UsageCoverage,
	}, nil
}

func (e *Engine) resolveStatusUsage(ctx context.Context, swarmID string, agents []core.AgentInfo) (core.UsageSummary, map[string]core.UsageSummary) {
	if us, ok := e.store.(core.UsageStore); ok {
		if sum, byAgent, err := us.GetSwarmUsage(ctx, swarmID); err == nil && sum.Turns > 0 {
			return sum, byAgent
		}
	}
	byAgent := make(map[string]core.UsageSummary)
	var total core.UsageSummary
	for _, a := range agents {
		if a.Usage == nil || a.Usage.Turns <= 0 {
			continue
		}
		u := *a.Usage
		if !u.UsageCoverage.Valid() {
			u.UsageCoverage = core.ComputeUsageCoverage(u.Turns, u.UsageReportedTurns)
		}
		if u.AvgDurationMs == 0 && u.TotalDurationMs > 0 {
			u.AvgDurationMs = u.TotalDurationMs / int64(u.Turns)
		}
		byAgent[a.Name] = u

		total.Turns += u.Turns
		total.UsageReportedTurns += u.UsageReportedTurns
		total.BillableInputTokens += u.BillableInputTokens
		total.BillableOutputTokens += u.BillableOutputTokens
		total.CacheReadTokens += u.CacheReadTokens
		total.CacheWriteTokens += u.CacheWriteTokens
		total.KnownCostUSD += u.KnownCostUSD
		total.CostKnownTurns += u.CostKnownTurns
		total.CostUnknownTurns += u.CostUnknownTurns
		total.TotalDurationMs += u.TotalDurationMs
	}
	if total.Turns > 0 {
		total.AvgDurationMs = total.TotalDurationMs / int64(total.Turns)
	}
	total.UsageCoverage = core.ComputeUsageCoverage(total.Turns, total.UsageReportedTurns)
	return total, byAgent
}

func (e *Engine) handleAgentCancel(ctx context.Context, call CallContext, args agentArgs) (any, error) {
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	name := strings.ToLower(strings.TrimSpace(args.Name))
	if name == "" {
		return nil, fmt.Errorf("%w: cancel 必须指定目标成员 name", core.ErrInvalidArgument)
	}
	target, err := e.store.GetAgent(ctx, swarm.ID, name)
	if err != nil {
		return nil, err
	}
	if call.Role == RoleWorker && !strings.EqualFold(target.ParentName, call.AgentName) {
		return nil, fmt.Errorf("%w: Worker %q 仅能中断自己派生的 Helper，无权操作 %q", core.ErrUnauthorized, call.AgentName, target.Name)
	}

	if e.runner != nil {
		handle, ok := e.getSession(swarm.ID, target.Name)
		if !ok {
			handle = core.SessionHandle{
				AgentID:   target.ID,
				NodeID:    target.NodeID,
				Harness:   target.Harness,
				SessionID: target.SessionID,
				HolderUDS: target.HolderUDS,
			}
		}
		if err := e.runner.CancelTurn(ctx, handle, ""); err != nil {
			return nil, fmt.Errorf("中断成员 %q 当前回合失败: %w", target.Name, err)
		}
	}

	now := e.now().UTC()
	if target.State == core.AgentStateWorking {
		target.State = core.AgentStateWaiting
		target.UpdatedAt = now
		if err := e.store.SaveAgent(ctx, target); err != nil {
			return nil, err
		}
		e.bus.Publish(core.BusEvent{
			Kind:        core.BusEventAgentState,
			SwarmID:     swarm.ID,
			Sender:      call.AgentName,
			Agent:       &target,
			PublishedAt: now,
		})
	}

	return map[string]any{
		"name":      target.Name,
		"state":     target.State,
		"cancelled": true,
	}, nil
}

func (e *Engine) handleAgentKill(ctx context.Context, call CallContext, args agentArgs) (any, error) {
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	name := strings.ToLower(strings.TrimSpace(args.Name))
	if name == "" {
		return nil, fmt.Errorf("%w: kill 必须指定目标成员 name", core.ErrInvalidArgument)
	}
	if name == "coordinator" {
		return nil, fmt.Errorf("%w: 不允许终止 coordinator", core.ErrUnauthorized)
	}

	target, err := e.store.GetAgent(ctx, swarm.ID, name)
	if err != nil {
		return nil, err
	}
	if call.Role == RoleWorker && !strings.EqualFold(target.ParentName, call.AgentName) {
		return nil, fmt.Errorf("%w: Worker %q 仅能终止自己派生的 Helper，无权终止 %q", core.ErrUnauthorized, call.AgentName, target.Name)
	}

	if e.runner != nil {
		handle, ok := e.popSession(swarm.ID, target.Name)
		if !ok {
			handle = core.SessionHandle{
				AgentID:   target.ID,
				NodeID:    target.NodeID,
				Harness:   target.Harness,
				SessionID: target.SessionID,
				HolderUDS: target.HolderUDS,
			}
		}
		if err := e.runner.Kill(ctx, handle); err != nil && !errors.Is(err, core.ErrNotFound) {
			return nil, fmt.Errorf("终止成员 %q 进程失败: %w", target.Name, err)
		}
	} else {
		e.popSession(swarm.ID, target.Name)
	}
	e.revokeAgentTokens(swarm.ID, target.Name)

	worktreeCleaned := false
	worktreeRetainedReason := ""
	if e.worktree != nil && target.Workspace == core.WorkspaceModeWorktree && target.WorkDir != "" && target.WorktreeBranch != "" {
		if err := e.worktree.Cleanup(ctx, swarm.WorkDir, target.WorkDir, target.WorktreeBranch, false); err != nil {
			if errors.Is(err, core.ErrDirtyWorktree) {
				worktreeRetainedReason = err.Error()
			} else {
				return nil, fmt.Errorf("清理成员 %q worktree 失败: %w", target.Name, err)
			}
		} else {
			worktreeCleaned = true
			e.deleteWorktreeBaseCommit(target.WorkDir)
		}
	}

	now := e.now().UTC()
	target.State = core.AgentStateKilled
	target.HolderUDS = ""
	target.UpdatedAt = now
	if err := e.store.SaveAgent(ctx, target); err != nil {
		return nil, err
	}
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventAgentState,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Agent:       &target,
		PublishedAt: now,
	})

	resp := map[string]any{
		"name":             target.Name,
		"state":            target.State,
		"worktree_cleaned": worktreeCleaned,
		"worktree_branch":  target.WorktreeBranch,
	}
	if worktreeRetainedReason != "" {
		resp["worktree_retained_reason"] = worktreeRetainedReason
	}
	return resp, nil
}

func (e *Engine) handleAgentPool(ctx context.Context, call CallContext) (any, error) {
	if e.poolProvider != nil {
		nodes, err := e.poolProvider(ctx)
		if err != nil {
			return nil, err
		}
		if nodes == nil {
			nodes = []core.PoolNode{}
		}
		return map[string]any{"nodes": nodes}, nil
	}

	var harnesses []core.HarnessCapability
	if e.runner != nil {
		var err error
		harnesses, err = e.runner.Harnesses(ctx)
		if err != nil {
			return nil, fmt.Errorf("查询本机驱动能力失败: %w", err)
		}
	}

	activeAgents := 0
	if call.SwarmID != "" {
		if agents, err := e.store.ListAgents(ctx, call.SwarmID); err == nil {
			for _, a := range agents {
				if a.State == core.AgentStateWorking || a.State == core.AgentStateWaiting {
					activeAgents++
				}
			}
		}
	}

	node := core.PoolNode{
		NodeID:       e.localNodeID,
		Name:         e.localNodeID,
		Local:        true,
		Online:       true,
		OS:           runtime.GOOS,
		Arch:         runtime.GOARCH,
		Harnesses:    harnesses,
		ActiveAgents: activeAgents,
		LastSeenAt:   e.now().UTC(),
	}
	return map[string]any{
		"nodes": []core.PoolNode{node},
	}, nil
}

func (e *Engine) handleAgentTitle(ctx context.Context, call CallContext, args agentArgs) (any, error) {
	if call.Role != RoleCoordinator {
		return nil, fmt.Errorf("%w: 仅 coordinator 可修改蜂群标题", core.ErrUnauthorized)
	}
	swarm, err := e.requireSwarm(ctx, call.SwarmID)
	if err != nil {
		return nil, err
	}
	newTitle := firstNonEmpty(args.Title, args.Name, args.Brief)
	if newTitle == "" {
		return nil, fmt.Errorf("%w: title 操作必须提供非空标题（name/title/brief）", core.ErrInvalidArgument)
	}
	swarm.Title = newTitle
	swarm.UpdatedAt = e.now().UTC()
	if err := e.store.SaveSwarm(ctx, swarm); err != nil {
		return nil, err
	}
	swCopy := swarm
	e.bus.Publish(core.BusEvent{
		Kind:        core.BusEventSwarm,
		SwarmID:     swarm.ID,
		Sender:      call.AgentName,
		Swarm:       &swCopy,
		PublishedAt: swarm.UpdatedAt,
	})
	return map[string]any{
		"swarm_id": swarm.ID,
		"title":    swarm.Title,
	}, nil
}

func (e *Engine) lookupCallerAgent(ctx context.Context, swarmID, name string) (core.AgentInfo, bool, error) {
	a, err := e.store.GetAgent(ctx, swarmID, name)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return core.AgentInfo{}, false, nil
		}
		return core.AgentInfo{}, false, err
	}
	return a, true, nil
}

func (e *Engine) cleanupCreatedWorktree(ctx context.Context, repoDir string, ws core.WorkspaceMode, dir, branch string) {
	if e.worktree != nil && ws == core.WorkspaceModeWorktree && dir != "" && branch != "" {
		_ = e.worktree.Cleanup(ctx, repoDir, dir, branch, true)
		e.deleteWorktreeBaseCommit(dir)
	}
}

type worktreeInfoLookup interface {
	Lookup(worktreeDir string) (core.WorktreeInfo, bool)
}

func (e *Engine) resolveWorktreeBaseCommit(workDir string) string {
	dir := strings.TrimSpace(workDir)
	if dir == "" {
		return ""
	}
	if commit := e.getWorktreeBaseCommit(dir); commit != "" {
		return commit
	}
	if lookup, ok := e.worktree.(worktreeInfoLookup); ok {
		if info, found := lookup.Lookup(dir); found && strings.TrimSpace(info.BaseCommit) != "" {
			commit := strings.TrimSpace(info.BaseCommit)
			e.setWorktreeBaseCommit(dir, commit)
			return commit
		}
	}
	if commit := readWorktreeBaseCommitFromDisk(dir); commit != "" {
		e.setWorktreeBaseCommit(dir, commit)
		return commit
	}
	return ""
}

// readWorktreeBaseCommitFromDisk 零子进程读取联接 worktree 私有 gitdir 中持久化的 nerv-base-commit 元数据。
func readWorktreeBaseCommitFromDisk(workDir string) string {
	raw, err := os.ReadFile(filepath.Join(workDir, ".git"))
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
		gitDir = filepath.Join(workDir, gitDir)
	}
	meta, err := os.ReadFile(filepath.Join(filepath.Clean(gitDir), "nerv-base-commit"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(meta))
}

func parseSpawnRole(raw string) (core.AgentRole, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(core.AgentRoleWorker):
		return core.AgentRoleWorker, nil
	case string(core.AgentRoleVerifier):
		return core.AgentRoleVerifier, nil
	default:
		return "", fmt.Errorf("%w: spawn 仅允许 role=worker|verifier，收到 %q", core.ErrInvalidArgument, raw)
	}
}

func resolveSpawnWorkspace(raw string, role core.AgentRole) (core.WorkspaceMode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" {
		return core.NormalizeWorkspaceMode(trimmed)
	}
	if role == core.AgentRoleVerifier {
		return core.WorkspaceModeInherit, nil
	}
	return core.WorkspaceModeWorktree, nil
}

func buildSpawnTargets(baseName, brief string, n int, tasks []string) ([]spawnTarget, error) {
	base := strings.ToLower(strings.TrimSpace(baseName))
	if base == "" {
		return nil, fmt.Errorf("%w: spawn 必须提供成员名 name", core.ErrInvalidArgument)
	}
	if n < 0 {
		return nil, fmt.Errorf("%w: n 不能为负数 (%d)", core.ErrInvalidArgument, n)
	}
	if len(tasks) > 0 && n > 1 {
		return nil, fmt.Errorf("%w: tasks[] 与 n>1 互斥，不能同时指定", core.ErrInvalidArgument)
	}
	trimmedBrief := strings.TrimSpace(brief)
	if trimmedBrief == "" && len(tasks) == 0 {
		return nil, fmt.Errorf("%w: spawn 必须提供非空 brief 或 tasks[]", core.ErrInvalidArgument)
	}

	var targets []spawnTarget
	switch {
	case len(tasks) > 0:
		targets = make([]spawnTarget, 0, len(tasks))
		for i, task := range tasks {
			tText := strings.TrimSpace(task)
			if tText == "" {
				return nil, fmt.Errorf("%w: tasks[%d] 不能为空", core.ErrInvalidArgument, i)
			}
			name := fmt.Sprintf("%s-%d", base, i+1)
			if err := validateAgentName(name); err != nil {
				return nil, err
			}
			fullBrief := tText
			if trimmedBrief != "" {
				fullBrief = fmt.Sprintf("分片任务：%s\n\n共享要求：%s", tText, trimmedBrief)
			}
			targets = append(targets, spawnTarget{name: name, brief: fullBrief})
		}
	case n > 1:
		targets = make([]spawnTarget, 0, n)
		for i := 0; i < n; i++ {
			name := fmt.Sprintf("%s-%d", base, i+1)
			if err := validateAgentName(name); err != nil {
				return nil, err
			}
			targets = append(targets, spawnTarget{name: name, brief: trimmedBrief})
		}
	default:
		if err := validateAgentName(base); err != nil {
			return nil, err
		}
		targets = []spawnTarget{{name: base, brief: trimmedBrief}}
	}
	return targets, nil
}

func validateAgentName(name string) error {
	if len(name) == 0 || len(name) > 24 {
		return fmt.Errorf("%w: 成员名 %q 长度必须在 1..24 之间", core.ErrInvalidArgument, name)
	}
	if name == "all" || name == "system" || name == "coordinator" || strings.HasPrefix(name, "coordinator-") {
		return fmt.Errorf("%w: 成员名 %q 为保留名称", core.ErrInvalidArgument, name)
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		isLower := b >= 'a' && b <= 'z'
		isDigit := b >= '0' && b <= '9'
		if i == 0 && !isLower && !isDigit {
			return fmt.Errorf("%w: 成员名 %q 必须以小写字母或数字开头", core.ErrInvalidArgument, name)
		}
		if !isLower && !isDigit && b != '-' && b != '_' {
			return fmt.Errorf("%w: 成员名 %q 仅允许小写字母、数字、- 和 _", core.ErrInvalidArgument, name)
		}
	}
	return nil
}

func buildGroundTruthHandoffBrief(src core.AgentInfo, nextBrief string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[ground_truth_handoff from=%s harness=%s work_dir=%s", src.Name, src.Harness, src.WorkDir)
	if src.WorktreeBranch != "" {
		fmt.Fprintf(&b, " branch=%s", src.WorktreeBranch)
	}
	b.WriteString("]\n")
	if src.Brief != "" {
		fmt.Fprintf(&b, "源目标：%s\n", src.Brief)
	}
	fmt.Fprintf(&b, "接续任务：%s", nextBrief)
	return b.String()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
