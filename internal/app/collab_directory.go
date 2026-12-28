package app

import (
	"context"
	"slices"
	"strings"

	"github.com/nerv-project/nerv/internal/collab"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

var _ collab.AgentDirectory = (*appAgentDirectory)(nil)

// appAgentDirectory 在组合根实现 M3 collab.AgentDirectory，
// 供定序器将同 Swarm/Room 的 @name 解析为规范 agent_id，并供任务同步查询成员角色。
type appAgentDirectory struct {
	backend *appBackend
}

func newAppAgentDirectory(b *appBackend) collab.AgentDirectory {
	return &appAgentDirectory{backend: b}
}

func (d *appAgentDirectory) ResolveMention(ctx context.Context, scope collab.MentionResolveContext, rawMention string) (string, bool) {
	if d == nil || d.backend == nil {
		return "", false
	}
	mention := strings.TrimPrefix(strings.TrimSpace(rawMention), "@")
	if mention == "" {
		return "", false
	}
	switch strings.ToLower(mention) {
	case "all", "everyone", "swarm":
		return "", false
	}

	agents := d.backend.loadAgentSnapshotMap(ctx)
	if len(agents) == 0 {
		return "", false
	}

	// 按确定性顺序排列候选成员，避免 map 遍历顺序引入不确定性。
	sortedIDs := make([]string, 0, len(agents))
	for id := range agents {
		sortedIDs = append(sortedIDs, id)
	}
	slices.Sort(sortedIDs)

	pickBest := func(candidates []*nervv1.Agent) (*nervv1.Agent, bool) {
		if len(candidates) == 0 {
			return nil, false
		}
		// 优先选择非 DEAD 存活成员，其次选择最新 run_epoch。
		best := candidates[0]
		for _, c := range candidates[1:] {
			bestDead := best.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD
			cDead := c.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD
			if bestDead && !cDead {
				best = c
				continue
			}
			if bestDead == cDead && c.GetRunEpoch() > best.GetRunEpoch() {
				best = c
			}
		}
		return best, true
	}

	matchFromPool := func(pool []*nervv1.Agent, allowRoleFallback bool) (string, bool) {
		// 1. agent_id 精确命中
		for _, ag := range pool {
			if ag.GetAgentId() == mention {
				return ag.GetAgentId(), true
			}
		}
		// 2. name 精确命中
		var exactName []*nervv1.Agent
		for _, ag := range pool {
			if strings.TrimSpace(ag.GetName()) == mention {
				exactName = append(exactName, ag)
			}
		}
		if ag, ok := pickBest(exactName); ok {
			return ag.GetAgentId(), true
		}
		// 3. name 忽略大小写命中
		var foldName []*nervv1.Agent
		for _, ag := range pool {
			if name := strings.TrimSpace(ag.GetName()); name != "" && strings.EqualFold(name, mention) {
				foldName = append(foldName, ag)
			}
		}
		if ag, ok := pickBest(foldName); ok {
			return ag.GetAgentId(), true
		}
		// 4. Swarm 内仅存在唯一同角色成员时允许按角色别名（如 @coordinator）解析
		if allowRoleFallback {
			var liveRole, allRole []*nervv1.Agent
			for _, ag := range pool {
				if strings.EqualFold(strings.TrimSpace(ag.GetRole()), mention) {
					allRole = append(allRole, ag)
					if ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
						liveRole = append(liveRole, ag)
					}
				}
			}
			if len(liveRole) == 1 {
				return liveRole[0].GetAgentId(), true
			}
			if len(liveRole) == 0 && len(allRole) == 1 {
				return allRole[0].GetAgentId(), true
			}
		}
		return "", false
	}

	stream := scope.Stream
	if stream != nil && stream.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
		swarmID := strings.TrimSpace(stream.GetScopeId())
		var pool []*nervv1.Agent
		for _, id := range sortedIDs {
			ag := agents[id]
			if ag != nil && ag.GetSwarmId() == swarmID {
				pool = append(pool, ag)
			}
		}
		return matchFromPool(pool, true)
	}

	if stream != nil && stream.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_ROOM {
		if len(scope.ParticipantIDs) > 0 {
			partSet := make(map[string]struct{}, len(scope.ParticipantIDs))
			for _, pid := range scope.ParticipantIDs {
				p := strings.TrimSpace(pid)
				if p == "" {
					continue
				}
				if p == mention {
					return p, true
				}
				partSet[p] = struct{}{}
			}
			var pool []*nervv1.Agent
			for _, id := range sortedIDs {
				if _, ok := partSet[id]; ok {
					pool = append(pool, agents[id])
				}
			}
			if resolved, ok := matchFromPool(pool, false); ok {
				return resolved, true
			}
			return "", false
		}
		// 无参会者列表时按同 Owner 消歧
		var pool []*nervv1.Agent
		for _, id := range sortedIDs {
			ag := agents[id]
			if ag != nil && (scope.OwnerID == "" || ag.GetOwnerId() == "" || ag.GetOwnerId() == scope.OwnerID) {
				pool = append(pool, ag)
			}
		}
		return matchFromPool(pool, false)
	}

	// 其他作用域仅允许精确 agent_id 匹配
	if ag, ok := agents[mention]; ok && ag != nil {
		return ag.GetAgentId(), true
	}
	return "", false
}

func (d *appAgentDirectory) AgentRole(ctx context.Context, swarmID, agentID string) string {
	if d == nil || d.backend == nil {
		return ""
	}
	target := strings.TrimSpace(agentID)
	if target == "" {
		return ""
	}
	if d.backend.rt != nil && d.backend.rt.Runner != nil {
		if rec, err := d.backend.rt.Runner.GetAgent(ctx, target); err == nil && rec != nil && rec.Agent != nil {
			if swarmID == "" || rec.Agent.GetSwarmId() == swarmID {
				return strings.TrimSpace(rec.Agent.GetRole())
			}
		}
	}
	if d.backend.kvStore() != nil {
		var ag nervv1.Agent
		if d.backend.getProtoKV(ctx, kvBucketAgents, target, &ag) == nil && ag.GetAgentId() != "" {
			if swarmID == "" || ag.GetSwarmId() == swarmID {
				return strings.TrimSpace(ag.GetRole())
			}
		}
	}
	// 兜底兼容：若传入成员名称而非 agent_id，在指定 Swarm 内反查其角色。
	if swarmID != "" {
		agents := d.backend.loadAgentSnapshotMap(ctx)
		for _, ag := range agents {
			if ag != nil && ag.GetSwarmId() == swarmID && strings.EqualFold(strings.TrimSpace(ag.GetName()), target) {
				return strings.TrimSpace(ag.GetRole())
			}
		}
	}
	return ""
}

// cancelAutoTasksForAgent 在 Agent 被终止（KILL/RETIRE）或同步进入 DEAD 终态时，收口其未终态 auto_msg 自动任务。
func (b *appBackend) cancelAutoTasksForAgent(ctx context.Context, agentID, reason string) {
	if b == nil || b.collabEngine == nil || b.hubCollab != nil {
		return
	}
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return
	}
	_, _ = b.collabEngine.CancelActiveAutoTasksByAssignee(ctx, agentID, reason)
}

// cancelAutoTasksForEmergencyStop 在急停生效后按停止作用域收口孤儿 IN_PROGRESS 自动任务。
func (b *appBackend) cancelAutoTasksForEmergencyStop(ctx context.Context, req *nervv1.EmergencyStopRequest, affectedNodes []string) {
	if b == nil || b.collabEngine == nil || b.hubCollab != nil || req == nil {
		return
	}
	const reason = "emergency_stop"
	if swarmID := strings.TrimSpace(req.GetSwarmId()); swarmID != "" {
		_, _ = b.collabEngine.CancelActiveAutoTasksBySwarm(ctx, swarmID, reason)
		return
	}
	if agentID := strings.TrimSpace(req.GetAgentId()); agentID != "" {
		_, _ = b.collabEngine.CancelActiveAutoTasksByAssignee(ctx, agentID, reason)
		return
	}

	nodeSet := make(map[string]struct{}, len(affectedNodes)+1)
	for _, nid := range affectedNodes {
		if n := strings.TrimSpace(nid); n != "" {
			nodeSet[n] = struct{}{}
		}
	}
	if nid := strings.TrimSpace(req.GetNodeId()); nid != "" {
		nodeSet[nid] = struct{}{}
	}
	if len(nodeSet) == 0 && b.rt != nil && b.cfg.NodeID != "" {
		nodeSet[b.cfg.NodeID] = struct{}{}
	}
	if len(nodeSet) == 0 {
		return
	}

	agents := b.loadAgentSnapshotMap(ctx)
	swarmsOnStoppedNodes := make(map[string]bool)
	swarmsWithOtherLiveNodes := make(map[string]bool)
	for _, ag := range agents {
		if ag == nil {
			continue
		}
		if _, hit := nodeSet[ag.GetNodeId()]; hit {
			_, _ = b.collabEngine.CancelActiveAutoTasksByAssignee(ctx, ag.GetAgentId(), reason)
			if ag.GetSwarmId() != "" {
				swarmsOnStoppedNodes[ag.GetSwarmId()] = true
			}
		} else if ag.GetSwarmId() != "" && ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			swarmsWithOtherLiveNodes[ag.GetSwarmId()] = true
		}
	}
	for sid := range swarmsOnStoppedNodes {
		if !swarmsWithOtherLiveNodes[sid] {
			_, _ = b.collabEngine.CancelActiveAutoTasksBySwarm(ctx, sid, reason)
		}
	}
}
