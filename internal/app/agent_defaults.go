package app

import (
	"context"
	"slices"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"google.golang.org/protobuf/proto"
)

// preferredCodingHarnesses 定义未显式指定 harness 且无调用方可继承时的自动选择优先级（末尾兜底 sdk）。
var preferredCodingHarnesses = []string{"codex", "claude", "antigravity", "opencode", "pi"}

type callerAgentSnapshot struct {
	AgentID        string
	SwarmID        string
	NodeID         string
	Harness        string
	Model          string
	Effort         string
	WorkDir        string
	PermissionMode nervv1alpha1.PermissionMode
}

// PickPreferredCodingHarness 按既定编码 Harness 优先级从目标节点可用列表中择优；
// 当目标节点仅含 sdk 或未上报真实编码 Harness 时自然回落 "sdk"。
func PickPreferredCodingHarness(available []string) string {
	for _, want := range preferredCodingHarnesses {
		for _, got := range available {
			if strings.EqualFold(strings.TrimSpace(got), want) {
				return want
			}
		}
	}
	return "sdk"
}

func containsHarnessFold(list []string, target string) bool {
	target = strings.TrimSpace(target)
	if target == "" {
		return false
	}
	for _, item := range list {
		if strings.EqualFold(strings.TrimSpace(item), target) {
			return true
		}
	}
	return false
}

func parsePermissionModeToken(raw string) nervv1alpha1.PermissionMode {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "read_only", "permission_mode_read_only":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY
	case "ask", "permission_mode_ask":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK
	case "auto_workspace", "permission_mode_auto_workspace":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE
	case "full_auto", "permission_mode_full_auto":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO
	default:
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED
	}
}

// applyAgentProjectMeta 将 Swarm 所属 project_id 写入 Agent DisplayMeta，供 Turn-0 自描述头与 swarm_ctl 透传。
func applyAgentProjectMeta(ag *nervv1.Agent, projectID string) {
	pid := strings.TrimSpace(projectID)
	if ag == nil || pid == "" {
		return
	}
	ensureAgentDisplayTokens(ag)[metaKeyProjectID] = pid
}

func (b *appBackend) resolveSwarmProjectID(ctx context.Context, swarmID string) string {
	sid := strings.TrimSpace(swarmID)
	if b == nil || sid == "" || b.kvStore() == nil {
		return ""
	}
	var sw nervv1.Swarm
	if err := b.getProtoKV(ctx, kvBucketSwarms, sid, &sw); err == nil {
		return strings.TrimSpace(sw.GetProjectId())
	}
	return ""
}

// lookupCallerAgent 若调用方属于同 Swarm 内的已有 Agent（托管 Runner 或 KV 中的外部/远端 Coordinator），
// 提取其运行参数用于 StartAgent / swarm_ctl(add) 的零配置默认值继承。
func (b *appBackend) lookupCallerAgent(ctx context.Context, caller *nervv1.Principal, swarmID string) *callerAgentSnapshot {
	if b == nil || caller == nil {
		return nil
	}
	agentID := strings.TrimSpace(caller.GetSubjectId())
	if agentID == "" {
		return nil
	}

	var ag *nervv1.Agent
	var workDir, effort string
	var permMode nervv1alpha1.PermissionMode

	if b.rt != nil && b.rt.Runner != nil {
		if rec, err := b.rt.Runner.GetAgent(ctx, agentID); err == nil && rec != nil && rec.Agent != nil {
			ag = rec.Agent
			workDir = strings.TrimSpace(rec.WorkDir)
			effort = strings.TrimSpace(rec.Effort)
			permMode = rec.PermissionMode
		}
	}
	if ag == nil && b.kvStore() != nil {
		var kvAg nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &kvAg); err == nil && kvAg.GetAgentId() != "" {
			ag = &kvAg
		}
	}
	if ag == nil {
		return nil
	}
	if swarmID != "" && ag.GetSwarmId() != "" && ag.GetSwarmId() != swarmID {
		return nil
	}
	if caller.GetOwnerId() != "" && ag.GetOwnerId() != "" && caller.GetOwnerId() != ag.GetOwnerId() {
		return nil
	}

	tokens := ag.GetDisplayMeta().GetTokens()
	if workDir == "" {
		workDir = strings.TrimSpace(tokens["work_dir"])
	}
	if effort == "" {
		effort = strings.TrimSpace(tokens["effort"])
	}
	if permMode == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		permMode = parsePermissionModeToken(tokens["permission_mode"])
	}

	return &callerAgentSnapshot{
		AgentID:        ag.GetAgentId(),
		SwarmID:        ag.GetSwarmId(),
		NodeID:         strings.TrimSpace(ag.GetNodeId()),
		Harness:        strings.TrimSpace(ag.GetHarness()),
		Model:          strings.TrimSpace(ag.GetModel()),
		Effort:         effort,
		WorkDir:        workDir,
		PermissionMode: permMode,
	}
}

// pickFallbackNodeID 为未显式指定 node_id 且无调用方可继承的请求选取回退执行节点：
// 本机具备 Runner 时落本机节点，纯 Hub 角色按字典序选首个归属合法的 ACTIVE 在线节点。
func (b *appBackend) pickFallbackNodeID(ctx context.Context, caller *nervv1.Principal, swarmID string) string {
	if b == nil {
		return ""
	}
	if b.rt != nil && b.rt.Runner != nil && strings.TrimSpace(b.cfg.NodeID) != "" {
		return strings.TrimSpace(b.cfg.NodeID)
	}
	ownerID := ""
	if caller != nil {
		ownerID = strings.TrimSpace(caller.GetOwnerId())
	}
	resp, err := b.ListNodes(ctx, &nervv1.ListNodesRequest{OwnerId: ownerID})
	if err != nil || resp == nil {
		return ""
	}
	for _, n := range resp.GetNodes() {
		if n == nil || strings.TrimSpace(n.GetNodeId()) == "" {
			continue
		}
		if n.GetNodeId() == b.cfg.NodeID {
			continue
		}
		if n.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE || !n.GetOnline() {
			continue
		}
		if allowed := n.GetAllowedSwarms(); len(allowed) > 0 && swarmID != "" && !slices.Contains(allowed, swarmID) {
			continue
		}
		return strings.TrimSpace(n.GetNodeId())
	}
	return ""
}

// availableHarnessesForNode 查询目标节点已上报（或本机已探测）的可用 Harness 列表。
func (b *appBackend) availableHarnessesForNode(ctx context.Context, nodeID string) []string {
	if b == nil {
		return nil
	}
	nid := strings.TrimSpace(nodeID)
	if nid != "" && b.kvStore() != nil {
		var n nervv1.Node
		if err := b.getProtoKV(ctx, kvBucketNodes, nid, &n); err == nil {
			if hs := n.GetBeacon().GetHarnesses(); len(hs) > 0 {
				return slices.Clone(hs)
			}
		}
		if entry, err := b.kvStore().Get(ctx, kvBucketCapabilityEvidence, nid); err == nil && len(entry.Value) > 0 {
			var stored nervv1.ListCapabilityEvidenceResponse
			if proto.Unmarshal(entry.Value, &stored) == nil {
				var hs []string
				for _, it := range stored.GetItems() {
					if it == nil || it.GetEvidence() == nil {
						continue
					}
					if isHarnessAvailable(it.GetEvidence()) {
						if bin := strings.TrimSpace(it.GetEvidence().GetBinary()); bin != "" {
							hs = append(hs, bin)
						}
					}
				}
				if len(hs) > 0 {
					return hs
				}
			}
		}
	}
	// Standalone 或尚未完成首次 Beacon 时，仅当本机注册表含编码驱动才实测可用性，纯 fake/sdk-only 节点零额外探测开销。
	if nid == strings.TrimSpace(b.cfg.NodeID) && b.drivers != nil {
		registered := b.drivers.List()
		hasCodingCandidate := false
		for _, want := range preferredCodingHarnesses {
			if containsHarnessFold(registered, want) {
				hasCodingCandidate = true
				break
			}
		}
		if !hasCodingCandidate {
			return registered
		}
		harnesses, _ := probeLocalHarnesses(ctx, b.drivers)
		return harnesses
	}
	return nil
}

// resolveStartAgentDefaults 统一执行 StartAgent / swarm_ctl(add) 的零配置默认值继承与智能推导：
// 1. node_id：调用方节点 -> 本机执行节点 / 首个在线 ACTIVE 节点；
// 2. harness：调用方 harness（目标节点支持时） -> 目标节点编码 Harness 优先级（codex/claude/antigravity/opencode/pi） -> sdk；
// 3. model & effort：目标 harness 与调用方一致时自动继承；
// 4. work_dir：同节点未显式指定时继承调用方 work_dir；
// 5. permission_mode：verifier 默认 READ_ONLY；worker/coordinator 继承调用方或默认 AUTO_WORKSPACE。
func (b *appBackend) resolveStartAgentDefaults(
	ctx context.Context,
	caller *nervv1.Principal,
	req *nervv1alpha1.StartAgentRequest,
) (resolved *nervv1alpha1.StartAgentRequest, workspaceMode string, projectID string) {
	eff := proto.Clone(req).(*nervv1alpha1.StartAgentRequest)
	callerAg := b.lookupCallerAgent(ctx, caller, strings.TrimSpace(eff.GetSwarmId()))

	role := strings.TrimSpace(eff.GetRole())
	if role == "" {
		role = "worker"
	}
	eff.Role = role

	nodeID := strings.TrimSpace(eff.GetNodeId())
	if nodeID == "" && callerAg != nil && callerAg.NodeID != "" {
		nodeID = callerAg.NodeID
	}
	if nodeID == "" {
		nodeID = b.pickFallbackNodeID(ctx, caller, strings.TrimSpace(eff.GetSwarmId()))
	}
	eff.NodeId = nodeID

	harness := strings.TrimSpace(eff.GetHarness())
	if harness == "" {
		avail := b.availableHarnessesForNode(ctx, nodeID)
		if callerAg != nil && callerAg.Harness != "" && (len(avail) == 0 || containsHarnessFold(avail, callerAg.Harness)) {
			harness = callerAg.Harness
		} else {
			harness = PickPreferredCodingHarness(avail)
		}
	}
	eff.Harness = harness

	if callerAg != nil && callerAg.Harness != "" && strings.EqualFold(harness, callerAg.Harness) {
		if strings.TrimSpace(eff.GetModel()) == "" && callerAg.Model != "" {
			eff.Model = callerAg.Model
		}
		if strings.TrimSpace(eff.GetEffort()) == "" && callerAg.Effort != "" {
			eff.Effort = callerAg.Effort
		}
	}

	if strings.TrimSpace(eff.GetWorkDir()) == "" && callerAg != nil && callerAg.WorkDir != "" {
		if callerAg.NodeID == "" || nodeID == "" || callerAg.NodeID == nodeID {
			eff.WorkDir = callerAg.WorkDir
		}
	}

	if eff.GetPermissionMode() == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		switch strings.ToLower(role) {
		case "verifier":
			eff.PermissionMode = nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY
		case "worker", "coordinator":
			if callerAg != nil && callerAg.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
				eff.PermissionMode = callerAg.PermissionMode
			} else {
				eff.PermissionMode = nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE
			}
		default:
			if callerAg != nil && callerAg.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
				eff.PermissionMode = callerAg.PermissionMode
			}
		}
	}

	workspaceMode = extractWorkspaceMode(ctx, eff.GetWorkspaceBinding())
	projectID = b.resolveSwarmProjectID(ctx, eff.GetSwarmId())
	return eff, workspaceMode, projectID
}
