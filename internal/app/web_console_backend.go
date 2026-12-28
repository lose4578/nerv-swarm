package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/policy/profile"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type peerMTLSObs struct {
	peerAuthorityID string
	fingerprint     string
	notAfter        time.Time
	lastHandshakeAt time.Time
	lastError       string
}

func (b *appBackend) recordMTLSPeerHandshake(peerOwnerID, peerAuthorityID, fingerprint string, notAfter time.Time) {
	if b == nil || strings.TrimSpace(peerOwnerID) == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.peerMTLSStatus == nil {
		b.peerMTLSStatus = make(map[string]*peerMTLSObs)
	}
	b.peerMTLSStatus[peerOwnerID] = &peerMTLSObs{
		peerAuthorityID: peerAuthorityID,
		fingerprint:     fingerprint,
		notAfter:        notAfter,
		lastHandshakeAt: time.Now().UTC(),
	}
}

// ---------------- G-01..G-03 / G-11 / G-12 SwarmService 扩展 ----------------

func (b *appBackend) ListAgents(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListAgentsRequest) (*nervv1.ListAgentsResponse, error) {
	byID := make(map[string]*nervv1.Agent)

	if b.transport != nil && b.transport.KVStore() != nil {
		seen := make(map[string]struct{})
		b.mu.RLock()
		for k := range b.agentKeys {
			seen[k] = struct{}{}
		}
		b.mu.RUnlock()
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			seen[k] = struct{}{}
		}
		for k := range seen {
			var ag nervv1.Agent
			if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err == nil && ag.GetAgentId() != "" {
				byID[ag.GetAgentId()] = &ag
			}
		}
	}
	if b.rt != nil && b.rt.Runner != nil {
		if recs, err := b.rt.Runner.ListAgents(ctx); err == nil {
			for _, rec := range recs {
				if rec != nil && rec.Agent != nil && rec.Agent.GetAgentId() != "" {
					cp := proto.Clone(rec.Agent).(*nervv1.Agent)
					applyAgentLaunchDisplayMeta(cp, rec.WorkDir, rec.PermissionMode, rec.Effort)
					byID[cp.GetAgentId()] = cp
				}
			}
		}
	}

	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	viewerOwner := ""
	if viewer != nil {
		viewerOwner = viewer.GetOwnerId()
	}

	var out []*nervv1.Agent
	for _, id := range ids {
		ag := byID[id]
		if req.GetSwarmId() != "" && ag.GetSwarmId() != req.GetSwarmId() {
			continue
		}
		if req.GetNodeId() != "" && ag.GetNodeId() != req.GetNodeId() {
			continue
		}
		if req.GetRole() != "" && ag.GetRole() != req.GetRole() {
			continue
		}
		if req.GetOwnerId() != "" && ag.GetOwnerId() != req.GetOwnerId() {
			continue
		}
		if len(req.GetRuntimeStates()) > 0 && !slices.Contains(req.GetRuntimeStates(), ag.GetRuntimeState()) {
			continue
		}
		cp := proto.Clone(ag).(*nervv1.Agent)
		// 跨 Owner 敏感字段过滤（Doc 03 & RFC-0003 §8.4 + G-30）：隐藏 blocked_reason 原文与 workspace_binding 并置 redacted=true。
		if viewerOwner != "" && cp.GetOwnerId() != "" && cp.GetOwnerId() != viewerOwner {
			cp.BlockedReason = ""
			cp.WorkspaceBinding = nil
			if cp.GetDisplayMeta() != nil && len(cp.GetDisplayMeta().GetTokens()) > 0 {
				delete(cp.DisplayMeta.Tokens, "work_dir")
			}
			cp.Redacted = true
		}
		out = append(out, cp)
		if req.GetPageSize() > 0 && uint32(len(out)) >= req.GetPageSize() {
			break
		}
	}
	return &nervv1.ListAgentsResponse{Agents: out}, nil
}

func startAgentRequestDigest(req *nervv1alpha1.StartAgentRequest) string {
	wb := req.GetWorkspaceBinding()
	var wbStr string
	if wb != nil {
		wbStr = wb.GetRepoId() + "|" + wb.GetWorktreeId() + "|" + wb.GetBaseCommit() + "|" + wb.GetTreeDigest()
	}
	raw := strings.Join([]string{
		req.GetSwarmId(),
		req.GetNodeId(),
		req.GetHarness(),
		req.GetModel(),
		req.GetRole(),
		strings.Join(req.GetRoleFlags(), ","),
		req.GetProfileName(),
		req.GetExpectedProfileDigest(),
		fmt.Sprintf("%d", req.GetPromptMode()),
		wbStr,
		req.GetName(),
		req.GetInitialTaskBody(),
		strings.Join(req.GetRefUris(), ","),
		req.GetWorkDir(),
		fmt.Sprintf("%d", req.GetPermissionMode()),
		req.GetEffort(),
	}, "\x00")
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) StartAgent(ctx context.Context, req *nervv1alpha1.StartAgentRequest) (*nervv1alpha1.StartAgentResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	caller := b.principalFor(ctx, req.GetOpKey())
	if b.kvStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法保证 StartAgent 幂等")
	}

	// 校验 Profile 并按单源冻结 EffectiveLaunchPlan 计算 32B 摘要。
	profileRaw, pErr := loadOwnerProfileBytes(req.GetProfileName())
	if pErr != nil {
		return nil, pErr
	}
	profSum := sha256.Sum256(profileRaw)
	profDigest := hex.EncodeToString(profSum[:])
	if exp := strings.TrimSpace(req.GetExpectedProfileDigest()); exp != "" && !strings.EqualFold(exp, profDigest) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"expected_profile_digest 不匹配 (got=%s, actual=%s)", exp, profDigest)
	}

	rawReqDigest := startAgentRequestDigest(req)
	effReq, workspaceMode, projectID := b.resolveStartAgentDefaults(ctx, caller, req)

	role := effReq.GetRole()
	harness := effReq.GetHarness()
	nodeID := effReq.GetNodeId()

	// Hub（rt==nil）或目标非本机时经 ControlBus 派发至远端执行节点。
	if b.rt == nil || b.rt.Runner == nil || nodeID != b.cfg.NodeID {
		return b.dispatchRemoteStartAgentWithMeta(ctx, caller, effReq, rawReqDigest, workspaceMode, projectID)
	}

	// 本机执行前先展开 ~ 并校验基础工作目录真实存在；留空时显式回落至安全隔离工作目录，严禁继承 nervd data_dir。
	workDir, err := resolveLocalWorkDir(effReq.GetWorkDir(), b.cfg.DataDir, effReq.GetSwarmId())
	if err != nil {
		return nil, err
	}
	effort := strings.TrimSpace(effReq.GetEffort())

	promptMode := effReq.GetPromptMode()
	if promptMode == nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
		promptMode = nervv1.PromptMode_PROMPT_MODE_DEFAULT
	}
	launchSpec := policy.AgentLaunchSpec{
		SwarmID:          effReq.GetSwarmId(),
		Name:             strings.TrimSpace(effReq.GetName()),
		Role:             role,
		RoleFlags:        slices.Clone(effReq.GetRoleFlags()),
		Harness:          harness,
		Model:            effReq.GetModel(),
		Effort:           effort,
		WorkDir:          workDir,
		PermissionMode:   effReq.GetPermissionMode(),
		NodeID:           nodeID,
		PromptMode:       promptMode,
		WorkspaceBinding: effReq.GetWorkspaceBinding(),
		InitialTaskBody:  effReq.GetInitialTaskBody(),
		RefURIs:          slices.Clone(effReq.GetRefUris()),
	}
	var frozenPlan *spi.EffectiveLaunchPlan
	var effectivePlanDigest []byte
	if b.profileLoader != nil {
		frozen, fErr := b.profileLoader.FreezeAgentLaunchPlan(profileRaw, nil, launchSpec)
		if fErr != nil {
			return nil, fErr
		}
		frozenPlan = frozen
		effectivePlanDigest = frozen.EffectivePlanDigest
	} else {
		effectivePlanDigest = policy.ComputeAgentLaunchPlanDigest(&spi.EffectiveLaunchPlan{
			OwnerProfileDigest: profDigest,
			PromptMode:         promptMode,
		}, launchSpec)
	}

	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "start_agent", effReq.GetOpKey(), rawReqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.StartAgentRespPB) > 0 {
		var cached nervv1alpha1.StartAgentResponse
		if proto.Unmarshal(cachedOp.StartAgentRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	agID := deterministicAgentIDForStart(effReq.GetOpKey())
	name := strings.TrimSpace(effReq.GetName())
	if name == "" {
		name = role + "-" + agID[len(agID)-4:]
	}
	mcpRole := nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER
	switch role {
	case "coordinator":
		mcpRole = nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER
	case "doc-gardener", "envoy":
		mcpRole = nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GARDENER
	}
	trustTier := nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN
	roleFlags := slices.Clone(effReq.GetRoleFlags())
	baselineRev := uint64(1)
	secProfile := nervv1.TrustMode_TRUST_MODE_UNSPECIFIED
	if frozenPlan != nil {
		if frozenPlan.BaselineRev > 0 {
			baselineRev = frozenPlan.BaselineRev
		}
		secProfile = frozenPlan.TrustMode
		if len(frozenPlan.Agents) > 0 {
			pa := frozenPlan.Agents[0]
			if pa.McpRole != nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_UNSPECIFIED {
				mcpRole = pa.McpRole
			}
			if pa.TrustTier != nervv1.TrustTier_TRUST_TIER_UNSPECIFIED {
				trustTier = pa.TrustTier
			}
			if pa.PromptMode != nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
				promptMode = pa.PromptMode
			}
			if len(pa.RoleFlags) > 0 {
				roleFlags = slices.Clone(pa.RoleFlags)
			}
			if pa.Harness != "" {
				harness = pa.Harness
			}
		}
	}

	ag := &nervv1.Agent{
		AgentId:          agID,
		SwarmId:          effReq.GetSwarmId(),
		Name:             name,
		Role:             role,
		RoleFlags:        roleFlags,
		Harness:          harness,
		Model:            effReq.GetModel(),
		OwnerId:          caller.GetOwnerId(),
		NodeId:           nodeID,
		InstanceId:       fmt.Sprintf("inst-%s-1", agID),
		RunEpoch:         1,
		Ownership:        nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		TrustTier:        trustTier,
		McpRole:          mcpRole,
		PromptMode:       promptMode,
		BaselineRev:      baselineRev,
		WorkspaceBinding: proto.Clone(effReq.GetWorkspaceBinding()).(*nervv1.WorkspaceBinding),
		RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	execWorkDir, createdWT, err := resolveAgentExecutionWorkDir(ctx, b.cfg.DataDir, ag, effReq.GetWorkDir(), workspaceMode)
	if err != nil {
		return nil, err
	}
	applyAgentLaunchDisplayMeta(ag, execWorkDir, effReq.GetPermissionMode(), effort)
	applyAgentProjectMeta(ag, projectID)

	mcpBaseURL := b.mcpProxy.EnsureBaseURL(ag.GetAgentId(), ag.GetInstanceId(), ag.GetRunEpoch())
	started, opRes, err := b.rt.Runner.StartAgent(ctx, effReq.GetOpKey(), spi.AgentStartSpec{
		Agent:      ag,
		McpBaseURL: mcpBaseURL,
		SpawnSpec: spi.SpawnSpec{
			Model:           ag.GetModel(),
			WorkDir:         execWorkDir,
			ExtraEnv:        resolveDriverExtraEnv(b.cfg, ag.GetHarness()),
			SecurityProfile: secProfile,
			PermissionMode:  effReq.GetPermissionMode(),
			Effort:          effort,
		},
	})
	if err != nil {
		if createdWT != "" {
			_ = RemoveAgentWorktree(ctx, createdWT)
		}
		return nil, err
	}
	if started != nil {
		ag = started
	}
	if opRes == nil {
		opRes = b.recordAcceptedOp(effReq.GetOpKey())
	}

	if err := b.putProtoKV(ctx, kvBucketAgents, ag.GetAgentId(), ag); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketAgents, ag.GetAgentId())
	b.mu.Lock()
	b.agentKeys[ag.GetAgentId()] = struct{}{}
	b.mu.Unlock()

	// 向 TailScope 与 L1 摘要流广播上线事件。
	scopeRef := fmt.Sprintf("board://%s/%s/1", b.cfg.AuthorityID, ag.GetSwarmId())
	b.mu.RLock()
	hub := b.streams
	b.mu.RUnlock()
	if hub != nil {
		hub.PublishAgentPresence(scopeRef, &nervv1.AgentPresence{
			AgentId:      ag.GetAgentId(),
			RuntimeState: ag.GetRuntimeState(),
			TurnOpen:     ag.GetTurnOpen(),
			QuiesceState: ag.GetQuiesceState(),
			BlockedKind:  ag.GetBlockedKind(),
			OwnerId:      ag.GetOwnerId(),
			EmittedAt:    timestamppb.Now(),
		})
		hub.PublishSummary(&nervv1.MeshSummaryEvent{
			NodeId:      ag.GetNodeId(),
			SwarmId:     ag.GetSwarmId(),
			StatusBadge: "agent_started",
			EmittedAt:   timestamppb.Now(),
		})
	}

	if body := strings.TrimSpace(effReq.GetInitialTaskBody()); body != "" {
		if taskErr := b.autoPublishSpawnTask(ctx, caller, effReq.GetOpKey(), ag, body); taskErr != nil {
			fmt.Fprintf(os.Stderr, "[nerv] 警告: StartAgent(%s) 自动创建初始任务卡失败: %v\n", ag.GetAgentId(), taskErr)
		}
		if briefErr := b.postInitialTaskMessage(ctx, caller, effReq.GetOpKey(), ag.GetSwarmId(), ag.GetAgentId(), body, effReq.GetRefUris()); briefErr != nil {
			fmt.Fprintf(os.Stderr, "[nerv] 警告: StartAgent(%s) 发送初始任务简报失败: %v\n", ag.GetAgentId(), briefErr)
			return nil, fmt.Errorf("Agent %s 已启动但初始任务简报发送失败（可使用相同 OpKey 重试补发）: %w", ag.GetAgentId(), briefErr)
		}
	}

	resp := &nervv1alpha1.StartAgentResponse{
		Result:              opRes,
		Agent:               ag,
		EffectivePlanDigest: effectivePlanDigest,
	}
	opPB, _ := proto.Marshal(opRes)
	respPB, _ := proto.Marshal(resp)
	if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
		Kind:             "start_agent",
		AgentID:          ag.GetAgentId(),
		RequestDigest:    rawReqDigest,
		OpResultPB:       opPB,
		StartAgentRespPB: respPB,
	}); err != nil {
		return nil, err
	}
	committed = true

	return resp, nil
}

func (b *appBackend) ListSwarms(ctx context.Context, req *nervv1.ListSwarmsRequest) (*nervv1.ListSwarmsResponse, error) {
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.swarmKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketSwarms) {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	projectNames := b.loadProjectNames(ctx)
	var out []*nervv1.Swarm
	for _, k := range keys {
		var sw nervv1.Swarm
		if err := b.getProtoKV(ctx, kvBucketSwarms, k, &sw); err != nil {
			continue
		}
		if req.GetProjectId() != "" && sw.GetProjectId() != req.GetProjectId() {
			continue
		}
		// 若历史 Swarm 缺少 brief.title，优先回填关联 Project.Name，避免前端回落显示 swarm_xxxx。
		hydrateSwarmBriefTitle(&sw, projectNames)
		out = append(out, &sw)
		if req.GetPageSize() > 0 && uint32(len(out)) >= req.GetPageSize() {
			break
		}
	}
	return &nervv1.ListSwarmsResponse{Swarms: out}, nil
}

func (b *appBackend) ListProfiles(_ context.Context, _ *nervv1alpha1.ListProfilesRequest) (*nervv1alpha1.ListProfilesResponse, error) {
	var profiles []*nervv1alpha1.ProfileSummary
	addProfile := func(name string, raw []byte, builtin bool) {
		sum := sha256.Sum256(raw)
		ps := &nervv1alpha1.ProfileSummary{
			ProfileName:   name,
			ProfileDigest: hex.EncodeToString(sum[:]),
			PromptMode:    nervv1.PromptMode_PROMPT_MODE_DEFAULT,
			Builtin:       builtin,
		}
		if b.profileLoader != nil {
			if plan, err := b.profileLoader.LoadAndFreezePlan(raw, nil, false); err == nil && plan != nil {
				ps.PromptMode = plan.PromptMode
				for _, r := range plan.Agents {
					ps.Roles = append(ps.Roles, &nervv1alpha1.RoleTemplate{
						Role:         r.Role,
						RoleFlags:    slices.Clone(r.RoleFlags),
						Harness:      r.Harness,
						Model:        r.Model,
						NodeSelector: r.NodeID,
					})
				}
			}
		}
		profiles = append(profiles, ps)
	}

	addProfile("local", profile.BuiltinLocalProfileTOML(), true)

	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dir := filepath.Join(home, ".config", "nerv", "profiles")
		if entries, err := os.ReadDir(dir); err == nil {
			for _, ent := range entries {
				if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".toml") {
					continue
				}
				name := strings.TrimSuffix(ent.Name(), ".toml")
				if name == "" || name == "local" {
					continue
				}
				if raw, rErr := os.ReadFile(filepath.Join(dir, ent.Name())); rErr == nil {
					addProfile(name, raw, false)
				}
			}
		}
	}
	return &nervv1alpha1.ListProfilesResponse{Profiles: profiles}, nil
}

func resumeRequestDigest(req *nervv1.ResumeAfterStopRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%s",
		req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), req.GetExpectedStopEpoch(), req.GetReason())))
	return hex.EncodeToString(sum[:])
}

// verifyResumeOwnership 强制校验解停目标归属当前调用方 Owner，杜绝跨 Owner 解停他人节点或 Agent（S1-P1-02）。
func (b *appBackend) verifyResumeOwnership(ctx context.Context, caller *nervv1.Principal, req *nervv1.ResumeAfterStopRequest) error {
	if caller == nil || strings.TrimSpace(caller.GetOwnerId()) == "" {
		return nil
	}
	callerOwner := caller.GetOwnerId()
	if req.GetAgentId() != "" {
		if ownerID, ok := b.lookupAgentOwner(ctx, req.GetAgentId()); ok && ownerID != "" && ownerID != callerOwner {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 解停他人 Agent %s", req.GetAgentId())
		}
	}
	if req.GetNodeId() != "" {
		var n nervv1.Node
		if err := b.getProtoKV(ctx, kvBucketNodes, req.GetNodeId(), &n); err == nil && n.GetOwnerId() != "" && n.GetOwnerId() != callerOwner {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 解停他人节点 %s", req.GetNodeId())
		}
	}
	if req.GetSwarmId() != "" && req.GetNodeId() == "" && req.GetAgentId() == "" {
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			var ag nervv1.Agent
			if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err == nil && ag.GetSwarmId() == req.GetSwarmId() {
				if ag.GetOwnerId() != "" && ag.GetOwnerId() != callerOwner {
					return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 解停包含他人 Agent 的 Swarm %s", req.GetSwarmId())
				}
			}
		}
	}
	return nil
}

func (b *appBackend) ResumeAfterStop(ctx context.Context, req *nervv1.ResumeAfterStopRequest) (*nervv1.ResumeAfterStopResponse, error) {
	caller := b.principalFor(ctx, req.GetOpKey())
	if (req.GetNodeId() != "" && strings.TrimSpace(req.GetNodeId()) == "") ||
		(req.GetSwarmId() != "" && strings.TrimSpace(req.GetSwarmId()) == "") ||
		(req.GetAgentId() != "" && strings.TrimSpace(req.GetAgentId()) == "") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeAfterStop 的 node_id/swarm_id/agent_id 不可为空白字符串")
	}
	req = proto.Clone(req).(*nervv1.ResumeAfterStopRequest)
	req.NodeId = strings.TrimSpace(req.GetNodeId())
	req.SwarmId = strings.TrimSpace(req.GetSwarmId())
	req.AgentId = strings.TrimSpace(req.GetAgentId())
	resumeTargets := 0
	if req.GetNodeId() != "" {
		resumeTargets++
	}
	if req.GetSwarmId() != "" {
		resumeTargets++
	}
	if req.GetAgentId() != "" {
		resumeTargets++
	}
	if resumeTargets > 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ResumeAfterStop 中 node_id、swarm_id、agent_id 互斥，至多指定其中一项")
	}
	// 在线 Worker 仅可解除本机 STOP 锁，跨节点/广播作用域交由 Hub 统一协调。
	if b.rt != nil {
		if req.GetNodeId() != "" && req.GetNodeId() != b.cfg.NodeID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
				"当前节点 %q 无法直接恢复远端节点 %q，请通过 Hub 发起 ResumeAfterStop", b.cfg.NodeID, req.GetNodeId())
		}
		if strings.TrimSpace(b.cfg.HubNATSURL) != "" && (req.GetSwarmId() != "" || req.GetAgentId() != "") {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
				"Worker Node %q 无法直接恢复跨节点广播作用域(swarm/agent) STOP，请通过 Hub 发起 ResumeAfterStop", b.cfg.NodeID)
		}
	}
	if err := b.verifyResumeOwnership(ctx, caller, req); err != nil {
		return nil, err
	}

	reqDigest := resumeRequestDigest(req)
	kv := b.kvStore()
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "resume_after_stop", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.ResumeRespPB) > 0 {
		var cached nervv1.ResumeAfterStopResponse
		if proto.Unmarshal(cachedOp.ResumeRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	fallbackNode := ""
	if b.rt != nil {
		fallbackNode = b.cfg.NodeID
	}
	scopeKey := stopScopeKey(req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), fallbackNode)
	isUntargetedGlobal := req.GetNodeId() == "" && req.GetSwarmId() == "" && req.GetAgentId() == ""

	curEpoch := b.currentStopEpochForScope(ctx, scopeKey)
	if req.GetExpectedStopEpoch() > 0 && curEpoch > 0 && req.GetExpectedStopEpoch() != curEpoch {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"expected_stop_epoch 不匹配 (scope=%s, got=%d, current=%d)", scopeKey, req.GetExpectedStopEpoch(), curEpoch)
	}
	resumedEpoch := req.GetExpectedStopEpoch()
	if resumedEpoch == 0 {
		resumedEpoch = curEpoch
	}

	overallPhase := nervv1.StopPhase_STOP_PHASE_UNKNOWN
	if b.rt != nil && b.rt.Runner != nil {
		clearErr := b.rt.Runner.ClearStopScope(ctx, scopeKey, resumedEpoch)
		if clearErr != nil {
			if errors.Is(clearErr, localstore.ErrRevisionConflict) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
					"解除 STOP 锁失败：作用域 %s 的 stop_epoch(%d) 不匹配或未处于停止态", scopeKey, resumedEpoch)
			}
			if spi.ErrorCodeOf(clearErr) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, clearErr
			}
		}
		if kv != nil {
			deleteStopLockHolderIfLeq(ctx, kv, scopeKey, b.cfg.NodeID, resumedEpoch)
		}
		overallPhase = nervv1.StopPhase_STOP_PHASE_RUNNING
	} else if b.transport != nil && b.transport.ControlBus() != nil {
		targetSet := make(map[string]struct{})
		for _, nid := range b.resolveTargetNodes(ctx, req.GetNodeId(), req.GetSwarmId(), req.GetAgentId()) {
			targetSet[nid] = struct{}{}
		}
		if req.GetSwarmId() != "" || req.GetAgentId() != "" {
			holders, hErr := b.stopLockHoldersForScope(ctx, scopeKey, resumedEpoch)
			if hErr != nil {
				return nil, fmt.Errorf("枚举作用域 %s 持锁节点失败: %w", scopeKey, hErr)
			}
			for _, nid := range holders {
				if nid != "" && nid != b.cfg.NodeID {
					targetSet[nid] = struct{}{}
				}
			}
		}
		targetNodes := make([]string, 0, len(targetSet))
		for nid := range targetSet {
			targetNodes = append(targetNodes, nid)
		}
		slices.Sort(targetNodes)
		if caller.GetOwnerId() != "" && req.GetNodeId() == "" && req.GetAgentId() == "" {
			var filtered []string
			for _, nid := range targetNodes {
				var n nervv1.Node
				if err := b.getProtoKV(ctx, kvBucketNodes, nid, &n); err == nil && n.GetOwnerId() != "" && n.GetOwnerId() != caller.GetOwnerId() {
					continue
				}
				filtered = append(filtered, nid)
			}
			targetNodes = filtered
		}

		if len(targetNodes) > 0 {
			reqFeats := spi.RequiredFeaturesFromContext(ctx)
			confirmed := 0
			for _, nid := range targetNodes {
				nodeScope := "node:" + nid
				nodeEp := resumedEpoch
				fwdReq := proto.Clone(req).(*nervv1.ResumeAfterStopRequest)
				if isUntargetedGlobal {
					fwdReq.NodeId = nid
					if nodeEp == 0 {
						nodeEp = b.currentStopEpochForScope(ctx, nodeScope)
					}
					fwdReq.ExpectedStopEpoch = nodeEp
				} else {
					fwdReq.ExpectedStopEpoch = resumedEpoch
				}
				rawReq, mErr := proto.Marshal(fwdReq)
				if mErr != nil {
					return nil, mErr
				}
				env := &nervv1.CanonicalEnvelope{
					ProtocolVersion:  gateway.DefaultProtocolVersion,
					RequiredFeatures: reqFeats,
					OpId:             req.GetOpKey().GetOpId(),
					OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
					AuthorityId:      b.cfg.AuthorityID,
					Principal:        caller,
					PayloadType:      payloadTypeResumeStop,
					Payload:          rawReq,
				}
				rawEnv, mErr := proto.Marshal(env)
				if mErr != nil {
					return nil, mErr
				}
				intent := &nervv1.SignedIntent{
					ProtocolVersion:   gateway.DefaultProtocolVersion,
					RequiredFeatures:  reqFeats,
					OpKey:             proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
					RawEnvelopeBytes:  rawEnv,
					Signer:            caller,
					TargetAuthorityId: b.cfg.AuthorityID,
					SignedAt:          timestamppb.Now(),
				}
				subj := fmt.Sprintf("nerv.%s.ingress.resume_stop.%s", b.cfg.AuthorityID, nid)
				nodeRes, sErr := b.transport.ControlBus().Submit(ctx, subj, intent)
				if sErr != nil {
					if spi.ErrorCodeOf(sErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
						return nil, sErr
					}
					continue
				}
				if nodeRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
					confirmed++
					if isUntargetedGlobal && nodeEp > 0 && kv != nil {
						if err := b.recordStopResumedEpoch(ctx, nodeScope, nodeEp); err != nil {
							return nil, fmt.Errorf("持久化节点恢复代次 stop_resumed_epoch(%s) 失败: %w", nodeScope, err)
						}
						b.cleanupStopLockHoldersLeq(ctx, nodeScope, nodeEp)
						b.publishStopControlSummary(nid, "", "", nervv1.StopPhase_STOP_PHASE_RUNNING, nodeEp)
					}
				} else if nodeRes.GetErrorCode() == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "%s", nodeRes.GetReason())
				}
			}
			if confirmed == len(targetNodes) {
				overallPhase = nervv1.StopPhase_STOP_PHASE_RUNNING
			} else if confirmed > 0 {
				overallPhase = nervv1.StopPhase_STOP_PHASE_PARTIAL
			}
		}
	}

	if overallPhase == nervv1.StopPhase_STOP_PHASE_RUNNING && resumedEpoch > 0 && kv != nil && !isUntargetedGlobal {
		if err := b.recordStopResumedEpoch(ctx, scopeKey, resumedEpoch); err != nil {
			return nil, fmt.Errorf("持久化恢复代次 stop_resumed_epoch(%s) 失败: %w", scopeKey, err)
		}
		b.cleanupStopLockHoldersLeq(ctx, scopeKey, resumedEpoch)
	}

	var res *nervv1.OpResult
	if overallPhase == nervv1.StopPhase_STOP_PHASE_RUNNING {
		res = b.buildAcceptedOp(req.GetOpKey())
		res.Reason = fmt.Sprintf("control_op:resume_after_stop:%s@%d", scopeKey, resumedEpoch)
	} else {
		res = &nervv1.OpResult{
			Key:       proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    fmt.Sprintf("control_op:resume_after_stop:%s@%d|目标节点离线或未确认解停，结果未知", scopeKey, resumedEpoch),
		}
	}
	resp := &nervv1.ResumeAfterStopResponse{
		Result:       res,
		OverallPhase: overallPhase,
	}
	if overallPhase == nervv1.StopPhase_STOP_PHASE_RUNNING || overallPhase == nervv1.StopPhase_STOP_PHASE_PARTIAL {
		b.publishStopControlSummary(req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), overallPhase, resumedEpoch)
	}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(res)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:          "resume_after_stop",
			OpResultPB:    opPB,
			RequestDigest: reqDigest,
			ResumeRespPB:  respPB,
			StopEpoch:     resumedEpoch,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

// ---------------- G-04 / G-05 / G-09 / G-20 CollabService 扩展 ----------------

func (b *appBackend) saveRoomSummaryMeta(ctx context.Context, summary *nervv1.RoomSummary) {
	if b.transport == nil || b.transport.KVStore() == nil || summary == nil || summary.GetRoomScopeRef() == "" {
		return
	}
	key := encodeSafeKVKey(summary.GetRoomScopeRef())
	_ = b.putProtoKV(ctx, kvBucketRooms, key, summary)
	b.appendKVIndex(ctx, kvBucketRooms, key)
}

func (b *appBackend) updateRoomMetaOnControl(ctx context.Context, req *nervv1.ControlRoomRequest) {
	if b.transport == nil || b.transport.KVStore() == nil || req.GetRoomScopeRef() == "" {
		return
	}
	key := encodeSafeKVKey(req.GetRoomScopeRef())
	var sum nervv1.RoomSummary
	if err := b.getProtoKV(ctx, kvBucketRooms, key, &sum); err != nil {
		sum.RoomScopeRef = req.GetRoomScopeRef()
	}
	switch req.GetAction() {
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND:
		sum.CurrentRoundSpec = proto.Clone(req.GetRoundSpec()).(*nervv1.BlindRoundOpenSpec)
		// S1-P1-03：开启新轮次时清空 KV 中的旧 State 缓存，统一由 M3 权威投影产出最新轮次与阶段！
		sum.State = nil
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE:
		if sum.Config == nil {
			sum.Config = &nervv1.ScopeConfig{}
		}
		seen := make(map[string]bool, len(sum.Config.Participants))
		for _, p := range sum.Config.Participants {
			seen[p.GetParticipantId()] = true
		}
		for _, p := range req.GetParticipants() {
			pid := strings.TrimSpace(p.GetParticipantId())
			if pid != "" && !seen[pid] {
				sum.Config.Participants = append(sum.Config.Participants, proto.Clone(p).(*nervv1.RoomParticipant))
				seen[pid] = true
			}
		}
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE:
		sum.Closed = true
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND:
		sum.State = nil
	}
	_ = b.putProtoKV(ctx, kvBucketRooms, key, &sum)
}

func (b *appBackend) hydrateRoomSummary(ctx context.Context, viewer *nervv1.Principal, sum *nervv1.RoomSummary) *nervv1.RoomSummary {
	out := proto.Clone(sum).(*nervv1.RoomSummary)
	if out.GetRoomScopeRef() == "" {
		return out
	}
	// S1-P1-03 + S2-P1-11：严格以 M3 权威投影 RoomStateForViewer / ReadMessages 为唯一真相源，绝不用旧 KV VOIDED 覆盖新一轮 COMMITTING，
	// 也绝不对 M3 已明确置空 AllowedActions（如已盲交过的投票人）重填 commit_entry！
	fromM3Viewer := false
	if b.collabEngine != nil {
		if rs, archived, err := b.collabEngine.RoomStateForViewer(ctx, out.GetRoomScopeRef(), viewer); err == nil && rs != nil {
			out.State = proto.Clone(rs).(*nervv1.RoomStateHeader)
			fromM3Viewer = true
			if archived {
				out.Closed = true
			}
		} else {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
				out.PendingCardId = ""
				out.Redacted = true
				fromM3Viewer = true
			}
			if rm, rErr := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
				ScopeRef: out.GetRoomScopeRef(),
				Limit:    1,
			}); rErr == nil && rm.GetRoomState() != nil {
				out.State = proto.Clone(rm.GetRoomState()).(*nervv1.RoomStateHeader)
			}
		}
	}
	if out.State == nil {
		out.State = &nervv1.RoomStateHeader{
			Rhythm: out.GetConfig().GetRhythm(),
			Phase:  nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_UNSPECIFIED,
		}
	}
	// G-05：补齐 min_quorum / voter_count / phase_rev / on_shortfall / early_reveal。
	if spec := out.GetCurrentRoundSpec(); spec != nil {
		if out.State.GetMinQuorum() == 0 {
			out.State.MinQuorum = spec.GetMinQuorum()
		}
		if out.State.GetVoterCount() == 0 {
			out.State.VoterCount = uint32(len(spec.GetVoters()))
		}
		if out.State.GetOnShortfall() == nervv1.ShortfallPolicy_SHORTFALL_POLICY_UNSPECIFIED {
			out.State.OnShortfall = spec.GetOnShortfall()
		}
		if out.State.GetEarlyReveal() == nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_UNSPECIFIED {
			out.State.EarlyReveal = spec.GetEarlyReveal()
		}
	}
	if out.State.GetVoterCount() == 0 && out.GetConfig() != nil {
		var voters uint32
		for _, p := range out.GetConfig().GetParticipants() {
			if p.GetRole() == nervv1.RoomRole_ROOM_ROLE_VOTER || p.GetRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				voters++
			}
		}
		out.State.VoterCount = voters
	}

	// 按调用方视角填充 my_role 与 allowed_actions，跨 Owner 非参会者不暴露待批卡号。
	viewerSub := ""
	viewerOwner := ""
	if viewer != nil {
		viewerSub = viewer.GetSubjectId()
		viewerOwner = viewer.GetOwnerId()
	}
	isParticipant := false
	matchedParticipantID := ""
	for _, p := range out.GetConfig().GetParticipants() {
		pid := p.GetParticipantId()
		if (viewerSub != "" && pid == viewerSub) || (viewerOwner != "" && pid == viewerOwner) {
			out.State.MyRole = p.GetRole()
			isParticipant = true
			matchedParticipantID = pid
			break
		}
	}
	// B-08：按当前查看者身份从 M3 填充个人 my_commit_ref（绝不跨人泄露）。
	if matchedParticipantID != "" && b.collabEngine != nil && out.State.GetMyCommitRef() == "" {
		out.State.MyCommitRef = b.collabEngine.RoomCommitRef(out.GetRoomScopeRef(), matchedParticipantID)
	}
	if !isParticipant && viewerOwner != "" && out.GetCreatedBy() != nil && out.GetCreatedBy().GetOwnerId() != "" &&
		out.GetCreatedBy().GetOwnerId() != viewerOwner {
		out.PendingCardId = ""
		out.Redacted = true
	}
	if !fromM3Viewer && len(out.State.GetAllowedActions()) == 0 && !out.GetClosed() {
		var actions []string
		if out.GetConfig().GetRhythm() == nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND {
			switch out.State.GetPhase() {
			case nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING:
				if out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_VOTER || out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
					actions = append(actions, "commit_entry")
				}
				if out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
					actions = append(actions, "reveal", "void_round")
				}
			case nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED:
				if out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
					actions = append(actions, "open_round", "promote_to_board", "promote_to_forum", "close")
				}
			default:
				if out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
					actions = append(actions, "open_round", "close")
				}
			}
		} else if isParticipant {
			actions = append(actions, "post_message")
			if out.State.GetMyRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				actions = append(actions, "promote_to_board", "promote_to_forum", "close")
			}
		}
		out.State.AllowedActions = actions
	}
	return out
}

func (b *appBackend) ListRooms(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListRoomsRequest) (*nervv1.ListRoomsResponse, error) {
	byRef := make(map[string]*nervv1.RoomSummary)

	for _, k := range b.listBucketKeys(ctx, kvBucketRooms) {
		var sum nervv1.RoomSummary
		if err := b.getProtoKV(ctx, kvBucketRooms, k, &sum); err == nil && sum.GetRoomScopeRef() != "" {
			byRef[sum.GetRoomScopeRef()] = &sum
		}
	}
	// 补扫 kvBucketStreams 中已登记但尚未在 kvBucketRooms 缓存的 room:// 权威流。
	for _, k := range b.listBucketKeys(ctx, kvBucketStreams) {
		var sk nervv1.StreamKey
		if err := b.getProtoKV(ctx, kvBucketStreams, k, &sk); err != nil {
			continue
		}
		if sk.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM {
			continue
		}
		ref, err := spi.FormatScopeRef(&sk)
		if err != nil {
			continue
		}
		if _, exists := byRef[ref]; !exists {
			byRef[ref] = &nervv1.RoomSummary{
				RoomScopeRef: ref,
				Config: &nervv1.ScopeConfig{
					ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM,
					ScopeId:   sk.GetScopeId(),
				},
			}
		}
	}

	refs := make([]string, 0, len(byRef))
	for r := range byRef {
		refs = append(refs, r)
	}
	sort.Strings(refs)

	var out []*nervv1.RoomSummary
	for _, ref := range refs {
		hydrated := b.hydrateRoomSummary(ctx, viewer, byRef[ref])
		if !req.GetIncludeClosed() && hydrated.GetClosed() {
			continue
		}
		if req.GetProjectId() != "" && hydrated.GetProjectId() != req.GetProjectId() {
			continue
		}
		if req.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_UNSPECIFIED && hydrated.GetConfig().GetRhythm() != req.GetRhythm() {
			continue
		}
		out = append(out, hydrated)
		if req.GetPageSize() > 0 && uint32(len(out)) >= req.GetPageSize() {
			break
		}
	}
	return &nervv1.ListRoomsResponse{Rooms: out}, nil
}

func (b *appBackend) GetRoom(ctx context.Context, viewer *nervv1.Principal, req *nervv1.GetRoomRequest) (*nervv1.GetRoomResponse, error) {
	key := encodeSafeKVKey(req.GetRoomScopeRef())
	var sum nervv1.RoomSummary
	if err := b.getProtoKV(ctx, kvBucketRooms, key, &sum); err != nil {
		// 若仅存在于权威流则回退构造基础摘要。
		parsed, pErr := spi.ParseScopeRef(req.GetRoomScopeRef())
		if pErr != nil || parsed.StreamKey.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_ROOM {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室 %s 不存在", req.GetRoomScopeRef())
		}
		rm, rErr := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: req.GetRoomScopeRef(),
			Limit:    1,
		})
		if rErr != nil || rm.GetRoomState() == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室 %s 不存在", req.GetRoomScopeRef())
		}
		sum = nervv1.RoomSummary{
			RoomScopeRef: req.GetRoomScopeRef(),
			Config: &nervv1.ScopeConfig{
				ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM,
				ScopeId:   parsed.StreamKey.GetScopeId(),
				Rhythm:    rm.GetRoomState().GetRhythm(),
			},
			State: rm.GetRoomState(),
		}
	}
	return &nervv1.GetRoomResponse{
		Room: b.hydrateRoomSummary(ctx, viewer, &sum),
	}, nil
}

func (b *appBackend) ListChannels(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListChannelsRequest) (*nervv1.ListChannelsResponse, error) {
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     req.GetSwarmId(),
		HomeEpoch:   1,
	}
	channels := map[string]*nervv1.ChannelInfo{
		"main": {
			SwarmId:    req.GetSwarmId(),
			Channel:    "main",
			Kind:       nervv1.ChannelKind_CHANNEL_KIND_MAIN,
			Subscribed: true,
		},
	}

	callerIDs := map[string]struct{}{}
	if viewer != nil {
		if viewer.GetSubjectId() != "" {
			callerIDs[viewer.GetSubjectId()] = struct{}{}
		}
		if viewer.GetOwnerId() != "" {
			callerIDs[viewer.GetOwnerId()] = struct{}{}
		}
	}

	if b.transport != nil && b.transport.AuthorityLog() != nil {
		if evs, err := b.transport.AuthorityLog().Read(ctx, sk, 0, 500); err == nil {
			for _, ev := range evs {
				if ev == nil {
					continue
				}
				switch ev.GetPayloadType() {
				case collab.PayloadDirectMessage:
					from := ev.GetFrom()
					to := ev.GetTo()
					if from == "" || to == "" {
						continue
					}
					// G-09 硬红线：DM 会话列表仅返回调用方为其中一方的会话！
					_, fromMatch := callerIDs[from]
					_, toMatch := callerIDs[to]
					if len(callerIDs) > 0 && !fromMatch && !toMatch {
						continue
					}
					pair := []string{from, to}
					slices.Sort(pair)
					chName, cErr := spi.FormatDMChannel(from, to)
					if cErr != nil {
						continue
					}
					ci := channels[chName]
					if ci == nil {
						ci = &nervv1.ChannelInfo{
							SwarmId:    req.GetSwarmId(),
							Channel:    chName,
							Kind:       nervv1.ChannelKind_CHANNEL_KIND_DM,
							Members:    pair,
							Subscribed: true,
						}
						channels[chName] = ci
					}
					ci.LastRef = proto.Clone(ev.GetRef()).(*nervv1.EventRef)
				case collab.PayloadChannelChanged:
					var ce nervv1.ChannelChangedEvent
					if proto.Unmarshal(ev.GetPayload(), &ce) == nil && ce.GetChannel() != "" {
						chName := ce.GetChannel()
						ci := channels[chName]
						if ci == nil {
							kind := nervv1.ChannelKind_CHANNEL_KIND_TOPIC
							if chName == "main" {
								kind = nervv1.ChannelKind_CHANNEL_KIND_MAIN
							}
							ci = &nervv1.ChannelInfo{
								SwarmId: req.GetSwarmId(),
								Channel: chName,
								Kind:    kind,
							}
							channels[chName] = ci
						}
						if ce.GetAction() == nervv1.ChannelAction_CHANNEL_ACTION_ARCHIVE {
							ci.Archived = true
						}
						if ce.GetMemberId() != "" && !slices.Contains(ci.Members, ce.GetMemberId()) {
							ci.Members = append(ci.Members, ce.GetMemberId())
						}
					}
				case collab.PayloadMessagePosted:
					chName := strings.TrimSpace(ev.GetChannel())
					if chName == "" {
						chName = "main"
					}
					ci := channels[chName]
					if ci == nil {
						kind := nervv1.ChannelKind_CHANNEL_KIND_TOPIC
						if chName == "main" {
							kind = nervv1.ChannelKind_CHANNEL_KIND_MAIN
						}
						ci = &nervv1.ChannelInfo{
							SwarmId:    req.GetSwarmId(),
							Channel:    chName,
							Kind:       kind,
							Subscribed: true,
						}
						channels[chName] = ci
					}
					ci.LastRef = proto.Clone(ev.GetRef()).(*nervv1.EventRef)
				}
			}
		}
	}

	names := make([]string, 0, len(channels))
	for name := range channels {
		names = append(names, name)
	}
	sort.Strings(names)

	var out []*nervv1.ChannelInfo
	for _, name := range names {
		ci := channels[name]
		if !req.GetIncludeArchived() && ci.GetArchived() {
			continue
		}
		if req.GetKind() != nervv1.ChannelKind_CHANNEL_KIND_UNSPECIFIED && ci.GetKind() != req.GetKind() {
			continue
		}
		out = append(out, ci)
	}
	return &nervv1.ListChannelsResponse{Channels: out}, nil
}

func (b *appBackend) GetThread(ctx context.Context, _ *nervv1.Principal, req *nervv1.GetThreadRequest) (*nervv1.GetThreadResponse, error) {
	parsed, err := spi.ParseEventRefURI(req.GetRootUri())
	if err != nil {
		return nil, err
	}
	scopeRef, err := spi.FormatScopeRef(parsed.StreamKey)
	if err != nil {
		return nil, err
	}
	// 先按 seq 定点拉取根帖，确保即使流极大或请求 limit=1 也绝不漏掉根帖！
	rootResp, err := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:    scopeRef,
		Seqs:        []uint64{parsed.Seq},
		MinEventRef: req.GetMinEventRef(),
		Limit:       1,
	})
	if err != nil {
		return nil, err
	}
	var root *nervv1.BoardMessage
	for _, m := range rootResp.GetMessages() {
		if m.GetRef().GetSeq() == parsed.Seq {
			root = m
			break
		}
	}
	if root == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到根帖子: %s", req.GetRootUri())
	}

	replyLimit := req.GetLimit()
	if replyLimit == 0 {
		replyLimit = 200
	}
	afterResp, err := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:    scopeRef,
		AfterRef:    root.GetRef(),
		MinEventRef: req.GetMinEventRef(),
		Limit:       1000,
	})
	if err != nil {
		return nil, err
	}

	inThread := map[uint64]bool{parsed.Seq: true}
	var replies []*nervv1.BoardMessage
	for _, m := range afterResp.GetMessages() {
		matched := false
		for _, p := range m.GetParents() {
			if inThread[p.GetSeq()] {
				matched = true
				break
			}
		}
		if matched {
			inThread[m.GetRef().GetSeq()] = true
			replies = append(replies, m)
			if uint32(len(replies)) >= replyLimit {
				break
			}
		}
	}
	return &nervv1.GetThreadResponse{
		Root:           root,
		Replies:        replies,
		AppliedThrough: afterResp.GetAppliedThrough(),
	}, nil
}

// ---------------- G-06 FederationService.ListProposals ----------------

func (b *appBackend) ListProposals(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListProposalsRequest) (*nervv1.ListProposalsResponse, error) {
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.proposalKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketProposals) {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []*nervv1.ProposalChange
	for _, k := range keys {
		var prop nervv1.ProposalChange
		if err := b.getProtoKV(ctx, kvBucketProposals, k, &prop); err != nil {
			continue
		}
		if len(req.GetStates()) > 0 && !slices.Contains(req.GetStates(), prop.GetState()) {
			continue
		}
		if req.GetResourceKind() != nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED && prop.GetResourceKind() != req.GetResourceKind() {
			continue
		}
		if req.GetResourceKey() != "" && prop.GetResourceKey() != req.GetResourceKey() {
			continue
		}
		if req.GetAwaitingMySignature() && viewer != nil {
			sub := viewer.GetSubjectId()
			owner := viewer.GetOwnerId()
			inRequired := slices.Contains(prop.GetRequiredSigners(), sub) || (owner != "" && slices.Contains(prop.GetRequiredSigners(), owner))
			alreadySigned := slices.Contains(prop.GetSignedBy(), sub) || (owner != "" && slices.Contains(prop.GetSignedBy(), owner))
			if !inRequired || alreadySigned || prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
				continue
			}
		}
		out = append(out, &prop)
		if req.GetPageSize() > 0 && uint32(len(out)) >= req.GetPageSize() {
			break
		}
	}
	return &nervv1.ListProposalsResponse{Proposals: out, MyCardIds: b.lookupProposalCardsForViewer(ctx, viewer, out)}, nil
}

// lookupProposalCardsForViewer 为每位查看者组装 G-27 change_id -> 个人签字卡 card_id 映射。
func (b *appBackend) lookupProposalCardsForViewer(ctx context.Context, viewer *nervv1.Principal, props []*nervv1.ProposalChange) map[string]string {
	if viewer == nil || len(props) == 0 {
		return nil
	}
	want := make(map[string]struct{}, len(props))
	for _, p := range props {
		want[p.GetChangeId()] = struct{}{}
	}
	out := make(map[string]string)
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		rec, _, err := b.loadCardRecord(ctx, k)
		if err != nil || rec.Card == nil || rec.ProposalChangeID == "" {
			continue
		}
		if _, ok := want[rec.ProposalChangeID]; !ok {
			continue
		}
		owner := rec.Card.GetOwnerId()
		if owner == viewer.GetOwnerId() || owner == viewer.GetSubjectId() {
			out[rec.ProposalChangeID] = rec.Card.GetCardId()
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

var (
	errProposalAlreadyWithdrawn = errors.New("proposal_already_withdrawn")
	errProposalAlreadyTerminal  = errors.New("proposal_already_terminal")
)

// applyProposalCardDecision（B-13 + S2-P1-01 + R7-P1-07）：卡片审批落盘后通过乐观 CAS 循环记录签字人并推进提案；
// 若提案已被撤回（PROPOSAL_STATE_WITHDRAWN）或已由他人提交终态（PROPOSAL_STATE_COMMITTED），
// 返回哨兵错误驱动上层严格取消悬空 DECIDED 卡并收口控制账本为 REJECTED！
func (b *appBackend) applyProposalCardDecision(ctx context.Context, changeID, signerSub, signerOwner, decisionOption string) error {
	if b.transport == nil || b.transport.KVStore() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法更新提案状态")
	}
	kv := b.transport.KVStore()
	isReject := strings.EqualFold(decisionOption, "reject") || strings.EqualFold(decisionOption, "deny")
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketProposals, changeID)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil
			}
			return err
		}
		var prop nervv1.ProposalChange
		if err := proto.Unmarshal(entry.Value, &prop); err != nil {
			return err
		}
		signer := signerSub
		if !slices.Contains(prop.RequiredSigners, signer) && slices.Contains(prop.RequiredSigners, signerOwner) {
			signer = signerOwner
		}
		if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN {
			if isReject {
				return nil
			}
			return errProposalAlreadyWithdrawn
		}
		if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
			if !isReject && signer != "" && slices.Contains(prop.SignedBy, signer) {
				return nil
			}
			return fmt.Errorf("%w: 提案 %s 已提交终态，拒绝后续变更", errProposalAlreadyTerminal, changeID)
		}
		if isReject {
			prop.State = nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN
		} else {
			if signer != "" && !slices.Contains(prop.SignedBy, signer) {
				prop.SignedBy = append(prop.SignedBy, signer)
			}
			propCfg := b.proposalConfigFor(ctx, prop.GetResourceKind(), prop.GetResourceKey(), &nervv1.Principal{
				SubjectId: signerSub,
				OwnerId:   signerOwner,
			})
			allSigned := len(prop.RequiredSigners) > 0
			for _, reqSigner := range prop.RequiredSigners {
				if !slices.Contains(prop.SignedBy, reqSigner) {
					allSigned = false
					break
				}
			}
			if allSigned || policy.CheckProposalQuorum(propCfg, nil, &prop, prop.SignedBy) {
				prop.State = nervv1.ProposalState_PROPOSAL_STATE_COMMITTED
			}
		}
		raw, err := proto.Marshal(&prop)
		if err != nil {
			return err
		}
		if _, uErr := kv.Update(ctx, kvBucketProposals, changeID, raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return uErr
		}
		if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
			if err := b.applyCommittedProposalEffect(ctx, &prop); err != nil {
				return err
			}
		}
		return nil
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新提案 %s 多签状态 CAS 冲突超限", changeID)
}

// applyCommittedProposalEffect 将已提交终态（PROPOSAL_STATE_COMMITTED）的多签提案变更落盘至对应受控资源。
func (b *appBackend) applyCommittedProposalEffect(ctx context.Context, prop *nervv1.ProposalChange) error {
	if prop == nil || prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		return nil
	}
	if prop.GetResourceKind() != nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF {
		return nil
	}
	swarmID := strings.TrimSpace(prop.GetResourceKey())
	if swarmID == "" || b.transport == nil || b.transport.KVStore() == nil {
		return nil
	}
	var delta struct {
		Title       *string  `json:"title"`
		Body        *string  `json:"body"`
		Constraints []string `json:"constraints"`
	}
	if err := json.Unmarshal(prop.GetTypedDelta(), &delta); err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 SWARM_BRIEF 提案变更 JSON 失败: %v", err)
	}
	kv := b.transport.KVStore()
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketSwarms, swarmID)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil
			}
			return err
		}
		var sw nervv1.Swarm
		if err := proto.Unmarshal(entry.Value, &sw); err != nil {
			return err
		}
		if sw.Brief == nil {
			sw.Brief = &nervv1.SwarmBrief{SwarmId: swarmID}
		}
		if delta.Title != nil {
			sw.Brief.Title = strings.TrimSpace(*delta.Title)
		}
		if delta.Body != nil {
			sw.Brief.Body = strings.TrimSpace(*delta.Body)
		}
		if delta.Constraints != nil {
			sw.Brief.Constraints = slices.Clone(delta.Constraints)
		}
		nextRev := sw.Brief.GetRev() + 1
		if prop.GetBaseRev() >= nextRev {
			nextRev = prop.GetBaseRev() + 1
		}
		sw.Brief.Rev = nextRev
		sw.Brief.UpdatedAt = timestamppb.Now()
		raw, err := proto.Marshal(&sw)
		if err != nil {
			return err
		}
		if _, uErr := kv.Update(ctx, kvBucketSwarms, swarmID, raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return uErr
		}
		return nil
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新 Swarm %s Brief CAS 冲突超限", swarmID)
}

// cancelOpenProposalCards 通过乐观 CAS 取消提案关联的全部 OPEN 卡片（可选跳过 skipCardID），
// 任何 CAS 冲突耗尽或 KV 写入失败均显式报错，绝不静默返回 nil（S2-P1-02）。
func (b *appBackend) cancelOpenProposalCards(ctx context.Context, changeID, skipCardID string) error {
	if b.transport == nil || b.transport.KVStore() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	kv := b.transport.KVStore()
	cardKeys, err := b.listBucketKeysStrict(ctx, kvBucketCards)
	if err != nil {
		return fmt.Errorf("枚举提案 %s 关联卡片失败: %w", changeID, err)
	}
	for _, k := range cardKeys {
		if k == skipCardID {
			continue
		}
		done := false
		for attempt := 0; attempt < 8; attempt++ {
			rec, kvRev, lErr := b.loadCardRecord(ctx, k)
			if lErr != nil {
				if isCardDefinitivelyNotFound(lErr) {
					done = true
					break
				}
				return lErr
			}
			if rec.Card == nil || rec.ProposalChangeID != changeID || rec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
				done = true
				break
			}
			rec.Card.State = nervv1.CardState_CARD_STATE_CANCELLED
			rec.Card.CardRev++
			raw, eErr := encodeCardRecord(rec)
			if eErr != nil {
				return eErr
			}
			if _, uErr := kv.Update(ctx, kvBucketCards, rec.Card.GetCardId(), raw, kvRev); uErr != nil {
				if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				}
				return fmt.Errorf("取消提案 %s 关联卡片 %s 失败: %w", changeID, rec.Card.GetCardId(), uErr)
			}
			done = true
			break
		}
		if !done {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "取消提案 %s 关联卡片 %s CAS 冲突耗尽", changeID, k)
		}
	}
	return nil
}

// WithdrawProposal（G-25 + S2-P1-02）：复用 M2 撤回资格校验 + 乐观 CAS 撤回提案；
// 取消关联 OPEN 卡片遇 CAS 冲突耗尽或 KV 失败一律显式报错，且允许重试补偿取消剩余 OPEN 卡！
func (b *appBackend) WithdrawProposal(ctx context.Context, req *nervv1.WithdrawProposalRequest) (*nervv1.WithdrawProposalResponse, error) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	kv := b.transport.KVStore()
	caller := b.principalFor(ctx, req.GetOpKey())

	var prop nervv1.ProposalChange
	updatedProp := false
	alreadyWithdrawn := false
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketProposals, req.GetChangeId())
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
			}
			return nil, err
		}
		if err := proto.Unmarshal(entry.Value, &prop); err != nil {
			return nil, err
		}
		propCfg := b.proposalConfigFor(ctx, prop.GetResourceKind(), prop.GetResourceKey(), nil)
		if !policy.CanWithdrawProposal(propCfg, &prop, caller) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非提案合法撤回主体禁止撤回提案 %s", req.GetChangeId())
		}
		if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN {
			alreadyWithdrawn = true
			updatedProp = true
			break
		}
		if prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案 %s 已处于终态 %s，无法撤回", req.GetChangeId(), prop.GetState())
		}
		prop.State = nervv1.ProposalState_PROPOSAL_STATE_WITHDRAWN
		raw, err := proto.Marshal(&prop)
		if err != nil {
			return nil, err
		}
		if _, uErr := kv.Update(ctx, kvBucketProposals, prop.GetChangeId(), raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		updatedProp = true
		break
	}
	if !updatedProp {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "撤回提案 %s CAS 冲突超限", req.GetChangeId())
	}

	// 若提案已撤回且已无任何残留 OPEN 卡片（非补偿重试），按原契约拒绝对已撤回终态的重复撤回。
	if alreadyWithdrawn {
		hasOpen := false
		if keys, kErr := b.listBucketKeysStrict(ctx, kvBucketCards); kErr == nil {
			for _, k := range keys {
				if rec, _, lErr := b.loadCardRecord(ctx, k); lErr == nil && rec.Card != nil &&
					rec.ProposalChangeID == prop.GetChangeId() && rec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
					hasOpen = true
					break
				}
			}
		} else {
			return nil, kErr
		}
		if !hasOpen {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案 %s 已处于终态 %s，无法撤回", req.GetChangeId(), prop.GetState())
		}
	}

	if err := b.cancelOpenProposalCards(ctx, prop.GetChangeId(), ""); err != nil {
		return nil, err
	}
	return &nervv1.WithdrawProposalResponse{
		Result:   b.recordAcceptedOp(req.GetOpKey()),
		Proposal: &prop,
	}, nil
}

// ReadDirectMessages（G-24 / B-04）：直委 M3 ReadDirectMessages 读取隔离表 collab_dm_messages（强制校验调用方为其中一方）。
func (b *appBackend) ReadDirectMessages(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error) {
	return b.collabEngine.ReadDirectMessages(ctx, viewer, req)
}

func answerQuestionIntentDigest(req *nervv1.AnswerQuestionRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", req.GetCardId(), req.GetExpectedCardRev(), req.GetAnswerText())))
	return hex.EncodeToString(sum[:])
}

// AnswerQuestion 允许主控台对 BLOCKED_KIND_QUESTION 提问卡提交自由文本回答（严禁替代主权签字卡）。
func (b *appBackend) AnswerQuestion(ctx context.Context, req *nervv1.AnswerQuestionRequest) (*nervv1.AnswerQuestionResponse, error) {
	intentDigest := answerQuestionIntentDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "answer_question", req.GetOpKey(), intentDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil {
		if cachedOp.CardID != "" && cachedOp.CardID != req.GetCardId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "AnswerQuestion 同 OpKey 跨卡冲突 (%s vs %s)", cachedOp.CardID, req.GetCardId())
		}
		var storedRes nervv1.OpResult
		if len(cachedOp.OpResultPB) > 0 && proto.Unmarshal(cachedOp.OpResultPB, &storedRes) == nil {
			if curRec, _, lErr := b.loadCardRecord(ctx, req.GetCardId()); lErr == nil && curRec != nil && curRec.Card != nil {
				return &nervv1.AnswerQuestionResponse{
					Result:     &storedRes,
					CardState:  curRec.Card.GetState(),
					NewCardRev: curRec.Card.GetCardRev(),
				}, nil
			}
			return &nervv1.AnswerQuestionResponse{
				Result:    &storedRes,
				CardState: nervv1.CardState_CARD_STATE_DECIDED,
			}, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	rec, kvRev, err := b.loadCardRecord(ctx, req.GetCardId())
	if err != nil || rec.Card == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提问卡 %s 不存在", req.GetCardId())
	}
	card := rec.Card
	if card.GetKind() != nervv1.BlockedKind_BLOCKED_KIND_QUESTION {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"AnswerQuestion 仅允许处理 BLOCKED_KIND_QUESTION 提问卡，当前类型为 %s", card.GetKind())
	}
	caller := b.principalFor(ctx, req.GetOpKey())
	if card.GetOwnerId() != "" && caller.GetOwnerId() != "" && card.GetOwnerId() != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 回答他人提问卡")
	}
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提问卡已非 OPEN 状态: %s", card.GetState())
	}
	if req.GetExpectedCardRev() > 0 && card.GetCardRev() != req.GetExpectedCardRev() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card_rev 冲突")
	}

	openCardRev := card.GetCardRev()
	card.State = nervv1.CardState_CARD_STATE_DECIDED
	card.CardRev++

	targetNode := rec.TargetNode
	if targetNode == "" {
		b.mu.RLock()
		targetNode = b.cardTargets[card.GetCardId()]
		b.mu.RUnlock()
	}
	if targetNode == "" && card.GetRequestKey() != nil {
		targetNode = card.GetRequestKey().GetNodeId()
	}
	rec.TargetNode = targetNode
	rec.DecideIntentDigest = intentDigest
	rec.DecisionOptionID = "answer_text"
	rec.DecidedOpenCardRev = openCardRev
	if req.GetOpKey() != nil {
		if kpb, kErr := proto.Marshal(req.GetOpKey()); kErr == nil {
			rec.DecideOpKeyPB = kpb
		}
	}

	var dispatchSubject string
	var dispatchEnv *nervv1.CanonicalEnvelope
	if targetNode != "" {
		expDispatchKey := supervisor.CardDispatchOpKey(b.cfg.AuthorityID, targetNode, card.GetCardId(), card.GetCardRev())
		if dpb, dErr := proto.Marshal(expDispatchKey); dErr == nil {
			rec.ExpectedDispatchOpKeyPB = dpb
		}
		decidedEv := &nervv1.CardDecidedEvent{
			CardId:           card.GetCardId(),
			CardRev:          card.GetCardRev(),
			OpenCardRev:      openCardRev,
			ResourceRev:      card.GetResourceRev(),
			PolicyRev:        card.GetPolicyRev(),
			PairingEpoch:     card.GetPairingEpoch(),
			OwnerId:          card.GetOwnerId(),
			TargetNodeId:     targetNode,
			RequestKey:       card.GetRequestKey(),
			ActionDigest:     card.GetActionDigest(),
			DecisionOptionId: "answer_text",
			AnswerText:       req.GetAnswerText(),
			VerifiedPresence: nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
			SignerSubjectId:  caller.GetSubjectId(),
			DecidedAt:        timestamppb.Now(),
			ExpiresAt:        card.GetExpiresAt(),
		}
		rawEv, mErr := proto.Marshal(decidedEv)
		if mErr != nil {
			return nil, mErr
		}
		dispatchEnv = &nervv1.CanonicalEnvelope{
			ProtocolVersion:  gateway.DefaultProtocolVersion,
			RequiredFeatures: spi.RequiredFeaturesFromContext(ctx),
			OpId:             req.GetOpKey().GetOpId(),
			OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			AuthorityId:      b.cfg.AuthorityID,
			Principal:        caller,
			PayloadType:      payloadTypeCardDecided,
			Payload:          rawEv,
		}
		dispatchSubject = fmt.Sprintf("nerv.ctl.node.%s.card_decided", targetNode)
		if rawEnv, mErr := proto.Marshal(dispatchEnv); mErr == nil {
			rec.PendingDispatch = &pendingCardDispatch{
				CardID:   card.GetCardId(),
				Subject:  dispatchSubject,
				EnvBytes: rawEnv,
			}
		}
	} else {
		card.State = nervv1.CardState_CARD_STATE_APPLIED
	}

	encoded, err := encodeCardRecord(rec)
	if err != nil {
		return nil, err
	}
	if _, err := b.kvStore().Update(ctx, kvBucketCards, card.GetCardId(), encoded, kvRev); err != nil {
		return nil, err
	}
	if targetNode != "" && dispatchEnv != nil {
		_ = b.transport.ControlBus().PublishControl(ctx, dispatchSubject, dispatchEnv)
	}
	opRes := b.recordAcceptedOp(req.GetOpKey())
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:          "answer_question",
			CardID:        card.GetCardId(),
			RequestDigest: intentDigest,
			OpResultPB:    opPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return &nervv1.AnswerQuestionResponse{
		Result:     opRes,
		CardState:  card.GetState(),
		NewCardRev: card.GetCardRev(),
	}, nil
}

// ReplayScopeAfter（B-02 + S2-P1-08 + S2-P1-09）：分页拉取断线期间全部已提交可见消息（无 200 条静默截断），统一解析 DM v2 频道。
func (b *appBackend) ReplayScopeAfter(ctx context.Context, viewer *nervv1.Principal, scopeRef, channel string, afterRef *nervv1.EventRef) ([]*nervv1.BoardMessage, error) {
	const pageSize uint32 = 200
	if strings.HasPrefix(channel, "dm.") {
		parsed, err := spi.ParseScopeRef(scopeRef)
		if err != nil {
			return nil, err
		}
		a, bPeer, err := spi.ParseDMChannel(channel)
		if err != nil {
			return nil, err
		}
		peer := bPeer
		if viewer != nil && (viewer.GetSubjectId() == bPeer || viewer.GetOwnerId() == bPeer) {
			peer = a
		}
		var all []*nervv1.BoardMessage
		curAfter := afterRef
		for {
			resp, rErr := b.ReadDirectMessages(ctx, viewer, &nervv1.ReadDirectMessagesRequest{
				SwarmId:  parsed.StreamKey.GetScopeId(),
				Peer:     peer,
				AfterRef: curAfter,
				Limit:    pageSize,
			})
			if rErr != nil {
				return nil, rErr
			}
			batch := resp.GetMessages()
			if len(batch) == 0 {
				break
			}
			all = append(all, batch...)
			lastRef := batch[len(batch)-1].GetRef()
			if uint32(len(batch)) < pageSize || lastRef == nil || (curAfter != nil && lastRef.GetSeq() <= curAfter.GetSeq()) {
				break
			}
			curAfter = lastRef
		}
		return all, nil
	}

	var all []*nervv1.BoardMessage
	curAfter := afterRef
	for {
		resp, err := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: scopeRef,
			Channel:  channel,
			AfterRef: curAfter,
			Limit:    pageSize,
		})
		if err != nil {
			return nil, err
		}
		batch := resp.GetMessages()
		if len(batch) == 0 {
			break
		}
		all = append(all, batch...)
		lastRef := batch[len(batch)-1].GetRef()
		if uint32(len(batch)) < pageSize || lastRef == nil || (curAfter != nil && lastRef.GetSeq() <= curAfter.GetSeq()) {
			break
		}
		curAfter = lastRef
	}
	return all, nil
}

// ---------------- G-10 / G-14 DiagnosticService 扩展 ----------------

func (b *appBackend) ListCapabilityEvidence(ctx context.Context, req *nervv1.ListCapabilityEvidenceRequest) (*nervv1.ListCapabilityEvidenceResponse, error) {
	return b.listCapabilityEvidenceMerged(ctx, req)
}

func (b *appBackend) ListOperations(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListOperationsRequest) (*nervv1.ListOperationsResponse, error) {
	byOpID := make(map[string]*nervv1.OpResult)

	if b.transport != nil && b.transport.KVStore() != nil {
		for _, k := range b.listBucketKeys(ctx, kvBucketControlOps) {
			entry, err := b.transport.KVStore().Get(ctx, kvBucketControlOps, k)
			if err != nil || len(entry.Value) == 0 {
				continue
			}
			var opRes nervv1.OpResult
			if entry.Value[0] == '{' {
				var rec storedControlOp
				if json.Unmarshal(entry.Value, &rec) == nil && len(rec.OpResultPB) > 0 {
					if proto.Unmarshal(rec.OpResultPB, &opRes) == nil && opRes.GetKey() != nil {
						// R9-P1-01：归一化 STOP/Resume 控制操作强类型前缀，确保与节点心跳等普通操作严格可区分！
						if (rec.Kind == "emergency_stop" || rec.Kind == "resume_after_stop") && !strings.HasPrefix(opRes.GetReason(), "control_op:") {
							if opRes.GetReason() != "" {
								opRes.Reason = fmt.Sprintf("control_op:%s:%s@%d|%s", rec.Kind, opRes.GetKey().GetTargetScope(), rec.StopEpoch, opRes.GetReason())
							} else {
								opRes.Reason = fmt.Sprintf("control_op:%s:%s@%d", rec.Kind, opRes.GetKey().GetTargetScope(), rec.StopEpoch)
							}
						}
						byOpID[opKeyID(opRes.GetKey())] = &opRes
					}
				}
			} else if proto.Unmarshal(entry.Value, &opRes) == nil && opRes.GetKey() != nil {
				byOpID[opKeyID(opRes.GetKey())] = &opRes
			}
		}
	}

	keys := make([]string, 0, len(byOpID))
	for k := range byOpID {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []*nervv1.OpResult
	for _, k := range keys {
		res := byOpID[k]
		ok := res.GetKey()
		// 严格同范围鉴权（Same-Scope Authz）：仅返回调用方 issuer/subject 归属的操作回执。
		if viewer != nil && ok != nil {
			sameSub := viewer.GetIssuer() == ok.GetIssuer() && viewer.GetSubjectId() == ok.GetSubjectId()
			sameOwnerHuman := viewer.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN &&
				viewer.GetIssuer() == ok.GetIssuer() &&
				viewer.GetOwnerId() != "" &&
				(viewer.GetOwnerId() == ok.GetSubjectId() || viewer.GetSubjectId() == viewer.GetOwnerId())
			if !sameSub && !sameOwnerHuman {
				continue
			}
		}
		if req.GetTargetScope() != "" && ok.GetTargetScope() != req.GetTargetScope() {
			continue
		}
		if len(req.GetStatuses()) > 0 && !slices.Contains(req.GetStatuses(), res.GetStatus()) {
			continue
		}
		if req.GetSince() != nil && res.GetReceipt() != nil && res.GetReceipt().GetIssuedAt() != nil {
			if res.GetReceipt().GetIssuedAt().AsTime().Before(req.GetSince().AsTime()) {
				continue
			}
		}
		out = append(out, res)
		if req.GetPageSize() > 0 && uint32(len(out)) >= req.GetPageSize() {
			break
		}
	}
	return &nervv1.ListOperationsResponse{Results: out}, nil
}

// ---------------- G-15 / G-16 / G-17 v1alpha1 管理与发现服务 ----------------

func (b *appBackend) ListPeers(ctx context.Context, _ *nervv1alpha1.ListPeersRequest) (*nervv1alpha1.ListPeersResponse, error) {
	peers := make(map[string]*nervv1alpha1.PeerStatus)

	b.mu.RLock()
	for owner, obs := range b.peerMTLSStatus {
		peers[owner] = &nervv1alpha1.PeerStatus{
			PeerOwnerId:     owner,
			PeerAuthorityId: obs.peerAuthorityID,
			AuthEpoch:       1,
			RevocationPhase: nervv1.RevocationPhase_REVOCATION_PHASE_ACTIVE,
			Mtls: &nervv1alpha1.MtlsLinkStatus{
				State:                 nervv1alpha1.MtlsLinkState_MTLS_LINK_STATE_UP,
				CertFingerprintSha256: obs.fingerprint,
				NotAfter:              timestamppb.New(obs.notAfter),
				LastHandshakeAt:       timestamppb.New(obs.lastHandshakeAt),
				LastError:             obs.lastError,
			},
		}
	}
	b.mu.RUnlock()

	if b.transport != nil && b.transport.KVStore() != nil {
		for _, k := range b.listBucketKeys(ctx, kvBucketRevocations) {
			st, _, err := b.loadRevocationRecord(ctx, k)
			if err != nil || st == nil {
				continue
			}
			owner := st.GetPeerOwnerId()
			if owner == "" {
				owner = k
			}
			ps := peers[owner]
			if ps == nil {
				ps = &nervv1alpha1.PeerStatus{
					PeerOwnerId:     owner,
					PeerAuthorityId: st.GetAuthorityId(),
					Mtls:            &nervv1alpha1.MtlsLinkStatus{State: nervv1alpha1.MtlsLinkState_MTLS_LINK_STATE_DOWN},
				}
				peers[owner] = ps
			}
			ps.AuthEpoch = st.GetAuthEpoch()
			ps.RevocationPhase = st.GetPhase()
			if st.GetAccessClosed() || st.GetPhase() == nervv1.RevocationPhase_REVOCATION_PHASE_DENIED ||
				st.GetPhase() == nervv1.RevocationPhase_REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED {
				ps.Mtls.State = nervv1alpha1.MtlsLinkState_MTLS_LINK_STATE_REVOKED
			}
		}
	}

	keys := make([]string, 0, len(peers))
	for k := range peers {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := make([]*nervv1alpha1.PeerStatus, 0, len(keys))
	for _, k := range keys {
		out = append(out, peers[k])
	}
	return &nervv1alpha1.ListPeersResponse{Peers: out}, nil
}

func (b *appBackend) GetOperatorSession(ctx context.Context, viewer *nervv1.Principal, _ *nervv1alpha1.GetOperatorSessionRequest) (*nervv1alpha1.GetOperatorSessionResponse, error) {
	resp := &nervv1alpha1.GetOperatorSessionResponse{
		Enabled: b.cfg.EnableOperatorMCP,
		Channel: "main",
	}
	agentsResp, err := b.ListAgents(ctx, viewer, &nervv1.ListAgentsRequest{})
	if err == nil {
		for _, ag := range agentsResp.GetAgents() {
			if ag.GetRole() == "operator" || ag.GetRole() == "coordinator" {
				resp.AgentId = ag.GetAgentId()
				resp.SwarmId = ag.GetSwarmId()
				resp.ScopeRef = fmt.Sprintf("board://%s/%s/1", b.cfg.AuthorityID, ag.GetSwarmId())
				resp.RuntimeState = ag.GetRuntimeState()
				if ag.GetRole() == "operator" {
					break
				}
			}
		}
	}
	return resp, nil
}

func (b *appBackend) ListSwarmHomes(ctx context.Context, req *nervv1alpha1.ListSwarmHomesRequest) (*nervv1alpha1.ListSwarmHomesResponse, error) {
	swResp, err := b.ListSwarms(ctx, &nervv1.ListSwarmsRequest{})
	if err != nil {
		return nil, err
	}
	var homes []*nervv1alpha1.SwarmHome
	for _, sw := range swResp.GetSwarms() {
		homeNode := b.cfg.NodeID
		if req.GetNodeId() != "" && homeNode != req.GetNodeId() {
			continue
		}
		var dataTail uint64
		if sw.GetHomeStream() != nil && b.collabEngine != nil {
			if at, atErr := b.collabEngine.AppliedThrough(ctx, sw.GetHomeStream()); atErr == nil && at != nil {
				dataTail = at.GetSeq()
			}
		}
		homes = append(homes, &nervv1alpha1.SwarmHome{
			SwarmId:         sw.GetSwarmId(),
			HomeAuthorityId: sw.GetAuthorityId(),
			HomeNodeId:      homeNode,
			HomeEpoch:       sw.GetHomeStream().GetHomeEpoch(),
			Phase:           nervv1alpha1.HomeMigrationPhase_HOME_MIGRATION_PHASE_FIXED,
			DataTail:        dataTail,
		})
	}
	return &nervv1alpha1.ListSwarmHomesResponse{Homes: homes}, nil
}
