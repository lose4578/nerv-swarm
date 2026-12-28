package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	payloadTypeStartAgent   = "nerv.v1alpha1.RemoteStartAgent"
	payloadTypeControlAgent = "nerv.v1.ControlAgentRequest"
	effectDetailTypeAgent   = "nerv.v1.Agent"
)

// remoteStartAgentPayload 承载 Hub 冻结启动计划后派发至目标 Node 的不可变启动规格。
type remoteStartAgentPayload struct {
	OpKeyPB          []byte   `json:"op_key_pb"`
	AgentPB          []byte   `json:"agent_pb"`
	SecurityProfile  int32    `json:"security_profile,omitempty"`
	WorkDir          string   `json:"work_dir,omitempty"`
	WorkspaceMode    string   `json:"workspace_mode,omitempty"`
	ProjectID        string   `json:"project_id,omitempty"`
	PermissionMode   int32    `json:"permission_mode,omitempty"`
	Effort           string   `json:"effort,omitempty"`
	RequiredFeatures []string `json:"required_features,omitempty"`
}

func applyAgentLaunchDisplayMeta(ag *nervv1.Agent, workDir string, perm nervv1alpha1.PermissionMode, effort string) {
	if ag == nil {
		return
	}
	wd := strings.TrimSpace(workDir)
	ef := strings.TrimSpace(effort)
	if wd == "" && perm == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED && ef == "" {
		return
	}
	if ag.DisplayMeta == nil {
		ag.DisplayMeta = &nervv1.AgentDisplayMeta{}
	}
	if ag.DisplayMeta.Tokens == nil {
		ag.DisplayMeta.Tokens = make(map[string]string)
	}
	if wd != "" {
		ag.DisplayMeta.Tokens["work_dir"] = wd
	}
	if perm != nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		ag.DisplayMeta.Tokens["permission_mode"] = perm.String()
	}
	if ef != "" {
		ag.DisplayMeta.Tokens["effort"] = ef
	}
}

// execLocalControlAgent 为本机与远端 Node 共享的单一 Agent 控制执行入口，
// 补齐 AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF 分支并严守不伪造成功原则。
func execLocalControlAgent(
	ctx context.Context,
	cfg CommonFlags,
	rt *runtime.Runtime,
	mcpProxy *mcpCapabilityProxy,
	caller *nervv1.Principal,
	req *nervv1.ControlAgentRequest,
) (*nervv1.OpResult, *nervv1.Agent, error) {
	if rt == nil || rt.Runner == nil {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "本地 Runner 未就绪")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, nil, err
	}
	agentID := strings.TrimSpace(req.GetAgentId())
	if agentID == "" {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 不能为空")
	}
	if rec, gErr := rt.Runner.GetAgent(ctx, agentID); gErr == nil && rec != nil && rec.Agent != nil {
		if caller != nil && caller.GetOwnerId() != "" && rec.Agent.GetOwnerId() != "" && caller.GetOwnerId() != rec.Agent.GetOwnerId() {
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 控制他人 Agent %q", agentID)
		}
	}

	switch req.GetAction() {
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN:
		res, err := rt.Runner.CancelTurn(ctx, req.GetOpKey(), agentID, spi.TurnID(req.GetTurnId()))
		if err != nil {
			return nil, nil, err
		}
		return res, runnerAgentSnapshot(ctx, rt, agentID), nil

	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER:
		var from, ownerID string
		if caller != nil {
			from = caller.GetSubjectId()
			ownerID = caller.GetOwnerId()
		}
		frame := &nervv1.DeliveryFrame{
			FrameVersion:   "v1",
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
			From:           from,
			OwnerId:        ownerID,
			Payload:        []byte(req.GetSteerBody()),
		}
		res, err := rt.Runner.Steer(ctx, req.GetOpKey(), agentID, frame)
		if err != nil {
			return nil, nil, err
		}
		return res, runnerAgentSnapshot(ctx, rt, agentID), nil

	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
		nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE:
		res, err := rt.Runner.KillAgent(ctx, req.GetOpKey(), agentID, spi.CloseTerminateOwned)
		if err != nil {
			return nil, nil, err
		}
		ag := runnerAgentSnapshot(ctx, rt, agentID)
		if ag != nil && ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			if mcpProxy != nil {
				mcpProxy.RevokeInstance(agentID, ag.GetInstanceId(), ag.GetRunEpoch())
			}
			_, _, _ = CleanupManagedAgentWorktree(ctx, ag)
		}
		return res, ag, nil

	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH:
		res, err := rt.Runner.KillAgent(ctx, req.GetOpKey(), agentID, spi.CloseDetach)
		if err != nil {
			return nil, nil, err
		}
		return res, runnerAgentSnapshot(ctx, rt, agentID), nil

	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF:
		// 幂等重放保护：同 OpKey 已完成本次交接重启时直接返回现有新实例，避免误杀已换代的新实例。
		if existing, cachedAgentID, cachedKind, cachedTag, found, lErr := rt.Runner.LookupEntry(ctx, req.GetOpKey()); lErr == nil && found && existing != nil {
			cur := runnerAgentSnapshot(ctx, rt, agentID)
			if cachedKind == "start" && cachedAgentID == agentID &&
				cur != nil && cur.GetRunEpoch() >= 2 && strings.HasPrefix(cachedTag, cur.GetInstanceId()+"@") {
				return existing, cur, nil
			}
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
				"RespawnFromHandoff OpKey 冲突 (kind=%q agent=%q tag=%q)", cachedKind, cachedAgentID, cachedTag)
		}
		var respawnMCPBase string
		var respawnExtraEnv map[string]string
		var respawnWorkDir string
		var nextEpoch uint64
		var nextInst string
		if oldRec, gErr := rt.Runner.GetAgent(ctx, agentID); gErr == nil && oldRec != nil && oldRec.Agent != nil {
			if mcpProxy != nil {
				nextEpoch = oldRec.Agent.GetRunEpoch() + 1
				nextInst = fmt.Sprintf("inst-%s-%d", agentID, nextEpoch)
				respawnMCPBase = mcpProxy.IssueBaseURL(agentID, nextInst, nextEpoch)
			}
			respawnExtraEnv = resolveDriverExtraEnv(cfg, oldRec.Agent.GetHarness())
			if strings.TrimSpace(oldRec.WorkDir) == "" {
				if safeDir, wErr := resolveDefaultSafeWorkDir(cfg.DataDir, oldRec.Agent.GetSwarmId()); wErr == nil {
					respawnWorkDir = safeDir
				}
			}
		}
		ag, res, err := rt.Runner.RespawnFromHandoff(ctx, req.GetOpKey(), agentID, spi.AgentStartSpec{
			McpBaseURL: respawnMCPBase,
			Handoff:    req.GetHandoff(),
			SpawnSpec: spi.SpawnSpec{
				WorkDir:  respawnWorkDir,
				ExtraEnv: respawnExtraEnv,
			},
		})
		if err != nil {
			if mcpProxy != nil && nextInst != "" {
				mcpProxy.RevokeInstance(agentID, nextInst, nextEpoch)
			}
			return nil, nil, err
		}
		if ag == nil {
			ag = runnerAgentSnapshot(ctx, rt, agentID)
		}
		return res, ag, nil

	default:
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
			"不支持的 Agent 控制动作 %s", req.GetAction().String())
	}
}

// registerNodeAgentIngressHandlers 在 Node 侧注册 start_agent 与 control_agent 无流 Request-Reply 受理入口。
func registerNodeAgentIngressHandlers(
	cb *mesh.NATSControlBus,
	cfg CommonFlags,
	rt *runtime.Runtime,
	mcpProxy *mcpCapabilityProxy,
) (func() error, error) {
	authorityID := cfg.AuthorityID
	nodeID := cfg.NodeID
	if cb == nil || rt == nil || rt.Runner == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册节点 Agent 入口缺少 ControlBus 或 Runtime")
	}

	startSubj := fmt.Sprintf("nerv.%s.ingress.start_agent.%s", authorityID, nodeID)
	unsubStart, err := cb.RegisterIngressHandler(startSubj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		feats := defaultSupportedFeatureSet()
		if err := spi.CheckRequiredFeatures(in.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 StartAgent 信封失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		if env.GetPayloadType() != payloadTypeStartAgent {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "StartAgent 信封类型不匹配: %q", env.GetPayloadType())
		}
		var payload remoteStartAgentPayload
		if err := json.Unmarshal(env.GetPayload(), &payload); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 StartAgent 载荷失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(payload.RequiredFeatures, feats); err != nil {
			return nil, err
		}

		opKey := env.GetOpKey()
		if len(payload.OpKeyPB) > 0 {
			var decoded nervv1.OpKey
			if err := proto.Unmarshal(payload.OpKeyPB, &decoded); err != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 StartAgent OpKey 失败: %v", err)
			}
			opKey = &decoded
		}
		if opKey == nil {
			opKey = in.GetOpKey()
		}
		if err := spi.ValidateOpKey(opKey); err != nil {
			return nil, err
		}

		var ag nervv1.Agent
		if err := proto.Unmarshal(payload.AgentPB, &ag); err != nil || ag.GetAgentId() == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析目标 Agent 规格失败")
		}
		if ag.GetNodeId() != "" && ag.GetNodeId() != nodeID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
				"目标节点不匹配 (want=%s, got=%s)", nodeID, ag.GetNodeId())
		}
		ag.NodeId = nodeID
		if ag.GetRunEpoch() == 0 {
			ag.RunEpoch = 1
		}
		if ag.GetInstanceId() == "" {
			ag.InstanceId = fmt.Sprintf("inst-%s-%d", ag.GetAgentId(), ag.GetRunEpoch())
		}
		// 命中同 OpKey 已完成幂等重放时跳过 worktree 派生，避免跨节点重试泄漏多余工作树。
		_, _, _, _, alreadyStarted, _ := rt.Runner.LookupEntry(hCtx, opKey)
		var workDir, createdWT string
		var err error
		if alreadyStarted {
			workDir, err = resolveLocalWorkDir(payload.WorkDir, cfg.DataDir, ag.GetSwarmId())
		} else {
			workDir, createdWT, err = resolveAgentExecutionWorkDir(hCtx, cfg.DataDir, &ag, payload.WorkDir, payload.WorkspaceMode)
		}
		if err != nil {
			return nil, err
		}
		permMode := nervv1alpha1.PermissionMode(payload.PermissionMode)
		effort := strings.TrimSpace(payload.Effort)
		applyAgentLaunchDisplayMeta(&ag, workDir, permMode, effort)
		applyAgentProjectMeta(&ag, payload.ProjectID)

		mcpBaseURL := mcpProxy.EnsureBaseURL(ag.GetAgentId(), ag.GetInstanceId(), ag.GetRunEpoch())
		started, opRes, err := rt.Runner.StartAgent(hCtx, opKey, spi.AgentStartSpec{
			Agent:      &ag,
			McpBaseURL: mcpBaseURL,
			SpawnSpec: spi.SpawnSpec{
				Model:           ag.GetModel(),
				WorkDir:         workDir,
				ExtraEnv:        resolveDriverExtraEnv(cfg, ag.GetHarness()),
				SecurityProfile: nervv1.TrustMode(payload.SecurityProfile),
				PermissionMode:  permMode,
				Effort:          effort,
			},
		})
		if err != nil {
			if createdWT != "" {
				_ = RemoveAgentWorktree(hCtx, createdWT)
			}
			return nil, err
		}
		if opRes == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "Runner.StartAgent 未返回有效 OpResult")
		}
		if opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			return opRes, nil
		}
		if started == nil {
			started = runnerAgentSnapshot(hCtx, rt, ag.GetAgentId())
		}
		if started == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "Runner.StartAgent 未返回真实 Agent 快照")
		}
		return attachAgentEvidence(opRes, opKey, started)
	})
	if err != nil {
		return nil, fmt.Errorf("注册节点 StartAgent 入口失败: %w", err)
	}

	controlSubj := fmt.Sprintf("nerv.%s.ingress.control_agent.%s", authorityID, nodeID)
	unsubControl, err := cb.RegisterIngressHandler(controlSubj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		feats := defaultSupportedFeatureSet()
		if err := spi.CheckRequiredFeatures(in.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ControlAgent 信封失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}
		if env.GetPayloadType() != payloadTypeControlAgent {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ControlAgent 信封类型不匹配: %q", env.GetPayloadType())
		}
		var ctrlReq nervv1.ControlAgentRequest
		if err := proto.Unmarshal(env.GetPayload(), &ctrlReq); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ControlAgentRequest 失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(ctrlReq.GetRequiredFeatures(), feats); err != nil {
			return nil, err
		}

		caller := env.GetPrincipal()
		if caller == nil {
			caller = in.GetSigner()
		}
		res, ag, err := execLocalControlAgent(hCtx, cfg, rt, mcpProxy, caller, &ctrlReq)
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "ControlAgent 未返回有效 OpResult")
		}
		return attachAgentEvidence(res, ctrlReq.GetOpKey(), ag)
	})
	if err != nil {
		_ = unsubStart()
		return nil, fmt.Errorf("注册节点 ControlAgent 入口失败: %w", err)
	}

	return func() error {
		return errors.Join(unsubStart(), unsubControl())
	}, nil
}

// dispatchRemoteStartAgent 在 Hub 或跨节点侧执行 Profile 校验、启动计划冻结、目标节点 ACTIVE&&Online 校验、
// OpKey 幂等占位与 ControlBus 派发，仅在收到远端节点真实 ACCEPTED + Agent 证据后写 KV 与广播在线态。
func (b *appBackend) dispatchRemoteStartAgent(
	ctx context.Context,
	caller *nervv1.Principal,
	req *nervv1alpha1.StartAgentRequest,
) (*nervv1alpha1.StartAgentResponse, error) {
	rawDigest := startAgentRequestDigest(req)
	effReq, wsMode, projID := b.resolveStartAgentDefaults(ctx, caller, req)
	return b.dispatchRemoteStartAgentWithMeta(ctx, caller, effReq, rawDigest, wsMode, projID)
}

func (b *appBackend) dispatchRemoteStartAgentWithMeta(
	ctx context.Context,
	caller *nervv1.Principal,
	req *nervv1alpha1.StartAgentRequest,
	reqDigest string,
	workspaceMode string,
	projectID string,
) (*nervv1alpha1.StartAgentResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	if b.kvStore() == nil || b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线或 KVStore 未就绪，无法派发远端 StartAgent")
	}

	nodeID := strings.TrimSpace(req.GetNodeId())
	if nodeID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "远端 StartAgent 必须显式指定目标 node_id")
	}

	profileRaw, err := loadOwnerProfileBytes(req.GetProfileName())
	if err != nil {
		return nil, err
	}
	profSum := sha256.Sum256(profileRaw)
	profDigest := hex.EncodeToString(profSum[:])
	if exp := strings.TrimSpace(req.GetExpectedProfileDigest()); exp != "" && !strings.EqualFold(exp, profDigest) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"expected_profile_digest 不匹配 (got=%s, actual=%s)", exp, profDigest)
	}

	role := strings.TrimSpace(req.GetRole())
	if role == "" {
		role = "worker"
	}
	harness := strings.TrimSpace(req.GetHarness())
	if harness == "" {
		harness = "sdk"
	}
	promptMode := req.GetPromptMode()
	if promptMode == nervv1.PromptMode_PROMPT_MODE_UNSPECIFIED {
		promptMode = nervv1.PromptMode_PROMPT_MODE_DEFAULT
	}

	launchSpec := policy.AgentLaunchSpec{
		SwarmID:          req.GetSwarmId(),
		Name:             strings.TrimSpace(req.GetName()),
		Role:             role,
		RoleFlags:        slices.Clone(req.GetRoleFlags()),
		Harness:          harness,
		Model:            req.GetModel(),
		Effort:           strings.TrimSpace(req.GetEffort()),
		WorkDir:          strings.TrimSpace(req.GetWorkDir()),
		PermissionMode:   req.GetPermissionMode(),
		NodeID:           nodeID,
		PromptMode:       promptMode,
		WorkspaceBinding: req.GetWorkspaceBinding(),
		InitialTaskBody:  req.GetInitialTaskBody(),
		RefURIs:          slices.Clone(req.GetRefUris()),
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

	if reqDigest == "" {
		reqDigest = startAgentRequestDigest(req)
	}
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "start_agent", req.GetOpKey(), reqDigest)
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

	// 强验目标节点存在、归属合法、已审批为 ACTIVE 且在线（PENDING/QUARANTINED/REVOKED 一律硬拒收）。
	var targetNode nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, nodeID, &targetNode); err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标节点 %q 不存在", nodeID)
		}
		return nil, err
	}
	if caller != nil && caller.GetOwnerId() != "" && targetNode.GetOwnerId() != "" && caller.GetOwnerId() != targetNode.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 在节点 %q 上启动 Agent", nodeID)
	}
	if targetNode.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"目标节点 %q 当前状态为 %s（非 ACTIVE），拒绝远程启动 Agent", nodeID, targetNode.GetState().String())
	}
	if !targetNode.GetOnline() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "目标节点 %q 当前离线，无法远程启动 Agent", nodeID)
	}
	if allowed := targetNode.GetAllowedSwarms(); len(allowed) > 0 && req.GetSwarmId() != "" && !slices.Contains(allowed, req.GetSwarmId()) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"目标节点 %q 未授权加入 Swarm %q", nodeID, req.GetSwarmId())
	}

	ag, secProfile := buildAgentFromLaunchPlan(caller, req, nodeID, role, harness, promptMode, frozenPlan)
	applyAgentProjectMeta(ag, projectID)
	opKeyPB, err := proto.Marshal(req.GetOpKey())
	if err != nil {
		return nil, err
	}
	agPB, err := proto.Marshal(ag)
	if err != nil {
		return nil, err
	}
	payloadRaw, err := json.Marshal(remoteStartAgentPayload{
		OpKeyPB:          opKeyPB,
		AgentPB:          agPB,
		SecurityProfile:  int32(secProfile),
		WorkDir:          strings.TrimSpace(req.GetWorkDir()),
		WorkspaceMode:    workspaceMode,
		ProjectID:        projectID,
		PermissionMode:   int32(req.GetPermissionMode()),
		Effort:           strings.TrimSpace(req.GetEffort()),
		RequiredFeatures: slices.Clone(req.GetRequiredFeatures()),
	})
	if err != nil {
		return nil, err
	}

	reqFeats := spi.MergeRequiredFeatures(spi.RequiredFeaturesFromContext(ctx), req.GetRequiredFeatures())
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  gateway.DefaultProtocolVersion,
		RequiredFeatures: reqFeats,
		OpId:             req.GetOpKey().GetOpId(),
		OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		AuthorityId:      b.cfg.AuthorityID,
		Principal:        caller,
		PayloadType:      payloadTypeStartAgent,
		Payload:          payloadRaw,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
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

	subj := fmt.Sprintf("nerv.%s.ingress.start_agent.%s", b.cfg.AuthorityID, nodeID)
	opRes, err := b.transport.ControlBus().Submit(ctx, subj, intent)
	if err != nil {
		return nil, err
	}
	if opRes == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "远端节点 %q 未返回 StartAgent 回执", nodeID)
	}
	if opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		code := opRes.GetErrorCode()
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			if opRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN {
				code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			} else {
				code = nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF
			}
		}
		return nil, spi.NewError(code, "%s", opRes.GetReason())
	}

	started, hasAg, err := extractAgentEvidence(opRes)
	if err != nil || !hasAg || started == nil || started.GetAgentId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			"远端节点 %q 返回 ACCEPTED 但缺少有效 Agent 证据: %v", nodeID, err)
	}
	if started.GetNodeId() == "" {
		started.NodeId = nodeID
	}

	if err := b.putProtoKV(ctx, kvBucketAgents, started.GetAgentId(), started); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketAgents, started.GetAgentId())
	b.mu.Lock()
	b.agentKeys[started.GetAgentId()] = struct{}{}
	b.mu.Unlock()

	b.publishAgentPresenceEvent(started, "agent_started")

	// 在持久化 ACCEPTED 控制操作回执之前先完成初始任务简报发送：
	// 若初始简报发送失败则显式告警并返回错误（不锁定缓存），调用方可用相同 OpKey 幂等重试补发而不触发 IDEMPOTENCY_CONFLICT。
	if body := strings.TrimSpace(req.GetInitialTaskBody()); body != "" {
		if taskErr := b.autoPublishSpawnTask(ctx, caller, req.GetOpKey(), started, body); taskErr != nil {
			fmt.Fprintf(os.Stderr, "[nerv] 警告: StartAgent(%s) 自动创建初始任务卡失败: %v\n", started.GetAgentId(), taskErr)
		}
		if briefErr := b.postInitialTaskMessage(ctx, caller, req.GetOpKey(), started.GetSwarmId(), started.GetAgentId(), body, req.GetRefUris()); briefErr != nil {
			fmt.Fprintf(os.Stderr, "[nerv] 警告: StartAgent(%s) 发送初始任务简报失败: %v\n", started.GetAgentId(), briefErr)
			return nil, fmt.Errorf("Agent %s 已启动但初始任务简报发送失败（可使用相同 OpKey 重试补发）: %w", started.GetAgentId(), briefErr)
		}
	}

	resp := &nervv1alpha1.StartAgentResponse{
		Result:              opRes,
		Agent:               started,
		EffectivePlanDigest: effectivePlanDigest,
	}
	opPB, _ := proto.Marshal(opRes)
	respPB, _ := proto.Marshal(resp)
	if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
		Kind:             "start_agent",
		AgentID:          started.GetAgentId(),
		RequestDigest:    reqDigest,
		OpResultPB:       opPB,
		StartAgentRespPB: respPB,
	}); err != nil {
		return nil, err
	}
	committed = true

	return resp, nil
}

// dispatchRemoteControlAgent 在 Hub 或异机侧按 kvBucketAgents 定位目标 Node 并派发 ControlAgent，
// 严格遵循 S2-P1-07：仅在收到目标 Node 真实 OUTCOME_STATUS_ACCEPTED 后更新 DEAD/新 run_epoch/instance_id 投影。
func (b *appBackend) dispatchRemoteControlAgent(
	ctx context.Context,
	caller *nervv1.Principal,
	req *nervv1.ControlAgentRequest,
) (*nervv1.ControlAgentResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	agentID := strings.TrimSpace(req.GetAgentId())
	if agentID == "" || req.GetAction() == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_UNSPECIFIED {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "agent_id 与 action 不能为空")
	}
	if b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线未就绪，无法派发远端 ControlAgent")
	}

	reqDigest := controlAgentRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "control_agent", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.ControlAgentRespPB) > 0 {
		var cached nervv1.ControlAgentResponse
		if proto.Unmarshal(cachedOp.ControlAgentRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	var kvAg nervv1.Agent
	var targetNodes []string
	if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &kvAg); err == nil {
		if caller != nil && caller.GetOwnerId() != "" && kvAg.GetOwnerId() != "" && caller.GetOwnerId() != kvAg.GetOwnerId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 控制他人 Agent %q", agentID)
		}
		if nid := strings.TrimSpace(kvAg.GetNodeId()); nid != "" && nid != b.cfg.NodeID {
			targetNodes = []string{nid}
		}
	}
	if len(targetNodes) == 0 {
		targetNodes = b.orderedCandidateNodesForAgent(ctx, agentID)
	}
	if len(targetNodes) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到 Agent %q 所在的执行节点", agentID)
	}

	rawReq, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	reqFeats := spi.MergeRequiredFeatures(spi.RequiredFeaturesFromContext(ctx), req.GetRequiredFeatures())
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  gateway.DefaultProtocolVersion,
		RequiredFeatures: reqFeats,
		OpId:             req.GetOpKey().GetOpId(),
		OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		AuthorityId:      b.cfg.AuthorityID,
		Principal:        caller,
		PayloadType:      payloadTypeControlAgent,
		Payload:          rawReq,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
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

	var lastErr error
	var lastNotFoundRes *nervv1.OpResult
	allNotFound := true
	for _, nodeID := range targetNodes {
		subj := fmt.Sprintf("nerv.%s.ingress.control_agent.%s", b.cfg.AuthorityID, nodeID)
		res, err := b.transport.ControlBus().Submit(ctx, subj, intent)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				lastErr = err
				continue
			}
			allNotFound = false
			lastErr = err
			continue
		}
		if res == nil {
			allNotFound = false
			continue
		}
		if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED &&
			res.GetErrorCode() == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			lastNotFoundRes = res
			continue
		}

		remoteAg, hasAg, uErr := extractAgentEvidence(res)
		if uErr != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				"解包远端节点 %q 返回的 Agent 证据失败: %v", nodeID, uErr)
		}
		if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
			if shouldReturnControlAgentError(res, hasAg) {
				return nil, spi.NewError(res.GetErrorCode(), "%s", res.GetReason())
			}
			curAg := remoteAg
			if curAg == nil && kvAg.GetAgentId() != "" {
				curAg = proto.Clone(&kvAg).(*nervv1.Agent)
			}
			return &nervv1.ControlAgentResponse{Result: res, Agent: curAg}, nil
		}
		if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			// S2-P1-07：UNKNOWN 绝不改写 KV 投影。
			curAg := remoteAg
			if curAg == nil && kvAg.GetAgentId() != "" {
				curAg = proto.Clone(&kvAg).(*nervv1.Agent)
			}
			return &nervv1.ControlAgentResponse{Result: res, Agent: curAg}, nil
		}

		if req.GetAction() == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF && (!hasAg || remoteAg == nil) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				"远端节点 %q 返回 Respawn ACCEPTED 但缺少新实例 Agent 证据", nodeID)
		}
		if remoteAg != nil && remoteAg.GetNodeId() == "" {
			remoteAg.NodeId = nodeID
		}
		synced, syncErr := b.syncControlledAgentProjection(ctx, req.GetAction(), res, remoteAg, agentID)
		if syncErr != nil {
			return nil, syncErr
		}
		resp := &nervv1.ControlAgentResponse{
			Result: res,
			Agent:  synced,
		}
		if opKVKey != "" {
			opPB, _ := proto.Marshal(res)
			respPB, _ := proto.Marshal(resp)
			if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
				Kind:               "control_agent",
				AgentID:            agentID,
				RequestDigest:      reqDigest,
				OpResultPB:         opPB,
				ControlAgentRespPB: respPB,
			}); err != nil {
				return nil, err
			}
			committed = true
		}
		return resp, nil
	}

	if allNotFound {
		if lastNotFoundRes != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "%s", lastNotFoundRes.GetReason())
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "全部候选节点均未托管 Agent %q", agentID)
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return &nervv1.ControlAgentResponse{
		Result: &nervv1.OpResult{
			Key:       proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "跨节点 ControlAgent 未获执行节点回执，严禁伪造成功",
		},
	}, nil
}

// deterministicAgentIDForStart 基于 StartAgent 四元组 OpKey 确定性派生 agent_id，
// 防止跨节点回执丢失/超时后同 OpKey 重试派生新随机 ID 撞上 Node runtime_op_results 报 IDEMPOTENCY_CONFLICT。
func deterministicAgentIDForStart(key *nervv1.OpKey) string {
	if key == nil || strings.TrimSpace(key.GetOpId()) == "" {
		return "agent_" + uuid.NewString()[:8]
	}
	h := sha256.New()
	fmt.Fprintf(h, "start_agent\x1f%s\x1f%s\x1f%s\x1f%s",
		key.GetIssuer(),
		key.GetSubjectId(),
		key.GetTargetScope(),
		key.GetOpId(),
	)
	return "agent_" + hex.EncodeToString(h.Sum(nil)[:6])
}

func buildAgentFromLaunchPlan(
	caller *nervv1.Principal,
	req *nervv1alpha1.StartAgentRequest,
	nodeID, role, harness string,
	promptMode nervv1.PromptMode,
	frozenPlan *spi.EffectiveLaunchPlan,
) (*nervv1.Agent, nervv1.TrustMode) {
	agID := deterministicAgentIDForStart(req.GetOpKey())
	name := strings.TrimSpace(req.GetName())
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
	roleFlags := slices.Clone(req.GetRoleFlags())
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
	ownerID := ""
	if caller != nil {
		ownerID = caller.GetOwnerId()
	}
	return &nervv1.Agent{
		AgentId:          agID,
		SwarmId:          req.GetSwarmId(),
		Name:             name,
		Role:             role,
		RoleFlags:        roleFlags,
		Harness:          harness,
		Model:            req.GetModel(),
		OwnerId:          ownerID,
		NodeId:           nodeID,
		Ownership:        nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
		TrustTier:        trustTier,
		McpRole:          mcpRole,
		PromptMode:       promptMode,
		BaselineRev:      baselineRev,
		WorkspaceBinding: req.GetWorkspaceBinding(),
		RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}, secProfile
}

func runnerAgentSnapshot(ctx context.Context, rt *runtime.Runtime, agentID string) *nervv1.Agent {
	if rt == nil || rt.Runner == nil || agentID == "" {
		return nil
	}
	if rec, err := rt.Runner.GetAgent(ctx, agentID); err == nil && rec != nil && rec.Agent != nil {
		cp := proto.Clone(rec.Agent).(*nervv1.Agent)
		applyAgentLaunchDisplayMeta(cp, rec.WorkDir, rec.PermissionMode, rec.Effort)
		return cp
	}
	return nil
}

// attachAgentEvidence 将执行节点真实 Agent 快照写入 OpResult.Receipt.EffectEvidence（不覆盖既有证据字段）。
func attachAgentEvidence(res *nervv1.OpResult, key *nervv1.OpKey, ag *nervv1.Agent) (*nervv1.OpResult, error) {
	if res == nil {
		return nil, nil
	}
	out := proto.Clone(res).(*nervv1.OpResult)
	if ag == nil {
		return out, nil
	}
	raw, err := proto.Marshal(ag)
	if err != nil {
		return nil, err
	}
	if out.Receipt == nil {
		out.Receipt = &nervv1.Receipt{
			OpKey:    proto.Clone(key).(*nervv1.OpKey),
			IssuedAt: timestamppb.Now(),
		}
	}
	if out.Receipt.EffectEvidence == nil {
		out.Receipt.EffectEvidence = &nervv1.EffectEvidence{
			EvidenceLevel: out.Receipt.GetEvidenceLevel(),
		}
	}
	out.Receipt.EffectEvidence.DetailType = effectDetailTypeAgent
	out.Receipt.EffectEvidence.DetailBytes = raw
	return out, nil
}

// extractAgentEvidence 从 OpResult.Receipt.EffectEvidence 解包执行节点回传的真实 Agent 快照。
func extractAgentEvidence(res *nervv1.OpResult) (*nervv1.Agent, bool, error) {
	ee := res.GetReceipt().GetEffectEvidence()
	if ee == nil || ee.GetDetailType() != effectDetailTypeAgent || len(ee.GetDetailBytes()) == 0 {
		return nil, false, nil
	}
	var ag nervv1.Agent
	if err := proto.Unmarshal(ee.GetDetailBytes(), &ag); err != nil {
		return nil, false, err
	}
	return &ag, true, nil
}

func controlAgentRequestDigest(req *nervv1.ControlAgentRequest) string {
	var handoffHex string
	if h := req.GetHandoff(); h != nil {
		if raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h); err == nil {
			sum := sha256.Sum256(raw)
			handoffHex = hex.EncodeToString(sum[:])
		}
	}
	raw := strings.Join([]string{
		req.GetAgentId(),
		fmt.Sprintf("%d", req.GetAction()),
		req.GetTurnId(),
		req.GetSteerBody(),
		req.GetReason(),
		handoffHex,
	}, "\x00")
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func shouldReturnControlAgentError(res *nervv1.OpResult, hasAg bool) bool {
	if res == nil {
		return true
	}
	switch res.GetErrorCode() {
	case nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
		nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE,
		nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
		nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
		nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
		nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED,
		nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
		nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION,
		nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED:
		return true
	case nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE:
		return !hasAg
	default:
		return !hasAg
	}
}

// syncControlledAgentProjection 仅在收到真实 ACCEPTED 回执后同步生命周期变更（KILL/RETIRE/DETACH/RESPAWN）至 KV 与 StreamHub。
func (b *appBackend) syncControlledAgentProjection(
	ctx context.Context,
	action nervv1.AgentControlAction,
	res *nervv1.OpResult,
	ag *nervv1.Agent,
	agentID string,
) (*nervv1.Agent, error) {
	if res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		if ag != nil {
			return proto.Clone(ag).(*nervv1.Agent), nil
		}
		var cur nervv1.Agent
		if b.kvStore() != nil && b.getProtoKV(ctx, kvBucketAgents, agentID, &cur) == nil {
			return &cur, nil
		}
		return nil, nil
	}

	switch action {
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
		nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
		nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH,
		nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF:
		var updated *nervv1.Agent
		if ag != nil {
			updated = proto.Clone(ag).(*nervv1.Agent)
		} else if b.kvStore() != nil {
			var cur nervv1.Agent
			if b.getProtoKV(ctx, kvBucketAgents, agentID, &cur) == nil {
				updated = &cur
				switch action {
				case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH:
					updated.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED
				case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
					nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE:
					updated.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
				}
			}
		}
		if updated != nil && updated.GetAgentId() != "" && b.kvStore() != nil {
			if err := b.putProtoKV(ctx, kvBucketAgents, updated.GetAgentId(), updated); err != nil {
				return nil, err
			}
			b.appendKVIndex(ctx, kvBucketAgents, updated.GetAgentId())
			b.mu.Lock()
			b.agentKeys[updated.GetAgentId()] = struct{}{}
			b.mu.Unlock()
			b.publishAgentPresenceEvent(updated, "")
		}
		if action == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL ||
			action == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE ||
			(updated != nil && updated.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD) {
			b.cancelAutoTasksForAgent(ctx, agentID, "agent_terminated")
			b.reapStaleAndExpiredCards(ctx)
		}
		return updated, nil
	default:
		if ag != nil {
			return proto.Clone(ag).(*nervv1.Agent), nil
		}
		return nil, nil
	}
}

func (b *appBackend) publishAgentPresenceEvent(ag *nervv1.Agent, statusBadge string) {
	if ag == nil {
		return
	}
	b.mu.RLock()
	hub := b.streams
	b.mu.RUnlock()
	if hub == nil {
		return
	}
	if ag.GetSwarmId() != "" {
		scopeRef := fmt.Sprintf("board://%s/%s/1", b.cfg.AuthorityID, ag.GetSwarmId())
		hub.PublishAgentPresence(scopeRef, &nervv1.AgentPresence{
			AgentId:      ag.GetAgentId(),
			RuntimeState: ag.GetRuntimeState(),
			TurnOpen:     ag.GetTurnOpen(),
			QuiesceState: ag.GetQuiesceState(),
			BlockedKind:  ag.GetBlockedKind(),
			OwnerId:      ag.GetOwnerId(),
			EmittedAt:    timestamppb.Now(),
		})
	}
	if statusBadge != "" {
		hub.PublishSummary(&nervv1.MeshSummaryEvent{
			NodeId:      ag.GetNodeId(),
			SwarmId:     ag.GetSwarmId(),
			StatusBadge: statusBadge,
			EmittedAt:   timestamppb.Now(),
		})
	}
}
