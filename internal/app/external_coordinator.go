package app

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	metaKeyExternalHost = "external_host"
	metaKeyProjectID    = "project_id"
	metaKeyConsoleURL   = "console_url"
	metaKeyMCPBaseURL   = "mcp_base_url"
)

// ExternalCoordinatorRequest 描述外部活跃 Coding Agent 会话原地绑定为 Swarm Coordinator 的入参。
type ExternalCoordinatorRequest struct {
	OwnerID        string                      // 可选，默认使用当前后端 OwnerID
	ProjectID      string                      // 可选，留空时按 WorkDir 幂等查找或自建 Project
	SwarmID        string                      // 可选，留空时自动创建真实 Swarm 并写入 kvBucketSwarms
	SwarmTitle     string                      // 可选，新建 Swarm 标题（默认回退项目名）
	SwarmBrief     string                      // 可选，新建 Swarm 的初始目标正文
	AgentID        string                      // 可选，显式指定外部 Coordinator ID（便于幂等重绑）
	AgentName      string                      // 可选，默认 "coordinator"
	NodeID         string                      // 可选，默认当前节点或首个在线 ACTIVE 节点
	WorkDir        string                      // 外部宿主当前工作目录（cwd）
	Harness        string                      // 可选，外部宿主 Harness（如 claude/codex/antigravity）
	Model          string                      // 可选，外部宿主当前模型
	Effort         string                      // 可选，外部宿主推理强度
	PermissionMode nervv1alpha1.PermissionMode // 可选，默认 PERMISSION_MODE_AUTO_WORKSPACE
	WebBaseURL     string                      // 可选，用于生成 open_board ConsoleURL 的 Web Console 根地址
	Workspace      *nervv1.WorkspaceBinding    // 可选，显式工作区代码锚点
}

// ExternalCoordinatorSession 表示外部宿主成功原地绑定后返回的完整 Coordinator 会话信息。
type ExternalCoordinatorSession struct {
	OwnerID     string        `json:"owner_id"`
	AuthorityID string        `json:"authority_id"`
	ProjectID   string        `json:"project_id"`
	SwarmID     string        `json:"swarm_id"`
	AgentID     string        `json:"agent_id"`
	AgentName   string        `json:"agent_name"`
	NodeID      string        `json:"node_id"`
	WorkDir     string        `json:"work_dir,omitempty"`
	Harness     string        `json:"harness,omitempty"`
	Model       string        `json:"model,omitempty"`
	ConsoleURL  string        `json:"console_url,omitempty"`
	MCPBaseURL  string        `json:"mcp_base_url,omitempty"`
	Swarm       *nervv1.Swarm `json:"-"`
	Coordinator *nervv1.Agent `json:"-"`
}

// BuildSwarmConsoleURL 构造指向指定 Swarm 看板的 Web Console 直达链接（对齐 Web Console /chat/<swarm_id> SPA 路由）。
func BuildSwarmConsoleURL(webBase, swarmID string) string {
	base := strings.TrimRight(strings.TrimSpace(webBase), "/")
	if base == "" {
		return ""
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return base
	}
	return base + "/chat/" + url.PathEscape(sid)
}

func isExternalHostAgent(ag *nervv1.Agent) bool {
	if ag == nil {
		return false
	}
	return ag.GetDisplayMeta().GetTokens()[metaKeyExternalHost] == "true"
}

func normalizeWorkDirPath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "work_dir 不能为空")
	}
	var absPath string
	if strings.HasPrefix(trimmed, "~") || filepath.IsAbs(trimmed) {
		_, expanded, err := expandLocalHomePath(trimmed)
		if err != nil {
			return "", err
		}
		absPath = expanded
	} else {
		p, err := filepath.Abs(trimmed)
		if err != nil {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析工作目录绝对路径失败 %q: %v", raw, err)
		}
		absPath = filepath.Clean(p)
	}
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil && strings.TrimSpace(resolved) != "" {
		absPath = filepath.Clean(resolved)
	}
	return absPath, nil
}

func canonicalComparePath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	cleaned := filepath.Clean(trimmed)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil && strings.TrimSpace(resolved) != "" {
		return filepath.Clean(resolved)
	}
	return cleaned
}

func projectHasConflictingPath(p *nervv1.Project, canonicalRoot string) bool {
	for _, repoID := range p.GetRepoIds() {
		cand := canonicalComparePath(repoID)
		if cand == "" || !filepath.IsAbs(cand) {
			continue
		}
		if cand != canonicalRoot {
			return true
		}
	}
	return false
}

// EnsureProjectForWorkDir 按 Git 仓库根路径或目录名归一化查找既有 Project；
// 若不存在则幂等创建真实 *nervv1.Project 并持久化至 kvBucketProjects。
func (b *appBackend) EnsureProjectForWorkDir(ctx context.Context, ownerID, workDir string) (*nervv1.Project, error) {
	if b == nil || b.kvStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法确保项目")
	}
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		ownerID = b.cfg.OwnerID
	}
	resolvedDir, err := normalizeWorkDirPath(workDir)
	if err != nil {
		return nil, err
	}

	canonicalRoot := resolvedDir
	if info, statErr := os.Stat(resolvedDir); statErr == nil && info.IsDir() {
		if gitRoot, gErr := detectGitRepoRoot(ctx, resolvedDir); gErr == nil && gitRoot != "" {
			canonicalRoot = canonicalComparePath(gitRoot)
		}
	}
	projectName := strings.TrimSpace(filepath.Base(canonicalRoot))
	if projectName == "" || projectName == "." || projectName == string(filepath.Separator) {
		projectName = "default"
	}

	b.ensureProjMu.Lock()
	defer b.ensureProjMu.Unlock()

	listed, err := b.ListProjects(ctx, &nervv1.ListProjectsRequest{})
	if err != nil {
		return nil, err
	}

	var nameMatch *nervv1.Project
	for _, p := range listed.GetProjects() {
		if p == nil || strings.TrimSpace(p.GetProjectId()) == "" {
			continue
		}
		if ownerID != "" && p.GetOwnerId() != "" && p.GetOwnerId() != ownerID {
			continue
		}
		for _, repoID := range p.GetRepoIds() {
			if canonicalComparePath(repoID) == canonicalRoot {
				return proto.Clone(p).(*nervv1.Project), nil
			}
		}
		if nameMatch == nil && strings.EqualFold(strings.TrimSpace(p.GetName()), projectName) && !projectHasConflictingPath(p, canonicalRoot) {
			nameMatch = p
		}
	}
	if nameMatch != nil {
		return proto.Clone(nameMatch).(*nervv1.Project), nil
	}

	id := "proj_" + uuid.NewString()[:8]
	proj := &nervv1.Project{
		ProjectId:     id,
		Name:          projectName,
		OwnerId:       ownerID,
		RepoIds:       []string{canonicalRoot},
		ForumScopeRef: fmt.Sprintf("forum://%s/project.%s/1", b.cfg.AuthorityID, id),
		CreatedAt:     timestamppb.Now(),
	}
	if err := b.putProtoKV(ctx, kvBucketProjects, id, proj); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketProjects, id)
	b.mu.Lock()
	b.projectKeys[id] = struct{}{}
	b.mu.Unlock()
	return proto.Clone(proj).(*nervv1.Project), nil
}

// AttachExternalCoordinator 将外部活跃 Coding Agent 会话原地绑定为真实 Swarm Coordinator：
// 自动确保 Project 与 Swarm、在 kvBucketAgents 登记带 external_host=true 语义的 Coordinator、
// 签发本地 MCP 能力路径（若本机承载 MCPPool）并返回可直接打开的 ConsoleURL。
func (b *appBackend) AttachExternalCoordinator(ctx context.Context, req ExternalCoordinatorRequest) (*ExternalCoordinatorSession, error) {
	if b == nil || b.kvStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法绑定外部 Coordinator")
	}

	ownerID := strings.TrimSpace(req.OwnerID)
	if ownerID == "" {
		ownerID = b.cfg.OwnerID
	}
	workDir := strings.TrimSpace(req.WorkDir)
	if workDir != "" {
		norm, err := normalizeWorkDirPath(workDir)
		if err != nil {
			return nil, err
		}
		workDir = norm
	}

	caller := &nervv1.Principal{
		Issuer:    b.cfg.AuthorityID,
		SubjectId: ownerID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   ownerID,
		NodeId:    b.cfg.NodeID,
	}

	nodeID := strings.TrimSpace(req.NodeID)
	if nodeID == "" {
		nodeID = b.pickFallbackNodeID(ctx, caller, strings.TrimSpace(req.SwarmID))
	}
	if nodeID == "" {
		nodeID = strings.TrimSpace(b.cfg.NodeID)
	}

	projectID := strings.TrimSpace(req.ProjectID)
	projectName := ""
	swarmID := strings.TrimSpace(req.SwarmID)

	var sw *nervv1.Swarm
	if swarmID != "" {
		var existingSw nervv1.Swarm
		if err := b.getProtoKV(ctx, kvBucketSwarms, swarmID, &existingSw); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标 Swarm %q 不存在", swarmID)
			}
			return nil, err
		}
		sw = &existingSw
		if projectID == "" {
			projectID = strings.TrimSpace(sw.GetProjectId())
		}
	}

	if projectID == "" && workDir != "" {
		proj, err := b.EnsureProjectForWorkDir(ctx, ownerID, workDir)
		if err != nil {
			return nil, err
		}
		projectID = proj.GetProjectId()
		projectName = proj.GetName()
	} else if projectID != "" {
		projectName = b.resolveProjectName(ctx, projectID)
	}

	if sw == nil {
		title := strings.TrimSpace(req.SwarmTitle)
		if title == "" {
			title = projectName
		}
		if title == "" {
			title = "Swarm"
		}
		authCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{Principal: caller})
		swResp, err := b.StartSwarm(authCtx, &nervv1.StartSwarmRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      b.cfg.AuthorityID,
				SubjectId:   ownerID,
				TargetScope: b.cfg.AuthorityID + "/swarm/attach",
				OpId:        "ext-swarm-" + uuid.NewString(),
			},
			ProjectId:         projectID,
			InitialBriefTitle: title,
			InitialBriefBody:  req.SwarmBrief,
		})
		if err != nil {
			return nil, err
		}
		sw = swResp.GetSwarm()
		swarmID = sw.GetSwarmId()
	}

	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		agentID = "agent_coord_" + uuid.NewString()[:8]
	}
	agentName := strings.TrimSpace(req.AgentName)
	if agentName == "" {
		agentName = "coordinator"
	}
	permMode := req.PermissionMode
	if permMode == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		permMode = nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE
	}

	wb := req.Workspace
	if wb != nil {
		wb = proto.Clone(wb).(*nervv1.WorkspaceBinding)
	} else if workDir != "" {
		if gitRoot, gErr := detectGitRepoRoot(ctx, workDir); gErr == nil && gitRoot != "" {
			headSHA, _ := detectGitHeadCommit(ctx, gitRoot)
			wb = &nervv1.WorkspaceBinding{
				RepoId:     gitRoot,
				BaseCommit: headSHA,
			}
		}
	}

	webBase := strings.TrimSpace(req.WebBaseURL)
	if webBase == "" {
		webBase = strings.TrimSpace(b.cfg.ConsoleOrigin)
	}
	if webBase == "" {
		webBase = b.currentListenURL()
	}
	consoleURL := BuildSwarmConsoleURL(webBase, swarmID)

	instID := fmt.Sprintf("ext-%s-1", agentID)
	var mcpBaseURL string
	if b.mcpProxy != nil {
		mcpBaseURL = b.mcpProxy.EnsureBaseURL(agentID, instID, 1)
	}

	coord := &nervv1.Agent{
		AgentId:          agentID,
		SwarmId:          swarmID,
		Name:             agentName,
		Role:             "coordinator",
		RoleFlags:        []string{"envoy"},
		Harness:          strings.TrimSpace(req.Harness),
		Model:            strings.TrimSpace(req.Model),
		OwnerId:          ownerID,
		NodeId:           nodeID,
		InstanceId:       instID,
		RunEpoch:         1,
		Ownership:        nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
		TrustTier:        nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		McpRole:          nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER,
		PromptMode:       nervv1.PromptMode_PROMPT_MODE_NONE,
		BaselineRev:      skills.BaselineRev,
		WorkspaceBinding: wb,
		RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	applyAgentLaunchDisplayMeta(coord, workDir, permMode, req.Effort)
	applyAgentProjectMeta(coord, projectID)
	tokens := ensureAgentDisplayTokens(coord)
	tokens[metaKeyExternalHost] = "true"
	if consoleURL != "" {
		tokens[metaKeyConsoleURL] = consoleURL
	}
	if mcpBaseURL != "" {
		tokens[metaKeyMCPBaseURL] = mcpBaseURL
	}

	if err := b.putProtoKV(ctx, kvBucketAgents, agentID, coord); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketAgents, agentID)
	b.mu.Lock()
	b.agentKeys[agentID] = struct{}{}
	b.mu.Unlock()
	b.publishAgentPresenceEvent(coord, "agent_started")

	return &ExternalCoordinatorSession{
		OwnerID:     ownerID,
		AuthorityID: b.cfg.AuthorityID,
		ProjectID:   projectID,
		SwarmID:     swarmID,
		AgentID:     agentID,
		AgentName:   agentName,
		NodeID:      nodeID,
		WorkDir:     workDir,
		Harness:     coord.GetHarness(),
		Model:       coord.GetModel(),
		ConsoleURL:  consoleURL,
		MCPBaseURL:  mcpBaseURL,
		Swarm:       proto.Clone(sw).(*nervv1.Swarm),
		Coordinator: proto.Clone(coord).(*nervv1.Agent),
	}, nil
}

// controlExternalHostAgent 诚实处理针对无托管 holder 进程的外部宿主会话控制请求：
// 支持 KILL/RETIRE/DETACH 更新状态并吊销 MCP 能力令牌；对需受管进程的动作返回 UNSUPPORTED_FEATURE。
func (b *appBackend) controlExternalHostAgent(
	ctx context.Context,
	caller *nervv1.Principal,
	req *nervv1.ControlAgentRequest,
	kvAg *nervv1.Agent,
) (*nervv1.ControlAgentResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	if caller != nil && caller.GetOwnerId() != "" && kvAg.GetOwnerId() != "" && caller.GetOwnerId() != kvAg.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 控制他人 Agent %q", kvAg.GetAgentId())
	}

	updated := proto.Clone(kvAg).(*nervv1.Agent)
	switch req.GetAction() {
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
		nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE:
		updated.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
	case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH:
		updated.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED
	default:
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
			"外部宿主会话 %q（external_host=true）无托管 holder 进程，不支持控制动作 %s",
			kvAg.GetAgentId(),
			req.GetAction().String(),
		)
	}

	if b.mcpProxy != nil {
		b.mcpProxy.RevokeInstance(updated.GetAgentId(), updated.GetInstanceId(), updated.GetRunEpoch())
	}
	res := b.recordAcceptedOp(req.GetOpKey())
	synced, err := b.syncControlledAgentProjection(ctx, req.GetAction(), res, updated, updated.GetAgentId())
	if err != nil {
		return nil, err
	}
	return &nervv1.ControlAgentResponse{Result: res, Agent: synced}, nil
}

// EnsureProjectForWorkDir 在 Node/Standalone 实例上按 cwd 幂等查找或自建 Project。
func (n *NodeInstance) EnsureProjectForWorkDir(ctx context.Context, ownerID, workDir string) (*nervv1.Project, error) {
	if n == nil || n.backend == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "NodeInstance 后端未就绪")
	}
	return n.backend.EnsureProjectForWorkDir(ctx, ownerID, workDir)
}

// AttachExternalCoordinator 在 Node/Standalone 实例上原地绑定外部宿主 Coordinator。
func (n *NodeInstance) AttachExternalCoordinator(ctx context.Context, req ExternalCoordinatorRequest) (*ExternalCoordinatorSession, error) {
	if n == nil || n.backend == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "NodeInstance 后端未就绪")
	}
	if strings.TrimSpace(req.WebBaseURL) == "" {
		req.WebBaseURL = n.ListenURL
	}
	return n.backend.AttachExternalCoordinator(ctx, req)
}

// EnsureProjectForWorkDir 在 Hub 实例上按 cwd 幂等查找或自建 Project。
func (h *HubInstance) EnsureProjectForWorkDir(ctx context.Context, ownerID, workDir string) (*nervv1.Project, error) {
	if h == nil || h.backend == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "HubInstance 后端未就绪")
	}
	return h.backend.EnsureProjectForWorkDir(ctx, ownerID, workDir)
}

// AttachExternalCoordinator 在 Hub 实例上原地绑定外部宿主 Coordinator。
func (h *HubInstance) AttachExternalCoordinator(ctx context.Context, req ExternalCoordinatorRequest) (*ExternalCoordinatorSession, error) {
	if h == nil || h.backend == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "HubInstance 后端未就绪")
	}
	if strings.TrimSpace(req.WebBaseURL) == "" {
		req.WebBaseURL = h.ListenURL
	}
	return h.backend.AttachExternalCoordinator(ctx, req)
}
