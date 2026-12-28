package clitui

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

// runNode 派发 `nervctl node list|token|join|approve|quarantine|revoke`。
func (a *App) runNode(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "node 缺少子命令", "支持: list | token | join | approve | quarantine | revoke", "")
	}
	switch args[0] {
	case "list":
	case "token":
		return a.runNodeToken(ctx, g, args[1:])
	case "join":
		return a.runNodeJoin(ctx, g, args[1:])
	case "approve":
		return a.runNodeStateAction(ctx, g, nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, args[1:])
	case "quarantine":
		return a.runNodeStateAction(ctx, g, nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED, args[1:])
	case "revoke":
		return a.runNodeStateAction(ctx, g, nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 node 子命令: %s", args[0]), "支持: list | token | join | approve | quarantine | revoke", "")
	}
	fs := newFlagSet("node list")
	bindGlobalFlags(fs, g, true)
	if _, err := parseFlagsInterleaved(fs, args[1:]); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Mesh.ListNodes(ctx, connect.NewRequest(&nervv1.ListNodesRequest{}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetNodes()))
	for _, n := range resp.Msg.GetNodes() {
		rows = append(rows, []string{
			n.GetNodeId(),
			n.GetOwnerId(),
			n.GetState().String(),
			strconv.FormatBool(n.GetOnline()),
			strings.Join(n.GetBeacon().GetHarnesses(), ","),
		})
	}
	return WriteTable(a.IO.Out, []string{"NODE_ID", "OWNER", "STATE", "ONLINE", "HARNESSES"}, rows)
}

// runSwarmList 实现 `nervctl swarm list` -> SwarmService.ListSwarms。
func (a *App) runSwarmList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("swarm list")
	bindGlobalFlags(fs, g, true)
	var projectID string
	fs.StringVar(&projectID, "project", "", "按 Project ID 过滤")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.ListSwarms(ctx, connect.NewRequest(&nervv1.ListSwarmsRequest{
		ProjectId: projectID,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetSwarms()))
	for _, sw := range resp.Msg.GetSwarms() {
		rows = append(rows, []string{
			sw.GetSwarmId(),
			sw.GetProjectId(),
			sw.GetTrustMode().String(),
			sw.GetBrief().GetTitle(),
		})
	}
	return WriteTable(a.IO.Out, []string{"SWARM_ID", "PROJECT", "TRUST_MODE", "BRIEF_TITLE"}, rows)
}

// runAgentList 实现 `nervctl agent list` -> SwarmService.ListAgents。
func (a *App) runAgentList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent list")
	bindGlobalFlags(fs, g, true)
	var swarmID, nodeID, role, ownerID string
	fs.StringVar(&swarmID, "swarm", "", "按 Swarm ID 过滤")
	fs.StringVar(&nodeID, "node", "", "按 Node ID 过滤")
	fs.StringVar(&role, "role", "", "按角色过滤")
	fs.StringVar(&ownerID, "filter-owner", "", "按 Owner ID 过滤")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.ListAgents(ctx, connect.NewRequest(&nervv1.ListAgentsRequest{
		SwarmId: swarmID,
		NodeId:  nodeID,
		Role:    role,
		OwnerId: ownerID,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetAgents()))
	for _, ag := range resp.Msg.GetAgents() {
		rows = append(rows, []string{
			ag.GetAgentId(),
			ag.GetSwarmId(),
			ag.GetName(),
			ag.GetRole(),
			ag.GetHarness(),
			ag.GetNodeId(),
			ag.GetRuntimeState().String(),
		})
	}
	return WriteTable(a.IO.Out, []string{"AGENT_ID", "SWARM", "NAME", "ROLE", "HARNESS", "NODE", "STATE"}, rows)
}

// runAgentSpawn 实现 `nervctl agent spawn` -> v1alpha1.AgentLifecycleService.StartAgent（G-29）。
func (a *App) runAgentSpawn(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent spawn")
	bindGlobalFlags(fs, g, true)
	var swarmID, nodeID, harness, model, role, name, task, profileName, expectedDigest string
	var workDir, permissionModeRaw, effort string
	fs.StringVar(&swarmID, "swarm", "", "目标 Swarm ID（必填）")
	fs.StringVar(&nodeID, "node", "", "目标执行节点 ID")
	fs.StringVar(&harness, "harness", "", "驱动名称（默认留空由服务端智能择优；可选 claude/codex/antigravity(agy)/opencode/acp/pi/dsh/sdk）")
	fs.StringVar(&model, "model", "", "模型名称")
	fs.StringVar(&role, "role", "worker", "角色名称")
	fs.StringVar(&name, "name", "", "Agent 展示名")
	fs.StringVar(&task, "task", "", "可选初始任务正文")
	fs.StringVar(&profileName, "profile", "local", "Owner Profile 名称")
	fs.StringVar(&expectedDigest, "expected-profile-digest", "", "期望的 Profile SHA-256 摘要")
	fs.StringVar(&workDir, "work-dir", "", "目标节点上的工作目录（默认当前工作目录，支持 ~ 展开）")
	fs.StringVar(&permissionModeRaw, "permission-mode", "", "Agent 权限档位（read_only/ask/auto_workspace/full_auto）")
	fs.StringVar(&effort, "effort", "", "推理强度档位（如 low/medium/high/xhigh/max）")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if strings.TrimSpace(swarmID) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent spawn 缺少 --swarm", "用法: nervctl agent spawn --swarm <id> [--node <n>] [--harness <h>] [--role <r>]", "")
	}
	workDirExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "work-dir" {
			workDirExplicit = true
		}
	})
	workDir = strings.TrimSpace(workDir)
	if !workDirExplicit && workDir == "" {
		wd, err := os.Getwd()
		if err != nil {
			return fmt.Errorf("获取当前工作目录失败: %w", err)
		}
		workDir = wd
	}
	permMode, err := parsePermissionModeFlag(permissionModeRaw)
	if err != nil {
		return err
	}
	harness = normalizeHarnessName(harness)
	opKey, err := g.NewOpKey(fmt.Sprintf("%s/swarm/%s", g.Issuer, swarmID))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.AgentLifecycle.StartAgent(ctx, connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:                 opKey,
		SwarmId:               swarmID,
		NodeId:                nodeID,
		Harness:               harness,
		Model:                 model,
		Role:                  role,
		Name:                  name,
		ProfileName:           profileName,
		ExpectedProfileDigest: expectedDigest,
		InitialTaskBody:       task,
		WorkDir:               strings.TrimSpace(workDir),
		PermissionMode:        permMode,
		Effort:                strings.TrimSpace(effort),
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"Agent ID", resp.Msg.GetAgent().GetAgentId()},
		{"Swarm", resp.Msg.GetAgent().GetSwarmId()},
		{"节点", resp.Msg.GetAgent().GetNodeId()},
		{"角色", resp.Msg.GetAgent().GetRole()},
	})
}

func parsePermissionModeFlag(raw string) (nervv1alpha1.PermissionMode, error) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	norm = strings.TrimPrefix(norm, "permission_mode_")
	norm = strings.ReplaceAll(norm, "-", "_")
	switch norm {
	case "", "unspecified":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, nil
	case "read_only":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, nil
	case "ask":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, nil
	case "auto_workspace":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, nil
	case "full_auto":
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, nil
	default:
		return nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的 --permission-mode 取值: %q", raw),
			"支持: read_only | ask | auto_workspace | full_auto",
			"",
		)
	}
}

func normalizeHarnessName(raw string) string {
	h := strings.ToLower(strings.TrimSpace(raw))
	if h == "agy" {
		return "antigravity"
	}
	return h
}

// runRoomList 实现 `nervctl room list` -> CollabService.ListRooms。
func (a *App) runRoomList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("room list")
	bindGlobalFlags(fs, g, true)
	var projectID string
	var includeClosed bool
	fs.StringVar(&projectID, "project", "", "按 Project ID 过滤")
	fs.BoolVar(&includeClosed, "include-closed", false, "包含已关闭会议室")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Collab.ListRooms(ctx, connect.NewRequest(&nervv1.ListRoomsRequest{
		ProjectId:     projectID,
		IncludeClosed: includeClosed,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetRooms()))
	for _, rm := range resp.Msg.GetRooms() {
		rows = append(rows, []string{
			rm.GetRoomScopeRef(),
			rm.GetConfig().GetRhythm().String(),
			rm.GetState().GetPhase().String(),
			strconv.FormatBool(rm.GetClosed()),
		})
	}
	return WriteTable(a.IO.Out, []string{"ROOM_SCOPE_REF", "RHYTHM", "PHASE", "CLOSED"}, rows)
}

// runProposal 实现 `nervctl proposal list|withdraw` -> FederationService.ListProposals / WithdrawProposal。
func (a *App) runProposal(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "proposal 缺少子命令", "支持: list | withdraw", "")
	}
	if args[0] == "withdraw" {
		return a.runProposalWithdraw(ctx, g, args[1:])
	}
	if args[0] != "list" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "proposal 仅支持 list | withdraw 子命令", "用法: nervctl proposal list 或 nervctl proposal withdraw <change_id>", "")
	}
	fs := newFlagSet("proposal list")
	bindGlobalFlags(fs, g, true)
	var awaiting bool
	fs.BoolVar(&awaiting, "awaiting-my-signature", false, "仅显示待当前主体签字的提案")
	if _, err := parseFlagsInterleaved(fs, args[1:]); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Federation.ListProposals(ctx, connect.NewRequest(&nervv1.ListProposalsRequest{
		AwaitingMySignature: awaiting,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetProposals()))
	for _, p := range resp.Msg.GetProposals() {
		rows = append(rows, []string{
			p.GetChangeId(),
			p.GetResourceKind().String(),
			p.GetResourceKey(),
			p.GetState().String(),
			fmt.Sprintf("%d/%d", len(p.GetSignedBy()), len(p.GetRequiredSigners())),
		})
	}
	return WriteTable(a.IO.Out, []string{"CHANGE_ID", "KIND", "RESOURCE", "STATE", "SIGNATURES"}, rows)
}

func (a *App) runProposalWithdraw(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("proposal withdraw")
	bindGlobalFlags(fs, g, true)
	var reason string
	fs.StringVar(&reason, "reason", "", "撤回原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || strings.TrimSpace(pos[0]) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "proposal withdraw 缺少 <change_id>", "用法: nervctl proposal withdraw <change_id> [--reason <原因>]", "")
	}
	changeID := pos[0]
	opKey, err := g.NewOpKey(fmt.Sprintf("%s/federation/%s", g.Issuer, changeID))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Federation.WithdrawProposal(ctx, connect.NewRequest(&nervv1.WithdrawProposalRequest{
		OpKey:    opKey,
		ChangeId: changeID,
		Reason:   reason,
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"提案 ID", resp.Msg.GetProposal().GetChangeId()},
		{"提案状态", resp.Msg.GetProposal().GetState().String()},
	})
}

// runPeer 实现 `nervctl peer list` -> FederationAdminService.ListPeers。
func (a *App) runPeer(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 || args[0] != "list" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "peer 仅支持 list 子命令", "用法: nervctl peer list [--json]", "")
	}
	fs := newFlagSet("peer list")
	bindGlobalFlags(fs, g, true)
	if _, err := parseFlagsInterleaved(fs, args[1:]); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.FedAdmin.ListPeers(ctx, connect.NewRequest(&nervv1alpha1.ListPeersRequest{}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetPeers()))
	for _, p := range resp.Msg.GetPeers() {
		rows = append(rows, []string{
			p.GetPeerOwnerId(),
			p.GetPeerAuthorityId(),
			strconv.FormatUint(p.GetAuthEpoch(), 10),
			p.GetRevocationPhase().String(),
			p.GetMtls().GetState().String(),
		})
	}
	return WriteTable(a.IO.Out, []string{"PEER_OWNER", "AUTHORITY", "AUTH_EPOCH", "REVOCATION", "MTLS"}, rows)
}

// runOperationList 实现 `nervctl operation list` -> DiagnosticService.ListOperations。
func (a *App) runOperationList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("operation list")
	bindGlobalFlags(fs, g, true)
	var targetScope string
	var pageSize uint
	fs.StringVar(&targetScope, "target-scope", "", "按目标作用域过滤")
	fs.UintVar(&pageSize, "limit", 50, "返回条数上限")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Diagnostic.ListOperations(ctx, connect.NewRequest(&nervv1.ListOperationsRequest{
		TargetScope: targetScope,
		PageSize:    uint32(pageSize),
	}))
	if err != nil {
		return err
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetResults()))
	for _, r := range resp.Msg.GetResults() {
		rows = append(rows, []string{
			r.GetKey().GetOpId(),
			r.GetKey().GetTargetScope(),
			r.GetStatus().String(),
			r.GetReason(),
		})
	}
	return WriteTable(a.IO.Out, []string{"OP_ID", "TARGET_SCOPE", "STATUS", "REASON"}, rows)
}
