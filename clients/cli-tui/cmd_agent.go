package clitui

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// runAgent 派发卡住处置四件套：explain / cancel / steer / kill / respawn。
func (a *App) runAgent(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent 缺少子命令", "支持: explain | cancel | steer | kill | respawn", "")
	}
	switch args[0] {
	case "list":
		return a.runAgentList(ctx, g, args[1:])
	case "spawn":
		return a.runAgentSpawn(ctx, g, args[1:])
	case "explain":
		return a.runAgentExplain(ctx, g, args[1:])
	case "cancel":
		return a.runAgentCancel(ctx, g, args[1:])
	case "steer":
		return a.runAgentSteer(ctx, g, args[1:])
	case "kill":
		return a.runAgentKill(ctx, g, args[1:])
	case "respawn":
		return a.runAgentRespawn(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 agent 子命令: %s", args[0]), "支持: explain | cancel | steer | kill | respawn", "")
	}
}

func (a *App) runAgentExplain(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent explain")
	bindGlobalFlags(fs, g, true)
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent explain 缺少 <agent_id>", "用法: nervctl agent explain <id> [--json]", "")
	}
	agentID := pos[0]

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Diagnostic.ExplainAgent(ctx, connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: agentID,
	}))
	if err != nil {
		return ErrorFromRPC(err, agentID)
	}
	exp := resp.Msg.GetExplanation()
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, exp)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Agent ID", exp.GetAgentId()},
		{"Swarm ID", exp.GetSwarmId()},
		{"Node / Instance", fmt.Sprintf("%s / %s (epoch=%d)", exp.GetNodeId(), exp.GetInstanceId(), exp.GetRunEpoch())},
		{"所有权", exp.GetOwnership().String()},
		{"运行态", exp.GetRuntimeState().String()},
		{"双谓词", fmt.Sprintf("turn_open=%v quiesce=%s", exp.GetTurnOpen(), exp.GetQuiesceState())},
		{"阻塞分类/原因", fmt.Sprintf("%s / %s", exp.GetBlockedKind(), exp.GetBlockedReason())},
		{"Draft Wait", fmt.Sprintf("active=%v remaining_ms=%d", exp.GetDraftWaitActive(), exp.GetDraftWaitRemainingMs())},
		{"MCP 端点", exp.GetMcpEndpointPath()},
		{"待签卡片", strings.Join(exp.GetPendingCardIds(), ",")},
	})
}

func (a *App) runAgentCancel(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent cancel")
	bindGlobalFlags(fs, g, true)
	var turnID, reason string
	fs.StringVar(&turnID, "turn-id", "", "要取消的在途回合 ID")
	fs.StringVar(&reason, "reason", "", "取消原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent cancel 缺少 <agent_id>", "用法: nervctl agent cancel <id> [--turn-id T]", "")
	}
	agentID := pos[0]

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("agent:" + agentID)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.CancelTurn(ctx, connect.NewRequest(&nervv1.CancelTurnRequest{
		OpKey:   opKey,
		AgentId: agentID,
		TurnId:  turnID,
		Reason:  reason,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"动作", "cancel_turn"},
		{"Agent ID", agentID},
		{"状态", resp.Msg.GetResult().GetStatus().String()},
	})
}

func (a *App) runAgentSteer(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent steer")
	bindGlobalFlags(fs, g, true)
	var body, reason string
	fs.StringVar(&body, "body", "", "纠偏指令正文")
	fs.StringVar(&reason, "reason", "", "纠偏原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent steer 缺少 <agent_id>", "用法: nervctl agent steer <id> --body <内容>", "")
	}
	agentID := pos[0]
	if body == "" && len(pos) > 1 {
		body = strings.Join(pos[1:], " ")
	}
	if body == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent steer 缺少纠偏内容", "请通过 --body 或位置参数提供纠偏正文", "")
	}
	return a.controlAgent(ctx, g, agentID, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER, body, nil, reason)
}

func (a *App) runAgentKill(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent kill")
	bindGlobalFlags(fs, g, true)
	var reason string
	fs.StringVar(&reason, "reason", "", "终止原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent kill 缺少 <agent_id>", "用法: nervctl agent kill <id>", "")
	}
	return a.controlAgent(ctx, g, pos[0], nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL, "", nil, reason)
}

func (a *App) runAgentRespawn(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("agent respawn")
	bindGlobalFlags(fs, g, true)
	var handoffFile, reason string
	fs.StringVar(&handoffFile, "from-handoff", "", "handoff.json 文件路径")
	fs.StringVar(&reason, "reason", "", "拉起原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent respawn 缺少 <agent_id>", "用法: nervctl agent respawn <id> --from-handoff <file>", "")
	}
	if handoffFile == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "agent respawn 必须指定 --from-handoff <file>", "请提供合法的 handoff.json 文件路径", "")
	}
	handoff, err := loadHandoffFile(handoffFile)
	if err != nil {
		return err
	}
	return a.controlAgent(ctx, g, pos[0], nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF, "", handoff, reason)
}

func (a *App) controlAgent(ctx context.Context, g *GlobalConfig, agentID string, action nervv1.AgentControlAction, steerBody string, handoff *nervv1.HandoffSnapshot, reason string) error {
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("agent:" + agentID)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.ControlAgent(ctx, connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:     opKey,
		AgentId:   agentID,
		Action:    action,
		SteerBody: steerBody,
		Handoff:   handoff,
		Reason:    reason,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if resp.Msg.GetPendingCardId() != "" {
		return NewCLIError(ExitSovereignSignoffRequired, "sovereign_signoff_required", "该控制动作需要主权在场签字", "请在独立可信端确认卡片", resp.Msg.GetPendingCardId())
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	ag := resp.Msg.GetAgent()
	return WriteKV(a.IO.Out, [][2]string{
		{"动作", action.String()},
		{"Agent ID", agentID},
		{"当前运行态", ag.GetRuntimeState().String()},
		{"结果", resp.Msg.GetResult().GetStatus().String()},
	})
}

func loadHandoffFile(path string) (*nervv1.HandoffSnapshot, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("读取 handoff 文件失败: %v", err), "请检查文件路径与权限", "")
	}
	snap := &nervv1.HandoffSnapshot{}
	if err := protojson.Unmarshal(b, snap); err != nil {
		return nil, NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("解析 handoff JSON 失败: %v", err), "请确认文件符合 nerv.v1.HandoffSnapshot 规范", "")
	}
	return snap, nil
}

// runPromote 实现 `nervctl promote`：默认 adopt=false 走 ForkFromHandoff + Link，诚实汇报 original_session_linked；
// 仅显式提供 --adopt 与 --endpoint/--adopt-endpoint 时才置 adopt=true。
func (a *App) runPromote(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("promote")
	// promote 自身可接收 --endpoint 作为 --adopt 的纳管目标端点，不覆写前置全局网关端点
	bindGlobalFlags(fs, g, false)
	var project, profile, handoffFile, subEndpoint, adoptEndpoint string
	var adopt, noDefaultPrompt bool
	fs.StringVar(&project, "project", "default", "目标 Project ID")
	fs.StringVar(&profile, "profile", "local", "Owner Profile 名称")
	fs.StringVar(&handoffFile, "handoff", "", "可选 handoff.json 文件路径")
	fs.BoolVar(&adopt, "adopt", false, "显式纳管既有独立多客户端服务端（默认 false，走 ForkFromHandoff + Link）")
	fs.StringVar(&subEndpoint, "endpoint", "", "与 --adopt 联用时指定纳管端点；未设 --adopt 时覆写网关端点")
	fs.StringVar(&adoptEndpoint, "adopt-endpoint", "", "与 --adopt 联用的纳管目标端点")
	fs.BoolVar(&noDefaultPrompt, "no-default-prompt", false, "禁用内置默认角色卡")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	targetAdoptEP := adoptEndpoint
	if adopt {
		if targetAdoptEP == "" {
			targetAdoptEP = subEndpoint
		}
		if targetAdoptEP == "" {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", "使用 --adopt 必须显式指定 --endpoint 或 --adopt-endpoint", "默认升格无需 --adopt，直接走 ForkFromHandoff + Link", "")
		}
	} else if subEndpoint != "" {
		g.Endpoint = subEndpoint
		g.endpointExplicit = true
		g.applyCredentialDefaults()
	}

	var handoff *nervv1.HandoffSnapshot
	if handoffFile != "" {
		var err error
		handoff, err = loadHandoffFile(handoffFile)
		if err != nil {
			return err
		}
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("project:" + project)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.PromoteSession(ctx, connect.NewRequest(&nervv1.PromoteSessionRequest{
		OpKey:           opKey,
		ProjectId:       project,
		ProfileName:     profile,
		Handoff:         handoff,
		Adopt:           adopt,
		AdoptEndpoint:   targetAdoptEP,
		NoDefaultPrompt: noDefaultPrompt,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if resp.Msg.GetPendingCardId() != "" {
		return NewCLIError(ExitSovereignSignoffRequired, "sovereign_signoff_required", "就地升格需要主权物理签字确认", "请在独立可信端确认卡片", resp.Msg.GetPendingCardId())
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	type promoteOutput struct {
		SwarmID               string `json:"swarm_id"`
		CoordinatorID         string `json:"coordinator_id"`
		Adopt                 bool   `json:"adopt"`
		OriginalSessionLinked bool   `json:"original_session_linked"`
		LinkNote              string `json:"link_note,omitempty"`
	}
	out := promoteOutput{
		SwarmID:               resp.Msg.GetSwarm().GetSwarmId(),
		CoordinatorID:         resp.Msg.GetCoordinator().GetAgentId(),
		Adopt:                 adopt,
		OriginalSessionLinked: resp.Msg.GetOriginalSessionLinked(),
		LinkNote:              resp.Msg.GetLinkNote(),
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Swarm ID", out.SwarmID},
		{"Coordinator", out.CoordinatorID},
		{"纳管模式(adopt)", strconv.FormatBool(out.Adopt)},
		{"原会话已挂桥(original_session_linked)", strconv.FormatBool(out.OriginalSessionLinked)},
		{"挂桥说明", out.LinkNote},
	})
}

// runOperation 实现 `nervctl operation get|list` -> DiagnosticService.LookupOperation / ListOperations。
func (a *App) runOperation(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "operation 缺少子命令", "支持: get | list", "")
	}
	if args[0] == "list" {
		return a.runOperationList(ctx, g, args[1:])
	}
	if args[0] != "get" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "operation 仅支持 get | list 子命令", "用法: nervctl operation get <op_id> 或 nervctl operation list", "")
	}
	fs := newFlagSet("operation get")
	bindGlobalFlags(fs, g, true)
	var targetScope string
	fs.StringVar(&targetScope, "target-scope", "", "操作目标作用域")
	pos, err := parseFlagsInterleaved(fs, args[1:])
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "operation get 缺少 <op_id>", "可传 op_id 配合 --target-scope，或直接传 issuer/subject/target_scope/op_id", "")
	}

	opKey := &nervv1.OpKey{
		Issuer:      g.Issuer,
		SubjectId:   g.Subject,
		TargetScope: targetScope,
		OpId:        pos[0],
	}
	// 支持直接粘贴四段式 action_ref（issuer/subject/target_scope/op_id）
	if targetScope == "" && strings.Count(pos[0], "/") >= 3 {
		parts := strings.Split(pos[0], "/")
		opKey.Issuer = parts[0]
		opKey.SubjectId = parts[1]
		opKey.OpId = parts[len(parts)-1]
		opKey.TargetScope = strings.Join(parts[2:len(parts)-1], "/")
	}
	if opKey.TargetScope == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "缺少 --target-scope", "请指定 --target-scope 或传入完整四元组引用", "")
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Diagnostic.LookupOperation(ctx, connect.NewRequest(&nervv1.LookupOperationRequest{
		Key: opKey,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	res := resp.Msg.GetResult()
	return WriteKV(a.IO.Out, [][2]string{
		{"OpKey", FormatOpKey(res.GetKey())},
		{"状态", res.GetStatus().String()},
		{"错误码", res.GetErrorCode().String()},
		{"说明", res.GetReason()},
		{"证据级别", res.GetReceipt().GetEvidenceLevel().String()},
	})
}

// runStop 实现 `nervctl stop` -> SwarmService.EmergencyStop。
func (a *App) runStop(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("stop")
	bindGlobalFlags(fs, g, true)
	var nodeID, swarmID, agentID, reason string
	fs.StringVar(&nodeID, "node", "", "目标 Node ID")
	fs.StringVar(&swarmID, "swarm", "", "目标 Swarm ID")
	fs.StringVar(&agentID, "agent", "", "目标 Agent ID")
	fs.StringVar(&reason, "reason", "", "急停原因")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if nodeID == "" && swarmID == "" && agentID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "stop 必须至少指定 --node、--swarm 或 --agent 之一", "示例: nervctl stop --swarm sw-1", "")
	}
	targetScope := "stop:" + strings.Join([]string{nodeID, swarmID, agentID}, ":")

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey(targetScope)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   opKey,
		NodeId:  nodeID,
		SwarmId: swarmID,
		AgentId: agentID,
		Reason:  reason,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"总体阶段", resp.Msg.GetOverallPhase().String()},
		{"Stop Epoch", strconv.FormatUint(resp.Msg.GetStopEpoch(), 10)},
		{"目标数量", strconv.Itoa(len(resp.Msg.GetTargets()))},
	})
}

// runNotify 实现 `nervctl notify self` -> SwarmService.NotifySelf。
func (a *App) runNotify(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 || args[0] != "self" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "notify 仅支持 self 子命令", "用法: nervctl notify self [--instance I] [--run-epoch E] [--note N]", "")
	}
	fs := newFlagSet("notify self")
	bindGlobalFlags(fs, g, true)
	var instanceID, note string
	var runEpoch uint64
	fs.StringVar(&instanceID, "instance", os.Getenv("NERV_INSTANCE_ID"), "实例 ID")
	fs.Uint64Var(&runEpoch, "run-epoch", 1, "实例运行代次")
	fs.StringVar(&note, "note", "", "通知附言")

	if _, err := parseFlagsInterleaved(fs, args[1:]); err != nil {
		return err
	}
	if instanceID == "" {
		instanceID = g.Subject
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("instance:" + instanceID)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.NotifySelf(ctx, connect.NewRequest(&nervv1.NotifySelfRequest{
		OpKey:      opKey,
		InstanceId: instanceID,
		RunEpoch:   runEpoch,
		Note:       note,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"实例", instanceID},
		{"运行代次", strconv.FormatUint(runEpoch, 10)},
		{"状态", resp.Msg.GetResult().GetStatus().String()},
	})
}
