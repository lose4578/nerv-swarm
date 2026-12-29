package clitui

import (
	"context"
	"fmt"
	"net/url"
	"os/exec"
	"runtime"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const tuiActionTimeout = 10 * time.Second

// snapshotResultMsg 承载异步快照拉取结果（携带递增代次，自动丢弃过期返回）。
type snapshotResultMsg struct {
	gen  uint64
	snap BoardSnapshot
	err  error
}

// actionDoneMsg 承载写操作完成后的状态反馈与后续刷新指令。
type actionDoneMsg struct {
	ok          bool
	warn        bool
	message     string
	refresh     bool
	stopSwarmID string
	stopEpoch   uint64
}

// explainResultMsg 承载 DiagnosticService.ExplainAgent 的白盒归因输出。
type explainResultMsg struct {
	agentID   string
	agentName string
	lines     []string
	err       error
}

// pollTickMsg 触发周期性快照刷新（在流未直连或保底同步时生效）。
type pollTickMsg struct{}

// toastClearMsg 按递增 ID 清除已过期的底部 Toast 提示。
type toastClearMsg struct {
	id uint64
}

// externalSwarmMsg 供 Wave 2 外部宿主（如 herdr 事件总线）推送焦点 Swarm 切换。
type externalSwarmMsg struct {
	swarmID string
}

func cmdPollTick(interval time.Duration) tea.Cmd {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	return tea.Tick(interval, func(time.Time) tea.Msg {
		return pollTickMsg{}
	})
}

func cmdToastTimeout(id uint64, d time.Duration) tea.Cmd {
	return tea.Tick(d, func(time.Time) tea.Msg {
		return toastClearMsg{id: id}
	})
}

func cmdFetchSnapshot(
	parent context.Context,
	fetchFn func(context.Context, string) (BoardSnapshot, error),
	gen uint64,
	swarmID string,
) tea.Cmd {
	if fetchFn == nil {
		return nil
	}
	return func() tea.Msg {
		if parent == nil {
			parent = context.Background()
		}
		snap, err := fetchFn(parent, swarmID)
		return snapshotResultMsg{gen: gen, snap: snap, err: err}
	}
}

// buildWebConsoleURL 按当前选中 Swarm 与视图构造 Web Console 精准直达 URL。
func buildWebConsoleURL(baseWebURL, swarmID string, activeTab int) string {
	base := strings.TrimRight(strings.TrimSpace(baseWebURL), "/")
	if base == "" {
		return ""
	}
	switch activeTab {
	case 1:
		if strings.TrimSpace(swarmID) != "" {
			return base + "/chat/" + url.PathEscape(swarmID)
		}
		return base + "/chat"
	case 2:
		return base + "/inbox"
	case 0:
		return base + "/agents"
	default:
		return base + "/overview"
	}
}

// buildTCBConfirmURL 构造物理隔离 /tcb/confirm 唯一合规链接（严禁在 URL 中透传 short_code）。
func buildTCBConfirmURL(baseTCBURL, cardID string) string {
	base := strings.TrimRight(strings.TrimSpace(baseTCBURL), "/")
	if base == "" {
		return ""
	}
	if !strings.HasSuffix(base, "/tcb/confirm") {
		base += "/tcb/confirm"
	}
	if strings.TrimSpace(cardID) == "" {
		return base
	}
	return base + "?card_id=" + url.QueryEscape(cardID)
}

// openBrowserURL 调用当前操作系统默认浏览器打开目标 URL。
func openBrowserURL(rawURL string) error {
	target := strings.TrimSpace(rawURL)
	if target == "" {
		return fmt.Errorf("目标 URL 为空")
	}
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", target)
	case "windows":
		cmd = exec.Command("cmd", "/c", "start", "", target)
	default:
		cmd = exec.Command("xdg-open", target)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

func cmdOpenBrowser(openFn func(string) error, label, targetURL string) tea.Cmd {
	return func() tea.Msg {
		if strings.TrimSpace(targetURL) == "" {
			return actionDoneMsg{ok: false, message: label + " 地址不可用"}
		}
		if openFn == nil {
			openFn = openBrowserURL
		}
		if err := openFn(targetURL); err != nil {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("打开浏览器失败（请手动复制）: %s", targetURL),
			}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已在浏览器打开 %s: %s", label, targetURL),
		}
	}
}

func cmdFocusAgentPane(fn func(BoardAgentItem) error, ag BoardAgentItem) tea.Cmd {
	if fn == nil {
		return nil
	}
	return func() tea.Msg {
		if err := fn(ag); err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("聚焦面板失败: %v", err)}
		}
		return actionDoneMsg{ok: true, message: fmt.Sprintf("已聚焦 Agent %s 面板", ag.Name)}
	}
}

// cmdDecideInboxCard 对允许直批的卡片调用 InboxService.GetCard + DecideCard（严禁绕过高敏/在场验签卡）。
func cmdDecideInboxCard(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	card BoardInboxCard,
	approve bool,
	remark string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Inbox == nil {
			return actionDoneMsg{ok: false, message: "未连接到 InboxService"}
		}
		if card.RequiresTCB {
			return actionDoneMsg{ok: false, message: "该卡片需独立 TCB/设备验签，TUI 禁止绕过签字"}
		}
		cardID := strings.TrimSpace(card.CardID)
		if cardID == "" {
			return actionDoneMsg{ok: false, message: "该条阻塞项无关联审批卡 ID，请使用 e 查看归因"}
		}

		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		getResp, err := clients.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{
			CardId: cardID,
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("拉取审批卡失败: %v", err)}
		}
		liveCard := getResp.Msg.GetCard()
		if liveCard == nil {
			return actionDoneMsg{ok: false, message: "服务端返回空卡片"}
		}
		// 服务端实时复核：严禁绕过高敏/在场验签/多签卡
		if cardRequiresTCB(liveCard) {
			return actionDoneMsg{ok: false, message: "安全拦截：该卡片要求 TCB 在场验签，请按 o 打开 /tcb/confirm 或用 nervctl device sign"}
		}

		optionID, needSovereign := resolveSafeCardOption(liveCard.GetOptions(), approve)
		if needSovereign {
			return actionDoneMsg{ok: false, message: "所选授权选项要求主权在场签字，请前往 /tcb/confirm 确认"}
		}

		opKey, err := g.NewOpKey("card:" + liveCard.GetCardId())
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}

		sessionToken := "tui-session"
		if trimmed := sanitizeSingleLine(strings.TrimSpace(remark)); trimmed != "" {
			sessionToken = "tui:" + truncateDisplayWidth(trimmed, 48)
		}

		decideResp, err := clients.Inbox.DecideCard(ctx, connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            opKey,
			CardId:           liveCard.GetCardId(),
			ExpectedCardRev:  liveCard.GetCardRev(),
			ActionDigest:     liveCard.GetActionDigest(),
			DecisionOptionId: optionID,
			PresenceProof: &nervv1.PresenceProof{
				Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
				ChallengeNonce: liveCard.GetNonce(),
				ActionDigest:   liveCard.GetActionDigest(),
				SessionTokenId: sessionToken,
				SignedAt:       timestamppb.Now(),
			},
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("审批提交失败: %v", err)}
		}
		if cliErr := CheckOpResult(decideResp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		verb := "已批准"
		if !approve {
			verb = "已拒绝"
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("%s %s (%s -> %s)", verb, firstNonEmpty(card.ShortCode, cardID), optionID, decideResp.Msg.GetCardState().String()),
			refresh: true,
		}
	}
}

func resolveSafeCardOption(opts []*nervv1.PermissionOption, approve bool) (string, bool) {
	if len(opts) == 0 {
		if approve {
			return "approve", false
		}
		return "deny", false
	}
	isDeny := func(o *nervv1.PermissionOption) bool {
		if o.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
			return true
		}
		lower := strings.ToLower(strings.TrimSpace(o.GetOptionId()))
		return lower == "deny" || lower == "reject" || lower == "reject_once" || lower == "cancel"
	}
	if !approve {
		for _, o := range opts {
			if isDeny(o) {
				return o.GetOptionId(), false
			}
		}
		return "deny", false
	}
	// 优先选择非持久授权（非主权签字）的批准项
	for _, o := range opts {
		if !isDeny(o) && !o.GetRequiresSovereignSignoff() {
			return o.GetOptionId(), false
		}
	}
	for _, o := range opts {
		if !isDeny(o) {
			return o.GetOptionId(), o.GetRequiresSovereignSignoff()
		}
	}
	return "approve", false
}

// cmdAnswerQuestionCard 对 BLOCKED_KIND_QUESTION 提问卡调用 InboxService.AnswerQuestion。
func cmdAnswerQuestionCard(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	card BoardInboxCard,
	answerText string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Inbox == nil {
			return actionDoneMsg{ok: false, message: "未连接到 InboxService"}
		}
		cardID := strings.TrimSpace(card.CardID)
		answer := strings.TrimSpace(answerText)
		if cardID == "" || answer == "" {
			return actionDoneMsg{ok: false, message: "提问卡 ID 或回答内容不能为空"}
		}

		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		rev := card.CardRev
		if rev == 0 {
			getResp, err := clients.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
			if err != nil {
				return actionDoneMsg{ok: false, message: fmt.Sprintf("读取提问卡版本失败: %v", err)}
			}
			rev = getResp.Msg.GetCard().GetCardRev()
		}
		opKey, err := g.NewOpKey(fmt.Sprintf("%s/inbox/%s", g.Issuer, cardID))
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		resp, err := clients.Inbox.AnswerQuestion(ctx, connect.NewRequest(&nervv1.AnswerQuestionRequest{
			OpKey:           opKey,
			CardId:          cardID,
			ExpectedCardRev: rev,
			AnswerText:      answer,
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("提交提问回复失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已回答提问 %s (%s)", firstNonEmpty(card.ShortCode, cardID), resp.Msg.GetCardState().String()),
			refresh: true,
		}
	}
}

// cmdPostMessage 调用 CollabService.PostMessage 向当前 Swarm 发板消息（服务端定序自动解析 @member）。
func cmdPostMessage(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	scopeRef, channel, body string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Collab == nil {
			return actionDoneMsg{ok: false, message: "未连接到 CollabService"}
		}
		text := strings.TrimSpace(body)
		if text == "" {
			return actionDoneMsg{ok: false, message: "消息正文不能为空"}
		}
		ch := strings.TrimSpace(channel)
		if ch == "" {
			ch = "general"
		}
		opKey, err := g.NewOpKey(scopeRef)
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Collab.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey:    opKey,
			ScopeRef: scopeRef,
			Channel:  ch,
			Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:     text,
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("发消息失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		seq := resp.Msg.GetMessage().GetRef().GetSeq()
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已发送消息 #%d [%s]", seq, ch),
			refresh: true,
		}
	}
}

// cmdSpawnAgent 调用 AgentLifecycleService.StartAgent 拉起新 Worker（留空项走服务端默认继承）。
func cmdSpawnAgent(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	swarmID, workDir, name, harness, role, model, nodeID, initialTask string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.AgentLifecycle == nil {
			return actionDoneMsg{ok: false, message: "未连接到 AgentLifecycleService"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "请先选择一个 Swarm"}
		}
		r := strings.TrimSpace(role)
		if r == "" {
			r = "worker"
		}
		opKey, err := g.NewOpKey(fmt.Sprintf("%s/swarm/%s", g.Issuer, sid))
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.AgentLifecycle.StartAgent(ctx, connect.NewRequest(&nervv1alpha1.StartAgentRequest{
			OpKey:           opKey,
			SwarmId:         sid,
			NodeId:          strings.TrimSpace(nodeID),
			Harness:         normalizeHarnessName(harness),
			Model:           strings.TrimSpace(model),
			Role:            r,
			Name:            strings.TrimSpace(name),
			ProfileName:     "local",
			InitialTaskBody: strings.TrimSpace(initialTask),
			WorkDir:         strings.TrimSpace(workDir),
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("拉起 Agent 失败: %v", err)}
		}
		if resp.Msg.GetPendingCardId() != "" {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("拉起需主权签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
				refresh: true,
			}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		ag := resp.Msg.GetAgent()
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已拉起 %s (%s)", firstNonEmpty(ag.GetName(), ag.GetAgentId(), name, r), ag.GetAgentId()),
			refresh: true,
		}
	}
}

// cmdSteerAgent 调用 SwarmService.ControlAgent(STEER) 向目标 Agent 下发引导文本。
func cmdSteerAgent(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	ag BoardAgentItem,
	body string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{ok: false, message: "未连接到 SwarmService"}
		}
		text := strings.TrimSpace(body)
		if text == "" {
			return actionDoneMsg{ok: false, message: "引导内容不能为空"}
		}
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER, text, "tui-steer", "已发送引导")
	}
}

// cmdCancelTurn 调用 SwarmService.CancelTurn 取消 Agent 当前在途回合。
func cmdCancelTurn(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	ag BoardAgentItem,
	reason string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{ok: false, message: "未连接到 SwarmService"}
		}
		opKey, err := g.NewOpKey("agent:" + ag.AgentID)
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Swarm.CancelTurn(ctx, connect.NewRequest(&nervv1.CancelTurnRequest{
			OpKey:   opKey,
			AgentId: ag.AgentID,
			Reason:  strings.TrimSpace(reason),
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("取消当前轮失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已取消 %s 当前轮 (%s)", ag.Name, resp.Msg.GetResult().GetStatus().String()),
			refresh: true,
		}
	}
}

// cmdKillAgent 调用 SwarmService.ControlAgent(KILL) 不可逆终止目标 Agent。
func cmdKillAgent(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	ag BoardAgentItem,
	reason string,
) tea.Cmd {
	return func() tea.Msg {
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL, "", firstNonEmpty(strings.TrimSpace(reason), "tui-kill"), "已终止 Agent")
	}
}

// cmdRespawnAgent 调用 SwarmService.ControlAgent(RESPAWN_FROM_HANDOFF) 重拉目标 Agent。
func cmdRespawnAgent(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	ag BoardAgentItem,
	reason string,
) tea.Cmd {
	return func() tea.Msg {
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF, "", firstNonEmpty(strings.TrimSpace(reason), "tui-respawn"), "已触发重拉")
	}
}

func execControlAgent(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	ag BoardAgentItem,
	action nervv1.AgentControlAction,
	steerBody, reason, okPrefix string,
) tea.Msg {
	if clients == nil || clients.Swarm == nil {
		return actionDoneMsg{ok: false, message: "未连接到 SwarmService"}
	}
	opKey, err := g.NewOpKey("agent:" + ag.AgentID)
	if err != nil {
		return actionDoneMsg{ok: false, message: err.Error()}
	}
	ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
	defer cancel()

	resp, err := clients.Swarm.ControlAgent(ctx, connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:     opKey,
		AgentId:   ag.AgentID,
		Action:    action,
		SteerBody: steerBody,
		Reason:    reason,
	}))
	if err != nil {
		return actionDoneMsg{ok: false, message: fmt.Sprintf("%s 失败: %v", okPrefix, err)}
	}
	if resp.Msg.GetPendingCardId() != "" {
		return actionDoneMsg{
			ok:      false,
			warn:    true,
			message: fmt.Sprintf("该控制动作需主权签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
			refresh: true,
		}
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return actionDoneMsg{ok: false, message: cliErr.Message}
	}
	return actionDoneMsg{
		ok:      true,
		message: fmt.Sprintf("%s: %s (%s)", okPrefix, ag.Name, resp.Msg.GetResult().GetStatus().String()),
		refresh: true,
	}
}

// cmdExplainAgent 调用 DiagnosticService.ExplainAgent 获取完整白盒归因证据链。
func cmdExplainAgent(parent context.Context, clients *Clients, ag BoardAgentItem) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Diagnostic == nil {
			return explainResultMsg{agentID: ag.AgentID, agentName: ag.Name, err: fmt.Errorf("未连接到 DiagnosticService")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Diagnostic.ExplainAgent(ctx, connect.NewRequest(&nervv1.ExplainAgentRequest{
			AgentId: ag.AgentID,
		}))
		if err != nil {
			return explainResultMsg{agentID: ag.AgentID, agentName: ag.Name, err: err}
		}
		exp := resp.Msg.GetExplanation()
		if exp == nil {
			return explainResultMsg{agentID: ag.AgentID, agentName: ag.Name, err: fmt.Errorf("服务端未返回归因数据")}
		}

		lines := []string{
			fmt.Sprintf("Agent ID      : %s", firstNonEmpty(exp.GetAgentId(), ag.AgentID)),
			fmt.Sprintf("Swarm ID      : %s", firstNonEmpty(exp.GetSwarmId(), ag.SwarmID)),
			fmt.Sprintf("Node/Instance : %s / %s (run_epoch=%d, stop_epoch=%d)",
				firstNonEmpty(exp.GetNodeId(), "-"),
				firstNonEmpty(exp.GetInstanceId(), "-"),
				exp.GetRunEpoch(),
				exp.GetStopEpoch(),
			),
			fmt.Sprintf("运行态 / 角色 : %s / %s (ownership=%s)",
				exp.GetRuntimeState().String(),
				firstNonEmpty(exp.GetRole(), ag.Role, "-"),
				exp.GetOwnership().String(),
			),
			fmt.Sprintf("双谓词状态    : turn_open=%v  quiesce=%s  wait_gen=%d",
				exp.GetTurnOpen(),
				exp.GetQuiesceState().String(),
				exp.GetWaitGeneration(),
			),
			fmt.Sprintf("阻塞分类      : %s", shortEnumName(exp.GetBlockedKind().String(), "BLOCKED_KIND_")),
			fmt.Sprintf("阻塞原因      : %s", firstNonEmpty(exp.GetBlockedReason(), "无")),
			fmt.Sprintf("草稿避让      : active=%v  remaining_ms=%d", exp.GetDraftWaitActive(), exp.GetDraftWaitRemainingMs()),
			fmt.Sprintf("信任等级/基线 : %s / prompt=%s rev=%d", exp.GetTrustTier().String(), exp.GetPromptMode().String(), exp.GetBaselineRev()),
			fmt.Sprintf("MCP 端点      : %s", firstNonEmpty(exp.GetMcpEndpointPath(), "-")),
		}
		if len(exp.GetPendingCardIds()) > 0 {
			lines = append(lines, fmt.Sprintf("待签卡片      : %s", strings.Join(exp.GetPendingCardIds(), ", ")))
		}
		if len(exp.GetMatchedPolicyRules()) > 0 {
			lines = append(lines, fmt.Sprintf("命中策略规则  : %s", strings.Join(exp.GetMatchedPolicyRules(), ", ")))
		}
		if exp.GetRemainingWindowWakeups() > 0 {
			lines = append(lines, fmt.Sprintf("窗口剩余唤醒  : %d", exp.GetRemainingWindowWakeups()))
		}
		if exp.GetToolsListSha256() != "" {
			lines = append(lines, fmt.Sprintf("Tools SHA256  : %s", exp.GetToolsListSha256()))
		}
		if exp.GetLastTurnCloseReason() != 0 {
			lines = append(lines, fmt.Sprintf("上轮关闭原因  : %s", exp.GetLastTurnCloseReason().String()))
		}
		return explainResultMsg{
			agentID:   ag.AgentID,
			agentName: ag.Name,
			lines:     lines,
		}
	}
}

// cmdEmergencyStop 调用 SwarmService.EmergencyStop 对当前 Swarm 触发急停。
func cmdEmergencyStop(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	swarmID, reason string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{ok: false, message: "未连接到 SwarmService"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "当前未选中 Swarm"}
		}
		opKey, err := g.NewOpKey("stop::" + sid + ":")
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Swarm.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{
			OpKey:   opKey,
			SwarmId: sid,
			Reason:  firstNonEmpty(strings.TrimSpace(reason), "tui-emergency-stop"),
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("急停失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		epoch := resp.Msg.GetStopEpoch()
		return actionDoneMsg{
			ok:          true,
			warn:        true,
			message:     fmt.Sprintf("已急停 Swarm %s (phase=%s, stop_epoch=%d)", sid, resp.Msg.GetOverallPhase().String(), epoch),
			refresh:     true,
			stopSwarmID: sid,
			stopEpoch:   epoch,
		}
	}
}

// cmdResumeAfterStop 调用 SwarmService.ResumeAfterStop 显式解除当前 Swarm 的急停锁。
func cmdResumeAfterStop(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	swarmID string,
	expectedEpoch uint64,
	reason string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{ok: false, message: "未连接到 SwarmService"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "当前未选中 Swarm"}
		}
		opKey, err := g.NewOpKey("resume::" + sid + ":")
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Swarm.ResumeAfterStop(ctx, connect.NewRequest(&nervv1.ResumeAfterStopRequest{
			OpKey:             opKey,
			SwarmId:           sid,
			ExpectedStopEpoch: expectedEpoch,
			Reason:            firstNonEmpty(strings.TrimSpace(reason), "tui-resume"),
		}))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("解除急停锁失败: %v", err)}
		}
		if resp.Msg.GetPendingCardId() != "" {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("解除急停锁需主权签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
				refresh: true,
			}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已解除 Swarm %s 停止锁 (phase=%s)", sid, resp.Msg.GetOverallPhase().String()),
			refresh: true,
		}
	}
}

func parentOrBg(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}
