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

	// 写入成功后，新快照到达时在 selectList 中选中 selectKey 对应条目，或切换到 openKey 对应的树行。
	selectList listID
	selectKey  string
	openKey    string
}

// explainResultMsg 承载 DiagnosticService.ExplainAgent 的归因输出：先给结论，再列证据。
type explainResultMsg struct {
	agentID string
	verdict string
	reason  string
	kvs     []kvPair
	err     error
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

// webPage 是网页控制台中与界面各处对应的页面。
type webPage int

const (
	webOverview webPage = iota
	webAgents
	webChat
	webInbox
	webMap
	webRooms
	webForum
)

// buildWebConsoleURL 按当前页面与蜂群构造网页控制台的精准直达地址。
func buildWebConsoleURL(baseWebURL, swarmID string, page webPage) string {
	base := strings.TrimRight(strings.TrimSpace(baseWebURL), "/")
	if base == "" {
		return ""
	}
	path := [...]string{webOverview: "/overview", webAgents: "/agents", webChat: "/chat", webInbox: "/inbox", webMap: "/map", webRooms: "/rooms", webForum: "/forums"}[page]
	if swarmID != "" && (page == webChat || page == webMap) {
		path += "/" + url.PathEscape(swarmID)
	}
	return base + path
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
			return actionDoneMsg{ok: false, message: label + "的地址不可用"}
		}
		if openFn == nil {
			openFn = openBrowserURL
		}
		if err := openFn(targetURL); err != nil {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("没能打开浏览器，请手动复制地址: %s", targetURL),
			}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已在浏览器打开%s: %s", label, targetURL),
		}
	}
}

func cmdFocusAgentPane(fn func(BoardAgentItem) error, ag BoardAgentItem) tea.Cmd {
	if fn == nil {
		return nil
	}
	return func() tea.Msg {
		if err := fn(ag); err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("跳转终端失败: %v", err)}
		}
		return actionDoneMsg{ok: true, message: fmt.Sprintf("已跳转到 %s 所在的终端", ag.Name)}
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		if cardNeedsBrowser(card) {
			return actionDoneMsg{ok: false, message: "这张卡必须到浏览器签字，终端里不能处理"}
		}
		cardID := strings.TrimSpace(card.CardID)
		if cardID == "" {
			return actionDoneMsg{ok: false, message: "这是一条提醒，没有需要签字的内容"}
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
			return actionDoneMsg{ok: false, message: "安全拦截：这张卡必须到浏览器签字，请按 o 打开签字页，或使用 nervctl device sign"}
		}

		optionID, needSovereign := resolveSafeCardOption(liveCard.GetOptions(), approve)
		if needSovereign {
			return actionDoneMsg{ok: false, message: "批准这张卡需要到浏览器签字，请按 o 打开签字页"}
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
		verb := "已同意"
		if !approve {
			verb = "已拒绝"
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("%s %s（选项 %s，卡片%s）", verb, firstNonEmpty(card.ShortCode, cardID), optionID, cardStateLabel(decideResp.Msg.GetCardState())),
			refresh: true,
		}
	}
}

// cardNeedsBrowser 判断审批卡是否必须离开终端签字：独立可信端隔离卡，
// 以及全部批准选项都要求主权签字的卡。终端对这类卡只给出指引，不提供任何直接决定的入口。
func cardNeedsBrowser(c BoardInboxCard) bool {
	if c.Kind == "QUESTION" {
		return false // 提问走自由文本回答通道，不涉及授权
	}
	if c.RequiresTCB {
		return true
	}
	signoff, direct := false, false
	for _, o := range c.Options {
		switch {
		case o.Scope == "DENY":
		case o.RequiresSovereignSignoff:
			signoff = true
		default:
			direct = true
		}
	}
	return signoff && !direct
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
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
			return actionDoneMsg{ok: false, message: fmt.Sprintf("提交回答失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已回答 %s（卡片%s）", firstNonEmpty(card.ShortCode, cardID), cardStateLabel(resp.Msg.GetCardState())),
			refresh: true,
		}
	}
}

// cmdPostMessage 向当前 Swarm 发板消息（服务端定序自动解析正文 @member 并唤醒）。
func cmdPostMessage(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	scopeRef, channel, body string,
) tea.Cmd {
	ch := channelName(channel)
	return cmdPost(parent, clients, g, &nervv1.PostMessageRequest{
		ScopeRef: scopeRef,
		Channel:  ch,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     body,
	}, func(seq uint64) string { return fmt.Sprintf("已发送消息 #%d", seq) })
}

// cmdPost 是板面与会议室共用的 CollabService.PostMessage 提交通道。
func cmdPost(
	parent context.Context,
	clients *Clients,
	g GlobalConfig,
	req *nervv1.PostMessageRequest,
	doneText func(seq uint64) string,
) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Collab == nil {
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		opKey, err := g.NewOpKey(req.GetScopeRef())
		if err != nil {
			return actionDoneMsg{ok: false, message: err.Error()}
		}
		req.OpKey = opKey
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Collab.PostMessage(ctx, connect.NewRequest(req))
		if err != nil {
			return actionDoneMsg{ok: false, message: fmt.Sprintf("发消息失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{ok: true, refresh: true, message: doneText(resp.Msg.GetMessage().GetRef().GetSeq())}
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "请先选择一个蜂群"}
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
			return actionDoneMsg{ok: false, message: fmt.Sprintf("添加成员失败: %v", err)}
		}
		if resp.Msg.GetPendingCardId() != "" {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("添加成员需要签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
				refresh: true,
			}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		ag := resp.Msg.GetAgent()
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已添加成员 %s（%s）", firstNonEmpty(ag.GetName(), ag.GetAgentId(), name, r), ag.GetAgentId()),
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		text := strings.TrimSpace(body)
		if text == "" {
			return actionDoneMsg{ok: false, message: "指令内容不能为空"}
		}
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER, text, "tui-steer", "已发送指令")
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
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
			return actionDoneMsg{ok: false, message: fmt.Sprintf("停本轮失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已停掉 %s 的本轮工作", ag.Name),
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
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL, "", firstNonEmpty(strings.TrimSpace(reason), "tui-kill"), "已终止成员")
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
		return execControlAgent(parent, clients, g, ag, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF, "", firstNonEmpty(strings.TrimSpace(reason), "tui-respawn"), "已重启成员")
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
		return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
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
			message: fmt.Sprintf("这个操作需要签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
			refresh: true,
		}
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return actionDoneMsg{ok: false, message: cliErr.Message}
	}
	return actionDoneMsg{
		ok:      true,
		message: okPrefix + " " + ag.Name,
		refresh: true,
	}
}

// cmdExplainAgent 调用 DiagnosticService.ExplainAgent 获取完整白盒归因证据链。
func cmdExplainAgent(parent context.Context, clients *Clients, ag BoardAgentItem) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Diagnostic == nil {
			return explainResultMsg{agentID: ag.AgentID, err: fmt.Errorf("未连接到 NERV 服务端")}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()

		resp, err := clients.Diagnostic.ExplainAgent(ctx, connect.NewRequest(&nervv1.ExplainAgentRequest{
			AgentId: ag.AgentID,
		}))
		if err != nil {
			return explainResultMsg{agentID: ag.AgentID, err: err}
		}
		exp := resp.Msg.GetExplanation()
		if exp == nil {
			return explainResultMsg{agentID: ag.AgentID, err: fmt.Errorf("服务端没有返回分析结果")}
		}
		return explainResultMsg{agentID: ag.AgentID, verdict: explanationVerdict(exp), reason: exp.GetBlockedReason(), kvs: explanationKVs(exp)}
	}
}

// explanationVerdict 将归因结果概括为一句人话结论。
func explanationVerdict(exp *nervv1.AgentExplanation) string {
	st := agentStatusView(normalizeAgentBoardState(exp.GetRuntimeState()))
	if kind := shortEnumName(exp.GetBlockedKind().String(), "BLOCKED_KIND_"); kind != "" {
		return tuiIconBlocked + " 卡住了：" + labelOf(blockedLabels, kind)
	}
	return st.String() + " · 没有发现卡住的迹象"
}

func explanationKVs(exp *nervv1.AgentExplanation) []kvPair {
	turn := "空闲"
	if exp.GetTurnOpen() {
		turn = "正在工作"
	}
	draft := "未触发"
	if exp.GetDraftWaitActive() {
		draft = fmt.Sprintf("等你写完草稿再继续，剩余 %d 毫秒", exp.GetDraftWaitRemainingMs())
	}
	kvs := []kvPair{
		{"运行状态", agentStatusView(normalizeAgentBoardState(exp.GetRuntimeState())).label},
		{"待签卡片", strings.Join(exp.GetPendingCardIds(), ", ")},
		{"命中规则", strings.Join(exp.GetMatchedPolicyRules(), ", ")},
		{"本轮", fmt.Sprintf("%s · 静默 %s · 等待代次 %d", turn,
			firstNonEmpty(labelOf(quiesceLabels, shortEnumName(exp.GetQuiesceState().String(), "QUIESCE_STATE_")), "-"), exp.GetWaitGeneration())},
		{"草稿避让", draft},
		{"上轮结束", labelOf(turnCloseLabels, shortEnumName(exp.GetLastTurnCloseReason().String(), "TURN_CLOSE_REASON_"))},
		{"成员 ID", exp.GetAgentId()},
		{"蜂群 ID", exp.GetSwarmId()},
		{"节点", exp.GetNodeId()},
		{"实例", fmt.Sprintf("%s · 运行 %d · 停止 %d", firstNonEmpty(exp.GetInstanceId(), "-"), exp.GetRunEpoch(), exp.GetStopEpoch())},
		{"角色", labelOf(roleLabels, exp.GetRole()) + " · " + labelOf(ownershipLabels, shortEnumName(exp.GetOwnership().String(), "OWNERSHIP_MODE_"))},
		{"信任基线", fmt.Sprintf("%s · %s · 修订 %d",
			firstNonEmpty(shortEnumName(exp.GetTrustTier().String(), "TRUST_TIER_"), "-"),
			firstNonEmpty(shortEnumName(exp.GetPromptMode().String(), "PROMPT_MODE_"), "-"), exp.GetBaselineRev())},
		{"工具端点", exp.GetMcpEndpointPath()},
		{"工具摘要", exp.GetToolsListSha256()},
	}
	if n := exp.GetRemainingWindowWakeups(); n > 0 {
		kvs = append(kvs, kvPair{"剩余唤醒", fmt.Sprint(n)})
	}
	return kvs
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "当前没有选中蜂群"}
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
			return actionDoneMsg{ok: false, message: fmt.Sprintf("紧急停止失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		epoch := resp.Msg.GetStopEpoch()
		return actionDoneMsg{
			ok:          true,
			warn:        true,
			message:     fmt.Sprintf("已紧急停止 %s（%s，停止代次 %d）", sid, stopPhaseLabel(resp.Msg.GetOverallPhase()), epoch),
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
			return actionDoneMsg{ok: false, message: "未连接到 NERV 服务端"}
		}
		sid := strings.TrimSpace(swarmID)
		if sid == "" {
			return actionDoneMsg{ok: false, message: "当前没有选中蜂群"}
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
			return actionDoneMsg{ok: false, message: fmt.Sprintf("解除停止失败: %v", err)}
		}
		if resp.Msg.GetPendingCardId() != "" {
			return actionDoneMsg{
				ok:      false,
				warn:    true,
				message: fmt.Sprintf("解除停止需要签字确认，卡片 ID: %s", resp.Msg.GetPendingCardId()),
				refresh: true,
			}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{ok: false, message: cliErr.Message}
		}
		return actionDoneMsg{
			ok:      true,
			message: fmt.Sprintf("已解除 %s 的停止状态（%s）", sid, stopPhaseLabel(resp.Msg.GetOverallPhase())),
			refresh: true,
		}
	}
}

// ---------- 创建项目、蜂群与任务 ----------

// cmdCreateProject 创建项目并在完成后定位到该项目；repo 为空表示暂不关联本地目录。
func cmdCreateProject(parent context.Context, clients *Clients, g GlobalConfig, name, repo string) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{message: "未连接到 NERV 服务端"}
		}
		opKey, err := g.NewOpKey("projects")
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		req := &nervv1.CreateProjectRequest{OpKey: opKey, Name: name}
		if repo != "" {
			req.RepoIds = []string{repo}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.Swarm.CreateProject(ctx, connect.NewRequest(req))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("创建项目失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}
		return actionDoneMsg{
			ok: true, refresh: true, openKey: projectKey(resp.Msg.GetProject().GetProjectId()),
			message: fmt.Sprintf("已创建项目「%s」，按 N 可以在里面发起蜂群", name),
		}
	}
}

type swarmSpec struct {
	projectID string
	profile   string
	title     string
	body      string
}

// cmdStartSwarm 在指定项目发起新蜂群并在完成后切换过去；需要签字时提示卡片编号。
func cmdStartSwarm(parent context.Context, clients *Clients, g GlobalConfig, spec swarmSpec) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.Swarm == nil {
			return actionDoneMsg{message: "未连接到 NERV 服务端"}
		}
		opKey, err := g.NewOpKey("project:" + spec.projectID)
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.Swarm.StartSwarm(ctx, connect.NewRequest(&nervv1.StartSwarmRequest{
			OpKey:             opKey,
			ProjectId:         spec.projectID,
			ProfileName:       spec.profile,
			InitialBriefTitle: spec.title,
			InitialBriefBody:  spec.body,
		}))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("发起蜂群失败: %v", err)}
		}
		if card := resp.Msg.GetPendingCardId(); card != "" {
			return actionDoneMsg{warn: true, refresh: true, message: "发起蜂群需要你先签字确认，按 I 打开待审批中心（卡片 " + card + "）"}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}
		id := resp.Msg.GetSwarm().GetSwarmId()
		return actionDoneMsg{
			ok: true, refresh: true, openKey: swarmKey(id),
			message: fmt.Sprintf("已发起蜂群「%s」，按 n 添加第一位成员", firstNonEmpty(spec.title, id)),
		}
	}
}

type taskSpec struct {
	swarmID    string
	title      string
	body       string
	priority   string
	assigneeID string
}

// cmdPublishTask 在当前蜂群新建任务；指派成员时由服务端同步唤醒对方。
func cmdPublishTask(parent context.Context, clients *Clients, g GlobalConfig, spec taskSpec) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.TaskBoard == nil {
			return actionDoneMsg{message: "未连接到 NERV 服务端"}
		}
		opKey, err := g.NewOpKey("task:" + spec.swarmID)
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.TaskBoard.PublishTask(ctx, connect.NewRequest(&nervv1alpha1.PublishTaskRequest{
			OpKey: opKey, SwarmId: spec.swarmID, Title: spec.title, Body: spec.body, AssigneeAgentId: spec.assigneeID,
			Priority:     nervv1alpha1.SwarmTaskPriority(nervv1alpha1.SwarmTaskPriority_value["SWARM_TASK_PRIORITY_"+spec.priority]),
			WakeAssignee: true,
		}))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("创建任务失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}
		return actionDoneMsg{
			ok: true, refresh: true, selectList: tabInbox, selectKey: "task:" + resp.Msg.GetTask().GetTaskId(),
			message: fmt.Sprintf("已创建任务「%s」", spec.title),
		}
	}
}

func cmdUpdateTaskStatus(parent context.Context, clients *Clients, g GlobalConfig, tk BoardTaskItem, status, blockedReason string) tea.Cmd {
	return func() tea.Msg {
		if clients == nil || clients.TaskBoard == nil {
			return actionDoneMsg{message: "未连接到 NERV 服务端"}
		}
		opKey, err := g.NewOpKey("task:" + tk.SwarmID + ":" + tk.TaskID)
		if err != nil {
			return actionDoneMsg{message: err.Error()}
		}
		ctx, cancel := context.WithTimeout(parentOrBg(parent), tuiActionTimeout)
		defer cancel()
		resp, err := clients.TaskBoard.UpdateTask(ctx, connect.NewRequest(&nervv1alpha1.UpdateTaskRequest{
			OpKey: opKey, SwarmId: tk.SwarmID, TaskId: tk.TaskID, BlockedReason: blockedReason,
			Status: nervv1alpha1.SwarmTaskStatus(nervv1alpha1.SwarmTaskStatus_value["SWARM_TASK_STATUS_"+status]),
		}))
		if err != nil {
			return actionDoneMsg{message: fmt.Sprintf("更新任务失败: %v", err)}
		}
		if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
			return actionDoneMsg{message: cliErr.Message}
		}
		return actionDoneMsg{
			ok: true, refresh: true, selectList: tabInbox, selectKey: "task:" + tk.TaskID,
			message: fmt.Sprintf("任务「%s」已改为%s", oneLine(tk.Title), taskStatusView(status).label),
		}
	}
}

func parentOrBg(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}
