package clitui_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// tuiActionStub 为 Superfile TUI 全闭环写操作、安全红线与流式事件提供完整可控的 ConnectRPC 假后端。
type tuiActionStub struct {
	nervv1connect.UnimplementedSwarmServiceHandler
	nervv1connect.UnimplementedCollabServiceHandler
	nervv1connect.UnimplementedInboxServiceHandler
	nervv1connect.UnimplementedDiagnosticServiceHandler
	nervv1connect.UnimplementedStreamServiceHandler
	nervv1connect.UnimplementedMeshServiceHandler
	nervv1alpha1connect.UnimplementedAgentLifecycleServiceHandler
	nervv1alpha1connect.UnimplementedTaskBoardServiceHandler

	mu sync.Mutex

	cards map[string]*nervv1.PendingConfirmationCard

	decidedReqs     []*nervv1.DecideCardRequest
	answeredReqs    []*nervv1.AnswerQuestionRequest
	postedMsgs      []*nervv1.PostMessageRequest
	startedAgents   []*nervv1alpha1.StartAgentRequest
	controlReqs     []*nervv1.ControlAgentRequest
	cancelTurnReqs  []*nervv1.CancelTurnRequest
	explainReqs     []*nervv1.ExplainAgentRequest
	stopReqs        []*nervv1.EmergencyStopRequest
	resumeReqs      []*nervv1.ResumeAfterStopRequest
	tailScopesSeen  []string
	streamPushCh    chan string
	streamAvailable bool
}

func newTUIActionStub() *tuiActionStub {
	now := time.Unix(1760000000, 0)
	return &tuiActionStub{
		streamPushCh:    make(chan string, 16),
		streamAvailable: true,
		cards: map[string]*nervv1.PendingConfirmationCard{
			"card-direct-1": {
				CardId:           "card-direct-1",
				CardRev:          3,
				Kind:             nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				State:            nervv1.CardState_CARD_STATE_OPEN,
				ActionType:       "allow_exec",
				AuthorityName:    "Nerv Local",
				ShortCode:        "DIR-1001",
				ActionDigest:     []byte("digest-direct-1"),
				Nonce:            []byte("nonce-direct-1"),
				RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
				LocalTrustOnly:   true,
				RenderedParams: []*nervv1.RenderedParamLine{
					{Label: "cmd", NewValue: "go test ./..."},
				},
				Options: []*nervv1.PermissionOption{
					{OptionId: "allow_once", Label: "仅本次允许", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
					{OptionId: "allow_always", Label: "永久放行", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL, RequiresSovereignSignoff: true},
					{OptionId: "deny", Label: "拒绝", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
				},
				ExpiresAt: timestamppb.New(now.Add(5 * time.Minute)),
			},
			"card-tcb-1": {
				CardId:           "card-tcb-1",
				CardRev:          7,
				Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
				State:            nervv1.CardState_CARD_STATE_OPEN,
				SovereignClass:   nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_APPROVE_NODE,
				ActionType:       "approve_node",
				AuthorityName:    "Nerv Prod Hub",
				ShortCode:        "SOV-9999",
				ActionDigest:     []byte("digest-tcb-1"),
				Nonce:            []byte("nonce-tcb-1"),
				RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
				RequiredSigners:  []string{"owner:alice", "owner:bob"},
				RenderedParams: []*nervv1.RenderedParamLine{
					{Label: "node_id", NewValue: "node-gpu-prod", Critical: true},
				},
				OperatorSummaryUnsigned: "由未签名助手生成的摘要",
				ExpiresAt:               timestamppb.New(now.Add(10 * time.Minute)),
			},
			"card-q-1": {
				CardId:        "card-q-1",
				CardRev:       2,
				Kind:          nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
				State:         nervv1.CardState_CARD_STATE_OPEN,
				ActionType:    "ask_user",
				AuthorityName: "Nerv Local",
				ShortCode:     "ASK-2026",
				RenderedParams: []*nervv1.RenderedParamLine{
					{Label: "question", NewValue: "是否保留旧配置文件兼容层？"},
				},
				ExpiresAt: timestamppb.New(now.Add(15 * time.Minute)),
			},
		},
	}
}

func (s *tuiActionStub) handler() http.Handler {
	mux := http.NewServeMux()
	p, h := nervv1connect.NewSwarmServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewCollabServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewInboxServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewDiagnosticServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewStreamServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewMeshServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewAgentLifecycleServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewTaskBoardServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *tuiActionStub) GetCard(_ context.Context, req *connect.Request[nervv1.GetCardRequest]) (*connect.Response[nervv1.GetCardResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.cards[req.Msg.GetCardId()]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("card not found"))
	}
	return connect.NewResponse(&nervv1.GetCardResponse{Card: c}), nil
}

func (s *tuiActionStub) DecideCard(_ context.Context, req *connect.Request[nervv1.DecideCardRequest]) (*connect.Response[nervv1.DecideCardResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.decidedReqs = append(s.decidedReqs, req.Msg)
	return connect.NewResponse(&nervv1.DecideCardResponse{
		Result:     &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		CardState:  nervv1.CardState_CARD_STATE_DECIDED,
		NewCardRev: req.Msg.GetExpectedCardRev() + 1,
	}), nil
}

func (s *tuiActionStub) AnswerQuestion(_ context.Context, req *connect.Request[nervv1.AnswerQuestionRequest]) (*connect.Response[nervv1.AnswerQuestionResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answeredReqs = append(s.answeredReqs, req.Msg)
	return connect.NewResponse(&nervv1.AnswerQuestionResponse{
		Result:     &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		CardState:  nervv1.CardState_CARD_STATE_APPLIED,
		NewCardRev: req.Msg.GetExpectedCardRev() + 1,
	}), nil
}

func (s *tuiActionStub) PostMessage(_ context.Context, req *connect.Request[nervv1.PostMessageRequest]) (*connect.Response[nervv1.PostMessageResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.postedMsgs = append(s.postedMsgs, req.Msg)
	return connect.NewResponse(&nervv1.PostMessageResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Message: &nervv1.BoardMessage{
			Ref:     &nervv1.EventRef{Seq: uint64(100 + len(s.postedMsgs))},
			Channel: req.Msg.GetChannel(),
			Body:    req.Msg.GetBody(),
		},
	}), nil
}

func (s *tuiActionStub) StartAgent(_ context.Context, req *connect.Request[nervv1alpha1.StartAgentRequest]) (*connect.Response[nervv1alpha1.StartAgentResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startedAgents = append(s.startedAgents, req.Msg)
	return connect.NewResponse(&nervv1alpha1.StartAgentResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Agent: &nervv1.Agent{
			AgentId: "ag-new-1",
			SwarmId: req.Msg.GetSwarmId(),
			Name:    req.Msg.GetName(),
			Role:    req.Msg.GetRole(),
			Harness: req.Msg.GetHarness(),
		},
	}), nil
}

func (s *tuiActionStub) ControlAgent(_ context.Context, req *connect.Request[nervv1.ControlAgentRequest]) (*connect.Response[nervv1.ControlAgentResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.controlReqs = append(s.controlReqs, req.Msg)
	return connect.NewResponse(&nervv1.ControlAgentResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Agent:  &nervv1.Agent{AgentId: req.Msg.GetAgentId(), RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING},
	}), nil
}

func (s *tuiActionStub) CancelTurn(_ context.Context, req *connect.Request[nervv1.CancelTurnRequest]) (*connect.Response[nervv1.CancelTurnResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelTurnReqs = append(s.cancelTurnReqs, req.Msg)
	return connect.NewResponse(&nervv1.CancelTurnResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
	}), nil
}

func (s *tuiActionStub) ExplainAgent(_ context.Context, req *connect.Request[nervv1.ExplainAgentRequest]) (*connect.Response[nervv1.ExplainAgentResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.explainReqs = append(s.explainReqs, req.Msg)
	return connect.NewResponse(&nervv1.ExplainAgentResponse{
		Explanation: &nervv1.AgentExplanation{
			AgentId:         req.Msg.GetAgentId(),
			SwarmId:         "sw-alpha",
			NodeId:          "node-local",
			InstanceId:      "inst-42",
			RunEpoch:        3,
			RuntimeState:    nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
			TurnOpen:        true,
			BlockedKind:     nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			BlockedReason:   "等待允许执行高危写入",
			McpEndpointPath: "/mcp/worker/ag-a2",
			PendingCardIds:  []string{"card-direct-1"},
		},
	}), nil
}

func (s *tuiActionStub) EmergencyStop(_ context.Context, req *connect.Request[nervv1.EmergencyStopRequest]) (*connect.Response[nervv1.EmergencyStopResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopReqs = append(s.stopReqs, req.Msg)
	return connect.NewResponse(&nervv1.EmergencyStopResponse{
		Result:       &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOPPED,
		StopEpoch:    9,
	}), nil
}

func (s *tuiActionStub) ResumeAfterStop(_ context.Context, req *connect.Request[nervv1.ResumeAfterStopRequest]) (*connect.Response[nervv1.ResumeAfterStopResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resumeReqs = append(s.resumeReqs, req.Msg)
	return connect.NewResponse(&nervv1.ResumeAfterStopResponse{
		Result:       &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		OverallPhase: nervv1.StopPhase_STOP_PHASE_RUNNING,
	}), nil
}

func (s *tuiActionStub) WatchMeshSummary(ctx context.Context, _ *connect.Request[nervv1.WatchMeshSummaryRequest], stream *connect.ServerStream[nervv1.WatchMeshSummaryResponse]) error {
	s.mu.Lock()
	avail := s.streamAvailable
	s.mu.Unlock()
	if !avail {
		return connect.NewError(connect.CodeUnimplemented, errors.New("stream disabled"))
	}
	if err := stream.Send(&nervv1.WatchMeshSummaryResponse{
		SubscriptionId: "sub-summary-1",
		Frame:          &nervv1.WatchMeshSummaryResponse_InitialBarriers{InitialBarriers: &nervv1.MissedEvents{}},
	}); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-s.streamPushCh:
			if err := stream.Send(&nervv1.WatchMeshSummaryResponse{
				SubscriptionId: "sub-summary-1",
				Frame: &nervv1.WatchMeshSummaryResponse_Summary{
					Summary: &nervv1.MeshSummaryEvent{SwarmId: ev, StatusBadge: "working"},
				},
			}); err != nil {
				return err
			}
		}
	}
}

func (s *tuiActionStub) TailScope(ctx context.Context, req *connect.Request[nervv1.TailScopeRequest], stream *connect.ServerStream[nervv1.TailScopeResponse]) error {
	s.mu.Lock()
	avail := s.streamAvailable
	s.tailScopesSeen = append(s.tailScopesSeen, req.Msg.GetScopeRef())
	s.mu.Unlock()
	if !avail {
		return connect.NewError(connect.CodeUnimplemented, errors.New("stream disabled"))
	}
	if err := stream.Send(&nervv1.TailScopeResponse{
		SubscriptionId: "sub-scope-1",
		Frame:          &nervv1.TailScopeResponse_InitialBarriers{InitialBarriers: &nervv1.MissedEvents{}},
	}); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func sampleRichBoardSnapshot() clitui.BoardSnapshot {
	return clitui.BoardSnapshot{
		SelectedSwarmID: "sw-alpha",
		WebURL:          "http://127.0.0.1:7420",
		TCBURL:          "http://127.0.0.1:7421/tcb/confirm",
		UpdatedAt:       "2026-12-29T05:30:00Z",
		Summary: clitui.BoardSummaryCounts{
			SwarmsTotal:   2,
			NodesTotal:    2,
			NodesOnline:   1,
			LiveAgents:    3,
			WorkingAgents: 1,
			WaitingAgents: 1,
			BlockedAgents: 1,
			PendingCards:  3,
			TasksTotal:    2,
			TasksInProg:   1,
			TasksBlocked:  1,
		},
		Swarms: []clitui.BoardSwarmItem{
			{SwarmID: "sw-alpha", ProjectID: "proj-a", AuthorityID: "hub-local", HomeEpoch: 1, Title: "Alpha 核心重构", WorkingAgents: 1, WaitingAgents: 1, BlockedAgents: 1, PendingCards: 2, CWDMatched: true},
			{SwarmID: "sw-beta", ProjectID: "proj-b", AuthorityID: "hub-local", HomeEpoch: 2, Title: "Beta 联调", WorkingAgents: 1, WaitingAgents: 0, BlockedAgents: 0},
		},
		Nodes: []clitui.BoardNodeItem{
			{NodeID: "node-local", OwnerID: "human:local", State: "ACTIVE", Online: true, Hostname: "dev-box", OS: "linux", Arch: "amd64", Harnesses: []string{"claude", "codex"}, DirectLatencyMs: 2},
			{NodeID: "node-gpu", OwnerID: "human:local", State: "ACTIVE", Online: false, Hostname: "gpu-01", OS: "linux", Arch: "arm64", Harnesses: []string{"opencode"}},
		},
		Agents: []clitui.BoardAgentItem{
			{AgentID: "ag-a1", SwarmID: "sw-alpha", Name: "coordinator", Role: "coordinator", Harness: "claude", Model: "sonnet-4", NodeID: "node-local", State: "RUNNING", RuntimeState: "RUNTIME_STATE_WORKING", Worktree: "wt/main"},
			{AgentID: "ag-a2", SwarmID: "sw-alpha", Name: "builder", Role: "worker", Harness: "codex", Model: "gpt-5.4", NodeID: "node-local", State: "BLOCKED", RuntimeState: "RUNTIME_STATE_BLOCKED", BlockedKind: "PERMISSION", BlockedReason: "等待权限签字", Worktree: "wt/feat-tui", PendingCards: 1},
			{AgentID: "ag-b1", SwarmID: "sw-beta", Name: "beta-worker", Role: "worker", Harness: "pi", NodeID: "node-gpu", State: "WAITING", RuntimeState: "RUNTIME_STATE_WAITING"},
		},
		Messages: []clitui.BoardMessageItem{
			{Seq: 10, Channel: "general", From: "coordinator", Intent: "MESSAGE", Body: "请 @builder 完成 Superfile 三栏布局并跑通测试", Mentions: []string{"builder"}, CreatedAt: "2026-12-29T05:25:00Z"},
			{Seq: 11, Channel: "general", From: "builder", Intent: "DONE", Done: true, Body: "已提交首个版本，支持鼠标局部滚轮与中文零折行", Mentions: []string{"coordinator"}, CreatedAt: "2026-12-29T05:29:00Z"},
		},
		Rooms: []clitui.BoardRoomItem{
			{RoomScopeRef: "room://hub-local/rm-tui/1", Topic: "TUI 视觉评审", Rhythm: "BLIND_ROUND", Phase: "COMMITTING", Round: 1, CommittedCount: 2, VoterCount: 3},
		},
		InboxCards: []clitui.BoardInboxCard{
			{
				ItemID: "item-direct", CardID: "card-direct-1", CardRev: 3, ShortCode: "DIR-1001",
				Kind: "PERMISSION", State: "OPEN", ActionType: "allow_exec", Summary: "cmd=go test ./...",
				SwarmID: "sw-alpha", AgentID: "ag-a2", AuthorityName: "Nerv Local",
				RequiredPresence: "SESSION_ONLY", LocalTrustOnly: true, RequiresTCB: false, ExpiresInSec: 300,
			},
			{
				ItemID: "item-tcb", CardID: "card-tcb-1", CardRev: 7, ShortCode: "SOV-9999",
				Kind: "SOVEREIGN_SIGNOFF", State: "OPEN", ActionType: "approve_node", Summary: "node_id=node-gpu-prod",
				SwarmID: "sw-alpha", AgentID: "ag-a2", AuthorityName: "Nerv Prod Hub",
				RequiredPresence: "VERIFIED", SovereignClass: "APPROVE_NODE", RequiresTCB: true,
				RequiredSigners: []string{"owner:alice", "owner:bob"}, ExpiresInSec: 600,
				OperatorSummaryUnsigned: "由未签名助手生成的摘要",
			},
			{
				ItemID: "item-q", CardID: "card-q-1", CardRev: 2, ShortCode: "ASK-2026",
				Kind: "QUESTION", State: "OPEN", ActionType: "ask_user", Summary: "是否保留旧配置文件兼容层？",
				SwarmID: "sw-alpha", AgentID: "ag-a1", AuthorityName: "Nerv Local",
				RequiresTCB: false, ExpiresInSec: 900,
			},
		},
		Tasks: []clitui.BoardTaskItem{
			{TaskID: "tk-1", SwarmID: "sw-alpha", Title: "构建 Charm v2 核心视图", Status: "IN_PROGRESS", Priority: "HIGH", AssigneeAgentID: "ag-a2"},
			{TaskID: "tk-2", SwarmID: "sw-alpha", Title: "处理多签审批卡", Status: "BLOCKED", Priority: "HIGH", BlockedReason: "待主权双签"},
		},
	}
}

func sendKey(m *clitui.BoardTUIModel, r rune) tea.Cmd {
	_, cmd := m.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	return cmd
}

func sendSpecialKey(m *clitui.BoardTUIModel, code rune, mod tea.KeyMod) tea.Cmd {
	_, cmd := m.Update(tea.KeyPressMsg{Code: code, Mod: mod})
	return cmd
}

func sendStringKeys(m *clitui.BoardTUIModel, s string) {
	for _, r := range s {
		_, _ = m.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
}

func execCmdIntoModel(t *testing.T, m *clitui.BoardTUIModel, cmd tea.Cmd) {
	t.Helper()
	if cmd == nil {
		return
	}
	msg := cmd()
	if msg == nil {
		return
	}
	if batch, ok := msg.(tea.BatchMsg); ok {
		for _, sub := range batch {
			execCmdIntoModel(t, m, sub)
		}
		return
	}
	_, next := m.Update(msg)
	// 不递归跟踪 timer tick，只执行同步返回的结果消息
	_ = next
}

// TestTUIResponsiveBreakpointsAndZeroWrapWithModals 验证 3 档断点、透明底圆角框、中文零折行与全部 Modal 叠加尺寸守卫。
func TestTUIResponsiveBreakpointsAndZeroWrapWithModals(t *testing.T) {
	snap := sampleRichBoardSnapshot()
	m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
	m.ApplySnapshot(snap, nil)

	// 1. 宽屏（140x36）：同时存在左栏(Swarms & Nodes)、中栏(主工作区)、右栏(详情预览)
	wideFrame := m.Render(140, 36)
	for _, want := range []string{"Swarms & Nodes", "node-local", "1:Agents", "Agent 详情", "3 待审批", "POLL"} {
		if !strings.Contains(wideFrame, want) {
			t.Fatalf("宽屏三栏缺少关键元素 %q", want)
		}
	}

	// 2. 中屏（100x28）：左栏 + 右主栏带底部摘要条，无独立右详情栏
	medFrame := m.Render(100, 28)
	for _, want := range []string{"Swarms & Nodes", "1:Agents", "Enter 详情"} {
		if !strings.Contains(medFrame, want) {
			t.Fatalf("中屏双栏缺少关键元素 %q", want)
		}
	}

	// 3. 窄屏（58x24）：单栏带顶部 Swarm 切换与紧凑标签
	narrowFrame := m.Render(58, 24)
	if strings.Contains(narrowFrame, "Swarms & Nodes") {
		t.Fatal("58 列窄屏应折叠为单栏，不应渲染左栏 Swarms & Nodes")
	}
	if !strings.Contains(narrowFrame, "sw-alpha (1/2)") || !strings.Contains(narrowFrame, "1:Agents") {
		t.Fatalf("58 列窄屏缺少顶部 Swarm 切换条或视图标签:\n%s", narrowFrame)
	}

	// 4. 在 58x24 / 100x28 / 140x36 三档尺寸下逐一打开 Help / Post / Spawn / Kill / Inbox(TCB) Modal 并验证严格零折行
	modalOpeners := []struct {
		name string
		open func(m *clitui.BoardTUIModel)
	}{
		{"Help", func(m *clitui.BoardTUIModel) { sendKey(m, '?') }},
		{"Post", func(m *clitui.BoardTUIModel) { sendKey(m, 'm') }},
		{"Spawn", func(m *clitui.BoardTUIModel) { sendKey(m, 'n') }},
		{"KillConfirm", func(m *clitui.BoardTUIModel) { sendKey(m, 'x') }},
		{"InboxTCB", func(m *clitui.BoardTUIModel) {
			sendKey(m, '3')
			sendKey(m, 'j') // 移到第二张卡 card-tcb-1
			sendSpecialKey(m, tea.KeyEnter, 0)
		}},
	}
	dims := [][2]int{{58, 24}, {100, 28}, {140, 36}}
	for _, dim := range dims {
		w, h := dim[0], dim[1]
		for _, tc := range modalOpeners {
			tm := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostTmux}, "sw-alpha")
			tm.ApplySnapshot(snap, nil)
			_ = tm.Render(w, h)
			tc.open(tm)
			frame := tm.Render(w, h)
			rows := strings.Split(frame, "\n")
			if len(rows) != h {
				t.Fatalf("Modal %s (%dx%d) 行数 %d != %d", tc.name, w, h, len(rows), h)
			}
			for i, row := range rows {
				if cols := testVisibleCols(row); cols > w {
					t.Fatalf("Modal %s (%dx%d) 第 %d 行超宽 %d > %d:\n%q", tc.name, w, h, i, cols, w, row)
				}
			}
		}
	}
}

func stripANSISeq(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && !(s[j] >= 0x40 && s[j] <= 0x7e) {
				j++
			}
			if j < len(s) {
				i = j + 1
				continue
			}
			break
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

func colOfSubstring(line, sub string) int {
	plain := stripANSISeq(line)
	idx := strings.Index(plain, sub)
	if idx < 0 {
		return -1
	}
	return testVisibleCols(plain[:idx])
}

// TestTUIMouseClickWheelIsolationAndLiveFilter 验证原生鼠标点击切栏/切标签/选行/顶栏红警、滚轮仅滚悬停面板与 / 实时筛选。
func TestTUIMouseClickWheelIsolationAndLiveFilter(t *testing.T) {
	snap := sampleRichBoardSnapshot()
	m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
	m.ApplySnapshot(snap, nil)
	frame := m.Render(140, 36)
	rows := strings.Split(frame, "\n")

	// 1. 点击顶部红底待审批告警（y=0），应直跳 3:Inbox&Tasks
	alertCol := colOfSubstring(rows[0], "3 待审批")
	if alertCol < 0 {
		t.Fatalf("顶栏未渲染待审批红警: %q", stripANSISeq(rows[0]))
	}
	_, _ = m.Update(tea.MouseClickMsg{X: alertCol + 1, Y: 0, Button: tea.MouseLeft})
	if m.ActiveTab != 2 {
		t.Fatalf("点击顶栏红警后 ActiveTab 应切至 2 (Inbox&Tasks)，实际 %d", m.ActiveTab)
	}
	frame = m.Render(140, 36)
	rows = strings.Split(frame, "\n")

	// 2. 点击主面板标签栏 2:Board（y=2）
	boardCol := colOfSubstring(rows[2], "2:Board")
	if boardCol < 0 {
		t.Fatalf("未在第 2 行找到 2:Board 标签: %q", stripANSISeq(rows[2]))
	}
	_, _ = m.Update(tea.MouseClickMsg{X: boardCol + 1, Y: 2, Button: tea.MouseLeft})
	if m.ActiveTab != 1 {
		t.Fatalf("鼠标左键点击 2:Board 标签后 ActiveTab 应为 1，实际 %d", m.ActiveTab)
	}
	_ = m.Render(140, 36)

	// 3. 鼠标滚轮悬停右详情栏（x=120, y=10）：仅滚动右详情栏，绝不改变中栏选中项或切群
	prevSwarm := m.SelectedSwarm
	prevTab := m.ActiveTab
	_, _ = m.Update(tea.MouseWheelMsg{X: 120, Y: 10, Button: tea.MouseWheelDown})
	if m.SelectedSwarm != prevSwarm || m.ActiveTab != prevTab {
		t.Fatalf("右栏滚轮不应影响中栏或切群: swarm=%q tab=%d", m.SelectedSwarm, m.ActiveTab)
	}

	// 4. 鼠标滚轮悬停左栏（x=8, y=6）：仅移动左栏游标，不切主视图
	_, _ = m.Update(tea.MouseWheelMsg{X: 8, Y: 6, Button: tea.MouseWheelDown})
	if m.ActiveTab != prevTab {
		t.Fatalf("左栏滚轮不应改变主视图 ActiveTab")
	}

	// 5. 鼠标左键点击左栏第二个 Swarm（sw-beta 在 y=4，x=8），应切焦点并切到 sw-beta
	_, _ = m.Update(tea.MouseClickMsg{X: 8, Y: 4, Button: tea.MouseLeft})
	if m.SelectedSwarm != "sw-beta" {
		t.Fatalf("鼠标点击左栏 sw-beta 后应切换选中 sw-beta，实际 %q", m.SelectedSwarm)
	}

	// 6. 切回 sw-alpha 并验证 / 实时关键词筛选
	sendKey(m, '[')
	sendKey(m, '1')
	sendKey(m, '/')
	sendStringKeys(m, "codex")
	sendSpecialKey(m, tea.KeyEnter, 0)
	filteredFrame := m.Render(140, 36)
	if !strings.Contains(filteredFrame, "builder") || strings.Contains(filteredFrame, "coordinator") {
		t.Fatalf("/ 筛选 'codex' 应仅保留 builder 并过滤 coordinator:\n%s", filteredFrame)
	}
	// Esc 清除筛选
	sendSpecialKey(m, tea.KeyEsc, 0)
	restoredFrame := m.Render(140, 36)
	if !strings.Contains(restoredFrame, "coordinator") {
		t.Fatalf("Esc 清除筛选后应恢复展示 coordinator")
	}
}

// TestTUIActionsModalsAndTCBSecurityRedline 验证全部真实 ConnectRPC 写操作与高敏卡严禁绕过签字红线。
func TestTUIActionsModalsAndTCBSecurityRedline(t *testing.T) {
	stub := newTUIActionStub()
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	g := clitui.GlobalConfig{
		Endpoint: ts.URL,
		Issuer:   "hub-local",
		Subject:  "human:alice",
		Owner:    "human:alice",
		ClientID: "nervctl-test",
	}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}

	var openedURLs []string
	var focusedAgent string
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Host:         clitui.TermHostInfo{Kind: clitui.TermHostHerdr},
		Clients:      clients,
		Global:       g,
		InitialSwarm: "sw-alpha",
		Cwd:          "/workspace/nerv",
		OpenURLFn: func(u string) error {
			openedURLs = append(openedURLs, u)
			return nil
		},
		OnFocusAgentPane: func(ag clitui.BoardAgentItem) error {
			focusedAgent = ag.AgentID
			return nil
		},
	})
	m.ApplySnapshot(sampleRichBoardSnapshot(), nil)
	_ = m.Render(140, 36)

	// 1. 直接审批卡（a -> Enter）调用 DecideCard，且安全选用非主权选项 allow_once
	sendKey(m, '3')
	sendKey(m, 'a')
	cmd := sendSpecialKey(m, tea.KeyEnter, 0)
	execCmdIntoModel(t, m, cmd)
	stub.mu.Lock()
	if len(stub.decidedReqs) != 1 || stub.decidedReqs[0].GetCardId() != "card-direct-1" || stub.decidedReqs[0].GetDecisionOptionId() != "allow_once" {
		t.Fatalf("直批卡 DecideCard 调用不符预期: %+v", stub.decidedReqs)
	}
	stub.mu.Unlock()

	// 2. 安全红线：高敏/主权签字卡（card-tcb-1）按 a / Enter 严禁调用 DecideCard，必须展示 TCB 链接与短码，按 o 打开浏览器
	sendKey(m, 'j') // 选中 card-tcb-1
	sendKey(m, 'a')
	tcbFrame := m.Render(140, 36)
	for _, want := range []string{"严禁绕过", "SOV-9999", "/tcb/confirm?card_id=card-tcb-1", "nervctl device sign"} {
		if !strings.Contains(tcbFrame, want) {
			t.Fatalf("高敏 TCB 审批卡 Modal 缺少关键安全指引 %q:\n%s", want, tcbFrame)
		}
	}
	// 试图按 Enter 绕过必须被拒绝且不触发 DecideCard
	bypassCmd := sendSpecialKey(m, tea.KeyEnter, 0)
	execCmdIntoModel(t, m, bypassCmd)
	stub.mu.Lock()
	if len(stub.decidedReqs) != 1 {
		t.Fatalf("安全红线被击穿：高敏 TCB 卡不得调用 DecideCard，当前计数 %d", len(stub.decidedReqs))
	}
	stub.mu.Unlock()
	// 按 o 打开物理隔离 /tcb/confirm?card_id=card-tcb-1（严禁携带 short_code）
	openTCBCmd := sendKey(m, 'o')
	execCmdIntoModel(t, m, openTCBCmd)
	if len(openedURLs) != 1 || openedURLs[0] != "http://127.0.0.1:7421/tcb/confirm?card_id=card-tcb-1" {
		t.Fatalf("TCB 打开链接不符预期: %+v", openedURLs)
	}
	sendSpecialKey(m, tea.KeyEsc, 0)

	// 3. 提问卡（card-q-1）自由文本回复调用 AnswerQuestion
	sendKey(m, 'j') // 选中 card-q-1
	sendSpecialKey(m, tea.KeyEnter, 0)
	sendStringKeys(m, "请保留兼容层并补齐单测")
	ansCmd := sendSpecialKey(m, 's', tea.ModCtrl)
	execCmdIntoModel(t, m, ansCmd)
	stub.mu.Lock()
	if len(stub.answeredReqs) != 1 || stub.answeredReqs[0].GetCardId() != "card-q-1" || !strings.Contains(stub.answeredReqs[0].GetAnswerText(), "兼容层") {
		t.Fatalf("提问卡 AnswerQuestion 调用不符预期: %+v", stub.answeredReqs)
	}
	stub.mu.Unlock()

	// 4. 发板面消息（m）：含 @builder 自动唤醒
	sendKey(m, 'm')
	sendStringKeys(m, "@builder 请尽快提交最终回归结果")
	postCmd := sendSpecialKey(m, 's', tea.ModCtrl)
	execCmdIntoModel(t, m, postCmd)
	stub.mu.Lock()
	if len(stub.postedMsgs) != 1 || !strings.Contains(stub.postedMsgs[0].GetBody(), "@builder") {
		t.Fatalf("PostMessage 调用不符预期: %+v", stub.postedMsgs)
	}
	stub.mu.Unlock()

	// 5. 拉起新 Worker（n）：名称 + 留空驱动走服务端默认继承
	sendKey(m, '1')
	sendKey(m, 'n')
	sendStringKeys(m, "verifier-2")
	spawnCmd := sendSpecialKey(m, 's', tea.ModCtrl)
	execCmdIntoModel(t, m, spawnCmd)
	stub.mu.Lock()
	if len(stub.startedAgents) != 1 || stub.startedAgents[0].GetName() != "verifier-2" || stub.startedAgents[0].GetHarness() != "" || stub.startedAgents[0].GetRole() != "worker" {
		t.Fatalf("StartAgent 调用不符预期: %+v", stub.startedAgents)
	}
	stub.mu.Unlock()

	// 6. Agent 操控：选中 builder（j）执行 f(聚焦面板) / s(Steer) / c(CancelTurn) / e(Explain) / R(Respawn) / x(Kill 二次确认)
	sendKey(m, 'j') // builder (ag-a2)
	execCmdIntoModel(t, m, sendKey(m, 'f'))
	if focusedAgent != "ag-a2" {
		t.Fatalf("OnFocusAgentPane 钩子未触发或目标错误: %q", focusedAgent)
	}

	// Steer
	sendKey(m, 's')
	sendStringKeys(m, "优先修复窄屏零折行")
	execCmdIntoModel(t, m, sendSpecialKey(m, 's', tea.ModCtrl))

	// CancelTurn
	sendKey(m, 'c')
	sendStringKeys(m, "切换方案")
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))

	// ExplainAgent
	execCmdIntoModel(t, m, sendKey(m, 'e'))
	expFrame := m.Render(140, 36)
	if !strings.Contains(expFrame, "等待允许执行高危写入") || !strings.Contains(expFrame, "/mcp/worker/ag-a2") {
		t.Fatalf("ExplainAgent 白盒归因未渲染到详情 Modal:\n%s", expFrame)
	}
	sendSpecialKey(m, tea.KeyEsc, 0)

	// Respawn
	sendKey(m, 'R')
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))

	// Kill 危险二次确认：空输入直接按 Enter 必须拦截，输入 kill 后才真正调用 KILL
	sendKey(m, 'x')
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))
	stub.mu.Lock()
	killCountBefore := 0
	for _, r := range stub.controlReqs {
		if r.GetAction() == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL {
			killCountBefore++
		}
	}
	stub.mu.Unlock()
	if killCountBefore != 0 {
		t.Fatalf("Kill 危险弹窗未输入确认口令时不得执行 KILL")
	}
	sendStringKeys(m, "kill")
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))

	stub.mu.Lock()
	var gotSteer, gotRespawn, gotKill bool
	for _, r := range stub.controlReqs {
		switch r.GetAction() {
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER:
			gotSteer = r.GetSteerBody() == "优先修复窄屏零折行"
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF:
			gotRespawn = true
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL:
			gotKill = r.GetAgentId() == "ag-a2"
		}
	}
	cancelCnt := len(stub.cancelTurnReqs)
	stub.mu.Unlock()
	if !gotSteer || !gotRespawn || !gotKill || cancelCnt != 1 {
		t.Fatalf("Agent 操控 RPC 不完整: steer=%v cancel=%d respawn=%v kill=%v", gotSteer, cancelCnt, gotRespawn, gotKill)
	}

	// 7. Swarm 急停（X 需输入 stop 确认）与恢复（U 自动带入 stop_epoch=9）
	sendKey(m, 'X')
	sendStringKeys(m, "stop")
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))
	sendKey(m, 'U')
	execCmdIntoModel(t, m, sendSpecialKey(m, tea.KeyEnter, 0))
	stub.mu.Lock()
	if len(stub.stopReqs) != 1 || stub.stopReqs[0].GetSwarmId() != "sw-alpha" {
		t.Fatalf("EmergencyStop 调用不符预期: %+v", stub.stopReqs)
	}
	if len(stub.resumeReqs) != 1 || stub.resumeReqs[0].GetSwarmId() != "sw-alpha" || stub.resumeReqs[0].GetExpectedStopEpoch() != 9 {
		t.Fatalf("ResumeAfterStop 应自动携带已记录的 stop_epoch=9，实际: %+v", stub.resumeReqs)
	}
	stub.mu.Unlock()

	// 8. 一键开 Web（w）
	sendKey(m, '2')
	execCmdIntoModel(t, m, sendKey(m, 'w'))
	if got := openedURLs[len(openedURLs)-1]; got != "http://127.0.0.1:7420/chat/sw-alpha" {
		t.Fatalf("w 键拼装 Web Console URL 不符预期: got=%q", got)
	}
}

// TestTUIStreamLiveRefreshSwarmSwitchAndExternalHook 验证实时流 LIVE 标志、事件触发刷新、切群重启流与 ExternalSwarmCh 联动无泄漏。
func TestTUIStreamLiveRefreshSwarmSwitchAndExternalHook(t *testing.T) {
	stub := newTUIActionStub()
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	g := clitui.GlobalConfig{
		Endpoint: ts.URL,
		Issuer:   "hub-local",
		Subject:  "human:alice",
		Owner:    "human:alice",
		ClientID: "nervctl-stream",
	}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}

	var fetchMu sync.Mutex
	fetchCalls := 0
	lastFetchedSwarm := ""
	fetchFn := func(_ context.Context, swarmID string) (clitui.BoardSnapshot, error) {
		fetchMu.Lock()
		fetchCalls++
		lastFetchedSwarm = swarmID
		fetchMu.Unlock()
		snap := sampleRichBoardSnapshot()
		if swarmID != "" {
			snap.SelectedSwarmID = swarmID
		}
		return snap, nil
	}

	pr, pw := io.Pipe()
	var outBuf bytes.Buffer
	extCh := make(chan string, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- clitui.RunBoardTUI(ctx, clitui.BoardTUIConfig{
			IO:              clitui.IOStreams{In: pr, Out: &outBuf, Err: &bytes.Buffer{}},
			Host:            clitui.TermHostInfo{Kind: clitui.TermHostHerdr},
			Clients:         clients,
			Global:          g,
			InitialSwarm:    "sw-alpha",
			Interval:        5 * time.Second,
			FetchFn:         fetchFn,
			ExternalSwarmCh: extCh,
			Width:           130,
			Height:          32,
		})
	}()

	// 等待流建连（TailScope 收到 sw-alpha）
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stub.mu.Lock()
		seen := len(stub.tailScopesSeen)
		stub.mu.Unlock()
		if seen >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 推送一条 WatchMeshSummary 实时事件，验证触发增量快照刷新
	stub.streamPushCh <- "sw-alpha"
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		fetchMu.Lock()
		n := fetchCalls
		fetchMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	fetchMu.Lock()
	afterPushCalls := fetchCalls
	fetchMu.Unlock()
	if afterPushCalls < 2 {
		t.Fatalf("收到 WatchMeshSummary 实时事件后应立即触发快照刷新，当前刷新次数 %d", afterPushCalls)
	}

	// 通过 Wave 2 ExternalSwarmCh 切换至 sw-beta，验证自动切换 TailScope 并拉取 sw-beta 快照
	extCh <- "sw-beta"
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		fetchMu.Lock()
		sw := lastFetchedSwarm
		fetchMu.Unlock()
		stub.mu.Lock()
		scopes := append([]string(nil), stub.tailScopesSeen...)
		stub.mu.Unlock()
		if sw == "sw-beta" && len(scopes) >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 发送 q 干净退出（验证流上下文与外部通道协程无阻塞泄漏）
	_, _ = pw.Write([]byte("q"))
	_ = pw.Close()

	select {
	case runErr := <-doneCh:
		if runErr != nil {
			t.Fatalf("RunBoardTUI 退出异常: %v", runErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("RunBoardTUI 按 q 后未能及时退出，疑似流协程泄漏或阻塞")
	}

	stub.mu.Lock()
	scopes := append([]string(nil), stub.tailScopesSeen...)
	stub.mu.Unlock()
	if len(scopes) < 2 || !strings.Contains(scopes[0], "sw-alpha") || !strings.Contains(scopes[1], "sw-beta") {
		t.Fatalf("切群后应自动重启 TailScope 订阅新作用域，实际订阅轨迹: %+v", scopes)
	}
	if !strings.Contains(outBuf.String(), "LIVE") {
		t.Fatalf("流在线期间顶栏应展示 LIVE 状态标示")
	}
}

// TestTUIStreamFallbackToPollAndOpenURLToast 验证流不可用时平滑退回 POLL 定时刷新，以及浏览器打开失败时在底部 Toast 展示可复制 URL。
func TestTUIStreamFallbackToPollAndOpenURLToast(t *testing.T) {
	stub := newTUIActionStub()
	stub.streamAvailable = false
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	g := clitui.GlobalConfig{
		Endpoint: ts.URL,
		Issuer:   "hub-local",
		Subject:  "human:alice",
		Owner:    "human:alice",
		ClientID: "nervctl-poll",
	}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}

	// 1. 浏览器打开失败时 Toast 展示目标 URL 供复制
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Host:         clitui.TermHostInfo{Kind: clitui.TermHostPlain},
		Clients:      clients,
		Global:       g,
		InitialSwarm: "sw-alpha",
		OpenURLFn: func(string) error {
			return errors.New("headless ssh: xdg-open not found")
		},
	})
	m.ApplySnapshot(sampleRichBoardSnapshot(), nil)
	execCmdIntoModel(t, m, sendKey(m, 'w'))
	toastFrame := m.Render(120, 28)
	if !strings.Contains(toastFrame, "http://127.0.0.1:7420/agents") {
		t.Fatalf("打开浏览器失败后底部 Toast 应展示可复制 URL:\n%s", toastFrame)
	}

	// 2. 流返回 Unimplemented 时自动回退到 POLL 并按 interval 刷新
	var mu sync.Mutex
	calls := 0
	fetchFn := func(_ context.Context, swarmID string) (clitui.BoardSnapshot, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		return sampleRichBoardSnapshot(), nil
	}

	pr, pw := io.Pipe()
	var outBuf bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- clitui.RunBoardTUI(ctx, clitui.BoardTUIConfig{
			IO:           clitui.IOStreams{In: pr, Out: &outBuf, Err: &bytes.Buffer{}},
			Host:         clitui.TermHostInfo{Kind: clitui.TermHostPlain},
			Clients:      clients,
			Global:       g,
			InitialSwarm: "sw-alpha",
			Interval:     80 * time.Millisecond,
			FetchFn:      fetchFn,
			Width:        120,
			Height:       28,
		})
	}()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := calls
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_, _ = pw.Write([]byte("q"))
	_ = pw.Close()

	if err := <-doneCh; err != nil {
		t.Fatalf("流回退 POLL 模式退出失败: %v", err)
	}
	mu.Lock()
	totalCalls := calls
	mu.Unlock()
	if totalCalls < 2 {
		t.Fatalf("流不可用时应自动回退至 interval 轮询刷新（期望 >= 2 次，实际 %d）", totalCalls)
	}
	if !strings.Contains(outBuf.String(), "POLL") {
		t.Fatalf("流不可用时顶栏应标示 POLL")
	}
}

// TestTUIEmptySwarmToastTimerAndFocusKeyHints 验证空 Swarm 按 m/n 返回定时清除命令、无 Agent 按 f 报中文提示及底栏 f 聚焦提示与零折行。
func TestTUIEmptySwarmToastTimerAndFocusKeyHints(t *testing.T) {
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Host: clitui.TermHostInfo{Kind: clitui.TermHostHerdr},
		OnFocusAgentPane: func(clitui.BoardAgentItem) error {
			return nil
		},
	})
	_ = m.Render(120, 30)

	// 1. 无 Swarm 时按 m / n 必须返回非 nil 的 Toast 自动清除命令，避免永久残留
	if cmd := sendKey(m, 'm'); cmd == nil {
		t.Fatal("空 Swarm 按 m 应返回 toast 自动清除 Cmd")
	}
	if cmd := sendKey(m, 'n'); cmd == nil {
		t.Fatal("空 Swarm 按 n 应返回 toast 自动清除 Cmd")
	}

	// 2. 无 Agent 时按 f 应返回提示 Toast 且底栏在宽/窄屏均不超宽
	if cmd := sendKey(m, 'f'); cmd == nil {
		t.Fatal("无选中 Agent 时按 f 应返回警告 Toast Cmd")
	}
	wideFrame := stripANSISeq(m.Render(130, 30))
	if !strings.Contains(wideFrame, "请先选中一个 Agent") || !strings.Contains(wideFrame, "f 聚焦") {
		t.Fatalf("宽屏未展示 f 聚焦或无选中 Agent 提示:\n%s", wideFrame)
	}
	for _, dim := range [][2]int{{58, 24}, {48, 20}, {40, 14}} {
		narrowFrame := m.Render(dim[0], dim[1])
		for idx, row := range strings.Split(narrowFrame, "\n") {
			if cols := testVisibleCols(row); cols > dim[0] {
				t.Fatalf("带 f 聚焦提示的窄屏 (%dx%d) 第 %d 行超宽 %d > %d: %q", dim[0], dim[1], idx, cols, dim[0], row)
			}
		}
	}
}
