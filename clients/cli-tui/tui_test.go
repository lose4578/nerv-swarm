package clitui_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image/color"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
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
	nervv1alpha1connect.UnimplementedGlobalForumServiceHandler
	nervv1alpha1connect.UnimplementedAgentActivityServiceHandler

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

	roomReads        []string
	createRoomReqs   []*nervv1.CreateRoomRequest
	controlRoomReqs  []*nervv1.ControlRoomRequest
	forumSearches    []string
	forumPosts       []*nervv1alpha1.PostGlobalForumRequest
	activityReads    []string
	slowActivityOf   string        // 该 Agent 的活动查询被挂起，直到 slowActivityGate 关闭
	slowActivityGate chan struct{} // 用于构造乱序返回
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
	p, h = nervv1alpha1connect.NewGlobalForumServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewAgentActivityServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *tuiActionStub) ReadMessages(_ context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
	ref := req.Msg.GetScopeRef()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.roomReads = append(s.roomReads, ref)
	// 与真实服务端一致：ReadMessages 的状态头不含个人视角（my_role / allowed_actions / my_commit_ref）
	if strings.Contains(ref, "rm-tui") { // 盲评收稿期：正文密封
		return connect.NewResponse(&nervv1.ReadMessagesResponse{RoomState: &nervv1.RoomStateHeader{Round: 1}}), nil
	}
	return connect.NewResponse(&nervv1.ReadMessagesResponse{
		Messages: []*nervv1.BoardMessage{
			{Ref: &nervv1.EventRef{Seq: 1}, From: "ag-a1", Body: "建议先冻结契约再并行开发"},
			{Ref: &nervv1.EventRef{Seq: 2}, From: "ag-a2", Body: "同意，冻结窗口定为今晚"},
		},
		RoomState: &nervv1.RoomStateHeader{VoterCount: 2},
	}), nil
}

func (s *tuiActionStub) CreateRoom(_ context.Context, req *connect.Request[nervv1.CreateRoomRequest]) (*connect.Response[nervv1.CreateRoomResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createRoomReqs = append(s.createRoomReqs, req.Msg)
	return connect.NewResponse(&nervv1.CreateRoomResponse{
		Result:       &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		RoomScopeRef: "room://hub-local/" + req.Msg.GetConfig().GetScopeId() + "/1",
	}), nil
}

func (s *tuiActionStub) ControlRoom(_ context.Context, req *connect.Request[nervv1.ControlRoomRequest]) (*connect.Response[nervv1.ControlRoomResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.controlRoomReqs = append(s.controlRoomReqs, req.Msg)
	return connect.NewResponse(&nervv1.ControlRoomResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
	}), nil
}

func (s *tuiActionStub) SearchGlobalForum(_ context.Context, req *connect.Request[nervv1alpha1.SearchGlobalForumRequest]) (*connect.Response[nervv1alpha1.SearchGlobalForumResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forumSearches = append(s.forumSearches, req.Msg.GetQuery())
	return connect.NewResponse(&nervv1alpha1.SearchGlobalForumResponse{Matches: []*nervv1.BoardMessage{
		{Ref: &nervv1.EventRef{Seq: 88}, From: "ag-a2", Title: "服务端检索命中帖", Body: "快照窗口之外的历史结论"},
	}}), nil
}

func (s *tuiActionStub) PostGlobalForum(_ context.Context, req *connect.Request[nervv1alpha1.PostGlobalForumRequest]) (*connect.Response[nervv1alpha1.PostGlobalForumResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forumPosts = append(s.forumPosts, req.Msg)
	return connect.NewResponse(&nervv1alpha1.PostGlobalForumResponse{
		Result: &nervv1.OpResult{Key: req.Msg.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED},
		Post:   &nervv1.BoardMessage{Ref: &nervv1.EventRef{Seq: 99}, Title: req.Msg.GetTitle()},
	}), nil
}

func (s *tuiActionStub) ListAgentActivity(ctx context.Context, req *connect.Request[nervv1alpha1.ListAgentActivityRequest]) (*connect.Response[nervv1alpha1.ListAgentActivityResponse], error) {
	id := req.Msg.GetAgentId()
	s.mu.Lock()
	s.activityReads = append(s.activityReads, id)
	gate := s.slowActivityGate
	slow := id == s.slowActivityOf
	s.mu.Unlock()
	if slow {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return connect.NewResponse(&nervv1alpha1.ListAgentActivityResponse{Items: []*nervv1alpha1.AgentActivityItem{
		{ActivitySeq: 1, AgentId: id, Kind: nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START, Title: "回合开始"},
		{ActivitySeq: 2, AgentId: id, Kind: nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL, Title: "活动来自 " + id, Status: "running"},
	}}), nil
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
	if !strings.Contains(narrowFrame, "sw-alpha (1/2)") || !strings.Contains(narrowFrame, "1:Ag") {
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

// ---------- 六大视图、三栏联动与协作闭环 ----------

const tuiDMChannel = "dm.v2.61672d6131_61672d6132" // ag-a1 ↔ ag-a2

// sampleSixViewSnapshot 在基础快照上补齐六大视图所需的多频道消息、三类会议室与论坛帖。
func sampleSixViewSnapshot() clitui.BoardSnapshot {
	snap := sampleRichBoardSnapshot()
	snap.Swarms = append(snap.Swarms, clitui.BoardSwarmItem{SwarmID: "swarm_empty_with_a_very_long_identifier_0001", ProjectID: "proj-c", Title: "尚未拉起成员的空群"})
	snap.Nodes[0].RelayRegion = "ap-east"
	snap.Agents[0].Effort, snap.Agents[0].PermissionMode, snap.Agents[0].OwnershipMode = "high", "AUTO_WORKSPACE", "SPAWNED"
	snap.Agents[0].WorkDir = "/home/dev/nerv"
	snap.Messages = append(snap.Messages,
		clitui.BoardMessageItem{Seq: 12, Channel: "design", From: "ag-a1", Intent: "MESSAGE", Body: "@builder [REVIEW] 请复核拓扑连线", Mentions: []string{"ag-a2"}, CreatedAt: "2026-12-29T05:29:10Z"},
		clitui.BoardMessageItem{Seq: 13, Channel: "design", From: "ag-a1", Intent: "MESSAGE", Body: "@builder [BLOCKED] 等待契约冻结", Mentions: []string{"ag-a2"}, CreatedAt: "2026-12-29T05:29:20Z"},
		clitui.BoardMessageItem{Seq: 14, Channel: tuiDMChannel, From: "ag-a2", Intent: "MESSAGE", Body: "私信同步：" + strings.Repeat("长正文必须完整折行展示不得硬切，", 8) + "全文到此结束", CreatedAt: "2026-12-29T05:29:30Z", EventURI: "board://hub-local/sw-alpha/1/14"},
	)
	snap.Rooms[0].AllowedActions = []string{"commit_entry"}
	snap.Rooms = append(snap.Rooms,
		clitui.BoardRoomItem{RoomScopeRef: "room://hub-local/rm-free/1", Topic: "接口冻结节奏讨论", Rhythm: "FREE_FLOOR", MyRole: "MODERATOR", AllowedActions: []string{"post_message", "promote_to_forum", "close"}, Participants: []string{"ag-a1", "ag-a2"}, CreatedAt: "2026-12-29T03:00:00Z"},
		clitui.BoardRoomItem{RoomScopeRef: "room://hub-local/rm-old/1", Topic: "历史方案归档", Rhythm: "FREE_FLOOR", Closed: true},
	)
	snap.ForumPosts = []clitui.BoardForumPostItem{
		{Seq: 9, From: "ag-a1", Title: "窄屏零折行结论", Body: "统一以渲染器口径计算列宽。" + strings.Repeat("补充论证与复现步骤，", 12) + "结论到此为止", RefURIs: []string{"room://hub-local/rm-tui/1"}, CreatedAt: "2026-12-29T04:00:00Z"},
		{Seq: 3, From: "ag-a2", Title: "TUI polish notes", Body: "Follow up on scroll behaviour.", CreatedAt: "2026-12-27T04:00:00Z"},
	}
	return snap
}

// assertFrame 校验帧严格等于目标尺寸：行数精确、逐行列宽不超（测试口径与渲染器口径双重核对），且不含私有区图标与控制字符。
func assertFrame(t *testing.T, name, frame string, w, h int) {
	t.Helper()
	rows := strings.Split(frame, "\n")
	if len(rows) != h {
		t.Fatalf("%s (%dx%d) 行数 %d != %d", name, w, h, len(rows), h)
	}
	for i, row := range rows {
		if a, b := testVisibleCols(row), lipgloss.Width(row); a > w || b > w {
			t.Fatalf("%s (%dx%d) 第 %d 行超宽（测试口径 %d，渲染器口径 %d）:\n%q", name, w, h, i, a, b, stripANSISeq(row))
		}
		for _, r := range stripANSISeq(row) {
			if unicode.Is(unicode.Co, r) || unicode.IsControl(r) {
				t.Fatalf("%s (%dx%d) 第 %d 行含私有区图标或控制字符 %U:\n%q", name, w, h, i, r, row)
			}
		}
	}
}

func assertContains(t *testing.T, name, frame string, wants ...string) {
	t.Helper()
	plain := stripANSISeq(frame)
	for _, want := range wants {
		if !strings.Contains(plain, want) {
			t.Fatalf("%s 缺少关键元素 %q:\n%s", name, want, plain)
		}
	}
}

func assertNotContains(t *testing.T, name, frame string, bans ...string) {
	t.Helper()
	plain := stripANSISeq(frame)
	for _, ban := range bans {
		if strings.Contains(plain, ban) {
			t.Fatalf("%s 不应出现 %q:\n%s", name, ban, plain)
		}
	}
}

// clickText 在渲染帧中定位文本首次出现的位置并于其上点击左键，用于核对命中区与画面完全同步。
func clickText(t *testing.T, m *clitui.BoardTUIModel, w, h int, text string) tea.Cmd {
	t.Helper()
	for y, row := range strings.Split(m.Render(w, h), "\n") {
		if x := colOfSubstring(row, text); x >= 0 {
			_, cmd := m.Update(tea.MouseClickMsg{X: x + 1, Y: y, Button: tea.MouseLeft})
			return cmd
		}
	}
	t.Fatalf("(%dx%d) 画面中找不到可点击文本 %q:\n%s", w, h, text, stripANSISeq(m.Render(w, h)))
	return nil
}

// settleUntil 像 Bubble Tea 运行时一样并发执行命令并回灌消息，直至条件成立；超时即失败。
func settleUntil(t *testing.T, m *clitui.BoardTUIModel, cmd tea.Cmd, what string, done func() bool) {
	t.Helper()
	msgs := make(chan tea.Msg, 256)
	run := func(c tea.Cmd) {
		if c != nil {
			go func() { msgs <- c() }()
		}
	}
	run(cmd)
	deadline := time.After(5 * time.Second)
	for !done() {
		select {
		case msg := <-msgs:
			if batch, ok := msg.(tea.BatchMsg); ok {
				for _, c := range batch {
					run(c)
				}
				continue
			}
			_, next := m.Update(msg)
			run(next)
		case <-deadline:
			t.Fatalf("等待「%s」超时:\n%s", what, stripANSISeq(m.Render(150, 40)))
		}
	}
}

func frameHas(m *clitui.BoardTUIModel, text string) func() bool {
	return func() bool { return strings.Contains(stripANSISeq(m.Render(150, 40)), text) }
}

type tuiRig struct {
	stub   *tuiActionStub
	model  *clitui.BoardTUIModel
	opened chan string // 命令协程打开的网址，经通道交回测试协程
}

// newTUIRig 组装连接真实 ConnectRPC 假后端的模型；快照刷新固定返回 snap 的当前内容。
func newTUIRig(t *testing.T, snap *clitui.BoardSnapshot) tuiRig {
	t.Helper()
	stub := newTUIActionStub()
	ts := httptest.NewServer(stub.handler())
	t.Cleanup(ts.Close)
	g := clitui.GlobalConfig{Endpoint: ts.URL, Issuer: "hub-local", Subject: "human:alice", Owner: "human:alice", ClientID: "nervctl-test"}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	opened := make(chan string, 16)
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Host: clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, Clients: clients, Global: g, InitialSwarm: "sw-alpha",
		FetchFn:   func(context.Context, string) (clitui.BoardSnapshot, error) { return *snap, nil },
		OpenURLFn: func(u string) error { opened <- u; return nil },
	})
	m.ApplySnapshot(*snap, nil)
	_ = m.Render(150, 40)
	return tuiRig{stub: stub, model: m, opened: opened}
}

// TestTUISixViewsAndModalsZeroOverflow 验证六大视图、两种拓扑、空态、全部弹窗在三档尺寸与深浅主题下零溢出且关键元素齐全。
func TestTUISixViewsAndModalsZeroOverflow(t *testing.T) {
	newModel := func(snap clitui.BoardSnapshot) *clitui.BoardTUIModel {
		m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
		m.ApplySnapshot(snap, nil)
		return m
	}
	views := []struct {
		label, short string
		wants        []string
	}{
		{"1:Agents", "1:Ag", []string{"状态", "名称", "● RUN", "▲ BLK", "coordinator", "builder"}},
		{"2:Board", "2:Bd", []string{"#all", "#general", "[DONE]", "[BLOCKED]", "[REVIEW]", "@builder"}},
		{"3:Inbox", "3:In", []string{"待审批", "DIR-1001", "[直批]", "SOV-9999", "[TCB]", "ASK-2026", "任务", "IN_PROGRESS", "BLOCKED"}},
		{"4:Topology", "4:Tp", []string{"全局拓扑", "协作星图", "Hub · hub-local", "node-local"}},
		{"5:Rooms", "5:Rm", []string{"● OPEN", "✕ CLOSED", "BLIND_", "FREE", "R1 2/3", "历史方案归档"}},
		{"6:Forum", "6:Fm", []string{"窄屏零折行结论", "引用", "TUI polish notes", "Follow up on scroll"}},
	}
	dims := [][2]int{{150, 40}, {100, 32}, {58, 30}}
	snap := sampleSixViewSnapshot()
	for _, light := range []bool{false, true} {
		for _, dim := range dims {
			w, h := dim[0], dim[1]
			for tab, v := range views {
				name := fmt.Sprintf("%s（浅色=%t）", v.label, light)
				m := newModel(snap)
				if light {
					_, _ = m.Update(tea.BackgroundColorMsg{Color: color.White})
				}
				sendKey(m, rune('1'+tab))
				frame := m.Render(w, h)
				assertFrame(t, name, frame, w, h)
				assertContains(t, name, frame, v.wants...)
				for _, other := range views {
					if w < 86 {
						assertContains(t, name, frame, other.short)
					} else {
						assertContains(t, name, frame, other.label)
					}
				}
				if tab == 3 {
					sendKey(m, 't')
					star := m.Render(w, h)
					assertFrame(t, "协作星图", star, w, h)
					assertContains(t, "协作星图", star, "coordinator", "builder", "╰──", "┴")
				}

				empty := newModel(clitui.BoardSnapshot{UpdatedAt: "2026-12-29T05:30:00Z"})
				sendKey(empty, rune('1'+tab))
				assertFrame(t, v.label+" 空态", empty.Render(w, h), w, h)
			}
		}
	}

	modals := []struct {
		name string
		keys string
		want string
	}{
		{"帮助", "?", "快捷键速查"}, {"Agent 详情", "\r", "运行"}, {"发板", "m", "[ Ctrl+S 发送 ]"}, {"拉起", "n", "拉起 Agent"},
		{"引导", "s", "发送引导"}, {"取消轮", "c", "取消当前轮"}, {"终止", "x", "不可逆操作"}, {"重拉", "R", "重拉 Agent"}, {"归因", "e", "白盒归因"},
		{"急停", "X", "全群急停"}, {"解除急停", "U", "解除急停锁"},
		{"直批", "3a", "[ Enter 提交 ]"}, {"TCB 验签", "3ja", "严禁绕过"}, {"回答提问", "3jja", "提交回复"}, {"任务详情", "3jjj\r", "任务"},
		{"消息详情", "2\r", "全文到此结束"}, {"会议室详情", "5\r", "会议记录"}, {"盲稿", "5m", "首交即定"}, {"会议室发言", "5jm", "会议室发言"},
		{"新建会议室", "5n", "独立盲评"}, {"毕业", "5jp", "目标论坛"}, {"帖子详情", "6\r", "结论到此为止"}, {"发帖", "6n", "发布论坛新帖"},
	}
	for _, dim := range dims {
		w, h := dim[0], dim[1]
		for _, mo := range modals {
			m := newModel(snap)
			_ = m.Render(w, h)
			for _, r := range mo.keys {
				if r == '\r' {
					sendSpecialKey(m, tea.KeyEnter, 0)
				} else {
					sendKey(m, r)
				}
			}
			frame := m.Render(w, h)
			assertFrame(t, mo.name+" 弹窗", frame, w, h)
			assertContains(t, mo.name+" 弹窗", frame, "Esc")
			// 长内容弹窗滚到底后必须能看到正文结尾
			for range 60 {
				if strings.Contains(stripANSISeq(m.Render(w, h)), mo.want) {
					break
				}
				sendSpecialKey(m, tea.KeyDown, 0)
			}
			assertContains(t, mo.name+" 弹窗", m.Render(w, h), mo.want)
			// 极小尺寸同样不得溢出
			assertFrame(t, mo.name+" 弹窗", m.Render(40, 14), 40, 14)
		}
	}
}

// TestTUISidebarBadgesAndNodeInspector 验证左栏计数徽标绝不截断，选中 Node 时右栏联动完整情报卡。
func TestTUISidebarBadgesAndNodeInspector(t *testing.T) {
	m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
	m.ApplySnapshot(sampleSixViewSnapshot(), nil)
	for _, w := range []int{86, 100, 120, 150, 200} {
		frame := m.Render(w, 36)
		assertContains(t, fmt.Sprintf("%d 列左栏", w), frame, "Swarms", "Nodes", "0/0", "1/3 ▲2", "2ms", "离线")
		assertNotContains(t, fmt.Sprintf("%d 列左栏", w), frame, "0…", "0/…", "1/…")
	}

	clickText(t, m, 150, 40, "● node-local")
	node := m.Render(150, 40)
	assertContains(t, "节点情报卡", node,
		"节点详情", "节点 ID", "ONLINE", "2 ms", "ap-east", "dev-box", "● claude", "● codex", "○ opencode", "挂载 Agent", "coordinator", "builder")
	if m.SelectedSwarm != "sw-alpha" {
		t.Fatalf("选中 Node 不应切换当前 Swarm，实际 %q", m.SelectedSwarm)
	}
	sendKey(m, 'j')
	assertContains(t, "离线节点情报卡", m.Render(150, 40), "OFFLINE", "gpu-01", "● opencode", "beta-worker")
	// 操作键只作用于右栏正在展示的对象：展示节点时不得误伤主列表里的 Agent
	sendKey(m, 'x')
	assertContains(t, "选中节点时按 x", m.Render(150, 40), "请先选中一个 Agent")
	sendKey(m, 'k')
	sendKey(m, 'k')
	assertContains(t, "左栏回到 Swarm", m.Render(150, 40), "0/0")
	if m.SelectedSwarm != "swarm_empty_with_a_very_long_identifier_0001" {
		t.Fatalf("左栏光标移到 Swarm 应切群，实际 %q", m.SelectedSwarm)
	}
}

// TestTUIBoardChannelsMentionsAndPostChannel 验证频道筛选（键盘与鼠标）、私信频道可读化、@mention 高亮与发板频道继承。
func TestTUIBoardChannelsMentionsAndPostChannel(t *testing.T) {
	snap := sampleSixViewSnapshot()
	rig := newTUIRig(t, &snap)
	m := rig.model
	sendKey(m, '2')
	all := m.Render(150, 40)
	assertContains(t, "全部频道", all, "#all 5", "#general 2", "#design 2", "DM coordinator↔builder 1", "请复核拓扑连线", "全文到此结束", "board://hub-local/sw-alpha")
	assertNotContains(t, "全部频道", all, "dm.v2.")

	sendKey(m, '.')
	assertContains(t, "#general", m.Render(150, 40), "已提交首个版本")
	assertNotContains(t, "#general", m.Render(150, 40), "请复核拓扑连线")
	sendKey(m, '>')
	design := m.Render(150, 40)
	assertContains(t, "#design", design, "请复核拓扑连线", "等待契约冻结", "2/2")
	assertNotContains(t, "#design", design, "已提交首个版本")
	mentioned := false
	for _, row := range strings.Split(design, "\n") {
		if i := strings.Index(row, "@builder"); i > 0 && strings.Contains(stripANSISeq(row), "#12") {
			mentioned = strings.HasSuffix(row[:i], "m") && strings.HasPrefix(row[i+len("@builder"):], "\x1b[")
		}
	}
	if !mentioned {
		t.Fatalf("列表中的 @builder 应作为独立样式片段高亮:\n%q", design)
	}

	// 发板弹窗默认沿用当前频道，并提示本群可 @ 成员
	sendKey(m, 'm')
	assertContains(t, "发板弹窗", m.Render(150, 40), "可 @", "@coordinator @builder", "design")
	sendStringKeys(m, "@builder 开始联调")
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "发板成功提示", frameHas(m, "✓"))
	rig.stub.mu.Lock()
	if len(rig.stub.postedMsgs) != 1 || rig.stub.postedMsgs[0].GetChannel() != "design" || rig.stub.postedMsgs[0].GetBody() != "@builder 开始联调" {
		t.Fatalf("PostMessage 应携带当前频道与正文: %+v", rig.stub.postedMsgs)
	}
	rig.stub.mu.Unlock()

	clickText(t, m, 150, 40, "DM coordinator")
	assertContains(t, "点击私信频道", m.Render(150, 40), "1/1", "私信同步")
	clickText(t, m, 150, 40, "#all")
	assertContains(t, "点击 #all", m.Render(150, 40), "5/5")
	sendKey(m, ',')
	assertContains(t, "从 #all 向前循环", m.Render(150, 40), "1/1", "私信同步")

	// 切群后新快照到达前，不得把上一个群的消息当作本群内容
	sendKey(m, ']')
	assertNotContains(t, "切群过渡帧", m.Render(150, 40), "私信同步", "请复核拓扑连线")
}

// TestTUITopologyModesEdgesAndLinkage 验证拓扑双模式、协作边聚合与光标联动右栏。
func TestTUITopologyModesEdgesAndLinkage(t *testing.T) {
	m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
	m.ApplySnapshot(sampleSixViewSnapshot(), nil)
	sendKey(m, '4')
	global := m.Render(150, 44)
	assertContains(t, "全局拓扑", global, "Hub · hub-local", "node-local", "node-gpu", "├──▶", "╰──▶", "beta-worker", "权威")

	// 光标依次经过 Hub → Node → Swarm → Agent，右栏同步切换
	for _, want := range []string{"节点详情", "Swarm 详情", "Agent 详情"} {
		sendKey(m, 'j')
		assertContains(t, "全局拓扑光标联动", m.Render(150, 44), want)
	}
	sendKey(m, 'k')
	assertContains(t, "全局拓扑光标回退", m.Render(150, 44), "Swarm 详情")

	sendSpecialKey(m, tea.KeySpace, 0)
	star := m.Render(150, 44)
	// mentions 以名称或 ID 记录同一成员时应聚合为一条边
	assertContains(t, "协作星图", star, "协作流", "coordinator ──(3)──▶ builder", "builder     ──(1)──▶ coordinator")
	assertNotContains(t, "协作星图", star, "beta-worker")
	clickText(t, m, 150, 44, "worker · codex/gpt-5.4")
	assertContains(t, "点击星图卡片", m.Render(150, 44), "等待权限签字", "ag-a2", "wt/feat-tui")
	// 切换模式后光标应停在同一对象上
	clickText(t, m, 150, 44, "全局拓扑")
	assertContains(t, "切回全局拓扑", m.Render(150, 44), "Hub · hub-local", "ag-a2", "wt/feat-tui")
	clickText(t, m, 150, 44, "协作星图")
	assertNotContains(t, "点击协作星图", m.Render(150, 44), "Hub · hub-local")
	sendKey(m, 'e')
	assertContains(t, "拓扑中归因", m.Render(150, 44), "白盒归因 · builder")
}

// TestTUIRoomsReadSpeakCreatePromote 验证会议室消息拉取、发言、盲稿、建房与毕业沉淀的 RPC 闭环。
func TestTUIRoomsReadSpeakCreatePromote(t *testing.T) {
	snap := sampleSixViewSnapshot()
	rig := newTUIRig(t, &snap)
	m, stub := rig.model, rig.stub

	// 1. 盲评收稿期：只允许提交盲稿，不可毕业
	settleUntil(t, m, sendKey(m, '5'), "盲评室状态", frameHas(m, "立场正文在揭晓前保持密封"))
	sendKey(m, 'p')
	assertContains(t, "收稿期毕业", m.Render(150, 40), "当前不可毕业")
	sendKey(m, 'm')
	sendStringKeys(m, "独立立场")
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "盲稿提交", frameHas(m, "已提交第 1 轮盲稿"))
	stub.mu.Lock()
	if got := stub.postedMsgs[0]; got.GetIntent() != nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY || got.GetRound() != 1 || got.GetScopeRef() != "room://hub-local/rm-tui/1" {
		t.Fatalf("盲评室发言必须以 ROUND_ENTRY 携带轮次提交: %+v", got)
	}
	stub.mu.Unlock()

	// 2. 自由讨论室：拉取记录、Enter 展开、发言
	settleUntil(t, m, sendKey(m, 'j'), "会议记录", frameHas(m, "冻结窗口定为今晚"))
	assertContains(t, "会议记录", m.Render(150, 40), "建议先冻结契约再并行开发", "2 条", "参会", "coordinator、builder")
	sendSpecialKey(m, tea.KeyEnter, 0)
	assertContains(t, "会议室弹窗", m.Render(150, 40), "建议先冻结契约再并行开发", "[ m 发言 ]", "[ p 毕业 ]")
	sendSpecialKey(m, tea.KeyEsc, 0)
	sendKey(m, 'm')
	sendStringKeys(m, "补充一条意见")
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "发言", frameHas(m, "已在会议室发言"))
	stub.mu.Lock()
	if got := stub.postedMsgs[1]; got.GetIntent() != nervv1.IntentKind_INTENT_KIND_MESSAGE || got.GetScopeRef() != "room://hub-local/rm-free/1" || got.GetBody() != "补充一条意见" {
		t.Fatalf("讨论室发言请求不符预期: %+v", got)
	}
	if !slices.Contains(stub.roomReads, "room://hub-local/rm-free/1") {
		t.Fatalf("未按 RoomScopeRef 拉取会议室消息: %v", stub.roomReads)
	}
	stub.mu.Unlock()

	// 3. 毕业沉淀到论坛
	sendKey(m, 'p')
	sendStringKeys(m, "冻结窗口统一为当晚")
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "毕业沉淀", frameHas(m, "已毕业沉淀到论坛"))
	stub.mu.Lock()
	if got := stub.controlRoomReqs[0]; got.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
		got.GetRoomScopeRef() != "room://hub-local/rm-free/1" || got.GetTargetScopeRef() != "forum://hub-local/global/1" ||
		got.GetSummaryTitle() != "接口冻结节奏讨论" || got.GetSummaryBody() != "冻结窗口统一为当晚" || got.GetOpKey() == nil {
		t.Fatalf("毕业请求不符预期: %+v", got)
	}
	stub.mu.Unlock()

	// 4. 新建盲评室：发起人为主持人、成员为投票人，并立即开启第 1 轮
	sendKey(m, 'n')
	sendStringKeys(m, "列宽口径裁决")
	sendSpecialKey(m, tea.KeyTab, 0)
	sendSpecialKey(m, tea.KeyRight, 0)
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "新建盲评室", frameHas(m, "并开启第 1 轮（2 票）"))
	stub.mu.Lock()
	cfg := stub.createRoomReqs[0].GetConfig()
	if stub.createRoomReqs[0].GetProjectId() != "proj-a" || cfg.GetTopic() != "列宽口径裁决" || cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND || !cfg.GetEscrowEnabled() {
		t.Fatalf("盲评室配置不符预期: %+v", stub.createRoomReqs[0])
	}
	if ps := cfg.GetParticipants(); len(ps) != 3 || ps[0].GetRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR || ps[1].GetRole() != nervv1.RoomRole_ROOM_ROLE_VOTER {
		t.Fatalf("参会角色不符预期: %+v", cfg.GetParticipants())
	}
	if open := stub.controlRoomReqs[1]; open.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND || !slices.Equal(open.GetRoundSpec().GetVoters(), []string{"ag-a1", "ag-a2"}) {
		t.Fatalf("盲评室应立即开启首轮: %+v", open)
	}
	stub.mu.Unlock()

	// 5. 本轮已交盲稿后不可再次提交；已关闭会议室不可发言；成员写错时在弹窗内报错而不发请求
	snap.Rooms[0].AllowedActions, snap.Rooms[0].MyCommitRef = nil, "room://hub-local/rm-tui/1/7"
	m.ApplySnapshot(snap, nil)
	sendKey(m, 'g')
	sendKey(m, 'm')
	assertContains(t, "重复提交盲稿", m.Render(150, 40), "本轮盲稿已提交")
	sendKey(m, 'G')
	sendKey(m, 'm')
	assertContains(t, "已关闭会议室", m.Render(150, 40), "会议室已关闭")
	sendKey(m, 'n')
	sendStringKeys(m, "主题")
	sendSpecialKey(m, tea.KeyTab, 0)
	sendSpecialKey(m, tea.KeyTab, 0)
	sendStringKeys(m, ", ghost")
	sendSpecialKey(m, 's', tea.ModCtrl)
	assertContains(t, "未知成员", m.Render(150, 40), "当前群没有名为 ghost 的 Agent")
}

// TestTUIForumSearchPostAndPreview 验证论坛列表与正文折行、服务端检索与恢复、发帖后自动选中新帖。
func TestTUIForumSearchPostAndPreview(t *testing.T) {
	snap := sampleSixViewSnapshot()
	rig := newTUIRig(t, &snap)
	m, stub := rig.model, rig.stub
	sendKey(m, '6')
	assertContains(t, "论坛列表", m.Render(150, 40), "窄屏零折行结论", "引用 1", "结论到此为止", "room://hub-local/rm-tui/1")

	sendKey(m, '/')
	sendStringKeys(m, "历史结论")
	settleUntil(t, m, sendSpecialKey(m, tea.KeyEnter, 0), "论坛检索", frameHas(m, "检索「历史结论」命中 1"))
	hit := m.Render(150, 40)
	assertContains(t, "检索结果", hit, "服务端检索命中帖", "快照窗口之外的历史结论")
	assertNotContains(t, "检索结果", hit, "TUI polish notes")
	sendSpecialKey(m, tea.KeyEsc, 0)
	assertContains(t, "清除检索", m.Render(150, 40), "TUI polish notes", "公共广场")
	assertNotContains(t, "清除检索", m.Render(150, 40), "服务端检索命中帖")

	sendKey(m, 'n')
	sendSpecialKey(m, 's', tea.ModCtrl)
	assertContains(t, "空标题", m.Render(150, 40), "标题与正文均不能为空")
	sendStringKeys(m, "列宽口径")
	sendSpecialKey(m, tea.KeyTab, 0)
	sendStringKeys(m, "以渲染器为准")
	sendSpecialKey(m, tea.KeyTab, 0)
	sendStringKeys(m, "board://hub-local/sw-alpha/1/14")
	snap.ForumPosts = append([]clitui.BoardForumPostItem{{Seq: 99, From: "human:alice", Title: "列宽口径", Body: "以渲染器为准"}}, snap.ForumPosts...)
	settleUntil(t, m, sendSpecialKey(m, 's', tea.ModCtrl), "发帖后选中新帖", frameHas(m, "◆ #99"))
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if !slices.Equal(stub.forumSearches, []string{"历史结论"}) {
		t.Fatalf("检索词应原样提交服务端: %v", stub.forumSearches)
	}
	if len(stub.forumPosts) != 1 || stub.forumPosts[0].GetTitle() != "列宽口径" || stub.forumPosts[0].GetBody() != "以渲染器为准" ||
		!slices.Equal(stub.forumPosts[0].GetRefUris(), []string{"board://hub-local/sw-alpha/1/14"}) || stub.forumPosts[0].GetOpKey() == nil {
		t.Fatalf("发帖请求不符预期: %+v", stub.forumPosts)
	}
}

// TestTUIAgentActivityStaleResponseDropped 验证选中 Agent 的活动摘要异步加载，且先发后至的旧响应不会覆盖当前对象。
func TestTUIAgentActivityStaleResponseDropped(t *testing.T) {
	snap := sampleSixViewSnapshot()
	rig := newTUIRig(t, &snap)
	m, stub := rig.model, rig.stub
	stub.slowActivityOf, stub.slowActivityGate = "ag-a1", make(chan struct{})

	// 先选中响应缓慢的 coordinator，等请求确已发出后切到 builder
	staleCh := make(chan tea.Msg, 1)
	_, load := m.Update(sendKey(m, '1')())
	go func() { staleCh <- load() }()
	sent := func() bool {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		return slices.Contains(stub.activityReads, "ag-a1")
	}
	for deadline := time.Now().Add(5 * time.Second); !sent(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("防抖到期后应发出 coordinator 的活动查询")
		}
	}
	settleUntil(t, m, sendKey(m, 'j'), "builder 活动", frameHas(m, "活动来自 ag-a2"))
	close(stub.slowActivityGate)
	_, _ = m.Update(<-staleCh)
	frame := m.Render(150, 40)
	assertContains(t, "旧响应到达后", frame, "活动来自 ag-a2", "TOOL_CALL")
	assertNotContains(t, "旧响应到达后", frame, "活动来自 ag-a1")
}

// TestTUIMouseHitBoxesAcrossTiers 验证三档布局下六标签、顶栏告警、左栏、拓扑、按钮的点击区与画面同步，滚轮仅滚动悬停面板。
func TestTUIMouseHitBoxesAcrossTiers(t *testing.T) {
	snap := sampleSixViewSnapshot()
	for i := range 60 {
		snap.Agents = append(snap.Agents, clitui.BoardAgentItem{AgentID: fmt.Sprintf("ag-x%02d", i), SwarmID: "sw-alpha", Name: fmt.Sprintf("extra-%02d", i), Role: "worker", Harness: "claude", NodeID: "node-local", State: "WAITING"})
	}
	newModel := func() *clitui.BoardTUIModel {
		m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
		m.ApplySnapshot(snap, nil)
		return m
	}
	for _, dim := range [][2]int{{150, 40}, {100, 32}, {58, 30}} {
		w, h := dim[0], dim[1]
		labels := []string{"1:Agents", "2:Board", "3:Inbox", "4:Topology", "5:Rooms", "6:Forum"}
		alert := "3 待审批"
		if w < 86 {
			labels = []string{"1:Ag", "2:Bd", "3:In", "4:Tp", "5:Rm", "6:Fm"}
			alert = "▲3"
		}
		m := newModel()
		for _, tab := range []int{5, 0, 4, 1, 3, 2} {
			clickText(t, m, w, h, labels[tab])
			if m.ActiveTab != tab {
				t.Fatalf("(%dx%d) 点击 %s 后 ActiveTab=%d", w, h, labels[tab], m.ActiveTab)
			}
		}
		clickText(t, m, w, h, labels[0])
		clickText(t, m, w, h, alert)
		if m.ActiveTab != 2 {
			t.Fatalf("(%dx%d) 点击顶栏告警应直达 Inbox，实际 %d", w, h, m.ActiveTab)
		}
		clickText(t, m, w, h, labels[3])
		clickText(t, m, w, h, "协作星图")
		assertNotContains(t, "点击拓扑模式", m.Render(w, h), "Hub ·")
	}

	// 宽屏：滚轮只影响悬停面板，光标与右栏对象保持不变；滚动后的行点击仍准确
	m := newModel()
	before := strings.Split(m.Render(150, 40), "\n")
	side, detail := func(rows []string) string { return cutColumns(rows, 0, 28) }, func(rows []string) string { return cutColumns(rows, 108, 150) }
	for range 5 {
		_, _ = m.Update(tea.MouseWheelMsg{X: 60, Y: 12, Button: tea.MouseWheelDown})
	}
	after := strings.Split(m.Render(150, 40), "\n")
	if side(before) != side(after) || detail(before) != detail(after) {
		t.Fatal("在主面板滚轮不应改动左栏或右栏")
	}
	assertNotContains(t, "主面板滚动", cutColumns(after, 28, 108), "▌● RUN")
	assertContains(t, "主面板滚动", cutColumns(after, 28, 108), "extra-30")
	clickText(t, m, 150, 40, "extra-30")
	assertContains(t, "滚动后点击行", m.Render(150, 40), "ag-x30")

	// 右栏按钮等价于按键
	clickText(t, m, 150, 40, "x 终止")
	assertContains(t, "点击右栏按钮", m.Render(150, 40), "终止 Agent · ")
	clickText(t, m, 150, 40, "[ Esc 取消 ]")
	assertNotContains(t, "点击取消按钮", m.Render(150, 40), "不可逆操作")

	clickText(t, m, 150, 40, "sw-beta")
	if m.SelectedSwarm != "sw-beta" {
		t.Fatalf("点击左栏 Swarm 应切群，实际 %q", m.SelectedSwarm)
	}
}

// cutColumns 从 ASCII 与单宽字符对齐的帧中截取 [from,to) 列，用于逐面板比对。
func cutColumns(rows []string, from, to int) string {
	var b strings.Builder
	for _, row := range rows {
		col := 0
		for _, r := range stripANSISeq(row) {
			if col >= from && col < to {
				b.WriteRune(r)
			}
			col += testVisibleCols(string(r))
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// TestTUIBrowserURLsPerView 验证六视图的网页直达路径，以及 TCB 地址绝不携带短码。
func TestTUIBrowserURLsPerView(t *testing.T) {
	snap := sampleSixViewSnapshot()
	rig := newTUIRig(t, &snap)
	m := rig.model
	for i, want := range []string{"/agents", "/chat/sw-alpha", "/inbox", "/map/sw-alpha", "/rooms", "/forums"} {
		sendKey(m, rune('1'+i))
		settleUntil(t, m, sendKey(m, 'w'), "打开网页", func() bool { return len(rig.opened) > 0 })
		if got := <-rig.opened; got != "http://127.0.0.1:7420"+want {
			t.Fatalf("视图 %d 的网页地址应为 %s，实际 %s", i+1, want, got)
		}
	}
	sendKey(m, '3')
	sendKey(m, 'j')
	settleUntil(t, m, sendKey(m, 'o'), "打开 TCB", func() bool { return len(rig.opened) > 0 })
	if got := <-rig.opened; got != "http://127.0.0.1:7421/tcb/confirm?card_id=card-tcb-1" {
		t.Fatalf("TCB 地址只允许携带 card_id，实际 %s", got)
	}
	// 高敏卡在任何按键组合下都不得触发直批
	for _, key := range "ad" {
		sendKey(m, key)
		for _, confirm := range []rune{'a', 'd', tea.KeyEnter} {
			sendSpecialKey(m, confirm, 0)
		}
		assertContains(t, "TCB 卡", m.Render(150, 40), "终端内严禁绕过")
		assertNotContains(t, "TCB 卡", m.Render(150, 40), "[ Enter 提交 ]")
		sendSpecialKey(m, tea.KeyEsc, 0)
	}
	rig.stub.mu.Lock()
	defer rig.stub.mu.Unlock()
	if len(rig.stub.decidedReqs) != 0 {
		t.Fatalf("高敏卡严禁调用 DecideCard: %+v", rig.stub.decidedReqs)
	}
}

// TestTUIKeymapZoneTabAndInnerArrows 验证 Tab/Shift+Tab 专职切大块、←/→/h/l 仅在大块内切子标签、↑/↓/j/k 大块内移动滚动及三档底栏/帮助零溢出。
func TestTUIKeymapZoneTabAndInnerArrows(t *testing.T) {
	newModel := func(snap clitui.BoardSnapshot, w, h int) *clitui.BoardTUIModel {
		m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, "sw-alpha")
		m.ApplySnapshot(snap, nil)
		_, _ = m.Update(tea.WindowSizeMsg{Width: w, Height: h})
		return m
	}

	// 1. 宽屏（150x40）：Tab 正向循环 paneMain → paneDetail → paneSidebar → paneMain，Shift+Tab 反向
	t.Run("wide_tab_and_inner_navigation", func(t *testing.T) {
		m := newModel(sampleSixViewSnapshot(), 150, 40)
		frame := m.Render(150, 40)
		assertFrame(t, "宽屏初始主栏", frame, 150, 40)
		assertContains(t, "宽屏初始主栏底栏", frame, "Tab 切大块", "↑↓ 选择", "←→ 切视图", "Agent 详情")

		// paneMain 内 ←/→/h/l 在 6 个子标签间循环，且始终保持在 paneMain
		for want := 1; want <= 6; want++ {
			if want%2 == 1 {
				sendSpecialKey(m, tea.KeyRight, 0)
			} else {
				sendKey(m, 'l')
			}
			if m.ActiveTab != want%6 {
				t.Fatalf("主栏正向切子标签期望 %d，实际 %d", want%6, m.ActiveTab)
			}
			f := m.Render(150, 40)
			assertFrame(t, fmt.Sprintf("宽屏主栏 tab=%d", m.ActiveTab), f, 150, 40)
			assertContains(t, "主栏右切保持焦点", f, "←→ 切视图")
		}
		for _, want := range []int{5, 4, 3, 2, 1, 0} {
			if want%2 == 1 {
				sendSpecialKey(m, tea.KeyLeft, 0)
			} else {
				sendKey(m, 'h')
			}
			if m.ActiveTab != want {
				t.Fatalf("主栏反向切子标签期望 %d，实际 %d", want, m.ActiveTab)
			}
		}

		// paneMain 内 ↑/↓/j/k 切换主列表条目
		sendSpecialKey(m, tea.KeyDown, 0)
		assertContains(t, "主栏向下选条目", m.Render(150, 40), "ag-a2", "builder")
		sendSpecialKey(m, tea.KeyUp, 0)
		assertContains(t, "主栏向上选条目", m.Render(150, 40), "ag-a1", "coordinator")

		// Tab -> paneDetail：右栏按 ←/→/h/l 严禁跳出右栏，↑/↓/j/k 在右栏内部滚动
		sendSpecialKey(m, tea.KeyTab, 0)
		detailFrame := m.Render(150, 22) // 较矮高度确保右栏 Agent 详情可滚动
		assertFrame(t, "宽屏右详情栏", detailFrame, 150, 22)
		assertContains(t, "右栏底栏提示", detailFrame, "Tab 切大块", "↑↓ 滚动")
		assertNotContains(t, "右栏不展示切视图", detailFrame, "←→ 切视图", "←→ Swarms/Nodes")

		prevTab, prevSwarm := m.ActiveTab, m.SelectedSwarm
		for _, op := range []func(){
			func() { sendSpecialKey(m, tea.KeyLeft, 0) },
			func() { sendSpecialKey(m, tea.KeyRight, 0) },
			func() { sendKey(m, 'h') },
			func() { sendKey(m, 'l') },
		} {
			op()
			if m.ActiveTab != prevTab || m.SelectedSwarm != prevSwarm {
				t.Fatalf("右详情栏按左右键不得切主视图或切群: tab=%d swarm=%q", m.ActiveTab, m.SelectedSwarm)
			}
			assertContains(t, "右栏左右键保持焦点", m.Render(150, 22), "↑↓ 滚动")
		}

		beforeRight := cutColumns(strings.Split(m.Render(150, 22), "\n"), 108, 150)
		assertContains(t, "右栏滚动前显示顶部待签提示", beforeRight, "ASK-2026")
		sendSpecialKey(m, tea.KeyDown, 0)
		sendKey(m, 'j')
		scrolledFrame := m.Render(150, 22)
		afterScrollDown := cutColumns(strings.Split(scrolledFrame, "\n"), 108, 150)
		if beforeRight == afterScrollDown {
			t.Fatalf("右详情栏按 ↓/j 应滚动详情内容:\n%s", afterScrollDown)
		}
		assertNotContains(t, "右栏下滚后首部待签提示滚出视口", afterScrollDown, "ASK-2026")
		assertContains(t, "右栏滚动不移动主列表光标", scrolledFrame, "▌● RUN coordinator", "1/2")
		sendSpecialKey(m, tea.KeyUp, 0)
		sendKey(m, 'k')
		afterScrollUp := cutColumns(strings.Split(m.Render(150, 22), "\n"), 108, 150)
		if beforeRight != afterScrollUp {
			t.Fatalf("右详情栏按 ↑/k 应滚回顶部")
		}

		// Tab -> paneSidebar：左栏按 ←/→/h/l 在 Swarms 与 Nodes 分区间切换且保持在 paneSidebar
		sendSpecialKey(m, tea.KeyTab, 0)
		sideFrame := m.Render(150, 40)
		assertFrame(t, "宽屏左栏", sideFrame, 150, 40)
		assertContains(t, "左栏初始显示 Swarm 详情与底栏", sideFrame, "Tab 切大块", "↑↓ 选择", "←→ Swarms/Nodes", "Swarm 详情")

		// 右键切到 Nodes 首条（node-local），不改 ActiveTab、不切 Swarm、焦点仍在左栏
		sendSpecialKey(m, tea.KeyRight, 0)
		nodeFrame := m.Render(150, 40)
		assertContains(t, "左栏右切至 Nodes 首条", nodeFrame, "节点详情", "node-local", "ONLINE", "←→ Swarms/Nodes")
		if m.ActiveTab != 0 || m.SelectedSwarm != "sw-alpha" {
			t.Fatalf("左栏切至 Nodes 不得改动主视图或当前 Swarm: tab=%d swarm=%q", m.ActiveTab, m.SelectedSwarm)
		}
		// 左栏内 ↓ 移到第二个 Node（node-gpu），记下记忆条
		sendSpecialKey(m, tea.KeyDown, 0)
		assertContains(t, "左栏向下移到第二个节点", m.Render(150, 40), "节点详情", "node-gpu", "OFFLINE")
		// 左键切回 Swarms（回到当前记忆 Swarm sw-alpha），焦点仍在左栏
		sendSpecialKey(m, tea.KeyLeft, 0)
		assertContains(t, "左栏左切回 Swarms", m.Render(150, 40), "Swarm 详情", "Alpha 核心重构", "←→ Swarms/Nodes")
		// 在 Swarms 内 ↓ 切至 sw-beta，再按 l 应回到记忆节点 node-gpu 且保持 sw-beta 不变
		sendSpecialKey(m, tea.KeyDown, 0)
		if m.SelectedSwarm != "sw-beta" {
			t.Fatalf("左栏在 Swarms 内向下应切至 sw-beta，实际 %q", m.SelectedSwarm)
		}
		sendKey(m, 'l')
		assertContains(t, "左栏按 l 切回记忆节点", m.Render(150, 40), "节点详情", "node-gpu", "OFFLINE", "←→ Swarms/Nodes")
		if m.SelectedSwarm != "sw-beta" {
			t.Fatalf("左栏切回 Nodes 不得改动已选 Swarm，实际 %q", m.SelectedSwarm)
		}
		sendKey(m, 'h')
		assertContains(t, "左栏按 h 切回已选 Swarm", m.Render(150, 40), "Swarm 详情", "Beta 联调", "←→ Swarms/Nodes")

		// Tab -> 回到 paneMain；Shift+Tab 反向回到 paneSidebar → paneDetail → paneMain
		sendSpecialKey(m, tea.KeyTab, 0)
		assertContains(t, "Tab 回到主栏", m.Render(150, 40), "←→ 切视图")
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		assertContains(t, "Shift+Tab 反向至左栏", m.Render(150, 40), "←→ Swarms/Nodes")
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		assertContains(t, "Shift+Tab 反向至右栏", m.Render(150, 40), "↑↓ 滚动")
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		assertContains(t, "Shift+Tab 反向回主栏", m.Render(150, 40), "←→ 切视图")
	})

	// 2. 中屏（100x32）：Tab/Shift+Tab 仅在 paneSidebar ⇄ paneMain 间切换，不进入 paneDetail
	t.Run("medium_two_pane_cycle", func(t *testing.T) {
		m := newModel(sampleSixViewSnapshot(), 100, 32)
		frame := m.Render(100, 32)
		assertFrame(t, "中屏主栏", frame, 100, 32)
		assertContains(t, "中屏主栏底栏", frame, "Tab 切大块", "↑↓ 选择", "←→ 切视图")

		sendSpecialKey(m, tea.KeyRight, 0)
		if m.ActiveTab != 1 {
			t.Fatalf("中屏主栏按 → 应切至 Board(1)，实际 %d", m.ActiveTab)
		}
		assertContains(t, "中屏主栏按 → 不跳大块", m.Render(100, 32), "←→ 切视图")

		sendSpecialKey(m, tea.KeyTab, 0)
		side := m.Render(100, 32)
		assertFrame(t, "中屏左栏", side, 100, 32)
		assertContains(t, "中屏 Tab 切左栏", side, "Tab 切大块", "←→ Swarms/Nodes", "Swarm 详情")

		sendSpecialKey(m, tea.KeyRight, 0)
		assertContains(t, "中屏左栏 → 切 Nodes", m.Render(100, 32), "节点详情", "←→ Swarms/Nodes")
		if m.ActiveTab != 1 {
			t.Fatalf("中屏左栏按 → 不得改变 ActiveTab，实际 %d", m.ActiveTab)
		}

		sendSpecialKey(m, tea.KeyTab, 0)
		assertContains(t, "中屏再按 Tab 回到主栏", m.Render(100, 32), "←→ 切视图")
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		assertContains(t, "中屏 Shift+Tab 切左栏", m.Render(100, 32), "←→ Swarms/Nodes")
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		assertContains(t, "中屏 Shift+Tab 回主栏", m.Render(100, 32), "←→ 切视图")
	})

	// 3. 窄屏（58x30）：单一大块 paneMain，Tab/Shift+Tab 保持在 paneMain 且不越权切子标签；←/→/h/l 负责切子标签
	t.Run("narrow_single_pane_tab_stays_arrows_switch_tabs", func(t *testing.T) {
		m := newModel(sampleSixViewSnapshot(), 58, 30)
		frame := m.Render(58, 30)
		assertFrame(t, "窄屏主栏", frame, 58, 30)
		assertContains(t, "窄屏底栏", frame, "↑↓ 选择", "←→ 切视图")
		assertNotContains(t, "窄屏不展示 Tab 切大块", frame, "Tab 切大块")

		sendSpecialKey(m, tea.KeyTab, 0)
		sendSpecialKey(m, tea.KeyTab, tea.ModShift)
		if m.ActiveTab != 0 {
			t.Fatalf("窄屏按 Tab/Shift+Tab 不得越权切换子标签，实际 ActiveTab=%d", m.ActiveTab)
		}

		sendSpecialKey(m, tea.KeyRight, 0)
		if m.ActiveTab != 1 {
			t.Fatalf("窄屏按 → 应切至 Board(1)，实际 %d", m.ActiveTab)
		}
		sendKey(m, 'h')
		sendKey(m, 'h')
		if m.ActiveTab != 5 {
			t.Fatalf("窄屏按两次 h 应循环至 Forum(5)，实际 %d", m.ActiveTab)
		}
		assertFrame(t, "窄屏 Forum 视图", m.Render(58, 30), 58, 30)
	})

	// 4. 左栏空分区稳态保护：仅 Swarms 或仅 Nodes 时按 ←/→/h/l 稳态保留且不跳出左栏
	t.Run("sidebar_empty_section_steady", func(t *testing.T) {
		onlySwarms := sampleSixViewSnapshot()
		onlySwarms.Nodes = nil
		m1 := newModel(onlySwarms, 150, 40)
		sendSpecialKey(m1, tea.KeyTab, tea.ModShift) // 进左栏
		for _, fn := range []func(){
			func() { sendSpecialKey(m1, tea.KeyRight, 0) },
			func() { sendSpecialKey(m1, tea.KeyLeft, 0) },
			func() { sendKey(m1, 'l') },
			func() { sendKey(m1, 'h') },
		} {
			fn()
			assertContains(t, "仅 Swarms 时左栏稳态", m1.Render(150, 40), "Swarm 详情", "←→ Swarms/Nodes")
			if m1.ActiveTab != 0 {
				t.Fatalf("左栏按左右键不得修改 ActiveTab")
			}
		}

		onlyNodes := sampleSixViewSnapshot()
		onlyNodes.Swarms = nil
		m2 := newModel(onlyNodes, 150, 40)
		sendSpecialKey(m2, tea.KeyTab, tea.ModShift) // 进左栏
		sendSpecialKey(m2, tea.KeyRight, 0)
		sendSpecialKey(m2, tea.KeyLeft, 0)
		assertContains(t, "仅 Nodes 时左栏稳态", m2.Render(150, 40), "节点详情", "←→ Swarms/Nodes")
	})

	// 5. ←/→ 切至 Rooms / Agents 时按需触发异步详情加载（与 1-6 一致）
	t.Run("arrows_trigger_async_detail_load_for_rooms_and_agents", func(t *testing.T) {
		snap := sampleSixViewSnapshot()
		rig := newTUIRig(t, &snap)
		m, stub := rig.model, rig.stub

		// 切到 Topology(4)，再按 → 进入 Rooms(5)，应触发 ReadMessages 拉取会议室状态
		sendKey(m, '4')
		settleUntil(t, m, sendSpecialKey(m, tea.KeyRight, 0), "右键进 Rooms 加载详情", frameHas(m, "立场正文在揭晓前保持密封"))
		if m.ActiveTab != 4 {
			t.Fatalf("从 Topology 按 → 应进入 Rooms(4)，实际 %d", m.ActiveTab)
		}
		stub.mu.Lock()
		roomsLoaded := slices.Contains(stub.roomReads, "room://hub-local/rm-tui/1")
		stub.mu.Unlock()
		if !roomsLoaded {
			t.Fatalf("按 → 进入 Rooms 应触发 ReadMessages 按需加载，实际 %v", stub.roomReads)
		}

		// 再按两次 → 经 Forum(6) 循环回 Agents(1)，应触发 ListAgentActivity 加载活动
		sendSpecialKey(m, tea.KeyRight, 0)
		settleUntil(t, m, sendSpecialKey(m, tea.KeyRight, 0), "右键回 Agents 加载活动", frameHas(m, "活动来自 ag-a1"))
		if m.ActiveTab != 0 {
			t.Fatalf("从 Forum 按 → 应循环回 Agents(0)，实际 %d", m.ActiveTab)
		}
	})

	// 6. ? 帮助浮层与三档宽度零溢出、Modal 专用键位保留
	t.Run("help_modal_and_modal_keys_preserved", func(t *testing.T) {
		for _, dim := range [][2]int{{58, 30}, {100, 32}, {150, 40}} {
			w, h := dim[0], dim[1]
			m := newModel(sampleSixViewSnapshot(), w, h)
			sendKey(m, '?')
			helpFrame := m.Render(w, h)
			assertFrame(t, fmt.Sprintf("帮助浮层 %dx%d", w, h), helpFrame, w, h)
			assertContains(t, "帮助浮层新键位说明", helpFrame, "Tab Shift+Tab", "↑ ↓ j k", "← → h l", "Swarms/Nodes")
		}

		// 审批 Modal 内 Tab / ← / → 仍切换批准/拒绝选项，不影响底层 ActiveTab
		m := newModel(sampleSixViewSnapshot(), 150, 40)
		sendKey(m, '3')
		sendKey(m, 'a')
		sendSpecialKey(m, tea.KeyRight, 0)
		assertContains(t, "审批 Modal 右键切拒绝", m.Render(150, 40), "✕ 拒绝")
		sendSpecialKey(m, tea.KeyTab, 0)
		assertContains(t, "审批 Modal Tab 切回批准", m.Render(150, 40), "✓ 批准")
		if m.ActiveTab != 2 {
			t.Fatalf("审批 Modal 内按 Tab/→ 不应改动底层 ActiveTab，实际 %d", m.ActiveTab)
		}
	})
}
