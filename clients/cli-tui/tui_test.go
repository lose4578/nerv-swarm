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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

	summaryDown     bool // 仅关闭全网摘要流，此时在线状态完全由当前蜂群的 TailScope 决定
	createdProjects []*nervv1.CreateProjectRequest
	startedSwarms   []*nervv1.StartSwarmRequest
	swarmCardID     string // 非空时 StartSwarm 要求先签字
	publishedTasks  []*nervv1alpha1.PublishTaskRequest
	updatedTasks    []*nervv1alpha1.UpdateTaskRequest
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

func tuiAccepted(key *nervv1.OpKey) *nervv1.OpResult {
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}
}

func (s *tuiActionStub) CreateProject(_ context.Context, req *connect.Request[nervv1.CreateProjectRequest]) (*connect.Response[nervv1.CreateProjectResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createdProjects = append(s.createdProjects, req.Msg)
	return connect.NewResponse(&nervv1.CreateProjectResponse{
		Result:  tuiAccepted(req.Msg.GetOpKey()),
		Project: &nervv1.Project{ProjectId: "proj-new", Name: req.Msg.GetName(), RepoIds: req.Msg.GetRepoIds()},
	}), nil
}

func (s *tuiActionStub) StartSwarm(_ context.Context, req *connect.Request[nervv1.StartSwarmRequest]) (*connect.Response[nervv1.StartSwarmResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startedSwarms = append(s.startedSwarms, req.Msg)
	if s.swarmCardID != "" {
		return connect.NewResponse(&nervv1.StartSwarmResponse{PendingCardId: s.swarmCardID}), nil
	}
	return connect.NewResponse(&nervv1.StartSwarmResponse{
		Result: tuiAccepted(req.Msg.GetOpKey()),
		Swarm:  &nervv1.Swarm{SwarmId: "sw-new", ProjectId: req.Msg.GetProjectId()},
	}), nil
}

func (s *tuiActionStub) PublishTask(_ context.Context, req *connect.Request[nervv1alpha1.PublishTaskRequest]) (*connect.Response[nervv1alpha1.PublishTaskResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishedTasks = append(s.publishedTasks, req.Msg)
	return connect.NewResponse(&nervv1alpha1.PublishTaskResponse{
		Result: tuiAccepted(req.Msg.GetOpKey()),
		Task:   &nervv1alpha1.SwarmTask{TaskId: "tk-new", SwarmId: req.Msg.GetSwarmId(), Title: req.Msg.GetTitle()},
	}), nil
}

func (s *tuiActionStub) UpdateTask(_ context.Context, req *connect.Request[nervv1alpha1.UpdateTaskRequest]) (*connect.Response[nervv1alpha1.UpdateTaskResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updatedTasks = append(s.updatedTasks, req.Msg)
	return connect.NewResponse(&nervv1alpha1.UpdateTaskResponse{
		Result: tuiAccepted(req.Msg.GetOpKey()),
		Task:   &nervv1alpha1.SwarmTask{TaskId: req.Msg.GetTaskId(), SwarmId: req.Msg.GetSwarmId(), Status: req.Msg.GetStatus()},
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
	avail := s.streamAvailable && !s.summaryDown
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
		Projects: []clitui.BoardProjectItem{
			{ProjectID: "proj-b", Name: "beta-lab"},
			{ProjectID: "proj-a", Name: "nerv", OwnerID: "human:alice", RepoPaths: []string{"/workspace/nerv"}, ForumScopeRef: "forum://hub-local/project.proj-a/1"},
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
				RequiredPresence: "SESSION_ONLY", ExpiresInSec: 300,
				RenderedParams: []clitui.BoardParamLine{{Label: "cmd", OldValue: "go vet ./...", NewValue: "go test ./..."}},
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

const tuiDMChannel = "dm.v2.61672d6131_61672d6132" // ag-a1 ↔ ag-a2

// sampleWorkbenchSnapshot 在基础快照上补齐多频道消息、三类讨论室、论坛帖与一个尚无成员的空群。
func sampleWorkbenchSnapshot() clitui.BoardSnapshot {
	snap := sampleRichBoardSnapshot()
	snap.Swarms = append(snap.Swarms, clitui.BoardSwarmItem{SwarmID: "swarm_empty_with_a_very_long_identifier_0001", ProjectID: "proj-c", Title: "尚未拉起成员的空群"})
	snap.Nodes[0].RelayRegion = "ap-east"
	snap.Agents[0].Effort, snap.Agents[0].PermissionMode, snap.Agents[0].OwnershipMode = "high", "AUTO_WORKSPACE", "SPAWNED"
	snap.Agents[0].WorkDir = "/home/dev/nerv"
	snap.Messages = append(snap.Messages,
		clitui.BoardMessageItem{Seq: 12, Channel: "design", From: "ag-a1", Intent: "MESSAGE", Body: "@builder [REVIEW] 请复核拓扑连线", Mentions: []string{"ag-a2"}, CreatedAt: "2026-12-29T05:29:10Z"},
		clitui.BoardMessageItem{Seq: 13, Channel: "design", From: "ag-a1", Intent: "MESSAGE", Body: "@builder [BLOCKED] 等待契约冻结", Mentions: []string{"ag-a2"}, CreatedAt: "2026-12-29T05:29:20Z"},
		clitui.BoardMessageItem{Seq: 14, Channel: tuiDMChannel, From: "ag-a2", Intent: "MESSAGE", Body: "私信同步：" + strings.Repeat("长正文必须完整折行展示不得硬切，", 8) + "\n全文到此结束", CreatedAt: "2026-12-29T05:29:30Z", EventURI: "board://hub-local/sw-alpha/1/14"},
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

func settleUntil(t *testing.T, m *clitui.BoardTUIModel, cmd tea.Cmd, what string, done func() bool) {
	t.Helper()
	pump(t, m, make(chan tea.Msg, 256), cmd, what, done)
}

// pump 像 Bubble Tea 运行时一样并发执行命令并回灌消息，直至条件成立；超时即失败。
// 同一个 msgs 可跨多次调用复用，前一步尚未处理的消息会留到下一步继续处理。
func pump(t *testing.T, m *clitui.BoardTUIModel, msgs chan tea.Msg, cmd tea.Cmd, what string, done func() bool) {
	t.Helper()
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

func colOfSubstring(line, sub string) int {
	plain := stripANSISeq(line)
	idx := strings.Index(plain, sub)
	if idx < 0 {
		return -1
	}
	return testVisibleCols(plain[:idx])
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

// ---------- 按键、渲染与断言工具 ----------

var namedKeys = map[string]tea.KeyPressMsg{
	"enter": {Code: tea.KeyEnter}, "esc": {Code: tea.KeyEsc}, "tab": {Code: tea.KeyTab}, "shift+tab": {Code: tea.KeyTab, Mod: tea.ModShift},
	"left": {Code: tea.KeyLeft}, "right": {Code: tea.KeyRight}, "up": {Code: tea.KeyUp}, "down": {Code: tea.KeyDown},
	"home": {Code: tea.KeyHome}, "end": {Code: tea.KeyEnd}, "pgdown": {Code: tea.KeyPgDown},
	"ctrl+s": {Code: 's', Mod: tea.ModCtrl}, "ctrl+k": {Code: 'k', Mod: tea.ModCtrl}, "ctrl+u": {Code: 'u', Mod: tea.ModCtrl},
	"space": {Code: tea.KeySpace, Text: " "},
}

// press 依次发送按键：表内名称视为功能键，其余按字符逐个输入；返回最后一次按键产生的命令。
func press(m *clitui.BoardTUIModel, keys ...string) (cmd tea.Cmd) {
	for _, k := range keys {
		if msg, ok := namedKeys[k]; ok {
			_, cmd = m.Update(msg)
			continue
		}
		for _, r := range k {
			cmd = sendKey(m, r)
		}
	}
	return cmd
}

func wheel(m *clitui.BoardTUIModel, x, y, times int) {
	for range times {
		_, _ = m.Update(tea.MouseWheelMsg{X: x, Y: y, Button: tea.MouseWheelDown})
	}
}

func clickAt(m *clitui.BoardTUIModel, x, y int) tea.Cmd {
	_, cmd := m.Update(tea.MouseClickMsg{X: x, Y: y, Button: tea.MouseLeft})
	return cmd
}

// frameDims 是必须零溢出的四档标准终端尺寸：两档宽屏、一档中屏、一档窄屏。
var frameDims = [][2]int{{150, 40}, {120, 32}, {100, 32}, {58, 30}}

// 150×40 下三栏的横向范围。
const (
	sideFrom, sideTo     = 0, 31
	mainFrom, mainTo     = 32, 107
	detailFrom, detailTo = 108, 150
)

func pane(m *clitui.BoardTUIModel, from, to int) string {
	return cutColumns(strings.Split(m.Render(150, 40), "\n"), from, to)
}

func sidePane(m *clitui.BoardTUIModel) string   { return pane(m, sideFrom, sideTo) }
func mainPane(m *clitui.BoardTUIModel) string   { return pane(m, mainFrom, mainTo) }
func detailPane(m *clitui.BoardTUIModel) string { return pane(m, detailFrom, detailTo) }

// newModel 构造不连接服务端的纯模型。
func newModel(snap clitui.BoardSnapshot, swarm string) *clitui.BoardTUIModel {
	m := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, swarm)
	m.ApplySnapshot(snap, nil)
	_ = m.Render(150, 40)
	return m
}

// lockedBuffer 供测试在界面仍在运行时安全读取已输出的画面。
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("等待「%s」超时", what)
		}
	}
}

// tuiRig 是连接真实 ConnectRPC 假后端的模型；快照刷新始终返回 snap 的最新内容。
type tuiRig struct {
	stub    *tuiActionStub
	model   *clitui.BoardTUIModel
	opened  chan string // 命令协程打开的网址，经通道交回测试协程
	focused chan string // 请求跳转终端的成员 ID
	msgs    chan tea.Msg
	mu      *sync.Mutex
	snap    *clitui.BoardSnapshot
}

func newTUIRig(t *testing.T, snap clitui.BoardSnapshot) tuiRig {
	t.Helper()
	stub := newTUIActionStub()
	ts := httptest.NewServer(stub.handler())
	t.Cleanup(ts.Close)
	g := clitui.GlobalConfig{Endpoint: ts.URL, Issuer: "hub-local", Subject: "human:alice", Owner: "human:alice", ClientID: "nervctl-test"}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	r := tuiRig{stub: stub, opened: make(chan string, 16), focused: make(chan string, 16), msgs: make(chan tea.Msg, 256), mu: &sync.Mutex{}, snap: &snap}
	r.model = clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Host: clitui.TermHostInfo{Kind: clitui.TermHostHerdr}, Clients: clients, Global: g, InitialSwarm: "sw-alpha", Cwd: "/workspace/nerv",
		FetchFn: func(context.Context, string) (clitui.BoardSnapshot, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			return *r.snap, nil
		},
		OpenURLFn:        func(u string) error { r.opened <- u; return nil },
		OnFocusAgentPane: func(ag clitui.BoardAgentItem) error { r.focused <- ag.AgentID; return nil },
	})
	r.model.ApplySnapshot(snap, nil)
	_ = r.model.Render(150, 40)
	return r
}

// edit 修改后续刷新将返回的快照。
func (r tuiRig) edit(fn func(snap *clitui.BoardSnapshot)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn(r.snap)
}

// submit 发送按键并等待画面出现指定文字，期间像真实运行时一样执行全部命令。
func (r tuiRig) submit(t *testing.T, want string, keys ...string) {
	t.Helper()
	r.settle(t, press(r.model, keys...), want, frameHas(r.model, want))
}

func (r tuiRig) settle(t *testing.T, cmd tea.Cmd, what string, done func() bool) {
	t.Helper()
	pump(t, r.model, r.msgs, cmd, what, done)
}

// seen 在持锁状态下检查假后端已收到的请求。
func (r tuiRig) seen(check func(s *tuiActionStub)) {
	r.stub.mu.Lock()
	defer r.stub.mu.Unlock()
	check(r.stub)
}

func (r tuiRig) openedURL(t *testing.T, cmd tea.Cmd) string {
	t.Helper()
	r.settle(t, cmd, "打开浏览器", func() bool { return len(r.opened) > 0 })
	return <-r.opened
}

// ---------- 整帧尺寸：全部视图与悬浮卡 ----------

// TestTUIEveryViewZeroOverflow 验证项目主页与四视图在四档尺寸、深浅主题下行数精确、零超宽、零私有区字符，且中文标签不被截断。
func TestTUIEveryViewZeroOverflow(t *testing.T) {
	t.Parallel()
	views := []struct {
		name string
		keys []string
		want []string
	}{
		{"成员", []string{"1"}, []string{"状态", "名称", "● 运行", "▲ 阻塞", "coordinator", "builder", "[g] 本群协作星图"}},
		{"聊天", []string{"2"}, []string{"#全部 5", "#主频道", "[完成]", "[受阻]", "[待评审]", "@builder"}},
		{"审批与任务", []string{"3"}, []string{"3 张待你确认", "DIR-1001", "待同意", "SOV-9999", "需签字", "ASK-2026", "提问", "进行中", "阻塞"}},
		{"讨论室", []string{"4"}, []string{"● 进行中", "✕ 已关闭", "盲评", "自由讨论", "历史方案归档"}},
	}
	snap := sampleWorkbenchSnapshot()
	for _, light := range []bool{false, true} {
		for _, dim := range frameDims {
			w, h := dim[0], dim[1]
			for _, v := range views {
				name := fmt.Sprintf("%s（浅色=%t）", v.name, light)
				m := newModel(snap, "sw-alpha")
				if light {
					_, _ = m.Update(tea.BackgroundColorMsg{Color: color.White})
				}
				_ = m.Render(w, h)
				press(m, v.keys...)
				frame := m.Render(w, h)
				assertFrame(t, name, frame, w, h)
				assertContains(t, name, frame, append(v.want, "1 成员", "2 聊天", "3 审批与任务 ▲3", "4 讨论室", "sw-alpha")...)

				empty := newModel(clitui.BoardSnapshot{UpdatedAt: "2026-12-29T05:30:00Z"}, "")
				press(empty, v.keys...)
				assertFrame(t, v.name+" 空快照", empty.Render(w, h), w, h)
			}
			home := newModel(endedSnapshot(), "")
			frame := home.Render(w, h)
			assertFrame(t, "项目主页", frame, w, h)
			assertContains(t, "项目主页", frame, "nerv", "[当前目录]", "没有正在进行的蜂群", "[N] 在此项目发起新蜂群", "[M] 打开全局总览图", "[F] 打开广场论坛")
		}
	}
}

// TestTUIEveryCardZeroOverflow 逐一打开全部 Z=+1 大卡与 Z=+2 表单，验证四档标准尺寸与极小尺寸下零溢出，且正文滚到底后完整可读。
func TestTUIEveryCardZeroOverflow(t *testing.T) {
	t.Parallel()
	cards := []struct {
		crumb string
		keys  []string
		want  string
	}{
		{"全局总览图", []string{"M"}, "未托管区"},
		{"全局总览图", []string{"M", "right"}, "可用 Harness"},
		{"广场论坛", []string{"F"}, "TUI polish notes"},
		{"待审批中心", []string{"I"}, "第 1 / 3 张"},
		{"待审批中心", []string{"I", "right"}, "必须到浏览器签字"},
		{"操作菜单", []string{"space"}, "创建与全局"},
		{"快捷键帮助", []string{"?"}, "滚轮只滚动指针所在的那一块"},
		{"本群协作星图", []string{"g"}, "coordinator ──(3)──▶ builder"},
		{"详情：coordinator", []string{"enter"}, "由 NERV 拉起"},
		{"详情：#14", []string{"2", "enter"}, "全文到此结束"},
		{"讨论室：TUI 视觉评审", []string{"4", "enter"}, "盲评收稿中"},
		{"讨论室：接口冻结节奏讨论", []string{"4", "j", "enter"}, "全部发言"},
		{"详情：构建 Charm", []string{"3", "jjj", "enter"}, "负责人"},
		{"查卡顿原因：coordinator", []string{"e"}, "正在分析"},
		{"新建项目 / 发起蜂群", []string{"N"}, "配置档"},
		{"新建项目 / 发起蜂群", []string{"N", "right"}, "本地目录"},
		{"发消息", []string{"m"}, "正文"},
		{"添加 AI 成员", []string{"n"}, "初始任务"},
		{"发指令给 coordinator", []string{"s"}, "指令"},
		{"停掉 coordinator 的本轮工作", []string{"c"}, "成员本身会保留"},
		{"重启 coordinator", []string{"R"}, "交接记录"},
		{"终止 coordinator", []string{"x"}, "此操作无法撤销"},
		{"紧急停止整个蜂群", []string{"X"}, "全部成员会立刻停下"},
		{"解除停止", []string{"U"}, "停止代次"},
		{"同意 DIR-1001", []string{"3", "a"}, "备注"},
		{"拒绝 DIR-1001", []string{"I", "d"}, "备注"},
		{"回答 ASK-2026", []string{"3", "jja"}, "是否保留旧配置文件兼容层"},
		{"新建任务", []string{"3", "n"}, "优先级"},
		{"改任务状态", []string{"3", "jjj", "t"}, "已取消"},
		{"提交第 1 轮盲评", []string{"4", "m"}, "只能提交一次"},
		{"发言", []string{"4", "j", "enter", "m"}, "想说什么"},
		{"新建讨论室", []string{"4", "n"}, "独立盲评"},
		{"沉淀到论坛", []string{"4", "j", "enter", "p"}, "目标论坛"},
		{"发布新帖", []string{"F", "n"}, "引用"},
	}
	snap := sampleWorkbenchSnapshot()
	for _, dim := range frameDims {
		t.Run(fmt.Sprintf("%dx%d", dim[0], dim[1]), func(t *testing.T) {
			t.Parallel()
			w, h := dim[0], dim[1]
			for _, c := range cards {
				name := strings.Join(c.keys, " ") + " → " + c.crumb
				m := newModel(snap, "sw-alpha")
				_ = m.Render(w, h)
				press(m, c.keys...)
				frame := m.Render(w, h)
				assertFrame(t, name, frame, w, h)
				assertContains(t, name, frame, "[Esc 返回]", "[Esc 返回上一层]", truncated(c.crumb, w))
				// 内容超出一屏时逐行下移，正文任何部分都必须能看到
				for range 80 {
					if strings.Contains(stripANSISeq(m.Render(w, h)), c.want) {
						break
					}
					press(m, "down")
				}
				assertContains(t, name, m.Render(w, h), c.want)
				assertFrame(t, name+"（极小尺寸）", m.Render(40, 14), 40, 14)
			}
		})
	}
}

// truncated 返回窄屏下仍必定完整可见的面包屑末级前缀。
func truncated(crumb string, w int) string {
	if r := []rune(crumb); w < 86 && len(r) > 10 {
		return string(r[:10])
	}
	return crumb
}

// TestTUILayoutTiersAndTopBar 验证三档布局的栏目取舍、顶栏胶囊的长短文案与 6–7 项减负底栏。
func TestTUILayoutTiersAndTopBar(t *testing.T) {
	t.Parallel()
	m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	for _, w := range []int{150, 120} {
		frame := m.Render(w, 36)
		assertContains(t, "宽屏", frame, "◆ NERV", "[herdr]", "[M 全局总览 · 节点 1/2]", "[F 广场论坛]", "[I ▲3 待你确认]", "○ 轮询",
			"项目与蜂群", "成员详情", "+ [N] 新建项目 / 发起蜂群", "Tab 切大块", "↑↓ 选条目", "←→ 切标签", "Enter 深入", "Space 操作菜单", "M 全局总览", "? 帮助")
	}
	medium := m.Render(100, 32)
	assertContains(t, "中屏", medium, "项目与蜂群", "3 审批与任务 ▲3", "成员详情", "Enter 深入")

	narrow := m.Render(58, 30)
	assertContains(t, "窄屏", narrow, "[M 总览]", "[F 论坛]", "[I ▲3]", "‹ nerv / Alpha 核心重构 (1/3) ›", "1 成员", "2 聊天", "3 审批", "4 讨论室", "Space 操作菜单", "? 帮助")
	assertNotContains(t, "窄屏", narrow, "项目与蜂群", "Tab 切大块", "帮助…")

	quiet := sampleWorkbenchSnapshot()
	quiet.Summary.PendingCards, quiet.Summary.NodesTotal, quiet.InboxCards, quiet.Nodes = 0, 0, nil, nil
	frame := newModel(quiet, "sw-alpha").Render(150, 40)
	assertContains(t, "无节点无待审批", frame, "[M 全局总览]")
	assertNotContains(t, "无节点无待审批", frame, "待你确认", "[I ")
	// 节点已整体升格到全局总览图，左栏只剩项目与蜂群
	assertNotContains(t, "左栏", sidePane(m), "node-local", "node-gpu")
}

// ---------- Z=0：项目树、默认落地与 X/Y 轴 ----------

// treeSnapshot 含一个当前目录项目（1 个运行群、1 个新空群、2 个已结束群）与一个其他项目。
func treeSnapshot() clitui.BoardSnapshot {
	return clitui.BoardSnapshot{
		UpdatedAt: "2026-12-29T05:30:00Z",
		Projects: []clitui.BoardProjectItem{
			{ProjectID: "p-lab", Name: "lab"},
			{ProjectID: "p-nerv", Name: "nerv", OwnerID: "human:alice", RepoPaths: []string{"/workspace/nerv"}, ForumScopeRef: "forum://hub-local/project.p-nerv/1"},
		},
		Swarms: []clitui.BoardSwarmItem{
			{SwarmID: "sw-old-1", ProjectID: "p-nerv", Title: "旧测试群甲", DeadAgents: 2, CWDMatched: true},
			{SwarmID: "sw-old-2", ProjectID: "p-nerv", Title: "旧测试群乙", DeadAgents: 1, CWDMatched: true},
			{SwarmID: "sw-run", ProjectID: "p-nerv", Title: "终端重构", WorkingAgents: 1, CWDMatched: true},
			{SwarmID: "sw-new-empty", ProjectID: "p-nerv", Title: "刚发起的空群", CWDMatched: true},
			{SwarmID: "sw-lab", ProjectID: "p-lab", Title: "实验联调", WaitingAgents: 1},
		},
		Agents: []clitui.BoardAgentItem{
			{AgentID: "ag-run", SwarmID: "sw-run", Name: "runner", Role: "worker", Harness: "claude", State: "RUNNING"},
			{AgentID: "ag-lab", SwarmID: "sw-lab", Name: "labber", Role: "worker", Harness: "codex", State: "WAITING"},
		},
	}
}

// endedSnapshot 的当前目录项目名下全部是已结束旧群。
func endedSnapshot() clitui.BoardSnapshot {
	snap := treeSnapshot()
	snap.Swarms = append(snap.Swarms[:2:2], snap.Swarms[4])
	return snap
}

// TestTUIProjectTreeDefaultLanding 验证首次落点：当前目录项目的活跃群 → 当前目录项目行 → 其他活跃群 → 首个项目行，绝不落在已结束旧群。
func TestTUIProjectTreeDefaultLanding(t *testing.T) {
	t.Parallel()
	without := func(ids ...string) func() clitui.BoardSnapshot {
		return func() clitui.BoardSnapshot {
			snap := treeSnapshot()
			snap.Swarms = slices.DeleteFunc(snap.Swarms, func(sw clitui.BoardSwarmItem) bool { return slices.Contains(ids, sw.SwarmID) })
			return snap
		}
	}
	noCWD := func() clitui.BoardSnapshot {
		snap := treeSnapshot()
		for i := range snap.Swarms {
			snap.Swarms[i].CWDMatched = false
		}
		return snap
	}
	allDead := func() clitui.BoardSnapshot {
		snap := noCWD()
		for i := range snap.Swarms {
			snap.Swarms[i].WorkingAgents, snap.Swarms[i].WaitingAgents, snap.Swarms[i].DeadAgents = 0, 0, 1
		}
		return snap
	}
	deadByAgents := func() clitui.BoardSnapshot { // 旧数据源没有 dead_agents 计数，只能从成员状态判定
		snap := without("sw-old-1", "sw-old-2", "sw-new-empty")()
		snap.Swarms[0].WorkingAgents = 0
		snap.Agents[0].State = "DEAD"
		return snap
	}
	for _, tc := range []struct {
		name, request string
		snap          func() clitui.BoardSnapshot
		swarm         string
		want, ban     []string
	}{
		{"当前目录项目的首个活跃群", "", treeSnapshot, "sw-run", []string{"▾ nerv [当前]", "终端重构", "刚发起的空群", "▸ 已结束 (2)", "▸ lab"}, []string{"旧测试群甲", "实验联调"}},
		{"从未拉起成员的新群算活跃", "", without("sw-run"), "sw-new-empty", []string{"刚发起的空群", "▸ 已结束 (2)"}, []string{"旧测试群甲"}},
		{"当前目录项目全是旧群时停在项目行", "", endedSnapshot, "", []string{"▾ nerv [当前]", "▸ 已结束 (2)", "▸ lab"}, []string{"旧测试群甲"}},
		{"仅凭成员状态也能识别已结束", "", deadByAgents, "", []string{"▸ 已结束 (1)"}, []string{"终端重构"}},
		{"没有匹配当前目录的项目", "", noCWD, "sw-lab", []string{"▾ lab", "实验联调", "▸ nerv"}, []string{"[当前]"}},
		{"全网没有活跃群时落在首个项目行", "", allDead, "", []string{"▾ lab", "▸ 已结束 (1)", "▸ nerv"}, []string{"实验联调"}},
		{"显式指定已结束群时照常定位", "sw-old-2", treeSnapshot, "sw-old-2", []string{"▾ 已结束 (2)", "旧测试群乙"}, nil},
		{"指定的群不存在时回到默认落点", "sw-ghost", treeSnapshot, "sw-run", []string{"终端重构"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newModel(tc.snap(), tc.request)
			if m.SelectedSwarm != tc.swarm {
				t.Fatalf("应落在蜂群 %q，实际 %q:\n%s", tc.swarm, m.SelectedSwarm, sidePane(m))
			}
			assertContains(t, "左栏", sidePane(m), tc.want...)
			assertNotContains(t, "左栏", sidePane(m), tc.ban...)
			if tc.request == "sw-ghost" {
				assertContains(t, "提示", m.Render(150, 40), "找不到指定的蜂群 sw-ghost")
			}
		})
	}

	// 落地只发生一次：刷新不得改变用户的选择；所选群转为已结束时仍保持选中并展开分组
	m := newModel(treeSnapshot(), "")
	press(m, "]")
	if m.SelectedSwarm != "sw-new-empty" {
		t.Fatalf("] 应切到下一个工作区，实际 %q", m.SelectedSwarm)
	}
	next := treeSnapshot()
	next.Swarms[3].DeadAgents = 1
	m.ApplySnapshot(next, nil)
	if m.SelectedSwarm != "sw-new-empty" {
		t.Fatalf("刷新后应保持选中，实际 %q", m.SelectedSwarm)
	}
	assertContains(t, "所选群结束后", sidePane(m), "▾ 已结束 (3)", "刚发起的空群")
	m.ApplySnapshot(endedSnapshot(), nil)
	if m.SelectedSwarm != "" {
		t.Fatalf("所选群被移除后应重新落地到项目行，实际 %q", m.SelectedSwarm)
	}
}

// TestTUIProjectTreeFoldAndNavigate 验证左栏 ←/→/Enter/点击的折叠、展开与进出规则，焦点始终留在左栏。
func TestTUIProjectTreeFoldAndNavigate(t *testing.T) {
	t.Parallel()
	m := newModel(treeSnapshot(), "")
	press(m, "shift+tab")
	step := func(key, swarm string, wants ...string) {
		t.Helper()
		press(m, key)
		if m.SelectedSwarm != swarm {
			t.Fatalf("按 %s 后应选中 %q，实际 %q:\n%s", key, swarm, m.SelectedSwarm, sidePane(m))
		}
		assertContains(t, "按 "+key, sidePane(m), wants...)
		assertContains(t, "按 "+key+" 后焦点", m.Render(150, 40), "←→ 折叠展开")
	}
	step("right", "sw-run", "▌  ● 终端重构") // 蜂群行上 → 稳态不动
	step("left", "", "▌▾ nerv [当前]")     // 回到所属项目
	step("left", "", "▌▸ nerv [当前]")     // 折叠
	assertNotContains(t, "折叠后", sidePane(m), "终端重构", "已结束")
	step("left", "", "▌▸ nerv [当前]")
	step("right", "", "▌▾ nerv [当前]", "终端重构")
	step("right", "sw-run", "▌  ● 终端重构")
	step("j", "sw-new-empty", "刚发起的空群")
	step("down", "", "▌  ▸ 已结束 (2)")
	assertContains(t, "已结束分组的主页", mainPane(m), "已结束的蜂群", "旧测试群甲", "旧测试群乙")
	step("right", "", "▌  ▾ 已结束 (2)", "旧测试群甲")
	step("l", "sw-old-1", "▌  ✕ 旧测试群甲")
	step("h", "", "▌  ▾ 已结束 (2)")
	step("left", "", "▌  ▸ 已结束 (2)")
	step("enter", "", "▌  ▾ 已结束 (2)", "旧测试群乙")
	step("enter", "", "▌  ▸ 已结束 (2)")
	step("left", "", "▌▾ nerv [当前]")
	step("end", "", "▌▸ lab")
	step("enter", "", "▌▾ lab", "实验联调")
	step("right", "sw-lab", "▌  ◐ 实验联调")
	step("home", "", "▌▾ nerv [当前]")

	clickText(t, m, 150, 40, "已结束 (2)")
	assertContains(t, "点击展开分组", sidePane(m), "▾ 已结束 (2)", "旧测试群甲")
	clickText(t, m, 150, 40, "已结束 (2)")
	assertContains(t, "再次点击折叠分组", sidePane(m), "▸ 已结束 (2)")
	clickText(t, m, 150, 40, "刚发起的空群")
	if m.SelectedSwarm != "sw-new-empty" {
		t.Fatalf("点击蜂群行应切换过去，实际 %q", m.SelectedSwarm)
	}

	// 主页按钮作用于中栏列表：Enter 进入所选蜂群
	press(m, "home")
	clickText(t, m, 150, 40, "[Enter] 展开蜂群")
	if m.SelectedSwarm != "sw-run" {
		t.Fatalf("点击「展开蜂群」应进入列表中的首个蜂群，实际 %q", m.SelectedSwarm)
	}
}

// TestTUIFocusTabAndInnerArrows 验证 Tab 专职切大块、←/→ 只在大块内部生效，三档宽度各自稳态。
func TestTUIFocusTabAndInnerArrows(t *testing.T) {
	t.Parallel()
	const inMain, inSide, inDetail = "←→ 切标签", "←→ 折叠展开", "↑↓ 滚动"
	at := func(w, h int) *clitui.BoardTUIModel {
		m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
		_, _ = m.Update(tea.WindowSizeMsg{Width: w, Height: h})
		return m
	}
	walk := func(m *clitui.BoardTUIModel, w, h int, key string, focuses ...string) {
		t.Helper()
		for _, want := range focuses {
			press(m, key)
			assertContains(t, fmt.Sprintf("%dx%d 按 %s", w, h, key), m.Render(w, h), want)
		}
	}

	m := at(150, 40)
	walk(m, 150, 40, "tab", inDetail, inSide, inMain)
	walk(m, 150, 40, "shift+tab", inSide, inDetail, inMain)
	for i, key := range []string{"right", "l", "right", "l", "left", "h", "left", "h"} { // 四视图正反各循环一周
		press(m, key)
		if want := []int{1, 2, 3, 0, 3, 2, 1, 0}[i]; m.ActiveTab != want {
			t.Fatalf("第 %d 次按 %s 应停在视图 %d，实际 %d", i+1, key, want, m.ActiveTab)
		}
		assertContains(t, "中栏切标签", m.Render(150, 40), inMain)
	}

	// 右栏：左右键稳态不动，上下键只滚动详情
	press(m, "tab")
	detail := func() string { return cutColumns(strings.Split(m.Render(150, 22), "\n"), detailFrom, detailTo) }
	before := detail()
	press(m, "left", "right", "h", "l")
	if m.ActiveTab != 0 || m.SelectedSwarm != "sw-alpha" || detail() != before {
		t.Fatalf("右栏按左右键不得有任何改变: tab=%d swarm=%q", m.ActiveTab, m.SelectedSwarm)
	}
	press(m, "down", "j")
	if detail() == before {
		t.Fatalf("右栏按 ↓/j 应滚动详情:\n%s", before)
	}
	assertContains(t, "右栏滚动不移动中栏光标", m.Render(150, 22), "▌● 运行 coordinator", "1/2")
	press(m, "up", "k")
	if detail() != before {
		t.Fatal("右栏按 ↑/k 应滚回顶部")
	}

	// 项目行：中栏左右键稳态，数字键给出指引
	home := newModel(endedSnapshot(), "")
	frame := home.Render(150, 40)
	press(home, "right", "left", "l", "h")
	if home.Render(150, 40) != frame {
		t.Fatal("选中项目行时，中栏左右键不得改变画面")
	}
	press(home, "2")
	assertContains(t, "项目行按数字键", home.Render(150, 40), "请先在左栏选中一个蜂群")

	mid := at(100, 32)
	walk(mid, 100, 32, "tab", inSide, inMain)
	walk(mid, 100, 32, "shift+tab", inSide, inMain)

	narrow := at(58, 30)
	walk(narrow, 58, 30, "tab", inMain, inMain)
	press(narrow, "shift+tab", "right")
	if narrow.ActiveTab != 1 {
		t.Fatalf("窄屏按 → 应切到聊天，实际 %d", narrow.ActiveTab)
	}

	// Home / End 在列表首尾间跳转；成员页的 g 打开星图，其他视图的 g / G 跳首尾
	press(m, "tab", "tab", "end")
	assertContains(t, "End", mainPane(m), "2/2")
	press(m, "home")
	assertContains(t, "Home", mainPane(m), "1/2")
	press(m, "3", "G")
	assertContains(t, "G", mainPane(m), "5/5")
	press(m, "g")
	assertContains(t, "g", mainPane(m), "1/5")
	assertNotContains(t, "审批页按 g", m.Render(150, 40), "本群协作星图")
}

// TestTUIGuideCards 验证四视图与项目主页的空态都给出圆角引导卡与可照做的下一步。
func TestTUIGuideCards(t *testing.T) {
	t.Parallel()
	m := newModel(treeSnapshot(), "sw-new-empty")
	for i, wants := range [][]string{
		{"这个蜂群还没有成员", "按 n 添加 AI 成员", "或按 Space 打开操作菜单"},
		{"这个蜂群还没有聊天消息", "按 m 发一条消息"},
		{"没有待审批的事项，也没有任务", "按 n 新建任务"},
		{"这个项目还没有讨论室", "按 n 新建讨论室"},
	} {
		press(m, fmt.Sprint(i+1))
		for _, dim := range frameDims {
			assertContains(t, "引导卡", m.Render(dim[0], dim[1]), append(wants, "╭─ 新手引导")...)
		}
	}
	assertContains(t, "没有活跃蜂群的项目", newModel(endedSnapshot(), "").Render(150, 40), "╭─ 新手引导", "按 N 在此项目发起新蜂群")
	assertContains(t, "没有任何项目", newModel(clitui.BoardSnapshot{UpdatedAt: "2026-12-29T05:30:00Z"}, "").Render(150, 40), "╭─ 新手引导", "按 N 创建第一个项目")
}

// ---------- 鼠标 ----------

// TestTUIMouseHitBoxes 验证四档尺寸下顶栏胶囊、标签与切换条的点击区与画面同步，滚轮只滚动悬停面板。
func TestTUIMouseHitBoxes(t *testing.T) {
	t.Parallel()
	snap := sampleWorkbenchSnapshot()
	for i := range 60 {
		snap.Agents = append(snap.Agents, clitui.BoardAgentItem{AgentID: fmt.Sprintf("ag-x%02d", i), SwarmID: "sw-alpha", Name: fmt.Sprintf("extra-%02d", i), Role: "worker", Harness: "claude", NodeID: "node-local", State: "WAITING"})
	}
	for _, dim := range frameDims {
		w, h := dim[0], dim[1]
		m := newModel(snap, "sw-alpha")
		for _, tab := range []int{3, 0, 2, 1} {
			clickText(t, m, w, h, []string{"1 成员", "2 聊天", "3 审批", "4 讨论室"}[tab])
			if m.ActiveTab != tab {
				t.Fatalf("(%dx%d) 点击第 %d 个标签后 ActiveTab=%d", w, h, tab+1, m.ActiveTab)
			}
		}
		for pill, crumb := range map[string]string{"[M ": "全局总览图", "[F ": "广场论坛", "[I ▲3": "待审批中心"} {
			clickText(t, m, w, h, pill)
			assertContains(t, "点击顶栏 "+pill, m.Render(w, h), "工作台 › "+crumb)
			clickText(t, m, w, h, "[Esc 返回]")
			assertNotContains(t, "点击右上角返回", m.Render(w, h), "工作台 › ")
		}
		clickText(t, m, w, h, "? 帮助")
		assertContains(t, "点击底栏", m.Render(w, h), "快捷键帮助")
	}
	narrow := newModel(snap, "sw-alpha")
	clickText(t, narrow, 58, 30, "›")
	if narrow.SelectedSwarm != "sw-beta" {
		t.Fatalf("窄屏点击 › 应切到下一个工作区，实际 %q", narrow.SelectedSwarm)
	}
	clickText(t, narrow, 58, 30, "‹")
	if narrow.SelectedSwarm != "sw-alpha" {
		t.Fatalf("窄屏点击 ‹ 应切回上一个工作区，实际 %q", narrow.SelectedSwarm)
	}

	// 滚轮只影响悬停面板；滚动后点击的行仍然准确，再点一次等于 Enter
	m := newModel(snap, "sw-alpha")
	side, detail := sidePane(m), detailPane(m)
	wheel(m, 60, 12, 5)
	if sidePane(m) != side || detailPane(m) != detail {
		t.Fatal("在中栏滚轮不应改动左栏或右栏")
	}
	assertNotContains(t, "中栏滚动后", mainPane(m), "coordinator")
	assertContains(t, "中栏滚动后", mainPane(m), "extra-30")
	clickText(t, m, 150, 40, "待命 extra-30")
	assertContains(t, "滚动后点击行", detailPane(m), "ag-x30")
	clickText(t, m, 150, 40, "待命 extra-30")
	assertContains(t, "再点一次已选中的行", m.Render(150, 40), "详情：extra-30")
	press(m, "esc")

	clickText(t, m, 150, 40, "[s 发指令]")
	assertContains(t, "点击右栏按钮", m.Render(150, 40), "发指令给 extra-30")
	clickText(t, m, 150, 40, "[Esc 返回上一层]")
	assertNotContains(t, "点击返回按钮", m.Render(150, 40), "发指令给")

	clickText(t, m, 150, 40, "beta-lab")
	clickText(t, m, 150, 40, "Beta 联调")
	if m.SelectedSwarm != "sw-beta" {
		t.Fatalf("点击左栏蜂群应切换过去，实际 %q", m.SelectedSwarm)
	}
	clickText(t, m, 150, 40, "+ [N] 新建项目")
	assertContains(t, "点击左栏固定入口", m.Render(150, 40), "新建项目 / 发起蜂群  ", "想做什么")
}

// TestTUILiveFilter 验证 / 在底层列表中实时筛选，Esc 恢复。
func TestTUILiveFilter(t *testing.T) {
	t.Parallel()
	m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	press(m, "/", "codex")
	assertContains(t, "筛选中", mainPane(m), "builder")
	assertNotContains(t, "筛选中", mainPane(m), "coordinator")
	press(m, "enter")
	assertContains(t, "确认筛选", mainPane(m), "/ codex", "1/1")
	press(m, "esc")
	assertContains(t, "清除筛选", mainPane(m), "coordinator", "1/2")
	press(m, "/", "不存在的人")
	assertContains(t, "没有匹配", mainPane(m), "没有匹配的条目")
}

// ---------- Z 轴：层栈、暗化、投影与事件隔离 ----------

// cellBG 读取渲染帧中指定单元格的底色；nil 表示透明底。
func cellBG(frame string, w, h, x, y int) color.Color {
	return lipgloss.NewCanvas(w, h).Compose(lipgloss.NewLayer(frame)).CellAt(x, y).Style.Bg
}

// brightness 返回帧中某行全部前景色的平均亮度，用于比较逐层压暗的程度。
func brightness(frame string, w, h, y int) float64 {
	canvas, sum, n := lipgloss.NewCanvas(w, h).Compose(lipgloss.NewLayer(frame)), 0.0, 0
	for x := range w {
		if c := canvas.CellAt(x, y); c.Style.Fg != nil && strings.TrimSpace(c.Content) != "" {
			r, g, b, _ := c.Style.Fg.RGBA()
			sum += float64(r+g+b) / 3
			n++
		}
	}
	return sum / float64(max(1, n))
}

// TestTUILayerStackDepthAndEscape 验证三层纵深：逐层压暗、右下投影、Z=+2 叠在任意 Z=+1 之上、Esc 逐层退回且底层画面完全还原。
func TestTUILayerStackDepthAndEscape(t *testing.T) {
	t.Parallel()
	const w, h = 150, 40
	m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	base := m.Render(w, h)

	press(m, "F")
	one := m.Render(w, h)
	assertContains(t, "Z=+1", one, "工作台 › 广场论坛", "[Esc 返回]", "项目与蜂群", "[M 全局总览 · 节点 1/2]") // 底层轮廓仍隐约可见
	press(m, "n")
	two := m.Render(w, h)
	assertContains(t, "Z=+2", two, "工作台 › 广场论坛", "广场论坛 › 发布新帖")
	// 左栏标题行在两张卡片之外，应随层数逐级变暗
	b0, b1, b2 := brightness(base, w, h, 1), brightness(one, w, h, 1), brightness(two, w, h, 1)
	if !(b0 > b1 && b1 > b2) {
		t.Fatalf("每叠一层，下方画面都应更暗: %.0f → %.0f → %.0f", b0, b1, b2)
	}

	// 投影位于最顶层卡片右侧两列与下方一行，暗化背景其余位置保持透明底
	rows := strings.Split(two, "\n")
	top := slices.IndexFunc(rows, func(r string) bool { return strings.Contains(stripANSISeq(r), "› 发布新帖") })
	line := stripANSISeq(rows[top])
	right := testVisibleCols(line[:strings.Index(line, "[Esc 返回] ─╮")+len("[Esc 返回] ─╮")])
	if cellBG(two, w, h, right, top+3) == nil || cellBG(two, w, h, right+1, top+3) == nil {
		t.Fatal("卡片右侧应有两列投影")
	}
	if cellBG(two, w, h, right+3, top+3) != nil || cellBG(two, w, h, right, top) != nil {
		t.Fatal("投影应向右下偏移，不得铺满背景")
	}

	press(m, "esc")
	if m.Render(w, h) != one {
		t.Fatal("Esc 应从 Z=+2 退回 Z=+1，且卡片内容保持不变")
	}
	press(m, "esc")
	if m.Render(w, h) != base {
		t.Fatal("Esc 应从 Z=+1 退回 Z=0，且底层画面完全还原")
	}

	// 各类 Z=+1 上都能叠出表单；星图 → 详情 → 发指令时表单替换详情，始终不超过三层
	for _, tc := range []struct{ open, form, under, over string }{
		{"M", "N", "全局总览图", "全局总览图 › 新建项目"},
		{"I", "a", "待审批中心", "待审批中心 › 同意 DIR-1001"},
		{"g", "s", "本群协作星图", "本群协作星图 › 发指令给 coordinator"},
		{"g", "x", "本群协作星图", "本群协作星图 › 终止 coordinator"},
	} {
		press(m, tc.open, tc.form)
		assertContains(t, tc.open+" 之上按 "+tc.form, m.Render(w, h), tc.under, tc.over)
		press(m, "esc")
		assertContains(t, "退回 "+tc.under, m.Render(w, h), tc.under)
		assertNotContains(t, "退回 "+tc.under, m.Render(w, h), tc.over)
		press(m, "esc")
	}
	press(m, "g", "enter")
	assertContains(t, "星图中放大成员", m.Render(w, h), "本群协作星图", "详情：coordinator")
	press(m, "s")
	assertContains(t, "第三层之上再开表单", m.Render(w, h), "本群协作星图 › 发指令给 coordinator")
	assertNotContains(t, "第三层之上再开表单", m.Render(w, h), "详情：coordinator")
	press(m, "esc", "esc")
	if m.Render(w, h) != base {
		t.Fatal("两次 Esc 应回到底层，说明层数未超过三层")
	}
	// 大卡之间直接切换不堆叠
	press(m, "M", "F", "I", "esc")
	if m.Render(w, h) != base {
		t.Fatal("在大卡之间直达切换后，一次 Esc 即应回到底层")
	}
}

// TestTUILayerMouseIsolation 验证鼠标只作用于最顶层：点暗处返回上一层，点卡内按元素交互，滚轮不穿透。
func TestTUILayerMouseIsolation(t *testing.T) {
	t.Parallel()
	const w, h = 150, 40
	m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	base := m.Render(w, h)
	press(m, "F", "n")
	_ = m.Render(w, h)

	clickAt(m, 60, 20) // 表单内部
	assertContains(t, "点击卡内", m.Render(w, h), "发布新帖")
	clickText(t, m, w, h, "规范 URI，逗号分隔")
	press(m, "forum-ref")
	assertContains(t, "点击字段后输入", m.Render(w, h), "forum-ref")
	clickAt(m, 12, 6) // 论坛卡内、表单外：只关闭最顶层表单
	assertNotContains(t, "点击表单外", m.Render(w, h), "发布新帖")
	assertContains(t, "点击表单外", m.Render(w, h), "工作台 › 广场论坛")
	clickAt(m, 0, 0) // 论坛卡之外：恰好压在顶栏上，也不得穿透
	if m.Render(w, h) != base {
		t.Fatal("点击最外层暗处应回到底层，且不触发被遮住的元素")
	}

	press(m, "M")
	_ = m.Render(w, h)
	clickText(t, m, w, h, "节点能力矩阵")
	assertContains(t, "点击子视图标签", m.Render(w, h), "主机名", "可用 Harness")
	wheel(m, 1, 20, 4) // 指针在卡外：不滚动任何内容
	wheel(m, 60, 20, 4)
	press(m, "esc")
	if m.Render(w, h) != base {
		t.Fatal("悬浮卡打开时滚轮不得影响底层")
	}
}

// ---------- 五大悬浮卡 ----------

// TestTUIMapTopologyMatrixAndJump 验证全局总览图的两种子视图、筛选、双栏焦点与 Enter 穿透跳转。
func TestTUIMapTopologyMatrixAndJump(t *testing.T) {
	t.Parallel()
	const w, h = 150, 44
	open := func(keys ...string) *clitui.BoardTUIModel {
		m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
		press(m, "3", "M")
		_ = m.Render(w, h)
		press(m, keys...)
		return m
	}
	tree := open().Render(w, h)
	assertContains(t, "全局拓扑树", tree, "中枢 Hub · hub-local", "├──▶", "● node-local", "直连 2ms", "中继 ap-east", "○ node-gpu", "离线",
		"■ nerv [当前]", "Alpha 核心重构", "coordinator", "beta-worker", "未托管区", "proj-c", "尚未拉起成员的空群", "1/12")

	// 光标依次经过 中枢 → 节点 → 项目 → 蜂群 → 成员，右侧详情同步
	m := open()
	for _, want := range []string{"节点详情", "项目详情", "蜂群详情", "成员详情"} {
		press(m, "j")
		assertContains(t, "光标联动", m.Render(w, h), want)
	}
	press(m, "tab", "j", "j", "tab")
	assertContains(t, "右栏滚动不移动左侧光标", m.Render(w, h), "5/12")

	matrix := open("right").Render(w, h)
	assertContains(t, "节点能力矩阵", matrix, "状态", "主机名", "系统/架构", "延迟/区域", "可用 Harness", "蜂群", "仅本机信任",
		"● 在线", "dev-box", "linux/amd64", "2ms / ap-east", "claude codex", "○ 离线", "gpu-01", "1/2")
	assertContains(t, "矩阵中放大节点", open("right", "j", "enter").Render(w, h), "详情：node-gpu", "● opencode")
	assertContains(t, "再按 ← 回到拓扑树", open("right", "left").Render(w, h), "中枢 Hub")

	for _, tc := range []struct {
		name, keys, swarm string
		tab               int
		want              string
	}{
		{"项目", "jjjjjjj", "", 2, "beta-lab"},
		{"蜂群", "jjjjjjjj", "sw-beta", 0, "sw-beta"},
		{"其他蜂群的成员", "jjjjjjjjj", "sw-beta", 0, "ag-b1"},
		{"本群的成员", "jjjjj", "sw-alpha", 0, "ag-a2"},
	} {
		m := open(tc.keys, "enter")
		frame := m.Render(w, h)
		assertNotContains(t, "跳转后收起悬浮卡", frame, "全局总览图 ─")
		if m.SelectedSwarm != tc.swarm {
			t.Fatalf("跳转到%s后应选中 %q，实际 %q", tc.name, tc.swarm, m.SelectedSwarm)
		}
		if strings.Contains(tc.name, "成员") && m.ActiveTab != 0 {
			t.Fatalf("跳转到成员应切到成员页，实际 %d", m.ActiveTab)
		}
		assertContains(t, "跳转到"+tc.name, frame, tc.want)
	}

	// Esc 原路返回：底层选中状态与画面分毫不变
	m = newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	press(m, "2", "k")
	before := m.Render(w, h)
	press(m, "M", "jjjjjjjj", "right", "j", "esc")
	if m.Render(w, h) != before || m.SelectedSwarm != "sw-alpha" || m.ActiveTab != 1 {
		t.Fatal("Esc 关闭总览图不得改变底层选中状态")
	}

	m = open("/", "beta")
	assertContains(t, "筛选", m.Render(w, h), "beta-worker", "beta-lab")
	assertNotContains(t, "筛选", m.Render(w, h), "dev-box", "尚未拉起成员的空群")
	press(m, "enter", "end", "enter")
	if m.SelectedSwarm != "sw-beta" {
		t.Fatalf("筛选结果中同样可以穿透跳转，实际 %q", m.SelectedSwarm)
	}

	// 未绑定节点的成员随蜂群归入未托管区，不得从图上消失
	loose := sampleWorkbenchSnapshot()
	loose.Agents = append(slices.Clone(loose.Agents), clitui.BoardAgentItem{AgentID: "ag-loose", SwarmID: "sw-alpha", Name: "floating", State: "WAITING"})
	m = newModel(loose, "sw-alpha")
	press(m, "M", "/", "floating")
	assertContains(t, "未绑定节点的成员", m.Render(w, h), "未托管区", "floating")
}

// TestTUIForumReadSearchPost 验证论坛双栏阅读、服务端检索与恢复、叠层发帖并定位新帖。
func TestTUIForumReadSearchPost(t *testing.T) {
	t.Parallel()
	snap := sampleWorkbenchSnapshot()
	snap.ForumPosts[0].Body = strings.Repeat("论证与复现步骤逐条列出。\n", 60) + "结论到此为止"
	r := newTUIRig(t, snap)
	m := r.model
	press(m, "F")
	assertContains(t, "论坛", m.Render(150, 40), "窄屏零折行结论", "引用 1", "TUI polish notes", "帖子详情", "1/2")

	// Tab 到右栏滚动长文，左栏光标不动；←/→ 在论坛卡内没有子标签可切
	press(m, "tab", "end")
	assertContains(t, "右栏滚到底", m.Render(150, 40), "结论到此为止", "1/2")
	press(m, "left", "tab", "j")
	assertContains(t, "左栏选下一帖", m.Render(150, 40), "2/2", "Follow up on scroll")
	press(m, "enter")
	assertContains(t, "读全文", m.Render(150, 40), "详情：TUI polish notes")
	press(m, "esc")

	press(m, "/", "历史结论")
	r.submit(t, "「历史结论」找到 1 帖", "enter")
	assertContains(t, "检索结果", m.Render(150, 40), "服务端检索命中帖", "快照窗口之外的历史结论")
	assertNotContains(t, "检索结果", m.Render(150, 40), "TUI polish notes")
	press(m, "/", "enter")
	assertContains(t, "空查询恢复全部", m.Render(150, 40), "TUI polish notes")
	assertNotContains(t, "空查询恢复全部", m.Render(150, 40), "服务端检索命中帖")

	press(m, "n", "ctrl+s")
	assertContains(t, "空标题", m.Render(150, 40), "标题和正文都不能为空")
	press(m, "列宽口径", "tab", "以渲染器为准", "tab", "board://hub-local/sw-alpha/1/14")
	r.edit(func(s *clitui.BoardSnapshot) {
		s.ForumPosts = append([]clitui.BoardForumPostItem{{Seq: 99, From: "human:alice", Title: "列宽口径", Body: "以渲染器为准"}}, s.ForumPosts...)
	})
	r.submit(t, "◆ #99", "ctrl+s")
	assertContains(t, "发帖后仍在论坛", m.Render(150, 40), "工作台 › 广场论坛", "1/3")
	r.seen(func(s *tuiActionStub) {
		if !slices.Equal(s.forumSearches, []string{"历史结论"}) {
			t.Fatalf("检索词应原样提交服务端: %v", s.forumSearches)
		}
		if len(s.forumPosts) != 1 || s.forumPosts[0].GetTitle() != "列宽口径" || s.forumPosts[0].GetBody() != "以渲染器为准" ||
			!slices.Equal(s.forumPosts[0].GetRefUris(), []string{"board://hub-local/sw-alpha/1/14"}) || s.forumPosts[0].GetOpKey() == nil {
			t.Fatalf("发帖请求不符预期: %+v", s.forumPosts)
		}
	})
}

// TestTUIInboxCenter 验证待审批中心的翻页、参数对比、批完自动到下一张，以及空态。
func TestTUIInboxCenter(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "I")
	assertContains(t, "首张", m.Render(150, 40), "第 1 / 3 张", "DIR-1001", "Alpha 核心重构（sw-alpha）", "builder", "执行命令（allow_exec）",
		"go vet ./... → go test ./...", "5m00s", "[a 同意]", "[d 拒绝]")
	for _, tc := range [][2]string{{"right", "2 / 3"}, {"down", "3 / 3"}, {"right", "1 / 3"}, {"left", "3 / 3"}, {"up", "2 / 3"}} {
		press(m, tc[0])
		assertContains(t, "按 "+tc[0], m.Render(150, 40), "第 "+tc[1]+" 张")
	}
	clickText(t, m, 150, 40, "← 上一张")
	assertContains(t, "点击上一张", m.Render(150, 40), "第 1 / 3 张")

	press(m, "a")
	r.edit(func(s *clitui.BoardSnapshot) { s.InboxCards = s.InboxCards[1:] })
	r.submit(t, "第 1 / 2 张", "enter")
	assertContains(t, "批完自动到下一张", m.Render(150, 40), "SOV-9999", "已同意 DIR-1001")
	r.seen(func(s *tuiActionStub) {
		if len(s.decidedReqs) != 1 || s.decidedReqs[0].GetCardId() != "card-direct-1" || s.decidedReqs[0].GetDecisionOptionId() != "allow_once" || s.decidedReqs[0].GetExpectedCardRev() != 3 {
			t.Fatalf("直批请求不符预期: %+v", s.decidedReqs)
		}
	})

	quiet := sampleWorkbenchSnapshot()
	quiet.InboxCards = nil
	e := newModel(quiet, "sw-alpha")
	press(e, "I", "a", "d", "enter", "right")
	assertContains(t, "空态", e.Render(150, 40), "当前没有待处理审批", "工作台 › 待审批中心")
}

// TestTUISecurityRedlineBrowserOnlyCards 守住安全红线：TCB 隔离与只能主权签字的卡，在任何入口都不得从终端直接处理；
// 同时确认单机本机信任普通权限卡（LocalTrustOnly && !RequiresTCB）可直批并展示警示。
func TestTUISecurityRedlineBrowserOnlyCards(t *testing.T) {
	t.Parallel()
	const tcbURL = "http://127.0.0.1:7421/tcb/confirm?card_id="
	card := func(mutate func(c *clitui.BoardInboxCard)) clitui.BoardSnapshot {
		snap := sampleWorkbenchSnapshot()
		c := snap.InboxCards[0]
		mutate(&c)
		snap.InboxCards = []clitui.BoardInboxCard{c}
		return snap
	}
	for name, mutate := range map[string]func(c *clitui.BoardInboxCard){
		"TCB 隔离": func(c *clitui.BoardInboxCard) { c.RequiresTCB = true },
		"只能主权签字": func(c *clitui.BoardInboxCard) {
			c.Options = []clitui.BoardCardOption{{OptionID: "allow_always", RequiresSovereignSignoff: true}, {OptionID: "deny", Scope: "DENY"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTUIRig(t, card(mutate))
			m := r.model
			for _, enter := range [][]string{{"3"}, {"I"}, {"1", "j"}} { // 底层审批页、审批中心、选中发起成员
				for _, key := range []string{"a", "d"} {
					press(m, enter...)
					press(m, key)
					frame := m.Render(150, 40)
					assertContains(t, name, frame, "必须到浏览器签字", "DIR-1001", "/tcb/confirm", "nervctl device sign --card card-direct-1", "[o 浏览器签字]")
					assertNotContains(t, name, frame, "[a 同意]", "[d 拒绝]", "确认同意", "确认拒绝")
					press(m, "enter", "a", "d", "enter")
					assertNotContains(t, name, m.Render(150, 40), "确认同意", "确认拒绝")
					press(m, "esc", "esc")
				}
			}
			press(m, "3", "space")
			assertNotContains(t, "操作菜单", m.Render(150, 40), "批准这次操作", "不允许这次操作")
			press(m, "esc")
			if got := r.openedURL(t, press(m, "o")); got != tcbURL+"card-direct-1" {
				t.Fatalf("签字页地址只允许携带 card_id，实际 %s", got)
			}
			r.seen(func(s *tuiActionStub) {
				if len(s.decidedReqs) != 0 {
					t.Fatalf("安全红线被击穿: %+v", s.decidedReqs)
				}
			})
		})
	}

	// 单机本机信任普通权限卡（LocalTrustOnly && !RequiresTCB）允许终端直批并提示安全警示
	rLocal := newTUIRig(t, card(func(c *clitui.BoardInboxCard) { c.LocalTrustOnly = true; c.RequiresTCB = false }))
	press(rLocal.model, "3", "a")
	assertContains(t, "本机直批弹窗警示", rLocal.model.Render(150, 40), "本机信任直批", "确认同意")
	rLocal.submit(t, "已同意", "enter")
	rLocal.seen(func(s *tuiActionStub) {
		if len(s.decidedReqs) != 1 {
			t.Fatalf("单机本机信任普通权限卡应允许直批，实际请求数 %d", len(s.decidedReqs))
		}
	})

	// 快照滞后时以服务端实时卡为准：提交前复核升级为需在场验签，必须拦截
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	r.seen(func(s *tuiActionStub) { s.cards["card-direct-1"].RequiredPresence = nervv1.PresenceTier_PRESENCE_TIER_VERIFIED })
	press(r.model, "3", "a")
	r.submit(t, "安全拦截", "enter")
	r.seen(func(s *tuiActionStub) {
		if len(s.decidedReqs) != 0 {
			t.Fatalf("实时复核未拦截: %+v", s.decidedReqs)
		}
	})
}

// TestTUIPaletteSearchAndRun 验证操作菜单的分组、随选中对象变化，以及中文 / 拼音首字母 / 快捷键检索与执行。
func TestTUIPaletteSearchAndRun(t *testing.T) {
	t.Parallel()
	const w, h = 150, 60
	m := newModel(sampleWorkbenchSnapshot(), "sw-alpha")
	open := func(keys ...string) string {
		press(m, keys...)
		press(m, "space")
		return m.Render(w, h)
	}
	menu := open("1")
	assertContains(t, "选中成员", menu, "工作台 › 操作菜单", "当前最常用", "发指令", "查卡顿原因", "停本轮", "创建与全局", "发起新蜂群", "创建新项目", "添加 AI 成员",
		"发聊天消息", "新建讨论室", "新建任务", "打开全局总览图", "打开广场论坛", "打开待审批中心", "打开本群星图", "打开网页控制台", "查看快捷键帮助")
	press(m, "esc")
	for _, tc := range []struct {
		name  string
		keys  []string
		wants []string
	}{
		{"选中消息", []string{"2"}, []string{"发聊天消息", "查看全文"}},
		{"选中普通审批卡", []string{"3"}, []string{"同意", "批准这次操作", "拒绝"}},
		{"选中任务", []string{"3", "end"}, []string{"改任务状态", "新建任务"}},
		{"选中自由讨论室", []string{"4", "j"}, []string{"进会议室", "在讨论室发言", "沉淀到论坛"}},
	} {
		frame := open(tc.keys...)
		assertContains(t, tc.name, frame, tc.wants...)
		press(m, "esc")
	}
	home := newModel(endedSnapshot(), "")
	press(home, "ctrl+k")
	assertContains(t, "选中项目", home.Render(w, h), "当前最常用", "发起新蜂群", "打开全局总览图")

	for _, tc := range []struct{ query, title, opens string }{
		{"审批", "打开待审批中心", "工作台 › 待审批中心"},
		{"cjxxm", "创建新项目", "项目名称"},
		{"fqxfq", "发起新蜂群", "目标项目"},
		{"M", "打开全局总览图", "工作台 › 全局总览图"},
		{"bqxt", "打开本群星图", "本群协作星图 ─"},
		{"3 n", "新建任务", "› 新建任务"},
		{"帮助", "查看快捷键帮助", "工作台 › 快捷键帮助"},
	} {
		open("1", tc.query)
		press(m, "esc")
		open("1")
		press(m, tc.query)
		assertContains(t, "搜索 "+tc.query, m.Render(w, h), "搜索结果", tc.title)
		press(m, "enter")
		assertContains(t, "执行 "+tc.title, m.Render(w, h), tc.opens)
		press(m, "esc")
	}
	open("1")
	press(m, "qqqq没有", "enter")
	assertContains(t, "没有结果", m.Render(w, h), "没有找到相关操作")
	press(m, "esc")

	// 方向键选择后执行，效果等价于直接按快捷键
	open("1")
	press(m, "down", "down", "enter")
	assertContains(t, "执行第三项", m.Render(w, h), "停掉 coordinator 的本轮工作")
	press(m, "esc")
	open("1")
	clickText(t, m, w, h, "看帖、搜索、发帖")
	assertContains(t, "点击菜单项", m.Render(w, h), "工作台 › 广场论坛")
}

// TestTUIStarActions 验证本群协作星图：盒图连线、@ 流向聚合、双栏焦点与成员动作叠层。
func TestTUIStarActions(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "j", "g")
	star := m.Render(150, 40)
	// mentions 以名称或 ID 记录同一成员时应聚合为一条边；打开时延续底层正在看的成员
	assertContains(t, "星图", star, "nerv / Alpha 核心重构 › 本群协作星图", "谁在找谁", "coordinator ──(3)──▶ builder", "builder     ──(1)──▶ coordinator",
		"╰─┬", "┴", "执行者 · codex/gpt-5.4", "▲ 等待权限签字", "2/2", "ag-a2", "[s 发指令]", "[e 查卡顿]", "[c 停本轮]", "[f 跳终端]")
	assertNotContains(t, "星图", star, "beta-worker")
	clickText(t, m, 150, 40, "协调者 · claude/sonnet-4")
	assertContains(t, "点击中心卡片", m.Render(150, 40), "1/2", "ag-a1")

	r.submit(t, "等待允许执行高危写入", "e")
	assertContains(t, "归因叠在星图之上", m.Render(150, 40), "本群协作星图", "查卡顿原因：coordinator", "▲ 卡住了：等待授权", "/mcp/worker/ag-a2")
	assertNotContains(t, "归因不出现协议枚举", m.Render(150, 40), "RUNTIME_STATE", "BLOCKED_KIND")
	press(m, "esc")
	r.settle(t, press(m, "f"), "跳转终端", func() bool { return len(r.focused) > 0 })
	if got := <-r.focused; got != "ag-a1" {
		t.Fatalf("应跳到星图中选中的成员，实际 %q", got)
	}

	// 没有协调者的蜂群以蜂群本身为中心
	press(m, "esc")
	solo := newModel(treeSnapshot(), "sw-run")
	press(solo, "g")
	assertContains(t, "没有协调者", solo.Render(150, 40), "终端重构", "还没有协调者", "runner")
}

// TestTUIRoomsReadSpeakCreatePromote 验证讨论室下钻、发言、盲评、建房与沉淀的完整闭环，表单叠在会议室大卡之上。
func TestTUIRoomsReadSpeakCreatePromote(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model

	// 1. 盲评收稿期：只允许提交盲评，不可沉淀
	r.submit(t, "盲评收稿中：揭晓之前", "4")
	press(m, "p")
	assertContains(t, "收稿期沉淀", m.Render(150, 40), "现在还不能沉淀到论坛")
	press(m, "enter")
	assertContains(t, "盲评室大卡", m.Render(150, 40), "nerv / Alpha 核心重构 › 讨论室：TUI 视觉评审", "第 1 轮 · 收稿中", "已提交 2/3", "[m 提交盲评]")
	press(m, "m", "独立立场")
	r.submit(t, "已提交第 1 轮盲评", "ctrl+s")
	press(m, "esc")
	r.seen(func(s *tuiActionStub) {
		if got := s.postedMsgs[0]; got.GetIntent() != nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY || got.GetRound() != 1 || got.GetScopeRef() != "room://hub-local/rm-tui/1" {
			t.Fatalf("盲评必须以 ROUND_ENTRY 携带轮次提交: %+v", got)
		}
	})

	// 2. 自由讨论室：右栏预览 → Enter 进入 → 发言、刷新、沉淀都叠在大卡上完成
	r.submit(t, "冻结窗口定为今晚", "j")
	assertContains(t, "右栏预览", detailPane(m), "建议先冻结契约再并行开发", "coordinator、builder", "[Enter 进会议室]")
	press(m, "enter")
	assertContains(t, "会议室大卡", m.Render(150, 40), "› 讨论室：接口冻结节奏讨论", "自由讨论", "我是主持人", "2 条", "[m 发言]", "[p 沉淀到论坛]", "[r 刷新]")
	press(m, "m")
	assertContains(t, "发言叠层", m.Render(150, 40), "讨论室：接口冻结节奏讨论 › 发言", "› 讨论室：接口冻结节奏讨论 ─")
	press(m, "补充一条意见")
	r.submit(t, "已在讨论室发言", "ctrl+s")
	reads := func() (n int) {
		r.seen(func(s *tuiActionStub) {
			for _, ref := range s.roomReads {
				if ref == "room://hub-local/rm-free/1" {
					n++
				}
			}
		})
		return n
	}
	before := reads()
	r.settle(t, press(m, "r"), "刷新室内消息", func() bool { return reads() > before })
	press(m, "p", "冻结窗口统一为当晚")
	r.submit(t, "已沉淀到论坛「接口冻结节奏讨论」", "ctrl+s")
	assertContains(t, "提交后仍在会议室", m.Render(150, 40), "› 讨论室：接口冻结节奏讨论")
	press(m, "esc")
	assertNotContains(t, "Esc 回到工作台", m.Render(150, 40), "› 讨论室")
	r.seen(func(s *tuiActionStub) {
		if got := s.postedMsgs[1]; got.GetIntent() != nervv1.IntentKind_INTENT_KIND_MESSAGE || got.GetScopeRef() != "room://hub-local/rm-free/1" || got.GetBody() != "补充一条意见" {
			t.Fatalf("发言请求不符预期: %+v", got)
		}
		if got := s.controlRoomReqs[0]; got.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
			got.GetRoomScopeRef() != "room://hub-local/rm-free/1" || got.GetTargetScopeRef() != "forum://hub-local/global/1" ||
			got.GetSummaryTitle() != "接口冻结节奏讨论" || got.GetSummaryBody() != "冻结窗口统一为当晚" || got.GetOpKey() == nil {
			t.Fatalf("沉淀请求不符预期: %+v", got)
		}
	})

	// 3. 新建盲评室：发起人为主持人、成员为投票人，并立即开启第 1 轮
	press(m, "n", "列宽口径裁决", "tab", "right")
	r.submit(t, "并开启第 1 轮（2 票）", "ctrl+s")
	r.seen(func(s *tuiActionStub) {
		cfg := s.createRoomReqs[0].GetConfig()
		if s.createRoomReqs[0].GetProjectId() != "proj-a" || cfg.GetTopic() != "列宽口径裁决" || cfg.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND || !cfg.GetEscrowEnabled() {
			t.Fatalf("盲评室配置不符预期: %+v", s.createRoomReqs[0])
		}
		if ps := cfg.GetParticipants(); len(ps) != 3 || ps[0].GetRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR || ps[1].GetRole() != nervv1.RoomRole_ROOM_ROLE_VOTER {
			t.Fatalf("参会角色不符预期: %+v", cfg.GetParticipants())
		}
		if got := s.controlRoomReqs[1]; got.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND || !slices.Equal(got.GetRoundSpec().GetVoters(), []string{"ag-a1", "ag-a2"}) {
			t.Fatalf("盲评室应立即开启首轮: %+v", got)
		}
	})

	// 4. 已交盲评不可再交；已关闭讨论室不可发言；成员写错时在表单内报错
	snap := sampleWorkbenchSnapshot()
	snap.Rooms[0].AllowedActions, snap.Rooms[0].MyCommitRef = nil, "room://hub-local/rm-tui/1/7"
	m.ApplySnapshot(snap, nil)
	press(m, "g", "m")
	assertContains(t, "重复提交盲评", m.Render(150, 40), "你已经提交过本轮盲评")
	press(m, "G", "m")
	assertContains(t, "已关闭讨论室", m.Render(150, 40), "讨论室已关闭")
	press(m, "n", "主题", "tab", "tab", ", ghost", "ctrl+s")
	assertContains(t, "未知成员", m.Render(150, 40), "这个蜂群里没有叫 ghost 的成员")
}

// ---------- Z=+2：创建向导与写操作 ----------

// TestTUIWizardStartSwarm 验证发起蜂群的字段预填、请求内容、成功后自动进入，以及需签字与填写错误时的提示。
func TestTUIWizardStartSwarm(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "N")
	assertContains(t, "向导", m.Render(150, 40), "在当前项目发起新蜂群", "创建新项目", "目标项目 nerv", "蜂群名称", "任务说明", "配置档   local")
	assertNotContains(t, "发起蜂群模式", m.Render(150, 40), "本地目录")
	press(m, "tab", "ctrl+u", "不存在", "ctrl+s")
	assertContains(t, "项目写错", m.Render(150, 40), "找不到项目 不存在")
	press(m, "ctrl+u", "proj-b", "tab", "终端三维重构", "tab", "先读规格", "tab", "ctrl+u", "review")
	r.edit(func(s *clitui.BoardSnapshot) {
		s.Swarms = append(slices.Clone(s.Swarms), clitui.BoardSwarmItem{SwarmID: "sw-new", ProjectID: "proj-b", Title: "终端三维重构"})
	})
	r.settle(t, press(m, "ctrl+s"), "进入新蜂群", func() bool { return m.SelectedSwarm == "sw-new" })
	assertContains(t, "新蜂群", m.Render(150, 40), "beta-lab / 终端三维重构", "这个蜂群还没有成员", "已发起蜂群「终端三维重构」")
	r.seen(func(s *tuiActionStub) {
		req := s.startedSwarms[0]
		if len(s.startedSwarms) != 1 || req.GetProjectId() != "proj-b" || req.GetProfileName() != "review" || req.GetInitialBriefTitle() != "终端三维重构" || req.GetInitialBriefBody() != "先读规格" {
			t.Fatalf("StartSwarm 请求不符预期: %+v", s.startedSwarms)
		}
		if key := req.GetOpKey(); key.GetOpId() == "" || key.GetTargetScope() != "project:proj-b" || key.GetSubjectId() != "human:alice" {
			t.Fatalf("StartSwarm 必须携带 OpKey: %+v", key)
		}
		s.swarmCardID = "card-start-1"
	})

	// 服务端要求签字时给出清晰提示，且不离开当前蜂群；配置档留空即默认 local
	press(m, "N", "tab", "tab", "再来一群", "tab", "tab", "ctrl+u")
	r.submit(t, "发起蜂群需要你先签字确认", "ctrl+s")
	assertContains(t, "需签字", m.Render(150, 40), "card-start-1")
	if m.SelectedSwarm != "sw-new" {
		t.Fatalf("等待签字期间不应切换蜂群，实际 %q", m.SelectedSwarm)
	}
	r.seen(func(s *tuiActionStub) {
		if got := s.startedSwarms[1].GetProfileName(); got != "local" {
			t.Fatalf("配置档留空时应为 local，实际 %q", got)
		}
	})

	// 重名项目预填 ID；改填名称时要求消歧
	twins := treeSnapshot()
	twins.Projects[0].Name = "nerv"
	d := newModel(twins, "sw-run")
	press(d, "N")
	assertContains(t, "重名项目", d.Render(150, 40), "目标项目 p-nerv")
	press(d, "tab", "ctrl+u", "nerv", "ctrl+s")
	assertContains(t, "重名项目", d.Render(150, 40), "有多个项目都叫 nerv", "p-lab", "p-nerv")

	// 项目主页按钮与空环境的默认模式
	home := newModel(endedSnapshot(), "")
	clickText(t, home, 150, 40, "[N] 在此项目发起新蜂群")
	assertContains(t, "主页按钮", home.Render(150, 40), "nerv › 新建项目 / 发起蜂群", "目标项目 nerv")
	blank := newModel(clitui.BoardSnapshot{UpdatedAt: "2026-12-29T05:30:00Z"}, "")
	press(blank, "N")
	assertContains(t, "没有项目时", blank.Render(150, 40), "项目名称", "本地目录")
}

// TestTUIWizardCreateProject 验证创建项目的路径解析、请求内容与完成后定位到新项目。
func TestTUIWizardCreateProject(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "N", "right")
	assertContains(t, "创建项目", m.Render(150, 40), "项目名称", "本地目录 /workspace/nerv") // 默认当前目录
	assertNotContains(t, "创建项目", m.Render(150, 40), "目标项目", "配置档")
	press(m, "ctrl+s")
	assertContains(t, "名称必填", m.Render(150, 40), "项目名称不能为空")
	press(m, "tab", "演示项目", "tab", "ctrl+u", "~/demo")
	r.edit(func(s *clitui.BoardSnapshot) {
		s.Projects = append(slices.Clone(s.Projects), clitui.BoardProjectItem{ProjectID: "proj-new", Name: "演示项目", RepoPaths: []string{home + "/demo"}})
	})
	r.submit(t, "这个项目还没有蜂群", "enter") // 末项按 Enter 即提交
	if m.SelectedSwarm != "" {
		t.Fatalf("应停在新项目行，实际选中蜂群 %q", m.SelectedSwarm)
	}
	assertContains(t, "新项目", m.Render(150, 40), "演示项目", "按 N 在此项目发起第一个蜂群", "已创建项目「演示项目」")

	press(m, "N", "right", "tab", "相对路径项目", "tab", "ctrl+u", "sub/dir")
	r.submit(t, "已创建项目「相对路径项目」", "ctrl+s")
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	r.seen(func(s *tuiActionStub) {
		if len(s.createdProjects) != 2 {
			t.Fatalf("应收到 2 次 CreateProject，实际 %+v", s.createdProjects)
		}
		for i, want := range []struct{ name, repo string }{{"演示项目", filepath.Join(home, "demo")}, {"相对路径项目", filepath.Join(cwd, "sub", "dir")}} {
			req := s.createdProjects[i]
			if req.GetName() != want.name || !slices.Equal(req.GetRepoIds(), []string{want.repo}) || req.GetOpKey().GetTargetScope() != "projects" || req.GetOpKey().GetOpId() == "" {
				t.Fatalf("第 %d 次 CreateProject 请求不符预期: %+v", i+1, req)
			}
		}
	})
}

// TestTUITaskCreateAndStatus 验证新建任务与改状态的请求内容、成员解析及完成后的定位。
func TestTUITaskCreateAndStatus(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "3", "n", "ctrl+s")
	assertContains(t, "标题必填", m.Render(150, 40), "任务标题不能为空")
	press(m, "补齐窄屏单测", "tab", "覆盖 58 列", "tab", "ghost", "ctrl+s")
	assertContains(t, "成员写错", m.Render(150, 40), "这个蜂群里没有叫 ghost 的成员")
	press(m, "ctrl+u", "@builder", "tab", "right")
	r.edit(func(s *clitui.BoardSnapshot) {
		s.Tasks = append(slices.Clone(s.Tasks), clitui.BoardTaskItem{TaskID: "tk-new", SwarmID: "sw-alpha", Title: "补齐窄屏单测", Status: "OPEN", Priority: "HIGH", AssigneeAgentID: "ag-a2"})
	})
	r.settle(t, press(m, "ctrl+s"), "定位到新任务", func() bool { return strings.Contains(detailPane(m), "tk-new") })
	r.seen(func(s *tuiActionStub) {
		req := s.publishedTasks[0]
		if req.GetSwarmId() != "sw-alpha" || req.GetTitle() != "补齐窄屏单测" || req.GetBody() != "覆盖 58 列" || req.GetAssigneeAgentId() != "ag-a2" ||
			req.GetPriority() != nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH || !req.GetWakeAssignee() || req.GetOpKey().GetTargetScope() != "task:sw-alpha" {
			t.Fatalf("PublishTask 请求不符预期: %+v", req)
		}
	})

	press(m, "t")
	assertNotContains(t, "待办状态无需说明原因", m.Render(150, 40), "卡在哪里")
	press(m, "right") // 待办 → 阻塞
	assertContains(t, "阻塞需说明原因", m.Render(150, 40), "卡在哪里")
	press(m, "tab", "等接口冻结")
	r.submit(t, "任务「补齐窄屏单测」已改为阻塞", "enter")
	r.seen(func(s *tuiActionStub) {
		req := s.updatedTasks[0]
		if req.GetSwarmId() != "sw-alpha" || req.GetTaskId() != "tk-new" || req.GetBlockedReason() != "等接口冻结" ||
			req.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED || req.GetOpKey().GetTargetScope() != "task:sw-alpha:tk-new" {
			t.Fatalf("UpdateTask 请求不符预期: %+v", req)
		}
	})
}

// TestTUIActionsClosedLoop 验证成员操作、审批、回答与停止 / 恢复全部真实写操作的 RPC 闭环。
func TestTUIActionsClosedLoop(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model

	// 1. 审批：同意只选用非主权选项，拒绝可附备注；提问走自由文本回答
	press(m, "3", "a")
	r.submit(t, "已同意 DIR-1001（选项 allow_once，卡片已处理）", "enter")
	press(m, "d", "风险过高")
	r.submit(t, "已拒绝 DIR-1001（选项 deny", "enter")
	press(m, "jj", "enter", "enter", "请保留兼容层并补齐单测")
	r.submit(t, "已回答 ASK-2026", "ctrl+s")
	press(m, "esc")
	r.seen(func(s *tuiActionStub) {
		if len(s.decidedReqs) != 2 || s.decidedReqs[0].GetDecisionOptionId() != "allow_once" || s.decidedReqs[1].GetDecisionOptionId() != "deny" ||
			!strings.Contains(s.decidedReqs[1].GetPresenceProof().GetSessionTokenId(), "风险过高") {
			t.Fatalf("审批请求不符预期: %+v", s.decidedReqs)
		}
		if len(s.answeredReqs) != 1 || s.answeredReqs[0].GetCardId() != "card-q-1" || s.answeredReqs[0].GetAnswerText() != "请保留兼容层并补齐单测" {
			t.Fatalf("回答请求不符预期: %+v", s.answeredReqs)
		}
	})

	// 2. 发消息与添加成员
	press(m, "m", "@builder 请尽快提交最终回归结果")
	r.submit(t, "已发送消息 #101", "ctrl+s")
	press(m, "1", "n", "verifier-2")
	r.submit(t, "已添加成员 verifier-2", "ctrl+s")
	r.seen(func(s *tuiActionStub) {
		if len(s.postedMsgs) != 1 || s.postedMsgs[0].GetBody() != "@builder 请尽快提交最终回归结果" {
			t.Fatalf("发消息请求不符预期: %+v", s.postedMsgs)
		}
		if got := s.startedAgents; len(got) != 1 || got[0].GetName() != "verifier-2" || got[0].GetHarness() != "" || got[0].GetRole() != "worker" || got[0].GetWorkDir() != "/workspace/nerv" {
			t.Fatalf("添加成员请求不符预期: %+v", got)
		}
	})

	// 3. 成员操控：终止必须输入口令
	press(m, "j", "s", "优先修复窄屏零折行")
	r.submit(t, "已发送指令 builder", "ctrl+s")
	press(m, "c", "切换方案")
	r.submit(t, "已停掉 builder 的本轮工作", "enter")
	press(m, "R")
	r.submit(t, "已重启成员 builder", "enter")
	press(m, "x", "enter")
	assertContains(t, "未输入口令", m.Render(150, 40), "确认未通过")
	press(m, "kill")
	r.submit(t, "已终止成员 builder", "enter")
	r.seen(func(s *tuiActionStub) {
		var actions []nervv1.AgentControlAction
		for _, req := range s.controlReqs {
			actions = append(actions, req.GetAction())
			if req.GetAgentId() != "ag-a2" {
				t.Fatalf("操控对象应为 builder: %+v", req)
			}
		}
		if !slices.Equal(actions, []nervv1.AgentControlAction{nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
			nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF, nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL}) {
			t.Fatalf("操控请求序列不符预期: %v", actions)
		}
		if s.controlReqs[0].GetSteerBody() != "优先修复窄屏零折行" || len(s.cancelTurnReqs) != 1 || s.cancelTurnReqs[0].GetReason() != "切换方案" {
			t.Fatalf("指令或停本轮请求不符预期: %+v %+v", s.controlReqs[0], s.cancelTurnReqs)
		}
	})

	// 4. 紧急停止需口令；解除停止自动带入已记录的停止代次
	press(m, "X", "enter")
	assertContains(t, "未输入口令", m.Render(150, 40), "确认未通过")
	press(m, "stop")
	r.submit(t, "已紧急停止 sw-alpha（全部停下", "enter")
	press(m, "U")
	r.submit(t, "已解除 sw-alpha 的停止状态", "enter")
	r.seen(func(s *tuiActionStub) {
		if len(s.stopReqs) != 1 || s.stopReqs[0].GetSwarmId() != "sw-alpha" || len(s.resumeReqs) != 1 || s.resumeReqs[0].GetExpectedStopEpoch() != 9 {
			t.Fatalf("停止 / 恢复请求不符预期: %+v %+v", s.stopReqs, s.resumeReqs)
		}
	})
}

// TestTUIChannelsMentionsAndPostChannel 验证频道筛选（键盘与鼠标）、私信频道可读化、@ 高亮与发消息时的频道继承。
func TestTUIChannelsMentionsAndPostChannel(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	press(m, "2")
	all := m.Render(200, 40)
	assertContains(t, "全部频道", all, "#全部 5", "#主频道 0", "#general 2", "#design 2", "私信 coordinator↔builder 1", "请复核拓扑连线", "全文到此结束", "board://hub-local/sw-alpha")
	assertNotContains(t, "全部频道", all, "dm.v2.")

	press(m, ".")
	assertContains(t, "主频道为空", mainPane(m), "#主频道 还没有消息")
	press(m, ".")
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

	press(m, "m")
	assertContains(t, "发消息表单", m.Render(150, 40), "可以叫醒 @coordinator @builder", "频道     design")
	press(m, "@builder 开始联调")
	r.submit(t, "已发送消息", "ctrl+s")
	press(m, ",", "m", "主频道通告")
	r.submit(t, "已发送消息 #102", "ctrl+s")
	r.seen(func(s *tuiActionStub) {
		if len(s.postedMsgs) != 2 || s.postedMsgs[0].GetChannel() != "design" || s.postedMsgs[1].GetChannel() != "main" {
			t.Fatalf("消息应发往当前频道，主频道还原为协议名 main: %+v", s.postedMsgs)
		}
	})

	clickText(t, m, 200, 40, "私信 coordinator")
	assertContains(t, "点击私信频道", m.Render(200, 40), "1/1", "私信同步")
	clickText(t, m, 200, 40, "#全部")
	assertContains(t, "点击 #全部", m.Render(200, 40), "5/5")

	// 切群后新快照到达前，不得把上一个群的消息当作本群内容
	press(m, "]")
	assertNotContains(t, "切群过渡帧", m.Render(150, 40), "私信同步", "请复核拓扑连线")
}

// TestTUIBrowserURLs 验证各视图与悬浮卡的网页直达路径，以及签字页地址绝不携带短码。
func TestTUIBrowserURLs(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	for _, tc := range []struct {
		keys []string
		key  string
		want string
	}{
		{[]string{"1"}, "o", "http://127.0.0.1:7420/agents"},
		{[]string{"2"}, "o", "http://127.0.0.1:7420/chat/sw-alpha"},
		{[]string{"3"}, "w", "http://127.0.0.1:7420/inbox"},
		{[]string{"3", "j"}, "o", "http://127.0.0.1:7421/tcb/confirm?card_id=card-tcb-1"},
		{[]string{"4"}, "o", "http://127.0.0.1:7420/rooms"},
		{[]string{"M"}, "o", "http://127.0.0.1:7420/map/sw-alpha"},
		{[]string{"F"}, "o", "http://127.0.0.1:7420/forums"},
		{[]string{"1", "g"}, "o", "http://127.0.0.1:7420/map/sw-alpha"},
	} {
		press(m, tc.keys...)
		if got := r.openedURL(t, press(m, tc.key)); got != tc.want {
			t.Fatalf("按 %v 后 %s 应打开 %s，实际 %s", tc.keys, tc.key, tc.want, got)
		}
		press(m, "esc")
	}
	press(m, "shift+tab", "left")
	if got := r.openedURL(t, press(m, "o")); got != "http://127.0.0.1:7420/overview" {
		t.Fatalf("项目行应打开总览页，实际 %s", got)
	}
}

// TestTUIDetailCardActions 验证成员沉浸式详情包含活动时间线，且可直接执行全部成员动作。
func TestTUIDetailCardActions(t *testing.T) {
	t.Parallel()
	r := newTUIRig(t, sampleWorkbenchSnapshot())
	m := r.model
	r.submit(t, "活动来自 ag-a2", "j")
	press(m, "enter")
	assertContains(t, "成员大卡", m.Render(150, 50), "nerv / Alpha 核心重构 › 详情：builder", "▲ 卡住了 · 等待授权", "等待权限签字", "最近活动", "调用工具", "活动来自 ag-a2",
		"[s 发指令]", "[e 查卡顿]", "[c 停本轮]", "[f 跳终端]", "[R 重启]", "[x 终止]")
	for key, title := range map[string]string{"s": "发指令给 builder", "c": "停掉 builder", "R": "重启 builder", "x": "终止 builder", "e": "查卡顿原因：builder"} {
		press(m, key)
		assertContains(t, "详情卡中按 "+key, m.Render(150, 40), title, "详情：builder")
		press(m, "esc")
	}
}

// ---------- 实时流与运行时 ----------

// runTUI 以真实 Bubble Tea 运行时启动控制台，返回输入端、输出与退出结果。
func runTUI(t *testing.T, stub *tuiActionStub, cfg clitui.BoardTUIConfig) (in *io.PipeWriter, out *lockedBuffer, done chan error) {
	t.Helper()
	ts := httptest.NewServer(stub.handler())
	t.Cleanup(ts.Close)
	g := clitui.GlobalConfig{Endpoint: ts.URL, Issuer: "hub-local", Subject: "human:alice", Owner: "human:alice", ClientID: "nervctl-run"}
	clients, err := clitui.NewClients(g, ts.Client())
	if err != nil {
		t.Fatalf("创建客户端失败: %v", err)
	}
	pr, pw := io.Pipe()
	out, done = &lockedBuffer{}, make(chan error, 1)
	cfg.IO = clitui.IOStreams{In: pr, Out: out, Err: &bytes.Buffer{}}
	cfg.Clients, cfg.Global, cfg.Width, cfg.Height = clients, g, 130, 32
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	go func() { done <- clitui.RunBoardTUI(ctx, cfg) }()
	return pw, out, done
}

func quitTUI(t *testing.T, in *io.PipeWriter, done chan error) {
	t.Helper()
	go func() { _, _ = in.Write([]byte("q")) }() // 消息循环卡死时写入会一直阻塞，由下方超时判定失败
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("控制台退出异常: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("按 q 后未能及时退出，消息循环疑似卡死")
	}
	_ = in.Close()
}

// TestTUISwitchSwarmWhileOnlyScopeStreamLive 验证在线状态完全由当前蜂群的流决定时，切群引起的状态变化不会卡死消息循环。
func TestTUISwitchSwarmWhileOnlyScopeStreamLive(t *testing.T) {
	t.Parallel()
	stub := newTUIActionStub()
	stub.summaryDown = true
	ext := make(chan string, 1)
	in, out, done := runTUI(t, stub, clitui.BoardTUIConfig{
		InitialSwarm: "sw-alpha", Interval: 5 * time.Second, ExternalSwarmCh: ext,
		FetchFn: func(_ context.Context, id string) (clitui.BoardSnapshot, error) {
			snap := sampleRichBoardSnapshot()
			snap.SelectedSwarmID = id
			return snap, nil
		},
	})
	waitFor(t, "当前蜂群的流上线", func() bool { return strings.Contains(out.String(), "LIVE") })
	ext <- "sw-beta"
	waitFor(t, "订阅新蜂群", func() bool {
		stub.mu.Lock()
		defer stub.mu.Unlock()
		return len(stub.tailScopesSeen) >= 2 && strings.Contains(stub.tailScopesSeen[1], "sw-beta")
	})
	quitTUI(t, in, done)
}

// TestTUIStreamFallbackToPoll 验证流不可用时平滑退回定时轮询，并如实标示状态。
func TestTUIStreamFallbackToPoll(t *testing.T) {
	t.Parallel()
	stub := newTUIActionStub()
	stub.streamAvailable = false
	var calls atomic.Int32
	in, out, done := runTUI(t, stub, clitui.BoardTUIConfig{
		InitialSwarm: "sw-alpha", Interval: 80 * time.Millisecond,
		FetchFn: func(context.Context, string) (clitui.BoardSnapshot, error) {
			calls.Add(1)
			return sampleRichBoardSnapshot(), nil
		},
	})
	waitFor(t, "轮询刷新", func() bool { return calls.Load() >= 3 })
	quitTUI(t, in, done)
	if !strings.Contains(out.String(), "轮询") || strings.Contains(out.String(), "LIVE") {
		t.Fatal("流不可用时顶栏应标示「轮询」")
	}
}

// TestTUIHintsWithoutTarget 验证缺少操作对象时给出中文指引且提示会自动消失，浏览器打不开时给出可复制地址。
func TestTUIHintsWithoutTarget(t *testing.T) {
	t.Parallel()
	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		OnFocusAgentPane: func(clitui.BoardAgentItem) error { return nil },
		OpenURLFn:        func(string) error { return errors.New("headless ssh: xdg-open not found") },
	})
	assertContains(t, "快照到达前", m.Render(130, 30), "正在连接 NERV 服务端", "[plain]")
	for key, want := range map[string]string{"m": "请先进入一个蜂群", "n": "请先进入一个蜂群", "X": "请先进入一个蜂群", "f": "请先选中一个成员", "s": "请先选中一个成员", "t": "选中一个任务", "p": "请先选中一个讨论室", "a": "当前没有待处理的审批"} {
		if press(m, key) == nil {
			t.Fatalf("按 %s 应返回提示的自动清除命令", key)
		}
		for _, dim := range append(slices.Clone(frameDims), [2]int{48, 20}, [2]int{40, 14}) {
			assertFrame(t, "提示", m.Render(dim[0], dim[1]), dim[0], dim[1])
		}
		assertContains(t, "按 "+key, m.Render(130, 30), want)
	}

	m.ApplySnapshot(sampleRichBoardSnapshot(), nil)
	assertContains(t, "支持跳转的宿主", m.Render(130, 30), "[f 跳终端]")
	settleUntil(t, m, press(m, "o"), "浏览器打开失败", frameHas(m, "没能打开浏览器，请手动复制地址"))
	assertContains(t, "可复制地址", m.Render(150, 40), "http://127.0.0.1:7420/agents")

	plain := newModel(sampleRichBoardSnapshot(), "sw-alpha")
	assertNotContains(t, "不支持跳转的宿主", plain.Render(150, 40), "跳终端")
	press(plain, "f")
	assertContains(t, "不支持跳转的宿主", plain.Render(150, 40), "当前终端不支持跳转")
}

// TestTUIStreamLiveRefreshSwarmSwitchAndExternalHook 验证实时流 LIVE 标志、事件触发刷新、切群重启流与 ExternalSwarmCh 联动无泄漏。
func TestTUIStreamLiveRefreshSwarmSwitchAndExternalHook(t *testing.T) {
	t.Parallel()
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

// TestTUIAgentActivityStaleResponseDropped 验证选中成员的活动摘要异步加载，且先发后至的旧响应不会覆盖当前对象。
func TestTUIAgentActivityStaleResponseDropped(t *testing.T) {
	t.Parallel()
	rig := newTUIRig(t, sampleWorkbenchSnapshot())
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
	rig.settle(t, sendKey(m, 'j'), "builder 活动", frameHas(m, "活动来自 ag-a2"))
	close(stub.slowActivityGate)
	_, _ = m.Update(<-staleCh)
	frame := m.Render(150, 40)
	assertContains(t, "旧响应到达后", frame, "活动来自 ag-a2", "调用工具")
	assertNotContains(t, "旧响应到达后", frame, "活动来自 ag-a1")
}
