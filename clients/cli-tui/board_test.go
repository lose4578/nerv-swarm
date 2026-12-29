package clitui_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"connectrpc.com/connect"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type boardTestStub struct {
	nervv1connect.UnimplementedSwarmServiceHandler
	nervv1connect.UnimplementedCollabServiceHandler
	nervv1connect.UnimplementedInboxServiceHandler
	nervv1connect.UnimplementedDiagnosticServiceHandler
	nervv1connect.UnimplementedMeshServiceHandler
	nervv1alpha1connect.UnimplementedTaskBoardServiceHandler
	nervv1alpha1connect.UnimplementedGlobalForumServiceHandler

	mu              sync.Mutex
	repoA           string
	repoB           string
	repoSub         string
	worktreeA2      string
	pendingCards    uint32
	unblockAgents   bool
	listSwarmsCalls int
	readScopes      []string
	rpcDelay        time.Duration
	afterFirstDelay time.Duration
	now             time.Time

	browseForum func(ctx context.Context) ([]*nervv1.BoardMessage, error) // 为 nil 时等同服务端未实现
	roster      *boardRoster                                              // 非 nil 时整体替换默认的项目、蜂群与成员
}

type boardRoster struct {
	projects []*nervv1.Project
	swarms   []*nervv1.Swarm
	agents   []*nervv1.Agent
}

func (s *boardTestStub) BrowseGlobalForum(ctx context.Context, _ *connect.Request[nervv1alpha1.BrowseGlobalForumRequest]) (*connect.Response[nervv1alpha1.BrowseGlobalForumResponse], error) {
	if s.browseForum == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, nil)
	}
	posts, err := s.browseForum(ctx)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&nervv1alpha1.BrowseGlobalForumResponse{Posts: posts}), nil
}

func (s *boardTestStub) sleepRPC(ctx context.Context, isListSwarms bool) error {
	s.mu.Lock()
	d := s.rpcDelay
	if !isListSwarms && s.afterFirstDelay > 0 && s.listSwarmsCalls > 1 {
		d = s.afterFirstDelay
	}
	if isListSwarms && s.afterFirstDelay > 0 && s.listSwarmsCalls >= 1 {
		d = s.afterFirstDelay
	}
	s.mu.Unlock()
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *boardTestStub) handler() http.Handler {
	mux := http.NewServeMux()
	p, h := nervv1connect.NewSwarmServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewCollabServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewInboxServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewDiagnosticServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewMeshServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewTaskBoardServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewGlobalForumServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *boardTestStub) ListNodes(ctx context.Context, _ *connect.Request[nervv1.ListNodesRequest]) (*connect.Response[nervv1.ListNodesResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	return connect.NewResponse(&nervv1.ListNodesResponse{
		Nodes: []*nervv1.Node{
			{
				NodeId:          "node-local",
				OwnerId:         "human:local",
				State:           nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
				Online:          true,
				DirectLatencyMs: 3,
				Beacon: &nervv1.NodeBeacon{
					NodeId:      "node-local",
					Hostname:    "dev-box",
					Os:          "linux",
					Arch:        "amd64",
					Harnesses:   []string{"claude", "codex"},
					LocalSwarms: []string{"sw-alpha"},
				},
			},
			{
				NodeId:  "node-remote-2",
				OwnerId: "human:local",
				State:   nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
				Online:  false,
				Beacon: &nervv1.NodeBeacon{
					NodeId:    "node-remote-2",
					Hostname:  "gpu-02",
					Os:        "linux",
					Arch:      "arm64",
					Harnesses: []string{"opencode"},
				},
			},
		},
	}), nil
}

func (s *boardTestStub) GetCapabilities(ctx context.Context, _ *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion: "nerv/1",
		AuthorityId:     "hub-local",
		AuthorityName:   "Nerv Local",
		LocalTrustOnly:  true,
		TcbOrigin:       "http://127.0.0.1:7421",
	}), nil
}

func (s *boardTestStub) ListProjects(ctx context.Context, _ *connect.Request[nervv1.ListProjectsRequest]) (*connect.Response[nervv1.ListProjectsResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	if s.roster != nil {
		return connect.NewResponse(&nervv1.ListProjectsResponse{Projects: s.roster.projects}), nil
	}
	projs := []*nervv1.Project{
		{ProjectId: "proj-alpha", Name: "Alpha", RepoIds: []string{s.repoA}},
		{ProjectId: "proj-beta", Name: "Beta", RepoIds: []string{s.repoB}},
	}
	if s.repoSub != "" {
		projs = append(projs, &nervv1.Project{ProjectId: "proj-sub", Name: "AlphaSub", RepoIds: []string{s.repoSub}})
	}
	return connect.NewResponse(&nervv1.ListProjectsResponse{
		Projects: projs,
	}), nil
}

func (s *boardTestStub) ListSwarms(ctx context.Context, _ *connect.Request[nervv1.ListSwarmsRequest]) (*connect.Response[nervv1.ListSwarmsResponse], error) {
	if err := s.sleepRPC(ctx, true); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.listSwarmsCalls++
	s.mu.Unlock()
	if s.roster != nil {
		return connect.NewResponse(&nervv1.ListSwarmsResponse{Swarms: s.roster.swarms}), nil
	}
	swarms := []*nervv1.Swarm{
		{
			SwarmId:     "sw-alpha",
			ProjectId:   "proj-alpha",
			AuthorityId: "hub-local",
			HomeStream:  &nervv1.StreamKey{AuthorityId: "hub-local", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-alpha", HomeEpoch: 1},
			Brief:       &nervv1.SwarmBrief{Title: "Alpha 并发重构"},
			TrustMode:   nervv1.TrustMode_TRUST_MODE_OPEN,
		},
		{
			SwarmId:     "sw-beta",
			ProjectId:   "proj-beta",
			AuthorityId: "hub-local",
			HomeStream:  &nervv1.StreamKey{AuthorityId: "hub-local", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-beta", HomeEpoch: 1},
			Brief:       &nervv1.SwarmBrief{Title: "Beta 前端联调"},
			TrustMode:   nervv1.TrustMode_TRUST_MODE_OPEN,
		},
	}
	if s.repoSub != "" {
		swarms = append(swarms, &nervv1.Swarm{
			SwarmId:     "sw-sub",
			ProjectId:   "proj-sub",
			AuthorityId: "hub-local",
			HomeStream:  &nervv1.StreamKey{AuthorityId: "hub-local", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-sub", HomeEpoch: 1},
			Brief:       &nervv1.SwarmBrief{Title: "Alpha 子模块"},
			TrustMode:   nervv1.TrustMode_TRUST_MODE_OPEN,
		})
	}
	return connect.NewResponse(&nervv1.ListSwarmsResponse{
		Swarms: swarms,
	}), nil
}

func (s *boardTestStub) GetMeshOverview(ctx context.Context, _ *connect.Request[nervv1.GetMeshOverviewRequest]) (*connect.Response[nervv1.GetMeshOverviewResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	s.mu.Lock()
	pc := s.pendingCards
	s.mu.Unlock()
	return connect.NewResponse(&nervv1.GetMeshOverviewResponse{
		Swarms: []*nervv1.SwarmSummary{
			{SwarmId: "sw-alpha", ProjectId: "proj-alpha", StatusBadge: "working", WorkingAgents: 1, WaitingAgents: 1, BlockedAgents: 1, PendingSovereignCards: pc},
			{SwarmId: "sw-beta", ProjectId: "proj-beta", StatusBadge: "waiting", WorkingAgents: 1, WaitingAgents: 1},
		},
		PendingCardsTotal: pc,
		LocalTrustOnly:    true,
	}), nil
}

func (s *boardTestStub) ListAgents(ctx context.Context, _ *connect.Request[nervv1.ListAgentsRequest]) (*connect.Response[nervv1.ListAgentsResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	if s.roster != nil {
		return connect.NewResponse(&nervv1.ListAgentsResponse{Agents: s.roster.agents}), nil
	}
	s.mu.Lock()
	unblock := s.unblockAgents
	wtA2 := s.worktreeA2
	s.mu.Unlock()

	builderState := nervv1.RuntimeState_RUNTIME_STATE_BLOCKED
	builderBlkKind := nervv1.BlockedKind_BLOCKED_KIND_PERMISSION
	builderBlkReason := "等待文件写入权限签字"
	if unblock {
		builderState = nervv1.RuntimeState_RUNTIME_STATE_WORKING
		builderBlkKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
		builderBlkReason = ""
	}
	var builderMeta *nervv1.AgentDisplayMeta
	if wtA2 != "" {
		builderMeta = &nervv1.AgentDisplayMeta{Tokens: map[string]string{
			"worktree_path": wtA2, "effort": "high", "permission_mode": "PERMISSION_MODE_AUTO_WORKSPACE",
		}}
	}
	return connect.NewResponse(&nervv1.ListAgentsResponse{
		Agents: []*nervv1.Agent{
			{
				AgentId:          "ag-a1",
				SwarmId:          "sw-alpha",
				Name:             "coordinator",
				Role:             "coordinator",
				Harness:          "claude",
				Model:            "sonnet-4",
				RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WORKING,
				WorkspaceBinding: &nervv1.WorkspaceBinding{RepoId: s.repoA, WorktreeId: "wt-main"},
			},
			{
				AgentId:          "ag-a2",
				SwarmId:          "sw-alpha",
				Name:             "builder",
				Role:             "worker",
				Harness:          "codex",
				Model:            "gpt-5.4",
				RuntimeState:     builderState,
				BlockedKind:      builderBlkKind,
				BlockedReason:    builderBlkReason,
				WorkspaceBinding: &nervv1.WorkspaceBinding{RepoId: s.repoA, WorktreeId: "feat/tui"},
				DisplayMeta:      builderMeta,
			},
			{
				AgentId:      "ag-a3",
				SwarmId:      "sw-alpha",
				Name:         "verifier",
				Role:         "verifier",
				Harness:      "pi",
				RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
			},
			{
				AgentId:          "ag-b1",
				SwarmId:          "sw-beta",
				Name:             "ui-worker",
				Role:             "worker",
				Harness:          "opencode",
				RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_WORKING,
				WorkspaceBinding: &nervv1.WorkspaceBinding{RepoId: s.repoB, WorktreeId: "wt-beta"},
			},
			{
				AgentId:      "ag-b2",
				SwarmId:      "sw-beta",
				Name:         "old-worker",
				Role:         "worker",
				Harness:      "sdk",
				RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_DEAD,
			},
		},
	}), nil
}

func (s *boardTestStub) ReadMessages(ctx context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.readScopes = append(s.readScopes, req.Msg.GetScopeRef())
	s.mu.Unlock()
	return connect.NewResponse(&nervv1.ReadMessagesResponse{
		Messages: []*nervv1.BoardMessage{
			{
				Ref:              &nervv1.EventRef{Seq: 12},
				ScopeRef:         req.Msg.GetScopeRef(),
				EventUri:         req.Msg.GetScopeRef() + "/12",
				Channel:          "main",
				From:             "builder",
				Intent:           nervv1.IntentKind_INTENT_KIND_DONE,
				Body:             "已完成 TUI 渲染框架并跑通竞态单测",
				ResolvedMentions: []string{"coordinator"},
				CreatedAt:        timestamppb.New(s.now.Add(-15 * time.Second)),
			},
		},
	}), nil
}

func (s *boardTestStub) ListRooms(ctx context.Context, _ *connect.Request[nervv1.ListRoomsRequest]) (*connect.Response[nervv1.ListRoomsResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	return connect.NewResponse(&nervv1.ListRoomsResponse{
		Rooms: []*nervv1.RoomSummary{
			{
				RoomScopeRef: "room://hub-local/rm-design/1",
				ProjectId:    "proj-beta",
				Config:       &nervv1.ScopeConfig{Topic: "面板架构评审", Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND},
				State:        &nervv1.RoomStateHeader{Round: 1, Phase: nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING, CommittedCount: 2, VoterCount: 3,
					MyRole: nervv1.RoomRole_ROOM_ROLE_VOTER, AllowedActions: []string{"commit_entry"}},
			},
		},
	}), nil
}

func (s *boardTestStub) ListTasks(ctx context.Context, req *connect.Request[nervv1alpha1.ListTasksRequest]) (*connect.Response[nervv1alpha1.ListTasksResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	return connect.NewResponse(&nervv1alpha1.ListTasksResponse{
		Tasks: []*nervv1alpha1.SwarmTask{
			{TaskId: "tk-1", SwarmId: req.Msg.GetSwarmId(), Title: "实现 herdr 宿主探测", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE, Priority: nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH, AssigneeAgentId: "ag-a1"},
			{TaskId: "tk-2", SwarmId: req.Msg.GetSwarmId(), Title: "补齐状态栏摘要", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS, Priority: nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL, AssigneeAgentId: "ag-a2"},
			{TaskId: "tk-3", SwarmId: req.Msg.GetSwarmId(), Title: "处理审批卡阻塞", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED, BlockedReason: "待人工签字"},
		},
	}), nil
}

func (s *boardTestStub) ListInbox(ctx context.Context, _ *connect.Request[nervv1.ListInboxRequest]) (*connect.Response[nervv1.ListInboxResponse], error) {
	if err := s.sleepRPC(ctx, false); err != nil {
		return nil, err
	}
	s.mu.Lock()
	pc := s.pendingCards
	s.mu.Unlock()
	if pc == 0 {
		return connect.NewResponse(&nervv1.ListInboxResponse{}), nil
	}
	return connect.NewResponse(&nervv1.ListInboxResponse{
		PendingCardsTotal: pc,
		Items: []*nervv1.InboxItem{
			{
				ItemId:  "item-1",
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				SwarmId: "sw-alpha",
				AgentId: "ag-a2",
				Card: &nervv1.PendingConfirmationCard{
					CardId:           "card-perm-1",
					ShortCode:        "PERM-7788",
					Kind:             nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
					State:            nervv1.CardState_CARD_STATE_OPEN,
					ActionType:       "allow_write",
					AuthorityName:    "Nerv Local",
					RequiredPresence: nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
					RenderedParams: []*nervv1.RenderedParamLine{
						{Label: "path", NewValue: "clients/cli-tui/board_tui.go"},
					},
					ExpiresAt: timestamppb.New(s.now.Add(185 * time.Second)),
				},
			},
		},
	}), nil
}

func TestBoardJSONSnapshotCWDMatchAndWatchStream(t *testing.T) {
	now := time.Unix(1760000000, 0)
	repoA := filepath.Join(t.TempDir(), "alpha-repo")
	repoB := filepath.Join(t.TempDir(), "beta-repo")
	stub := &boardTestStub{repoA: repoA, repoB: repoB, pendingCards: 2, now: now}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	app := newTestApp(ts, false)
	app.NowUnix = func() int64 { return now.Unix() }

	// 1. 单次 --json 快照：传入 --cwd 命中 repoB/sub，sw-beta 必须置顶并被自动选中
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "board", "--cwd", filepath.Join(repoB, "pkg", "ui"), "--json")
	if code != clitui.ExitOK {
		t.Fatalf("board --json 失败: code=%d err=%s", code, errOut)
	}
	var snap clitui.BoardSnapshot
	if err := json.Unmarshal([]byte(out), &snap); err != nil {
		t.Fatalf("解析 board JSON 失败: %v\nraw=%s", err, out)
	}
	if snap.SelectedSwarmID != "sw-beta" || len(snap.Swarms) != 2 || !snap.Swarms[0].CWDMatched || snap.Swarms[0].SwarmID != "sw-beta" {
		t.Fatalf("--cwd 置顶排序不符预期: selected=%q swarms=%+v", snap.SelectedSwarmID, snap.Swarms)
	}
	if len(snap.Agents) != 5 || len(snap.Messages) != 1 || !snap.Messages[0].Done || len(snap.Tasks) != 3 || len(snap.InboxCards) != 1 || len(snap.Nodes) != 2 {
		t.Fatalf("快照核心数据不完整: agents=%d msgs=%d tasks=%d inbox=%d nodes=%d", len(snap.Agents), len(snap.Messages), len(snap.Tasks), len(snap.InboxCards), len(snap.Nodes))
	}
	if snap.Nodes[0].NodeID != "node-local" || !snap.Nodes[0].Online || snap.Summary.NodesTotal != 2 || snap.Summary.NodesOnline != 1 {
		t.Fatalf("节点摘要不符预期: nodes=%+v summary=%+v", snap.Nodes, snap.Summary)
	}
	if snap.InboxCards[0].ShortCode != "PERM-7788" || snap.InboxCards[0].ExpiresInSec != 185 || !strings.Contains(snap.InboxCards[0].DirectHint, "nervctl inbox show card-perm-1") {
		t.Fatalf("待审批卡字段不符预期: %+v", snap.InboxCards[0])
	}
	if snap.UpdatedAt == "" {
		t.Fatal("updated_at 不能为空")
	}
	// 增量字段：项目按当前目录置顶并汇总活态，蜂群补充 dead_agents
	if ps := snap.Projects; len(ps) != 2 || ps[0].ProjectID != "proj-beta" || ps[0].Name != "Beta" || !ps[0].CWDMatched || ps[0].ActiveSwarms != 1 || ps[0].LiveAgents != 1 ||
		!slices.Contains(ps[0].RepoPaths, repoB) || ps[1].ProjectID != "proj-alpha" || ps[1].CWDMatched || ps[1].LiveAgents != 3 || ps[1].PendingCards != 2 {
		t.Fatalf("projects 汇总不符预期: %+v", snap.Projects)
	}
	if snap.Swarms[0].DeadAgents != 1 || !strings.Contains(out, `"dead_agents"`) {
		t.Fatalf("dead_agents 应统计已退出成员: %+v", snap.Swarms[0])
	}

	// 2. --json --watch 持续输出多行 NDJSON，context 取消后以 0 干净退出
	watchCtx, cancel := context.WithTimeout(context.Background(), 550*time.Millisecond)
	defer cancel()
	var watchOut, watchErr bytes.Buffer
	app.IO.Out = &watchOut
	app.IO.Err = &watchErr
	wCode := app.Run(watchCtx, []string{"--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--json", "--watch", "--interval", "200ms"})
	if wCode != clitui.ExitOK {
		t.Fatalf("board --json --watch 退出码异常: code=%d err=%s", wCode, watchErr.String())
	}
	lines := strings.Split(strings.TrimSpace(watchOut.String()), "\n")
	if len(lines) < 2 {
		t.Fatalf("watch 模式应推送至少 2 帧 NDJSON，实际 %d 帧:\n%s", len(lines), watchOut.String())
	}
	for i, line := range lines {
		var frame clitui.BoardSnapshot
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("第 %d 行不是合法单行 NDJSON: %v\nline=%s", i, err, line)
		}
		if frame.SelectedSwarmID != "sw-alpha" {
			t.Fatalf("第 %d 帧未保持选中 sw-alpha: %q", i, frame.SelectedSwarmID)
		}
	}
}

// TestBoardProjectsAggregationAndDefaultSelection 验证项目汇总、排序、未登记项目归集，以及默认蜂群绝不落在已结束旧群上。
func TestBoardProjectsAggregationAndDefaultSelection(t *testing.T) {
	t.Parallel()
	const (
		working = nervv1.RuntimeState_RUNTIME_STATE_WORKING
		waiting = nervv1.RuntimeState_RUNTIME_STATE_WAITING
		dead    = nervv1.RuntimeState_RUNTIME_STATE_DEAD
	)
	swarm := func(id, project string) *nervv1.Swarm { return &nervv1.Swarm{SwarmId: id, ProjectId: project} }
	agent := func(id, swarmID string, state nervv1.RuntimeState, worktree string) *nervv1.Agent {
		return &nervv1.Agent{AgentId: id, SwarmId: swarmID, Name: id, RuntimeState: state,
			DisplayMeta: &nervv1.AgentDisplayMeta{Tokens: map[string]string{"worktree_path": worktree}}}
	}
	projects := []*nervv1.Project{
		{ProjectId: "p-zeta", Name: "zeta", RepoIds: []string{"/repo/zeta"}},
		{ProjectId: "p-idle", Name: "idle"},
		{ProjectId: "p-nerv", Name: "nerv", OwnerId: "human:alice", RepoIds: []string{"/repo/nerv"}, ForumScopeRef: "forum://hub-local/project.p-nerv/1"},
	}
	full := &boardRoster{
		projects: projects,
		swarms: []*nervv1.Swarm{
			swarm("sw-1-old", "p-nerv"), swarm("sw-2-run", "p-nerv"), swarm("sw-3-new", "p-nerv"),
			swarm("sw-4-legacy", "proj-ghost"), swarm("sw-5-loose", ""), swarm("sw-6-old", "p-zeta"),
		},
		agents: []*nervv1.Agent{
			agent("ag-1", "sw-1-old", dead, ""), agent("ag-2", "sw-2-run", working, "/wt/nerv-tui"), agent("ag-2d", "sw-2-run", dead, ""),
			agent("ag-4", "sw-4-legacy", working, ""), agent("ag-5", "sw-5-loose", waiting, ""), agent("ag-6", "sw-6-old", dead, ""),
		},
	}
	ended := &boardRoster{projects: projects, swarms: []*nervv1.Swarm{full.swarms[0], full.swarms[5]}, agents: []*nervv1.Agent{full.agents[0], full.agents[5]}}
	for _, tc := range []struct {
		name     string
		roster   *boardRoster
		args     []string
		selected string
		order    []string
	}{
		{"当前目录项目置顶并跳过旧群", full, []string{"--cwd", "/repo/nerv/internal"}, "sw-2-run", []string{"nerv", "proj-ghost", "未分组", "idle", "zeta"}},
		{"成员独立工作树同样算当前目录", full, []string{"--cwd", "/wt/nerv-tui"}, "sw-2-run", []string{"nerv", "proj-ghost", "未分组", "idle", "zeta"}},
		{"当前目录项目只有旧群时改选其他活跃群", full, []string{"--cwd", "/repo/zeta"}, "sw-2-run", []string{"zeta", "nerv", "proj-ghost", "未分组", "idle"}},
		{"没有匹配目录", full, []string{"--cwd", "/elsewhere"}, "sw-2-run", []string{"nerv", "proj-ghost", "未分组", "idle", "zeta"}},
		{"显式指定旧群", full, []string{"--cwd", "/repo/nerv", "--swarm", "sw-1-old"}, "sw-1-old", nil},
		{"全部已结束时仍给出有效蜂群", ended, []string{"--cwd", "/repo/zeta"}, "sw-6-old", []string{"zeta", "idle", "nerv"}},
		{"只有项目没有蜂群", &boardRoster{projects: projects}, []string{"--cwd", "/elsewhere"}, "", []string{"idle", "nerv", "zeta"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := httptest.NewServer((&boardTestStub{roster: tc.roster, now: time.Unix(1760000000, 0)}).handler())
			defer ts.Close()
			code, out, errOut := runCLI(newTestApp(ts, false), append([]string{"--endpoint", ts.URL, "board", "--json"}, tc.args...)...)
			if code != clitui.ExitOK {
				t.Fatalf("board --json 失败: code=%d err=%s", code, errOut)
			}
			var snap clitui.BoardSnapshot
			if err := json.Unmarshal([]byte(out), &snap); err != nil {
				t.Fatalf("解析快照失败: %v", err)
			}
			if snap.SelectedSwarmID != tc.selected {
				t.Fatalf("默认蜂群应为 %q，实际 %q", tc.selected, snap.SelectedSwarmID)
			}
			byID := map[string]clitui.BoardProjectItem{}
			var order []string
			for _, p := range snap.Projects {
				byID[p.ProjectID] = p
				order = append(order, p.Name)
			}
			if tc.order != nil && !slices.Equal(order, tc.order) {
				t.Fatalf("项目顺序应为 %v，实际 %v", tc.order, order)
			}
			if tc.roster != full {
				return
			}
			nerv := byID["p-nerv"]
			if nerv.OwnerID != "human:alice" || nerv.ForumScopeRef != "forum://hub-local/project.p-nerv/1" || !slices.Equal(nerv.RepoPaths, []string{"/repo/nerv", "/wt/nerv-tui"}) ||
				nerv.ActiveSwarms != 2 || nerv.ArchivedSwarms != 1 || nerv.LiveAgents != 1 {
				t.Fatalf("nerv 项目汇总不符预期（新空群算活跃、旧群算已结束）: %+v", nerv)
			}
			if z := byID["p-zeta"]; z.ActiveSwarms != 0 || z.ArchivedSwarms != 1 {
				t.Fatalf("zeta 项目应只有 1 个已结束蜂群: %+v", z)
			}
			if g, loose := byID["proj-ghost"], byID[""]; g.ActiveSwarms != 1 || loose.Name != "未分组" || loose.LiveAgents != 1 {
				t.Fatalf("未登记项目的蜂群应归入兼容项目: %+v %+v", g, loose)
			}
		})
	}
}

// TestBoardSnapshotForumOptionalAndExtendedFields 验证论坛数据随快照并发拉取，且未实现、报错或挂起都绝不阻断主刷新；
// 同时守住新增字段的取值来源与既有 JSON 字段名。
func TestBoardSnapshotForumOptionalAndExtendedFields(t *testing.T) {
	now := time.Unix(1760000000, 0)
	posts := []*nervv1.BoardMessage{
		{Ref: &nervv1.EventRef{Seq: 3}, From: "ag-a1", Title: "较早的帖子", Body: "早期结论"},
		{Ref: &nervv1.EventRef{Seq: 9}, From: "ag-a2", Title: "最新的帖子", Body: "中文检索结论", RefUris: []string{"board://hub-local/sw-alpha/1/12"}, CreatedAt: timestamppb.New(now)},
	}
	for _, tc := range []struct {
		name      string
		browse    func(ctx context.Context) ([]*nervv1.BoardMessage, error)
		wantPosts int
		wantKey   bool
	}{
		{"正常返回", func(context.Context) ([]*nervv1.BoardMessage, error) { return posts, nil }, 2, true},
		{"服务端未实现", nil, 0, false},
		{"服务端报错", func(context.Context) ([]*nervv1.BoardMessage, error) {
			return nil, connect.NewError(connect.CodeInternal, io.ErrUnexpectedEOF)
		}, 0, false},
		{"服务端挂起", func(ctx context.Context) ([]*nervv1.BoardMessage, error) { <-ctx.Done(); return nil, ctx.Err() }, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &boardTestStub{repoA: "/repo/a", repoB: "/repo/b", worktreeA2: "/repo/a/wt-tui", pendingCards: 1, now: now, browseForum: tc.browse}
			ts := httptest.NewServer(stub.handler())
			defer ts.Close()
			app := newTestApp(ts, false)
			app.NowUnix = func() int64 { return now.Unix() }

			start := time.Now()
			code, out, errOut := runCLI(app, "--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--json")
			if elapsed := time.Since(start); code != clitui.ExitOK || elapsed > 1500*time.Millisecond {
				t.Fatalf("论坛状态不应影响主刷新: code=%d 耗时=%v err=%s", code, elapsed, errOut)
			}
			var snap clitui.BoardSnapshot
			if err := json.Unmarshal([]byte(out), &snap); err != nil {
				t.Fatalf("解析快照失败: %v", err)
			}
			if len(snap.ForumPosts) != tc.wantPosts || strings.Contains(out, `"forum_posts"`) != tc.wantKey {
				t.Fatalf("论坛帖数应为 %d，实际 %+v", tc.wantPosts, snap.ForumPosts)
			}
			if tc.wantPosts > 0 && (snap.ForumPosts[0].Seq != 9 || snap.ForumPosts[0].Title != "最新的帖子" || len(snap.ForumPosts[0].RefURIs) != 1 || snap.ForumPosts[0].CreatedAt == "") {
				t.Fatalf("论坛帖应最新在前且字段完整: %+v", snap.ForumPosts)
			}
			if len(snap.Agents) != 5 || len(snap.Messages) != 1 || len(snap.Rooms) != 1 || len(snap.Tasks) != 3 {
				t.Fatalf("主数据不完整: agents=%d msgs=%d rooms=%d tasks=%d", len(snap.Agents), len(snap.Messages), len(snap.Rooms), len(snap.Tasks))
			}
			if rm := snap.Rooms[0]; rm.MyRole != "VOTER" || !slices.Equal(rm.AllowedActions, []string{"commit_entry"}) {
				t.Fatalf("会议室个人视角应取自 ListRooms: %+v", rm)
			}
			i := slices.IndexFunc(snap.Agents, func(ag clitui.BoardAgentItem) bool { return ag.AgentID == "ag-a2" })
			if ag := snap.Agents[i]; ag.Effort != "high" || ag.PermissionMode != "AUTO_WORKSPACE" {
				t.Fatalf("Effort / PermissionMode 应取自服务端展示元数据: %+v", ag)
			}
			for _, key := range []string{`"selected_swarm_id"`, `"swarms"`, `"nodes"`, `"agents"`, `"messages"`, `"rooms"`, `"tasks"`, `"inbox_cards"`, `"summary"`, `"updated_at"`, `"agent_id"`, `"runtime_state"`, `"room_scope_ref"`, `"short_code"`,
				`"project_id"`, `"working_agents"`, `"waiting_agents"`, `"blocked_agents"`, `"pending_cards"`, `"cwd_matched"`, `"tcb_url"`} {
				if !strings.Contains(out, key) {
					t.Fatalf("既有 JSON 字段 %s 不得改名或删除", key)
				}
			}
		})
	}
}

func TestBoardInteractiveTUIViewsKeysAndHerdrSidebarHook(t *testing.T) {
	now := time.Unix(1760000000, 0)
	stub := &boardTestStub{repoA: "/repo/a", repoB: "/repo/b", pendingCards: 1, now: now}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	runner := &mockTermRunner{}
	probe := fakeProbe(
		map[string]string{"HERDR_ENV": "1", "HERDR_WORKSPACE_ID": "wA", "HERDR_PANE_ID": "wA:p1"},
		map[string]string{"herdr": "/bin/herdr"},
		t.TempDir(),
	)

	pr, pw := io.Pipe()
	app := newTestApp(ts, true)
	app.NowUnix = func() int64 { return now.Unix() }
	app.TermRunner = runner
	app.TermProbe = &probe
	app.IO.In = pr

	// 依次浏览四个视图，再刷新并退出，留足单帧渲染间隔供 Bubble Tea v2 渲染全部视图
	go func() {
		defer pw.Close()
		for _, ch := range []string{"2", "3", "4", "1", "r", "q"} {
			time.Sleep(45 * time.Millisecond)
			_, _ = pw.Write([]byte(ch))
		}
	}()

	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--interval", "500ms")
	if code != clitui.ExitOK {
		t.Fatalf("交互式 TUI 运行失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "\x1b[?1049h") || !strings.Contains(out, "\x1b[?1049l") {
		t.Fatalf("交互式 TUI 必须进入并在退出时恢复备用屏")
	}
	for _, want := range []string{
		"1 成员",
		"2 聊天",
		"3 审批与任务",
		"4 讨论室",
		"项目与蜂群",
		"全局总览 · 节点 1/2",
		"sw-alpha",
		"builder",
		"[完成]",
		"面板架构评审",
		"PERM-7788",
		"实现 herdr 宿主探测",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("TUI 渲染帧缺少关键内容 %q", want)
		}
	}

	// 等待异步 herdr workspace report-metadata 双色 Token 上报完成（$nerv + $nerv_alert）
	deadline := time.Now().Add(1 * time.Second)
	foundMeta := false
	for time.Now().Before(deadline) {
		for _, c := range runner.snapshotCalls() {
			if c.Name == "/bin/herdr" && len(c.Args) >= 8 &&
				c.Args[0] == "workspace" && c.Args[1] == "report-metadata" && c.Args[2] == "wA" &&
				slices.Contains(c.Args, "nerv=sw:2 ag:4") &&
				slices.Contains(c.Args, "nerv_alert=▲1 blk:1") {
				foundMeta = true
				break
			}
		}
		if foundMeta {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !foundMeta {
		t.Fatalf("在 HERDR_ENV=1 下交互看板应按双色 Token 上报 herdr workspace report-metadata（nerv + nerv_alert），实际调用: %+v", runner.snapshotCalls())
	}
}

func TestBoardHelpAndFlagValidation(t *testing.T) {
	app := newTestApp(nil, false)

	code, out, errOut := runCLI(app, "board", "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("board --help 失败: code=%d err=%s", code, errOut)
	}
	for _, flagName := range []string{"--swarm", "--cwd", "--overlay", "--popup", "--split", "--tab", "--bg", "--host", "--json", "--watch", "--interval"} {
		if !strings.Contains(out, flagName) {
			t.Fatalf("board --help 缺少 %s:\n%s", flagName, out)
		}
	}

	// 互斥布局参数拦截（含 --overlay）
	for _, conflict := range [][]string{
		{"board", "--popup", "--split"},
		{"board", "--overlay", "--popup"},
		{"board", "--overlay", "--split"},
		{"board", "--overlay", "--tab"},
		{"board", "--overlay", "--bg"},
		{"board", "--split", "right", "--json"},
		{"board", "--overlay", "--json"},
		{"board", "--overlay", "--watch"},
	} {
		code, _, errOut = runCLI(app, conflict...)
		if code != clitui.ExitInvalidArgument {
			t.Fatalf("冲突参数 %v 应返回退出码 2，实际 %d err=%s", conflict, code, errOut)
		}
	}

	// --overlay 在 herdr 宿主下走 UDS plugin.pane.open (board_overlay) 并透传环境参数
	var gotOverlayReq map[string]any
	herdrProbe := fakeProbe(
		map[string]string{
			"HERDR_ENV":         "1",
			"HERDR_SOCKET_PATH": "/tmp/mock-herdr-overlay.sock",
			"HERDR_PANE_ID":     "w1:p1",
		},
		map[string]string{"herdr": "/bin/herdr"},
		t.TempDir(),
	)
	app.TermProbe = &herdrProbe
	app.HerdrSocketCall = func(_ context.Context, _ string, req map[string]any) ([]byte, error) {
		gotOverlayReq = req
		return []byte(`{"ok":true,"result":{"pane_id":"w1:overlay-9"}}`), nil
	}
	code, overlayOut, errOut := runCLI(app, "--endpoint", "http://127.0.0.1:7420", "--token", "tok-secret", "board", "--overlay", "--swarm", "sw-alpha", "--cwd", "/work/alpha", "--interval", "500ms", "--table")
	if code != clitui.ExitOK {
		t.Fatalf("board --overlay (herdr) 失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(overlayOut, "herdr_plugin_overlay") || !strings.Contains(overlayOut, "w1:overlay-9") {
		t.Fatalf("board --overlay (herdr) 输出不符:\n%s", overlayOut)
	}
	params, _ := gotOverlayReq["params"].(map[string]any)
	envMap, _ := params["env"].(map[string]string)
	if gotOverlayReq["method"] != "plugin.pane.open" ||
		params["plugin_id"] != "nerv" ||
		params["entrypoint"] != "board_overlay" ||
		params["placement"] != "overlay" ||
		params["cwd"] != "/work/alpha" ||
		envMap["NERV_ENDPOINT"] != "http://127.0.0.1:7420" ||
		envMap["NERV_TOKEN"] != "tok-secret" ||
		envMap["NERV_BOARD_SWARM"] != "sw-alpha" ||
		envMap["NERV_BOARD_CWD"] != "/work/alpha" ||
		envMap["NERV_BOARD_INTERVAL"] != "500ms" {
		t.Fatalf("board --overlay (herdr) UDS 请求与环境透传不符: %+v", gotOverlayReq)
	}
	if _, badWS := params["workspace_id"]; badWS {
		t.Fatalf("overlay 严禁传 workspace_id: %+v", params)
	}
	if _, badTarget := params["target_pane_id"]; badTarget {
		t.Fatalf("overlay 严禁传 target_pane_id: %+v", params)
	}

	// --overlay 在 tmux 宿主下映射为 85%x85% display-popup
	tmuxRunner := &mockTermRunner{}
	tmuxProbe := fakeProbe(
		map[string]string{"TMUX": "/tmp/tmux-1000/default,123,0"},
		map[string]string{"tmux": "/usr/bin/tmux"},
		t.TempDir(),
	)
	app.TermRunner = tmuxRunner
	app.TermProbe = &tmuxProbe
	code, tmuxOut, errOut := runCLI(app, "board", "--overlay", "--table")
	if code != clitui.ExitOK || !strings.Contains(tmuxOut, "tmux_popup") {
		t.Fatalf("board --overlay (tmux) 失败: code=%d out=%s err=%s", code, tmuxOut, errOut)
	}
	tmuxCalls := tmuxRunner.snapshotCalls()
	if len(tmuxCalls) != 1 || tmuxCalls[0].Args[0] != "display-popup" || !slices.Contains(tmuxCalls[0].Args, "85%") {
		t.Fatalf("board --overlay (tmux) 调用不符: %+v", tmuxCalls)
	}

	// --overlay 在 plain / hc 下应明确报错 ExitPreconditionFailed
	plainProbe := fakeProbe(map[string]string{}, map[string]string{}, t.TempDir())
	app.TermProbe = &plainProbe
	if code, _, _ = runCLI(app, "board", "--overlay"); code != clitui.ExitPreconditionFailed {
		t.Fatalf("plain 宿主下 --overlay 应返回 ExitPreconditionFailed，实际 %d", code)
	}
	hcProbe := fakeProbe(map[string]string{"HC_TERMINAL_ID": "hc-1"}, map[string]string{"hc": "/bin/hc"}, t.TempDir())
	app.TermProbe = &hcProbe
	if code, _, _ = runCLI(app, "board", "--overlay"); code != clitui.ExitPreconditionFailed {
		t.Fatalf("hc 宿主下 --overlay 应返回 ExitPreconditionFailed，实际 %d", code)
	}
	// --split 缺省参数自动归一化为 auto 并转发至 mock runner
	runner := &mockTermRunner{
		handler: func(_ string, args []string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "pane" && args[1] == "layout" {
				return []byte(`{"ok":true,"result":{"layout":{"panes":[{"pane_id":"w1:p1","focused":true,"rect":{"width":180,"height":40}}]}}}`), nil
			}
			if len(args) >= 2 && args[0] == "pane" && args[1] == "split" {
				return []byte(`{"ok":true,"result":{"pane":{"pane_id":"w1:p5"}}}`), nil
			}
			return []byte(`{"ok":true}`), nil
		},
	}
	probe := fakeProbe(
		map[string]string{"HERDR_ENV": "1", "HERDR_PANE_ID": "w1:p1"},
		map[string]string{"herdr": "/bin/herdr"},
		t.TempDir(),
	)
	app.TermRunner = runner
	app.TermProbe = &probe
	code, _, errOut = runCLI(app, "board", "--split", "--host", "herdr")
	if code != clitui.ExitOK {
		t.Fatalf("board --split 无方向值应默认 auto 成功，实际 code=%d err=%s", code, errOut)
	}
}

func TestStatusOnelineOnlineOfflineAndCWD(t *testing.T) {
	now := time.Unix(1760000000, 0)
	repoA := filepath.Join(t.TempDir(), "repo-a")
	repoB := filepath.Join(t.TempDir(), "repo-b")
	stub := &boardTestStub{repoA: repoA, repoB: repoB, pendingCards: 2, now: now}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 1. 正常在线（含待签审批卡与阻塞 Agent，管道模式下也必须严格单行非 JSON）
	app := newTestApp(ts, false)
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "status", "--oneline")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("status --oneline 失败: code=%d err=%s", code, errOut)
	}
	if out != "NERV sw:2 ag:5 !2 blk:1\n" {
		t.Fatalf("status --oneline 输出不符: got=%q want=%q", out, "NERV sw:2 ag:5 !2 blk:1\n")
	}

	// 2. 无待签卡与无阻塞（用 --cwd 过滤到仅命中 sw-beta，sw-beta 有 2 活 Agent、0 阻塞、0 待签卡）
	stub.pendingCards = 0
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "status", "--oneline", "--cwd", repoB)
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("status --oneline --cwd 失败: code=%d err=%s", code, errOut)
	}
	if out != "NERV sw:1 ag:2\n" {
		t.Fatalf("status --oneline --cwd 输出不符: got=%q want=%q", out, "NERV sw:1 ag:2\n")
	}

	// 3. 守护进程不可达时快速返回 "NERV off" 且退出码为 0（不破坏状态栏）
	deadSock := filepath.Join(t.TempDir(), "nonexistent.sock")
	start := time.Now()
	code, out, errOut = runCLI(app, "--endpoint", "unix://"+deadSock, "status", "--oneline")
	elapsed := time.Since(start)
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("不可达时 status --oneline 应退出 0 且无 stderr，实际 code=%d err=%q", code, errOut)
	}
	if out != "NERV off\n" {
		t.Fatalf("不可达时输出应为 NERV off，实际 %q", out)
	}
	if elapsed > 800*time.Millisecond {
		t.Fatalf("不可达探测超过 800ms 预算: %v", elapsed)
	}

	// 4. 上游挂起慢响应时必须在 <= 800ms 预算内超时并输出 "NERV off"（退出码 0）
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer slowSrv.Close()
	slowApp := newTestApp(slowSrv, false)
	slowStart := time.Now()
	code, out, errOut = runCLI(slowApp, "--endpoint", slowSrv.URL, "status", "--oneline")
	slowElapsed := time.Since(slowStart)
	if code != clitui.ExitOK || errOut != "" || out != "NERV off\n" {
		t.Fatalf("慢服务端超时应返回 NERV off 且退出 0: code=%d out=%q err=%q", code, out, errOut)
	}
	if slowElapsed > 950*time.Millisecond {
		t.Fatalf("慢服务端超时未严守 800ms 预算: %v", slowElapsed)
	}
}

func testVisibleCols(s string) int {
	w := 0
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
		r, sz := utf8.DecodeRuneInString(s[i:])
		i += sz
		if r < 0x20 || (r >= 0x7f && r < 0xa0) || unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) || unicode.Is(unicode.Cf, r) {
			continue
		}
		if unicode.Is(unicode.Han, r) ||
			(r >= 0x1100 && r <= 0x115f) ||
			(r >= 0x2e80 && r <= 0x33ff) ||
			(r >= 0x3400 && r <= 0x4dbf) ||
			(r >= 0x4e00 && r <= 0xa4cf) ||
			(r >= 0xac00 && r <= 0xd7a3) ||
			(r >= 0xf900 && r <= 0xfaff) ||
			(r >= 0xfe10 && r <= 0xfe6f) ||
			(r >= 0xff00 && r <= 0xff60) ||
			(r >= 0xffe0 && r <= 0xffe6) ||
			(r >= 0x1f300 && r <= 0x1faff) {
			w += 2
		} else {
			w += 1
		}
	}
	return w
}

// TestBoardTUINarrow58ColZeroWrapAllTabs 验证 58 列及更窄分屏下含中文双宽与超长名称的所有视图严格零折行，不顶出标题栏与标签栏。
func TestBoardTUINarrow58ColZeroWrapAllTabs(t *testing.T) {
	model := clitui.NewBoardTUIModel(clitui.TermHostInfo{Kind: clitui.TermHostTmux}, "swarm_very_long_production_identifier_9013e7eb")
	model.ApplySnapshot(clitui.BoardSnapshot{
		SelectedSwarmID: "swarm_very_long_production_identifier_9013e7eb",
		UpdatedAt:       "2026-12-29T03:55:18Z",
		Summary: clitui.BoardSummaryCounts{
			SwarmsTotal:   12,
			LiveAgents:    18,
			WorkingAgents: 5,
			WaitingAgents: 10,
			BlockedAgents: 3,
			DeadAgents:    4,
			PendingCards:  7,
			TasksTotal:    25,
			TasksOpen:     8,
			TasksInProg:   6,
			TasksBlocked:  4,
			TasksDone:     7,
		},
		Swarms: []clitui.BoardSwarmItem{
			{
				SwarmID:       "swarm_very_long_production_identifier_9013e7eb",
				ProjectID:     "proj_c31c5aa1_中文项目",
				Title:         "超长中文集群标题验证窄分屏零折行测试",
				WorkingAgents: 3,
				WaitingAgents: 2,
				BlockedAgents: 1,
				PendingCards:  2,
				CWDMatched:    true,
			},
		},
		Agents: []clitui.BoardAgentItem{
			{
				AgentID:       "ag-1",
				SwarmID:       "swarm_very_long_production_identifier_9013e7eb",
				Name:          "中文长名称协调员_coordinator_01",
				Role:          "coordinator",
				Harness:       "claude",
				Model:         "claude-opus-4-6-long-model",
				State:         "RUNNING",
				Worktree:      "worktrees/super-long-branch-name-中文",
				PendingCards:  2,
			},
			{
				AgentID:       "ag-2",
				SwarmID:       "swarm_very_long_production_identifier_9013e7eb",
				Name:          "real-e2e-builder-very-long-name",
				Role:          "worker",
				Harness:       "codex",
				Model:         "gpt-5.4-codex",
				State:         "BLOCKED",
				BlockedKind:   "PERMISSION",
				BlockedReason: "等待写入关键配置文件的人工审批签字确认",
				Worktree:      "feat/narrow-screen-fix",
				PendingCards:  1,
			},
			{
				AgentID:  "ag-3",
				SwarmID:  "swarm_very_long_production_identifier_9013e7eb",
				Name:     "echo-check-worker",
				Role:     "verifier",
				Harness:  "opencode",
				Model:    "sonnet",
				State:    "DEAD",
				Worktree: "-",
			},
			{
				AgentID:  "ag-4",
				SwarmID:  "swarm_very_long_production_identifier_9013e7eb",
				Name:     "中文暂停代理",
				Role:     "worker",
				Harness:  "antigravity",
				Model:    "gemini",
				State:    "SUSPENDED",
				Worktree: "wt/中文路径",
			},
		},
		Messages: []clitui.BoardMessageItem{
			{
				Seq:       128,
				From:      "中文发信代理很长名字",
				Done:      true,
				Body:      "已完成 58 列窄分屏与双宽中文截断修复\n附带多行正文测试避免折行",
				Mentions:  []string{"coordinator", "real-e2e-verifier"},
				CreatedAt: "2026-12-29T03:55:18Z",
			},
		},
		Rooms: []clitui.BoardRoomItem{
			{
				RoomScopeRef:   "room://hub-aws/rm-architecture-review-2026/1",
				Rhythm:         "BLIND_ROUND",
				Phase:          "COMMITTING",
				Round:          2,
				CommittedCount: 3,
				VoterCount:     4,
				Topic:          "超长中文盲评会议室主题零折行回归验证",
			},
		},
		Tasks: []clitui.BoardTaskItem{
			{
				TaskID:          "task-9013e7eb",
				SwarmID:         "swarm_very_long_production_identifier_9013e7eb",
				Title:           "修复五十八列窄屏标题栏与标签栏被顶出屏幕问题",
				Status:          "BLOCKED",
				Priority:        "HIGH",
				AssigneeAgentID: "中文负责代理名",
				BlockedReason:   "等待主权审批签字与真机复测",
			},
		},
		InboxCards: []clitui.BoardInboxCard{
			{
				ItemID:       "item-1",
				CardID:       "card-very-long-id-12345",
				ShortCode:    "PERM-998877",
				Kind:         "SOVEREIGN_SIGNOFF",
				ActionType:   "workspace_write_file",
				Summary:      "允许写入超长中文描述的目标路径文件并验证零折行",
				ExpiresInSec: 3665,
				DirectHint:   "nervctl inbox show card-very-long-id-12345 | TCB: https://tcb.example.com/approve/998877",
			},
		},
	}, nil)
	model.LastErr = "模拟网络抖动错误\n包含第二行错误信息用于检验单行折叠与截断"

	dims := [][2]int{{58, 39}, {58, 24}, {48, 20}, {40, 14}, {86, 26}, {100, 30}, {120, 34}, {160, 40}}
	for _, dim := range dims {
		w, h := dim[0], dim[1]
		for tab := range 4 {
			model.ActiveTab = tab
			frame := model.Render(w, h)
			rows := strings.Split(frame, "\n")
			if len(rows) != h {
				t.Fatalf("(%dx%d tab=%d) 渲染总行数 %d != 屏高 %d，会顶出标题栏或底部错位", w, h, tab, len(rows), h)
			}
			for idx, row := range rows {
				if strings.ContainsAny(row, "\r\n") {
					t.Fatalf("(%dx%d tab=%d) 第 %d 行残留未折叠换行符: %q", w, h, tab, idx, row)
				}
				cols := testVisibleCols(row)
				if cols > w {
					t.Fatalf("(%dx%d tab=%d) 第 %d 行可见列宽 %d > %d 必然折行:\nraw=%q", w, h, tab, idx, cols, w, row)
				}
			}
			if !strings.Contains(rows[0], "NERV") {
				t.Fatalf("(%dx%d tab=%d) 第 0 行应为标题栏，实际: %q", w, h, tab, rows[0])
			}
			for _, label := range []string{"1 成员", "2 聊天", "3 审批", "4 讨论室"} {
				if !strings.Contains(rows[2], label) {
					t.Fatalf("(%dx%d tab=%d) 第 2 行应为完整的标签栏，缺少 %q，实际: %q", w, h, tab, label, stripANSISeq(rows[2]))
				}
			}
		}
	}
}

// TestBoardPopupFallbackSingleNoticeAndRPCError 验证 board --popup 回退提示仅打印 1 次且透出真实 RPC 错误。
func TestBoardPopupFallbackSingleNoticeAndRPCError(t *testing.T) {
	home := t.TempDir()
	manifestPath := filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")
	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, []byte("id = \"nerv\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	runner := &mockTermRunner{
		handler: func(_ string, args []string) ([]byte, error) {
			if len(args) >= 2 && args[0] == "pane" && args[1] == "layout" {
				return []byte(`{"ok":true,"result":{"layout":{"panes":[{"pane_id":"w1:p1","focused":true,"rect":{"width":120,"height":40}}]}}}`), nil
			}
			if len(args) >= 2 && args[0] == "pane" && args[1] == "split" {
				return []byte(`{"ok":true,"result":{"pane":{"pane_id":"w1:p2"}}}`), nil
			}
			return []byte(`{"ok":true}`), nil
		},
	}
	probe := fakeProbe(
		map[string]string{
			"HERDR_ENV":         "1",
			"HERDR_SOCKET_PATH": filepath.Join(home, "herdr.sock"),
			"HERDR_PANE_ID":     "w1:p1",
		},
		map[string]string{"herdr": "/bin/herdr"},
		home,
	)

	t.Setenv("HOME", home)
	app := newTestApp(nil, true)
	app.TermRunner = runner
	app.TermProbe = &probe
	app.HerdrSocketCall = func(_ context.Context, _ string, _ map[string]any) ([]byte, error) {
		return []byte(`{"error":{"code":"invalid_params","message":"overlay and popup plugin panes target the active pane"}}`), nil
	}

	code, out, errOut := runCLI(app, "board", "--popup", "--table")
	if code != clitui.ExitOK {
		t.Fatalf("board --popup 回退应成功退出 0，实际 code=%d err=%s", code, errOut)
	}
	if errOut != "" {
		t.Fatalf("回退提示不应重复打印到 stderr，实际 stderr=%q", errOut)
	}
	if cnt := strings.Count(out, "已自动回落为 herdr 分屏打开"); cnt != 1 {
		t.Fatalf("回退提示应仅出现 1 次，实际出现 %d 次:\n%s", cnt, out)
	}
	if !strings.Contains(out, "invalid_params") || !strings.Contains(out, "overlay and popup plugin panes target the active pane") {
		t.Fatalf("回退提示未透出原始 RPC 错误:\n%s", out)
	}
}

// TestBoardConcurrentFetchAndNonBlockingKeys 验证 fetchBoardSnapshot 并发拉取显著压缩总延迟，且 TUI 按键 0ms 响应不被慢刷新阻塞。
func TestBoardConcurrentFetchAndNonBlockingKeys(t *testing.T) {
	now := time.Unix(1760000000, 0)
	repoA := filepath.Join(t.TempDir(), "alpha-repo")
	repoB := filepath.Join(t.TempDir(), "beta-repo")

	// 1. 9 个 RPC 各延迟 60ms：串行需 >= 540ms，两波并发约 ~120ms
	stub := &boardTestStub{repoA: repoA, repoB: repoB, pendingCards: 1, rpcDelay: 60 * time.Millisecond, now: now}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	app := newTestApp(ts, false)
	app.NowUnix = func() int64 { return now.Unix() }
	start := time.Now()
	code, _, errOut := runCLI(app, "--endpoint", ts.URL, "board", "--json")
	elapsed := time.Since(start)
	if code != clitui.ExitOK {
		t.Fatalf("并发 board --json 失败: code=%d err=%s", code, errOut)
	}
	if elapsed >= 380*time.Millisecond {
		t.Fatalf("fetchBoardSnapshot 应并发拉取（期望 < 380ms），实际耗时 %v（疑似退化为串行）", elapsed)
	}

	// 2. 交互 TUI 按键 0ms 非阻塞：首帧之后每次刷新耗时 400ms，连续切工作区、切标签并退出的总耗时应远低于 400ms
	slowRefreshStub := &boardTestStub{repoA: repoA, repoB: repoB, pendingCards: 1, afterFirstDelay: 400 * time.Millisecond, now: now}
	ts2 := httptest.NewServer(slowRefreshStub.handler())
	defer ts2.Close()

	pr, pw := io.Pipe()
	tuiApp := newTestApp(ts2, true)
	tuiApp.NowUnix = func() int64 { return now.Unix() }
	tuiApp.IO.In = pr

	doneCh := make(chan int, 1)
	var outBuf, errBuf bytes.Buffer
	tuiApp.IO.Out = &outBuf
	tuiApp.IO.Err = &errBuf

	go func() {
		doneCh <- tuiApp.Run(context.Background(), []string{"--endpoint", ts2.URL, "board", "--interval", "5s"})
	}()

	// 等待首帧拉取完成（ListSwarmsCalls >= 1）后开始计时并发送触发刷新的切群键 ] 与导航键
	waitInit := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitInit) {
		slowRefreshStub.mu.Lock()
		n := slowRefreshStub.listSwarmsCalls
		slowRefreshStub.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	keyStart := time.Now()
	_, _ = pw.Write([]byte("]231q"))
	_ = pw.Close()

	tuiCode := <-doneCh
	keyElapsed := time.Since(keyStart)
	if tuiCode != clitui.ExitOK {
		t.Fatalf("异步按键测试退出码异常: code=%d err=%s", tuiCode, errBuf.String())
	}
	if keyElapsed >= 250*time.Millisecond {
		t.Fatalf("]/2/3/1/q 按键处理耗时 %v >= 250ms，疑似被同步 doRefresh 阻塞", keyElapsed)
	}
	if !strings.Contains(outBuf.String(), "sw-beta") {
		t.Fatalf("按 ] 后应立即从缓存快照重绘出选中 sw-beta")
	}
}

// TestBoardHerdrDualColorTokensClearAndFocusPane 验证 Wave 2：
// 1. herdr 双色侧栏 Token（$nerv + $nerv_alert）及告警归零时自动 --clear-token nerv_alert；
// 2. TUI 按 f 键优先跳转 agent.Worktree（含 worktree_path），为空回退 Swarm RepoPaths[0]，无匹配在 Toast 报中文错误。
func TestBoardHerdrDualColorTokensClearAndFocusPane(t *testing.T) {
	now := time.Unix(1760000000, 0)
	root := t.TempDir()
	repoA := filepath.Join(root, "repo-alpha")
	wtBuilder := filepath.Join(root, "wt-builder")
	repoB := filepath.Join(root, "repo-beta")
	for _, d := range []string{repoA, wtBuilder, repoB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	stub := &boardTestStub{
		repoA:        repoA,
		repoB:        repoB,
		worktreeA2:   wtBuilder,
		pendingCards: 2,
		now:          now,
	}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	runner := &mockTermRunner{}
	var sockMu sync.Mutex
	var focusedPaneIDs []string
	mockSock := func(_ context.Context, _ string, req map[string]any) ([]byte, error) {
		switch req["method"] {
		case "pane.list":
			return json.Marshal(map[string]any{
				"id": "nerv-pane-list",
				"result": map[string]any{
					"type": "pane_list",
					"panes": []map[string]any{
						{"pane_id": "wA:board", "workspace_id": "wA", "cwd": repoA, "foreground_cwd": repoA},
						{"pane_id": "wA:p-builder", "workspace_id": "wA", "cwd": wtBuilder, "foreground_cwd": wtBuilder},
						{"pane_id": "wA:p-repo", "workspace_id": "wA", "cwd": repoA, "foreground_cwd": repoA},
					},
				},
			})
		case "pane.focus":
			p := req["params"].(map[string]any)
			pid := p["pane_id"].(string)
			sockMu.Lock()
			focusedPaneIDs = append(focusedPaneIDs, pid)
			sockMu.Unlock()
			return []byte(`{"id":"nerv-pane-focus","result":{"type":"pane_info","pane":{"pane_id":"` + pid + `"}}}`), nil
		default:
			return []byte(`{"error":{"code":"unknown_method","message":"unexpected"}}`), nil
		}
	}

	probe := fakeProbe(
		map[string]string{
			"HERDR_ENV":          "1",
			"HERDR_WORKSPACE_ID": "wA",
			"HERDR_PANE_ID":      "wA:board",
			"HERDR_SOCKET_PATH":  filepath.Join(root, "nonexistent-watch.sock"),
		},
		map[string]string{"herdr": "/bin/herdr"},
		root,
	)

	pr, pw := io.Pipe()
	app := newTestApp(ts, true)
	app.NowUnix = func() int64 { return now.Unix() }
	app.TermRunner = runner
	app.TermProbe = &probe
	app.HerdrSocketCall = mockSock
	app.IO.In = pr

	doneCh := make(chan int, 1)
	var outBuf, errBuf bytes.Buffer
	app.IO.Out = &outBuf
	app.IO.Err = &errBuf
	go func() {
		doneCh <- app.Run(context.Background(), []string{"--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--interval", "5s"})
	}()

	// 1. 等待首次上报双色告警 Token（▲2 blk:1）
	waitForCall := func(pred func([]string) bool, desc string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			for _, c := range runner.snapshotCalls() {
				if c.Name == "/bin/herdr" && pred(c.Args) {
					return
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("等待 %s 超时，实际调用: %+v", desc, runner.snapshotCalls())
	}

	waitForCall(func(args []string) bool {
		return slices.Contains(args, "nerv=sw:2 ag:4") && slices.Contains(args, "nerv_alert=▲2 blk:1")
	}, "双色告警 Token (▲2 blk:1)")

	// 2. 告警全部清零后按 r 刷新，必须触发 --clear-token nerv_alert
	stub.mu.Lock()
	stub.pendingCards = 0
	stub.unblockAgents = true
	stub.mu.Unlock()
	_, _ = pw.Write([]byte("r"))

	waitForCall(func(args []string) bool {
		return slices.Contains(args, "nerv=sw:2 ag:4") && slices.Contains(args, "--clear-token") && slices.Contains(args, "nerv_alert")
	}, "清除陈旧 nerv_alert Token")

	// 3. 在成员列表（按 Name 排序: builder[0], coordinator[1], verifier[2]）
	// - builder (index 0) 具备 worktree_path=wtBuilder，按 f 应跳进 wA:p-builder
	// - verifier (index 2) 无 Worktree/RepoID，回退至所属 Swarm RepoPaths[0]=repoA，按 f 应跳进 wA:p-repo
	_, _ = pw.Write([]byte("f"))
	time.Sleep(60 * time.Millisecond)
	_, _ = pw.Write([]byte("jjf"))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		sockMu.Lock()
		n := len(focusedPaneIDs)
		sockMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	_, _ = pw.Write([]byte("q"))
	_ = pw.Close()

	if code := <-doneCh; code != clitui.ExitOK {
		t.Fatalf("board TUI 退出异常: code=%d err=%s", code, errBuf.String())
	}

	sockMu.Lock()
	gotFocus := append([]string(nil), focusedPaneIDs...)
	sockMu.Unlock()
	if !slices.Equal(gotFocus, []string{"wA:p-builder", "wA:p-repo"}) {
		t.Fatalf("f 键聚焦顺序不符预期（应先跳 worktree 再回退 Swarm RepoPaths[0]）: got=%v", gotFocus)
	}
	if !strings.Contains(outBuf.String(), "f 跳终端") {
		t.Fatalf("herdr 宿主下成员动作应展示「f 跳终端」")
	}

	// 4. 验证找不到匹配目录/面板时返回明确中文错误给 TUI Toast
	noPaneSock := func(_ context.Context, _ string, req map[string]any) ([]byte, error) {
		if req["method"] == "pane.list" {
			return []byte(`{"id":"nerv-pane-list","result":{"type":"pane_list","panes":[]}}`), nil
		}
		return []byte(`{"ok":true}`), nil
	}
	pr2, pw2 := io.Pipe()
	app2 := newTestApp(ts, true)
	app2.NowUnix = func() int64 { return now.Unix() }
	app2.TermRunner = &mockTermRunner{}
	app2.TermProbe = &probe
	app2.HerdrSocketCall = noPaneSock
	app2.IO.In = pr2
	go func() {
		defer pw2.Close()
		time.Sleep(60 * time.Millisecond)
		_, _ = pw2.Write([]byte("f"))
		time.Sleep(120 * time.Millisecond)
		_, _ = pw2.Write([]byte("q"))
	}()
	code2, out2, errOut2 := runCLI(app2, "--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--interval", "5s")
	if code2 != clitui.ExitOK {
		t.Fatalf("无匹配面板场景应正常退出: code=%d err=%s", code2, errOut2)
	}
	if !strings.Contains(out2, "跳转终端失败") || !strings.Contains(out2, "未在 herdr 中找到匹配工作目录") {
		t.Fatalf("无匹配面板时 Toast 未展示明确中文错误:\n%s", out2)
	}
}

// TestBoardHerdrAutoFollowLongestPrefixAndPinnedSwarm 验证 Wave 2 herdr UDS 自动跟随切群：
// 1. 未显式指定 --swarm 时订阅焦点事件，按 RepoPaths 最长路径前缀自动切换 Swarm（含子仓库与同前缀边界隔离）；
// 2. 显式指定 --swarm 时禁用自动跟随，不订阅 UDS 事件且保持锁定目标 Swarm；
// 3. 按 q 正常退出后 UDS 连接与桥接 goroutine 全部干净回收，零泄漏。
func TestBoardHerdrAutoFollowLongestPrefixAndPinnedSwarm(t *testing.T) {
	now := time.Unix(1760000000, 0)
	root := t.TempDir()
	repoMono := filepath.Join(root, "mono")
	repoSub := filepath.Join(root, "mono", "services", "api")
	repoSibling := filepath.Join(root, "mono-v2")
	for _, d := range []string{repoMono, repoSub, repoSibling} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	stub := &boardTestStub{
		repoA:   repoMono,
		repoB:   repoSibling,
		repoSub: repoSub,
		now:     now,
	}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 启动模拟 herdr UDS 服务，支持 events.subscribe 与 pane.get
	sockPath := filepath.Join(root, "herdr-follow.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听测试 herdr UDS 失败: %v", err)
	}

	var subMu sync.Mutex
	subCount := 0
	pushEvents := make(chan string, 16)
	serverClosed := make(chan struct{})
	var srvWG sync.WaitGroup

	srvWG.Add(1)
	go func() {
		defer srvWG.Done()
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			srvWG.Add(1)
			go func(c net.Conn) {
				defer srvWG.Done()
				defer c.Close()
				line, rErr := bufio.NewReader(c).ReadBytes('\n')
				if rErr != nil {
					return
				}
				var req map[string]any
				if err := json.Unmarshal(line, &req); err != nil {
					return
				}
				switch req["method"] {
				case "events.subscribe":
					subMu.Lock()
					subCount++
					subMu.Unlock()
					_, _ = c.Write([]byte(`{"id":"nerv-watch-focus","result":{"type":"subscription_started"}}` + "\n"))
					for {
						select {
						case ev, ok := <-pushEvents:
							if !ok {
								return
							}
							if _, wErr := c.Write([]byte(ev + "\n")); wErr != nil {
								return
							}
						case <-serverClosed:
							return
						}
					}
				case "pane.get":
					params, _ := req["params"].(map[string]any)
					pid, _ := params["pane_id"].(string)
					cwdByPane := map[string]string{
						"wSub:p1": filepath.Join(repoSub, "cmd"),
						"wSib:p1": filepath.Join(repoSibling, "src"),
					}
					cwdVal := cwdByPane[pid]
					resp, _ := json.Marshal(map[string]any{
						"id": "nerv-pane-get",
						"result": map[string]any{
							"type": "pane_info",
							"pane": map[string]any{
								"pane_id":        pid,
								"focused":        true,
								"cwd":            cwdVal,
								"foreground_cwd": cwdVal,
							},
						},
					})
					_, _ = c.Write(append(resp, '\n'))
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		close(serverClosed)
		_ = ln.Close()
		srvWG.Wait()
	})

	probe := fakeProbe(
		map[string]string{
			"HERDR_ENV":          "1",
			"HERDR_WORKSPACE_ID": "wA",
			"HERDR_PANE_ID":      "wA:board",
			"HERDR_SOCKET_PATH":  sockPath,
		},
		map[string]string{"herdr": "/bin/herdr"},
		root,
	)

	// 1. 未显式传 --swarm：应自动订阅焦点事件，并按最长路径前缀先后切至 sw-sub -> sw-beta
	pr, pw := io.Pipe()
	app := newTestApp(ts, true)
	app.NowUnix = func() int64 { return now.Unix() }
	app.TermRunner = &mockTermRunner{}
	app.TermProbe = &probe
	app.IO.In = pr

	doneCh := make(chan int, 1)
	var outBuf, errBuf bytes.Buffer
	app.IO.Out = &outBuf
	app.IO.Err = &errBuf
	go func() {
		doneCh <- app.Run(context.Background(), []string{"--endpoint", ts.URL, "board", "--cwd", repoMono, "--interval", "5s"})
	}()

	// 等待订阅建立
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		subMu.Lock()
		n := subCount
		subMu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	subMu.Lock()
	gotSubs := subCount
	subMu.Unlock()
	if gotSubs != 1 {
		t.Fatalf("未传 --swarm 时应建立 1 次 events.subscribe，实际 %d", gotSubs)
	}

	waitForReadScope := func(substr string) {
		t.Helper()
		dl := time.Now().Add(2 * time.Second)
		for time.Now().Before(dl) {
			stub.mu.Lock()
			matched := false
			for _, sc := range stub.readScopes {
				if strings.Contains(sc, substr) {
					matched = true
					break
				}
			}
			stub.mu.Unlock()
			if matched {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		stub.mu.Lock()
		got := append([]string(nil), stub.readScopes...)
		stub.mu.Unlock()
		t.Fatalf("等待自动跟随切群并拉取 %q 超时，实际 ReadMessages 作用域序列: %v", substr, got)
	}

	// 焦点切入 mono/services/api/cmd -> 最长前缀必须命中 sw-sub（而非父目录 sw-alpha）
	pushEvents <- `{"event":"pane_focused","data":{"type":"pane_focused","workspace_id":"wSub","pane_id":"wSub:p1"}}`
	waitForReadScope("/sw-sub/")
	time.Sleep(40 * time.Millisecond)

	// 焦点切入 mono-v2/src -> 必须命中 sw-beta（不得被 mono 误前缀匹配）
	pushEvents <- `{"event":"pane_focused","data":{"type":"pane_focused","workspace_id":"wSib","pane_id":"wSib:p1"}}`
	waitForReadScope("/sw-beta/")
	time.Sleep(40 * time.Millisecond)

	_, _ = pw.Write([]byte("q"))
	_ = pw.Close()

	if code := <-doneCh; code != clitui.ExitOK {
		t.Fatalf("自动跟随模式退出异常: code=%d err=%s", code, errBuf.String())
	}
	rendered := stripANSISeq(outBuf.String())
	if !strings.Contains(rendered, "sw-sub") || !strings.Contains(rendered, "已跟随宿主切换到蜂群 sw-beta") {
		t.Fatalf("自动跟随未按最长路径前缀依次切群 (sw-sub -> sw-beta):\n%s", rendered)
	}

	// 校验 UDS 焦点订阅、桥接协程、RunBoardTUI 与实时流协程在按 q 退出后全部彻底回收，零泄漏
	ts.Client().CloseIdleConnections()
	ts.CloseClientConnections()
	leakDeadline := time.Now().Add(2 * time.Second)
	var leakedStacks string
	for time.Now().Before(leakDeadline) {
		stackBuf := make([]byte, 1<<20)
		n := runtime.Stack(stackBuf, true)
		stacks := string(stackBuf[:n])
		if !strings.Contains(stacks, "WatchHerdrFocusedWorkspaceCwd") &&
			!strings.Contains(stacks, "runBoard") &&
			!strings.Contains(stacks, "RunBoardTUI") &&
			!strings.Contains(stacks, "tuiStreamManager") {
			leakedStacks = ""
			break
		}
		leakedStacks = stacks
		time.Sleep(20 * time.Millisecond)
	}
	if leakedStacks != "" {
		t.Fatalf("TUI 退出后仍残留后台协程（疑似泄漏）:\n%s", leakedStacks)
	}

	// 2. 显式传 --swarm sw-alpha：不得订阅 events.subscribe，锁定不跟随切群
	pr2, pw2 := io.Pipe()
	app2 := newTestApp(ts, true)
	app2.NowUnix = func() int64 { return now.Unix() }
	app2.TermRunner = &mockTermRunner{}
	app2.TermProbe = &probe
	app2.IO.In = pr2
	go func() {
		defer pw2.Close()
		time.Sleep(80 * time.Millisecond)
		_, _ = pw2.Write([]byte("q"))
	}()
	code2, out2, errOut2 := runCLI(app2, "--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--interval", "5s")
	if code2 != clitui.ExitOK {
		t.Fatalf("--swarm 锁定模式退出异常: code=%d err=%s", code2, errOut2)
	}
	subMu.Lock()
	afterPinnedSubs := subCount
	subMu.Unlock()
	if afterPinnedSubs != 1 {
		t.Fatalf("显式指定 --swarm 时严禁订阅 herdr 焦点事件，实际订阅计数由 1 增至 %d", afterPinnedSubs)
	}
	if strings.Contains(out2, "已跟随宿主切换") {
		t.Fatalf("显式指定 --swarm 时不应触发自动跟随切群")
	}
}

// TestSetupHerdrIncludesDualColorSidebarAndOverlayPluginV020 端到端核验 nervctl setup 调用 herdr 安装链路
// 已天然包含最新的 [ui.sidebar.spaces] 双色槽位与 herdr-plugin.toml v0.2.0（含 --overlay 命令动作），且可干净卸载。
func TestSetupHerdrIncludesDualColorSidebarAndOverlayPluginV020(t *testing.T) {
	home := t.TempDir()
	binDir := t.TempDir()
	nervctlPath := createFakeNervctl(t, binDir)
	probe := fakeProbe(map[string]string{}, map[string]string{"herdr": "/usr/local/bin/herdr"}, home)

	app := newTestApp(nil, false)
	app.TermProbe = &probe

	code, _, errOut := runCLI(app, "setup", "--home", home, "--nervctl", nervctlPath)
	if code != clitui.ExitOK {
		t.Fatalf("nervctl setup (herdr) 失败: code=%d err=%s", code, errOut)
	}

	cfgBytes, err := os.ReadFile(filepath.Join(home, ".config", "herdr", "config.toml"))
	if err != nil {
		t.Fatalf("读取 herdr config.toml 失败: %v", err)
	}
	cfgStr := string(cfgBytes)
	for _, want := range []string{
		"[ui.sidebar.spaces]",
		`{ token = "$nerv", fg = "#89dceb" }`,
		`{ token = "$nerv_alert", fg = "#f38ba8", bold = true }`,
	} {
		if !strings.Contains(cfgStr, want) {
			t.Fatalf("nervctl setup 生成的 herdr config.toml 缺少 %q:\n%s", want, cfgStr)
		}
	}

	pluginBytes, err := os.ReadFile(filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml"))
	if err != nil {
		t.Fatalf("读取 herdr-plugin.toml 失败: %v", err)
	}
	pluginStr := string(pluginBytes)
	for _, want := range []string{
		`version = "0.2.0"`,
		`id = "board_overlay"`,
		`placement = "overlay"`,
		`"board", "--overlay"`,
	} {
		if !strings.Contains(pluginStr, want) {
			t.Fatalf("nervctl setup 生成的 herdr-plugin.toml 缺少 %q:\n%s", want, pluginStr)
		}
	}

	// 卸载零残留
	code, _, errOut = runCLI(app, "setup", "--uninstall", "--home", home)
	if code != clitui.ExitOK {
		t.Fatalf("nervctl setup --uninstall (herdr) 失败: code=%d err=%s", code, errOut)
	}
	if _, err := os.Stat(filepath.Join(home, ".config", "nerv", "herdr-plugin", "herdr-plugin.toml")); !os.IsNotExist(err) {
		t.Fatal("setup --uninstall 后仍残留 herdr-plugin.toml")
	}
	afterCfg, _ := os.ReadFile(filepath.Join(home, ".config", "herdr", "config.toml"))
	if strings.Contains(string(afterCfg), "# nerv:managed") || strings.Contains(string(afterCfg), "$nerv_alert") {
		t.Fatalf("setup --uninstall 后 herdr config.toml 仍残留托管项:\n%s", string(afterCfg))
	}
}
