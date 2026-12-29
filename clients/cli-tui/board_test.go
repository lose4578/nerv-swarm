package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

	mu              sync.Mutex
	repoA           string
	repoB           string
	pendingCards    uint32
	listSwarmsCalls int
	rpcDelay        time.Duration
	afterFirstDelay time.Duration
	now             time.Time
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
	return connect.NewResponse(&nervv1.ListProjectsResponse{
		Projects: []*nervv1.Project{
			{ProjectId: "proj-alpha", Name: "Alpha", RepoIds: []string{s.repoA}},
			{ProjectId: "proj-beta", Name: "Beta", RepoIds: []string{s.repoB}},
		},
	}), nil
}

func (s *boardTestStub) ListSwarms(ctx context.Context, _ *connect.Request[nervv1.ListSwarmsRequest]) (*connect.Response[nervv1.ListSwarmsResponse], error) {
	if err := s.sleepRPC(ctx, true); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.listSwarmsCalls++
	s.mu.Unlock()
	return connect.NewResponse(&nervv1.ListSwarmsResponse{
		Swarms: []*nervv1.Swarm{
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
		},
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
				RuntimeState:     nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
				BlockedKind:      nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				BlockedReason:    "等待文件写入权限签字",
				WorkspaceBinding: &nervv1.WorkspaceBinding{RepoId: s.repoA, WorktreeId: "feat/tui"},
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
				State:        &nervv1.RoomStateHeader{Round: 1, Phase: nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING, CommittedCount: 2, VoterCount: 3},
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

	// 依次按视图热键 2 -> 3 -> 1 -> r -> q，留足单帧渲染间隔供 Bubble Tea v2 渲染全部视图
	go func() {
		defer pw.Close()
		for _, ch := range []string{"2", "3", "1", "r", "q"} {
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
		"1:Agents",
		"2:Board",
		"3:Inbox",
		"sw-alpha",
		"node-local",
		"builder",
		"[done]",
		"面板架构评审",
		"PERM-7788",
		"实现 herdr 宿主探测",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("TUI 渲染帧缺少关键内容 %q", want)
		}
	}

	// 等待异步 herdr workspace report-metadata 上报完成
	deadline := time.Now().Add(1 * time.Second)
	foundMeta := false
	for time.Now().Before(deadline) {
		for _, c := range runner.snapshotCalls() {
			if c.Name == "/bin/herdr" && len(c.Args) >= 4 && c.Args[0] == "workspace" && c.Args[1] == "report-metadata" && c.Args[2] == "wA" && c.Args[3] == "--source" {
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
		t.Fatalf("在 HERDR_ENV=1 下交互看板应按 <WORKSPACE_ID> 前置顺序上报 herdr workspace report-metadata，实际调用: %+v", runner.snapshotCalls())
	}
}

func TestBoardHelpAndFlagValidation(t *testing.T) {
	app := newTestApp(nil, false)

	code, out, errOut := runCLI(app, "board", "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("board --help 失败: code=%d err=%s", code, errOut)
	}
	for _, flagName := range []string{"--swarm", "--cwd", "--popup", "--split", "--tab", "--bg", "--host", "--json", "--watch", "--interval"} {
		if !strings.Contains(out, flagName) {
			t.Fatalf("board --help 缺少 %s:\n%s", flagName, out)
		}
	}

	// 互斥布局参数拦截
	code, _, _ = runCLI(app, "board", "--popup", "--split")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("--popup 与 --split 互斥应返回退出码 2，实际 %d", code)
	}
	// --json 与布局参数互斥
	code, _, _ = runCLI(app, "board", "--split", "right", "--json")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("--split 与 --json 同时使用应返回退出码 2，实际 %d", code)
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
		for tab := 0; tab < 3; tab++ {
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
			if !strings.Contains(rows[2], "1:Agents") {
				t.Fatalf("(%dx%d tab=%d) 第 2 行应为视图标签栏，实际: %q", w, h, tab, rows[2])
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

	// 2. 交互 TUI 按键 0ms 非阻塞：首帧之后每次刷新耗时 400ms，连续按 j/k/2/3/1/q 总耗时应远低于 400ms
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

	// 等待首帧拉取完成（ListSwarmsCalls >= 1）后开始计时并发送触发刷新的 j/k 与导航键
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
	_, _ = pw.Write([]byte("jk231q"))
	_ = pw.Close()

	tuiCode := <-doneCh
	keyElapsed := time.Since(keyStart)
	if tuiCode != clitui.ExitOK {
		t.Fatalf("异步按键测试退出码异常: code=%d err=%s", tuiCode, errBuf.String())
	}
	if keyElapsed >= 250*time.Millisecond {
		t.Fatalf("j/k/2/3/1/q 按键处理耗时 %v >= 250ms，疑似被同步 doRefresh 阻塞", keyElapsed)
	}
	if !strings.Contains(outBuf.String(), "sw-beta") {
		t.Fatalf("按 j 后应立即从缓存快照重绘出选中 sw-beta")
	}
}
