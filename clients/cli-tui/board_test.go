package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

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
	nervv1alpha1connect.UnimplementedTaskBoardServiceHandler

	mu              sync.Mutex
	repoA           string
	repoB           string
	pendingCards    uint32
	listSwarmsCalls int
	now             time.Time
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
	p, h = nervv1alpha1connect.NewTaskBoardServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *boardTestStub) GetCapabilities(_ context.Context, _ *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion: "nerv/1",
		AuthorityId:     "hub-local",
		AuthorityName:   "Nerv Local",
		LocalTrustOnly:  true,
		TcbOrigin:       "http://127.0.0.1:7421",
	}), nil
}

func (s *boardTestStub) ListProjects(_ context.Context, _ *connect.Request[nervv1.ListProjectsRequest]) (*connect.Response[nervv1.ListProjectsResponse], error) {
	return connect.NewResponse(&nervv1.ListProjectsResponse{
		Projects: []*nervv1.Project{
			{ProjectId: "proj-alpha", Name: "Alpha", RepoIds: []string{s.repoA}},
			{ProjectId: "proj-beta", Name: "Beta", RepoIds: []string{s.repoB}},
		},
	}), nil
}

func (s *boardTestStub) ListSwarms(_ context.Context, _ *connect.Request[nervv1.ListSwarmsRequest]) (*connect.Response[nervv1.ListSwarmsResponse], error) {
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

func (s *boardTestStub) GetMeshOverview(_ context.Context, _ *connect.Request[nervv1.GetMeshOverviewRequest]) (*connect.Response[nervv1.GetMeshOverviewResponse], error) {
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

func (s *boardTestStub) ListAgents(_ context.Context, _ *connect.Request[nervv1.ListAgentsRequest]) (*connect.Response[nervv1.ListAgentsResponse], error) {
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

func (s *boardTestStub) ReadMessages(_ context.Context, req *connect.Request[nervv1.ReadMessagesRequest]) (*connect.Response[nervv1.ReadMessagesResponse], error) {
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

func (s *boardTestStub) ListRooms(_ context.Context, _ *connect.Request[nervv1.ListRoomsRequest]) (*connect.Response[nervv1.ListRoomsResponse], error) {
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

func (s *boardTestStub) ListTasks(_ context.Context, req *connect.Request[nervv1alpha1.ListTasksRequest]) (*connect.Response[nervv1alpha1.ListTasksResponse], error) {
	return connect.NewResponse(&nervv1alpha1.ListTasksResponse{
		Tasks: []*nervv1alpha1.SwarmTask{
			{TaskId: "tk-1", SwarmId: req.Msg.GetSwarmId(), Title: "实现 herdr 宿主探测", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE, Priority: nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH, AssigneeAgentId: "ag-a1"},
			{TaskId: "tk-2", SwarmId: req.Msg.GetSwarmId(), Title: "补齐状态栏摘要", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS, Priority: nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL, AssigneeAgentId: "ag-a2"},
			{TaskId: "tk-3", SwarmId: req.Msg.GetSwarmId(), Title: "处理审批卡阻塞", Status: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED, BlockedReason: "待人工签字"},
		},
	}), nil
}

func (s *boardTestStub) ListInbox(_ context.Context, _ *connect.Request[nervv1.ListInboxRequest]) (*connect.Response[nervv1.ListInboxResponse], error) {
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
	if len(snap.Agents) != 5 || len(snap.Messages) != 1 || !snap.Messages[0].Done || len(snap.Tasks) != 3 || len(snap.InboxCards) != 1 {
		t.Fatalf("快照核心数据不完整: agents=%d msgs=%d tasks=%d inbox=%d", len(snap.Agents), len(snap.Messages), len(snap.Tasks), len(snap.InboxCards))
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

	app := newTestApp(ts, true)
	app.NowUnix = func() int64 { return now.Unix() }
	app.TermRunner = runner
	app.TermProbe = &probe
	// 依次切换 1 -> 2 -> 3 -> Tab -> r -> q
	app.IO.In = strings.NewReader("23\trq")

	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "board", "--swarm", "sw-alpha", "--interval", "500ms")
	if code != clitui.ExitOK {
		t.Fatalf("交互式 TUI 运行失败: code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "\x1b[?1049h") || !strings.Contains(out, "\x1b[?1049l") {
		t.Fatalf("交互式 TUI 必须进入并在退出时恢复备用屏")
	}
	for _, want := range []string{
		"1:Members & Swarms",
		"2:Board & Rooms",
		"3:Tasks & Inbox",
		"sw-alpha",
		"builder",
		"BLOCKED",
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
			if c.Name == "/bin/herdr" && len(c.Args) >= 2 && c.Args[0] == "workspace" && c.Args[1] == "report-metadata" {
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
		t.Fatalf("在 HERDR_ENV=1 下交互看板应异步上报 herdr workspace report-metadata，实际调用: %+v", runner.snapshotCalls())
	}

	// 验证按键解析器（方向键、ESC、Ctrl-C）
	if k, n := clitui.ParseTUIKey([]byte{0x1b, '[', 'B'}); k != clitui.TUIKeyDown || n != 3 {
		t.Fatalf("下方向键解析失败: k=%v n=%d", k, n)
	}
	if k, n := clitui.ParseTUIKey([]byte{0x1b, '[', 'A'}); k != clitui.TUIKeyUp || n != 3 {
		t.Fatalf("上方向键解析失败: k=%v n=%d", k, n)
	}
	if k, _ := clitui.ParseTUIKey([]byte{0x1b}); k != clitui.TUIKeyQuit {
		t.Fatalf("单独 ESC 应退出，实际 %v", k)
	}
	if k, _ := clitui.ParseTUIKey([]byte{3}); k != clitui.TUIKeyQuit {
		t.Fatalf("Ctrl-C 应退出，实际 %v", k)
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
