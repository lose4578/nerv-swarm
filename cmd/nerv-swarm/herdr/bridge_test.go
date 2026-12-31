package herdr

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockSwarmAPI 模拟 nerv-swarm 公共 HTTP/SSE 端点（GET /v1/swarms/{id} 与 GET /v1/swarms/{id}/events）。
type mockSwarmAPI struct {
	t         *testing.T
	server    *httptest.Server
	wantToken string

	mu           sync.Mutex
	swarms       map[string]swarmDetailDTO
	sseClients   map[string][]chan string
	lastEventIDs []string
	authFailures int
}

func newMockSwarmAPI(t *testing.T, wantToken string) *mockSwarmAPI {
	t.Helper()
	m := &mockSwarmAPI{
		t:          t,
		wantToken:  wantToken,
		swarms:     make(map[string]swarmDetailDTO),
		sseClients: make(map[string][]chan string),
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handleHTTP))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockSwarmAPI) setSwarm(detail swarmDetailDTO) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.swarms[detail.Swarm.ID] = detail
}

func (m *mockSwarmAPI) sseSubscriberCount(swarmID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sseClients[swarmID])
}

func (m *mockSwarmAPI) pushSSE(swarmID, id, event, data string) {
	var sb strings.Builder
	if id != "" {
		sb.WriteString("id: ")
		sb.WriteString(id)
		sb.WriteByte('\n')
	}
	if event != "" {
		sb.WriteString("event: ")
		sb.WriteString(event)
		sb.WriteByte('\n')
	}
	sb.WriteString("data: ")
	sb.WriteString(data)
	sb.WriteString("\n\n")
	raw := sb.String()

	m.mu.Lock()
	clients := append([]chan string(nil), m.sseClients[swarmID]...)
	m.mu.Unlock()
	for _, ch := range clients {
		select {
		case ch <- raw:
		default:
		}
	}
}

func (m *mockSwarmAPI) dropSSEClients(swarmID string) {
	m.mu.Lock()
	clients := m.sseClients[swarmID]
	delete(m.sseClients, swarmID)
	m.mu.Unlock()
	for _, ch := range clients {
		close(ch)
	}
}

func (m *mockSwarmAPI) handleHTTP(w http.ResponseWriter, r *http.Request) {
	if m.wantToken != "" {
		if r.Header.Get("Authorization") != "Bearer "+m.wantToken {
			m.mu.Lock()
			m.authFailures++
			m.mu.Unlock()
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	path := strings.TrimPrefix(r.URL.Path, "/v1/swarms/")
	if strings.HasSuffix(path, "/events") {
		swarmID := strings.TrimSuffix(path, "/events")
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		if lastID := r.Header.Get("Last-Event-ID"); lastID != "" {
			m.mu.Lock()
			m.lastEventIDs = append(m.lastEventIDs, lastID)
			m.mu.Unlock()
		}

		ch := make(chan string, 32)
		m.mu.Lock()
		m.sseClients[swarmID] = append(m.sseClients[swarmID], ch)
		m.mu.Unlock()

		defer func() {
			m.mu.Lock()
			list := m.sseClients[swarmID]
			for i, c := range list {
				if c == ch {
					m.sseClients[swarmID] = append(list[:i], list[i+1:]...)
					break
				}
			}
			m.mu.Unlock()
		}()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(": ping\n\n"))
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				if _, err := w.Write([]byte(msg)); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}

	swarmID := path
	m.mu.Lock()
	detail, ok := m.swarms[swarmID]
	m.mu.Unlock()
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(detail)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("等待条件超时 (%v): %s", timeout, desc)
}

func TestBridgeTopologySecurityAndNesting(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{
		Address: "t1h",
		State:   "live",
		Name:    "main-agent",
		Labels: map[string]string{
			"herdr.space": "sp-main",
			"herdr.tab":   "tb-main",
			"where":       "nerv / 1",
		},
	})

	apiSrv := newMockSwarmAPI(t, "secret-token-999")
	// 刻意把子 Agent 放在父 Agent 之前，验证拓扑排序能先创建父终端再把子终端嵌套挂载到父终端下。
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{
			ID:      "sw-topo",
			WorkDir: "/repo/root",
			Status:  "active",
		},
		Agents: []agentDTO{
			{
				ID:      "ag-coord",
				Name:    "coordinator",
				Role:    "coordinator",
				State:   "working",
				Harness: "antigravity",
			},
			{
				ID:            "ag-child-by-id",
				Name:          "helper-a",
				Role:          "worker",
				State:         "working",
				ParentAgentID: "ag-parent",
				Depth:         2,
				Harness:       "claude",
				Model:         "sonnet",
				WorkDir:       "/repo/wt-helper-a",
			},
			{
				ID:         "ag-child-by-name",
				Name:       "helper-b",
				Role:       "verifier",
				State:      "waiting",
				ParentName: "lead-worker",
				Depth:      2,
				Harness:    "codex",
				Model:      "o3",
				WorkDir:    "/repo/wt-helper-b",
			},
			{
				ID:            "ag-fallback",
				Name:          "orphan-parent-worker",
				Role:          "arbiter",
				State:         "working",
				ParentAgentID: "ag-missing-parent",
				Depth:         1,
				Harness:       "claude",
				Model:         "opus",
				WorkDir:       "", // 为空应回退 swarm.WorkDir
			},
			{
				ID:      "ag-parent",
				Name:    "lead-worker",
				Role:    "worker",
				State:   "working",
				Depth:   1,
				Harness: "claude",
				Model:   "opus",
				WorkDir: "/repo/wt-lead",
			},
		},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		AuthToken:     "secret-token-999",
		BoardBin:      "/opt/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1h", Scope: "sc1"},
		RevDebounce:   60 * time.Millisecond,
		ReconnectWait: 50 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-topo")

	waitUntil(t, 3*time.Second, "等待 4 个非 coordinator 成员全部挂载为受管子终端", func() bool {
		return len(herdrSrv.snapshotRunRequests()) == 4
	})

	reqs := herdrSrv.snapshotRunRequests()
	byAgent := make(map[string]RunRequest)
	for _, r := range reqs {
		byAgent[r.Labels["nerv.agent"]] = r
	}

	// 1. 严禁为 coordinator 建子终端。
	if _, exists := byAgent["ag-coord"]; exists {
		t.Fatal("不应为 coordinator 创建子终端")
	}

	// 2. 校验安全与参数硬约束（无 token 泄漏至 argv、无 herdr.*/where 标签、必传 no_notify/outlive_parent/wait）。
	for agentID, r := range byAgent {
		if !r.NoNotify {
			t.Fatalf("成员 %s 必须显式传 no_notify=true", agentID)
		}
		if r.OutliveParent {
			t.Fatalf("成员 %s 必须显式传 outlive_parent=false", agentID)
		}
		if r.Wait {
			t.Fatalf("成员 %s 必须显式传 wait=false", agentID)
		}
		if r.Env["NERV_SWARM_TOKEN"] != "secret-token-999" {
			t.Fatalf("成员 %s 鉴权令牌应通过 env.NERV_SWARM_TOKEN 传递，实际=%+v", agentID, r.Env)
		}
		for _, arg := range r.Argv {
			if strings.Contains(arg, "secret-token-999") {
				t.Fatalf("成员 %s 的 argv 严禁出现鉴权令牌: %v", agentID, r.Argv)
			}
		}
		for k := range r.Labels {
			if !strings.HasPrefix(k, "nerv.") {
				t.Fatalf("成员 %s 的 labels 严禁包含非 nerv.* 键 %q: %+v", agentID, k, r.Labels)
			}
		}
		if r.Labels["nerv.managed"] != "1" || r.Labels["nerv.swarm"] != "sw-topo" {
			t.Fatalf("成员 %s 缺少核心 nerv.* 归属标签: %+v", agentID, r.Labels)
		}
	}

	// 3. 校验精确 argv 模板与 cwd 回退。
	leadReq := byAgent["ag-parent"]
	wantLeadArgv := []string{
		"/opt/bin/nerv-board", "follow",
		"--swarm", "sw-topo",
		"--agent", "lead-worker",
		"--addr", apiSrv.server.URL,
		"--osc-status=on",
	}
	if !slices.Equal(leadReq.Argv, wantLeadArgv) {
		t.Fatalf("lead-worker argv 不符合预期:\n期望=%v\n实际=%v", wantLeadArgv, leadReq.Argv)
	}
	if leadReq.Cwd != "/repo/wt-lead" {
		t.Fatalf("lead-worker cwd 期望=/repo/wt-lead 实际=%q", leadReq.Cwd)
	}
	if byAgent["ag-fallback"].Cwd != "/repo/root" {
		t.Fatalf("空 work_dir 成员应回退 swarm.work_dir=/repo/root，实际=%q", byAgent["ag-fallback"].Cwd)
	}

	// 4. 校验父子嵌套拓扑：lead-worker 与 fallback 挂在 t1h，helper-a/helper-b 挂在 lead-worker 的终端地址下！
	var leadTermAddr string
	for _, term := range herdrSrv.listAllTerminals() {
		if term.Labels["nerv.agent"] == "ag-parent" {
			leadTermAddr = term.Address
		}
	}
	if leadTermAddr == "" {
		t.Fatal("未找到 lead-worker 的受管终端地址")
	}
	if leadReq.Parent != "t1h" || leadReq.Labels["nerv.parent"] != "t1h" {
		t.Fatalf("顶层成员 parent 应为 t1h，实际 parent=%q label=%q", leadReq.Parent, leadReq.Labels["nerv.parent"])
	}
	if byAgent["ag-child-by-id"].Parent != leadTermAddr || byAgent["ag-child-by-id"].Labels["nerv.parent"] != leadTermAddr {
		t.Fatalf("按 parent_agent_id 嵌套的子成员应挂在 %s 下，实际 parent=%q label=%q", leadTermAddr, byAgent["ag-child-by-id"].Parent, byAgent["ag-child-by-id"].Labels["nerv.parent"])
	}
	if byAgent["ag-child-by-name"].Parent != leadTermAddr || byAgent["ag-child-by-name"].Labels["nerv.parent"] != leadTermAddr {
		t.Fatalf("按 parent_name 嵌套的子成员应挂在 %s 下，实际 parent=%q label=%q", leadTermAddr, byAgent["ag-child-by-name"].Parent, byAgent["ag-child-by-name"].Labels["nerv.parent"])
	}
	if byAgent["ag-fallback"].Parent != "t1h" {
		t.Fatalf("父成员无 live 终端时应回退至 t1h，实际=%q", byAgent["ag-fallback"].Parent)
	}

	// 5. 校验主终端保留原有 herdr.* 标签且附加 nerv.swarm 与 nerv.rev=1。
	root, ok := herdrSrv.getTerminal("t1h")
	if !ok {
		t.Fatal("未找到主终端 t1h")
	}
	if root.Labels["nerv.swarm"] != "sw-topo" || root.Labels["nerv.rev"] != "1" {
		t.Fatalf("主终端标注不符合预期: %+v", root.Labels)
	}
	if root.Labels["herdr.space"] != "sp-main" || root.Labels["where"] != "nerv / 1" {
		t.Fatalf("不应破坏主终端原有 herdr.* 或 where 标签: %+v", root.Labels)
	}
}

func TestBridgeFourStepIdempotentReconcileAndRestartReuse(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})
	herdrSrv.seedTerminal(Terminal{Address: "t-other-root", State: "live"})

	// 预置复杂初始现场：
	// 1. ag-reuse 有 2 个重复 live 终端（旧 t101、新 t102）+ 1 个旧 finished（t103）-> 应保留 t102 并增量更新 model，清理 t101 与 t103；
	// 2. ag-revive 仅有 1 个旧 finished（t104）但成员当前为 working -> 应先 rm t104 再重拉新终端；
	// 3. ag-stopped 为 stopped 且已有 1 个 finished（t105）-> 应保留 t105 供复盘且不重拉；
	// 4. ag-killed 为 killed 且有 1 个 live（t106）-> 应先 kill 再 rm；
	// 5. t107 为不在成员列表中的孤儿 live 终端 -> 应先 kill 再 rm；
	// 6. t108 归属另一主终端 t-other-root -> 绝不可触碰！
	herdrSrv.seedTerminal(Terminal{
		Address: "t101", Parent: "t1", State: "live", CreatedMs: 1000,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-reuse", "nerv.parent": "t1", "nerv.role": "worker", "nerv.harness": "claude", "nerv.model": "old"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t102", Parent: "t1", State: "live", CreatedMs: 2000,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-reuse", "nerv.parent": "t1", "nerv.role": "worker", "nerv.harness": "claude", "nerv.model": "old"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t103", Parent: "t1", State: "finished", CreatedMs: 900,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-reuse", "nerv.parent": "t1"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t104", Parent: "t1", State: "finished", CreatedMs: 1500,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-revive", "nerv.parent": "t1"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t105", Parent: "t1", State: "finished", CreatedMs: 1600,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-stopped", "nerv.parent": "t1"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t106", Parent: "t1", State: "live", CreatedMs: 1700,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-killed", "nerv.parent": "t1"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t107", Parent: "t1", State: "live", CreatedMs: 1800,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-orphan", "nerv.parent": "t1"},
	})
	herdrSrv.seedTerminal(Terminal{
		Address: "t108", Parent: "t-other-root", State: "live", CreatedMs: 1900,
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rec", "nerv.agent": "ag-foreign", "nerv.parent": "t-other-root"},
	})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-rec", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-reuse", Name: "reuse", Role: "worker", State: "working", Harness: "claude", Model: "new-model", WorkDir: "/repo/wt1"},
			{ID: "ag-revive", Name: "revive", Role: "worker", State: "working", Harness: "codex", Model: "o3", WorkDir: "/repo/wt2"},
			{ID: "ag-stopped", Name: "done-arb", Role: "arbiter", State: "stopped", Harness: "claude", WorkDir: "/repo/wt3"},
			{ID: "ag-killed", Name: "dead-w", Role: "worker", State: "killed", Harness: "claude", WorkDir: "/repo/wt4"},
		},
	})

	cfg := BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   50 * time.Millisecond,
		ReconnectWait: 50 * time.Millisecond,
	}

	b1 := NewBridge(cfg)
	b1.SetSwarm("", "sw-rec")

	waitUntil(t, 3*time.Second, "等待首轮四步幂等对账完成", func() bool {
		_, has101 := herdrSrv.getTerminal("t101")
		_, has103 := herdrSrv.getTerminal("t103")
		_, has104 := herdrSrv.getTerminal("t104")
		_, has106 := herdrSrv.getTerminal("t106")
		_, has107 := herdrSrv.getTerminal("t107")
		runs := herdrSrv.snapshotRunRequests()
		return !has101 && !has103 && !has104 && !has106 && !has107 && len(runs) == 1
	})

	// 校验 t102 被复用且增量更新了 nerv.model。
	t102, ok := herdrSrv.getTerminal("t102")
	if !ok || t102.State != "live" || t102.Labels["nerv.model"] != "new-model" {
		t.Fatalf("t102 应被复用并更新 nerv.model=new-model，实际=%+v (ok=%v)", t102, ok)
	}
	// 校验仅重拉了 ag-revive，绝未重复创建 ag-reuse 或 ag-stopped。
	runs := herdrSrv.snapshotRunRequests()
	if len(runs) != 1 || runs[0].Labels["nerv.agent"] != "ag-revive" {
		t.Fatalf("应仅重拉 ag-revive，实际 run 请求=%+v", runs)
	}
	// 校验 stopped 的 t105 与其他主终端的 t108 均完好保留。
	if t105, ok := herdrSrv.getTerminal("t105"); !ok || t105.State != "finished" {
		t.Fatalf("正常完成的 t105 应保留 finished 供复盘，实际=%+v (ok=%v)", t105, ok)
	}
	if t108, ok := herdrSrv.getTerminal("t108"); !ok || t108.State != "live" {
		t.Fatalf("归属其他主终端的 t108 严禁被误杀，实际=%+v (ok=%v)", t108, ok)
	}

	// 模拟桥接器重启：Close() 不杀子终端，新实例 b2 重连同一蜂群应 100% 复用（零新增 run）。
	b1.Close()
	b2 := NewBridge(cfg)
	defer b2.Close()
	b2.SetSwarm("", "sw-rec")

	waitUntil(t, 2*time.Second, "等待 b2 建立 SSE 订阅", func() bool {
		return apiSrv.sseSubscriberCount("sw-rec") >= 1
	})
	time.Sleep(100 * time.Millisecond)

	if gotRuns := len(herdrSrv.snapshotRunRequests()); gotRuns != 1 {
		t.Fatalf("桥接器重启后应复用已有 live 终端，不应新增 terminal.run，实际总数=%d", gotRuns)
	}
}

func TestBridgeNameTakenClaimAndFallback(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})
	// 外部用户终端占用了 "nerv-worker-ext"。
	herdrSrv.seedTerminal(Terminal{Address: "t-user", State: "live", Name: "nerv-worker-ext"})

	// 模拟对 "ag-race" 的首次 terminal.run 出现并发竞争：另一实例抢先创建了受管 live 终端并导致本次返回 name_taken。
	var raceOnce sync.Once
	herdrSrv.beforeRun = func(req RunRequest, s *mockHerdrServer) *RPCError {
		if req.Labels["nerv.agent"] == "ag-race" && req.Name == "nerv-worker-race" {
			var injected bool
			raceOnce.Do(func() {
				injected = true
				s.seedTerminal(Terminal{
					Address: "t-raced",
					Name:    "nerv-worker-race",
					Parent:  "t1",
					State:   "live",
					Labels: map[string]string{
						"nerv.managed": "1",
						"nerv.swarm":   "sw-name",
						"nerv.agent":   "ag-race",
						"nerv.parent":  "t1",
					},
				})
			})
			if injected {
				return &RPCError{Code: -32000, Message: "taken", Kind: "name_taken"}
			}
		}
		return nil
	}

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-name", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-ext", Name: "worker-ext", Role: "worker", State: "working", Harness: "claude"},
			{ID: "ag-race", Name: "worker-race", Role: "worker", State: "working", Harness: "claude"},
		},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   50 * time.Millisecond,
		ReconnectWait: 50 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-name")

	waitUntil(t, 3*time.Second, "等待 name_taken 冲突处理完成", func() bool {
		terms := herdrSrv.listAllTerminals()
		foundExt := false
		foundRace := false
		for _, term := range terms {
			if term.Labels["nerv.agent"] == "ag-ext" && term.State == "live" {
				foundExt = true
			}
			if term.Labels["nerv.agent"] == "ag-race" && term.Address == "t-raced" && term.State == "live" {
				foundRace = true
			}
		}
		return foundExt && foundRace
	})

	// ag-race 应通过幂等认领复用 t-raced，不应为 ag-race 再发起带后缀的第二次 run。
	raceRuns := 0
	extRuns := 0
	for _, r := range herdrSrv.snapshotRunRequests() {
		switch r.Labels["nerv.agent"] {
		case "ag-race":
			raceRuns++
		case "ag-ext":
			extRuns++
		}
	}
	if raceRuns != 1 {
		t.Fatalf("ag-race 遭遇并发 name_taken 后应幂等认领 t-raced，期望 run 次数=1 实际=%d", raceRuns)
	}
	if extRuns != 2 {
		t.Fatalf("ag-ext 与用户终端撞名后应带后缀重试一次成功，期望 run 次数=2 实际=%d", extRuns)
	}
	// 用户终端 t-user 必须完好。
	if u, ok := herdrSrv.getTerminal("t-user"); !ok || u.State != "live" {
		t.Fatalf("用户同名终端 t-user 不应被影响: %+v", u)
	}
}

func TestBridgeUserManualClosePreventsRespawnLoop(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-dismiss", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-1", Name: "worker-1", Role: "worker", State: "working", Harness: "claude"},
		},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   50 * time.Millisecond,
		ReconnectWait: 50 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-dismiss")

	var childAddr string
	waitUntil(t, 3*time.Second, "等待 worker-1 挂载且双向订阅就绪", func() bool {
		if herdrSrv.subscriberCount() < 1 || apiSrv.sseSubscriberCount("sw-dismiss") < 1 {
			return false
		}
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.agent"] == "ag-1" && term.State == "live" {
				childAddr = term.Address
				return true
			}
		}
		return false
	})

	// 模拟用户在 Herdr 桌面端手动关闭该子终端（reason="killed"）。
	herdrSrv.simulateExternalKill(childAddr, "killed")
	time.Sleep(100 * time.Millisecond)

	// 随后推送多次 agent_state 与 missed 对账触发，验证绝不会重建 ag-1！
	apiSrv.pushSSE("sw-dismiss", "1", "agent_state", `{"kind":"agent_state","swarm_id":"sw-dismiss"}`)
	herdrSrv.pushNotification("missed", map[string]any{"seq": 999, "terminals": []Terminal{}})
	time.Sleep(150 * time.Millisecond)

	if runs := len(herdrSrv.snapshotRunRequests()); runs != 1 {
		t.Fatalf("用户手动关闭子终端后不应触发无限重建，期望 run 次数=1 实际=%d", runs)
	}

	// 若后端通过换血生成新成员 ID（ag-2），则应正常创建新子终端。
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-dismiss", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-1", Name: "worker-1", Role: "worker", State: "working", Harness: "claude"},
			{ID: "ag-2", Name: "worker-2", Role: "worker", State: "working", Harness: "claude"},
		},
	})
	apiSrv.pushSSE("sw-dismiss", "2", "agent_state", `{"kind":"agent_state","swarm_id":"sw-dismiss"}`)

	waitUntil(t, 3*time.Second, "等待新成员 ag-2 挂载", func() bool {
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.agent"] == "ag-2" && term.State == "live" {
				return true
			}
		}
		return false
	})
	if runs := len(herdrSrv.snapshotRunRequests()); runs != 2 {
		t.Fatalf("仅应为新成员 ag-2 新增一次 run，实际总次数=%d", runs)
	}
}

func TestBridgeMainTerminalRevDebounceAndStopCleanup(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-rev", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-w1", Name: "w1", Role: "worker", State: "working", Harness: "claude"},
			{ID: "ag-done", Name: "arb", Role: "arbiter", State: "stopped", Harness: "claude"},
		},
	})
	// 预置一个正常完成的 finished 终端，验证停群时连同 finished 一并彻底摘除。
	herdrSrv.seedTerminal(Terminal{
		Address: "t-done", Parent: "t1", State: "finished",
		Labels: map[string]string{"nerv.managed": "1", "nerv.swarm": "sw-rev", "nerv.agent": "ag-done", "nerv.parent": "t1"},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   120 * time.Millisecond,
		ReconnectWait: 50 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-rev")

	waitUntil(t, 3*time.Second, "等待主终端标注、w1 挂载及 SSE 就绪", func() bool {
		root, ok := herdrSrv.getTerminal("t1")
		if !ok || root.Labels["nerv.swarm"] != "sw-rev" || root.Labels["nerv.rev"] != "1" {
			return false
		}
		return apiSrv.sseSubscriberCount("sw-rev") >= 1 && len(herdrSrv.snapshotRunRequests()) == 1
	})

	// 40ms 内连续推送 5 条公告板/升级/裁决/成员事件，应经 120ms 防抖合并为单次 nerv.rev=2 更新！
	apiSrv.pushSSE("sw-rev", "10", "message", `{"kind":"message","seq":10}`)
	apiSrv.pushSSE("sw-rev", "11", "message", `{"kind":"message","seq":11}`)
	apiSrv.pushSSE("sw-rev", "", "escalation", `{"kind":"escalation"}`)
	apiSrv.pushSSE("sw-rev", "", "arbiter", `{"kind":"arbiter"}`)
	apiSrv.pushSSE("sw-rev", "", "agent_state", `{"kind":"agent_state"}`)

	waitUntil(t, 2*time.Second, "等待防抖后 nerv.rev 递增到 2", func() bool {
		root, ok := herdrSrv.getTerminal("t1")
		return ok && root.Labels["nerv.rev"] == "2"
	})
	time.Sleep(150 * time.Millisecond)

	// 验证防抖合并生效：nerv.rev 仍为 2，没有狂刷 5 次。
	root, _ := herdrSrv.getTerminal("t1")
	if root.Labels["nerv.rev"] != "2" {
		t.Fatalf("突发事件经防抖合并后 nerv.rev 应为 2，实际=%q", root.Labels["nerv.rev"])
	}

	// 验证 SSE 断线重连携带 Last-Event-ID=11。
	apiSrv.dropSSEClients("sw-rev")
	waitUntil(t, 2*time.Second, "等待 SSE 重连并携带 Last-Event-ID", func() bool {
		apiSrv.mu.Lock()
		defer apiSrv.mu.Unlock()
		return slices.Contains(apiSrv.lastEventIDs, "11")
	})

	// 推送 event: swarm (status=stopped)，应自动 kill+rm 全部受管子终端（含 t-done）并清除主终端 nerv.swarm / nerv.rev。
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-rev", WorkDir: "/repo", Status: "stopped"},
	})
	apiSrv.pushSSE("sw-rev", "", "swarm", `{"kind":"swarm","swarm_id":"sw-rev","swarm":{"id":"sw-rev","status":"stopped"}}`)

	waitUntil(t, 3*time.Second, "等待停群清理子终端并清除主终端标注", func() bool {
		root, ok := herdrSrv.getTerminal("t1")
		if !ok {
			return false
		}
		if root.Labels["nerv.swarm"] != "" || root.Labels["nerv.rev"] != "" {
			return false
		}
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.swarm"] == "sw-rev" {
				return false
			}
		}
		return true
	})
}

func TestBridgeSwitchSwarmAndConcurrentLifecycle(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm:  swarmInfoDTO{ID: "sw-1", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{{ID: "a1", Name: "w1", Role: "worker", State: "working", Harness: "claude"}},
	})
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm:  swarmInfoDTO{ID: "sw-2", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{{ID: "a2", Name: "w2", Role: "worker", State: "working", Harness: "codex"}},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   40 * time.Millisecond,
		ReconnectWait: 40 * time.Millisecond,
	})

	bridge.SetSwarm("", "sw-1")
	waitUntil(t, 3*time.Second, "等待 sw-1 挂载完成", func() bool {
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.swarm"] == "sw-1" && term.State == "live" {
				return true
			}
		}
		return false
	})

	// 切换至 sw-2：应清理 sw-1 的子终端，并在 t1 上切换为 nerv.swarm=sw-2 并挂载 w2。
	bridge.SetSwarm("sw-1", "sw-2")
	waitUntil(t, 3*time.Second, "等待切换至 sw-2 完成", func() bool {
		root, _ := herdrSrv.getTerminal("t1")
		if root.Labels["nerv.swarm"] != "sw-2" {
			return false
		}
		hasSw1 := false
		hasSw2 := false
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.swarm"] == "sw-1" {
				hasSw1 = true
			}
			if term.Labels["nerv.swarm"] == "sw-2" && term.State == "live" {
				hasSw2 = true
			}
		}
		return !hasSw1 && hasSw2
	})

	// 显式解绑 SetSwarm("sw-2", "")：清理 sw-2 并清除主终端标注。
	bridge.SetSwarm("sw-2", "")
	waitUntil(t, 3*time.Second, "等待解绑 sw-2 后清空受管终端与主终端标注", func() bool {
		root, _ := herdrSrv.getTerminal("t1")
		if root.Labels["nerv.swarm"] != "" || root.Labels["nerv.rev"] != "" {
			return false
		}
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.managed"] == "1" {
				return false
			}
		}
		return true
	})

	// 并发调用 SetSwarm 与幂等 Close，验证 -race 下零竞态、零死锁。
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("sw-%d", (idx%2)+1)
			bridge.SetSwarm("", id)
		}(i)
	}
	time.Sleep(30 * time.Millisecond)
	bridge.Close()
	bridge.Close()
	wg.Wait()
}

func TestBridgeUnexpectedExitRespawnsAndLeafFirstCleanup(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-nest", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-p", Name: "parent-w", Role: "worker", State: "working", Depth: 1, Harness: "claude"},
			{ID: "ag-c", Name: "child-w", Role: "worker", State: "working", ParentAgentID: "ag-p", Depth: 2, Harness: "codex"},
		},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   40 * time.Millisecond,
		ReconnectWait: 40 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-nest")

	var parentAddr, childAddr string
	waitUntil(t, 3*time.Second, "等待父子两级终端均挂载且事件流就绪", func() bool {
		if herdrSrv.subscriberCount() < 1 || apiSrv.sseSubscriberCount("sw-nest") < 1 {
			return false
		}
		parentAddr, childAddr = "", ""
		for _, term := range herdrSrv.listAllTerminals() {
			if term.State != "live" {
				continue
			}
			switch term.Labels["nerv.agent"] {
			case "ag-p":
				parentAddr = term.Address
			case "ag-c":
				childAddr = term.Address
			}
		}
		return parentAddr != "" && childAddr != ""
	})

	// 1. 模拟子代理进程意外退出（reason="exited"，非用户 killed）：应自动清理旧 finished 并重拉新终端。
	herdrSrv.simulateExternalKill(childAddr, "exited")

	var respawnedChildAddr string
	waitUntil(t, 3*time.Second, "等待意外退出的子终端被清理并自动重拉", func() bool {
		if _, oldStillThere := herdrSrv.getTerminal(childAddr); oldStillThere {
			return false
		}
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.agent"] == "ag-c" && term.State == "live" && term.Address != childAddr {
				respawnedChildAddr = term.Address
				return true
			}
		}
		return false
	})
	if respawnedTerm, _ := herdrSrv.getTerminal(respawnedChildAddr); respawnedTerm.Parent != parentAddr {
		t.Fatalf("重拉后的子终端仍应挂在父终端 %s 下，实际=%q", parentAddr, respawnedTerm.Parent)
	}

	// 2. 验证超过 64KB 的大 SSE 帧（无 bufio.Scanner 截断陷阱）仍能正确驱动 nerv.rev 递增。
	bigPayload := fmt.Sprintf(`{"kind":"message","seq":99,"text":%q}`, strings.Repeat("x", 80*1024))
	apiSrv.pushSSE("sw-nest", "99", "message", bigPayload)
	waitUntil(t, 2*time.Second, "等待超大 SSE 帧触发 nerv.rev=2", func() bool {
		root, ok := herdrSrv.getTerminal("t1")
		return ok && root.Labels["nerv.rev"] == "2"
	})

	// 3. 停群清理时应遵循自底向上顺序：先 kill/rm 子节点，再 kill/rm 父节点。
	herdrSrv.mu.Lock()
	herdrSrv.killCalls = nil
	herdrSrv.mu.Unlock()

	bridge.SetSwarm("sw-nest", "")

	herdrSrv.mu.Lock()
	kills := append([]string(nil), herdrSrv.killCalls...)
	herdrSrv.mu.Unlock()
	childIdx := slices.Index(kills, respawnedChildAddr)
	parentIdx := slices.Index(kills, parentAddr)
	if childIdx == -1 || parentIdx == -1 || childIdx > parentIdx {
		t.Fatalf("停群清理应先终止子终端 %s 再终止父终端 %s，实际 kill 顺序=%v", respawnedChildAddr, parentAddr, kills)
	}
}

func TestBridgeReviveClearsUserDismissal(t *testing.T) {
	t.Parallel()

	herdrSrv := newMockHerdrServer(t)
	herdrSrv.seedTerminal(Terminal{Address: "t1", State: "live"})

	apiSrv := newMockSwarmAPI(t, "")
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm: swarmInfoDTO{ID: "sw-revive", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{
			{ID: "ag-1", Name: "worker-1", Role: "worker", State: "working", Harness: "claude"},
		},
	})

	bridge := NewBridge(BridgeConfig{
		BaseURL:       apiSrv.server.URL,
		BoardBin:      "/bin/nerv-board",
		Env:           Env{SocketPath: herdrSrv.sockPath, TerminalID: "t1"},
		RevDebounce:   40 * time.Millisecond,
		ReconnectWait: 40 * time.Millisecond,
	})
	defer bridge.Close()

	bridge.SetSwarm("", "sw-revive")

	var firstAddr string
	waitUntil(t, 3*time.Second, "等待 ag-1 挂载及双向流就绪", func() bool {
		if herdrSrv.subscriberCount() < 1 || apiSrv.sseSubscriberCount("sw-revive") < 1 {
			return false
		}
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.agent"] == "ag-1" && term.State == "live" {
				firstAddr = term.Address
				return true
			}
		}
		return false
	})

	// 用户手动关闭子终端。
	herdrSrv.simulateExternalKill(firstAddr, "killed")
	time.Sleep(80 * time.Millisecond)

	// 成员先进入 stopped，再被复活回 working -> 应解除手动关闭标记并重新挂载。
	apiSrv.setSwarm(swarmDetailDTO{
		Swarm:  swarmInfoDTO{ID: "sw-revive", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{{ID: "ag-1", Name: "worker-1", Role: "worker", State: "stopped", Harness: "claude"}},
	})
	apiSrv.pushSSE("sw-revive", "1", "agent_state", `{"kind":"agent_state"}`)
	time.Sleep(80 * time.Millisecond)

	apiSrv.setSwarm(swarmDetailDTO{
		Swarm:  swarmInfoDTO{ID: "sw-revive", WorkDir: "/repo", Status: "active"},
		Agents: []agentDTO{{ID: "ag-1", Name: "worker-1", Role: "worker", State: "working", Harness: "claude"}},
	})
	apiSrv.pushSSE("sw-revive", "2", "agent_state", `{"kind":"agent_state"}`)

	waitUntil(t, 3*time.Second, "等待复活后的 ag-1 重新挂载", func() bool {
		for _, term := range herdrSrv.listAllTerminals() {
			if term.Labels["nerv.agent"] == "ag-1" && term.State == "live" && term.Address != firstAddr {
				return true
			}
		}
		return false
	})
}
