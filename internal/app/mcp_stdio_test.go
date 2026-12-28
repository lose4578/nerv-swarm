package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

type stdioTestHarness struct {
	t      *testing.T
	inW    *io.PipeWriter
	reader *bufio.Reader
	done   chan error
	notes  []stdioRPCNotification
}

func startStdioHarness(t *testing.T, ctx context.Context, srv *MCPStdioServer) *stdioTestHarness {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ctx, inR, outW)
		_ = outW.Close()
		done <- err
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outR.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})
	return &stdioTestHarness{
		t:      t,
		inW:    inW,
		reader: bufio.NewReaderSize(outR, 64*1024),
		done:   done,
	}
}

func (h *stdioTestHarness) sendRaw(v any) {
	h.t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		h.t.Fatalf("序列化 JSON-RPC 请求失败: %v", err)
	}
	if _, err := h.inW.Write(append(raw, '\n')); err != nil {
		h.t.Fatalf("写入 stdin 失败: %v", err)
	}
}

func (h *stdioTestHarness) call(id int, method string, params any) stdioRPCResponse {
	h.t.Helper()
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	h.sendRaw(req)

	for {
		line, err := h.reader.ReadBytes('\n')
		if err != nil {
			h.t.Fatalf("读取 stdout 响应失败 (method=%s id=%d): %v", method, id, err)
		}
		var peek struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.Unmarshal(line, &peek); err != nil {
			h.t.Fatalf("stdout 出现非法 JSON 行（可能存在日志污染）: %q err=%v", string(line), err)
		}
		if len(peek.ID) == 0 && peek.Method != "" {
			var n stdioRPCNotification
			_ = json.Unmarshal(line, &n)
			h.notes = append(h.notes, n)
			continue
		}
		var resp stdioRPCResponse
		if err := json.Unmarshal(line, &resp); err != nil {
			h.t.Fatalf("解码 JSON-RPC 响应失败: %v body=%s", err, string(line))
		}
		return resp
	}
}

func (h *stdioTestHarness) callTool(id int, name string, args map[string]any) (map[string]any, *stdioRPCError) {
	h.t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	resp := h.call(id, "tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if resp.Error != nil {
		return nil, resp.Error
	}
	raw, _ := json.Marshal(resp.Result)
	var wrap struct {
		StructuredContent map[string]any `json:"structuredContent"`
	}
	if err := json.Unmarshal(raw, &wrap); err != nil {
		h.t.Fatalf("解码 tools/call 结果失败: %v raw=%s", err, raw)
	}
	return wrap.StructuredContent, nil
}

func initTestGitRepoForStdio(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("创建临时目录失败: %v", err)
	}
	ctx := context.Background()
	if _, err := runGitCommand(ctx, "-C", dir, "init"); err != nil {
		t.Fatalf("git init 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "config", "user.email", "test@nerv.local"); err != nil {
		t.Fatalf("git config email 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "config", "user.name", "Nerv Test"); err != nil {
		t.Fatalf("git config name 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# demo\n"), 0o644); err != nil {
		t.Fatalf("写测试文件失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "add", "README.md"); err != nil {
		t.Fatalf("git add 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "commit", "-m", "init"); err != nil {
		t.Fatalf("git commit 失败: %v", err)
	}
	return dir
}

// TestMCPStdio_LocalStandaloneFullLifecycle 验证：
// initialize -> 初始仅 2 个工具 -> 未解锁工具拒收 -> nerv_swarm(start) 自动建项目建群并原地绑定 Coordinator
// -> 发出 notifications/tools/list_changed -> 解锁全套 12 工具 -> board_post/board_read/swarm_ctl/room_ctl/forum_*/ref_get/swarm_park/nerv_skill 全链路打通。
func TestMCPStdio_LocalStandaloneFullLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	repoDir := initTestGitRepoForStdio(t, "demo-stdio-repo")
	nodeInst, err := StartStandalone(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "hub-stdio-local",
		NodeID:         "node-stdio-local",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
		NoWeb:          true,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer nodeInst.Close(context.Background())

	var errBuf bytes.Buffer
	srv := NewMCPStdioServer(MCPStdioOptions{
		DirectNode:  nodeInst,
		WorkDir:     repoDir,
		ParkTimeout: 150 * time.Millisecond,
		ErrOut:      &errBuf,
	})
	h := startStdioHarness(t, ctx, srv)

	// 1. initialize 握手：宣告 tools.listChanged=true
	initResp := h.call(1, "initialize", map[string]any{"protocolVersion": "2025-11-25"})
	if initResp.Error != nil {
		t.Fatalf("initialize 失败: %+v", initResp.Error)
	}
	rawInit, _ := json.Marshal(initResp.Result)
	if !strings.Contains(string(rawInit), `"listChanged":true`) || !strings.Contains(string(rawInit), `"2025-11-25"`) {
		t.Fatalf("initialize 响应异常: %s", rawInit)
	}
	h.sendRaw(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	if pingResp := h.call(2, "ping", nil); pingResp.Error != nil {
		t.Fatalf("ping 失败: %+v", pingResp.Error)
	}

	// 2. 初始延迟披露工具面：严格仅暴露 nerv_swarm 与 nerv_skill 2 个工具，且体积极轻（<= 2.2KB）
	listBefore := h.call(3, "tools/list", nil)
	if listBefore.Error != nil {
		t.Fatalf("初始 tools/list 失败: %+v", listBefore.Error)
	}
	rawBefore, _ := json.Marshal(listBefore.Result)
	var beforeWrap struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	_ = json.Unmarshal(rawBefore, &beforeWrap)
	if len(beforeWrap.Tools) != 2 {
		t.Fatalf("未启群前应仅暴露 2 个工具，实际 %d: %s", len(beforeWrap.Tools), rawBefore)
	}
	beforeNames := []string{beforeWrap.Tools[0].Name, beforeWrap.Tools[1].Name}
	slices.Sort(beforeNames)
	if !slices.Equal(beforeNames, []string{"nerv_skill", "nerv_swarm"}) {
		t.Fatalf("初始工具清单不符: %v", beforeNames)
	}
	if len(rawBefore) > 2200 {
		t.Fatalf("初始 2 工具 Schema 体积过重 (%dB)，违背极轻延迟披露预算", len(rawBefore))
	}

	// 未解锁时调用 board_post 必须被拒绝，但 nerv_skill 可立即使用
	if _, rpcErr := h.callTool(4, "board_post", map[string]any{"body": "too-early"}); rpcErr == nil {
		t.Fatal("未启群前调用 board_post 必须被拒绝")
	}
	skillList, rpcErr := h.callTool(5, "nerv_skill", nil)
	if rpcErr != nil {
		t.Fatalf("nerv_skill({}) 失败: %+v", rpcErr)
	}
	rawSkillList, _ := json.Marshal(skillList)
	if !strings.Contains(string(rawSkillList), "nerv-rooms") || !strings.Contains(string(rawSkillList), "nerv-forum") {
		t.Fatalf("nerv_skill 目录异常: %s", rawSkillList)
	}

	// 3. 调用 nerv_swarm(start)：自动按 $PWD 建项目建群并原地绑定 Coordinator，发出 notifications/tools/list_changed
	startRes, rpcErr := h.callTool(6, "nerv_swarm", map[string]any{
		"action": "start",
		"title":  "Stdio 一键测试群",
	})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(start) 失败: %+v", rpcErr)
	}
	swarmID, _ := startRes["swarm_id"].(string)
	projectID, _ := startRes["project_id"].(string)
	agentID, _ := startRes["agent_id"].(string)
	openBoard, _ := startRes["open_board"].(string)
	if swarmID == "" || projectID == "" || agentID == "" || !strings.Contains(openBoard, "/chat/"+swarmID) {
		t.Fatalf("nerv_swarm(start) 返回核心字段不完整: %+v", startRes)
	}
	gotListChanged := false
	for _, n := range h.notes {
		if n.Method == "notifications/tools/list_changed" {
			gotListChanged = true
		}
	}
	if !gotListChanged {
		t.Fatalf("绑定成功后必须主动发出 notifications/tools/list_changed，实际通知: %+v", h.notes)
	}

	// 4. 再次 tools/list：动态解锁全部 12 个 Coordinator 工具
	listAfter := h.call(7, "tools/list", nil)
	if listAfter.Error != nil {
		t.Fatalf("解锁后 tools/list 失败: %+v", listAfter.Error)
	}
	rawAfter, _ := json.Marshal(listAfter.Result)
	var afterWrap struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	_ = json.Unmarshal(rawAfter, &afterWrap)
	gotNames := make([]string, 0, len(afterWrap.Tools))
	for _, tl := range afterWrap.Tools {
		gotNames = append(gotNames, tl.Name)
	}
	slices.Sort(gotNames)
	wantUnlocked := []string{
		"board_post", "board_read", "dm_send", "forum_browse", "forum_post",
		"forum_search", "nerv_skill", "nerv_swarm", "ref_get", "room_ctl",
		"swarm_ctl", "swarm_park",
	}
	if !slices.Equal(gotNames, wantUnlocked) {
		t.Fatalf("解锁后工具集不符: got=%v want=%v", gotNames, wantUnlocked)
	}

	// 5. 执行 board_post / board_read(含 tail 与 head) / swarm_ctl(status) / nerv_skill(nerv-rooms) / swarm_park(quiet)
	if _, rpcErr := h.callTool(8, "board_post", map[string]any{"body": "第一条协调员广播"}); rpcErr != nil {
		t.Fatalf("board_post 失败: %+v", rpcErr)
	}
	readRes, rpcErr := h.callTool(9, "board_read", map[string]any{"tail": 5})
	if rpcErr != nil {
		t.Fatalf("board_read(tail=5) 失败: %+v", rpcErr)
	}
	rawRead, _ := json.Marshal(readRes)
	if !strings.Contains(string(rawRead), "第一条协调员广播") || !strings.Contains(string(rawRead), `"head":1`) {
		t.Fatalf("board_read 未返回刚发消息或缺少 head=1: %s", rawRead)
	}

	statusRes, rpcErr := h.callTool(10, "swarm_ctl", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("swarm_ctl(status) 失败: %+v", rpcErr)
	}
	rawStatus, _ := json.Marshal(statusRes)
	if !strings.Contains(string(rawStatus), swarmID) || !strings.Contains(string(rawStatus), projectID) || !strings.Contains(string(rawStatus), agentID) {
		t.Fatalf("swarm_ctl(status) 缺少 swarm/project/agent 信息: %s", rawStatus)
	}

	skillRooms, rpcErr := h.callTool(11, "nerv_skill", map[string]any{"name": "nerv-rooms"})
	if rpcErr != nil {
		t.Fatalf("nerv_skill(nerv-rooms) 失败: %+v", rpcErr)
	}
	if content, _ := skillRooms["content"].(string); !strings.Contains(content, "blind_round") {
		t.Fatalf("nerv-rooms 正文不完整: %q", content)
	}

	parkRes, rpcErr := h.callTool(12, "swarm_park", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("swarm_park 失败: %+v", rpcErr)
	}
	if parkRes["status"] != "quiet" {
		t.Fatalf("无新消息时 swarm_park 应返回 quiet 心跳，实际 %+v", parkRes)
	}

	// 6. 验证 forum_post + forum_browse 省略 scope 自动落到当前项目论坛
	if _, rpcErr := h.callTool(13, "forum_post", map[string]any{"title": "项目纪要", "body": "省略 scope 自动归属默认项目"}); rpcErr != nil {
		t.Fatalf("forum_post(省略 scope) 失败: %+v", rpcErr)
	}
	fbRes, rpcErr := h.callTool(14, "forum_browse", map[string]any{})
	if rpcErr != nil {
		t.Fatalf("forum_browse({}) 失败: %+v", rpcErr)
	}
	rawFB, _ := json.Marshal(fbRes)
	if !strings.Contains(string(rawFB), "项目纪要") {
		t.Fatalf("forum_browse({}) 未读到默认项目论坛帖子: %s", rawFB)
	}

	// 7. 验证 nerv_swarm(title) 更新标题与 nerv_swarm(stop) 优雅急停
	titleRes, rpcErr := h.callTool(15, "nerv_swarm", map[string]any{"action": "title", "title": "新标题"})
	if rpcErr != nil || titleRes["title"] != "新标题" {
		t.Fatalf("nerv_swarm(title) 失败: res=%+v err=%+v", titleRes, rpcErr)
	}
	stopRes, rpcErr := h.callTool(16, "nerv_swarm", map[string]any{"action": "stop", "brief": "测试结束"})
	if rpcErr != nil || stopRes["status"] != "stopped" {
		t.Fatalf("nerv_swarm(stop) 失败: res=%+v err=%+v", stopRes, rpcErr)
	}
}

// TestMCPStdio_RemoteHubCredentialsAndConnectRPC 验证无 M4/M5 的远端 Hub 路径：
// 自动读取 ~/.nerv/credentials.json + Bearer 令牌探测远端 Hub -> ConnectRPC 建项目 + PromoteSession 绑定
// -> 全套工具走 ConnectRPC（board_post/board_read/swarm_ctl/room_ctl/forum_*/swarm_park 实时唤醒）。
func TestMCPStdio_RemoteHubCredentialsAndConnectRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bootToken := "nbt_stdio_remote_hub_test_token_123456"
	hubInst, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-aws-test",
		NodeID:         "hub-aws-test",
		OwnerID:        "owner_alice",
		BootstrapToken: bootToken,
		LocalTrustOnly: false,
		NoWeb:          true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hubInst.Close(context.Background())

	// 在临时 HOME 写入 ~/.nerv/credentials.json（模拟 nervctl auth login 后的远端 AWS Hub 凭据）
	fakeHome := t.TempDir()
	credDir := filepath.Join(fakeHome, ".nerv")
	if err := os.MkdirAll(credDir, 0o700); err != nil {
		t.Fatalf("创建 .nerv 目录失败: %v", err)
	}
	credRaw, _ := json.Marshal(storedCredFile{
		CurrentEndpoint: hubInst.ListenURL,
		Endpoints: map[string]storedCredRecord{
			strings.TrimRight(hubInst.ListenURL, "/"): {
				Endpoint:  hubInst.ListenURL,
				Token:     bootToken,
				Issuer:    "hub-aws-test",
				SubjectID: "human:alice",
				OwnerID:   "owner_alice",
			},
		},
	})
	if err := os.WriteFile(filepath.Join(credDir, "credentials.json"), credRaw, 0o600); err != nil {
		t.Fatalf("写入 credentials.json 失败: %v", err)
	}

	repoDir := initTestGitRepoForStdio(t, "aws-hub-project")
	var errBuf bytes.Buffer
	srv := NewMCPStdioServer(MCPStdioOptions{
		HomeDir:     fakeHome,
		WorkDir:     repoDir,
		NoAutostart: true, // 禁止回落本机自启，确保 100% 走 credentials.json 远端 Hub 路径！
		ParkTimeout: 3 * time.Second,
		ErrOut:      &errBuf,
	})
	h := startStdioHarness(t, ctx, srv)

	if r := h.call(1, "initialize", map[string]any{"protocolVersion": "2026-07-28"}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}

	// 1. 自动从 credentials.json 发现远端 Hub、建 Project 并经 PromoteSession 原地绑定 Coordinator
	startRes, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{"action": "start"})
	if rpcErr != nil {
		t.Fatalf("远端 Hub nerv_swarm(start) 失败: %+v (stderr=%s)", rpcErr, errBuf.String())
	}
	swarmID, _ := startRes["swarm_id"].(string)
	projectID, _ := startRes["project_id"].(string)
	openBoard, _ := startRes["open_board"].(string)
	if swarmID == "" || projectID == "" || !strings.HasPrefix(openBoard, hubInst.ListenURL+"/chat/") {
		t.Fatalf("远端 Hub 绑定返回值异常: %+v", startRes)
	}
	if len(h.notes) == 0 || h.notes[0].Method != "notifications/tools/list_changed" {
		t.Fatalf("未收到 notifications/tools/list_changed: %+v", h.notes)
	}

	// 2. 纯 ConnectRPC 执行 board_post / board_read / swarm_ctl(status) / room_ctl(create+list) / forum_post+browse
	if _, rpcErr := h.callTool(3, "board_post", map[string]any{"body": "远端 Hub 广播"}); rpcErr != nil {
		t.Fatalf("远端 Hub board_post 失败: %+v", rpcErr)
	}
	brRes, rpcErr := h.callTool(4, "board_read", map[string]any{"tail": 3})
	if rpcErr != nil {
		t.Fatalf("远端 Hub board_read 失败: %+v", rpcErr)
	}
	rawBR, _ := json.Marshal(brRes)
	if !strings.Contains(string(rawBR), "远端 Hub 广播") || !strings.Contains(string(rawBR), `"head":1`) {
		t.Fatalf("远端 Hub board_read 结果不符: %s", rawBR)
	}

	stRes, rpcErr := h.callTool(5, "swarm_ctl", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("远端 Hub swarm_ctl(status) 失败: %+v", rpcErr)
	}
	rawSt, _ := json.Marshal(stRes)
	if !strings.Contains(string(rawSt), `"head":1`) || !strings.Contains(string(rawSt), `"project_id":"`+projectID+`"`) {
		t.Fatalf("远端 Hub swarm_ctl(status) 结果不符: %s", rawSt)
	}

	if _, rpcErr := h.callTool(6, "room_ctl", map[string]any{
		"action":       "create",
		"room_id":      "rm-hub-1",
		"rhythm":       "free_floor",
		"topic":        "远端评审",
		"participants": []string{"agent_reviewer"},
	}); rpcErr != nil {
		t.Fatalf("远端 Hub room_ctl(create) 失败: %+v", rpcErr)
	}
	rmList, rpcErr := h.callTool(7, "room_ctl", map[string]any{"action": "list"})
	if rpcErr != nil {
		t.Fatalf("远端 Hub room_ctl(list) 失败: %+v", rpcErr)
	}
	rawRM, _ := json.Marshal(rmList)
	if !strings.Contains(string(rawRM), "rm-hub-1") {
		t.Fatalf("远端 Hub room_ctl(list) 未列出新建会议室: %s", rawRM)
	}

	// 3. 验证 swarm_park 实时被远端成员的 @coordinator 帖子唤醒
	// 先推进读游标到 #1，避免预检立刻返回旧消息
	if _, rpcErr := h.callTool(8, "board_read", map[string]any{}); rpcErr != nil {
		t.Fatalf("推进游标失败: %+v", rpcErr)
	}
	// 延迟 100ms 由另一主体向主板发送带 @coordinator 的消息
	go func() {
		time.Sleep(100 * time.Millisecond)
		collabCli := nervv1connect.NewCollabServiceClient(
			srv.clients.httpClient,
			hubInst.ListenURL,
			connect.WithInterceptors(stdioHeaderInterceptor{
				issuer:  "hub-aws-test",
				subject: "worker_remote_1",
				owner:   "owner_alice",
				token:   bootToken,
			}),
		)
		_, _ = collabCli.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-aws-test",
				SubjectId:   "worker_remote_1",
				TargetScope: "hub-aws-test/swarm/" + swarmID,
				OpId:        "op-worker-wake-1",
			},
			ScopeRef:         "board://hub-aws-test/" + swarmID + "/1",
			Channel:          "main",
			Intent:           nervv1.IntentKind_INTENT_KIND_DONE,
			Body:             "@coordinator [done] 远端任务完成",
			ExplicitMentions: []string{"coordinator"},
		}))
	}()

	parkRes, rpcErr := h.callTool(9, "swarm_park", map[string]any{"mentions_only": true})
	if rpcErr != nil {
		t.Fatalf("远端 Hub swarm_park 失败: %+v", rpcErr)
	}
	rawPark, _ := json.Marshal(parkRes)
	if parkRes["status"] != "woken" || !strings.Contains(string(rawPark), "远端任务完成") {
		t.Fatalf("swarm_park 应被远端 @coordinator 实时唤醒，实际: %s", rawPark)
	}
}

// TestMCPStdio_AutoLaunchFallbackWhenNoDaemonRunning 验证：
// 未登录远端 Hub 且本机无运行中 nervd 时，首次 nerv_swarm(start) 自动触发后台静默拉起并等待就绪完成绑定。
func TestMCPStdio_AutoLaunchFallbackWhenNoDaemonRunning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 使用短路径 UDS（/tmp 下 < 100 字节）避免 Linux sun_path 长度限制。
	shortDir, err := os.MkdirTemp("", "nmcp-")
	if err != nil {
		t.Fatalf("创建短临时目录失败: %v", err)
	}
	defer os.RemoveAll(shortDir)
	sockPath := filepath.Join(shortDir, "nervd.sock")

	var launchedNode *NodeInstance
	launchCount := 0
	launcher := func(lCtx context.Context, _ string, sp, _ string, _ string) error {
		launchCount++
		inst, sErr := StartStandalone(lCtx, CommonFlags{
			DataDir:        filepath.Join(shortDir, "data"),
			ListenAddr:     "127.0.0.1:0",
			MCPListenAddr:  "127.0.0.1:0",
			NATSAddr:       "127.0.0.1:0",
			UDSPath:        sp,
			AuthorityID:    "hub-autolaunch",
			NodeID:         "node-autolaunch",
			OwnerID:        "owner_local",
			LocalTrustOnly: true,
			NoWeb:          true,
		}, nil)
		if sErr != nil {
			return sErr
		}
		launchedNode = inst
		return nil
	}
	defer func() {
		if launchedNode != nil {
			_ = launchedNode.Close(context.Background())
		}
	}()

	repoDir := initTestGitRepoForStdio(t, "autolaunch-repo")
	var errBuf bytes.Buffer
	srv := NewMCPStdioServer(MCPStdioOptions{
		Endpoint:    "unix://" + sockPath,
		HomeDir:     shortDir,
		WorkDir:     repoDir,
		WaitTimeout: 5 * time.Second,
		Launcher:    launcher,
		ErrOut:      &errBuf,
	})
	h := startStdioHarness(t, ctx, srv)

	if r := h.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}
	startRes, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{"action": "start"})
	if rpcErr != nil {
		t.Fatalf("自动拉起并绑定失败: %+v (stderr=%s)", rpcErr, errBuf.String())
	}
	if launchCount != 1 {
		t.Fatalf("期望精确触发 1 次后台自动拉起，实际 %d 次", launchCount)
	}
	if startRes["swarm_id"] == "" || startRes["project_id"] == "" || startRes["agent_id"] == "" {
		t.Fatalf("自动拉起绑定返回值不完整: %+v", startRes)
	}
	if _, rpcErr := h.callTool(3, "board_post", map[string]any{"body": "自启后首帖"}); rpcErr != nil {
		t.Fatalf("自启后 board_post 失败: %+v", rpcErr)
	}
	readRes, rpcErr := h.callTool(4, "board_read", map[string]any{"tail": 5})
	if rpcErr != nil {
		t.Fatalf("自启后 board_read 失败: %+v", rpcErr)
	}
	rawRead, _ := json.Marshal(readRes)
	if !strings.Contains(string(rawRead), "自启后首帖") {
		t.Fatalf("自启后 board_read 未读到首帖: %s", rawRead)
	}
}

// TestMCPStdio_WorktreePassThroughAndStatusSummary 验证经 mcp-stdio + mcp_hub_bridge 完整透传：
// swarm_ctl(add, workspace="worktree") -> app.WithWorkspaceMode -> 真实创建 Git worktree
// -> swarm_ctl(status) 回包显式标出 workspace_mode/worktree_branch 与 head 游标。
func TestMCPStdio_WorktreePassThroughAndStatusSummary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})); err != nil {
		t.Fatalf("注册 sdk fake driver 失败: %v", err)
	}

	repoDir := initTestGitRepoForStdio(t, "wt-stdio-repo")
	nodeInst, err := StartStandalone(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "hub-wt-stdio",
		NodeID:         "node-wt-stdio",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
		NoWeb:          true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer nodeInst.Close(context.Background())

	var errBuf bytes.Buffer
	srv := NewMCPStdioServer(MCPStdioOptions{
		DirectNode: nodeInst,
		WorkDir:    repoDir,
		ErrOut:     &errBuf,
	})
	h := startStdioHarness(t, ctx, srv)

	if r := h.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}
	// 直接调用 nerv_swarm(action="add", workspace="worktree")：自动先 start 绑定并解锁工具，再派发独立 worktree Worker！
	addRes, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{
		"action":    "add",
		"name":      "wt-coder",
		"role":      "worker",
		"harness":   "sdk",
		"workspace": "worktree",
		"brief":     "在独立 worktree 中完成修改",
	})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(add, workspace=worktree) 失败: %+v (stderr=%s)", rpcErr, errBuf.String())
	}
	if addRes["agent_id"] == "" {
		t.Fatalf("nerv_swarm(add) 缺少 agent_id: %+v", addRes)
	}
	gotListChanged := false
	for _, n := range h.notes {
		if n.Method == "notifications/tools/list_changed" {
			gotListChanged = true
		}
	}
	if !gotListChanged {
		t.Fatalf("首次 nerv_swarm(add) 自动自举必须发出 notifications/tools/list_changed")
	}

	stRes, rpcErr := h.callTool(3, "swarm_ctl", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("swarm_ctl(status) 失败: %+v", rpcErr)
	}
	rawSt, _ := json.Marshal(stRes)
	if !strings.Contains(string(rawSt), `"workspace_mode":"worktree"`) || !strings.Contains(string(rawSt), `"worktree_branch":"nerv/`) {
		t.Fatalf("swarm_ctl(status) 未展示真实创建的 worktree 信息: %s", rawSt)
	}
}
