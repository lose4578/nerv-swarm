package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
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

	// 7. 验证外部 Coordinator BaselineRev 对齐 skills.BaselineRev，以及 nerv_swarm(title) 持久化更新与 nerv_swarm(stop) 优雅急停
	snapBeforeTitle, err := nodeInst.backend.GetSwarmSnapshot(ctx, &nervv1.GetSwarmSnapshotRequest{SwarmId: swarmID})
	if err != nil {
		t.Fatalf("GetSwarmSnapshot 失败: %v", err)
	}
	foundCoord := false
	for _, ag := range snapBeforeTitle.GetAgents() {
		if ag.GetAgentId() == agentID {
			foundCoord = true
			if ag.GetBaselineRev() != skills.BaselineRev {
				t.Fatalf("外部 Coordinator BaselineRev=%d 未对齐 skills.BaselineRev=%d", ag.GetBaselineRev(), skills.BaselineRev)
			}
		}
	}
	if !foundCoord {
		t.Fatalf("GetSwarmSnapshot 未找到外部 Coordinator %s", agentID)
	}
	titleRes, rpcErr := h.callTool(15, "nerv_swarm", map[string]any{"action": "title", "title": "新标题"})
	if rpcErr != nil || titleRes["title"] != "新标题" || titleRes["persisted"] != true {
		t.Fatalf("nerv_swarm(title) 失败: res=%+v err=%+v", titleRes, rpcErr)
	}
	snapAfterTitle, err := nodeInst.backend.GetSwarmSnapshot(ctx, &nervv1.GetSwarmSnapshotRequest{SwarmId: swarmID})
	if err != nil || snapAfterTitle.GetSwarm().GetBrief().GetTitle() != "新标题" {
		t.Fatalf("nerv_swarm(title) 未真实持久化至 Swarm.Brief: snap=%+v err=%v", snapAfterTitle.GetSwarm().GetBrief(), err)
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

// validateCodexStatuslineUITree 严格按 Codex 0.180.0 statusline.d.ts 与 ui-extensions-versioning.json (v1)
// 校验声明式 UI 树的结构、原语、属性、枚举值、链接规范与硬上限（<=64KiB JSON、<=256 节点、<=16 深度、<=16KiB 文本）。
func validateCodexStatuslineUITree(t *testing.T, rawJSON string) map[string]any {
	t.Helper()
	if len(rawJSON) == 0 || len(rawJSON) > 64*1024 {
		t.Fatalf("statusline UI 树字节大小超限或为空: %dB", len(rawJSON))
	}
	var root any
	if err := json.Unmarshal([]byte(rawJSON), &root); err != nil {
		t.Fatalf("statusline UI 树不是合法 JSON: %v raw=%s", err, rawJSON)
	}
	validIcons := map[string]bool{
		"check": true, "x": true, "error": true, "warning": true, "info": true, "clock": true,
		"circle": true, "empty-circle": true, "circle-dashed": true,
		"arrow-up": true, "arrow-down": true, "arrow-left": true, "arrow-right": true,
		"timer": true, "branch": true, "code": true,
	}
	validBadgeColors := map[string]bool{
		"secondary": true, "info": true, "success": true, "warning": true, "danger": true,
	}
	validElements := map[string]bool{
		"text": true, "link": true, "row": true, "list": true, "list-item": true,
		"spacer": true, "icon": true, "badge": true, "box": true, "col": true,
		"bold": true, "italic": true, "underline": true, "code": true,
	}

	nodeCount := 0
	textBytes := 0
	var walk func(node any, depth int)
	walk = func(node any, depth int) {
		if node == nil {
			return
		}
		if depth > 16 {
			t.Fatalf("statusline UI 树深度 %d 超过 16 上限", depth)
		}
		nodeCount++
		if nodeCount > 256 {
			t.Fatalf("statusline UI 树节点数超过 256 上限")
		}
		switch v := node.(type) {
		case string:
			textBytes += len(v)
			if textBytes > 16*1024 {
				t.Fatalf("statusline UI 树文本字节数 %d 超过 16KiB 上限", textBytes)
			}
			return
		case map[string]any:
			typ, _ := v["type"].(string)
			if !validElements[typ] {
				t.Fatalf("statusline UI 树包含非法元素类型: %q", typ)
			}
			props, _ := v["props"].(map[string]any)
			switch typ {
			case "col":
				if props == nil {
					t.Fatalf("col 缺少 props.gap: %+v", v)
				}
				if gap, ok := props["gap"].(float64); !ok || gap < 0 {
					t.Fatalf("col.props.gap 非法: %+v", props)
				}
			case "row":
				if props == nil {
					t.Fatalf("row 缺少 props.gap: %+v", v)
				}
				if gap, ok := props["gap"].(float64); !ok || gap < 0 {
					t.Fatalf("row.props.gap 非法: %+v", props)
				}
				if wrap, ok := props["wrap"].(string); ok && wrap != "wrap" && wrap != "nowrap" {
					t.Fatalf("row.props.wrap 非法: %q", wrap)
				}
			case "icon":
				name, _ := props["name"].(string)
				if !validIcons[name] {
					t.Fatalf("icon.props.name 非法: %q", name)
				}
				return
			case "spacer":
				return
			case "badge":
				if props != nil {
					if c, ok := props["color"].(string); ok && !validBadgeColors[c] {
						t.Fatalf("badge.props.color 非法: %q", c)
					}
				}
				children, ok := v["children"].([]any)
				if !ok || len(children) == 0 || len(children) > 2 {
					t.Fatalf("badge.children 必须为 1~2 项元组，实际: %+v", v["children"])
				}
				strCnt, iconCnt := 0, 0
				for _, ch := range children {
					switch c := ch.(type) {
					case string:
						strCnt++
					case map[string]any:
						if c["type"] != "icon" {
							t.Fatalf("badge.children 非字符串项必须是 icon，实际: %+v", c)
						}
						iconCnt++
					default:
						t.Fatalf("badge.children 包含非法类型: %T", ch)
					}
					walk(ch, depth+1)
				}
				if strCnt > 1 || iconCnt > 1 {
					t.Fatalf("badge.children 违反 [string]|[icon]|[icon,string]|[string,icon] 约束: str=%d icon=%d", strCnt, iconCnt)
				}
				return
			case "link":
				href, _ := props["href"].(string)
				u, err := url.Parse(href)
				if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
					t.Fatalf("link.props.href 必须为绝对 HTTP(S) URL，实际: %q", href)
				}
			}
			children, ok := v["children"].([]any)
			if !ok {
				t.Fatalf("元素 %q 缺少 children 数组: %+v", typ, v)
			}
			for _, ch := range children {
				walk(ch, depth+1)
			}
		default:
			t.Fatalf("statusline UI 树节点类型非法: %T", node)
		}
	}

	walk(root, 0)
	rootMap, ok := root.(map[string]any)
	if !ok {
		t.Fatalf("statusline 根节点应为对象，实际 %T", root)
	}
	return rootMap
}

func readStatuslineUITree(t *testing.T, h *stdioTestHarness, id int, meta map[string]any) (string, map[string]any) {
	t.Helper()
	params := map[string]any{"uri": statuslineResourceURI}
	if meta != nil {
		params["_meta"] = meta
	}
	resp := h.call(id, "resources/read", params)
	if resp.Error != nil {
		t.Fatalf("resources/read(%s) 失败: %+v", statuslineResourceURI, resp.Error)
	}
	raw, _ := json.Marshal(resp.Result)
	var out struct {
		Contents []struct {
			URI      string `json:"uri"`
			MimeType string `json:"mimeType"`
			Text     string `json:"text"`
		} `json:"contents"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("解码 resources/read 结果失败: %v raw=%s", err, raw)
	}
	if len(out.Contents) != 1 {
		t.Fatalf("resources/read 必须返回恰好 1 个资源内容，实际 %d: %s", len(out.Contents), raw)
	}
	c := out.Contents[0]
	if c.URI != statuslineResourceURI || c.MimeType != "application/json" {
		t.Fatalf("resources/read 元数据不符: uri=%q mimeType=%q", c.URI, c.MimeType)
	}
	return c.Text, validateCodexStatuslineUITree(t, c.Text)
}

// TestMCPStdio_CodexStatuslineLifecycleAndSchema 验证 Codex 0.180.0 tui_extensions_statusline 协议全链路：
// 1. initialize 宣告 resources: {}；
// 2. tools/list 在 nerv_swarm 上宣告 title 与 _meta["openai/ui"].entrypoints(type=statusline, resourceUri=ui://nerv/statusline)；
// 3. resources/list 暴露 ui://nerv/statusline，非法 URI 被 -32602 拒绝；
// 4. 未启群占位状态行、启群后多行状态（标题/活跃数/待审数/阻塞数/Web Console link/面板快捷键/Codex 线程上下文）；
// 5. 守护进程未启与慢速挂起端点下严格 <500ms 快速返回占位状态行，且绝不触发后台拉起 standalone。
func TestMCPStdio_CodexStatuslineLifecycleAndSchema(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Setenv("HERDR_ENV", "1")
	t.Setenv("HC_TERMINAL_ID", "")
	t.Setenv("TMUX", "")

	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})); err != nil {
		t.Fatalf("注册 sdk fake driver 失败: %v", err)
	}
	repoDir := initTestGitRepoForStdio(t, "codex-statusline-repo")
	nodeInst, err := StartStandalone(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "hub-codex-sl",
		NodeID:         "node-codex-sl",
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

	// 1. initialize 必须同时宣告 tools.listChanged=true 与 resources: {}
	initResp := h.call(1, "initialize", map[string]any{"protocolVersion": "2025-06-18"})
	if initResp.Error != nil {
		t.Fatalf("initialize 失败: %+v", initResp.Error)
	}
	rawInit, _ := json.Marshal(initResp.Result)
	if !strings.Contains(string(rawInit), `"resources":{}`) {
		t.Fatalf("initialize 必须宣告 capabilities.resources: {}，实际: %s", rawInit)
	}

	// 2. tools/list 必须在 nerv_swarm 上声明 openai/ui statusline entrypoint
	tlResp := h.call(2, "tools/list", nil)
	if tlResp.Error != nil {
		t.Fatalf("tools/list 失败: %+v", tlResp.Error)
	}
	rawTL, _ := json.Marshal(tlResp.Result)
	var tlWrap struct {
		Tools []struct {
			Name  string         `json:"name"`
			Title string         `json:"title"`
			Meta  map[string]any `json:"_meta"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(rawTL, &tlWrap); err != nil {
		t.Fatalf("解码 tools/list 失败: %v", err)
	}
	foundEntrypoint := false
	for _, tl := range tlWrap.Tools {
		if tl.Name != "nerv_swarm" {
			continue
		}
		if tl.Title != statuslineToolTitle {
			t.Fatalf("nerv_swarm.title 不符: got=%q want=%q", tl.Title, statuslineToolTitle)
		}
		rawMeta, _ := json.Marshal(tl.Meta)
		if !strings.Contains(string(rawMeta), `"openai/ui"`) ||
			!strings.Contains(string(rawMeta), `"type":"statusline"`) ||
			!strings.Contains(string(rawMeta), `"resourceUri":"ui://nerv/statusline"`) {
			t.Fatalf("nerv_swarm._meta 未正确声明 Codex statusline entrypoint: %s", rawMeta)
		}
		foundEntrypoint = true
	}
	if !foundEntrypoint {
		t.Fatalf("tools/list 未找到 nerv_swarm 工具: %s", rawTL)
	}

	// 3. resources/list 必须暴露 ui://nerv/statusline，未知 URI 必须报 -32602
	rlResp := h.call(3, "resources/list", nil)
	if rlResp.Error != nil {
		t.Fatalf("resources/list 失败: %+v", rlResp.Error)
	}
	rawRL, _ := json.Marshal(rlResp.Result)
	if !strings.Contains(string(rawRL), `"uri":"ui://nerv/statusline"`) || !strings.Contains(string(rawRL), `"mimeType":"application/json"`) {
		t.Fatalf("resources/list 缺少 ui://nerv/statusline: %s", rawRL)
	}
	badRead := h.call(4, "resources/read", map[string]any{"uri": "ui://nerv/nonexistent"})
	if badRead.Error == nil || badRead.Error.Code != -32602 {
		t.Fatalf("未知资源 URI 应返回 -32602，实际: %+v", badRead.Error)
	}

	// 4. 启群前（控制面在线但尚无活跃 Swarm）：返回多行待命占位状态树
	idleText, idleTree := readStatuslineUITree(t, h, 5, nil)
	if idleTree["type"] != "col" {
		t.Fatalf("未启群 statusline 根应为 col 多行容器，实际: %+v", idleTree)
	}
	if !strings.Contains(idleText, "NERV 待命") || !strings.Contains(idleText, "暂无活跃 Swarm") || !strings.Contains(idleText, "prefix+alt+n") {
		t.Fatalf("未启群待命 statusline 内容不完整: %s", idleText)
	}

	// 5. 启群并派发 1 个 Worker 后：返回完整活跃状态（标题、活跃数、待审数、阻塞数、Web Console link、面板快捷键、Codex 模型上下文）
	startRes, rpcErr := h.callTool(6, "nerv_swarm", map[string]any{
		"action": "start",
		"title":  "Codex 状态栏验证群",
	})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(start) 失败: %+v", rpcErr)
	}
	openBoard, _ := startRes["open_board"].(string)
	if _, rpcErr := h.callTool(7, "nerv_swarm", map[string]any{
		"action":  "add",
		"name":    "sl-worker",
		"role":    "worker",
		"harness": "sdk",
		"brief":   "statusline 测试执行者",
	}); rpcErr != nil {
		t.Fatalf("nerv_swarm(add) 失败: %+v", rpcErr)
	}

	codexMeta := map[string]any{
		"com.openai/codex-statusline-state": map[string]any{
			"app": map[string]any{
				"cli_version":           "0.180.0",
				"ui_extensions_version": 1,
				"display_mode":          "standard",
			},
			"thread": map[string]any{
				"id":   "thr_test_1",
				"name": "statusline-check",
				"agent": map[string]any{
					"state": "working",
				},
				"model": map[string]any{
					"display_name": "gpt-5.4",
					"provider":     "openai",
				},
				"workspace": map[string]any{
					"cwd": repoDir,
				},
			},
		},
	}
	activeText, activeTree := readStatuslineUITree(t, h, 8, codexMeta)
	if activeTree["type"] != "col" {
		t.Fatalf("启群后 statusline 根应为 col 多行容器，实际: %+v", activeTree)
	}
	rows, _ := activeTree["children"].([]any)
	if len(rows) < 2 {
		t.Fatalf("启群后 statusline 应包含至少 2 行 row，实际: %d (%s)", len(rows), activeText)
	}
	for _, wantSub := range []string{
		"Codex 状态栏验证群",
		"活跃 2",
		"待审 0",
		"阻塞 0",
		`"type":"link"`,
		openBoard,
		"prefix+alt+n",
		"gpt-5.4 · working",
	} {
		if !strings.Contains(activeText, wantSub) {
			t.Fatalf("活跃 statusline 缺少关键片段 %q: %s", wantSub, activeText)
		}
	}

	// 5b. 解锁后再次调用 tools/list，nerv_swarm 必须依然保留 Codex statusline entrypoint（防重启/解锁丢失选择）
	tlAfterResp := h.call(9, "tools/list", nil)
	if tlAfterResp.Error != nil {
		t.Fatalf("解锁后 tools/list 失败: %+v", tlAfterResp.Error)
	}
	rawTLAfter, _ := json.Marshal(tlAfterResp.Result)
	if !strings.Contains(string(rawTLAfter), `"resourceUri":"ui://nerv/statusline"`) || !strings.Contains(string(rawTLAfter), `"title":"NERV Swarm"`) {
		t.Fatalf("解锁后 tools/list 丢失 nerv_swarm statusline entrypoint: %s", rawTLAfter)
	}

	// 5c. 另一未绑定的独立 stdio 会话经 Endpoint 被动只读探测时，应自动展示已运行控制面的活跃 Swarm 且绝不触发 autostart
	var passiveLaunches atomic.Int32
	srvPassive := NewMCPStdioServer(MCPStdioOptions{
		Endpoint: nodeInst.ListenURL,
		HomeDir:  t.TempDir(),
		Launcher: func(context.Context, string, string, string, string) error {
			passiveLaunches.Add(1)
			return nil
		},
		ErrOut: io.Discard,
	})
	hPassive := startStdioHarness(t, ctx, srvPassive)
	passiveText, _ := readStatuslineUITree(t, hPassive, 1, nil)
	if passiveLaunches.Load() != 0 {
		t.Fatalf("被动读取运行中控制面 statusline 严禁触发 autostart，实际 %d", passiveLaunches.Load())
	}
	for _, wantSub := range []string{"Codex 状态栏验证群", "活跃 2", `"type":"link"`, openBoard} {
		if !strings.Contains(passiveText, wantSub) {
			t.Fatalf("被动探测活跃 Swarm statusline 缺少片段 %q: %s", wantSub, passiveText)
		}
	}

	// 6. 校验存在待审批卡与阻塞成员时的告警徽章渲染（含严格 schema 校验）
	warnTree := buildCodexStatuslineUITree(statuslineSnapshot{
		Connected:      true,
		HasActiveSwarm: true,
		Bound:          true,
		SwarmID:        "sw_warn",
		SwarmTitle:     "告警群",
		ActiveAgents:   3,
		WorkingAgents:  1,
		BlockedAgents:  1,
		PendingCards:   2,
		ConsoleURL:     "http://127.0.0.1:7420/chat/sw_warn",
	}, nil, detectTerminalHostHints())
	warnRaw, err := json.Marshal(warnTree)
	if err != nil {
		t.Fatalf("序列化告警 UI 树失败: %v", err)
	}
	validateCodexStatuslineUITree(t, string(warnRaw))
	for _, wantSub := range []string{`"color":"warning"`, `"color":"danger"`, "待审 2", "阻塞 1", "活跃 3·运行 1"} {
		if !strings.Contains(string(warnRaw), wantSub) {
			t.Fatalf("告警 statusline 缺少预期片段 %q: %s", wantSub, warnRaw)
		}
	}

	// 7. 验证聚合函数不会对同时 BLOCKED 且挂待审卡的同一 Agent 重复计数
	total, active, working, blocked, pending := aggregateSwarmStatuslineCounts(
		[]*nervv1.Agent{
			{AgentId: "ag_1", InstanceId: "inst_1", RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_BLOCKED},
			{AgentId: "ag_2", InstanceId: "inst_2", RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WORKING},
			{AgentId: "ag_3", InstanceId: "inst_3", RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_DEAD},
		},
		[]*nervv1.InboxItem{
			{Card: &nervv1.PendingConfirmationCard{
				CardId:     "card_1",
				State:      nervv1.CardState_CARD_STATE_OPEN,
				RequestKey: &nervv1.RequestKey{InstanceId: "inst_1"},
			}},
			{Card: &nervv1.PendingConfirmationCard{
				CardId:     "card_other_swarm",
				State:      nervv1.CardState_CARD_STATE_OPEN,
				RequestKey: &nervv1.RequestKey{InstanceId: "inst_other"},
			}},
			{Card: &nervv1.PendingConfirmationCard{
				CardId: "card_applied",
				State:  nervv1.CardState_CARD_STATE_APPLIED,
			}},
		},
	)
	if total != 3 || active != 2 || working != 1 || blocked != 1 || pending != 1 {
		t.Fatalf("聚合计数不符: total=%d active=%d working=%d blocked=%d pending=%d", total, active, working, blocked, pending)
	}
}

// TestMCPStdio_CodexStatuslineNoDaemonAndTimeoutGuard 验证：
// 1. 守护进程未启（端口拒连）时快速返回占位状态行，严格 <500ms 且绝不触发后台拉起 standalone；
// 2. 控制面挂起无响应时受 statuslineProbeTimeout 保护，严格 <500ms 返回占位状态行且绝不触发自动拉起。
func TestMCPStdio_CodexStatuslineNoDaemonAndTimeoutGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	t.Setenv("HERDR_ENV", "")
	t.Setenv("HC_TERMINAL_ID", "")
	t.Setenv("TMUX", "")

	// 子用例 1：已关闭的本机端口，验证极速占位返回 + 零 autostart
	t.Run("unreachable_no_autostart", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("分配临时端口失败: %v", err)
		}
		closedAddr := ln.Addr().String()
		_ = ln.Close()

		var launches atomic.Int32
		srv := NewMCPStdioServer(MCPStdioOptions{
			Endpoint: "http://" + closedAddr,
			HomeDir:  t.TempDir(),
			Launcher: func(context.Context, string, string, string, string) error {
				launches.Add(1)
				return nil
			},
			ErrOut: io.Discard,
		})
		h := startStdioHarness(t, ctx, srv)
		start := time.Now()
		text, _ := readStatuslineUITree(t, h, 1, nil)
		elapsed := time.Since(start)

		if launches.Load() != 0 {
			t.Fatalf("resources/read 严禁触发后台拉起 standalone，实际触发 %d 次", launches.Load())
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("未启守护进程时 resources/read 耗时 %v 超过 500ms 上限", elapsed)
		}
		if !strings.Contains(text, "NERV 未启群") || !strings.Contains(text, "守护进程未运行") {
			t.Fatalf("未启守护进程占位状态行内容不符: %s", text)
		}
	})

	// 子用例 2：挂起慢速端点，验证 300ms 探测超时护栏确保总耗时 <500ms 且零 autostart
	t.Run("slow_endpoint_timeout_guard", func(t *testing.T) {
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			w.WriteHeader(http.StatusGatewayTimeout)
		}))
		defer slowSrv.Close()

		var launches atomic.Int32
		srv := NewMCPStdioServer(MCPStdioOptions{
			Endpoint: slowSrv.URL,
			HomeDir:  t.TempDir(),
			Launcher: func(context.Context, string, string, string, string) error {
				launches.Add(1)
				return nil
			},
			ErrOut: io.Discard,
		})
		h := startStdioHarness(t, ctx, srv)
		start := time.Now()
		text, _ := readStatuslineUITree(t, h, 1, nil)
		elapsed := time.Since(start)

		if launches.Load() != 0 {
			t.Fatalf("慢速端点下 resources/read 严禁触发后台拉起 standalone，实际触发 %d 次", launches.Load())
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("慢速端点下 resources/read 耗时 %v 超过 500ms 硬上限", elapsed)
		}
		if !strings.Contains(text, "NERV 未启群") {
			t.Fatalf("超时降级占位状态行内容不符: %s", text)
		}
	})
}

// TestMCPStdio_OpenBoardTUIHostAwarePriority 验证宿主感知 open_board_tui 提示：
// 1. 严格遵循 HERDR_ENV=1 > TMUX > HC_TERMINAL_ID > plain 优先级（herdr-core 嵌套 tmux 优先识别内层 tmux）；
// 2. nerv_swarm(start / attach / status[未绑与已绑]) 均保留原 open_board（Web Console URL）并补充准确的 open_board_tui 字段；
// 3. Codex statusline 同步体现当前终端宿主对应的面板快捷键提示。
func TestMCPStdio_OpenBoardTUIHostAwarePriority(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 先验证纯环境优先级链（含三者共存与 hc 嵌套 tmux 时的严格优先级）
	priorityCases := []struct {
		name     string
		herdr    string
		hc       string
		tmux     string
		wantHost string
		wantTUI  string
		wantCode string
	}{
		{
			name:     "herdr_wins_over_tmux_and_hc",
			herdr:    "1",
			hc:       "t1m",
			tmux:     "/tmp/tmux-1000/default,123,0",
			wantHost: "herdr",
			wantTUI:  "在 herdr 内按 prefix+alt+n 弹窗或运行 nervctl board --split",
			wantCode: "prefix+alt+n",
		},
		{
			name:     "tmux_wins_over_hc_when_nested",
			herdr:    "",
			hc:       "t1m",
			tmux:     "/tmp/tmux-1000/default,123,0",
			wantHost: "tmux",
			wantTUI:  "在 tmux 内按 Alt+N / prefix+N 弹窗或运行 nervctl board --popup",
			wantCode: "Alt+N / prefix+N",
		},
		{
			name:     "hc_when_no_herdr_or_tmux",
			herdr:    "0",
			hc:       "t1m",
			tmux:     "",
			wantHost: "hc",
			wantTUI:  "运行 nervctl board（或 nervctl board --bg）",
			wantCode: "nervctl board (--bg)",
		},
		{
			name:     "plain_fallback",
			herdr:    "",
			hc:       "",
			tmux:     "",
			wantHost: "plain",
			wantTUI:  "运行 nervctl board 打开交互终端看板",
			wantCode: "nervctl board",
		},
	}

	for _, tc := range priorityCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HERDR_ENV", tc.herdr)
			t.Setenv("HC_TERMINAL_ID", tc.hc)
			t.Setenv("TMUX", tc.tmux)
			got := detectTerminalHostHints()
			if got.Host != tc.wantHost || got.OpenBoardTUI != tc.wantTUI || !strings.Contains(got.StatuslineAction, tc.wantCode) {
				t.Fatalf("detectTerminalHostHints 不符: got=%+v wantHost=%q wantTUI=%q wantCode~=%q", got, tc.wantHost, tc.wantTUI, tc.wantCode)
			}
		})
	}

	// 端到端验证 nerv_swarm(status 未绑 / start / status 已绑 / attach) 保留 open_board 并返回 open_board_tui
	repoDir := initTestGitRepoForStdio(t, "host-aware-board-repo")
	nodeInst, err := StartStandalone(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "hub-host-hints",
		NodeID:         "node-host-hints",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
		NoWeb:          true,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer nodeInst.Close(context.Background())

	srv := NewMCPStdioServer(MCPStdioOptions{
		DirectNode: nodeInst,
		WorkDir:    repoDir,
		ErrOut:     io.Discard,
	})
	h := startStdioHarness(t, ctx, srv)
	if r := h.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}

	// 1. 未绑状态下 nerv_swarm(status) 在 herdr 环境下返回 herdr 提示
	t.Setenv("HERDR_ENV", "1")
	t.Setenv("HC_TERMINAL_ID", "t1m")
	t.Setenv("TMUX", "/tmp/tmux-1")
	stUnbound, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("未绑 nerv_swarm(status) 失败: %+v", rpcErr)
	}
	wantHerdr := "在 herdr 内按 prefix+alt+n 弹窗或运行 nervctl board --split"
	if stUnbound["open_board_tui"] != wantHerdr {
		t.Fatalf("未绑 status open_board_tui 不符: got=%v want=%q", stUnbound["open_board_tui"], wantHerdr)
	}

	// 2. nerv_swarm(start) 在 tmux 环境下保留 Web Console open_board 并返回 tmux 提示
	t.Setenv("HERDR_ENV", "")
	t.Setenv("HC_TERMINAL_ID", "")
	t.Setenv("TMUX", "/tmp/tmux-1")
	startRes, rpcErr := h.callTool(3, "nerv_swarm", map[string]any{
		"action": "start",
		"title":  "宿主感知看板群",
	})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(start) 失败: %+v", rpcErr)
	}
	swarmID, _ := startRes["swarm_id"].(string)
	openBoard, _ := startRes["open_board"].(string)
	wantTmux := "在 tmux 内按 Alt+N / prefix+N 弹窗或运行 nervctl board --popup"
	if !strings.Contains(openBoard, "/chat/"+swarmID) {
		t.Fatalf("nerv_swarm(start) 必须保留 Web Console open_board，实际: %q", openBoard)
	}
	if startRes["open_board_tui"] != wantTmux {
		t.Fatalf("start open_board_tui 不符: got=%v want=%q", startRes["open_board_tui"], wantTmux)
	}

	// 3. 已绑状态下 nerv_swarm(status)：hc 内嵌套 tmux 优先返回 tmux；纯 hc 环境（无 TMUX）返回 hc 提示
	t.Setenv("HERDR_ENV", "")
	t.Setenv("HC_TERMINAL_ID", "t9k")
	t.Setenv("TMUX", "/tmp/tmux-1")
	stNestedTmux, rpcErr := h.callTool(4, "nerv_swarm", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("已绑 nerv_swarm(status) 嵌套 tmux 失败: %+v", rpcErr)
	}
	if stNestedTmux["open_board"] != openBoard || stNestedTmux["open_board_tui"] != wantTmux {
		t.Fatalf("hc 嵌套 tmux 时 open_board/open_board_tui 不符: got=(%v, %v) want=(%q, %q)", stNestedTmux["open_board"], stNestedTmux["open_board_tui"], openBoard, wantTmux)
	}

	t.Setenv("TMUX", "")
	stBoundHC, rpcErr := h.callTool(5, "nerv_swarm", map[string]any{"action": "status"})
	if rpcErr != nil {
		t.Fatalf("已绑 nerv_swarm(status) 纯 hc 失败: %+v", rpcErr)
	}
	wantHC := "运行 nervctl board（或 nervctl board --bg）"
	if stBoundHC["open_board"] != openBoard || stBoundHC["open_board_tui"] != wantHC {
		t.Fatalf("纯 hc 时 open_board/open_board_tui 不符: got=(%v, %v) want=(%q, %q)", stBoundHC["open_board"], stBoundHC["open_board_tui"], openBoard, wantHC)
	}

	// 4. 新建第二会话经 nerv_swarm(attach) 附着既有 Swarm，验证 open_board + open_board_tui
	t.Setenv("HERDR_ENV", "1")
	srv2 := NewMCPStdioServer(MCPStdioOptions{
		DirectNode: nodeInst,
		WorkDir:    repoDir,
		ErrOut:     io.Discard,
	})
	h2 := startStdioHarness(t, ctx, srv2)
	if r := h2.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("srv2 initialize 失败: %+v", r.Error)
	}
	attachRes, rpcErr := h2.callTool(2, "nerv_swarm", map[string]any{
		"action":   "attach",
		"swarm_id": swarmID,
	})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(attach) 失败: %+v", rpcErr)
	}
	if attachRes["swarm_id"] != swarmID || attachRes["open_board"] != openBoard || attachRes["open_board_tui"] != wantHerdr {
		t.Fatalf("attach 返回不符: got=%+v wantSwarm=%q wantBoard=%q wantTUI=%q", attachRes, swarmID, openBoard, wantHerdr)
	}
}

// TestMCPStdio_SwarmParkMultiWatchesAndErrorPropagation 验证 P1-3 修复：
// 1. 多 watches 去重并并发等待，第 2 个作用域收到消息时实时唤醒并立即取消其余协程；
// 2. 多 watches 预检命中第 2 个作用域未读消息时立即唤醒且不丢失第 1 个作用域状态；
// 3. 非法 scope_ref、ReadMessages 失败、TailScope 鉴权/服务端错误、服务端提前断流均直接返回错误，严禁吞错返回 quiet；
// 4. 仅在 ParkTimeout 自然到期时返回 quiet。
func TestMCPStdio_SwarmParkMultiWatchesAndErrorPropagation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bootToken := "nbt_stdio_park_multi_test_token_123456"
	hubInst, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-park-test",
		NodeID:         "hub-park-test",
		OwnerID:        "owner_alice",
		BootstrapToken: bootToken,
		LocalTrustOnly: false,
		NoWeb:          true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hubInst.Close(context.Background())

	// 用可控反代包装远端 Hub，精准注入 ReadMessages / TailScope 错误与提前断流故障。
	var failReadMessages atomic.Bool
	var failTailScope atomic.Bool
	var earlyCloseTailScope atomic.Bool
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case nervv1connect.CollabServiceReadMessagesProcedure:
			if failReadMessages.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"unavailable","message":"模拟 ReadMessages 断连故障"}`))
				return
			}
		case nervv1connect.StreamServiceTailScopeProcedure:
			if failTailScope.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"permission_denied","message":"模拟 TailScope 鉴权失败"}`))
				return
			}
			if earlyCloseTailScope.Load() {
				// 返回合法 Connect 流式空 EndStreamResponse（0 字节流提前结束，无错误帧）
				w.Header().Set("Content-Type", "application/connect+proto")
				w.WriteHeader(http.StatusOK)
				// 结束帧：flags=0x02，长度=2，载荷="{}"
				_, _ = w.Write([]byte{0x02, 0x00, 0x00, 0x00, 0x02, '{', '}'})
				return
			}
		}
		targetURL := hubInst.ListenURL + r.URL.RequestURI()
		proxyReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		proxyReq.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(proxyReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		if fl, ok := w.(http.Flusher); ok {
			buf := make([]byte, 4096)
			for {
				n, rErr := resp.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write(buf[:n])
					fl.Flush()
				}
				if rErr != nil {
					break
				}
			}
			return
		}
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	repoDir := initTestGitRepoForStdio(t, "park-multi-repo")
	srv := NewMCPStdioServer(MCPStdioOptions{
		Endpoint:    proxySrv.URL,
		Token:       bootToken,
		HomeDir:     t.TempDir(),
		WorkDir:     repoDir,
		NoAutostart: true,
		ParkTimeout: 2 * time.Second,
		ErrOut:      io.Discard,
	})
	h := startStdioHarness(t, ctx, srv)
	if r := h.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}
	startRes, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{"action": "start"})
	if rpcErr != nil {
		t.Fatalf("nerv_swarm(start) 失败: %+v", rpcErr)
	}
	swarmID, _ := startRes["swarm_id"].(string)
	boardScope := "board://hub-park-test/" + swarmID + "/1"

	// 创建第 2 个监控作用域（会议室）
	rmRes, rpcErr := h.callTool(3, "room_ctl", map[string]any{
		"action":       "create",
		"room_id":      "rm-park-2",
		"rhythm":       "free_floor",
		"topic":        "多作用域唤醒测试",
		"participants": []string{"worker_remote_2"},
	})
	if rpcErr != nil {
		t.Fatalf("room_ctl(create) 失败: %+v", rpcErr)
	}
	roomScope, _ := rmRes["room_scope_ref"].(string)
	if roomScope == "" {
		roomScope = "room://hub-park-test/rm-park-2/1"
	}

	postAsWorker := func(scopeRef, opID, body string) {
		targetScope, sErr := spi.StableScopeFromURI(scopeRef)
		if sErr != nil {
			t.Errorf("构造稳定 target_scope 失败(%s): %v", scopeRef, sErr)
			return
		}
		collabCli := nervv1connect.NewCollabServiceClient(
			http.DefaultClient,
			hubInst.ListenURL,
			connect.WithInterceptors(stdioHeaderInterceptor{
				issuer:  "hub-park-test",
				subject: "worker_remote_2",
				owner:   "owner_alice",
				token:   bootToken,
			}),
		)
		if _, err := collabCli.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "hub-park-test",
				SubjectId:   "worker_remote_2",
				TargetScope: targetScope,
				OpId:        opID,
			},
			ScopeRef:         scopeRef,
			Channel:          "main",
			Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:             body,
			ExplicitMentions: []string{"coordinator"},
		})); err != nil {
			t.Errorf("发帖至 %s 失败: %v", scopeRef, err)
		}
	}

	// 1. 实时并发 TailScope 扇入：watches 传重复主板 + 第 2 个会议室作用域，仅向第 2 个作用域发帖必须实时唤醒！
	go func() {
		time.Sleep(120 * time.Millisecond)
		postAsWorker(roomScope, "op-room-live-1", "@coordinator 第2作用域实时消息")
	}()
	parkLive, rpcErr := h.callTool(4, "swarm_park", map[string]any{
		"mentions_only": true,
		"watches": []map[string]any{
			{"scope_ref": boardScope},
			{"scope_ref": boardScope}, // 重复项应自动去重
			{"scope_ref": roomScope, "mentions_only": false},
		},
	})
	if rpcErr != nil {
		t.Fatalf("多 watches 实时唤醒失败: %+v", rpcErr)
	}
	rawLive, _ := json.Marshal(parkLive)
	if parkLive["status"] != "woken" || parkLive["scope_ref"] != roomScope || !strings.Contains(string(rawLive), "第2作用域实时消息") {
		t.Fatalf("多 watches 未命中第 2 个作用域实时消息: %s", rawLive)
	}

	// 2. 预检未读队列命中第 2 个作用域
	postAsWorker(roomScope, "op-room-pre-2", "@coordinator 第2作用域预检未读")
	parkPre, rpcErr := h.callTool(5, "swarm_park", map[string]any{
		"watches": []map[string]any{
			{"scope_ref": boardScope},
			{"scope_ref": roomScope, "mentions_only": false},
		},
	})
	if rpcErr != nil {
		t.Fatalf("多 watches 预检唤醒失败: %+v", rpcErr)
	}
	rawPre, _ := json.Marshal(parkPre)
	if parkPre["status"] != "woken" || parkPre["scope_ref"] != roomScope || !strings.Contains(string(rawPre), "第2作用域预检未读") {
		t.Fatalf("多 watches 预检未命中第 2 个作用域: %s", rawPre)
	}

	// 3. 非法 scope_ref 必须直接报错，严禁吞错返回 quiet
	if res, rpcErr := h.callTool(6, "swarm_park", map[string]any{
		"watches": []map[string]any{
			{"scope_ref": boardScope},
			{"scope_ref": "not-a-valid-scope"},
		},
	}); rpcErr == nil {
		t.Fatalf("非法 scope_ref 必须报错，实际返回: %+v", res)
	}

	// 4. ReadMessages 真实断连错误必须直接上抛，严禁吞错返回 quiet
	failReadMessages.Store(true)
	if res, rpcErr := h.callTool(7, "swarm_park", map[string]any{
		"watches": []map[string]any{{"scope_ref": boardScope}, {"scope_ref": roomScope}},
	}); rpcErr == nil {
		t.Fatalf("ReadMessages 返回 unavailable 时必须报错而非返回 quiet，实际: %+v", res)
	}
	failReadMessages.Store(false)

	// 5. TailScope 返回鉴权/服务端错误必须直接上抛，严禁吞错返回 quiet
	failTailScope.Store(true)
	startFailTail := time.Now()
	if res, rpcErr := h.callTool(8, "swarm_park", map[string]any{
		"watches": []map[string]any{{"scope_ref": boardScope}, {"scope_ref": roomScope}},
	}); rpcErr == nil {
		t.Fatalf("TailScope 返回 permission_denied 时必须报错而非返回 quiet，实际: %+v", res)
	}
	if time.Since(startFailTail) > 1500*time.Millisecond {
		t.Fatalf("TailScope 鉴权失败应立即返回错误而非等到超时: %v", time.Since(startFailTail))
	}
	failTailScope.Store(false)

	// 6. TailScope 在窗口到期前意外提前关流（无错误帧）必须报错，严禁伪装成 quiet
	earlyCloseTailScope.Store(true)
	if res, rpcErr := h.callTool(9, "swarm_park", map[string]any{
		"watches": []map[string]any{{"scope_ref": boardScope}},
	}); rpcErr == nil {
		t.Fatalf("TailScope 提前意外关闭时必须报错而非返回 quiet，实际: %+v", res)
	}
	earlyCloseTailScope.Store(false)

	// 7. 缩短 ParkTimeout 验证仅自然到期返回 quiet（且多 watches 返回 heads）
	srv.opts.ParkTimeout = 150 * time.Millisecond
	parkQuiet, rpcErr := h.callTool(10, "swarm_park", map[string]any{
		"watches": []map[string]any{
			{"scope_ref": boardScope},
			{"scope_ref": roomScope},
		},
	})
	if rpcErr != nil {
		t.Fatalf("自然到期 swarm_park 不应报错: %+v", rpcErr)
	}
	if parkQuiet["status"] != "quiet" {
		t.Fatalf("自然到期应返回 quiet，实际: %+v", parkQuiet)
	}
	if _, ok := parkQuiet["heads"].(map[string]any); !ok {
		t.Fatalf("多 watches quiet 回包应包含 heads 游标映射，实际: %+v", parkQuiet)
	}
}

// TestMCPStdio_RemoteTitlePersistenceAndErrorHonesty 验证 P2-1 修复：
// 1. 远端 Hub（非同进程 directBackend）下 nerv_swarm(title) 经 FederationService.Propose+SignProposal 真实持久化 Swarm.Brief.Title；
// 2. 跨 Owner 多签未达法定人数时诚实返回 pending_signoff（persisted=false），绝不伪报 updated 或污染本地标题；
// 3. 远端持久化失败时直接返回错误，严禁仅改内存谎报 updated。
func TestMCPStdio_RemoteTitlePersistenceAndErrorHonesty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bootToken := "nbt_stdio_remote_title_test_123456"
	hubInst, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		AuthorityID:    "hub-title-test",
		NodeID:         "hub-title-test",
		OwnerID:        "owner_alice",
		BootstrapToken: bootToken,
		LocalTrustOnly: false,
		NoWeb:          true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hubInst.Close(context.Background())

	var failPropose atomic.Bool
	var forcePendingMultiSig atomic.Bool
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == nervv1connect.FederationServiceProposeProcedure && failPropose.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":"internal","message":"模拟远端提案服务故障"}`))
			return
		}
		if r.URL.Path == nervv1connect.FederationServiceProposeProcedure && forcePendingMultiSig.Load() {
			// 模拟跨 Owner 多签场景：Propose 返回待双方签字提案且 my_card_id 为空（需其余主权人签字）
			rawResp, _ := proto.Marshal(&nervv1.ProposeResponse{
				Proposal: &nervv1.ProposalChange{
					ChangeId:        "chg_multisig_1",
					State:           nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
					RequiredSigners: []string{"human:alice", "owner_bob"},
					SignedBy:        []string{"human:alice"},
				},
			})
			w.Header().Set("Content-Type", "application/proto")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rawResp)
			return
		}
		targetURL := hubInst.ListenURL + r.URL.RequestURI()
		proxyReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		proxyReq.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(proxyReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	repoDir := initTestGitRepoForStdio(t, "remote-title-repo")
	srv := NewMCPStdioServer(MCPStdioOptions{
		Endpoint:    proxySrv.URL,
		Token:       bootToken,
		HomeDir:     t.TempDir(),
		WorkDir:     repoDir,
		NoAutostart: true,
		ErrOut:      io.Discard,
	})
	h := startStdioHarness(t, ctx, srv)
	if r := h.call(1, "initialize", map[string]any{}); r.Error != nil {
		t.Fatalf("initialize 失败: %+v", r.Error)
	}

	// 1. 远端 Hub 建群并传初始 title，验证真实持久化到 Hub KV
	startRes, rpcErr := h.callTool(2, "nerv_swarm", map[string]any{
		"action": "start",
		"title":  "远端初始标题",
	})
	if rpcErr != nil {
		t.Fatalf("远端 nerv_swarm(start, title) 失败: %+v", rpcErr)
	}
	swarmID, _ := startRes["swarm_id"].(string)
	snap1, err := hubInst.backend.GetSwarmSnapshot(ctx, &nervv1.GetSwarmSnapshotRequest{SwarmId: swarmID})
	if err != nil || snap1.GetSwarm().GetBrief().GetTitle() != "远端初始标题" {
		t.Fatalf("远端建群初始标题未真实持久化: brief=%+v err=%v", snap1.GetSwarm().GetBrief(), err)
	}

	// 2. 已绑状态下调用 nerv_swarm(title)：必须真实写入远端 Hub Swarm.Brief 且返回 persisted=true
	titleRes, rpcErr := h.callTool(3, "nerv_swarm", map[string]any{
		"action": "title",
		"title":  "远端持久新标题",
	})
	if rpcErr != nil {
		t.Fatalf("远端 nerv_swarm(title) 失败: %+v", rpcErr)
	}
	if titleRes["status"] != "updated" || titleRes["persisted"] != true || titleRes["title"] != "远端持久新标题" || titleRes["change_id"] == "" {
		t.Fatalf("远端 nerv_swarm(title) 返回值异常: %+v", titleRes)
	}
	snap2, err := hubInst.backend.GetSwarmSnapshot(ctx, &nervv1.GetSwarmSnapshotRequest{SwarmId: swarmID})
	if err != nil || snap2.GetSwarm().GetBrief().GetTitle() != "远端持久新标题" {
		t.Fatalf("远端 Hub KV 未持久化更新后的标题: brief=%+v err=%v", snap2.GetSwarm().GetBrief(), err)
	}

	// 3. 远端 Propose 故障时必须报错，严禁仅改本地内存并谎报 updated
	failPropose.Store(true)
	if res, rpcErr := h.callTool(4, "nerv_swarm", map[string]any{
		"action": "title",
		"title":  "故障不应写入的标题",
	}); rpcErr == nil {
		t.Fatalf("远端持久化失败必须返回错误而非 updated，实际: %+v", res)
	}
	failPropose.Store(false)
	srv.mu.Lock()
	cachedTitle := srv.swarmTitle
	srv.mu.Unlock()
	if cachedTitle != "远端持久新标题" {
		t.Fatalf("远端更新失败后不应污染本地 swarmTitle，实际: %q", cachedTitle)
	}

	// 4. 跨 Owner 多签未达法定人数场景：必须诚实返回 pending_signoff(persisted=false)，绝不伪报 updated 或篡改本地标题
	forcePendingMultiSig.Store(true)
	pendingRes, rpcErr := h.callTool(5, "nerv_swarm", map[string]any{
		"action": "title",
		"title":  "跨主权待签标题",
	})
	forcePendingMultiSig.Store(false)
	if rpcErr != nil {
		t.Fatalf("跨 Owner 标题提案失败: %+v", rpcErr)
	}
	if pendingRes["status"] != "pending_signoff" || pendingRes["persisted"] != false || pendingRes["proposed_title"] != "跨主权待签标题" {
		t.Fatalf("跨 Owner 未达法定人数必须诚实返回 pending_signoff(persisted=false)，实际: %+v", pendingRes)
	}
	srv.mu.Lock()
	cachedAfterPending := srv.swarmTitle
	srv.mu.Unlock()
	if cachedAfterPending != "远端持久新标题" {
		t.Fatalf("提案未 COMMITTED 前不应篡改本地 swarmTitle，实际: %q", cachedAfterPending)
	}
	snap3, err := hubInst.backend.GetSwarmSnapshot(ctx, &nervv1.GetSwarmSnapshotRequest{SwarmId: swarmID})
	if err != nil || snap3.GetSwarm().GetBrief().GetTitle() != "远端持久新标题" {
		t.Fatalf("跨 Owner 提案未全签前 Hub 标题不应变更: brief=%+v err=%v", snap3.GetSwarm().GetBrief(), err)
	}
}
