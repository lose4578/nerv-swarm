package app_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
	"github.com/lose4578/nerv-swarm/vnext/skills"
	"github.com/lose4578/nerv-swarm/vnext/worktree"
)

const envAppTestSDKWorker = "NERV_APP_E2E_SDK_WORKER"

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "holder" {
		if err := driverbridge.RunHolderCLI(os.Args[2:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if os.Getenv(envAppTestSDKWorker) == "1" {
		if err := runPureStdlibSDKWorker(os.Stdin, os.Stdout); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// runPureStdlibSDKWorker 零外部依赖实现 sdk 驱动子进程 NDJSON 协议，用于真实子进程 + nerv-holder + HTTP MCP 冒烟验证。
func runPureStdlibSDKWorker(r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, 64*1024)
	var writeMu sync.Mutex
	send := func(msg map[string]any) error {
		b, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = w.Write(b)
		return err
	}

	var mcpURL string
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var down struct {
				Type           string `json:"type"`
				InstanceID     string `json:"instance_id"`
				McpEndpointURL string `json:"mcp_endpoint_url"`
				TurnID         string `json:"turn_id"`
				Payload        string `json:"payload"`
			}
			if json.Unmarshal(line, &down) == nil {
				switch down.Type {
				case "init":
					mcpURL = strings.TrimSpace(down.McpEndpointURL)
					_ = send(map[string]any{
						"type":       "ready",
						"session_id": "sdk-e2e-" + down.InstanceID,
					})
				case "submit_turn":
					_ = send(map[string]any{
						"type":    "turn_opened",
						"turn_id": down.TurnID,
					})
					_ = send(map[string]any{
						"type":             "surface_chunk",
						"turn_id":          down.TurnID,
						"chunk_kind":       "tool_call",
						"chunk_payload":    `{"path":"pkg/sdk_smoke.go"}`,
						"activity_title":   "Edit",
						"activity_summary": "修改 pkg/sdk_smoke.go",
						"activity_status":  "ok",
					})
					if mcpURL != "" && os.Getenv("NERV_SWARM_ID") != "" {
						report := "@coordinator 真实 sdk 子进程冒烟汇报完成"
						if os.Getenv("NERV_P04B_ECHO_ENV") == "1" {
							_, hasUnset := os.LookupEnv("NERV_P04B_UNSET_VAR")
							report = fmt.Sprintf(
								"@coordinator env_probe test=%s unset_exists=%v no_proxy=%s",
								os.Getenv("NERV_P04B_TEST_VAR"),
								hasUnset,
								os.Getenv("NO_PROXY"),
							)
						}
						_ = postFromSDKSubprocess(mcpURL, os.Getenv("NERV_SWARM_ID"), os.Getenv("NERV_AGENT_NAME"), report)
					}
					_ = send(map[string]any{
						"type":          "surface_chunk",
						"turn_id":       down.TurnID,
						"chunk_kind":    "token_delta",
						"chunk_payload": "sdk-worker-completed",
					})
					_ = send(map[string]any{
						"type":         "turn_closed",
						"turn_id":      down.TurnID,
						"close_reason": "completed",
						"output":       "sdk-worker-completed",
					})
				case "close":
					return nil
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func postFromSDKSubprocess(endpoint, swarmID, agentName, text string) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "post",
			"arguments": map[string]any{
				"text": text,
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(mcp.HeaderSwarm, swarmID)
	req.Header.Set(mcp.HeaderAgent, agentName)
	req.Header.Set(mcp.HeaderRole, "worker")
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

type rpcFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

type toolCallResult struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	IsError bool `json:"isError"`
}

type stdioClient struct {
	t      *testing.T
	w      io.WriteCloser
	r      *bufio.Reader
	nextID int
}

func newStdioClient(t *testing.T, w io.WriteCloser, r io.Reader) *stdioClient {
	t.Helper()
	return &stdioClient{t: t, w: w, r: bufio.NewReaderSize(r, 64*1024)}
}

func (c *stdioClient) sendRaw(v any) {
	c.t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		c.t.Fatalf("序列化 Stdio 请求失败: %v", err)
	}
	b = append(b, '\n')
	if _, err := c.w.Write(b); err != nil {
		c.t.Fatalf("写入 Stdio 管道失败: %v", err)
	}
}

func (c *stdioClient) readFrame() rpcFrame {
	c.t.Helper()
	line, err := c.r.ReadBytes('\n')
	if err != nil {
		c.t.Fatalf("读取 Stdio 输出帧失败: %v", err)
	}
	var f rpcFrame
	if err := json.Unmarshal(bytes.TrimSpace(line), &f); err != nil {
		c.t.Fatalf("解析 Stdio 输出帧失败: %v (raw=%s)", err, string(line))
	}
	return f
}

func (c *stdioClient) call(method string, params any) rpcFrame {
	c.t.Helper()
	c.nextID++
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      c.nextID,
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	c.sendRaw(req)
	return c.readFrame()
}

func (c *stdioClient) callTool(name string, args any) (map[string]any, bool, string) {
	c.t.Helper()
	frame := c.call("tools/call", map[string]any{
		"name":      name,
		"arguments": args,
	})
	if frame.Error != nil {
		c.t.Fatalf("Stdio tools/call(%s) 返回协议错误: %+v", name, frame.Error)
	}
	return decodeToolResult(c.t, frame.Result)
}

func decodeToolResult(t *testing.T, raw json.RawMessage) (map[string]any, bool, string) {
	t.Helper()
	var tr toolCallResult
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("解析工具回包失败: %v (raw=%s)", err, string(raw))
	}
	text := ""
	if len(tr.Content) > 0 {
		text = tr.Content[0].Text
	}
	if tr.IsError {
		return nil, true, text
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		t.Fatalf("解析工具 JSON 文本失败: %v (text=%s)", err, text)
	}
	return payload, false, text
}

func httpCallTool(t *testing.T, client *http.Client, url string, headers map[string]string, name string, args any) (map[string]any, bool, string) {
	t.Helper()
	reqBody, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	})
	if err != nil {
		t.Fatalf("序列化 HTTP MCP 请求失败: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("构造 HTTP MCP 请求失败: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("发送 HTTP MCP 请求失败: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取 HTTP MCP 响应失败: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP MCP 状态码异常: %d (%s)", resp.StatusCode, string(body))
	}
	var f rpcFrame
	if err := json.Unmarshal(body, &f); err != nil {
		t.Fatalf("解析 HTTP JSON-RPC 响应失败: %v (%s)", err, string(body))
	}
	if f.Error != nil {
		t.Fatalf("HTTP tools/call(%s) 返回协议错误: %+v", name, f.Error)
	}
	return decodeToolResult(t, f.Result)
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("执行 git %v 失败: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "nerv-test")
	runGit("config", "user.email", "test@nerv.local")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# nerv-swarm MVP\n"), 0o644); err != nil {
		t.Fatalf("写入初始文件失败: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init repo")
	return dir
}

func extractToolNames(t *testing.T, raw json.RawMessage) []string {
	t.Helper()
	var list struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		t.Fatalf("解析 tools/list 失败: %v (raw=%s)", err, string(raw))
	}
	names := make([]string, 0, len(list.Tools))
	for _, item := range list.Tools {
		names = append(names, item.Name)
	}
	return names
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
	t.Fatalf("等待条件超时 (%s)", desc)
}

// TestMVPEndToEndLoop 端到端验证 Cut 1+2 单机 MVP 六步完整闭环：
// 1) Stdio 1->6 解锁 + list_changed；2) 异构 worktree/inherit 派生 + 客观 ContextFootprint；
// 3) 真实 HTTP /mcp/worker 超 4KB Spill + attach_paths 防穿越 + @verifier 零抄送 + wait 零轮询唤醒；
// 4) 异步盲评 debate <1s 返回 running -> 私有收集原子齐揭 artifact:// -> 自动 @coordinator 唤醒；
// 5) 结案 memory_note + SQLite CJK FTS5 recall(query) + recall("guide://debate")；
// 6) 干净/脏 worktree kill 清理与保护 + Runtime.Close 零协程/锁泄漏。
func TestMVPEndToEndLoop(t *testing.T) {
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	repoDir := initTempGitRepo(t)
	dataDir := filepath.Join(t.TempDir(), "data")
	allowedTmp := filepath.Join(dataDir, "allowed-tmp")
	if err := os.MkdirAll(allowedTmp, 0o700); err != nil {
		t.Fatalf("创建受限临时目录失败: %v", err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret-outside.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret-outside-root"), 0o600); err != nil {
		t.Fatalf("写入越界测试文件失败: %v", err)
	}

	// 记录盲评阶段各参评者看到的 Prompt，验证 Round-1 盲评严格互不可见。
	const (
		claudeStance = "CLAUDE_UNIQUE_STANCE_CAS_OBJECT_STORE"
		codexStance  = "CODEX_UNIQUE_STANCE_BOUNDED_LRU_INDEX"
	)
	var debateMu sync.Mutex
	debatePrompts := make(map[string]string)
	debateAgentIDs := make([]string, 0, 2)

	mockRunner := driverbridge.NewMockBridgeRunner(driverbridge.WithMockTurnHandler(
		func(ctx context.Context, handle core.SessionHandle, turnID string, req core.TurnRequest, emit func(core.RunnerEvent)) error {
			if strings.HasPrefix(handle.AgentID, "debp-") {
				debateMu.Lock()
				debatePrompts[handle.Harness] = req.Prompt
				debateAgentIDs = append(debateAgentIDs, handle.AgentID)
				debateMu.Unlock()

				// 模拟真实推理耗时，验证 debate 工具 <1s 即异步返回 running。
				select {
				case <-time.After(80 * time.Millisecond):
				case <-ctx.Done():
					return ctx.Err()
				}
				stance := claudeStance
				if handle.Harness == "codex" {
					stance = codexStance
				}
				emit(core.RunnerEvent{Kind: core.RunnerEventOutputDelta, TurnID: turnID, Text: stance})
				return nil
			}
			emit(core.RunnerEvent{
				Kind:   core.RunnerEventOutputDelta,
				TurnID: turnID,
				Text:   "worker-ack:" + handle.Harness,
			})
			return nil
		},
	))

	rt, err := app.New(context.Background(), app.Config{
		DataDir:     dataDir,
		WorkDir:     repoDir,
		ListenAddr:  "127.0.0.1:0",
		NodeID:      "mvp-node",
		OwnerID:     "local",
		Runner:      mockRunner,
		TempDir:     allowedTmp,
		WaitTimeout: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}

	httpClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}

	// 验证 /healthz 可用。
	hzResp, err := httpClient.Get(rt.BaseURL() + "/healthz")
	if err != nil || hzResp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz 探测失败: resp=%v err=%v", hzResp, err)
	}
	hzResp.Body.Close()

	// ---------- 步骤 1：外部宿主 Stdio 连接 -> 初始 1 工具 -> nerv(start) -> list_changed -> 解锁 6 工具 ----------
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	stdioDone := make(chan error, 1)
	go func() {
		defer outW.Close()
		stdioDone <- rt.ServeStdio(context.Background(), inR, outW)
	}()
	sc := newStdioClient(t, inW, outR)

	initFrame := sc.call("initialize", map[string]any{"protocolVersion": mcp.ProtocolVersion})
	if initFrame.Error != nil {
		t.Fatalf("Stdio initialize 失败: %+v", initFrame.Error)
	}
	sc.sendRaw(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})

	preList := sc.call("tools/list", nil)
	preTools := extractToolNames(t, preList.Result)
	if !slices.Equal(preTools, []string{"nerv"}) {
		t.Fatalf("未启群时仅允许暴露 [nerv]，实际: %v", preTools)
	}

	blockedPre := sc.call("tools/call", map[string]any{
		"name":      "post",
		"arguments": map[string]any{"text": "未启群越权发帖"},
	})
	if blockedPre.Error == nil || blockedPre.Error.Code != -32003 {
		t.Fatalf("未启群调用 post 必须被拒 (-32003)，实际: %+v", blockedPre)
	}

	startRes, isErr, rawErr := sc.callTool("nerv", map[string]any{
		"action":   "start",
		"title":    "单机 MVP 蜂群",
		"work_dir": repoDir,
	})
	if isErr {
		t.Fatalf("nerv(start) 失败: %s", rawErr)
	}
	swarmID, _ := startRes["swarm_id"].(string)
	if swarmID == "" {
		t.Fatalf("nerv(start) 缺少 swarm_id: %+v", startRes)
	}

	// 紧随 start 响应必须收到 notifications/tools/list_changed。
	notifyFrame := sc.readFrame()
	if notifyFrame.Method != "notifications/tools/list_changed" {
		t.Fatalf("期望收到 notifications/tools/list_changed 通知，实际: %+v", notifyFrame)
	}

	postList := sc.call("tools/list", nil)
	postTools := extractToolNames(t, postList.Result)
	wantUnlocked := []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate"}
	if !slices.Equal(postTools, wantUnlocked) {
		t.Fatalf("解锁后工具集不匹配: got=%v want=%v", postTools, wantUnlocked)
	}

	// ---------- 步骤 2：派生 2 名异构 worktree Worker + 1 名只读 inherit Verifier 并核验 Footprint ----------
	spawnWorker := func(args map[string]any) map[string]any {
		res, failed, msg := sc.callTool("agent", args)
		if failed {
			t.Fatalf("agent(spawn) 失败: %s", msg)
		}
		agents := res["agents"].([]any)
		return agents[0].(map[string]any)
	}

	w1 := spawnWorker(map[string]any{
		"action":  "spawn",
		"name":    "coder-a",
		"harness": "claude",
		"model":   "claude-sonnet",
		"brief":   "负责 pkg/a 实现与自测",
	})
	w2 := spawnWorker(map[string]any{
		"action":  "spawn",
		"name":    "coder-b",
		"harness": "codex",
		"model":   "gpt-5",
		"brief":   "负责 pkg/b 实现与自测",
	})
	ver := spawnWorker(map[string]any{
		"action":  "spawn",
		"name":    "verifier",
		"role":    "verifier",
		"harness": "opencode",
		"brief":   "只审不改，核验代码改动",
	})

	w1ID, w1Dir, w1Branch := w1["agent_id"].(string), w1["work_dir"].(string), w1["worktree_branch"].(string)
	w2ID, w2Dir, w2Branch := w2["agent_id"].(string), w2["work_dir"].(string), w2["worktree_branch"].(string)
	if w1["workspace"] != "worktree" || w2["workspace"] != "worktree" {
		t.Fatalf("多作者默认应创建隔离 worktree: w1=%v w2=%v", w1["workspace"], w2["workspace"])
	}
	if w1Dir == repoDir || w2Dir == repoDir || w1Dir == w2Dir {
		t.Fatalf("两名作者必须拥有各自独立 worktree 目录: w1=%s w2=%s repo=%s", w1Dir, w2Dir, repoDir)
	}
	if !strings.HasPrefix(w1Branch, worktree.BranchPrefix) || !strings.HasPrefix(w2Branch, worktree.BranchPrefix) || w1Branch == w2Branch {
		t.Fatalf("隔离分支命名不符合规范: w1=%s w2=%s", w1Branch, w2Branch)
	}
	if ver["workspace"] != "inherit" || ver["read_only"] != true || ver["work_dir"] != repoDir {
		t.Fatalf("verifier 必须为 inherit+只读模式: %+v", ver)
	}

	// 验证所有派生子进程均被注入零头依赖的归因路径端点 /mcp/a/{token}/worker。
	for _, sp := range mockRunner.RecordedSpawns() {
		prefix := rt.BaseURL() + mcp.PathAttributedPrefix
		if !strings.HasPrefix(sp.MCPEndpointURL, prefix) || !strings.HasSuffix(sp.MCPEndpointURL, "/worker") {
			t.Fatalf("受管成员 %s 缺少正确归因 MCP 端点 URL: got=%q want=%s<token>/worker", sp.AgentName, sp.MCPEndpointURL, prefix)
		}
	}

	// 通过旁路 Runner.Events 驱动客观 ContextFootprint 演进（严禁伪造 CompactCount/FillRatio）。
	waitUntil(t, 3*time.Second, "coder-a 首回合 AgeTurns 更新", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "coder-a")
		return err == nil && ag.Footprint != nil && ag.Footprint.AgeTurns >= 1 && ag.Footprint.LastProgressAt != nil
	})
	if err := mockRunner.EmitEvent(w1ID, core.RunnerEvent{
		Kind:     core.RunnerEventToolCall,
		ToolName: "Edit",
		ToolArgs: `{"path":"pkg/a/cache.go"}`,
	}); err != nil {
		t.Fatalf("向 coder-a 注入 tool_call 事件失败: %v", err)
	}
	waitUntil(t, 3*time.Second, "coder-a TouchedPaths 与 WARM 标牌更新", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "coder-a")
		return err == nil && ag.Footprint != nil && slices.Contains(ag.Footprint.TouchedPaths, "pkg/a/cache.go") && ag.Footprint.Badge == core.HealthBadgeWarm
	})

	// 校验 verifier 保持 FRESH 且无伪造用量。
	waitUntil(t, 3*time.Second, "verifier 保持 FRESH 标牌", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "verifier")
		return err == nil && ag.Footprint != nil && ag.Footprint.Badge == core.HealthBadgeFresh &&
			ag.Footprint.CompactCount == nil && ag.Footprint.FillRatio == nil
	})

	// 连续同指纹报错驱动 ErrorStreak：2 次 -> AGING，3 次 -> STALE。
	for i := 0; i < 2; i++ {
		if err := mockRunner.EmitEvent(w2ID, core.RunnerEvent{
			Kind:  core.RunnerEventTurnFailed,
			Error: fmt.Sprintf("  Compile Error: undefined   Foo\nstack line %d", i),
		}); err != nil {
			t.Fatalf("向 coder-b 注入报错事件失败: %v", err)
		}
	}
	waitUntil(t, 3*time.Second, "coder-b 同指纹 ErrorStreak=2 与 AGING 标牌", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "coder-b")
		return err == nil && ag.Footprint != nil && ag.Footprint.ErrorStreak == 2 && ag.Footprint.Badge == core.HealthBadgeAging
	})
	if err := mockRunner.EmitEvent(w2ID, core.RunnerEvent{
		Kind:  core.RunnerEventTurnFailed,
		Error: "Compile Error: undefined Foo\nstack line 2",
	}); err != nil {
		t.Fatalf("向 coder-b 注入第 3 次报错事件失败: %v", err)
	}
	waitUntil(t, 3*time.Second, "coder-b 同指纹 ErrorStreak=3 与 STALE 标牌", func() bool {
		ag, err := rt.Store().GetAgent(context.Background(), swarmID, "coder-b")
		return err == nil && ag.Footprint != nil && ag.Footprint.ErrorStreak == 3 && ag.Footprint.Badge == core.HealthBadgeStale
	})

	statusToolRes, failed, errText := sc.callTool("agent", map[string]any{"action": "status"})
	if failed {
		t.Fatalf("agent(status) 失败: %s", errText)
	}
	rawStatusJSON, _ := json.Marshal(statusToolRes)
	if strings.Contains(string(rawStatusJSON), "compact_count") || strings.Contains(string(rawStatusJSON), "fill_ratio") {
		t.Fatalf("未收到原生压缩/用量事实时严禁伪造 compact_count/fill_ratio: %s", string(rawStatusJSON))
	}

	// 验证只读 HTTP /status 观察窗 JSON 与 SQLite/Footprint 一致。
	stResp, err := httpClient.Get(rt.BaseURL() + "/status")
	if err != nil || stResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /status 失败: resp=%v err=%v", stResp, err)
	}
	var statusView app.StatusResponse
	if err := json.NewDecoder(stResp.Body).Decode(&statusView); err != nil {
		t.Fatalf("解析 /status JSON 失败: %v", err)
	}
	stResp.Body.Close()
	if len(statusView.Swarms) != 1 || statusView.Swarms[0].Swarm.ID != swarmID || len(statusView.Swarms[0].Members) != 4 {
		t.Fatalf("/status 返回蜂群/成员视图异常: %+v", statusView)
	}

	// ---------- 步骤 3：Worker 1 通过真实 HTTP /mcp/worker 发帖（>4KB Spill + attach_paths 防穿越 + @verifier 零抄送 + wait 零轮询唤醒） ----------
	attachContent := "worktree-design-notes: content-addressed spill verified\n"
	if err := os.WriteFile(filepath.Join(w1Dir, "notes.txt"), []byte(attachContent), 0o644); err != nil {
		t.Fatalf("在 coder-a worktree 写入附件失败: %v", err)
	}

	headBeforePost, err := rt.Store().HeadSeq(context.Background(), swarmID)
	if err != nil {
		t.Fatalf("读取发帖前 HeadSeq 失败: %v", err)
	}

	// Verifier 通过真实 HTTP /mcp/worker 挂起零轮询 wait。
	waitCh := make(chan map[string]any, 1)
	go func() {
		res, isErr, msg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, map[string]string{
			mcp.HeaderSwarm: swarmID,
			mcp.HeaderAgent: "verifier",
			mcp.HeaderRole:  "verifier",
		}, "wait", map[string]any{
			"since":         headBeforePost,
			"mentions_only": true,
		})
		if isErr {
			waitCh <- map[string]any{"_error": msg}
			return
		}
		waitCh <- res
	}()
	time.Sleep(40 * time.Millisecond)

	largePayload := strings.Repeat("高信噪比变更日志行：校验超 4KB 自动 Inline & Spill 行为。\n", 120) + "\n@verifier 请复核 pkg/a 改动"
	if len(largePayload) <= core.DefaultSpillThresholdBytes {
		t.Fatalf("测试大载荷长度必须超过 4KB，当前 %d", len(largePayload))
	}

	w1Headers := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coder-a",
		mcp.HeaderRole:  "worker",
	}
	postRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w1Headers, "post", map[string]any{
		"to":           "@verifier",
		"text":         largePayload,
		"attach_paths": []string{"notes.txt"},
	})
	if isErr {
		t.Fatalf("Worker 1 HTTP post 失败: %s", errMsg)
	}
	if postRes["spilled"] != true {
		t.Fatalf("超 4KB 帖子必须触发自动 Spill: %+v", postRes)
	}
	spilledURI, _ := postRes["spilled_uri"].(string)
	if !strings.HasPrefix(spilledURI, "artifact://") {
		t.Fatalf("Spill 必须返回 artifact:// URI，实际: %+v", postRes)
	}
	refsAny := postRes["refs"].([]any)
	if len(refsAny) != 1 || !strings.HasPrefix(refsAny[0].(string), "artifact://") {
		t.Fatalf("attach_paths 必须落入对象柜并返回 artifact:// 引用: %+v", postRes)
	}
	attachedURI := refsAny[0].(string)

	// 验证对等交接零抄送 Coordinator。
	mentionsAny := postRes["mentions"].([]any)
	var mentions []string
	for _, m := range mentionsAny {
		mentions = append(mentions, m.(string))
	}
	if !slices.Contains(mentions, "verifier") || slices.Contains(mentions, "coordinator") {
		t.Fatalf("对等交接应仅点名 verifier 且禁抄送 coordinator，实际 mentions=%v", mentions)
	}

	// 验证 Verifier 零轮询即时被唤醒。
	select {
	case waitRes := <-waitCh:
		if errText, bad := waitRes["_error"].(string); bad {
			t.Fatalf("verifier HTTP wait 失败: %s", errText)
		}
		if waitRes["status"] != "events" {
			t.Fatalf("verifier 应立即被唤醒返回 events，实际: %+v", waitRes)
		}
		msgs := waitRes["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("verifier 应收到 1 条交接消息，实际: %+v", msgs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("verifier HTTP wait 未被即时唤醒")
	}

	// 验证 Coordinator 未被抄送（wait 心跳返回 quiet）。
	coordQuiet, isErr, errMsg := sc.callTool("wait", map[string]any{
		"since":         headBeforePost,
		"mentions_only": true,
	})
	if isErr || coordQuiet["status"] != "quiet" {
		t.Fatalf("对等交接不应唤醒 Coordinator，期望 quiet，实际: err=%v (%s) res=%+v", isErr, errMsg, coordQuiet)
	}

	// 验证 recall 完整还原 >4KB Spill 原文与附件原文。
	verHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "verifier",
		mcp.HeaderRole:  "verifier",
	}
	recalledSpill, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, verHeaders, "recall", map[string]any{"uri": spilledURI})
	if isErr || recalledSpill["content"] != largePayload {
		t.Fatalf("recall(spilled_uri) 未还原完整原文: err=%v (%s)", isErr, errMsg)
	}
	recalledAttach, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, verHeaders, "recall", map[string]any{"uri": attachedURI})
	if isErr || recalledAttach["content"] != attachContent {
		t.Fatalf("recall(attached_uri) 未还原附件内容: err=%v (%s) got=%v", isErr, errMsg, recalledAttach)
	}

	// 验证 attach_paths 路径穿越与越界目录被硬拒。
	for _, badPath := range []string{"../../../etc/hosts", outsideFile} {
		_, rejected, rejMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w1Headers, "post", map[string]any{
			"text":         "尝试越界读取",
			"attach_paths": []string{badPath},
		})
		if !rejected || !strings.Contains(rejMsg, "越界") {
			t.Fatalf("越界路径 %q 必须被硬拒，实际 rejected=%v msg=%q", badPath, rejected, rejMsg)
		}
	}

	// ---------- 步骤 4：Coordinator 调异步盲评 debate -> <1s 返回 running -> 私有收集原子齐揭 -> 自动 @coordinator 唤醒 ----------
	headBeforeDebate, err := rt.Store().HeadSeq(context.Background(), swarmID)
	if err != nil {
		t.Fatalf("读取辩论前 HeadSeq 失败: %v", err)
	}
	t0 := time.Now()
	debateRes, isErr, errMsg := sc.callTool("debate", map[string]any{
		"topic":        "对象柜淘汰策略选型",
		"participants": []string{"claude:sonnet", "codex:gpt-5"},
		"blind":        true,
		"rounds":       1,
		"context_refs": []string{spilledURI},
	})
	elapsed := time.Since(t0)
	if isErr {
		t.Fatalf("debate 发起失败: %s", errMsg)
	}
	if elapsed >= time.Second {
		t.Fatalf("异步 debate 必须在 <1s 内立即返回，实际耗时 %v", elapsed)
	}
	if debateRes["status"] != string(core.DebateStatusRunning) {
		t.Fatalf("异步 debate 初始必须返回 running，实际: %+v", debateRes)
	}
	debateID := debateRes["debate_id"].(string)

	// 等待系统齐揭自动 @coordinator 唤醒消息。
	var revealMsg map[string]any
	waitUntil(t, 5*time.Second, "等待异步盲评自动 @coordinator 唤醒", func() bool {
		wRes, failed, _ := sc.callTool("wait", map[string]any{
			"since":         headBeforeDebate,
			"mentions_only": true,
		})
		if failed || wRes["status"] != "events" {
			return false
		}
		for _, raw := range wRes["messages"].([]any) {
			m := raw.(map[string]any)
			txt, _ := m["text"].(string)
			if strings.Contains(txt, fmt.Sprintf("[debate:%s done]", debateID)) {
				revealMsg = m
				return true
			}
		}
		return false
	})

	// 核验盲评隔离：两位参评者在 Round 1 均未见到对方立场。
	debateMu.Lock()
	if strings.Contains(debatePrompts["claude"], codexStance) || strings.Contains(debatePrompts["codex"], claudeStance) {
		t.Fatalf("盲评破坏：参评者 Prompt 泄露了对手立场: %+v", debatePrompts)
	}
	if len(debateAgentIDs) != 2 {
		t.Fatalf("期望启动 2 个临时盲评会话，实际 %d", len(debateAgentIDs))
	}
	spawnedDebateIDs := append([]string(nil), debateAgentIDs...)
	debateMu.Unlock()

	// 核验临时盲评会话均已回收。
	for _, did := range spawnedDebateIDs {
		if err := mockRunner.EmitEvent(did, core.RunnerEvent{Kind: core.RunnerEventOutputDelta, Text: "probe"}); !errors.Is(err, core.ErrNotFound) {
			t.Fatalf("临时盲评会话 %s 应已回收销毁，实际 EmitEvent 返回: %v", did, err)
		}
	}

	// 核验齐揭 artifact:// 包含双方完整立场。
	debateRefs := revealMsg["refs"].([]any)
	if len(debateRefs) == 0 || !strings.HasPrefix(debateRefs[0].(string), "artifact://") {
		t.Fatalf("齐揭回推消息缺少 artifact:// 引用: %+v", revealMsg)
	}
	debateArtifactURI := debateRefs[0].(string)
	debateArt, isErr, errMsg := sc.callTool("recall", map[string]any{"uri": debateArtifactURI})
	if isErr {
		t.Fatalf("recall 辩论齐揭对象失败: %s", errMsg)
	}
	debateContent, _ := debateArt["content"].(string)
	if !strings.Contains(debateContent, claudeStance) || !strings.Contains(debateContent, codexStance) {
		t.Fatalf("辩论齐揭产物缺少参评者立场:\n%s", debateContent)
	}

	// ---------- 步骤 5：结案 memory_note + SQLite CJK FTS5 recall(query) + recall("guide://debate") ----------
	doneRes, isErr, errMsg := sc.callTool("post", map[string]any{
		"done":        true,
		"text":        "单机 MVP 闭环验收全部通过，正式结案",
		"refs":        []string{debateArtifactURI},
		"memory_note": "单机闭环采用内容寻址对象柜与零轮询总线避免上下文膨胀",
	})
	if isErr {
		t.Fatalf("结案发帖失败: %s", errMsg)
	}
	doneSeq := int64(doneRes["seq"].(float64))
	wantMsgRef := fmt.Sprintf("msg://%d", doneSeq)

	memSearch, isErr, errMsg := sc.callTool("recall", map[string]any{"query": "内容寻址对象柜"})
	if isErr {
		t.Fatalf("recall(query) CJK FTS5 检索失败: %s", errMsg)
	}
	entries := memSearch["entries"].([]any)
	if len(entries) == 0 {
		t.Fatalf("SQLite CJK FTS5 应命中结案活记忆，实际为空: %+v", memSearch)
	}
	firstEntry := entries[0].(map[string]any)
	srcRefsAny := firstEntry["source_refs"].([]any)
	var srcRefs []string
	for _, r := range srcRefsAny {
		srcRefs = append(srcRefs, r.(string))
	}
	if !slices.Contains(srcRefs, wantMsgRef) || !slices.Contains(srcRefs, debateArtifactURI) {
		t.Fatalf("活记忆 source_refs 溯源不完整: got=%v want 包含 %s 与 %s", srcRefs, wantMsgRef, debateArtifactURI)
	}

	guideRes, isErr, errMsg := sc.callTool("recall", map[string]any{"uri": "guide://debate"})
	if isErr {
		t.Fatalf("recall(guide://debate) 失败: %s", errMsg)
	}
	wantGuide, _ := skills.Get("guide://debate")
	if guideRes["kind"] != "guide" || guideRes["content"] != wantGuide {
		t.Fatalf("L4 按需指南 guide://debate 召回内容不匹配")
	}

	// ---------- 步骤 6：干净/脏 worktree kill 行为 + Runtime.Close 零协程/锁泄漏 ----------
	// coder-a 存在未追踪文件 notes.txt（脏工作树）：kill 必须保留现场不丢代码。
	killDirty, isErr, errMsg := sc.callTool("agent", map[string]any{"action": "kill", "name": "coder-a"})
	if isErr {
		t.Fatalf("kill 脏 worktree 成员失败: %s", errMsg)
	}
	if killDirty["worktree_cleaned"] != false || strings.TrimSpace(fmt.Sprint(killDirty["worktree_retained_reason"])) == "" {
		t.Fatalf("脏 worktree 必须保留现场并返回原因，实际: %+v", killDirty)
	}
	if _, err := os.Stat(filepath.Join(w1Dir, "notes.txt")); err != nil {
		t.Fatalf("脏 worktree 文件被误删，丢失代码: %v", err)
	}

	// coder-b 工作树干净：kill 必须自动清理目录与分支。
	killClean, isErr, errMsg := sc.callTool("agent", map[string]any{"action": "kill", "name": "coder-b"})
	if isErr {
		t.Fatalf("kill 干净 worktree 成员失败: %s", errMsg)
	}
	if killClean["worktree_cleaned"] != true {
		t.Fatalf("干净 worktree 必须自动清理，实际: %+v", killClean)
	}
	if _, err := os.Stat(w2Dir); !os.IsNotExist(err) {
		t.Fatalf("干净 worktree 目录应已删除，实际 stat err=%v", err)
	}

	// 优雅关闭 Stdio 与 Runtime（幂等校验）。
	_ = inW.Close()
	select {
	case sErr := <-stdioDone:
		if sErr != nil {
			t.Fatalf("ServeStdio 退出异常: %v", sErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待 ServeStdio 退出超时")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("Runtime.Close 失败: %v", err)
	}
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("Runtime.Close 幂等二次调用失败: %v", err)
	}
	httpClient.CloseIdleConnections()

	// 验证关闭后 HTTP 已停止、SQLite 已关闭且零 goroutine 泄漏。
	if _, err := httpClient.Get(rt.BaseURL() + "/healthz"); err == nil {
		t.Fatal("Runtime.Close 后 HTTP 服务应已关闭")
	}
	if _, err := rt.Store().ListSwarms(context.Background()); err == nil {
		t.Fatal("Runtime.Close 后 SQLite 应已关闭")
	}

	waitUntil(t, 3*time.Second, "验证 Runtime.Close 零 goroutine 泄漏", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseGoroutines+1
	})
}

// TestRuntimeRealSDKSubprocessSmoke 使用真实 driverbridge.BridgeRunner + nerv-holder + 真实 sdk 子进程
// 验证全栈拉起、子进程回调真实 HTTP /mcp/worker、旁路 ContextFootprint 更新与优雅关停。
func TestRuntimeRealSDKSubprocessSmoke(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件路径失败: %v", err)
	}
	repoDir := initTempGitRepo(t)
	dataDir := filepath.Join(t.TempDir(), "sdk-data")

	rt, err := app.New(context.Background(), app.Config{
		DataDir:        dataDir,
		WorkDir:        repoDir,
		ListenAddr:     "127.0.0.1:0",
		NodeID:         "sdk-smoke-node",
		DefaultHarness: "sdk",
		DriverConfig: driverbridge.Config{
			HolderBinary: exe,
			SDKBinary:    exe,
			ExtraEnv:     map[string]string{envAppTestSDKWorker: "1"},
		},
	})
	if err != nil {
		t.Fatalf("初始化真实 BridgeRunner Runtime 失败: %v", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := rt.Close(closeCtx); err != nil {
			t.Errorf("关闭真实 sdk Runtime 失败: %v", err)
		}
	}()

	coordCtx := mcp.CallContext{Role: mcp.RolePreSwarm, AgentName: "coordinator", WorkDir: repoDir}
	startRaw, err := rt.Engine().InvokeTool(context.Background(), coordCtx, "nerv", json.RawMessage(`{"action":"start","title":"SDK真实子进程冒烟"}`))
	if err != nil {
		t.Fatalf("启动冒烟蜂群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)

	_, err = rt.Engine().InvokeTool(context.Background(), mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
	}, "agent", json.RawMessage(`{"action":"spawn","name":"sdk-worker","harness":"sdk","brief":"执行真实子进程冒烟"}`))
	if err != nil {
		t.Fatalf("派生真实 sdk 子进程 Worker 失败: %v", err)
	}

	// 验证真实子进程通过 HTTP /mcp/worker 回写群板，且旁路 Runner.Events 真实采集了 AgeTurns 与 TouchedPaths。
	waitUntil(t, 10*time.Second, "等待真实 sdk 子进程回写群板并更新 ContextFootprint", func() bool {
		msgs, mErr := rt.Store().ReadMessages(context.Background(), core.ReadMessagesQuery{SwarmID: swarmID})
		if mErr != nil {
			return false
		}
		foundPost := false
		for _, m := range msgs.Messages {
			if m.SenderName == "sdk-worker" && strings.Contains(m.Text, "真实 sdk 子进程冒烟汇报完成") {
				foundPost = true
				break
			}
		}
		if !foundPost {
			return false
		}
		ag, aErr := rt.Store().GetAgent(context.Background(), swarmID, "sdk-worker")
		if aErr != nil || ag.Footprint == nil {
			return false
		}
		return ag.Footprint.AgeTurns >= 1 &&
			slices.Contains(ag.Footprint.TouchedPaths, "pkg/sdk_smoke.go") &&
			ag.Footprint.Badge == core.HealthBadgeWarm &&
			ag.Footprint.CompactCount == nil &&
			ag.Footprint.FillRatio == nil
	})
}

// TestWorktreeAdapterSentinelMapping 校验 WorktreeAdapter 将 worktree 哨兵错误准确映射至 core 哨兵错误。
func TestWorktreeAdapterSentinelMapping(t *testing.T) {
	adapter := app.NewWorktreeAdapter(worktree.NewManager(""))
	ctx := context.Background()

	nonGitDir := t.TempDir()
	if adapter.IsGitRepo(nonGitDir) {
		t.Fatalf("非 Git 目录不应识别为 Git 仓库: %s", nonGitDir)
	}
	if _, err := adapter.Create(ctx, nonGitDir, "sw-1", "w1"); !errors.Is(err, core.ErrNotGitRepo) {
		t.Fatalf("非 Git 目录 Create 必须映射为 core.ErrNotGitRepo，实际: %v", err)
	}

	repoDir := initTempGitRepo(t)
	info, err := adapter.Create(ctx, repoDir, "sw-1", "w1")
	if err != nil {
		t.Fatalf("Create worktree 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(info.Dir, "dirty.txt"), []byte("wip\n"), 0o644); err != nil {
		t.Fatalf("写入脏文件失败: %v", err)
	}

	diff, err := adapter.DiffStat(ctx, info.Dir)
	if err != nil || !diff.Dirty || !slices.Contains(diff.ChangedFiles, "dirty.txt") {
		t.Fatalf("DiffStat 结果异常: diff=%+v err=%v", diff, err)
	}
	if err := adapter.Cleanup(ctx, repoDir, info.Dir, info.Branch, false); !errors.Is(err, core.ErrDirtyWorktree) {
		t.Fatalf("脏工作树 Cleanup(force=false) 必须映射为 core.ErrDirtyWorktree，实际: %v", err)
	}

	snap, err := adapter.SnapshotDirty(ctx, info.Dir, "w1")
	if err != nil || !snap.Dirty || snap.CommitSHA == "" || !strings.Contains(snap.Diff, "dirty.txt") {
		t.Fatalf("SnapshotDirty 结果异常: snap=%+v err=%v", snap, err)
	}
	if err := adapter.Cleanup(ctx, repoDir, info.Dir, info.Branch, true); err != nil {
		t.Fatalf("强制清理 worktree 失败: %v", err)
	}
}
