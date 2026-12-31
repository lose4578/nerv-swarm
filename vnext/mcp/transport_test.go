package mcp_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

type testRPCResp struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func postJSONRPC(t *testing.T, url string, headers map[string]string, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("构造 HTTP 请求失败: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("发送 HTTP 请求失败: %v", err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取 HTTP 响应失败: %v", err)
	}
	return resp, data
}

// TestHTTPStaticEndpointPool 验证 /mcp/worker、/mcp/coordinator、/mcp/arbiter 双栈协议、Golden SHA-256 与角色鉴权边界。
func TestHTTPStaticEndpointPool(t *testing.T) {
	var gotVerdict core.ArbiterVerdict
	env := newTestEnv(t, testEnvOpts{
		verdictHandler: func(_ context.Context, _ mcp.CallContext, v core.ArbiterVerdict) error {
			gotVerdict = v
			return nil
		},
	})
	srv := httptest.NewServer(mcp.NewHTTPHandler(env.eng))
	defer srv.Close()

	// 1. 验证 3 个静态端点的 initialize(listChanged=false) 与无状态直调 tools/list 逐字节匹配 Golden SHA-256。
	endpoints := []struct {
		path string
		role mcp.EndpointRole
	}{
		{mcp.PathWorker, mcp.RoleWorker},
		{mcp.PathCoordinator, mcp.RoleCoordinator},
		{mcp.PathArbiter, mcp.RoleArbiter},
	}
	for _, ep := range endpoints {
		// initialize 握手返回 listChanged: false。
		resp, body := postJSONRPC(t, srv.URL+ep.path, map[string]string{
			mcp.HeaderSwarm: env.swarmID,
			mcp.HeaderAgent: "agent-" + string(ep.role),
			mcp.HeaderRole:  string(ep.role),
		}, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s initialize 状态码异常: %d %s", ep.path, resp.StatusCode, body)
		}
		var initResp testRPCResp
		if err := json.Unmarshal(body, &initResp); err != nil {
			t.Fatalf("解析 initialize 响应失败: %v", err)
		}
		var initResult struct {
			Capabilities struct {
				Tools struct {
					ListChanged bool `json:"listChanged"`
				} `json:"tools"`
			} `json:"capabilities"`
		}
		if err := json.Unmarshal(initResp.Result, &initResult); err != nil {
			t.Fatalf("解析 initialize result 失败: %v", err)
		}
		if initResult.Capabilities.Tools.ListChanged {
			t.Fatalf("受管静态端点 %s 必须声明 listChanged=false", ep.path)
		}

		// notifications/initialized 返回 202。
		nResp, _ := postJSONRPC(t, srv.URL+ep.path, nil, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
		if nResp.StatusCode != http.StatusAccepted {
			t.Fatalf("%s notification 应返回 202，实际 %d", ep.path, nResp.StatusCode)
		}

		// 无状态直调 tools/list，与 EndpointGoldenDigest 严格一致。
		_, listBody := postJSONRPC(t, srv.URL+ep.path, map[string]string{
			mcp.HeaderSwarm: env.swarmID,
		}, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
		var listResp testRPCResp
		if err := json.Unmarshal(listBody, &listResp); err != nil {
			t.Fatalf("解析 tools/list 响应失败: %v", err)
		}
		sum := sha256.Sum256(listResp.Result)
		gotDigest := hex.EncodeToString(sum[:])
		wantDigest, _ := mcp.EndpointGoldenDigest(ep.role)
		if gotDigest != wantDigest {
			t.Fatalf("端点 %s tools/list 哈希漂移: got=%s want=%s", ep.path, gotDigest, wantDigest)
		}
	}

	// 2. 验证角色头越权拦截（403）与工具白名单硬拦（-32003）。
	forbidResp, _ := postJSONRPC(t, srv.URL+mcp.PathCoordinator, map[string]string{
		mcp.HeaderSwarm: env.swarmID,
		mcp.HeaderAgent: "w1",
		mcp.HeaderRole:  "worker",
	}, `{"jsonrpc":"2.0","id":3,"method":"tools/list"}`)
	if forbidResp.StatusCode != http.StatusForbidden {
		t.Fatalf("worker 冒充访问 /mcp/coordinator 必须返回 403，实际 %d", forbidResp.StatusCode)
	}

	_, workerDebateBody := postJSONRPC(t, srv.URL+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: env.swarmID,
		mcp.HeaderAgent: "w1",
		mcp.HeaderRole:  "worker",
	}, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"debate","arguments":{"topic":"越权辩论"}}}`)
	var wdResp testRPCResp
	_ = json.Unmarshal(workerDebateBody, &wdResp)
	if wdResp.Error == nil || wdResp.Error.Code != -32003 {
		t.Fatalf("Worker 端点调用 debate 必须报 -32003，实际: %s", workerDebateBody)
	}

	_, arbiterPostBody := postJSONRPC(t, srv.URL+mcp.PathArbiter, map[string]string{
		mcp.HeaderSwarm: env.swarmID,
		mcp.HeaderAgent: "arbiter-1",
		mcp.HeaderRole:  "arbiter",
	}, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"post","arguments":{"text":"越权写板"}}}`)
	var apResp testRPCResp
	_ = json.Unmarshal(arbiterPostBody, &apResp)
	if apResp.Error == nil || apResp.Error.Code != -32003 {
		t.Fatalf("Arbiter 端点物理封死写操作，调用 post 必须报 -32003，实际: %s", arbiterPostBody)
	}

	// 3. 验证 HTTP 归因头绑定：Worker 发帖、Arbiter 查 guide:// + 提交 verdict。
	_, postBody := postJSONRPC(t, srv.URL+mcp.PathWorker, map[string]string{
		mcp.HeaderSwarm: env.swarmID,
		mcp.HeaderAgent: "parser",
		mcp.HeaderRole:  "worker",
	}, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"post","arguments":{"text":"@coordinator 进展同步"}}}`)
	var pResp testRPCResp
	_ = json.Unmarshal(postBody, &pResp)
	if pResp.Error != nil {
		t.Fatalf("HTTP Worker post 失败: %s", postBody)
	}
	res, _ := env.store.ReadMessages(context.Background(), core.ReadMessagesQuery{SwarmID: env.swarmID, Tail: 1})
	if len(res.Messages) != 1 || res.Messages[0].SenderName != "parser" {
		t.Fatalf("HTTP 归因头应将发言者绑定为 parser，实际: %+v", res.Messages)
	}

	_, vBody := postJSONRPC(t, srv.URL+mcp.PathArbiter, map[string]string{
		mcp.HeaderSwarm: env.swarmID,
		mcp.HeaderAgent: "fresh-arbiter",
		mcp.HeaderRole:  "arbiter",
	}, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"verdict","arguments":{"decision":"nudge","reason":"单点遗漏","nudge_text":"检查空切片边界"}}}`)
	var vResp testRPCResp
	_ = json.Unmarshal(vBody, &vResp)
	if vResp.Error != nil || gotVerdict.Decision != core.ArbiterDecisionNudge {
		t.Fatalf("HTTP Arbiter verdict 失败: body=%s verdict=%+v", vBody, gotVerdict)
	}

	// 4. 验证可插拔 Authenticator 401 拒绝。
	deniedEnv := newTestEnv(t, testEnvOpts{
		auth: stubDenyAuth{},
	})
	deniedSrv := httptest.NewServer(mcp.NewHTTPHandler(deniedEnv.eng))
	defer deniedSrv.Close()
	unauthResp, _ := postJSONRPC(t, deniedSrv.URL+mcp.PathWorker, nil, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("认证器拒绝时必须返回 401，实际 %d", unauthResp.StatusCode)
	}
}

type stubDenyAuth struct{}

func (stubDenyAuth) Authenticate(context.Context, core.AuthMetadata) (core.Actor, error) {
	return core.Actor{}, core.ErrUnauthenticated
}

// TestStdioPreSwarmUnlockFlowAndCustomClient 验证 Stdio 未建群 1 工具 -> nerv(start) 推送 list_changed -> 解锁 8 工具，以及可注入 RPC 客户端。
func TestStdioPreSwarmUnlockFlowAndCustomClient(t *testing.T) {
	t.Run("直连本机 Engine 完整解锁闭环", func(t *testing.T) {
		store := newMemStore()
		runner := newFakeRunner()
		workDir := t.TempDir()
		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         runner,
			DefaultWorkDir: workDir,
			DefaultHarness: "claude",
		})
		if err != nil {
			t.Fatalf("创建 Engine 失败: %v", err)
		}
		defer eng.Close()

		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdio(context.Background(), inR, outW, mcp.StdioOptions{
				Engine:         eng,
				DefaultWorkDir: workDir,
			})
			_ = outW.Close()
		}()
		br := bufio.NewReader(outR)
		send := func(line string) {
			t.Helper()
			if _, werr := io.WriteString(inW, line+"\n"); werr != nil {
				t.Fatalf("写入 Stdio 请求失败: %v", werr)
			}
		}
		readFrame := func() testRPCResp {
			t.Helper()
			line, rerr := br.ReadBytes('\n')
			if rerr != nil {
				t.Fatalf("读取 Stdio 输出失败: %v", rerr)
			}
			var f testRPCResp
			if uerr := json.Unmarshal(bytes.TrimSpace(line), &f); uerr != nil {
				t.Fatalf("解析 Stdio 输出帧失败: %v (line=%s)", uerr, line)
			}
			return f
		}

		var frames []testRPCResp
		send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)
		frames = append(frames, readFrame())
		send(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)
		send(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
		frames = append(frames, readFrame())
		send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"post","arguments":{"text":"未启群尝试发帖"}}}`)
		frames = append(frames, readFrame())
		send(fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"Stdio蜂群","work_dir":%q}}}`, workDir))
		frames = append(frames, readFrame(), readFrame())
		send(`{"jsonrpc":"2.0","id":5,"method":"tools/list"}`)
		frames = append(frames, readFrame())
		send(`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"post","arguments":{"text":"已解锁发帖"}}}`)
		frames = append(frames, readFrame())
		send(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"read","arguments":{"since":0}}}`)
		frames = append(frames, readFrame())
		send(`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"stop"}}}`)
		frames = append(frames, readFrame(), readFrame())
		send(`{"jsonrpc":"2.0","id":9,"method":"tools/list"}`)
		frames = append(frames, readFrame())

		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("ServeStdio 执行失败: %v", err)
		}

		// 预期帧序：
		// 0: id=1 initialize (listChanged=true)
		// 1: id=2 tools/list (pre_swarm 1 工具)
		// 2: id=3 post 未启群被拒 (-32003)
		// 3: id=4 nerv(start) 成功
		// 4: notification notifications/tools/list_changed (解锁)
		// 5: id=5 tools/list (coordinator 8 工具)
		// 6: id=6 post 成功
		// 7: id=7 read 读到刚才发帖
		// 8: id=8 nerv(stop) 成功
		// 9: notification notifications/tools/list_changed (回锁)
		// 10: id=9 tools/list (回到 pre_swarm 1 工具)
		if len(frames) != 11 {
			t.Fatalf("Stdio 输出帧数应为 11，实际 %d", len(frames))
		}

		var initRes struct {
			Capabilities struct {
				Tools struct {
					ListChanged bool `json:"listChanged"`
				} `json:"tools"`
			} `json:"capabilities"`
		}
		_ = json.Unmarshal(frames[0].Result, &initRes)
		if !initRes.Capabilities.Tools.ListChanged {
			t.Fatal("Stdio initialize 必须声明 capabilities.tools.listChanged=true")
		}

		preDigest, _ := mcp.EndpointGoldenDigest(mcp.RolePreSwarm)
		coordDigest, _ := mcp.EndpointGoldenDigest(mcp.RoleCoordinator)

		sumPre := sha256.Sum256(frames[1].Result)
		if hex.EncodeToString(sumPre[:]) != preDigest {
			t.Fatalf("未启群 tools/list 必须匹配 RolePreSwarm Golden SHA-256")
		}
		if frames[2].Error == nil || frames[2].Error.Code != -32003 {
			t.Fatalf("未启群调用 post 必须返回 -32003，实际: %+v", frames[2])
		}
		if frames[3].Error != nil {
			t.Fatalf("nerv(start) 不应报错: %+v", frames[3].Error)
		}
		if frames[4].Method != "notifications/tools/list_changed" {
			t.Fatalf("nerv(start) 后必须立即发送 notifications/tools/list_changed，实际: %+v", frames[4])
		}
		sumCoord := sha256.Sum256(frames[5].Result)
		if hex.EncodeToString(sumCoord[:]) != coordDigest {
			t.Fatalf("解锁后 tools/list 必须匹配 RoleCoordinator 9 工具 Golden SHA-256")
		}
		if frames[6].Error != nil || frames[7].Error != nil {
			t.Fatalf("解锁后 post/read 应成功执行")
		}
		if !strings.Contains(string(frames[7].Result), "已解锁发帖") {
			t.Fatalf("read 应读到解锁后发出的消息，实际: %s", frames[7].Result)
		}
		if frames[9].Method != "notifications/tools/list_changed" {
			t.Fatalf("nerv(stop) 后应发送 notifications/tools/list_changed，实际: %+v", frames[9])
		}
		sumRelock := sha256.Sum256(frames[10].Result)
		if hex.EncodeToString(sumRelock[:]) != preDigest {
			t.Fatalf("stop 后 tools/list 应回到 1 工具 pre_swarm")
		}
	})

	t.Run("注入自定义 StdioClient 转发后端", func(t *testing.T) {
		var (
			callsMu sync.Mutex
			calls   []string
		)
		customClient := stubStdioClient(func(_ context.Context, call mcp.CallContext, toolName string, _ json.RawMessage) (any, error) {
			callsMu.Lock()
			calls = append(calls, fmt.Sprintf("%s@%s:%s", toolName, call.Role, call.SwarmID))
			callsMu.Unlock()
			if toolName == "nerv" {
				return map[string]any{"swarm_id": "remote-swarm-99", "status": "active"}, nil
			}
			return map[string]any{"ok": true, "swarm_id": call.SwarmID}, nil
		})

		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdio(context.Background(), inR, outW, mcp.StdioOptions{
				Client: customClient,
			})
			_ = outW.Close()
		}()
		br := bufio.NewReader(outR)

		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start"}}}`+"\n")
		line1, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 nerv(start) 响应失败: %v", err)
		}
		line2, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 list_changed 通知失败: %v", err)
		}
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"agent","arguments":{"action":"status"}}}`+"\n")
		line3, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 agent(status) 响应失败: %v", err)
		}
		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("自定义 Client ServeStdio 失败: %v", err)
		}
		outStr := line1 + line2 + line3
		callsMu.Lock()
		gotCalls := append([]string(nil), calls...)
		callsMu.Unlock()
		wantCalls := []string{"nerv@pre_swarm:", "agent@coordinator:remote-swarm-99"}
		if strings.Join(gotCalls, ",") != strings.Join(wantCalls, ",") {
			t.Fatalf("自定义 StdioClient 调用轨迹不匹配: got=%v want=%v", gotCalls, wantCalls)
		}
		if !strings.Contains(outStr, `"notifications/tools/list_changed"`) {
			t.Fatalf("自定义 Client 启动蜂群后必须发出 list_changed 通知，输出:\n%s", outStr)
		}
	})

	t.Run("大帧超过 64KB 正常收发（无 bufio.Scanner 截断陷阱）", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{})
		bigText := strings.Repeat("A", 70*1024)
		line, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      "post",
				"arguments": map[string]any{"text": bigText},
			},
		})
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdio(context.Background(), inR, outW, mcp.StdioOptions{
				Engine:         env.eng,
				InitialSwarmID: env.swarmID,
			})
			_ = outW.Close()
		}()
		br := bufio.NewReader(outR)
		if _, err := inW.Write(append(line, '\n')); err != nil {
			t.Fatalf("写入 70KB 帧失败: %v", err)
		}
		respLine, err := br.ReadBytes('\n')
		if err != nil {
			t.Fatalf("读取 70KB 帧响应失败: %v", err)
		}
		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("70KB 单行 JSON-RPC 帧不应被截断或报错: %v", err)
		}
		var resp testRPCResp
		if err := json.Unmarshal(bytes.TrimSpace(respLine), &resp); err != nil {
			t.Fatalf("解析 70KB 帧响应失败: %v", err)
		}
		if resp.Error != nil {
			t.Fatalf("70KB 发帖不应返回 JSON-RPC 错误: %+v", resp.Error)
		}
		var callRes struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		}
		if err := json.Unmarshal(resp.Result, &callRes); err != nil || callRes.IsError || len(callRes.Content) == 0 {
			t.Fatalf("解析 70KB tools/call 结果失败: %s", string(respLine))
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(callRes.Content[0].Text), &payload); err != nil {
			t.Fatalf("解析 70KB 发帖负载失败: %v", err)
		}
		if payload["spilled"] != true || !strings.HasPrefix(fmt.Sprint(payload["spilled_uri"]), "artifact://") {
			t.Fatalf("70KB 发帖应成功并自动 Spill，实际: %v", payload)
		}
	})
}

type stubStdioClient func(ctx context.Context, call mcp.CallContext, toolName string, rawArgs json.RawMessage) (any, error)

func (f stubStdioClient) InvokeTool(ctx context.Context, call mcp.CallContext, toolName string, rawArgs json.RawMessage) (any, error) {
	return f(ctx, call, toolName, rawArgs)
}

type stubTokenAuth struct {
	wantToken string
}

func (a stubTokenAuth) Authenticate(_ context.Context, meta core.AuthMetadata) (core.Actor, error) {
	if strings.TrimSpace(meta.Token) != a.wantToken {
		return core.Actor{}, core.ErrUnauthenticated
	}
	name := strings.TrimSpace(meta.ActorHint)
	if name == "" {
		name = "coordinator"
	}
	return core.Actor{
		ID:      name,
		Kind:    core.ActorKindHuman,
		OwnerID: "tenant-alpha",
		Name:    name,
	}, nil
}

// TestHTTPAttributedSessionTokenRoutingAndEnforcement 验证 P0-1 零头依赖路径归因 /mcp/a/{token}/{role}、
// Golden SHA-256 零漂移、角色越权 403 硬拒、agent(spawn)/agent(kill) 令牌生命周期及并发竞态安全。
func TestHTTPAttributedSessionTokenRoutingAndEnforcement(t *testing.T) {
	var (
		gotVerdictMu   sync.Mutex
		gotVerdictCall mcp.CallContext
		gotVerdict     core.ArbiterVerdict
	)
	// 即使装配严格拒绝空头的认证器，受管归因路径令牌仍应不依赖任何 HTTP 头完成归因认证。
	env := newTestEnv(t, testEnvOpts{
		auth: stubDenyAuth{},
		verdictHandler: func(_ context.Context, call mcp.CallContext, v core.ArbiterVerdict) error {
			gotVerdictMu.Lock()
			gotVerdictCall = call
			gotVerdict = v
			gotVerdictMu.Unlock()
			return nil
		},
	})
	srv := httptest.NewServer(mcp.NewHTTPHandler(env.eng))
	defer srv.Close()

	// 1. 通过 agent(spawn) 派生受管 Worker，核验 SpawnRequest.MCPEndpointURL 自动带上 /mcp/a/<token>/worker。
	spawnRaw, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "w-zero-hdr",
		"brief": "验证零头归因工具闭环"
	}`))
	if err != nil {
		t.Fatalf("agent(spawn) 失败: %v", err)
	}
	if len(spawnRaw.(map[string]any)["agents"].([]map[string]any)) != 1 {
		t.Fatalf("期望派生 1 名 Worker，实际: %v", spawnRaw)
	}

	env.runner.mu.Lock()
	if len(env.runner.spawned) != 1 {
		env.runner.mu.Unlock()
		t.Fatalf("期望 Runner.Spawn 被调用 1 次，实际 %d", len(env.runner.spawned))
	}
	spawnedURL := env.runner.spawned[0].MCPEndpointURL
	env.runner.mu.Unlock()

	if !strings.Contains(spawnedURL, mcp.PathAttributedPrefix) || !strings.HasSuffix(spawnedURL, "/worker") {
		t.Fatalf("agent(spawn) 必须为 Worker 分配 /mcp/a/<token>/worker 归因 URL，实际: %q", spawnedURL)
	}
	workerAttrPath := spawnedURL[strings.Index(spawnedURL, mcp.PathAttributedPrefix):]
	workerToken := strings.TrimSuffix(strings.TrimPrefix(workerAttrPath, mcp.PathAttributedPrefix), "/worker")

	// 2. 零头访问 /mcp/a/<token>/worker：tools/list 逐字节匹配 RoleWorker Golden SHA-256。
	listResp, listBody := postJSONRPC(t, srv.URL+workerAttrPath, nil, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("归因路径 tools/list 状态码异常: %d %s", listResp.StatusCode, listBody)
	}
	var lr testRPCResp
	if err := json.Unmarshal(listBody, &lr); err != nil {
		t.Fatalf("解析 tools/list 响应失败: %v", err)
	}
	sum := sha256.Sum256(lr.Result)
	wantWorkerDigest, _ := mcp.EndpointGoldenDigest(mcp.RoleWorker)
	if hex.EncodeToString(sum[:]) != wantWorkerDigest {
		t.Fatalf("归因路径 Worker tools/list Golden SHA-256 发生漂移")
	}

	// 3. 即使附带伪造请求头，服务端仍严格以令牌绑定身份为准，全工具零头调通。
	postResp, postBody := postJSONRPC(t, srv.URL+workerAttrPath, map[string]string{
		mcp.HeaderSwarm: "spoof-swarm",
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"post","arguments":{"text":"@coordinator 零头归因发帖成功"}}}`)
	if postResp.StatusCode != http.StatusOK {
		t.Fatalf("归因 Worker 发帖状态码异常: %d %s", postResp.StatusCode, postBody)
	}
	var pr testRPCResp
	_ = json.Unmarshal(postBody, &pr)
	if pr.Error != nil || strings.Contains(string(pr.Result), `"isError":true`) {
		t.Fatalf("归因 Worker 零头 post 应成功，实际: %s", postBody)
	}

	readMsgs, _ := env.store.ReadMessages(context.Background(), core.ReadMessagesQuery{SwarmID: env.swarmID, Tail: 1})
	if len(readMsgs.Messages) != 1 || readMsgs.Messages[0].SenderName != "w-zero-hdr" || readMsgs.Messages[0].SwarmID != env.swarmID {
		t.Fatalf("归因令牌应将消息严格归属至 %s/w-zero-hdr，实际: %+v", env.swarmID, readMsgs.Messages)
	}

	_, statusBody := postJSONRPC(t, srv.URL+workerAttrPath, nil, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent","arguments":{"action":"status"}}}`)
	if strings.Contains(string(statusBody), `"isError":true`) || !strings.Contains(string(statusBody), env.swarmID) {
		t.Fatalf("归因 Worker 零头调用 agent(status) 应成功，实际: %s", statusBody)
	}

	// 4. 越权路径硬拒 403：Worker token 访问 /coordinator 或 /arbiter 均返回 HTTP 403。
	for _, forbiddenPath := range []string{
		mcp.AttributedHTTPPath(workerToken, mcp.RoleCoordinator),
		mcp.AttributedHTTPPath(workerToken, mcp.RoleArbiter),
		mcp.AttributedHTTPPath("nonexistent-token-000", mcp.RoleWorker),
	} {
		resp, _ := postJSONRPC(t, srv.URL+forbiddenPath, nil, `{"jsonrpc":"2.0","id":4,"method":"tools/list"}`)
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("越权或无效归因路径 %s 必须返回 HTTP 403，实际 %d", forbiddenPath, resp.StatusCode)
		}
	}
	for _, badPath := range []string{"/mcp/a//worker", "/mcp/a/" + workerToken + "/unknown", "/mcp/a/" + workerToken + "/worker/extra"} {
		resp, _ := postJSONRPC(t, srv.URL+badPath, nil, `{"jsonrpc":"2.0","id":5,"method":"tools/list"}`)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("非法路径 %s 应返回 HTTP 404，实际 %d", badPath, resp.StatusCode)
		}
	}

	// 5. Verifier 绑定可访问 /worker 路径，不可访问 /coordinator 或 /arbiter。
	verTok := env.eng.RegisterSessionToken(mcp.SessionBinding{
		SwarmID:   env.swarmID,
		AgentName: "ver-1",
		Role:      core.AgentRoleVerifier,
		OwnerID:   "owner-v",
	})
	verResp, verBody := postJSONRPC(t, srv.URL+mcp.AttributedHTTPPath(verTok, mcp.RoleWorker), nil,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"read","arguments":{"since":0}}}`)
	if verResp.StatusCode != http.StatusOK || strings.Contains(string(verBody), `"isError":true`) {
		t.Fatalf("Verifier 归因令牌调用 /worker 应成功: %d %s", verResp.StatusCode, verBody)
	}
	verBadResp, _ := postJSONRPC(t, srv.URL+mcp.AttributedHTTPPath(verTok, mcp.RoleArbiter), nil, `{"jsonrpc":"2.0","id":7,"method":"tools/list"}`)
	if verBadResp.StatusCode != http.StatusForbidden {
		t.Fatalf("Verifier 令牌越权访问 /arbiter 必须返回 403，实际 %d", verBadResp.StatusCode)
	}

	// 6. Fresh Arbiter 归因令牌零头调通 verdict，彻底根治 "未找到等待中的裁判会话 /arbiter"。
	arbTok := env.eng.RegisterSessionToken(mcp.SessionBinding{
		SwarmID:   env.swarmID,
		AgentName: "arbiter-9d35e2",
		Role:      core.AgentRoleArbiter,
		OwnerID:   "owner-arb",
	})
	arbPath := mcp.AttributedHTTPPath(arbTok, mcp.RoleArbiter)
	arbListResp, arbListBody := postJSONRPC(t, srv.URL+arbPath, nil, `{"jsonrpc":"2.0","id":8,"method":"tools/list"}`)
	if arbListResp.StatusCode != http.StatusOK {
		t.Fatalf("Arbiter 归因路径 tools/list 失败: %d %s", arbListResp.StatusCode, arbListBody)
	}
	var alr testRPCResp
	_ = json.Unmarshal(arbListBody, &alr)
	arbSum := sha256.Sum256(alr.Result)
	wantArbDigest, _ := mcp.EndpointGoldenDigest(mcp.RoleArbiter)
	if hex.EncodeToString(arbSum[:]) != wantArbDigest {
		t.Fatalf("归因路径 Arbiter tools/list Golden SHA-256 发生漂移")
	}

	arbVerdictResp, arbVerdictBody := postJSONRPC(t, srv.URL+arbPath, nil,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"verdict","arguments":{"decision":"replace_with_ground_truth","reason":"脏工作树进程异常退出","replace_base":"snapshot","ground_truth_brief":"基于快照接续完成任务"}}}`)
	if arbVerdictResp.StatusCode != http.StatusOK || strings.Contains(string(arbVerdictBody), `"isError":true`) {
		t.Fatalf("Arbiter 归因路径零头提交 verdict 应成功: %d %s", arbVerdictResp.StatusCode, arbVerdictBody)
	}
	gotVerdictMu.Lock()
	if gotVerdictCall.SwarmID != env.swarmID || gotVerdictCall.AgentName != "arbiter-9d35e2" || gotVerdictCall.Actor.OwnerID != "owner-arb" || gotVerdict.Decision != core.ArbiterDecisionReplaceWithGroundTruth {
		gotVerdictMu.Unlock()
		t.Fatalf("Arbiter 归因回调上下文不符合预期: call=%+v verdict=%+v", gotVerdictCall, gotVerdict)
	}
	gotVerdictMu.Unlock()

	arbCrossResp, _ := postJSONRPC(t, srv.URL+mcp.AttributedHTTPPath(arbTok, mcp.RoleWorker), nil, `{"jsonrpc":"2.0","id":10,"method":"tools/list"}`)
	if arbCrossResp.StatusCode != http.StatusForbidden {
		t.Fatalf("Arbiter 令牌越权访问 /worker 必须返回 403，实际 %d", arbCrossResp.StatusCode)
	}

	// RevokeSessionToken 后立即失效返回 403。
	env.eng.RevokeSessionToken(arbTok)
	revokedArbResp, _ := postJSONRPC(t, srv.URL+arbPath, nil, `{"jsonrpc":"2.0","id":11,"method":"tools/list"}`)
	if revokedArbResp.StatusCode != http.StatusForbidden {
		t.Fatalf("吊销后的 Arbiter 令牌必须返回 403，实际 %d", revokedArbResp.StatusCode)
	}

	// 7. agent(kill) 自动吊销对应 Worker 的归因令牌。
	if _, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "agent", json.RawMessage(`{"action":"kill","name":"w-zero-hdr"}`)); err != nil {
		t.Fatalf("agent(kill) 失败: %v", err)
	}
	killedWorkerResp, _ := postJSONRPC(t, srv.URL+workerAttrPath, nil, `{"jsonrpc":"2.0","id":12,"method":"tools/list"}`)
	if killedWorkerResp.StatusCode != http.StatusForbidden {
		t.Fatalf("agent(kill) 后原 Worker 归因令牌必须立即失效返回 403，实际 %d", killedWorkerResp.StatusCode)
	}

	// 8. 并发注册/访问/吊销竞态验证。
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tok := env.eng.RegisterSessionToken(mcp.SessionBinding{
				SwarmID:   env.swarmID,
				AgentName: fmt.Sprintf("race-w-%d", idx),
				Role:      core.AgentRoleWorker,
				OwnerID:   "local",
			})
			p := srv.URL + mcp.AttributedHTTPPath(tok, mcp.RoleWorker)
			r, _ := postJSONRPC(t, p, nil, `{"jsonrpc":"2.0","id":1,"method":"ping"}`)
			if r.StatusCode != http.StatusOK {
				t.Errorf("并发归因令牌 ping 应返回 200，实际 %d", r.StatusCode)
			}
			env.eng.RevokeSessionToken(tok)
			r2, _ := postJSONRPC(t, p, nil, `{"jsonrpc":"2.0","id":2,"method":"ping"}`)
			if r2.StatusCode != http.StatusForbidden {
				t.Errorf("并发吊销后 ping 应返回 403，实际 %d", r2.StatusCode)
			}
		}(i)
	}
	wg.Wait()
}

// TestHTTPCoordinatorNervWhitelistAndGoldenSchema 验证 P1-5：HTTP /mcp/coordinator 允许调用 nerv，
// 且 tools/list 静态 6 工具 Schema 与 Golden SHA-256 保持零漂移。
func TestHTTPCoordinatorNervWhitelistAndGoldenSchema(t *testing.T) {
	store := newMemStore()
	workDir := t.TempDir()
	eng, err := mcp.NewEngine(mcp.Config{
		Store:          store,
		Runner:         newFakeRunner(),
		DefaultWorkDir: workDir,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	defer eng.Close()

	srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
	defer srv.Close()

	// 1. /mcp/coordinator 的 tools/list 保持 9 工具冻结 Schema（含 nerv）与 Golden SHA-256，确保解锁后仍可调用 nerv(status|stop)。
	_, listBody := postJSONRPC(t, srv.URL+mcp.PathCoordinator, map[string]string{
		mcp.HeaderRole: "coordinator",
	}, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	var listResp testRPCResp
	_ = json.Unmarshal(listBody, &listResp)
	sum := sha256.Sum256(listResp.Result)
	wantDigest, _ := mcp.EndpointGoldenDigest(mcp.RoleCoordinator)
	if hex.EncodeToString(sum[:]) != wantDigest {
		t.Fatalf("/mcp/coordinator tools/list Golden SHA-256 不得漂移")
	}
	if !strings.Contains(string(listResp.Result), `"name":"nerv"`) {
		t.Fatalf("/mcp/coordinator 9 工具列表必须保留 nerv 以便调用 nerv(status|stop)")
	}

	// 2. 通过 HTTP /mcp/coordinator 调 nerv(start) / nerv(status) / nerv(attach) / nerv(stop) 全部放行。
	_, startBody := postJSONRPC(t, srv.URL+mcp.PathCoordinator, map[string]string{
		mcp.HeaderRole: "coordinator",
	}, fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"HTTP主控蜂群","work_dir":%q}}}`, workDir))
	var startResp testRPCResp
	_ = json.Unmarshal(startBody, &startResp)
	if startResp.Error != nil || strings.Contains(string(startResp.Result), `"isError":true`) {
		t.Fatalf("HTTP /mcp/coordinator 调用 nerv(start) 应放行成功，实际: %s", startBody)
	}
	var startCallRes struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	_ = json.Unmarshal(startResp.Result, &startCallRes)
	var startPayload map[string]any
	_ = json.Unmarshal([]byte(startCallRes.Content[0].Text), &startPayload)
	swarmID, _ := startPayload["swarm_id"].(string)
	if swarmID == "" {
		t.Fatalf("nerv(start) 应返回非空 swarm_id，实际: %s", startBody)
	}

	_, statusBody := postJSONRPC(t, srv.URL+mcp.PathCoordinator, map[string]string{
		mcp.HeaderRole:  "coordinator",
		mcp.HeaderSwarm: swarmID,
	}, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"status"}}}`)
	if strings.Contains(string(statusBody), `"error":`) || strings.Contains(string(statusBody), `"isError":true`) || !strings.Contains(string(statusBody), swarmID) {
		t.Fatalf("HTTP /mcp/coordinator 调用 nerv(status) 应成功，实际: %s", statusBody)
	}

	_, stopBody := postJSONRPC(t, srv.URL+mcp.PathCoordinator, map[string]string{
		mcp.HeaderRole:  "coordinator",
		mcp.HeaderSwarm: swarmID,
	}, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"stop"}}}`)
	var stopResp testRPCResp
	_ = json.Unmarshal(stopBody, &stopResp)
	if stopResp.Error != nil || strings.Contains(string(stopResp.Result), `"isError":true`) {
		t.Fatalf("HTTP /mcp/coordinator 调用 nerv(stop) 应成功，实际: %s", stopBody)
	}
	var stopCallRes struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	_ = json.Unmarshal(stopResp.Result, &stopCallRes)
	var stopPayload map[string]any
	_ = json.Unmarshal([]byte(stopCallRes.Content[0].Text), &stopPayload)
	if stopPayload["status"] != string(core.SwarmStatusStopped) {
		t.Fatalf("nerv(stop) 返回状态应为 stopped，实际: %+v", stopPayload)
	}

	// 3. Worker 与 Arbiter 端点仍严格封死 nerv 工具（返回 -32003）。
	for _, ep := range []string{mcp.PathWorker, mcp.PathArbiter} {
		_, denyBody := postJSONRPC(t, srv.URL+ep, nil,
			`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"status"}}}`)
		var denyResp testRPCResp
		_ = json.Unmarshal(denyBody, &denyResp)
		if denyResp.Error == nil || denyResp.Error.Code != -32003 {
			t.Fatalf("端点 %s 严禁调用 nerv，应返回 -32003，实际: %s", ep, denyBody)
		}
	}
}

// TestServeStdioProxyEndToEnd 验证 P0-5 ServeStdioProxy 对真实 httptest.Server 的 1→6→1 全流程代理、
// Bearer 认证头透传、默认 work_dir 注入以及与唯一 serve 实例共享实时 EventBus（消除双脑割裂）。
func TestServeStdioProxyEndToEnd(t *testing.T) {
	t.Run("全流程 1→6→1 解锁代理与实时 wait 零割裂唤醒", func(t *testing.T) {
		store := newMemStore()
		serveWorkDir := t.TempDir()
		proxyWorkDir := t.TempDir()

		eng, err := mcp.NewEngine(mcp.Config{
			Store:          store,
			Runner:         newFakeRunner(),
			Authenticator:  stubTokenAuth{wantToken: "proxy-secret"},
			DefaultWorkDir: serveWorkDir,
			DefaultHarness: "claude",
			WaitTimeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("创建远端 Engine 失败: %v", err)
		}
		defer eng.Close()

		srv := httptest.NewServer(mcp.NewHTTPHandler(eng))
		defer srv.Close()

		inR, inW := io.Pipe()
		outR, outW := io.Pipe()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		proxyErrCh := make(chan error, 1)
		go func() {
			proxyErrCh <- mcp.ServeStdioProxy(ctx, inR, outW, mcp.StdioProxyConfig{
				BaseURL:   srv.URL,
				AuthToken: "proxy-secret",
				WorkDir:   proxyWorkDir,
			})
			_ = outW.Close()
		}()

		outReader := bufio.NewReader(outR)
		sendLine := func(line string) {
			t.Helper()
			if _, werr := io.WriteString(inW, line+"\n"); werr != nil {
				t.Fatalf("写入 Stdio 代理输入失败: %v", werr)
			}
		}
		readFrame := func() testRPCResp {
			t.Helper()
			line, rerr := outReader.ReadBytes('\n')
			if rerr != nil {
				t.Fatalf("读取 Stdio 代理输出失败: %v", rerr)
			}
			var f testRPCResp
			if uerr := json.Unmarshal(bytes.TrimSpace(line), &f); uerr != nil {
				t.Fatalf("解析 Stdio 代理帧失败: %v (raw=%s)", uerr, line)
			}
			return f
		}

		// 1. initialize(listChanged=true) + 未启群 1 工具 pre_swarm + 拦截 post。
		sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`)
		fInit := readFrame()
		if !strings.Contains(string(fInit.Result), `"listChanged":true`) {
			t.Fatalf("ServeStdioProxy initialize 应声明 listChanged=true，实际: %s", fInit.Result)
		}

		sendLine(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
		fPreList := readFrame()
		preDigest, _ := mcp.EndpointGoldenDigest(mcp.RolePreSwarm)
		preSum := sha256.Sum256(fPreList.Result)
		if hex.EncodeToString(preSum[:]) != preDigest {
			t.Fatalf("ServeStdioProxy 未启群 tools/list 必须匹配 RolePreSwarm Golden SHA-256")
		}

		sendLine(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"post","arguments":{"text":"未启群尝试"}}}`)
		fBlocked := readFrame()
		if fBlocked.Error == nil || fBlocked.Error.Code != -32003 {
			t.Fatalf("未启群调用 post 必须被拒(-32003)，实际: %+v", fBlocked)
		}

		// 2. nerv(start) 透传至 serve /mcp/coordinator，自动带入 cfg.WorkDir 并推送 list_changed 解锁 6 工具。
		sendLine(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"代理统一蜂群"}}}`)
		fStart := readFrame()
		if fStart.Error != nil || strings.Contains(string(fStart.Result), `"isError":true`) {
			t.Fatalf("代理 nerv(start) 失败: %+v", fStart)
		}
		fUnlockNotify := readFrame()
		if fUnlockNotify.Method != "notifications/tools/list_changed" {
			t.Fatalf("nerv(start) 后必须立即发送 notifications/tools/list_changed，实际: %+v", fUnlockNotify)
		}

		var startCallRes struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		}
		_ = json.Unmarshal(fStart.Result, &startCallRes)
		var startPayload map[string]any
		_ = json.Unmarshal([]byte(startCallRes.Content[0].Text), &startPayload)
		swarmID, _ := startPayload["swarm_id"].(string)
		if swarmID == "" || startPayload["work_dir"] != proxyWorkDir {
			t.Fatalf("代理 nerv(start) 应透传 proxyWorkDir=%q 并返回 swarm_id，实际: %+v", proxyWorkDir, startPayload)
		}

		sendLine(`{"jsonrpc":"2.0","id":5,"method":"tools/list"}`)
		fCoordList := readFrame()
		coordDigest, _ := mcp.EndpointGoldenDigest(mcp.RoleCoordinator)
		coordSum := sha256.Sum256(fCoordList.Result)
		if hex.EncodeToString(coordSum[:]) != coordDigest {
			t.Fatalf("解锁后 tools/list 必须匹配 RoleCoordinator 6 工具 Golden SHA-256")
		}

		// 3. 通过代理发帖，直接在 serve 的 store 中可见（共享唯一实例）。
		sendLine(`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"post","arguments":{"text":"来自 Stdio 代理的首帖"}}}`)
		fPost := readFrame()
		if fPost.Error != nil || strings.Contains(string(fPost.Result), `"isError":true`) {
			t.Fatalf("代理 post 失败: %+v", fPost)
		}
		head, _ := store.HeadSeq(context.Background(), swarmID)
		if head != 1 {
			t.Fatalf("serve 侧应实时可见代理发出的 seq=1，实际 head=%d", head)
		}

		// 4. 实时共享 EventBus：代理端挂起 wait(since=1)，serve 侧直接发帖 @coordinator 立即唤醒代理端。
		sendLine(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"wait","arguments":{"since":1}}}`)
		deadline := time.Now().Add(time.Second)
		for !eng.IsWaiting(swarmID, "coordinator") && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if !eng.IsWaiting(swarmID, "coordinator") {
			t.Fatal("代理 wait 调用应实时反映到 serve 侧 Engine.IsWaiting == true")
		}
		if _, err := eng.InvokeTool(context.Background(), mcp.CallContext{
			SwarmID:   swarmID,
			AgentName: "worker-live",
			Role:      mcp.RoleWorker,
			AgentRole: core.AgentRoleWorker,
		}, "post", json.RawMessage(`{"text":"@coordinator serve 侧实时唤醒消息"}`)); err != nil {
			t.Fatalf("serve 侧发帖失败: %v", err)
		}
		fWait := readFrame()
		if fWait.Error != nil || !strings.Contains(string(fWait.Result), "serve 侧实时唤醒消息") {
			t.Fatalf("代理 wait 应毫秒级被 serve 侧事件唤醒，实际: %+v", fWait)
		}

		// 5. 代理调用 read / agent(status) / recall(guide://pool) / nerv(stop) 闭环回锁。
		sendLine(`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"read","arguments":{"since":0}}}`)
		fRead := readFrame()
		if fRead.Error != nil || !strings.Contains(string(fRead.Result), "来自 Stdio 代理的首帖") {
			t.Fatalf("代理 read 失败: %+v", fRead)
		}

		sendLine(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"stop"}}}`)
		fStop := readFrame()
		if fStop.Error != nil || strings.Contains(string(fStop.Result), `"isError":true`) {
			t.Fatalf("代理 nerv(stop) 失败: %+v", fStop)
		}
		fRelockNotify := readFrame()
		if fRelockNotify.Method != "notifications/tools/list_changed" {
			t.Fatalf("nerv(stop) 后应推送 notifications/tools/list_changed，实际: %+v", fRelockNotify)
		}

		sendLine(`{"jsonrpc":"2.0","id":10,"method":"tools/list"}`)
		fFinalList := readFrame()
		finalSum := sha256.Sum256(fFinalList.Result)
		if hex.EncodeToString(finalSum[:]) != preDigest {
			t.Fatalf("nerv(stop) 后应回到 1 工具 pre_swarm Schema")
		}

		_ = inW.Close()
		if err := <-proxyErrCh; err != nil {
			t.Fatalf("ServeStdioProxy 优雅退出失败: %v", err)
		}
	})

	t.Run("nerv(attach) 附着已有蜂群与鉴权/空地址失败校验", func(t *testing.T) {
		if err := mcp.ServeStdioProxy(context.Background(), strings.NewReader(""), &bytes.Buffer{}, mcp.StdioProxyConfig{}); !errors.Is(err, core.ErrInvalidArgument) {
			t.Fatalf("空 BaseURL 必须返回 ErrInvalidArgument，实际: %v", err)
		}

		env := newTestEnv(t, testEnvOpts{
			auth: stubTokenAuth{wantToken: "good-token"},
		})
		srv := httptest.NewServer(mcp.NewHTTPHandler(env.eng))
		defer srv.Close()

		// 错误令牌调用 nerv(attach) 返回 tool error 且绝不解锁。
		var badOut bytes.Buffer
		if err := mcp.ServeStdioProxy(context.Background(),
			strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"attach"}}}`+"\n"),
			&badOut,
			mcp.StdioProxyConfig{BaseURL: srv.URL, AuthToken: "wrong-token"},
		); err != nil {
			t.Fatalf("错误令牌不应导致代理循环崩溃: %v", err)
		}
		if !strings.Contains(badOut.String(), `"isError":true`) || strings.Contains(badOut.String(), "list_changed") {
			t.Fatalf("错误令牌应返回 isError=true 且不解锁，输出: %s", badOut.String())
		}

		// 正确令牌 nerv(attach) 成功附着 env.swarmID 并解锁 8 工具。
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdioProxy(context.Background(), inR, outW, mcp.StdioProxyConfig{
				BaseURL:   srv.URL,
				AuthToken: "good-token",
			})
			_ = outW.Close()
		}()
		br := bufio.NewReader(outR)
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"attach"}}}`+"\n")
		l1, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 attach 响应失败: %v", err)
		}
		l2, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 list_changed 通知失败: %v", err)
		}
		_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"agent","arguments":{"action":"status"}}}`+"\n")
		l3, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("读取 agent(status) 响应失败: %v", err)
		}
		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("ServeStdioProxy attach 失败: %v", err)
		}
		outStr := l1 + l2 + l3
		if !strings.Contains(outStr, `"notifications/tools/list_changed"`) || !strings.Contains(outStr, env.swarmID) {
			t.Fatalf("nerv(attach) 应附着 %s 并解锁后续 agent(status)，输出:\n%s", env.swarmID, outStr)
		}
	})
}

// TestStdioWaitProgressKeepaliveAndOrdering 验证 Stdio 模式下 wait 携带 _meta.progressToken 时：
// 1. 阻塞期间按 ProgressInterval 持续发送合法的 notifications/progress（支持字符串与数字 progressToken）；
// 2. 唤醒或超时返回前严格停表并回收协程，所有 progress 通知均严格早于 tools/call 响应，零交错与数据竞争；
// 3. 未传 progressToken 或非 wait 工具绝不误发 notifications/progress。
func TestStdioWaitProgressKeepaliveAndOrdering(t *testing.T) {
	type rpcFrame struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Method  string          `json:"method,omitempty"`
		Params  json.RawMessage `json:"params,omitempty"`
		Result  json.RawMessage `json:"result,omitempty"`
		Error   *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error,omitempty"`
	}

	t.Run("字符串 progressToken 实时保活且事件唤醒后严格停表", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{waitTimeout: 3 * time.Second})
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdio(ctx, inR, outW, mcp.StdioOptions{
				Engine:           env.eng,
				InitialSwarmID:   env.swarmID,
				ProgressInterval: 15 * time.Millisecond,
			})
			_ = outW.Close()
		}()

		outReader := bufio.NewReader(outR)
		send := func(line string) {
			t.Helper()
			if _, err := io.WriteString(inW, line+"\n"); err != nil {
				t.Fatalf("写入请求失败: %v", err)
			}
		}
		readFrame := func() rpcFrame {
			t.Helper()
			line, err := outReader.ReadBytes('\n')
			if err != nil {
				t.Fatalf("读取帧失败: %v", err)
			}
			var f rpcFrame
			if uerr := json.Unmarshal(bytes.TrimSpace(line), &f); uerr != nil {
				t.Fatalf("解析帧失败: %v (raw=%s)", uerr, line)
			}
			return f
		}

		// 发起带字符串 _meta.progressToken 的 wait 请求，等待至少收到 2 次 progress 保活通知后由 Worker 结单唤醒。
		send(`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"wait","arguments":{"since":0},"_meta":{"progressToken":"pt-wait-1"}}}`)

		var progressCount int
		for progressCount < 2 {
			f := readFrame()
			if f.Method != "notifications/progress" {
				t.Fatalf("唤醒前期望 notifications/progress 通知，实际: %+v", f)
			}
			var p struct {
				ProgressToken string `json:"progressToken"`
				Progress      int    `json:"progress"`
				Message       string `json:"message"`
			}
			if err := json.Unmarshal(f.Params, &p); err != nil {
				t.Fatalf("解析 progress params 失败: %v (%s)", err, f.Params)
			}
			progressCount++
			if p.ProgressToken != "pt-wait-1" || p.Progress != progressCount || p.Message != "waiting for swarm events" {
				t.Fatalf("progress 通知内容异常: got=%+v want_progress=%d", p, progressCount)
			}
		}

		// Worker 发结单消息（故意不写 @coordinator）立即唤醒主控 wait。
		if _, err := env.eng.InvokeTool(ctx, env.workerCall("w-done"), "post", json.RawMessage(`{"text":"工作完成","done":true}`)); err != nil {
			t.Fatalf("worker 结单 post 失败: %v", err)
		}

		// 持续读帧直到拿到 id=10 的 tools/call 响应；响应之前允许有少量竞态内的 progress 帧。
		var waitResp rpcFrame
		for {
			f := readFrame()
			if f.Method == "notifications/progress" {
				continue
			}
			waitResp = f
			break
		}
		if string(waitResp.ID) != "10" || waitResp.Error != nil || !strings.Contains(string(waitResp.Result), "工作完成") {
			t.Fatalf("wait 响应异常: %+v (result=%s)", waitResp, waitResp.Result)
		}

		// 响应发出后停顿超过 3 个保活周期再发 ping，确认中间绝对没有迟到的 notifications/progress 交错写出。
		time.Sleep(55 * time.Millisecond)
		send(`{"jsonrpc":"2.0","id":11,"method":"ping"}`)
		fPing := readFrame()
		if fPing.Method != "" || string(fPing.ID) != "11" {
			t.Fatalf("wait 返回后绝不允许滞后 notifications/progress 交错写出，期望 ping 响应 id=11，实际: %+v", fPing)
		}

		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("ServeStdio 退出异常: %v", err)
		}
	})

	t.Run("数字 progressToken、无 token 及非 wait 工具行为正确", func(t *testing.T) {
		env := newTestEnv(t, testEnvOpts{waitTimeout: 60 * time.Millisecond})
		inR, inW := io.Pipe()
		outR, outW := io.Pipe()
		errCh := make(chan error, 1)
		go func() {
			errCh <- mcp.ServeStdio(context.Background(), inR, outW, mcp.StdioOptions{
				Engine:           env.eng,
				InitialSwarmID:   env.swarmID,
				ProgressInterval: 15 * time.Millisecond,
			})
			_ = outW.Close()
		}()
		br := bufio.NewReader(outR)
		send := func(line string) {
			t.Helper()
			if _, werr := io.WriteString(inW, line+"\n"); werr != nil {
				t.Fatalf("写入请求失败: %v", werr)
			}
		}
		readFrame := func() rpcFrame {
			t.Helper()
			line, rerr := br.ReadBytes('\n')
			if rerr != nil {
				t.Fatalf("读取帧失败: %v", rerr)
			}
			var f rpcFrame
			if uerr := json.Unmarshal(bytes.TrimSpace(line), &f); uerr != nil {
				t.Fatalf("解析输出帧失败: %v (line=%s)", uerr, line)
			}
			return f
		}

		// 1. 非 wait 工具即便传 progressToken 也不发 progress
		send(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read","arguments":{"since":0},"_meta":{"progressToken":99}}}`)
		f1 := readFrame()
		if string(f1.ID) != "1" || f1.Method != "" {
			t.Fatalf("首帧应直接是 id=1 响应（无 progress），实际: %+v", f1)
		}

		// 2. wait 不传 progressToken 不发 progress，正常返回 quiet
		send(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"wait","arguments":{"since":0}}}`)
		f2 := readFrame()
		if string(f2.ID) != "2" || f2.Method != "" {
			t.Fatalf("第二帧应直接是 id=2 响应（无 progress），实际: %+v", f2)
		}

		// 3. wait 传数字 progressToken 收到 progress 通知后以 quiet 结束
		send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"wait","arguments":{"since":0},"_meta":{"progressToken":42}}}`)
		var progressFrames []rpcFrame
		var last rpcFrame
		for {
			f := readFrame()
			if f.Method == "notifications/progress" {
				progressFrames = append(progressFrames, f)
				continue
			}
			last = f
			break
		}
		_ = inW.Close()
		if err := <-errCh; err != nil {
			t.Fatalf("ServeStdio 执行失败: %v", err)
		}

		if len(progressFrames) < 1 {
			t.Fatalf("id=3 wait 应至少收到 1 条数字 progressToken 保活通知")
		}
		var waitCallRes struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		}
		if err := json.Unmarshal(last.Result, &waitCallRes); err != nil || waitCallRes.IsError || len(waitCallRes.Content) == 0 {
			t.Fatalf("解析尾帧 wait 结果失败: %+v (result=%s)", last, last.Result)
		}
		if string(last.ID) != "3" || !strings.Contains(waitCallRes.Content[0].Text, `"status":"quiet"`) {
			t.Fatalf("尾帧必须为 id=3 quiet 响应，实际: %+v (text=%s)", last, waitCallRes.Content[0].Text)
		}
		for _, pf := range progressFrames {
			var p struct {
				ProgressToken int    `json:"progressToken"`
				Progress      int    `json:"progress"`
				Message       string `json:"message"`
			}
			if err := json.Unmarshal(pf.Params, &p); err != nil || p.ProgressToken != 42 || p.Progress < 1 || p.Message != "waiting for swarm events" {
				t.Fatalf("数字 progressToken 帧不合法: err=%v params=%s", err, pf.Params)
			}
		}
	})
}
