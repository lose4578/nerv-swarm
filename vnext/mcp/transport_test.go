package mcp_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/mcp"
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

// TestStdioPreSwarmUnlockFlowAndCustomClient 验证 Stdio 未建群 1 工具 -> nerv(start) 推送 list_changed -> 解锁 6 工具，以及可注入 RPC 客户端。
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

		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
			`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"post","arguments":{"text":"未启群尝试发帖"}}}`,
			fmt.Sprintf(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"Stdio蜂群","work_dir":%q}}}`, workDir),
			`{"jsonrpc":"2.0","id":5,"method":"tools/list"}`,
			`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"post","arguments":{"text":"已解锁发帖"}}}`,
			`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"read","arguments":{"since":0}}}`,
			`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"stop"}}}`,
			`{"jsonrpc":"2.0","id":9,"method":"tools/list"}`,
		}, "\n") + "\n"

		var out bytes.Buffer
		if err := mcp.ServeStdio(context.Background(), strings.NewReader(input), &out, mcp.StdioOptions{
			Engine:         eng,
			DefaultWorkDir: workDir,
		}); err != nil {
			t.Fatalf("ServeStdio 执行失败: %v", err)
		}

		// 逐行解析输出，核验所有响应与 notifications/tools/list_changed 通知顺序。
		var frames []testRPCResp
		scanner := bufio.NewReader(&out)
		for {
			line, err := scanner.ReadBytes('\n')
			if len(bytes.TrimSpace(line)) > 0 {
				var f testRPCResp
				if uerr := json.Unmarshal(line, &f); uerr != nil {
					t.Fatalf("解析 Stdio 输出帧失败: %v (line=%s)", uerr, line)
				}
				frames = append(frames, f)
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("读取 Stdio 输出失败: %v", err)
			}
		}

		// 预期帧序：
		// 0: id=1 initialize (listChanged=true)
		// 1: id=2 tools/list (pre_swarm 1 工具)
		// 2: id=3 post 未启群被拒 (-32003)
		// 3: id=4 nerv(start) 成功
		// 4: notification notifications/tools/list_changed (解锁)
		// 5: id=5 tools/list (coordinator 6 工具)
		// 6: id=6 post 成功
		// 7: id=7 read 读到刚才发帖
		// 8: id=8 nerv(stop) 成功
		// 9: notification notifications/tools/list_changed (回锁)
		// 10: id=9 tools/list (回到 pre_swarm 1 工具)
		if len(frames) != 11 {
			t.Fatalf("Stdio 输出帧数应为 11，实际 %d:\n%s", len(frames), out.String())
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
			t.Fatalf("解锁后 tools/list 必须匹配 RoleCoordinator 6 工具 Golden SHA-256")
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
		var calls []string
		customClient := stubStdioClient(func(_ context.Context, call mcp.CallContext, toolName string, _ json.RawMessage) (any, error) {
			calls = append(calls, fmt.Sprintf("%s@%s:%s", toolName, call.Role, call.SwarmID))
			if toolName == "nerv" {
				return map[string]any{"swarm_id": "remote-swarm-99", "status": "active"}, nil
			}
			return map[string]any{"ok": true, "swarm_id": call.SwarmID}, nil
		})

		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start"}}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"agent","arguments":{"action":"status"}}}`,
		}, "\n") + "\n"

		var out bytes.Buffer
		if err := mcp.ServeStdio(context.Background(), strings.NewReader(input), &out, mcp.StdioOptions{
			Client: customClient,
		}); err != nil {
			t.Fatalf("自定义 Client ServeStdio 失败: %v", err)
		}
		wantCalls := []string{"nerv@pre_swarm:", "agent@coordinator:remote-swarm-99"}
		if strings.Join(calls, ",") != strings.Join(wantCalls, ",") {
			t.Fatalf("自定义 StdioClient 调用轨迹不匹配: got=%v want=%v", calls, wantCalls)
		}
		if !strings.Contains(out.String(), `"notifications/tools/list_changed"`) {
			t.Fatalf("自定义 Client 启动蜂群后必须发出 list_changed 通知，输出:\n%s", out.String())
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
		var out bytes.Buffer
		if err := mcp.ServeStdio(context.Background(), bytes.NewReader(append(line, '\n')), &out, mcp.StdioOptions{
			Engine:         env.eng,
			InitialSwarmID: env.swarmID,
		}); err != nil {
			t.Fatalf("70KB 单行 JSON-RPC 帧不应被截断或报错: %v", err)
		}
		var resp testRPCResp
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &resp); err != nil {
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
			t.Fatalf("解析 70KB tools/call 结果失败: %s", out.String())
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
