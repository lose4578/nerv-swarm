package app_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/api"
	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/driverbridge"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestP01FilteredReadPreservesUnreadQueueAndHTTPDMACL 端到端验证：
// 1. Worker 在 working 回合内同时有主板未读 @worker-1 (#A) 与 #design 频道 @worker-1 (#B) 排队，
//    仅调用 read(channel="#design") 后，markSeqsSeen 只精确摘除 #B，回合结束仍准确投递未读 #A（绝不吞未读）；
// 2. Worker 通过默认 NoopAuth 的 /mcp/worker 端点读取第三方私聊 dm:worker-1:worker-2 被硬拦截，
//    无过滤 read 仍可见公共频道 #design 且屏蔽第三方 DM。
func TestP01FilteredReadPreservesUnreadQueueAndHTTPDMACL(t *testing.T) {
	var (
		mu         sync.Mutex
		turnsByAg  = make(map[string][]string)
		gateByTurn = make(map[string]chan struct{})
		agentByID  = make(map[string]string)
	)
	var mockRunner *driverbridge.MockBridgeRunner

	setGate := func(agentName string, turn int) chan struct{} {
		ch := make(chan struct{})
		mu.Lock()
		gateByTurn[fmt.Sprintf("%s#%d", agentName, turn)] = ch
		mu.Unlock()
		return ch
	}
	getTurns := func(agentName string) []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), turnsByAg[agentName]...)
	}

	mockRunner = driverbridge.NewMockBridgeRunner(
		driverbridge.WithMockHarnesses([]core.HarnessCapability{
			{Name: "claude", Available: true},
		}),
		driverbridge.WithMockTurnHandler(func(ctx context.Context, handle core.SessionHandle, _ string, req core.TurnRequest, _ func(core.RunnerEvent)) error {
			mu.Lock()
			name := agentByID[handle.AgentID]
			if name == "" {
				for _, sp := range mockRunner.RecordedSpawns() {
					if sp.AgentID == handle.AgentID {
						name = sp.AgentName
						agentByID[handle.AgentID] = name
						break
					}
				}
			}
			turnsByAg[name] = append(turnsByAg[name], req.Prompt)
			turnIdx := len(turnsByAg[name])
			gate := gateByTurn[fmt.Sprintf("%s#%d", name, turnIdx)]
			mu.Unlock()

			if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}),
	)

	rt, err := app.New(context.Background(), app.Config{
		DataDir:    t.TempDir(),
		WorkDir:    t.TempDir(),
		ListenAddr: "127.0.0.1:0",
		NodeID:     "p01-node",
		Runner:     mockRunner,
	})
	if err != nil {
		t.Fatalf("初始化 Runtime 失败: %v", err)
	}
	defer rt.Close(context.Background())

	httpClient := &http.Client{Timeout: 5 * time.Second}
	var created api.SwarmResponse
	code, _, raw := doAPIJSON(t, httpClient, http.MethodPost, rt.BaseURL()+"/v1/swarms", "", api.StartSwarmRequest{
		Title: "P0-1 局部读防吞未读与 DM ACL 端到端验证",
	}, &created)
	if code != http.StatusCreated {
		t.Fatalf("创建蜂群失败: status=%d body=%s", code, string(raw))
	}
	swarmID := created.Swarm.ID
	coordHeaders := map[string]string{
		mcp.HeaderSwarm: swarmID,
		mcp.HeaderAgent: "coordinator",
		mcp.HeaderRole:  "coordinator",
	}

	// 卡住 worker-1 回合 1，派生 worker-1 / worker-2 / worker-3。
	gateW1Turn1 := setGate("worker-1", 1)
	for _, name := range []string{"worker-1", "worker-2", "worker-3"} {
		_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "agent", map[string]any{
			"action":    "spawn",
			"name":      name,
			"workspace": "inherit",
			"brief":     "负责切片 " + name,
		})
		if isErr {
			t.Fatalf("派生 %s 失败: %s", name, errMsg)
		}
	}
	waitUntil(t, 2*time.Second, "worker-1 进入回合 1", func() bool {
		return len(getTurns("worker-1")) == 1
	})
	waitUntil(t, 2*time.Second, "worker-2 与 worker-3 回到 waiting", func() bool {
		a2, e2 := rt.Store().GetAgent(context.Background(), swarmID, "worker-2")
		a3, e3 := rt.Store().GetAgent(context.Background(), swarmID, "worker-3")
		return e2 == nil && e3 == nil && a2.State == core.AgentStateWaiting && a3.State == core.AgentStateWaiting
	})

	// 查找 worker-1 的归因 MCP 端点。
	var w1MCPURL string
	for _, sp := range mockRunner.RecordedSpawns() {
		if sp.AgentName == "worker-1" {
			w1MCPURL = sp.MCPEndpointURL
			break
		}
	}
	if w1MCPURL == "" {
		t.Fatal("未找到 worker-1 的归因 MCP 端点")
	}

	// 在 worker-1 回合 1 忙碌期间，先后写入主板未读 (#A) 与 #design 频道未读 (#B)。
	_, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "@worker-1",
		"text": "@worker-1 主板关键任务-A（严禁被频道局部读吞掉）",
	})
	if isErr {
		t.Fatalf("发送主板消息 #A 失败: %s", errMsg)
	}
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathCoordinator, coordHeaders, "post", map[string]any{
		"to":   "#design",
		"text": "@worker-1 设计频道消息-B（将被局部读消费）",
	})
	if isErr {
		t.Fatalf("发送 #design 消息 #B 失败: %s", errMsg)
	}
	time.Sleep(60 * time.Millisecond)

	// worker-1 仅做局部频道读 read(channel="#design")：只摘除 #B，保留主板未读 #A！
	designRes, isErr, errMsg := httpCallTool(t, httpClient, w1MCPURL, nil, "read", map[string]any{
		"channel": "#design",
	})
	if isErr {
		t.Fatalf("worker-1 局部读 #design 失败: %s", errMsg)
	}
	if msgs, _ := designRes["messages"].([]any); len(msgs) != 1 {
		t.Fatalf("worker-1 局部读 #design 应返回 1 条消息，实际: %+v", designRes)
	}

	// 放行回合 1 -> TurnDone 转入 waiting -> 投递泵必须把未读 #A 推送给 worker-1，且不包含已读 #B！
	close(gateW1Turn1)
	waitUntil(t, 2*time.Second, "worker-1 回合 1 结束后收到未被吞掉的主板消息 #A", func() bool {
		return len(getTurns("worker-1")) == 2
	})
	turn2 := getTurns("worker-1")[1]
	if !strings.Contains(turn2, "主板关键任务-A") {
		t.Fatalf("局部读吞掉了主板未读消息 #A！实际第 2 回合帧:\n%s", turn2)
	}
	if strings.Contains(turn2, "设计频道消息-B") {
		t.Fatalf("已被局部读精准摘除的消息 #B 不应重复投递！实际第 2 回合帧:\n%s", turn2)
	}

	// ---------- 验证默认 NoopAuth 下 /mcp/worker 端点的 DM ACL ----------
	w1Headers := map[string]string{mcp.HeaderSwarm: swarmID, mcp.HeaderAgent: "worker-1", mcp.HeaderRole: "worker"}
	w3Headers := map[string]string{mcp.HeaderSwarm: swarmID, mcp.HeaderAgent: "worker-3", mcp.HeaderRole: "worker"}

	// worker-1 向 worker-2 发规范私聊（dm:worker-1:worker-2）。
	dmRes, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w1Headers, "post", map[string]any{
		"to":   "dm:worker-2",
		"text": "worker-1 与 worker-2 的绝密接口约定",
	})
	if isErr {
		t.Fatalf("worker-1 发送 dm:worker-2 失败: %s", errMsg)
	}
	if dmRes["channel"] != "dm:worker-1:worker-2" {
		t.Fatalf("期望规范键 dm:worker-1:worker-2，实际: %+v", dmRes)
	}

	// worker-2 应收到该规范私聊推送，worker-3 绝不可收到。
	waitUntil(t, 2*time.Second, "worker-2 收到来自 worker-1 的规范私聊推送", func() bool {
		return len(getTurns("worker-2")) == 2
	})
	if !strings.Contains(getTurns("worker-2")[1], "[ch:dm:worker-1:worker-2]") {
		t.Fatalf("worker-2 收到的规范私聊帧缺少 [ch:dm:worker-1:worker-2]:\n%s", getTurns("worker-2")[1])
	}
	time.Sleep(60 * time.Millisecond)
	if len(getTurns("worker-3")) != 1 {
		t.Fatalf("第三人 worker-3 不应被 worker-1↔worker-2 私聊唤醒，实际回合数=%d", len(getTurns("worker-3")))
	}

	// worker-3 通过 /mcp/worker（NoopAuth 模式）直查 dm:worker-1:worker-2 必须被拒绝！
	_, isErr, errMsg = httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w3Headers, "read", map[string]any{
		"channel": "dm:worker-1:worker-2",
	})
	if !isErr || !strings.Contains(errMsg, "无权") {
		t.Fatalf("worker-3 经 /mcp/worker 直查 dm:worker-1:worker-2 必须被拒绝，实际 isErr=%v msg=%q", isErr, errMsg)
	}

	// worker-3 无过滤读板：可见公共频道 #design，绝不可见 worker-1↔worker-2 私聊。
	w3Read, isErr, errMsg := httpCallTool(t, httpClient, rt.BaseURL()+mcp.PathWorker, w3Headers, "read", map[string]any{
		"since": 0,
		"limit": 50,
	})
	if isErr {
		t.Fatalf("worker-3 无过滤读板失败: %s", errMsg)
	}
	seenDesign := false
	for _, rawMsg := range w3Read["messages"].([]any) {
		m := rawMsg.(map[string]any)
		ch, _ := m["channel"].(string)
		if ch == "#design" {
			seenDesign = true
		}
		if strings.HasPrefix(ch, "dm:") {
			t.Fatalf("worker-3 无过滤读板泄漏了第三方私聊消息: %+v", m)
		}
	}
	if !seenDesign {
		t.Fatalf("worker-3 无过滤读板应保持公共频道 #design 跨区可见，实际: %+v", w3Read)
	}
}
