package clitui_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	clitui "github.com/lose4578/nerv-swarm/clients/cli-tui"
)

// TestVNextLiveServeE2E 通过环境变量 NERV_LIVE_VNEXT_ADDR 驱动真实的 VNextBackend
// 跨越真实 TCP/HTTP/SSE 连接正在运行的 bin/nerv-swarm serve 进程，逐接口完成端到端契约实测。
// 本文件严格遵守单向隔离铁律：零 vnext/**、internal/**、pkg/**、sdk/**、connectrpc 导入。
func TestVNextLiveServeE2E(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_ADDR"))
	if addr == "" {
		t.Skip("未设置 NERV_LIVE_VNEXT_ADDR，跳过真进程 nerv-swarm serve 端到端联调")
	}
	repoDir := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_REPO"))
	if repoDir == "" {
		repoDir = initLiveTempGitRepo(t)
	}
	token := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_TOKEN"))
	preSeededSwarmID := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_SWARM"))
	preSeededWTAgent := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_WT_AGENT"))

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 构造独立回环直连 HTTP 客户端，用于直查 REST 原始字段、状态码、?meta=1 与原始 SSE 帧。
	rawClient := newLiveLoopbackClient(10 * time.Second)
	sseRawClient := newLiveLoopbackClient(0)
	defer rawClient.CloseIdleConnections()
	defer sseRawClient.CloseIdleConnections()

	doRaw := func(method, path string, body []byte, extraHeaders map[string]string) (*http.Response, []byte) {
		t.Helper()
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(addr, "/")+path, r)
		if err != nil {
			t.Fatalf("构造原始 HTTP 请求 %s %s 失败: %v", method, path, err)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := rawClient.Do(req)
		if err != nil {
			t.Fatalf("执行原始 HTTP 请求 %s %s 失败: %v", method, path, err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("读取 %s %s 响应体失败: %v", method, path, err)
		}
		return resp, raw
	}

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: addr,
		Token:   token,
	})

	// 1. Healthz & GetStatus（含 SwarmSummary 新增 4 字段与 PoolNode）
	if err := clitui.ProbeVNextHealthz(ctx, addr); err != nil {
		t.Fatalf("[1. Healthz] ProbeVNextHealthz 失败: %v", err)
	}
	statusResp, statusRaw := doRaw(http.MethodGet, "/v1/status", nil, nil)
	if statusResp.StatusCode != http.StatusOK {
		t.Fatalf("[1. GetStatus] 状态码=%d body=%s", statusResp.StatusCode, string(statusRaw))
	}
	var statusPayload map[string]any
	if err := json.Unmarshal(statusRaw, &statusPayload); err != nil {
		t.Fatalf("[1. GetStatus] JSON 解析失败: %v body=%s", err, string(statusRaw))
	}
	nodesRaw, ok := statusPayload["nodes"].([]any)
	if !ok || len(nodesRaw) == 0 {
		t.Fatalf("[1. GetStatus] 期望至少 1 个本机 PoolNode，实际: %s", string(statusRaw))
	}
	node0, _ := nodesRaw[0].(map[string]any)
	for _, field := range []string{"node_id", "local", "online", "os", "arch"} {
		if _, exists := node0[field]; !exists {
			t.Fatalf("[1. GetStatus] PoolNode 缺少字段 %q: %s", field, string(statusRaw))
		}
	}

	// 2. CreateSwarm（真实临时 git 仓）-> ListSwarmsWithAgents（GET /v1/swarms?include=agents）
	createdSwarm, err := backend.StartSwarm(ctx, repoDir, "真进程新建联调蜂群")
	if err != nil {
		t.Fatalf("[2. CreateSwarm] VNextBackend.StartSwarm 失败: %v", err)
	}
	if createdSwarm.SwarmID == "" || createdSwarm.Status != "active" || createdSwarm.ProjectID == "" {
		t.Fatalf("[2. CreateSwarm] 返回字段异常: %+v", createdSwarm)
	}

	// 校验 GET /v1/status 的 SwarmSummary 包含全部 4 个新增字段
	statusResp2, statusRaw2 := doRaw(http.MethodGet, "/v1/status", nil, nil)
	if statusResp2.StatusCode != http.StatusOK {
		t.Fatalf("[1b. GetStatus] 状态码=%d body=%s", statusResp2.StatusCode, string(statusRaw2))
	}
	var statusPayload2 map[string]any
	if err := json.Unmarshal(statusRaw2, &statusPayload2); err != nil {
		t.Fatalf("[1b. GetStatus] JSON 解析失败: %v", err)
	}
	swarmsInStatus, _ := statusPayload2["swarms"].([]any)
	if len(swarmsInStatus) == 0 {
		t.Fatalf("[1b. GetStatus] 创建蜂群后 swarms 不得为空: %s", string(statusRaw2))
	}
	sw0, _ := swarmsInStatus[0].(map[string]any)
	for _, field := range []string{"project_id", "working_agents", "waiting_agents", "pending_escalations"} {
		if _, exists := sw0[field]; !exists {
			t.Fatalf("[1b. GetStatus] SwarmSummary 缺少新增字段 %q: %s", field, string(statusRaw2))
		}
	}

	// 校验 GET /v1/swarms?include=agents（且确认成员为轻量态，零 worktree_diff）
	listResp, listRaw := doRaw(http.MethodGet, "/v1/swarms?include=agents", nil, nil)
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("[2. ListSwarmsWithAgents] 状态码=%d body=%s", listResp.StatusCode, string(listRaw))
	}
	var listPayload map[string]any
	if err := json.Unmarshal(listRaw, &listPayload); err != nil {
		t.Fatalf("[2. ListSwarmsWithAgents] JSON 解析失败: %v", err)
	}
	listAgents, hasAgents := listPayload["agents"].([]any)
	if !hasAgents || len(listAgents) == 0 {
		t.Fatalf("[2. ListSwarmsWithAgents] 响应缺少非空 agents 数组: %s", string(listRaw))
	}
	for _, rawAg := range listAgents {
		if m, ok := rawAg.(map[string]any); ok {
			if _, hasDiff := m["worktree_diff"]; hasDiff {
				t.Fatalf("[2. ListSwarmsWithAgents] include=agents 必须为轻量成员，不得包含 worktree_diff: %s", string(listRaw))
			}
		}
	}

	// 选取主联调目标蜂群（若外部已注入带真实 worktree/debate/arbiter/escalation 的预置群，则作为主验收群，新建群在末尾验证 StopSwarm）
	targetSwarmID := createdSwarm.SwarmID
	if preSeededSwarmID != "" {
		targetSwarmID = preSeededSwarmID
	}

	// 3. GetSwarmDetail（通过真实 VNextBackend.FetchSnapshot 校验 agents/worktree_diff/debates/arbiter_records/escalations/head）
	snap, err := backend.FetchSnapshot(ctx, targetSwarmID, repoDir)
	if err != nil {
		t.Fatalf("[3. GetSwarmDetail] VNextBackend.FetchSnapshot(%s) 失败: %v", targetSwarmID, err)
	}
	if snap.SelectedSwarmID != targetSwarmID {
		t.Fatalf("[3. GetSwarmDetail] 快照目标蜂群异常: selected=%q want=%q", snap.SelectedSwarmID, targetSwarmID)
	}
	if len(snap.Nodes) == 0 || snap.Summary.NodesOnline == 0 {
		t.Fatalf("[3. GetSwarmDetail] 节点池快照异常: nodes=%d online=%d", len(snap.Nodes), snap.Summary.NodesOnline)
	}
	if preSeededSwarmID != "" {
		if len(snap.Debates) == 0 || len(snap.Debates[0].Participants) < 2 || snap.Debates[0].Participants[0].DurationMs != 1234 {
			t.Fatalf("[3. GetSwarmDetail] debate 记录或耗时字段异常: %+v", snap.Debates)
		}
		if len(snap.ArbiterRecords) == 0 || snap.ArbiterRecords[0].EscalatedTo != "coordinator" {
			t.Fatalf("[3. GetSwarmDetail] arbiter_record 记录异常: %+v", snap.ArbiterRecords)
		}
		if len(snap.Escalations) == 0 || snap.Escalations[0].Resolved || snap.Escalations[0].EscalatedTo != "coordinator" {
			t.Fatalf("[3. GetSwarmDetail] 期望至少 1 条未解决且升格至 coordinator 的 escalation，实际 %+v", snap.Escalations)
		}
		var foundWT bool
		for _, ag := range snap.Agents {
			if ag.SwarmID == targetSwarmID && ag.Name == preSeededWTAgent {
				foundWT = true
				if ag.WorktreeDiff == nil || !ag.WorktreeDiff.Dirty || ag.WorktreeDiff.ChangedFiles != 2 || len(ag.WorktreeDiff.Files) != 2 || ag.WorktreeDiff.Insertions < 2 {
					t.Fatalf("[3. GetSwarmDetail] 真实 worktree 成员 %s 的 WorktreeDiff 映射异常: %+v (err=%q)", preSeededWTAgent, ag.WorktreeDiff, ag.WorktreeDiffError)
				}
			}
		}
		if !foundWT {
			t.Fatalf("[3. GetSwarmDetail] 未在快照中找到预置 worktree 成员 %q", preSeededWTAgent)
		}
	}

	// 4. 双路 SSE：同时开启原始 /v1/events 与 /v1/swarms/{id}/events 以及 VNextBackend.StartStream
	type rawSSEFrame struct {
		id    string
		event string
		data  string
	}
	startRawSSE := func(path string, lastEventID string) (<-chan rawSSEFrame, func()) {
		t.Helper()
		sseCtx, sseCancel := context.WithCancel(ctx)
		req, err := http.NewRequestWithContext(sseCtx, http.MethodGet, strings.TrimRight(addr, "/")+path, nil)
		if err != nil {
			sseCancel()
			t.Fatalf("构造 SSE 请求 %s 失败: %v", path, err)
		}
		req.Header.Set("Accept", "text/event-stream")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}
		resp, err := sseRawClient.Do(req)
		if err != nil {
			sseCancel()
			t.Fatalf("连接 SSE %s 失败: %v", path, err)
		}
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			sseCancel()
			t.Fatalf("SSE %s 状态码=%d body=%s", path, resp.StatusCode, string(body))
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
			resp.Body.Close()
			sseCancel()
			t.Fatalf("SSE %s Content-Type 异常: %q", path, ct)
		}
		ch := make(chan rawSSEFrame, 32)
		go func() {
			defer close(ch)
			defer resp.Body.Close()
			rd := bufio.NewReaderSize(resp.Body, 16*1024)
			var cur rawSSEFrame
			var hasData bool
			for {
				line, err := rd.ReadString('\n')
				if len(line) > 0 {
					line = strings.TrimRight(line, "\r\n")
					switch {
					case line == "":
						if hasData {
							ch <- cur
							cur = rawSSEFrame{}
							hasData = false
						}
					case strings.HasPrefix(line, ":"):
					case strings.HasPrefix(line, "id:"):
						cur.id = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
					case strings.HasPrefix(line, "event:"):
						cur.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
					case strings.HasPrefix(line, "data:"):
						if cur.data != "" {
							cur.data += "\n"
						}
						cur.data += strings.TrimSpace(strings.TrimPrefix(line, "data:"))
						hasData = true
					}
				}
				if err != nil {
					return
				}
			}
		}()
		return ch, sseCancel
	}

	globalSSECh, cancelGlobalSSE := startRawSSE("/v1/events", "")
	defer cancelGlobalSSE()
	swarmSSECh, cancelSwarmSSE := startRawSSE("/v1/swarms/"+url.PathEscape(targetSwarmID)+"/events", "")
	defer cancelSwarmSSE()

	// 同时驱动 VNextBackend.StartStream 验证双路流管理器 LIVE 与事件派发
	var (
		streamMu     sync.Mutex
		streamEvents int
		liveCh       = make(chan struct{}, 1)
		eventCh      = make(chan struct{}, 8)
	)
	stream := backend.StartStream(ctx, func(msg any) {
		s := fmt.Sprintf("%+v", msg)
		if strings.Contains(s, "live:true") {
			select {
			case liveCh <- struct{}{}:
			default:
			}
		}
		if strings.Contains(s, "source:vnext_") {
			streamMu.Lock()
			streamEvents++
			streamMu.Unlock()
			select {
			case eventCh <- struct{}{}:
			default:
			}
		}
	})
	stream.Start(targetSwarmID)
	defer stream.Close()

	select {
	case <-liveCh:
	case <-time.After(5 * time.Second):
		t.Fatal("[4. 双路 SSE] VNextBackend.StartStream 超时未进入 LIVE 状态")
	}

	// 5. SendChat（POST /v1/swarms/{id}/chat）触发双路实时 SSE 推送并自动消解旧升级项
	chatMsg1, chatHead1, err := backend.SendChat(ctx, targetSwarmID, "真进程联调主对话 #1：批准推进并消解旧升级", nil)
	if err != nil {
		t.Fatalf("[5. SendChat] 发送主对话 #1 失败: %v", err)
	}
	if chatMsg1.Seq == 0 || chatHead1 == 0 || !slicesContains(chatMsg1.Mentions, "coordinator") {
		t.Fatalf("[5. SendChat] 返回序号或自动 @coordinator 异常: msg=%+v head=%d", chatMsg1, chatHead1)
	}

	waitForSSEMessage := func(ch <-chan rawSSEFrame, label string, wantSeq uint64) rawSSEFrame {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case f, ok := <-ch:
				if !ok {
					t.Fatalf("[4/5. SSE %s] 流意外关闭", label)
				}
				if f.event == "message" && f.id == fmt.Sprint(wantSeq) {
					return f
				}
			case <-deadline:
				t.Fatalf("[4/5. SSE %s] 等待 seq=%d 实时推送超时", label, wantSeq)
			}
		}
	}

	gFrame := waitForSSEMessage(globalSSECh, "/v1/events", chatMsg1.Seq)
	sFrame := waitForSSEMessage(swarmSSECh, "/v1/swarms/{id}/events", chatMsg1.Seq)
	if !strings.Contains(gFrame.data, "批准推进并消解旧升级") || !strings.Contains(sFrame.data, "批准推进并消解旧升级") {
		t.Fatalf("[4/5. SSE] 推送内容不匹配: global=%s swarm=%s", gFrame.data, sFrame.data)
	}
	select {
	case <-eventCh:
	case <-time.After(3 * time.Second):
		t.Fatal("[4/5. SSE] VNextBackend.StartStream 未收到实时刷新通知")
	}

	// 验证 P0-4 逐条消解契约：未指定 resolve_escalation_ids 时不误清升级项，逐条调用 ResolveEscalation 后清零
	if preSeededSwarmID != "" {
		snapMid, err := backend.FetchSnapshot(ctx, targetSwarmID, repoDir)
		if err != nil {
			t.Fatalf("[5. 逐条消解] FetchSnapshot 失败: %v", err)
		}
		for _, esc := range snapMid.Escalations {
			if esc.Resolved {
				continue
			}
			res, err := backend.ResolveEscalation(ctx, targetSwarmID, esc.ID)
			if err != nil || res.ResolvedCount != 1 || !res.Escalation.Resolved {
				t.Fatalf("[5. 逐条消解] ResolveEscalation(%s) 失败: res=%+v err=%v", esc.ID, res, err)
			}
		}
		snapAfterResolve, err := backend.FetchSnapshot(ctx, targetSwarmID, repoDir)
		if err != nil {
			t.Fatalf("[5. 逐条消解] 二次 FetchSnapshot 失败: %v", err)
		}
		if snapAfterResolve.Summary.PendingEscalations != 0 {
			t.Fatalf("[5. 逐条消解] 全部逐条消解后 PendingEscalations 应清零，实际 %d", snapAfterResolve.Summary.PendingEscalations)
		}
		for _, esc := range snapAfterResolve.Escalations {
			if !esc.Resolved || esc.ResolvedAt == "" {
				t.Fatalf("[5. 逐条消解] 升级项未被标记已解决: %+v", esc)
			}
		}
	}

	// 4b. 验证单群 SSE 断连重连携带 Last-Event-ID 补发漏收消息并紧跟一帧 event: snapshot
	cancelSwarmSSE()
	// 在断连期间发送 >4KB Spill 消息，同时覆盖第 6 项 >4KB Spill 与 Last-Event-ID 补发！
	spillMarker := "【真进程溢出尾标-SPILL-END-9527】"
	spillText := strings.Repeat("NERV-vNext-真进程超4KB溢出归档联调正文。", 180) + "\n" + spillMarker
	if len(spillText) <= 4096 {
		t.Fatalf("测试数据长度必须 >4KB，当前=%d", len(spillText))
	}
	chatMsg2, chatHead2, err := backend.SendChat(ctx, targetSwarmID, spillText, nil)
	if err != nil {
		t.Fatalf("[6. Spill SendChat] 发送 >4KB 消息失败: %v", err)
	}
	if !strings.HasPrefix(chatMsg2.SpilledURI, "artifact://") || chatHead2 <= chatHead1 {
		t.Fatalf("[6. Spill SendChat] 未触发预期 >4KB Spill: msg=%+v head=%d", chatMsg2, chatHead2)
	}

	reconnectCh, cancelReconnect := startRawSSE("/v1/swarms/"+url.PathEscape(targetSwarmID)+"/events", fmt.Sprint(chatMsg1.Seq))
	defer cancelReconnect()
	var gotReplayed, gotSnapshot bool
	deadline := time.After(5 * time.Second)
	for !(gotReplayed && gotSnapshot) {
		select {
		case f, ok := <-reconnectCh:
			if !ok {
				t.Fatalf("[4b. Last-Event-ID 重连] 流意外关闭 (replayed=%v snapshot=%v)", gotReplayed, gotSnapshot)
			}
			switch f.event {
			case "message":
				if f.id == fmt.Sprint(chatMsg2.Seq) {
					gotReplayed = true
				}
			case "snapshot":
				var snapFrame struct {
					SwarmID string `json:"swarm_id"`
					Agents  []any  `json:"agents"`
					Debates []any  `json:"debates"`
					Head    int64  `json:"head"`
				}
				if err := json.Unmarshal([]byte(f.data), &snapFrame); err != nil {
					t.Fatalf("[4b. snapshot] 解析 snapshot 负载失败: %v data=%s", err, f.data)
				}
				if snapFrame.SwarmID != targetSwarmID || snapFrame.Head < int64(chatMsg2.Seq) {
					t.Fatalf("[4b. snapshot] 快照字段异常: %+v", snapFrame)
				}
				gotSnapshot = true
			}
		case <-deadline:
			t.Fatalf("[4b. Last-Event-ID 重连] 超时 (replayed=%v snapshot=%v)", gotReplayed, gotSnapshot)
		}
	}

	// 6. GetMessages、>4KB Spill GetArtifact（原文 + ?meta=1）、QueryMemory（中文 FTS5）
	msgResp, msgRaw := doRaw(http.MethodGet, fmt.Sprintf("/v1/swarms/%s/messages?since=%d&limit=10", url.PathEscape(targetSwarmID), chatMsg1.Seq-1), nil, nil)
	if msgResp.StatusCode != http.StatusOK {
		t.Fatalf("[6. GetMessages] 状态码=%d body=%s", msgResp.StatusCode, string(msgRaw))
	}
	var msgList struct {
		Messages  []map[string]any `json:"messages"`
		Head      int64            `json:"head"`
		Truncated bool             `json:"truncated"`
	}
	if err := json.Unmarshal(msgRaw, &msgList); err != nil || len(msgList.Messages) < 2 || msgList.Head < int64(chatMsg2.Seq) {
		t.Fatalf("[6. GetMessages] 响应异常: err=%v body=%s", err, string(msgRaw))
	}

	art, err := backend.GetArtifact(ctx, chatMsg2.SpilledURI)
	if err != nil {
		t.Fatalf("[6. GetArtifact 原文] 失败: %v", err)
	}
	if art.Body != spillText || !strings.Contains(art.Body, spillMarker) || art.URI != chatMsg2.SpilledURI {
		t.Fatalf("[6. GetArtifact 原文] 内容不一致: gotLen=%d wantLen=%d uri=%q", len(art.Body), len(spillText), art.URI)
	}

	sha := strings.TrimPrefix(chatMsg2.SpilledURI, "artifact://")
	metaResp, metaRaw := doRaw(http.MethodGet, "/v1/artifacts/"+url.PathEscape(sha)+"?meta=1", nil, nil)
	if metaResp.StatusCode != http.StatusOK {
		t.Fatalf("[6. GetArtifact ?meta=1] 状态码=%d body=%s", metaResp.StatusCode, string(metaRaw))
	}
	var metaObj map[string]any
	if err := json.Unmarshal(metaRaw, &metaObj); err != nil {
		t.Fatalf("[6. GetArtifact ?meta=1] JSON 解析失败: %v", err)
	}
	if metaObj["sha256"] != sha || metaObj["uri"] != chatMsg2.SpilledURI || int(metaObj["size"].(float64)) != len(spillText) {
		t.Fatalf("[6. GetArtifact ?meta=1] 元数据不符: %s", string(metaRaw))
	}
	if _, hasData := metaObj["data"]; hasData {
		t.Fatalf("[6. GetArtifact ?meta=1] 不应返回 data 原文字段: %s", string(metaRaw))
	}

	// 中文 FTS5 活记忆检索（含 3+ 字 trigram 与 2 字短词）；未预置时通过真实 HTTP MCP /mcp/coordinator 写入一条活记忆
	if preSeededSwarmID == "" {
		mcpReq, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "post",
				"arguments": map[string]any{
					"text":        "真进程联调写入项目活记忆",
					"memory_note": "真进程联调回环免代理与中文短词检索验证",
				},
			},
		})
		if err != nil {
			t.Fatalf("[6. SeedMemory] 序列化 MCP 请求失败: %v", err)
		}
		mcpResp, mcpRaw := doRaw(http.MethodPost, "/mcp/coordinator", mcpReq, map[string]string{
			"X-Nerv-Swarm": targetSwarmID,
			"X-Nerv-Agent": "coordinator",
			"X-Nerv-Role":  "coordinator",
		})
		if mcpResp.StatusCode != http.StatusOK || strings.Contains(string(mcpRaw), `"isError":true`) || strings.Contains(string(mcpRaw), `"error":`) {
			t.Fatalf("[6. SeedMemory] 通过 /mcp/coordinator 写入活记忆失败: status=%d body=%s", mcpResp.StatusCode, string(mcpRaw))
		}
	}
	var targetProjectID string
	for _, sw := range snap.Swarms {
		if sw.SwarmID == targetSwarmID {
			targetProjectID = sw.ProjectID
			break
		}
	}
	if targetProjectID == "" {
		t.Fatal("[6. QueryMemory] 无法确定目标蜂群 ProjectID")
	}
	memHits, err := backend.SearchMemory(ctx, targetProjectID, "回环免代理", 20)
	if err != nil {
		t.Fatalf("[6. QueryMemory 中文长词] SearchMemory 失败: %v", err)
	}
	if len(memHits) == 0 || !strings.Contains(memHits[0].Note, "回环免代理") {
		t.Fatalf("[6. QueryMemory 中文长词] 未命中中文 FTS5 记忆: %+v", memHits)
	}
	shortHits, err := backend.SearchMemory(ctx, targetProjectID, "检索", 20)
	if err != nil || len(shortHits) == 0 {
		t.Fatalf("[6. QueryMemory 中文短词] 2字短词检索失败: hits=%+v err=%v", shortHits, err)
	}

	// 7. GetAgentDiff（真实 git worktree 改动 + 未追踪文件 + 非法 ../ 路径返回 400）
	if preSeededWTAgent != "" {
		patch, err := backend.GetWorktreeDiff(ctx, targetSwarmID, preSeededWTAgent, "")
		if err != nil {
			t.Fatalf("[7. GetAgentDiff 全量] 失败: %v", err)
		}
		if patch.BaseCommit == "" || !patch.Dirty {
			t.Fatalf("[7. GetAgentDiff 全量] BaseCommit/Dirty 异常: %+v", patch)
		}
		if !strings.Contains(patch.Patch, "README.md") || !strings.Contains(patch.Patch, "untracked_note.txt") {
			t.Fatalf("[7. GetAgentDiff 全量] 未包含修改文件与未追踪文件 diff:\n%s", patch.Patch)
		}

		singlePatch, err := backend.GetWorktreeDiff(ctx, targetSwarmID, preSeededWTAgent, "untracked_note.txt")
		if err != nil || singlePatch.File != "untracked_note.txt" || !strings.Contains(singlePatch.Patch, "未追踪中文验证行") {
			t.Fatalf("[7. GetAgentDiff 单文件] 异常: patch=%+v err=%v", singlePatch, err)
		}

		// 非法 ../、.git/、绝对路径必须返回 HTTP 400；不存在成员返回 HTTP 404
		for _, badFile := range []string{"../../etc/passwd", ".git/config", "/etc/passwd"} {
			badResp, badRaw := doRaw(http.MethodGet, fmt.Sprintf("/v1/swarms/%s/agents/%s/diff?file=%s", url.PathEscape(targetSwarmID), url.PathEscape(preSeededWTAgent), url.QueryEscape(badFile)), nil, nil)
			if badResp.StatusCode != http.StatusBadRequest {
				t.Fatalf("[7. GetAgentDiff 非法路径 %q] 期望 HTTP 400，实际 %d body=%s", badFile, badResp.StatusCode, string(badRaw))
			}
			if _, err := backend.GetWorktreeDiff(ctx, targetSwarmID, preSeededWTAgent, badFile); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
				t.Fatalf("[7. GetAgentDiff 非法路径 %q(VNextBackend)] 期望 HTTP 400 错误，实际: %v", badFile, err)
			}
		}
		notFoundResp, notFoundRaw := doRaw(http.MethodGet, fmt.Sprintf("/v1/swarms/%s/agents/no-such-agent/diff", url.PathEscape(targetSwarmID)), nil, nil)
		if notFoundResp.StatusCode != http.StatusNotFound {
			t.Fatalf("[7. GetAgentDiff 不存在成员] 期望 HTTP 404，实际 %d body=%s", notFoundResp.StatusCode, string(notFoundRaw))
		}
	}

	// 验证 VNextBackend.StartStream SwitchTarget 切换至新建蜂群并仍正常收到事件
	stream.SwitchTarget(createdSwarm.SwarmID)
	time.Sleep(150 * time.Millisecond)
	if _, _, err := backend.SendChat(ctx, createdSwarm.SwarmID, "切群后验证 SSE 订阅切换", nil); err != nil {
		t.Fatalf("[4c. SwitchTarget SendChat] 失败: %v", err)
	}
	select {
	case <-eventCh:
	case <-time.After(3 * time.Second):
		t.Fatal("[4c. SwitchTarget] 切群后 VNextBackend.StartStream 未收到新群事件")
	}

	// 7b. 同时用 nerv-board --json 命令行真机端到端走一遍完整 CLI 输出
	var cliOut, cliErr bytes.Buffer
	cliArgs := []string{"--addr", addr, "--swarm", targetSwarmID, "--cwd", repoDir, "--json"}
	if token != "" {
		cliArgs = append(cliArgs, "--token", token)
	}
	if code := clitui.Run(ctx, cliArgs, clitui.IOStreams{In: strings.NewReader(""), Out: &cliOut, Err: &cliErr}); code != 0 {
		t.Fatalf("[CLI nerv-board --json] 退出码=%d stderr=%s", code, cliErr.String())
	}
	var cliSnap clitui.BoardSnapshot
	if err := json.Unmarshal(cliOut.Bytes(), &cliSnap); err != nil || cliSnap.SelectedSwarmID != targetSwarmID {
		t.Fatalf("[CLI nerv-board --json] 输出异常: err=%v out=%s", err, cliOut.String())
	}

	// 8. StopSwarm（停止新建的测试蜂群 + 验证状态落为 stopped）
	if err := backend.StopSwarm(ctx, createdSwarm.SwarmID); err != nil {
		t.Fatalf("[8. StopSwarm] 停止蜂群 %s 失败: %v", createdSwarm.SwarmID, err)
	}
	if preSeededSwarmID != "" && preSeededSwarmID != createdSwarm.SwarmID {
		if err := backend.StopSwarm(ctx, preSeededSwarmID); err != nil {
			t.Fatalf("[8. StopSwarm] 停止预置蜂群 %s 失败: %v", preSeededSwarmID, err)
		}
	}
	finalSnap, err := backend.FetchSnapshot(ctx, createdSwarm.SwarmID, repoDir)
	if err != nil {
		t.Fatalf("[8. StopSwarm] 停群后 FetchSnapshot 失败: %v", err)
	}
	for _, sw := range finalSnap.Swarms {
		if sw.SwarmID == createdSwarm.SwarmID && sw.Status != "stopped" {
			t.Fatalf("[8. StopSwarm] 期望状态 stopped，实际 %q", sw.Status)
		}
	}
}

func initLiveTempGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("初始化临时联调 Git 仓库失败 (git %v): %v\n%s", args, err, out)
		}
	}
	runGit("init", "-q")
	runGit("config", "user.email", "live-test@example.com")
	runGit("config", "user.name", "Live Test")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# live-test\n"), 0o644); err != nil {
		t.Fatalf("写入临时仓库 README.md 失败: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-q", "-m", "init")
	return dir
}

func newLiveLoopbackClient(timeout time.Duration) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = func(req *http.Request) (*url.URL, error) {
		h := strings.ToLower(strings.TrimSpace(req.URL.Hostname()))
		if h == "localhost" {
			return nil, nil
		}
		if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
			return nil, nil
		}
		return http.ProxyFromEnvironment(req)
	}
	return &http.Client{Transport: tr, Timeout: timeout}
}

// TestVNextLiveRoomAndForumE2E 由 NERV_LIVE_VNEXT_ADDR 触发，针对真实运行中的 nerv-swarm serve 进程
// 端到端验证全部 10 个会议室（Room）与论坛（Forum）REST 端点及 SSE event: room / event: forum 实时推送。
func TestVNextLiveRoomAndForumE2E(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_ADDR"))
	if addr == "" {
		t.Skip("未设置 NERV_LIVE_VNEXT_ADDR，跳过真进程 Room & Forum 契约联调")
	}
	repoDir := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_REPO"))
	if repoDir == "" {
		repoDir = initLiveTempGitRepo(t)
	}
	token := strings.TrimSpace(os.Getenv("NERV_LIVE_VNEXT_TOKEN"))

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: addr,
		Token:   token,
	})

	sw, err := backend.StartSwarm(ctx, repoDir, "真进程 Room & Forum 契约联调群")
	if err != nil {
		t.Fatalf("[Live Room/Forum] StartSwarm 失败: %v", err)
	}
	defer func() {
		_ = backend.StopSwarm(context.Background(), sw.SwarmID)
	}()

	// 启动双路 SSE 监听，验证 event: room / event: forum 实时推送
	eventCh := make(chan string, 32)
	stream := backend.StartStream(ctx, func(msg any) {
		s := fmt.Sprintf("%+v", msg)
		if strings.Contains(s, "source:vnext_") {
			select {
			case eventCh <- s:
			default:
			}
		}
	})
	stream.Start(sw.SwarmID)
	defer stream.Close()
	time.Sleep(150 * time.Millisecond)

	// 1. 会议室全生命周期：CreateRoom → ListRooms → PostRoomMessage → GetRoom → CloseRoom
	room, err := backend.CreateRoom(ctx, clitui.CreateRoomRequest{
		SwarmID: sw.SwarmID,
		Topic:   "真进程开放式会议室联调",
		Mode:    "open",
		Author:  "human",
	})
	if err != nil || room.ID == "" || room.Mode != "open" || room.Status != "open" {
		t.Fatalf("[Live Room] CreateRoom 异常: room=%+v err=%v", room, err)
	}
	rooms, err := backend.ListRooms(ctx, sw.SwarmID)
	if err != nil || len(rooms) == 0 {
		t.Fatalf("[Live Room] ListRooms 异常: rooms=%+v err=%v", rooms, err)
	}
	msg, head, err := backend.PostRoomMessage(ctx, room.ID, clitui.PostRoomMessageRequest{
		Text:   "@coordinator 真进程会议室人类异步发言验证",
		Author: "human",
	})
	if err != nil || msg.Seq == 0 || head == 0 {
		t.Fatalf("[Live Room] PostRoomMessage 异常: msg=%+v head=%d err=%v", msg, head, err)
	}
	detail, err := backend.GetRoom(ctx, room.ID, 0, 50)
	if err != nil || detail.Room.ID != room.ID || len(detail.Messages) == 0 || detail.Head < head {
		t.Fatalf("[Live Room] GetRoom 异常: detail=%+v err=%v", detail, err)
	}
	closed, err := backend.CloseRoom(ctx, room.ID, "真进程联调结束")
	if err != nil || closed.Status != "closed" {
		t.Fatalf("[Live Room] CloseRoom 异常: room=%+v err=%v", closed, err)
	}

	// 2. 论坛全生命周期：CreateForumThread → ListForumThreads(FTS5) → PostForumReply → GetForumThread → UpdateForumThreadStatus
	thread, err := backend.CreateForumThread(ctx, clitui.CreateForumThreadRequest{
		ProjectID: sw.ProjectID,
		SwarmID:   sw.SwarmID,
		Category:  "proposal",
		Title:     "真进程论坛契约验证：中文全文检索与异步回帖",
		Body:      "验证 POST/GET/PATCH 全部论坛契约与中文搜索索引。",
		Author:    "human",
		Tags:      []string{"live", "forum"},
	})
	if err != nil || thread.ID == "" || thread.Status != "open" {
		t.Fatalf("[Live Forum] CreateForumThread 异常: thread=%+v err=%v", thread, err)
	}
	hits, err := backend.ListForumThreads(ctx, clitui.ListForumThreadsQuery{
		ProjectID: sw.ProjectID,
		Query:     "全文检索",
		Limit:     20,
	})
	if err != nil || len(hits) == 0 {
		t.Fatalf("[Live Forum] ListForumThreads(CJK 搜索) 异常: hits=%+v err=%v", hits, err)
	}
	reply, rpHead, err := backend.PostForumReply(ctx, thread.ID, clitui.PostForumReplyRequest{
		Text:   "@coordinator 真进程异步回帖验证",
		Author: "human",
	})
	if err != nil || reply.Seq == 0 || rpHead == 0 {
		t.Fatalf("[Live Forum] PostForumReply 异常: reply=%+v head=%d err=%v", reply, rpHead, err)
	}
	thDetail, err := backend.GetForumThread(ctx, thread.ID, 0, 50)
	if err != nil || thDetail.Thread.ID != thread.ID || len(thDetail.Replies) == 0 || thDetail.Head < rpHead {
		t.Fatalf("[Live Forum] GetForumThread 异常: detail=%+v err=%v", thDetail, err)
	}
	for _, st := range []string{"pinned", "resolved", "open"} {
		patched, err := backend.UpdateForumThreadStatus(ctx, thread.ID, st)
		if err != nil || patched.Status != st {
			t.Fatalf("[Live Forum] UpdateForumThreadStatus(%s) 异常: thread=%+v err=%v", st, patched, err)
		}
	}

	// 校验至少收到过 SSE 实时刷新信号（room 或 forum）
	select {
	case <-eventCh:
	case <-time.After(3 * time.Second):
		t.Fatal("[Live Room/Forum SSE] 超时未收到实时 SSE 事件推送")
	}
}
