package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

type fakeWorktreePatcher struct {
	fakeWorktreeDiff
	diffStatCalls atomic.Int32
	patches       map[string]core.WorktreePatch
	patchErrs     map[string]error
}

func (f *fakeWorktreePatcher) DiffStat(ctx context.Context, worktreeDir string) (core.WorktreeDiff, error) {
	f.diffStatCalls.Add(1)
	return f.fakeWorktreeDiff.DiffStat(ctx, worktreeDir)
}

func (f *fakeWorktreePatcher) DiffPatch(_ context.Context, worktreeDir, _, file string, _ int) (core.WorktreePatch, error) {
	if err, ok := f.patchErrs[worktreeDir]; ok {
		return core.WorktreePatch{}, err
	}
	if p, ok := f.patches[worktreeDir]; ok {
		if file != "" {
			p.File = file
		}
		return p, nil
	}
	return core.WorktreePatch{}, core.ErrNotGitRepo
}

// TestWave2SwarmSummaryIncludeAgentsEscalationsAndChatResolve 验证 Wave 2 REST 契约：
// 1. SwarmSummary 含 project_id、working_agents、waiting_agents、pending_escalations；
// 2. GET /v1/swarms?include=agents 1 次 RTT 返回轻量全量成员且不跑 git diff（不传时兼容省略 agents）；
// 3. GET /v1/swarms/{id} 返回持久化 escalations 与 arbiter_records；
// 4. POST /v1/swarms/{id}/chat 不传 resolve_escalation_ids 时不暴力清空升级项，传指定 ID 仅消解对应升级项。
func TestWave2SwarmSummaryIncludeAgentsEscalationsAndChatResolve(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(2 * time.Minute)
	now := t1

	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	wt := &fakeWorktreePatcher{
		fakeWorktreeDiff: fakeWorktreeDiff{
			diffs: map[string]core.WorktreeDiff{
				"/repo/a/.wt/w1": {ChangedFiles: []string{"main.go"}, Insertions: 5, Dirty: true},
			},
		},
	}

	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-a", Title: "群A", WorkDir: "/repo/a", OwnerID: "local", Status: core.SwarmStatusActive, CreatedAt: t0, UpdatedAt: t0})
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-b", Title: "群B", WorkDir: "/repo/b", OwnerID: "local", Status: core.SwarmStatusActive, CreatedAt: t0, UpdatedAt: t0})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-a1", SwarmID: "sw-a", Name: "coordinator", Role: core.AgentRoleCoordinator, State: core.AgentStateWaiting, WorkDir: "/repo/a"})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-a2", SwarmID: "sw-a", Name: "w1", Role: core.AgentRoleWorker, State: core.AgentStateWorking, Workspace: core.WorkspaceModeWorktree, WorkDir: "/repo/a/.wt/w1", WorktreeBranch: "nerv-swarm/sw-a/w1"})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-a3", SwarmID: "sw-a", Name: "w2", Role: core.AgentRoleWorker, State: core.AgentStateStopped, WorkDir: "/repo/a"})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-b1", SwarmID: "sw-b", Name: "coordinator", Role: core.AgentRoleCoordinator, State: core.AgentStateWaiting, WorkDir: "/repo/b"})

	_ = store.SaveArbiterRecord(ctx, core.ArbiterRecord{
		ID: "rec-1", SwarmID: "sw-a", SliceID: "w1", TargetAgent: "w1",
		TriggerLayer: "L2", TriggerKind: "error_streak", Decision: core.ArbiterDecisionEscalateHuman,
		Reason: "连续报错", EscalatedTo: "coordinator", DurationMs: 42, CreatedAt: t0,
	})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{
		ID: "esc-a1", SwarmID: "sw-a", SliceID: "w1", TargetAgent: "w1",
		EscalatedTo: "coordinator", Question: "是否调整接口？", Reason: "冲突", CreatedAt: t0,
	})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{
		ID: "esc-b1", SwarmID: "sw-b", SliceID: "w9", TargetAgent: "w9",
		EscalatedTo: "coordinator", Question: "群B升级项", Reason: "阻塞", CreatedAt: t0,
	})

	srv, err := NewServer(Deps{
		Store:        store,
		Bus:          bus,
		WorktreeDiff: wt,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. 不带 include=agents：兼容模式，JSON 不含 "agents" 字段，同时补齐 SwarmSummary 4 个新字段。
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms 失败: %d %s", rec.Code, rec.Body.String())
	}
	var rawMap map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &rawMap)
	if _, hasAgents := rawMap["agents"]; hasAgents {
		t.Fatalf("未传 include=agents 时应省略 agents 字段: %s", rec.Body.String())
	}
	var listResp ListSwarmsResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &listResp)
	if len(listResp.Swarms) != 2 {
		t.Fatalf("期望 2 个蜂群摘要，实际 %d", len(listResp.Swarms))
	}
	swA := listResp.Swarms[0]
	if swA.ID != "sw-a" || !strings.HasPrefix(swA.ProjectID, "project.") ||
		swA.WorkingAgents != 1 || swA.WaitingAgents != 1 || swA.ActiveAgents != 2 || swA.PendingEscalations != 1 {
		t.Fatalf("SwarmSummary 新字段不匹配: %+v", swA)
	}

	// 2. 带 include=agents：1 次 RTT 返回全量轻量成员且零 git diff 调用。
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms?include=agents", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms?include=agents 失败: %d %s", rec.Code, rec.Body.String())
	}
	var withAgents ListSwarmsResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &withAgents)
	if len(withAgents.Agents) != 4 {
		t.Fatalf("include=agents 应返回全部 4 名成员，实际 %d: %+v", len(withAgents.Agents), withAgents.Agents)
	}
	if wt.diffStatCalls.Load() != 0 {
		t.Fatalf("GET /v1/swarms?include=agents 绝不能触发 git diff，实际调用 %d 次", wt.diffStatCalls.Load())
	}

	// 非法 include 参数返回 400。
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms?include=unknown", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("非法 include 参数期望 400，实际 %d", rec.Code)
	}

	// 3. GET /v1/swarms/sw-a 返回持久化 arbiter_records 与 escalations。
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-a", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/sw-a 失败: %d %s", rec.Code, rec.Body.String())
	}
	var detail SwarmDetailResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &detail)
	if len(detail.ArbiterRecords) != 1 || detail.ArbiterRecords[0].ID != "rec-1" || detail.ArbiterRecords[0].EscalatedTo != "coordinator" {
		t.Fatalf("arbiter_records 不匹配: %+v", detail.ArbiterRecords)
	}
	if len(detail.Escalations) != 1 || detail.Escalations[0].ID != "esc-a1" || detail.Escalations[0].Resolved {
		t.Fatalf("escalations 不匹配: %+v", detail.Escalations)
	}

	// 4. POST /v1/swarms/sw-a/chat 不传 resolve_escalation_ids 时保留未回复升级项；
	//    显式传入 resolve_escalation_ids 仅消解指定升级项，sw-b 保持未解决。
	rec = httptest.NewRecorder()
	chatReq := httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-a/chat", bytes.NewBufferString(`{"text":"普通对话，不消解升级项"}`))
	srv.ServeHTTP(rec, chatReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/swarms/sw-a/chat 失败: %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms", nil))
	var afterPlainChat ListSwarmsResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &afterPlainChat)
	if afterPlainChat.Swarms[0].PendingEscalations != 1 {
		t.Fatalf("未传 resolve_escalation_ids 时不应暴力清空升级项，期望 1，实际 %d", afterPlainChat.Swarms[0].PendingEscalations)
	}

	rec = httptest.NewRecorder()
	chatResolveReq := httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-a/chat", bytes.NewBufferString(`{"text":"同意调整接口，继续推进","resolve_escalation_ids":["esc-a1"]}`))
	srv.ServeHTTP(rec, chatResolveReq)
	if rec.Code != http.StatusCreated {
		t.Fatalf("带 resolve_escalation_ids 的 POST /chat 失败: %d %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms", nil))
	var afterChat ListSwarmsResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &afterChat)
	if afterChat.Swarms[0].PendingEscalations != 0 {
		t.Fatalf("指定消解 esc-a1 后 sw-a pending_escalations 应归零，实际 %d", afterChat.Swarms[0].PendingEscalations)
	}
	if afterChat.Swarms[1].PendingEscalations != 1 {
		t.Fatalf("chat 不得误消解其他群 sw-b 升级项，实际 %d", afterChat.Swarms[1].PendingEscalations)
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-a", nil))
	var detailAfter SwarmDetailResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &detailAfter)
	if len(detailAfter.Escalations) != 1 || !detailAfter.Escalations[0].Resolved || detailAfter.Escalations[0].ResolvedAt == nil {
		t.Fatalf("指定消解后 sw-a 升级项应标记 resolved=true 且含 resolved_at: %+v", detailAfter.Escalations)
	}
}

// TestWave2AgentDiffEndpointValidationAndErrors 验证只读端点 GET /v1/swarms/{id}/agents/{name}/diff?file=：
// 正常全量/单文件返回、非法路径返回 400、不存在群/成员/非 Git 工作树返回 404。
func TestWave2AgentDiffEndpointValidationAndErrors(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wt := &fakeWorktreePatcher{
		patches: map[string]core.WorktreePatch{
			"/repo/wt-coder": {
				BaseCommit: "abcdef1234567890",
				Patch:      "diff --git a/main.go b/main.go\n+fmt.Println(1)\n",
				Truncated:  false,
				Dirty:      true,
			},
		},
		patchErrs: map[string]error{
			"/repo/no-git": core.ErrNotGitRepo,
		},
	}
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-diff", WorkDir: "/repo", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: "sw-diff", Name: "coder", Role: core.AgentRoleWorker, WorkDir: "/repo/wt-coder", Workspace: core.WorkspaceModeWorktree})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-2", SwarmID: "sw-diff", Name: "nongit", Role: core.AgentRoleWorker, WorkDir: "/repo/no-git"})

	srv, err := NewServer(Deps{
		Store:        store,
		WorktreeDiff: wt, // 自动复用实现了 WorktreePatchReader 的 WorktreeDiff
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. 正常请求（全量与按 file 过滤）
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-diff/agents/coder/diff?file=main.go", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var diffResp AgentDiffResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &diffResp); err != nil {
		t.Fatalf("反序列化 diff 响应失败: %v", err)
	}
	if diffResp.BaseCommit != "abcdef1234567890" || diffResp.File != "main.go" || !diffResp.Dirty || !strings.Contains(diffResp.Patch, "+fmt.Println(1)") {
		t.Fatalf("diff 响应字段不匹配: %+v", diffResp)
	}

	// 2. 非法路径过滤全部返回 400
	badPaths := []string{
		"../secret.txt",
		"pkg/../../outside.go",
		"/etc/passwd",
		`..\secret.txt`,
		`C:\Windows\win.ini`,
		".",
		"..",
		".git",
		".git/config",
		"sub/.git/HEAD",
	}
	for _, bf := range badPaths {
		req := httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-diff/agents/coder/diff", nil)
		q := req.URL.Query()
		q.Set("file", bf)
		req.URL.RawQuery = q.Encode()
		r := httptest.NewRecorder()
		srv.ServeHTTP(r, req)
		if r.Code != http.StatusBadRequest {
			t.Fatalf("非法路径 %q 期望返回 400，实际 %d: %s", bf, r.Code, r.Body.String())
		}
	}

	// 3. 不存在群、不存在成员、非 Git 工作树返回 404
	for _, urlPath := range []string{
		"/v1/swarms/no-such-swarm/agents/coder/diff",
		"/v1/swarms/sw-diff/agents/no-such-agent/diff",
		"/v1/swarms/sw-diff/agents/nongit/diff",
	} {
		r := httptest.NewRecorder()
		srv.ServeHTTP(r, httptest.NewRequest(http.MethodGet, urlPath, nil))
		if r.Code != http.StatusNotFound {
			t.Fatalf("路径 %s 期望返回 404，实际 %d: %s", urlPath, r.Code, r.Body.String())
		}
	}

	// 4. WorktreePatch 底层返回 ErrInvalidArgument 时正确映射为 400
	wt.patchErrs["/repo/wt-coder"] = errors.Join(core.ErrInvalidArgument, errors.New("bad ref"))
	r400 := httptest.NewRecorder()
	srv.ServeHTTP(r400, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-diff/agents/coder/diff", nil))
	if r400.Code != http.StatusBadRequest {
		t.Fatalf("底层 ErrInvalidArgument 期望映射 400，实际 %d", r400.Code)
	}
}

// TestWave2DualSSEGlobalAndSwarmReconnectSnapshot 验证双路 SSE：
// 1. 全局 GET /v1/events 接收跨蜂群实时 message|agent_state|debate|arbiter 事件与 : ping 心跳并干净退订；
// 2. 单群 GET /v1/swarms/{id}/events 携带 Last-Event-ID 补发遗漏消息后紧跟一帧最新 event: snapshot（含 swarm_id/agents/debates/head）。
func TestWave2DualSSEGlobalAndSwarmReconnectSnapshot(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, _ := core.NewMemoryBus(0)
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-1", WorkDir: "/repo/1", Status: core.SwarmStatusActive})
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-2", WorkDir: "/repo/2", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{ID: "ag-1", SwarmID: "sw-1", Name: "coder-1", Role: core.AgentRoleWorker, State: core.AgentStateWorking})
	_ = store.SaveDebate(ctx, core.Debate{ID: "deb-1", SwarmID: "sw-1", Topic: "并发模型", Status: core.DebateStatusDone})

	for i := 1; i <= 3; i++ {
		_, _ = store.AppendMessage(ctx, core.Message{SwarmID: "sw-1", SenderName: "coder-1", Text: "m"})
	}

	srv, err := NewServer(Deps{
		Store:        store,
		Bus:          bus,
		SSEHeartbeat: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Part 1: 全局 GET /v1/events 跨群推送 + 心跳
	gCtx, gCancel := context.WithTimeout(ctx, 3*time.Second)
	defer gCancel()
	gReq, _ := http.NewRequestWithContext(gCtx, http.MethodGet, ts.URL+"/v1/events", nil)
	gResp, err := http.DefaultClient.Do(gReq)
	if err != nil {
		t.Fatalf("连接全局 SSE 失败: %v", err)
	}
	if gResp.StatusCode != http.StatusOK {
		t.Fatalf("全局 SSE 期望 200，实际 %d", gResp.StatusCode)
	}
	waitForStreams(t, srv, 1, 2*time.Second)

	bus.Publish(core.BusEvent{Kind: core.BusEventMessage, SwarmID: "sw-1", Seq: 4, Message: &core.Message{Seq: 4, SwarmID: "sw-1", Text: "from-1"}})
	bus.Publish(core.BusEvent{Kind: core.BusEventArbiter, SwarmID: "sw-2", Arbiter: &core.ArbiterEventPayload{TargetAgent: "w2", Decision: core.ArbiterDecisionNudge}})

	gReader := bufio.NewReader(gResp.Body)
	gotSw1Msg := false
	gotSw2Arb := false
	gotPing := false
	for !gotSw1Msg || !gotSw2Arb || !gotPing {
		f, rerr := readSSEFrame(gReader)
		if rerr != nil {
			t.Fatalf("读取全局 SSE 帧失败: %v", rerr)
		}
		if f.Comment == "ping" {
			gotPing = true
			continue
		}
		var ev core.BusEvent
		if err := json.Unmarshal([]byte(f.Data), &ev); err != nil {
			t.Fatalf("解析全局 SSE 事件失败: %v (%s)", err, f.Data)
		}
		if f.Event == "message" && ev.SwarmID == "sw-1" {
			gotSw1Msg = true
		}
		if f.Event == "arbiter" && ev.SwarmID == "sw-2" {
			gotSw2Arb = true
		}
	}
	gCancel()
	_ = gResp.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)

	// Part 2: 单群 GET /v1/swarms/sw-1/events 带 Last-Event-ID: 1 -> 补发 seq 2,3 后紧跟 event: snapshot。
	sCtx, sCancel := context.WithTimeout(ctx, 3*time.Second)
	defer sCancel()
	sReq, _ := http.NewRequestWithContext(sCtx, http.MethodGet, ts.URL+"/v1/swarms/sw-1/events", nil)
	sReq.Header.Set("Last-Event-ID", "1")
	sResp, err := http.DefaultClient.Do(sReq)
	if err != nil {
		t.Fatalf("连接单群重连 SSE 失败: %v", err)
	}
	defer sResp.Body.Close()

	sReader := bufio.NewReader(sResp.Body)
	var replayedSeqs []int64
	var snapFrame *sseFrame
	for snapFrame == nil {
		f, rerr := readSSEFrame(sReader)
		if rerr != nil {
			t.Fatalf("读取单群重连帧失败: %v", rerr)
		}
		if f.Comment != "" {
			continue
		}
		if f.Event == "message" {
			var ev core.BusEvent
			_ = json.Unmarshal([]byte(f.Data), &ev)
			replayedSeqs = append(replayedSeqs, ev.Seq)
			continue
		}
		if f.Event == "snapshot" {
			cp := f
			snapFrame = &cp
			break
		}
	}
	if !slices.Equal(replayedSeqs, []int64{2, 3}) {
		t.Fatalf("Last-Event-ID=1 补发序列不匹配: want=[2 3] got=%v", replayedSeqs)
	}
	if snapFrame.ID != "" {
		t.Fatalf("snapshot 帧不应携带 id 覆盖客户端消息游标，实际 id=%q", snapFrame.ID)
	}
	var snap SSESnapshotPayload
	if err := json.Unmarshal([]byte(snapFrame.Data), &snap); err != nil {
		t.Fatalf("解析 snapshot JSON 失败: %v (%s)", err, snapFrame.Data)
	}
	if snap.SwarmID != "sw-1" || snap.Head != 3 || len(snap.Agents) != 1 || len(snap.Debates) != 1 {
		t.Fatalf("snapshot 载荷字段不匹配: %+v", snap)
	}

	sCancel()
	_ = sResp.Body.Close()
	waitForStreams(t, srv, 0, 2*time.Second)
}
