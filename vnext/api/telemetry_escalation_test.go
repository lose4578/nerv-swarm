package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

type spySwarmController struct {
	sentReqs []ChatRequest
}

func (c *spySwarmController) StartSwarm(_ context.Context, _ core.Actor, _ StartSwarmRequest) (core.SwarmInfo, error) {
	return core.SwarmInfo{}, errors.New("not implemented")
}

func (c *spySwarmController) StopSwarm(_ context.Context, _ core.Actor, _ string) (core.SwarmInfo, error) {
	return core.SwarmInfo{}, errors.New("not implemented")
}

func (c *spySwarmController) SendHumanMessage(_ context.Context, _ core.Actor, swarmID string, req ChatRequest) (core.Message, error) {
	c.sentReqs = append(c.sentReqs, req)
	return core.Message{
		Seq:        1,
		SwarmID:    swarmID,
		SenderName: "human",
		Text:       req.Text,
		CreatedAt:  time.Now().UTC(),
	}, nil
}

type actionCaptureAuthorizer struct {
	denyAction string
	actions    []string
	resources  []string
}

func (a *actionCaptureAuthorizer) Authorize(_ context.Context, _ core.Actor, action, resource string) error {
	a.actions = append(a.actions, action)
	a.resources = append(a.resources, resource)
	if a.denyAction != "" && action == a.denyAction {
		return core.ErrUnauthorized
	}
	return nil
}

// TestEscalationSingleResolveEndpointAndAuthorization 验证 P0-4 逐条消解端点与独立授权动作常量：
// 1. POST /v1/swarms/{id}/escalations/{esc_id}/resolve 仅消解指定项且幂等；
// 2. 不存在或跨蜂群升级项返回 404；
// 3. 授权器收到 ActionEscalationsResolve 并在拒绝时返回 403。
func TestEscalationSingleResolveEndpointAndAuthorization(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 9, 0, 0, 0, time.UTC)

	store := newMemStore()
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-1", WorkDir: "/repo/1", Status: core.SwarmStatusActive, CreatedAt: t0, UpdatedAt: t0})
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-2", WorkDir: "/repo/2", Status: core.SwarmStatusActive, CreatedAt: t0, UpdatedAt: t0})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{ID: "esc-1", SwarmID: "sw-1", TargetAgent: "w1", Question: "问题1", CreatedAt: t0})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{ID: "esc-2", SwarmID: "sw-1", TargetAgent: "w2", Question: "问题2", CreatedAt: t0.Add(time.Second)})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{ID: "esc-other", SwarmID: "sw-2", TargetAgent: "w9", Question: "群2问题", CreatedAt: t0})

	authz := &actionCaptureAuthorizer{}
	srv, err := NewServer(Deps{
		Store:      store,
		Authorizer: authz,
		Now:        func() time.Time { return t0.Add(time.Minute) },
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. 仅消解 sw-1 的 esc-1，保留 esc-2 与 sw-2/esc-other
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-1/escalations/esc-1/resolve", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("单条消解期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var resp ResolveEscalationResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析响应失败: %v", err)
	}
	if resp.SwarmID != "sw-1" || resp.EscalationID != "esc-1" || resp.ResolvedCount != 1 || !resp.Escalation.Resolved || resp.Escalation.ResolvedAt == nil {
		t.Fatalf("单条消解响应不符: %+v", resp)
	}
	if !slices.Contains(authz.actions, ActionEscalationsResolve) || !slices.Contains(authz.resources, "swarm:sw-1:escalation:esc-1") {
		t.Fatalf("未触发独立授权常量 ActionEscalationsResolve: actions=%v resources=%v", authz.actions, authz.resources)
	}

	// 2. 幂等重调返回 200 且 resolved_count == 0
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-1/escalations/esc-1/resolve", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("幂等重调期望 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	resp = ResolveEscalationResponse{}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.ResolvedCount != 0 || !resp.Escalation.Resolved {
		t.Fatalf("幂等重调应返回 resolved_count=0: %+v", resp)
	}

	// 验证 esc-2 与 sw-2/esc-other 保持未解决
	rem1, _ := store.ListEscalations(ctx, "sw-1", false)
	rem2, _ := store.ListEscalations(ctx, "sw-2", false)
	if len(rem1) != 1 || rem1[0].ID != "esc-2" || len(rem2) != 1 || rem2[0].ID != "esc-other" {
		t.Fatalf("逐条消解误伤了其他升级项: rem1=%+v rem2=%+v", rem1, rem2)
	}

	// 3. 跨群 ID、不存在 ID、不存在群均返回 404
	for _, path := range []string{
		"/v1/swarms/sw-1/escalations/esc-other/resolve",
		"/v1/swarms/sw-1/escalations/esc-missing/resolve",
		"/v1/swarms/sw-missing/escalations/esc-1/resolve",
	} {
		r := httptest.NewRecorder()
		srv.ServeHTTP(r, httptest.NewRequest(http.MethodPost, path, nil))
		if r.Code != http.StatusNotFound {
			t.Fatalf("路径 %s 期望 404，实际 %d: %s", path, r.Code, r.Body.String())
		}
	}

	// 4. 拒绝 ActionEscalationsResolve 时返回 403
	authz.denyAction = ActionEscalationsResolve
	r403 := httptest.NewRecorder()
	srv.ServeHTTP(r403, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-1/escalations/esc-2/resolve", nil))
	if r403.Code != http.StatusForbidden {
		t.Fatalf("无 ActionEscalationsResolve 权限期望 403，实际 %d: %s", r403.Code, r403.Body.String())
	}
}

// TestChatNoDoubleResolveWithControllerAndSelectiveResolveWithoutController 验证：
// 1. 注入 SwarmController 时，Server 不再重复调用 ResolveEscalationsBefore；
// 2. 不注入 SwarmController 时，未传 resolve_escalation_ids 不暴力全清，传入列表仅消解对应 ID。
func TestChatNoDoubleResolveWithControllerAndSelectiveResolveWithoutController(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 30, 9, 30, 0, 0, time.UTC)

	store := newMemStore()
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-c", WorkDir: "/repo/c", Status: core.SwarmStatusActive, CreatedAt: t0, UpdatedAt: t0})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{ID: "esc-1", SwarmID: "sw-c", TargetAgent: "w1", Question: "Q1", CreatedAt: t0})
	_ = store.SaveEscalation(ctx, core.ArbiterEscalation{ID: "esc-2", SwarmID: "sw-c", TargetAgent: "w2", Question: "Q2", CreatedAt: t0.Add(time.Second)})

	// Part 1: 注入 SwarmController 时 Server 绝不调用 ResolveEscalationsBefore
	var beforeCalls atomic.Int32
	ctrl := &spySwarmController{}
	srvCtrl, err := NewServer(Deps{
		Store:           store,
		SwarmController: ctrl,
		ResolveEscalations: EscalationResolverFunc(func(_ context.Context, _ string, _ time.Time) (int, error) {
			beforeCalls.Add(1)
			return 0, nil
		}),
	})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	rec := httptest.NewRecorder()
	srvCtrl.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-c/chat",
		bytes.NewBufferString(`{"text":"仅答复 esc-1","resolve_escalation_ids":["esc-1"]}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /chat 失败: %d %s", rec.Code, rec.Body.String())
	}
	if beforeCalls.Load() != 0 {
		t.Fatalf("注入 SwarmController 时 Server 不应重复调用 ResolveEscalationsBefore，实际调用 %d 次", beforeCalls.Load())
	}
	if len(ctrl.sentReqs) != 1 || !slices.Equal(ctrl.sentReqs[0].ResolveEscalationIDs, []string{"esc-1"}) {
		t.Fatalf("ChatRequest.ResolveEscalationIDs 未透传至 SwarmController: %+v", ctrl.sentReqs)
	}

	// Part 2: 无 SwarmController 时，不传 IDs 不清空，传 IDs 仅消解指定项
	srvPlain, err := NewServer(Deps{
		Store: store,
		ResolveEscalations: EscalationResolverFunc(func(_ context.Context, _ string, _ time.Time) (int, error) {
			beforeCalls.Add(1)
			return 0, nil
		}),
	})
	if err != nil {
		t.Fatalf("创建独立 Server 失败: %v", err)
	}

	rec = httptest.NewRecorder()
	srvPlain.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-c/chat",
		bytes.NewBufferString(`{"text":"不带 ID 的普通消息"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("普通 chat 失败: %d %s", rec.Code, rec.Body.String())
	}
	if beforeCalls.Load() != 0 {
		t.Fatalf("不传 resolve_escalation_ids 时绝不应调用 ResolveEscalationsBefore，实际 %d 次", beforeCalls.Load())
	}
	rem, _ := store.ListEscalations(ctx, "sw-c", false)
	if len(rem) != 2 {
		t.Fatalf("不传 resolve_escalation_ids 时应保留全部 2 条未回复升级项，实际 %d", len(rem))
	}

	rec = httptest.NewRecorder()
	srvPlain.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/swarms/sw-c/chat",
		bytes.NewBufferString(`{"text":"只处理 esc-1","resolve_escalation_ids":["esc-1"]}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("定向消解 chat 失败: %d %s", rec.Code, rec.Body.String())
	}
	rem, _ = store.ListEscalations(ctx, "sw-c", false)
	if len(rem) != 1 || rem[0].ID != "esc-2" {
		t.Fatalf("仅传入 esc-1 后应只剩 esc-2 未解决，实际: %+v", rem)
	}
}

// TestSwarmSummaryAndDetailExposeAggregatedUsage 验证 GET /v1/swarms（SwarmSummary）与
// GET /v1/swarms/{id}（SwarmDetailResponse）准确透出聚合 Usage 与 UsageCoverage。
func TestSwarmSummaryAndDetailExposeAggregatedUsage(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	_ = store.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-u", Title: "遥测蜂群", WorkDir: "/repo/u", Status: core.SwarmStatusActive})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-1", SwarmID: "sw-u", Name: "w-claude", Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
		Usage: &core.UsageSummary{
			Turns:                2,
			UsageReportedTurns:   2,
			BillableInputTokens:  3000,
			BillableOutputTokens: 600,
			CacheReadTokens:      15000,
			CacheWriteTokens:     500,
			KnownCostUSD:         0.045,
			CostKnownTurns:       2,
			TotalDurationMs:      3000,
			AvgDurationMs:        1500,
			UsageCoverage:        core.UsageCoverageFull,
		},
	})
	_ = store.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-2", SwarmID: "sw-u", Name: "w-sdk", Role: core.AgentRoleWorker, State: core.AgentStateWaiting,
		Usage: &core.UsageSummary{
			Turns:              1,
			UsageReportedTurns: 0,
			CostUnknownTurns:   1,
			TotalDurationMs:    900,
			AvgDurationMs:      900,
			UsageCoverage:      core.UsageCoverageNone,
		},
	})

	srv, err := NewServer(Deps{Store: store})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	// 1. GET /v1/swarms -> SwarmSummary.Usage
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms 失败: %d %s", rec.Code, rec.Body.String())
	}
	var listResp ListSwarmsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("解析列表响应失败: %v", err)
	}
	if len(listResp.Swarms) != 1 || listResp.Swarms[0].Usage == nil {
		t.Fatalf("SwarmSummary 缺少 Usage 字段: %+v", listResp.Swarms)
	}
	u := listResp.Swarms[0].Usage
	if u.Turns != 3 || u.UsageReportedTurns != 2 || u.UsageCoverage != core.UsageCoveragePartial ||
		u.BillableInputTokens != 3000 || u.BillableOutputTokens != 600 || u.CacheReadTokens != 15000 || u.CacheWriteTokens != 500 ||
		math.Abs(u.KnownCostUSD-0.045) > 1e-9 || u.CostKnownTurns != 2 || u.CostUnknownTurns != 1 ||
		u.TotalDurationMs != 3900 || u.AvgDurationMs != 1300 {
		t.Fatalf("SwarmSummary.Usage 聚合不符: %+v", u)
	}

	// 2. GET /v1/swarms/sw-u -> SwarmDetailResponse.Usage
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms/sw-u", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms/sw-u 失败: %d %s", rec.Code, rec.Body.String())
	}
	var detail SwarmDetailResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("解析详情响应失败: %v", err)
	}
	if detail.Usage == nil || detail.Usage.Turns != 3 || detail.Usage.UsageCoverage != core.UsageCoveragePartial ||
		math.Abs(detail.Usage.KnownCostUSD-0.045) > 1e-9 {
		t.Fatalf("SwarmDetailResponse.Usage 不符: %+v", detail.Usage)
	}
}

type ledgerOnlyUsageStore struct {
	*memStore
	swarmUsage core.UsageSummary
	byAgent    map[string]core.UsageSummary
}

func (s *ledgerOnlyUsageStore) RecordUsage(_ context.Context, _ core.UsageRecord) error { return nil }

func (s *ledgerOnlyUsageStore) GetSwarmUsage(_ context.Context, _ string) (core.UsageSummary, map[string]core.UsageSummary, error) {
	cp := make(map[string]core.UsageSummary, len(s.byAgent))
	for k, v := range s.byAgent {
		cp[k] = v
	}
	return s.swarmUsage, cp, nil
}

func (s *ledgerOnlyUsageStore) ListUsageRecords(_ context.Context, _, _ string) ([]core.UsageRecord, error) {
	return nil, nil
}

// TestListSwarmsIncludeAgentsBackfillsUsageFromLedger 验证当 vnext_usage_ledger 领先于 AgentInfo.Usage 时，
// GET /v1/swarms?include=agents 同样将台账成员用量回填至返回的 agents[i].usage，与 GET /v1/swarms/{id} 一致。
func TestListSwarmsIncludeAgentsBackfillsUsageFromLedger(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	_ = base.SaveSwarm(ctx, core.SwarmInfo{ID: "sw-ledger", WorkDir: "/repo/l", Status: core.SwarmStatusActive})
	// AgentInfo.Usage 故意留空，模拟台账领先于 vnext_agents.data_json 的场景
	_ = base.SaveAgent(ctx, core.AgentInfo{ID: "ag-l1", SwarmID: "sw-ledger", Name: "coder-1", Role: core.AgentRoleWorker, State: core.AgentStateWaiting})

	ledgerUsage := core.UsageSummary{
		Turns:                2,
		UsageReportedTurns:   2,
		BillableInputTokens:  4000,
		BillableOutputTokens: 800,
		CacheReadTokens:      10000,
		KnownCostUSD:         0.064,
		CostKnownTurns:       2,
		TotalDurationMs:      2400,
		AvgDurationMs:        1200,
		UsageCoverage:        core.UsageCoverageFull,
	}
	st := &ledgerOnlyUsageStore{
		memStore:   base,
		swarmUsage: ledgerUsage,
		byAgent:    map[string]core.UsageSummary{"coder-1": ledgerUsage},
	}

	srv, err := NewServer(Deps{Store: st})
	if err != nil {
		t.Fatalf("创建 Server 失败: %v", err)
	}

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/swarms?include=agents", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/swarms?include=agents 失败: %d %s", rec.Code, rec.Body.String())
	}
	var resp ListSwarmsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("反序列化响应失败: %v", err)
	}
	if len(resp.Swarms) != 1 || resp.Swarms[0].Usage == nil || resp.Swarms[0].Usage.Turns != 2 {
		t.Fatalf("SwarmSummary.Usage 异常: %+v", resp.Swarms)
	}
	if len(resp.Agents) != 1 || resp.Agents[0].Usage == nil ||
		resp.Agents[0].Usage.Turns != 2 || resp.Agents[0].Usage.BillableInputTokens != 4000 ||
		math.Abs(resp.Agents[0].Usage.KnownCostUSD-0.064) > 1e-9 || resp.Agents[0].Usage.UsageCoverage != core.UsageCoverageFull {
		t.Fatalf("GET /v1/swarms?include=agents 未按台账回填成员 Usage: %+v", resp.Agents)
	}
}
