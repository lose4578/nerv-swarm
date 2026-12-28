package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

type stubCollab struct {
	submitted    []*nervv1.SignedIntent
	readCalls    int
	lastAfterSeq uint64
}

func (s *stubCollab) Lookup(context.Context, *nervv1.OpKey) (*nervv1.OpResult, error) {
	return &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (s *stubCollab) Submit(_ context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	s.submitted = append(s.submitted, intent)
	return &nervv1.OpResult{Key: intent.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (s *stubCollab) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	s.readCalls++
	s.lastAfterSeq = req.GetAfterRef().GetSeq()
	var msgs []*nervv1.BoardMessage
	if s.lastAfterSeq < 5 {
		msgs = append(msgs, &nervv1.BoardMessage{
			Ref:  &nervv1.EventRef{Seq: 5},
			Body: "msg-from-collab",
		})
	}
	return &nervv1.ReadMessagesResponse{Messages: msgs}, nil
}

func (s *stubCollab) SearchForum(context.Context, *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	return &nervv1.SearchForumResponse{Matches: []*nervv1.BoardMessage{{Title: "RFC-1"}}}, nil
}

func (s *stubCollab) QueryTrace(context.Context, *nervv1.Principal, *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	return &nervv1.QueryTraceResponse{}, nil
}

func (s *stubCollab) AppliedThrough(context.Context, *nervv1.StreamKey) (*nervv1.EventRef, error) {
	return nil, nil
}

type stubWorkspace struct {
	publishCalls int
	leaseCalls   int
}

func (w *stubWorkspace) Lookup(context.Context, *nervv1.OpKey) (*nervv1.OpResult, error) {
	return nil, nil
}
func (w *stubWorkspace) OperateLease(_ context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error) {
	w.leaseCalls++
	return &nervv1.LeaseRecord{RepoId: req.GetRepoId(), TargetRef: req.GetTargetRef()}, &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (w *stubWorkspace) PublishRef(_ context.Context, req *nervv1.PublishRefRequest) (*nervv1.OpResult, error) {
	w.publishCalls++
	return &nervv1.OpResult{Key: req.GetKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (w *stubWorkspace) PutArtifact(_ context.Context, req *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error) {
	return &nervv1.ArtifactDescriptor{Uri: "artifact://" + strings.Repeat("a", 64)}, &nervv1.OpResult{Key: req.GetOpKey(), Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (w *stubWorkspace) GetArtifact(context.Context, *nervv1.Principal, string) (*nervv1.ArtifactDescriptor, []byte, error) {
	return nil, nil, nil
}
func (w *stubWorkspace) CheckArtifactReachable(context.Context, string, string) (bool, error) {
	return true, nil
}

func TestStaticEndpointToolCountsGoldenHashesAndSchemaHygiene(t *testing.T) {
	// 1. 严格校验 4 个 Wave 1 活跃端点工具数：7 / 8 / 10 / 13（lease_op 迁至 operator 保留，全员增极轻 nerv_skill）。
	wantCounts := map[string]int{
		PathWorker:       7,
		PathWorkerSearch: 8,
		PathGardener:     10,
		PathGatekeeper:   13,
	}
	forbiddenParams := map[string]bool{
		"since":              true,
		"ack_batch":          true,
		"op_id":              true,
		"expected_round_rev": true,
	}

	for ep, want := range wantCounts {
		tools := ToolsForEndpoint(ep)
		if len(tools) != want {
			t.Fatalf("端点 %s 工具数必须严格为 %d，实际 %d", ep, want, len(tools))
		}
		for _, tool := range tools {
			// /mcp/v1/worker 严禁包含任何 forum_* 工具。
			if ep == PathWorker && strings.HasPrefix(tool.Name, "forum_") {
				t.Fatalf("worker 端点严禁暴露 forum 工具: %s", tool.Name)
			}
			// /mcp/v1/gardener（含隔离 envoy）严禁暴露 grant_direct_link / swarm_ctl / room_ctl。
			if ep == PathGardener && (tool.Name == "grant_direct_link" || tool.Name == "swarm_ctl" || tool.Name == "room_ctl") {
				t.Fatalf("gardener/envoy 端点严禁暴露特权门禁工具: %s", tool.Name)
			}
			// 模型可见 schema 严禁包含 since / ack_batch / op_id / expected_round_rev。
			for _, prop := range tool.Properties {
				if forbiddenParams[prop.Name] {
					t.Fatalf("工具 %s.%s 违反 T-3 极简模型 Schema 禁令", tool.Name, prop.Name)
				}
			}
		}
	}

	// 2. 校验抗压缩卫生规则 <= 6 条且每条 <= 1 句。
	rules := HygieneRules()
	if len(rules) > MaxHygieneRules {
		t.Fatalf("卫生规则数 %d 超过硬上限 %d", len(rules), MaxHygieneRules)
	}
	for _, r := range rules {
		if strings.Count(r.Rule, "。") > 1 {
			t.Fatalf("卫生规则 %s 超过 1 句: %q", r.Target, r.Rule)
		}
	}

	// 3. 校验 Golden SHA-256 严格覆盖 4 活跃端点且多次序列化逐字节恒定。
	h1, err := GoldenHashes()
	if err != nil {
		t.Fatalf("GoldenHashes 失败: %v", err)
	}
	h2, err := GoldenHashes()
	if err != nil {
		t.Fatalf("二次 GoldenHashes 失败: %v", err)
	}
	if len(h1) != 4 {
		t.Fatalf("Wave 1 Golden 哈希应严格包含 4 个活跃端点，实际 %d", len(h1))
	}
	for ep, sha1 := range h1 {
		if sha1 != h2[ep] || len(sha1) != 64 {
			t.Fatalf("端点 %s Golden SHA-256 不稳定或格式非法: %q vs %q", ep, sha1, h2[ep])
		}
	}
	if BaselineDigest() == "" {
		t.Fatalf("BaselineDigest 不能为空")
	}
}

func TestTurn0RoleCardsHardLimitsAndSkillSingleSource(t *testing.T) {
	cards := BuiltInRoleCards()
	if len(cards) != 6 {
		t.Fatalf("内置单角色卡应为 6 张，实际 %d", len(cards))
	}
	for role, card := range cards {
		lines := strings.Split(strings.TrimRight(card, "\n"), "\n")
		if len(lines) > RoleCardMaxLines {
			t.Fatalf("角色卡 %s 行数=%d 超过 CI 硬上限 %d", role, len(lines), RoleCardMaxLines)
		}
		if len(card) > RoleCardMaxBytes {
			t.Fatalf("角色卡 %s 字节数=%d 超过 CI 硬上限 %d", role, len(card), RoleCardMaxBytes)
		}
		hdr, err := RenderTurn0Header(role, nervv1.PromptMode_PROMPT_MODE_DEFAULT, "")
		if err != nil {
			t.Fatalf("RenderTurn0Header(%s) 失败: %v", role, err)
		}
		if len(hdr) > Turn0HeaderMaxBytes {
			t.Fatalf("Turn-0 静态头(%s) 字节数=%d 超过硬上限 %d", role, len(hdr), Turn0HeaderMaxBytes)
		}
	}

	// prompt_mode=NONE 增量必须严格为 0。
	if empty, err := RenderTurn0Header("worker", nervv1.PromptMode_PROMPT_MODE_NONE, ""); err != nil || empty != "" {
		t.Fatalf("PROMPT_MODE_NONE 应返回空串，实际 %q err=%v", empty, err)
	}

	// 超限自定义角色卡必须被硬拒绝。
	tooManyLines := strings.TrimSuffix(strings.Repeat("line\n", RoleCardMaxLines+1), "\n")
	if _, err := RenderTurn0Header("worker", nervv1.PromptMode_PROMPT_MODE_CUSTOM, tooManyLines); err == nil {
		t.Fatalf("超过 %d 行的角色卡必须被拒绝", RoleCardMaxLines)
	}
	tooLong := strings.Repeat("a", RoleCardMaxBytes+1)
	if _, err := RenderTurn0Header("worker", nervv1.PromptMode_PROMPT_MODE_CUSTOM, tooLong); err == nil {
		t.Fatalf("超过 %d 字节的角色卡必须被拒绝", RoleCardMaxBytes)
	}

	// 单一真源校验：nervctl --skill 导出文本必须包含全部 6 张内置角色卡与卫生句。
	skillMD := ExportSkillMarkdown()
	for role, card := range cards {
		if !strings.Contains(skillMD, card) {
			t.Fatalf("ExportSkillMarkdown 未同源包含角色卡 %s", role)
		}
	}
	for _, hr := range HygieneRules() {
		if !strings.Contains(skillMD, hr.Rule) {
			t.Fatalf("ExportSkillMarkdown 未同源包含卫生规则 %s", hr.Target)
		}
	}
}

func TestDualStackHTTPOriginGuardBridgeOpIDAndToolDispatch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	defer db.Close()

	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	collab := &stubCollab{}
	ws := &stubWorkspace{}
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Store:       db,
		Runner:      runner,
		Collab:      collab,
		Workspace:   ws,
		SwarmEnvelope: SwarmEnvelopePolicy{
			MaxMembers:       2,
			AllowedTemplates: map[string]bool{"worker": true},
		},
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}

	// 1. Wave 2 /mcp/v1/operator 默认关闭（404）。
	recOp := httptest.NewRecorder()
	pool.ServeHTTP(recOp, httptest.NewRequest(http.MethodPost, PathOperator, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)))
	if recOp.Code != http.StatusNotFound {
		t.Fatalf("Wave 1 默认应关闭 /mcp/v1/operator 返回 404，实际 %d", recOp.Code)
	}

	// 2. Origin DNS Rebinding 防护：拒绝外部恶意源 403，放行 localhost。
	reqEvil := httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	reqEvil.Header.Set("Origin", "https://evil.attacker.example")
	recEvil := httptest.NewRecorder()
	pool.ServeHTTP(recEvil, reqEvil)
	if recEvil.Code != http.StatusForbidden {
		t.Fatalf("非法 Origin 应被 403 拒绝，实际 %d", recEvil.Code)
	}

	// 3. 双栈协议兼容（对齐 #61/#63 探针 11 四家实测）：
	//    - server/discover 返回 -32601 使 codex/claude/agy 确定性回退至 initialize，绝不因缺 resultType 崩溃；
	//    - initialize 兼容 2025-11-25（claude/agy/opencode）与 2025-06-18（codex）；
	//    - 无状态直调 tools/list（含 ttlMs/cacheScope）与 resources/list 等零重握手。
	recDisc := httptest.NewRecorder()
	pool.ServeHTTP(recDisc, httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"server/discover"}`)))
	var discResp rpcResponse
	if err := json.Unmarshal(recDisc.Body.Bytes(), &discResp); err != nil || discResp.Error == nil || discResp.Error.Code != -32601 {
		t.Fatalf("server/discover 应返 -32601 以兼容 codex stdio 安全回退，实际 %+v err=%v", discResp, err)
	}

	for _, payload := range []string{
		`{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}`,
		`{"jsonrpc":"2.0","id":21,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","id":22,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":23,"method":"resources/templates/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
	} {
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(payload)))
		if rec.Code != http.StatusOK {
			t.Fatalf("双栈请求 %s 失败: code=%d body=%s", payload, rec.Code, rec.Body.String())
		}
		if strings.Contains(payload, `"tools/list"`) {
			if !strings.Contains(rec.Body.String(), `"ttlMs":3600000`) || !strings.Contains(rec.Body.String(), `"cacheScope":"private"`) {
				t.Fatalf("tools/list 缺少 MCP 2026-07-28 缓存元数据: %s", rec.Body.String())
			}
		}
	}

	// 4. 越权工具拦截：在 /mcp/v1/worker 调用 forum_search 或在 /mcp/v1/gardener 调用 swarm_ctl 必须拒绝。
	callTool := func(ep, body string, headers map[string]string) rpcResponse {
		req := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(body))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解析响应失败: %v body=%s", err, rec.Body.String())
		}
		return out
	}

	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"forum_search","arguments":{"scope":"project.p1","query":"x"}}}`, nil); resp.Error == nil {
		t.Fatalf("worker 端点调用 forum_search 应被拒绝")
	}
	if resp := callTool(PathGardener, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"swarm_ctl","arguments":{"action":"status"}}}`, nil); resp.Error == nil {
		t.Fatalf("gardener/envoy 端点调用 swarm_ctl 应被拒绝")
	}

	// 5. 桥接稳定 op_id 派生与同键异参冲突检测。
	hdrs := map[string]string{
		HeaderAgentID:    "w1",
		HeaderInstanceID: "inst-1",
		HeaderRunEpoch:   "1",
		HeaderSessionID:  "sess-1",
		HeaderTurnID:     "turn-1",
		HeaderToolCallID: "tc-99",
	}
	resp1 := callTool(PathWorker, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"hello"}}}`, hdrs)
	if resp1.Error != nil {
		t.Fatalf("首次 board_post 应成功: %+v", resp1.Error)
	}
	resp2 := callTool(PathWorker, `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"hello"}}}`, hdrs)
	if resp2.Error != nil {
		t.Fatalf("同 tool_call_id 同参重放应复用稳定 op_id 成功: %+v", resp2.Error)
	}
	if len(collab.submitted) != 2 || collab.submitted[0].GetOpKey().GetOpId() != collab.submitted[1].GetOpKey().GetOpId() {
		t.Fatalf("同 tool_call_id 应派生完全相同的 op_id")
	}
	// P1-13：OpKey.TargetScope 必须不含易变 home_epoch（严禁直接填 board://.../1）。
	if ts := collab.submitted[0].GetOpKey().GetTargetScope(); strings.Contains(ts, "://") {
		t.Fatalf("OpKey.target_scope 严禁混入带 home_epoch 的 scope_ref，实际 %q", ts)
	}
	respConflict := callTool(PathWorker, `{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"tampered"}}}`, hdrs)
	if respConflict.Error == nil {
		t.Fatalf("同 tool_call_id 变更参数必须报 IDEMPOTENCY_CONFLICT")
	}

	// 6. Gatekeeper 特有校验：lease_op 已统一迁至 operator 端点（worker/gatekeeper 均瘦身移出）、grant_direct_link（2人 Room）、swarm_ctl 包络/禁 PID、room_ctl 禁 moderated。
	hdrsLease := map[string]string{
		HeaderAgentID:    "w1",
		HeaderInstanceID: "inst-1",
		HeaderRunEpoch:   "1",
		HeaderSessionID:  "sess-1",
		HeaderTurnID:     "turn-1",
		HeaderToolCallID: "tc-100",
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":90,"method":"tools/call","params":{"name":"lease_op","arguments":{"action":"publish","repo_id":"repo-1","target_ref":"refs/heads/main"}}}`, hdrsLease); resp.Error == nil {
		t.Fatalf("worker 端点瘦身后严禁再暴露 lease_op")
	}
	if resp := callTool(PathGatekeeper, `{"jsonrpc":"2.0","id":91,"method":"tools/call","params":{"name":"lease_op","arguments":{"action":"publish","repo_id":"repo-1","target_ref":"refs/heads/main"}}}`, hdrsLease); resp.Error == nil {
		t.Fatalf("gatekeeper 端点瘦身后严禁再暴露 lease_op（已迁至 operator）")
	}
	if resp := callTool(PathGatekeeper, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"grant_direct_link","arguments":{"peer_ref":"bob-coord","ttl":300,"max_msgs":10}}}`, nil); resp.Error != nil {
		t.Fatalf("grant_direct_link 合法参数应成功: %+v", resp.Error)
	}
	if resp := callTool(PathGatekeeper, `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"swarm_ctl","arguments":{"action":"add","name":"x","template":"unapproved-tpl"}}}`, nil); resp.Error == nil {
		t.Fatalf("超出 Profile 模板包络的 swarm_ctl add 应触发 SOVEREIGN_SIGNOFF_REQUIRED")
	}
	if resp := callTool(PathGatekeeper, `{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"swarm_ctl","arguments":{"action":"retire","pid":1234}}}`, nil); resp.Error == nil {
		t.Fatalf("swarm_ctl 携带原始 pid 必须被拒绝")
	}
	if resp := callTool(PathGatekeeper, `{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"create","rhythm":"moderated"}}}`, nil); resp.Error == nil {
		t.Fatalf("Wave 1 room_ctl 必须拒绝 moderated 模式")
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"entry","intent":"round_entry"}}}`, nil); resp.Error == nil {
		t.Fatalf("盲评 round_entry 缺少 round 必须返 ROUND_MISMATCH")
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"swarm_park","arguments":{"watches":[]}}}`, hdrs); resp.Error == nil {
		t.Fatalf("swarm_park 显式空 watches:[] 必须被拒绝")
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"board_read","arguments":{"seqs":[1,2]}}}`, hdrs); resp.Error != nil || collab.readCalls != 1 {
		t.Fatalf("board_read(seqs) 定点回查应走 CollabEngine 且不推进游标: resp=%+v readCalls=%d", resp, collab.readCalls)
	}
	// 子代理 board_read 绝不推进父游标；父会话随后 board_read 应仍从 seq=0 读取并推进服务端托管游标至 5。
	subHdrs := map[string]string{
		HeaderAgentID:  "w1",
		HeaderSubagent: "true",
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"board_read","arguments":{"scope_ref":"board://hub-alice/sw-1/1"}}}`, subHdrs); resp.Error != nil {
		t.Fatalf("子代理 board_read 失败: %+v", resp.Error)
	}
	if seq, err := runner.ReadCursorSeq(ctx, "w1", "board://hub-alice/sw-1/1"); err != nil || seq != 0 {
		t.Fatalf("子代理读严禁推进父会话游标，期望 0，实际 %d err=%v", seq, err)
	}
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":18,"method":"tools/call","params":{"name":"board_read","arguments":{"scope_ref":"board://hub-alice/sw-1/1"}}}`, map[string]string{HeaderAgentID: "w1"}); resp.Error != nil {
		t.Fatalf("父会话首次 board_read 失败: %+v", resp.Error)
	}
	if seq, err := runner.ReadCursorSeq(ctx, "w1", "board://hub-alice/sw-1/1"); err != nil || seq != 5 {
		t.Fatalf("父会话 board_read 应推进服务端托管游标至 5，实际 %d err=%v", seq, err)
	}
	// 父会话第二次 board_read（无模型侧 since）应自动带上 AfterRef.Seq=5！
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":19,"method":"tools/call","params":{"name":"board_read","arguments":{"scope_ref":"board://hub-alice/sw-1/1"}}}`, map[string]string{HeaderAgentID: "w1"}); resp.Error != nil {
		t.Fatalf("父会话二次 board_read 失败: %+v", resp.Error)
	}
	if collab.lastAfterSeq != 5 {
		t.Fatalf("父会话二次 board_read 应自动携带服务端游标 after_seq=5，实际 %d", collab.lastAfterSeq)
	}

	// 7. 显式开启 Wave 2 /mcp/v1/operator 开关后按需挂载（含迁入的 lease_op），且不影响 Wave 1 GoldenHashes 纯净性。
	opPool, err := NewPool(PoolConfig{
		AuthorityID:            "hub-alice",
		NodeID:                 "node-1",
		Workspace:              ws,
		EnableOperatorEndpoint: true,
	})
	if err != nil {
		t.Fatalf("开启 operator 端点创建失败: %v", err)
	}
	recOpOn := httptest.NewRecorder()
	opPool.ServeHTTP(recOpOn, httptest.NewRequest(http.MethodPost, PathOperator, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)))
	if recOpOn.Code != http.StatusOK {
		t.Fatalf("显式开启后 /mcp/v1/operator 应返回 200，实际 %d", recOpOn.Code)
	}
	recLeaseOp := httptest.NewRecorder()
	reqLeaseOp := httptest.NewRequest(http.MethodPost, PathOperator, strings.NewReader(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"lease_op","arguments":{"action":"publish","repo_id":"repo-1","target_ref":"refs/heads/main"}}}`))
	for k, v := range hdrsLease {
		reqLeaseOp.Header.Set(k, v)
	}
	opPool.ServeHTTP(recLeaseOp, reqLeaseOp)
	var leaseOpResp rpcResponse
	if err := json.Unmarshal(recLeaseOp.Body.Bytes(), &leaseOpResp); err != nil || leaseOpResp.Error != nil || ws.publishCalls != 1 {
		t.Fatalf("operator lease_op(publish) 应直连 WorkspaceManager.PublishRef: err=%v resp=%+v publishCalls=%d", err, leaseOpResp, ws.publishCalls)
	}
	if gh, _ := GoldenHashes(); len(gh) != 4 {
		t.Fatalf("GoldenHashes 必须保持 Wave 1 的 4 活跃端点纯净，实际 %d", len(gh))
	}
}

func TestUDSServerAndStdioBridgeLargeFrame(t *testing.T) {
	ctx := context.Background()
	pool, err := NewPool(PoolConfig{AuthorityID: "hub-alice", NodeID: "node-1", Collab: &stubCollab{}})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}
	sockPath := filepath.Join(t.TempDir(), "agent.sock")
	udsSrv, err := StartUDSServer(sockPath, pool, CallAttribution{AgentID: "worker-uds", InstanceID: "inst-uds", RunEpoch: 1})
	if err != nil {
		t.Fatalf("StartUDSServer 失败: %v", err)
	}
	defer udsSrv.Close(ctx)

	// 构造 > 80KB 大载荷 JSON-RPC 帧，验证有界 bufio.Reader 彻底规避 bufio.Scanner 64KB 截断地雷。
	largeBody := strings.Repeat("x", 80*1024)
	largeReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "board_post",
			"arguments": map[string]any{"body": largeBody},
		},
	})
	input := append(largeReq, '\n')
	var output bytes.Buffer

	bridge := &StdioBridge{
		SocketPath:   sockPath,
		EndpointPath: PathWorker,
		Attribution:  CallAttribution{AgentID: "worker-uds", InstanceID: "inst-uds", RunEpoch: 1},
	}
	if err := bridge.Serve(ctx, bytes.NewReader(input), &output); err != nil {
		t.Fatalf("StdioBridge 处理 80KB 大帧失败: %v", err)
	}
	var resp rpcResponse
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &resp); err != nil || resp.Error != nil {
		t.Fatalf("StdioBridge 大帧响应异常: err=%v resp=%+v", err, resp)
	}

	// 验证 UDS 后端重启期间保活：停服时返 UDS_DISCONNECTED，重启后直发 tools/call 免重握手自动恢复！
	_ = udsSrv.Close(ctx)
	var downOut bytes.Buffer
	downReq := []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"while-down"}}}` + "\n")
	if err := bridge.Serve(ctx, bytes.NewReader(downReq), &downOut); err != nil {
		t.Fatalf("UDS 断开期间桥进程不应异常退出: %v", err)
	}
	var downResp rpcResponse
	if err := json.Unmarshal(bytes.TrimSpace(downOut.Bytes()), &downResp); err != nil || downResp.Error == nil || !strings.Contains(downResp.Error.Message, "UDS_DISCONNECTED") {
		t.Fatalf("停服期间应返 UDS_DISCONNECTED 错误，实际 %+v", downResp)
	}

	udsSrv2, err := StartUDSServer(sockPath, pool, CallAttribution{AgentID: "worker-uds", InstanceID: "inst-uds", RunEpoch: 1})
	if err != nil {
		t.Fatalf("重启 UDSServer 失败: %v", err)
	}
	defer udsSrv2.Close(ctx)
	var upOut bytes.Buffer
	upReq := []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"after-restart"}}}` + "\n")
	if err := bridge.Serve(ctx, bytes.NewReader(upReq), &upOut); err != nil {
		t.Fatalf("重启后无握手直调 tools/call 失败: %v", err)
	}
	var upResp rpcResponse
	if err := json.Unmarshal(bytes.TrimSpace(upOut.Bytes()), &upResp); err != nil || upResp.Error != nil {
		t.Fatalf("重启后无握手直调 tools/call 响应异常: err=%v resp=%+v", err, upResp)
	}
}

type stubRefResolver struct {
	entries map[string]*nervv1.ResolveRefResponse
}

func (s *stubRefResolver) ResolveRef(_ context.Context, _ *nervv1.Principal, uri string, _ *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	if resp, ok := s.entries[uri]; ok {
		return resp, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "引用未找到: %s", uri)
}

func TestP2_02_BoardAndForumPostResolveParentEventDigest(t *testing.T) {
	boardParentURI := "board://hub-alice/sw-1/1/3"
	forumParentURI := "forum://hub-alice/project.p1/1/7"
	brokenParentURI := "board://hub-alice/sw-1/1/9"

	boardDigest := sha256.Sum256([]byte("board-parent-3"))
	forumDigest := sha256.Sum256([]byte("forum-parent-7"))

	resolver := &stubRefResolver{
		entries: map[string]*nervv1.ResolveRefResponse{
			boardParentURI: {
				Uri: boardParentURI,
				Message: &nervv1.BoardMessage{
					Ref: &nervv1.EventRef{
						StreamKey: &nervv1.StreamKey{
							AuthorityId: "hub-alice",
							ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
							ScopeId:     "sw-1",
							HomeEpoch:   1,
						},
						Seq:         3,
						EventDigest: boardDigest[:],
					},
					Body: "parent board post",
				},
			},
			forumParentURI: {
				Uri: forumParentURI,
				Message: &nervv1.BoardMessage{
					Ref: &nervv1.EventRef{
						StreamKey: &nervv1.StreamKey{
							AuthorityId: "hub-alice",
							ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT,
							ScopeId:     "p1",
							HomeEpoch:   1,
						},
						Seq:         7,
						EventDigest: forumDigest[:],
					},
					Body: "parent forum post",
				},
			},
			brokenParentURI: {
				Uri: brokenParentURI,
				Message: &nervv1.BoardMessage{
					Ref: &nervv1.EventRef{
						StreamKey: &nervv1.StreamKey{
							AuthorityId: "hub-alice",
							ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
							ScopeId:     "sw-1",
							HomeEpoch:   1,
						},
						Seq:         9,
						EventDigest: nil, // 缺 32B 摘要必须被硬拒绝
					},
				},
			},
		},
	}

	collab := &stubCollab{}
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Collab:      collab,
		RefResolver: resolver,
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}

	callTool := func(ep, body string) rpcResponse {
		req := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(body))
		req.Header.Set(HeaderAgentID, "w-p202")
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解析响应失败: %v body=%s", err, rec.Body.String())
		}
		return out
	}

	// 1. board_post 携带 parents URI 时经 ResolveRef 补齐 32B event_digest 且通过 ComputeIntentDigest。
	respBoard := callTool(PathWorker, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_post","arguments":{"scope_ref":"board://hub-alice/sw-1/1","body":"reply","parents":["board://hub-alice/sw-1/1/3"]}}}`)
	if respBoard.Error != nil {
		t.Fatalf("board_post 带合法父引用应成功，实际错误: %+v", respBoard.Error)
	}
	if len(collab.submitted) != 1 {
		t.Fatalf("期望提交 1 条 SignedIntent，实际 %d", len(collab.submitted))
	}
	var env1 nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[0].GetRawEnvelopeBytes(), &env1); err != nil {
		t.Fatalf("解码 CanonicalEnvelope 失败: %v", err)
	}
	if len(env1.GetParents()) != 1 || !bytes.Equal(env1.GetParents()[0].GetEventDigest(), boardDigest[:]) {
		t.Fatalf("board_post 父引用未补齐 32B event_digest: %+v", env1.GetParents())
	}

	// 2. forum_post 携带 parents 与 source_refs 时经 ResolveRef 补齐 32B event_digest 并透传 RefUris。
	respForum := callTool(PathGardener, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"forum_post","arguments":{"scope":"project.p1","title":"RFC-2","body":"followup","parents":["forum://hub-alice/project.p1/1/7"],"source_refs":["board://hub-alice/sw-1/1/3"]}}}`)
	if respForum.Error != nil {
		t.Fatalf("forum_post 带合法父引用应成功，实际错误: %+v", respForum.Error)
	}
	if len(collab.submitted) != 2 {
		t.Fatalf("期望累计提交 2 条 SignedIntent，实际 %d", len(collab.submitted))
	}
	var env2 nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[1].GetRawEnvelopeBytes(), &env2); err != nil {
		t.Fatalf("解码 forum CanonicalEnvelope 失败: %v", err)
	}
	if len(env2.GetParents()) != 1 || !bytes.Equal(env2.GetParents()[0].GetEventDigest(), forumDigest[:]) {
		t.Fatalf("forum_post 父引用未补齐 32B event_digest: %+v", env2.GetParents())
	}
	if len(env2.GetRefUris()) != 1 || env2.GetRefUris()[0] != boardParentURI {
		t.Fatalf("forum_post 未保留 source_refs -> RefUris: %+v", env2.GetRefUris())
	}

	// 3. 负测：缺失/无 32B 摘要的父引用必须硬拒绝，绝不静默提交空摘要 parent。
	if resp := callTool(PathWorker, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"board_post","arguments":{"scope_ref":"board://hub-alice/sw-1/1","body":"bad","parents":["board://hub-alice/sw-1/1/9"]}}}`); resp.Error == nil {
		t.Fatalf("缺少 32B event_digest 的父引用必须被拒绝")
	}
	if resp := callTool(PathGardener, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"forum_post","arguments":{"scope":"project.p1","title":"bad","body":"bad","parents":["forum://hub-alice/project.p1/1/404"]}}}`); resp.Error == nil {
		t.Fatalf("不存在的父引用 URI 必须被拒绝")
	}
}

func TestB09_MCPRoomCtlVoidRoundDoesNotArchiveRoom(t *testing.T) {
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	collab := &stubCollab{}
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Store:       db,
		Runner:      runner,
		Collab:      collab,
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"void_round","room_id":"room://hub-alice/rm-b09/1","rounds":2,"summary_body":"取消本轮"}}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Nerv-Agent-Id", "mod-1")
	req.Header.Set("X-Nerv-Owner-Id", "owner_alice")
	rec := httptest.NewRecorder()
	pool.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP %d body=%s", rec.Code, rec.Body.String())
	}
	var rpcResp rpcResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &rpcResp); err != nil {
		t.Fatalf("解析响应失败: %v", err)
	}
	if rpcResp.Error != nil {
		t.Fatalf("room_ctl(void_round) 应成功提交，实际错误: %+v", rpcResp.Error)
	}
	if len(collab.submitted) != 1 {
		t.Fatalf("预期提交 1 条 SignedIntent，实际 %d", len(collab.submitted))
	}
	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[0].GetRawEnvelopeBytes(), &env); err != nil {
		t.Fatalf("解码 CanonicalEnvelope 失败: %v", err)
	}
	if env.GetPayloadType() != "nerv.v1.ControlRoomRequest" {
		t.Fatalf("B-09 违背：void_round 严禁提交 RoomArchivedEvent，必须走 ControlRoomRequest，实际 %q", env.GetPayloadType())
	}
	var ctl nervv1.ControlRoomRequest
	if err := proto.Unmarshal(env.GetPayload(), &ctl); err != nil {
		t.Fatalf("解码 ControlRoomRequest 失败: %v", err)
	}
	if ctl.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND ||
		ctl.GetRound() != 2 ||
		ctl.GetRoomScopeRef() != "room://hub-alice/rm-b09/1" ||
		ctl.GetSummaryBody() != "取消本轮" {
		t.Fatalf("ControlRoomRequest 载荷不符: %+v", &ctl)
	}
}

func TestRoomCtlInviteSubmitsControlRoomInviteNotArchive(t *testing.T) {
	collab := &stubCollab{}
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Collab:      collab,
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"invite","room_id":"room://hub-alice/rm-inv/1","participants":["worker-b"]}}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderAgentID, "coord-1")
	rec := httptest.NewRecorder()
	pool.ServeHTTP(rec, req)
	var rpcResp rpcResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &rpcResp); err != nil || rpcResp.Error != nil {
		t.Fatalf("room_ctl(invite) 失败: err=%v resp=%+v", err, rpcResp)
	}
	if len(collab.submitted) != 1 {
		t.Fatalf("预期提交 1 条 SignedIntent，实际 %d", len(collab.submitted))
	}
	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[0].GetRawEnvelopeBytes(), &env); err != nil {
		t.Fatalf("解码 CanonicalEnvelope 失败: %v", err)
	}
	if env.GetPayloadType() != "nerv.v1.ControlRoomRequest" {
		t.Fatalf("room_ctl(invite) 严禁提交 RoomArchivedEvent，必须走 ControlRoomRequest，实际 %q", env.GetPayloadType())
	}
	var ctl nervv1.ControlRoomRequest
	if err := proto.Unmarshal(env.GetPayload(), &ctl); err != nil {
		t.Fatalf("解码 ControlRoomRequest 失败: %v", err)
	}
	if ctl.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE ||
		len(ctl.GetParticipants()) != 1 || ctl.GetParticipants()[0].GetParticipantId() != "worker-b" {
		t.Fatalf("ControlRoomRequest(INVITE) 载荷不符: %+v", &ctl)
	}
}

func TestBoardPostDefaultChannelFollowsActiveTurnOrFallsBackMain(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: delivery.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	runner, err := delivery.NewRunner(delivery.Config{
		NodeID:      "node-1",
		AuthorityID: "hub-alice",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	collab := &stubCollab{}
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Store:       db,
		Runner:      runner,
		Collab:      collab,
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}

	callBoardPost := func(argsJSON string) *nervv1.CanonicalEnvelope {
		t.Helper()
		before := len(collab.submitted)
		req := httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_post","arguments":`+argsJSON+`}}`,
		))
		req.Header.Set(HeaderAgentID, "w-ch")
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Error != nil {
			t.Fatalf("board_post 调用失败: err=%v resp=%+v", err, out)
		}
		if len(collab.submitted) != before+1 {
			t.Fatalf("期望新增 1 条提交，实际 %d", len(collab.submitted)-before)
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(collab.submitted[len(collab.submitted)-1].GetRawEnvelopeBytes(), &env); err != nil {
			t.Fatalf("解码 CanonicalEnvelope 失败: %v", err)
		}
		return &env
	}

	// 1. Swarm 作用域无 selector 且无活跃回合 -> 兜底默认 "main"。
	if env := callBoardPost(`{"scope_ref":"board://hub-alice/sw-1/1","body":"default-main"}`); env.GetChannel() != "main" {
		t.Fatalf("Swarm 无 selector 应兜底归属 main，实际 %q", env.GetChannel())
	}

	// 2. Swarm 作用域显式指定 selector -> 严格尊重显式频道。
	if env := callBoardPost(`{"scope_ref":"board://hub-alice/sw-1/1","selector":"ops","body":"explicit-ops"}`); env.GetChannel() != "ops" {
		t.Fatalf("显式 selector=ops 应保留 ops，实际 %q", env.GetChannel())
	}

	// 3. Room 作用域无 selector -> 保持空频道（不强行写 main）。
	if env := callBoardPost(`{"scope_ref":"room://hub-alice/rm-1/1","body":"room-msg"}`); env.GetChannel() != "" {
		t.Fatalf("Room 无 selector 应保持空频道，实际 %q", env.GetChannel())
	}
}
