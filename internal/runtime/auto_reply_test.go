package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/delivery"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

type recordingCollab struct {
	mu          sync.Mutex
	intents     []*nervv1.SignedIntent
	envelopes   []*nervv1.CanonicalEnvelope
	seq         uint64
	seenOpKeys  map[string]*nervv1.OpResult
	uniqueCount int
}

func newRecordingCollab() *recordingCollab {
	return &recordingCollab{seenOpKeys: make(map[string]*nervv1.OpResult)}
}

func (c *recordingCollab) Submit(_ context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	k := intent.GetOpKey().GetIssuer() + "|" + intent.GetOpKey().GetSubjectId() + "|" + intent.GetOpKey().GetTargetScope() + "|" + intent.GetOpKey().GetOpId()
	if prev, ok := c.seenOpKeys[k]; ok {
		return prev, nil
	}
	c.seq++
	c.uniqueCount++
	c.intents = append(c.intents, proto.Clone(intent).(*nervv1.SignedIntent))

	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(intent.GetRawEnvelopeBytes(), &env); err == nil {
		c.envelopes = append(c.envelopes, &env)
	}
	res := &nervv1.OpResult{
		Key:    intent.GetOpKey(),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         intent.GetOpKey(),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			EventRef:      &nervv1.EventRef{StreamKey: env.GetTargetStream(), Seq: c.seq},
		},
	}
	c.seenOpKeys[k] = res
	return res, nil
}

func (c *recordingCollab) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := key.GetIssuer() + "|" + key.GetSubjectId() + "|" + key.GetTargetScope() + "|" + key.GetOpId()
	if prev, ok := c.seenOpKeys[k]; ok {
		return prev, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
}

func (c *recordingCollab) ReadMessages(context.Context, *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	return &nervv1.ReadMessagesResponse{}, nil
}

func (c *recordingCollab) SearchForum(context.Context, *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	return &nervv1.SearchForumResponse{}, nil
}

func (c *recordingCollab) QueryTrace(context.Context, *nervv1.Principal, *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	return &nervv1.QueryTraceResponse{}, nil
}

func (c *recordingCollab) AppliedThrough(context.Context, *nervv1.StreamKey) (*nervv1.EventRef, error) {
	return nil, nil
}

func (c *recordingCollab) snapshot() ([]*nervv1.SignedIntent, []*nervv1.CanonicalEnvelope, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	intents := append([]*nervv1.SignedIntent(nil), c.intents...)
	envs := append([]*nervv1.CanonicalEnvelope(nil), c.envelopes...)
	return intents, envs, c.uniqueCount
}

type captureFrameDriver struct {
	fakeRuntimeDriver
	mu     sync.Mutex
	frames []*nervv1.DeliveryFrame
}

func (d *captureFrameDriver) SubmitTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	d.mu.Lock()
	d.frames = append(d.frames, proto.Clone(frame).(*nervv1.DeliveryFrame))
	d.mu.Unlock()
	return &nervv1.OpResult{Key: key, Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}

func (d *captureFrameDriver) lastFrame() *nervv1.DeliveryFrame {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.frames) == 0 {
		return nil
	}
	return d.frames[len(d.frames)-1]
}

func setupAutoReplyRuntime(t *testing.T) (*Runtime, *recordingCollab, *captureFrameDriver) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	collab := newRecordingCollab()
	drv := &captureFrameDriver{}
	rt, err := New(Config{
		NodeID:      "node-auto",
		AuthorityID: "hub-auto",
		Store:       db,
		Drivers:     fakeRuntimeRegistry{d: drv},
		Collab:      collab,
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	t.Cleanup(func() { _ = rt.Close() })

	if _, _, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-auto", SubjectId: "owner-alice", TargetScope: "agent:ag-auto", OpId: "start-ag-auto",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "ag-auto", SwarmId: "sw-auto", OwnerId: "owner-alice", NodeId: "node-auto",
			Harness: "sdk", InstanceId: "inst-auto-1", RunEpoch: 1, Role: "coordinator",
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	return rt, collab, drv
}

func makeSwarmFrame(seq uint64, from, body string, channel string) *nervv1.DeliveryFrame {
	var domains []string
	if channel != "" {
		domains = []string{"channel:" + channel}
	}
	return &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           from,
		OwnerId:        "owner-alice",
		Trust:          "same_owner_open",
		SourceDomains:  domains,
		ContentKind:    "board_message",
		EventRef: &nervv1.EventRef{
			StreamKey: &nervv1.StreamKey{
				AuthorityId: "hub-auto",
				ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
				ScopeId:     "sw-auto",
				HomeEpoch:   1,
			},
			Seq: seq,
		},
		EventUri: "board://hub-auto/sw-auto/1/1",
		Payload:  []byte(body),
	}
}

func TestTurnAutoReplyPlainTextContextHeaderAndIdempotency(t *testing.T) {
	ctx := context.Background()
	rt, collab, drv := setupAutoReplyRuntime(t)

	// 1. 投递人类消息并核验入模帧附带清晰结构化上下文来源头。
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "你好，帮我查一下状态", "")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	delivered := drv.lastFrame()
	if delivered == nil {
		t.Fatalf("期望驱动收到 SubmitTurn 帧")
	}
	wantPayload := "[nerv.message scope=board://hub-auto/sw-auto/1 uri=board://hub-auto/sw-auto/1/1 seq=#1 from=owner-alice]\n你好，帮我查一下状态"
	if string(delivered.GetPayload()) != wantPayload {
		t.Fatalf("入模结构化上下文头不符:\ngot =%q\nwant=%q", string(delivered.GetPayload()), wantPayload)
	}

	// 2. 驱动开轮并发射混合流块（助手正文 + 思维链 + 工具 diff + pty），本轮严禁混入非正文噪音。
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-plain-1"})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-plain-1", SurfaceChunkKind: "reasoning_delta", SurfacePayload: []byte("internal thought")})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-plain-1", SurfaceChunkKind: "tool_diff", SurfacePayload: []byte("diff --git a/x b/x")})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-plain-1", SurfaceChunkKind: "pty_viewport", SurfacePayload: []byte("$ ps aux")})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-plain-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("你好！")})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-plain-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("当前所有节点均在线。")})

	// 3. 回合正常完成且模型未调用 board_post -> 自动桥接上板！
	if err := rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-plain-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	}); err != nil {
		t.Fatalf("HandleDriverFact(TurnClosed) 失败: %v", err)
	}

	intents, envs, uniq := collab.snapshot()
	if uniq != 1 || len(envs) != 1 {
		t.Fatalf("期望自动回板精确提交 1 条消息，实际 unique=%d envs=%d", uniq, len(envs))
	}
	if envs[0].GetFrom() != "ag-auto" || envs[0].GetPayloadType() != payloadTypeMessagePosted {
		t.Fatalf("自动回板身份或类型不符: from=%q type=%q", envs[0].GetFrom(), envs[0].GetPayloadType())
	}
	if envs[0].GetChannel() != "main" {
		t.Fatalf("Swarm 非 DM 自动回板在触发频道为空时应兜底归属 main，实际 %q", envs[0].GetChannel())
	}
	if envs[0].GetSubjectSubpath() != "board.post" {
		t.Fatalf("Swarm 看板自动回板必须补齐 SubjectSubpath=board.post，实际 %q", envs[0].GetSubjectSubpath())
	}
	var posted nervv1.MessagePostedEvent
	if err := proto.Unmarshal(envs[0].GetPayload(), &posted); err != nil {
		t.Fatalf("解析 MessagePostedEvent 失败: %v", err)
	}
	if posted.GetBody() != "你好！当前所有节点均在线。" {
		t.Fatalf("自动回板正文不符（疑似混入噪音）: got=%q", posted.GetBody())
	}
	wantOpID := deterministicAutoReplyOpID(delivery.TurnAutoReply{
		AgentID: "ag-auto", InstanceID: "inst-auto-1", RunEpoch: 1, TurnID: "turn-plain-1",
	})
	if intents[0].GetOpKey().GetOpId() != wantOpID {
		t.Fatalf("确定性幂等 OpId 不符: got=%q want=%q", intents[0].GetOpKey().GetOpId(), wantOpID)
	}

	// 4. 重放相同 TurnClosed 事实以及直接重放 submitTurnAutoReply 均必须 100% 幂等零重复！
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 3, Kind: spi.FactTurnClosed, TurnID: "turn-plain-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})
	if err := submitTurnAutoReply(ctx, "hub-auto", "node-auto", collab, time.Now, delivery.TurnAutoReply{
		AgentID: "ag-auto", OwnerID: "owner-alice", NodeID: "node-auto", SwarmID: "sw-auto",
		InstanceID: "inst-auto-1", RunEpoch: 1, TurnID: "turn-plain-1",
		ScopeRef: "board://hub-auto/sw-auto/1", CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
		AssistantText: "你好！当前所有节点均在线。",
	}); err != nil {
		t.Fatalf("幂等重放 submitTurnAutoReply 不应失败: %v", err)
	}
	if _, _, uniqAfter := collab.snapshot(); uniqAfter != 1 {
		t.Fatalf("重复关闭或重放严禁产生重复发帖，实际 unique=%d", uniqAfter)
	}
}

func TestTurnAutoReplyNoDuplicateAfterBoardPostAndDMChannelRouting(t *testing.T) {
	ctx := context.Background()
	rt, collab, _ := setupAutoReplyRuntime(t)

	// 1. 模型本轮已主动调用 MCP board_post（模拟真实 HTTP MCP 代理仅注 X-Nerv-Agent-Id，无 TurnID）-> 零重复发帖！
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "请主动回板", "")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-mcp-1"})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-mcp-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("我已通过工具发帖")})

	req := httptest.NewRequest(http.MethodPost, mcp.PathGatekeeper, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"主动上板汇报"}}}`))
	req.Header.Set(mcp.HeaderAgentID, "ag-auto")
	rec := httptest.NewRecorder()
	rt.MCPPool.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("MCP board_post 调用失败: code=%d body=%s", rec.Code, rec.Body.String())
	}

	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-mcp-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})
	_, envs, uniq := collab.snapshot()
	if uniq != 1 || len(envs) != 1 {
		t.Fatalf("已调用 board_post 时严禁再自动回板，期望 1 条，实际 unique=%d", uniq)
	}
	var posted nervv1.MessagePostedEvent
	_ = proto.Unmarshal(envs[0].GetPayload(), &posted)
	if posted.GetBody() != "主动上板汇报" {
		t.Fatalf("应仅保留主动 board_post 正文，实际 %q", posted.GetBody())
	}

	// 2. DM 私信频道触发且模型仅输出纯文本未调 dm_send -> 原样自动发回原 DM 频道！
	dmChan, err := spi.FormatDMChannel("owner-alice", "ag-auto")
	if err != nil {
		t.Fatalf("FormatDMChannel 失败: %v", err)
	}
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(2, "owner-alice", "私信问个问题", dmChan)); err != nil {
		t.Fatalf("EnqueueEvent(DM) 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "turn-dm-1"})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "turn-dm-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("私信回复内容")})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 4, Kind: spi.FactTurnClosed, TurnID: "turn-dm-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	_, envs, uniq = collab.snapshot()
	if uniq != 2 || len(envs) != 2 {
		t.Fatalf("DM 纯文本回复应自动发回 DM 频道，期望累计 2 条，实际 %d", uniq)
	}
	dmEnv := envs[1]
	if dmEnv.GetPayloadType() != payloadTypeDirectMessage || dmEnv.GetChannel() != dmChan || dmEnv.GetTo() != "owner-alice" {
		t.Fatalf("DM 自动回板目标不符: type=%q ch=%q to=%q wantCh=%q", dmEnv.GetPayloadType(), dmEnv.GetChannel(), dmEnv.GetTo(), dmChan)
	}
	var dmEv nervv1.DirectMessageSentEvent
	_ = proto.Unmarshal(dmEnv.GetPayload(), &dmEv)
	if dmEv.GetBody() != "私信回复内容" {
		t.Fatalf("DM 自动回板正文不符: %q", dmEv.GetBody())
	}
}

func TestTurnAutoReplyFailureVisibilityAndAwaitingHumanSilence(t *testing.T) {
	ctx := context.Background()
	rt, collab, _ := setupAutoReplyRuntime(t)

	// 1. 回合因等待人类审批关闭（AWAITING_HUMAN）-> 严禁发失败错误刷屏。
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "执行命令", "")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-wait-1"})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-wait-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_AWAITING_HUMAN,
	})
	if _, _, uniq := collab.snapshot(); uniq != 0 {
		t.Fatalf("AWAITING_HUMAN 不应触发失败汇报，实际提交 %d 条", uniq)
	}

	// 2. 回合失败携带 ErrorDetail（如 codex 403 / workspace routing discovery failed）-> 自动在对话板发可见失败提示并写入 BlockedReason！
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "turn-fail-1"})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset:      4,
		Kind:        spi.FactTurnClosed,
		TurnID:      "turn-fail-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED,
		ErrorDetail: "workspace routing discovery failed (403 Forbidden)",
	})

	_, envs, uniq := collab.snapshot()
	if uniq != 1 || len(envs) != 1 {
		t.Fatalf("回合失败应自动发 1 条可见失败提示，实际 %d 条", uniq)
	}
	var posted nervv1.MessagePostedEvent
	_ = proto.Unmarshal(envs[0].GetPayload(), &posted)
	if !strings.Contains(posted.GetBody(), "CRASHED") || !strings.Contains(posted.GetBody(), "workspace routing discovery failed (403 Forbidden)") {
		t.Fatalf("失败提示必须包含 CloseReason 与 ErrorDetail，实际: %q", posted.GetBody())
	}
	exp, err := rt.Runner.Explain(ctx, "ag-auto")
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	if !strings.Contains(exp.GetBlockedReason(), "workspace routing discovery failed") {
		t.Fatalf("Explain BlockedReason 应透传 ErrorDetail，实际: %q", exp.GetBlockedReason())
	}
}

func TestTurnAutoReplyBoundedUTF8AndStateChangedCallback(t *testing.T) {
	ctx := context.Background()
	rt, collab, _ := setupAutoReplyRuntime(t)

	var mu sync.Mutex
	var stateEvents []string
	rt.SetOnAgentStateChanged(func(agentID string) {
		mu.Lock()
		stateEvents = append(stateEvents, agentID)
		mu.Unlock()
	})

	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "生成长回复", "")); err != nil {
		t.Fatalf("EnqueueEvent 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-big-1"})
	// 混合注入原始 ACP 思维链 JSON + 元事件 JSON + 超 64KB 中文正文，核验严格过滤与 UTF-8 安全上限截断。
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "turn-big-1", SurfaceChunkKind: "token_delta",
		SurfacePayload: []byte(`{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"不要泄露思考"}}}`),
	})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "turn-big-1", SurfaceChunkKind: "token_delta",
		SurfacePayload: []byte(`{"update":{"sessionUpdate":"available_commands_update","availableCommands":[]}}`),
	})
	bigChunk := strings.Repeat("中", delivery.MaxTurnReplyBytes/2) // > 64KB
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Kind: spi.FactSurfaceChunk, TurnID: "turn-big-1", SurfaceChunkKind: "token_delta",
		SurfacePayload: []byte(bigChunk),
	})
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-big-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	_, envs, uniq := collab.snapshot()
	if uniq != 1 {
		t.Fatalf("期望 1 条自动回板，实际 %d", uniq)
	}
	var posted nervv1.MessagePostedEvent
	_ = proto.Unmarshal(envs[0].GetPayload(), &posted)
	body := posted.GetBody()
	if len(body) == 0 || len(body) > delivery.MaxTurnReplyBytes || !utf8.ValidString(body) {
		t.Fatalf("超长正文必须按 64KB UTF-8 边界截断: len=%d validUTF8=%v", len(body), utf8.ValidString(body))
	}
	if strings.Contains(body, "不要泄露思考") || strings.Contains(body, "available_commands_update") {
		t.Fatalf("自动回板严禁混入思考链或协议元事件")
	}

	mu.Lock()
	gotStates := len(stateEvents)
	mu.Unlock()
	if gotStates < 3 {
		t.Fatalf("SetOnAgentStateChanged 应在 SUBMITTING / WORKING / WAITING 时即时触发（期望 >=3 次），实际 %d 次", gotStates)
	}
}

func TestBoardPostInheritsActivePublicChannelAndNeverLeaksDMChannel(t *testing.T) {
	ctx := context.Background()
	rt, collab, _ := setupAutoReplyRuntime(t)

	postViaMCP := func(body string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, mcp.PathGatekeeper, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_post","arguments":{"body":"`+body+`"}}}`,
		))
		req.Header.Set(mcp.HeaderAgentID, "ag-auto")
		rec := httptest.NewRecorder()
		rt.MCPPool.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"error"`) {
			t.Fatalf("MCP board_post(%s) 失败: code=%d body=%s", body, rec.Code, rec.Body.String())
		}
	}

	// 1. 公开频道 "arch" 触发的活跃回合：board_post 不传 selector 必须继承 "arch"。
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "arch topic", "arch")); err != nil {
		t.Fatalf("EnqueueEvent(arch) 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "turn-arch-1"})
	postViaMCP("arch-reply")
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "turn-arch-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	// 2. DM 频道触发的活跃回合：board_post 不传 selector 严禁写成 dm.*，必须兜底落 "main"。
	dmChan, err := spi.FormatDMChannel("owner-alice", "ag-auto")
	if err != nil {
		t.Fatalf("FormatDMChannel 失败: %v", err)
	}
	if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(2, "owner-alice", "dm prompt", dmChan)); err != nil {
		t.Fatalf("EnqueueEvent(dm) 失败: %v", err)
	}
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "turn-dm-2"})
	postViaMCP("public-from-dm-turn")
	_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
		Offset: 4, Kind: spi.FactTurnClosed, TurnID: "turn-dm-2",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	_, envs, uniq := collab.snapshot()
	if uniq != 2 || len(envs) != 2 {
		t.Fatalf("期望 2 条 board_post，实际 unique=%d", uniq)
	}
	if envs[0].GetChannel() != "arch" {
		t.Fatalf("arch 回合无 selector board_post 应归属 arch，实际 %q", envs[0].GetChannel())
	}
	if envs[1].GetChannel() != "main" {
		t.Fatalf("DM 回合主动 board_post 无 selector 应兜底归属 main 而非 dm.*，实际 %q", envs[1].GetChannel())
	}
}

func TestTurnAutoReplySuppressionOnParkMixedScopeCancelAndMultiSegmentNewline(t *testing.T) {
	ctx := context.Background()

	// 1. 模型本回合已主动调用 swarm_park 切入静默（ARMED）：即使输出了过程文本，结轮也不得 auto_reply 刷屏。
	t.Run("SuppressAfterSwarmPark", func(t *testing.T) {
		rt, collab, _ := setupAutoReplyRuntime(t)
		if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "收到请待命", "")); err != nil {
			t.Fatalf("EnqueueEvent 失败: %v", err)
		}
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-park-1"})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-park-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("已确认，保持待命。")})
		pRes, err := rt.Runner.Park(ctx, "ag-auto", spi.ParkRequest{MentionsOnly: true})
		if err != nil || pRes.Status != spi.ParkStatusArmed {
			t.Fatalf("swarm_park 应进入 ARMED，实际 %+v err=%v", pRes, err)
		}
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
			Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-park-1",
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
		})
		if _, _, uniq := collab.snapshot(); uniq != 0 {
			t.Fatalf("本轮已主动 swarm_park 选择静默时应抑制 auto_reply，实际提交 %d 条", uniq)
		}
	})

	// 2. 批次混合多作用域（同时含 board 与 room）：目标不唯一，抑制 auto_reply 避免跨作用域错投。
	t.Run("SuppressOnMixedMultiScopeBatch", func(t *testing.T) {
		rt, collab, _ := setupAutoReplyRuntime(t)
		// 先占住一个活跃回合，再同时入箱 board 与 room 两条消息，待第一轮结束后合批派发。
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-hold"})
		boardFrame := makeSwarmFrame(10, "owner-alice", "看板任务", "")
		roomFrame := &nervv1.DeliveryFrame{
			FrameVersion:   "v1",
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
			From:           "owner-alice",
			OwnerId:        "owner-alice",
			Trust:          "same_owner_open",
			ContentKind:    "board_message",
			EventRef: &nervv1.EventRef{
				StreamKey: &nervv1.StreamKey{
					AuthorityId: "hub-auto",
					ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
					ScopeId:     "room-100",
					HomeEpoch:   1,
				},
				Seq: 3,
			},
			EventUri: "room://hub-auto/room-100/1/3",
			Payload:  []byte("会议室消息"),
		}
		if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", boardFrame); err != nil {
			t.Fatalf("EnqueueEvent(board) 失败: %v", err)
		}
		if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", roomFrame); err != nil {
			t.Fatalf("EnqueueEvent(room) 失败: %v", err)
		}
		// 关闭占位回合，自动合批派发 board + room 混合批次。
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
			Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-hold",
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
		})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 3, Kind: spi.FactTurnOpened, TurnID: "t-mixed"})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-mixed", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("不应该跨作用域错投")})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
			Offset: 4, Kind: spi.FactTurnClosed, TurnID: "t-mixed",
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
		})
		if _, _, uniq := collab.snapshot(); uniq != 0 {
			t.Fatalf("混合多作用域批次应抑制 auto_reply 避免跨作用域错投，实际提交 %d 条", uniq)
		}
	})

	// 3. 同一回合多段输出间夹杂工具调用/思考块时，auto_reply 必须自动补换行分隔，绝不首尾粘连。
	t.Run("MultiSegmentOutputNewlineSeparator", func(t *testing.T) {
		rt, collab, _ := setupAutoReplyRuntime(t)
		if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "请分步汇报", "")); err != nil {
			t.Fatalf("EnqueueEvent 失败: %v", err)
		}
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-seg-1"})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-seg-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("第一段开始，")})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-seg-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("先查日志。")})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-seg-1", SurfaceChunkKind: "tool_call", SurfacePayload: []byte(`{"tool":"board_read"}`)})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-seg-1", SurfaceChunkKind: "tool_result", SurfacePayload: []byte(`{"status":"ok"}`)})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Kind: spi.FactSurfaceChunk, TurnID: "t-seg-1", SurfaceChunkKind: "token_delta", SurfacePayload: []byte("第二段结论：全部正常。")})
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
			Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-seg-1",
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
		})
		_, envs, uniq := collab.snapshot()
		if uniq != 1 || len(envs) != 1 {
			t.Fatalf("期望 1 条自动回板，实际 %d", uniq)
		}
		var posted nervv1.MessagePostedEvent
		_ = proto.Unmarshal(envs[0].GetPayload(), &posted)
		want := "第一段开始，先查日志。\n第二段结论：全部正常。"
		if posted.GetBody() != want {
			t.Fatalf("多段输出间缺少换行分隔:\ngot =%q\nwant=%q", posted.GetBody(), want)
		}
	})

	// 4. 主动 CancelTurn 触发 ABORTED 时必须抑制 [执行异常] auto_reply。
	t.Run("SuppressOnProactiveCancelTurn", func(t *testing.T) {
		rt, collab, _ := setupAutoReplyRuntime(t)
		if err := rt.Runner.EnqueueEvent(ctx, "ag-auto", makeSwarmFrame(1, "owner-alice", "长任务", "")); err != nil {
			t.Fatalf("EnqueueEvent 失败: %v", err)
		}
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-cancel-1"})
		if _, err := rt.Runner.CancelTurn(ctx, &nervv1.OpKey{
			Issuer: "hub-auto", SubjectId: "owner-alice", TargetScope: "agent:ag-auto", OpId: "cancel-auto-1",
		}, "ag-auto", "t-cancel-1"); err != nil {
			t.Fatalf("CancelTurn 失败: %v", err)
		}
		_ = rt.Runner.HandleDriverFact(ctx, "ag-auto", spi.DriverFact{
			Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-cancel-1",
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED,
			ErrorDetail: "stopReason=cancelled",
		})
		if _, _, uniq := collab.snapshot(); uniq != 0 {
			t.Fatalf("主动 CancelTurn 导致的 ABORTED 应抑制 auto_reply，实际提交 %d 条", uniq)
		}
	})
}
