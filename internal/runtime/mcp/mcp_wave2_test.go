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
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

type stubDMCollab struct {
	stubCollab
	boardMessages []*nervv1.BoardMessage
	dmMessages    []*nervv1.BoardMessage
	lastDMViewer  *nervv1.Principal
	lastDMReq     *nervv1.ReadDirectMessagesRequest
}

func (s *stubDMCollab) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	s.readCalls++
	s.lastAfterSeq = req.GetAfterRef().GetSeq()
	var out []*nervv1.BoardMessage
	for _, m := range s.boardMessages {
		if m.GetRef().GetSeq() > s.lastAfterSeq {
			out = append(out, m)
		}
	}
	return &nervv1.ReadMessagesResponse{Messages: out}, nil
}

func (s *stubDMCollab) ReadDirectMessages(_ context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error) {
	s.lastDMViewer = viewer
	s.lastDMReq = req
	afterSeq := req.GetAfterRef().GetSeq()
	beforeSeq := req.GetBeforeRef().GetSeq()
	var out []*nervv1.BoardMessage
	for _, m := range s.dmMessages {
		seq := m.GetRef().GetSeq()
		if afterSeq > 0 && seq <= afterSeq {
			continue
		}
		if beforeSeq > 0 && seq >= beforeSeq {
			continue
		}
		out = append(out, m)
	}
	return &nervv1.ReadDirectMessagesResponse{
		Messages:       out,
		AppliedThrough: []*nervv1.EventRef{{Seq: 40}},
	}, nil
}

type stubMetaSwarmCtl struct {
	projectID string
	members   []*nervv1.Agent
}

func (c *stubMetaSwarmCtl) ListNodes(context.Context, *nervv1.Principal) ([]SwarmNodeInfo, error) {
	return nil, nil
}
func (c *stubMetaSwarmCtl) ListMembers(context.Context, *nervv1.Principal, string) ([]*nervv1.Agent, error) {
	return c.members, nil
}
func (c *stubMetaSwarmCtl) StartWorker(context.Context, SwarmWorkerStartRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	return nil, nil, nil
}
func (c *stubMetaSwarmCtl) ControlWorker(context.Context, SwarmWorkerControlRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	return nil, nil, nil
}
func (c *stubMetaSwarmCtl) GetSwarmProjectID(context.Context, *nervv1.Principal, string) string {
	return c.projectID
}

// TestMCPBoardReadDirectMessagesAndAuthIsolation 验证 board_read(selector="dm.*")：
// 1. 合法当事人可用规范 dm.v2.<hex>_<hex>、人类可读 dm.v2.<a>.<b> 及 dm.<peer> 读取私信；
// 2. 非当事人读取私信频道必须返回 AUTH_DENIED；
// 3. 私信读游标与公开看板游标完全隔离，seqs 回查不移动游标。
func TestMCPBoardReadDirectMessagesAndAuthIsolation(t *testing.T) {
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

	sk := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-dm",
		HomeEpoch:   1,
	}
	canonDM, err := spi.FormatDMChannel("agent_a", "owner_alice")
	if err != nil {
		t.Fatalf("FormatDMChannel 失败: %v", err)
	}
	collab := &stubDMCollab{
		boardMessages: []*nervv1.BoardMessage{
			{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 34}, Body: "public-34"},
		},
		dmMessages: []*nervv1.BoardMessage{
			{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 35}, Channel: canonDM, From: "owner_alice", Body: "secret-35"},
			{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 39}, Channel: canonDM, From: "agent_a", Body: "reply-39"},
		},
	}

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

	callRead := func(agentID, argsJSON string) rpcResponse {
		req := httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_read","arguments":`+argsJSON+`}}`,
		))
		req.Header.Set(HeaderAgentID, agentID)
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解码响应失败: %v body=%s", err, rec.Body.String())
		}
		return out
	}

	// 1. 合法当事人通过人类可读 dm.v2.<self>.<peer> + seqs 定点回查私信（不推进游标）
	respSeq := callRead("agent_a", `{"scope_ref":"board://hub-alice/sw-dm/1","selector":"dm.v2.agent_a.owner_alice","seqs":[35]}`)
	if respSeq.Error != nil {
		t.Fatalf("合法当事人回读私信失败: %+v", respSeq.Error)
	}
	rawSeq, _ := json.Marshal(respSeq.Result)
	if !strings.Contains(string(rawSeq), "secret-35") || strings.Contains(string(rawSeq), "reply-39") || !strings.Contains(string(rawSeq), `"cursor_advanced":false`) {
		t.Fatalf("seqs=[35] 应精准返回 #35 且不推进游标，实际: %s", rawSeq)
	}

	// 2. 合法当事人通过规范 dm.v2.<hex>_<hex> 增量读未读私信并推进独立私信游标（不影响公开看板游标）
	respUnread := callRead("agent_a", `{"scope_ref":"board://hub-alice/sw-dm/1","selector":"`+canonDM+`"}`)
	if respUnread.Error != nil {
		t.Fatalf("增量读取私信失败: %+v", respUnread.Error)
	}
	rawUnread, _ := json.Marshal(respUnread.Result)
	if !strings.Contains(string(rawUnread), "secret-35") || !strings.Contains(string(rawUnread), "reply-39") || !strings.Contains(string(rawUnread), `"cursor_advanced":true`) {
		t.Fatalf("首次增量读取私信应返回 35/39 并推进游标，实际: %s", rawUnread)
	}
	if collab.lastDMReq.GetPeer() != "owner_alice" || collab.lastDMReq.GetSwarmId() != "sw-dm" {
		t.Fatalf("ReadDirectMessages 参数异常: %+v", collab.lastDMReq)
	}

	// 再次读取同一私信频道应无新消息，但公开看板（#34）游标未被私信游标（39）污染！
	respAgain := callRead("agent_a", `{"scope_ref":"board://hub-alice/sw-dm/1","selector":"dm.owner_alice"}`)
	if respAgain.Error != nil {
		t.Fatalf("二次增量读取私信失败: %+v", respAgain.Error)
	}
	rawAgain, _ := json.Marshal(respAgain.Result)
	if strings.Contains(string(rawAgain), "secret-35") || strings.Contains(string(rawAgain), "reply-39") {
		t.Fatalf("游标已推进至 39，二次增量读取不应重复返回旧私信: %s", rawAgain)
	}

	respPublic := callRead("agent_a", `{"scope_ref":"board://hub-alice/sw-dm/1"}`)
	if respPublic.Error != nil {
		t.Fatalf("读取公开看板失败: %+v", respPublic.Error)
	}
	rawPublic, _ := json.Marshal(respPublic.Result)
	if !strings.Contains(string(rawPublic), "public-34") {
		t.Fatalf("私信读游标推进绝不能跳过公开看板 #34，实际: %s", rawPublic)
	}

	// 3. 非当事人（agent_b）越权读取他人私信必须返回 AUTH_DENIED
	for _, sel := range []string{canonDM, "dm.v2.agent_a.owner_alice"} {
		respDenied := callRead("agent_b", `{"scope_ref":"board://hub-alice/sw-dm/1","selector":"`+sel+`"}`)
		if respDenied.Error == nil {
			t.Fatalf("非当事人读取私信 %q 必须被拒绝", sel)
		}
		errData, _ := json.Marshal(respDenied.Error.Data)
		if !strings.Contains(string(errData), nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String()) {
			t.Fatalf("非当事人读取私信 %q 应返回 AUTH_DENIED，实际: %+v", sel, respDenied.Error)
		}
	}
}

// TestMCPBoardReadDecoupledReadCursorAndRespawnReset 验证：
// 1. 回合中入箱新消息（stage='offered'）不推进 read_cursor_seq，board_read({}) 不跳过未读；
// 2. ResetReadCursor（重生换代）后 board_read({}) 能重新读到历史消息而非恒返 null；
// 3. 子代理读取绝不推进父会话 read_cursor_seq。
func TestMCPBoardReadDecoupledReadCursorAndRespawnReset(t *testing.T) {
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

	sk := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-cur",
		HomeEpoch:   1,
	}
	scopeRef := "board://hub-alice/sw-cur/1"
	collab := &stubDMCollab{
		boardMessages: []*nervv1.BoardMessage{
			{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 5}, Body: "msg-5"},
			{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 6}, Body: "human-pwd-6"},
		},
	}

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

	// 先将读游标推进到 5，模拟已读 #5，此时 #6 尚未被模型读取。
	if err := runner.AdvanceReadCursor(ctx, "ag-cur", scopeRef, 5, false); err != nil {
		t.Fatalf("AdvanceReadCursor 失败: %v", err)
	}

	callRead := func(isSubagent bool) string {
		req := httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_read","arguments":{"scope_ref":"`+scopeRef+`"}}}`,
		))
		req.Header.Set(HeaderAgentID, "ag-cur")
		if isSubagent {
			req.Header.Set(HeaderSubagent, "true")
		}
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	// 子代理读：看到 #6 但绝不推进父游标。
	subBody := callRead(true)
	if !strings.Contains(subBody, "human-pwd-6") || !strings.Contains(subBody, `"cursor_advanced":false`) {
		t.Fatalf("子代理读取应返回 #6 且不推进游标，实际: %s", subBody)
	}
	if cur, _ := runner.ReadCursorSeq(ctx, "ag-cur", scopeRef); cur != 5 {
		t.Fatalf("子代理读取后父读游标必须仍为 5，实际 %d", cur)
	}

	// 父会话读：看到 #6 并将 read_cursor_seq 推进至 6。
	parentBody := callRead(false)
	if !strings.Contains(parentBody, "human-pwd-6") || !strings.Contains(parentBody, `"cursor_advanced":true`) {
		t.Fatalf("父会话读取应返回 #6 并推进读游标，实际: %s", parentBody)
	}
	if cur, _ := runner.ReadCursorSeq(ctx, "ag-cur", scopeRef); cur != 6 {
		t.Fatalf("父会话读取后 read_cursor_seq 应为 6，实际 %d", cur)
	}

	// 模拟重生归零读游标：再次无参调用 board_read({}) 应可读回 #5/#6，不再恒返 null。
	if err := runner.ResetReadCursor(ctx, "ag-cur", scopeRef); err != nil {
		t.Fatalf("ResetReadCursor 失败: %v", err)
	}
	respawnBody := callRead(false)
	if !strings.Contains(respawnBody, "msg-5") || !strings.Contains(respawnBody, "human-pwd-6") {
		t.Fatalf("重生归零读游标后 board_read({}) 应返回历史消息而非 null，实际: %s", respawnBody)
	}
}

// TestMCPBoardPostShortParentRefSubpathRoomCloseAndCatalog 验证：
// 1. catalog.go board_post.parents 写清 4 段 URI 格式与 #<seq>；
// 2. board_post 支持 #<seq> 短引用按当前 scopeRef 展开并补齐 SubjectSubpath="board.post"；
// 3. room_ctl("close") 提交 ControlRoomRequest(CLOSE) 而非 RoomArchivedEvent。
func TestMCPBoardPostShortParentRefSubpathRoomCloseAndCatalog(t *testing.T) {
	// 1. 校验 catalog 描述
	var parentsDesc string
	for _, tool := range ToolsForEndpoint(PathWorker) {
		if tool.Name == "board_post" {
			for _, prop := range tool.Properties {
				if prop.Name == "parents" {
					parentsDesc = prop.Description
				}
			}
		}
	}
	if !strings.Contains(parentsDesc, "board://<authority>/<swarm_id>/<epoch>/<seq>") || !strings.Contains(parentsDesc, "#<seq>") {
		t.Fatalf("catalog board_post.parents 描述必须写明 4 段 URI 格式与 #<seq>，实际: %q", parentsDesc)
	}

	// 2. 校验 board_post("#3") 展开 + SubjectSubpath="board.post"
	sk := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-p",
		HomeEpoch:   1,
	}
	parentURI := "board://hub-alice/sw-p/1/3"
	parentDigest := sha256.Sum256([]byte("parent-3"))
	resolver := &stubRefResolver{
		entries: map[string]*nervv1.ResolveRefResponse{
			parentURI: {
				Uri: parentURI,
				Message: &nervv1.BoardMessage{
					Ref:  &nervv1.EventRef{StreamKey: sk, Seq: 3, EventDigest: parentDigest[:]},
					Body: "parent",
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

	reqPost := httptest.NewRequest(http.MethodPost, PathWorker, strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"board_post","arguments":{"scope_ref":"board://hub-alice/sw-p/1","body":"reply","parents":["#3"]}}}`,
	))
	reqPost.Header.Set(HeaderAgentID, "w-1")
	recPost := httptest.NewRecorder()
	pool.ServeHTTP(recPost, reqPost)
	var outPost rpcResponse
	if err := json.Unmarshal(recPost.Body.Bytes(), &outPost); err != nil || outPost.Error != nil {
		t.Fatalf("board_post(#3) 失败: err=%v resp=%+v", err, outPost)
	}
	var envPost nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[0].GetRawEnvelopeBytes(), &envPost); err != nil {
		t.Fatalf("解码 board_post 信封失败: %v", err)
	}
	if envPost.GetSubjectSubpath() != "board.post" {
		t.Fatalf("board_post 必须补齐 SubjectSubpath=\"board.post\"，实际 %q", envPost.GetSubjectSubpath())
	}
	if len(envPost.GetParents()) != 1 || envPost.GetParents()[0].GetSeq() != 3 || !bytes.Equal(envPost.GetParents()[0].GetEventDigest(), parentDigest[:]) {
		t.Fatalf("短引用 #3 未展开解析为规范 EventRef: %+v", envPost.GetParents())
	}

	// 3. 校验 room_ctl("close") 走 ControlRoomRequest(ROOM_CONTROL_ACTION_CLOSE)
	reqClose := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"close","room_id":"room://hub-alice/rm-1/1"}}}`,
	))
	reqClose.Header.Set(HeaderAgentID, "coord-1")
	recClose := httptest.NewRecorder()
	pool.ServeHTTP(recClose, reqClose)
	var outClose rpcResponse
	if err := json.Unmarshal(recClose.Body.Bytes(), &outClose); err != nil || outClose.Error != nil {
		t.Fatalf("room_ctl(close) 失败: err=%v resp=%+v", err, outClose)
	}
	var envClose nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[1].GetRawEnvelopeBytes(), &envClose); err != nil {
		t.Fatalf("解码 room_ctl(close) 信封失败: %v", err)
	}
	if envClose.GetPayloadType() != "nerv.v1.ControlRoomRequest" {
		t.Fatalf("room_ctl(close) 必须提交 ControlRoomRequest 走主持人鉴权，实际 %q", envClose.GetPayloadType())
	}
	var ctl nervv1.ControlRoomRequest
	if err := proto.Unmarshal(envClose.GetPayload(), &ctl); err != nil {
		t.Fatalf("解码 ControlRoomRequest 失败: %v", err)
	}
	if ctl.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE || ctl.GetRoomScopeRef() != "room://hub-alice/rm-1/1" {
		t.Fatalf("ControlRoomRequest(CLOSE) 载荷不符: %+v", &ctl)
	}
}

// TestMCPSwarmCtlStatusMetadataFields 验证 swarm_ctl(status/list) 返回完整元信息：
// project_id、swarm_id、effort、work_dir、permission_mode。
func TestMCPSwarmCtlStatusMetadataFields(t *testing.T) {
	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}
	pool.SetSwarmController(&stubMetaSwarmCtl{
		projectID: "proj_liman",
		members: []*nervv1.Agent{
			{
				AgentId: "agent_c1",
				Name:    "coord",
				SwarmId: "swarm_meta",
				NodeId:  "node-1",
				Role:    "coordinator",
				Harness: "codex",
				Model:   "gpt-5.4",
				DisplayMeta: &nervv1.AgentDisplayMeta{
					Tokens: map[string]string{
						"effort":          "xhigh",
						"work_dir":        "/home/dev/liman",
						"permission_mode": nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE.String(),
					},
				},
			},
		},
	})

	req := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"swarm_ctl","arguments":{"action":"status"}}}`,
	))
	req.Header.Set(HeaderAgentID, "agent_c1")
	rec := httptest.NewRecorder()
	pool.ServeHTTP(rec, req)

	var out struct {
		Result struct {
			StructuredContent struct {
				SwarmID   string           `json:"swarm_id"`
				ProjectID string           `json:"project_id"`
				Members   []map[string]any `json:"members"`
			} `json:"structuredContent"`
		} `json:"result"`
		Error *rpcError `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Error != nil {
		t.Fatalf("swarm_ctl(status) 失败: err=%v rpcErr=%+v body=%s", err, out.Error, rec.Body.String())
	}
	sc := out.Result.StructuredContent
	if sc.ProjectID != "proj_liman" || len(sc.Members) != 1 {
		t.Fatalf("顶层 project_id 或成员数不符: %+v", sc)
	}
	m := sc.Members[0]
	if m["swarm_id"] != "swarm_meta" ||
		m["project_id"] != "proj_liman" ||
		m["effort"] != "xhigh" ||
		m["work_dir"] != "/home/dev/liman" ||
		m["permission_mode"] != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE.String() {
		t.Fatalf("swarm_ctl(status) 成员元信息缺失或不符: %+v", m)
	}
}
