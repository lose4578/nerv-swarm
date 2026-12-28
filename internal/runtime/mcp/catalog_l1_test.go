package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi/skills"
	"google.golang.org/protobuf/proto"
)

type stubFullSwarmCtl struct {
	projectID    string
	members      []*nervv1.Agent
	cards        []PendingCardBrief
	rooms        []*nervv1.RoomSummary
	lastStartReq SwarmWorkerStartRequest
}

func (c *stubFullSwarmCtl) ListNodes(context.Context, *nervv1.Principal) ([]SwarmNodeInfo, error) {
	return nil, nil
}
func (c *stubFullSwarmCtl) ListMembers(context.Context, *nervv1.Principal, string) ([]*nervv1.Agent, error) {
	return c.members, nil
}
func (c *stubFullSwarmCtl) StartWorker(_ context.Context, req SwarmWorkerStartRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	c.lastStartReq = req
	return &nervv1.Agent{
		AgentId: "agent_new_1",
		Name:    req.Name,
		Role:    req.Role,
		NodeId:  req.NodeID,
	}, &nervv1.OpResult{Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED}, nil
}
func (c *stubFullSwarmCtl) ControlWorker(context.Context, SwarmWorkerControlRequest) (*nervv1.Agent, *nervv1.OpResult, error) {
	return nil, nil, nil
}
func (c *stubFullSwarmCtl) GetSwarmProjectID(context.Context, *nervv1.Principal, string) string {
	return c.projectID
}
func (c *stubFullSwarmCtl) ListOpenCardsForSwarm(context.Context, *nervv1.Principal, string) ([]PendingCardBrief, error) {
	return c.cards, nil
}
func (c *stubFullSwarmCtl) ListRooms(context.Context, *nervv1.Principal, string) ([]*nervv1.RoomSummary, error) {
	return c.rooms, nil
}
func (c *stubFullSwarmCtl) ResolveExternalCaller(_ context.Context, agentID string) (*nervv1.Principal, string, bool) {
	for _, m := range c.members {
		if m.GetAgentId() == agentID {
			return &nervv1.Principal{
				Issuer:    "hub-alice",
				SubjectId: m.GetAgentId(),
				Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
				OwnerId:   m.GetOwnerId(),
				NodeId:    m.GetNodeId(),
			}, m.GetSwarmId(), true
		}
	}
	return nil, "", false
}

type stubL1Collab struct {
	stubDMCollab
	appliedSeq      uint64
	lastReadReq     *nervv1.ReadMessagesRequest
	lastSearchReq   *nervv1.SearchForumRequest
	lastReadScope   string
	lastSearchScope string
}

func (s *stubL1Collab) ReadMessages(_ context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	s.readCalls++
	s.lastReadReq = req
	s.lastReadScope = req.GetScopeRef()
	s.lastAfterSeq = req.GetAfterRef().GetSeq()

	var msgs []*nervv1.BoardMessage
	switch {
	case req.GetLatest():
		msgs = append([]*nervv1.BoardMessage(nil), s.boardMessages...)
		if lim := int(req.GetLimit()); lim > 0 && len(msgs) > lim {
			msgs = msgs[len(msgs)-lim:]
		}
	case len(req.GetSeqs()) > 0:
		set := make(map[uint64]bool, len(req.GetSeqs()))
		for _, seq := range req.GetSeqs() {
			set[seq] = true
		}
		for _, m := range s.boardMessages {
			if set[m.GetRef().GetSeq()] {
				msgs = append(msgs, m)
			}
		}
	default:
		for _, m := range s.boardMessages {
			if m.GetRef().GetSeq() > s.lastAfterSeq {
				msgs = append(msgs, m)
			}
		}
	}
	return &nervv1.ReadMessagesResponse{
		Messages:       msgs,
		AppliedThrough: []*nervv1.EventRef{{Seq: s.appliedSeq}},
	}, nil
}

func (s *stubL1Collab) SearchForum(_ context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	s.lastSearchReq = req
	s.lastSearchScope = req.GetScopeRef()
	return &nervv1.SearchForumResponse{Matches: []*nervv1.BoardMessage{{Title: "hit-1"}}}, nil
}

func (s *stubL1Collab) AppliedThrough(context.Context, *nervv1.StreamKey) (*nervv1.EventRef, error) {
	if s.appliedSeq == 0 {
		return nil, nil
	}
	return &nervv1.EventRef{Seq: s.appliedSeq}, nil
}

// TestCatalogSSOTAndL1Schemas 验证 catalog 彻底切源 pkg/spi/skills 且全部 L1 Schema 补全到位。
func TestCatalogSSOTAndL1Schemas(t *testing.T) {
	if BaselineRev != uint64(skills.BaselineRev) {
		t.Fatalf("BaselineRev 未同步 pkg/spi/skills: got=%d want=%d", BaselineRev, skills.BaselineRev)
	}
	if RoleCardMaxLines != skills.MaxRoleCardLines || RoleCardMaxBytes != skills.MaxRoleCardBytes || Turn0HeaderMaxBytes != skills.MaxTurn0HeaderBytes {
		t.Fatalf("角色卡上限未同步 pkg/spi/skills")
	}
	for _, role := range skills.RoleNames() {
		if BuiltInRoleCards()[role] != skills.RoleCard(role) {
			t.Fatalf("BuiltInRoleCards[%q] 与 pkg/spi/skills 不一致", role)
		}
	}
	if ExportSkillMarkdown() != skills.ExportCLISkillMarkdown() {
		t.Fatalf("ExportSkillMarkdown 未直接消费 pkg/spi/skills.ExportCLISkillMarkdown")
	}

	// 验证 lease_op 已统一迁至 operator（Wave 1 4 端点严格维持 7/8/10/13），全员新增极轻 nerv_skill。
	hasTool := func(ep, name string) (ToolSpec, bool) {
		for _, spec := range ToolsForEndpoint(ep) {
			if spec.Name == name {
				return spec, true
			}
		}
		return ToolSpec{}, false
	}
	if _, ok := hasTool(PathWorker, "lease_op"); ok {
		t.Fatal("worker 工具面应已移出 lease_op")
	}
	if _, ok := hasTool(PathGatekeeper, "lease_op"); ok {
		t.Fatal("gatekeeper 工具面应已移出 lease_op 以严格维持 7/8/10/13")
	}
	if _, ok := hasTool(PathOperator, "lease_op"); !ok {
		t.Fatal("operator 工具面必须保留 lease_op 实现")
	}
	if _, ok := hasTool(PathWorker, "nerv_skill"); !ok {
		t.Fatal("worker 工具面必须包含 nerv_skill")
	}
	if _, ok := hasTool(PathGatekeeper, "nerv_skill"); !ok {
		t.Fatal("gatekeeper 工具面必须包含 nerv_skill")
	}

	// 1. swarm_ctl: workspace、role 枚举与默认继承说明
	swSpec, _ := hasTool(PathGatekeeper, "swarm_ctl")
	findProp := func(ts ToolSpec, name string) (ToolProperty, bool) {
		for _, p := range ts.Properties {
			if p.Name == name {
				return p, true
			}
		}
		return ToolProperty{}, false
	}
	wsProp, ok := findProp(swSpec, "workspace")
	if !ok || strings.Join(wsProp.Enum, ",") != "inherit,worktree" {
		t.Fatalf("swarm_ctl.workspace 枚举异常: ok=%v prop=%+v", ok, wsProp)
	}
	roleProp, ok := findProp(swSpec, "role")
	if !ok || strings.Join(roleProp.Enum, ",") != "doc-gardener,envoy,monitor,verifier,worker" {
		t.Fatalf("swarm_ctl.role 枚举异常: ok=%v prop=%+v", ok, roleProp)
	}

	// 2. room_ctl: topic、list 动作、round 与 rounds 别名
	rmSpec, _ := hasTool(PathGatekeeper, "room_ctl")
	if _, ok := findProp(rmSpec, "topic"); !ok {
		t.Fatal("room_ctl 缺少 topic 属性")
	}
	if _, ok := findProp(rmSpec, "round"); !ok {
		t.Fatal("room_ctl 缺少 round 别名属性")
	}
	if _, ok := findProp(rmSpec, "rounds"); !ok {
		t.Fatal("room_ctl 缺少 rounds 属性")
	}
	rmAct, _ := findProp(rmSpec, "action")
	if !strings.Contains(strings.Join(rmAct.Enum, ","), "list") {
		t.Fatalf("room_ctl.action 缺少 list: %v", rmAct.Enum)
	}

	// 3. forum_*: scope 非必填
	for _, fn := range []string{"forum_browse", "forum_search", "forum_post"} {
		fs, ok := hasTool(PathGardener, fn)
		if !ok {
			t.Fatalf("gardener 缺少 %s", fn)
		}
		for _, req := range fs.Required {
			if req == "scope" {
				t.Fatalf("%s 的 scope 应改为可选默认当前项目，不应在 required 中", fn)
			}
		}
	}

	// 4. board_read: tail 参数 + DM 说明
	brSpec, _ := hasTool(PathWorker, "board_read")
	if _, ok := findProp(brSpec, "tail"); !ok {
		t.Fatal("board_read 缺少 tail 属性")
	}
	brSel, _ := findProp(brSpec, "selector")
	if !strings.Contains(brSel.Description, "dm.") {
		t.Fatalf("board_read.selector 未注明 dm.* 回读私信: %q", brSel.Description)
	}

	// 5. ref_get: 4 段 URI 示例与禁 #seq fragment
	rgSpec, _ := hasTool(PathWorker, "ref_get")
	rgURI, _ := findProp(rgSpec, "uri")
	if !strings.Contains(rgURI.Description, "board://<authority>/<swarm_id>/<epoch>/<seq>") || !strings.Contains(rgURI.Description, "#seq") {
		t.Fatalf("ref_get.uri 缺少 4 段示例或禁 #seq 提示: %q", rgURI.Description)
	}

	// 6. swarm_park: watches 对象子字段 schema（scope_ref/selector/mentions_only）与 45s quiet 提示
	rawWorker, err := CanonicalToolsListJSON(PathWorker)
	if err != nil {
		t.Fatalf("CanonicalToolsListJSON 失败: %v", err)
	}
	if !strings.Contains(string(rawWorker), `"scope_ref"`) || !strings.Contains(string(rawWorker), `"mentions_only"`) || !strings.Contains(string(rawWorker), `quiet`) {
		t.Fatalf("swarm_park watches 子字段 schema 或 quiet 提示缺失: %s", string(rawWorker))
	}
}

// TestNervSkillToolExecution 验证 nerv_skill 列出 L4 子 Skill、拉取单份 L4/L2 正文与未知名称报错。
func TestNervSkillToolExecution(t *testing.T) {
	pool, err := NewPool(PoolConfig{AuthorityID: "hub-alice", NodeID: "node-1"})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}
	call := func(ep, argsJSON string) rpcResponse {
		req := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nerv_skill","arguments":`+argsJSON+`}}`,
		))
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解析响应失败: %v body=%s", err, rec.Body.String())
		}
		return out
	}

	// 1. 空 name 列出全部 5 个 L4 子 Skill
	listResp := call(PathWorker, `{}`)
	if listResp.Error != nil {
		t.Fatalf("nerv_skill({}) 失败: %+v", listResp.Error)
	}
	rawList, _ := json.Marshal(listResp.Result)
	for _, sub := range skills.AllSubSkills() {
		if !strings.Contains(string(rawList), sub.Name) {
			t.Fatalf("nerv_skill({}) 目录缺失 %s: %s", sub.Name, rawList)
		}
	}

	// 2. 指定名称拉取 L4 子 Skill 与 L2 nerv-swarm 正文
	roomsResp := call(PathGatekeeper, `{"name":"nerv-rooms"}`)
	if roomsResp.Error != nil {
		t.Fatalf("nerv_skill(nerv-rooms) 失败: %+v", roomsResp.Error)
	}
	rawRooms, _ := json.Marshal(roomsResp.Result)
	if !strings.Contains(string(rawRooms), "blind_round") {
		t.Fatalf("nerv-rooms 正文异常: %s", rawRooms)
	}

	l2Resp := call(PathGatekeeper, `{"name":"nerv-swarm"}`)
	if l2Resp.Error != nil {
		t.Fatalf("nerv_skill(nerv-swarm) 失败: %+v", l2Resp.Error)
	}
	rawL2, _ := json.Marshal(l2Resp.Result)
	if !strings.Contains(string(rawL2), "Coordinator") {
		t.Fatalf("nerv-swarm 正文异常: %s", rawL2)
	}

	// 3. 未知名称明确报错
	if badResp := call(PathWorker, `{"name":"not-exist-skill"}`); badResp.Error == nil {
		t.Fatal("未知 Skill 名必须报错")
	}
}

// TestL1FrictionFixesEndToEnd 覆盖 #47 审计的 7 大运行时行为改进。
func TestL1FrictionFixesEndToEnd(t *testing.T) {
	sk := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-l1",
		HomeEpoch:   1,
	}
	collab := &stubL1Collab{
		appliedSeq: 42,
		stubDMCollab: stubDMCollab{
			boardMessages: []*nervv1.BoardMessage{
				{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 10}, Body: "m10"},
				{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 20}, Body: "m20"},
				{Ref: &nervv1.EventRef{StreamKey: sk, Seq: 42}, Body: "m42"},
			},
		},
	}
	ctl := &stubFullSwarmCtl{
		projectID: "proj_alpha",
		members: []*nervv1.Agent{
			{
				AgentId:      "agent_coord_1",
				Name:         "coord",
				SwarmId:      "sw-l1",
				OwnerId:      "owner_alice",
				NodeId:       "node-1",
				Role:         "coordinator",
				RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
				DisplayMeta:  &nervv1.AgentDisplayMeta{Tokens: map[string]string{"external_host": "true", "workspace_mode": "inherit"}},
			},
			{
				AgentId:       "agent_w1",
				Name:          "coder-a",
				SwarmId:       "sw-l1",
				OwnerId:       "owner_alice",
				NodeId:        "node-1",
				InstanceId:    "inst-w1",
				Role:          "worker",
				RuntimeState:  nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
				BlockedReason: "permission",
				DisplayMeta: &nervv1.AgentDisplayMeta{Tokens: map[string]string{
					"workspace_mode":  "worktree",
					"worktree_path":   "/tmp/wt/coder-a",
					"worktree_branch": "nerv/sw-l1/coder-a-1234",
				}},
			},
			{
				AgentId:      "agent_v1",
				Name:         "reviewer-b",
				SwarmId:      "sw-l1",
				OwnerId:      "owner_alice",
				NodeId:       "node-1",
				Role:         "verifier",
				RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
			},
		},
		cards: []PendingCardBrief{
			{CardID: "card_perm_1", Kind: "BLOCKED_KIND_PERMISSION", AgentID: "agent_w1", InstanceID: "inst-w1", Summary: "允许运行 go test"},
		},
		rooms: []*nervv1.RoomSummary{
			{
				RoomScopeRef: "room://hub-alice/rm-existing/1",
				ProjectId:    "proj_alpha",
				Config: &nervv1.ScopeConfig{
					ScopeId: "rm-existing",
					Topic:   "架构复盘",
					Rhythm:  nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
				},
			},
		},
	}

	pool, err := NewPool(PoolConfig{
		AuthorityID: "hub-alice",
		NodeID:      "node-1",
		Collab:      collab,
	})
	if err != nil {
		t.Fatalf("NewPool 失败: %v", err)
	}
	pool.SetSwarmController(ctl)

	call := func(ep, agentID, tool, argsJSON string) rpcResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, ep, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+tool+`","arguments":`+argsJSON+`}}`,
		))
		req.Header.Set(HeaderAgentID, agentID)
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("解析响应失败: %v body=%s", err, rec.Body.String())
		}
		return out
	}

	// 1. swarm_ctl(status) 紧凑摘要含 pending_card、worktree 与 head=42
	stResp := call(PathGatekeeper, "agent_coord_1", "swarm_ctl", `{"action":"status"}`)
	if stResp.Error != nil {
		t.Fatalf("swarm_ctl(status) 失败: %+v", stResp.Error)
	}
	rawSt, _ := json.Marshal(stResp.Result)
	for _, want := range []string{`"head":42`, `"forum_scope":"project.proj_alpha"`, `"pending_card":"card_perm_1"`, `"worktree_branch":"nerv/sw-l1/coder-a-1234"`, `blocked(pending_card=card_perm_1)`} {
		if !strings.Contains(string(rawSt), want) {
			t.Fatalf("swarm_ctl(status) 缺失 %s: %s", want, rawSt)
		}
	}

	// 2. swarm_ctl(add) 透传 workspace="worktree" 与非法 workspace 拒绝
	addResp := call(PathGatekeeper, "agent_coord_1", "swarm_ctl", `{"action":"add","name":"w2","role":"verifier","workspace":"worktree","brief":"核验"}`)
	if addResp.Error != nil {
		t.Fatalf("swarm_ctl(add, workspace=worktree) 失败: %+v", addResp.Error)
	}
	if ctl.lastStartReq.Workspace != "worktree" || ctl.lastStartReq.Role != "verifier" || ctl.lastStartReq.SwarmID != "sw-l1" {
		t.Fatalf("swarm_ctl(add) 透传参数不符: %+v", ctl.lastStartReq)
	}
	if badWS := call(PathGatekeeper, "agent_coord_1", "swarm_ctl", `{"action":"add","name":"w3","workspace":"invalid"}`); badWS.Error == nil {
		t.Fatal("非法 workspace 必须被拒绝")
	}

	// 3. forum_browse / forum_search / forum_post 省略 scope 自动默认当前 Swarm 的 project.proj_alpha
	if r := call(PathGatekeeper, "agent_coord_1", "forum_browse", `{}`); r.Error != nil {
		t.Fatalf("forum_browse({}) 失败: %+v", r.Error)
	}
	if collab.lastReadScope != "forum://hub-alice/project.proj_alpha/1" {
		t.Fatalf("forum_browse 默认作用域不符: got=%q", collab.lastReadScope)
	}
	if r := call(PathGatekeeper, "agent_coord_1", "forum_search", `{"query":"RFC"}`); r.Error != nil {
		t.Fatalf("forum_search(省略scope) 失败: %+v", r.Error)
	}
	if collab.lastSearchScope != "forum://hub-alice/project.proj_alpha/1" {
		t.Fatalf("forum_search 默认作用域不符: got=%q", collab.lastSearchScope)
	}
	beforeSub := len(collab.submitted)
	if r := call(PathGatekeeper, "agent_coord_1", "forum_post", `{"title":"决议","body":"内容"}`); r.Error != nil {
		t.Fatalf("forum_post(省略scope) 失败: %+v", r.Error)
	}
	var envForum nervv1.CanonicalEnvelope
	_ = proto.Unmarshal(collab.submitted[beforeSub].GetRawEnvelopeBytes(), &envForum)
	if envForum.GetTargetStream().GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT || envForum.GetTargetStream().GetScopeId() != "proj_alpha" {
		t.Fatalf("forum_post 默认目标流不符: %+v", envForum.GetTargetStream())
	}

	// 4. board_post 禁止 worker 传 scope_ref="forum://..."
	wForum := call(PathWorker, "agent_w1", "board_post", `{"scope_ref":"forum://hub-alice/project.proj_alpha/1","body":"bypass"}`)
	if wForum.Error == nil || !strings.Contains(wForum.Error.Message, "forum_post") {
		t.Fatalf("worker 传 forum:// 给 board_post 必须报错并提示 forum_post: %+v", wForum)
	}
	gForum := call(PathGatekeeper, "agent_coord_1", "board_post", `{"scope_ref":"forum://hub-alice/project.proj_alpha/1","body":"bypass"}`)
	if gForum.Error == nil {
		t.Fatalf("gatekeeper 传 forum:// 给 board_post 也必须报错转向 forum_post")
	}

	// 5. board_read(tail=2) 拉取最近 2 条且附带 head=42；同时传 seqs 与 tail 报错
	tailResp := call(PathWorker, "agent_w1", "board_read", `{"scope_ref":"board://hub-alice/sw-l1/1","tail":2}`)
	if tailResp.Error != nil {
		t.Fatalf("board_read(tail=2) 失败: %+v", tailResp.Error)
	}
	rawTail, _ := json.Marshal(tailResp.Result)
	if strings.Contains(string(rawTail), "m10") || !strings.Contains(string(rawTail), "m20") || !strings.Contains(string(rawTail), "m42") || !strings.Contains(string(rawTail), `"head":42`) {
		t.Fatalf("board_read(tail=2) 返回不符: %s", rawTail)
	}
	if conflict := call(PathWorker, "agent_w1", "board_read", `{"seqs":[10],"tail":2}`); conflict.Error == nil {
		t.Fatal("board_read 同时指定 seqs 与 tail 必须报错")
	}

	// 6. room_ctl: list + topic + name->agent_id 解析 + blind_round 自动开第 1 轮 + round 别名 + promote_to_forum 默认项目论坛
	listRoomsResp := call(PathGatekeeper, "agent_coord_1", "room_ctl", `{"action":"list"}`)
	if listRoomsResp.Error != nil {
		t.Fatalf("room_ctl(list) 失败: %+v", listRoomsResp.Error)
	}
	rawRoomsList, _ := json.Marshal(listRoomsResp.Result)
	if !strings.Contains(string(rawRoomsList), "rm-existing") || !strings.Contains(string(rawRoomsList), "架构复盘") {
		t.Fatalf("room_ctl(list) 内容不符: %s", rawRoomsList)
	}

	beforeBlind := len(collab.submitted)
	blindResp := call(PathGatekeeper, "agent_coord_1", "room_ctl", `{
		"action":"create",
		"room_id":"rm-blind-1",
		"kind":"blind_round",
		"topic":"安全方案盲评",
		"participants":["coder-a","reviewer-b"]
	}`)
	if blindResp.Error != nil {
		t.Fatalf("room_ctl(create, blind_round) 失败: %+v", blindResp.Error)
	}
	// 应连续提交 2 条：RoomCreatedEvent + 自动开启第 1 轮 RoomRoundOpenedEvent！
	if len(collab.submitted) != beforeBlind+2 {
		t.Fatalf("blind_round 创建应自动提交建房+开第1轮共 2 条事件，实际 %d", len(collab.submitted)-beforeBlind)
	}
	var envCreate, envOpen nervv1.CanonicalEnvelope
	_ = proto.Unmarshal(collab.submitted[beforeBlind].GetRawEnvelopeBytes(), &envCreate)
	_ = proto.Unmarshal(collab.submitted[beforeBlind+1].GetRawEnvelopeBytes(), &envOpen)

	var rc nervv1.RoomCreatedEvent
	_ = proto.Unmarshal(envCreate.GetPayload(), &rc)
	if rc.GetConfig().GetTopic() != "安全方案盲评" || rc.GetProjectId() != "proj_alpha" {
		t.Fatalf("RoomCreatedEvent topic/project_id 不符: topic=%q project=%q", rc.GetConfig().GetTopic(), rc.GetProjectId())
	}
	// coder-a -> agent_w1, reviewer-b -> agent_v1, 创建者自动补为 MODERATOR(agent_coord_1)
	if len(rc.GetConfig().GetParticipants()) != 3 ||
		rc.GetConfig().GetParticipants()[0].GetParticipantId() != "agent_w1" ||
		rc.GetConfig().GetParticipants()[1].GetParticipantId() != "agent_v1" ||
		rc.GetConfig().GetParticipants()[2].GetParticipantId() != "agent_coord_1" ||
		rc.GetConfig().GetParticipants()[2].GetRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
		t.Fatalf("create 成员名解析或创建者自动 MODERATOR 不符: %+v", rc.GetConfig().GetParticipants())
	}

	var ro nervv1.RoomRoundOpenedEvent
	_ = proto.Unmarshal(envOpen.GetPayload(), &ro)
	if ro.GetSpec().GetRound() != 1 || len(ro.GetSpec().GetVoters()) != 2 ||
		ro.GetSpec().GetVoters()[0] != "agent_w1" || ro.GetSpec().GetVoters()[1] != "agent_v1" {
		t.Fatalf("blind_round 自动开第 1 轮 voters 不符: %+v", ro.GetSpec())
	}

	// round 别名（代替 rounds）用于 reveal_round，应走 ControlRoomRequest(REVEAL_ROUND, round=1)
	beforeRev := len(collab.submitted)
	if r := call(PathGatekeeper, "agent_coord_1", "room_ctl", `{"action":"reveal_round","room_id":"rm-blind-1","round":1}`); r.Error != nil {
		t.Fatalf("room_ctl(reveal_round, round=1) 失败: %+v", r.Error)
	}
	var envRev nervv1.CanonicalEnvelope
	_ = proto.Unmarshal(collab.submitted[beforeRev].GetRawEnvelopeBytes(), &envRev)
	var ctlRev nervv1.ControlRoomRequest
	_ = proto.Unmarshal(envRev.GetPayload(), &ctlRev)
	if ctlRev.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND || ctlRev.GetRound() != 1 {
		t.Fatalf("reveal_round round 别名载荷不符: %+v", &ctlRev)
	}

	// invite 成员名解析
	beforeInv := len(collab.submitted)
	if r := call(PathGatekeeper, "agent_coord_1", "room_ctl", `{"action":"invite","room_id":"rm-blind-1","participants":["coder-a"]}`); r.Error != nil {
		t.Fatalf("room_ctl(invite, name) 失败: %+v", r.Error)
	}
	var envInv nervv1.CanonicalEnvelope
	_ = proto.Unmarshal(collab.submitted[beforeInv].GetRawEnvelopeBytes(), &envInv)
	var ctlInv nervv1.ControlRoomRequest
	_ = proto.Unmarshal(envInv.GetPayload(), &ctlInv)
	if len(ctlInv.GetParticipants()) != 1 || ctlInv.GetParticipants()[0].GetParticipantId() != "agent_w1" {
		t.Fatalf("invite 未将 coder-a 解析为 agent_w1: %+v", ctlInv.GetParticipants())
	}

	// promote_to_forum 省略 target_forum 默认当前项目论坛 project.proj_alpha
	beforeProm := len(collab.submitted)
	if r := call(PathGatekeeper, "agent_coord_1", "room_ctl", `{"action":"promote_to_forum","room_id":"rm-blind-1","summary_body":"# 盲评结论\n一致通过"}`); r.Error != nil {
		t.Fatalf("room_ctl(promote_to_forum 省略 target_forum) 失败: %+v", r.Error)
	}
	var envProm nervv1.CanonicalEnvelope
	_ = proto.Unmarshal(collab.submitted[beforeProm].GetRawEnvelopeBytes(), &envProm)
	var ctlProm nervv1.ControlRoomRequest
	_ = proto.Unmarshal(envProm.GetPayload(), &ctlProm)
	if ctlProm.GetTargetScopeRef() != "forum://hub-alice/project.proj_alpha/1" {
		t.Fatalf("promote_to_forum 省略 target_forum 应默认 project.proj_alpha，实际 %q", ctlProm.GetTargetScopeRef())
	}
}
