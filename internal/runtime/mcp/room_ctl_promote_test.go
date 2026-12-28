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
	"google.golang.org/protobuf/proto"
)

func TestRoomCtlPromoteToForumSubmitsControlRoomRequest(t *testing.T) {
	roomSK := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     "rm-grad-1",
		HomeEpoch:   1,
	}
	uri2 := "room://hub-alice/rm-grad-1/1/2"
	uri3 := "room://hub-alice/rm-grad-1/1/3"
	d2 := sha256.Sum256([]byte("room-msg-2"))
	d3 := sha256.Sum256([]byte("room-msg-3"))

	resolver := &stubRefResolver{
		entries: map[string]*nervv1.ResolveRefResponse{
			uri2: {
				Uri: uri2,
				Message: &nervv1.BoardMessage{
					Ref:  &nervv1.EventRef{StreamKey: roomSK, Seq: 2, EventDigest: d2[:]},
					Body: "方案 A",
				},
			},
			uri3: {
				Uri: uri3,
				Message: &nervv1.BoardMessage{
					Ref:  &nervv1.EventRef{StreamKey: roomSK, Seq: 3, EventDigest: d3[:]},
					Body: "方案 B",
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

	callGatekeeper := func(argsJSON string) *nervv1.CanonicalEnvelope {
		t.Helper()
		before := len(collab.submitted)
		req := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(
			`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"room_ctl","arguments":`+argsJSON+`}}`,
		))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderAgentID, "coord-1")
		rec := httptest.NewRecorder()
		pool.ServeHTTP(rec, req)
		var out rpcResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Error != nil {
			t.Fatalf("room_ctl(promote_to_forum) 调用失败: err=%v resp=%+v", err, out)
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

	// 1. 显式传入 summary_title 与混合规范/相对 included_refs（room://.../2 与 #3）。
	env1 := callGatekeeper(`{
		"action":"promote_to_forum",
		"room_id":"room://hub-alice/rm-grad-1/1",
		"target_forum":"project.proj_demo",
		"summary_title":"架构评审决议",
		"summary_body":"达成一致结论",
		"included_refs":["room://hub-alice/rm-grad-1/1/2","#3"]
	}`)
	if env1.GetPayloadType() != "nerv.v1.ControlRoomRequest" {
		t.Fatalf("promote_to_forum 必须提交 ControlRoomRequest 走跨流定序器，实际 %q", env1.GetPayloadType())
	}
	var ctl1 nervv1.ControlRoomRequest
	if err := proto.Unmarshal(env1.GetPayload(), &ctl1); err != nil {
		t.Fatalf("解码 ControlRoomRequest 失败: %v", err)
	}
	if ctl1.GetAction() != nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
		ctl1.GetRoomScopeRef() != "room://hub-alice/rm-grad-1/1" ||
		ctl1.GetTargetScopeRef() != "forum://hub-alice/project.proj_demo/1" ||
		ctl1.GetSummaryTitle() != "架构评审决议" ||
		ctl1.GetSummaryBody() != "达成一致结论" {
		t.Fatalf("ControlRoomRequest(PROMOTE_TO_FORUM) 字段不符: %+v", &ctl1)
	}
	if len(ctl1.GetIncludedRefs()) != 2 ||
		ctl1.GetIncludedRefs()[0].GetSeq() != 2 || !bytes.Equal(ctl1.GetIncludedRefs()[0].GetEventDigest(), d2[:]) ||
		ctl1.GetIncludedRefs()[1].GetSeq() != 3 || !bytes.Equal(ctl1.GetIncludedRefs()[1].GetEventDigest(), d3[:]) {
		t.Fatalf("included_refs 未正确解析补齐 32B digest: %+v", ctl1.GetIncludedRefs())
	}

	// 2. 省略 summary_title 时自动从 summary_body 首行 Markdown 标题提取标题。
	env2 := callGatekeeper(`{
		"action":"promote_to_forum",
		"room_id":"rm-grad-1",
		"target_forum":"project.proj_demo",
		"summary_body":"# 自动提取的决议标题\n正文内容"
	}`)
	var ctl2 nervv1.ControlRoomRequest
	if err := proto.Unmarshal(env2.GetPayload(), &ctl2); err != nil {
		t.Fatalf("解码 ControlRoomRequest(2) 失败: %v", err)
	}
	if ctl2.GetSummaryTitle() != "自动提取的决议标题" {
		t.Fatalf("省略 summary_title 时应提取 Markdown 首行标题，实际 %q", ctl2.GetSummaryTitle())
	}
}

func TestRoomCtlCreateAndInvitePopulateParticipantOwnerID(t *testing.T) {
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

	// 在 Runner 中预先登记同 Owner 的 coordinator 与 worker，校验 create/invite 自动填充 Principal.OwnerId。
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

	callCreate := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"create","room_id":"rm-own","rhythm":"free_floor","participants":["coord-1","worker-2"]}}}`,
	))
	callCreate.Header.Set(HeaderAgentID, "coord-1")
	recCreate := httptest.NewRecorder()
	pool.ServeHTTP(recCreate, callCreate)
	var respCreate rpcResponse
	if err := json.Unmarshal(recCreate.Body.Bytes(), &respCreate); err != nil || respCreate.Error != nil {
		t.Fatalf("room_ctl(create) 失败: err=%v resp=%+v", err, respCreate)
	}
	var envCreate nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[0].GetRawEnvelopeBytes(), &envCreate); err != nil {
		t.Fatalf("解码 create 信封失败: %v", err)
	}
	var rc nervv1.RoomCreatedEvent
	if err := proto.Unmarshal(envCreate.GetPayload(), &rc); err != nil {
		t.Fatalf("解码 RoomCreatedEvent 失败: %v", err)
	}
	if len(rc.GetConfig().GetParticipants()) != 2 {
		t.Fatalf("期望 2 名参会者，实际 %d", len(rc.GetConfig().GetParticipants()))
	}
	for _, p := range rc.GetConfig().GetParticipants() {
		if p.GetPrincipal() == nil || p.GetPrincipal().GetOwnerId() != envCreate.GetPrincipal().GetOwnerId() {
			t.Fatalf("参会者 %q 缺少完整 Principal.OwnerId: %+v", p.GetParticipantId(), p.GetPrincipal())
		}
	}
	if rc.GetConfig().GetParticipants()[0].GetRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
		t.Fatalf("创建者参会角色应为 MODERATOR，实际 %v", rc.GetConfig().GetParticipants()[0].GetRole())
	}

	callInvite := httptest.NewRequest(http.MethodPost, PathGatekeeper, strings.NewReader(
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"room_ctl","arguments":{"action":"invite","room_id":"rm-own","participants":["worker-3"]}}}`,
	))
	callInvite.Header.Set(HeaderAgentID, "coord-1")
	recInvite := httptest.NewRecorder()
	pool.ServeHTTP(recInvite, callInvite)
	var respInvite rpcResponse
	if err := json.Unmarshal(recInvite.Body.Bytes(), &respInvite); err != nil || respInvite.Error != nil {
		t.Fatalf("room_ctl(invite) 失败: err=%v resp=%+v", err, respInvite)
	}
	var envInvite nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(collab.submitted[1].GetRawEnvelopeBytes(), &envInvite); err != nil {
		t.Fatalf("解码 invite 信封失败: %v", err)
	}
	var ctl nervv1.ControlRoomRequest
	if err := proto.Unmarshal(envInvite.GetPayload(), &ctl); err != nil {
		t.Fatalf("解码 ControlRoomRequest(INVITE) 失败: %v", err)
	}
	if len(ctl.GetParticipants()) != 1 || ctl.GetParticipants()[0].GetPrincipal().GetOwnerId() != envInvite.GetPrincipal().GetOwnerId() {
		t.Fatalf("invite 参会者缺少 Principal.OwnerId: %+v", ctl.GetParticipants())
	}
}
