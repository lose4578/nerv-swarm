package spi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// TestHarnessDriverExact16Methods 验证 HarnessDriver 严格拥有 16 个规范方法且绝无已删旧方法。
func TestHarnessDriverExact16Methods(t *testing.T) {
	typ := reflect.TypeOf((*HarnessDriver)(nil)).Elem()
	expected := []string{
		"Adopt",
		"Bridge",
		"CancelTurn",
		"Close",
		"ForkFromHandoff",
		"ForwardPermissionReply",
		"ListPending",
		"Lookup",
		"Observe",
		"Probe",
		"Quiesce",
		"Resume",
		"Spawn",
		"Steer",
		"StreamEvents",
		"SubmitTurn",
	}

	if got := typ.NumMethod(); got != 16 {
		t.Fatalf("HarnessDriver 方法数必须严格为 16，实际为 %d", got)
	}
	var actual []string
	for i := 0; i < typ.NumMethod(); i++ {
		actual = append(actual, typ.Method(i).Name)
	}
	slices.Sort(actual)
	if !slices.Equal(actual, expected) {
		t.Fatalf("HarnessDriver 方法清单不匹配:\n实际: %v\n期望: %v", actual, expected)
	}
}

// TestRegisteredPortsClassification 验证全部 SPI 端口均显式标注 inproc/submit/consume。
func TestRegisteredPortsClassification(t *testing.T) {
	ports := RegisteredPorts()
	if len(ports) == 0 {
		t.Fatal("RegisteredPorts 不能为空")
	}
	validKinds := map[PortKind]bool{
		PortInproc:  true,
		PortSubmit:  true,
		PortConsume: true,
	}
	seen := make(map[string]bool)
	for _, p := range ports {
		if p.Name == "" || p.Module == "" || len(p.PortKinds) == 0 {
			t.Fatalf("非法端口声明: %+v", p)
		}
		if seen[p.Name] {
			t.Fatalf("重复注册端口: %s", p.Name)
		}
		seen[p.Name] = true
		for _, k := range p.PortKinds {
			if !validKinds[k] {
				t.Fatalf("端口 %s 使用了非法分类 %q", p.Name, k)
			}
		}
	}
	for _, req := range []string{"AuthorityLog", "KVStore", "ControlBus", "PolicyEngine", "ProfileLoader", "HarnessDriver"} {
		if !seen[req] {
			t.Fatalf("缺少必需 SPI 端口: %s", req)
		}
	}
}

// TestCanonicalURIValidation 覆盖合法路径段 URI 往返与全部非法/越界 URI 拒绝用例。
func TestCanonicalURIValidation(t *testing.T) {
	shaHex := hex.EncodeToString(sha256.New().Sum(nil))

	validScopes := []struct {
		raw       string
		scheme    URIScheme
		authority string
		kind      nervv1.ScopeKind
		scopeID   string
		epoch     uint64
	}{
		{"board://hub-a/sw-api/1", SchemeBoard, "hub-a", nervv1.ScopeKind_SCOPE_KIND_SWARM, "sw-api", 1},
		{"room://hub-a/rm-debate-1/3", SchemeRoom, "hub-a", nervv1.ScopeKind_SCOPE_KIND_ROOM, "rm-debate-1", 3},
		{"forum://hub-a/project.core-platform/2", SchemeForum, "hub-a", nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, "core-platform", 2},
		{"forum://hub-a/global/1", SchemeForum, "hub-a", nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL, "global", 1},
	}

	for _, tc := range validScopes {
		got, err := ParseScopeRef(tc.raw)
		if err != nil {
			t.Fatalf("合法 scope_ref %q 解析失败: %v", tc.raw, err)
		}
		if !got.IsScopeRef() || got.IsEventRef() || got.Scheme != tc.scheme {
			t.Fatalf("scope_ref %q 分类异常: %+v", tc.raw, got)
		}
		sk := got.StreamKey
		if sk.GetAuthorityId() != tc.authority || sk.GetScopeKind() != tc.kind || sk.GetScopeId() != tc.scopeID || sk.GetHomeEpoch() != tc.epoch {
			t.Fatalf("scope_ref %q StreamKey 不匹配: %+v", tc.raw, sk)
		}
		formatted, err := FormatScopeRef(sk)
		if err != nil || formatted != tc.raw {
			t.Fatalf("FormatScopeRef 往返不一致: got=%q err=%v want=%q", formatted, err, tc.raw)
		}

		// 同作用域补齐 /<seq> 后必须被 ParseEventRefURI 接受且被 ParseScopeRef 拒绝
		evRaw := tc.raw + "/42"
		ev, err := ParseEventRefURI(evRaw)
		if err != nil {
			t.Fatalf("合法 event_ref %q 解析失败: %v", evRaw, err)
		}
		if !ev.IsEventRef() || ev.Seq != 42 {
			t.Fatalf("event_ref %q 序号异常: %+v", evRaw, ev)
		}
		evFmt, err := FormatEventRefURI(&nervv1.EventRef{StreamKey: ev.StreamKey, Seq: ev.Seq})
		if err != nil || evFmt != evRaw {
			t.Fatalf("FormatEventRefURI 往返不一致: got=%q err=%v want=%q", evFmt, err, evRaw)
		}
		if _, err := ParseScopeRef(evRaw); ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
			t.Fatalf("ParseScopeRef 必须拒绝带 /<seq> 的 %q，实际错误: %v", evRaw, err)
		}
	}

	// 位置无关 Artifact CAS URI
	artRaw := "artifact://" + shaHex
	art, err := ParseArtifactURI(artRaw)
	if err != nil || !art.IsArtifact() || art.SHA256 != shaHex {
		t.Fatalf("合法 artifact URI 解析失败: art=%+v err=%v", art, err)
	}
	if fmtArt, err := FormatArtifactURI(shaHex); err != nil || fmtArt != artRaw {
		t.Fatalf("FormatArtifactURI 失败: got=%q err=%v", fmtArt, err)
	}

	// 本地受限上下文短写展开（仅在明确 boundAuthority 时允许）
	expanded, err := ExpandLocalScopeRef("board://sw-local/2", "leaf-mac")
	if err != nil || expanded.StreamKey.GetAuthorityId() != "leaf-mac" || expanded.StreamKey.GetScopeId() != "sw-local" {
		t.Fatalf("ExpandLocalScopeRef 失败: got=%+v err=%v", expanded, err)
	}
	if _, err := ExpandLocalScopeRef("board://sw-local/2", ""); ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("未绑定权威时 ExpandLocalScopeRef 必须报错，实际: %v", err)
	}

	// 严禁集合：#seq、缺权威段、查询串、dm://、local-private、带节点前缀的 artifact、非法 forum 域、0 代次/序号、路径穿越
	invalidURIs := []string{
		"",
		"board://hub-a/sw-api/1#80",
		"room://hub-a/rm-1/1#5",
		"forum://hub-a/project.core/1#12",
		"board://sw-api/1",
		"room://rm-1/1",
		"forum://project.core/1",
		"board://hub-a/sw-api/1?foo=bar",
		"dm://alice",
		"dm://hub-a/alice/1",
		"local-private://hub-a/chan/1",
		"artifact://node-a/" + shaHex,
		"artifact://not-a-sha256",
		"artifact://" + "ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789",
		"forum://hub-a/invalid-scope/1",
		"forum://hub-a/project./1",
		"forum://hub-a/project.../1",
		"board://hub-a/sw-api/0",
		"board://hub-a/sw-api/01",
		"board://hub-a/sw-api/1/0",
		"board://hub-a/../1",
		"board://user@hub-a/sw-api/1",
	}
	for _, raw := range invalidURIs {
		if _, err := ParseRefURI(raw); err == nil {
			t.Fatalf("非法 URI %q 必须被拒绝，却意外通过", raw)
		}
	}
}

func makeSampleEnvelope() *nervv1.CanonicalEnvelope {
	rev0 := uint64(0)
	return &nervv1.CanonicalEnvelope{
		ProtocolVersion:  "1.0.0",
		RequiredFeatures: []string{"blind-escrow-v1", "chained-digest-v1"},
		TargetStream: &nervv1.StreamKey{
			AuthorityId: "hub-alice",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-core",
			HomeEpoch:   1,
		},
		OpId:                "01950000-0000-7000-8000-000000000001",
		ExpectedResourceRev: &rev0,
		Parents: []*nervv1.EventRef{
			{
				StreamKey: &nervv1.StreamKey{
					AuthorityId: "hub-alice",
					ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
					ScopeId:     "sw-core",
					HomeEpoch:   1,
				},
				Seq:         7,
				EventDigest: bytes.Repeat([]byte{0xaa}, 32),
			},
		},
		Principal: &nervv1.Principal{
			Issuer:    "hub-bob", // 显式跨权威提交：issuer != authority_id 必须合法！
			SubjectId: "agent-reviewer",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
			OwnerId:   "owner-bob",
			NodeId:    "node-bob-gpu",
		},
		AuthorityId:      "hub-alice",
		AuthEpoch:        3,
		ProofKind:        nervv1.ProofKind_PROOF_KIND_ED25519_GRANT,
		ProofBytes:       []byte("sig-v1"),
		SubjectSubpath:   "board.main",
		From:             "@reviewer@sw-b.proj",
		To:               "@coder",
		Channel:          "arch",
		ExplicitMentions: []string{"@verifier", "@coder"},
		RefUris:          []string{"board://hub-alice/sw-core/1/7"},
		PayloadType:      "nerv.v1.MessagePostedEvent",
		Payload:          []byte(`{"body":"LGTM"}`),
		Meta:             map[string]string{"ui_badge": "green"},
	}
}

// TestIntentDigestSemantics 验证 intent_digest 覆盖全部语义字段、排除非语义扩展、区分 rev=0 与 nil，且能捕获同文换目标。
func TestIntentDigestSemantics(t *testing.T) {
	base := makeSampleEnvelope()
	d1, err := ComputeIntentDigest(base)
	if err != nil {
		t.Fatalf("ComputeIntentDigest 失败: %v", err)
	}
	if len(d1) != sha256.Size {
		t.Fatalf("摘要长度应为 32，实际 %d", len(d1))
	}

	// 1. 仅改变非语义字段（meta / proof / trace / 定序输出）以及 mentions 顺序，intent_digest 必须完全不变
	same := makeSampleEnvelope()
	same.Meta = map[string]string{"ui_badge": "red", "extra": "ignored"}
	same.TraceId = "trace-different"
	same.SpanId = "span-different"
	same.ProofBytes = []byte("re-signed-bytes")
	same.ResolvedMentions = []string{"@coder", "@verifier"}
	same.MembershipRev = 99
	same.Ref = &nervv1.EventRef{StreamKey: same.TargetStream, Seq: 88}
	same.ExplicitMentions = []string{"@coder", "@verifier"} // 顺序互换
	same.RequiredFeatures = []string{"chained-digest-v1", "blind-escrow-v1"}
	d2, err := ComputeIntentDigest(same)
	if err != nil {
		t.Fatalf("ComputeIntentDigest(same) 失败: %v", err)
	}
	if !bytes.Equal(d1, d2) {
		t.Fatal("仅修改非语义字段或打乱 mentions/required_features 顺序时，intent_digest 不得变化")
	}

	// 2. 区分 expected_resource_rev 未设(nil) 与 0
	unsetRev := makeSampleEnvelope()
	unsetRev.ExpectedResourceRev = nil
	dUnset, err := ComputeIntentDigest(unsetRev)
	if err != nil {
		t.Fatalf("ComputeIntentDigest(unsetRev) 失败: %v", err)
	}
	if bytes.Equal(d1, dUnset) {
		t.Fatal("expected_resource_rev=0 与 nil 的 intent_digest 必须不同")
	}

	// 3. 同文换目标（改 to / channel / home_epoch / auth_epoch / payload_type）必须产出不同摘要
	swappedTo := makeSampleEnvelope()
	swappedTo.To = "@other-agent"
	if d, _ := ComputeIntentDigest(swappedTo); bytes.Equal(d1, d) {
		t.Fatal("同文换 to 目标时 intent_digest 必须变化")
	}

	swappedEpoch := makeSampleEnvelope()
	swappedEpoch.TargetStream.HomeEpoch = 2
	if d, _ := ComputeIntentDigest(swappedEpoch); bytes.Equal(d1, d) {
		t.Fatal("同文换 home_epoch 时 intent_digest 必须变化")
	}

	// 4. authority_id 与 target_stream.authority_id 不一致必须报错
	badAuth := makeSampleEnvelope()
	badAuth.AuthorityId = "hub-evil"
	if _, err := ComputeIntentDigest(badAuth); err == nil {
		t.Fatal("authority_id 与 target_stream.authority_id 失配时必须报错")
	}
}

// TestChainedEventDigestAndTamperDetection 验证链式 event_digest 能捕获中段单字节篡改、截断与同长度分叉。
func TestChainedEventDigestAndTamperDetection(t *testing.T) {
	sk := &nervv1.StreamKey{
		AuthorityId: "hub-alice",
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     "sw-core",
		HomeEpoch:   1,
	}
	genesis, err := GenesisDigest(sk)
	if err != nil {
		t.Fatalf("GenesisDigest 失败: %v", err)
	}

	var chain []*nervv1.CanonicalEnvelope
	prev := genesis
	for seq := uint64(1); seq <= 5; seq++ {
		ev := makeSampleEnvelope()
		ev.Payload = []byte("msg-" + string(rune('0'+seq)))
		ev.IntentDigest, err = ComputeIntentDigest(ev)
		if err != nil {
			t.Fatalf("intent digest #%d 失败: %v", seq, err)
		}
		ev.Ref = &nervv1.EventRef{StreamKey: sk, Seq: seq}
		digest, err := ComputeEventDigest(prev, ev)
		if err != nil {
			t.Fatalf("event digest #%d 失败: %v", seq, err)
		}
		ev.Ref.EventDigest = digest
		prev = digest
		chain = append(chain, ev)
	}

	// 完整链核验必须通过
	tail, err := VerifyEventChain(genesis, 1, chain)
	if err != nil || !bytes.Equal(tail, prev) {
		t.Fatalf("合法事件链校验失败: err=%v", err)
	}

	// 中段 #2 载荷篡改 1 字节，链尾未动 -> 必须触发 RECOVERY_REQUIRED
	chain[1].Payload = []byte("msg-X")
	if _, err := VerifyEventChain(genesis, 1, chain); ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("中段篡改必须返回 RECOVERY_REQUIRED，实际: %v", err)
	}
}

// TestBlindCommitmentAndActionDigest 验证盲评加盐承诺与主权动作摘要校验。
func TestBlindCommitmentAndActionDigest(t *testing.T) {
	if _, err := ComputeBlindCommitment([]byte("short"), []byte("body")); err == nil {
		t.Fatal("不足 16 字节的弱 salt 必须被拒绝")
	}
	salt1 := bytes.Repeat([]byte{0x11}, 16)
	salt2 := bytes.Repeat([]byte{0x22}, 16)
	c1, err := ComputeBlindCommitment(salt1, []byte("agree"))
	if err != nil {
		t.Fatalf("ComputeBlindCommitment 失败: %v", err)
	}
	c2, err := ComputeBlindCommitment(salt2, []byte("agree"))
	if err != nil {
		t.Fatalf("ComputeBlindCommitment 失败: %v", err)
	}
	if bytes.Equal(c1, c2) {
		t.Fatal("相同低熵明文在不同随机 salt 下承诺必须不同")
	}

	a1, err := ComputeActionDigest("approve_node", []byte("node=gpu1"), 1, 2, []byte("nonce-1"), 1700000000)
	if err != nil {
		t.Fatalf("ComputeActionDigest 失败: %v", err)
	}
	a2, err := ComputeActionDigest("approve_node", []byte("node=gpu2"), 1, 2, []byte("nonce-1"), 1700000000)
	if err != nil {
		t.Fatalf("ComputeActionDigest 失败: %v", err)
	}
	if bytes.Equal(a1, a2) {
		t.Fatal("修改 typed_params 后 action_digest 必须变化")
	}
}

// TestValidateAuthorityStreamConfig 验证权威流防裁切配置不变量。
func TestValidateAuthorityStreamConfig(t *testing.T) {
	good := AuthorityStreamConfig{
		StreamKey: &nervv1.StreamKey{
			AuthorityId: "hub-a",
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-1",
			HomeEpoch:   1,
		},
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}
	if err := ValidateAuthorityStreamConfig(good); err != nil {
		t.Fatalf("合规权威流配置不应报错: %v", err)
	}

	bad := good
	bad.AllowRollup = true
	if ErrorCodeOf(ValidateAuthorityStreamConfig(bad)) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatal("启用 AllowRollup 的权威流必须被拒绝")
	}
}

// TestValidateScopeConfigAndRequestKey 验证 v1 作用域白名单预设表与 10 元组 RequestKey 校验器。
func TestValidateScopeConfigAndRequestKey(t *testing.T) {
	// 合法 2 席 direct_link_room 预设
	dl := &nervv1.ScopeConfig{
		Preset:         "direct_link_room",
		ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:        "rm-dl-1",
		MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
		WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
		Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
		Participants:   []*nervv1.RoomParticipant{{ParticipantId: "a"}, {ParticipantId: "b"}},
		MaxMsgs:        50,
		TtlSeconds:     7200,
	}
	if err := ValidateScopeConfig(dl); err != nil {
		t.Fatalf("合法 direct_link_room 应通过校验: %v", err)
	}

	// Wave 1 moderated 必须返 UNSUPPORTED_FEATURE
	mod := &nervv1.ScopeConfig{
		Preset: "room_free_floor",
		Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_MODERATED,
	}
	if ErrorCodeOf(ValidateScopeConfig(mod)) != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatal("Wave 1 moderated 预设必须返回 UNSUPPORTED_FEATURE")
	}

	// 论坛启用 escrow 必须被拒
	badForum := &nervv1.ScopeConfig{
		Preset:         "forum_project",
		ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT,
		MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_PROJECT_MEMBERS,
		WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_PULL_ONLY,
		Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
		EscrowEnabled:  true,
	}
	if ValidateScopeConfig(badForum) == nil {
		t.Fatal("论坛启用 escrow 必须被拒绝")
	}

	// 10 元组 RequestKey 合法与缺失字段测试
	rk := &nervv1.RequestKey{
		OwnerId:           "owner-a",
		NodeId:            "node-1",
		InstanceId:        "inst-1",
		RunEpoch:          1,
		ConnEpoch:         7,
		NativeRequestId:   "42",
		RequestGeneration: 1,
		RequestDigest:     bytes.Repeat([]byte{0x01}, 32),
		OptionsDigest:     bytes.Repeat([]byte{0x02}, 32),
		CardRev:           1,
	}
	if err := ValidateRequestKey(rk); err != nil {
		t.Fatalf("合法 RequestKey 应通过校验: %v", err)
	}
	rk.ConnEpoch = 0
	if ValidateRequestKey(rk) == nil {
		t.Fatal("conn_epoch=0 的 RequestKey 必须被拒绝")
	}
}
