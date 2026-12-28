package collab

import (
	"context"
	"slices"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

func TestExtractBodyMentionsLexicalRules(t *testing.T) {
	cases := []struct {
		name string
		body string
		want []string
	}{
		{
			name: "行首与中英文标点边界",
			body: "@verifier 请审核，顺便通知 @rh-lean、@rh-anti 和 (@agent_coord)！\n> **@doc-gardener** 同步下记录。Please review @worker.1.",
			want: []string{"verifier", "rh-lean", "rh-anti", "agent_coord", "doc-gardener", "worker.1"},
		},
		{
			name: "严格跳过邮箱路径与作用域包",
			body: "联系 a@b.com、user.name+tag@verifier.com、git@github.com:org/repo.git、https://example.com/@verifier、foo/@verifier、@@verifier、@types/node、@nerv/sdk、@verifier@corp.com",
			want: nil,
		},
		{
			name: "严格跳过行内反引号与围栏代码块",
			body: "行内 `@verifier` 与 `` `@coder` `` 以及 ```@worker``` 不应触发。\n```go\n// @verifier inside backtick fence\n```\n~~~text\n@coder inside tilde fence\n~~~\n围栏外的 @verifier 必须命中。",
			want: []string{"verifier"},
		},
		{
			name: "未闭合散落反引号不吞噬后续合法点名",
			body: "don`t forget @verifier 请审核",
			want: []string{"verifier"},
		},
		{
			name: "跳过常见广播词与语法注解前缀并去重保序",
			body: "@all @everyone @here @swarm @placeholder @param @return @ts-ignore @media 仅 @verifier 与 @coder 与 @verifier 生效",
			want: []string{"verifier", "coder"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExtractBodyMentions(tc.body)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ExtractBodyMentions(%q) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}

func TestSequencerBodyMentionsAutoResolutionSwarmAndRoom(t *testing.T) {
	ctx := context.Background()
	eng, log := newTestEngine(t, "hub-body-m", nil, nil)
	eng.cfg.FanoutBudget = 2

	dir := &stubAgentDirectory{
		mentions: map[string]string{
			"verifier": "agent_verifier",
			"coder":    "agent_coder",
			"planner":  "agent_planner",
			"coord":    "agent_coord",
		},
		roles: map[string]string{
			"agent_coord":    "coordinator",
			"agent_verifier": "verifier",
			"agent_coder":    "worker",
			"agent_planner":  "worker",
		},
	}
	eng.SetAgentDirectory(dir)

	coord := &nervv1.Principal{Issuer: "hub-body-m", SubjectId: "agent_coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}
	verifier := &nervv1.Principal{Issuer: "hub-body-m", SubjectId: "agent_verifier", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner_a"}

	swarmSK := &nervv1.StreamKey{AuthorityId: "hub-body-m", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-bm", HomeEpoch: 1}
	swarmRef, _ := spi.FormatScopeRef(swarmSK)

	// 1. 正文写 @verifier 请审核 且未填 ExplicitMentions -> 自动解析出 agent_verifier 进 ResolvedMentions，且不篡改 ExplicitMentions。
	res1, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, coord, "op-bm-1", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "@verifier 请审核本次改动",
	}, nil))
	if err != nil || res1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交消息 1 失败: res=%+v err=%v", res1, err)
	}

	// 2. 邮箱/行内代码/围栏代码块中的 @verifier -> 绝不误触发。
	res2, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, coord, "op-bm-2", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "邮件 contact@verifier.com，示例 `@verifier`，代码块：\n```md\n@verifier 请审核\n```",
	}, nil))
	if err != nil || res2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交消息 2 失败: res=%+v err=%v", res2, err)
	}

	// 3. 未注册随机 @foo 与 @all -> 不污染 ResolvedMentions。
	res3, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, coord, "op-bm-3", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "提醒 @foo 和 @all 注意进展",
	}, nil))
	if err != nil || res3.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交消息 3 失败: res=%+v err=%v", res3, err)
	}

	// 4. 显式 ExplicitMentions 与正文 @mention 合并去重，并受同一 FanoutBudget 约束。
	// 前三条仅消息 1 消耗了 1 份预算，当前剩余预算=1；此处合并后有 agent_coder、agent_planner、agent_verifier 共 3 人 -> 仅放行字典序首位 agent_coder，其余 2 人记入 FanoutDecision.Suppressed。
	res4, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, coord, "op-bm-4", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "@verifier 请配合 @coder 与 @planner 复核，同时忽略 @unknown_body",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.ExplicitMentions = []string{"@verifier"}
	}))
	if err != nil || res4.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("提交消息 4 失败: res=%+v err=%v", res4, err)
	}

	msgs, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmRef, Limit: 10})
	if err != nil || len(msgs.GetMessages()) != 4 {
		t.Fatalf("读取 Swarm 消息失败: %+v err=%v", msgs, err)
	}
	if got := msgs.GetMessages()[0].GetResolvedMentions(); !slices.Equal(got, []string{"agent_verifier"}) {
		t.Fatalf("消息 1 ResolvedMentions 期望 [agent_verifier]，实际 %v", got)
	}
	if len(msgs.GetMessages()[0].GetExplicitMentions()) != 0 {
		t.Fatalf("消息 1 不应篡改 ExplicitMentions，实际 %v", msgs.GetMessages()[0].GetExplicitMentions())
	}
	if got := msgs.GetMessages()[1].GetResolvedMentions(); len(got) != 0 {
		t.Fatalf("消息 2（邮箱/行内/围栏代码）不应误触发 ResolvedMentions，实际 %v", got)
	}
	if got := msgs.GetMessages()[2].GetResolvedMentions(); len(got) != 0 {
		t.Fatalf("消息 3（未注册 @foo 与 @all）不应污染 ResolvedMentions，实际 %v", got)
	}
	if got := msgs.GetMessages()[3].GetResolvedMentions(); !slices.Equal(got, []string{"agent_coder"}) {
		t.Fatalf("消息 4 受剩余预算=1 约束应仅放行 [agent_coder]，实际 %v", got)
	}

	// 验证消息 4 权威日志载荷中的 FanoutDecision 包含去重后的全量候选与 2 名被抑制成员。
	rawEvs, err := log.Read(ctx, swarmSK, 3, 10)
	if err != nil || len(rawEvs) != 1 {
		t.Fatalf("读取权威流第 4 条失败: len=%d err=%v", len(rawEvs), err)
	}
	var msg4 nervv1.MessagePostedEvent
	if err := proto.Unmarshal(rawEvs[0].GetPayload(), &msg4); err != nil {
		t.Fatalf("反序列化消息 4 载荷失败: %v", err)
	}
	fd := msg4.GetFanoutDecision()
	if fd == nil ||
		!slices.Equal(fd.GetWakeGranted(), []string{"agent_coder"}) ||
		!slices.Equal(fd.GetSuppressed(), []string{"agent_planner", "agent_verifier"}) {
		t.Fatalf("消息 4 FanoutDecision 不符预期: %+v", fd)
	}

	// 5. 会议室场景：未配置 MentionResolver 时仍可命中室内 ParticipantIDs；且重启 RecoverStream 后链式摘要与解析结果完全一致。
	eng.SetAgentDirectory(nil)
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-body-m", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-bm", HomeEpoch: 1}
	roomRef, _ := spi.FormatScopeRef(roomSK)
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-create", PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-bm",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "agent_coord", Principal: coord, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "agent_verifier", Principal: verifier, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建会议室失败: %+v err=%v", r, err)
	}
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, coord, "op-rm-msg", PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "@agent_verifier 请在室内复核，忽略 @outsider 与 `@agent_coord`",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("会议室发言失败: %+v err=%v", r, err)
	}
	rmMsgs, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomRef, Limit: 10})
	if err != nil || len(rmMsgs.GetMessages()) != 1 {
		t.Fatalf("读取会议室消息失败: %+v err=%v", rmMsgs, err)
	}
	if got := rmMsgs.GetMessages()[0].GetResolvedMentions(); !slices.Equal(got, []string{"agent_verifier"}) {
		t.Fatalf("会议室正文自动解析期望 [agent_verifier]，实际 %v", got)
	}

	// 6. 冷启动 RecoverStream（无解析器）验证链式摘要完整且 ResolvedMentions 零漂移。
	engRecovered, _ := newTestEngine(t, "hub-body-m", nil, nil)
	engRecovered.cfg.AuthorityLog = log
	if err := engRecovered.RecoverStream(ctx, swarmSK, nil); err != nil {
		t.Fatalf("恢复 Swarm 流失败: %v", err)
	}
	if err := engRecovered.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("恢复 Room 流失败: %v", err)
	}
	recSwarm, _ := engRecovered.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmRef, Limit: 10})
	if len(recSwarm.GetMessages()) != 4 || !slices.Equal(recSwarm.GetMessages()[0].GetResolvedMentions(), []string{"agent_verifier"}) {
		t.Fatalf("恢复后 Swarm ResolvedMentions 失配: %+v", recSwarm.GetMessages())
	}
}
