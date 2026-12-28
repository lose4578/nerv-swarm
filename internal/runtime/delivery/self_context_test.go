package delivery

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
)

func TestFormatSelfContextLine(t *testing.T) {
	full := FormatSelfContextLine(SelfContext{
		AgentID:   "agent_v1",
		Name:      "verifier",
		Role:      "verifier",
		SwarmID:   "sw-100",
		ProjectID: "proj_abc",
		NodeID:    "node-aws",
		WorkDir:   "/workspace/nerv",
		Harness:   "codex",
		Model:     "gpt-5.4",
	})
	wantFull := "[self id=agent_v1 name=verifier role=verifier swarm=sw-100 project=proj_abc node=node-aws cwd=/workspace/nerv harness=codex model=gpt-5.4 forum=project.proj_abc]"
	if full != wantFull {
		t.Fatalf("完整 SelfContext 格式化不符:\ngot =%q\nwant=%q", full, wantFull)
	}

	// 跳过空字段；不传 ProjectID 时不生成 forum；含空格路径自动加引号且绝不含换行。
	sparse := FormatSelfContextLine(SelfContext{
		AgentID: "agent_w1",
		Role:    "worker",
		WorkDir: "/Users/alice/my repo\nline2",
	})
	wantSparse := `[self id=agent_w1 role=worker cwd="/Users/alice/my repo line2"]`
	if sparse != wantSparse {
		t.Fatalf("稀疏 SelfContext 格式化不符:\ngot =%q\nwant=%q", sparse, wantSparse)
	}
	if strings.ContainsAny(sparse, "\r\n") {
		t.Fatalf("SelfContext 必须严格为单行，实际 %q", sparse)
	}

	// 显式指定 ForumScope 时优先采用；重复 project. 前缀不会拼接成 project.project.xxx。
	explicitForum := FormatSelfContextLine(SelfContext{
		AgentID:    "agent_g1",
		ProjectID:  "project.proj_x",
		ForumScope: "global",
	})
	if explicitForum != "[self id=agent_g1 project=project.proj_x forum=global]" {
		t.Fatalf("显式 ForumScope 格式化不符: %q", explicitForum)
	}

	autoForumTrim := FormatSelfContextLine(SelfContext{
		AgentID:   "agent_g2",
		ProjectID: "project.proj_x",
	})
	if autoForumTrim != "[self id=agent_g2 project=project.proj_x forum=project.proj_x]" {
		t.Fatalf("已带 project. 前缀的 ProjectID 不应重复拼接: %q", autoForumTrim)
	}

	if empty := FormatSelfContextLine(SelfContext{}); empty != "" {
		t.Fatalf("空 SelfContext 应返回空串，实际 %q", empty)
	}
}

func TestRoleCardRelaxedLimitsAndBuildRoleCardFrame(t *testing.T) {
	if MaxRoleCardLines != skills.MaxRoleCardLines ||
		MaxRoleCardBytes != skills.MaxRoleCardBytes ||
		MaxTurn0HeaderBytes != skills.MaxTurn0HeaderBytes ||
		MaxRoleCardPayloadBytes != skills.MaxTurn0HeaderBytes {
		t.Fatalf("角色卡容量上限未对齐 pkg/spi/skills 单一真源: lines=%d(want %d) bytes=%d(want %d) header=%d payload=%d(want %d)",
			MaxRoleCardLines, skills.MaxRoleCardLines,
			MaxRoleCardBytes, skills.MaxRoleCardBytes,
			MaxTurn0HeaderBytes, MaxRoleCardPayloadBytes, skills.MaxTurn0HeaderBytes)
	}

	// 25 行 / ~2KB 的 L3 角色卡必须通过校验（打破旧 5 行 / 480B 限制）。
	l3Lines := make([]string, 25)
	l3Lines[0] = "[nerv.role_card baseline_rev=3]"
	for i := 1; i < len(l3Lines); i++ {
		l3Lines[i] = "规则行：保持清晰分工、先查后改、引用 #seq 不复述、完成后 intent=done 汇报并休眠。"
	}
	l3Card := strings.Join(l3Lines, "\n")
	if len(l3Card) <= 480 {
		t.Fatalf("测试夹具 L3 角色卡应超过旧 480B 上限，实际 %d", len(l3Card))
	}
	if err := ValidateRoleCard(l3Card); err != nil {
		t.Fatalf("25 行 L3 角色卡应通过 ValidateRoleCard，实际 err=%v", err)
	}

	// 边界值校验：MaxRoleCardLines(35) 行通过，36 行拒绝；4096B 通过，4097B 拒绝；总载荷超 6144B 拒绝。
	cardMax := strings.TrimSuffix(strings.Repeat("x\n", MaxRoleCardLines), "\n")
	if err := ValidateRoleCard(cardMax); err != nil {
		t.Fatalf("恰好 %d 行应通过校验，实际 %v", MaxRoleCardLines, err)
	}
	cardOver := cardMax + "\nx"
	if err := ValidateRoleCard(cardOver); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("%d 行应返回 PROFILE_POLICY_VIOLATION，实际 %v", MaxRoleCardLines+1, err)
	}

	card4096 := strings.Repeat("a", MaxRoleCardBytes)
	if err := ValidateRoleCard(card4096); err != nil {
		t.Fatalf("恰好 %d 字节应通过校验，实际 %v", MaxRoleCardBytes, err)
	}
	card4097 := card4096 + "a"
	if err := ValidateRoleCard(card4097); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("4097 字节应返回 PROFILE_POLICY_VIOLATION，实际 %v", err)
	}

	ag := &nervv1.Agent{
		AgentId: "agent_c1", Name: "coord", Role: "coordinator", SwarmId: "sw-1",
		OwnerId: "alice", NodeId: "node-1", Harness: "codex", Model: "gpt-5.4",
		BaselineRev: 3,
	}
	selfCtx := BuildSelfContext(ag, spi.SpawnSpec{WorkDir: "/repo/nerv"}, "proj_1")
	frame, err := BuildRoleCardFrame(ag, selfCtx, l3Card, "")
	if err != nil {
		t.Fatalf("BuildRoleCardFrame 失败: %v", err)
	}
	if frame.GetAuthorityClass() != nervv1.AuthorityClass_AUTHORITY_CLASS_PLATFORM || frame.GetContentKind() != "turn0_role_card" {
		t.Fatalf("Turn-0 帧元信息异常: %+v", frame)
	}
	lines := strings.Split(string(frame.GetPayload()), "\n")
	wantFirstLine := "[self id=agent_c1 name=coord role=coordinator swarm=sw-1 project=proj_1 node=node-1 cwd=/repo/nerv harness=codex model=gpt-5.4 forum=project.proj_1]"
	if lines[0] != wantFirstLine {
		t.Fatalf("Turn-0 首行应为 [self ...] 环境头:\ngot =%q\nwant=%q", lines[0], wantFirstLine)
	}
	if lines[1] != "[nerv.role_card baseline_rev=3]" {
		t.Fatalf("Turn-0 次行应保留角色卡头，实际 %q", lines[1])
	}

	// 角色卡（4096B）+ 超大 briefBody 超过 MaxRoleCardPayloadBytes（6144B）时必须拒绝。
	if _, err := BuildRoleCardFrame(ag, selfCtx, card4096, strings.Repeat("b", 2200)); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION {
		t.Fatalf("超 MaxRoleCardPayloadBytes 应返回 PROFILE_POLICY_VIOLATION，实际 %v", err)
	}
}

func TestStartAgentAndRespawnInjectSelfContextInTurn0(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 28, 14, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	drv := newMockDriver("codex")
	reg := &mockRegistry{drivers: map[string]spi.HarnessDriver{"codex": drv}}

	l3Card := strings.Join([]string{
		"[nerv.role_card baseline_rev=3]",
		"角色：verifier",
		"1. 独立复现并核验改动，严禁修改作者文件。",
		"2. 结论通过 board_post 带引用回报下一位行动者。",
		"3. 确认完工使用 intent=done，空闲调用 swarm_park。",
		"4. 禁止绕道 shell 调用野生 CLI。",
	}, "\n")

	runner, err := NewRunner(Config{
		NodeID:      "node-local",
		AuthorityID: "hub-self",
		Store:       db,
		Drivers:     reg,
		Now:         func() time.Time { return now },
		RoleHeaderFunc: func(role string, mode nervv1.PromptMode, _ string) (string, error) {
			if mode == nervv1.PromptMode_PROMPT_MODE_NONE {
				return "", nil
			}
			return l3Card, nil
		},
		ProjectIDFunc: func(_ context.Context, swarmID string) string {
			if swarmID == "sw-from-cb" {
				return "proj_cb_99"
			}
			return ""
		},
	})
	if err != nil {
		t.Fatalf("NewRunner 失败: %v", err)
	}
	defer runner.Close()

	// 1. StartAgent：通过 DisplayMeta.Tokens["project_id"] 透传项目 ID，Turn-0 帧首行包含完整 [self ...] 与 L3 角色卡。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-v1",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "agent_v1",
			Name:       "verifier",
			Role:       "verifier",
			SwarmId:    "sw-1",
			OwnerId:    "alice",
			NodeId:     "node-1",
			Harness:    "codex",
			Model:      "gpt-5.4",
			PromptMode: nervv1.PromptMode_PROMPT_MODE_DEFAULT,
			DisplayMeta: &nervv1.AgentDisplayMeta{
				Tokens: map[string]string{
					MetaKeyProjectID: "proj_1c7921d7",
				},
			},
		},
		SpawnSpec: spi.SpawnSpec{
			WorkDir: "/repo/nerv",
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	if drv.submitCalls != 0 {
		t.Fatalf("Turn-0 角色卡不得独立触发唤醒，实际 submitCalls=%d", drv.submitCalls)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "agent_v1", makeBoardFrame(1, "alice", "@verifier 请审核"), true); err != nil {
		t.Fatalf("EnqueueEventWithMeta 失败: %v", err)
	}
	if drv.submitCalls != 1 {
		t.Fatalf("首条点名消息应唤醒并附着 Turn-0 帧，实际 submitCalls=%d", drv.submitCalls)
	}
	gotTurn0 := string(drv.submittedFrames[0].GetPayload())
	wantSelfLine := "[self id=agent_v1 name=verifier role=verifier swarm=sw-1 project=proj_1c7921d7 node=node-1 cwd=/repo/nerv harness=codex model=gpt-5.4 forum=project.proj_1c7921d7]"
	if !strings.HasPrefix(gotTurn0, wantSelfLine+"\n[nerv.role_card baseline_rev=3]\n") {
		t.Fatalf("StartAgent Turn-0 首行 [self ...] 与角色卡顺序不符:\n%s", gotTurn0)
	}

	// 推进完成首轮，再执行 RespawnFromHandoff（空 spec）验证换代后新会话仍完整保留 [self ...] 与 project/forum/cwd。
	_ = runner.HandleDriverFact(ctx, "agent_v1", spi.DriverFact{Offset: 1, Kind: spi.FactTurnOpened, TurnID: "t-1"})
	_ = runner.HandleDriverFact(ctx, "agent_v1", spi.DriverFact{
		Offset: 2, Kind: spi.FactTurnClosed, TurnID: "t-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
	})

	if _, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "agent:agent_v1", OpId: "respawn-v1",
	}, "agent_v1", spi.AgentStartSpec{}); err != nil {
		t.Fatalf("RespawnFromHandoff 失败: %v", err)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "agent_v1", makeBoardFrame(2, "alice", "@verifier 继续复核"), true); err != nil {
		t.Fatalf("Respawn 后 EnqueueEventWithMeta 失败: %v", err)
	}
	if drv.submitCalls != 2 {
		t.Fatalf("Respawn 后点名消息应唤醒，实际 submitCalls=%d", drv.submitCalls)
	}
	gotRespawn := string(drv.submittedFrames[1].GetPayload())
	if !strings.HasPrefix(gotRespawn, wantSelfLine+"\n[nerv.role_card baseline_rev=3]\n") {
		t.Fatalf("RespawnFromHandoff Turn-0 首行 [self ...] 丢失或错位:\n%s", gotRespawn)
	}

	// 2. 通过 ProjectIDFunc 回调解析 project_id（未在 DisplayMeta/ExtraEnv 提供时）。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "swarm:sw-from-cb", OpId: "s-cb",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "agent_cb",
			Name:       "worker-cb",
			Role:       "worker",
			SwarmId:    "sw-from-cb",
			OwnerId:    "alice",
			Harness:    "codex",
			PromptMode: nervv1.PromptMode_PROMPT_MODE_DEFAULT,
		},
		SpawnSpec: spi.SpawnSpec{
			WorkDir: "/repo/cb",
			Model:   "o3",
		},
	}); err != nil {
		t.Fatalf("StartAgent(ProjectIDFunc) 失败: %v", err)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "agent_cb", makeBoardFrame(3, "alice", "@worker-cb 开始"), true); err != nil {
		t.Fatalf("EnqueueEventWithMeta(agent_cb) 失败: %v", err)
	}
	gotCB := string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	wantCBLine := "[self id=agent_cb name=worker-cb role=worker swarm=sw-from-cb project=proj_cb_99 node=node-local cwd=/repo/cb harness=codex model=o3 forum=project.proj_cb_99]"
	if !strings.HasPrefix(gotCB, wantCBLine+"\n") {
		t.Fatalf("ProjectIDFunc 注入的 Turn-0 [self ...] 不符:\ngot =%q\nwant prefix=%q", gotCB, wantCBLine)
	}

	// 3. 通过 ExtraEnv["NERV_PROJECT_ID"] 注入 project_id，且 RespawnFromHandoff 传局部 spec.Agent 时仍自动继承完整身份与 project/forum。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "swarm:sw-env", OpId: "s-env",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "agent_env",
			Name:       "env-worker",
			Role:       "worker",
			SwarmId:    "sw-env",
			OwnerId:    "alice",
			NodeId:     "node-env",
			Harness:    "codex",
			Model:      "gpt-5.4",
			TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_DEFAULT,
		},
		SpawnSpec: spi.SpawnSpec{
			WorkDir:  "/repo/env",
			ExtraEnv: map[string]string{EnvKeyProjectID: "proj_from_env"},
		},
	}); err != nil {
		t.Fatalf("StartAgent(ExtraEnv) 失败: %v", err)
	}
	if _, _, err := runner.RespawnFromHandoff(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "agent:agent_env", OpId: "respawn-env",
	}, "agent_env", spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:   "agent_env",
			OwnerId:   "alice",
			TrustTier: nervv1.TrustTier_TRUST_TIER_GUARDED,
		},
	}); err != nil {
		t.Fatalf("RespawnFromHandoff(局部 spec.Agent) 失败: %v", err)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "agent_env", makeBoardFrame(4, "alice", "@env-worker 继续"), true); err != nil {
		t.Fatalf("EnqueueEventWithMeta(agent_env) 失败: %v", err)
	}
	gotEnv := string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	wantEnvLine := "[self id=agent_env name=env-worker role=worker swarm=sw-env project=proj_from_env node=node-env cwd=/repo/env harness=codex model=gpt-5.4 forum=project.proj_from_env]"
	if !strings.HasPrefix(gotEnv, wantEnvLine+"\n") {
		t.Fatalf("RespawnFromHandoff(局部 spec.Agent) 应完整保留 [self ...]:\ngot =%q\nwant prefix=%q", gotEnv, wantEnvLine)
	}

	// 4. PromptMode_PROMPT_MODE_NONE 严禁注入 Turn-0 角色卡或 [self ...]。
	if _, _, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "swarm:sw-none", OpId: "s-none",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "agent_none",
			Name:       "quiet",
			Role:       "worker",
			SwarmId:    "sw-none",
			OwnerId:    "alice",
			Harness:    "codex",
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec: spi.SpawnSpec{WorkDir: "/repo/none"},
	}); err != nil {
		t.Fatalf("StartAgent(PROMPT_MODE_NONE) 失败: %v", err)
	}
	if err := runner.EnqueueEventWithMeta(ctx, "agent_none", makeBoardFrame(5, "alice", "无 Turn-0 测试"), true); err != nil {
		t.Fatalf("EnqueueEventWithMeta(agent_none) 失败: %v", err)
	}
	gotNone := string(drv.submittedFrames[len(drv.submittedFrames)-1].GetPayload())
	if strings.Contains(gotNone, "[self ") || strings.Contains(gotNone, "[nerv.role_card") {
		t.Fatalf("PROMPT_MODE_NONE 不应注入 [self ...] 或角色卡，实际 %q", gotNone)
	}

	// 5. 角色卡超过上限（MaxRoleCardLines+1 行）时必须在 Spawn 之前快速拒绝，零子进程泄露。
	spawnBefore := drv.spawnCalls
	tooManyLines := strings.TrimSuffix(strings.Repeat("line\n", MaxRoleCardLines+1), "\n")
	if _, res, err := runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-self", SubjectId: "coord", TargetScope: "swarm:sw-1", OpId: "s-bad-card",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "agent_bad_card",
			SwarmId:    "sw-1",
			OwnerId:    "alice",
			Harness:    "codex",
			Role:       "worker",
			PromptMode: nervv1.PromptMode_PROMPT_MODE_DEFAULT,
		},
		RoleCard: tooManyLines,
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("超长角色卡应被快速拒绝 PROFILE_POLICY_VIOLATION，实际 res=%+v err=%v", res, err)
	}
	if drv.spawnCalls != spawnBefore {
		t.Fatalf("超长角色卡拒绝不应调用 driver.Spawn，spawnCalls before=%d after=%d", spawnBefore, drv.spawnCalls)
	}
}
