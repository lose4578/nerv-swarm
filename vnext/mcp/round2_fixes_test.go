package mcp_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestRound2SpawnBriefDoesNotExtractExternalMentions 验证 R2-3：
// agent(spawn) 写入的公开 Brief 公告仅设 Mentions=[target]，绝不对 brief 正文跑 ExtractMentions 误唤醒其他成员。
func TestRound2SpawnBriefDoesNotExtractExternalMentions(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})
	ctx := context.Background()

	evCh, unsub := env.eng.Bus().Subscribe(env.swarmID)
	defer unsub()

	resRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "agent", json.RawMessage(`{
		"action": "spawn",
		"name": "parser-author",
		"workspace": "inherit",
		"brief": "完成后请调用 post(to=\"@verifier\", done=true) 通知核验，严禁抄送 @coordinator 或 @all。"
	}`))
	if err != nil {
		t.Fatalf("spawn parser-author 失败: %v", err)
	}
	agents := resRaw.(map[string]any)["agents"].([]map[string]any)
	briefSeq := agents[0]["brief_seq"].(int64)

	readRes, err := env.store.ReadMessages(ctx, core.ReadMessagesQuery{
		SwarmID: env.swarmID,
		Seqs:    []int64{briefSeq},
	})
	if err != nil || len(readRes.Messages) != 1 {
		t.Fatalf("读取 spawn Brief 消息失败: res=%+v err=%v", readRes, err)
	}
	gotMentions := readRes.Messages[0].Mentions
	if !slices.Equal(gotMentions, []string{"parser-author"}) {
		t.Fatalf("spawn 公告 Mentions 必须严格仅含 [parser-author]，绝不能混入 brief 中的 @verifier/@coordinator/@all，实际: %v", gotMentions)
	}

	// 验证 EventBus 广播的 BusEventMessage 同样仅含 [parser-author]。
	deadline := time.After(2 * time.Second)
	for {
		select {
		case ev := <-evCh:
			if ev.Kind == core.BusEventMessage && ev.Seq == briefSeq {
				if !slices.Equal(ev.Mentions, []string{"parser-author"}) {
					t.Fatalf("总线广播的 spawn 消息 Mentions 异常: %v", ev.Mentions)
				}
				return
			}
		case <-deadline:
			t.Fatal("等待 spawn 公开 Brief 事件超时")
		}
	}
}

// TestRound2ReadAndPostAdvanceMemberCursor 验证 R2-3（MCP 内核层）：
// post 与 read 准确推进成员已见游标（截断分页绝不越过实际返回的最大 seq 跳到 head）。
func TestRound2ReadAndPostAdvanceMemberCursor(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus, err := core.NewMemoryBus(0)
	if err != nil {
		t.Fatalf("初始化 MemoryBus 失败: %v", err)
	}

	var (
		mu      sync.Mutex
		updates []struct {
			agent string
			seq   int64
		}
	)
	eng, err := mcp.NewEngine(mcp.Config{
		Store: store,
		Bus:   bus,
		OnMemberCursorAdvance: func(_, agentName string, seq int64) {
			mu.Lock()
			updates = append(updates, struct {
				agent string
				seq   int64
			}{agent: agentName, seq: seq})
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("初始化 Engine 失败: %v", err)
	}
	defer eng.Close()

	workDir := t.TempDir()
	startRaw, err := eng.InvokeTool(ctx, mcp.CallContext{
		Role:    mcp.RolePreSwarm,
		WorkDir: workDir,
		Actor:   core.Actor{ID: "coord", Kind: core.ActorKindHuman, OwnerID: "local", Name: "coordinator"},
	}, "nerv", json.RawMessage(`{"action":"start","title":"游标推进测试"}`))
	if err != nil {
		t.Fatalf("启动蜂群失败: %v", err)
	}
	swarmID := startRaw.(map[string]any)["swarm_id"].(string)
	coordCall := mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "coordinator",
		Role:      mcp.RoleCoordinator,
		AgentRole: core.AgentRoleCoordinator,
		Actor:     core.Actor{ID: "coord", Kind: core.ActorKindHuman, OwnerID: "local", Name: "coordinator"},
		WorkDir:   workDir,
	}
	workerCall := mcp.CallContext{
		SwarmID:   swarmID,
		AgentName: "verifier",
		Role:      mcp.RoleWorker,
		AgentRole: core.AgentRoleVerifier,
		Actor:     core.Actor{ID: "verifier", Kind: core.ActorKindAgent, OwnerID: "local", Name: "verifier"},
		WorkDir:   workDir,
	}

	// 写入 3 条消息（#1, #2, #3）。
	for i := 1; i <= 3; i++ {
		if _, err := eng.InvokeTool(ctx, coordCall, "post", json.RawMessage(`{"text":"消息"}`)); err != nil {
			t.Fatalf("发送测试消息 #%d 失败: %v", i, err)
		}
	}

	// 1. 截断读取 limit=1（返回 #1，head=3，truncated=true）：游标只能推进到 1，绝不能跳到 3。
	if _, err := eng.InvokeTool(ctx, workerCall, "read", json.RawMessage(`{"since":0,"limit":1}`)); err != nil {
		t.Fatalf("截断 read 失败: %v", err)
	}
	// 2. 全量读取 since=1（返回 #2,#3，head=3，truncated=false）：游标推进到 3。
	if _, err := eng.InvokeTool(ctx, workerCall, "read", json.RawMessage(`{"since":1}`)); err != nil {
		t.Fatalf("全量 read 失败: %v", err)
	}
	// 3. worker 发帖产生 #4：游标推进到 4。
	if _, err := eng.InvokeTool(ctx, workerCall, "post", json.RawMessage(`{"to":"@coordinator","text":"已核验完毕"}`)); err != nil {
		t.Fatalf("worker post 失败: %v", err)
	}

	mu.Lock()
	var verifierSeqs []int64
	for _, u := range updates {
		if u.agent == "verifier" {
			verifierSeqs = append(verifierSeqs, u.seq)
		}
	}
	mu.Unlock()

	want := []int64{1, 3, 4}
	if !slices.Equal(verifierSeqs, want) {
		t.Fatalf("verifier 游标推进序列不符合预期: got=%v want=%v", verifierSeqs, want)
	}
}

// TestRound2HandleVerdictDoesNotPublishEmptyArbiterEvent 验证 R2-7（MCP 层）：
// handleVerdict 只负责校验并回调 VerdictHandler，不再私自发布重复空壳 BusEventArbiter。
func TestRound2HandleVerdictDoesNotPublishEmptyArbiterEvent(t *testing.T) {
	called := false
	env := newTestEnv(t, testEnvOpts{
		verdictHandler: func(_ context.Context, _ mcp.CallContext, _ core.ArbiterVerdict) error {
			called = true
			return nil
		},
	})
	ctx := context.Background()

	evCh, unsub := env.eng.Bus().Subscribe(env.swarmID)
	defer unsub()

	if _, err := env.eng.InvokeTool(ctx, env.arbiterCall(), "verdict", json.RawMessage(`{
		"decision": "continue",
		"reason": "进展健康"
	}`)); err != nil {
		t.Fatalf("调用 verdict 失败: %v", err)
	}
	if !called {
		t.Fatal("VerdictHandler 必须被触发")
	}

	select {
	case ev := <-evCh:
		if ev.Kind == core.BusEventArbiter {
			t.Fatalf("handleVerdict 不得再发布空壳 BusEventArbiter，实际收到: %+v", ev)
		}
	case <-time.After(80 * time.Millisecond):
		// 预期无多余事件。
	}
}

// TestRound2DebateSummarySkipsMarkdownHeadingsAndRules 验证 R2-8：
// debate.summary 跳过前置空行、分割线（---/***/___/===）与纯 Markdown 标题行，提取首句实质观点；
// 全篇仅有标题时回退标题，非标题的单 # 前缀行不被误跳过。
func TestRound2DebateSummarySkipsMarkdownHeadingsAndRules(t *testing.T) {
	ctx := context.Background()
	positions := map[string]string{
		"claude":      "\n\n# 独立评审意见（第 1 轮）\n\n---\n\n### 1. 评审立场与明确选型建议\n\n推荐采用文件级 CAS 分片 + 薄 manifest + 独立 compile_key。\n更多补充细节。",
		"codex":       "***\n## 结论\n___\n首选 JSONL manifest 跳扫以压低实现复杂度。",
		"antigravity": "# 仅保留标题的立场回退",
		"opencode":    "#backend-slice 建议直接复用现有缓存层。",
	}
	env := newTestEnv(t, testEnvOpts{
		debateRunner: func(_ context.Context, req mcp.DebateParticipantRequest) (mcp.DebateParticipantResult, error) {
			return mcp.DebateParticipantResult{
				Position: positions[req.Participant.Name],
				Harness:  req.Participant.Harness,
			}, nil
		},
	})

	resRaw, err := env.eng.InvokeTool(ctx, env.coordCall(), "debate", json.RawMessage(`{
		"topic": "缓存层架构选型评审",
		"participants": ["claude", "codex", "antigravity", "opencode"],
		"blind": true,
		"rounds": 1
	}`))
	if err != nil {
		t.Fatalf("发起 debate 失败: %v", err)
	}
	debateID := resRaw.(map[string]any)["debate_id"].(string)

	var doneDebate core.Debate
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d, err := env.store.GetDebate(ctx, debateID)
		if err == nil && d.Status == core.DebateStatusDone {
			doneDebate = d
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if doneDebate.Status != core.DebateStatusDone {
		t.Fatalf("等待 debate 完成超时: %+v", doneDebate)
	}

	summary := doneDebate.Summary
	for _, forbidden := range []string{"# 独立评审意见", "### 1. 评审立场", "## 结论", "---", "***"} {
		if strings.Contains(summary, forbidden) {
			t.Fatalf("debate.summary 不应被 Markdown 标题或分割线 %q 吞掉实质观点，实际 summary=%q", forbidden, summary)
		}
	}
	for _, want := range []string{
		"claude: 推荐采用文件级 CAS 分片 + 薄 manifest + 独立 compile_key。",
		"codex: 首选 JSONL manifest 跳扫以压低实现复杂度。",
		"antigravity: # 仅保留标题的立场回退",
		"opencode: #backend-slice 建议直接复用现有缓存层。",
	} {
		if !strings.Contains(summary, want) {
			t.Fatalf("debate.summary 缺少预期实质立场 %q，实际 summary=%q", want, summary)
		}
	}
}
