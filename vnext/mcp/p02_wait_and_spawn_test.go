package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/storage"
)

// TestWaitColdStartPaginationDMACLAndBusHandover 验证 P0-2 冷启动 / 越窗 wait：
// 1. 内存总线为空时，按 200 条/页游标分页循环回查 SQLite，跨越 >200 条精准命中第 2 页与第 3 页消息（绝不漏读）；
// 2. 冷回查严格继承 P0-1 读侧 DM ACL，第三方私聊绝不泄漏给非参与者；
// 3. 回查无命中时携 scanHead 无缝衔接 MemoryBus.Wait，实时并发消息零空窗即时唤醒；
// 4. 内存总线窗口淘汰（args.Since+1 < MinBufferedSeq）同样准确触发分页回查。
func TestWaitColdStartPaginationDMACLAndBusHandover(t *testing.T) {
	ctx := context.Background()
	st, err := storage.OpenSQLiteStore(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("打开 SQLiteStore 失败: %v", err)
	}
	defer st.Close()

	// 1. 写入 450 条历史消息至 SQLite，且完全不写入 MemoryBus（模拟服务冷重启）。
	const swarmID = "sw-p02-wait"
	now := time.Now().UTC()
	if err := st.SaveSwarm(ctx, core.SwarmInfo{
		ID: swarmID, Title: "冷启动分页回查测试", WorkDir: t.TempDir(), OwnerID: core.DefaultOwnerID, Status: core.SwarmStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveSwarm 失败: %v", err)
	}
	for _, name := range []string{"coordinator", "worker-1", "worker-2", "worker-3"} {
		role := core.AgentRoleWorker
		if name == "coordinator" {
			role = core.AgentRoleCoordinator
		}
		if err := st.SaveAgent(ctx, core.AgentInfo{
			ID: "ag-" + name, SwarmID: swarmID, Name: name, Role: role, State: core.AgentStateWaiting, OwnerID: core.DefaultOwnerID, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatalf("SaveAgent %s 失败: %v", name, err)
		}
	}

	for i := 1; i <= 450; i++ {
		msg := core.Message{
			SwarmID:    swarmID,
			SenderName: "coordinator",
			ActorID:    "coordinator",
			OwnerID:    core.DefaultOwnerID,
			Text:       fmt.Sprintf("背景日志 #%d", i),
			CreatedAt:  now.Add(time.Duration(i) * time.Millisecond),
		}
		switch i {
		case 150:
			// 第三方私聊（worker-1 ↔ worker-2），worker-3 严禁看到。
			msg.Channel = "dm:worker-1:worker-2"
			msg.SenderName = "worker-1"
			msg.Mentions = []string{"worker-2"}
			msg.Text = "绝密私聊内容-150"
		case 235:
			// 第 2 页命中 worker-1。
			msg.Mentions = []string{"worker-1"}
			msg.Text = "@worker-1 第2页任务-235"
		case 430:
			// 第 3 页命中 worker-1。
			msg.Mentions = []string{"worker-1"}
			msg.Text = "@worker-1 第3页任务-430"
		}
		if _, err := st.AppendMessage(ctx, msg); err != nil {
			t.Fatalf("写入第 %d 条消息失败: %v", i, err)
		}
	}

	coldBus, err := core.NewMemoryBus(8)
	if err != nil {
		t.Fatalf("创建冷启动 MemoryBus 失败: %v", err)
	}
	eng, err := NewEngine(Config{
		Store:       st,
		Bus:         coldBus,
		WaitTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	defer eng.Close()

	w1Call := CallContext{
		SwarmID: swarmID, AgentName: "worker-1", Role: RoleWorker, AgentRole: core.AgentRoleWorker,
		Actor: core.Actor{ID: "worker-1", Name: "worker-1", Kind: core.ActorKindAgent, OwnerID: core.DefaultOwnerID},
	}
	w3Call := CallContext{
		SwarmID: swarmID, AgentName: "worker-3", Role: RoleWorker, AgentRole: core.AgentRoleWorker,
		Actor: core.Actor{ID: "worker-3", Name: "worker-3", Kind: core.ActorKindAgent, OwnerID: core.DefaultOwnerID},
	}

	// 1a. worker-1 从 since=0 冷启动 wait -> 翻过前 200 条命中第 2 页 #235，且返回游标 head=400 不越过第 3 页！
	raw1, err := eng.InvokeTool(ctx, w1Call, "wait", json.RawMessage(`{"since":0,"timeout_sec":2}`))
	if err != nil {
		t.Fatalf("第 1 次冷回查 wait 失败: %v", err)
	}
	res1 := raw1.(map[string]any)
	msgs1 := res1["messages"].([]core.Message)
	if res1["status"] != "events" || len(msgs1) != 1 || msgs1[0].Seq != 235 {
		t.Fatalf("期望命中第 2 页 #235，实际 status=%v msgs=%+v", res1["status"], msgs1)
	}
	head1 := res1["head"].(int64)
	if head1 != 400 {
		t.Fatalf("第 2 页截断时应返回已扫描页尾游标 400 以免漏读第 3 页，实际 head=%d", head1)
	}

	// 1b. 按返回的 head=400 续查 -> 命中第 3 页 #430，且未截断返回权威 head=450。
	raw2, err := eng.InvokeTool(ctx, w1Call, "wait", json.RawMessage(fmt.Sprintf(`{"since":%d,"timeout_sec":2}`, head1)))
	if err != nil {
		t.Fatalf("第 2 次冷回查 wait 失败: %v", err)
	}
	res2 := raw2.(map[string]any)
	msgs2 := res2["messages"].([]core.Message)
	if res2["status"] != "events" || len(msgs2) != 1 || msgs2[0].Seq != 430 || res2["head"].(int64) != 450 {
		t.Fatalf("期望命中第 3 页 #430 且 head=450，实际: %+v", res2)
	}

	// 2. DM ACL 验证：worker-3 以 mentions_only=false 冷回查第 1 页，绝不可见到 #150 第三方私聊！
	rawDMCheck, err := eng.InvokeTool(ctx, w3Call, "wait", json.RawMessage(`{"since":140,"mentions_only":false,"timeout_sec":2}`))
	if err != nil {
		t.Fatalf("worker-3 冷回查失败: %v", err)
	}
	for _, m := range rawDMCheck.(map[string]any)["messages"].([]core.Message) {
		if m.Seq == 150 || strings.HasPrefix(m.Channel, "dm:") {
			t.Fatalf("冷启动 wait 泄漏了第三方私聊给 worker-3: %+v", m)
		}
	}

	// 3. 无命中无缝衔接 bus.Wait：worker-3 从 since=0 扫完 450 条均无 @worker-3，携 scanHead=450 阻塞等待；
	// 并发写入并发布 #451 @worker-3，必须即时唤醒返回 #451！
	doneCh := make(chan map[string]any, 1)
	errCh := make(chan error, 1)
	go func() {
		out, wErr := eng.InvokeTool(ctx, w3Call, "wait", json.RawMessage(`{"since":0,"mentions_only":true,"timeout_sec":5}`))
		if wErr != nil {
			errCh <- wErr
			return
		}
		doneCh <- out.(map[string]any)
	}()

	// 等待 worker-3 进入 wait 状态后再发送实时消息 #451。
	deadline := time.Now().Add(2 * time.Second)
	for !eng.IsWaiting(swarmID, "worker-3") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	saved451, err := st.AppendMessage(ctx, core.Message{
		SwarmID: swarmID, SenderName: "coordinator", ActorID: "coordinator", OwnerID: core.DefaultOwnerID,
		Mentions: []string{"worker-3"}, Text: "@worker-3 实时唤醒消息-451", CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("写入 #451 失败: %v", err)
	}
	coldBus.Publish(core.NewMessageEvent(saved451))

	select {
	case wErr := <-errCh:
		t.Fatalf("无缝衔接 wait 失败: %v", wErr)
	case res3 := <-doneCh:
		msgs3 := res3["messages"].([]core.Message)
		if res3["status"] != "events" || len(msgs3) != 1 || msgs3[0].Seq != saved451.Seq {
			t.Fatalf("无缝衔接 wait 期望收到 #%d，实际: %+v", saved451.Seq, res3)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待冷回查衔接实时消息 #451 超时")
	}

	// 4. 越窗验证：往 historyLimit=8 的总线再灌入 12 条新消息，挤出早期窗口，
	// 此时 MinBufferedSeq > 451，worker-1 用 since=200 仍能越窗回查 SQLite 命中 #235。
	for i := 0; i < 12; i++ {
		m, err := st.AppendMessage(ctx, core.Message{
			SwarmID: swarmID, SenderName: "coordinator", ActorID: "coordinator", OwnerID: core.DefaultOwnerID,
			Text: fmt.Sprintf("挤出窗口消息 %d", i), CreatedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("写入挤出窗口消息失败: %v", err)
		}
		coldBus.Publish(core.NewMessageEvent(m))
	}
	if minSeq := coldBus.MinBufferedSeq(swarmID); minSeq <= 451 {
		t.Fatalf("期望内存总线最小缓冲 seq > 451，实际 %d", minSeq)
	}
	rawEvicted, err := eng.InvokeTool(ctx, w1Call, "wait", json.RawMessage(`{"since":200,"timeout_sec":2}`))
	if err != nil {
		t.Fatalf("越窗回查失败: %v", err)
	}
	msgsEvicted := rawEvicted.(map[string]any)["messages"].([]core.Message)
	if len(msgsEvicted) != 1 || msgsEvicted[0].Seq != 235 {
		t.Fatalf("越窗回查期望命中 #235，实际: %+v", msgsEvicted)
	}
}

// TestAgentSpawnStoppedConflictHintAndKillStopped 验证：
// 1. agent(spawn) 遇同名 stopped 成员冲突时返回清晰的复活或先 kill 再重建提示；
// 2. 对 stopped 成员调用 agent(kill) 即使底层 Runner 返回 ErrNotFound 也能平滑置 killed 并允许重建。
func TestAgentSpawnStoppedConflictHintAndKillStopped(t *testing.T) {
	ctx := context.Background()
	st, err := storage.OpenSQLiteStore(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("打开 SQLiteStore 失败: %v", err)
	}
	defer st.Close()

	runner := &stoppedKillNotFoundRunner{}
	eng, err := NewEngine(Config{
		Store:          st,
		Runner:         runner,
		DefaultHarness: "claude",
	})
	if err != nil {
		t.Fatalf("创建 Engine 失败: %v", err)
	}
	defer eng.Close()

	now := time.Now().UTC()
	const swarmID = "sw-p02-stopped-hint"
	if err := st.SaveSwarm(ctx, core.SwarmInfo{
		ID: swarmID, Title: "stopped 提示测试", WorkDir: t.TempDir(), OwnerID: core.DefaultOwnerID, Status: core.SwarmStatusActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveSwarm 失败: %v", err)
	}
	if err := st.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-coord", SwarmID: swarmID, Name: "coordinator", Role: core.AgentRoleCoordinator, State: core.AgentStateWorking, OwnerID: core.DefaultOwnerID, Harness: "claude", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveAgent coordinator 失败: %v", err)
	}
	if err := st.SaveAgent(ctx, core.AgentInfo{
		ID: "ag-w1", SwarmID: swarmID, Name: "worker-1", Role: core.AgentRoleWorker, State: core.AgentStateStopped, ParentName: "coordinator", Depth: 1, OwnerID: core.DefaultOwnerID, Harness: "claude", HolderUDS: "/tmp/old.sock", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("SaveAgent worker-1 失败: %v", err)
	}

	coordCall := CallContext{
		SwarmID: swarmID, AgentName: "coordinator", Role: RoleCoordinator, AgentRole: core.AgentRoleCoordinator,
		Actor: core.Actor{ID: "coordinator", Name: "coordinator", Kind: core.ActorKindHuman, OwnerID: core.DefaultOwnerID},
	}

	// 1. 同名 stopped 冲突必须给出“可直接 @worker-1 复活或先 agent(kill) 后重建”明确提示。
	_, err = eng.InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{"action":"spawn","name":"worker-1","workspace":"inherit","brief":"重建"}`))
	if !errors.Is(err, core.ErrAlreadyExists) {
		t.Fatalf("期望返回 core.ErrAlreadyExists，实际: %v", err)
	}
	for _, want := range []string{"stopped", "@worker-1", "agent(kill)"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("stopped 冲突错误提示缺少 %q，实际: %v", want, err)
		}
	}

	// 2. 先 agent(kill) 清理 stopped 成员（即使底层 runner.Kill 返回 ErrNotFound），随后可重建同名成员并透传 HolderUDS。
	if _, err := eng.InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{"action":"kill","name":"worker-1"}`)); err != nil {
		t.Fatalf("kill stopped 成员应成功，实际: %v", err)
	}
	killedAg, err := st.GetAgent(ctx, swarmID, "worker-1")
	if err != nil || killedAg.State != core.AgentStateKilled || killedAg.HolderUDS != "" {
		t.Fatalf("kill 后应为 killed 且清空 HolderUDS，实际: ag=%+v err=%v", killedAg, err)
	}

	if _, err := eng.InvokeTool(ctx, coordCall, "agent", json.RawMessage(`{"action":"spawn","name":"worker-1","workspace":"inherit","brief":"重建成功"}`)); err != nil {
		t.Fatalf("kill 后重建同名成员应成功，实际: %v", err)
	}
	rebuilt, err := st.GetAgent(ctx, swarmID, "worker-1")
	if err != nil || rebuilt.State != core.AgentStateWorking || rebuilt.HolderUDS != "/tmp/new-holder.sock" {
		t.Fatalf("重建成员应持久化新 HolderUDS，实际: ag=%+v err=%v", rebuilt, err)
	}
}

type stoppedKillNotFoundRunner struct{}

func (r *stoppedKillNotFoundRunner) Spawn(_ context.Context, req core.SpawnRequest) (core.SessionHandle, error) {
	return core.SessionHandle{
		AgentID:   req.AgentID,
		Harness:   req.Harness,
		SessionID: "sess-" + req.AgentID,
		HolderUDS: "/tmp/new-holder.sock",
	}, nil
}

func (r *stoppedKillNotFoundRunner) Fork(_ context.Context, req core.ForkRequest) (core.SessionHandle, error) {
	return r.Spawn(context.Background(), req.Spawn)
}

func (r *stoppedKillNotFoundRunner) SendTurn(_ context.Context, _ core.SessionHandle, _ core.TurnRequest) (string, error) {
	return "turn-1", nil
}

func (r *stoppedKillNotFoundRunner) CancelTurn(_ context.Context, _ core.SessionHandle, _ string) error {
	return nil
}

func (r *stoppedKillNotFoundRunner) Kill(_ context.Context, _ core.SessionHandle) error {
	return core.ErrNotFound
}

func (r *stoppedKillNotFoundRunner) Events(_ context.Context, _ core.SessionHandle) (<-chan core.RunnerEvent, error) {
	ch := make(chan core.RunnerEvent)
	close(ch)
	return ch, nil
}

func (r *stoppedKillNotFoundRunner) SupportsNativeFork(string) bool { return false }
func (r *stoppedKillNotFoundRunner) Harnesses(context.Context) ([]core.HarnessCapability, error) {
	return []core.HarnessCapability{{Name: "claude", Available: true}}, nil
}
