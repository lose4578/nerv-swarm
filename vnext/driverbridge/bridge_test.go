package driverbridge

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/vnext/core"
)

const envBridgeTestSDKWorker = "NERV_VNEXT_BRIDGE_TEST_SDK_WORKER"

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "holder" {
		if err := RunHolderCLI(os.Args[2:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if os.Getenv(envBridgeTestSDKWorker) == "1" {
		if err := sdk.RunWorkerProcess(context.Background(), newBridgeTestSDKHandler()); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// newBridgeTestSDKHandler 在 sdk.DefaultReferenceHandler 基础上增加 context_overflow 与混合事件测试指令。
func newBridgeTestSDKHandler() sdk.WorkerHandler {
	base := sdk.DefaultReferenceHandler()
	return sdk.WorkerHandlerFunc(func(tc *sdk.TurnContext) (string, string) {
		p := strings.TrimSpace(tc.Payload)
		switch {
		case p == "trigger_overflow":
			tc.EmitSurfaceChunk("token_delta", []byte("partial before overflow"))
			return "", "context_overflow"
		case p == "trigger_tool_and_diff":
			tc.EmitActivity("tool_call", "Read", "读取 vnext/core/types.go", `{"path":"vnext/core/types.go"}`, "running")
			tc.EmitSurfaceChunk("tool_diff", []byte("--- a/vnext/core/types.go\n+++ b/vnext/core/types.go"))
			return "tool-done", "completed"
		case p == "trigger_error_chunk":
			tc.EmitActivity("error", "工具异常", "编译失败: exit status 2", "编译失败: exit status 2", "error")
			return "", "crashed"
		case p == "report_perm":
			return "perm:" + tc.PermissionMode, "completed"
		case strings.HasPrefix(p, "echo:"):
			return "echo:" + strings.TrimPrefix(p, "echo:"), "completed"
		default:
			if strings.Contains(p, "[ground_truth_handoff]") {
				return "handoff_received:" + p, "completed"
			}
			return base.HandleTurn(tc)
		}
	})
}

func newRealSDKBridgeRunner(t *testing.T, withHolderBin bool) *BridgeRunner {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取当前测试二进制路径失败: %v", err)
	}
	cfg := Config{
		StateDir:  t.TempDir(),
		OwnerID:   "local",
		NodeID:    "test-node",
		SDKBinary: exe,
		ExtraEnv:  map[string]string{envBridgeTestSDKWorker: "1"},
	}
	if withHolderBin {
		cfg.HolderBinary = exe
	}
	runner, err := NewBridgeRunner(cfg)
	if err != nil {
		t.Fatalf("创建 BridgeRunner 失败: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = runner.Close(ctx)
	})
	return runner
}

// TestHarnessesRegistrationAndNativeForkMatrix 校验全量 8 套异构驱动注册完整，且 SupportsNativeFork 精准诚实。
func TestHarnessesRegistrationAndNativeForkMatrix(t *testing.T) {
	runner := newRealSDKBridgeRunner(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	caps, err := runner.Harnesses(ctx)
	if err != nil {
		t.Fatalf("Harnesses() 探测失败: %v", err)
	}

	wantNames := KnownHarnesses()
	if len(caps) != len(wantNames) {
		t.Fatalf("期望注册 %d 套驱动 %v，实际返回 %d 套: %+v", len(wantNames), wantNames, len(caps), caps)
	}

	gotNames := make([]string, 0, len(caps))
	capMap := make(map[string]core.HarnessCapability, len(caps))
	for _, c := range caps {
		gotNames = append(gotNames, c.Name)
		capMap[c.Name] = c
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("注册驱动列表不匹配: got=%v want=%v", gotNames, wantNames)
	}

	for _, name := range wantNames {
		wantFork := name == "claude" || name == "opencode"
		if runner.SupportsNativeFork(name) != wantFork {
			t.Fatalf("SupportsNativeFork(%q) = %v，期望 %v", name, runner.SupportsNativeFork(name), wantFork)
		}
		if runner.SupportsNativeFork(strings.ToUpper(" "+name+" ")) != wantFork {
			t.Fatalf("SupportsNativeFork 大小写/空白归一化失败: %q", name)
		}
		if capMap[name].NativeFork != wantFork {
			t.Fatalf("Harnesses()[%q].NativeFork = %v，期望 %v", name, capMap[name].NativeFork, wantFork)
		}
	}

	if runner.SupportsNativeFork("unknown") || runner.SupportsNativeFork("") {
		t.Fatalf("未知驱动或空名称 SupportsNativeFork 必须返回 false")
	}

	if !capMap["sdk"].Available {
		t.Fatalf("内置 sdk 驱动应报告 Available=true，实际: %+v", capMap["sdk"])
	}
	if !capMap["sdk"].NativeSteer {
		t.Fatalf("默认 sdk 驱动应报告 NativeSteer=true，实际: %+v", capMap["sdk"])
	}
}

// TestSDKDriverRealLifecycleAndEventTranslation 基于真实 sdk 驱动与受管子进程跑通
// Spawn -> Events -> SendTurn -> 事实翻译(含 context_overflow/工具路径/nil 用量) -> CancelTurn -> Kill 全链路。
func TestSDKDriverRealLifecycleAndEventTranslation(t *testing.T) {
	runner := newRealSDKBridgeRunner(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	handle, err := runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:      "sw-real",
		AgentID:      "ag-sdk-1",
		AgentName:    "worker-1",
		Role:         core.AgentRoleWorker,
		Harness:      "sdk",
		WorkDir:      t.TempDir(),
		SystemPrompt: "",
	})
	if err != nil {
		t.Fatalf("Spawn sdk 失败: %v", err)
	}
	if handle.AgentID != "ag-sdk-1" || handle.Harness != "sdk" || handle.SessionID == "" {
		t.Fatalf("Spawn 返回句柄字段不完整: %+v", handle)
	}

	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evCh, err := runner.Events(evCtx, handle)
	if err != nil {
		t.Fatalf("订阅 Events 失败: %v", err)
	}

	// 1. 正常回合：验证 TurnStarted -> OutputDelta (CompactCount/FillRatio 恒 nil) -> TurnDone
	turn1, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "echo:hello-vnext"})
	if err != nil || turn1 == "" {
		t.Fatalf("SendTurn(echo) 失败: turnID=%q err=%v", turn1, err)
	}

	sawStart, sawDelta, sawDone := false, false, false
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		if ev.CompactCount != nil || ev.FillRatio != nil {
			t.Fatalf("sdk 文本流严禁伪造 CompactCount/FillRatio，收到: %+v", ev)
		}
		if ev.TurnID != turn1 {
			return false
		}
		switch ev.Kind {
		case core.RunnerEventTurnStarted:
			sawStart = true
		case core.RunnerEventOutputDelta:
			if strings.Contains(ev.Text, "echo:hello-vnext") {
				sawDelta = true
			}
		case core.RunnerEventTurnDone:
			sawDone = true
		}
		return sawStart && sawDelta && sawDone
	})

	// 2. 工具调用与路径变更活动翻译
	turn2, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "trigger_tool_and_diff"})
	if err != nil {
		t.Fatalf("SendTurn(trigger_tool_and_diff) 失败: %v", err)
	}
	sawToolRead, sawFileDiff, sawToolTurnDone := false, false, false
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		if ev.TurnID != turn2 {
			return false
		}
		if ev.CompactCount != nil || ev.FillRatio != nil {
			t.Fatalf("工具活动事件严禁伪造 CompactCount/FillRatio: %+v", ev)
		}
		switch ev.Kind {
		case core.RunnerEventToolCall:
			if ev.ToolName == "Read" && strings.Contains(ev.ToolArgs, "vnext/core/types.go") {
				sawToolRead = true
			}
			if ev.ToolName == "file_change" && strings.Contains(ev.ToolArgs, "vnext/core/types.go") {
				sawFileDiff = true
			}
		case core.RunnerEventTurnDone:
			sawToolTurnDone = true
		}
		return sawToolRead && sawFileDiff && sawToolTurnDone
	})

	// 3. context_overflow 关闭原因必须诚实翻译为 TurnFailed 且错误消息包含 context_overflow，FillRatio 仍为 nil
	turn3, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "trigger_overflow"})
	if err != nil {
		t.Fatalf("SendTurn(trigger_overflow) 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		if ev.TurnID != turn3 {
			return false
		}
		if ev.Kind == core.RunnerEventTurnFailed {
			if !strings.Contains(ev.Error, "context_overflow") {
				t.Fatalf("context_overflow 错误消息不符合预期: %q", ev.Error)
			}
			if ev.CompactCount != nil || ev.FillRatio != nil {
				t.Fatalf("未收到原生用量事实时 CompactCount/FillRatio 必须保持 nil: %+v", ev)
			}
			return true
		}
		return false
	})

	// 3b. 错误消息片段翻译
	turnErr, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "trigger_error_chunk"})
	if err != nil {
		t.Fatalf("SendTurn(trigger_error_chunk) 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == turnErr && ev.Kind == core.RunnerEventTurnFailed && strings.Contains(ev.Error, "编译失败: exit status 2")
	})

	// 4. 在途长回合 CancelTurn：必须取消成功并收到 aborted 失败事件
	turn4, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "wait_steer"})
	if err != nil {
		t.Fatalf("SendTurn(wait_steer) 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == turn4 && ev.Kind == core.RunnerEventTurnStarted
	})
	if err := runner.CancelTurn(ctx, handle, turn4); err != nil {
		t.Fatalf("CancelTurn 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == turn4 && ev.Kind == core.RunnerEventTurnFailed && strings.Contains(ev.Error, "aborted")
	})

	// 5. Kill 终止受管进程并验证 Exited 事件 + 事件通道关闭 + 后续调用报 ErrNotFound
	if err := runner.Kill(ctx, handle); err != nil {
		t.Fatalf("Kill 失败: %v", err)
	}
	sawExited := false
	deadline := time.After(5 * time.Second)
drainLoop:
	for {
		select {
		case ev, ok := <-evCh:
			if !ok {
				break drainLoop
			}
			if ev.Kind == core.RunnerEventExited {
				sawExited = true
			}
		case <-deadline:
			t.Fatalf("等待 Kill 后事件流关闭超时 (sawExited=%v)", sawExited)
		}
	}
	if !sawExited {
		t.Fatalf("Kill 后事件流应产出 RunnerEventExited")
	}
	if _, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "after-kill"}); !errors.Is(err, core.ErrNotFound) {
		t.Fatalf("Kill 后再次 SendTurn 应返回 ErrNotFound，实际: %v", err)
	}

	// 6. ReadOnly=true 必须向下透传 read_only 权限档位
	roHandle, err := runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-real",
		AgentID:   "ag-sdk-ro",
		AgentName: "arbiter-ro",
		Role:      core.AgentRoleArbiter,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
		ReadOnly:  true,
	})
	if err != nil {
		t.Fatalf("Spawn ReadOnly sdk 失败: %v", err)
	}
	roEvents, err := runner.Events(ctx, roHandle)
	if err != nil {
		t.Fatalf("订阅 ReadOnly 事件失败: %v", err)
	}
	roTurn, err := runner.SendTurn(ctx, roHandle, core.TurnRequest{Prompt: "report_perm"})
	if err != nil {
		t.Fatalf("SendTurn(report_perm) 失败: %v", err)
	}
	waitEventsUntil(t, roEvents, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == roTurn && ev.Kind == core.RunnerEventOutputDelta && strings.Contains(ev.Text, "perm:read_only")
	})
	if err := runner.Kill(ctx, roHandle); err != nil {
		t.Fatalf("Kill ReadOnly 会话失败: %v", err)
	}
}

// TestSDKDriverCrossHarnessAndNonNativeForkDegradesHonestly 验证跨驱动 Fork 与非原生 Fork 驱动
// 诚实返回 ground_truth_handoff，并通过真实 sdk Spawn 注入地面真相上下文交接包。
func TestSDKDriverCrossHarnessAndNonNativeForkDegradesHonestly(t *testing.T) {
	runner := newRealSDKBridgeRunner(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. 跨驱动 Fork（claude -> sdk）：即使源驱动支持原生 Fork，跨驱动也必须退化为 ground_truth_handoff
	brief := "已完成 A 模块，当前失败测试在 foo_test.go:42，请直接修复"
	forked, err := runner.Fork(ctx, core.ForkRequest{
		Source: core.SessionHandle{
			AgentID:   "ag-claude-src",
			Harness:   "claude",
			SessionID: "cc-sess-001",
		},
		Spawn: core.SpawnRequest{
			SwarmID:   "sw-fork",
			AgentID:   "ag-sdk-handoff",
			AgentName: "worker-handoff",
			Role:      core.AgentRoleWorker,
			Harness:   "sdk",
			WorkDir:   t.TempDir(),
		},
		HandoffBrief: brief,
	})
	if err != nil {
		t.Fatalf("跨驱动 Fork 失败: %v", err)
	}
	if forked.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("跨驱动 Fork 必须返回 ForkModeGroundTruthHandoff，实际: %q", forked.ForkMode)
	}

	evCh, err := runner.Events(ctx, forked)
	if err != nil {
		t.Fatalf("订阅 forked 会话事件失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.Kind == core.RunnerEventOutputDelta &&
			strings.Contains(ev.Text, "handoff_received:") &&
			strings.Contains(ev.Text, "[ground_truth_handoff]") &&
			strings.Contains(ev.Text, "source_harness: claude") &&
			strings.Contains(ev.Text, brief)
	})

	// 2. 同驱动非原生 Fork（sdk -> sdk）：同样必须诚实退化为 ground_truth_handoff
	sameNonNative, err := runner.Fork(ctx, core.ForkRequest{
		Source: forked,
		Spawn: core.SpawnRequest{
			SwarmID:   "sw-fork",
			AgentID:   "ag-sdk-fork-2",
			AgentName: "worker-fork-2",
			Role:      core.AgentRoleWorker,
			Harness:   "sdk",
			WorkDir:   t.TempDir(),
		},
		HandoffBrief: "第二阶段交接真相",
	})
	if err != nil {
		t.Fatalf("同驱动 sdk Fork 失败: %v", err)
	}
	if sameNonNative.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("sdk 原生不支持 Fork，必须返回 ForkModeGroundTruthHandoff，实际: %q", sameNonNative.ForkMode)
	}
}

// TestNativeForkForClaudeAndOpenCode 验证同驱动 claude/opencode 走原生 ForkFromHandoff 返回 native_session，
// 而跨驱动（claude -> opencode）或缺少源 SessionID 时诚实退化为 ground_truth_handoff。
func TestNativeForkForClaudeAndOpenCode(t *testing.T) {
	claudeStub := newStubDriver("claude")
	opencodeStub := newStubDriver("opencode")
	reg := shared.NewRegistry()
	if err := reg.Register("claude", claudeStub); err != nil {
		t.Fatalf("注册 stub claude 失败: %v", err)
	}
	if err := reg.Register("opencode", opencodeStub); err != nil {
		t.Fatalf("注册 stub opencode 失败: %v", err)
	}

	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "node-1"}, reg)
	ctx := context.Background()

	// 1. 同驱动 claude -> claude：走原生 ForkFromHandoff
	hClaude, err := runner.Fork(ctx, core.ForkRequest{
		Source: core.SessionHandle{AgentID: "c1", Harness: "claude", SessionID: "cc-parent-123"},
		Spawn:  core.SpawnRequest{AgentID: "c2", Harness: "claude", WorkDir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("claude 原生 Fork 失败: %v", err)
	}
	if hClaude.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("同驱动 claude Fork 必须返回 native_session，实际: %q", hClaude.ForkMode)
	}
	if len(claudeStub.forks) != 1 || claudeStub.forks[0].Handoff.GetSourceAgentId() != "cc-parent-123" || claudeStub.forks[0].Handoff.GetHarness() != "claude" {
		t.Fatalf("claude ForkFromHandoff 参数未透传源会话 ID: %+v", claudeStub.forks)
	}

	// 2. 同驱动 opencode -> opencode：走原生 ForkFromHandoff 并透传 NERV_OPENCODE_SOURCE_SESSION_ID
	hOC, err := runner.Fork(ctx, core.ForkRequest{
		Source: core.SessionHandle{AgentID: "o1", Harness: "opencode", SessionID: "ses_parent_456"},
		Spawn:  core.SpawnRequest{AgentID: "o2", Harness: "opencode", WorkDir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("opencode 原生 Fork 失败: %v", err)
	}
	if hOC.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("同驱动 opencode Fork 必须返回 native_session，实际: %q", hOC.ForkMode)
	}
	if len(opencodeStub.forks) != 1 || opencodeStub.forks[0].Spawn.ExtraEnv["NERV_OPENCODE_SOURCE_SESSION_ID"] != "ses_parent_456" {
		t.Fatalf("opencode ForkFromHandoff 未透传 NERV_OPENCODE_SOURCE_SESSION_ID: %+v", opencodeStub.forks)
	}

	// 3. 跨驱动 claude -> opencode：尽管两者均支持各自原生 Fork，跨驱动必须退化为 ground_truth_handoff
	hCross, err := runner.Fork(ctx, core.ForkRequest{
		Source:       core.SessionHandle{AgentID: "c1", Harness: "claude", SessionID: "cc-parent-123"},
		Spawn:        core.SpawnRequest{AgentID: "o3", Harness: "opencode", WorkDir: t.TempDir()},
		HandoffBrief: "跨驱动真相交接",
	})
	if err != nil {
		t.Fatalf("claude -> opencode 跨驱动 Fork 失败: %v", err)
	}
	if hCross.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("跨驱动 Fork 必须退化为 ground_truth_handoff，实际: %q", hCross.ForkMode)
	}
	if len(opencodeStub.spawns) != 1 {
		t.Fatalf("跨驱动退化必须走 Spawn 而非原生 Fork，实际 spawns=%d forks=%d", len(opencodeStub.spawns), len(opencodeStub.forks))
	}

	// 4. 同驱动但缺少源 SessionID：必须退化为 ground_truth_handoff
	hNoSid, err := runner.Fork(ctx, core.ForkRequest{
		Source: core.SessionHandle{AgentID: "c1", Harness: "claude", SessionID: ""},
		Spawn:  core.SpawnRequest{AgentID: "c3", Harness: "claude", WorkDir: t.TempDir()},
	})
	if err != nil {
		t.Fatalf("空 SessionID Fork 失败: %v", err)
	}
	if hNoSid.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("缺少源 SessionID 时必须诚实退化为 ground_truth_handoff，实际: %q", hNoSid.ForkMode)
	}
}

// TestRunHolderCLIAndDetachedHolderSpawn 验证 RunHolderCLI 导出入口正常，
// 且 UseHolder=true 时可实际通过独立 OS nerv-holder 子进程托管 sdk 会话并正常回收。
func TestRunHolderCLIAndDetachedHolderSpawn(t *testing.T) {
	if err := RunHolderCLI(nil); err == nil {
		t.Fatalf("RunHolderCLI 缺参调用应返回明确参数错误")
	}

	runner := newRealSDKBridgeRunner(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	handle, err := runner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-holder",
		AgentID:   "ag-holder-1",
		AgentName: "holder-worker",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
		UseHolder: true,
	})
	if err != nil {
		t.Fatalf("UseHolder=true 启动 sdk 会话失败: %v", err)
	}
	if strings.TrimSpace(handle.HolderUDS) == "" {
		t.Fatalf("UseHolder=true 会话必须返回非空 HolderUDS")
	}

	evCh, err := runner.Events(ctx, handle)
	if err != nil {
		t.Fatalf("订阅 holder 会话事件失败: %v", err)
	}
	turnID, err := runner.SendTurn(ctx, handle, core.TurnRequest{Prompt: "echo:holder-alive"})
	if err != nil {
		t.Fatalf("holder 会话 SendTurn 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == turnID && ev.Kind == core.RunnerEventOutputDelta && strings.Contains(ev.Text, "echo:holder-alive")
	})

	if err := runner.Kill(ctx, handle); err != nil {
		t.Fatalf("Kill holder 会话失败: %v", err)
	}
}

// TestTranslateDriverFactHonestUsageAndErrorMapping 验证事件翻译严守诚实原则：
// token_delta 不产生用量数字，error/compacted/usage 精确翻译。
func TestTranslateDriverFactHonestUsageAndErrorMapping(t *testing.T) {
	ev, ok := translateDriverFact("a1", "codex", spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		TurnID:           "t1",
		SurfaceChunkKind: "token_delta",
		SurfacePayload:   []byte("hello world"),
	})
	if !ok || ev.Kind != core.RunnerEventOutputDelta || ev.Text != "hello world" || ev.CompactCount != nil || ev.FillRatio != nil {
		t.Fatalf("token_delta 翻译不符合诚实规则: ok=%v ev=%+v", ok, ev)
	}

	// 非法/非原生用量载荷绝不伪造数字
	if _, ok := translateDriverFact("a1", "codex", spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		SurfaceChunkKind: "usage",
		SurfacePayload:   []byte(`{"text":"not-usage"}`),
	}); ok {
		t.Fatalf("无效 usage 载荷不应产出伪造 RunnerEventUsage")
	}

	// 合法原生 compact 与 usage 载荷精确解析
	evCompact, ok := translateDriverFact("a1", "claude", spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		SurfaceChunkKind: "compacted",
		SurfacePayload:   []byte(`{"compact_count":2}`),
	})
	if !ok || evCompact.Kind != core.RunnerEventCompacted || evCompact.CompactCount == nil || *evCompact.CompactCount != 2 {
		t.Fatalf("原生 compacted 翻译失败: ok=%v ev=%+v", ok, evCompact)
	}

	evUsage, ok := translateDriverFact("a1", "claude", spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		SurfaceChunkKind: "usage",
		SurfacePayload:   []byte(`{"used_tokens":750,"max_tokens":1000}`),
	})
	if !ok || evUsage.Kind != core.RunnerEventUsage || evUsage.FillRatio == nil || *evUsage.FillRatio != 0.75 {
		t.Fatalf("原生 usage 翻译失败: ok=%v ev=%+v", ok, evUsage)
	}

	evErr, ok := translateDriverFact("a1", "codex", spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		TurnID:           "t2",
		SurfaceChunkKind: "error",
		SurfacePayload:   []byte("rate limit exceeded"),
		Activity: &spi.ActivityEvent{
			Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR,
			Summary: "rate limit exceeded",
			Detail:  "rate limit exceeded",
			Status:  "error",
		},
	})
	if !ok || evErr.Kind != core.RunnerEventTurnFailed || !strings.Contains(evErr.Error, "rate limit exceeded") {
		t.Fatalf("error chunk 翻译失败: ok=%v ev=%+v", ok, evErr)
	}
}

// TestTranslateNativeDriverFactCompactedAndUsage 验证原生 DriverFactContextCompacted 按会话累计、
// Offset 重放幂等、进程退出清理，以及 DriverFactUsage 精确 FillRatio 与未知窗口保持 nil。
func TestTranslateNativeDriverFactCompactedAndUsage(t *testing.T) {
	// 1. 单次压缩边界标记（CompactCount==0）按会话累计 1 -> 2，且相同 Offset 重放幂等不双计
	c1, ok := translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Offset:     10,
		Kind:       spi.DriverFactContextCompacted,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
		TurnID:     "t-1",
	})
	if !ok || c1.Kind != core.RunnerEventCompacted || c1.CompactCount == nil || *c1.CompactCount != 1 || c1.FillRatio != nil {
		t.Fatalf("第 1 次单次压缩边界翻译失败: ok=%v ev=%+v", ok, c1)
	}
	c1Replay, ok := translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Offset:     10,
		Kind:       spi.DriverFactContextCompacted,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
		TurnID:     "t-1",
	})
	if !ok || c1Replay.CompactCount == nil || *c1Replay.CompactCount != 1 {
		t.Fatalf("相同 Offset 重放不应双计压缩次数: ok=%v ev=%+v", ok, c1Replay)
	}
	c2, ok := translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Offset:     20,
		Kind:       spi.DriverFactContextCompacted,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
		TurnID:     "t-2",
	})
	if !ok || c2.CompactCount == nil || *c2.CompactCount != 2 {
		t.Fatalf("第 2 次压缩应累计为 2: ok=%v ev=%+v", ok, c2)
	}

	// 2. 不同 RunEpoch 会话独立计数，且 FactProcExited 后原会话计数正确清理
	otherEpoch, ok := translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Offset:     5,
		Kind:       spi.DriverFactContextCompacted,
		InstanceID: "inst-cu-1",
		RunEpoch:   2,
	})
	if !ok || otherEpoch.CompactCount == nil || *otherEpoch.CompactCount != 1 {
		t.Fatalf("新 RunEpoch 应独立从 1 开始计数: ok=%v ev=%+v", ok, otherEpoch)
	}
	_, _ = translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
	})
	_, _ = translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: "inst-cu-1",
		RunEpoch:   2,
	})
	afterReset, ok := translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Offset:     10,
		Kind:       spi.DriverFactContextCompacted,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
	})
	if !ok || afterReset.CompactCount == nil || *afterReset.CompactCount != 1 {
		t.Fatalf("FactProcExited 清理后重新计数应回到 1: ok=%v ev=%+v", ok, afterReset)
	}
	_, _ = translateDriverFact("ag-cu-1", "claude", spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: "inst-cu-1",
		RunEpoch:   1,
	})

	// 3. 驱动自带累计 CompactCount（如恢复会话直接报 3）应保留真实值并继续递增
	c3, ok := translateDriverFact("ag-cu-cum", "codex", spi.DriverFact{
		Offset:       30,
		Kind:         spi.DriverFactContextCompacted,
		InstanceID:   "inst-cu-cum",
		RunEpoch:     1,
		CompactCount: 3,
	})
	if !ok || c3.CompactCount == nil || *c3.CompactCount != 3 {
		t.Fatalf("驱动上报累计 CompactCount=3 翻译失败: ok=%v ev=%+v", ok, c3)
	}
	_, _ = translateDriverFact("ag-cu-cum", "codex", spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: "inst-cu-cum",
		RunEpoch:   1,
	})

	// 4. 非法负 CompactCount 直接拒绝
	if _, ok := translateDriverFact("ag-cu-neg", "claude", spi.DriverFact{
		Kind:         spi.DriverFactContextCompacted,
		CompactCount: -1,
	}); ok {
		t.Fatalf("非法负数 CompactCount 不应产出 RunnerEventCompacted")
	}

	// 5. DriverFactUsage：ContextWindow > 0 && InputTokens > 0 计算精确 FillRatio（超过上限截断为 1）
	uExact, ok := translateDriverFact("ag-cu-u", "codex", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		TurnID:        "tu-1",
		InputTokens:   50000,
		OutputTokens:  1200,
		ContextWindow: 200000,
	})
	if !ok || uExact.Kind != core.RunnerEventUsage || uExact.FillRatio == nil || *uExact.FillRatio != 0.25 || uExact.CompactCount != nil {
		t.Fatalf("精确 FillRatio 计算失败: ok=%v ev=%+v", ok, uExact)
	}

	uCapped, ok := translateDriverFact("ag-cu-u", "claude", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		InputTokens:   250000,
		OutputTokens:  1000,
		ContextWindow: 200000,
	})
	if !ok || uCapped.Kind != core.RunnerEventUsage || uCapped.FillRatio == nil || *uCapped.FillRatio != 1.0 {
		t.Fatalf("超出上下文窗口的 FillRatio 应钳位至 1.0: ok=%v ev=%+v", ok, uCapped)
	}

	// 6. ContextWindow == 0 或 InputTokens == 0 时 FillRatio 必须诚实保持 nil
	uNoWin, ok := translateDriverFact("ag-cu-u", "claude", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		InputTokens:   30000,
		OutputTokens:  500,
		ContextWindow: 0,
	})
	if !ok || uNoWin.Kind != core.RunnerEventUsage || uNoWin.FillRatio != nil {
		t.Fatalf("ContextWindow==0 时 FillRatio 必须保持 nil: ok=%v ev=%+v", ok, uNoWin)
	}
	uZeroIn, ok := translateDriverFact("ag-cu-u", "codex", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		InputTokens:   0,
		OutputTokens:  500,
		ContextWindow: 200000,
	})
	if !ok || uZeroIn.Kind != core.RunnerEventUsage || uZeroIn.FillRatio != nil {
		t.Fatalf("InputTokens==0 时 FillRatio 必须保持 nil: ok=%v ev=%+v", ok, uZeroIn)
	}

	// 7. 非法负 Token/窗口直接拒绝
	if _, ok := translateDriverFact("ag-cu-u", "codex", spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		InputTokens:   -5,
		ContextWindow: 200000,
	}); ok {
		t.Fatalf("非法负数 InputTokens 不应产出 RunnerEventUsage")
	}
}

// TestBridgeRunnerNativeCompactUsageAndOtherDriversStayNil 验证经 BridgeRunner.Events() 端到端转发：
// 1) claude/codex 发射原生 DriverFactContextCompacted 与 DriverFactUsage 精确映射且多订阅重放不双计；
// 2) 不发上述事件的其余驱动（如 opencode）保持 CompactCount==nil、FillRatio==nil，零伪造。
func TestBridgeRunnerNativeCompactUsageAndOtherDriversStayNil(t *testing.T) {
	claudeStub := newStubDriver("claude")
	codexStub := newStubDriver("codex")
	opencodeStub := newStubDriver("opencode")
	reg := shared.NewRegistry()
	for name, drv := range map[string]*stubDriver{
		"claude":   claudeStub,
		"codex":    codexStub,
		"opencode": opencodeStub,
	} {
		if err := reg.Register(name, drv); err != nil {
			t.Fatalf("注册 stub %s 失败: %v", name, err)
		}
	}

	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "node-1"}, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hClaude, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-br-claude", Harness: "claude", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn claude stub 失败: %v", err)
	}
	hCodex, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-br-codex", Harness: "codex", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn codex stub 失败: %v", err)
	}
	hOpenCode, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-br-oc", Harness: "opencode", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn opencode stub 失败: %v", err)
	}

	// Claude 订阅 1
	chClaude1, err := runner.Events(ctx, hClaude)
	if err != nil {
		t.Fatalf("订阅 claude Events 失败: %v", err)
	}
	claudeStub.mu.Lock()
	fbClaude := claudeStub.facts["ag-br-claude"]
	claudeStub.mu.Unlock()
	fbClaude.Emit(spi.DriverFact{Kind: spi.DriverFactContextCompacted, InstanceID: "ag-br-claude", RunEpoch: 1, TurnID: "tc-1"})
	fbClaude.Emit(spi.DriverFact{Kind: spi.DriverFactUsage, InstanceID: "ag-br-claude", RunEpoch: 1, TurnID: "tc-1", InputTokens: 80000, OutputTokens: 600, ContextWindow: 200000})
	fbClaude.Emit(spi.DriverFact{Kind: spi.DriverFactContextCompacted, InstanceID: "ag-br-claude", RunEpoch: 1, TurnID: "tc-2"})

	var claudeCompacts []int
	var claudeFill *float64
	waitEventsUntil(t, chClaude1, 3*time.Second, func(ev core.RunnerEvent) bool {
		if ev.Kind == core.RunnerEventCompacted && ev.CompactCount != nil {
			claudeCompacts = append(claudeCompacts, *ev.CompactCount)
		}
		if ev.Kind == core.RunnerEventUsage && ev.FillRatio != nil {
			v := *ev.FillRatio
			claudeFill = &v
		}
		return len(claudeCompacts) == 2 && claudeFill != nil
	})
	if !slices.Equal(claudeCompacts, []int{1, 2}) {
		t.Fatalf("claude 会话累计 CompactCount 期望 [1 2]，实际 %v", claudeCompacts)
	}
	if claudeFill == nil || *claudeFill != 0.4 {
		t.Fatalf("claude FillRatio 期望 0.4，实际 %v", claudeFill)
	}

	// Claude 订阅 2（从 offset=0 重放）：验证不因重放而把 CompactCount 双计成 [3 4]
	chClaude2, err := runner.Events(ctx, hClaude)
	if err != nil {
		t.Fatalf("二次订阅 claude Events 失败: %v", err)
	}
	var replayedCompacts []int
	waitEventsUntil(t, chClaude2, 3*time.Second, func(ev core.RunnerEvent) bool {
		if ev.Kind == core.RunnerEventCompacted && ev.CompactCount != nil {
			replayedCompacts = append(replayedCompacts, *ev.CompactCount)
		}
		return len(replayedCompacts) == 2
	})
	if !slices.Equal(replayedCompacts, []int{1, 2}) {
		t.Fatalf("claude 二次订阅重放 CompactCount 期望 [1 2]，实际 %v", replayedCompacts)
	}

	// Codex：发送原生压缩与未知窗口用量（FillRatio 必须保持 nil）
	chCodex, err := runner.Events(ctx, hCodex)
	if err != nil {
		t.Fatalf("订阅 codex Events 失败: %v", err)
	}
	codexStub.mu.Lock()
	fbCodex := codexStub.facts["ag-br-codex"]
	codexStub.mu.Unlock()
	fbCodex.Emit(spi.DriverFact{Kind: spi.DriverFactContextCompacted, InstanceID: "ag-br-codex", RunEpoch: 1, TurnID: "tx-1", CompactCount: 1})
	fbCodex.Emit(spi.DriverFact{Kind: spi.DriverFactUsage, InstanceID: "ag-br-codex", RunEpoch: 1, TurnID: "tx-1", InputTokens: 50000, OutputTokens: 900, ContextWindow: 0})

	sawCodexCompact, sawCodexUsageNil := false, false
	waitEventsUntil(t, chCodex, 3*time.Second, func(ev core.RunnerEvent) bool {
		if ev.Kind == core.RunnerEventCompacted && ev.CompactCount != nil && *ev.CompactCount == 1 {
			sawCodexCompact = true
		}
		if ev.Kind == core.RunnerEventUsage && ev.FillRatio == nil {
			sawCodexUsageNil = true
		}
		return sawCodexCompact && sawCodexUsageNil
	})

	// 其余 6 套不发压缩/用量事件的驱动（以 opencode 为例）：全程 CompactCount == nil && FillRatio == nil
	chOC, err := runner.Events(ctx, hOpenCode)
	if err != nil {
		t.Fatalf("订阅 opencode Events 失败: %v", err)
	}
	if _, err := runner.SendTurn(ctx, hOpenCode, core.TurnRequest{Prompt: "hello"}); err != nil {
		t.Fatalf("opencode SendTurn 失败: %v", err)
	}
	waitEventsUntil(t, chOC, 3*time.Second, func(ev core.RunnerEvent) bool {
		if ev.CompactCount != nil || ev.FillRatio != nil {
			t.Fatalf("未发射原生压缩/用量事件的驱动严禁伪造 CompactCount/FillRatio: %+v", ev)
		}
		return ev.Kind == core.RunnerEventTurnDone
	})

	_ = runner.Close(ctx)
}

// TestMockBridgeRunnerFullContractAndRace 验证零外部二进制依赖的 MockBridgeRunner 全套契约与并发安全。
func TestMockBridgeRunnerFullContractAndRace(t *testing.T) {
	mock := NewMockBridgeRunner()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	caps, err := mock.Harnesses(ctx)
	if err != nil || len(caps) != len(KnownHarnesses()) {
		t.Fatalf("MockBridgeRunner.Harnesses() 异常: len=%d err=%v", len(caps), err)
	}

	h1, err := mock.Spawn(ctx, core.SpawnRequest{
		SwarmID:      "sw-mock",
		AgentID:      "m1",
		AgentName:    "claude-worker",
		Role:         core.AgentRoleWorker,
		Harness:      "claude",
		SystemPrompt: "你是测试助手",
	})
	if err != nil {
		t.Fatalf("Mock Spawn 失败: %v", err)
	}
	evCh, err := mock.Events(ctx, h1)
	if err != nil {
		t.Fatalf("Mock Events 失败: %v", err)
	}

	t1, err := mock.SendTurn(ctx, h1, core.TurnRequest{Prompt: "ping"})
	if err != nil {
		t.Fatalf("Mock SendTurn 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 3*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == t1 && ev.Kind == core.RunnerEventTurnDone
	})

	// 验证 SystemPrompt 仅注入首回合
	turns := mock.RecordedTurns("m1")
	if len(turns) != 1 || !strings.Contains(turns[0].Prompt, "你是测试助手") || !strings.Contains(turns[0].Prompt, "ping") {
		t.Fatalf("Mock 首回合未正确拼装 SystemPrompt: %+v", turns)
	}

	// 同驱动 claude -> claude 为 native_session；跨驱动 claude -> codex 为 ground_truth_handoff
	hNative, err := mock.Fork(ctx, core.ForkRequest{
		Source: h1,
		Spawn:  core.SpawnRequest{AgentID: "m2", Harness: "claude"},
	})
	if err != nil || hNative.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("Mock 同驱动 claude Fork 应返回 native_session: h=%+v err=%v", hNative, err)
	}
	hCross, err := mock.Fork(ctx, core.ForkRequest{
		Source:       h1,
		Spawn:        core.SpawnRequest{AgentID: "m3", Harness: "codex"},
		HandoffBrief: "地面真相交接包",
	})
	if err != nil || hCross.ForkMode != core.ForkModeGroundTruthHandoff {
		t.Fatalf("Mock 跨驱动 Fork 应返回 ground_truth_handoff: h=%+v err=%v", hCross, err)
	}

	// CancelTurn 验证
	tCancel, err := mock.SendTurn(ctx, h1, core.TurnRequest{Prompt: "wait_cancel"})
	if err != nil {
		t.Fatalf("Mock SendTurn(wait_cancel) 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 3*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == tCancel && ev.Kind == core.RunnerEventTurnStarted
	})
	if err := mock.CancelTurn(ctx, h1, tCancel); err != nil {
		t.Fatalf("Mock CancelTurn 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 3*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == tCancel && ev.Kind == core.RunnerEventTurnFailed && ev.Error == "aborted"
	})

	// 并发 EmitEvent + 读事件验证 -race 零竞态
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = mock.EmitEvent("m1", core.RunnerEvent{
				Kind:     core.RunnerEventToolCall,
				ToolName: fmt.Sprintf("tool-%d", idx),
			})
		}(i)
	}
	wg.Wait()

	if err := mock.Kill(ctx, h1); err != nil {
		t.Fatalf("Mock Kill 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 3*time.Second, func(ev core.RunnerEvent) bool {
		return ev.Kind == core.RunnerEventExited
	})
}

// TestPublicAPINoLegacyLeak 静态扫描 vnext/driverbridge 全部非测试源码，
// 强守卫公开函数/方法/类型/结构体字段中零出现 pkg/spi、pkg/nervpb 或 internal/drivers 类型。
func TestPublicAPINoLegacyLeak(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("读取当前包目录失败: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		fileAST, err := parser.ParseFile(fset, filepath.Clean(entry.Name()), nil, 0)
		if err != nil {
			t.Fatalf("解析文件 %s 失败: %v", entry.Name(), err)
		}
		forbiddenAliases := make(map[string]string)
		for _, imp := range fileAST.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("解析 import 路径失败: %v", err)
			}
			if strings.Contains(path, "/pkg/spi") || strings.Contains(path, "/pkg/nervpb") || strings.Contains(path, "/internal/drivers") {
				alias := filepath.Base(path)
				if imp.Name != nil && imp.Name.Name != "_" && imp.Name.Name != "." {
					alias = imp.Name.Name
				}
				forbiddenAliases[alias] = path
			}
		}

		checkExpr := func(owner string, expr ast.Expr) {
			if expr == nil {
				return
			}
			ast.Inspect(expr, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				ident, ok := sel.X.(*ast.Ident)
				if !ok {
					return true
				}
				if pkgPath, banned := forbiddenAliases[ident.Name]; banned {
					t.Fatalf("文件 %s 的公开 API %s 违规暴露底层类型 %s.%s（来自 %s）", entry.Name(), owner, ident.Name, sel.Sel.Name, pkgPath)
				}
				return true
			})
		}

		for _, decl := range fileAST.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv != nil {
					for _, f := range d.Recv.List {
						checkExpr(d.Name.Name, f.Type)
					}
				}
				if d.Type.Params != nil {
					for _, f := range d.Type.Params.List {
						checkExpr(d.Name.Name, f.Type)
					}
				}
				if d.Type.Results != nil {
					for _, f := range d.Type.Results.List {
						checkExpr(d.Name.Name, f.Type)
					}
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok || !ts.Name.IsExported() {
						continue
					}
					if st, ok := ts.Type.(*ast.StructType); ok {
						for _, f := range st.Fields.List {
							exportedField := len(f.Names) == 0
							for _, nm := range f.Names {
								if nm.IsExported() {
									exportedField = true
								}
							}
							if exportedField {
								checkExpr(ts.Name.Name, f.Type)
							}
						}
					} else {
						checkExpr(ts.Name.Name, ts.Type)
					}
				}
			}
		}
	}
}

func waitEventsUntil(t *testing.T, ch <-chan core.RunnerEvent, timeout time.Duration, pred func(core.RunnerEvent) bool) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var seen []core.RunnerEvent
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("事件流提前关闭，未等到预期事件，已收到: %+v", seen)
			}
			seen = append(seen, ev)
			if pred(ev) {
				return
			}
		case <-timer.C:
			t.Fatalf("等待事件超时 (%s)，已收到 %d 条事件: %+v", timeout, len(seen), seen)
		}
	}
}

// stubDriver 仅用于包内单测验证 claude/opencode 原生 ForkFromHandoff 路由，不对外导出。
type stubDriver struct {
	name   string
	mu     sync.Mutex
	spawns []spi.SpawnSpec
	forks  []spi.HandoffSpawnSpec
	facts  map[string]*shared.FactBroadcaster
}

func newStubDriver(name string) *stubDriver {
	return &stubDriver{
		name:  name,
		facts: make(map[string]*shared.FactBroadcaster),
	}
}

func (s *stubDriver) Probe(_ context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "stub"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "stub"),
	}
	return shared.BuildCapabilityEvidence(spec, s.name, "1.0.0", "stub", entries), nil
}

func (s *stubDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	s.mu.Lock()
	s.spawns = append(s.spawns, spec)
	s.facts[spec.InstanceID] = shared.NewFactBroadcaster()
	s.mu.Unlock()
	h := spi.Handle{
		DriverName: s.name,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}
	return h, shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     s.name + "-sess-" + spec.InstanceID,
	}), nil
}

func (s *stubDriver) ForkFromHandoff(_ context.Context, key *nervv1.OpKey, spec spi.HandoffSpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	s.mu.Lock()
	s.forks = append(s.forks, spec)
	s.facts[spec.Spawn.InstanceID] = shared.NewFactBroadcaster()
	s.mu.Unlock()
	h := spi.Handle{
		DriverName: s.name,
		InstanceID: spec.Spawn.InstanceID,
		RunEpoch:   spec.Spawn.RunEpoch,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}
	return h, shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     s.name + "-forked-" + spec.Spawn.InstanceID,
	}), nil
}

func (s *stubDriver) Adopt(_ context.Context, key *nervv1.OpKey, _ spi.Endpoint) (spi.AdoptResult, *nervv1.OpResult, error) {
	return spi.AdoptResult{Exclusivity: spi.AdoptUnsupported}, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "unsupported"), nil
}

func (s *stubDriver) Bridge(_ context.Context, key *nervv1.OpKey, _ spi.BridgeHandshake) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "unsupported"), nil
}

func (s *stubDriver) Observe(_ context.Context, loc spi.SessionLocator) (spi.ObserverHandle, error) {
	return spi.ObserverHandle{DriverName: s.name, SessionID: loc.SessionID, ReadOnly: true}, nil
}

func (s *stubDriver) Resume(_ context.Context, key *nervv1.OpKey, _ spi.ResumeSpec) (spi.Handle, *nervv1.OpResult, error) {
	return spi.Handle{}, shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "unsupported"), nil
}

func (s *stubDriver) Close(_ context.Context, h spi.Handle, key *nervv1.OpKey, _ spi.CloseMode) (*nervv1.OpResult, error) {
	s.mu.Lock()
	fb := s.facts[h.InstanceID]
	delete(s.facts, h.InstanceID)
	s.mu.Unlock()
	if fb != nil {
		fb.Emit(spi.DriverFact{Kind: spi.FactProcExited, InstanceID: h.InstanceID, ExitCode: 0})
	}
	return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
	}), nil
}

func (s *stubDriver) SubmitTurn(_ context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	s.mu.Lock()
	fb := s.facts[h.InstanceID]
	s.mu.Unlock()
	if fb == nil {
		return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found"), nil
	}
	tid := spi.TurnID("stub-turn-1")
	fb.Emit(spi.DriverFact{Kind: spi.FactTurnOpened, InstanceID: h.InstanceID, TurnID: tid})
	fb.Emit(spi.DriverFact{Kind: spi.FactSurfaceChunk, InstanceID: h.InstanceID, TurnID: tid, SurfaceChunkKind: "token_delta", SurfacePayload: frame.GetPayload()})
	fb.Emit(spi.DriverFact{Kind: spi.FactTurnClosed, InstanceID: h.InstanceID, TurnID: tid, CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED})
	return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		EffectRef:     string(tid),
	}), nil
}

func (s *stubDriver) Steer(_ context.Context, _ spi.Handle, key *nervv1.OpKey, _ spi.SteerPayload) (*nervv1.OpResult, error) {
	return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "unsupported"), nil
}

func (s *stubDriver) CancelTurn(_ context.Context, _ spi.Handle, key *nervv1.OpKey, turnID spi.TurnID) (*nervv1.OpResult, error) {
	return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     string(turnID),
	}), nil
}

func (s *stubDriver) ListPending(_ context.Context, _ spi.Handle) ([]spi.PendingNativeRequest, error) {
	return nil, nil
}

func (s *stubDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, _ *nervv1.RequestKey, _ spi.PermissionDecision) (*nervv1.OpResult, error) {
	return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "unsupported"), nil
}

func (s *stubDriver) StreamEvents(_ context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	s.mu.Lock()
	fb := s.facts[h.InstanceID]
	s.mu.Unlock()
	if fb == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found")
	}
	return fb.Subscribe(after), nil
}

func (s *stubDriver) Quiesce(_ context.Context, _ spi.Handle) (nervv1.QuiesceState, error) {
	return nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT, nil
}

func (s *stubDriver) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "not found"), nil
}
