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

	"github.com/lose4578/nerv-swarm/internal/drivers/sdk"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/vnext/core"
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
		case strings.HasPrefix(p, "report_env:"):
			keys := strings.Split(strings.TrimPrefix(p, "report_env:"), ",")
			parts := make([]string, 0, len(keys))
			for _, k := range keys {
				val, ok := os.LookupEnv(k)
				if !ok {
					parts = append(parts, k+"=<UNSET>")
				} else {
					parts = append(parts, k+"="+val)
				}
			}
			return "env:" + strings.Join(parts, "|"), "completed"
		case p == "crash_now":
			os.Exit(137)
			return "", "crashed"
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

type recordedPermReply struct {
	reqKey   *nervv1.RequestKey
	decision spi.PermissionDecision
}

// stubDriver 仅用于包内单测验证驱动窄桥路由、权限自动闭环、环境隔离与探针去重，不对外导出。
type stubDriver struct {
	name          string
	probeBinary   string
	probeOverride func(spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error)
	mu            sync.Mutex
	spawns        []spi.SpawnSpec
	forks         []spi.HandoffSpawnSpec
	facts         map[string]*shared.FactBroadcaster
	permReplies   []recordedPermReply
	permReplyCh   chan recordedPermReply
	closeOverride func(h spi.Handle, key *nervv1.OpKey) (*nervv1.OpResult, error)
	spawnSessIDs  map[string]string
	nativeSessIDs map[string]string
}

func newStubDriver(name string) *stubDriver {
	return &stubDriver{
		name:          name,
		probeBinary:   name,
		facts:         make(map[string]*shared.FactBroadcaster),
		permReplyCh:   make(chan recordedPermReply, 32),
		spawnSessIDs:  make(map[string]string),
		nativeSessIDs: make(map[string]string),
	}
}

func (s *stubDriver) NativeSessionID(instanceID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nativeSessIDs[instanceID]
}

func (s *stubDriver) Probe(_ context.Context, spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
	if s.probeOverride != nil {
		return s.probeOverride(spec)
	}
	entries := []*nervv1.CapabilityEntry{
		shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED, "", "stub"),
		shared.CapEntry("Steer", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED, "", "stub"),
	}
	bin := s.probeBinary
	if bin == "" {
		bin = s.name
	}
	return shared.BuildCapabilityEvidence(spec, bin, "1.0.0", "stub", entries), nil
}

func (s *stubDriver) Spawn(_ context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	s.mu.Lock()
	s.spawns = append(s.spawns, spec)
	s.facts[spec.InstanceID] = shared.NewFactBroadcaster()
	effectRef := s.spawnSessIDs[spec.InstanceID]
	if effectRef == "" {
		effectRef = s.name + "-sess-" + spec.InstanceID
	}
	s.mu.Unlock()
	h := spi.Handle{
		DriverName: s.name,
		InstanceID: spec.InstanceID,
		RunEpoch:   spec.RunEpoch,
		Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
	}
	return h, shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
		EffectRef:     effectRef,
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
	override := s.closeOverride
	fb := s.facts[h.InstanceID]
	if override == nil {
		delete(s.facts, h.InstanceID)
	}
	s.mu.Unlock()
	if override != nil {
		return override(h, key)
	}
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

func (s *stubDriver) ForwardPermissionReply(_ context.Context, key *nervv1.OpKey, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) (*nervv1.OpResult, error) {
	rec := recordedPermReply{reqKey: reqKey, decision: decision}
	s.mu.Lock()
	s.permReplies = append(s.permReplies, rec)
	s.mu.Unlock()
	select {
	case s.permReplyCh <- rec:
	default:
	}
	return shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
		EffectRef:     reqKey.GetNativeRequestId(),
	}), nil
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

// TestBridgeRunnerHeadlessPermissionAutoReply 验证 P0-2：
// 1. claude 首次调用 mcp__nerv__recall 自动回 allow_always（即使 ReadOnly=true）；
// 2. agy/acp 在 ReadOnly=true 下对 run_command/外部 MCP 毫秒级回 DENY（选 exact reject_once_id），对 read_file/list_resources(nerv) 回 allow_once；
// 3. ReadOnly=false 可写受管工作区 Worker 自动批准 Bash/Write 工具调用；
// 4. AskUserQuestion / BLOCKED_KIND_QUESTION 自动回 DENY，绝不挂起；
// 5. 真实 sdk 子进程触发 require_permission 在 BridgeRunner 下零死锁完成回合。
func TestBridgeRunnerHeadlessPermissionAutoReply(t *testing.T) {
	claudeStub := newStubDriver("claude")
	agyStub := newStubDriver("antigravity")
	reg := shared.NewRegistry()
	_ = reg.Register("claude", claudeStub)
	_ = reg.Register("antigravity", agyStub)

	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "node-p02"}, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	defer func() { _ = runner.Close(ctx) }()

	// 1. Claude 可写 Worker + Claude 只读会话调用 NERV MCP
	hClaudeRO, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "cl-ro", Harness: "claude", WorkDir: t.TempDir(), ReadOnly: true})
	if err != nil {
		t.Fatalf("Spawn claude(ro) 失败: %v", err)
	}
	hClaudeRW, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "cl-rw", Harness: "claude", WorkDir: t.TempDir(), ReadOnly: false})
	if err != nil {
		t.Fatalf("Spawn claude(rw) 失败: %v", err)
	}
	hAgyRO, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "agy-ro", Harness: "antigravity", WorkDir: t.TempDir(), ReadOnly: true})
	if err != nil {
		t.Fatalf("Spawn antigravity(ro) 失败: %v", err)
	}

	claudeOpts := []*nervv1.PermissionOption{
		{OptionId: "allow_once", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "allow_always", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION},
		{OptionId: "deny", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}
	acpOpts := []*nervv1.PermissionOption{
		{OptionId: "acp_allow_once_id", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "acp_reject_once_id", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}

	waitReply := func(ch <-chan recordedPermReply, wantReqID string) recordedPermReply {
		t.Helper()
		dl := time.After(3 * time.Second)
		for {
			select {
			case r := <-ch:
				if r.reqKey.GetNativeRequestId() == wantReqID {
					return r
				}
			case <-dl:
				t.Fatalf("等待权限自动回送 %s 超时（发生挂起死锁）", wantReqID)
			}
		}
	}

	// 1a. Claude ReadOnly 调 mcp__nerv__recall -> 必须自动批准 allow_always
	claudeStub.mu.Lock()
	fbClaudeRO := claudeStub.facts[hClaudeRO.AgentID]
	fbClaudeRW := claudeStub.facts[hClaudeRW.AgentID]
	claudeStub.mu.Unlock()

	fbClaudeRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hClaudeRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hClaudeRO.AgentID, NativeRequestId: "req-nerv-mcp", RequestGeneration: 1},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "can_use_tool: mcp__nerv__recall",
			RawPayload: []byte(`{"type":"control_request","request_id":"req-nerv-mcp","request":{"subtype":"can_use_tool","tool_name":"mcp__nerv__recall","input":{"uri":"guide://pool"}}}`),
			Options:    claudeOpts,
		},
	})
	r1 := waitReply(claudeStub.permReplyCh, "req-nerv-mcp")
	if r1.decision.OptionID != "allow_always" || r1.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION {
		t.Fatalf("Claude 调 mcp__nerv__recall 应自动批准 allow_always，实际: %+v", r1.decision)
	}

	// 1b. Claude ReadOnly 调 Bash -> 必须立即 DENY
	fbClaudeRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hClaudeRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hClaudeRO.AgentID, NativeRequestId: "req-ro-bash", RequestGeneration: 2},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "can_use_tool: Bash",
			RawPayload: []byte(`{"type":"control_request","request_id":"req-ro-bash","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{"command":"rm -rf x"}}}`),
			Options:    claudeOpts,
		},
	})
	r2 := waitReply(claudeStub.permReplyCh, "req-ro-bash")
	if r2.decision.OptionID != "deny" || r2.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
		t.Fatalf("ReadOnly 会话调 Bash 必须立即 DENY，实际: %+v", r2.decision)
	}

	// 1c. Claude ReadOnly=false 可写 Worker 调 Bash -> 必须自动批准
	fbClaudeRW.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hClaudeRW.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hClaudeRW.AgentID, NativeRequestId: "req-rw-bash", RequestGeneration: 1},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "can_use_tool: Bash",
			RawPayload: []byte(`{"type":"control_request","request_id":"req-rw-bash","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{"command":"go test ./..."}}}`),
			Options:    claudeOpts,
		},
	})
	r3 := waitReply(claudeStub.permReplyCh, "req-rw-bash")
	if r3.decision.OptionID != "allow_always" {
		t.Fatalf("可写 Worker 调 Bash 应自动批准，实际: %+v", r3.decision)
	}

	// 1d. AskUserQuestion -> 即使可写 Worker 也必须 DENY，避免无头卡死
	fbClaudeRW.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hClaudeRW.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hClaudeRW.AgentID, NativeRequestId: "req-ask-q", RequestGeneration: 2},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "can_use_tool: AskUserQuestion",
			RawPayload: []byte(`{"type":"control_request","request_id":"req-ask-q","request":{"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"question":"continue?"}}}`),
			Options:    claudeOpts,
		},
	})
	r4 := waitReply(claudeStub.permReplyCh, "req-ask-q")
	if r4.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
		t.Fatalf("无头会话 AskUserQuestion 必须 DENY，实际: %+v", r4.decision)
	}

	// 2. ACP/Antigravity ReadOnly=true：安全只读命令（ls -la）放行 acp_allow_once_id；危险命令与外部 MCP 回精确 acp_reject_once_id；list_resources(nerv) 回 acp_allow_once_id
	agyStub.mu.Lock()
	fbAgyRO := agyStub.facts[hAgyRO.AgentID]
	agyStub.mu.Unlock()

	fbAgyRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hAgyRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hAgyRO.AgentID, NativeRequestId: "acp-exec-safe", RequestGeneration: 1},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "ls -la",
			RawPayload: []byte(`{"jsonrpc":"2.0","id":"acp-exec-safe","method":"session/request_permission","params":{"toolCall":{"name":"run_command","kind":"execute","rawInput":{"command":"ls -la"}}}}`),
			Options:    acpOpts,
		},
	})
	rAgyExecSafe := waitReply(agyStub.permReplyCh, "acp-exec-safe")
	if rAgyExecSafe.decision.OptionID != "acp_allow_once_id" || rAgyExecSafe.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE {
		t.Fatalf("ACP ReadOnly 下安全只读 run_command(ls -la) 应放行 allow_once，实际: %+v", rAgyExecSafe.decision)
	}

	fbAgyRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hAgyRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hAgyRO.AgentID, NativeRequestId: "acp-exec-deny", RequestGeneration: 2},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "rm -rf /tmp/x",
			RawPayload: []byte(`{"jsonrpc":"2.0","id":"acp-exec-deny","method":"session/request_permission","params":{"toolCall":{"name":"run_command","kind":"execute","rawInput":{"CommandLine":"rm -rf /tmp/x"}}}}`),
			Options:    acpOpts,
		},
	})
	rAgyExecDeny := waitReply(agyStub.permReplyCh, "acp-exec-deny")
	if rAgyExecDeny.decision.OptionID != "acp_reject_once_id" || rAgyExecDeny.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
		t.Fatalf("ACP ReadOnly 下危险 run_command 必须回精确 reject_once OptionID，实际: %+v", rAgyExecDeny.decision)
	}

	fbAgyRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hAgyRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hAgyRO.AgentID, NativeRequestId: "acp-ext-mcp", RequestGeneration: 3},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "MCP Tool drop_db",
			RawPayload: []byte(`{"jsonrpc":"2.0","id":"acp-ext-mcp","method":"session/request_permission","params":{"toolCall":{"name":"call_mcp_tool","kind":"execute","args":{"ServerName":"external","ToolName":"drop_db"}}}}`),
			Options:    acpOpts,
		},
	})
	rAgyExt := waitReply(agyStub.permReplyCh, "acp-ext-mcp")
	if rAgyExt.decision.OptionID != "acp_reject_once_id" {
		t.Fatalf("ACP ReadOnly 下非 nerv 外部 MCP 必须拒绝，实际: %+v", rAgyExt.decision)
	}

	fbAgyRO.Emit(spi.DriverFact{
		Kind:       spi.FactNativeRequestPending,
		InstanceID: hAgyRO.AgentID,
		PendingRequest: &spi.PendingNativeRequest{
			RequestKey: &nervv1.RequestKey{InstanceId: hAgyRO.AgentID, NativeRequestId: "acp-nerv-list", RequestGeneration: 4},
			Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			Summary:    "list_resources(nerv)",
			RawPayload: []byte(`{"jsonrpc":"2.0","id":"acp-nerv-list","method":"session/request_permission","params":{"toolCall":{"name":"list_resources","kind":"other","args":{"ServerName":"nerv"}}}}`),
			Options:    acpOpts,
		},
	})
	rAgyList := waitReply(agyStub.permReplyCh, "acp-nerv-list")
	if rAgyList.decision.OptionID != "acp_allow_once_id" || rAgyList.decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE {
		t.Fatalf("ACP list_resources(nerv) 应自动批准 acp_allow_once_id，实际: %+v", rAgyList.decision)
	}

	// 3. 真实 sdk 子进程端到端验证：触发 require_permission 绝不死锁并快速完成回合
	realRunner := newRealSDKBridgeRunner(t, false)
	hSDK, err := realRunner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-perm",
		AgentID:   "ag-sdk-perm",
		AgentName: "sdk-worker",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
		ReadOnly:  false,
	})
	if err != nil {
		t.Fatalf("Spawn real sdk 失败: %v", err)
	}
	evCh, err := realRunner.Events(ctx, hSDK)
	if err != nil {
		t.Fatalf("订阅 real sdk Events 失败: %v", err)
	}
	turnID, err := realRunner.SendTurn(ctx, hSDK, core.TurnRequest{Prompt: "require_permission:req-headless-e2e"})
	if err != nil {
		t.Fatalf("SendTurn(require_permission) 失败: %v", err)
	}
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.TurnID == turnID && ev.Kind == core.RunnerEventTurnDone
	})
}

// TestHarnessEnvFileAndIsolationWithLoopbackNoProxy 验证 P0-4：
// 1. LoadHarnessEnvFile 对缺失文件返回空 map+nil，对非法 JSON 明确报错，对合法 JSON 正确归一化；
// 2. Spawn/Fork 按 Harness 精准施加 Unset 与 Set，且强制合并 NO_PROXY/no_proxy 包含 127.0.0.1,localhost,::1；
// 3. 经独立 nerv-swarm holder 启动真实子进程时，Unset 的父进程代理/密钥变量被真正 os.Unsetenv 移除且无 marker 泄漏。
func TestHarnessEnvFileAndIsolationWithLoopbackNoProxy(t *testing.T) {
	// 1. LoadHarnessEnvFile 缺失/非法/合法三态校验
	missingMap, err := LoadHarnessEnvFile(filepath.Join(t.TempDir(), "not-exists.json"))
	if err != nil || len(missingMap) != 0 {
		t.Fatalf("不存在的 HarnessEnv 文件应返回空 map+nil，实际: map=%+v err=%v", missingMap, err)
	}
	badPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badPath, []byte(`{"claude": {invalid json`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHarnessEnvFile(badPath); err == nil {
		t.Fatalf("非法 JSON 配置文件必须明确报错")
	}

	goodPath := filepath.Join(t.TempDir(), "harness-env.json")
	goodJSON := `{
		"Claude": {
			"unset": ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"]
		},
		"codex": {
			"set": {
				"HTTP_PROXY": "http://127.0.0.1:17848",
				"HTTPS_PROXY": "http://127.0.0.1:17848"
			},
			"unset": ["OPENAI_API_KEY", "OPENAI_API_BASE", "NO_PROXY"]
		}
	}`
	if err := os.WriteFile(goodPath, []byte(goodJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	envCfg, err := LoadHarnessEnvFile(goodPath)
	if err != nil {
		t.Fatalf("解析合法 HarnessEnv 文件失败: %v", err)
	}
	if len(envCfg["claude"].Unset) != 6 || envCfg["codex"].Set["HTTP_PROXY"] != "http://127.0.0.1:17848" {
		t.Fatalf("LoadHarnessEnvFile 解析结果不符: %+v", envCfg)
	}

	// 2. Stub 校验 Spawn/Fork 环境组装与强制 NO_PROXY/no_proxy
	t.Setenv("NO_PROXY", "corp.internal")
	t.Setenv("no_proxy", "intra.local")

	claudeStub := newStubDriver("claude")
	codexStub := newStubDriver("codex")
	reg := shared.NewRegistry()
	_ = reg.Register("claude", claudeStub)
	_ = reg.Register("codex", codexStub)

	runner := newBridgeRunnerWithRegistry(Config{
		OwnerID:    "local",
		NodeID:     "node-env",
		ExtraEnv:   map[string]string{"http_proxy": "socks5://127.0.0.1:17846", "OPENAI_API_KEY": "sk-global"},
		HarnessEnv: envCfg,
	}, reg)
	ctx := context.Background()

	hClaude, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "cl-env", Harness: "claude", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn claude 失败: %v", err)
	}
	if _, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "cx-env", Harness: "codex", WorkDir: t.TempDir()}); err != nil {
		t.Fatalf("Spawn codex 失败: %v", err)
	}
	if _, err := runner.Fork(ctx, core.ForkRequest{
		Source: hClaude,
		Spawn:  core.SpawnRequest{AgentID: "cl-env-fork", Harness: "claude", WorkDir: t.TempDir()},
	}); err != nil {
		t.Fatalf("Fork claude 失败: %v", err)
	}

	clEnv := claudeStub.spawns[0].ExtraEnv
	if clEnv["http_proxy"] != "" || clEnv["HTTP_PROXY"] != "" {
		t.Fatalf("claude Unset 应清空代理变量，实际: http_proxy=%q HTTP_PROXY=%q", clEnv["http_proxy"], clEnv["HTTP_PROXY"])
	}
	for _, want := range []string{"corp.internal", "127.0.0.1", "localhost", "::1"} {
		if !strings.Contains(clEnv["NO_PROXY"], want) {
			t.Fatalf("claude NO_PROXY 缺少 %q: %q", want, clEnv["NO_PROXY"])
		}
	}
	for _, want := range []string{"intra.local", "127.0.0.1", "localhost", "::1"} {
		if !strings.Contains(clEnv["no_proxy"], want) {
			t.Fatalf("claude no_proxy 缺少 %q: %q", want, clEnv["no_proxy"])
		}
	}

	cxEnv := codexStub.spawns[0].ExtraEnv
	if cxEnv["HTTP_PROXY"] != "http://127.0.0.1:17848" || cxEnv["OPENAI_API_KEY"] != "" {
		t.Fatalf("codex 隔离环境不符: HTTP_PROXY=%q OPENAI_API_KEY=%q", cxEnv["HTTP_PROXY"], cxEnv["OPENAI_API_KEY"])
	}
	// 即使配置把 NO_PROXY 写进了 unset，也必须强制保留回环 127.0.0.1,localhost,::1
	for _, want := range []string{"127.0.0.1", "localhost", "::1"} {
		if !strings.Contains(cxEnv["NO_PROXY"], want) || !strings.Contains(cxEnv["no_proxy"], want) {
			t.Fatalf("codex 必须强制保留回环 NO_PROXY/no_proxy，实际 NO_PROXY=%q no_proxy=%q", cxEnv["NO_PROXY"], cxEnv["no_proxy"])
		}
	}

	forkEnv := claudeStub.forks[0].Spawn.ExtraEnv
	if forkEnv["http_proxy"] != "" || !strings.Contains(forkEnv["NO_PROXY"], "127.0.0.1") {
		t.Fatalf("Fork 同样必须施加 HarnessEnv 与回环 NO_PROXY: %+v", forkEnv)
	}

	// 3. 真实 detached holder 子进程端到端验证：父进程 OPENAI_API_KEY 与 http_proxy 必须被真正 os.Unsetenv 移除
	t.Setenv("OPENAI_API_KEY", "sk-parent-must-be-unset")
	t.Setenv("http_proxy", "socks5://127.0.0.1:17846")

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	realRunner, err := NewBridgeRunner(Config{
		StateDir:     t.TempDir(),
		OwnerID:      "local",
		NodeID:       "node-holder-env",
		HolderBinary: exe,
		SDKBinary:    exe,
		ExtraEnv:     map[string]string{envBridgeTestSDKWorker: "1"},
		HarnessEnv: map[string]HarnessEnvSpec{
			"sdk": {
				Set:   map[string]string{"HTTP_PROXY": "http://127.0.0.1:17848"},
				Unset: []string{"OPENAI_API_KEY", "http_proxy"},
			},
		},
	})
	if err != nil {
		t.Fatalf("创建 detached holder BridgeRunner 失败: %v", err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = realRunner.Close(c)
	})

	runCtx, runCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer runCancel()
	hReal, err := realRunner.Spawn(runCtx, core.SpawnRequest{
		SwarmID:   "sw-env-real",
		AgentID:   "ag-sdk-env-real",
		AgentName: "sdk-env",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
		UseHolder: true,
	})
	if err != nil {
		t.Fatalf("Spawn detached sdk 失败: %v", err)
	}
	evCh, err := realRunner.Events(runCtx, hReal)
	if err != nil {
		t.Fatalf("订阅 Events 失败: %v", err)
	}
	turnID, err := realRunner.SendTurn(runCtx, hReal, core.TurnRequest{
		Prompt: "report_env:OPENAI_API_KEY,http_proxy,HTTP_PROXY,NO_PROXY,no_proxy," + envUnsetKeysMarker,
	})
	if err != nil {
		t.Fatalf("SendTurn(report_env) 失败: %v", err)
	}
	var envLine string
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		if ev.TurnID == turnID && ev.Kind == core.RunnerEventOutputDelta && strings.Contains(ev.Text, "env:") {
			envLine = ev.Text
			return true
		}
		return false
	})
	for _, must := range []string{
		"OPENAI_API_KEY=<UNSET>",
		"http_proxy=<UNSET>",
		"HTTP_PROXY=http://127.0.0.1:17848",
		envUnsetKeysMarker + "=<UNSET>",
		"127.0.0.1",
		"localhost",
		"::1",
	} {
		if !strings.Contains(envLine, must) {
			t.Fatalf("独立 holder 子进程环境变量校验失败，缺少 %q，实际: %q", must, envLine)
		}
	}
}

// TestHarnessesHonestProbeAndDeduplication 验证 P0-6 与 P1-1a：
// 1. Config.SDKBinary 为空时 sdk 诚实返回 Available=false；
// 2. codex 在 RLIMIT_AS 不达标时诚实返回 Available=false，达标时返回 Available=true；
// 3. acp 与 antigravity 同指向 agy 且 antigravity 可用时，acp 诚实标 Available=false；指向不同二进制时各自保留可用。
func TestHarnessesHonestProbeAndDeduplication(t *testing.T) {
	makeReg := func(acpBin string) spi.DriverRegistry {
		reg := shared.NewRegistry()
		acpStub := newStubDriver("acp")
		acpStub.probeBinary = acpBin
		agyStub := newStubDriver("antigravity")
		agyStub.probeBinary = "agy"
		_ = reg.Register("acp", acpStub)
		_ = reg.Register("antigravity", agyStub)
		_ = reg.Register("codex", newStubDriver("codex"))
		_ = reg.Register("sdk", newStubDriver("sdk"))
		return reg
	}

	ctx := context.Background()

	// 场景 1：无 SDKBinary + RLIMIT_AS 不达标 + acp/antigravity 同指 agy
	r1 := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n1", SDKBinary: ""}, makeReg("agy"))
	r1.codexRlimitCheck = func() error { return errors.New("RLIMIT_AS 过低") }
	caps1, err := r1.Harnesses(ctx)
	if err != nil {
		t.Fatalf("Harnesses() 失败: %v", err)
	}
	byName1 := make(map[string]core.HarnessCapability, len(caps1))
	for _, c := range caps1 {
		byName1[c.Name] = c
	}
	if byName1["sdk"].Available {
		t.Fatalf("SDKBinary 为空时 sdk 必须返回 Available=false: %+v", byName1["sdk"])
	}
	if byName1["sdk"].UnavailableReason != "未配置 sdk worker 二进制" {
		t.Fatalf("sdk 不可用原因不匹配: got=%q", byName1["sdk"].UnavailableReason)
	}
	if byName1["codex"].Available {
		t.Fatalf("RLIMIT_AS 不达标时 codex 必须返回 Available=false: %+v", byName1["codex"])
	}
	if byName1["codex"].UnavailableReason != "RLIMIT_AS 过低" {
		t.Fatalf("codex 不可用原因应保留 codexRlimitCheck 错误，实际: %q", byName1["codex"].UnavailableReason)
	}
	if !byName1["antigravity"].Available {
		t.Fatalf("antigravity 应保留 Available=true: %+v", byName1["antigravity"])
	}
	if byName1["antigravity"].UnavailableReason != "" {
		t.Fatalf("可用驱动不应填充 UnavailableReason，实际: %q", byName1["antigravity"].UnavailableReason)
	}
	if byName1["acp"].Available {
		t.Fatalf("acp 与可用 antigravity 同指 agy 时必须去重标 Available=false: %+v", byName1["acp"])
	}
	if byName1["acp"].UnavailableReason != "已由原生 antigravity 驱动接管（同一二进制）" {
		t.Fatalf("acp 去重不可用原因不匹配: got=%q", byName1["acp"].UnavailableReason)
	}

	// 场景 2：有 SDKBinary + RLIMIT_AS 达标 + acp 指向独立 codex-acp 二进制 -> 全部真实可用
	r2 := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n2", SDKBinary: "/usr/bin/nerv-sdk-worker"}, makeReg("codex-acp"))
	r2.codexRlimitCheck = func() error { return nil }
	caps2, err := r2.Harnesses(ctx)
	if err != nil {
		t.Fatalf("Harnesses() 失败: %v", err)
	}
	byName2 := make(map[string]core.HarnessCapability, len(caps2))
	for _, c := range caps2 {
		byName2[c.Name] = c
	}
	for _, name := range []string{"sdk", "codex", "antigravity", "acp"} {
		if !byName2[name].Available {
			t.Fatalf("场景 2 下 %s 应为 Available=true，实际: %+v", name, byName2[name])
		}
		if byName2[name].UnavailableReason != "" {
			t.Fatalf("场景 2 下可用驱动 %s 不应携带 UnavailableReason，实际: %q", name, byName2[name].UnavailableReason)
		}
	}

	// 场景 3：二进制未安装/探活未通过时的 UnavailableReason 兜底与具体错误保留
	reg3 := shared.NewRegistry()
	claudeMissing := newStubDriver("claude")
	claudeMissing.probeOverride = func(spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", "claude -p stream-json 受管派生"),
		}
		return shared.BuildCapabilityEvidence(spec, "claude", "not-installed", "stream-json", entries), nil
	}
	piMissing := newStubDriver("pi")
	piMissing.probeOverride = func(spec spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
		entries := []*nervv1.CapabilityEntry{
			shared.CapEntry("Spawn", nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED, "", "二进制 pi 未安装"),
		}
		return shared.BuildCapabilityEvidence(spec, "pi", "not-installed", "rpc", entries), nil
	}
	dshNilEv := newStubDriver("dsh")
	dshNilEv.probeOverride = func(_ spi.ProbeSpec) (*nervv1.CapabilityEvidence, error) {
		return nil, nil
	}
	_ = reg3.Register("claude", claudeMissing)
	_ = reg3.Register("pi", piMissing)
	_ = reg3.Register("dsh", dshNilEv)

	r3 := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n3"}, reg3)
	caps3, err := r3.Harnesses(ctx)
	if err != nil {
		t.Fatalf("场景 3 Harnesses() 失败: %v", err)
	}
	byName3 := make(map[string]core.HarnessCapability, len(caps3))
	for _, c := range caps3 {
		byName3[c.Name] = c
	}
	if byName3["claude"].Available || byName3["claude"].UnavailableReason != "CLI 未安装或不可执行" {
		t.Fatalf("无具体错误说明的未安装驱动应填默认中文原因，实际: %+v", byName3["claude"])
	}
	if byName3["pi"].Available || byName3["pi"].UnavailableReason != "二进制 pi 未安装" {
		t.Fatalf("已有具体错误说明的未安装驱动应保留原说明，实际: %+v", byName3["pi"])
	}
	if byName3["dsh"].Available || byName3["dsh"].UnavailableReason != "CLI 未安装或不可执行" {
		t.Fatalf("空 CapabilityEvidence 应填默认中文原因，实际: %+v", byName3["dsh"])
	}
}

// TestBridgeRunnerCleanupExitedSessionAndKillEOF 验证 P1-4a：
// 1. 会话发出 FactProcExited 后自动从 BridgeRunner.sessions 摘除，Close() 返回 nil；
// 2. Kill 遇到 holder 客户端连接已关闭: EOF（OUTCOME_STATUS_UNKNOWN）时视为已终止并摘除，Close() 返回 nil；
// 3. 真实 sdk 子进程异常退出（crash_now）后 Close() 返回 nil，无伪失败报错。
func TestBridgeRunnerCleanupExitedSessionAndKillEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. FactProcExited 自动清理 + Kill 遇到 holder EOF 返回 nil
	stub := newStubDriver("antigravity")
	reg := shared.NewRegistry()
	_ = reg.Register("antigravity", stub)
	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-eof"}, reg)

	hExited, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-exited", Harness: "antigravity", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn ag-exited 失败: %v", err)
	}
	stub.mu.Lock()
	fbExited := stub.facts[hExited.AgentID]
	stub.mu.Unlock()
	fbExited.Emit(spi.DriverFact{Kind: spi.FactProcExited, InstanceID: hExited.AgentID, SignalName: "SIGKILL"})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		runner.mu.RLock()
		_, stillThere := runner.sessions[hExited.AgentID]
		runner.mu.RUnlock()
		if !stillThere {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	runner.mu.RLock()
	_, stillThere := runner.sessions[hExited.AgentID]
	runner.mu.RUnlock()
	if stillThere {
		t.Fatalf("收到 FactProcExited 后应自动从 BridgeRunner.sessions 摘除")
	}

	// 2. 模拟尚未收到退出事件前即调用 Kill/Close，驱动返回 holder 客户端连接已关闭: EOF
	hEOF, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-eof", Harness: "antigravity", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn ag-eof 失败: %v", err)
	}
	stub.mu.Lock()
	stub.closeOverride = func(_ spi.Handle, key *nervv1.OpKey) (*nervv1.OpResult, error) {
		return shared.NewUnknownResult(key, "发送 SIGTERM 至 holder 失败（控制连接可能失效或被抢占）: holder 客户端连接已关闭: EOF"), nil
	}
	stub.mu.Unlock()

	if err := runner.Close(ctx); err != nil {
		t.Fatalf("遇到 holder EOF 时 BridgeRunner.Close 不应返回伪失败，实际: %v", err)
	}
	runner.mu.RLock()
	_, eofLeft := runner.sessions[hEOF.AgentID]
	runner.mu.RUnlock()
	if eofLeft {
		t.Fatalf("Kill 遇到 holder EOF 后应已从 BridgeRunner.sessions 摘除")
	}

	// 3. 真实 sdk 子进程主动异常退出后，BridgeRunner.Close() 必须干净返回 nil
	realRunner := newRealSDKBridgeRunner(t, false)
	hCrash, err := realRunner.Spawn(ctx, core.SpawnRequest{
		SwarmID:   "sw-crash",
		AgentID:   "ag-sdk-crash",
		AgentName: "victim",
		Role:      core.AgentRoleWorker,
		Harness:   "sdk",
		WorkDir:   t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Spawn real sdk(crash) 失败: %v", err)
	}
	evCh, err := realRunner.Events(ctx, hCrash)
	if err != nil {
		t.Fatalf("订阅 crash 事件流失败: %v", err)
	}
	_, _ = realRunner.SendTurn(ctx, hCrash, core.TurnRequest{Prompt: "crash_now"})
	waitEventsUntil(t, evCh, 5*time.Second, func(ev core.RunnerEvent) bool {
		return ev.Kind == core.RunnerEventExited
	})
	if err := realRunner.Close(ctx); err != nil {
		t.Fatalf("子进程崩溃退出后 BridgeRunner.Close() 应返回 nil，实际: %v", err)
	}
}

// TestBridgeRunnerClaudeLateRealSessionIDForHandleAndFork 验证 P1-3 窄桥侧协同：
// Spawn 阶段先返回临时 instanceID，首回合收到真实 UUID 后，SessionHandle 与 Fork 自动解析并使用真实 UUID。
func TestBridgeRunnerClaudeLateRealSessionIDForHandleAndFork(t *testing.T) {
	claudeStub := newStubDriver("claude")
	claudeStub.spawnSessIDs["ag-cl-late"] = "ag-cl-late"
	claudeStub.nativeSessIDs["ag-cl-late"] = "ag-cl-late"

	reg := shared.NewRegistry()
	_ = reg.Register("claude", claudeStub)
	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-p13"}, reg)
	ctx := context.Background()

	initialHandle, err := runner.Spawn(ctx, core.SpawnRequest{
		AgentID: "ag-cl-late",
		Harness: "claude",
		WorkDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("Spawn claude 失败: %v", err)
	}
	if initialHandle.SessionID != "ag-cl-late" {
		t.Fatalf("初始占位 SessionID 期望 ag-cl-late，实际 %q", initialHandle.SessionID)
	}

	// 模拟首回合后驱动观测到真实 UUID
	realUUID := "f926ecf7-55ba-4c14-b3f4-4a892ae7b1ce"
	claudeStub.mu.Lock()
	claudeStub.nativeSessIDs["ag-cl-late"] = realUUID
	claudeStub.mu.Unlock()

	latestHandle, err := runner.SessionHandle("ag-cl-late")
	if err != nil {
		t.Fatalf("SessionHandle 查询失败: %v", err)
	}
	if latestHandle.SessionID != realUUID {
		t.Fatalf("SessionHandle 应返回刷新后的真实 UUID %q，实际 %q", realUUID, latestHandle.SessionID)
	}

	// 即便调用方仍拿着旧 initialHandle 发起 Fork，BridgeRunner 也必须自动用真实 UUID 透传给 ForkFromHandoff
	forked, err := runner.Fork(ctx, core.ForkRequest{
		Source: initialHandle,
		Spawn:  core.SpawnRequest{AgentID: "ag-cl-forked", Harness: "claude", WorkDir: t.TempDir()},
	})
	if err != nil || forked.ForkMode != core.ForkModeNativeSession {
		t.Fatalf("Fork 失败: h=%+v err=%v", forked, err)
	}
	if len(claudeStub.forks) != 1 || claudeStub.forks[0].Handoff.GetSourceAgentId() != realUUID {
		t.Fatalf("ForkFromHandoff 必须收到真实 UUID %q，实际: %+v", realUUID, claudeStub.forks)
	}
	_ = runner.Close(ctx)
}

// TestBridgeRunnerACPUsageAndFatalErrorTranslation 验证 P2-2 与 P1-2b 经 BridgeRunner 端到端翻译。
func TestBridgeRunnerACPUsageAndFatalErrorTranslation(t *testing.T) {
	agyStub := newStubDriver("antigravity")
	reg := shared.NewRegistry()
	_ = reg.Register("antigravity", agyStub)
	runner := newBridgeRunnerWithRegistry(Config{OwnerID: "local", NodeID: "n-agy"}, reg)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	defer func() { _ = runner.Close(ctx) }()

	h, err := runner.Spawn(ctx, core.SpawnRequest{AgentID: "ag-agy-1", Harness: "antigravity", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("Spawn antigravity 失败: %v", err)
	}
	evCh, err := runner.Events(ctx, h)
	if err != nil {
		t.Fatalf("Events 失败: %v", err)
	}

	agyStub.mu.Lock()
	fb := agyStub.facts[h.AgentID]
	agyStub.mu.Unlock()

	fb.Emit(spi.DriverFact{
		Kind:          spi.DriverFactUsage,
		InstanceID:    h.AgentID,
		TurnID:        "acp-turn-1",
		InputTokens:   14396,
		ContextWindow: 1048576,
	})
	fb.Emit(spi.DriverFact{
		Kind:        spi.FactTurnClosed,
		InstanceID:  h.AgentID,
		TurnID:      "acp-turn-1",
		CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED,
		ErrorDetail: "⚠ failed to construct executor: plan model not specified",
	})

	sawUsage, sawFailed := false, false
	wantRatio := float64(14396) / float64(1048576)
	waitEventsUntil(t, evCh, 3*time.Second, func(ev core.RunnerEvent) bool {
		if ev.Kind == core.RunnerEventUsage && ev.FillRatio != nil {
			diff := *ev.FillRatio - wantRatio
			if diff < 0 {
				diff = -diff
			}
			if diff < 1e-9 {
				sawUsage = true
			}
		}
		if ev.Kind == core.RunnerEventTurnFailed && strings.Contains(ev.Error, "failed to construct executor") {
			sawFailed = true
		}
		return sawUsage && sawFailed
	})
}
