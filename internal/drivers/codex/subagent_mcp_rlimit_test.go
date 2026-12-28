package codex

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/shared"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// TestCodexSubagentThreadIsolation 验证非主线程 threadId / thread_id 通知全部被隔离，绝不污染正文或提前关闭主线程回合，且兼容缺省 threadId 旧帧。
func TestCodexSubagentThreadIsolation(t *testing.T) {
	sess := &codexSession{
		instanceID:  "inst-codex-subagent",
		runEpoch:    1,
		connEpoch:   1,
		threadID:    "thread-main-001",
		openedTurns: make(map[spi.TurnID]bool),
		pending:     make(map[string]*pendingApproval),
		facts:       shared.NewFactBroadcaster(),
	}
	stream := sess.subscribe(0)
	defer func() { _ = stream.Close() }()

	push := func(offset uint64, obj any) {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		sess.handleDownstreamFrame(&holderv1.DownstreamEventFrame{Offset: offset, Payload: raw})
	}

	// 1. 主线程回合启动
	push(1, map[string]any{
		"method": "turn/started",
		"params": map[string]any{
			"threadId": "thread-main-001",
			"turn":     map[string]any{"id": "turn-main-1"},
		},
	})

	// 2. 注入整套内部子代理线程通知（涵盖 camelCase threadId 与 snake_case thread_id），全部应被忽略
	push(2, map[string]any{
		"method": "turn/started",
		"params": map[string]any{
			"threadId": "thread-sub-999",
			"turn":     map[string]any{"id": "turn-sub-1"},
		},
	})
	push(3, map[string]any{
		"method": "item/reasoning/textDelta",
		"params": map[string]any{"threadId": "thread-sub-999", "delta": "子代理思考不应泄露"},
	})
	push(4, map[string]any{
		"method": "item/reasoning/summaryTextDelta",
		"params": map[string]any{"threadId": "thread-sub-999", "delta": "子代理摘要不应泄露"},
	})
	push(5, map[string]any{
		"method": "item/agentMessage/delta",
		"params": map[string]any{"threadId": "thread-sub-999", "delta": "I couldn't retrieve node status"},
	})
	push(6, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thread-sub-999",
			"item":     map[string]any{"type": "agentMessage", "text": "子代理完整回复不应泄露"},
		},
	})
	push(7, map[string]any{
		"method": "item/commandExecution/outputDelta",
		"params": map[string]any{"threadId": "thread-sub-999", "delta": "subagent cmd out"},
	})
	push(8, map[string]any{
		"method": "item/fileChange/outputDelta",
		"params": map[string]any{"thread_id": "thread-sub-888", "delta": "subagent diff"},
	})
	push(9, map[string]any{
		"method": "error",
		"params": map[string]any{
			"threadId":  "thread-sub-999",
			"turnId":    "turn-sub-1",
			"willRetry": false,
			"error":     map[string]any{"message": "subagent error"},
		},
	})
	push(10, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{
			"threadId": "thread-sub-999",
			"turn": map[string]any{
				"id":     "turn-sub-1",
				"status": "failed",
				"error":  map[string]any{"message": "subagent failed"},
			},
		},
	})
	push(11, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{
			"thread_id": "thread-sub-888",
			"turn":      map[string]any{"id": "turn-sub-2", "status": "completed"},
		},
	})

	// 确认主线程状态完全未被子代理污染
	sess.stateMu.Lock()
	activeTurn := sess.activeTurnID
	emittedText := sess.turnEmittedText
	subOpened := sess.openedTurns["turn-sub-1"]
	sess.stateMu.Unlock()
	if activeTurn != "turn-main-1" || emittedText || subOpened {
		t.Fatalf("子代理事件污染了主线程状态: activeTurn=%q emittedText=%v subOpened=%v", activeTurn, emittedText, subOpened)
	}

	// 3. 兼容未携带 threadId 的旧 mock 帧仍可被主线程消费，且主线程非流式 item/completed 兜底未被子代理 delta 抑制
	push(12, map[string]any{
		"method": "item/reasoning/textDelta",
		"params": map[string]any{"delta": "兼容旧帧思考"},
	})
	push(13, map[string]any{
		"method": "item/completed",
		"params": map[string]any{
			"threadId": "thread-main-001",
			"item":     map[string]any{"type": "agentMessage", "text": "主线程最终结论"},
		},
	})
	push(14, map[string]any{
		"method": "turn/completed",
		"params": map[string]any{
			"threadId": "thread-main-001",
			"turn":     map[string]any{"id": "turn-main-1", "status": "completed"},
		},
	})

	var facts []spi.DriverFact
	for range 4 {
		select {
		case f := <-stream.Events():
			facts = append(facts, f)
		case <-time.After(time.Second):
			t.Fatalf("等待主线程事实超时，仅收到 %d 条: %+v", len(facts), facts)
		}
	}
	select {
	case extra := <-stream.Events():
		t.Fatalf("不应收到多余子代理事实事件: %+v", extra)
	default:
	}

	if facts[0].Kind != spi.FactTurnOpened || facts[0].TurnID != "turn-main-1" {
		t.Fatalf("第 1 条事件应为主回合开启，实际: %+v", facts[0])
	}
	if facts[1].Kind != spi.FactSurfaceChunk || facts[1].SurfaceChunkKind != "reasoning_delta" || string(facts[1].SurfacePayload) != "兼容旧帧思考" {
		t.Fatalf("第 2 条事件应为兼容旧帧推理块，实际: %+v", facts[1])
	}
	if facts[2].Kind != spi.FactSurfaceChunk || facts[2].SurfaceChunkKind != "token_delta" || string(facts[2].SurfacePayload) != "主线程最终结论" {
		t.Fatalf("第 3 条事件应为主线程正文块，实际: %+v", facts[2])
	}
	if facts[3].Kind != spi.FactTurnClosed || facts[3].TurnID != "turn-main-1" || facts[3].CloseReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("第 4 条事件应为主回合正常关闭，实际: %+v", facts[3])
	}
}

// TestCodex_AutoWorkspaceMCPApprovalConfig 验证 AUTO_WORKSPACE / FULL_AUTO 下注入官方 mcp_servers.nerv.default_tools_approval_mode="approve"，而 ASK / READ_ONLY 与无 MCP 场景不误注入。
func TestCodex_AutoWorkspaceMCPApprovalConfig(t *testing.T) {
	const mcpURL = "http://127.0.0.1:33273/a/tok/mcp/v1/worker"
	const approveArg = `mcp_servers.nerv.default_tools_approval_mode="approve"`

	cases := []struct {
		name        string
		mode        nervv1alpha1.PermissionMode
		mcpURL      string
		wantURL     bool
		wantApprove bool
	}{
		{"AUTO_WORKSPACE+MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, mcpURL, true, true},
		{"FULL_AUTO+MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, mcpURL, true, true},
		{"ASK+MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, mcpURL, true, false},
		{"READ_ONLY+MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, mcpURL, true, false},
		{"UNSPECIFIED+MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, mcpURL, true, false},
		{"AUTO_WORKSPACE_NO_MCP", nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, "", false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hs := buildHolderSpawnSpec(spi.SpawnSpec{
				InstanceID:     "inst-mcp-cfg",
				McpEndpointURL: tc.mcpURL,
				PermissionMode: tc.mode,
			}, 1)
			args := hs.GetArgs()
			hasURL := slices.Contains(args, `mcp_servers.nerv.url="`+mcpURL+`"`)
			hasApprove := slices.Contains(args, approveArg)
			if hasURL != tc.wantURL {
				t.Fatalf("mcp_servers.nerv.url 参数存在性不符: got=%v want=%v args=%v", hasURL, tc.wantURL, args)
			}
			if hasApprove != tc.wantApprove {
				t.Fatalf("default_tools_approval_mode=\"approve\" 存在性不符: got=%v want=%v args=%v", hasApprove, tc.wantApprove, args)
			}
		})
	}
}

// TestCodex_AddressSpaceLimitPreflight 验证 RLIMIT_AS 阈值判断及 Spawn 预检拦截与放行行为。
func TestCodex_AddressSpaceLimitPreflight(t *testing.T) {
	// 1. 阈值边界：cs8000d 实机 1050000000 KiB 与 1600 GiB - 1 必须拒绝，1600 GiB / unlimited / 不支持平台必须放行
	cs8000dBytes := uint64(1050000000) * 1024
	if err := validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: cs8000dBytes}); err == nil {
		t.Fatal("1050000000 KiB (1.001 TiB) 应被拒绝")
	} else {
		msg := err.Error()
		for _, kw := range []string{"RLIMIT_AS", "1.5 TiB", "ulimit -v", "/etc/security/limits.conf", "h2 BrokenPipe"} {
			if !strings.Contains(msg, kw) {
				t.Fatalf("预检错误信息缺少关键诊断指引 %q: %s", kw, msg)
			}
		}
	}
	if err := validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: MinCodexAddressSpaceBytes - 1}); err == nil {
		t.Fatal("低于 1600 GiB 边界应被拒绝")
	}
	if err := validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: MinCodexAddressSpaceBytes}); err != nil {
		t.Fatalf("达到 1600 GiB 边界应放行，实际错误: %v", err)
	}
	if err := validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: true}); err != nil {
		t.Fatalf("unlimited 应放行，实际错误: %v", err)
	}
	if err := validateAddressSpaceLimit(AddressSpaceLimit{Supported: false}); err != nil {
		t.Fatalf("不支持 RLIMIT_AS 的平台应放行，实际错误: %v", err)
	}

	// 2. Spawn 预检拦截：受限 RLIMIT_AS 下直接拒绝，绝不启动外部进程
	dir := t.TempDir()
	marker := filepath.Join(dir, "must-not-run")
	trapBin := filepath.Join(dir, "trap-codex")
	if err := os.WriteFile(trapBin, []byte("#!/bin/sh\ntouch "+marker+"\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	drvBlocked := New(
		WithStateRootDir(t.TempDir()),
		WithAddressSpaceChecker(func() error {
			return validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: cs8000dBytes})
		}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	opKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-rlimit-deny"}
	_, res, err := drvBlocked.Spawn(ctx, opKey, spi.SpawnSpec{
		InstanceID: "codex-rlimit-deny",
		RunEpoch:   1,
		Binary:     trapBin,
	})
	if err == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("RLIMIT_AS 受限时 Spawn 应直接返回错误并拒绝: res=%+v err=%v", res, err)
	}
	if !strings.Contains(err.Error(), "RLIMIT_AS") || !strings.Contains(res.GetReason(), "ulimit -v") {
		t.Fatalf("Spawn 拒绝原因应携带完整 RLIMIT_AS 修复指引: err=%v reason=%q", err, res.GetReason())
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatal("RLIMIT_AS 预检失败后不应拉起子进程")
	}

	// 3. unlimited 放行：允许正常进入 Spawn 流程并完成握手
	okBin := filepath.Join(dir, "ok-codex")
	okScript := `#!/bin/sh
exec python3 -u -c '
import sys, json
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    m = msg.get("method", "")
    mid = msg.get("id")
    if m == "initialize":
        print(json.dumps({"id": mid, "result": {"userAgent": "mock-codex/0.180.0"}}), flush=True)
    elif m == "thread/start":
        print(json.dumps({"id": mid, "result": {"thread": {"id": "thr-rlimit-ok"}}}), flush=True)
'
`
	if err := os.WriteFile(okBin, []byte(okScript), 0o755); err != nil {
		t.Fatal(err)
	}
	drvAllowed := New(
		WithStateRootDir(t.TempDir()),
		WithAddressSpaceChecker(func() error {
			return validateAddressSpaceLimit(AddressSpaceLimit{Supported: true, Unlimited: true})
		}),
	)
	h, okRes, okErr := drvAllowed.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-rlimit-ok"}, spi.SpawnSpec{
		InstanceID: "codex-rlimit-ok",
		RunEpoch:   1,
		Binary:     okBin,
	})
	if okErr != nil || okRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("unlimited 放行后 Spawn 应成功: res=%+v err=%v", okRes, okErr)
	}
	_, _ = drvAllowed.Close(context.Background(), h, &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: "op-rlimit-close"}, spi.CloseTerminateOwned)
}
