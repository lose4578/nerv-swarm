package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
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

// TestCodex_AutoWorkspaceMCPApprovalConfig 验证受管 Worker 挂载 spec.McpEndpointURL 时：
// 1. 宿主 CODEX_HOME/config.toml 存在 [mcp_servers.nerv] 时，注入 mcp_servers.nerv.enabled=false 禁用宿主 stdio 入口；
// 2. 宿主未定义 [mcp_servers.nerv] 时，不注入孤立 enabled=false（防止 Codex 0.180.0 启动报 invalid transport）；
// 3. 无论权限档位如何，均将受管 HTTP MCP 挂载到独立键 mcp_servers.nerv_agent 并放行 default_tools_approval_mode="approve"，绝不写入冲突键 mcp_servers.nerv.url；
// 4. 无 MCP 时不注入任何 mcp_servers.* 覆写项。
func TestCodex_AutoWorkspaceMCPApprovalConfig(t *testing.T) {
	const mcpURL = "http://127.0.0.1:33273/a/tok/mcp/v1/worker"
	const disableHostArg = `mcp_servers.nerv.enabled=false`
	const managedURLArg = `mcp_servers.nerv_agent.url="` + mcpURL + `"`
	const approveArg = `mcp_servers.nerv_agent.default_tools_approval_mode="approve"`

	hostWithNervDir := t.TempDir()
	hostCfg := "[mcp_servers.nerv]\ncommand = \"/usr/local/bin/nervd\"\nargs = [\"mcp-stdio\"]\n"
	if err := os.WriteFile(filepath.Join(hostWithNervDir, "config.toml"), []byte(hostCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyCodexHome := t.TempDir()

	cases := []struct {
		name        string
		codexHome   string
		mode        nervv1alpha1.PermissionMode
		mcpURL      string
		wantDisable bool
		wantURL     bool
		wantApprove bool
	}{
		{"HostNerv+AUTO_WORKSPACE+MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, mcpURL, true, true, true},
		{"HostNerv+FULL_AUTO+MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, mcpURL, true, true, true},
		{"HostNerv+ASK+MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, mcpURL, true, true, true},
		{"HostNerv+READ_ONLY+MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, mcpURL, true, true, true},
		{"HostNerv+UNSPECIFIED+MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, mcpURL, true, true, true},
		{"HostNerv+NO_MCP", hostWithNervDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, "", false, false, false},
		{"CleanHost+AUTO_WORKSPACE+MCP", emptyCodexHome, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, mcpURL, false, true, true},
		{"CleanHost+NO_MCP", emptyCodexHome, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, "", false, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hs := buildHolderSpawnSpec(spi.SpawnSpec{
				InstanceID:     "inst-mcp-cfg",
				McpEndpointURL: tc.mcpURL,
				PermissionMode: tc.mode,
				ExtraEnv: map[string]string{
					"CODEX_HOME": tc.codexHome,
				},
			}, 1)
			args := hs.GetArgs()
			hasDisable := slices.Contains(args, disableHostArg)
			hasURL := slices.Contains(args, managedURLArg)
			hasApprove := slices.Contains(args, approveArg)
			if hasDisable != tc.wantDisable {
				t.Fatalf("mcp_servers.nerv.enabled=false 存在性不符: got=%v want=%v args=%v", hasDisable, tc.wantDisable, args)
			}
			if hasURL != tc.wantURL {
				t.Fatalf("mcp_servers.nerv_agent.url 参数存在性不符: got=%v want=%v args=%v", hasURL, tc.wantURL, args)
			}
			if hasApprove != tc.wantApprove {
				t.Fatalf("mcp_servers.nerv_agent.default_tools_approval_mode=\"approve\" 存在性不符: got=%v want=%v args=%v", hasApprove, tc.wantApprove, args)
			}
			for _, a := range args {
				if strings.HasPrefix(a, "mcp_servers.nerv.url=") {
					t.Fatalf("严禁生成冲突键 mcp_servers.nerv.url: args=%v", args)
				}
			}
		})
	}
}

// TestCodex_RealAppServerNoMCPConfigConflict 在本机存在 codex 二进制时，使用隔离 CODEX_HOME
// 真实验证 buildHolderSpawnSpec 生成的参数在「预置宿主 [mcp_servers.nerv] stdio」与「干净无配置」
// 两种场景下启动 `codex app-server --stdio` 均零配置冲突报错并顺利完成 thread/start。
func TestCodex_RealAppServerNoMCPConfigConflict(t *testing.T) {
	codexBin, err := exec.LookPath(DriverName)
	if err != nil {
		t.Skipf("本机未安装 codex，跳过真实 app-server 配置兼容验证: %v", err)
	}

	verifyScenario := func(t *testing.T, configTOML string, wantDisableHost bool) {
		t.Helper()
		codexHome := t.TempDir()
		workDir := t.TempDir()
		if configTOML != "" {
			if err := os.WriteFile(filepath.Join(codexHome, "config.toml"), []byte(configTOML), 0o600); err != nil {
				t.Fatal(err)
			}
		}

		const mcpURL = "http://127.0.0.1:1/a/test-tok/mcp/v1/worker"
		hs := buildHolderSpawnSpec(spi.SpawnSpec{
			InstanceID:     "inst-real-codex-mcp",
			Binary:         codexBin,
			WorkDir:        workDir,
			McpEndpointURL: mcpURL,
			PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
			ExtraEnv: map[string]string{
				"CODEX_HOME": codexHome,
			},
		}, 1)
		if got := slices.Contains(hs.GetArgs(), "mcp_servers.nerv.enabled=false"); got != wantDisableHost {
			t.Fatalf("enabled=false 开关与预期不符: got=%v want=%v args=%v", got, wantDisableHost, hs.GetArgs())
		}

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, hs.GetCommand(), hs.GetArgs()...)
		cmd.Dir = workDir
		cmd.Env = append(os.Environ(), "CODEX_HOME="+codexHome)
		var stderrBuf bytes.Buffer
		cmd.Stderr = &stderrBuf

		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("启动真实 codex app-server 失败: %v", err)
		}
		defer func() {
			_ = stdin.Close()
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			_ = cmd.Wait()
		}()

		frames := []string{
			`{"id":1,"method":"initialize","params":{"clientInfo":{"name":"nerv-test","version":"0.1.0"}}}` + "\n",
			`{"method":"initialized"}` + "\n",
			fmt.Sprintf(`{"id":2,"method":"thread/start","params":{"cwd":%q,"approvalPolicy":"never","sandbox":"workspace-write"}}`+"\n", workDir),
		}
		for _, f := range frames {
			if _, err := io.WriteString(stdin, f); err != nil {
				t.Fatalf("写入 codex stdin 失败: %v (stderr=%s)", err, stderrBuf.String())
			}
		}

		fr := shared.NewFrameReader(stdout, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
		var sawInit, sawThreadStart bool
		for !sawThreadStart {
			raw, err := fr.NextFrame()
			if err != nil {
				t.Fatalf("读取真实 codex app-server 输出失败: %v (stderr=%s)", err, stderrBuf.String())
			}
			var env rpcEnvelope
			if json.Unmarshal(raw, &env) != nil {
				continue
			}
			if env.Method == "configWarning" && strings.Contains(string(env.Params), "url is not supported for stdio") {
				t.Fatalf("检测到 mcp_servers.nerv 配置冲突告警: %s", string(raw))
			}
			if env.Method == "mcpServer/startupStatus/updated" {
				var st struct {
					Name string `json:"name"`
				}
				if json.Unmarshal(env.Params, &st) == nil && st.Name == hostMCPServerKey {
					t.Fatalf("受管 Worker 不应启动宿主 mcp_servers.nerv: %s", string(raw))
				}
			}
			switch canonicalJSONID(env.ID) {
			case "1":
				if env.Error != nil {
					t.Fatalf("initialize 返回错误: %s", env.Error.Error())
				}
				sawInit = true
			case "2":
				if env.Error != nil {
					t.Fatalf("thread/start 返回错误（配置冲突未消除）: %s (stderr=%s)", env.Error.Error(), stderrBuf.String())
				}
				var res struct {
					Thread struct {
						ID string `json:"id"`
					} `json:"thread"`
				}
				if err := json.Unmarshal(env.Result, &res); err != nil || res.Thread.ID == "" {
					t.Fatalf("thread/start 未返回有效 thread.id: %s", string(env.Result))
				}
				sawThreadStart = true
			}
		}
		if !sawInit {
			t.Fatal("未收到 initialize 响应")
		}
	}

	t.Run("with_installed_nerv_stdio_config", func(t *testing.T) {
		verifyScenario(t, "[mcp_servers.nerv]\ntype = \"stdio\"\ncommand = \"/bin/true\"\nargs = [\"mcp-stdio\"]\n", true)
	})
	t.Run("without_nerv_config", func(t *testing.T) {
		verifyScenario(t, "", false)
	})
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
