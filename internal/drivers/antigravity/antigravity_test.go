package antigravity_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/antigravity"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

func TestMain(m *testing.M) {
	if os.Getenv("NERV_MOCK_AGY_HELPER") == "1" {
		runMockAgyServer(os.Args[1:])
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("agy 1.6.4")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type mockRPCMsg struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type agyRecord struct {
	Args       []string         `json:"args"`
	MCPServers []map[string]any `json:"mcpServers"`
}

func runMockAgyServer(args []string) {
	fr := shared.NewFrameReader(os.Stdin, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	var writeMu sync.Mutex
	send := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			return
		}
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(raw, '\n'))
		writeMu.Unlock()
	}

	var bgCmd *exec.Cmd
	defer func() {
		if bgCmd != nil && bgCmd.Process != nil {
			_ = syscall.Kill(-bgCmd.Process.Pid, syscall.SIGKILL)
			_ = bgCmd.Wait()
		}
	}()

	for {
		line, err := fr.NextFrame()
		if err != nil {
			if err == io.EOF {
				return
			}
			return
		}
		var msg mockRPCMsg
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}

		switch msg.Method {
		case "initialize":
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result": map[string]any{
					"protocolVersion": 1,
					"agentInfo":       map[string]any{"name": "Antigravity ACP Server", "version": "1.6.4"},
					"agentCapabilities": map[string]any{
						"mcpCapabilities": map[string]any{"http": true},
					},
				},
			})
		case "session/new":
			var p struct {
				CWD        string           `json:"cwd"`
				MCPServers []map[string]any `json:"mcpServers"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			if recFile := os.Getenv("MOCK_AGY_RECORD_FILE"); recFile != "" {
				raw, _ := json.Marshal(agyRecord{
					Args:       args,
					MCPServers: p.MCPServers,
				})
				_ = os.WriteFile(recFile, raw, 0o600)
			}
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      msg.ID,
				"result":  map[string]any{"sessionId": "agy-sess-1"},
			})
		case "session/prompt":
			var p struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			text := ""
			if len(p.Prompt) > 0 {
				text = p.Prompt[0].Text
			}

			switch text {
			case "SPAWN_SETSID_BG":
				// 复现实机探针 #32 坑点：agy 通过 setsid() 启动后台命令使其脱离 acp_pgid（bg_pgid == bg_sid != acp_pgid）
				c := exec.Command("sleep", "300")
				c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				if err := c.Start(); err == nil {
					bgCmd = c
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			case "KILL_SETSID_BG":
				if bgCmd != nil && bgCmd.Process != nil {
					_ = syscall.Kill(-bgCmd.Process.Pid, syscall.SIGKILL)
					_ = bgCmd.Wait()
					bgCmd = nil
				}
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			default:
				send(map[string]any{
					"jsonrpc": "2.0",
					"id":      msg.ID,
					"result":  map[string]any{"stopReason": "end_turn"},
				})
			}
		case "session/cancel":
			// 无需额外动作，直接保持非阻塞
		}
	}
}

func opKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "runner-agy",
		TargetScope: "node-1/agent/agy-inst",
		OpId:        opID,
	}
}

func TestAntigravity_ProbeCapabilities(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx := context.Background()

	// 1. 已安装（mock agy）能力声明核验
	drv := antigravity.New(antigravity.WithDefaultBinary(exe))
	ev, err := drv.Probe(ctx, spi.ProbeSpec{Binary: exe, Mode: "acp"})
	if err != nil {
		t.Fatalf("Probe 失败: %v", err)
	}
	caps := make(map[string]*nervv1.CapabilityEntry)
	for _, e := range ev.GetEntries() {
		caps[e.GetCapability()] = e
	}
	if caps["Steer"].GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("agy Steer 必须为 UNSUPPORTED，实际: %+v", caps["Steer"])
	}
	if caps["Adopt"].GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("agy Adopt 必须为 UNSUPPORTED，实际: %+v", caps["Adopt"])
	}
	if caps["PermissionCallback"].GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED ||
		!strings.Contains(caps["PermissionCallback"].GetNote(), "allow_once") ||
		!strings.Contains(caps["PermissionCallback"].GetNote(), "reject_once") {
		t.Fatalf("agy PermissionCallback 必须为 VERIFIED 且注明仅 allow_once/reject_once，实际: %+v", caps["PermissionCallback"])
	}
	if caps["Quiesce"].GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
		t.Fatalf("agy Quiesce 必须为 VERIFIED（后代进程树），实际: %+v", caps["Quiesce"])
	}

	// 2. 未安装二进制诚实返回 UNVERIFIED，Steer/Adopt 仍为 UNSUPPORTED
	missingEv, err := drv.Probe(ctx, spi.ProbeSpec{Binary: "nonexistent-agy-binary-xyz"})
	if err != nil || missingEv.GetVersion() != "not-installed" {
		t.Fatalf("未安装探测应返回 not-installed: ev=%+v err=%v", missingEv, err)
	}
	missingCaps := make(map[string]nervv1.CapabilityStatus)
	for _, e := range missingEv.GetEntries() {
		missingCaps[e.GetCapability()] = e.GetStatus()
	}
	if missingCaps["Spawn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED ||
		missingCaps["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		missingCaps["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("未安装能力矩阵不符: %+v", missingCaps)
	}
}

func TestAntigravity_IsolatedGeminiDirAndMCPServers(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	stateRoot := t.TempDir()
	recFile := filepath.Join(t.TempDir(), "agy-record.json")
	drv := antigravity.New(
		antigravity.WithDefaultBinary(exe),
		antigravity.WithProcessPerSession(true),
		antigravity.WithStateRootDir(stateRoot),
	)

	h, res, err := drv.Spawn(ctx, opKey("spawn-iso"), spi.SpawnSpec{
		InstanceID:     "agy-iso-1",
		RunEpoch:       1,
		WorkDir:        t.TempDir(),
		McpEndpointURL: "http://127.0.0.1:18899/mcp/v1/worker",
		ExtraEnv: map[string]string{
			"NERV_MOCK_AGY_HELPER": "1",
			"MOCK_AGY_RECORD_FILE": recFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	raw, err := os.ReadFile(recFile)
	if err != nil {
		t.Fatalf("读取 agy 记录文件失败: %v", err)
	}
	var rec agyRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("解析 agy 记录失败: %v", err)
	}

	// 1. 必须包含 acp --stdio --process-per-session --gemini-dir <isolated-dir>
	if !slices.Contains(rec.Args, "acp") || !slices.Contains(rec.Args, "--stdio") || !slices.Contains(rec.Args, "--process-per-session") {
		t.Fatalf("缺少核心 agy acp 启动参数: %v", rec.Args)
	}
	// 2. 绝不传递无效的 --settings
	for _, a := range rec.Args {
		if a == "--settings" || strings.HasPrefix(a, "--settings=") {
			t.Fatalf("严禁向 agy acp 传递无效的 --settings 参数: %v", rec.Args)
		}
	}
	// 3. --gemini-dir 必须位于隔离目录，绝不能指向 ~/.gemini/
	idx := slices.Index(rec.Args, "--gemini-dir")
	if idx < 0 || idx+1 >= len(rec.Args) {
		t.Fatalf("必须传递隔离 --gemini-dir 参数: %v", rec.Args)
	}
	geminiDir := rec.Args[idx+1]
	homeDir, _ := os.UserHomeDir()
	globalGemini := filepath.Join(homeDir, ".gemini")
	if strings.HasPrefix(filepath.Clean(geminiDir), filepath.Clean(globalGemini)) {
		t.Fatalf("--gemini-dir 严禁落在全局 ~/.gemini 下: %s", geminiDir)
	}
	if !strings.HasPrefix(filepath.Clean(geminiDir), filepath.Clean(stateRoot)) {
		t.Fatalf("自动分配的 --gemini-dir 应位于 stateRoot(%s) 内，实际: %s", stateRoot, geminiDir)
	}
	if _, err := os.Stat(geminiDir); err != nil {
		t.Fatalf("隔离 --gemini-dir 应已创建: %v", err)
	}

	// 4. session/new 的 mcpServers 单次透传 HTTP MCP 端点
	if len(rec.MCPServers) != 1 || rec.MCPServers[0]["url"] != "http://127.0.0.1:18899/mcp/v1/worker" || rec.MCPServers[0]["type"] != "http" {
		t.Fatalf("session/new mcpServers 透传不符: %+v", rec.MCPServers)
	}

	// 5. TerminateOwned 关闭后应自动回收驱动创建的临时 --gemini-dir
	closeRes, err := drv.Close(ctx, h, opKey("close-iso"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Close 失败: res=%+v err=%v", closeRes, err)
	}
	if _, err := os.Stat(geminiDir); !os.IsNotExist(err) {
		t.Fatalf("TerminateOwned 后应自动清理临时 --gemini-dir (%s): err=%v", geminiDir, err)
	}
}

func TestAntigravity_SeedsReadOnlyOAuthCredsWithoutMutatingHome(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 构造临时 HOME 并预置两类已知 OAuth 凭据文件（兼顾 cs8000d 与 l20x-2 命名）及非凭据文件
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	srcDir := filepath.Join(fakeHome, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatalf("创建模拟 ~/.gemini/antigravity-cli 失败: %v", err)
	}
	tokA := filepath.Join(srcDir, "antigravity-oauth-token")
	tokB := filepath.Join(srcDir, "antigravity-oauth-token-unified")
	tokSentinel := filepath.Join(srcDir, "antigravity-oauth-token-unified-session")
	otherFile := filepath.Join(srcDir, "settings.json")
	tokAContent := []byte(`{"access_token":"tok-a-secret"}`)
	tokBContent := []byte(`{"access_token":"tok-b-unified"}`)
	if err := os.WriteFile(tokA, tokAContent, 0o600); err != nil {
		t.Fatalf("写入 tokA 失败: %v", err)
	}
	if err := os.WriteFile(tokB, tokBContent, 0o600); err != nil {
		t.Fatalf("写入 tokB 失败: %v", err)
	}
	if err := os.WriteFile(tokSentinel, nil, 0o600); err != nil {
		t.Fatalf("写入 0 字节哨兵文件失败: %v", err)
	}
	if err := os.WriteFile(otherFile, []byte(`{"theme":"dark"}`), 0o600); err != nil {
		t.Fatalf("写入 settings.json 失败: %v", err)
	}
	hashBeforeA := sha256.Sum256(tokAContent)
	hashBeforeB := sha256.Sum256(tokBContent)

	stateRoot := t.TempDir()
	recFile := filepath.Join(t.TempDir(), "agy-oauth-record.json")
	drv := antigravity.New(
		antigravity.WithDefaultBinary(exe),
		antigravity.WithStateRootDir(stateRoot),
	)

	h, res, err := drv.Spawn(ctx, opKey("spawn-oauth-seed"), spi.SpawnSpec{
		InstanceID: "agy-oauth-1",
		RunEpoch:   1,
		WorkDir:    t.TempDir(),
		ExtraEnv: map[string]string{
			"NERV_MOCK_AGY_HELPER": "1",
			"MOCK_AGY_RECORD_FILE": recFile,
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	raw, err := os.ReadFile(recFile)
	if err != nil {
		t.Fatalf("读取 agy 记录文件失败: %v", err)
	}
	var rec agyRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("解析 agy 记录失败: %v", err)
	}
	idx := slices.Index(rec.Args, "--gemini-dir")
	if idx < 0 || idx+1 >= len(rec.Args) {
		t.Fatalf("缺少 --gemini-dir 参数: %v", rec.Args)
	}
	geminiDir := rec.Args[idx+1]

	// 验证只读拷贝的 OAuth 凭据及 0 字节哨兵标记文件均已就位于隔离目录且权限为 0600，而非凭据文件未被拷贝
	dstDir := filepath.Join(geminiDir, "antigravity-cli")
	for name, want := range map[string][]byte{
		"antigravity-oauth-token":                 tokAContent,
		"antigravity-oauth-token-unified":         tokBContent,
		"antigravity-oauth-token-unified-session": {},
	} {
		dstPath := filepath.Join(dstDir, name)
		fi, err := os.Stat(dstPath)
		if err != nil {
			t.Fatalf("隔离目录缺少 OAuth 凭据 %s: %v", name, err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("隔离凭据 %s 权限必须为 0600，实际: %o", name, fi.Mode().Perm())
		}
		got, err := os.ReadFile(dstPath)
		if err != nil || string(got) != string(want) {
			t.Fatalf("隔离凭据 %s 内容不符: got=%q err=%v", name, string(got), err)
		}
	}
	if _, err := os.Stat(filepath.Join(dstDir, "settings.json")); !os.IsNotExist(err) {
		t.Fatalf("非 OAuth 凭据文件不应被拷贝到隔离目录: err=%v", err)
	}

	// 验证关闭后临时目录清理干净且宿主 ~/.gemini 凭据字节级零修改
	closeRes, err := drv.Close(ctx, h, opKey("close-oauth-seed"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Close 失败: res=%+v err=%v", closeRes, err)
	}
	afterA, err := os.ReadFile(tokA)
	if err != nil || sha256.Sum256(afterA) != hashBeforeA {
		t.Fatalf("宿主 tokA 不得被修改: err=%v", err)
	}
	afterB, err := os.ReadFile(tokB)
	if err != nil || sha256.Sum256(afterB) != hashBeforeB {
		t.Fatalf("宿主 tokB 不得被修改: err=%v", err)
	}
}

func TestAntigravity_DescendantTreeQuiesceWithSetsidChild(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	drv := antigravity.New(
		antigravity.WithDefaultBinary(exe),
		antigravity.WithStateRootDir(t.TempDir()),
	)
	h, res, err := drv.Spawn(ctx, opKey("spawn-setsid"), spi.SpawnSpec{
		InstanceID: "agy-setsid-1",
		RunEpoch:   1,
		WorkDir:    t.TempDir(),
		ExtraEnv:   map[string]string{"NERV_MOCK_AGY_HELPER": "1"},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 派发 setsid() 脱离 acp_pgid 的后台子进程，主回合立即返回 end_turn
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-setsid-spawn"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-setsid-1",
		Payload:    []byte("SPAWN_SETSID_BG"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(SPAWN_SETSID_BG) 失败: %v", err)
	}
	waitTurnClosed(t, stream)

	// 即使后台命令经 setsid() 脱离了 acp_pgid，后代进程树观测仍须精确判定 BACKGROUND_ACTIVE
	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_BACKGROUND_ACTIVE {
		t.Fatalf("setsid 后台子进程存活时 Quiesce 必须返回 BACKGROUND_ACTIVE，实际: q=%v err=%v", q, err)
	}

	// 主动结束 setsid 后台子进程后，Quiesce 回归 QUIESCENT
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-setsid-kill"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-setsid-2",
		Payload:    []byte("KILL_SETSID_BG"),
	})
	if err != nil {
		t.Fatalf("SubmitTurn(KILL_SETSID_BG) 失败: %v", err)
	}
	waitTurnClosed(t, stream)

	q, err = drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("setsid 后台子进程退出后 Quiesce 应为 QUIESCENT，实际: q=%v err=%v", q, err)
	}

	// 再次派发 setsid 子进程并直接 CloseTerminateOwned，验证清理树将逃逸子进程彻底清零
	_, err = drv.SubmitTurn(ctx, h, opKey("turn-setsid-spawn-2"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-setsid-3",
		Payload:    []byte("SPAWN_SETSID_BG"),
	})
	if err != nil {
		t.Fatalf("第二次 SubmitTurn(SPAWN_SETSID_BG) 失败: %v", err)
	}
	waitTurnClosed(t, stream)

	closeRes, err := drv.Close(ctx, h, opKey("close-setsid"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CloseTerminateOwned 失败: res=%+v err=%v", closeRes, err)
	}
	if rem := closeRes.GetReceipt().GetEffectEvidence().GetCloseReport().GetRemainingChildPids(); len(rem) != 0 {
		t.Fatalf("CloseTerminateOwned 后仍有逃逸子进程残留: %v", rem)
	}
}

func TestAntigravity_ComplianceSuite(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件失败: %v", err)
	}

	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		drv := antigravity.New(
			antigravity.WithDefaultBinary(exe),
			antigravity.WithStateRootDir(t.TempDir()),
			antigravity.WithOwnerID("owner-alice"),
			antigravity.WithNodeID("node-1"),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary: exe,
				Mode:   "acp",
			},
			SpawnSpec: spi.SpawnSpec{
				InstanceID:     "agy-comp-1",
				RunEpoch:       1,
				WorkDir:        t.TempDir(),
				McpEndpointURL: "http://127.0.0.1:18899/mcp/v1/worker",
				ExtraEnv:       map[string]string{"NERV_MOCK_AGY_HELPER": "1"},
			},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

func waitTurnClosed(t *testing.T, stream spi.DriverFactsStream) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case fact, ok := <-stream.Events():
			if !ok {
				t.Fatal("事实流意外关闭")
			}
			if fact.Kind == spi.FactTurnClosed {
				return
			}
		case <-deadline:
			t.Fatal("等待 TurnClosed 超时")
		}
	}
}
