package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/BurntSushi/toml"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

type daemonOpsStub struct {
	nervv1connect.UnimplementedDiagnosticServiceHandler
	nervv1connect.UnimplementedSwarmServiceHandler
	nervv1alpha1connect.UnimplementedAgentLifecycleServiceHandler

	mu                  sync.Mutex
	tcbOrigin           string
	lastResumeReq       *nervv1.ResumeAfterStopRequest
	nextResumeCardID    string
	lastStartAgentReq   *nervv1alpha1.StartAgentRequest
}

func (s *daemonOpsStub) handler() http.Handler {
	mux := http.NewServeMux()
	p, h := nervv1connect.NewDiagnosticServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1connect.NewSwarmServiceHandler(s)
	mux.Handle(p, h)
	p, h = nervv1alpha1connect.NewAgentLifecycleServiceHandler(s)
	mux.Handle(p, h)
	return mux
}

func (s *daemonOpsStub) GetCapabilities(_ context.Context, _ *connect.Request[nervv1.GetCapabilitiesRequest]) (*connect.Response[nervv1.GetCapabilitiesResponse], error) {
	return connect.NewResponse(&nervv1.GetCapabilitiesResponse{
		ProtocolVersion: "nerv/1",
		AuthorityId:     "hub-local",
		AuthorityName:   "Nerv Local Authority",
		LocalTrustOnly:  true,
		TcbOrigin:       s.tcbOrigin,
		Services:        []string{nervv1connect.SwarmServiceName, nervv1connect.DiagnosticServiceName},
	}), nil
}

func (s *daemonOpsStub) GetMeshOverview(_ context.Context, _ *connect.Request[nervv1.GetMeshOverviewRequest]) (*connect.Response[nervv1.GetMeshOverviewResponse], error) {
	return connect.NewResponse(&nervv1.GetMeshOverviewResponse{
		Swarms: []*nervv1.SwarmSummary{
			{SwarmId: "sw-1", ProjectId: "proj-1", StatusBadge: "working"},
		},
		PendingCardsTotal: 2,
		LocalTrustOnly:    true,
	}), nil
}

func (s *daemonOpsStub) ResumeAfterStop(_ context.Context, req *connect.Request[nervv1.ResumeAfterStopRequest]) (*connect.Response[nervv1.ResumeAfterStopResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastResumeReq = req.Msg
	if s.nextResumeCardID != "" {
		cid := s.nextResumeCardID
		s.nextResumeCardID = ""
		return connect.NewResponse(&nervv1.ResumeAfterStopResponse{
			PendingCardId: cid,
		}), nil
	}
	return connect.NewResponse(&nervv1.ResumeAfterStopResponse{
		Result: &nervv1.OpResult{
			Key:    req.Msg.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
			Reason: "stop_cleared",
		},
		OverallPhase: nervv1.StopPhase_STOP_PHASE_RUNNING,
	}), nil
}

func (s *daemonOpsStub) StartAgent(_ context.Context, req *connect.Request[nervv1alpha1.StartAgentRequest]) (*connect.Response[nervv1alpha1.StartAgentResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastStartAgentReq = req.Msg
	return connect.NewResponse(&nervv1alpha1.StartAgentResponse{
		Result: &nervv1.OpResult{
			Key:    req.Msg.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		},
		Agent: &nervv1.Agent{
			AgentId: "ag-1",
			SwarmId: req.Msg.GetSwarmId(),
			Harness: req.Msg.GetHarness(),
			Role:    req.Msg.GetRole(),
		},
	}), nil
}

func TestDaemonUpStatusLogsDownAndDoctor(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	stub := &daemonOpsStub{tcbOrigin: "http://127.0.0.1:7421"}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()
	app := newTestApp(ts, false)

	// 1. nervctl up 输出 Web URL、TCB URL 与日志路径
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "up")
	if code != clitui.ExitOK {
		t.Fatalf("up 失败 code=%d err=%s", code, errOut)
	}
	var upRes struct {
		Status  string `json:"status"`
		WebURL  string `json:"web_url"`
		TCBURL  string `json:"tcb_url"`
		LogPath string `json:"log_path"`
	}
	if err := json.Unmarshal([]byte(out), &upRes); err != nil {
		t.Fatalf("解析 up JSON 失败: %v\nraw=%s", err, out)
	}
	if upRes.WebURL != ts.URL || upRes.TCBURL != "http://127.0.0.1:7421/tcb/confirm" || !strings.HasSuffix(upRes.LogPath, filepath.Join(".nerv", "logs", "nervd.log")) {
		t.Fatalf("up 输出字段不符预期: %+v", upRes)
	}

	// 2. nervctl status 探测运行态与 Swarm/待签卡计数
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "status")
	if code != clitui.ExitOK {
		t.Fatalf("status 失败 code=%d err=%s", code, errOut)
	}
	var stRes struct {
		Status       string `json:"status"`
		Running      bool   `json:"running"`
		TCBURL       string `json:"tcb_url"`
		SwarmsCount  int    `json:"swarms_count"`
		PendingCards uint32 `json:"pending_cards_total"`
	}
	if err := json.Unmarshal([]byte(out), &stRes); err != nil {
		t.Fatalf("解析 status JSON 失败: %v\nraw=%s", err, out)
	}
	if !stRes.Running || stRes.Status != "running" || stRes.SwarmsCount != 1 || stRes.PendingCards != 2 || stRes.TCBURL != "http://127.0.0.1:7421/tcb/confirm" {
		t.Fatalf("status 输出不符预期: %+v", stRes)
	}

	// 3. nervctl logs 读取尾部行与 -f 实时追踪
	logFile := filepath.Join(home, ".nerv", "logs", "nervd.log")
	if err := os.MkdirAll(filepath.Dir(logFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logFile, []byte("line-1\nline-2\nline-3\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut = runCLI(app, "logs", "-n", "2")
	if code != clitui.ExitOK || strings.TrimSpace(out) != "line-2\nline-3" {
		t.Fatalf("logs -n 2 不符预期: code=%d out=%q err=%s", code, out, errOut)
	}
	code, out, errOut = runCLI(app, "logs", "-n", "2", "--json")
	if code != clitui.ExitOK || !strings.Contains(out, `"line-3"`) || strings.Contains(out, `"line-1"`) {
		t.Fatalf("logs --json 不符预期: code=%d out=%s err=%s", code, out, errOut)
	}

	// -f 追踪新增日志并在 context 取消后正常退出
	followCtx, followCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer followCancel()
	var followOut, followErr bytes.Buffer
	app.IO.Out = &followOut
	app.IO.Err = &followErr
	go func() {
		time.Sleep(120 * time.Millisecond)
		f, err := os.OpenFile(logFile, os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			_, _ = f.WriteString("line-4-live\n")
			_ = f.Close()
		}
	}()
	if fCode := app.Run(followCtx, []string{"logs", "-n", "1", "-f"}); fCode != clitui.ExitOK {
		t.Fatalf("logs -f 异常退出: code=%d err=%s", fCode, followErr.String())
	}
	if !strings.Contains(followOut.String(), "line-4-live") {
		t.Fatalf("logs -f 未捕获实时追加内容: %q", followOut.String())
	}

	// 4. nervctl down 终止真实子进程并清理 PID 文件
	sleepCmd := exec.Command("sleep", "60")
	if err := sleepCmd.Start(); err != nil {
		t.Fatalf("启动测试子进程失败: %v", err)
	}
	pidFile := filepath.Join(home, ".nerv", "nervd.pid")
	if err := os.WriteFile(pidFile, []byte(strconv.Itoa(sleepCmd.Process.Pid)+"\n"), 0o600); err != nil {
		_ = sleepCmd.Process.Kill()
		t.Fatal(err)
	}
	// 后台 Wait 回收僵尸进程，使 kill(pid, 0) 立即反映退出
	waitDone := make(chan struct{})
	go func() {
		_ = sleepCmd.Wait()
		close(waitDone)
	}()

	code, out, errOut = runCLI(app, "down", "--pid-file", pidFile, "--timeout-ms", "3000")
	if code != clitui.ExitOK || !strings.Contains(out, `"stopped": true`) {
		_ = sleepCmd.Process.Kill()
		t.Fatalf("down 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	<-waitDone
	if _, err := os.Stat(pidFile); !os.IsNotExist(err) {
		t.Fatalf("down 完成后应删除 PID 文件")
	}
	// 幂等二次 down
	code, out, errOut = runCLI(app, "down", "--pid-file", pidFile)
	if code != clitui.ExitOK || !strings.Contains(out, `"not_running"`) {
		t.Fatalf("二次 down 应幂等返回 not_running: code=%d out=%s err=%s", code, out, errOut)
	}

	// 5. nervctl doctor 健康路径与失败路径
	fakeBin := filepath.Join(home, "fake-nervd")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "doctor", "--nervd-bin", fakeBin)
	if code != clitui.ExitOK || !strings.Contains(out, `"healthy": true`) || !strings.Contains(out, `"tcb_isolation"`) {
		t.Fatalf("doctor 健康检查失败: code=%d out=%s err=%s", code, out, errOut)
	}
	code, out, _ = runCLI(app, "--endpoint", ts.URL, "doctor", "--nervd-bin", filepath.Join(home, "nonexistent-nervd"))
	if code != clitui.ExitPreconditionFailed || !strings.Contains(out, `"healthy": false`) {
		t.Fatalf("缺失 nervd 时 doctor 应返回 ExitPreconditionFailed: code=%d out=%s", code, out)
	}
}

func TestDaemonInitResumeAndHarnessNormalization(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	stub := &daemonOpsStub{}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 1. nervctl init 参数化生成可解析的 nervd.toml，且默认禁止静默覆盖
	app := newTestApp(ts, false)
	outFile := filepath.Join(home, ".config", "nerv", "nervd.toml")
	code, out, errOut := runCLI(app, "init", "--role", "hub", "--output", outFile, "--listen", "127.0.0.1:7420", "--authority-id", "hub-prod", "--owner-id", "alice", "--leaf-listen", "0.0.0.0:7422")
	if code != clitui.ExitOK || !strings.Contains(out, `"role": "hub"`) {
		t.Fatalf("init 失败 code=%d out=%s err=%s", code, out, errOut)
	}
	var parsed map[string]any
	if _, err := toml.DecodeFile(outFile, &parsed); err != nil {
		t.Fatalf("init 生成的 TOML 语法非法: %v", err)
	}
	if parsed["authority_id"] != "hub-prod" || parsed["owner_id"] != "alice" {
		t.Fatalf("TOML 内容不符预期: %+v", parsed)
	}
	// 无 --force 不得覆盖既有配置
	code, _, _ = runCLI(app, "init", "--output", outFile)
	if code != clitui.ExitPreconditionFailed {
		t.Fatalf("未传 --force 覆写既有配置应返回退出码 4，实际 %d", code)
	}

	// 交互式 TTY 模式测试（模拟 stdin 回车与自定义输入）
	interactivePath := filepath.Join(home, "interactive.toml")
	ttyApp := newTestApp(ts, true)
	ttyApp.IO.In = strings.NewReader("node\n127.0.0.1:7430\nhub-i\nInteractive Hub\nbob\nnode-gpu-1\nnats-leaf://hub.local:7422\n")
	code, _, errOut = runCLI(ttyApp, "init", "--output", interactivePath)
	if code != clitui.ExitOK {
		t.Fatalf("交互式 init 失败 code=%d err=%s", code, errOut)
	}
	rawInteractive, err := os.ReadFile(interactivePath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawInteractive), `hub_nats = "nats-leaf://hub.local:7422"`) || !strings.Contains(string(rawInteractive), `listen = "127.0.0.1:7430"`) {
		t.Fatalf("交互式生成的 TOML 内容异常:\n%s", string(rawInteractive))
	}

	// 2. nervctl resume -> SwarmService.ResumeAfterStop
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "resume", "--swarm", "sw-1", "--expected-stop-epoch", "5", "--reason", "确认安全恢复")
	if code != clitui.ExitOK || stub.lastResumeReq == nil || stub.lastResumeReq.GetSwarmId() != "sw-1" || stub.lastResumeReq.GetExpectedStopEpoch() != 5 {
		t.Fatalf("resume 失败 code=%d req=%+v out=%s err=%s", code, stub.lastResumeReq, out, errOut)
	}
	// 缺少目标 scope 报错退出码 2
	code, _, _ = runCLI(app, "--endpoint", ts.URL, "resume")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("resume 缺目标应返回退出码 2，实际 %d", code)
	}
	// 需主权签字返回退出码 5
	stub.nextResumeCardID = "card-resume-9"
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "resume", "--node", "node-1")
	if code != clitui.ExitSovereignSignoffRequired || !strings.Contains(errOut, "card-resume-9") {
		t.Fatalf("resume 待签卡应返回退出码 5，实际 code=%d err=%s", code, errOut)
	}

	// 3. nervctl agent spawn --harness agy 必须归一为 antigravity
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "spawn", "--swarm", "sw-1", "--harness", "agy")
	if code != clitui.ExitOK || stub.lastStartAgentReq == nil || stub.lastStartAgentReq.GetHarness() != "antigravity" {
		t.Fatalf("harness agy 未归一为 antigravity: code=%d req=%+v err=%s", code, stub.lastStartAgentReq, errOut)
	}
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "spawn", "--swarm", "sw-1", "--harness", "acp")
	if code != clitui.ExitOK || stub.lastStartAgentReq.GetHarness() != "acp" {
		t.Fatalf("harness acp 透传失败: code=%d req=%+v err=%s", code, stub.lastStartAgentReq, errOut)
	}
}

func TestDoctorAddressSpaceLimitCheck(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	stub := &daemonOpsStub{tcbOrigin: "http://127.0.0.1:7421"}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	fakeBin := filepath.Join(home, "fake-nervd")
	if err := os.WriteFile(fakeBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	type doctorResp struct {
		Healthy bool `json:"healthy"`
		Checks  []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
			Detail string `json:"detail"`
			Hint   string `json:"hint"`
		} `json:"checks"`
	}
	findRlimit := func(t *testing.T, raw string) (healthy bool, status, detail, hint string) {
		t.Helper()
		var resp doctorResp
		if err := json.Unmarshal([]byte(raw), &resp); err != nil {
			t.Fatalf("解析 doctor JSON 失败: %v\nraw=%s", err, raw)
		}
		for _, c := range resp.Checks {
			if c.Name == "rlimit_as" {
				return resp.Healthy, c.Status, c.Detail, c.Hint
			}
		}
		t.Fatalf("doctor 输出缺少 rlimit_as 诊断项: %s", raw)
		return false, "", "", ""
	}

	// 1. RLIMIT_AS 受限（cs8000d 1050000000 KiB ≈ 1.001 TiB < 1600 GiB）必须发出明确 warn 告警与修复建议
	appWarn := newTestApp(ts, false)
	appWarn.AddressSpaceLimitReader = func() (clitui.AddressSpaceLimit, error) {
		return clitui.AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: uint64(1050000000) * 1024}, nil
	}
	code, out, errOut := runCLI(appWarn, "--endpoint", ts.URL, "doctor", "--nervd-bin", fakeBin)
	if code != clitui.ExitOK {
		t.Fatalf("受限告警不应触发 doctor fail 退出码: code=%d err=%s out=%s", code, errOut, out)
	}
	healthy, status, detail, hint := findRlimit(t, out)
	if !healthy || status != "warn" {
		t.Fatalf("RLIMIT_AS 受限时应输出 healthy=true 且 status=warn，实际 healthy=%v status=%q", healthy, status)
	}
	if !strings.Contains(detail, "1.5 TiB") || !strings.Contains(detail, "h2 BrokenPipe") ||
		!strings.Contains(hint, "ulimit -v") || !strings.Contains(hint, "/etc/security/limits.conf") {
		t.Fatalf("RLIMIT_AS 告警缺少关键诊断/修复信息: detail=%q hint=%q", detail, hint)
	}

	// 2. RLIMIT_AS unlimited 时返回 ok 且无冗余 hint
	appOK := newTestApp(ts, false)
	appOK.AddressSpaceLimitReader = func() (clitui.AddressSpaceLimit, error) {
		return clitui.AddressSpaceLimit{Supported: true, Unlimited: true}, nil
	}
	code, out, errOut = runCLI(appOK, "--endpoint", ts.URL, "doctor", "--nervd-bin", fakeBin)
	if code != clitui.ExitOK {
		t.Fatalf("unlimited 场景 doctor 失败: code=%d err=%s", code, errOut)
	}
	healthy, status, detail, hint = findRlimit(t, out)
	if !healthy || status != "ok" || detail != "unlimited" || hint != "" {
		t.Fatalf("unlimited 场景结果不符预期: healthy=%v status=%q detail=%q hint=%q", healthy, status, detail, hint)
	}

	// 3. RLIMIT_AS >= 1600 GiB（例如 2 TiB）时返回 ok
	appLarge := newTestApp(ts, false)
	appLarge.AddressSpaceLimitReader = func() (clitui.AddressSpaceLimit, error) {
		return clitui.AddressSpaceLimit{Supported: true, Unlimited: false, CurBytes: 2048 << 30}, nil
	}
	code, out, errOut = runCLI(appLarge, "--endpoint", ts.URL, "doctor", "--nervd-bin", fakeBin)
	if code != clitui.ExitOK {
		t.Fatalf("2 TiB 场景 doctor 失败: code=%d err=%s", code, errOut)
	}
	_, status, _, hint = findRlimit(t, out)
	if status != "ok" || hint != "" {
		t.Fatalf("2 TiB 场景应返回 ok 且无 hint，实际 status=%q hint=%q", status, hint)
	}
}
