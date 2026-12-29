package clitui_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

func TestSubcommandHelpExitsZeroWithoutJSONError(t *testing.T) {
	stub := &daemonOpsStub{}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 非 TTY 管道模式（默认 JSON 错误输出），验证 --help / -h 绝不报 JSON 错误或退出码 2。
	app := newTestApp(ts, false)

	cases := [][]string{
		{"agent", "spawn", "--help"},
		{"agent", "spawn", "-h"},
		{"agent", "spawn", "--swarm", "sw-1", "--help"},
		{"agent", "spawn", "--help", "--swarm", "sw-1"},
		{"status", "--help", "--json"},
	}
	for _, args := range cases {
		stub.lastStartAgentReq = nil
		code, out, errOut := runCLI(app, args...)
		if code != clitui.ExitOK {
			t.Fatalf("命令 %v 应以退出码 0 退出，实际 code=%d out=%q err=%q", args, code, out, errOut)
		}
		if errOut != "" {
			t.Fatalf("命令 %v 不应向 stderr 输出错误，实际 err=%q", args, errOut)
		}
		if strings.Contains(out, "参数解析失败") || strings.Contains(out, "help requested") {
			t.Fatalf("命令 %v 不应输出解析报错，实际 out=%q", args, out)
		}
		if !strings.Contains(out, "用法: nervctl ") {
			t.Fatalf("命令 %v 未输出子命令帮助信息，实际 out=%q", args, out)
		}
		if stub.lastStartAgentReq != nil {
			t.Fatalf("命令 %v 展示帮助时不得触发 StartAgent RPC", args)
		}
	}

	// agent spawn --help 必须列出新增的 --work-dir / --permission-mode / --effort 选项
	code, out, errOut := runCLI(app, "agent", "spawn", "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("agent spawn --help 失败: code=%d err=%q", code, errOut)
	}
	for _, flagName := range []string{"--work-dir", "--permission-mode", "--effort"} {
		if !strings.Contains(out, flagName) {
			t.Fatalf("agent spawn --help 输出缺少 %s:\n%s", flagName, out)
		}
	}

	// 非法未知参数仍应返回退出码 2
	code, _, errOut = runCLI(app, "agent", "spawn", "--no-such-flag")
	if code != clitui.ExitInvalidArgument || !strings.Contains(errOut, "参数解析失败") {
		t.Fatalf("未知选项应返回退出码 2，实际 code=%d err=%q", code, errOut)
	}
}

func TestTopLevelLayeredHelpAndSetupHooksHelp(t *testing.T) {
	app := newTestApp(nil, false)

	// 1. 顶级 --help 两层结构：核心 6 条 + 分组高级命令 + hooks 明确归类
	code, out, errOut := runCLI(app, "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("nervctl --help 失败: code=%d err=%q", code, errOut)
	}
	for _, want := range []string{
		"核心常用（日常只需这 6 条）",
		"setup [--dry-run|--uninstall]",
		"up / down",
		"status [--oneline]",
		"doctor",
		"stop / resume",
		"协作与高级/脚本命令",
		"ui / board [--overlay|--popup|--split|--tab|--bg]",
		"高级/可选 Hook 工具",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("顶级 --help 缺少分层内容 %q:\n%s", want, out)
		}
	}

	// 2. setup --help 与 hooks --help 均以退出码 0 输出帮助且无 stderr 报错
	code, setupHelp, errOut := runCLI(app, "setup", "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("setup --help 失败: code=%d err=%q", code, errOut)
	}
	for _, flagName := range []string{"--dry-run", "--yes", "-y", "--uninstall", "--target", "--home", "--with-subskills"} {
		if !strings.Contains(setupHelp, flagName) {
			t.Fatalf("setup --help 缺少 %s:\n%s", flagName, setupHelp)
		}
	}

	code, hooksHelp, errOut := runCLI(app, "hooks", "--help")
	if code != clitui.ExitOK || errOut != "" {
		t.Fatalf("hooks --help 失败: code=%d err=%q", code, errOut)
	}
	if !strings.Contains(hooksHelp, "高级/可选 Hook 工具") || !strings.Contains(hooksHelp, "nervctl setup") {
		t.Fatalf("hooks --help 未明确归类或引导至 nervctl setup:\n%s", hooksHelp)
	}
}

func TestAgentSpawnForwardsWorkDirPermissionModeAndEffort(t *testing.T) {
	stub := &daemonOpsStub{}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()
	app := newTestApp(ts, false)

	code, _, errOut := runCLI(
		app,
		"--endpoint", ts.URL,
		"agent", "spawn",
		"--swarm", "sw-spawn-1",
		"--node", "node-gpu-1",
		"--harness", "codex",
		"--model", "gpt-5.4",
		"--role", "worker",
		"--name", "builder",
		"--work-dir", "~/projects/nerv",
		"--permission-mode", "auto_workspace",
		"--effort", "high",
	)
	if code != clitui.ExitOK {
		t.Fatalf("agent spawn 失败: code=%d err=%s", code, errOut)
	}
	req := stub.lastStartAgentReq
	if req == nil {
		t.Fatal("StartAgent 未收到请求")
	}
	if req.GetWorkDir() != "~/projects/nerv" {
		t.Fatalf("work_dir 透传不匹配: got=%q", req.GetWorkDir())
	}
	if req.GetPermissionMode() != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE {
		t.Fatalf("permission_mode 透传不匹配: got=%v", req.GetPermissionMode())
	}
	if req.GetEffort() != "high" {
		t.Fatalf("effort 透传不匹配: got=%q", req.GetEffort())
	}

	// 覆盖其余权限档位与连字符/枚举前缀兼容写法
	modeCases := []struct {
		raw  string
		want nervv1alpha1.PermissionMode
	}{
		{"read_only", nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY},
		{"read-only", nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY},
		{"ask", nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK},
		{"full_auto", nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO},
		{"PERMISSION_MODE_FULL_AUTO", nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO},
	}
	for _, tc := range modeCases {
		stub.lastStartAgentReq = nil
		code, _, errOut = runCLI(
			app,
			"--endpoint", ts.URL,
			"agent", "spawn",
			"--swarm", "sw-spawn-1",
			"--permission-mode", tc.raw,
		)
		if code != clitui.ExitOK {
			t.Fatalf("--permission-mode %s 失败: code=%d err=%s", tc.raw, code, errOut)
		}
		if stub.lastStartAgentReq.GetPermissionMode() != tc.want {
			t.Fatalf("--permission-mode %s 映射错误: got=%v want=%v", tc.raw, stub.lastStartAgentReq.GetPermissionMode(), tc.want)
		}
	}

	// 非法 permission-mode 必须在本地硬拒绝，不发 RPC
	stub.lastStartAgentReq = nil
	code, _, errOut = runCLI(
		app,
		"--endpoint", ts.URL,
		"agent", "spawn",
		"--swarm", "sw-spawn-1",
		"--permission-mode", "god_mode",
	)
	if code != clitui.ExitInvalidArgument || !strings.Contains(errOut, "permission-mode") {
		t.Fatalf("非法 --permission-mode 应返回退出码 2，实际 code=%d err=%q", code, errOut)
	}
	if stub.lastStartAgentReq != nil {
		t.Fatal("非法 --permission-mode 不应触发 StartAgent RPC")
	}
}
