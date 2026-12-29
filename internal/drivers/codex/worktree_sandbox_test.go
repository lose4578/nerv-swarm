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

func createTestRepoAndLinkedWorktree(t *testing.T) (repoDir, wtDir, wantGitDir, wantCommonDir string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skipf("本机未安装 git，跳过 linked worktree 测试: %v", err)
	}

	base := t.TempDir()
	repoDir = filepath.Join(base, "repo")
	wtDir = filepath.Join(base, "wt-codex")

	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("执行 git %v 失败: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	runGit("init", "-q", repoDir)
	runGit("-C", repoDir, "config", "user.email", "codex-test@example.com")
	runGit("-C", repoDir, "config", "user.name", "codex-test")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatalf("写入初始文件失败: %v", err)
	}
	runGit("-C", repoDir, "add", "README.md")
	runGit("-C", repoDir, "commit", "-qm", "init")
	runGit("-C", repoDir, "worktree", "add", "-q", "-b", "nerv/codex-wt", wtDir)

	rawGitDir := runGit("-C", wtDir, "rev-parse", "--path-format=absolute", "--git-dir")
	rawCommonDir := runGit("-C", wtDir, "rev-parse", "--path-format=absolute", "--git-common-dir")
	var ok bool
	if wantGitDir, ok = canonicalExistingDir(rawGitDir); !ok {
		t.Fatalf("规范化 gitdir 失败: %s", rawGitDir)
	}
	if wantCommonDir, ok = canonicalExistingDir(rawCommonDir); !ok {
		t.Fatalf("规范化 commondir 失败: %s", rawCommonDir)
	}
	return repoDir, wtDir, wantGitDir, wantCommonDir
}

func TestCodex_ResolveLinkedGitWorktreeWritableRoots(t *testing.T) {
	// 1. 普通非 Git 目录应返回空切片
	plainDir := t.TempDir()
	if got := resolveLinkedGitWorktreeWritableRoots(plainDir); len(got) != 0 {
		t.Fatalf("普通目录不应生成 writableRoots，实际: %v", got)
	}
	if got := resolveLinkedGitWorktreeWritableRoots(""); len(got) != 0 {
		t.Fatalf("空目录不应生成 writableRoots，实际: %v", got)
	}

	// 2. 常规主仓库（.git 为目录）不应生成 writableRoots；真实 linked worktree（含其子目录）必须返回 [gitdir, commondir]
	repoDir, wtDir, wantGitDir, wantCommonDir := createTestRepoAndLinkedWorktree(t)
	if got := resolveLinkedGitWorktreeWritableRoots(repoDir); len(got) != 0 {
		t.Fatalf("常规主仓库 (.git 目录) 不应生成 linked worktree writableRoots，实际: %v", got)
	}

	want := []string{wantGitDir, wantCommonDir}
	if got := resolveLinkedGitWorktreeWritableRoots(wtDir); !slices.Equal(got, want) {
		t.Fatalf("linked worktree 根目录解析不符: got=%v want=%v", got, want)
	}

	nestedDir := filepath.Join(wtDir, "sub", "pkg")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if got := resolveLinkedGitWorktreeWritableRoots(nestedDir); !slices.Equal(got, want) {
		t.Fatalf("linked worktree 子目录解析不符: got=%v want=%v", got, want)
	}

	// 3. 相对路径 gitdir 文件（含 commondir）也能解析为规范绝对路径
	synBase := t.TempDir()
	synCommon := filepath.Join(synBase, "main-repo", ".git")
	synGitDir := filepath.Join(synCommon, "worktrees", "rel-wt")
	synWT := filepath.Join(synBase, "worktrees", "rel-wt")
	for _, d := range []string{synGitDir, synWT} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(synGitDir, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(synWT, ".git"), []byte("gitdir: ../../main-repo/.git/worktrees/rel-wt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	wantSynGit, _ := canonicalExistingDir(synGitDir)
	wantSynCommon, _ := canonicalExistingDir(synCommon)
	if got := resolveLinkedGitWorktreeWritableRoots(synWT); !slices.Equal(got, []string{wantSynGit, wantSynCommon}) {
		t.Fatalf("相对路径 linked worktree 解析不符: got=%v want=%v", got, []string{wantSynGit, wantSynCommon})
	}

	// 4. 损坏或指向不存在目录的 .git 文件应安全返回空
	brokenDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(brokenDir, ".git"), []byte("gitdir: /nonexistent/path/worktrees/x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := resolveLinkedGitWorktreeWritableRoots(brokenDir); len(got) != 0 {
		t.Fatalf("悬空 gitdir 应返回空，实际: %v", got)
	}
}

func TestCodex_WorktreeWritableRootsByPermissionModeAndRPC(t *testing.T) {
	_, wtDir, wantGitDir, wantCommonDir := createTestRepoAndLinkedWorktree(t)
	plainDir := t.TempDir()

	wantRoots := []string{wantGitDir, wantCommonDir}
	wantCLIArg := "sandbox_workspace_write.writable_roots=" + formatTOMLStringArray(wantRoots)

	// 1. 按 PermissionMode 与目录类型验证 buildHolderSpawnSpec 参数注入
	cases := []struct {
		name     string
		dir      string
		mode     nervv1alpha1.PermissionMode
		wantRoot bool
	}{
		{"Worktree+AUTO_WORKSPACE", wtDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, true},
		{"Worktree+ASK", wtDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK, true},
		{"Worktree+READ_ONLY", wtDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY, false},
		{"Worktree+FULL_AUTO", wtDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO, false},
		{"Worktree+UNSPECIFIED", wtDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, false},
		{"PlainDir+AUTO_WORKSPACE", plainDir, nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hs := buildHolderSpawnSpec(spi.SpawnSpec{
				InstanceID:     "inst-wt-roots",
				WorkDir:        tc.dir,
				PermissionMode: tc.mode,
			}, 1)
			hasArg := slices.Contains(hs.GetArgs(), wantCLIArg)
			if hasArg != tc.wantRoot {
				t.Fatalf("CLI writable_roots 注入不符: got=%v want=%v args=%v", hasArg, tc.wantRoot, hs.GetArgs())
			}
			if !tc.wantRoot {
				for _, a := range hs.GetArgs() {
					if strings.HasPrefix(a, "sandbox_workspace_write.writable_roots=") {
						t.Fatalf("不应注入 writable_roots 参数，实际 args=%v", hs.GetArgs())
					}
				}
			}
		})
	}

	// 2. 端到端 mock RPC 校验 thread/start 与 thread/resume 携带 config.sandbox_workspace_write.writable_roots
	mockDir := t.TempDir()
	rpcLog := filepath.Join(mockDir, "rpc.jsonl")
	fakeBin := filepath.Join(mockDir, "codex")
	script := `#!/bin/sh
if [ "$1" != "app-server" ] || [ "$2" != "--stdio" ]; then
  echo "bad args: $*" >&2
  exit 2
fi
exec python3 -u -c '
import sys, json, os
log_path = os.environ["MOCK_CODEX_RPC_LOG"]
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    with open(log_path, "a") as f:
        f.write(line + "\n")
    m = msg.get("method", "")
    mid = msg.get("id")
    if m == "initialize":
        print(json.dumps({"id": mid, "result": {"userAgent": "mock-codex/0.180.0"}}), flush=True)
    elif m in ("thread/start", "thread/resume"):
        tid = msg.get("params", {}).get("threadId", "thr-wt-1")
        print(json.dumps({"id": mid, "result": {"thread": {"id": tid}}}), flush=True)
'
`
	if err := os.WriteFile(fakeBin, []byte(script), 0o755); err != nil {
		t.Fatalf("写入 mock codex 失败: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	drv := New(WithStateRootDir(t.TempDir()), WithBinary(fakeBin), WithAddressSpaceChecker(nil))
	opKey := func(id string) *nervv1.OpKey {
		return &nervv1.OpKey{Issuer: "hub", SubjectId: "run", TargetScope: "sw/ag", OpId: id}
	}

	hSpawn, res, err := drv.Spawn(ctx, opKey("spawn-wt"), spi.SpawnSpec{
		InstanceID:     "codex-wt-spawn",
		RunEpoch:       1,
		Binary:         fakeBin,
		WorkDir:        wtDir,
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		Effort:         "high",
		ExtraEnv:       map[string]string{"MOCK_CODEX_RPC_LOG": rpcLog},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn(worktree) 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), hSpawn, opKey("close-wt-spawn"), spi.CloseTerminateOwned)
	}()

	hResume, rRes, err := drv.Resume(ctx, opKey("resume-wt"), spi.ResumeSpec{
		NativeSessionID: "thr-wt-existing",
		Spawn: spi.SpawnSpec{
			InstanceID:     "codex-wt-resume",
			RunEpoch:       1,
			Binary:         fakeBin,
			WorkDir:        wtDir,
			PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
			ExtraEnv:       map[string]string{"MOCK_CODEX_RPC_LOG": rpcLog},
		},
	})
	if err != nil || rRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Resume(worktree) 失败: res=%+v err=%v", rRes, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), hResume, opKey("close-wt-resume"), spi.CloseTerminateOwned)
	}()

	rawLog, err := os.ReadFile(rpcLog)
	if err != nil {
		t.Fatalf("读取 RPC 日志失败: %v", err)
	}
	var gotStart, gotResume map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(rawLog)), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		params, _ := m["params"].(map[string]any)
		switch m["method"] {
		case "thread/start":
			gotStart = params
		case "thread/resume":
			gotResume = params
		}
	}

	assertWritableRoots := func(label string, params map[string]any, wantEffort string) {
		t.Helper()
		cfg, _ := params["config"].(map[string]any)
		if wantEffort != "" && cfg["model_reasoning_effort"] != wantEffort {
			t.Fatalf("%s 丢失 model_reasoning_effort: got=%+v", label, cfg)
		}
		sww, _ := cfg["sandbox_workspace_write"].(map[string]any)
		rawArr, _ := sww["writable_roots"].([]any)
		got := make([]string, 0, len(rawArr))
		for _, v := range rawArr {
			if s, ok := v.(string); ok {
				got = append(got, s)
			}
		}
		if !slices.Equal(got, wantRoots) {
			t.Fatalf("%s config.sandbox_workspace_write.writable_roots 不符: got=%v want=%v (params=%+v)", label, got, wantRoots, params)
		}
	}

	assertWritableRoots("thread/start", gotStart, "high")
	assertWritableRoots("thread/resume", gotResume, "")
}

// TestCodex_RealAppServerLinkedWorktreeGitCommit 在本机存在 codex 二进制时真实验证：
// buildHolderSpawnSpec + thread/start 注入 writable_roots 后，codex app-server 返回的 workspaceWrite 沙箱
// 包含 [gitdir, commondir]，且在 excludeSlashTmp=true 下也能在 linked worktree 内成功执行 git add & git commit。
func TestCodex_RealAppServerLinkedWorktreeGitCommit(t *testing.T) {
	codexBin, err := exec.LookPath(DriverName)
	if err != nil {
		t.Skipf("本机未安装 codex，跳过真实 app-server linked worktree 沙箱验证: %v", err)
	}

	_, wtDir, wantGitDir, wantCommonDir := createTestRepoAndLinkedWorktree(t)
	codexHome := t.TempDir()
	wantRoots := []string{wantGitDir, wantCommonDir}

	hs := buildHolderSpawnSpec(spi.SpawnSpec{
		InstanceID:     "inst-real-codex-wt",
		Binary:         codexBin,
		WorkDir:        wtDir,
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		ExtraEnv:       map[string]string{"CODEX_HOME": codexHome},
	}, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, hs.GetCommand(), hs.GetArgs()...)
	cmd.Dir = wtDir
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

	threadStartReq, err := json.Marshal(map[string]any{
		"id":     2,
		"method": "thread/start",
		"params": map[string]any{
			"cwd":            wtDir,
			"sandbox":        "workspace-write",
			"approvalPolicy": "never",
			"config": map[string]any{
				"sandbox_workspace_write": map[string]any{
					"writable_roots": wantRoots,
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	execReq, err := json.Marshal(map[string]any{
		"id":     3,
		"method": "command/exec",
		"params": map[string]any{
			"cwd":     wtDir,
			"command": []string{"/bin/sh", "-c", "echo updated >> README.md && git add README.md && git commit -m 'codex wt commit ok'"},
			"sandboxPolicy": map[string]any{
				"type":            "workspaceWrite",
				"writableRoots":   wantRoots,
				"excludeSlashTmp": true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	frames := []string{
		`{"id":1,"method":"initialize","params":{"clientInfo":{"name":"nerv-wt-test","version":"0.1.0"}}}` + "\n",
		`{"method":"initialized"}` + "\n",
		string(threadStartReq) + "\n",
		string(execReq) + "\n",
	}
	for _, f := range frames {
		if _, err := io.WriteString(stdin, f); err != nil {
			t.Fatalf("写入 codex stdin 失败: %v (stderr=%s)", err, stderrBuf.String())
		}
	}

	fr := shared.NewFrameReader(stdout, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	var sawThreadStart, sawExec bool
	for !sawThreadStart || !sawExec {
		raw, err := fr.NextFrame()
		if err != nil {
			t.Fatalf("读取真实 codex app-server 输出失败: %v (stderr=%s)", err, stderrBuf.String())
		}
		var env rpcEnvelope
		if json.Unmarshal(raw, &env) != nil {
			continue
		}
		switch canonicalJSONID(env.ID) {
		case "2":
			if env.Error != nil {
				t.Fatalf("thread/start 返回错误: %s", env.Error.Error())
			}
			var res struct {
				Sandbox struct {
					Type          string   `json:"type"`
					WritableRoots []string `json:"writableRoots"`
				} `json:"sandbox"`
			}
			if err := json.Unmarshal(env.Result, &res); err != nil {
				t.Fatalf("解析 thread/start sandbox 失败: %v (raw=%s)", err, string(env.Result))
			}
			if res.Sandbox.Type != "workspaceWrite" || !slices.Equal(res.Sandbox.WritableRoots, wantRoots) {
				t.Fatalf("thread/start 生效的 sandbox.writableRoots 不符: got=%+v wantRoots=%v", res.Sandbox, wantRoots)
			}
			sawThreadStart = true
		case "3":
			if env.Error != nil {
				t.Fatalf("command/exec 返回错误: %s", env.Error.Error())
			}
			var res struct {
				ExitCode int    `json:"exitCode"`
				Stdout   string `json:"stdout"`
				Stderr   string `json:"stderr"`
			}
			if err := json.Unmarshal(env.Result, &res); err != nil {
				t.Fatalf("解析 command/exec 响应失败: %v", err)
			}
			if res.ExitCode != 0 {
				t.Fatalf("linked worktree 内执行 git add && git commit 失败 (exit=%d): stdout=%q stderr=%q",
					res.ExitCode, res.Stdout, res.Stderr)
			}
			sawExec = true
		}
	}
	if !sawThreadStart || !sawExec {
		t.Fatalf("未完成全部预期 RPC 响应: threadStart=%v exec=%v", sawThreadStart, sawExec)
	}
	_ = fmt.Sprintf("verified %s", wtDir)
}
