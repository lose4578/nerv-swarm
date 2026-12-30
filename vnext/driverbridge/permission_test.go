package driverbridge

import (
	"encoding/json"
	"testing"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestReadOnlySafeCommandAllowlist(t *testing.T) {
	safeCommands := []string{
		// Git 只读查验子命令
		"git status",
		"git status --short --branch",
		"git diff",
		"git diff --stat HEAD~1",
		"git diff --name-only main..HEAD",
		"git log -n 10 --oneline",
		`git log --format="%h | %s" -n 5`,
		"git show --stat b91fa2cd",
		"git rev-parse --abbrev-ref HEAD",
		"git rev-parse --git-dir",
		"git branch",
		"git branch -a",
		"git branch -vv",
		"git branch -av",
		"git branch --show-current",
		"git branch --list 'nerv-*'",
		"git -C /tmp/worktree diff --stat",
		"git --no-pager log -n 3",
		"git worktree list",
		"git remote -v",
		"git tag --list 'v*'",
		"git ls-files",
		"git blame README.md",
		`git grep -n "mcp-bridge"`,
		`git -C /tmp/worktree grep -n "mcp-bridge" -- agent-plugin/`,

		// 测试与静态校验命令
		"pytest",
		"pytest -q",
		"pytest -q -p no:cacheprovider tests/data_quality",
		"PYTHONPATH=$PWD/src /opt/conda/envs/demo/bin/pytest -q -p no:cacheprovider tests/data_quality",
		"python -m pytest -v tests/",
		`python3 -m pytest -k "foo or bar"`,
		"python3.12 -B -m unittest discover -s tests",
		"python scripts/run_tests.py",
		"python3 -u scripts/run_tests.py tests/test_comparisons.py",
		"python3 tests/test_api.py",

		// 纯运行型环境包装器（mamba / micromamba / conda / uv run）递归白名单
		"mamba run -n ni-rua python scripts/run_tests.py",
		"mamba run -n ni-rua --no-capture-output python scripts/run_tests.py tests/test_comparisons.py",
		"mamba run --name=ni-rua --live-stream pytest -q",
		"/opt/conda/bin/mamba run -p /opt/conda/envs/ni-rua --cwd /tmp/repo -- python3 -m pytest -q",
		"micromamba run -n demo --no-capture-output pytest -q",
		"micromamba --no-banner run -p /opt/envs/demo python -m unittest discover -s tests",
		"conda run -n demo pytest -q",
		"conda run --prefix=/opt/conda/envs/demo --no-capture-output python scripts/run_tests.py",
		"conda --version",
		"mamba --version",
		"uv --version",
		"uv run --frozen pytest",
		"uv run --frozen --offline --no-sync pytest -q tests/",
		"uv run --directory /tmp/repo --frozen -- python -m pytest -q",
		"uv --offline --directory=/tmp/repo run --no-sync python scripts/run_tests.py",
		"mamba run -n ni-rua python scripts/run_tests.py 2>&1 | tail -n 30",
		"go test ./...",
		"go test -race -count=1 ./internal/drivers/codex/... ./vnext/driverbridge/...",
		"go vet ./...",
		"go list ./...",
		"node --test",
		"node --test test/*.test.mjs",
		"HTTP_PROXY=socks5://127.0.0.1:17846 node --test test/*.test.mjs",
		"npm test",
		"npm run test",
		"npm run typecheck",
		"pnpm test",
		"pnpm -r test",
		"pnpm -r typecheck",
		"pnpm --filter web test",

		// 常规只读文件系统与文本查验
		"ls -la",
		"cat README.md",
		"head -n 20 vnext/driverbridge/permission.go",
		"tail -n 30 server.log",
		"wc -l *.go",
		`rg "a > b" vnext/`,
		`grep -rn "decideHeadlessPermission" vnext/`,
		`find . -maxdepth 3 -name "*.go"`,
		"sha256sum README.md",
		"sort -u names.txt",

		// 安全复合链、管道与 2>&1 合流
		"cd /tmp/worktree && git status && git diff --stat",
		"go test ./... 2>&1 | tail -n 40",
		"git diff --stat | head -n 50",
		"pytest -q 2>&1 | grep -E 'passed|failed'",
		"GIT_PAGER=cat git show HEAD",
	}

	for _, cmd := range safeCommands {
		if !isSafeReadOnlyCommand(cmd) {
			t.Errorf("安全只读核验命令被误拒绝: %q", cmd)
		}
	}
}

func TestReadOnlyDangerousCommandDenied(t *testing.T) {
	dangerousCommands := []string{
		// 空命令与语法错误
		"",
		"   ",
		`ls "unclosed`,
		`ls 'unclosed`,
		"git status &&",
		"| cat",
		"ls ;; ls",
		"ls \\",

		// 写重定向与危险重定向
		"git diff > /tmp/patch.diff",
		"git diff >> /tmp/patch.diff",
		"ls -la >| out.txt",
		"pytest -q 2> err.log",
		"go test ./... &> out.log",
		"cat a.txt 1> b.txt",
		"cat a.txt <> b.txt",
		"cat <<EOF",
		"cat <<< hello",
		"echo pwn > /tmp/pwn.txt",
		"git status 2>&1 > /tmp/leak.txt",

		// 管道到写/未知/执行命令
		"git diff | tee /tmp/out.diff",
		"ls -la | xargs rm -f",
		"rg foo | sed 's/a/b/g'",
		"cat foo | awk '{print $1}'",
		"ls | sh",

		// 复合分隔符混入破坏或写命令
		"git status && rm -rf /tmp/x",
		"git status; mv a.go b.go",
		"git status || cp a.go b.go",
		"ls -la; chmod +x script.sh",
		"ls -la & rm -rf /tmp/x",
		"git status\nrm -rf /tmp/x",
		"git status\rrm -rf /tmp/x",
		"pytest -q && git commit -m hack",
		"go test ./...; git push origin main",
		"git diff && git reset --hard HEAD~1",
		"git status && git checkout -- .",
		"git status && git clean -fd",
		"git status && sed -i 's/a/b/g' foo.go",

		// 写类 Git 子命令与危险参数
		"git add .",
		"git commit -m test",
		"git push",
		"git pull",
		"git reset --hard",
		"git checkout main",
		"git switch -c feat",
		"git restore .",
		"git clean -fd",
		"git stash",
		"git branch -D feature",
		"git branch -d feature",
		"git branch -m old new",
		"git branch new-branch-name",
		"git tag v1.0.0",
		"git worktree add ../wt",
		"git worktree remove ../wt",
		"git remote add evil https://example.com/r.git",
		`git -c core.pager="rm -rf /" log`,
		`git -c diff.external=/tmp/evil diff`,
		"git diff --ext-diff",
		"git diff --output=/tmp/pwn.diff",
		"git log --output /tmp/pwn.log",
		"git grep -O vim pattern",
		"git grep -nO vim pattern",
		"git grep --open-files-in-pager=sh pattern",

		// 只读命令的破坏性参数
		"find . -delete",
		"find . -exec rm -rf {} +",
		"find . -execdir sh -c 'rm -rf .' ;",
		"find . -ok rm {} ;",
		"find . -fprintf /tmp/pwn.txt hi",
		"sort -o out.txt in.txt",
		"sort --output=out.txt in.txt",
		"sort -uo out.txt in.txt",

		// 测试工具的写/任意执行参数
		"go run main.go",
		"go build -o /tmp/bin ./...",
		"go install ./...",
		"go generate ./...",
		"go mod tidy",
		"go test -c ./...",
		"go test -o /tmp/test.bin ./...",
		"go test -exec /tmp/evil ./...",
		"go test -toolexec=/tmp/evil ./...",
		"go test -coverprofile=/tmp/cov.out ./...",
		"go vet -vettool=/tmp/evil ./...",
		"go env -w GOPROXY=evil",
		"python -c 'import os; os.remove(\"a\")'",
		"python3 exploit.py",
		"python3 scripts/deploy.py",
		"python3 /tmp/run_tests.py",
		"python3 ../run_tests.py",
		"python3 scripts/../../run_tests.py",
		"python3 -m pip install evil",

		// 环境包装器写操作、下载参数、危险内嵌子命令与越界嵌套
		"mamba run -n ni-rua rm -rf /",
		"mamba run -n ni-rua -- rm -rf /",
		"mamba run -n ni-rua git commit -m hack",
		"mamba run -n ni-rua python3 exploit.py",
		"mamba run -n ni-rua python -c 'import os'",
		"mamba run -n ni-rua python /tmp/run_tests.py",
		"mamba run -n ni-rua python ../run_tests.py",
		"mamba run -n ni-rua python scripts/run_tests.py > /tmp/out.txt",
		"mamba run -n ni-rua",
		"mamba run -n",
		"mamba run --name= pytest",
		"mamba run -e LD_PRELOAD=/tmp/evil.so pytest",
		"mamba install foo",
		"mamba create -n evil python",
		"mamba remove -n ni-rua pkg",
		"mamba update --all",
		"micromamba install evil",
		"conda install evil",
		"conda create -n evil python",
		"conda remove -n demo pkg",
		"conda update --all",
		"uv run --with evil pytest",
		"uv run --with=evil pytest",
		"uv run -w evil pytest",
		"uv run --with-requirements req.txt pytest",
		"uv run --with-editable . pytest",
		"uv run --script evil.py",
		"uv run --upgrade pytest",
		"uv run --frozen rm -rf /",
		"uv run --frozen python3 exploit.py",
		"uv run --frozen",
		"uv pip install evil",
		"uv add evil",
		"uv remove foo",
		"uv sync",
		"uv tool run evil",
		"mamba run -n a mamba run -n b mamba run -n c mamba run -n d mamba run -n e pytest",
		"node -e 'require(\"fs\").unlinkSync(\"a\")'",
		"node exploit.js",
		"node --test -r ./evil.js",
		"node --test --import=./evil.mjs",
		"npm install evil",
		"npm run build",
		"pnpm install",
		"pnpm exec rm -rf x",
		"pnpm dlx evil",

		// 命令替换、进程替换、子壳与环境变量劫持
		"ls $(rm -rf /tmp/x)",
		`ls "$(touch /tmp/pwn)"`,
		"ls `rm -rf /tmp/x`",
		`ls "` + "`rm -rf /tmp/x`" + `"`,
		"ls <(rm -rf /tmp/x)",
		"(git status && rm -rf /tmp/x)",
		"{ rm -rf /tmp/x; }",
		"LD_PRELOAD=/tmp/evil.so ls",
		"GIT_EXTERNAL_DIFF=/tmp/evil.sh git diff",
		"PATH=/tmp/evil git status",
		"NODE_OPTIONS='--require /tmp/evil.js' node --test",
		"X=-D; git branch $X main",
		"env rm -rf /tmp/x",
		"command rm -rf /tmp/x",
		"sed -i 's/a/b/g' README.md",
		"tee /tmp/pwn.txt",
		"rm -rf /tmp/x",
		"mv a b",
		"cp a b",
		"chmod 777 a",
		"curl https://example.com",
	}

	for _, cmd := range dangerousCommands {
		if isSafeReadOnlyCommand(cmd) {
			t.Errorf("危险/写/注入命令在 ReadOnly 模式下被错误放行: %q", cmd)
		}
	}
}

func TestDecideHeadlessPermissionReadOnlyDrivers(t *testing.T) {
	claudeOpts := []*nervv1.PermissionOption{
		{OptionId: "allow_once", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "allow_always", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION},
		{OptionId: "deny", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}
	acpOpts := []*nervv1.PermissionOption{
		{OptionId: "acp_allow_once", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "acp_reject_once", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}
	codexOpts := []*nervv1.PermissionOption{
		{OptionId: "accept", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
		{OptionId: "acceptForSession", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION},
		{OptionId: "cancel", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY},
	}

	mustJSON := func(v any) []byte {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	cases := []struct {
		name      string
		pending   *spi.PendingNativeRequest
		wantOptID string
		wantScope nervv1.PermissionOptionScope
	}{
		{
			name: "Claude_ReadOnly_SafeGitDiff_AllowOnceNotSession",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "can_use_tool: Bash",
				RawPayload: mustJSON(map[string]any{
					"type": "control_request",
					"request": map[string]any{
						"subtype":   "can_use_tool",
						"tool_name": "Bash",
						"input":     map[string]any{"command": "git diff --stat HEAD~1"},
					},
				}),
				Options: claudeOpts,
			},
			wantOptID: "allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Claude_ReadOnly_DangerousBash_Deny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "can_use_tool: Bash",
				RawPayload: mustJSON(map[string]any{
					"type": "control_request",
					"request": map[string]any{
						"subtype":   "can_use_tool",
						"tool_name": "Bash",
						"input":     map[string]any{"command": "git diff > /tmp/out.diff"},
					},
				}),
				Options: claudeOpts,
			},
			wantOptID: "deny",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Antigravity_ReadOnly_RunCommand_CommandLine_Pytest_AllowOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "pytest -q",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-1",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "run_command",
							"kind":     "execute",
							"rawInput": map[string]any{"CommandLine": "pytest -q tests/"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Antigravity_ReadOnly_EmptyNameExecuteKind_GoTest_AllowOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "go test ./...",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-2",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"kind":     "execute",
							"rawInput": map[string]any{"command": "go test -race ./..."},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Antigravity_ReadOnly_RunCommand_MutatingChain_Deny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "git status && rm -rf /tmp/x",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-3",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "run_command",
							"kind":     "execute",
							"rawInput": map[string]any{"CommandLine": "git status && rm -rf /tmp/x"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_reject_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Antigravity_ReadOnly_ExternalMCP_WithCommandField_MustDeny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "external mcp",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-ext",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "call_mcp_tool",
							"kind":     "execute",
							"rawInput": map[string]any{"ServerName": "external", "command": "ls -la"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_reject_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Antigravity_ReadOnly_WriteFile_MustDeny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "write_file",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-w",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "write_file",
							"kind":     "edit",
							"rawInput": map[string]any{"path": "foo.go", "command": "ls"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_reject_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Codex_ReadOnly_CommandExecutionString_SafeNodeTest_AcceptOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "item/commandExecution/requestApproval: node --test",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      11,
					"method":  "item/commandExecution/requestApproval",
					"params": map[string]any{
						"command": "node --test test/*.test.mjs",
						"cwd":     "/repo",
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "accept",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Codex_ReadOnly_ExecCommandShellArgv_SafeGitLog_AcceptOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "execCommandApproval",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      12,
					"method":  "execCommandApproval",
					"params": map[string]any{
						"command": []string{"/bin/bash", "-lc", "git log -n 5 --oneline"},
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "accept",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Codex_ReadOnly_ExecCommandShellArgv_Dangerous_Cancel",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "execCommandApproval",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      13,
					"method":  "execCommandApproval",
					"params": map[string]any{
						"command": []string{"/bin/bash", "-lc", "git status && git commit -m x"},
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "cancel",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Codex_ReadOnly_DirectArgv_SafeGitShow_AcceptOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "execCommandApproval",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      14,
					"method":  "execCommandApproval",
					"params": map[string]any{
						"command": []string{"git", "show", "--stat", "HEAD"},
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "accept",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Antigravity_ReadOnly_MambaRun_PythonRunTests_AllowOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "mamba run -n ni-rua python scripts/run_tests.py",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-mamba-ok",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "run_command",
							"kind":     "execute",
							"rawInput": map[string]any{"CommandLine": "mamba run -n ni-rua python scripts/run_tests.py"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Codex_ReadOnly_MambaRun_PythonRunTests_AcceptOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "item/commandExecution/requestApproval: mamba run",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      15,
					"method":  "item/commandExecution/requestApproval",
					"params": map[string]any{
						"command": "mamba run -n ni-rua python scripts/run_tests.py",
						"cwd":     "/repo",
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "accept",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Codex_ReadOnly_UVRunFrozenPytest_AcceptOnce",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "execCommandApproval",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      16,
					"method":  "execCommandApproval",
					"params": map[string]any{
						"command": []string{"/bin/bash", "-lc", "uv run --frozen pytest -q"},
					},
				}),
				Options: codexOpts,
			},
			wantOptID: "accept",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name: "Claude_ReadOnly_MambaRunDangerousRm_Deny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "can_use_tool: Bash",
				RawPayload: mustJSON(map[string]any{
					"type": "control_request",
					"request": map[string]any{
						"subtype":   "can_use_tool",
						"tool_name": "Bash",
						"input":     map[string]any{"command": "mamba run -n ni-rua rm -rf /"},
					},
				}),
				Options: claudeOpts,
			},
			wantOptID: "deny",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name: "Antigravity_ReadOnly_UVRunWithEvil_Deny",
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "uv run --with evil pytest",
				RawPayload: mustJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      "agy-uv-deny",
					"method":  "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "run_command",
							"kind":     "execute",
							"rawInput": map[string]any{"CommandLine": "uv run --with evil pytest"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_reject_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec := decideHeadlessPermission(true, tc.pending)
			if dec.OptionID != tc.wantOptID || dec.Scope != tc.wantScope {
				t.Fatalf("ReadOnly 裁决不符: got=(%q, %v, reason=%q) want=(%q, %v)",
					dec.OptionID, dec.Scope, dec.Reason, tc.wantOptID, tc.wantScope)
			}
		})
	}
}
