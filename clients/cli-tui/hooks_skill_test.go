package clitui_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clitui "github.com/nerv-project/nerv/clients/cli-tui"
)

func sha256File(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取文件 %s 失败: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// TestHooksInstallUninstallReversibleAndIdempotent 验证全部 6 家 Harness 满足 T15 零套壳配置差分门禁：
// 1. 卸载后 100% SHA-256 完全一致零残留；
// 2. 保留用户原有奇异格式、键顺序与无尾换行；
// 3. 中途中断残留临时文件与重复安装/卸载 100% 幂等。
func TestHooksInstallUninstallReversibleAndIdempotent(t *testing.T) {
	app := newTestApp(nil, false)

	harnesses := []struct {
		name     string
		existing []string // 多种既有文件内容基线（含奇异缩进、无尾换行、空对象等）
	}{
		{
			name: "claude",
			existing: []string{
				"{\n    \"theme\": \"dark\",\n    \"model\": \"claude-opus\"\n}\n",
				`{"custom":true,"nested":{"a":1,"b":"nerv_managed_hook"}}`, // 无尾换行 + 嵌套同名字符串
				"{}",
			},
		},
		{
			name: "codex",
			existing: []string{
				"model = \"gpt-5\"\napproval_policy = \"on-request\"\n",
				"model = \"gpt-5\" # 无尾换行",
				"",
			},
		},
		{
			name: "antigravity",
			existing: []string{
				"{\r\n  \"hooks\": [{\"name\":\"user\"}]\r\n}\r\n",
			},
		},
		{
			name: "opencode",
			existing: []string{
				"{\n\t\"provider\": \"openai\"\n}\n",
			},
		},
		{
			name: "pi",
			existing: []string{
				"{\n  \"extensions\": [\"foo\"]\n}",
			},
		},
		{
			name: "dsh",
			existing: []string{
				"[ui]\nport = 8080\n",
				"[ui]\nport = 8080",
			},
		},
	}

	for _, hc := range harnesses {
		// 场景 A：原文件不存在 -> 安装创建 -> 重复安装幂等 -> 卸载彻底删除零残留
		t.Run(hc.name+"/new_file_clean_remove", func(t *testing.T) {
			home := t.TempDir()
			cfgPath, err := clitui.HookConfigPath(home, hc.name)
			if err != nil {
				t.Fatal(err)
			}

			code, _, errOut := runCLI(app, "hooks", "install", hc.name, "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("hooks install 失败 code=%d err=%s", code, errOut)
			}
			if _, err := os.Stat(cfgPath); err != nil {
				t.Fatalf("安装后目标文件应存在: %v", err)
			}
			firstHash := sha256File(t, cfgPath)

			// 模拟中途中断遗留临时文件后重跑 install（必须幂等且清理临时文件）
			staleTmp := cfgPath + ".nerv-hook.tmp-crash999"
			if err := os.WriteFile(staleTmp, []byte("partial-garbage"), 0o644); err != nil {
				t.Fatal(err)
			}
			code, _, errOut = runCLI(app, "hooks", "install", hc.name, "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("重复 hooks install 失败 code=%d err=%s", code, errOut)
			}
			if _, err := os.Stat(staleTmp); !os.IsNotExist(err) {
				t.Fatalf("重跑 install 后未清理残留临时文件 %s", staleTmp)
			}
			if got := sha256File(t, cfgPath); got != firstHash {
				t.Fatalf("重复 install 非幂等: first=%s second=%s", firstHash, got)
			}

			// 卸载后原新建文件应被彻底删除
			code, _, errOut = runCLI(app, "hooks", "uninstall", hc.name, "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("hooks uninstall 失败 code=%d err=%s", code, errOut)
			}
			if _, err := os.Stat(cfgPath); !os.IsNotExist(err) {
				t.Fatalf("卸载后新建文件未清除: %s", cfgPath)
			}
			// 重复卸载幂等
			code, _, errOut = runCLI(app, "hooks", "uninstall", hc.name, "--home", home)
			if code != clitui.ExitOK {
				t.Fatalf("重复 hooks uninstall 应幂等成功: code=%d err=%s", code, errOut)
			}
		})

		// 场景 B：原文件已存在 -> 安装保留全部用户键且语法合法 -> 卸载后 100% SHA-256 完全一致
		for idx, origContent := range hc.existing {
			t.Run(hc.name+"/existing_exact_sha256_"+string(rune('0'+idx)), func(t *testing.T) {
				home := t.TempDir()
				cfgPath, err := clitui.HookConfigPath(home, hc.name)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(cfgPath), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(cfgPath, []byte(origContent), 0o644); err != nil {
					t.Fatal(err)
				}
				baselineHash := sha256File(t, cfgPath)

				// 首次安装
				code, _, errOut := runCLI(app, "hooks", "install", hc.name, "--home", home)
				if code != clitui.ExitOK {
					t.Fatalf("hooks install 失败 code=%d err=%s", code, errOut)
				}
				installedBytes, err := os.ReadFile(cfgPath)
				if err != nil {
					t.Fatal(err)
				}
				if strings.HasSuffix(cfgPath, ".json") && !json.Valid(installedBytes) {
					t.Fatalf("安装后 JSON 语法非法:\n%s", string(installedBytes))
				}
				if !strings.Contains(string(installedBytes), "nerv_managed_hook") {
					t.Fatalf("安装后缺少托管块/键:\n%s", string(installedBytes))
				}

				// 幂等重装
				installedHash := sha256File(t, cfgPath)
				code, _, errOut = runCLI(app, "hooks", "install", hc.name, "--home", home)
				if code != clitui.ExitOK {
					t.Fatalf("二次 hooks install 失败: %s", errOut)
				}
				if got := sha256File(t, cfgPath); got != installedHash {
					t.Fatalf("二次 hooks install 非幂等")
				}

				// 模拟卸载前存在临时中断文件
				staleTmp := cfgPath + ".nerv-hook.tmp-aborted"
				if err := os.WriteFile(staleTmp, []byte("aborted"), 0o644); err != nil {
					t.Fatal(err)
				}

				// 卸载后必须与基线 100% SHA-256 完全一致
				code, _, errOut = runCLI(app, "hooks", "uninstall", hc.name, "--home", home)
				if code != clitui.ExitOK {
					t.Fatalf("hooks uninstall 失败 code=%d err=%s", code, errOut)
				}
				if _, err := os.Stat(staleTmp); !os.IsNotExist(err) {
					t.Fatalf("卸载后残留临时文件未清理")
				}
				restoredHash := sha256File(t, cfgPath)
				if restoredHash != baselineHash {
					restoredBytes, _ := os.ReadFile(cfgPath)
					t.Fatalf("卸载后 SHA-256 与基线不一致！\nwant=%s (%q)\ngot =%s (%q)",
						baselineHash, origContent, restoredHash, string(restoredBytes))
				}
			})
		}
	}
}

// TestSkillSingleSourceRoleCardsAndMCPHygieneLimits 验证 Doc 02 §3.4 CI 硬门禁：
// 6 张角色卡全齐、每张 <= 5 行且 <= 480 UTF-8 字节、<= 6 条 MCP 工具卫生句且每条 <= 1 句。
func TestSkillSingleSourceRoleCardsAndMCPHygieneLimits(t *testing.T) {
	cards := clitui.BuiltinRoleCards()
	wantRoles := []string{"coordinator", "worker", "verifier", "monitor", "envoy", "doc-gardener"}
	if len(cards) != len(wantRoles) {
		t.Fatalf("内置角色卡数量不符: got=%d want=%d", len(cards), len(wantRoles))
	}
	seen := make(map[string]bool)
	for _, rc := range cards {
		seen[rc.Role] = true
		if len(rc.Lines) == 0 || len(rc.Lines) > clitui.MaxRoleCardLines {
			t.Fatalf("角色卡 %s 行数越界: %d（上限 %d）", rc.Role, len(rc.Lines), clitui.MaxRoleCardLines)
		}
		text := rc.Text()
		if len([]byte(text)) > clitui.MaxRoleCardBytes {
			t.Fatalf("角色卡 %s UTF-8 字节数越界: %d（上限 %d）", rc.Role, len([]byte(text)), clitui.MaxRoleCardBytes)
		}
	}
	for _, r := range wantRoles {
		if !seen[r] {
			t.Fatalf("缺少内置角色卡: %s", r)
		}
	}

	rules := clitui.BuiltinMCPHygieneRules()
	if len(rules) == 0 || len(rules) > clitui.MaxMCPHygieneRules {
		t.Fatalf("MCP 卫生规则条数越界: %d（上限 %d）", len(rules), clitui.MaxMCPHygieneRules)
	}
	for _, r := range rules {
		// 每工具 <= 1 句（按中文句号计数 <= 1）
		if strings.Count(r.Rule, "。") > 1 {
			t.Fatalf("MCP 工具卫生规则 %s 超过 1 句: %s", r.ToolField, r.Rule)
		}
	}

	// 验证 CLI `--skill` 文本与 `--json --skill` 均从单源输出
	app := newTestApp(nil, true)
	code, outMD, errOut := runCLI(app, "--skill")
	if code != clitui.ExitOK {
		t.Fatalf("--skill 失败 code=%d err=%s", code, errOut)
	}
	for _, r := range wantRoles {
		if !strings.Contains(outMD, "### "+r) {
			t.Fatalf("--skill Markdown 输出缺少角色 %s", r)
		}
	}

	code, outJSON, errOut := runCLI(app, "--json", "--skill")
	if code != clitui.ExitOK {
		t.Fatalf("--json --skill 失败 code=%d err=%s", code, errOut)
	}
	var doc clitui.SkillDocument
	if err := json.Unmarshal([]byte(outJSON), &doc); err != nil {
		t.Fatalf("解析 --json --skill 失败: %v", err)
	}
	if len(doc.RoleCards) != 6 || len(doc.MCPHygieneRules) != 6 {
		t.Fatalf("--json --skill 单源数量不符: roles=%d rules=%d", len(doc.RoleCards), len(doc.MCPHygieneRules))
	}
}
