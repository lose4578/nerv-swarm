package driverbridge

import (
	"encoding/json"
	"testing"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestDecideHeadlessPermissionMinimalBoundaries(t *testing.T) {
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
		readOnly  bool
		pending   *spi.PendingNativeRequest
		wantOptID string
		wantScope nervv1.PermissionOptionScope
	}{
		{
			name:     "ReadOnly_拦截显式Write工具",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "can_use_tool: Write",
				RawPayload: mustJSON(map[string]any{
					"request": map[string]any{"tool_name": "Write"},
				}),
				Options: claudeOpts,
			},
			wantOptID: "deny",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name:     "ReadOnly_拦截Antigravity显式write_file",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "write_file",
				RawPayload: mustJSON(map[string]any{
					"method": "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{"name": "write_file", "kind": "edit"},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_reject_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name:     "ReadOnly_拦截Codex显式fileChange",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "item/fileChange/requestApproval",
				RawPayload: mustJSON(map[string]any{
					"method": "item/fileChange/requestApproval",
				}),
				Options: codexOpts,
			},
			wantOptID: "cancel",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name:     "ReadOnly_放行Shell测试命令与循环脚本不再白名单误杀",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "mamba run -n ni-rua python scripts/run_tests.py",
				RawPayload: mustJSON(map[string]any{
					"method": "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "run_command",
							"kind":     "execute",
							"rawInput": map[string]any{"CommandLine": "for i in 1 2 3; do mamba run -n ni-rua python scripts/run_tests.py; done"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name:     "ReadOnly_放行Codex测试提权commandExecution",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "item/commandExecution/requestApproval",
				RawPayload: mustJSON(map[string]any{
					"method": "item/commandExecution/requestApproval",
					"params": map[string]any{"command": "mamba run -n ni-rua pytest -q"},
				}),
				Options: codexOpts,
			},
			wantOptID: "acceptForSession",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
		},
		{
			name:     "ReadOnly_不干扰模型调用个人MCP工具",
			readOnly: true,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "call_mcp_tool",
				RawPayload: mustJSON(map[string]any{
					"method": "session/request_permission",
					"params": map[string]any{
						"toolCall": map[string]any{
							"name":     "call_mcp_tool",
							"kind":     "execute",
							"rawInput": map[string]any{"ServerName": "serena"},
						},
					},
				}),
				Options: acpOpts,
			},
			wantOptID: "acp_allow_once",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			name:     "ReadWrite_自动批准显式Write工具",
			readOnly: false,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
				Summary: "can_use_tool: Write",
				RawPayload: mustJSON(map[string]any{
					"request": map[string]any{"tool_name": "Write"},
				}),
				Options: claudeOpts,
			},
			wantOptID: "allow_always",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
		},
		{
			name:     "无头会话一律拦截AskUserQuestion防挂起",
			readOnly: false,
			pending: &spi.PendingNativeRequest{
				Kind:    nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
				Summary: "AskUserQuestion",
				RawPayload: mustJSON(map[string]any{
					"request": map[string]any{"tool_name": "AskUserQuestion"},
				}),
				Options: claudeOpts,
			},
			wantOptID: "deny",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
		{
			name:      "空权限请求直接拒绝",
			readOnly:  false,
			pending:   nil,
			wantOptID: "deny",
			wantScope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := decideHeadlessPermission(tc.readOnly, tc.pending)
			if got.OptionID != tc.wantOptID || got.Scope != tc.wantScope {
				t.Fatalf("权限裁决不符: got=(%s, %s, reason=%q) want=(%s, %s)",
					got.OptionID, got.Scope, got.Reason, tc.wantOptID, tc.wantScope)
			}
		})
	}
}
