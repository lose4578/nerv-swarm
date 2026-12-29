package driverbridge

import (
	"encoding/json"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

type parsedPermissionMeta struct {
	toolName   string
	toolKind   string
	method     string
	serverName string
	summary    string
	command    parsedCommandInput
}

var readOnlyToolNames = map[string]struct{}{
	"read":              {},
	"read_file":         {},
	"view_file":         {},
	"view_file_outline": {},
	"view_code_item":    {},
	"glob":              {},
	"grep":              {},
	"grep_search":       {},
	"find_by_name":      {},
	"find_files":        {},
	"list_dir":          {},
	"ls":                {},
	"search_files":      {},
	"codebase_search":   {},
	"toolsearch":        {},
	"list_resources":    {},
	"read_resource":     {},
	"listmcpresources":  {},
	"readmcpresource":   {},
	"list":              {},
}

var mutatingToolNames = map[string]struct{}{
	"bash":                       {},
	"run_command":                {},
	"execute":                    {},
	"shell":                      {},
	"write":                      {},
	"write_file":                 {},
	"write_to_file":              {},
	"edit":                       {},
	"edit_file":                  {},
	"multi_edit":                 {},
	"replace_file_content":       {},
	"multi_replace_file_content": {},
	"notebookedit":               {},
	"delete_file":                {},
	"apply_patch":                {},
}

// decideHeadlessPermission 为 vNext 无头受管会话给出确定性权限裁决，根治权限回调挂起死锁：
//  1. 人工提问类（BLOCKED_KIND_QUESTION / AskUserQuestion）直接拒绝并提示自主推进；
//  2. NERV 自身 MCP 工具或纯只读类工具一律立即批准（优先会话级 ALLOW_ALWAYS，其次 ALLOW_ONCE）；
//  3. ReadOnly=true 会话仅对白名单内的只读查验与测试命令（如 git diff/status/log、pytest、go test、node --test 等）
//     批准单次 ALLOW_ONCE（绝不提升为会话级放行），其余写文件、破坏/未知命令或外部写工具立即回 DENY；
//  4. ReadOnly=false 可写工作区 Worker 自动批准工作区工具调用。
func decideHeadlessPermission(readOnly bool, pending *spi.PendingNativeRequest) spi.PermissionDecision {
	if pending == nil {
		return spi.PermissionDecision{
			OptionID: "deny",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
			Reason:   "无效的空权限请求",
		}
	}

	meta := extractPermissionMeta(pending)
	if pending.Kind == nervv1.BlockedKind_BLOCKED_KIND_QUESTION || strings.EqualFold(meta.toolName, "AskUserQuestion") {
		return selectDenyDecision(pending.Options, "当前为无头受管会话，无法人工交互，请基于现有上下文自主决策或向公告板汇报阻塞")
	}

	if isNervMCPPermission(meta) || isReadOnlyPermission(meta) {
		return selectAllowDecision(pending.Options)
	}

	if readOnly {
		if isCommandExecutionPermission(meta) && isSafeReadOnlyCommandInput(meta.command) {
			return selectAllowOnceDecision(pending.Options)
		}
		return selectDenyDecision(pending.Options, "只读受管会话禁止写文件、写/危险命令或调用非 NERV 外部写工具，请仅使用只读查验与测试命令完成核验")
	}

	return selectAllowDecision(pending.Options)
}

func extractPermissionMeta(pending *spi.PendingNativeRequest) parsedPermissionMeta {
	meta := parsedPermissionMeta{
		summary: strings.TrimSpace(pending.Summary),
	}
	if len(pending.RawPayload) == 0 {
		return meta
	}

	var envelope struct {
		Method     string `json:"method"`
		Permission string `json:"permission"`
		Request    *struct {
			Subtype  string          `json:"subtype"`
			ToolName string          `json:"tool_name"`
			Input    json.RawMessage `json:"input"`
		} `json:"request"`
		Params *struct {
			ServerName string          `json:"serverName"`
			Server     string          `json:"server"`
			Command    json.RawMessage `json:"command"`
			ToolCall   *struct {
				Name     string          `json:"name"`
				Title    string          `json:"title"`
				Kind     string          `json:"kind"`
				RawInput json.RawMessage `json:"rawInput"`
				Args     json.RawMessage `json:"args"`
				Input    json.RawMessage `json:"input"`
			} `json:"toolCall"`
		} `json:"params"`
	}
	if json.Unmarshal(pending.RawPayload, &envelope) != nil {
		return meta
	}

	meta.method = strings.TrimSpace(envelope.Method)
	var rawInputs []json.RawMessage
	var directCmd json.RawMessage

	if envelope.Request != nil && strings.TrimSpace(envelope.Request.ToolName) != "" {
		meta.toolName = strings.TrimSpace(envelope.Request.ToolName)
		if len(envelope.Request.Input) > 0 {
			rawInputs = append(rawInputs, envelope.Request.Input)
		}
	}
	if envelope.Params != nil {
		if srv := firstNonEmpty(envelope.Params.ServerName, envelope.Params.Server); srv != "" {
			meta.serverName = srv
		}
		if len(envelope.Params.Command) > 0 {
			directCmd = envelope.Params.Command
		}
		if tc := envelope.Params.ToolCall; tc != nil {
			if meta.toolName == "" {
				meta.toolName = strings.TrimSpace(tc.Name)
			}
			meta.toolKind = strings.TrimSpace(tc.Kind)
			if len(tc.RawInput) > 0 {
				rawInputs = append(rawInputs, tc.RawInput)
			}
			if len(tc.Args) > 0 {
				rawInputs = append(rawInputs, tc.Args)
			}
			if len(tc.Input) > 0 {
				rawInputs = append(rawInputs, tc.Input)
			}
		}
	}
	if meta.toolName == "" && strings.TrimSpace(envelope.Permission) != "" {
		meta.toolName = strings.TrimSpace(envelope.Permission)
	}

	if meta.serverName == "" {
		meta.serverName = extractServerNameFromRawInputs(rawInputs...)
	}
	meta.command = extractCommandFromRawInputs(directCmd, rawInputs...)
	return meta
}

func extractServerNameFromRawInputs(rawInputs ...json.RawMessage) string {
	for _, raw := range rawInputs {
		if len(raw) == 0 {
			continue
		}
		var obj struct {
			ServerName      string `json:"ServerName"`
			ServerNameCamel string `json:"serverName"`
			ServerNameSnake string `json:"server_name"`
			Server          string `json:"server"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		if srv := firstNonEmpty(obj.ServerName, obj.ServerNameCamel, obj.ServerNameSnake, obj.Server); srv != "" {
			return srv
		}
	}
	return ""
}

func isNervMCPServer(serverName string) bool {
	s := strings.ToLower(strings.TrimSpace(serverName))
	return s == "nerv" || strings.HasPrefix(s, "nerv_")
}

func isNervMCPPermission(meta parsedPermissionMeta) bool {
	lowerTool := strings.ToLower(strings.TrimSpace(meta.toolName))
	if strings.HasPrefix(lowerTool, "mcp__nerv") || strings.HasPrefix(lowerTool, "nerv_") {
		return true
	}
	if (lowerTool == "call_mcp_tool" || lowerTool == "list_resources" || lowerTool == "read_resource" || lowerTool == "") &&
		isNervMCPServer(meta.serverName) {
		return true
	}
	if strings.HasPrefix(strings.ToLower(meta.method), "mcpserver/") && isNervMCPServer(meta.serverName) {
		return true
	}
	lowerSummary := strings.ToLower(meta.summary)
	if strings.Contains(lowerSummary, "mcp__nerv") || strings.Contains(lowerSummary, "can_use_tool: nerv_") {
		return true
	}
	return false
}

func isReadOnlyPermission(meta parsedPermissionMeta) bool {
	lowerTool := strings.ToLower(strings.TrimSpace(meta.toolName))
	if _, mut := mutatingToolNames[lowerTool]; mut {
		return false
	}
	lowerMethod := strings.ToLower(strings.TrimSpace(meta.method))
	if strings.Contains(lowerMethod, "commandexecution") || strings.Contains(lowerMethod, "filechange") {
		return false
	}
	lowerKind := strings.ToLower(strings.TrimSpace(meta.toolKind))
	if lowerKind == "read" || lowerKind == "search" {
		return true
	}
	if _, ok := readOnlyToolNames[lowerTool]; ok {
		return true
	}
	return false
}

func selectAllowDecision(options []*nervv1.PermissionOption) spi.PermissionDecision {
	preferredScopes := []nervv1.PermissionOptionScope{
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE,
	}
	for _, wantScope := range preferredScopes {
		for _, opt := range options {
			if opt != nil && opt.GetScope() == wantScope && strings.TrimSpace(opt.GetOptionId()) != "" {
				return spi.PermissionDecision{
					OptionID: strings.TrimSpace(opt.GetOptionId()),
					Scope:    wantScope,
				}
			}
		}
	}
	return spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	}
}

func selectAllowOnceDecision(options []*nervv1.PermissionOption) spi.PermissionDecision {
	for _, opt := range options {
		if opt != nil && opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE && strings.TrimSpace(opt.GetOptionId()) != "" {
			return spi.PermissionDecision{
				OptionID: strings.TrimSpace(opt.GetOptionId()),
				Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
			}
		}
	}
	return spi.PermissionDecision{
		OptionID: "allow_once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	}
}

func selectDenyDecision(options []*nervv1.PermissionOption, reason string) spi.PermissionDecision {
	for _, opt := range options {
		if opt != nil && opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY && strings.TrimSpace(opt.GetOptionId()) != "" {
			return spi.PermissionDecision{
				OptionID: strings.TrimSpace(opt.GetOptionId()),
				Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
				Reason:   reason,
			}
		}
	}
	return spi.PermissionDecision{
		OptionID: "deny",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
		Reason:   reason,
	}
}
