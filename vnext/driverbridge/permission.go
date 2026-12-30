package driverbridge

import (
	"encoding/json"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

type parsedPermissionMeta struct {
	toolName string
	toolKind string
	method   string
}

// fileMutationToolNames 仅列举各主流 Harness 的显式文件写/删工具；
// 不再对 Shell 命令做手工词法白名单拦截，避免误杀合法测试/构建/查验命令，客观改动交由 git status/diff 观测。
var fileMutationToolNames = map[string]struct{}{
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

// decideHeadlessPermission 为 vNext 无头受管会话给出极简确定性权限裁决，根治权限回调挂起死锁：
//  1. 人工提问类（BLOCKED_KIND_QUESTION / AskUserQuestion）直接拒绝并提示自主推进；
//  2. ReadOnly=true 会话仅拦截显式文件编辑/删除工具（Write/Edit/DeleteFile/ApplyPatch/fileChange），
//     对其余 NERV MCP、个人工具、读取检索及全部 Shell 测试/查验命令正常放行；
//  3. ReadOnly=false 可写工作区 Worker 自动批准工作区工具调用。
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

	if readOnly && isFileMutationPermission(meta) {
		return selectDenyDecision(pending.Options, "只读受管会话禁止显式写文件工具，请仅执行查验与测试并汇报结果")
	}

	return selectAllowDecision(pending.Options)
}

func extractPermissionMeta(pending *spi.PendingNativeRequest) parsedPermissionMeta {
	if len(pending.RawPayload) == 0 {
		return parsedPermissionMeta{}
	}

	var envelope struct {
		Method     string `json:"method"`
		Permission string `json:"permission"`
		Request    *struct {
			ToolName string `json:"tool_name"`
		} `json:"request"`
		Params *struct {
			ToolCall *struct {
				Name string `json:"name"`
				Kind string `json:"kind"`
			} `json:"toolCall"`
		} `json:"params"`
	}
	if json.Unmarshal(pending.RawPayload, &envelope) != nil {
		return parsedPermissionMeta{}
	}

	meta := parsedPermissionMeta{
		method: strings.TrimSpace(envelope.Method),
	}
	if envelope.Request != nil && strings.TrimSpace(envelope.Request.ToolName) != "" {
		meta.toolName = strings.TrimSpace(envelope.Request.ToolName)
	}
	if envelope.Params != nil && envelope.Params.ToolCall != nil {
		if meta.toolName == "" {
			meta.toolName = strings.TrimSpace(envelope.Params.ToolCall.Name)
		}
		meta.toolKind = strings.TrimSpace(envelope.Params.ToolCall.Kind)
	}
	if meta.toolName == "" && strings.TrimSpace(envelope.Permission) != "" {
		meta.toolName = strings.TrimSpace(envelope.Permission)
	}
	return meta
}

func isFileMutationPermission(meta parsedPermissionMeta) bool {
	lowerTool := strings.ToLower(strings.TrimSpace(meta.toolName))
	if _, ok := fileMutationToolNames[lowerTool]; ok {
		return true
	}
	lowerMethod := strings.ToLower(strings.TrimSpace(meta.method))
	if strings.Contains(lowerMethod, "filechange") {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(meta.toolKind)) {
	case "edit", "write", "delete":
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
