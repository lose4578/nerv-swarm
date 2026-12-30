package mcp

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/skills"
)

const coordinatorPromptName = "nerv"

type mcpPromptArgument struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Required    bool   `json:"required,omitempty"`
}

type mcpPromptDef struct {
	Name        string              `json:"name"`
	Description string              `json:"description,omitempty"`
	Arguments   []mcpPromptArgument `json:"arguments,omitempty"`
}

type mcpPromptsGetParams struct {
	Name      string            `json:"name"`
	Arguments map[string]string `json:"arguments,omitempty"`
}

type mcpPromptMessage struct {
	Role    string         `json:"role"`
	Content mcpTextContent `json:"content"`
}

func roleSupportsCoordinatorPrompt(role EndpointRole) bool {
	return role == RolePreSwarm || role == RoleCoordinator
}

func buildPromptsListResult(role EndpointRole) map[string]any {
	if !roleSupportsCoordinatorPrompt(role) {
		return map[string]any{"prompts": []mcpPromptDef{}}
	}
	return map[string]any{
		"prompts": []mcpPromptDef{
			{
				Name:        coordinatorPromptName,
				Description: "启动 nerv-swarm 异构多机蜂群协作，用干净单窗口统筹后台并行推进与盲评合议",
				Arguments: []mcpPromptArgument{
					{
						Name:        "goal",
						Description: "要交由蜂群拆解推进的目标任务",
						Required:    false,
					},
				},
			},
		},
	}
}

func buildPromptsGetResult(role EndpointRole, rawParams json.RawMessage) (map[string]any, *rpcError) {
	if !roleSupportsCoordinatorPrompt(role) {
		return nil, &rpcError{Code: rpcCodeForbidden, Message: fmt.Sprintf("角色 %q 不允许读取主控提示词", role)}
	}
	var params mcpPromptsGetParams
	if err := json.Unmarshal(rawParams, &params); err != nil || strings.TrimSpace(params.Name) == "" {
		return nil, &rpcError{Code: rpcCodeInvalidParams, Message: "prompts/get 缺少有效 name"}
	}
	if strings.TrimSpace(params.Name) != coordinatorPromptName {
		return nil, &rpcError{Code: rpcCodeInvalidParams, Message: fmt.Sprintf("未知提示词 %q", params.Name)}
	}
	coreGuide, ok := skills.Get("nerv-core")
	if !ok {
		return nil, &rpcError{Code: rpcCodeInvalidRequest, Message: "内置 nerv-core 心法缺失"}
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "请先调用 MCP 工具 `nerv(action=\"start\", title=\"...\", work_dir=\".\")` 启动蜂群并解锁 %d 枚协作工具，再严格按照下方主控心法组织后台蜂群推进任务。\n\n", len(coordinatorTools()))
	if goal := strings.TrimSpace(params.Arguments["goal"]); goal != "" {
		sb.WriteString("当前用户目标：\n")
		sb.WriteString(goal)
		sb.WriteString("\n\n")
	}
	sb.WriteString(coreGuide)

	return map[string]any{
		"description": "nerv-swarm 主控协调员启动指令与核心心法",
		"messages": []mcpPromptMessage{
			{
				Role: "user",
				Content: mcpTextContent{
					Type: "text",
					Text: sb.String(),
				},
			},
		},
	}, nil
}
