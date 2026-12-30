package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/mcp"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

const nervEntryManagedMarker = "<!-- nerv-swarm-managed: vnext-entry -->"

// setupEntryFileSpec 描述各 Agent 对应的 /nerv 快捷入口命令或 Skill 文件。
type setupEntryFileSpec struct {
	Path              string
	IsSlashCommand    bool // true: commands/nerv.md（含 $ARGUMENTS）；false: skills/nerv/SKILL.md
	RemoveEmptyParent bool // 卸载时若 skills/nerv 目录已空则顺手清理
}

func renderNervEntryFile(isSlashCommand bool) ([]byte, error) {
	coreMD, ok := skills.Get("nerv-core")
	if !ok {
		return nil, fmt.Errorf("内置 nerv-core 心法缺失")
	}
	coordTools, err := mcp.ToolsForRole(mcp.RoleCoordinator)
	if err != nil {
		return nil, fmt.Errorf("读取主控协作工具集失败: %w", err)
	}
	toolCount := len(coordTools)
	body := stripMarkdownFrontmatter(coreMD)

	var sb strings.Builder
	if isSlashCommand {
		sb.WriteString("---\n")
		sb.WriteString("description: 启动 nerv-swarm 异构多机蜂群协作，单窗口统筹后台并行推进与盲评合议\n")
		sb.WriteString("argument-hint: <目标任务>\n")
		sb.WriteString("---\n")
		sb.WriteString(nervEntryManagedMarker + "\n\n")
		fmt.Fprintf(&sb, "立即调用 MCP 工具 `nerv(action=\"start\", title=\"...\", work_dir=\".\")` 启动蜂群并解锁 %d 枚协作工具，随后按下方主控心法推进用户目标。\n\n", toolCount)
		sb.WriteString("用户目标：$ARGUMENTS\n\n")
	} else {
		sb.WriteString("---\n")
		sb.WriteString("name: nerv\n")
		sb.WriteString("description: >-\n")
		sb.WriteString("  启动 nerv-swarm 异构多机蜂群协作，用后台并行与盲评合议推进目标，保持人类主对话干净聚焦。\n")
		sb.WriteString("disable-model-invocation: true\n")
		sb.WriteString("---\n")
		sb.WriteString(nervEntryManagedMarker + "\n\n")
		fmt.Fprintf(&sb, "收到用户通过本指令发来的目标后，先调用 MCP 工具 `nerv(action=\"start\", title=\"...\", work_dir=\".\")` 启动蜂群并解锁 %d 枚协作工具，再按下方主控心法组织后台蜂群推进任务。\n\n", toolCount)
	}
	sb.WriteString(body)
	if !strings.HasSuffix(body, "\n") {
		sb.WriteByte('\n')
	}
	return []byte(sb.String()), nil
}

func stripMarkdownFrontmatter(md string) string {
	if !strings.HasPrefix(md, "---\n") {
		return md
	}
	rest := md[4:]
	idx := strings.Index(rest, "\n---\n")
	if idx < 0 {
		return md
	}
	return strings.TrimLeft(rest[idx+5:], "\n")
}

// isManagedNervEntryFile 校验现有文件是否属于 NERV 托管入口（兼容平滑升级旧版 nerv 入口，绝不误覆盖用户自写无关命令）。
func isManagedNervEntryFile(raw []byte) bool {
	s := string(raw)
	if strings.Contains(s, nervEntryManagedMarker) {
		return true
	}
	if strings.Contains(s, "nerv-core") || strings.Contains(s, "nerv-swarm") {
		return true
	}
	// 兼容旧版 nervctl install 写入的 /nerv 入口文件
	return strings.Contains(s, "NERV") && (strings.Contains(s, "nervd") || strings.Contains(s, "nervctl") || strings.Contains(s, "Swarm"))
}

func applyManagedEntryFile(agentID string, spec setupEntryFileSpec, uninstall, dryRun bool) (setupChange, error) {
	orig, exists, perm, err := readSetupFile(spec.Path)
	if err != nil {
		return setupChange{}, err
	}

	if uninstall {
		if !exists {
			return setupChange{Agent: agentID, Action: "noop", Path: spec.Path}, nil
		}
		if !isManagedNervEntryFile(orig) {
			return setupChange{Agent: agentID, Action: "noop", Path: spec.Path}, nil
		}
		if !dryRun {
			if err := os.Remove(spec.Path); err != nil && !os.IsNotExist(err) {
				return setupChange{}, err
			}
			if spec.RemoveEmptyParent {
				_ = os.Remove(filepath.Dir(spec.Path))
			}
		}
		return setupChange{Agent: agentID, Action: "remove", Path: spec.Path}, nil
	}

	desired, err := renderNervEntryFile(spec.IsSlashCommand)
	if err != nil {
		return setupChange{}, err
	}
	if exists {
		if bytes.Equal(orig, desired) {
			return setupChange{Agent: agentID, Action: "unchanged", Path: spec.Path}, nil
		}
		if !isManagedNervEntryFile(orig) {
			return setupChange{}, fmt.Errorf("目标入口文件 %s 非 nerv-swarm 托管文件，拒绝覆盖", spec.Path)
		}
	}
	action := "create"
	if exists {
		action = "update"
	} else {
		perm = 0o644
	}
	if !dryRun {
		if err := atomicWriteSetupFile(spec.Path, desired, perm); err != nil {
			return setupChange{}, err
		}
	}
	return setupChange{Agent: agentID, Action: action, Path: spec.Path}, nil
}
