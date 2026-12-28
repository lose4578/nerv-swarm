package clitui

import (
	"context"
	"fmt"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/skills"
)

// 单角色卡与 MCP 工具卫生基线常量，直接源自 sdk/go/skills 单一真源镜像（由 TestSkillsParity 守护与 pkg/spi/skills 零漂移）。
const (
	BaselineRev        = skills.BaselineRev
	MaxRoleCardLines   = skills.MaxRoleCardLines
	MaxRoleCardBytes   = skills.MaxRoleCardBytes
	MaxMCPHygieneRules = 6
)

// RoleCard 描述源自单一真源的内置单角色卡。
type RoleCard struct {
	Role  string   `json:"role"`
	Lines []string `json:"lines"`
}

// Text 返回角色卡完整多行文本。
func (rc RoleCard) Text() string {
	return strings.Join(rc.Lines, "\n")
}

// MCPHygieneRule 描述一条放进 MCP 工具描述中的抗压缩卫生规则。
type MCPHygieneRule struct {
	ToolField string `json:"tool_field"`
	Rule      string `json:"rule"`
}

// SkillDocument 为 nervctl --skill --json 的结构化自述文档。
type SkillDocument struct {
	BaselineRev     uint64                `json:"baseline_rev"`
	RoleCards       []RoleCard            `json:"role_cards"`
	MCPHygieneRules []MCPHygieneRule      `json:"mcp_hygiene_rules"`
	SubSkills       []skills.SubSkillMeta `json:"sub_skills,omitempty"`
	Commands        []string              `json:"commands"`
}

// BuiltinRoleCards 从 sdk/go/skills 单一真源构造 6 张内置单角色卡。
func BuiltinRoleCards() []RoleCard {
	names := skills.RoleNames()
	cards := make([]RoleCard, 0, len(names))
	for _, role := range names {
		raw := skills.RoleCard(role)
		cards = append(cards, RoleCard{
			Role:  role,
			Lines: strings.Split(raw, "\n"),
		})
	}
	return cards
}

// BuiltinMCPHygieneRules 从 sdk/go/skills 单一真源构造 MCP 工具卫生规则列表。
func BuiltinMCPHygieneRules() []MCPHygieneRule {
	rawRules := skills.HygieneRules()
	out := make([]MCPHygieneRule, 0, len(rawRules))
	for _, r := range rawRules {
		toolField, body, ok := strings.Cut(r, "：")
		if !ok {
			toolField, body, _ = strings.Cut(r, ":")
		}
		out = append(out, MCPHygieneRule{
			ToolField: strings.TrimSpace(toolField),
			Rule:      strings.TrimSpace(body),
		})
	}
	return out
}

// extractCLICommandsFromSkillMD 从单一真源导出文档提取命令速查项，避免维护重复副本。
func extractCLICommandsFromSkillMD(md string) []string {
	var cmds []string
	inCommands := false
	for _, line := range strings.Split(md, "\n") {
		if strings.HasPrefix(line, "## 四、") {
			inCommands = true
			continue
		}
		if inCommands && strings.HasPrefix(line, "## ") {
			break
		}
		if !inCommands {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "- `") && strings.HasSuffix(trimmed, "`") && len(trimmed) > 4 {
			cmds = append(cmds, trimmed[3:len(trimmed)-1])
		}
	}
	return cmds
}

// BuildSkillDocument 从 sdk/go/skills 单一真源构造 SkillDocument。
func BuildSkillDocument() SkillDocument {
	return SkillDocument{
		BaselineRev:     BaselineRev,
		RoleCards:       BuiltinRoleCards(),
		MCPHygieneRules: BuiltinMCPHygieneRules(),
		SubSkills:       skills.AllSubSkills(),
		Commands:        extractCLICommandsFromSkillMD(skills.ExportCLISkillMarkdown()),
	}
}

// RenderSkillMarkdown 返回单一真源渲染的 CLI Skill Markdown 文档。
func RenderSkillMarkdown(_ SkillDocument) string {
	return skills.ExportCLISkillMarkdown()
}

type skillOptions struct {
	Coordinator bool
	Sub         string
}

func (a *App) runSkill(g GlobalConfig, opts skillOptions) error {
	subName := strings.TrimSpace(opts.Sub)
	if opts.Coordinator && subName != "" {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			"--coordinator 与 --sub 不能同时使用",
			"用法: nervctl --skill [--coordinator | --sub <name>]",
			"",
		)
	}

	if opts.Coordinator {
		md := skills.CoordinatorSkillMarkdown()
		if g.JSON {
			return WriteJSON(a.IO.Out, map[string]any{
				"name":         "nerv-swarm",
				"baseline_rev": skills.BaselineRev,
				"content":      md,
			})
		}
		_, err := fmt.Fprintln(a.IO.Out, md)
		return err
	}

	if subName != "" {
		sub, ok := skills.SubSkill(subName)
		if !ok {
			all := skills.AllSubSkills()
			avail := make([]string, 0, len(all))
			for _, s := range all {
				avail = append(avail, s.Name)
			}
			return NewCLIError(
				ExitInvalidArgument,
				"invalid_argument",
				fmt.Sprintf("未知 L4 子 Skill: %q", subName),
				"可选子 Skill: "+strings.Join(avail, " | "),
				"",
			)
		}
		if g.JSON {
			return WriteJSON(a.IO.Out, sub)
		}
		_, err := fmt.Fprintln(a.IO.Out, sub.Content)
		return err
	}

	if g.JSON {
		return WriteJSON(a.IO.Out, BuildSkillDocument())
	}
	_, err := fmt.Fprint(a.IO.Out, skills.ExportCLISkillMarkdown())
	return err
}

// runAPI 派发 `nervctl api schema [--json]` -> DiagnosticService.GetCapabilities。
func (a *App) runAPI(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 || args[0] != "schema" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "api 仅支持 schema 子命令", "用法: nervctl api schema --json", "")
	}
	fs := newFlagSet("api schema")
	bindGlobalFlags(fs, g, true)
	if _, err := parseFlagsInterleaved(fs, args[1:]); err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Diagnostic.GetCapabilities(ctx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{}))
	if err != nil {
		return ErrorFromRPC(err, g.Endpoint)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"协议版本", resp.Msg.GetProtocolVersion()},
		{"支持特性", strings.Join(resp.Msg.GetSupportedFeatures(), ",")},
		{"服务清单", strings.Join(resp.Msg.GetServices(), ",")},
		{"仅本地信任", fmt.Sprintf("%v", resp.Msg.GetLocalTrustOnly())},
	})
}
