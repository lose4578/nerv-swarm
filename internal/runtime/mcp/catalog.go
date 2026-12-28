// Package mcp 实现 M4 分角色静态 MCP 2026-07-28 端点池（7/8/10/13 + 可选 Wave 2 operator）、
// 双栈协议兼容（2026-07-28 无状态 + 旧 initialize/server/discover）、UDS stdio 归因桥、
// 基于 pkg/spi/skills 单一真源的 Turn-0 单角色卡与按需 L4 子 Skill 加载工具 nerv_skill。
package mcp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/pkg/spi/skills"
)

const (
	// ProtocolVersion20260728 为 MCP 2.0 规范协议版本。
	ProtocolVersion20260728 = "2026-07-28"
	// ProtocolVersionLegacyCompat 为实测 claude/agy 客户端回退握手版本（Pre-Wave-0 探针 11 实证）。
	ProtocolVersionLegacyCompat = "2025-11-25"
	// BaselineRev 为内置角色卡与工具描述卫生基线的规范修订号（直接消费 pkg/spi/skills 单一真源）。
	BaselineRev uint64 = skills.BaselineRev

	// RoleCardMaxLines / RoleCardMaxBytes / Turn0HeaderMaxBytes 直接消费 pkg/spi/skills 预算硬上限。
	RoleCardMaxLines    = skills.MaxRoleCardLines
	RoleCardMaxBytes    = skills.MaxRoleCardBytes
	Turn0HeaderMaxBytes = skills.MaxTurn0HeaderBytes
	// MaxHygieneRules 为工具描述内嵌抗压缩卫生规则的硬上限。
	MaxHygieneRules = 6

	// DefaultToolsListTTLMs / DefaultToolsListCacheScope 为 MCP 2026-07-28 缓存元数据默认值。
	DefaultToolsListTTLMs      = 3600000
	DefaultToolsListCacheScope = "private"

	// 4 个 Wave 1 活跃静态端点路径（URL 路径版本号逐字节冻结）+ Wave 2 可选端点。
	PathWorker       = "/mcp/v1/worker"
	PathWorkerSearch = "/mcp/v1/worker-search"
	PathGardener     = "/mcp/v1/gardener"
	PathGatekeeper   = "/mcp/v1/gatekeeper"
	PathOperator     = "/mcp/v1/operator"
)

// ToolProperty 描述确定性有序 JSON Schema 属性定义（零 map 随机遍历）。
type ToolProperty struct {
	Name           string
	Type           string
	Description    string
	Enum           []string
	ItemType       string
	ItemProperties []ToolProperty // Type=="array" && ItemType=="object" 时的确定性子属性 Schema
}

// ToolSpec 描述单个静态 MCP 工具的规范契约（模型不可见 since/ack_batch/op_id/expected_round_rev）。
type ToolSpec struct {
	Name        string
	Description string
	Properties  []ToolProperty
	Required    []string
}

// HygieneRule 描述内嵌于 MCP 工具描述中的单条抗压缩通信协议卫生规则（每条 <= 1 句，总计 <= 6 条）。
type HygieneRule struct {
	Target string
	Rule   string
}

// HygieneRules 从 pkg/spi/skills 单一真源读取 6 条抗压缩卫生规则（零重复拷贝）。
func HygieneRules() []HygieneRule {
	raw := skills.HygieneRules()
	out := make([]HygieneRule, 0, len(raw))
	for _, line := range raw {
		target, rule, ok := strings.Cut(line, "：")
		if !ok {
			target, rule, _ = strings.Cut(line, ":")
		}
		out = append(out, HygieneRule{
			Target: strings.TrimSpace(target),
			Rule:   strings.TrimSpace(rule),
		})
	}
	return out
}

// BuiltInRoleCards 从 pkg/spi/skills 单一真源返回内置 6 张 L3 单角色卡的防御性拷贝。
func BuiltInRoleCards() map[string]string {
	return skills.AllRoleCards()
}

// ValidateRoleCard 校验单张角色卡是否严格满足 pkg/spi/skills 预算硬上限。
func ValidateRoleCard(card string) error {
	trimmed := strings.TrimRight(card, "\n")
	if trimmed == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡不能为空")
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) > RoleCardMaxLines {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡行数 %d 超出硬上限 %d", len(lines), RoleCardMaxLines)
	}
	if len(trimmed) > RoleCardMaxBytes {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "角色卡字节数 %d 超出硬上限 %d", len(trimmed), RoleCardMaxBytes)
	}
	return nil
}

// RenderTurn0Header 生成新生 Spawned 会话的 Turn-0 单角色静态 Brief 头部（绝不拼接其他角色）。
// prompt_mode=NONE 返回空串（零增量）；渲染结果强制 <= Turn0HeaderMaxBytes。
func RenderTurn0Header(role string, mode nervv1.PromptMode, customOverride string) (string, error) {
	if mode == nervv1.PromptMode_PROMPT_MODE_NONE {
		return "", nil
	}
	var card string
	switch mode {
	case nervv1.PromptMode_PROMPT_MODE_CUSTOM:
		card = strings.TrimSpace(customOverride)
	default:
		card = skills.RoleCard(role)
		if card == "" {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知内置角色：%q", role)
		}
	}
	if err := ValidateRoleCard(card); err != nil {
		return "", err
	}
	header := fmt.Sprintf("[nerv.role_card baseline_rev=%d]\n%s", BaselineRev, card)
	if len(header) > Turn0HeaderMaxBytes {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "Turn-0 静态头字节数 %d 超出硬上限 %d", len(header), Turn0HeaderMaxBytes)
	}
	return header, nil
}

// ExportSkillMarkdown 直接转发 pkg/spi/skills 单一真源渲染的完整 Skill / CLI 导出文本。
func ExportSkillMarkdown() string {
	return skills.ExportCLISkillMarkdown()
}

// Wave1EndpointPaths 返回 Wave 1 冻结的 4 个活跃静态端点路径（严格按字典序）。
func Wave1EndpointPaths() []string {
	return []string{PathGardener, PathGatekeeper, PathWorker, PathWorkerSearch}
}

// EndpointPathForRole 将 McpEndpointRole 映射到逐字节冻结的 /mcp/v1/* 静态路径。
func EndpointPathForRole(role nervv1.McpEndpointRole) string {
	switch role {
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER_SEARCH:
		return PathWorkerSearch
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GARDENER:
		return PathGardener
	case nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER:
		return PathGatekeeper
	default:
		return PathWorker
	}
}

// NervSkillToolSpec 返回极轻按需加载 L2/L4 指南的工具契约（供静态端点池与 mcp-stdio 共用）。
func NervSkillToolSpec() ToolSpec {
	return ToolSpec{
		Name:        "nerv_skill",
		Description: "按需加载 L2/L4 指南；留空列出全部 L4 子 Skill 名称与适用时机。",
		Properties: []ToolProperty{
			{Name: "name", Type: "string", Description: "指南名（留空列出目录；支持 nerv-swarm 或 L4 子 Skill 名）。"},
		},
	}
}

// ExecuteNervSkill 从 pkg/spi/skills 单一真源执行 nerv_skill 查询（供 MCP Pool 与 mcp-stdio 共享）。
func ExecuteNervSkill(rawName string) (map[string]any, error) {
	name := strings.TrimSpace(rawName)
	subs := skills.AllSubSkills()
	if name == "" {
		items := make([]map[string]string, 0, len(subs))
		for _, s := range subs {
			items = append(items, map[string]string{
				"name":         s.Name,
				"title":        s.Title,
				"when_to_load": s.WhenToLoad,
			})
		}
		return map[string]any{
			"baseline_rev":      skills.BaselineRev,
			"coordinator_skill": "nerv-swarm",
			"sub_skills":        items,
		}, nil
	}
	if name == "nerv-swarm" || name == "coordinator" {
		return map[string]any{
			"name":         "nerv-swarm",
			"title":        "NERV Coordinator 主干 Skill (L2)",
			"baseline_rev": skills.BaselineRev,
			"content":      skills.CoordinatorSkillMarkdown(),
		}, nil
	}
	meta, ok := skills.SubSkill(name)
	if !ok {
		avail := make([]string, 0, len(subs)+1)
		avail = append(avail, "nerv-swarm")
		for _, s := range subs {
			avail = append(avail, s.Name)
		}
		return nil, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_NOT_FOUND,
			"未知 Skill %q（可用：%s）",
			name,
			strings.Join(avail, ", "),
		)
	}
	return map[string]any{
		"name":         meta.Name,
		"title":        meta.Title,
		"when_to_load": meta.WhenToLoad,
		"baseline_rev": skills.BaselineRev,
		"content":      meta.Content,
	}, nil
}

// ToolsForEndpoint 返回指定静态端点的确定性字典序工具清单（严禁动态增删）。
// 瘦身与按需披露：已将三条轨迹零使用的 lease_op 统一迁至 operator 端点保留实现，
// 并为全部角色暴露极轻按需工具 nerv_skill，严格维持 worker=7 / worker-search=8 / gardener=10 / gatekeeper=13。
func ToolsForEndpoint(endpointPath string) []ToolSpec {
	workerBase := workerBaseTools()
	switch endpointPath {
	case PathWorker:
		return sortToolSpecs(workerBase)
	case PathWorkerSearch:
		return sortToolSpecs(append(workerBase, forumSearchTool()))
	case PathGardener:
		return sortToolSpecs(append(workerBase, forumBrowseTool(), forumSearchTool(), forumPostTool()))
	case PathGatekeeper:
		return sortToolSpecs(append(workerBase,
			forumBrowseTool(), forumSearchTool(), forumPostTool(),
			grantDirectLinkTool(), swarmCtlTool(), roomCtlTool(),
		))
	case PathOperator:
		// Wave 2 可选端点（默认关闭）：提供低噪分层概览、待签主权卡起草与受管分支租约/publish。
		return sortToolSpecs([]ToolSpec{
			{
				Name:        "mesh_overview",
				Description: "读取全网 Swarm 与 Attention Inbox 分层低噪概览。",
				Properties: []ToolProperty{
					{Name: "limit", Type: "integer", Description: "最多返回的 Swarm 条数。"},
				},
			},
			{
				Name:        "draft_sign_card",
				Description: "起草待人类物理签字的 PendingConfirmationCard（绝无直接签字权）。",
				Properties: []ToolProperty{
					{Name: "action_type", Type: "string", Description: "主权动作类型。"},
					{Name: "summary", Type: "string", Description: "未签名附注，仅供人类参考。"},
				},
				Required: []string{"action_type"},
			},
			leaseOpTool(),
		})
	default:
		return nil
	}
}

// MarshalToolsListResult 将给定 ToolSpec 切片序列化为确定性字节序的 MCP tools/list result JSON。
// includeCacheMeta 为 true 时附带 MCP 2026-07-28 的 cacheScope 与 ttlMs 元数据。
func MarshalToolsListResult(specs []ToolSpec, includeCacheMeta bool) []byte {
	sorted := sortToolSpecs(specs)
	var b strings.Builder
	b.WriteByte('{')
	if includeCacheMeta {
		b.WriteString(`"cacheScope":`)
		writeJSONString(&b, DefaultToolsListCacheScope)
		b.WriteString(`,"tools":[`)
	} else {
		b.WriteString(`"tools":[`)
	}
	for i, t := range sorted {
		if i > 0 {
			b.WriteByte(',')
		}
		writeCanonicalToolJSON(&b, t)
	}
	if includeCacheMeta {
		fmt.Fprintf(&b, `],"ttlMs":%d}`, DefaultToolsListTTLMs)
	} else {
		b.WriteString(`]}`)
	}
	return []byte(b.String())
}

// CanonicalToolsListJSON 输出确定性字节序的 MCP 2026-07-28 tools/list result JSON（含 ttlMs 与 cacheScope）。
// 所有工具名、属性键与枚举按固定有序结构序列化，绝不依赖 Go map 随机迭代顺序。
func CanonicalToolsListJSON(endpointPath string) ([]byte, error) {
	tools := ToolsForEndpoint(endpointPath)
	if len(tools) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未知 MCP 端点：%q", endpointPath)
	}
	return MarshalToolsListResult(tools, true), nil
}

// EndpointToolsSHA256 返回指定静态端点 tools/list 规范 JSON 的 SHA-256 十六进制摘要。
func EndpointToolsSHA256(endpointPath string) (string, error) {
	raw, err := CanonicalToolsListJSON(endpointPath)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// GoldenHashes 计算 Wave 1 全部 4 个活跃静态端点的 tools/list Golden SHA-256（Wave 2 operator 显式排除以保纯净）。
func GoldenHashes() (map[string]string, error) {
	out := make(map[string]string, 4)
	for _, ep := range Wave1EndpointPaths() {
		sha, err := EndpointToolsSHA256(ep)
		if err != nil {
			return nil, err
		}
		out[ep] = sha
	}
	return out, nil
}

// BaselineDigest 计算全部内置角色卡、卫生规则、L4 子 Skill 与 baseline_rev 的确定性 SHA-256 摘要（纳入 Golden 门禁）。
func BaselineDigest() string {
	h := sha256.New()
	fmt.Fprintf(h, "baseline_rev=%d\n", BaselineRev)
	for _, r := range skills.RoleNames() {
		fmt.Fprintf(h, "%s:%s\n", r, skills.RoleCard(r))
	}
	for _, hr := range HygieneRules() {
		fmt.Fprintf(h, "%s:%s\n", hr.Target, hr.Rule)
	}
	for _, sub := range skills.AllSubSkills() {
		fmt.Fprintf(h, "sub:%s:%s\n", sub.Name, sub.Content)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func workerBaseTools() []ToolSpec {
	rules := HygieneRules()
	return []ToolSpec{
		{
			Name:        "board_post",
			Description: "向本群看板或受邀会议室发帖（私信走 dm_send；写论坛请用 forum_post，严禁传 forum://）。",
			Properties: []ToolProperty{
				{Name: "body", Type: "string", Description: rules[1].Rule},
				{Name: "intent", Type: "string", Description: rules[2].Rule, Enum: []string{"done", "message", "round_entry"}},
				{Name: "mentions", Type: "array", Description: rules[0].Rule + "（服务端自动解析正文 @name 并保留结构化 mentions[]）。", ItemType: "string"},
				{Name: "parents", Type: "array", Description: "父事件引用列表，支持 4 段规范 URI（如 board://<authority>/<swarm_id>/<epoch>/<seq> 或 room://.../<seq>）以及当前作用域 #<seq> 短引用。", ItemType: "string"},
				{Name: "round", Type: "integer", Description: "盲评提交时的当前开放轮次号。"},
				{Name: "scope_ref", Type: "string", Description: "省略即本群看板；仅支持 board:// 或 room:// 作用域根（严禁传 forum://）。"},
				{Name: "selector", Type: "string", Description: "可选频道选择器。"},
			},
			Required: []string{"body"},
		},
		{
			Name:        "board_read",
			Description: rules[3].Rule,
			Properties: []ToolProperty{
				{Name: "limit", Type: "integer", Description: "最多返回消息条数（默认 20）。"},
				{Name: "scope_ref", Type: "string", Description: "省略即本群看板；读取 Room 自动附带 room_state 头，回包恒附 head 最新 seq。"},
				{Name: "selector", Type: "string", Description: `可选频道选择器；回读私信传 "dm.<peer>" 或 "dm.v2.*"。`},
				{Name: "seqs", Type: "array", Description: "定点拉取指定序号列表（不推进服务端游标，与 tail 互斥）。", ItemType: "integer"},
				{Name: "tail", Type: "integer", Description: "拉取最近 N 条消息（不推进读游标，与 seqs 互斥；适合重生或半路入群回溯）。"},
			},
		},
		{
			Name:        "swarm_park",
			Description: rules[4].Rule,
			Properties: []ToolProperty{
				{Name: "mentions_only", Type: "boolean", Description: "是否仅因点名或控制事件唤醒（默认 true）。"},
				{
					Name:        "watches",
					Type:        "array",
					Description: "可选多作用域监听列表（非空；省略默认监听含主板在内的全部已授权订阅）。",
					ItemType:    "object",
					ItemProperties: []ToolProperty{
						{Name: "mentions_only", Type: "boolean", Description: "该作用域是否仅点名唤醒（省略沿用顶层 mentions_only）。"},
						{Name: "scope_ref", Type: "string", Description: "监听作用域根 URI（如 board://... 或 room://...）。"},
						{Name: "selector", Type: "string", Description: "可选频道选择器（如 main 或 dm.<peer>）。"},
					},
				},
			},
		},
		{
			Name:        "dm_send",
			Description: "发送群内私聊（跨群定向通信请通过 Gatekeeper 的 grant_direct_link）。",
			Properties: []ToolProperty{
				{Name: "body", Type: "string", Description: "私信正文。"},
				{Name: "to", Type: "string", Description: "目标群成员名称或主体 ID。"},
			},
			Required: []string{"body", "to"},
		},
		{
			Name:        "ref_get",
			Description: rules[5].Rule,
			Properties: []ToolProperty{
				{Name: "uri", Type: "string", Description: "4 段规范路径 URI（示例：board://<authority>/<swarm_id>/<epoch>/<seq>、room://.../<seq>、forum://.../<seq> 或 artifact://<sha256>）；严禁使用 #seq fragment。"},
			},
			Required: []string{"uri"},
		},
		{
			Name:        "artifact_put",
			Description: "写入位置无关的内容寻址制品 CAS 并返回 artifact://<sha256>。",
			Properties: []ToolProperty{
				{Name: "bytes", Type: "string", Description: "UTF-8 或 Base64 制品内容。"},
				{Name: "content_ref", Type: "string", Description: "可选已有内容引用。"},
				{Name: "media_type", Type: "string", Description: "制品 MIME 类型。"},
				{Name: "workspace_binding", Type: "object", Description: "可选代码锚点元数据。"},
			},
			Required: []string{"media_type"},
		},
		NervSkillToolSpec(),
	}
}

func leaseOpTool() ToolSpec {
	return ToolSpec{
		Name:        "lease_op",
		Description: "对受管仓库集成点申请、续期、释放分支租约或执行 publish 受管原子发布。",
		Properties: []ToolProperty{
			{Name: "action", Type: "string", Description: "租约操作动作。", Enum: []string{"acquire", "publish", "release", "renew"}},
			{Name: "expected_head", Type: "string", Description: "publish 时 CAS 校验的期望原 HEAD。"},
			{Name: "new_commit", Type: "string", Description: "publish 时待推进的新提交 SHA。"},
			{Name: "repo_id", Type: "string", Description: "规范仓库标识。"},
			{Name: "target_ref", Type: "string", Description: "目标 Git 引用（如 refs/heads/main）。"},
			{Name: "tree_digest", Type: "string", Description: "publish 时校验的提交树摘要。"},
			{Name: "verification_ref", Type: "string", Description: "publish 时关联的验证回执事件 URI。"},
		},
		Required: []string{"action", "repo_id", "target_ref"},
	}
}

func forumBrowseTool() ToolSpec {
	return ToolSpec{
		Name:        "forum_browse",
		Description: "浏览受权论坛目录与摘要（省略 scope 自动默认当前 Swarm 所属 project.<project_id>）。",
		Properties: []ToolProperty{
			{Name: "limit", Type: "integer", Description: "最多返回帖子数（默认 20）。"},
			{Name: "scope", Type: "string", Description: `可选论坛作用域（省略默认当前 Swarm 的 "project.<project_id>"；全局写 "global"）。`},
		},
	}
}

func forumSearchTool() ToolSpec {
	return ToolSpec{
		Name:        "forum_search",
		Description: "基于本地物化 FTS5 索引检索论坛历史与 RFC（省略 scope 自动默认当前 project.<project_id>）。",
		Properties: []ToolProperty{
			{Name: "limit", Type: "integer", Description: "最多返回命中条数（默认 20）。"},
			{Name: "query", Type: "string", Description: "检索关键词。"},
			{Name: "scope", Type: "string", Description: `可选论坛作用域（省略默认当前 Swarm 的 "project.<project_id>"；全局写 "global"）。`},
		},
		Required: []string{"query"},
	}
}

func forumPostTool() ToolSpec {
	return ToolSpec{
		Name:        "forum_post",
		Description: "向受权论坛发帖、回帖或提交精炼提案（省略 scope 自动默认当前 project.<project_id>）。",
		Properties: []ToolProperty{
			{Name: "body", Type: "string", Description: "帖子正文。"},
			{Name: "parents", Type: "array", Description: "可选父事件规范 URI 列表。", ItemType: "string"},
			{Name: "scope", Type: "string", Description: `可选论坛作用域（省略默认当前 Swarm 的 "project.<project_id>"；全局写 "global"）。`},
			{Name: "source_refs", Type: "array", Description: "出处规范 URI 引用列表。", ItemType: "string"},
			{Name: "title", Type: "string", Description: "可选帖子标题。"},
		},
		Required: []string{"body"},
	}
}

func grantDirectLinkTool() ToolSpec {
	return ToolSpec{
		Name:        "grant_direct_link",
		Description: "创建底层两人 free_floor 会议室预设以放行跨群定向通信（必填 ttl 与 max_msgs）。",
		Properties: []ToolProperty{
			{Name: "max_msgs", Type: "integer", Description: "单点扣额消息上限（必须 >= 1）。"},
			{Name: "peer_ref", Type: "string", Description: "对端主体或 Agent 标识。"},
			{Name: "reason", Type: "string", Description: "可选放行原因。"},
			{Name: "ttl", Type: "integer", Description: "有效期秒数（必须 >= 1）。"},
		},
		Required: []string{"max_msgs", "peer_ref", "ttl"},
	}
}

func swarmCtlTool() ToolSpec {
	return ToolSpec{
		Name:        "swarm_ctl",
		Description: "在 Owner Profile 包络内查询全网节点与成员态，并跨节点拉起、引导、取消、重启或退役成员（add 省略环境参数自动继承 Coordinator 配置）。",
		Properties: []ToolProperty{
			{Name: "action", Type: "string", Description: "编排动作；add 省略参数自动继承 Coordinator，kill 不可逆并清理干净托管 worktree。", Enum: []string{"add", "cancel_turn", "kill", "list", "nodes", "respawn", "retire", "status", "steer"}},
			{Name: "brief", Type: "string", Description: "add 时的公开初始任务简报（含拥有范围、禁碰边界与验收标准）。"},
			{Name: "effort", Type: "string", Description: "add 推理强度（low/medium/high/xhigh/max）；省略且同 harness 时自动继承 Coordinator。"},
			{Name: "harness", Type: "string", Description: "add 目标驱动（codex/claude/antigravity/opencode/pi/sdk）；省略自动继承或按节点择优。"},
			{Name: "model", Type: "string", Description: "add 模型标识；省略且同 harness 时自动继承 Coordinator。"},
			{Name: "name", Type: "string", Description: "目标成员名称或 Agent ID（按职责命名，禁 agent-1）。"},
			{Name: "node_id", Type: "string", Description: "add 目标执行节点 ID；省略自动继承 Coordinator 节点或本机/首个在线节点。"},
			{Name: "permission_mode", Type: "string", Description: "add 权限档位；省略时 verifier 默认 read_only，worker 继承调用方或默认 auto_workspace。", Enum: []string{"ask", "auto_workspace", "full_auto", "read_only"}},
			{Name: "role", Type: "string", Description: "add 成员角色（默认 worker；高风险变更配独立 verifier）。", Enum: []string{"doc-gardener", "envoy", "monitor", "verifier", "worker"}},
			{Name: "steer_body", Type: "string", Description: "steer 时发送给目标成员的引导指令正文（ACP/Antigravity 不支持 steer，请改用 cancel_turn + board_post）。"},
			{Name: "template", Type: "string", Description: "add 时引用的 Owner Profile 角色模板名。"},
			{Name: "turn_id", Type: "string", Description: "cancel_turn 时指定的回合 ID。"},
			{Name: "work_dir", Type: "string", Description: "add 工作目录；省略且同节点时自动继承 Coordinator 的 work_dir。"},
			{Name: "workspace", Type: "string", Description: "add 工作区模式（默认 inherit；多作者构建/VCS 锁冲突用 worktree，失败自动退回 inherit）。", Enum: []string{"inherit", "worktree"}},
		},
		Required: []string{"action"},
	}
}

func roomCtlTool() ToolSpec {
	return ToolSpec{
		Name:        "room_ctl",
		Description: "创建、列出与主持 free_floor / blind_round 会议室并毕业至论坛（blind_round 建房自动开启第 1 轮，participants 支持成员名自动解析）。",
		Properties: []ToolProperty{
			{Name: "action", Type: "string", Description: "会议室控制动作。", Enum: []string{"close", "create", "invite", "list", "open_round", "promote_to_forum", "reveal_round", "void_round"}},
			{Name: "deadline", Type: "string", Description: "盲评开轮可选 RFC3339 截止时间。"},
			{Name: "included_refs", Type: "array", Description: "毕业外发包含的事件引用列表（支持 room://.../<seq> 或 #<seq>）。", ItemType: "string"},
			{Name: "participants", Type: "array", Description: "参会者列表（支持成员 name 或规范 agent_id，自动解析）。", ItemType: "string"},
			{Name: "rhythm", Type: "string", Description: "会议室节奏（默认 free_floor；blind_round 创建时自动开启第 1 轮）。", Enum: []string{"blind_round", "free_floor"}},
			{Name: "room_id", Type: "string", Description: "目标会议室标识或 room:// scope_ref。"},
			{Name: "round", Type: "integer", Description: "盲评轮次号（与 rounds 互为别名）。"},
			{Name: "rounds", Type: "integer", Description: "盲评轮次号或轮数（与 round 互为别名，默认 1）。"},
			{Name: "summary_body", Type: "string", Description: "毕业外发精炼摘要正文。"},
			{Name: "summary_title", Type: "string", Description: "毕业外发帖子标题（可选，省略从正文首行 Markdown 标题提取）。"},
			{Name: "target_forum", Type: "string", Description: `毕业目标论坛作用域（省略自动默认当前 Swarm 的 "project.<project_id>"；全局写 "global"）。`},
			{Name: "topic", Type: "string", Description: "create 时的会议室议题说明。"},
		},
		Required: []string{"action"},
	}
}

func sortToolProperties(in []ToolProperty) []ToolProperty {
	if len(in) == 0 {
		return nil
	}
	props := make([]ToolProperty, len(in))
	copy(props, in)
	sort.Slice(props, func(i, j int) bool { return props[i].Name < props[j].Name })
	for idx := range props {
		if len(props[idx].Enum) > 1 {
			e := append([]string(nil), props[idx].Enum...)
			sort.Strings(e)
			props[idx].Enum = e
		}
		if len(props[idx].ItemProperties) > 0 {
			props[idx].ItemProperties = sortToolProperties(props[idx].ItemProperties)
		}
	}
	return props
}

func sortToolSpecs(in []ToolSpec) []ToolSpec {
	out := make([]ToolSpec, len(in))
	copy(out, in)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	for idx := range out {
		out[idx].Properties = sortToolProperties(out[idx].Properties)
		if len(out[idx].Required) > 1 {
			req := append([]string(nil), out[idx].Required...)
			sort.Strings(req)
			out[idx].Required = req
		}
	}
	return out
}

func writeCanonicalPropertyJSON(b *strings.Builder, p ToolProperty) {
	writeJSONString(b, p.Name)
	b.WriteString(`:{"description":`)
	writeJSONString(b, p.Description)
	if len(p.Enum) > 0 {
		b.WriteString(`,"enum":[`)
		for ei, ev := range p.Enum {
			if ei > 0 {
				b.WriteByte(',')
			}
			writeJSONString(b, ev)
		}
		b.WriteByte(']')
	}
	if p.Type == "array" && p.ItemType != "" {
		if p.ItemType == "object" && len(p.ItemProperties) > 0 {
			b.WriteString(`,"items":{"additionalProperties":false,"properties":{`)
			for ii, ip := range p.ItemProperties {
				if ii > 0 {
					b.WriteByte(',')
				}
				writeCanonicalPropertyJSON(b, ip)
			}
			b.WriteString(`},"type":"object"}`)
		} else {
			b.WriteString(`,"items":{"type":`)
			writeJSONString(b, p.ItemType)
			b.WriteByte('}')
		}
	}
	b.WriteString(`,"type":`)
	writeJSONString(b, p.Type)
	b.WriteByte('}')
}

func writeCanonicalToolJSON(b *strings.Builder, t ToolSpec) {
	b.WriteString(`{"description":`)
	writeJSONString(b, t.Description)
	b.WriteString(`,"inputSchema":{"additionalProperties":false,"properties":{`)
	for i, p := range t.Properties {
		if i > 0 {
			b.WriteByte(',')
		}
		writeCanonicalPropertyJSON(b, p)
	}
	b.WriteString(`}`)
	if len(t.Required) > 0 {
		b.WriteString(`,"required":[`)
		for i, r := range t.Required {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSONString(b, r)
		}
		b.WriteByte(']')
	}
	b.WriteString(`,"type":"object"},"name":`)
	writeJSONString(b, t.Name)
	b.WriteByte('}')
}

func writeJSONString(b *strings.Builder, s string) {
	raw, _ := json.Marshal(s)
	b.Write(raw)
}
