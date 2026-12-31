// Package mcp 实现 NERV vNext 单一甜点 MCP 执行内核（1 → 9 / 7 / 2 工具面）、
// 确定性静态冻结 Schema 与契约守卫、受管静态 HTTP 端点池及外部宿主 Stdio 传输层。
// 本包仅依赖 Go 标准库、vnext/core 与 vnext/skills。
package mcp

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/skills"
)

// EndpointRole 标识静态 MCP 端点或外部宿主当前所处的工具集角色视图。
type EndpointRole string

const (
	// RolePreSwarm 为外部宿主未启群时的 1 工具最小入口（仅 nerv）。
	RolePreSwarm EndpointRole = "pre_swarm"
	// RoleWorker 为受管 Worker / Verifier 的 7 工具静态端点。
	RoleWorker EndpointRole = "worker"
	// RoleCoordinator 为主控协调员的 9 工具端点（nerv + Worker 7 工具 + debate），
	// 保留 nerv 使支持 list_changed 的宿主（如 Claude Code）启群后仍可正常调用 nerv(status|stop)。
	RoleCoordinator EndpointRole = "coordinator"
	// RoleArbiter 为 Fresh Arbiter 的 2 工具纯只读端点（recall + verdict）。
	RoleArbiter EndpointRole = "arbiter"
)

const (
	// 受管静态 HTTP MCP 端点路径。
	PathWorker      = "/mcp/worker"
	PathCoordinator = "/mcp/coordinator"
	PathArbiter     = "/mcp/arbiter"
	// PathAttributedPrefix 为带会话归因令牌的受管静态 HTTP MCP 路径前缀（/mcp/a/{token}/{role}）。
	PathAttributedPrefix = "/mcp/a/"

	// L1 静态 MCP Schema 估算 Token 预算上限（宽容显式原语，防止 Schema 无序膨胀）。
	MaxPreSwarmTokens    = 250
	MaxWorkerTokens      = 1850
	MaxCoordinatorTokens = 2050
	MaxArbiterTokens     = 450
)

// Valid 报告 EndpointRole 是否为已定义端点角色。
func (r EndpointRole) Valid() bool {
	switch r {
	case RolePreSwarm, RoleWorker, RoleCoordinator, RoleArbiter:
		return true
	default:
		return false
	}
}

// ToolProperty 描述确定性有序的 JSON Schema 字段定义（杜绝 Go map 随机键序）。
type ToolProperty struct {
	Name        string
	Type        string
	Description string
	Enum        []string
	ItemType    string
}

// ToolSpec 描述单个静态冻结的 MCP 工具定义。
type ToolSpec struct {
	Name        string
	Description string
	Properties  []ToolProperty
	Required    []string
}

type frozenEndpoint struct {
	tools     []ToolSpec
	allowed   map[string]bool
	canonJSON []byte
	digestHex string
	estTokens int
	maxTokens int
}

var (
	allEndpointRoles = []EndpointRole{
		RolePreSwarm,
		RoleWorker,
		RoleCoordinator,
		RoleArbiter,
	}
	frozenEndpoints            = initFrozenEndpoints()
	staticCoordinatorToolsJSON = marshalCanonicalToolsList(coordinatorTools())
)

func initFrozenEndpoints() map[EndpointRole]frozenEndpoint {
	specs := map[EndpointRole]struct {
		tools     []ToolSpec
		maxTokens int
	}{
		RolePreSwarm: {
			tools:     preSwarmTools(),
			maxTokens: MaxPreSwarmTokens,
		},
		RoleWorker: {
			tools:     workerTools(),
			maxTokens: MaxWorkerTokens,
		},
		RoleCoordinator: {
			tools:     coordinatorTools(),
			maxTokens: MaxCoordinatorTokens,
		},
		RoleArbiter: {
			tools:     arbiterTools(),
			maxTokens: MaxArbiterTokens,
		},
	}

	out := make(map[EndpointRole]frozenEndpoint, len(specs))
	for role, cfg := range specs {
		canon := marshalCanonicalToolsList(cfg.tools)
		sum := sha256.Sum256(canon)
		allowed := make(map[string]bool, len(cfg.tools))
		for _, t := range cfg.tools {
			allowed[t.Name] = true
		}
		out[role] = frozenEndpoint{
			tools:     cfg.tools,
			allowed:   allowed,
			canonJSON: canon,
			digestHex: hex.EncodeToString(sum[:]),
			estTokens: skills.EstimateTokens(string(canon)),
			maxTokens: cfg.maxTokens,
		}
	}
	return out
}

// AllEndpointRoles 返回全部 4 个端点角色的规范列表（防御性拷贝）。
func AllEndpointRoles() []EndpointRole {
	return slices.Clone(allEndpointRoles)
}

// RoleForHTTPPath 将受管静态 HTTP 端点路径映射为对应 EndpointRole。
func RoleForHTTPPath(path string) (EndpointRole, bool) {
	switch path {
	case PathWorker:
		return RoleWorker, true
	case PathCoordinator:
		return RoleCoordinator, true
	case PathArbiter:
		return RoleArbiter, true
	default:
		return "", false
	}
}

// AttributedHTTPPath 构造携带会话归因令牌的受管静态 HTTP 端点路径（/mcp/a/{token}/{role}）。
func AttributedHTTPPath(token string, role EndpointRole) string {
	return PathAttributedPrefix + token + "/" + string(role)
}

// ToolsForRole 返回指定角色冻结工具定义的防御性拷贝。
func ToolsForRole(role EndpointRole) ([]ToolSpec, error) {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return nil, fmt.Errorf("%w: 未知端点角色 %q", core.ErrInvalidArgument, role)
	}
	out := make([]ToolSpec, len(ep.tools))
	for i, t := range ep.tools {
		cp := t
		cp.Required = slices.Clone(t.Required)
		cp.Properties = make([]ToolProperty, len(t.Properties))
		for j, p := range t.Properties {
			pcp := p
			pcp.Enum = slices.Clone(p.Enum)
			cp.Properties[j] = pcp
		}
		out[i] = cp
	}
	return out, nil
}

// IsToolAllowed 报告指定端点角色是否允许调用目标工具。
func IsToolAllowed(role EndpointRole, toolName string) bool {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return false
	}
	return ep.allowed[toolName]
}

// CanonicalToolsListJSON 返回按确定性字节序冻结的 tools/list 结果 JSON（防御性拷贝）。
func CanonicalToolsListJSON(role EndpointRole) ([]byte, error) {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return nil, fmt.Errorf("%w: 未知端点角色 %q", core.ErrInvalidArgument, role)
	}
	return bytes.Clone(ep.canonJSON), nil
}

// CanonicalStaticCoordinatorToolsListJSON 返回静态主控模式按确定性字节序冻结的 9 工具列表 JSON（与 RoleCoordinator 一致，防御性拷贝）。
func CanonicalStaticCoordinatorToolsListJSON() ([]byte, error) {
	return bytes.Clone(staticCoordinatorToolsJSON), nil
}

// EndpointGoldenDigest 返回指定角色端点冻结 tools/list JSON 的 SHA-256 十六进制摘要。
func EndpointGoldenDigest(role EndpointRole) (string, error) {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return "", fmt.Errorf("%w: 未知端点角色 %q", core.ErrInvalidArgument, role)
	}
	return ep.digestHex, nil
}

// EstimateRoleSchemaTokens 返回指定角色端点冻结 tools/list JSON 的保守 Token 估算值。
func EstimateRoleSchemaTokens(role EndpointRole) (int, error) {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return 0, fmt.Errorf("%w: 未知端点角色 %q", core.ErrInvalidArgument, role)
	}
	return ep.estTokens, nil
}

// MaxTokensForRole 返回指定角色端点的 L1 Schema Token 硬预算上限。
func MaxTokensForRole(role EndpointRole) (int, error) {
	ep, ok := frozenEndpoints[role]
	if !ok {
		return 0, fmt.Errorf("%w: 未知端点角色 %q", core.ErrInvalidArgument, role)
	}
	return ep.maxTokens, nil
}

func nervToolSpec(totalCoordTools int) ToolSpec {
	return ToolSpec{
		Name:        "nerv",
		Description: fmt.Sprintf("启停或附着蜂群；start/attach后解锁%d工具", totalCoordTools),
		Properties: []ToolProperty{
			{Name: "action", Type: "string", Description: "操作类型", Enum: []string{"start", "attach", "status", "stop"}},
			{Name: "title", Type: "string", Description: "蜂群标题"},
			{Name: "work_dir", Type: "string", Description: "工作目录(默认当前)"},
		},
		Required: []string{"action"},
	}
}

func preSwarmTools() []ToolSpec {
	return []ToolSpec{nervToolSpec(len(workerTools()) + 2)}
}

func recallToolSpec() ToolSpec {
	return ToolSpec{
		Name:        "recall",
		Description: "只读召回对象、消息、会议室、论坛、指南或活记忆",
		Properties: []ToolProperty{
			{Name: "uri", Type: "string", Description: "artifact://|msg://|mem://|guide://|room://|forum://"},
			{Name: "query", Type: "string", Description: "活记忆检索词"},
			{Name: "limit", Type: "integer", Description: "上限(默认10)"},
		},
	}
}

func workerTools() []ToolSpec {
	return []ToolSpec{
		{
			Name:        "agent",
			Description: "管理成员；省略配置自动继承，kill不可逆删干净worktree，Worker仅Helper(depth<2)",
			Properties: []ToolProperty{
				{Name: "action", Type: "string", Description: "操作", Enum: []string{"spawn", "status", "cancel", "kill", "pool", "title"}},
				{Name: "name", Type: "string", Description: "成员名(title填新群名)"},
				{Name: "role", Type: "string", Description: "verifier默认inherit+只读", Enum: []string{"worker", "verifier"}},
				{Name: "brief", Type: "string", Description: "公开任务说明"},
				{Name: "tasks", Type: "array", Description: "分片(<name>-1..k)", ItemType: "string"},
				{Name: "n", Type: "integer", Description: "副本数"},
				{Name: "fork_from", Type: "string", Description: "分叉源(返fork_mode)"},
				{Name: "workspace", Type: "string", Description: "多作者默认worktree，非Git退inherit", Enum: []string{"worktree", "inherit"}},
				{Name: "node", Type: "string", Description: "节点"},
				{Name: "harness", Type: "string", Description: "驱动"},
				{Name: "model", Type: "string", Description: "模型"},
				{Name: "effort", Type: "string", Description: "推理强度"},
			},
			Required: []string{"action"},
		},
		{
			Name:        "post",
			Description: "发帖唤醒(@name)；>4KB自动Spill为artifact://",
			Properties: []ToolProperty{
				{Name: "text", Type: "string", Description: "正文(自动提@name)"},
				{Name: "to", Type: "string", Description: "@name|#ch|dm:<name>"},
				{Name: "done", Type: "boolean", Description: "结单"},
				{Name: "attach_paths", Type: "array", Description: "受限目录大文件入柜", ItemType: "string"},
				{Name: "refs", Type: "array", Description: "引用URI", ItemType: "string"},
				{Name: "memory_note", Type: "string", Description: "写入活记忆结论"},
			},
			Required: []string{"text"},
		},
		{
			Name:        "read",
			Description: "游标读板；截断恒返head",
			Properties: []ToolProperty{
				{Name: "since", Type: "integer", Description: "此seq后"},
				{Name: "seqs", Type: "array", Description: "指定序号", ItemType: "integer"},
				{Name: "tail", Type: "integer", Description: "最近N条"},
				{Name: "channel", Type: "string", Description: "频道/dm:<peer>"},
				{Name: "limit", Type: "integer", Description: "条数(默认20)"},
			},
		},
		{
			Name:        "wait",
			Description: "零消耗休眠等唤醒，5m心跳+进度保活，有@或结单即返",
			Properties: []ToolProperty{
				{Name: "since", Type: "integer", Description: "已读seq"},
				{Name: "mentions_only", Type: "boolean", Description: "仅@"},
				{Name: "channel", Type: "string", Description: "频道"},
				{Name: "timeout_sec", Type: "integer", Description: "1-1800s"},
			},
		},
		recallToolSpec(),
		{
			Name:        "room",
			Description: "异步会议室(讨论/盲评，不阻塞)",
			Properties: []ToolProperty{
				{Name: "action", Type: "string", Description: "操作", Enum: []string{"open", "list", "read", "post", "close"}},
				{Name: "room_id", Type: "string", Description: "房间ID"},
				{Name: "topic", Type: "string", Description: "议题"},
				{Name: "mode", Type: "string", Description: "模式", Enum: []string{"open", "blind"}},
				{Name: "text", Type: "string", Description: "正文(@name轻通知)"},
				{Name: "reply_to", Type: "integer", Description: "回复seq"},
				{Name: "since", Type: "integer", Description: "此seq后"},
				{Name: "limit", Type: "integer", Description: "上限"},
				{Name: "refs", Type: "array", Description: "引用URI", ItemType: "string"},
				{Name: "participants", Type: "array", Description: "盲评审员", ItemType: "string"},
				{Name: "rounds", Type: "integer", Description: "轮次1-2"},
				{Name: "summary", Type: "string", Description: "关房总结"},
			},
			Required: []string{"action"},
		},
		{
			Name:        "forum",
			Description: "异步论坛(项目/全局发帖回帖检索)",
			Properties: []ToolProperty{
				{Name: "action", Type: "string", Description: "操作", Enum: []string{"list", "search", "read", "post", "reply", "status"}},
				{Name: "thread_id", Type: "string", Description: "帖子ID"},
				{Name: "project_id", Type: "string", Description: "项目ID(global跨项目)"},
				{Name: "category", Type: "string", Description: "分类", Enum: []string{"discussion", "proposal", "adr", "pitfall", "question"}},
				{Name: "title", Type: "string", Description: "标题"},
				{Name: "text", Type: "string", Description: "正文(@name轻通知)"},
				{Name: "query", Type: "string", Description: "搜索词"},
				{Name: "tags", Type: "array", Description: "标签", ItemType: "string"},
				{Name: "refs", Type: "array", Description: "引用URI", ItemType: "string"},
				{Name: "status", Type: "string", Description: "状态", Enum: []string{"open", "pinned", "resolved"}},
				{Name: "since", Type: "integer", Description: "此seq后"},
				{Name: "limit", Type: "integer", Description: "上限"},
			},
			Required: []string{"action"},
		},
	}
}

func coordinatorTools() []ToolSpec {
	collab := workerTools()
	collab = append(collab, ToolSpec{
		Name:        "debate",
		Description: "异步异构盲评合议(<1s返回running，完结自动@coordinator+artifact://)",
		Properties: []ToolProperty{
			{Name: "topic", Type: "string", Description: "评审议题"},
			{Name: "context_refs", Type: "array", Description: "上下文URI", ItemType: "string"},
			{Name: "participants", Type: "array", Description: "异构参评者(省略自动抽取)", ItemType: "string"},
			{Name: "blind", Type: "boolean", Description: "防锚定盲评(默认true)"},
			{Name: "rounds", Type: "integer", Description: "轮次1或2(默认1)"},
		},
		Required: []string{"topic"},
	})
	tools := make([]ToolSpec, 0, len(collab)+1)
	tools = append(tools, nervToolSpec(len(collab)+1))
	tools = append(tools, collab...)
	return tools
}

func arbiterTools() []ToolSpec {
	return []ToolSpec{
		recallToolSpec(),
		{
			Name:        "verdict",
			Description: "提交白纸只读裁判四选一裁决",
			Properties: []ToolProperty{
				{Name: "decision", Type: "string", Description: "裁决动作", Enum: []string{"continue", "nudge", "replace_with_ground_truth", "escalate_human"}},
				{Name: "reason", Type: "string", Description: "客观裁决依据"},
				{Name: "replace_base", Type: "string", Description: "换血基线(默认snapshot)", Enum: []string{"snapshot", "base_commit"}},
				{Name: "nudge_text", Type: "string", Description: "nudge纠偏指令"},
				{Name: "ground_truth_brief", Type: "string", Description: "换血一手地面真相Brief"},
				{Name: "human_question", Type: "string", Description: "escalate_human单句提问"},
			},
			Required: []string{"decision", "reason"},
		},
	}
}

// marshalCanonicalToolsList 按固定字段顺序手工序列化 tools/list 结果，保证跨运行字节级确定性。
func marshalCanonicalToolsList(tools []ToolSpec) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"tools":[`)
	for i, t := range tools {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(`{"name":`)
		writeJSONString(&buf, t.Name)
		buf.WriteString(`,"description":`)
		writeJSONString(&buf, t.Description)
		buf.WriteString(`,"inputSchema":{"type":"object","properties":{`)
		for j, p := range t.Properties {
			if j > 0 {
				buf.WriteByte(',')
			}
			writeJSONString(&buf, p.Name)
			buf.WriteString(`:{"type":`)
			writeJSONString(&buf, p.Type)
			if p.Description != "" {
				buf.WriteString(`,"description":`)
				writeJSONString(&buf, p.Description)
			}
			if len(p.Enum) > 0 {
				buf.WriteString(`,"enum":[`)
				for k, v := range p.Enum {
					if k > 0 {
						buf.WriteByte(',')
					}
					writeJSONString(&buf, v)
				}
				buf.WriteByte(']')
			}
			if p.Type == "array" && p.ItemType != "" {
				buf.WriteString(`,"items":{"type":`)
				writeJSONString(&buf, p.ItemType)
				buf.WriteByte('}')
			}
			buf.WriteByte('}')
		}
		buf.WriteByte('}')
		if len(t.Required) > 0 {
			buf.WriteString(`,"required":[`)
			for j, req := range t.Required {
				if j > 0 {
					buf.WriteByte(',')
				}
				writeJSONString(&buf, req)
			}
			buf.WriteByte(']')
		}
		buf.WriteString(`}}`)
	}
	buf.WriteString(`]}`)
	return buf.Bytes()
}

func writeJSONString(buf *bytes.Buffer, s string) {
	b, _ := json.Marshal(s)
	buf.Write(b)
}
