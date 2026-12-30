package mcp_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestSchemaBudgetsToolCountsAndDeterminism 验证 1→7/8/2 工具面、L1 宽容显式预算、
// 多次序列化字节级确定性（护住 Prompt Cache）及角色隔离与工具数一致性，不再以僵硬哈希锁阻断合法 Schema 演进。
func TestSchemaBudgetsToolCountsAndDeterminism(t *testing.T) {
	want := map[mcp.EndpointRole]struct {
		tools     []string
		forbidden []string
		maxTokens int
	}{
		mcp.RolePreSwarm: {
			tools:     []string{"nerv"},
			forbidden: []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate", "verdict"},
			maxTokens: mcp.MaxPreSwarmTokens,
		},
		mcp.RoleWorker: {
			tools:     []string{"agent", "post", "read", "wait", "recall", "room", "forum"},
			forbidden: []string{"nerv", "debate", "verdict"},
			maxTokens: mcp.MaxWorkerTokens,
		},
		mcp.RoleCoordinator: {
			tools:     []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate"},
			forbidden: []string{"nerv", "verdict"},
			maxTokens: mcp.MaxCoordinatorTokens,
		},
		mcp.RoleArbiter: {
			tools:     []string{"recall", "verdict"},
			forbidden: []string{"nerv", "agent", "post", "read", "wait", "room", "forum", "debate"},
			maxTokens: mcp.MaxArbiterTokens,
		},
	}

	roles := mcp.AllEndpointRoles()
	if len(roles) != 4 {
		t.Fatalf("端点角色数应为 4，实际 %d: %v", len(roles), roles)
	}

	digests := make(map[mcp.EndpointRole]string, len(roles))
	for _, role := range roles {
		spec := want[role]
		tools, err := mcp.ToolsForRole(role)
		if err != nil {
			t.Fatalf("ToolsForRole(%s) 失败: %v", role, err)
		}
		gotNames := make([]string, len(tools))
		for i, tool := range tools {
			gotNames[i] = tool.Name
			if !mcp.IsToolAllowed(role, tool.Name) {
				t.Fatalf("角色 %s 工具白名单应放行 %q", role, tool.Name)
			}
		}
		if !slices.Equal(gotNames, spec.tools) {
			t.Fatalf("角色 %s 工具集不匹配: got=%v want=%v", role, gotNames, spec.tools)
		}
		for _, denied := range spec.forbidden {
			if mcp.IsToolAllowed(role, denied) {
				t.Fatalf("角色 %s 工具白名单不得放行 %q", role, denied)
			}
		}

		// 多次序列化字节级确定性与合法 JSON 校验（确保 Prompt Cache 前缀稳定）。
		baseline, err := mcp.CanonicalToolsListJSON(role)
		if err != nil {
			t.Fatalf("CanonicalToolsListJSON(%s) 失败: %v", role, err)
		}
		if !json.Valid(baseline) {
			t.Fatalf("角色 %s tools/list 输出非法 JSON: %s", role, baseline)
		}
		for i := 0; i < 16; i++ {
			again, err := mcp.CanonicalToolsListJSON(role)
			if err != nil {
				t.Fatalf("第 %d 次 CanonicalToolsListJSON(%s) 失败: %v", i+1, role, err)
			}
			if !bytes.Equal(baseline, again) {
				t.Fatalf("角色 %s 第 %d 次 tools/list 序列化出现字节漂移", role, i+1)
			}
		}

		// 验证防御性拷贝：修改返回字节切片不得影响内部冻结副本。
		mutated := bytes.Clone(baseline)
		baseline[0] = 'X'
		fresh, err := mcp.CanonicalToolsListJSON(role)
		if err != nil || !bytes.Equal(fresh, mutated) {
			t.Fatalf("CanonicalToolsListJSON(%s) 未返回防御性拷贝: err=%v", role, err)
		}

		// 验证运行期摘要与规范 JSON 字节严格一致，且 4 个角色互不碰撞。
		sum := sha256.Sum256(fresh)
		wantDigest := hex.EncodeToString(sum[:])
		gotDigest, err := mcp.EndpointGoldenDigest(role)
		if err != nil {
			t.Fatalf("EndpointGoldenDigest(%s) 失败: %v", role, err)
		}
		if len(gotDigest) != 64 || gotDigest != wantDigest {
			t.Fatalf("角色 %s 摘要与规范 JSON 字节不一致: got=%s want=%s", role, gotDigest, wantDigest)
		}
		digests[role] = gotDigest

		estTokens, err := mcp.EstimateRoleSchemaTokens(role)
		if err != nil {
			t.Fatalf("EstimateRoleSchemaTokens(%s) 失败: %v", role, err)
		}
		maxTokens, err := mcp.MaxTokensForRole(role)
		if err != nil || maxTokens != spec.maxTokens {
			t.Fatalf("MaxTokensForRole(%s) 不匹配: got=%d err=%v want=%d", role, maxTokens, err, spec.maxTokens)
		}
		if estTokens > spec.maxTokens {
			t.Fatalf("角色 %s L1 Schema 估算 Token=%d 超出预算上限 %d (bytes=%d)", role, estTokens, spec.maxTokens, len(fresh))
		}
		t.Logf("端点 %-11s | 工具数=%d | bytes=%4d | est_tokens=%4d / %4d | sha256=%s",
			role, len(tools), len(fresh), estTokens, spec.maxTokens, gotDigest[:16])
	}

	seen := make(map[string]mcp.EndpointRole, len(digests))
	for r, d := range digests {
		if prev, dup := seen[d]; dup {
			t.Fatalf("角色 %s 与 %s 的 Schema 摘要发生意外碰撞: %s", prev, r, d)
		}
		seen[d] = r
	}
}

// TestCanonicalStaticCoordinatorToolsListJSONAndToolCountConsistency 验证静态主控 9 工具列表的确定性字节序，
// 并断言 nerv 描述、静态列表与 MCP prompts/get 文案中的解锁工具数均与 RoleCoordinator 实际工具总数严格一致。
func TestCanonicalStaticCoordinatorToolsListJSONAndToolCountConsistency(t *testing.T) {
	preTools, err := mcp.ToolsForRole(mcp.RolePreSwarm)
	if err != nil {
		t.Fatalf("ToolsForRole(pre_swarm) 失败: %v", err)
	}
	coordTools, err := mcp.ToolsForRole(mcp.RoleCoordinator)
	if err != nil {
		t.Fatalf("ToolsForRole(coordinator) 失败: %v", err)
	}
	wantUnlocked := len(coordTools)

	// 1. 静态主控工具列表的多次序列化字节级确定性与防御性拷贝。
	raw1, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
	if err != nil {
		t.Fatalf("CanonicalStaticCoordinatorToolsListJSON 失败: %v", err)
	}
	if !json.Valid(raw1) {
		t.Fatalf("静态主控工具列表输出非法 JSON: %s", raw1)
	}
	for i := 0; i < 16; i++ {
		rawNext, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
		if err != nil || !bytes.Equal(raw1, rawNext) {
			t.Fatalf("静态主控工具列表第 %d 次序列化不具备字节级确定性: err=%v", i+1, err)
		}
	}
	snapshot := bytes.Clone(raw1)
	raw1[0] = 'X'
	raw3, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
	if err != nil || !bytes.Equal(raw3, snapshot) {
		t.Fatalf("CanonicalStaticCoordinatorToolsListJSON 未返回防御性拷贝: err=%v", err)
	}

	var parsed struct {
		Tools []struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(raw3, &parsed); err != nil {
		t.Fatalf("解析静态主控工具列表失败: %v", err)
	}
	wantNames := make([]string, 0, len(preTools)+len(coordTools))
	for _, tool := range preTools {
		wantNames = append(wantNames, tool.Name)
	}
	for _, tool := range coordTools {
		wantNames = append(wantNames, tool.Name)
	}
	gotNames := make([]string, len(parsed.Tools))
	for i, tool := range parsed.Tools {
		gotNames[i] = tool.Name
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("静态主控工具列表不匹配: got=%v want=%v", gotNames, wantNames)
	}

	// 2. nerv 工具描述（pre_swarm 与静态主控列表）必须与 RoleCoordinator 实际工具数一致。
	wantDescFragment := fmt.Sprintf("解锁%d工具", wantUnlocked)
	if !strings.Contains(preTools[0].Description, wantDescFragment) {
		t.Fatalf("pre_swarm nerv 工具描述应包含 %q，实际: %q", wantDescFragment, preTools[0].Description)
	}
	if !strings.Contains(parsed.Tools[0].Description, wantDescFragment) {
		t.Fatalf("静态主控 nerv 工具描述应包含 %q，实际: %q", wantDescFragment, parsed.Tools[0].Description)
	}
	if strings.Contains(preTools[0].Description, "6工具") {
		t.Fatalf("nerv 工具描述存在过时的 6工具 漂移: %q", preTools[0].Description)
	}

	// 3. MCP prompts/get("nerv") 文案中的解锁工具数必须与 RoleCoordinator 实际工具数一致。
	env := newTestEnv(t, testEnvOpts{})
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"nerv"}}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := mcp.ServeStdio(context.Background(), strings.NewReader(in), &out, mcp.StdioOptions{Engine: env.eng}); err != nil {
		t.Fatalf("ServeStdio 获取 prompts/get 失败: %v", err)
	}
	wantPromptFragment := fmt.Sprintf("解锁 %d 枚协作工具", wantUnlocked)
	if !strings.Contains(out.String(), wantPromptFragment) {
		t.Fatalf("prompts/get(nerv) 应包含 %q，实际输出:\n%s", wantPromptFragment, out.String())
	}
	if strings.Contains(out.String(), "6 枚协作工具") || strings.Contains(out.String(), "解锁6工具") {
		t.Fatalf("prompts/get(nerv) 存在过时的 6 工具文案漂移:\n%s", out.String())
	}
}

// TestSchemaContractsCoreParametersAndBannedLegacyFields 校验全角色核心参数类型/枚举/必填契约、
// recall.uri 协议前缀完整性，并严禁任何端点重新混入已废弃字段或非法动作枚举。
func TestSchemaContractsCoreParametersAndBannedLegacyFields(t *testing.T) {
	bannedSubstrings := []string{
		"ask_human",
		"capsule",
		"room_ctl",
		"swarm_ctl",
		"board_post",
		"nerv_skill",
	}

	for _, role := range mcp.AllEndpointRoles() {
		raw, err := mcp.CanonicalToolsListJSON(role)
		if err != nil {
			t.Fatalf("读取角色 %s Schema 失败: %v", role, err)
		}
		text := string(raw)
		for _, banned := range bannedSubstrings {
			if strings.Contains(text, banned) {
				t.Fatalf("角色 %s Schema 不得包含已废弃词条 %q", role, banned)
			}
		}
	}

	indexTools := func(role mcp.EndpointRole) map[string]mcp.ToolSpec {
		tools, err := mcp.ToolsForRole(role)
		if err != nil {
			t.Fatalf("ToolsForRole(%s) 失败: %v", role, err)
		}
		m := make(map[string]mcp.ToolSpec, len(tools))
		for _, tool := range tools {
			m[tool.Name] = tool
		}
		return m
	}
	propOf := func(tool mcp.ToolSpec, name string) mcp.ToolProperty {
		for _, prop := range tool.Properties {
			if prop.Name == name {
				return prop
			}
		}
		t.Fatalf("工具 %q 缺少核心参数 %q", tool.Name, name)
		return mcp.ToolProperty{}
	}
	assertProp := func(tool mcp.ToolSpec, name, wantType, wantItemType string, wantEnum []string) mcp.ToolProperty {
		p := propOf(tool, name)
		if p.Type != wantType {
			t.Fatalf("工具 %q 参数 %q 类型不匹配: got=%q want=%q", tool.Name, name, p.Type, wantType)
		}
		if wantItemType != "" && p.ItemType != wantItemType {
			t.Fatalf("工具 %q 数组参数 %q 元素类型不匹配: got=%q want=%q", tool.Name, name, p.ItemType, wantItemType)
		}
		if wantEnum != nil && !slices.Equal(p.Enum, wantEnum) {
			t.Fatalf("工具 %q 参数 %q 枚举不匹配: got=%v want=%v", tool.Name, name, p.Enum, wantEnum)
		}
		return p
	}

	// 1. pre_swarm: nerv 契约
	preMap := indexTools(mcp.RolePreSwarm)
	nervSpec := preMap["nerv"]
	assertProp(nervSpec, "action", "string", "", []string{"start", "attach", "status", "stop"})
	assertProp(nervSpec, "title", "string", "", nil)
	assertProp(nervSpec, "work_dir", "string", "", nil)
	if !slices.Equal(nervSpec.Required, []string{"action"}) {
		t.Fatalf("nerv.required 不匹配: got=%v", nervSpec.Required)
	}

	// 2. coordinator: agent / post / read / wait / recall / room / forum / debate 契约
	coordMap := indexTools(mcp.RoleCoordinator)

	agentSpec := coordMap["agent"]
	assertProp(agentSpec, "action", "string", "", []string{"spawn", "status", "cancel", "kill", "pool", "title"})
	assertProp(agentSpec, "role", "string", "", []string{"worker", "verifier"})
	assertProp(agentSpec, "workspace", "string", "", []string{"worktree", "inherit"})
	assertProp(agentSpec, "tasks", "array", "string", nil)
	assertProp(agentSpec, "n", "integer", "", nil)
	assertProp(agentSpec, "fork_from", "string", "", nil)
	if !slices.Equal(agentSpec.Required, []string{"action"}) {
		t.Fatalf("agent.required 不匹配: got=%v", agentSpec.Required)
	}

	postSpec := coordMap["post"]
	assertProp(postSpec, "text", "string", "", nil)
	assertProp(postSpec, "to", "string", "", nil)
	assertProp(postSpec, "done", "boolean", "", nil)
	assertProp(postSpec, "attach_paths", "array", "string", nil)
	assertProp(postSpec, "refs", "array", "string", nil)
	assertProp(postSpec, "memory_note", "string", "", nil)
	if !slices.Equal(postSpec.Required, []string{"text"}) {
		t.Fatalf("post.required 不匹配: got=%v", postSpec.Required)
	}

	readSpec := coordMap["read"]
	assertProp(readSpec, "since", "integer", "", nil)
	assertProp(readSpec, "seqs", "array", "integer", nil)
	assertProp(readSpec, "tail", "integer", "", nil)
	assertProp(readSpec, "channel", "string", "", nil)
	assertProp(readSpec, "limit", "integer", "", nil)

	waitSpec := coordMap["wait"]
	assertProp(waitSpec, "since", "integer", "", nil)
	assertProp(waitSpec, "mentions_only", "boolean", "", nil)
	assertProp(waitSpec, "channel", "string", "", nil)
	assertProp(waitSpec, "timeout_sec", "integer", "", nil)

	// recall.uri 必须完整覆盖 handleRecall 实际支持的全部 6 类协议前缀。
	recallSpec := coordMap["recall"]
	recallURIProp := assertProp(recallSpec, "uri", "string", "", nil)
	assertProp(recallSpec, "query", "string", "", nil)
	assertProp(recallSpec, "limit", "integer", "", nil)
	for _, scheme := range []string{"artifact://", "msg://", "mem://", "guide://", "room://", "forum://"} {
		if !strings.Contains(recallURIProp.Description, scheme) {
			t.Fatalf("recall.uri 描述缺少实际支持的协议前缀 %q，实际描述: %q", scheme, recallURIProp.Description)
		}
	}

	roomSpec := coordMap["room"]
	assertProp(roomSpec, "action", "string", "", []string{"open", "list", "read", "post", "close"})
	assertProp(roomSpec, "mode", "string", "", []string{"open", "blind"})
	assertProp(roomSpec, "reply_to", "integer", "", nil)
	assertProp(roomSpec, "participants", "array", "string", nil)
	if !slices.Equal(roomSpec.Required, []string{"action"}) {
		t.Fatalf("room.required 不匹配: got=%v", roomSpec.Required)
	}

	forumSpec := coordMap["forum"]
	assertProp(forumSpec, "action", "string", "", []string{"list", "search", "read", "post", "reply", "status"})
	assertProp(forumSpec, "category", "string", "", []string{"discussion", "proposal", "adr", "pitfall", "question"})
	assertProp(forumSpec, "status", "string", "", []string{"open", "pinned", "resolved"})
	assertProp(forumSpec, "tags", "array", "string", nil)
	if !slices.Equal(forumSpec.Required, []string{"action"}) {
		t.Fatalf("forum.required 不匹配: got=%v", forumSpec.Required)
	}

	debateSpec := coordMap["debate"]
	assertProp(debateSpec, "topic", "string", "", nil)
	assertProp(debateSpec, "context_refs", "array", "string", nil)
	assertProp(debateSpec, "participants", "array", "string", nil)
	assertProp(debateSpec, "blind", "boolean", "", nil)
	assertProp(debateSpec, "rounds", "integer", "", nil)
	if !slices.Equal(debateSpec.Required, []string{"topic"}) {
		t.Fatalf("debate.required 不匹配: got=%v", debateSpec.Required)
	}

	// 3. arbiter: recall + verdict 契约
	arbMap := indexTools(mcp.RoleArbiter)
	verdictSpec := arbMap["verdict"]
	assertProp(verdictSpec, "decision", "string", "", []string{"continue", "nudge", "replace_with_ground_truth", "escalate_human"})
	assertProp(verdictSpec, "reason", "string", "", nil)
	assertProp(verdictSpec, "replace_base", "string", "", []string{"snapshot", "base_commit"})
	if !slices.Equal(verdictSpec.Required, []string{"decision", "reason"}) {
		t.Fatalf("verdict.required 不匹配: got=%v", verdictSpec.Required)
	}

	// 4. 运行时严禁通过未知字段或废弃动作绕道调用。
	env := newTestEnv(t, testEnvOpts{})
	_, err := env.eng.InvokeTool(context.Background(), env.coordCall(), "post",
		json.RawMessage(`{"text":"hi","ask_human":true}`))
	if err == nil {
		t.Fatal("传入已砍字段 ask_human 必须报错拒绝")
	}
	_, err = env.eng.InvokeTool(context.Background(), env.coordCall(), "post",
		json.RawMessage(`{"text":"hi","capsule":{"k":"v"}}`))
	if err == nil {
		t.Fatal("传入已砍字段 capsule 必须报错拒绝")
	}
	_, err = env.eng.InvokeTool(context.Background(), env.coordCall(), "agent",
		json.RawMessage(`{"action":"fork","name":"w1"}`))
	if err == nil {
		t.Fatal("agent.action=fork 已移除，调用必须报错拒绝")
	}
	_, err = env.eng.InvokeTool(context.Background(), env.coordCall(), "agent",
		json.RawMessage(`{"action":"stop","name":"w1"}`))
	if err == nil {
		t.Fatal("agent.action=stop 已移除，调用必须报错拒绝")
	}
}
