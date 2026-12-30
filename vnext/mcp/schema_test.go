package mcp_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

// TestSchemaBudgetsToolCountsAndDeterminism 验证 1→7/8/2 工具数、L1 Token 预算、确定性字节序与 Golden SHA-256。
func TestSchemaBudgetsToolCountsAndDeterminism(t *testing.T) {
	want := map[mcp.EndpointRole]struct {
		tools     []string
		maxTokens int
	}{
		mcp.RolePreSwarm: {
			tools:     []string{"nerv"},
			maxTokens: mcp.MaxPreSwarmTokens,
		},
		mcp.RoleWorker: {
			tools:     []string{"agent", "post", "read", "wait", "recall", "room", "forum"},
			maxTokens: mcp.MaxWorkerTokens,
		},
		mcp.RoleCoordinator: {
			tools:     []string{"agent", "post", "read", "wait", "recall", "room", "forum", "debate"},
			maxTokens: mcp.MaxCoordinatorTokens,
		},
		mcp.RoleArbiter: {
			tools:     []string{"recall", "verdict"},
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
		}
		if !slices.Equal(gotNames, spec.tools) {
			t.Fatalf("角色 %s 工具集不匹配: got=%v want=%v", role, gotNames, spec.tools)
		}

		raw1, err := mcp.CanonicalToolsListJSON(role)
		if err != nil {
			t.Fatalf("CanonicalToolsListJSON(%s) 失败: %v", role, err)
		}
		raw2, err := mcp.CanonicalToolsListJSON(role)
		if err != nil {
			t.Fatalf("二次 CanonicalToolsListJSON(%s) 失败: %v", role, err)
		}
		if !bytes.Equal(raw1, raw2) {
			t.Fatalf("角色 %s tools/list JSON 不具备确定性字节序", role)
		}
		if !json.Valid(raw1) {
			t.Fatalf("角色 %s tools/list 输出非法 JSON: %s", role, raw1)
		}

		// 验证防御性拷贝：修改返回字节切片不得影响内部冻结副本。
		raw1[0] = 'X'
		raw3, _ := mcp.CanonicalToolsListJSON(role)
		if raw3[0] == 'X' {
			t.Fatalf("CanonicalToolsListJSON(%s) 未返回防御性拷贝", role)
		}

		// 验证 Golden SHA-256 与规范 JSON 字节严格一致。
		sum := sha256.Sum256(raw3)
		wantDigest := hex.EncodeToString(sum[:])
		gotDigest, err := mcp.EndpointGoldenDigest(role)
		if err != nil {
			t.Fatalf("EndpointGoldenDigest(%s) 失败: %v", role, err)
		}
		if len(gotDigest) != 64 || gotDigest != wantDigest {
			t.Fatalf("角色 %s Golden SHA-256 不一致: got=%s want=%s", role, gotDigest, wantDigest)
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
			t.Fatalf("角色 %s L1 Schema 估算 Token=%d 超出硬预算上限 %d (bytes=%d)", role, estTokens, spec.maxTokens, len(raw3))
		}
		t.Logf("端点 %-11s | 工具数=%d | bytes=%4d | est_tokens=%3d / %4d | sha256=%s",
			role, len(tools), len(raw3), estTokens, spec.maxTokens, gotDigest[:16])
	}

	// 4 个角色的 Golden SHA-256 必须两两不同，worker/coordinator/arbiter 保持零改动冻结。
	const (
		wantPreSwarmPrefix    = "ea6115882e82bc16"
		wantWorkerPrefix      = "73b4a69570977a5e"
		wantCoordinatorPrefix = "672dc326ada4b4bc"
		wantArbiterPrefix     = "68ea7ff3460fffb2"
	)
	if !strings.HasPrefix(digests[mcp.RolePreSwarm], wantPreSwarmPrefix) {
		t.Fatalf("RolePreSwarm Golden SHA-256 不得漂移: got=%s want_prefix=%s", digests[mcp.RolePreSwarm], wantPreSwarmPrefix)
	}
	if !strings.HasPrefix(digests[mcp.RoleWorker], wantWorkerPrefix) {
		t.Fatalf("RoleWorker Golden SHA-256 漂移: got=%s want_prefix=%s", digests[mcp.RoleWorker], wantWorkerPrefix)
	}
	if !strings.HasPrefix(digests[mcp.RoleCoordinator], wantCoordinatorPrefix) {
		t.Fatalf("RoleCoordinator Golden SHA-256 漂移: got=%s want_prefix=%s", digests[mcp.RoleCoordinator], wantCoordinatorPrefix)
	}
	if !strings.HasPrefix(digests[mcp.RoleArbiter], wantArbiterPrefix) {
		t.Fatalf("RoleArbiter Golden SHA-256 不得漂移: got=%s want_prefix=%s", digests[mcp.RoleArbiter], wantArbiterPrefix)
	}

	seen := make(map[string]mcp.EndpointRole, len(digests))
	for r, d := range digests {
		if prev, dup := seen[d]; dup {
			t.Fatalf("角色 %s 与 %s 的 Golden SHA-256 发生意外碰撞: %s", prev, r, d)
		}
		seen[d] = r
	}
}

// TestCanonicalStaticCoordinatorToolsListJSON 验证静态主控 9 工具列表的确定性字节序、工具顺序与防御性拷贝。
func TestCanonicalStaticCoordinatorToolsListJSON(t *testing.T) {
	raw1, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
	if err != nil {
		t.Fatalf("CanonicalStaticCoordinatorToolsListJSON 失败: %v", err)
	}
	raw2, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
	if err != nil {
		t.Fatalf("二次 CanonicalStaticCoordinatorToolsListJSON 失败: %v", err)
	}
	if !bytes.Equal(raw1, raw2) {
		t.Fatal("静态主控 9 工具列表 JSON 不具备确定性字节序")
	}
	if !json.Valid(raw1) {
		t.Fatalf("静态主控 9 工具列表输出非法 JSON: %s", raw1)
	}
	raw1[0] = 'X'
	raw3, err := mcp.CanonicalStaticCoordinatorToolsListJSON()
	if err != nil || raw3[0] == 'X' {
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
	wantNames := []string{"nerv", "agent", "post", "read", "wait", "recall", "room", "forum", "debate"}
	gotNames := make([]string, len(parsed.Tools))
	for i, tool := range parsed.Tools {
		gotNames[i] = tool.Name
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("静态主控工具列表不匹配: got=%v want=%v", gotNames, wantNames)
	}
	if !strings.Contains(parsed.Tools[0].Description, "解锁8工具") {
		t.Fatalf("nerv 工具描述应更新为解锁8工具，实际: %q", parsed.Tools[0].Description)
	}
}

// TestSchemaBannedLegacyFieldsAndStrictActions 严禁任何端点出现已砍掉的字段或非法 agent.action 枚举。
func TestSchemaBannedLegacyFieldsAndStrictActions(t *testing.T) {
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

	// 严格核查 agent.action 枚举仅为 spawn|status|cancel|kill|pool|title，无 fork/stop，且 fork_from 独立存在。
	coordTools, err := mcp.ToolsForRole(mcp.RoleCoordinator)
	if err != nil {
		t.Fatalf("ToolsForRole(coordinator) 失败: %v", err)
	}
	var agentSpec *mcp.ToolSpec
	var postSpec *mcp.ToolSpec
	var waitSpec *mcp.ToolSpec
	var roomSpec *mcp.ToolSpec
	var forumSpec *mcp.ToolSpec
	for i := range coordTools {
		switch coordTools[i].Name {
		case "agent":
			agentSpec = &coordTools[i]
		case "post":
			postSpec = &coordTools[i]
		case "wait":
			waitSpec = &coordTools[i]
		case "room":
			roomSpec = &coordTools[i]
		case "forum":
			forumSpec = &coordTools[i]
		}
	}
	if agentSpec == nil || postSpec == nil || waitSpec == nil || roomSpec == nil || forumSpec == nil {
		t.Fatal("coordinator 端点缺少 agent/post/wait/room/forum 工具")
	}

	foundTimeoutSec := false
	for _, prop := range waitSpec.Properties {
		if prop.Name == "timeout_sec" && prop.Type == "integer" {
			foundTimeoutSec = true
		}
	}
	if !foundTimeoutSec {
		t.Fatal("wait Schema 缺少整数类型 timeout_sec 字段")
	}

	wantRoomActions := []string{"open", "list", "read", "post", "close"}
	wantForumActions := []string{"list", "search", "read", "post", "reply", "status"}
	for _, prop := range roomSpec.Properties {
		if prop.Name == "action" && !slices.Equal(prop.Enum, wantRoomActions) {
			t.Fatalf("room.action 枚举不匹配: got=%v want=%v", prop.Enum, wantRoomActions)
		}
	}
	for _, prop := range forumSpec.Properties {
		if prop.Name == "action" && !slices.Equal(prop.Enum, wantForumActions) {
			t.Fatalf("forum.action 枚举不匹配: got=%v want=%v", prop.Enum, wantForumActions)
		}
	}

	wantActions := []string{"spawn", "status", "cancel", "kill", "pool", "title"}
	foundAction := false
	foundForkFrom := false
	for _, prop := range agentSpec.Properties {
		if prop.Name == "action" {
			foundAction = true
			if !slices.Equal(prop.Enum, wantActions) {
				t.Fatalf("agent.action 枚举不匹配: got=%v want=%v", prop.Enum, wantActions)
			}
		}
		if prop.Name == "fork_from" {
			foundForkFrom = true
		}
	}
	if !foundAction || !foundForkFrom {
		t.Fatalf("agent Schema 缺少 action(%v) 或 fork_from(%v)", foundAction, foundForkFrom)
	}

	foundMemoryNote := false
	for _, prop := range postSpec.Properties {
		if prop.Name == "memory_note" && prop.Type == "string" {
			foundMemoryNote = true
		}
		if prop.Name == "ask_human" || prop.Name == "capsule" {
			t.Fatalf("post Schema 不得包含已砍字段 %q", prop.Name)
		}
	}
	if !foundMemoryNote {
		t.Fatal("post Schema 缺少单字符串 memory_note 字段")
	}

	// 运行时严禁通过未知字段绕道传入已砍字段 ask_human / capsule。
	env := newTestEnv(t, testEnvOpts{})
	_, err = env.eng.InvokeTool(context.Background(), env.coordCall(), "post",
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
