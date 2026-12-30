package mcp

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
)

// TestSchemaReSerializationDeterminism 直接重复执行 initFrozenEndpoints 与 marshalCanonicalToolsList，
// 真实校验重新序列化路径的字节级确定性（避免仅克隆包初始化缓存而掩盖 map 随机遍历等非确定性缺陷）。
func TestSchemaReSerializationDeterminism(t *testing.T) {
	const iterations = 32

	roleBuilders := map[EndpointRole]func() []ToolSpec{
		RolePreSwarm:    preSwarmTools,
		RoleWorker:      workerTools,
		RoleCoordinator: coordinatorTools,
		RoleArbiter:     arbiterTools,
	}

	for i := 0; i < iterations; i++ {
		rebuilt := initFrozenEndpoints()
		if len(rebuilt) != len(allEndpointRoles) {
			t.Fatalf("第 %d 次 initFrozenEndpoints() 角色数异常: got=%d want=%d", i+1, len(rebuilt), len(allEndpointRoles))
		}
		for _, role := range allEndpointRoles {
			cached, ok := frozenEndpoints[role]
			if !ok {
				t.Fatalf("包缓存缺少角色 %s", role)
			}
			fresh, ok := rebuilt[role]
			if !ok {
				t.Fatalf("第 %d 次 initFrozenEndpoints() 缺少角色 %s", i+1, role)
			}
			if !json.Valid(fresh.canonJSON) {
				t.Fatalf("第 %d 次重建角色 %s 产出非法 JSON: %s", i+1, role, fresh.canonJSON)
			}
			if !bytes.Equal(fresh.canonJSON, cached.canonJSON) {
				t.Fatalf("第 %d 次 initFrozenEndpoints() 角色 %s 字节序漂移:\ngot:  %s\nwant: %s",
					i+1, role, fresh.canonJSON, cached.canonJSON)
			}
			sum := sha256.Sum256(fresh.canonJSON)
			wantHex := hex.EncodeToString(sum[:])
			if fresh.digestHex != wantHex || fresh.digestHex != cached.digestHex {
				t.Fatalf("第 %d 次重建角色 %s 摘要漂移: fresh=%s cached=%s want=%s",
					i+1, role, fresh.digestHex, cached.digestHex, wantHex)
			}

			// 直接调用 marshalCanonicalToolsList 校验裸序列化路径无隐含非确定性。
			direct := marshalCanonicalToolsList(roleBuilders[role]())
			if !bytes.Equal(direct, cached.canonJSON) {
				t.Fatalf("第 %d 次直接调用 marshalCanonicalToolsList(%s) 字节序漂移", i+1, role)
			}
		}

		// 同步校验静态主控 9 工具列表（nerv + coordinatorTools）的直接重新序列化确定性。
		staticTools := append(preSwarmTools(), coordinatorTools()...)
		freshStatic := marshalCanonicalToolsList(staticTools)
		if !json.Valid(freshStatic) {
			t.Fatalf("第 %d 次重新序列化静态主控工具列表产出非法 JSON: %s", i+1, freshStatic)
		}
		if !bytes.Equal(freshStatic, staticCoordinatorToolsJSON) {
			t.Fatalf("第 %d 次重新序列化静态主控工具列表字节序漂移:\ngot:  %s\nwant: %s",
				i+1, freshStatic, staticCoordinatorToolsJSON)
		}
	}
}
