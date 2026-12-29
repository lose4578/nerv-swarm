package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// TestRound2MemoryDefaultProjectID 验证 R2-8：
// 配置 DefaultProjectID 后 GET /v1/memory 省略 project_id 时自动采用默认值；
// 显式传 project_id 时优先生效；两者皆空时返回 400。
func TestRound2MemoryDefaultProjectID(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	_, _ = store.AddMemory(ctx, core.MemoryEntry{
		ID:        "mem-def-1",
		ProjectID: "project.default01",
		Author:    "cache-builder",
		Note:      "CAS 缓存分片方案通过 21 项数据质量单测",
	})
	_, _ = store.AddMemory(ctx, core.MemoryEntry{
		ID:        "mem-other-1",
		ProjectID: "project.other99",
		Author:    "other-worker",
		Note:      "另一项目的 CAS 笔记",
	})

	// 1. 注入 DefaultProjectID：省略 project_id 时默认命中 project.default01。
	srvWithDefault, err := NewServer(Deps{
		Store:            store,
		DefaultProjectID: "project.default01",
	})
	if err != nil {
		t.Fatalf("初始化带 DefaultProjectID 的 Server 失败: %v", err)
	}
	defer srvWithDefault.Close()

	rec := httptest.NewRecorder()
	srvWithDefault.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?q=CAS", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("省略 project_id 且有 DefaultProjectID 时应返回 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	var resp MemorySearchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析响应失败: %v", err)
	}
	if resp.ProjectID != "project.default01" || len(resp.Entries) != 1 || resp.Entries[0].ID != "mem-def-1" {
		t.Fatalf("默认 project_id 查询结果异常: %+v", resp)
	}

	// 2. 显式传入 project_id 时应覆盖 DefaultProjectID。
	rec = httptest.NewRecorder()
	srvWithDefault.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?project_id=project.other99&q=CAS", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("显式 project_id 查询应返回 200，实际 %d: %s", rec.Code, rec.Body.String())
	}
	resp = MemorySearchResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析显式查询响应失败: %v", err)
	}
	if resp.ProjectID != "project.other99" || len(resp.Entries) != 1 || resp.Entries[0].ID != "mem-other-1" {
		t.Fatalf("显式 project_id 未覆盖默认值: %+v", resp)
	}

	// 3. 两者皆空时仍严格返回 400。
	srvNoDefault, err := NewServer(Deps{Store: store})
	if err != nil {
		t.Fatalf("初始化无 DefaultProjectID 的 Server 失败: %v", err)
	}
	defer srvNoDefault.Close()

	rec = httptest.NewRecorder()
	srvNoDefault.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/memory?q=CAS", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("query 与 DefaultProjectID 皆空时必须返回 400，实际 %d: %s", rec.Code, rec.Body.String())
	}
}
