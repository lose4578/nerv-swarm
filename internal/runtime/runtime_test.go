package runtime

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

func TestRuntimeFacadeWiringAndBaselineExports(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	rt, err := New(Config{
		NodeID:      "node-local",
		AuthorityID: "hub-local",
		Store:       db,
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	defer rt.Close()

	if err := rt.Start(ctx); err != nil {
		t.Fatalf("rt.Start 失败: %v", err)
	}

	if got := len(rt.MCPPool.ActiveEndpoints()); got != 4 {
		t.Fatalf("Wave 1 默认活跃 MCP 端点数应为 4，实际 %d", got)
	}
	hashes, err := GoldenHashes()
	if err != nil || len(hashes) != 4 {
		t.Fatalf("GoldenHashes 异常: len=%d err=%v", len(hashes), err)
	}
	hdr, err := RenderTurn0Header("coordinator", nervv1.PromptMode_PROMPT_MODE_DEFAULT, "")
	if err != nil || hdr == "" {
		t.Fatalf("RenderTurn0Header 失败: hdr=%q err=%v", hdr, err)
	}
	if ExportSkillMarkdown() == "" || BaselineDigest() == "" {
		t.Fatalf("ExportSkillMarkdown 或 BaselineDigest 为空")
	}
	if ep, sha := rt.MCPPool.EndpointMeta(nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER); ep != mcp.PathGatekeeper || sha != hashes[mcp.PathGatekeeper] {
		t.Fatalf("EndpointMeta 与 Golden 哈希不匹配: ep=%q sha=%q", ep, sha)
	}
}
