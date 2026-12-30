package mcp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/lose4578/nerv-swarm/vnext/mcp"
)

func TestMCPPromptsCoordinatorOnlyAndStartGuide(t *testing.T) {
	env := newTestEnv(t, testEnvOpts{})

	// 1. stdio 默认处于 pre_swarm，暴露 nerv 提示词并可按 goal 渲染完整主控心法
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"prompts/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"prompts/get","params":{"name":"nerv","arguments":{"goal":"并行重构登录模块"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nerv","arguments":{"action":"start","title":"登录重构","work_dir":` + strconv.Quote(env.workDir) + `}}}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := mcp.ServeStdio(context.Background(), strings.NewReader(in), &out, mcp.StdioOptions{Engine: env.eng}); err != nil {
		t.Fatalf("ServeStdio 失败: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) < 4 {
		t.Fatalf("期望至少 4 行响应，实际 %d: %s", len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"prompts"`) {
		t.Fatalf("initialize 应声明 prompts capability: %s", lines[0])
	}
	if !strings.Contains(lines[1], `"name":"nerv"`) {
		t.Fatalf("prompts/list 应包含 nerv: %s", lines[1])
	}
	if !strings.Contains(lines[2], "并行重构登录模块") || !strings.Contains(lines[2], `nerv(action=\"start\"`) {
		t.Fatalf("prompts/get 未渲染目标或启动指令: %s", lines[2])
	}
	if !strings.Contains(out.String(), "nerv-core") {
		t.Fatalf("nerv(start) 回包应内附 nerv-core 心法指南: %s", out.String())
	}

	// 2. HTTP /mcp/worker 必须严格免疫主控提示词（铁尺三）
	h := mcp.NewHTTPHandler(env.eng)
	req := httptest.NewRequest(http.MethodPost, "/mcp/worker", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"prompts/list"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var listResp struct {
		Result struct {
			Prompts []map[string]any `json:"prompts"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("解析 worker prompts/list 失败: %v", err)
	}
	if len(listResp.Result.Prompts) != 0 {
		t.Fatalf("worker 端点不得暴露主控 prompts，实际: %+v", listResp.Result.Prompts)
	}

	reqGet := httptest.NewRequest(http.MethodPost, "/mcp/worker", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"prompts/get","params":{"name":"nerv"}}`))
	recGet := httptest.NewRecorder()
	h.ServeHTTP(recGet, reqGet)
	if !strings.Contains(recGet.Body.String(), `"error"`) {
		t.Fatalf("worker 端点调用 prompts/get 应返回拒绝错误: %s", recGet.Body.String())
	}
}
