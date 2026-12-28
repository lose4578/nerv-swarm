package clitui_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	clitui "github.com/nerv-project/nerv/clients/cli-tui"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/skills"
)

// TestSkillCLISingleSourceAndSubFlags 验证 --skill 切换至 sdk/go/skills 单一真源，
// 并支持 --coordinator 与 --sub <name> 精确输出及参数冲突报错。
func TestSkillCLISingleSourceAndSubFlags(t *testing.T) {
	app := newTestApp(nil, true)

	// 1. 默认 nervctl --skill 逐字节等同 sdk/go/skills.ExportCLISkillMarkdown()
	code, out, errOut := runCLI(app, "--skill")
	if code != clitui.ExitOK {
		t.Fatalf("--skill 失败 code=%d err=%s", code, errOut)
	}
	if out != skills.ExportCLISkillMarkdown() {
		t.Fatalf("--skill 输出与 sdk/go/skills.ExportCLISkillMarkdown() 不一致")
	}

	// 2. nervctl --skill --coordinator 输出 L2 主 Skill
	code, out, errOut = runCLI(app, "--skill", "--coordinator")
	if code != clitui.ExitOK {
		t.Fatalf("--skill --coordinator 失败 code=%d err=%s", code, errOut)
	}
	if strings.TrimRight(out, "\n") != skills.CoordinatorSkillMarkdown() {
		t.Fatalf("--skill --coordinator 输出与 CoordinatorSkillMarkdown() 不一致")
	}

	// 3. nervctl --skill --sub <name> 遍历全部 5 张 L4 子 Skill
	for _, sub := range skills.AllSubSkills() {
		code, out, errOut = runCLI(app, "--skill", "--sub", sub.Name)
		if code != clitui.ExitOK {
			t.Fatalf("--skill --sub %s 失败 code=%d err=%s", sub.Name, code, errOut)
		}
		if strings.TrimRight(out, "\n") != sub.Content {
			t.Fatalf("--skill --sub %s 输出与 SubSkill 内容不一致", sub.Name)
		}

		// JSON 输出模式
		code, outJSON, errOut := runCLI(app, "--json", "--skill", "--sub", sub.Name)
		if code != clitui.ExitOK {
			t.Fatalf("--json --skill --sub %s 失败 code=%d err=%s", sub.Name, code, errOut)
		}
		var meta skills.SubSkillMeta
		if err := json.Unmarshal([]byte(outJSON), &meta); err != nil {
			t.Fatalf("解析 --json --skill --sub %s 失败: %v", sub.Name, err)
		}
		if meta.Name != sub.Name || meta.Content != sub.Content {
			t.Fatalf("JSON 子 Skill 内容不符: got=%+v", meta)
		}
	}

	// 4. 非法参数与互斥组合报错
	code, _, errOut = runCLI(app, "--skill", "--sub", "no-such-skill")
	if code != clitui.ExitInvalidArgument || !strings.Contains(errOut, "nerv-rooms") {
		t.Fatalf("未知 --sub 应返回 ExitInvalidArgument 并提示可选列表，实际 code=%d err=%s", code, errOut)
	}
	code, _, _ = runCLI(app, "--skill", "--coordinator", "--sub", "nerv-rooms")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("--coordinator 与 --sub 同时传应返回 ExitInvalidArgument，实际 code=%d", code)
	}
	code, _, _ = runCLI(app, "--coordinator")
	if code != clitui.ExitInvalidArgument {
		t.Fatalf("未传 --skill 时单传 --coordinator 应返回 ExitInvalidArgument，实际 code=%d", code)
	}
}

type projectRPCStub struct {
	nervv1connect.UnimplementedSwarmServiceHandler
	mu            sync.Mutex
	projects      []*nervv1.Project
	lastCreateReq *nervv1.CreateProjectRequest
}

func (s *projectRPCStub) ListProjects(_ context.Context, _ *connect.Request[nervv1.ListProjectsRequest]) (*connect.Response[nervv1.ListProjectsResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return connect.NewResponse(&nervv1.ListProjectsResponse{
		Projects: s.projects,
	}), nil
}

func (s *projectRPCStub) CreateProject(_ context.Context, req *connect.Request[nervv1.CreateProjectRequest]) (*connect.Response[nervv1.CreateProjectResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastCreateReq = req.Msg
	p := &nervv1.Project{
		ProjectId:     "proj_cli_01",
		Name:          req.Msg.GetName(),
		OwnerId:       "human:tester",
		RepoIds:       req.Msg.GetRepoIds(),
		ForumScopeRef: "forum://local/project.proj_cli_01/1",
	}
	s.projects = append(s.projects, p)
	return connect.NewResponse(&nervv1.CreateProjectResponse{
		Result: &nervv1.OpResult{
			Key:    req.Msg.GetOpKey(),
			Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		},
		Project: p,
	}), nil
}

// TestProjectCreateAndListCLI 验证 nervctl project create / list 表格与 JSON 模式及 --path 归一化。
func TestProjectCreateAndListCLI(t *testing.T) {
	stub := &projectRPCStub{}
	mux := http.NewServeMux()
	p, h := nervv1connect.NewSwarmServiceHandler(stub)
	mux.Handle(p, h)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	app := newTestApp(ts, true)
	repoDir := t.TempDir()

	// 1. project create --name <name> --path <dir>
	code, out, errOut := runCLI(app, "--endpoint", ts.URL, "project", "create", "--name", "nerv-core", "--path", repoDir)
	if code != clitui.ExitOK {
		t.Fatalf("project create 失败 code=%d err=%s", code, errOut)
	}
	if stub.lastCreateReq == nil || stub.lastCreateReq.GetName() != "nerv-core" {
		t.Fatalf("CreateProject 请求不符: %+v", stub.lastCreateReq)
	}
	wantAbs, _ := filepath.Abs(repoDir)
	if len(stub.lastCreateReq.GetRepoIds()) != 1 || stub.lastCreateReq.GetRepoIds()[0] != wantAbs {
		t.Fatalf("--path 映射 RepoIds 不符: got=%v want=[%s]", stub.lastCreateReq.GetRepoIds(), wantAbs)
	}
	if !strings.Contains(out, "proj_cli_01") || !strings.Contains(out, "nerv-core") {
		t.Fatalf("project create 文本输出缺少关键字段:\n%s", out)
	}

	// 2. project list（表格与 JSON）
	code, out, errOut = runCLI(app, "--endpoint", ts.URL, "project", "list")
	if code != clitui.ExitOK {
		t.Fatalf("project list 失败 code=%d err=%s", code, errOut)
	}
	if !strings.Contains(out, "PROJECT_ID") || !strings.Contains(out, "proj_cli_01") || !strings.Contains(out, "nerv-core") {
		t.Fatalf("project list 表格输出异常:\n%s", out)
	}

	code, outJSON, errOut := runCLI(app, "--endpoint", ts.URL, "--json", "project", "list")
	if code != clitui.ExitOK {
		t.Fatalf("project list --json 失败 code=%d err=%s", code, errOut)
	}
	var listResp struct {
		Projects []struct {
			ProjectID string `json:"project_id"`
			Name      string `json:"name"`
		} `json:"projects"`
	}
	if err := json.Unmarshal([]byte(outJSON), &listResp); err != nil {
		t.Fatalf("解析 project list JSON 失败: %v\n%s", err, outJSON)
	}
	if len(listResp.Projects) != 1 || listResp.Projects[0].ProjectID != "proj_cli_01" {
		t.Fatalf("project list JSON 结果不符: %+v", listResp)
	}

	// 3. 缺少 --name 应本地报错，不发 RPC
	stub.lastCreateReq = nil
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "project", "create")
	if code != clitui.ExitInvalidArgument || stub.lastCreateReq != nil {
		t.Fatalf("缺少 --name 应返回 ExitInvalidArgument 且不发 RPC: code=%d err=%s", code, errOut)
	}
}

// TestAgentSpawnDefaultWorkDirAndEmptyHarness 验证 agent spawn 未传 --work-dir 默认取 os.Getwd()、
// 未传 --harness 传空串交由服务端智能择优，显式传参则按值透传。
func TestAgentSpawnDefaultWorkDirAndEmptyHarness(t *testing.T) {
	stub := &daemonOpsStub{}
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()
	app := newTestApp(ts, false)

	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}

	// 1. 省略 --work-dir 与 --harness
	code, _, errOut := runCLI(app, "--endpoint", ts.URL, "agent", "spawn", "--swarm", "sw-default-1")
	if code != clitui.ExitOK {
		t.Fatalf("agent spawn 失败 code=%d err=%s", code, errOut)
	}
	req := stub.lastStartAgentReq
	if req == nil {
		t.Fatal("StartAgent 未收到请求")
	}
	if req.GetWorkDir() != cwd {
		t.Fatalf("未传 --work-dir 时应默认取 os.Getwd()=%q，实际 got=%q", cwd, req.GetWorkDir())
	}
	if req.GetHarness() != "" {
		t.Fatalf("未传 --harness 时应传空串交由服务端择优，实际 got=%q", req.GetHarness())
	}

	// 2. 显式传入 --work-dir "" 尊重显式空值
	stub.lastStartAgentReq = nil
	code, _, errOut = runCLI(app, "--endpoint", ts.URL, "agent", "spawn", "--swarm", "sw-default-1", "--work-dir", "")
	if code != clitui.ExitOK {
		t.Fatalf("agent spawn --work-dir '' 失败 code=%d err=%s", code, errOut)
	}
	if stub.lastStartAgentReq.GetWorkDir() != "" {
		t.Fatalf("显式 --work-dir '' 不应被覆盖为 cwd，实际 got=%q", stub.lastStartAgentReq.GetWorkDir())
	}
}
