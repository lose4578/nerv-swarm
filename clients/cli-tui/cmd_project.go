package clitui

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

// runProject 派发 `nervctl project list|create`。
func (a *App) runProject(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "project 缺少子命令", "支持: list | create", "")
	}
	switch args[0] {
	case "list":
		return a.runProjectList(ctx, g, args[1:])
	case "create":
		return a.runProjectCreate(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 project 子命令: %s", args[0]), "支持: list | create", "")
	}
}

// runProjectList 实现 `nervctl project list` -> SwarmService.ListProjects。
func (a *App) runProjectList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("project list")
	bindGlobalFlags(fs, g, true)
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.ListProjects(ctx, connect.NewRequest(&nervv1.ListProjectsRequest{}))
	if err != nil {
		return ErrorFromRPC(err, g.Endpoint)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetProjects()))
	for _, p := range resp.Msg.GetProjects() {
		rows = append(rows, []string{
			p.GetProjectId(),
			p.GetName(),
			p.GetOwnerId(),
			strings.Join(p.GetRepoIds(), ","),
			p.GetForumScopeRef(),
		})
	}
	return WriteTable(a.IO.Out, []string{"PROJECT_ID", "NAME", "OWNER", "REPOS", "FORUM"}, rows)
}

// runProjectCreate 实现 `nervctl project create --name <name> [--path <dir>]` -> SwarmService.CreateProject。
func (a *App) runProjectCreate(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("project create")
	bindGlobalFlags(fs, g, true)
	var name, repoPath string
	fs.StringVar(&name, "name", "", "项目名称（必填）")
	fs.StringVar(&repoPath, "path", "", "关联仓库路径（可选，支持相对路径与 ~ 展开）")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "project create 缺少 --name", "用法: nervctl project create --name <name> [--path <dir>]", "")
	}

	var repoIDs []string
	if rawPath := strings.TrimSpace(repoPath); rawPath != "" {
		resolved, err := normalizeProjectPath(rawPath)
		if err != nil {
			return err
		}
		repoIDs = []string{resolved}
	}

	opKey, err := g.NewOpKey("projects")
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Swarm.CreateProject(ctx, connect.NewRequest(&nervv1.CreateProjectRequest{
		OpKey:   opKey,
		Name:    name,
		RepoIds: repoIDs,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	p := resp.Msg.GetProject()
	return WriteKV(a.IO.Out, [][2]string{
		{"Project ID", p.GetProjectId()},
		{"名称", p.GetName()},
		{"主权者", p.GetOwnerId()},
		{"仓库路径", strings.Join(p.GetRepoIds(), ",")},
		{"项目论坛", p.GetForumScopeRef()},
	})
}

func normalizeProjectPath(raw string) (string, error) {
	if raw == "~" || strings.HasPrefix(raw, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("解析用户主目录失败: %w", err)
		}
		if raw == "~" {
			raw = home
		} else {
			raw = filepath.Join(home, raw[2:])
		}
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("无法解析项目路径 %q: %v", raw, err), "请传入合法目录路径", "")
	}
	return filepath.Clean(abs), nil
}
