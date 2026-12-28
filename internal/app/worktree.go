package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

const (
	// WorkspaceModeInherit 表示沿用调用方或指定目录，不创建独立工作树。
	WorkspaceModeInherit = "inherit"
	// WorkspaceModeWorktree 表示为 Agent 在 Git 仓库上派生独立 worktree。
	WorkspaceModeWorktree = "worktree"
	// WorkspaceModeShare 为兼容 AGY 习惯提供的 worktree 别名。
	WorkspaceModeShare = "share"

	metaKeyWorkspaceMode           = "workspace_mode"
	metaKeyWorkspaceRequested      = "workspace_requested"
	metaKeyWorkspaceFallbackReason = "workspace_fallback_reason"
	metaKeyWorktreePath            = "worktree_path"
	metaKeyWorktreeBranch          = "worktree_branch"
	metaKeyWorktreeManaged         = "worktree_managed"
	metaKeyWorktreeSourceDir       = "worktree_source_dir"
	metaKeyWorktreeCleanup         = "worktree_cleanup"
)

type workspaceModeContextKey struct{}

// WithWorkspaceMode 在调用上下文中显式传递工作区隔离模式（inherit | worktree | share）。
func WithWorkspaceMode(ctx context.Context, mode string) context.Context {
	return context.WithValue(ctx, workspaceModeContextKey{}, strings.TrimSpace(mode))
}

// WorkspaceModeFromContext 从调用上下文提取显式声明的工作区模式。
func WorkspaceModeFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(workspaceModeContextKey{}).(string)
	return strings.TrimSpace(v)
}

// NormalizeWorkspaceMode 将工作区模式归一化（share 映射为 worktree，空值映射为 inherit）。
func NormalizeWorkspaceMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case WorkspaceModeWorktree, WorkspaceModeShare:
		return WorkspaceModeWorktree
	case "", WorkspaceModeInherit:
		return WorkspaceModeInherit
	default:
		return strings.TrimSpace(raw)
	}
}

func isWorktreeModeToken(raw string) bool {
	return NormalizeWorkspaceMode(raw) == WorkspaceModeWorktree
}

func extractWorkspaceMode(ctx context.Context, wb *nervv1.WorkspaceBinding) string {
	if mode := WorkspaceModeFromContext(ctx); mode != "" {
		return NormalizeWorkspaceMode(mode)
	}
	if wb != nil && isWorktreeModeToken(wb.GetWorktreeId()) {
		return WorkspaceModeWorktree
	}
	return WorkspaceModeInherit
}

func runGitCommand(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg == "" {
			errMsg = strings.TrimSpace(stdout.String())
		}
		if errMsg == "" {
			return "", err
		}
		return "", fmt.Errorf("%s: %w", errMsg, err)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func detectGitRepoRoot(ctx context.Context, dir string) (string, error) {
	cleanDir := strings.TrimSpace(dir)
	if cleanDir == "" {
		return "", errors.New("repoDir 不能为空")
	}
	top, err := runGitCommand(ctx, "-C", cleanDir, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", err
	}
	if top == "" {
		return "", fmt.Errorf("无法定位目录 %s 的 Git 仓库根目录", cleanDir)
	}
	return filepath.Clean(top), nil
}

func detectGitHeadCommit(ctx context.Context, dir string) (string, error) {
	return runGitCommand(ctx, "-C", dir, "rev-parse", "--verify", "HEAD")
}

func sanitizeWorktreeSegment(raw, fallback string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	lastDash := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteByte(c)
			lastDash = false
		} else if c == '-' || c == '.' || c == '/' || c == ' ' {
			if b.Len() > 0 && !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return fallback
	}
	return out
}

func resolveWorktreeBaseRoot(dataDir string) (string, error) {
	base := strings.TrimSpace(dataDir)
	if base == "" {
		base = defaultDataDir(RoleStandalone)
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("解析 worktree 根目录失败: %w", err)
	}
	return filepath.Join(absBase, "worktrees"), nil
}

// PrepareAgentWorktree 在默认数据目录下为 Agent 创建独立 Git worktree（使用 nerv/<swarm>/<agent>-<shortid> 分支）。
func PrepareAgentWorktree(ctx context.Context, repoDir, swarmID, agentName string) (worktreePath string, branchName string, err error) {
	return PrepareAgentWorktreeInDir(ctx, "", repoDir, swarmID, agentName)
}

// PrepareAgentWorktreeInDir 在指定 dataDir 下为 Agent 创建独立 Git worktree：
// 路径为 <dataDir>/worktrees/<swarm_id>/<agent_name>-<shortid>，分支为 nerv/<swarm_id>/<agent_name>-<shortid>。
// 若 repoDir 非 Git 仓库或创建失败则直接返回清晰错误，由调用方按策略快速降级回 inherit。
func PrepareAgentWorktreeInDir(ctx context.Context, dataDir, repoDir, swarmID, agentName string) (worktreePath string, branchName string, err error) {
	repoRoot, err := detectGitRepoRoot(ctx, repoDir)
	if err != nil {
		return "", "", fmt.Errorf("目录 %s 非有效 Git 仓库: %w", repoDir, err)
	}
	baseRoot, err := resolveWorktreeBaseRoot(dataDir)
	if err != nil {
		return "", "", err
	}

	swarmSeg := sanitizeWorktreeSegment(swarmID, "swarm")
	agentSeg := sanitizeWorktreeSegment(agentName, "agent")
	shortID := uuid.NewString()[:8]

	worktreePath = filepath.Join(baseRoot, swarmSeg, fmt.Sprintf("%s-%s", agentSeg, shortID))
	branchName = fmt.Sprintf("nerv/%s/%s-%s", swarmSeg, agentSeg, shortID)

	if err := os.MkdirAll(filepath.Dir(worktreePath), 0o700); err != nil {
		return "", "", fmt.Errorf("创建 worktree 父目录失败 %s: %w", filepath.Dir(worktreePath), err)
	}
	if _, err := runGitCommand(ctx, "-C", repoRoot, "worktree", "add", "-b", branchName, worktreePath, "HEAD"); err != nil {
		return "", "", fmt.Errorf("创建 Git worktree 失败 (repo=%s, branch=%s): %w", repoRoot, branchName, err)
	}
	return worktreePath, branchName, nil
}

// IsAgentWorktreeClean 检测指定 worktree 是否无任何未提交或未追踪改动。
func IsAgentWorktreeClean(ctx context.Context, worktreePath string) (bool, error) {
	cleanPath := strings.TrimSpace(worktreePath)
	if cleanPath == "" {
		return false, errors.New("worktreePath 不能为空")
	}
	out, err := runGitCommand(ctx, "-C", cleanPath, "status", "--porcelain")
	if err != nil {
		return false, fmt.Errorf("检查 worktree 干净状态失败 %s: %w", cleanPath, err)
	}
	return out == "", nil
}

// RemoveAgentWorktree 移除由 PrepareAgentWorktree 创建的托管 Git worktree；
// 严禁误删主仓库目录，若存在未提交改动则由 git worktree remove 自然报错拒绝；
// 对无未合并提交的 nerv/* 临时分支顺手通过 git branch -d 安全回收。
func RemoveAgentWorktree(ctx context.Context, worktreePath string) error {
	cleanPath := strings.TrimSpace(worktreePath)
	if cleanPath == "" {
		return errors.New("worktreePath 不能为空")
	}
	absPath, err := filepath.Abs(cleanPath)
	if err != nil {
		return fmt.Errorf("解析 worktree 路径失败 %s: %w", cleanPath, err)
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("访问 worktree 目录失败 %s: %w", absPath, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("worktree 路径不是目录: %s", absPath)
	}

	topLevel, err := detectGitRepoRoot(ctx, absPath)
	if err != nil {
		return fmt.Errorf("路径 %s 不是有效 Git worktree: %w", absPath, err)
	}
	// 联接 worktree 的 .git 必为文件；若为目录说明命中主仓库，硬拒以防误删。
	dotGitInfo, err := os.Stat(filepath.Join(topLevel, ".git"))
	if err != nil || dotGitInfo.IsDir() {
		return fmt.Errorf("拒绝移除非托管联接 worktree（%s 为主仓库根目录）", topLevel)
	}

	commonDir, err := runGitCommand(ctx, "-C", topLevel, "rev-parse", "--git-common-dir")
	if err != nil {
		return fmt.Errorf("定位 worktree 主仓库 git-common-dir 失败: %w", err)
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Clean(filepath.Join(topLevel, commonDir))
	}
	branchName, _ := runGitCommand(ctx, "-C", topLevel, "rev-parse", "--abbrev-ref", "HEAD")

	if _, err := runGitCommand(ctx, "--git-dir", commonDir, "worktree", "remove", topLevel); err != nil {
		return fmt.Errorf("移除 Git worktree 失败 %s: %w", topLevel, err)
	}
	// 仅使用 -d 安全清理已合并/无新增提交的 nerv/* 分支，绝不丢失未合并提交。
	if strings.HasPrefix(branchName, "nerv/") {
		_, _ = runGitCommand(ctx, "--git-dir", commonDir, "branch", "-d", branchName)
	}
	return nil
}

func ensureAgentDisplayTokens(ag *nervv1.Agent) map[string]string {
	if ag == nil {
		return nil
	}
	if ag.DisplayMeta == nil {
		ag.DisplayMeta = &nervv1.AgentDisplayMeta{}
	}
	if ag.DisplayMeta.Tokens == nil {
		ag.DisplayMeta.Tokens = make(map[string]string)
	}
	return ag.DisplayMeta.Tokens
}

// resolveAgentExecutionWorkDir 解析目标执行节点上的工作目录：
// 当请求 workspace=worktree/share 时尝试创建独立 worktree；若非 Git 仓库或创建失败则立即降级回 inherit 并记录降级原因。
func resolveAgentExecutionWorkDir(
	ctx context.Context,
	dataDir string,
	ag *nervv1.Agent,
	rawWorkDir string,
	workspaceMode string,
) (effectiveWorkDir string, createdWorktreePath string, err error) {
	baseDir, err := resolveLocalWorkDir(rawWorkDir, dataDir, ag.GetSwarmId())
	if err != nil {
		return "", "", err
	}
	if NormalizeWorkspaceMode(workspaceMode) != WorkspaceModeWorktree {
		return baseDir, "", nil
	}

	wtPath, branch, wtErr := PrepareAgentWorktreeInDir(ctx, dataDir, baseDir, ag.GetSwarmId(), ag.GetName())
	if wtErr != nil {
		// 遵循 AGY coordination 策略：失败立即降级回 inherit，绝不死循环重试，并在元数据显式注明原因。
		tokens := ensureAgentDisplayTokens(ag)
		if tokens != nil {
			tokens[metaKeyWorkspaceMode] = WorkspaceModeInherit
			tokens[metaKeyWorkspaceRequested] = WorkspaceModeWorktree
			tokens[metaKeyWorkspaceFallbackReason] = wtErr.Error()
		}
		if ag != nil && ag.WorkspaceBinding != nil && isWorktreeModeToken(ag.WorkspaceBinding.GetWorktreeId()) {
			ag.WorkspaceBinding.WorktreeId = ""
			if ag.WorkspaceBinding.GetRepoId() == "" && ag.WorkspaceBinding.GetBaseCommit() == "" && ag.WorkspaceBinding.GetTreeDigest() == "" {
				ag.WorkspaceBinding = nil
			}
		}
		return baseDir, "", nil
	}

	if ag != nil {
		repoRoot, _ := detectGitRepoRoot(ctx, baseDir)
		headCommit, _ := detectGitHeadCommit(ctx, wtPath)
		if ag.WorkspaceBinding == nil {
			ag.WorkspaceBinding = &nervv1.WorkspaceBinding{}
		}
		if strings.TrimSpace(ag.WorkspaceBinding.GetRepoId()) == "" && repoRoot != "" {
			ag.WorkspaceBinding.RepoId = repoRoot
		}
		ag.WorkspaceBinding.WorktreeId = branch
		if headCommit != "" {
			ag.WorkspaceBinding.BaseCommit = headCommit
		}
		tokens := ensureAgentDisplayTokens(ag)
		tokens[metaKeyWorkspaceMode] = WorkspaceModeWorktree
		tokens[metaKeyWorktreePath] = wtPath
		tokens[metaKeyWorktreeBranch] = branch
		tokens[metaKeyWorktreeManaged] = "true"
		tokens[metaKeyWorktreeSourceDir] = baseDir
	}
	return wtPath, wtPath, nil
}

// CleanupManagedAgentWorktree 在 Agent 终结（KILL/RETIRE）时清理其干净的托管 worktree；
// 若存在未提交改动则保留现场并在 DisplayMeta.Tokens 中注明 retained_dirty，避免丢失工作成果。
func CleanupManagedAgentWorktree(ctx context.Context, ag *nervv1.Agent) (cleaned bool, status string, err error) {
	if ag == nil {
		return false, "", nil
	}
	tokens := ag.GetDisplayMeta().GetTokens()
	if len(tokens) == 0 || tokens[metaKeyWorktreeManaged] != "true" {
		return false, "", nil
	}
	wtPath := strings.TrimSpace(tokens[metaKeyWorktreePath])
	if wtPath == "" {
		return false, "", nil
	}
	if _, statErr := os.Stat(wtPath); os.IsNotExist(statErr) {
		ensureAgentDisplayTokens(ag)[metaKeyWorktreeCleanup] = "already_removed"
		return false, "already_removed", nil
	}
	clean, cErr := IsAgentWorktreeClean(ctx, wtPath)
	if cErr != nil {
		ensureAgentDisplayTokens(ag)[metaKeyWorktreeCleanup] = "check_failed"
		return false, "check_failed", cErr
	}
	if !clean {
		ensureAgentDisplayTokens(ag)[metaKeyWorktreeCleanup] = "retained_dirty"
		return false, "retained_dirty", nil
	}
	if rErr := RemoveAgentWorktree(ctx, wtPath); rErr != nil {
		ensureAgentDisplayTokens(ag)[metaKeyWorktreeCleanup] = "remove_failed"
		return false, "remove_failed", rErr
	}
	ensureAgentDisplayTokens(ag)[metaKeyWorktreeCleanup] = "removed"
	return true, "removed", nil
}
