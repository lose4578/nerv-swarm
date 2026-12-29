// Package worktree 提供纯 Go 标准库实现的 Git Worktree 隔离管理器。
// 负责为并发 Agent 派生独立分支与工作树、采集差异统计、在 Fresh Arbiter 换血前
// 快照保存脏工作树半成品、从指定提交开启新分支以及安全回收工作树。
package worktree

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	// BranchPrefix 是 NERV vNext 托管隔离分支的统一前缀。
	BranchPrefix = "nerv-next/"

	defaultWorktreesRelDir = ".nerv-next/worktrees"
	defaultExcludePattern  = "/.nerv-next/"
	baseCommitMetaFile     = "nerv-base-commit"
	binaryProbeBytes       = 8000
)

var (
	// ErrNotGitRepo 表示目标目录不是有效的 Git 仓库，供上层优雅退回 inherit 模式。
	ErrNotGitRepo = errors.New("目标目录不是有效的 Git 仓库")

	// ErrDirtyWorktree 表示工作树存在未提交或未追踪改动，默认保留现场不予清理。
	ErrDirtyWorktree = errors.New("worktree 存在未提交改动，已保留现场")
)

// Info 描述一个由 Manager 创建的隔离 Git worktree。
type Info struct {
	RepoRoot    string // 主仓库根目录绝对路径
	WorktreeDir string // 独立 worktree 目录绝对路径
	Branch      string // 隔离分支名：nerv-next/<swarm>/<agent>-<shortid>
	BaseCommit  string // 创建时基于的完整 commit SHA
}

// DiffSummary 描述工作树相对于 HEAD 的差异统计，供 ContextFootprint 与 Fresh Arbiter 消费。
type DiffSummary struct {
	ChangedFiles []string // 发生新增、修改、删除或重命名的相对文件路径（去重排序）
	Untracked    []string // 未追踪的相对文件路径（排序；同时已包含在 ChangedFiles 中）
	Insertions   int      // 新增行数统计（含已追踪修改与未追踪文本文件，二进制按 0 计）
	Deletions    int      // 删除行数统计
	Dirty        bool     // 是否存在任何未提交或未追踪改动
}

// SnapshotResult 描述 Fresh Arbiter 换血前对脏工作树执行快照保护的结果。
type SnapshotResult struct {
	Committed bool        // 是否创建了新的快照提交（工作树干净时为 false）
	CommitSHA string      // 快照后的 HEAD commit SHA（干净时为当前 HEAD）
	ParentSHA string      // 快照前的原 HEAD commit SHA
	Diff      string      // 本次快照提交相对于 ParentSHA 的完整 git diff 内容
	Summary   DiffSummary // 快照前的差异统计
}

// Manager 管理 NERV vNext 隔离 Git worktree 的全生命周期。
// 零值即可用：BaseDir 为空时默认将工作树放在 <repoRoot>/.nerv-next/worktrees/ 下。
type Manager struct {
	// BaseDir 为可选的 worktree 根存放目录；为空时默认使用 <repoRoot>/.nerv-next/worktrees。
	BaseDir string

	// mu 串行化同一仓库 .git/worktrees 与 .git/info/exclude 的写操作，
	// 规避并发 git worktree add/remove 互相扫描到半成品 worktree 元数据目录导致的 Git 竞态失败。
	mu sync.Mutex
}

// NewManager 创建一个可指定 worktree 根存放目录的 Manager（baseDir 为空则使用默认路径）。
func NewManager(baseDir string) *Manager {
	return &Manager{BaseDir: strings.TrimSpace(baseDir)}
}

// IsGitRepo 判断给定目录是否位于有效的 Git 工作树内。
func IsGitRepo(dir string) bool {
	_, err := detectGitRepoRoot(context.Background(), dir)
	return err == nil
}

// IsGitRepo 判断给定目录是否位于有效的 Git 工作树内。
func (m *Manager) IsGitRepo(dir string) bool {
	return IsGitRepo(dir)
}

// Create 基于目标 Git 仓库的当前 HEAD 创建隔离分支与独立 worktree。
// 若目标目录不是 Git 仓库，返回包装了 ErrNotGitRepo 的错误供上层优雅退回 inherit。
func (m *Manager) Create(ctx context.Context, repoDir, swarmID, agentName string) (Info, error) {
	return m.BranchFrom(ctx, repoDir, "HEAD", swarmID, agentName)
}

// BranchFrom 从指定提交引用（如 HEAD、snapshot SHA 或 base_commit）创建全新隔离 worktree 分支。
// 分支命名为 nerv-next/<swarm>/<agent>-<shortid>。
func (m *Manager) BranchFrom(ctx context.Context, repoDir, baseRef, swarmID, agentName string) (Info, error) {
	ref := strings.TrimSpace(baseRef)
	if ref == "" {
		return Info{}, errors.New("baseRef 不能为空")
	}

	repoRoot, err := detectGitRepoRoot(ctx, repoDir)
	if err != nil {
		return Info{}, err
	}

	baseCommit, err := resolveCommit(ctx, repoRoot, ref)
	if err != nil {
		return Info{}, fmt.Errorf("解析基线提交 %q 失败: %w", ref, err)
	}

	baseRoot, usingDefaultDir, err := m.resolveBaseRoot(repoRoot)
	if err != nil {
		return Info{}, err
	}

	swarmSeg := sanitizeSegment(swarmID, "swarm")
	agentSeg := sanitizeSegment(agentName, "agent")
	shortID, err := randomShortID()
	if err != nil {
		return Info{}, fmt.Errorf("生成 worktree 短标识失败: %w", err)
	}

	branch := fmt.Sprintf("%s%s/%s-%s", BranchPrefix, swarmSeg, agentSeg, shortID)
	worktreeDir := filepath.Join(baseRoot, swarmSeg, fmt.Sprintf("%s-%s", agentSeg, shortID))

	m.mu.Lock()
	defer m.mu.Unlock()

	if usingDefaultDir {
		if err := m.ensureLocalExcludeLocked(ctx, repoRoot); err != nil {
			return Info{}, err
		}
	}
	if err := os.MkdirAll(filepath.Dir(worktreeDir), 0o755); err != nil {
		return Info{}, fmt.Errorf("创建 worktree 父目录失败 %s: %w", filepath.Dir(worktreeDir), err)
	}
	if _, err := runGitRaw(ctx, "-C", repoRoot, "worktree", "add", "-b", branch, worktreeDir, baseCommit); err != nil {
		return Info{}, fmt.Errorf("创建隔离 Git worktree 失败 (repo=%s, branch=%s, base=%s): %w", repoRoot, branch, baseCommit, err)
	}
	// 在联接工作树私有 gitdir 中记录基线提交，重启后仍可准确统计分支相对基线的已提交改动。
	if gitDir, gdErr := resolveGitDir(ctx, worktreeDir); gdErr == nil && gitDir != "" {
		_ = os.WriteFile(filepath.Join(gitDir, baseCommitMetaFile), []byte(baseCommit+"\n"), 0o644)
	}

	return Info{
		RepoRoot:    repoRoot,
		WorktreeDir: worktreeDir,
		Branch:      branch,
		BaseCommit:  baseCommit,
	}, nil
}

// DiffStat 统计工作树相对基线提交（联接 worktree 自动读取记录的 base_commit 或 merge-base，主仓库默认 HEAD）
// 的已提交改动与工作树未提交/未追踪脏改动；Dirty 始终仅反映是否存在未提交脏改动。
func (m *Manager) DiffStat(ctx context.Context, worktreeDir string) (DiffSummary, error) {
	return m.DiffStatAgainstBase(ctx, worktreeDir, "")
}

// DiffStatAgainstBase 统计工作树相对指定 baseCommit 的分支已提交改动与当前工作树未提交/未追踪改动；
// 当 baseCommit 为空时，联接 worktree 自动读取创建基线或 merge-base，主仓库回退为 HEAD。
// Dirty 字段严格诚实表示工作树是否存在未提交或未追踪脏改动。
func (m *Manager) DiffStatAgainstBase(ctx context.Context, worktreeDir, baseCommit string) (DiffSummary, error) {
	wtRoot, err := detectGitRepoRoot(ctx, worktreeDir)
	if err != nil {
		return DiffSummary{}, err
	}

	statusRaw, err := runGitRaw(ctx, "-C", wtRoot, "status", "--porcelain=v1", "-uall", "-z")
	if err != nil {
		return DiffSummary{}, fmt.Errorf("获取 worktree 状态失败 %s: %w", wtRoot, err)
	}

	dirtyChangedSet, untrackedSet := parseStatusPorcelainZ(statusRaw)
	dirty := len(dirtyChangedSet) > 0

	headSHA, headErr := resolveCommit(ctx, wtRoot, "HEAD")
	baseRef := "HEAD"
	if rawBase := strings.TrimSpace(baseCommit); rawBase != "" {
		resolved, rErr := resolveCommit(ctx, wtRoot, rawBase)
		if rErr != nil {
			return DiffSummary{}, fmt.Errorf("解析基线提交 %q 失败: %w", rawBase, rErr)
		}
		baseRef = resolved
	} else if detected := detectWorktreeBaseCommit(ctx, wtRoot); detected != "" {
		baseRef = detected
	}

	if !dirty && (baseRef == "HEAD" || (headErr == nil && baseRef == headSHA)) {
		return DiffSummary{}, nil
	}

	numstatRaw, err := runGitRaw(ctx, "-C", wtRoot, "diff", "--numstat", "-z", baseRef)
	if err != nil {
		return DiffSummary{}, fmt.Errorf("获取 worktree diff 行数统计失败 %s (base=%s): %w", wtRoot, baseRef, err)
	}
	diffFiles, insertions, deletions := parseDiffNumstatWithFilesZ(numstatRaw)

	changedSet := make(map[string]struct{}, len(diffFiles)+len(dirtyChangedSet))
	for _, p := range diffFiles {
		changedSet[p] = struct{}{}
	}
	for p := range dirtyChangedSet {
		changedSet[p] = struct{}{}
	}
	if len(changedSet) == 0 && !dirty {
		return DiffSummary{}, nil
	}

	untracked := make([]string, 0, len(untrackedSet))
	for p := range untrackedSet {
		untracked = append(untracked, p)
		lines, lineErr := countUntrackedFileLines(filepath.Join(wtRoot, filepath.FromSlash(p)))
		if lineErr != nil {
			return DiffSummary{}, fmt.Errorf("统计未追踪文件行数失败 %s: %w", p, lineErr)
		}
		insertions += lines
	}
	slices.Sort(untracked)

	changed := make([]string, 0, len(changedSet))
	for p := range changedSet {
		changed = append(changed, p)
	}
	slices.Sort(changed)

	return DiffSummary{
		ChangedFiles: changed,
		Untracked:    untracked,
		Insertions:   insertions,
		Deletions:    deletions,
		Dirty:        dirty,
	}, nil
}

// SnapshotDirty 在 Fresh Arbiter 换血前保护现场：
// 若工作树存在任何未提交或未追踪改动，则执行 git add -A && git commit -m "nerv: arbiter-snapshot (<agentName>)"，
// 返回新 commit SHA 与完整 git diff 内容；若工作树干净则不新建提交，直接返回当前 HEAD。
func (m *Manager) SnapshotDirty(ctx context.Context, worktreeDir, agentName string) (SnapshotResult, error) {
	wtRoot, err := detectGitRepoRoot(ctx, worktreeDir)
	if err != nil {
		return SnapshotResult{}, err
	}

	parentSHA, err := resolveCommit(ctx, wtRoot, "HEAD")
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("获取快照前 HEAD 失败 %s: %w", wtRoot, err)
	}

	summary, err := m.DiffStatAgainstBase(ctx, wtRoot, "HEAD")
	if err != nil {
		return SnapshotResult{}, err
	}
	if !summary.Dirty {
		return SnapshotResult{
			Committed: false,
			CommitSHA: parentSHA,
			ParentSHA: parentSHA,
			Summary:   summary,
		}, nil
	}

	if _, err := runGitRaw(ctx, "-C", wtRoot, "add", "-A"); err != nil {
		return SnapshotResult{}, fmt.Errorf("暂存脏工作树改动失败 %s: %w", wtRoot, err)
	}

	label := strings.TrimSpace(agentName)
	if label == "" {
		label = "unknown"
	}

	commitArgs := []string{"-C", wtRoot, "-c", "commit.gpgsign=false"}
	if !hasGitConfig(ctx, wtRoot, "user.name") {
		commitArgs = append(commitArgs, "-c", "user.name=nerv-arbiter")
	}
	if !hasGitConfig(ctx, wtRoot, "user.email") {
		commitArgs = append(commitArgs, "-c", "user.email=arbiter@nerv.local")
	}
	commitArgs = append(commitArgs, "commit", "--no-verify", "-m", fmt.Sprintf("nerv: arbiter-snapshot (%s)", label))

	if _, err := runGitRaw(ctx, commitArgs...); err != nil {
		return SnapshotResult{}, fmt.Errorf("提交脏工作树快照失败 %s: %w", wtRoot, err)
	}

	commitSHA, err := resolveCommit(ctx, wtRoot, "HEAD")
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("读取快照 commit SHA 失败 %s: %w", wtRoot, err)
	}

	diffRaw, err := runGitRaw(ctx, "-C", wtRoot, "diff", parentSHA, commitSHA)
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("生成快照 diff 失败 (%s..%s): %w", parentSHA, commitSHA, err)
	}

	return SnapshotResult{
		Committed: true,
		CommitSHA: commitSHA,
		ParentSHA: parentSHA,
		Diff:      string(diffRaw),
		Summary:   summary,
	}, nil
}

// Cleanup 清理指定的托管隔离 worktree。
// 默认（force=false）仅清理干净工作树：若检测到未提交/未追踪改动则保留现场并返回 ErrDirtyWorktree；
// 当 force=true 时强制移除工作树并强删对应的 nerv-next/* 托管分支；
// 任何情况下均严禁误删主仓库根目录。
func (m *Manager) Cleanup(ctx context.Context, repoDir, worktreeDir, branch string, force bool) error {
	cleanWT := strings.TrimSpace(worktreeDir)
	if cleanWT == "" {
		return errors.New("worktreeDir 不能为空")
	}
	absWT, err := filepath.Abs(cleanWT)
	if err != nil {
		return fmt.Errorf("解析 worktree 路径失败 %s: %w", cleanWT, err)
	}
	wtInfo, err := os.Stat(absWT)
	if err != nil {
		return fmt.Errorf("访问 worktree 目录失败 %s: %w", absWT, err)
	}
	if !wtInfo.IsDir() {
		return fmt.Errorf("worktree 路径不是目录: %s", absWT)
	}

	wtRoot, err := detectGitRepoRoot(ctx, absWT)
	if err != nil {
		return fmt.Errorf("路径 %s 不是有效 Git worktree: %w", absWT, err)
	}
	if !samePath(wtRoot, absWT) {
		return fmt.Errorf("拒绝清理非 worktree 根目录路径 %s（根目录为 %s）", absWT, wtRoot)
	}

	// 联接 worktree 的 .git 必为文件；若为目录说明命中主仓库，硬拒以防误删。
	dotGit, err := os.Stat(filepath.Join(absWT, ".git"))
	if err != nil || dotGit.IsDir() {
		return fmt.Errorf("拒绝清理主仓库根目录（%s 不是联接 worktree）", absWT)
	}

	if cleanRepo := strings.TrimSpace(repoDir); cleanRepo != "" {
		repoRoot, repoErr := detectGitRepoRoot(ctx, cleanRepo)
		if repoErr != nil {
			return repoErr
		}
		if samePath(repoRoot, absWT) {
			return fmt.Errorf("拒绝清理主仓库根目录: %s", absWT)
		}
	}

	if !force {
		statusRaw, statusErr := runGitRaw(ctx, "-C", absWT, "status", "--porcelain=v1", "-uall", "-z")
		if statusErr != nil {
			return fmt.Errorf("检查 worktree 干净状态失败 %s: %w", absWT, statusErr)
		}
		if len(statusRaw) > 0 {
			return fmt.Errorf("%w: %s", ErrDirtyWorktree, absWT)
		}
	}

	commonDir, err := resolveGitCommonDir(ctx, absWT)
	if err != nil {
		return fmt.Errorf("定位主仓库 git-common-dir 失败 %s: %w", absWT, err)
	}

	targetBranch := strings.TrimSpace(branch)
	if targetBranch == "" {
		if detected, bErr := runGitLine(ctx, "-C", absWT, "rev-parse", "--abbrev-ref", "HEAD"); bErr == nil && detected != "HEAD" {
			targetBranch = detected
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	removeArgs := []string{"--git-dir", commonDir, "worktree", "remove"}
	if force {
		removeArgs = append(removeArgs, "--force")
	}
	removeArgs = append(removeArgs, absWT)
	if _, err := runGitRaw(ctx, removeArgs...); err != nil {
		return fmt.Errorf("移除 Git worktree 失败 %s: %w", absWT, err)
	}

	if strings.HasPrefix(targetBranch, BranchPrefix) && branchExists(ctx, commonDir, targetBranch) {
		if force {
			if _, err := runGitRaw(ctx, "--git-dir", commonDir, "branch", "-D", targetBranch); err != nil {
				return fmt.Errorf("强制删除托管分支 %s 失败: %w", targetBranch, err)
			}
		} else {
			// 非 force 模式仅用 -d 安全回收已合并/无新增提交的分支，保留含未合并提交的分支。
			_, _ = runGitRaw(ctx, "--git-dir", commonDir, "branch", "-d", targetBranch)
		}
	}

	return nil
}

func (m *Manager) resolveBaseRoot(repoRoot string) (baseRoot string, usingDefault bool, err error) {
	if m != nil && strings.TrimSpace(m.BaseDir) != "" {
		absBase, absErr := filepath.Abs(strings.TrimSpace(m.BaseDir))
		if absErr != nil {
			return "", false, fmt.Errorf("解析自定义 BaseDir 失败 %s: %w", m.BaseDir, absErr)
		}
		return absBase, false, nil
	}
	return filepath.Join(repoRoot, filepath.FromSlash(defaultWorktreesRelDir)), true, nil
}

// ensureLocalExcludeLocked 在持有 m.mu 且使用默认 <repo>/.nerv-next/worktrees 目录时，
// 幂等写入 .git/info/exclude，避免托管目录污染主仓库工作树状态。
func (m *Manager) ensureLocalExcludeLocked(ctx context.Context, repoRoot string) error {
	commonDir, err := resolveGitCommonDir(ctx, repoRoot)
	if err != nil {
		return fmt.Errorf("定位仓库 git-common-dir 失败 %s: %w", repoRoot, err)
	}
	excludePath := filepath.Join(commonDir, "info", "exclude")

	existing, err := os.ReadFile(excludePath)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("读取 %s 失败: %w", excludePath, err)
	}
	for _, line := range strings.Split(string(existing), "\n") {
		if strings.TrimSpace(line) == defaultExcludePattern {
			return nil
		}
	}

	if err := os.MkdirAll(filepath.Dir(excludePath), 0o755); err != nil {
		return fmt.Errorf("创建 git info 目录失败 %s: %w", filepath.Dir(excludePath), err)
	}
	f, err := os.OpenFile(excludePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("打开 %s 失败: %w", excludePath, err)
	}
	defer f.Close()

	prefix := ""
	if len(existing) > 0 && existing[len(existing)-1] != '\n' {
		prefix = "\n"
	}
	if _, err := io.WriteString(f, prefix+defaultExcludePattern+"\n"); err != nil {
		return fmt.Errorf("写入 %s 失败: %w", excludePath, err)
	}
	return nil
}

func runGitRaw(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		if msg == "" {
			return nil, err
		}
		return nil, fmt.Errorf("%s: %w", msg, err)
	}
	return stdout.Bytes(), nil
}

func runGitLine(ctx context.Context, args ...string) (string, error) {
	raw, err := runGitRaw(ctx, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func detectGitRepoRoot(ctx context.Context, dir string) (string, error) {
	cleanDir := strings.TrimSpace(dir)
	if cleanDir == "" {
		return "", fmt.Errorf("%w: 目录为空", ErrNotGitRepo)
	}
	info, err := os.Stat(cleanDir)
	if err != nil {
		return "", fmt.Errorf("%w: 无法访问目录 %s (%v)", ErrNotGitRepo, cleanDir, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: 路径 %s 不是目录", ErrNotGitRepo, cleanDir)
	}

	top, err := runGitLine(ctx, "-C", cleanDir, "rev-parse", "--show-toplevel")
	if err != nil || top == "" {
		return "", fmt.Errorf("%w: %s", ErrNotGitRepo, cleanDir)
	}
	absTop, err := filepath.Abs(top)
	if err != nil {
		return "", fmt.Errorf("解析 Git 根目录绝对路径失败 %s: %w", top, err)
	}
	return filepath.Clean(absTop), nil
}

func resolveGitCommonDir(ctx context.Context, dir string) (string, error) {
	commonDir, err := runGitLine(ctx, "-C", dir, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(dir, commonDir)
	}
	return filepath.Clean(commonDir), nil
}

func resolveGitDir(ctx context.Context, dir string) (string, error) {
	gitDir, err := runGitLine(ctx, "-C", dir, "rev-parse", "--git-dir")
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(gitDir) {
		gitDir = filepath.Join(dir, gitDir)
	}
	return filepath.Clean(gitDir), nil
}

func isLinkedWorktreeDir(dir string) bool {
	info, err := os.Stat(filepath.Join(dir, ".git"))
	return err == nil && !info.IsDir()
}

// detectWorktreeBaseCommit 仅对联接 worktree 解析分支创建基线：
// 优先读取私有 gitdir 中记录的 nerv-base-commit，不存在时回退计算与主仓 HEAD 的 merge-base。
func detectWorktreeBaseCommit(ctx context.Context, wtRoot string) string {
	if !isLinkedWorktreeDir(wtRoot) {
		return ""
	}
	if gitDir, err := resolveGitDir(ctx, wtRoot); err == nil && gitDir != "" {
		if raw, rErr := os.ReadFile(filepath.Join(gitDir, baseCommitMetaFile)); rErr == nil {
			if candidate := strings.TrimSpace(string(raw)); candidate != "" {
				if sha, vErr := resolveCommit(ctx, wtRoot, candidate); vErr == nil && sha != "" {
					return sha
				}
			}
		}
	}
	commonDir, err := resolveGitCommonDir(ctx, wtRoot)
	if err != nil || commonDir == "" {
		return ""
	}
	mainHead, err := runGitLine(ctx, "--git-dir", commonDir, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil || mainHead == "" {
		return ""
	}
	mb, err := runGitLine(ctx, "-C", wtRoot, "merge-base", "HEAD", mainHead)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(mb)
}

func resolveCommit(ctx context.Context, dir, ref string) (string, error) {
	return runGitLine(ctx, "-C", dir, "rev-parse", "--verify", ref+"^{commit}")
}

func samePath(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if ca == cb {
		return true
	}
	ra, errA := filepath.EvalSymlinks(ca)
	rb, errB := filepath.EvalSymlinks(cb)
	return errA == nil && errB == nil && ra == rb
}

func hasGitConfig(ctx context.Context, dir, key string) bool {
	val, err := runGitLine(ctx, "-C", dir, "config", "--get", key)
	return err == nil && val != ""
}

func branchExists(ctx context.Context, gitDir, branch string) bool {
	_, err := runGitRaw(ctx, "--git-dir", gitDir, "show-ref", "--verify", "--quiet", "refs/heads/"+branch)
	return err == nil
}

func sanitizeSegment(raw, fallback string) string {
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

func randomShortID() (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func parseStatusPorcelainZ(raw []byte) (changed map[string]struct{}, untracked map[string]struct{}) {
	changed = make(map[string]struct{})
	untracked = make(map[string]struct{})
	if len(raw) == 0 {
		return changed, untracked
	}

	entries := bytes.Split(raw, []byte{0})
	for i := 0; i < len(entries); i++ {
		entry := entries[i]
		if len(entry) < 4 {
			continue
		}
		x, y := entry[0], entry[1]
		path := string(entry[3:])
		changed[path] = struct{}{}
		if x == '?' && y == '?' {
			untracked[path] = struct{}{}
		}
		// 重命名或复制在 -z 模式下紧跟第二项原路径，需跳过以免误解析。
		if x == 'R' || x == 'C' || y == 'R' || y == 'C' {
			i++
		}
	}
	return changed, untracked
}

func parseDiffNumstatWithFilesZ(raw []byte) (files []string, insertions, deletions int) {
	if len(raw) == 0 {
		return nil, 0, 0
	}

	parts := bytes.Split(raw, []byte{0})
	for i := 0; i < len(parts); i++ {
		rec := string(parts[i])
		if rec == "" {
			continue
		}
		fields := strings.SplitN(rec, "\t", 3)
		if len(fields) != 3 {
			continue
		}
		if fields[0] != "-" {
			if n, err := strconv.Atoi(fields[0]); err == nil {
				insertions += n
			}
		}
		if fields[1] != "-" {
			if n, err := strconv.Atoi(fields[1]); err == nil {
				deletions += n
			}
		}
		// 重命名/复制格式为 "<ins>\t<del>\t\0<old>\0<new>\0"。
		if fields[2] == "" {
			if i+2 < len(parts) {
				if newPath := string(parts[i+2]); newPath != "" {
					files = append(files, newPath)
				}
			}
			i += 2
		} else {
			files = append(files, fields[2])
		}
	}
	return files, insertions, deletions
}

func countUntrackedFileLines(fullPath string) (int, error) {
	info, err := os.Lstat(fullPath)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return 0, nil
	}

	f, err := os.Open(fullPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	buf := make([]byte, 32*1024)
	probed := 0
	lines := 0
	var lastByte byte
	hasData := false

	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if probed < binaryProbeBytes {
				checkLen := min(n, binaryProbeBytes-probed)
				if bytes.IndexByte(chunk[:checkLen], 0) >= 0 {
					return 0, nil
				}
				probed += checkLen
			}
			lines += bytes.Count(chunk, []byte{'\n'})
			lastByte = chunk[n-1]
			hasData = true
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	if hasData && lastByte != '\n' {
		lines++
	}
	return lines, nil
}
