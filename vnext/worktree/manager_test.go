package worktree_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/vnext/worktree"
)

func mustRunGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("执行 git %v 失败: %v\n输出:\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initTestRepo(t *testing.T) (repoDir string, headSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	mustRunGit(t, repoDir, "init")
	mustRunGit(t, repoDir, "config", "user.name", "Test User")
	mustRunGit(t, repoDir, "config", "user.email", "test@example.com")
	mustRunGit(t, repoDir, "config", "commit.gpgsign", "false")

	writeTestFile(t, filepath.Join(repoDir, "README.md"), "# demo\nline2\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg", "calc.go"), "package pkg\n\nfunc Add(a, b int) int { return a + b }\n")
	mustRunGit(t, repoDir, "add", "-A")
	mustRunGit(t, repoDir, "commit", "-m", "初始化测试仓库")
	headSHA = mustRunGit(t, repoDir, "rev-parse", "HEAD")
	return repoDir, headSHA
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("创建父目录失败 %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("写入测试文件失败 %s: %v", path, err)
	}
}

func TestIsGitRepoAndCreateFallback(t *testing.T) {
	ctx := context.Background()
	nonGitDir := t.TempDir()
	mgr := worktree.NewManager("")

	if worktree.IsGitRepo(nonGitDir) || mgr.IsGitRepo(nonGitDir) {
		t.Fatalf("普通临时目录 %s 不应被识别为 Git 仓库", nonGitDir)
	}
	if mgr.IsGitRepo(filepath.Join(nonGitDir, "not-exist")) {
		t.Fatal("不存在的目录不应被识别为 Git 仓库")
	}

	_, err := mgr.Create(ctx, nonGitDir, "swarm-1", "parser")
	if !errors.Is(err, worktree.ErrNotGitRepo) {
		t.Fatalf("非 Git 仓库调用 Create 应返回 ErrNotGitRepo，实际: %v", err)
	}

	repoDir, headSHA := initTestRepo(t)
	if !mgr.IsGitRepo(repoDir) {
		t.Fatalf("有效 Git 仓库 %s 应返回 true", repoDir)
	}
	if !mgr.IsGitRepo(filepath.Join(repoDir, "pkg")) {
		t.Fatal("Git 仓库子目录应同样识别为有效 Git 仓库")
	}

	info, err := mgr.Create(ctx, repoDir, "Swarm 01", "API/Worker")
	if err != nil {
		t.Fatalf("创建隔离 worktree 失败: %v", err)
	}
	if info.RepoRoot != repoDir {
		t.Fatalf("RepoRoot 不匹配: got=%q want=%q", info.RepoRoot, repoDir)
	}
	if info.BaseCommit != headSHA {
		t.Fatalf("BaseCommit 不匹配: got=%q want=%q", info.BaseCommit, headSHA)
	}
	if !strings.HasPrefix(info.Branch, "nerv-swarm/swarm-01/api-worker-") {
		t.Fatalf("隔离分支命名不符合规范: got=%q", info.Branch)
	}
	if !strings.HasPrefix(info.WorktreeDir, filepath.Join(repoDir, ".nerv-swarm", "worktrees")) {
		t.Fatalf("默认 worktree 应位于 <repo>/.nerv-swarm/worktrees 下，实际: %q", info.WorktreeDir)
	}
	if _, err := os.Stat(filepath.Join(info.WorktreeDir, "README.md")); err != nil {
		t.Fatalf("worktree 中缺少初始文件 README.md: %v", err)
	}

	// 验证默认 .nerv-swarm 目录已加入 .git/info/exclude，主仓库依然保持干净。
	mainDiff, err := mgr.DiffStat(ctx, repoDir)
	if err != nil {
		t.Fatalf("检查主仓库 DiffStat 失败: %v", err)
	}
	if mainDiff.Dirty {
		t.Fatalf("创建默认 worktree 不应污染主仓库状态，实际改动: %+v", mainDiff)
	}
}

func TestDiffStatTrackedUntrackedRenamedAndBinary(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	info, err := mgr.Create(ctx, repoDir, "s1", "worker")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}

	cleanStat, err := mgr.DiffStat(ctx, info.WorktreeDir)
	if err != nil {
		t.Fatalf("干净工作树 DiffStat 失败: %v", err)
	}
	if cleanStat.Dirty || len(cleanStat.ChangedFiles) != 0 || cleanStat.Insertions != 0 || cleanStat.Deletions != 0 {
		t.Fatalf("新 worktree 应完全干净，实际: %+v", cleanStat)
	}

	// 1. 修改已追踪文件：删 1 行、增 2 行
	writeTestFile(t, filepath.Join(info.WorktreeDir, "README.md"), "# demo\nline2-updated\nline3\n")
	// 2. 新增未追踪文本文件：3 行（含空格路径验证 -z 解析）
	writeTestFile(t, filepath.Join(info.WorktreeDir, "notes", "my note.txt"), "a\nb\nc")
	// 3. 新增未追踪二进制文件（含 NUL 字节，行数按 0 计）
	if err := os.WriteFile(filepath.Join(info.WorktreeDir, "blob.bin"), []byte{0x00, 0x01, '\n', 0x02}, 0o644); err != nil {
		t.Fatalf("写入二进制测试文件失败: %v", err)
	}
	// 4. 暂存重命名文件
	mustRunGit(t, info.WorktreeDir, "mv", "pkg/calc.go", "pkg/math.go")

	stat, err := mgr.DiffStat(ctx, info.WorktreeDir)
	if err != nil {
		t.Fatalf("脏工作树 DiffStat 失败: %v", err)
	}
	if !stat.Dirty {
		t.Fatal("修改后的工作树应标记为 Dirty=true")
	}
	wantFiles := []string{"README.md", "blob.bin", "notes/my note.txt", "pkg/math.go"}
	if !slices.Equal(stat.ChangedFiles, wantFiles) {
		t.Fatalf("ChangedFiles 不匹配: got=%v want=%v", stat.ChangedFiles, wantFiles)
	}
	wantUntracked := []string{"blob.bin", "notes/my note.txt"}
	if !slices.Equal(stat.Untracked, wantUntracked) {
		t.Fatalf("Untracked 不匹配: got=%v want=%v", stat.Untracked, wantUntracked)
	}
	// README.md +2/-1，notes/my note.txt +3，blob.bin +0，重命名 +0/-0 => +5/-1
	if stat.Insertions != 5 || stat.Deletions != 1 {
		t.Fatalf("增删行统计不匹配: got=+%d/-%d want=+5/-1", stat.Insertions, stat.Deletions)
	}
}

func TestSnapshotDirtyAndBranchFromSnapshot(t *testing.T) {
	ctx := context.Background()
	repoDir, baseHead := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	oldWT, err := mgr.Create(ctx, repoDir, "swarm-arb", "stuck-worker")
	if err != nil {
		t.Fatalf("创建旧 worktree 失败: %v", err)
	}

	// 1. 干净工作树执行 SnapshotDirty 不应产生多余提交
	cleanSnap, err := mgr.SnapshotDirty(ctx, oldWT.WorktreeDir, "stuck-worker")
	if err != nil {
		t.Fatalf("干净工作树 SnapshotDirty 失败: %v", err)
	}
	if cleanSnap.Committed || cleanSnap.CommitSHA != baseHead || cleanSnap.Diff != "" {
		t.Fatalf("干净工作树不应新建提交，实际: %+v", cleanSnap)
	}

	// 2. 模拟半成品修改 + 新增未追踪文件（含 pre-commit 钩子失败场景，确认 --no-verify 保护现场）
	hookPath := filepath.Join(repoDir, ".git", "hooks", "pre-commit")
	writeTestFile(t, hookPath, "#!/bin/sh\nexit 1\n")
	if err := os.Chmod(hookPath, 0o755); err != nil {
		t.Fatalf("设置 pre-commit 钩子可执行权限失败: %v", err)
	}

	writeTestFile(t, filepath.Join(oldWT.WorktreeDir, "README.md"), "# demo\nline2\npartial-progress\n")
	writeTestFile(t, filepath.Join(oldWT.WorktreeDir, "pkg", "wip.go"), "package pkg\n\n// 半成品代码\nfunc WIP() int { return 42 }\n")

	snap, err := mgr.SnapshotDirty(ctx, oldWT.WorktreeDir, "stuck-worker")
	if err != nil {
		t.Fatalf("脏工作树 SnapshotDirty 失败: %v", err)
	}
	if !snap.Committed {
		t.Fatal("存在未提交改动时 SnapshotDirty 应创建新提交")
	}
	if snap.ParentSHA != baseHead || snap.CommitSHA == "" || snap.CommitSHA == baseHead {
		t.Fatalf("快照提交 SHA 异常: parent=%q commit=%q base=%q", snap.ParentSHA, snap.CommitSHA, baseHead)
	}
	if !strings.Contains(snap.Diff, "+partial-progress") || !strings.Contains(snap.Diff, "func WIP() int { return 42 }") {
		t.Fatalf("快照 diff 未完整保留半成品改动:\n%s", snap.Diff)
	}
	commitMsg := mustRunGit(t, oldWT.WorktreeDir, "log", "-1", "--pretty=%s")
	wantMsg := "nerv: arbiter-snapshot (stuck-worker)"
	if commitMsg != wantMsg {
		t.Fatalf("快照提交说明不匹配: got=%q want=%q", commitMsg, wantMsg)
	}

	// 快照完成后旧工作树应恢复干净
	afterStat, err := mgr.DiffStat(ctx, oldWT.WorktreeDir)
	if err != nil {
		t.Fatalf("快照后检查 DiffStat 失败: %v", err)
	}
	if afterStat.Dirty {
		t.Fatalf("快照后工作树应干净，实际: %+v", afterStat)
	}

	// 3. 从快照 commit SHA 开启全新隔离 worktree（模拟 Fresh Arbiter replace_base="snapshot"）
	freshWT, err := mgr.BranchFrom(ctx, repoDir, snap.CommitSHA, "swarm-arb", "fresh-worker")
	if err != nil {
		t.Fatalf("从快照 SHA 创建新 worktree 失败: %v", err)
	}
	if freshWT.BaseCommit != snap.CommitSHA {
		t.Fatalf("新 worktree BaseCommit 应等于快照 SHA: got=%q want=%q", freshWT.BaseCommit, snap.CommitSHA)
	}
	wipBytes, err := os.ReadFile(filepath.Join(freshWT.WorktreeDir, "pkg", "wip.go"))
	if err != nil || !strings.Contains(string(wipBytes), "return 42") {
		t.Fatalf("从快照派生的 worktree 丢失半成品文件: err=%v content=%q", err, string(wipBytes))
	}

	// 4. 从初始 base_commit 开启回滚分支（模拟 replace_base="base_commit"）
	rollbackWT, err := mgr.BranchFrom(ctx, repoDir, baseHead, "swarm-arb", "rollback-worker")
	if err != nil {
		t.Fatalf("从 base_commit 创建回滚 worktree 失败: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rollbackWT.WorktreeDir, "pkg", "wip.go")); !os.IsNotExist(err) {
		t.Fatalf("从 base_commit 派生的 worktree 不应包含旧半成品文件，实际 stat err=%v", err)
	}

	// 5. 空或非法 baseRef 必须明确报错
	if _, err := mgr.BranchFrom(ctx, repoDir, "", "swarm-arb", "bad"); err == nil {
		t.Fatal("空 baseRef 应报错")
	}
	if _, err := mgr.BranchFrom(ctx, repoDir, "refs/heads/does-not-exist", "swarm-arb", "bad"); err == nil {
		t.Fatal("不存在的 baseRef 应报错")
	}
}

func TestSnapshotDirtyWithoutGitIdentityConfig(t *testing.T) {
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", "/dev/null")

	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	// 移除本地 user.name 与 user.email，验证无头环境下 SnapshotDirty 仍可安全落盘快照。
	mustRunGit(t, repoDir, "config", "--unset", "user.name")
	mustRunGit(t, repoDir, "config", "--unset", "user.email")

	mgr := worktree.NewManager(t.TempDir())
	wt, err := mgr.Create(ctx, repoDir, "headless", "agent")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "headless.txt"), "safe\n")

	snap, err := mgr.SnapshotDirty(ctx, wt.WorktreeDir, "agent")
	if err != nil {
		t.Fatalf("无 git 身份配置时 SnapshotDirty 应使用兜底身份提交，实际失败: %v", err)
	}
	if !snap.Committed || !strings.Contains(snap.Diff, "+safe") {
		t.Fatalf("快照结果异常: %+v", snap)
	}
}

func TestCleanupCleanDirtyForceAndMainRepoGuard(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	// 1. 干净无新提交的 worktree：默认清理应删除目录并回收分支
	cleanWT, err := mgr.Create(ctx, repoDir, "s-clean", "doc")
	if err != nil {
		t.Fatalf("创建干净 worktree 失败: %v", err)
	}
	if err := mgr.Cleanup(ctx, repoDir, cleanWT.WorktreeDir, cleanWT.Branch, false); err != nil {
		t.Fatalf("清理干净 worktree 失败: %v", err)
	}
	if _, err := os.Stat(cleanWT.WorktreeDir); !os.IsNotExist(err) {
		t.Fatalf("干净 worktree 目录应已删除，实际 err=%v", err)
	}
	if branches := mustRunGit(t, repoDir, "branch", "--list", cleanWT.Branch); branches != "" {
		t.Fatalf("无新增提交的托管分支应已安全回收，实际残留: %q", branches)
	}

	// 2. 脏 worktree：force=false 必须报错并保留现场；force=true 才强制移除并删分支
	dirtyWT, err := mgr.Create(ctx, repoDir, "s-dirty", "coder")
	if err != nil {
		t.Fatalf("创建脏测试 worktree 失败: %v", err)
	}
	dirtyFile := filepath.Join(dirtyWT.WorktreeDir, "unsaved.txt")
	writeTestFile(t, dirtyFile, "不要丢失我\n")

	err = mgr.Cleanup(ctx, repoDir, dirtyWT.WorktreeDir, dirtyWT.Branch, false)
	if !errors.Is(err, worktree.ErrDirtyWorktree) {
		t.Fatalf("非强制清理脏 worktree 应返回 ErrDirtyWorktree，实际: %v", err)
	}
	if _, statErr := os.Stat(dirtyFile); statErr != nil {
		t.Fatalf("脏 worktree 现场文件被意外破坏: %v", statErr)
	}

	if err := mgr.Cleanup(ctx, repoDir, dirtyWT.WorktreeDir, dirtyWT.Branch, true); err != nil {
		t.Fatalf("强制清理脏 worktree 失败: %v", err)
	}
	if _, statErr := os.Stat(dirtyWT.WorktreeDir); !os.IsNotExist(statErr) {
		t.Fatalf("强制清理后 worktree 目录应已删除，实际 err=%v", statErr)
	}
	if branches := mustRunGit(t, repoDir, "branch", "--list", dirtyWT.Branch); branches != "" {
		t.Fatalf("强制清理后托管分支应已删除，实际残留: %q", branches)
	}

	// 3. 含未合并提交的干净 worktree：非强制清理应移除目录但保留分支防丢提交
	committedWT, err := mgr.Create(ctx, repoDir, "s-keep", "author")
	if err != nil {
		t.Fatalf("创建提交测试 worktree 失败: %v", err)
	}
	writeTestFile(t, filepath.Join(committedWT.WorktreeDir, "feature.txt"), "ok\n")
	if _, err := mgr.SnapshotDirty(ctx, committedWT.WorktreeDir, "author"); err != nil {
		t.Fatalf("提交改动失败: %v", err)
	}
	if err := mgr.Cleanup(ctx, repoDir, committedWT.WorktreeDir, committedWT.Branch, false); err != nil {
		t.Fatalf("清理含提交的干净 worktree 失败: %v", err)
	}
	if branches := mustRunGit(t, repoDir, "branch", "--list", committedWT.Branch); !strings.Contains(branches, committedWT.Branch) {
		t.Fatalf("非强制清理不得删除含未合并提交的分支，实际 branch 输出: %q", branches)
	}

	// 4. 严禁误删主仓库根目录（即使 force=true）
	if err := mgr.Cleanup(ctx, repoDir, repoDir, "main", true); err == nil {
		t.Fatal("传入主仓库根目录时 Cleanup 必须硬拒绝")
	}
	if _, statErr := os.Stat(filepath.Join(repoDir, "README.md")); statErr != nil {
		t.Fatalf("主仓库文件不应受到影响: %v", statErr)
	}
}

func TestConcurrentCreateRaceSafe(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	mgr := worktree.NewManager("")

	const workers = 4
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	infos := make(chan worktree.Info, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			info, err := mgr.Create(ctx, repoDir, "race-swarm", "worker")
			if err != nil {
				errs <- err
				return
			}
			infos <- info
		}(i)
	}
	wg.Wait()
	close(errs)
	close(infos)

	for err := range errs {
		t.Fatalf("并发创建 worktree 失败: %v", err)
	}

	seenBranches := make(map[string]bool)
	for info := range infos {
		if seenBranches[info.Branch] {
			t.Fatalf("并发创建产生重复分支名: %q", info.Branch)
		}
		seenBranches[info.Branch] = true
		if err := mgr.Cleanup(ctx, repoDir, info.WorktreeDir, info.Branch, false); err != nil {
			t.Fatalf("清理并发 worktree 失败: %v", err)
		}
	}
}

func TestDiffStatIncludesCommittedBranchChangesAndHonestDirty(t *testing.T) {
	ctx := context.Background()
	repoDir, baseHead := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	wt, err := mgr.Create(ctx, repoDir, "s-commit", "parser")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}

	// 1. 在 worktree 内新建文件、修改文件并完成 git commit（工作树干净）。
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "README.md"), "# demo\nline2\nline3-committed\n")
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "pkg", "new_parser.go"), "package pkg\n\nfunc Parse() string { return \"ok\" }\n")
	mustRunGit(t, wt.WorktreeDir, "add", "-A")
	mustRunGit(t, wt.WorktreeDir, "commit", "-m", "提交分支改动")

	// 即使主仓后续推进，记录的 nerv-base-commit 仍精准锚定分支创建基线。
	writeTestFile(t, filepath.Join(repoDir, "main_only.txt"), "main-ahead\n")
	mustRunGit(t, repoDir, "add", "-A")
	mustRunGit(t, repoDir, "commit", "-m", "主仓推进")

	committedStat, err := mgr.DiffStat(ctx, wt.WorktreeDir)
	if err != nil {
		t.Fatalf("已提交分支 DiffStat 失败: %v", err)
	}
	if committedStat.Dirty {
		t.Fatalf("所有改动已提交，Dirty 必须诚实为 false，实际: %+v", committedStat)
	}
	wantCommittedFiles := []string{"README.md", "pkg/new_parser.go"}
	if !slices.Equal(committedStat.ChangedFiles, wantCommittedFiles) {
		t.Fatalf("已提交分支 ChangedFiles 不匹配: got=%v want=%v", committedStat.ChangedFiles, wantCommittedFiles)
	}
	// README.md +1，pkg/new_parser.go +3 => +4/-0
	if committedStat.Insertions != 4 || committedStat.Deletions != 0 {
		t.Fatalf("已提交分支增删行统计异常: got=+%d/-%d want=+4/-0", committedStat.Insertions, committedStat.Deletions)
	}

	// 2. 再叠加未提交修改 + 未追踪文件：应合并展示分支已提交改动 + 工作树未提交脏改动，且 Dirty=true。
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "README.md"), "# demo\nline2-dirty\nline3-committed\n")
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "scratch.txt"), "u1\nu2\n")

	combinedStat, err := mgr.DiffStat(ctx, wt.WorktreeDir)
	if err != nil {
		t.Fatalf("合并已提交与脏改动 DiffStat 失败: %v", err)
	}
	if !combinedStat.Dirty {
		t.Fatalf("存在未提交改动时 Dirty 必须为 true，实际: %+v", combinedStat)
	}
	wantCombinedFiles := []string{"README.md", "pkg/new_parser.go", "scratch.txt"}
	if !slices.Equal(combinedStat.ChangedFiles, wantCombinedFiles) {
		t.Fatalf("合并 ChangedFiles 不匹配: got=%v want=%v", combinedStat.ChangedFiles, wantCombinedFiles)
	}
	// README.md 相对 baseHead (+2/-1), pkg/new_parser.go (+3), scratch.txt (+2) => +7/-1
	if combinedStat.Insertions != 7 || combinedStat.Deletions != 1 {
		t.Fatalf("合并增删行统计异常: got=+%d/-%d want=+7/-1", combinedStat.Insertions, combinedStat.Deletions)
	}

	// 3. 显式 DiffStatAgainstBase(..., "HEAD") 仅统计相对当前 HEAD 的脏改动；非法 baseRef 必须报错。
	headOnly, err := mgr.DiffStatAgainstBase(ctx, wt.WorktreeDir, "HEAD")
	if err != nil {
		t.Fatalf("DiffStatAgainstBase(HEAD) 失败: %v", err)
	}
	if !headOnly.Dirty || !slices.Equal(headOnly.ChangedFiles, []string{"README.md", "scratch.txt"}) {
		t.Fatalf("相对 HEAD 差异不应包含已提交且未再改动的 pkg/new_parser.go，实际: %+v", headOnly)
	}
	if _, err := mgr.DiffStatAgainstBase(ctx, wt.WorktreeDir, "refs/heads/no-such-base"); err == nil {
		t.Fatal("非法 baseCommit 必须明确报错")
	}

	// 4. 移除 nerv-base-commit 元文件后，仍能通过 merge-base 自动推导分支基线（baseHead）。
	wtGitDir := mustRunGit(t, wt.WorktreeDir, "rev-parse", "--git-dir")
	if !filepath.IsAbs(wtGitDir) {
		wtGitDir = filepath.Join(wt.WorktreeDir, wtGitDir)
	}
	if err := os.Remove(filepath.Join(wtGitDir, "nerv-base-commit")); err != nil {
		t.Fatalf("删除 nerv-base-commit 元文件失败: %v", err)
	}
	fallbackStat, err := mgr.DiffStat(ctx, wt.WorktreeDir)
	if err != nil {
		t.Fatalf("merge-base 兜底 DiffStat 失败: %v", err)
	}
	if !fallbackStat.Dirty || !slices.Equal(fallbackStat.ChangedFiles, wantCombinedFiles) {
		t.Fatalf("merge-base 兜底结果不匹配 (base=%s): got=%+v wantFiles=%v", baseHead, fallbackStat, wantCombinedFiles)
	}
}

func TestDiffPatchCommittedDirtyUntrackedFilterAndReadOnly(t *testing.T) {
	ctx := context.Background()
	repoDir, baseHead := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	wt, err := mgr.Create(ctx, repoDir, "s-patch", "tui-diff")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}

	// 1. 干净工作树应返回空 patch 且 Dirty=false
	cleanPatch, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "", 0)
	if err != nil {
		t.Fatalf("干净工作树 DiffPatch 失败: %v", err)
	}
	if cleanPatch.BaseCommit != baseHead || cleanPatch.Patch != "" || cleanPatch.Dirty || cleanPatch.Truncated {
		t.Fatalf("干净工作树 DiffPatch 返回异常: %+v", cleanPatch)
	}

	// 2. 在分支提交改动：先验证干净工作树仍能导出分支已提交改动且 Dirty=false
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "pkg", "committed.go"), "package pkg\n\nfunc Committed() string { return \"v1\" }\n")
	mustRunGit(t, wt.WorktreeDir, "add", "pkg/committed.go")
	mustRunGit(t, wt.WorktreeDir, "commit", "-m", "分支提交新文件")

	// 推进主仓 HEAD 验证 nerv-base-commit 仍然精准锁定原基线
	writeTestFile(t, filepath.Join(repoDir, "main_ahead.txt"), "ahead\n")
	mustRunGit(t, repoDir, "add", "-A")
	mustRunGit(t, repoDir, "commit", "-m", "主仓推进")

	committedOnly, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "", 0)
	if err != nil {
		t.Fatalf("仅含已提交改动的 DiffPatch 失败: %v", err)
	}
	if committedOnly.Dirty || committedOnly.BaseCommit != baseHead || !strings.Contains(committedOnly.Patch, "Committed()") {
		t.Fatalf("仅含已提交改动的 DiffPatch 异常: dirty=%v base=%q patch=\n%s", committedOnly.Dirty, committedOnly.BaseCommit, committedOnly.Patch)
	}

	// 叠加暂存新文件 + 脏修改已追踪文件 + 新增多种未追踪文件
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "pkg", "staged.go"), "package pkg\n\nfunc Staged() bool { return true }\n")
	mustRunGit(t, wt.WorktreeDir, "add", "pkg/staged.go")
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "README.md"), "# demo\nline2\ndirty-line\n")
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "notes", "todo.txt"), "第一行\n第二行无尾换行")
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "notes", "empty.txt"), "")
	if err := os.WriteFile(filepath.Join(wt.WorktreeDir, "notes", "raw.bin"), []byte{0x00, 0x01, 0x02}, 0o644); err != nil {
		t.Fatalf("写入二进制文件失败: %v", err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	writeTestFile(t, outsideFile, "TOP_SECRET_MUST_NOT_LEAK\n")
	if err := os.Symlink(outsideFile, filepath.Join(wt.WorktreeDir, "notes", "ext.link")); err != nil {
		t.Fatalf("创建符号链接失败: %v", err)
	}

	statusBefore := mustRunGit(t, wt.WorktreeDir, "status", "--porcelain=v1", "-uall")
	headBefore := mustRunGit(t, wt.WorktreeDir, "rev-parse", "HEAD")

	// 全量导出（baseRef 为空自动复用 detectWorktreeBaseCommit）
	full, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "", 0)
	if err != nil {
		t.Fatalf("全量 DiffPatch 失败: %v", err)
	}
	if full.BaseCommit != baseHead || !full.Dirty || full.Truncated || full.File != "" {
		t.Fatalf("全量 DiffPatch 元数据异常: base=%q dirty=%v trunc=%v file=%q", full.BaseCommit, full.Dirty, full.Truncated, full.File)
	}
	for _, wantSub := range []string{
		"diff --git a/pkg/committed.go b/pkg/committed.go",
		`+func Committed() string { return "v1" }`,
		"diff --git a/pkg/staged.go b/pkg/staged.go",
		`+func Staged() bool { return true }`,
		"diff --git a/README.md b/README.md",
		"+dirty-line",
		"diff --git a/notes/todo.txt b/notes/todo.txt",
		"+第一行",
		"+第二行无尾换行",
		`\ No newline at end of file`,
		"diff --git a/notes/empty.txt b/notes/empty.txt",
		"Binary files /dev/null and b/notes/raw.bin differ",
		"new file mode 120000",
	} {
		if !strings.Contains(full.Patch, wantSub) {
			t.Fatalf("全量 DiffPatch 缺少预期片段 %q:\n%s", wantSub, full.Patch)
		}
	}
	if strings.Contains(full.Patch, "TOP_SECRET_MUST_NOT_LEAK") {
		t.Fatalf("符号链接未追踪文件绝不能跟随读取仓外文件内容:\n%s", full.Patch)
	}

	// 验证严格只读：不改变工作树、暂存区或 HEAD
	statusAfter := mustRunGit(t, wt.WorktreeDir, "status", "--porcelain=v1", "-uall")
	headAfter := mustRunGit(t, wt.WorktreeDir, "rev-parse", "HEAD")
	if statusBefore != statusAfter || headBefore != headAfter {
		t.Fatalf("DiffPatch 必须严格只读，不应修改状态或 HEAD:\n before=%q\n after =%q", statusBefore, statusAfter)
	}

	// 3. 单文件相对路径过滤（含 ./ 归一化）：分别过滤已提交文件、未追踪文件与目录前缀
	singleTracked, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "./pkg/committed.go", 0)
	if err != nil {
		t.Fatalf("按已提交文件过滤 DiffPatch 失败: %v", err)
	}
	if singleTracked.File != "pkg/committed.go" || !strings.Contains(singleTracked.Patch, "Committed()") || strings.Contains(singleTracked.Patch, "README.md") || strings.Contains(singleTracked.Patch, "todo.txt") {
		t.Fatalf("单文件过滤结果异常: file=%q patch=\n%s", singleTracked.File, singleTracked.Patch)
	}

	singleUntracked, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "notes/todo.txt", 0)
	if err != nil {
		t.Fatalf("按未追踪文件过滤 DiffPatch 失败: %v", err)
	}
	if singleUntracked.File != "notes/todo.txt" || !strings.Contains(singleUntracked.Patch, "+第一行") || strings.Contains(singleUntracked.Patch, "README.md") {
		t.Fatalf("未追踪单文件过滤结果异常: file=%q patch=\n%s", singleUntracked.File, singleUntracked.Patch)
	}

	// 4. 显式 baseRef="HEAD" 仅包含未提交改动，不含已提交的 pkg/committed.go
	headPatch, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "HEAD", "", 0)
	if err != nil {
		t.Fatalf("显式 HEAD 基线 DiffPatch 失败: %v", err)
	}
	if headPatch.BaseCommit != headBefore || strings.Contains(headPatch.Patch, "pkg/committed.go") || !strings.Contains(headPatch.Patch, "+dirty-line") || !strings.Contains(headPatch.Patch, "notes/todo.txt") {
		t.Fatalf("显式 HEAD 基线 DiffPatch 内容异常: base=%q patch=\n%s", headPatch.BaseCommit, headPatch.Patch)
	}

	// 5. 移除 nerv-base-commit 元文件后，仍通过 merge-base 准确回退到 baseHead
	wtGitDir := mustRunGit(t, wt.WorktreeDir, "rev-parse", "--git-dir")
	if !filepath.IsAbs(wtGitDir) {
		wtGitDir = filepath.Join(wt.WorktreeDir, wtGitDir)
	}
	if err := os.Remove(filepath.Join(wtGitDir, "nerv-base-commit")); err != nil {
		t.Fatalf("删除 nerv-base-commit 失败: %v", err)
	}
	mbPatch, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "pkg/committed.go", 0)
	if err != nil {
		t.Fatalf("merge-base 兜底 DiffPatch 失败: %v", err)
	}
	if mbPatch.BaseCommit != baseHead || !strings.Contains(mbPatch.Patch, "Committed()") {
		t.Fatalf("merge-base 兜底 DiffPatch 异常: base=%q want=%q patch=\n%s", mbPatch.BaseCommit, baseHead, mbPatch.Patch)
	}
}

func TestDiffPatchUTF8TruncationAndSecurityGuards(t *testing.T) {
	ctx := context.Background()
	repoDir, _ := initTestRepo(t)
	mgr := worktree.NewManager(t.TempDir())

	// 非 Git 目录必须返回 ErrNotGitRepo
	if _, err := mgr.DiffPatch(ctx, t.TempDir(), "", "", 0); !errors.Is(err, worktree.ErrNotGitRepo) {
		t.Fatalf("非 Git 目录期望 ErrNotGitRepo，实际: %v", err)
	}

	wt, err := mgr.Create(ctx, repoDir, "s-guard", "trunc")
	if err != nil {
		t.Fatalf("创建 worktree 失败: %v", err)
	}

	// 写入包含多字节中文字符的大修改与大未追踪文件，验证任意 maxBytes 均不截断 UTF-8 字符
	bigChinese := strings.Repeat("中文差异内容测试一行\n", 120)
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "README.md"), bigChinese)
	writeTestFile(t, filepath.Join(wt.WorktreeDir, "extra_cn.txt"), strings.Repeat("未追踪中文日志片段\n", 120))

	for _, limit := range []int{64, 127, 128, 129, 255, 513} {
		res, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "", limit)
		if err != nil {
			t.Fatalf("DiffPatch(maxBytes=%d) 失败: %v", limit, err)
		}
		if !res.Truncated {
			t.Fatalf("maxBytes=%d 远小于完整 diff，期望 Truncated=true", limit)
		}
		if len(res.Patch) > limit {
			t.Fatalf("截断后长度超限: len=%d > limit=%d", len(res.Patch), limit)
		}
		if !utf8.ValidString(res.Patch) {
			t.Fatalf("maxBytes=%d 截断产生了非法 UTF-8 序列", limit)
		}
	}

	// 单独测试超大未追踪文件按 maxBytes 截断
	untrackedTrunc, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "extra_cn.txt", 180)
	if err != nil {
		t.Fatalf("未追踪文件截断 DiffPatch 失败: %v", err)
	}
	if !untrackedTrunc.Truncated || len(untrackedTrunc.Patch) > 180 || !utf8.ValidString(untrackedTrunc.Patch) {
		t.Fatalf("未追踪文件 UTF-8 截断异常: trunc=%v len=%d valid=%v", untrackedTrunc.Truncated, len(untrackedTrunc.Patch), utf8.ValidString(untrackedTrunc.Patch))
	}

	// 路径穿越、绝对路径、.git 路径、非法 baseRef 与负 maxBytes 必须全部硬拒绝
	badFiles := []string{
		"../secret.txt",
		"pkg/../../outside.go",
		"/etc/passwd",
		`..\secret.txt`,
		`C:\Windows\win.ini`,
		".",
		"..",
		".git",
		".git/config",
		"bad\x00name.go",
	}
	for _, bf := range badFiles {
		if _, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", bf, 0); err == nil {
			t.Fatalf("非法过滤路径 %q 必须被硬拒绝", bf)
		}
	}
	if _, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "refs/heads/no-such-ref", "", 0); err == nil {
		t.Fatal("非法 baseRef 必须报错")
	}
	if _, err := mgr.DiffPatch(ctx, wt.WorktreeDir, "", "", -1); err == nil {
		t.Fatal("负 maxBytes 必须报错")
	}
}
