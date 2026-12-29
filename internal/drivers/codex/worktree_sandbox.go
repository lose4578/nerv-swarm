package codex

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
)

// codexWorkspaceWritableRoots 返回在当前权限档位与工作目录下需要额外放行写入的根目录列表。
// 仅在 workspace-write 沙箱（如 PERMISSION_MODE_AUTO_WORKSPACE / PERMISSION_MODE_ASK）
// 且工作目录属于 linked git worktree 时生效，返回规范化后的 [gitdir, commondir]，
// 避免 Codex 0.180.0 Linux 沙箱将 <repo>/.git/worktrees/<id> 只读挂载导致 git add/commit 报 EROFS。
func codexWorkspaceWritableRoots(mode nervv1alpha1.PermissionMode, workDir string) []string {
	sandbox, _, ok := mapCodexPermissionMode(mode)
	if !ok || sandbox != "workspace-write" {
		return nil
	}
	return resolveLinkedGitWorktreeWritableRoots(workDir)
}

// resolveLinkedGitWorktreeWritableRoots 检测 workDir 是否位于 linked git worktree
// （即存在普通文件 .git 且内容为 "gitdir: <path>"），解析其真实 gitdir 与公共 <repo>/.git 目录。
// 普通非 Git 目录或常规主仓库（.git 为目录）返回 nil。
func resolveLinkedGitWorktreeWritableRoots(workDir string) []string {
	trimmed := strings.TrimSpace(workDir)
	if trimmed == "" {
		return nil
	}
	absDir, err := filepath.Abs(trimmed)
	if err != nil {
		return nil
	}

	wtRoot, dotGitPath, ok := findLinkedGitFile(absDir)
	if !ok {
		return nil
	}

	rawGitDir, ok := parseGitDirFile(dotGitPath)
	if !ok {
		return nil
	}
	if !filepath.IsAbs(rawGitDir) {
		rawGitDir = filepath.Join(wtRoot, rawGitDir)
	}
	gitDir, ok := canonicalExistingDir(rawGitDir)
	if !ok {
		return nil
	}

	roots := []string{gitDir}
	if commonDir, ok := resolveGitCommonDir(gitDir); ok && commonDir != gitDir {
		roots = append(roots, commonDir)
	}
	return roots
}

// findLinkedGitFile 从 startDir 向上查找最近的 .git：
// 若命中普通文件则返回所在目录与文件路径；若先命中 .git 目录（常规主仓库）或到达根目录则返回 false。
func findLinkedGitFile(startDir string) (wtRoot, dotGitPath string, ok bool) {
	cur := filepath.Clean(startDir)
	for {
		candidate := filepath.Join(cur, ".git")
		info, err := os.Stat(candidate)
		if err == nil {
			if info.IsDir() {
				return "", "", false
			}
			if info.Mode().IsRegular() {
				return cur, candidate, true
			}
			return "", "", false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", "", false
		}
		cur = parent
	}
}

func parseGitDirFile(dotGitPath string) (string, bool) {
	raw, err := os.ReadFile(dotGitPath)
	if err != nil {
		return "", false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		const prefix = "gitdir:"
		if len(line) < len(prefix) || !strings.EqualFold(line[:len(prefix)], prefix) {
			return "", false
		}
		target := strings.TrimSpace(line[len(prefix):])
		if target == "" {
			return "", false
		}
		return target, true
	}
	return "", false
}

func resolveGitCommonDir(gitDir string) (string, bool) {
	// 优先读取标准 linked worktree 的 <gitdir>/commondir（通常为 "../.."）。
	if raw, err := os.ReadFile(filepath.Join(gitDir, "commondir")); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			rel := strings.TrimSpace(line)
			if rel == "" {
				continue
			}
			if !filepath.IsAbs(rel) {
				rel = filepath.Join(gitDir, rel)
			}
			if dir, ok := canonicalExistingDir(rel); ok {
				return dir, true
			}
			break
		}
	}
	// 兜底处理标准 <repo>/.git/worktrees/<id> 目录布局。
	if filepath.Base(filepath.Dir(gitDir)) == "worktrees" {
		if dir, ok := canonicalExistingDir(filepath.Dir(filepath.Dir(gitDir))); ok {
			return dir, true
		}
	}
	return "", false
}

func canonicalExistingDir(rawPath string) (string, bool) {
	abs, err := filepath.Abs(filepath.Clean(rawPath))
	if err != nil {
		return "", false
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = filepath.Clean(resolved)
	}
	info, err := os.Stat(abs)
	if err != nil || !info.IsDir() {
		return "", false
	}
	return abs, true
}

// formatTOMLStringArray 将字符串切片格式化为合法的 TOML 字符串数组（供 codex -c 覆写参数使用）。
func formatTOMLStringArray(vals []string) string {
	raw, err := json.Marshal(vals)
	if err != nil {
		return "[]"
	}
	return string(raw)
}
