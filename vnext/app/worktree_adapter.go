// Package app 是 NERV vNext 极薄单机组合根，仅通过 vnext/{core,worktree,driverbridge,storage,mcp}
// 装配存储、事件总线、工作树隔离、异构驱动桥与纯 Headless MCP 服务，零历史重负依赖。
package app

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lose4578/nerv-swarm/vnext/core"
	"github.com/lose4578/nerv-swarm/vnext/worktree"
)

// WorktreeAdapter 将 *worktree.Manager 适配为 core.WorktreeManager，
// 并将 worktree 哨兵错误准确映射至 core 哨兵错误，同时记录已创建工作树基线元数据供 Arbiter 追踪。
type WorktreeAdapter struct {
	mgr     *worktree.Manager
	mu      sync.RWMutex
	tracked map[string]core.WorktreeInfo
}

var _ core.WorktreeManager = (*WorktreeAdapter)(nil)

// NewWorktreeAdapter 创建基于 *worktree.Manager 的适配器（mgr 为 nil 时使用默认配置）。
func NewWorktreeAdapter(mgr *worktree.Manager) *WorktreeAdapter {
	if mgr == nil {
		mgr = worktree.NewManager("")
	}
	return &WorktreeAdapter{
		mgr:     mgr,
		tracked: make(map[string]core.WorktreeInfo),
	}
}

// Lookup 查询由本适配器创建的工作树分支与基线提交元数据。
func (a *WorktreeAdapter) Lookup(worktreeDir string) (core.WorktreeInfo, bool) {
	dir := strings.TrimSpace(worktreeDir)
	if dir == "" {
		return core.WorktreeInfo{}, false
	}
	a.mu.RLock()
	info, ok := a.tracked[filepath.Clean(dir)]
	a.mu.RUnlock()
	return info, ok
}

// IsGitRepo 报告目标目录是否位于有效 Git 工作树内。
func (a *WorktreeAdapter) IsGitRepo(dir string) bool {
	return a.mgr.IsGitRepo(dir)
}

// Create 基于仓库当前 HEAD 创建隔离分支与工作树。
func (a *WorktreeAdapter) Create(ctx context.Context, repoDir, swarmID, agentName string) (core.WorktreeInfo, error) {
	info, err := a.mgr.Create(ctx, repoDir, swarmID, agentName)
	if err != nil {
		return core.WorktreeInfo{}, mapWorktreeErr(err)
	}
	out := toCoreWorktreeInfo(info)
	a.recordTracked(out)
	return out, nil
}

// BranchFrom 从指定提交引用创建隔离分支与工作树。
func (a *WorktreeAdapter) BranchFrom(ctx context.Context, repoDir, baseRef, swarmID, agentName string) (core.WorktreeInfo, error) {
	info, err := a.mgr.BranchFrom(ctx, repoDir, baseRef, swarmID, agentName)
	if err != nil {
		return core.WorktreeInfo{}, mapWorktreeErr(err)
	}
	out := toCoreWorktreeInfo(info)
	a.recordTracked(out)
	return out, nil
}

// DiffStat 统计指定工作树相对基线提交的分支已提交改动与当前未提交脏改动。
func (a *WorktreeAdapter) DiffStat(ctx context.Context, worktreeDir string) (core.WorktreeDiff, error) {
	if info, ok := a.Lookup(worktreeDir); ok && strings.TrimSpace(info.BaseCommit) != "" {
		return a.DiffStatAgainstBase(ctx, worktreeDir, info.BaseCommit)
	}
	diff, err := a.mgr.DiffStat(ctx, worktreeDir)
	if err != nil {
		return core.WorktreeDiff{}, mapWorktreeErr(err)
	}
	return core.WorktreeDiff{
		ChangedFiles: diff.ChangedFiles,
		Insertions:   diff.Insertions,
		Deletions:    diff.Deletions,
		Dirty:        diff.Dirty,
	}, nil
}

// DiffStatAgainstBase 统计指定工作树相对 baseCommit 的分支已提交改动与工作树未提交脏改动。
func (a *WorktreeAdapter) DiffStatAgainstBase(ctx context.Context, worktreeDir, baseCommit string) (core.WorktreeDiff, error) {
	diff, err := a.mgr.DiffStatAgainstBase(ctx, worktreeDir, baseCommit)
	if err != nil {
		return core.WorktreeDiff{}, mapWorktreeErr(err)
	}
	return core.WorktreeDiff{
		ChangedFiles: diff.ChangedFiles,
		Insertions:   diff.Insertions,
		Deletions:    diff.Deletions,
		Dirty:        diff.Dirty,
	}, nil
}

// DiffPatch 以只读方式导出工作树相对基线提交的 unified diff；空 baseRef 优先使用适配器追踪的基线提交。
func (a *WorktreeAdapter) DiffPatch(ctx context.Context, worktreeDir, baseRef, file string, maxBytes int) (core.WorktreePatch, error) {
	if maxBytes < 0 {
		return core.WorktreePatch{}, fmt.Errorf("%w: maxBytes 不能为负数 (%d)", core.ErrInvalidArgument, maxBytes)
	}
	if strings.TrimSpace(baseRef) == "" {
		if info, ok := a.Lookup(worktreeDir); ok && strings.TrimSpace(info.BaseCommit) != "" {
			baseRef = info.BaseCommit
		}
	}
	patch, err := a.mgr.DiffPatch(ctx, worktreeDir, baseRef, file, maxBytes)
	if err != nil {
		return core.WorktreePatch{}, mapWorktreeErr(err)
	}
	return core.WorktreePatch{
		BaseCommit: patch.BaseCommit,
		File:       patch.File,
		Patch:      patch.Patch,
		Truncated:  patch.Truncated,
		Dirty:      patch.Dirty,
	}, nil
}

// SnapshotDirty 在换血前对脏工作树执行保护性快照提交并返回 diff。
func (a *WorktreeAdapter) SnapshotDirty(ctx context.Context, worktreeDir, agentName string) (core.WorktreeSnapshot, error) {
	snap, err := a.mgr.SnapshotDirty(ctx, worktreeDir, agentName)
	if err != nil {
		return core.WorktreeSnapshot{}, mapWorktreeErr(err)
	}
	return core.WorktreeSnapshot{
		CommitSHA: snap.CommitSHA,
		Diff:      snap.Diff,
		Dirty:     snap.Summary.Dirty,
	}, nil
}

// Cleanup 安全回收隔离工作树；非 force 模式下遇到脏工作树保留现场并返回 core.ErrDirtyWorktree。
func (a *WorktreeAdapter) Cleanup(ctx context.Context, repoDir, worktreeDir, branch string, force bool) error {
	if err := mapWorktreeErr(a.mgr.Cleanup(ctx, repoDir, worktreeDir, branch, force)); err != nil {
		return err
	}
	if dir := strings.TrimSpace(worktreeDir); dir != "" {
		a.mu.Lock()
		delete(a.tracked, filepath.Clean(dir))
		a.mu.Unlock()
	}
	return nil
}

func (a *WorktreeAdapter) recordTracked(info core.WorktreeInfo) {
	if dir := strings.TrimSpace(info.Dir); dir != "" {
		a.mu.Lock()
		a.tracked[filepath.Clean(dir)] = info
		a.mu.Unlock()
	}
}

func toCoreWorktreeInfo(info worktree.Info) core.WorktreeInfo {
	return core.WorktreeInfo{
		RepoDir:    info.RepoRoot,
		Dir:        info.WorktreeDir,
		Branch:     info.Branch,
		BaseCommit: info.BaseCommit,
	}
}

func mapWorktreeErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, worktree.ErrNotGitRepo):
		return fmt.Errorf("%w: %w", core.ErrNotGitRepo, err)
	case errors.Is(err, worktree.ErrDirtyWorktree):
		return fmt.Errorf("%w: %w", core.ErrDirtyWorktree, err)
	case isWorktreeInvalidArgErr(err):
		return fmt.Errorf("%w: %w", core.ErrInvalidArgument, err)
	default:
		return err
	}
}

func isWorktreeInvalidArgErr(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "file 过滤路径") ||
		strings.Contains(msg, "拒绝过滤读取 .git 元数据路径") ||
		strings.Contains(msg, "maxBytes 不能为负数")
}
