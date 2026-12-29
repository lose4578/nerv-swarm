// Package app 是 NERV vNext 极薄单机组合根，仅通过 vnext/{core,worktree,driverbridge,storage,mcp}
// 装配存储、事件总线、工作树隔离、异构驱动桥与纯 Headless MCP 服务，零历史重负依赖。
package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/nerv-project/nerv/vnext/core"
	"github.com/nerv-project/nerv/vnext/worktree"
)

// WorktreeAdapter 将 *worktree.Manager 适配为 core.WorktreeManager，
// 并将 worktree 哨兵错误准确映射至 core 哨兵错误。
type WorktreeAdapter struct {
	mgr *worktree.Manager
}

var _ core.WorktreeManager = (*WorktreeAdapter)(nil)

// NewWorktreeAdapter 创建基于 *worktree.Manager 的适配器（mgr 为 nil 时使用默认配置）。
func NewWorktreeAdapter(mgr *worktree.Manager) *WorktreeAdapter {
	if mgr == nil {
		mgr = worktree.NewManager("")
	}
	return &WorktreeAdapter{mgr: mgr}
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
	return toCoreWorktreeInfo(info), nil
}

// BranchFrom 从指定提交引用创建隔离分支与工作树。
func (a *WorktreeAdapter) BranchFrom(ctx context.Context, repoDir, baseRef, swarmID, agentName string) (core.WorktreeInfo, error) {
	info, err := a.mgr.BranchFrom(ctx, repoDir, baseRef, swarmID, agentName)
	if err != nil {
		return core.WorktreeInfo{}, mapWorktreeErr(err)
	}
	return toCoreWorktreeInfo(info), nil
}

// DiffStat 统计指定工作树相对 HEAD 的差异摘要。
func (a *WorktreeAdapter) DiffStat(ctx context.Context, worktreeDir string) (core.WorktreeDiff, error) {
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
	return mapWorktreeErr(a.mgr.Cleanup(ctx, repoDir, worktreeDir, branch, force))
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
	default:
		return err
	}
}
