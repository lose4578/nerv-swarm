package holder

import (
	"context"
	"os"
	"path/filepath"
	"sort"

	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// InspectClient 提取存活 holder.Client 的版本、进程组 PGID、存活子进程列表及状态目录元信息。
func InspectClient(ctx context.Context, cli *Client, stateDir string) spi.HolderRuntimeInfo {
	var info spi.HolderRuntimeInfo
	info.StateDir = stateDir
	if cli == nil {
		return info
	}
	info.ConnEpoch = cli.ConnEpoch()
	info.ControlRev = cli.ControlRev()
	if sc := cli.SelfCheck(); sc != nil {
		info.HolderVersion = sc.GetHolderVersion()
		info.ProcessGroupID = sc.GetChildPgid()
		if info.ProcessGroupID == 0 {
			info.ProcessGroupID = sc.GetChildPid()
		}
		if sc.GetChildPid() > 0 {
			info.LiveChildPIDs = []int32{sc.GetChildPid()}
		}
	}
	if ctx != nil {
		if pgResp, err := cli.QueryProcessGroup(ctx); err == nil && pgResp != nil {
			if pgResp.GetPgid() > 0 {
				info.ProcessGroupID = pgResp.GetPgid()
			}
			if pgResp.GetObservable() {
				info.LiveChildPIDs = append([]int32(nil), pgResp.GetLiveChildPids()...)
			}
		}
	}
	if info.StateDir == "" && cli.udsPath != "" {
		dir := filepath.Dir(cli.udsPath)
		if st, err := os.Stat(filepath.Join(dir, "ring")); err == nil && st.IsDir() {
			info.StateDir = dir
		}
	}
	return info
}

// FindLatestStateDir 在驱动状态根目录下按前缀匹配最新的含 ring 子目录的实例状态目录（用于短路径 UDS 重附着）。
func FindLatestStateDir(root, prefix string) string {
	if root == "" || prefix == "" {
		return ""
	}
	matches, err := filepath.Glob(filepath.Join(root, prefix+"*"))
	if err != nil || len(matches) == 0 {
		return ""
	}
	sort.Strings(matches)
	for i := len(matches) - 1; i >= 0; i-- {
		if st, err := os.Stat(filepath.Join(matches[i], "ring")); err == nil && st.IsDir() {
			return matches[i]
		}
	}
	return matches[len(matches)-1]
}
