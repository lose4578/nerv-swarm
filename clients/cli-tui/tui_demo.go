package clitui

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// DemoBackend 提供零网络、内存可交互的 `--demo` 离线演示后端，
// 完整展示 3D 分层玻璃观察窗、Context 画像、Unified Diff、Artifact 溢出原文、异构盲评、活记忆与主对话消解升级红点。
type DemoBackend struct {
	mu          sync.Mutex
	nowFn       func() time.Time
	workMain    string
	workDocs    string
	swarms      []BoardSwarmItem
	agents      []BoardAgentItem
	messages    map[string][]BoardMessageItem
	debates     map[string][]BoardDebate
	arbiters    map[string][]BoardArbiterRecord
	escalations map[string][]BoardArbiterEscalation
	memories    []BoardMemoryEntry
	artifacts   map[string]BoardArtifactContent
	diffs       map[string]BoardWorktreePatch
	nodes       []BoardNodeItem
	nextSwarm   int
}

var _ BoardBackend = (*DemoBackend)(nil)

const (
	demoSpillSHA    = "1111111111111111111111111111111111111111111111111111111111111111"
	demoDebateSHA   = "2222222222222222222222222222222222222222222222222222222222222222"
	demoSnapshotSHA = "3333333333333333333333333333333333333333333333333333333333333333"
	demoMemRefSHA   = "4444444444444444444444444444444444444444444444444444444444444444"
)

// NewDemoBackend 构造包含双项目、双节点算力池、换血血缘、交付 Diff、异构盲评与活记忆的离线演示后端。
func NewDemoBackend(cwd string, nowFn func() time.Time) *DemoBackend {
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()
	workMain := normalizeMatchPath(cwd)
	if workMain == "" {
		workMain = "/workspace/nerv-swarm"
	}
	workDocs := filepath.Join(filepath.Dir(workMain), "nerv-swarm-docs")
	projMain := vnextProjectIDForWorkDir(workMain)
	projDocs := vnextProjectIDForWorkDir(workDocs)
	fill72 := 0.72
	compact2 := 2

	return &DemoBackend{
		nowFn:    nowFn,
		workMain: workMain,
		workDocs: workDocs,
		nodes: []BoardNodeItem{
			{
				NodeID:       "node-local",
				Hostname:     "dev-workstation",
				Local:        true,
				Online:       true,
				OS:           "linux",
				Arch:         "amd64",
				Harnesses:    []string{"claude", "codex"},
				ActiveAgents: 2,
				MaxAgents:    8,
				HeartbeatAt:  now.Format(time.RFC3339),
				HarnessCaps: []BoardHarnessCapability{
					{Name: "claude", Available: true, Version: "2.1.0", NativeFork: true, NativeSteer: true},
					{Name: "codex", Available: true, Version: "0.9.1", NativeFork: false, NativeSteer: true},
				},
			},
			{
				NodeID:       "node-gpu-01",
				Hostname:     "gpu-box-01",
				Local:        false,
				Online:       true,
				OS:           "linux",
				Arch:         "arm64",
				Harnesses:    []string{"antigravity", "opencode"},
				ActiveAgents: 1,
				MaxAgents:    4,
				HeartbeatAt:  now.Format(time.RFC3339),
				HarnessCaps: []BoardHarnessCapability{
					{Name: "antigravity", Available: true, Version: "1.5.0", NativeFork: true, NativeSteer: false},
					{Name: "opencode", Available: true, Version: "0.8.2", NativeFork: false, NativeSteer: true},
				},
			},
		},
		swarms: []BoardSwarmItem{
			{
				SwarmID:            "sw-demo-main",
				ProjectID:          projMain,
				ProjectName:        vnextProjectNameForWorkDir(workMain),
				Title:              "3D 分层玻璃观察窗演示",
				Status:             "active",
				WorkDir:            workMain,
				OwnerID:            "demo",
				WorkingAgents:      2,
				WaitingAgents:      1,
				PendingEscalations: 1,
				Head:               3,
				RepoPaths:          []string{workMain},
				CWDMatched:         true,
				UpdatedAt:          now.Format(time.RFC3339),
			},
			{
				SwarmID:       "sw-demo-archived",
				ProjectID:     projMain,
				ProjectName:   vnextProjectNameForWorkDir(workMain),
				Title:         "已完成历史蜂群",
				Status:        "stopped",
				WorkDir:       workMain,
				OwnerID:       "demo",
				WorkingAgents: 0,
				WaitingAgents: 0,
				Head:          2,
				RepoPaths:     []string{workMain},
				CWDMatched:    true,
				UpdatedAt:     now.Add(-2 * time.Hour).Format(time.RFC3339),
			},
			{
				SwarmID:       "sw-demo-docs",
				ProjectID:     projDocs,
				ProjectName:   vnextProjectNameForWorkDir(workDocs),
				Title:         "开源文档与架构图校对",
				Status:        "active",
				WorkDir:       workDocs,
				OwnerID:       "demo",
				WorkingAgents: 0,
				WaitingAgents: 1,
				Head:          1,
				RepoPaths:     []string{workDocs},
				UpdatedAt:     now.Add(-15 * time.Minute).Format(time.RFC3339),
			},
		},
		agents: []BoardAgentItem{
			{
				AgentID:   "ag-demo-coord",
				SwarmID:   "sw-demo-main",
				Name:      "coordinator",
				Role:      "coordinator",
				Harness:   "claude",
				Model:     "opus-4-1",
				Effort:    "high",
				NodeID:    "node-local",
				State:     "waiting",
				Depth:     0,
				Workspace: "inherit",
				WorkDir:   workMain,
				SessionID: "sess-demo-coord",
				Brief:     "统筹 nerv-swarm 玻璃观察窗拆分与端到端回归",
				Footprint: &BoardContextFootprint{
					OwnedScope:     "orchestration",
					ActiveChannels: []string{"main"},
					AgeTurns:       4,
					ErrorStreak:    0,
					LastProgressAt: now.Add(-1 * time.Minute).Format(time.RFC3339),
					Badge:          "FRESH",
				},
			},
			{
				AgentID:        "ag-demo-worker",
				SwarmID:        "sw-demo-main",
				Name:           "worker-r1",
				Role:           "worker",
				Harness:        "codex",
				Model:          "gpt-5.4",
				Effort:         "medium",
				NodeID:         "node-local",
				State:          "working",
				ParentName:     "coordinator",
				Depth:          1,
				Workspace:      "worktree",
				WorkDir:        filepath.Join(workMain, ".wt", "worker-r1"),
				Worktree:       filepath.Join(workMain, ".wt", "worker-r1"),
				WorktreeBranch: "nerv-swarm/worker-r1-board",
				ForkFrom:       "worker-0",
				ForkMode:       "ground_truth_handoff",
				Brief:          "实现纯标准库 HTTP + 双路 SSE 观察窗并清理旧代码",
				Footprint: &BoardContextFootprint{
					OwnedScope:           "clients/cli-tui/",
					TouchedPaths:         []string{"clients/cli-tui/cmd_board.go", "clients/cli-tui/board_tui.go", "clients/cli-tui/tui_backend_vnext.go", "clients/cli-tui/tui_vnext.go", "clients/cli-tui/tui_demo.go", "cmd/nerv-board/main.go"},
					ActiveChannels:       []string{"main", "dm:verifier"},
					AgeTurns:             12,
					ErrorStreak:          2,
					LastErrorFingerprint: "sse:reconnect-race",
					LastProgressAt:       now.Add(-2 * time.Minute).Format(time.RFC3339),
					CompactCount:         &compact2,
					FillRatio:            &fill72,
					Badge:                "STALE",
				},
				WorktreeDiff: &BoardWorktreeDiff{
					ChangedFiles: 3,
					Files:        []string{"clients/cli-tui/cmd_board.go", "clients/cli-tui/tui_demo.go", "cmd/nerv-board/main.go"},
					Insertions:   146,
					Deletions:    28,
					Dirty:        true,
				},
			},
			{
				AgentID:    "ag-demo-verifier",
				SwarmID:    "sw-demo-main",
				Name:       "verifier",
				Role:       "verifier",
				Harness:    "antigravity",
				Model:      "gemini-3-pro",
				NodeID:     "node-gpu-01",
				State:      "working",
				ParentName: "coordinator",
				Depth:      1,
				Workspace:  "inherit",
				WorkDir:    workMain,
				ForkFrom:   "coordinator",
				ForkMode:   "native_session",
				Footprint: &BoardContextFootprint{
					OwnedScope:     "tests",
					ActiveChannels: []string{"main", "dm:verifier"},
					AgeTurns:       6,
					ErrorStreak:    0,
					LastProgressAt: now.Add(-30 * time.Second).Format(time.RFC3339),
					Badge:          "WARM",
				},
			},
			{
				AgentID:   "ag-demo-docs",
				SwarmID:   "sw-demo-docs",
				Name:      "coordinator",
				Role:      "coordinator",
				Harness:   "claude",
				Model:     "sonnet-4",
				NodeID:    "node-gpu-01",
				State:     "waiting",
				Depth:     0,
				Workspace: "inherit",
				WorkDir:   workDocs,
				Footprint: &BoardContextFootprint{
					OwnedScope: "docs",
					AgeTurns:   2,
					Badge:      "FRESH",
				},
			},
		},
		messages: map[string][]BoardMessageItem{
			"sw-demo-main": {
				{
					Seq:       1,
					Channel:   "main",
					From:      "coordinator",
					Intent:    "MESSAGE",
					Mentions:  []string{"worker-r1"},
					Body:      "@worker-r1 请完成 nerv-board 独立入口与零 ConnectRPC 瘦身",
					CreatedAt: now.Add(-12 * time.Minute).Format(time.RFC3339),
				},
				{
					Seq:       2,
					Channel:   "dm:verifier",
					From:      "worker-r1",
					Intent:    "MESSAGE",
					Body:      "私信同步：已完成 3D 悬浮层隔离与回环免代理验证，请复核",
					CreatedAt: now.Add(-6 * time.Minute).Format(time.RFC3339),
				},
				{
					Seq:        3,
					Channel:    "main",
					From:       "worker-r1",
					Intent:     "DONE",
					Done:       true,
					Body:       "[DONE] 完整依赖闭包审计与压测报告已溢出归档，按 v 可展开全文",
					Summary:    "依赖闭包与压测摘要（超过 4KB 已自动溢出归档）",
					SpilledURI: "artifact://" + demoSpillSHA,
					MemoryNote: "nerv-board 严格零导入 internal/vnext/pkg/connectrpc，纯 stdlib HTTP+SSE",
					CreatedAt:  now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
			"sw-demo-docs": {
				{
					Seq:       1,
					Channel:   "main",
					From:      "coordinator",
					Intent:    "MESSAGE",
					Body:      "README 与快速开始示例已更新为 nerv-swarm / nerv-board",
					CreatedAt: now.Add(-15 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		debates: map[string][]BoardDebate{
			"sw-demo-main": {
				{
					ID:          "deb-demo-1",
					SwarmID:     "sw-demo-main",
					Topic:       "终端观察窗是否应独立为纯标准库 HTTP+SSE 的 nerv-board 二进制",
					Channel:     "main",
					Blind:       true,
					Rounds:      1,
					ContextRefs: []string{"artifact://" + demoSpillSHA},
					Participants: []BoardDebateParticipant{
						{
							Name:        "claude-reviewer",
							Harness:     "claude",
							Model:       "opus-4-1",
							Effort:      "high",
							NodeID:      "node-local",
							Round:       1,
							Position:    "完全赞成独立 nerv-board，彻底斩断 ConnectRPC 与 protobuf 依赖，开源体验立即可跑 --demo。",
							DurationMs:  11800,
							SubmittedAt: now.Add(-5 * time.Minute).Format(time.RFC3339),
						},
						{
							Name:        "codex-reviewer",
							Harness:     "codex",
							Model:       "gpt-5.4",
							Effort:      "medium",
							NodeID:      "node-gpu-01",
							Round:       1,
							Position:    "赞成解耦，并建议默认探测 ~/.nerv-swarm/serve.addr，支持 --overlay 直达任意 Z=+1 悬浮卡。",
							DurationMs:  8400,
							SubmittedAt: now.Add(-5 * time.Minute).Format(time.RFC3339),
						},
					},
					Status:      "done",
					Summary:     "两家异构模型盲评一致支持独立 nerv-board + 离线 --demo + 自动发现 ~/.nerv-swarm/serve.addr。",
					ResultURI:   "artifact://" + demoDebateSHA,
					CreatedAt:   now.Add(-8 * time.Minute).Format(time.RFC3339),
					CompletedAt: now.Add(-4 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		arbiters: map[string][]BoardArbiterRecord{
			"sw-demo-main": {
				{
					ID:                "arb-demo-1",
					SwarmID:           "sw-demo-main",
					SliceID:           "slice-board",
					TargetAgent:       "worker-0",
					ArbiterName:       "fresh-arbiter-1",
					ArbiterHarness:    "claude",
					TriggerLayer:      "L2",
					TriggerKind:       "error_streak",
					TriggerReason:     "同一 SSE 重连竞态断言连续失败 2 次",
					Decision:          "replace_with_ground_truth",
					Reason:            "保留脏改动快照并基于真相包换血为 worker-r1，重新聚焦根因",
					ReplaceBase:       "snapshot",
					SnapshotCommit:    "d211c6b0abcd",
					SnapshotArtifact:  "artifact://" + demoSnapshotSHA,
					ReplacementAgent:  "worker-r1",
					ReplacementBranch: "nerv-swarm/worker-r1-board",
					DurationMs:        9200,
					CreatedAt:         now.Add(-7 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		escalations: map[string][]BoardArbiterEscalation{
			"sw-demo-main": {
				{
					ID:           "esc-demo-1",
					SwarmID:      "sw-demo-main",
					SliceID:      "slice-board",
					TargetAgent:  "worker-r1",
					EscalatedTo:  "human",
					Question:     "演示升级：是否批准合并 worker-r1 的 nerv-board 交付分支？（按 Enter 或 m 回复即可体验红点自动消解）",
					Reason:       "发布前需人类确认开源默认配置目录为 ~/.nerv-swarm",
					ArtifactRefs: []string{"artifact://" + demoSnapshotSHA},
					Resolved:     false,
					CreatedAt:    now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		memories: []BoardMemoryEntry{
			{
				ID:         "mem-demo-1",
				URI:        "mem://mem-demo-1",
				ProjectID:  projMain,
				SwarmID:    "sw-demo-main",
				Author:     "worker-r1",
				Note:       "nerv-board 默认按 NERV_SWARM_ADDR → ~/.nerv-swarm/serve.addr → 127.0.0.1:7620 自动发现服务",
				SourceRefs: []string{"artifact://" + demoMemRefSHA},
				CreatedAt:  now.Add(-4 * time.Minute).Format(time.RFC3339),
			},
			{
				ID:         "mem-demo-2",
				URI:        "mem://mem-demo-2",
				ProjectID:  projMain,
				SwarmID:    "sw-demo-archived",
				Author:     "coordinator",
				Note:       "回环地址 127.0.0.1 与 localhost 必须绕过 HTTP_PROXY/ALL_PROXY 防止本机 SSE 被代理劫持",
				SourceRefs: []string{"artifact://" + demoSpillSHA},
				CreatedAt:  now.Add(-1 * time.Hour).Format(time.RFC3339),
			},
		},
		artifacts: map[string]BoardArtifactContent{
			demoSpillSHA: {
				SHA256:      demoSpillSHA,
				URI:         "artifact://" + demoSpillSHA,
				ContentType: "text/plain; charset=utf-8",
				Filename:    "audit-report.txt",
				Body:        "# nerv-board 依赖隔离与渲染压测报告（演示归档）\n\n1. 导入闭包检查：零 vnext/、零 internal/、零 pkg/、零 sdk/、零 connectrpc。\n2. 3D 分层合成：Z=0 工作台 + Z=+1 悬浮大卡 + Z=+2 表单，逐层幕布压暗与右下 2×1 投影。\n3. 实测 P99 帧渲染 < 3ms，双路 SSE 180ms 防抖零泄漏。",
			},
			demoDebateSHA: {
				SHA256:      demoDebateSHA,
				URI:         "artifact://" + demoDebateSHA,
				ContentType: "text/markdown; charset=utf-8",
				Filename:    "debate-consensus.md",
				Body:        "# 异构盲评完整合议归档\n\n参评者 claude-reviewer 与 codex-reviewer 独立提交意见后均达成一致：\n- 剥离旧 ConnectRPC 客户端与微操按钮\n- 独立发布极薄入口 cmd/nerv-board\n- 提供零依赖 --demo 离线体验",
			},
			demoSnapshotSHA: {
				SHA256:      demoSnapshotSHA,
				URI:         "artifact://" + demoSnapshotSHA,
				ContentType: "text/plain; charset=utf-8",
				Filename:    "arbiter-snapshot.txt",
				Body:        "Fresh Arbiter 现场快照（演示）：\n已将 worker-0 未提交改动封装至真相包，并移交 worker-r1 基于 nerv-swarm/worker-r1-board 分支继续推进。",
			},
			demoMemRefSHA: {
				SHA256:      demoMemRefSHA,
				URI:         "artifact://" + demoMemRefSHA,
				ContentType: "text/plain; charset=utf-8",
				Filename:    "discovery-spec.txt",
				Body:        "自动发现顺序：\n1. 显式 --addr\n2. 环境变量 NERV_SWARM_ADDR\n3. <NERV_SWARM_DATA_DIR|~/.nerv-swarm>/serve.addr\n4. 回退默认 http://127.0.0.1:7620",
			},
		},
		diffs: map[string]BoardWorktreePatch{
			"sw-demo-main/worker-r1": {
				BaseCommit: "d211c6b0f1e2",
				Dirty:      true,
				Patch: strings.Join([]string{
					"diff --git a/cmd/nerv-board/main.go b/cmd/nerv-board/main.go",
					"--- /dev/null",
					"+++ b/cmd/nerv-board/main.go",
					"@@ -0,0 +1,16 @@",
					"+// Command nerv-board 是 nerv-swarm 的 3D 分层玻璃终端观察窗独立入口。",
					"+package main",
					"+",
					"+import (",
					"+    \"context\"",
					"+    \"os\"",
					"+    clitui \"github.com/lose4578/nerv-swarm/clients/cli-tui\"",
					"+)",
					"+",
					"+func main() {",
					"+    os.Exit(clitui.Run(context.Background(), os.Args[1:], clitui.StdIO()))",
					"+}",
					"diff --git a/clients/cli-tui/tui_backend_vnext.go b/clients/cli-tui/tui_backend_vnext.go",
					"--- a/clients/cli-tui/tui_backend_vnext.go",
					"+++ b/clients/cli-tui/tui_backend_vnext.go",
					"@@ -26,7 +26,7 @@ const (",
					"-    vnextServeAddrEnv     = \"NERV_ADDR\"",
					"+    vnextServeAddrEnv     = \"NERV_SWARM_ADDR\"",
				}, "\n"),
			},
		},
	}
}

// FetchSnapshot 返回内存演示快照（含 Demo=true 标识）。
func (d *DemoBackend) FetchSnapshot(_ context.Context, swarmID, cwd string) (BoardSnapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	normCWD := normalizeMatchPath(cwd)
	swarms := slices.Clone(d.swarms)
	agents := slices.Clone(d.agents)
	nodes := slices.Clone(d.nodes)

	projects := aggregateBoardProjects(nil, swarms, agents, normCWD)
	snap := BoardSnapshot{
		Demo:      true,
		NodeID:    "node-local",
		Nodes:     nodes,
		Swarms:    swarms,
		Projects:  projects,
		Agents:    agents,
		UpdatedAt: d.nowFn().UTC().Format(time.RFC3339),
	}

	selectedID := strings.TrimSpace(swarmID)
	if selectedID == "" {
		selectedID = defaultBoardSwarmID(snap)
	}
	snap.SelectedSwarmID = selectedID
	snap.Messages = slices.Clone(d.messages[selectedID])
	snap.Debates = slices.Clone(d.debates[selectedID])
	snap.ArbiterRecords = slices.Clone(d.arbiters[selectedID])
	snap.Escalations = slices.Clone(d.escalations[selectedID])
	for _, sw := range swarms {
		if sw.SwarmID == selectedID {
			snap.Head = sw.Head
			for _, m := range d.memories {
				if m.ProjectID == sw.ProjectID {
					snap.MemoryEntries = append(snap.MemoryEntries, m)
				}
			}
			for i := range snap.Projects {
				if snap.Projects[i].ProjectID == sw.ProjectID {
					snap.Projects[i].MemoryCount = len(snap.MemoryEntries)
				}
			}
			break
		}
	}

	snap.Summary.SwarmsTotal = len(swarms)
	snap.Summary.NodesTotal = len(nodes)
	for _, nd := range nodes {
		if nd.Online {
			snap.Summary.NodesOnline++
		}
	}
	for _, sw := range swarms {
		snap.Summary.PendingEscalations += sw.PendingEscalations
	}
	for _, ag := range agents {
		switch strings.ToLower(ag.State) {
		case "working", "running":
			snap.Summary.WorkingAgents++
			snap.Summary.LiveAgents++
		case "waiting":
			snap.Summary.WaitingAgents++
			snap.Summary.LiveAgents++
		case "stopped", "killed", "dead":
			snap.Summary.DeadAgents++
		default:
			snap.Summary.LiveAgents++
		}
	}
	return snap, nil
}

// SearchMemory 在内存演示活记忆中按子串检索。
func (d *DemoBackend) SearchMemory(_ context.Context, projectID, query string, limit int) ([]BoardMemoryEntry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q := strings.ToLower(strings.TrimSpace(query))
	var out []BoardMemoryEntry
	for _, m := range d.memories {
		if projectID != "" && m.ProjectID != projectID {
			continue
		}
		if q != "" && !strings.Contains(strings.ToLower(m.Note+" "+m.Author+" "+m.URI), q) {
			continue
		}
		out = append(out, m)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// GetArtifact 返回演示对象柜中的原文内容。
func (d *DemoBackend) GetArtifact(_ context.Context, uriOrSHA string) (BoardArtifactContent, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sha := strings.TrimPrefix(strings.TrimSpace(uriOrSHA), "artifact://")
	if art, ok := d.artifacts[sha]; ok {
		art.Size = int64(len(art.Body))
		return art, nil
	}
	return BoardArtifactContent{}, fmt.Errorf("演示对象柜中不存在 %s", uriOrSHA)
}

// GetWorktreeDiff 返回演示工作树 Unified Diff。
func (d *DemoBackend) GetWorktreeDiff(_ context.Context, swarmID, agentName, _ string) (BoardWorktreePatch, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if patch, ok := d.diffs[swarmID+"/"+agentName]; ok {
		return patch, nil
	}
	return BoardWorktreePatch{BaseCommit: "d211c6b0"}, nil
}

// StartSwarm 在内存中发起一个新演示蜂群。
func (d *DemoBackend) StartSwarm(_ context.Context, workDir, title string) (BoardSwarmItem, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.nextSwarm++
	dir := normalizeMatchPath(workDir)
	if dir == "" {
		dir = d.workMain
	}
	id := fmt.Sprintf("sw-demo-new-%d", d.nextSwarm)
	sw := BoardSwarmItem{
		SwarmID:       id,
		ProjectID:     vnextProjectIDForWorkDir(dir),
		ProjectName:   vnextProjectNameForWorkDir(dir),
		Title:         firstNonEmpty(title, "演示新建蜂群"),
		Status:        "active",
		WorkDir:       dir,
		OwnerID:       "demo",
		WaitingAgents: 1,
		RepoPaths:     []string{dir},
		UpdatedAt:     d.nowFn().UTC().Format(time.RFC3339),
	}
	d.swarms = append([]BoardSwarmItem{sw}, d.swarms...)
	d.agents = append(d.agents, BoardAgentItem{
		AgentID:   "ag-" + id + "-coord",
		SwarmID:   id,
		Name:      "coordinator",
		Role:      "coordinator",
		Harness:   "claude",
		Model:     "opus-4-1",
		NodeID:    "node-local",
		State:     "waiting",
		Workspace: "inherit",
		WorkDir:   dir,
		Footprint: &BoardContextFootprint{OwnedScope: "orchestration", AgeTurns: 1, Badge: "FRESH"},
	})
	return sw, nil
}

// StopSwarm 在内存中将指定演示蜂群标记为 stopped。
func (d *DemoBackend) StopSwarm(_ context.Context, swarmID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range d.swarms {
		if d.swarms[i].SwarmID == swarmID {
			d.swarms[i].Status = "stopped"
			d.swarms[i].WorkingAgents = 0
			d.swarms[i].WaitingAgents = 0
			d.swarms[i].PendingEscalations = 0
			for j := range d.agents {
				if d.agents[j].SwarmID == swarmID {
					d.agents[j].State = "stopped"
				}
			}
			return nil
		}
	}
	return fmt.Errorf("演示蜂群 %s 不存在", swarmID)
}

// SendChat 在内存中向演示蜂群追加人类主对话并自动消解旧升级红点。
func (d *DemoBackend) SendChat(_ context.Context, swarmID, text string, refs []string) (BoardMessageItem, int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.nowFn().UTC().Format(time.RFC3339)
	seq := uint64(len(d.messages[swarmID]) + 1)
	msg := BoardMessageItem{
		Seq:       seq,
		Channel:   "main",
		From:      "human",
		Intent:    "MESSAGE",
		Mentions:  []string{"coordinator"},
		Body:      text,
		RefURIs:   slices.Clone(refs),
		CreatedAt: now,
	}
	d.messages[swarmID] = append(d.messages[swarmID], msg)
	for i := range d.escalations[swarmID] {
		d.escalations[swarmID][i].Resolved = true
		d.escalations[swarmID][i].ResolvedAt = now
	}
	for i := range d.swarms {
		if d.swarms[i].SwarmID == swarmID {
			d.swarms[i].PendingEscalations = 0
			d.swarms[i].Head = int64(seq)
			d.swarms[i].UpdatedAt = now
		}
	}
	return msg, int64(seq), nil
}

// StartStream 在离线演示模式下无需真实网络连接，返回 nil。
func (d *DemoBackend) StartStream(_ context.Context, _ func(any)) BoardStream { return nil }
