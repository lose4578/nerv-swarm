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
	mu           sync.Mutex
	nowFn        func() time.Time
	workMain     string
	workDocs     string
	swarms       []BoardSwarmItem
	agents       []BoardAgentItem
	messages     map[string][]BoardMessageItem
	debates      map[string][]BoardDebate
	rooms        map[string][]BoardRoom
	roomMessages map[string][]BoardRoomMessage
	arbiters     map[string][]BoardArbiterRecord
	escalations  map[string][]BoardArbiterEscalation
	memories     []BoardMemoryEntry
	forumThreads []BoardForumThread
	forumReplies map[string][]BoardForumReply
	artifacts    map[string]BoardArtifactContent
	diffs        map[string]BoardWorktreePatch
	nodes        []BoardNodeItem
	nextSwarm    int
	nextRoom     int
	nextThread   int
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
				PendingEscalations: 2,
				Usage: &UsageSummary{
					Turns:                24,
					UsageReportedTurns:   18,
					BillableInputTokens:  23800,
					BillableOutputTokens: 6670,
					CacheReadTokens:      116600,
					CacheWriteTokens:     9500,
					KnownCostUSD:         0.363,
					CostKnownTurns:       12,
					CostUnknownTurns:     12,
					TotalDurationMs:      85600,
					AvgDurationMs:        3566,
					UsageCoverage:        "partial",
				},
				Head:       3,
				RepoPaths:  []string{workMain},
				CWDMatched: true,
				UpdatedAt:  now.Format(time.RFC3339),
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
				Usage: &UsageSummary{
					Turns:                8,
					UsageReportedTurns:   8,
					BillableInputTokens:  9400,
					BillableOutputTokens: 2800,
					CacheReadTokens:      31000,
					CacheWriteTokens:     2600,
					KnownCostUSD:         0.168,
					CostKnownTurns:       8,
					CostUnknownTurns:     0,
					TotalDurationMs:      29600,
					AvgDurationMs:        3700,
					UsageCoverage:        "full",
				},
				Head:       2,
				RepoPaths:  []string{workMain},
				CWDMatched: true,
				UpdatedAt:  now.Add(-2 * time.Hour).Format(time.RFC3339),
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
				Usage: &UsageSummary{
					Turns:                2,
					UsageReportedTurns:   2,
					BillableInputTokens:  2100,
					BillableOutputTokens: 740,
					CacheReadTokens:      12400,
					CacheWriteTokens:     1200,
					KnownCostUSD:         0.042,
					CostKnownTurns:       2,
					CostUnknownTurns:     0,
					TotalDurationMs:      5400,
					AvgDurationMs:        2700,
					UsageCoverage:        "full",
				},
				Head:      1,
				RepoPaths: []string{workDocs},
				UpdatedAt: now.Add(-15 * time.Minute).Format(time.RFC3339),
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
				HolderUDS: "/tmp/nerv-swarm/holders/ag-demo-coord.sock",
				Brief:     "统筹 nerv-swarm 玻璃观察窗拆分与端到端回归",
				Footprint: &BoardContextFootprint{
					OwnedScope:     "orchestration",
					ActiveChannels: []string{"main"},
					AgeTurns:       4,
					ErrorStreak:    0,
					LastProgressAt: now.Add(-1 * time.Minute).Format(time.RFC3339),
					Badge:          "FRESH",
				},
				Usage: &UsageSummary{
					Turns:                4,
					UsageReportedTurns:   4,
					BillableInputTokens:  6200,
					BillableOutputTokens: 1850,
					CacheReadTokens:      48200,
					CacheWriteTokens:     4100,
					KnownCostUSD:         0.148,
					CostKnownTurns:       4,
					CostUnknownTurns:     0,
					TotalDurationMs:      18400,
					AvgDurationMs:        4600,
					UsageCoverage:        "full",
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
				HolderUDS:      "/tmp/nerv-swarm/holders/ag-demo-worker.sock",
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
				Usage: &UsageSummary{
					Turns:                12,
					UsageReportedTurns:   12,
					BillableInputTokens:  14800,
					BillableOutputTokens: 3900,
					CacheReadTokens:      62000,
					CacheWriteTokens:     5400,
					KnownCostUSD:         0.215,
					CostKnownTurns:       8,
					CostUnknownTurns:     4,
					TotalDurationMs:      46800,
					AvgDurationMs:        3900,
					UsageCoverage:        "full",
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
				Usage: &UsageSummary{
					Turns:              6,
					UsageReportedTurns: 0,
					CostKnownTurns:     0,
					CostUnknownTurns:   6,
					TotalDurationMs:    14200,
					AvgDurationMs:      2366,
					UsageCoverage:      "none",
				},
			},
			{
				AgentID:    "ag-demo-researcher",
				SwarmID:    "sw-demo-main",
				Name:       "researcher",
				Role:       "worker",
				Harness:    "opencode",
				Model:      "deepseek-r1",
				NodeID:     "node-gpu-01",
				State:      "stopped",
				ParentName: "coordinator",
				Depth:      1,
				Workspace:  "inherit",
				WorkDir:    workMain,
				SessionID:  "sess-demo-researcher",
				HolderUDS:  "/tmp/nerv-swarm/holders/ag-demo-researcher.sock",
				Brief:      "负责回环代理压测调研（已暂停，随时可复活续跑）",
				Footprint: &BoardContextFootprint{
					OwnedScope:     "benchmarks",
					ActiveChannels: []string{"main"},
					AgeTurns:       2,
					ErrorStreak:    0,
					LastProgressAt: now.Add(-8 * time.Minute).Format(time.RFC3339),
					Badge:          "FRESH",
				},
				Usage: &UsageSummary{
					Turns:                2,
					UsageReportedTurns:   2,
					BillableInputTokens:  2800,
					BillableOutputTokens: 920,
					CacheReadTokens:      6400,
					KnownCostUSD:         0,
					CostKnownTurns:       0,
					CostUnknownTurns:     2,
					TotalDurationMs:      6200,
					AvgDurationMs:        3100,
					UsageCoverage:        "full",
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
				Usage: &UsageSummary{
					Turns:                2,
					UsageReportedTurns:   2,
					BillableInputTokens:  2100,
					BillableOutputTokens: 740,
					CacheReadTokens:      12400,
					CacheWriteTokens:     1200,
					KnownCostUSD:         0.042,
					CostKnownTurns:       2,
					CostUnknownTurns:     0,
					TotalDurationMs:      5400,
					AvgDurationMs:        2700,
					UsageCoverage:        "full",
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
		rooms: map[string][]BoardRoom{
			"sw-demo-main": {
				{
					ID:           "room-demo-open",
					SwarmID:      "sw-demo-main",
					OwnerID:      "demo",
					Topic:        "会议室与论坛人类异步参与体验评审",
					Mode:         "open",
					Status:       "open",
					CreatedBy:    "human",
					AuthorType:   "human",
					MessageCount: 3,
					CreatedAt:    now.Add(-10 * time.Minute).Format(time.RFC3339),
					UpdatedAt:    now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:           "room-demo-blind",
					SwarmID:      "sw-demo-main",
					OwnerID:      "demo",
					Topic:        "终端观察窗是否应独立为纯标准库 HTTP+SSE 的 nerv-board 二进制",
					Mode:         "blind",
					Status:       "closed",
					CreatedBy:    "coordinator",
					AuthorType:   "agent",
					DebateID:     "deb-demo-1",
					Summary:      "两家异构模型盲评一致支持独立 nerv-board + 离线 --demo + 自动发现 ~/.nerv-swarm/serve.addr。",
					ResultURI:    "artifact://" + demoDebateSHA,
					MessageCount: 3,
					CreatedAt:    now.Add(-8 * time.Minute).Format(time.RFC3339),
					UpdatedAt:    now.Add(-4 * time.Minute).Format(time.RFC3339),
					ClosedAt:     now.Add(-4 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		roomMessages: map[string][]BoardRoomMessage{
			"room-demo-open": {
				{
					ID:         "rmsg-demo-1",
					RoomID:     "room-demo-open",
					SwarmID:    "sw-demo-main",
					Seq:        1,
					Author:     "human",
					AuthorType: "human",
					Body:       "@coordinator 希望会议室支持人类随时异步发言且不打断运行中的 worker，论坛沉淀跨蜂群提案与踩坑。",
					Mentions:   []string{"coordinator"},
					CreatedAt:  now.Add(-9 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:         "rmsg-demo-2",
					RoomID:     "room-demo-open",
					SwarmID:    "sw-demo-main",
					Seq:        2,
					Author:     "coordinator",
					AuthorType: "agent",
					Harness:    "claude",
					Model:      "opus-4-1",
					Body:       "收到！已将会议室与论坛统一走轻量 REST + SSE 增量推送，正文中 @name 仅做异步轻提醒，零阻塞主流程。",
					ReplyToSeq: 1,
					CreatedAt:  now.Add(-6 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:          "rmsg-demo-3",
					RoomID:      "room-demo-open",
					SwarmID:     "sw-demo-main",
					Seq:         3,
					Author:      "worker-r1",
					AuthorType:  "agent",
					Harness:     "codex",
					Model:       "gpt-5.4",
					Body:        "已补齐完整渲染压测与 3D 悬浮层隔离验收记录，完整报告已归档，按 v 可直接展开全文。",
					ArtifactURI: "artifact://" + demoSpillSHA,
					Refs:        []string{"artifact://" + demoSpillSHA},
					CreatedAt:   now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
			"room-demo-blind": {
				{
					ID:         "rmsg-blind-1",
					RoomID:     "room-demo-blind",
					SwarmID:    "sw-demo-main",
					Seq:        1,
					Author:     "claude-reviewer",
					AuthorType: "agent",
					Harness:    "claude",
					Model:      "opus-4-1",
					Round:      1,
					Body:       "完全赞成独立 nerv-board，彻底斩断 ConnectRPC 与 protobuf 依赖，开源体验立即可跑 --demo。",
					CreatedAt:  now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:         "rmsg-blind-2",
					RoomID:     "room-demo-blind",
					SwarmID:    "sw-demo-main",
					Seq:        2,
					Author:     "codex-reviewer",
					AuthorType: "agent",
					Harness:    "codex",
					Model:      "gpt-5.4",
					Round:      1,
					Body:       "赞成解耦，并建议默认探测 ~/.nerv-swarm/serve.addr，支持 --overlay 直达任意 Z=+1 悬浮卡。",
					CreatedAt:  now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:         "rmsg-blind-3",
					RoomID:     "room-demo-blind",
					SwarmID:    "sw-demo-main",
					Seq:        3,
					Author:     "human",
					AuthorType: "human",
					Body:       "同意两位盲评结论，按此方案推进并沉淀为项目 ADR 帖子。",
					CreatedAt:  now.Add(-4 * time.Minute).Format(time.RFC3339),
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
					Question:     "演示升级 #1：是否批准合并 worker-r1 的 nerv-board 交付分支？（Enter 回复并消解，或按 r 直接标记已处理）",
					Reason:       "发布前需人类确认开源默认配置目录为 ~/.nerv-swarm",
					ArtifactRefs: []string{"artifact://" + demoSnapshotSHA},
					Resolved:     false,
					CreatedAt:    now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:           "esc-demo-2",
					SwarmID:      "sw-demo-main",
					SliceID:      "slice-bench",
					TargetAgent:  "researcher",
					EscalatedTo:  "human",
					Question:     "演示升级 #2：是否复活 stopped 成员 researcher 补充代理绕过压测？（按 r 逐条消解，不影响其他升级项）",
					Reason:       "researcher 已暂停但保留 Holder 保活通道，等待人类拍板是否续跑",
					ArtifactRefs: []string{"artifact://" + demoMemRefSHA},
					Resolved:     false,
					CreatedAt:    now.Add(-5 * time.Minute).Format(time.RFC3339),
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
		forumThreads: []BoardForumThread{
			{
				ID:          "th-demo-1",
				ProjectID:   projMain,
				SwarmID:     "sw-demo-main",
				OwnerID:     "demo",
				Category:    "adr",
				Title:       "ADR-01: nerv-board 纯标准库 HTTP+SSE 无头边界契约",
				Body:        "确立 clients/cli-tui 严禁导入 vnext/、internal/、pkg/ 与 connectrpc，统一走 REST + 双路 SSE，保持 --demo 离线即开即用。",
				ArtifactURI: "artifact://" + demoSpillSHA,
				Author:      "coordinator",
				AuthorType:  "agent",
				Status:      "pinned",
				Tags:        []string{"architecture", "tui"},
				Refs:        []string{"artifact://" + demoSpillSHA},
				ReplyCount:  2,
				CreatedAt:   now.Add(-25 * time.Minute).Format(time.RFC3339),
				UpdatedAt:   now.Add(-3 * time.Minute).Format(time.RFC3339),
			},
			{
				ID:         "th-demo-2",
				ProjectID:  projMain,
				SwarmID:    "sw-demo-main",
				OwnerID:    "demo",
				Category:   "proposal",
				Title:      "提案：会议室与项目论坛采用人类异步 @ 提醒不阻塞运行中 Agent",
				Body:       "人类可在 4 会议室与 F 论坛随时发帖、回帖或置顶结帖，正文携带 @coordinator / @worker 时仅异步入队提醒，避免强行中断当前工具调用。",
				Author:     "human",
				AuthorType: "human",
				Status:     "open",
				Tags:       []string{"collab", "async"},
				ReplyCount: 2,
				CreatedAt:  now.Add(-18 * time.Minute).Format(time.RFC3339),
				UpdatedAt:  now.Add(-5 * time.Minute).Format(time.RFC3339),
			},
			{
				ID:         "th-demo-3",
				ProjectID:  projMain,
				SwarmID:    "sw-demo-archived",
				OwnerID:    "demo",
				Category:   "pitfall",
				Title:      "踩坑记录：本机 socks5 代理环境变量劫持 127.0.0.1 SSE 长连接",
				Body:       "当宿主机开启 ALL_PROXY=socks5:// 时，默认 http.Transport 会把 127.0.0.1 也送进代理导致 SSE 挂死。必须在自定义 Transport.Proxy 中对回环地址返回 nil。",
				Author:     "worker-r1",
				AuthorType: "agent",
				Status:     "resolved",
				Tags:       []string{"network", "sse"},
				Refs:       []string{"artifact://" + demoMemRefSHA},
				ReplyCount: 1,
				CreatedAt:  now.Add(-50 * time.Minute).Format(time.RFC3339),
				UpdatedAt:  now.Add(-40 * time.Minute).Format(time.RFC3339),
			},
		},
		forumReplies: map[string][]BoardForumReply{
			"th-demo-1": {
				{
					ID:         "frp-demo-1",
					ThreadID:   "th-demo-1",
					Seq:        1,
					Author:     "human",
					AuthorType: "human",
					Body:       "赞成，这份无头隔离契约要配合 archtest 持续死守，同时 @worker-r1 记得把会议室与论坛也纳入 --demo 体验。",
					Mentions:   []string{"worker-r1"},
					CreatedAt:  now.Add(-12 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:          "frp-demo-2",
					ThreadID:    "th-demo-1",
					Seq:         2,
					Author:      "worker-r1",
					AuthorType:  "agent",
					Body:        "已落实！完整依赖审计与渲染指标附在归档中，按 v 可直接展开阅读。",
					ArtifactURI: "artifact://" + demoSpillSHA,
					Refs:        []string{"artifact://" + demoSpillSHA},
					CreatedAt:   now.Add(-3 * time.Minute).Format(time.RFC3339),
				},
			},
			"th-demo-2": {
				{
					ID:         "frp-demo-3",
					ThreadID:   "th-demo-2",
					Seq:        1,
					Author:     "coordinator",
					AuthorType: "agent",
					Body:       "同意！异步回帖搭配 event: room / event: forum 的 SSE 增量推送，界面保持 ● LIVE 实时刷新。",
					CreatedAt:  now.Add(-9 * time.Minute).Format(time.RFC3339),
				},
				{
					ID:         "frp-demo-4",
					ThreadID:   "th-demo-2",
					Seq:        2,
					Author:     "human",
					AuthorType: "human",
					Body:       "很棒，@coordinator 可以在 F 浮层里按 p 轮换置顶或已解决状态。",
					Mentions:   []string{"coordinator"},
					CreatedAt:  now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
			},
			"th-demo-3": {
				{
					ID:         "frp-demo-5",
					ThreadID:   "th-demo-3",
					Seq:        1,
					Author:     "verifier",
					AuthorType: "agent",
					Body:       "已通过 TestVNextBackendRESTAndLoopbackProxyBypass 回归验证，标记为已解决。",
					CreatedAt:  now.Add(-40 * time.Minute).Format(time.RFC3339),
				},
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
	for i := range swarms {
		swarms[i].Usage = cloneUsageSummary(swarms[i].Usage)
	}
	agents := slices.Clone(d.agents)
	for i := range agents {
		agents[i].Usage = cloneUsageSummary(agents[i].Usage)
	}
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
	snap.Rooms = slices.Clone(d.rooms[selectedID])
	sortBoardRooms(snap.Rooms)
	snap.ArbiterRecords = slices.Clone(d.arbiters[selectedID])
	snap.Escalations = slices.Clone(d.escalations[selectedID])
	for _, sw := range swarms {
		if sw.SwarmID == selectedID {
			snap.Head = sw.Head
			snap.Usage = cloneUsageSummary(sw.Usage)
			for _, m := range d.memories {
				if m.ProjectID == sw.ProjectID {
					snap.MemoryEntries = append(snap.MemoryEntries, m)
				}
			}
			for _, th := range d.forumThreads {
				if th.ProjectID == sw.ProjectID {
					snap.ForumThreads = append(snap.ForumThreads, th)
				}
			}
			sortBoardForumThreads(snap.ForumThreads)
			for i := range snap.Projects {
				if snap.Projects[i].ProjectID == sw.ProjectID {
					snap.Projects[i].MemoryCount = len(snap.MemoryEntries)
					snap.Projects[i].ForumCount = len(snap.ForumThreads)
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

// SendChat 在内存中向演示蜂群追加人类主对话；仅当显式指定 resolveEscalationIDs 时定向消解对应升级项。
func (d *DemoBackend) SendChat(_ context.Context, swarmID, text string, refs []string, resolveEscalationIDs ...string) (BoardMessageItem, int64, error) {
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
	if len(resolveEscalationIDs) > 0 {
		want := make(map[string]struct{}, len(resolveEscalationIDs))
		for _, id := range resolveEscalationIDs {
			if clean := strings.TrimSpace(id); clean != "" {
				want[clean] = struct{}{}
			}
		}
		for i := range d.escalations[swarmID] {
			if _, ok := want[d.escalations[swarmID][i].ID]; ok && !d.escalations[swarmID][i].Resolved {
				d.escalations[swarmID][i].Resolved = true
				d.escalations[swarmID][i].ResolvedAt = now
			}
		}
	}
	pending := d.countDemoPendingLocked(swarmID)
	for i := range d.swarms {
		if d.swarms[i].SwarmID == swarmID {
			d.swarms[i].PendingEscalations = pending
			d.swarms[i].Head = int64(seq)
			d.swarms[i].UpdatedAt = now
		}
	}
	return msg, int64(seq), nil
}

// ResolveEscalation 在内存中逐条标记指定演示升级事项为已处理（幂等）。
func (d *DemoBackend) ResolveEscalation(_ context.Context, swarmID, escID string) (BoardResolveEscalationResult, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sid := strings.TrimSpace(swarmID)
	eid := strings.TrimSpace(escID)
	if sid == "" || eid == "" {
		return BoardResolveEscalationResult{}, fmt.Errorf("swarm_id 与 esc_id 不能为空")
	}
	escs := d.escalations[sid]
	for i := range escs {
		if escs[i].ID != eid {
			continue
		}
		resolvedCount := 0
		if !escs[i].Resolved {
			now := d.nowFn().UTC().Format(time.RFC3339)
			escs[i].Resolved = true
			escs[i].ResolvedAt = now
			resolvedCount = 1
			pending := d.countDemoPendingLocked(sid)
			for j := range d.swarms {
				if d.swarms[j].SwarmID == sid {
					d.swarms[j].PendingEscalations = pending
					d.swarms[j].UpdatedAt = now
					break
				}
			}
		}
		return BoardResolveEscalationResult{
			SwarmID:       sid,
			EscalationID:  eid,
			ResolvedCount: resolvedCount,
			Escalation:    escs[i],
		}, nil
	}
	return BoardResolveEscalationResult{}, fmt.Errorf("演示升级事项 %s 不存在", eid)
}

func (d *DemoBackend) countDemoPendingLocked(swarmID string) int {
	n := 0
	for _, esc := range d.escalations[swarmID] {
		if !esc.Resolved {
			n++
		}
	}
	return n
}

// StartStream 在离线演示模式下无需真实网络连接，返回 nil。
func (d *DemoBackend) StartStream(_ context.Context, _ func(any)) BoardStream { return nil }

// ListRooms 返回内存中指定演示蜂群的会议室列表。
func (d *DemoBackend) ListRooms(_ context.Context, swarmID string) ([]BoardRoom, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := slices.Clone(d.rooms[swarmID])
	sortBoardRooms(out)
	return out, nil
}

// CreateRoom 在内存中异步创建一个演示会议室（支持 open 讨论与 blind 盲评）。
func (d *DemoBackend) CreateRoom(_ context.Context, req CreateRoomRequest) (BoardRoom, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sid := strings.TrimSpace(req.SwarmID)
	topic := strings.TrimSpace(req.Topic)
	if sid == "" || topic == "" {
		return BoardRoom{}, fmt.Errorf("swarm_id 与议题不能为空")
	}
	d.nextRoom++
	now := d.nowFn().UTC().Format(time.RFC3339)
	author := firstNonEmpty(req.Author, "human")
	authorType := "agent"
	if strings.EqualFold(author, "human") {
		authorType = "human"
	}
	rm := BoardRoom{
		ID:           fmt.Sprintf("room-demo-new-%d", d.nextRoom),
		SwarmID:      sid,
		OwnerID:      "demo",
		Topic:        topic,
		Mode:         firstNonEmpty(req.Mode, "open"),
		Status:       "open",
		CreatedBy:    author,
		AuthorType:   authorType,
		MessageCount: 0,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	d.rooms[sid] = append([]BoardRoom{rm}, d.rooms[sid]...)
	return rm, nil
}

// GetRoom 返回内存中指定演示会议室的详情、讨论流及关联盲评立场。
func (d *DemoBackend) GetRoom(_ context.Context, roomID string, since uint64, limit int) (BoardRoomDetail, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var found *BoardRoom
	for sid := range d.rooms {
		for i := range d.rooms[sid] {
			if d.rooms[sid][i].ID == roomID {
				cp := d.rooms[sid][i]
				found = &cp
				break
			}
		}
		if found != nil {
			break
		}
	}
	if found == nil {
		return BoardRoomDetail{}, fmt.Errorf("演示会议室 %s 不存在", roomID)
	}
	all := d.roomMessages[roomID]
	var head uint64
	if len(all) > 0 {
		head = all[len(all)-1].Seq
	}
	var msgs []BoardRoomMessage
	for _, m := range all {
		if m.Seq > since {
			msgs = append(msgs, m)
			if limit > 0 && len(msgs) >= limit {
				break
			}
		}
	}
	detail := BoardRoomDetail{
		Room:     *found,
		Messages: msgs,
		Head:     head,
	}
	if found.DebateID != "" {
		for _, db := range d.debates[found.SwarmID] {
			if db.ID == found.DebateID {
				cp := db
				detail.Debate = &cp
				break
			}
		}
	}
	return detail, nil
}

// PostRoomMessage 在内存演示会议室追加一条异步发言。
func (d *DemoBackend) PostRoomMessage(_ context.Context, roomID string, req PostRoomMessageRequest) (BoardRoomMessage, uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return BoardRoomMessage{}, 0, fmt.Errorf("会议室发言正文不能为空")
	}
	for sid := range d.rooms {
		for i := range d.rooms[sid] {
			if d.rooms[sid][i].ID == roomID {
				if strings.EqualFold(d.rooms[sid][i].Status, "closed") {
					return BoardRoomMessage{}, 0, fmt.Errorf("会议室 %s 已关闭", roomID)
				}
				now := d.nowFn().UTC().Format(time.RFC3339)
				seq := uint64(len(d.roomMessages[roomID]) + 1)
				author := firstNonEmpty(req.Author, "human")
				authorType := "agent"
				if strings.EqualFold(author, "human") {
					authorType = "human"
				}
				msg := BoardRoomMessage{
					ID:         fmt.Sprintf("rmsg-%s-%d", roomID, seq),
					RoomID:     roomID,
					SwarmID:    sid,
					Seq:        seq,
					Author:     author,
					AuthorType: authorType,
					Body:       text,
					Refs:       slices.Clone(req.Refs),
					Mentions:   extractDemoMentions(text),
					ReplyToSeq: req.ReplyToSeq,
					CreatedAt:  now,
				}
				d.roomMessages[roomID] = append(d.roomMessages[roomID], msg)
				d.rooms[sid][i].MessageCount = len(d.roomMessages[roomID])
				d.rooms[sid][i].UpdatedAt = now
				return msg, seq, nil
			}
		}
	}
	return BoardRoomMessage{}, 0, fmt.Errorf("演示会议室 %s 不存在", roomID)
}

// CloseRoom 在内存中关闭指定演示会议室。
func (d *DemoBackend) CloseRoom(_ context.Context, roomID, summary string) (BoardRoom, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for sid := range d.rooms {
		for i := range d.rooms[sid] {
			if d.rooms[sid][i].ID == roomID {
				now := d.nowFn().UTC().Format(time.RFC3339)
				d.rooms[sid][i].Status = "closed"
				if s := strings.TrimSpace(summary); s != "" {
					d.rooms[sid][i].Summary = s
				}
				d.rooms[sid][i].ClosedAt = now
				d.rooms[sid][i].UpdatedAt = now
				return d.rooms[sid][i], nil
			}
		}
	}
	return BoardRoom{}, fmt.Errorf("演示会议室 %s 不存在", roomID)
}

// ListForumThreads 在内存演示论坛中按项目、关键词、分类与状态检索帖子。
func (d *DemoBackend) ListForumThreads(_ context.Context, q ListForumThreadsQuery) ([]BoardForumThread, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kw := strings.ToLower(strings.TrimSpace(q.Query))
	var out []BoardForumThread
	for _, th := range d.forumThreads {
		if q.ProjectID != "" && th.ProjectID != q.ProjectID {
			continue
		}
		if q.Category != "" && !strings.EqualFold(th.Category, q.Category) {
			continue
		}
		if q.Status != "" && !strings.EqualFold(th.Status, q.Status) {
			continue
		}
		if kw != "" {
			hay := strings.ToLower(th.Title + " " + th.Body + " " + th.Author + " " + th.Category + " " + strings.Join(th.Tags, " "))
			if !strings.Contains(hay, kw) {
				continue
			}
		}
		out = append(out, th)
	}
	sortBoardForumThreads(out)
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

// CreateForumThread 在内存演示论坛中发布一条新帖。
func (d *DemoBackend) CreateForumThread(_ context.Context, req CreateForumThreadRequest) (BoardForumThread, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	title := strings.TrimSpace(req.Title)
	body := strings.TrimSpace(req.Body)
	if title == "" || body == "" {
		return BoardForumThread{}, fmt.Errorf("帖子标题与正文不能为空")
	}
	d.nextThread++
	now := d.nowFn().UTC().Format(time.RFC3339)
	pid := strings.TrimSpace(req.ProjectID)
	if pid == "" {
		pid = vnextProjectIDForWorkDir(d.workMain)
	}
	author := firstNonEmpty(req.Author, "human")
	authorType := "agent"
	if strings.EqualFold(author, "human") {
		authorType = "human"
	}
	th := BoardForumThread{
		ID:         fmt.Sprintf("th-demo-new-%d", d.nextThread),
		ProjectID:  pid,
		SwarmID:    strings.TrimSpace(req.SwarmID),
		OwnerID:    "demo",
		Category:   firstNonEmpty(req.Category, "discussion"),
		Title:      title,
		Body:       body,
		Author:     author,
		AuthorType: authorType,
		Status:     "open",
		Tags:       slices.Clone(req.Tags),
		Refs:       slices.Clone(req.Refs),
		ReplyCount: 0,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	d.forumThreads = append([]BoardForumThread{th}, d.forumThreads...)
	return th, nil
}

// GetForumThread 返回内存演示论坛帖子的正文与全部异步回帖流。
func (d *DemoBackend) GetForumThread(_ context.Context, threadID string, since uint64, limit int) (BoardForumThreadDetail, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var found *BoardForumThread
	for i := range d.forumThreads {
		if d.forumThreads[i].ID == threadID {
			cp := d.forumThreads[i]
			found = &cp
			break
		}
	}
	if found == nil {
		return BoardForumThreadDetail{}, fmt.Errorf("演示论坛帖子 %s 不存在", threadID)
	}
	all := d.forumReplies[threadID]
	var head uint64
	if len(all) > 0 {
		head = all[len(all)-1].Seq
	}
	var replies []BoardForumReply
	for _, rp := range all {
		if rp.Seq > since {
			replies = append(replies, rp)
			if limit > 0 && len(replies) >= limit {
				break
			}
		}
	}
	return BoardForumThreadDetail{
		Thread:  *found,
		Replies: replies,
		Head:    head,
	}, nil
}

// PostForumReply 在内存演示论坛帖子下追加一条异步回帖。
func (d *DemoBackend) PostForumReply(_ context.Context, threadID string, req PostForumReplyRequest) (BoardForumReply, uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	text := strings.TrimSpace(req.Text)
	if text == "" {
		return BoardForumReply{}, 0, fmt.Errorf("回帖正文不能为空")
	}
	for i := range d.forumThreads {
		if d.forumThreads[i].ID == threadID {
			now := d.nowFn().UTC().Format(time.RFC3339)
			seq := uint64(len(d.forumReplies[threadID]) + 1)
			author := firstNonEmpty(req.Author, "human")
			authorType := "agent"
			if strings.EqualFold(author, "human") {
				authorType = "human"
			}
			rp := BoardForumReply{
				ID:         fmt.Sprintf("frp-%s-%d", threadID, seq),
				ThreadID:   threadID,
				Seq:        seq,
				Author:     author,
				AuthorType: authorType,
				Body:       text,
				Refs:       slices.Clone(req.Refs),
				Mentions:   extractDemoMentions(text),
				CreatedAt:  now,
			}
			d.forumReplies[threadID] = append(d.forumReplies[threadID], rp)
			d.forumThreads[i].ReplyCount = len(d.forumReplies[threadID])
			d.forumThreads[i].UpdatedAt = now
			return rp, seq, nil
		}
	}
	return BoardForumReply{}, 0, fmt.Errorf("演示论坛帖子 %s 不存在", threadID)
}

// UpdateForumThreadStatus 在内存中更新演示论坛帖子状态（open / pinned / resolved）。
func (d *DemoBackend) UpdateForumThreadStatus(_ context.Context, threadID, status string) (BoardForumThread, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	st := strings.ToLower(strings.TrimSpace(status))
	switch st {
	case "open", "pinned", "resolved":
	default:
		return BoardForumThread{}, fmt.Errorf("非法的帖子状态 %q", status)
	}
	for i := range d.forumThreads {
		if d.forumThreads[i].ID == threadID {
			d.forumThreads[i].Status = st
			d.forumThreads[i].UpdatedAt = d.nowFn().UTC().Format(time.RFC3339)
			return d.forumThreads[i], nil
		}
	}
	return BoardForumThread{}, fmt.Errorf("演示论坛帖子 %s 不存在", threadID)
}

func extractDemoMentions(text string) []string {
	var out []string
	for text != "" {
		at := strings.IndexByte(text, '@')
		if at < 0 {
			break
		}
		end := at + 1
		for _, r := range text[at+1:] {
			if !isMentionRune(r) {
				break
			}
			end++
		}
		if end > at+1 {
			name := text[at+1 : end]
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
		text = text[end:]
	}
	return out
}
