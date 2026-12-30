package clitui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	clitui "github.com/lose4578/nerv-swarm/clients/cli-tui"
)

// vnextAPIStub 用真实 httptest.Server 模拟完整的 vnext/api HTTP/JSON + 双路 SSE 契约。
type vnextAPIStub struct {
	mu sync.Mutex

	token string

	now         time.Time
	workDirMain string
	workDirSide string

	swarms       map[string]map[string]any
	agents       map[string][]map[string]any
	messages     map[string][]map[string]any
	debates      map[string][]map[string]any
	rooms        map[string][]map[string]any
	roomMessages map[string][]map[string]any
	arbiters     map[string][]map[string]any
	escalations  map[string][]map[string]any
	artifacts    map[string]stubArtifact
	diffs        map[string]map[string]any
	memories     []map[string]any
	forumThreads []map[string]any
	forumReplies map[string][]map[string]any

	chatCalls            []stubChatCall
	resolveCalls         [][2]string // [swarmID, escID]
	startCalls           []map[string]string
	stopCalls            []string
	memoryQueries        []string
	roomCreateCalls      []map[string]any
	roomMessageCalls     []map[string]any
	roomCloseCalls       []string
	forumQueries         []string
	forumCreateCalls     []map[string]any
	forumReplyCalls      []map[string]any
	forumStatusPatchCall []map[string]string
	sseGlobalConns       int
	sseSwarmConns        []string
	lastEventIDs         []string

	globalSSECh chan string
	swarmSSECh  chan string
}

type stubArtifact struct {
	sha256      string
	contentType string
	filename    string
	body        string
}

type stubChatCall struct {
	swarmID              string
	text                 string
	refs                 []string
	resolveEscalationIDs []string
}

const (
	stubSpillSHA    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	stubDebateSHA   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	stubSnapshotSHA = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	stubMemRefSHA   = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
)

func newVNextAPIStub(token, workDirMain, workDirSide string) *vnextAPIStub {
	now := time.Date(2026, 12, 29, 22, 30, 0, 0, time.UTC)
	fill72 := 0.72
	compact2 := 2

	s := &vnextAPIStub{
		token:       token,
		now:         now,
		workDirMain: workDirMain,
		workDirSide: workDirSide,
		globalSSECh: make(chan string, 16),
		swarmSSECh:  make(chan string, 16),
		swarms: map[string]map[string]any{
			"sw-vnext-1": {
				"id":                  "sw-vnext-1",
				"title":               "TUI 玻璃观察窗接入",
				"work_dir":            workDirMain,
				"project_id":          "project.nervmain",
				"owner_id":            "owner:alice",
				"status":              "active",
				"active_agents":       3,
				"working_agents":      2,
				"waiting_agents":      1,
				"pending_escalations": 1,
				"usage": map[string]any{
					"turns":                  23,
					"usage_reported_turns":   16,
					"billable_input_tokens":  18200,
					"billable_output_tokens": 4100,
					"cache_read_tokens":      54000,
					"cache_write_tokens":     3200,
					"known_cost_usd":         0.192,
					"cost_known_turns":       16,
					"cost_unknown_turns":     7,
					"total_duration_ms":      42600,
					"avg_duration_ms":        1852,
					"usage_coverage":         "partial",
				},
				"head":       4,
				"updated_at": now.Format(time.RFC3339),
			},
			"sw-vnext-old": {
				"id":                  "sw-vnext-old",
				"title":               "历史归档蜂群",
				"work_dir":            workDirMain,
				"project_id":          "project.nervmain",
				"owner_id":            "owner:alice",
				"status":              "stopped",
				"active_agents":       0,
				"working_agents":      0,
				"waiting_agents":      0,
				"pending_escalations": 0,
				"head":                2,
				"updated_at":          now.Add(-2 * time.Hour).Format(time.RFC3339),
			},
			"sw-vnext-side": {
				"id":                  "sw-vnext-side",
				"title":               "副项目文档整理",
				"work_dir":            workDirSide,
				"project_id":          "project.side",
				"owner_id":            "owner:alice",
				"status":              "active",
				"active_agents":       1,
				"working_agents":      0,
				"waiting_agents":      1,
				"pending_escalations": 0,
				"head":                1,
				"updated_at":          now.Add(-10 * time.Minute).Format(time.RFC3339),
			},
		},
		agents: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"id":         "ag-coord",
					"swarm_id":   "sw-vnext-1",
					"name":       "coordinator",
					"role":       "coordinator",
					"state":      "waiting",
					"depth":      0,
					"owner_id":   "owner:alice",
					"node_id":    "node-hub",
					"harness":    "claude",
					"model":      "opus-4-1",
					"effort":     "high",
					"workspace":  "inherit",
					"work_dir":   workDirMain,
					"session_id": "sess-coord",
					"holder_uds": "/tmp/nerv-swarm/holders/ag-coord.sock",
					"brief":      "统筹 vNext 玻璃观察窗研发",
					"footprint": map[string]any{
						"owned_scope":      "orchestration",
						"active_channels":  []string{"main"},
						"age_turns":        4,
						"error_streak":     0,
						"last_progress_at": now.Add(-1 * time.Minute).Format(time.RFC3339),
						"compact_count":    nil, // 诚实表达未知
						"fill_ratio":       nil, // 诚实表达驱动未上报，绝不伪造 0%
						"badge":            "FRESH",
					},
					"usage": map[string]any{
						"turns":                  4,
						"usage_reported_turns":   4,
						"billable_input_tokens":  5200,
						"billable_output_tokens": 1100,
						"cache_read_tokens":      22000,
						"cache_write_tokens":     1200,
						"known_cost_usd":         0.084,
						"cost_known_turns":       4,
						"cost_unknown_turns":     0,
						"total_duration_ms":      11200,
						"avg_duration_ms":        2800,
						"usage_coverage":         "full",
					},
					"created_at": now.Add(-20 * time.Minute).Format(time.RFC3339),
					"updated_at": now.Format(time.RFC3339),
				},
				{
					"id":              "ag-worker-1",
					"swarm_id":        "sw-vnext-1",
					"name":            "worker-r1",
					"role":            "worker",
					"state":           "working",
					"parent_name":     "coordinator",
					"depth":           1,
					"owner_id":        "owner:alice",
					"node_id":         "node-hub",
					"harness":         "codex",
					"model":           "gpt-5.4",
					"effort":          "medium",
					"workspace":       "worktree",
					"work_dir":        filepath.Join(workDirMain, ".wt", "worker-r1"),
					"worktree_branch": "nerv/worker-r1-tui",
					"holder_uds":      "/tmp/nerv-swarm/holders/ag-worker-1.sock",
					"fork_from":       "worker-0",
					"fork_mode":       "ground_truth_handoff",
					"brief":           "实现 vNext HTTP/SSE 后端适配器",
					"footprint": map[string]any{
						"owned_scope":            "clients/cli-tui/",
						"touched_paths":          []string{"clients/cli-tui/tui_backend.go", "clients/cli-tui/tui_backend_vnext.go", "clients/cli-tui/tui_vnext.go", "clients/cli-tui/cmd_board.go", "clients/cli-tui/board_tui.go", "clients/cli-tui/tui_views.go"},
						"active_channels":        []string{"main", "dm:verifier"},
						"age_turns":              12,
						"error_streak":           3,
						"last_error_fingerprint": "compile:undefined-vnextStream",
						"last_progress_at":       now.Add(-3 * time.Minute).Format(time.RFC3339),
						"compact_count":          &compact2,
						"fill_ratio":             &fill72,
						"badge":                  "STALE",
					},
					"worktree_diff": map[string]any{
						"changed_files": []string{
							"clients/cli-tui/tui_backend.go",
							"clients/cli-tui/tui_backend_vnext.go",
							"clients/cli-tui/tui_vnext.go",
						},
						"insertions": 120,
						"deletions":  14,
						"dirty":      true,
					},
					"usage": map[string]any{
						"turns":                  12,
						"usage_reported_turns":   12,
						"billable_input_tokens":  13000,
						"billable_output_tokens": 3000,
						"cache_read_tokens":      32000,
						"cache_write_tokens":     2000,
						"known_cost_usd":         0.108,
						"cost_known_turns":       12,
						"cost_unknown_turns":     0,
						"total_duration_ms":      21400,
						"avg_duration_ms":        1783,
						"usage_coverage":         "full",
					},
					"created_at": now.Add(-15 * time.Minute).Format(time.RFC3339),
					"updated_at": now.Format(time.RFC3339),
				},
				{
					"id":          "ag-verifier",
					"swarm_id":    "sw-vnext-1",
					"name":        "verifier",
					"role":        "verifier",
					"state":       "working",
					"parent_name": "coordinator",
					"depth":       1,
					"owner_id":    "owner:alice",
					"node_id":     "node-leaf-gpu",
					"harness":     "antigravity",
					"model":       "gemini-3-pro",
					"workspace":   "inherit",
					"work_dir":    workDirMain,
					"fork_from":   "coordinator",
					"fork_mode":   "native_session",
					"footprint": map[string]any{
						"owned_scope":   "tests",
						"age_turns":     7,
						"error_streak":  0,
						"compact_count": nil,
						"fill_ratio":    nil,
						"badge":         "WARM",
					},
					"usage": map[string]any{
						"turns":                7,
						"usage_reported_turns": 0,
						"cost_known_turns":     0,
						"cost_unknown_turns":   7,
						"total_duration_ms":    10000,
						"avg_duration_ms":      1428,
						"usage_coverage":       "none",
					},
					"created_at": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"updated_at": now.Format(time.RFC3339),
				},
			},
			"sw-vnext-side": {
				{
					"id":        "ag-side-coord",
					"swarm_id":  "sw-vnext-side",
					"name":      "coordinator",
					"role":      "coordinator",
					"state":     "waiting",
					"depth":     0,
					"owner_id":  "owner:alice",
					"node_id":   "node-leaf-gpu",
					"harness":   "claude",
					"model":     "sonnet-4",
					"workspace": "inherit",
					"work_dir":  workDirSide,
					"footprint": map[string]any{"age_turns": 2, "error_streak": 0, "badge": "FRESH"},
				},
			},
		},
		messages: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"seq":         1,
					"swarm_id":    "sw-vnext-1",
					"channel":     "",
					"sender_name": "coordinator",
					"actor_id":    "ag-coord",
					"owner_id":    "owner:alice",
					"mentions":    []string{"worker-r1"},
					"text":        "@worker-r1 请对接 vnext/api HTTP/JSON 与 SSE",
					"created_at":  now.Add(-12 * time.Minute).Format(time.RFC3339),
				},
				{
					"seq":         2,
					"swarm_id":    "sw-vnext-1",
					"channel":     "dm:verifier",
					"sender_name": "worker-r1",
					"actor_id":    "ag-worker-1",
					"owner_id":    "owner:alice",
					"text":        "私信沟通：已补齐回环免代理与 SSE 断连重连测试",
					"created_at":  now.Add(-8 * time.Minute).Format(time.RFC3339),
				},
				{
					"seq":         3,
					"swarm_id":    "sw-vnext-1",
					"channel":     "",
					"sender_name": "worker-r1",
					"actor_id":    "ag-worker-1",
					"owner_id":    "owner:alice",
					"text":        "完整压测报告已溢出归档",
					"summary":     "压测报告摘要（超过 4KB 已溢出）",
					"spilled_uri": "artifact://" + stubSpillSHA,
					"done":        true,
					"memory_note": "回环地址必须绕过 HTTP_PROXY/socks5，避免本机 API 被代理劫持",
					"created_at":  now.Add(-4 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		debates: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"id":           "deb-1",
					"swarm_id":     "sw-vnext-1",
					"owner_id":     "owner:alice",
					"topic":        "TUI 接入 vnext 是否保持纯标准库 HTTP 零跨仓导入",
					"channel":      "main",
					"blind":        true,
					"rounds":       1,
					"context_refs": []string{"artifact://" + stubSpillSHA},
					"participants": []map[string]any{
						{
							"name":         "claude-reviewer",
							"harness":      "claude",
							"model":        "opus-4-1",
							"effort":       "high",
							"node_id":      "node-hub",
							"round":        1,
							"position":     "强烈赞成纯 Go stdlib HTTP/SSE 适配器，100% 遵守单向防火墙红线。",
							"duration_ms":  14200,
							"submitted_at": now.Add(-6 * time.Minute).Format(time.RFC3339),
						},
						{
							"name":         "codex-reviewer",
							"harness":      "codex",
							"model":        "gpt-5.4",
							"effort":       "medium",
							"node_id":      "node-leaf-gpu",
							"round":        1,
							"position":     "同意解耦方案，并建议在 Transport 中对回环地址显式免代理。",
							"duration_ms":  9800,
							"submitted_at": now.Add(-6 * time.Minute).Format(time.RFC3339),
						},
					},
					"status":       "done",
					"summary":      "两家异构模型达成一致：走纯标准库 HTTP + 回环免代理 + 双路 SSE。",
					"result_uri":   "artifact://" + stubDebateSHA,
					"created_at":   now.Add(-9 * time.Minute).Format(time.RFC3339),
					"updated_at":   now.Add(-5 * time.Minute).Format(time.RFC3339),
					"completed_at": now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
				{
					"id":        "deb-legacy-only",
					"swarm_id":  "sw-vnext-1",
					"owner_id":  "owner:alice",
					"topic":     "兼容旧版无关联会议室的独立盲评记录",
					"channel":   "main",
					"blind":     true,
					"rounds":    1,
					"status":    "done",
					"summary":   "旧版无 room 关联的 debate 仍可在 4 会议室兜底查看。",
					"result_uri": "artifact://" + stubDebateSHA,
					"participants": []map[string]any{
						{
							"name":     "legacy-reviewer",
							"harness":  "claude",
							"model":    "sonnet-4",
							"round":    1,
							"position": "兜底展示兼容旧版数据。",
						},
					},
					"created_at":   now.Add(-30 * time.Minute).Format(time.RFC3339),
					"updated_at":   now.Add(-28 * time.Minute).Format(time.RFC3339),
					"completed_at": now.Add(-28 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		rooms: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"id":            "room-open-1",
					"swarm_id":      "sw-vnext-1",
					"owner_id":      "owner:alice",
					"topic":         "人机异步讨论：会议室与论坛协议对齐",
					"mode":          "open",
					"status":        "open",
					"created_by":    "human",
					"author_type":   "human",
					"message_count": 2,
					"created_at":    now.Add(-11 * time.Minute).Format(time.RFC3339),
					"updated_at":    now.Add(-3 * time.Minute).Format(time.RFC3339),
				},
				{
					"id":            "room-blind-1",
					"swarm_id":      "sw-vnext-1",
					"owner_id":      "owner:alice",
					"topic":         "TUI 接入 vnext 是否保持纯标准库 HTTP 零跨仓导入",
					"mode":          "blind",
					"status":        "closed",
					"created_by":    "coordinator",
					"author_type":   "agent",
					"debate_id":     "deb-1",
					"summary":       "两家异构模型达成一致：走纯标准库 HTTP + 回环免代理 + 双路 SSE。",
					"result_uri":    "artifact://" + stubDebateSHA,
					"message_count": 2,
					"created_at":    now.Add(-9 * time.Minute).Format(time.RFC3339),
					"updated_at":    now.Add(-5 * time.Minute).Format(time.RFC3339),
					"closed_at":     now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		roomMessages: map[string][]map[string]any{
			"room-open-1": {
				{
					"id":          "rmsg-1",
					"room_id":     "room-open-1",
					"swarm_id":    "sw-vnext-1",
					"seq":         1,
					"author":      "human",
					"author_type": "human",
					"body":        "@coordinator 请确认会议室异步发言不阻塞正在执行的 worker",
					"mentions":    []string{"coordinator"},
					"created_at":  now.Add(-10 * time.Minute).Format(time.RFC3339),
				},
				{
					"id":           "rmsg-2",
					"room_id":      "room-open-1",
					"swarm_id":     "sw-vnext-1",
					"seq":          2,
					"author":       "coordinator",
					"author_type":  "agent",
					"harness":      "claude",
					"model":        "opus-4-1",
					"body":         "已确认！完整溢出压测归档见 artifact，按 v 展开全文。",
					"artifact_uri": "artifact://" + stubSpillSHA,
					"reply_to_seq": 1,
					"created_at":   now.Add(-3 * time.Minute).Format(time.RFC3339),
				},
			},
			"room-blind-1": {
				{
					"id":          "rmsg-b1",
					"room_id":     "room-blind-1",
					"swarm_id":    "sw-vnext-1",
					"seq":         1,
					"author":      "claude-reviewer",
					"author_type": "agent",
					"harness":     "claude",
					"model":       "opus-4-1",
					"round":       1,
					"body":        "强烈赞成纯 Go stdlib HTTP/SSE 适配器，100% 遵守单向防火墙红线。",
					"created_at":  now.Add(-6 * time.Minute).Format(time.RFC3339),
				},
				{
					"id":          "rmsg-b2",
					"room_id":     "room-blind-1",
					"swarm_id":    "sw-vnext-1",
					"seq":         2,
					"author":      "human",
					"author_type": "human",
					"body":        "采纳两家盲评意见，定稿执行。",
					"created_at":  now.Add(-5 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		arbiters: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"id":                 "arb-1",
					"swarm_id":           "sw-vnext-1",
					"slice_id":           "slice-tui",
					"target_agent":       "worker-0",
					"arbiter_name":       "fresh-arbiter-1",
					"arbiter_harness":    "claude",
					"trigger_layer":      "L2",
					"trigger_kind":       "error_streak",
					"trigger_reason":     "同一编译错误指纹连续出现 3 次",
					"decision":           "replace_with_ground_truth",
					"reason":             "原成员上下文已进入 STALE，保留脏改动快照并基于真相包换血为 worker-r1",
					"replace_base":       "snapshot",
					"snapshot_commit":    "9a8b7c6d5e4f",
					"snapshot_artifact":  "artifact://" + stubSnapshotSHA,
					"replacement_agent":  "worker-r1",
					"replacement_branch": "nerv/worker-r1-tui",
					"duration_ms":        11500,
					"created_at":         now.Add(-7 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		escalations: map[string][]map[string]any{
			"sw-vnext-1": {
				{
					"id":            "esc-1",
					"swarm_id":      "sw-vnext-1",
					"slice_id":      "slice-tui",
					"target_agent":  "worker-r1",
					"escalated_to":  "human",
					"question":      "是否默认自动探测 ~/.nerv-swarm/serve.addr 切入观察窗？",
					"reason":        "需人类拍板默认 CLI 探测优先级策略",
					"artifact_refs": []string{"artifact://" + stubSnapshotSHA},
					"resolved":      false,
					"created_at":    now.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
		},
		artifacts: map[string]stubArtifact{
			stubSpillSHA: {
				sha256:      stubSpillSHA,
				contentType: "text/plain; charset=utf-8",
				filename:    "spill-report.txt",
				body:        "这是超过 4KB 溢出归档的完整压测原文第一行\n第二行包含关键指标：P99=12ms，零协程泄漏。",
			},
			stubDebateSHA: {
				sha256:      stubDebateSHA,
				contentType: "text/markdown; charset=utf-8",
				filename:    "debate-result.md",
				body:        "# 异构盲评完整归档\n\n两家模型独立评审均支持纯标准库 HTTP 适配器与双路 SSE 防抖设计。",
			},
			stubSnapshotSHA: {
				sha256:      stubSnapshotSHA,
				contentType: "text/plain; charset=utf-8",
				filename:    "arbiter-snapshot.txt",
				body:        "Fresh Arbiter 现场快照原文：保存未提交改动并移交 worker-r1 接力。",
			},
			stubMemRefSHA: {
				sha256:      stubMemRefSHA,
				contentType: "text/plain; charset=utf-8",
				filename:    "memory-source.txt",
				body:        "活记忆溯源原文：SQLite WAL + FTS5 索引支持中文切词检索。",
			},
		},
		diffs: map[string]map[string]any{
			"sw-vnext-1/worker-r1": {
				"base_commit": "1234567890abcdef",
				"file":        "",
				"patch":       "diff --git a/clients/cli-tui/tui_backend.go b/clients/cli-tui/tui_backend.go\n--- a/clients/cli-tui/tui_backend.go\n+++ b/clients/cli-tui/tui_backend.go\n@@ -1,3 +1,5 @@\n package clitui\n+// 新增极薄 BoardBackend 接口\n+type BoardBackend interface{}\n-type OldThing struct{}\n",
				"truncated":   false,
				"dirty":       true,
			},
		},
		memories: []map[string]any{
			{
				"id":          "mem-1",
				"uri":         "mem://mem-1",
				"project_id":  "project.nervmain",
				"swarm_id":    "sw-vnext-1",
				"owner_id":    "owner:alice",
				"author":      "worker-r1",
				"note":        "SQLite 活记忆使用 CJK FTS5 索引，支持中文短语秒级检索",
				"source_refs": []string{"artifact://" + stubMemRefSHA},
				"created_at":  now.Add(-5 * time.Minute).Format(time.RFC3339),
			},
			{
				"id":          "mem-2",
				"uri":         "mem://mem-2",
				"project_id":  "project.nervmain",
				"swarm_id":    "sw-vnext-old",
				"owner_id":    "owner:alice",
				"author":      "coordinator",
				"note":        "回环 127.0.0.1 必须绕过本机 socks5 代理",
				"source_refs": []string{"artifact://" + stubSpillSHA},
				"created_at":  now.Add(-90 * time.Minute).Format(time.RFC3339),
			},
		},
		forumThreads: []map[string]any{
			{
				"id":           "th-1",
				"project_id":   "project.nervmain",
				"swarm_id":     "sw-vnext-1",
				"owner_id":     "owner:alice",
				"category":     "adr",
				"title":        "ADR-01: 纯标准库 HTTP+SSE 无头客户端隔离",
				"body":         "clients/cli-tui 严禁导入 vnext/internal/pkg/connectrpc，统一通过 REST + 双路 SSE 驱动观察窗。",
				"artifact_uri": "artifact://" + stubSpillSHA,
				"author":       "coordinator",
				"author_type":  "agent",
				"status":       "pinned",
				"tags":         []string{"architecture", "sse"},
				"refs":         []string{"artifact://" + stubSpillSHA},
				"reply_count":  2,
				"created_at":   now.Add(-20 * time.Minute).Format(time.RFC3339),
				"updated_at":   now.Add(-4 * time.Minute).Format(time.RFC3339),
			},
			{
				"id":          "th-2",
				"project_id":  "project.nervmain",
				"swarm_id":    "sw-vnext-1",
				"owner_id":    "owner:alice",
				"category":    "proposal",
				"title":       "提案：论坛 CJK FTS5 搜索与人类异步回帖",
				"body":        "支持中文全文检索、状态轮换（open/pinned/resolved）与 @name 轻提醒。",
				"author":      "human",
				"author_type": "human",
				"status":      "open",
				"tags":        []string{"forum", "fts5"},
				"reply_count": 1,
				"created_at":  now.Add(-15 * time.Minute).Format(time.RFC3339),
				"updated_at":  now.Add(-6 * time.Minute).Format(time.RFC3339),
			},
			{
				"id":          "th-3",
				"project_id":  "project.nervmain",
				"swarm_id":    "sw-vnext-old",
				"owner_id":    "owner:alice",
				"category":    "pitfall",
				"title":       "踩坑：socks5 代理劫持本机回环连接",
				"body":        "宿主机配置 ALL_PROXY 时需显式对 127.0.0.1/localhost 绕过代理。",
				"author":      "worker-r1",
				"author_type": "agent",
				"status":      "resolved",
				"tags":        []string{"proxy", "loopback"},
				"reply_count": 1,
				"created_at":  now.Add(-60 * time.Minute).Format(time.RFC3339),
				"updated_at":  now.Add(-50 * time.Minute).Format(time.RFC3339),
			},
		},
		forumReplies: map[string][]map[string]any{
			"th-1": {
				{
					"id":          "frp-1",
					"thread_id":   "th-1",
					"seq":         1,
					"author":      "human",
					"author_type": "human",
					"body":        "完全同意，@worker-r1 请在 archtest 中严格守卫。",
					"mentions":    []string{"worker-r1"},
					"created_at":  now.Add(-12 * time.Minute).Format(time.RFC3339),
				},
				{
					"id":           "frp-2",
					"thread_id":    "th-1",
					"seq":          2,
					"author":       "worker-r1",
					"author_type":  "agent",
					"body":         "已补齐单向隔离校验与压测归档，按 v 展开全文。",
					"artifact_uri": "artifact://" + stubSpillSHA,
					"created_at":   now.Add(-4 * time.Minute).Format(time.RFC3339),
				},
			},
			"th-2": {
				{
					"id":          "frp-3",
					"thread_id":   "th-2",
					"seq":         1,
					"author":      "coordinator",
					"author_type": "agent",
					"body":        "已纳入 Wave 2 契约联调。",
					"created_at":  now.Add(-6 * time.Minute).Format(time.RFC3339),
				},
			},
			"th-3": {
				{
					"id":          "frp-4",
					"thread_id":   "th-3",
					"seq":         1,
					"author":      "verifier",
					"author_type": "agent",
					"body":        "回归测试全部通过，已解决。",
					"created_at":  now.Add(-50 * time.Minute).Format(time.RFC3339),
				},
			},
		},
	}
	return s
}

func (s *vnextAPIStub) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	if s.token == "" {
		return true
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	xTok := strings.TrimSpace(r.Header.Get("X-Nerv-Token"))
	if authz == "Bearer "+s.token || xTok == s.token {
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": "unauthenticated", "error": "缺少或非法的 Bearer 令牌"})
	return false
}

func (s *vnextAPIStub) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})

	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		var active []map[string]any
		for _, sw := range s.swarms {
			if sw["status"] != "stopped" {
				active = append(active, sw)
			}
		}
		nodes := []map[string]any{
			{
				"node_id":       "node-hub",
				"name":          "dev-workstation",
				"local":         true,
				"online":        true,
				"os":            "linux",
				"arch":          "amd64",
				"active_agents": 2,
				"max_agents":    8,
				"last_seen_at":  s.now.Format(time.RFC3339),
				"harnesses": []map[string]any{
					{"name": "claude", "available": true, "version": "2.1.0", "native_fork": true, "native_steer": true},
					{"name": "codex", "available": true, "version": "0.9.1", "native_fork": false, "native_steer": true},
				},
			},
			{
				"node_id":       "node-leaf-gpu",
				"name":          "gpu-box-01",
				"local":         false,
				"online":        true,
				"os":            "linux",
				"arch":          "arm64",
				"active_agents": 1,
				"max_agents":    4,
				"last_seen_at":  s.now.Format(time.RFC3339),
				"harnesses": []map[string]any{
					{"name": "antigravity", "available": true, "version": "1.5.0", "native_fork": true, "native_steer": false},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node_id": "node-hub",
			"nodes":   nodes,
			"swarms":  active,
		})
	})

	mux.HandleFunc("GET /v1/swarms", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		swarms := make([]map[string]any, 0, len(s.swarms))
		for _, sw := range s.swarms {
			swarms = append(swarms, sw)
		}
		resp := map[string]any{"swarms": swarms}
		if r.URL.Query().Get("include") == "agents" {
			var all []map[string]any
			for _, list := range s.agents {
				for _, ag := range list {
					// 轻量快照不含 worktree_diff
					cp := make(map[string]any, len(ag))
					for k, v := range ag {
						if k != "worktree_diff" {
							cp[k] = v
						}
					}
					all = append(all, cp)
				}
			}
			resp["agents"] = all
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("POST /v1/swarms", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		var req map[string]string
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.startCalls = append(s.startCalls, req)
		id := fmt.Sprintf("sw-new-%d", len(s.startCalls))
		sw := map[string]any{
			"id":                  id,
			"title":               req["title"],
			"work_dir":            req["work_dir"],
			"project_id":          "project.nervmain",
			"owner_id":            "owner:alice",
			"status":              "active",
			"active_agents":       1,
			"working_agents":      0,
			"waiting_agents":      1,
			"pending_escalations": 0,
			"head":                0,
			"updated_at":          s.now.Format(time.RFC3339),
		}
		s.swarms[id] = sw
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"swarm": sw})
	})

	mux.HandleFunc("POST /v1/swarms/{id}/stop", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := r.PathValue("id")
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stopCalls = append(s.stopCalls, sid)
		if sw, ok := s.swarms[sid]; ok {
			sw["status"] = "stopped"
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"swarm": sw})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "swarm not found"})
	})

	mux.HandleFunc("GET /v1/swarms/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := r.PathValue("id")
		s.mu.Lock()
		defer s.mu.Unlock()
		sw, ok := s.swarms[sid]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "swarm not found"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"swarm":           sw,
			"agents":          s.agents[sid],
			"debates":         s.debates[sid],
			"rooms":           s.rooms[sid],
			"arbiter_records": s.arbiters[sid],
			"escalations":     s.escalations[sid],
			"usage":           sw["usage"],
			"head":            sw["head"],
		})
	})

	mux.HandleFunc("GET /v1/swarms/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := r.PathValue("id")
		s.mu.Lock()
		defer s.mu.Unlock()
		msgs := s.messages[sid]
		head := int64(len(msgs))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"messages":  msgs,
			"head":      head,
			"truncated": false,
		})
	})

	mux.HandleFunc("POST /v1/swarms/{id}/chat", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := r.PathValue("id")
		var req struct {
			Text                 string   `json:"text"`
			Refs                 []string `json:"refs"`
			ResolveEscalationIDs []string `json:"resolve_escalation_ids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.chatCalls = append(s.chatCalls, stubChatCall{
			swarmID:              sid,
			text:                 req.Text,
			refs:                 req.Refs,
			resolveEscalationIDs: req.ResolveEscalationIDs,
		})
		nextSeq := int64(len(s.messages[sid]) + 1)
		msg := map[string]any{
			"seq":         nextSeq,
			"swarm_id":    sid,
			"channel":     "",
			"sender_name": "human",
			"actor_id":    "human:alice",
			"owner_id":    "owner:alice",
			"mentions":    []string{"coordinator"},
			"text":        req.Text,
			"refs":        req.Refs,
			"created_at":  s.now.Add(1 * time.Minute).Format(time.RFC3339),
		}
		s.messages[sid] = append(s.messages[sid], msg)
		// 对齐 P0-4 契约：仅当显式传入 resolve_escalation_ids 时定向消解对应升级项，不暴力全清。
		if len(req.ResolveEscalationIDs) > 0 {
			want := make(map[string]struct{}, len(req.ResolveEscalationIDs))
			for _, id := range req.ResolveEscalationIDs {
				want[strings.TrimSpace(id)] = struct{}{}
			}
			for _, esc := range s.escalations[sid] {
				id, _ := esc["id"].(string)
				if _, ok := want[id]; ok {
					esc["resolved"] = true
					esc["resolved_at"] = s.now.Add(1 * time.Minute).Format(time.RFC3339)
				}
			}
		}
		if sw, ok := s.swarms[sid]; ok {
			pending := 0
			for _, esc := range s.escalations[sid] {
				if resolved, _ := esc["resolved"].(bool); !resolved {
					pending++
				}
			}
			sw["pending_escalations"] = pending
			sw["head"] = nextSeq
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": msg, "head": nextSeq})
	})

	mux.HandleFunc("POST /v1/swarms/{id}/escalations/{esc_id}/resolve", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := strings.TrimSpace(r.PathValue("id"))
		eid := strings.TrimSpace(r.PathValue("esc_id"))
		s.mu.Lock()
		defer s.mu.Unlock()
		s.resolveCalls = append(s.resolveCalls, [2]string{sid, eid})
		sw, ok := s.swarms[sid]
		if !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "swarm not found"})
			return
		}
		var target map[string]any
		for _, esc := range s.escalations[sid] {
			if id, _ := esc["id"].(string); id == eid {
				target = esc
				break
			}
		}
		if target == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "escalation not found"})
			return
		}
		resolvedCount := 0
		if already, _ := target["resolved"].(bool); !already {
			target["resolved"] = true
			target["resolved_at"] = s.now.Add(2 * time.Minute).Format(time.RFC3339)
			resolvedCount = 1
		}
		pending := 0
		for _, esc := range s.escalations[sid] {
			if resolved, _ := esc["resolved"].(bool); !resolved {
				pending++
			}
		}
		sw["pending_escalations"] = pending
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"swarm_id":       sid,
			"escalation_id":  eid,
			"resolved_count": resolvedCount,
			"escalation":     target,
		})
	})

	mux.HandleFunc("GET /v1/swarms/{id}/agents/{name}/diff", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		key := r.PathValue("id") + "/" + r.PathValue("name")
		s.mu.Lock()
		defer s.mu.Unlock()
		diff, ok := s.diffs[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "diff not found"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(diff)
	})

	mux.HandleFunc("GET /v1/artifacts/{sha256}", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sha := strings.TrimSpace(r.PathValue("sha256"))
		s.mu.Lock()
		art, ok := s.artifacts[sha]
		s.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "artifact not found"})
			return
		}
		if r.URL.Query().Get("meta") == "1" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha256":       art.sha256,
				"uri":          "artifact://" + art.sha256,
				"content_type": art.contentType,
				"filename":     art.filename,
				"size":         len(art.body),
			})
			return
		}
		w.Header().Set("Content-Type", art.contentType)
		w.Header().Set("X-Nerv-Artifact-SHA256", art.sha256)
		w.Header().Set("X-Nerv-Artifact-URI", "artifact://"+art.sha256)
		w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=%q", art.filename))
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, art.body)
	})

	mux.HandleFunc("GET /v1/memory", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		pid := strings.TrimSpace(r.URL.Query().Get("project_id"))
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		s.mu.Lock()
		defer s.mu.Unlock()
		s.memoryQueries = append(s.memoryQueries, pid+"|"+q)
		var out []map[string]any
		for _, m := range s.memories {
			if pid != "" && m["project_id"] != pid {
				continue
			}
			if q != "" && !strings.Contains(strings.ToLower(fmt.Sprint(m["note"])), q) {
				continue
			}
			out = append(out, m)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"project_id": pid,
			"entries":    out,
		})
	})

	// ---------- 会议室（Room）5 个 REST 契约端点 ----------

	mux.HandleFunc("GET /v1/rooms", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		sid := strings.TrimSpace(r.URL.Query().Get("swarm_id"))
		s.mu.Lock()
		defer s.mu.Unlock()
		var out []map[string]any
		if sid != "" {
			out = append(out, s.rooms[sid]...)
		} else {
			for _, list := range s.rooms {
				out = append(out, list...)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"rooms": out})
	})

	mux.HandleFunc("POST /v1/rooms", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.roomCreateCalls = append(s.roomCreateCalls, req)
		sid := fmt.Sprint(req["swarm_id"])
		mode := fmt.Sprint(req["mode"])
		if mode == "" || mode == "<nil>" {
			mode = "open"
		}
		author := fmt.Sprint(req["author"])
		if author == "" || author == "<nil>" {
			author = "human"
		}
		authorType := "agent"
		if author == "human" {
			authorType = "human"
		}
		id := fmt.Sprintf("room-new-%d", len(s.roomCreateCalls))
		nowStr := s.now.Add(time.Duration(len(s.roomCreateCalls)) * time.Second).Format(time.RFC3339)
		rm := map[string]any{
			"id":            id,
			"swarm_id":      sid,
			"owner_id":      "owner:alice",
			"topic":         fmt.Sprint(req["topic"]),
			"mode":          mode,
			"status":        "open",
			"created_by":    author,
			"author_type":   authorType,
			"message_count": 0,
			"created_at":    nowStr,
			"updated_at":    nowStr,
		}
		s.rooms[sid] = append([]map[string]any{rm}, s.rooms[sid]...)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"room": rm})
	})

	mux.HandleFunc("GET /v1/rooms/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		rid := r.PathValue("id")
		s.mu.Lock()
		defer s.mu.Unlock()
		var found map[string]any
		var foundSwarm string
		for sid, list := range s.rooms {
			for _, rm := range list {
				if rm["id"] == rid {
					found = rm
					foundSwarm = sid
					break
				}
			}
		}
		if found == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "room not found"})
			return
		}
		msgs := s.roomMessages[rid]
		var head uint64
		if len(msgs) > 0 {
			switch v := msgs[len(msgs)-1]["seq"].(type) {
			case int:
				head = uint64(v)
			case uint64:
				head = v
			case float64:
				head = uint64(v)
			}
		}
		resp := map[string]any{
			"room":     found,
			"messages": msgs,
			"head":     head,
		}
		if debID, _ := found["debate_id"].(string); debID != "" {
			for _, db := range s.debates[foundSwarm] {
				if db["id"] == debID {
					resp["debate"] = db
					break
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})

	mux.HandleFunc("POST /v1/rooms/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		rid := r.PathValue("id")
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		req["room_id"] = rid
		s.roomMessageCalls = append(s.roomMessageCalls, req)
		var found map[string]any
		var foundSwarm string
		for sid, list := range s.rooms {
			for _, rm := range list {
				if rm["id"] == rid {
					found = rm
					foundSwarm = sid
					break
				}
			}
		}
		if found == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "room not found"})
			return
		}
		seq := uint64(len(s.roomMessages[rid]) + 1)
		author := fmt.Sprint(req["author"])
		if author == "" || author == "<nil>" {
			author = "human"
		}
		authorType := "agent"
		if author == "human" {
			authorType = "human"
		}
		nowStr := s.now.Add(time.Duration(seq) * time.Minute).Format(time.RFC3339)
		msg := map[string]any{
			"id":          fmt.Sprintf("rmsg-%s-%d", rid, seq),
			"room_id":     rid,
			"swarm_id":    foundSwarm,
			"seq":         seq,
			"author":      author,
			"author_type": authorType,
			"body":        fmt.Sprint(req["text"]),
			"refs":        req["refs"],
			"created_at":  nowStr,
		}
		if rts, ok := req["reply_to_seq"]; ok {
			msg["reply_to_seq"] = rts
		}
		s.roomMessages[rid] = append(s.roomMessages[rid], msg)
		found["message_count"] = len(s.roomMessages[rid])
		found["updated_at"] = nowStr
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": msg, "head": seq})
	})

	mux.HandleFunc("POST /v1/rooms/{id}/close", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		rid := r.PathValue("id")
		var req map[string]string
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.roomCloseCalls = append(s.roomCloseCalls, rid)
		for _, list := range s.rooms {
			for _, rm := range list {
				if rm["id"] == rid {
					nowStr := s.now.Add(2 * time.Minute).Format(time.RFC3339)
					rm["status"] = "closed"
					if req["summary"] != "" {
						rm["summary"] = req["summary"]
					}
					rm["closed_at"] = nowStr
					rm["updated_at"] = nowStr
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"room": rm})
					return
				}
			}
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "room not found"})
	})

	// ---------- 论坛（Forum）5 个 REST 契约端点 ----------

	mux.HandleFunc("GET /v1/forum/threads", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		pid := strings.TrimSpace(r.URL.Query().Get("project_id"))
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		cat := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("category")))
		st := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("status")))
		s.mu.Lock()
		defer s.mu.Unlock()
		s.forumQueries = append(s.forumQueries, pid+"|"+q+"|"+cat+"|"+st)
		var out []map[string]any
		for _, th := range s.forumThreads {
			if pid != "" && th["project_id"] != pid {
				continue
			}
			if cat != "" && strings.ToLower(fmt.Sprint(th["category"])) != cat {
				continue
			}
			if st != "" && strings.ToLower(fmt.Sprint(th["status"])) != st {
				continue
			}
			if q != "" {
				hay := strings.ToLower(fmt.Sprint(th["title"]) + " " + fmt.Sprint(th["body"]) + " " + fmt.Sprint(th["author"]))
				if !strings.Contains(hay, q) {
					continue
				}
			}
			out = append(out, th)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"project_id": pid,
			"threads":    out,
		})
	})

	mux.HandleFunc("POST /v1/forum/threads", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.forumCreateCalls = append(s.forumCreateCalls, req)
		id := fmt.Sprintf("th-new-%d", len(s.forumCreateCalls))
		pid := fmt.Sprint(req["project_id"])
		if pid == "" || pid == "<nil>" {
			pid = "project.nervmain"
		}
		cat := fmt.Sprint(req["category"])
		if cat == "" || cat == "<nil>" {
			cat = "discussion"
		}
		author := fmt.Sprint(req["author"])
		if author == "" || author == "<nil>" {
			author = "human"
		}
		authorType := "agent"
		if author == "human" {
			authorType = "human"
		}
		nowStr := s.now.Add(time.Duration(len(s.forumCreateCalls)) * time.Second).Format(time.RFC3339)
		th := map[string]any{
			"id":          id,
			"project_id":  pid,
			"swarm_id":    req["swarm_id"],
			"owner_id":    "owner:alice",
			"category":    cat,
			"title":       fmt.Sprint(req["title"]),
			"body":        fmt.Sprint(req["body"]),
			"author":      author,
			"author_type": authorType,
			"status":      "open",
			"tags":        req["tags"],
			"refs":        req["refs"],
			"reply_count": 0,
			"created_at":  nowStr,
			"updated_at":  nowStr,
		}
		s.forumThreads = append([]map[string]any{th}, s.forumThreads...)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"thread": th})
	})

	mux.HandleFunc("GET /v1/forum/threads/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		tid := r.PathValue("id")
		s.mu.Lock()
		defer s.mu.Unlock()
		var found map[string]any
		for _, th := range s.forumThreads {
			if th["id"] == tid {
				found = th
				break
			}
		}
		if found == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "thread not found"})
			return
		}
		replies := s.forumReplies[tid]
		var head uint64
		if len(replies) > 0 {
			switch v := replies[len(replies)-1]["seq"].(type) {
			case int:
				head = uint64(v)
			case uint64:
				head = v
			case float64:
				head = uint64(v)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"thread":  found,
			"replies": replies,
			"head":    head,
		})
	})

	mux.HandleFunc("POST /v1/forum/threads/{id}/replies", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		tid := r.PathValue("id")
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		req["thread_id"] = tid
		s.forumReplyCalls = append(s.forumReplyCalls, req)
		var found map[string]any
		for _, th := range s.forumThreads {
			if th["id"] == tid {
				found = th
				break
			}
		}
		if found == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "thread not found"})
			return
		}
		seq := uint64(len(s.forumReplies[tid]) + 1)
		author := fmt.Sprint(req["author"])
		if author == "" || author == "<nil>" {
			author = "human"
		}
		authorType := "agent"
		if author == "human" {
			authorType = "human"
		}
		nowStr := s.now.Add(time.Duration(seq) * time.Minute).Format(time.RFC3339)
		rp := map[string]any{
			"id":          fmt.Sprintf("frp-%s-%d", tid, seq),
			"thread_id":   tid,
			"seq":         seq,
			"author":      author,
			"author_type": authorType,
			"body":        fmt.Sprint(req["text"]),
			"refs":        req["refs"],
			"created_at":  nowStr,
		}
		s.forumReplies[tid] = append(s.forumReplies[tid], rp)
		found["reply_count"] = len(s.forumReplies[tid])
		found["updated_at"] = nowStr
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"reply": rp, "head": seq})
	})

	mux.HandleFunc("PATCH /v1/forum/threads/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		tid := r.PathValue("id")
		var req map[string]string
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.forumStatusPatchCall = append(s.forumStatusPatchCall, map[string]string{"id": tid, "status": req["status"]})
		for _, th := range s.forumThreads {
			if th["id"] == tid {
				th["status"] = req["status"]
				th["updated_at"] = s.now.Add(3 * time.Minute).Format(time.RFC3339)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"thread": th})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_found", "error": "thread not found"})
	})

	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		s.sseGlobalConns++
		s.mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, ": ping\n\n")
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case frame := <-s.globalSSECh:
				_, _ = io.WriteString(w, frame)
				flusher.Flush()
			}
		}
	})

	mux.HandleFunc("GET /v1/swarms/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		if !s.checkAuth(w, r) {
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		sid := r.PathValue("id")
		lastID := r.Header.Get("Last-Event-ID")
		s.mu.Lock()
		s.sseSwarmConns = append(s.sseSwarmConns, sid)
		if lastID != "" {
			s.lastEventIDs = append(s.lastEventIDs, lastID)
		}
		s.mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, ": ping\n\n")
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case frame := <-s.swarmSSECh:
				if frame == "__CLOSE__" {
					return
				}
				_, _ = io.WriteString(w, frame)
				flusher.Flush()
			}
		}
	})

	return mux
}

// runVNextKey 向模型发送按键并递归执行同步返回的命令，模拟真实 Bubble Tea 事件循环。
func runVNextKey(m *clitui.BoardTUIModel, ks string) {
	var msg tea.Msg
	switch ks {
	case "enter":
		msg = tea.KeyPressMsg{Code: tea.KeyEnter}
	case "esc":
		msg = tea.KeyPressMsg{Code: tea.KeyEscape}
	case "tab":
		msg = tea.KeyPressMsg{Code: tea.KeyTab}
	case "down":
		msg = tea.KeyPressMsg{Code: tea.KeyDown}
	case "up":
		msg = tea.KeyPressMsg{Code: tea.KeyUp}
	case "left":
		msg = tea.KeyPressMsg{Code: tea.KeyLeft}
	case "right":
		msg = tea.KeyPressMsg{Code: tea.KeyRight}
	case "ctrl+s":
		msg = tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl}
	case "ctrl+k":
		msg = tea.KeyPressMsg{Code: 'k', Mod: tea.ModCtrl}
	case "space", " ":
		msg = tea.KeyPressMsg{Code: tea.KeySpace, Text: " "}
	default:
		r := []rune(ks)
		if len(r) == 1 {
			msg = tea.KeyPressMsg{Code: r[0], Text: ks}
		}
	}
	drainModelMsg(m, msg, 0)
}

func runVNextText(m *clitui.BoardTUIModel, text string) {
	for _, r := range text {
		drainModelMsg(m, tea.KeyPressMsg{Code: r, Text: string(r)}, 0)
	}
}

func drainModelMsg(m *clitui.BoardTUIModel, msg tea.Msg, depth int) {
	if msg == nil || depth > 8 {
		return
	}
	_, cmd := m.Update(msg)
	execCmd(m, cmd, depth+1)
}

func execCmd(m *clitui.BoardTUIModel, cmd tea.Cmd, depth int) {
	if cmd == nil || depth > 8 {
		return
	}
	done := make(chan tea.Msg, 1)
	go func() {
		done <- cmd()
	}()
	var res tea.Msg
	select {
	case res = <-done:
	case <-time.After(100 * time.Millisecond):
		// 跳过长周期定时器（如 4.5s toastClearMsg / 530ms 光标闪烁 Blink）
		return
	}
	if res == nil {
		return
	}
	if batch, ok := res.(tea.BatchMsg); ok {
		for _, sub := range batch {
			execCmd(m, sub, depth+1)
		}
		return
	}
	if strings.Contains(fmt.Sprintf("%T", res), "toastClearMsg") || strings.Contains(fmt.Sprintf("%T", res), "pollTickMsg") {
		return
	}
	drainModelMsg(m, res, depth+1)
}

func TestVNextBackendRESTAndLoopbackProxyBypass(t *testing.T) {
	// 刻意注入不可达本机代理，验证回环免代理 Transport 绝不被 socks5/HTTP_PROXY 劫持。
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")

	workMain := filepath.Join(t.TempDir(), "nerv-main")
	workSide := filepath.Join(t.TempDir(), "side-docs")
	stub := newVNextAPIStub("secret-vnext-tok", workMain, workSide)
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	ctx := context.Background()
	if err := clitui.ProbeVNextHealthz(ctx, ts.URL); err != nil {
		t.Fatalf("回环免代理 /healthz 探活失败: %v", err)
	}

	// 无令牌时应显式报错（401），绝不静默吞错。
	unauthBackend := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL})
	if _, err := unauthBackend.FetchSnapshot(ctx, "", workMain); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("未携带令牌期望返回 401 错误，实际: %v", err)
	}

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		Token:   "secret-vnext-tok",
		NowFn:   func() time.Time { return stub.now },
	})

	// 1. 拉取完整快照并核验所有契约字段。
	snap, err := backend.FetchSnapshot(ctx, "", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}
	if snap.NodeID != "node-hub" {
		t.Fatalf("快照控制节点元信息异常: node_id=%q", snap.NodeID)
	}
	if snap.SelectedSwarmID != "sw-vnext-1" {
		t.Fatalf("期望自动选中匹配当前目录的活跃群 sw-vnext-1，实际 %q", snap.SelectedSwarmID)
	}
	if len(snap.Nodes) != 2 || snap.Summary.NodesOnline != 2 || snap.Summary.NodesTotal != 2 {
		t.Fatalf("算力节点汇总错误: nodes=%d online=%d total=%d", len(snap.Nodes), snap.Summary.NodesOnline, snap.Summary.NodesTotal)
	}
	if len(snap.Projects) != 2 || !snap.Projects[0].CWDMatched {
		t.Fatalf("按 work_dir 自动聚合项目失败: %+v", snap.Projects)
	}
	if snap.Projects[0].ActiveSwarms != 1 || snap.Projects[0].ArchivedSwarms != 1 || snap.Projects[0].MemoryCount != 2 {
		t.Fatalf("主项目活态/历史/活记忆计数错误: %+v", snap.Projects[0])
	}
	if len(snap.Agents) != 4 {
		t.Fatalf("期望 1 次拉齐全部 4 个成员（含跨群轻量成员供 M 拓扑），实际 %d", len(snap.Agents))
	}
	// 校验诚实 nil ContextFootprint（coordinator 未上报 fill_ratio / compact_count）
	var coord, worker *clitui.BoardAgentItem
	for i := range snap.Agents {
		if snap.Agents[i].SwarmID == "sw-vnext-1" && snap.Agents[i].Name == "coordinator" {
			coord = &snap.Agents[i]
		}
		if snap.Agents[i].SwarmID == "sw-vnext-1" && snap.Agents[i].Name == "worker-r1" {
			worker = &snap.Agents[i]
		}
	}
	if coord == nil || coord.Footprint == nil || coord.Footprint.FillRatio != nil || coord.Footprint.CompactCount != nil {
		t.Fatalf("coordinator 的 FillRatio 与 CompactCount 必须保持诚实 nil: %+v", coord)
	}
	if worker == nil || worker.WorktreeDiff == nil || worker.WorktreeDiff.ChangedFiles != 3 || len(worker.WorktreeDiff.Files) != 3 || worker.WorktreeDiff.Insertions != 120 || !worker.WorktreeDiff.Dirty {
		t.Fatalf("worker-r1 的 WorktreeDiff 映射错误: %+v", worker)
	}
	if len(snap.Debates) != 2 || len(snap.Rooms) != 2 || len(snap.ForumThreads) != 3 || len(snap.ArbiterRecords) != 1 || len(snap.Escalations) != 1 {
		t.Fatalf("辩论/会议室/论坛/裁决/升级数量异常: debates=%d rooms=%d forum=%d arbiters=%d escalations=%d", len(snap.Debates), len(snap.Rooms), len(snap.ForumThreads), len(snap.ArbiterRecords), len(snap.Escalations))
	}

	// 2. GetWorktreeDiff / GetArtifact / SearchMemory
	patch, err := backend.GetWorktreeDiff(ctx, "sw-vnext-1", "worker-r1", "")
	if err != nil || !patch.Dirty || !strings.Contains(patch.Patch, "BoardBackend") {
		t.Fatalf("GetWorktreeDiff 返回异常: patch=%+v err=%v", patch, err)
	}
	art, err := backend.GetArtifact(ctx, "artifact://"+stubSpillSHA)
	if err != nil || !strings.Contains(art.Body, "P99=12ms") || art.Filename != "spill-report.txt" {
		t.Fatalf("GetArtifact 返回异常: art=%+v err=%v", art, err)
	}
	memHits, err := backend.SearchMemory(ctx, "project.nervmain", "FTS5", 20)
	if err != nil || len(memHits) != 1 || memHits[0].ID != "mem-1" {
		t.Fatalf("SearchMemory CJK/FTS5 检索异常: hits=%+v err=%v", memHits, err)
	}

	// 3. 普通 SendChat 不暴力清空未决升级，ResolveEscalation 逐条精确消解且幂等
	msg, head, err := backend.SendChat(ctx, "sw-vnext-1", "普通主对话进度确认", []string{"artifact://" + stubSnapshotSHA})
	if err != nil || head != 4 || msg.Seq != 4 {
		t.Fatalf("SendChat 失败: msg=%+v head=%d err=%v", msg, head, err)
	}
	snapAfterPlainChat, err := backend.FetchSnapshot(ctx, "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("普通主对话后重新拉取快照失败: %v", err)
	}
	if snapAfterPlainChat.Summary.PendingEscalations != 1 || snapAfterPlainChat.Escalations[0].Resolved {
		t.Fatalf("未传 resolve_escalation_ids 时普通主对话不得误清升级项: pending=%d esc=%+v", snapAfterPlainChat.Summary.PendingEscalations, snapAfterPlainChat.Escalations)
	}
	// 校验 Usage 与 HolderUDS 已完整解码
	if snapAfterPlainChat.Usage == nil || snapAfterPlainChat.Usage.Turns != 23 || snapAfterPlainChat.Usage.UsageCoverage != "partial" {
		t.Fatalf("SwarmDetail.Usage 解码异常: %+v", snapAfterPlainChat.Usage)
	}
	if coord.HolderUDS != "/tmp/nerv-swarm/holders/ag-coord.sock" || coord.Usage == nil || coord.Usage.UsageCoverage != "full" {
		t.Fatalf("coordinator 的 HolderUDS/Usage 解码异常: %+v", coord)
	}

	resEsc, err := backend.ResolveEscalation(ctx, "sw-vnext-1", "esc-1")
	if err != nil || resEsc.ResolvedCount != 1 || !resEsc.Escalation.Resolved || resEsc.Escalation.ResolvedAt == "" {
		t.Fatalf("ResolveEscalation 逐条消解失败: res=%+v err=%v", resEsc, err)
	}
	resAgain, err := backend.ResolveEscalation(ctx, "sw-vnext-1", "esc-1")
	if err != nil || resAgain.ResolvedCount != 0 || !resAgain.Escalation.Resolved {
		t.Fatalf("ResolveEscalation 幂等重调应返回 ResolvedCount=0: res=%+v err=%v", resAgain, err)
	}
	if _, err := backend.ResolveEscalation(ctx, "sw-vnext-1", "esc-missing"); err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("不存在的升级项应返回 404 错误，实际: %v", err)
	}
	snapAfterResolve, err := backend.FetchSnapshot(ctx, "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("逐条消解后重新拉取快照失败: %v", err)
	}
	if snapAfterResolve.Summary.PendingEscalations != 0 || !snapAfterResolve.Escalations[0].Resolved {
		t.Fatalf("逐条消解后 PendingEscalations 应清零: pending=%d esc=%+v", snapAfterResolve.Summary.PendingEscalations, snapAfterResolve.Escalations)
	}

	created, err := backend.StartSwarm(ctx, workMain, "新建并发优化群")
	if err != nil || created.SwarmID == "" || created.Title != "新建并发优化群" {
		t.Fatalf("StartSwarm 失败: sw=%+v err=%v", created, err)
	}
	if err := backend.StopSwarm(ctx, created.SwarmID); err != nil {
		t.Fatalf("StopSwarm 失败: %v", err)
	}
	stub.mu.Lock()
	stopped := slicesContains(stub.stopCalls, created.SwarmID)
	stub.mu.Unlock()
	if !stopped {
		t.Fatalf("服务端未收到 StopSwarm 调用: %v", stub.stopCalls)
	}
}

func slicesContains(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func TestBoardCLIAutoDiscoveryFlagsDemoAndOverlay(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")
	t.Setenv("NERV_SWARM_ADDR", "")
	t.Setenv("NERV_SWARM_TOKEN", "")
	t.Setenv("NERV_SWARM_DATA_DIR", "")

	home := t.TempDir()
	t.Setenv("HOME", home)
	workMain := filepath.Join(t.TempDir(), "repo-main")
	workSide := filepath.Join(t.TempDir(), "repo-side")
	stub := newVNextAPIStub("tok-cli-vnext", workMain, workSide)
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 1. 显式 --addr --token --cwd --json
	var out, errBuf bytes.Buffer
	code := clitui.Run(context.Background(), []string{
		"--addr", ts.URL, "--token", "tok-cli-vnext", "--cwd", workMain, "--json",
	}, clitui.IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("nerv-board --addr --json 退出码=%d stderr=%s", code, errBuf.String())
	}
	var snap clitui.BoardSnapshot
	if err := json.Unmarshal(out.Bytes(), &snap); err != nil {
		t.Fatalf("解析 JSON 快照失败: %v\nraw=%s", err, out.String())
	}
	if snap.SelectedSwarmID != "sw-vnext-1" || len(snap.Debates) != 2 || len(snap.Rooms) != 2 || len(snap.ForumThreads) != 3 || len(snap.ArbiterRecords) != 1 {
		t.Fatalf("CLI JSON 快照内容缺失: %+v", snap)
	}

	// 2. --project 按项目名/ID 定位非当前目录项目
	out.Reset()
	errBuf.Reset()
	code = clitui.Run(context.Background(), []string{
		"--addr", ts.URL, "--token", "tok-cli-vnext", "--cwd", workMain, "--project", "project.side", "--json",
	}, clitui.IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("nerv-board --project --json 退出码=%d stderr=%s", code, errBuf.String())
	}
	var sideSnap clitui.BoardSnapshot
	if err := json.Unmarshal(out.Bytes(), &sideSnap); err != nil {
		t.Fatalf("解析 --project JSON 失败: %v", err)
	}
	if sideSnap.SelectedSwarmID != "sw-vnext-side" {
		t.Fatalf("--project project.side 期望选中 sw-vnext-side，实际 %q", sideSnap.SelectedSwarmID)
	}

	// 3. 自动发现 ~/.nerv-swarm/serve.addr
	stubNoAuth := newVNextAPIStub("", workMain, workSide)
	tsNoAuth := httptest.NewServer(stubNoAuth.handler())
	defer tsNoAuth.Close()

	addrDir := filepath.Join(home, ".nerv-swarm")
	if err := os.MkdirAll(addrDir, 0o755); err != nil {
		t.Fatalf("创建 ~/.nerv-swarm 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(addrDir, "serve.addr"), []byte(tsNoAuth.URL+"\n"), 0o600); err != nil {
		t.Fatalf("写入 ~/.nerv-swarm/serve.addr 失败: %v", err)
	}

	out.Reset()
	errBuf.Reset()
	code = clitui.Run(context.Background(), []string{"--cwd", workMain, "--json"}, clitui.IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("自动发现 ~/.nerv-swarm/serve.addr 执行失败: code=%d stderr=%s", code, errBuf.String())
	}
	var autoSnap clitui.BoardSnapshot
	if err := json.Unmarshal(out.Bytes(), &autoSnap); err != nil {
		t.Fatalf("解析自动发现 JSON 失败: %v", err)
	}
	if autoSnap.SelectedSwarmID != "sw-vnext-1" {
		t.Fatalf("自动发现后选中蜂群不符: %+v", autoSnap)
	}

	// 4. NERV_SWARM_DATA_DIR 覆盖默认数据目录发现，以及 NERV_SWARM_ADDR / NERV_SWARM_TOKEN 环境变量
	customDataDir := filepath.Join(t.TempDir(), "custom-swarm-data")
	if err := os.MkdirAll(customDataDir, 0o755); err != nil {
		t.Fatalf("创建自定义数据目录失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(customDataDir, "serve.addr"), []byte(ts.URL+"\n"), 0o600); err != nil {
		t.Fatalf("写入自定义 serve.addr 失败: %v", err)
	}
	if got := clitui.ResolveServeAddr("", "", customDataDir, home); got != ts.URL {
		t.Fatalf("NERV_SWARM_DATA_DIR 应优先于 ~/.nerv-swarm，期望 %q 实际 %q", ts.URL, got)
	}
	if got := clitui.ResolveServeAddr("", "http://127.0.0.1:8899", customDataDir, home); got != "http://127.0.0.1:8899" {
		t.Fatalf("NERV_SWARM_ADDR 应优先于 serve.addr，实际 %q", got)
	}
	if got := clitui.ResolveServeAddr("", "", filepath.Join(t.TempDir(), "missing"), filepath.Join(t.TempDir(), "empty-home")); got != "http://127.0.0.1:7620" {
		t.Fatalf("无配置时应回退默认 http://127.0.0.1:7620，实际 %q", got)
	}

	// 5. --demo --json 零网络离线预览与 --watch NDJSON 流
	out.Reset()
	errBuf.Reset()
	code = clitui.Run(context.Background(), []string{"--demo", "--json"}, clitui.IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("--demo --json 退出码=%d stderr=%s", code, errBuf.String())
	}
	var demoSnap clitui.BoardSnapshot
	if err := json.Unmarshal(out.Bytes(), &demoSnap); err != nil {
		t.Fatalf("解析 --demo JSON 失败: %v", err)
	}
	if !demoSnap.Demo || demoSnap.SelectedSwarmID != "sw-demo-main" || len(demoSnap.Nodes) != 2 || len(demoSnap.Debates) != 1 {
		t.Fatalf("--demo 快照数据不完整: %+v", demoSnap)
	}

	watchCtx, watchCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer watchCancel()
	out.Reset()
	errBuf.Reset()
	code = clitui.Run(watchCtx, []string{"--demo", "--json", "--watch", "--interval", "200ms"}, clitui.IOStreams{In: strings.NewReader(""), Out: &out, Err: &errBuf})
	if code != 0 {
		t.Fatalf("--demo --json --watch 退出码=%d stderr=%s", code, errBuf.String())
	}
	ndLines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(ndLines) < 1 || !strings.Contains(ndLines[0], `"demo":true`) {
		t.Fatalf("--watch NDJSON 输出异常: %q", out.String())
	}

	// 6. --help / --version 与非法参数校验
	out.Reset()
	errBuf.Reset()
	if code := clitui.Run(context.Background(), []string{"--version"}, clitui.IOStreams{Out: &out, Err: &errBuf}); code != 0 || !strings.Contains(out.String(), "nerv-board ") {
		t.Fatalf("--version 输出异常: code=%d out=%q err=%q", code, out.String(), errBuf.String())
	}
	out.Reset()
	if code := clitui.Run(context.Background(), []string{"--help"}, clitui.IOStreams{Out: &out, Err: &errBuf}); code != 0 || !strings.Contains(out.String(), "~/.nerv-swarm/serve.addr") || !strings.Contains(out.String(), "--overlay") {
		t.Fatalf("--help 输出异常: code=%d out=%q", code, out.String())
	}
	errBuf.Reset()
	if code := clitui.Run(context.Background(), []string{"--overlay", "invalid-layer"}, clitui.IOStreams{Out: &out, Err: &errBuf}); code == 0 || !strings.Contains(errBuf.String(), "不支持的 --overlay") {
		t.Fatalf("非法 --overlay 应返回非零退出码: code=%d err=%q", code, errBuf.String())
	}
}

func TestVNextSSELiveAndSwarmSwitch(t *testing.T) {
	workMain := filepath.Join(t.TempDir(), "repo-sse")
	stub := newVNextAPIStub("tok-sse", workMain, filepath.Join(t.TempDir(), "repo-side"))
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL, Token: "tok-sse"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msgCh := make(chan any, 32)
	stream := backend.StartStream(ctx, func(msg any) {
		select {
		case msgCh <- msg:
		default:
		}
	})
	stream.Start("sw-vnext-1")
	defer stream.Close()

	// 1. 等待 LIVE 上线信号
	waitLive := func() {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case msg := <-msgCh:
				if strings.Contains(fmt.Sprintf("%#v", msg), "live:true") {
					return
				}
			case <-deadline:
				t.Fatal("超时未收到 SSE streamStatusMsg{live:true}")
			}
		}
	}
	waitLive()

	// 2. 推送单群 SSE 消息事件（携带 id: 42），验证触发防抖刷新且记录 Last-Event-ID
	stub.swarmSSECh <- "id: 42\nevent: message\ndata: {\"kind\":\"message\",\"seq\":42}\n\n"
	waitEvent := func(wantSrc string) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case msg := <-msgCh:
				if strings.Contains(fmt.Sprintf("%#v", msg), wantSrc) {
					return
				}
			case <-deadline:
				t.Fatalf("超时未收到来源为 %s 的 SSE 刷新信号", wantSrc)
			}
		}
	}
	waitEvent("vnext_swarm")

	// 3. 推送全局 SSE 状态事件（包含 arbiter、room 与 forum 事件，均需触发刷新！）
	stub.globalSSECh <- "event: arbiter\ndata: {\"kind\":\"arbiter\"}\n\n"
	waitEvent("vnext_global")

	time.Sleep(220 * time.Millisecond)
	stub.swarmSSECh <- "id: 43\nevent: room\ndata: {\"room_id\":\"room-open-1\"}\n\n"
	waitEvent("event:\"room\"")

	time.Sleep(220 * time.Millisecond)
	stub.globalSSECh <- "event: forum\ndata: {\"thread_id\":\"th-1\"}\n\n"
	waitEvent("event:\"forum\"")

	// 4. 模拟单群断连重连，核验服务端收到 Last-Event-ID: 43
	stub.swarmSSECh <- "__CLOSE__"
	deadline := time.After(3 * time.Second)
	for {
		stub.mu.Lock()
		gotLastID := slicesContains(stub.lastEventIDs, "43")
		stub.mu.Unlock()
		if gotLastID {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("单群 SSE 重连后未携带 Last-Event-ID: 43，实收 %v", stub.lastEventIDs)
		case <-time.After(30 * time.Millisecond):
		}
	}

	// 5. 切换蜂群，核验新单群订阅建立
	stream.SwitchTarget("sw-vnext-side")
	deadline = time.After(3 * time.Second)
	for {
		stub.mu.Lock()
		switched := slicesContains(stub.sseSwarmConns, "sw-vnext-side")
		stub.mu.Unlock()
		if switched {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("切换蜂群后未建立新单群 SSE 连接，实收 %v", stub.sseSwarmConns)
		case <-time.After(30 * time.Millisecond):
		}
	}
}

func TestVNextTUIFourTabsAndContextFootprintHonesty(t *testing.T) {
	workMain := filepath.Join(t.TempDir(), "nerv-main")
	workSide := filepath.Join(t.TempDir(), "side-docs")
	stub := newVNextAPIStub("", workMain, workSide)
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		NowFn:   func() time.Time { return stub.now },
	})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}

	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Backend:      backend,
		InitialSwarm: "sw-vnext-1",
		Cwd:          workMain,
		FetchFn: func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return backend.FetchSnapshot(ctx, sid, workMain)
		},
		NowFn:  func() time.Time { return stub.now },
		Width:  140,
		Height: 38,
	})
	m.ApplySnapshot(snap, nil)

	// 1. 核验三档响应式视口渲染行数与宽屏核心元素
	for _, sz := range [][2]int{{140, 38}, {100, 30}, {72, 24}} {
		frame := m.Render(sz[0], sz[1])
		lines := strings.Split(frame, "\n")
		if len(lines) != sz[1] {
			t.Fatalf("视口 %dx%d 渲染行数应为 %d，实际 %d", sz[0], sz[1], sz[1], len(lines))
		}
	}

	// Tab 1（成员画像）：coordinator 的 FillRatio=nil 必须诚实表达「驱动未上报」与「未知」，绝不伪造 0%！
	frameTab1 := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{
		"[F 论坛与记忆]", "[I ▲1 待介入]", "+ [N] 发起新蜂群",
		"1 成员", "2 聊天", "3 裁决与交付", "4 会议室",
		"Context 健康", "FRESH", "t4", "驱动未上报", "未知",
		"worker-r1", "STALE", "72%", "C2", "▲连错×3",
	} {
		if !strings.Contains(frameTab1, want) {
			t.Fatalf("Tab 1 画面缺少关键元素 %q\n%s", want, frameTab1)
		}
	}
	if strings.Contains(frameTab1, "0%") {
		t.Fatalf("FillRatio 为 nil 时绝不能伪造 0%%\n%s", frameTab1)
	}
	// 严禁出现旧微操按钮
	for _, forbidden := range []string{"[s 发指令]", "[c 停本轮]", "[R 重启]", "[x 终止]", "[F 广场论坛]"} {
		if strings.Contains(frameTab1, forbidden) {
			t.Fatalf("vNext 观察窗不应出现旧噪音元素 %q\n%s", forbidden, frameTab1)
		}
	}

	// 选中 worker-r1（第三行：coordinator -> verifier -> worker-r1），核验 Context 画像、分叉血缘、WorktreeDiff 与关联 Arbiter 记录
	runVNextKey(m, "j")
	runVNextKey(m, "j")
	frameWorker := stripANSIForTest(m.Render(140, 42))
	for _, want := range []string{
		"72%", "2 次", "compile:undefined-vnextStream",
		"nerv/worker-r1-tui", "+120 / -14", "ground_truth_handoff",
		"[d 交付Diff]",
	} {
		if !strings.Contains(frameWorker, want) {
			t.Fatalf("worker-r1 右栏画像缺少 %q\n%s", want, frameWorker)
		}
	}
	// 按 Enter 放大完整成员画像，滚动到底部核验关联 Arbiter 裁决与全量触达路径
	runVNextKey(m, "enter")
	runVNextKey(m, "G")
	frameWorkerZoom := stripANSIForTest(m.Render(140, 42))
	for _, want := range []string{"关联 Arbiter 裁决", "真相换血", "tui_views.go"} {
		if !strings.Contains(frameWorkerZoom, want) {
			t.Fatalf("worker-r1 放大画像缺少 %q\n%s", want, frameWorkerZoom)
		}
	}
	runVNextKey(m, "esc")

	// 按 d 打开 Z=+1 Unified Diff 着色浮层
	runVNextKey(m, "d")
	frameDiff := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"交付 Diff：worker-r1", "base 12345678", "含未提交改动", "BoardBackend", "+type BoardBackend"} {
		if !strings.Contains(frameDiff, want) {
			t.Fatalf("Unified Diff 浮层缺少 %q\n%s", want, frameDiff)
		}
	}
	runVNextKey(m, "esc")

	// Tab 2（聊天）：明文 dm:verifier + Spill 胶囊 + 活记忆胶囊 + v 键展开原文 + m 键纯净主对话
	runVNextKey(m, "2")
	frameTab2 := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"私信 @verifier", "[📎 溢出 · v 展开]", "[★ 活记忆]"} {
		if !strings.Contains(frameTab2, want) {
			t.Fatalf("Tab 2 聊天缺少 %q\n%s", want, frameTab2)
		}
	}
	// 当前光标停在最新消息 #3（含 spilled_uri），按 v 展开 Artifact 原文浮层
	runVNextKey(m, "v")
	frameArt := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"归档原文", "spill-report.txt", "P99=12ms"} {
		if !strings.Contains(frameArt, want) {
			t.Fatalf("Artifact 溢出原文浮层缺少 %q\n%s", want, frameArt)
		}
	}
	runVNextKey(m, "esc")

	// Tab 3（裁决与交付）：顶部红框未解决升级 + 中段 Worktree 交付分支 + 下段 Fresh Arbiter 裁决时间线
	runVNextKey(m, "3")
	frameTab3 := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{
		"1 项待人工介入", "serve.addr",
		"Worktree 交付分支", "nerv/worker-r1-tui",
		"Fresh Arbiter 裁决时间线", "真相换血", "[快照]",
	} {
		if !strings.Contains(frameTab3, want) {
			t.Fatalf("Tab 3 裁决与交付缺少 %q\n%s", want, frameTab3)
		}
	}
	// 下移到 Worktree 交付分支行，按 Enter 直开 Diff 浮层
	runVNextKey(m, "j")
	runVNextKey(m, "enter")
	frameDelivDiff := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameDelivDiff, "交付 Diff：worker-r1") || !strings.Contains(frameDelivDiff, "BoardBackend") {
		t.Fatalf("交付行按 Enter 应弹出 Unified Diff 浮层\n%s", frameDelivDiff)
	}
	runVNextKey(m, "esc")

	// 再下移到 Arbiter 裁决记录，按 Enter 看详情，再按 v 展开 snapshot_artifact
	runVNextKey(m, "j")
	runVNextKey(m, "enter")
	frameArbDetail := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameArbDetail, "同一编译错误指纹连续出现 3 次") || !strings.Contains(frameArbDetail, stubSnapshotSHA[:16]) {
		t.Fatalf("Arbiter 裁决详情缺少触发信号或快照 URI\n%s", frameArbDetail)
	}
	runVNextKey(m, "v")
	frameSnapArt := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameSnapArt, "Fresh Arbiter 现场快照原文") {
		t.Fatalf("Arbiter 快照按 v 应展开原文浮层\n%s", frameSnapArt)
	}
	runVNextKey(m, "esc")
	runVNextKey(m, "esc")

	// Tab 4（会议室）：开放讨论室 + 盲评会议室 + 兜底旧版无关联 debate + Enter 会议室详情悬浮卡 + v 展开归档原文
	runVNextKey(m, "4")
	frameTab4 := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"人机异步讨论", "[讨论]", "[进行中]", "[人类]", "[盲评]", "[已关闭]", "兼容旧版无关联会议室"} {
		if !strings.Contains(frameTab4, want) {
			t.Fatalf("Tab 4 会议室列表缺少 %q\n%s", want, frameTab4)
		}
	}
	// 移动到盲评会议室（第二行），Enter 弹出 Z=+1 会议室详情悬浮卡（同时展示盲评立场 + 时间序讨论流）
	runVNextKey(m, "j")
	runVNextKey(m, "enter")
	frameRoomCard := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{
		"会议室：", "claude-reviewer", "claude/opus-4-1", "14.2s",
		"codex-reviewer", "codex/gpt-5.4", "9.8s", "强烈赞成纯 Go stdlib",
		"时间序人机异步讨论流", "采纳两家盲评意见",
	} {
		if !strings.Contains(frameRoomCard, want) {
			t.Fatalf("Z=+1 会议室详情悬浮卡缺少 %q\n%s", want, frameRoomCard)
		}
	}
	runVNextKey(m, "v")
	frameDebateArt := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameDebateArt, "异构盲评完整归档") {
		t.Fatalf("会议室详情卡按 v 应展开 ResultURI 原文\n%s", frameDebateArt)
	}
	runVNextKey(m, "esc")
	runVNextKey(m, "esc")

	// 按 m 打开纯净主对话输入框（绝无「频道」输入框）并提交；普通主对话不应误清未决升级红点
	runVNextKey(m, "m")
	frameChatForm := stripANSIForTest(m.Render(140, 38))
	if strings.Contains(frameChatForm, "留空为主频道") {
		t.Fatalf("vNext 主对话表单不应包含频道输入框\n%s", frameChatForm)
	}
	runVNextText(m, "确认采用自动发现策略")
	runVNextKey(m, "ctrl+s")

	stub.mu.Lock()
	chatCount := len(stub.chatCalls)
	stub.mu.Unlock()
	if chatCount != 1 || stub.chatCalls[0].text != "确认采用自动发现策略" || len(stub.chatCalls[0].resolveEscalationIDs) != 0 {
		t.Fatalf("普通主对话提交异常: %+v", stub.chatCalls)
	}
	frameAfterChat := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameAfterChat, "[I ▲1 待介入]") {
		t.Fatalf("普通主对话不应误清顶栏待介入升级红点\n%s", frameAfterChat)
	}

	// 切回 Tab 3 选中未决升级项，按 r 逐条标记已处理后红点清零
	runVNextKey(m, "3")
	runVNextKey(m, "g")
	frameEscFooter := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameEscFooter, "r 标记已处理") {
		t.Fatalf("Tab 3 选中未决升级项时底栏/红框应提示 r 标记已处理\n%s", frameEscFooter)
	}
	runVNextKey(m, "r")
	frameAfterResolve := stripANSIForTest(m.Render(140, 38))
	if strings.Contains(frameAfterResolve, "[I ▲1 待介入]") {
		t.Fatalf("按 r 逐条消解后顶栏升级红点应清零\n%s", frameAfterResolve)
	}
}

func TestVNextTUIOverlaysMemoryMapInboxWizardPaletteAndStop(t *testing.T) {
	workMain := filepath.Join(t.TempDir(), "nerv-main")
	workSide := filepath.Join(t.TempDir(), "side-docs")
	stub := newVNextAPIStub("", workMain, workSide)
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		NowFn:   func() time.Time { return stub.now },
	})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}

	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Backend:      backend,
		InitialSwarm: "sw-vnext-1",
		Cwd:          workMain,
		FetchFn: func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return backend.FetchSnapshot(ctx, sid, workMain)
		},
		NowFn:  func() time.Time { return stub.now },
		Width:  140,
		Height: 38,
	})
	m.ApplySnapshot(snap, nil)

	// 1. F 论坛与记忆：默认论坛帖子子页 → Tab 切到项目活记忆 + 服务端 CJK FTS5 检索 + v 展开 SourceRefs
	runVNextKey(m, "F")
	frameForum := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"论坛与记忆", "论坛帖子", "项目活记忆", "[置顶]", "[ADR]", "ADR-01", "[n 发新帖]", "[r 异步回帖]", "[p 置顶/结帖]"} {
		if !strings.Contains(frameForum, want) {
			t.Fatalf("F 论坛与记忆默认子页缺少 %q\n%s", want, frameForum)
		}
	}
	runVNextKey(m, "tab")
	frameMem := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"项目活记忆", "mem://mem-1", "SQLite 活记忆", "[v 展开引用]"} {
		if !strings.Contains(frameMem, want) {
			t.Fatalf("F 活记忆子页缺少 %q\n%s", want, frameMem)
		}
	}
	if strings.Contains(frameMem, "[n 发新帖]") {
		t.Fatalf("活记忆子页不应出现论坛发新帖按钮\n%s", frameMem)
	}
	runVNextKey(m, "/")
	runVNextText(m, "FTS5")
	runVNextKey(m, "enter")
	frameMemSearch := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameMemSearch, "命中 1 条活记忆") {
		t.Fatalf("FTS5 检索后应命中 1 条活记忆\n%s", frameMemSearch)
	}
	runVNextKey(m, "v")
	frameMemRef := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameMemRef, "SQLite WAL + FTS5") {
		t.Fatalf("活记忆按 v 应展开 SourceRefs 原文\n%s", frameMemRef)
	}
	runVNextKey(m, "esc")
	runVNextKey(m, "esc")

	// 2. M 全局拓扑图（1 次 RTT PoolNode + HarnessCapability）
	runVNextKey(m, "M")
	frameMap := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"node-hub", "负载 2/8", "claude[fork·steer]", "node-leaf-gpu", "antigravity[fork]"} {
		if !strings.Contains(frameMap, want) {
			t.Fatalf("M 全局拓扑缺少 vNext PoolNode 能力信息 %q\n%s", want, frameMap)
		}
	}
	// 切到节点能力矩阵
	runVNextKey(m, "right")
	frameNodes := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameNodes, "实测 Harness 能力") || !strings.Contains(frameNodes, "2/8") {
		t.Fatalf("M 节点能力矩阵未切换为 vNext 列\n%s", frameNodes)
	}
	runVNextKey(m, "esc")

	// 3. I 极简人工升级队列（无 TCB 48B 签字框 / 无倒计时 / 无同意拒绝按钮）
	runVNextKey(m, "I")
	frameInbox := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"待人工介入", "serve.addr", "裁判升级原因", "[Enter 回复主控]"} {
		if !strings.Contains(frameInbox, want) {
			t.Fatalf("I 人工升级队列缺少 %q\n%s", want, frameInbox)
		}
	}
	for _, forbidden := range []string{"必须到浏览器签字", "短码", "[a 同意]", "[d 拒绝]"} {
		if strings.Contains(frameInbox, forbidden) {
			t.Fatalf("vNext 升级队列不应残留旧审批元素 %q\n%s", forbidden, frameInbox)
		}
	}
	runVNextKey(m, "esc")

	// 4. 1 g 本群协作星图（STALE / 连错 / ForkFrom）
	runVNextKey(m, "g")
	frameStar := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameStar, "worker-r1 ↶ worker-0") || !strings.Contains(frameStar, "连错×3") {
		t.Fatalf("1 g 协作星图缺少 vNext 换血血缘或连错预警\n%s", frameStar)
	}
	runVNextKey(m, "esc")

	// 5. N 2 字段新建蜂群向导（无配置档、无项目/蜂群双模式）
	runVNextKey(m, "N")
	frameWiz := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"发起新蜂群", "工作目录", "目标标题"} {
		if !strings.Contains(frameWiz, want) {
			t.Fatalf("N 新建向导缺少 %q\n%s", want, frameWiz)
		}
	}
	for _, forbidden := range []string{"配置档", "创建新项目"} {
		if strings.Contains(frameWiz, forbidden) {
			t.Fatalf("vNext 新建向导不应包含旧字段 %q\n%s", forbidden, frameWiz)
		}
	}
	runVNextText(m, "新发起观测群")
	runVNextKey(m, "enter")
	stub.mu.Lock()
	startCount := len(stub.startCalls)
	stub.mu.Unlock()
	if startCount != 1 || stub.startCalls[0]["title"] != "新发起观测群" || stub.startCalls[0]["work_dir"] != workMain {
		t.Fatalf("N 向导未正确调用 POST /v1/swarms: %+v", stub.startCalls)
	}

	// 6. Space 中文菜单：支持会议室与论坛与记忆命令及拼音首字母检索
	runVNextKey(m, "space")
	framePal := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"打开论坛与记忆", "新建会议室", "发主对话消息", "停止当前蜂群"} {
		if !strings.Contains(framePal, want) {
			t.Fatalf("vNext 操作菜单缺少 %q\n%s", want, framePal)
		}
	}
	for _, forbidden := range []string{"添加 AI 成员", "新建任务", "新建讨论室", "打开广场论坛"} {
		if strings.Contains(framePal, forbidden) {
			t.Fatalf("vNext 操作菜单不应包含旧噪音命令 %q\n%s", forbidden, framePal)
		}
	}
	runVNextText(m, "tz") // 拼音首字母检索「停止当前蜂群」
	framePalSearch := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(framePalSearch, "停止当前蜂群") {
		t.Fatalf("操作菜单拼音检索 tz 未命中停止当前蜂群\n%s", framePalSearch)
	}
	runVNextKey(m, "esc")

	// 7. X 键停止蜂群安全阀
	runVNextKey(m, "X")
	runVNextText(m, "stop")
	runVNextKey(m, "enter")
	stub.mu.Lock()
	stopCount := len(stub.stopCalls)
	stub.mu.Unlock()
	if stopCount != 1 {
		t.Fatalf("X 安全阀未调用 POST /v1/swarms/{id}/stop: %+v", stub.stopCalls)
	}
}

func TestVNextRunBoardTUILiveAndCleanShutdown(t *testing.T) {
	workMain := filepath.Join(t.TempDir(), "repo-live")
	stub := newVNextAPIStub("tok-live", workMain, filepath.Join(t.TempDir(), "repo-side"))
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		Token:   "tok-live",
		NowFn:   func() time.Time { return stub.now },
	})

	inR, inW := io.Pipe()
	defer inW.Close()
	var outBuf bytes.Buffer
	var outMu sync.Mutex
	safeOut := &lockedWriter{mu: &outMu, w: &outBuf}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- clitui.RunBoardTUI(ctx, clitui.BoardTUIConfig{
			IO:       clitui.IOStreams{In: inR, Out: safeOut, Err: io.Discard},
			Backend:  backend,
			Cwd:      workMain,
			Interval: 5 * time.Second,
			NowFn:    func() time.Time { return stub.now },
			Width:    132,
			Height:   34,
		})
	}()

	// 等待真实 Bubble Tea 程序渲染出 SSE ● LIVE 标识
	deadline := time.After(3 * time.Second)
	for {
		outMu.Lock()
		rendered := stripANSIForTest(outBuf.String())
		outMu.Unlock()
		if strings.Contains(rendered, "● LIVE") && strings.Contains(rendered, "[F 论坛与记忆]") {
			break
		}
		select {
		case <-deadline:
			outMu.Lock()
			got := stripANSIForTest(outBuf.String())
			outMu.Unlock()
			t.Fatalf("RunBoardTUI 超时未渲染出 ● LIVE 与 vNext 顶栏，当前输出长度=%d", len(got))
		case <-time.After(30 * time.Millisecond):
		}
	}

	// 发送 q 干净退出，核验无错误、无协程竞态泄漏
	_, _ = inW.Write([]byte("q"))
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("RunBoardTUI 退出异常: %v", err)
		}
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("RunBoardTUI 收到 q 后未能及时退出")
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// stripANSIForTest 去除 ANSI 颜色转义序列，便于断言可见文本。
func stripANSIForTest(s string) string {
	var b strings.Builder
	inEsc := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !inEsc {
			if c == 0x1b && i+1 < len(s) && s[i+1] == '[' {
				inEsc = true
				i++
				continue
			}
			b.WriteByte(c)
			continue
		}
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') {
			inEsc = false
		}
	}
	return b.String()
}

// TestVNextWorktreeDiffArrayContract 回归验证 GET /v1/swarms/{id} 返回的真实
// core.WorktreeDiff（changed_files 为 []string 或空省略）能被 VNextBackend 准确解码。
func TestVNextWorktreeDiffArrayContract(t *testing.T) {
	workDir := filepath.Join(t.TempDir(), "repo-wt-contract")
	now := time.Date(2026, 12, 29, 23, 0, 0, 0, time.UTC).Format(time.RFC3339)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"node_id": "local", "nodes": []any{}, "swarms": []any{}})
	})
	mux.HandleFunc("GET /v1/swarms", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"swarms": []map[string]any{{
				"id": "sw-wt", "title": "WT Contract", "work_dir": workDir,
				"project_id": "project.wt", "owner_id": "local", "status": "active",
				"active_agents": 2, "working_agents": 1, "waiting_agents": 1, "pending_escalations": 0,
				"head": 0, "updated_at": now,
			}},
			"agents": []map[string]any{},
		})
	})
	mux.HandleFunc("GET /v1/swarms/sw-wt", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"swarm": map[string]any{"id": "sw-wt", "work_dir": workDir, "status": "active"},
			"agents": []map[string]any{
				{
					"id": "ag-dirty", "swarm_id": "sw-wt", "name": "dirty-w", "role": "worker",
					"state": "working", "workspace": "worktree", "work_dir": workDir,
					"worktree_branch": "nerv-swarm/sw-wt/dirty-w",
					"worktree_diff": map[string]any{
						"changed_files": []string{"a.go", "sub/b.go"},
						"insertions":    18,
						"deletions":     4,
						"dirty":         true,
					},
				},
				{
					"id": "ag-clean", "swarm_id": "sw-wt", "name": "clean-w", "role": "worker",
					"state": "waiting", "workspace": "worktree", "work_dir": workDir,
					"worktree_branch": "nerv-swarm/sw-wt/clean-w",
					"worktree_diff": map[string]any{
						"insertions": 0,
						"deletions":  0,
						"dirty":      false,
					},
				},
			},
			"debates":         []any{},
			"arbiter_records": []any{},
			"escalations":     []any{},
			"head":            0,
		})
	})
	mux.HandleFunc("GET /v1/swarms/sw-wt/messages", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"messages": []any{}, "head": 0, "truncated": false})
	})
	mux.HandleFunc("GET /v1/memory", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"project_id": "project.wt", "entries": []any{}})
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-wt", workDir)
	if err != nil {
		t.Fatalf("解码真实 worktree_diff.changed_files 数组失败: %v", err)
	}
	var dirtyAg, cleanAg *clitui.BoardAgentItem
	for i := range snap.Agents {
		switch snap.Agents[i].Name {
		case "dirty-w":
			dirtyAg = &snap.Agents[i]
		case "clean-w":
			cleanAg = &snap.Agents[i]
		}
	}
	if dirtyAg == nil || dirtyAg.WorktreeDiff == nil || dirtyAg.WorktreeDiff.ChangedFiles != 2 || len(dirtyAg.WorktreeDiff.Files) != 2 || dirtyAg.WorktreeDiff.Files[1] != "sub/b.go" {
		t.Fatalf("dirty-w 的 WorktreeDiff 解析错误: %+v", dirtyAg)
	}
	if cleanAg == nil || cleanAg.WorktreeDiff == nil || cleanAg.WorktreeDiff.ChangedFiles != 0 || cleanAg.WorktreeDiff.Dirty {
		t.Fatalf("clean-w 的 WorktreeDiff 解析错误: %+v", cleanAg)
	}
}

// TestVNextSSESwitchTargetDoesNotClobberLive 回归验证切换单群 SSE 时，
// 旧流延迟退出不得用 setSwarmLive(false) 覆写新流已经建立的 LIVE 状态。
func TestVNextSSESwitchTargetDoesNotClobberLive(t *testing.T) {
	oldConnected := make(chan struct{}, 1)
	newConnected := make(chan struct{}, 1)

	mux := http.NewServeMux()
	// 让 /v1/events 返回 404，使 LIVE 状态完全由单群 SSE 决定。
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, _ *http.Request) {
		http.NotFound(w, nil)
	})
	mux.HandleFunc("GET /v1/swarms/{id}/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		sid := r.PathValue("id")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, ": ping\n\n")
		flusher.Flush()
		if sid == "sw-old" {
			select {
			case oldConnected <- struct{}{}:
			default:
			}
		} else if sid == "sw-new" {
			select {
			case newConnected <- struct{}{}:
			default:
			}
		}
		<-r.Context().Done()
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	var (
		mu         sync.Mutex
		liveStates []bool
	)
	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := backend.StartStream(ctx, func(msg any) {
		s := fmt.Sprintf("%#v", msg)
		if strings.Contains(s, "live:true") {
			mu.Lock()
			liveStates = append(liveStates, true)
			mu.Unlock()
		} else if strings.Contains(s, "live:false") {
			mu.Lock()
			liveStates = append(liveStates, false)
			mu.Unlock()
		}
	})
	stream.Start("sw-old")
	defer stream.Close()

	select {
	case <-oldConnected:
	case <-time.After(3 * time.Second):
		t.Fatal("旧单群 SSE 未连接")
	}

	stream.SwitchTarget("sw-new")
	select {
	case <-newConnected:
	case <-time.After(3 * time.Second):
		t.Fatal("新单群 SSE 未连接")
	}

	// 等待一小段时间确保旧流完全退出，验证最新状态必须稳定保持 live=true。
	deadline := time.After(2 * time.Second)
	for {
		mu.Lock()
		n := len(liveStates)
		last := false
		if n > 0 {
			last = liveStates[n-1]
		}
		mu.Unlock()
		if n >= 1 && last {
			time.Sleep(80 * time.Millisecond)
			mu.Lock()
			stillLive := len(liveStates) > 0 && liveStates[len(liveStates)-1]
			snapStates := append([]bool(nil), liveStates...)
			mu.Unlock()
			if !stillLive {
				t.Fatalf("旧流退出覆写了新流的 LIVE 状态: states=%v", snapStates)
			}
			return
		}
		select {
		case <-deadline:
			mu.Lock()
			snapStates := append([]bool(nil), liveStates...)
			mu.Unlock()
			t.Fatalf("切群后未能稳定处于 LIVE 状态: states=%v", snapStates)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// TestVNextRoomAndForumRESTContracts 验证全部 10 个 Room & Forum REST 契约方法、参数编码与鉴权错误暴露。
func TestVNextRoomAndForumRESTContracts(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1")

	workMain := filepath.Join(t.TempDir(), "repo-collab")
	workSide := filepath.Join(t.TempDir(), "repo-side")
	stub := newVNextAPIStub("tok-collab-10", workMain, workSide)
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	ctx := context.Background()

	// 未携带令牌调用 Room/Forum 端点必须显式报错（401），绝不静默吞错。
	unauth := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL})
	if _, err := unauth.ListRooms(ctx, "sw-vnext-1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("未认证调用 ListRooms 应返回 401，实际: %v", err)
	}
	if _, err := unauth.ListForumThreads(ctx, clitui.ListForumThreadsQuery{ProjectID: "project.nervmain"}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("未认证调用 ListForumThreads 应返回 401，实际: %v", err)
	}

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		Token:   "tok-collab-10",
		NowFn:   func() time.Time { return stub.now },
	})

	// 1. GET /v1/rooms?swarm_id=
	rooms, err := backend.ListRooms(ctx, "sw-vnext-1")
	if err != nil || len(rooms) != 2 || rooms[0].ID != "room-open-1" || rooms[1].ID != "room-blind-1" {
		t.Fatalf("ListRooms 返回异常: rooms=%+v err=%v", rooms, err)
	}

	// 2. POST /v1/rooms（blind 模式带 participants & rounds）
	createdRoom, err := backend.CreateRoom(ctx, clitui.CreateRoomRequest{
		SwarmID:      "sw-vnext-1",
		Topic:        "API 契约并发盲评",
		Mode:         "blind",
		Author:       "human",
		Participants: []string{"claude", "codex"},
		Rounds:       2,
	})
	if err != nil || createdRoom.ID == "" || createdRoom.Mode != "blind" || createdRoom.Status != "open" || createdRoom.AuthorType != "human" {
		t.Fatalf("CreateRoom 返回异常: room=%+v err=%v", createdRoom, err)
	}

	// 3. POST /v1/rooms/{id}/messages（人类异步发言带 reply_to_seq & refs）
	postedMsg, roomHead, err := backend.PostRoomMessage(ctx, createdRoom.ID, clitui.PostRoomMessageRequest{
		Text:       "@coordinator 请核对盲评边界条件",
		Author:     "human",
		ReplyToSeq: 0,
		Refs:       []string{"artifact://" + stubSpillSHA},
	})
	if err != nil || postedMsg.Seq != 1 || roomHead != 1 || postedMsg.AuthorType != "human" {
		t.Fatalf("PostRoomMessage 返回异常: msg=%+v head=%d err=%v", postedMsg, roomHead, err)
	}

	// 4. GET /v1/rooms/{id}?since=&limit=（校验消息流与关联盲评）
	blindDetail, err := backend.GetRoom(ctx, "room-blind-1", 0, 50)
	if err != nil || blindDetail.Room.ID != "room-blind-1" || len(blindDetail.Messages) != 2 || blindDetail.Head != 2 || blindDetail.Debate == nil || len(blindDetail.Debate.Participants) != 2 {
		t.Fatalf("GetRoom(room-blind-1) 返回异常: detail=%+v err=%v", blindDetail, err)
	}
	newDetail, err := backend.GetRoom(ctx, createdRoom.ID, 0, 50)
	if err != nil || len(newDetail.Messages) != 1 || newDetail.Head != 1 {
		t.Fatalf("GetRoom(createdRoom) 返回异常: detail=%+v err=%v", newDetail, err)
	}

	// 5. POST /v1/rooms/{id}/close
	closedRoom, err := backend.CloseRoom(ctx, createdRoom.ID, "已达成一致结论")
	if err != nil || closedRoom.Status != "closed" || closedRoom.Summary != "已达成一致结论" || closedRoom.ClosedAt == "" {
		t.Fatalf("CloseRoom 返回异常: room=%+v err=%v", closedRoom, err)
	}

	// 6. GET /v1/forum/threads?project_id=&q=&category=&status=&limit=
	allThreads, err := backend.ListForumThreads(ctx, clitui.ListForumThreadsQuery{ProjectID: "project.nervmain", Limit: 20})
	if err != nil || len(allThreads) != 3 || allThreads[0].Status != "pinned" {
		t.Fatalf("ListForumThreads 全量返回异常: threads=%+v err=%v", allThreads, err)
	}
	filteredThreads, err := backend.ListForumThreads(ctx, clitui.ListForumThreadsQuery{
		ProjectID: "project.nervmain",
		Query:     "socks5",
		Category:  "pitfall",
		Status:    "resolved",
		Limit:     10,
	})
	if err != nil || len(filteredThreads) != 1 || filteredThreads[0].ID != "th-3" {
		t.Fatalf("ListForumThreads 条件检索返回异常: threads=%+v err=%v", filteredThreads, err)
	}

	// 7. POST /v1/forum/threads
	createdThread, err := backend.CreateForumThread(ctx, clitui.CreateForumThreadRequest{
		ProjectID: "project.nervmain",
		SwarmID:   "sw-vnext-1",
		Category:  "question",
		Title:     "提问：如何避免 SSE 防抖丢失尾事件",
		Body:      "希望在 180ms 窗口内保留最新 event 名称触发精准刷新。",
		Author:    "human",
		Tags:      []string{"sse", "debounce"},
		Refs:      []string{"artifact://" + stubMemRefSHA},
	})
	if err != nil || createdThread.ID == "" || createdThread.Category != "question" || createdThread.Status != "open" || createdThread.AuthorType != "human" {
		t.Fatalf("CreateForumThread 返回异常: thread=%+v err=%v", createdThread, err)
	}

	// 8. POST /v1/forum/threads/{id}/replies
	postedReply, threadHead, err := backend.PostForumReply(ctx, createdThread.ID, clitui.PostForumReplyRequest{
		Text:   "@worker-r1 已通过 trailingSource/trailingEvent 修复尾缘防抖。",
		Author: "human",
		Refs:   []string{"artifact://" + stubSpillSHA},
	})
	if err != nil || postedReply.Seq != 1 || threadHead != 1 || postedReply.AuthorType != "human" {
		t.Fatalf("PostForumReply 返回异常: reply=%+v head=%d err=%v", postedReply, threadHead, err)
	}

	// 9. GET /v1/forum/threads/{id}?since=&limit=
	thDetail, err := backend.GetForumThread(ctx, createdThread.ID, 0, 50)
	if err != nil || thDetail.Thread.ID != createdThread.ID || len(thDetail.Replies) != 1 || thDetail.Head != 1 {
		t.Fatalf("GetForumThread 返回异常: detail=%+v err=%v", thDetail, err)
	}

	// 10. PATCH /v1/forum/threads/{id}（open → pinned → resolved → open）
	for _, nextStatus := range []string{"pinned", "resolved", "open"} {
		updated, err := backend.UpdateForumThreadStatus(ctx, createdThread.ID, nextStatus)
		if err != nil || updated.Status != nextStatus {
			t.Fatalf("UpdateForumThreadStatus(%s) 返回异常: thread=%+v err=%v", nextStatus, updated, err)
		}
	}
}

// TestVNextTUIRoomsHumanAsyncFlow 完整测试「4 会议室」列表、Inspector、Z=+1 详情悬浮卡、人类建房(n)、异步发言(r)、关闭(c) 与旧版 debate 兼容。
func TestVNextTUIRoomsHumanAsyncFlow(t *testing.T) {
	t.Parallel()
	workMain := filepath.Join(t.TempDir(), "repo-rooms-ui")
	stub := newVNextAPIStub("", workMain, filepath.Join(t.TempDir(), "repo-side"))
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		NowFn:   func() time.Time { return stub.now },
	})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}

	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Backend:      backend,
		InitialSwarm: "sw-vnext-1",
		Cwd:          workMain,
		FetchFn: func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return backend.FetchSnapshot(ctx, sid, workMain)
		},
		NowFn:  func() time.Time { return stub.now },
		Width:  150,
		Height: 42,
	})
	m.ApplySnapshot(snap, nil)

	// 1. 切到 4 会议室，验证右栏 Inspector 自动拉取并展示时间序人机异步讨论流
	runVNextKey(m, "4")
	frameList := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{
		"4 会议室", "[进行中]", "[讨论]", "[人类]",
		"[已关闭]", "[盲评]", "[Agent]",
		"人机异步讨论流", "#1", "#2", "[r 异步发言]", "[c 关闭会议室]", "[n 新建会议室]",
	} {
		if !strings.Contains(frameList, want) {
			t.Fatalf("4 会议室列表/Inspector 缺少 %q\n%s", want, frameList)
		}
	}

	// 2. Enter 打开开放会议室 Z=+1 详情卡，按 v 展开溢出 artifact，再按 r 发表人类异步发言（支持 @worker-r1）
	runVNextKey(m, "enter")
	frameRoom := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameRoom, "会议室：人机异步讨论") || !strings.Contains(frameRoom, "不阻塞正在执行的 worker") {
		t.Fatalf("Z=+1 开放会议室详情卡渲染异常\n%s", frameRoom)
	}
	runVNextKey(m, "v")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "P99=12ms") {
		t.Fatal("会议室详情卡按 v 应展开消息关联的 artifact:// 原文")
	}
	runVNextKey(m, "esc")

	// 在 Z=+1 详情卡内按 r 弹出 Z=+2 会议室异步发言表单并提交
	runVNextKey(m, "r")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "会议室异步发言") {
		t.Fatal("会议室详情卡内按 r 应弹出 Z=+2 会议室异步发言输入框")
	}
	runVNextText(m, "@worker-r1 同意异步轻提醒方案，请继续推进")
	runVNextKey(m, "ctrl+s")
	frameAfterReply := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameAfterReply, "#3") || !strings.Contains(frameAfterReply, "同意异步轻提醒方案") {
		t.Fatalf("提交异步发言后 Z=+1 会议室详情卡应立即刷新出 #3 消息\n%s", frameAfterReply)
	}

	// 在 Z=+1 详情卡内按 c 关闭当前打开的会议室
	runVNextKey(m, "c")
	frameAfterClose := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameAfterClose, "[已关闭]") {
		t.Fatalf("会议室详情卡内按 c 后状态应立即变为 [已关闭]\n%s", frameAfterClose)
	}
	runVNextKey(m, "esc")

	// 3. 在 4 会议室列表按 n 弹出 Z=+2 新建会议室表单：先建 open 自由讨论，再建 blind 盲评对抗（Tab + right 切换模式）
	runVNextKey(m, "n")
	runVNextText(m, "自由异步讨论：前端性能基准")
	runVNextKey(m, "enter")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "自由异步讨论：前端性能基准") {
		t.Fatal("新建 open 会议室后列表应展示新会议室")
	}

	runVNextKey(m, "n")
	runVNextText(m, "盲评对抗：是否引入缓存层")
	runVNextKey(m, "tab")
	runVNextKey(m, "right") // 切到 blind 盲评对抗
	runVNextKey(m, "enter")

	stub.mu.Lock()
	createCalls := append([]map[string]any(nil), stub.roomCreateCalls...)
	stub.mu.Unlock()
	if len(createCalls) != 2 || createCalls[0]["mode"] != "open" || createCalls[1]["mode"] != "blind" || createCalls[1]["author"] != "human" {
		t.Fatalf("新建会议室 REST 调用参数异常: %+v", createCalls)
	}

	// 4. 在 4 会议室列表直接按 r 发言、按 c 关闭新建的会议室
	runVNextKey(m, "r")
	runVNextText(m, "@coordinator 列表页直发异步观点")
	runVNextKey(m, "ctrl+s")
	runVNextKey(m, "c")

	stub.mu.Lock()
	msgCount := len(stub.roomMessageCalls)
	closeCount := len(stub.roomCloseCalls)
	stub.mu.Unlock()
	if msgCount != 2 || closeCount != 2 {
		t.Fatalf("期望 2 次会议室发言与 2 次关闭调用，实际 msg=%d close=%d", msgCount, closeCount)
	}

	// 5. 移动到末尾兜底展示的旧版无关联 room 的 debate，按 Enter 仍可打开异构盲评对比大卡
	runVNextKey(m, "G")
	runVNextKey(m, "enter")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "legacy-reviewer") {
		t.Fatal("无关联 room 的旧 debate 在 4 会议室按 Enter 应兜底打开异构盲评对比大卡")
	}
	runVNextKey(m, "esc")
}

// TestVNextTUIForumHumanAsyncFlow 完整测试「F 论坛与记忆」双子页切换、CJK 搜帖(/)、看帖(Enter/Esc)、展开原文(v)、发新帖(n)、异步回帖(r) 与状态轮换(p)。
func TestVNextTUIForumHumanAsyncFlow(t *testing.T) {
	t.Parallel()
	workMain := filepath.Join(t.TempDir(), "repo-forum-ui")
	stub := newVNextAPIStub("", workMain, filepath.Join(t.TempDir(), "repo-side"))
	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		NowFn:   func() time.Time { return stub.now },
	})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}

	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Backend:      backend,
		InitialSwarm: "sw-vnext-1",
		Cwd:          workMain,
		FetchFn: func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return backend.FetchSnapshot(ctx, sid, workMain)
		},
		NowFn:  func() time.Time { return stub.now },
		Width:  150,
		Height: 42,
	})
	m.ApplySnapshot(snap, nil)

	// 1. 按 F 打开「论坛与记忆」，默认展示「论坛帖子」列表
	runVNextKey(m, "F")
	frameForum := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{
		"工作台 › 论坛与记忆", "论坛帖子", "项目活记忆",
		"[置顶]", "[ADR]", "ADR-01", "[提案]", "[已解决]", "[踩坑]", "[人类]", "[Agent]",
	} {
		if !strings.Contains(frameForum, want) {
			t.Fatalf("F 论坛帖子列表缺少 %q\n%s", want, frameForum)
		}
	}

	// 2. 按 / 触发 CJK FTS5 即时搜索，Esc 清除恢复全部
	runVNextKey(m, "/")
	runVNextText(m, "代理")
	frameSearch := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameSearch, "命中 1 条帖子") || !strings.Contains(frameSearch, "socks5") {
		t.Fatalf("论坛 / 即时搜帖未命中预期结果\n%s", frameSearch)
	}
	runVNextKey(m, "esc")

	// 3. Enter 进入首帖（ADR-01）正文 + 全部异步回帖流，按 v 展开 artifact，按 Esc 返回帖子列表（仍留在 F 浮层内）
	runVNextKey(m, "enter")
	frameDetail := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{
		"工作台 › 论坛与记忆 › ADR-01", "帖子正文", "全部异步回帖",
		"#1", "[人类]", "archtest", "#2", "[Agent]", "worker-r1",
	} {
		if !strings.Contains(frameDetail, want) {
			t.Fatalf("论坛帖子详情流缺少 %q\n%s", want, frameDetail)
		}
	}
	runVNextKey(m, "v")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "P99=12ms") {
		t.Fatal("帖子详情内按 v 应展开溢出 artifact:// 原文")
	}
	runVNextKey(m, "esc") // 关闭 Artifact Z=+2，回到帖子详情
	runVNextKey(m, "esc") // 退出帖子详情，回到论坛帖子列表
	frameBackList := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameBackList, "工作台 › 论坛与记忆") || !strings.Contains(frameBackList, "[n 发新帖]") {
		t.Fatalf("帖子详情按 Esc 应返回帖子列表而非直接关闭 F 浮层\n%s", frameBackList)
	}

	// 4. 按 n 弹出 Z=+2 发新帖表单（标题 + Tab 切分类 + 正文 → POST /v1/forum/threads）
	runVNextKey(m, "n")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "发新帖 · 项目论坛") {
		t.Fatal("按 n 应弹出 Z=+2 论坛发新帖表单")
	}
	runVNextText(m, "ADR-02: 会议室与论坛统一走异步轻提醒")
	runVNextKey(m, "tab")
	runVNextKey(m, "right") // proposal
	runVNextKey(m, "right") // adr
	runVNextKey(m, "tab")
	runVNextText(m, "人类发帖与回帖均不中断运行中 Agent，@name 异步入队。")
	runVNextKey(m, "ctrl+s")

	stub.mu.Lock()
	createCount := len(stub.forumCreateCalls)
	createdCat := ""
	if createCount > 0 {
		createdCat = fmt.Sprint(stub.forumCreateCalls[0]["category"])
	}
	stub.mu.Unlock()
	if createCount != 1 || createdCat != "adr" {
		t.Fatalf("发新帖 REST 调用异常: count=%d category=%q calls=%+v", createCount, createdCat, stub.forumCreateCalls)
	}

	// 5. 进入新帖，按 r 发表人类异步回帖，并按 p 三次验证 open → pinned → resolved → open 完整轮换！
	runVNextKey(m, "enter")
	runVNextKey(m, "r")
	runVNextText(m, "@coordinator 补充异步回帖验收记录")
	runVNextKey(m, "ctrl+s")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "补充异步回帖验收记录") {
		t.Fatal("论坛异步回帖后帖子详情应立即刷新出新回帖")
	}

	for _, wantBadge := range []string{"[置顶]", "[已解决]", "[开放]"} {
		runVNextKey(m, "p")
		frameStatus := stripANSIForTest(m.Render(150, 42))
		if !strings.Contains(frameStatus, wantBadge) {
			t.Fatalf("按 p 轮换状态后期望展示 %q\n%s", wantBadge, frameStatus)
		}
	}

	stub.mu.Lock()
	patchCalls := append([]map[string]string(nil), stub.forumStatusPatchCall...)
	replyCount := len(stub.forumReplyCalls)
	stub.mu.Unlock()
	if replyCount != 1 {
		t.Fatalf("期望 1 次论坛回帖调用，实际 %d", replyCount)
	}
	if len(patchCalls) != 3 || patchCalls[0]["status"] != "pinned" || patchCalls[1]["status"] != "resolved" || patchCalls[2]["status"] != "open" {
		t.Fatalf("按 p 轮换状态序列应为 pinned → resolved → open，实际: %+v", patchCalls)
	}

	// 6. Tab 切换到项目活记忆，再 Tab 切回论坛帖子
	runVNextKey(m, "tab")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "mem://mem-1") {
		t.Fatal("F 浮层内按 Tab 应切换到项目活记忆子页")
	}
	runVNextKey(m, "tab")
	if !strings.Contains(stripANSIForTest(m.Render(150, 42)), "ADR-02") {
		t.Fatal("再次按 Tab 应切回论坛帖子子页")
	}
	runVNextKey(m, "esc")
}

// TestVNextUsageTelemetryStoppedRevivableAndSelectiveResolve 验证 P0 遥测台账、stopped 可复活提示与升级项逐条消解闭环：
// 1. SwarmSummary / SwarmDetail / AgentView 的 Usage 与 HolderUDS 完整解码并在顶栏、蜂群详情与成员检视器渲染；
// 2. cost_known_turns==0（含已上报 Token 与完全未上报两种场景）绝不伪造 $0.00；
// 3. stopped 成员在成员列表与右侧检视器清晰展示可复活提示与 Holder UDS；
// 4. 在 3 裁决与 I 队列中按 r 逐条调用 POST /v1/swarms/{id}/escalations/{esc_id}/resolve 并刷新红点计数。
func TestVNextUsageTelemetryStoppedRevivableAndSelectiveResolve(t *testing.T) {
	t.Parallel()
	workMain := filepath.Join(t.TempDir(), "repo-p0-telemetry")
	stub := newVNextAPIStub("tok-p0-telemetry", workMain, filepath.Join(t.TempDir(), "repo-side"))

	// 追加 1 个 stopped 可复活成员（已报 Token 但 cost_known_turns==0，验证绝不伪造 $0.00）与第 2 条待处理升级项。
	stub.agents["sw-vnext-1"] = append(stub.agents["sw-vnext-1"], map[string]any{
		"id":          "ag-paused",
		"swarm_id":    "sw-vnext-1",
		"name":        "paused-researcher",
		"role":        "worker",
		"state":       "stopped",
		"parent_name": "coordinator",
		"depth":       1,
		"owner_id":    "owner:alice",
		"node_id":     "node-leaf-gpu",
		"harness":     "opencode",
		"model":       "deepseek-r1",
		"workspace":   "inherit",
		"work_dir":    workMain,
		"session_id":  "sess-paused-1",
		"holder_uds":  "/tmp/nerv-swarm/holders/ag-paused.sock",
		"footprint": map[string]any{
			"owned_scope": "bench",
			"age_turns":   2,
			"badge":       "FRESH",
		},
		"usage": map[string]any{
			"turns":                  2,
			"usage_reported_turns":   2,
			"billable_input_tokens":  3500,
			"billable_output_tokens": 800,
			"cache_read_tokens":      12000,
			"known_cost_usd":         0,
			"cost_known_turns":       0,
			"cost_unknown_turns":     2,
			"total_duration_ms":      5400,
			"avg_duration_ms":        2700,
			"usage_coverage":         "full",
		},
		"created_at": stub.now.Add(-8 * time.Minute).Format(time.RFC3339),
		"updated_at": stub.now.Add(-3 * time.Minute).Format(time.RFC3339),
	})
	stub.escalations["sw-vnext-1"] = append(stub.escalations["sw-vnext-1"], map[string]any{
		"id":           "esc-2",
		"swarm_id":     "sw-vnext-1",
		"slice_id":     "slice-bench",
		"target_agent": "paused-researcher",
		"escalated_to": "human",
		"question":     "是否复活 paused-researcher 补充压测？",
		"reason":       "等待人工决定是否续跑",
		"resolved":     false,
		"created_at":   stub.now.Add(-4 * time.Minute).Format(time.RFC3339),
	})
	stub.swarms["sw-vnext-1"]["pending_escalations"] = 2

	ts := httptest.NewServer(stub.handler())
	defer ts.Close()

	// 未携带令牌调用 ResolveEscalation 必须返回 401，绝不吞错。
	unauth := clitui.NewVNextBackend(clitui.VNextBackendConfig{BaseURL: ts.URL})
	if _, err := unauth.ResolveEscalation(context.Background(), "sw-vnext-1", "esc-1"); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("未授权调用 ResolveEscalation 期望返回 401，实际: %v", err)
	}

	backend := clitui.NewVNextBackend(clitui.VNextBackendConfig{
		BaseURL: ts.URL,
		Token:   "tok-p0-telemetry",
		NowFn:   func() time.Time { return stub.now },
	})
	snap, err := backend.FetchSnapshot(context.Background(), "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("FetchSnapshot 失败: %v", err)
	}

	m := clitui.NewBoardTUIModelWithConfig(context.Background(), clitui.BoardTUIConfig{
		Backend:      backend,
		InitialSwarm: "sw-vnext-1",
		Cwd:          workMain,
		FetchFn: func(ctx context.Context, sid string) (clitui.BoardSnapshot, error) {
			return backend.FetchSnapshot(ctx, sid, workMain)
		},
		NowFn:  func() time.Time { return stub.now },
		Width:  150,
		Height: 42,
	})
	m.ApplySnapshot(snap, nil)

	// 1. 顶栏展示紧凑遥测与 ▲2 待介入；成员表对 stopped 成员展示 ↺ 可复活
	frame0 := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{
		"[I ▲2 待介入]",
		"Tok 18.2k/4.1k", "$0.192+", "42.6s", "[部分]",
		"paused-r", "↺ 可复活",
		"用量与耗时", "完整 (4/4 轮)", "入 5.2k · 出 1.1k", "$0.084",
	} {
		if !strings.Contains(frame0, want) {
			t.Fatalf("Tab 1 遥测与可复活展示缺少 %q\n%s", want, frame0)
		}
	}

	// 2. 选中 paused-researcher（深度排序：coordinator → paused-researcher → verifier → worker-r1）
	runVNextKey(m, "j")
	framePaused := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{
		"paused-researcher",
		"↺ 已停止 · 可复活恢复",
		"Holder 保活通道",
		"入 3.5k · 出 800",
		"读 12k · 写 0",
		"未知（0/2 轮上报计费）",
		"总 5.4s · 均 2.7s/轮",
	} {
		if !strings.Contains(framePaused, want) {
			t.Fatalf("stopped 成员检视器缺少 %q\n%s", want, framePaused)
		}
	}
	if strings.Contains(framePaused, "$0.00") {
		t.Fatalf("cost_known_turns==0 时绝不能伪造 $0.00\n%s", framePaused)
	}
	// 放大查看运行信息中的 Holder UDS
	runVNextKey(m, "enter")
	runVNextKey(m, "G")
	framePausedZoom := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(framePausedZoom, "ag-paused.sock") {
		t.Fatalf("成员详情放大视图应展示 Holder UDS\n%s", framePausedZoom)
	}
	runVNextKey(m, "esc")

	// 3. 切到 verifier（usage_coverage == "none", cost_known_turns == 0），核验诚实展示未上报且不伪造 $0.00
	runVNextKey(m, "j")
	frameVerifier := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{"未上报 (0/7 轮)", "驱动未上报", "未知（0/7 轮上报计费）", "总 10.0s"} {
		if !strings.Contains(frameVerifier, want) {
			t.Fatalf("none 覆盖度成员检视器缺少 %q\n%s", want, frameVerifier)
		}
	}
	if strings.Contains(frameVerifier, "$0.00") {
		t.Fatalf("none 覆盖度成员绝不能伪造 $0.00\n%s", frameVerifier)
	}

	// 4. 在 Tab 3 选中第 1 条未决升级（esc-1），按 r 逐条消解，验证精确调用 POST /escalations/esc-1/resolve 且保留 esc-2
	runVNextKey(m, "3")
	frameTab3Before := stripANSIForTest(m.Render(150, 42))
	for _, want := range []string{"2 项待人工介入", "r 标记已处理", "[r 标记已处理]"} {
		if !strings.Contains(frameTab3Before, want) {
			t.Fatalf("Tab 3 缺少逐条消解提示 %q\n%s", want, frameTab3Before)
		}
	}
	runVNextKey(m, "r")

	stub.mu.Lock()
	callsAfterFirst := append([][2]string(nil), stub.resolveCalls...)
	stub.mu.Unlock()
	if len(callsAfterFirst) != 1 || callsAfterFirst[0] != [2]string{"sw-vnext-1", "esc-1"} {
		t.Fatalf("Tab 3 按 r 未精确调用 ResolveEscalation(sw-vnext-1, esc-1): %+v", callsAfterFirst)
	}
	frameTab3AfterOne := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameTab3AfterOne, "[I ▲1 待介入]") || !strings.Contains(frameTab3AfterOne, "是否复活 paused-researcher") {
		t.Fatalf("逐条消解 esc-1 后应仅余 1 条升级（esc-2）\n%s", frameTab3AfterOne)
	}

	// 5. 打开 I 待人工介入浮层，按 r 逐条消解剩余的 esc-2，验证红点彻底清零
	runVNextKey(m, "I")
	frameInbox := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameInbox, "第 1 / 1 项") || !strings.Contains(frameInbox, "[r 标记已处理]") {
		t.Fatalf("I 浮层应展示剩余 1 项升级与 [r 标记已处理] 按钮\n%s", frameInbox)
	}
	runVNextKey(m, "r")
	stub.mu.Lock()
	callsAfterSecond := append([][2]string(nil), stub.resolveCalls...)
	stub.mu.Unlock()
	if len(callsAfterSecond) != 2 || callsAfterSecond[1] != [2]string{"sw-vnext-1", "esc-2"} {
		t.Fatalf("I 浮层按 r 未精确调用 ResolveEscalation(sw-vnext-1, esc-2): %+v", callsAfterSecond)
	}
	frameInboxEmpty := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameInboxEmpty, "当前没有待人工介入事项") {
		t.Fatalf("全部升级逐条消解后 I 浮层应展示空态提示\n%s", frameInboxEmpty)
	}
	runVNextKey(m, "esc")
	if strings.Contains(stripANSIForTest(m.Render(150, 42)), "待介入]") {
		t.Fatal("全部升级消解后顶栏不应残留待介入红点")
	}

	// 6. 打开 ? 帮助浮层确认已写明 r 逐条标记已处理说明
	runVNextKey(m, "?")
	frameHelp := stripANSIForTest(m.Render(150, 42))
	if !strings.Contains(frameHelp, "逐条标记已处理") {
		t.Fatalf("帮助浮层缺少 r 逐条标记已处理说明\n%s", frameHelp)
	}
	runVNextKey(m, "esc")
}
