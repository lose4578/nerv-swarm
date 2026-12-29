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

	swarms      map[string]map[string]any
	agents      map[string][]map[string]any
	messages    map[string][]map[string]any
	debates     map[string][]map[string]any
	arbiters    map[string][]map[string]any
	escalations map[string][]map[string]any
	artifacts   map[string]stubArtifact
	diffs       map[string]map[string]any
	memories    []map[string]any

	chatCalls      []stubChatCall
	startCalls     []map[string]string
	stopCalls      []string
	memoryQueries  []string
	sseGlobalConns int
	sseSwarmConns  []string
	lastEventIDs   []string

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
	swarmID string
	text    string
	refs    []string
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
				"head":                4,
				"updated_at":          now.Format(time.RFC3339),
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
			"arbiter_records": s.arbiters[sid],
			"escalations":     s.escalations[sid],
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
			Text string   `json:"text"`
			Refs []string `json:"refs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.chatCalls = append(s.chatCalls, stubChatCall{swarmID: sid, text: req.Text, refs: req.Refs})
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
		// 人类主对话回复后自动消解本群未解决升级红点
		for _, esc := range s.escalations[sid] {
			esc["resolved"] = true
			esc["resolved_at"] = s.now.Add(1 * time.Minute).Format(time.RFC3339)
		}
		if sw, ok := s.swarms[sid]; ok {
			sw["pending_escalations"] = 0
			sw["head"] = nextSeq
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": msg, "head": nextSeq})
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
	if len(snap.Debates) != 1 || len(snap.ArbiterRecords) != 1 || len(snap.Escalations) != 1 {
		t.Fatalf("辩论/裁决/升级数量异常: debates=%d arbiters=%d escalations=%d", len(snap.Debates), len(snap.ArbiterRecords), len(snap.Escalations))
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

	// 3. SendChat 自动消解升级红点 + StartSwarm + StopSwarm
	msg, head, err := backend.SendChat(ctx, "sw-vnext-1", "同意自动探测 serve.addr", []string{"artifact://" + stubSnapshotSHA})
	if err != nil || head != 4 || msg.Seq != 4 {
		t.Fatalf("SendChat 失败: msg=%+v head=%d err=%v", msg, head, err)
	}
	snapAfterChat, err := backend.FetchSnapshot(ctx, "sw-vnext-1", workMain)
	if err != nil {
		t.Fatalf("回复后重新拉取快照失败: %v", err)
	}
	if snapAfterChat.Summary.PendingEscalations != 0 || !snapAfterChat.Escalations[0].Resolved {
		t.Fatalf("人类主对话回复后应自动消解待介入升级红点: pending=%d esc=%+v", snapAfterChat.Summary.PendingEscalations, snapAfterChat.Escalations)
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
	if snap.SelectedSwarmID != "sw-vnext-1" || len(snap.Debates) != 1 || len(snap.ArbiterRecords) != 1 {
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

	// 3. 推送全局 SSE 状态事件
	stub.globalSSECh <- "event: arbiter\ndata: {\"kind\":\"arbiter\"}\n\n"
	waitEvent("vnext_global")

	// 4. 模拟单群断连重连，核验服务端收到 Last-Event-ID: 42
	stub.swarmSSECh <- "__CLOSE__"
	deadline := time.After(3 * time.Second)
	for {
		stub.mu.Lock()
		gotLastID := slicesContains(stub.lastEventIDs, "42")
		stub.mu.Unlock()
		if gotLastID {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("单群 SSE 重连后未携带 Last-Event-ID: 42，实收 %v", stub.lastEventIDs)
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
		"[F 项目活记忆]", "[I ▲1 待介入]", "+ [N] 发起新蜂群",
		"1 成员", "2 聊天", "3 裁决与交付", "4 盲评辩论",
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

	// Tab 4（盲评辩论）：列表 + Enter 异构对比大卡 + v 展开 ResultURI 原文
	runVNextKey(m, "4")
	frameTab4 := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"TUI 接入 vnext", "盲评 R1", "2/2", "已完成"} {
		if !strings.Contains(frameTab4, want) {
			t.Fatalf("Tab 4 盲评辩论列表缺少 %q\n%s", want, frameTab4)
		}
	}
	runVNextKey(m, "enter")
	frameDebateCard := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{
		"异构盲评：", "claude-reviewer", "claude/opus-4-1", "14.2s",
		"codex-reviewer", "codex/gpt-5.4", "9.8s", "强烈赞成纯 Go stdlib",
	} {
		if !strings.Contains(frameDebateCard, want) {
			t.Fatalf("Z=+1 异构盲评对比大卡缺少 %q\n%s", want, frameDebateCard)
		}
	}
	runVNextKey(m, "v")
	frameDebateArt := stripANSIForTest(m.Render(140, 38))
	if !strings.Contains(frameDebateArt, "异构盲评完整归档") {
		t.Fatalf("盲评大卡按 v 应展开 ResultURI 原文\n%s", frameDebateArt)
	}
	runVNextKey(m, "esc")
	runVNextKey(m, "esc")

	// 按 m 打开纯净主对话输入框（绝无「频道」输入框）并提交，验证自动消解升级红点！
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
	if chatCount != 1 || stub.chatCalls[0].text != "确认采用自动发现策略" {
		t.Fatalf("主对话提交未直达 POST /v1/swarms/{id}/chat: %+v", stub.chatCalls)
	}
	frameAfterChat := stripANSIForTest(m.Render(140, 38))
	if strings.Contains(frameAfterChat, "[I ▲1 待介入]") {
		t.Fatalf("回复主对话后顶栏升级红点应自动消解\n%s", frameAfterChat)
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

	// 1. F 项目活记忆 + 服务端 CJK FTS5 检索 + v 展开 SourceRefs + 禁用 n 发帖
	runVNextKey(m, "F")
	frameMem := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"项目活记忆", "mem://mem-1", "SQLite 活记忆", "[v 展开引用]"} {
		if !strings.Contains(frameMem, want) {
			t.Fatalf("F 活记忆浮层缺少 %q\n%s", want, frameMem)
		}
	}
	if strings.Contains(frameMem, "[n 发帖]") {
		t.Fatalf("vNext 活记忆浮层不应出现手工发帖按钮\n%s", frameMem)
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

	// 6. Space 中文菜单：裁剪出 vNext 命令集并支持拼音首字母检索
	runVNextKey(m, "space")
	framePal := stripANSIForTest(m.Render(140, 38))
	for _, want := range []string{"打开项目活记忆", "发主对话消息", "停止当前蜂群"} {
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
		if strings.Contains(rendered, "● LIVE") && strings.Contains(rendered, "[F 项目活记忆]") {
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
