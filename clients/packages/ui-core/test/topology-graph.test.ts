import assert from "node:assert/strict";
import test from "node:test";
import type {
  AgentView,
  Message,
  PoolNode,
  SwarmDetailResponse,
  SwarmSummary,
} from "@nerv/api-client";
import { buildClusterTopologyGraph, buildSwarmAgentGraph } from "../src/index";

const sampleNodes: PoolNode[] = [
  {
    node_id: "node-local",
    name: "mac-studio",
    local: true,
    online: true,
    os: "darwin",
    arch: "arm64",
    active_agents: 2,
    max_agents: 8,
    harnesses: [
      { name: "claude", available: true, version: "2.1.0", native_fork: true, native_steer: true, models: ["opus", "sonnet"] },
      { name: "codex", available: true, version: "0.9.0", native_fork: true, native_steer: false, models: ["o3"] },
    ],
  },
  {
    node_id: "node-gpu",
    name: "gpu-worker-01",
    local: false,
    online: true,
    os: "linux",
    arch: "amd64",
    active_agents: 1,
    max_agents: 4,
    harnesses: [
      { name: "gemini", available: true, version: "1.4.0", native_fork: false, native_steer: false, models: ["2.5-pro"] },
      { name: "cursor", available: false, unavailable_reason: "未检测到二进制", native_fork: false, native_steer: false },
    ],
  },
];

const sampleAgents: AgentView[] = [
  {
    id: "ag-coord",
    swarm_id: "sw-1",
    name: "coordinator",
    role: "coordinator",
    state: "waiting",
    depth: 0,
    owner_id: "alice",
    node_id: "node-local",
    harness: "claude",
    model: "opus",
    workspace: "inherit",
    work_dir: "/workspace/nerv-swarm",
    footprint: { age_turns: 4, error_streak: 0, badge: "FRESH" },
    created_at: "2026-12-30T00:00:00Z",
    updated_at: "2026-12-30T00:00:00Z",
  },
  {
    id: "ag-w1",
    swarm_id: "sw-1",
    name: "worker-1",
    role: "worker",
    state: "working",
    parent_name: "coordinator",
    depth: 1,
    owner_id: "alice",
    node_id: "node-local",
    harness: "codex",
    model: "o3",
    workspace: "worktree",
    work_dir: "/workspace/wt-w1",
    worktree_branch: "nerv/sw-1/worker-1",
    footprint: { age_turns: 11, error_streak: 0, fill_ratio: 0.42, badge: "WARM" },
    worktree_diff: { changed_files: ["src/api.ts"], insertions: 84, deletions: 12, dirty: true },
    created_at: "2026-12-30T00:01:00Z",
    updated_at: "2026-12-30T00:05:00Z",
  },
  {
    id: "ag-sub",
    swarm_id: "sw-1",
    name: "verifier-1",
    role: "verifier",
    state: "working",
    parent_name: "worker-1",
    depth: 2,
    owner_id: "alice",
    node_id: "node-gpu",
    harness: "gemini",
    workspace: "inherit",
    work_dir: "/workspace/wt-w1",
    footprint: { age_turns: 22, error_streak: 3, badge: "STALE" },
    created_at: "2026-12-30T00:02:00Z",
    updated_at: "2026-12-30T00:06:00Z",
  },
];

const sampleDetail: SwarmDetailResponse = {
  swarm: {
    id: "sw-1",
    title: "前端独立重构",
    work_dir: "/workspace/nerv-swarm",
    owner_id: "alice",
    status: "active",
    created_at: "2026-12-30T00:00:00Z",
    updated_at: "2026-12-30T00:06:00Z",
  },
  agents: sampleAgents,
  debates: [
    {
      id: "deb-1",
      swarm_id: "sw-1",
      owner_id: "alice",
      topic: "SSE 重连退避策略",
      channel: "debate:deb-1",
      blind: true,
      rounds: 2,
      participants: [{ name: "worker-1" }, { name: "verifier-1" }],
      status: "done",
      created_at: "2026-12-30T00:03:00Z",
      updated_at: "2026-12-30T00:04:00Z",
    },
  ],
  rooms: [
    {
      id: "room-1",
      swarm_id: "sw-1",
      topic: "协议对齐讨论室",
      mode: "open",
      status: "open",
      created_by: "coordinator",
      message_count: 3,
      created_at: "2026-12-30T00:04:00Z",
      updated_at: "2026-12-30T00:05:00Z",
    },
  ],
  arbiter_records: [],
  escalations: [],
  head: 4,
};

const sampleMessages: Message[] = [
  {
    seq: 1,
    swarm_id: "sw-1",
    sender_name: "human",
    actor_id: "alice",
    owner_id: "alice",
    text: "请开始实现 SDK",
    created_at: "2026-12-30T00:00:10Z",
  },
  {
    seq: 2,
    swarm_id: "sw-1",
    sender_name: "coordinator",
    actor_id: "ag-coord",
    owner_id: "alice",
    mentions: ["worker"], // 组前缀匹配 worker-1
    text: "@worker 请落地 api-client",
    created_at: "2026-12-30T00:01:20Z",
  },
  {
    seq: 3,
    swarm_id: "sw-1",
    channel: "dm:verifier-1",
    sender_name: "worker-1",
    actor_id: "ag-w1",
    owner_id: "alice",
    text: "私下请核查单测",
    created_at: "2026-12-30T00:04:30Z",
  },
  {
    seq: 4,
    swarm_id: "sw-1",
    channel: "dm:coordinator:verifier-1",
    sender_name: "verifier-1",
    actor_id: "ag-sub",
    owner_id: "alice",
    text: "双向规范私信反馈",
    created_at: "2026-12-30T00:05:10Z",
  },
];

test("buildSwarmAgentGraph: hierarchy 严格按 parent_name/depth 分层、解析组前缀与 DM 边且完全确定性", () => {
  const nowMs = Date.parse("2026-12-30T00:06:00Z");
  const g1 = buildSwarmAgentGraph(sampleDetail, sampleMessages, { layoutMode: "hierarchy", nowMs });
  const g2 = buildSwarmAgentGraph(sampleDetail, sampleMessages, { layoutMode: "hierarchy", nowMs });

  // 确定性断言：两次输入完全一致时输出字节级等价
  assert.deepEqual(g1, g2);

  const byId = new Map(g1.nodes.map((n) => [n.id, n]));
  assert.equal(byId.get("human")?.tier, 0);
  assert.equal(byId.get("ag-coord")?.tier, 1);
  assert.equal(byId.get("ag-w1")?.tier, 2);
  assert.equal(byId.get("ag-sub")?.tier, 3);
  assert.equal((byId.get("ag-coord")!.y) < (byId.get("ag-w1")!.y), true);
  assert.equal((byId.get("ag-w1")!.y) < (byId.get("ag-sub")!.y), true);

  // 校验 AgentView 字段完整映射（worktree_diff、healthBadge）
  assert.equal(byId.get("ag-w1")?.worktreeDiff?.insertions, 84);
  assert.equal(byId.get("ag-sub")?.healthBadge, "STALE");
  assert.equal(byId.get("debate:deb-1")?.nodeType, "debate");
  assert.equal(byId.get("room:room-1")?.nodeType, "room");

  // 校验边解析（human->coord、coord->worker-1 组前缀 mention、worker-1->verifier-1 单段 dm、verifier-1->coord 双向规范 dm）
  assert.equal(g1.edges.some((e) => e.kind === "mention" && e.source === "ag-coord" && e.target === "ag-w1"), true);
  assert.equal(g1.edges.some((e) => e.kind === "dm" && e.source === "ag-w1" && e.target === "ag-sub" && e.recentActive), true);
  assert.equal(g1.edges.some((e) => e.kind === "dm" && e.source === "ag-sub" && e.target === "ag-coord" && e.recentActive), true);
  assert.equal(g1.stats.staleAgents, 1);
  assert.equal(g1.stats.debateCount, 1);
  assert.equal(g1.stats.roomCount, 1);
  assert.equal(g1.stats.dmEdgeCount, 2);
});

test("buildSwarmAgentGraph: by_node 模式按物理 node_id 分组容器并绑定 PoolNode 元数据", () => {
  const nowMs = Date.parse("2026-12-30T00:06:00Z");
  const g = buildSwarmAgentGraph(sampleDetail, sampleMessages, {
    layoutMode: "by_node",
    nodes: sampleNodes,
    nowMs,
  });

  assert.equal(g.clusters.length, 2);
  assert.deepEqual(
    g.clusters.map((c) => c.entityId),
    ["node-local", "node-gpu"],
  );
  assert.equal(g.clusters[0]?.label, "mac-studio");
  assert.equal(g.clusters[0]?.memberIds.length, 2);
  assert.equal(g.clusters[1]?.memberIds.length, 1);
});

test("buildClusterTopologyGraph: 展示 Node ↔ Harness ↔ Swarm ↔ Room 关系且乱序输入布局确定", () => {
  const swarms: SwarmSummary[] = [
    {
      id: "sw-1",
      title: "前端独立重构",
      work_dir: "/workspace/nerv-swarm",
      project_id: "project.nerv",
      owner_id: "alice",
      status: "active",
      head: 4,
      agent_count: 3,
      active_agents: 3,
      working_agents: 2,
      waiting_agents: 1,
      pending_escalations: 0,
      debate_count: 1,
      created_at: "2026-12-30T00:00:00Z",
      updated_at: "2026-12-30T00:06:00Z",
    },
  ];

  const g1 = buildClusterTopologyGraph({
    nodes: sampleNodes,
    swarms,
    agents: sampleAgents,
    rooms: sampleDetail.rooms,
  });
  // 打乱节点与成员输入顺序，验证输出布局完全确定
  const g2 = buildClusterTopologyGraph({
    nodes: [...sampleNodes].reverse(),
    swarms,
    agents: [...sampleAgents].reverse(),
    rooms: sampleDetail.rooms,
  });

  assert.deepEqual(g1, g2);
  assert.equal(g1.stats.nodeCount, 2);
  assert.equal(g1.stats.harnessCount, 4);
  assert.equal(g1.stats.availableHarnessCount, 3);
  assert.equal(g1.stats.swarmCount, 1);
  assert.equal(g1.stats.roomCount, 1);

  // 校验 Harness -> Swarm 真实边（claude、codex、gemini 三条边）+ Swarm -> Room 一条边
  const harnessEdges = g1.edges.filter((e) => e.kind === "harness_swarm");
  assert.deepEqual(
    harnessEdges.map((e) => e.source),
    ["harness:node-gpu:gemini", "harness:node-local:claude", "harness:node-local:codex"],
  );
  assert.equal(g1.edges.some((e) => e.kind === "room_swarm" && e.target === "room:room-1"), true);
});
