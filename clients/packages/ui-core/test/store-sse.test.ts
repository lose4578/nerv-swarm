import assert from "node:assert/strict";
import test from "node:test";
import type {
  AgentInfo,
  ForumThread,
  Message,
  NervSSEEvent,
  Room,
  SwarmDetailResponse,
  SwarmSummary,
} from "@nerv/api-client";
import {
  applyMessagesPage,
  applySSEEvent,
  applySwarmDetail,
  applySwarmsList,
  createInitialConsoleState,
  createStore,
  describeAgentState,
  describeArbiterDecision,
  describeDebateStatus,
  describeForumCategory,
  describeForumThreadStatus,
  describeHealthBadge,
  describeRoomMode,
  describeRoomStatus,
  describeUsageCoverage,
  USAGE_COVERAGE_SEMANTICS,
} from "../src/index";

const baseAgent: AgentInfo = {
  id: "ag-coord",
  swarm_id: "sw-1",
  name: "coordinator",
  role: "coordinator",
  state: "waiting",
  depth: 0,
  owner_id: "alice",
  node_id: "node-local",
  harness: "claude",
  workspace: "inherit",
  work_dir: "/repo",
  footprint: { age_turns: 2, error_streak: 0, badge: "FRESH" },
  created_at: "2026-12-30T00:00:00Z",
  updated_at: "2026-12-30T00:00:00Z",
};

const baseSummary: SwarmSummary = {
  id: "sw-1",
  title: "主群",
  work_dir: "/repo",
  project_id: "project.abc",
  owner_id: "alice",
  status: "active",
  head: 1,
  agent_count: 1,
  active_agents: 1,
  working_agents: 0,
  waiting_agents: 1,
  pending_escalations: 0,
  debate_count: 0,
  created_at: "2026-12-30T00:00:00Z",
  updated_at: "2026-12-30T00:00:00Z",
};

const baseDetail: SwarmDetailResponse = {
  swarm: {
    id: "sw-1",
    title: "主群",
    work_dir: "/repo",
    owner_id: "alice",
    status: "active",
    created_at: "2026-12-30T00:00:00Z",
    updated_at: "2026-12-30T00:00:00Z",
  },
  agents: [
    {
      ...baseAgent,
      worktree_diff: { changed_files: ["a.ts"], insertions: 5, deletions: 1, dirty: true },
    },
  ],
  debates: [],
  rooms: [],
  arbiter_records: [],
  escalations: [],
  head: 1,
};

test("Store 与 applySSEEvent：去重、游标递增、保留 worktree_diff 与零闪烁引用稳定", () => {
  const store = createStore(createInitialConsoleState({ theme: "dark" }));
  let notifyCount = 0;
  const unsub = store.subscribe(() => {
    notifyCount += 1;
  });

  store.update((s) => applySwarmsList(s, { swarms: [baseSummary], agents: [baseAgent] }));
  store.update((s) => applySwarmDetail(s, baseDetail));
  assert.equal(notifyCount, 2);

  // 1. 收到新消息事件：按 seq 排序并推进 messagesHead 与 swarm summary head
  const msg2: Message = {
    seq: 2,
    swarm_id: "sw-1",
    sender_name: "coordinator",
    actor_id: "ag-coord",
    owner_id: "alice",
    text: "已分配任务",
    created_at: "2026-12-30T00:01:00Z",
  };
  const msgEvent: NervSSEEvent = {
    event: "message",
    id: "2",
    data: {
      kind: "message",
      swarm_id: "sw-1",
      seq: 2,
      message: msg2,
      published_at: "2026-12-30T00:01:00Z",
    },
  };
  store.update((s) => applySSEEvent(s, msgEvent));
  assert.equal(store.get().messages.length, 1);
  assert.equal(store.get().messagesHead, 2);
  assert.equal(store.get().swarms[0]?.head, 2);
  assert.equal(notifyCount, 3);

  // 重复投递完全相同的消息事件：严格零状态变更、不触发重绘
  const prevRef = store.get();
  store.update((s) => applySSEEvent(s, msgEvent));
  assert.equal(store.get(), prevRef);
  assert.equal(notifyCount, 3);

  // 2. 收到 agent_state 更新：状态切 working 且完整保留既有 worktree_diff，同时同步 holder_uds 与 usage
  const workingCoord: AgentInfo = {
    ...baseAgent,
    state: "working",
    holder_uds: "/tmp/nerv-coord.sock",
    footprint: { age_turns: 3, error_streak: 0, badge: "WARM" },
    usage: {
      turns: 2,
      usage_reported_turns: 2,
      billable_input_tokens: 1200,
      billable_output_tokens: 300,
      cache_read_tokens: 400,
      cache_write_tokens: 100,
      known_cost_usd: 0.05,
      cost_known_turns: 2,
      cost_unknown_turns: 0,
      total_duration_ms: 3000,
      avg_duration_ms: 1500,
      usage_coverage: "full",
    },
    updated_at: "2026-12-30T00:02:00Z",
  };
  store.update((s) =>
    applySSEEvent(s, {
      event: "agent_state",
      data: {
        kind: "agent_state",
        swarm_id: "sw-1",
        agent: workingCoord,
        published_at: "2026-12-30T00:02:00Z",
      },
    }),
  );
  assert.equal(store.get().swarmDetail?.agents[0]?.state, "working");
  assert.equal(store.get().swarmDetail?.agents[0]?.holder_uds, "/tmp/nerv-coord.sock");
  assert.equal(store.get().swarmDetail?.agents[0]?.usage?.known_cost_usd, 0.05);
  assert.equal(store.get().swarmDetail?.agents[0]?.worktree_diff?.insertions, 5);
  assert.equal(store.get().swarms[0]?.working_agents, 1);
  assert.equal(store.get().swarms[0]?.waiting_agents, 0);

  // 3. 收到 room 与 room_message、forum 与 forum_reply、debate 与 arbiter 事件
  const room1: Room = {
    id: "room-1",
    swarm_id: "sw-1",
    topic: "接口评审",
    mode: "open",
    status: "open",
    message_count: 1,
    created_at: "2026-12-30T00:03:00Z",
    updated_at: "2026-12-30T00:03:00Z",
  };
  store.update((s) => ({
    ...s,
    activeRoom: { room: room1, messages: [], head: 0 },
  }));
  store.update((s) =>
    applySSEEvent(s, {
      event: "room",
      data: {
        kind: "room",
        swarm_id: "sw-1",
        room: room1,
        room_message: {
          id: "rm-1",
          room_id: "room-1",
          swarm_id: "sw-1",
          seq: 1,
          author: "human",
          body: "同意方案 A",
          created_at: "2026-12-30T00:03:05Z",
        },
        published_at: "2026-12-30T00:03:05Z",
      },
    }),
  );
  assert.equal(store.get().rooms.length, 1);
  assert.equal(store.get().activeRoom?.messages.length, 1);
  assert.equal(store.get().activeRoom?.head, 1);

  const thread1: ForumThread = {
    id: "fth-1",
    project_id: "project.abc",
    swarm_id: "sw-1",
    category: "adr",
    title: "ADR: 纯 HTTP+SSE",
    body: "内容",
    author: "human",
    status: "pinned",
    reply_count: 1,
    created_at: "2026-12-30T00:04:00Z",
    updated_at: "2026-12-30T00:04:00Z",
  };
  store.update((s) => ({
    ...s,
    activeForumThread: { thread: thread1, replies: [], head: 0 },
  }));
  store.update((s) =>
    applySSEEvent(s, {
      event: "forum",
      data: {
        kind: "forum",
        swarm_id: "sw-1",
        forum_thread: thread1,
        forum_reply: {
          id: "fr-1",
          thread_id: "fth-1",
          seq: 1,
          author: "coordinator",
          body: "已落实",
          created_at: "2026-12-30T00:04:10Z",
        },
        published_at: "2026-12-30T00:04:10Z",
      },
    }),
  );
  assert.equal(store.get().forumThreads.length, 1);
  assert.equal(store.get().activeForumThread?.replies.length, 1);
  assert.equal(store.get().activeForumThread?.head, 1);

  store.update((s) =>
    applySSEEvent(s, {
      event: "arbiter",
      data: {
        kind: "arbiter",
        swarm_id: "sw-1",
        arbiter: {
          record_id: "arb-1",
          target_agent: "coordinator",
          decision: "nudge",
          reason: "提醒聚焦",
        },
        published_at: "2026-12-30T00:05:00Z",
      },
    }),
  );
  assert.equal(store.get().swarmDetail?.arbiter_records.length, 1);
  assert.equal(store.get().swarmDetail?.arbiter_records[0]?.decision, "nudge");

  // 4. snapshot 帧合并：推进游标并继续保留 worktree_diff
  store.update((s) =>
    applySSEEvent(s, {
      event: "snapshot",
      data: {
        swarm_id: "sw-1",
        agents: [workingCoord],
        debates: [],
        rooms: [room1],
        head: 9,
      },
    }),
  );
  assert.equal(store.get().messagesHead, 9);
  assert.equal(store.get().swarmDetail?.agents[0]?.worktree_diff?.insertions, 5);

  // 5. 分页拉取消息融合（早于现有消息也按 seq 升序归位）
  const msg1: Message = { ...msg2, seq: 1, text: "首条消息" };
  store.update((s) => applyMessagesPage(s, { messages: [msg1], head: 9, truncated: false }));
  assert.deepEqual(
    store.get().messages.map((m) => m.seq),
    [1, 2],
  );

  unsub();
});

test("vNext 语义徽章全枚举覆盖检查", () => {
  assert.equal(describeAgentState("working").label, "运行中");
  assert.equal(describeAgentState("waiting").label, "待命中");
  assert.equal(describeAgentState("stopped").label, "已停止");
  assert.equal(describeAgentState("killed").label, "已终止");

  assert.equal(describeHealthBadge("FRESH").tone, "ok");
  assert.equal(describeHealthBadge("STALE").needsHuman, true);

  assert.equal(describeDebateStatus("running").code, "RUNNING");
  assert.equal(describeRoomMode("blind").label, "盲评对抗");
  assert.equal(describeRoomStatus("closed").tone, "idle");
  assert.equal(describeForumCategory("adr").label, "架构决策");
  assert.equal(describeForumThreadStatus("pinned").tone, "signal");
  assert.equal(describeArbiterDecision("escalate_human").needsHuman, true);

  assert.equal(USAGE_COVERAGE_SEMANTICS.full.label, "完整遥测");
  assert.equal(USAGE_COVERAGE_SEMANTICS.partial.label, "部分上报");
  assert.equal(USAGE_COVERAGE_SEMANTICS.none.label, "无原生上报");
  assert.equal(describeUsageCoverage("full").tone, "ok");
  assert.equal(describeUsageCoverage("partial").tone, "warn");
  assert.equal(describeUsageCoverage("none").tone, "idle");
  assert.equal(describeUsageCoverage(undefined).label, "无原生上报");
});
