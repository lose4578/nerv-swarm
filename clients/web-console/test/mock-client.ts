// 真实结构化 Mock NervClient：完整覆盖蜂群、消息、Diff、制品、会议室、盲评、论坛、活记忆与 SSE 事件推送。

import type {
  AgentDiffResponse,
  AgentView,
  ArbiterEscalation,
  ArbiterRecord,
  ArtifactPayload,
  ChatRequest,
  ChatResponse,
  CloseRoomRequest,
  CreateForumThreadRequest,
  CreateRoomRequest,
  Debate,
  ForumReply,
  ForumThread,
  ForumThreadDetailResponse,
  ForumThreadResponse,
  GetAgentDiffParams,
  GetMessagesParams,
  HealthzResponse,
  ListForumThreadsParams,
  ListForumThreadsResponse,
  ListRoomsParams,
  ListRoomsResponse,
  ListSwarmsResponse,
  MemoryEntry,
  MemorySearchResponse,
  Message,
  MessagesResponse,
  NervClient,
  NervSSEEvent,
  PoolNode,
  PostForumReplyRequest,
  PostForumReplyResponse,
  PostRoomMessageRequest,
  PostRoomMessageResponse,
  ResolveEscalationResponse,
  Room,
  RoomDetailResponse,
  RoomMessage,
  RoomResponse,
  SearchMemoryParams,
  SSESubscription,
  StartSwarmRequest,
  StatusResponse,
  SubscribeSSEOptions,
  SwarmDetailResponse,
  SwarmInfo,
  SwarmResponse,
  SwarmSummary,
  UpdateForumThreadRequest,
  UsageSummary,
} from "@nerv/api-client";

export const SAMPLE_ARTIFACT_SHA = "a".repeat(64);
export const SAMPLE_DIFF_SHA = "b".repeat(64);

export interface MockNervHarness {
  readonly client: NervClient;
  readonly calls: Array<{ method: string; args: unknown[] }>;
  readonly emitGlobalSSE: (ev: NervSSEEvent) => void;
  readonly emitSwarmSSE: (swarmId: string, ev: NervSSEEvent) => void;
  readonly setGlobalSSEState: (state: "connecting" | "open" | "reconnecting" | "closed") => void;
}

export function createMockNervClient(): MockNervHarness {
  const now = "2026-12-30T08:00:00Z";
  const calls: Array<{ method: string; args: unknown[] }> = [];
  const record = (method: string, ...args: unknown[]) => calls.push({ method, args });

  const nodes: PoolNode[] = [
    {
      node_id: "node-local-1",
      name: "dev-workstation",
      local: true,
      online: true,
      os: "linux",
      arch: "amd64",
      active_agents: 2,
      max_agents: 8,
      last_seen_at: now,
      harnesses: [
        {
          name: "claude",
          available: true,
          binary: "/usr/local/bin/claude",
          version: "2.1.0",
          models: ["claude-sonnet-4-5", "claude-opus-4-6"],
          native_fork: true,
          native_steer: true,
        },
        {
          name: "codex",
          available: true,
          binary: "/usr/local/bin/codex",
          version: "0.42.0",
          models: ["gpt-5.2-codex"],
          native_fork: false,
          native_steer: true,
        },
        {
          name: "gemini",
          available: false,
          unavailable_reason: "未检测到 GEMINI_API_KEY 环境变量",
          native_fork: false,
          native_steer: false,
        },
      ],
    },
  ];

  const swarms: SwarmInfo[] = [
    {
      id: "sw_alpha",
      title: "Web Console vNext 恢复",
      work_dir: "/workspace/nerv-swarm",
      owner_id: "owner-local",
      status: "active",
      created_at: now,
      updated_at: now,
    },
  ];

  const agentsBySwarm = new Map<string, AgentView[]>([
    [
      "sw_alpha",
      [
        {
          id: "ag_coord",
          swarm_id: "sw_alpha",
          name: "coordinator",
          role: "coordinator",
          state: "waiting",
          depth: 0,
          owner_id: "owner-local",
          node_id: "node-local-1",
          harness: "claude",
          model: "claude-sonnet-4-5",
          effort: "high",
          workspace: "inherit",
          work_dir: "/workspace/nerv-swarm",
          footprint: {
            owned_scope: "全局编排",
            touched_paths: ["clients/web-console/src/console-app.ts"],
            age_turns: 6,
            error_streak: 0,
            compact_count: 1,
            fill_ratio: 0.32,
            badge: "FRESH",
            last_progress_at: now,
          },
          usage: {
            turns: 4,
            usage_reported_turns: 4,
            billable_input_tokens: 18500,
            billable_output_tokens: 3200,
            cache_read_tokens: 12000,
            cache_write_tokens: 2400,
            known_cost_usd: 0.35,
            cost_known_turns: 4,
            cost_unknown_turns: 0,
            total_duration_ms: 16000,
            avg_duration_ms: 4000,
            usage_coverage: "full",
          },
          created_at: now,
          updated_at: now,
        },
        {
          id: "ag_worker",
          swarm_id: "sw_alpha",
          name: "worker-ui",
          role: "worker",
          state: "working",
          parent_name: "coordinator",
          depth: 1,
          owner_id: "owner-local",
          node_id: "node-local-1",
          harness: "codex",
          model: "gpt-5.2-codex",
          workspace: "worktree",
          work_dir: "/workspace/wt-worker-ui",
          worktree_branch: "swarm/worker-ui",
          footprint: {
            owned_scope: "clients/web-console/**",
            touched_paths: ["clients/web-console/src/views/board.ts", "clients/web-console/static/styles.css"],
            age_turns: 14,
            error_streak: 2,
            compact_count: 2,
            fill_ratio: 0.74,
            badge: "AGING",
            last_progress_at: now,
          },
          usage: {
            turns: 3,
            usage_reported_turns: 2,
            billable_input_tokens: 9400,
            billable_output_tokens: 2100,
            cache_read_tokens: 4500,
            cache_write_tokens: 800,
            known_cost_usd: 0.18,
            cost_known_turns: 2,
            cost_unknown_turns: 1,
            total_duration_ms: 21000,
            avg_duration_ms: 7000,
            usage_coverage: "partial",
          },
          worktree_diff: {
            changed_files: ["clients/web-console/src/views/board.ts"],
            insertions: 48,
            deletions: 6,
            dirty: true,
          },
          created_at: now,
          updated_at: now,
        },
        {
          id: "ag_revive",
          swarm_id: "sw_alpha",
          name: "worker-revive",
          role: "verifier",
          state: "stopped",
          parent_name: "coordinator",
          depth: 1,
          owner_id: "owner-local",
          node_id: "node-local-1",
          harness: "gemini",
          workspace: "worktree",
          work_dir: "/workspace/wt-worker-revive",
          worktree_branch: "swarm/worker-revive",
          holder_uds: "/tmp/nerv-holder-ag_revive.sock",
          footprint: {
            owned_scope: "clients/packages/**",
            age_turns: 2,
            error_streak: 0,
            badge: "WARM",
            last_progress_at: now,
          },
          usage: {
            turns: 2,
            usage_reported_turns: 0,
            billable_input_tokens: 0,
            billable_output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            known_cost_usd: 0,
            cost_known_turns: 0,
            cost_unknown_turns: 2,
            total_duration_ms: 8000,
            avg_duration_ms: 4000,
            usage_coverage: "none",
          },
          created_at: now,
          updated_at: now,
        },
      ],
    ],
  ]);

  const messagesBySwarm = new Map<string, Message[]>([
    [
      "sw_alpha",
      [
        {
          seq: 1,
          swarm_id: "sw_alpha",
          channel: "main",
          sender_name: "human",
          actor_id: "human",
          owner_id: "owner-local",
          mentions: ["coordinator"],
          text: "请启动 @coordinator 检查 `artifact://" + SAMPLE_ARTIFACT_SHA + "`",
          refs: [`artifact://${SAMPLE_ARTIFACT_SHA}`],
          created_at: now,
        },
        {
          seq: 2,
          swarm_id: "sw_alpha",
          channel: "design",
          sender_name: "worker-ui",
          actor_id: "ag_worker",
          owner_id: "owner-local",
          mentions: ["coordinator"],
          text: "已完成初版样式迁移，完整报告见溢出制品。",
          spilled_uri: `artifact://${SAMPLE_DIFF_SHA}`,
          memory_note: "CSS 令牌对比度已通过 WCAG AA",
          done: true,
          created_at: now,
        },
      ],
    ],
  ]);

  const debates: Debate[] = [
    {
      id: "deb_1",
      swarm_id: "sw_alpha",
      owner_id: "owner-local",
      topic: "SSE 断线重连策略盲评",
      channel: "debate-1",
      blind: true,
      rounds: 1,
      status: "done",
      summary: "一致同意采用 Last-Event-ID + 指数退避。",
      result_uri: `artifact://${SAMPLE_ARTIFACT_SHA}`,
      participants: [
        {
          name: "claude-reviewer",
          harness: "claude",
          model: "claude-sonnet-4-5",
          round: 1,
          position: "建议使用 `Last-Event-ID` 精确续传。",
          artifact_uri: `artifact://${SAMPLE_ARTIFACT_SHA}`,
          duration_ms: 4200,
          submitted_at: now,
        },
        {
          name: "codex-reviewer",
          harness: "codex",
          model: "gpt-5.2-codex",
          round: 1,
          position: "补充首帧 snapshot 校验防游标漂移。",
          duration_ms: 3900,
          submitted_at: now,
        },
      ],
      created_at: now,
      updated_at: now,
    },
  ];

  const rooms: Room[] = [
    {
      id: "rm_blind_1",
      swarm_id: "sw_alpha",
      owner_id: "owner-local",
      topic: "SSE 断线重连策略盲评",
      mode: "blind",
      status: "open",
      created_by: "human",
      author_type: "human",
      debate_id: "deb_1",
      message_count: 1,
      created_at: now,
      updated_at: now,
    },
  ];

  const roomMessages = new Map<string, RoomMessage[]>([
    [
      "rm_blind_1",
      [
        {
          id: "rmsg_1",
          room_id: "rm_blind_1",
          swarm_id: "sw_alpha",
          seq: 1,
          author: "claude-reviewer",
          author_type: "agent",
          harness: "claude",
          body: "同意首帧 snapshot 同步策略。",
          artifact_uri: `artifact://${SAMPLE_ARTIFACT_SHA}`,
          created_at: now,
        },
      ],
    ],
  ]);

  const forumThreads: ForumThread[] = [
    {
      id: "th_adr_1",
      project_id: "nerv-swarm",
      swarm_id: "sw_alpha",
      category: "adr",
      title: "前端采用纯标准库零 innerHTML 架构决策",
      body: "所有视图通过 DOM textContent 构建，引用见 msg://1。",
      author: "coordinator",
      author_type: "agent",
      status: "open",
      tags: ["web-console", "security"],
      refs: ["msg://1"],
      reply_count: 1,
      created_at: now,
      updated_at: now,
    },
  ];

  const forumReplies = new Map<string, ForumReply[]>([
    [
      "th_adr_1",
      [
        {
          id: "fr_1",
          thread_id: "th_adr_1",
          seq: 1,
          author: "worker-ui",
          author_type: "agent",
          body: "构建门禁已覆盖全部 src 文件。",
          created_at: now,
        },
      ],
    ],
  ]);

  const memories: MemoryEntry[] = [
    {
      id: "mem_csp_1",
      uri: "mem://mem_csp_1",
      project_id: "nerv-swarm",
      swarm_id: "sw_alpha",
      author: "worker-ui",
      note: "静态构建必须拒绝任何内联 style 属性，确保 CSP style-src 'self' 稳定通过。",
      source_refs: [`artifact://${SAMPLE_ARTIFACT_SHA}`, "msg://2"],
      created_at: now,
    },
  ];

  const arbiterRecords: ArbiterRecord[] = [
    {
      id: "arb_1",
      swarm_id: "sw_alpha",
      target_agent: "worker-ui",
      arbiter_name: "fresh-arbiter-1",
      arbiter_harness: "claude",
      trigger_layer: "L2",
      trigger_kind: "error_streak",
      trigger_reason: "连续编译失败 2 次",
      decision: "nudge",
      reason: "建议先校验 package.json 导出路径再编译",
      snapshot_artifact: `artifact://${SAMPLE_ARTIFACT_SHA}`,
      duration_ms: 2100,
      created_at: now,
    },
  ];

  const escalations: ArbiterEscalation[] = [
    {
      id: "esc_1",
      swarm_id: "sw_alpha",
      target_agent: "worker-ui",
      escalated_to: "human",
      question: "是否允许修改外部端口监听默认值？",
      reason: "涉及默认配置边界变更",
      artifact_refs: [`artifact://${SAMPLE_ARTIFACT_SHA}`],
      resolved: false,
      created_at: now,
    },
    {
      id: "esc_2",
      swarm_id: "sw_alpha",
      target_agent: "worker-revive",
      escalated_to: "human",
      question: "是否跳过旧版兼容测试用例？",
      reason: "需要人工确认兼容性边界",
      resolved: false,
      created_at: now,
    },
  ];

  const artifacts = new Map<string, ArtifactPayload>([
    [
      SAMPLE_ARTIFACT_SHA,
      {
        sha256: SAMPLE_ARTIFACT_SHA,
        uri: `artifact://${SAMPLE_ARTIFACT_SHA}`,
        content_type: "text/markdown; charset=utf-8",
        filename: "plan.md",
        size: 64,
        encoding: "utf-8",
        content: "# 恢复方案\n\n采用 **零注入** 纯标准 DOM 渲染。",
        text: "# 恢复方案\n\n采用 **零注入** 纯标准 DOM 渲染。",
        bytes: new TextEncoder().encode("# 恢复方案\n\n采用 **零注入** 纯标准 DOM 渲染。"),
      },
    ],
    [
      SAMPLE_DIFF_SHA,
      {
        sha256: SAMPLE_DIFF_SHA,
        uri: `artifact://${SAMPLE_DIFF_SHA}`,
        content_type: "text/x-diff",
        filename: "board.diff",
        size: 92,
        encoding: "utf-8",
        content: "diff --git a/board.ts b/board.ts\n@@ -1,2 +1,3 @@\n+export const ok = true;\n-export const old = false;",
        text: "diff --git a/board.ts b/board.ts\n@@ -1,2 +1,3 @@\n+export const ok = true;\n-export const old = false;",
        bytes: new TextEncoder().encode("diff --git a/board.ts b/board.ts"),
      },
    ],
  ]);

  const globalSubs = new Set<SubscribeSSEOptions>();
  const swarmSubs = new Map<string, Set<SubscribeSSEOptions>>();

  const aggregateUsage = (ags: readonly AgentView[]): UsageSummary => {
    let turns = 0;
    let usageReportedTurns = 0;
    let billableInput = 0;
    let billableOutput = 0;
    let cacheRead = 0;
    let cacheWrite = 0;
    let knownCost = 0;
    let costKnownTurns = 0;
    let costUnknownTurns = 0;
    let totalDuration = 0;
    for (const ag of ags) {
      const u = ag.usage;
      if (!u || u.turns <= 0) continue;
      turns += u.turns;
      usageReportedTurns += u.usage_reported_turns;
      billableInput += u.billable_input_tokens;
      billableOutput += u.billable_output_tokens;
      cacheRead += u.cache_read_tokens;
      cacheWrite += u.cache_write_tokens;
      knownCost += u.known_cost_usd;
      costKnownTurns += u.cost_known_turns;
      costUnknownTurns += u.cost_unknown_turns;
      totalDuration += u.total_duration_ms;
    }
    const coverage =
      turns <= 0 || usageReportedTurns <= 0
        ? "none"
        : usageReportedTurns >= turns
          ? "full"
          : "partial";
    return {
      turns,
      usage_reported_turns: usageReportedTurns,
      billable_input_tokens: billableInput,
      billable_output_tokens: billableOutput,
      cache_read_tokens: cacheRead,
      cache_write_tokens: cacheWrite,
      known_cost_usd: Number(knownCost.toFixed(6)),
      cost_known_turns: costKnownTurns,
      cost_unknown_turns: costUnknownTurns,
      total_duration_ms: totalDuration,
      avg_duration_ms: turns > 0 ? Math.round(totalDuration / turns) : 0,
      usage_coverage: coverage,
    };
  };

  const buildSummaries = (): SwarmSummary[] =>
    swarms.map((sw) => {
      const ags = agentsBySwarm.get(sw.id) ?? [];
      const msgs = messagesBySwarm.get(sw.id) ?? [];
      const working = ags.filter((a) => a.state === "working").length;
      const waiting = ags.filter((a) => a.state === "waiting").length;
      const head = msgs.reduce((m, x) => (x.seq > m ? x.seq : m), 0);
      return {
        id: sw.id,
        title: sw.title,
        work_dir: sw.work_dir,
        project_id: "nerv-swarm",
        owner_id: sw.owner_id,
        status: sw.status,
        head,
        agent_count: ags.length,
        active_agents: working + waiting,
        working_agents: working,
        waiting_agents: waiting,
        pending_escalations: escalations.filter((e) => e.swarm_id === sw.id && !e.resolved).length,
        debate_count: debates.filter((d) => d.swarm_id === sw.id).length,
        usage: aggregateUsage(ags),
        created_at: sw.created_at,
        updated_at: sw.updated_at,
      };
    });

  const mock = {
    async healthz(): Promise<HealthzResponse> {
      record("healthz");
      return { ok: true, time: now, node_id: "node-local-1", version: "0.2.0-test" };
    },

    async getStatus(): Promise<StatusResponse> {
      record("getStatus");
      const sums = buildSummaries();
      return {
        node_id: "node-local-1",
        version: "0.2.0-test",
        nodes,
        swarms: sums,
        active_swarms: sums.filter((s) => s.status === "active").length,
        total_swarms: sums.length,
        updated_at: now,
      };
    },

    async listSwarms(): Promise<ListSwarmsResponse> {
      record("listSwarms");
      const allAgents: AgentView[] = [];
      for (const list of agentsBySwarm.values()) allAgents.push(...list);
      return { swarms: buildSummaries(), agents: allAgents };
    },

    async createSwarm(req: StartSwarmRequest = {}): Promise<SwarmResponse> {
      record("createSwarm", req);
      const created: SwarmInfo = {
        id: `sw_${swarms.length + 1}`,
        title: req.title || "新建蜂群",
        work_dir: req.work_dir || "/workspace/nerv-swarm",
        owner_id: "owner-local",
        status: "active",
        created_at: now,
        updated_at: now,
      };
      swarms.unshift(created);
      agentsBySwarm.set(created.id, []);
      messagesBySwarm.set(created.id, []);
      return { swarm: created };
    },

    async getSwarm(swarmId: string): Promise<SwarmDetailResponse> {
      record("getSwarm", swarmId);
      const sw = swarms.find((s) => s.id === swarmId) ?? swarms[0];
      const ags = agentsBySwarm.get(sw.id) ?? [];
      const msgs = messagesBySwarm.get(sw.id) ?? [];
      return {
        swarm: sw,
        agents: ags,
        debates: debates.filter((d) => d.swarm_id === sw.id),
        rooms: rooms.filter((r) => r.swarm_id === sw.id),
        arbiter_records: arbiterRecords.filter((r) => r.swarm_id === sw.id),
        escalations: escalations.filter((e) => e.swarm_id === sw.id),
        usage: aggregateUsage(ags),
        head: msgs.reduce((m, x) => (x.seq > m ? x.seq : m), 0),
      };
    },

    async stopSwarm(swarmId: string): Promise<SwarmResponse> {
      record("stopSwarm", swarmId);
      const idx = swarms.findIndex((s) => s.id === swarmId);
      if (idx >= 0) {
        swarms[idx] = { ...swarms[idx], status: "stopped" };
        return { swarm: swarms[idx] };
      }
      throw new Error(`未找到蜂群 ${swarmId}`);
    },

    async getMessages(swarmId: string, params?: GetMessagesParams): Promise<MessagesResponse> {
      record("getMessages", swarmId, params);
      const all = messagesBySwarm.get(swarmId) ?? [];
      let list = all;
      if (params?.seqs && params.seqs.length > 0) {
        const set = new Set(params.seqs);
        list = all.filter((m) => set.has(m.seq));
      } else if (params?.since !== undefined) {
        list = all.filter((m) => m.seq > params.since!);
      }
      return {
        messages: list,
        head: all.reduce((m, x) => (x.seq > m ? x.seq : m), 0),
        truncated: false,
      };
    },

    async postChat(swarmId: string, req: ChatRequest): Promise<ChatResponse> {
      record("postChat", swarmId, req);
      const list = messagesBySwarm.get(swarmId) ?? [];
      const seq = list.reduce((m, x) => (x.seq > m ? x.seq : m), 0) + 1;
      const msg: Message = {
        seq,
        swarm_id: swarmId,
        channel: "main",
        sender_name: "human",
        actor_id: "human",
        owner_id: "owner-local",
        text: req.text,
        refs: req.refs,
        created_at: now,
      };
      list.push(msg);
      messagesBySwarm.set(swarmId, list);
      if (req.resolve_escalation_ids && req.resolve_escalation_ids.length > 0) {
        const idSet = new Set(req.resolve_escalation_ids);
        for (let i = 0; i < escalations.length; i++) {
          const esc = escalations[i];
          if (esc.swarm_id === swarmId && idSet.has(esc.id) && !esc.resolved) {
            escalations[i] = { ...esc, resolved: true, resolved_at: now };
          }
        }
      }
      return { message: msg, head: seq };
    },

    async resolveEscalation(
      swarmId: string,
      escalationId: string,
    ): Promise<ResolveEscalationResponse> {
      record("resolveEscalation", swarmId, escalationId);
      const idx = escalations.findIndex((e) => e.swarm_id === swarmId && e.id === escalationId);
      if (idx < 0) throw new Error(`未找到升级事项 ${escalationId}`);
      const alreadyResolved = escalations[idx].resolved;
      if (!alreadyResolved) {
        escalations[idx] = { ...escalations[idx], resolved: true, resolved_at: now };
      }
      return {
        swarm_id: swarmId,
        escalation_id: escalationId,
        resolved_count: alreadyResolved ? 0 : 1,
        escalation: escalations[idx],
      };
    },

    async getAgentDiff(
      swarmId: string,
      agentName: string,
      params?: GetAgentDiffParams,
    ): Promise<AgentDiffResponse> {
      record("getAgentDiff", swarmId, agentName, params);
      const file = params?.file || "clients/web-console/src/views/board.ts";
      return {
        base_commit: params?.base || "48dc9a9",
        file,
        patch: `diff --git a/${file} b/${file}\n--- a/${file}\n+++ b/${file}\n@@ -10,2 +10,3 @@\n+export const rendered = true;\n-export const legacy = true;`,
        truncated: false,
        dirty: true,
      };
    },

    async getArtifact(shaOrUri: string): Promise<ArtifactPayload> {
      record("getArtifact", shaOrUri);
      const clean = shaOrUri.replace(/^artifact:\/\//i, "").toLowerCase();
      const hit = artifacts.get(clean);
      if (!hit) throw new Error(`未找到制品 ${shaOrUri}`);
      return hit;
    },

    async searchMemory(params?: SearchMemoryParams): Promise<MemorySearchResponse> {
      record("searchMemory", params);
      const q = (params?.q ?? "").trim().toLowerCase();
      const entries = memories.filter((m) => {
        if (params?.project_id && m.project_id !== params.project_id) return false;
        if (q && !m.note.toLowerCase().includes(q)) return false;
        return true;
      });
      return { project_id: params?.project_id || "nerv-swarm", query: params?.q, entries };
    },

    async listRooms(params?: ListRoomsParams): Promise<ListRoomsResponse> {
      record("listRooms", params);
      const filtered = params?.swarm_id ? rooms.filter((r) => r.swarm_id === params.swarm_id) : rooms;
      return { rooms: filtered.slice() };
    },

    async createRoom(req: CreateRoomRequest): Promise<RoomResponse> {
      record("createRoom", req);
      const room: Room = {
        id: `rm_${rooms.length + 1}`,
        swarm_id: req.swarm_id,
        owner_id: "owner-local",
        topic: req.topic,
        mode: req.mode || "open",
        status: "open",
        created_by: req.author || "human",
        author_type: req.author_type || "human",
        message_count: 0,
        created_at: now,
        updated_at: now,
      };
      rooms.unshift(room);
      roomMessages.set(room.id, []);
      return { room };
    },

    async getRoom(roomId: string): Promise<RoomDetailResponse> {
      record("getRoom", roomId);
      const room = rooms.find((r) => r.id === roomId) ?? rooms[0];
      const msgs = roomMessages.get(room.id) ?? [];
      const debate = room.debate_id ? debates.find((d) => d.id === room.debate_id) : undefined;
      return {
        room,
        messages: msgs.slice(),
        head: msgs.reduce((m, x) => (x.seq > m ? x.seq : m), 0),
        debate,
      };
    },

    async postRoomMessage(
      roomId: string,
      req: PostRoomMessageRequest,
    ): Promise<PostRoomMessageResponse> {
      record("postRoomMessage", roomId, req);
      const msgs = roomMessages.get(roomId) ?? [];
      const seq = msgs.reduce((m, x) => (x.seq > m ? x.seq : m), 0) + 1;
      const rm = rooms.find((r) => r.id === roomId);
      const msg: RoomMessage = {
        id: `rmsg_${seq}`,
        room_id: roomId,
        swarm_id: rm?.swarm_id || "sw_alpha",
        seq,
        author: req.author || "human",
        author_type: req.author_type || "human",
        body: req.text,
        reply_to_seq: req.reply_to_seq,
        refs: req.refs,
        created_at: now,
      };
      msgs.push(msg);
      roomMessages.set(roomId, msgs);
      if (rm) {
        const idx = rooms.indexOf(rm);
        rooms[idx] = { ...rm, message_count: msgs.length };
      }
      return { message: msg, head: seq };
    },

    async closeRoom(roomId: string, req: CloseRoomRequest = {}): Promise<RoomResponse> {
      record("closeRoom", roomId, req);
      const idx = rooms.findIndex((r) => r.id === roomId);
      if (idx < 0) throw new Error(`未找到会议室 ${roomId}`);
      rooms[idx] = { ...rooms[idx], status: "closed", summary: req.summary };
      return { room: rooms[idx] };
    },

    async listForumThreads(params?: ListForumThreadsParams): Promise<ListForumThreadsResponse> {
      record("listForumThreads", params);
      const q = (params?.q ?? "").trim().toLowerCase();
      const threads = forumThreads.filter((th) => {
        if (params?.project_id && th.project_id !== params.project_id) return false;
        if (params?.category && th.category !== params.category) return false;
        if (params?.status && th.status !== params.status) return false;
        if (q && !`${th.title}\n${th.body}`.toLowerCase().includes(q)) return false;
        return true;
      });
      return { project_id: params?.project_id || "nerv-swarm", threads };
    },

    async createForumThread(req: CreateForumThreadRequest): Promise<ForumThreadResponse> {
      record("createForumThread", req);
      const thread: ForumThread = {
        id: `th_${forumThreads.length + 1}`,
        project_id: req.project_id || "nerv-swarm",
        swarm_id: req.swarm_id,
        category: req.category || "discussion",
        title: req.title,
        body: req.body,
        author: req.author || "human",
        author_type: req.author_type || "human",
        status: "open",
        tags: req.tags,
        refs: req.refs,
        reply_count: 0,
        created_at: now,
        updated_at: now,
      };
      forumThreads.unshift(thread);
      forumReplies.set(thread.id, []);
      return { thread };
    },

    async getForumThread(threadId: string): Promise<ForumThreadDetailResponse> {
      record("getForumThread", threadId);
      const thread = forumThreads.find((t) => t.id === threadId) ?? forumThreads[0];
      const replies = forumReplies.get(thread.id) ?? [];
      return {
        thread,
        replies: replies.slice(),
        head: replies.reduce((m, x) => (x.seq > m ? x.seq : m), 0),
      };
    },

    async postForumReply(
      threadId: string,
      req: PostForumReplyRequest,
    ): Promise<PostForumReplyResponse> {
      record("postForumReply", threadId, req);
      const list = forumReplies.get(threadId) ?? [];
      const seq = list.reduce((m, x) => (x.seq > m ? x.seq : m), 0) + 1;
      const reply: ForumReply = {
        id: `fr_${seq}`,
        thread_id: threadId,
        seq,
        author: req.author || "human",
        author_type: req.author_type || "human",
        body: req.text,
        refs: req.refs,
        created_at: now,
      };
      list.push(reply);
      forumReplies.set(threadId, list);
      const idx = forumThreads.findIndex((t) => t.id === threadId);
      if (idx >= 0) {
        forumThreads[idx] = { ...forumThreads[idx], reply_count: list.length };
      }
      return { reply, head: seq };
    },

    async updateForumThread(
      threadId: string,
      req: UpdateForumThreadRequest,
    ): Promise<ForumThreadResponse> {
      record("updateForumThread", threadId, req);
      const idx = forumThreads.findIndex((t) => t.id === threadId);
      if (idx < 0) throw new Error(`未找到帖子 ${threadId}`);
      forumThreads[idx] = { ...forumThreads[idx], status: req.status };
      return { thread: forumThreads[idx] };
    },

    subscribeEvents(opts: SubscribeSSEOptions): SSESubscription {
      record("subscribeEvents");
      globalSubs.add(opts);
      opts.onStateChange?.("open");
      return {
        close() {
          globalSubs.delete(opts);
          opts.onStateChange?.("closed");
        },
        lastEventId: undefined,
        done: Promise.resolve(),
      };
    },

    subscribeSwarmEvents(swarmId: string, opts: SubscribeSSEOptions): SSESubscription {
      record("subscribeSwarmEvents", swarmId, opts.lastEventId);
      const set = swarmSubs.get(swarmId) ?? new Set<SubscribeSSEOptions>();
      set.add(opts);
      swarmSubs.set(swarmId, set);
      opts.onStateChange?.("open");
      return {
        close() {
          set.delete(opts);
          opts.onStateChange?.("closed");
        },
        lastEventId: opts.lastEventId !== undefined ? String(opts.lastEventId) : undefined,
        done: Promise.resolve(),
      };
    },
  } as unknown as NervClient;

  return {
    client: mock,
    calls,
    emitGlobalSSE: (ev) => {
      for (const s of globalSubs) s.onEvent(ev);
    },
    emitSwarmSSE: (swarmId, ev) => {
      for (const s of swarmSubs.get(swarmId) ?? []) s.onEvent(ev);
    },
    setGlobalSSEState: (state) => {
      for (const s of globalSubs) s.onStateChange?.(state);
    },
  };
}
