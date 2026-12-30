// NERV vNext 纯不可变响应式 ConsoleState Store 与 SSE 增量融合引擎（无 DOM 依赖）。

import type {
  AgentInfo,
  AgentView,
  ArbiterRecord,
  Debate,
  ForumReply,
  ForumThread,
  ForumThreadDetailResponse,
  ListSwarmsResponse,
  MemoryEntry,
  Message,
  MessagesResponse,
  NervSSEEvent,
  Room,
  RoomDetailResponse,
  RoomMessage,
  StatusResponse,
  SwarmDetailResponse,
  SwarmSummary,
  UsageSummary,
} from "@nerv/api-client";

export type ThemeMode = "dark" | "light";
export type ConnectionHealth = "connecting" | "live" | "reconnecting" | "disconnected";

export interface ConsoleState {
  readonly status: StatusResponse | null;
  readonly swarms: readonly SwarmSummary[];
  readonly agentsBySwarm: Readonly<Record<string, readonly AgentInfo[]>>;
  readonly activeSwarmId: string | null;
  readonly swarmDetail: SwarmDetailResponse | null;
  readonly messages: readonly Message[];
  readonly messagesHead: number;
  readonly rooms: readonly Room[];
  readonly activeRoom: RoomDetailResponse | null;
  readonly forumThreads: readonly ForumThread[];
  readonly activeForumThread: ForumThreadDetailResponse | null;
  readonly memories: readonly MemoryEntry[];
  readonly connection: ConnectionHealth;
  readonly theme: ThemeMode;
  readonly railCollapsed: boolean;
  readonly drawerWidth: number;
}

export interface InitialConsoleOptions {
  readonly theme?: ThemeMode;
  readonly railCollapsed?: boolean;
  readonly drawerWidth?: number;
}

export function createInitialConsoleState(opts?: InitialConsoleOptions): ConsoleState {
  return {
    status: null,
    swarms: [],
    agentsBySwarm: {},
    activeSwarmId: null,
    swarmDetail: null,
    messages: [],
    messagesHead: 0,
    rooms: [],
    activeRoom: null,
    forumThreads: [],
    activeForumThread: null,
    memories: [],
    connection: "connecting",
    theme: opts?.theme ?? "dark",
    railCollapsed: opts?.railCollapsed ?? false,
    drawerWidth: opts?.drawerWidth ?? 440,
  };
}

/** 轻量不可变响应式 Store：仅在状态引用发生实质变化时通知订阅者，杜绝无效重绘。 */
export interface Store<T> {
  get(): T;
  update(updater: (prev: T) => T): T;
  subscribe(listener: (state: T) => void): () => void;
}

export function createStore<T>(initial: T): Store<T> {
  let current = initial;
  const listeners = new Set<(state: T) => void>();
  return {
    get: () => current,
    update(updater) {
      const next = updater(current);
      if (next !== current) {
        current = next;
        for (const fn of listeners) fn(current);
      }
      return current;
    },
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
}

// ---------- 内部比较与归并工具 ----------

function sameStringArray(a?: readonly string[], b?: readonly string[]): boolean {
  const lenA = a?.length ?? 0;
  const lenB = b?.length ?? 0;
  if (lenA !== lenB) return false;
  for (let i = 0; i < lenA; i++) {
    if (a![i] !== b![i]) return false;
  }
  return true;
}

function sameMessage(a: Message, b: Message): boolean {
  return (
    a.seq === b.seq &&
    a.swarm_id === b.swarm_id &&
    (a.channel ?? "") === (b.channel ?? "") &&
    a.sender_name === b.sender_name &&
    a.text === b.text &&
    (a.summary ?? "") === (b.summary ?? "") &&
    (a.spilled_uri ?? "") === (b.spilled_uri ?? "") &&
    Boolean(a.done) === Boolean(b.done) &&
    sameStringArray(a.mentions, b.mentions) &&
    sameStringArray(a.refs, b.refs)
  );
}

function sameUsageSummary(a?: UsageSummary, b?: UsageSummary): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return (
    a.turns === b.turns &&
    a.usage_reported_turns === b.usage_reported_turns &&
    a.billable_input_tokens === b.billable_input_tokens &&
    a.billable_output_tokens === b.billable_output_tokens &&
    a.cache_read_tokens === b.cache_read_tokens &&
    a.cache_write_tokens === b.cache_write_tokens &&
    a.known_cost_usd === b.known_cost_usd &&
    a.cost_known_turns === b.cost_known_turns &&
    a.cost_unknown_turns === b.cost_unknown_turns &&
    a.total_duration_ms === b.total_duration_ms &&
    a.avg_duration_ms === b.avg_duration_ms &&
    a.usage_coverage === b.usage_coverage
  );
}

function sameAgentInfo(a: AgentInfo, b: AgentInfo): boolean {
  return (
    a.id === b.id &&
    a.swarm_id === b.swarm_id &&
    a.name === b.name &&
    a.role === b.role &&
    a.state === b.state &&
    (a.parent_name ?? "") === (b.parent_name ?? "") &&
    a.depth === b.depth &&
    (a.node_id ?? "") === (b.node_id ?? "") &&
    a.harness === b.harness &&
    (a.model ?? "") === (b.model ?? "") &&
    (a.effort ?? "") === (b.effort ?? "") &&
    a.workspace === b.workspace &&
    a.work_dir === b.work_dir &&
    (a.worktree_branch ?? "") === (b.worktree_branch ?? "") &&
    (a.holder_uds ?? "") === (b.holder_uds ?? "") &&
    (a.last_seq ?? 0) === (b.last_seq ?? 0) &&
    a.updated_at === b.updated_at &&
    a.footprint?.badge === b.footprint?.badge &&
    a.footprint?.age_turns === b.footprint?.age_turns &&
    a.footprint?.error_streak === b.footprint?.error_streak &&
    a.footprint?.fill_ratio === b.footprint?.fill_ratio &&
    a.footprint?.compact_count === b.footprint?.compact_count &&
    sameUsageSummary(a.usage, b.usage)
  );
}

function sameRoom(a: Room, b: Room): boolean {
  return (
    a.id === b.id &&
    a.status === b.status &&
    a.mode === b.mode &&
    a.topic === b.topic &&
    (a.summary ?? "") === (b.summary ?? "") &&
    (a.debate_id ?? "") === (b.debate_id ?? "") &&
    a.message_count === b.message_count &&
    a.updated_at === b.updated_at
  );
}

function sameForumThread(a: ForumThread, b: ForumThread): boolean {
  return (
    a.id === b.id &&
    a.status === b.status &&
    a.category === b.category &&
    a.title === b.title &&
    a.body === b.body &&
    a.reply_count === b.reply_count &&
    a.updated_at === b.updated_at
  );
}

/** 按单调 seq 去重合并消息列表，不假定 seq+1 连续（频道过滤天然稀疏）。 */
export function mergeMessages(
  existing: readonly Message[],
  incoming: readonly Message[],
): { readonly messages: readonly Message[]; readonly head: number; readonly changed: boolean } {
  if (incoming.length === 0) {
    const head = existing.reduce((m, item) => (item.seq > m ? item.seq : m), 0);
    return { messages: existing, head, changed: false };
  }

  const bySeq = new Map<number, Message>();
  for (const m of existing) {
    bySeq.set(m.seq, m);
  }

  let changed = false;
  let maxSeq = existing.reduce((m, item) => (item.seq > m ? item.seq : m), 0);

  for (const m of incoming) {
    if (m.seq > maxSeq) maxSeq = m.seq;
    const prev = bySeq.get(m.seq);
    if (!prev || !sameMessage(prev, m)) {
      bySeq.set(m.seq, m);
      changed = true;
    }
  }

  if (!changed) {
    return { messages: existing, head: maxSeq, changed: false };
  }

  const merged = Array.from(bySeq.values()).sort((a, b) => a.seq - b.seq);
  return { messages: merged, head: maxSeq, changed: true };
}

function upsertById<T extends { readonly id: string }>(
  list: readonly T[],
  item: T,
  isEqual?: (a: T, b: T) => boolean,
): { readonly list: readonly T[]; readonly changed: boolean; readonly inserted: boolean } {
  const idx = list.findIndex((x) => x.id === item.id);
  if (idx < 0) {
    return { list: [...list, item], changed: true, inserted: true };
  }
  if (isEqual && isEqual(list[idx], item)) {
    return { list, changed: false, inserted: false };
  }
  const next = list.slice();
  next[idx] = item;
  return { list: next, changed: true, inserted: false };
}

function upsertRoomMessage(
  list: readonly RoomMessage[],
  msg: RoomMessage,
): { readonly list: readonly RoomMessage[]; readonly changed: boolean } {
  const idx = list.findIndex((m) => (msg.seq > 0 ? m.seq === msg.seq : m.id === msg.id));
  if (idx >= 0) {
    const prev = list[idx];
    if (prev.id === msg.id && prev.body === msg.body && prev.seq === msg.seq) {
      return { list, changed: false };
    }
    const next = list.slice();
    next[idx] = msg;
    return { list: next, changed: true };
  }
  const next = [...list, msg].sort((a, b) => a.seq - b.seq);
  return { list: next, changed: true };
}

function upsertForumReply(
  list: readonly ForumReply[],
  reply: ForumReply,
): { readonly list: readonly ForumReply[]; readonly changed: boolean } {
  const idx = list.findIndex((r) => (reply.seq > 0 ? r.seq === reply.seq : r.id === reply.id));
  if (idx >= 0) {
    const prev = list[idx];
    if (prev.id === reply.id && prev.body === reply.body && prev.seq === reply.seq) {
      return { list, changed: false };
    }
    const next = list.slice();
    next[idx] = reply;
    return { list: next, changed: true };
  }
  const next = [...list, reply].sort((a, b) => a.seq - b.seq);
  return { list: next, changed: true };
}

function sortForumThreads(threads: readonly ForumThread[]): ForumThread[] {
  return threads.slice().sort((a, b) => {
    const pinA = a.status === "pinned" ? 0 : 1;
    const pinB = b.status === "pinned" ? 0 : 1;
    if (pinA !== pinB) return pinA - pinB;
    return b.updated_at.localeCompare(a.updated_at) || a.id.localeCompare(b.id);
  });
}

function mergeAgentViewsPreservingDiff(
  existing: readonly AgentView[],
  incoming: readonly AgentInfo[],
): readonly AgentView[] {
  const prevById = new Map(existing.map((a) => [a.id, a]));
  return incoming.map((ag) => {
    const prev = prevById.get(ag.id);
    if (!prev) return ag;
    return {
      ...ag,
      worktree_diff: prev.worktree_diff,
      worktree_diff_error: prev.worktree_diff_error,
    };
  });
}

function syncSwarmSummaryCounts(
  swarms: readonly SwarmSummary[],
  swarmId: string,
  agents: readonly AgentInfo[],
  extra?: { readonly pendingEscalations?: number; readonly usage?: UsageSummary },
): readonly SwarmSummary[] {
  const idx = swarms.findIndex((s) => s.id === swarmId);
  if (idx < 0) return swarms;

  let working = 0;
  let waiting = 0;
  for (const ag of agents) {
    if (ag.state === "working") working += 1;
    else if (ag.state === "waiting") waiting += 1;
  }
  const cur = swarms[idx];
  const active = working + waiting;
  const nextPending = extra?.pendingEscalations ?? cur.pending_escalations;
  const nextUsage = extra?.usage ?? cur.usage;
  if (
    cur.agent_count === agents.length &&
    cur.active_agents === active &&
    cur.working_agents === working &&
    cur.waiting_agents === waiting &&
    cur.pending_escalations === nextPending &&
    sameUsageSummary(cur.usage, nextUsage)
  ) {
    return swarms;
  }
  const next = swarms.slice();
  next[idx] = {
    ...cur,
    agent_count: agents.length,
    active_agents: active,
    working_agents: working,
    waiting_agents: waiting,
    pending_escalations: nextPending,
    usage: nextUsage,
  };
  return next;
}

// ---------- REST 快照写入纯函数 ----------

export function applyStatusSnapshot(state: ConsoleState, status: StatusResponse): ConsoleState {
  // 合并活跃摘要并保留已加载的非活跃摘要（若有）
  const activeById = new Map(status.swarms.map((s) => [s.id, s]));
  const mergedSwarms: SwarmSummary[] = [...status.swarms];
  for (const prev of state.swarms) {
    if (!activeById.has(prev.id) && prev.status === "stopped") {
      mergedSwarms.push(prev);
    }
  }
  return {
    ...state,
    status,
    swarms: mergedSwarms,
  };
}

export function applySwarmsList(state: ConsoleState, resp: ListSwarmsResponse): ConsoleState {
  let agentsBySwarm = state.agentsBySwarm;
  if (resp.agents) {
    const grouped: Record<string, AgentInfo[]> = {};
    for (const ag of resp.agents) {
      if (!grouped[ag.swarm_id]) grouped[ag.swarm_id] = [];
      grouped[ag.swarm_id].push(ag);
    }
    agentsBySwarm = grouped;
  }
  return {
    ...state,
    swarms: resp.swarms,
    agentsBySwarm,
  };
}

export function applySwarmDetail(state: ConsoleState, detail: SwarmDetailResponse): ConsoleState {
  const swarmId = detail.swarm.id;
  const switchingSwarm = state.activeSwarmId !== null && state.activeSwarmId !== swarmId;
  const nextHead = switchingSwarm ? detail.head : Math.max(state.messagesHead, detail.head);
  const nextMessages = switchingSwarm ? [] : state.messages;

  // 合并会议室列表（保留其他蜂群已加载的会议室）
  const detailRoomIds = new Set(detail.rooms.map((r) => r.id));
  const mergedRooms: Room[] = [
    ...state.rooms.filter((r) => r.swarm_id !== swarmId && !detailRoomIds.has(r.id)),
    ...detail.rooms,
  ];

  const nextAgentsBySwarm: Record<string, readonly AgentInfo[]> = {
    ...state.agentsBySwarm,
    [swarmId]: detail.agents,
  };

  return {
    ...state,
    activeSwarmId: swarmId,
    swarmDetail: detail,
    messages: nextMessages,
    messagesHead: nextHead,
    rooms: mergedRooms,
    agentsBySwarm: nextAgentsBySwarm,
    swarms: syncSwarmSummaryCounts(state.swarms, swarmId, detail.agents, {
      pendingEscalations: detail.escalations.filter((e) => !e.resolved).length,
      usage: detail.usage,
    }),
  };
}

export function applyMessagesPage(
  state: ConsoleState,
  resp: MessagesResponse,
  opts?: { readonly replace?: boolean },
): ConsoleState {
  if (opts?.replace) {
    const sorted = resp.messages.slice().sort((a, b) => a.seq - b.seq);
    const maxMsgSeq = sorted.length > 0 ? sorted[sorted.length - 1].seq : 0;
    const head = Math.max(resp.head, maxMsgSeq);
    return {
      ...state,
      messages: sorted,
      messagesHead: head,
    };
  }

  const merged = mergeMessages(state.messages, resp.messages);
  const nextHead = Math.max(state.messagesHead, resp.head, merged.head);
  if (!merged.changed && nextHead === state.messagesHead) {
    return state;
  }
  return {
    ...state,
    messages: merged.messages,
    messagesHead: nextHead,
  };
}

// ---------- 核心 SSE 增量融合纯函数 ----------

/** 将单条 SSE 实时事件无闪烁、幂等、游标递增地融合进 ConsoleState。 */
export function applySSEEvent(state: ConsoleState, event: NervSSEEvent): ConsoleState {
  switch (event.event) {
    case "message": {
      const msg = event.data.message;
      if (!msg) return state;

      let nextSwarms = state.swarms;
      const swarmIdx = state.swarms.findIndex((s) => s.id === msg.swarm_id);
      if (swarmIdx >= 0 && msg.seq > state.swarms[swarmIdx].head) {
        const copy = state.swarms.slice();
        copy[swarmIdx] = {
          ...copy[swarmIdx],
          head: msg.seq,
          updated_at: msg.created_at || copy[swarmIdx].updated_at,
        };
        nextSwarms = copy;
      }

      const isActiveSwarm =
        state.activeSwarmId === msg.swarm_id || state.swarmDetail?.swarm.id === msg.swarm_id;
      if (!isActiveSwarm) {
        return nextSwarms === state.swarms ? state : { ...state, swarms: nextSwarms };
      }

      const merged = mergeMessages(state.messages, [msg]);
      const nextHead = Math.max(state.messagesHead, msg.seq, merged.head);
      let nextDetail = state.swarmDetail;
      if (nextDetail && nextDetail.swarm.id === msg.swarm_id && nextHead > nextDetail.head) {
        nextDetail = { ...nextDetail, head: nextHead };
      }

      if (
        !merged.changed &&
        nextHead === state.messagesHead &&
        nextDetail === state.swarmDetail &&
        nextSwarms === state.swarms
      ) {
        return state;
      }

      return {
        ...state,
        swarms: nextSwarms,
        swarmDetail: nextDetail,
        messages: merged.messages,
        messagesHead: nextHead,
      };
    }

    case "agent_state": {
      const agent = event.data.agent;
      if (!agent) return state;

      const prevList = state.agentsBySwarm[agent.swarm_id] ?? [];
      const upsertedMap = upsertById(prevList, agent, sameAgentInfo);
      const nextAgentsBySwarm = upsertedMap.changed
        ? { ...state.agentsBySwarm, [agent.swarm_id]: upsertedMap.list }
        : state.agentsBySwarm;

      let nextDetail = state.swarmDetail;
      if (nextDetail && nextDetail.swarm.id === agent.swarm_id) {
        const prevViews = nextDetail.agents;
        const idx = prevViews.findIndex((a) => a.id === agent.id);
        if (idx < 0) {
          nextDetail = { ...nextDetail, agents: [...prevViews, agent] };
        } else if (!sameAgentInfo(prevViews[idx], agent)) {
          const copy = prevViews.slice();
          // 保留现有 worktree_diff 缓存，避免高频状态推送导致 diff 闪烁消失
          copy[idx] = {
            ...agent,
            worktree_diff: prevViews[idx].worktree_diff,
            worktree_diff_error: prevViews[idx].worktree_diff_error,
          };
          nextDetail = { ...nextDetail, agents: copy };
        }
      }

      const nextSwarms = syncSwarmSummaryCounts(
        state.swarms,
        agent.swarm_id,
        nextDetail?.swarm.id === agent.swarm_id ? nextDetail.agents : upsertedMap.list,
      );

      if (
        nextAgentsBySwarm === state.agentsBySwarm &&
        nextDetail === state.swarmDetail &&
        nextSwarms === state.swarms
      ) {
        return state;
      }

      return {
        ...state,
        swarms: nextSwarms,
        agentsBySwarm: nextAgentsBySwarm,
        swarmDetail: nextDetail,
      };
    }

    case "debate": {
      const debate = event.data.debate;
      if (!debate) return state;

      let nextDetail = state.swarmDetail;
      let nextSwarms = state.swarms;
      if (nextDetail && nextDetail.swarm.id === debate.swarm_id) {
        const res = upsertById(
          nextDetail.debates,
          debate,
          (a: Debate, b: Debate) =>
            a.status === b.status &&
            a.updated_at === b.updated_at &&
            (a.summary ?? "") === (b.summary ?? "") &&
            a.participants.length === b.participants.length,
        );
        if (res.changed) {
          nextDetail = { ...nextDetail, debates: res.list };
          const sIdx = state.swarms.findIndex((s) => s.id === debate.swarm_id);
          if (sIdx >= 0 && state.swarms[sIdx].debate_count !== res.list.length) {
            const copy = state.swarms.slice();
            copy[sIdx] = { ...copy[sIdx], debate_count: res.list.length };
            nextSwarms = copy;
          }
        }
      }

      let nextActiveRoom = state.activeRoom;
      if (nextActiveRoom && nextActiveRoom.room.debate_id === debate.id) {
        nextActiveRoom = { ...nextActiveRoom, debate };
      }

      if (
        nextDetail === state.swarmDetail &&
        nextSwarms === state.swarms &&
        nextActiveRoom === state.activeRoom
      ) {
        return state;
      }

      return {
        ...state,
        swarms: nextSwarms,
        swarmDetail: nextDetail,
        activeRoom: nextActiveRoom,
      };
    }

    case "room": {
      const room = event.data.room;
      const roomMsg = event.data.room_message;
      if (!room && !roomMsg) return state;

      let nextRooms = state.rooms;
      let nextDetail = state.swarmDetail;
      if (room) {
        const res = upsertById(state.rooms, room, sameRoom);
        if (res.changed) nextRooms = res.list;

        if (nextDetail && nextDetail.swarm.id === room.swarm_id) {
          const dRes = upsertById(nextDetail.rooms, room, sameRoom);
          if (dRes.changed) nextDetail = { ...nextDetail, rooms: dRes.list };
        }
      }

      let nextActiveRoom = state.activeRoom;
      const targetRoomId = room?.id ?? roomMsg?.room_id;
      if (nextActiveRoom && targetRoomId && nextActiveRoom.room.id === targetRoomId) {
        const updatedRoom = room ?? nextActiveRoom.room;
        const msgRes = roomMsg
          ? upsertRoomMessage(nextActiveRoom.messages, roomMsg)
          : { list: nextActiveRoom.messages, changed: false };
        const nextHead = roomMsg
          ? Math.max(nextActiveRoom.head, roomMsg.seq)
          : nextActiveRoom.head;
        const roomChanged = !sameRoom(nextActiveRoom.room, updatedRoom);
        if (roomChanged || msgRes.changed || nextHead !== nextActiveRoom.head) {
          nextActiveRoom = {
            ...nextActiveRoom,
            room: updatedRoom,
            messages: msgRes.list,
            head: nextHead,
          };
        }
      }

      if (
        nextRooms === state.rooms &&
        nextDetail === state.swarmDetail &&
        nextActiveRoom === state.activeRoom
      ) {
        return state;
      }

      return {
        ...state,
        rooms: nextRooms,
        swarmDetail: nextDetail,
        activeRoom: nextActiveRoom,
      };
    }

    case "forum": {
      const thread = event.data.forum_thread;
      const reply = event.data.forum_reply;
      if (!thread && !reply) return state;

      let nextThreads = state.forumThreads;
      if (thread) {
        const res = upsertById(state.forumThreads, thread, sameForumThread);
        if (res.changed) {
          nextThreads = sortForumThreads(res.list);
        }
      }

      let nextActiveThread = state.activeForumThread;
      const targetThreadId = thread?.id ?? reply?.thread_id;
      if (nextActiveThread && targetThreadId && nextActiveThread.thread.id === targetThreadId) {
        const updatedThread = thread ?? nextActiveThread.thread;
        const replyRes = reply
          ? upsertForumReply(nextActiveThread.replies, reply)
          : { list: nextActiveThread.replies, changed: false };
        const nextHead = reply
          ? Math.max(nextActiveThread.head, reply.seq)
          : nextActiveThread.head;
        const threadChanged = !sameForumThread(nextActiveThread.thread, updatedThread);
        if (threadChanged || replyRes.changed || nextHead !== nextActiveThread.head) {
          nextActiveThread = {
            ...nextActiveThread,
            thread: updatedThread,
            replies: replyRes.list,
            head: nextHead,
          };
        }
      }

      if (
        nextThreads === state.forumThreads &&
        nextActiveThread === state.activeForumThread
      ) {
        return state;
      }

      return {
        ...state,
        forumThreads: nextThreads,
        activeForumThread: nextActiveThread,
      };
    }

    case "arbiter": {
      const arb = event.data.arbiter;
      if (!arb) return state;
      const detail = state.swarmDetail;
      if (!detail || detail.swarm.id !== event.data.swarm_id) {
        return state;
      }

      const recordId =
        arb.record_id ||
        `arb-${event.data.published_at}-${arb.target_agent ?? "unknown"}-${arb.decision ?? "none"}`;
      const record: ArbiterRecord = {
        id: recordId,
        swarm_id: event.data.swarm_id,
        target_agent: arb.target_agent ?? "",
        arbiter_name: arb.arbiter_name,
        decision: arb.decision,
        reason: arb.reason,
        replace_base: arb.replace_base,
        snapshot_artifact: arb.snapshot_artifact,
        replacement_agent: arb.replacement_agent,
        created_at: event.data.published_at,
      };

      const res = upsertById(
        detail.arbiter_records,
        record,
        (a, b) => a.id === b.id && a.decision === b.decision && (a.reason ?? "") === (b.reason ?? ""),
      );
      if (!res.changed) return state;

      return {
        ...state,
        swarmDetail: {
          ...detail,
          arbiter_records: res.list,
        },
      };
    }

    case "snapshot": {
      const snap = event.data;
      const nextAgentsBySwarm: Record<string, readonly AgentInfo[]> = {
        ...state.agentsBySwarm,
        [snap.swarm_id]: snap.agents,
      };

      const snapRoomIds = new Set(snap.rooms.map((r) => r.id));
      const nextRooms: Room[] = [
        ...state.rooms.filter((r) => r.swarm_id !== snap.swarm_id && !snapRoomIds.has(r.id)),
        ...snap.rooms,
      ];

      let nextDetail = state.swarmDetail;
      if (nextDetail && nextDetail.swarm.id === snap.swarm_id) {
        nextDetail = {
          ...nextDetail,
          agents: mergeAgentViewsPreservingDiff(nextDetail.agents, snap.agents),
          debates: snap.debates,
          rooms: snap.rooms,
          head: Math.max(nextDetail.head, snap.head),
        };
      }

      const nextMessagesHead =
        state.activeSwarmId === snap.swarm_id || state.swarmDetail?.swarm.id === snap.swarm_id
          ? Math.max(state.messagesHead, snap.head)
          : state.messagesHead;

      const nextSwarms = syncSwarmSummaryCounts(state.swarms, snap.swarm_id, snap.agents);

      return {
        ...state,
        swarms: nextSwarms,
        agentsBySwarm: nextAgentsBySwarm,
        swarmDetail: nextDetail,
        messagesHead: nextMessagesHead,
        rooms: nextRooms,
      };
    }
  }
}
