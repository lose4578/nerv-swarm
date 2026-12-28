// Web Console 一等公民纯状态归约与响应 Store（无 DOM 依赖，可完整单测）。

import type {
  Agent,
  BoardMessage,
  BucketedCacheMetrics,
  ChannelInfo,
  Delegation,
  DraftState,
  EventRef,
  GetCapabilitiesResponse,
  InboxItem,
  Node as NervNode,
  NodeCapabilityEvidence,
  OpResult,
  Principal,
  Project,
  ProposalChange,
  RoomSummary,
  StopPhase,
  Swarm,
  SwarmSummary,
  TopologyEdge,
} from "@nerv/sdk-ts";
import { BlockedKind, ProposalState, StopPhase as StopPhaseEnum } from "@nerv/sdk-ts";
import type { PeerStatus, ProfileSummary, SwarmHome } from "@nerv/sdk-ts/v1alpha1";
import {
  applyInboxList,
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  applyStopStateSignal,
  applySummaryEvent,
  clearActiveStop,
  createInitialDashboardState,
  findActiveStopForSwarm,
  type ActiveStopRecord,
  type DashboardState,
  type StopStateSignal,
} from "./dashboard";
import { isHumanActionBlocked } from "./semantics";

export type ThemeMode = "dark" | "light";
export type ConnectionHealth = "connecting" | "live" | "resyncing" | "disconnected";

export interface ActivityEntry {
  readonly id: string;
  readonly timestampMs: number;
  readonly scope: string;
  readonly summary: string;
  readonly tone: "neutral" | "ok" | "signal" | "warn" | "danger";
}

export interface ConsoleState {
  // 基础能力与身份
  readonly protocolVersion: string;
  readonly supportedFeatures: readonly string[];
  readonly services: readonly string[];
  readonly principal?: Principal;
  readonly authorityId: string;
  readonly authorityName: string;
  readonly tcbOrigin: string;
  readonly localTrustOnly: boolean;
  readonly connection: ConnectionHealth;
  readonly stopPhase: StopPhase;
  readonly stopEpoch: bigint;
  /** 按规范作用域键维护的活跃急停锁表（与 dashboard.activeStops 单源同步）。 */
  readonly activeStops: Readonly<Record<string, ActiveStopRecord>>;

  // UI 布局偏好（仅主控台；TCB 永不触碰）
  readonly theme: ThemeMode;
  readonly railExpanded: boolean;
  readonly drawerWidth: number;
  readonly prefRevision: bigint;

  // L1 核心总览与收件箱
  readonly dashboard: DashboardState;
  readonly truncatedSwarms: number;
  readonly pulseBins: readonly number[]; // 最近 60 秒每秒事件数（Pulse Trace 示波器）
  readonly activities: readonly ActivityEntry[];

  // 实体全集（7 大模块）
  readonly projects: readonly Project[];
  readonly swarms: readonly Swarm[];
  readonly profiles: readonly ProfileSummary[];
  readonly agents: readonly Agent[];
  readonly nodes: readonly NervNode[];
  readonly topologyEdges: readonly TopologyEdge[];
  readonly capabilities: readonly NodeCapabilityEvidence[];
  readonly swarmHomes: readonly SwarmHome[];
  readonly rooms: readonly RoomSummary[];
  readonly channelsBySwarm: Readonly<Record<string, readonly ChannelInfo[]>>;
  readonly proposals: readonly ProposalChange[];
  readonly proposalCardIds: Readonly<Record<string, string>>;
  readonly delegations: readonly Delegation[];
  readonly peers: readonly PeerStatus[];
  readonly serverOperations: readonly OpResult[];
  readonly cacheMetrics: readonly BucketedCacheMetrics[];
  readonly draftState?: DraftState;
}

export function createInitialConsoleState(theme: ThemeMode = "dark"): ConsoleState {
  return {
    protocolVersion: "v1",
    supportedFeatures: [],
    services: [],
    authorityId: "",
    authorityName: "",
    tcbOrigin: "",
    localTrustOnly: false,
    connection: "connecting",
    stopPhase: StopPhaseEnum.RUNNING,
    stopEpoch: 0n,
    activeStops: {},
    theme,
    railExpanded: false,
    drawerWidth: 440,
    prefRevision: 0n,
    dashboard: createInitialDashboardState(),
    truncatedSwarms: 0,
    pulseBins: new Array<number>(60).fill(0),
    activities: [],
    projects: [],
    swarms: [],
    profiles: [],
    agents: [],
    nodes: [],
    topologyEdges: [],
    capabilities: [],
    swarmHomes: [],
    rooms: [],
    channelsBySwarm: {},
    proposals: [],
    proposalCardIds: {},
    delegations: [],
    peers: [],
    serverOperations: [],
    cacheMetrics: [],
  };
}

/** 严格共看分控判定：仅当实体 owner_id 为空或等于当前 principal.owner_id 时允许控制。 */
export function isOwnedByPrincipal(entityOwnerId: string, principal?: Principal): boolean {
  if (!entityOwnerId) return true;
  if (!principal?.ownerId) return true;
  return entityOwnerId === principal.ownerId;
}

/** 计算 Pulse Trace 示波器当前健康色谱（健康保持安静中性，异常才亮色）。 */
export function computePulseTone(state: ConsoleState): "neutral" | "warn" | "signal" | "danger" {
  if (
    state.stopPhase === StopPhaseEnum.STOP_REQUESTED ||
    state.stopPhase === StopPhaseEnum.LOCAL_ADMISSION_CLOSED ||
    state.stopPhase === StopPhaseEnum.STOPPING ||
    state.stopPhase === StopPhaseEnum.PARTIAL ||
    state.stopPhase === StopPhaseEnum.STOPPED
  ) {
    return "danger";
  }
  const hasHumanNeed =
    state.dashboard.pendingCardsTotal > 0 ||
    state.dashboard.inboxItems.some((i) => !i.seen && isHumanActionBlocked(i.kind)) ||
    countPendingMyProposals(state) > 0;
  if (hasHumanNeed) return "signal";

  const hasBlocked =
    state.dashboard.needsResync ||
    state.dashboard.swarms.some((s) => s.blockedAgents > 0) ||
    state.dashboard.inboxItems.some(
      (i) => !i.seen && !isHumanActionBlocked(i.kind) && i.kind !== BlockedKind.UNSPECIFIED,
    );
  if (hasBlocked) return "warn";

  return "neutral";
}

export function countPendingMyProposals(state: ConsoleState): number {
  const me = state.principal?.ownerId || state.principal?.subjectId;
  return state.proposals.filter((p) => {
    if (p.state !== ProposalState.PROPOSED) return false;
    if (!me) return true;
    return p.requiredSigners.includes(me) && !p.signedBy.includes(me);
  }).length;
}

export function pushPulseSample(bins: readonly number[], count = 1): number[] {
  const next = bins.slice(1);
  next.push(Math.max(0, count));
  return next;
}

export function applyCapabilities(
  state: ConsoleState,
  cap: GetCapabilitiesResponse,
): ConsoleState {
  return {
    ...state,
    protocolVersion: cap.protocolVersion || state.protocolVersion,
    supportedFeatures: cap.supportedFeatures.slice(),
    services: cap.services.slice(),
    principal: cap.principal ?? state.principal,
    authorityId: cap.authorityId || state.authorityId,
    authorityName: cap.authorityName || cap.authorityId || state.authorityName,
    // S2-P1-04：每次能力响应均显式覆盖 tcb_origin，服务端清空时必须立即失效旧权威（fail-closed）
    tcbOrigin: (cap.tcbOrigin || "").trim(),
    localTrustOnly: cap.localTrustOnly || state.localTrustOnly,
    connection: "live",
  };
}

export function pushActivity(
  state: ConsoleState,
  entry: Omit<ActivityEntry, "id" | "timestampMs">,
  nowMs = Date.now(),
): ConsoleState {
  const item: ActivityEntry = {
    ...entry,
    id: `${nowMs}-${Math.random().toString(16).slice(2, 8)}`,
    timestampMs: nowMs,
  };
  return {
    ...state,
    activities: [item, ...state.activities].slice(0, 50),
  };
}

/** 按 EventRef(seq) 合并去重消息流（绝不假定 seq+1 连续，频道/DM 合法稀疏）。 */
export function mergeBoardMessages(
  existing: readonly BoardMessage[],
  incoming: readonly BoardMessage[],
): BoardMessage[] {
  const byKey = new Map<string, BoardMessage>();
  const keyOf = (m: BoardMessage, fallbackIdx: number): string => {
    if (m.ref?.streamKey && m.ref.seq > 0n) {
      return `${m.ref.streamKey.authorityId}/${m.ref.streamKey.scopeId}/${m.ref.streamKey.homeEpoch}/${m.ref.seq}`;
    }
    if (m.eventUri) return m.eventUri;
    return `tmp-${fallbackIdx}-${m.from}-${m.body.slice(0, 16)}`;
  };
  existing.forEach((m, i) => byKey.set(keyOf(m, i), m));
  incoming.forEach((m, i) => byKey.set(keyOf(m, existing.length + i), m));
  return Array.from(byKey.values()).sort((a, b) => {
    const sa = a.ref?.seq ?? 0n;
    const sb = b.ref?.seq ?? 0n;
    if (sa !== sb) return sa < sb ? -1 : 1;
    return a.eventUri.localeCompare(b.eventUri);
  });
}

/**
 * 将单个 Swarm 的实时成员快照或 agentPresence 合并回全局 ConsoleState.agents。
 * - 动态拉起的子 Worker 会立刻写入全局 store.agents，消除跨页跳转或打开详情抽屉时的滞后竞态；
 * - 完整保留其他 Swarm 的成员，且在核心展示字段未变化时返回原引用，避免无意义重绘。
 */
export function mergeSwarmAgentsIntoState(
  state: ConsoleState,
  swarmId: string,
  incomingAgents: readonly Agent[],
  opts?: { readonly replaceSwarm?: boolean },
): ConsoleState {
  if (!swarmId && incomingAgents.length === 0) return state;

  const incomingById = new Map<string, Agent>();
  for (const ag of incomingAgents) {
    if (!ag.agentId) continue;
    const normalized = swarmId && !ag.swarmId ? { ...ag, swarmId } : ag;
    incomingById.set(ag.agentId, normalized);
  }
  if (incomingById.size === 0 && !opts?.replaceSwarm) return state;

  const next: Agent[] = [];
  const seen = new Set<string>();
  for (const existing of state.agents) {
    const updated = incomingById.get(existing.agentId);
    if (updated) {
      next.push(updated);
      seen.add(existing.agentId);
    } else if (opts?.replaceSwarm && swarmId && existing.swarmId === swarmId) {
      continue;
    } else {
      next.push(existing);
    }
  }
  for (const [id, ag] of incomingById) {
    if (!seen.has(id)) next.push(ag);
  }

  if (next.length === state.agents.length) {
    let unchanged = true;
    for (let i = 0; i < next.length; i++) {
      const a = state.agents[i];
      const b = next[i];
      if (
        a.agentId !== b.agentId ||
        a.swarmId !== b.swarmId ||
        a.name !== b.name ||
        a.role !== b.role ||
        a.nodeId !== b.nodeId ||
        a.ownerId !== b.ownerId ||
        a.redacted !== b.redacted ||
        a.runtimeState !== b.runtimeState ||
        a.turnOpen !== b.turnOpen ||
        a.quiesceState !== b.quiesceState ||
        a.blockedKind !== b.blockedKind ||
        a.runEpoch !== b.runEpoch ||
        a.stopEpoch !== b.stopEpoch
      ) {
        unchanged = false;
        break;
      }
    }
    if (unchanged) return state;
  }

  return { ...state, agents: next };
}

/** 简易不可变订阅 Store，供 Web Console 各模块共享响应状态。 */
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

/** 由 activeStops 聚合推导全局顶栏 stopPhase 与 max stopEpoch。 */
export function deriveGlobalStopState(
  activeStops: Readonly<Record<string, ActiveStopRecord>>,
): { readonly stopPhase: StopPhase; readonly stopEpoch: bigint } {
  const entries = Object.values(activeStops);
  if (entries.length === 0) {
    return { stopPhase: StopPhaseEnum.RUNNING, stopEpoch: 0n };
  }
  let maxEpoch = 0n;
  let anyPartial = false;
  let anyInProgress = false;
  let anyStopped = false;
  for (const entry of entries) {
    if (entry.stopEpoch > maxEpoch) maxEpoch = entry.stopEpoch;
    if (entry.phase === StopPhaseEnum.PARTIAL) anyPartial = true;
    else if (entry.phase === StopPhaseEnum.STOPPED) anyStopped = true;
    else if (
      entry.phase === StopPhaseEnum.STOP_REQUESTED ||
      entry.phase === StopPhaseEnum.LOCAL_ADMISSION_CLOSED ||
      entry.phase === StopPhaseEnum.STOPPING
    ) {
      anyInProgress = true;
    }
  }
  const stopPhase = anyPartial
    ? StopPhaseEnum.PARTIAL
    : anyInProgress
      ? StopPhaseEnum.STOP_REQUESTED
      : anyStopped
        ? StopPhaseEnum.STOPPED
        : StopPhaseEnum.STOP_REQUESTED;
  return { stopPhase, stopEpoch: maxEpoch };
}

/** 原子替换活跃急停锁表，同步更新 state.activeStops、dashboard.activeStops 与顶栏聚合态。 */
export function replaceActiveStops(
  state: ConsoleState,
  nextStops: Readonly<Record<string, ActiveStopRecord>>,
): ConsoleState {
  const copy: Record<string, ActiveStopRecord> = { ...nextStops };
  const derived = deriveGlobalStopState(copy);
  return {
    ...state,
    stopPhase: derived.stopPhase,
    stopEpoch: derived.stopEpoch,
    activeStops: copy,
    dashboard: {
      ...state.dashboard,
      activeStops: copy,
    },
  };
}

/** 将一条 L1 权威 stop_state:* 信号应用到 ConsoleState（含 RUNNING 清除）。 */
export function applyConsoleStopSignal(
  state: ConsoleState,
  signal: StopStateSignal,
): ConsoleState {
  return replaceActiveStops(state, applyStopStateSignal(state.activeStops, signal));
}

/** 显式清除指定作用域急停锁并同步重算全局急停状态。 */
export function clearConsoleStop(
  state: ConsoleState,
  scopeKind: "global" | "node" | "swarm" | "agent",
  targetId = "",
): ConsoleState {
  const nextStops = clearActiveStop(state.activeStops, scopeKind, targetId);
  if (Object.keys(nextStops).length === 1 && Object.prototype.hasOwnProperty.call(nextStops, "global")) {
    return replaceActiveStops(state, {});
  }
  return replaceActiveStops(state, nextStops);
}

/** 查询指定 Swarm 在控制台状态中的活跃急停锁（同时兼容单测直接更新 activeStops 或 dashboard.activeStops）。 */
export function resolveSwarmStopLock(
  swarmId: string,
  state: Pick<ConsoleState, "activeStops" | "dashboard">,
): ActiveStopRecord | undefined {
  return (
    findActiveStopForSwarm(swarmId, state.activeStops) ??
    findActiveStopForSwarm(swarmId, state.dashboard.activeStops)
  );
}

export function formatBarrierSummary(barriers: Readonly<Record<string, EventRef>>): string {
  const entries = Object.values(barriers);
  if (entries.length === 0) return "barrier —";
  let maxSeq = 0n;
  for (const ref of entries) {
    if (ref.seq > maxSeq) maxSeq = ref.seq;
  }
  return `barriers ${entries.length} · max #${maxSeq.toString()}`;
}

export {
  applyInboxList,
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  applySummaryEvent,
  type DashboardState,
};
