import {
  BlindRoundPhase,
  BlockedKind,
  CardState,
  formatScopeRef,
  QuiesceState,
  RoomRhythm,
  RuntimeState,
  StopPhase,
  type AgentExplanation,
  type BoardMessage,
  type EventRef,
  type GetMeshOverviewResponse,
  type InboxItem,
  type ListInboxResponse,
  type MeshSummaryEvent,
  type MissedEvents,
  type RoomStateHeader,
  type SwarmSummary,
} from "@nerv/sdk-ts";

/** 按作用域索引的活跃急停锁记录（源自 L1 stop_state:* 权威控制信号或急停回执）。 */
export interface ActiveStopRecord {
  readonly scopeKey: string;
  readonly scopeKind: "global" | "node" | "swarm" | "agent";
  readonly targetId: string;
  readonly phase: StopPhase;
  readonly stopEpoch: bigint;
}

/** L1 Swarm 全局看板与 Attention Inbox 纯状态模型（以服务端快照与权威流为单源真相）。 */
export interface DashboardState {
  readonly swarms: readonly SwarmSummary[];
  readonly inboxItems: readonly InboxItem[];
  readonly pendingCardsTotal: number;
  readonly localTrustOnly: boolean;
  /** 分作用域 EventRef 屏障表（key 为规范 scope_ref URI）。 */
  readonly scopeBarriers: Readonly<Record<string, EventRef>>;
  /** 按规范作用域键（global / node:<id> / swarm:<id> / agent:<id>）维护的活跃急停锁表。 */
  readonly activeStops: Readonly<Record<string, ActiveStopRecord>>;
  readonly needsResync: boolean;
  readonly resyncReason: string;
}

export function createInitialDashboardState(): DashboardState {
  return {
    swarms: [],
    inboxItems: [],
    pendingCardsTotal: 0,
    localTrustOnly: false,
    scopeBarriers: {},
    activeStops: {},
    needsResync: false,
    resyncReason: "",
  };
}

/** 按 Doc 03 §4.2 注意力优先级排序：sovereign_signoff > permission > auth > budget_cap > loop_interlock > runtime_blocked > question。 */
const BLOCKED_PRIORITY: Record<BlockedKind, number> = {
  [BlockedKind.SOVEREIGN_SIGNOFF]: 0,
  [BlockedKind.PERMISSION]: 1,
  [BlockedKind.AUTH]: 2,
  [BlockedKind.BUDGET_CAP]: 3,
  [BlockedKind.LOOP_INTERLOCK]: 4,
  [BlockedKind.RUNTIME_BLOCKED]: 5,
  [BlockedKind.QUESTION]: 6,
  [BlockedKind.UNSPECIFIED]: 7,
};

export function sortInboxItems(items: readonly InboxItem[]): InboxItem[] {
  return items.slice().sort((a, b) => {
    const pa = BLOCKED_PRIORITY[a.kind] ?? 99;
    const pb = BLOCKED_PRIORITY[b.kind] ?? 99;
    if (pa !== pb) return pa - pb;
    if (a.seen !== b.seen) return a.seen ? 1 : -1;
    return a.itemId.localeCompare(b.itemId);
  });
}

function mergeBarriers(
  current: Readonly<Record<string, EventRef>>,
  refs: readonly EventRef[],
): Record<string, EventRef> {
  const next: Record<string, EventRef> = { ...current };
  for (const ref of refs) {
    if (!ref.streamKey) continue;
    const key = formatScopeRef(ref.streamKey);
    const existing = next[key];
    if (!existing || ref.seq >= existing.seq) {
      next[key] = ref;
    }
  }
  return next;
}

/** 判断卡片状态是否已进入不可逆终态（APPLIED / STALE / EXPIRED / CANCELLED / SUPERSEDED）。 */
export function isTerminalCardState(state: CardState): boolean {
  return (
    state === CardState.APPLIED ||
    state === CardState.STALE ||
    state === CardState.EXPIRED ||
    state === CardState.CANCELLED ||
    state === CardState.SUPERSEDED
  );
}

/** 判断收件箱条目是否携带仍处于 OPEN 态的待签/待处理卡片。 */
export function isOpenInboxCard(item: InboxItem): boolean {
  if (!item.card?.cardId) return false;
  return item.card.state === CardState.UNSPECIFIED || item.card.state === CardState.OPEN;
}

/** L1 WatchMeshSummary 推送的权威 STOP/Resume 实时控制事件（对齐后端 PublishSummary 约定）。 */
export interface StopStateSignal {
  readonly phase: StopPhase;
  readonly scopeKind: "global" | "node" | "swarm" | "agent";
  readonly targetId: string;
  readonly stopEpoch: bigint;
  readonly rawScopeKey: string;
}

const STOP_STATE_PREFIX = "stop_state:";

/** 解析 WatchMeshSummary 权威停机回放结束屏障（stop_state:SYNC_COMPLETE:global:<seq>）中的单调序号。 */
export function parseStopStateSyncCompleteSeq(statusBadge: string): bigint | null {
  const raw = statusBadge.trim();
  if (!raw.startsWith(STOP_STATE_PREFIX)) return null;
  const body = raw.slice(STOP_STATE_PREFIX.length);
  const parts = body.split(":");
  if (parts.length !== 3) return null;
  if (parts[0].trim().toUpperCase() !== "SYNC_COMPLETE") return null;
  const scope = parts[1].trim().toLowerCase();
  if (scope !== "global" && scope !== "all_owned_nodes") return null;
  const seqToken = parts[2].trim();
  if (!/^\d+$/.test(seqToken)) return null;
  return BigInt(seqToken);
}

/** 判断 statusBadge 是否为权威停机回放结束屏障 stop_state:SYNC_COMPLETE:global:<seq>。 */
export function isStopStateSyncCompleteBadge(statusBadge: string): boolean {
  return parseStopStateSyncCompleteSeq(statusBadge) !== null;
}

/** 判断 statusBadge 是否为任意 stop_state:* 内部控制徽标（含 SYNC_COMPLETE），绝不污染常规 Swarm 状态徽标。 */
export function isStopStateControlBadge(statusBadge: string): boolean {
  return statusBadge.trim().startsWith(STOP_STATE_PREFIX);
}

/** 解析 MeshSummaryEvent.statusBadge 携带的权威 STOP/Resume 实时控制信号；非控制信号（含 SYNC_COMPLETE）返回 null。 */
export function parseStopStateSummaryBadge(statusBadge: string): StopStateSignal | null {
  const raw = statusBadge.trim();
  if (!raw.startsWith(STOP_STATE_PREFIX)) return null;
  const body = raw.slice(STOP_STATE_PREFIX.length);
  const firstColon = body.indexOf(":");
  const lastColon = body.lastIndexOf(":");
  if (firstColon <= 0 || lastColon <= firstColon) return null;

  const phaseToken = body.slice(0, firstColon).trim().toUpperCase();
  const rawScopeKey = body.slice(firstColon + 1, lastColon).trim();
  const epochToken = body.slice(lastColon + 1).trim();
  if (!rawScopeKey || !/^\d+$/.test(epochToken)) return null;

  let phase: StopPhase;
  if (phaseToken === "STOPPED") phase = StopPhase.STOPPED;
  else if (phaseToken === "STOP_REQUESTED") phase = StopPhase.STOP_REQUESTED;
  else if (phaseToken === "STOPPING") phase = StopPhase.STOPPING;
  else if (phaseToken === "LOCAL_ADMISSION_CLOSED") phase = StopPhase.LOCAL_ADMISSION_CLOSED;
  else if (phaseToken === "PARTIAL") phase = StopPhase.PARTIAL;
  else if (phaseToken === "RUNNING") phase = StopPhase.RUNNING;
  else if (phaseToken === "UNKNOWN") phase = StopPhase.UNKNOWN;
  else return null;

  const stopEpoch = BigInt(epochToken);
  const lowerScope = rawScopeKey.toLowerCase();
  if (lowerScope === "global" || lowerScope === "all_owned_nodes") {
    return { phase, scopeKind: "global", targetId: "", stopEpoch, rawScopeKey };
  }
  const scopeColon = rawScopeKey.indexOf(":");
  if (scopeColon <= 0) return null;
  const kindToken = rawScopeKey.slice(0, scopeColon).toLowerCase();
  const targetId = rawScopeKey.slice(scopeColon + 1).trim();
  if (!targetId) return null;
  if (kindToken === "node" || kindToken === "swarm" || kindToken === "agent") {
    return { phase, scopeKind: kindToken, targetId, stopEpoch, rawScopeKey };
  }
  return null;
}

/** 构造规范急停作用域键（global / node:<id> / swarm:<id> / agent:<id>）。 */
export function normalizeStopScopeKey(
  scopeKind: "global" | "node" | "swarm" | "agent",
  targetId = "",
): string {
  if (scopeKind === "global") return "global";
  const tid = targetId.trim();
  return tid ? `${scopeKind}:${tid}` : "global";
}

/** 判断 StopPhase 是否处于活跃急停锁阶段（需显式 ResumeAfterStop 解除）。 */
export function isActiveStopPhase(phase: StopPhase): boolean {
  return (
    phase === StopPhase.STOP_REQUESTED ||
    phase === StopPhase.LOCAL_ADMISSION_CLOSED ||
    phase === StopPhase.STOPPING ||
    phase === StopPhase.STOPPED ||
    phase === StopPhase.PARTIAL
  );
}

/** 将一条 L1 权威 stop_state:* 控制信号归约至按作用域索引的 activeStops（RUNNING 清除对应作用域）。 */
export function applyStopStateSignal(
  activeStops: Readonly<Record<string, ActiveStopRecord>>,
  signal: StopStateSignal,
): Record<string, ActiveStopRecord> {
  const key = normalizeStopScopeKey(signal.scopeKind, signal.targetId);
  if (signal.phase === StopPhase.RUNNING) {
    if (signal.scopeKind === "global") return {};
    if (!Object.prototype.hasOwnProperty.call(activeStops, key)) {
      return { ...activeStops };
    }
    const next = { ...activeStops };
    delete next[key];
    return next;
  }
  if (!isActiveStopPhase(signal.phase)) {
    return { ...activeStops };
  }
  return {
    ...activeStops,
    [key]: {
      scopeKey: key,
      scopeKind: signal.scopeKind,
      targetId: signal.targetId,
      phase: signal.phase,
      stopEpoch: signal.stopEpoch,
    },
  };
}

/** 显式清除指定作用域的活跃急停锁（供 ResumeAfterStop 确认 RUNNING 后调用）。 */
export function clearActiveStop(
  activeStops: Readonly<Record<string, ActiveStopRecord>>,
  scopeKind: "global" | "node" | "swarm" | "agent",
  targetId = "",
): Record<string, ActiveStopRecord> {
  if (scopeKind === "global") return {};
  const key = normalizeStopScopeKey(scopeKind, targetId);
  const next = { ...activeStops };
  delete next[key];
  return next;
}

/** 查询指定 Swarm 是否存在活跃急停锁（stopEpoch > 0）。 */
export function findActiveStopForSwarm(
  swarmId: string,
  activeStops?: Readonly<Record<string, ActiveStopRecord>>,
): ActiveStopRecord | undefined {
  const sid = swarmId.trim();
  if (!sid || !activeStops) return undefined;
  const hit = activeStops[`swarm:${sid}`];
  if (!hit || hit.stopEpoch <= 0n || !isActiveStopPhase(hit.phase)) return undefined;
  return hit;
}

export function applyMeshOverview(
  state: DashboardState,
  overview: GetMeshOverviewResponse,
): DashboardState {
  const openInInbox = state.inboxItems.filter(isOpenInboxCard).length;
  return {
    ...state,
    swarms: overview.swarms.slice(),
    pendingCardsTotal: Math.max(openInInbox, overview.pendingCardsTotal),
    localTrustOnly: overview.localTrustOnly,
    scopeBarriers: mergeBarriers(state.scopeBarriers, overview.appliedThrough),
    needsResync: false,
    resyncReason: "",
  };
}

export function applySummaryEvent(
  state: DashboardState,
  event: MeshSummaryEvent,
): DashboardState {
  // stop_state:* 属于控制面实时信号与回放屏障：绝不污染 Swarm 常规徽标与未读计数，
  // 同时解析并按作用域同步维护 activeStops（收到 RUNNING 时清除）。
  if (isStopStateControlBadge(event.statusBadge)) {
    const signal = parseStopStateSummaryBadge(event.statusBadge);
    const nextStops = signal ? applyStopStateSignal(state.activeStops, signal) : state.activeStops;
    const nextBarriers = event.barrier
      ? mergeBarriers(state.scopeBarriers, [event.barrier])
      : state.scopeBarriers;
    if (!signal && !event.barrier) return state;
    return {
      ...state,
      activeStops: nextStops,
      scopeBarriers: nextBarriers,
    };
  }

  const swarms = state.swarms.slice();
  const idx = swarms.findIndex((s) => s.swarmId === event.swarmId);
  const unreadCount = Object.values(event.inboxCounts).reduce((acc, n) => acc + n, 0);
  const sovereignCount = event.inboxCounts["sovereign_signoff"] ?? 0;

  if (idx >= 0) {
    swarms[idx] = {
      ...swarms[idx],
      statusBadge: event.statusBadge || swarms[idx].statusBadge,
      unreadInboxCount: unreadCount,
      pendingSovereignCards: sovereignCount,
      estimatedUsdMicros: event.estimatedUsdMicros ?? swarms[idx].estimatedUsdMicros,
    };
  }

  return {
    ...state,
    swarms,
    scopeBarriers: event.barrier
      ? mergeBarriers(state.scopeBarriers, [event.barrier])
      : state.scopeBarriers,
  };
}

export function applyInboxList(
  state: DashboardState,
  res: ListInboxResponse,
): DashboardState {
  const sorted = sortInboxItems(res.items);
  const openInList = sorted.filter(isOpenInboxCard).length;
  return {
    ...state,
    inboxItems: sorted,
    pendingCardsTotal: Math.max(openInList, res.pendingCardsTotal),
    scopeBarriers: mergeBarriers(state.scopeBarriers, res.appliedThrough),
  };
}

export function applyInboxUpdate(state: DashboardState, item: InboxItem): DashboardState {
  const prev = state.inboxItems.find((it) => it.itemId === item.itemId);
  const wasOpen = prev ? isOpenInboxCard(prev) : false;
  const nowOpen = isOpenInboxCard(item);
  const filtered = state.inboxItems.filter((it) => it.itemId !== item.itemId);
  filtered.push(item);
  const sorted = sortInboxItems(filtered);
  const openInList = sorted.filter(isOpenInboxCard).length;
  const delta = (nowOpen ? 1 : 0) - (wasOpen ? 1 : 0);
  return {
    ...state,
    inboxItems: sorted,
    pendingCardsTotal: Math.max(openInList, Math.max(0, state.pendingCardsTotal + delta)),
  };
}

export function applyMarkSeen(
  state: DashboardState,
  itemId: string,
  seen: boolean,
): DashboardState {
  const nextItems = state.inboxItems.map((it) =>
    it.itemId === itemId ? { ...it, seen } : it,
  );
  return {
    ...state,
    inboxItems: sortInboxItems(nextItems),
  };
}

/** 处理 MissedEvents 失效帧：记录分作用域 EventRef 屏障并标记需要快照重同步。 */
export function applyMissedEvents(state: DashboardState, missed: MissedEvents): DashboardState {
  return {
    ...state,
    scopeBarriers: mergeBarriers(state.scopeBarriers, missed.scopeBarriers),
    needsResync: true,
    resyncReason: missed.reason || "stream_missed_events",
  };
}

/** 格式化 blocked.kind 中文展示标签（runtime_blocked 保留精确 reason）。 */
export function formatBlockedKindLabel(kind: BlockedKind, runtimeReason?: string): string {
  switch (kind) {
    case BlockedKind.SOVEREIGN_SIGNOFF:
      return "主权签字 (sovereign_signoff)";
    case BlockedKind.PERMISSION:
      return "原生权限 (permission)";
    case BlockedKind.QUESTION:
      return "澄清提问 (question)";
    case BlockedKind.AUTH:
      return "认证失效 (auth)";
    case BlockedKind.BUDGET_CAP:
      return "预算硬顶 (budget_cap)";
    case BlockedKind.LOOP_INTERLOCK:
      return "回路联锁 (loop_interlock)";
    case BlockedKind.RUNTIME_BLOCKED:
      return runtimeReason
        ? `运行时阻塞 (${runtimeReason})`
        : "运行时阻塞 (runtime_blocked)";
    default:
      return "未阻塞";
  }
}

/** Room（free_floor / blind_round）视图状态模型。 */
export interface RoomViewModel {
  readonly scopeRef: string;
  readonly rhythm: RoomRhythm;
  readonly rhythmLabel: string;
  readonly supportedInWave1: boolean;
  readonly round: number;
  readonly phase: BlindRoundPhase;
  readonly phaseLabel: string;
  readonly committedCount: number;
  readonly myCommitRef: string;
  readonly allowedActions: readonly string[];
  readonly messages: readonly BoardMessage[];
}

export function formatBlindRoundPhase(phase: BlindRoundPhase): string {
  switch (phase) {
    case BlindRoundPhase.OPEN:
      return "OPEN";
    case BlindRoundPhase.COMMITTING:
      return "COMMITTING（盲评提交中）";
    case BlindRoundPhase.REVEALING:
      return "REVEALING（揭晓中）";
    case BlindRoundPhase.REVEALED:
      return "REVEALED（已揭晓）";
    case BlindRoundPhase.VOIDED:
      return "VOIDED（法定人数不足已作废）";
    case BlindRoundPhase.CLOSED:
      return "CLOSED（已归档）";
    default:
      return "OPEN";
  }
}

export function buildRoomViewModel(
  scopeRef: string,
  header: RoomStateHeader,
  messages: readonly BoardMessage[],
): RoomViewModel {
  let rhythmLabel: string;
  let supportedInWave1 = true;
  switch (header.rhythm) {
    case RoomRhythm.FREE_FLOOR:
      rhythmLabel = "自由发言 (free_floor)";
      break;
    case RoomRhythm.BLIND_ROUND:
      rhythmLabel = "盲评回合 (blind_round)";
      break;
    case RoomRhythm.MODERATED:
      rhythmLabel = "持麦主持 (moderated · Wave 2+)";
      supportedInWave1 = false;
      break;
    default:
      rhythmLabel = "未知模式";
      supportedInWave1 = false;
      break;
  }

  return {
    scopeRef,
    rhythm: header.rhythm,
    rhythmLabel,
    supportedInWave1,
    round: header.round,
    phase: header.phase,
    phaseLabel: formatBlindRoundPhase(header.phase),
    committedCount: header.committedCount,
    myCommitRef: header.myCommitRef,
    allowedActions: header.allowedActions.slice(),
    messages: messages.slice(),
  };
}

/** Agent 健康诊断与卡住处置四件套视图模型（explain / cancel / steer / respawn）。 */
export interface AgentHealthView {
  readonly agentId: string;
  readonly swarmId: string;
  readonly nodeId: string;
  readonly runtimeStateLabel: string;
  readonly turnOpen: boolean;
  readonly quiescent: boolean;
  readonly blockedLabel: string;
  readonly stopEpoch: bigint;
  readonly draftWaitActive: boolean;
  readonly draftWaitRemainingMs: number;
  readonly pendingCardIds: readonly string[];
  readonly canCancel: boolean;
  readonly canSteer: boolean;
  readonly canRespawn: boolean;
}

export function buildAgentHealthView(exp: AgentExplanation): AgentHealthView {
  const quiescent = exp.quiesceState === QuiesceState.QUIESCENT;
  return {
    agentId: exp.agentId,
    swarmId: exp.swarmId,
    nodeId: exp.nodeId,
    runtimeStateLabel: formatRuntimeState(exp.runtimeState),
    turnOpen: exp.turnOpen,
    quiescent,
    blockedLabel: formatBlockedKindLabel(exp.blockedKind, exp.blockedReason),
    stopEpoch: exp.stopEpoch,
    draftWaitActive: exp.draftWaitActive,
    draftWaitRemainingMs: exp.draftWaitRemainingMs,
    pendingCardIds: exp.pendingCardIds.slice(),
    canCancel: exp.turnOpen,
    canSteer:
      exp.runtimeState !== RuntimeState.DEAD && exp.runtimeState !== RuntimeState.SUSPENDED,
    canRespawn: true,
  };
}

export function formatRuntimeState(state: RuntimeState): string {
  switch (state) {
    case RuntimeState.WORKING:
      return "WORKING";
    case RuntimeState.ARMED:
      return "ARMED";
    case RuntimeState.WAITING:
      return "WAITING";
    case RuntimeState.SUBMITTING:
      return "SUBMITTING";
    case RuntimeState.RECONCILING:
      return "RECONCILING";
    case RuntimeState.BLOCKED:
      return "BLOCKED";
    case RuntimeState.SUSPENDED:
      return "SUSPENDED";
    case RuntimeState.DEAD:
      return "DEAD";
    default:
      return "UNSPECIFIED";
  }
}

export function formatStopPhase(phase: StopPhase): string {
  switch (phase) {
    case StopPhase.RUNNING:
      return "RUNNING";
    case StopPhase.STOP_REQUESTED:
      return "STOP_REQUESTED";
    case StopPhase.LOCAL_ADMISSION_CLOSED:
      return "LOCAL_ADMISSION_CLOSED";
    case StopPhase.STOPPING:
      return "STOPPING";
    case StopPhase.STOPPED:
      return "STOPPED";
    case StopPhase.PARTIAL:
      return "PARTIAL（含 Bridged 协作会话）";
    case StopPhase.UNKNOWN:
      return "UNKNOWN（需人工核查）";
    default:
      return "UNSPECIFIED";
  }
}

export function formatUsdMicros(micros?: bigint): string {
  if (micros === undefined) return "—";
  const dollars = Number(micros) / 1_000_000;
  return `$${dollars.toFixed(4)}`;
}
