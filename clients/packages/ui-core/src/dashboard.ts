import {
  BlindRoundPhase,
  BlockedKind,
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

/** L1 Swarm 全局看板与 Attention Inbox 纯状态模型。 */
export interface DashboardState {
  readonly swarms: readonly SwarmSummary[];
  readonly inboxItems: readonly InboxItem[];
  readonly pendingCardsTotal: number;
  readonly localTrustOnly: boolean;
  /** 分作用域 EventRef 屏障表（key 为规范 scope_ref URI，严禁退化为单标量 seq）。 */
  readonly scopeBarriers: Readonly<Record<string, EventRef>>;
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

export function applyMeshOverview(
  state: DashboardState,
  overview: GetMeshOverviewResponse,
): DashboardState {
  return {
    ...state,
    swarms: overview.swarms.slice(),
    pendingCardsTotal: overview.pendingCardsTotal,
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

export function applyInboxList(state: DashboardState, res: ListInboxResponse): DashboardState {
  return {
    ...state,
    inboxItems: sortInboxItems(res.items),
    pendingCardsTotal: res.pendingCardsTotal,
    scopeBarriers: mergeBarriers(state.scopeBarriers, res.appliedThrough),
  };
}

export function applyInboxUpdate(state: DashboardState, item: InboxItem): DashboardState {
  const filtered = state.inboxItems.filter((it) => it.itemId !== item.itemId);
  filtered.push(item);
  return {
    ...state,
    inboxItems: sortInboxItems(filtered),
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

/** 处理 MissedEvents 失效帧：记录分作用域 EventRef 屏障向量并触发三步快照重同步。 */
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
