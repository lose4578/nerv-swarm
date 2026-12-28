// 蜂群可视化两层纯图谱模型与确定性布局引擎（无 DOM 依赖，100% 由真实 ConsoleState 与 BoardMessage 推导）。
// 1. buildSwarmAgentGraph：蜂群内 Agent 协作图谱（支持 hierarchy / by_node 两种确定性布局）
// 2. buildInterSwarmGraph：蜂群间全局星图（Project ↔ Swarm ↔ Node ↔ Room ↔ Peer 真实关联拓扑）

import {
  BlockedKind,
  NodeLifecycleState,
  PrincipalKind,
  QuiesceState,
  RevocationPhase,
  RoomRhythm,
  RuntimeState,
  type Agent,
  type BoardMessage,
  type RoomSummary,
  type StopPhase,
} from "@nerv/sdk-ts";
import { decodeDmChannel } from "./dm";
import { formatId, timestampToMs } from "./format";
import { resolveProjectNameForSwarm, resolveSwarmDisplayName, resolveSwarmSubtitle } from "./naming";
import {
  describeAgentState,
  NODE_STATE_SEMANTICS,
  NODE_TRACK_LABELS,
  REVOCATION_PHASE_SEMANTICS,
  STOP_PHASE_SEMANTICS,
  type SemanticBadge,
  type SemanticTone,
} from "./semantics";
import { resolveSwarmStopLock, type ConsoleState } from "./store";

export interface GraphViewBox {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface GraphCluster {
  readonly id: string;
  readonly kind: "node" | "project";
  readonly entityId: string;
  readonly label: string;
  readonly subtitle: string;
  readonly tone: SemanticTone;
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
  readonly memberIds: readonly string[];
}

export type SwarmAgentLayoutMode = "hierarchy" | "by_node";
export type AgentStatusCategory = "OWNER" | "WORKING" | "WAITING" | "BLOCKED" | "DEAD";
export type SwarmAgentEdgeKind = "mention" | "dm" | "structure";

export interface SwarmAgentGraphOptions {
  readonly layoutMode?: SwarmAgentLayoutMode;
  readonly includeDead?: boolean;
  /** 可选：调用方从 getSwarmSnapshot 取得的最新成员列表，优先于 state.agents 合并。 */
  readonly agents?: readonly Agent[];
  /** 可选：判定 recentActive 的参考时间戳（毫秒），便于单测确定性断言。 */
  readonly nowMs?: number;
  /** 最近活跃脉冲时间窗口（毫秒），默认 5 分钟。 */
  readonly recentWindowMs?: number;
}

export interface SwarmAgentNode {
  readonly id: string;
  readonly nodeType: "owner" | "agent";
  readonly entityId: string;
  readonly agentId?: string;
  readonly displayName: string;
  readonly role: string;
  readonly roleFlags: readonly string[];
  readonly runtimeState?: RuntimeState;
  readonly statusCategory: AgentStatusCategory;
  readonly statusBadge: SemanticBadge;
  readonly isLive: boolean;
  readonly blockedKind?: BlockedKind;
  readonly blockedReason: string;
  readonly nodeId: string;
  readonly harness: string;
  readonly model: string;
  readonly workDir: string;
  readonly quiesceState?: QuiesceState;
  readonly quiesceLabel: string;
  readonly turnOpen: boolean;
  readonly stopEpoch: bigint;
  readonly tier: number;
  readonly clusterId?: string;
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
  readonly cx: number;
  readonly cy: number;
}

export interface SwarmAgentEdge {
  readonly id: string;
  readonly source: string;
  readonly target: string;
  readonly kind: SwarmAgentEdgeKind;
  readonly count: number;
  readonly forwardCount: number;
  readonly reverseCount: number;
  readonly bidirectional: boolean;
  readonly channels: readonly string[];
  readonly lastSeq: bigint;
  readonly lastTimestampMs?: number;
  readonly lastSnippet: string;
  readonly recentActive: boolean;
  readonly path: string;
  readonly labelX: number;
  readonly labelY: number;
}

export interface SwarmAgentGraphStats {
  readonly totalAgents: number;
  readonly aliveAgents: number;
  readonly workingAgents: number;
  readonly blockedAgents: number;
  readonly deadAgents: number;
  readonly hiddenDeadAgents: number;
  readonly messageEdgeCount: number;
  readonly dmEdgeCount: number;
  readonly totalInteractions: number;
}

export interface SwarmAgentGraph {
  readonly kind: "swarm-agents";
  readonly swarmId: string;
  readonly swarmName: string;
  readonly layoutMode: SwarmAgentLayoutMode;
  readonly includeDead: boolean;
  readonly nodes: readonly SwarmAgentNode[];
  readonly edges: readonly SwarmAgentEdge[];
  readonly clusters: readonly GraphCluster[];
  readonly viewBox: GraphViewBox;
  readonly stats: SwarmAgentGraphStats;
}

export interface InterSwarmGraphOptions {
  readonly showNodes?: boolean;
  readonly showRooms?: boolean;
  readonly showFederation?: boolean;
  readonly showStopped?: boolean;
}

export interface SwarmMicroDot {
  readonly agentId: string;
  readonly displayName: string;
  readonly role: string;
  readonly category: "WORKING" | "WAITING" | "BLOCKED" | "DEAD";
}

export type InterSwarmNodeType = "swarm" | "node" | "room" | "peer";
export type InterSwarmStatus = "WORKING" | "WAITING" | "BLOCKED" | "STOPPED";
export type InterSwarmEdgeKind =
  | "swarm_home"
  | "swarm_worker_node"
  | "room_link"
  | "node_topology"
  | "federation";

export interface InterSwarmNode {
  readonly id: string;
  readonly entityId: string;
  readonly nodeType: InterSwarmNodeType;
  readonly displayName: string;
  readonly subtitle: string;
  readonly statusCode: string;
  readonly statusTone: SemanticTone;
  readonly isLive: boolean;
  readonly clusterId?: string;
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
  readonly cx: number;
  readonly cy: number;
  // Swarm 字段
  readonly swarmStatus?: InterSwarmStatus;
  readonly projectId?: string;
  readonly projectName?: string;
  readonly stopEpoch?: bigint;
  readonly stopPhase?: StopPhase;
  readonly aliveAgents?: number;
  readonly totalAgents?: number;
  readonly workingAgents?: number;
  readonly blockedAgents?: number;
  readonly channelCount?: number;
  readonly unreadInboxCount?: number;
  readonly pendingSovereignCards?: number;
  readonly agentDots?: readonly SwarmMicroDot[];
  readonly homeNodeId?: string;
  readonly workerNodeCounts?: Readonly<Record<string, number>>;
  // Node 字段
  readonly nodeState?: NodeLifecycleState;
  readonly online?: boolean;
  readonly latencyMs?: number;
  readonly relayRegion?: string;
  readonly trackLabel?: string;
  readonly harnessCount?: number;
  readonly hostedSwarmCount?: number;
  readonly hostedAgentCount?: number;
  // Room 字段
  readonly roomKind?: "free_floor" | "blind_round" | "direct_link_room";
  readonly roomKindLabel?: string;
  readonly roomClosed?: boolean;
  readonly participantCount?: number;
  readonly connectedSwarmIds?: readonly string[];
  // Peer 字段
  readonly peerOwnerId?: string;
  readonly peerAuthorityId?: string;
  readonly revocationPhase?: RevocationPhase;
  readonly authEpoch?: bigint;
  readonly delegationCount?: number;
}

export interface InterSwarmEdge {
  readonly id: string;
  readonly source: string;
  readonly target: string;
  readonly kind: InterSwarmEdgeKind;
  readonly label: string;
  readonly count?: number;
  readonly crossSwarm?: boolean;
  readonly direct?: boolean;
  readonly latencyMs?: number;
  readonly path: string;
  readonly labelX: number;
  readonly labelY: number;
}

export interface InterSwarmGraphStats {
  readonly projectCount: number;
  readonly swarmCount: number;
  readonly stoppedSwarmCount: number;
  readonly hiddenStoppedSwarmCount: number;
  readonly nodeCount: number;
  readonly roomCount: number;
  readonly crossSwarmRoomCount: number;
  readonly peerCount: number;
  readonly delegationCount: number;
}

export interface InterSwarmGraph {
  readonly kind: "inter-swarm";
  readonly layoutMode: "constellation";
  readonly nodes: readonly InterSwarmNode[];
  readonly edges: readonly InterSwarmEdge[];
  readonly clusters: readonly GraphCluster[];
  readonly viewBox: GraphViewBox;
  readonly stats: InterSwarmGraphStats;
}

interface Box {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
  readonly cx: number;
  readonly cy: number;
}

const DEFAULT_RECENT_WINDOW_MS = 5 * 60 * 1000;

const ROLE_ORDER: Readonly<Record<string, number>> = {
  coordinator: 0,
  envoy: 1,
  worker: 2,
  verifier: 3,
  monitor: 4,
  "doc-gardener": 5,
};

function isLeaderAgent(agent: Agent): boolean {
  const role = agent.role.toLowerCase();
  if (role === "coordinator" || role === "envoy") return true;
  return agent.roleFlags.some((f) => f.toLowerCase() === "envoy" || f.toLowerCase() === "coordinator");
}

function classifyAgentCategory(state: RuntimeState): "WORKING" | "WAITING" | "BLOCKED" | "DEAD" {
  switch (state) {
    case RuntimeState.WORKING:
    case RuntimeState.SUBMITTING:
    case RuntimeState.RECONCILING:
      return "WORKING";
    case RuntimeState.BLOCKED:
      return "BLOCKED";
    case RuntimeState.DEAD:
    case RuntimeState.SUSPENDED:
      return "DEAD";
    default:
      return "WAITING";
  }
}

function formatQuiesceLabel(state: QuiesceState): string {
  switch (state) {
    case QuiesceState.QUIESCENT:
      return "静默";
    case QuiesceState.BACKGROUND_ACTIVE:
      return "后台活跃";
    case QuiesceState.UNOBSERVABLE:
      return "不可观测";
    default:
      return "—";
  }
}

function extractAgentWorkDir(agent: Agent): string {
  const tokens = agent.displayMeta?.tokens;
  if (tokens) {
    const dir = tokens["work_dir"] || tokens["workDir"] || tokens["cwd"];
    if (dir?.trim()) return dir.trim();
  }
  if (agent.workspaceBinding?.worktreeId) return agent.workspaceBinding.worktreeId;
  if (agent.workspaceBinding?.repoId) return agent.workspaceBinding.repoId;
  return "";
}

function extractMessageSnippet(msg: BoardMessage): string {
  const raw = (msg.title ? `${msg.title}：${msg.body}` : msg.body).replace(/\s+/g, " ").trim();
  if (!raw) return "(空消息)";
  return raw.length > 72 ? `${raw.slice(0, 72)}…` : raw;
}

function sortAgentsDeterministically(agents: readonly Agent[]): Agent[] {
  return agents.slice().sort((a, b) => {
    const ra = ROLE_ORDER[a.role.toLowerCase()] ?? 50;
    const rb = ROLE_ORDER[b.role.toLowerCase()] ?? 50;
    if (ra !== rb) return ra - rb;
    const deadA = a.runtimeState === RuntimeState.DEAD ? 1 : 0;
    const deadB = b.runtimeState === RuntimeState.DEAD ? 1 : 0;
    if (deadA !== deadB) return deadA - deadB;
    const na = (a.name || a.agentId).toLowerCase();
    const nb = (b.name || b.agentId).toLowerCase();
    if (na !== nb) return na.localeCompare(nb);
    return a.agentId.localeCompare(b.agentId);
  });
}

function roundCoord(n: number): number {
  return Math.round(n * 10) / 10;
}

/** 根据两端包围盒与平行偏移量构造防遮挡平滑 Bezier 路径及中点标签坐标。 */
function buildBezierEdgePath(
  src: Box,
  dst: Box,
  parallelShift = 0,
  srcPortOffset = 0,
  dstPortOffset = 0,
): { path: string; labelX: number; labelY: number } {
  const srcBottom = src.y + src.height;
  const dstBottom = dst.y + dst.height;

  // 纵向：src 在 dst 上方
  if (dst.y >= srcBottom - 4) {
    const x1 = roundCoord(src.cx + srcPortOffset);
    const y1 = roundCoord(srcBottom);
    const x2 = roundCoord(dst.cx + dstPortOffset);
    const y2 = roundCoord(dst.y);
    const midY = roundCoord((y1 + y2) / 2);
    const cx1 = roundCoord(x1 + parallelShift);
    const cx2 = roundCoord(x2 + parallelShift);
    const path = `M ${x1} ${y1} C ${cx1} ${midY}, ${cx2} ${midY}, ${x2} ${y2}`;
    const labelX = roundCoord((x1 + 3 * cx1 + 3 * cx2 + x2) / 8);
    const labelY = roundCoord((y1 + 6 * midY + y2) / 8);
    return { path, labelX, labelY };
  }

  // 纵向：dst 在 src 上方
  if (src.y >= dstBottom - 4) {
    const x1 = roundCoord(src.cx + srcPortOffset);
    const y1 = roundCoord(src.y);
    const x2 = roundCoord(dst.cx + dstPortOffset);
    const y2 = roundCoord(dstBottom);
    const midY = roundCoord((y1 + y2) / 2);
    const cx1 = roundCoord(x1 + parallelShift);
    const cx2 = roundCoord(x2 + parallelShift);
    const path = `M ${x1} ${y1} C ${cx1} ${midY}, ${cx2} ${midY}, ${x2} ${y2}`;
    const labelX = roundCoord((x1 + 3 * cx1 + 3 * cx2 + x2) / 8);
    const labelY = roundCoord((y1 + 6 * midY + y2) / 8);
    return { path, labelX, labelY };
  }

  // 同行横向交互：向上或向下拱起弧线，防止穿越中间节点卡片
  const dx = dst.cx - src.cx;
  const dist = Math.abs(dx);
  const archDir = parallelShift < 0 ? 1 : -1;
  const archDepth = Math.min(92, 34 + dist * 0.1 + Math.abs(parallelShift));
  const yAnchor = archDir < 0 ? Math.min(src.y, dst.y) : Math.max(srcBottom, dstBottom);
  const x1 = roundCoord(src.cx + Math.sign(dx || 1) * Math.min(28, src.width * 0.2));
  const y1 = roundCoord(archDir < 0 ? src.y : srcBottom);
  const x2 = roundCoord(dst.cx - Math.sign(dx || 1) * Math.min(28, dst.width * 0.2));
  const y2 = roundCoord(archDir < 0 ? dst.y : dstBottom);
  const ctrlX = roundCoord((x1 + x2) / 2);
  const ctrlY = roundCoord(yAnchor + archDir * archDepth);
  const path = `M ${x1} ${y1} Q ${ctrlX} ${ctrlY}, ${x2} ${y2}`;
  const labelX = roundCoord((x1 + 2 * ctrlX + x2) / 4);
  const labelY = roundCoord((y1 + 2 * ctrlY + y2) / 4);
  return { path, labelX, labelY };
}

function expandViewBoxForEdges(
  base: GraphViewBox,
  edges: readonly { labelX: number; labelY: number }[],
): GraphViewBox {
  let minX = base.x;
  let minY = base.y;
  let maxX = base.x + base.width;
  let maxY = base.y + base.height;
  for (const e of edges) {
    if (e.labelX - 48 < minX) minX = e.labelX - 48;
    if (e.labelX + 48 > maxX) maxX = e.labelX + 48;
    if (e.labelY - 36 < minY) minY = e.labelY - 36;
    if (e.labelY + 36 > maxY) maxY = e.labelY + 36;
  }
  return {
    x: roundCoord(minX),
    y: roundCoord(minY),
    width: roundCoord(maxX - minX),
    height: roundCoord(maxY - minY),
  };
}

/** 构造蜂群内 Agent 协作图谱（纯函数，确定性坐标与真实消息聚合）。 */
export function buildSwarmAgentGraph(
  state: ConsoleState,
  swarmId: string,
  messages: readonly BoardMessage[],
  opts: SwarmAgentGraphOptions = {},
): SwarmAgentGraph {
  const layoutMode: SwarmAgentLayoutMode = opts.layoutMode ?? "hierarchy";
  const includeDead = opts.includeDead ?? true;
  const nowMs = opts.nowMs ?? Date.now();
  const recentWindowMs = opts.recentWindowMs ?? DEFAULT_RECENT_WINDOW_MS;

  // 合并该 Swarm 全部 Agent（优先使用调用方传入的新鲜快照）
  const agentMap = new Map<string, Agent>();
  for (const ag of state.agents) {
    if (ag.swarmId === swarmId) agentMap.set(ag.agentId, ag);
  }
  for (const ag of opts.agents ?? []) {
    if (!ag.swarmId || ag.swarmId === swarmId) agentMap.set(ag.agentId, ag);
  }
  const allAgents = sortAgentsDeterministically(Array.from(agentMap.values()));
  const visibleAgents = includeDead
    ? allAgents
    : allAgents.filter((a) => a.runtimeState !== RuntimeState.DEAD);
  const aliveAgents = allAgents.filter((a) => a.runtimeState !== RuntimeState.DEAD);
  const deadAgents = allAgents.filter((a) => a.runtimeState === RuntimeState.DEAD);
  const workingAgents = allAgents.filter((a) => classifyAgentCategory(a.runtimeState) === "WORKING");
  const blockedAgents = allAgents.filter((a) => a.runtimeState === RuntimeState.BLOCKED);

  const knownOwnerIds = new Set<string>();
  if (state.principal?.ownerId) knownOwnerIds.add(state.principal.ownerId);
  if (state.principal?.subjectId) knownOwnerIds.add(state.principal.subjectId);
  for (const ag of allAgents) {
    if (ag.ownerId) knownOwnerIds.add(ag.ownerId);
  }

  const ownerEntityId =
    state.principal?.ownerId ||
    state.principal?.subjectId ||
    allAgents.find((a) => a.ownerId)?.ownerId ||
    "owner";
  const ownerDisplayName =
    state.principal?.ownerId ||
    state.principal?.subjectId ||
    allAgents.find((a) => a.ownerId)?.ownerId ||
    "人类主控 (Owner)";

  const OWNER_W = 220;
  const OWNER_H = 68;
  const AGENT_W = 220;
  const AGENT_H = 86;
  const PAD = 44;
  const GAP_X = 44;
  const GAP_Y = 88;
  const ROW_GAP_Y = 40;

  const leaders = visibleAgents.filter(isLeaderAgent);
  const subordinates = visibleAgents.filter((a) => !isLeaderAgent(a));

  const nodeBoxes = new Map<string, Box & { tier: number; clusterId?: string }>();
  const clusters: GraphCluster[] = [];
  let canvasW = 720;
  let canvasH = 360;

  if (layoutMode === "hierarchy") {
    const MAX_PER_ROW = 5;
    const rows: Array<{ ids: string[]; cardW: number; cardH: number; tier: number }> = [];
    rows.push({ ids: ["owner"], cardW: OWNER_W, cardH: OWNER_H, tier: 0 });

    if (leaders.length > 0) {
      for (let i = 0; i < leaders.length; i += MAX_PER_ROW) {
        rows.push({
          ids: leaders.slice(i, i + MAX_PER_ROW).map((a) => a.agentId),
          cardW: AGENT_W,
          cardH: AGENT_H,
          tier: 1,
        });
      }
    }
    if (subordinates.length > 0) {
      for (let i = 0; i < subordinates.length; i += MAX_PER_ROW) {
        rows.push({
          ids: subordinates.slice(i, i + MAX_PER_ROW).map((a) => a.agentId),
          cardW: AGENT_W,
          cardH: AGENT_H,
          tier: leaders.length > 0 ? 2 : 1,
        });
      }
    }

    let maxRowWidth = OWNER_W;
    for (const row of rows) {
      const rw = row.ids.length * row.cardW + Math.max(0, row.ids.length - 1) * GAP_X;
      if (rw > maxRowWidth) maxRowWidth = rw;
    }
    canvasW = Math.max(720, maxRowWidth + PAD * 2);

    let cursorY = PAD;
    let prevTier = -1;
    for (const row of rows) {
      if (prevTier >= 0) {
        cursorY += row.tier === prevTier ? ROW_GAP_Y : GAP_Y;
      }
      const rw = row.ids.length * row.cardW + Math.max(0, row.ids.length - 1) * GAP_X;
      const startX = (canvasW - rw) / 2;
      row.ids.forEach((id, idx) => {
        const x = roundCoord(startX + idx * (row.cardW + GAP_X));
        const y = roundCoord(cursorY);
        nodeBoxes.set(id, {
          x,
          y,
          width: row.cardW,
          height: row.cardH,
          cx: roundCoord(x + row.cardW / 2),
          cy: roundCoord(y + row.cardH / 2),
          tier: row.tier,
        });
      });
      cursorY += row.cardH;
      prevTier = row.tier;
    }
    canvasH = Math.max(360, cursorY + PAD);
  } else {
    // by_node：按物理 nodeId 分组容器框，跨机协作清晰可见
    const grouped = new Map<string, Agent[]>();
    for (const ag of visibleAgents) {
      const key = ag.nodeId.trim() || "__unassigned__";
      const list = grouped.get(key) ?? [];
      list.push(ag);
      grouped.set(key, list);
    }

    const knownNodeMap = new Map(state.nodes.map((n) => [n.nodeId, n]));
    const groupKeys = Array.from(grouped.keys()).sort((a, b) => {
      if (a === "__unassigned__") return 1;
      if (b === "__unassigned__") return -1;
      const aKnown = knownNodeMap.has(a) ? 0 : 1;
      const bKnown = knownNodeMap.has(b) ? 0 : 1;
      if (aKnown !== bKnown) return aKnown - bKnown;
      return a.localeCompare(b);
    });

    const CLUSTER_PAD = 18;
    const CLUSTER_HEADER_H = 42;
    const INNER_GAP_X = 20;
    const INNER_GAP_Y = 20;
    const CLUSTER_GAP_X = 34;
    const CLUSTER_GAP_Y = 34;
    const MAX_ROW_W = 1140;

    interface ClusterPlan {
      key: string;
      agents: Agent[];
      cols: number;
      width: number;
      height: number;
    }

    const plans: ClusterPlan[] = groupKeys.map((key) => {
      const list = grouped.get(key)!;
      const cols = Math.min(2, Math.max(1, list.length));
      const rowsCount = Math.ceil(list.length / cols);
      const width = CLUSTER_PAD * 2 + cols * AGENT_W + (cols - 1) * INNER_GAP_X;
      const height =
        CLUSTER_HEADER_H + CLUSTER_PAD + rowsCount * AGENT_H + (rowsCount - 1) * INNER_GAP_Y + CLUSTER_PAD;
      return { key, agents: list, cols, width, height };
    });

    const clusterRows: ClusterPlan[][] = [];
    let currentRow: ClusterPlan[] = [];
    let currentRowW = 0;
    for (const plan of plans) {
      const nextW = currentRow.length === 0 ? plan.width : currentRowW + CLUSTER_GAP_X + plan.width;
      if (currentRow.length > 0 && nextW > MAX_ROW_W) {
        clusterRows.push(currentRow);
        currentRow = [plan];
        currentRowW = plan.width;
      } else {
        currentRow.push(plan);
        currentRowW = nextW;
      }
    }
    if (currentRow.length > 0) clusterRows.push(currentRow);

    let maxRowW = OWNER_W;
    for (const row of clusterRows) {
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      if (rw > maxRowW) maxRowW = rw;
    }
    canvasW = Math.max(720, maxRowW + PAD * 2);

    const ownerX = roundCoord((canvasW - OWNER_W) / 2);
    const ownerY = PAD;
    nodeBoxes.set("owner", {
      x: ownerX,
      y: ownerY,
      width: OWNER_W,
      height: OWNER_H,
      cx: roundCoord(ownerX + OWNER_W / 2),
      cy: roundCoord(ownerY + OWNER_H / 2),
      tier: 0,
    });

    let cursorY = ownerY + OWNER_H + GAP_Y - 12;
    for (const row of clusterRows) {
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cursorX = (canvasW - rw) / 2;
      let rowMaxH = 0;

      for (const plan of row) {
        const cx = roundCoord(cursorX);
        const cy = roundCoord(cursorY);
        const knownNode = knownNodeMap.get(plan.key);
        const nodeSem = knownNode ? NODE_STATE_SEMANTICS[knownNode.state] : undefined;
        const rttText = knownNode
          ? knownNode.directLatencyMs > 0
            ? `${knownNode.directLatencyMs}ms`
            : knownNode.relayRegion
              ? `relay:${knownNode.relayRegion}`
              : knownNode.online
                ? "在线"
                : "离线"
          : "";
        const subtitleParts = [
          nodeSem?.code,
          rttText,
          `${plan.agents.length} agents`,
        ].filter(Boolean);

        clusters.push({
          id: plan.key,
          kind: "node",
          entityId: plan.key === "__unassigned__" ? "" : plan.key,
          label: plan.key === "__unassigned__" ? "未分配节点" : plan.key,
          subtitle: subtitleParts.join(" · "),
          tone: nodeSem?.tone ?? "neutral",
          x: cx,
          y: cy,
          width: plan.width,
          height: plan.height,
          memberIds: plan.agents.map((a) => a.agentId),
        });

        plan.agents.forEach((ag, idx) => {
          const col = idx % plan.cols;
          const r = Math.floor(idx / plan.cols);
          const ax = roundCoord(cx + CLUSTER_PAD + col * (AGENT_W + INNER_GAP_X));
          const ay = roundCoord(cy + CLUSTER_HEADER_H + CLUSTER_PAD + r * (AGENT_H + INNER_GAP_Y));
          nodeBoxes.set(ag.agentId, {
            x: ax,
            y: ay,
            width: AGENT_W,
            height: AGENT_H,
            cx: roundCoord(ax + AGENT_W / 2),
            cy: roundCoord(ay + AGENT_H / 2),
            tier: isLeaderAgent(ag) ? 1 : 2,
            clusterId: plan.key,
          });
        });

        cursorX += plan.width + CLUSTER_GAP_X;
        if (plan.height > rowMaxH) rowMaxH = plan.height;
      }
      cursorY += rowMaxH + CLUSTER_GAP_Y;
    }
    canvasH = Math.max(380, cursorY - CLUSTER_GAP_Y + PAD);
  }

  // 构建图谱节点列表
  const ownerBox = nodeBoxes.get("owner")!;
  const nodes: SwarmAgentNode[] = [
    {
      id: "owner",
      nodeType: "owner",
      entityId: ownerEntityId,
      displayName: ownerDisplayName,
      role: "owner",
      roleFlags: [],
      statusCategory: "OWNER",
      statusBadge: {
        code: "OWNER",
        label: "人类主控者",
        tone: "signal",
        needsHuman: false,
      },
      isLive: false,
      blockedReason: "",
      nodeId: "",
      harness: "",
      model: "",
      workDir: "",
      quiesceLabel: "—",
      turnOpen: false,
      stopEpoch: 0n,
      ...ownerBox,
    },
  ];

  for (const ag of visibleAgents) {
    const box = nodeBoxes.get(ag.agentId)!;
    const cat = classifyAgentCategory(ag.runtimeState);
    const badge = describeAgentState(ag.runtimeState, ag.blockedKind);
    nodes.push({
      id: ag.agentId,
      nodeType: "agent",
      entityId: ag.agentId,
      agentId: ag.agentId,
      displayName: ag.displayMeta?.displayAgent?.trim() || ag.name || formatId(ag.agentId),
      role: ag.role || "worker",
      roleFlags: ag.roleFlags.slice(),
      runtimeState: ag.runtimeState,
      statusCategory: cat,
      statusBadge: badge,
      isLive: cat === "WORKING",
      blockedKind: ag.blockedKind,
      blockedReason: ag.blockedReason || "",
      nodeId: ag.nodeId || "",
      harness: ag.harness || "",
      model: ag.model || "",
      workDir: extractAgentWorkDir(ag),
      quiesceState: ag.quiesceState,
      quiesceLabel: formatQuiesceLabel(ag.quiesceState),
      turnOpen: ag.turnOpen,
      stopEpoch: ag.stopEpoch,
      ...box,
    });
  }

  const visibleNodeIdSet = new Set(nodes.map((n) => n.id));
  const nodeById = new Map(nodes.map((n) => [n.id, n]));

  // 解析消息发送者与接收目标的辅助函数（全部基于真实 Agent 列表、Principal 与 BoardMessage 字段）
  const resolveParticipant = (raw: string): string | null => {
    const token = raw.trim().replace(/^@/, "");
    if (!token) return null;
    const exactId = allAgents.find((a) => a.agentId === token);
    if (exactId) return exactId.agentId;
    const exactInst = allAgents.find((a) => a.instanceId && a.instanceId === token);
    if (exactInst) return exactInst.agentId;
    const byName = allAgents.filter((a) => a.name === token);
    if (byName.length === 1) return byName[0].agentId;
    const lower = token.toLowerCase();
    const byLowerName = allAgents.filter((a) => a.name.toLowerCase() === lower);
    if (byLowerName.length === 1) return byLowerName[0].agentId;
    if (
      knownOwnerIds.has(token) ||
      lower === "you" ||
      lower === "owner" ||
      lower === "human" ||
      lower === "user" ||
      lower.startsWith("owner:") ||
      lower.startsWith("human:")
    ) {
      return "owner";
    }
    return null;
  };

  const resolveSender = (msg: BoardMessage): string | null => {
    if (msg.principal?.kind === PrincipalKind.HUMAN) return "owner";
    if (msg.principal?.kind === PrincipalKind.AGENT) {
      const fromSub = resolveParticipant(msg.principal.subjectId);
      if (fromSub) return fromSub;
    }
    const fromField = resolveParticipant(msg.from);
    if (fromField) return fromField;
    if (msg.principal?.subjectId) {
      const hit = resolveParticipant(msg.principal.subjectId);
      if (hit) return hit;
    }
    if (msg.principal?.ownerId && knownOwnerIds.has(msg.principal.ownerId)) {
      return "owner";
    }
    return null;
  };

  // 为 parents 因果链建立 seq -> sender 索引
  const senderBySeq = new Map<string, string>();
  for (const msg of messages) {
    const seq = msg.ref?.seq;
    if (seq && seq > 0n) {
      const s = resolveSender(msg);
      if (s) senderBySeq.set(seq.toString(), s);
    }
  }

  const primaryLeadAgent =
    aliveAgents.find((a) => a.role.toLowerCase() === "coordinator") ??
    aliveAgents.find(isLeaderAgent) ??
    (aliveAgents.length === 1 ? aliveAgents[0] : undefined);

  interface EdgeAcc {
    source: string;
    target: string;
    kind: "mention" | "dm";
    count: number;
    forwardCount: number;
    reverseCount: number;
    channels: Set<string>;
    lastSeq: bigint;
    lastTimestampMs?: number;
    lastSnippet: string;
  }

  const edgeAccMap = new Map<string, EdgeAcc>();

  const recordEdge = (
    fromId: string,
    toId: string,
    kind: "mention" | "dm",
    channelLabel: string,
    msg: BoardMessage,
  ) => {
    if (fromId === toId) return;
    if (!visibleNodeIdSet.has(fromId) || !visibleNodeIdSet.has(toId)) return;

    const fromTier = nodeById.get(fromId)?.tier ?? 9;
    const toTier = nodeById.get(toId)?.tier ?? 9;
    const canonicalSwap =
      fromTier > toTier || (fromTier === toTier && fromId.localeCompare(toId) > 0);
    const canonSrc = canonicalSwap ? toId : fromId;
    const canonDst = canonicalSwap ? fromId : toId;
    const key = `${canonSrc}<->${canonDst}|${kind}`;

    const seq = msg.ref?.seq ?? 0n;
    const tsMs = timestampToMs(msg.createdAt);
    const snippet = extractMessageSnippet(msg);

    const existing = edgeAccMap.get(key);
    if (!existing) {
      edgeAccMap.set(key, {
        source: fromId,
        target: toId,
        kind,
        count: 1,
        forwardCount: 1,
        reverseCount: 0,
        channels: new Set([channelLabel]),
        lastSeq: seq,
        lastTimestampMs: tsMs,
        lastSnippet: snippet,
      });
      return;
    }

    existing.count += 1;
    if (fromId === existing.source && toId === existing.target) {
      existing.forwardCount += 1;
    } else {
      existing.reverseCount += 1;
    }
    existing.channels.add(channelLabel);

    const isNewer =
      seq > existing.lastSeq ||
      (seq === existing.lastSeq &&
        tsMs !== undefined &&
        (existing.lastTimestampMs === undefined || tsMs >= existing.lastTimestampMs));
    if (isNewer) {
      existing.lastSeq = seq;
      if (tsMs !== undefined) existing.lastTimestampMs = tsMs;
      existing.lastSnippet = snippet;
    }
  };

  for (const msg of messages) {
    const senderId = resolveSender(msg);
    if (!senderId) continue;

    // 1. DM 频道（dm.v2.<hex1>_<hex2>）
    if (msg.channel.startsWith("dm.")) {
      const pair = decodeDmChannel(msg.channel);
      if (pair) {
        const p1 = resolveParticipant(pair[0]);
        const p2 = resolveParticipant(pair[1]);
        const peer = p1 === senderId ? p2 : p2 === senderId ? p1 : p1 || p2;
        if (peer && peer !== senderId) {
          recordEdge(senderId, peer, "dm", "DM", msg);
        }
      }
      continue;
    }

    const chanLabel = msg.channel ? `#${msg.channel}` : "#main";

    // 2. 显式 / 已解析 @mentions
    const mentionTargets = new Set<string>();
    const rawMentions = [...msg.resolvedMentions, ...msg.explicitMentions];
    let hasAllBroadcast = false;
    for (const raw of rawMentions) {
      const clean = raw.trim().replace(/^@/, "").toLowerCase();
      if (clean === "all") {
        hasAllBroadcast = true;
        continue;
      }
      const targetId = resolveParticipant(raw);
      if (targetId && targetId !== senderId) {
        mentionTargets.add(targetId);
      }
    }
    if (mentionTargets.size === 0 && hasAllBroadcast) {
      for (const ag of aliveAgents) {
        if (ag.agentId !== senderId) mentionTargets.add(ag.agentId);
      }
    }

    if (mentionTargets.size > 0) {
      for (const targetId of mentionTargets) {
        recordEdge(senderId, targetId, "mention", chanLabel, msg);
      }
      continue;
    }

    // 3. 因果 parents 回复目标
    let matchedParent = false;
    for (const parentRef of msg.parents) {
      const parentSender = senderBySeq.get(parentRef.seq.toString());
      if (parentSender && parentSender !== senderId) {
        recordEdge(senderId, parentSender, "mention", chanLabel, msg);
        matchedParent = true;
      }
    }
    if (matchedParent) continue;

    // 4. 主对话隐式路由（Owner <-> 唯一领路人/单 Agent）
    const isMainChan = !msg.channel || msg.channel === "main";
    if (isMainChan) {
      if (senderId === "owner" && primaryLeadAgent) {
        recordEdge("owner", primaryLeadAgent.agentId, "mention", chanLabel, msg);
      } else if (
        senderId !== "owner" &&
        primaryLeadAgent &&
        senderId === primaryLeadAgent.agentId
      ) {
        recordEdge(senderId, "owner", "mention", chanLabel, msg);
      }
    }
  }

  // 构建指挥层级结构基准线（无消息时依然清晰呈现 Owner → Coordinator/Envoy → Workers 编排）
  const structuralPairs: Array<[string, string]> = [];
  if (leaders.length > 0) {
    for (const ld of leaders) {
      structuralPairs.push(["owner", ld.agentId]);
    }
    const primarySubParent =
      leaders.find((a) => a.role.toLowerCase() === "coordinator" && a.runtimeState !== RuntimeState.DEAD) ??
      leaders.find((a) => a.role.toLowerCase() === "coordinator") ??
      leaders[0];
    for (const sub of subordinates) {
      structuralPairs.push([primarySubParent.agentId, sub.agentId]);
    }
  } else {
    const targets = visibleAgents.some((a) => a.runtimeState !== RuntimeState.DEAD)
      ? visibleAgents.filter((a) => a.runtimeState !== RuntimeState.DEAD)
      : visibleAgents;
    for (const ag of targets) {
      structuralPairs.push(["owner", ag.agentId]);
    }
  }

  // 合并真实消息边与结构基准线，并处理同一节点对之间的多条平行边防重叠偏移
  const rawEdges: Array<{
    id: string;
    pairKey: string;
    source: string;
    target: string;
    kind: SwarmAgentEdgeKind;
    count: number;
    forwardCount: number;
    reverseCount: number;
    bidirectional: boolean;
    channels: string[];
    lastSeq: bigint;
    lastTimestampMs?: number;
    lastSnippet: string;
    recentActive: boolean;
  }> = [];

  const mentionPairs = new Set<string>();
  const makePairKey = (a: string, b: string) => (a < b ? `${a}|${b}` : `${b}|${a}`);

  for (const acc of edgeAccMap.values()) {
    const pk = makePairKey(acc.source, acc.target);
    if (acc.kind === "mention") mentionPairs.add(pk);
    const recentActive =
      acc.lastTimestampMs !== undefined &&
      nowMs - acc.lastTimestampMs <= recentWindowMs &&
      nowMs - acc.lastTimestampMs >= -60_000;
    rawEdges.push({
      id: `${acc.kind}:${acc.source}->${acc.target}`,
      pairKey: pk,
      source: acc.source,
      target: acc.target,
      kind: acc.kind,
      count: acc.count,
      forwardCount: acc.forwardCount,
      reverseCount: acc.reverseCount,
      bidirectional: acc.forwardCount > 0 && acc.reverseCount > 0,
      channels: Array.from(acc.channels).sort(),
      lastSeq: acc.lastSeq,
      lastTimestampMs: acc.lastTimestampMs,
      lastSnippet: acc.lastSnippet,
      recentActive,
    });
  }

  for (const [src, dst] of structuralPairs) {
    const pk = makePairKey(src, dst);
    if (mentionPairs.has(pk)) continue;
    rawEdges.push({
      id: `structure:${src}->${dst}`,
      pairKey: pk,
      source: src,
      target: dst,
      kind: "structure",
      count: 0,
      forwardCount: 0,
      reverseCount: 0,
      bidirectional: false,
      channels: [],
      lastSeq: 0n,
      lastSnippet: "",
      recentActive: false,
    });
  }

  // 按 pairKey 分组分配平行偏移量，确保同一对节点间的 structure / dm / mention 永不重叠
  const pairGroups = new Map<string, number[]>();
  rawEdges.forEach((e, idx) => {
    const list = pairGroups.get(e.pairKey) ?? [];
    list.push(idx);
    pairGroups.set(e.pairKey, list);
  });

  const edges: SwarmAgentEdge[] = rawEdges.map((e, idx) => {
    const group = pairGroups.get(e.pairKey) ?? [idx];
    const slot = group.indexOf(idx);
    const shift = group.length === 1 ? 0 : (slot - (group.length - 1) / 2) * 34;
    const srcBox = nodeById.get(e.source)!;
    const dstBox = nodeById.get(e.target)!;
    const geom = buildBezierEdgePath(srcBox, dstBox, shift);
    return {
      id: e.id,
      source: e.source,
      target: e.target,
      kind: e.kind,
      count: e.count,
      forwardCount: e.forwardCount,
      reverseCount: e.reverseCount,
      bidirectional: e.bidirectional,
      channels: e.channels,
      lastSeq: e.lastSeq,
      lastTimestampMs: e.lastTimestampMs,
      lastSnippet: e.lastSnippet,
      recentActive: e.recentActive,
      path: geom.path,
      labelX: geom.labelX,
      labelY: geom.labelY,
    };
  });

  const messageEdges = edges.filter((e) => e.kind === "mention");
  const dmEdges = edges.filter((e) => e.kind === "dm");
  const totalInteractions = edges.reduce((acc, e) => acc + e.count, 0);

  const viewBox = expandViewBoxForEdges(
    { x: 0, y: 0, width: roundCoord(canvasW), height: roundCoord(canvasH) },
    edges,
  );

  return {
    kind: "swarm-agents",
    swarmId,
    swarmName: resolveSwarmDisplayName(swarmId, state) || swarmId,
    layoutMode,
    includeDead,
    nodes,
    edges,
    clusters,
    viewBox,
    stats: {
      totalAgents: allAgents.length,
      aliveAgents: aliveAgents.length,
      workingAgents: workingAgents.length,
      blockedAgents: blockedAgents.length,
      deadAgents: deadAgents.length,
      hiddenDeadAgents: includeDead ? 0 : deadAgents.length,
      messageEdgeCount: messageEdges.length,
      dmEdgeCount: dmEdges.length,
      totalInteractions,
    },
  };
}

/** 从真实 RoomSummary 解析参与该会议室的 Swarm ID 列表。 */
function resolveRoomConnectedSwarms(
  room: RoomSummary,
  state: ConsoleState,
  allSwarmIds: ReadonlySet<string>,
  swarmsByProject: ReadonlyMap<string, readonly string[]>,
): string[] {
  const resolved = new Set<string>();
  const participants = room.config?.participants ?? [];

  for (const p of participants) {
    const pid = p.participantId.trim();
    const subId = p.principal?.subjectId?.trim() || "";
    const instId = p.principal?.instanceId?.trim() || "";
    // 兼容扩展字段或直接传 swarmId / swarm:<id>
    const maybeSwarmId = (p as unknown as { swarmId?: string }).swarmId?.trim() || "";
    if (maybeSwarmId && allSwarmIds.has(maybeSwarmId)) {
      resolved.add(maybeSwarmId);
      continue;
    }
    const stripped = pid.startsWith("swarm:") ? pid.slice("swarm:".length) : pid;
    if (stripped && allSwarmIds.has(stripped)) {
      resolved.add(stripped);
      continue;
    }
    if (subId && allSwarmIds.has(subId)) {
      resolved.add(subId);
      continue;
    }
    // 通过 agentId / name / instanceId 反查 state.agents 对应的 swarmId
    const matchedAgent = state.agents.find(
      (a) =>
        (pid && (a.agentId === pid || a.name === pid)) ||
        (subId && a.agentId === subId) ||
        (instId && a.instanceId === instId),
    );
    if (matchedAgent?.swarmId && allSwarmIds.has(matchedAgent.swarmId)) {
      resolved.add(matchedAgent.swarmId);
    }
  }

  // 若无显式参与者指向任何 Swarm 且 room.projectId 匹配项目，则关联该项目下所有 Swarm
  if (resolved.size === 0 && room.projectId.trim()) {
    for (const sid of swarmsByProject.get(room.projectId.trim()) ?? []) {
      resolved.add(sid);
    }
  }

  return Array.from(resolved).sort();
}

function classifyRoomKind(room: RoomSummary): {
  kind: "free_floor" | "blind_round" | "direct_link_room";
  label: string;
} {
  const preset = room.config?.preset?.trim() || "";
  if (preset === "direct_link_room") {
    return { kind: "direct_link_room", label: "直连会议室" };
  }
  if (room.config?.rhythm === RoomRhythm.BLIND_ROUND || preset === "room_blind_round") {
    return { kind: "blind_round", label: "盲评会议室" };
  }
  return { kind: "free_floor", label: "自由会议室" };
}

/** 构造蜂群间全局星图（Swarm ↔ Project ↔ Node ↔ Room ↔ Federation Peer，100% 真实数据）。 */
export function buildInterSwarmGraph(
  state: ConsoleState,
  opts: InterSwarmGraphOptions = {},
): InterSwarmGraph {
  const showNodes = opts.showNodes ?? true;
  const showRooms = opts.showRooms ?? true;
  const showFederation = opts.showFederation ?? true;
  const showStopped = opts.showStopped ?? true;

  // 1. 汇总全部 Swarm 并提取真实状态、微缩 Agent 点阵、Home 与 Worker 节点分布
  const swarmIdList = Array.from(
    new Set([
      ...state.swarms.map((s) => s.swarmId),
      ...state.dashboard.swarms.map((s) => s.swarmId),
    ]),
  ).filter(Boolean);
  const allSwarmIdSet = new Set(swarmIdList);
  const homeBySwarm = new Map(state.swarmHomes.map((h) => [h.swarmId, h]));

  interface SwarmRecord {
    swarmId: string;
    displayName: string;
    subtitle: string;
    projectId: string;
    projectName: string;
    status: InterSwarmStatus;
    statusCode: string;
    statusTone: SemanticTone;
    stopEpoch: bigint;
    stopPhase?: StopPhase;
    isStopped: boolean;
    aliveAgents: number;
    totalAgents: number;
    workingAgents: number;
    blockedAgents: number;
    channelCount: number;
    unreadInboxCount: number;
    pendingSovereignCards: number;
    agentDots: SwarmMicroDot[];
    homeNodeId: string;
    workerNodeCounts: Record<string, number>;
    authorityId: string;
  }

  const allSwarmRecords: SwarmRecord[] = [];
  const swarmsByProject = new Map<string, string[]>();

  for (const sid of swarmIdList) {
    const sw = state.swarms.find((s) => s.swarmId === sid);
    const sum = state.dashboard.swarms.find((s) => s.swarmId === sid);
    const projectId = (sw?.projectId || sum?.projectId || "").trim();
    const projectName =
      resolveProjectNameForSwarm(sid, state) ||
      (projectId ? formatId(projectId, 8, 4) : "独立蜂群");
    const stopLock = resolveSwarmStopLock(sid, state);
    const isStopped = Boolean(stopLock && stopLock.stopEpoch > 0n);

    const swarmAgents = sortAgentsDeterministically(
      state.agents.filter((a) => a.swarmId === sid),
    );
    const agentDots: SwarmMicroDot[] = swarmAgents.map((a) => ({
      agentId: a.agentId,
      displayName: a.name || formatId(a.agentId),
      role: a.role || "worker",
      category: classifyAgentCategory(a.runtimeState),
    }));

    const aliveFromList = swarmAgents.filter((a) => a.runtimeState !== RuntimeState.DEAD).length;
    const workingFromList = swarmAgents.filter(
      (a) => classifyAgentCategory(a.runtimeState) === "WORKING",
    ).length;
    const blockedFromList = swarmAgents.filter(
      (a) => a.runtimeState === RuntimeState.BLOCKED,
    ).length;

    const workingAgents = Math.max(workingFromList, sum?.workingAgents ?? 0);
    const blockedAgents = Math.max(blockedFromList, sum?.blockedAgents ?? 0);
    const summaryAlive = (sum?.workingAgents ?? 0) + (sum?.waitingAgents ?? 0) + (sum?.blockedAgents ?? 0);
    const aliveAgents = Math.max(aliveFromList, summaryAlive);
    const totalAgents = Math.max(swarmAgents.length, aliveAgents);
    const channelCount = (state.channelsBySwarm[sid] ?? []).filter((c) => !c.archived).length;
    const unreadInboxCount = sum?.unreadInboxCount ?? 0;
    const pendingSovereignCards = sum?.pendingSovereignCards ?? 0;

    let status: InterSwarmStatus;
    let statusCode: string;
    let statusTone: SemanticTone;
    if (isStopped && stopLock) {
      status = "STOPPED";
      const stopSem = STOP_PHASE_SEMANTICS[stopLock.phase];
      statusCode = `${stopSem.code} · e#${stopLock.stopEpoch.toString()}`;
      statusTone = stopSem.tone;
    } else if (blockedAgents > 0 || pendingSovereignCards > 0) {
      status = "BLOCKED";
      statusCode = pendingSovereignCards > 0 ? `NEEDS YOU · ${pendingSovereignCards}` : `BLOCKED · ${blockedAgents}`;
      statusTone = pendingSovereignCards > 0 ? "signal" : "warn";
    } else if (workingAgents > 0) {
      status = "WORKING";
      statusCode = `WORKING · ${workingAgents}`;
      statusTone = "ok";
    } else {
      status = "WAITING";
      statusCode = "WAITING";
      statusTone = "neutral";
    }

    const homeNodeId = homeBySwarm.get(sid)?.homeNodeId?.trim() || "";
    const workerNodeCounts: Record<string, number> = {};
    const agentsForNodes = aliveFromList > 0
      ? swarmAgents.filter((a) => a.runtimeState !== RuntimeState.DEAD)
      : swarmAgents;
    for (const ag of agentsForNodes) {
      const nid = ag.nodeId.trim();
      if (!nid) continue;
      workerNodeCounts[nid] = (workerNodeCounts[nid] ?? 0) + 1;
    }

    if (projectId) {
      const list = swarmsByProject.get(projectId) ?? [];
      list.push(sid);
      swarmsByProject.set(projectId, list);
    }

    allSwarmRecords.push({
      swarmId: sid,
      displayName: resolveSwarmDisplayName(sid, state) || sid,
      subtitle: resolveSwarmSubtitle(sid, state),
      projectId,
      projectName,
      status,
      statusCode,
      statusTone,
      stopEpoch: stopLock?.stopEpoch ?? 0n,
      stopPhase: stopLock?.phase,
      isStopped,
      aliveAgents,
      totalAgents,
      workingAgents,
      blockedAgents,
      channelCount,
      unreadInboxCount,
      pendingSovereignCards,
      agentDots,
      homeNodeId,
      workerNodeCounts,
      authorityId: sw?.authorityId || "",
    });
  }

  const stoppedTotal = allSwarmRecords.filter((s) => s.isStopped).length;
  const visibleSwarms = showStopped
    ? allSwarmRecords
    : allSwarmRecords.filter((s) => !s.isStopped);
  const visibleSwarmIdSet = new Set(visibleSwarms.map((s) => s.swarmId));

  // 按 Project 分组
  const projectGroups = new Map<string, { projectId: string; label: string; swarms: SwarmRecord[] }>();
  for (const sw of visibleSwarms) {
    const key = sw.projectId || "__standalone__";
    const group = projectGroups.get(key) ?? {
      projectId: sw.projectId,
      label: sw.projectName,
      swarms: [],
    };
    group.swarms.push(sw);
    projectGroups.set(key, group);
  }
  const orderedProjects = Array.from(projectGroups.entries()).sort(([ka, a], [kb, b]) => {
    if (ka === "__standalone__") return 1;
    if (kb === "__standalone__") return -1;
    return a.label.localeCompare(b.label) || ka.localeCompare(kb);
  });

  // 2. 筛选可见 Rooms / Nodes / Peers
  const visibleRooms = showRooms
    ? state.rooms
        .filter((r) => !r.closed || showStopped)
        .map((room) => {
          const allConnected = resolveRoomConnectedSwarms(room, state, allSwarmIdSet, swarmsByProject);
          const connected = allConnected.filter((sid) => visibleSwarmIdSet.has(sid));
          const kindInfo = classifyRoomKind(room);
          return { room, connected, kindInfo };
        })
    : [];

  const visibleNodes = showNodes ? state.nodes.slice().sort((a, b) => a.nodeId.localeCompare(b.nodeId)) : [];
  const visibleNodeIdSet = new Set(visibleNodes.map((n) => n.nodeId));

  const visiblePeers = showFederation ? state.peers.slice() : [];
  const visibleDelegations = showFederation ? state.delegations.slice() : [];

  // 3. 确定性三层星图布局：顶层（Room + Peer，无数据时零占位）→ 中央主带（Project 聚类容器 + Swarm 卡片）→ 底层（物理 Node）
  const PAD = 44;
  const SWARM_W = 240;
  const SWARM_H = 102;
  const NODE_W = 200;
  const NODE_H = 76;
  const ROOM_W = 214;
  const ROOM_H = 72;
  const PEER_W = 208;
  const PEER_H = 72;
  const PROJ_PAD = 18;
  const PROJ_HEADER_H = 38;
  const SWARM_GAP_X = 20;
  const SWARM_GAP_Y = 20;
  const CLUSTER_GAP_X = 34;
  const CLUSTER_GAP_Y = 30;
  const BAND_GAP_Y = 92;
  const TOP_GAP_X = 28;
  const TOP_ROW_GAP_Y = 24;
  const NODE_GAP_X = 28;
  const NODE_ROW_GAP_Y = 26;
  const MAX_BAND_W = 1160;

  interface ProjectPlan {
    key: string;
    projectId: string;
    label: string;
    swarms: SwarmRecord[];
    cols: number;
    width: number;
    height: number;
  }

  const projectPlans: ProjectPlan[] = orderedProjects.map(([key, g]) => {
    const cols = Math.min(3, Math.max(1, g.swarms.length));
    const rowsCount = Math.ceil(g.swarms.length / cols);
    const width = PROJ_PAD * 2 + cols * SWARM_W + (cols - 1) * SWARM_GAP_X;
    const height =
      PROJ_HEADER_H + PROJ_PAD + rowsCount * SWARM_H + (rowsCount - 1) * SWARM_GAP_Y + PROJ_PAD;
    return {
      key,
      projectId: g.projectId,
      label: g.label,
      swarms: g.swarms,
      cols,
      width,
      height,
    };
  });

  const projectRows: ProjectPlan[][] = [];
  let curProjRow: ProjectPlan[] = [];
  let curProjW = 0;
  for (const plan of projectPlans) {
    const nextW = curProjRow.length === 0 ? plan.width : curProjW + CLUSTER_GAP_X + plan.width;
    if (curProjRow.length > 0 && nextW > MAX_BAND_W) {
      projectRows.push(curProjRow);
      curProjRow = [plan];
      curProjW = plan.width;
    } else {
      curProjRow.push(plan);
      curProjW = nextW;
    }
  }
  if (curProjRow.length > 0) projectRows.push(curProjRow);

  // 计算顶带（Rooms + Peers）分页行
  type TopItem =
    | { kind: "room"; data: (typeof visibleRooms)[number]; width: number; height: number }
    | { kind: "peer"; data: (typeof visiblePeers)[number]; width: number; height: number };

  const topItems: TopItem[] = [
    ...visibleRooms.map((r) => ({ kind: "room" as const, data: r, width: ROOM_W, height: ROOM_H })),
    ...visiblePeers.map((p) => ({ kind: "peer" as const, data: p, width: PEER_W, height: PEER_H })),
  ];

  const topRows: TopItem[][] = [];
  let curTopRow: TopItem[] = [];
  let curTopW = 0;
  for (const item of topItems) {
    const nextW = curTopRow.length === 0 ? item.width : curTopW + TOP_GAP_X + item.width;
    if (curTopRow.length > 0 && nextW > MAX_BAND_W) {
      topRows.push(curTopRow);
      curTopRow = [item];
      curTopW = item.width;
    } else {
      curTopRow.push(item);
      curTopW = nextW;
    }
  }
  if (curTopRow.length > 0) topRows.push(curTopRow);

  // 计算底带（物理节点）分页行
  const MAX_NODES_PER_ROW = 5;
  const nodeRows: Array<typeof visibleNodes> = [];
  for (let i = 0; i < visibleNodes.length; i += MAX_NODES_PER_ROW) {
    nodeRows.push(visibleNodes.slice(i, i + MAX_NODES_PER_ROW));
  }

  // 计算画布最大宽度
  let maxContentW = 680;
  for (const row of topRows) {
    const w = row.reduce((acc, it) => acc + it.width, 0) + Math.max(0, row.length - 1) * TOP_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  for (const row of projectRows) {
    const w = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  for (const row of nodeRows) {
    const w = row.length * NODE_W + Math.max(0, row.length - 1) * NODE_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  const canvasW = roundCoord(Math.max(760, maxContentW + PAD * 2));

  const graphNodes: InterSwarmNode[] = [];
  const clusters: GraphCluster[] = [];
  let cursorY = PAD;
  let hasPlacedBand = false;

  // 放置顶带：Rooms & Peers
  if (topRows.length > 0) {
    for (let rIdx = 0; rIdx < topRows.length; rIdx++) {
      const row = topRows[rIdx];
      if (rIdx > 0) cursorY += TOP_ROW_GAP_Y;
      const rw = row.reduce((acc, it) => acc + it.width, 0) + Math.max(0, row.length - 1) * TOP_GAP_X;
      let cx = (canvasW - rw) / 2;
      let rowH = 0;

      for (const item of row) {
        const x = roundCoord(cx);
        const y = roundCoord(cursorY);
        if (item.kind === "room") {
          const { room, connected, kindInfo } = item.data;
          const topic =
            room.config?.topic?.trim() ||
            room.config?.scopeId?.trim() ||
            formatId(room.roomScopeRef, 10, 6);
          const isCross = connected.length >= 2;
          graphNodes.push({
            id: `room:${room.roomScopeRef}`,
            entityId: room.roomScopeRef,
            nodeType: "room",
            displayName: topic,
            subtitle: `${kindInfo.label} · ${room.config?.participants.length ?? 0} 成员`,
            statusCode: room.closed ? "CLOSED" : isCross ? `跨群 · ${connected.length}` : kindInfo.label,
            statusTone: room.closed ? "idle" : isCross ? "signal" : "info",
            isLive: !room.closed && isCross,
            x,
            y,
            width: item.width,
            height: item.height,
            cx: roundCoord(x + item.width / 2),
            cy: roundCoord(y + item.height / 2),
            roomKind: kindInfo.kind,
            roomKindLabel: kindInfo.label,
            roomClosed: room.closed,
            participantCount: room.config?.participants.length ?? 0,
            connectedSwarmIds: connected,
          });
        } else {
          const peer = item.data;
          const peerEntityId = peer.peerAuthorityId || peer.peerOwnerId;
          const sem = REVOCATION_PHASE_SEMANTICS[peer.revocationPhase];
          const peerDelegations = visibleDelegations.filter(
            (d) => d.ownerId === peer.peerOwnerId || d.billingPayer === peer.peerOwnerId,
          );
          graphNodes.push({
            id: `peer:${peerEntityId}`,
            entityId: peerEntityId,
            nodeType: "peer",
            displayName: peer.peerOwnerId || peer.peerAuthorityId,
            subtitle: `${peer.peerAuthorityId || "peer"} · auth#${peer.authEpoch.toString()}`,
            statusCode: sem.code,
            statusTone: sem.tone,
            isLive: peer.revocationPhase === RevocationPhase.ACTIVE,
            x,
            y,
            width: item.width,
            height: item.height,
            cx: roundCoord(x + item.width / 2),
            cy: roundCoord(y + item.height / 2),
            peerOwnerId: peer.peerOwnerId,
            peerAuthorityId: peer.peerAuthorityId,
            revocationPhase: peer.revocationPhase,
            authEpoch: peer.authEpoch,
            delegationCount: peerDelegations.length,
          });
        }
        cx += item.width + TOP_GAP_X;
        if (item.height > rowH) rowH = item.height;
      }
      cursorY += rowH;
    }
    hasPlacedBand = true;
  }

  // 放置中央带：Project 分组容器与 Swarm 卡片
  if (projectRows.length > 0) {
    if (hasPlacedBand) cursorY += BAND_GAP_Y;
    for (let rIdx = 0; rIdx < projectRows.length; rIdx++) {
      const row = projectRows[rIdx];
      if (rIdx > 0) cursorY += CLUSTER_GAP_Y;
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cx = (canvasW - rw) / 2;
      let rowH = 0;

      for (const plan of row) {
        const px = roundCoord(cx);
        const py = roundCoord(cursorY);
        const clusterId = `project:${plan.key}`;
        const totalInProj = plan.swarms.reduce((acc, s) => acc + s.totalAgents, 0);
        clusters.push({
          id: clusterId,
          kind: "project",
          entityId: plan.projectId,
          label: plan.label,
          subtitle: `${plan.swarms.length} 蜂群 · ${totalInProj} Agents`,
          tone: plan.swarms.some((s) => s.isStopped)
            ? "danger"
            : plan.swarms.some((s) => s.status === "BLOCKED")
              ? "warn"
              : "neutral",
          x: px,
          y: py,
          width: plan.width,
          height: plan.height,
          memberIds: plan.swarms.map((s) => `swarm:${s.swarmId}`),
        });

        plan.swarms.forEach((sw, idx) => {
          const col = idx % plan.cols;
          const r = Math.floor(idx / plan.cols);
          const sx = roundCoord(px + PROJ_PAD + col * (SWARM_W + SWARM_GAP_X));
          const sy = roundCoord(py + PROJ_HEADER_H + PROJ_PAD + r * (SWARM_H + SWARM_GAP_Y));
          graphNodes.push({
            id: `swarm:${sw.swarmId}`,
            entityId: sw.swarmId,
            nodeType: "swarm",
            displayName: sw.displayName,
            subtitle: sw.subtitle,
            statusCode: sw.statusCode,
            statusTone: sw.statusTone,
            isLive: sw.status === "WORKING",
            clusterId,
            x: sx,
            y: sy,
            width: SWARM_W,
            height: SWARM_H,
            cx: roundCoord(sx + SWARM_W / 2),
            cy: roundCoord(sy + SWARM_H / 2),
            swarmStatus: sw.status,
            projectId: sw.projectId,
            projectName: sw.projectName,
            stopEpoch: sw.stopEpoch,
            stopPhase: sw.stopPhase,
            aliveAgents: sw.aliveAgents,
            totalAgents: sw.totalAgents,
            workingAgents: sw.workingAgents,
            blockedAgents: sw.blockedAgents,
            channelCount: sw.channelCount,
            unreadInboxCount: sw.unreadInboxCount,
            pendingSovereignCards: sw.pendingSovereignCards,
            agentDots: sw.agentDots,
            homeNodeId: sw.homeNodeId,
            workerNodeCounts: sw.workerNodeCounts,
          });
        });

        cx += plan.width + CLUSTER_GAP_X;
        if (plan.height > rowH) rowH = plan.height;
      }
      cursorY += rowH;
    }
    hasPlacedBand = true;
  }

  // 放置底带：物理算力节点
  if (nodeRows.length > 0) {
    if (hasPlacedBand) cursorY += BAND_GAP_Y;
    for (let rIdx = 0; rIdx < nodeRows.length; rIdx++) {
      const row = nodeRows[rIdx];
      if (rIdx > 0) cursorY += NODE_ROW_GAP_Y;
      const rw = row.length * NODE_W + Math.max(0, row.length - 1) * NODE_GAP_X;
      let cx = (canvasW - rw) / 2;

      for (const node of row) {
        const x = roundCoord(cx);
        const y = roundCoord(cursorY);
        const sem = NODE_STATE_SEMANTICS[node.state];
        const rtt =
          node.directLatencyMs > 0
            ? `${node.directLatencyMs}ms`
            : node.relayRegion
              ? `relay:${node.relayRegion}`
              : node.online
                ? "在线"
                : "离线";

        const hostedSwarms = visibleSwarms.filter(
          (sw) => sw.homeNodeId === node.nodeId || (sw.workerNodeCounts[node.nodeId] ?? 0) > 0,
        );
        const hostedAgents = visibleSwarms.reduce(
          (acc, sw) => acc + (sw.workerNodeCounts[node.nodeId] ?? 0),
          0,
        );

        graphNodes.push({
          id: `node:${node.nodeId}`,
          entityId: node.nodeId,
          nodeType: "node",
          displayName: node.nodeId,
          subtitle: `${NODE_TRACK_LABELS[node.track]} · ${rtt}`,
          statusCode: sem.code,
          statusTone: sem.tone,
          isLive: node.state === NodeLifecycleState.ACTIVE && node.online,
          x,
          y,
          width: NODE_W,
          height: NODE_H,
          cx: roundCoord(x + NODE_W / 2),
          cy: roundCoord(y + NODE_H / 2),
          nodeState: node.state,
          online: node.online,
          latencyMs: node.directLatencyMs,
          relayRegion: node.relayRegion,
          trackLabel: NODE_TRACK_LABELS[node.track],
          harnessCount: node.beacon?.harnesses.length ?? 0,
          hostedSwarmCount: hostedSwarms.length,
          hostedAgentCount: hostedAgents,
        });
        cx += NODE_W + NODE_GAP_X;
      }
      cursorY += NODE_H;
    }
  }

  const canvasH = roundCoord(Math.max(340, cursorY + PAD));
  const nodeById = new Map(graphNodes.map((n) => [n.id, n]));

  // 4. 构建全部真实蜂群间连线
  interface PendingEdge {
    id: string;
    source: string;
    target: string;
    kind: InterSwarmEdgeKind;
    label: string;
    count?: number;
    crossSwarm?: boolean;
    direct?: boolean;
    latencyMs?: number;
  }

  const pendingEdges: PendingEdge[] = [];
  const edgeKeys = new Set<string>();
  const pushEdge = (edge: PendingEdge) => {
    if (edgeKeys.has(edge.id)) return;
    if (!nodeById.has(edge.source) || !nodeById.has(edge.target)) return;
    edgeKeys.add(edge.id);
    pendingEdges.push(edge);
  };

  // 4a. Swarm ↔ 物理节点（HOME 实线 + 跨机 Worker 落点边）
  if (showNodes) {
    for (const sw of visibleSwarms) {
      const swarmNodeId = `swarm:${sw.swarmId}`;
      const homeId = sw.homeNodeId;
      if (homeId && visibleNodeIdSet.has(homeId)) {
        const homeWorkerCount = sw.workerNodeCounts[homeId] ?? 0;
        pushEdge({
          id: `swarm_home:${sw.swarmId}->${homeId}`,
          source: swarmNodeId,
          target: `node:${homeId}`,
          kind: "swarm_home",
          label: homeWorkerCount > 0 ? `HOME · ${homeWorkerCount} agents` : "HOME",
          count: homeWorkerCount,
        });
      }
      for (const [nid, count] of Object.entries(sw.workerNodeCounts)) {
        if (!visibleNodeIdSet.has(nid) || nid === homeId) continue;
        pushEdge({
          id: `swarm_worker_node:${sw.swarmId}->${nid}`,
          source: swarmNodeId,
          target: `node:${nid}`,
          kind: "swarm_worker_node",
          label: `${count} agents`,
          count,
        });
      }
    }

    // 4b. 物理节点间的真实网格拓扑边（仅限两端节点都在可见集内）
    const seenTopoPair = new Set<string>();
    for (const te of state.topologyEdges) {
      if (!visibleNodeIdSet.has(te.fromNodeId) || !visibleNodeIdSet.has(te.toNodeId)) continue;
      if (te.fromNodeId === te.toNodeId) continue;
      const pk = te.fromNodeId < te.toNodeId
        ? `${te.fromNodeId}|${te.toNodeId}`
        : `${te.toNodeId}|${te.fromNodeId}`;
      if (seenTopoPair.has(pk)) continue;
      seenTopoPair.add(pk);
      pushEdge({
        id: `node_topology:${pk}`,
        source: `node:${te.fromNodeId}`,
        target: `node:${te.toNodeId}`,
        kind: "node_topology",
        label: te.direct ? `${te.latencyMs}ms` : `relay ${te.latencyMs}ms`,
        direct: te.direct,
        latencyMs: te.latencyMs,
      });
    }
  }

  // 4c. Room ↔ Swarm 跨群协作边
  if (showRooms) {
    for (const { room, connected } of visibleRooms) {
      const roomNodeId = `room:${room.roomScopeRef}`;
      const isCross = connected.length >= 2;
      for (const sid of connected) {
        pushEdge({
          id: `room_link:${room.roomScopeRef}->${sid}`,
          source: roomNodeId,
          target: `swarm:${sid}`,
          kind: "room_link",
          label: isCross ? "跨群协作" : "会议室",
          crossSwarm: isCross,
        });
      }
    }
  }

  // 4d. Federation Peer & Delegation 虚线委托边
  if (showFederation) {
    for (const peer of visiblePeers) {
      const peerId = `peer:${peer.peerAuthorityId || peer.peerOwnerId}`;
      let linkedAny = false;

      // 按真实 Delegation 规则连接 Peer → 项目下 Swarm / 目标节点
      for (const del of visibleDelegations) {
        const matchesPeer =
          del.ownerId === peer.peerOwnerId ||
          del.billingPayer === peer.peerOwnerId ||
          visiblePeers.length === 1;
        if (!matchesPeer) continue;

        for (const projId of del.projects) {
          for (const sw of visibleSwarms) {
            if (sw.projectId === projId) {
              pushEdge({
                id: `federation:${peerId}->swarm:${sw.swarmId}:${del.delegationId}`,
                source: peerId,
                target: `swarm:${sw.swarmId}`,
                kind: "federation",
                label: `委托 · ${del.actions.length || 1} 项`,
                count: del.actions.length,
              });
              linkedAny = true;
            }
          }
        }
        if (showNodes) {
          for (const nid of del.targetNodes) {
            if (visibleNodeIdSet.has(nid)) {
              pushEdge({
                id: `federation:${peerId}->node:${nid}:${del.delegationId}`,
                source: peerId,
                target: `node:${nid}`,
                kind: "federation",
                label: `委托节点`,
              });
              linkedAny = true;
            }
          }
        }
      }

      // 若 Peer 存在但无显式 Delegation 命中，按 authorityId 关联或展示联邦对等连接
      if (!linkedAny) {
        const byAuth = visibleSwarms.filter(
          (sw) => peer.peerAuthorityId && sw.authorityId === peer.peerAuthorityId,
        );
        const targets = byAuth.length > 0 ? byAuth : visibleSwarms.slice(0, 1);
        for (const sw of targets) {
          pushEdge({
            id: `federation:${peerId}->swarm:${sw.swarmId}`,
            source: peerId,
            target: `swarm:${sw.swarmId}`,
            kind: "federation",
            label: `联邦对等 · e#${peer.authEpoch.toString()}`,
          });
        }
      }
    }

    // 无 Peer 但有本机多节点 Delegation 时，直接按 originNodes -> targetNodes 绘制委托边
    if (visiblePeers.length === 0 && showNodes) {
      for (const del of visibleDelegations) {
        for (const origin of del.originNodes) {
          for (const target of del.targetNodes) {
            if (origin !== target && visibleNodeIdSet.has(origin) && visibleNodeIdSet.has(target)) {
              pushEdge({
                id: `federation:del:${del.delegationId}:${origin}->${target}`,
                source: `node:${origin}`,
                target: `node:${target}`,
                kind: "federation",
                label: `委托 · ${del.actions.length || 1} 项`,
                count: del.actions.length,
              });
            }
          }
        }
      }
    }
  }

  // 为每条边计算锚点扇出偏移（防止同一卡片多条出/入边重叠在一起）
  const outByNode = new Map<string, number[]>();
  const inByNode = new Map<string, number[]>();
  pendingEdges.forEach((e, idx) => {
    const outList = outByNode.get(e.source) ?? [];
    outList.push(idx);
    outByNode.set(e.source, outList);
    const inList = inByNode.get(e.target) ?? [];
    inList.push(idx);
    inByNode.set(e.target, inList);
  });

  const portOffset = (list: readonly number[], idx: number, cardW: number): number => {
    if (list.length <= 1) return 0;
    const pos = list.indexOf(idx);
    const usable = Math.min(cardW - 44, (list.length - 1) * 28);
    return -usable / 2 + (usable * pos) / (list.length - 1);
  };

  const edges: InterSwarmEdge[] = pendingEdges.map((e, idx) => {
    const src = nodeById.get(e.source)!;
    const dst = nodeById.get(e.target)!;
    const srcOff = portOffset(outByNode.get(e.source) ?? [idx], idx, src.width);
    const dstOff = portOffset(inByNode.get(e.target) ?? [idx], idx, dst.width);
    const shift = e.kind === "node_topology" ? -16 : 0;
    const geom = buildBezierEdgePath(src, dst, shift, srcOff, dstOff);
    return {
      ...e,
      path: geom.path,
      labelX: geom.labelX,
      labelY: geom.labelY,
    };
  });

  const viewBox = expandViewBoxForEdges(
    { x: 0, y: 0, width: canvasW, height: canvasH },
    edges,
  );
  const crossSwarmRoomCount = visibleRooms.filter((r) => r.connected.length >= 2).length;

  return {
    kind: "inter-swarm",
    layoutMode: "constellation",
    nodes: graphNodes,
    edges,
    clusters,
    viewBox,
    stats: {
      projectCount: orderedProjects.length,
      swarmCount: visibleSwarms.length,
      stoppedSwarmCount: stoppedTotal,
      hiddenStoppedSwarmCount: showStopped ? 0 : stoppedTotal,
      nodeCount: visibleNodes.length,
      roomCount: visibleRooms.length,
      crossSwarmRoomCount,
      peerCount: visiblePeers.length,
      delegationCount: visibleDelegations.length,
    },
  };
}
