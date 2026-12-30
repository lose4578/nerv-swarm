// NERV vNext 两层确定性图谱布局引擎（100% 纯函数、零 DOM 依赖）：
// 1. buildSwarmAgentGraph：蜂群内协作图谱（支持 hierarchy 父子层级与 by_node 按算力节点分组，适配 AgentView + Debate/Room）
// 2. buildClusterTopologyGraph：全局算力池与蜂群拓扑图（Node ↔ Harness ↔ Swarm ↔ Room 确定性三带布局）

import type {
  AgentInfo,
  AgentRole,
  AgentState,
  AgentView,
  Debate,
  DebateStatus,
  ForkMode,
  HarnessCapability,
  HealthBadge,
  Message,
  PoolNode,
  Room,
  RoomMode,
  RoomStatus,
  SwarmDetailResponse,
  SwarmSummary,
  WorkspaceMode,
  WorktreeDiff,
} from "@nerv/api-client";
import { parseDmChannel } from "./dm";
import { formatId, timestampToMs } from "./format";
import { deriveProjectNameFromWorkDir, resolveSwarmDisplayName, resolveSwarmSubtitle } from "./naming";
import {
  describeAgentState,
  describeDebateStatus,
  describeHealthBadge,
  describeRoomMode,
  describeRoomStatus,
  describeSwarmSummary,
  type SemanticBadge,
  type SemanticTone,
} from "./semantics";
import type { ConsoleState } from "./store";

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

// ---------- 第一层：蜂群内协作图谱 ----------

export type SwarmAgentLayoutMode = "hierarchy" | "by_node";
export type SwarmAgentNodeType = "human" | "agent" | "debate" | "room";
export type SwarmAgentEdgeKind = "mention" | "dm" | "structure" | "collab";

export interface SwarmAgentGraphOptions {
  readonly layoutMode?: SwarmAgentLayoutMode;
  readonly includeKilled?: boolean;
  readonly includeCollabNodes?: boolean;
  readonly nodes?: readonly PoolNode[];
  readonly nowMs?: number;
  readonly recentWindowMs?: number;
}

export interface SwarmAgentNode {
  readonly id: string;
  readonly nodeType: SwarmAgentNodeType;
  readonly entityId: string;
  readonly displayName: string;
  readonly role: AgentRole | "human" | "debate" | "room";
  readonly state?: AgentState;
  readonly statusBadge: SemanticBadge;
  readonly isLive: boolean;
  readonly parentName: string;
  readonly depth: number;
  readonly nodeId: string;
  readonly harness: string;
  readonly model: string;
  readonly effort: string;
  readonly workspace?: WorkspaceMode;
  readonly workDir: string;
  readonly worktreeBranch: string;
  readonly forkFrom: string;
  readonly forkMode?: ForkMode;
  readonly healthBadge?: HealthBadge;
  readonly healthBadgeView?: SemanticBadge;
  readonly ageTurns?: number;
  readonly errorStreak?: number;
  readonly fillRatio?: number;
  readonly compactCount?: number;
  readonly worktreeDiff?: WorktreeDiff;
  readonly worktreeDiffError?: string;
  // Debate / Room 专属附加元数据
  readonly debateStatus?: DebateStatus;
  readonly roomMode?: RoomMode;
  readonly roomStatus?: RoomStatus;
  readonly participantCount?: number;
  readonly messageCount?: number;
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
  readonly lastSeq: number;
  readonly lastTimestampMs?: number;
  readonly lastSnippet: string;
  readonly recentActive: boolean;
  readonly path: string;
  readonly labelX: number;
  readonly labelY: number;
}

export interface SwarmAgentGraphStats {
  readonly totalAgents: number;
  readonly activeAgents: number;
  readonly workingAgents: number;
  readonly waitingAgents: number;
  readonly stoppedAgents: number;
  readonly killedAgents: number;
  readonly hiddenKilledAgents: number;
  readonly staleAgents: number;
  readonly debateCount: number;
  readonly roomCount: number;
  readonly messageEdgeCount: number;
  readonly dmEdgeCount: number;
  readonly totalInteractions: number;
}

export interface SwarmAgentGraph {
  readonly kind: "swarm-agents";
  readonly swarmId: string;
  readonly swarmName: string;
  readonly layoutMode: SwarmAgentLayoutMode;
  readonly includeKilled: boolean;
  readonly nodes: readonly SwarmAgentNode[];
  readonly edges: readonly SwarmAgentEdge[];
  readonly clusters: readonly GraphCluster[];
  readonly viewBox: GraphViewBox;
  readonly stats: SwarmAgentGraphStats;
}

// ---------- 第二层：Node ↔ Harness ↔ Swarm 全局算力拓扑图 ----------

export interface ClusterTopologyInput {
  readonly nodes: readonly PoolNode[];
  readonly swarms: readonly SwarmSummary[];
  readonly agents?: readonly AgentInfo[];
  readonly rooms?: readonly Room[];
}

export interface ClusterTopologyGraphOptions {
  readonly showUnavailableHarnesses?: boolean;
  readonly showStoppedSwarms?: boolean;
  readonly showRooms?: boolean;
}

export interface SwarmMicroDot {
  readonly agentId: string;
  readonly name: string;
  readonly role: AgentRole;
  readonly state: AgentState;
  readonly harness: string;
  readonly nodeId: string;
  readonly healthBadge?: HealthBadge;
}

export type ClusterTopologyNodeType = "node" | "harness" | "swarm" | "room";
export type ClusterTopologyEdgeKind = "harness_swarm" | "node_swarm" | "room_swarm";

export interface ClusterTopologyNode {
  readonly id: string;
  readonly entityId: string;
  readonly nodeType: ClusterTopologyNodeType;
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
  // Node 字段
  readonly nodeId?: string;
  readonly online?: boolean;
  readonly local?: boolean;
  readonly os?: string;
  readonly arch?: string;
  readonly activeAgents?: number;
  readonly maxAgents?: number;
  // Harness 字段
  readonly harnessName?: string;
  readonly available?: boolean;
  readonly unavailableReason?: string;
  readonly version?: string;
  readonly nativeFork?: boolean;
  readonly nativeSteer?: boolean;
  readonly modelCount?: number;
  readonly hostedAgentCount?: number;
  // Swarm 字段
  readonly swarmId?: string;
  readonly projectId?: string;
  readonly projectName?: string;
  readonly workingAgents?: number;
  readonly waitingAgents?: number;
  readonly totalAgents?: number;
  readonly pendingEscalations?: number;
  readonly debateCount?: number;
  readonly agentDots?: readonly SwarmMicroDot[];
  // Room 字段
  readonly roomMode?: RoomMode;
  readonly roomStatus?: RoomStatus;
  readonly roomMessageCount?: number;
}

export interface ClusterTopologyEdge {
  readonly id: string;
  readonly source: string;
  readonly target: string;
  readonly kind: ClusterTopologyEdgeKind;
  readonly label: string;
  readonly count: number;
  readonly path: string;
  readonly labelX: number;
  readonly labelY: number;
}

export interface ClusterTopologyGraphStats {
  readonly nodeCount: number;
  readonly onlineNodeCount: number;
  readonly harnessCount: number;
  readonly availableHarnessCount: number;
  readonly projectCount: number;
  readonly swarmCount: number;
  readonly activeSwarmCount: number;
  readonly hiddenStoppedSwarmCount: number;
  readonly roomCount: number;
  readonly edgeCount: number;
}

export interface ClusterTopologyGraph {
  readonly kind: "cluster-topology";
  readonly layoutMode: "layered-pool";
  readonly nodes: readonly ClusterTopologyNode[];
  readonly edges: readonly ClusterTopologyEdge[];
  readonly clusters: readonly GraphCluster[];
  readonly viewBox: GraphViewBox;
  readonly stats: ClusterTopologyGraphStats;
}

// ---------- 几何与通用确定性辅助 ----------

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
  worker: 1,
  verifier: 2,
  arbiter: 3,
};

function roundCoord(n: number): number {
  return Math.round(n * 10) / 10;
}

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
    return {
      path: `M ${x1} ${y1} C ${cx1} ${midY}, ${cx2} ${midY}, ${x2} ${y2}`,
      labelX: roundCoord((x1 + 3 * cx1 + 3 * cx2 + x2) / 8),
      labelY: roundCoord((y1 + 6 * midY + y2) / 8),
    };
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
    return {
      path: `M ${x1} ${y1} C ${cx1} ${midY}, ${cx2} ${midY}, ${x2} ${y2}`,
      labelX: roundCoord((x1 + 3 * cx1 + 3 * cx2 + x2) / 8),
      labelY: roundCoord((y1 + 6 * midY + y2) / 8),
    };
  }

  // 同行横向交互：向上或向下拱起弧线，避免穿越中间卡片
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
  return {
    path: `M ${x1} ${y1} Q ${ctrlX} ${ctrlY}, ${x2} ${y2}`,
    labelX: roundCoord((x1 + 2 * ctrlX + x2) / 4),
    labelY: roundCoord((y1 + 2 * ctrlY + y2) / 4),
  };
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
    if (e.labelX - 52 < minX) minX = e.labelX - 52;
    if (e.labelX + 52 > maxX) maxX = e.labelX + 52;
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

function sortAgentsDeterministically<T extends AgentInfo>(agents: readonly T[]): T[] {
  return agents.slice().sort((a, b) => {
    if (a.depth !== b.depth) return a.depth - b.depth;
    const ra = ROLE_ORDER[a.role] ?? 50;
    const rb = ROLE_ORDER[b.role] ?? 50;
    if (ra !== rb) return ra - rb;
    const deadA = a.state === "killed" ? 1 : 0;
    const deadB = b.state === "killed" ? 1 : 0;
    if (deadA !== deadB) return deadA - deadB;
    const pa = (a.parent_name ?? "").toLowerCase();
    const pb = (b.parent_name ?? "").toLowerCase();
    if (pa !== pb) return pa.localeCompare(pb);
    const na = a.name.toLowerCase();
    const nb = b.name.toLowerCase();
    if (na !== nb) return na.localeCompare(nb);
    return a.id.localeCompare(b.id);
  });
}

function matchesGroupPrefix(memberName: string, mention: string): boolean {
  const member = memberName.toLowerCase();
  const prefix = `${mention.toLowerCase()}-`;
  if (!member.startsWith(prefix)) return false;
  const suffix = member.slice(prefix.length);
  return /^\d+$/.test(suffix);
}

function extractMessageSnippet(msg: Message): string {
  const raw = (msg.summary || msg.text).replace(/\s+/g, " ").trim();
  if (!raw) return "(空消息)";
  return raw.length > 72 ? `${raw.slice(0, 72)}…` : raw;
}

// ---------- 第一层实现：buildSwarmAgentGraph ----------

/** 构造蜂群内 Agent 协作图谱（支持 hierarchy 父子层级与 by_node 算力节点分组）。 */
export function buildSwarmAgentGraph(
  detail: SwarmDetailResponse,
  messages: readonly Message[],
  opts: SwarmAgentGraphOptions = {},
): SwarmAgentGraph {
  const layoutMode: SwarmAgentLayoutMode = opts.layoutMode ?? "hierarchy";
  const includeKilled = opts.includeKilled ?? true;
  const includeCollabNodes = opts.includeCollabNodes ?? true;
  const nowMs = opts.nowMs ?? Date.now();
  const recentWindowMs = opts.recentWindowMs ?? DEFAULT_RECENT_WINDOW_MS;

  const allAgents = sortAgentsDeterministically(detail.agents);
  const visibleAgents = includeKilled
    ? allAgents
    : allAgents.filter((a) => a.state !== "killed");

  const workingAgents = allAgents.filter((a) => a.state === "working");
  const waitingAgents = allAgents.filter((a) => a.state === "waiting");
  const stoppedAgents = allAgents.filter((a) => a.state === "stopped");
  const killedAgents = allAgents.filter((a) => a.state === "killed");
  const staleAgents = allAgents.filter((a) => a.footprint?.badge === "STALE");

  const visibleDebates: Debate[] = includeCollabNodes
    ? detail.debates.slice().sort((a, b) => a.created_at.localeCompare(b.created_at) || a.id.localeCompare(b.id))
    : [];
  const debateRoomIds = new Set(
    detail.rooms.filter((r) => Boolean(r.debate_id)).map((r) => r.debate_id!),
  );
  const visibleRooms: Room[] = includeCollabNodes
    ? detail.rooms.slice().sort((a, b) => a.created_at.localeCompare(b.created_at) || a.id.localeCompare(b.id))
    : [];
  // 避免已绑定 blind Room 的 Debate 重复画两张卡片；未绑定会议室的独立辩论保留独立节点
  const standaloneDebates = visibleDebates.filter((d) => !debateRoomIds.has(d.id));

  const HUMAN_W = 216;
  const HUMAN_H = 66;
  const AGENT_W = 228;
  const AGENT_H = 92;
  const COLLAB_W = 216;
  const COLLAB_H = 72;
  const PAD = 44;
  const GAP_X = 40;
  const GAP_Y = 86;
  const ROW_GAP_Y = 38;

  const agentByName = new Map<string, AgentView>();
  for (const ag of allAgents) {
    agentByName.set(ag.name.toLowerCase(), ag);
  }

  // 计算真实父子深度（优先信任 agent.depth，若缺失但有 parent_name 则递归推导并防环）
  const computeEffectiveDepth = (ag: AgentView): number => {
    if (ag.depth > 0) return ag.depth;
    if (!ag.parent_name) return 0;
    const visited = new Set<string>([ag.name.toLowerCase()]);
    let depth = 0;
    let cursor = ag.parent_name.toLowerCase();
    while (cursor && !visited.has(cursor)) {
      visited.add(cursor);
      depth += 1;
      const parent = agentByName.get(cursor);
      cursor = parent?.parent_name?.toLowerCase() ?? "";
    }
    return depth;
  };

  const nodeBoxes = new Map<string, Box & { tier: number; clusterId?: string }>();
  const clusters: GraphCluster[] = [];
  let canvasW = 740;
  let canvasH = 360;

  interface CollabPlacement {
    readonly id: string;
    readonly kind: "debate" | "room";
    readonly debate?: Debate;
    readonly room?: Room;
  }

  const collabItems: CollabPlacement[] = [
    ...standaloneDebates.map((d) => ({ id: `debate:${d.id}`, kind: "debate" as const, debate: d })),
    ...visibleRooms.map((r) => ({ id: `room:${r.id}`, kind: "room" as const, room: r })),
  ];

  if (layoutMode === "hierarchy") {
    const MAX_PER_ROW = 5;
    const tiers = new Map<number, AgentView[]>();
    for (const ag of visibleAgents) {
      const tier = computeEffectiveDepth(ag) + 1;
      const list = tiers.get(tier) ?? [];
      list.push(ag);
      tiers.set(tier, list);
    }

    const orderedTierNumbers = Array.from(tiers.keys()).sort((a, b) => a - b);
    const rows: Array<{ ids: string[]; cardW: number; cardH: number; tier: number }> = [
      { ids: ["human"], cardW: HUMAN_W, cardH: HUMAN_H, tier: 0 },
    ];

    for (const tierNum of orderedTierNumbers) {
      const list = tiers.get(tierNum)!;
      for (let i = 0; i < list.length; i += MAX_PER_ROW) {
        rows.push({
          ids: list.slice(i, i + MAX_PER_ROW).map((a) => a.id),
          cardW: AGENT_W,
          cardH: AGENT_H,
          tier: tierNum,
        });
      }
    }

    const collabTier = (orderedTierNumbers[orderedTierNumbers.length - 1] ?? 1) + 1;
    for (let i = 0; i < collabItems.length; i += MAX_PER_ROW) {
      rows.push({
        ids: collabItems.slice(i, i + MAX_PER_ROW).map((c) => c.id),
        cardW: COLLAB_W,
        cardH: COLLAB_H,
        tier: collabTier,
      });
    }

    let maxRowWidth = HUMAN_W;
    for (const row of rows) {
      const rw = row.ids.length * row.cardW + Math.max(0, row.ids.length - 1) * GAP_X;
      if (rw > maxRowWidth) maxRowWidth = rw;
    }
    canvasW = Math.max(740, maxRowWidth + PAD * 2);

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
    // by_node：按物理 node_id 分组容器框，直观呈现跨机算力池协作
    const grouped = new Map<string, AgentView[]>();
    for (const ag of visibleAgents) {
      const key = ag.node_id?.trim() || "__local__";
      const list = grouped.get(key) ?? [];
      list.push(ag);
      grouped.set(key, list);
    }

    const poolNodeMap = new Map((opts.nodes ?? []).map((n) => [n.node_id, n]));
    const groupKeys = Array.from(grouped.keys()).sort((a, b) => {
      if (a === "__local__") return 1;
      if (b === "__local__") return -1;
      const la = poolNodeMap.get(a)?.local ? 0 : 1;
      const lb = poolNodeMap.get(b)?.local ? 0 : 1;
      if (la !== lb) return la - lb;
      return a.localeCompare(b);
    });

    const CLUSTER_PAD = 18;
    const CLUSTER_HEADER_H = 42;
    const INNER_GAP_X = 20;
    const INNER_GAP_Y = 20;
    const CLUSTER_GAP_X = 34;
    const CLUSTER_GAP_Y = 34;
    const MAX_ROW_W = 1160;

    interface ClusterPlan {
      key: string;
      agents: AgentView[];
      cols: number;
      width: number;
      height: number;
    }

    const plans: ClusterPlan[] = groupKeys.map((key) => {
      const list = grouped.get(key)!;
      const cols = Math.min(2, Math.max(1, list.length));
      const rowsCount = Math.ceil(list.length / cols);
      return {
        key,
        agents: list,
        cols,
        width: CLUSTER_PAD * 2 + cols * AGENT_W + (cols - 1) * INNER_GAP_X,
        height:
          CLUSTER_HEADER_H +
          CLUSTER_PAD +
          rowsCount * AGENT_H +
          (rowsCount - 1) * INNER_GAP_Y +
          CLUSTER_PAD,
      };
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

    const MAX_COLLAB_PER_ROW = 5;
    const collabRows: CollabPlacement[][] = [];
    for (let i = 0; i < collabItems.length; i += MAX_COLLAB_PER_ROW) {
      collabRows.push(collabItems.slice(i, i + MAX_COLLAB_PER_ROW));
    }

    let maxRowW = HUMAN_W;
    for (const row of clusterRows) {
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      if (rw > maxRowW) maxRowW = rw;
    }
    for (const row of collabRows) {
      const rw = row.length * COLLAB_W + Math.max(0, row.length - 1) * GAP_X;
      if (rw > maxRowW) maxRowW = rw;
    }
    canvasW = Math.max(740, maxRowW + PAD * 2);

    const humanX = roundCoord((canvasW - HUMAN_W) / 2);
    const humanY = PAD;
    nodeBoxes.set("human", {
      x: humanX,
      y: humanY,
      width: HUMAN_W,
      height: HUMAN_H,
      cx: roundCoord(humanX + HUMAN_W / 2),
      cy: roundCoord(humanY + HUMAN_H / 2),
      tier: 0,
    });

    let cursorY = humanY + HUMAN_H + GAP_Y - 12;
    for (const row of clusterRows) {
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cursorX = (canvasW - rw) / 2;
      let rowMaxH = 0;

      for (const plan of row) {
        const cx = roundCoord(cursorX);
        const cy = roundCoord(cursorY);
        const poolNode = poolNodeMap.get(plan.key);
        const subtitleParts = [
          poolNode ? (poolNode.online ? "在线" : "离线") : undefined,
          poolNode?.os && poolNode?.arch ? `${poolNode.os}/${poolNode.arch}` : undefined,
          `${plan.agents.length} 成员`,
        ].filter(Boolean);

        clusters.push({
          id: `node:${plan.key}`,
          kind: "node",
          entityId: plan.key === "__local__" ? "" : plan.key,
          label:
            plan.key === "__local__"
              ? "本机默认节点"
              : poolNode?.name?.trim() || plan.key,
          subtitle: subtitleParts.join(" · "),
          tone: poolNode ? (poolNode.online ? "ok" : "danger") : "neutral",
          x: cx,
          y: cy,
          width: plan.width,
          height: plan.height,
          memberIds: plan.agents.map((a) => a.id),
        });

        plan.agents.forEach((ag, idx) => {
          const col = idx % plan.cols;
          const r = Math.floor(idx / plan.cols);
          const ax = roundCoord(cx + CLUSTER_PAD + col * (AGENT_W + INNER_GAP_X));
          const ay = roundCoord(cy + CLUSTER_HEADER_H + CLUSTER_PAD + r * (AGENT_H + INNER_GAP_Y));
          nodeBoxes.set(ag.id, {
            x: ax,
            y: ay,
            width: AGENT_W,
            height: AGENT_H,
            cx: roundCoord(ax + AGENT_W / 2),
            cy: roundCoord(ay + AGENT_H / 2),
            tier: computeEffectiveDepth(ag) + 1,
            clusterId: `node:${plan.key}`,
          });
        });

        cursorX += plan.width + CLUSTER_GAP_X;
        if (plan.height > rowMaxH) rowMaxH = plan.height;
      }
      cursorY += rowMaxH + CLUSTER_GAP_Y;
    }

    if (collabRows.length > 0) {
      cursorY += 24;
      for (const row of collabRows) {
        const rw = row.length * COLLAB_W + Math.max(0, row.length - 1) * GAP_X;
        let cx = (canvasW - rw) / 2;
        for (const item of row) {
          const x = roundCoord(cx);
          const y = roundCoord(cursorY);
          nodeBoxes.set(item.id, {
            x,
            y,
            width: COLLAB_W,
            height: COLLAB_H,
            cx: roundCoord(x + COLLAB_W / 2),
            cy: roundCoord(y + COLLAB_H / 2),
            tier: 99,
          });
          cx += COLLAB_W + GAP_X;
        }
        cursorY += COLLAB_H + ROW_GAP_Y;
      }
    }

    canvasH = Math.max(380, cursorY + PAD);
  }

  // 构建图谱节点列表
  const humanBox = nodeBoxes.get("human")!;
  const nodes: SwarmAgentNode[] = [
    {
      id: "human",
      nodeType: "human",
      entityId: detail.swarm.owner_id || "human",
      displayName: detail.swarm.owner_id || "人类主控",
      role: "human",
      statusBadge: { code: "HUMAN", label: "人类主控", tone: "signal" },
      isLive: false,
      parentName: "",
      depth: -1,
      nodeId: "",
      harness: "",
      model: "",
      effort: "",
      workDir: detail.swarm.work_dir,
      worktreeBranch: "",
      forkFrom: "",
      ...humanBox,
    },
  ];

  for (const ag of visibleAgents) {
    const box = nodeBoxes.get(ag.id)!;
    const statusBadge = describeAgentState(ag.state);
    const healthBadge = ag.footprint?.badge;
    nodes.push({
      id: ag.id,
      nodeType: "agent",
      entityId: ag.id,
      displayName: ag.name || formatId(ag.id),
      role: ag.role,
      state: ag.state,
      statusBadge,
      isLive: ag.state === "working",
      parentName: ag.parent_name ?? "",
      depth: computeEffectiveDepth(ag),
      nodeId: ag.node_id ?? "",
      harness: ag.harness,
      model: ag.model ?? "",
      effort: ag.effort ?? "",
      workspace: ag.workspace,
      workDir: ag.work_dir,
      worktreeBranch: ag.worktree_branch ?? "",
      forkFrom: ag.fork_from ?? "",
      forkMode: ag.fork_mode,
      healthBadge,
      healthBadgeView: healthBadge ? describeHealthBadge(healthBadge) : undefined,
      ageTurns: ag.footprint?.age_turns,
      errorStreak: ag.footprint?.error_streak,
      fillRatio: ag.footprint?.fill_ratio,
      compactCount: ag.footprint?.compact_count,
      worktreeDiff: ag.worktree_diff,
      worktreeDiffError: ag.worktree_diff_error,
      ...box,
    });
  }

  for (const item of collabItems) {
    const box = nodeBoxes.get(item.id)!;
    if (item.kind === "debate" && item.debate) {
      const deb = item.debate;
      nodes.push({
        id: item.id,
        nodeType: "debate",
        entityId: deb.id,
        displayName: deb.topic,
        role: "debate",
        statusBadge: describeDebateStatus(deb.status),
        isLive: deb.status === "running",
        parentName: "",
        depth: 0,
        nodeId: "",
        harness: "",
        model: "",
        effort: "",
        workDir: "",
        worktreeBranch: "",
        forkFrom: "",
        debateStatus: deb.status,
        participantCount: deb.participants.length,
        ...box,
      });
    } else if (item.kind === "room" && item.room) {
      const room = item.room;
      const modeSem = describeRoomMode(room.mode);
      const statusSem = describeRoomStatus(room.status);
      nodes.push({
        id: item.id,
        nodeType: "room",
        entityId: room.id,
        displayName: room.topic,
        role: "room",
        statusBadge: {
          code: `${modeSem.code} · ${statusSem.code}`,
          label: `${modeSem.label} · ${statusSem.label}`,
          tone: room.status === "open" ? modeSem.tone : "idle",
        },
        isLive: room.status === "open",
        parentName: "",
        depth: 0,
        nodeId: "",
        harness: "",
        model: "",
        effort: "",
        workDir: "",
        worktreeBranch: "",
        forkFrom: "",
        roomMode: room.mode,
        roomStatus: room.status,
        messageCount: room.message_count,
        ...box,
      });
    }
  }

  const visibleNodeIdSet = new Set(nodes.map((n) => n.id));
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const visibleAgentByName = new Map(
    visibleAgents.map((a) => [a.name.toLowerCase(), a]),
  );

  const primaryCoordinator =
    visibleAgents.find((a) => a.role === "coordinator" && a.state !== "killed") ??
    visibleAgents.find((a) => a.role === "coordinator") ??
    visibleAgents[0];

  const resolveParticipant = (raw: string): string | null => {
    const token = raw.trim().replace(/^@/, "");
    if (!token) return null;
    const byId = visibleAgents.find((a) => a.id === token);
    if (byId) return byId.id;
    const lower = token.toLowerCase();
    const byName = visibleAgentByName.get(lower);
    if (byName) return byName.id;
    if (
      lower === "human" ||
      lower === "owner" ||
      lower === "user" ||
      lower === (detail.swarm.owner_id || "").toLowerCase()
    ) {
      return "human";
    }
    return null;
  };

  interface EdgeAcc {
    source: string;
    target: string;
    kind: "mention" | "dm";
    count: number;
    forwardCount: number;
    reverseCount: number;
    channels: Set<string>;
    lastSeq: number;
    lastTimestampMs?: number;
    lastSnippet: string;
  }

  const edgeAccMap = new Map<string, EdgeAcc>();

  const recordEdge = (
    fromId: string,
    toId: string,
    kind: "mention" | "dm",
    channelLabel: string,
    msg: Message,
  ) => {
    if (fromId === toId) return;
    if (!visibleNodeIdSet.has(fromId) || !visibleNodeIdSet.has(toId)) return;

    const fromTier = nodeById.get(fromId)?.tier ?? 9;
    const toTier = nodeById.get(toId)?.tier ?? 9;
    const swap = fromTier > toTier || (fromTier === toTier && fromId.localeCompare(toId) > 0);
    const canonSrc = swap ? toId : fromId;
    const canonDst = swap ? fromId : toId;
    const key = `${canonSrc}<->${canonDst}|${kind}`;

    const tsMs = timestampToMs(msg.created_at);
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
        lastSeq: msg.seq,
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

    if (msg.seq >= existing.lastSeq) {
      existing.lastSeq = msg.seq;
      if (tsMs !== undefined) existing.lastTimestampMs = tsMs;
      existing.lastSnippet = snippet;
    }
  };

  for (const msg of messages) {
    const senderId = resolveParticipant(msg.sender_name) ?? resolveParticipant(msg.actor_id);
    if (!senderId) continue;

    // 1. DM 通道（兼容规范双段 dm:<a>:<b> 与历史单段 dm:<peer>）
    const dmParsed = msg.channel ? parseDmChannel(msg.channel) : null;
    if (dmParsed) {
      const dmPeer = dmParsed.canonical
        ? (msg.sender_name.trim().toLowerCase() === dmParsed.a ? dmParsed.b! : dmParsed.a)
        : dmParsed.a;
      const dmChannelLabel = dmParsed.canonical
        ? `dm:${dmParsed.a}:${dmParsed.b}`
        : `dm:${dmParsed.a}`;
      const targetId = resolveParticipant(dmPeer);
      if (targetId && targetId !== senderId) {
        recordEdge(senderId, targetId, "dm", dmChannelLabel, msg);
      }
      continue;
    }

    const chanLabel = msg.channel ? (msg.channel.startsWith("#") ? msg.channel : `#${msg.channel}`) : "#main";

    // 2. 显式 @mentions（含 @all 与 @prefix 组前缀匹配）
    const targets = new Set<string>();
    let broadcastAll = false;
    for (const raw of msg.mentions ?? []) {
      const clean = raw.trim().replace(/^@/, "");
      if (!clean) continue;
      if (clean.toLowerCase() === "all") {
        broadcastAll = true;
        continue;
      }
      const exact = resolveParticipant(clean);
      if (exact && exact !== senderId) {
        targets.add(exact);
        continue;
      }
      for (const ag of visibleAgents) {
        if (ag.id !== senderId && matchesGroupPrefix(ag.name, clean)) {
          targets.add(ag.id);
        }
      }
    }
    if (targets.size === 0 && broadcastAll) {
      for (const ag of visibleAgents) {
        if (ag.state !== "killed" && ag.id !== senderId) {
          targets.add(ag.id);
        }
      }
    }

    if (targets.size > 0) {
      for (const tid of targets) {
        recordEdge(senderId, tid, "mention", chanLabel, msg);
      }
      continue;
    }

    // 3. 主频道隐式路由（human <-> coordinator）
    if ((!msg.channel || msg.channel === "main") && primaryCoordinator) {
      if (senderId === "human") {
        recordEdge("human", primaryCoordinator.id, "mention", chanLabel, msg);
      } else if (senderId === primaryCoordinator.id) {
        recordEdge(primaryCoordinator.id, "human", "mention", chanLabel, msg);
      }
    }
  }

  // 构建真实父子派生结构线（human -> 顶层成员，parent_name -> 子成员）
  const structuralPairs: Array<[string, string, "structure" | "collab"]> = [];
  for (const ag of visibleAgents) {
    const parent = ag.parent_name ? visibleAgentByName.get(ag.parent_name.toLowerCase()) : undefined;
    if (parent && parent.id !== ag.id) {
      structuralPairs.push([parent.id, ag.id, "structure"]);
    } else if (ag.role === "coordinator" || !ag.parent_name) {
      structuralPairs.push(["human", ag.id, "structure"]);
    } else if (primaryCoordinator && primaryCoordinator.id !== ag.id) {
      structuralPairs.push([primaryCoordinator.id, ag.id, "structure"]);
    }
  }

  // 为 Debate / Room 添加协作虚线连接
  for (const item of collabItems) {
    if (item.kind === "debate" && item.debate) {
      const linked = new Set<string>();
      for (const p of item.debate.participants) {
        const hit = visibleAgentByName.get(p.name.toLowerCase());
        if (hit) linked.add(hit.id);
      }
      if (linked.size === 0 && primaryCoordinator) linked.add(primaryCoordinator.id);
      for (const aid of linked) {
        structuralPairs.push([aid, item.id, "collab"]);
      }
    } else if (item.kind === "room" && item.room) {
      const creatorId = item.room.created_by ? resolveParticipant(item.room.created_by) : null;
      const anchor = creatorId ?? primaryCoordinator?.id ?? "human";
      if (visibleNodeIdSet.has(anchor)) {
        structuralPairs.push([anchor, item.id, "collab"]);
      }
    }
  }

  // 合并真实消息边与结构/协作边，并分配平行偏移防重叠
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
    lastSeq: number;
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

  const seenStructKeys = new Set<string>();
  for (const [src, dst, kind] of structuralPairs) {
    if (!visibleNodeIdSet.has(src) || !visibleNodeIdSet.has(dst)) continue;
    const pk = makePairKey(src, dst);
    if (kind === "structure" && mentionPairs.has(pk)) continue;
    const structKey = `${kind}:${src}->${dst}`;
    if (seenStructKeys.has(structKey)) continue;
    seenStructKeys.add(structKey);
    rawEdges.push({
      id: structKey,
      pairKey: pk,
      source: src,
      target: dst,
      kind,
      count: 0,
      forwardCount: 0,
      reverseCount: 0,
      bidirectional: false,
      channels: [],
      lastSeq: 0,
      lastSnippet: "",
      recentActive: false,
    });
  }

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

  const viewBox = expandViewBoxForEdges(
    { x: 0, y: 0, width: roundCoord(canvasW), height: roundCoord(canvasH) },
    edges,
  );

  const swarmName =
    detail.swarm.title?.trim() ||
    deriveProjectNameFromWorkDir(detail.swarm.work_dir) ||
    detail.swarm.id;

  return {
    kind: "swarm-agents",
    swarmId: detail.swarm.id,
    swarmName,
    layoutMode,
    includeKilled,
    nodes,
    edges,
    clusters,
    viewBox,
    stats: {
      totalAgents: allAgents.length,
      activeAgents: workingAgents.length + waitingAgents.length,
      workingAgents: workingAgents.length,
      waitingAgents: waitingAgents.length,
      stoppedAgents: stoppedAgents.length,
      killedAgents: killedAgents.length,
      hiddenKilledAgents: includeKilled ? 0 : killedAgents.length,
      staleAgents: staleAgents.length,
      debateCount: detail.debates.length,
      roomCount: detail.rooms.length,
      messageEdgeCount: edges.filter((e) => e.kind === "mention").length,
      dmEdgeCount: edges.filter((e) => e.kind === "dm").length,
      totalInteractions: edges.reduce((acc, e) => acc + e.count, 0),
    },
  };
}

// ---------- 第二层实现：buildClusterTopologyGraph ----------

/** 构造全局算力池与蜂群拓扑图（Node ↔ Harness ↔ Swarm ↔ Room 确定性布局）。 */
export function buildClusterTopologyGraph(
  input: ClusterTopologyInput,
  opts: ClusterTopologyGraphOptions = {},
): ClusterTopologyGraph {
  const showUnavailableHarnesses = opts.showUnavailableHarnesses ?? true;
  const showStoppedSwarms = opts.showStoppedSwarms ?? true;
  const showRooms = opts.showRooms ?? true;

  const agents = input.agents ?? [];
  const sortedNodes = input.nodes.slice().sort((a, b) => {
    if (a.local !== b.local) return a.local ? -1 : 1;
    return a.node_id.localeCompare(b.node_id);
  });

  // 补齐仅出现在 Agent 中但尚未登记到 PoolNode 列表的节点占位
  const knownNodeIds = new Set(sortedNodes.map((n) => n.node_id));
  const extraNodeIds = new Set<string>();
  for (const ag of agents) {
    const nid = ag.node_id?.trim();
    if (nid && !knownNodeIds.has(nid)) extraNodeIds.add(nid);
  }
  const effectiveNodes: PoolNode[] = [
    ...sortedNodes,
    ...Array.from(extraNodeIds)
      .sort()
      .map((node_id): PoolNode => ({
        node_id,
        local: false,
        online: true,
        active_agents: agents.filter((a) => a.node_id === node_id && a.state !== "killed").length,
      })),
  ];

  const stoppedSwarmsCount = input.swarms.filter((s) => s.status === "stopped").length;
  const visibleSwarms = (showStoppedSwarms
    ? input.swarms
    : input.swarms.filter((s) => s.status !== "stopped")
  )
    .slice()
    .sort((a, b) => {
      const sa = a.status === "active" ? 0 : 1;
      const sb = b.status === "active" ? 0 : 1;
      if (sa !== sb) return sa - sb;
      return a.id.localeCompare(b.id);
    });
  const visibleSwarmIdSet = new Set(visibleSwarms.map((s) => s.id));

  const visibleRooms = showRooms
    ? (input.rooms ?? [])
        .filter((r) => visibleSwarmIdSet.has(r.swarm_id) && (r.status === "open" || showStoppedSwarms))
        .slice()
        .sort((a, b) => a.id.localeCompare(b.id))
    : [];

  // 统计每个 (nodeId, harness) 承载的 Agent 数，以及每个 Swarm 的成员微缩点阵
  const harnessAgentCount = new Map<string, number>();
  const agentsBySwarm = new Map<string, AgentInfo[]>();
  for (const ag of agents) {
    const list = agentsBySwarm.get(ag.swarm_id) ?? [];
    list.push(ag);
    agentsBySwarm.set(ag.swarm_id, list);

    if (ag.state !== "killed") {
      const nid = ag.node_id?.trim() || effectiveNodes.find((n) => n.local)?.node_id || "";
      const hKey = `${nid}|${ag.harness.toLowerCase()}`;
      harnessAgentCount.set(hKey, (harnessAgentCount.get(hKey) ?? 0) + 1);
    }
  }

  // 布局常量
  const PAD = 44;
  const CLUSTER_PAD = 16;
  const CLUSTER_HEADER_H = 38;
  const HARNESS_W = 168;
  const HARNESS_H = 68;
  const NODE_CARD_W = 204;
  const NODE_CARD_H = 74;
  const SWARM_W = 236;
  const SWARM_H = 98;
  const ROOM_W = 204;
  const ROOM_H = 66;
  const INNER_GAP_X = 16;
  const INNER_GAP_Y = 16;
  const CLUSTER_GAP_X = 30;
  const CLUSTER_GAP_Y = 28;
  const BAND_GAP_Y = 92;
  const MAX_BAND_W = 1180;

  // 1. 规划顶带：每个 PoolNode 是一个容器框，内部陈列其 Harness 卡片（无 Harness 时放独立 Node 卡片）
  interface NodeClusterPlan {
    readonly node: PoolNode;
    readonly harnesses: readonly HarnessCapability[];
    readonly cols: number;
    readonly width: number;
    readonly height: number;
  }

  const nodePlans: NodeClusterPlan[] = effectiveNodes.map((node) => {
    const rawHarnesses = (node.harnesses ?? [])
      .filter((h) => showUnavailableHarnesses || h.available)
      .slice()
      .sort((a, b) => {
        if (a.available !== b.available) return a.available ? -1 : 1;
        return a.name.localeCompare(b.name);
      });
    if (rawHarnesses.length === 0) {
      return {
        node,
        harnesses: [],
        cols: 1,
        width: NODE_CARD_W,
        height: NODE_CARD_H,
      };
    }
    const cols = Math.min(3, Math.max(1, rawHarnesses.length));
    const rowsCount = Math.ceil(rawHarnesses.length / cols);
    return {
      node,
      harnesses: rawHarnesses,
      cols,
      width: CLUSTER_PAD * 2 + cols * HARNESS_W + (cols - 1) * INNER_GAP_X,
      height:
        CLUSTER_HEADER_H +
        CLUSTER_PAD +
        rowsCount * HARNESS_H +
        (rowsCount - 1) * INNER_GAP_Y +
        CLUSTER_PAD,
    };
  });

  const packRows = <T extends { readonly width: number }>(items: readonly T[], gapX: number): T[][] => {
    const rows: T[][] = [];
    let cur: T[] = [];
    let curW = 0;
    for (const item of items) {
      const nextW = cur.length === 0 ? item.width : curW + gapX + item.width;
      if (cur.length > 0 && nextW > MAX_BAND_W) {
        rows.push(cur);
        cur = [item];
        curW = item.width;
      } else {
        cur.push(item);
        curW = nextW;
      }
    }
    if (cur.length > 0) rows.push(cur);
    return rows;
  };

  const nodePlanRows = packRows(nodePlans, CLUSTER_GAP_X);

  // 2. 规划中带：按 project_id 分组 Swarm 容器框
  const swarmsByProject = new Map<string, { label: string; swarms: SwarmSummary[] }>();
  for (const sw of visibleSwarms) {
    const pid = sw.project_id || "__default__";
    const group = swarmsByProject.get(pid) ?? {
      label: deriveProjectNameFromWorkDir(sw.work_dir) || (pid === "__default__" ? "默认项目" : pid),
      swarms: [],
    };
    group.swarms.push(sw);
    swarmsByProject.set(pid, group);
  }

  interface ProjectPlan {
    readonly projectId: string;
    readonly label: string;
    readonly swarms: readonly SwarmSummary[];
    readonly cols: number;
    readonly width: number;
    readonly height: number;
  }

  const projectPlans: ProjectPlan[] = Array.from(swarmsByProject.entries())
    .sort(([ka, a], [kb, b]) => a.label.localeCompare(b.label) || ka.localeCompare(kb))
    .map(([projectId, g]) => {
      const cols = Math.min(3, Math.max(1, g.swarms.length));
      const rowsCount = Math.ceil(g.swarms.length / cols);
      return {
        projectId,
        label: g.label,
        swarms: g.swarms,
        cols,
        width: CLUSTER_PAD * 2 + cols * SWARM_W + (cols - 1) * INNER_GAP_X,
        height:
          CLUSTER_HEADER_H +
          CLUSTER_PAD +
          rowsCount * SWARM_H +
          (rowsCount - 1) * INNER_GAP_Y +
          CLUSTER_PAD,
      };
    });

  const projectPlanRows = packRows(projectPlans, CLUSTER_GAP_X);

  // 3. 规划底带：可见会议室卡片
  const roomPlanRows = packRows(
    visibleRooms.map((room) => ({ room, width: ROOM_W })),
    CLUSTER_GAP_X,
  );

  // 计算画布最大宽度
  let maxContentW = 700;
  for (const row of nodePlanRows) {
    const w = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  for (const row of projectPlanRows) {
    const w = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  for (const row of roomPlanRows) {
    const w = row.length * ROOM_W + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
    if (w > maxContentW) maxContentW = w;
  }
  const canvasW = roundCoord(Math.max(780, maxContentW + PAD * 2));

  const graphNodes: ClusterTopologyNode[] = [];
  const clusters: GraphCluster[] = [];
  const harnessNodeIdsByNode = new Map<string, Map<string, string>>();
  const standaloneNodeIdMap = new Map<string, string>();
  let cursorY = PAD;
  let placedBand = false;

  // 放置顶带：Node 容器 + Harness 节点
  if (nodePlanRows.length > 0) {
    for (let rIdx = 0; rIdx < nodePlanRows.length; rIdx++) {
      const row = nodePlanRows[rIdx];
      if (rIdx > 0) cursorY += CLUSTER_GAP_Y;
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cx = (canvasW - rw) / 2;
      let rowMaxH = 0;

      for (const plan of row) {
        const x = roundCoord(cx);
        const y = roundCoord(cursorY);
        const nd = plan.node;
        const nodeLabel = nd.name?.trim() || nd.node_id;
        const osArch = [nd.os, nd.arch].filter(Boolean).join("/");
        const quotaText = nd.max_agents ? `${nd.active_agents}/${nd.max_agents}` : `${nd.active_agents}`;

        if (plan.harnesses.length === 0) {
          const nid = `node:${nd.node_id}`;
          standaloneNodeIdMap.set(nd.node_id, nid);
          graphNodes.push({
            id: nid,
            entityId: nd.node_id,
            nodeType: "node",
            displayName: nodeLabel,
            subtitle: [nd.local ? "本机" : "远端", osArch, `${quotaText} agents`].filter(Boolean).join(" · "),
            statusCode: nd.online ? "ONLINE" : "OFFLINE",
            statusTone: nd.online ? "ok" : "danger",
            isLive: nd.online,
            x,
            y,
            width: plan.width,
            height: plan.height,
            cx: roundCoord(x + plan.width / 2),
            cy: roundCoord(y + plan.height / 2),
            nodeId: nd.node_id,
            online: nd.online,
            local: nd.local,
            os: nd.os,
            arch: nd.arch,
            activeAgents: nd.active_agents,
            maxAgents: nd.max_agents,
          });
        } else {
          const clusterId = `node:${nd.node_id}`;
          const hMap = new Map<string, string>();
          const memberIds: string[] = [];

          plan.harnesses.forEach((h, idx) => {
            const col = idx % plan.cols;
            const r = Math.floor(idx / plan.cols);
            const hx = roundCoord(x + CLUSTER_PAD + col * (HARNESS_W + INNER_GAP_X));
            const hy = roundCoord(y + CLUSTER_HEADER_H + CLUSTER_PAD + r * (HARNESS_H + INNER_GAP_Y));
            const hid = `harness:${nd.node_id}:${h.name}`;
            const hostedCount = harnessAgentCount.get(`${nd.node_id}|${h.name.toLowerCase()}`) ?? 0;

            hMap.set(h.name.toLowerCase(), hid);
            memberIds.push(hid);

            const capFlags = [
              h.native_fork ? "fork" : undefined,
              h.native_steer ? "steer" : undefined,
              h.models?.length ? `${h.models.length} models` : undefined,
            ].filter(Boolean);

            graphNodes.push({
              id: hid,
              entityId: `${nd.node_id}/${h.name}`,
              nodeType: "harness",
              displayName: h.name,
              subtitle: h.available
                ? capFlags.join(" · ") || (h.version ? `v${h.version}` : "可用")
                : h.unavailable_reason || "不可用",
              statusCode: h.available ? (hostedCount > 0 ? `ACTIVE · ${hostedCount}` : "READY") : "UNAVAILABLE",
              statusTone: !h.available ? "danger" : hostedCount > 0 ? "ok" : "info",
              isLive: h.available && hostedCount > 0,
              clusterId,
              x: hx,
              y: hy,
              width: HARNESS_W,
              height: HARNESS_H,
              cx: roundCoord(hx + HARNESS_W / 2),
              cy: roundCoord(hy + HARNESS_H / 2),
              nodeId: nd.node_id,
              harnessName: h.name,
              available: h.available,
              unavailableReason: h.unavailable_reason,
              version: h.version,
              nativeFork: h.native_fork,
              nativeSteer: h.native_steer,
              modelCount: h.models?.length ?? 0,
              hostedAgentCount: hostedCount,
            });
          });

          harnessNodeIdsByNode.set(nd.node_id, hMap);
          clusters.push({
            id: clusterId,
            kind: "node",
            entityId: nd.node_id,
            label: nd.local ? `${nodeLabel} (本机)` : nodeLabel,
            subtitle: [nd.online ? "在线" : "离线", osArch, `${quotaText} 成员`].filter(Boolean).join(" · "),
            tone: nd.online ? "ok" : "danger",
            x,
            y,
            width: plan.width,
            height: plan.height,
            memberIds,
          });
        }

        cx += plan.width + CLUSTER_GAP_X;
        if (plan.height > rowMaxH) rowMaxH = plan.height;
      }
      cursorY += rowMaxH;
    }
    placedBand = true;
  }

  // 放置中带：Project 容器 + Swarm 卡片
  if (projectPlanRows.length > 0) {
    if (placedBand) cursorY += BAND_GAP_Y;
    for (let rIdx = 0; rIdx < projectPlanRows.length; rIdx++) {
      const row = projectPlanRows[rIdx];
      if (rIdx > 0) cursorY += CLUSTER_GAP_Y;
      const rw = row.reduce((acc, p) => acc + p.width, 0) + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cx = (canvasW - rw) / 2;
      let rowMaxH = 0;

      for (const plan of row) {
        const px = roundCoord(cx);
        const py = roundCoord(cursorY);
        const clusterId = `project:${plan.projectId}`;
        const totalInProject = plan.swarms.reduce((acc, s) => acc + s.agent_count, 0);

        clusters.push({
          id: clusterId,
          kind: "project",
          entityId: plan.projectId,
          label: plan.label,
          subtitle: `${plan.swarms.length} 蜂群 · ${totalInProject} 成员`,
          tone: plan.swarms.some((s) => s.pending_escalations > 0)
            ? "danger"
            : plan.swarms.some((s) => s.working_agents > 0)
              ? "ok"
              : "neutral",
          x: px,
          y: py,
          width: plan.width,
          height: plan.height,
          memberIds: plan.swarms.map((s) => `swarm:${s.id}`),
        });

        plan.swarms.forEach((sw, idx) => {
          const col = idx % plan.cols;
          const r = Math.floor(idx / plan.cols);
          const sx = roundCoord(px + CLUSTER_PAD + col * (SWARM_W + INNER_GAP_X));
          const sy = roundCoord(py + CLUSTER_HEADER_H + CLUSTER_PAD + r * (SWARM_H + INNER_GAP_Y));
          const badge = describeSwarmSummary(sw);
          const swAgents = sortAgentsDeterministically(agentsBySwarm.get(sw.id) ?? []);
          const agentDots: SwarmMicroDot[] = swAgents.map((a) => ({
            agentId: a.id,
            name: a.name,
            role: a.role,
            state: a.state,
            harness: a.harness,
            nodeId: a.node_id ?? "",
            healthBadge: a.footprint?.badge,
          }));

          graphNodes.push({
            id: `swarm:${sw.id}`,
            entityId: sw.id,
            nodeType: "swarm",
            displayName: resolveSwarmDisplayName(sw.id, { swarms: visibleSwarms }),
            subtitle: resolveSwarmSubtitle(sw.id, { swarms: visibleSwarms }) || formatId(sw.id),
            statusCode: badge.code,
            statusTone: badge.tone,
            isLive: sw.status === "active" && sw.working_agents > 0,
            clusterId,
            x: sx,
            y: sy,
            width: SWARM_W,
            height: SWARM_H,
            cx: roundCoord(sx + SWARM_W / 2),
            cy: roundCoord(sy + SWARM_H / 2),
            swarmId: sw.id,
            projectId: sw.project_id,
            projectName: plan.label,
            workingAgents: sw.working_agents,
            waitingAgents: sw.waiting_agents,
            totalAgents: sw.agent_count,
            pendingEscalations: sw.pending_escalations,
            debateCount: sw.debate_count,
            agentDots,
          });
        });

        cx += plan.width + CLUSTER_GAP_X;
        if (plan.height > rowMaxH) rowMaxH = plan.height;
      }
      cursorY += rowMaxH;
    }
    placedBand = true;
  }

  // 放置底带：会议室节点
  if (roomPlanRows.length > 0) {
    if (placedBand) cursorY += BAND_GAP_Y;
    for (let rIdx = 0; rIdx < roomPlanRows.length; rIdx++) {
      const row = roomPlanRows[rIdx];
      if (rIdx > 0) cursorY += CLUSTER_GAP_Y;
      const rw = row.length * ROOM_W + Math.max(0, row.length - 1) * CLUSTER_GAP_X;
      let cx = (canvasW - rw) / 2;

      for (const item of row) {
        const x = roundCoord(cx);
        const y = roundCoord(cursorY);
        const rm = item.room;
        const modeSem = describeRoomMode(rm.mode);
        graphNodes.push({
          id: `room:${rm.id}`,
          entityId: rm.id,
          nodeType: "room",
          displayName: rm.topic,
          subtitle: `${modeSem.label} · ${rm.message_count} 条发言`,
          statusCode: rm.status === "open" ? modeSem.code : "CLOSED",
          statusTone: rm.status === "open" ? modeSem.tone : "idle",
          isLive: rm.status === "open",
          x,
          y,
          width: ROOM_W,
          height: ROOM_H,
          cx: roundCoord(x + ROOM_W / 2),
          cy: roundCoord(y + ROOM_H / 2),
          swarmId: rm.swarm_id,
          roomMode: rm.mode,
          roomStatus: rm.status,
          roomMessageCount: rm.message_count,
        });
        cx += ROOM_W + CLUSTER_GAP_X;
      }
      cursorY += ROOM_H;
    }
  }

  const canvasH = roundCoord(Math.max(360, cursorY + PAD));
  const nodeById = new Map(graphNodes.map((n) => [n.id, n]));

  // 4. 构建 Node/Harness ↔ Swarm 与 Room ↔ Swarm 连线
  interface PendingEdge {
    readonly id: string;
    readonly source: string;
    readonly target: string;
    readonly kind: ClusterTopologyEdgeKind;
    readonly label: string;
    readonly count: number;
  }

  const edgeAgg = new Map<string, { source: string; target: string; kind: ClusterTopologyEdgeKind; count: number }>();
  const defaultLocalNodeId = effectiveNodes.find((n) => n.local)?.node_id ?? effectiveNodes[0]?.node_id ?? "";

  for (const ag of agents) {
    if (ag.state === "killed" || !visibleSwarmIdSet.has(ag.swarm_id)) continue;
    const targetSwarmNodeId = `swarm:${ag.swarm_id}`;
    const nid = ag.node_id?.trim() || defaultLocalNodeId;
    if (!nid) continue;

    const hNodeId = harnessNodeIdsByNode.get(nid)?.get(ag.harness.toLowerCase());
    if (hNodeId && nodeById.has(hNodeId)) {
      const key = `harness_swarm:${hNodeId}->${targetSwarmNodeId}`;
      const cur = edgeAgg.get(key);
      if (cur) cur.count += 1;
      else edgeAgg.set(key, { source: hNodeId, target: targetSwarmNodeId, kind: "harness_swarm", count: 1 });
      continue;
    }

    const fallbackNodeId = standaloneNodeIdMap.get(nid);
    if (fallbackNodeId && nodeById.has(fallbackNodeId)) {
      const key = `node_swarm:${fallbackNodeId}->${targetSwarmNodeId}`;
      const cur = edgeAgg.get(key);
      if (cur) cur.count += 1;
      else edgeAgg.set(key, { source: fallbackNodeId, target: targetSwarmNodeId, kind: "node_swarm", count: 1 });
    }
  }

  const pendingEdges: PendingEdge[] = Array.from(edgeAgg.entries())
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([id, item]) => ({
      id,
      source: item.source,
      target: item.target,
      kind: item.kind,
      label: `${item.count} 成员`,
      count: item.count,
    }));

  for (const rm of visibleRooms) {
    const src = `swarm:${rm.swarm_id}`;
    const dst = `room:${rm.id}`;
    if (nodeById.has(src) && nodeById.has(dst)) {
      pendingEdges.push({
        id: `room_swarm:${src}->${dst}`,
        source: src,
        target: dst,
        kind: "room_swarm",
        label: describeRoomMode(rm.mode).label,
        count: rm.message_count,
      });
    }
  }

  // 多端口锚点扇出偏移，防止同卡片多条出/入边重合
  const outByNode = new Map<string, number[]>();
  const inByNode = new Map<string, number[]>();
  pendingEdges.forEach((e, idx) => {
    const outs = outByNode.get(e.source) ?? [];
    outs.push(idx);
    outByNode.set(e.source, outs);
    const ins = inByNode.get(e.target) ?? [];
    ins.push(idx);
    inByNode.set(e.target, ins);
  });

  const portOffset = (list: readonly number[], idx: number, cardW: number): number => {
    if (list.length <= 1) return 0;
    const pos = list.indexOf(idx);
    const usable = Math.min(cardW - 40, (list.length - 1) * 26);
    return -usable / 2 + (usable * pos) / (list.length - 1);
  };

  const edges: ClusterTopologyEdge[] = pendingEdges.map((e, idx) => {
    const src = nodeById.get(e.source)!;
    const dst = nodeById.get(e.target)!;
    const srcOff = portOffset(outByNode.get(e.source) ?? [idx], idx, src.width);
    const dstOff = portOffset(inByNode.get(e.target) ?? [idx], idx, dst.width);
    const geom = buildBezierEdgePath(src, dst, 0, srcOff, dstOff);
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

  const harnessNodes = graphNodes.filter((n) => n.nodeType === "harness");

  return {
    kind: "cluster-topology",
    layoutMode: "layered-pool",
    nodes: graphNodes,
    edges,
    clusters,
    viewBox,
    stats: {
      nodeCount: effectiveNodes.length,
      onlineNodeCount: effectiveNodes.filter((n) => n.online).length,
      harnessCount: harnessNodes.length,
      availableHarnessCount: harnessNodes.filter((n) => n.available).length,
      projectCount: projectPlans.length,
      swarmCount: visibleSwarms.length,
      activeSwarmCount: visibleSwarms.filter((s) => s.status === "active").length,
      hiddenStoppedSwarmCount: showStoppedSwarms ? 0 : stoppedSwarmsCount,
      roomCount: visibleRooms.length,
      edgeCount: edges.length,
    },
  };
}

/** 从响应式 ConsoleState 直接推导全局算力池拓扑图的便捷入口。 */
export function buildClusterTopologyFromState(
  state: ConsoleState,
  opts?: ClusterTopologyGraphOptions,
): ClusterTopologyGraph {
  const flattenedAgents: AgentInfo[] = [];
  for (const list of Object.values(state.agentsBySwarm)) {
    for (const ag of list) flattenedAgents.push(ag);
  }
  return buildClusterTopologyGraph(
    {
      nodes: state.status?.nodes ?? [],
      swarms: state.swarms,
      agents: flattenedAgents,
      rooms: state.rooms,
    },
    opts,
  );
}
