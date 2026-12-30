// 纯 DOM 交互式 SVG 图谱渲染器（零 HTML 拼接、零内联 style，缩放/平移纯改 SVG viewBox）。
// 统一支持蜂群内 Agent 协作图谱（SwarmAgentGraph）与全局算力拓扑星图（ClusterTopologyGraph）。

import type {
  ClusterTopologyEdge,
  ClusterTopologyGraph,
  ClusterTopologyNode,
  GraphCluster,
  GraphViewBox,
  SwarmAgentEdge,
  SwarmAgentGraph,
  SwarmAgentNode,
} from "@nerv/ui-core";
import { clearChildren, el, svgEl } from "../dom";

export type RenderableSwarmGraph = SwarmAgentGraph | ClusterTopologyGraph;
export type AnyGraphNode = SwarmAgentNode | ClusterTopologyNode;
export type AnyGraphEdge = SwarmAgentEdge | ClusterTopologyEdge;

export interface SwarmGraphCallbacks {
  readonly onSelectNode?: (node: AnyGraphNode | null) => void;
  readonly onDoubleClickNode?: (node: AnyGraphNode) => void;
  readonly onSelectEdge?: (edge: AnyGraphEdge | null) => void;
}

export interface SwarmGraphOptions extends SwarmGraphCallbacks {
  readonly selectedNodeId?: string | null;
  readonly selectedEdgeId?: string | null;
  readonly compact?: boolean;
  readonly emptyMessage?: string;
}

export interface SwarmGraphHandle {
  readonly element: HTMLElement;
  readonly update: (
    graph: RenderableSwarmGraph,
    selection?: { selectedNodeId?: string | null; selectedEdgeId?: string | null },
  ) => void;
  readonly zoomIn: () => void;
  readonly zoomOut: () => void;
  readonly resetView: () => void;
  readonly getViewBox: () => GraphViewBox;
  readonly destroy: () => void;
}

let instanceSeq = 0;

/** 计算图谱视觉结构签名，避免数据未变时反复重建 SVG 导致双击/拖拽被中断。 */
function graphVisualSignature(g: RenderableSwarmGraph): string {
  const clusters = g.clusters
    .map((c) => `${c.id}:${c.kind}:${c.label}:${c.subtitle}:${c.x},${c.y},${c.width},${c.height}:${c.tone}`)
    .join(";");
  const nodes = g.nodes
    .map((n) => {
      if (g.kind === "swarm-agents") {
        const a = n as SwarmAgentNode;
        return `${a.id}:${a.nodeType}:${a.displayName}:${a.role}:${a.statusBadge.code}:${a.healthBadge ?? ""}:${a.isLive}:${a.x},${a.y},${a.width},${a.height}:${a.nodeId}`;
      }
      const s = n as ClusterTopologyNode;
      const dots = (s.agentDots ?? []).map((d) => `${d.agentId}:${d.state}`).join(",");
      return `${s.id}:${s.nodeType}:${s.displayName}:${s.subtitle}:${s.statusCode}:${s.isLive}:${s.x},${s.y},${s.width},${s.height}:${dots}`;
    })
    .join(";");
  const edges = g.edges
    .map((e) =>
      g.kind === "swarm-agents"
        ? `${e.id}:${e.kind}:${(e as SwarmAgentEdge).count}:${(e as SwarmAgentEdge).recentActive}:${e.path}`
        : `${e.id}:${e.kind}:${(e as ClusterTopologyEdge).label}:${(e as ClusterTopologyEdge).count}:${e.path}`,
    )
    .join(";");
  return `${g.kind}|${g.layoutMode}|${g.viewBox.x},${g.viewBox.y},${g.viewBox.width},${g.viewBox.height}|${clusters}|${nodes}|${edges}`;
}

/** 按中英文视觉宽度截断 SVG 文本，防止超出卡片边框。 */
function clipSvgText(text: string, maxUnits: number): string {
  if (!text) return "";
  let units = 0;
  let out = "";
  for (const ch of text) {
    const w = ch.charCodeAt(0) > 0x2e7f ? 1.85 : 1;
    if (units + w > maxUnits) {
      return `${out.trimEnd()}…`;
    }
    units += w;
    out += ch;
  }
  return out;
}

function formatRoleLabel(role: string): string {
  switch (role.toLowerCase()) {
    case "human":
      return "HUMAN";
    case "coordinator":
      return "COORD";
    case "verifier":
      return "VERIFY";
    case "arbiter":
      return "ARBITER";
    case "debate":
      return "DEBATE";
    case "room":
      return "ROOM";
    default:
      return role ? role.toUpperCase().slice(0, 8) : "WORKER";
  }
}

function toneClass(tone: string): string {
  return `sg-tone-${tone || "neutral"}`;
}

function buildDefs(prefix: string): SVGDefsElement {
  const makeMarker = (id: string, cls: string) =>
    svgEl(
      "marker",
      {
        id: `${prefix}-${id}`,
        viewBox: "0 0 10 10",
        refX: 8.5,
        refY: 5,
        markerWidth: 7,
        markerHeight: 7,
        orient: "auto-start-reverse",
        class: `sg-marker ${cls}`,
      },
      svgEl("path", { d: "M 1 1.5 L 9 5 L 1 8.5 z" }),
    );

  return svgEl(
    "defs",
    undefined,
    makeMarker("arrow-default", "sg-marker-default"),
    makeMarker("arrow-signal", "sg-marker-signal"),
    makeMarker("arrow-info", "sg-marker-info"),
    makeMarker("arrow-warn", "sg-marker-warn"),
    makeMarker("arrow-muted", "sg-marker-muted"),
  );
}

function markerForSwarmEdge(prefix: string, edge: SwarmAgentEdge): string {
  if (edge.kind === "dm") return `url(#${prefix}-arrow-info)`;
  if (edge.kind === "structure") return `url(#${prefix}-arrow-muted)`;
  if (edge.kind === "collab" || edge.recentActive) return `url(#${prefix}-arrow-signal)`;
  return `url(#${prefix}-arrow-default)`;
}

function markerForClusterEdge(prefix: string, edge: ClusterTopologyEdge): string {
  if (edge.kind === "room_swarm") return `url(#${prefix}-arrow-info)`;
  if (edge.kind === "node_swarm") return `url(#${prefix}-arrow-muted)`;
  return `url(#${prefix}-arrow-default)`;
}

function renderClusterSvg(cluster: GraphCluster): SVGGElement {
  const headerH = cluster.kind === "node" ? 36 : 34;
  return svgEl(
    "g",
    {
      class: `sg-cluster sg-cluster-${cluster.kind} ${toneClass(cluster.tone)}`,
      "data-graph-cluster-id": cluster.id,
      "data-graph-cluster-kind": cluster.kind,
    },
    svgEl("rect", {
      class: "sg-cluster-bg",
      x: cluster.x,
      y: cluster.y,
      width: cluster.width,
      height: cluster.height,
      rx: 8,
    }),
    svgEl("line", {
      class: "sg-cluster-divider",
      x1: cluster.x,
      y1: cluster.y + headerH,
      x2: cluster.x + cluster.width,
      y2: cluster.y + headerH,
    }),
    svgEl(
      "text",
      {
        class: "sg-cluster-tag",
        x: cluster.x + 14,
        y: cluster.y + 22,
      },
      cluster.kind === "project" ? "PROJECT" : "NODE",
    ),
    svgEl(
      "text",
      {
        class: "sg-cluster-title",
        x: cluster.x + (cluster.kind === "project" ? 72 : 54),
        y: cluster.y + 22,
      },
      clipSvgText(cluster.label, Math.max(12, Math.floor((cluster.width - 170) / 8))),
    ),
    svgEl(
      "text",
      {
        class: "sg-cluster-sub",
        x: cluster.x + cluster.width - 12,
        y: cluster.y + 22,
        "text-anchor": "end",
      },
      clipSvgText(cluster.subtitle, 24),
    ),
  );
}

function renderSwarmAgentNodeSvg(node: SwarmAgentNode): SVGGElement {
  const cls = [
    "sg-node",
    `sg-node-${node.nodeType}`,
    toneClass(node.statusBadge.tone),
    node.state ? `sg-cat-${node.state}` : "",
    node.isLive ? "sg-node-live" : "",
  ]
    .filter(Boolean)
    .join(" ");

  const g = svgEl("g", {
    class: cls,
    "data-graph-node-id": node.id,
    "data-graph-node-type": node.nodeType,
    "data-graph-entity-id": node.entityId,
    role: "button",
    tabindex: 0,
  });

  const tooltipLines =
    node.nodeType === "human"
      ? [`人类主控：${node.displayName}`]
      : node.nodeType === "agent"
        ? [
            `${node.displayName} (${node.role})`,
            `状态：${node.statusBadge.label}${node.healthBadge ? ` · 足迹：${node.healthBadge}` : ""}`,
            node.harness || node.model ? `驱动：${node.harness || "—"} / ${node.model || "default"}` : "",
            node.nodeId ? `节点：${node.nodeId}` : "",
            node.worktreeBranch ? `分支：${node.worktreeBranch}` : "",
          ].filter(Boolean)
        : [
            `${node.nodeType === "debate" ? "异构盲评" : "会议室"}：${node.displayName}`,
            `状态：${node.statusBadge.label}`,
          ];
  g.appendChild(svgEl("title", undefined, tooltipLines.join("\n")));

  g.append(
    svgEl("rect", {
      class: "sg-card-bg",
      x: node.x,
      y: node.y,
      width: node.width,
      height: node.height,
      rx: 6,
    }),
    svgEl("rect", {
      class: "sg-card-stripe",
      x: node.x,
      y: node.y + 1,
      width: 4,
      height: node.height - 2,
      rx: 2,
    }),
  );

  if (node.nodeType === "human") {
    g.append(
      svgEl("circle", { class: "sg-status-dot", cx: node.x + 18, cy: node.y + 23, r: 4 }),
      svgEl("text", { class: "sg-card-title", x: node.x + 28, y: node.y + 27 }, clipSvgText(node.displayName, 17)),
      svgEl(
        "text",
        { class: "sg-role-badge", x: node.x + node.width - 12, y: node.y + 26, "text-anchor": "end" },
        "HUMAN",
      ),
      svgEl("text", { class: "sg-card-sub", x: node.x + 14, y: node.y + 49 }, "人类主控 · 单线指挥入口"),
    );
    return g;
  }

  if (node.nodeType === "debate" || node.nodeType === "room") {
    const subText =
      node.nodeType === "debate"
        ? `${node.participantCount ?? 0} 位参评驱动`
        : `${node.messageCount ?? 0} 条发言`;
    g.append(
      svgEl("text", { class: "sg-role-badge", x: node.x + 14, y: node.y + 20 }, formatRoleLabel(node.role)),
      svgEl(
        "text",
        { class: "sg-status-pill-text", x: node.x + node.width - 10, y: node.y + 20, "text-anchor": "end" },
        clipSvgText(node.statusBadge.code, 16),
      ),
      svgEl("text", { class: "sg-card-title", x: node.x + 14, y: node.y + 42 }, clipSvgText(node.displayName, 19)),
      svgEl("text", { class: "sg-card-sub", x: node.x + 14, y: node.y + 60 }, clipSvgText(subText, 24)),
    );
    return g;
  }

  const dotX = node.x + 18;
  const dotY = node.y + 46;
  const modelText = [node.harness, node.model].filter(Boolean).join(" / ") || "默认驱动";
  const footParts = [
    node.healthBadge ? `${node.healthBadge}` : "",
    node.nodeId || "本机",
    node.worktreeBranch || "",
  ].filter(Boolean);

  g.append(
    svgEl("text", { class: "sg-card-title", x: node.x + 14, y: node.y + 24 }, clipSvgText(node.displayName, 16)),
    svgEl(
      "text",
      { class: "sg-role-badge", x: node.x + node.width - 12, y: node.y + 23, "text-anchor": "end" },
      formatRoleLabel(node.role),
    ),
  );
  if (node.isLive) {
    g.appendChild(svgEl("circle", { class: "sg-pulse-ring", cx: dotX, cy: dotY, r: 7 }));
  }
  g.append(
    svgEl("circle", { class: "sg-status-dot", cx: dotX, cy: dotY, r: 3.5 }),
    svgEl(
      "text",
      { class: "sg-card-status", x: node.x + 28, y: node.y + 49 },
      clipSvgText(`${node.statusBadge.code} · ${modelText}`, 23),
    ),
    svgEl(
      "text",
      { class: "sg-card-sub", x: node.x + 14, y: node.y + 73 },
      clipSvgText(footParts.join(" · "), 25),
    ),
  );
  return g;
}

function renderClusterTopologyNodeSvg(node: ClusterTopologyNode): SVGGElement {
  const cls = [
    "sg-node",
    `sg-node-${node.nodeType}`,
    toneClass(node.statusTone),
    node.isLive ? "sg-node-live" : "",
  ]
    .filter(Boolean)
    .join(" ");

  const g = svgEl("g", {
    class: cls,
    "data-graph-node-id": node.id,
    "data-graph-node-type": node.nodeType,
    "data-graph-entity-id": node.entityId,
    role: "button",
    tabindex: 0,
  });

  const tip =
    node.nodeType === "swarm"
      ? `${node.displayName} (${node.entityId})\n状态：${node.statusCode} · 成员 ${node.totalAgents ?? 0}\n双击下钻查看内部 Agent 协作图谱`
      : node.nodeType === "harness"
        ? `${node.displayName} (${node.nodeId || "local"})\n${node.available ? `可用 · ${node.subtitle}` : `不可用：${node.unavailableReason || "未知原因"}`}`
        : `${node.displayName}\n${node.subtitle} · ${node.statusCode}`;
  g.appendChild(svgEl("title", undefined, tip));

  g.append(
    svgEl("rect", {
      class: "sg-card-bg",
      x: node.x,
      y: node.y,
      width: node.width,
      height: node.height,
      rx: 6,
    }),
    svgEl("rect", {
      class: "sg-card-stripe",
      x: node.x,
      y: node.y + 1,
      width: 4,
      height: node.height - 2,
      rx: 2,
    }),
  );

  if (node.nodeType === "swarm") {
    const dotX = node.x + 18;
    const dotY = node.y + 23;
    if (node.isLive) {
      g.appendChild(svgEl("circle", { class: "sg-pulse-ring", cx: dotX, cy: dotY, r: 7 }));
    }
    g.append(
      svgEl("circle", { class: "sg-status-dot", cx: dotX, cy: dotY, r: 3.5 }),
      svgEl("text", { class: "sg-card-title", x: node.x + 28, y: node.y + 27 }, clipSvgText(node.displayName, 14)),
      svgEl(
        "text",
        { class: "sg-status-pill-text", x: node.x + node.width - 10, y: node.y + 26, "text-anchor": "end" },
        clipSvgText(node.statusCode, 14),
      ),
    );

    const dots = node.agentDots ?? [];
    const maxVisibleDots = 14;
    const dotsY = node.y + 55;
    if (dots.length === 0) {
      g.appendChild(svgEl("text", { class: "sg-card-sub", x: node.x + 14, y: dotsY + 4 }, "暂无成员"));
    } else {
      const shown = dots.slice(0, maxVisibleDots);
      shown.forEach((dot, idx) => {
        const cx = node.x + 18 + idx * 14;
        g.appendChild(
          svgEl(
            "circle",
            {
              class: `sg-micro-dot sg-micro-${dot.state}`,
              cx,
              cy: dotsY,
              r: 4,
            },
            svgEl("title", undefined, `${dot.name} (${dot.role}) · ${dot.state} · ${dot.harness}`),
          ),
        );
      });
      if (dots.length > maxVisibleDots) {
        g.appendChild(
          svgEl(
            "text",
            { class: "sg-card-sub", x: node.x + 18 + maxVisibleDots * 14 + 2, y: dotsY + 4 },
            `+${dots.length - maxVisibleDots}`,
          ),
        );
      }
    }

    const metaParts = [
      `${node.workingAgents ?? 0}W · ${node.waitingAgents ?? 0}◷ / ${node.totalAgents ?? 0}`,
      (node.debateCount ?? 0) > 0 ? `${node.debateCount} 盲评` : "",
      (node.pendingEscalations ?? 0) > 0 ? `${node.pendingEscalations} 升级` : "",
    ].filter(Boolean);
    g.appendChild(
      svgEl("text", { class: "sg-card-sub", x: node.x + 14, y: node.y + 84 }, clipSvgText(metaParts.join(" · "), 28)),
    );
    return g;
  }

  const badgeLabel =
    node.nodeType === "harness" ? "HARNESS" : node.nodeType === "node" ? "NODE" : "ROOM";
  g.append(
    svgEl("text", { class: "sg-role-badge", x: node.x + 14, y: node.y + 20 }, badgeLabel),
    svgEl(
      "text",
      { class: "sg-status-pill-text", x: node.x + node.width - 10, y: node.y + 20, "text-anchor": "end" },
      clipSvgText(node.statusCode, 13),
    ),
    svgEl(
      "text",
      { class: "sg-card-title", x: node.x + 14, y: node.y + 41 },
      clipSvgText(node.displayName, node.nodeType === "harness" ? 15 : 19),
    ),
    svgEl(
      "text",
      { class: "sg-card-sub", x: node.x + 14, y: node.y + 59 },
      clipSvgText(node.subtitle, node.nodeType === "harness" ? 20 : 24),
    ),
  );
  return g;
}

function estimateBadgeWidth(text: string): number {
  let px = 0;
  for (const ch of text) {
    px += ch.charCodeAt(0) > 0x2e7f ? 11.5 : 6.8;
  }
  return Math.max(26, Math.min(156, Math.ceil(px + 18)));
}

function renderEdgeBadge(x: number, y: number, label: string, extraCls = ""): SVGGElement {
  const clipped = clipSvgText(label, 18);
  const estWidth = estimateBadgeWidth(clipped);
  return svgEl(
    "g",
    { class: `sg-edge-badge ${extraCls}`.trim() },
    svgEl("rect", {
      class: "sg-edge-badge-bg",
      x: Math.round((x - estWidth / 2) * 10) / 10,
      y: Math.round((y - 10) * 10) / 10,
      width: Math.round(estWidth * 10) / 10,
      height: 20,
      rx: 10,
    }),
    svgEl(
      "text",
      {
        class: "sg-edge-badge-text",
        x,
        y: Math.round((y + 3.5) * 10) / 10,
        "text-anchor": "middle",
      },
      clipped,
    ),
  );
}

/** 挂载交互式 SVG 图谱组件，返回就地更新与缩放/清理控制句柄。 */
export function mountSwarmGraph(
  container: HTMLElement,
  initialGraph: RenderableSwarmGraph,
  opts: SwarmGraphOptions = {},
): SwarmGraphHandle {
  const prefix = `sg-${++instanceSeq}`;
  let graph = initialGraph;
  let baseViewBox: GraphViewBox = { ...initialGraph.viewBox };
  let viewBox: GraphViewBox = { ...initialGraph.viewBox };
  let selectedNodeId: string | null = opts.selectedNodeId ?? null;
  let selectedEdgeId: string | null = opts.selectedEdgeId ?? null;
  let hoveredNodeId: string | null = null;
  let dragActive = false;
  let dragMoved = false;
  let dragStartClientX = 0;
  let dragStartClientY = 0;
  let dragStartVbX = 0;
  let dragStartVbY = 0;
  let svgElRef: SVGSVGElement | null = null;
  let lastGraphSig = "";

  const root = el("div", {
    class: opts.compact ? "sg-wrap sg-wrap-compact" : "sg-wrap",
    "data-graph-kind": initialGraph.kind,
    "data-graph-layout": initialGraph.layoutMode,
  });

  const zoomReadout = el("span", { class: "sg-zoom-readout mono" }, "100%");
  const zoomOutBtn = el("button", { type: "button", class: "btn btn-sm", "data-graph-zoom": "out", title: "缩小视图" }, "缩小 -");
  const zoomFitBtn = el("button", { type: "button", class: "btn btn-sm", "data-graph-zoom": "fit", title: "重置全览视角" }, "适配全览");
  const zoomInBtn = el("button", { type: "button", class: "btn btn-sm", "data-graph-zoom": "in", title: "放大视图" }, "放大 +");

  const toolbar = el(
    "div",
    { class: "sg-toolbar" },
    el("div", { class: "sg-toolbar-hint muted text-11" }, "滚轮缩放 · 拖拽画布平移 · 点击查看详情"),
    el("div", { class: "inline-bar" }, zoomOutBtn, zoomReadout, zoomInBtn, zoomFitBtn),
  );

  const stage = el("div", { class: "sg-stage" });
  const legendBar = el("div", { class: "sg-legend" });
  root.append(toolbar, stage, legendBar);

  const syncViewBoxAttr = () => {
    if (svgElRef) {
      svgElRef.setAttribute(
        "viewBox",
        `${Math.round(viewBox.x * 10) / 10} ${Math.round(viewBox.y * 10) / 10} ${Math.round(viewBox.width * 10) / 10} ${Math.round(viewBox.height * 10) / 10}`,
      );
    }
    const pct = baseViewBox.width > 0 ? Math.round((baseViewBox.width / viewBox.width) * 100) : 100;
    zoomReadout.textContent = `${pct}%`;
  };

  const applyZoom = (factor: number, anchorRatioX = 0.5, anchorRatioY = 0.5) => {
    const minW = baseViewBox.width / 3.5;
    const maxW = baseViewBox.width / 0.35;
    const nextW = Math.min(maxW, Math.max(minW, viewBox.width * factor));
    const ratio = nextW / viewBox.width;
    const nextH = viewBox.height * ratio;
    const anchorX = viewBox.x + viewBox.width * anchorRatioX;
    const anchorY = viewBox.y + viewBox.height * anchorRatioY;
    viewBox = {
      x: anchorX - nextW * anchorRatioX,
      y: anchorY - nextH * anchorRatioY,
      width: nextW,
      height: nextH,
    };
    syncViewBoxAttr();
  };

  const zoomIn = () => applyZoom(1 / 1.25);
  const zoomOut = () => applyZoom(1.25);
  const resetView = () => {
    viewBox = { ...baseViewBox };
    syncViewBoxAttr();
  };

  zoomInBtn.addEventListener("click", zoomIn);
  zoomOutBtn.addEventListener("click", zoomOut);
  zoomFitBtn.addEventListener("click", resetView);

  const nodeGroupMap = new Map<string, SVGGElement>();
  const edgeGroupMap = new Map<string, SVGGElement>();

  const applyFocusClasses = () => {
    if (!svgElRef) return;
    const focusNodeId = hoveredNodeId ?? selectedNodeId;
    const focusEdge = !hoveredNodeId && selectedEdgeId
      ? graph.edges.find((e) => e.id === selectedEdgeId)
      : undefined;

    const hasFocus = Boolean(focusNodeId || focusEdge);
    svgElRef.classList.toggle("sg-has-focus", hasFocus);

    const activeNodes = new Set<string>();
    const activeEdges = new Set<string>();

    if (focusNodeId) {
      activeNodes.add(focusNodeId);
      for (const e of graph.edges) {
        if (e.source === focusNodeId || e.target === focusNodeId) {
          activeEdges.add(e.id);
          activeNodes.add(e.source);
          activeNodes.add(e.target);
        }
      }
    } else if (focusEdge) {
      activeEdges.add(focusEdge.id);
      activeNodes.add(focusEdge.source);
      activeNodes.add(focusEdge.target);
    }

    for (const [nid, g] of nodeGroupMap) {
      g.classList.toggle("sg-active", activeNodes.has(nid));
      g.classList.toggle("sg-selected", selectedNodeId === nid);
    }
    for (const [eid, g] of edgeGroupMap) {
      g.classList.toggle("sg-active", activeEdges.has(eid));
      g.classList.toggle("sg-selected", selectedEdgeId === eid);
    }
  };

  const renderLegend = () => {
    clearChildren(legendBar);
    const items: Array<[string, string]> =
      graph.kind === "swarm-agents"
        ? [
            ["sg-swatch-mention", "公开/频道互动"],
            ["sg-swatch-recent", "最近活跃 / 协作"],
            ["sg-swatch-dm", "私信 DM"],
            ["sg-swatch-structure", "派生层级结构线"],
          ]
        : [
            ["sg-swatch-home", "Harness → Swarm 算力承载"],
            ["sg-swatch-worker", "Node → Swarm 分布"],
            ["sg-swatch-dm", "Swarm ↔ Room 异步会议室"],
          ];
    for (const [cls, label] of items) {
      legendBar.appendChild(
        el("span", { class: "sg-legend-item" }, el("span", { class: `sg-swatch ${cls}` }), label),
      );
    }
  };

  const renderSvg = () => {
    clearChildren(stage);
    nodeGroupMap.clear();
    edgeGroupMap.clear();
    lastGraphSig = graphVisualSignature(graph);
    root.setAttribute("data-graph-kind", graph.kind);
    root.setAttribute("data-graph-layout", graph.layoutMode);
    renderLegend();

    if (graph.nodes.length === 0) {
      svgElRef = null;
      stage.appendChild(
        el(
          "div",
          { class: "sg-empty muted" },
          opts.emptyMessage || "当前视图暂无可展示的真实拓扑实体。",
        ),
      );
      return;
    }

    const svg = svgEl("svg", {
      class: "sg-svg",
      viewBox: `${viewBox.x} ${viewBox.y} ${viewBox.width} ${viewBox.height}`,
      preserveAspectRatio: "xMidYMid meet",
      "data-graph-svg": graph.kind,
      "data-graph-kind": graph.kind,
      "data-graph-layout": graph.layoutMode,
    });
    svgElRef = svg;

    svg.appendChild(buildDefs(prefix));

    const clusterLayer = svgEl("g", { class: "sg-layer-clusters" });
    for (const cluster of graph.clusters) {
      clusterLayer.appendChild(renderClusterSvg(cluster));
    }

    const edgeLayer = svgEl("g", { class: "sg-layer-edges" });
    if (graph.kind === "swarm-agents") {
      for (const edge of graph.edges) {
        const markerEnd = markerForSwarmEdge(prefix, edge);
        const weightCls =
          edge.count >= 6 ? "sg-w-heavy" : edge.count >= 2 ? "sg-w-med" : "sg-w-thin";
        const edgeCls = [
          "sg-edge",
          `sg-edge-${edge.kind}`,
          weightCls,
          edge.recentActive ? "sg-edge-recent" : "",
        ]
          .filter(Boolean)
          .join(" ");

        const g = svgEl("g", {
          class: edgeCls,
          "data-graph-edge-id": edge.id,
          "data-graph-edge-kind": edge.kind,
          "data-graph-edge-source": edge.source,
          "data-graph-edge-target": edge.target,
        });

        const tip =
          edge.kind === "structure"
            ? "派生层级基准线（尚无消息往来）"
            : edge.kind === "collab"
              ? "关联会议室 / 盲评协作"
              : `${edge.kind === "dm" ? "私信 DM" : "频道互动"} · ${edge.count} 条 · ${edge.channels.join(", ")}\n${edge.lastSnippet}`;
        g.appendChild(svgEl("title", undefined, tip));

        g.appendChild(svgEl("path", { class: "sg-edge-hit", d: edge.path }));
        g.appendChild(
          svgEl("path", {
            class: "sg-edge-path",
            d: edge.path,
            "marker-end": markerEnd,
            "marker-start": edge.bidirectional ? markerEnd : undefined,
          }),
        );
        if (edge.recentActive) {
          g.appendChild(svgEl("path", { class: "sg-edge-pulse", d: edge.path }));
        }
        if (edge.count > 0) {
          const badgeLabel = edge.kind === "dm" ? `DM · ${edge.count}` : String(edge.count);
          g.appendChild(
            renderEdgeBadge(edge.labelX, edge.labelY, badgeLabel, edge.recentActive ? "sg-badge-recent" : ""),
          );
        }

        g.addEventListener("click", (ev) => {
          ev.stopPropagation();
          selectedEdgeId = edge.id;
          selectedNodeId = null;
          applyFocusClasses();
          opts.onSelectEdge?.(edge);
        });

        edgeGroupMap.set(edge.id, g);
        edgeLayer.appendChild(g);
      }
    } else {
      for (const edge of graph.edges) {
        const markerEnd = markerForClusterEdge(prefix, edge);
        const edgeCls = ["sg-edge", `sg-edge-${edge.kind}`].join(" ");
        const g = svgEl("g", {
          class: edgeCls,
          "data-graph-edge-id": edge.id,
          "data-graph-edge-kind": edge.kind,
          "data-graph-edge-source": edge.source,
          "data-graph-edge-target": edge.target,
        });
        g.appendChild(svgEl("title", undefined, edge.label || edge.kind));
        g.appendChild(svgEl("path", { class: "sg-edge-hit", d: edge.path }));
        g.appendChild(
          svgEl("path", {
            class: "sg-edge-path",
            d: edge.path,
            "marker-end": markerEnd,
          }),
        );
        if (edge.label) {
          g.appendChild(renderEdgeBadge(edge.labelX, edge.labelY, edge.label));
        }
        g.addEventListener("click", (ev) => {
          ev.stopPropagation();
          selectedEdgeId = edge.id;
          selectedNodeId = null;
          applyFocusClasses();
          opts.onSelectEdge?.(edge);
        });
        edgeGroupMap.set(edge.id, g);
        edgeLayer.appendChild(g);
      }
    }

    const nodeLayer = svgEl("g", { class: "sg-layer-nodes" });
    for (const node of graph.nodes) {
      const g =
        graph.kind === "swarm-agents"
          ? renderSwarmAgentNodeSvg(node as SwarmAgentNode)
          : renderClusterTopologyNodeSvg(node as ClusterTopologyNode);

      g.addEventListener("mouseenter", () => {
        hoveredNodeId = node.id;
        applyFocusClasses();
      });
      g.addEventListener("mouseleave", () => {
        if (hoveredNodeId === node.id) {
          hoveredNodeId = null;
          applyFocusClasses();
        }
      });
      g.addEventListener("click", (ev) => {
        ev.stopPropagation();
        if (dragMoved) return;
        selectedNodeId = node.id;
        selectedEdgeId = null;
        applyFocusClasses();
        opts.onSelectNode?.(node);
      });
      g.addEventListener("dblclick", (ev) => {
        ev.stopPropagation();
        opts.onDoubleClickNode?.(node);
      });
      g.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          selectedNodeId = node.id;
          selectedEdgeId = null;
          applyFocusClasses();
          opts.onSelectNode?.(node);
        }
      });

      nodeGroupMap.set(node.id, g);
      nodeLayer.appendChild(g);
    }

    svg.append(clusterLayer, edgeLayer, nodeLayer);

    svg.addEventListener("click", () => {
      if (dragMoved) return;
      selectedNodeId = null;
      selectedEdgeId = null;
      applyFocusClasses();
      opts.onSelectNode?.(null);
      opts.onSelectEdge?.(null);
    });

    svg.addEventListener(
      "wheel",
      (ev) => {
        ev.preventDefault();
        let rx = 0.5;
        let ry = 0.5;
        if (typeof svg.getBoundingClientRect === "function") {
          const rect = svg.getBoundingClientRect();
          if (rect.width > 0 && rect.height > 0) {
            rx = Math.min(1, Math.max(0, (ev.clientX - rect.left) / rect.width));
            ry = Math.min(1, Math.max(0, (ev.clientY - rect.top) / rect.height));
          }
        }
        applyZoom(ev.deltaY > 0 ? 1.15 : 1 / 1.15, rx, ry);
      },
      { passive: false },
    );

    svg.addEventListener("pointerdown", (ev) => {
      if (ev.button !== 0) return;
      dragActive = true;
      dragMoved = false;
      dragStartClientX = ev.clientX;
      dragStartClientY = ev.clientY;
      dragStartVbX = viewBox.x;
      dragStartVbY = viewBox.y;
    });

    stage.appendChild(svg);
    syncViewBoxAttr();
    applyFocusClasses();
  };

  const onWindowPointerMove = (ev: PointerEvent) => {
    if (!dragActive || !svgElRef) return;
    const dxPx = ev.clientX - dragStartClientX;
    const dyPx = ev.clientY - dragStartClientY;
    if (!dragMoved && Math.hypot(dxPx, dyPx) < 4) return;
    dragMoved = true;
    const rect =
      typeof svgElRef.getBoundingClientRect === "function"
        ? svgElRef.getBoundingClientRect()
        : { width: baseViewBox.width, height: baseViewBox.height };
    const scaleX = rect.width > 0 ? viewBox.width / rect.width : 1;
    const scaleY = rect.height > 0 ? viewBox.height / rect.height : 1;
    viewBox = {
      ...viewBox,
      x: dragStartVbX - dxPx * scaleX,
      y: dragStartVbY - dyPx * scaleY,
    };
    syncViewBoxAttr();
  };

  const onWindowPointerUp = () => {
    dragActive = false;
    window.setTimeout(() => {
      dragMoved = false;
    }, 0);
  };

  window.addEventListener("pointermove", onWindowPointerMove);
  window.addEventListener("pointerup", onWindowPointerUp);

  clearChildren(container);
  container.appendChild(root);
  renderSvg();

  return {
    element: root,
    update: (nextGraph, selection) => {
      const nextSig = graphVisualSignature(nextGraph);
      const structureChanged = nextSig !== lastGraphSig;
      const resetNeeded =
        nextGraph.kind !== graph.kind ||
        nextGraph.layoutMode !== graph.layoutMode ||
        Math.abs(nextGraph.viewBox.width - baseViewBox.width) > 120 ||
        Math.abs(nextGraph.viewBox.height - baseViewBox.height) > 120;
      graph = nextGraph;
      baseViewBox = { ...nextGraph.viewBox };
      if (resetNeeded) {
        viewBox = { ...nextGraph.viewBox };
      }
      if (selection && "selectedNodeId" in selection) {
        selectedNodeId = selection.selectedNodeId ?? null;
      }
      if (selection && "selectedEdgeId" in selection) {
        selectedEdgeId = selection.selectedEdgeId ?? null;
      }
      if (selectedNodeId && !graph.nodes.some((n) => n.id === selectedNodeId)) {
        selectedNodeId = null;
      }
      if (selectedEdgeId && !graph.edges.some((e) => e.id === selectedEdgeId)) {
        selectedEdgeId = null;
      }
      if (structureChanged) {
        renderSvg();
      } else {
        if (resetNeeded) syncViewBoxAttr();
        applyFocusClasses();
      }
    },
    zoomIn,
    zoomOut,
    resetView,
    getViewBox: () => ({ ...viewBox }),
    destroy: () => {
      window.removeEventListener("pointermove", onWindowPointerMove);
      window.removeEventListener("pointerup", onWindowPointerUp);
    },
  };
}
