// 视图 ②：蜂群图谱（/map & /map/:swarmId）— 双模式切换（当前蜂群 Agent 协作图谱 hierarchy/by_node + 全局集群拓扑星图）。

import {
  buildClusterTopologyFromState,
  buildSwarmAgentGraph,
  describeAgentRole,
  describeHealthBadge,
  formatClockTime,
  formatPercent,
  formatWorktreeDiff,
  resolveSwarmDisplayName,
  type ClusterTopologyEdge,
  type ClusterTopologyNode,
  type SwarmAgentEdge,
  type SwarmAgentLayoutMode,
  type SwarmAgentNode,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { renderIdChip, renderStatusCode } from "../components/primitives";
import {
  mountSwarmGraph,
  type AnyGraphEdge,
  type AnyGraphNode,
  type RenderableSwarmGraph,
  type SwarmGraphHandle,
} from "../components/swarm-graph";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openAgentDiffDrawer } from "./agents";

export interface SwarmMapViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

export function mountSwarmMapView(
  container: HTMLElement,
  ctx: AppContext,
  focusedSwarmId?: string,
  initialMode?: "agents" | "cluster",
): SwarmMapViewHandle {
  let mode: "agents" | "cluster" =
    initialMode ??
    (focusedSwarmId || ctx.store.get().activeSwarmId ? "agents" : "cluster");
  let layoutMode: SwarmAgentLayoutMode = "hierarchy";
  let includeKilled = true;
  let includeCollabNodes = true;
  let showUnavailableHarnesses = true;
  let showStoppedSwarms = true;
  let showRooms = true;
  let selectedNodeId: string | null = null;
  let selectedEdgeId: string | null = null;

  if (focusedSwarmId && ctx.store.get().activeSwarmId !== focusedSwarmId) {
    void ctx.selectSwarm(focusedSwarmId);
  }

  const wrapper = el("div", { class: "swarm-map-shell", "data-view": "map" });
  const header = el("div", { class: "swarm-map-header" });
  const statsBar = el("div", { class: "swarm-map-stats mono" });
  const modeTabs = el("div", { class: "tabs" });
  const subControls = el("div", { class: "inline-bar swarm-map-toggles" });
  const bodyGrid = el("div", { class: "swarm-map-body" });
  const canvasHost = el("div", { class: "swarm-map-canvas" });
  const inspector = el("aside", { class: "swarm-map-inspector", "data-map-inspector": "true" });

  const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新");
  refreshBtn.addEventListener("click", () => void ctx.refreshAll());

  header.append(
    el(
      "div",
      { class: "swarm-map-title-group" },
      el("h1", { class: "view-title" }, "蜂群图谱"),
      statsBar,
    ),
    el("div", { class: "swarm-map-controls" }, modeTabs, subControls, refreshBtn),
  );

  bodyGrid.append(canvasHost, inspector);
  wrapper.append(header, bodyGrid);
  clearChildren(container);
  container.appendChild(wrapper);

  const buildCurrentGraph = (): RenderableSwarmGraph => {
    const st = ctx.store.get();
    if (mode === "agents" && st.swarmDetail) {
      return buildSwarmAgentGraph(st.swarmDetail, st.messages, {
        layoutMode,
        includeKilled,
        includeCollabNodes,
        nodes: st.status?.nodes,
      });
    }
    if (mode === "agents") {
      return {
        kind: "swarm-agents",
        swarmId: st.activeSwarmId ?? "",
        swarmName: st.activeSwarmId ? resolveSwarmDisplayName(st.activeSwarmId, st) : "未选择蜂群",
        layoutMode,
        includeKilled,
        nodes: [],
        edges: [],
        clusters: [],
        viewBox: { x: 0, y: 0, width: 740, height: 360 },
        stats: {
          totalAgents: 0,
          activeAgents: 0,
          workingAgents: 0,
          waitingAgents: 0,
          stoppedAgents: 0,
          killedAgents: 0,
          hiddenKilledAgents: 0,
          staleAgents: 0,
          debateCount: 0,
          roomCount: 0,
          messageEdgeCount: 0,
          dmEdgeCount: 0,
          totalInteractions: 0,
        },
      };
    }
    return buildClusterTopologyFromState(st, {
      showUnavailableHarnesses,
      showStoppedSwarms,
      showRooms,
    });
  };

  let currentGraph: RenderableSwarmGraph = buildCurrentGraph();

  const renderStats = () => {
    if (currentGraph.kind === "swarm-agents") {
      const s = currentGraph.stats;
      statsBar.textContent = `${currentGraph.swarmName} · ${s.activeAgents}/${s.totalAgents} 活跃 (${s.workingAgents}W · ${s.waitingAgents}◷) · ${s.totalInteractions} 次交互 · ${s.debateCount} 盲评 · ${s.roomCount} 会议室`;
    } else {
      const s = currentGraph.stats;
      statsBar.textContent = `${s.onlineNodeCount}/${s.nodeCount} 节点在线 · ${s.availableHarnessCount}/${s.harnessCount} 驱动就绪 · ${s.activeSwarmCount}/${s.swarmCount} 蜂群 · ${s.roomCount} 会议室`;
    }
  };

  const renderModeTabs = () => {
    clearChildren(modeTabs);
    for (const [k, label] of [
      ["agents", "Agent 协作图谱"],
      ["cluster", "集群拓扑星图"],
    ] as const) {
      const b = el(
        "button",
        {
          type: "button",
          class: mode === k ? "tab-btn active" : "tab-btn",
          "data-map-mode": k,
        },
        label,
      );
      b.addEventListener("click", () => {
        if (mode === k) return;
        mode = k;
        selectedNodeId = null;
        selectedEdgeId = null;
        rebuild();
      });
      modeTabs.appendChild(b);
    }
  };

  const renderSubControls = () => {
    clearChildren(subControls);
    const st = ctx.store.get();

    const makeToggle = (
      key: string,
      label: string,
      checked: boolean,
      onChange: (v: boolean) => void,
    ) => {
      const inp = el("input", {
        type: "checkbox",
        checked,
        "data-map-toggle": key,
      }) as HTMLInputElement;
      inp.checked = checked;
      inp.addEventListener("change", () => {
        onChange(inp.checked);
        rebuild();
      });
      return el("label", { class: "swarm-map-toggle" }, inp, label);
    };

    if (mode === "agents") {
      if (st.swarms.length > 0) {
        const swarmSel = el(
          "select",
          { class: "select", "data-map-swarm-select": "true" },
          ...st.swarms.map((sw) =>
            el(
              "option",
              { value: sw.id, selected: sw.id === st.activeSwarmId },
              resolveSwarmDisplayName(sw.id, st),
            ),
          ),
        ) as HTMLSelectElement;
        if (st.activeSwarmId) swarmSel.value = st.activeSwarmId;
        swarmSel.addEventListener("change", () => {
          selectedNodeId = null;
          selectedEdgeId = null;
          void ctx.selectSwarm(swarmSel.value);
        });
        subControls.appendChild(swarmSel);
      }

      const layoutSwitch = el(
        "div",
        { class: "tabs" },
        ...(
          [
            ["hierarchy", "层级"],
            ["by_node", "按节点"],
          ] as const
        ).map(([lm, label]) => {
          const b = el(
            "button",
            {
              type: "button",
              class: layoutMode === lm ? "tab-btn active" : "tab-btn",
              "data-map-layout": lm,
            },
            label,
          );
          b.addEventListener("click", () => {
            layoutMode = lm;
            rebuild();
          });
          return b;
        }),
      );

      subControls.append(
        layoutSwitch,
        makeToggle("killed", "已终止", includeKilled, (v) => {
          includeKilled = v;
        }),
        makeToggle("collab", "盲评/会议室", includeCollabNodes, (v) => {
          includeCollabNodes = v;
        }),
      );
    } else {
      subControls.append(
        makeToggle("unavailable", "不可用驱动", showUnavailableHarnesses, (v) => {
          showUnavailableHarnesses = v;
        }),
        makeToggle("stopped", "已停止蜂群", showStoppedSwarms, (v) => {
          showStoppedSwarms = v;
        }),
        makeToggle("rooms", "会议室", showRooms, (v) => {
          showRooms = v;
        }),
      );
    }
  };

  const renderSwarmNodeInspector = (node: SwarmAgentNode) => {
    const st = ctx.store.get();
    const detail = st.swarmDetail;
    const swarmId = detail?.swarm.id ?? st.activeSwarmId ?? "";

    if (node.nodeType === "human") {
      const boardBtn = el("button", { type: "button", class: "btn btn-primary btn-sm" }, "进入主对话");
      boardBtn.addEventListener("click", () => ctx.navigate(swarmId ? `/board/${encodeURIComponent(swarmId)}` : "/board"));
      inspector.append(
        el("span", { class: "caps" }, "HUMAN CONTROLLER"),
        el("h2", { class: "text-16 mt-6" }, node.displayName),
        el("div", { class: "muted text-12 mt-4" }, `工作目录：${node.workDir || "—"}`),
        el("div", { class: "inline-bar mt-8" }, boardBtn),
      );
      return;
    }

    if (node.nodeType === "room" || node.nodeType === "debate") {
      const goRooms = el("button", { type: "button", class: "btn btn-primary btn-sm" }, "前往会议室 / 盲评");
      goRooms.addEventListener("click", () =>
        ctx.navigate(node.nodeType === "room" ? `/rooms/${encodeURIComponent(node.entityId)}` : "/rooms"),
      );
      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, node.nodeType === "room" ? "ROOM" : "DEBATE"),
          renderStatusCode(node.statusBadge, node.isLive),
        ),
        el("h2", { class: "text-16 mt-6" }, node.displayName),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "标识"),
          el("dd", { class: "mono" }, node.entityId),
          node.participantCount !== undefined ? el("dt", undefined, "参评人数") : null,
          node.participantCount !== undefined ? el("dd", { class: "mono" }, String(node.participantCount)) : null,
          node.messageCount !== undefined ? el("dt", undefined, "消息数") : null,
          node.messageCount !== undefined ? el("dd", { class: "mono" }, String(node.messageCount)) : null,
        ),
        el("div", { class: "inline-bar mt-8" }, goRooms),
      );
      return;
    }

    // Agent 详情（足迹、工作树分支/Diff、快速跳转）
    const fullAgent = detail?.agents.find((a) => a.id === node.id || a.name === node.displayName);

    const diffBtn =
      fullAgent && swarmId
        ? (() => {
            const b = el(
              "button",
              { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "open-diff" },
              icon("diff", 12),
              "查看工作树 Diff",
            );
            b.addEventListener("click", () => openAgentDiffDrawer(ctx, swarmId, fullAgent));
            return b;
          })()
        : null;

    const agentsBtn = el("button", { type: "button", class: "btn btn-sm" }, "前往 Agents 页");
    agentsBtn.addEventListener("click", () => ctx.navigate(`/agents/${encodeURIComponent(node.displayName)}`));

    const boardBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "主对话");
    boardBtn.addEventListener("click", () =>
      ctx.navigate(swarmId ? `/board/${encodeURIComponent(swarmId)}` : "/board"),
    );

    inspector.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el("span", { class: "caps" }, describeAgentRole(node.role)),
        renderStatusCode(node.statusBadge, node.isLive),
      ),
      el("h2", { class: "text-16 mono mt-6" }, node.displayName),
      el(
        "div",
        { class: "inline-bar mt-4" },
        renderStatusCode(describeHealthBadge(node.healthBadge)),
        el("span", { class: "tag-chip" }, node.harness || "—"),
        node.model ? el("span", { class: "tag-chip" }, node.model) : null,
      ),
      el("div", { class: "swarm-map-action-grid mt-8" }, diffBtn, agentsBtn, boardBtn),
      el(
        "dl",
        { class: "kv-grid mt-8" },
        el("dt", undefined, "足迹轮数 / 错误"),
        el("dd", { class: "mono" }, `turns=${node.ageTurns ?? "—"} · err=${node.errorStreak ?? "—"}`),
        el("dt", undefined, "压缩 / 占用率"),
        el("dd", { class: "mono" }, `cmp=${node.compactCount ?? "—"} · fill=${formatPercent(node.fillRatio)}`),
        el("dt", undefined, "算力节点"),
        el("dd", { class: "mono" }, node.nodeId || "local"),
        el("dt", undefined, "工作树分支"),
        el("dd", { class: "mono" }, node.worktreeBranch || node.workspace || "—"),
        el("dt", undefined, "工作树变更"),
        el(
          "dd",
          { class: "mono" },
          node.worktreeDiffError ? `错误：${node.worktreeDiffError}` : formatWorktreeDiff(node.worktreeDiff),
        ),
        el("dt", undefined, "派生父级"),
        el("dd", { class: "mono" }, `${node.parentName || "human"} (depth=${node.depth})`),
      ),
    );
  };

  const renderClusterNodeInspector = (node: ClusterTopologyNode) => {
    if (node.nodeType === "swarm" && node.swarmId) {
      const sid = node.swarmId;
      const drillBtn = el(
        "button",
        { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "drill-swarm" },
        "下钻 Agent 协作图谱",
      );
      drillBtn.addEventListener("click", () => {
        mode = "agents";
        selectedNodeId = null;
        selectedEdgeId = null;
        void ctx.selectSwarm(sid);
        rebuild();
      });

      const boardBtn = el("button", { type: "button", class: "btn btn-sm" }, "进入主对话");
      boardBtn.addEventListener("click", () => ctx.navigate(`/board/${encodeURIComponent(sid)}`));

      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, "SWARM"),
          renderStatusCode(
            { code: node.statusCode, label: node.statusCode, tone: node.statusTone },
            node.isLive,
          ),
        ),
        el("h2", { class: "text-16 mt-6" }, node.displayName),
        el("div", { class: "muted text-12 mt-2" }, node.subtitle),
        el("div", { class: "inline-bar mt-6" }, renderIdChip(sid)),
        el("div", { class: "swarm-map-action-grid mt-8" }, drillBtn, boardBtn),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "成员活跃态"),
          el("dd", { class: "mono" }, `${node.workingAgents ?? 0}W · ${node.waitingAgents ?? 0}◷ / ${node.totalAgents ?? 0}`),
          el("dt", undefined, "盲评 / 升级"),
          el("dd", { class: "mono" }, `${node.debateCount ?? 0} 盲评 · ${node.pendingEscalations ?? 0} 升级`),
        ),
      );
      return;
    }

    if (node.nodeType === "harness") {
      const goNodes = el("button", { type: "button", class: "btn btn-sm" }, "查看节点算力池 →");
      goNodes.addEventListener("click", () => ctx.navigate("/nodes"));
      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, "HARNESS"),
          renderStatusCode(
            { code: node.statusCode, label: node.statusCode, tone: node.statusTone },
            node.isLive,
          ),
        ),
        el("h2", { class: "text-16 mono mt-6" }, node.displayName),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "所属节点"),
          el("dd", { class: "mono" }, node.nodeId || "local"),
          el("dt", undefined, "版本 / 模型数"),
          el("dd", { class: "mono" }, `${node.version || "—"} · ${node.modelCount ?? 0} models`),
          el("dt", undefined, "原生能力"),
          el("dd", { class: "mono" }, `fork=${String(Boolean(node.nativeFork))} · steer=${String(Boolean(node.nativeSteer))}`),
          el("dt", undefined, "承载成员"),
          el("dd", { class: "mono" }, `${node.hostedAgentCount ?? 0} agents`),
        ),
      );
      if (!node.available && node.unavailableReason) {
        inspector.appendChild(
          el("div", { class: "modal-error mt-6" }, `不可用原因：${node.unavailableReason}`),
        );
      }
      inspector.appendChild(el("div", { class: "inline-bar mt-8" }, goNodes));
      return;
    }

    const goBtn = el(
      "button",
      { type: "button", class: "btn btn-sm" },
      node.nodeType === "room" ? "进入会议室 →" : "查看节点详情 →",
    );
    goBtn.addEventListener("click", () =>
      ctx.navigate(
        node.nodeType === "room"
          ? `/rooms/${encodeURIComponent(node.entityId)}`
          : `/nodes/${encodeURIComponent(node.entityId)}`,
      ),
    );
    inspector.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el("span", { class: "caps" }, node.nodeType.toUpperCase()),
        renderStatusCode({ code: node.statusCode, label: node.statusCode, tone: node.statusTone }, node.isLive),
      ),
      el("h2", { class: "text-16 mt-6" }, node.displayName),
      el("div", { class: "muted text-12 mt-4" }, node.subtitle),
      el("div", { class: "inline-bar mt-8" }, goBtn),
    );
  };

  const renderEdgeInspector = (edge: AnyGraphEdge) => {
    const srcNode = currentGraph.nodes.find((n) => n.id === edge.source);
    const dstNode = currentGraph.nodes.find((n) => n.id === edge.target);
    const srcName = srcNode?.displayName || edge.source;
    const dstName = dstNode?.displayName || edge.target;

    if (currentGraph.kind === "swarm-agents") {
      const e = edge as SwarmAgentEdge;
      inspector.append(
        el("span", { class: "caps" }, "INTERACTION EDGE"),
        el("div", { class: "fw-600 mt-6" }, `${srcName} ${e.bidirectional ? "↔" : "→"} ${dstName}`),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "类型"),
          el("dd", { class: "mono" }, e.kind),
          el("dt", undefined, "累计消息"),
          el("dd", { class: "mono" }, `${e.count} 条`),
          el("dt", undefined, "频道"),
          el("dd", { class: "mono" }, e.channels.join(", ") || "—"),
          el("dt", undefined, "最近序号 / 时间"),
          el("dd", { class: "mono" }, e.lastSeq > 0 ? `#${e.lastSeq} · ${formatClockTime(e.lastTimestampMs)}` : "—"),
        ),
      );
      if (e.lastSnippet) {
        inspector.appendChild(
          el(
            "div",
            { class: "swarm-map-snippet mt-8" },
            el("div", { class: "caps" }, "最新消息摘要"),
            el("div", { class: "mt-4 text-12" }, e.lastSnippet),
          ),
        );
      }
      return;
    }

    const e = edge as ClusterTopologyEdge;
    inspector.append(
      el("span", { class: "caps" }, "TOPOLOGY EDGE"),
      el("div", { class: "fw-600 mt-6" }, `${srcName} → ${dstName}`),
      el(
        "dl",
        { class: "kv-grid mt-8" },
        el("dt", undefined, "关系类型"),
        el("dd", { class: "mono" }, e.kind),
        el("dt", undefined, "摘要"),
        el("dd", undefined, e.label),
      ),
    );
  };

  const renderInspector = () => {
    clearChildren(inspector);
    const hitNode = selectedNodeId
      ? currentGraph.nodes.find((n) => n.id === selectedNodeId)
      : undefined;
    const hitEdge = !hitNode && selectedEdgeId
      ? currentGraph.edges.find((e) => e.id === selectedEdgeId)
      : undefined;

    if (hitNode) {
      if (currentGraph.kind === "swarm-agents") {
        renderSwarmNodeInspector(hitNode as SwarmAgentNode);
      } else {
        renderClusterNodeInspector(hitNode as ClusterTopologyNode);
      }
      return;
    }
    if (hitEdge) {
      renderEdgeInspector(hitEdge);
      return;
    }

    inspector.append(
      el("span", { class: "caps" }, mode === "agents" ? "SWARM GRAPH INSPECTOR" : "CLUSTER TOPOLOGY"),
      el(
        "div",
        { class: "muted text-12 mt-6" },
        mode === "agents"
          ? "点击任意 Agent 节点查看 ContextFootprint、工作树分支与只读 Diff；点击连线查看互动详情。"
          : "点击任意节点、Harness 或 Swarm 查看详情；双击 Swarm 卡片直接下钻该蜂群 Agent 协作图谱。",
      ),
    );

    const list = el("div", { class: "form-stack mt-8" });
    const items = currentGraph.nodes.filter((n) =>
      currentGraph.kind === "swarm-agents" ? n.nodeType === "agent" : n.nodeType === "swarm",
    );
    for (const item of items) {
      const btn = el(
        "button",
        { type: "button", class: "chat-conv-item" },
        el("span", { class: "mono fw-500" }, item.displayName),
        el(
          "span",
          { class: "mono muted text-11" },
          currentGraph.kind === "swarm-agents"
            ? (item as SwarmAgentNode).statusBadge.code
            : (item as ClusterTopologyNode).statusCode,
        ),
      );
      btn.addEventListener("click", () => {
        selectedNodeId = item.id;
        selectedEdgeId = null;
        graphHandle.update(currentGraph, { selectedNodeId, selectedEdgeId: null });
        renderInspector();
      });
      list.appendChild(btn);
    }
    if (items.length > 0) {
      inspector.append(
        el("div", { class: "caps mt-8" }, mode === "agents" ? `AGENTS · ${items.length}` : `SWARMS · ${items.length}`),
        list,
      );
    }
  };

  const graphHandle: SwarmGraphHandle = mountSwarmGraph(canvasHost, currentGraph, {
    emptyMessage: "暂无可渲染的蜂群或节点拓扑，请先在总览创建蜂群或检查连接。",
    onSelectNode: (node: AnyGraphNode | null) => {
      selectedNodeId = node?.id ?? null;
      selectedEdgeId = null;
      renderInspector();
    },
    onDoubleClickNode: (node: AnyGraphNode) => {
      if (currentGraph.kind === "cluster-topology" && node.nodeType === "swarm") {
        const sid = (node as ClusterTopologyNode).swarmId;
        if (sid) {
          mode = "agents";
          selectedNodeId = null;
          selectedEdgeId = null;
          void ctx.selectSwarm(sid);
          rebuild();
        }
      } else if (currentGraph.kind === "swarm-agents" && node.nodeType === "agent") {
        const detail = ctx.store.get().swarmDetail;
        const ag = detail?.agents.find((a) => a.id === node.id);
        if (detail && ag) openAgentDiffDrawer(ctx, detail.swarm.id, ag);
      }
    },
    onSelectEdge: (edge: AnyGraphEdge | null) => {
      selectedEdgeId = edge?.id ?? null;
      selectedNodeId = null;
      renderInspector();
    },
  });

  const rebuild = () => {
    currentGraph = buildCurrentGraph();
    renderModeTabs();
    renderSubControls();
    renderStats();
    graphHandle.update(currentGraph, { selectedNodeId, selectedEdgeId });
    renderInspector();
  };

  rebuild();

  return {
    update: rebuild,
    destroy: () => {
      graphHandle.destroy();
    },
  };
}
