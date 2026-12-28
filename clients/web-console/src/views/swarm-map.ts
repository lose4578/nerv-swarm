// 蜂群图谱主视图（/map 全局蜂群星图 & /map/:swarmId 蜂群内 Agent 协作图谱）。
// 100% 真实数据驱动：星图直读 ConsoleState，群内图自动拉取历史消息并订阅 TailScope 实时增量刷新。

import { create } from "@bufbuild/protobuf";
import {
  ChannelKind,
  formatScopeRef,
  ScopeKind,
  StreamKeySchema,
  type Agent,
  type BoardMessage,
  type StreamKey,
} from "@nerv/sdk-ts";
import {
  buildInterSwarmGraph,
  buildSwarmAgentGraph,
  describeAgentState,
  formatClockTime,
  formatId,
  mergeBoardMessages,
  mergeSwarmAgentsIntoState,
  NODE_STATE_SEMANTICS,
  NODE_TRACK_LABELS,
  peerFromDmChannel,
  resolveSwarmDisplayName,
  resolveSwarmStopLock,
  resolveSwarmSubtitle,
  REVOCATION_PHASE_SEMANTICS,
  STOP_PHASE_SEMANTICS,
  type InterSwarmEdge,
  type InterSwarmGraph,
  type InterSwarmNode,
  type SwarmAgentEdge,
  type SwarmAgentGraph,
  type SwarmAgentLayoutMode,
  type SwarmAgentNode,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { renderIdChip, renderStatusCode } from "../components/primitives";
import {
  mountSwarmGraph,
  type AnyGraphEdge,
  type AnyGraphNode,
  type SwarmGraphHandle,
} from "../components/swarm-graph";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openAgentDetailDrawer, openSpawnAgentDrawer } from "./agents";
import { openNodeDetailDrawer } from "./nodes";
import { openCreateSwarmDrawer } from "./overview";

export interface SwarmMapViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

/** 渲染单条 Agent 协作边详情（供 /map/:swarmId 与对话页 Agent 图谱标签共用）。 */
export function renderSwarmEdgeInspector(
  target: HTMLElement,
  edge: SwarmAgentEdge,
  graph: SwarmAgentGraph,
): void {
  clearChildren(target);
  const srcNode = graph.nodes.find((n) => n.id === edge.source);
  const dstNode = graph.nodes.find((n) => n.id === edge.target);
  const srcName = srcNode?.displayName || edge.source;
  const dstName = dstNode?.displayName || edge.target;
  const kindLabel =
    edge.kind === "dm"
      ? "私信通道 (DM)"
      : edge.kind === "mention"
        ? "公开 / 频道互动"
        : "指挥结构基准线";

  const timeStr =
    edge.lastTimestampMs !== undefined
      ? formatClockTime({
          seconds: BigInt(Math.floor(edge.lastTimestampMs / 1000)),
          nanos: 0,
        } as never)
      : "—";

  const directionDesc = edge.bidirectional
    ? `${srcName} → ${dstName}（${edge.forwardCount} 条） · ${dstName} → ${srcName}（${edge.reverseCount} 条）`
    : `${srcName} → ${dstName}`;

  target.append(
    el(
      "div",
      { class: "inline-bar row-between" },
      el("span", { class: "caps" }, "COLLABORATION EDGE"),
      renderStatusCode({
        code: edge.kind.toUpperCase(),
        label: kindLabel,
        tone: edge.kind === "dm" ? "info" : edge.recentActive ? "signal" : "neutral",
        needsHuman: false,
        live: edge.recentActive,
      }),
    ),
    el("div", { class: "fw-600 mt-6" }, `${srcName} ${edge.bidirectional ? "↔" : "→"} ${dstName}`),
    el("div", { class: "muted text-11 mt-2" }, directionDesc),
    el(
      "dl",
      { class: "kv-grid mt-8" },
      el("dt", undefined, "互动类型"),
      el("dd", undefined, kindLabel),
      el("dt", undefined, "累计消息"),
      el("dd", { class: "mono" }, edge.count > 0 ? `${edge.count} 条` : "0 条（基准结构线）"),
      el("dt", undefined, "活跃频道"),
      el("dd", { class: "mono" }, edge.channels.length > 0 ? edge.channels.join(" · ") : "—"),
      el("dt", undefined, "最近序号 / 时间"),
      el(
        "dd",
        { class: "mono" },
        edge.lastSeq > 0n ? `#${edge.lastSeq.toString()} · ${timeStr}` : timeStr,
      ),
    ),
  );
  if (edge.lastSnippet) {
    target.appendChild(
      el(
        "div",
        { class: "swarm-map-snippet mt-8" },
        el("div", { class: "caps" }, "最新消息摘要"),
        el("div", { class: "mt-4 text-12" }, edge.lastSnippet),
      ),
    );
  }
}

/** 挂载 /map 蜂群间全局星图视图。 */
function mountInterSwarmStarMap(container: HTMLElement, ctx: AppContext): SwarmMapViewHandle {
  let showNodes = true;
  let showRooms = true;
  let showFederation = true;
  let showStopped = true;
  let selectedNodeId: string | null = null;
  let selectedEdgeId: string | null = null;
  let currentGraph: InterSwarmGraph = buildInterSwarmGraph(ctx.store.get(), {
    showNodes,
    showRooms,
    showFederation,
    showStopped,
  });

  const wrapper = el("div", { class: "swarm-map-shell", "data-map-view": "inter-swarm" });
  const topbar = el("div", { class: "swarm-map-header" });
  const statsBar = el("div", { class: "swarm-map-stats mono" });
  const togglesBar = el("div", { class: "inline-bar swarm-map-toggles" });
  const actionsBar = el("div", { class: "inline-bar" });
  const bodyGrid = el("div", { class: "swarm-map-body" });
  const canvasHost = el("div", { class: "swarm-map-canvas" });
  const inspector = el("aside", { class: "swarm-map-inspector", "data-map-inspector": "true" });

  const makeToggle = (
    key: string,
    label: string,
    initial: boolean,
    onChange: (checked: boolean) => void,
  ) => {
    const input = el("input", {
      type: "checkbox",
      checked: initial,
      "data-map-toggle": key,
    }) as HTMLInputElement;
    input.checked = initial;
    input.addEventListener("change", () => {
      onChange(input.checked);
      rebuild();
    });
    return el("label", { class: "swarm-map-toggle" }, input, label);
  };

  togglesBar.append(
    makeToggle("nodes", "物理节点", showNodes, (v) => {
      showNodes = v;
    }),
    makeToggle("rooms", "跨群会议室", showRooms, (v) => {
      showRooms = v;
    }),
    makeToggle("federation", "联邦对等体", showFederation, (v) => {
      showFederation = v;
    }),
    makeToggle("stopped", "显示已停止", showStopped, (v) => {
      showStopped = v;
    }),
  );

  const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新");
  refreshBtn.addEventListener("click", () => void ctx.refreshAll());

  const newSwarmBtn = el("button", { type: "button", class: "btn btn-primary btn-sm" }, icon("plus", 13), "新建 Swarm");
  newSwarmBtn.addEventListener("click", () => openCreateSwarmDrawer(ctx));

  actionsBar.append(refreshBtn, newSwarmBtn);

  topbar.append(
    el(
      "div",
      { class: "swarm-map-title-group" },
      el("h1", { class: "view-title" }, "蜂群星图"),
      statsBar,
    ),
    el("div", { class: "swarm-map-controls" }, togglesBar, actionsBar),
  );

  bodyGrid.append(canvasHost, inspector);
  wrapper.append(topbar, bodyGrid);
  clearChildren(container);
  container.appendChild(wrapper);

  const renderStats = () => {
    const s = currentGraph.stats;
    const parts = [
      `${s.projectCount} 项目`,
      `${s.swarmCount} 蜂群`,
      `${s.nodeCount} 节点`,
      `${s.roomCount} 会议室`,
    ];
    if (s.crossSwarmRoomCount > 0) parts.push(`${s.crossSwarmRoomCount} 跨群协作`);
    if (s.peerCount > 0) parts.push(`${s.peerCount} 联邦对端`);
    if (s.hiddenStoppedSwarmCount > 0) parts.push(`已隐藏 ${s.hiddenStoppedSwarmCount} 停机群`);
    statsBar.textContent = parts.join(" · ");
  };

  const renderInspector = () => {
    clearChildren(inspector);
    const st = ctx.store.get();

    const selectedNode = selectedNodeId
      ? currentGraph.nodes.find((n) => n.id === selectedNodeId)
      : undefined;
    const selectedEdge = !selectedNode && selectedEdgeId
      ? currentGraph.edges.find((e) => e.id === selectedEdgeId)
      : undefined;

    if (selectedNode) {
      renderSelectedInterNode(selectedNode);
      return;
    }

    if (selectedEdge) {
      renderSelectedInterEdge(selectedEdge);
      return;
    }

    // 默认未选中态：展示星图快览与直达列表
    inspector.append(
      el("div", { class: "caps" }, "STAR MAP OVERVIEW"),
      el(
        "div",
        { class: "muted text-12 mt-6" },
        "点击任意 Swarm、物理节点、会议室或连线查看详情；双击 Swarm 卡片直接下钻内部 Agent 协作图谱。",
      ),
    );

    const swarms = currentGraph.nodes.filter((n) => n.nodeType === "swarm");
    if (swarms.length > 0) {
      const list = el("div", { class: "form-stack mt-8" });
      for (const sw of swarms) {
        const drillBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-ghost btn-sm",
            "data-map-quick-drill": sw.entityId,
          },
          "图谱 →",
        );
        drillBtn.addEventListener("click", (ev) => {
          ev.stopPropagation();
          ctx.navigate(`/map/${encodeURIComponent(sw.entityId)}`);
        });

        const row = el(
          "div",
          { class: "swarm-map-list-row" },
          el(
            "button",
            { type: "button", class: "swarm-map-list-main" },
            el("span", { class: "fw-600" }, sw.displayName),
            el("span", { class: "mono muted text-11" }, `${sw.aliveAgents ?? 0}/${sw.totalAgents ?? 0} 存活 · ${sw.statusCode}`),
          ),
          drillBtn,
        );
        row.firstChild?.addEventListener("click", () => {
          selectedNodeId = sw.id;
          selectedEdgeId = null;
          graphHandle.update(currentGraph, { selectedNodeId, selectedEdgeId: null });
          renderInspector();
        });
        list.appendChild(row);
      }
      inspector.append(el("div", { class: "caps mt-8" }, `SWARMS · ${swarms.length}`), list);
    }

    const crossRooms = currentGraph.nodes.filter(
      (n) => n.nodeType === "room" && (n.connectedSwarmIds?.length ?? 0) >= 2,
    );
    if (crossRooms.length > 0) {
      const roomList = el("div", { class: "form-stack mt-6" });
      for (const rm of crossRooms) {
        const btn = el(
          "button",
          { type: "button", class: "chat-conv-item" },
          el("span", { class: "fw-500" }, rm.displayName),
          el("span", { class: "mono muted text-11" }, `${rm.connectedSwarmIds?.length ?? 0} 蜂群`),
        );
        btn.addEventListener("click", () => ctx.navigate(`/rooms/${encodeURIComponent(rm.entityId)}`));
        roomList.appendChild(btn);
      }
      inspector.append(
        el("div", { class: "caps mt-8" }, `跨群协作会议室 · ${crossRooms.length}`),
        roomList,
      );
    }

    if (swarms.length === 0 && st.nodes.length === 0) {
      inspector.appendChild(
        el("div", { class: "muted text-12 mt-8" }, "当前暂无蜂群与节点数据，点击右上角「新建 Swarm」开始编排。"),
      );
    }
  };

  const renderSelectedInterNode = (node: InterSwarmNode) => {
    const st = ctx.store.get();

    if (node.nodeType === "swarm") {
      const swarmId = node.entityId;
      const stopLock = resolveSwarmStopLock(swarmId, st);
      const isStopped = Boolean(stopLock && stopLock.stopEpoch > 0n);
      const swarmAgents = st.agents.filter((a) => a.swarmId === swarmId);
      const connectedRooms = currentGraph.nodes.filter(
        (n) => n.nodeType === "room" && (n.connectedSwarmIds ?? []).includes(swarmId),
      );

      const drillBtn = el(
        "button",
        { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "drill-swarm" },
        "查看内部 Agent 图谱",
      );
      drillBtn.addEventListener("click", () => ctx.navigate(`/map/${encodeURIComponent(swarmId)}`));

      const chatBtn = el(
        "button",
        { type: "button", class: "btn btn-sm", "data-map-action": "open-chat" },
        "进入主对话",
      );
      chatBtn.addEventListener("click", () => ctx.navigate(`/chat/${encodeURIComponent(swarmId)}`));

      const spawnBtn = el(
        "button",
        {
          type: "button",
          class: "btn btn-sm",
          disabled: isStopped,
          "data-map-action": "spawn-agent",
        },
        "+ 拉起 Agent",
      ) as HTMLButtonElement;
      spawnBtn.disabled = isStopped;
      spawnBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, swarmId));

      const stopBtn = el(
        "button",
        {
          type: "button",
          class: isStopped ? "btn btn-signal btn-sm" : "btn btn-danger btn-sm",
          "data-map-action": "stop-swarm",
        },
        isStopped ? "恢复运行" : "急停 STOP",
      );
      stopBtn.addEventListener("click", () => ctx.openStopGate({ kind: "swarm", targetId: swarmId }));

      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, "SWARM"),
          renderStatusCode({
            code: node.statusCode,
            label: node.statusCode,
            tone: node.statusTone,
            needsHuman: node.statusTone === "signal",
            live: node.isLive,
          }),
        ),
        el("h2", { class: "text-16 mt-6" }, node.displayName),
      );
      if (node.subtitle) {
        inspector.appendChild(el("div", { class: "fg2 text-12 mt-2" }, node.subtitle));
      }
      inspector.append(
        el(
          "div",
          { class: "inline-bar mt-6" },
          el("span", { class: "muted text-11" }, "Swarm ID"),
          renderIdChip(swarmId, () => ctx.pushToast({ title: "已复制 Swarm ID", detail: swarmId, tone: "neutral" })),
        ),
        el("div", { class: "swarm-map-action-grid mt-8" }, drillBtn, chatBtn, spawnBtn, stopBtn),
      );

      // 分布节点
      const nodeEntries: Array<{ nodeId: string; tag: string }> = [];
      if (node.homeNodeId) {
        const wCount = node.workerNodeCounts?.[node.homeNodeId] ?? 0;
        nodeEntries.push({
          nodeId: node.homeNodeId,
          tag: wCount > 0 ? `HOME · ${wCount} agents` : "HOME",
        });
      }
      for (const [nid, cnt] of Object.entries(node.workerNodeCounts ?? {})) {
        if (nid === node.homeNodeId) continue;
        nodeEntries.push({ nodeId: nid, tag: `${cnt} agents` });
      }
      if (nodeEntries.length > 0) {
        const nodeList = el("div", { class: "form-stack mt-6" });
        for (const entry of nodeEntries) {
          const btn = el(
            "button",
            { type: "button", class: "chat-conv-item" },
            el("span", { class: "mono" }, entry.nodeId),
            el("span", { class: "mono muted text-11" }, entry.tag),
          );
          btn.addEventListener("click", () => ctx.navigate(`/nodes/${encodeURIComponent(entry.nodeId)}`));
          nodeList.appendChild(btn);
        }
        inspector.append(el("div", { class: "caps mt-8" }, "分布物理节点"), nodeList);
      }

      // 成员快览
      const memberWrap = el("div", { class: "form-stack mt-6" });
      if (swarmAgents.length === 0) {
        memberWrap.appendChild(el("div", { class: "muted text-12" }, "暂无 Agent 成员"));
      } else {
        for (const ag of swarmAgents) {
          const row = el(
            "button",
            { type: "button", class: "chat-conv-item" },
            el("span", { class: "mono" }, `${ag.name || formatId(ag.agentId)} · ${ag.role}`),
            renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
          );
          row.addEventListener("click", () => openAgentDetailDrawer(ctx, ag));
          memberWrap.appendChild(row);
        }
      }
      inspector.append(
        el("div", { class: "caps mt-8" }, `成员快览 · ${node.aliveAgents ?? 0}/${node.totalAgents ?? 0} 存活`),
        memberWrap,
      );

      // 参与的会议室
      if (connectedRooms.length > 0) {
        const roomWrap = el("div", { class: "form-stack mt-6" });
        for (const rm of connectedRooms) {
          const btn = el(
            "button",
            { type: "button", class: "chat-conv-item" },
            el("span", undefined, rm.displayName),
            el("span", { class: "mono muted text-11" }, rm.roomKindLabel || "会议室"),
          );
          btn.addEventListener("click", () => ctx.navigate(`/rooms/${encodeURIComponent(rm.entityId)}`));
          roomWrap.appendChild(btn);
        }
        inspector.append(el("div", { class: "caps mt-8" }, `参与会议室 · ${connectedRooms.length}`), roomWrap);
      }
      return;
    }

    if (node.nodeType === "node") {
      const realNode = st.nodes.find((n) => n.nodeId === node.entityId);
      const navBtn = el(
        "button",
        { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "open-node" },
        "跳转节点详情",
      );
      navBtn.addEventListener("click", () => ctx.navigate(`/nodes/${encodeURIComponent(node.entityId)}`));

      const drawerBtn = realNode
        ? (() => {
            const b = el("button", { type: "button", class: "btn btn-sm" }, "打开节点抽屉");
            b.addEventListener("click", () => openNodeDetailDrawer(ctx, realNode));
            return b;
          })()
        : null;

      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, "PHYSICAL NODE"),
          realNode
            ? renderStatusCode(NODE_STATE_SEMANTICS[realNode.state])
            : el("span", { class: "mono muted" }, node.statusCode),
        ),
        el("h2", { class: "text-16 mono mt-6" }, node.displayName),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "轨道"),
          el("dd", { class: "mono" }, realNode ? NODE_TRACK_LABELS[realNode.track] : node.trackLabel || "—"),
          el("dt", undefined, "连通 / RTT"),
          el(
            "dd",
            { class: "mono" },
            node.latencyMs && node.latencyMs > 0
              ? `${node.latencyMs}ms`
              : node.relayRegion
                ? `relay:${node.relayRegion}`
                : node.online
                  ? "在线"
                  : "离线",
          ),
          el("dt", undefined, "承载负载"),
          el("dd", { class: "mono" }, `${node.hostedSwarmCount ?? 0} 蜂群 · ${node.hostedAgentCount ?? 0} Agents`),
          el("dt", undefined, "已装驱动"),
          el("dd", { class: "mono" }, `${node.harnessCount ?? 0} harness`),
        ),
        el("div", { class: "inline-bar mt-8" }, navBtn, drawerBtn),
      );
      return;
    }

    if (node.nodeType === "room") {
      const goRoomBtn = el(
        "button",
        { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "open-room" },
        "进入会议室",
      );
      goRoomBtn.addEventListener("click", () => ctx.navigate(`/rooms/${encodeURIComponent(node.entityId)}`));

      const swarmLinks = el("div", { class: "form-stack mt-6" });
      for (const sid of node.connectedSwarmIds ?? []) {
        const btn = el(
          "button",
          { type: "button", class: "chat-conv-item" },
          el("span", undefined, resolveSwarmDisplayName(sid, st)),
          el("span", { class: "mono muted text-11" }, "查看图谱 →"),
        );
        btn.addEventListener("click", () => ctx.navigate(`/map/${encodeURIComponent(sid)}`));
        swarmLinks.appendChild(btn);
      }

      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, "COLLAB ROOM"),
          renderStatusCode({
            code: node.statusCode,
            label: node.roomKindLabel || "会议室",
            tone: node.statusTone,
            needsHuman: false,
            live: node.isLive,
          }),
        ),
        el("h2", { class: "text-16 mt-6" }, node.displayName),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "模式"),
          el("dd", undefined, node.roomKindLabel || "—"),
          el("dt", undefined, "参与成员"),
          el("dd", { class: "mono" }, `${node.participantCount ?? 0} 人`),
          el("dt", undefined, "状态"),
          el("dd", undefined, node.roomClosed ? "已关闭归档" : "进行中"),
        ),
        el("div", { class: "inline-bar mt-8" }, goRoomBtn),
      );
      if ((node.connectedSwarmIds?.length ?? 0) > 0) {
        inspector.appendChild(
          el("div", { class: "mt-8" }, el("div", { class: "caps" }, "关联蜂群"), swarmLinks),
        );
      }
      return;
    }

    // Federation Peer
    const goFedBtn = el(
      "button",
      { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "open-federation" },
      "前往联邦治理",
    );
    goFedBtn.addEventListener("click", () => ctx.navigate("/governance/peers"));

    const peerSem =
      node.revocationPhase !== undefined
        ? REVOCATION_PHASE_SEMANTICS[node.revocationPhase]
        : undefined;

    inspector.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el("span", { class: "caps" }, "FEDERATION PEER"),
        peerSem ? renderStatusCode(peerSem) : el("span", { class: "mono muted" }, node.statusCode),
      ),
      el("h2", { class: "text-16 mono mt-6" }, node.displayName),
      el(
        "dl",
        { class: "kv-grid mt-8" },
        el("dt", undefined, "Authority ID"),
        el("dd", { class: "mono" }, node.peerAuthorityId || "—"),
        el("dt", undefined, "Auth Epoch"),
        el("dd", { class: "mono" }, `#${(node.authEpoch ?? 0n).toString()}`),
        el("dt", undefined, "关联委托"),
        el("dd", { class: "mono" }, `${node.delegationCount ?? 0} 条`),
      ),
      el("div", { class: "inline-bar mt-8" }, goFedBtn),
    );
  };

  const renderSelectedInterEdge = (edge: InterSwarmEdge) => {
    const src = currentGraph.nodes.find((n) => n.id === edge.source);
    const dst = currentGraph.nodes.find((n) => n.id === edge.target);
    const kindText =
      edge.kind === "swarm_home"
        ? "Swarm HOME 权威主节点"
        : edge.kind === "swarm_worker_node"
          ? "跨机 Worker 落点分布"
          : edge.kind === "room_link"
            ? edge.crossSwarm
              ? "跨群协作会议室连接"
              : "会议室关联"
            : edge.kind === "node_topology"
              ? "物理节点网格链路"
              : "联邦对等委托";

    inspector.append(
      el("div", { class: "caps" }, "TOPOLOGY LINK"),
      el("div", { class: "fw-600 mt-6" }, `${src?.displayName || edge.source} ↔ ${dst?.displayName || edge.target}`),
      el(
        "dl",
        { class: "kv-grid mt-8" },
        el("dt", undefined, "关系类型"),
        el("dd", undefined, kindText),
        el("dt", undefined, "标签"),
        el("dd", { class: "mono" }, edge.label || "—"),
        edge.count !== undefined ? el("dt", undefined, "数量") : null,
        edge.count !== undefined ? el("dd", { class: "mono" }, String(edge.count)) : null,
        edge.latencyMs !== undefined ? el("dt", undefined, "实测延迟") : null,
        edge.latencyMs !== undefined ? el("dd", { class: "mono" }, `${edge.latencyMs}ms`) : null,
      ),
    );
  };

  const graphHandle: SwarmGraphHandle = mountSwarmGraph(canvasHost, currentGraph, {
    emptyMessage: "当前集群暂无可见 Swarm 或节点。",
    onSelectNode: (node: AnyGraphNode | null) => {
      selectedNodeId = node?.id ?? null;
      selectedEdgeId = null;
      renderInspector();
    },
    onDoubleClickNode: (node: AnyGraphNode) => {
      if (node.nodeType === "swarm") {
        ctx.navigate(`/map/${encodeURIComponent(node.entityId)}`);
      }
    },
    onSelectEdge: (edge: AnyGraphEdge | null) => {
      selectedEdgeId = edge?.id ?? null;
      selectedNodeId = null;
      renderInspector();
    },
  });

  const rebuild = () => {
    currentGraph = buildInterSwarmGraph(ctx.store.get(), {
      showNodes,
      showRooms,
      showFederation,
      showStopped,
    });
    if (selectedNodeId && !currentGraph.nodes.some((n) => n.id === selectedNodeId)) {
      selectedNodeId = null;
    }
    if (selectedEdgeId && !currentGraph.edges.some((e) => e.id === selectedEdgeId)) {
      selectedEdgeId = null;
    }
    graphHandle.update(currentGraph, { selectedNodeId, selectedEdgeId });
    renderStats();
    renderInspector();
  };

  renderStats();
  renderInspector();

  return {
    update: rebuild,
    destroy: () => graphHandle.destroy(),
  };
}

/** 挂载 /map/:swarmId 蜂群内 Agent 协作图谱视图（历史加载 + TailScope 实时增量刷新）。 */
function mountSwarmAgentMap(
  container: HTMLElement,
  ctx: AppContext,
  swarmId: string,
): SwarmMapViewHandle {
  let layoutMode: SwarmAgentLayoutMode = "hierarchy";
  let includeDead = true;
  let members: Agent[] = ctx.store.get().agents.filter((a) => a.swarmId === swarmId);
  let messages: BoardMessage[] = [];
  let loadedSwarmHomeStream: StreamKey | undefined;
  let loadedScopeRef = "";
  let selectedNodeId: string | null = null;
  let selectedEdgeId: string | null = null;
  let streamAbort: AbortController | null = null;
  let loadEpoch = 0;
  let disposed = false;

  const currentScopeRef = (): string => {
    const st = ctx.store.get();
    const sw = st.swarms.find((s) => s.swarmId === swarmId);
    const homeStream =
      sw?.homeStream ??
      (loadedSwarmHomeStream?.scopeId === swarmId ? loadedSwarmHomeStream : undefined);
    if (homeStream) {
      try {
        return formatScopeRef(homeStream);
      } catch {
        // fallback below
      }
    }
    return formatScopeRef(
      create(StreamKeySchema, {
        authorityId: st.authorityId || "local",
        scopeKind: ScopeKind.SWARM,
        scopeId: swarmId,
        homeEpoch: 1n,
      }),
    );
  };

  let currentGraph: SwarmAgentGraph = buildSwarmAgentGraph(ctx.store.get(), swarmId, messages, {
    layoutMode,
    includeDead,
    agents: members,
  });

  const wrapper = el("div", {
    class: "swarm-map-shell",
    "data-map-view": "swarm-agents",
    "data-map-swarm-id": swarmId,
  });
  const headerSlot = el("div", { class: "swarm-map-header" });
  const bodyGrid = el("div", { class: "swarm-map-body" });
  const canvasHost = el("div", { class: "swarm-map-canvas" });
  const inspector = el("aside", { class: "swarm-map-inspector", "data-map-edge-inspector": "true" });

  bodyGrid.append(canvasHost, inspector);
  wrapper.append(headerSlot, bodyGrid);
  clearChildren(container);
  container.appendChild(wrapper);

  const renderHeader = () => {
    clearChildren(headerSlot);
    const st = ctx.store.get();
    const displayName = resolveSwarmDisplayName(swarmId, st) || swarmId;
    const subtitle = resolveSwarmSubtitle(swarmId, st);
    const stopLock = resolveSwarmStopLock(swarmId, st);
    const isStopped = Boolean(stopLock && stopLock.stopEpoch > 0n);

    const backBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost btn-sm", "data-map-action": "back-star-map" },
      "← 蜂群星图",
    );
    backBtn.addEventListener("click", () => ctx.navigate("/map"));

    const hierBtn = el(
      "button",
      {
        type: "button",
        class: layoutMode === "hierarchy" ? "tab-btn active" : "tab-btn",
        "data-map-layout": "hierarchy",
      },
      "按角色层级",
    );
    hierBtn.addEventListener("click", () => {
      layoutMode = "hierarchy";
      rebuild();
    });

    const byNodeBtn = el(
      "button",
      {
        type: "button",
        class: layoutMode === "by_node" ? "tab-btn active" : "tab-btn",
        "data-map-layout": "by_node",
      },
      "按物理节点分组",
    );
    byNodeBtn.addEventListener("click", () => {
      layoutMode = "by_node";
      rebuild();
    });

    const deadCheck = el("input", {
      type: "checkbox",
      checked: includeDead,
      "data-map-toggle": "dead",
    }) as HTMLInputElement;
    deadCheck.checked = includeDead;
    deadCheck.addEventListener("change", () => {
      includeDead = deadCheck.checked;
      rebuild();
    });

    const spawnBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        disabled: isStopped,
        "data-map-action": "spawn-agent",
      },
      "+ 拉起 Agent",
    ) as HTMLButtonElement;
    spawnBtn.disabled = isStopped;
    spawnBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, swarmId));

    const chatBtn = el(
      "button",
      { type: "button", class: "btn btn-primary btn-sm", "data-map-action": "open-chat" },
      "进入主对话",
    );
    chatBtn.addEventListener("click", () => ctx.navigate(`/chat/${encodeURIComponent(swarmId)}`));

    headerSlot.append(
      el(
        "div",
        { class: "swarm-map-title-group" },
        el(
          "div",
          { class: "inline-bar" },
          backBtn,
          el("span", { class: "breadcrumb-sep" }, "▸"),
          el("strong", { class: "text-14" }, displayName),
          renderIdChip(swarmId, () => ctx.pushToast({ title: "已复制 Swarm ID", detail: swarmId, tone: "neutral" })),
          isStopped && stopLock
            ? renderStatusCode({
                ...STOP_PHASE_SEMANTICS[stopLock.phase],
                code: `${STOP_PHASE_SEMANTICS[stopLock.phase].code} · e#${stopLock.stopEpoch.toString()}`,
              })
            : null,
        ),
        subtitle ? el("div", { class: "muted text-11" }, subtitle) : null,
      ),
      el(
        "div",
        { class: "swarm-map-controls" },
        el("div", { class: "tabs" }, hierBtn, byNodeBtn),
        el("label", { class: "swarm-map-toggle" }, deadCheck, "显示已停用"),
        spawnBtn,
        chatBtn,
      ),
    );
  };

  const renderInspector = () => {
    clearChildren(inspector);
    const selectedEdge = selectedEdgeId
      ? currentGraph.edges.find((e) => e.id === selectedEdgeId)
      : undefined;
    if (selectedEdge) {
      renderSwarmEdgeInspector(inspector, selectedEdge, currentGraph);
      return;
    }

    const selectedNode = selectedNodeId
      ? currentGraph.nodes.find((n) => n.id === selectedNodeId)
      : undefined;
    if (selectedNode) {
      inspector.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el("span", { class: "caps" }, selectedNode.nodeType === "owner" ? "OWNER" : "AGENT"),
          renderStatusCode(selectedNode.statusBadge),
        ),
        el("h2", { class: "text-16 mt-6" }, selectedNode.displayName),
        el(
          "dl",
          { class: "kv-grid mt-8" },
          el("dt", undefined, "角色"),
          el("dd", { class: "mono" }, selectedNode.role),
          selectedNode.nodeId ? el("dt", undefined, "节点") : null,
          selectedNode.nodeId ? el("dd", { class: "mono" }, selectedNode.nodeId) : null,
          selectedNode.harness || selectedNode.model ? el("dt", undefined, "驱动 / 模型") : null,
          selectedNode.harness || selectedNode.model
            ? el("dd", { class: "mono" }, `${selectedNode.harness || "—"} / ${selectedNode.model || "default"}`)
            : null,
          selectedNode.workDir ? el("dt", undefined, "工作区") : null,
          selectedNode.workDir ? el("dd", { class: "mono" }, selectedNode.workDir) : null,
          selectedNode.nodeType === "agent" ? el("dt", undefined, "静默态") : null,
          selectedNode.nodeType === "agent" ? el("dd", undefined, selectedNode.quiesceLabel) : null,
        ),
      );
      if (selectedNode.agentId) {
        const hit = members.find((a) => a.agentId === selectedNode.agentId);
        if (hit) {
          const detailBtn = el("button", { type: "button", class: "btn btn-primary btn-sm mt-8" }, "打开 Agent 诊断抽屉");
          detailBtn.addEventListener("click", () => openAgentDetailDrawer(ctx, hit));
          inspector.appendChild(detailBtn);
        }
      }
      return;
    }

    const s = currentGraph.stats;
    inspector.append(
      el("div", { class: "caps" }, "SWARM COLLABORATION SUMMARY"),
      el(
        "dl",
        { class: "kv-grid mt-8" },
        el("dt", undefined, "存活 / 总成员"),
        el("dd", { class: "mono" }, `${s.aliveAgents} / ${s.totalAgents}`),
        el("dt", undefined, "运行中 / 阻塞"),
        el("dd", { class: "mono" }, `${s.workingAgents} WORKING · ${s.blockedAgents} BLOCKED`),
        el("dt", undefined, "互动连线"),
        el("dd", { class: "mono" }, `${s.messageEdgeCount} 公开 · ${s.dmEdgeCount} DM`),
        el("dt", undefined, "真实消息数"),
        el("dd", { class: "mono" }, `${messages.length} 条（聚合 ${s.totalInteractions} 次交互）`),
      ),
      el(
        "div",
        { class: "muted text-12 mt-8" },
        "点击任意 Agent 节点直接打开 Explain / L2 实时流 / Steer / Kill 诊断抽屉；点击任意连线查看真实协作消息统计与摘要。",
      ),
    );
  };

  const graphHandle: SwarmGraphHandle = mountSwarmGraph(canvasHost, currentGraph, {
    emptyMessage: "该 Swarm 暂无可见成员。",
    onSelectNode: (node: AnyGraphNode | null) => {
      selectedNodeId = node?.id ?? null;
      selectedEdgeId = null;
      renderInspector();
      if (node && node.nodeType === "agent") {
        const agNode = node as SwarmAgentNode;
        const realAgent =
          members.find((a) => a.agentId === agNode.agentId) ??
          ctx.store.get().agents.find((a) => a.agentId === agNode.agentId);
        if (realAgent) {
          openAgentDetailDrawer(ctx, realAgent);
        }
      }
    },
    onSelectEdge: (edge: AnyGraphEdge | null) => {
      selectedEdgeId = edge?.id ?? null;
      selectedNodeId = null;
      renderInspector();
    },
  });

  const rebuild = () => {
    currentGraph = buildSwarmAgentGraph(ctx.store.get(), swarmId, messages, {
      layoutMode,
      includeDead,
      agents: members,
    });
    if (selectedNodeId && !currentGraph.nodes.some((n) => n.id === selectedNodeId)) {
      selectedNodeId = null;
    }
    if (selectedEdgeId && !currentGraph.edges.some((e) => e.id === selectedEdgeId)) {
      selectedEdgeId = null;
    }
    graphHandle.update(currentGraph, { selectedNodeId, selectedEdgeId });
    renderHeader();
    renderInspector();
  };

  const loadSwarmData = async () => {
    const myEpoch = ++loadEpoch;
    const scope = currentScopeRef();
    loadedScopeRef = scope;
    streamAbort?.abort();
    streamAbort = null;

    let snapshotDone = false;
    const buffered: BoardMessage[] = [];
    const ac = new AbortController();
    streamAbort = ac;

    // 先建 TailScope 实时流缓冲，后拉历史快照，确保零丢帧
    void (async () => {
      try {
        for await (const frame of ctx.clients.stream.tailScope(
          { scopeRef: scope, channel: "", maxBufferItems: 100 },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted || myEpoch !== loadEpoch) break;
          if (frame.frame.case === "message") {
            if (!snapshotDone) {
              buffered.push(frame.frame.value);
            } else {
              messages = mergeBoardMessages(messages, [frame.frame.value]);
              rebuild();
            }
          } else if (frame.frame.case === "agentPresence") {
            const p = frame.frame.value;
            let updatedAgent: Agent | undefined;
            members = members.map((a) => {
              if (a.agentId !== p.agentId) return a;
              updatedAgent = {
                ...a,
                runtimeState: p.runtimeState,
                turnOpen: p.turnOpen,
                quiesceState: p.quiesceState,
                blockedKind: p.blockedKind,
              };
              return updatedAgent;
            });
            if (updatedAgent) {
              const merged = updatedAgent;
              ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, swarmId, [merged]));
            }
            rebuild();
          } else if (frame.frame.case === "missed") {
            if (myEpoch === loadEpoch) void loadSwarmData();
            break;
          }
        }
      } catch {
        // 断流或销毁取消时静默收尾
      }
    })();

    const [snapRes, msgRes, chanRes] = await Promise.all([
      ctx.clients.swarm.getSwarmSnapshot({ swarmId }).catch(() => undefined),
      ctx.clients.collab
        .readMessages({ scopeRef: scope, channel: "", latest: true, limit: 100 })
        .catch(() => undefined),
      ctx.clients.collab.listChannels({ swarmId }).catch(() => undefined),
    ]);
    if (disposed || myEpoch !== loadEpoch) return;

    snapshotDone = true;
    if (snapRes) {
      members = snapRes.agents;
      ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, swarmId, snapRes.agents));
      if (snapRes.swarm?.homeStream) {
        loadedSwarmHomeStream = snapRes.swarm.homeStream;
        const authoritativeScope = currentScopeRef();
        if (authoritativeScope && authoritativeScope !== scope) {
          void loadSwarmData();
          return;
        }
      }
    }

    let initialMsgs: BoardMessage[] = msgRes?.messages ?? [];

    // 若存在真实 DM 频道，并行补拉私信历史以完整呈现 DM 协作边
    const dmChans = (chanRes?.channels ?? []).filter((c) => c.kind === ChannelKind.DM).slice(0, 8);
    if (dmChans.length > 0 && typeof ctx.clients.collab.readDirectMessages === "function") {
      const mySub = ctx.store.get().principal?.subjectId;
      const myOwner = ctx.store.get().principal?.ownerId;
      const peers = Array.from(
        new Set(
          dmChans
            .map(
              (c) =>
                peerFromDmChannel(c.channel, mySub, myOwner) ||
                c.members.find((m) => m !== mySub && m !== myOwner) ||
                "",
            )
            .filter(Boolean),
        ),
      );
      if (peers.length > 0) {
        const dmResults = await Promise.all(
          peers.map((peer) =>
            ctx.clients.collab
              .readDirectMessages({ swarmId, peer, latest: true, limit: 30 })
              .catch(() => undefined),
          ),
        );
        if (disposed || myEpoch !== loadEpoch) return;
        for (const r of dmResults) {
          if (r?.messages?.length) {
            initialMsgs = mergeBoardMessages(initialMsgs, r.messages);
          }
        }
      }
    }

    messages = mergeBoardMessages(initialMsgs, buffered);
    rebuild();
  };

  renderHeader();
  renderInspector();
  void loadSwarmData();

  return {
    update: () => {
      if (disposed) return;
      const st = ctx.store.get();
      const latestScope = currentScopeRef();
      if (latestScope && latestScope !== loadedScopeRef) {
        void loadSwarmData();
        return;
      }
      const storeAgents = st.agents.filter((a) => a.swarmId === swarmId);
      if (storeAgents.length > 0) {
        const storeIds = new Set(storeAgents.map((a) => a.agentId));
        const extra = members.filter((a) => !storeIds.has(a.agentId));
        members = [...storeAgents, ...extra];
      }
      rebuild();
    },
    destroy: () => {
      disposed = true;
      streamAbort?.abort();
      graphHandle.destroy();
    },
  };
}

/** 统一挂载「蜂群图谱」主视图：无 swarmId 展示蜂群间全局星图，有 swarmId 下钻蜂群内 Agent 协作图。 */
export function mountSwarmMapView(
  container: HTMLElement,
  ctx: AppContext,
  swarmId?: string,
): SwarmMapViewHandle {
  const sid = swarmId?.trim() || "";
  if (sid) {
    return mountSwarmAgentMap(container, ctx, sid);
  }
  return mountInterSwarmStarMap(container, ctx);
}
