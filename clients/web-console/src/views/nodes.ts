// 模块 ⑥：多节点集群、确定性拓扑图、能力矩阵与 Mirror Promotion 状态 — RFC-0003 §4.6。

import { NodeLifecycleState, NodeTrack, type Node as NervNode } from "@nerv/sdk-ts";
import { HomeMigrationPhase } from "@nerv/sdk-ts/v1alpha1";
import {
  CAPABILITY_STATUS_SEMANTICS,
  NODE_STATE_SEMANTICS,
  NODE_TRACK_LABELS,
} from "@nerv/ui-core";
import {
  renderEmptyState,
  renderStatusCode,
  renderTcbSignLink,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el, svgEl } from "../dom";

export function openNodeDetailDrawer(ctx: AppContext, node: NervNode): void {
  const st = ctx.store.get();
  const homes = st.swarmHomes.filter((h) => h.homeNodeId === node.nodeId);

  ctx.openDrawer({
    title: node.nodeId,
    badge: NODE_TRACK_LABELS[node.track],
    render: (body) => {
      const cardSlot = el("div");
      const updateState = (
        label: string,
        targetState: NodeLifecycleState,
        opts?: { allowedSwarms?: string[]; resourceOwner?: string; billingPayer?: string },
      ) => {
        const opKey = ctx.makeOpKey(node.nodeId);
        void ctx
          .executeOp(label, opKey, () =>
            ctx.clients.mesh.updateNodeState({
              opKey,
              nodeId: node.nodeId,
              targetState,
              expectedNodeStateEpoch: node.nodeStateEpoch,
              allowedSwarms: opts?.allowedSwarms ?? node.allowedSwarms,
              resourceOwner: opts?.resourceOwner ?? node.resourceOwner,
              billingPayer: opts?.billingPayer ?? node.billingPayer,
            }),
          )
          .then((res) => {
            // S2-P0-04：主权审批类节点变更处于待签态，签字应用前绝不乐观展示已生效
            if (res?.pendingCardId) {
              clearChildren(cardSlot);
              cardSlot.appendChild(
                el(
                  "div",
                  { class: "needs-you-strip", "data-pending-signoff": "true" },
                  el("span", undefined, "节点状态变更已进入待签态（主权签字并应用前尚未生效）"),
                  renderTcbSignLink(res.pendingCardId, "前往签字", ctx.store.get().tcbOrigin),
                ),
              );
              return;
            }
            if (res?.node) {
              void ctx.refreshAll();
            }
          });
      };

      const actions = el("div", { class: "inline-bar" });
      if (node.state === NodeLifecycleState.PENDING) {
        const approveBtn = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "批准接入 (Approve)");
        approveBtn.addEventListener("click", () => {
          let resourceOwner = node.resourceOwner;
          let billingPayer = node.billingPayer;
          if (node.track === NodeTrack.TAGGED && (!resourceOwner || !billingPayer)) {
            resourceOwner = window.prompt("TAGGED 共享节点必填 resource_owner：", resourceOwner || "")?.trim() || "";
            billingPayer = window.prompt("TAGGED 共享节点必填 billing_payer：", billingPayer || "")?.trim() || "";
            if (!resourceOwner || !billingPayer) return;
          }
          updateState("批准节点接入", NodeLifecycleState.ACTIVE, { resourceOwner, billingPayer });
        });
        actions.appendChild(approveBtn);
      }
      if (node.state !== NodeLifecycleState.QUARANTINED && node.state !== NodeLifecycleState.REVOKED) {
        const qBtn = el("button", { type: "button", class: "btn btn-sm" }, "隔离 (Quarantine)");
        qBtn.addEventListener("click", () => {
          if (!window.confirm(`确认隔离节点 ${node.nodeId}？`)) return;
          updateState("隔离节点", NodeLifecycleState.QUARANTINED);
        });
        actions.appendChild(qBtn);
      }
      if (node.state !== NodeLifecycleState.REVOKED) {
        const revBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "吊销 (Revoke)");
        revBtn.addEventListener("click", () => {
          if (window.prompt(`请输入节点 ID (${node.nodeId}) 确认永久吊销：`) !== node.nodeId) return;
          updateState("吊销节点", NodeLifecycleState.REVOKED);
        });
        actions.appendChild(revBtn);
      }

      const stopBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "STOP 节点");
      stopBtn.addEventListener("click", () => ctx.openStopGate({ kind: "node", targetId: node.nodeId }));
      actions.appendChild(stopBtn);

      body.append(
        renderStatusCode(NODE_STATE_SEMANTICS[node.state]),
        actions,
        cardSlot,
        el(
          "dl",
          { class: "kv-grid" },
          el("dt", undefined, "轨道 Track"),
          el("dd", { class: "mono" }, NODE_TRACK_LABELS[node.track]),
          el("dt", undefined, "Owner / 计费"),
          el("dd", { class: "mono" }, `${node.ownerId || "—"} · res=${node.resourceOwner || "—"} · pay=${node.billingPayer || "—"}`),
          el("dt", undefined, "OS / Arch"),
          el("dd", { class: "mono" }, `${node.beacon?.os || "—"} / ${node.beacon?.arch || "—"}`),
          el("dt", undefined, "登出后保活"),
          el("dd", { class: "mono" }, node.beacon?.keepsRunningAfterLogout ? "✓ 支持" : "⚠ 未确认"),
          el("dt", undefined, "状态代次 epoch"),
          el("dd", { class: "mono" }, node.nodeStateEpoch.toString()),
          el("dt", undefined, "已装 Harness"),
          el("dd", { class: "mono" }, node.beacon?.harnesses.join(", ") || "—"),
        ),
        // Mirror Promotion 只读状态（Wave 2+ 门控，不提供破坏性一键迁移）
        el(
          "div",
          { class: "panel" },
          el("div", { class: "panel-head" }, el("span", { class: "caps" }, "托管 HOME 流 · MIRROR PROMOTION（只读）")),
          el(
            "div",
            { class: "panel-body" },
            homes.length === 0
              ? el("div", { class: "muted mono" }, "FIXED（不可变 Home · 暂无托管流或未启用迁移）")
              : el(
                  "table",
                  { class: "data-table" },
                  el(
                    "tbody",
                    undefined,
                    ...homes.map((h) =>
                      el(
                        "tr",
                        undefined,
                        el("td", { class: "mono" }, h.swarmId),
                        el("td", { class: "mono" }, HomeMigrationPhase[h.phase] ?? "FIXED"),
                        el("td", { class: "mono muted" }, `tail=#${h.dataTail.toString()} · seal=#${h.sealSeq.toString()}`),
                      ),
                    ),
                  ),
                ),
          ),
        ),
      );
    },
  });
}

export function mountNodesView(
  container: HTMLElement,
  ctx: AppContext,
  focusedNodeId?: string,
  initialView: "list" | "topology" | "matrix" = "list",
): { update: () => void } {
  let viewTab: "list" | "topology" | "matrix" = initialView;

  const root = el("div", { class: "view-container" });
  const tabs = el("div", { class: "tabs" });
  const contentSlot = el("div");

  const renderTabs = () => {
    clearChildren(tabs);
    for (const [k, label] of [
      ["list", "节点列表"],
      ["topology", "集群拓扑"],
      ["matrix", "能力矩阵"],
    ] as const) {
      const b = el("button", { type: "button", class: viewTab === k ? "tab-btn active" : "tab-btn" }, label);
      b.addEventListener("click", () => {
        viewTab = k;
        renderTabs();
        renderContent();
      });
      tabs.appendChild(b);
    }
  };

  const renderList = () => {
    const st = ctx.store.get();
    if (st.nodes.length === 0) {
      contentSlot.appendChild(renderEmptyState("尚未发现集群节点。"));
      return;
    }
    const tbody = el("tbody");
    for (const n of st.nodes) {
      const row = el(
        "tr",
        { class: "cursor-pointer" },
        el("td", { class: "mono" }, n.nodeId),
        el("td", { class: "mono fg2" }, NODE_TRACK_LABELS[n.track]),
        el("td", undefined, renderStatusCode(NODE_STATE_SEMANTICS[n.state])),
        el("td", { class: "mono" }, n.online ? "● 在线" : "○ 离线"),
        el("td", { class: "mono fg2" }, n.directLatencyMs ? `${n.directLatencyMs}ms` : n.relayRegion || "—"),
        el("td", { class: "mono fg2" }, `${n.beacon?.os || "—"}/${n.beacon?.arch || "—"}`),
        el("td", { class: "mono" }, String(n.beacon?.harnesses.length ?? 0)),
        el("td", { class: "mono" }, n.beacon?.keepsRunningAfterLogout ? "✓" : "⚠"),
        el("td", { class: "mono fg2" }, `e#${n.nodeStateEpoch.toString()}`),
      );
      row.addEventListener("click", () => openNodeDetailDrawer(ctx, n));
      tbody.appendChild(row);
    }
    contentSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "NODE"),
              el("th", undefined, "TRACK"),
              el("th", undefined, "STATE"),
              el("th", undefined, "ONLINE"),
              el("th", undefined, "LINK / RTT"),
              el("th", undefined, "OS/ARCH"),
              el("th", undefined, "HARNESS"),
              el("th", undefined, "LINGER"),
              el("th", undefined, "EPOCH"),
            ),
          ),
          tbody,
        ),
      ),
    );
  };

  const renderTopology = () => {
    const st = ctx.store.get();
    if (st.nodes.length === 0) {
      contentSlot.appendChild(renderEmptyState("暂无拓扑节点数据。"));
      return;
    }
    // 确定性三列布局（零力导向图库依赖）
    const w = 780;
    const h = Math.max(260, Math.ceil(st.nodes.length / 3) * 110 + 60);
    const svg = svgEl("svg", { class: "topo-svg", viewBox: `0 0 ${w} ${h}` });
    const pos = new Map<string, { x: number; y: number }>();

    st.nodes.forEach((n, idx) => {
      const col = idx % 3;
      const row = Math.floor(idx / 3);
      pos.set(n.nodeId, { x: 130 + col * 260, y: 60 + row * 110 });
    });

    for (const edge of st.topologyEdges) {
      const a = pos.get(edge.fromNodeId);
      const b = pos.get(edge.toNodeId);
      if (!a || !b) continue;
      svg.appendChild(
        svgEl("line", {
          x1: a.x,
          y1: a.y,
          x2: b.x,
          y2: b.y,
          stroke: "var(--line-3)",
          "stroke-width": edge.direct ? 1.5 : 1.2,
          "stroke-dasharray": edge.direct ? undefined : "4 4",
        }),
      );
      const mx = (a.x + b.x) / 2;
      const my = (a.y + b.y) / 2 - 6;
      svg.appendChild(
        svgEl(
          "text",
          { x: mx, y: my, "text-anchor": "middle", fill: "var(--fg-3)", "font-size": 10, "font-family": "var(--font-mono)" },
          edge.direct ? `${edge.latencyMs}ms` : `relay:${edge.relayRegion || "?"} ${edge.latencyMs}ms`,
        ),
      );
    }

    for (const n of st.nodes) {
      const p = pos.get(n.nodeId)!;
      const sem = NODE_STATE_SEMANTICS[n.state];
      const strokeVar =
        sem.tone === "neutral"
          ? "var(--fg-2)"
          : sem.tone === "ok"
            ? "var(--ok)"
            : sem.tone === "signal"
              ? "var(--signal)"
              : sem.tone === "warn"
                ? "var(--warn)"
                : "var(--danger)";
      const g = svgEl("g", { class: "cursor-pointer" });
      g.append(
        svgEl("rect", {
          x: p.x - 68,
          y: p.y - 28,
          width: 136,
          height: 56,
          rx: 4,
          fill: "var(--bg-2)",
          stroke: "var(--line-2)",
          "stroke-width": 1,
        }),
        svgEl("rect", { x: p.x - 68, y: p.y - 28, width: 3, height: 56, fill: strokeVar }),
        svgEl("text", { x: p.x - 56, y: p.y - 6, fill: "var(--fg-1)", "font-size": 12, "font-family": "var(--font-mono)", "font-weight": 600 }, n.nodeId.slice(0, 15)),
        svgEl("text", { x: p.x - 56, y: p.y + 14, fill: "var(--fg-3)", "font-size": 10, "font-family": "var(--font-mono)" }, `${sem.code} · ${NODE_TRACK_LABELS[n.track]}`),
      );
      g.addEventListener("click", () => openNodeDetailDrawer(ctx, n));
      svg.appendChild(g);
    }

    contentSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el("div", { class: "panel-head" }, el("span", { class: "caps" }, `TOPOLOGY · ${st.nodes.length} NODES / ${st.topologyEdges.length} EDGES`)),
        el("div", { class: "panel-body" }, svg),
      ),
    );
  };

  const renderMatrix = () => {
    const st = ctx.store.get();
    if (st.capabilities.length === 0) {
      contentSlot.appendChild(renderEmptyState("暂无实测 Harness 能力矩阵数据（需各节点运行 Probe 上报）。"));
      return;
    }
    const allCaps = Array.from(
      new Set(st.capabilities.flatMap((item) => item.evidence?.entries.map((e) => e.capability) ?? [])),
    ).sort();

    const tbody = el("tbody");
    for (const item of st.capabilities) {
      const ev = item.evidence;
      const byCap = new Map(ev?.entries.map((e) => [e.capability, e]) ?? []);
      tbody.appendChild(
        el(
          "tr",
          undefined,
          el(
            "td",
            { class: "mono" },
            `${item.nodeId} · ${ev?.binary || "—"}@${ev?.version || "—"}`,
            el("div", { class: "muted text-11" }, `${ev?.mode || "—"} · ${ev?.securityProfile || "—"}`),
          ),
          ...allCaps.map((cap) => {
            const entry = byCap.get(cap);
            const sem = entry ? CAPABILITY_STATUS_SEMANTICS[entry.status] : CAPABILITY_STATUS_SEMANTICS[0];
            return el(
              "td",
              { class: "mono text-center", title: entry?.evidenceTraceRef || sem.label },
              sem.symbol,
            );
          }),
        ),
      );
    }

    contentSlot.appendChild(
      el(
        "section",
        { class: "panel matrix-wrap" },
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el("tr", undefined, el("th", undefined, "NODE × HARNESS"), ...allCaps.map((c) => el("th", undefined, c))),
          ),
          tbody,
        ),
      ),
    );
  };

  const renderContent = () => {
    clearChildren(contentSlot);
    if (viewTab === "topology") renderTopology();
    else if (viewTab === "matrix") renderMatrix();
    else renderList();
  };

  root.append(
    el("div", { class: "view-header" }, el("h1", { class: "view-title" }, "多节点集群与能力矩阵"), tabs),
    contentSlot,
  );
  renderTabs();
  renderContent();
  clearChildren(container);
  container.appendChild(root);

  if (focusedNodeId) {
    const hit = ctx.store.get().nodes.find((n) => n.nodeId === focusedNodeId);
    if (hit) openNodeDetailDrawer(ctx, hit);
  }

  return { update: renderContent };
}
