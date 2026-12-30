// 视图 ⑦：节点算力池与 Fresh Arbiter（/nodes）— 节点/Harness 能力（含 unavailable_reason）+ Arbiter 裁决记录与升级事项。

import {
  describeArbiterDecision,
  formatClockTime,
  formatDurationMs,
  formatRelativeTime,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import {
  createRefCallbacks,
  renderEmptyState,
  renderRefChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export function mountNodesView(
  container: HTMLElement,
  ctx: AppContext,
  focusedNodeId?: string,
  initialTab: "pool" | "matrix" | "arbiter" = "pool",
): { readonly update: () => void } {
  let activeTab: "pool" | "matrix" | "arbiter" = initialTab;
  let showResolvedEscalations = true;
  const resolvingIds = new Set<string>();

  const root = el("div", { class: "view-container", "data-view": "nodes" });
  const tabs = el("div", { class: "tabs" });
  const contentSlot = el("div", { class: "form-stack" });

  const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新");
  refreshBtn.addEventListener("click", () => void ctx.refreshAll());

  const renderTabs = () => {
    clearChildren(tabs);
    const st = ctx.store.get();
    const openEsc = (st.swarmDetail?.escalations ?? []).filter((e) => !e.resolved).length;
    for (const [key, label] of [
      ["pool", "算力节点池"],
      ["matrix", "Harness 能力矩阵"],
      ["arbiter", openEsc > 0 ? `Arbiter 裁决 (${openEsc} 待决)` : "Arbiter 裁决与升级"],
    ] as const) {
      const btn = el(
        "button",
        {
          type: "button",
          class: activeTab === key ? "tab-btn active" : "tab-btn",
          "data-nodes-tab": key,
        },
        label,
      );
      btn.addEventListener("click", () => {
        activeTab = key;
        renderTabs();
        renderContent();
      });
      tabs.appendChild(btn);
    }
  };

  const renderPoolTab = () => {
    const nodes = ctx.store.get().status?.nodes ?? [];
    if (nodes.length === 0) {
      contentSlot.appendChild(renderEmptyState("尚未收到算力池节点快照，请确认后端服务运行中。"));
      return;
    }

    for (const n of nodes) {
      const isFocused = Boolean(focusedNodeId && n.node_id === focusedNodeId);
      const harnesses = n.harnesses ?? [];
      const harnessGrid = el("div", { class: "harness-grid" });

      if (harnesses.length === 0) {
        harnessGrid.appendChild(el("div", { class: "muted text-12" }, "该节点未上报 Harness 能力清单。"));
      } else {
        for (const h of harnesses) {
          const card = el(
            "div",
            {
              class: h.available ? "harness-card" : "harness-card unavailable",
              "data-harness-card": `${n.node_id}:${h.name}`,
            },
            el(
              "div",
              { class: "inline-bar row-between" },
              el("strong", { class: "mono" }, h.name),
              renderStatusCode({
                code: h.available ? "AVAILABLE" : "UNAVAILABLE",
                label: h.available ? "可用" : h.unavailable_reason || "不可用",
                tone: h.available ? "ok" : "danger",
              }),
            ),
            el(
              "div",
              { class: "mono muted text-11" },
              [
                h.version ? `v${h.version}` : "",
                h.binary || "",
              ]
                .filter(Boolean)
                .join(" · ") || "—",
            ),
            el(
              "div",
              { class: "inline-bar" },
              el(
                "span",
                { class: "tag-chip" },
                h.native_fork ? "native_fork ✓" : "native_fork ✕",
              ),
              el(
                "span",
                { class: "tag-chip" },
                h.native_steer ? "native_steer ✓" : "native_steer ✕",
              ),
            ),
            h.models && h.models.length > 0
              ? el(
                  "div",
                  { class: "path-chip-list mt-2" },
                  ...h.models.slice(0, 8).map((m) => el("span", { class: "tag-chip" }, m)),
                  h.models.length > 8
                    ? el("span", { class: "muted text-11 mono" }, `+${h.models.length - 8}`)
                    : null,
                )
              : null,
            !h.available && h.unavailable_reason
              ? el("div", { class: "harness-reason", "data-unavailable-reason": h.name }, `不可用原因：${h.unavailable_reason}`)
              : null,
          );
          harnessGrid.appendChild(card);
        }
      }

      contentSlot.appendChild(
        el(
          "section",
          {
            class: isFocused ? "panel selected" : "panel",
            "data-pool-node": n.node_id,
          },
          el(
            "div",
            { class: "panel-head" },
            el(
              "div",
              { class: "inline-bar" },
              el("strong", { class: "mono" }, n.name?.trim() || n.node_id),
              n.name && n.name !== n.node_id ? el("span", { class: "muted mono text-11" }, n.node_id) : null,
              n.local ? el("span", { class: "tag-chip" }, "LOCAL") : el("span", { class: "tag-chip" }, "REMOTE"),
              renderStatusCode(
                {
                  code: n.online ? "ONLINE" : "OFFLINE",
                  label: n.online ? "在线" : "离线",
                  tone: n.online ? "ok" : "danger",
                },
                n.online,
              ),
            ),
            el(
              "div",
              { class: "inline-bar mono muted text-11" },
              el("span", undefined, `${n.os || "—"}/${n.arch || "—"}`),
              el(
                "span",
                undefined,
                `· active=${n.active_agents}${n.max_agents ? `/${n.max_agents}` : ""}`,
              ),
              n.last_seen_at ? el("span", undefined, `· ${formatRelativeTime(n.last_seen_at)}`) : null,
            ),
          ),
          el("div", { class: "panel-body" }, harnessGrid),
        ),
      );
    }
  };

  const renderMatrixTab = () => {
    const nodes = ctx.store.get().status?.nodes ?? [];
    const harnessNames = Array.from(
      new Set(nodes.flatMap((n) => (n.harnesses ?? []).map((h) => h.name))),
    ).sort();

    if (nodes.length === 0 || harnessNames.length === 0) {
      contentSlot.appendChild(renderEmptyState("暂无可对比的 Harness 矩阵数据。"));
      return;
    }

    const tbody = el("tbody");
    for (const n of nodes) {
      const byName = new Map((n.harnesses ?? []).map((h) => [h.name, h]));
      tbody.appendChild(
        el(
          "tr",
          undefined,
          el(
            "td",
            { class: "mono" },
            n.name?.trim() || n.node_id,
            el("div", { class: "muted text-11" }, `${n.os || "—"}/${n.arch || "—"} · ${n.online ? "在线" : "离线"}`),
          ),
          ...harnessNames.map((hName) => {
            const h = byName.get(hName);
            if (!h) return el("td", { class: "mono muted text-center" }, "—");
            if (h.available) {
              const flags = [h.native_fork ? "fork" : "", h.native_steer ? "steer" : ""].filter(Boolean).join("/");
              return el(
                "td",
                { class: "mono text-center cap-cell-ok", title: h.binary || h.name },
                `✓ ${h.version || "ready"}${flags ? ` (${flags})` : ""}`,
              );
            }
            return el(
              "td",
              { class: "mono text-center cap-cell-warn", title: h.unavailable_reason || "不可用" },
              `✕ ${h.unavailable_reason ? h.unavailable_reason.slice(0, 22) : "不可用"}`,
            );
          }),
        ),
      );
    }

    contentSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el(
          "div",
          { class: "panel-head" },
          el("span", { class: "caps" }, `HARNESS MATRIX · ${nodes.length} NODES × ${harnessNames.length} HARNESSES`),
          el("span", { class: "mono muted text-11" }, "✓ 就绪（含版本与原生 fork/steer） · ✕ 不可用原因"),
        ),
        el(
          "div",
          { class: "matrix-wrap" },
          el(
            "table",
            { class: "data-table" },
            el(
              "thead",
              undefined,
              el("tr", undefined, el("th", undefined, "NODE"), ...harnessNames.map((h) => el("th", undefined, h))),
            ),
            tbody,
          ),
        ),
      ),
    );
  };

  const renderArbiterTab = () => {
    const st = ctx.store.get();
    const refCb = createRefCallbacks(ctx);
    const detail = st.swarmDetail;
    const swarmId = detail?.swarm.id ?? st.activeSwarmId ?? "";

    // 蜂群选择栏
    const controls = el("div", { class: "inline-bar row-between" });
    if (st.swarms.length > 0) {
      const sel = el(
        "select",
        { class: "select" },
        ...st.swarms.map((sw) =>
          el("option", { value: sw.id, selected: sw.id === st.activeSwarmId }, resolveSwarmDisplayName(sw.id, st)),
        ),
      ) as HTMLSelectElement;
      if (st.activeSwarmId) sel.value = st.activeSwarmId;
      sel.addEventListener("change", () => void ctx.selectSwarm(sel.value));
      controls.appendChild(sel);
    }

    const resolvedCheck = el("input", { type: "checkbox", checked: showResolvedEscalations }) as HTMLInputElement;
    resolvedCheck.checked = showResolvedEscalations;
    resolvedCheck.addEventListener("change", () => {
      showResolvedEscalations = resolvedCheck.checked;
      renderContent();
    });
    controls.appendChild(el("label", { class: "room-filter-toggle" }, resolvedCheck, "显示已消解升级"));
    contentSlot.appendChild(controls);

    if (!detail) {
      contentSlot.appendChild(renderEmptyState("尚未选中蜂群，无 Arbiter 观测数据。"));
      return;
    }

    // 1. 升级事项列表
    const escalations = detail.escalations.filter((e) => showResolvedEscalations || !e.resolved);
    const escPanel = el(
      "section",
      { class: "panel", "data-arbiter-escalations": "true" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, `ARBITER ESCALATIONS · ${escalations.length}`),
        swarmId
          ? (() => {
              const b = el("button", { type: "button", class: "btn btn-sm" }, "前往主对话回复 →");
              b.addEventListener("click", () => ctx.navigate(`/board/${encodeURIComponent(swarmId)}`));
              return b;
            })()
          : null,
      ),
    );

    if (escalations.length === 0) {
      escPanel.appendChild(renderEmptyState("当前无升级事项。"));
    } else {
      const escBody = el("div", { class: "panel-body form-stack" });
      for (const esc of escalations) {
        const resolveBtn = !esc.resolved
          ? (() => {
              const btn = el(
                "button",
                {
                  type: "button",
                  class: "btn btn-signal btn-sm",
                  disabled: resolvingIds.has(esc.id),
                  "data-resolve-escalation": esc.id,
                },
                resolvingIds.has(esc.id) ? "处理中…" : "标记已处理",
              ) as HTMLButtonElement;
              btn.addEventListener("click", () => {
                void (async () => {
                  if (resolvingIds.has(esc.id)) return;
                  resolvingIds.add(esc.id);
                  btn.disabled = true;
                  btn.textContent = "处理中…";
                  try {
                    await ctx.resolveEscalation(esc.swarm_id || swarmId, esc.id);
                    ctx.pushToast({
                      title: "升级事项已标记处理",
                      detail: `@${esc.target_agent} · ${esc.id}`,
                      tone: "ok",
                    });
                  } catch (err) {
                    ctx.reportError("消解升级事项失败", err);
                  } finally {
                    resolvingIds.delete(esc.id);
                    renderTabs();
                    renderContent();
                  }
                })();
              });
              return btn;
            })()
          : null;

        escBody.appendChild(
          el(
            "div",
            {
              class: esc.resolved ? "arbiter-escalation-card resolved" : "arbiter-escalation-card",
              "data-escalation-card": esc.id,
            },
            el(
              "div",
              { class: "inline-bar row-between" },
              el(
                "div",
                { class: "inline-bar" },
                el("strong", { class: "mono" }, `@${esc.target_agent}`),
                esc.escalated_to ? el("span", { class: "muted text-11 mono" }, `→ ${esc.escalated_to}`) : null,
              ),
              el(
                "div",
                { class: "inline-bar" },
                renderStatusCode(
                  esc.resolved
                    ? { code: "RESOLVED", label: "已消解", tone: "ok" }
                    : { code: "PENDING", label: "待人类决策", tone: "danger", needsHuman: true },
                ),
                el("span", { class: "mono muted text-11" }, formatClockTime(esc.created_at)),
                esc.resolved && esc.resolved_at
                  ? el("span", { class: "mono muted text-11" }, `已处理 ${formatClockTime(esc.resolved_at)}`)
                  : null,
                resolveBtn,
              ),
            ),
            el("div", { class: "fw-500" }, esc.question),
            esc.reason ? el("div", { class: "fg2 text-12" }, `原因：${esc.reason}`) : null,
            esc.artifact_refs && esc.artifact_refs.length > 0
              ? el("div", { class: "inline-bar" }, ...esc.artifact_refs.map((u) => renderRefChip(u, refCb, swarmId)))
              : null,
          ),
        );
      }
      escPanel.appendChild(escBody);
    }
    contentSlot.appendChild(escPanel);

    // 2. Fresh Arbiter 裁决记录列表
    const records = detail.arbiter_records;
    const recPanel = el(
      "section",
      { class: "panel", "data-arbiter-records": "true" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, `ARBITER RECORDS · ${records.length}`)),
    );

    if (records.length === 0) {
      recPanel.appendChild(renderEmptyState("当前蜂群尚无 Fresh Arbiter 裁决记录。"));
    } else {
      const tbody = el("tbody");
      for (const rec of records) {
        tbody.appendChild(
          el(
            "tr",
            undefined,
            el("td", { class: "mono muted" }, formatClockTime(rec.created_at)),
            el(
              "td",
              undefined,
              el("div", { class: "mono fw-600" }, `@${rec.target_agent}`),
              rec.replacement_agent
                ? el("div", { class: "muted text-11 mono mt-2" }, `→ ${rec.replacement_agent} (${rec.replacement_branch || "branch"})`)
                : null,
            ),
            el("td", undefined, renderStatusCode(describeArbiterDecision(rec.decision))),
            el(
              "td",
              undefined,
              el("div", { class: "mono text-11 fg2" }, [rec.trigger_layer, rec.trigger_kind].filter(Boolean).join(" / ") || "—"),
              rec.trigger_reason ? el("div", { class: "muted text-11 mt-2" }, rec.trigger_reason) : null,
            ),
            el(
              "td",
              undefined,
              el("div", { class: "text-12" }, rec.reason || rec.error || "—"),
              rec.snapshot_artifact
                ? el("div", { class: "mt-4" }, renderRefChip(rec.snapshot_artifact, refCb, swarmId))
                : null,
            ),
            el(
              "td",
              { class: "mono muted text-11" },
              [rec.arbiter_harness, rec.duration_ms ? formatDurationMs(rec.duration_ms) : ""].filter(Boolean).join(" · ") || "—",
            ),
          ),
        );
      }

      recPanel.appendChild(
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "TIME"),
              el("th", undefined, "TARGET"),
              el("th", undefined, "DECISION"),
              el("th", undefined, "TRIGGER"),
              el("th", undefined, "REASON / SNAPSHOT"),
              el("th", undefined, "ARBITER"),
            ),
          ),
          tbody,
        ),
      );
    }
    contentSlot.appendChild(recPanel);
  };

  const renderContent = () => {
    clearChildren(contentSlot);
    if (activeTab === "matrix") renderMatrixTab();
    else if (activeTab === "arbiter") renderArbiterTab();
    else renderPoolTab();
  };

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "节点算力池与 Arbiter"),
      el("div", { class: "inline-bar" }, tabs, refreshBtn),
    ),
    contentSlot,
  );
  clearChildren(container);
  container.appendChild(root);

  let lastStatus: unknown;
  let lastSwarms: unknown;
  let lastActiveSwarmId: unknown;
  let lastDetail: unknown;

  const update = (force = false) => {
    const st = ctx.store.get();
    if (
      !force &&
      st.status === lastStatus &&
      st.swarms === lastSwarms &&
      st.activeSwarmId === lastActiveSwarmId &&
      st.swarmDetail === lastDetail
    ) {
      return;
    }
    lastStatus = st.status;
    lastSwarms = st.swarms;
    lastActiveSwarmId = st.activeSwarmId;
    lastDetail = st.swarmDetail;
    renderTabs();
    renderContent();
  };
  update(true);

  return { update: () => update(false) };
}
