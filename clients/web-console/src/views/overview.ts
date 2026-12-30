// 视图 ①：总览指挥台（/overview）— 活跃蜂群、新建/停止蜂群、节点算力池摘要、Arbiter 裁决与未决升级汇总。

import type { ArbiterEscalation, UsageSummary } from "@nerv/api-client";
import {
  describeArbiterDecision,
  describeSwarmSummary,
  describeUsageCoverage,
  formatClockTime,
  formatDurationMs,
  formatId,
  formatTokens,
  formatUsageCost,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { openConfirmModal, openFormModal } from "../components/modal";
import {
  createRefCallbacks,
  renderCoverageBadge,
  renderEmptyState,
  renderRefChip,
  renderSparkline,
  renderStatusCode,
} from "../components/primitives";
import { countPendingEscalations } from "../components/reflex-arc";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

/** 弹窗：新建蜂群（POST /v1/swarms）。 */
export async function openCreateSwarmModal(ctx: AppContext): Promise<void> {
  const vals = await openFormModal({
    title: "新建蜂群 (Start Swarm)",
    badge: "START SWARM",
    description: "创建一个新的 vNext 协作蜂群；工作目录留空时自动继承服务端默认工作目录。",
    confirmLabel: "创建并进入",
    tone: "primary",
    fields: [
      {
        name: "title",
        label: "蜂群标题",
        placeholder: "例如：恢复 Web Console v2 重构",
        required: true,
      },
      {
        name: "work_dir",
        label: "工作目录（可选）",
        placeholder: "留空使用服务端默认目录，如 /path/to/repo",
        mono: true,
      },
    ],
  });
  if (!vals) return;

  try {
    const res = await ctx.getClient().createSwarm({
      title: vals.title.trim(),
      work_dir: vals.work_dir.trim() || undefined,
    });
    ctx.pushToast({
      title: "蜂群已创建",
      detail: res.swarm.title || res.swarm.id,
      tone: "ok",
    });
    await ctx.refreshAll();
    await ctx.selectSwarm(res.swarm.id);
    ctx.navigate(`/board/${encodeURIComponent(res.swarm.id)}`);
  } catch (err) {
    ctx.reportError("创建蜂群失败", err);
  }
}

function renderSwarmTelemetryCell(swarmId: string, usage?: UsageSummary): HTMLTableCellElement {
  const cov = describeUsageCoverage(usage?.usage_coverage);
  const costText = formatUsageCost(usage);
  const hasTokenNumbers = Boolean(
    usage &&
      (usage.usage_coverage !== "none" ||
        usage.billable_input_tokens > 0 ||
        usage.billable_output_tokens > 0 ||
        usage.cache_read_tokens > 0 ||
        usage.cache_write_tokens > 0),
  );
  const durationText =
    usage && usage.total_duration_ms > 0 ? formatDurationMs(usage.total_duration_ms) : "—";
  const durationTitle =
    usage && usage.turns > 0
      ? `总耗时 ${formatDurationMs(usage.total_duration_ms)} · 均 ${formatDurationMs(usage.avg_duration_ms)} (${usage.turns} 回合)`
      : "暂无耗时记录";

  const detailLine = hasTokenNumbers && usage
    ? `Tok ${formatTokens(usage.billable_input_tokens)}↑/${formatTokens(usage.billable_output_tokens)}↓ · Cache ${formatTokens(usage.cache_read_tokens)}R/${formatTokens(usage.cache_write_tokens)}W`
    : usage && usage.turns > 0
      ? `${usage.turns} 回合 · 无原生 Token 上报`
      : "暂无遥测回合";

  return el(
    "td",
    { "data-swarm-usage": swarmId },
    el(
      "div",
      { class: "inline-bar" },
      el("span", { class: "mono fw-600" }, costText),
      renderCoverageBadge(cov),
      el("span", { class: "mono muted text-11", title: durationTitle }, durationText),
    ),
    el("div", { class: "muted text-11 mono mt-2" }, detailLine),
  );
}

export function mountOverviewView(
  container: HTMLElement,
  ctx: AppContext,
): { readonly update: () => void } {
  let showStopped = true;
  const resolvingIds = new Set<string>();

  const handleResolveEscalation = async (esc: ArbiterEscalation, btn: HTMLButtonElement) => {
    if (resolvingIds.has(esc.id)) return;
    resolvingIds.add(esc.id);
    btn.disabled = true;
    btn.textContent = "处理中…";
    try {
      await ctx.resolveEscalation(esc.swarm_id, esc.id);
      ctx.pushToast({
        title: "升级事项已标记处理",
        detail: `@${esc.target_agent} · ${esc.id}`,
        tone: "ok",
      });
    } catch (err) {
      ctx.reportError("消解升级事项失败", err);
    } finally {
      resolvingIds.delete(esc.id);
      render();
    }
  };

  const render = () => {
    const st = ctx.store.get();
    const refCb = createRefCallbacks(ctx);
    const root = el("div", { class: "view-container", "data-view": "overview" });

    const refreshBtn = el("button", { type: "button", class: "btn" }, icon("refresh", 14), "刷新");
    refreshBtn.addEventListener("click", () => void ctx.refreshAll());

    const connBtn = el("button", { type: "button", class: "btn" }, icon("plug", 14), "连接配置");
    connBtn.addEventListener("click", () => ctx.openConnectModal());

    const newSwarmBtn = el(
      "button",
      { type: "button", class: "btn btn-primary", "data-overview-action": "create-swarm" },
      icon("plus", 14),
      "新建蜂群",
    );
    newSwarmBtn.addEventListener("click", () => void openCreateSwarmModal(ctx));

    root.appendChild(
      el(
        "div",
        { class: "view-header" },
        el("h1", { class: "view-title" }, "总览指挥台"),
        el("div", { class: "inline-bar" }, refreshBtn, connBtn, newSwarmBtn),
      ),
    );

    // 未决 Arbiter 升级横幅与紧凑逐条消解条
    const pendingEsc = countPendingEscalations(st);
    const activePendingEscs = (st.swarmDetail?.escalations ?? []).filter((e) => !e.resolved);
    if (pendingEsc > 0) {
      const goArbiter = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "处理升级 →");
      goArbiter.addEventListener("click", () => ctx.navigate("/nodes?tab=arbiter"));

      const escRows =
        activePendingEscs.length > 0
          ? el(
              "div",
              { class: "overview-esc-list", "data-overview-escalation-list": "true" },
              ...activePendingEscs.map((esc) => {
                const resolveBtn = el(
                  "button",
                  {
                    type: "button",
                    class: "btn btn-sm",
                    disabled: resolvingIds.has(esc.id),
                    "data-resolve-escalation": esc.id,
                  },
                  resolvingIds.has(esc.id) ? "处理中…" : "标记已处理",
                ) as HTMLButtonElement;
                resolveBtn.addEventListener("click", () => void handleResolveEscalation(esc, resolveBtn));
                return el(
                  "div",
                  { class: "overview-esc-row", "data-overview-escalation-row": esc.id },
                  el(
                    "div",
                    { class: "overview-esc-text" },
                    el("strong", { class: "mono" }, `@${esc.target_agent}`),
                    el("span", { class: "text-12" }, esc.question),
                  ),
                  resolveBtn,
                );
              }),
            )
          : null;

      root.appendChild(
        el(
          "div",
          { class: "needs-you-strip-wrap", "data-overview-escalations": String(pendingEsc) },
          el(
            "div",
            { class: "needs-you-strip" },
            el(
              "div",
              { class: "needs-you-items" },
              el("span", { class: "needs-you-chip mono" }, `◔ ${pendingEsc} 项 Fresh Arbiter 升级待人类决策`),
            ),
            goArbiter,
          ),
          escRows,
        ),
      );
    }

    // Vitals 4 格统计条
    const nodes = st.status?.nodes ?? [];
    const onlineNodes = nodes.filter((n) => n.online).length;
    const allHarnesses = nodes.flatMap((n) => n.harnesses ?? []);
    const availHarnesses = allHarnesses.filter((h) => h.available).length;
    const activeSwarms = st.swarms.filter((s) => s.status === "active");
    const workingAgents = st.swarms.reduce((acc, s) => acc + s.working_agents, 0);
    const waitingAgents = st.swarms.reduce((acc, s) => acc + s.waiting_agents, 0);
    const totalAgents = st.swarms.reduce((acc, s) => acc + s.agent_count, 0);
    const totalDebates = st.swarms.reduce((acc, s) => acc + s.debate_count, 0);
    const arbiterRecords = st.swarmDetail?.arbiter_records ?? [];

    root.appendChild(
      el(
        "div",
        { class: "vitals-grid" },
        el(
          "div",
          { class: "vital-tile" },
          el("span", { class: "caps" }, "NODES"),
          el(
            "div",
            { class: "vital-num-row" },
            el("span", { class: "vital-num" }, `${onlineNodes}/${nodes.length}`),
            renderSparkline(ctx.getPulseBins().slice(-16)),
          ),
          el("span", { class: "vital-sub" }, `${availHarnesses}/${allHarnesses.length} harnesses ready`),
        ),
        el(
          "div",
          { class: "vital-tile" },
          el("span", { class: "caps" }, "SWARMS"),
          el(
            "div",
            { class: "vital-num-row" },
            el("span", { class: "vital-num" }, `${activeSwarms.length}/${st.swarms.length}`),
          ),
          el("span", { class: "vital-sub" }, `${totalDebates} debates · ${st.rooms.length} rooms`),
        ),
        el(
          "div",
          { class: "vital-tile" },
          el("span", { class: "caps" }, "AGENTS"),
          el("div", { class: "vital-num-row" }, el("span", { class: "vital-num" }, String(totalAgents))),
          el("span", { class: "vital-sub" }, `${workingAgents} work · ${waitingAgents} wait`),
        ),
        el(
          "div",
          { class: "vital-tile" },
          el("span", { class: "caps" }, "ARBITER"),
          el("div", { class: "vital-num-row" }, el("span", { class: "vital-num" }, String(pendingEsc))),
          el("span", { class: "vital-sub" }, `${arbiterRecords.length} records in active swarm`),
        ),
      ),
    );

    // 蜂群列表面板
    const visibleSwarms = showStopped ? st.swarms : activeSwarms;
    const stoppedToggleInput = el("input", {
      type: "checkbox",
      checked: showStopped,
    }) as HTMLInputElement;
    stoppedToggleInput.checked = showStopped;
    stoppedToggleInput.addEventListener("change", () => {
      showStopped = stoppedToggleInput.checked;
      render();
    });

    const mapAllBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "蜂群图谱 →");
    mapAllBtn.addEventListener("click", () => ctx.navigate("/map"));

    const swarmPanel = el(
      "section",
      { class: "panel" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, `SWARMS · ${visibleSwarms.length}/${st.swarms.length}`),
        el(
          "div",
          { class: "inline-bar" },
          el("label", { class: "room-filter-toggle" }, stoppedToggleInput, "显示已结束"),
          mapAllBtn,
        ),
      ),
    );

    if (visibleSwarms.length === 0) {
      swarmPanel.appendChild(
        renderEmptyState(
          "当前暂无蜂群：点击「新建蜂群」创建协作空间并开始与主控对话。",
          "新建蜂群",
          () => void openCreateSwarmModal(ctx),
        ),
      );
    } else {
      const tbody = el("tbody");
      for (const sw of visibleSwarms) {
        const displayName = resolveSwarmDisplayName(sw.id, st);
        const subtitle = resolveSwarmSubtitle(sw.id, st);
        const badge = describeSwarmSummary(sw);
        const isActive = sw.status === "active";

        const nameBtn = el(
          "button",
          { type: "button", class: "swarm-name-btn", "data-swarm-open": sw.id },
          displayName,
        );
        nameBtn.addEventListener("click", () => ctx.navigate(`/board/${encodeURIComponent(sw.id)}`));

        const boardBtn = el("button", { type: "button", class: "btn btn-sm" }, "主对话");
        boardBtn.addEventListener("click", () => ctx.navigate(`/board/${encodeURIComponent(sw.id)}`));

        const mapBtn = el("button", { type: "button", class: "btn btn-sm" }, "图谱");
        mapBtn.addEventListener("click", () => ctx.navigate(`/map/${encodeURIComponent(sw.id)}`));

        const agentsBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "成员");
        agentsBtn.addEventListener("click", () => {
          void ctx.selectSwarm(sw.id);
          ctx.navigate("/agents");
        });

        const stopBtn = isActive
          ? (() => {
              const b = el(
                "button",
                { type: "button", class: "btn btn-danger btn-sm", "data-swarm-stop": sw.id },
                "停止",
              );
              b.addEventListener("click", () => {
                void (async () => {
                  const ok = await openConfirmModal({
                    title: `停止蜂群「${displayName}」`,
                    badge: "STOP SWARM",
                    message: "确认停止该蜂群？停止后将不再向成员派发新消息，历史消息与 Diff 仍只读可查。",
                    detail: `swarm_id=${sw.id}`,
                    confirmLabel: "确认停止",
                    tone: "danger",
                  });
                  if (!ok) return;
                  try {
                    await ctx.getClient().stopSwarm(sw.id);
                    ctx.pushToast({ title: "蜂群已停止", detail: displayName, tone: "warn" });
                    await ctx.refreshAll();
                  } catch (err) {
                    ctx.reportError("停止蜂群失败", err);
                  }
                })();
              });
              return b;
            })()
          : null;

        const swUsage =
          sw.usage ?? (st.swarmDetail?.swarm.id === sw.id ? st.swarmDetail.usage : undefined);

        tbody.appendChild(
          el(
            "tr",
            {
              class: st.activeSwarmId === sw.id ? "selected" : undefined,
              "data-swarm-row": sw.id,
            },
            el(
              "td",
              undefined,
              el("div", undefined, nameBtn),
              el(
                "div",
                { class: "muted text-11 mono mt-2" },
                [subtitle, formatId(sw.id)].filter(Boolean).join(" · "),
              ),
            ),
            el("td", undefined, renderStatusCode(badge, isActive && sw.working_agents > 0)),
            el(
              "td",
              { class: "mono" },
              `${sw.working_agents}W · ${sw.waiting_agents}◷ / ${sw.agent_count}`,
            ),
            renderSwarmTelemetryCell(sw.id, swUsage),
            el("td", { class: "num-right" }, `#${sw.head}`),
            el(
              "td",
              { class: "num-right" },
              sw.pending_escalations > 0
                ? el("span", { class: "status-code tone-danger" }, `${sw.pending_escalations} 升级`)
                : `${sw.debate_count} 盲评`,
            ),
            el("td", undefined, el("div", { class: "inline-bar" }, boardBtn, mapBtn, agentsBtn, stopBtn)),
          ),
        );
      }

      swarmPanel.appendChild(
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "蜂群 / 工作目录"),
              el("th", undefined, "STATUS"),
              el("th", undefined, "AGENTS"),
              el("th", undefined, "遥测 / 费用"),
              el("th", { class: "num-right" }, "HEAD"),
              el("th", { class: "num-right" }, "DEBATE / ESC"),
              el("th", undefined, "ACTIONS"),
            ),
          ),
          tbody,
        ),
      );
    }
    root.appendChild(swarmPanel);

    // 下半双栏：节点算力池摘要 + Arbiter 裁决与未决升级汇总
    const nodesBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "算力池详情 →");
    nodesBtn.addEventListener("click", () => ctx.navigate("/nodes"));

    const nodesPanel = el(
      "section",
      { class: "panel" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, `NODE POOL · ${nodes.length}`),
        nodesBtn,
      ),
    );

    if (nodes.length === 0) {
      nodesPanel.appendChild(renderEmptyState("尚未收到算力节点心跳（请检查后端连接）。"));
    } else {
      const nodeList = el("div", { class: "panel-body form-stack" });
      for (const n of nodes) {
        const harnessChips = el("div", { class: "path-chip-list mt-4" });
        for (const h of n.harnesses ?? []) {
          harnessChips.appendChild(
            el(
              "span",
              {
                class: h.available ? "status-code tone-ok" : "status-code tone-danger",
                title: h.available
                  ? `${h.name}${h.version ? ` v${h.version}` : ""}`
                  : `${h.name} 不可用：${h.unavailable_reason || "未就绪"}`,
              },
              el("span", { class: "status-dot" }),
              h.available ? h.name : `${h.name} (${h.unavailable_reason || "不可用"})`,
            ),
          );
        }
        nodeList.appendChild(
          el(
            "div",
            { class: "harness-card" },
            el(
              "div",
              { class: "inline-bar row-between" },
              el(
                "div",
                { class: "inline-bar" },
                el("strong", { class: "mono" }, n.name?.trim() || n.node_id),
                n.local ? el("span", { class: "tag-chip" }, "LOCAL") : null,
              ),
              renderStatusCode({
                code: n.online ? "ONLINE" : "OFFLINE",
                label: n.online ? "在线" : "离线",
                tone: n.online ? "ok" : "danger",
              }),
            ),
            el(
              "div",
              { class: "mono muted text-11" },
              `${n.os || "—"}/${n.arch || "—"} · 活跃 ${n.active_agents}${n.max_agents ? `/${n.max_agents}` : ""} Agents`,
            ),
            (n.harnesses?.length ?? 0) > 0
              ? harnessChips
              : el("div", { class: "muted text-11" }, "未上报驱动能力"),
          ),
        );
      }
      nodesPanel.appendChild(nodeList);
    }

    const arbiterBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "Arbiter 全记录 →");
    arbiterBtn.addEventListener("click", () => ctx.navigate("/nodes?tab=arbiter"));

    const arbiterPanel = el(
      "section",
      { class: "panel" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, "ARBITER · 裁决与未决升级"),
        arbiterBtn,
      ),
    );

    const escalations = st.swarmDetail?.escalations.filter((e) => !e.resolved) ?? [];
    if (escalations.length === 0 && arbiterRecords.length === 0) {
      arbiterPanel.appendChild(
        renderEmptyState("当前活跃蜂群运行平稳，暂无 Fresh Arbiter 裁决或未决升级记录。"),
      );
    } else {
      const arbBody = el("div", { class: "panel-body form-stack" });
      for (const esc of escalations.slice(0, 3)) {
        const resolveBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-sm",
            disabled: resolvingIds.has(esc.id),
            "data-overview-arbiter-resolve": esc.id,
          },
          resolvingIds.has(esc.id) ? "处理中…" : "标记已处理",
        ) as HTMLButtonElement;
        resolveBtn.addEventListener("click", () => void handleResolveEscalation(esc, resolveBtn));

        arbBody.appendChild(
          el(
            "div",
            { class: "arbiter-escalation-card" },
            el(
              "div",
              { class: "inline-bar row-between" },
              el("strong", { class: "mono" }, `升级 · @${esc.target_agent}`),
              el(
                "div",
                { class: "inline-bar" },
                renderStatusCode({ code: "ESCALATE", label: "待人类介入", tone: "danger", needsHuman: true }),
                resolveBtn,
              ),
            ),
            el("div", { class: "text-12" }, esc.question),
            esc.artifact_refs && esc.artifact_refs.length > 0
              ? el("div", { class: "inline-bar" }, ...esc.artifact_refs.map((u) => renderRefChip(u, refCb)))
              : null,
          ),
        );
      }
      for (const rec of arbiterRecords.slice(0, 5)) {
        arbBody.appendChild(
          el(
            "div",
            { class: "harness-card" },
            el(
              "div",
              { class: "inline-bar row-between" },
              el("span", { class: "mono fw-600" }, `@${rec.target_agent}`),
              renderStatusCode(describeArbiterDecision(rec.decision)),
            ),
            rec.reason ? el("div", { class: "fg2 text-12" }, rec.reason) : null,
            el(
              "div",
              { class: "inline-bar row-between text-11 mono muted" },
              el("span", undefined, `${rec.trigger_kind || "arbiter"} · ${formatClockTime(rec.created_at)}`),
              rec.snapshot_artifact ? renderRefChip(rec.snapshot_artifact, refCb) : null,
            ),
          ),
        );
      }
      arbiterPanel.appendChild(arbBody);
    }

    root.appendChild(el("div", { class: "two-col-grid" }, nodesPanel, arbiterPanel));
    clearChildren(container);
    container.appendChild(root);
  };

  let lastStatus: unknown;
  let lastSwarms: unknown;
  let lastActiveSwarmId: unknown;
  let lastDetail: unknown;
  let lastRooms: unknown;

  const syncAndRender = (force = false) => {
    const st = ctx.store.get();
    if (
      !force &&
      st.status === lastStatus &&
      st.swarms === lastSwarms &&
      st.activeSwarmId === lastActiveSwarmId &&
      st.swarmDetail === lastDetail &&
      st.rooms === lastRooms
    ) {
      return;
    }
    lastStatus = st.status;
    lastSwarms = st.swarms;
    lastActiveSwarmId = st.activeSwarmId;
    lastDetail = st.swarmDetail;
    lastRooms = st.rooms;
    render();
  };

  syncAndRender(true);
  return { update: () => syncAndRender(false) };
}
