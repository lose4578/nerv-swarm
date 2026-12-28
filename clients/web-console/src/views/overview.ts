// 模块 ①：总览指挥台（Overview）— RFC-0003 §4.1。

import { NodeLifecycleState, OutcomeStatus, PromptMode, RuntimeState } from "@nerv/sdk-ts";
import {
  cliSwarmStart,
  countPendingMyProposals,
  formatClockTime,
  formatId,
  formatUsd,
  isHumanActionBlocked,
  NODE_STATE_SEMANTICS,
  resolveSwarmDisplayName,
  resolveSwarmStopLock,
  resolveSwarmSubtitle,
  STOP_PHASE_SEMANTICS,
} from "@nerv/ui-core";
import { renderCardApprovalAction } from "../components/card-approval";
import { icon } from "../components/icons";
import {
  renderEmptyState,
  renderSparkline,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openQuickStartDrawer } from "./quick-start";

/** 复用表单：一键新建 Swarm（支持内联创建 Project、选择 Launch Profile、展示等价 CLI）。 */
export function openCreateSwarmDrawer(ctx: AppContext): void {
  ctx.openDrawer({
    title: "新建 Swarm",
    badge: "START SWARM",
    render: (body) => {
      const st = ctx.store.get();
      const projectSelect = el(
        "select",
        { class: "select" },
        ...st.projects.map((p) => el("option", { value: p.projectId }, p.name || p.projectId)),
        el("option", { value: "__new__" }, "+ 新建 Project…"),
      ) as HTMLSelectElement;

      const newProjInput = el("input", {
        class: "input",
        type: "text",
        placeholder: "新 Project 名称（如 proj-nerv）",
      }) as HTMLInputElement;
      const newProjWrap = el("div", { class: "field" }, el("label", undefined, "新 Project 名称"), newProjInput);
      const syncProjVis = () => {
        newProjWrap.classList.toggle("hidden", projectSelect.value !== "__new__" && st.projects.length > 0);
      };
      projectSelect.addEventListener("change", syncProjVis);
      syncProjVis();

      const profileSelect = el(
        "select",
        { class: "select" },
        el("option", { value: "local" }, "local（内置零仪式预设）"),
        ...st.profiles.map((pr) =>
          el(
            "option",
            { value: pr.profileName },
            `${pr.profileName} · ${PromptMode[pr.promptMode] ?? pr.promptMode} · ${formatId(pr.profileDigest, 6, 4)}`,
          ),
        ),
      ) as HTMLSelectElement;

      const titleInput = el("input", {
        class: "input",
        type: "text",
        placeholder: "Swarm Brief 标题",
      }) as HTMLInputElement;
      const bodyInput = el("textarea", {
        class: "textarea",
        placeholder: "目标描述与约束…",
      }) as HTMLTextAreaElement;
      const repoLessCheck = el("input", { type: "checkbox" }) as HTMLInputElement;
      const noDefaultPromptCheck = el("input", { type: "checkbox" }) as HTMLInputElement;

      const cliLine = el("div", { class: "cli-preview" });
      const updateCli = () => {
        cliLine.textContent = cliSwarmStart({
          project: projectSelect.value === "__new__" ? newProjInput.value.trim() || "proj" : projectSelect.value,
          profile: profileSelect.value,
          title: titleInput.value.trim() || undefined,
          noDefaultPrompt: noDefaultPromptCheck.checked,
        });
      };
      for (const node of [projectSelect, newProjInput, profileSelect, titleInput, noDefaultPromptCheck]) {
        node.addEventListener("input", updateCli);
        node.addEventListener("change", updateCli);
      }
      updateCli();

      const cardSlot = el("div");
      const submitBtn = el("button", { type: "submit", class: "btn btn-primary" }, "启动 Swarm");

      const form = el(
        "form",
        { class: "form-stack" },
        el("div", { class: "field" }, el("label", undefined, "归属 Project"), projectSelect),
        newProjWrap,
        el("div", { class: "field" }, el("label", undefined, "Launch Profile"), profileSelect),
        el("div", { class: "field" }, el("label", undefined, "初始 Brief 标题"), titleInput),
        el("div", { class: "field" }, el("label", undefined, "初始 Brief 正文"), bodyInput),
        el("label", { class: "inline-bar" }, repoLessCheck, "无仓库短期执行群 (repo_less)"),
        el("label", { class: "inline-bar" }, noDefaultPromptCheck, "禁用默认角色提示 (no_default_prompt)"),
        cliLine,
        submitBtn,
        cardSlot,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          submitBtn.disabled = true;
          let projectId = projectSelect.value;
          if (projectId === "__new__" || !projectId) {
            const name = newProjInput.value.trim() || "default-project";
            const opProj = ctx.makeOpKey("projects");
            const pRes = await ctx.executeOp("创建 Project", opProj, () =>
              ctx.clients.swarm.createProject({ opKey: opProj, name, repoIds: [] }),
            );
            // S2-P1-12：前置 CreateProject 必须显式返回 ACCEPTED 回执与真实 project_id，缺 result 或非 ACCEPTED 一律中止下游 StartSwarm
            const createdId = pRes?.project?.projectId?.trim() ?? "";
            const projAccepted =
              Boolean(createdId) && pRes?.result?.status === OutcomeStatus.ACCEPTED;
            if (!projAccepted) {
              submitBtn.disabled = false;
              return;
            }
            projectId = createdId;
          }
          const opKey = ctx.makeOpKey(projectId);
          const res = await ctx.executeOp("启动 Swarm", opKey, () =>
            ctx.clients.swarm.startSwarm({
              opKey,
              projectId,
              profileName: profileSelect.value || "local",
              noDefaultPrompt: noDefaultPromptCheck.checked,
              initialBriefTitle: titleInput.value.trim(),
              initialBriefBody: bodyInput.value.trim(),
              repoLess: repoLessCheck.checked,
            }),
          );
          submitBtn.disabled = false;
          if (res?.pendingCardId) {
            clearChildren(cardSlot);
            cardSlot.appendChild(
              el(
                "div",
                { class: "needs-you-strip" },
                el("span", undefined, "超出节点 Delegation 包络，需要主权签字"),
                renderCardApprovalAction(ctx, {
                  cardId: res.pendingCardId,
                  label: "前往签字",
                  onDone: () => clearChildren(cardSlot),
                }),
              ),
            );
          } else if (res?.swarm?.swarmId) {
            await ctx.refreshAll();
            ctx.closeDrawer();
            ctx.navigate(`/chat/${encodeURIComponent(res.swarm.swarmId)}`);
          }
        })();
      });

      body.appendChild(form);
    },
  });
}

export function renderOverviewView(container: HTMLElement, ctx: AppContext): void {
  const st = ctx.store.get();
  const root = el("div", { class: "view-container" });

  // 页头：最显眼主按钮「一键开干」+ 保留次按钮「新建 Swarm」
  const quickStartBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-primary",
      "data-overview-action": "quick-start",
    },
    icon("launch", 14),
    "一键开干",
  );
  quickStartBtn.addEventListener("click", () => openQuickStartDrawer(ctx));

  const newSwarmBtn = el("button", { type: "button", class: "btn" }, icon("plus", 14), "新建 Swarm");
  newSwarmBtn.addEventListener("click", () => openCreateSwarmDrawer(ctx));

  const refreshBtn = el("button", { type: "button", class: "btn" }, icon("refresh", 14), "刷新");
  refreshBtn.addEventListener("click", () => void ctx.refreshAll());

  root.appendChild(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "总览指挥台"),
      el("div", { class: "inline-bar" }, refreshBtn, newSwarmBtn, quickStartBtn),
    ),
  );

  // NEEDS YOU 条（仅当有需要人类处理事项时出现，信号橙左边线）
  const pendingCards = st.dashboard.pendingCardsTotal;
  const pendingProposals = countPendingMyProposals(st);
  const humanBlocked = st.dashboard.inboxItems.filter(
    (i) => !i.seen && isHumanActionBlocked(i.kind),
  ).length;

  if (pendingCards > 0 || pendingProposals > 0 || humanBlocked > 0) {
    const goInbox = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "全部处理 →");
    goInbox.addEventListener("click", () => ctx.navigate("/inbox"));
    root.appendChild(
      el(
        "div",
        { class: "needs-you-strip" },
        el(
          "div",
          { class: "needs-you-items" },
          pendingCards > 0 && el("span", { class: "needs-you-chip mono" }, `◔ ${pendingCards} 主权卡待签`),
          pendingProposals > 0 && el("span", { class: "needs-you-chip mono" }, `◔ ${pendingProposals} 提案待我签`),
          humanBlocked > 0 && el("span", { class: "needs-you-chip mono" }, `◔ ${humanBlocked} 条人类待决`),
        ),
        goInbox,
      ),
    );
  }

  // VITALS 4 格大数字（mono 28px + Sparkline）
  const activeNodes = st.nodes.filter((n) => n.state === NodeLifecycleState.ACTIVE).length;
  const pendingNodes = st.nodes.filter((n) => n.state === NodeLifecycleState.PENDING).length;
  const blockedSwarms = st.dashboard.swarms.filter((s) => s.blockedAgents > 0).length;
  const workingAgents = st.dashboard.swarms.reduce((acc, s) => acc + s.workingAgents, 0);
  const waitingAgents = st.dashboard.swarms.reduce((acc, s) => acc + s.waitingAgents, 0);
  const totalAgents = Math.max(st.agents.length, workingAgents + waitingAgents);

  let totalUsdMicros: bigint | undefined;
  for (const s of st.dashboard.swarms) {
    if (s.estimatedUsdMicros !== undefined) {
      totalUsdMicros = (totalUsdMicros ?? 0n) + s.estimatedUsdMicros;
    }
  }
  const usdSeries = st.cacheMetrics
    .filter((m) => m.estimatedUsdMicros !== undefined)
    .map((m) => Number(m.estimatedUsdMicros!) / 1_000_000);
  const hasSpendTelemetry = totalUsdMicros !== undefined || usdSeries.length > 0;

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
          el("span", { class: "vital-num" }, `${activeNodes}/${st.nodes.length}`),
          renderSparkline(st.pulseBins.slice(-16)),
        ),
        el("span", { class: "vital-sub" }, `${pendingNodes} pending`),
      ),
      el(
        "div",
        { class: "vital-tile" },
        el("span", { class: "caps" }, "SWARMS"),
        el("div", { class: "vital-num-row" }, el("span", { class: "vital-num" }, String(st.dashboard.swarms.length))),
        el("span", { class: "vital-sub" }, `${blockedSwarms} blocked`),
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
        { class: "vital-tile", "data-vital-tile": "spend" },
        el("span", { class: "caps" }, "EST. SPEND"),
        el(
          "div",
          { class: "vital-num-row" },
          el("span", { class: "vital-num" }, hasSpendTelemetry ? formatUsd(totalUsdMicros) : "—"),
          usdSeries.length >= 2 ? renderSparkline(usdSeries) : null,
        ),
        el("span", { class: "vital-sub" }, hasSpendTelemetry ? "已接入计费遥测" : "未接入计费遥测"),
      ),
    ),
  );

  // SWARMS 表格（零静默截断）
  const starMapBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-ghost btn-sm",
      "data-overview-action": "open-star-map",
    },
    "蜂群星图 →",
  );
  starMapBtn.addEventListener("click", () => ctx.navigate("/map"));

  const swarmPanel = el(
    "section",
    { class: "panel" },
    el(
      "div",
      { class: "panel-head" },
      el("span", { class: "caps" }, `SWARMS · ${st.dashboard.swarms.length}`),
      el(
        "div",
        { class: "inline-bar" },
        el("span", { class: "mono muted" }, `pending_cards_total=${st.dashboard.pendingCardsTotal}`),
        starMapBtn,
      ),
    ),
  );

  if (st.dashboard.swarms.length === 0) {
    swarmPanel.appendChild(
      renderEmptyState(
        "暂无活跃 Swarm：点击「一键开干」快速启动领路 Agent，由它代劳拉起子 Worker 并开始协作。",
        "一键开干",
        () => openQuickStartDrawer(ctx),
      ),
    );
  } else {
    const tbody = el("tbody");
    for (const sw of st.dashboard.swarms) {
      const displayName = resolveSwarmDisplayName(sw.swarmId, st);
      const subtitle = resolveSwarmSubtitle(sw.swarmId, st);
      const stopLock = resolveSwarmStopLock(sw.swarmId, st);
      const deadAgents = st.agents.filter(
        (a) => a.swarmId === sw.swarmId && a.runtimeState === RuntimeState.DEAD,
      ).length;

      const nameBtn = el(
        "button",
        {
          type: "button",
          class: "swarm-name-btn",
          "data-swarm-display-name": sw.swarmId,
        },
        displayName,
      );
      nameBtn.addEventListener("click", () => ctx.navigate(`/chat/${encodeURIComponent(sw.swarmId)}`));

      const chatBtn = el("button", { type: "button", class: "btn btn-sm" }, "对话");
      chatBtn.addEventListener("click", () => ctx.navigate(`/chat/${encodeURIComponent(sw.swarmId)}`));

      const mapBtn = el(
        "button",
        { type: "button", class: "btn btn-sm", "data-swarm-map-btn": sw.swarmId },
        "图谱",
      );
      mapBtn.addEventListener("click", () => ctx.navigate(`/map/${encodeURIComponent(sw.swarmId)}`));

      const projectId = (
        sw.projectId ||
        st.swarms.find((s) => s.swarmId === sw.swarmId)?.projectId ||
        ""
      ).trim();
      const forumBtn = projectId
        ? (() => {
            const b = el(
              "button",
              {
                type: "button",
                class: "btn btn-ghost btn-sm",
                "data-swarm-forum-btn": projectId,
              },
              "项目论坛 ↗",
            );
            b.addEventListener("click", () =>
              ctx.navigate(`/forums/project/${encodeURIComponent(projectId)}`),
            );
            return b;
          })()
        : null;

      const stopBtn = el(
        "button",
        { type: "button", class: stopLock ? "btn btn-signal btn-sm" : "btn btn-danger btn-sm" },
        stopLock ? "恢复运行" : "STOP",
      );
      stopBtn.addEventListener("click", () =>
        ctx.openStopGate({ kind: "swarm", targetId: sw.swarmId }),
      );

      const statusCellContent = stopLock
        ? el(
            "span",
            { "data-swarm-stop-badge": sw.swarmId },
            renderStatusCode({
              ...STOP_PHASE_SEMANTICS[stopLock.phase],
              code: `${STOP_PHASE_SEMANTICS[stopLock.phase].code} · e#${stopLock.stopEpoch.toString()}`,
            }),
          )
        : renderStatusCode({
            code: (sw.statusBadge || "IDLE").toUpperCase(),
            label: sw.statusBadge || "idle",
            tone:
              sw.pendingSovereignCards > 0
                ? "signal"
                : sw.blockedAgents > 0
                  ? "warn"
                  : "neutral",
            needsHuman: sw.pendingSovereignCards > 0,
            live: sw.workingAgents > 0,
          });

      const agentsCellContent = el(
        "div",
        { class: "inline-bar mono" },
        el("span", undefined, `${sw.workingAgents}W · ${sw.waitingAgents}◷ · ${sw.blockedAgents}■`),
        deadAgents > 0
          ? el(
              "span",
              { class: "status-code tone-danger", "data-swarm-dead-badge": sw.swarmId },
              `${deadAgents} DEAD`,
            )
          : null,
      );

      tbody.appendChild(
        el(
          "tr",
          { "data-swarm-row": sw.swarmId },
          el(
            "td",
            undefined,
            el("div", undefined, nameBtn),
            subtitle ? el("div", { class: "muted text-11 mt-2" }, subtitle) : null,
          ),
          el("td", undefined, statusCellContent),
          el("td", undefined, agentsCellContent),
          el("td", { class: "num-right" }, sw.unreadInboxCount > 0 ? String(sw.unreadInboxCount) : "0"),
          el("td", { class: "num-right" }, sw.pendingSovereignCards > 0 ? `◔ ${sw.pendingSovereignCards}` : "0"),
          el("td", { class: "num-right" }, formatUsd(sw.estimatedUsdMicros)),
          el("td", undefined, el("div", { class: "inline-bar" }, chatBtn, mapBtn, forumBtn, stopBtn)),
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
            el("th", undefined, "项目"),
            el("th", undefined, "STATUS"),
            el("th", undefined, "AGENTS"),
            el("th", { class: "num-right" }, "INBOX"),
            el("th", { class: "num-right" }, "SOVEREIGN"),
            el("th", { class: "num-right" }, "SPEND"),
            el("th", undefined, "ACTIONS"),
          ),
        ),
        tbody,
      ),
    );
    if (st.truncatedSwarms > 0 || st.dashboard.pendingCardsTotal > 0) {
      swarmPanel.appendChild(
        el(
          "div",
          { class: "table-footer-note" },
          el(
            "span",
            undefined,
            st.truncatedSwarms > 0
              ? `truncated_count=${st.truncatedSwarms}（尚有未展开 Swarm）`
              : "已显示全部可见 Swarm",
          ),
          el("span", undefined, `pending_cards_total=${st.dashboard.pendingCardsTotal}（永不静默截断）`),
        ),
      );
    }
  }
  root.appendChild(swarmPanel);

  // 下半双栏：NODES 简表 + RECENT ACTIVITY
  const nodesPanel = el(
    "section",
    { class: "panel" },
    el(
      "div",
      { class: "panel-head" },
      el("span", { class: "caps" }, `NODES · ${st.nodes.length}`),
      (() => {
        const b = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "拓扑与矩阵 →");
        b.addEventListener("click", () => ctx.navigate("/nodes"));
        return b;
      })(),
    ),
  );
  if (st.nodes.length === 0) {
    nodesPanel.appendChild(renderEmptyState("尚未发现集群节点。"));
  } else {
    nodesPanel.appendChild(
      el(
        "table",
        { class: "data-table" },
        el(
          "tbody",
          undefined,
          ...st.nodes.slice(0, 8).map((n) => {
            const row = el(
              "tr",
              { class: "cursor-pointer" },
              el("td", { class: "mono" }, n.nodeId),
              el("td", undefined, renderStatusCode(NODE_STATE_SEMANTICS[n.state])),
              el("td", { class: "mono fg2" }, n.directLatencyMs ? `${n.directLatencyMs}ms` : n.relayRegion || "—"),
              el("td", { class: "mono fg2" }, `${n.beacon?.harnesses.length ?? 0} harness`),
            );
            row.addEventListener("click", () => ctx.navigate(`/nodes/${encodeURIComponent(n.nodeId)}`));
            return row;
          }),
        ),
      ),
    );
  }

  const activityPanel = el(
    "section",
    { class: "panel" },
    el("div", { class: "panel-head" }, el("span", { class: "caps" }, "RECENT ACTIVITY · L1")),
  );
  if (st.activities.length === 0) {
    activityPanel.appendChild(renderEmptyState("等待 L1 流增量事件或操作回执…"));
  } else {
    activityPanel.appendChild(
      el(
        "table",
        { class: "data-table" },
        el(
          "tbody",
          undefined,
          ...st.activities.slice(0, 10).map((act) =>
            el(
              "tr",
              undefined,
              el("td", { class: "mono muted" }, formatClockTime({ seconds: BigInt(Math.floor(act.timestampMs / 1000)), nanos: 0 } as never)),
              el("td", { class: "mono fg2" }, formatId(act.scope, 8, 4)),
              el("td", undefined, act.summary),
            ),
          ),
        ),
      ),
    );
  }

  root.appendChild(el("div", { class: "two-col-grid" }, nodesPanel, activityPanel));
  clearChildren(container);
  container.appendChild(root);
}
