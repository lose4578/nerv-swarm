// 视图 ④：Agents 与只读 Unified Diff（/agents）— 全员状态、ContextFootprint 与工作树补丁抽屉。

import type { AgentDiffResponse, AgentView, UsageSummary } from "@nerv/api-client";
import {
  describeAgentRole,
  describeAgentState,
  describeHealthBadge,
  describeUsageCoverage,
  formatClockTime,
  formatDurationMs,
  formatPercent,
  formatRelativeTime,
  formatTokens,
  formatUsageCost,
  formatWorktreeDiff,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import {
  renderCoverageBadge,
  renderEmptyState,
  renderIdChip,
  renderStatusCode,
  renderUnifiedDiff,
} from "../components/primitives";
import { formatApiErrorMessage, type AppContext } from "../context";
import { clearChildren, el } from "../dom";

function renderHotReviveBadge(agent: AgentView): HTMLElement | null {
  if (agent.state !== "stopped") return null;
  if (agent.holder_uds?.trim()) {
    return el(
      "span",
      {
        class: "status-code tone-info",
        title: `Holder UDS 活跃，@提及即可热重连复活：${agent.holder_uds}`,
        "data-agent-hot-revive": agent.name,
      },
      el("span", { class: "status-dot" }),
      "可热复活",
    );
  }
  return el(
    "span",
    {
      class: "status-code tone-idle",
      title: "无 holder_uds，唤醒时将冷启动重建进程",
      "data-agent-cold-stopped": agent.name,
    },
    "冷停机",
  );
}

function hasNativeTokenMetrics(u?: UsageSummary): boolean {
  return Boolean(
    u &&
      (u.usage_coverage !== "none" ||
        u.billable_input_tokens > 0 ||
        u.billable_output_tokens > 0 ||
        u.cache_read_tokens > 0 ||
        u.cache_write_tokens > 0),
  );
}

function renderAgentUsageSection(agentName: string, usage?: UsageSummary): HTMLElement {
  const cov = describeUsageCoverage(usage?.usage_coverage);
  const showTokens = hasNativeTokenMetrics(usage);
  const costText = formatUsageCost(usage);
  const turnsSub =
    usage && usage.turns > 0
      ? `${usage.usage_reported_turns}/${usage.turns} 回合上报`
      : "暂无回合遥测";
  const costSub =
    usage && usage.turns > 0
      ? `${usage.cost_known_turns} 已知 / ${usage.cost_unknown_turns} 未知`
      : "未观测";
  const durationVal =
    usage && usage.turns > 0 ? formatDurationMs(usage.total_duration_ms) : "—";
  const durationSub =
    usage && usage.turns > 0 ? `均 ${formatDurationMs(usage.avg_duration_ms)} · ${usage.turns}t` : "0 回合";

  return el(
    "div",
    { class: "form-stack", "data-agent-drawer-usage": agentName },
    el(
      "div",
      { class: "inline-bar row-between" },
      el("span", { class: "caps" }, "USAGE TELEMETRY"),
      el(
        "div",
        { class: "inline-bar" },
        renderCoverageBadge(cov),
        el("span", { class: "mono muted text-11" }, turnsSub),
      ),
    ),
    el(
      "div",
      { class: "footprint-grid" },
      el(
        "div",
        { class: "footprint-cell" },
        el("span", { class: "caps" }, "BILLABLE TOKENS"),
        el(
          "span",
          { class: "footprint-val" },
          showTokens && usage
            ? `${formatTokens(usage.billable_input_tokens)} / ${formatTokens(usage.billable_output_tokens)}`
            : "—",
        ),
        el("span", { class: "footprint-sub" }, "输入 / 输出"),
      ),
      el(
        "div",
        { class: "footprint-cell" },
        el("span", { class: "caps" }, "PROMPT CACHE"),
        el(
          "span",
          { class: "footprint-val" },
          showTokens && usage
            ? `${formatTokens(usage.cache_read_tokens)} / ${formatTokens(usage.cache_write_tokens)}`
            : "—",
        ),
        el("span", { class: "footprint-sub" }, "读 / 写"),
      ),
      el(
        "div",
        { class: "footprint-cell" },
        el("span", { class: "caps" }, "KNOWN COST"),
        el("span", { class: "footprint-val" }, costText),
        el("span", { class: "footprint-sub" }, costSub),
      ),
      el(
        "div",
        { class: "footprint-cell" },
        el("span", { class: "caps" }, "DURATION"),
        el("span", { class: "footprint-val" }, durationVal),
        el("span", { class: "footprint-sub" }, durationSub),
      ),
    ),
  );
}

/** 打开单个成员的 ContextFootprint 与只读 Unified Diff 抽屉（支持按文件筛选与基准 commit 切换）。 */
export function openAgentDiffDrawer(ctx: AppContext, swarmId: string, agent: AgentView): void {
  ctx.openDrawer({
    title: `${agent.name} · ${describeAgentRole(agent.role)}`,
    badge: agent.footprint?.badge ?? agent.state.toUpperCase(),
    render: (body) => {
      let disposed = false;
      let selectedFile = "";
      let baseRef = "";
      let loading = true;
      let diffData: AgentDiffResponse | null = null;
      let diffError = "";

      const candidateFiles = Array.from(
        new Set([
          ...(agent.worktree_diff?.changed_files ?? []),
          ...(agent.footprint?.touched_paths ?? []),
        ]),
      ).sort();

      const headerSlot = el("div", { class: "form-stack" });
      const controlsSlot = el("div", { class: "form-stack" });
      const diffSlot = el("div", { class: "form-stack" });

      const fp = agent.footprint;
      headerSlot.append(
        el(
          "div",
          { class: "inline-bar row-between" },
          el(
            "div",
            { class: "inline-bar" },
            renderStatusCode(describeAgentState(agent.state), agent.state === "working"),
            renderHotReviveBadge(agent),
            renderStatusCode(describeHealthBadge(fp?.badge)),
            el("span", { class: "tag-chip" }, agent.harness),
            agent.model ? el("span", { class: "tag-chip" }, agent.model) : null,
            agent.effort ? el("span", { class: "tag-chip" }, `effort:${agent.effort}`) : null,
          ),
          renderIdChip(agent.id, () => ctx.pushToast({ title: "已复制 Agent ID", tone: "neutral" })),
        ),
        // ContextFootprint 4 格核心遥测
        el(
          "div",
          { class: "footprint-grid", "data-agent-footprint": agent.name },
          el(
            "div",
            { class: "footprint-cell" },
            el("span", { class: "caps" }, "TURNS"),
            el("span", { class: "footprint-val" }, fp ? String(fp.age_turns) : "—"),
          ),
          el(
            "div",
            { class: "footprint-cell" },
            el("span", { class: "caps" }, "ERR STREAK"),
            el("span", { class: "footprint-val" }, fp ? String(fp.error_streak) : "—"),
          ),
          el(
            "div",
            { class: "footprint-cell" },
            el("span", { class: "caps" }, "COMPACT"),
            el("span", { class: "footprint-val" }, fp?.compact_count !== undefined ? String(fp.compact_count) : "—"),
          ),
          el(
            "div",
            { class: "footprint-cell" },
            el("span", { class: "caps" }, "CONTEXT FILL"),
            el("span", { class: "footprint-val" }, formatPercent(fp?.fill_ratio)),
          ),
        ),
        renderAgentUsageSection(agent.name, agent.usage),
        el(
          "dl",
          { class: "kv-grid" },
          el("dt", undefined, "工作树分支"),
          el("dd", { class: "mono" }, agent.worktree_branch || `${agent.workspace} (无托管分支)`),
          el("dt", undefined, "工作目录"),
          el("dd", { class: "mono" }, agent.work_dir || "—"),
          agent.holder_uds || agent.state === "stopped" ? el("dt", undefined, "热重连通道") : null,
          agent.holder_uds
            ? el("dd", { class: "mono", "data-agent-holder-uds": agent.name }, `可热复活 · ${agent.holder_uds}`)
            : agent.state === "stopped"
              ? el("dd", { class: "mono muted" }, "无 holder_uds（唤醒时将冷启动重建）")
              : null,
          el("dt", undefined, "算力节点 / 派生"),
          el(
            "dd",
            { class: "mono" },
            `${agent.node_id || "local"} · parent=${agent.parent_name || "human"} (depth=${agent.depth})`,
          ),
          el("dt", undefined, "改动摘要"),
          el(
            "dd",
            { class: "mono" },
            agent.worktree_diff_error
              ? `读取失败：${agent.worktree_diff_error}`
              : formatWorktreeDiff(agent.worktree_diff),
          ),
          fp?.owned_scope ? el("dt", undefined, "负责范围") : null,
          fp?.owned_scope ? el("dd", undefined, fp.owned_scope) : null,
          fp?.last_progress_at ? el("dt", undefined, "最近进展") : null,
          fp?.last_progress_at
            ? el("dd", { class: "mono" }, `${formatClockTime(fp.last_progress_at)} (${formatRelativeTime(fp.last_progress_at)})`)
            : null,
          fp?.last_error_fingerprint ? el("dt", undefined, "最近错误指纹") : null,
          fp?.last_error_fingerprint ? el("dd", { class: "mono" }, fp.last_error_fingerprint) : null,
        ),
      );

      if (fp?.touched_paths && fp.touched_paths.length > 0) {
        const chips = el("div", { class: "path-chip-list" });
        for (const p of fp.touched_paths) {
          const btn = el(
            "button",
            { type: "button", class: "id-chip", title: `仅看 ${p} 的 Diff` },
            p,
          );
          btn.addEventListener("click", () => {
            selectedFile = p;
            fileSel.value = candidateFiles.includes(p) ? p : "";
            fileInput.value = p;
            void loadDiff();
          });
          chips.appendChild(btn);
        }
        headerSlot.appendChild(
          el(
            "div",
            { class: "form-stack" },
            el("span", { class: "caps" }, `TOUCHED PATHS · ${fp.touched_paths.length}`),
            chips,
          ),
        );
      }

      // Diff 筛选控件
      const fileSel = el(
        "select",
        { class: "select mono flex-1", "data-diff-file-select": "true" },
        el("option", { value: "" }, `全部改动文件 (${candidateFiles.length})`),
        ...candidateFiles.map((f) => el("option", { value: f }, f)),
      ) as HTMLSelectElement;

      const fileInput = el("input", {
        type: "text",
        class: "input mono flex-1",
        placeholder: "按文件路径精确过滤（可选）",
        "data-diff-file-input": "true",
      }) as HTMLInputElement;

      const baseInput = el("input", {
        type: "text",
        class: "input mono",
        placeholder: "base commit（留空默认基准）",
        "data-diff-base-input": "true",
      }) as HTMLInputElement;

      const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新 Diff");

      fileSel.addEventListener("change", () => {
        selectedFile = fileSel.value;
        fileInput.value = selectedFile;
        void loadDiff();
      });

      const applyManualFilter = () => {
        selectedFile = fileInput.value.trim();
        baseRef = baseInput.value.trim();
        void loadDiff();
      };
      refreshBtn.addEventListener("click", applyManualFilter);
      fileInput.addEventListener("keydown", (ev) => {
        if (!ev.isComposing && ev.key === "Enter") {
          ev.preventDefault();
          applyManualFilter();
        }
      });
      baseInput.addEventListener("keydown", (ev) => {
        if (!ev.isComposing && ev.key === "Enter") {
          ev.preventDefault();
          applyManualFilter();
        }
      });

      controlsSlot.append(
        el("div", { class: "caps" }, "WORKTREE UNIFIED DIFF（只读）"),
        el("div", { class: "inline-bar" }, fileSel, refreshBtn),
        el("div", { class: "inline-bar" }, fileInput, baseInput),
      );

      const renderDiff = () => {
        clearChildren(diffSlot);
        if (loading) {
          diffSlot.appendChild(el("div", { class: "muted mono" }, "正在拉取工作树只读 Diff…"));
          return;
        }
        if (diffError) {
          diffSlot.appendChild(el("div", { class: "modal-error" }, `获取 Diff 失败：${diffError}`));
          return;
        }
        if (!diffData) return;

        const metaBar = el(
          "div",
          { class: "inline-bar row-between mono text-11 fg2", "data-diff-meta": "true" },
          el(
            "div",
            { class: "inline-bar" },
            el("span", undefined, `base_commit=${diffData.base_commit || "—"}`),
            diffData.file ? el("span", undefined, `· file=${diffData.file}`) : null,
          ),
          el(
            "div",
            { class: "inline-bar" },
            renderStatusCode({
              code: diffData.dirty ? "DIRTY" : "CLEAN",
              label: diffData.dirty ? "含未提交变更" : "工作树干净",
              tone: diffData.dirty ? "warn" : "ok",
            }),
            diffData.truncated
              ? renderStatusCode({ code: "TRUNCATED", label: "补丁超出单次上限已截断", tone: "warn" })
              : null,
          ),
        );

        diffSlot.append(metaBar, renderUnifiedDiff(diffData.patch));
      };

      const loadDiff = async () => {
        loading = true;
        diffError = "";
        renderDiff();
        try {
          const res = await ctx.getClient().getAgentDiff(swarmId, agent.name, {
            file: selectedFile || undefined,
            base: baseRef || undefined,
          });
          if (disposed) return;
          diffData = res;
        } catch (err) {
          if (disposed) return;
          diffError = formatApiErrorMessage(err);
        } finally {
          if (!disposed) {
            loading = false;
            renderDiff();
          }
        }
      };

      body.append(headerSlot, controlsSlot, diffSlot);
      void loadDiff();

      return () => {
        disposed = true;
      };
    },
  });
}

export function mountAgentsView(
  container: HTMLElement,
  ctx: AppContext,
  focusedAgentName?: string,
): { readonly update: () => void } {
  let stateFilter: "all" | "working" | "waiting" | "inactive" = "all";
  let autoOpenedFocus = false;

  const root = el("div", { class: "view-container", "data-view": "agents" });
  const swarmSel = el("select", { class: "select", "data-agents-swarm-select": "true" }) as HTMLSelectElement;
  const filterTabs = el("div", { class: "tabs" });
  const tableSlot = el("div");

  swarmSel.addEventListener("change", () => {
    if (swarmSel.value) {
      void ctx.selectSwarm(swarmSel.value);
    }
  });

  const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新");
  refreshBtn.addEventListener("click", () => {
    const sid = ctx.store.get().activeSwarmId;
    if (sid) void ctx.selectSwarm(sid);
    else void ctx.refreshAll();
  });

  const renderFilterTabs = () => {
    clearChildren(filterTabs);
    for (const [key, label] of [
      ["all", "全部"],
      ["working", "运行中"],
      ["waiting", "待命中"],
      ["inactive", "已停/终止"],
    ] as const) {
      const btn = el(
        "button",
        {
          type: "button",
          class: stateFilter === key ? "tab-btn active" : "tab-btn",
          "data-agents-filter": key,
        },
        label,
      );
      btn.addEventListener("click", () => {
        stateFilter = key;
        renderFilterTabs();
        renderTable();
      });
      filterTabs.appendChild(btn);
    }
  };

  const renderSwarmSelect = () => {
    const st = ctx.store.get();
    clearChildren(swarmSel);
    if (st.swarms.length === 0) {
      swarmSel.appendChild(el("option", { value: "" }, "暂无蜂群"));
      return;
    }
    for (const sw of st.swarms) {
      const opt = el(
        "option",
        { value: sw.id, selected: sw.id === st.activeSwarmId },
        `${resolveSwarmDisplayName(sw.id, st)} (${sw.agent_count})`,
      );
      swarmSel.appendChild(opt);
    }
    if (st.activeSwarmId) swarmSel.value = st.activeSwarmId;
  };

  const renderTable = () => {
    clearChildren(tableSlot);
    const st = ctx.store.get();
    const detail = st.swarmDetail;
    const swarmId = detail?.swarm.id ?? st.activeSwarmId ?? "";
    const allAgents = detail?.agents ?? [];

    const filtered = allAgents.filter((ag) => {
      if (stateFilter === "working") return ag.state === "working";
      if (stateFilter === "waiting") return ag.state === "waiting";
      if (stateFilter === "inactive") return ag.state === "stopped" || ag.state === "killed";
      return true;
    });

    if (!swarmId || allAgents.length === 0) {
      tableSlot.appendChild(
        renderEmptyState(
          st.swarms.length === 0
            ? "当前暂无蜂群，请先在总览创建蜂群。"
            : "当前蜂群尚未拉起任何 Agent 成员。",
          "前往总览",
          () => ctx.navigate("/overview"),
        ),
      );
      return;
    }

    if (filtered.length === 0) {
      tableSlot.appendChild(renderEmptyState("当前筛选条件下无匹配 Agent 成员。"));
      return;
    }

    const tbody = el("tbody");
    for (const ag of filtered) {
      const fp = ag.footprint;
      const diffBtn = el(
        "button",
        { type: "button", class: "btn btn-sm", "data-agent-diff-btn": ag.name },
        icon("diff", 12),
        "查看 Diff",
      );
      diffBtn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        openAgentDiffDrawer(ctx, swarmId, ag);
      });

      const fpSummary = fp
        ? `turns=${fp.age_turns} · err=${fp.error_streak} · cmp=${fp.compact_count ?? 0} · fill=${formatPercent(fp.fill_ratio)}`
        : "未上报足迹";
      const touchedCount = fp?.touched_paths?.length ?? 0;

      const row = el(
        "tr",
        {
          class:
            focusedAgentName && ag.name === focusedAgentName
              ? "cursor-pointer selected"
              : "cursor-pointer",
          "data-agent-row": ag.name,
        },
        el(
          "td",
          undefined,
          el(
            "div",
            { class: "inline-bar" },
            el("strong", { class: "mono" }, ag.name),
            el("span", { class: "tag-chip" }, describeAgentRole(ag.role)),
          ),
          el(
            "div",
            { class: "muted text-11 mono mt-2" },
            `parent=${ag.parent_name || "human"} · d${ag.depth}${ag.fork_from ? ` · fork:${ag.fork_from}` : ""}`,
          ),
        ),
        el(
          "td",
          undefined,
          el(
            "div",
            { class: "inline-bar" },
            renderStatusCode(describeAgentState(ag.state), ag.state === "working"),
            renderHotReviveBadge(ag),
          ),
        ),
        el(
          "td",
          undefined,
          el("div", { class: "mono" }, `${ag.harness}${ag.model ? ` / ${ag.model}` : ""}`),
          el(
            "div",
            { class: "muted text-11 mono mt-2" },
            `${ag.node_id || "local"}${ag.effort ? ` · ${ag.effort}` : ""}`,
          ),
        ),
        el(
          "td",
          undefined,
          el(
            "div",
            { class: "inline-bar" },
            renderStatusCode(describeHealthBadge(fp?.badge)),
            touchedCount > 0 ? el("span", { class: "muted text-11 mono" }, `${touchedCount} paths`) : null,
          ),
          el("div", { class: "muted text-11 mono mt-2" }, fpSummary),
        ),
        (() => {
          const u = ag.usage;
          const cov = describeUsageCoverage(u?.usage_coverage);
          const showTok = hasNativeTokenMetrics(u);
          const tokLine = showTok && u
            ? `in ${formatTokens(u.billable_input_tokens)} · out ${formatTokens(u.billable_output_tokens)} · cache ${formatTokens(u.cache_read_tokens)}R/${formatTokens(u.cache_write_tokens)}W`
            : u && u.turns > 0
              ? `${u.turns} 回合 · 无原生 Token 上报`
              : "暂无回合遥测";
          const durLine =
            u && u.turns > 0
              ? `总 ${formatDurationMs(u.total_duration_ms)} · 均 ${formatDurationMs(u.avg_duration_ms)}`
              : "—";
          return el(
            "td",
            { "data-agent-usage": ag.name },
            el(
              "div",
              { class: "inline-bar" },
              el("span", { class: "mono fw-600" }, formatUsageCost(u)),
              renderCoverageBadge(cov),
            ),
            el("div", { class: "muted text-11 mono mt-2" }, tokLine),
            el("div", { class: "muted text-11 mono mt-2" }, durLine),
          );
        })(),
        el(
          "td",
          undefined,
          el("div", { class: "mono" }, ag.worktree_branch || ag.workspace),
          el(
            "div",
            { class: "muted text-11 mono mt-2" },
            ag.worktree_diff_error ? "diff 读取异常" : formatWorktreeDiff(ag.worktree_diff),
          ),
        ),
        el("td", undefined, diffBtn),
      );
      row.addEventListener("click", () => openAgentDiffDrawer(ctx, swarmId, ag));
      tbody.appendChild(row);
    }

    tableSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el(
          "div",
          { class: "panel-head" },
          el(
            "span",
            { class: "caps" },
            `AGENTS · ${filtered.length}/${allAgents.length} · ${resolveSwarmDisplayName(swarmId, st)}`,
          ),
          el("span", { class: "mono muted text-11" }, "点击任意行或按钮展开只读 Unified Diff 与足迹详情"),
        ),
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "成员 / 角色"),
              el("th", undefined, "STATE"),
              el("th", undefined, "HARNESS / NODE"),
              el("th", undefined, "CONTEXT FOOTPRINT"),
              el("th", undefined, "USAGE / COST"),
              el("th", undefined, "WORKTREE / DIFF"),
              el("th", undefined, "ACTION"),
            ),
          ),
          tbody,
        ),
      ),
    );

    if (focusedAgentName && !autoOpenedFocus) {
      const hit = allAgents.find((a) => a.name === focusedAgentName || a.id === focusedAgentName);
      if (hit) {
        autoOpenedFocus = true;
        openAgentDiffDrawer(ctx, swarmId, hit);
      }
    }
  };

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "Agents 与工作树 Diff"),
      el("div", { class: "inline-bar" }, swarmSel, filterTabs, refreshBtn),
    ),
    tableSlot,
  );
  clearChildren(container);
  container.appendChild(root);

  let lastSwarms: unknown;
  let lastActiveSwarmId: unknown;
  let lastDetail: unknown;

  const update = (force = false) => {
    const st = ctx.store.get();
    if (
      !force &&
      st.swarms === lastSwarms &&
      st.activeSwarmId === lastActiveSwarmId &&
      st.swarmDetail === lastDetail
    ) {
      return;
    }
    lastSwarms = st.swarms;
    lastActiveSwarmId = st.activeSwarmId;
    lastDetail = st.swarmDetail;
    renderSwarmSelect();
    renderFilterTabs();
    renderTable();
  };
  update(true);

  return { update: () => update(false) };
}
