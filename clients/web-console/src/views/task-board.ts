// AGY Swarm 风格结构化任务看板、Goal/Brief 编辑器与可视化任务发布面板（零 innerHTML / 零内联 style）。

import {
  ChannelKind,
  GovernedResourceKind,
  OutcomeStatus,
  RuntimeState,
  type Agent,
  type ChannelInfo,
} from "@nerv/sdk-ts";
import {
  SwarmTaskPriority,
  SwarmTaskStatus,
  type PublishTaskResponse,
  type SwarmTask,
} from "@nerv/sdk-ts/v1alpha1";
import {
  describeAgentState,
  formatId,
  resolveSwarmDisplayName,
  type SemanticTone,
} from "@nerv/ui-core";
import { isDirectApprovalEnabled } from "../components/card-approval";
import { mountModalShell, openFormModal } from "../components/modal";
import { renderStatusCode } from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export interface TaskBoardMountOptions {
  readonly swarmId: string;
  readonly getMembers: () => readonly Agent[];
  readonly getChannels: () => readonly ChannelInfo[];
  readonly isStopLocked: () => boolean;
  readonly onJumpToMessage: (channel: string, eventUri?: string) => void;
  readonly onOpenAgent: (agent: Agent) => void;
}

export interface TaskBoardHandle {
  readonly refresh: () => Promise<void>;
  readonly update: () => void;
  readonly openPublishInline: () => void;
  readonly destroy: () => void;
}

export interface PublishTaskModalOptions {
  readonly swarmId: string;
  readonly members: readonly Agent[];
  readonly channels: readonly ChannelInfo[];
  readonly defaultChannel?: string;
  readonly isStopLocked?: boolean;
  readonly onPublished?: (res: PublishTaskResponse, channel: string) => void;
}

const STATUS_COLUMNS: readonly {
  readonly status: SwarmTaskStatus;
  readonly key: string;
  readonly label: string;
  readonly tone: SemanticTone;
}[] = [
  { status: SwarmTaskStatus.OPEN, key: "OPEN", label: "待处理 OPEN", tone: "info" },
  { status: SwarmTaskStatus.IN_PROGRESS, key: "IN_PROGRESS", label: "进行中 IN_PROGRESS", tone: "signal" },
  { status: SwarmTaskStatus.BLOCKED, key: "BLOCKED", label: "阻塞 BLOCKED", tone: "warn" },
  { status: SwarmTaskStatus.DONE, key: "DONE", label: "已完成 DONE", tone: "ok" },
];

const PRIORITY_OPTIONS: readonly { readonly value: SwarmTaskPriority; readonly label: string }[] = [
  { value: SwarmTaskPriority.LOW, label: "LOW · 低" },
  { value: SwarmTaskPriority.NORMAL, label: "NORMAL · 普通" },
  { value: SwarmTaskPriority.HIGH, label: "HIGH · 高" },
  { value: SwarmTaskPriority.URGENT, label: "URGENT · 紧急" },
];

function describePriority(p: SwarmTaskPriority): { code: string; tone: SemanticTone; label: string } {
  switch (p) {
    case SwarmTaskPriority.URGENT:
      return { code: "URGENT", tone: "danger", label: "紧急优先级" };
    case SwarmTaskPriority.HIGH:
      return { code: "HIGH", tone: "signal", label: "高优先级" };
    case SwarmTaskPriority.LOW:
      return { code: "LOW", tone: "idle", label: "低优先级" };
    default:
      return { code: "NORMAL", tone: "info", label: "普通优先级" };
  }
}

const GOAL_BODY_COLLAPSE_THRESHOLD = 140;

/** 判断 Swarm 目标正文是否较长或含多行，默认折叠为 2 行预览。 */
export function isGoalBodyCollapsible(body: string): boolean {
  const normalized = body.trim();
  if (!normalized) return false;
  return normalized.length > GOAL_BODY_COLLAPSE_THRESHOLD || normalized.includes("\n");
}

/** 渲染任务卡头部精简优先级与阻塞标签（URGENT/HIGH/BLOCKED 醒目，普通/低优极简弱化不挤占标题宽度）。 */
function renderTaskPriorityBadges(task: SwarmTask): HTMLSpanElement {
  const isBlocked = task.status === SwarmTaskStatus.BLOCKED || Boolean(task.blockedReason.trim());
  const isUrgent = task.priority === SwarmTaskPriority.URGENT;
  const isHigh = task.priority === SwarmTaskPriority.HIGH;
  const prio = describePriority(task.priority);
  const badges = el("span", { class: "task-card-badges" });

  if (isUrgent) {
    badges.appendChild(el("span", { class: "task-prio-tag task-prio-urgent", title: prio.label }, prio.code));
  } else if (isHigh) {
    badges.appendChild(el("span", { class: "task-prio-tag task-prio-high", title: prio.label }, prio.code));
  }
  if (isBlocked) {
    badges.appendChild(
      el("span", { class: "task-prio-tag task-prio-blocked", title: "任务处于阻塞状态" }, "BLOCKED"),
    );
  }
  if (!isUrgent && !isHigh && !isBlocked) {
    badges.appendChild(
      el("span", {
        class: "task-prio-dot",
        title: `${prio.code} · ${prio.label}`,
        "aria-label": prio.label,
      }),
    );
  }
  return badges;
}

/** 渲染紧凑负责人短徽章（点击阻断冒泡，直接打开 Agent 活动抽屉，不误触卡片折叠）。 */
function renderCompactAssignee(
  task: SwarmTask,
  assignee: Agent | undefined,
  onOpenAgent: (ag: Agent) => void,
): HTMLElement {
  if (!assignee) {
    return el(
      "span",
      { class: "mono muted text-11 task-unassigned-chip", "data-task-unassigned": "true" },
      task.assigneeAgentId ? `@${formatId(task.assigneeAgentId)}` : "待分配",
    );
  }
  const stateBadge = describeAgentState(assignee.runtimeState, assignee.blockedKind);
  const dotCls = ["task-assignee-dot", `tone-${stateBadge.tone}`, stateBadge.live ? "live" : ""]
    .filter(Boolean)
    .join(" ");
  const displayName = assignee.name || formatId(assignee.agentId);
  const btn = el(
    "button",
    {
      type: "button",
      class: "task-assignee-btn",
      title: `查看 ${displayName} 活动时间线 · ${stateBadge.label}`,
      "data-task-assignee-btn": assignee.agentId,
    },
    el("span", { class: dotCls, "aria-hidden": "true" }),
    el("span", { class: "mono task-assignee-name" }, `@${displayName}`),
  );
  btn.addEventListener("click", (ev) => {
    ev.stopPropagation();
    onOpenAgent(assignee);
  });
  return btn;
}

function collectPublicChannels(channels: readonly ChannelInfo[], fallback = "main"): string[] {
  const names = new Set<string>(["main"]);
  if (fallback && !fallback.startsWith("dm.")) names.add(fallback);
  for (const c of channels) {
    if (c.kind !== ChannelKind.DM && c.channel && !c.channel.startsWith("dm.")) {
      names.add(c.channel);
    }
  }
  return Array.from(names);
}

/** 可视化编辑 Swarm Goal / Brief（使用结构化模态框发起 SWARM_BRIEF 提案，替代隐藏 /brief 命令）。 */
export async function openEditBriefModal(ctx: AppContext, swarmId: string): Promise<boolean> {
  if (!swarmId) return false;
  const sw = ctx.store.get().swarms.find((s) => s.swarmId === swarmId);
  const currentTitle = sw?.brief?.title ?? "";
  const currentBody = sw?.brief?.body ?? "";
  const baseRev = sw?.brief?.rev ?? 0n;

  const vals = await openFormModal({
    title: `编辑 Swarm 目标 · ${resolveSwarmDisplayName(swarmId, ctx.store.get())}`,
    badge: `BRIEF REV ${baseRev.toString()}`,
    description: "提交后将发起 SWARM_BRIEF 治理提案，单签主权或签字生效后自动更新团队目标。",
    confirmLabel: "提交目标更新",
    fields: [
      {
        name: "title",
        label: "目标标题",
        value: currentTitle,
        placeholder: "例如：重构前端任务看板与子 Agent 活动回放",
        required: true,
      },
      {
        name: "body",
        label: "目标说明与验收标准",
        type: "textarea",
        value: currentBody,
        placeholder: "写明项目范围、核心交付物、约束边界与验收标准…",
        required: true,
      },
    ],
  });
  if (!vals) return false;

  const opKey = ctx.makeOpKey(swarmId);
  const res = await ctx.executeOp("更新 Swarm 目标 (Brief)", opKey, () =>
    ctx.clients.federation.propose({
      opKey,
      resourceKind: GovernedResourceKind.SWARM_BRIEF,
      resourceKey: swarmId,
      baseRev,
      typedDelta: new TextEncoder().encode(
        JSON.stringify({
          title: vals.title.trim(),
          body: vals.body.trim(),
        }),
      ),
    }),
  );
  if (!res) return false;

  const myCardId = (res.myCardId ?? "").trim();
  if (myCardId) {
    const directEnabled = isDirectApprovalEnabled(ctx.store.get());
    ctx.pushToast({
      title: "Swarm 目标更新提案已发起",
      detail: directEnabled
        ? "可直接点击同意/拒绝批复生效，或在收件箱中处理"
        : "请前往 TCB 确认页签署后生效",
      tone: "signal",
      cardId: myCardId,
    });
  } else {
    ctx.pushToast({
      title: "Swarm 目标更新提案已提交",
      detail: "已进入治理流转，生效后将同步刷新 Brief",
      tone: "ok",
    });
  }
  void ctx.refreshAll();
  return true;
}

/** 构造复用的「发布任务」表单（供任务看板内联面板与对话页快捷弹窗共用）。 */
function buildPublishTaskForm(
  ctx: AppContext,
  opts: {
    readonly swarmId: string;
    readonly members: readonly Agent[];
    readonly channels: readonly ChannelInfo[];
    readonly defaultChannel?: string;
    readonly isStopLocked?: boolean;
    readonly onCancel?: () => void;
    readonly onPublished: (res: PublishTaskResponse, channel: string) => void;
  },
): HTMLFormElement {
  const titleInput = el("input", {
    class: "input",
    type: "text",
    placeholder: "任务标题（必填，例如：修复子 Agent 抽屉历史回放）",
    "data-task-field": "title",
  }) as HTMLInputElement;

  const bodyInput = el("textarea", {
    class: "textarea",
    rows: "3",
    placeholder: "任务说明、上下文约束与验收标准…",
    "data-task-field": "body",
  }) as HTMLTextAreaElement;

  const prioritySel = el(
    "select",
    { class: "select", "data-task-field": "priority" },
    ...PRIORITY_OPTIONS.map((p) =>
      el(
        "option",
        {
          value: String(p.value),
          selected: p.value === SwarmTaskPriority.NORMAL ? true : undefined,
        },
        p.label,
      ),
    ),
  ) as HTMLSelectElement;
  prioritySel.value = String(SwarmTaskPriority.NORMAL);

  const workstreamInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "工作主线标签（可选，如 frontend / backend / qa）",
    "data-task-field": "workstream",
  }) as HTMLInputElement;

  const assigneeSel = el(
    "select",
    { class: "select", "data-task-field": "assigneeAgentId" },
    el("option", { value: "" }, "自动交由 Coordinator / 待分配"),
    ...opts.members.map((ag) => {
      const deadMark = ag.runtimeState === RuntimeState.DEAD ? " [DEAD]" : "";
      return el(
        "option",
        { value: ag.agentId },
        `${ag.name || formatId(ag.agentId)} · ${ag.role}${deadMark}`,
      );
    }),
  ) as HTMLSelectElement;
  assigneeSel.value = "";

  const channelNames = collectPublicChannels(opts.channels, opts.defaultChannel || "main");
  const initialChan =
    opts.defaultChannel && channelNames.includes(opts.defaultChannel) ? opts.defaultChannel : "main";
  const channelSel = el(
    "select",
    { class: "select mono", "data-task-field": "channel" },
    ...channelNames.map((ch) =>
      el("option", { value: ch, selected: ch === initialChan ? true : undefined }, `#${ch}`),
    ),
  ) as HTMLSelectElement;
  channelSel.value = initialChan;

  const wakeCheck = el("input", {
    type: "checkbox",
    checked: true,
    "data-task-field": "wakeAssignee",
  }) as HTMLInputElement;
  wakeCheck.checked = true;

  const errorSlot = el("div", { class: "modal-error hidden", role: "alert", "data-task-form-error": "true" });
  const showError = (msg: string) => {
    clearChildren(errorSlot);
    errorSlot.appendChild(document.createTextNode(msg));
    errorSlot.classList.remove("hidden");
  };

  const submitBtn = el(
    "button",
    {
      type: "submit",
      class: "btn btn-primary btn-sm",
      disabled: opts.isStopLocked ? true : undefined,
      "data-task-action": "submit-publish",
    },
    "发布任务",
  ) as HTMLButtonElement;
  submitBtn.disabled = Boolean(opts.isStopLocked);

  const cancelBtn = opts.onCancel
    ? (() => {
        const b = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "取消");
        b.addEventListener("click", opts.onCancel);
        return b;
      })()
    : null;

  const form = el(
    "form",
    { class: "form-stack task-publish-form", "data-task-publish-form": "true" },
    errorSlot,
    el("div", { class: "field" }, el("label", undefined, "任务标题 *"), titleInput),
    el("div", { class: "field" }, el("label", undefined, "任务说明 / 验收标准"), bodyInput),
    el(
      "div",
      { class: "task-form-grid" },
      el("div", { class: "field" }, el("label", undefined, "优先级"), prioritySel),
      el("div", { class: "field" }, el("label", undefined, "工作主线 (workstream)"), workstreamInput),
      el("div", { class: "field" }, el("label", undefined, "指派执行者"), assigneeSel),
      el("div", { class: "field" }, el("label", undefined, "投放频道"), channelSel),
    ),
    el(
      "div",
      { class: "inline-bar row-between" },
      el("label", { class: "swarm-map-toggle" }, wakeCheck, "同步在频道 @ 唤醒执行者"),
      el("div", { class: "inline-bar" }, cancelBtn, submitBtn),
    ),
  );

  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      errorSlot.classList.add("hidden");
      if (opts.isStopLocked) {
        showError("当前项目处于急停锁定状态，恢复运行后方可发布任务。");
        return;
      }
      const title = titleInput.value.trim();
      if (!title) {
        showError("请填写任务标题。");
        if (typeof titleInput.focus === "function") titleInput.focus();
        return;
      }
      submitBtn.disabled = true;
      const targetChannel = channelSel.value.trim() || "main";
      const opKey = ctx.makeOpKey(`task:${opts.swarmId}`);
      try {
        const res = await ctx.executeOp(`发布任务：${title}`, opKey, () =>
          ctx.v1alpha1.taskBoard.publishTask({
            opKey,
            swarmId: opts.swarmId,
            title,
            body: bodyInput.value.trim(),
            priority: Number(prioritySel.value) as SwarmTaskPriority,
            workstream: workstreamInput.value.trim(),
            assigneeAgentId: assigneeSel.value.trim(),
            channel: targetChannel,
            wakeAssignee: wakeCheck.checked,
          }),
        );
        if (!res || res.result?.status === OutcomeStatus.REJECTED) {
          showError(res?.result?.reason || "发布任务被服务端拒绝");
          return;
        }
        opts.onPublished(res, targetChannel);
      } finally {
        submitBtn.disabled = Boolean(opts.isStopLocked);
      }
    })();
  });

  return form;
}

/** 快捷「+ 发布任务」弹窗（供对话页工具条一键唤起）。 */
export function openPublishTaskModal(ctx: AppContext, opts: PublishTaskModalOptions): void {
  if (!opts.swarmId) return;
  const shell = mountModalShell({
    title: `发布任务 · ${resolveSwarmDisplayName(opts.swarmId, ctx.store.get())}`,
    badge: "PUBLISH TASK",
    boxClass: "task-publish-modal",
    onCancel: () => shell.close(),
  });
  shell.footer.classList.add("hidden");
  const form = buildPublishTaskForm(ctx, {
    swarmId: opts.swarmId,
    members: opts.members,
    channels: opts.channels,
    defaultChannel: opts.defaultChannel,
    isStopLocked: opts.isStopLocked,
    onCancel: () => shell.close(),
    onPublished: (res, channel) => {
      shell.close();
      opts.onPublished?.(res, channel);
    },
  });
  shell.body.appendChild(form);
}

/** 挂载「任务看板」完整视图面板（Goal/Brief 卡片 + 发布任务面板 + 状态分组任务卡 + 实时成员概览条）。 */
export function mountTaskBoardPanel(
  container: HTMLElement,
  ctx: AppContext,
  opts: TaskBoardMountOptions,
): TaskBoardHandle {
  let disposed = false;
  let tasks: SwarmTask[] = [];
  let loading = false;
  let loadError = "";
  let publishPanelOpen = false;
  let statusFilter: "ALL" | SwarmTaskStatus = "ALL";
  let workstreamFilter = "";
  let assigneeFilter = "";
  let lastPublishedNotice: { title: string; channel: string; eventUri: string; boardSeq: bigint } | null = null;
  let lastGoalSig = "";
  let lastColumnsSig = "";
  let lastMembersSig = "";
  // 默认全部卡片折叠、4 列展开、长目标正文折叠；后台刷新/心跳绝不重置这些集合与状态
  const expandedTaskIds = new Set<string>();
  const collapsedColumns = new Set<string>();
  let goalBodyExpanded = false;
  let expandAllBtn: HTMLButtonElement | null = null;

  const root = el("div", { class: "task-board-shell", "data-task-board-root": "true" });
  const goalSlot = el("div");
  const publishSlot = el("div");
  const noticeSlot = el("div");
  const filterSlot = el("div");
  const columnsSlot = el("div", { class: "task-board-columns", "data-task-board-columns": "true" });
  const membersSlot = el("div");

  root.append(goalSlot, publishSlot, noticeSlot, filterSlot, columnsSlot, membersSlot);
  clearChildren(container);
  container.appendChild(root);

  const findMember = (agentId: string): Agent | undefined => {
    if (!agentId) return undefined;
    return (
      opts.getMembers().find((a) => a.agentId === agentId) ??
      ctx.store.get().agents.find((a) => a.agentId === agentId)
    );
  };

  const computeGoalSig = (): string => {
    const sw = ctx.store.get().swarms.find((s) => s.swarmId === opts.swarmId);
    return `${sw?.brief?.rev?.toString() ?? "0"}|${sw?.brief?.title ?? ""}|${sw?.brief?.body ?? ""}|${opts.isStopLocked() ? "1" : "0"}|${publishPanelOpen ? "1" : "0"}|${goalBodyExpanded ? "1" : "0"}`;
  };

  const renderGoalCard = () => {
    clearChildren(goalSlot);
    const st = ctx.store.get();
    const sw = st.swarms.find((s) => s.swarmId === opts.swarmId);
    const rev = sw?.brief?.rev?.toString() ?? "0";
    const stopLocked = opts.isStopLocked();
    const rawBody = sw?.brief?.body || "";
    const displayBody =
      rawBody || "尚未填写项目目标说明，点击右上角「编辑目标」即可可视化发起目标更新。";
    const collapsible = isGoalBodyCollapsible(rawBody);
    const isBodyCollapsed = collapsible && !goalBodyExpanded;

    const editBriefBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        "data-task-action": "edit-brief",
      },
      "编辑目标",
    );
    editBriefBtn.addEventListener("click", () => void openEditBriefModal(ctx, opts.swarmId));

    const publishBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-primary btn-sm",
        disabled: stopLocked ? true : undefined,
        "data-task-action": "toggle-publish",
      },
      publishPanelOpen ? "收起发布面板" : "+ 发布任务",
    ) as HTMLButtonElement;
    publishBtn.disabled = stopLocked;
    publishBtn.addEventListener("click", () => {
      publishPanelOpen = !publishPanelOpen;
      lastGoalSig = computeGoalSig();
      renderGoalCard();
      renderPublishPanel();
    });

    const goalToggleBtn = collapsible
      ? (() => {
          const btn = el(
            "button",
            {
              type: "button",
              class: "btn btn-ghost btn-sm task-goal-toggle-btn",
              "data-task-action": "toggle-goal-body",
              "aria-expanded": goalBodyExpanded ? "true" : "false",
            },
            goalBodyExpanded ? "收起目标" : "展开目标",
          );
          btn.addEventListener("click", () => {
            goalBodyExpanded = !goalBodyExpanded;
            lastGoalSig = computeGoalSig();
            renderGoalCard();
          });
          return btn;
        })()
      : null;

    goalSlot.appendChild(
      el(
        "section",
        { class: "panel task-goal-card", "data-task-board-goal": "true" },
        el(
          "div",
          { class: "panel-head" },
          el(
            "div",
            { class: "inline-bar" },
            el("span", { class: "caps" }, `SWARM GOAL · BRIEF REV ${rev}`),
            el("strong", undefined, sw?.brief?.title || "未设定 Swarm 目标标题"),
          ),
          el("div", { class: "inline-bar" }, editBriefBtn, publishBtn),
        ),
        el(
          "div",
          { class: "panel-body task-goal-body-wrap" },
          el(
            "div",
            {
              class: isBodyCollapsed
                ? "task-goal-body is-clamped text-13 fg2"
                : collapsible
                  ? "task-goal-body is-expanded text-13 fg2"
                  : "task-goal-body text-13 fg2",
              "data-task-goal-body": "true",
              "data-task-goal-collapsed": isBodyCollapsed ? "true" : "false",
            },
            displayBody,
          ),
          goalToggleBtn,
        ),
      ),
    );
  };

  const renderPublishPanel = () => {
    clearChildren(publishSlot);
    if (!publishPanelOpen) return;
    const form = buildPublishTaskForm(ctx, {
      swarmId: opts.swarmId,
      members: opts.getMembers(),
      channels: opts.getChannels(),
      isStopLocked: opts.isStopLocked(),
      onCancel: () => {
        publishPanelOpen = false;
        lastGoalSig = computeGoalSig();
        renderGoalCard();
        renderPublishPanel();
      },
      onPublished: (res, channel) => {
        publishPanelOpen = false;
        lastPublishedNotice = {
          title: res.task?.title || "新任务",
          channel,
          eventUri: res.task?.sourceEventUri || "",
          boardSeq: res.boardSeq ?? 0n,
        };
        lastGoalSig = computeGoalSig();
        renderGoalCard();
        renderPublishPanel();
        renderNotice();
        void refresh();
      },
    });
    publishSlot.appendChild(
      el(
        "section",
        { class: "panel task-publish-panel" },
        el("div", { class: "panel-head" }, el("span", { class: "caps" }, "发布结构化任务")),
        el("div", { class: "panel-body" }, form),
      ),
    );
  };

  const renderNotice = () => {
    clearChildren(noticeSlot);
    if (!lastPublishedNotice) return;
    const n = lastPublishedNotice;
    const jumpBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-signal btn-sm",
        "data-task-jump-latest": "true",
      },
      n.boardSeq > 0n ? `跳转关联消息 #${n.boardSeq.toString()} ↗` : "跳转关联频道 ↗",
    );
    jumpBtn.addEventListener("click", () => opts.onJumpToMessage(n.channel, n.eventUri));
    const dismissBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "✕");
    dismissBtn.addEventListener("click", () => {
      lastPublishedNotice = null;
      renderNotice();
    });

    noticeSlot.appendChild(
      el(
        "div",
        { class: "task-published-banner", role: "status" },
        el("span", undefined, `已发布任务「${n.title}」并投放至 #${n.channel}`),
        el("div", { class: "inline-bar" }, jumpBtn, dismissBtn),
      ),
    );
  };

  const getFilteredTasks = (): SwarmTask[] =>
    tasks.filter((t) => {
      if (t.status === SwarmTaskStatus.CANCELLED) return false;
      if (statusFilter !== "ALL" && t.status !== statusFilter) return false;
      if (workstreamFilter && t.workstream.trim() !== workstreamFilter) return false;
      if (assigneeFilter === "__UNASSIGNED__" && t.assigneeAgentId.trim() !== "") return false;
      if (assigneeFilter && assigneeFilter !== "__UNASSIGNED__" && t.assigneeAgentId !== assigneeFilter) {
        return false;
      }
      return true;
    });

  const syncExpandAllButton = () => {
    if (!expandAllBtn) return;
    const visible = getFilteredTasks();
    const allExpanded = visible.length > 0 && visible.every((t) => expandedTaskIds.has(t.taskId));
    expandAllBtn.disabled = visible.length === 0;
    expandAllBtn.textContent = allExpanded ? "全部折叠" : "全部展开";
    expandAllBtn.setAttribute("aria-pressed", allExpanded ? "true" : "false");
    expandAllBtn.setAttribute("data-task-expand-state", allExpanded ? "expanded" : "collapsed");
  };

  const renderFilters = () => {
    clearChildren(filterSlot);
    const workstreams = Array.from(new Set(tasks.map((t) => t.workstream.trim()).filter(Boolean))).sort();
    const members = opts.getMembers();

    const statusSel = el(
      "select",
      { class: "select", "data-task-filter": "status" },
      el("option", { value: "ALL" }, `全部状态 (${tasks.length})`),
      ...STATUS_COLUMNS.map((col) =>
        el(
          "option",
          { value: String(col.status), selected: statusFilter === col.status ? true : undefined },
          col.label,
        ),
      ),
    ) as HTMLSelectElement;
    statusSel.value = statusFilter === "ALL" ? "ALL" : String(statusFilter);
    statusSel.addEventListener("change", () => {
      statusFilter = statusSel.value === "ALL" ? "ALL" : (Number(statusSel.value) as SwarmTaskStatus);
      syncColumnsAndExpandAll();
    });

    const wsSel = el(
      "select",
      { class: "select", "data-task-filter": "workstream" },
      el("option", { value: "" }, "全部工作主线"),
      ...workstreams.map((ws) =>
        el("option", { value: ws, selected: workstreamFilter === ws ? true : undefined }, `#${ws}`),
      ),
    ) as HTMLSelectElement;
    wsSel.value = workstreamFilter;
    wsSel.addEventListener("change", () => {
      workstreamFilter = wsSel.value;
      syncColumnsAndExpandAll();
    });

    const assigneeSel = el(
      "select",
      { class: "select", "data-task-filter": "assignee" },
      el("option", { value: "" }, "全部负责人"),
      el("option", { value: "__UNASSIGNED__" }, "待分配"),
      ...members.map((ag) =>
        el(
          "option",
          { value: ag.agentId, selected: assigneeFilter === ag.agentId ? true : undefined },
          ag.name || formatId(ag.agentId),
        ),
      ),
    ) as HTMLSelectElement;
    assigneeSel.value = assigneeFilter;
    assigneeSel.addEventListener("change", () => {
      assigneeFilter = assigneeSel.value;
      syncColumnsAndExpandAll();
    });

    expandAllBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        "data-task-action": "toggle-expand-all",
      },
      "全部展开",
    ) as HTMLButtonElement;
    expandAllBtn.addEventListener("click", () => toggleExpandAll());
    syncExpandAllButton();

    const refreshBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        disabled: loading ? true : undefined,
        "data-task-action": "refresh",
      },
      loading ? "刷新中…" : "刷新任务",
    ) as HTMLButtonElement;
    refreshBtn.disabled = loading;
    refreshBtn.addEventListener("click", () => void refresh());

    filterSlot.appendChild(
      el(
        "div",
        { class: "task-filter-bar", "data-task-filters": "true" },
        el("div", { class: "inline-bar" }, statusSel, wsSel, assigneeSel),
        el(
          "div",
          { class: "inline-bar" },
          loadError ? el("span", { class: "text-12 fg2" }, `加载失败：${loadError}`) : null,
          expandAllBtn,
          refreshBtn,
        ),
      ),
    );
  };

  const applyTaskUpdate = async (
    task: SwarmTask,
    patch: {
      status?: SwarmTaskStatus;
      assigneeAgentId?: string;
      clearAssignee?: boolean;
      blockedReason?: string;
    },
    actionLabel: string,
  ) => {
    const opKey = ctx.makeOpKey(`task:${opts.swarmId}:${task.taskId}`);
    const res = await ctx.executeOp(actionLabel, opKey, () =>
      ctx.v1alpha1.taskBoard.updateTask({
        opKey,
        swarmId: opts.swarmId,
        taskId: task.taskId,
        status: patch.status ?? SwarmTaskStatus.UNSPECIFIED,
        priority: SwarmTaskPriority.UNSPECIFIED,
        workstream: "",
        assigneeAgentId: patch.assigneeAgentId ?? "",
        title: "",
        body: "",
        resultEventUri: "",
        blockedReason: patch.blockedReason ?? "",
        clearAssignee: Boolean(patch.clearAssignee),
      }),
    );
    if (res?.task && !disposed) {
      tasks = tasks.map((t) => (t.taskId === res.task!.taskId ? res.task! : t));
      renderFilters();
      syncColumnsAndExpandAll();
    } else if (!disposed) {
      void refresh();
    }
  };

  /** 渲染任务卡展开态详情区（有界滚动正文、阻塞原因、关联跳转、流转按钮与负责人改派）。 */
  const renderTaskCardDetails = (task: SwarmTask): HTMLElement => {
    const members = opts.getMembers();

    const refBar = el("div", { class: "inline-bar" });
    if (task.sourceEventUri) {
      const srcBtn = el(
        "button",
        {
          type: "button",
          class: "ref-chip",
          "data-task-jump-source": task.taskId,
        },
        "来源消息 ↗",
      );
      srcBtn.addEventListener("click", () => opts.onJumpToMessage(task.channel || "main", task.sourceEventUri));
      refBar.appendChild(srcBtn);
    }
    if (task.resultEventUri) {
      const resBtn = el(
        "button",
        {
          type: "button",
          class: "ref-chip",
          "data-task-jump-result": task.taskId,
        },
        "交付消息 ↗",
      );
      resBtn.addEventListener("click", () => opts.onJumpToMessage(task.channel || "main", task.resultEventUri));
      refBar.appendChild(resBtn);
    }

    // 状态快捷流转按钮
    const transitions: Array<{ status: SwarmTaskStatus; label: string; cls: string }> = [];
    if (task.status === SwarmTaskStatus.OPEN) {
      transitions.push({ status: SwarmTaskStatus.IN_PROGRESS, label: "开始执行", cls: "btn btn-sm" });
      transitions.push({ status: SwarmTaskStatus.DONE, label: "完成", cls: "btn btn-ghost btn-sm" });
    } else if (task.status === SwarmTaskStatus.IN_PROGRESS) {
      transitions.push({ status: SwarmTaskStatus.DONE, label: "标记完成", cls: "btn btn-primary btn-sm" });
      transitions.push({ status: SwarmTaskStatus.BLOCKED, label: "标记阻塞", cls: "btn btn-ghost btn-sm" });
    } else if (task.status === SwarmTaskStatus.BLOCKED) {
      transitions.push({ status: SwarmTaskStatus.IN_PROGRESS, label: "恢复进行", cls: "btn btn-signal btn-sm" });
      transitions.push({ status: SwarmTaskStatus.DONE, label: "标记完成", cls: "btn btn-ghost btn-sm" });
    } else if (task.status === SwarmTaskStatus.DONE) {
      transitions.push({ status: SwarmTaskStatus.OPEN, label: "重新打开", cls: "btn btn-ghost btn-sm" });
    }

    const actionBtns = transitions.map((tr) => {
      const b = el(
        "button",
        {
          type: "button",
          class: tr.cls,
          "data-task-transition": `${task.taskId}:${SwarmTaskStatus[tr.status]}`,
        },
        tr.label,
      );
      b.addEventListener("click", () => {
        if (tr.status === SwarmTaskStatus.BLOCKED) {
          void (async () => {
            const vals = await openFormModal({
              title: `标记阻塞 · ${task.title}`,
              badge: "BLOCK TASK",
              confirmLabel: "确认阻塞",
              tone: "signal",
              fields: [
                {
                  name: "reason",
                  label: "阻塞原因",
                  placeholder: "说明依赖或阻塞点，便于团队排查…",
                  value: task.blockedReason || "",
                },
              ],
            });
            if (!vals) return;
            await applyTaskUpdate(
              task,
              { status: SwarmTaskStatus.BLOCKED, blockedReason: vals.reason.trim() },
              `标记任务阻塞：${task.title}`,
            );
          })();
          return;
        }
        void applyTaskUpdate(task, { status: tr.status }, `更新任务状态：${task.title}`);
      });
      return b;
    });

    const reassignSel = el(
      "select",
      {
        class: "select task-reassign-select",
        title: "修改任务指派执行者",
        "data-task-reassign": task.taskId,
      },
      el("option", { value: "", selected: !task.assigneeAgentId ? true : undefined }, "待分配"),
      ...members.map((ag) =>
        el(
          "option",
          { value: ag.agentId, selected: task.assigneeAgentId === ag.agentId ? true : undefined },
          ag.name || formatId(ag.agentId),
        ),
      ),
    ) as HTMLSelectElement;
    reassignSel.value = task.assigneeAgentId || "";
    reassignSel.addEventListener("change", () => {
      const nextId = reassignSel.value.trim();
      void applyTaskUpdate(
        task,
        nextId
          ? { assigneeAgentId: nextId, clearAssignee: false }
          : { assigneeAgentId: "", clearAssignee: true },
        `调整任务负责人：${task.title}`,
      );
    });

    const prio = describePriority(task.priority);

    return el(
      "div",
      { class: "task-card-details", "data-task-details": task.taskId },
      task.body
        ? el("div", { class: "task-card-body", "data-task-body": task.taskId }, task.body)
        : null,
      task.blockedReason
        ? el(
            "div",
            { class: "task-blocked-box text-12", "data-task-blocked-reason": task.taskId },
            `阻塞原因：${task.blockedReason}`,
          )
        : null,
      el(
        "div",
        { class: "task-card-meta" },
        el(
          "div",
          { class: "inline-bar" },
          el("span", { class: "mono muted text-11", title: prio.label }, prio.code),
          el("span", { class: "mono muted text-11" }, `#${task.channel || "main"}`),
        ),
        refBar,
      ),
      el(
        "div",
        { class: "task-card-actions inline-bar row-between" },
        el("div", { class: "inline-bar" }, ...actionBtns),
        reassignSel,
      ),
    );
  };

  const renderTaskCard = (task: SwarmTask): HTMLElement => {
    const isExpanded = expandedTaskIds.has(task.taskId);
    const assignee = findMember(task.assigneeAgentId);

    const toggleBtn = el(
      "button",
      {
        type: "button",
        class: "task-card-head",
        "data-task-toggle": task.taskId,
        "aria-expanded": isExpanded ? "true" : "false",
        title: isExpanded ? "收起任务详情" : "展开任务详情",
      },
      el("span", { class: "task-card-caret mono", "aria-hidden": "true" }, isExpanded ? "▾" : "▸"),
      el("span", { class: "task-card-title" }, task.title || "(未命名任务)"),
      renderTaskPriorityBadges(task),
    );
    toggleBtn.addEventListener("click", () => toggleTaskExpanded(task.taskId));

    const summaryRow = el(
      "div",
      { class: "task-card-summary" },
      renderCompactAssignee(task, assignee, opts.onOpenAgent),
      task.workstream
        ? el("span", { class: "task-ws-chip mono", title: `#${task.workstream}` }, `#${task.workstream}`)
        : null,
    );
    summaryRow.addEventListener("click", () => toggleTaskExpanded(task.taskId));

    return el(
      "article",
      {
        class: isExpanded ? "task-card is-expanded" : "task-card",
        "data-task-card": task.taskId,
        "data-task-status": SwarmTaskStatus[task.status] ?? String(task.status),
        "data-task-expanded": isExpanded ? "true" : "false",
      },
      toggleBtn,
      summaryRow,
      isExpanded ? renderTaskCardDetails(task) : null,
    );
  };

  const renderColumns = () => {
    clearChildren(columnsSlot);
    const filtered = getFilteredTasks();

    for (const col of STATUS_COLUMNS) {
      if (statusFilter !== "ALL" && statusFilter !== col.status) continue;
      const colTasks = filtered.filter((t) => t.status === col.status);
      const isColCollapsed = collapsedColumns.has(col.key);

      const colHeadBtn = el(
        "button",
        {
          type: "button",
          class: "task-column-head",
          "data-task-col-toggle": col.key,
          "aria-expanded": isColCollapsed ? "false" : "true",
          title: isColCollapsed ? "展开此列" : "折叠此列",
        },
        el(
          "span",
          { class: "inline-bar" },
          el("span", { class: "task-col-caret mono", "aria-hidden": "true" }, isColCollapsed ? "▸" : "▾"),
          renderStatusCode({ code: col.label, label: col.label, tone: col.tone, needsHuman: false }),
        ),
        el("span", { class: "mono muted text-11" }, String(colTasks.length)),
      );
      colHeadBtn.addEventListener("click", () => toggleColumnCollapsed(col.key));

      let list: HTMLElement | null = null;
      if (!isColCollapsed) {
        list = el("div", { class: "task-col-list form-stack", "data-task-col-list": col.key });
        if (colTasks.length === 0) {
          list.appendChild(el("div", { class: "muted text-12 task-col-empty" }, "暂无任务"));
        } else {
          for (const t of colTasks) list.appendChild(renderTaskCard(t));
        }
      }

      columnsSlot.appendChild(
        el(
          "section",
          {
            class: isColCollapsed ? "task-column is-collapsed" : "task-column",
            "data-task-column": col.key,
            "data-task-col-collapsed": isColCollapsed ? "true" : "false",
          },
          colHeadBtn,
          list,
        ),
      );
    }
  };

  const renderMembersStrip = () => {
    clearChildren(membersSlot);
    const members = opts.getMembers();
    const strip = el("div", { class: "task-members-strip" });
    if (members.length === 0) {
      strip.appendChild(el("span", { class: "muted text-12" }, "当前 Swarm 暂无成员"));
    } else {
      for (const ag of members) {
        const card = el(
          "button",
          {
            type: "button",
            class: "task-member-pill",
            "data-task-member-card": ag.agentId,
          },
          el(
            "div",
            { class: "inline-bar" },
            el("strong", { class: "mono text-12" }, ag.name || formatId(ag.agentId)),
            el("span", { class: "mono muted text-11" }, ag.role),
          ),
          el(
            "div",
            { class: "inline-bar" },
            renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
            ag.nodeId ? el("span", { class: "mono muted text-11" }, ag.nodeId) : null,
          ),
        );
        card.addEventListener("click", () => opts.onOpenAgent(ag));
        strip.appendChild(card);
      }
    }

    membersSlot.appendChild(
      el(
        "section",
        { class: "panel", "data-task-board-members": "true" },
        el("div", { class: "panel-head" }, el("span", { class: "caps" }, `实时成员概览 · ${members.length} AGENTS`)),
        el("div", { class: "panel-body" }, strip),
      ),
    );
  };

  const computeMembersSig = (): string =>
    opts
      .getMembers()
      .map((a) => `${a.agentId}:${a.name}:${a.role}:${a.runtimeState}:${a.blockedKind}:${a.nodeId}`)
      .join("|");

  const computeColumnsSig = (membersSig: string): string => {
    const tasksSig = tasks
      .map(
        (t) =>
          `${t.taskId}:${t.status}:${t.priority}:${t.workstream}:${t.assigneeAgentId}:${t.title}:${t.body}:${t.blockedReason}:${t.sourceEventUri}:${t.resultEventUri}`,
      )
      .join("|");
    const expandedSig = Array.from(expandedTaskIds).sort().join(",");
    const collapsedColsSig = Array.from(collapsedColumns).sort().join(",");
    return `${tasksSig}#${membersSig}#${statusFilter}#${workstreamFilter}#${assigneeFilter}#${expandedSig}#${collapsedColsSig}`;
  };

  const syncColumnsAndExpandAll = () => {
    lastColumnsSig = computeColumnsSig(computeMembersSig());
    renderColumns();
    syncExpandAllButton();
  };

  const toggleTaskExpanded = (taskId: string) => {
    if (expandedTaskIds.has(taskId)) {
      expandedTaskIds.delete(taskId);
    } else {
      expandedTaskIds.add(taskId);
    }
    syncColumnsAndExpandAll();
  };

  const toggleExpandAll = () => {
    const visible = getFilteredTasks();
    if (visible.length === 0) return;
    const allExpanded = visible.every((t) => expandedTaskIds.has(t.taskId));
    if (allExpanded) {
      for (const t of visible) expandedTaskIds.delete(t.taskId);
    } else {
      for (const t of visible) expandedTaskIds.add(t.taskId);
    }
    syncColumnsAndExpandAll();
  };

  const toggleColumnCollapsed = (colKey: string) => {
    if (collapsedColumns.has(colKey)) {
      collapsedColumns.delete(colKey);
    } else {
      collapsedColumns.add(colKey);
    }
    syncColumnsAndExpandAll();
  };

  const renderAll = (fromBackgroundUpdate = false) => {
    if (disposed) return;
    const goalSig = computeGoalSig();
    const membersSig = computeMembersSig();
    const columnsSig = computeColumnsSig(membersSig);

    if (!fromBackgroundUpdate || goalSig !== lastGoalSig) {
      lastGoalSig = goalSig;
      renderGoalCard();
    }
    // 背景状态更新严禁重建已展开的发布任务表单，避免清空用户输入
    if (!fromBackgroundUpdate) {
      renderPublishPanel();
      renderNotice();
      renderFilters();
    }
    if (!fromBackgroundUpdate || columnsSig !== lastColumnsSig) {
      lastColumnsSig = columnsSig;
      renderColumns();
      syncExpandAllButton();
    }
    if (!fromBackgroundUpdate || membersSig !== lastMembersSig) {
      lastMembersSig = membersSig;
      renderMembersStrip();
    }
  };

  const refresh = async (): Promise<void> => {
    if (disposed || !opts.swarmId) return;
    if (typeof ctx.v1alpha1?.taskBoard?.listTasks !== "function") {
      renderAll();
      return;
    }
    loading = true;
    loadError = "";
    renderFilters();
    try {
      const res = await ctx.v1alpha1.taskBoard.listTasks({
        swarmId: opts.swarmId,
        statusFilter: SwarmTaskStatus.UNSPECIFIED,
        assigneeAgentId: "",
        includeCancelled: false,
      });
      if (disposed) return;
      tasks = res.tasks ?? [];
    } catch (err) {
      if (disposed) return;
      loadError = err instanceof Error ? err.message : String(err);
    } finally {
      if (!disposed) {
        loading = false;
        renderAll();
      }
    }
  };

  renderAll();
  void refresh();

  return {
    refresh,
    update: () => renderAll(true),
    openPublishInline: () => {
      publishPanelOpen = true;
      lastGoalSig = computeGoalSig();
      renderGoalCard();
      renderPublishPanel();
    },
    destroy: () => {
      disposed = true;
    },
  };
}
