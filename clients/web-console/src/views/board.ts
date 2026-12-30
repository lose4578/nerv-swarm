// 视图 ③：主对话与消息板（/board，兼容 /chat）— 干净主对话输入栏 + 频道筛选 + 实时 SSE 消息流 + 规范 URI 一键抽屉。

import {
  describeAgentState,
  describeHealthBadge,
  describeSwarmSummary,
  dmChannelInvolves,
  encodeDmChannel,
  formatChannelLabel,
  formatClockTime,
  parseDmChannel,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import {
  createRefCallbacks,
  renderEmptyState,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openAgentDiffDrawer } from "./agents";
import { openCreateSwarmModal } from "./overview";

export interface BoardMountOptions {
  readonly swarmId?: string;
  readonly dmPeer?: string;
  readonly targetSeq?: number;
  readonly onSwarmSync?: (swarmId: string) => void;
}

export interface BoardViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

function normalizeBoardChannelKey(channel?: string | null): string {
  const trimmed = (channel ?? "").trim();
  if (!trimmed || trimmed.toLowerCase() === "main") return "main";
  const parsed = parseDmChannel(trimmed);
  if (parsed) {
    return parsed.canonical ? `dm:${parsed.a}:${parsed.b}` : `dm:${parsed.a}`;
  }
  return trimmed;
}

export function mountBoardView(
  container: HTMLElement,
  ctx: AppContext,
  opts: BoardMountOptions = {},
): BoardViewHandle {
  let dmPeerFilter = opts.dmPeer?.trim() || undefined;
  let channelFilter = dmPeerFilter ? encodeDmChannel(dmPeerFilter) : "__all__";
  let sending = false;
  let draftText = "";
  let draftRefs = "";
  let lastSwarmIdForEsc: string | null = ctx.store.get().activeSwarmId;
  const selectedEscalationIds = new Set<string>();
  let pendingTargetSeq = opts.targetSeq;
  let highlightedSeq: number | undefined;
  let highlightTimer = 0;
  let disposed = false;

  if (opts.swarmId && ctx.store.get().activeSwarmId !== opts.swarmId) {
    void ctx.selectSwarm(opts.swarmId);
  }

  const shell = el("div", { class: "chat-shell", "data-view": "board" });
  const sidebarScroll = el("div", { class: "chat-sidebar-scroll" });
  const sidebar = el("aside", { class: "chat-sidebar" }, sidebarScroll);

  const headerSlot = el("div", { class: "chat-header" });
  const guardSlot = el("div");
  const messagesSlot = el("div", { class: "chat-messages", "data-board-messages": "true" });
  const composerWrap = el("div", { class: "composer-wrap" });
  const mainPane = el("section", { class: "chat-main" }, headerSlot, guardSlot, messagesSlot, composerWrap);
  const contextRail = el("aside", { class: "chat-context" });

  shell.append(sidebar, mainPane, contextRail);
  clearChildren(container);
  container.appendChild(shell);

  // 持久输入控件，避免 SSE 新消息到达时重建输入框打断中文打字
  const escalationsBar = el("div", {
    class: "composer-escalations hidden",
    "data-board-resolve-escalations": "true",
  });
  const mentionsBar = el("div", { class: "composer-tokens" });
  const textarea = el("textarea", {
    class: "textarea",
    rows: "3",
    placeholder: "输入主控指令（支持 @成员名 精确唤醒，Ctrl/Cmd+Enter 发送）…",
    "data-board-composer": "text",
  }) as HTMLTextAreaElement;
  const refsInput = el("input", {
    type: "text",
    class: "input mono flex-1",
    placeholder: "附带引用 URI，逗号分隔（可选：artifact://、msg://、mem://、room://、forum://）",
    "data-board-composer": "refs",
  }) as HTMLInputElement;
  const sendBtn = el(
    "button",
    { type: "button", class: "btn btn-primary", "data-board-action": "send" },
    "发送消息",
  ) as HTMLButtonElement;

  textarea.addEventListener("input", () => {
    draftText = textarea.value;
  });
  refsInput.addEventListener("input", () => {
    draftRefs = refsInput.value;
  });

  const submitChat = async () => {
    const st = ctx.store.get();
    const swarmId = st.activeSwarmId;
    if (!swarmId || sending) return;
    const text = textarea.value.trim();
    if (!text) return;
    const refs = refsInput.value
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);

    const openIds = new Set(
      (st.swarmDetail?.escalations ?? []).filter((e) => !e.resolved).map((e) => e.id),
    );
    const resolveIds = Array.from(selectedEscalationIds).filter((id) => openIds.has(id));

    sending = true;
    sendBtn.disabled = true;
    try {
      await ctx.postChat(swarmId, {
        text,
        refs: refs.length > 0 ? refs : undefined,
        resolve_escalation_ids: resolveIds.length > 0 ? resolveIds : undefined,
      });
      if (disposed) return;
      selectedEscalationIds.clear();
      draftText = "";
      draftRefs = "";
      textarea.value = "";
      refsInput.value = "";
      if (resolveIds.length > 0) {
        ctx.pushToast({
          title: `消息已发送并消解 ${resolveIds.length} 项升级`,
          tone: "ok",
        });
      }
      messagesSlot.scrollTop = messagesSlot.scrollHeight;
    } catch (err) {
      ctx.reportError("发送主对话消息失败", err);
    } finally {
      sending = false;
      syncComposerState();
    }
  };

  textarea.addEventListener("keydown", (ev) => {
    if (ev.isComposing) return;
    if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
      ev.preventDefault();
      void submitChat();
    }
  });
  sendBtn.addEventListener("click", () => void submitChat());

  composerWrap.append(
    escalationsBar,
    mentionsBar,
    textarea,
    el("div", { class: "composer-foot" }, refsInput, sendBtn),
  );

  const syncComposerState = () => {
    const st = ctx.store.get();
    if (st.activeSwarmId !== lastSwarmIdForEsc) {
      lastSwarmIdForEsc = st.activeSwarmId;
      selectedEscalationIds.clear();
    }

    const swarm = st.swarmDetail?.swarm;
    const stopped = swarm?.status === "stopped";
    const disabled = !st.activeSwarmId || stopped || sending;
    textarea.disabled = disabled;
    refsInput.disabled = disabled;
    sendBtn.disabled = disabled;

    clearChildren(guardSlot);
    if (stopped) {
      guardSlot.appendChild(
        el(
          "div",
          { class: "chat-guard-banner tone-warn" },
          el(
            "div",
            { class: "chat-guard-text" },
            el("span", { class: "chat-guard-title" }, "当前蜂群已停止（只读模式）"),
            el("span", { class: "muted text-11" }, "历史消息与制品仍可随时查阅，如需继续工作请新建蜂群。"),
          ),
        ),
      );
    }

    // 未决升级项可选勾选芯片（随本条主对话一并消解）
    const openEscalations = (st.swarmDetail?.escalations ?? []).filter((e) => !e.resolved);
    const openIdSet = new Set(openEscalations.map((e) => e.id));
    for (const id of Array.from(selectedEscalationIds)) {
      if (!openIdSet.has(id)) selectedEscalationIds.delete(id);
    }

    clearChildren(escalationsBar);
    if (openEscalations.length === 0 || stopped) {
      escalationsBar.classList.add("hidden");
    } else {
      escalationsBar.classList.remove("hidden");
      escalationsBar.appendChild(
        el(
          "span",
          { class: "caps" },
          `随消息消解升级 (${selectedEscalationIds.size}/${openEscalations.length})`,
        ),
      );
      for (const esc of openEscalations) {
        const selected = selectedEscalationIds.has(esc.id);
        const snippet = esc.question.length > 28 ? `${esc.question.slice(0, 28)}…` : esc.question;
        const chip = el(
          "button",
          {
            type: "button",
            role: "checkbox",
            "aria-checked": selected ? "true" : "false",
            class: selected ? "esc-resolve-chip selected" : "esc-resolve-chip",
            title: `勾选后发送消息时一并消解：@${esc.target_agent} — ${esc.question}`,
            "data-board-resolve-esc": esc.id,
          },
          el("span", { class: "mono" }, selected ? "✓" : "☐"),
          el("span", { class: "mono fw-600" }, `@${esc.target_agent}`),
          el("span", undefined, snippet),
        );
        chip.addEventListener("click", () => {
          if (selectedEscalationIds.has(esc.id)) selectedEscalationIds.delete(esc.id);
          else selectedEscalationIds.add(esc.id);
          syncComposerState();
        });
        escalationsBar.appendChild(chip);
      }
    }

    // 快捷 @mention 成员胶囊
    clearChildren(mentionsBar);
    const liveAgents = (st.swarmDetail?.agents ?? []).filter((a) => a.state !== "killed");
    for (const ag of liveAgents.slice(0, 10)) {
      const pill = el(
        "button",
        { type: "button", class: "mention-pill", title: `插入 @${ag.name}` },
        el("span", { class: "mention-dot" }),
        `@${ag.name}`,
      );
      pill.addEventListener("click", () => {
        const cur = textarea.value;
        const prefix = cur && !cur.endsWith(" ") ? `${cur} ` : cur;
        textarea.value = `${prefix}@${ag.name} `;
        draftText = textarea.value;
        if (typeof textarea.focus === "function") textarea.focus();
      });
      mentionsBar.appendChild(pill);
    }
  };

  const renderSidebar = () => {
    clearChildren(sidebarScroll);
    const st = ctx.store.get();

    const newBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, icon("plus", 12), "新建");
    newBtn.addEventListener("click", () => void openCreateSwarmModal(ctx));

    sidebarScroll.appendChild(
      el(
        "div",
        { class: "inline-bar row-between pad-section" },
        el("span", { class: "caps" }, `SWARMS · ${st.swarms.length}`),
        newBtn,
      ),
    );

    if (st.swarms.length === 0) {
      sidebarScroll.appendChild(el("div", { class: "muted pad-empty-sm" }, "暂无活跃蜂群"));
    } else {
      for (const sw of st.swarms) {
        const btn = el(
          "button",
          {
            type: "button",
            class: sw.id === st.activeSwarmId ? "chat-conv-item active" : "chat-conv-item",
            "data-board-swarm": sw.id,
          },
          el("span", { class: "chat-conv-name" }, resolveSwarmDisplayName(sw.id, st)),
          el(
            "span",
            { class: "mono text-11 muted" },
            sw.status === "stopped" ? "STOP" : `${sw.working_agents}W`,
          ),
        );
        btn.addEventListener("click", () => {
          dmPeerFilter = undefined;
          channelFilter = "__all__";
          void ctx.selectSwarm(sw.id);
          opts.onSwarmSync?.(sw.id);
        });
        sidebarScroll.appendChild(btn);
      }
    }

    // 频道筛选区（归一化双向私信频道键 dm:<min>:<max> 与历史单段 dm:<peer>）
    const channelCounts = new Map<string, number>();
    for (const m of st.messages) {
      const key = normalizeBoardChannelKey(m.channel);
      channelCounts.set(key, (channelCounts.get(key) ?? 0) + 1);
    }
    const channels = Array.from(channelCounts.keys()).sort((a, b) => {
      if (a === "main") return -1;
      if (b === "main") return 1;
      return a.localeCompare(b);
    });

    sidebarScroll.appendChild(
      el("div", { class: "caps pad-section" }, `CHANNELS · ${channels.length}`),
    );

    const allBtn = el(
      "button",
      {
        type: "button",
        class: channelFilter === "__all__" ? "chat-conv-item active" : "chat-conv-item",
        "data-board-channel": "__all__",
      },
      el("span", undefined, "全部频道"),
      el("span", { class: "mono text-11 muted" }, String(st.messages.length)),
    );
    allBtn.addEventListener("click", () => {
      dmPeerFilter = undefined;
      channelFilter = "__all__";
      renderSidebar();
      renderHeader();
      renderMessages();
    });
    sidebarScroll.appendChild(allBtn);

    for (const ch of channels) {
      const btn = el(
        "button",
        {
          type: "button",
          class: channelFilter === ch ? "chat-conv-item active" : "chat-conv-item",
          "data-board-channel": ch,
        },
        el("span", { class: "chat-conv-name" }, formatChannelLabel(ch)),
        el("span", { class: "mono text-11 muted" }, String(channelCounts.get(ch) ?? 0)),
      );
      btn.addEventListener("click", () => {
        dmPeerFilter = undefined;
        channelFilter = ch;
        renderSidebar();
        renderHeader();
        renderMessages();
      });
      sidebarScroll.appendChild(btn);
    }
  };

  const renderHeader = () => {
    clearChildren(headerSlot);
    const st = ctx.store.get();
    const sid = st.activeSwarmId;
    const summary = st.swarms.find((s) => s.id === sid);
    const title = sid ? resolveSwarmDisplayName(sid, st) : "主对话与消息板";

    const mapBtn = el("button", { type: "button", class: "btn btn-sm" }, "图谱");
    mapBtn.addEventListener("click", () => ctx.navigate(sid ? `/map/${encodeURIComponent(sid)}` : "/map"));

    const agentsBtn = el("button", { type: "button", class: "btn btn-sm" }, "成员 & Diff");
    agentsBtn.addEventListener("click", () => ctx.navigate("/agents"));

    const roomsBtn = el("button", { type: "button", class: "btn btn-sm" }, "会议室");
    roomsBtn.addEventListener("click", () => ctx.navigate("/rooms"));

    const reloadBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, icon("refresh", 13), "刷新");
    reloadBtn.addEventListener("click", () => {
      if (sid) void ctx.selectSwarm(sid, { forceReloadMessages: true });
      else void ctx.refreshAll();
    });

    headerSlot.append(
      el(
        "div",
        { class: "inline-bar" },
        el("strong", undefined, title),
        summary ? renderStatusCode(describeSwarmSummary(summary), summary.working_agents > 0) : null,
        sid ? el("span", { class: "mono muted text-11" }, `head #${st.messagesHead}`) : null,
        channelFilter !== "__all__"
          ? el("span", { class: "tag-chip" }, formatChannelLabel(channelFilter))
          : null,
      ),
      el("div", { class: "inline-bar" }, reloadBtn, mapBtn, agentsBtn, roomsBtn),
    );
  };

  const renderMessages = () => {
    const st = ctx.store.get();
    const sid = st.activeSwarmId ?? undefined;
    const refCb = createRefCallbacks(ctx);
    const filtered =
      channelFilter === "__all__"
        ? st.messages
        : st.messages.filter((m) => {
            const key = normalizeBoardChannelKey(m.channel);
            if (key === channelFilter) return true;
            return Boolean(dmPeerFilter && dmChannelInvolves(m.channel ?? "", m.sender_name, dmPeerFilter));
          });

    if (pendingTargetSeq !== undefined && filtered.some((m) => m.seq === pendingTargetSeq)) {
      highlightedSeq = pendingTargetSeq;
      pendingTargetSeq = undefined;
      window.clearTimeout(highlightTimer);
      highlightTimer = window.setTimeout(() => {
        if (disposed) return;
        highlightedSeq = undefined;
        renderMessages();
      }, 3200);
    }

    clearChildren(messagesSlot);
    if (!sid) {
      messagesSlot.appendChild(
        renderEmptyState("尚未选中蜂群，请新建或从左侧选择一个蜂群。", "新建蜂群", () => void openCreateSwarmModal(ctx)),
      );
      return;
    }
    if (filtered.length === 0) {
      messagesSlot.appendChild(renderEmptyState("当前频道暂无消息记录，在下方发送首条主控指令开始协作。"));
      return;
    }

    let highlightedEl: HTMLElement | null = null;
    for (const m of filtered) {
      const isHuman = m.sender_name.toLowerCase() === "human" || m.actor_id.toLowerCase() === "human";
      const isHl = highlightedSeq !== undefined && m.seq === highlightedSeq;
      const rowCls = [
        "msg-row",
        m.done ? "msg-done" : "",
        isHl ? "msg-row-highlight" : "",
      ]
        .filter(Boolean)
        .join(" ");

      const refs = Array.from(new Set([...(m.refs ?? []), ...(m.links ?? [])]));
      const ch = (m.channel ?? "").trim();

      const contentCol = el(
        "div",
        { class: "msg-content" },
        el(
          "div",
          { class: "msg-meta" },
          el("span", { class: "room-seq-badge mono" }, `#${m.seq}`),
          el("strong", { class: "mono" }, m.sender_name),
          ch && ch !== "main" ? el("span", { class: "tag-chip" }, formatChannelLabel(ch)) : null,
          m.done ? el("span", { class: "status-code tone-ok" }, "DONE") : null,
          m.mentions && m.mentions.length > 0
            ? el("span", { class: "mono muted text-11" }, `→ ${m.mentions.map((x) => `@${x.replace(/^@/, "")}`).join(" ")}`)
            : null,
        ),
        el("div", { class: "msg-body" }, renderMarkdown(m.text, refCb)),
      );

      if (m.spilled_uri) {
        contentCol.appendChild(
          el(
            "div",
            { class: "spill-banner" },
            el("span", { class: "muted text-11" }, "超长正文已自动溢出保存为制品"),
            renderRefChip(m.spilled_uri, refCb, sid),
          ),
        );
      }

      if (m.memory_note) {
        contentCol.appendChild(
          el(
            "div",
            { class: "swarm-map-snippet mt-4" },
            el("span", { class: "caps" }, "MEMORY NOTE"),
            el("div", { class: "text-12 mt-2" }, m.memory_note),
          ),
        );
      }

      if (refs.length > 0) {
        contentCol.appendChild(
          el(
            "div",
            { class: "inline-bar mt-6" },
            ...refs.map((u) => renderRefChip(u, refCb, sid)),
          ),
        );
      }

      const row = el(
        "div",
        { class: rowCls, "data-msg-seq": String(m.seq) },
        el("div", { class: "msg-spine linked" }),
        el(
          "div",
          { class: isHuman ? "msg-avatar human" : "msg-avatar" },
          m.sender_name.slice(0, 1).toUpperCase(),
        ),
        contentCol,
        el("div", { class: "msg-side" }, el("span", undefined, formatClockTime(m.created_at))),
      );
      if (isHl) highlightedEl = row;
      messagesSlot.appendChild(row);
    }

    if (highlightedEl && typeof highlightedEl.scrollIntoView === "function") {
      highlightedEl.scrollIntoView({ block: "center" });
    }
  };

  const renderContextRail = () => {
    clearChildren(contextRail);
    const st = ctx.store.get();
    const detail = st.swarmDetail;
    const sid = detail?.swarm.id ?? st.activeSwarmId;
    if (!sid || !detail) {
      contextRail.appendChild(el("div", { class: "muted text-12" }, "选择蜂群后显示实时成员与协作状态。"));
      return;
    }

    // 成员列表（点击直开 Diff & Footprint 抽屉）
    const agentsWrap = el("div", { class: "form-stack" });
    if (detail.agents.length === 0) {
      agentsWrap.appendChild(el("div", { class: "muted text-12" }, "暂无活跃成员"));
    } else {
      for (const ag of detail.agents) {
        const item = el(
          "button",
          { type: "button", class: "chat-conv-item", "data-board-member": ag.name },
          el(
            "span",
            { class: "chat-conv-name mono" },
            `${ag.name} · ${ag.harness}`,
          ),
          el(
            "span",
            { class: "inline-bar" },
            ag.footprint?.badge ? renderStatusCode(describeHealthBadge(ag.footprint.badge)) : null,
            renderStatusCode(describeAgentState(ag.state), ag.state === "working"),
          ),
        );
        item.addEventListener("click", () => openAgentDiffDrawer(ctx, sid, ag));
        agentsWrap.appendChild(item);
      }
    }

    contextRail.append(
      el("div", { class: "caps" }, "SWARM INFO"),
      el(
        "dl",
        { class: "kv-grid" },
        el("dt", undefined, "工作目录"),
        el("dd", { class: "mono" }, detail.swarm.work_dir || "—"),
        el("dt", undefined, "Head"),
        el("dd", { class: "mono" }, `#${st.messagesHead}`),
      ),
      el("div", { class: "caps mt-6" }, `MEMBERS · ${detail.agents.length}`),
      agentsWrap,
    );

    const openEsc = detail.escalations.filter((e) => !e.resolved);
    if (openEsc.length > 0) {
      const btn = el("button", { type: "button", class: "btn btn-signal btn-sm" }, `查看 ${openEsc.length} 项 Arbiter 升级 →`);
      btn.addEventListener("click", () => ctx.navigate("/nodes?tab=arbiter"));
      contextRail.appendChild(btn);
    }

    if (detail.rooms.length > 0) {
      const roomList = el("div", { class: "form-stack" });
      for (const rm of detail.rooms.slice(0, 6)) {
        const btn = el(
          "button",
          { type: "button", class: "chat-conv-item" },
          el("span", { class: "chat-conv-name" }, rm.topic),
          el("span", { class: "mono muted text-11" }, rm.mode.toUpperCase()),
        );
        btn.addEventListener("click", () => ctx.navigate(`/rooms/${encodeURIComponent(rm.id)}`));
        roomList.appendChild(btn);
      }
      contextRail.append(el("div", { class: "caps mt-6" }, `ROOMS · ${detail.rooms.length}`), roomList);
    }
  };

  const update = () => {
    if (disposed) return;
    if (textarea.value !== draftText) textarea.value = draftText;
    if (refsInput.value !== draftRefs) refsInput.value = draftRefs;
    renderSidebar();
    renderHeader();
    renderMessages();
    renderContextRail();
    syncComposerState();
  };

  update();

  return {
    update,
    destroy: () => {
      disposed = true;
      window.clearTimeout(highlightTimer);
    },
  };
}
