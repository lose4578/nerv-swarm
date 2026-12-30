// 视图 ⑤：异步会议室与盲评（/rooms & /rooms/:roomId）— 开放讨论与异构盲评 debate 齐揭、人类零阻塞开房/发言/关房。

import type { Debate, Room, RoomDetailResponse } from "@nerv/api-client";
import {
  describeDebateStatus,
  describeRoomMode,
  describeRoomStatus,
  formatClockTime,
  formatDurationMs,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { openConfirmModal } from "../components/modal";
import {
  createRefCallbacks,
  renderEmptyState,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export interface RoomsMountOptions {
  readonly targetSeq?: number;
}

export interface RoomsViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

/** 抽屉表单：人类零阻塞开房（支持开放自由讨论 open 与异构盲评 blind）。 */
export function openCreateRoomDrawer(ctx: AppContext, onCreated?: (room: Room) => void): void {
  ctx.openDrawer({
    title: "新建异步会议室 / 发起盲评",
    badge: "CREATE ROOM",
    render: (body) => {
      const st = ctx.store.get();
      if (st.swarms.length === 0) {
        body.appendChild(renderEmptyState("当前暂无蜂群，请先在总览创建蜂群后再发起会议室。"));
        return;
      }

      const defaultSwarmId =
        st.activeSwarmId || st.swarms.find((s) => s.status === "active")?.id || st.swarms[0].id;

      const swarmSel = el(
        "select",
        { class: "select", "data-create-room": "swarm" },
        ...st.swarms.map((sw) =>
          el(
            "option",
            { value: sw.id, selected: sw.id === defaultSwarmId },
            resolveSwarmDisplayName(sw.id, st),
          ),
        ),
      ) as HTMLSelectElement;
      swarmSel.value = defaultSwarmId;

      const modeSel = el(
        "select",
        { class: "select", "data-create-room": "mode" },
        el("option", { value: "open" }, "开放讨论室 (open) — 零阻塞异步发言"),
        el("option", { value: "blind" }, "异构盲评室 (blind) — 触发多驱动独立盲评 debate"),
      ) as HTMLSelectElement;

      const topicInput = el("input", {
        type: "text",
        class: "input",
        placeholder: "会议室议题或盲评评审主题…",
        "data-create-room": "topic",
      }) as HTMLInputElement;

      const participantsInput = el("input", {
        type: "text",
        class: "input mono",
        placeholder: "可选：参评驱动/成员，逗号分隔（如 claude,codex,gemini）",
        "data-create-room": "participants",
      }) as HTMLInputElement;

      const roundsSel = el(
        "select",
        { class: "select mono", "data-create-room": "rounds" },
        el("option", { value: "1" }, "1 轮盲评（独立提交后原子齐揭）"),
        el("option", { value: "2" }, "2 轮盲评（含交叉质疑与终审）"),
      ) as HTMLSelectElement;

      const refsInput = el("input", {
        type: "text",
        class: "input mono",
        placeholder: "可选上下文引用 URI，逗号分隔（artifact://、msg:// 等）",
        "data-create-room": "refs",
      }) as HTMLInputElement;

      const blindGroup = el(
        "div",
        { class: "form-stack hidden" },
        el("div", { class: "field" }, el("label", undefined, "盲评参评驱动 / 成员"), participantsInput),
        el("div", { class: "field" }, el("label", undefined, "盲评轮数 (rounds)"), roundsSel),
      );

      const syncBlindFields = () => {
        blindGroup.classList.toggle("hidden", modeSel.value !== "blind");
      };
      modeSel.addEventListener("change", syncBlindFields);
      syncBlindFields();

      const errorSlot = el("div", { class: "modal-error hidden", role: "alert" });
      const submitBtn = el(
        "button",
        { type: "submit", class: "btn btn-primary", "data-create-room": "submit" },
        "立即创建",
      ) as HTMLButtonElement;

      const form = el(
        "form",
        { class: "form-stack" },
        el("div", { class: "field" }, el("label", undefined, "归属蜂群"), swarmSel),
        el("div", { class: "field" }, el("label", undefined, "会议室模式"), modeSel),
        el("div", { class: "field" }, el("label", undefined, "议题 *"), topicInput),
        blindGroup,
        el("div", { class: "field" }, el("label", undefined, "上下文引用 (context_refs)"), refsInput),
        errorSlot,
        submitBtn,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          const topic = topicInput.value.trim();
          if (!topic) {
            clearChildren(errorSlot);
            errorSlot.appendChild(document.createTextNode("请填写会议室议题。"));
            errorSlot.classList.remove("hidden");
            return;
          }
          submitBtn.disabled = true;
          const mode = modeSel.value === "blind" ? "blind" : "open";
          const participants = participantsInput.value
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);
          const refs = refsInput.value
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);

          try {
            const res = await ctx.getClient().createRoom({
              swarm_id: swarmSel.value,
              topic,
              mode,
              author: "human",
              author_type: "human",
              participants: mode === "blind" && participants.length > 0 ? participants : undefined,
              rounds: mode === "blind" ? Number(roundsSel.value) : undefined,
              context_refs: refs.length > 0 ? refs : undefined,
            });
            ctx.pushToast({
              title: mode === "blind" ? "盲评会议室已启动" : "会议室已创建",
              detail: res.room.topic,
              tone: "ok",
            });
            ctx.closeDrawer();
            await ctx.refreshAll();
            onCreated?.(res.room);
            ctx.navigate(`/rooms/${encodeURIComponent(res.room.id)}`);
          } catch (err) {
            ctx.reportError("创建会议室失败", err);
            submitBtn.disabled = false;
          }
        })();
      });

      body.appendChild(form);
    },
  });
}

function renderDebatePanel(debate: Debate, ctx: AppContext): HTMLElement {
  const refCb = createRefCallbacks(ctx);
  const swarmId = debate.swarm_id;
  const isRunning = debate.status === "running";

  const cardsWrap = el("div", { class: isRunning ? "blind-seats" : "debate-grid blind-reveal-list" });
  for (const p of debate.participants) {
    const sealed = isRunning && !p.position && !p.error;
    if (sealed) {
      cardsWrap.appendChild(
        el(
          "div",
          { class: "blind-seat", "data-debate-sealed": p.name },
          el("span", undefined, `${p.name} (${p.harness || "auto"}${p.model ? `/${p.model}` : ""})`),
          el("span", undefined, p.submitted_at ? "已承诺 · 齐揭前密封" : "独立评审中…"),
        ),
      );
      continue;
    }

    cardsWrap.appendChild(
      el(
        "div",
        { class: "debate-card", "data-debate-participant": p.name },
        el(
          "div",
          { class: "inline-bar row-between" },
          el(
            "div",
            { class: "inline-bar" },
            el("strong", { class: "mono" }, p.name),
            p.harness ? el("span", { class: "tag-chip" }, p.harness) : null,
            p.model ? el("span", { class: "tag-chip" }, p.model) : null,
            p.round ? el("span", { class: "tag-chip" }, `R${p.round}`) : null,
          ),
          p.duration_ms ? el("span", { class: "mono muted text-11" }, formatDurationMs(p.duration_ms)) : null,
        ),
        p.error
          ? el("div", { class: "modal-error" }, p.error)
          : p.position
            ? renderMarkdown(p.position, refCb)
            : el("div", { class: "muted text-12" }, "等待立场提交…"),
        p.artifact_uri
          ? el("div", { class: "inline-bar mt-4" }, renderRefChip(p.artifact_uri, refCb, swarmId))
          : null,
      ),
    );
  }

  return el(
    "section",
    { class: "panel", "data-room-debate": debate.id },
    el(
      "div",
      { class: "panel-head" },
      el(
        "div",
        { class: "inline-bar" },
        el("span", { class: "caps" }, `HETEROGENEOUS BLIND DEBATE · ${debate.rounds} ROUNDS`),
        renderStatusCode(describeDebateStatus(debate.status), isRunning),
      ),
      debate.result_uri ? renderRefChip(debate.result_uri, refCb, swarmId) : null,
    ),
    el(
      "div",
      { class: "panel-body form-stack" },
      debate.summary
        ? el(
            "div",
            { class: "swarm-map-snippet" },
            el("div", { class: "caps" }, "综合裁决摘要"),
            renderMarkdown(debate.summary, refCb),
          )
        : null,
      debate.context_refs && debate.context_refs.length > 0
        ? el(
            "div",
            { class: "inline-bar" },
            el("span", { class: "caps" }, "CONTEXT"),
            ...debate.context_refs.map((u) => renderRefChip(u, refCb, swarmId)),
          )
        : null,
      cardsWrap,
    ),
  );
}

export function mountRoomsView(
  container: HTMLElement,
  ctx: AppContext,
  selectedRoomId?: string,
  opts: RoomsMountOptions = {},
): RoomsViewHandle {
  let modeFilter: "all" | "open" | "blind" = "all";
  let swarmScope: "active" | "all" = "active";
  let showClosed = true;
  let activeId = selectedRoomId || "";
  let replyToSeq: number | undefined;
  let draftText = "";
  let draftRefs = "";
  let sending = false;
  let pendingTargetSeq = opts.targetSeq;
  let highlightedSeq: number | undefined;
  let highlightTimer = 0;
  let loadEpoch = 0;
  let disposed = false;

  const root = el("div", { class: "view-container", "data-view": "rooms" });
  const filterTabs = el("div", { class: "tabs" });
  const scopeTabs = el("div", { class: "tabs" });
  const closedCheckbox = el("input", { type: "checkbox", checked: showClosed }) as HTMLInputElement;
  closedCheckbox.checked = showClosed;
  const closedLabel = el("label", { class: "room-filter-toggle" }, closedCheckbox, "显示已关闭");
  const stageSlot = el("div", { class: "form-stack" });

  const loadRoomDetail = async (roomId: string) => {
    if (!roomId || disposed) return;
    const myEpoch = ++loadEpoch;
    try {
      const detail = await ctx.getClient().getRoom(roomId, { limit: 200 });
      if (disposed || myEpoch !== loadEpoch) return;
      ctx.store.update((prev) => ({ ...prev, activeRoom: detail }));
    } catch (err) {
      if (!disposed && myEpoch === loadEpoch) {
        ctx.reportError("加载会议室详情失败", err);
      }
    }
  };

  const renderFilterTabs = () => {
    clearChildren(filterTabs);
    for (const [key, label] of [
      ["all", "全部"],
      ["open", "自由讨论"],
      ["blind", "盲评"],
    ] as const) {
      const btn = el(
        "button",
        {
          type: "button",
          class: modeFilter === key ? "tab-btn active" : "tab-btn",
          "data-room-filter": key,
        },
        label,
      );
      btn.addEventListener("click", () => {
        modeFilter = key;
        renderFilterTabs();
        if (!activeId) renderRoomList();
      });
      filterTabs.appendChild(btn);
    }

    clearChildren(scopeTabs);
    for (const [key, label] of [
      ["active", "当前蜂群"],
      ["all", "全部蜂群"],
    ] as const) {
      const btn = el(
        "button",
        {
          type: "button",
          class: swarmScope === key ? "tab-btn active" : "tab-btn",
          "data-room-scope": key,
        },
        label,
      );
      btn.addEventListener("click", () => {
        swarmScope = key;
        renderFilterTabs();
        if (!activeId) renderRoomList();
      });
      scopeTabs.appendChild(btn);
    }
  };

  const renderRoomList = () => {
    clearChildren(stageSlot);
    const st = ctx.store.get();
    const activeSwarmId = st.activeSwarmId;
    const list = st.rooms
      .filter((r) => {
        if (swarmScope === "active" && activeSwarmId && r.swarm_id !== activeSwarmId) return false;
        if (modeFilter !== "all" && r.mode !== modeFilter) return false;
        if (!showClosed && r.status === "closed") return false;
        return true;
      })
      .sort((a, b) => {
        if (a.status !== b.status) return a.status === "open" ? -1 : 1;
        return b.updated_at.localeCompare(a.updated_at);
      });

    if (list.length === 0) {
      stageSlot.appendChild(
        renderEmptyState(
          "暂无符合条件的会议室：点击「新建会议室」随时发起零阻塞开放讨论或异构盲评。",
          "新建会议室",
          () => openCreateRoomDrawer(ctx),
        ),
      );
      return;
    }

    const tbody = el("tbody");
    for (const rm of list) {
      const row = el(
        "tr",
        {
          class: "cursor-pointer",
          "data-room-row": rm.id,
          "data-room-mode": rm.mode,
        },
        el("td", undefined, renderStatusCode(describeRoomMode(rm.mode))),
        el(
          "td",
          undefined,
          el("div", { class: "fw-500" }, rm.topic),
          el(
            "div",
            { class: "muted text-11 mono mt-2" },
            `${resolveSwarmDisplayName(rm.swarm_id, st)} · by ${rm.created_by || "human"}${rm.debate_id ? ` · debate:${rm.debate_id}` : ""}`,
          ),
        ),
        el("td", undefined, renderStatusCode(describeRoomStatus(rm.status), rm.status === "open")),
        el("td", { class: "num-right" }, String(rm.message_count)),
        el("td", { class: "mono muted" }, formatClockTime(rm.updated_at)),
      );
      row.addEventListener("click", () => {
        activeId = rm.id;
        ctx.navigate(`/rooms/${encodeURIComponent(rm.id)}`);
      });
      tbody.appendChild(row);
    }

    stageSlot.appendChild(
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
              el("th", undefined, "MODE"),
              el("th", undefined, "议题 / 归属蜂群"),
              el("th", undefined, "STATUS"),
              el("th", { class: "num-right" }, "MSGS"),
              el("th", undefined, "UPDATED"),
            ),
          ),
          tbody,
        ),
      ),
    );
  };

  const renderRoomDetail = (detail: RoomDetailResponse) => {
    clearChildren(stageSlot);
    const refCb = createRefCallbacks(ctx);
    const rm = detail.room;
    const isClosed = rm.status === "closed";

    const backBtn = el("button", { type: "button", class: "btn btn-sm" }, "← 返回会议室列表");
    backBtn.addEventListener("click", () => {
      activeId = "";
      replyToSeq = undefined;
      ctx.navigate("/rooms");
    });

    const refreshDetailBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, icon("refresh", 13), "刷新");
    refreshDetailBtn.addEventListener("click", () => void loadRoomDetail(rm.id));

    const closeRoomBtn = !isClosed
      ? (() => {
          const b = el(
            "button",
            { type: "button", class: "btn btn-danger btn-sm", "data-room-action": "close" },
            "关闭会议室",
          );
          b.addEventListener("click", () => {
            void (async () => {
              const ok = await openConfirmModal({
                title: `关闭会议室「${rm.topic}」`,
                badge: "CLOSE ROOM",
                message: "确认关闭该会议室？关闭后将归档为只读状态，不再接受新发言。",
                confirmLabel: "确认关闭",
                tone: "danger",
              });
              if (!ok) return;
              try {
                await ctx.getClient().closeRoom(rm.id, {});
                ctx.pushToast({ title: "会议室已关闭", detail: rm.topic, tone: "neutral" });
                await loadRoomDetail(rm.id);
                await ctx.refreshAll();
              } catch (err) {
                ctx.reportError("关闭会议室失败", err);
              }
            })();
          });
          return b;
        })()
      : null;

    const headerPanel = el(
      "div",
      { class: "panel panel-body form-stack", "data-room-detail": rm.id },
      el(
        "div",
        { class: "inline-bar row-between" },
        el(
          "div",
          { class: "inline-bar" },
          backBtn,
          el("strong", undefined, rm.topic),
          renderStatusCode(describeRoomMode(rm.mode)),
          renderStatusCode(describeRoomStatus(rm.status), !isClosed),
        ),
        el("div", { class: "inline-bar" }, refreshDetailBtn, closeRoomBtn),
      ),
      el(
        "div",
        { class: "inline-bar mono fg2 text-11" },
        el("span", undefined, `room://${rm.id}`),
        el("span", undefined, `· 蜂群 ${resolveSwarmDisplayName(rm.swarm_id, ctx.store.get())}`),
        el("span", undefined, `· 发起人 ${rm.created_by || "human"}`),
        el("span", undefined, `· ${detail.messages.length} 条发言`),
        rm.result_uri ? renderRefChip(rm.result_uri, refCb, rm.swarm_id) : null,
      ),
      rm.summary ? el("div", { class: "swarm-map-snippet text-12" }, `结论摘要：${rm.summary}`) : null,
    );

    stageSlot.appendChild(headerPanel);

    // 关联异构盲评 Debate 展示区
    if (detail.debate) {
      stageSlot.appendChild(renderDebatePanel(detail.debate, ctx));
    }

    // 发言时间线
    if (pendingTargetSeq !== undefined && detail.messages.some((m) => m.seq === pendingTargetSeq)) {
      highlightedSeq = pendingTargetSeq;
      pendingTargetSeq = undefined;
      window.clearTimeout(highlightTimer);
      highlightTimer = window.setTimeout(() => {
        if (disposed) return;
        highlightedSeq = undefined;
        renderStage();
      }, 3200);
    }

    const timeline = el("div", { class: "form-stack", "data-room-messages": "true" });
    let highlightedRow: HTMLElement | null = null;
    if (detail.messages.length === 0) {
      timeline.appendChild(renderEmptyState("会议室暂无发言，在下方发表首条观点或等待参评驱动汇报。"));
    } else {
      for (const m of detail.messages) {
        const isHl = highlightedSeq !== undefined && m.seq === highlightedSeq;
        const replyBtn = !isClosed
          ? (() => {
              const b = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, `回复 #${m.seq}`);
              b.addEventListener("click", () => {
                replyToSeq = m.seq;
                renderStage();
              });
              return b;
            })()
          : null;

        const row = el(
          "div",
          {
            class: isHl ? "msg-row msg-row-highlight" : "msg-row",
            "data-room-msg-seq": String(m.seq),
          },
          el("div", { class: "msg-spine linked" }),
          el(
            "div",
            { class: m.author_type === "human" ? "msg-avatar human" : "msg-avatar" },
            m.author.slice(0, 1).toUpperCase(),
          ),
          el(
            "div",
            { class: "msg-content" },
            el(
              "div",
              { class: "msg-meta" },
              el("span", { class: "room-seq-badge mono" }, `#${m.seq}`),
              el("strong", { class: "mono" }, m.author),
              m.harness ? el("span", { class: "tag-chip" }, m.harness) : null,
              m.model ? el("span", { class: "tag-chip" }, m.model) : null,
              m.reply_to_seq ? el("span", { class: "forum-reply-parent-hint mono" }, `回复 #${m.reply_to_seq}`) : null,
              replyBtn,
            ),
            renderMarkdown(m.body, refCb),
            m.artifact_uri || (m.refs && m.refs.length > 0)
              ? el(
                  "div",
                  { class: "inline-bar mt-6" },
                  m.artifact_uri ? renderRefChip(m.artifact_uri, refCb, rm.swarm_id) : null,
                  ...(m.refs ?? []).map((u) => renderRefChip(u, refCb, rm.swarm_id)),
                )
              : null,
          ),
          el("div", { class: "msg-side" }, el("span", undefined, formatClockTime(m.created_at))),
        );
        if (isHl) highlightedRow = row;
        timeline.appendChild(row);
      }
    }

    stageSlot.appendChild(el("section", { class: "panel panel-body" }, timeline));

    // 底部发言输入区
    if (!isClosed) {
      const ta = el("textarea", {
        class: "textarea",
        rows: "3",
        placeholder: replyToSeq
          ? `回复 #${replyToSeq}（支持 @成员名 零阻塞指针通知，Ctrl/Cmd+Enter 发送）…`
          : "发表会议室观点（支持 @成员名 与 Markdown，Ctrl/Cmd+Enter 发送）…",
        "data-room-composer": "text",
      }) as HTMLTextAreaElement;
      ta.value = draftText;

      const refsIn = el("input", {
        type: "text",
        class: "input mono flex-1",
        placeholder: "附带引用 URI，逗号分隔（可选）",
        value: draftRefs,
      }) as HTMLInputElement;
      refsIn.value = draftRefs;

      const sendBtn = el(
        "button",
        { type: "button", class: "btn btn-primary", "data-room-action": "send" },
        "发送发言",
      ) as HTMLButtonElement;
      sendBtn.disabled = sending;

      const submit = async () => {
        const text = ta.value.trim();
        if (!text || sending) return;
        const refs = refsIn.value
          .split(",")
          .map((s) => s.trim())
          .filter(Boolean);
        sending = true;
        sendBtn.disabled = true;
        try {
          await ctx.getClient().postRoomMessage(rm.id, {
            text,
            author: "human",
            author_type: "human",
            reply_to_seq: replyToSeq,
            refs: refs.length > 0 ? refs : undefined,
          });
          draftText = "";
          draftRefs = "";
          replyToSeq = undefined;
          await loadRoomDetail(rm.id);
        } catch (err) {
          ctx.reportError("发送会议室消息失败", err);
        } finally {
          sending = false;
          sendBtn.disabled = false;
        }
      };

      ta.addEventListener("input", () => {
        draftText = ta.value;
      });
      refsIn.addEventListener("input", () => {
        draftRefs = refsIn.value;
      });
      ta.addEventListener("keydown", (ev) => {
        if (!ev.isComposing && (ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
          ev.preventDefault();
          void submit();
        }
      });
      sendBtn.addEventListener("click", () => void submit());

      const targetBar = replyToSeq
        ? (() => {
            const cancelReply = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "取消回复此楼");
            cancelReply.addEventListener("click", () => {
              replyToSeq = undefined;
              renderStage();
            });
            return el(
              "div",
              { class: "forum-reply-target-bar" },
              el("span", { class: "mono" }, `正在回复楼层 #${replyToSeq}`),
              cancelReply,
            );
          })()
        : null;

      stageSlot.appendChild(
        el(
          "div",
          { class: "panel panel-body form-stack" },
          targetBar,
          ta,
          el("div", { class: "inline-bar" }, refsIn, sendBtn),
        ),
      );
    }

    if (highlightedRow && typeof highlightedRow.scrollIntoView === "function") {
      highlightedRow.scrollIntoView({ block: "center" });
    }
  };

  const renderStage = () => {
    if (!activeId) {
      renderRoomList();
      return;
    }
    const active = ctx.store.get().activeRoom;
    if (!active || active.room.id !== activeId) {
      clearChildren(stageSlot);
      stageSlot.appendChild(el("div", { class: "muted mono" }, `正在加载会议室 ${activeId}…`));
      return;
    }
    renderRoomDetail(active);
  };

  closedCheckbox.addEventListener("change", () => {
    showClosed = closedCheckbox.checked;
    if (!activeId) renderRoomList();
  });

  const newBtn = el(
    "button",
    { type: "button", class: "btn btn-primary", "data-room-action": "create" },
    icon("plus", 14),
    "新建会议室",
  );
  newBtn.addEventListener("click", () => openCreateRoomDrawer(ctx));

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "异步会议室与盲评"),
      el("div", { class: "inline-bar" }, scopeTabs, filterTabs, closedLabel, newBtn),
    ),
    stageSlot,
  );
  renderFilterTabs();
  clearChildren(container);
  container.appendChild(root);

  let lastRenderedRooms: readonly Room[] | null = null;
  let lastRenderedSwarmId: string | null | undefined = undefined;
  let lastRenderedActiveRoom: RoomDetailResponse | null | undefined = undefined;

  if (activeId) {
    void loadRoomDetail(activeId);
  }
  renderStage();
  {
    const st0 = ctx.store.get();
    lastRenderedRooms = st0.rooms;
    lastRenderedSwarmId = st0.activeSwarmId;
    lastRenderedActiveRoom = st0.activeRoom;
  }

  return {
    update: () => {
      if (disposed) return;
      const st = ctx.store.get();
      if (!activeId) {
        if (st.rooms === lastRenderedRooms && st.activeSwarmId === lastRenderedSwarmId) return;
        lastRenderedRooms = st.rooms;
        lastRenderedSwarmId = st.activeSwarmId;
        renderRoomList();
        return;
      }
      if (st.activeRoom === lastRenderedActiveRoom) return;
      lastRenderedActiveRoom = st.activeRoom;
      renderStage();
    },
    destroy: () => {
      disposed = true;
      window.clearTimeout(highlightTimer);
    },
  };
}
