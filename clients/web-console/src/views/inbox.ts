// 模块 ⑦-A：Attention Inbox（RFC-0003 §4.7.1）。
// 红线：主控台仅呈现非签名卡片摘要与标已读，绝不渲染签字确认按钮；签字唯一入口是新标签 /tcb/confirm?card_id=。

import { BlockedKind, PayloadDeliveryMode, type InboxItem } from "@nerv/sdk-ts";
import {
  applyMarkSeen,
  BLOCKED_KIND_SEMANTICS,
  cliInboxAnswer,
  cliInboxShow,
  formatPresenceTier,
  formatRelativeTime,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import {
  renderEmptyState,
  renderIdChip,
  renderStatusCode,
  renderTcbSignLink,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

/** S2-P2-08：供完整收件箱与反射弧待办抽屉共用的澄清提问自由文本答复抽屉。 */
export function openAnswerQuestionDrawer(ctx: AppContext, item: InboxItem): void {
  const c = item.card;
  if (!c) return;
  ctx.openDrawer({
    title: `回答澄清提问 · ${c.cardId}`,
    badge: "ANSWER QUESTION",
    render: (body) => {
      const answerInput = el("textarea", {
        class: "textarea",
        rows: "4",
        placeholder: "输入你的自由文本回复（将经 InboxService.AnswerQuestion 回送给等待中的 Agent）…",
      }) as HTMLTextAreaElement;
      const cliLine = el("div", { class: "cli-preview" }, cliInboxAnswer(c.shortCode || c.cardId));
      answerInput.addEventListener("input", () => {
        cliLine.textContent = cliInboxAnswer(c.shortCode || c.cardId, answerInput.value.trim() || undefined);
      });
      const submitBtn = el("button", { type: "submit", class: "btn btn-signal" }, "提交回复");
      const form = el(
        "form",
        { class: "form-stack" },
        renderStatusCode(BLOCKED_KIND_SEMANTICS[item.kind]),
        el(
          "dl",
          { class: "kv-grid" },
          el("dt", undefined, "Card ID"),
          el("dd", undefined, renderIdChip(c.cardId)),
          el("dt", undefined, "Swarm / Agent"),
          el("dd", { class: "mono" }, `${item.swarmId || "—"} / ${item.agentId || "—"}`),
          el("dt", undefined, "card_rev"),
          el("dd", { class: "mono" }, c.cardRev.toString()),
        ),
        el("div", { class: "field" }, el("label", undefined, "回答正文 (answer_text)"), answerInput),
        cliLine,
        submitBtn,
      );
      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        const answerText = answerInput.value.trim();
        if (!answerText) return;
        void (async () => {
          submitBtn.disabled = true;
          const opKey = ctx.makeOpKey(c.cardId);
          // G-26：非主权澄清提问直接走 InboxService.AnswerQuestion
          const res = await ctx.executeOp(`回答提问 ${c.cardId}`, opKey, () =>
            ctx.clients.inbox.answerQuestion({
              opKey,
              cardId: c.cardId,
              expectedCardRev: c.cardRev,
              answerText,
            }),
          );
          submitBtn.disabled = false;
          if (res) {
            await ctx.refreshAll();
            ctx.closeDrawer();
          }
        })();
      });
      body.appendChild(form);
      answerInput.focus();
    },
  });
}

/** S2-P2-08：统一收件箱与待办抽屉的主操作分流（QUESTION / LOCAL_ONLY / 主权 TCB 签字）。 */
export function renderInboxPrimaryAction(ctx: AppContext, it: InboxItem): HTMLElement | null {
  if (it.kind === BlockedKind.QUESTION && it.card?.cardId) {
    const ansBtn = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "回答提问");
    ansBtn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      openAnswerQuestionDrawer(ctx, it);
    });
    return ansBtn;
  }
  if (it.card?.cardId) {
    if (it.card.payloadDeliveryMode === PayloadDeliveryMode.LOCAL_ONLY) {
      return el(
        "code",
        { class: "id-chip", title: "LOCAL_ONLY 仅限本机查看" },
        cliInboxShow(it.card.shortCode || it.card.cardId),
      );
    }
    return renderTcbSignLink(it.card.cardId, "前往签字", ctx.store.get().tcbOrigin, it.card.shortCode);
  }
  if (it.kind === BlockedKind.QUESTION && it.swarmId) {
    const ansBtn = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "去对话回答");
    ansBtn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      ctx.navigate(`/chat/${encodeURIComponent(it.swarmId)}`);
    });
    return ansBtn;
  }
  return null;
}

export function mountInboxView(container: HTMLElement, ctx: AppContext): { update: () => void } {
  let unreadOnly = false;
  let kindFilter: BlockedKind | "all" = "all";

  const root = el("div", { class: "view-container" });
  const titleEl = el("h1", { class: "view-title" });
  const listSlot = el("div");

  const filterBar = el("div", { class: "inline-bar" });
  const kindSel = el(
    "select",
    { class: "select" },
    el("option", { value: "all" }, "全部阻塞类别"),
    el("option", { value: String(BlockedKind.SOVEREIGN_SIGNOFF) }, "主权签字 (sovereign_signoff)"),
    el("option", { value: String(BlockedKind.PERMISSION) }, "原生权限 (permission)"),
    el("option", { value: String(BlockedKind.QUESTION) }, "澄清提问 (question)"),
    el("option", { value: String(BlockedKind.AUTH) }, "认证失效 (auth)"),
    el("option", { value: String(BlockedKind.BUDGET_CAP) }, "预算硬顶 (budget_cap)"),
    el("option", { value: String(BlockedKind.LOOP_INTERLOCK) }, "回路联锁 (loop_interlock)"),
    el("option", { value: String(BlockedKind.RUNTIME_BLOCKED) }, "运行时阻塞 (runtime_blocked)"),
  ) as HTMLSelectElement;

  const unreadBtn = el("button", { type: "button", class: "btn btn-sm" }, "仅未读");
  const markAllBtn = el("button", { type: "button", class: "btn btn-sm" }, "全部标为已读");

  const openCardPreviewDrawer = (item: InboxItem) => {
    const c = item.card;
    if (!c) return;
    if (item.kind === BlockedKind.QUESTION) {
      openAnswerQuestionDrawer(ctx, item);
      return;
    }
    const renderCardBody = (body: HTMLElement) => {
      clearChildren(body);
      body.append(
        renderStatusCode(BLOCKED_KIND_SEMANTICS[item.kind]),
        el(
          "div",
          { class: "muted text-12" },
          "安全隔离说明：主控台仅呈现非签名概要，不渲染签字参数亦不采集在场证明；请前往物理隔离的 /tcb/confirm 核对 action_digest 后签字。",
        ),
        el(
          "dl",
          { class: "kv-grid" },
          el("dt", undefined, "Card ID"),
          el("dd", undefined, renderIdChip(c.cardId)),
          el("dt", undefined, "权威名称"),
          el("dd", { class: "mono" }, `${c.authorityName || c.authorityId}`),
          el("dt", undefined, "SSH 短码"),
          el("dd", { class: "mono" }, c.shortCode || "—"),
          el("dt", undefined, "要求在场等级"),
          el("dd", { class: "mono" }, formatPresenceTier(c.requiredPresence)),
          el("dt", undefined, "过期时间"),
          el("dd", { class: "mono" }, formatRelativeTime(c.expiresAt)),
        ),
        c.payloadDeliveryMode === PayloadDeliveryMode.LOCAL_ONLY
          ? el("div", { class: "cli-preview" }, `仅限本机查看：${cliInboxShow(c.shortCode || c.cardId)}`)
          : renderTcbSignLink(c.cardId, "前往独立 TCB 确认页签字", ctx.store.get().tcbOrigin, c.shortCode),
      );
    };
    ctx.openDrawer({
      title: `待批卡片 · ${c.actionType}`,
      badge: "NON-SIGNED SUMMARY",
      render: renderCardBody,
      // S2-P1-04：tcb_origin 被清空时实时移除已打开抽屉中的旧 TCB 链接
      onStoreUpdate: renderCardBody,
    });
  };

  const renderList = () => {
    const cur = ctx.store.get();
    titleEl.textContent = `收件箱 · 待签 ${cur.dashboard.pendingCardsTotal}`;
    clearChildren(listSlot);
    const items = cur.dashboard.inboxItems.filter((it) => {
        if (unreadOnly && it.seen) return false;
        if (kindFilter !== "all" && it.kind !== kindFilter) return false;
        return true;
      });

    if (items.length === 0) {
      listSlot.appendChild(renderEmptyState("当前筛选条件下 Attention Inbox 为空。"));
      return;
    }

    const tbody = el("tbody");
    for (const it of items) {
      const seenBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, it.seen ? "标未读" : "标已读");
      seenBtn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        const opKey = ctx.makeOpKey(it.itemId);
        void ctx.clients.inbox
          .markSeen({ clientId: ctx.clientId, itemId: it.itemId, seen: !it.seen, opKey })
          .then(() => {
            ctx.store.update((prev) => ({
              ...prev,
              dashboard: applyMarkSeen(prev.dashboard, it.itemId, !it.seen),
            }));
            renderList();
          });
      });

      const actions = el("div", { class: "inline-bar" }, seenBtn);
      const primaryAct = renderInboxPrimaryAction(ctx, it);
      if (primaryAct) actions.appendChild(primaryAct);

      const rowCls = [it.seen ? "seen-row" : "", it.card ? "cursor-pointer" : ""].filter(Boolean).join(" ");
      const row = el(
        "tr",
        { class: rowCls || undefined },
        el("td", undefined, renderStatusCode(BLOCKED_KIND_SEMANTICS[it.kind])),
        el(
          "td",
          undefined,
          el("div", { class: "mono" }, it.card?.actionType || it.runtimeBlockedReason || it.itemId),
          it.aggregatedCount > 1 ? el("span", { class: "mono muted" }, `聚合 ×${it.aggregatedCount}`) : null,
        ),
        el(
          "td",
          { class: "fg2" },
          `${it.swarmId ? resolveSwarmDisplayName(it.swarmId, cur) : "—"} / ${it.agentId || "—"}`,
        ),
        el("td", { class: "mono muted" }, formatRelativeTime(it.updatedAt)),
        el("td", undefined, actions),
      );
      if (it.card) {
        row.addEventListener("click", () => openCardPreviewDrawer(it));
      }
      tbody.appendChild(row);
    }

    listSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el(
          "div",
          { class: "panel-head" },
          el("span", { class: "caps" }, `ATTENTION INBOX · ${items.length} ITEMS`),
          el("span", { class: "mono muted" }, `pending_cards_total=${ctx.store.get().dashboard.pendingCardsTotal}`),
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
              el("th", undefined, "KIND"),
              el("th", undefined, "DETAIL"),
              el("th", undefined, "SWARM / AGENT"),
              el("th", undefined, "UPDATED"),
              el("th", undefined, "ACTIONS"),
            ),
          ),
          tbody,
        ),
      ),
    );
  };

  kindSel.addEventListener("change", () => {
    kindFilter = kindSel.value === "all" ? "all" : (Number(kindSel.value) as BlockedKind);
    renderList();
  });
  unreadBtn.addEventListener("click", () => {
    unreadOnly = !unreadOnly;
    unreadBtn.classList.toggle("btn-primary", unreadOnly);
    renderList();
  });
  markAllBtn.addEventListener("click", () => {
    const unseenIds = ctx.store
      .get()
      .dashboard.inboxItems.filter((i) => !i.seen)
      .map((i) => i.itemId);
    if (unseenIds.length === 0) return;
    const opKey = ctx.makeOpKey("inbox-batch");
    void ctx.clients.inbox
      .markSeenBatch({ opKey, clientId: ctx.clientId, itemIds: unseenIds, seen: true })
      .then(() => {
        ctx.store.update((prev) => {
          let dash = prev.dashboard;
          for (const id of unseenIds) dash = applyMarkSeen(dash, id, true);
          return { ...prev, dashboard: dash };
        });
        renderList();
      });
  });

  filterBar.append(kindSel, unreadBtn, markAllBtn);
  root.append(
    el("div", { class: "view-header" }, titleEl, filterBar),
    listSlot,
  );
  renderList();
  clearChildren(container);
  container.appendChild(root);

  return { update: renderList };
}
