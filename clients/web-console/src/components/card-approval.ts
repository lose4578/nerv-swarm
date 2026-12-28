// 主控台已登录会话直批组件：
// 当后端通过 GetCapabilities.supported_features 下发 "console_direct_approval" 时（默认 require_tcb_approval=false），
// 在主控台行内/抽屉直接渲染选项批复按钮并调用 v1alpha1 ConsoleApprovalService.SubmitCardDecision；
// 当后端开启严格 TCB 模式（不含特性位）或卡片为跨组织联邦配对时，无缝回退 renderTcbSignLink。

import {
  OutcomeStatus,
  PayloadDeliveryMode,
  PermissionOptionScope,
  SovereignActionClass,
  type PendingConfirmationCard,
  type PermissionOption,
} from "@nerv/sdk-ts";
import { cliInboxShow, type ConsoleState } from "@nerv/ui-core";
import type { AppContext } from "../context";
import { el } from "../dom";
import { renderTcbSignLink } from "./primitives";

/** 服务端在 require_tcb_approval=false 时通过 GetCapabilities 宣告的特性位。 */
export const CONSOLE_DIRECT_APPROVAL_FEATURE = "console_direct_approval";

/** 检测当前会话是否启用主控台直接批复模式。 */
export function isDirectApprovalEnabled(state: ConsoleState): boolean {
  return state.supportedFeatures.includes(CONSOLE_DIRECT_APPROVAL_FEATURE);
}

/** 检测指定卡片是否允许在主控台直接批复（LOCAL_ONLY 与跨组织联邦配对除外）。 */
export function canDirectApproveCard(
  state: ConsoleState,
  card?: PendingConfirmationCard,
): boolean {
  if (!isDirectApprovalEnabled(state)) return false;
  if (card?.payloadDeliveryMode === PayloadDeliveryMode.LOCAL_ONLY) return false;
  if (card?.sovereignClass === SovereignActionClass.ACCEPT_FEDERATION) return false;
  return true;
}

/** 判断选项是否为明确拒绝操作（对应危险按钮样式与 LOCAL_ONLY 允许拒绝语义）。 */
export function isDenyPermissionOption(opt: {
  readonly optionId: string;
  readonly scope?: PermissionOptionScope;
}): boolean {
  if (opt.scope === PermissionOptionScope.DENY) return true;
  const lower = opt.optionId.trim().toLowerCase();
  return lower === "deny" || lower === "reject" || lower === "reject_once" || lower === "cancel";
}

export interface CardDecisionTarget {
  readonly cardId: string;
  readonly cardRev?: bigint;
  readonly actionDigest?: Uint8Array;
  readonly actionType?: string;
  readonly options?: readonly PermissionOption[];
}

export interface CardDecisionButtonsOptions {
  readonly compact?: boolean;
  readonly onlyDeny?: boolean;
  readonly onDone?: () => void;
}

interface ResolvedDecisionOption {
  readonly optionId: string;
  readonly label: string;
  readonly scope?: PermissionOptionScope;
  readonly requiresSovereignSignoff?: boolean;
}

function resolveDecisionOptions(
  card: CardDecisionTarget,
  onlyDeny: boolean,
): readonly ResolvedDecisionOption[] {
  const source: readonly ResolvedDecisionOption[] =
    card.options && card.options.length > 0
      ? card.options.map((opt) => ({
          optionId: opt.optionId,
          label: opt.label || opt.optionId,
          scope: opt.scope,
          requiresSovereignSignoff: opt.requiresSovereignSignoff,
        }))
      : [
          { optionId: "approve", label: "同意" },
          { optionId: "reject", label: "拒绝", scope: PermissionOptionScope.DENY },
        ];

  if (!onlyDeny) return source;
  const denies = source.filter((opt) => isDenyPermissionOption(opt));
  return denies.length > 0
    ? denies
    : [{ optionId: "reject", label: "拒绝", scope: PermissionOptionScope.DENY }];
}

/** 渲染卡片直批选项按钮组（带防连点禁用锁，提交后自动刷新全站状态）。 */
export function renderCardDecisionButtons(
  ctx: AppContext,
  card: CardDecisionTarget,
  opts: CardDecisionButtonsOptions = {},
): HTMLElement {
  const compact = opts.compact ?? true;
  const options = resolveDecisionOptions(card, opts.onlyDeny ?? false);
  const group = el("div", {
    class: "inline-bar",
    "data-card-direct-approval": card.cardId,
  });

  const buttons: HTMLButtonElement[] = [];
  let busy = false;
  let seenNonDeny = false;

  for (const opt of options) {
    const isDeny = isDenyPermissionOption(opt);
    let toneCls = "btn-signal";
    if (isDeny) {
      toneCls = "btn-danger";
    } else if (!seenNonDeny && !opt.requiresSovereignSignoff) {
      toneCls = "btn-primary";
      seenNonDeny = true;
    } else {
      seenNonDeny = true;
    }

    const btn = el(
      "button",
      {
        type: "button",
        class: compact ? `btn ${toneCls} btn-sm` : `btn ${toneCls}`,
        "data-card-decision-card": card.cardId,
        "data-card-decision-option": opt.optionId,
        title: opt.requiresSovereignSignoff
          ? `${opt.label}（持久授权选项）`
          : opt.label,
      },
      opt.label,
    ) as HTMLButtonElement;

    btn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      if (busy) return;
      busy = true;
      for (const b of buttons) b.disabled = true;

      void (async () => {
        let completed = false;
        try {
          const opKey = ctx.makeOpKey(card.cardId);
          const actionLabel = card.actionType ? `${opt.label} · ${card.actionType}` : `${opt.label} ${card.cardId}`;
          const res = await ctx.executeOp(actionLabel, opKey, () =>
            ctx.v1alpha1.consoleApproval.submitCardDecision({
              opKey,
              cardId: card.cardId,
              expectedCardRev: card.cardRev ?? 0n,
              actionDigest: card.actionDigest ?? new Uint8Array(),
              decisionOptionId: opt.optionId,
            }),
          );
          if (res && res.result?.status !== OutcomeStatus.REJECTED) {
            completed = true;
            await ctx.refreshAll();
            opts.onDone?.();
          }
        } finally {
          if (!completed) {
            busy = false;
            for (const b of buttons) b.disabled = false;
          }
        }
      })();
    });

    buttons.push(btn);
    group.appendChild(btn);
  }

  return group;
}

export interface CardApprovalActionOptions {
  readonly cardId: string;
  readonly card?: PendingConfirmationCard;
  readonly label?: string;
  readonly shortCode?: string;
  readonly compact?: boolean;
  readonly onDone?: () => void;
}

/** 统一卡片批复入口：直批模式渲染内联同意/拒绝按钮；严格 TCB 模式或特殊卡片无缝回退独立签字链接。 */
export function renderCardApprovalAction(
  ctx: AppContext,
  opts: CardApprovalActionOptions,
): HTMLElement {
  const state = ctx.store.get();
  const card =
    opts.card ??
    state.dashboard.inboxItems.find((item) => item.card?.cardId === opts.cardId)?.card;

  if (canDirectApproveCard(state, card)) {
    return renderCardDecisionButtons(
      ctx,
      card ?? { cardId: opts.cardId },
      { compact: opts.compact ?? true, onDone: opts.onDone },
    );
  }

  if (card?.payloadDeliveryMode === PayloadDeliveryMode.LOCAL_ONLY) {
    const cliChip = el(
      "code",
      { class: "id-chip", title: "LOCAL_ONLY 仅限本机查看" },
      cliInboxShow(opts.shortCode || card.shortCode || card.cardId),
    );
    if (!isDirectApprovalEnabled(state)) {
      return cliChip;
    }
    return el(
      "div",
      { class: "inline-bar" },
      cliChip,
      renderCardDecisionButtons(ctx, card, {
        compact: opts.compact ?? true,
        onlyDeny: true,
        onDone: opts.onDone,
      }),
    );
  }

  return renderTcbSignLink(
    opts.cardId,
    opts.label ?? "前往签字",
    state.tcbOrigin,
    opts.shortCode ?? card?.shortCode,
  );
}
