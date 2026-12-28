// 全局通知栈（R3-P1-02：独立订阅 tcbOrigin 变更，确保常驻 signal 通知内的签字链接即时重绘或回落 CLI）。

import type { EvidenceLevel, OpKey } from "@nerv/sdk-ts";
import type { ConsoleState, Store } from "@nerv/ui-core";
import { renderEvidenceTicks, renderTcbSignLink } from "../components/primitives";
import type { ToastNotice } from "../context";
import { clearChildren, el } from "../dom";

export interface ToastHostDeps {
  getTcbOrigin: () => string;
  getEvidenceLevel: (opId: string) => EvidenceLevel | undefined;
  onLookupOp: (opKey: OpKey) => void;
  /** 可选自定义待批卡片操作区渲染器（默认回落 renderTcbSignLink）。 */
  renderCardAction?: (cardId: string, onDone: () => void) => HTMLElement;
}

export interface ToastHostHandle {
  element: HTMLElement;
  push: (t: ToastNotice) => void;
  render: () => void;
  attachStore: (store: Store<ConsoleState>) => () => void;
}

export function createToastHost(deps: ToastHostDeps): ToastHostHandle {
  const element = el("div", { class: "toast-host", "aria-live": "polite" });
  let toasts: ToastNotice[] = [];
  let lastRenderedTcbOrigin = "";
  let lastDirectApproval = false;

  const render = () => {
    const tcbOrigin = deps.getTcbOrigin();
    lastRenderedTcbOrigin = tcbOrigin;
    clearChildren(element);
    for (const t of toasts.slice(0, 3)) {
      const dismissThis = () => {
        toasts = toasts.filter((x) => x.id !== t.id);
        render();
      };
      const dismiss = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "×");
      dismiss.addEventListener("click", dismissThis);
      const footer = el("div", { class: "inline-bar mt-6" });
      if (t.cardId) {
        footer.appendChild(
          deps.renderCardAction
            ? deps.renderCardAction(t.cardId, dismissThis)
            : renderTcbSignLink(t.cardId, "前往签字", tcbOrigin),
        );
      }
      if (t.tone === "warn" && t.opKey) {
        const lookupBtn = el("button", { type: "button", class: "btn btn-sm" }, "立即查账");
        lookupBtn.addEventListener("click", () => deps.onLookupOp(t.opKey!));
        footer.appendChild(lookupBtn);
      }

      const evLevel = t.opKey ? deps.getEvidenceLevel(t.opKey.opId) : undefined;

      element.appendChild(
        el(
          "div",
          { class: `toast tone-${t.tone}` },
          el(
            "div",
            { class: "inline-bar row-between" },
            el("strong", undefined, t.title),
            el(
              "div",
              { class: "inline-bar" },
              evLevel !== undefined ? renderEvidenceTicks(evLevel, t.tone === "warn") : null,
              dismiss,
            ),
          ),
          t.detail ? el("div", { class: "fg2 mt-2" }, t.detail) : null,
          footer.children.length > 0 ? footer : null,
        ),
      );
    }
  };

  const push = (t: ToastNotice) => {
    toasts = [t, ...toasts].slice(0, 3);
    render();
    if (t.tone === "ok" || t.tone === "neutral") {
      window.setTimeout(() => {
        toasts = toasts.filter((x) => x.id !== t.id);
        render();
      }, 3500);
    }
  };

  const attachStore = (store: Store<ConsoleState>): (() => void) => {
    const cur = store.get();
    lastRenderedTcbOrigin = cur.tcbOrigin;
    lastDirectApproval = cur.supportedFeatures.includes("console_direct_approval");
    return store.subscribe((nextState) => {
      const nextDirect = nextState.supportedFeatures.includes("console_direct_approval");
      if (nextState.tcbOrigin !== lastRenderedTcbOrigin || nextDirect !== lastDirectApproval) {
        lastDirectApproval = nextDirect;
        if (toasts.length > 0) {
          render();
        } else {
          lastRenderedTcbOrigin = nextState.tcbOrigin;
        }
      }
    });
  };

  return { element, push, render, attachStore };
}
