// 全局轻量通知栈（最多 3 条并行可见，支持可选快捷操作按钮）。

import { clearChildren, el } from "../dom";

export interface ToastAction {
  readonly label: string;
  readonly onClick: () => void;
}

export interface ToastNotice {
  readonly id: string;
  readonly title: string;
  readonly detail?: string;
  readonly tone: "neutral" | "ok" | "warn" | "danger" | "signal";
  readonly action?: ToastAction;
}

export interface ToastHostHandle {
  readonly element: HTMLElement;
  readonly push: (notice: ToastNotice) => void;
  readonly clear: () => void;
}

export function createToastHost(): ToastHostHandle {
  const element = el("div", { class: "toast-host", "aria-live": "polite" });
  let toasts: ToastNotice[] = [];

  const render = () => {
    clearChildren(element);
    for (const t of toasts.slice(0, 3)) {
      const dismissThis = () => {
        toasts = toasts.filter((x) => x.id !== t.id);
        render();
      };
      const dismiss = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "×");
      dismiss.addEventListener("click", dismissThis);

      const actionBtn = t.action
        ? (() => {
            const b = el("button", { type: "button", class: "btn btn-sm" }, t.action!.label);
            b.addEventListener("click", () => {
              t.action!.onClick();
              dismissThis();
            });
            return b;
          })()
        : null;

      element.appendChild(
        el(
          "div",
          { class: `toast tone-${t.tone}` },
          el(
            "div",
            { class: "inline-bar row-between" },
            el("strong", undefined, t.title),
            dismiss,
          ),
          t.detail ? el("div", { class: "fg2 mt-2 text-12" }, t.detail) : null,
          actionBtn ? el("div", { class: "inline-bar mt-6" }, actionBtn) : null,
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
      }, 3600);
    }
  };

  return {
    element,
    push,
    clear: () => {
      toasts = [];
      render();
    },
  };
}
