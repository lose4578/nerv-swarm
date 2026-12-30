// 统一结构化无障碍模态组件（替换全站全部 window.prompt / window.confirm）。
// 严格遵守 CSP 与安全红线：零 innerHTML、零内联 style 属性、带 IME 组字守卫与 ESC/焦点回退。

import { clearChildren, el } from "../dom";

export type ModalTone = "primary" | "signal" | "danger";

export interface ConfirmModalOptions {
  readonly title: string;
  readonly message: string;
  readonly detail?: string;
  readonly badge?: string;
  readonly confirmLabel?: string;
  readonly cancelLabel?: string;
  readonly tone?: ModalTone;
  readonly container?: HTMLElement;
}

export interface FormFieldOption {
  readonly value: string;
  readonly label: string;
  readonly disabled?: boolean;
}

export interface FormFieldDef {
  readonly name: string;
  readonly label: string;
  readonly type?: "text" | "textarea" | "select" | "number" | "password";
  readonly placeholder?: string;
  readonly value?: string;
  readonly required?: boolean;
  readonly hint?: string;
  readonly mono?: boolean;
  readonly options?: readonly FormFieldOption[];
}

export interface FormModalOptions {
  readonly title: string;
  readonly description?: string;
  readonly badge?: string;
  readonly fields: readonly FormFieldDef[];
  readonly confirmLabel?: string;
  readonly cancelLabel?: string;
  readonly tone?: ModalTone;
  readonly validate?: (values: Record<string, string>) => string | null;
  readonly container?: HTMLElement;
}

export interface DangerTypeConfirmOptions {
  readonly title: string;
  readonly message: string;
  readonly expectedText: string;
  readonly inputLabel?: string;
  readonly placeholder?: string;
  readonly badge?: string;
  readonly confirmLabel?: string;
  readonly cancelLabel?: string;
  readonly container?: HTMLElement;
}

let activeModalCount = 0;
let modalIdSeq = 0;

/** 查询当前是否存在打开中的结构化模态框（用于避免全局 ESC 误关下层抽屉）。 */
export function hasOpenModal(): boolean {
  return activeModalCount > 0;
}

function toneButtonClass(tone: ModalTone = "primary"): string {
  if (tone === "danger") return "btn btn-danger";
  if (tone === "signal") return "btn btn-signal";
  return "btn btn-primary";
}

function resolveModalHost(container?: HTMLElement): HTMLElement {
  const host = container ?? document.body ?? document.documentElement;
  if (!host) {
    throw new Error("无法挂载模态框：文档根节点不可用");
  }
  return host;
}

function removeNode(node: HTMLElement): void {
  if (typeof node.remove === "function") {
    node.remove();
  } else {
    node.parentNode?.removeChild(node);
  }
}

/** 自定义内容模态框壳层句柄（复用全局 activeModalCount、ESC/IME 守卫与焦点回退）。 */
export interface ModalShellHandle {
  readonly backdrop: HTMLDivElement;
  readonly box: HTMLDivElement;
  readonly body: HTMLDivElement;
  readonly footer: HTMLDivElement;
  readonly close: () => void;
}

/** 挂载统一结构化模态框外壳，供复合模态组件（如远端目录浏览器与不可绕过登录门禁）复用。 */
export function mountModalShell(opts: {
  title: string;
  badge?: string;
  boxClass?: string;
  container?: HTMLElement;
  /** 默认 true；设为 false 时禁止 Esc / 遮罩点击 / 右上角关闭按钮绕过（用于强制鉴权门禁）。 */
  dismissible?: boolean;
  /** 可选 Esc 拦截回调：返回 true 表示事件已由弹窗内部子态消费，不再关闭外层弹窗。 */
  onEscape?: () => boolean;
  onCancel: () => void;
}): ModalShellHandle {
  const host = resolveModalHost(opts.container);
  const dismissible = opts.dismissible !== false;
  const previouslyFocused = document.activeElement as HTMLElement | null;
  const titleId = `nerv-modal-title-${++modalIdSeq}`;

  const closeBtn = dismissible
    ? el("button", { type: "button", class: "btn btn-ghost btn-sm", title: "关闭 (Esc)" }, "✕")
    : null;
  const titleEl = el("span", { id: titleId, class: "modal-title" }, opts.title);
  const header = el(
    "div",
    { class: "panel-head modal-header" },
    el(
      "div",
      { class: "inline-bar" },
      opts.badge ? el("span", { class: "caps" }, opts.badge) : null,
      titleEl,
    ),
    closeBtn,
  );
  const body = el("div", { class: "panel-body modal-body form-stack" });
  const footer = el("div", { class: "modal-footer inline-bar" });
  const box = el("div", { class: opts.boxClass ? `modal-box ${opts.boxClass}` : "modal-box" }, header, body, footer);
  const backdrop = el(
    "div",
    {
      class: "modal-backdrop modal-dialog-backdrop",
      role: "dialog",
      "aria-modal": "true",
      "aria-labelledby": titleId,
      "data-nerv-modal": "true",
    },
    box,
  );

  let closed = false;
  const onKeydown = (ev: KeyboardEvent) => {
    if (ev.isComposing) return;
    if (ev.key === "Escape") {
      ev.preventDefault();
      ev.stopPropagation();
      if (opts.onEscape?.() === true) return;
      if (dismissible) opts.onCancel();
    }
  };

  const close = () => {
    if (closed) return;
    closed = true;
    activeModalCount = Math.max(0, activeModalCount - 1);
    if (typeof window !== "undefined") {
      window.removeEventListener("keydown", onKeydown, true);
    }
    removeNode(backdrop);
    if (previouslyFocused && typeof previouslyFocused.focus === "function") {
      previouslyFocused.focus();
    }
  };

  if (closeBtn) {
    closeBtn.addEventListener("click", () => opts.onCancel());
  }
  backdrop.addEventListener("mousedown", (ev) => {
    if (dismissible && ev.target === backdrop) opts.onCancel();
  });
  if (typeof window !== "undefined") {
    window.addEventListener("keydown", onKeydown, true);
  }

  activeModalCount += 1;
  host.appendChild(backdrop);

  return { backdrop, box, body, footer, close };
}

/** 统一确认模态框（替代 window.confirm）。 */
export function openConfirmModal(opts: ConfirmModalOptions): Promise<boolean> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (val: boolean) => {
      if (settled) return;
      settled = true;
      shell.close();
      resolve(val);
    };

    const shell = mountModalShell({
      title: opts.title,
      badge: opts.badge,
      container: opts.container,
      onCancel: () => finish(false),
    });

    shell.body.appendChild(el("div", { class: "modal-message" }, opts.message));
    if (opts.detail) {
      shell.body.appendChild(el("div", { class: "muted text-12 mono" }, opts.detail));
    }

    const cancelBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost", "data-modal-action": "cancel" },
      opts.cancelLabel ?? "取消",
    );
    const confirmBtn = el(
      "button",
      {
        type: "button",
        class: toneButtonClass(opts.tone ?? "primary"),
        "data-modal-action": "confirm",
      },
      opts.confirmLabel ?? "确认",
    );

    cancelBtn.addEventListener("click", () => finish(false));
    confirmBtn.addEventListener("click", () => finish(true));
    shell.footer.append(cancelBtn, confirmBtn);

    if (typeof confirmBtn.focus === "function") confirmBtn.focus();
  });
}

/** 统一结构化表单模态框（替代 window.prompt 与多步问答）。 */
export function openFormModal(opts: FormModalOptions): Promise<Record<string, string> | null> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (val: Record<string, string> | null) => {
      if (settled) return;
      settled = true;
      shell.close();
      resolve(val);
    };

    const shell = mountModalShell({
      title: opts.title,
      badge: opts.badge,
      container: opts.container,
      onCancel: () => finish(null),
    });

    if (opts.description) {
      shell.body.appendChild(el("div", { class: "muted text-12" }, opts.description));
    }

    const errorSlot = el("div", { class: "modal-error hidden", role: "alert" });
    const form = el("form", { class: "form-stack" });
    const controls = new Map<string, HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement>();
    let firstControl: HTMLElement | undefined;

    for (const field of opts.fields) {
      const fid = `nerv-modal-field-${modalIdSeq}-${field.name}`;
      let ctrl: HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement;

      if (field.type === "select") {
        const sel = el(
          "select",
          {
            id: fid,
            name: field.name,
            class: field.mono ? "select mono" : "select",
            "data-modal-field": field.name,
          },
          ...(field.options ?? []).map((opt) =>
            el(
              "option",
              {
                value: opt.value,
                selected: field.value !== undefined ? opt.value === field.value : undefined,
                disabled: opt.disabled ? true : undefined,
              },
              opt.label,
            ),
          ),
        ) as HTMLSelectElement;
        if (field.value !== undefined) sel.value = field.value;
        ctrl = sel;
      } else if (field.type === "textarea") {
        const ta = el("textarea", {
          id: fid,
          name: field.name,
          class: field.mono ? "textarea mono" : "textarea",
          placeholder: field.placeholder,
          "data-modal-field": field.name,
        }) as HTMLTextAreaElement;
        ta.value = field.value ?? "";
        ctrl = ta;
      } else {
        const inp = el("input", {
          id: fid,
          name: field.name,
          type: field.type ?? "text",
          class: field.mono ? "input mono" : "input",
          placeholder: field.placeholder,
          value: field.value ?? "",
          "data-modal-field": field.name,
        }) as HTMLInputElement;
        inp.value = field.value ?? "";
        // IME 组字期间回车不得误触发提交
        inp.addEventListener("keydown", (ev) => {
          if (ev.key === "Enter" && ev.isComposing) {
            ev.preventDefault();
          }
        });
        ctrl = inp;
      }

      controls.set(field.name, ctrl);
      if (!firstControl) firstControl = ctrl;

      form.appendChild(
        el(
          "div",
          { class: "field" },
          el("label", { for: fid }, field.required ? `${field.label} *` : field.label),
          ctrl,
          field.hint ? el("span", { class: "muted text-11" }, field.hint) : null,
        ),
      );
    }

    const showError = (msg: string) => {
      clearChildren(errorSlot);
      errorSlot.appendChild(document.createTextNode(msg));
      errorSlot.classList.remove("hidden");
    };

    const submitValues = () => {
      const values: Record<string, string> = {};
      for (const field of opts.fields) {
        const ctrl = controls.get(field.name);
        const val = ctrl ? ctrl.value : "";
        values[field.name] = val;
        if (field.required && val.trim() === "") {
          showError(`请填写必填项：${field.label}`);
          if (ctrl && typeof ctrl.focus === "function") ctrl.focus();
          return;
        }
      }
      if (opts.validate) {
        const err = opts.validate(values);
        if (err) {
          showError(err);
          return;
        }
      }
      finish(values);
    };

    form.addEventListener("submit", (ev) => {
      ev.preventDefault();
      submitValues();
    });

    shell.body.append(errorSlot, form);

    const cancelBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost", "data-modal-action": "cancel" },
      opts.cancelLabel ?? "取消",
    );
    const confirmBtn = el(
      "button",
      {
        type: "button",
        class: toneButtonClass(opts.tone ?? "primary"),
        "data-modal-action": "confirm",
      },
      opts.confirmLabel ?? "确认",
    );
    cancelBtn.addEventListener("click", () => finish(null));
    confirmBtn.addEventListener("click", submitValues);
    shell.footer.append(cancelBtn, confirmBtn);

    if (firstControl && typeof firstControl.focus === "function") firstControl.focus();
  });
}

/** 危险操作二次键入确认模态框（替代需要输入 ID / 尾码的 window.prompt）。 */
export function openDangerTypeConfirmModal(opts: DangerTypeConfirmOptions): Promise<boolean> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (val: boolean) => {
      if (settled) return;
      settled = true;
      shell.close();
      resolve(val);
    };

    const shell = mountModalShell({
      title: opts.title,
      badge: opts.badge ?? "DANGER",
      container: opts.container,
      onCancel: () => finish(false),
    });

    const expected = opts.expectedText;
    const inputId = `nerv-danger-input-${modalIdSeq}`;
    const input = el("input", {
      id: inputId,
      type: "text",
      class: "input mono",
      placeholder: opts.placeholder ?? `输入 ${expected}`,
      "data-modal-field": "confirmText",
    }) as HTMLInputElement;

    const cancelBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost", "data-modal-action": "cancel" },
      opts.cancelLabel ?? "取消",
    );
    const confirmBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-danger",
        disabled: true,
        "data-modal-action": "confirm",
      },
      opts.confirmLabel ?? "确认执行",
    ) as HTMLButtonElement;

    const syncMatch = () => {
      const matched = input.value.trim() === expected;
      confirmBtn.disabled = !matched;
      if (matched) confirmBtn.removeAttribute("disabled");
      else confirmBtn.setAttribute("disabled", "");
    };

    input.addEventListener("input", syncMatch);
    input.addEventListener("keydown", (ev) => {
      if (ev.isComposing) return;
      if (ev.key === "Enter" && input.value.trim() === expected) {
        ev.preventDefault();
        finish(true);
      }
    });

    cancelBtn.addEventListener("click", () => finish(false));
    confirmBtn.addEventListener("click", () => {
      if (input.value.trim() !== expected) return;
      finish(true);
    });

    shell.body.append(
      el(
        "div",
        { class: "modal-danger-box" },
        el("div", undefined, opts.message),
        el(
          "div",
          { class: "mt-6 text-12 muted" },
          "需精确输入：",
          el("code", { class: "modal-expected-code" }, expected),
        ),
      ),
      el(
        "div",
        { class: "field" },
        el("label", { for: inputId }, opts.inputLabel ?? `请输入 ${expected} 确认`),
        input,
      ),
    );
    shell.footer.append(cancelBtn, confirmBtn);

    if (typeof input.focus === "function") input.focus();
  });
}
