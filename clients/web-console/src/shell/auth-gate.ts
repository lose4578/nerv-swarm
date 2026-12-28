// 开箱内置认证探测与不可绕过令牌登录门禁（对接 /auth/me、/auth/login 与 /auth/logout）。
// 原则：仅在非本地信任且服务端明确返回未认证时触发；认证完成前绝不关闭门禁，错误令牌在门禁内清晰中文提示并支持重试。

import { mountModalShell } from "../components/modal";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export interface AuthProbeOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly required?: boolean;
  readonly onAuthStateChange?: (needsLogin: boolean, hasSession?: boolean) => void;
}

interface AuthMePayload {
  readonly authenticated?: boolean;
  readonly localTrustOnly?: boolean;
  readonly local_trust_only?: boolean;
  readonly token_id?: string;
  readonly token_kind?: string;
}

let loginPromptActive = false;

/** 解析认证接口失败响应中的清晰中文错误文案，绝不向用户暴露原始 JSON 串。 */
async function extractAuthErrorMessage(res: Response): Promise<string> {
  const raw = await res.text().catch(() => "");
  if (raw) {
    try {
      const parsed = JSON.parse(raw) as { message?: string };
      if (parsed?.message && parsed.message.trim()) {
        return parsed.message.trim().replace(/^ERROR_CODE_[A-Z0-9_]+:\s*/, "");
      }
    } catch {
      if (!raw.trim().startsWith("{")) return raw.trim();
    }
  }
  return `认证失败（HTTP ${res.status}）`;
}

/**
 * 打开引导 / 个人访问令牌登录门禁（调用 POST /auth/login 写入 HttpOnly 会话 Cookie）。
 * 当 required !== false 时不可经 Esc / 遮罩点击 / 取消绕过，且仅在登录成功后才关闭门禁并刷新数据。
 */
export async function openTokenLoginModal(
  ctx: AppContext,
  opts: AuthProbeOptions = {},
): Promise<boolean> {
  if (loginPromptActive) return false;
  loginPromptActive = true;

  const required = opts.required !== false;
  const fetchImpl = opts.fetch ?? globalThis.fetch;

  return new Promise<boolean>((resolve) => {
    let settled = false;
    let submitting = false;

    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      loginPromptActive = false;
      shell.close();
      resolve(ok);
    };

    const shell = mountModalShell({
      title: "身份认证 · 填写访问令牌",
      badge: "AUTH",
      dismissible: !required,
      onCancel: () => {
        if (required) return;
        opts.onAuthStateChange?.(true, false);
        finish(false);
      },
    });

    const descEl = el(
      "div",
      { class: "muted text-12" },
      "当前网关已开启认证保护，请输入启动引导令牌 (nbt_…) 或个人访问令牌以建立会话。",
    );
    const errorSlot = el("div", { class: "modal-error hidden", role: "alert" });
    const tokenInput = el("input", {
      id: "nerv-auth-token-input",
      name: "token",
      type: "password",
      autocomplete: "off",
      class: "input mono",
      placeholder: "nbt_... 或个人访问令牌",
      "data-modal-field": "token",
    }) as HTMLInputElement;

    tokenInput.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter" && ev.isComposing) {
        ev.preventDefault();
      }
    });

    const form = el(
      "form",
      { class: "form-stack" },
      el(
        "div",
        { class: "field" },
        el("label", { for: "nerv-auth-token-input" }, "访问令牌 (Bootstrap / Personal Token) *"),
        tokenInput,
      ),
    );

    const confirmBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-primary",
        "data-modal-action": "confirm",
      },
      "登录并刷新",
    ) as HTMLButtonElement;

    const showError = (msg: string) => {
      clearChildren(errorSlot);
      errorSlot.appendChild(document.createTextNode(msg));
      errorSlot.classList.remove("hidden");
    };

    const clearError = () => {
      clearChildren(errorSlot);
      errorSlot.classList.add("hidden");
    };

    const submitLogin = async () => {
      if (submitting || settled) return;
      const token = tokenInput.value.trim();
      if (!token) {
        showError("请填写必填项：访问令牌 (Bootstrap / Personal Token)");
        if (typeof tokenInput.focus === "function") tokenInput.focus();
        return;
      }

      submitting = true;
      clearError();
      confirmBtn.disabled = true;
      confirmBtn.textContent = "验证登录中…";

      try {
        const res = await fetchImpl(`${ctx.origin.replace(/\/+$/, "")}/auth/login`, {
          method: "POST",
          credentials: "same-origin",
          headers: { "content-type": "application/json", accept: "application/json" },
          body: JSON.stringify({ token }),
        });
        if (!res.ok) {
          const msg = await extractAuthErrorMessage(res);
          showError(`认证登录失败：${msg}`);
          ctx.pushToast({
            title: "认证登录失败",
            detail: msg,
            tone: "danger",
          });
          opts.onAuthStateChange?.(true, false);
          confirmBtn.disabled = false;
          confirmBtn.textContent = "登录并刷新";
          if (typeof tokenInput.focus === "function") tokenInput.focus();
          return;
        }

        tokenInput.value = "";
        opts.onAuthStateChange?.(false, true);
        ctx.pushToast({ title: "认证成功，已建立控制台会话", tone: "ok" });
        finish(true);
        await ctx.refreshAll();
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        showError(`认证登录失败：${msg}`);
        opts.onAuthStateChange?.(true, false);
        confirmBtn.disabled = false;
        confirmBtn.textContent = "登录并刷新";
      } finally {
        submitting = false;
      }
    };

    form.addEventListener("submit", (ev) => {
      ev.preventDefault();
      void submitLogin();
    });
    confirmBtn.addEventListener("click", () => {
      void submitLogin();
    });

    shell.body.append(descEl, errorSlot, form);
    if (!required) {
      const cancelBtn = el(
        "button",
        { type: "button", class: "btn btn-ghost", "data-modal-action": "cancel" },
        "取消",
      );
      cancelBtn.addEventListener("click", () => {
        opts.onAuthStateChange?.(true, false);
        finish(false);
      });
      shell.footer.append(cancelBtn);
    }
    shell.footer.append(confirmBtn);

    if (typeof tokenInput.focus === "function") tokenInput.focus();
  });
}

/** 主动吊销当前 HttpOnly 会话 Cookie 并立即重新锁定登录门禁。 */
export async function logoutSession(
  ctx: AppContext,
  opts: AuthProbeOptions & { readonly onLoggedOut?: () => void } = {},
): Promise<boolean> {
  const fetchImpl = opts.fetch ?? globalThis.fetch;
  try {
    await fetchImpl(`${ctx.origin.replace(/\/+$/, "")}/auth/logout`, {
      method: "POST",
      credentials: "same-origin",
      headers: { accept: "application/json" },
    });
  } catch {
    // 网络抖动时仍继续清本地态并重弹登录门禁
  }
  opts.onLoggedOut?.();
  opts.onAuthStateChange?.(true, false);
  ctx.pushToast({ title: "已退出登录，会话已撤销", tone: "neutral" });
  return openTokenLoginModal(ctx, { ...opts, required: true });
}

/**
 * 探测 GET /auth/me：
 * - 若返回 404、网络不可达、已认证或 localTrustOnly=true，静默放行，不打扰本地免登体验；
 * - 仅当非本地信任且明确返回未认证（HTTP 401/403 或 authenticated===false）时弹出不可绕过登录门禁。
 */
export async function checkAuthAndPromptIfNeeded(
  ctx: AppContext,
  opts: AuthProbeOptions = {},
): Promise<boolean> {
  const fetchImpl = opts.fetch ?? (typeof globalThis.fetch === "function" ? globalThis.fetch : undefined);
  if (!fetchImpl || !ctx.origin) return true;

  try {
    const res = await fetchImpl(`${ctx.origin.replace(/\/+$/, "")}/auth/me`, {
      method: "GET",
      credentials: "same-origin",
      headers: { accept: "application/json" },
    });

    if (res.status === 404) {
      opts.onAuthStateChange?.(false, false);
      return true;
    }

    let payload: AuthMePayload | null = null;
    try {
      payload = (await res.json()) as AuthMePayload;
    } catch {
      payload = null;
    }

    const hasSession = Boolean(payload?.token_id || payload?.token_kind);
    const isLocalTrust = Boolean(payload?.localTrustOnly ?? payload?.local_trust_only);
    if (res.ok && payload?.authenticated) {
      opts.onAuthStateChange?.(false, hasSession || !isLocalTrust);
      return true;
    }

    if (isLocalTrust) {
      opts.onAuthStateChange?.(false, hasSession);
      return true;
    }

    if (res.status === 401 || res.status === 403 || (res.ok && payload?.authenticated === false)) {
      opts.onAuthStateChange?.(true, false);
      return openTokenLoginModal(ctx, { ...opts, required: opts.required !== false });
    }

    opts.onAuthStateChange?.(false, hasSession);
    return true;
  } catch {
    // 端点离线或测试环境无 /auth/me 时静默忽略
    return true;
  }
}
