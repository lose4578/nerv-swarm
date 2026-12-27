// 开箱内置认证探测与简洁令牌登录弹窗（对接 /auth/me 与 /auth/login）。
// 原则：仅在非本地信任且服务端明确返回未认证时触发，零干扰本地免登体验与既有测试。

import { openFormModal } from "../components/modal";
import type { AppContext } from "../context";

export interface AuthProbeOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly onAuthStateChange?: (needsLogin: boolean) => void;
}

interface AuthMePayload {
  readonly authenticated?: boolean;
  readonly localTrustOnly?: boolean;
  readonly local_trust_only?: boolean;
}

let loginPromptActive = false;

/** 打开引导 / 个人访问令牌登录弹窗（调用 POST /auth/login 写入 HttpOnly 会话 Cookie）。 */
export async function openTokenLoginModal(
  ctx: AppContext,
  opts: AuthProbeOptions = {},
): Promise<boolean> {
  if (loginPromptActive) return false;
  loginPromptActive = true;
  try {
    const fetchImpl = opts.fetch ?? globalThis.fetch;
    const vals = await openFormModal({
      title: "身份认证 · 填写访问令牌",
      badge: "AUTH",
      description: "当前网关已开启认证保护，请输入启动引导令牌 (nbt_…) 或个人访问令牌以建立会话。",
      confirmLabel: "登录并刷新",
      tone: "primary",
      fields: [
        {
          name: "token",
          label: "访问令牌 (Bootstrap / Personal Token)",
          type: "password",
          placeholder: "nbt_... 或个人访问令牌",
          required: true,
          mono: true,
        },
      ],
    });
    if (!vals) {
      opts.onAuthStateChange?.(true);
      return false;
    }

    const res = await fetchImpl(`${ctx.origin.replace(/\/+$/, "")}/auth/login`, {
      method: "POST",
      credentials: "same-origin",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token: vals.token.trim() }),
    });
    if (!res.ok) {
      const detail = await res.text().catch(() => `HTTP ${res.status}`);
      ctx.pushToast({
        title: "认证登录失败",
        detail: detail || `HTTP ${res.status}`,
        tone: "danger",
      });
      opts.onAuthStateChange?.(true);
      return false;
    }

    opts.onAuthStateChange?.(false);
    ctx.pushToast({ title: "认证成功，已建立控制台会话", tone: "ok" });
    await ctx.refreshAll();
    return true;
  } finally {
    loginPromptActive = false;
  }
}

/**
 * 探测 GET /auth/me：
 * - 若返回 404、网络不可达、已认证或 localTrustOnly=true，静默放行，不打扰本地免登体验；
 * - 仅当非本地信任且明确返回未认证（HTTP 401 或 authenticated===false）时弹出登录窗口。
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
      opts.onAuthStateChange?.(false);
      return true;
    }

    let payload: AuthMePayload | null = null;
    try {
      payload = (await res.json()) as AuthMePayload;
    } catch {
      payload = null;
    }

    const isLocalTrust = Boolean(payload?.localTrustOnly ?? payload?.local_trust_only);
    if (isLocalTrust) {
      opts.onAuthStateChange?.(false);
      return true;
    }

    if (res.status === 401 || (res.ok && payload?.authenticated === false)) {
      opts.onAuthStateChange?.(true);
      return openTokenLoginModal(ctx, opts);
    }

    opts.onAuthStateChange?.(false);
    return true;
  } catch {
    // 端点离线或测试环境无 /auth/me 时静默忽略
    return true;
  }
}
