// 场景 1（鉴权与会话安全）+ 场景 2（单域 /tcb/confirm 与隔离门禁）真实浏览器端到端测试。

import { expect, test } from "@playwright/test";
import { attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { startRealCluster } from "../helpers/cluster.mjs";

test.describe("场景 1 & 2：鉴权会话安全与单域 /tcb/confirm 隔离门禁", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("场景 1：未登录门禁不可绕过、错误令牌拒收与清晰中文提示、有效令牌登录持久化、登出后重新受限", async ({
    browser,
  }) => {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      // 刻意放行鉴权测试阶段合法的 401（/auth/me 探活与错误令牌 POST /auth/login）
      guard.allowHttp((r) => r.url.endsWith("/auth/me") && (r.status === 401 || r.status === 403));
      guard.allowHttp((r) => r.url.endsWith("/auth/login") && r.status === 401);
      guard.allowConsole((t) => t.includes("401 (Unauthorized)") || t.includes("403 (Forbidden)"));

      // 1. 未登录访问 / 必须弹出登录门禁，且无法通过 Escape / 点击遮罩 / 取消按钮绕过
      await page.goto(`${cluster.baseUrl}/`, { waitUntil: "domcontentloaded" });
      const modal = page.locator('[data-nerv-modal="true"]');
      await expect(modal).toBeVisible();
      await expect(modal).toContainText("访问令牌");

      // 尝试按 Escape 与点击遮罩绕过：门禁必须保持不可绕过！
      await page.keyboard.press("Escape");
      await expect(modal, "按 Escape 不得绕过登录门禁").toBeVisible();
      await modal.click({ position: { x: 8, y: 8 } });
      await expect(modal, "点击遮罩外侧不得绕过登录门禁").toBeVisible();

      // 2. 输入错误令牌被拒：必须展示清晰中文错误（非原始 JSON），且不崩溃、门禁仍锁住可继续重试
      const tokenInput = modal.locator('[data-modal-field="token"]');
      await tokenInput.fill("nbt_wrong_invalid_token_12345");
      await modal.locator('[data-modal-action="confirm"]').click();

      // 断言出现清晰中文错误且门禁依然存在（可原地重试）
      const errorText = page.locator('[data-nerv-modal="true"] .modal-error, .toast-host');
      await expect(errorText.first()).toContainText(/认证凭据无效|认证登录失败/);
      await expect(modal, "错误令牌被拒后登录门禁必须继续保持阻断，不可消失绕过").toBeVisible();
      // 不应把原始 JSON 字段名暴露给用户
      const modalErrVisible = await modal.locator(".modal-error").isVisible().catch(() => false);
      if (modalErrVisible) {
        const errStr = await modal.locator(".modal-error").innerText();
        expect(errStr).not.toContain("ERROR_CODE_AUTH_DENIED");
      }

      // 3. 输入有效 Bootstrap 令牌登录成功，拿到 HttpOnly Cookie，且整页 reload 保持已登录
      await tokenInput.fill(cluster.bootstrapToken);
      await modal.locator('[data-modal-action="confirm"]').click();
      await expect(modal).toBeHidden();

      await expect(page.locator(".statusbar")).toContainText("已连接");
      await expect(page.locator("body")).toContainText(cluster.workerNodeId);

      // 验证浏览器持有 HttpOnly + SameSite=Strict 的 nerv_session Cookie
      const cookies = await context.cookies(cluster.baseUrl);
      const sessCookie = cookies.find((c) => c.name === "nerv_session");
      expect(sessCookie, "登录后必须写入 nerv_session Cookie").toBeTruthy();
      expect(sessCookie.httpOnly).toBe(true);
      expect(sessCookie.sameSite).toBe("Strict");

      // 清除 401 放行规则，整页刷新后应保持已登录且零 401/5xx/报错
      guard.clearAllowed();
      guard.resetLogs();
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.locator(".statusbar")).toContainText("已连接");
      await expect(page.locator('[data-nerv-modal="true"]')).toHaveCount(0);
      await expect(page.locator("body")).toContainText(cluster.workerNodeId);
      await guard.assertClean("场景 1 已登录刷新态");

      // 4. 登出后重新受限（优先点击 UI 登出按钮，验证会话撤销并重新弹出登录门禁）
      guard.allowHttp((r) => r.url.endsWith("/auth/me") && (r.status === 401 || r.status === 403));
      guard.allowConsole((t) => t.includes("401 (Unauthorized)") || t.includes("403 (Forbidden)"));

      const logoutBtn = page.locator('[data-auth-action="logout"]');
      await expect(logoutBtn, "已登录控制台状态栏应提供显式登出按钮").toBeVisible();
      await logoutBtn.click();

      // 登出后门禁重新弹出且 /auth/me 返回 401
      await expect(page.locator('[data-nerv-modal="true"]')).toBeVisible();
      const meAfterLogout = await page.evaluate(async () => {
        const res = await fetch("/auth/me", { credentials: "same-origin" });
        return res.status;
      });
      expect(meAfterLogout).toBe(401);

      // 刷新页面后依旧受限（无法绕过）
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.locator('[data-nerv-modal="true"]')).toBeVisible();

      // 5. 校验单域反代 X-Forwarded-Proto: https 透传触发 Secure Cookie
      const httpsLoginRes = await fetch(`${cluster.baseUrl}/auth/login`, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-forwarded-proto": "https",
        },
        body: JSON.stringify({ token: cluster.bootstrapToken }),
      });
      expect(httpsLoginRes.status).toBe(200);
      const httpsSetCookie = httpsLoginRes.headers.get("set-cookie") || "";
      expect(httpsSetCookie).toContain("HttpOnly");
      expect(httpsSetCookie).toContain("Secure");
      expect(httpsSetCookie).toContain("SameSite=Strict");

      await guard.assertClean("场景 1 鉴权完整流程");
    } finally {
      await context.close();
    }
  });

  test("场景 2：单域 /tcb/confirm 物理隔离头、无重定向死循环、TCB 独立令牌登录、返回控制台与 Passkey 登记页", async ({
    browser,
  }) => {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      // 1. 校验 /tcb 307 重定向至 /tcb/confirm，且 /tcb/confirm 返回 200 + X-Nerv-Tcb-Isolated: true（无死循环）
      const tcbRootRes = await fetch(`${cluster.baseUrl}/tcb`, { redirect: "manual" });
      expect(tcbRootRes.status).toBe(307);
      expect(tcbRootRes.headers.get("location")).toBe("/tcb/confirm");

      guard.allowHttp((r) => r.url.endsWith("/auth/me") && r.status === 401);
      guard.allowHttp((r) => r.url.endsWith("/auth/login") && r.status === 401);
      guard.allowConsole((t) => t.includes("401 (Unauthorized)"));

      const docResponse = await page.goto(`${cluster.baseUrl}/tcb/confirm`, {
        waitUntil: "domcontentloaded",
      });
      expect(docResponse).toBeTruthy();
      expect(docResponse.status()).toBe(200);
      expect(docResponse.headers()["x-nerv-tcb-isolated"]).toBe("true");
      expect(page.url()).toBe(`${cluster.baseUrl}/tcb/confirm`);
      await expect(page.locator("h1")).toContainText("Nerv TCB 可信主权确认");

      // 2. 未登录态访问 /tcb/confirm 应渲染 TCB 独立纯 DOM 令牌登录门禁，支持错误提示与正确令牌独立登录
      const authForm = page.locator('[data-tcb-auth-form="true"]');
      const tcbTokenInput = page.locator('[data-tcb-auth-token="true"]');
      await expect(authForm).toBeVisible();
      await expect(tcbTokenInput).toHaveAttribute("type", "password");

      // 错误令牌
      await tcbTokenInput.fill("nbt_tcb_wrong_token");
      await page.locator('[data-tcb-action="tcb-login"]').click();
      await expect(page.locator('[data-tcb-auth-status="true"]')).toContainText("认证凭据无效");

      // 有效令牌登录
      await tcbTokenInput.fill(cluster.bootstrapToken);
      await page.locator('[data-tcb-action="tcb-login"]').click();
      await expect(authForm).toHaveCount(0);
      await expect(page.locator("#tcb-lookup-input")).toBeVisible();

      // 3. 登录态下清除 401 放行，校验访问 /tcb/confirm?mode=register_passkey 正常加载（无 401/500）
      guard.clearAllowed();
      guard.resetLogs();

      const passkeyRes = await page.goto(`${cluster.baseUrl}/tcb/confirm?mode=register_passkey`, {
        waitUntil: "domcontentloaded",
      });
      expect(passkeyRes.status()).toBe(200);
      expect(passkeyRes.headers()["x-nerv-tcb-isolated"]).toBe("true");
      await expect(page.locator("h1")).toContainText("Passkey 注册");
      await expect(page.locator('[data-tcb-passkey-section="true"]')).toBeVisible();
      await expect(page.locator('[data-tcb-passkey-label="true"]')).toBeVisible();
      await guard.assertClean("场景 2 Passkey 注册页");

      // 4. 从 /tcb/confirm 点击「返回 L1 看板」正确回到主控制台 /
      await page.goto(`${cluster.baseUrl}/tcb/confirm`, { waitUntil: "domcontentloaded" });
      await expect(page.locator("#tcb-lookup-input")).toBeVisible();
      await page.locator('a.nav-link[href="/"]').click();
      await page.waitForURL((u) => u.pathname === "/" || u.pathname === "/overview");
      await expect(page.locator(".view-title")).toContainText("总览指挥台");
      await expect(page.locator(".statusbar")).toContainText("已连接");

      await guard.assertClean("场景 2 单域 TCB 隔离闭环");
    } finally {
      await context.close();
    }
  });
});
