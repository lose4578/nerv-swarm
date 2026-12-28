// Web Console 浏览器端到端公共交互辅助（真实点击/输入，绝不 Mock API 或 DOM）。

import fs from "node:fs";
import path from "node:path";
import { expect } from "@playwright/test";

/** 若环境变量 NERV_E2E_SCREENSHOT_DIR 已设置，则在固定视口与主题下保存关键验证截图。 */
export async function saveCoreScreenshot(page, fileName) {
  const dir = process.env.NERV_E2E_SCREENSHOT_DIR;
  if (!dir) return null;
  fs.mkdirSync(dir, { recursive: true });
  const abs = path.join(dir, fileName);
  await page.screenshot({ path: abs, fullPage: false });
  return abs;
}

/** 经真实导航栏主题切换按钮切至亮色（骨白纸面）统一主题。 */
export async function ensureLightTheme(page) {
  const cur = await page.evaluate(() => document.documentElement.getAttribute("data-theme"));
  if (cur !== "light") {
    await page.locator('button[title="切换暖石墨 / 骨白主题"]').click();
  }
  await expect
    .poll(() => page.evaluate(() => document.documentElement.getAttribute("data-theme")))
    .toBe("light");
}

/**
 * 在未登录浏览器会话中打开首页并完成真实 UI 令牌登录（同时放行登录前合法的 401 探活响应），
 * 登录成功后重置守卫放行列表并等待控制面数据就绪。
 */
export async function loginViaConsoleUI(page, guard, baseUrl, bootstrapToken) {
  // 登录前仅放行 /auth/me 的 401（注意：若前端在登录前盲发其他业务 RPC 并收到 401/403，将被守卫暴露为真实问题）
  guard.allowHttp((r) => r.url.endsWith("/auth/me") && r.status === 401);
  guard.allowConsole((text) => text.includes("401 (Unauthorized)"));

  await page.goto(`${baseUrl}/`, { waitUntil: "domcontentloaded" });

  const modal = page.locator('[data-nerv-modal="true"]');
  await expect(modal).toBeVisible();

  const tokenInput = modal.locator('[data-modal-field="token"]');
  await expect(tokenInput).toBeVisible();
  await tokenInput.fill(bootstrapToken);
  await modal.locator('[data-modal-action="confirm"]').click();

  await expect(modal).toBeHidden();
  await expect(page.locator(".statusbar")).toContainText("已连接");

  // 清除登录前放行规则并校验登录后零错误
  guard.clearAllowed();
}
