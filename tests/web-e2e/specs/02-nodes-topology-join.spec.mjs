// 场景 3（节点、拓扑边、能力矩阵与添加节点向导）真实浏览器端到端测试。

import { expect, test } from "@playwright/test";
import { attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { startRealCluster } from "../helpers/cluster.mjs";
import { loginViaConsoleUI, saveCoreScreenshot } from "../helpers/ui-helpers.mjs";

test.describe("场景 3：节点拓扑 SVG、真实能力矩阵与添加节点向导", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("场景 3：验证拓扑 Hub+Worker 边、非空驱动能力矩阵、签发 Join Token 与结构化弹窗撤销", async ({
    browser,
  }) => {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);

      // 1. 进入「节点」页，验证已入网 Worker Node 处于 ACTIVE 在线态
      await page.locator('[data-rail-section="nodes"]').click();
      await expect(page.locator(".view-title")).toContainText("多节点集群与能力矩阵");
      await expect(page.locator("table.data-table")).toContainText(cluster.workerNodeId);
      await expect(page.locator("table.data-table")).toContainText("ACTIVE");
      await expect(page.locator("table.data-table")).toContainText("在线");

      // 2. 切换「集群拓扑」：验证 SVG 渲染出 Hub、已入网 Worker Node 与真实连线边
      await page.getByRole("button", { name: "集群拓扑" }).click();
      const svg = page.locator('[data-topo-svg="true"]');
      await expect(svg).toBeVisible();
      await expect(svg.locator(`[data-topo-hub="${cluster.hubNodeId}"]`)).toBeVisible();
      await expect(svg.locator(`[data-topo-node="${cluster.workerNodeId}"]`)).toBeVisible();
      await expect(
        svg.locator(`[data-topo-edge="${cluster.hubNodeId}->${cluster.workerNodeId}"]`),
      ).toBeVisible();
      await expect(page.locator('[data-topo-legend="true"]')).toBeVisible();
      await saveCoreScreenshot(page, "01-nodes-topology.png");

      // 3. 切换「能力矩阵」：验证矩阵非空且展示真实探测驱动结果（codex / claude / sdk）
      await page.getByRole("button", { name: "能力矩阵" }).click();
      const matrixRows = page.locator('[data-matrix-row^="worker-e2e-1:"]');
      await expect(matrixRows.first()).toBeVisible();
      const rowCount = await matrixRows.count();
      expect(rowCount).toBeGreaterThanOrEqual(3);
      const matrixText = await page.locator(".matrix-wrap").innerText();
      expect(matrixText).toContain("codex");
      expect(matrixText).toContain("claude");
      expect(matrixText).toContain("nerv-sdk-worker");
      expect(matrixText).toContain("✓");

      // 4. 点击「+ 添加节点」向导：生成真实 Join Token + nervctl node join 命令，再撤销
      await page.locator('[data-nodes-action="open-join-wizard"]').click();
      await expect(page.locator(".drawer")).toBeVisible();
      await expect(page.locator(".drawer-title")).toContainText("添加节点向导");

      await page.locator('[data-wizard-field="suggestedNodeId"]').fill("e2e-temp-node");
      await page.locator('[data-wizard-action="create-token"]').click();

      const issuedCard = page.locator("[data-wizard-issued]");
      await expect(issuedCard).toBeVisible();
      const tokenId = await issuedCard.getAttribute("data-wizard-issued");
      expect(tokenId).toBeTruthy();

      const cmdBox = page.locator('[data-wizard-command="true"]');
      await expect(cmdBox).toBeVisible();
      const joinCmd = await cmdBox.innerText();
      expect(joinCmd).toContain("nervctl node join");
      expect(joinCmd).toContain("--hub");
      expect(joinCmd).toContain("--token njt_");
      await expect(page.locator('[data-wizard-countdown="true"]')).toContainText("剩余有效期");

      // 验证「活跃入网令牌」列表展示新签发令牌，点击「吊销」走结构化确认弹窗（零 window.confirm）
      const revokeBtn = page.locator(`[data-revoke-token="${tokenId}"]`);
      await expect(revokeBtn).toBeVisible();
      await revokeBtn.click();

      const confirmModal = page.locator('[data-nerv-modal="true"]');
      await expect(confirmModal).toBeVisible();
      await expect(confirmModal).toContainText("吊销入网令牌");
      await confirmModal.locator('[data-modal-action="confirm"]').click();
      await expect(confirmModal).toBeHidden();

      // 吊销后令牌应从活跃列表消失
      await expect(page.locator(`[data-revoke-token="${tokenId}"]`)).toHaveCount(0);

      await guard.assertClean("场景 3 节点拓扑与入网向导");
    } finally {
      await context.close();
    }
  });
});
