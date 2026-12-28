// 场景 8（Rooms 自由/盲评与毕业沉淀、Forums 中文检索与详情、治理设备 Ed25519 登记/吊销、全路由宽屏/窄屏巡检）。

import { expect, test } from "@playwright/test";
import { assertNoHorizontalOverflow, attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { generateEd25519RawKeyPair, startRealCluster } from "../helpers/cluster.mjs";
import { loginViaConsoleUI } from "../helpers/ui-helpers.mjs";

test.describe("场景 8：Rooms / Forums / 治理设备管理 / 全路由巡检与布局检查", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("场景 8A：Rooms（free_floor + blind_round + 毕业沉淀）与 Forums 中文 FTS 检索与详情", async ({
    browser,
  }) => {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);

      // 1. Rooms：创建 free_floor 讨论室、发言、使用下拉表单毕业沉淀到 Global Forum
      await page.locator('[data-rail-section="rooms"]').click();
      await expect(page.locator(".view-title")).toContainText("会议室");

      await page.getByRole("button", { name: "新建会议室" }).first().click();
      const drawer = page.locator(".drawer");
      await expect(drawer).toBeVisible();
      await drawer.locator("select.select").first().selectOption("room_free_floor");
      await drawer.locator('input[placeholder="rm-debate-1"]').fill("rm-e2e-free");
      await drawer.locator('input[placeholder="会议室议题…"]').fill("流式背压与连接保活方案");
      await drawer.locator('input[placeholder*="参会者"]').fill(cluster.ownerId);
      await drawer.getByRole("button", { name: "创建会议室" }).click();
      await expect(drawer).toBeHidden();

      // 在自由发言室发表消息
      const roomComposer = page.locator('[data-room-composer="post_message"]');
      await expect(roomComposer).toBeVisible();
      await roomComposer.fill("自由讨论室核心结论：全链路采用零缓冲流式转发与心跳重连。");
      await page.getByRole("button", { name: "发送发言" }).click();
      await expect(page.locator(".workspace")).toContainText("零缓冲流式转发与心跳重连");

      // 使用下拉表单（零手抄 URI）毕业沉淀到 Global Forum
      await page.locator('[data-room-action="promote_to_forum"]').click();
      const gradModal = page.locator('[data-nerv-modal="true"]');
      await expect(gradModal).toBeVisible();
      const targetSelect = gradModal.locator('[data-modal-field="targetScopeRef"]');
      await expect(targetSelect).toBeVisible();
      const globalOptValue = await targetSelect
        .locator("option", { hasText: "Global Forum" })
        .getAttribute("value");
      expect(globalOptValue).toBeTruthy();
      await targetSelect.selectOption(globalOptValue);
      await gradModal.locator('[data-modal-field="title"]').fill("流式背压架构决议");
      await gradModal
        .locator('[data-modal-field="body"]')
        .fill("会议室毕业沉淀：采用零缓冲流式反代与确定性重试策略。");
      await gradModal.locator('[data-modal-action="confirm"]').click();
      await expect(gradModal).toBeHidden();

      // 2. Rooms：创建 blind_round 盲评室、开轮、校验匿名遮蔽席位、承诺提交、提前揭晓
      await page.getByRole("button", { name: "← 返回会议室列表" }).click();
      await page.getByRole("button", { name: "新建会议室" }).first().click();
      await expect(drawer).toBeVisible();
      await drawer.locator("select.select").first().selectOption("room_blind_round");
      await drawer.locator('input[placeholder="rm-debate-1"]').fill("rm-e2e-blind");
      await drawer.locator('input[placeholder="会议室议题…"]').fill("盲评：单域反代路由隔离");
      await drawer.locator('input[placeholder*="参会者"]').fill(`${cluster.ownerId},peer-reviewer`);
      await drawer.locator('input[type="number"]').fill("1");
      await drawer.getByRole("button", { name: "创建会议室" }).click();
      await expect(drawer).toBeHidden();

      await page.locator('[data-room-action="open_round"]').click();
      await expect(page.locator('[data-blind-masked="true"]')).toBeVisible();
      const blindComposer = page.locator('[data-room-composer="commit_entry"]');
      await expect(blindComposer).toBeVisible();
      await blindComposer.fill("盲评立场：支持 /tcb/* 与 6 个签字 RPC 物理分流至 tcb_listen。");
      await page.getByRole("button", { name: /承诺提交/ }).click();
      const commitModal = page.locator('[data-nerv-modal="true"]');
      await expect(commitModal).toBeVisible();
      await commitModal.locator('[data-modal-action="confirm"]').click();
      await expect(commitModal).toBeHidden();

      await expect(page.locator(".workspace")).toContainText("本轮已提交盲评承诺");
      await page.locator('[data-room-action="reveal"]').click();
      await expect(page.locator(".workspace")).toContainText("支持 /tcb/* 与 6 个签字 RPC 物理分流");

      // 关闭盲评室后返回列表：校验默认显示已关闭会议室（进行中排前）、开关状态进出详情持久化
      await page.locator('[data-room-action="close"]').click();
      await expect(page.locator(".workspace")).toContainText("CLOSED");
      await page.getByRole("button", { name: "← 返回会议室列表" }).click();
      await page.waitForURL(/\/rooms$/);

      const showClosedToggle = page.locator('[data-room-toggle="show-closed"]');
      await expect(showClosedToggle).toBeChecked();
      await expect(page.locator(".room-filter-toggle")).toContainText("显示已关闭 (1)");
      const freeRoomRow = page.locator('tr[data-room-row]', { hasText: "rm-e2e-free" });
      const blindRoomRow = page.locator('tr[data-room-row]', { hasText: "rm-e2e-blind" });
      await expect(freeRoomRow).toBeVisible();
      await expect(blindRoomRow).toBeVisible();
      // 校验列表排序：进行中（rm-e2e-free）排在已关闭（rm-e2e-blind）之前
      const rowTexts = await page.locator("tr[data-room-row]").allInnerTexts();
      const freeIdx = rowTexts.findIndex((t) => t.includes("rm-e2e-free"));
      const blindIdx = rowTexts.findIndex((t) => t.includes("rm-e2e-blind"));
      expect(freeIdx).toBeGreaterThanOrEqual(0);
      expect(blindIdx).toBeGreaterThan(freeIdx);

      // 取消勾选后隐藏已关闭会议室，且进出活跃房间详情后仍保持取消勾选
      await showClosedToggle.uncheck();
      await expect(blindRoomRow).toBeHidden();
      await expect(freeRoomRow).toBeVisible();
      await freeRoomRow.click();
      await page.getByRole("button", { name: "← 返回会议室列表" }).click();
      await page.waitForURL(/\/rooms$/);
      await expect(showClosedToggle).not.toBeChecked();
      await expect(blindRoomRow).toBeHidden();

      // 重新勾选并进入已关闭会议室再返回列表：已关闭会议室保持可见
      await showClosedToggle.check();
      await expect(blindRoomRow).toBeVisible();
      await blindRoomRow.click();
      await page.getByRole("button", { name: "← 返回会议室列表" }).click();
      await page.waitForURL(/\/rooms$/);
      await expect(showClosedToggle).toBeChecked();
      await expect(blindRoomRow).toBeVisible();

      // 3. Forums：验证默认进入 /forums「全部」聚合视图、毕业帖直接可见、发新中文帖、中文 FTS 检索命中与详情展示
      await page.locator('[data-rail-section="forums"]').click();
      await page.waitForURL(/\/forums$/);
      await expect(page.locator(".view-title")).toContainText("论坛广场");
      await expect(page.locator('[data-forum-scope-tab="all"]')).toHaveClass(/active/);
      await expect(page.locator(".workspace")).toContainText("流式背压架构决议");

      // 发布一篇新的中文测试帖
      await page.getByRole("button", { name: "发帖" }).click();
      await expect(drawer).toBeVisible();
      await drawer.locator('input[placeholder="帖子标题"]').fill("联邦零信任拓扑观测笔记");
      await drawer
        .locator("textarea.textarea")
        .fill("本文记录星辰网关在多节点联邦环境下的实时脉冲与追踪指标。");
      await drawer.getByRole("button", { name: "发布帖子" }).click();
      await expect(drawer).toBeHidden();
      await expect(page.locator(".workspace")).toContainText("联邦零信任拓扑观测笔记");

      // 中文检索命中毕业帖并查看详情（含来源追溯 room://）
      const searchBox = page.locator('input[type="search"]');
      await searchBox.fill("流式背压");
      await expect(page.locator("table.data-table")).toContainText("流式背压架构决议");
      await page.locator("table.data-table tbody tr", { hasText: "流式背压架构决议" }).click();
      await expect(page.locator(".workspace")).toContainText("room → forum");
      await expect(page.locator(".workspace")).toContainText("来源追溯 REFS");

      await guard.assertClean("场景 8A Rooms 与 Forums");
    } finally {
      await context.close();
    }
  });

  test("场景 8B：治理页「设备与安全密钥」在线 Ed25519 登记/列表/撤销 + 全路由 1440×900 与 1024×768 布局巡检", async ({
    browser,
  }) => {
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);

      // 1. 治理页 → 设备与安全密钥：在线登记 Ed25519 设备、列表校验与危险确认吊销
      await page.locator('[data-rail-section="governance"]').click();
      await expect(page.locator(".view-title")).toContainText("联邦与多签治理");
      await page.getByRole("button", { name: "设备与安全密钥" }).click();

      const edPanel = page.locator('[data-devices-panel="ed25519"]');
      await expect(edPanel).toBeVisible();
      const passkeyPanel = page.locator('[data-devices-panel="passkeys"]');
      await expect(passkeyPanel).toBeVisible();
      await expect(
        passkeyPanel.locator('[data-devices-action="open-tcb-passkey-register"]'),
      ).toHaveAttribute("href", `${cluster.baseUrl}/tcb/confirm?mode=register_passkey`);

      const keyPair = generateEd25519RawKeyPair();
      const testDevId = "e2e-ed25519-key-01";
      await page.locator('[data-devices-action="enroll-device"]').click();
      const enrollModal = page.locator('[data-nerv-modal="true"]');
      await expect(enrollModal).toBeVisible();
      await enrollModal.locator('[data-modal-field="deviceId"]').fill(testDevId);
      await enrollModal.locator('[data-modal-field="publicKey"]').fill(keyPair.publicKeyHex);
      await enrollModal.locator('[data-modal-field="label"]').fill("E2E 笔记本安全钥匙");
      await enrollModal.locator('[data-modal-action="confirm"]').click();
      await expect(enrollModal).toBeHidden();

      await expect(edPanel).toContainText(testDevId);
      await expect(edPanel).toContainText("E2E 笔记本安全钥匙");
      await expect(edPanel).toContainText("在线登记");
      await expect(edPanel).toContainText("ACTIVE");

      // 撤销该设备（危险键入确认弹窗，零 window.prompt）
      await edPanel.locator(`[data-revoke-device="${testDevId}"]`).click();
      const revokeModal = page.locator('[data-nerv-modal="true"]');
      await expect(revokeModal).toBeVisible();
      await revokeModal.locator('[data-modal-field="confirmText"]').fill(testDevId);
      await revokeModal.locator('[data-modal-action="confirm"]').click();
      await expect(revokeModal).toBeHidden();

      // 撤销后默认隐藏，开启「显示已吊销」后以 REVOKED 状态呈现
      await expect(edPanel).not.toContainText(testDevId);
      await page.locator('[data-devices-action="toggle-revoked"]').click();
      await expect(edPanel).toContainText(testDevId);
      await expect(edPanel).toContainText("REVOKED");

      // 先通过真实一键开干创建 1 个活跃 Swarm，使 /map、<swarmId> 图谱与任务看板均以真实数据纳入双视口巡检
      await page.locator('[data-topbar-action="quick-start"]').click();
      const qsDrawer = page.locator(".drawer");
      await expect(qsDrawer).toBeVisible();
      await qsDrawer.locator('[data-qs-field="projectName"]').fill("全路由布局巡检群");
      await expect
        .poll(async () =>
          qsDrawer
            .locator('[data-launch-field="harness"] option')
            .evaluateAll((os) => os.map((o) => o.value)),
        )
        .toContain("sdk");
      await qsDrawer.locator('[data-launch-field="harness"]').selectOption("sdk");
      await qsDrawer.locator('[data-qs-action="submit"]').click();
      await page.waitForURL(/\/chat\/swarm_/);
      const layoutSwarmId = decodeURIComponent(new URL(page.url()).pathname.split("/chat/")[1]);

      // 2. 全路由巡检与宽屏 (1440×900) / 窄屏 (1024×768) 布局溢出检查（含 /map 与 /map/<swarmId> 及 4 正交标签）
      const routes = [
        { path: "/overview", expectText: "总览指挥台" },
        { path: "/map", expectText: "蜂群星图" },
        { path: `/map/${encodeURIComponent(layoutSwarmId)}`, expectText: "全路由布局巡检群" },
        { path: `/chat/${encodeURIComponent(layoutSwarmId)}`, expectText: "CONVERSATIONS" },
        { path: `/chat/${encodeURIComponent(layoutSwarmId)}?tab=tasks`, expectText: "SWARM GOAL" },
        { path: `/chat/${encodeURIComponent(layoutSwarmId)}?tab=graph`, expectText: "按角色层级" },
        { path: "/agents", expectText: "Agent 与 L2 遥测" },
        { path: "/inbox", expectText: "收件箱" },
        { path: "/nodes", expectText: "多节点集群与能力矩阵" },
        { path: "/rooms", expectText: "会议室" },
        { path: "/forums", expectText: "论坛广场" },
        { path: "/forums/global", expectText: "论坛广场" },
        { path: "/governance/proposals", expectText: "PROPOSALS" },
        { path: "/governance/delegations", expectText: "DELEGATIONS" },
        { path: "/governance/peers", expectText: "FEDERATION PEERS" },
        { path: "/governance/devices", expectText: "ED25519 SIGNING DEVICES" },
        { path: "/governance/operations", expectText: "OPERATION LEDGER" },
      ];

      for (const vp of [
        { width: 1440, height: 900, label: "1440x900" },
        { width: 1024, height: 768, label: "1024x768" },
      ]) {
        await page.setViewportSize({ width: vp.width, height: vp.height });
        for (const r of routes) {
          await page.goto(`${cluster.baseUrl}${r.path}`, { waitUntil: "domcontentloaded" });
          await expect(page.locator(".workspace")).toContainText(r.expectText);
          await expect(page.locator(".statusbar")).toContainText("已连接");
          await assertNoHorizontalOverflow(page, `${vp.label} ${r.path}`);
        }
      }

      await guard.assertClean("场景 8B 设备治理与全路由巡检");
    } finally {
      await context.close();
    }
  });
});
