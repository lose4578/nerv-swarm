// 场景 A（蜂群间全局星图 /map）
// + 场景 B（蜂群内 Agent 协作图谱 /map/<swarmId> & 对话页 Agent 图谱标签）
// + 场景 C（4 正交标签去重、WorkerFold DONE 折叠与频道切换）
// + 场景 D（任务看板 Goal/Brief、发布任务唤醒、状态流转持久化、负责人抽屉与消息跳转）
// + 场景 E（子 Agent 点击不空白、活动时间线、L2 历史回放、Explain 实值与冷启动直达 /agents/<id>）

import { expect, test } from "@playwright/test";
import { assertNoHorizontalOverflow, attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { startRealCluster } from "../helpers/cluster.mjs";
import {
  ensureLightTheme,
  loginViaConsoleUI,
  saveCoreScreenshot,
} from "../helpers/ui-helpers.mjs";

/** 通过「一键开干」真实创建一个使用 SDK 驱动的 Swarm 并返回新 swarmId。 */
async function quickStartSdkSwarm(page, projectName) {
  const prevPathname = new URL(page.url()).pathname;
  await page.locator('[data-topbar-action="quick-start"]').click();
  const drawer = page.locator(".drawer");
  await expect(drawer).toBeVisible();
  await drawer.locator('[data-qs-field="projectName"]').fill(projectName);
  await expect
    .poll(async () =>
      drawer
        .locator('[data-launch-field="harness"] option')
        .evaluateAll((os) => os.map((o) => o.value)),
    )
    .toContain("sdk");
  await drawer.locator('[data-launch-field="harness"]').selectOption("sdk");
  await drawer.locator('[data-qs-action="submit"]').click();
  await page.waitForURL(
    (u) => u.pathname.startsWith("/chat/swarm_") && u.pathname !== prevPathname,
  );
  return decodeURIComponent(new URL(page.url()).pathname.split("/chat/")[1]);
}

/** 断言 SVG 图谱内任意两个节点卡片矩形均不重叠。 */
async function assertSvgNodesNonOverlapping(svgLocator) {
  const boxes = await svgLocator.locator(".sg-node .sg-card-bg").evaluateAll((rects) =>
    rects.map((r) => ({
      id: r.closest("[data-graph-node-id]")?.getAttribute("data-graph-node-id") || "",
      x: Number(r.getAttribute("x") || 0),
      y: Number(r.getAttribute("y") || 0),
      w: Number(r.getAttribute("width") || 0),
      h: Number(r.getAttribute("height") || 0),
    })),
  );
  expect(boxes.length).toBeGreaterThanOrEqual(2);
  for (let i = 0; i < boxes.length; i += 1) {
    for (let j = i + 1; j < boxes.length; j += 1) {
      const a = boxes[i];
      const b = boxes[j];
      const overlap =
        a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y;
      expect(overlap, `SVG 节点卡片发生重叠: ${a.id} 与 ${b.id}`).toBe(false);
    }
  }
}

test.describe("场景 A–E：蜂群双层图谱、4 正交标签、任务看板与子 Agent 活动时间线回放", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("全链路真机联调：星图/群内协作图 → 4 正交标签与 WorkerFold → 任务看板发布持久化 → 子 Agent 时间线与 L2 回放", async ({
    browser,
  }) => {
    test.setTimeout(180_000);
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);
      await ensureLightTheme(page);

      // ==================== 准备真实拓扑：2 个 Swarm + 子 Worker + 跨群协作 Room ====================
      const swarmAName = "星图主控工程";
      const swarmBName = "边缘协同工程";

      const swarmAId = await quickStartSdkSwarm(page, swarmAName);

      // 在 Swarm A 内手动拉起子 Worker（role=worker, name=worker-sub）
      await page.locator('[data-chat-action="spawn-agent"]').click();
      const drawer = page.locator(".drawer");
      await expect(drawer).toBeVisible();
      await expect
        .poll(async () =>
          drawer
            .locator('[data-launch-field="harness"] option')
            .evaluateAll((os) => os.map((o) => o.value)),
        )
        .toContain("sdk");
      await drawer.locator('[data-launch-field="harness"]').selectOption("sdk");
      await drawer.locator('[data-spawn-field="role"]').selectOption("worker");
      await drawer.locator('[data-spawn-field="name"]').fill("worker-sub");
      await drawer.locator('[data-spawn-action="submit"]').click();
      await expect(drawer).toBeHidden();
      await expect(page.locator(".chat-context")).toContainText("worker-sub", { timeout: 20_000 });

      // 创建第 2 个 Swarm（不同项目，共用物理节点 worker-e2e-1）
      const swarmBId = await quickStartSdkSwarm(page, swarmBName);

      // 查询真实成员列表以取得两个 Swarm 的 Agent ID（供跨群 Room 与后续断言使用）
      const snapA = await cluster.connectJsonPost("/nerv.v1.SwarmService/GetSwarmSnapshot", {
        swarmId: swarmAId,
      });
      const snapB = await cluster.connectJsonPost("/nerv.v1.SwarmService/GetSwarmSnapshot", {
        swarmId: swarmBId,
      });
      const coordA = (snapA.body.agents || []).find((a) => a.role === "coordinator");
      const workerSub = (snapA.body.agents || []).find((a) => a.name === "worker-sub");
      const coordB = (snapB.body.agents || []).find((a) => a.role === "coordinator");
      expect(coordA?.agentId, "Swarm A 必须包含 Coordinator").toBeTruthy();
      expect(workerSub?.agentId, "Swarm A 必须包含子 worker-sub").toBeTruthy();
      expect(coordB?.agentId, "Swarm B 必须包含 Coordinator").toBeTruthy();

      // 通过真实 Rooms UI 创建 1 个跨 Swarm 参与的会议室（参与者同时包含 Swarm A 与 Swarm B 的 Coordinator）
      await page.locator('[data-rail-section="rooms"]').click();
      await expect(page.locator(".view-title")).toContainText("会议室");
      await page.getByRole("button", { name: "新建会议室" }).first().click();
      await expect(drawer).toBeVisible();
      await drawer.locator("select.select").first().selectOption("room_free_floor");
      await drawer.locator('input[placeholder="rm-debate-1"]').fill("rm-cross-swarm-e2e");
      await drawer.locator('input[placeholder="会议室议题…"]').fill("跨蜂群接口对齐会");
      await drawer
        .locator('input[placeholder*="参会者"]')
        .fill(`${cluster.ownerId},${coordA.agentId},${coordB.agentId}`);
      await drawer.getByRole("button", { name: "创建会议室" }).click();
      await expect(drawer).toBeHidden();

      // ==================== 场景 A：蜂群间全局星图 /map ====================
      await page.locator('[data-rail-section="map"]').click();
      await page.waitForURL(/\/map$/);
      await expect(page.locator('[data-map-view="inter-swarm"]')).toBeVisible();
      const interSvg = page.locator('[data-graph-svg="inter-swarm"]');
      await expect(interSvg).toBeVisible();

      // 校验 Project 分组框、2 个 Swarm 节点（可读项目名 + Agent 微缩状态点）、物理节点与共享算力连线、跨群 Room 与协作连线
      await expect(interSvg.locator('[data-graph-cluster-kind="project"]')).toHaveCount(2);
      const swarmANode = interSvg.locator(
        `[data-graph-node-type="swarm"][data-graph-entity-id="${swarmAId}"]`,
      );
      const swarmBNode = interSvg.locator(
        `[data-graph-node-type="swarm"][data-graph-entity-id="${swarmBId}"]`,
      );
      await expect(swarmANode).toContainText(swarmAName);
      await expect(swarmBNode).toContainText(swarmBName);
      expect(await swarmANode.locator(".sg-micro-dot").count()).toBeGreaterThanOrEqual(2);
      expect(await swarmBNode.locator(".sg-micro-dot").count()).toBeGreaterThanOrEqual(1);

      const workerPhysNode = interSvg.locator(
        `[data-graph-node-type="node"][data-graph-entity-id="${cluster.workerNodeId}"]`,
      );
      await expect(workerPhysNode).toBeVisible();
      expect(
        await interSvg
          .locator(`[data-graph-edge-target="node:${cluster.workerNodeId}"]`)
          .count(),
      ).toBeGreaterThanOrEqual(2);

      const crossRoomNode = interSvg.locator('[data-graph-node-type="room"]');
      await expect(crossRoomNode).toContainText("跨蜂群接口对齐会");
      await expect(interSvg.locator('[data-graph-edge-kind="room_link"].sg-edge-cross')).toHaveCount(2);

      // 断言全部卡片几何无重叠 & 1440×900 零横向溢出
      await assertSvgNodesNonOverlapping(interSvg);
      await assertNoHorizontalOverflow(page, "1440x900 /map");

      // 图层开关切换校验（物理节点 / 跨群会议室）
      const toggleNodes = page.locator('[data-map-toggle="nodes"]');
      await toggleNodes.uncheck();
      await expect(interSvg.locator('[data-graph-node-type="node"]')).toHaveCount(0);
      await toggleNodes.check();
      await expect(workerPhysNode).toBeVisible();

      const toggleRooms = page.locator('[data-map-toggle="rooms"]');
      await toggleRooms.uncheck();
      await expect(interSvg.locator('[data-graph-node-type="room"]')).toHaveCount(0);
      await toggleRooms.check();
      await expect(crossRoomNode).toBeVisible();

      // 单击 Swarm A：右侧检查器展示成员快览与操作按钮
      await swarmANode.click();
      const inspector = page.locator('[data-map-inspector="true"]');
      await expect(inspector).toContainText(swarmAName);
      await expect(inspector).toContainText("worker-sub");
      await expect(inspector.locator('[data-map-action="drill-swarm"]')).toBeVisible();
      await expect(inspector.locator('[data-map-action="open-chat"]')).toBeVisible();
      await expect(inspector.locator('[data-map-action="spawn-agent"]')).toBeVisible();
      await expect(inspector.locator('[data-map-action="stop-swarm"]')).toBeVisible();

      // 截图 1：/map 蜂群间星图（1440×900 亮色主题，选中 Swarm A 含检查器）
      await saveCoreScreenshot(page, "01-swarm-star-map.png");

      // 双击 Swarm A：直接下钻至 /map/<swarmAId>
      await swarmANode.dblclick();
      await page.waitForURL(new RegExp(`/map/${swarmAId}$`));
      await expect(page.locator('[data-map-view="swarm-agents"]')).toBeVisible();

      // ==================== 场景 B（前半）：蜂群内结构图、物理节点分组、点击弹抽屉与面包屑回退 ====================
      const swarmSvg = page.locator('[data-graph-svg="swarm-agents"]');
      await expect(swarmSvg).toBeVisible();
      await expect(swarmSvg.locator('[data-graph-node-type="owner"]')).toBeVisible();
      await expect(
        swarmSvg.locator(`[data-graph-node-id="${coordA.agentId}"]`),
      ).toBeVisible();
      await expect(
        swarmSvg.locator(`[data-graph-node-id="${workerSub.agentId}"]`),
      ).toBeVisible();
      // 尚未产生消息时，Owner → Coordinator → Worker 以结构基准边呈现
      await expect(
        swarmSvg.locator(
          `[data-graph-edge-kind="structure"][data-graph-edge-source="owner"][data-graph-edge-target="${coordA.agentId}"]`,
        ),
      ).toBeVisible();
      await expect(
        swarmSvg.locator(
          `[data-graph-edge-kind="structure"][data-graph-edge-source="${coordA.agentId}"][data-graph-edge-target="${workerSub.agentId}"]`,
        ),
      ).toBeVisible();
      await assertSvgNodesNonOverlapping(swarmSvg);

      // 切换「按物理节点分组」：断言节点容器框出现，再切回「按角色层级」
      await page.locator('[data-map-layout="by_node"]').click();
      await expect(swarmSvg.locator('[data-graph-cluster-kind="node"]')).toContainText(
        cluster.workerNodeId,
      );
      await assertSvgNodesNonOverlapping(swarmSvg);
      await page.locator('[data-map-layout="hierarchy"]').click();
      await expect(swarmSvg.locator('[data-graph-cluster-kind="node"]')).toHaveCount(0);

      // 点击图中 Agent 节点直接弹出活动抽屉
      await swarmSvg.locator(`[data-graph-node-id="${workerSub.agentId}"]`).click();
      await expect(drawer).toBeVisible();
      await expect(drawer).toContainText("worker-sub");
      await drawer.locator('button[title="关闭 (Esc)"]').click();
      await expect(drawer).toBeHidden();

      // 点击面包屑回退 /map，再进入 Swarm A 对话页
      await page.locator('[data-map-action="back-star-map"]').click();
      await page.waitForURL(/\/map$/);
      await expect(page.locator('[data-map-view="inter-swarm"]')).toBeVisible();

      // ==================== 场景 C：4 正交标签去重、WorkerFold DONE 折叠与频道切换 ====================
      await page.goto(`${cluster.baseUrl}/chat/${encodeURIComponent(swarmAId)}`, {
        waitUntil: "domcontentloaded",
      });
      await expect(page.locator('[data-chat-header-title="true"]')).toHaveText(swarmAName);

      // 断言仅 4 个正交标签，无重复「看板 Board」与「频道」
      await expect(page.locator(".chat-header .tabs .tab-btn")).toHaveText([
        "对话",
        "任务看板",
        "私信",
        "Agent 图谱",
      ]);

      const composer = page.locator(".composer-wrap textarea");
      const sendBtn = page.locator(".composer-wrap button", { hasText: "发送" });
      const msgList = page.locator(".chat-messages");

      // 发送真实 @mention 协同链路：人类 → Coordinator → @worker-sub → worker-sub 以 intent=done 回板
      const coordDispatchToken = `[USE_BOARD_POST] [MENTION:${workerSub.agentId}] [USE_DONE_POST] 协作交付项-C1`;
      await composer.fill(coordDispatchToken);
      await sendBtn.click();

      // 等待 Coordinator 转发且 worker-sub 完成 DONE 交付并在「主控精简」下真实折叠为 WorkerFold 摘要卡
      const workerFold = msgList.locator('[data-worker-fold="true"]').first();
      await expect(workerFold, "主控精简模式必须将子 Worker 的 DONE 交付折叠为摘要卡片").toBeVisible({
        timeout: 25_000,
      });
      await expect(workerFold).toContainText("worker-sub");
      await expect(workerFold).toContainText("DONE ✓");
      // 默认收起状态，点击可展开看到完整交付文本
      await expect(workerFold).not.toHaveAttribute("open", "");
      await workerFold.locator("summary").click();
      await expect(workerFold).toHaveAttribute("open", "");
      await expect(workerFold).toContainText("交付完成：");
      await expect(workerFold).toContainText("协作交付项-C1");

      // 切「全部消息」恢复平铺，不再出现 WorkerFold 折叠框
      await page.locator('[data-chat-view-mode-btn="all"]').click();
      await expect(msgList.locator('[data-worker-fold="true"]')).toHaveCount(0);
      await expect(msgList.locator('.msg-row.msg-done', { hasText: "协作交付项-C1" })).toBeVisible();
      await page.locator('[data-chat-view-mode-btn="compact"]').click();
      await expect(msgList.locator('[data-worker-fold="true"]').first()).toBeVisible();

      // 顶部频道下拉切换 #main / 新建 #arch 隔离校验
      const chanSel = page.locator('[data-chat-channel-select="true"]');
      await expect(chanSel).toHaveValue("main");
      await page.locator('[data-chat-action="new-channel"]').click();
      const chanModal = page.locator('[data-nerv-modal="true"]');
      await expect(chanModal).toBeVisible();
      await chanModal.locator('[data-modal-field="channel"]').fill("arch");
      await chanModal.locator('[data-modal-action="confirm"]').click();
      await expect(chanModal).toBeHidden();
      await expect(chanSel).toHaveValue("arch");

      // 在 #arch 使用 @ 提及自动补全点名 coordA，验证回复严格留在 #arch 不串 #main
      await composer.fill("@coordinator");
      const popItem = page.locator(".autocomplete-pop .autocomplete-item").first();
      await expect(popItem).toBeVisible();
      await popItem.click();
      await composer.fill("架构评审纪要-C2");
      await sendBtn.click();
      await expect(msgList).toContainText("频道[arch]回复：架构评审纪要-C2", { timeout: 20_000 });

      await chanSel.selectOption("main");
      await expect(msgList).not.toContainText("架构评审纪要-C2");
      await expect(msgList).toContainText("显式回板回复：");

      // ==================== 场景 B（后半）：真实 @mention 协作边计数（对话页图谱标签 + 全屏 /map/<id>） ====================
      await page.locator('[data-chat-tab="graph"]').click();
      const chatGraphPanel = page.locator('[data-chat-graph-panel="true"]');
      await expect(chatGraphPanel).toBeVisible();
      const chatGraphSvg = chatGraphPanel.locator('[data-graph-svg="swarm-agents"]');
      await expect(chatGraphSvg).toBeVisible();

      // 验证图中出现带真实消息计数的 mention 协作边（Owner ↔ Coord 与 Coord → worker-sub）
      const mentionEdges = chatGraphSvg.locator('[data-graph-edge-kind="mention"]');
      expect(await mentionEdges.count()).toBeGreaterThanOrEqual(2);
      const mentionBadges = await mentionEdges
        .locator(".sg-edge-badge-text")
        .allTextContents();
      expect(mentionBadges.some((t) => Number.parseInt(t, 10) >= 1)).toBe(true);

      // 切换对话内图谱「按物理节点分组」再跳至全屏 /map/<swarmAId> 保存截图 2
      await chatGraphPanel.locator('[data-chat-graph-layout="by_node"]').click();
      await expect(chatGraphSvg.locator('[data-graph-cluster-kind="node"]')).toContainText(
        cluster.workerNodeId,
      );
      await chatGraphPanel.locator('[data-chat-graph-layout="hierarchy"]').click();
      await chatGraphPanel.locator('[data-chat-graph-action="fullscreen"]').click();
      await page.waitForURL(new RegExp(`/map/${swarmAId}$`));
      const fullGraphSvg = page.locator('[data-graph-svg="swarm-agents"]');
      await expect(fullGraphSvg.locator('[data-graph-edge-kind="mention"]').first()).toBeVisible();
      await assertNoHorizontalOverflow(page, `1440x900 /map/${swarmAId}`);
      // 截图 2：/map/<swarmId> 蜂群内 Agent 协作图（含真实消息计数协作边）
      await saveCoreScreenshot(page, "02-swarm-agent-graph.png");

      // ==================== 场景 D：任务看板 & 任务发布面板（任务看板标签） ====================
      await page.locator('[data-map-action="open-chat"]').click();
      await page.waitForURL(new RegExp(`/chat/${swarmAId}$`));
      await page.locator('[data-chat-tab="tasks"]').click();
      await expect(page.locator('[data-task-board-root="true"]')).toBeVisible();

      // 校验顶部 Goal / Brief 卡片与「编辑目标」弹窗
      const goalCard = page.locator('[data-task-board-goal="true"]');
      await expect(goalCard).toBeVisible();
      await goalCard.locator('[data-task-action="edit-brief"]').click();
      const briefModal = page.locator('[data-nerv-modal="true"]');
      await expect(briefModal).toBeVisible();
      await briefModal.locator('[data-modal-field="title"]').fill("全链路可视化与任务协同验收");
      await briefModal
        .locator('[data-modal-field="body"]')
        .fill("验证双层蜂群图谱、结构化任务看板与子 Agent 全量活动回放。");
      await briefModal.locator('[data-modal-action="confirm"]').click();
      await expect(briefModal).toBeHidden();
      await expect(page.locator(".toast-host")).toContainText("目标更新提案");

      // 填写并提交「+ 发布任务」表单：标题、正文、高优先级、workstream、指派 worker-sub 并勾选唤醒
      await goalCard.locator('[data-task-action="toggle-publish"]').click();
      const publishForm = page.locator('[data-task-publish-form="true"]');
      await expect(publishForm).toBeVisible();
      const taskTitle = "执行子代理活动回放全链路核验";
      await publishForm.locator('[data-task-field="title"]').fill(taskTitle);
      await publishForm
        .locator('[data-task-field="body"]')
        .fill("校验任务唤醒、思考/工具/命令活动记录与 L2 历史回放");
      // Priority HIGH (enum value 3)
      await publishForm.locator('[data-task-field="priority"]').selectOption("3");
      await publishForm.locator('[data-task-field="workstream"]').fill("e2e-verify");
      await publishForm.locator('[data-task-field="assigneeAgentId"]').selectOption(workerSub.agentId);
      await expect(publishForm.locator('[data-task-field="wakeAssignee"]')).toBeChecked();
      await publishForm.locator('[data-task-action="submit-publish"]').click();

      // 验证新任务卡片出现在 IN_PROGRESS 列且默认折叠清爽，含优先级、workstream 与负责人短徽章
      const inProgressCol = page.locator('[data-task-column="IN_PROGRESS"]');
      const taskCard = inProgressCol.locator("[data-task-card]", { hasText: taskTitle });
      await expect(taskCard).toBeVisible({ timeout: 15_000 });
      await expect(taskCard).toHaveAttribute("data-task-expanded", "false");
      await expect(taskCard).toContainText("HIGH");
      await expect(taskCard).toContainText("#e2e-verify");
      await expect(taskCard).toContainText("@worker-sub");
      await expect(taskCard.locator("[data-task-body]")).toHaveCount(0);
      await expect(taskCard.getByRole("button", { name: "标记阻塞" })).toHaveCount(0);
      const taskId = await taskCard.getAttribute("data-task-card");
      expect(taskId).toBeTruthy();

      // 再发布 1 个带 [USE_DONE_POST] 的自动交付任务，验证 worker-sub 回传 intent=done 后看板自动归档到 DONE
      await goalCard.locator('[data-task-action="toggle-publish"]').click();
      await expect(publishForm).toBeVisible();
      const autoDoneTitle = "基线检查自动回传验证";
      await publishForm.locator('[data-task-field="title"]').fill(autoDoneTitle);
      await publishForm
        .locator('[data-task-field="body"]')
        .fill("[USE_DONE_POST] 自动回传 DONE 并自动关联任务交付消息");
      await publishForm.locator('[data-task-field="workstream"]').fill("qa-auto");
      await publishForm.locator('[data-task-field="assigneeAgentId"]').selectOption(workerSub.agentId);
      await publishForm.locator('[data-task-action="submit-publish"]').click();

      const autoDoneCard = page.locator('[data-task-column="DONE"] [data-task-card]', {
        hasText: autoDoneTitle,
      });
      await expect(autoDoneCard).toBeVisible({ timeout: 20_000 });
      await expect(autoDoneCard).toHaveAttribute("data-task-expanded", "false");
      await expect(autoDoneCard.locator("[data-task-jump-result]")).toHaveCount(0);
      await assertNoHorizontalOverflow(page, "1440x900 task-board collapsed");

      // 截图 3：默认折叠态任务看板（1440×900 亮色主题，清爽展示 IN_PROGRESS 与自动完成 DONE 折叠卡片）
      await saveCoreScreenshot(page, "03-task-board-publish.png");

      // 校验列头折叠与顶部一键「全部展开 / 全部折叠」
      const doneColToggle = page.locator('[data-task-col-toggle="DONE"]');
      await expect(doneColToggle).toHaveAttribute("aria-expanded", "true");
      await doneColToggle.click();
      await expect(doneColToggle).toHaveAttribute("aria-expanded", "false");
      await expect(autoDoneCard).toHaveCount(0);
      await doneColToggle.click();
      await expect(doneColToggle).toHaveAttribute("aria-expanded", "true");
      await expect(autoDoneCard).toBeVisible();

      const expandAllBtn = page.locator('[data-task-action="toggle-expand-all"]');
      await expect(expandAllBtn).toHaveText("全部展开");
      await expandAllBtn.click();
      await expect(expandAllBtn).toHaveText("全部折叠");
      await expect(taskCard).toHaveAttribute("data-task-expanded", "true");
      await expect(autoDoneCard).toHaveAttribute("data-task-expanded", "true");
      await expect(autoDoneCard).toContainText("交付消息 ↗");
      await expandAllBtn.click();
      await expect(expandAllBtn).toHaveText("全部展开");
      await expect(taskCard).toHaveAttribute("data-task-expanded", "false");

      // 点击卡片头部展开后再执行状态流转：IN_PROGRESS → BLOCKED → DONE，刷新页面验证持久化不丢
      await taskCard.locator(`[data-task-toggle="${taskId}"]`).click();
      await expect(taskCard).toHaveAttribute("data-task-expanded", "true");
      await expect(taskCard.locator(`[data-task-body="${taskId}"]`)).toBeVisible();
      await taskCard.getByRole("button", { name: "标记阻塞" }).click();
      const blockModal = page.locator('[data-nerv-modal="true"]');
      await expect(blockModal).toBeVisible();
      await blockModal.locator('[data-modal-field="reason"]').fill("等待子代理回传基线报告");
      await blockModal.locator('[data-modal-action="confirm"]').click();
      await expect(blockModal).toBeHidden();

      const blockedCard = page.locator(
        `[data-task-column="BLOCKED"] [data-task-card="${taskId}"]`,
      );
      await expect(blockedCard).toBeVisible();
      await expect(blockedCard).toHaveAttribute("data-task-expanded", "true");
      await expect(blockedCard).toContainText("等待子代理回传基线报告");

      await blockedCard.getByRole("button", { name: "标记完成" }).click();
      const doneCard = page.locator(`[data-task-column="DONE"] [data-task-card="${taskId}"]`);
      await expect(doneCard).toBeVisible();

      // 整页刷新后验证任务与 DONE 状态持久化不丢且默认回归折叠态
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.locator('[data-task-board-root="true"]')).toBeVisible();
      const persistedCard = page.locator(`[data-task-column="DONE"] [data-task-card="${taskId}"]`);
      await expect(persistedCard).toBeVisible();
      await expect(persistedCard).toHaveAttribute("data-task-expanded", "false");
      await expect(persistedCard).toContainText(taskTitle);
      await expect(persistedCard).toContainText("#e2e-verify");

      // 点击折叠卡上的负责人徽章：直接就地弹出该 Agent 活动抽屉且绝不误触卡片展开
      await persistedCard.locator(`[data-task-assignee-btn="${workerSub.agentId}"]`).click();
      await expect(drawer).toBeVisible();
      await expect(drawer).toContainText("worker-sub");
      expect(new URL(page.url()).pathname).toBe(`/chat/${swarmAId}`);
      await expect(persistedCard).toHaveAttribute("data-task-expanded", "false");
      await drawer.locator('button[title="关闭 (Esc)"]').click();
      await expect(drawer).toBeHidden();

      // 展开已持久化的卡片后点击关联来源消息跳转回对话，验证任务派发消息与 worker-sub 唤醒执行留痕均在 #main 且绝不混入 #arch 消息
      await persistedCard.locator(`[data-task-toggle="${taskId}"]`).click();
      await expect(persistedCard).toHaveAttribute("data-task-expanded", "true");
      await persistedCard.locator(`[data-task-jump-source="${taskId}"]`).click();
      await expect(msgList).toBeVisible();
      await expect(msgList).toContainText(`[任务发布] ${taskTitle}`);
      await expect(msgList).toContainText("校验任务唤醒、思考/工具/命令活动记录与 L2 历史回放", {
        timeout: 20_000,
      });
      await expect(msgList).not.toContainText("架构评审纪要-C2");

      // ==================== 场景 E：子 Agent 点击不空白 + 活动时间线 + L2 历史回放 + Explain 实值 ====================
      // 等待子 Worker 执行完任务回到 WAITING 空闲状态
      const workerMemberBtn = page.locator(
        `.chat-context button[data-chat-member-btn="${workerSub.agentId}"]`,
      );
      await expect(workerMemberBtn).toContainText("WAITING", { timeout: 20_000 });

      // 在对话页右栏点击处于 WAITING 空闲态的子 Worker：就地弹出抽屉，绝不跳转丢上下文
      await workerMemberBtn.click();
      await expect(drawer).toBeVisible();
      expect(new URL(page.url()).pathname).toBe(`/chat/${swarmAId}`);

      // 默认「活动时间线」立即展示完整历史活动（📥 收到任务 + 💭 思考 + 🔧 工具/命令 + 💬 回复），绝不空白！
      await expect(drawer.locator('[data-agent-tab="timeline"]')).toHaveClass(/active/);
      const timeline = drawer.locator('[data-activity-timeline="true"]');
      await expect(timeline).toBeVisible({ timeout: 15_000 });
      await expect(drawer.locator('[data-activity-empty="true"]')).toHaveCount(0);
      await expect(timeline.locator('[data-activity-kind="TASK_RECEIVED"]').first()).toBeVisible();
      await expect(timeline.locator('[data-activity-kind="REASONING"]').first()).toBeVisible();
      await expect(timeline.locator('[data-activity-kind="TOOL_CALL"]').first()).toBeVisible();
      await expect(timeline.locator('[data-activity-kind="COMMAND"]').first()).toBeVisible();
      await expect(timeline.locator('[data-activity-kind="TOOL_RESULT"]').first()).toBeVisible();
      await expect(
        timeline
          .locator('[data-activity-kind="OUTPUT"], [data-activity-kind="BOARD_POST"]')
          .first(),
      ).toBeVisible();
      await expect(timeline).toContainText("分析请求并制定执行计划");
      await expect(timeline).toContainText("workspace_probe");
      // 断言首条收到任务已剥离内部 [nerv.role_card ...] 样板头，直接呈现清晰任务正文
      await expect(timeline.locator('[data-activity-kind="TASK_RECEIVED"]').first()).not.toContainText(
        "[nerv.role_card",
      );

      // 滚动至最新一轮完整活动卡片并截图（让 📥 收到任务 / 💭 思考 / 🔧 工具命令 / 💬 回复同时入镜）
      await timeline.locator('[data-activity-kind="REASONING"]').last().scrollIntoViewIfNeeded();
      // 截图 4：子 Agent 活动时间线抽屉（1440×900 亮色主题，就地展开于对话页右侧）
      await saveCoreScreenshot(page, "04-agent-activity-drawer.png");

      // 切换「原始 L2 流」：断言立即回放历史 L2 内容（含思考与命令文本），关闭抽屉零 404
      await drawer.locator('[data-agent-tab="l2"]').click();
      const l2Viewport = drawer.locator('[data-l2-viewport="true"]');
      await expect(l2Viewport).toBeVisible();
      await expect(l2Viewport.locator('[data-l2-section="reasoning"]')).toContainText(
        "分析请求并制定执行计划",
      );
      await expect(l2Viewport.locator('[data-l2-section="pty"]')).toContainText("git status -sb");
      await expect(l2Viewport.locator('[data-l2-section="pty"]')).toContainText(
        "PASS workspace_probe",
      );

      // 切换「诊断 Explain」：断言白盒实值完整渲染无报错
      await drawer.locator('[data-agent-tab="explain"]').click();
      await expect(drawer).toContainText("EXPLAIN WHITEBOX");
      await expect(drawer).not.toContainText("Explain 失败");
      await expect(drawer).toContainText("1. 进程与所有权");
      await expect(drawer).toContainText("3. 双谓词与投递");
      await expect(drawer).toContainText("5. 策略、MCP 与联锁");

      // 关闭抽屉并立即断言零 404 / 零错误
      await drawer.locator('button[title="关闭 (Esc)"]').click();
      await expect(drawer).toBeHidden();
      await guard.assertClean("场景 E 关闭子 Agent 抽屉零 404");

      // 冷启动直达 /agents/<workerId> 与 reload：自动打开抽屉并完整展示历史活动，绝不空白
      await page.goto(`${cluster.baseUrl}/agents/${encodeURIComponent(workerSub.agentId)}`, {
        waitUntil: "domcontentloaded",
      });
      await expect(drawer).toBeVisible({ timeout: 15_000 });
      await expect(drawer.locator('[data-activity-timeline="true"]')).toBeVisible({
        timeout: 15_000,
      });
      await expect(drawer.locator('[data-activity-empty="true"]')).toHaveCount(0);
      await expect(
        drawer.locator('[data-activity-kind="TASK_RECEIVED"]').first(),
      ).toBeVisible();
      await expect(drawer.locator('[data-activity-kind="REASONING"]').first()).toBeVisible();

      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(drawer).toBeVisible({ timeout: 15_000 });
      await expect(drawer.locator('[data-activity-timeline="true"]')).toBeVisible({
        timeout: 15_000,
      });
      await expect(drawer.locator('[data-activity-kind="COMMAND"]').first()).toBeVisible();

      await guard.assertClean("场景 A–E 全链路端到端");
    } finally {
      await context.close();
    }
  });
});
