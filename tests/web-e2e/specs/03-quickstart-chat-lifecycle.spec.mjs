// 场景 4（一键开干 + 项目命名 + 目录浏览 + 级联下拉）
// + 场景 5（主对话显式 board_post 无 selector & 纯文本自动回板 / 看板 / 自定义频道 / 私信 DM）
// + 场景 6（Agent 详情抽屉 / Explain 白盒 / L2 实时流 / Steer / Cancel / Respawn / Kill + 无存活阻断 + 重拉恢复）
// + 场景 7（急停 Emergency STOP 锁死与 ResumeAfterStop 恢复）

import { expect, test } from "@playwright/test";
import { attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { startRealCluster } from "../helpers/cluster.mjs";
import { loginViaConsoleUI, saveCoreScreenshot } from "../helpers/ui-helpers.mjs";

test.describe("场景 4–7：一键开干、全链路对话收发、Agent 控制与急停恢复", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("完整真实链路：一键开干 → 4 标签页实时对话 → Agent 详情/Explain/L2/四件套 → Kill/重拉 → 急停/恢复", async ({
    browser,
  }) => {
    test.setTimeout(180_000);
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);

      // ==================== 场景 4：Agent-First「一键开干」全流程 ====================
      await page.locator('[data-overview-action="quick-start"]').click();
      const drawer = page.locator(".drawer");
      await expect(drawer).toBeVisible();
      await expect(drawer.locator(".drawer-title")).toContainText("一键开干");

      const nodeSelect = drawer.locator('[data-launch-field="nodeId"]');
      await expect(nodeSelect).toHaveValue(cluster.workerNodeId);

      // 打开远端目录浏览器：校验推荐目录、进入子目录、git 标记、隐藏目录开关、面包屑返回、选中后自动回填项目名
      await drawer.locator('[data-launch-action="browse-dir"]').click();
      const dirModal = page.locator('[data-nerv-modal="true"]');
      await expect(dirModal).toBeVisible();

      const recSlot = dirModal.locator('[data-dir-recommended="true"]');
      await expect(recSlot).toBeVisible();
      await expect(recSlot).toContainText("code");
      await expect(recSlot).toContainText("projects");

      // 点击推荐目录 projects
      await recSlot.locator(`[data-dir-rec="${cluster.sandbox.projectsDir}"]`).click();
      const entriesSlot = dirModal.locator('[data-dir-entries="true"]');
      const demoRow = entriesSlot.locator(`[data-dir-entry="${cluster.sandbox.demoRepoDir}"]`);
      const plainRow = entriesSlot.locator(`[data-dir-entry="${cluster.sandbox.plainAppDir}"]`);
      await expect(demoRow).toBeVisible();
      await expect(demoRow.locator('[data-dir-git="true"]')).toHaveText("git");
      await expect(plainRow).toBeVisible();
      await expect(plainRow.locator('[data-dir-git="true"]')).toHaveCount(0);
      await expect(entriesSlot).not.toContainText(".hidden-lab");

      // 切换隐藏目录显示
      await dirModal.locator('[data-dir-field="showHidden"]').check();
      await expect(entriesSlot).toContainText(".hidden-lab");
      await dirModal.locator('[data-dir-field="showHidden"]').uncheck();
      await expect(entriesSlot).not.toContainText(".hidden-lab");

      // 进入 demo-repo，验证面包屑返回 projects，再重新进入并确认选择
      await demoRow.click();
      const crumbs = dirModal.locator('[data-dir-breadcrumbs="true"]');
      await expect(crumbs).toContainText("demo-repo");
      await crumbs.locator(`[data-dir-crumb="${cluster.sandbox.projectsDir}"]`).click();
      await expect(demoRow).toBeVisible();
      await demoRow.click();
      await expect(dirModal.locator('[data-dir-current="true"]')).toContainText("demo-repo");
      await dirModal.locator('[data-dir-action="confirm"]').click();
      await expect(dirModal).toBeHidden();

      // 校验远端目录与自动回填的项目名（demo-repo），并自定义修改项目名
      await expect(drawer.locator('[data-launch-field="workDir"]')).toHaveValue(
        cluster.sandbox.demoRepoDir,
      );
      const projectNameInput = drawer.locator('[data-qs-field="projectName"]');
      await expect(projectNameInput).toHaveValue("demo-repo");
      const customProjectName = "星穹联调平台";
      await projectNameInput.fill(customProjectName);

      // 校验 Harness 仅展示该节点真实可用驱动（codex / claude / sdk），绝不出现未安装驱动
      const harnessSelect = drawer.locator('[data-launch-field="harness"]');
      await expect
        .poll(async () => harnessSelect.locator("option").evaluateAll((os) => os.map((o) => o.value)))
        .toEqual(["codex", "claude", "sdk"]);

      const modelSelect = drawer.locator('[data-launch-field="model"]');
      const effortSelect = drawer.locator('[data-launch-field="effort"]');
      const effortHint = drawer.locator('[data-launch-effort-hint="true"]');

      // 切换 Harness = codex -> 校验 Model & Effort 级联
      await harnessSelect.selectOption("codex");
      await expect(modelSelect).toHaveValue("gpt-5.4");
      await expect(effortSelect).toBeVisible();
      await expect(effortSelect).toHaveValue("high");

      // 切换 Harness = claude -> 校验 Model & Effort 级联，切到无 effort 模型时隐藏下拉并出提示
      await harnessSelect.selectOption("claude");
      await expect(modelSelect).toHaveValue("claude-sonnet-4-6");
      await expect(effortSelect).toBeVisible();
      await expect(effortSelect).toHaveValue("medium");
      await modelSelect.selectOption("claude-haiku-4-5");
      await expect(effortSelect).toBeHidden();
      await expect(effortHint).toBeVisible();

      // 切换 Harness = sdk 并测试自定义模型输入（实际拉起可控真实 SDK Worker 子进程）
      await harnessSelect.selectOption("sdk");
      await modelSelect.selectOption("__custom__");
      const customModelInput = drawer.locator('[data-launch-field="customModel"]');
      await expect(customModelInput).toBeVisible();
      await customModelInput.fill("e2e-custom-sdk-v1");

      // 校验 4 档权限卡片全部可选，最终选中 AUTO_WORKSPACE
      for (const permCode of ["READ_ONLY", "ASK", "FULL_AUTO", "AUTO_WORKSPACE"]) {
        const card = drawer.locator(`[data-permission-mode="${permCode}"]`);
        await card.click();
        await expect(card).toHaveClass(/selected/);
      }

      // 提交「一键开干」并等待自动跳转至 /chat/<swarmId>
      await drawer.locator('[data-qs-action="submit"]').click();
      await page.waitForURL(/\/chat\/swarm_/);
      const swarmId = decodeURIComponent(new URL(page.url()).pathname.split("/chat/")[1]);
      expect(swarmId).toMatch(/^swarm_/);

      // 校验项目名优先展示（侧栏 / 顶部面包屑 / 聊天头部均展示可读项目名，详情区展示 swarm_xxx 徽章）
      const sidebarItem = page.locator(`[data-chat-swarm-item="${swarmId}"]`);
      await expect(sidebarItem).toContainText(customProjectName);
      await expect(sidebarItem).not.toContainText(swarmId);
      await expect(page.locator('[data-topbar-crumb-param="true"]')).toHaveText(customProjectName);
      await expect(page.locator('[data-chat-header-title="true"]')).toHaveText(customProjectName);
      await expect(page.locator(`[data-chat-swarm-id-chip="${swarmId}"]`)).toContainText(
        swarmId.slice(0, 12),
      );
      await expect(page.locator('[data-chat-swarm-detail="true"]')).toContainText(customProjectName);
      await expect(page.locator('[data-chat-swarm-detail="true"]')).toContainText(
        swarmId.slice(0, 12),
      );

      // 顺便验证总览卡片展示可读项目名且不露原始 swarm_xxx
      await page.locator('[data-rail-section="overview"]').click();
      const overviewRow = page.locator(`[data-swarm-row="${swarmId}"]`);
      await expect(overviewRow).toBeVisible();
      await expect(overviewRow).toContainText(customProjectName);
      await expect(overviewRow).not.toContainText(swarmId);
      await saveCoreScreenshot(page, "02-overview-project-name.png");
      await overviewRow.locator(`[data-swarm-display-name="${swarmId}"]`).click();
      await page.waitForURL(new RegExp(`/chat/${swarmId}$`));

      // ==================== 场景 5：4 正交对话标签页全链路实时收发 ====================
      const composer = page.locator(".composer-wrap textarea");
      const sendBtn = page.locator(".composer-wrap button", { hasText: "发送" });
      const msgList = page.locator(".chat-messages");

      // 校验 4 正交标签（对话 / 任务看板 / 私信 / Agent 图谱），绝无重复的「看板 Board」与「频道」
      await expect(page.locator(".chat-header .tabs .tab-btn")).toHaveText([
        "对话",
        "任务看板",
        "私信",
        "Agent 图谱",
      ]);

      // 确认单 Agent / Coordinator 自动 @ 唤醒提示生效（无需手打 @）
      await expect(page.locator('[data-chat-wake-hint="true"]')).toContainText("当前消息将发给 @");

      // 5A. 对话（#main）：纯文本自动回板（不手打 @，经 TailScope 实时上屏，无重复渲染）
      const plainToken = "主对话纯文本验证-A1";
      await composer.fill(plainToken);
      await sendBtn.click();
      const plainReplyText = `自动回板回复：${plainToken}`;
      await expect(msgList).toContainText(plainReplyText, { timeout: 20_000 });
      expect(await msgList.locator(".msg-body", { hasText: plainReplyText }).count()).toBe(1);

      // 5B. 对话（#main）：显式 MCP board_post（不传 selector！）— 明确断言实时出现在「对话」且无重复！
      const explicitToken = "主对话显式回板验证-B2";
      await composer.fill(`[USE_BOARD_POST] ${explicitToken}`);
      await sendBtn.click();
      const explicitReplyText = `显式回板回复：${explicitToken}`;
      await expect(
        msgList,
        "显式 board_post（不传 selector）回复必须实时出现在主对话（验证 #126 主对话默认频道契约）",
      ).toContainText(explicitReplyText, { timeout: 15_000 });
      expect(await msgList.locator(".msg-body", { hasText: explicitReplyText }).count()).toBe(1);

      // 5C. 整页 reload 后两条回复均持久化保留在「对话」
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(msgList).toContainText(plainReplyText);
      await expect(msgList).toContainText(explicitReplyText);
      await saveCoreScreenshot(page, "03-chat-main-realtime.png");

      // 5D. 切换「全部消息」视图模式：验证历史与实时消息一致，再切回「主控精简」
      await page.locator('[data-chat-view-mode-btn="all"]').click();
      await expect(msgList).toContainText(plainReplyText);
      await expect(msgList).toContainText(explicitReplyText);
      const boardToken = "全部消息实时同步验证-C3";
      await composer.fill(boardToken);
      await sendBtn.click();
      await expect(msgList).toContainText(`自动回板回复：${boardToken}`, { timeout: 20_000 });
      await page.locator('[data-chat-view-mode-btn="compact"]').click();

      // 5E. 自定义频道 #arch：通过顶部频道工具条新建频道、发消息、验证回复留在 #arch 不串 #main
      await page.locator('[data-chat-action="new-channel"]').click();
      const chanModal = page.locator('[data-nerv-modal="true"]');
      await expect(chanModal).toBeVisible();
      await chanModal.locator('[data-modal-field="channel"]').fill("arch");
      await chanModal.locator('[data-modal-action="confirm"]').click();
      await expect(chanModal).toBeHidden();
      const channelSelect = page.locator('[data-chat-channel-select="true"]');
      await expect(channelSelect).toHaveValue("arch");

      const archToken = "架构频道隔离验证-D4";
      await composer.fill(archToken);
      await sendBtn.click();
      const archReplyText = `频道[arch]回复：${archToken}`;
      await expect(msgList).toContainText(archReplyText, { timeout: 20_000 });

      // 切回 #main 验证不串台
      await channelSelect.selectOption("main");
      await expect(msgList).toContainText(plainReplyText);
      await expect(msgList).not.toContainText(archReplyText);

      // 5F. 私信 DM：未选收件人时明确拦截禁用 → 选具体 Agent 发私信 → 回复仅在私信可见不泄露到公开对话
      await page.locator('[data-chat-tab="dm"]').click();
      await expect(composer).toBeDisabled();
      await expect(sendBtn).toBeDisabled();
      await expect(page.locator('[data-chat-wake-hint="true"]')).toContainText("请先选择私信收件人");
      await expect(msgList).toContainText("未选择私信收件人");

      // 在左侧 DIRECT (DM) 选择该 Agent
      const dmAgentBtn = page
        .locator(".chat-sidebar-scroll button.chat-conv-item", { hasText: "coordinator" })
        .first();
      await dmAgentBtn.click();
      await expect(composer).toBeEnabled();

      const dmToken = "私信保密验证-E5";
      await composer.fill(`[USE_DM_SEND] ${dmToken}`);
      await sendBtn.click();
      const dmReplyText = `私信显式回执：${dmToken}`;
      await expect(msgList).toContainText(dmReplyText, { timeout: 20_000 });

      // 验证私信不泄露到公开对话（主控精简 & 全部消息）
      await page.locator('[data-chat-tab="chat"]').click();
      await expect(msgList).not.toContainText(dmReplyText);
      await page.locator('[data-chat-view-mode-btn="all"]').click();
      await expect(msgList).not.toContainText(dmReplyText);
      await page.locator('[data-chat-view-mode-btn="compact"]').click();

      // ==================== 场景 6：Agent 详情抽屉（就地打开）、活动时间线/L2/Explain 与四件套控制 ====================
      // 先触发可控长回合，验证就地打开抽屉 + 活动时间线 + 原始 L2 流 + Explain 白盒 + Steer 热转向
      await composer.fill("[WAIT_CONTROL] 校验L2流与Steer");
      await sendBtn.click();

      // 点击右侧上下文栏中的成员：必须就地弹出抽屉，不跳离 /chat/<swarmId> 上下文
      const memberBtn = page.locator(".chat-context button[data-chat-member-btn]").first();
      await memberBtn.click();
      await expect(drawer).toBeVisible();
      expect(new URL(page.url()).pathname).toBe(`/chat/${swarmId}`);

      // 验证详情字段（节点、模型、角色、项目名）及默认「活动时间线」非空
      await expect(drawer).toContainText(cluster.workerNodeId);
      await expect(drawer).toContainText("sdk / e2e-custom-sdk-v1");
      await expect(drawer).toContainText(customProjectName);
      await expect(drawer).toContainText("COORDINATOR");
      await expect(drawer.locator('[data-agent-tab="timeline"]')).toHaveClass(/active/);
      await expect(drawer.locator('[data-activity-timeline="true"]')).toBeVisible();

      // 切换「诊断 Explain」：验证跨节点 Explain 白盒数据正常渲染无报错
      await drawer.locator('[data-agent-tab="explain"]').click();
      await expect(drawer).toContainText("EXPLAIN WHITEBOX");
      await expect(drawer).not.toContainText("Explain 失败");
      await expect(drawer).toContainText("1. 进程与所有权");
      await expect(drawer).toContainText("3. 双谓词与投递");
      await expect(drawer).toContainText("5. 策略、MCP 与联锁");

      // 切换「原始 L2 流」：验证 L2 实时流连通（READY 或 LIVE）与历史回放文本
      await drawer.locator('[data-agent-tab="l2"]').click();
      const l2Panel = drawer.locator('[data-l2-viewport="true"]');
      await expect(l2Panel).toBeVisible();
      await expect(drawer).toContainText(/READY|LIVE/);

      // 执行 Steer（内联结构化表单，零 window.prompt）
      await drawer.getByRole("button", { name: "Steer", exact: true }).click();
      await drawer.locator('input[placeholder*="纠偏"]').fill("请转向快速验证路径");
      await drawer.getByRole("button", { name: "发送 Steer" }).click();
      await expect(page.locator(".toast-host")).toContainText("Steer");

      // 关闭抽屉（验证零 404）并确认对话页已收到 Steer 回执，再发起长回合测试 Cancel
      await drawer.locator('button[title="关闭 (Esc)"]').click();
      await expect(drawer).toBeHidden();
      await expect(msgList).toContainText("转向回执：请转向快速验证路径", { timeout: 20_000 });

      await composer.fill("[WAIT_CONTROL] 校验Cancel中止");
      await sendBtn.click();
      await page.locator(".chat-context button[data-chat-member-btn]").first().click();
      await expect(drawer).toBeVisible();

      // 执行 Cancel（结构化确认弹窗，零 window.confirm）
      await drawer.getByRole("button", { name: "Cancel", exact: true }).click();
      const cancelModal = page.locator('[data-nerv-modal="true"]');
      await expect(cancelModal).toBeVisible();
      await cancelModal.locator('[data-modal-action="confirm"]').click();
      await expect(cancelModal).toBeHidden();
      await expect(page.locator(".toast-host")).toContainText("CancelTurn");

      // 执行 Respawn（结构化确认弹窗，验证 run_epoch 升代）
      await drawer.getByRole("button", { name: "Respawn", exact: true }).click();
      const respawnModal = page.locator('[data-nerv-modal="true"]');
      await expect(respawnModal).toBeVisible();
      await respawnModal.locator('[data-modal-action="confirm"]').click();
      await expect(respawnModal).toBeHidden();
      await expect(page.locator(".toast-host")).toContainText("Respawn");

      // 跳转 Agents 页查看最新代次 run#2 并执行 Kill
      await page.locator('[data-rail-section="agents"]').click();
      await page.locator("table.data-table tbody tr").first().click();
      await expect(drawer).toBeVisible();
      await expect(drawer).toContainText("run#2");

      await drawer.getByRole("button", { name: "Kill", exact: true }).click();
      const killModal = page.locator('[data-nerv-modal="true"]');
      await expect(killModal).toBeVisible();
      const expectedTail = (await killModal.locator(".modal-expected-code").innerText()).trim();
      await killModal.locator('[data-modal-field="confirmText"]').fill(expectedTail);
      await killModal.locator('[data-modal-action="confirm"]').click();
      await expect(killModal).toBeHidden();

      // 断言 Agents 列表实时变为 DEAD
      await expect(page.locator("table.data-table tbody")).toContainText("DEAD");

      // 回到对话页：立即触发「无存活 Agent 阻断横幅 + + 拉起 Agent 按钮」，且发送按钮禁用
      await page.locator('[data-rail-section="chat"]').click();
      const noAliveBanner = page.locator('[data-chat-no-alive-banner="true"]');
      await expect(noAliveBanner).toBeVisible();
      await expect(noAliveBanner).toContainText("当前项目暂无存活 Agent");
      await expect(sendBtn).toBeDisabled();

      // 点击「+ 拉起 Agent」拉起新 Agent 后恢复正常对话
      await page.locator('[data-chat-action="banner-spawn-agent"]').click();
      await expect(drawer).toBeVisible();
      await expect(drawer.locator(".drawer-title")).toContainText("拉起 Agent");
      await expect
        .poll(async () =>
          drawer
            .locator('[data-launch-field="harness"] option')
            .evaluateAll((os) => os.map((o) => o.value)),
        )
        .toContain("sdk");
      await drawer.locator('[data-launch-field="harness"]').selectOption("sdk");
      await drawer.locator('[data-spawn-field="name"]').fill("worker-revived");
      await drawer.locator('[data-spawn-action="submit"]').click();
      await expect(drawer).toBeHidden();

      await expect(noAliveBanner).toHaveCount(0);
      await expect(sendBtn).toBeEnabled();
      const revivedToken = "重拉恢复对话验证-F6";
      await composer.fill(revivedToken);
      await sendBtn.click();
      await expect(msgList).toContainText(`自动回板回复：${revivedToken}`, { timeout: 20_000 });

      // ==================== 场景 7：急停（Emergency STOP）锁死与显式恢复 ====================
      await page.locator(".chat-header button.btn-danger", { hasText: "STOP" }).click();
      const stopModal = page.locator('.modal-backdrop:not(.hidden)');
      await expect(stopModal).toContainText("EMERGENCY STOP SAFETY GATE");
      await stopModal.locator('input[placeholder*="STOP"]').fill("STOP");
      await stopModal.getByRole("button", { name: "输入确认" }).click();
      await expect(stopModal).toContainText("STOPPED", { timeout: 20_000 });
      await stopModal.getByRole("button", { name: "关闭" }).click();

      // 对话页出现双急停锁死横幅且输入框与发送按钮禁用
      await expect(page.locator('[data-chat-stop-banner="top"]')).toBeVisible();
      await expect(page.locator('[data-chat-stop-banner="composer"]')).toBeVisible();
      await expect(composer).toBeDisabled();
      await expect(sendBtn).toBeDisabled();
      await saveCoreScreenshot(page, "04-chat-emergency-stop-locked.png");

      // 总览卡片出现 STOPPED 状态徽标
      await page.locator('[data-rail-section="overview"]').click();
      await expect(page.locator(`[data-swarm-stop-badge="${swarmId}"]`)).toContainText("STOPPED");

      // 返回对话页点击「申请恢复运行」解除锁死（急停会真实终止原 Agent 进程，恢复后解除急停锁并允许重新拉起 Agent 恢复对话）
      await page.locator(`[data-swarm-display-name="${swarmId}"]`).click();
      await expect(page.locator('[data-chat-action="spawn-agent"]')).toBeDisabled();
      await page.locator('[data-chat-action="resume-stop"]').click();
      await expect(page.locator('[data-chat-stop-banner="top"]')).toHaveCount(0, {
        timeout: 20_000,
      });
      await expect(composer).toBeEnabled();
      await expect(page.locator('[data-chat-action="spawn-agent"]')).toBeEnabled();

      // 急停已真实终止原受管 Agent，解停后立即出现无存活引导横幅；点击拉起新 Agent 后彻底恢复实时收发
      await expect(noAliveBanner).toBeVisible();
      await page.locator('[data-chat-action="banner-spawn-agent"]').click();
      await expect(drawer).toBeVisible();
      await expect
        .poll(async () =>
          drawer
            .locator('[data-launch-field="harness"] option')
            .evaluateAll((os) => os.map((o) => o.value)),
        )
        .toContain("sdk");
      await drawer.locator('[data-launch-field="harness"]').selectOption("sdk");
      await drawer.locator('[data-spawn-field="name"]').fill("worker-resumed");
      await drawer.locator('[data-spawn-action="submit"]').click();
      await expect(drawer).toBeHidden();
      await expect(noAliveBanner).toHaveCount(0);
      await expect(sendBtn).toBeEnabled();

      const afterResumeToken = "急停恢复后验证-G7";
      await composer.fill(afterResumeToken);
      await sendBtn.click();
      await expect(msgList).toContainText(`自动回板回复：${afterResumeToken}`, { timeout: 20_000 });

      await guard.assertClean("场景 4–7 完整生命周期");
    } finally {
      await context.close();
    }
  });
});
