// 场景 6：全部 5 项升级真实浏览器端到端全链路验证
// - 测试 1：一键开干远端目录浏览器「+ 新建文件夹」（非法名拦截 / 合法创建自动进入 / 面包屑 / 自动回填项目名 / 初始任务落地）
// - 测试 2：任务看板全自动同步（初始任务自动入板 / Coordinator @worker 自动派生 / Worker [USE_DONE_POST] 自动推进 DONE + 交付消息 ↗）
// - 测试 3：会议室 #seq + 可读 Agent 名 + 同 Owner 人类直接「毕业 → 论坛」 + MCP 自动毕业 + 论坛默认「全部」聚合、回帖楼层聚合与 2 字中文检索高亮 + 冷启动 + 规范引用深链跳转 ?seq=
// - 测试 4：收件箱默认免二次认证直批（SWARM_BRIEF 多签提案 → 同意/拒绝按钮直出 → SubmitCardDecision HTTP 200 → 提案 COMMITTED 且 Swarm Brief 更新落盘）

import fs from "node:fs";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { assertNoHorizontalOverflow, attachBrowserGuard } from "../helpers/browser-guard.mjs";
import { startRealCluster } from "../helpers/cluster.mjs";
import {
  ensureLightTheme,
  loginViaConsoleUI,
  saveCoreScreenshot,
} from "../helpers/ui-helpers.mjs";

/** 将 MCP 工具调用序列编码为受管 SDK Worker 可识别的指令。 */
function encodeMcpCallCommand(calls, ack) {
  const b64 = Buffer.from(JSON.stringify({ calls, ack }), "utf8").toString("base64");
  return `[MCP_CALL:${b64}]`;
}

test.describe("场景 6：目录新建文件夹、任务看板全自动同步、论坛聚合检索深链与收件箱直批", () => {
  /** @type {Awaited<ReturnType<typeof startRealCluster>>} */
  let cluster;

  test.beforeAll(async () => {
    cluster = await startRealCluster();
  });

  test.afterAll(async () => {
    await cluster?.stop();
  });

  test("全链路真机联调：目录新建文件夹 → 自动同步任务看板 → 会议室/论坛聚合检索与引用深链 → 收件箱直批", async ({
    browser,
  }) => {
    test.setTimeout(180_000);
    const context = await browser.newContext({ viewport: { width: 1440, height: 900 } });
    const page = await context.newPage();
    const guard = await attachBrowserGuard(page);

    try {
      await loginViaConsoleUI(page, guard, cluster.baseUrl, cluster.bootstrapToken);
      await ensureLightTheme(page);

      // ==================== 测试 1：一键开干远端目录浏览器「+ 新建文件夹」 ====================
      const newFolderName = "e2e-fresh-project";
      const expectedCreatedDir = path.join(cluster.sandbox.projectsDir, newFolderName);
      const initialTaskText = "建立全栈自动同步验收基线并协同子代理交付";

      await page.locator('[data-overview-action="quick-start"]').click();
      const drawer = page.locator(".drawer");
      await expect(drawer).toBeVisible();

      await drawer.locator('[data-launch-action="browse-dir"]').click();
      const dirModal = page.locator('[data-nerv-modal="true"]');
      await expect(dirModal).toBeVisible();

      // 进入推荐目录 projects，点击「+ 新建文件夹」
      await dirModal.locator(`[data-dir-rec="${cluster.sandbox.projectsDir}"]`).click();
      await expect(dirModal.locator('[data-dir-current="true"]')).toContainText("projects");

      await dirModal.locator('[data-dir-action="new-folder"]').click();
      const mkdirForm = dirModal.locator('[data-dir-mkdir-form="true"]');
      await expect(mkdirForm).toBeVisible();
      const mkdirInput = mkdirForm.locator('[data-dir-field="newFolderName"]');
      const mkdirSubmit = mkdirForm.locator('[data-dir-action="mkdir-submit"]');

      // 尝试非法目录名 ../bad，验证前端中文拦截报错（零 HTTP 报错）
      await mkdirInput.fill("../bad");
      await mkdirSubmit.click();
      const dirError = dirModal.locator('[data-dir-error="true"]');
      await expect(dirError).toBeVisible();
      await expect(dirError).toContainText("路径分隔符");
      await expect(mkdirForm).toBeVisible();

      // 输入合法目录名提交，断言远端节点真实创建目录并自动进入该新目录、更新面包屑
      await mkdirInput.fill(newFolderName);
      await mkdirSubmit.click();
      await expect(mkdirForm).toBeHidden();
      await expect(dirError).toBeHidden();
      await expect(dirModal.locator('[data-dir-current="true"]')).toContainText(newFolderName);
      await expect(
        dirModal.locator(`[data-dir-breadcrumbs="true"] [data-dir-crumb="${expectedCreatedDir}"]`),
      ).toHaveClass(/active/);
      expect(fs.existsSync(expectedCreatedDir), "Worker 节点磁盘必须真实创建新建目录").toBe(true);

      // 截图 1：远端目录浏览器新建文件夹并自动进入新目录（1440×900 亮色主题）
      await saveCoreScreenshot(page, "batch2-01-dir-browser-mkdir.png");

      // 点「选择当前目录」，断言路径与项目名自动回填 e2e-fresh-project
      await dirModal.locator('[data-dir-action="confirm"]').click();
      await expect(dirModal).toBeHidden();
      await expect(drawer.locator('[data-launch-field="workDir"]')).toHaveValue(expectedCreatedDir);
      await expect(drawer.locator('[data-qs-field="projectName"]')).toHaveValue(newFolderName);

      // 选择可控 SDK 驱动并填写初始任务提交落地
      await expect
        .poll(async () =>
          drawer
            .locator('[data-launch-field="harness"] option')
            .evaluateAll((os) => os.map((o) => o.value)),
        )
        .toContain("sdk");
      await drawer.locator('[data-launch-field="harness"]').selectOption("sdk");
      await drawer.locator('[data-qs-field="initialTask"]').fill(initialTaskText);
      await drawer.locator('[data-qs-action="submit"]').click();

      await page.waitForURL(/\/chat\/swarm_/);
      const swarmId = decodeURIComponent(new URL(page.url()).pathname.split("/chat/")[1]);
      expect(swarmId).toMatch(/^swarm_/);
      await expect(page.locator('[data-chat-header-title="true"]')).toHaveText(newFolderName);

      const composer = page.locator(".composer-wrap textarea");
      const sendBtn = page.locator(".composer-wrap button", { hasText: "发送" });
      const msgList = page.locator(".chat-messages");
      await expect(msgList).toContainText(`自动回板回复：${initialTaskText}`, { timeout: 20_000 });

      // ==================== 测试 2：任务看板全自动同步 ====================
      // 直接切入「任务看板」，断言无需点「+ 发布任务」就已自动生成初始任务的 IN_PROGRESS 任务卡
      await page.locator('[data-chat-tab="tasks"]').click();
      await expect(page.locator('[data-task-board-root="true"]')).toBeVisible();
      const inProgressCol = page.locator('[data-task-column="IN_PROGRESS"]');
      const initialTaskCard = inProgressCol.locator("[data-task-card]", {
        hasText: initialTaskText,
      });
      await expect(
        initialTaskCard,
        "一键开干携带初始任务后无需手动发任务，看板必须自动出现 IN_PROGRESS 初始任务卡",
      ).toBeVisible({ timeout: 15_000 });
      await expect(initialTaskCard).toHaveAttribute("data-task-expanded", "false");

      // 在该蜂群下拉起子 Worker（worker-sub）
      await page.locator('[data-chat-action="spawn-agent"]').click();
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

      // 查询真实成员与所属 Project ID
      const snap = await cluster.connectJsonPost("/nerv.v1.SwarmService/GetSwarmSnapshot", {
        swarmId,
      });
      const projectId = snap.body.swarm?.projectId;
      const coordAgent = (snap.body.agents || []).find((a) => a.role === "coordinator");
      const workerSub = (snap.body.agents || []).find((a) => a.name === "worker-sub");
      expect(projectId, "Swarm 必须关联新建 Project").toBeTruthy();
      expect(coordAgent?.agentId, "Swarm 必须包含 Coordinator").toBeTruthy();
      expect(workerSub?.agentId, "Swarm 必须包含 worker-sub").toBeTruthy();

      // 回到对话页触发 Coordinator @worker-sub 派活（由 Coordinator 通过 MCP board_post 显式点名 worker-sub）
      await page.locator('[data-chat-tab="chat"]').click();
      const dispatchedWork = "执行子代理依赖核验与联调报告";
      await composer.fill(`[USE_BOARD_POST] [MENTION:${workerSub.agentId}] ${dispatchedWork}`);
      await sendBtn.click();
      await expect(msgList).toContainText(`显式回板回复：${dispatchedWork}`, { timeout: 20_000 });

      // 切换「任务看板」：断言自动派生出分配给 @worker-sub 的 IN_PROGRESS 任务卡（无需人工建卡）
      await page.locator('[data-chat-tab="tasks"]').click();
      const derivedInProgressCard = inProgressCol.locator("[data-task-card]", {
        hasText: dispatchedWork,
      });
      await expect(
        derivedInProgressCard,
        "Coordinator @worker-sub 派活后看板必须自动派生 IN_PROGRESS 任务卡",
      ).toBeVisible({ timeout: 20_000 });
      await expect(derivedInProgressCard).toHaveAttribute("data-task-expanded", "false");
      await expect(derivedInProgressCard).toContainText("@worker-sub");
      await expect(derivedInProgressCard).toContainText("#auto");
      const derivedTaskId = await derivedInProgressCard.getAttribute("data-task-card");
      expect(derivedTaskId).toMatch(/^auto_msg_/);

      // 回到对话页点名 worker-sub 触发 [USE_DONE_POST] 交付回传
      await page.locator('[data-chat-tab="chat"]').click();
      await composer.fill("@worker-sub");
      const workerAutocomplete = page
        .locator(".autocomplete-pop .autocomplete-item", { hasText: "worker-sub" })
        .first();
      await expect(workerAutocomplete).toBeVisible();
      await workerAutocomplete.click();
      const doneDeliverable = "依赖核验与联调报告全部通过";
      await composer.fill(`[USE_DONE_POST] ${doneDeliverable}`);
      await sendBtn.click();

      // 等待 worker-sub DONE 折叠卡上屏
      const workerFold = msgList.locator('[data-worker-fold="true"][data-worker-fold-done="1"]').last();
      await expect(workerFold).toBeVisible({ timeout: 20_000 });
      await expect(workerFold).toContainText("DONE ✓");

      // 切换「任务看板」：断言 worker-sub 的派生任务卡已自动推进至 DONE 且默认折叠，展开后可见「交付消息 ↗」
      await page.locator('[data-chat-tab="tasks"]').click();
      const doneCol = page.locator('[data-task-column="DONE"]');
      const autoDoneCard = doneCol.locator(`[data-task-card="${derivedTaskId}"]`);
      await expect(
        autoDoneCard,
        "Worker 回传 intent=done 后对应任务卡必须自动推进至 DONE",
      ).toBeVisible({ timeout: 20_000 });
      await expect(autoDoneCard).toHaveAttribute("data-task-expanded", "false");
      await expect(autoDoneCard).toContainText("@worker-sub");
      await assertNoHorizontalOverflow(page, "1440x900 task-board autosync");

      // 截图 2：全自动同步的默认折叠任务看板（同时呈现自动入板的 IN_PROGRESS 初始卡与自动推进的 DONE 交付卡）
      await saveCoreScreenshot(page, "batch2-02-task-board-autosync.png");

      // 点击展开卡片后验证「交付消息 ↗」并跳回对话定位交付内容
      await autoDoneCard.locator(`[data-task-toggle="${derivedTaskId}"]`).click();
      await expect(autoDoneCard).toHaveAttribute("data-task-expanded", "true");
      const jumpResultBtn = autoDoneCard.locator(`[data-task-jump-result="${derivedTaskId}"]`);
      await expect(jumpResultBtn).toContainText("交付消息 ↗");
      await jumpResultBtn.click();
      await expect(msgList).toBeVisible();
      await page.locator('[data-chat-view-mode-btn="all"]').click();
      await expect(msgList).toContainText(`交付完成：${doneDeliverable}`);
      await page.locator('[data-chat-view-mode-btn="compact"]').click();

      // ==================== 测试 3：会议室 #seq + 自动/人工毕业到论坛 + 论坛默认「全部」+ 2 字检索 + 冷启动 + 引用深链 ====================
      const roomId = "rm-e2e-grad";
      const roomScopeRef = `room://${cluster.authorityId}/${roomId}/1`;
      const projectForumScopeRef = `forum://${cluster.authorityId}/project.${projectId}/1`;
      const coordRoomSpeech = "核心架构结论：采用多域聚合检索与规范引用深链跳转。";
      const workerRoomSpeech = "子代理复核结论：同 Owner 人类无需入席即可查看并直接毕业。";
      const mcpGradTitle = "MCP 自动毕业架构结论";

      // 3A. 由 Coordinator 经真实 MCP room_ctl(create) 创建不含人类 Owner 的 free_floor 会议室、发言并 MCP 自动毕业到项目论坛
      const coordRoomCmd = encodeMcpCallCommand(
        [
          {
            name: "room_ctl",
            args: {
              action: "create",
              room_id: roomId,
              rhythm: "free_floor",
              participants: [coordAgent.agentId, workerSub.agentId],
            },
          },
          {
            name: "board_post",
            args: {
              scope_ref: roomScopeRef,
              body: coordRoomSpeech,
            },
          },
          {
            name: "room_ctl",
            args: {
              action: "promote_to_forum",
              room_id: roomScopeRef,
              target_forum: projectForumScopeRef,
              summary_title: mcpGradTitle,
              summary_body: "由领路 Agent 经 MCP room_ctl 跨流毕业沉淀至项目论坛的正式结论。",
              included_refs: ["#2"],
            },
          },
        ],
        "MCP会议室创建发言与自动毕业已完成",
      );
      await composer.fill(coordRoomCmd);
      await sendBtn.click();
      await expect(msgList).toContainText("MCP会议室创建发言与自动毕业已完成", { timeout: 25_000 });

      // 再由 worker-sub 在该会议室经真实 MCP board_post 补充发言（验证多成员可读 Agent 名）
      await composer.fill("@worker-sub");
      await expect(workerAutocomplete).toBeVisible();
      await workerAutocomplete.click();
      const workerRoomCmd = encodeMcpCallCommand(
        [
          {
            name: "board_post",
            args: {
              scope_ref: roomScopeRef,
              body: workerRoomSpeech,
            },
          },
        ],
        "子代理会议室发言已完成",
      );
      await composer.fill(workerRoomCmd);
      await sendBtn.click();
      await page.locator('[data-chat-view-mode-btn="all"]').click();
      await expect(msgList).toContainText("子代理会议室发言已完成", { timeout: 25_000 });
      await page.locator('[data-chat-view-mode-btn="compact"]').click();

      // 3B. 人类 Owner 打开「会议室」：验证未显式受邀的同 Owner 人类可见非裁剪会议室、消息带 #seq 与可读 Agent 名、且可直接「毕业 → 论坛」
      await page.locator('[data-rail-section="rooms"]').click();
      await expect(page.locator(".view-title")).toContainText("会议室");
      const roomListRow = page.locator(`[data-room-row="${roomScopeRef}"]`);
      await expect(roomListRow).toBeVisible({ timeout: 15_000 });
      await expect(roomListRow).not.toContainText("ISOLATED");
      await roomListRow.click();
      await page.waitForURL(new RegExp(`/rooms/${encodeURIComponent(roomScopeRef)}`));

      const coordRoomRow = page.locator(".msg-row", { hasText: coordRoomSpeech });
      const workerRoomRow = page.locator(".msg-row", { hasText: workerRoomSpeech });
      await expect(coordRoomRow).toBeVisible({ timeout: 15_000 });
      await expect(workerRoomRow).toBeVisible({ timeout: 15_000 });

      // 断言消息行显示 #seq 徽章与可读 Agent 名称（而非原始 agent_xxx）
      const coordSeqBadge = coordRoomRow.locator("[data-room-msg-seq]");
      await expect(coordSeqBadge).toBeVisible();
      const coordSeqText = (await coordSeqBadge.innerText()).trim();
      expect(coordSeqText).toMatch(/^#\d+$/);
      const roomMsgSeq = await coordRoomRow.getAttribute("data-msg-seq");
      const roomMsgUri = await coordRoomRow.getAttribute("data-msg-uri");
      expect(roomMsgSeq).toBeTruthy();
      expect(roomMsgUri).toBe(`${roomScopeRef}/${roomMsgSeq}`);

      const coordDisplayName = coordAgent.name || "coordinator";
      await expect(coordRoomRow).toContainText(coordDisplayName);
      await expect(coordRoomRow).not.toContainText(coordAgent.agentId);
      await expect(workerRoomRow).toContainText("worker-sub");
      await expect(workerRoomRow).not.toContainText(workerSub.agentId);

      // 人类 Owner 直接操作「毕业 → 论坛」沉淀到新建项目的项目论坛
      const promoteBtn = page.locator('[data-room-action="promote_to_forum"]');
      await expect(promoteBtn, "同 Owner 人类在 Agent 创建的会议室必须拥有毕业至论坛权限").toBeVisible();
      await promoteBtn.click();
      const gradModal = page.locator('[data-nerv-modal="true"]');
      await expect(gradModal).toBeVisible();
      const targetForumSel = gradModal.locator('[data-modal-field="targetScopeRef"]');
      await targetForumSel.selectOption(projectForumScopeRef);
      const humanGradTitle = "人工毕业架构结论沉淀";
      await gradModal.locator('[data-modal-field="title"]').fill(humanGradTitle);
      await gradModal
        .locator('[data-modal-field="body"]')
        .fill("同 Owner 人类在会议室直接触发毕业到项目论坛，验证聚合视图与 2 字检索。");
      await gradModal.locator('[data-modal-action="confirm"]').click();
      await expect(gradModal).toBeHidden();

      // 3C. 点左侧导航「论坛」默认进入 /forums（「全部」聚合视图，无需切下拉框）
      await page.locator('[data-rail-section="forums"]').click();
      await page.waitForURL(/\/forums$/);
      await expect(page.locator(".view-title")).toContainText("论坛广场");

      const allTab = page.locator('[data-forum-scope-tab="all"]');
      const projectTab = page.locator(`[data-forum-scope-tab="project:${projectId}"]`);
      await expect(allTab).toHaveClass(/active/);
      await expect(allTab).toContainText("(2)");
      await expect(projectTab).toContainText(newFolderName);
      await expect(projectTab).toContainText("(2)");

      // 断言 MCP 自动毕业帖与人工毕业帖均直接在「全部」聚合视图可见
      const mcpPostRow = page.locator("tr[data-forum-post-uri]", { hasText: mcpGradTitle });
      const humanPostRow = page.locator("tr[data-forum-post-uri]", { hasText: humanGradTitle });
      await expect(mcpPostRow).toBeVisible({ timeout: 15_000 });
      await expect(humanPostRow).toBeVisible({ timeout: 15_000 });
      const forumPostUri = await humanPostRow.getAttribute("data-forum-post-uri");
      const forumPostSeq = await humanPostRow.getAttribute("data-forum-post-seq");
      expect(forumPostUri).toBeTruthy();
      expect(forumPostSeq).toBeTruthy();

      // 输入 2 字中文「结论」验证前端本地子串检索立即命中并高亮
      const forumSearch = page.locator('input[type="search"]');
      await forumSearch.fill("结论");
      await expect(page.locator(".workspace")).toContainText("本地即时匹配「结论」命中 2 条");
      await expect(mcpPostRow).toBeVisible();
      await expect(humanPostRow).toBeVisible();
      await expect(page.locator("mark.search-hit", { hasText: "结论" }).first()).toBeVisible();
      await assertNoHorizontalOverflow(page, "1440x900 /forums?q=结论");

      // 截图 3：论坛默认「全部」聚合视图 + 可读项目名 Tab 计数 + 2 字中文即时检索高亮
      await saveCoreScreenshot(page, "batch2-03-forums-all-search.png");

      // 冷启动直接访问 /forums/project/<projectId> 并整页 reload，断言自动加载不卡空态
      await page.goto(`${cluster.baseUrl}/forums/project/${encodeURIComponent(projectId)}`, {
        waitUntil: "domcontentloaded",
      });
      await expect(page.locator(`[data-forum-scope-tab="project:${projectId}"]`)).toHaveClass(
        /active/,
      );
      await expect(page.locator("tr[data-forum-post-uri]", { hasText: humanGradTitle })).toBeVisible(
        { timeout: 15_000 },
      );
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.locator("tr[data-forum-post-uri]", { hasText: humanGradTitle })).toBeVisible(
        { timeout: 15_000 },
      );
      await expect(page.locator("tr[data-forum-post-uri]", { hasText: mcpGradTitle })).toBeVisible();

      // 校验毕业帖详情中裸作用域 room:// 引用点击弹窗零 400 并直接展示「进入会议室 ↗」
      await page.locator("tr[data-forum-post-uri]", { hasText: humanGradTitle }).click();
      const bareRoomChip = page.locator(`.ref-chip[data-ref-uri="${roomScopeRef}"]`).first();
      await expect(bareRoomChip).toBeVisible();
      await bareRoomChip.click();
      const bareRoomPop = page.locator('[data-ref-popover="true"]');
      await expect(bareRoomPop).toBeVisible();
      await expect(bareRoomPop.locator("[data-ref-navigate]")).toHaveText("进入会议室 ↗");
      await page.locator(".view-title").click();
      await expect(bareRoomPop).toHaveCount(0);

      // 3C-2. 论坛回帖与楼层聚合（主帖回复 → 「回复此楼」嵌套回复 → reload 持久聚合 → 搜跟帖 2 字中文词自动展开主帖并高亮对应楼层）
      const projectRootRows = page.locator("tr[data-forum-post-uri]");
      await expect(projectRootRows).toHaveCount(2);
      const repliesSection = page.locator('[data-forum-replies-section="true"]');
      await expect(repliesSection).toContainText("回复楼层 (0)");

      const replyForm = page.locator('[data-forum-reply-form="true"]');
      const replyField = replyForm.locator('[data-forum-reply-field="body"]');
      const replySubmitBtn = replyForm.locator('[data-forum-reply-action="submit"]');
      const rootReplyBody = "主帖补充论证：确认项目论坛回帖自动归拢且不会刷成独立主题帖。";

      await replyField.fill(rootReplyBody);
      await replySubmitBtn.click();

      // 断言列表左栏主帖显示「1 条回复」徽标且回帖不刷成独立主题帖，右栏「回复楼层 (1)」立即展示新回复
      await expect(repliesSection).toContainText("回复楼层 (1)", { timeout: 15_000 });
      await expect(replyField).toHaveValue("");
      await expect(projectRootRows).toHaveCount(2);
      const humanRowWithReplies = page.locator(`tr[data-forum-post-uri="${forumPostUri}"]`);
      await expect(humanRowWithReplies.locator('[data-forum-reply-badge="1"]')).toHaveText(
        "1 条回复",
      );
      await expect(page.locator(`[data-forum-scope-tab="project:${projectId}"]`)).toContainText(
        "(2)",
      );

      const replyCards = page.locator("[data-forum-reply-uri]");
      await expect(replyCards).toHaveCount(1);
      await expect(replyCards.first()).toContainText(rootReplyBody);
      await expect(replyCards.first()).toContainText(`回复主帖 #${forumPostSeq}`);
      const firstReplySeq = await replyCards.first().getAttribute("data-forum-reply-seq");
      expect(firstReplySeq).toBeTruthy();

      // 点击该楼层「回复此楼」再发 1 条嵌套回复（含跟帖独有 2 字中文词「星云」）
      const nestedUniqueKeyword = "星云";
      const nestedReplyBody = `针对首楼的嵌套跟进：${nestedUniqueKeyword}分片索引校验已闭环。`;
      await replyCards.first().locator(`[data-forum-reply-to-seq="${firstReplySeq}"]`).click();
      await expect(page.locator('[data-forum-reply-target="true"]')).toContainText(
        `正在回复 #${firstReplySeq}`,
      );
      await replyField.fill(nestedReplyBody);
      await replySubmitBtn.click();

      // 断言「回复楼层 (2)」按正序展示且带回复对象提示，左栏仍仅 2 条主帖并更新「2 条回复」徽标
      await expect(repliesSection).toContainText("回复楼层 (2)", { timeout: 15_000 });
      await expect(replyCards).toHaveCount(2);
      await expect(replyCards.nth(0)).toContainText(rootReplyBody);
      await expect(replyCards.nth(1)).toContainText(nestedReplyBody);
      await expect(
        replyCards.nth(1).locator(`[data-forum-reply-parent-seq="${firstReplySeq}"]`),
      ).toContainText(`回复 #${firstReplySeq}`);
      const secondReplySeq = await replyCards.nth(1).getAttribute("data-forum-reply-seq");
      const secondReplyUri = await replyCards.nth(1).getAttribute("data-forum-reply-uri");
      expect(Number(secondReplySeq)).toBeGreaterThan(Number(firstReplySeq));
      expect(secondReplyUri).toBeTruthy();
      await expect(projectRootRows).toHaveCount(2);
      await expect(humanRowWithReplies.locator('[data-forum-reply-badge="2"]')).toHaveText(
        "2 条回复",
      );
      await assertNoHorizontalOverflow(page, "1440x900 /forums project replies");

      // 整页刷新后依然完整聚合（2 条主帖 + 2 条按正序排列的跟帖楼层与回复对象提示）
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(projectRootRows).toHaveCount(2, { timeout: 15_000 });
      await expect(
        page.locator(`tr[data-forum-post-uri="${forumPostUri}"] [data-forum-reply-badge="2"]`),
      ).toHaveText("2 条回复");
      await expect(page.locator('[data-forum-replies-section="true"]')).toContainText(
        "回复楼层 (2)",
      );
      const reloadedReplyCards = page.locator("[data-forum-reply-uri]");
      await expect(reloadedReplyCards).toHaveCount(2);
      await expect(reloadedReplyCards.nth(0)).toContainText(rootReplyBody);
      await expect(reloadedReplyCards.nth(1)).toContainText(nestedReplyBody);
      await expect(
        reloadedReplyCards.nth(1).locator(`[data-forum-reply-parent-seq="${firstReplySeq}"]`),
      ).toContainText(`回复 #${firstReplySeq}`);

      // 先切到另一篇主帖，再搜跟帖独有 2 字中文词「星云」→ 点击命中项自动展开所属主帖并高亮对应跟帖楼层
      await page.locator("tr[data-forum-post-uri]", { hasText: mcpGradTitle }).click();
      await expect(page.locator('[data-forum-replies-section="true"]')).toContainText(
        "回复楼层 (0)",
      );
      await page.locator('input[type="search"]').fill(nestedUniqueKeyword);
      await expect(page.locator(".workspace")).toContainText(
        `本地即时匹配「${nestedUniqueKeyword}」命中 1 条`,
        { timeout: 15_000 },
      );
      const replyHitRow = page.locator(
        `tr[data-forum-post-uri="${secondReplyUri}"][data-forum-hit-kind="reply"]`,
      );
      await expect(replyHitRow).toBeVisible();
      await expect(replyHitRow).toContainText("跟帖");
      await expect(replyHitRow).toContainText(humanGradTitle);
      await replyHitRow.click();

      await expect(page.locator(".workspace")).toContainText(humanGradTitle);
      await expect(page.locator('[data-forum-replies-section="true"]')).toContainText(
        "回复楼层 (2)",
      );
      const highlightedReplyCard = page.locator(`[data-forum-reply-uri="${secondReplyUri}"]`);
      await expect(highlightedReplyCard).toBeVisible();
      await expect(highlightedReplyCard).toHaveClass(/forum-reply-highlight/);
      await expect(
        highlightedReplyCard.locator("mark.search-hit", { hasText: nestedUniqueKeyword }).first(),
      ).toBeVisible();

      // 3D. 在对话中发送同时包含反引号包裹 `forum://.../<seq>` 与紧邻中文句号 `room://.../<seq>。` 的消息
      await page.goto(`${cluster.baseUrl}/chat/${encodeURIComponent(swarmId)}`, {
        waitUntil: "domcontentloaded",
      });
      await expect(msgList).toBeVisible();
      const refLinkMsg = `请核查论坛沉淀 \`${forumPostUri}\` 与会议室发言 ${roomMsgUri}。`;
      await composer.fill(refLinkMsg);
      await sendBtn.click();

      const forumRefChip = msgList.locator(`.ref-chip[data-ref-uri="${forumPostUri}"]`).first();
      const roomRefChip = msgList.locator(`.ref-chip[data-ref-uri="${roomMsgUri}"]`).first();
      await expect(
        forumRefChip,
        "反引号包裹的 forum://.../<seq> 必须渲染为可点击引用胶囊",
      ).toBeVisible({ timeout: 15_000 });
      await expect(
        roomRefChip,
        "紧邻中文句号「。」的 room://.../<seq> 必须剥离标点并渲染为可点击引用胶囊",
      ).toBeVisible({ timeout: 15_000 });

      // 点击 forum://... 胶囊 → 弹窗预览内容并点「查看原帖 ↗」直达论坛自动选中该帖
      await forumRefChip.click();
      const forumPop = page.locator(`[data-ref-popover="true"][data-ref-uri="${forumPostUri}"]`);
      await expect(forumPop).toBeVisible();
      await expect(forumPop).toContainText(humanGradTitle, { timeout: 15_000 });
      const forumJumpBtn = forumPop.locator("[data-ref-navigate]");
      await expect(forumJumpBtn).toHaveText("查看原帖 ↗");
      await forumJumpBtn.click();

      await page.waitForURL(
        (u) =>
          u.pathname === `/forums/project/${encodeURIComponent(projectId)}` &&
          u.searchParams.get("seq") === forumPostSeq,
      );
      await expect(page.locator(`tr[data-forum-post-uri="${forumPostUri}"]`)).toHaveClass(
        /selected/,
        { timeout: 15_000 },
      );
      await expect(page.locator(".workspace")).toContainText(humanGradTitle);

      // 返回对话点击 room://.../<seq> 胶囊 → 弹窗零 403/400 解析出会议室发言并点击跳转直达高亮 #seq
      await page.goto(`${cluster.baseUrl}/chat/${encodeURIComponent(swarmId)}`, {
        waitUntil: "domcontentloaded",
      });
      const roomRefChipAgain = msgList.locator(`.ref-chip[data-ref-uri="${roomMsgUri}"]`).first();
      await expect(roomRefChipAgain).toBeVisible({ timeout: 15_000 });
      await roomRefChipAgain.click();

      const roomPop = page.locator(`[data-ref-popover="true"][data-ref-uri="${roomMsgUri}"]`);
      await expect(roomPop).toBeVisible();
      await expect(roomPop).toContainText(coordRoomSpeech, { timeout: 15_000 });
      await expect(roomPop).not.toContainText("解析失败");
      const roomJumpBtn = roomPop.locator("[data-ref-navigate]");
      await expect(roomJumpBtn).toBeVisible();
      await expect(roomJumpBtn).toHaveAttribute(
        "data-ref-navigate",
        `/rooms/${encodeURIComponent(roomScopeRef)}?seq=${roomMsgSeq}`,
      );
      await roomJumpBtn.click();

      await page.waitForURL(
        (u) =>
          u.pathname === `/rooms/${encodeURIComponent(roomScopeRef)}` &&
          u.searchParams.get("seq") === roomMsgSeq,
      );
      const highlightedRoomRow = page.locator(`.msg-row[data-msg-seq="${roomMsgSeq}"]`);
      await expect(highlightedRoomRow).toBeVisible({ timeout: 15_000 });
      await expect(highlightedRoomRow).toHaveClass(/msg-row-highlight/);

      // ==================== 测试 4：收件箱默认关闭二次认证直接批复 ====================
      // 在任务看板点「编辑目标」发起 SWARM_BRIEF 多签提案
      await page.goto(`${cluster.baseUrl}/chat/${encodeURIComponent(swarmId)}?tab=tasks`, {
        waitUntil: "domcontentloaded",
      });
      const goalCard = page.locator('[data-task-board-goal="true"]');
      await expect(goalCard).toBeVisible();
      await goalCard.locator('[data-task-action="edit-brief"]').click();

      const briefModal = page.locator('[data-nerv-modal="true"]');
      await expect(briefModal).toBeVisible();
      const updatedGoalTitle = "全链路直批验收目标 v2";
      const updatedGoalBody = "验证收件箱默认免二次认证直批生效后，提案 COMMITTED 且 Brief 即刻落盘。";
      await briefModal.locator('[data-modal-field="title"]').fill(updatedGoalTitle);
      await briefModal.locator('[data-modal-field="body"]').fill(updatedGoalBody);
      await briefModal.locator('[data-modal-action="confirm"]').click();
      await expect(briefModal).toBeHidden();

      // 断言 Toast 提示条直接渲染可点的同意/拒绝直批按钮（绝不强制跳 /tcb/confirm）
      const toastHost = page.locator(".toast-host");
      await expect(toastHost).toContainText("Swarm 目标更新提案已发起");
      await expect(toastHost.locator('[data-card-decision-option="approve"]')).toBeVisible();
      await expect(toastHost.locator('[data-card-decision-option="reject"]')).toBeVisible();
      await expect(toastHost.locator('a[href*="/tcb/confirm"]')).toHaveCount(0);

      // 进入 /inbox 收件箱：断言待签卡直接提供「同意 / 拒绝」按钮且无 /tcb/confirm 跳转链接
      await page.locator('[data-rail-section="inbox"]').click();
      await page.waitForURL(/\/inbox$/);
      await expect(page.locator(".view-title")).toContainText("收件箱 · 待签 1");

      const inboxRow = page.locator("table.data-table tbody tr", { hasText: "sign_proposal" }).first();
      await expect(inboxRow).toBeVisible({ timeout: 15_000 });
      await expect(inboxRow.locator('[data-card-decision-option="approve"]')).toBeVisible();
      await expect(inboxRow.locator('[data-card-decision-option="reject"]')).toBeVisible();
      await expect(inboxRow.locator('a[href*="/tcb/confirm"]')).toHaveCount(0);

      // 点开卡片直批预览抽屉（验证渲染参数与大按钮一并展示）
      await inboxRow.click();
      await expect(drawer).toBeVisible();
      await expect(drawer).toContainText("DIRECT APPROVAL");
      await expect(drawer).toContainText("GOVERNED_RESOURCE_KIND_SWARM_BRIEF");
      await expect(drawer).toContainText(swarmId);
      const drawerApproveBtn = drawer.locator('[data-card-decision-option="approve"]');
      const drawerRejectBtn = drawer.locator('[data-card-decision-option="reject"]');
      await expect(drawerApproveBtn).toBeVisible();
      await expect(drawerRejectBtn).toBeVisible();
      await assertNoHorizontalOverflow(page, "1440x900 /inbox direct approval");

      // 截图 4：收件箱一键直接批复（1440×900 亮色主题，表格行内直批按钮 + 详情直批抽屉同框）
      await saveCoreScreenshot(page, "batch2-04-inbox-direct-approval.png");

      // 点击「同意」并严格拦截断言 SubmitCardDecision HTTP 200 与 CARD_STATE_APPLIED
      const decisionRespPromise = page.waitForResponse(
        (res) =>
          res.request().method() === "POST" &&
          res.url().endsWith("/nerv.v1alpha1.ConsoleApprovalService/SubmitCardDecision"),
      );
      await drawerApproveBtn.click();
      const decisionResp = await decisionRespPromise;
      expect(decisionResp.status(), "SubmitCardDecision 必须返回 HTTP 200").toBe(200);
      const decisionJson = await decisionResp.json();
      expect(decisionJson.cardState).toBe("CARD_STATE_APPLIED");

      // 断言抽屉关闭、待签清零
      await expect(drawer).toBeHidden();
      await expect(page.locator(".view-title")).toContainText("收件箱 · 待签 0", {
        timeout: 15_000,
      });

      // 断言治理页提案已达到 COMMITTED
      await page.locator('[data-rail-section="governance"]').click();
      const proposalTable = page.locator(".workspace table.data-table");
      await expect(proposalTable).toContainText("SWARM_BRIEF");
      await expect(proposalTable).toContainText("COMMITTED");

      // 返回任务看板并整页刷新，断言 Swarm Brief 目标标题与说明已同步更新落盘
      await page.goto(`${cluster.baseUrl}/chat/${encodeURIComponent(swarmId)}?tab=tasks`, {
        waitUntil: "domcontentloaded",
      });
      await expect(page.locator('[data-task-board-goal="true"]')).toContainText(updatedGoalTitle);
      await expect(page.locator('[data-task-board-goal="true"]')).toContainText(updatedGoalBody);
      await page.reload({ waitUntil: "domcontentloaded" });
      await expect(page.locator('[data-task-board-goal="true"]')).toContainText(updatedGoalTitle);
      await expect(page.locator('[data-task-board-goal="true"]')).toContainText(updatedGoalBody);

      await guard.assertClean("场景 6 全部 5 项升级真实浏览器端到端");
    } finally {
      await context.close();
    }
  });
});
