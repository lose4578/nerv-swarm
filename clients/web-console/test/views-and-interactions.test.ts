// 7 大一等视图交互测试（总览/新建停止蜂群、图谱双模式、主对话发消息、Agents Diff 抽屉、会议室与盲评、论坛与活记忆、节点算力池与 Arbiter）。

import assert from "node:assert/strict";
import test from "node:test";
import { mountConsoleApp } from "../src/console-app";
import { createMockNervClient } from "./mock-client";
import { flushMicrotasks, installFakeDom } from "./mock-dom";

test("总览视图展示节点驱动 unavailable_reason、Arbiter 升级并支持新建与停止蜂群", async () => {
  const dom = installFakeDom("/overview");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const text = dom.root.textAll();
  assert.ok(text.includes("总览指挥台"));
  assert.ok(text.includes("Web Console vNext 恢复"));
  assert.ok(text.includes("未检测到 GEMINI_API_KEY 环境变量"), "总览算力池应展示驱动不可用原因");
  assert.ok(text.includes("是否允许修改外部端口监听默认值"), "总览应汇总未决 Arbiter 升级");

  // 新建蜂群弹窗
  const createBtn = dom.root.findFirst((n) => n.attrs["data-overview-action"] === "create-swarm");
  assert.ok(createBtn);
  createBtn.trigger("click");
  await flushMicrotasks();

  const titleInput = dom.body.findFirst((n) => n.attrs["data-modal-field"] === "title");
  assert.ok(titleInput, "应打开新建蜂群表单模态框");
  titleInput.value = "新测试蜂群";
  const confirmBtn = dom.body.findFirst((n) => n.attrs["data-modal-action"] === "confirm");
  assert.ok(confirmBtn);
  confirmBtn.trigger("click");
  await flushMicrotasks(10);

  assert.ok(mock.calls.some((c) => c.method === "createSwarm"));
  assert.equal(handle.getActiveSwarmId(), "sw_2");

  // 返回总览并停止蜂群
  handle.navigate("/overview");
  await flushMicrotasks();
  const stopBtn = dom.root.findFirst((n) => n.attrs["data-swarm-stop"] === "sw_2");
  assert.ok(stopBtn);
  stopBtn.trigger("click");
  await flushMicrotasks();
  const confirmStop = dom.body.findFirst((n) => n.attrs["data-modal-action"] === "confirm");
  assert.ok(confirmStop);
  confirmStop.trigger("click");
  await flushMicrotasks(10);

  assert.ok(mock.calls.some((c) => c.method === "stopSwarm" && c.args[0] === "sw_2"));
  handle.dispose();
});

test("蜂群图谱支持 hierarchy / by_node 布局与全局集群拓扑星图双模式切换", async () => {
  const dom = installFakeDom("/map/sw_alpha");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  assert.ok(dom.root.findFirst((n) => n.attrs["data-graph-svg"] === "swarm-agents"));

  // 切换至 by_node 布局
  const byNodeBtn = dom.root.findFirst((n) => n.attrs["data-map-layout"] === "by_node");
  assert.ok(byNodeBtn);
  byNodeBtn.trigger("click");
  assert.ok(dom.root.findFirst((n) => n.attrs["data-graph-layout"] === "by_node"));

  // 点击 Agent 节点显示足迹与 Diff 入口
  const workerNode = dom.root.findFirst((n) => n.attrs["data-graph-node-id"] === "ag_worker");
  assert.ok(workerNode);
  workerNode.trigger("click");
  assert.ok(dom.root.textAll().includes("swarm/worker-ui"));

  // 切换至集群拓扑星图
  const clusterBtn = dom.root.findFirst((n) => n.attrs["data-map-mode"] === "cluster");
  assert.ok(clusterBtn);
  clusterBtn.trigger("click");
  assert.ok(dom.root.findFirst((n) => n.attrs["data-graph-svg"] === "cluster-topology"));

  handle.dispose();
});

test("主对话与消息板支持频道筛选与发送人类主对话 (POST /v1/swarms/{id}/chat)", async () => {
  const dom = installFakeDom("/board/sw_alpha");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  // 切换到 design 频道只展示 #2
  const designChanBtn = dom.root.findFirst((n) => n.attrs["data-board-channel"] === "design");
  assert.ok(designChanBtn);
  designChanBtn.trigger("click");
  assert.equal(dom.root.findAll((n) => Boolean(n.attrs["data-msg-seq"])).length, 1);

  // 切回全部频道并发送新主对话
  const allChanBtn = dom.root.findFirst((n) => n.attrs["data-board-channel"] === "__all__");
  allChanBtn?.trigger("click");
  const ta = dom.root.findFirst((n) => n.attrs["data-board-composer"] === "text");
  const sendBtn = dom.root.findFirst((n) => n.attrs["data-board-action"] === "send");
  assert.ok(ta && sendBtn);
  ta.value = "@worker-ui 请确认单测覆盖率";
  ta.trigger("input");
  sendBtn.trigger("click");
  await flushMicrotasks();

  assert.ok(mock.calls.some((c) => c.method === "postChat"));
  assert.ok(dom.root.textAll().includes("@worker-ui 请确认单测覆盖率"));
  handle.dispose();
});

test("Agents 视图展示 ContextFootprint 并打开只读 Unified Diff 抽屉支持文件过滤", async () => {
  const dom = installFakeDom("/agents");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const text = dom.root.textAll();
  assert.ok(text.includes("AGING"));
  assert.ok(text.includes("74%"));
  assert.ok(text.includes("swarm/worker-ui"));

  const diffBtn = dom.root.findFirst((n) => n.attrs["data-agent-diff-btn"] === "worker-ui");
  assert.ok(diffBtn);
  diffBtn.trigger("click");
  await flushMicrotasks();

  assert.ok(mock.calls.some((c) => c.method === "getAgentDiff" && c.args[1] === "worker-ui"));
  assert.ok(dom.root.findFirst((n) => n.attrs["data-diff-viewer"] === "true"));
  assert.ok(dom.root.textAll().includes("base_commit=48dc9a9"));
  assert.ok(dom.root.textAll().includes("export const rendered = true;"));

  // 文件过滤触发带 file 参数的二次拉取
  const fileSel = dom.root.findFirst((n) => n.attrs["data-diff-file-select"] === "true");
  assert.ok(fileSel);
  fileSel.value = "clients/web-console/static/styles.css";
  fileSel.trigger("change");
  await flushMicrotasks();

  assert.ok(
    mock.calls.some(
      (c) =>
        c.method === "getAgentDiff" &&
        (c.args[2] as { file?: string } | undefined)?.file === "clients/web-console/static/styles.css",
    ),
  );
  handle.dispose();
});

test("会议室与盲评视图展示异构辩论立场并支持发言与关闭会议室", async () => {
  const dom = installFakeDom("/rooms/rm_blind_1");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();
  await flushMicrotasks();

  const text = dom.root.textAll();
  assert.ok(text.includes("SSE 断线重连策略盲评"));
  assert.ok(text.includes("claude-reviewer"));
  assert.ok(text.includes("codex-reviewer"));
  assert.ok(text.includes("一致同意采用 Last-Event-ID + 指数退避"));

  // 发表人类回复
  const composer = dom.root.findFirst((n) => n.attrs["data-room-composer"] === "text");
  const sendBtn = dom.root.findFirst((n) => n.attrs["data-room-action"] === "send");
  assert.ok(composer && sendBtn);
  composer.value = "确认按此方案推进实现。";
  composer.trigger("input");
  sendBtn.trigger("click");
  await flushMicrotasks(8);

  assert.ok(mock.calls.some((c) => c.method === "postRoomMessage"));
  assert.ok(dom.root.textAll().includes("确认按此方案推进实现。"));
  handle.dispose();
});

test("论坛与项目活记忆视图支持回帖、置顶结案、活记忆检索与 source_refs 溯源", async () => {
  const dom = installFakeDom("/forums/th_adr_1");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();
  await flushMicrotasks();

  assert.ok(dom.root.textAll().includes("前端采用纯标准库零 innerHTML 架构决策"));

  // 置顶帖子
  const pinBtn = dom.root.findFirst((n) => n.attrs["data-forum-action"] === "pin");
  assert.ok(pinBtn);
  pinBtn.trigger("click");
  await flushMicrotasks();
  assert.ok(
    mock.calls.some(
      (c) =>
        c.method === "updateForumThread" &&
        (c.args[1] as { status?: string } | undefined)?.status === "pinned",
    ),
  );

  // 切换到项目活记忆标签并验证 source_refs
  const memTab = dom.root.findFirst((n) => n.attrs["data-forums-tab"] === "memory");
  assert.ok(memTab);
  memTab.trigger("click");
  await flushMicrotasks();

  assert.ok(dom.root.textAll().includes("静态构建必须拒绝任何内联 style 属性"));
  assert.ok(dom.root.findFirst((n) => n.attrs["data-memory-source-refs"] === "mem_csp_1"));
  handle.dispose();
});

test("节点算力池与 Arbiter 视图展示 Harness 能力、不可用原因与 Arbiter 裁决记录", async () => {
  const dom = installFakeDom("/nodes");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  assert.ok(dom.root.textAll().includes("dev-workstation"));
  assert.ok(dom.root.textAll().includes("native_fork ✓"));
  assert.ok(dom.root.findFirst((n) => n.attrs["data-unavailable-reason"] === "gemini"));

  // 切换至 Arbiter 裁决标签
  const arbTab = dom.root.findFirst((n) => n.attrs["data-nodes-tab"] === "arbiter");
  assert.ok(arbTab);
  arbTab.trigger("click");
  await flushMicrotasks();

  assert.ok(dom.root.textAll().includes("建议先校验 package.json 导出路径再编译"));
  assert.ok(dom.root.textAll().includes("是否允许修改外部端口监听默认值"));
  handle.dispose();
});

test("会议室支持零阻塞发起异构盲评开房与关闭会议室", async () => {
  const dom = installFakeDom("/rooms");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const createBtn = dom.root.findFirst((n) => n.attrs["data-room-action"] === "create");
  assert.ok(createBtn);
  createBtn.trigger("click");
  await flushMicrotasks();

  const modeSel = dom.root.findFirst((n) => n.attrs["data-create-room"] === "mode");
  const topicIn = dom.root.findFirst((n) => n.attrs["data-create-room"] === "topic");
  const partIn = dom.root.findFirst((n) => n.attrs["data-create-room"] === "participants");
  const form = dom.root.findFirst((n) => n.tagName === "form");
  assert.ok(modeSel && topicIn && partIn && form);

  modeSel.value = "blind";
  modeSel.trigger("change");
  topicIn.value = "数据库索引盲评评审";
  partIn.value = "claude,codex";
  form.trigger("submit");
  await flushMicrotasks(10);

  assert.ok(
    mock.calls.some(
      (c) =>
        c.method === "createRoom" &&
        (c.args[0] as { mode?: string; topic?: string })?.mode === "blind" &&
        (c.args[0] as { topic?: string })?.topic === "数据库索引盲评评审",
    ),
  );

  // 关闭当前会议室
  const closeBtn = dom.root.findFirst((n) => n.attrs["data-room-action"] === "close");
  assert.ok(closeBtn);
  closeBtn.trigger("click");
  await flushMicrotasks();
  const confirmBtn = dom.body.findFirst((n) => n.attrs["data-modal-action"] === "confirm");
  assert.ok(confirmBtn);
  confirmBtn.trigger("click");
  await flushMicrotasks(10);

  assert.ok(mock.calls.some((c) => c.method === "closeRoom"));
  handle.dispose();
});

test("论坛支持新建帖子与回帖，连接配置弹窗与命令面板可正常交互", async () => {
  const dom = installFakeDom("/forums");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();
  await flushMicrotasks();

  // 新建论坛帖子
  const newBtn = dom.root.findFirst((n) => n.attrs["data-forums-action"] === "new-thread");
  assert.ok(newBtn);
  newBtn.trigger("click");
  await flushMicrotasks();

  const titleIn = dom.root.findFirst((n) => n.attrs["data-forum-create"] === "title");
  const bodyIn = dom.root.findFirst((n) => n.attrs["data-forum-create"] === "body");
  const drawerForm = dom.root.findFirst((n) => n.tagName === "form" && n.findFirst((c) => c.attrs["data-forum-create"] === "title") !== undefined);
  assert.ok(titleIn && bodyIn && drawerForm);
  titleIn.value = "跨平台构建指南";
  bodyIn.value = "使用 esbuild-wasm 规避原生二进制平台差异。";
  drawerForm.trigger("submit");
  await flushMicrotasks(10);

  assert.ok(mock.calls.some((c) => c.method === "createForumThread"));
  assert.ok(dom.root.textAll().includes("跨平台构建指南"));

  // 发表回帖
  const replyTa = dom.root.findFirst((n) => n.attrs["data-forum-reply"] === "text");
  const replyForm = dom.root.findFirst((n) => n.classList.contains("forum-reply-form"));
  assert.ok(replyTa && replyForm);
  replyTa.value = "补充：pnpm workspace 已禁用原生 esbuild postinstall。";
  replyTa.trigger("input");
  replyForm.trigger("submit");
  await flushMicrotasks(10);

  assert.ok(mock.calls.some((c) => c.method === "postForumReply"));

  // 打开连接配置弹窗并验证字段渲染
  const connBtn = dom.root.findFirst((n) => n.attrs["data-topbar-action"] === "connect");
  assert.ok(connBtn);
  connBtn.trigger("click");
  await flushMicrotasks();
  assert.ok(dom.body.findFirst((n) => n.attrs["data-connect-field"] === "baseUrl"));
  assert.ok(dom.body.findFirst((n) => n.attrs["data-connect-field"] === "token"));

  // 打开命令面板并验证 URI 解析项
  const palBtn = dom.root.findFirst((n) => n.attrs["data-topbar-action"] === "palette");
  assert.ok(palBtn);
  palBtn.trigger("click");
  const palInput = dom.root.findFirst((n) => n.classList.contains("palette-input"));
  assert.ok(palInput);
  palInput.value = "mem://mem_csp_1";
  palInput.trigger("input");
  assert.ok(dom.root.textAll().includes("抽屉展开：mem://mem_csp_1"));

  handle.dispose();
});

test("P0 遥测台账与总览逐条消解：蜂群展示诚实遥测摘要，点击标记已处理仅消解单条升级", async () => {
  const dom = installFakeDom("/overview");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const usageCell = dom.root.findFirst((n) => n.attrs["data-swarm-usage"] === "sw_alpha");
  assert.ok(usageCell, "总览蜂群行应展示遥测摘要列");
  const usageText = usageCell.textAll();
  assert.ok(usageText.includes("$0.53+"), `期望诚实部分已知费用 $0.53+，实际: ${usageText}`);
  assert.ok(usageText.includes("部分上报"), `期望覆盖度徽章「部分上报」，实际: ${usageText}`);
  assert.ok(usageText.includes("27.9K↑/5.3K↓"), `期望计费 Token 汇总，实际: ${usageText}`);
  assert.ok(usageText.includes("16.5KR/3.2KW"), `期望 Prompt Cache 汇总，实际: ${usageText}`);
  assert.ok(usageText.includes("45s"), `期望总耗时 45s，实际: ${usageText}`);

  // 紧凑未决升级条同时存在 esc_1 与 esc_2，点击 esc_1「标记已处理」仅消解 esc_1
  const escRow1 = dom.root.findFirst((n) => n.attrs["data-overview-escalation-row"] === "esc_1");
  const escRow2 = dom.root.findFirst((n) => n.attrs["data-overview-escalation-row"] === "esc_2");
  assert.ok(escRow1 && escRow2, "总览未决升级条应展示全部未决升级项");

  const resolveBtn1 = dom.root.findFirst((n) => n.attrs["data-resolve-escalation"] === "esc_1");
  assert.ok(resolveBtn1);
  resolveBtn1.trigger("click");
  await flushMicrotasks(10);

  assert.ok(
    mock.calls.some((c) => c.method === "resolveEscalation" && c.args[0] === "sw_alpha" && c.args[1] === "esc_1"),
    "点击总览标记已处理必须调用 resolveEscalation(sw_alpha, esc_1)",
  );
  assert.equal(
    dom.root.findFirst((n) => n.attrs["data-overview-escalation-row"] === "esc_1"),
    undefined,
    "已消解的 esc_1 应从总览未决条消失",
  );
  assert.ok(
    dom.root.findFirst((n) => n.attrs["data-overview-escalation-row"] === "esc_2"),
    "未操作的 esc_2 必须保持未决状态",
  );
  assert.ok(dom.root.textAll().includes("升级事项已标记处理"), "消解完成后应弹出成功 Toast");

  handle.dispose();
});

test("P0 Agents 遥测与 stopped 热复活标识：诚实展示未知费用、覆盖度与 holder_uds", async () => {
  const dom = installFakeDom("/agents");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const coordUsage = dom.root.findFirst((n) => n.attrs["data-agent-usage"] === "coordinator");
  const reviveUsage = dom.root.findFirst((n) => n.attrs["data-agent-usage"] === "worker-revive");
  assert.ok(coordUsage && reviveUsage);

  assert.ok(coordUsage.textAll().includes("$0.35"));
  assert.ok(coordUsage.textAll().includes("完整遥测"));
  assert.ok(reviveUsage.textAll().includes("未知"), "cost_known_turns === 0 必须诚实显示「未知」");
  assert.equal(reviveUsage.textAll().includes("$0.00"), false, "严禁伪造 $0.00");
  assert.ok(reviveUsage.textAll().includes("无原生上报"));

  const hotReviveBadge = dom.root.findFirst((n) => n.attrs["data-agent-hot-revive"] === "worker-revive");
  assert.ok(hotReviveBadge, "具备 holder_uds 的 stopped 成员必须展示可热复活状态标识");
  assert.ok(hotReviveBadge.textAll().includes("可热复活"));

  // 打开 worker-revive 抽屉，验证 UsageSummary 与 holder_uds 展示
  const reviveDiffBtn = dom.root.findFirst((n) => n.attrs["data-agent-diff-btn"] === "worker-revive");
  assert.ok(reviveDiffBtn);
  reviveDiffBtn.trigger("click");
  await flushMicrotasks();

  const drawerUsage = dom.root.findFirst((n) => n.attrs["data-agent-drawer-usage"] === "worker-revive");
  assert.ok(drawerUsage, "成员抽屉必须展示 UsageSummary 区块");
  assert.ok(drawerUsage.textAll().includes("未知"));
  assert.ok(drawerUsage.textAll().includes("无原生上报"));
  assert.ok(drawerUsage.textAll().includes("8s"));
  const holderField = dom.root.findFirst((n) => n.attrs["data-agent-holder-uds"] === "worker-revive");
  assert.ok(holderField);
  assert.ok(holderField.textAll().includes("/tmp/nerv-holder-ag_revive.sock"));

  handle.dispose();
});

test("P0 Nodes Arbiter 视图支持逐条点击标记已处理并刷新 Toast", async () => {
  const dom = installFakeDom("/nodes?tab=arbiter");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
  });
  await handle.refreshAll();

  const resolveBtn = dom.root.findFirst((n) => n.attrs["data-resolve-escalation"] === "esc_2");
  assert.ok(resolveBtn, "Arbiter 未决升级卡片应渲染逐条「标记已处理」按钮");
  resolveBtn.trigger("click");
  await flushMicrotasks(10);

  assert.ok(
    mock.calls.some((c) => c.method === "resolveEscalation" && c.args[0] === "sw_alpha" && c.args[1] === "esc_2"),
  );
  const esc2Card = dom.root.findFirst((n) => n.attrs["data-escalation-card"] === "esc_2");
  const esc1Card = dom.root.findFirst((n) => n.attrs["data-escalation-card"] === "esc_1");
  assert.ok(esc2Card?.classList.contains("resolved"), "esc_2 卡片应即时翻转为已消解");
  assert.equal(esc1Card?.classList.contains("resolved"), false, "esc_1 仍应保持未决");
  assert.ok(dom.root.textAll().includes("升级事项已标记处理"), "完成后应弹出 Toast");

  handle.dispose();
});

test("P0 Board 双向私信标签展示与主对话附带勾选 resolve_escalation_ids 逐条消解", async () => {
  const dom = installFakeDom("/board/sw_alpha");
  const mock = createMockNervClient();
  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: false,
  });
  await flushMicrotasks(10);

  // 推送一条规范双向私信 dm:worker-ui:coordinator（故意反序以验证归一化展示为 @coordinator ↔ @worker-ui）
  mock.emitGlobalSSE({
    event: "message",
    id: "3",
    data: {
      kind: "message",
      swarm_id: "sw_alpha",
      seq: 3,
      published_at: "2026-12-30T08:10:00Z",
      message: {
        seq: 3,
        swarm_id: "sw_alpha",
        channel: "dm:worker-ui:coordinator",
        sender_name: "worker-ui",
        actor_id: "ag_worker",
        owner_id: "owner-local",
        text: "双向私信联调正常",
        created_at: "2026-12-30T08:10:00Z",
      },
    },
  });
  await flushMicrotasks();

  assert.ok(
    dom.root.textAll().includes("私信 @coordinator ↔ @worker-ui"),
    "消息板应以双向规范标签呈现「私信 @coordinator ↔ @worker-ui」",
  );

  // 主对话栏上方展示未决升级勾选芯片，仅勾选 esc_1 随消息一并消解
  const esc1Chip = dom.root.findFirst((n) => n.attrs["data-board-resolve-esc"] === "esc_1");
  const esc2Chip = dom.root.findFirst((n) => n.attrs["data-board-resolve-esc"] === "esc_2");
  assert.ok(esc1Chip && esc2Chip, "主对话栏上方应展示可选升级消解芯片");

  esc1Chip.trigger("click");
  const ta = dom.root.findFirst((n) => n.attrs["data-board-composer"] === "text");
  const sendBtn = dom.root.findFirst((n) => n.attrs["data-board-action"] === "send");
  assert.ok(ta && sendBtn);
  ta.value = "批准调整端口默认值，继续推进";
  ta.trigger("input");
  sendBtn.trigger("click");
  await flushMicrotasks(10);

  const chatCall = mock.calls.find((c) => c.method === "postChat");
  assert.ok(chatCall, "应调用 postChat");
  assert.deepEqual(
    (chatCall.args[1] as { resolve_escalation_ids?: string[] }).resolve_escalation_ids,
    ["esc_1"],
    "postChat 必须精确传递勾选的 resolve_escalation_ids",
  );
  assert.equal(
    dom.root.findFirst((n) => n.attrs["data-board-resolve-esc"] === "esc_1"),
    undefined,
    "esc_1 随消息消解后芯片应移除",
  );
  assert.ok(
    dom.root.findFirst((n) => n.attrs["data-board-resolve-esc"] === "esc_2"),
    "未勾选的 esc_2 必须保留待处理",
  );

  // 不勾选任何升级芯片直接发送普通消息：不得携带 resolve_escalation_ids，亦不得误消 esc_2
  ta.value = "普通进度询问，不消解剩余升级";
  ta.trigger("input");
  sendBtn.trigger("click");
  await flushMicrotasks(10);

  const chatCalls = mock.calls.filter((c) => c.method === "postChat");
  assert.equal(chatCalls.length, 2);
  assert.equal(
    (chatCalls[1].args[1] as { resolve_escalation_ids?: string[] }).resolve_escalation_ids,
    undefined,
    "未勾选升级芯片时不得附带 resolve_escalation_ids",
  );
  assert.ok(
    dom.root.findFirst((n) => n.attrs["data-board-resolve-esc"] === "esc_2"),
    "普通主对话发送后 esc_2 仍必须保留未决",
  );

  handle.dispose();
});
