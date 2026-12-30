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
