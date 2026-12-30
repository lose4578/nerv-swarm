// 路由解析、上下文初始化、SSE 增量刷新、规范 URI 抽屉与桌面嵌入契约测试。

import assert from "node:assert/strict";
import test from "node:test";
import { mountConsoleApp } from "../src/console-app";
import { parseRoute, parseRouteTarget } from "../src/shell/router";
import { createMockNervClient, SAMPLE_ARTIFACT_SHA } from "./mock-client";
import { flushMicrotasks, installFakeDom } from "./mock-dom";

test("parseRoute 完整覆盖 7 大视图并兼容 /chat 与 /memory 路由", () => {
  assert.equal(parseRoute("/").section, "overview");
  assert.equal(parseRoute("/overview").section, "overview");
  assert.equal(parseRoute("/index.html").section, "overview");

  const mapRoute = parseRoute("/map/sw_alpha", "?mode=cluster");
  assert.equal(mapRoute.section, "map");
  assert.equal(mapRoute.param, "sw_alpha");
  assert.equal(mapRoute.query.get("mode"), "cluster");

  const boardRoute = parseRoute("/board/sw_alpha", "?seq=12");
  assert.equal(boardRoute.section, "board");
  assert.equal(boardRoute.param, "sw_alpha");
  assert.equal(parseRouteTarget(boardRoute.query).targetSeq, 12);

  const chatCompat = parseRoute("/chat/sw_alpha/dm/worker-ui");
  assert.equal(chatCompat.section, "board");
  assert.equal(chatCompat.param, "sw_alpha");
  assert.equal(chatCompat.subParam, "worker-ui");

  const agentsRoute = parseRoute("/agents/worker-ui");
  assert.equal(agentsRoute.section, "agents");
  assert.equal(agentsRoute.param, "worker-ui");

  const roomsRoute = parseRoute("/rooms/rm_blind_1", "?seq=2");
  assert.equal(roomsRoute.section, "rooms");
  assert.equal(roomsRoute.param, "rm_blind_1");
  assert.equal(parseRouteTarget(roomsRoute.query).targetSeq, 2);

  const forumsRoute = parseRoute("/forums/th_adr_1");
  assert.equal(forumsRoute.section, "forums");
  assert.equal(forumsRoute.param, "th_adr_1");
  assert.equal(forumsRoute.subParam, "forum");

  const memRoute = parseRoute("/memory/mem_csp_1");
  assert.equal(memRoute.section, "forums");
  assert.equal(memRoute.param, "mem_csp_1");
  assert.equal(memRoute.subParam, "memory");

  const nodesRoute = parseRoute("/nodes/node-local-1", "?tab=arbiter");
  assert.equal(nodesRoute.section, "nodes");
  assert.equal(nodesRoute.param, "node-local-1");
  assert.equal(nodesRoute.query.get("tab"), "arbiter");
});

test("mountConsoleApp 初始化快照、SSE 增量消息融合与对外稳定句柄契约", async () => {
  const dom = installFakeDom("/board/sw_alpha");
  const mock = createMockNervClient();

  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: false,
  });

  await flushMicrotasks(10);

  assert.equal(handle.getActiveSwarmId(), "sw_alpha");
  assert.ok(dom.root.textAll().includes("Web Console vNext 恢复"));
  assert.ok(dom.root.textAll().includes("SSE LIVE"));

  // 经 SSE 增量推送新消息（无需手动刷新，自动更新 DOM 与 head）
  mock.emitGlobalSSE({
    event: "message",
    id: "3",
    data: {
      kind: "message",
      swarm_id: "sw_alpha",
      seq: 3,
      published_at: "2026-12-30T08:05:00Z",
      message: {
        seq: 3,
        swarm_id: "sw_alpha",
        channel: "main",
        sender_name: "coordinator",
        actor_id: "ag_coord",
        owner_id: "owner-local",
        text: "SSE 实时增量到达验证成功",
        created_at: "2026-12-30T08:05:00Z",
      },
    },
  });

  await flushMicrotasks();
  assert.ok(dom.root.textAll().includes("SSE 实时增量到达验证成功"));
  assert.ok(dom.root.textAll().includes("head #3"));

  // 点击 artifact:// 引用打开制品抽屉并调用 getArtifact
  const artBtn = dom.root.findFirst(
    (n) => n.attrs["data-ref-uri"] === `artifact://${SAMPLE_ARTIFACT_SHA}`,
  );
  assert.ok(artBtn, "消息板应渲染可点击的 artifact:// 引用胶囊");
  artBtn.trigger("click");
  await flushMicrotasks();

  assert.ok(mock.calls.some((c) => c.method === "getArtifact"));
  assert.ok(dom.root.textAll().includes("采用 零注入 纯标准 DOM 渲染"));

  handle.dispose();
});

test("embeddedInDesktop 模式启用 shell-embedded 且使用内存路由不改写 window.location", async () => {
  const dom = installFakeDom("/index.html");
  const mock = createMockNervClient();

  const handle = mountConsoleApp({
    root: dom.root as unknown as HTMLElement,
    client: mock.client,
    disableStreams: true,
    embeddedInDesktop: true,
  });

  await handle.refreshAll();
  const shellEl = dom.root.findFirst((n) => n.classList.contains("shell-embedded"));
  assert.ok(shellEl, "嵌入桌面壳时必须挂载 shell-embedded 样式类");

  handle.navigate("/rooms");
  await flushMicrotasks();
  assert.equal(dom.location.pathname, "/index.html", "内存路由模式下不得改写宿主 location.pathname");
  assert.ok(dom.root.textAll().includes("异步会议室与盲评"));

  handle.dispose();
});
