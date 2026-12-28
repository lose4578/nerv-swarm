import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  consumeNdjsonChunk,
  NERV_BOARD_COMMAND,
  NERV_BOARD_PANE_ID,
  normalizeBoardSnapshot,
  register,
} from "../mod/register.mjs";
import { NERV_CLAUDE_MOD_META } from "../src/index";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = path.resolve(__dirname, "..");

const SAMPLE_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-alpha",
      title: "Wave C Swarm",
      status: "ACTIVE",
      work_dir: "/repo/nerv",
      agent_count: 3,
      blocked_count: 1,
      pending_card_count: 2,
    },
  ],
  selected_swarm_id: "sw-alpha",
  agents: [
    {
      agent_id: "ag-1",
      name: "coordinator",
      role: "coordinator",
      harness: "claude",
      model: "opus",
      status: "RUNNING",
      worktree: "main",
    },
    {
      agent_id: "ag-2",
      name: "worker-tui",
      role: "worker",
      harness: "codex",
      model: "gpt-5",
      status: "BLOCKED",
      worktree: "wt/tui",
      pending_card_count: 2,
    },
  ],
  messages: [
    {
      seq: 71,
      from: "coordinator",
      mentions: ["worker-tui"],
      text: "请推进 nervctl board --json --watch",
      time: "2026-12-28T22:32:35Z",
    },
    {
      seq: 72,
      from: "worker-tui",
      mentions: ["coordinator"],
      text: "[done] 已完成 TUI 快照流",
      time: "2026-12-28T22:40:00Z",
    },
  ],
  tasks: [
    { task_id: "t-1", title: "实现 Claude Mod 侧边栏", status: "IN_PROGRESS", assignee: "worker-ui" },
    { task_id: "t-2", title: "补齐 Pi 浮层插件", status: "DONE", assignee: "worker-ui" },
  ],
  inbox_cards: [
    {
      card_id: "card-1",
      short_code: "A7K2",
      agent_name: "worker-tui",
      summary: "请求执行 git push origin main",
      expires_in_sec: 95,
    },
    {
      card_id: "card-2",
      short_code: "B9M4",
      agent_name: "worker-tui",
      summary: "请求写入 ~/.tmux.conf",
      expires_in_sec: 180,
    },
  ],
  updated_at: "2026-12-28T22:41:00Z",
};

interface MockUiNode {
  type: string;
  props: Record<string, unknown>;
  children?: unknown[];
  onPress?: () => unknown;
}

function collectText(node: unknown): string {
  if (node == null) return "";
  if (typeof node === "string" || typeof node === "number") return String(node);
  if (Array.isArray(node)) return node.map(collectText).join(" ");
  if (typeof node === "object") {
    const n = node as MockUiNode;
    const parts: string[] = [];
    if (typeof n.props?.label === "string") parts.push(n.props.label);
    if (n.children !== undefined) parts.push(collectText(n.children));
    return parts.filter(Boolean).join(" ");
  }
  return "";
}

function findButton(node: unknown, key: string): MockUiNode | null {
  if (!node || typeof node !== "object") return null;
  if (Array.isArray(node)) {
    for (const item of node) {
      const hit = findButton(item, key);
      if (hit) return hit;
    }
    return null;
  }
  const n = node as MockUiNode;
  if (n.type === "Button" && n.props?.key === key) return n;
  if (n.children !== undefined) return findButton(n.children, key);
  return null;
}

function createHarness(opts: {
  supportProcessOpen?: boolean;
  openImpl?: (req: unknown) => Promise<{ token: string }>;
  readQueue?: Array<Record<string, unknown> | Error>;
  runImpl?: (argv: string[], init?: unknown) => Promise<{ exitCode: number; stdout: string; stderr: string }>;
}) {
  const handlers: Array<{
    event: string;
    matcher?: Record<string, unknown>;
    fn: (engine: unknown, e: unknown, next?: (ev: unknown) => unknown) => unknown;
  }> = [];

  const on = (
    event: string,
    matcherOrFn: Record<string, unknown> | ((...args: unknown[]) => unknown),
    maybeFn?: (...args: unknown[]) => unknown,
  ) => {
    if (typeof matcherOrFn === "function") {
      handlers.push({ event, fn: matcherOrFn as never });
    } else {
      handlers.push({ event, matcher: matcherOrFn, fn: maybeFn as never });
    }
  };

  const registeredCommands: unknown[] = [];
  const openedPanes: unknown[] = [];
  const invalidations: string[] = [];
  const closedTokens: unknown[] = [];
  const openCalls: unknown[] = [];
  const runCalls: Array<{ argv: string[]; init?: unknown }> = [];
  const everyTimers: Array<{ ms: number; fn: () => void; cancelled: boolean }> = [];
  const afterTimers: Array<{ ms: number; fn: () => void; cancelled: boolean }> = [];

  const pendingReads: Array<(piece: unknown) => void> = [];
  const queuedPieces = [...(opts.readQueue ?? [])];

  const makeEl = (type: string) => (props: Record<string, unknown> = {}) => {
    const { children, onPress, ...rest } = props;
    const node: MockUiNode = { type, props: rest };
    if (children !== undefined) {
      node.children = Array.isArray(children) ? children : [children];
    }
    if (typeof onPress === "function") {
      node.onPress = onPress as () => unknown;
    }
    return node;
  };

  const processApi: Record<string, unknown> = {
    run: async (argv: string[], init?: unknown) => {
      runCalls.push({ argv, init });
      if (opts.runImpl) return opts.runImpl(argv, init);
      return { exitCode: 0, stdout: JSON.stringify(SAMPLE_SNAPSHOT), stderr: "" };
    },
    close: async ({ token }: { token: unknown }) => {
      closedTokens.push(token);
      while (pendingReads.length > 0) {
        pendingReads.shift()?.({ exit: { code: 0, signal: "SIGTERM" } });
      }
    },
  };

  if (opts.supportProcessOpen !== false) {
    processApi.open = async (req: unknown) => {
      openCalls.push(req);
      if (opts.openImpl) return opts.openImpl(req);
      return { token: "tok-1" };
    };
    processApi.read = async () => {
      if (queuedPieces.length > 0) {
        const nextItem = queuedPieces.shift()!;
        if (nextItem instanceof Error) throw nextItem;
        return nextItem;
      }
      return new Promise((resolve) => {
        pendingReads.push(resolve);
      });
    };
  }

  const $ = {
    command: {
      register: async (spec: unknown) => {
        registeredCommands.push(spec);
      },
    },
    ui: {
      open: async (pane: unknown) => {
        openedPanes.push(pane);
        return { isPlaced: true };
      },
      invalidate: (ev: string) => {
        invalidations.push(ev);
      },
      resolve: () => ({
        Box: makeEl("Box"),
        Text: makeEl("Text"),
        Button: makeEl("Button"),
      }),
    },
    process: processApi,
    clock: {
      every: (ms: number, fn: () => void) => {
        const entry = { ms, fn, cancelled: false };
        everyTimers.push(entry);
        return {
          cancel: () => {
            entry.cancelled = true;
          },
        };
      },
      after: (ms: number, fn: () => void) => {
        const entry = { ms, fn, cancelled: false };
        afterTimers.push(entry);
        return {
          cancel: () => {
            entry.cancelled = true;
          },
        };
      },
    },
  };

  function findHandler(event: string, match?: Record<string, unknown>) {
    const hit = handlers.find((h) => {
      if (h.event !== event) return false;
      if (!match) return true;
      return Object.entries(match).every(([k, v]) => h.matcher?.[k] === v);
    });
    assert.ok(hit, `应注册事件处理器 ${event} ${JSON.stringify(match ?? {})}`);
    return hit.fn;
  }

  function pushReadPiece(piece: unknown) {
    if (pendingReads.length > 0) {
      pendingReads.shift()?.(piece);
    } else {
      queuedPieces.push(piece as Record<string, unknown>);
    }
  }

  return {
    $,
    on,
    handlers,
    registeredCommands,
    openedPanes,
    invalidations,
    closedTokens,
    openCalls,
    runCalls,
    everyTimers,
    afterTimers,
    findHandler,
    pushReadPiece,
  };
}

async function flushMicrotasks(rounds = 6) {
  for (let i = 0; i < rounds; i += 1) {
    await new Promise((r) => setImmediate(r));
  }
}

test("Claude Mod 清单与目录结构：.claude-plugin/plugin.json 与 hooks/hooks.json 指向 ../mod/register.mjs", () => {
  const pluginJson = JSON.parse(
    fs.readFileSync(path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.pluginManifestPath), "utf8"),
  ) as { name: string; version: string };
  const hooksJson = JSON.parse(
    fs.readFileSync(path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.hooksManifestPath), "utf8"),
  ) as { modules: string[] };

  assert.equal(pluginJson.name, "nerv-board");
  assert.deepEqual(hooksJson.modules, ["../mod/register.mjs"]);
  const resolvedModPath = path.resolve(PLUGIN_ROOT, "hooks", hooksJson.modules[0]);
  assert.equal(resolvedModPath, path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.modulePath));
  assert.ok(fs.existsSync(resolvedModPath));
});

test("NDJSON 增量消费与快照规整：跨 chunk 拆行正确重组并计算统计数", () => {
  const rawLine = `${JSON.stringify(SAMPLE_SNAPSHOT)}\n`;
  const part1 = rawLine.slice(0, 48);
  const part2 = rawLine.slice(48);

  const r1 = consumeNdjsonChunk("", part1);
  assert.equal(r1.snapshots.length, 0);
  assert.equal(r1.rest, part1);

  const r2 = consumeNdjsonChunk(r1.rest, part2);
  assert.equal(r2.rest, "");
  assert.equal(r2.errors.length, 0);
  assert.equal(r2.snapshots.length, 1);
  assert.equal(r2.snapshots[0].counts.swarms, 1);
  assert.equal(r2.snapshots[0].counts.agents, 2);
  assert.equal(r2.snapshots[0].counts.blocked, 1);
  assert.equal(r2.snapshots[0].counts.pendingCards, 2);

  assert.throws(() => normalizeBoardSnapshot("not-an-object"));
});

test("Claude Mod 核心链路：注册 /nerv-board、消费 $.process.open NDJSON、渲染 AbovePrompt 与 3 标签 Pane", async () => {
  const line = `${JSON.stringify(SAMPLE_SNAPSHOT)}\n`;
  const h = createHarness({
    supportProcessOpen: true,
    readQueue: [
      { stream: "stdout", text: line.slice(0, 60) },
      { stream: "stdout", text: line.slice(60) },
    ],
  });

  register(h.on, { nervctlBin: "/usr/local/bin/nervctl", pollIntervalMs: 2000 });

  // 1. session.start 注册零 LLM 命令并启动 watch 流
  const onSessionStart = h.findHandler("session.start");
  await onSessionStart(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  assert.equal(h.registeredCommands.length, 1);
  assert.equal((h.registeredCommands[0] as { name: string }).name, NERV_BOARD_COMMAND);
  assert.equal(h.openCalls.length, 1);
  assert.deepEqual((h.openCalls[0] as { argv: string[] }).argv, [
    "/usr/local/bin/nervctl",
    "board",
    "--json",
    "--watch",
    "--interval",
    "2s",
    "--cwd",
    "/repo/nerv",
  ]);
  assert.ok(h.invalidations.includes("ui.render"));

  // 2. /nerv-board 命令以 focus + closeOnEscape 打开 Pane
  const onCommandRun = h.findHandler("command.run", { command: NERV_BOARD_COMMAND });
  const cmdRes = (await onCommandRun(h.$, { command: NERV_BOARD_COMMAND, args: "" })) as {
    text: string;
  };
  assert.match(cmdRes.text, /NERV Board/);
  assert.equal(h.openedPanes.length, 1);
  assert.deepEqual(h.openedPanes[0], {
    id: NERV_BOARD_PANE_ID,
    title: "NERV Board",
    focus: true,
    closeOnEscape: true,
  });

  // 3. AbovePrompt 紧凑状态带展示集群、Agent、阻塞与待审批高亮
  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const aboveTree = await onAbovePrompt(h.$, { component: "AbovePrompt", props: {} }, () => null);
  const aboveText = collectText(aboveTree);
  assert.match(aboveText, /NERV/);
  assert.match(aboveText, /sw:1 ag:2/);
  assert.match(aboveText, /blk:1/);
  assert.match(aboveText, /!2 待审批/);

  // 4. Pane 宽屏侧栏渲染 Members 标签，随后通过按键切换 Board 与 Tasks & Inbox
  const onPaneRender = h.findHandler("ui.render", {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
  });
  const onPaneKey = h.findHandler("ui.key", {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
  });

  const membersTree = await onPaneRender(h.$, {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
    props: { placement: "dock", bodyColumns: 96, scroll: { bodyRows: 20 } },
  });
  const membersText = collectText(membersTree);
  assert.match(membersText, /侧栏/);
  assert.match(membersText, /Wave C Swarm/);
  assert.match(membersText, /worker-tui/);
  assert.match(membersText, /BLOCKED/);

  // 按 '2' 切到 Board 标签，且验证窄屏 inline 自适应
  await onPaneKey(h.$, { component: "Pane", requestId: NERV_BOARD_PANE_ID, key: "2" }, () => null);
  const boardTree = await onPaneRender(h.$, {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
    props: { placement: "inline", bodyColumns: 54, scroll: { bodyRows: 16 } },
  });
  const boardText = collectText(boardTree);
  assert.match(boardText, /内联/);
  assert.match(boardText, /#71/);
  assert.match(boardText, /#72/);

  // 按 Tab 切到 Tasks & Inbox 标签
  await onPaneKey(h.$, { component: "Pane", requestId: NERV_BOARD_PANE_ID, key: "tab" }, () => null);
  const tasksTree = await onPaneRender(h.$, {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
    props: { placement: "dock", bodyColumns: 90, scroll: { bodyRows: 20 } },
  });
  const tasksText = collectText(tasksTree);
  assert.match(tasksText, /待审批卡片 \(2\)/);
  assert.match(tasksText, /A7K2/);
  assert.match(tasksText, /实现 Claude Mod 侧边栏/);

  // 点击成员按钮切回 Members
  const tabMembersBtn = findButton(tasksTree, "tab-members");
  assert.ok(tabMembersBtn?.onPress);
  tabMembersBtn.onPress();
  const backToMembers = collectText(
    await onPaneRender(h.$, {
      component: "Pane",
      requestId: NERV_BOARD_PANE_ID,
      props: { placement: "dock", bodyColumns: 90, scroll: { bodyRows: 20 } },
    }),
  );
  assert.match(backToMembers, /Wave C Swarm/);

  // 5. session.end 关闭子进程句柄
  const onSessionEnd = h.findHandler("session.end");
  await onSessionEnd(h.$, {}, (e) => e);
  assert.deepEqual(h.closedTokens, ["tok-1"]);
});

test("Claude Mod 无 $.process.open 时平滑回落至 $.clock.every 轮询 nervctl board --json", async () => {
  const h = createHarness({
    supportProcessOpen: false,
    runImpl: async () => ({
      exitCode: 0,
      stdout: JSON.stringify(SAMPLE_SNAPSHOT),
      stderr: "",
    }),
  });

  register(h.on, { pollIntervalMs: 1500 });
  const onSessionStart = h.findHandler("session.start");
  await onSessionStart(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  assert.equal(h.everyTimers.length, 1);
  assert.equal(h.everyTimers[0].ms, 1500);
  assert.equal(h.runCalls.length, 1);
  assert.deepEqual(h.runCalls[0].argv, ["nervctl", "board", "--json", "--cwd", "/repo/nerv"]);

  // 触发一次定时轮询
  h.everyTimers[0].fn();
  await flushMicrotasks();
  assert.equal(h.runCalls.length, 2);

  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const aboveText = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(aboveText, /sw:1 ag:2/);

  // 结束会话应取消轮询定时器
  const onSessionEnd = h.findHandler("session.end");
  await onSessionEnd(h.$, {}, (e) => e);
  assert.equal(h.everyTimers[0].cancelled, true);
});

test("Claude Mod 离线降级：nervctl 不可达时不崩溃，AbovePrompt 与 Pane 优雅展示离线态", async () => {
  const h = createHarness({
    supportProcessOpen: true,
    openImpl: async () => {
      throw new Error("spawn nervctl ENOENT");
    },
  });

  register(h.on);
  const onSessionStart = h.findHandler("session.start");
  await onSessionStart(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const aboveText = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(aboveText, /离线/);
  assert.match(aboveText, /ENOENT/);

  const onPaneRender = h.findHandler("ui.render", {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
  });
  const paneText = collectText(
    await onPaneRender(h.$, {
      component: "Pane",
      requestId: NERV_BOARD_PANE_ID,
      props: { placement: "dock", bodyColumns: 80, scroll: { bodyRows: 20 } },
    }),
  );
  assert.match(paneText, /NERV 控制面离线/);
  assert.match(paneText, /ENOENT/);

  // 应安排重连定时并在 session.end 取消
  assert.equal(h.afterTimers.length, 1);
  const onSessionEnd = h.findHandler("session.end");
  await onSessionEnd(h.$, {}, (e) => e);
  assert.equal(h.afterTimers[0].cancelled, true);
});
