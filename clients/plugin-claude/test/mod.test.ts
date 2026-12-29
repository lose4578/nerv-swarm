import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import {
  consumeNdjsonChunk,
  detectTermMultiplexer,
  NERV_BOARD_COMMAND,
  normalizeBoardSnapshot,
  register,
} from "../mod/register.mjs";
import { NERV_CLAUDE_MOD_META } from "../src/index";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_ROOT = path.resolve(__dirname, "..");

// 对齐 clients/cli-tui/cmd_board.go BoardSnapshot 真实 JSON Tag 的样本快照
const REAL_BOARD_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-alpha",
      project_id: "proj-nerv",
      project_name: "nerv",
      title: "Wave C Swarm",
      status_badge: "running",
      working_agents: 1,
      waiting_agents: 1,
      blocked_agents: 1,
      pending_cards: 2,
      repo_paths: ["/repo/nerv"],
    },
    {
      swarm_id: "sw-beta",
      project_id: "proj-docs",
      project_name: "docs",
      title: "Docs Swarm",
      status_badge: "running",
      working_agents: 1,
      waiting_agents: 1,
      blocked_agents: 0,
      pending_cards: 0,
    },
  ],
  selected_swarm_id: "sw-alpha",
  agents: [
    { agent_id: "ag-1", swarm_id: "sw-alpha", name: "coordinator", state: "RUNNING" },
    { agent_id: "ag-2", swarm_id: "sw-alpha", name: "worker-tui", state: "BLOCKED" },
    { agent_id: "ag-3", swarm_id: "sw-alpha", name: "worker-wait", state: "WAITING" },
    { agent_id: "ag-dead", swarm_id: "sw-alpha", name: "old-worker", state: "DEAD" },
    { agent_id: "ag-b1", swarm_id: "sw-beta", name: "beta-1", state: "RUNNING" },
    { agent_id: "ag-b2", swarm_id: "sw-beta", name: "beta-2", state: "WAITING" },
  ],
  inbox_cards: [
    {
      item_id: "inb-1",
      card_id: "card-1",
      short_code: "A7K2",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      summary: "请求执行 git push origin main",
      expired: false,
    },
    {
      item_id: "rtblk-01",
      kind: "RUNTIME_BLOCKED",
      summary: "等待工具执行授权",
    },
    {
      item_id: "inb-done",
      card_id: "card-old",
      short_code: "Z9X1",
      kind: "SOVEREIGN_SIGNOFF",
      state: "APPROVED",
      summary: "历史已审批",
      expired: false,
    },
    {
      item_id: "inb-exp",
      card_id: "card-exp",
      short_code: "E4P8",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      summary: "已过期卡片",
      expired: true,
    },
  ],
  summary: {
    swarms_total: 3,
    live_agents: 5,
    working_agents: 2,
    waiting_agents: 2,
    blocked_agents: 1,
    dead_agents: 2,
    pending_cards: 2,
  },
  web_url: "http://127.0.0.1:4173/?swarm=sw-alpha",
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

function findNodes(node: unknown, predicate: (n: MockUiNode) => boolean, acc: MockUiNode[] = []): MockUiNode[] {
  if (!node || typeof node !== "object") return acc;
  if (Array.isArray(node)) {
    for (const item of node) findNodes(item, predicate, acc);
    return acc;
  }
  const n = node as MockUiNode;
  if (predicate(n)) acc.push(n);
  if (n.children !== undefined) findNodes(n.children, predicate, acc);
  return acc;
}

function createHarness(opts: {
  supportProcessOpen?: boolean;
  openImpl?: (req: unknown) => Promise<{ token: string }>;
  readQueue?: Array<Record<string, unknown> | Error>;
  runImpl?: (argv: string[], init?: unknown) => Promise<{ exitCode: number; stdout: string; stderr: string }>;
} = {}) {
  const handlers: Array<{
    event: string;
    matcher?: Record<string, unknown>;
    fn: (engine: unknown, e: unknown, next?: (ev: unknown) => unknown) => unknown;
    catchFn?: (engine: unknown, a: unknown, b?: unknown) => unknown;
  }> = [];

  const on = (
    event: string,
    matcherOrFn: Record<string, unknown> | ((...args: unknown[]) => unknown),
    maybeFn?: (...args: unknown[]) => unknown,
  ) => {
    const entry: (typeof handlers)[number] =
      typeof matcherOrFn === "function"
        ? { event, fn: matcherOrFn as never }
        : { event, matcher: matcherOrFn, fn: maybeFn as never };
    handlers.push(entry);
    const reg = {
      catch(fn: (engine: unknown, a: unknown, b?: unknown) => unknown) {
        entry.catchFn = fn;
        return reg;
      },
    };
    return reg;
  };

  const registeredCommands: unknown[] = [];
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
    if (children !== undefined) node.children = Array.isArray(children) ? children : [children];
    if (typeof onPress === "function") node.onPress = onPress as () => unknown;
    return node;
  };

  const processApi: Record<string, unknown> = {
    run: async (argv: string[], init?: unknown) => {
      runCalls.push({ argv, init });
      if (opts.runImpl) return opts.runImpl(argv, init);
      return { exitCode: 0, stdout: JSON.stringify(REAL_BOARD_SNAPSHOT), stderr: "" };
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
      return new Promise((resolve) => pendingReads.push(resolve));
    };
  }

  const $ = {
    command: { register: async (spec: unknown) => void registeredCommands.push(spec) },
    ui: {
      invalidate: (ev: string) => void invalidations.push(ev),
      resolve: () => ({ Box: makeEl("Box"), Text: makeEl("Text"), Button: makeEl("Button") }),
    },
    process: processApi,
    clock: {
      every: (ms: number, fn: () => void) => {
        const entry = { ms, fn, cancelled: false };
        everyTimers.push(entry);
        return { cancel: () => { entry.cancelled = true; } };
      },
      after: (ms: number, fn: () => void) => {
        const entry = { ms, fn, cancelled: false };
        afterTimers.push(entry);
        return { cancel: () => { entry.cancelled = true; } };
      },
    },
  };

  function findHandler(event: string, match?: Record<string, unknown>) {
    const hit = handlers.find(
      (h) => h.event === event && (!match || Object.entries(match).every(([k, v]) => h.matcher?.[k] === v)),
    );
    assert.ok(hit, `应注册事件处理器 ${event} ${JSON.stringify(match ?? {})}`);
    return hit.fn;
  }

  function pushReadPiece(piece: unknown) {
    if (pendingReads.length > 0) pendingReads.shift()?.(piece);
    else queuedPieces.push(piece as Record<string, unknown>);
  }

  return {
    $,
    on,
    handlers,
    registeredCommands,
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
  for (let i = 0; i < rounds; i += 1) await new Promise((r) => setImmediate(r));
}

test("Claude Mod 清单与目录结构：.claude-plugin/plugin.json 与 hooks/hooks.json 指向 ../mod/register.mjs", () => {
  const pluginJson = JSON.parse(
    fs.readFileSync(path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.pluginManifestPath), "utf8"),
  ) as { name: string };
  const hooksJson = JSON.parse(
    fs.readFileSync(path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.hooksManifestPath), "utf8"),
  ) as { modules: string[] };

  assert.equal(pluginJson.name, "nerv-board");
  assert.deepEqual(hooksJson.modules, ["../mod/register.mjs"]);
  const resolvedModPath = path.resolve(PLUGIN_ROOT, "hooks", hooksJson.modules[0]);
  assert.equal(resolvedModPath, path.join(PLUGIN_ROOT, NERV_CLAUDE_MOD_META.modulePath));
  assert.ok(fs.existsSync(resolvedModPath));
});

test("BoardSnapshot 契约、NDJSON 拆行与终端复用器探测（herdr > tmux > null）", () => {
  assert.equal(detectTermMultiplexer({ HERDR_ENV: "1", TMUX: "/tmp/tmux" }), "herdr");
  assert.equal(detectTermMultiplexer({ TMUX: "/tmp/tmux-1000/default,1,0" }), "tmux");
  assert.equal(detectTermMultiplexer({}), null);

  const rawLine = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  const r1 = consumeNdjsonChunk("", rawLine.slice(0, 64));
  assert.equal(r1.snapshots.length, 0);
  const r2 = consumeNdjsonChunk(r1.rest, rawLine.slice(64));
  assert.equal(r2.rest, "");
  assert.equal(r2.errors.length, 0);
  assert.equal(r2.snapshots.length, 1);

  const snap = r2.snapshots[0];
  assert.equal(snap.selectedSwarmTitle, "Wave C Swarm");
  assert.equal(snap.webUrl, "http://127.0.0.1:4173/?swarm=sw-alpha");
  assert.deepEqual(snap.counts, { swarms: 3, agents: 5, blocked: 1, pendingCards: 2 });

  // 无 summary 时按活 Agent 与有效待审批卡回退统计（排除 DEAD、已过期和已终态卡）
  const noSummary = normalizeBoardSnapshot({ ...REAL_BOARD_SNAPSHOT, summary: undefined });
  assert.equal(noSummary.counts.agents, 5);
  assert.equal(noSummary.counts.pendingCards, 2);

  // watch 错误帧必须抛错，严禁当作在线空快照
  const errChunk = consumeNdjsonChunk(
    "",
    `${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`,
  );
  assert.equal(errChunk.snapshots.length, 0);
  assert.deepEqual(errChunk.errors, ["rpc dial refused"]);
  assert.throws(() => normalizeBoardSnapshot({ error: "hub timeout" }), /hub timeout/);
  assert.throws(() => normalizeBoardSnapshot("not-an-object"));
});

test("Claude Mod 状态摘要渲染、待审批红字告警、零侧栏大面板与会话退出清理", async () => {
  const line = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  const h = createHarness({
    readQueue: [
      { stream: "stdout", text: line.slice(0, 80) },
      { stream: "stdout", text: line.slice(80) },
    ],
  });

  register(h.on, { nervctlBin: "/usr/local/bin/nervctl", env: { HERDR_ENV: "1" } });

  // 不再注册只读 3-Tab Pane 渲染与按键处理器
  assert.equal(
    h.handlers.some((entry) => entry.matcher?.component === "Pane"),
    false,
    "瘦身后不应再维护 Claude Mod 内置 Pane 大面板",
  );

  await h.findHandler("session.start")(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  assert.equal((h.registeredCommands[0] as { name: string }).name, NERV_BOARD_COMMAND);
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

  // AbovePrompt 单行紧凑摘要 + 红字待审批告警
  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const aboveTree = await onAbovePrompt(h.$, { component: "AbovePrompt", props: {} }, () => null);
  const aboveText = collectText(aboveTree);
  assert.match(aboveText, /● NERV/);
  assert.match(aboveText, /sw:3 ag:5/);
  assert.match(aboveText, /blk:1/);
  assert.match(aboveText, /▲ 2 待签 · \/nerv-board 或 Alt\+N/);

  const redAlert = findNodes(
    aboveTree,
    (n) => n.type === "Text" && n.props.color === "red" && collectText(n).includes("▲ 2 待签"),
  );
  assert.equal(redAlert.length, 1, "待审批告警必须以红字高亮渲染");

  // hasSurvey=true 时直接透传 next，不覆盖交互问卷
  const passthrough = await onAbovePrompt(h.$, { props: { hasSurvey: true } }, () => "survey-ui");
  assert.equal(passthrough, "survey-ui");

  // session.end 干净关闭 watch 子进程句柄
  await h.findHandler("session.end")(h.$, {}, (e) => e);
  assert.deepEqual(h.closedTokens, ["tok-1"]);
});

test("Claude Mod /nerv-board 唤起统一 TUI（herdr --overlay / tmux --popup 回落）、无复用器降级与 .catch 兜底", async () => {
  // 1. herdr 环境直接调用 nervctl board --overlay
  const herdrH = createHarness({
    runImpl: async () => ({ exitCode: 0, stdout: "ok", stderr: "" }),
  });
  register(herdrH.on, { nervctlBin: "/usr/local/bin/nervctl", env: { HERDR_ENV: "1" } });
  await herdrH.findHandler("session.start")(herdrH.$, { cwd: "/repo/nerv" }, (e) => e);
  const herdrRes = (await herdrH.findHandler("command.run", { command: NERV_BOARD_COMMAND })(herdrH.$, {
    command: NERV_BOARD_COMMAND,
    args: "",
  })) as { text: string };
  assert.match(herdrRes.text, /已在 herdr 中打开 NERV Board/);
  assert.deepEqual(herdrH.runCalls[0].argv, [
    "/usr/local/bin/nervctl",
    "board",
    "--overlay",
    "--cwd",
    "/repo/nerv",
  ]);
  await herdrH.findHandler("session.end")(herdrH.$, {}, (e) => e);

  // 2. tmux 环境下旧版 nervctl 不识别 --overlay 时自动回落 --popup
  const tmuxH = createHarness({
    runImpl: async (argv) => {
      if (argv.includes("--overlay")) {
        return { exitCode: 2, stdout: "", stderr: "参数解析失败: flag provided but not defined: -overlay" };
      }
      return { exitCode: 0, stdout: "ok", stderr: "" };
    },
  });
  register(tmuxH.on, { nervctlBin: "nervctl", env: { TMUX: "/tmp/tmux-1000/default,1,0" } });
  await tmuxH.findHandler("session.start")(tmuxH.$, { cwd: "/repo/nerv" }, (e) => e);
  const tmuxRes = (await tmuxH.findHandler("command.run", { command: NERV_BOARD_COMMAND })(tmuxH.$, {
    command: NERV_BOARD_COMMAND,
    args: "",
  })) as { text: string };
  assert.match(tmuxRes.text, /已在 tmux 中打开 NERV Board/);
  assert.equal(tmuxH.runCalls.length, 2);
  assert.ok(tmuxH.runCalls[0].argv.includes("--overlay"));
  assert.ok(tmuxH.runCalls[1].argv.includes("--popup"));
  await tmuxH.findHandler("session.end")(tmuxH.$, {}, (e) => e);

  // 3. 无复用器环境：不调用 --overlay/--popup，直接返回集群状态 + nervctl 命令 + Web URL
  const plainH = createHarness({
    readQueue: [{ stream: "stdout", text: `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n` }],
  });
  register(plainH.on, { nervctlBin: "nervctl", env: {} });
  await plainH.findHandler("session.start")(plainH.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();
  const plainRes = (await plainH.findHandler("command.run", { command: NERV_BOARD_COMMAND })(plainH.$, {
    command: NERV_BOARD_COMMAND,
    args: "",
  })) as { text: string };
  assert.equal(plainH.runCalls.length, 0);
  assert.match(plainRes.text, /sw:3 ag:5/);
  assert.match(plainRes.text, /▲ 2 待签/);
  assert.match(plainRes.text, /未检测到 herdr\/tmux/);
  assert.match(plainRes.text, /`nervctl`/);
  assert.match(plainRes.text, /http:\/\/127\.0\.0\.1:4173/);

  // status 与 refresh 子参数正常返回状态摘要
  const statusRes = (await plainH.findHandler("command.run", { command: NERV_BOARD_COMMAND })(plainH.$, {
    command: NERV_BOARD_COMMAND,
    args: "status",
  })) as { text: string };
  assert.doesNotMatch(statusRes.text, /未检测到 herdr\/tmux/);
  assert.match(statusRes.text, /sw:3 ag:5/);
  const refreshRes = (await plainH.findHandler("command.run", { command: NERV_BOARD_COMMAND })(plainH.$, {
    command: NERV_BOARD_COMMAND,
    args: "refresh",
  })) as { text: string };
  assert.equal(plainH.runCalls.length, 1);
  assert.deepEqual(plainH.runCalls[0].argv, ["nervctl", "board", "--json", "--cwd", "/repo/nerv"]);
  assert.match(refreshRes.text, /sw:3 ag:5/);
  await plainH.findHandler("session.end")(plainH.$, {}, (e) => e);

  // 4. 链式 .catch 异常兜底（gating hook）且真实非零退出抛错交由 .catch 格式化
  const failH = createHarness({
    runImpl: async () => ({ exitCode: 1, stdout: "", stderr: "herdr socket refused" }),
  });
  register(failH.on, { nervctlBin: "nervctl", env: { HERDR_ENV: "1" } });
  const cmdEntry = failH.handlers.find(
    (entry) => entry.event === "command.run" && entry.matcher?.command === NERV_BOARD_COMMAND,
  );
  assert.ok(cmdEntry?.catchFn, "command.run{command=nerv-board} 必须链式注册 .catch 处理器");
  await assert.rejects(
    () => cmdEntry.fn(failH.$, { command: NERV_BOARD_COMMAND, args: "" }) as Promise<unknown>,
    /herdr socket refused/,
  );
  const caught = cmdEntry.catchFn!(failH.$, new Error("herdr socket refused")) as { text: string };
  assert.match(caught.text, /打开 NERV Board 失败：herdr socket refused/);
  await failH.findHandler("session.end")(failH.$, {}, (e) => e);
});

test("Claude Mod Watch 错误帧降级与恢复：保留缓存计数并标注离线原因", async () => {
  const h = createHarness();
  register(h.on, { env: {} });

  await h.findHandler("session.start")(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();
  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });

  // 初始离线态收到错误帧
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify({ error: "initial hub down" })}\n` });
  await flushMicrotasks();
  assert.match(collectText(await onAbovePrompt(h.$, { props: {} }, () => null)), /离线.*initial hub down/);

  // 收到正常快照转在线
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n` });
  await flushMicrotasks();
  assert.match(collectText(await onAbovePrompt(h.$, { props: {} }, () => null)), /● NERV.*sw:3 ag:5/);

  // 在线态收到错误帧：转离线并保留缓存计数
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify({ error: "rpc dial refused" })}\n` });
  await flushMicrotasks();
  const degraded = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(degraded, /○ NERV\(离线:rpc dial refused\)/);
  assert.match(degraded, /sw:3 ag:5/);

  // 再次收到快照恢复在线
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n` });
  await flushMicrotasks();
  assert.match(collectText(await onAbovePrompt(h.$, { props: {} }, () => null)), /● NERV/);

  await h.findHandler("session.end")(h.$, {}, (e) => e);
});

test("Claude Mod 无 $.process.open 回落轮询与 ENOENT 离线重连清理", async () => {
  // 1. 不支持 $.process.open 时回落 $.clock.every 定时轮询
  const pollH = createHarness({ supportProcessOpen: false });
  register(pollH.on, { pollIntervalMs: 1500, env: {} });
  await pollH.findHandler("session.start")(pollH.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  assert.equal(pollH.everyTimers.length, 1);
  assert.equal(pollH.everyTimers[0].ms, 1500);
  assert.deepEqual(pollH.runCalls[0].argv, ["nervctl", "board", "--json", "--cwd", "/repo/nerv"]);
  pollH.everyTimers[0].fn();
  await flushMicrotasks();
  assert.equal(pollH.runCalls.length, 2);
  await pollH.findHandler("session.end")(pollH.$, {}, (e) => e);
  assert.equal(pollH.everyTimers[0].cancelled, true);

  // 2. open 抛 ENOENT 时优雅展示离线并安排重连，session.end 取消定时器
  const offlineH = createHarness({
    openImpl: async () => {
      throw new Error("spawn nervctl ENOENT");
    },
  });
  register(offlineH.on, { env: {} });
  await offlineH.findHandler("session.start")(offlineH.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  const aboveText = collectText(
    await offlineH.findHandler("ui.render", { component: "AbovePrompt" })(offlineH.$, { props: {} }, () => null),
  );
  assert.match(aboveText, /NERV 离线/);
  assert.match(aboveText, /ENOENT/);
  assert.equal(offlineH.afterTimers.length, 1);

  await offlineH.findHandler("session.end")(offlineH.$, {}, (e) => e);
  assert.equal(offlineH.afterTimers[0].cancelled, true);
});
