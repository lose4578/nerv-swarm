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

// 严格对齐 clients/cli-tui/cmd_board.go BoardSnapshot 真实 JSON Tag 的样本快照
const REAL_BOARD_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-alpha",
      project_id: "proj-nerv",
      project_name: "nerv",
      authority_id: "auth-local",
      home_epoch: 1,
      title: "Wave C Swarm",
      trust_mode: "LOCAL",
      status_badge: "running",
      working_agents: 1,
      waiting_agents: 1,
      blocked_agents: 1,
      pending_cards: 2,
      repo_paths: ["/repo/nerv"],
      cwd_matched: true,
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
      repo_paths: ["/repo/docs"],
      cwd_matched: false,
    },
    {
      swarm_id: "sw-stopped",
      project_id: "proj-archive",
      project_name: "archive",
      title: "Archived Swarm",
      status_badge: "stopped",
      working_agents: 0,
      waiting_agents: 0,
      blocked_agents: 0,
      pending_cards: 0,
      repo_paths: ["/repo/archive"],
      cwd_matched: false,
    },
  ],
  selected_swarm_id: "sw-alpha",
  agents: [
    {
      agent_id: "ag-1",
      swarm_id: "sw-alpha",
      name: "coordinator",
      role: "coordinator",
      harness: "claude",
      model: "opus",
      node_id: "node-1",
      state: "RUNNING",
      runtime_state: "RUNTIME_STATE_WORKING",
      worktree: "main",
      repo_id: "/repo/nerv",
      pending_cards: 0,
    },
    {
      agent_id: "ag-2",
      swarm_id: "sw-alpha",
      name: "worker-tui",
      role: "worker",
      harness: "codex",
      model: "gpt-5",
      node_id: "node-1",
      state: "BLOCKED",
      runtime_state: "RUNTIME_STATE_BLOCKED",
      blocked_kind: "SOVEREIGN_SIGNOFF",
      blocked_reason: "等待主权审批",
      worktree: "wt/tui",
      repo_id: "/repo/nerv",
      pending_cards: 2,
    },
    {
      agent_id: "ag-3",
      swarm_id: "sw-alpha",
      name: "worker-wait",
      role: "worker",
      harness: "pi",
      model: "sonnet",
      state: "WAITING",
      runtime_state: "RUNTIME_STATE_WAITING",
      worktree: "wt/wait",
      pending_cards: 0,
    },
    {
      agent_id: "ag-dead-alpha",
      swarm_id: "sw-alpha",
      name: "old-worker",
      role: "worker",
      harness: "codex",
      state: "DEAD",
      runtime_state: "RUNTIME_STATE_DEAD",
      pending_cards: 0,
    },
    {
      agent_id: "ag-beta-1",
      swarm_id: "sw-beta",
      name: "beta-writer",
      role: "worker",
      harness: "claude",
      state: "RUNNING",
      runtime_state: "RUNTIME_STATE_WORKING",
      pending_cards: 0,
    },
    {
      agent_id: "ag-beta-2",
      swarm_id: "sw-beta",
      name: "beta-reviewer",
      role: "verifier",
      harness: "codex",
      state: "WAITING",
      runtime_state: "RUNTIME_STATE_WAITING",
      pending_cards: 0,
    },
    {
      agent_id: "ag-beta-dead",
      swarm_id: "sw-beta",
      name: "beta-ghost",
      role: "worker",
      harness: "codex",
      state: "DEAD",
      runtime_state: "RUNTIME_STATE_DEAD",
      pending_cards: 0,
    },
  ],
  messages: [
    {
      seq: 71,
      event_uri: "board://auth-local/sw-alpha/1#71",
      channel: "general",
      from: "coordinator",
      intent: "MESSAGE",
      done: false,
      body: "请推进 nervctl board --json --watch",
      mentions: ["worker-tui"],
      created_at: "2026-12-28T22:32:35Z",
    },
    {
      seq: 72,
      event_uri: "board://auth-local/sw-alpha/1#72",
      channel: "general",
      from: "worker-tui",
      intent: "DONE",
      done: true,
      body: "[done] 已完成 TUI 快照流",
      mentions: ["coordinator"],
      created_at: "2026-12-28T22:40:00Z",
    },
  ],
  rooms: [],
  tasks: [
    {
      task_id: "t-1",
      swarm_id: "sw-alpha",
      title: "实现 Claude Mod 侧边栏",
      status: "IN_PROGRESS",
      priority: "P1",
      assignee_agent_id: "rh-anti",
    },
    {
      task_id: "t-2",
      swarm_id: "sw-alpha",
      title: "补齐 Pi 浮层插件",
      status: "DONE",
      priority: "P1",
      assignee_agent_id: "worker-ui",
    },
  ],
  inbox_cards: [
    {
      item_id: "inb-1",
      card_id: "card-1",
      short_code: "A7K2",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      action_type: "git.push",
      summary: "请求执行 git push origin main",
      swarm_id: "sw-alpha",
      agent_id: "ag-2",
      expires_at: "2026-12-28T22:42:35Z",
      expires_in_sec: 95,
      expired: false,
      direct_hint: "nervctl inbox show card-1",
    },
    {
      item_id: "rtblk-01",
      kind: "RUNTIME_BLOCKED",
      summary: "等待工具执行授权",
      swarm_id: "sw-alpha",
      agent_id: "ag-2",
      direct_hint: "nervctl agent explain ag-2",
    },
    {
      item_id: "inb-expired",
      card_id: "card-old",
      short_code: "Z9X1",
      kind: "SOVEREIGN_SIGNOFF",
      state: "APPROVED",
      summary: "历史已审批卡片",
      swarm_id: "sw-alpha",
      agent_id: "ag-2",
      expired: false,
    },
    {
      item_id: "inb-timeout",
      card_id: "card-exp",
      short_code: "E4P8",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      summary: "已过期卡片",
      swarm_id: "sw-alpha",
      agent_id: "ag-2",
      expires_in_sec: 0,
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
    tasks_open: 0,
    tasks_in_progress: 1,
    tasks_blocked: 0,
    tasks_done: 1,
    tasks_total: 2,
  },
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

test("真实 BoardSnapshot 契约与 NDJSON 拆行解析：字段完整对齐 cmd_board.go 且正确识别错误帧", () => {
  const rawLine = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  const part1 = rawLine.slice(0, 64);
  const part2 = rawLine.slice(64);

  const r1 = consumeNdjsonChunk("", part1);
  assert.equal(r1.snapshots.length, 0);
  assert.equal(r1.rest, part1);

  const r2 = consumeNdjsonChunk(r1.rest, part2);
  assert.equal(r2.rest, "");
  assert.equal(r2.errors.length, 0);
  assert.equal(r2.snapshots.length, 1);

  const snap = r2.snapshots[0];
  // 1. 顶部汇总计数严格消费 summary，与 nervctl status --oneline 一致且不把 DEAD 计入活跃
  assert.equal(snap.counts.swarms, 3);
  assert.equal(snap.counts.agents, 5);
  assert.equal(snap.counts.blocked, 1);
  assert.equal(snap.counts.pendingCards, 2);
  assert.equal(snap.counts.dead, 2);

  // 2. BoardSwarmItem 消费 status_badge / working+waiting+blocked / pending_cards / repo_paths
  const alphaSwarm = snap.swarms.find((s) => s.swarmId === "sw-alpha")!;
  assert.equal(alphaSwarm.status, "RUNNING");
  assert.equal(alphaSwarm.workingAgents, 1);
  assert.equal(alphaSwarm.waitingAgents, 1);
  assert.equal(alphaSwarm.blockedAgents, 1);
  assert.equal(alphaSwarm.agentCount, 3);
  assert.equal(alphaSwarm.pendingCardCount, 2);
  assert.deepEqual(alphaSwarm.repoPaths, ["/repo/nerv"]);
  assert.equal(alphaSwarm.workDir, "/repo/nerv");

  const stoppedSwarm = snap.swarms.find((s) => s.swarmId === "sw-stopped")!;
  assert.equal(stoppedSwarm.status, "STOPPED");
  assert.equal(stoppedSwarm.agentCount, 0);

  // 3. BoardAgentItem 按 selected_swarm_id 过滤并区分活跃与 DEAD，正确读取 pending_cards
  assert.equal(snap.activeAgents.length, 3);
  assert.equal(snap.deadAgents.length, 1);
  assert.equal(snap.deadAgents[0].agentId, "ag-dead-alpha");
  assert.ok(snap.selectedAgents.every((a) => a.swarmId === "sw-alpha"));
  const blockedAgent = snap.activeAgents.find((a) => a.agentId === "ag-2")!;
  assert.equal(blockedAgent.pendingCardCount, 2);

  // 4. BoardTaskItem 消费真实 assignee_agent_id，并兼容回退 assignee
  assert.equal(snap.tasks[0].assigneeAgentId, "rh-anti");
  assert.equal(snap.tasks[0].assignee, "rh-anti");
  const fallbackSnap = normalizeBoardSnapshot({
    tasks: [{ task_id: "t-fb", title: "回退任务", status: "OPEN", assignee: "legacy-worker" }],
  });
  assert.equal(fallbackSnap.tasks[0].assignee, "legacy-worker");

  // 5. BoardInboxCard：无 card 的 RUNTIME_BLOCKED 兜底 item_id，且过滤非 OPEN/已过期项
  assert.equal(snap.pendingInboxCards.length, 2);
  const runtimeBlocked = snap.pendingInboxCards.find((c) => c.itemId === "rtblk-01")!;
  assert.equal(runtimeBlocked.shortCode, "rtblk-01");
  // 无 summary 时，待审计数应仅统计过滤后的有效待处理项，而非 inbox_cards 原始长度
  const noSummarySnap = normalizeBoardSnapshot({
    ...REAL_BOARD_SNAPSHOT,
    summary: undefined,
  });
  assert.equal(noSummarySnap.counts.pendingCards, 2);
  assert.equal(noSummarySnap.counts.agents, 5);

  // 6. watch 错误帧 {"error":"...","updated_at":"..."} 归类为错误，禁止当作空快照
  const errChunk = consumeNdjsonChunk(
    "",
    `${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`,
  );
  assert.equal(errChunk.snapshots.length, 0);
  assert.deepEqual(errChunk.errors, ["rpc dial refused"]);
  assert.equal(errChunk.events[0].kind, "error");
  assert.throws(() => normalizeBoardSnapshot({ error: "hub timeout", updated_at: "2026-12-28T23:00:00Z" }), /hub timeout/);
  assert.throws(() => normalizeBoardSnapshot("not-an-object"));
});

test("Claude Mod 核心链路：消费真实快照流、渲染 AbovePrompt（与 status --oneline 一致）与 3 标签 Pane", async () => {
  const line = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  const h = createHarness({
    supportProcessOpen: true,
    readQueue: [
      { stream: "stdout", text: line.slice(0, 80) },
      { stream: "stdout", text: line.slice(80) },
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

  // 2. /nerv-board 命令以 focus + closeOnEscape 打开 Pane，并注册 gating hook .catch 兜底
  const cmdEntry = h.handlers.find(
    (entry) => entry.event === "command.run" && entry.matcher?.command === NERV_BOARD_COMMAND,
  );
  assert.ok(cmdEntry?.catchFn, "command.run{command=nerv-board} 必须链式注册 .catch 处理器");
  const catchRes = cmdEntry.catchFn!(h.$, new Error("ui pane open failed")) as { text: string };
  assert.match(catchRes.text, /打开 NERV Board 失败：ui pane open failed/);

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

  // 3. AbovePrompt 紧凑状态带严格展示 summary 计数 sw:3 ag:5 blk:1 !2 待审批
  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const aboveTree = await onAbovePrompt(h.$, { component: "AbovePrompt", props: {} }, () => null);
  const aboveText = collectText(aboveTree);
  assert.match(aboveText, /● NERV/);
  assert.match(aboveText, /sw:3 ag:5/);
  assert.match(aboveText, /blk:1/);
  assert.match(aboveText, /!2 待审批/);

  // 4. Pane Members 标签仅展示当前 Swarm 成员，区分历史 DEAD，且展示 Agent !2 徽标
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
  assert.match(membersText, /worker-tui.*!2/);
  assert.match(membersText, /历史已结束 \(1\)/);
  assert.doesNotMatch(membersText, /beta-writer/);
  assert.doesNotMatch(membersText, /beta-ghost/);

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

  // 按 Tab 切到 Tasks & Inbox 标签：验证 assignee_agent_id、RUNTIME_BLOCKED item_id 兜底与过滤终态卡
  await onPaneKey(h.$, { component: "Pane", requestId: NERV_BOARD_PANE_ID, key: "tab" }, () => null);
  const tasksTree = await onPaneRender(h.$, {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
    props: { placement: "dock", bodyColumns: 96, scroll: { bodyRows: 20 } },
  });
  const tasksText = collectText(tasksTree);
  assert.match(tasksText, /待审批卡片 \(2\)/);
  assert.match(tasksText, /\[A7K2\]/);
  assert.match(tasksText, /\[rtblk-01\]/);
  assert.doesNotMatch(tasksText, /! \[\]/);
  assert.doesNotMatch(tasksText, /Z9X1/);
  assert.doesNotMatch(tasksText, /E4P8/);
  assert.match(tasksText, /实现 Claude Mod 侧边栏 \(@rh-anti\)/);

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

test("Claude Mod Watch 错误帧降级：无论当前在线或离线，收到 {\"error\":\"...\"} 一律转入离线态并保留缓存摘要", async () => {
  const h = createHarness({ supportProcessOpen: true });
  register(h.on, { nervctlBin: "nervctl" });

  const onSessionStart = h.findHandler("session.start");
  const onAbovePrompt = h.findHandler("ui.render", { component: "AbovePrompt" });
  const onPaneRender = h.findHandler("ui.render", {
    component: "Pane",
    requestId: NERV_BOARD_PANE_ID,
  });

  await onSessionStart(h.$, { cwd: "/repo/nerv" }, (e) => e);
  await flushMicrotasks();

  // 1. 初始离线态收到错误帧：仍保持离线且展示错误原因，不产生空快照
  h.pushReadPiece({
    stream: "stdout",
    text: `${JSON.stringify({ error: "initial hub down", updated_at: "2026-12-28T22:59:00Z" })}\n`,
  });
  await flushMicrotasks();
  const initAbove = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(initAbove, /离线/);
  assert.match(initAbove, /initial hub down/);

  // 2. 收到正常快照进入在线态
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n` });
  await flushMicrotasks();
  const onlineAbove = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(onlineAbove, /● NERV/);
  assert.match(onlineAbove, /sw:3 ag:5/);

  // 3. 在线态收到 watch 错误帧：必须切回离线态、标注原因并完整保留上次缓存计数与成员数据
  h.pushReadPiece({
    stream: "stdout",
    text: `${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`,
  });
  await flushMicrotasks();

  const degradedAbove = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(degradedAbove, /○ NERV\(离线:rpc dial refused\)/);
  assert.match(degradedAbove, /sw:3 ag:5/);

  const degradedPane = collectText(
    await onPaneRender(h.$, {
      component: "Pane",
      requestId: NERV_BOARD_PANE_ID,
      props: { placement: "dock", bodyColumns: 96, scroll: { bodyRows: 20 } },
    }),
  );
  assert.match(degradedPane, /离线降级：rpc dial refused（显示最近快照）/);
  assert.match(degradedPane, /Wave C Swarm/);
  assert.match(degradedPane, /worker-tui/);

  // 4. 后续恢复推送正常快照后重新回到在线态
  h.pushReadPiece({ stream: "stdout", text: `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n` });
  await flushMicrotasks();
  const recoveredAbove = collectText(await onAbovePrompt(h.$, { props: {} }, () => null));
  assert.match(recoveredAbove, /● NERV/);

  const onSessionEnd = h.findHandler("session.end");
  await onSessionEnd(h.$, {}, (e) => e);
});

test("Claude Mod 无 $.process.open 时平滑回落至 $.clock.every 轮询 nervctl board --json", async () => {
  const h = createHarness({
    supportProcessOpen: false,
    runImpl: async () => ({
      exitCode: 0,
      stdout: JSON.stringify(REAL_BOARD_SNAPSHOT),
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
  assert.match(aboveText, /sw:3 ag:5/);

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
