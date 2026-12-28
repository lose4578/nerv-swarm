import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import nervPiExtension, {
  completeBoardArgs,
  consumeNdjsonChunk,
  NERV_PI_COMMAND,
  NERV_PI_SHORTCUT,
  NERV_PI_UI_KEY,
  normalizeBoardSnapshot,
} from "../extension/index.mjs";
import { NERV_PI_EXTENSION_META } from "../src/index";

// 严格对齐 clients/cli-tui/cmd_board.go BoardSnapshot 真实 JSON Tag 的样本快照
const REAL_BOARD_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-pi",
      project_id: "proj-nerv",
      project_name: "nerv",
      authority_id: "auth-local",
      home_epoch: 1,
      title: "Pi Native Swarm",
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
      swarm_id: "sw-other",
      project_id: "proj-other",
      project_name: "other",
      title: "Other Swarm",
      status_badge: "running",
      working_agents: 2,
      waiting_agents: 0,
      blocked_agents: 0,
      pending_cards: 0,
      repo_paths: ["/repo/other"],
      cwd_matched: false,
    },
    {
      swarm_id: "sw-stopped",
      project_id: "proj-stopped",
      project_name: "stopped",
      title: "Stopped Swarm",
      status_badge: "stopped",
      working_agents: 0,
      waiting_agents: 0,
      blocked_agents: 0,
      pending_cards: 0,
      repo_paths: ["/repo/stopped"],
      cwd_matched: false,
    },
  ],
  selected_swarm_id: "sw-pi",
  agents: [
    {
      agent_id: "ag-coord",
      swarm_id: "sw-pi",
      name: "coordinator",
      role: "coordinator",
      harness: "pi",
      model: "claude-sonnet",
      state: "RUNNING",
      runtime_state: "RUNTIME_STATE_WORKING",
      worktree: "main",
      repo_id: "/repo/nerv",
      pending_cards: 0,
    },
    {
      agent_id: "ag-worker",
      swarm_id: "sw-pi",
      name: "worker-db",
      role: "worker",
      harness: "codex",
      model: "gpt-5",
      state: "BLOCKED",
      runtime_state: "RUNTIME_STATE_BLOCKED",
      blocked_kind: "SOVEREIGN_SIGNOFF",
      blocked_reason: "等待迁移审批",
      worktree: "wt/db",
      repo_id: "/repo/nerv",
      pending_cards: 2,
    },
    {
      agent_id: "ag-wait",
      swarm_id: "sw-pi",
      name: "worker-test",
      role: "verifier",
      harness: "claude",
      state: "WAITING",
      runtime_state: "RUNTIME_STATE_WAITING",
      pending_cards: 0,
    },
    {
      agent_id: "ag-dead-pi",
      swarm_id: "sw-pi",
      name: "legacy-worker",
      role: "worker",
      harness: "codex",
      state: "DEAD",
      runtime_state: "RUNTIME_STATE_DEAD",
      pending_cards: 0,
    },
    {
      agent_id: "ag-other-1",
      swarm_id: "sw-other",
      name: "other-runner-1",
      role: "worker",
      harness: "claude",
      state: "RUNNING",
      runtime_state: "RUNTIME_STATE_WORKING",
      pending_cards: 0,
    },
    {
      agent_id: "ag-other-2",
      swarm_id: "sw-other",
      name: "other-runner-2",
      role: "worker",
      harness: "codex",
      state: "RUNNING",
      runtime_state: "RUNTIME_STATE_WORKING",
      pending_cards: 0,
    },
    {
      agent_id: "ag-other-dead",
      swarm_id: "sw-other",
      name: "other-ghost",
      role: "worker",
      harness: "codex",
      state: "DEAD",
      runtime_state: "RUNTIME_STATE_DEAD",
      pending_cards: 0,
    },
  ],
  messages: [
    {
      seq: 12,
      event_uri: "board://auth-local/sw-pi/1#12",
      channel: "general",
      from: "coordinator",
      intent: "MESSAGE",
      done: false,
      body: "请完成 schema 迁移",
      mentions: ["worker-db"],
      created_at: "2026-12-28T22:45:00Z",
    },
    {
      seq: 13,
      event_uri: "board://auth-local/sw-pi/1#13",
      channel: "general",
      from: "worker-db",
      intent: "DONE",
      done: true,
      body: "[done] 迁移单测全绿",
      mentions: ["coordinator"],
      created_at: "2026-12-28T22:48:00Z",
    },
  ],
  rooms: [],
  tasks: [
    {
      task_id: "tk-1",
      swarm_id: "sw-pi",
      title: "SQLite 索引优化",
      status: "DONE",
      priority: "P1",
      assignee_agent_id: "worker-db",
    },
    {
      task_id: "tk-2",
      swarm_id: "sw-pi",
      title: "压测验证",
      status: "IN_PROGRESS",
      priority: "P1",
      assignee_agent_id: "rh-anti",
    },
  ],
  inbox_cards: [
    {
      item_id: "inb-pi-1",
      card_id: "ic-1",
      short_code: "P4Q9",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      action_type: "db.migrate",
      summary: "请求执行迁移脚本",
      swarm_id: "sw-pi",
      agent_id: "ag-worker",
      expires_at: "2026-12-28T22:51:00Z",
      expires_in_sec: 120,
      expired: false,
      direct_hint: "nervctl inbox show ic-1",
    },
    {
      item_id: "rtblk-pi-9",
      kind: "RUNTIME_BLOCKED",
      summary: "等待宿主工具放行",
      swarm_id: "sw-pi",
      agent_id: "ag-worker",
      direct_hint: "nervctl agent explain ag-worker",
    },
    {
      item_id: "inb-approved",
      card_id: "ic-old",
      short_code: "DONE1",
      kind: "SOVEREIGN_SIGNOFF",
      state: "APPROVED",
      summary: "已批准卡片",
      swarm_id: "sw-pi",
      agent_id: "ag-worker",
      expired: false,
    },
    {
      item_id: "inb-expired",
      card_id: "ic-exp",
      short_code: "EXP99",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      summary: "已过期卡片",
      swarm_id: "sw-pi",
      agent_id: "ag-worker",
      expires_in_sec: 0,
      expired: true,
    },
  ],
  summary: {
    swarms_total: 3,
    live_agents: 5,
    working_agents: 3,
    waiting_agents: 1,
    blocked_agents: 1,
    dead_agents: 2,
    pending_cards: 2,
    tasks_open: 0,
    tasks_in_progress: 1,
    tasks_blocked: 0,
    tasks_done: 1,
    tasks_total: 2,
  },
  updated_at: "2026-12-28T22:49:00Z",
};

class FakeChildProcess extends EventEmitter {
  stdout = new EventEmitter();
  stderr = new EventEmitter();
  killed = false;

  kill() {
    this.killed = true;
    return true;
  }
}

function createMockPi() {
  const shortcuts = new Map<string, { description: string; handler: (ctx: unknown) => Promise<void> }>();
  const commands = new Map<
    string,
    {
      description: string;
      getArgumentCompletions?: (prefix: string) => unknown;
      handler: (args: string, ctx: unknown) => Promise<void>;
    }
  >();
  const events = new Map<string, Array<(event: unknown, ctx: unknown) => Promise<void>>>();

  return {
    shortcuts,
    commands,
    events,
    pi: {
      registerShortcut(key: string, spec: { description: string; handler: (ctx: unknown) => Promise<void> }) {
        shortcuts.set(key, spec);
      },
      registerCommand(
        name: string,
        spec: {
          description: string;
          getArgumentCompletions?: (prefix: string) => unknown;
          handler: (args: string, ctx: unknown) => Promise<void>;
        },
      ) {
        commands.set(name, spec);
      },
      on(event: string, fn: (event: unknown, ctx: unknown) => Promise<void>) {
        const list = events.get(event) ?? [];
        list.push(fn);
        events.set(event, list);
      },
    },
    async emit(event: string, payload: unknown, ctx: unknown) {
      for (const fn of events.get(event) ?? []) {
        await fn(payload, ctx);
      }
    },
  };
}

test("Pi Extension 真实 BoardSnapshot 契约与错误帧校验：对齐 cmd_board.go JSON Tag", () => {
  const snap = normalizeBoardSnapshot(REAL_BOARD_SNAPSHOT);

  assert.equal(snap.counts.swarms, 3);
  assert.equal(snap.counts.agents, 5);
  assert.equal(snap.counts.blocked, 1);
  assert.equal(snap.counts.pendingCards, 2);
  assert.equal(snap.counts.dead, 2);

  const stopped = snap.swarms.find((s) => s.swarmId === "sw-stopped")!;
  assert.equal(stopped.status, "STOPPED");
  assert.equal(stopped.agentCount, 0);
  assert.deepEqual(stopped.repoPaths, ["/repo/stopped"]);

  const selected = snap.swarms.find((s) => s.swarmId === "sw-pi")!;
  assert.equal(selected.workingAgents, 1);
  assert.equal(selected.waitingAgents, 1);
  assert.equal(selected.blockedAgents, 1);
  assert.equal(selected.agentCount, 3);
  assert.equal(selected.pendingCardCount, 2);

  // 当前 Swarm 视图过滤与 DEAD 隔离
  assert.equal(snap.activeAgents.length, 3);
  assert.equal(snap.deadAgents.length, 1);
  assert.ok(snap.selectedAgents.every((a) => a.swarmId === "sw-pi"));
  assert.equal(snap.activeAgents.find((a) => a.agentId === "ag-worker")?.pendingCardCount, 2);

  // 任务 assignee_agent_id 与回退 assignee
  assert.equal(snap.tasks[1].assigneeAgentId, "rh-anti");
  assert.equal(snap.tasks[1].assignee, "rh-anti");

  // 收件箱 RUNTIME_BLOCKED 兜底 item_id 且过滤非 OPEN/已过期项
  assert.equal(snap.pendingInboxCards.length, 2);
  assert.equal(
    snap.pendingInboxCards.find((c) => c.itemId === "rtblk-pi-9")?.shortCode,
    "rtblk-pi-9",
  );

  // Watch 错误帧必须识别为错误而非空快照
  const errRes = consumeNdjsonChunk(
    "",
    `${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`,
  );
  assert.equal(errRes.snapshots.length, 0);
  assert.deepEqual(errRes.errors, ["rpc dial refused"]);
  assert.equal(errRes.events[0].kind, "error");
  assert.throws(
    () => normalizeBoardSnapshot({ error: "connect refused", updated_at: "2026-12-28T23:00:00Z" }),
    /connect refused/,
  );
});

test("Pi Extension 注册快捷键 alt+n 与零 LLM 命令 /nerv-board，元数据一致", () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const ctrl = nervPiExtension(mock.pi, {
    spawnImpl: (() => child) as never,
  });

  assert.equal(NERV_PI_EXTENSION_META.shortcut, NERV_PI_SHORTCUT);
  assert.equal(NERV_PI_EXTENSION_META.command, NERV_PI_COMMAND);
  assert.ok(mock.shortcuts.has("alt+n"));
  assert.ok(mock.commands.has("nerv-board"));
  assert.deepEqual(completeBoardArgs("ta"), [{ value: "tasks", label: "tasks" }]);

  ctrl.stopWatch();
});

test("Pi Extension hasUI=false 防护：无交互 UI 时安全降级，不调用 custom/setStatus/setWidget 且不抛错", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const ctrl = nervPiExtension(mock.pi, {
    spawnImpl: (() => child) as never,
  });

  let customCalled = false;
  let statusCalled = false;
  let widgetCalled = false;
  const notices: string[] = [];

  const headlessCtx = {
    hasUI: false,
    cwd: "/repo/nerv",
    ui: {
      custom: async () => {
        customCalled = true;
      },
      setStatus: () => {
        statusCalled = true;
      },
      setWidget: () => {
        widgetCalled = true;
      },
      notify: (msg: string) => {
        notices.push(msg);
      },
    },
  };

  await mock.emit("session_start", {}, headlessCtx);
  await mock.shortcuts.get("alt+n")!.handler(headlessCtx);
  await mock.commands.get("nerv-board")!.handler("tasks", headlessCtx);

  assert.equal(customCalled, false);
  assert.equal(statusCalled, false);
  assert.equal(widgetCalled, false);
  assert.ok(notices.some((n) => n.includes("无交互 UI")));

  await mock.emit("session_shutdown", {}, headlessCtx);
  assert.equal(child.killed, true);
  ctrl.stopWatch();
});

test("Pi Extension 状态栏/Widget 更新、theme proxy 抛错守护与 Watch 错误帧转入离线态", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const spawnCalls: Array<{ bin: string; args: string[] }> = [];

  const ctrl = nervPiExtension(mock.pi, {
    nervctlBin: "/opt/bin/nervctl",
    spawnImpl: ((bin: string, args: string[]) => {
      spawnCalls.push({ bin, args });
      return child;
    }) as never,
  });

  const statusUpdates: Array<{ key: string; text: unknown }> = [];
  const widgetUpdates: Array<{ key: string; lines: unknown; opts: unknown }> = [];

  // 模拟 pi-web 在 initTheme 前访问 ctx.ui.theme 抛错
  const ctxWithThrowingTheme = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      get theme() {
        throw new Error("theme proxy not initialized");
      },
      setStatus(key: string, text: unknown) {
        statusUpdates.push({ key, text });
      },
      setWidget(key: string, lines: unknown, opts: unknown) {
        widgetUpdates.push({ key, lines, opts });
      },
      custom: async () => undefined,
    },
  };

  await mock.emit("session_start", {}, ctxWithThrowingTheme);
  assert.equal(spawnCalls.length, 1);
  assert.equal(spawnCalls[0].bin, "/opt/bin/nervctl");
  assert.deepEqual(spawnCalls[0].args, [
    "board",
    "--json",
    "--watch",
    "--interval",
    "2s",
    "--cwd",
    "/repo/nerv",
  ]);

  // 初始离线状态仍安全写入状态栏
  assert.equal(statusUpdates.at(-1)?.key, NERV_PI_UI_KEY);
  assert.match(String(statusUpdates.at(-1)?.text), /NERV 离线/);

  // 推送拆片真实 NDJSON 快照
  const line = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  child.stdout.emit("data", Buffer.from(line.slice(0, 70)));
  child.stdout.emit("data", Buffer.from(line.slice(70)));

  const latestStatus = String(statusUpdates.at(-1)?.text);
  assert.match(latestStatus, /● NERV/);
  assert.match(latestStatus, /sw:3 ag:5/);
  assert.match(latestStatus, /blk:1/);
  assert.match(latestStatus, /!2 待审批/);

  const latestWidget = widgetUpdates.at(-1);
  assert.equal(latestWidget?.key, NERV_PI_UI_KEY);
  assert.deepEqual(latestWidget?.opts, { placement: "aboveEditor" });
  assert.ok(Array.isArray(latestWidget?.lines));
  assert.match((latestWidget?.lines as string[]).join("\n"), /P4Q9/);

  // 在线态收到 watch 错误帧：必须转入离线并保留缓存摘要，禁止当作在线空快照清空缓存
  child.stdout.emit(
    "data",
    Buffer.from(`${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`),
  );
  assert.equal(ctrl.getState().online, false);
  assert.equal(ctrl.getState().lastError, "rpc dial refused");
  assert.ok(ctrl.getState().snapshot);
  const offlineStatus = String(statusUpdates.at(-1)?.text);
  assert.match(offlineStatus, /○ NERV\(离线\)/);
  assert.match(offlineStatus, /sw:3 ag:5/);
  const offlineWidgetLines = widgetUpdates.at(-1)?.lines as string[];
  assert.match(offlineWidgetLines.join("\n"), /rpc dial refused/);

  // 推送无待审批且无阻塞快照后，恢复在线且 Widget 自动卸载为 undefined
  const calmSnapshot = {
    ...REAL_BOARD_SNAPSHOT,
    agents: [REAL_BOARD_SNAPSHOT.agents[0]],
    inbox_cards: [],
    summary: {
      ...REAL_BOARD_SNAPSHOT.summary,
      live_agents: 1,
      blocked_agents: 0,
      pending_cards: 0,
    },
  };
  child.stdout.emit("data", Buffer.from(`${JSON.stringify(calmSnapshot)}\n`));
  assert.equal(ctrl.getState().online, true);
  assert.equal(widgetUpdates.at(-1)?.lines, undefined);

  await mock.emit("session_shutdown", {}, ctxWithThrowingTheme);
  assert.equal(child.killed, true);
});

test("Pi Extension 交互浮层：ctx.ui.custom overlay、按选中群过滤与 3 标签真实字段渲染", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  let execFileCalls = 0;

  nervPiExtension(mock.pi, {
    spawnImpl: (() => child) as never,
    execFileImpl: ((_bin: string, _args: string[], _opts: unknown, cb: (err: Error | null, stdout: string, stderr: string) => void) => {
      execFileCalls += 1;
      cb(null, JSON.stringify({ ...REAL_BOARD_SNAPSHOT, updated_at: "2026-12-28T23:00:00Z" }), "");
    }) as never,
  });

  let capturedOverlayOpts: unknown = null;
  let renderRequested = 0;
  let overlayClosed = false;
  let renderedMembers = "";
  let renderedBoard = "";
  let renderedTasks = "";

  const interactiveCtx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      theme: { fg: (_role: string, text: string) => text },
      setStatus() {},
      setWidget() {},
      async custom(
        factory: (
          tui: { requestRender: () => void },
          theme: { fg: (role: string, text: string) => string },
          keybindings: { matches: (data: string, action: string) => boolean },
          done: (value: unknown) => void,
        ) => {
          render: (width: number) => string[];
          handleInput: (data: string) => void;
          dispose?: () => void;
        },
        opts: unknown,
      ) {
        capturedOverlayOpts = opts;
        const component = factory(
          {
            requestRender: () => {
              renderRequested += 1;
            },
          },
          { fg: (_role, text) => text },
          { matches: (data, action) => action === "selectCancel" && data === "\x1b" },
          () => {
            overlayClosed = true;
          },
        );

        renderedMembers = component.render(96).join("\n");
        component.handleInput("2");
        renderedBoard = component.render(96).join("\n");
        component.handleInput("\t");
        renderedTasks = component.render(96).join("\n");
        component.handleInput("r");
        await new Promise((r) => setImmediate(r));
        component.handleInput("q");
      },
    },
  };

  await mock.emit("session_start", {}, interactiveCtx);
  child.stdout.emit("data", Buffer.from(`${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`));

  await mock.shortcuts.get("alt+n")!.handler(interactiveCtx);

  assert.deepEqual(capturedOverlayOpts, {
    overlay: true,
    overlayOptions: { width: "85%", anchor: "center" },
  });
  // Members 标签仅含当前 Swarm 成员，区分历史 DEAD 且展示 !2 待审徽标
  assert.match(renderedMembers, /Pi Native Swarm/);
  assert.match(renderedMembers, /worker-db.*!2/);
  assert.match(renderedMembers, /历史已结束 \(1\)/);
  assert.doesNotMatch(renderedMembers, /other-runner-1/);
  assert.doesNotMatch(renderedMembers, /other-ghost/);

  // Board 标签展示真实 body 与 created_at
  assert.match(renderedBoard, /#12/);
  assert.match(renderedBoard, /#13/);

  // Tasks & Inbox 标签展示 RUNTIME_BLOCKED item_id 兜底、assignee_agent_id 并过滤终态卡
  assert.match(renderedTasks, /待审批卡片 \(2\)/);
  assert.match(renderedTasks, /\[P4Q9\]/);
  assert.match(renderedTasks, /\[rtblk-pi-9\]/);
  assert.doesNotMatch(renderedTasks, /! \[\]/);
  assert.doesNotMatch(renderedTasks, /DONE1/);
  assert.doesNotMatch(renderedTasks, /EXP99/);
  assert.match(renderedTasks, /压测验证 \(@rh-anti\)/);
  assert.match(renderedTasks, /SQLite 索引优化/);
  assert.equal(execFileCalls, 1);
  assert.ok(renderRequested >= 3);
  assert.equal(overlayClosed, true);

  await mock.emit("session_shutdown", {}, interactiveCtx);
});

test("Pi Extension 离线降级：nervctl 启动报错（ENOENT）或离线态收到错误帧均安全降级展示离线信息", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();

  nervPiExtension(mock.pi, {
    retryDelayMs: 60_000,
    spawnImpl: (() => child) as never,
  });

  const statusHistory: string[] = [];
  let offlineOverlayText = "";

  const ctx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      theme: { fg: (_role: string, text: string) => text },
      setStatus: (_k: string, text: string) => {
        statusHistory.push(text);
      },
      setWidget: () => {},
      async custom(
        factory: (
          tui: { requestRender: () => void },
          theme: { fg: (role: string, text: string) => string },
          keybindings: unknown,
          done: (v: unknown) => void,
        ) => { render: (w: number) => string[]; handleInput: (d: string) => void },
      ) {
        const comp = factory(
          { requestRender: () => {} },
          { fg: (_r, t) => t },
          null,
          () => {},
        );
        offlineOverlayText = comp.render(70).join("\n");
        comp.handleInput("\x1b");
      },
    },
  };

  await mock.emit("session_start", {}, ctx);
  child.stdout.emit(
    "data",
    Buffer.from(`${JSON.stringify({ error: "dial unix failed", updated_at: "2026-12-28T23:00:00Z" })}\n`),
  );
  assert.match(statusHistory.at(-1) ?? "", /NERV 离线/);

  child.emit("error", new Error("spawn nervctl ENOENT"));

  await mock.commands.get("nerv-board")!.handler("", ctx);
  assert.match(statusHistory.at(-1) ?? "", /NERV 离线/);
  assert.match(offlineOverlayText, /NERV 控制面离线/);
  assert.match(offlineOverlayText, /ENOENT/);

  await mock.emit("session_shutdown", {}, ctx);
});
