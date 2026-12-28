import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import nervPiExtension, {
  completeBoardArgs,
  NERV_PI_COMMAND,
  NERV_PI_SHORTCUT,
  NERV_PI_UI_KEY,
} from "../extension/index.mjs";
import { NERV_PI_EXTENSION_META } from "../src/index";

const SAMPLE_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-pi",
      title: "Pi Native Swarm",
      status: "ACTIVE",
      work_dir: "/repo/nerv",
      agent_count: 2,
      blocked_count: 1,
      pending_card_count: 1,
    },
  ],
  selected_swarm_id: "sw-pi",
  agents: [
    {
      agent_id: "ag-coord",
      name: "coordinator",
      role: "coordinator",
      harness: "pi",
      model: "claude-sonnet",
      status: "RUNNING",
      worktree: "main",
    },
    {
      agent_id: "ag-worker",
      name: "worker-db",
      role: "worker",
      harness: "codex",
      model: "gpt-5",
      status: "BLOCKED",
      worktree: "wt/db",
      pending_card_count: 1,
    },
  ],
  messages: [
    {
      seq: 12,
      from: "coordinator",
      mentions: ["worker-db"],
      text: "请完成 schema 迁移",
      time: "2026-12-28T22:45:00Z",
    },
    {
      seq: 13,
      from: "worker-db",
      mentions: ["coordinator"],
      text: "[done] 迁移单测全绿",
      time: "2026-12-28T22:48:00Z",
    },
  ],
  tasks: [
    { task_id: "tk-1", title: "SQLite 索引优化", status: "DONE", assignee: "worker-db" },
    { task_id: "tk-2", title: "压测验证", status: "IN_PROGRESS", assignee: "worker-db" },
  ],
  inbox_cards: [
    {
      card_id: "ic-1",
      short_code: "P4Q9",
      agent_name: "worker-db",
      summary: "请求执行迁移脚本",
      expires_in_sec: 120,
    },
  ],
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

test("Pi Extension 状态栏/Widget 更新与 theme proxy 抛错守护（兼容 pi-web）", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const spawnCalls: Array<{ bin: string; args: string[] }> = [];

  nervPiExtension(mock.pi, {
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

  // 推送拆片 NDJSON 快照
  const line = `${JSON.stringify(SAMPLE_SNAPSHOT)}\n`;
  child.stdout.emit("data", Buffer.from(line.slice(0, 50)));
  child.stdout.emit("data", Buffer.from(line.slice(50)));

  const latestStatus = String(statusUpdates.at(-1)?.text);
  assert.match(latestStatus, /NERV/);
  assert.match(latestStatus, /sw:1 ag:2/);
  assert.match(latestStatus, /blk:1/);
  assert.match(latestStatus, /!1 待审批/);

  const latestWidget = widgetUpdates.at(-1);
  assert.equal(latestWidget?.key, NERV_PI_UI_KEY);
  assert.deepEqual(latestWidget?.opts, { placement: "aboveEditor" });
  assert.ok(Array.isArray(latestWidget?.lines));
  assert.match((latestWidget?.lines as string[]).join("\n"), /P4Q9/);

  // 推送无待审批且无阻塞快照后，Widget 自动卸载为 undefined
  const calmSnapshot = {
    ...SAMPLE_SNAPSHOT,
    agents: [{ ...SAMPLE_SNAPSHOT.agents[0] }],
    inbox_cards: [],
  };
  child.stdout.emit("data", Buffer.from(`${JSON.stringify(calmSnapshot)}\n`));
  assert.equal(widgetUpdates.at(-1)?.lines, undefined);

  await mock.emit("session_shutdown", {}, ctxWithThrowingTheme);
  assert.equal(child.killed, true);
});

test("Pi Extension 交互浮层：ctx.ui.custom overlay 选项、1/2/3 与 Tab 切页、r 刷新与 q/Esc 关闭", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  let execFileCalls = 0;

  nervPiExtension(mock.pi, {
    spawnImpl: (() => child) as never,
    execFileImpl: ((_bin: string, _args: string[], _opts: unknown, cb: (err: Error | null, stdout: string, stderr: string) => void) => {
      execFileCalls += 1;
      cb(null, JSON.stringify({ ...SAMPLE_SNAPSHOT, updated_at: "2026-12-28T23:00:00Z" }), "");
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

        renderedMembers = component.render(90).join("\n");
        component.handleInput("2");
        renderedBoard = component.render(90).join("\n");
        component.handleInput("\t");
        renderedTasks = component.render(90).join("\n");
        component.handleInput("r");
        await new Promise((r) => setImmediate(r));
        component.handleInput("q");
      },
    },
  };

  await mock.emit("session_start", {}, interactiveCtx);
  child.stdout.emit("data", Buffer.from(`${JSON.stringify(SAMPLE_SNAPSHOT)}\n`));

  await mock.shortcuts.get("alt+n")!.handler(interactiveCtx);

  assert.deepEqual(capturedOverlayOpts, {
    overlay: true,
    overlayOptions: { width: "85%", anchor: "center" },
  });
  assert.match(renderedMembers, /Pi Native Swarm/);
  assert.match(renderedMembers, /worker-db/);
  assert.match(renderedBoard, /#12/);
  assert.match(renderedBoard, /#13/);
  assert.match(renderedTasks, /待审批卡片 \(1\)/);
  assert.match(renderedTasks, /P4Q9/);
  assert.match(renderedTasks, /SQLite 索引优化/);
  assert.equal(execFileCalls, 1);
  assert.ok(renderRequested >= 3);
  assert.equal(overlayClosed, true);

  await mock.emit("session_shutdown", {}, interactiveCtx);
});

test("Pi Extension 离线降级：nervctl 启动报错（ENOENT）时安全降级展示离线信息", async () => {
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
  child.emit("error", new Error("spawn nervctl ENOENT"));

  await mock.commands.get("nerv-board")!.handler("", ctx);
  assert.match(statusHistory.at(-1) ?? "", /NERV 离线/);
  assert.match(offlineOverlayText, /NERV 控制面离线/);
  assert.match(offlineOverlayText, /ENOENT/);

  await mock.emit("session_shutdown", {}, ctx);
});
