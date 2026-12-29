import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";
import nervPiExtension, {
  completeBoardArgs,
  consumeNdjsonChunk,
  detectTermMultiplexer,
  NERV_PI_COMMAND,
  NERV_PI_SHORTCUT,
  NERV_PI_UI_KEY,
  normalizeBoardSnapshot,
} from "../extension/index.mjs";
import { NERV_PI_EXTENSION_META } from "../src/index";

// 对齐 clients/cli-tui/cmd_board.go BoardSnapshot 真实 JSON Tag 的样本快照
const REAL_BOARD_SNAPSHOT = {
  swarms: [
    {
      swarm_id: "sw-pi",
      project_id: "proj-nerv",
      project_name: "nerv",
      title: "Pi Native Swarm",
      status_badge: "running",
      working_agents: 1,
      waiting_agents: 1,
      blocked_agents: 1,
      pending_cards: 2,
    },
  ],
  selected_swarm_id: "sw-pi",
  agents: [
    { agent_id: "ag-coord", swarm_id: "sw-pi", name: "coordinator", state: "RUNNING" },
    { agent_id: "ag-worker", swarm_id: "sw-pi", name: "worker-db", state: "BLOCKED" },
    { agent_id: "ag-wait", swarm_id: "sw-pi", name: "worker-test", state: "WAITING" },
    { agent_id: "ag-dead", swarm_id: "sw-pi", name: "legacy-worker", state: "DEAD" },
  ],
  inbox_cards: [
    {
      item_id: "inb-pi-1",
      card_id: "ic-1",
      short_code: "P4Q9",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      agent_name: "worker-db",
      summary: "请求执行迁移脚本",
      expired: false,
    },
    {
      item_id: "rtblk-pi-9",
      kind: "RUNTIME_BLOCKED",
      summary: "等待宿主工具放行",
    },
    {
      item_id: "inb-approved",
      card_id: "ic-old",
      short_code: "DONE1",
      kind: "SOVEREIGN_SIGNOFF",
      state: "APPROVED",
      summary: "已批准卡片",
      expired: false,
    },
    {
      item_id: "inb-expired",
      card_id: "ic-exp",
      short_code: "EXP99",
      kind: "SOVEREIGN_SIGNOFF",
      state: "OPEN",
      summary: "已过期卡片",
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
  },
  web_url: "http://127.0.0.1:4173/?swarm=sw-pi",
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
      for (const fn of events.get(event) ?? []) await fn(payload, ctx);
    },
  };
}

test("Pi Extension BoardSnapshot 契约、错误帧校验与终端复用器探测", () => {
  assert.equal(detectTermMultiplexer({ HERDR_ENV: "1", TMUX: "/tmp/tmux" }), "herdr");
  assert.equal(detectTermMultiplexer({ TMUX: "/tmp/tmux-1000/default,1,0" }), "tmux");
  assert.equal(detectTermMultiplexer({}), null);

  const snap = normalizeBoardSnapshot(REAL_BOARD_SNAPSHOT);
  assert.equal(snap.selectedSwarmTitle, "Pi Native Swarm");
  assert.equal(snap.webUrl, "http://127.0.0.1:4173/?swarm=sw-pi");
  assert.deepEqual(snap.counts, { swarms: 3, agents: 5, blocked: 1, pendingCards: 2 });
  assert.equal(snap.topPendingCard?.shortCode, "P4Q9");

  // 仅存在 RUNTIME_BLOCKED 无 card_id 时以 item_id 兜底
  const rtSnap = normalizeBoardSnapshot({
    inbox_cards: [REAL_BOARD_SNAPSHOT.inbox_cards[1], REAL_BOARD_SNAPSHOT.inbox_cards[2], REAL_BOARD_SNAPSHOT.inbox_cards[3]],
  });
  assert.equal(rtSnap.counts.pendingCards, 1);
  assert.equal(rtSnap.topPendingCard?.shortCode, "rtblk-pi-9");

  // watch 错误帧必须抛错，严禁当作在线空快照
  const errRes = consumeNdjsonChunk(
    "",
    `${JSON.stringify({ error: "rpc dial refused", updated_at: "2026-12-28T23:00:00Z" })}\n`,
  );
  assert.equal(errRes.snapshots.length, 0);
  assert.deepEqual(errRes.errors, ["rpc dial refused"]);
  assert.throws(() => normalizeBoardSnapshot({ error: "connect refused" }), /connect refused/);
});

test("Pi Extension 注册快捷键 alt+n 与零 LLM 命令 /nerv-board，元数据与补全一致", () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const ctrl = nervPiExtension(mock.pi, { spawnImpl: (() => child) as never, env: {} });

  assert.equal(NERV_PI_EXTENSION_META.shortcut, NERV_PI_SHORTCUT);
  assert.equal(NERV_PI_EXTENSION_META.command, NERV_PI_COMMAND);
  assert.equal(NERV_PI_EXTENSION_META.statusKey, NERV_PI_UI_KEY);
  assert.ok(mock.shortcuts.has("alt+n"));
  assert.ok(mock.commands.has("nerv-board"));
  assert.deepEqual(completeBoardArgs("re"), [{ value: "refresh", label: "refresh" }]);
  assert.deepEqual(completeBoardArgs("st"), [{ value: "status", label: "status" }]);

  ctrl.stopWatch();
});

test("Pi Extension hasUI=false 防护：无交互 UI 时绝不调 setStatus/setWidget/custom/TUI 启动，退出清理进程", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  let execCalls = 0;
  const ctrl = nervPiExtension(mock.pi, {
    env: { HERDR_ENV: "1" },
    spawnImpl: (() => child) as never,
    execFileImpl: ((() => { execCalls += 1; }) as never),
  });

  let customCalled = false;
  let statusCalled = false;
  let widgetCalled = false;
  const notices: string[] = [];

  const headlessCtx = {
    hasUI: false,
    cwd: "/repo/nerv",
    ui: {
      custom: async () => { customCalled = true; },
      setStatus: () => { statusCalled = true; },
      setWidget: () => { widgetCalled = true; },
      notify: (msg: string) => void notices.push(msg),
    },
  };

  await mock.emit("session_start", {}, headlessCtx);
  await mock.shortcuts.get("alt+n")!.handler(headlessCtx);
  await mock.commands.get("nerv-board")!.handler("", headlessCtx);

  assert.equal(customCalled, false);
  assert.equal(statusCalled, false);
  assert.equal(widgetCalled, false);
  assert.equal(execCalls, 0);
  assert.ok(notices.some((n) => n.includes("无交互 UI")));

  await mock.emit("session_shutdown", {}, headlessCtx);
  assert.equal(child.killed, true);
  ctrl.stopWatch();
});

test("Pi Extension 状态栏徽标、aboveEditor 待签告警、theme proxy 抛错守护与错误帧降级", async () => {
  const mock = createMockPi();
  const child = new FakeChildProcess();
  const spawnCalls: Array<{ bin: string; args: string[] }> = [];

  const ctrl = nervPiExtension(mock.pi, {
    nervctlBin: "/opt/bin/nervctl",
    env: {},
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
      setStatus: (key: string, text: unknown) => void statusUpdates.push({ key, text }),
      setWidget: (key: string, lines: unknown, opts: unknown) => void widgetUpdates.push({ key, lines, opts }),
    },
  };

  await mock.emit("session_start", {}, ctxWithThrowingTheme);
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
  assert.match(String(statusUpdates.at(-1)?.text), /NERV 离线/);

  // 推送拆片真实 NDJSON 快照
  const line = `${JSON.stringify(REAL_BOARD_SNAPSHOT)}\n`;
  child.stdout.emit("data", Buffer.from(line.slice(0, 70)));
  child.stdout.emit("data", Buffer.from(line.slice(70)));

  const latestStatus = String(statusUpdates.at(-1)?.text);
  assert.match(latestStatus, /● NERV/);
  assert.match(latestStatus, /sw:3 ag:5/);
  assert.match(latestStatus, /blk:1/);
  assert.match(latestStatus, /▲ 2 待签/);

  const latestWidget = widgetUpdates.at(-1);
  assert.equal(latestWidget?.key, NERV_PI_UI_KEY);
  assert.deepEqual(latestWidget?.opts, { placement: "aboveEditor" });
  const widgetText = (latestWidget?.lines as string[]).join("\n");
  assert.match(widgetText, /▲ 2 待签/);
  assert.match(widgetText, /\[P4Q9\] worker-db: 请求执行迁移脚本/);

  // 在线态收到 watch 错误帧：转离线并保留缓存计数
  child.stdout.emit("data", Buffer.from(`${JSON.stringify({ error: "rpc dial refused" })}\n`));
  assert.equal(ctrl.getState().online, false);
  assert.match(String(statusUpdates.at(-1)?.text), /○ NERV\(离线\).*sw:3 ag:5/);
  assert.match((widgetUpdates.at(-1)?.lines as string[]).join("\n"), /rpc dial refused/);

  // 恢复平稳快照（无待签无阻塞）后 Widget 自动隐藏（传 undefined）
  child.stdout.emit(
    "data",
    Buffer.from(
      `${JSON.stringify({
        ...REAL_BOARD_SNAPSHOT,
        inbox_cards: [],
        summary: { ...REAL_BOARD_SNAPSHOT.summary, blocked_agents: 0, pending_cards: 0 },
      })}\n`,
    ),
  );
  assert.equal(ctrl.getState().online, true);
  assert.equal(widgetUpdates.at(-1)?.lines, undefined);

  await mock.emit("session_shutdown", {}, ctxWithThrowingTheme);
  assert.equal(child.killed, true);
});

test("Pi Extension 统一 TUI 唤起（herdr --overlay / tmux --popup 回落）、零 ctx.ui.custom 与无复用器/离线降级", async () => {
  // 1. herdr 环境下 Alt+N 直接唤起 nervctl board --overlay，不调用 ctx.ui.custom
  const herdrMock = createMockPi();
  const herdrChild = new FakeChildProcess();
  const herdrExecs: Array<{ bin: string; args: string[] }> = [];
  let customCalled = false;

  nervPiExtension(herdrMock.pi, {
    nervctlBin: "/usr/local/bin/nervctl",
    env: { HERDR_ENV: "1" },
    spawnImpl: (() => herdrChild) as never,
    execFileImpl: ((bin: string, args: string[], _opts: unknown, cb: (err: Error | null, out: string, errOut: string) => void) => {
      herdrExecs.push({ bin, args });
      cb(null, "ok", "");
    }) as never,
  });

  const herdrCtx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      theme: { fg: (_r: string, t: string) => t },
      setStatus() {},
      setWidget() {},
      notify() {},
      custom: async () => { customCalled = true; },
    },
  };

  await herdrMock.emit("session_start", {}, herdrCtx);
  await herdrMock.shortcuts.get("alt+n")!.handler(herdrCtx);
  assert.equal(customCalled, false, "瘦身后严禁再使用 ctx.ui.custom 渲染只读大浮层");
  assert.equal(herdrExecs.length, 1);
  assert.deepEqual(herdrExecs[0], {
    bin: "/usr/local/bin/nervctl",
    args: ["board", "--overlay", "--cwd", "/repo/nerv"],
  });
  await herdrMock.emit("session_shutdown", {}, herdrCtx);

  // 2. tmux 环境下旧版 nervctl 未定义 --overlay 时自动回落 --popup；真实报错则通知 error
  const tmuxMock = createMockPi();
  const tmuxChild = new FakeChildProcess();
  const tmuxArgs: string[][] = [];
  const tmuxNotices: Array<{ msg: string; level?: string }> = [];

  nervPiExtension(tmuxMock.pi, {
    env: { TMUX: "/tmp/tmux-1000/default,1,0" },
    spawnImpl: (() => tmuxChild) as never,
    execFileImpl: ((_bin: string, args: string[], _opts: unknown, cb: (err: Error | null, out: string, errOut: string) => void) => {
      tmuxArgs.push(args);
      if (args.includes("--overlay")) {
        cb(new Error("exit 2"), "", "参数解析失败: flag provided but not defined: -overlay");
      } else {
        cb(null, "ok", "");
      }
    }) as never,
  });

  const tmuxCtx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      setStatus() {},
      setWidget() {},
      notify: (msg: string, level?: string) => void tmuxNotices.push({ msg, level }),
    },
  };
  await tmuxMock.emit("session_start", {}, tmuxCtx);
  await tmuxMock.commands.get("nerv-board")!.handler("", tmuxCtx);
  assert.equal(tmuxArgs.length, 2);
  assert.ok(tmuxArgs[0].includes("--overlay"));
  assert.ok(tmuxArgs[1].includes("--popup"));
  assert.equal(tmuxNotices.length, 0);
  await tmuxMock.emit("session_shutdown", {}, tmuxCtx);

  // 2b. 宿主唤起真实失败时应通过 error 通知透出真实错误，不吞错
  const failMock = createMockPi();
  const failChild = new FakeChildProcess();
  const failNotices: Array<{ msg: string; level?: string }> = [];
  nervPiExtension(failMock.pi, {
    env: { HERDR_ENV: "1" },
    spawnImpl: (() => failChild) as never,
    execFileImpl: ((_bin: string, _args: string[], _opts: unknown, cb: (err: Error | null, out: string, errOut: string) => void) => {
      cb(new Error("exit 1"), "", "herdr socket refused");
    }) as never,
  });
  const failCtx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      setStatus() {},
      setWidget() {},
      notify: (msg: string, level?: string) => void failNotices.push({ msg, level }),
    },
  };
  await failMock.emit("session_start", {}, failCtx);
  await failMock.shortcuts.get("alt+n")!.handler(failCtx);
  assert.equal(failNotices.length, 1);
  assert.equal(failNotices[0].level, "error");
  assert.match(failNotices[0].msg, /打开 NERV Board 失败：herdr socket refused/);
  await failMock.emit("session_shutdown", {}, failCtx);

  // 3. 无复用器环境：简洁通知当前集群状态 + nervctl 启动命令 + Web URL，并覆盖 refresh 与 ENOENT 离线降级
  const plainMock = createMockPi();
  const plainChild = new FakeChildProcess();
  const plainNotices: string[] = [];
  let refreshCount = 0;

  nervPiExtension(plainMock.pi, {
    retryDelayMs: 60_000,
    env: {},
    spawnImpl: (() => plainChild) as never,
    execFileImpl: ((_bin: string, args: string[], _opts: unknown, cb: (err: Error | null, out: string, errOut: string) => void) => {
      if (args.includes("--json")) {
        refreshCount += 1;
        cb(null, JSON.stringify(REAL_BOARD_SNAPSHOT), "");
        return;
      }
      cb(new Error("unexpected launch in plain mode"), "", "");
    }) as never,
  });

  const plainCtx = {
    hasUI: true,
    cwd: "/repo/nerv",
    ui: {
      setStatus() {},
      setWidget() {},
      notify: (msg: string) => void plainNotices.push(msg),
    },
  };

  await plainMock.emit("session_start", {}, plainCtx);
  await plainMock.commands.get("nerv-board")!.handler("refresh", plainCtx);
  assert.equal(refreshCount, 1);

  await plainMock.shortcuts.get("alt+n")!.handler(plainCtx);
  const lastNotice = plainNotices.at(-1) ?? "";
  assert.match(lastNotice, /sw:3 ag:5/);
  assert.match(lastNotice, /未检测到 herdr\/tmux/);
  assert.match(lastNotice, /`nervctl`/);
  assert.match(lastNotice, /http:\/\/127\.0\.0\.1:4173/);

  // 模拟 watch ENOENT 离线降级后通知携带离线错误原因
  plainChild.emit("error", new Error("spawn nervctl ENOENT"));
  await plainMock.commands.get("nerv-board")!.handler("status", plainCtx);
  assert.match(plainNotices.at(-1) ?? "", /ENOENT/);

  await plainMock.emit("session_shutdown", {}, plainCtx);
});
