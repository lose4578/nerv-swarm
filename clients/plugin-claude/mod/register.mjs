// Claude Code ≥2.1.287 原生 Mod 薄壳插件：
// 复用 `nervctl board --json --watch` 统一快照流，提供：
// 1. 零 LLM 成本原生命令 `/nerv-board`（唤起实时侧边栏 Pane）；
// 2. `AbovePrompt` 单行集群摘要带（Swarm / Agent / 阻塞 / 待审批高亮）；
// 3. `Pane` 3 标签页交互看板（Members / Board / Tasks & Inbox），宽屏停靠右侧、窄屏自动内联；
// 4. 优先 `$.process.open` 消费 NDJSON 流，无 `$.process.open` 时平滑走 `$.clock.every` 轮询，离线优雅降级。

export const NERV_BOARD_COMMAND = "nerv-board";
export const NERV_BOARD_PANE_ID = "nerv-board";
export const NERV_BOARD_TABS = Object.freeze(["members", "board", "tasks"]);
export const DEFAULT_POLL_INTERVAL_MS = 2000;
const DEFAULT_NERVCTL_BIN = "nervctl";
const RETRY_INTERVAL_MS = 5000;
const RUN_TIMEOUT_MS = 3000;

const TAB_LABELS = Object.freeze({
  members: "Members",
  board: "Board",
  tasks: "Tasks & Inbox",
});

/**
 * 截断单行文本以适配面板列宽，避免窄屏内联模式换行错乱。
 * @param {string} text
 * @param {number} maxCols
 */
export function truncateLine(text, maxCols) {
  const clean = String(text ?? "").replace(/\s+/g, " ").trim();
  const limit = Math.max(8, Math.floor(maxCols || 80));
  if (clean.length <= limit) return clean;
  return `${clean.slice(0, limit - 1)}…`;
}

/**
 * 规整 `nervctl board --json` 快照为统一视图模型，兼容子字段常见别名。
 * @param {unknown} raw
 */
export function normalizeBoardSnapshot(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("nervctl board 快照必须是 JSON 对象");
  }
  const obj = /** @type {Record<string, unknown>} */ (raw);
  const rawSwarms = Array.isArray(obj.swarms) ? obj.swarms : [];
  const rawAgents = Array.isArray(obj.agents) ? obj.agents : [];
  const rawMessages = Array.isArray(obj.messages) ? obj.messages : [];
  const rawTasks = Array.isArray(obj.tasks) ? obj.tasks : [];
  const rawInbox = Array.isArray(obj.inbox_cards) ? obj.inbox_cards : [];

  const swarms = rawSwarms.map((s) => {
    const item = /** @type {Record<string, unknown>} */ (s ?? {});
    return {
      swarmId: String(item.swarm_id ?? item.id ?? ""),
      title: String(item.title ?? item.name ?? item.swarm_id ?? item.id ?? "unnamed"),
      status: String(item.status ?? item.state ?? "ACTIVE").toUpperCase(),
      workDir: String(item.work_dir ?? item.cwd ?? ""),
      agentCount: Number(item.agent_count ?? 0) || 0,
      blockedCount: Number(item.blocked_count ?? 0) || 0,
      pendingCardCount: Number(item.pending_card_count ?? 0) || 0,
    };
  });

  const agents = rawAgents.map((a) => {
    const item = /** @type {Record<string, unknown>} */ (a ?? {});
    const status = String(item.status ?? item.state ?? "UNKNOWN").toUpperCase();
    const pendingCardCount =
      Number(item.pending_card_count ?? (item.pending_card_id || item.pending_card ? 1 : 0)) || 0;
    return {
      agentId: String(item.agent_id ?? item.id ?? ""),
      name: String(item.name ?? item.agent_id ?? item.id ?? "agent"),
      role: String(item.role ?? "worker"),
      harness: String(item.harness ?? ""),
      model: String(item.model ?? ""),
      status,
      worktree: String(item.worktree ?? item.branch ?? ""),
      pendingCardCount,
    };
  });

  const messages = rawMessages.map((m) => {
    const item = /** @type {Record<string, unknown>} */ (m ?? {});
    const text = String(item.text ?? item.body ?? item.content ?? "");
    const mentions = Array.isArray(item.mentions) ? item.mentions.map((v) => String(v)) : [];
    return {
      seq: Number(item.seq ?? 0) || 0,
      from: String(item.from ?? item.agent ?? item.sender ?? item.author ?? "system"),
      text,
      mentions,
      time: String(item.time ?? item.timestamp ?? item.created_at ?? ""),
      roomId: String(item.room_id ?? ""),
      done: Boolean(item.done) || text.includes("[done]"),
    };
  });

  const tasks = rawTasks.map((t) => {
    const item = /** @type {Record<string, unknown>} */ (t ?? {});
    return {
      taskId: String(item.task_id ?? item.id ?? ""),
      title: String(item.title ?? item.summary ?? item.name ?? "(无标题)"),
      status: String(item.status ?? item.state ?? "TODO").toUpperCase(),
      assignee: String(item.assignee ?? item.owner ?? ""),
    };
  });

  const inboxCards = rawInbox.map((c) => {
    const item = /** @type {Record<string, unknown>} */ (c ?? {});
    return {
      cardId: String(item.card_id ?? item.id ?? ""),
      shortCode: String(item.short_code ?? item.code ?? item.card_id ?? item.id ?? ""),
      summary: String(item.summary ?? item.action ?? item.title ?? "待审批操作"),
      agentName: String(item.agent_name ?? item.agent ?? item.agent_id ?? ""),
      expiresAt: String(item.expires_at ?? ""),
      expiresInSec: item.expires_in_sec != null ? Number(item.expires_in_sec) : null,
    };
  });

  const selectedSwarmId = String(obj.selected_swarm_id ?? swarms[0]?.swarmId ?? "");
  const selectedSwarm = swarms.find((s) => s.swarmId === selectedSwarmId) ?? swarms[0] ?? null;
  const blockedCount = agents.filter((a) => a.status.includes("BLOCKED")).length;
  const runningCount = agents.filter((a) => a.status === "RUNNING" || a.status === "WORKING").length;
  const pendingCardCount = inboxCards.length;

  return {
    swarms,
    selectedSwarmId,
    selectedSwarm,
    agents,
    messages,
    tasks,
    inboxCards,
    updatedAt: String(obj.updated_at ?? ""),
    counts: {
      swarms: swarms.length,
      agents: agents.length,
      running: runningCount,
      blocked: blockedCount,
      pendingCards: pendingCardCount,
      tasks: tasks.length,
    },
  };
}

/**
 * 解析 NDJSON 增量文本块，返回剩余未闭合行与已解析快照数组。
 * @param {string} pendingBuffer
 * @param {string} chunk
 */
export function consumeNdjsonChunk(pendingBuffer, chunk) {
  const combined = `${pendingBuffer}${chunk}`;
  const lines = combined.split(/\r?\n/);
  const rest = lines.pop() ?? "";
  const snapshots = [];
  const errors = [];

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;
    try {
      const parsed = JSON.parse(line);
      snapshots.push(normalizeBoardSnapshot(parsed));
    } catch (err) {
      errors.push(err instanceof Error ? err.message : String(err));
    }
  }
  return { rest, snapshots, errors };
}

/**
 * 构造 `nervctl board --json [--watch]` 命令参数。
 * @param {{ nervctlBin: string; watch: boolean; intervalMs: number; cwd?: string; swarmId?: string; endpoint?: string }} cfg
 */
export function buildNervctlBoardArgv(cfg) {
  const argv = [cfg.nervctlBin, "board", "--json"];
  if (cfg.watch) {
    const intervalSec = Math.max(1, Math.round(cfg.intervalMs / 1000));
    argv.push("--watch", "--interval", `${intervalSec}s`);
  }
  if (cfg.cwd) argv.push("--cwd", cfg.cwd);
  if (cfg.swarmId) argv.push("--swarm", cfg.swarmId);
  if (cfg.endpoint) argv.push("--endpoint", cfg.endpoint);
  return argv;
}

/**
 * 解析标签页切换参数或按键。
 * @param {string} raw
 * @returns {"members" | "board" | "tasks" | null}
 */
function parseTabToken(raw) {
  const token = String(raw ?? "").trim().toLowerCase();
  if (token === "1" || token === "members" || token === "m") return "members";
  if (token === "2" || token === "board" || token === "b") return "board";
  if (token === "3" || token === "tasks" || token === "inbox" || token === "t") return "tasks";
  return null;
}

function getCommandConfig(state, watch) {
  return {
    nervctlBin: state.nervctlBin,
    watch,
    intervalMs: state.pollIntervalMs,
    cwd: state.sessionCwd,
    swarmId: state.swarmId,
    endpoint: state.endpoint,
  };
}

function cancelTimer(timer) {
  if (timer && typeof timer.cancel === "function") {
    timer.cancel();
  }
}

/**
 * 适配 Claude Code 运行时 `$.ui.resolve(e)`（函数构造器）与单测轻 mock。
 * @param {any} $
 * @param {any} e
 */
function createUiToolkit($, e) {
  const resolved = $.ui.resolve(e);

  const makeNode = (name, props, children) => {
    const fn = resolved?.[name];
    if (typeof fn === "function") {
      return children === undefined ? fn(props) : fn({ ...props, children });
    }
    const node = { type: name, props: { ...props } };
    if (children !== undefined) {
      node.children = Array.isArray(children) ? children : [children];
    }
    if (typeof props?.onPress === "function") {
      node.onPress = props.onPress;
      delete node.props.onPress;
    }
    return node;
  };

  return {
    Box: (props, children) => makeNode("Box", props, children),
    Text: (props, children) => makeNode("Text", props, children),
    Button: (props) => makeNode("Button", props),
  };
}

function applySnapshot($, state, snapshot) {
  state.snapshot = snapshot;
  state.online = true;
  state.connecting = false;
  state.lastError = null;
  $.ui.invalidate("ui.render");
}

function applyOffline($, state, reason) {
  state.online = false;
  state.connecting = false;
  state.lastError = reason || "nervctl 不可达";
  $.ui.invalidate("ui.render");
}

async function pollOnce($, state) {
  if (state.disposed) return;
  const argv = buildNervctlBoardArgv(getCommandConfig(state, false));
  try {
    const runInit = state.sessionCwd
      ? { cwd: state.sessionCwd, timeoutMs: RUN_TIMEOUT_MS }
      : { timeoutMs: RUN_TIMEOUT_MS };
    const res = await $.process.run(argv, runInit);
    if (state.disposed) return;
    if (res.exitCode !== 0) {
      const msg = String(res.stderr || "").trim() || `nervctl 退出码 ${res.exitCode}`;
      applyOffline($, state, msg);
      return;
    }
    const stdout = String(res.stdout || "").trim();
    if (!stdout) {
      applyOffline($, state, "nervctl 返回空快照");
      return;
    }
    applySnapshot($, state, normalizeBoardSnapshot(JSON.parse(stdout)));
  } catch (err) {
    if (state.disposed) return;
    applyOffline($, state, err instanceof Error ? err.message : String(err));
  }
}

function ensurePollLoop($, state) {
  if (state.disposed || state.pollingActive) return;
  state.sourceMode = "poll";
  state.pollingActive = true;
  void pollOnce($, state);
  state.pollTimer = $.clock.every(state.pollIntervalMs, () => {
    void pollOnce($, state);
  });
}

function scheduleStreamRetry($, state) {
  if (state.disposed || state.retryTimer) return;
  state.retryTimer = $.clock.after(RETRY_INTERVAL_MS, () => {
    state.retryTimer = null;
    if (!state.disposed) {
      void startWatchStream($, state);
    }
  });
}

function isUnsupportedApiError(err) {
  if (err instanceof TypeError) return true;
  const msg = String(err instanceof Error ? err.message : err).toLowerCase();
  return (
    msg.includes("is not a function") ||
    msg.includes("has no such call") ||
    msg.includes("not supported") ||
    msg.includes("unsupported")
  );
}

async function startWatchStream($, state) {
  if (state.disposed || state.streamRunning || state.streamUnsupported) return;

  state.streamRunning = true;
  state.connecting = true;
  state.sourceMode = "stream";
  let ndjsonBuffer = "";
  let lastStderr = "";

  try {
    const openArgs = state.sessionCwd
      ? { argv: buildNervctlBoardArgv(getCommandConfig(state, true)), cwd: state.sessionCwd }
      : { argv: buildNervctlBoardArgv(getCommandConfig(state, true)) };
    const opened = await $.process.open(openArgs);
    if (state.disposed) {
      if (opened?.token != null) {
        await $.process.close({ token: opened.token });
      }
      return;
    }
    state.processToken = opened.token;

    while (!state.disposed && state.processToken === opened.token) {
      const piece = await $.process.read({ token: opened.token });
      if (!piece || state.disposed) break;
      if ("exit" in piece && piece.exit) {
        const code = piece.exit.code;
        const detail =
          lastStderr || (code === 0 ? "watch 流已结束" : `nervctl watch 退出 (code=${code})`);
        applyOffline($, state, detail);
        break;
      }
      if (piece.stream === "stderr" && typeof piece.text === "string") {
        const errLine = piece.text.trim();
        if (errLine) lastStderr = errLine;
        continue;
      }
      if (piece.stream === "stdout" && typeof piece.text === "string") {
        const { rest, snapshots, errors } = consumeNdjsonChunk(ndjsonBuffer, piece.text);
        ndjsonBuffer = rest;
        if (snapshots.length > 0) {
          applySnapshot($, state, snapshots[snapshots.length - 1]);
        } else if (errors.length > 0 && !state.online) {
          applyOffline($, state, `快照解析失败: ${errors[0]}`);
        }
      }
    }
  } catch (err) {
    if (!state.disposed) {
      if (isUnsupportedApiError(err)) {
        state.streamUnsupported = true;
        state.streamRunning = false;
        ensurePollLoop($, state);
        return;
      }
      applyOffline($, state, err instanceof Error ? err.message : String(err));
    }
  } finally {
    state.processToken = null;
    state.streamRunning = false;
    if (!state.disposed && !state.pollingActive && !state.streamUnsupported) {
      scheduleStreamRetry($, state);
    }
  }
}

function startDataSource($, state) {
  if (state.disposed) return;
  if (state.streamUnsupported) {
    ensurePollLoop($, state);
    return;
  }
  if (!state.streamRunning) {
    void startWatchStream($, state);
  }
}

async function refreshNow($, state) {
  await pollOnce($, state);
  if (!state.streamRunning && !state.pollingActive) {
    startDataSource($, state);
  }
}

async function openBoardPane($, state) {
  startDataSource($, state);
  return $.ui.open({
    id: NERV_BOARD_PANE_ID,
    title: "NERV Board",
    focus: true,
    closeOnEscape: true,
  });
}

function switchTab($, state, tab) {
  if (state.activeTab === tab) return;
  state.activeTab = tab;
  $.ui.invalidate("ui.render");
}

function cycleTab($, state) {
  const idx = NERV_BOARD_TABS.indexOf(state.activeTab);
  const nextTab = NERV_BOARD_TABS[(idx + 1) % NERV_BOARD_TABS.length];
  switchTab($, state, nextTab);
}

async function disposeRuntime($, state) {
  state.disposed = true;
  cancelTimer(state.pollTimer);
  cancelTimer(state.retryTimer);
  state.pollTimer = null;
  state.retryTimer = null;
  state.pollingActive = false;
  const token = state.processToken;
  state.processToken = null;
  if (token != null) {
    try {
      await $.process.close({ token });
    } catch {
      // 子进程已退出时忽略关闭竞态
    }
  }
}

function renderMembersTab(ui, snap, maxCols, maxRows, isNarrow) {
  const { Box, Text } = ui;
  const nodes = [];
  const swarmTitle = snap.selectedSwarm ? snap.selectedSwarm.title : "无活跃集群";
  nodes.push(
    Text(
      { bold: true, color: "cyan" },
      truncateLine(`集群(${snap.counts.swarms}): ${swarmTitle}`, maxCols),
    ),
  );
  if (snap.agents.length === 0) {
    nodes.push(Text({ dimColor: true }, "暂无活跃 Agent。"));
    return Box({ flexDirection: "column" }, nodes);
  }

  const rowLimit = Math.max(1, maxRows - 1);
  for (const agent of snap.agents.slice(0, rowLimit)) {
    const color = agent.status.includes("BLOCKED")
      ? "red"
      : agent.status === "RUNNING" || agent.status === "WORKING"
        ? "green"
        : agent.status === "DEAD"
          ? "red"
          : "gray";
    const pendingTag = agent.pendingCardCount > 0 ? ` !${agent.pendingCardCount}` : "";
    const detail = isNarrow
      ? `[${agent.status}] ${agent.name} (${agent.role})${pendingTag}`
      : `[${agent.status}] ${agent.name} · ${agent.role}` +
        `${agent.harness ? ` · ${agent.harness}` : ""}` +
        `${agent.model ? `/${agent.model}` : ""}` +
        `${agent.worktree ? ` · ${agent.worktree}` : ""}${pendingTag}`;
    nodes.push(Text({ color }, truncateLine(detail, maxCols)));
  }
  return Box({ flexDirection: "column" }, nodes);
}

function renderBoardTab(ui, snap, maxCols, maxRows, isNarrow) {
  const { Box, Text } = ui;
  if (snap.messages.length === 0) {
    return Box({ flexDirection: "column" }, [Text({ dimColor: true }, "留言板暂无消息。")]);
  }
  const recent = snap.messages.slice(-Math.max(1, maxRows));
  const nodes = recent.map((msg) => {
    const mentions =
      msg.mentions.length > 0 ? ` -> ${msg.mentions.map((m) => `@${m}`).join(",")}` : "";
    const prefix = isNarrow
      ? `#${msg.seq} ${msg.from}: `
      : `#${msg.seq}${msg.time ? ` [${msg.time.slice(11, 19) || msg.time}]` : ""} ${msg.from}${mentions}: `;
    return Text(
      { color: msg.done ? "green" : undefined },
      truncateLine(`${prefix}${msg.text}`, maxCols),
    );
  });
  return Box({ flexDirection: "column" }, nodes);
}

function renderTasksAndInboxTab(ui, snap, maxCols, maxRows, isNarrow) {
  const { Box, Text } = ui;
  const nodes = [];
  let budget = Math.max(2, maxRows);

  if (snap.inboxCards.length > 0) {
    nodes.push(
      Text(
        { bold: true, color: "yellow" },
        truncateLine(`待审批卡片 (${snap.inboxCards.length})`, maxCols),
      ),
    );
    budget -= 1;
    for (const card of snap.inboxCards.slice(0, Math.max(1, Math.min(4, budget)))) {
      const ttl = card.expiresInSec != null ? ` (${card.expiresInSec}s)` : "";
      const line = isNarrow
        ? `! [${card.shortCode}] ${card.summary}`
        : `! [${card.shortCode}] ${card.agentName ? `${card.agentName}: ` : ""}${card.summary}${ttl}`;
      nodes.push(Text({ color: "yellow" }, truncateLine(line, maxCols)));
      budget -= 1;
    }
  } else {
    nodes.push(Text({ dimColor: true }, "待审批收件箱为空。"));
    budget -= 1;
  }

  if (budget <= 0) return Box({ flexDirection: "column" }, nodes);

  const doneTasks = snap.tasks.filter((t) => t.status === "DONE").length;
  nodes.push(
    Text(
      { bold: true, color: "cyan" },
      truncateLine(`任务列表 (${doneTasks}/${snap.tasks.length} 完成)`, maxCols),
    ),
  );
  budget -= 1;

  if (snap.tasks.length === 0) {
    nodes.push(Text({ dimColor: true }, "暂无任务条目。"));
  } else {
    for (const task of snap.tasks.slice(0, Math.max(1, budget))) {
      const assignee = !isNarrow && task.assignee ? ` (@${task.assignee})` : "";
      const color =
        task.status === "BLOCKED" ? "red" : task.status === "DONE" ? "green" : undefined;
      nodes.push(
        Text({ color }, truncateLine(`[${task.status}] ${task.title}${assignee}`, maxCols)),
      );
    }
  }
  return Box({ flexDirection: "column" }, nodes);
}

/**
 * Claude Code ≥2.1.287 原生 Mod 入口。
 * @param {any} on
 * @param {{ nervctlBin?: string; pollIntervalMs?: number; cwd?: string; swarmId?: string; endpoint?: string }} [options]
 */
export function register(on, options = {}) {
  const state = {
    nervctlBin: options.nervctlBin || DEFAULT_NERVCTL_BIN,
    pollIntervalMs: Math.max(250, Number(options.pollIntervalMs) || DEFAULT_POLL_INTERVAL_MS),
    sessionCwd: options.cwd,
    swarmId: options.swarmId,
    endpoint: options.endpoint,
    activeTab: /** @type {"members" | "board" | "tasks"} */ ("members"),
    online: false,
    connecting: false,
    snapshot: /** @type {ReturnType<typeof normalizeBoardSnapshot> | null} */ (null),
    lastError: /** @type {string | null} */ (null),
    sourceMode: /** @type {"idle" | "stream" | "poll"} */ ("idle"),
    commandRegistered: false,
    disposed: false,
    processToken: /** @type {unknown} */ (null),
    pollTimer: /** @type {{ cancel?: () => void } | null} */ (null),
    retryTimer: /** @type {{ cancel?: () => void } | null} */ (null),
    streamRunning: false,
    streamUnsupported: false,
    pollingActive: false,
  };

  on("session.start", async ($, e, next) => {
    if (e?.cwd && !state.sessionCwd) {
      state.sessionCwd = e.cwd;
    }
    if (!state.commandRegistered) {
      await $.command.register({
        name: NERV_BOARD_COMMAND,
        description: "打开 NERV 实时集群侧边栏",
        argumentHint: "[members|board|tasks|refresh]",
      });
      state.commandRegistered = true;
    }
    startDataSource($, state);
    return typeof next === "function" ? next(e) : undefined;
  });

  on("command.run", { command: NERV_BOARD_COMMAND }, async ($, e) => {
    const rawArgs = String(e?.args ?? "").trim();
    const tab = parseTabToken(rawArgs);
    if (tab) {
      state.activeTab = tab;
    }
    if (rawArgs.toLowerCase() === "refresh" || rawArgs.toLowerCase() === "r") {
      await refreshNow($, state);
    }
    await openBoardPane($, state);
    return { text: `已打开 NERV Board（${TAB_LABELS[state.activeTab]}）。` };
  });

  on("ui.render", { component: "AbovePrompt" }, async ($, e, next) => {
    if (e?.props?.hasSurvey) {
      return typeof next === "function" ? next(e) : undefined;
    }
    const { Box, Text, Button } = createUiToolkit($, e);
    const items = [];

    if (!state.online && !state.snapshot) {
      items.push(
        Text(
          { dimColor: true },
          `[NERV] 离线${state.lastError ? ` (${truncateLine(state.lastError, 32)})` : ""}`,
        ),
      );
      items.push(
        Button({ key: "nerv-reconnect", label: "重连", onPress: () => void refreshNow($, state) }),
      );
      return Box({ gap: 1 }, items);
    }

    const snap = state.snapshot;
    const { swarms, agents, blocked, pendingCards } = snap.counts;
    items.push(
      Text(
        { bold: true, color: state.online ? "green" : "yellow" },
        state.online ? "● NERV" : "○ NERV(缓存)",
      ),
    );
    items.push(Text({}, `sw:${swarms} ag:${agents}`));
    if (blocked > 0) {
      items.push(Text({ bold: true, color: "red" }, `blk:${blocked}`));
    }
    if (pendingCards > 0) {
      items.push(Text({ bold: true, color: "yellow" }, `!${pendingCards} 待审批`));
    }
    items.push(
      Button({ key: "nerv-open-pane", label: "看板", onPress: () => void openBoardPane($, state) }),
    );
    return Box({ gap: 1 }, items);
  });

  on("ui.render", { component: "Pane", requestId: NERV_BOARD_PANE_ID }, async ($, e) => {
    const ui = createUiToolkit($, e);
    const { Box, Text, Button } = ui;
    const placement = e?.props?.placement ?? "dock";
    const columns = e?.props?.bodyColumns ?? e?.viewport?.columns ?? 80;
    const rows = e?.props?.scroll?.bodyRows ?? e?.viewport?.rows ?? 24;
    const isNarrow = placement === "inline" || columns < 72;
    const bodyRows = Math.max(4, rows - 5);

    const statusLabel = state.online ? "在线" : state.connecting ? "连接中" : "离线";
    const layoutLabel = isNarrow ? "内联" : "侧栏";
    const headerText = truncateLine(
      `NERV Board · ${layoutLabel} · ${statusLabel}${state.snapshot?.updatedAt ? ` · ${state.snapshot.updatedAt}` : ""}`,
      columns,
    );

    const tabBar = Box({ gap: 1 }, [
      Button({
        key: "tab-members",
        label: "1:Members",
        hotkey: "1",
        variant: state.activeTab === "members" ? "primary" : "secondary",
        onPress: () => switchTab($, state, "members"),
      }),
      Button({
        key: "tab-board",
        label: "2:Board",
        hotkey: "2",
        variant: state.activeTab === "board" ? "primary" : "secondary",
        onPress: () => switchTab($, state, "board"),
      }),
      Button({
        key: "tab-tasks",
        label: "3:Tasks & Inbox",
        hotkey: "3",
        variant: state.activeTab === "tasks" ? "primary" : "secondary",
        onPress: () => switchTab($, state, "tasks"),
      }),
      Button({
        key: "nerv-refresh",
        label: "刷新",
        hotkey: "r",
        onPress: () => void refreshNow($, state),
      }),
    ]);

    let bodyNode;
    if (!state.snapshot) {
      bodyNode = Box({ flexDirection: "column" }, [
        Text({ bold: true, color: "yellow" }, "NERV 控制面离线"),
        Text({ dimColor: true }, truncateLine(state.lastError || "未收到 nervctl 快照流", columns)),
        Text(
          { dimColor: true },
          truncateLine(`数据源: ${state.nervctlBin} board --json --watch`, columns),
        ),
      ]);
    } else {
      const snap = state.snapshot;
      const tabContent =
        state.activeTab === "members"
          ? renderMembersTab(ui, snap, columns, bodyRows, isNarrow)
          : state.activeTab === "board"
            ? renderBoardTab(ui, snap, columns, bodyRows, isNarrow)
            : renderTasksAndInboxTab(ui, snap, columns, bodyRows, isNarrow);

      bodyNode = state.online
        ? tabContent
        : Box({ flexDirection: "column" }, [
            Text(
              { color: "yellow" },
              truncateLine(`离线降级：${state.lastError || "连接中断"}（显示最近快照）`, columns),
            ),
            tabContent,
          ]);
    }

    return Box({ flexDirection: "column", gap: 1 }, [
      Text({ bold: true, color: state.online ? "green" : "yellow" }, headerText),
      tabBar,
      bodyNode,
      Text({ dimColor: true }, truncateLine("快捷键: 1/2/3 或 Tab 切页 · r 刷新 · Esc 关闭", columns)),
    ]);
  });

  on("ui.key", { component: "Pane", requestId: NERV_BOARD_PANE_ID }, async ($, e, next) => {
    const key = String(e?.key ?? "").toLowerCase();
    const tab = parseTabToken(key);
    if (tab) {
      switchTab($, state, tab);
      return {};
    }
    if (key === "tab") {
      cycleTab($, state);
      return {};
    }
    if (key === "r") {
      await refreshNow($, state);
      return {};
    }
    return typeof next === "function" ? next(e) : undefined;
  });

  on("session.end", async ($, e, next) => {
    await disposeRuntime($, state);
    return typeof next === "function" ? next(e) : undefined;
  });
}

export default register;
