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
 * 返回首个非空字符串（去除首尾空白）。
 * @param {...unknown} values
 */
function firstNonEmptyStr(...values) {
  for (const val of values) {
    if (val === undefined || val === null) continue;
    const str = String(val).trim();
    if (str !== "") return str;
  }
  return "";
}

/**
 * 读取对象中首个存在的有限数值字段（保留 0 值）。
 * @param {Record<string, unknown> | null | undefined} obj
 * @param {...string} keys
 * @returns {number | null}
 */
function readNumber(obj, ...keys) {
  if (!obj || typeof obj !== "object") return null;
  for (const key of keys) {
    const val = obj[key];
    if (val !== undefined && val !== null && val !== "") {
      const n = Number(val);
      if (Number.isFinite(n)) return n;
    }
  }
  return null;
}

/**
 * 判断收件箱条目是否处于待处理状态（排除已过期及非 OPEN 终态卡）。
 * @param {{ cardId: string; kind: string; state: string; expired: boolean }} card
 */
function isPendingInboxCard(card) {
  if (card.expired) return false;
  if (card.state) return card.state === "OPEN";
  if (!card.cardId && card.kind && card.kind !== "RUNTIME_BLOCKED") return false;
  return true;
}

/**
 * 规整 `nervctl board --json` 快照为统一视图模型，严格对齐 `clients/cli-tui/cmd_board.go` JSON Tag。
 * @param {unknown} raw
 */
export function normalizeBoardSnapshot(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("nervctl board 快照必须是 JSON 对象");
  }
  const obj = /** @type {Record<string, unknown>} */ (raw);
  // 识别 watch 轮询错误帧 {"error":"...","updated_at":"..."}，禁止当作在线空快照
  if (typeof obj.error === "string" && obj.error.trim() !== "") {
    throw new Error(obj.error.trim());
  }

  const rawSwarms = Array.isArray(obj.swarms) ? obj.swarms : [];
  const rawAgents = Array.isArray(obj.agents) ? obj.agents : [];
  const rawMessages = Array.isArray(obj.messages) ? obj.messages : [];
  const rawTasks = Array.isArray(obj.tasks) ? obj.tasks : [];
  const rawInbox = Array.isArray(obj.inbox_cards) ? obj.inbox_cards : [];
  const rawSummary =
    obj.summary && typeof obj.summary === "object" && !Array.isArray(obj.summary)
      ? /** @type {Record<string, unknown>} */ (obj.summary)
      : null;

  const swarms = rawSwarms.map((s) => {
    const item = /** @type {Record<string, unknown>} */ (s ?? {});
    const workingAgents = readNumber(item, "working_agents") ?? 0;
    const waitingAgents = readNumber(item, "waiting_agents") ?? 0;
    const blockedAgents = readNumber(item, "blocked_agents", "blocked_count") ?? 0;
    const hasAgentBreakdown =
      readNumber(item, "working_agents") !== null ||
      readNumber(item, "waiting_agents") !== null ||
      readNumber(item, "blocked_agents") !== null;
    const agentCount = hasAgentBreakdown
      ? workingAgents + waitingAgents + blockedAgents
      : (readNumber(item, "agent_count") ?? 0);
    const pendingCardCount = readNumber(item, "pending_cards", "pending_card_count") ?? 0;
    const repoPaths = Array.isArray(item.repo_paths)
      ? item.repo_paths.map((p) => String(p).trim()).filter(Boolean)
      : [];
    const statusBadge = firstNonEmptyStr(item.status_badge, item.status, item.state);
    const swarmId = firstNonEmptyStr(item.swarm_id, item.id);
    const projectId = firstNonEmptyStr(item.project_id);
    const projectName = firstNonEmptyStr(item.project_name);

    return {
      swarmId,
      projectId,
      projectName,
      title: firstNonEmptyStr(item.title, projectName, item.name, projectId, swarmId, "unnamed"),
      statusBadge,
      status: statusBadge ? statusBadge.toUpperCase() : "UNKNOWN",
      repoPaths,
      workDir: firstNonEmptyStr(repoPaths[0], item.work_dir, item.cwd),
      cwdMatched: Boolean(item.cwd_matched),
      workingAgents,
      waitingAgents,
      blockedAgents,
      agentCount,
      blockedCount: blockedAgents,
      pendingCardCount,
    };
  });

  const agents = rawAgents.map((a) => {
    const item = /** @type {Record<string, unknown>} */ (a ?? {});
    const status = firstNonEmptyStr(item.state, item.status, "UNKNOWN").toUpperCase();
    const pendingCardCount =
      readNumber(item, "pending_cards", "pending_card_count") ??
      (item.pending_card_id || item.pending_card ? 1 : 0);
    return {
      agentId: firstNonEmptyStr(item.agent_id, item.id),
      swarmId: firstNonEmptyStr(item.swarm_id),
      name: firstNonEmptyStr(item.name, item.agent_id, item.id, "agent"),
      role: firstNonEmptyStr(item.role, "worker"),
      harness: firstNonEmptyStr(item.harness),
      model: firstNonEmptyStr(item.model),
      nodeId: firstNonEmptyStr(item.node_id),
      status,
      blockedKind: firstNonEmptyStr(item.blocked_kind),
      blockedReason: firstNonEmptyStr(item.blocked_reason),
      worktree: firstNonEmptyStr(item.worktree, item.repo_id, item.branch),
      pendingCardCount,
    };
  });

  const messages = rawMessages.map((m) => {
    const item = /** @type {Record<string, unknown>} */ (m ?? {});
    const text = firstNonEmptyStr(item.body, item.text, item.title, item.content);
    const mentions = Array.isArray(item.mentions) ? item.mentions.map((v) => String(v)) : [];
    return {
      seq: readNumber(item, "seq") ?? 0,
      from: firstNonEmptyStr(item.from, item.agent, item.sender, item.author, "system"),
      text,
      mentions,
      time: firstNonEmptyStr(item.created_at, item.time, item.timestamp),
      roomId: firstNonEmptyStr(item.channel, item.room_id),
      done: Boolean(item.done) || text.includes("[done]"),
    };
  });

  const tasks = rawTasks.map((t) => {
    const item = /** @type {Record<string, unknown>} */ (t ?? {});
    const assignee = firstNonEmptyStr(item.assignee_agent_id, item.assignee, item.owner);
    return {
      taskId: firstNonEmptyStr(item.task_id, item.id),
      swarmId: firstNonEmptyStr(item.swarm_id),
      title: firstNonEmptyStr(item.title, item.summary, item.name, "(无标题)"),
      status: firstNonEmptyStr(item.status, item.state, "OPEN").toUpperCase(),
      priority: firstNonEmptyStr(item.priority),
      assigneeAgentId: assignee,
      assignee,
      blockedReason: firstNonEmptyStr(item.blocked_reason),
    };
  });

  const inboxCards = rawInbox.map((c) => {
    const item = /** @type {Record<string, unknown>} */ (c ?? {});
    const itemId = firstNonEmptyStr(item.item_id, item.id);
    const cardId = firstNonEmptyStr(item.card_id);
    const kind = firstNonEmptyStr(item.kind).toUpperCase();
    const state = firstNonEmptyStr(item.state).toUpperCase();
    const expired = Boolean(item.expired);
    const shortCode = firstNonEmptyStr(item.short_code, item.code, cardId, itemId, kind, "INBOX");
    const expiresInSec = readNumber(item, "expires_in_sec");
    const pending = isPendingInboxCard({ cardId, kind, state, expired });
    return {
      itemId,
      cardId,
      shortCode,
      kind,
      state,
      actionType: firstNonEmptyStr(item.action_type),
      summary: firstNonEmptyStr(
        item.summary,
        item.action_type,
        item.action,
        item.title,
        kind,
        "待审批操作",
      ),
      swarmId: firstNonEmptyStr(item.swarm_id),
      agentId: firstNonEmptyStr(item.agent_id),
      agentName: firstNonEmptyStr(item.agent_name, item.agent, item.agent_id),
      expiresAt: firstNonEmptyStr(item.expires_at),
      expiresInSec: expiresInSec !== null && expiresInSec > 0 ? expiresInSec : null,
      expired,
      directHint: firstNonEmptyStr(item.direct_hint),
      pending,
    };
  });

  const selectedSwarmId = firstNonEmptyStr(obj.selected_swarm_id, swarms[0]?.swarmId);
  const selectedSwarm = swarms.find((s) => s.swarmId === selectedSwarmId) ?? swarms[0] ?? null;
  const selectedAgents = selectedSwarmId
    ? agents.filter((a) => !a.swarmId || a.swarmId === selectedSwarmId)
    : agents;
  const activeAgents = selectedAgents.filter((a) => a.status !== "DEAD");
  const deadAgents = selectedAgents.filter((a) => a.status === "DEAD");
  const pendingInboxCards = inboxCards.filter((c) => c.pending);

  const liveAgentsFallback =
    agents.length > 0
      ? agents.filter((a) => a.status !== "DEAD").length
      : swarms.reduce((acc, s) => acc + s.agentCount, 0);
  const runningAgentsFallback =
    agents.length > 0
      ? agents.filter((a) => a.status === "RUNNING" || a.status === "WORKING").length
      : swarms.reduce((acc, s) => acc + s.workingAgents, 0);
  const waitingAgentsFallback =
    agents.length > 0
      ? agents.filter((a) => a.status === "WAITING").length
      : swarms.reduce((acc, s) => acc + s.waitingAgents, 0);
  const blockedAgentsFallback =
    agents.length > 0
      ? agents.filter((a) => a.status.includes("BLOCKED")).length
      : swarms.reduce((acc, s) => acc + s.blockedAgents, 0);
  const deadAgentsFallback = agents.filter((a) => a.status === "DEAD").length;

  return {
    swarms,
    selectedSwarmId,
    selectedSwarm,
    agents,
    selectedAgents,
    activeAgents,
    deadAgents,
    messages,
    tasks,
    inboxCards,
    pendingInboxCards,
    updatedAt: firstNonEmptyStr(obj.updated_at),
    counts: {
      swarms: readNumber(rawSummary, "swarms_total", "swarms") ?? swarms.length,
      agents: readNumber(rawSummary, "live_agents") ?? liveAgentsFallback,
      running: readNumber(rawSummary, "working_agents") ?? runningAgentsFallback,
      waiting: readNumber(rawSummary, "waiting_agents") ?? waitingAgentsFallback,
      blocked: readNumber(rawSummary, "blocked_agents") ?? blockedAgentsFallback,
      dead: readNumber(rawSummary, "dead_agents") ?? deadAgentsFallback,
      pendingCards: readNumber(rawSummary, "pending_cards") ?? pendingInboxCards.length,
      tasks: readNumber(rawSummary, "tasks_total") ?? tasks.length,
      tasksDone:
        readNumber(rawSummary, "tasks_done") ?? tasks.filter((t) => t.status === "DONE").length,
    },
  };
}

/**
 * 解析 NDJSON 增量文本块，返回剩余未闭合行、快照、错误与保序事件流。
 * @param {string} pendingBuffer
 * @param {string} chunk
 */
export function consumeNdjsonChunk(pendingBuffer, chunk) {
  const combined = `${pendingBuffer}${chunk}`;
  const lines = combined.split(/\r?\n/);
  const rest = lines.pop() ?? "";
  const snapshots = [];
  const errors = [];
  const events = [];

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;
    try {
      const snapshot = normalizeBoardSnapshot(JSON.parse(line));
      snapshots.push(snapshot);
      events.push({ kind: "snapshot", snapshot });
    } catch (err) {
      const error = err instanceof Error ? err.message : String(err);
      errors.push(error);
      events.push({ kind: "error", error });
    }
  }
  return { rest, snapshots, errors, events };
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
        const { rest, snapshots, events } = consumeNdjsonChunk(ndjsonBuffer, piece.text);
        ndjsonBuffer = rest;
        if (events.length > 0) {
          const lastEvent = events[events.length - 1];
          if (lastEvent.kind === "snapshot") {
            applySnapshot($, state, lastEvent.snapshot);
          } else {
            if (snapshots.length > 0) {
              state.snapshot = snapshots[snapshots.length - 1];
            }
            applyOffline($, state, lastEvent.error);
          }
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

function formatAgentRow(agent, isNarrow) {
  const pendingTag = agent.pendingCardCount > 0 ? ` !${agent.pendingCardCount}` : "";
  if (isNarrow) {
    return `[${agent.status}] ${agent.name} (${agent.role})${pendingTag}`;
  }
  const blockedDetail =
    agent.status.includes("BLOCKED") && (agent.blockedReason || agent.blockedKind)
      ? ` (${agent.blockedReason || agent.blockedKind})`
      : "";
  return (
    `[${agent.status}] ${agent.name} · ${agent.role}` +
    `${agent.harness ? ` · ${agent.harness}` : ""}` +
    `${agent.model ? `/${agent.model}` : ""}` +
    `${agent.worktree ? ` · ${agent.worktree}` : ""}` +
    `${pendingTag}${blockedDetail}`
  );
}

function renderMembersTab(ui, snap, maxCols, maxRows, isNarrow) {
  const { Box, Text } = ui;
  const nodes = [];
  const swarmTitle = snap.selectedSwarm ? snap.selectedSwarm.title : "无活跃集群";
  const swarmStatusTag =
    snap.selectedSwarm && snap.selectedSwarm.status && snap.selectedSwarm.status !== "UNKNOWN"
      ? ` [${snap.selectedSwarm.status}]`
      : "";
  const deadSummary = snap.deadAgents.length > 0 ? ` · 已结束:${snap.deadAgents.length}` : "";
  nodes.push(
    Text(
      { bold: true, color: "cyan" },
      truncateLine(
        `集群(${snap.counts.swarms}): ${swarmTitle}${swarmStatusTag} · 活跃:${snap.activeAgents.length}${deadSummary}`,
        maxCols,
      ),
    ),
  );
  if (snap.activeAgents.length === 0 && snap.deadAgents.length === 0) {
    nodes.push(Text({ dimColor: true }, "暂无活跃 Agent。"));
    return Box({ flexDirection: "column" }, nodes);
  }

  let remaining = Math.max(1, maxRows - 1);
  if (snap.activeAgents.length === 0) {
    nodes.push(Text({ dimColor: true }, "当前集群暂无活跃 Agent。"));
    remaining -= 1;
  } else {
    for (const agent of snap.activeAgents.slice(0, remaining)) {
      const color = agent.status.includes("BLOCKED")
        ? "red"
        : agent.status === "RUNNING" || agent.status === "WORKING"
          ? "green"
          : "gray";
      nodes.push(Text({ color }, truncateLine(formatAgentRow(agent, isNarrow), maxCols)));
      remaining -= 1;
    }
  }

  if (snap.deadAgents.length > 0 && remaining > 0) {
    nodes.push(
      Text({ dimColor: true }, truncateLine(`历史已结束 (${snap.deadAgents.length})`, maxCols)),
    );
    remaining -= 1;
    for (const agent of snap.deadAgents.slice(0, remaining)) {
      nodes.push(Text({ dimColor: true }, truncateLine(formatAgentRow(agent, isNarrow), maxCols)));
    }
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

  const activeInbox = snap.pendingInboxCards;
  const pendingCount = snap.counts.pendingCards;
  if (pendingCount > 0 || activeInbox.length > 0) {
    nodes.push(
      Text(
        { bold: true, color: "yellow" },
        truncateLine(`待审批卡片 (${pendingCount || activeInbox.length})`, maxCols),
      ),
    );
    budget -= 1;
    for (const card of activeInbox.slice(0, Math.max(1, Math.min(4, budget)))) {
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

  nodes.push(
    Text(
      { bold: true, color: "cyan" },
      truncateLine(`任务列表 (${snap.counts.tasksDone}/${snap.counts.tasks} 完成)`, maxCols),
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
  }).catch(($, a, b) => {
    const err = a instanceof Error ? a : b instanceof Error ? b : (b ?? a);
    const msg = err instanceof Error ? err.message : String(err ?? "unknown");
    return { text: `打开 NERV Board 失败：${msg}` };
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
        state.online
          ? "● NERV"
          : `○ NERV(离线${state.lastError ? `:${truncateLine(state.lastError, 24)}` : ""})`,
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
