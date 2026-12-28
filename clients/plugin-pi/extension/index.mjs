// Pi (`@earendil-works/pi-coding-agent`) 原生 Extension 浮层看板插件：
// 薄壳复用 `nervctl board --json --watch` 统一 NDJSON 快照流，提供：
// 1. 全局快捷键 `alt+n` 与零 LLM 斜杠命令 `/nerv-board`；
// 2. `ctx.hasUI` 保护下的 `ctx.ui.custom` 交互式浮层（3 标签页：Members / Board / Tasks & Inbox）；
// 3. `ctx.ui.setStatus("nerv", ...)` 常驻状态徽标与 `ctx.ui.setWidget("nerv", ..., { placement: "aboveEditor" })` 待审批提醒；
// 4. `try/catch` 安全守护 `ctx.ui.theme`（兼容 pi-web 延迟初始化）与离线无崩溃降级。

import { execFile, spawn } from "node:child_process";

export const NERV_PI_SHORTCUT = "alt+n";
export const NERV_PI_COMMAND = "nerv-board";
export const NERV_PI_UI_KEY = "nerv";
export const NERV_PI_TABS = Object.freeze(["members", "board", "tasks"]);
export const DEFAULT_WATCH_INTERVAL_MS = 2000;
const DEFAULT_NERVCTL_BIN = "nervctl";
const RETRY_DELAY_MS = 5000;
const REFRESH_TIMEOUT_MS = 3000;

const TAB_TITLES = Object.freeze({
  members: "1:Members",
  board: "2:Board",
  tasks: "3:Tasks & Inbox",
});

/**
 * 截断单行显示文本以适配浮层列宽。
 * @param {string} text
 * @param {number} maxWidth
 */
export function fitLine(text, maxWidth) {
  const clean = String(text ?? "").replace(/\s+/g, " ").trim();
  const limit = Math.max(8, Math.floor(maxWidth || 80));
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
 * 增量解析 NDJSON 块，返回剩余未闭合行、快照、错误与保序事件流。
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
 * 构造 `nervctl board --json [--watch]` 子参数数组（不含可执行文件名）。
 * @param {{ watch: boolean; intervalMs: number; cwd?: string; swarmId?: string; endpoint?: string }} cfg
 */
export function buildNervctlBoardArgs(cfg) {
  const args = ["board", "--json"];
  if (cfg.watch) {
    const intervalSec = Math.max(1, Math.round(cfg.intervalMs / 1000));
    args.push("--watch", "--interval", `${intervalSec}s`);
  }
  if (cfg.cwd) args.push("--cwd", cfg.cwd);
  if (cfg.swarmId) args.push("--swarm", cfg.swarmId);
  if (cfg.endpoint) args.push("--endpoint", cfg.endpoint);
  return args;
}

/**
 * 解析斜杠命令参数与补全候选项。
 * @param {string} prefix
 */
export function completeBoardArgs(prefix) {
  const typed = String(prefix ?? "").trimStart().toLowerCase();
  const options = ["members", "board", "tasks", "refresh", "status"].filter((v) =>
    v.startsWith(typed),
  );
  return options.length > 0 ? options.map((value) => ({ value, label: value })) : null;
}

/**
 * 解析标签页名称。
 * @param {string} raw
 * @returns {"members" | "board" | "tasks" | null}
 */
function parseTabArg(raw) {
  const token = String(raw ?? "").trim().toLowerCase();
  if (token === "1" || token === "members" || token === "m") return "members";
  if (token === "2" || token === "board" || token === "b") return "board";
  if (token === "3" || token === "tasks" || token === "inbox" || token === "t") return "tasks";
  return null;
}

/**
 * 安全读取 `ctx.ui.theme`：守护 pi-web / RPC 模式下 theme proxy 尚未初始化抛错的问题。
 * @param {any} ui
 */
function safeReadTheme(ui) {
  try {
    const theme = ui?.theme;
    return theme && typeof theme.fg === "function" ? theme : null;
  } catch {
    return null;
  }
}

/**
 * 按主题着色；主题不可用或着色报错时退回纯文本。
 * @param {any} theme
 * @param {string} role
 * @param {string} text
 */
function fg(theme, role, text) {
  if (!theme || typeof theme.fg !== "function") return text;
  try {
    return theme.fg(role, text);
  } catch {
    return text;
  }
}

/**
 * 渲染底部状态栏紧凑文本。
 * @param {{ online: boolean; snapshot: ReturnType<typeof normalizeBoardSnapshot> | null; lastError: string | null }} state
 * @param {any} theme
 */
export function formatStatusText(state, theme = null) {
  if (!state.snapshot) {
    return `${fg(theme, "dim", "○")} ${fg(theme, "muted", "NERV 离线")}`;
  }
  const { swarms, agents, blocked, pendingCards } = state.snapshot.counts;
  const dot = state.online ? fg(theme, "accent", "●") : fg(theme, "warning", "○");
  const label = state.online ? "NERV" : "NERV(离线)";
  const parts = [
    dot,
    fg(theme, state.online ? "muted" : "warning", label),
    fg(theme, "text", `sw:${swarms} ag:${agents}`),
  ];
  if (blocked > 0) {
    parts.push(fg(theme, "error", `blk:${blocked}`));
  }
  if (pendingCards > 0) {
    parts.push(fg(theme, "warning", `!${pendingCards} 待审批`));
  }
  return parts.join(" ");
}

/**
 * 渲染编辑器上方提醒 Widget 行（无待审批/阻塞且未强制开启时返回 undefined 隐藏）。
 * @param {{ online: boolean; snapshot: ReturnType<typeof normalizeBoardSnapshot> | null; lastError?: string | null }} state
 * @param {any} theme
 * @param {boolean} alwaysShow
 */
export function formatAboveEditorWidget(state, theme = null, alwaysShow = false) {
  const snap = state.snapshot;
  if (!snap) return undefined;
  const { swarms, agents, blocked, pendingCards } = snap.counts;
  if (!alwaysShow && pendingCards === 0 && blocked === 0) {
    return undefined;
  }

  const lines = [];
  const prefix = state.online ? "NERV" : "NERV(离线)";
  const headlineParts = [
    `${prefix} [${snap.selectedSwarm?.title || "swarm"}]`,
    `sw:${swarms} ag:${agents}`,
  ];
  if (blocked > 0) headlineParts.push(`blk:${blocked}`);
  if (pendingCards > 0) headlineParts.push(`!${pendingCards} 待审批`);
  if (!state.online && state.lastError) {
    headlineParts.push(fitLine(state.lastError, 28));
  }
  headlineParts.push("(Alt+N 打开看板)");
  lines.push(
    fg(theme, pendingCards > 0 || !state.online ? "warning" : "accent", headlineParts.join(" · ")),
  );

  if (snap.pendingInboxCards.length > 0) {
    const top = snap.pendingInboxCards[0];
    const cardLine = `↳ [${top.shortCode}] ${top.agentName ? `${top.agentName}: ` : ""}${top.summary}`;
    lines.push(fg(theme, "muted", fitLine(cardLine, 96)));
  }
  return lines;
}

/**
 * 格式化单条 Agent 展示行。
 * @param {ReturnType<typeof normalizeBoardSnapshot>["agents"][number]} ag
 * @param {boolean} isNarrow
 */
function formatAgentRow(ag, isNarrow) {
  const pending = ag.pendingCardCount > 0 ? ` !${ag.pendingCardCount}` : "";
  if (isNarrow) {
    return `[${ag.status}] ${ag.name} (${ag.role})${pending}`;
  }
  const blockedDetail =
    ag.status.includes("BLOCKED") && (ag.blockedReason || ag.blockedKind)
      ? ` (${ag.blockedReason || ag.blockedKind})`
      : "";
  return (
    `[${ag.status}] ${ag.name} · ${ag.role}` +
    `${ag.harness ? ` · ${ag.harness}` : ""}` +
    `${ag.model ? `/${ag.model}` : ""}` +
    `${ag.worktree ? ` · ${ag.worktree}` : ""}` +
    `${pending}${blockedDetail}`
  );
}

/**
 * 渲染浮层当前标签页正文行。
 * @param {{ online: boolean; snapshot: ReturnType<typeof normalizeBoardSnapshot> | null; lastError: string | null }} state
 * @param {"members" | "board" | "tasks"} tab
 * @param {number} innerWidth
 * @param {any} theme
 */
function buildTabLines(state, tab, innerWidth, theme) {
  if (!state.snapshot) {
    return [
      fg(theme, "warning", fitLine("NERV 控制面离线", innerWidth)),
      fg(theme, "dim", fitLine(state.lastError || "未收到 nervctl board --json --watch 数据", innerWidth)),
      fg(theme, "muted", fitLine("按 r 立即重试，或确认 nervd 已运行且 nervctl 在 PATH 中。", innerWidth)),
    ];
  }

  const snap = state.snapshot;
  const isNarrow = innerWidth < 68;
  const lines = [];

  if (!state.online) {
    lines.push(
      fg(
        theme,
        "warning",
        fitLine(`离线降级：${state.lastError || "连接中断"}（展示最近快照）`, innerWidth),
      ),
    );
  }

  if (tab === "members") {
    const title = snap.selectedSwarm ? snap.selectedSwarm.title : "无活跃集群";
    const statusTag =
      snap.selectedSwarm && snap.selectedSwarm.status && snap.selectedSwarm.status !== "UNKNOWN"
        ? ` [${snap.selectedSwarm.status}]`
        : "";
    const deadSummary = snap.deadAgents.length > 0 ? ` · 已结束:${snap.deadAgents.length}` : "";
    lines.push(
      fg(
        theme,
        "accent",
        fitLine(
          `Swarms (${snap.counts.swarms}) · 当前: ${title}${statusTag} · 活跃:${snap.activeAgents.length}${deadSummary}`,
          innerWidth,
        ),
      ),
    );
    if (snap.activeAgents.length === 0 && snap.deadAgents.length === 0) {
      lines.push(fg(theme, "dim", "暂无活跃 Agent。"));
      return lines;
    }
    if (snap.activeAgents.length === 0) {
      lines.push(fg(theme, "dim", "当前集群暂无活跃 Agent。"));
    } else {
      for (const ag of snap.activeAgents) {
        const role = ag.status.includes("BLOCKED")
          ? "error"
          : ag.status === "RUNNING" || ag.status === "WORKING"
            ? "accent"
            : "muted";
        lines.push(fg(theme, role, fitLine(formatAgentRow(ag, isNarrow), innerWidth)));
      }
    }
    if (snap.deadAgents.length > 0) {
      lines.push(fg(theme, "dim", fitLine(`历史已结束 (${snap.deadAgents.length})`, innerWidth)));
      for (const ag of snap.deadAgents) {
        lines.push(fg(theme, "dim", fitLine(formatAgentRow(ag, isNarrow), innerWidth)));
      }
    }
    return lines;
  }

  if (tab === "board") {
    if (snap.messages.length === 0) {
      lines.push(fg(theme, "dim", "留言板暂无消息。"));
      return lines;
    }
    for (const msg of snap.messages) {
      const mentions =
        msg.mentions.length > 0 ? ` -> ${msg.mentions.map((m) => `@${m}`).join(",")}` : "";
      const raw = isNarrow
        ? `#${msg.seq} ${msg.from}: ${msg.text}`
        : `#${msg.seq}${msg.time ? ` [${msg.time.slice(11, 19) || msg.time}]` : ""} ${msg.from}${mentions}: ${msg.text}`;
      lines.push(fg(theme, msg.done ? "accent" : "text", fitLine(raw, innerWidth)));
    }
    return lines;
  }

  // 任务与待审批收件箱
  const activeInbox = snap.pendingInboxCards;
  const pendingCount = snap.counts.pendingCards;
  if (pendingCount > 0 || activeInbox.length > 0) {
    lines.push(
      fg(theme, "warning", fitLine(`待审批卡片 (${pendingCount || activeInbox.length})`, innerWidth)),
    );
    for (const card of activeInbox) {
      const ttl = card.expiresInSec != null ? ` (${card.expiresInSec}s)` : "";
      const raw = isNarrow
        ? `! [${card.shortCode}] ${card.summary}`
        : `! [${card.shortCode}] ${card.agentName ? `${card.agentName}: ` : ""}${card.summary}${ttl}`;
      lines.push(fg(theme, "warning", fitLine(raw, innerWidth)));
    }
  } else {
    lines.push(fg(theme, "dim", "待审批收件箱为空。"));
  }

  lines.push(
    fg(
      theme,
      "accent",
      fitLine(`任务进度 (${snap.counts.tasksDone}/${snap.counts.tasks} 完成)`, innerWidth),
    ),
  );
  if (snap.tasks.length === 0) {
    lines.push(fg(theme, "dim", "暂无任务条目。"));
  } else {
    for (const task of snap.tasks) {
      const assignee = !isNarrow && task.assignee ? ` (@${task.assignee})` : "";
      const role = task.status === "BLOCKED" ? "error" : task.status === "DONE" ? "accent" : "text";
      lines.push(fg(theme, role, fitLine(`[${task.status}] ${task.title}${assignee}`, innerWidth)));
    }
  }
  return lines;
}

/**
 * Pi Extension 真实入口：`export default function nervPiExtension(pi, options)`。
 * @param {any} pi
 * @param {{
 *   nervctlBin?: string;
 *   intervalMs?: number;
 *   cwd?: string;
 *   swarmId?: string;
 *   endpoint?: string;
 *   alwaysShowWidget?: boolean;
 *   retryDelayMs?: number;
 *   spawnImpl?: typeof spawn;
 *   execFileImpl?: typeof execFile;
 * }} [options]
 */
export default function nervPiExtension(pi, options = {}) {
  const nervctlBin = options.nervctlBin || DEFAULT_NERVCTL_BIN;
  const intervalMs = Math.max(250, Number(options.intervalMs) || DEFAULT_WATCH_INTERVAL_MS);
  const retryDelayMs = Math.max(100, Number(options.retryDelayMs) || RETRY_DELAY_MS);
  const alwaysShowWidget = Boolean(options.alwaysShowWidget);
  const spawnFn = options.spawnImpl || spawn;
  const execFileFn = options.execFileImpl || execFile;

  const state = {
    online: false,
    snapshot: /** @type {ReturnType<typeof normalizeBoardSnapshot> | null} */ (null),
    lastError: /** @type {string | null} */ (null),
    cwd: options.cwd,
    activeTab: /** @type {"members" | "board" | "tasks"} */ ("members"),
    disposed: false,
  };

  let lastCtx = /** @type {any} */ (null);
  let watchChild = /** @type {any} */ (null);
  let retryTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);
  const listeners = new Set();

  function emitUpdate() {
    syncHostUi(lastCtx);
    for (const listener of listeners) {
      listener();
    }
  }

  function applySnapshot(snapshot) {
    state.snapshot = snapshot;
    state.online = true;
    state.lastError = null;
    emitUpdate();
  }

  function applyOffline(reason) {
    state.online = false;
    state.lastError = reason || "nervctl 不可达";
    emitUpdate();
  }

  /**
   * 在 `ctx.hasUI` 保护下同步底部状态栏与上方提醒 Widget。
   * @param {any} ctx
   */
  function syncHostUi(ctx) {
    if (ctx) lastCtx = ctx;
    const activeCtx = ctx || lastCtx;
    if (!activeCtx || activeCtx.hasUI === false || !activeCtx.ui) return;

    const theme = safeReadTheme(activeCtx.ui);
    if (typeof activeCtx.ui.setStatus === "function") {
      activeCtx.ui.setStatus(NERV_PI_UI_KEY, formatStatusText(state, theme));
    }
    if (typeof activeCtx.ui.setWidget === "function") {
      const widgetLines = formatAboveEditorWidget(state, theme, alwaysShowWidget);
      activeCtx.ui.setWidget(NERV_PI_UI_KEY, widgetLines, { placement: "aboveEditor" });
    }
  }

  function clearRetryTimer() {
    if (retryTimer !== null) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
  }

  function scheduleRetry() {
    if (state.disposed || retryTimer !== null) return;
    retryTimer = setTimeout(() => {
      retryTimer = null;
      if (!state.disposed) {
        startWatch();
      }
    }, retryDelayMs);
    if (typeof retryTimer.unref === "function") {
      retryTimer.unref();
    }
  }

  function startWatch() {
    if (state.disposed || watchChild) return;
    clearRetryTimer();

    const args = buildNervctlBoardArgs({
      watch: true,
      intervalMs,
      cwd: state.cwd,
      swarmId: options.swarmId,
      endpoint: options.endpoint,
    });

    let child;
    try {
      child = spawnFn(nervctlBin, args, {
        cwd: state.cwd,
        stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (err) {
      applyOffline(err instanceof Error ? err.message : String(err));
      scheduleRetry();
      return;
    }

    watchChild = child;
    let ndjsonBuffer = "";
    let lastStderr = "";

    child.stdout?.on("data", (chunk) => {
      if (state.disposed || watchChild !== child) return;
      const { rest, snapshots, events } = consumeNdjsonChunk(ndjsonBuffer, String(chunk));
      ndjsonBuffer = rest;
      if (events.length > 0) {
        const lastEvent = events[events.length - 1];
        if (lastEvent.kind === "snapshot") {
          applySnapshot(lastEvent.snapshot);
        } else {
          if (snapshots.length > 0) {
            state.snapshot = snapshots[snapshots.length - 1];
          }
          applyOffline(lastEvent.error);
        }
      }
    });

    child.stderr?.on("data", (chunk) => {
      const msg = String(chunk).trim();
      if (msg) lastStderr = msg;
    });

    child.on("error", (err) => {
      if (watchChild === child) {
        watchChild = null;
      }
      if (!state.disposed) {
        applyOffline(err instanceof Error ? err.message : String(err));
        scheduleRetry();
      }
    });

    child.on("close", (code) => {
      if (watchChild === child) {
        watchChild = null;
      }
      if (!state.disposed) {
        const detail =
          lastStderr || (code === 0 ? "nervctl watch 流已结束" : `nervctl watch 退出 (code=${code})`);
        applyOffline(detail);
        scheduleRetry();
      }
    });
  }

  function refreshOnce() {
    return new Promise((resolve) => {
      const args = buildNervctlBoardArgs({
        watch: false,
        intervalMs,
        cwd: state.cwd,
        swarmId: options.swarmId,
        endpoint: options.endpoint,
      });
      try {
        execFileFn(
          nervctlBin,
          args,
          { cwd: state.cwd, timeout: REFRESH_TIMEOUT_MS, encoding: "utf8" },
          (err, stdout, stderr) => {
            if (state.disposed) {
              resolve(false);
              return;
            }
            if (err) {
              const detail = String(stderr || "").trim() || err.message;
              applyOffline(detail);
              resolve(false);
              return;
            }
            const raw = String(stdout || "").trim();
            if (!raw) {
              applyOffline("nervctl 返回空快照");
              resolve(false);
              return;
            }
            try {
              applySnapshot(normalizeBoardSnapshot(JSON.parse(raw)));
              resolve(true);
            } catch (parseErr) {
              applyOffline(parseErr instanceof Error ? parseErr.message : String(parseErr));
              resolve(false);
            }
          },
        );
      } catch (err) {
        applyOffline(err instanceof Error ? err.message : String(err));
        resolve(false);
      }
    });
  }

  function stopWatch() {
    state.disposed = true;
    clearRetryTimer();
    const child = watchChild;
    watchChild = null;
    if (child && typeof child.kill === "function") {
      try {
        child.kill();
      } catch {
        // 子进程已终止时忽略
      }
    }
  }

  /**
   * 构造 `ctx.ui.custom` 交互浮层组件（支持 1/2/3、Tab、j/k、r、q/Esc）。
   */
  function createBoardOverlayComponent(tui, theme, keybindings, done) {
    let scrollOffset = 0;
    let closed = false;

    const onSnapshotUpdate = () => {
      if (!closed) {
        tui?.requestRender?.();
      }
    };
    listeners.add(onSnapshotUpdate);

    const close = () => {
      if (closed) return;
      closed = true;
      listeners.delete(onSnapshotUpdate);
      done(undefined);
    };

    const setTab = (tab) => {
      state.activeTab = tab;
      scrollOffset = 0;
      tui?.requestRender?.();
    };

    const cycleTab = (delta) => {
      const idx = NERV_PI_TABS.indexOf(state.activeTab);
      const nextIdx = (idx + delta + NERV_PI_TABS.length) % NERV_PI_TABS.length;
      setTab(NERV_PI_TABS[nextIdx]);
    };

    return {
      render(width) {
        const cols = Math.max(28, Number(width) || 80);
        const innerWidth = Math.max(20, cols - 4);
        const statusWord = state.online ? "在线" : "离线";
        const header = fitLine(
          `NERV Board · ${statusWord}${state.snapshot?.updatedAt ? ` · ${state.snapshot.updatedAt}` : ""}`,
          innerWidth,
        );
        const tabsBar = NERV_PI_TABS.map((t) => {
          const label = TAB_TITLES[t];
          return t === state.activeTab
            ? fg(theme, "accent", `[${label}]`)
            : fg(theme, "muted", ` ${label} `);
        }).join(" ");

        const bodyLines = buildTabLines(state, state.activeTab, innerWidth, theme);
        const maxOffset = Math.max(0, bodyLines.length - 1);
        if (scrollOffset > maxOffset) scrollOffset = maxOffset;
        const visibleBody = bodyLines.slice(scrollOffset, scrollOffset + 16);

        const divider = fg(theme, "dim", "─".repeat(Math.min(innerWidth, 80)));
        const footer = fg(
          theme,
          "dim",
          fitLine("1/2/3 或 Tab 切页 · j/k 滚动 · r 刷新 · q/Esc 关闭", innerWidth),
        );

        return [
          fg(theme, state.online ? "accent" : "warning", header),
          tabsBar,
          divider,
          ...visibleBody,
          divider,
          footer,
        ];
      },

      handleInput(data) {
        if (closed) return;
        const key = String(data ?? "");
        if (
          key === "q" ||
          key === "Q" ||
          key === "\x1b" ||
          key === "\x03" ||
          keybindings?.matches?.(key, "selectCancel")
        ) {
          close();
          return;
        }
        if (key === "1") return setTab("members");
        if (key === "2") return setTab("board");
        if (key === "3") return setTab("tasks");
        if (key === "\t") return cycleTab(1);
        if (key === "\x1b[Z") return cycleTab(-1);
        if (key === "j" || key === "\x1b[B") {
          scrollOffset += 1;
          tui?.requestRender?.();
          return;
        }
        if (key === "k" || key === "\x1b[A") {
          scrollOffset = Math.max(0, scrollOffset - 1);
          tui?.requestRender?.();
          return;
        }
        if (key === "r" || key === "R") {
          void refreshOnce().then(() => {
            if (!closed) tui?.requestRender?.();
          });
        }
      },

      invalidate() {
        // 无内部帧缓存，按当前快照即时渲染
      },

      dispose() {
        closed = true;
        listeners.delete(onSnapshotUpdate);
      },
    };
  }

  /**
   * 在 `ctx.hasUI` 保护下打开交互浮层；非交互模式安全降级不抛错。
   * @param {any} ctx
   */
  async function openBoardOverlay(ctx) {
    if (ctx) lastCtx = ctx;
    const activeCtx = ctx || lastCtx;
    if (activeCtx?.cwd && !state.cwd) {
      state.cwd = activeCtx.cwd;
    }
    startWatch();
    syncHostUi(activeCtx);

    if (!activeCtx || activeCtx.hasUI === false || typeof activeCtx.ui?.custom !== "function") {
      const summary = formatStatusText(state, null);
      activeCtx?.ui?.notify?.(`${summary}（当前无交互 UI，无法打开浮层）`, "info");
      return { opened: false, reason: "no-ui", summary };
    }

    await activeCtx.ui.custom(
      (tui, theme, keybindings, done) =>
        createBoardOverlayComponent(tui, theme, keybindings, done),
      {
        overlay: true,
        overlayOptions: {
          width: "85%",
          anchor: "center",
        },
      },
    );
    syncHostUi(activeCtx);
    return { opened: true };
  }

  pi.registerShortcut(NERV_PI_SHORTCUT, {
    description: "打开 NERV 实时集群浮层看板",
    handler: async (ctx) => {
      await openBoardOverlay(ctx);
    },
  });

  pi.registerCommand(NERV_PI_COMMAND, {
    description: "打开 NERV 实时集群浮层看板（members | board | tasks | refresh | status）",
    getArgumentCompletions: (prefix) => completeBoardArgs(prefix),
    handler: async (args, ctx) => {
      const arg = String(args ?? "").trim().toLowerCase();
      if (arg === "status") {
        syncHostUi(ctx);
        const summary = formatStatusText(state, null);
        ctx?.ui?.notify?.(summary, "info");
        return;
      }
      const tab = parseTabArg(arg);
      if (tab) {
        state.activeTab = tab;
      }
      if (arg === "refresh" || arg === "r") {
        await refreshOnce();
      }
      await openBoardOverlay(ctx);
    },
  });

  if (typeof pi.on === "function") {
    pi.on("session_start", async (_event, ctx) => {
      if (ctx?.cwd && !state.cwd) {
        state.cwd = ctx.cwd;
      }
      startWatch();
      syncHostUi(ctx);
    });

    for (const eventName of ["session_switch", "session_tree"]) {
      pi.on(eventName, async (_event, ctx) => {
        syncHostUi(ctx);
      });
    }

    for (const eventName of ["session_shutdown", "session_end"]) {
      pi.on(eventName, async () => {
        stopWatch();
      });
    }
  }

  return {
    getState: () => ({ ...state }),
    refreshOnce,
    openBoardOverlay,
    syncHostUi,
    stopWatch,
  };
}
