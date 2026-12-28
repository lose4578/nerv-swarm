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
 * 规整 `nervctl board --json` 快照为统一视图模型（与 Claude Mod 契约完全一致）。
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
      pendingCards: inboxCards.length,
      tasks: tasks.length,
    },
  };
}

/**
 * 增量解析 NDJSON 块。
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
      snapshots.push(normalizeBoardSnapshot(JSON.parse(line)));
    } catch (err) {
      errors.push(err instanceof Error ? err.message : String(err));
    }
  }
  return { rest, snapshots, errors };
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
  const parts = [
    dot,
    fg(theme, "muted", "NERV"),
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
 * @param {{ online: boolean; snapshot: ReturnType<typeof normalizeBoardSnapshot> | null }} state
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
  const headlineParts = [`NERV [${snap.selectedSwarm?.title || "swarm"}]`, `sw:${swarms} ag:${agents}`];
  if (blocked > 0) headlineParts.push(`blk:${blocked}`);
  if (pendingCards > 0) headlineParts.push(`!${pendingCards} 待审批`);
  headlineParts.push("(Alt+N 打开看板)");
  lines.push(fg(theme, pendingCards > 0 ? "warning" : "accent", headlineParts.join(" · ")));

  if (snap.inboxCards.length > 0) {
    const top = snap.inboxCards[0];
    const cardLine = `↳ [${top.shortCode}] ${top.agentName ? `${top.agentName}: ` : ""}${top.summary}`;
    lines.push(fg(theme, "muted", fitLine(cardLine, 96)));
  }
  return lines;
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
    lines.push(
      fg(theme, "accent", fitLine(`Swarms (${snap.counts.swarms}) · 当前: ${title}`, innerWidth)),
    );
    if (snap.agents.length === 0) {
      lines.push(fg(theme, "dim", "暂无活跃 Agent。"));
      return lines;
    }
    for (const ag of snap.agents) {
      const pending = ag.pendingCardCount > 0 ? ` !${ag.pendingCardCount}` : "";
      const raw = isNarrow
        ? `[${ag.status}] ${ag.name} (${ag.role})${pending}`
        : `[${ag.status}] ${ag.name} · ${ag.role}` +
          `${ag.harness ? ` · ${ag.harness}` : ""}` +
          `${ag.model ? `/${ag.model}` : ""}` +
          `${ag.worktree ? ` · ${ag.worktree}` : ""}${pending}`;
      const role = ag.status.includes("BLOCKED") || ag.status === "DEAD"
        ? "error"
        : ag.status === "RUNNING" || ag.status === "WORKING"
          ? "accent"
          : "muted";
      lines.push(fg(theme, role, fitLine(raw, innerWidth)));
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

  // tasks & inbox
  if (snap.inboxCards.length > 0) {
    lines.push(fg(theme, "warning", fitLine(`待审批卡片 (${snap.inboxCards.length})`, innerWidth)));
    for (const card of snap.inboxCards) {
      const ttl = card.expiresInSec != null ? ` (${card.expiresInSec}s)` : "";
      const raw = isNarrow
        ? `! [${card.shortCode}] ${card.summary}`
        : `! [${card.shortCode}] ${card.agentName ? `${card.agentName}: ` : ""}${card.summary}${ttl}`;
      lines.push(fg(theme, "warning", fitLine(raw, innerWidth)));
    }
  } else {
    lines.push(fg(theme, "dim", "待审批收件箱为空。"));
  }

  const doneCount = snap.tasks.filter((t) => t.status === "DONE").length;
  lines.push(fg(theme, "accent", fitLine(`任务进度 (${doneCount}/${snap.tasks.length} 完成)`, innerWidth)));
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
      const { rest, snapshots, errors } = consumeNdjsonChunk(ndjsonBuffer, String(chunk));
      ndjsonBuffer = rest;
      if (snapshots.length > 0) {
        applySnapshot(snapshots[snapshots.length - 1]);
      } else if (errors.length > 0 && !state.online) {
        applyOffline(`快照解析失败: ${errors[0]}`);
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
