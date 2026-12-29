// Pi (`@earendil-works/pi-coding-agent`) 原生 Extension 极简状态徽标与统一 TUI 启动器：
// 1. 后台订阅 `nervctl board --json --watch` NDJSON 流（离线降级、进程清理无僵尸）；
// 2. `setStatus` 单行状态徽标 + 有待审批/阻塞时的 `aboveEditor` 醒目提醒（守护 `ctx.ui.theme` 延迟初始化）；
// 3. `alt+n` 与 `/nerv-board` 在 herdr / tmux 下唤起统一 Charm TUI，无复用器时通知当前状态与 `nervctl` / Web URL 指引。

import { execFile, spawn } from "node:child_process";

export const NERV_PI_SHORTCUT = "alt+n";
export const NERV_PI_COMMAND = "nerv-board";
export const NERV_PI_UI_KEY = "nerv";
export const DEFAULT_WATCH_INTERVAL_MS = 2000;
const DEFAULT_NERVCTL_BIN = "nervctl";
const RETRY_DELAY_MS = 5000;
const REFRESH_TIMEOUT_MS = 3000;
const UNKNOWN_OVERLAY_RE = /flag provided but not defined:.*overlay|unknown flag:.*--overlay/i;

const str = (...vals) => vals.map((v) => String(v ?? "").trim()).find(Boolean) ?? "";
const num = (v) => (v !== undefined && v !== null && v !== "" && Number.isFinite(Number(v)) ? Number(v) : null);
const fitLine = (text, max = 80) => {
  const s = String(text ?? "").replace(/\s+/g, " ").trim();
  const n = Math.max(8, Math.floor(max || 80));
  return s.length <= n ? s : `${s.slice(0, n - 1)}…`;
};

/** 探测终端复用器（按 herdr -> tmux 优先级，与 `clients/cli-tui/term_host.go` 对齐）。 */
export function detectTermMultiplexer(env = process.env) {
  if (!env || typeof env !== "object") return null;
  if (str(env.HERDR_ENV) === "1") return "herdr";
  if (str(env.TMUX) !== "") return "tmux";
  return null;
}

/** 规整 `nervctl board --json` 快照为摘要模型；遇到 watch 错误帧直接抛错，严禁当作在线空快照。 */
export function normalizeBoardSnapshot(raw) {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("nervctl board 快照必须是 JSON 对象");
  }
  const obj = /** @type {Record<string, unknown>} */ (raw);
  if (typeof obj.error === "string" && obj.error.trim() !== "") throw new Error(obj.error.trim());

  const swarms = Array.isArray(obj.swarms) ? obj.swarms : [];
  const agents = Array.isArray(obj.agents) ? obj.agents : [];
  const inbox = Array.isArray(obj.inbox_cards) ? obj.inbox_cards : [];
  const summary = obj.summary && typeof obj.summary === "object" && !Array.isArray(obj.summary) ? obj.summary : null;

  const pendingCards = inbox
    .map((c) => {
      const it = /** @type {Record<string, unknown>} */ (c ?? {});
      const cardId = str(it.card_id);
      const kind = str(it.kind).toUpperCase();
      const st = str(it.state).toUpperCase();
      return {
        shortCode: str(it.short_code, it.code, cardId, it.item_id, it.id, kind, "INBOX"),
        agentName: str(it.agent_name, it.agent, it.agent_id),
        summary: str(it.summary, it.action_type, it.title, kind, "待审批操作"),
        pending: !it.expired && (st ? st === "OPEN" : Boolean(cardId || !kind || kind === "RUNTIME_BLOCKED")),
      };
    })
    .filter((c) => c.pending);

  const selectedSwarmId = str(obj.selected_swarm_id, swarms[0]?.swarm_id, swarms[0]?.id);
  const sel = swarms.find((s) => str(s?.swarm_id, s?.id) === selectedSwarmId) ?? swarms[0];

  return {
    selectedSwarmId,
    selectedSwarmTitle: sel ? str(sel.title, sel.project_name, sel.name, sel.project_id, sel.swarm_id) : "",
    topPendingCard: pendingCards[0] ?? null,
    webUrl: str(obj.web_url),
    updatedAt: str(obj.updated_at),
    counts: {
      swarms: num(summary?.swarms_total) ?? num(summary?.swarms) ?? swarms.length,
      agents: num(summary?.live_agents) ?? agents.filter((a) => str(a?.state, a?.status).toUpperCase() !== "DEAD").length,
      blocked: num(summary?.blocked_agents) ?? agents.filter((a) => str(a?.state, a?.status).toUpperCase().includes("BLOCKED")).length,
      pendingCards: num(summary?.pending_cards) ?? pendingCards.length,
    },
  };
}

/** 增量解析 NDJSON 文本块，返回剩余半行、快照、错误与保序事件流。 */
export function consumeNdjsonChunk(pendingBuffer, chunk) {
  const lines = `${pendingBuffer}${chunk}`.split(/\r?\n/);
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

function appendScopeArgs(args, cfg) {
  if (cfg.cwd) args.push("--cwd", cfg.cwd);
  if (cfg.swarmId) args.push("--swarm", cfg.swarmId);
  if (cfg.endpoint) args.push("--endpoint", cfg.endpoint);
  return args;
}

/** 构造 `nervctl board --json [--watch]` 子参数数组。 */
export function buildNervctlBoardArgs(cfg, watch = Boolean(cfg.watch)) {
  const args = ["board", "--json"];
  if (watch) args.push("--watch", "--interval", `${Math.max(1, Math.round((cfg.intervalMs ?? DEFAULT_WATCH_INTERVAL_MS) / 1000))}s`);
  return appendScopeArgs(args, cfg);
}

/** 构造统一 Charm TUI 唤起子参数数组（`--overlay` 或 `--popup`）。 */
export function buildNervctlLaunchArgs(cfg, mode = "overlay") {
  return appendScopeArgs(["board", mode === "popup" ? "--popup" : "--overlay"], cfg);
}

/** 斜杠命令参数补全。 */
export function completeBoardArgs(prefix) {
  const typed = String(prefix ?? "").trimStart().toLowerCase();
  const options = ["refresh", "status"].filter((v) => v.startsWith(typed));
  return options.length > 0 ? options.map((value) => ({ value, label: value })) : null;
}

function safeReadTheme(ui) {
  try {
    return typeof ui?.theme?.fg === "function" ? ui.theme : null;
  } catch {
    return null;
  }
}

const fg = (theme, role, text) => (theme ? theme.fg(role, text) : text);

/** 渲染底部状态栏单行徽标。 */
export function formatStatusText(state, theme = null) {
  if (!state.snapshot) return `${fg(theme, "dim", "○")} ${fg(theme, "muted", "NERV 离线")}`;
  const { swarms, agents, blocked, pendingCards } = state.snapshot.counts;
  const parts = [
    state.online ? fg(theme, "accent", "●") : fg(theme, "warning", "○"),
    fg(theme, state.online ? "muted" : "warning", state.online ? "NERV" : "NERV(离线)"),
    fg(theme, "text", `sw:${swarms} ag:${agents}`),
  ];
  if (blocked > 0) parts.push(fg(theme, "error", `blk:${blocked}`));
  if (pendingCards > 0) parts.push(fg(theme, "error", `▲ ${pendingCards} 待签`));
  return parts.join(" ");
}

/** 渲染编辑器上方待审批/阻塞告警 Widget（平稳态返回 undefined 自动隐藏）。 */
export function formatAboveEditorWidget(state, theme = null, alwaysShow = false) {
  const snap = state.snapshot;
  if (!snap) return undefined;
  const { swarms, agents, blocked, pendingCards } = snap.counts;
  if (!alwaysShow && pendingCards === 0 && blocked === 0) return undefined;

  const headline = [
    `${state.online ? "NERV" : "NERV(离线)"} [${snap.selectedSwarmTitle || "swarm"}]`,
    `sw:${swarms} ag:${agents}`,
    blocked > 0 ? `blk:${blocked}` : "",
    pendingCards > 0 ? `▲ ${pendingCards} 待签` : "",
    !state.online && state.lastError ? fitLine(state.lastError, 28) : "",
    "Alt+N 或 /nerv-board",
  ]
    .filter(Boolean)
    .join(" · ");

  const lines = [fg(theme, pendingCards > 0 ? "error" : !state.online ? "warning" : "accent", headline)];
  if (snap.topPendingCard) {
    const c = snap.topPendingCard;
    lines.push(fg(theme, "muted", fitLine(`↳ [${c.shortCode}] ${c.agentName ? `${c.agentName}: ` : ""}${c.summary}`, 96)));
  }
  return lines;
}

/** 格式化状态通知文本（无复用器时附带 `nervctl` 启动命令与 Web URL 指引）。 */
export function formatStatusNotice(state, opts = {}) {
  const bin = opts.nervctlBin || DEFAULT_NERVCTL_BIN;
  const cmdHint = opts.swarmId ? `${bin} board --swarm ${opts.swarmId}` : bin;
  const parts = [formatStatusText(state, null)];
  if (!state.online && state.lastError) parts.push(fitLine(state.lastError, 48));
  if (opts.noMux) parts.push(`未检测到 herdr/tmux，终端运行 \`${cmdHint}\``);
  if (state.snapshot?.webUrl) parts.push(`Web: ${state.snapshot.webUrl}`);
  return parts.join(" · ");
}

/**
 * Pi Extension 入口：`export default function nervPiExtension(pi, options)`。
 * @param {any} pi
 * @param {{ nervctlBin?: string; intervalMs?: number; cwd?: string; swarmId?: string; endpoint?: string; alwaysShowWidget?: boolean; retryDelayMs?: number; env?: Record<string, string | undefined>; launchMode?: "overlay" | "popup"; spawnImpl?: typeof spawn; execFileImpl?: typeof execFile }} [options]
 */
export default function nervPiExtension(pi, options = {}) {
  const retryDelayMs = Math.max(100, Number(options.retryDelayMs) || RETRY_DELAY_MS);
  const alwaysShowWidget = Boolean(options.alwaysShowWidget);
  const env = options.env ?? process.env;
  const spawnFn = options.spawnImpl || spawn;
  const execFileFn = options.execFileImpl || execFile;

  const state = {
    nervctlBin: options.nervctlBin || DEFAULT_NERVCTL_BIN,
    intervalMs: Math.max(250, Number(options.intervalMs) || DEFAULT_WATCH_INTERVAL_MS),
    cwd: options.cwd,
    swarmId: options.swarmId,
    endpoint: options.endpoint,
    online: false,
    snapshot: /** @type {ReturnType<typeof normalizeBoardSnapshot> | null} */ (null),
    lastError: /** @type {string | null} */ (null),
    disposed: false,
  };

  let lastCtx = /** @type {any} */ (null);
  let watchChild = /** @type {any} */ (null);
  let retryTimer = /** @type {ReturnType<typeof setTimeout> | null} */ (null);

  function syncHostUi(ctx) {
    if (ctx) lastCtx = ctx;
    const activeCtx = ctx || lastCtx;
    if (!activeCtx || activeCtx.hasUI === false || !activeCtx.ui) return;
    const theme = safeReadTheme(activeCtx.ui);
    activeCtx.ui.setStatus?.(NERV_PI_UI_KEY, formatStatusText(state, theme));
    activeCtx.ui.setWidget?.(NERV_PI_UI_KEY, formatAboveEditorWidget(state, theme, alwaysShowWidget), {
      placement: "aboveEditor",
    });
  }

  const applySnapshot = (snapshot) => {
    state.snapshot = snapshot;
    state.online = true;
    state.lastError = null;
    syncHostUi(lastCtx);
  };
  const applyOffline = (reason) => {
    state.online = false;
    state.lastError = reason || "nervctl 不可达";
    syncHostUi(lastCtx);
  };

  function scheduleRetry() {
    if (state.disposed || retryTimer !== null) return;
    retryTimer = setTimeout(() => {
      retryTimer = null;
      if (!state.disposed) startWatch();
    }, retryDelayMs);
    retryTimer.unref?.();
  }

  function startWatch() {
    if (state.disposed || watchChild) return;
    if (retryTimer !== null) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
    let child;
    try {
      child = spawnFn(state.nervctlBin, buildNervctlBoardArgs(state, true), {
        cwd: state.cwd,
        stdio: ["ignore", "pipe", "pipe"],
      });
    } catch (err) {
      applyOffline(err instanceof Error ? err.message : String(err));
      return scheduleRetry();
    }

    watchChild = child;
    let buf = "";
    let lastStderr = "";
    child.stdout?.on("data", (chunk) => {
      if (state.disposed || watchChild !== child) return;
      const { rest, snapshots, events } = consumeNdjsonChunk(buf, String(chunk));
      buf = rest;
      const last = events[events.length - 1];
      if (last?.kind === "snapshot") applySnapshot(last.snapshot);
      else if (last) {
        if (snapshots.length > 0) state.snapshot = snapshots[snapshots.length - 1];
        applyOffline(last.error);
      }
    });
    child.stderr?.on("data", (chunk) => {
      const msg = String(chunk).trim();
      if (msg) lastStderr = msg;
    });
    child.on("error", (err) => {
      if (watchChild === child) watchChild = null;
      if (!state.disposed) {
        applyOffline(err instanceof Error ? err.message : String(err));
        scheduleRetry();
      }
    });
    child.on("close", (code) => {
      if (watchChild === child) watchChild = null;
      if (!state.disposed) {
        applyOffline(lastStderr || (code === 0 ? "nervctl watch 流已结束" : `nervctl watch 退出 (code=${code})`));
        scheduleRetry();
      }
    });
  }

  const execNervctl = (args, execOpts) =>
    new Promise((resolve) => {
      try {
        execFileFn(state.nervctlBin, args, execOpts, (err, stdout, stderr) =>
          resolve({ err, stdout: str(stdout), stderr: str(stderr) }),
        );
      } catch (err) {
        resolve({ err, stdout: "", stderr: "" });
      }
    });

  async function refreshOnce() {
    const { err, stdout, stderr } = await execNervctl(buildNervctlBoardArgs(state, false), {
      cwd: state.cwd,
      timeout: REFRESH_TIMEOUT_MS,
      encoding: "utf8",
    });
    if (state.disposed) return false;
    if (err || !stdout) {
      applyOffline(stderr || (err instanceof Error ? err.message : err ? String(err) : "nervctl 返回空快照"));
      return false;
    }
    try {
      applySnapshot(normalizeBoardSnapshot(JSON.parse(stdout)));
      return true;
    } catch (parseErr) {
      applyOffline(parseErr instanceof Error ? parseErr.message : String(parseErr));
      return false;
    }
  }

  function stopWatch() {
    state.disposed = true;
    if (retryTimer !== null) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
    const child = watchChild;
    watchChild = null;
    try {
      child?.kill?.();
    } catch {
      // 子进程已退出时忽略
    }
  }

  /** 在 herdr / tmux 中唤起统一 Charm TUI；无复用器或非交互模式时以简洁通知降级。 */
  async function openBoard(ctx) {
    if (ctx) lastCtx = ctx;
    const activeCtx = ctx || lastCtx;
    if (activeCtx?.cwd && !state.cwd) state.cwd = activeCtx.cwd;
    startWatch();
    syncHostUi(activeCtx);

    if (!activeCtx || activeCtx.hasUI === false) {
      const notice = formatStatusNotice(state, state);
      activeCtx?.ui?.notify?.(`${notice}（当前无交互 UI）`, "info");
      return { launched: false, reason: "no-ui", notice };
    }
    const host = detectTermMultiplexer(env);
    if (!host) {
      const notice = formatStatusNotice(state, { ...state, noMux: true });
      activeCtx.ui?.notify?.(notice, "info");
      return { launched: false, reason: "no-mux", notice };
    }

    const runMode = (mode) => execNervctl(buildNervctlLaunchArgs(state, mode), { cwd: state.cwd, encoding: "utf8" });
    let mode = options.launchMode || "overlay";
    let res = await runMode(mode);
    if (res.err && mode === "overlay" && !options.launchMode && UNKNOWN_OVERLAY_RE.test(res.stderr || String(res.err))) {
      mode = "popup";
      res = await runMode(mode);
    }
    if (res.err) {
      const error = res.stderr || (res.err instanceof Error ? res.err.message : String(res.err));
      activeCtx.ui?.notify?.(`打开 NERV Board 失败：${error}`, "error");
      return { launched: false, host, mode, error };
    }
    syncHostUi(activeCtx);
    return { launched: true, host, mode };
  }

  pi.registerShortcut(NERV_PI_SHORTCUT, {
    description: "唤起 NERV 统一交互看板",
    handler: async (ctx) => void (await openBoard(ctx)),
  });

  pi.registerCommand(NERV_PI_COMMAND, {
    description: "唤起 NERV 统一交互看板（或 refresh / status）",
    getArgumentCompletions: (prefix) => completeBoardArgs(prefix),
    handler: async (args, ctx) => {
      const arg = str(args).toLowerCase();
      if (arg === "refresh" || arg === "r") {
        await refreshOnce();
        ctx?.ui?.notify?.(formatStatusNotice(state, state), "info");
        return;
      }
      if (arg === "status") {
        syncHostUi(ctx);
        ctx?.ui?.notify?.(formatStatusNotice(state, state), "info");
        return;
      }
      await openBoard(ctx);
    },
  });

  if (typeof pi.on === "function") {
    pi.on("session_start", async (_event, ctx) => {
      if (ctx?.cwd && !state.cwd) state.cwd = ctx.cwd;
      startWatch();
      syncHostUi(ctx);
    });
    for (const ev of ["session_switch", "session_tree"]) pi.on(ev, async (_e, ctx) => syncHostUi(ctx));
    for (const ev of ["session_shutdown", "session_end"]) pi.on(ev, async () => stopWatch());
  }

  return { getState: () => ({ ...state }), refreshOnce, openBoard, syncHostUi, stopWatch };
}
