// Claude Code ≥2.1.287 原生 Mod 极简状态徽标与统一 TUI 启动器：
// 1. 后台订阅 `nervctl board --json --watch`（不支持 `$.process.open` 时回落轮询，离线降级无僵尸）；
// 2. `AbovePrompt` 单行紧凑摘要与待审批红字告警；
// 3. `/nerv-board` 在 herdr / tmux 下唤起统一 Charm TUI（`--overlay` / `--popup`），无复用器时输出简洁状态与启动命令。

export const NERV_BOARD_COMMAND = "nerv-board";
export const DEFAULT_POLL_INTERVAL_MS = 2000;
const DEFAULT_NERVCTL_BIN = "nervctl";
const RETRY_INTERVAL_MS = 5000;
const POLL_TIMEOUT_MS = 3000;
const UNKNOWN_OVERLAY_RE = /flag provided but not defined:.*overlay|unknown flag:.*--overlay/i;
const UNSUPPORTED_API_RE = /is not a function|has no such call|not supported|unsupported/i;

const str = (...vals) => vals.map((v) => String(v ?? "").trim()).find(Boolean) ?? "";
const num = (v) => (v !== undefined && v !== null && v !== "" && Number.isFinite(Number(v)) ? Number(v) : null);
const clip = (text, max = 80) => {
  const s = String(text ?? "").replace(/\s+/g, " ").trim();
  const n = Math.max(8, Math.floor(max || 80));
  return s.length <= n ? s : `${s.slice(0, n - 1)}…`;
};

/** 探测终端复用器（按 herdr -> tmux 优先级，与 `clients/cli-tui/term_host.go` 对齐）。 */
export function detectTermMultiplexer(env = globalThis.process?.env) {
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

  const pendingFallback = inbox.filter((c) => {
    const it = /** @type {Record<string, unknown>} */ (c ?? {});
    const kind = str(it.kind).toUpperCase();
    const st = str(it.state).toUpperCase();
    return !it.expired && (st ? st === "OPEN" : Boolean(str(it.card_id) || !kind || kind === "RUNTIME_BLOCKED"));
  }).length;

  const selectedSwarmId = str(obj.selected_swarm_id, swarms[0]?.swarm_id, swarms[0]?.id);
  const sel = swarms.find((s) => str(s?.swarm_id, s?.id) === selectedSwarmId) ?? swarms[0];

  return {
    selectedSwarmId,
    selectedSwarmTitle: sel ? str(sel.title, sel.project_name, sel.name, sel.project_id, sel.swarm_id) : "",
    webUrl: str(obj.web_url),
    updatedAt: str(obj.updated_at),
    counts: {
      swarms: num(summary?.swarms_total) ?? num(summary?.swarms) ?? swarms.length,
      agents: num(summary?.live_agents) ?? agents.filter((a) => str(a?.state, a?.status).toUpperCase() !== "DEAD").length,
      blocked: num(summary?.blocked_agents) ?? agents.filter((a) => str(a?.state, a?.status).toUpperCase().includes("BLOCKED")).length,
      pendingCards: num(summary?.pending_cards) ?? pendingFallback,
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

function appendScopeFlags(argv, cfg) {
  if (cfg.cwd) argv.push("--cwd", cfg.cwd);
  if (cfg.swarmId) argv.push("--swarm", cfg.swarmId);
  if (cfg.endpoint) argv.push("--endpoint", cfg.endpoint);
  return argv;
}

/** 构造 `nervctl board --json [--watch]` 数据源命令参数。 */
export function buildNervctlBoardArgv(cfg, watch = Boolean(cfg.watch)) {
  const argv = [cfg.nervctlBin, "board", "--json"];
  if (watch) argv.push("--watch", "--interval", `${Math.max(1, Math.round((cfg.pollIntervalMs ?? cfg.intervalMs ?? DEFAULT_POLL_INTERVAL_MS) / 1000))}s`);
  return appendScopeFlags(argv, cfg);
}

/** 构造统一 Charm TUI 唤起命令参数（`--overlay` 或 `--popup`）。 */
export function buildNervctlLaunchArgv(cfg, mode = "overlay") {
  return appendScopeFlags([cfg.nervctlBin, "board", mode === "popup" ? "--popup" : "--overlay"], cfg);
}

/** 格式化单行集群状态摘要（无复用器时附带 `nervctl` 启动命令与 Web 链接）。 */
export function formatStatusSummary(state, includeNoMuxHint = false) {
  const cmdHint = state.swarmId ? `${state.nervctlBin} board --swarm ${state.swarmId}` : state.nervctlBin;
  const snap = state.snapshot;
  const parts = !snap
    ? [`○ NERV 离线${state.lastError ? `（${clip(state.lastError, 48)}）` : ""}`]
    : [
        state.online ? "● NERV" : `○ NERV(离线${state.lastError ? `:${clip(state.lastError, 24)}` : ""})`,
        snap.selectedSwarmTitle ? `[${snap.selectedSwarmTitle}]` : "",
        `sw:${snap.counts.swarms} ag:${snap.counts.agents}`,
        snap.counts.blocked > 0 ? `blk:${snap.counts.blocked}` : "",
        snap.counts.pendingCards > 0 ? `▲ ${snap.counts.pendingCards} 待签` : "",
      ];
  if (includeNoMuxHint) parts.push(`未检测到 herdr/tmux，请在终端运行 \`${cmdHint}\``);
  if (snap?.webUrl) parts.push(`Web: ${snap.webUrl}`);
  return parts.filter(Boolean).join(" · ");
}

function setOnline($, state, snapshot) {
  state.snapshot = snapshot;
  state.online = true;
  state.lastError = null;
  $.ui.invalidate("ui.render");
}

function setOffline($, state, reason) {
  state.online = false;
  state.lastError = reason || "nervctl 不可达";
  $.ui.invalidate("ui.render");
}

async function pollOnce($, state) {
  if (state.disposed) return;
  try {
    const init = state.cwd ? { cwd: state.cwd, timeoutMs: POLL_TIMEOUT_MS } : { timeoutMs: POLL_TIMEOUT_MS };
    const res = await $.process.run(buildNervctlBoardArgv(state, false), init);
    if (state.disposed) return;
    if (res.exitCode !== 0) return setOffline($, state, str(res.stderr) || `nervctl 退出码 ${res.exitCode}`);
    const stdout = str(res.stdout);
    if (!stdout) return setOffline($, state, "nervctl 返回空快照");
    setOnline($, state, normalizeBoardSnapshot(JSON.parse(stdout)));
  } catch (err) {
    if (!state.disposed) setOffline($, state, err instanceof Error ? err.message : String(err));
  }
}

function ensurePollLoop($, state) {
  if (state.disposed || state.pollingActive) return;
  state.pollingActive = true;
  void pollOnce($, state);
  state.pollTimer = $.clock.every(state.pollIntervalMs, () => void pollOnce($, state));
}

async function startWatchStream($, state) {
  if (state.disposed || state.streamRunning || state.streamUnsupported) return;
  state.streamRunning = true;
  let buf = "";
  let lastStderr = "";
  try {
    const argv = buildNervctlBoardArgv(state, true);
    const opened = await $.process.open(state.cwd ? { argv, cwd: state.cwd } : { argv });
    if (state.disposed) {
      if (opened?.token != null) await $.process.close({ token: opened.token });
      return;
    }
    state.processToken = opened.token;
    while (!state.disposed && state.processToken === opened.token) {
      const piece = await $.process.read({ token: opened.token });
      if (!piece || state.disposed) break;
      if ("exit" in piece && piece.exit) {
        const code = piece.exit.code;
        setOffline($, state, lastStderr || (code === 0 ? "watch 流已结束" : `nervctl watch 退出 (code=${code})`));
        break;
      }
      if (piece.stream === "stderr" && typeof piece.text === "string" && piece.text.trim()) {
        lastStderr = piece.text.trim();
      } else if (piece.stream === "stdout" && typeof piece.text === "string") {
        const { rest, snapshots, events } = consumeNdjsonChunk(buf, piece.text);
        buf = rest;
        const last = events[events.length - 1];
        if (last?.kind === "snapshot") setOnline($, state, last.snapshot);
        else if (last) {
          if (snapshots.length > 0) state.snapshot = snapshots[snapshots.length - 1];
          setOffline($, state, last.error);
        }
      }
    }
  } catch (err) {
    if (!state.disposed) {
      const msg = err instanceof Error ? err.message : String(err);
      if (err instanceof TypeError || UNSUPPORTED_API_RE.test(msg)) {
        state.streamUnsupported = true;
        state.streamRunning = false;
        return ensurePollLoop($, state);
      }
      setOffline($, state, msg);
    }
  } finally {
    state.processToken = null;
    state.streamRunning = false;
    if (!state.disposed && !state.pollingActive && !state.streamUnsupported && !state.retryTimer) {
      state.retryTimer = $.clock.after(RETRY_INTERVAL_MS, () => {
        state.retryTimer = null;
        if (!state.disposed) void startWatchStream($, state);
      });
    }
  }
}

function startDataSource($, state) {
  if (state.disposed) return;
  if (state.streamUnsupported) ensurePollLoop($, state);
  else if (!state.streamRunning) void startWatchStream($, state);
}

/** 在 herdr / tmux 中唤起统一 Charm TUI（优先 `--overlay`，旧版 nervctl 回落 `--popup`）。 */
async function launchBoardTui($, state) {
  const host = detectTermMultiplexer(state.env);
  if (!host) return { launched: false, text: formatStatusSummary(state, true) };
  const init = state.cwd ? { cwd: state.cwd } : undefined;
  const primary = state.launchMode || "overlay";
  let res = await $.process.run(buildNervctlLaunchArgv(state, primary), init);
  let stderr = str(res.stderr);
  if (res.exitCode !== 0 && primary === "overlay" && !state.launchMode && UNKNOWN_OVERLAY_RE.test(stderr)) {
    res = await $.process.run(buildNervctlLaunchArgv(state, "popup"), init);
    stderr = str(res.stderr);
  }
  if (res.exitCode !== 0) throw new Error(stderr || `nervctl 退出码 ${res.exitCode}`);
  return { launched: true, host, text: `已在 ${host} 中打开 NERV Board。` };
}

async function disposeRuntime($, state) {
  state.disposed = true;
  state.pollTimer?.cancel?.();
  state.retryTimer?.cancel?.();
  state.pollTimer = state.retryTimer = null;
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

/**
 * Claude Code ≥2.1.287 原生 Mod 入口。
 * @param {any} on
 * @param {{ nervctlBin?: string; pollIntervalMs?: number; cwd?: string; swarmId?: string; endpoint?: string; env?: Record<string, string | undefined>; launchMode?: "overlay" | "popup" }} [options]
 */
export function register(on, options = {}) {
  const state = {
    nervctlBin: options.nervctlBin || DEFAULT_NERVCTL_BIN,
    pollIntervalMs: Math.max(250, Number(options.pollIntervalMs) || DEFAULT_POLL_INTERVAL_MS),
    cwd: options.cwd,
    swarmId: options.swarmId,
    endpoint: options.endpoint,
    env: options.env ?? globalThis.process?.env,
    launchMode: options.launchMode,
    online: false,
    snapshot: /** @type {ReturnType<typeof normalizeBoardSnapshot> | null} */ (null),
    lastError: /** @type {string | null} */ (null),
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
    if (e?.cwd && !state.cwd) state.cwd = e.cwd;
    if (!state.commandRegistered) {
      await $.command.register({
        name: NERV_BOARD_COMMAND,
        description: "唤起 NERV 统一交互看板（herdr/tmux 浮窗）或查看集群状态",
        argumentHint: "[refresh|status]",
      });
      state.commandRegistered = true;
    }
    startDataSource($, state);
    return typeof next === "function" ? next(e) : undefined;
  });

  on("command.run", { command: NERV_BOARD_COMMAND }, async ($, e) => {
    const arg = str(e?.args).toLowerCase();
    startDataSource($, state);
    if (arg === "refresh" || arg === "r") {
      await pollOnce($, state);
      return { text: formatStatusSummary(state, false) };
    }
    if (arg === "status") return { text: formatStatusSummary(state, false) };
    return { text: (await launchBoardTui($, state)).text };
  }).catch(($, a, b) => {
    const err = a instanceof Error ? a : b instanceof Error ? b : (b ?? a);
    return { text: `打开 NERV Board 失败：${err instanceof Error ? err.message : String(err ?? "unknown")}` };
  });

  on("ui.render", { component: "AbovePrompt" }, async ($, e, next) => {
    if (e?.props?.hasSurvey) return typeof next === "function" ? next(e) : undefined;
    const { Box, Text, Button } = $.ui.resolve(e);
    if (!state.online && !state.snapshot) {
      return Box({
        gap: 1,
        children: [
          Text({ dimColor: true, children: `○ NERV 离线${state.lastError ? ` (${clip(state.lastError, 28)})` : ""}` }),
          Button({ key: "nerv-reconnect", label: "重连", onPress: () => void pollOnce($, state) }),
        ],
      });
    }
    const { swarms, agents, blocked, pendingCards } = state.snapshot.counts;
    const items = [
      Text({
        bold: true,
        color: state.online ? "green" : "yellow",
        children: state.online ? "● NERV" : `○ NERV(离线${state.lastError ? `:${clip(state.lastError, 24)}` : ""})`,
      }),
      Text({ children: `sw:${swarms} ag:${agents}` }),
    ];
    if (blocked > 0) items.push(Text({ bold: true, color: "red", children: `blk:${blocked}` }));
    if (pendingCards > 0) {
      items.push(Text({ bold: true, color: "red", children: `▲ ${pendingCards} 待签 · /nerv-board 或 Alt+N` }));
    }
    if (detectTermMultiplexer(state.env)) {
      items.push(
        Button({
          key: "nerv-open-board",
          label: "看板",
          onPress: () =>
            void launchBoardTui($, state).catch((err) =>
              setOffline($, state, err instanceof Error ? err.message : String(err)),
            ),
        }),
      );
    }
    return Box({ gap: 1, children: items });
  });

  on("session.end", async ($, e, next) => {
    await disposeRuntime($, state);
    return typeof next === "function" ? next(e) : undefined;
  });
}

export default register;
