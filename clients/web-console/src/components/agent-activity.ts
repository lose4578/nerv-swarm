// AGY Swarm 风格 Agent 活动时间线与原始 L2 流渲染组件（零 innerHTML / 零内联 style）。

import type { Agent } from "@nerv/sdk-ts";
import {
  AgentActivityKind,
  SurfaceChunkKind,
  type AgentActivityItem,
  type SurfaceDetailChunk,
} from "@nerv/sdk-ts/v1alpha1";
import { formatId, type SemanticTone } from "@nerv/ui-core";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import {
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
  type RefPreviewCallbacks,
} from "./primitives";

export type RawL2Filter = "all" | "token" | "reasoning" | "tool" | "pty" | "events";

export interface ActivityTurnGroup {
  readonly turnId: string;
  readonly items: readonly AgentActivityItem[];
}

export interface LivePreviewSummary {
  readonly kindLabel: string;
  readonly text: string;
}

export interface AgentActivityController {
  readonly start: () => void;
  readonly refreshActivity: () => Promise<void>;
  readonly renderTimeline: (host: HTMLElement) => void;
  readonly renderRawL2: (host: HTMLElement) => void;
  readonly destroy: () => void;
}

const textDecoder = new TextDecoder();
let surfaceSubSeq = 0;

/** 将 SurfaceDetailChunk 归一化为标准 SurfaceChunkKind 枚举（兼容仅填 chunk_kind 文本的旧帧）。 */
export function normalizeSurfaceChunkKind(
  chunk: Pick<SurfaceDetailChunk, "kind" | "chunkKind">,
): SurfaceChunkKind {
  if (chunk.kind !== SurfaceChunkKind.UNSPECIFIED) {
    return chunk.kind;
  }
  switch ((chunk.chunkKind || "").trim().toLowerCase()) {
    case "token_delta":
      return SurfaceChunkKind.TOKEN_DELTA;
    case "reasoning_delta":
      return SurfaceChunkKind.REASONING_DELTA;
    case "tool_diff":
      return SurfaceChunkKind.TOOL_DIFF;
    case "pty_viewport":
      return SurfaceChunkKind.PTY_VIEWPORT;
    case "transient_gap":
      return SurfaceChunkKind.TRANSIENT_GAP;
    case "tool_call":
      return SurfaceChunkKind.TOOL_CALL;
    case "tool_result":
      return SurfaceChunkKind.TOOL_RESULT;
    case "turn_event":
      return SurfaceChunkKind.TURN_EVENT;
    case "error":
      return SurfaceChunkKind.ERROR;
    default:
      return SurfaceChunkKind.UNSPECIFIED;
  }
}

function pickString(obj: Record<string, unknown>, keys: readonly string[]): string {
  for (const k of keys) {
    const v = obj[k];
    if (typeof v === "string" && v.length > 0) return v;
  }
  return "";
}

/**
 * 解码 SurfaceDetailChunk 载荷为可读纯文本：
 * - 修复 pty_viewport 原始 JSON 直接灌入终端视口的缺陷（提取 delta / output / text / stdout / stderr）；
 * - 兼容 reasoning_delta / token_delta / tool_call / tool_result / error / turn_event 的 JSON 或纯文本载荷。
 */
export function decodeSurfaceChunkText(
  chunk: Pick<SurfaceDetailChunk, "kind" | "chunkKind" | "payload">,
): string {
  if (!chunk.payload || chunk.payload.length === 0) return "";
  const raw = textDecoder.decode(chunk.payload);
  const trimmed = raw.trim();
  if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) {
    return raw;
  }

  let parsed: Record<string, unknown>;
  try {
    const obj = JSON.parse(trimmed);
    if (!obj || typeof obj !== "object" || Array.isArray(obj)) return raw;
    parsed = obj as Record<string, unknown>;
  } catch {
    return raw;
  }

  const kind = normalizeSurfaceChunkKind(chunk);
  const nestedItem =
    parsed.item && typeof parsed.item === "object" && !Array.isArray(parsed.item)
      ? (parsed.item as Record<string, unknown>)
      : undefined;

  if (kind === SurfaceChunkKind.PTY_VIEWPORT) {
    const direct = pickString(parsed, ["delta", "output", "text", "data", "content", "stdout", "stderr"]);
    if (direct) return direct;
    if (nestedItem) {
      const nestedOut = pickString(nestedItem, ["aggregatedOutput", "output", "delta", "text"]);
      if (nestedOut) return nestedOut;
    }
    const cmd = pickString(parsed, ["command", "cmd"]);
    if (cmd) return `$ ${cmd}\n`;
    return raw;
  }

  if (kind === SurfaceChunkKind.TOKEN_DELTA || kind === SurfaceChunkKind.REASONING_DELTA) {
    const text = pickString(parsed, ["delta", "text", "thinking", "summary", "content"]);
    if (text) return text;
    if (nestedItem) {
      const nestedText = pickString(nestedItem, ["text", "summary", "delta"]);
      if (nestedText) return nestedText;
    }
    return raw;
  }

  if (kind === SurfaceChunkKind.TOOL_DIFF) {
    return pickString(parsed, ["diff", "delta", "patch", "text", "content"]) || raw;
  }

  if (kind === SurfaceChunkKind.TOOL_CALL) {
    const name =
      pickString(parsed, ["tool", "name", "tool_name", "command", "cmd"]) ||
      (nestedItem ? pickString(nestedItem, ["tool", "name", "command"]) : "");
    const argsVal = parsed.arguments ?? parsed.args ?? parsed.input ?? nestedItem?.arguments;
    const argsStr =
      typeof argsVal === "string"
        ? argsVal
        : argsVal !== undefined
          ? JSON.stringify(argsVal)
          : "";
    if (name && argsStr) return `${name} ${argsStr}`;
    if (name) return name;
    return raw;
  }

  if (kind === SurfaceChunkKind.TOOL_RESULT) {
    const name = pickString(parsed, ["tool", "name", "command"]);
    const status = pickString(parsed, ["status"]);
    const out = pickString(parsed, ["output", "result", "error", "summary", "text", "aggregatedOutput"]);
    const head = [status ? `[${status}]` : "", name].filter(Boolean).join(" ");
    if (head && out) return `${head}: ${out}`;
    return out || head || raw;
  }

  if (kind === SurfaceChunkKind.ERROR) {
    return pickString(parsed, ["message", "error", "detail", "reason"]) || raw;
  }

  if (kind === SurfaceChunkKind.TURN_EVENT) {
    return pickString(parsed, ["summary", "event", "type", "status", "message"]) || raw;
  }

  return raw;
}

/** 构造对话页无框 LivePreview 单行动态摘要。 */
export function summarizeSurfaceChunkForPreview(
  chunk: Pick<SurfaceDetailChunk, "kind" | "chunkKind" | "payload">,
): LivePreviewSummary | null {
  const kind = normalizeSurfaceChunkKind(chunk);
  const text = decodeSurfaceChunkText(chunk).replace(/\s+/g, " ").trim();
  if (!text) return null;
  const snippet = text.length > 180 ? `…${text.slice(-180)}` : text;
  switch (kind) {
    case SurfaceChunkKind.REASONING_DELTA:
      return { kindLabel: "💭 思考中", text: snippet };
    case SurfaceChunkKind.TOOL_CALL:
      return { kindLabel: "🔧 调用工具", text: snippet };
    case SurfaceChunkKind.TOOL_RESULT:
      return { kindLabel: "🔧 工具返回", text: snippet };
    case SurfaceChunkKind.TOOL_DIFF:
      return { kindLabel: "🔧 变更 Diff", text: snippet };
    case SurfaceChunkKind.PTY_VIEWPORT:
      return { kindLabel: "🔧 终端输出", text: snippet };
    case SurfaceChunkKind.TOKEN_DELTA:
      return { kindLabel: "💬 实时输出", text: snippet };
    case SurfaceChunkKind.ERROR:
      return { kindLabel: "⚠ 执行异常", text: snippet };
    case SurfaceChunkKind.TURN_EVENT:
      return { kindLabel: "⏱ 回合状态", text: snippet };
    default:
      return null;
  }
}

/** 映射后端 ListAgentActivityResponse.source 为中文来源徽章。 */
export function formatActivitySourceLabel(source: string): string {
  switch ((source || "").trim()) {
    case "node_store":
      return "节点活动库";
    case "holder_ring":
      return "Holder 历史回捞";
    case "hub_fallback":
      return "Hub 消息回落";
    case "":
      return "实时流";
    default:
      return source;
  }
}

/** 将历史活动条目按回合（turnId）顺时分组（相同相邻 turnId 归为一组，保持时间序）。 */
export function groupActivityItemsByTurn(items: readonly AgentActivityItem[]): ActivityTurnGroup[] {
  const sorted = items.slice().sort((a, b) => {
    if (a.activitySeq !== b.activitySeq) return a.activitySeq < b.activitySeq ? -1 : 1;
    return a.createdAtUnixNs < b.createdAtUnixNs ? -1 : a.createdAtUnixNs > b.createdAtUnixNs ? 1 : 0;
  });
  const groups: Array<{ turnId: string; items: AgentActivityItem[] }> = [];
  for (const item of sorted) {
    const tid = (item.turnId || "").trim();
    const last = groups[groups.length - 1];
    if (last && last.turnId === tid) {
      last.items.push(item);
    } else {
      groups.push({ turnId: tid, items: [item] });
    }
  }
  return groups;
}

function formatUnixNsTime(ns: bigint): string {
  if (!ns || ns <= 0n) return "—";
  const d = new Date(Number(ns / 1_000_000n));
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  const ss = String(d.getSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}

interface ActivityVisualMeta {
  readonly icon: string;
  readonly label: string;
  readonly tone: SemanticTone;
  readonly cardClass: string;
}

function describeActivityKind(kind: AgentActivityKind, status: string): ActivityVisualMeta {
  const st = (status || "").trim().toLowerCase();
  const isErr = st === "error" || st === "failed" || st === "aborted";
  switch (kind) {
    case AgentActivityKind.TASK_RECEIVED:
      return { icon: "📥", label: "收到任务", tone: "info", cardClass: "activity-card activity-task" };
    case AgentActivityKind.REASONING:
      return { icon: "💭", label: "思考过程", tone: "neutral", cardClass: "activity-card activity-reasoning" };
    case AgentActivityKind.TOOL_CALL:
      return {
        icon: "🔧",
        label: "工具调用",
        tone: isErr ? "danger" : "neutral",
        cardClass: "activity-card activity-tool",
      };
    case AgentActivityKind.TOOL_RESULT:
      return {
        icon: "🔧",
        label: "工具结果",
        tone: isErr ? "danger" : "ok",
        cardClass: "activity-card activity-tool",
      };
    case AgentActivityKind.COMMAND:
      return {
        icon: "🔧",
        label: "命令执行",
        tone: isErr ? "danger" : "neutral",
        cardClass: "activity-card activity-tool",
      };
    case AgentActivityKind.FILE_CHANGE:
      return { icon: "🔧", label: "文件变更", tone: "info", cardClass: "activity-card activity-tool" };
    case AgentActivityKind.OUTPUT:
      return { icon: "💬", label: "输出回复", tone: "ok", cardClass: "activity-card activity-output" };
    case AgentActivityKind.BOARD_POST:
      return { icon: "💬", label: "上板消息", tone: "ok", cardClass: "activity-card activity-output" };
    case AgentActivityKind.ERROR:
      return { icon: "⚠", label: "执行错误", tone: "danger", cardClass: "activity-card activity-error" };
    case AgentActivityKind.TURN_START:
      return { icon: "⏱", label: "回合开始", tone: "idle", cardClass: "activity-card activity-lifecycle" };
    case AgentActivityKind.TURN_END:
      return { icon: "⏱", label: "回合结束", tone: "idle", cardClass: "activity-card activity-lifecycle" };
    case AgentActivityKind.STATE_CHANGE:
      return { icon: "⏱", label: "状态变更", tone: "idle", cardClass: "activity-card activity-lifecycle" };
    default:
      return { icon: "⏱", label: "活动记录", tone: "idle", cardClass: "activity-card" };
  }
}

function statusBadgeTone(status: string): SemanticTone {
  const s = status.trim().toLowerCase();
  if (s === "ok" || s === "done" || s === "completed") return "ok";
  if (s === "running" || s === "in_progress") return "signal";
  if (s === "error" || s === "failed" || s === "aborted") return "danger";
  return "idle";
}

function renderSourceRef(sourceRef: string, refCb: RefPreviewCallbacks): HTMLElement {
  const trimmed = sourceRef.trim();
  if (trimmed.includes("://")) {
    return renderRefChip(trimmed, refCb);
  }
  return el("span", { class: "id-chip" }, trimmed);
}

/** 创建单 Agent 的活动历史 + L2 实时流共享控制器（一个抽屉只维护一条 L2 订阅，关闭即中止）。 */
export function createAgentActivityController(
  ctx: AppContext,
  agent: Agent,
  opts: {
    readonly owned: boolean;
    readonly refCb: RefPreviewCallbacks;
    readonly onChange: () => void;
  },
): AgentActivityController {
  const effectiveRefCb: RefPreviewCallbacks = {
    ...opts.refCb,
    onNavigate: opts.refCb.onNavigate ?? ((path: string) => ctx.navigate(path)),
  };
  let disposed = false;
  let l2Abort: AbortController | null = null;
  let interestRev = 0n;
  let l2Paused = false;
  let l2Status: "IDLE" | "SUBSCRIBING" | "READY" | "LIVE" | "GAP" | "OFFLINE" = "IDLE";
  let rawFilter: RawL2Filter = "all";

  // 持久化活动历史状态
  let historyItems: AgentActivityItem[] = [];
  let historySource = "";
  let historyLoading = false;
  let historyError = "";

  // L2 原始流状态（按类型分轨，PTY 采用追加模式）
  let tokenBuf = "";
  let reasoningBuf = "";
  let toolLogs: Array<{ kindLabel: string; text: string }> = [];
  let ptyBuf = "";
  let eventLogs: Array<{ kindLabel: string; text: string; isError: boolean }> = [];

  // 实时进行中时间线卡片状态
  let liveTurnId = "";
  let liveReasoning = "";
  let liveOutput = "";
  let liveTools: Array<{ kindLabel: string; text: string }> = [];
  let livePty = "";
  let liveErrors: string[] = [];
  let liveEvents: string[] = [];
  let liveChunkCount = 0;
  const seenChunkSeqs = new Set<string>();

  const notify = () => {
    if (!disposed) opts.onChange();
  };

  const refreshActivity = async (): Promise<void> => {
    if (!opts.owned || disposed) return;
    if (typeof ctx.v1alpha1?.agentActivity?.listAgentActivity !== "function") {
      historyLoading = false;
      notify();
      return;
    }
    historyLoading = true;
    historyError = "";
    notify();
    try {
      const res = await ctx.v1alpha1.agentActivity.listAgentActivity({
        agentId: agent.agentId,
        afterSeq: 0n,
        limit: 200,
        turnId: "",
      });
      if (disposed) return;
      historyItems = res.items ?? [];
      historySource = res.source || "";
    } catch (err) {
      if (disposed) return;
      historyError = err instanceof Error ? err.message : String(err);
    } finally {
      if (!disposed) {
        historyLoading = false;
        notify();
      }
    }
  };

  const ingestChunk = (c: SurfaceDetailChunk) => {
    if (c.chunkSeq > 0n) {
      const seqKey = c.chunkSeq.toString();
      if (seenChunkSeqs.has(seqKey)) return;
      seenChunkSeqs.add(seqKey);
    }

    const kind = normalizeSurfaceChunkKind(c);
    l2Status = c.transientGap || kind === SurfaceChunkKind.TRANSIENT_GAP ? "GAP" : "LIVE";
    const text = decodeSurfaceChunkText(c);
    if (c.turnId) liveTurnId = c.turnId;

    if (kind === SurfaceChunkKind.TOKEN_DELTA && text) {
      tokenBuf = (tokenBuf + text).slice(-24_000);
      liveOutput = (liveOutput + text).slice(-6_000);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.REASONING_DELTA && text) {
      reasoningBuf = (reasoningBuf + text).slice(-24_000);
      liveReasoning = (liveReasoning + text).slice(-6_000);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.TOOL_CALL && text) {
      toolLogs = [...toolLogs, { kindLabel: "TOOL_CALL", text }].slice(-80);
      liveTools = [...liveTools, { kindLabel: "调用工具", text }].slice(-30);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.TOOL_RESULT && text) {
      toolLogs = [...toolLogs, { kindLabel: "TOOL_RESULT", text }].slice(-80);
      liveTools = [...liveTools, { kindLabel: "工具结果", text }].slice(-30);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.TOOL_DIFF && text) {
      toolLogs = [...toolLogs, { kindLabel: "TOOL_DIFF", text }].slice(-80);
      liveTools = [...liveTools, { kindLabel: "文件变更", text }].slice(-30);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.PTY_VIEWPORT && text) {
      // 追加模式而非覆写，保留完整终端输出滚动记录
      ptyBuf = (ptyBuf + text).slice(-24_000);
      livePty = (livePty + text).slice(-6_000);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.ERROR) {
      const msg = text || "驱动报告未知异常";
      eventLogs = [...eventLogs, { kindLabel: "ERROR", text: msg, isError: true }].slice(-50);
      liveErrors = [...liveErrors, msg].slice(-12);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.TURN_EVENT) {
      const msg = text || "turn_event";
      eventLogs = [...eventLogs, { kindLabel: "TURN_EVENT", text: msg, isError: false }].slice(-50);
      liveEvents = [...liveEvents, msg].slice(-12);
      liveChunkCount += 1;
    } else if (kind === SurfaceChunkKind.TRANSIENT_GAP || c.transientGap) {
      const msg = text || "L2 流出现短暂缺口 (transient_gap)";
      eventLogs = [...eventLogs, { kindLabel: "GAP", text: msg, isError: false }].slice(-50);
    }
  };

  const startL2Stream = () => {
    if (!opts.owned || disposed) return;
    if (typeof ctx.v1alpha1?.surfaceDetail?.watchSurfaceDetail !== "function") return;
    const ac = new AbortController();
    l2Abort = ac;
    interestRev += 1n;
    l2Status = "SUBSCRIBING";
    notify();

    const subId = `l2-${ctx.clientId}-${agent.agentId}-${++surfaceSubSeq}`;
    void (async () => {
      try {
        for await (const frame of ctx.v1alpha1.surfaceDetail.watchSurfaceDetail(
          {
            subscriptionId: subId,
            interestRev,
            scopeRefs: [],
            agentIds: [agent.agentId],
            replayRecent: true,
            afterSeq: 0n,
          },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted) break;
          if (frame.frame.case === "initialBarriers") {
            l2Status = "READY";
            if (!l2Paused) notify();
          } else if (frame.frame.case === "chunk") {
            ingestChunk(frame.frame.value);
            if (!l2Paused) notify();
          } else if (frame.frame.case === "missed") {
            l2Status = "GAP";
            if (!l2Paused) notify();
            break;
          }
        }
      } catch {
        if (!disposed && !ac.signal.aborted) {
          l2Status = "OFFLINE";
          notify();
        }
      }
    })();
  };

  const renderIsolatedBox = (host: HTMLElement) => {
    host.appendChild(
      el(
        "div",
        { class: "isolated-box" },
        el("div", { class: "mono" }, `ISOLATED · 跨 Owner (${agent.ownerId || "redacted"}) 的活动历史与 L2 详细流不可见`),
        el("div", { class: "mt-6 text-12" }, "遵循 Doc 03 共看分控红线，不发起 AgentActivity 或 SurfaceDetail 请求。"),
      ),
    );
  };

  const renderActivityCard = (item: AgentActivityItem): HTMLElement => {
    const meta = describeActivityKind(item.kind, item.status);
    const hasDetail = Boolean(item.detail && item.detail.trim().length > 0);
    const summaryText = item.summary?.trim() || "";
    const isErrorCard = item.kind === AgentActivityKind.ERROR;
    const isOutputCard =
      item.kind === AgentActivityKind.OUTPUT || item.kind === AgentActivityKind.BOARD_POST;

    const head = el(
      "div",
      { class: "activity-card-head" },
      el(
        "div",
        { class: "inline-bar" },
        el("span", { class: "activity-icon", "aria-hidden": "true" }, meta.icon),
        el("span", { class: "caps" }, meta.label),
        item.title ? el("strong", { class: "mono text-12" }, item.title) : null,
        item.status
          ? renderStatusCode({
              code: item.status.toUpperCase(),
              label: item.status,
              tone: statusBadgeTone(item.status),
              needsHuman: false,
              live: item.status.toLowerCase() === "running",
            })
          : null,
      ),
      el(
        "div",
        { class: "inline-bar" },
        item.activitySeq > 0n ? el("span", { class: "mono muted text-11" }, `#${item.activitySeq.toString()}`) : null,
        el("span", { class: "mono muted text-11" }, formatUnixNsTime(item.createdAtUnixNs)),
      ),
    );

    const card = el(
      "article",
      {
        class: meta.cardClass,
        "data-activity-seq": item.activitySeq.toString(),
        "data-activity-kind": AgentActivityKind[item.kind] ?? String(item.kind),
      },
      head,
    );

    if (summaryText) {
      card.appendChild(
        isOutputCard
          ? el("div", { class: "activity-summary mt-4" }, renderMarkdown(summaryText, effectiveRefCb))
          : el("div", { class: "activity-summary mt-4" }, summaryText),
      );
    }

    if (hasDetail) {
      card.appendChild(
        el(
          "details",
          { class: "activity-detail mt-6", open: isErrorCard ? true : undefined },
          el("summary", { class: "mono text-11 fg2" }, isErrorCard ? "错误详情" : "展开详情 / 参数与输出"),
          el("pre", { class: "md-pre mt-4" }, item.detail),
        ),
      );
    }

    if (item.sourceRef && item.sourceRef.trim()) {
      card.appendChild(
        el(
          "div",
          { class: "inline-bar mt-6" },
          el("span", { class: "muted text-11" }, "关联引用"),
          renderSourceRef(item.sourceRef, effectiveRefCb),
        ),
      );
    }

    return card;
  };

  const renderLiveCard = (): HTMLElement | null => {
    if (liveChunkCount === 0) return null;
    const card = el(
      "section",
      { class: "activity-live-card", "data-activity-live": "true" },
      el(
        "div",
        { class: "activity-card-head" },
        el(
          "div",
          { class: "inline-bar" },
          renderStatusCode({
            code: "LIVE · 实时进行中",
            label: "WatchSurfaceDetail 实时增量",
            tone: "signal",
            needsHuman: false,
            live: true,
          }),
          liveTurnId ? el("span", { class: "mono muted text-11" }, `turn ${formatId(liveTurnId, 8, 4)}`) : null,
        ),
        el("span", { class: "mono muted text-11" }, `${liveChunkCount} 块`),
      ),
    );

    if (liveReasoning) {
      card.appendChild(
        el(
          "details",
          { class: "activity-detail mt-6", open: true },
          el("summary", { class: "mono text-11 fg2" }, "💭 实时思考过程"),
          el("pre", { class: "md-pre mt-4" }, liveReasoning),
        ),
      );
    }

    if (liveTools.length > 0) {
      card.appendChild(
        el(
          "div",
          { class: "form-stack mt-6" },
          ...liveTools.slice(-8).map((t) =>
            el(
              "div",
              { class: "activity-live-tool" },
              el("span", { class: "caps" }, `🔧 ${t.kindLabel}`),
              el("pre", { class: "md-pre mt-4" }, t.text),
            ),
          ),
        ),
      );
    }

    if (livePty) {
      card.appendChild(
        el(
          "details",
          { class: "activity-detail mt-6", open: true },
          el("summary", { class: "mono text-11 fg2" }, "🔧 终端输出（追加流）"),
          el("pre", { class: "md-pre mt-4" }, livePty),
        ),
      );
    }

    if (liveOutput) {
      card.appendChild(
        el(
          "div",
          { class: "activity-live-output mt-6" },
          el("div", { class: "caps mb-6" }, "💬 实时输出"),
          el("div", { class: "text-13" }, liveOutput, el("span", { class: "cursor-thin" })),
        ),
      );
    }

    if (liveErrors.length > 0) {
      card.appendChild(
        el(
          "div",
          { class: "modal-error mt-6" },
          el("div", { class: "caps" }, "⚠ 实时异常"),
          ...liveErrors.map((e) => el("div", { class: "mono text-12 mt-4" }, e)),
        ),
      );
    }

    if (liveEvents.length > 0) {
      card.appendChild(
        el(
          "div",
          { class: "mono muted text-11 mt-6" },
          `⏱ ${liveEvents[liveEvents.length - 1]}`,
        ),
      );
    }

    return card;
  };

  const renderTimeline = (host: HTMLElement) => {
    clearChildren(host);
    if (!opts.owned) {
      renderIsolatedBox(host);
      return;
    }

    const refreshBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        disabled: historyLoading,
        "data-agent-activity-action": "refresh",
      },
      historyLoading ? "刷新中…" : "刷新活动",
    ) as HTMLButtonElement;
    refreshBtn.disabled = historyLoading;
    refreshBtn.addEventListener("click", () => void refreshActivity());

    const sourceLabel = formatActivitySourceLabel(historySource);
    const bar = el(
      "div",
      { class: "activity-toolbar" },
      el(
        "div",
        { class: "inline-bar" },
        el("span", { class: "activity-source-badge", "data-activity-source": historySource || "live" }, sourceLabel),
        el("span", { class: "mono muted text-11" }, `${historyItems.length} 条历史 · L2 ${l2Status}`),
      ),
      refreshBtn,
    );
    host.appendChild(bar);

    if (historyError) {
      host.appendChild(
        el("div", { class: "modal-error" }, `拉取活动历史失败：${historyError}`),
      );
    }

    const groups = groupActivityItemsByTurn(historyItems);
    const liveCard = renderLiveCard();

    if (historyLoading && groups.length === 0 && !liveCard) {
      host.appendChild(el("div", { class: "muted mono text-12" }, "正在加载 Agent 活动时间线…"));
      return;
    }

    if (groups.length === 0 && !liveCard) {
      host.appendChild(
        el(
          "div",
          { class: "empty-state", "data-activity-empty": "true" },
          el("div", undefined, "暂无历史活动记录，待该 Agent 接收任务或产生工具/回复输出后将在此完整呈现。"),
        ),
      );
      return;
    }

    const timelineWrap = el("div", { class: "activity-timeline", "data-activity-timeline": "true" });
    for (const grp of groups) {
      const turnTitle = grp.turnId
        ? `回合 ${formatId(grp.turnId, 10, 6)} · ${grp.items.length} 条`
        : `活动流 · ${grp.items.length} 条`;
      timelineWrap.appendChild(
        el(
          "section",
          { class: "activity-turn-group", "data-activity-turn": grp.turnId || "general" },
          el("div", { class: "activity-turn-head caps" }, turnTitle),
          el("div", { class: "form-stack" }, ...grp.items.map(renderActivityCard)),
        ),
      );
    }
    if (liveCard) timelineWrap.appendChild(liveCard);
    host.appendChild(timelineWrap);
  };

  const renderRawL2 = (host: HTMLElement) => {
    clearChildren(host);
    if (!opts.owned) {
      renderIsolatedBox(host);
      return;
    }

    const filterTabs = el(
      "div",
      { class: "tabs" },
      ...(
        [
          ["all", "全部"],
          ["token", "Token"],
          ["reasoning", "思考"],
          ["tool", "Tool"],
          ["pty", "PTY"],
          ["events", "事件/异常"],
        ] as Array<[RawL2Filter, string]>
      ).map(([key, label]) => {
        const b = el(
          "button",
          {
            type: "button",
            class: rawFilter === key ? "tab-btn active" : "tab-btn",
            "data-l2-filter": key,
          },
          label,
        );
        b.addEventListener("click", () => {
          rawFilter = key;
          renderRawL2(host);
        });
        return b;
      }),
    );

    const pauseBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-l2-action": "toggle-pause" },
      l2Paused ? "继续" : "暂停",
    );
    pauseBtn.addEventListener("click", () => {
      l2Paused = !l2Paused;
      renderRawL2(host);
    });

    const panel = el("div", { class: "panel", "data-l2-panel": "true" });
    panel.appendChild(
      el(
        "div",
        { class: "panel-head" },
        el(
          "div",
          { class: "inline-bar" },
          filterTabs,
          el("span", { class: "mono muted text-11" }, `${l2Status} · rev ${interestRev.toString()}`),
        ),
        pauseBtn,
      ),
    );

    const body = el("div", { class: "l2-viewport form-stack", "data-l2-viewport": "true" });

    const appendSection = (
      sectionKey: string,
      heading: string,
      content: string,
      emptyText: string,
      toneClass = "",
    ) => {
      if (rawFilter === "all" && !content) return;
      body.appendChild(
        el(
          "div",
          { class: toneClass ? `l2-section ${toneClass}` : "l2-section", "data-l2-section": sectionKey },
          el("div", { class: "caps mb-6" }, heading),
          el("pre", { class: "l2-pre" }, content || emptyText),
        ),
      );
    };

    const showToken = rawFilter === "all" || rawFilter === "token";
    const showReasoning = rawFilter === "all" || rawFilter === "reasoning";
    const showTool = rawFilter === "all" || rawFilter === "tool";
    const showPty = rawFilter === "all" || rawFilter === "pty";
    const showEvents = rawFilter === "all" || rawFilter === "events";

    if (showReasoning) {
      appendSection("reasoning", "REASONING_DELTA · 思考增量", reasoningBuf, "暂无思考增量流。", "l2-reasoning");
    }
    if (showToken) {
      appendSection(
        "token",
        "TOKEN_DELTA · 文本增量",
        tokenBuf,
        l2Status === "READY" ? "已连接 L2 详细流（replay_recent=true），等待驱动输出增量…" : "暂无 L2 Token 增量流。",
      );
    }
    if (showTool) {
      const text = toolLogs.map((t) => `[${t.kindLabel}]\n${t.text}`).join("\n---\n");
      appendSection("tool", "TOOL_CALL / TOOL_RESULT / TOOL_DIFF", text, "暂无工具调用或文件 Diff 增量。");
    }
    if (showPty) {
      appendSection("pty", "PTY_VIEWPORT · 终端输出（追加）", ptyBuf, "暂无终端输出帧。");
    }
    if (showEvents) {
      const text = eventLogs.map((e) => `[${e.kindLabel}] ${e.text}`).join("\n");
      const hasErr = eventLogs.some((e) => e.isError);
      appendSection(
        "events",
        "TURN_EVENT / ERROR",
        text,
        "暂无回合事件或异常。",
        hasErr ? "l2-error" : "",
      );
    }

    if (body.children.length === 0) {
      body.appendChild(
        el(
          "div",
          { class: "muted text-12" },
          l2Status === "READY"
            ? "已连接 L2 详细流（已开启历史缓冲回放），等待驱动产出实时分块…"
            : "暂无 L2 实时分块。",
        ),
      );
    }

    panel.appendChild(body);
    host.appendChild(panel);
  };

  return {
    start: () => {
      if (!opts.owned) return;
      void refreshActivity();
      startL2Stream();
    },
    refreshActivity,
    renderTimeline,
    renderRawL2,
    destroy: () => {
      disposed = true;
      // 关闭抽屉仅中止 WatchSurfaceDetail 流，服务端自动清理订阅，严禁追发 UpdateSurfaceInterest 造成 404
      l2Abort?.abort();
      l2Abort = null;
    },
  };
}
