// NERV 仪表盘格式化纯函数（尾部保留 ID 截断、RFC3339 时间格式化、未观测值诚实显示 "—"）。

import type { UsageSummary, WorktreeDiff } from "@nerv/api-client";

export type TimestampInput = string | number | Date | null | undefined;

/** 中段省略 ID，保留头尾字符（防止 CSS ellipsis 吃掉尾段）。 */
export function formatId(id: string, head = 6, tail = 4): string {
  if (!id) return "—";
  if (id.length <= head + tail + 1) return id;
  return `${id.slice(0, head)}…${id.slice(-tail)}`;
}

/** 将 SHA-256 十六进制按每 4 字节（8 字符）分组，增强人工核对可读性。 */
export function formatDigestGroups(hex: string): string {
  if (!hex) return "—";
  const parts: string[] = [];
  for (let i = 0; i < hex.length; i += 8) {
    parts.push(hex.slice(i, i + 8));
  }
  return parts.join(" ");
}

/** 解析 RFC3339 ISO 字符串、毫秒时间戳或 Date 为毫秒值；无效或零值返回 undefined。 */
export function timestampToMs(ts?: TimestampInput): number | undefined {
  if (ts === null || ts === undefined) return undefined;
  if (typeof ts === "number") {
    return Number.isFinite(ts) && ts > 0 ? ts : undefined;
  }
  if (ts instanceof Date) {
    const ms = ts.getTime();
    return Number.isFinite(ms) && ms > 0 ? ms : undefined;
  }
  const trimmed = ts.trim();
  if (!trimmed) return undefined;
  const ms = Date.parse(trimmed);
  return Number.isFinite(ms) && ms > 0 ? ms : undefined;
}

export function formatClockTime(ts?: TimestampInput): string {
  const ms = timestampToMs(ts);
  if (ms === undefined) return "—";
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export function formatRelativeTime(ts?: TimestampInput, nowMs = Date.now()): string {
  const ms = timestampToMs(ts);
  if (ms === undefined) return "—";
  const diffSec = Math.round((nowMs - ms) / 1000);
  if (diffSec < 0) {
    const abs = Math.abs(diffSec);
    if (abs < 60) return `${abs}s 后`;
    if (abs < 3600) return `${Math.floor(abs / 60)}m 后`;
    return `${Math.floor(abs / 3600)}h 后`;
  }
  if (diffSec < 5) return "刚刚";
  if (diffSec < 60) return `${diffSec}s 前`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m 前`;
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h 前`;
  return `${Math.floor(diffSec / 86400)}d 前`;
}

export function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return "0s";
  const totalSec = Math.ceil(ms / 1000);
  if (totalSec < 60) return `${totalSec}s`;
  const m = Math.floor(totalSec / 60);
  const s = totalSec % 60;
  return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
}

export function formatBytes(bytes?: number | null): string {
  if (bytes === undefined || bytes === null || !Number.isFinite(bytes)) return "—";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

/** 诚实格式化上下文占用率：未观测返回 "—"，严禁用 0% 伪装未知。 */
export function formatPercent(ratio?: number | null): string {
  if (ratio === undefined || ratio === null || !Number.isFinite(ratio)) return "—";
  const pct = Math.max(0, Math.min(100, Math.round(ratio * 100)));
  return `${pct}%`;
}

/** 格式化工作树变更摘要（+ins -del · N files / clean / —）。 */
export function formatWorktreeDiff(diff?: WorktreeDiff | null): string {
  if (!diff) return "—";
  const files = diff.changed_files?.length ?? 0;
  if (!diff.dirty && files === 0 && diff.insertions === 0 && diff.deletions === 0) {
    return "干净";
  }
  const stat = `+${diff.insertions} -${diff.deletions}`;
  return files > 0 ? `${stat} (${files} 文件)` : stat;
}

/** 紧凑格式化 Token 计数（无观测值或负数诚实返回 "—"）。 */
export function formatTokens(n?: number | null): string {
  if (n === undefined || n === null || !Number.isFinite(n) || n < 0) return "—";
  const val = Math.round(n);
  if (val < 1_000) return String(val);
  if (val < 1_000_000) {
    const k = val / 1_000;
    return k >= 100 ? `${Math.round(k)}K` : `${Number(k.toFixed(1))}K`;
  }
  if (val < 1_000_000_000) {
    const m = val / 1_000_000;
    return m >= 100 ? `${Math.round(m)}M` : `${Number(m.toFixed(2))}M`;
  }
  return `${Number((val / 1_000_000_000).toFixed(2))}B`;
}

/** 诚实格式化遥测费用：cost_known_turns === 0 恒返 "未知"（绝不伪造 $0.00），部分已知附 "+" 标记。 */
export function formatUsageCost(usage?: UsageSummary | null): string {
  if (!usage || !Number.isFinite(usage.cost_known_turns) || usage.cost_known_turns <= 0) {
    return "未知";
  }
  const usd = usage.known_cost_usd;
  if (!Number.isFinite(usd) || usd < 0) {
    return "未知";
  }
  let base: string;
  if (usd === 0) {
    base = "$0.00";
  } else if (usd < 0.0001) {
    base = "<$0.0001";
  } else if (usd < 0.01) {
    base = `$${usd.toFixed(4)}`;
  } else {
    base = `$${usd.toFixed(2)}`;
  }
  return usage.cost_unknown_turns > 0 ? `${base}+` : base;
}
