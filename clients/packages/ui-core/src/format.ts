// NERV Instrument 格式化工具（mono + tabular-nums、尾部保留 ID 截断、未观测诚实显示 "—"）。

import type { Timestamp } from "@bufbuild/protobuf/wkt";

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

/** 未观测返回 "—"，严禁用 0 伪装未观测。 */
export function formatUsd(micros?: bigint): string {
  if (micros === undefined) return "—";
  const usd = Number(micros) / 1_000_000;
  return `$${usd.toFixed(usd >= 10 ? 2 : 4)}`;
}

export function timestampToMs(ts?: Timestamp): number | undefined {
  if (!ts) return undefined;
  const ms = Number(ts.seconds) * 1000 + Math.floor(ts.nanos / 1_000_000);
  return ms > 0 ? ms : undefined;
}

export function formatClockTime(ts?: Timestamp): string {
  const ms = timestampToMs(ts);
  if (ms === undefined) return "—";
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export function formatRelativeTime(ts?: Timestamp, nowMs = Date.now()): string {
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

export function formatBytes(bytes?: bigint | number): string {
  if (bytes === undefined) return "—";
  const n = typeof bytes === "bigint" ? Number(bytes) : bytes;
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

/** 生成与 nervctl 平权的等价 CLI 预览命令（供 ⌘K 与表单底部展示）。 */
export function buildCliEquivalent(
  subcommand: string,
  flags: Record<string, string | boolean | undefined>,
): string {
  const parts = ["nervctl", subcommand];
  for (const [key, val] of Object.entries(flags)) {
    if (val === undefined || val === false || val === "") continue;
    if (val === true) {
      parts.push(`--${key}`);
    } else {
      const safe = /\s/.test(val) ? JSON.stringify(val) : val;
      parts.push(`--${key} ${safe}`);
    }
  }
  return parts.join(" ");
}
