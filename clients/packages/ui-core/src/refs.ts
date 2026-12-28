// 规范 NERV URI（forum:// / room:// / board:// / artifact://）→ 主控台 SPA 路由映射与序号解析纯函数（无 DOM 依赖）。

import { formatScopeRef, parseNervURI, ScopeKind } from "@nerv/sdk-ts";

export type RefRouteKind = "forum_project" | "forum_global" | "room" | "board";

export interface ResolvedRefRoute {
  readonly path: string;
  readonly label: string;
  readonly kind: RefRouteKind;
  readonly isScopeOnly: boolean;
  readonly scopeRef: string;
  readonly seq?: string;
}

/** 解析正整数消息序号（来自 URL ?seq=N 等参数）。 */
export function parsePositiveSeq(raw: string | null | undefined): bigint | undefined {
  const s = (raw ?? "").trim();
  if (!/^[1-9]\d*$/.test(s)) return undefined;
  return BigInt(s);
}

/** 从规范事件 URI（含 /<seq>）提取消息序号；裸作用域或非法 URI 返回 undefined。 */
export function extractSeqFromRefUri(uri: string | null | undefined): bigint | undefined {
  const trimmed = (uri ?? "").trim();
  if (!trimmed) return undefined;
  try {
    const parsed = parseNervURI(trimmed);
    return parsed.hasSeq ? parsed.seq : undefined;
  } catch {
    return undefined;
  }
}

/**
 * 将规范 NERV URI 映射为主控台 SPA 路由：
 * - forum://<auth>/project.<projId>/<epoch>/<seq> → /forums/project/<projId>?seq=<seq>
 * - forum://<auth>/global/<epoch>/<seq>           → /forums/global?seq=<seq>
 * - room://<auth>/<roomId>/<epoch>/<seq>          → /rooms/<encodeURIComponent(scopeRef)>?seq=<seq>
 * - room://<auth>/<roomId>/<epoch>（裸作用域）      → /rooms/<encodeURIComponent(scopeRef)>
 * - board://<auth>/<swarmId>/<epoch>/<seq>        → /chat/<swarmId>?seq=<seq>
 * artifact:// 及非法 URI 无对应视图路由，返回 null。
 */
export function resolveRefRoute(uri: string): ResolvedRefRoute | null {
  const trimmed = uri.trim();
  if (!trimmed) return null;
  let parsed: ReturnType<typeof parseNervURI>;
  try {
    parsed = parseNervURI(trimmed);
  } catch {
    return null;
  }
  if (!parsed.streamKey) return null;

  const sk = parsed.streamKey;
  const scopeRef = formatScopeRef(sk);
  const seqStr = parsed.hasSeq ? parsed.seq.toString() : undefined;
  const seqQuery = seqStr ? `?seq=${seqStr}` : "";

  switch (sk.scopeKind) {
    case ScopeKind.FORUM_PROJECT:
      return {
        path: `/forums/project/${encodeURIComponent(sk.scopeId)}${seqQuery}`,
        label: parsed.hasSeq ? "查看原帖 ↗" : "打开论坛 ↗",
        kind: "forum_project",
        isScopeOnly: !parsed.hasSeq,
        scopeRef,
        seq: seqStr,
      };
    case ScopeKind.FORUM_GLOBAL:
      return {
        path: `/forums/global${seqQuery}`,
        label: parsed.hasSeq ? "查看原帖 ↗" : "打开论坛 ↗",
        kind: "forum_global",
        isScopeOnly: !parsed.hasSeq,
        scopeRef,
        seq: seqStr,
      };
    case ScopeKind.ROOM:
      return {
        path: `/rooms/${encodeURIComponent(scopeRef)}${seqQuery}`,
        label: parsed.hasSeq ? "打开原文 ↗" : "进入会议室 ↗",
        kind: "room",
        isScopeOnly: !parsed.hasSeq,
        scopeRef,
        seq: seqStr,
      };
    case ScopeKind.SWARM:
      return {
        path: `/chat/${encodeURIComponent(sk.scopeId)}${seqQuery}`,
        label: parsed.hasSeq ? "打开原文 ↗" : "打开看板 ↗",
        kind: "board",
        isScopeOnly: !parsed.hasSeq,
        scopeRef,
        seq: seqStr,
      };
    default:
      return null;
  }
}
