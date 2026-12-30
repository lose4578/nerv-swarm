// 规范 vNext NERV URI（artifact://、msg://、mem://、room://、forum://）→ 主控台 SPA 路由映射纯函数。

import { tryParseNervURI, type NervURIScheme } from "@nerv/api-client";

export type RefRouteKind = NervURIScheme;

export interface ResolvedRefRoute {
  readonly kind: RefRouteKind;
  readonly path: string;
  readonly label: string;
  readonly isScopeOnly: boolean;
  readonly targetId: string;
  readonly seq?: number;
}

/** 解析正整数消息序号（来自 URL ?seq=N 等参数）。 */
export function parsePositiveSeq(raw: string | null | undefined): number | undefined {
  const s = (raw ?? "").trim();
  if (!/^[1-9]\d*$/.test(s)) return undefined;
  const n = Number(s);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}

/** 从规范 NERV URI 提取消息序号（支持 msg://<seq>、room://<id>#<seq>、forum://<id>#<seq>）。 */
export function extractSeqFromRefUri(uri: string | null | undefined): number | undefined {
  const trimmed = (uri ?? "").trim();
  if (!trimmed) return undefined;
  const parsed = tryParseNervURI(trimmed);
  if (!parsed) return undefined;
  if (parsed.scheme === "msg") return parsed.seq;
  if (parsed.scheme === "room" || parsed.scheme === "forum") return parsed.seq;
  return undefined;
}

/**
 * 将规范 vNext NERV URI 映射为主控台 SPA 路由：
 * - artifact://<sha256>    → /artifacts/<sha256>
 * - msg://<seq>            → /board[/<swarmId>]?seq=<seq>
 * - mem://<id>             → /memory/<id>
 * - room://<id>[#<seq>]    → /rooms/<id>[?seq=<seq>]
 * - forum://<id>[#<seq>]   → /forums/<id>[?seq=<seq>]
 */
export function resolveRefRoute(
  uri: string,
  opts?: { readonly swarmId?: string },
): ResolvedRefRoute | null {
  const parsed = tryParseNervURI(uri);
  if (!parsed) return null;

  switch (parsed.scheme) {
    case "artifact":
      return {
        kind: "artifact",
        path: `/artifacts/${parsed.sha256}`,
        label: "查看制品 ↗",
        isScopeOnly: false,
        targetId: parsed.sha256,
      };
    case "msg": {
      const sid = opts?.swarmId?.trim();
      const base = sid ? `/board/${encodeURIComponent(sid)}` : "/board";
      return {
        kind: "msg",
        path: `${base}?seq=${parsed.seq}`,
        label: `查看消息 #${parsed.seq} ↗`,
        isScopeOnly: false,
        targetId: String(parsed.seq),
        seq: parsed.seq,
      };
    }
    case "mem":
      return {
        kind: "mem",
        path: `/memory/${encodeURIComponent(parsed.id)}`,
        label: "查看记忆 ↗",
        isScopeOnly: false,
        targetId: parsed.id,
      };
    case "room": {
      const seqQuery = parsed.seq !== undefined ? `?seq=${parsed.seq}` : "";
      return {
        kind: "room",
        path: `/rooms/${encodeURIComponent(parsed.id)}${seqQuery}`,
        label: parsed.seq !== undefined ? "查看会议发言 ↗" : "进入会议室 ↗",
        isScopeOnly: parsed.seq === undefined,
        targetId: parsed.id,
        seq: parsed.seq,
      };
    }
    case "forum": {
      const seqQuery = parsed.seq !== undefined ? `?seq=${parsed.seq}` : "";
      return {
        kind: "forum",
        path: `/forums/${encodeURIComponent(parsed.id)}${seqQuery}`,
        label: parsed.seq !== undefined ? "查看论坛回复 ↗" : "打开主题帖 ↗",
        isScopeOnly: parsed.seq === undefined,
        targetId: parsed.id,
        seq: parsed.seq,
      };
    }
  }
}
