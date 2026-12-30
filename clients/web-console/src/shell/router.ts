// vNext 主控台 SPA 路由器（覆盖 7 大一等视图，兼容 /chat 与 /memory 深链）。

import { extractSeqFromRefUri, parsePositiveSeq } from "@nerv/ui-core";

export type NavSection =
  | "overview"
  | "map"
  | "board"
  | "agents"
  | "rooms"
  | "forums"
  | "nodes";

export interface RouteMatch {
  readonly section: NavSection;
  readonly param?: string;
  readonly subParam?: string;
  readonly query: URLSearchParams;
  readonly pathname: string;
}

function safeDecode(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

export function parseRoute(pathname: string, search = ""): RouteMatch {
  const clean = pathname.replace(/\/+$/, "") || "/";
  const parts = clean.split("/").filter(Boolean);
  const query = new URLSearchParams(search);

  if (parts.length === 0 || parts[0] === "overview" || parts[0] === "index.html") {
    return { section: "overview", query, pathname: clean === "/index.html" ? "/overview" : clean };
  }
  if (parts[0] === "map") {
    return {
      section: "map",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "board" || parts[0] === "chat") {
    if (parts[2] === "dm" && parts[3]) {
      return {
        section: "board",
        param: safeDecode(parts[1]),
        subParam: safeDecode(parts[3]),
        query,
        pathname: clean,
      };
    }
    return {
      section: "board",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "agents") {
    return {
      section: "agents",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "rooms") {
    return {
      section: "rooms",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "forums") {
    return {
      section: "forums",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      subParam: "forum",
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "memory") {
    return {
      section: "forums",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      subParam: "memory",
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "nodes") {
    return {
      section: "nodes",
      param: parts[1] ? safeDecode(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  return { section: "overview", query, pathname: "/overview" };
}

/** 解析深链定位参数（?seq=<N> 或 ?uri=<canonical_uri>）。 */
export function parseRouteTarget(query: URLSearchParams): {
  readonly targetSeq?: number;
  readonly targetUri?: string;
} {
  const targetUri = query.get("uri")?.trim() || undefined;
  const targetSeq = parsePositiveSeq(query.get("seq")) ?? extractSeqFromRefUri(targetUri);
  return { targetSeq, targetUri };
}

export const SECTION_TITLES: Record<NavSection, string> = {
  overview: "总览指挥台",
  map: "蜂群图谱",
  board: "主对话与消息板",
  agents: "Agents 与 Diff",
  rooms: "会议室与盲评",
  forums: "论坛与项目活记忆",
  nodes: "节点算力池与 Arbiter",
};
