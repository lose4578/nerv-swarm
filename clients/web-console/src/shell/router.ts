// SPA 路由器（与服务端 serveSPAStatic 对齐，/tcb/** 永不进入主控台路由）。

import { extractSeqFromRefUri, parsePositiveSeq } from "@nerv/ui-core";

export type NavSection =
  | "overview"
  | "map"
  | "chat"
  | "agents"
  | "rooms"
  | "forums"
  | "nodes"
  | "inbox"
  | "governance";

export interface RouteMatch {
  readonly section: NavSection;
  readonly param?: string;
  readonly subParam?: string;
  readonly query: URLSearchParams;
  readonly pathname: string;
}

export function parseRoute(pathname: string, search = ""): RouteMatch {
  const clean = pathname.replace(/\/+$/, "") || "/";
  const parts = clean.split("/").filter(Boolean);
  const query = new URLSearchParams(search);

  if (parts.length === 0 || parts[0] === "overview") {
    return { section: "overview", query, pathname: clean };
  }
  if (parts[0] === "map") {
    return {
      section: "map",
      param: parts[1] ? decodeURIComponent(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "chat") {
    if (parts[2] === "dm" && parts[3]) {
      return {
        section: "chat",
        param: decodeURIComponent(parts[1]),
        subParam: decodeURIComponent(parts[3]),
        query,
        pathname: clean,
      };
    }
    return {
      section: "chat",
      param: parts[1] ? decodeURIComponent(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "agents") {
    return {
      section: "agents",
      param: parts[1] ? decodeURIComponent(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "rooms") {
    return {
      section: "rooms",
      param: parts[1] ? decodeURIComponent(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "forums") {
    if (parts[1] === "global") {
      return { section: "forums", param: "global", query, pathname: clean };
    }
    if (parts[1] === "project" && parts[2]) {
      return {
        section: "forums",
        param: "project",
        subParam: decodeURIComponent(parts[2]),
        query,
        pathname: clean,
      };
    }
    return { section: "forums", param: "all", query, pathname: clean };
  }
  if (parts[0] === "nodes") {
    return {
      section: "nodes",
      param: parts[1] ? decodeURIComponent(parts[1]) : undefined,
      query,
      pathname: clean,
    };
  }
  if (parts[0] === "inbox") {
    return { section: "inbox", query, pathname: clean };
  }
  if (parts[0] === "governance") {
    return {
      section: "governance",
      param: parts[1] || "proposals",
      query,
      pathname: clean,
    };
  }
  return { section: "overview", query, pathname: "/overview" };
}

/** 解析深链定位参数（?seq=<N> 或 ?uri=<canonical_uri>）。 */
export function parseRouteTarget(query: URLSearchParams): {
  readonly targetSeq?: bigint;
  readonly targetUri?: string;
} {
  const targetUri = query.get("uri")?.trim() || undefined;
  const targetSeq = parsePositiveSeq(query.get("seq")) ?? extractSeqFromRefUri(targetUri);
  return { targetSeq, targetUri };
}

export const SECTION_TITLES: Record<NavSection, string> = {
  overview: "总览指挥台",
  map: "蜂群图谱",
  chat: "主控对话 & 蜂群看板",
  agents: "Agent 与 L2 遥测",
  rooms: "会议室 & 盲评",
  forums: "论坛广场",
  nodes: "多节点集群",
  inbox: "收件箱",
  governance: "联邦与多签治理",
};
