// 全站统一的 Swarm / Project 人类可读命名解析纯函数（无 DOM 依赖）。
// 原则：列表/卡片/侧栏/下拉优先展示项目名或 Brief 标题，仅在点开详情时以次级芯片展示技术 ID。

import type { Agent, Project, Swarm, SwarmSummary } from "@nerv/sdk-ts";

/** 解析 Swarm / Project 展示名所需的最小状态切片（兼容 ConsoleState 与单测局部态）。 */
export interface SwarmNameLookupState {
  readonly projects?: readonly Project[];
  readonly swarms?: readonly Swarm[];
  readonly dashboard?: {
    readonly swarms?: readonly SwarmSummary[];
  };
}

/** 将 agent_xxx / @agent_xxx 映射为人类可读 Agent 名称，未命中时回退原标识。 */
export function resolveAgentDisplayName(
  actorId: string,
  agents?: readonly Pick<Agent, "agentId" | "name">[],
): string {
  const raw = actorId.trim();
  if (!raw) return "—";
  const normalized = raw.replace(/^@/, "");
  const hit = agents?.find((a) => a.agentId === normalized || a.name === normalized);
  return hit?.name?.trim() || raw;
}

/** 按 swarmId 解析所属 Project 名称（存在且非空时返回，否则返回空串）。 */
export function resolveProjectNameForSwarm(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid || !state) return "";
  const swarm = state.swarms?.find((s) => s.swarmId === sid);
  const summary = state.dashboard?.swarms?.find((s) => s.swarmId === sid);
  const projectId = (swarm?.projectId || summary?.projectId || "").trim();
  if (!projectId) return "";
  const project = state.projects?.find((p) => p.projectId === projectId);
  return project?.name?.trim() || "";
}

/**
 * 解析 Swarm 全站主展示名：
 * 1. 优先返回所属 project.name；
 * 2. 次选 swarm.brief.title；
 * 3. 仅当两者皆无时才回退 swarmId。
 */
export function resolveSwarmDisplayName(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid) return "";
  const projectName = resolveProjectNameForSwarm(sid, state);
  if (projectName) return projectName;
  const briefTitle = state?.swarms?.find((s) => s.swarmId === sid)?.brief?.title?.trim() || "";
  if (briefTitle) return briefTitle;
  return sid;
}

/** 若 brief.title 非空且与主展示名不同，返回详情区副标题，否则返回空串。 */
export function resolveSwarmSubtitle(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid || !state) return "";
  const primary = resolveSwarmDisplayName(sid, state);
  const briefTitle = state.swarms?.find((s) => s.swarmId === sid)?.brief?.title?.trim() || "";
  if (!briefTitle || briefTitle === primary) return "";
  return briefTitle;
}
