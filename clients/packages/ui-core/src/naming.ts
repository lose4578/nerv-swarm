// 全站统一的 Swarm / Project / Agent 人类可读命名解析纯函数（无 DOM 依赖）。

import type { AgentInfo, SwarmDetailResponse, SwarmInfo, SwarmSummary } from "@nerv/api-client";

/** 解析蜂群名称所需的最小状态切片（兼容 ConsoleState 与单测局部态）。 */
export interface SwarmNameLookupState {
  readonly swarms?: readonly SwarmSummary[];
  readonly swarmDetail?: SwarmDetailResponse | null;
  readonly activeSwarm?: SwarmInfo | null;
}

/** 从 work_dir 末段目录名提取简洁可读项目名称。 */
export function deriveProjectNameFromWorkDir(workDir?: string | null): string {
  const raw = (workDir ?? "").trim().replace(/[\\/]+$/, "");
  if (!raw) return "";
  const parts = raw.split(/[\\/]/).filter(Boolean);
  return parts[parts.length - 1] ?? "";
}

/** 将 agentId / @name 映射为人类可读成员名，未命中时回退原标识。 */
export function resolveAgentDisplayName(
  actorIdOrName: string,
  agents?: readonly Pick<AgentInfo, "id" | "name">[],
): string {
  const raw = actorIdOrName.trim();
  if (!raw) return "—";
  const normalized = raw.replace(/^@/, "");
  const hit = agents?.find(
    (a) => a.id === normalized || a.name === normalized || a.name.toLowerCase() === normalized.toLowerCase(),
  );
  return hit?.name?.trim() || raw;
}

function findSwarmMeta(
  swarmId: string,
  state?: SwarmNameLookupState,
): { readonly title?: string; readonly work_dir?: string; readonly project_id?: string } | undefined {
  if (!state) return undefined;
  const fromSummary = state.swarms?.find((s) => s.id === swarmId);
  const fromDetail = state.swarmDetail?.swarm.id === swarmId ? state.swarmDetail.swarm : undefined;
  const fromActive = state.activeSwarm?.id === swarmId ? state.activeSwarm : undefined;
  if (!fromSummary && !fromDetail && !fromActive) return undefined;
  return {
    title: fromDetail?.title?.trim() || fromSummary?.title?.trim() || fromActive?.title?.trim() || "",
    work_dir: fromDetail?.work_dir || fromSummary?.work_dir || fromActive?.work_dir || "",
    project_id: fromSummary?.project_id || "",
  };
}

/** 解析蜂群所属可读项目名（优先 work_dir 末段目录名，回退 project_id）。 */
export function resolveProjectNameForSwarm(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid) return "";
  const meta = findSwarmMeta(sid, state);
  if (!meta) return "";
  return deriveProjectNameFromWorkDir(meta.work_dir) || meta.project_id || "";
}

/**
 * 解析 Swarm 全站主展示名：
 * 1. 优先返回非空 title；
 * 2. 次选 work_dir 末段项目目录名；
 * 3. 均缺失时回退 swarmId。
 */
export function resolveSwarmDisplayName(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid) return "";
  const meta = findSwarmMeta(sid, state);
  if (meta?.title) return meta.title;
  const dirName = deriveProjectNameFromWorkDir(meta?.work_dir);
  if (dirName) return dirName;
  return sid;
}

/** 若存在与主展示名不同的项目目录或 work_dir 信息，返回副标题，否则返回空串。 */
export function resolveSwarmSubtitle(
  swarmId: string,
  state?: SwarmNameLookupState,
): string {
  const sid = swarmId.trim();
  if (!sid) return "";
  const meta = findSwarmMeta(sid, state);
  if (!meta) return "";
  const primary = resolveSwarmDisplayName(sid, state);
  const projectName = deriveProjectNameFromWorkDir(meta.work_dir);
  if (projectName && projectName !== primary) return projectName;
  if (meta.work_dir && meta.work_dir !== primary) return meta.work_dir;
  return "";
}
