// Web Console 与 nervctl 命令行单源等价命令注册表（严格对齐 clients/cli-tui/app.go，零臆造子命令）。

import { buildCliEquivalent } from "./format";

export const NERVCTL_NAV_COMMANDS = {
  overview: "nervctl swarm list",
  chat: "nervctl chat <swarm> read",
  agents: "nervctl agent list",
  rooms: "nervctl room list",
  forums: "nervctl forum browse",
  nodes: "nervctl node list",
  inbox: "nervctl inbox list",
  proposals: "nervctl proposal list",
  delegations: "nervctl federation status --delegations",
  peers: "nervctl peer list",
  operations: "nervctl operation list",
  apiSchema: "nervctl api schema",
} as const;

export function cliSwarmStart(opts: {
  project?: string;
  profile?: string;
  title?: string;
  noDefaultPrompt?: boolean;
}): string {
  return buildCliEquivalent("swarm start", {
    project: opts.project,
    profile: opts.profile,
    title: opts.title,
    "no-default-prompt": opts.noDefaultPrompt || undefined,
  });
}

export function cliAgentSpawn(opts: {
  swarm?: string;
  node?: string;
  harness?: string;
  model?: string;
  role?: string;
  name?: string;
  profile?: string;
}): string {
  return buildCliEquivalent("agent spawn", opts);
}

export function cliAgentAction(
  action: "explain" | "cancel" | "steer" | "kill" | "respawn",
  agentId: string,
  extra?: string,
): string {
  const id = agentId || "<agent_id>";
  if (action === "steer") {
    return extra ? `nervctl agent steer ${id} ${JSON.stringify(extra)}` : `nervctl agent steer ${id} "<纠偏指令>"`;
  }
  return `nervctl agent ${action} ${id}`;
}

export function cliRoomStart(opts: {
  rhythm: "free_floor" | "blind_round";
  invite?: string;
  topic?: string;
}): string {
  return buildCliEquivalent("room start", opts);
}

export function cliChatCommand(swarmId: string, action: "read" | "post" | "tail" = "read"): string {
  return `nervctl chat ${swarmId || "<swarm_id>"} ${action}`;
}

export function cliStopCommand(opts: {
  node?: string;
  swarm?: string;
  agent?: string;
  reason?: string;
}): string {
  return buildCliEquivalent("stop", {
    node: opts.node,
    swarm: opts.swarm,
    agent: opts.agent,
    reason: opts.reason,
  });
}

/** 构造本机可执行的多节点急停兜底命令（真实 nervctl stop 仅接受 --node/--swarm/--agent）。 */
export function cliStopCommandsForNodes(
  nodeIds: readonly string[],
  reason?: string,
): string {
  const unique = Array.from(new Set(nodeIds.filter(Boolean)));
  if (unique.length === 0) {
    return cliStopCommand({ node: "<node_id>", reason });
  }
  return unique.map((node) => cliStopCommand({ node, reason })).join(" && ");
}

export function cliInboxShow(cardIdOrShortCode: string): string {
  return `nervctl inbox show ${cardIdOrShortCode}`;
}

export function cliInboxAnswer(cardIdOrShortCode: string, answer?: string): string {
  return buildCliEquivalent(`inbox answer ${cardIdOrShortCode}`, {
    answer: answer || undefined,
  });
}

export function cliFederationPropose(kind: string, resourceKey: string): string {
  return buildCliEquivalent("federation propose", {
    kind,
    "resource-key": resourceKey || undefined,
  });
}

export function cliProposalWithdraw(changeId: string, reason?: string): string {
  return buildCliEquivalent(`proposal withdraw ${changeId}`, {
    reason: reason || undefined,
  });
}
