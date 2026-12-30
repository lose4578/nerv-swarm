// NERV vNext 领域语义徽章、色调与中文标签真源（零旧协议耦合）。

import type {
  AgentRole,
  AgentState,
  ArbiterDecision,
  DebateStatus,
  ForumCategory,
  ForumThreadStatus,
  HealthBadge,
  RoomMode,
  RoomStatus,
  SwarmStatus,
  SwarmSummary,
  UsageCoverage,
} from "@nerv/api-client";

export type SemanticTone = "neutral" | "info" | "ok" | "signal" | "warn" | "danger" | "idle";

export interface SemanticBadge {
  readonly code: string;
  readonly label: string;
  readonly tone: SemanticTone;
  readonly needsHuman?: boolean;
}

export const AGENT_STATE_SEMANTICS: Readonly<Record<AgentState, SemanticBadge>> = {
  working: { code: "WORKING", label: "运行中", tone: "ok" },
  waiting: { code: "WAITING", label: "待命中", tone: "info" },
  stopped: { code: "STOPPED", label: "已停止", tone: "idle" },
  killed: { code: "KILLED", label: "已终止", tone: "neutral" },
};

export const AGENT_ROLE_LABELS: Readonly<Record<AgentRole, string>> = {
  coordinator: "主控",
  worker: "执行者",
  verifier: "验证者",
  arbiter: "裁判",
};

export const HEALTH_BADGE_SEMANTICS: Readonly<Record<HealthBadge, SemanticBadge>> = {
  FRESH: { code: "FRESH", label: "新鲜", tone: "ok" },
  WARM: { code: "WARM", label: "温热", tone: "info" },
  AGING: { code: "AGING", label: "老化", tone: "warn" },
  STALE: { code: "STALE", label: "腐化风险", tone: "danger", needsHuman: true },
};

export const USAGE_COVERAGE_SEMANTICS: Readonly<Record<UsageCoverage, SemanticBadge>> = {
  full: { code: "FULL", label: "完整遥测", tone: "ok" },
  partial: { code: "PARTIAL", label: "部分上报", tone: "warn" },
  none: { code: "NONE", label: "无原生上报", tone: "idle" },
};

export const SWARM_STATUS_SEMANTICS: Readonly<Record<SwarmStatus, SemanticBadge>> = {
  active: { code: "ACTIVE", label: "活跃", tone: "ok" },
  stopped: { code: "STOPPED", label: "已结束", tone: "idle" },
};

export const DEBATE_STATUS_SEMANTICS: Readonly<Record<DebateStatus, SemanticBadge>> = {
  running: { code: "RUNNING", label: "盲评中", tone: "signal" },
  done: { code: "DONE", label: "已完结", tone: "ok" },
  failed: { code: "FAILED", label: "失败", tone: "danger" },
  timed_out: { code: "TIMED_OUT", label: "超时", tone: "warn" },
};

export const ROOM_MODE_SEMANTICS: Readonly<Record<RoomMode, SemanticBadge>> = {
  open: { code: "OPEN", label: "自由讨论", tone: "info" },
  blind: { code: "BLIND", label: "盲评对抗", tone: "signal" },
};

export const ROOM_STATUS_SEMANTICS: Readonly<Record<RoomStatus, SemanticBadge>> = {
  open: { code: "OPEN", label: "进行中", tone: "ok" },
  closed: { code: "CLOSED", label: "已关闭", tone: "idle" },
};

export const FORUM_CATEGORY_SEMANTICS: Readonly<Record<ForumCategory, SemanticBadge>> = {
  discussion: { code: "DISCUSSION", label: "讨论", tone: "neutral" },
  proposal: { code: "PROPOSAL", label: "提案", tone: "signal" },
  adr: { code: "ADR", label: "架构决策", tone: "info" },
  pitfall: { code: "PITFALL", label: "避坑", tone: "warn" },
  question: { code: "QUESTION", label: "提问", tone: "info" },
};

export const FORUM_THREAD_STATUS_SEMANTICS: Readonly<Record<ForumThreadStatus, SemanticBadge>> = {
  open: { code: "OPEN", label: "开放", tone: "info" },
  pinned: { code: "PINNED", label: "置顶", tone: "signal" },
  resolved: { code: "RESOLVED", label: "已解决", tone: "ok" },
};

export const ARBITER_DECISION_SEMANTICS: Readonly<Record<ArbiterDecision, SemanticBadge>> = {
  continue: { code: "CONTINUE", label: "继续运行", tone: "ok" },
  nudge: { code: "NUDGE", label: "纠偏轻推", tone: "warn" },
  replace_with_ground_truth: { code: "REPLACE", label: "换血交接", tone: "signal" },
  escalate_human: { code: "ESCALATE", label: "升级人类", tone: "danger", needsHuman: true },
};

export const API_ERROR_CODE_MESSAGES: Readonly<Record<string, string>> = {
  unauthenticated: "身份认证失败，请检查 Bearer Token 是否有效",
  forbidden: "权限不足，当前身份无权执行此操作",
  not_found: "目标资源不存在",
  invalid_argument: "请求参数非法，请检查输入格式",
  already_exists: "目标资源已存在",
  swarm_stopped: "目标蜂群已停止，无法继续投递指令",
  room_closed: "目标会议室已关闭，无法继续发言",
  payload_too_large: "请求载荷超过服务端大小上限",
  unsupported: "当前后端或驱动不支持该能力",
  streaming_unsupported: "当前 HTTP 链路不支持 SSE 流式推送",
  server_closed: "服务端正在关闭，已暂停接受新订阅",
  internal_error: "服务端内部处理异常",
};

export function describeAgentState(state: AgentState): SemanticBadge {
  return AGENT_STATE_SEMANTICS[state] ?? { code: String(state).toUpperCase(), label: String(state), tone: "neutral" };
}

export function describeAgentRole(role: AgentRole | string): string {
  return AGENT_ROLE_LABELS[role as AgentRole] ?? role;
}

export function describeHealthBadge(badge?: HealthBadge | null): SemanticBadge {
  if (!badge) return { code: "UNKNOWN", label: "未观测", tone: "neutral" };
  return HEALTH_BADGE_SEMANTICS[badge] ?? { code: String(badge), label: String(badge), tone: "neutral" };
}

export function describeUsageCoverage(coverage?: UsageCoverage | null): SemanticBadge {
  if (!coverage) return USAGE_COVERAGE_SEMANTICS.none;
  return USAGE_COVERAGE_SEMANTICS[coverage] ?? {
    code: String(coverage).toUpperCase(),
    label: String(coverage),
    tone: "neutral",
  };
}

export function describeDebateStatus(status: DebateStatus): SemanticBadge {
  return DEBATE_STATUS_SEMANTICS[status] ?? { code: String(status).toUpperCase(), label: String(status), tone: "neutral" };
}

export function describeRoomMode(mode: RoomMode): SemanticBadge {
  return ROOM_MODE_SEMANTICS[mode] ?? { code: String(mode).toUpperCase(), label: String(mode), tone: "neutral" };
}

export function describeRoomStatus(status: RoomStatus): SemanticBadge {
  return ROOM_STATUS_SEMANTICS[status] ?? { code: String(status).toUpperCase(), label: String(status), tone: "neutral" };
}

export function describeForumCategory(category: ForumCategory | string): SemanticBadge {
  const key = category.trim().toLowerCase() as ForumCategory;
  return FORUM_CATEGORY_SEMANTICS[key] ?? {
    code: category.trim().toUpperCase() || "OTHER",
    label: category.trim() || "其他",
    tone: "neutral",
  };
}

export function describeForumThreadStatus(status: ForumThreadStatus): SemanticBadge {
  return FORUM_THREAD_STATUS_SEMANTICS[status] ?? {
    code: String(status).toUpperCase(),
    label: String(status),
    tone: "neutral",
  };
}

export function describeArbiterDecision(decision?: ArbiterDecision | null): SemanticBadge {
  if (!decision) return { code: "PENDING", label: "裁决中", tone: "neutral" };
  return ARBITER_DECISION_SEMANTICS[decision] ?? {
    code: String(decision).toUpperCase(),
    label: String(decision),
    tone: "neutral",
  };
}

/** 结合活跃成员数与待处理升级事项推导蜂群摘要语义徽章。 */
export function describeSwarmSummary(summary: SwarmSummary): SemanticBadge {
  if (summary.status === "stopped") {
    return SWARM_STATUS_SEMANTICS.stopped;
  }
  if (summary.pending_escalations > 0) {
    return {
      code: `ESCALATE · ${summary.pending_escalations}`,
      label: `待介入 (${summary.pending_escalations})`,
      tone: "danger",
      needsHuman: true,
    };
  }
  if (summary.working_agents > 0) {
    return {
      code: `WORKING · ${summary.working_agents}`,
      label: `运行中 (${summary.working_agents})`,
      tone: "ok",
    };
  }
  if (summary.waiting_agents > 0) {
    return {
      code: `WAITING · ${summary.waiting_agents}`,
      label: `待命中 (${summary.waiting_agents})`,
      tone: "info",
    };
  }
  return { code: "IDLE", label: "等待就绪", tone: "neutral" };
}

export function describeApiErrorCode(code: string): string {
  return API_ERROR_CODE_MESSAGES[code] ?? `错误码 ${code}`;
}
