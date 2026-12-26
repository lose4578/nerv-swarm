// 全站唯一状态语义与错误码映射真相源（对齐 RFC-0003 §2.3 & §5.1）。
// 原则：信号橙（signal）永久且仅属于人类回路；系统自愈/配额使用琥珀（warn）。

import {
  BlindRoundPhase,
  BlockedKind,
  CapabilityStatus,
  CardState,
  ErrorCode,
  EvidenceLevel,
  NodeLifecycleState,
  NodeTrack,
  OutcomeStatus,
  ProposalState,
  RevocationPhase,
  RoomRhythm,
  RuntimeState,
  StopPhase,
} from "@nerv/sdk-ts";

export type SemanticTone =
  | "ok"
  | "signal"
  | "warn"
  | "danger"
  | "info"
  | "idle"
  | "neutral"
  | "isolated";

export interface SemanticBadge {
  readonly code: string;
  readonly label: string;
  readonly tone: SemanticTone;
  readonly needsHuman: boolean;
  readonly live?: boolean;
  readonly dashed?: boolean;
}

export const RUNTIME_STATE_SEMANTICS: Record<RuntimeState, SemanticBadge> = {
  [RuntimeState.UNSPECIFIED]: { code: "UNKNOWN", label: "未知状态", tone: "idle", needsHuman: false, dashed: true },
  // P3：健康是安静的——稳态 WORKING 用 --fg-1 呼吸点，不用常驻绿色
  [RuntimeState.WORKING]: { code: "WORKING", label: "运行中", tone: "neutral", needsHuman: false, live: true },
  [RuntimeState.SUBMITTING]: { code: "SUBMITTING", label: "投递中", tone: "neutral", needsHuman: false, live: true },
  [RuntimeState.ARMED]: { code: "ARMED", label: "就绪待命", tone: "neutral", needsHuman: false },
  [RuntimeState.WAITING]: { code: "WAITING", label: "等待事件", tone: "neutral", needsHuman: false },
  [RuntimeState.RECONCILING]: { code: "RECONCILING", label: "对账中", tone: "info", needsHuman: false, live: true },
  [RuntimeState.BLOCKED]: { code: "BLOCKED", label: "已阻塞", tone: "warn", needsHuman: false },
  [RuntimeState.SUSPENDED]: { code: "SUSPENDED", label: "已挂起", tone: "idle", needsHuman: false },
  [RuntimeState.DEAD]: { code: "DEAD", label: "已终止", tone: "danger", needsHuman: false },
};

export const BLOCKED_KIND_SEMANTICS: Record<BlockedKind, SemanticBadge> = {
  [BlockedKind.UNSPECIFIED]: { code: "NONE", label: "未阻塞", tone: "neutral", needsHuman: false },
  [BlockedKind.SOVEREIGN_SIGNOFF]: { code: "NEEDS YOU · 签字", label: "主权签字", tone: "signal", needsHuman: true },
  [BlockedKind.PERMISSION]: { code: "NEEDS YOU · 权限", label: "原生权限", tone: "signal", needsHuman: true },
  [BlockedKind.QUESTION]: { code: "NEEDS YOU · 提问", label: "澄清提问", tone: "signal", needsHuman: true },
  [BlockedKind.AUTH]: { code: "NEEDS YOU · 认证", label: "凭证过期", tone: "signal", needsHuman: true },
  [BlockedKind.BUDGET_CAP]: { code: "BUDGET", label: "预算硬顶", tone: "warn", needsHuman: false },
  [BlockedKind.LOOP_INTERLOCK]: { code: "LOOP", label: "回路联锁", tone: "warn", needsHuman: false },
  [BlockedKind.RUNTIME_BLOCKED]: { code: "RUNTIME", label: "运行时阻塞", tone: "warn", needsHuman: false },
};

export const NODE_STATE_SEMANTICS: Record<NodeLifecycleState, SemanticBadge> = {
  [NodeLifecycleState.UNSPECIFIED]: { code: "UNKNOWN", label: "未知", tone: "idle", needsHuman: false, dashed: true },
  [NodeLifecycleState.PENDING]: { code: "PENDING", label: "待批准", tone: "signal", needsHuman: true },
  // P3：在线节点保持安静中性
  [NodeLifecycleState.ACTIVE]: { code: "ACTIVE", label: "在线活跃", tone: "neutral", needsHuman: false },
  [NodeLifecycleState.QUARANTINED]: { code: "QUARANTINED", label: "已隔离", tone: "warn", needsHuman: false },
  [NodeLifecycleState.REVOKED]: { code: "REVOKED", label: "已吊销", tone: "danger", needsHuman: false },
};

export const NODE_TRACK_LABELS: Record<NodeTrack, string> = {
  [NodeTrack.UNSPECIFIED]: "未指定",
  [NodeTrack.USER_OWNED]: "USER_OWNED",
  [NodeTrack.TAGGED]: "TAGGED",
  [NodeTrack.STANDALONE]: "STANDALONE",
  [NodeTrack.TEMPORARY]: "TEMP",
};

export const STOP_PHASE_SEMANTICS: Record<StopPhase, SemanticBadge> = {
  [StopPhase.UNSPECIFIED]: { code: "UNSPECIFIED", label: "未指定", tone: "idle", needsHuman: false },
  [StopPhase.RUNNING]: { code: "RUNNING", label: "运行中", tone: "ok", needsHuman: false },
  [StopPhase.STOP_REQUESTED]: { code: "STOP_REQUESTED", label: "已请求急停", tone: "danger", needsHuman: false, live: true },
  [StopPhase.LOCAL_ADMISSION_CLOSED]: { code: "ADMISSION_CLOSED", label: "已关闭准入", tone: "danger", needsHuman: false },
  [StopPhase.STOPPING]: { code: "STOPPING", label: "正在停止", tone: "danger", needsHuman: false, live: true },
  [StopPhase.STOPPED]: { code: "STOPPED", label: "已完全停止", tone: "danger", needsHuman: false },
  [StopPhase.PARTIAL]: { code: "PARTIAL", label: "部分停止（含客座会话）", tone: "warn", needsHuman: true },
  [StopPhase.UNKNOWN]: { code: "UNKNOWN", label: "停止状态未知", tone: "warn", needsHuman: true, dashed: true },
};

export const PROPOSAL_STATE_SEMANTICS: Record<ProposalState, SemanticBadge> = {
  [ProposalState.UNSPECIFIED]: { code: "UNSPECIFIED", label: "未指定", tone: "idle", needsHuman: false },
  [ProposalState.PROPOSED]: { code: "PROPOSED", label: "待签署", tone: "signal", needsHuman: true },
  [ProposalState.READY]: { code: "READY", label: "待自动提交", tone: "info", needsHuman: false, live: true },
  [ProposalState.COMMITTED]: { code: "COMMITTED", label: "已提交", tone: "ok", needsHuman: false },
  [ProposalState.EXPIRED]: { code: "EXPIRED", label: "已过期", tone: "idle", needsHuman: false },
  [ProposalState.WITHDRAWN]: { code: "WITHDRAWN", label: "已撤回", tone: "idle", needsHuman: false },
  [ProposalState.STALE]: { code: "STALE", label: "已过时", tone: "warn", needsHuman: false },
  [ProposalState.CONFLICT]: { code: "CONFLICT", label: "竞争冲突", tone: "danger", needsHuman: false },
};

export const REVOCATION_PHASE_SEMANTICS: Record<RevocationPhase, SemanticBadge> = {
  [RevocationPhase.UNSPECIFIED]: { code: "UNSPECIFIED", label: "未指定", tone: "idle", needsHuman: false },
  [RevocationPhase.ACTIVE]: { code: "ACTIVE", label: "活跃授权", tone: "ok", needsHuman: false },
  [RevocationPhase.DENIED]: { code: "DENIED", label: "准入已切断", tone: "danger", needsHuman: false },
  [RevocationPhase.CLEANUP_PENDING]: { code: "CLEANUP_PENDING", label: "清理进行中", tone: "warn", needsHuman: false, live: true },
  [RevocationPhase.LOCAL_CLEANUP_VERIFIED]: { code: "CLEANUP_VERIFIED", label: "本机清理已验真", tone: "neutral", needsHuman: false },
};

export const BLIND_PHASE_SEMANTICS: Record<BlindRoundPhase, SemanticBadge> = {
  [BlindRoundPhase.UNSPECIFIED]: { code: "OPEN", label: "开放中", tone: "neutral", needsHuman: false },
  [BlindRoundPhase.OPEN]: { code: "OPEN", label: "等待开轮", tone: "neutral", needsHuman: false },
  [BlindRoundPhase.COMMITTING]: { code: "COMMITTING", label: "盲交承诺中", tone: "signal", needsHuman: true, live: true },
  [BlindRoundPhase.REVEALING]: { code: "REVEALING", label: "原子揭晓中", tone: "info", needsHuman: false, live: true },
  [BlindRoundPhase.REVEALED]: { code: "REVEALED", label: "已揭晓", tone: "ok", needsHuman: false },
  [BlindRoundPhase.VOIDED]: { code: "VOIDED", label: "人数不足已作废", tone: "warn", needsHuman: false },
  [BlindRoundPhase.CLOSED]: { code: "CLOSED", label: "已关闭", tone: "idle", needsHuman: false },
};

export const CARD_STATE_SEMANTICS: Record<CardState, SemanticBadge> = {
  [CardState.UNSPECIFIED]: { code: "UNSPECIFIED", label: "未指定", tone: "idle", needsHuman: false },
  [CardState.OPEN]: { code: "OPEN", label: "待签字", tone: "signal", needsHuman: true },
  [CardState.DECIDED]: { code: "DECIDED", label: "已签字派发中", tone: "info", needsHuman: false, live: true },
  [CardState.APPLIED]: { code: "APPLIED", label: "已生效", tone: "ok", needsHuman: false },
  [CardState.STALE]: { code: "STALE", label: "已过时", tone: "warn", needsHuman: false },
  [CardState.EXPIRED]: { code: "EXPIRED", label: "已过期", tone: "idle", needsHuman: false },
  [CardState.CANCELLED]: { code: "CANCELLED", label: "已取消", tone: "idle", needsHuman: false },
  [CardState.SUPERSEDED]: { code: "SUPERSEDED", label: "已被新卡替代", tone: "idle", needsHuman: false },
  [CardState.UNKNOWN]: { code: "UNKNOWN", label: "状态未知", tone: "warn", needsHuman: true, dashed: true },
};

export const CAPABILITY_STATUS_SEMANTICS: Record<CapabilityStatus, { symbol: string; tone: SemanticTone; label: string }> = {
  [CapabilityStatus.UNSPECIFIED]: { symbol: "—", tone: "idle", label: "无实测证据" },
  [CapabilityStatus.VERIFIED]: { symbol: "✓", tone: "ok", label: "已实测验证" },
  [CapabilityStatus.UNSUPPORTED]: { symbol: "✕", tone: "idle", label: "实测不支持" },
  [CapabilityStatus.UNVERIFIED]: { symbol: "?", tone: "warn", label: "未经实测" },
};

export const OUTCOME_STATUS_SEMANTICS: Record<OutcomeStatus, SemanticBadge> = {
  [OutcomeStatus.UNSPECIFIED]: { code: "UNSPECIFIED", label: "未指定", tone: "idle", needsHuman: false },
  [OutcomeStatus.ACCEPTED]: { code: "ACCEPTED", label: "已接受", tone: "ok", needsHuman: false },
  [OutcomeStatus.REJECTED]: { code: "REJECTED", label: "已拒绝", tone: "danger", needsHuman: false },
  [OutcomeStatus.UNKNOWN]: { code: "UNKNOWN", label: "结果未知", tone: "warn", needsHuman: true, dashed: true },
};

export const EVIDENCE_LEVEL_LABELS: Record<EvidenceLevel, string> = {
  [EvidenceLevel.UNSPECIFIED]: "UNSPECIFIED",
  [EvidenceLevel.COMMITTED]: "L1 COMMITTED",
  [EvidenceLevel.PROJECTED]: "L2 PROJECTED",
  [EvidenceLevel.DELIVERED]: "L3 DELIVERED",
  [EvidenceLevel.EFFECT_CONFIRMED]: "L4 EFFECT_CONFIRMED",
};

export const ROOM_RHYTHM_CODES: Record<RoomRhythm, string> = {
  [RoomRhythm.UNSPECIFIED]: "ROOM",
  [RoomRhythm.FREE_FLOOR]: "FREE",
  [RoomRhythm.BLIND_ROUND]: "BLIND",
  [RoomRhythm.MODERATED]: "MOD·W2",
};

/** 覆盖附录 A 全部 34 个 ErrorCode 的中文人话映射（测试强制全覆盖）。 */
export const ERROR_CODE_MESSAGES: Record<ErrorCode, string> = {
  [ErrorCode.UNSPECIFIED]: "未分类错误",
  [ErrorCode.UNSUPPORTED_REQUIRED_FEATURE]: "对端要求了当前版本不支持的必选安全特性",
  [ErrorCode.UNSUPPORTED_FEATURE]: "当前波次或驱动不支持此能力",
  [ErrorCode.INVALID_SCOPE_REF]: "作用域 URI 非法（须带权威段且无 #seq 或查询串）",
  [ErrorCode.INVALID_EVENT_REF]: "事件引用非法（须含有效权威段、seq >= 1 与 32 字节摘要）",
  [ErrorCode.AUTH_DENIED]: "权限不足或跨主体访问被拒绝",
  [ErrorCode.AUTH_EPOCH_STALE]: "授权代次已过期（对端可能已撤权），请刷新状态",
  [ErrorCode.STOP_EPOCH_ACTIVE]: "当前处于 Emergency STOP 停止锁期间，须显式恢复运行后方可操作",
  [ErrorCode.IDEMPOTENCY_CONFLICT]: "幂等键冲突：相同 op_id 但语义意图不一致",
  [ErrorCode.EXPECTED_REV_MISMATCH]: "资源版本号不匹配（已被并发修改），请刷新后重试",
  [ErrorCode.EXPECTED_SEQ_MISMATCH]: "权威流序号不匹配",
  [ErrorCode.NOT_FOUND]: "目标资源不存在或无权查看",
  [ErrorCode.PROJECTION_LAGGING]: "只读投影尚未追齐要求的写后读屏障，请稍后重试",
  [ErrorCode.OUTCOME_UNKNOWN]: "操作结果未知（跨执行边界断连），请先查账，严禁盲目重发",
  [ErrorCode.LOCAL_STATE_LOST]: "节点本机不可重建执行态丢失，已冻结副作用",
  [ErrorCode.RECOVERY_REQUIRED]: "检测到流分叉、截断或旧备回滚，需人工对账恢复",
  [ErrorCode.LOCAL_ADMISSION_CLOSED]: "本地准入闸已关闭，等待恢复对账完成",
  [ErrorCode.ALREADY_COMMITTED]: "盲评本轮首交即定，已提交不可修改",
  [ErrorCode.ROUND_CLOSED]: "盲评当前轮次已关闭",
  [ErrorCode.ROUND_MISMATCH]: "提交轮次与会议室当前轮次不一致",
  [ErrorCode.QUORUM_SHORTFALL]: "盲评承诺人数未达法定人数",
  [ErrorCode.EARLY_REVEAL_DENIED]: "策略不允许提前揭晓（主持人须先提交自身立场）",
  [ErrorCode.FLOOR_NOT_HELD]: "未持有发言令牌",
  [ErrorCode.QUOTA_EXCEEDED]: "超出预算硬顶或唤醒/扇出配额",
  [ErrorCode.GRANT_EPOCH_STALE]: "委托授权代次已过期",
  [ErrorCode.STORAGE_FULL_DISCARD_NEW]: "权威流存储已满，按 DiscardNew 拒绝写入",
  [ErrorCode.ARTIFACT_UNREACHABLE]: "制品字节尚未在节点可达，拒绝推进",
  [ErrorCode.DLP_BLOCKED]: "触发敏感内容防泄漏拦截",
  [ErrorCode.PROFILE_POLICY_VIOLATION]: "违反 Profile 安全策略（如仓库配置试图注入提示词）",
  [ErrorCode.FRAME_TOO_LARGE]: "单帧载荷超过协议上限",
  [ErrorCode.HOME_MOVED]: "目标流 Home 已迁移至新权威节点",
  [ErrorCode.HOME_UNAVAILABLE]: "目标权威 Home 当前不可达",
  [ErrorCode.LOCAL_QUEUED]: "意图已安全落入本机 Outbox，尚未收到 Home 定序回执",
  [ErrorCode.SOVEREIGN_SIGNOFF_REQUIRED]: "命中主权动作，需要前往 TCB 确认页完成人类物理签字",
};

export function describeAgentState(
  runtimeState: RuntimeState,
  blockedKind: BlockedKind,
): SemanticBadge {
  if (runtimeState === RuntimeState.BLOCKED && blockedKind !== BlockedKind.UNSPECIFIED) {
    return BLOCKED_KIND_SEMANTICS[blockedKind];
  }
  return RUNTIME_STATE_SEMANTICS[runtimeState] ?? RUNTIME_STATE_SEMANTICS[RuntimeState.UNSPECIFIED];
}

export function describeErrorCode(code: ErrorCode): string {
  return ERROR_CODE_MESSAGES[code] ?? `错误码 ${code}`;
}

export function isHumanActionBlocked(kind: BlockedKind): boolean {
  return BLOCKED_KIND_SEMANTICS[kind]?.needsHuman === true;
}
