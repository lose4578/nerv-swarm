// 全站唯一操作幂等键、OpResult 三态归约与会话级 OpLedger（对齐 RFC-0003 §5.1）。

import { create } from "@bufbuild/protobuf";
import {
  ErrorCode,
  EvidenceLevel,
  OpKeySchema,
  OutcomeStatus,
  parseNervURI,
  ScopeKind,
  type OpKey,
  type OpResult,
  type StreamKey,
} from "@nerv/sdk-ts";
import { describeErrorCode } from "./semantics";

export type OpLifecycle = "sending" | "accepted" | "rejected" | "unknown" | "pending_card";

export interface OpRecord {
  readonly opKey: OpKey;
  readonly label: string;
  readonly lifecycle: OpLifecycle;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
  readonly result?: OpResult;
  readonly pendingCardId?: string;
  readonly errorMessage?: string;
  readonly evidenceLevel: EvidenceLevel;
  readonly lookupAttempts: number;
}

/** 生成时间有序 UUIDv7 风格操作 ID，用于按钮打开/点击前预生成以保证重复点击幂等。 */
export function generateOpId(): string {
  const bytes = new Uint8Array(16);
  globalThis.crypto.getRandomValues(bytes);
  const now = BigInt(Date.now());
  bytes[0] = Number((now >> 40n) & 0xffn);
  bytes[1] = Number((now >> 32n) & 0xffn);
  bytes[2] = Number((now >> 24n) & 0xffn);
  bytes[3] = Number((now >> 16n) & 0xffn);
  bytes[4] = Number((now >> 8n) & 0xffn);
  bytes[5] = Number(now & 0xffn);
  bytes[6] = (bytes[6] & 0x0f) | 0x70;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;

  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/**
 * R2-P1-01：与 Go pkg/spi/types.go ValidateStableTargetScope 逐字节一致。
 * 校验 OpKey.target_scope 不含易变 home_epoch URI（://）、非法字符（#?空白）或路径穿越段。
 */
export function validateStableTargetScope(targetScope: string): void {
  if (!targetScope) {
    throw new Error("OpKey.target_scope 不能为空");
  }
  if (targetScope.includes("://")) {
    throw new Error(
      `OpKey.target_scope 严禁传入含易变 home_epoch 的 URI：${targetScope}（请使用 stableScopeFromURI）`,
    );
  }
  if (/[#?\s]/.test(targetScope)) {
    throw new Error(`OpKey.target_scope 包含非法字符：${targetScope}`);
  }
  for (const seg of targetScope.split("/")) {
    if (!seg || seg === "." || seg === "..") {
      throw new Error(`OpKey.target_scope 包含空段或路径穿越段：${targetScope}`);
    }
  }
}

/** R2-P1-01：与 Go pkg/spi/types.go StableStreamTargetScope 逐字节一致：<authority_id>/<scope_kind>/<scope_id>。 */
export function stableStreamTargetScope(sk: StreamKey): string {
  if (!sk.authorityId || !sk.scopeId) {
    throw new Error("StreamKey 缺少 authority_id 或 scope_id");
  }
  let kindSlug: string;
  switch (sk.scopeKind) {
    case ScopeKind.SWARM:
      kindSlug = "swarm";
      break;
    case ScopeKind.ROOM:
      kindSlug = "room";
      break;
    case ScopeKind.FORUM_PROJECT:
      kindSlug = "forum_project";
      break;
    case ScopeKind.FORUM_GLOBAL:
      kindSlug = "forum_global";
      break;
    default:
      throw new Error(`未知 scope_kind：${String(sk.scopeKind)}`);
  }
  const stable = `${sk.authorityId}/${kindSlug}/${sk.scopeId}`;
  validateStableTargetScope(stable);
  return stable;
}

/** R2-P1-01：与 Go pkg/spi/types.go StableScopeFromURI 逐字节一致，将 scope_ref/event_ref URI 转为稳定 target_scope。 */
export function stableScopeFromURI(rawURI: string): string {
  const parsed = parseNervURI(rawURI);
  if (!parsed.streamKey) {
    throw new Error(`URI ${rawURI} 不属于流作用域，无法构造流级 target_scope`);
  }
  return stableStreamTargetScope(parsed.streamKey);
}

/** 归一化任意目标作用域为不含 home_epoch 的稳定 OpKey.target_scope（自动转换 board:// / room:// / forum:// URI）。 */
export function normalizeOpTargetScope(raw: string): string {
  const trimmed = (raw || "").trim() || "global";
  const normalized = trimmed.includes("://") ? stableScopeFromURI(trimmed) : trimmed;
  validateStableTargetScope(normalized);
  return normalized;
}

export function createOpKey(params: {
  issuer: string;
  subjectId: string;
  targetScope: string;
  opId?: string;
}): OpKey {
  return create(OpKeySchema, {
    issuer: params.issuer || "web-console",
    subjectId: params.subjectId || "owner-web",
    targetScope: normalizeOpTargetScope(params.targetScope),
    opId: params.opId || generateOpId(),
  });
}

/** 计算四级证据阶梯索引（0..4），供 UI 渲染 COMMITTED▸PROJECTED▸DELIVERED▸EFFECT_CONFIRMED。 */
export function evidenceStepIndex(level: EvidenceLevel): number {
  switch (level) {
    case EvidenceLevel.COMMITTED:
      return 1;
    case EvidenceLevel.PROJECTED:
      return 2;
    case EvidenceLevel.DELIVERED:
      return 3;
    case EvidenceLevel.EFFECT_CONFIRMED:
      return 4;
    default:
      return 0;
  }
}

/** 指数退避查账间隔（1s -> 2s -> 4s -> ... <= 30s），用于 UNKNOWN 状态自动 LookupOperation。 */
export function unknownBackoffMs(attempt: number): number {
  return Math.min(30_000, 1000 * 2 ** Math.max(0, Math.min(attempt, 6)));
}

/**
 * 判断异常是否属于服务端确定性拒绝（而非网络/超时/服务不可达导致的 UNKNOWN）。
 * 对齐 ConnectRPC / gRPC 标准 Code 枚举：
 * 3=InvalidArgument, 5=NotFound, 6=AlreadyExists, 7=PermissionDenied,
 * 8=ResourceExhausted, 9=FailedPrecondition, 11=OutOfRange, 12=Unimplemented, 16=Unauthenticated。
 */
const DETERMINISTIC_RPC_REJECTION_CODES = new Set<number>([3, 5, 6, 7, 8, 9, 11, 12, 16]);

export function isDeterministicRpcRejection(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const code = (err as { code?: unknown }).code;
  return typeof code === "number" && DETERMINISTIC_RPC_REJECTION_CODES.has(code);
}

/** 格式化确定性 RPC 拒绝原因（如 Unimplemented / PermissionDenied / AlreadyExists）。 */
export function formatRpcRejectionMessage(err: unknown): string {
  const code = err && typeof err === "object" ? (err as { code?: unknown }).code : undefined;
  const raw =
    err && typeof err === "object" && typeof (err as { rawMessage?: unknown }).rawMessage === "string"
      ? (err as { rawMessage: string }).rawMessage
      : err instanceof Error
        ? err.message
        : String(err);
  if (code === 12) return `服务端暂不支持该操作 (${raw})`;
  if (code === 7) return `权限被拒绝 (${raw})`;
  if (code === 16) return `未认证 (${raw})`;
  if (code === 6) return `资源或幂等键冲突 (${raw})`;
  if (code === 9) return `前置条件不满足 (${raw})`;
  if (code === 3) return `参数非法 (${raw})`;
  if (code === 5) return `目标不存在 (${raw})`;
  return raw;
}

export function classifyOpOutcome(
  result?: OpResult,
  pendingCardId?: string,
): { lifecycle: OpLifecycle; errorMessage?: string; evidenceLevel: EvidenceLevel } {
  if (pendingCardId) {
    return {
      lifecycle: "pending_card",
      evidenceLevel: result?.receipt?.evidenceLevel ?? EvidenceLevel.COMMITTED,
    };
  }
  if (!result) {
    return {
      lifecycle: "unknown",
      errorMessage: describeErrorCode(ErrorCode.OUTCOME_UNKNOWN),
      evidenceLevel: EvidenceLevel.UNSPECIFIED,
    };
  }
  if (result.status === OutcomeStatus.ACCEPTED) {
    return {
      lifecycle: "accepted",
      evidenceLevel: result.receipt?.evidenceLevel ?? EvidenceLevel.COMMITTED,
    };
  }
  if (result.status === OutcomeStatus.REJECTED) {
    const codeMsg = describeErrorCode(result.errorCode);
    const detail = result.reason ? `${codeMsg}（${result.reason}）` : codeMsg;
    return {
      lifecycle: "rejected",
      errorMessage: detail,
      evidenceLevel: EvidenceLevel.UNSPECIFIED,
    };
  }
  return {
    lifecycle: "unknown",
    errorMessage: result.reason || describeErrorCode(ErrorCode.OUTCOME_UNKNOWN),
    evidenceLevel: EvidenceLevel.UNSPECIFIED,
  };
}

/** 浏览器会话级操作回执账本（内存管理，不涉偏好存储）。 */
export class OpLedger {
  private records: OpRecord[] = [];
  private readonly maxEntries: number;
  private readonly listeners = new Set<(rec: OpRecord) => void>();

  constructor(maxEntries = 100) {
    this.maxEntries = maxEntries;
  }

  subscribe(listener: (rec: OpRecord) => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  private emit(rec: OpRecord): void {
    for (const fn of this.listeners) fn(rec);
  }

  list(): readonly OpRecord[] {
    return this.records;
  }

  get(opId: string): OpRecord | undefined {
    return this.records.find((r) => r.opKey.opId === opId);
  }

  begin(opKey: OpKey, label: string, nowMs = Date.now()): OpRecord {
    const existing = this.get(opKey.opId);
    if (existing) return existing;
    const rec: OpRecord = {
      opKey,
      label,
      lifecycle: "sending",
      createdAtMs: nowMs,
      updatedAtMs: nowMs,
      evidenceLevel: EvidenceLevel.UNSPECIFIED,
      lookupAttempts: 0,
    };
    this.records = [rec, ...this.records].slice(0, this.maxEntries);
    return rec;
  }

  settle(
    opId: string,
    result?: OpResult,
    pendingCardId?: string,
    nowMs = Date.now(),
  ): OpRecord | undefined {
    const idx = this.records.findIndex((r) => r.opKey.opId === opId);
    if (idx < 0) return undefined;
    const prev = this.records[idx];
    const classified = classifyOpOutcome(result, pendingCardId);
    const next: OpRecord = {
      ...prev,
      lifecycle: classified.lifecycle,
      result: result ?? prev.result,
      pendingCardId: pendingCardId ?? prev.pendingCardId,
      errorMessage: classified.errorMessage,
      evidenceLevel: classified.evidenceLevel,
      updatedAtMs: nowMs,
      lookupAttempts:
        classified.lifecycle === "unknown" ? prev.lookupAttempts + 1 : prev.lookupAttempts,
    };
    const copy = this.records.slice();
    copy[idx] = next;
    this.records = copy;
    this.emit(next);
    return next;
  }

  markDeterministicRejection(opId: string, err: unknown, nowMs = Date.now()): OpRecord | undefined {
    const idx = this.records.findIndex((r) => r.opKey.opId === opId);
    if (idx < 0) return undefined;
    const prev = this.records[idx];
    const next: OpRecord = {
      ...prev,
      lifecycle: "rejected",
      errorMessage: formatRpcRejectionMessage(err),
      evidenceLevel: EvidenceLevel.UNSPECIFIED,
      updatedAtMs: nowMs,
    };
    const copy = this.records.slice();
    copy[idx] = next;
    this.records = copy;
    this.emit(next);
    return next;
  }

  markNetworkUnknown(opId: string, err: unknown, nowMs = Date.now()): OpRecord | undefined {
    const idx = this.records.findIndex((r) => r.opKey.opId === opId);
    if (idx < 0) return undefined;
    const prev = this.records[idx];
    const next: OpRecord = {
      ...prev,
      lifecycle: "unknown",
      errorMessage: err instanceof Error ? `网络异常（结果未知）：${err.message}` : "网络异常（结果未知）",
      updatedAtMs: nowMs,
      lookupAttempts: prev.lookupAttempts + 1,
    };
    const copy = this.records.slice();
    copy[idx] = next;
    this.records = copy;
    this.emit(next);
    return next;
  }
}
