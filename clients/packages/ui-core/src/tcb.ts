import {
  bytesEqual,
  bytesToHex,
  computeActionDigest,
  PresenceTier,
  SovereignActionClass,
  type PendingConfirmationCard,
  type PermissionOption,
  type RenderedParamLine,
} from "@nerv/sdk-ts";

/** TCB 确认页永久禁止消费的偏好、展示元数据与非安全 DOM 标识清单（供静态/运行时审计）。 */
export const TCB_FORBIDDEN_SYMBOLS = [
  "UserPreferenceDoc",
  "PreferenceService",
  "GetUserPreferenceDoc",
  "PutUserPreferenceDoc",
  "displayMeta",
  "display_meta",
  "displayTitle",
  "display_title",
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
] as const;

/** TCB 确认页严格白名单视图模型：仅包含后端签名绑定的规范字段，绝不吸收任何偏好或展示元数据。 */
export interface TcbCardView {
  readonly cardId: string;
  readonly cardRev: bigint;
  readonly authorityId: string;
  readonly authorityName: string;
  readonly shortCode: string;
  readonly actionType: string;
  readonly actionDigestHex: string;
  readonly resourceRev: bigint;
  readonly policyRev: bigint;
  readonly pairingEpoch: bigint;
  readonly requiredPresence: PresenceTier;
  readonly localTrustOnly: boolean;
  readonly crossOwner: boolean;
  readonly allowSessionOnly: boolean;
  readonly renderedParams: readonly RenderedParamLine[];
  readonly options: readonly PermissionOption[];
  readonly requiredSigners: readonly string[];
  readonly expiresAtIso: string;
  /** 仅允许在默认折叠区展示，严禁参与签名或作为决策主文。 */
  readonly unsignedOperatorSummary: string;
  /** 异机 DEVICE_BOUND 签字引导命令（仅含权威名与卡 ID，严禁包含任何 URL）。 */
  readonly deviceBoundCommand: string;
}

/**
 * 判断当前确认页是否处于 LOCAL_TRUST_ONLY（非公信源或同机 localhost）环境。
 * 只要服务端标记 localTrustOnly，或浏览器源为 http / localhost / 127.0.0.1 / [::1]，即强制标红。
 */
export function detectLocalTrustOnly(origin: string, serverLocalTrustOnly = false): boolean {
  if (serverLocalTrustOnly) return true;
  if (!origin) return true;
  let parsed: URL;
  try {
    parsed = new URL(origin);
  } catch {
    return true;
  }
  if (parsed.protocol !== "https:") {
    return true;
  }
  const host = parsed.hostname.toLowerCase();
  return (
    host === "localhost" ||
    host === "127.0.0.1" ||
    host === "::1" ||
    host === "[::1]" ||
    host.endsWith(".localhost")
  );
}

/** 判断卡片是否属于跨 Owner / 跨组织主权动作（此类动作永久禁止 SESSION_ONLY 降级）。 */
export function isCrossOwnerSovereignAction(card: PendingConfirmationCard): boolean {
  if (card.sovereignClass === SovereignActionClass.ACCEPT_FEDERATION) {
    return true;
  }
  if (card.sovereignClass === SovereignActionClass.RELAX_GOVERNANCE_OR_CROSS_OWNER) {
    return true;
  }
  if (card.requiredSigners.length > 1) {
    return true;
  }
  return false;
}

/**
 * 判定 TCB 确认页是否允许渲染 SESSION_ONLY 按钮。
 * 红线：跨 Owner 动作永久返回 false；仅同主权且后端显式下发 requiredPresence === SESSION_ONLY 时返回 true。
 */
export function canOfferSessionOnly(card: PendingConfirmationCard): boolean {
  if (isCrossOwnerSovereignAction(card)) {
    return false;
  }
  return card.requiredPresence === PresenceTier.SESSION_ONLY;
}

function quoteCliArg(val: string): string {
  return /[\s"'\\]/.test(val) ? JSON.stringify(val) : val;
}

/**
 * 生成异机 DEVICE_BOUND 签字引导命令（严格对齐 clients/cli-tui/cmd_security.go runDeviceSign）：
 * 仅印权威名与卡 ID，绝不印 URL；含空白字符的权威名自动加引号确保命令行可直接执行。
 */
export function buildDeviceBoundSignCommand(
  card: Pick<PendingConfirmationCard, "cardId" | "authorityName" | "authorityId">,
): string {
  const authority = (card.authorityName || card.authorityId || "unknown-authority").trim();
  return `nervctl device sign --authority ${quoteCliArg(authority)} --card ${quoteCliArg(card.cardId)}`;
}

/**
 * 构造 TCB 确认页纯白名单视图模型。
 * 强制校验关键规范字段非空，并隔离未签名 Operator 附注。
 */
export function buildTcbCardView(card: PendingConfirmationCard, origin: string): TcbCardView {
  if (!card.cardId) {
    throw new Error("待确认卡片缺少 card_id");
  }
  if (card.actionDigest.length !== 32) {
    throw new Error(`待确认卡片 action_digest 长度非法：期望 32 字节，实际 ${card.actionDigest.length}`);
  }
  const localTrustOnly = detectLocalTrustOnly(origin, card.localTrustOnly);
  const crossOwner = isCrossOwnerSovereignAction(card);
  const allowSessionOnly = canOfferSessionOnly(card);

  const expiresAtIso = card.expiresAt
    ? new Date(Number(card.expiresAt.seconds) * 1000).toISOString()
    : "";

  return Object.freeze({
    cardId: card.cardId,
    cardRev: card.cardRev,
    authorityId: card.authorityId,
    authorityName: card.authorityName || card.authorityId,
    shortCode: card.shortCode,
    actionType: card.actionType,
    actionDigestHex: bytesToHex(card.actionDigest),
    resourceRev: card.resourceRev,
    policyRev: card.policyRev,
    pairingEpoch: card.pairingEpoch,
    requiredPresence: card.requiredPresence,
    localTrustOnly,
    crossOwner,
    allowSessionOnly,
    renderedParams: card.renderedParams.slice(),
    options: card.options.slice(),
    requiredSigners: card.requiredSigners.slice(),
    expiresAtIso,
    unsignedOperatorSummary: card.operatorSummaryUnsigned,
    deviceBoundCommand: buildDeviceBoundSignCommand(card),
  });
}

/** 客户端重算 action_digest 并以常量时间比对卡片携带的 action_digest，防中间态篡改。 */
export async function verifyCardActionDigest(
  card: PendingConfirmationCard,
  canonicalTypedParams: Uint8Array,
): Promise<boolean> {
  if (!card.expiresAt) {
    throw new Error("卡片缺少 expires_at，无法重算 action_digest");
  }
  const expiresAtUnixNs =
    card.expiresAt.seconds * 1_000_000_000n + BigInt(card.expiresAt.nanos);
  const expected = await computeActionDigest(
    card.actionType,
    canonicalTypedParams,
    card.resourceRev,
    card.policyRev,
    card.nonce,
    expiresAtUnixNs,
  );
  return bytesEqual(expected, card.actionDigest);
}

/** 格式化在场等级展示标签。 */
export function formatPresenceTier(tier: PresenceTier): string {
  switch (tier) {
    case PresenceTier.VERIFIED:
      return "VERIFIED（WebAuthn 物理在场）";
    case PresenceTier.DEVICE_BOUND:
      return "DEVICE_BOUND（已登记独立设备签字）";
    case PresenceTier.SESSION_ONLY:
      return "SESSION_ONLY（仅本机会话 · LOCAL_TRUST_ONLY）";
    default:
      return "UNSPECIFIED";
  }
}
