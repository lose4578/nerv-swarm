import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  PresenceProofSchema,
  PresenceTier,
  type PendingConfirmationCard,
  type PresenceProof,
} from "@nerv/sdk-ts";
import { canOfferSessionOnly, detectLocalTrustOnly } from "./tcb";

/** 最小化的 WebAuthn Credentials 注入接口，便于浏览器运行与 Node 单测。 */
export interface WebAuthnCredentialsProvider {
  get(options?: CredentialRequestOptions): Promise<Credential | null>;
}

export interface WebAuthnSignRequest {
  readonly card: PendingConfirmationCard;
  readonly origin: string;
  readonly rpId?: string;
  readonly allowCredentialIds?: readonly Uint8Array[];
  readonly timeoutMs?: number;
  readonly credentials?: WebAuthnCredentialsProvider;
  /** 允许在受控开发/测试环境显式放行非 HTTPS 源；生产 TCB 默认必须为 true。 */
  readonly enforceVerifiedHttpsOrigin?: boolean;
}

/**
 * S2-P1-03：构造与 Go internal/policy/presence/presence.go:80-84 PresenceSignPayload 逐字节一致的 WebAuthn 挑战：
 * 原始拼接 action_digest (32B) || challenge_nonce (16B+)（标准 16B nonce 下精确为 48 字节，不再二次 SHA-256）。
 */
export async function buildWebAuthnChallenge(
  nonce: Uint8Array,
  actionDigest: Uint8Array,
): Promise<Uint8Array<ArrayBuffer>> {
  if (nonce.length === 0 || actionDigest.length !== 32) {
    throw new Error("WebAuthn 挑战构造失败：nonce 不能为空且 action_digest 必须为 32 字节");
  }
  const combined = new Uint8Array(new ArrayBuffer(actionDigest.length + nonce.length));
  combined.set(actionDigest, 0);
  combined.set(nonce, actionDigest.length);
  return combined;
}

/**
 * 调用浏览器 WebAuthn (`navigator.credentials.get`) 生成 VERIFIED 物理在场证明。
 * 强制要求 userVerification: "required"，并在非公信 HTTPS 源上直接报错拒绝（绝不静默降级）。
 */
export async function requestWebAuthnPresenceProof(
  req: WebAuthnSignRequest,
): Promise<PresenceProof> {
  const { card, origin } = req;
  if (req.enforceVerifiedHttpsOrigin !== false && detectLocalTrustOnly(origin, false)) {
    throw new Error(
      "当前源为 LOCAL_TRUST_ONLY（非公信 HTTPS 源），无法签发 VERIFIED WebAuthn 证明；请改用公信 HTTPS 源或异机 nervctl device sign (DEVICE_BOUND)",
    );
  }

  const provider =
    req.credentials ??
    (typeof globalThis.navigator !== "undefined" ? globalThis.navigator.credentials : undefined);
  if (!provider || typeof provider.get !== "function") {
    throw new Error("当前环境不支持 WebAuthn (navigator.credentials.get)");
  }

  const challenge = await buildWebAuthnChallenge(card.nonce, card.actionDigest);
  const rpId = req.rpId ?? new URL(origin).hostname;

  const publicKey: PublicKeyCredentialRequestOptions = {
    challenge,
    rpId,
    userVerification: "required",
    timeout: req.timeoutMs ?? 60_000,
    allowCredentials: req.allowCredentialIds?.map((id) => ({
      type: "public-key",
      id: new Uint8Array(id),
    })),
  };

  const credential = await provider.get({ publicKey });
  if (!credential) {
    throw new Error("WebAuthn 认证已取消或未返回凭据");
  }

  const assertion = (credential as PublicKeyCredential).response as
    | AuthenticatorAssertionResponse
    | undefined;
  if (
    !assertion ||
    !(assertion.clientDataJSON instanceof ArrayBuffer) ||
    !(assertion.authenticatorData instanceof ArrayBuffer) ||
    !(assertion.signature instanceof ArrayBuffer)
  ) {
    throw new Error("WebAuthn 返回结果缺少合法的 AuthenticatorAssertionResponse 字段");
  }

  return create(PresenceProofSchema, {
    tier: PresenceTier.VERIFIED,
    challengeNonce: card.nonce.slice(),
    actionDigest: card.actionDigest.slice(),
    webauthnClientDataJson: new Uint8Array(assertion.clientDataJSON),
    webauthnAuthenticatorData: new Uint8Array(assertion.authenticatorData),
    webauthnSignature: new Uint8Array(assertion.signature),
    webauthnOrigin: origin,
    signedAt: nowTimestamp(),
  });
}

/**
 * 构造同主权显式放宽的 SESSION_ONLY 证明。
 * 跨 Owner 动作或后端未放宽至 SESSION_ONLY 时直接抛错拒绝。
 */
export function buildSessionOnlyPresenceProof(
  card: PendingConfirmationCard,
  sessionTokenId: string,
): PresenceProof {
  if (!canOfferSessionOnly(card)) {
    throw new Error("安全红线阻断：跨 Owner 或高保障动作严禁降级为 SESSION_ONLY");
  }
  if (!sessionTokenId) {
    throw new Error("SESSION_ONLY 证明必须提供 sessionTokenId");
  }
  return create(PresenceProofSchema, {
    tier: PresenceTier.SESSION_ONLY,
    challengeNonce: card.nonce.slice(),
    actionDigest: card.actionDigest.slice(),
    sessionTokenId,
    signedAt: nowTimestamp(),
  });
}

function nowTimestamp() {
  const ms = Date.now();
  return create(TimestampSchema, {
    seconds: BigInt(Math.floor(ms / 1000)),
    nanos: (ms % 1000) * 1_000_000,
  });
}
