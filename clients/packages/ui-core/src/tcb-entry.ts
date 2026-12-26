// @nerv/ui-core/tcb 物理隔离最小子路径入口（仅暴露 TCB 与 WebAuthn 核验逻辑，绝不导出主控台 Store/偏好/看板）。

export {
  buildDeviceBoundSignCommand,
  buildTcbCardView,
  canOfferSessionOnly,
  detectLocalTrustOnly,
  formatPresenceTier,
  isCrossOwnerSovereignAction,
  TCB_FORBIDDEN_SYMBOLS,
  verifyCardActionDigest,
  type TcbCardView,
} from "./tcb";

export {
  buildSessionOnlyPresenceProof,
  buildWebAuthnChallenge,
  requestWebAuthnPresenceProof,
  type WebAuthnCredentialsProvider,
  type WebAuthnSignRequest,
} from "./webauthn";
