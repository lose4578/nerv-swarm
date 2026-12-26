import {
  ErrorCode,
  PrincipalKind,
  type CanonicalEnvelope,
  type EventRef,
  type Principal,
  type StreamKey,
} from "./gen/nerv/v1/envelope_pb";
import { NervURIError, validateStreamKey } from "./uri";

const DOMAIN_INTENT_V1 = "nerv.intent.v1\x00";
const DOMAIN_GENESIS_V1 = "nerv.genesis.v1\x00";
const DOMAIN_EVENT_V1 = "nerv.event.v1\x00";
const DOMAIN_ACTION_V1 = "nerv.action.v1\x00";
const DOMAIN_COMMIT_V1 = "nerv.blind_commit.v1\x00";

const textEncoder = new TextEncoder();

/**
 * 确定性规范编码缓冲器（大端定长前缀编码），与 Go pkg/spi/digest.go 逐字节一致。
 * 严禁依赖 Protobuf 二进制序列化布局计算密码学摘要。
 */
class CanonicalWriter {
  private readonly chunks: Uint8Array[] = [];
  private totalLen = 0;

  writeRaw(bytes: Uint8Array): void {
    if (bytes.length === 0) return;
    this.chunks.push(bytes);
    this.totalLen += bytes.length;
  }

  writeByte(b: number): void {
    this.writeRaw(Uint8Array.of(b & 0xff));
  }

  writeUint32(v: number): void {
    const buf = new Uint8Array(4);
    new DataView(buf.buffer).setUint32(0, v >>> 0, false);
    this.writeRaw(buf);
  }

  writeUint64(v: bigint): void {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigUint64(0, BigInt.asUintN(64, v), false);
    this.writeRaw(buf);
  }

  writeInt64(v: bigint): void {
    const buf = new Uint8Array(8);
    new DataView(buf.buffer).setBigInt64(0, BigInt.asIntN(64, v), false);
    this.writeRaw(buf);
  }

  writeBytes(b: Uint8Array): void {
    this.writeUint32(b.length);
    this.writeRaw(b);
  }

  writeString(s: string): void {
    const encoded = textEncoder.encode(s);
    this.writeUint32(encoded.length);
    this.writeRaw(encoded);
  }

  writeStrings(ss: readonly string[]): void {
    this.writeUint32(ss.length);
    for (const s of ss) {
      this.writeString(s);
    }
  }

  /** 按 UTF-8 原始字节序排序，与 Go slices.Sort([]string) 逐字节一致。 */
  writeSortedStrings(ss: readonly string[]): void {
    const sorted = ss.slice().sort(compareUtf8);
    this.writeStrings(sorted);
  }

  writeStreamKey(sk?: StreamKey): void {
    if (!sk) {
      this.writeByte(0);
      return;
    }
    this.writeByte(1);
    this.writeString(sk.authorityId);
    this.writeUint32(sk.scopeKind);
    this.writeString(sk.scopeId);
    this.writeUint64(sk.homeEpoch);
  }

  writeEventRef(ref?: EventRef): void {
    if (!ref) {
      this.writeByte(0);
      return;
    }
    this.writeByte(1);
    this.writeStreamKey(ref.streamKey);
    this.writeUint64(ref.seq);
    this.writeBytes(ref.eventDigest);
  }

  writeEventRefs(refs: readonly EventRef[]): void {
    this.writeUint32(refs.length);
    for (const r of refs) {
      this.writeEventRef(r);
    }
  }

  writePrincipal(p?: Principal): void {
    if (!p) {
      this.writeByte(0);
      return;
    }
    this.writeByte(1);
    this.writeString(p.issuer);
    this.writeString(p.subjectId);
    this.writeUint32(p.kind);
    this.writeString(p.ownerId);
    this.writeString(p.nodeId);
    this.writeString(p.instanceId);
    this.writeUint64(p.runEpoch);
    this.writeString(p.delegationId);
  }

  async sha256(): Promise<Uint8Array> {
    const merged = new Uint8Array(this.totalLen);
    let offset = 0;
    for (const chunk of this.chunks) {
      merged.set(chunk, offset);
      offset += chunk.length;
    }
    const digest = await globalThis.crypto.subtle.digest("SHA-256", merged);
    return new Uint8Array(digest);
  }
}

function compareUtf8(a: string, b: string): number {
  const ab = textEncoder.encode(a);
  const bb = textEncoder.encode(b);
  const len = Math.min(ab.length, bb.length);
  for (let i = 0; i < len; i++) {
    if (ab[i] !== bb[i]) {
      return ab[i] - bb[i];
    }
  }
  return ab.length - bb.length;
}

function validatePrincipal(p?: Principal): asserts p is Principal {
  if (!p) {
    throw new NervURIError(ErrorCode.AUTH_DENIED, "principal 不能为空");
  }
  if (!p.issuer || !p.subjectId || !p.ownerId) {
    throw new NervURIError(
      ErrorCode.AUTH_DENIED,
      "principal 必须包含 issuer、subject_id 与 owner_id",
    );
  }
  if (p.kind === PrincipalKind.UNSPECIFIED) {
    throw new NervURIError(ErrorCode.AUTH_DENIED, "principal.kind 未指定");
  }
}

function streamKeysEqual(a?: StreamKey, b?: StreamKey): boolean {
  if (!a || !b) return false;
  return (
    a.authorityId === b.authorityId &&
    a.scopeKind === b.scopeKind &&
    a.scopeId === b.scopeId &&
    a.homeEpoch === b.homeEpoch
  );
}

/** 校验因果引用 EventRef 合法性（非空、合法 StreamKey、seq >= 1、32 字节 event_digest）。 */
export function validateEventRef(ref?: EventRef): asserts ref is EventRef {
  if (!ref) {
    throw new NervURIError(ErrorCode.INVALID_EVENT_REF, "event_ref 不能为空");
  }
  try {
    validateStreamKey(ref.streamKey);
  } catch (err) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      err instanceof Error ? err.message : String(err),
    );
  }
  if (ref.seq === 0n) {
    throw new NervURIError(ErrorCode.INVALID_EVENT_REF, "event_ref.seq 必须 >= 1");
  }
  if (ref.eventDigest.length !== 32) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `event_ref.event_digest 必须为 32 字节 SHA-256，实际为 ${ref.eventDigest.length}`,
    );
  }
}

function validateCausalRefs(parents: readonly EventRef[], basis: readonly EventRef[]): void {
  for (let i = 0; i < parents.length; i++) {
    try {
      validateEventRef(parents[i]);
    } catch (err) {
      throw new NervURIError(
        ErrorCode.INVALID_EVENT_REF,
        `parents[${i}] 非法: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }
  for (let i = 0; i < basis.length; i++) {
    try {
      validateEventRef(basis[i]);
    } catch (err) {
      throw new NervURIError(
        ErrorCode.INVALID_EVENT_REF,
        `basis[${i}] 非法: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }
}

/**
 * 计算覆盖全部规范语义字段的 SHA-256 意图摘要（与 Go spi.ComputeIntentDigest 逐字节一致）。
 * 严格排除 meta、trace_id/span_id、proof_kind/proof_bytes 及定序输出（ref/resolved_mentions/membership_rev）。
 */
export async function computeIntentDigest(env?: CanonicalEnvelope): Promise<Uint8Array> {
  if (!env) {
    throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, "envelope 不能为空");
  }
  if (!env.protocolVersion || !env.payloadType) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      "envelope 必须指定 protocol_version 与 payload_type",
    );
  }
  validateStreamKey(env.targetStream);
  if (!env.authorityId || env.authorityId !== env.targetStream.authorityId) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      "authority_id 必须非空且与 target_stream.authority_id 一致",
    );
  }
  validatePrincipal(env.principal);
  validateCausalRefs(env.parents, env.basis);

  const w = new CanonicalWriter();
  w.writeRaw(textEncoder.encode(DOMAIN_INTENT_V1));
  w.writeString(env.protocolVersion);
  w.writeSortedStrings(env.requiredFeatures);
  w.writeStreamKey(env.targetStream);
  if (env.expectedResourceRev !== undefined) {
    w.writeByte(1);
    w.writeUint64(env.expectedResourceRev);
  } else {
    w.writeByte(0);
  }
  w.writeEventRefs(env.parents);
  w.writeEventRefs(env.basis);
  w.writePrincipal(env.principal);
  w.writeString(env.authorityId);
  w.writeUint64(env.authEpoch);
  w.writeString(env.subjectSubpath);
  w.writeString(env.from);
  w.writeString(env.to);
  w.writeString(env.channel);
  w.writeSortedStrings(env.explicitMentions);
  w.writeStrings(env.refUris);
  w.writeString(env.payloadType);
  w.writeBytes(env.payload);
  return w.sha256();
}

/** 计算权威流创世前驱摘要：SHA-256("nerv.genesis.v1\x00" || canonical(StreamKey))。 */
export async function genesisDigest(sk?: StreamKey): Promise<Uint8Array> {
  validateStreamKey(sk);
  const w = new CanonicalWriter();
  w.writeRaw(textEncoder.encode(DOMAIN_GENESIS_V1));
  w.writeStreamKey(sk);
  return w.sha256();
}

/** 计算链式权威事件摘要：SHA-256(prev_digest || "nerv.event.v1\x00" || canonical(decided_event))。 */
export async function computeEventDigest(
  prevDigest: Uint8Array,
  env?: CanonicalEnvelope,
): Promise<Uint8Array> {
  if (prevDigest.length !== 32) {
    throw new NervURIError(
      ErrorCode.RECOVERY_REQUIRED,
      `prev_digest 长度必须为 32 字节，实际为 ${prevDigest.length}`,
    );
  }
  if (!env || !env.ref || env.ref.seq === 0n) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      "已决事件必须携带合法的 ref(stream_key, seq >= 1)",
    );
  }
  try {
    validateStreamKey(env.ref.streamKey);
  } catch (err) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      err instanceof Error ? err.message : String(err),
    );
  }
  if (env.targetStream && !streamKeysEqual(env.targetStream, env.ref.streamKey)) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      "ref.stream_key 必须与 target_stream 完全一致",
    );
  }
  if (!env.authorityId || env.authorityId !== env.ref.streamKey.authorityId) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      "authority_id 必须与 ref.stream_key.authority_id 一致",
    );
  }
  validateCausalRefs(env.parents, env.basis);

  const w = new CanonicalWriter();
  w.writeRaw(prevDigest);
  w.writeRaw(textEncoder.encode(DOMAIN_EVENT_V1));
  w.writeStreamKey(env.ref.streamKey);
  w.writeUint64(env.ref.seq);
  w.writeString(env.protocolVersion);
  w.writeSortedStrings(env.requiredFeatures);
  w.writeString(env.opId);
  w.writeBytes(env.intentDigest);
  if (env.expectedResourceRev !== undefined) {
    w.writeByte(1);
    w.writeUint64(env.expectedResourceRev);
  } else {
    w.writeByte(0);
  }
  w.writeEventRefs(env.parents);
  w.writeEventRefs(env.basis);
  w.writePrincipal(env.principal);
  w.writeString(env.authorityId);
  w.writeUint64(env.authEpoch);
  w.writeString(env.subjectSubpath);
  w.writeString(env.from);
  w.writeString(env.to);
  w.writeString(env.channel);
  w.writeSortedStrings(env.explicitMentions);
  w.writeSortedStrings(env.resolvedMentions);
  w.writeUint64(env.membershipRev);
  w.writeStrings(env.refUris);
  w.writeString(env.payloadType);
  w.writeBytes(env.payload);
  return w.sha256();
}

/** 逐条校验权威事件链，捕获截断、中段篡改与同长分叉。 */
export async function verifyEventChain(
  startPrevDigest: Uint8Array,
  expectedFirstSeq: bigint,
  events: readonly CanonicalEnvelope[],
): Promise<Uint8Array> {
  if (startPrevDigest.length !== 32) {
    throw new NervURIError(ErrorCode.RECOVERY_REQUIRED, "起始前驱摘要长度非法");
  }
  let prev: Uint8Array = startPrevDigest.slice();
  let wantSeq = expectedFirstSeq;
  for (const ev of events) {
    if (!ev || !ev.ref) {
      throw new NervURIError(ErrorCode.RECOVERY_REQUIRED, "事件链中存在空事件或空 EventRef");
    }
    if (ev.ref.seq !== wantSeq) {
      throw new NervURIError(
        ErrorCode.RECOVERY_REQUIRED,
        `事件链序号不连续：期望 ${wantSeq.toString()}，实际 ${ev.ref.seq.toString()}`,
      );
    }
    const got = await computeEventDigest(prev, ev);
    if (!bytesEqual(got, ev.ref.eventDigest)) {
      throw new NervURIError(
        ErrorCode.RECOVERY_REQUIRED,
        `事件 #${wantSeq.toString()} 链式 event_digest 校验失败，疑似截断或篡改`,
      );
    }
    prev = got;
    wantSeq += 1n;
  }
  return prev;
}

/** 计算盲评加盐承诺（要求 salt >= 16 字节，与 Go spi.ComputeBlindCommitment 逐字节一致）。 */
export async function computeBlindCommitment(
  salt: Uint8Array,
  canonicalBodyOrArtifactRef: Uint8Array,
): Promise<Uint8Array> {
  if (salt.length < 16) {
    throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, "盲评 salt 长度不足 16 字节");
  }
  if (canonicalBodyOrArtifactRef.length === 0) {
    throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, "盲评提交载荷不能为空");
  }
  const w = new CanonicalWriter();
  w.writeRaw(textEncoder.encode(DOMAIN_COMMIT_V1));
  w.writeBytes(salt);
  w.writeBytes(canonicalBodyOrArtifactRef);
  return w.sha256();
}

/**
 * 计算主权确认卡签字绑定的 action_digest（与 Go spi.ComputeActionDigest 逐字节一致）。
 * 严格排除非签名 Operator 附注。
 */
export async function computeActionDigest(
  actionType: string,
  canonicalTypedParams: Uint8Array,
  resourceRev: bigint,
  policyRev: bigint,
  nonce: Uint8Array,
  expiresAtUnixNs: bigint,
): Promise<Uint8Array> {
  if (!actionType || nonce.length === 0) {
    throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, "actionType 与 nonce 均不能为空");
  }
  const w = new CanonicalWriter();
  w.writeRaw(textEncoder.encode(DOMAIN_ACTION_V1));
  w.writeString(actionType);
  w.writeBytes(canonicalTypedParams);
  w.writeUint64(resourceRev);
  w.writeUint64(policyRev);
  w.writeBytes(nonce);
  w.writeInt64(expiresAtUnixNs);
  return w.sha256();
}

export function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

export function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 !== 0) {
    throw new Error(`非法十六进制长度：${hex.length}`);
  }
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    const byte = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    if (Number.isNaN(byte)) {
      throw new Error(`非法十六进制字符位置：${i * 2}`);
    }
    out[i] = byte;
  }
  return out;
}

export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a[i] ^ b[i];
  }
  return diff === 0;
}
