import { create } from "@bufbuild/protobuf";
import {
  ErrorCode,
  ScopeKind,
  StreamKeySchema,
  type EventRef,
  type StreamKey,
} from "./gen/nerv/v1/envelope_pb";

/** 合法的路径段规范 URI 协议头（严禁 dm:// 或 local-private 进入外部引用命名空间）。 */
export type URIScheme = "board" | "room" | "forum" | "artifact";

/** 经严格校验的路径段规范 URI（支持 scope_ref、event_ref 与位置无关 artifact://）。 */
export interface ParsedURI {
  raw: string;
  scheme: URIScheme;
  streamKey?: StreamKey;
  hasSeq: boolean;
  seq: bigint;
  sha256: string;
}

/** 携带规范 ErrorCode 的 URI 校验错误。 */
export class NervURIError extends Error {
  readonly code: ErrorCode;

  constructor(code: ErrorCode, message: string) {
    super(message);
    this.name = "NervURIError";
    this.code = code;
  }
}

const MAX_UINT64 = (1n << 64n) - 1n;

export function isScopeRef(u: ParsedURI): boolean {
  return u.streamKey !== undefined && !u.hasSeq;
}

export function isEventRef(u: ParsedURI): boolean {
  return u.streamKey !== undefined && u.hasSeq;
}

export function isArtifact(u: ParsedURI): boolean {
  return u.scheme === "artifact" && u.sha256 !== "";
}

/** 严格校验 StreamKey 规范合法性（与 Go pkg/spi/types.go ValidateStreamKey 一致）。 */
export function validateStreamKey(sk?: StreamKey): asserts sk is StreamKey {
  if (!sk) {
    throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, "stream_key 不能为空");
  }
  if (!isValidSegment(sk.authorityId) || sk.homeEpoch === 0n) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      "stream_key 缺少合法 authority_id 或 home_epoch",
    );
  }
  switch (sk.scopeKind) {
    case ScopeKind.SWARM:
    case ScopeKind.ROOM:
    case ScopeKind.FORUM_PROJECT:
      if (!isValidSegment(sk.scopeId)) {
        throw new NervURIError(
          ErrorCode.INVALID_SCOPE_REF,
          `stream_key 缺少合法 scope_id：${JSON.stringify(sk.scopeId)}`,
        );
      }
      return;
    case ScopeKind.FORUM_GLOBAL:
      if (sk.scopeId !== "global") {
        throw new NervURIError(
          ErrorCode.INVALID_SCOPE_REF,
          `FORUM_GLOBAL 的 scope_id 必须严格为 global，实际为 ${JSON.stringify(sk.scopeId)}`,
        );
      }
      return;
    default:
      throw new NervURIError(
        ErrorCode.INVALID_SCOPE_REF,
        `未知 scope_kind：${String(sk.scopeKind)}`,
      );
  }
}

/**
 * 解析任意合法规范路径段 URI（与 Go pkg/spi/types.go ParseRefURI 逐条等价）。
 * board://、room://、forum:// 强制带权威段，artifact:// 强制无位置前缀，严禁 #seq 与查询串。
 */
export function parseNervURI(raw: string): ParsedURI {
  if (raw === "") {
    throw new NervURIError(ErrorCode.INVALID_EVENT_REF, "URI 不能为空");
  }
  if (raw.includes("#")) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `严禁使用 #seq 或任何 URL fragment：${JSON.stringify(raw)}`,
    );
  }
  if (raw.includes("?")) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `规范 URI 严禁携带查询参数：${JSON.stringify(raw)}`,
    );
  }

  const sepIdx = raw.indexOf("://");
  if (sepIdx <= 0) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `URI 缺少合法协议头：${JSON.stringify(raw)}`,
    );
  }
  const schemeRaw = raw.slice(0, sepIdx);
  const rest = raw.slice(sepIdx + 3);
  if (rest === "") {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `URI 缺少合法协议头：${JSON.stringify(raw)}`,
    );
  }

  switch (schemeRaw) {
    case "artifact":
      return parseArtifactBody(raw, rest);
    case "board":
    case "room":
    case "forum":
      return parseStreamBody(raw, schemeRaw, rest);
    default:
      throw new NervURIError(
        ErrorCode.INVALID_SCOPE_REF,
        `不支持或禁止外部引用的 URI 协议：${JSON.stringify(schemeRaw)}`,
      );
  }
}

/** parseNervURI 的别名，与 Go ParseRefURI 命名对齐。 */
export const parseRefURI = parseNervURI;

/** 严格解析作用域根 URI（board:// / room:// / forum://，强制带权威段且不得带 /<seq>）。 */
export function parseScopeRef(raw: string): ParsedURI {
  let u: ParsedURI;
  try {
    u = parseNervURI(raw);
  } catch (err) {
    if (err instanceof NervURIError && err.code === ErrorCode.INVALID_EVENT_REF) {
      throw new NervURIError(ErrorCode.INVALID_SCOPE_REF, err.message);
    }
    throw err;
  }
  if (!isScopeRef(u)) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `期望作用域根 scope_ref，实际收到：${JSON.stringify(raw)}`,
    );
  }
  return u;
}

/** 严格解析单条事件 URI（board:// / room:// / forum://，强制带权威段与 /<seq>）。 */
export function parseEventRefURI(raw: string): ParsedURI {
  let u: ParsedURI;
  try {
    u = parseNervURI(raw);
  } catch (err) {
    if (err instanceof NervURIError) {
      throw new NervURIError(ErrorCode.INVALID_EVENT_REF, err.message);
    }
    throw err;
  }
  if (!isEventRef(u)) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `期望事件引用 event_ref（含 /<seq>），实际收到：${JSON.stringify(raw)}`,
    );
  }
  return u;
}

/** 严格解析位置无关的制品引用（artifact://<64位小写hex>）。 */
export function parseArtifactURI(raw: string): ParsedURI {
  let u: ParsedURI;
  try {
    u = parseNervURI(raw);
  } catch (err) {
    if (err instanceof NervURIError) {
      throw new NervURIError(ErrorCode.INVALID_EVENT_REF, err.message);
    }
    throw err;
  }
  if (!isArtifact(u)) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `期望 artifact://<sha256>，实际收到：${JSON.stringify(raw)}`,
    );
  }
  return u;
}

/**
 * 仅在明确绑定单一权威域的本地上下文中展开省略权威段的短写（如 board://<swarm>/<epoch>）。
 * 若 boundAuthority 为空或非法，立即抛出 INVALID_SCOPE_REF。
 */
export function expandLocalScopeRef(raw: string, boundAuthority: string): ParsedURI {
  try {
    return parseScopeRef(raw);
  } catch {
    // 非完整 scope_ref 时再尝试本地短写展开
  }
  if (!isValidSegment(boundAuthority)) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `省略权威段时必须提供合法的 boundAuthority：${JSON.stringify(raw)}`,
    );
  }
  if (raw.includes("#") || raw.includes("?")) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `规范 URI 严禁携带 # 或 ?：${JSON.stringify(raw)}`,
    );
  }
  const sepIdx = raw.indexOf("://");
  if (sepIdx <= 0) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `非法本地短写 URI：${JSON.stringify(raw)}`,
    );
  }
  const schemeRaw = raw.slice(0, sepIdx);
  const rest = raw.slice(sepIdx + 3);
  const parts = rest.split("/");
  if (parts.length !== 2) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `本地短写 scope_ref 必须恰为 2 段 <scope>/<epoch>：${JSON.stringify(raw)}`,
    );
  }
  return parseScopeRef(`${schemeRaw}://${boundAuthority}/${parts[0]}/${parts[1]}`);
}

/** 将 StreamKey 格式化为带权威段的标准路径段 scope_ref。 */
export function formatScopeRef(sk: StreamKey): string {
  validateStreamKey(sk);
  switch (sk.scopeKind) {
    case ScopeKind.SWARM:
      return `board://${sk.authorityId}/${sk.scopeId}/${sk.homeEpoch.toString()}`;
    case ScopeKind.ROOM:
      return `room://${sk.authorityId}/${sk.scopeId}/${sk.homeEpoch.toString()}`;
    case ScopeKind.FORUM_PROJECT:
      return `forum://${sk.authorityId}/project.${sk.scopeId}/${sk.homeEpoch.toString()}`;
    case ScopeKind.FORUM_GLOBAL:
      return `forum://${sk.authorityId}/global/${sk.homeEpoch.toString()}`;
    default:
      throw new NervURIError(
        ErrorCode.INVALID_SCOPE_REF,
        `未知 scope_kind：${String(sk.scopeKind)}`,
      );
  }
}

/** 将 EventRef 格式化为带权威段与 /<seq> 的标准 event_ref URI。 */
export function formatEventRefURI(ref?: EventRef): string {
  if (!ref || ref.seq === 0n) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      "event_ref 不能为空且 seq 必须 >= 1",
    );
  }
  let base: string;
  try {
    base = formatScopeRef(ref.streamKey as StreamKey);
  } catch (err) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      err instanceof Error ? err.message : String(err),
    );
  }
  return `${base}/${ref.seq.toString()}`;
}

/** 将 64 位小写 SHA-256 格式化为位置无关的 artifact://<sha256>。 */
export function formatArtifactURI(sha256Hex: string): string {
  if (!isLowerHex64(sha256Hex)) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `artifact sha256 必须为 64 位小写十六进制：${JSON.stringify(sha256Hex)}`,
    );
  }
  return `artifact://${sha256Hex}`;
}

function parseArtifactBody(raw: string, rest: string): ParsedURI {
  if (rest.includes("/")) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `artifact URI 必须位置无关，禁止携带 <home_node> 前缀：${JSON.stringify(raw)}`,
    );
  }
  if (!isLowerHex64(rest)) {
    throw new NervURIError(
      ErrorCode.INVALID_EVENT_REF,
      `artifact sha256 必须为 64 位小写十六进制：${JSON.stringify(raw)}`,
    );
  }
  return {
    raw,
    scheme: "artifact",
    hasSeq: false,
    seq: 0n,
    sha256: rest,
  };
}

function parseStreamBody(
  raw: string,
  scheme: Exclude<URIScheme, "artifact">,
  rest: string,
): ParsedURI {
  const parts = rest.split("/");
  if (parts.length !== 3 && parts.length !== 4) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `规范路径段 URI 必须包含 <authority>/<scope>/<epoch>[/<seq>]（共 3 或 4 段）：${JSON.stringify(raw)}`,
    );
  }

  const [authority, scopeSeg, epochSeg] = parts;
  if (!isValidSegment(authority) || authority.includes("@")) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `非法权威段 <authority>：${JSON.stringify(authority)}`,
    );
  }
  if (!isValidSegment(scopeSeg)) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `非法作用域段 <scope>：${JSON.stringify(scopeSeg)}`,
    );
  }
  const epoch = parsePositiveUint64(epochSeg);
  if (epoch === undefined) {
    throw new NervURIError(
      ErrorCode.INVALID_SCOPE_REF,
      `非法代次段 <epoch>：${JSON.stringify(epochSeg)}`,
    );
  }

  let kind: ScopeKind;
  let scopeId: string;
  if (scheme === "board") {
    kind = ScopeKind.SWARM;
    scopeId = scopeSeg;
  } else if (scheme === "room") {
    kind = ScopeKind.ROOM;
    scopeId = scopeSeg;
  } else {
    if (scopeSeg === "global") {
      kind = ScopeKind.FORUM_GLOBAL;
      scopeId = "global";
    } else if (scopeSeg.startsWith("project.")) {
      const projId = scopeSeg.slice("project.".length);
      if (!isValidSegment(projId)) {
        throw new NervURIError(
          ErrorCode.INVALID_SCOPE_REF,
          `forum 作用域段必须为 project.<project_id> 或 global：${JSON.stringify(scopeSeg)}`,
        );
      }
      kind = ScopeKind.FORUM_PROJECT;
      scopeId = projId;
    } else {
      throw new NervURIError(
        ErrorCode.INVALID_SCOPE_REF,
        `forum 作用域段必须为 project.<project_id> 或 global：${JSON.stringify(scopeSeg)}`,
      );
    }
  }

  const streamKey = create(StreamKeySchema, {
    authorityId: authority,
    scopeKind: kind,
    scopeId,
    homeEpoch: epoch,
  });

  if (parts.length === 4) {
    const seq = parsePositiveUint64(parts[3]);
    if (seq === undefined) {
      throw new NervURIError(
        ErrorCode.INVALID_EVENT_REF,
        `非法序号段 <seq>：${JSON.stringify(parts[3])}`,
      );
    }
    return {
      raw,
      scheme,
      streamKey,
      hasSeq: true,
      seq,
      sha256: "",
    };
  }

  return {
    raw,
    scheme,
    streamKey,
    hasSeq: false,
    seq: 0n,
    sha256: "",
  };
}

function parsePositiveUint64(s: string): bigint | undefined {
  if (s === "" || (s.length > 1 && s[0] === "0")) {
    return undefined;
  }
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 48 || c > 57) {
      return undefined;
    }
  }
  const v = BigInt(s);
  if (v <= 0n || v > MAX_UINT64) {
    return undefined;
  }
  return v;
}

export function isValidSegment(s: string): boolean {
  if (s === "" || s === "." || s === "..") {
    return false;
  }
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    const isAlphaNum =
      (c >= 97 && c <= 122) || (c >= 65 && c <= 90) || (c >= 48 && c <= 57);
    const isSafePunct = c === 45 || c === 95 || c === 46; // - _ .
    if (!isAlphaNum && !isSafePunct) {
      return false;
    }
  }
  return true;
}

export function isLowerHex64(s: string): boolean {
  if (s.length !== 64) {
    return false;
  }
  for (let i = 0; i < 64; i++) {
    const c = s.charCodeAt(i);
    if (!((c >= 48 && c <= 57) || (c >= 97 && c <= 102))) {
      return false;
    }
  }
  return true;
}
