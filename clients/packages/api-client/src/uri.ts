// NERV vNext 规范 URI 解析与构造纯函数（artifact://、msg://、mem://、room://、forum://）。
// 校验规则与 Go 后端 vnext/core/types.go 及 vnext/mcp/tools_board.go 保持严格一致。

export type NervURIScheme = "artifact" | "msg" | "mem" | "room" | "forum";

export type ParsedNervURI =
  | { readonly scheme: "artifact"; readonly raw: string; readonly sha256: string }
  | { readonly scheme: "msg"; readonly raw: string; readonly seq: number }
  | { readonly scheme: "mem"; readonly raw: string; readonly id: string }
  | { readonly scheme: "room"; readonly raw: string; readonly id: string; readonly seq?: number }
  | { readonly scheme: "forum"; readonly raw: string; readonly id: string; readonly seq?: number };

const SHA256_HEX_RE = /^[0-9a-fA-F]{64}$/;
const POSITIVE_INT_RE = /^[1-9]\d*$/;
const SIMPLE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9._:-]*$/;

function parsePositiveInt(raw: string, uri: string): number {
  if (!POSITIVE_INT_RE.test(raw)) {
    throw new Error(`非法正整数序号: ${uri}`);
  }
  const n = Number(raw);
  if (!Number.isSafeInteger(n) || n <= 0) {
    throw new Error(`序号超出安全整数范围: ${uri}`);
  }
  return n;
}

function parseCollabURI<S extends "room" | "forum">(
  scheme: S,
  rest: string,
  original: string,
): { readonly scheme: S; readonly raw: string; readonly id: string; readonly seq?: number } {
  const hashIdx = rest.indexOf("#");
  if (hashIdx < 0) {
    const id = rest.trim();
    if (!id || !SIMPLE_ID_RE.test(id)) {
      throw new Error(`非法 ${scheme}:// URI 标识: ${original}`);
    }
    return { scheme, raw: `${scheme}://${id}`, id };
  }

  // 禁止多个 # 分隔符
  if (rest.indexOf("#", hashIdx + 1) >= 0) {
    throw new Error(`非法 ${scheme}:// URI（包含多余 #）: ${original}`);
  }
  const id = rest.slice(0, hashIdx).trim();
  const seqRaw = rest.slice(hashIdx + 1).trim();
  if (!id || !SIMPLE_ID_RE.test(id)) {
    throw new Error(`非法 ${scheme}:// URI 标识: ${original}`);
  }
  const seq = parsePositiveInt(seqRaw, original);
  return { scheme, raw: `${scheme}://${id}#${seq}`, id, seq };
}

/** 严格解析规范 NERV URI，非法格式直接抛出错误。 */
export function parseNervURI(uri: string): ParsedNervURI {
  const trimmed = uri.trim();
  const sep = trimmed.indexOf("://");
  if (sep <= 0) {
    throw new Error(`非法 NERV URI（缺少协议头）: ${uri}`);
  }

  const scheme = trimmed.slice(0, sep).toLowerCase();
  const rest = trimmed.slice(sep + 3);

  switch (scheme) {
    case "artifact": {
      const hex = rest.trim();
      if (!SHA256_HEX_RE.test(hex)) {
        throw new Error(`非法 artifact:// SHA-256 摘要: ${uri}`);
      }
      const sha256 = hex.toLowerCase();
      return { scheme: "artifact", raw: `artifact://${sha256}`, sha256 };
    }
    case "msg": {
      const seq = parsePositiveInt(rest.trim(), uri);
      return { scheme: "msg", raw: `msg://${seq}`, seq };
    }
    case "mem": {
      const id = rest.trim();
      if (!id || !SIMPLE_ID_RE.test(id)) {
        throw new Error(`非法 mem:// URI 标识: ${uri}`);
      }
      return { scheme: "mem", raw: `mem://${id}`, id };
    }
    case "room":
      return parseCollabURI("room", rest, uri);
    case "forum":
      return parseCollabURI("forum", rest, uri);
    default:
      throw new Error(`不支持的 NERV URI 协议 "${scheme}": ${uri}`);
  }
}

/** 宽松解析 NERV URI，非法时返回 null（适用于文本扫描与路由匹配）。 */
export function tryParseNervURI(uri: string): ParsedNervURI | null {
  try {
    return parseNervURI(uri);
  } catch {
    return null;
  }
}

/** 从 artifact://<sha256> 或裸 64 位十六进制串规范化提取小写 SHA-256。 */
export function normalizeArtifactSha256(sha256OrUri: string): string {
  const trimmed = sha256OrUri.trim();
  const rawHex = trimmed.toLowerCase().startsWith("artifact://")
    ? trimmed.slice("artifact://".length)
    : trimmed;
  if (!SHA256_HEX_RE.test(rawHex)) {
    throw new Error(`非法 artifact SHA-256 摘要: ${sha256OrUri}`);
  }
  return rawHex.toLowerCase();
}

export function formatArtifactURI(sha256: string): string {
  return `artifact://${normalizeArtifactSha256(sha256)}`;
}

export function formatMessageURI(seq: number): string {
  if (!Number.isSafeInteger(seq) || seq <= 0) {
    throw new Error(`非法消息序号: ${seq}`);
  }
  return `msg://${seq}`;
}

export function formatMemoryURI(id: string): string {
  const clean = id.trim();
  if (!clean || !SIMPLE_ID_RE.test(clean)) {
    throw new Error(`非法记忆标识: ${id}`);
  }
  return `mem://${clean}`;
}

export function formatRoomURI(id: string, seq?: number): string {
  const clean = id.trim();
  if (!clean || !SIMPLE_ID_RE.test(clean)) {
    throw new Error(`非法会议室标识: ${id}`);
  }
  if (seq === undefined) return `room://${clean}`;
  if (!Number.isSafeInteger(seq) || seq <= 0) {
    throw new Error(`非法会议室消息序号: ${seq}`);
  }
  return `room://${clean}#${seq}`;
}

export function formatForumURI(id: string, seq?: number): string {
  const clean = id.trim();
  if (!clean || !SIMPLE_ID_RE.test(clean)) {
    throw new Error(`非法论坛主题标识: ${id}`);
  }
  if (seq === undefined) return `forum://${clean}`;
  if (!Number.isSafeInteger(seq) || seq <= 0) {
    throw new Error(`非法论坛回复序号: ${seq}`);
  }
  return `forum://${clean}#${seq}`;
}
