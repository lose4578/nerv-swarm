// vNext 私聊频道编解码与展示纯函数（与 Go 后端 vnext/core/channels.go 契约严格对齐）。

const DM_PREFIX = "dm:";

export interface ParsedDmChannel {
  /** 规范双段时为较小字典序参与者，历史单段时为目标对端名（均小写归一化）。 */
  readonly a: string;
  /** 规范双段时为较大字典序参与者（小写归一化）；历史单段时为 undefined。 */
  readonly b?: string;
  /** true 表示双向规范 dm:<min>:<max>；false 表示历史单段 dm:<peer>。 */
  readonly canonical: boolean;
}

/** 解析私聊频道键，同时兼容规范双段 dm:<a>:<b> 与历史单段 dm:<peer>；非法格式返回 null。 */
export function parseDmChannel(channel?: string | null): ParsedDmChannel | null {
  if (!channel) return null;
  const trimmed = channel.trim();
  if (trimmed.length < DM_PREFIX.length || !trimmed.toLowerCase().startsWith(DM_PREFIX)) {
    return null;
  }
  const rest = trimmed.slice(DM_PREFIX.length).trim();
  if (!rest) return null;

  const colonIdx = rest.indexOf(":");
  if (colonIdx >= 0) {
    const left = rest.slice(0, colonIdx).trim().toLowerCase();
    const right = rest.slice(colonIdx + 1).trim().toLowerCase();
    if (!left || !right || right.includes(":")) {
      return null;
    }
    return left <= right
      ? { a: left, b: right, canonical: true }
      : { a: right, b: left, canonical: true };
  }

  return { a: rest.toLowerCase(), canonical: false };
}

/** 将两位参与者归一化为双向规范私聊频道键 dm:<min>:<max>（小写字典序）；任一方为空返回空串。 */
export function canonicalDmChannel(a: string, b: string): string {
  const na = a.trim().replace(/^@/, "").toLowerCase();
  const nb = b.trim().replace(/^@/, "").toLowerCase();
  if (!na || !nb) return "";
  return na <= nb ? `${DM_PREFIX}${na}:${nb}` : `${DM_PREFIX}${nb}:${na}`;
}

/** 判断频道名是否为合法 vNext 私聊通道（兼容 dm:<a>:<b> 与历史 dm:<peer>）。 */
export function isDmChannel(channel?: string | null): boolean {
  return parseDmChannel(channel) !== null;
}

/** 统一判定一条落在 channel、由 sender 发出的消息，对 member 而言是否属于其参与的私聊。 */
export function dmChannelInvolves(
  channel: string,
  sender: string | undefined,
  member: string,
): boolean {
  const m = member.trim().replace(/^@/, "").toLowerCase();
  if (!m) return false;
  const parsed = parseDmChannel(channel);
  if (!parsed) return false;
  if (parsed.canonical) {
    return m === parsed.a || m === parsed.b;
  }
  const s = (sender ?? "").trim().replace(/^@/, "").toLowerCase();
  return m === parsed.a || (s !== "" && m === s);
}

/** 将目标成员名编码为私聊频道键（传双参数生成双向规范 dm:<min>:<max>，单参数兼容历史 dm:<peer>）。 */
export function encodeDmChannel(peer: string, otherPeer?: string): string {
  const cleanA = peer.trim().replace(/^@/, "").toLowerCase();
  if (!cleanA || /[\s:]/.test(cleanA)) {
    throw new Error(`非法 DM 目标成员名: ${peer}`);
  }
  if (otherPeer !== undefined) {
    const cleanB = otherPeer.trim().replace(/^@/, "").toLowerCase();
    if (!cleanB || /[\s:]/.test(cleanB)) {
      throw new Error(`非法 DM 目标成员名: ${otherPeer}`);
    }
    return cleanA <= cleanB ? `${DM_PREFIX}${cleanA}:${cleanB}` : `${DM_PREFIX}${cleanB}:${cleanA}`;
  }
  return `${DM_PREFIX}${cleanA}`;
}

/** 从私聊频道键提取主体载荷（双段返回规范 "a:b"，单段返回 "peer"）；非 DM 频道返回 null。 */
export function decodeDmChannel(channel: string): string | null {
  const parsed = parseDmChannel(channel);
  if (!parsed) return null;
  return parsed.canonical ? `${parsed.a}:${parsed.b}` : parsed.a;
}

/** 从私聊频道键提取对端展示名（双段优先返回除自己/发送者外的另一方，单段保持兼容）。 */
export function peerFromDmChannel(
  channel: string,
  senderName?: string,
  myName?: string,
): string | null {
  const parsed = parseDmChannel(channel);
  if (!parsed) return null;
  if (parsed.canonical) {
    const self = (myName?.trim() || senderName?.trim() || "").replace(/^@/, "").toLowerCase();
    if (self && self === parsed.a) return parsed.b!;
    if (self && self === parsed.b) return parsed.a;
    return parsed.a;
  }
  if (myName && parsed.a === myName.trim().replace(/^@/, "").toLowerCase() && senderName?.trim()) {
    return senderName.trim();
  }
  return parsed.a;
}

/** 格式化消息频道人类可读标签（空值与 main 归一为“主频道”，双向私聊展示“私信 @a ↔ @b”）。 */
export function formatChannelLabel(channel?: string | null): string {
  const trimmed = (channel ?? "").trim();
  if (!trimmed || trimmed.toLowerCase() === "main") return "主频道";
  const parsed = parseDmChannel(trimmed);
  if (parsed) {
    return parsed.canonical ? `私信 @${parsed.a} ↔ @${parsed.b}` : `私信 @${parsed.a}`;
  }
  return trimmed.startsWith("#") ? trimmed : `#${trimmed}`;
}
