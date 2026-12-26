// S2-P1-09 全栈统一可逆无歧义 DM 频道编码（与 Go internal/app & internal/collab 逐字节一致）：
// 格式：dm.v2.<hex(min(a,b))>_<hex(max(a,b))>（按原始 UTF-8 字节字典序排序，彻底免疫含 _/./:/Unicode 主体）。

import { bytesToHex, hexToBytes } from "@nerv/sdk-ts";

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const DM_V2_PREFIX = "dm.v2.";

function compareUtf8Bytes(a: Uint8Array, b: Uint8Array): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

/** 将双方主体 ID 编码为规范 DM 频道名 dm.v2.<hex(min)>_<hex(max)>。 */
export function encodeDmChannel(partyA: string, partyB: string): string {
  const a = partyA.trim();
  const b = partyB.trim();
  if (!a || !b) {
    throw new Error("DM 频道编码需要双方非空主体标识");
  }
  const ba = utf8Encoder.encode(a);
  const bb = utf8Encoder.encode(b);
  const [first, second] = compareUtf8Bytes(ba, bb) <= 0 ? [ba, bb] : [bb, ba];
  return `${DM_V2_PREFIX}${bytesToHex(first)}_${bytesToHex(second)}`;
}

/** 严格解码 dm.v2.<hex1>_<hex2>，失败或顺序非法时返回 null。 */
export function decodeDmChannel(channel: string): [string, string] | null {
  if (!channel.startsWith(DM_V2_PREFIX)) return null;
  const body = channel.slice(DM_V2_PREFIX.length);
  const parts = body.split("_");
  if (parts.length !== 2) return null;
  const [h1, h2] = parts;
  if (!h1 || !h2 || h1.length % 2 !== 0 || h2.length % 2 !== 0) return null;
  if (!/^[0-9a-f]+$/.test(h1) || !/^[0-9a-f]+$/.test(h2)) return null;
  try {
    const b1 = hexToBytes(h1);
    const b2 = hexToBytes(h2);
    if (compareUtf8Bytes(b1, b2) > 0) return null;
    const p1 = utf8Decoder.decode(b1);
    const p2 = utf8Decoder.decode(b2);
    if (!p1 || !p2) return null;
    return [p1, p2];
  } catch {
    return null;
  }
}

/** 从 dm.v2.* 频道提取对端主体 ID（若调用方为其中一方则返回另一方）。 */
export function peerFromDmChannel(
  channel: string,
  mySubjectId?: string,
  myOwnerId?: string,
): string | null {
  const pair = decodeDmChannel(channel);
  if (!pair) return null;
  const [a, b] = pair;
  if (mySubjectId && a === mySubjectId) return b;
  if (mySubjectId && b === mySubjectId) return a;
  if (myOwnerId && a === myOwnerId) return b;
  if (myOwnerId && b === myOwnerId) return a;
  return a;
}
