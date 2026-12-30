// vNext 私聊频道编解码与展示纯函数（与 Go 后端 dm:<peer> 契约严格一致）。

const DM_PREFIX = "dm:";

/** 判断频道名是否为 vNext 私聊通道（dm:<peer>）。 */
export function isDmChannel(channel?: string | null): boolean {
  if (!channel) return false;
  const trimmed = channel.trim();
  return trimmed.toLowerCase().startsWith(DM_PREFIX) && trimmed.slice(DM_PREFIX.length).trim() !== "";
}

/** 将目标成员名编码为规范私聊频道名 dm:<peer>。 */
export function encodeDmChannel(peer: string): string {
  const clean = peer.trim().replace(/^@/, "");
  if (!clean || /\s/.test(clean)) {
    throw new Error(`非法 DM 目标成员名: ${peer}`);
  }
  return `${DM_PREFIX}${clean}`;
}

/** 从 dm:<peer> 提取目标成员名；非 DM 频道返回 null。 */
export function decodeDmChannel(channel: string): string | null {
  const trimmed = channel.trim();
  if (!trimmed.toLowerCase().startsWith(DM_PREFIX)) return null;
  const peer = trimmed.slice(DM_PREFIX.length).trim();
  return peer || null;
}

/** 从 dm:<peer> 提取对端展示名（若提供了发送者与当前用户，则优先返回另一方）。 */
export function peerFromDmChannel(
  channel: string,
  senderName?: string,
  myName?: string,
): string | null {
  const target = decodeDmChannel(channel);
  if (!target) return null;
  if (myName && target.toLowerCase() === myName.trim().toLowerCase() && senderName?.trim()) {
    return senderName.trim();
  }
  return target;
}

/** 格式化消息频道人类可读标签（空值与 main 归一为“主频道”）。 */
export function formatChannelLabel(channel?: string | null): string {
  const trimmed = (channel ?? "").trim();
  if (!trimmed || trimmed.toLowerCase() === "main") return "主频道";
  const peer = decodeDmChannel(trimmed);
  if (peer) return `私聊 @${peer}`;
  return trimmed.startsWith("#") ? trimmed : `#${trimmed}`;
}
