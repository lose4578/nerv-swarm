// 100% 零 innerHTML 安全 Markdown + Unified Diff AST 解析器（RFC-0003 §4.2-D & §6.1）。
// 仅产出结构化节点描述树，所有文本交由 DOM textContent 渲染；链接协议严格白名单。

import { parseNervURI } from "@nerv/sdk-ts";

export type MdInline =
  | { readonly kind: "text"; readonly text: string }
  | { readonly kind: "strong"; readonly text: string }
  | { readonly kind: "code"; readonly text: string }
  | { readonly kind: "link"; readonly label: string; readonly href: string; readonly isNervRef: boolean };

export type MdBlock =
  | { readonly kind: "heading"; readonly level: 1 | 2 | 3; readonly inlines: readonly MdInline[] }
  | { readonly kind: "paragraph"; readonly inlines: readonly MdInline[] }
  | { readonly kind: "list"; readonly ordered: boolean; readonly items: readonly (readonly MdInline[])[] }
  | { readonly kind: "code"; readonly language: string; readonly lines: readonly string[]; readonly isDiff: boolean };

const ALLOWED_LINK_SCHEMES = ["https://", "board://", "room://", "forum://", "artifact://"] as const;
const TRAILING_REF_PUNCT_RE = /[。，、；：！？）】」.,;:!?)\]]+$/;

export function isAllowedMarkdownHref(href: string): boolean {
  const trimmed = href.trim();
  return ALLOWED_LINK_SCHEMES.some((prefix) => trimmed.startsWith(prefix));
}

export function isNervRefHref(href: string): boolean {
  const trimmed = href.trim();
  return (
    trimmed.startsWith("board://") ||
    trimmed.startsWith("room://") ||
    trimmed.startsWith("forum://") ||
    trimmed.startsWith("artifact://")
  );
}

/** 剥离规范 URI 尾部紧邻的中英文标点，将标点留回普通文本。 */
export function stripTrailingRefPunctuation(raw: string): { uri: string; trailing: string } {
  const m = raw.match(TRAILING_REF_PUNCT_RE);
  if (!m || m.index === undefined) return { uri: raw, trailing: "" };
  return {
    uri: raw.slice(0, m.index),
    trailing: m[0],
  };
}

function isStandaloneCanonicalNervRef(raw: string): boolean {
  const trimmed = raw.trim();
  if (!trimmed || /\s/.test(trimmed) || !isNervRefHref(trimmed)) return false;
  try {
    parseNervURI(trimmed);
    return true;
  } catch {
    return false;
  }
}

function pushText(out: MdInline[], text: string): void {
  if (!text) return;
  const last = out[out.length - 1];
  if (last && last.kind === "text") {
    out[out.length - 1] = { kind: "text", text: last.text + text };
  } else {
    out.push({ kind: "text", text });
  }
}

/** 解析单行行内语法（`code`/反引号规范 URI、**strong**、[label](href) 与裸 nerv:// URI）。 */
export function parseMarkdownInlines(input: string): MdInline[] {
  const out: MdInline[] = [];
  const tokenRe =
    /`([^`]+)`|\*\*([^*]+)\*\*|\[([^\]]+)\]\(([^)]+)\)|((?:board|room|forum|artifact):\/\/[A-Za-z0-9._/-]+)/g;
  let lastIdx = 0;
  for (const match of input.matchAll(tokenRe)) {
    const idx = match.index ?? 0;
    if (idx > lastIdx) {
      pushText(out, input.slice(lastIdx, idx));
    }
    if (match[1] !== undefined) {
      const codeText = match[1];
      if (isStandaloneCanonicalNervRef(codeText)) {
        const uri = codeText.trim();
        out.push({ kind: "link", label: uri, href: uri, isNervRef: true });
      } else {
        out.push({ kind: "code", text: codeText });
      }
    } else if (match[2] !== undefined) {
      out.push({ kind: "strong", text: match[2] });
    } else if (match[3] !== undefined && match[4] !== undefined) {
      const label = match[3];
      const href = match[4].trim();
      if (isAllowedMarkdownHref(href)) {
        out.push({ kind: "link", label, href, isNervRef: isNervRefHref(href) });
      } else {
        // 拒绝 javascript:/data:/http: 等非白名单协议，降级为安全纯文本
        pushText(out, label);
      }
    } else if (match[5] !== undefined) {
      const { uri, trailing } = stripTrailingRefPunctuation(match[5]);
      if (uri.includes("://") && uri.slice(uri.indexOf("://") + 3).length > 0) {
        out.push({ kind: "link", label: uri, href: uri, isNervRef: true });
        pushText(out, trailing);
      } else {
        pushText(out, match[5]);
      }
    }
    lastIdx = idx + match[0].length;
  }
  if (lastIdx < input.length) {
    pushText(out, input.slice(lastIdx));
  }
  return out;
}

/** 将 Markdown / Diff 文本安全解析为块级 AST，绝不产出 HTML 字符串。 */
export function parseSafeMarkdown(input: string): MdBlock[] {
  const lines = input.replace(/\r\n?/g, "\n").split("\n");
  const blocks: MdBlock[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    if (line.trim() === "") {
      i += 1;
      continue;
    }

    // 围栏代码块（自动识别 diff）
    const fence = line.match(/^```([a-zA-Z0-9_-]*)\s*$/);
    if (fence) {
      const language = fence[1].toLowerCase();
      const codeLines: string[] = [];
      i += 1;
      while (i < lines.length && !lines[i].startsWith("```")) {
        codeLines.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      const isDiff =
        language === "diff" ||
        language === "patch" ||
        codeLines.some((l) => l.startsWith("@@ ") || l.startsWith("+++ ") || l.startsWith("--- "));
      blocks.push({ kind: "code", language, lines: codeLines, isDiff });
      continue;
    }

    // 标题
    const heading = line.match(/^(#{1,3})\s+(.+)$/);
    if (heading) {
      blocks.push({
        kind: "heading",
        level: heading[1].length as 1 | 2 | 3,
        inlines: parseMarkdownInlines(heading[2].trim()),
      });
      i += 1;
      continue;
    }

    // 无序/有序列表
    const ulMatch = line.match(/^\s*[-*]\s+(.+)$/);
    const olMatch = line.match(/^\s*\d+\.\s+(.+)$/);
    if (ulMatch || olMatch) {
      const ordered = Boolean(olMatch);
      const itemRe = ordered ? /^\s*\d+\.\s+(.+)$/ : /^\s*[-*]\s+(.+)$/;
      const items: MdInline[][] = [];
      while (i < lines.length) {
        const m = lines[i].match(itemRe);
        if (!m) break;
        items.push(parseMarkdownInlines(m[1]));
        i += 1;
      }
      blocks.push({ kind: "list", ordered, items });
      continue;
    }

    // 普通段落
    const paraLines: string[] = [];
    while (
      i < lines.length &&
      lines[i].trim() !== "" &&
      !lines[i].startsWith("```") &&
      !/^#{1,3}\s+/.test(lines[i]) &&
      !/^\s*(?:[-*]|\d+\.)\s+/.test(lines[i])
    ) {
      paraLines.push(lines[i]);
      i += 1;
    }
    blocks.push({
      kind: "paragraph",
      inlines: parseMarkdownInlines(paraLines.join("\n")),
    });
  }

  return blocks;
}

/** 按关键词拆分纯文本以支持 CJK 检索高亮（纯数据分段，零 innerHTML）。 */
export function splitHighlightSegments(
  text: string,
  query: string,
): Array<{ text: string; hit: boolean }> {
  const q = query.trim();
  if (!q) return [{ text, hit: false }];
  const lower = text.toLowerCase();
  const qLower = q.toLowerCase();
  const out: Array<{ text: string; hit: boolean }> = [];
  let pos = 0;
  while (pos < text.length) {
    const idx = lower.indexOf(qLower, pos);
    if (idx < 0) {
      out.push({ text: text.slice(pos), hit: false });
      break;
    }
    if (idx > pos) {
      out.push({ text: text.slice(pos, idx), hit: false });
    }
    out.push({ text: text.slice(idx, idx + q.length), hit: true });
    pos = idx + q.length;
  }
  return out.length > 0 ? out : [{ text, hit: false }];
}
