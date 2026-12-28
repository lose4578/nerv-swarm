// NERV Instrument 组件基元（零第三方依赖，100% textContent 安全渲染）。

import {
  AuthorityClass,
  EvidenceLevel,
  type ResolveRefResponse,
} from "@nerv/sdk-ts";
import {
  cliInboxShow,
  evidenceStepIndex,
  formatBytes,
  formatId,
  parseSafeMarkdown,
  resolveRefRoute,
  splitHighlightSegments,
  type MdInline,
  type SemanticBadge,
} from "@nerv/ui-core";
import { el, svgEl } from "../dom";
import { icon } from "./icons";

export interface RefPreviewCallbacks {
  resolveRef: (uri: string) => Promise<ResolveRefResponse>;
  onNavigate?: (path: string) => void;
  onCopy?: (text: string) => void;
}

/** 构造带统一预览与一键跳转原文能力的引用回调集合。 */
export function createRefCallbacks(ctx: {
  resolveRefCached: (uri: string) => Promise<ResolveRefResponse>;
  navigate: (path: string) => void;
  pushToast?: (notice: { title: string; tone: "neutral" | "ok" | "warn" | "danger" | "signal" }) => void;
}): RefPreviewCallbacks {
  return {
    resolveRef: (uri: string) => ctx.resolveRefCached(uri),
    onNavigate: (path: string) => ctx.navigate(path),
    onCopy: ctx.pushToast ? () => ctx.pushToast!({ title: "已复制", tone: "neutral" }) : undefined,
  };
}

/** 状态码徽标（● CODE）：全站唯一状态表达。 */
export function renderStatusCode(badge: SemanticBadge): HTMLSpanElement {
  const cls = [
    "status-code",
    `tone-${badge.tone}`,
    badge.live ? "live" : "",
    badge.dashed ? "dashed" : "",
  ]
    .filter(Boolean)
    .join(" ");
  return el("span", { class: cls, title: badge.label }, el("span", { class: "status-dot" }), badge.code);
}

/** 中段省略 ID 胶囊：悬停显示全量，点击复制到剪贴板。 */
export function renderIdChip(
  id: string,
  onCopy?: (text: string) => void,
  head = 6,
  tail = 4,
): HTMLButtonElement {
  const btn = el(
    "button",
    { type: "button", class: "id-chip", title: id || "—" },
    formatId(id, head, tail),
  );
  if (id) {
    btn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      if (typeof navigator !== "undefined" && navigator.clipboard) {
        void navigator.clipboard.writeText(id);
      }
      onCopy?.(id);
    });
  }
  return btn;
}

let activePopover: HTMLElement | null = null;
let activePopoverCleanup: (() => void) | null = null;

function dismissPopover(): void {
  activePopoverCleanup?.();
  activePopoverCleanup = null;
  if (activePopover) {
    activePopover.remove();
    activePopover = null;
  }
}

function describeScopeOnlyRef(kind: "forum_project" | "forum_global" | "room" | "board"): string {
  switch (kind) {
    case "room":
      return "会议室作用域引用，可直接进入会议室查看完整讨论。";
    case "forum_project":
    case "forum_global":
      return "论坛作用域引用，可直接打开对应论坛浏览全部帖子。";
    case "board":
      return "蜂群看板作用域引用，可直接前往看板查看消息流。";
  }
}

/** 规范 URI 引用胶囊（点击打开预览 Popover 并提供一键跳原文 / 进入会议室）。 */
export function renderRefChip(uri: string, cb?: RefPreviewCallbacks): HTMLButtonElement {
  const short = uri.length > 44 ? `${uri.slice(0, 22)}…${uri.slice(-16)}` : uri;
  const route = resolveRefRoute(uri);
  const btn = el(
    "button",
    {
      type: "button",
      class: "ref-chip",
      title: uri,
      "data-ref-uri": uri,
      "data-ref-route": route?.path,
    },
    short,
  );

  const openPreview = async (anchor: HTMLElement) => {
    if (!cb && !route) return;
    dismissPopover();
    const rect =
      typeof anchor.getBoundingClientRect === "function"
        ? anchor.getBoundingClientRect()
        : { left: 12, bottom: 24 };

    const navBtn =
      route && cb?.onNavigate
        ? (() => {
            const b = el(
              "button",
              {
                type: "button",
                class: "btn btn-primary btn-sm",
                "data-ref-navigate": route.path,
              },
              route.label,
            );
            b.addEventListener("click", (ev) => {
              ev.stopPropagation();
              dismissPopover();
              cb.onNavigate!(route.path);
            });
            return b;
          })()
        : null;

    const previewBody = el("div", { class: "form-stack" });
    const pop = el(
      "div",
      { class: "popover-card", "data-ref-popover": "true", "data-ref-uri": uri },
      el(
        "div",
        { class: "inline-bar row-between" },
        el("div", { class: "caps" }, route?.isScopeOnly ? "SCOPE REF" : "RESOLVE REF"),
        navBtn,
      ),
      el("div", { class: "mono my-4-8" }, uri),
      previewBody,
    );

    const vw = typeof window !== "undefined" && typeof window.innerWidth === "number" ? window.innerWidth : 1024;
    const vh = typeof window !== "undefined" && typeof window.innerHeight === "number" ? window.innerHeight : 768;
    pop.style.setProperty("left", `${Math.min(Math.max(12, rect.left), Math.max(12, vw - 360))}px`);
    pop.style.setProperty("top", `${Math.min(rect.bottom + 6, Math.max(12, vh - 240))}px`);
    document.body?.appendChild(pop);
    activePopover = pop;

    const closeOnClick = (e: MouseEvent) => {
      if (!pop.contains(e.target as Node) && e.target !== anchor) {
        dismissPopover();
      }
    };
    window.addEventListener("mousedown", closeOnClick);
    activePopoverCleanup = () => window.removeEventListener("mousedown", closeOnClick);

    // 裸作用域引用（如 room://.../1）不调用 ResolveRef（避免后端 400），直接提供跳转按钮
    if (route?.isScopeOnly) {
      previewBody.appendChild(el("div", { class: "muted text-12" }, describeScopeOnlyRef(route.kind)));
      return;
    }

    if (!cb?.resolveRef) return;
    previewBody.appendChild(el("div", { class: "muted" }, "正在解析…"));

    try {
      const res = await cb.resolveRef(uri);
      while (previewBody.firstChild) previewBody.removeChild(previewBody.firstChild);
      if (res.authorityClass === AuthorityClass.PEER) {
        previewBody.appendChild(
          renderStatusCode({
            code: "PEER · 非权威",
            label: "对端非权威内容",
            tone: "warn",
            needsHuman: false,
          }),
        );
      }
      if (res.message) {
        const m = res.message;
        const snippet = m.body.split("\n").slice(0, 6).join("\n");
        previewBody.appendChild(el("div", { class: "mono fg2" }, `from: ${m.from || "—"}`));
        if (m.title) previewBody.appendChild(el("strong", undefined, m.title));
        previewBody.appendChild(el("pre", { class: "md-pre" }, snippet));
      } else if (res.artifact) {
        const a = res.artifact;
        previewBody.appendChild(
          el(
            "div",
            { class: "mono fg2" },
            `${a.mediaType || "binary"} · ${formatBytes(a.sizeBytes)} · sha256 ${formatId(a.sha256, 8, 6)}`,
          ),
        );
        if (a.localOnly) {
          previewBody.appendChild(el("div", { class: "muted" }, "local_only=true（仅本机可读）"));
        }
      } else {
        previewBody.appendChild(el("div", { class: "muted" }, "无返回内容"));
      }
    } catch (err) {
      while (previewBody.firstChild) previewBody.removeChild(previewBody.firstChild);
      previewBody.appendChild(
        el("div", { class: "muted" }, `解析失败：${err instanceof Error ? err.message : String(err)}`),
      );
    }
  };

  btn.addEventListener("click", (ev) => {
    ev.stopPropagation();
    void openPreview(btn);
  });
  return btn;
}

/** 辨识度母题 1：顶栏 120×20px 神经脉冲线示波器（断流变虚线）。 */
export function renderPulseTrace(
  bins: readonly number[],
  tone: "neutral" | "warn" | "signal" | "danger",
  disconnected: boolean,
): SVGSVGElement {
  const colorVar =
    tone === "danger"
      ? "var(--danger)"
      : tone === "signal"
        ? "var(--signal)"
        : tone === "warn"
          ? "var(--warn)"
          : "var(--fg-2)";
  const w = 120;
  const h = 20;
  if (disconnected) {
    return svgEl(
      "svg",
      { class: "pulse-svg", viewBox: `0 0 ${w} ${h}` },
      svgEl("line", {
        x1: 0,
        y1: h / 2,
        x2: w,
        y2: h / 2,
        stroke: "var(--warn)",
        "stroke-width": 1.2,
        "stroke-dasharray": "4 3",
      }),
    );
  }
  const maxVal = Math.max(1, ...bins);
  const step = w / Math.max(1, bins.length - 1);
  const pts = bins.map((v, i) => {
    const x = (i * step).toFixed(1);
    const y = (h - 2 - (v / maxVal) * (h - 5)).toFixed(1);
    return `${x},${y}`;
  });
  return svgEl(
    "svg",
    { class: "pulse-svg", viewBox: `0 0 ${w} ${h}` },
    svgEl("polyline", {
      fill: "none",
      stroke: colorVar,
      "stroke-width": 1.25,
      points: pts.join(" "),
    }),
  );
}

/** 1px 极简 Sparkline（末端点高亮，无坐标轴与渐变填充）。 */
export function renderSparkline(values: readonly number[], width = 72, height = 20): SVGSVGElement {
  const arr = values.length > 1 ? values : [0, 0];
  const maxVal = Math.max(1, ...arr);
  const step = width / (arr.length - 1);
  const coords = arr.map((v, i) => ({
    x: i * step,
    y: height - 2 - (v / maxVal) * (height - 4),
  }));
  const last = coords[coords.length - 1];
  return svgEl(
    "svg",
    { width, height, viewBox: `0 0 ${width} ${height}` },
    svgEl("polyline", {
      fill: "none",
      stroke: "var(--fg-3)",
      "stroke-width": 1,
      points: coords.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" "),
    }),
    svgEl("circle", { cx: last.x.toFixed(1), cy: last.y.toFixed(1), r: 2, fill: "var(--fg-1)" }),
  );
}

/** 证据刻度（RFC-0003 §2.4-4）：4 根 2×8px 竖线表示 L1–L4，UNKNOWN 为虚线。 */
export function renderEvidenceTicks(level: EvidenceLevel, unknown = false): HTMLSpanElement {
  const reached = evidenceStepIndex(level);
  return el(
    "span",
    {
      class: "evidence-ticks",
      title: unknown ? "结果未知 (UNKNOWN)" : `证据等级：${EvidenceLevel[level] ?? level}`,
    },
    ...[0, 1, 2, 3].map((i) =>
      el("span", {
        class: unknown
          ? "evidence-tick unknown"
          : i < reached
            ? "evidence-tick filled"
            : "evidence-tick",
      }),
    ),
  );
}

/** 四级故障证据阶梯（COMMITTED ▸ PROJECTED ▸ DELIVERED ▸ EFFECT_CONFIRMED）。 */
export function renderEvidenceLadder(level: EvidenceLevel): HTMLDivElement {
  const reached = evidenceStepIndex(level);
  const labels = ["L1 COMMIT", "L2 PROJ", "L3 DELIV", "L4 EFFECT"];
  return el(
    "div",
    { class: "ladder", title: `证据等级：${EvidenceLevel[level] ?? level}` },
    ...labels.map((label, idx) =>
      el("span", { class: idx < reached ? "ladder-step reached" : "ladder-step" }, label),
    ),
  );
}

/**
 * 构造物理隔离 /tcb/confirm 唯一合规链接（RFC-0003 §5.2 & G-28）：
 * 仅当服务端明确下发有效 http(s) tcb_origin 时返回链接，为空或非法时 fail-closed 返回 null。
 */
export function buildTcbConfirmHref(cardId: string, tcbOrigin?: string): string | null {
  if (!tcbOrigin) return null;
  try {
    const parsed = new URL(tcbOrigin);
    if (parsed.protocol === "http:" || parsed.protocol === "https:") {
      return `${parsed.origin}/tcb/confirm?card_id=${encodeURIComponent(cardId)}`;
    }
  } catch {
    // 非法 URL 拒绝构造链接
  }
  return null;
}

/**
 * 指向物理隔离 /tcb/confirm 的唯一合规跳转链接（仅允许 card_id）。
 * 若服务端未下发 tcb_origin（为空），严禁渲染网页签字入口，回落展示 `nervctl inbox show` 命令。
 */
export function renderTcbSignLink(
  cardId: string,
  label = "前往签字",
  tcbOrigin?: string,
  shortCode?: string,
): HTMLElement {
  const meta: Record<string, string> = {
    "data-tcb-card-id": cardId,
    "data-tcb-label": label,
  };
  if (shortCode) {
    meta["data-tcb-short-code"] = shortCode;
  }
  const href = buildTcbConfirmHref(cardId, tcbOrigin);
  if (!href) {
    return el(
      "code",
      {
        ...meta,
        class: "id-chip",
        "data-tcb-fallback": "cli",
        title: "网关未配置独立 tcb_origin，请通过本机 CLI 查看与签字",
      },
      cliInboxShow(shortCode || cardId),
    );
  }
  return el(
    "a",
    {
      ...meta,
      href,
      target: "_blank",
      rel: "noopener noreferrer",
      class: "btn btn-signal btn-sm",
    },
    label,
    icon("external", 12),
  );
}

/**
 * R3-P1-02：在 tcb_origin 变更（清空、切换或晚到）时，原地同步指定容器内的全部 TCB 签字入口，
 * 确保任意抽屉、弹窗或视图都不残留失效的 /tcb/confirm 链接。
 */
export function syncTcbSignLinks(root: ParentNode, tcbOrigin?: string): void {
  const nodes = Array.from(root.querySelectorAll("[data-tcb-card-id]"));
  for (const node of nodes) {
    const cardId = node.getAttribute("data-tcb-card-id") || "";
    if (!cardId) continue;
    const label = node.getAttribute("data-tcb-label") || "前往签字";
    const shortCode = node.getAttribute("data-tcb-short-code") || undefined;
    node.replaceWith(renderTcbSignLink(cardId, label, tcbOrigin, shortCode));
  }
}

/** 纯文本节点高亮（供 CJK 论坛检索使用，零 innerHTML）。 */
export function renderHighlightedText(text: string, query?: string): DocumentFragment {
  const frag = document.createDocumentFragment();
  for (const seg of splitHighlightSegments(text, query ?? "")) {
    if (seg.hit) {
      frag.appendChild(el("mark", { class: "search-hit" }, seg.text));
    } else {
      frag.appendChild(document.createTextNode(seg.text));
    }
  }
  return frag;
}

function renderInlines(
  inlines: readonly MdInline[],
  cb?: RefPreviewCallbacks,
  highlightQuery?: string,
): Node[] {
  const nodes: Node[] = [];
  for (const item of inlines) {
    if (item.kind === "text") {
      nodes.push(renderHighlightedText(item.text, highlightQuery));
    } else if (item.kind === "strong") {
      nodes.push(el("strong", undefined, renderHighlightedText(item.text, highlightQuery)));
    } else if (item.kind === "code") {
      nodes.push(el("code", { class: "md-inline-code" }, item.text));
    } else if (item.kind === "link") {
      if (item.isNervRef) {
        nodes.push(renderRefChip(item.href, cb));
      } else {
        nodes.push(
          el(
            "a",
            { href: item.href, target: "_blank", rel: "noopener noreferrer", class: "fg2" },
            item.label,
          ),
        );
      }
    }
  }
  return nodes;
}

/** 安全 Markdown + Unified Diff DOM 渲染器（零 innerHTML）。 */
export function renderMarkdown(
  text: string,
  cb?: RefPreviewCallbacks,
  highlightQuery?: string,
): HTMLDivElement {
  const wrap = el("div", { class: "md-view" });
  for (const block of parseSafeMarkdown(text)) {
    if (block.kind === "heading") {
      const tag = block.level === 1 ? "h1" : block.level === 2 ? "h2" : "h3";
      wrap.appendChild(el(tag, undefined, ...renderInlines(block.inlines, cb, highlightQuery)));
    } else if (block.kind === "paragraph") {
      wrap.appendChild(el("p", undefined, ...renderInlines(block.inlines, cb, highlightQuery)));
    } else if (block.kind === "list") {
      const tag = block.ordered ? "ol" : "ul";
      wrap.appendChild(
        el(
          tag,
          undefined,
          ...block.items.map((it) => el("li", undefined, ...renderInlines(it, cb, highlightQuery))),
        ),
      );
    } else if (block.kind === "code") {
      const pre = el("pre", { class: "md-pre" });
      if (block.isDiff) {
        for (const line of block.lines) {
          const cls = line.startsWith("+") && !line.startsWith("+++")
            ? "diff-add"
            : line.startsWith("-") && !line.startsWith("---")
              ? "diff-del"
              : line.startsWith("@@")
                ? "diff-hunk"
                : undefined;
          pre.appendChild(el("span", { class: cls }, `${line}\n`));
        }
      } else {
        pre.appendChild(el("code", undefined, block.lines.join("\n")));
      }
      wrap.appendChild(pre);
    }
  }
  return wrap;
}

export function renderEmptyState(
  message: string,
  actionLabel?: string,
  onAction?: () => void,
): HTMLDivElement {
  const box = el("div", { class: "empty-state" }, el("div", undefined, message));
  if (actionLabel && onAction) {
    const btn = el("button", { type: "button", class: "btn btn-primary" }, actionLabel);
    btn.addEventListener("click", onAction);
    box.appendChild(btn);
  }
  return box;
}
