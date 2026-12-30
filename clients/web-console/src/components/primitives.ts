// NERV Instrument v2 组件基元（零第三方依赖、100% textContent 安全渲染）。

import {
  formatId,
  parseSafeMarkdown,
  resolveRefRoute,
  splitHighlightSegments,
  type MdInline,
  type SemanticBadge,
} from "@nerv/ui-core";
import { el, svgEl } from "../dom";

export interface RefPreviewCallbacks {
  readonly openRef: (uri: string) => void;
  readonly onNavigate?: (path: string) => void;
  readonly onCopy?: (text: string) => void;
}

/** 构造统一引用抽屉展开与路由跳转回调集合。 */
export function createRefCallbacks(ctx: {
  openRefDrawer: (uri: string) => void;
  navigate: (path: string) => void;
  pushToast?: (notice: { title: string; tone: "neutral" | "ok" | "warn" | "danger" | "signal" }) => void;
}): RefPreviewCallbacks {
  return {
    openRef: (uri: string) => ctx.openRefDrawer(uri),
    onNavigate: (path: string) => ctx.navigate(path),
    onCopy: ctx.pushToast ? () => ctx.pushToast!({ title: "已复制", tone: "neutral" }) : undefined,
  };
}

/** 状态码徽标（● CODE）：全站唯一状态表达。 */
export function renderStatusCode(badge: SemanticBadge, live = false): HTMLSpanElement {
  const cls = ["status-code", `tone-${badge.tone}`, live ? "live" : ""].filter(Boolean).join(" ");
  return el(
    "span",
    { class: cls, title: badge.label },
    el("span", { class: "status-dot" }),
    badge.code,
  );
}

/** 遥测覆盖度中文语义徽标（完整遥测 / 部分上报 / 无原生上报）。 */
export function renderCoverageBadge(badge: SemanticBadge): HTMLSpanElement {
  return el(
    "span",
    {
      class: `status-code tone-${badge.tone}`,
      title: `${badge.code} · ${badge.label}`,
      "data-usage-coverage": badge.code.toLowerCase(),
    },
    el("span", { class: "status-dot" }),
    badge.label,
  );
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

/** 规范 vNext URI 引用胶囊（artifact://、msg://、mem://、room://、forum:// 一键抽屉展开）。 */
export function renderRefChip(
  uri: string,
  cb?: RefPreviewCallbacks,
  swarmId?: string,
): HTMLButtonElement {
  const short = uri.length > 44 ? `${uri.slice(0, 22)}…${uri.slice(-16)}` : uri;
  const route = resolveRefRoute(uri, swarmId ? { swarmId } : undefined);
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

  btn.addEventListener("click", (ev) => {
    ev.stopPropagation();
    if (cb?.openRef) {
      cb.openRef(uri);
    } else if (route && cb?.onNavigate) {
      cb.onNavigate(route.path);
    }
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
  const safeBins = bins.length >= 2 ? bins : [0, 0];
  const maxVal = Math.max(1, ...safeBins);
  const step = w / Math.max(1, safeBins.length - 1);
  const pts = safeBins.map((v, i) => {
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

/** 纯文本节点高亮（供 CJK 论坛与记忆检索使用，零 HTML 拼接）。 */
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

/** 安全 Markdown + Unified Diff DOM 渲染器（100% textContent）。 */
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
          const cls =
            line.startsWith("+") && !line.startsWith("+++")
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

/** 只读 Unified Diff 渲染器（用于 Agent 工作树补丁与制品 Diff 预览）。 */
export function renderUnifiedDiff(patch: string, emptyText = "工作树干净，暂无未提交改动。"): HTMLElement {
  const trimmed = patch.trim();
  if (!trimmed) {
    return el("div", { class: "empty-state" }, el("div", undefined, emptyText));
  }
  const pre = el("pre", { class: "diff-viewer", "data-diff-viewer": "true" });
  const lines = patch.replace(/\r\n?/g, "\n").split("\n");
  for (const line of lines) {
    let cls = "diff-ctx";
    if (line.startsWith("diff --git ") || line.startsWith("+++ ") || line.startsWith("--- ")) {
      cls = "diff-file-head";
    } else if (line.startsWith("@@")) {
      cls = "diff-hunk";
    } else if (line.startsWith("+")) {
      cls = "diff-add";
    } else if (line.startsWith("-")) {
      cls = "diff-del";
    }
    pre.appendChild(el("span", { class: cls }, `${line}\n`));
  }
  return pre;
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
