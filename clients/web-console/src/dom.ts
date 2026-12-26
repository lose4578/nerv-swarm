// 零 innerHTML / 零 dangerouslySetInnerHTML 的纯安全 DOM 与 SVG 构建工具。
// 所有文本一律经 textContent / createTextNode 写入，从根源阻断 DOM XSS。

export type Child = Node | string | number | false | null | undefined;

const SVG_NS = "http://www.w3.org/2000/svg";

export function el<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  attrs?: Record<string, string | boolean | undefined>,
  ...children: Child[]
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (attrs) {
    for (const [key, value] of Object.entries(attrs)) {
      if (value === undefined || value === false) continue;
      if (value === true) {
        node.setAttribute(key, "");
      } else {
        node.setAttribute(key, value);
      }
    }
  }
  appendChildren(node, children);
  return node;
}

export function svgEl<K extends keyof SVGElementTagNameMap>(
  tag: K,
  attrs?: Record<string, string | number | undefined>,
  ...children: Child[]
): SVGElementTagNameMap[K] {
  const node = document.createElementNS(SVG_NS, tag);
  if (attrs) {
    for (const [key, value] of Object.entries(attrs)) {
      if (value === undefined) continue;
      node.setAttribute(key, String(value));
    }
  }
  appendChildren(node, children);
  return node;
}

function appendChildren(parent: Node, children: readonly Child[]): void {
  for (const child of children) {
    if (child === null || child === undefined || child === false) continue;
    if (typeof child === "string" || typeof child === "number") {
      parent.appendChild(document.createTextNode(String(child)));
    } else {
      parent.appendChild(child);
    }
  }
}

export function clearChildren(node: HTMLElement): void {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

/** 按键复用 DOM 节点的最小 keyed 列表增量更新（避免重绘丢失滚动/焦点）。 */
export function reconcile<T>(
  parent: HTMLElement,
  items: readonly T[],
  keyOf: (item: T) => string,
  render: (item: T, existing?: HTMLElement) => HTMLElement,
): void {
  const existingMap = new Map<string, HTMLElement>();
  for (const child of Array.from(parent.children)) {
    if (child instanceof HTMLElement && child.dataset.reconcileKey) {
      existingMap.set(child.dataset.reconcileKey, child);
    }
  }
  const desiredNodes: HTMLElement[] = [];
  const used = new Set<string>();
  for (const item of items) {
    const key = keyOf(item);
    used.add(key);
    const prev = existingMap.get(key);
    const next = render(item, prev);
    next.dataset.reconcileKey = key;
    desiredNodes.push(next);
  }
  for (const [key, node] of existingMap) {
    if (!used.has(key)) node.remove();
  }
  for (let i = 0; i < desiredNodes.length; i++) {
    const desired = desiredNodes[i];
    const current = parent.children[i];
    if (current !== desired) {
      parent.insertBefore(desired, current ?? null);
    }
  }
}
