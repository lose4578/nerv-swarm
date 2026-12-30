// 轻量级 Node v24 无依赖 DOM 测试桩，支持完整 DOM 构建、事件派发、dataset 与局部存储模拟。

export class FakeElement {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeElement | string> = [];
  parentNode: FakeElement | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  dataset: Record<string, string> = {};
  disabled = false;
  value = "";
  checked = false;
  scrollTop = 0;
  scrollHeight = 100;
  textContent = "";
  placeholder = "";
  styleProps: Record<string, string> = {};
  style = {
    setProperty: (k: string, v: string) => {
      this.styleProps[k] = v;
    },
  };

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
  }

  get className(): string {
    return this.attrs.class || "";
  }

  set className(val: string) {
    this.attrs.class = val;
  }

  get firstChild(): FakeElement | string | null {
    return this.children[0] ?? null;
  }

  get childElementCount(): number {
    return this.children.filter((c) => c instanceof FakeElement).length;
  }

  get classList() {
    const self = this;
    return {
      add: (...cls: string[]) => {
        const set = new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
        for (const c of cls) set.add(c);
        self.attrs.class = Array.from(set).join(" ");
      },
      remove: (...cls: string[]) => {
        const set = new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
        for (const c of cls) set.delete(c);
        self.attrs.class = Array.from(set).join(" ");
      },
      contains: (c: string) => (self.attrs.class || "").split(/\s+/).includes(c),
      toggle: (c: string, force?: boolean) => {
        const set = new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
        const add = force ?? !set.has(c);
        if (add) set.add(c);
        else set.delete(c);
        self.attrs.class = Array.from(set).join(" ");
      },
    };
  }

  setAttribute(k: string, v: string): void {
    this.attrs[k] = v;
    if (k === "disabled") this.disabled = true;
    if (k === "value") this.value = v;
    if (k === "placeholder") this.placeholder = v;
    if (k.startsWith("data-")) {
      const camel = k.slice(5).replace(/-([a-z])/g, (_, ch: string) => ch.toUpperCase());
      this.dataset[camel] = v;
    }
  }

  removeAttribute(k: string): void {
    delete this.attrs[k];
    if (k === "disabled") this.disabled = false;
  }

  getAttribute(k: string): string | null {
    return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
  }

  append(...nodes: Array<FakeElement | string>): void {
    for (const n of nodes) this.appendChild(n);
  }

  appendChild(child: FakeElement | string): FakeElement | string {
    if (child instanceof FakeElement && child.tagName === "#fragment") {
      for (const grand of child.children.slice()) {
        this.appendChild(grand);
      }
      child.children = [];
      return child;
    }
    if (child instanceof FakeElement) child.parentNode = this;
    this.children.push(child);
    if (this.tagName === "select" && child instanceof FakeElement && child.tagName === "option") {
      if (this.value === "" || child.attrs.selected !== undefined) {
        this.value = child.value;
      }
    }
    return child;
  }

  insertBefore(child: FakeElement | string, ref: FakeElement | string | null): FakeElement | string {
    if (child instanceof FakeElement) child.parentNode = this;
    if (!ref) {
      this.children.push(child);
      return child;
    }
    const idx = this.children.indexOf(ref);
    if (idx < 0) this.children.push(child);
    else this.children.splice(idx, 0, child);
    return child;
  }

  removeChild(child: FakeElement | string): FakeElement | string {
    const idx = this.children.indexOf(child);
    if (idx >= 0) {
      this.children.splice(idx, 1);
      if (child instanceof FakeElement) child.parentNode = null;
    }
    return child;
  }

  remove(): void {
    this.parentNode?.removeChild(this);
  }

  contains(target: unknown): boolean {
    if (target === this) return true;
    for (const c of this.children) {
      if (c instanceof FakeElement && c.contains(target)) return true;
    }
    return false;
  }

  addEventListener(type: string, fn: (ev?: unknown) => void): void {
    (this.listeners[type] ??= []).push(fn);
  }

  removeEventListener(type: string, fn: (ev?: unknown) => void): void {
    const list = this.listeners[type];
    if (!list) return;
    const idx = list.indexOf(fn);
    if (idx >= 0) list.splice(idx, 1);
  }

  trigger(type: string, ev: Record<string, unknown> = {}): void {
    const event = {
      preventDefault: () => {},
      stopPropagation: () => {},
      target: this,
      ...ev,
    };
    for (const fn of (this.listeners[type] ?? []).slice()) {
      fn(event);
    }
  }

  focus(): void {
    (globalThis.document as unknown as { activeElement: unknown }).activeElement = this;
  }

  scrollIntoView(): void {
    // 测试桩空操作
  }

  getBoundingClientRect() {
    return { left: 0, top: 0, right: 600, bottom: 400, width: 600, height: 400 };
  }

  findAll(predicate: (n: FakeElement) => boolean): FakeElement[] {
    const out: FakeElement[] = [];
    if (predicate(this)) out.push(this);
    for (const c of this.children) {
      if (c instanceof FakeElement) out.push(...c.findAll(predicate));
    }
    return out;
  }

  findFirst(predicate: (n: FakeElement) => boolean): FakeElement | undefined {
    return this.findAll(predicate)[0];
  }

  textAll(): string {
    if (this.children.length === 0 && this.textContent) return this.textContent;
    return this.children.map((c) => (typeof c === "string" ? c : c.textAll())).join("");
  }
}

export interface FakeDomEnv {
  readonly root: FakeElement;
  readonly body: FakeElement;
  readonly html: FakeElement;
  readonly location: { protocol: string; origin: string; pathname: string; search: string };
  readonly storage: Map<string, string>;
}

export function installFakeDom(initialPath = "/overview"): FakeDomEnv {
  const html = new FakeElement("html");
  const body = new FakeElement("body");
  const root = new FakeElement("div");
  root.setAttribute("id", "app-root");
  body.appendChild(root);
  html.appendChild(body);

  const qIdx = initialPath.indexOf("?");
  const loc = {
    protocol: "http:",
    origin: "http://127.0.0.1:7620",
    pathname: qIdx >= 0 ? initialPath.slice(0, qIdx) : initialPath,
    search: qIdx >= 0 ? initialPath.slice(qIdx) : "",
  };

  const updateLoc = (url: string) => {
    const idx = url.indexOf("?");
    if (idx >= 0) {
      loc.pathname = url.slice(0, idx);
      loc.search = url.slice(idx);
    } else {
      loc.pathname = url;
      loc.search = "";
    }
  };

  const storage = new Map<string, string>();
  const winListeners = new Map<string, Array<(ev?: unknown) => void>>();

  (globalThis as unknown as { document: unknown }).document = {
    documentElement: html,
    body,
    title: "",
    readyState: "complete",
    activeElement: null,
    getElementById: (id: string) => (id === "app-root" ? root : null),
    querySelector: () => null,
    createElement: (tag: string) => new FakeElement(tag),
    createElementNS: (_ns: string, tag: string) => new FakeElement(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeElement("#fragment"),
    addEventListener: () => {},
  };

  (globalThis as unknown as { window: unknown }).window = {
    location: loc,
    innerWidth: 1280,
    innerHeight: 800,
    history: {
      pushState: (_s: unknown, _t: string, url: string) => updateLoc(url),
      replaceState: (_s: unknown, _t: string, url: string) => updateLoc(url),
    },
    localStorage: {
      getItem: (k: string) => storage.get(k) ?? null,
      setItem: (k: string, v: string) => storage.set(k, v),
      removeItem: (k: string) => storage.delete(k),
    },
    addEventListener: (type: string, fn: (ev?: unknown) => void) => {
      const list = winListeners.get(type) ?? [];
      list.push(fn);
      winListeners.set(type, list);
    },
    removeEventListener: (type: string, fn: (ev?: unknown) => void) => {
      const list = winListeners.get(type);
      if (!list) return;
      const idx = list.indexOf(fn);
      if (idx >= 0) list.splice(idx, 1);
    },
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };

  return { root, body, html, location: loc, storage };
}

export async function flushMicrotasks(rounds = 6): Promise<void> {
  for (let i = 0; i < rounds; i++) {
    await new Promise((r) => setTimeout(r, 0));
  }
}
