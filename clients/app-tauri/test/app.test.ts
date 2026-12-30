// @nerv/app-tauri 全链路单测：桌面壳挂载、自动发现、端点代次切换与旧 SSE dispose、
// 托盘动作响应、浏览器直连 fetch 降级、以及零 innerHTML / CSP / 图标资产门禁。

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import type {
  NervClient,
  SSESubscription,
  StatusResponse,
  SubscribeSSEOptions,
  SwarmDetailResponse,
  SwarmResponse,
} from "@nerv/api-client";
import {
  createDesktopBridge,
  DEFAULT_LOCAL_ENDPOINT,
  mountDesktopShell,
  normalizeEndpointUrl,
} from "../src/index";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

class FakeElement {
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

  get textContent(): string {
    return this.textAll();
  }

  set textContent(v: string) {
    this.children = [v];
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
      for (const grand of child.children.slice()) this.appendChild(grand);
      child.children = [];
      return child;
    }
    if (child instanceof FakeElement) child.parentNode = this;
    this.children.push(child);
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
    for (const fn of (this.listeners[type] ?? []).slice()) fn(event);
  }

  focus(): void {}
  scrollIntoView(): void {}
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
    return this.children.map((c) => (typeof c === "string" ? c : c.textAll())).join("");
  }
}

interface EnvGuard {
  readonly root: FakeElement;
  readonly restore: () => void;
}

function installFakeDomEnv(): EnvGuard {
  const g = globalThis as unknown as {
    document?: unknown;
    window?: unknown;
    __TAURI__?: unknown;
    __TAURI_INTERNALS__?: unknown;
  };
  const prevDoc = g.document;
  const prevWin = g.window;
  const prevTauri = g.__TAURI__;
  const prevInternals = g.__TAURI_INTERNALS__;

  const html = new FakeElement("html");
  const body = new FakeElement("body");
  const root = new FakeElement("div");
  root.setAttribute("id", "app-root");
  root.setAttribute("data-desktop-shell", "true");
  body.appendChild(root);
  html.appendChild(body);

  const storage = new Map<string, string>();

  g.document = {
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

  g.window = {
    location: {
      protocol: "http:",
      origin: "http://tauri.localhost",
      pathname: "/index.html",
      search: "",
    },
    innerWidth: 1220,
    innerHeight: 840,
    history: { pushState: () => {}, replaceState: () => {} },
    localStorage: {
      getItem: (k: string) => storage.get(k) ?? null,
      setItem: (k: string, v: string) => storage.set(k, v),
      removeItem: (k: string) => storage.delete(k),
    },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };

  delete g.__TAURI__;
  delete g.__TAURI_INTERNALS__;

  return {
    root,
    restore: () => {
      g.document = prevDoc;
      g.window = prevWin;
      g.__TAURI__ = prevTauri;
      g.__TAURI_INTERNALS__ = prevInternals;
    },
  };
}

interface TrackedClientRecord {
  readonly baseUrl: string;
  readonly token: string;
  statusCalls: number;
  openedStreams: number;
  closedStreams: number;
}

function createTrackingMockClient(
  baseUrl: string,
  token: string,
  swarmId: string,
  records: TrackedClientRecord[],
): NervClient {
  const rec: TrackedClientRecord = {
    baseUrl,
    token,
    statusCalls: 0,
    openedStreams: 0,
    closedStreams: 0,
  };
  records.push(rec);

  const now = "2026-12-30T09:00:00Z";
  const statusResp: StatusResponse = {
    node_id: "node-mac-1",
    version: "v0.1.4",
    nodes: [],
    swarms: [
      {
        id: swarmId,
        title: `蜂群 ${swarmId}`,
        work_dir: "/workspace/nerv-swarm",
        project_id: "proj-nerv",
        owner_id: "owner-local",
        status: "active",
        head: 1,
        agent_count: 1,
        active_agents: 1,
        working_agents: 1,
        waiting_agents: 0,
        pending_escalations: 0,
        debate_count: 0,
        created_at: now,
        updated_at: now,
      },
    ],
    active_swarms: 1,
    total_swarms: 1,
    updated_at: now,
  };

  const detailResp: SwarmDetailResponse = {
    swarm: {
      id: swarmId,
      title: `蜂群 ${swarmId}`,
      work_dir: "/workspace/nerv-swarm",
      project_id: "proj-nerv",
      owner_id: "owner-local",
      status: "active",
      head: 1,
      created_at: now,
      updated_at: now,
    },
    agents: [],
    debates: [],
    rooms: [],
    arbiter_records: [],
    escalations: [],
    head: 1,
  };

  const makeSub = (opts?: SubscribeSSEOptions): SSESubscription => {
    rec.openedStreams += 1;
    let closed = false;
    opts?.onStateChange?.("open");
    return {
      close: () => {
        if (closed) return;
        closed = true;
        rec.closedStreams += 1;
      },
      get closed() {
        return closed;
      },
      get state() {
        return closed ? "closed" : "open";
      },
    };
  };

  return {
    healthz: async () => ({ ok: true, time: now, node_id: "node-mac-1", version: "v0.1.4" }),
    getStatus: async () => {
      rec.statusCalls += 1;
      return statusResp;
    },
    listSwarms: async () => ({ swarms: statusResp.swarms, agents: [] }),
    getSwarm: async () => detailResp,
    getMessages: async () => ({ messages: [], head: 1, truncated: false }),
    listRooms: async () => ({ rooms: [] }),
    listForumThreads: async () => ({ threads: [] }),
    searchMemory: async () => ({ project_id: "proj-nerv", entries: [] }),
    stopSwarm: async (id: string): Promise<SwarmResponse> => ({
      swarm: { ...detailResp.swarm, id, status: "stopped" },
    }),
    subscribeEvents: (opts: SubscribeSSEOptions) => makeSub(opts),
    subscribeSwarmEvents: (_id: string, opts: SubscribeSSEOptions) => makeSub(opts),
  } as unknown as NervClient;
}

async function flushTicks(n = 8): Promise<void> {
  for (let i = 0; i < n; i++) {
    await new Promise((r) => setTimeout(r, 0));
  }
}

test("Tauri 模式：启动自动发现本地端点、先注册托盘监听、内嵌 web-console、端点代次切换正确 dispose 旧 SSE", async () => {
  const env = installFakeDomEnv();
  const records: TrackedClientRecord[] = [];
  const callOrder: string[] = [];
  const listeners = new Map<string, (ev: { payload: string }) => void>();
  let nativeEndpoint = DEFAULT_LOCAL_ENDPOINT;
  let nativeEpoch = 0;
  let nativeCommittedSeq = 0;
  let discoveredUrl = "http://127.0.0.1:17620";
  const stoppedCalls: Array<{ swarmId: string; authToken: string | null }> = [];

  (globalThis as unknown as { __TAURI__: unknown }).__TAURI__ = {
    event: {
      listen: async (event: string, cb: (ev: { payload: string }) => void) => {
        callOrder.push(`listen:${event}`);
        listeners.set(event, cb);
        return () => {
          listeners.delete(event);
        };
      },
    },
    core: {
      invoke: async (cmd: string, args?: Record<string, unknown>) => {
        callOrder.push(`invoke:${cmd}`);
        if (cmd === "get_desktop_status") {
          return {
            os: "macos",
            arch: "aarch64",
            version: "0.1.4",
            endpoint: {
              endpoint_url: nativeEndpoint,
              endpoint_epoch: nativeEpoch,
              committed_seq: nativeCommittedSeq,
              mode: "local",
              is_https: false,
              is_loopback: true,
            },
            remote_hint: "",
          };
        }
        if (cmd === "discover_local_endpoint") {
          return {
            endpoint_url: discoveredUrl,
            source: "serve-addr",
            addr_file: "/Users/demo/.nerv-swarm/serve.addr",
          };
        }
        if (cmd === "configure_endpoint") {
          const raw = String(args?.endpoint ?? "");
          const ep = args?.expectedEpoch as number | null | undefined;
          if (typeof ep === "number" && ep < nativeEpoch) {
            throw new Error(`stale epoch ${ep} < ${nativeEpoch}`);
          }
          const normalized = normalizeEndpointUrl(raw);
          nativeEpoch = typeof ep === "number" ? ep : nativeEpoch + 1;
          const changed = nativeEndpoint !== normalized;
          nativeEndpoint = normalized;
          nativeCommittedSeq += 1;
          // 模拟 Rust 侧先发出 nerv://endpoint-changed 再返回 invoke，验证不会双挂载
          if (changed) {
            listeners.get("nerv://endpoint-changed")?.({ payload: normalized });
          }
          return {
            endpoint_url: normalized,
            endpoint_epoch: nativeEpoch,
            committed_seq: nativeCommittedSeq,
            mode: normalized.includes("127.0.0.1") ? "local" : "tailscale",
            is_https: normalized.startsWith("https://"),
            is_loopback: normalized.includes("127.0.0.1"),
          };
        }
        if (cmd === "probe_daemon") {
          const target = String(args?.endpoint ?? nativeEndpoint);
          return {
            reachable: true,
            endpoint_url: target,
            version: "v0.1.4",
            node_id: "node-mac-1",
            active_swarms: 1,
            total_swarms: 2,
            latency_ms: 8,
            error: null,
          };
        }
        if (cmd === "stop_swarm") {
          stoppedCalls.push({
            swarmId: String(args?.swarmId ?? ""),
            authToken: (args?.authToken as string | null) ?? null,
          });
          return {
            endpoint_url: nativeEndpoint,
            swarm_id: String(args?.swarmId ?? ""),
            status: "stopped",
            title: "目标蜂群",
          };
        }
        throw new Error(`unexpected tauri command: ${cmd}`);
      },
    },
  };

  try {
    const shell = await mountDesktopShell({
      root: env.root as unknown as HTMLElement,
      disableStreams: false,
      createClient: (baseUrl, token) =>
        createTrackingMockClient(baseUrl, token, "sw_desktop_1", records),
    });
    assert.ok(shell, "应成功挂载桌面外壳");
    await flushTicks();

    // 1. 验证托盘监听优先于任何 IPC 状态/发现调用注册
    assert.equal(callOrder[0], "listen:nerv://tray-action");
    assert.equal(callOrder[1], "listen:nerv://endpoint-changed");

    // 2. 验证自动发现 serve.addr 端点生效并成功内嵌 @nerv/web-console
    assert.equal(shell.getEndpoint(), "http://127.0.0.1:17620");
    assert.equal(records.length, 1, "启动同步不得触发重复双挂载");
    assert.equal(records[0].baseUrl, "http://127.0.0.1:17620");
    assert.ok(records[0].openedStreams >= 1, "首次挂载应建立 SSE 流订阅");

    const embeddedShell = env.root.findFirst((n) => n.classList.contains("shell-embedded"));
    assert.ok(embeddedShell, "必须以 embeddedInDesktop: true 内嵌 @nerv/web-console");
    assert.ok(env.root.textAll().includes("v0.1.4 · node-mac-1 · 1/2 swarms · 8ms"));

    // 3. 验证切换端点时原子 dispose() 旧控制台（关闭全部旧 SSE 流）并重建新实例
    const firstConsole = shell.getConsoleHandle();
    const ok = await shell.switchEndpoint("http://100.64.0.9:7620", "secret-tok-1");
    await flushTicks();
    assert.equal(ok, true);
    assert.equal(shell.getEndpoint(), "http://100.64.0.9:7620");
    assert.equal(shell.getToken(), "secret-tok-1");
    assert.equal(records.length, 2, "切端点不得因自发事件造成重复重建");
    assert.equal(
      records[0].closedStreams,
      records[0].openedStreams,
      "切端点后旧控制台全部 SSE 订阅必须彻底关闭，零泄漏",
    );
    assert.equal(records[1].baseUrl, "http://100.64.0.9:7620");
    assert.equal(records[1].token, "secret-tok-1");
    assert.notEqual(shell.getConsoleHandle(), firstConsole);

    // 4. 非法协议 URL 切换被拒且不破坏当前控制台与端点
    const badOk = await shell.switchEndpoint("ftp://bad.host:21");
    assert.equal(badOk, false);
    assert.equal(shell.getEndpoint(), "http://100.64.0.9:7620");
    assert.equal(records.length, 2);

    // 5. 验证托盘动作：refresh 刷新当前控制台、stop-swarm 停止当前活跃蜂群
    const beforeRefresh = records[1].statusCalls;
    listeners.get("nerv://tray-action")?.({ payload: "refresh" });
    await flushTicks();
    assert.ok(
      records[1].statusCalls > beforeRefresh,
      "托盘 refresh 应调用 activeConsole.refreshAll()",
    );

    listeners.get("nerv://tray-action")?.({ payload: "stop-swarm" });
    await flushTicks();
    assert.deepEqual(stoppedCalls, [{ swarmId: "sw_desktop_1", authToken: "secret-tok-1" }]);
    assert.ok(env.root.textAll().includes("v0.1.4"));

    // 6. 验证仅更新 Token 也会原子 dispose 旧控制台并带新 Token 重建
    await shell.setAuthToken("secret-tok-2");
    await flushTicks();
    assert.equal(records.length, 3);
    assert.equal(records[1].closedStreams, records[1].openedStreams);
    assert.equal(records[2].token, "secret-tok-2");

    // 7. 验证点击“自动发现”按钮切换到新的 serve.addr 端点并关闭旧 SSE
    discoveredUrl = "http://127.0.0.1:17625";
    const discoverBtn = env.root.findFirst((n) => n.attrs["data-desktop-discover"] === "true");
    assert.ok(discoverBtn, "顶部连接栏必须存在自动发现按钮");
    discoverBtn.trigger("click");
    await flushTicks();
    assert.equal(shell.getEndpoint(), "http://127.0.0.1:17625");
    assert.equal(records.length, 4);
    assert.equal(records[2].closedStreams, records[2].openedStreams);

    // 8. 验证外部 Rust 广播 nerv://endpoint-changed 时同步端点并原子重建控制台
    listeners.get("nerv://endpoint-changed")?.({ payload: "http://127.0.0.1:17630" });
    await flushTicks();
    assert.equal(shell.getEndpoint(), "http://127.0.0.1:17630");
    assert.equal(records.length, 5);
    assert.equal(records[3].closedStreams, records[3].openedStreams);

    shell.dispose();
    assert.equal(records[4].closedStreams, records[4].openedStreams);
  } finally {
    env.restore();
  }
});

test("浏览器降级模式：无 __TAURI__ 时直连 fetch 探活、401 鉴权提示、代次保护与停止蜂群", async () => {
  const env = installFakeDomEnv();
  const fetchCalls: Array<{ url: string; method: string; auth: string | null }> = [];
  let requireToken = false;

  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const method = init?.method || "GET";
    const headers = new Headers(init?.headers);
    const auth = headers.get("Authorization");
    fetchCalls.push({ url, method, auth });

    if (url.endsWith("/healthz")) {
      return new Response(
        JSON.stringify({ ok: true, time: "2026-12-30T09:00:00Z", node_id: "local", version: "v0.1.4" }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.endsWith("/v1/status")) {
      if (requireToken && auth !== "Bearer good-tok") {
        return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401 });
      }
      return new Response(
        JSON.stringify({
          node_id: "local",
          version: "v0.1.4",
          nodes: [],
          swarms: [
            {
              id: "sw_browser_1",
              title: "浏览器降级蜂群",
              work_dir: "/tmp/repo",
              project_id: "p1",
              owner_id: "owner",
              status: "active",
              head: 1,
              agent_count: 1,
              active_agents: 1,
              working_agents: 0,
              waiting_agents: 1,
              pending_escalations: 0,
              debate_count: 0,
              created_at: "2026-12-30T09:00:00Z",
              updated_at: "2026-12-30T09:00:00Z",
            },
          ],
          active_swarms: 1,
          total_swarms: 1,
          updated_at: "2026-12-30T09:00:00Z",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.includes("/v1/swarms/sw_browser_1/stop") && method === "POST") {
      return new Response(
        JSON.stringify({
          swarm: {
            id: "sw_browser_1",
            title: "浏览器降级蜂群",
            work_dir: "/tmp/repo",
            project_id: "p1",
            owner_id: "owner",
            status: "stopped",
            head: 1,
            created_at: "2026-12-30T09:00:00Z",
            updated_at: "2026-12-30T09:00:00Z",
          },
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }
    if (url.includes("/v1/swarms")) {
      return new Response(JSON.stringify({ swarms: [], agents: [] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return new Response(JSON.stringify({ rooms: [], threads: [], entries: [] }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };

  try {
    // 1. 直接验证 createDesktopBridge 在浏览器降级下的完整能力与代次保护
    const bridge = createDesktopBridge({ fetch: mockFetch });
    assert.equal(bridge.isNative(), false);

    const discovered = await bridge.discoverLocalEndpoint();
    assert.equal(discovered.endpoint_url, DEFAULT_LOCAL_ENDPOINT);
    assert.equal(discovered.source, "default");

    await bridge.configureEndpoint("http://127.0.0.1:7620", 2);
    await assert.rejects(
      () => bridge.configureEndpoint("ftp://bad.local", 3),
      /仅支持 http\/https/,
    );
    // 即使 epoch 3 非法被拒，水位也应推进至 3，阻断迟到的 epoch 2
    await assert.rejects(
      () => bridge.configureEndpoint("http://127.0.0.1:7621", 2),
      /过期的端点切换代次/,
    );

    requireToken = true;
    const probe401 = await bridge.probeDaemon("http://127.0.0.1:7620");
    assert.equal(probe401.reachable, true);
    assert.match(probe401.error || "", /401/);

    const probeOk = await bridge.probeDaemon("http://127.0.0.1:7620", "good-tok");
    assert.equal(probeOk.reachable, true);
    assert.equal(probeOk.error, null);
    assert.equal(probeOk.active_swarms, 1);

    const stopped = await bridge.stopSwarm("sw_browser_1", "good-tok");
    assert.equal(stopped.swarm_id, "sw_browser_1");
    assert.equal(stopped.status, "stopped");
    assert.ok(
      fetchCalls.some(
        (c) =>
          c.url === "http://127.0.0.1:7620/v1/swarms/sw_browser_1/stop" &&
          c.method === "POST" &&
          c.auth === "Bearer good-tok",
      ),
    );

    // 2. 验证 mountDesktopShell 在浏览器模式下挂载并可点击 Token 抽屉与停止按钮
    requireToken = false;
    const records: TrackedClientRecord[] = [];
    const shell = await mountDesktopShell({
      root: env.root as unknown as HTMLElement,
      disableStreams: true,
      fetch: mockFetch,
      createClient: (baseUrl, token) =>
        createTrackingMockClient(baseUrl, token, "sw_browser_1", records),
    });
    assert.ok(shell);
    await shell.getConsoleHandle()?.refreshAll();

    const tokenPanel = env.root.findFirst((n) => n.attrs["data-desktop-token-panel"] === "true");
    const tokenBtn = env.root.findFirst((n) => n.attrs["data-desktop-token-toggle"] === "true");
    assert.ok(tokenPanel && tokenBtn);
    assert.equal(tokenPanel.classList.contains("hidden"), true);
    tokenBtn.trigger("click");
    assert.equal(tokenPanel.classList.contains("hidden"), false);

    const res = await shell.stopActiveSwarm();
    assert.equal(res?.swarm_id, "sw_browser_1");
    assert.equal(res?.status, "stopped");

    shell.dispose();
  } finally {
    env.restore();
  }
});

test("安全与资产门禁：零 innerHTML / 零 inline style / 严格 CSP / 无旧依赖与无损图标存在", () => {
  const forbidden = [
    "dangerouslySetInnerHTML",
    "innerHTML",
    "outerHTML",
    "insertAdjacentHTML",
    "document.write",
    "@nerv/sdk-ts",
    "@bufbuild/protobuf",
    "navigator.credentials",
    "unsafe-inline",
    "unsafe-eval",
  ];

  const srcDir = path.join(rootDir, "src");
  const tsFiles = fs
    .readdirSync(srcDir)
    .filter((f) => f.endsWith(".ts"))
    .map((f) => path.join(srcDir, f));
  assert.ok(tsFiles.length >= 4, "src 目录文件数量异常");

  for (const full of tsFiles) {
    const rel = path.relative(rootDir, full);
    const code = fs
      .readFileSync(full, "utf8")
      .replace(/\/\*[\s\S]*?\*\//g, "")
      .replace(/\/\/.*$/gm, "");
    assert.equal(
      /\bstyle\s*:\s*["'`]/.test(code) || /setAttribute\(\s*["']style["']/.test(code),
      false,
      `${rel} 严禁写入内联 style 属性`,
    );
    for (const sym of forbidden) {
      assert.equal(code.includes(sym), false, `${rel} 严禁包含禁止符号 ${sym}`);
    }
  }

  // index.html 与 tauri.conf.json CSP 门禁
  const indexHtml = fs.readFileSync(path.join(rootDir, "index.html"), "utf8");
  assert.ok(indexHtml.includes("Content-Security-Policy"));
  assert.ok(indexHtml.includes('data-desktop-shell="true"'));
  assert.equal(/\sstyle\s*=\s*["']/.test(indexHtml), false);
  assert.equal(indexHtml.includes("unsafe-inline"), false);
  assert.equal(indexHtml.includes("unsafe-eval"), false);

  const tauriConf = JSON.parse(
    fs.readFileSync(path.join(rootDir, "src-tauri", "tauri.conf.json"), "utf8"),
  ) as {
    productName: string;
    identifier: string;
    app: { security: { csp: string }; windows: Array<{ title: string }> };
    bundle: { macOS: { minimumSystemVersion: string }; targets: string[] };
  };
  assert.equal(tauriConf.productName, "Nerv Desktop");
  assert.equal(tauriConf.identifier, "dev.nerv.desktop");
  assert.equal(tauriConf.bundle.macOS.minimumSystemVersion, "13.0");
  assert.deepEqual(tauriConf.bundle.targets, ["app"]);
  assert.equal(tauriConf.app.windows[0].title, "Nerv Desktop — nerv-swarm 控制台");
  assert.equal(tauriConf.app.security.csp.includes("unsafe-inline"), false);
  assert.equal(tauriConf.app.security.csp.includes("unsafe-eval"), false);

  // 验证彻底移除旧 Keychain / TCB 文件与重型密码学依赖
  for (const removed of [
    "tcb.html",
    "src/tcb-app.ts",
    "src/session.ts",
    "static/tcb.css",
    "src-tauri/src/keychain.rs",
    "src-tauri/src/tcb_window.rs",
  ]) {
    assert.equal(fs.existsSync(path.join(rootDir, removed)), false, `应彻底移除旧文件 ${removed}`);
  }

  const cargoToml = fs.readFileSync(path.join(rootDir, "src-tauri", "Cargo.toml"), "utf8");
  for (const crate of ["ed25519-dalek", "base64", "hex", "rand", "sha2"]) {
    assert.equal(cargoToml.includes(crate), false, `Cargo.toml 应彻底移除 ${crate}`);
  }

  // 验证 Rust 侧仅暴露 5 个核心 IPC 命令
  const libRs = fs.readFileSync(path.join(rootDir, "src-tauri", "src", "lib.rs"), "utf8");
  for (const cmd of [
    "commands::get_desktop_status",
    "commands::discover_local_endpoint",
    "commands::configure_endpoint",
    "commands::probe_daemon",
    "commands::stop_swarm",
  ]) {
    assert.ok(libRs.includes(cmd), `lib.rs 应注册命令 ${cmd}`);
  }

  // 验证 5 个 macOS 图标文件完整无损存在
  for (const iconFile of ["32x32.png", "128x128.png", "128x128@2x.png", "icon.png", "icon.icns"]) {
    const p = path.join(rootDir, "src-tauri", "icons", iconFile);
    assert.ok(fs.existsSync(p) && fs.statSync(p).size > 100, `缺失有效图标文件 ${iconFile}`);
  }
});
