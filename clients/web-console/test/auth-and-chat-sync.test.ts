// 鉴权门禁不可绕过、清晰中文错误重试、主动登出与对话页成员实时同步单测。

import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  AgentSchema,
  PrincipalSchema,
  ProjectSchema,
  RuntimeState,
  SwarmSchema,
} from "@nerv/sdk-ts";
import { createInitialConsoleState, createOpKey, createStore, OpLedger } from "@nerv/ui-core";
import { hasOpenModal } from "../src/components/modal";
import type { AppContext } from "../src/context";
import { checkAuthAndPromptIfNeeded, logoutSession } from "../src/shell/auth-gate";
import { openAgentDetailDrawer } from "../src/views/agents";
import { mountChatView } from "../src/views/chat";

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  parentNode: FakeNode | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  disabled = false;
  value = "";
  checked = false;
  scrollTop = 0;
  scrollHeight = 0;
  placeholder = "";
  style = { setProperty: () => {} };

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
  }

  get textContent(): string {
    return this.textAll();
  }

  set textContent(v: string) {
    this.children = v ? [v] : [];
  }

  get firstChild() {
    return this.children[0] ?? null;
  }

  get classList() {
    const self = this;
    return {
      add: (c: string) => {
        const set = new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
        set.add(c);
        self.attrs.class = Array.from(set).join(" ");
      },
      remove: (c: string) => {
        const set = new Set((self.attrs.class || "").split(/\s+/).filter(Boolean));
        set.delete(c);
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

  setAttribute(k: string, v: string) {
    this.attrs[k] = v;
    if (k === "disabled") this.disabled = true;
    if (k === "value") this.value = v;
    if (k === "placeholder") this.placeholder = v;
  }

  removeAttribute(k: string) {
    delete this.attrs[k];
    if (k === "disabled") this.disabled = false;
  }

  getAttribute(k: string): string | null {
    return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
  }

  append(...nodes: Array<FakeNode | string>) {
    for (const n of nodes) this.appendChild(n);
  }

  appendChild(child: FakeNode | string) {
    if (child instanceof FakeNode) child.parentNode = this;
    this.children.push(child);
    return child;
  }

  removeChild(child: FakeNode | string) {
    const idx = this.children.indexOf(child);
    if (idx >= 0) {
      this.children.splice(idx, 1);
      if (child instanceof FakeNode) child.parentNode = null;
    }
    return child;
  }

  remove() {
    this.parentNode?.removeChild(this);
  }

  addEventListener(type: string, fn: (ev?: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  trigger(type: string, ev: unknown = { preventDefault() {}, stopPropagation() {} }) {
    for (const fn of this.listeners[type] ?? []) fn(ev);
  }

  findAll(predicate: (n: FakeNode) => boolean): FakeNode[] {
    const out: FakeNode[] = [];
    if (predicate(this)) out.push(this);
    for (const c of this.children) {
      if (c instanceof FakeNode) out.push(...c.findAll(predicate));
    }
    return out;
  }

  textAll(): string {
    return this.children.map((c) => (typeof c === "string" ? c : c.textAll())).join("");
  }
}

function installDom() {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  htmlRoot.appendChild(body);
  const winListeners: Record<string, Array<(ev: unknown) => void>> = {};
  (globalThis as unknown as { document: unknown; window: unknown }).document = {
    documentElement: htmlRoot,
    body,
    activeElement: null,
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeNode("#fragment"),
  };
  (globalThis as unknown as { window: unknown }).window = {
    location: { origin: "https://console.example", pathname: "/overview", search: "" },
    addEventListener: (t: string, fn: (ev: unknown) => void) => {
      (winListeners[t] ??= []).push(fn);
    },
    removeEventListener: (t: string, fn: (ev: unknown) => void) => {
      winListeners[t] = (winListeners[t] ?? []).filter((f) => f !== fn);
    },
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
  return {
    body,
    dispatchKeydown: (key: string) => {
      for (const fn of [...(winListeners.keydown ?? [])]) {
        fn({ key, isComposing: false, preventDefault() {}, stopPropagation() {} });
      }
    },
  };
}

test("强制登录门禁不可按 Esc/遮罩绕过、错误令牌原地展示清晰中文错误、登出后重锁门禁", async () => {
  const { body, dispatchKeydown } = installDom();
  const store = createStore(createInitialConsoleState("dark"));
  const ctx = {
    origin: "https://console.example",
    clientId: "test-auth-gate",
    store,
    ledger: new OpLedger(10),
    pushToast: () => {},
    refreshAll: async () => {},
  } as unknown as AppContext;

  let logoutCalls = 0;
  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.endsWith("/auth/me")) {
      return new Response(JSON.stringify({ code: "ERROR_CODE_AUTH_DENIED", message: "未认证会话" }), {
        status: 401,
        headers: { "content-type": "application/json" },
      });
    }
    if (url.endsWith("/auth/login")) {
      const tok = JSON.parse(String(init?.body || "{}")).token;
      if (tok !== "nbt_good_secret") {
        return new Response(
          JSON.stringify({ code: "ERROR_CODE_AUTH_DENIED", message: "ERROR_CODE_AUTH_DENIED: 认证凭据无效" }),
          { status: 401, headers: { "content-type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({ authenticated: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    if (url.endsWith("/auth/logout")) {
      logoutCalls += 1;
      return new Response(JSON.stringify({ logged_out: true }), { status: 200 });
    }
    return new Response("not found", { status: 404 });
  };

  const gatePromise = checkAuthAndPromptIfNeeded(ctx, { fetch: mockFetch, required: true });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(hasOpenModal(), true);

  // 按 Escape 与点击遮罩不得关闭强制门禁
  dispatchKeydown("Escape");
  const backdrop = body.findAll((n) => n.attrs["data-nerv-modal"] === "true")[0];
  backdrop.trigger("mousedown", { target: backdrop });
  assert.equal(hasOpenModal(), true, "强制登录门禁严禁通过 Esc 或遮罩点击绕过");

  // 错误令牌被拒：原地展示不含 ERROR_CODE_ 的清晰中文错误且门禁不关闭
  const tokenIn = body.findAll((n) => n.attrs["data-modal-field"] === "token")[0];
  const confirmBtn = body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0];
  tokenIn.value = "nbt_bad";
  confirmBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(hasOpenModal(), true, "错误令牌被拒后门禁必须继续保持阻断");
  const errBox = body.findAll((n) => (n.attrs.class || "").includes("modal-error"))[0];
  assert.ok(errBox.textAll().includes("认证凭据无效"));
  assert.equal(errBox.textAll().includes("ERROR_CODE_AUTH_DENIED"), false);

  // 正确令牌放行
  tokenIn.value = "nbt_good_secret";
  confirmBtn.trigger("click");
  assert.equal(await gatePromise, true);
  assert.equal(hasOpenModal(), false);

  // 主动登出调用 /auth/logout 并立刻重弹登录门禁
  const reloginPromise = logoutSession(ctx, { fetch: mockFetch });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(logoutCalls, 1);
  assert.equal(hasOpenModal(), true);
  body.findAll((n) => n.attrs["data-modal-field"] === "token")[0].value = "nbt_good_secret";
  body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0].trigger("click");
  assert.equal(await reloginPromise, true);
});

test("对话页在全 DEAD 阻断态下经 store 同步新拉起的存活 Agent 后立即解除阻断", async () => {
  installDom();
  const project = create(ProjectSchema, { projectId: "proj-1", name: "星穹" });
  const swarm = create(SwarmSchema, { swarmId: "swarm-1", projectId: "proj-1" });
  const deadAg = create(AgentSchema, {
    agentId: "ag-dead",
    swarmId: "swarm-1",
    name: "lead-old",
    role: "coordinator",
    runtimeState: RuntimeState.DEAD,
  });
  const aliveAg = create(AgentSchema, {
    agentId: "ag-alive",
    swarmId: "swarm-1",
    name: "worker-revived",
    role: "worker",
    runtimeState: RuntimeState.WAITING,
  });

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-1",
    principal: create(PrincipalSchema, { ownerId: "owner-1", subjectId: "owner-1" }),
    projects: [project],
    swarms: [swarm],
    agents: [deadAg],
  });

  const ctx = {
    origin: "https://console.example",
    clientId: "test-chat-sync",
    store,
    ledger: new OpLedger(10),
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [deadAg] }) },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: { tailScope: async function* () {}, updateDraft: async () => ({}) },
    },
    v1alpha1: {},
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (s: string, id?: string) => createOpKey({ issuer: "hub-1", subjectId: "owner-1", targetScope: s, opId: id }),
    executeOp: async <T,>(_l: string, _k: unknown, fn: () => Promise<T>) => fn(),
  } as unknown as AppContext;

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, { swarmId: "swarm-1" });
  try {
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(host.findAll((n) => n.attrs["data-chat-no-alive-banner"] === "true").length, 1);

    // 模拟在对话页内拉起新 Agent 并 refreshAll 更新 store.agents
    store.update((prev) => ({ ...prev, agents: [deadAg, aliveAg] }));
    handle.update();

    assert.equal(
      host.findAll((n) => n.attrs["data-chat-no-alive-banner"] === "true").length,
      0,
      "拉起新存活 Agent 后必须立即移除无存活 Agent 阻断横幅",
    );
    const sendBtn = host.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
    assert.equal(sendBtn.disabled, false, "拉起新存活 Agent 后必须立即解锁发送按钮");
  } finally {
    handle.destroy();
  }
});

test("关闭 Agent 详情抽屉时仅中止 L2 流，不得追发 UpdateSurfaceInterest 触发 404", async () => {
  installDom();
  const ag = create(AgentSchema, {
    agentId: "ag-l2-1",
    swarmId: "swarm-1",
    ownerId: "owner-1",
    name: "lead-l2",
    role: "coordinator",
    runtimeState: RuntimeState.WAITING,
  });
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-1",
    principal: create(PrincipalSchema, { ownerId: "owner-1", subjectId: "owner-1" }),
    agents: [ag],
  });

  let streamAborted = false;
  let updateInterestCalls = 0;
  let drawerCleanup: (() => void) | undefined;

  const ctx = {
    origin: "https://console.example",
    clientId: "test-l2-close",
    store,
    ledger: new OpLedger(10),
    clients: {
      swarm: { explainAgent: async () => ({ explanation: undefined }) },
    },
    v1alpha1: {
      surfaceDetail: {
        watchSurfaceDetail: async function* (_req: unknown, opts?: { signal?: AbortSignal }) {
          await new Promise<void>((resolve) => {
            opts?.signal?.addEventListener("abort", () => {
              streamAborted = true;
              resolve();
            });
          });
        },
        updateSurfaceInterest: async () => {
          updateInterestCalls += 1;
          return {};
        },
      },
    },
    openDrawer: (opts: { render: (body: HTMLElement) => (() => void) | void }) => {
      const body = new FakeNode("div");
      const cleanup = opts.render(body as unknown as HTMLElement);
      if (typeof cleanup === "function") drawerCleanup = cleanup;
    },
    closeDrawer: () => {},
    resolveRefCached: async () => {
      throw new Error("unexpected resolveRef");
    },
    pushToast: () => {},
  } as unknown as AppContext;

  openAgentDetailDrawer(ctx, ag);
  await new Promise((r) => setTimeout(r, 15));
  assert.ok(drawerCleanup, "抽屉必须返回清理函数");
  drawerCleanup();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(streamAborted, true, "关闭抽屉必须中止 WatchSurfaceDetail 流");
  assert.equal(updateInterestCalls, 0, "中止 L2 流后严禁再调用 UpdateSurfaceInterest");
});
