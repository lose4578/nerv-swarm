// TailScope 断流有界退避重连、store 同步保留实时 members、以及首次异步探测保留用户手选 harness 单测。

import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  AgentPresenceSchema,
  AgentSchema,
  BlockedKind,
  BoardMessageSchema,
  EventRefSchema,
  NodeBeaconSchema,
  NodeLifecycleState,
  NodeSchema,
  NodeTrack,
  PrincipalSchema,
  ProjectSchema,
  QuiesceState,
  RuntimeState,
  ScopeKind,
  StreamKeySchema,
  SwarmSchema,
  TailScopeResponseSchema,
} from "@nerv/sdk-ts";
import {
  HarnessModelCatalogSchema,
  ListNodeHarnessModelsResponseSchema,
  ModelOptionSchema,
} from "@nerv/sdk-ts/v1alpha1";
import { createInitialConsoleState, createOpKey, createStore, OpLedger } from "@nerv/ui-core";
import { createAgentLaunchFields } from "../src/components/agent-launch-fields";
import type { AppContext } from "../src/context";
import {
  mergeChatMembersWithStore,
  mountChatView,
  type LiveAgentPresenceSnapshot,
} from "../src/views/chat";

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
    if (k === "checked") this.checked = true;
  }

  removeAttribute(k: string) {
    delete this.attrs[k];
    if (k === "disabled") this.disabled = false;
    if (k === "checked") this.checked = false;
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
    if (this.tagName === "select" && child instanceof FakeNode && child.tagName === "option") {
      if (this.value === "" || child.attrs.selected !== undefined) {
        this.value = child.value;
      }
    }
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

function installFakeDom() {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  htmlRoot.appendChild(body);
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
    location: { origin: "https://console.example", pathname: "/chat", search: "" },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
}

function tick(ms = 20): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

test("TailScope 异常断流后有界指数退避自动重连并带 afterRef，切作用域与卸载视图时干净中止", async () => {
  installFakeDom();
  const project = create(ProjectSchema, { projectId: "proj-1", name: "测试项目" });
  const swarm1 = create(SwarmSchema, { swarmId: "sw-1", projectId: "proj-1" });
  const swarm2 = create(SwarmSchema, { swarmId: "sw-2", projectId: "proj-1" });
  const worker = create(AgentSchema, {
    agentId: "ag-1",
    swarmId: "sw-1",
    name: "lead",
    role: "coordinator",
    runtimeState: RuntimeState.WAITING,
  });

  const sk1 = create(StreamKeySchema, {
    authorityId: "hub-1",
    kind: ScopeKind.SWARM,
    scopeId: "sw-1",
    epoch: 1n,
  });
  const initMsg = create(BoardMessageSchema, {
    eventUri: "board://hub-1/sw-1/1#1",
    from: "human:owner-1",
    body: "初始消息",
    ref: create(EventRefSchema, { streamKey: sk1, seq: 1n }),
  });
  const liveMsgAfterReconnect = create(BoardMessageSchema, {
    eventUri: "board://hub-1/sw-1/1#2",
    from: "ag-1",
    body: "断流重连后补收消息",
    ref: create(EventRefSchema, { streamKey: sk1, seq: 2n }),
  });

  const tailCalls: Array<{ scopeRef: string; afterSeq?: bigint; aborted: boolean }> = [];
  let sw1Attempts = 0;

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-1",
    principal: create(PrincipalSchema, { ownerId: "owner-1", subjectId: "owner-1" }),
    projects: [project],
    swarms: [swarm1, swarm2],
    agents: [worker],
  });

  const ctx = {
    origin: "https://console.example",
    clientId: "test-tail-reconnect",
    store,
    ledger: new OpLedger(10),
    clients: {
      swarm: {
        getSwarmSnapshot: async (req: { swarmId: string }) => ({
          swarm: req.swarmId === "sw-1" ? swarm1 : swarm2,
          agents: req.swarmId === "sw-1" ? [worker] : [],
        }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async (req: { scopeRef: string }) => ({
          messages: req.scopeRef.includes("sw-1") ? [initMsg] : [],
        }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* (
          req: { scopeRef: string; afterRef?: { seq?: bigint } },
          callOpts?: { signal?: AbortSignal },
        ) {
          const rec = {
            scopeRef: req.scopeRef,
            afterSeq: req.afterRef?.seq,
            aborted: false,
          };
          tailCalls.push(rec);
          callOpts?.signal?.addEventListener("abort", () => {
            rec.aborted = true;
          });
          if (req.scopeRef.includes("sw-1")) {
            sw1Attempts += 1;
            if (sw1Attempts <= 2) {
              throw new Error("simulated network reset");
            }
            yield create(TailScopeResponseSchema, {
              subscriptionId: "sub-3",
              frame: { case: "message", value: liveMsgAfterReconnect },
            });
            await new Promise<void>((resolve) => {
              if (callOpts?.signal?.aborted) resolve();
              else callOpts?.signal?.addEventListener("abort", () => resolve());
            });
            return;
          }
          // sw-2 持续报错以验证 destroy() 清理待触发的重连定时器
          throw new Error("sw-2 transient error");
        },
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {},
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (s: string, id?: string) =>
      createOpKey({ issuer: "hub-1", subjectId: "owner-1", targetScope: s, opId: id }),
    executeOp: async <T,>(_l: string, _k: unknown, fn: () => Promise<T>) => fn(),
  } as unknown as AppContext;

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, {
    swarmId: "sw-1",
    tailReconnectInitialMs: 15,
    tailReconnectMaxMs: 30,
  });
  try {
    // 等待前 2 次断流退避重连（15ms + 30ms）并进入第 3 次成功收帧
    await tick(120);
    assert.equal(sw1Attempts, 3, "TailScope 断流后应按有界退避自动重连至恢复");
    assert.equal(tailCalls[0].afterSeq, undefined, "首次建链不应携带 afterRef");
    assert.equal(tailCalls[1].afterSeq, 1n, "断流重连应携带最新已收消息的 afterRef.seq");
    assert.equal(tailCalls[2].afterSeq, 1n, "连续退避重连应继续携带 afterRef.seq");
    assert.ok(
      host.textAll().includes("断流重连后补收消息"),
      "重连恢复后实时到达的新消息必须立即渲染",
    );

    // 切换到 sw-2：必须立即中止 sw-1 的活跃流，不再为旧作用域重连
    const sw2Btn = host.findAll((n) => n.attrs["data-chat-swarm-item"] === "sw-2")[0];
    assert.ok(sw2Btn, "侧边栏应包含 sw-2 切换按钮");
    sw2Btn.trigger("click");
    await tick(10);
    assert.equal(tailCalls[2].aborted, true, "切换作用域必须中止旧 TailScope 流");
    assert.equal(sw1Attempts, 3, "切换作用域后不得再为旧作用域触发重连");

    // 立即卸载视图：必须清除 sw-2 待执行的重连定时器
    const countAtDestroy = tailCalls.length;
    handle.destroy();
    await tick(80);
    assert.equal(
      tailCalls.length,
      countAtDestroy,
      "卸载视图后必须彻底停止自动重连，不得再发起 TailScope",
    );
  } finally {
    handle.destroy();
  }
});

test("store 订阅更新合理合并 st.agents：保留本地实时 agentPresence、并入新成员、高 epoch/终态以 store 为准", async () => {
  installFakeDom();
  const project = create(ProjectSchema, { projectId: "proj-m", name: "合并测试" });
  const swarm = create(SwarmSchema, { swarmId: "sw-m", projectId: "proj-m" });

  const ag1Stale = create(AgentSchema, {
    agentId: "ag-1",
    swarmId: "sw-m",
    name: "lead-1",
    role: "coordinator",
    nodeId: "node-a",
    runEpoch: 1n,
    stopEpoch: 0n,
    runtimeState: RuntimeState.WAITING,
    turnOpen: false,
    quiesceState: QuiesceState.IDLE,
    blockedKind: BlockedKind.NONE,
  });
  const agNew = create(AgentSchema, {
    agentId: "ag-3",
    swarmId: "sw-m",
    name: "worker-new",
    role: "worker",
    runEpoch: 1n,
    runtimeState: RuntimeState.WAITING,
  });

  // 1. 纯合并函数验证
  const liveMap = new Map<string, LiveAgentPresenceSnapshot>([
    [
      "ag-1",
      {
        runtimeState: RuntimeState.WORKING,
        turnOpen: true,
        quiesceState: QuiesceState.ACTIVE,
        blockedKind: BlockedKind.NONE,
        runEpoch: 1n,
        stopEpoch: 0n,
      },
    ],
  ]);
  const localOnly = create(AgentSchema, {
    agentId: "ag-2",
    swarmId: "sw-m",
    name: "worker-live",
    role: "worker",
    runtimeState: RuntimeState.WORKING,
  });
  const ag1Local = {
    ...ag1Stale,
    name: "",
    runtimeState: RuntimeState.WORKING,
    turnOpen: true,
    quiesceState: QuiesceState.ACTIVE,
  };
  const merged1 = mergeChatMembersWithStore(
    [ag1Local, localOnly],
    [ag1Stale, agNew],
    "sw-m",
    liveMap,
  );
  const m1 = merged1.find((a) => a.agentId === "ag-1")!;
  assert.equal(m1.runtimeState, RuntimeState.WORKING, "陈旧 store 不得回滚本地实时 runtimeState");
  assert.equal(m1.turnOpen, true, "陈旧 store 不得回滚本地实时 turnOpen");
  assert.equal(m1.name, "lead-1", "合并时应补全 store 携带的完整元数据");
  assert.ok(merged1.some((a) => a.agentId === "ag-2"), "仅存在于本地的动态成员必须保留");
  assert.ok(merged1.some((a) => a.agentId === "ag-3"), "store 新增成员必须并入");

  // store 推进到更高 runEpoch（重生）时应以 store 为准并清除旧 live 缓存
  const ag1Respawned = create(AgentSchema, {
    ...ag1Stale,
    runEpoch: 2n,
    runtimeState: RuntimeState.WAITING,
    turnOpen: false,
  });
  const merged2 = mergeChatMembersWithStore(merged1, [ag1Respawned], "sw-m", liveMap);
  assert.equal(merged2.find((a) => a.agentId === "ag-1")?.runEpoch, 2n);
  assert.equal(merged2.find((a) => a.agentId === "ag-1")?.runtimeState, RuntimeState.WAITING);
  assert.equal(liveMap.has("ag-1"), false);

  // 2. 端到端 mountChatView：TailScope 收到 agentPresence(WORKING) 后，陈旧 store.update 绝不覆写
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-1",
    principal: create(PrincipalSchema, { ownerId: "owner-1", subjectId: "owner-1" }),
    projects: [project],
    swarms: [swarm],
    agents: [ag1Stale],
  });

  const ctx = {
    origin: "https://console.example",
    clientId: "test-members-merge",
    store,
    ledger: new OpLedger(10),
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [ag1Stale] }) },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          await tick(10);
          yield create(TailScopeResponseSchema, {
            subscriptionId: "sub-pres",
            frame: {
              case: "agentPresence",
              value: create(AgentPresenceSchema, {
                agentId: "ag-1",
                runtimeState: RuntimeState.WORKING,
                turnOpen: true,
                quiesceState: QuiesceState.ACTIVE,
                blockedKind: BlockedKind.NONE,
              }),
            },
          });
          await new Promise<void>((resolve) => {
            if (callOpts?.signal?.aborted) resolve();
            else callOpts?.signal?.addEventListener("abort", () => resolve());
          });
        },
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {},
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (s: string, id?: string) =>
      createOpKey({ issuer: "hub-1", subjectId: "owner-1", targetScope: s, opId: id }),
    executeOp: async <T,>(_l: string, _k: unknown, fn: () => Promise<T>) => fn(),
  } as unknown as AppContext;

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, { swarmId: "sw-m" });
  try {
    await tick(35);
    assert.ok(host.textAll().includes("WORKING"), "收到实时 agentPresence 后成员列表应显示 WORKING");

    // 模拟在途旧 refreshAll 携带陈旧 WAITING 的 ag-1 与新拉起的 ag-3 回写 store
    store.update((prev) => ({ ...prev, agents: [ag1Stale, agNew] }));
    handle.update();

    const textAfterStaleStore = host.textAll();
    assert.ok(
      textAfterStaleStore.includes("WORKING"),
      "陈旧 store.agents 回写不得将 ag-1 的实时 WORKING 状态覆盖回 WAITING",
    );
    assert.ok(
      textAfterStaleStore.includes("worker-new"),
      "合并陈旧 store.agents 时仍应并入新成员 worker-new",
    );
  } finally {
    handle.destroy();
  }
});

test("agent-launch-fields：首次异步探测完成前用户已手动选择 sdk，探测返回后必须保留用户选择", async () => {
  installFakeDom();
  const nodeA = create(NodeSchema, {
    nodeId: "node-a",
    state: NodeLifecycleState.ACTIVE,
    track: NodeTrack.USER_OWNED,
    online: true,
    beacon: create(NodeBeaconSchema, { harnesses: ["codex", "claude", "sdk"] }),
  });
  const nodeB = create(NodeSchema, {
    nodeId: "node-b",
    state: NodeLifecycleState.ACTIVE,
    track: NodeTrack.USER_OWNED,
    online: true,
    beacon: create(NodeBeaconSchema, { harnesses: ["codex", "sdk"] }),
  });

  const codexCat = create(HarnessModelCatalogSchema, {
    harness: "codex",
    installed: true,
    defaultModel: "gpt-5.4",
    models: [create(ModelOptionSchema, { id: "gpt-5.4", displayName: "GPT-5.4" })],
  });
  const sdkCat = create(HarnessModelCatalogSchema, {
    harness: "sdk",
    installed: true,
    defaultModel: "sdk-worker-v1",
    models: [create(ModelOptionSchema, { id: "sdk-worker-v1", displayName: "SDK Worker v1" })],
  });

  let resolveInitialProbe!: (res: unknown) => void;
  let probeIdx = 0;

  const store = createStore({
    ...createInitialConsoleState("dark"),
    nodes: [nodeA, nodeB],
  });
  const ctx = {
    origin: "https://console.example",
    clientId: "test-launch-preserve",
    store,
    ledger: new OpLedger(10),
    clients: {},
    v1alpha1: {
      agentLifecycle: {
        listNodeHarnessModels: (req: { nodeId: string; refresh: boolean }) => {
          probeIdx += 1;
          if (probeIdx === 1) {
            return new Promise((resolve) => {
              resolveInitialProbe = resolve;
            });
          }
          return Promise.resolve(
            create(ListNodeHarnessModelsResponseSchema, {
              nodeId: req.nodeId,
              harnesses: [codexCat, sdkCat],
            }),
          );
        },
      },
    },
  } as unknown as AppContext;

  const handle = createAgentLaunchFields(ctx, { idPrefix: "preserve" });
  const root = handle.element as unknown as FakeNode;
  const harnessSel = root.findAll((n) => n.attrs["data-launch-field"] === "harness")[0];
  const nodeSel = root.findAll((n) => n.attrs["data-launch-field"] === "nodeId")[0];

  // 初始回退按优先级先选中 codex，此时首次异步探测尚未返回
  assert.equal(handle.getValues().harness, "codex");

  // 用户在首次异步探测返回前手动改选 sdk
  harnessSel.value = "sdk";
  harnessSel.trigger("change");
  assert.equal(handle.getValues().harness, "sdk");

  // 首次异步探测（refresh=false）此时返回 codex + sdk 目录
  resolveInitialProbe(
    create(ListNodeHarnessModelsResponseSchema, {
      nodeId: "node-a",
      harnesses: [codexCat, sdkCat],
    }),
  );
  await tick();

  assert.equal(
    handle.getValues().harness,
    "sdk",
    "首次异步探测返回后必须保留用户已手动选择的 sdk 驱动，不得回覆盖为 codex",
  );
  assert.equal(
    handle.getValues().model,
    "sdk-worker-v1",
    "保留用户手选驱动的同时应刷新并选中该驱动探测出的默认模型",
  );

  // 切换到另一节点 node-b 时，应重置手选标记并按新节点优先级默认选中 codex
  nodeSel.value = "node-b";
  nodeSel.trigger("change");
  await tick();
  assert.equal(handle.getValues().nodeId, "node-b");
  assert.equal(handle.getValues().harness, "codex");

  handle.destroy();
});

test("mergeChatMembersWithStore：按 (runEpoch, stopEpoch) 字典序比较代次，消除交叉代次误判", () => {
  // 场景 1：store 重生至更高 runEpoch=2、stopEpoch=0，local 仍为旧代 runEpoch=1、stopEpoch=5 -> 必须以 store 为准
  const localOlderRunHigherStop = create(AgentSchema, {
    agentId: "ag-cross",
    swarmId: "sw-c",
    name: "worker-1",
    role: "worker",
    runEpoch: 1n,
    stopEpoch: 5n,
    runtimeState: RuntimeState.BLOCKED,
  });
  const storeRespawned = create(AgentSchema, {
    agentId: "ag-cross",
    swarmId: "sw-c",
    name: "worker-1",
    role: "worker",
    runEpoch: 2n,
    stopEpoch: 0n,
    runtimeState: RuntimeState.WAITING,
  });
  const liveMap1 = new Map<string, LiveAgentPresenceSnapshot>([
    [
      "ag-cross",
      {
        runtimeState: RuntimeState.BLOCKED,
        turnOpen: false,
        quiesceState: QuiesceState.IDLE,
        blockedKind: BlockedKind.NONE,
        runEpoch: 1n,
        stopEpoch: 5n,
      },
    ],
  ]);
  const res1 = mergeChatMembersWithStore(
    [localOlderRunHigherStop],
    [storeRespawned],
    "sw-c",
    liveMap1,
  );
  assert.equal(res1[0].runEpoch, 2n, "store 更高 runEpoch 即使 stopEpoch 更低也必须胜出");
  assert.equal(res1[0].stopEpoch, 0n);
  assert.equal(res1[0].runtimeState, RuntimeState.WAITING);
  assert.equal(liveMap1.has("ag-cross"), false, "store 更高代次胜出时应清理旧 livePresence 缓存");

  // 场景 2：local 为更高 runEpoch=2、stopEpoch=0，store 仍为旧代 runEpoch=1、stopEpoch=5 -> 必须保留 local
  const liveMap2 = new Map<string, LiveAgentPresenceSnapshot>();
  const res2 = mergeChatMembersWithStore(
    [storeRespawned],
    [localOlderRunHigherStop],
    "sw-c",
    liveMap2,
  );
  assert.equal(res2[0].runEpoch, 2n, "local 更高 runEpoch 即使 stopEpoch 更低也必须保留");
  assert.equal(res2[0].runtimeState, RuntimeState.WAITING);

  // 场景 3：runEpoch 相等时再比较 stopEpoch，高 stopEpoch 胜出
  const storeHigherStop = create(AgentSchema, {
    ...storeRespawned,
    runEpoch: 2n,
    stopEpoch: 3n,
    runtimeState: RuntimeState.BLOCKED,
  });
  const res3 = mergeChatMembersWithStore([storeRespawned], [storeHigherStop], "sw-c", new Map());
  assert.equal(res3[0].stopEpoch, 3n, "同 runEpoch 时更高 stopEpoch 的 store 必须胜出");
  assert.equal(res3[0].runtimeState, RuntimeState.BLOCKED);

  // 场景 4：livePresence 处于更高 runEpoch=2、stopEpoch=0 时，旧代 store(runEpoch=1, stopEpoch=5, DEAD) 不得覆写 live
  const storeSameAsLocalDead = create(AgentSchema, {
    ...localOlderRunHigherStop,
    runtimeState: RuntimeState.DEAD,
  });
  const liveMap4 = new Map<string, LiveAgentPresenceSnapshot>([
    [
      "ag-cross",
      {
        runtimeState: RuntimeState.WORKING,
        turnOpen: true,
        quiesceState: QuiesceState.ACTIVE,
        blockedKind: BlockedKind.NONE,
        runEpoch: 2n,
        stopEpoch: 0n,
      },
    ],
  ]);
  const res4 = mergeChatMembersWithStore(
    [localOlderRunHigherStop],
    [storeSameAsLocalDead],
    "sw-c",
    liveMap4,
  );
  assert.equal(res4[0].runtimeState, RuntimeState.WORKING, "旧代 DEAD store 不得覆盖更高 runEpoch 的实时 WORKING");
  assert.equal(liveMap4.has("ag-cross"), true);
});

test("startTail：断流前已收到帧（receivedAny=true）时当次 setTimeout 立即重置为初始退避时长", async () => {
  installFakeDom();
  const scheduledDelays: number[] = [];
  const win = (globalThis as unknown as { window: { setTimeout: typeof setTimeout } }).window;
  const origSetTimeout = win.setTimeout;
  win.setTimeout = ((fn: TimerHandler, delay?: number, ...args: unknown[]) => {
    if (typeof delay === "number" && (delay === 20 || delay === 40 || delay === 80)) {
      scheduledDelays.push(delay);
    }
    return origSetTimeout(fn, delay, ...args);
  }) as typeof setTimeout;

  const project = create(ProjectSchema, { projectId: "proj-bo", name: "退避测试" });
  const swarm = create(SwarmSchema, { swarmId: "sw-bo", projectId: "proj-bo" });
  const worker = create(AgentSchema, {
    agentId: "ag-bo",
    swarmId: "sw-bo",
    name: "lead",
    role: "coordinator",
    runtimeState: RuntimeState.WAITING,
  });
  const sk = create(StreamKeySchema, {
    authorityId: "hub-1",
    kind: ScopeKind.SWARM,
    scopeId: "sw-bo",
    epoch: 1n,
  });

  let attempts = 0;
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-1",
    principal: create(PrincipalSchema, { ownerId: "owner-1", subjectId: "owner-1" }),
    projects: [project],
    swarms: [swarm],
    agents: [worker],
  });

  const ctx = {
    origin: "https://console.example",
    clientId: "test-tail-backoff-reset",
    store,
    ledger: new OpLedger(10),
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [worker] }) },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          attempts += 1;
          if (attempts <= 2) {
            // 前两次无帧直接失败：退避依次为 20ms -> 40ms，并把下次传入的 backoffMs 推升到 80ms
            throw new Error(`fail-${attempts}`);
          }
          if (attempts === 3) {
            // 第 3 次先收到有效帧（receivedAny=true）再断流：当次 setTimeout 必须立刻重置为 20ms 而非沿用 80ms！
            yield create(TailScopeResponseSchema, {
              subscriptionId: "sub-reset",
              frame: {
                case: "message",
                value: create(BoardMessageSchema, {
                  eventUri: "board://hub-1/sw-bo/1#1",
                  from: "ag-bo",
                  body: "健康帧后断流",
                  ref: create(EventRefSchema, { streamKey: sk, seq: 1n }),
                }),
              },
            });
            throw new Error("drop-after-frame");
          }
          await new Promise<void>((resolve) => {
            if (callOpts?.signal?.aborted) resolve();
            else callOpts?.signal?.addEventListener("abort", () => resolve());
          });
        },
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {},
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (s: string, id?: string) =>
      createOpKey({ issuer: "hub-1", subjectId: "owner-1", targetScope: s, opId: id }),
    executeOp: async <T,>(_l: string, _k: unknown, fn: () => Promise<T>) => fn(),
  } as unknown as AppContext;

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, {
    swarmId: "sw-bo",
    tailReconnectInitialMs: 20,
    tailReconnectMaxMs: 80,
  });
  try {
    await tick(180);
    assert.equal(attempts, 4, "应完成 2 次无帧退避 + 1 次收帧后立即重置退避重连");
    assert.deepEqual(
      scheduledDelays.slice(0, 3),
      [20, 40, 20],
      "收帧后断流当次 setTimeout 延迟必须立即重置为初始值 20ms，而不是沿用退避后的 80ms",
    );
  } finally {
    handle.destroy();
  }
});
