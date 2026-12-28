import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentExplanationSchema,
  AgentSchema,
  BoardMessageSchema,
  DelegationSchema,
  EventRefSchema,
  GetCapabilitiesResponseSchema,
  GetMeshOverviewResponseSchema,
  GetSwarmSnapshotResponseSchema,
  ListInboxResponseSchema,
  NodeLifecycleState,
  NodeSchema,
  NodeTrack,
  PrincipalKind,
  PrincipalSchema,
  ProjectSchema,
  QuiesceState,
  RevocationPhase,
  RoomParticipantSchema,
  RoomRhythm,
  RoomRole,
  RoomSummarySchema,
  RuntimeState,
  ScopeConfigSchema,
  ScopeKind,
  StopPhase,
  SwarmBriefSchema,
  AgentPresenceSchema,
  SwarmSchema,
  SwarmSummarySchema,
  TailScopeResponseSchema,
  TopologyEdgeSchema,
} from "@nerv/sdk-ts";
import { PeerStatusSchema, SwarmHomeSchema } from "@nerv/sdk-ts/v1alpha1";
import {
  buildSwarmAgentGraph,
  createInitialConsoleState,
  createOpKey,
  createStore,
  encodeDmChannel,
  OpLedger,
  replaceActiveStops,
  type ConsoleState,
} from "@nerv/ui-core";
import { mountSwarmGraph } from "../src/components/swarm-graph";
import { mountConsoleApp, resolveTopbarStopScope } from "../src/console-app";
import type { AppContext, DrawerRequest } from "../src/context";
import { parseRoute, SECTION_TITLES } from "../src/shell/router";
import { mountChatView } from "../src/views/chat";
import { renderOverviewView } from "../src/views/overview";
import { mountSwarmMapView } from "../src/views/swarm-map";

// 轻量级 Node DOM + SVG 桩，完整支持 SVG viewBox、类切换、事件派发与零内联 style 校验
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

  querySelectorAll(): FakeNode[] {
    return [];
  }

  addEventListener(type: string, fn: (ev?: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  removeEventListener(type: string, fn: (ev?: unknown) => void) {
    const list = this.listeners[type];
    if (!list) return;
    const idx = list.indexOf(fn);
    if (idx >= 0) list.splice(idx, 1);
  }

  trigger(type: string, ev: unknown = { preventDefault() {}, stopPropagation() {} }) {
    for (const fn of (this.listeners[type] ?? []).slice()) fn(ev);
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

function installFakeEnv(initialPath = "/map"): {
  dispatchWindowKeydown: (ev: { key: string; isComposing?: boolean }) => void;
} {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  const winListeners: Record<string, Array<(ev: unknown) => void>> = {};

  (globalThis as unknown as { document: unknown }).document = {
    documentElement: htmlRoot,
    body,
    title: "",
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (t: string) => t,
    createDocumentFragment: () => new FakeNode("fragment"),
    getElementById: () => null,
    querySelector: () => null,
  };

  (globalThis as unknown as { window: unknown }).window = {
    location: { origin: "http://127.0.0.1:8080", pathname: initialPath, search: "" },
    history: { pushState: () => {}, replaceState: () => {} },
    localStorage: { getItem: () => null, setItem: () => {} },
    addEventListener: (type: string, fn: (ev: unknown) => void) => {
      (winListeners[type] ??= []).push(fn);
    },
    removeEventListener: (type: string, fn: (ev: unknown) => void) => {
      const list = winListeners[type];
      if (!list) return;
      const idx = list.indexOf(fn);
      if (idx >= 0) list.splice(idx, 1);
    },
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };

  return {
    dispatchWindowKeydown: (ev) => {
      const full = { preventDefault() {}, isComposing: false, ...ev };
      for (const fn of (winListeners["keydown"] ?? []).slice()) fn(full);
    },
  };
}

async function flushMicrotasks(rounds = 8): Promise<void> {
  for (let i = 0; i < rounds; i++) {
    await new Promise((r) => setTimeout(r, 0));
  }
}

function makeRichConsoleState(): ConsoleState {
  const base = createInitialConsoleState("dark");
  const state: ConsoleState = {
    ...base,
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, {
      issuer: "hub-alpha",
      subjectId: "user-alice",
      ownerId: "owner-alice",
      kind: PrincipalKind.HUMAN,
    }),
    projects: [
      create(ProjectSchema, { projectId: "proj-core", name: "核心引擎", ownerId: "owner-alice" }),
      create(ProjectSchema, { projectId: "proj-ui", name: "星图工作台", ownerId: "owner-alice" }),
    ],
    swarms: [
      create(SwarmSchema, {
        swarmId: "sw-1",
        projectId: "proj-core",
        authorityId: "hub-alpha",
        brief: create(SwarmBriefSchema, { swarmId: "sw-1", title: "分布式索引" }),
      }),
      create(SwarmSchema, {
        swarmId: "sw-2",
        projectId: "proj-ui",
        authorityId: "hub-alpha",
        brief: create(SwarmBriefSchema, { swarmId: "sw-2", title: "可视化前端" }),
      }),
    ],
    dashboard: {
      ...base.dashboard,
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "sw-1",
          projectId: "proj-core",
          statusBadge: "working",
          workingAgents: 2,
          waitingAgents: 1,
        }),
        create(SwarmSummarySchema, {
          swarmId: "sw-2",
          projectId: "proj-ui",
          statusBadge: "stopped",
          workingAgents: 0,
          waitingAgents: 1,
        }),
      ],
    },
    agents: [
      create(AgentSchema, {
        agentId: "ag-coord",
        swarmId: "sw-1",
        name: "lead-coord",
        role: "coordinator",
        harness: "claude",
        model: "sonnet-4",
        ownerId: "owner-alice",
        nodeId: "node-gpu1",
        runtimeState: RuntimeState.WORKING,
        turnOpen: true,
        quiesceState: QuiesceState.BACKGROUND_ACTIVE,
      }),
      create(AgentSchema, {
        agentId: "ag-w1",
        swarmId: "sw-1",
        name: "worker-api",
        role: "worker",
        harness: "codex",
        model: "gpt-5",
        ownerId: "owner-alice",
        nodeId: "node-cpu2",
        runtimeState: RuntimeState.WAITING,
        quiesceState: QuiesceState.QUIESCENT,
      }),
      create(AgentSchema, {
        agentId: "ag-dead",
        swarmId: "sw-1",
        name: "retired-monitor",
        role: "monitor",
        harness: "claude",
        ownerId: "owner-alice",
        nodeId: "node-cpu2",
        runtimeState: RuntimeState.DEAD,
      }),
      create(AgentSchema, {
        agentId: "ag-ui",
        swarmId: "sw-2",
        name: "ui-lead",
        role: "coordinator",
        harness: "claude",
        ownerId: "owner-alice",
        nodeId: "node-gpu1",
        runtimeState: RuntimeState.WAITING,
      }),
    ],
    nodes: [
      create(NodeSchema, {
        nodeId: "node-gpu1",
        ownerId: "owner-alice",
        track: NodeTrack.USER_OWNED,
        state: NodeLifecycleState.ACTIVE,
        directLatencyMs: 9,
        online: true,
      }),
      create(NodeSchema, {
        nodeId: "node-cpu2",
        ownerId: "owner-alice",
        track: NodeTrack.TAGGED,
        state: NodeLifecycleState.ACTIVE,
        directLatencyMs: 24,
        online: true,
      }),
    ],
    topologyEdges: [
      create(TopologyEdgeSchema, {
        fromNodeId: "node-gpu1",
        toNodeId: "node-cpu2",
        direct: true,
        latencyMs: 15,
      }),
    ],
    swarmHomes: [
      create(SwarmHomeSchema, { swarmId: "sw-1", homeNodeId: "node-gpu1", homeEpoch: 1n }),
      create(SwarmHomeSchema, { swarmId: "sw-2", homeNodeId: "node-gpu1", homeEpoch: 1n }),
    ],
    rooms: [
      create(RoomSummarySchema, {
        roomScopeRef: "room://hub-alpha/rm-cross",
        projectId: "proj-core",
        config: create(ScopeConfigSchema, {
          preset: "room_blind_round",
          scopeKind: ScopeKind.ROOM,
          scopeId: "rm-cross",
          topic: "跨群接口评审",
          rhythm: RoomRhythm.BLIND_ROUND,
          participants: [
            create(RoomParticipantSchema, { participantId: "ag-coord", role: RoomRole.MODERATOR }),
            create(RoomParticipantSchema, { participantId: "ag-ui", role: RoomRole.MEMBER }),
          ],
        }),
      }),
    ],
    peers: [
      create(PeerStatusSchema, {
        peerOwnerId: "owner-bob",
        peerAuthorityId: "hub-bob",
        authEpoch: 2n,
        revocationPhase: RevocationPhase.ACTIVE,
      }),
    ],
    delegations: [
      create(DelegationSchema, {
        delegationId: "del-1",
        ownerId: "owner-bob",
        projects: ["proj-core"],
        actions: ["agent.spawn"],
      }),
    ],
  };

  return replaceActiveStops(state, {
    "swarm:sw-2": {
      scopeKey: "swarm:sw-2",
      scopeKind: "swarm",
      targetId: "sw-2",
      phase: StopPhase.STOPPED,
      stopEpoch: 3n,
    },
  });
}

function makeMockContext(
  state: ConsoleState,
  overrides: {
    readMessages?: (req: unknown) => Promise<{ messages: ReturnType<typeof create<typeof BoardMessageSchema>>[] }>;
    tailScope?: (req: unknown, callOpts?: { signal?: AbortSignal }) => AsyncGenerator<unknown>;
    onNavigate?: (p: string) => void;
    onOpenDrawer?: (req: DrawerRequest) => void;
    onOpenStopGate?: (scope: unknown) => void;
  } = {},
): {
  ctx: AppContext;
  navigated: string[];
  openedDrawers: DrawerRequest[];
  stopScopes: unknown[];
} {
  const store = createStore(state);
  const ledger = new OpLedger(50);
  const navigated: string[] = [];
  const openedDrawers: DrawerRequest[] = [];
  const stopScopes: unknown[] = [];

  const defaultTail = async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
    await new Promise<void>((resolve) => {
      if (callOpts?.signal?.aborted) return resolve();
      callOpts?.signal?.addEventListener("abort", () => resolve());
    });
  };

  const ctx: AppContext = {
    origin: "http://127.0.0.1:8080",
    clientId: "test-client",
    store,
    ledger,
    clients: {
      diagnostic: {
        explainAgent: async ({ agentId }: { agentId: string }) => ({
          explanation: create(AgentExplanationSchema, { agentId, swarmId: "sw-1", nodeId: "node-gpu1" }),
        }),
      },
      swarm: {
        getSwarmSnapshot: async ({ swarmId }: { swarmId: string }) =>
          create(GetSwarmSnapshotResponseSchema, {
            swarm: store.get().swarms.find((s) => s.swarmId === swarmId),
            agents: store.get().agents.filter((a) => a.swarmId === swarmId),
          }),
      },
      collab: {
        readMessages: overrides.readMessages ?? (async () => ({ messages: [] })),
        readDirectMessages: async () => ({ messages: [] }),
        listChannels: async () => ({ channels: [] }),
        resolveRef: async () => ({}),
      },
      stream: {
        tailScope: overrides.tailScope ?? defaultTail,
        updateDraft: async () => ({}),
      },
    } as never,
    v1alpha1: {
      surfaceDetail: {
        watchAgentSurface: defaultTail,
        updateSurfaceInterest: async () => ({}),
      },
      operator: {
        getOperatorSession: async () => ({ enabled: false }),
      },
    } as never,
    navigate: (p: string) => {
      navigated.push(p);
      overrides.onNavigate?.(p);
    },
    openDrawer: (req: DrawerRequest) => {
      openedDrawers.push(req);
      overrides.onOpenDrawer?.(req);
    },
    closeDrawer: () => {},
    openStopGate: (scope) => {
      stopScopes.push(scope);
      overrides.onOpenStopGate?.(scope);
    },
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (targetScope: string, opId?: string) =>
      createOpKey({ issuer: "hub-alpha", subjectId: "user-alice", targetScope, opId }),
    executeOp: async (_label, _key, call) => call(),
    lookupOp: async () => undefined,
    resolveRefCached: async () => ({}) as never,
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {},
    dispose: () => {},
  };

  return { ctx, navigated, openedDrawers, stopScopes };
}

test("路由解析 /map 与 /map/:swarmId、顶栏 STOP 作用域与侧栏/快捷键导航", async () => {
  installFakeEnv("/map/sw-1");

  const r1 = parseRoute("/map");
  assert.equal(r1.section, "map");
  assert.equal(r1.param, undefined);
  assert.equal(SECTION_TITLES.map, "蜂群图谱");
  assert.deepEqual(resolveTopbarStopScope(r1), { kind: "global" });

  const r2 = parseRoute("/map/sw-1");
  assert.equal(r2.section, "map");
  assert.equal(r2.param, "sw-1");
  assert.deepEqual(resolveTopbarStopScope(r2), { kind: "swarm", targetId: "sw-1" });

  const env = installFakeEnv("/overview");
  const root = new FakeNode("div");
  const rich = makeRichConsoleState();
  const app = mountConsoleApp(root as unknown as HTMLElement, {
    disableStreams: true,
    useMemoryRouter: true,
    initialPath: "/overview",
    clients: {
      diagnostic: {
        getCapabilities: async () =>
          create(GetCapabilitiesResponseSchema, { authorityId: "hub-alpha", principal: rich.principal }),
        listCapabilityEvidence: async () => ({ items: [] }),
        listOperations: async () => ({ results: [] }),
        getCacheMetrics: async () => ({ metrics: [] }),
      },
      swarm: {
        getMeshOverview: async () =>
          create(GetMeshOverviewResponseSchema, { swarms: rich.dashboard.swarms.slice() }),
        listSwarms: async () => ({ swarms: rich.swarms.slice() }),
        listAgents: async () => ({ agents: rich.agents.slice() }),
        listProjects: async () => ({ projects: rich.projects.slice() }),
        getSwarmSnapshot: async ({ swarmId }: { swarmId: string }) =>
          create(GetSwarmSnapshotResponseSchema, {
            swarm: rich.swarms.find((s) => s.swarmId === swarmId),
            agents: rich.agents.filter((a) => a.swarmId === swarmId),
          }),
      },
      inbox: { listInbox: async () => create(ListInboxResponseSchema, { items: [] }) },
      mesh: { listNodes: async () => ({ nodes: rich.nodes.slice() }), getTopology: async () => ({ edges: [] }) },
      collab: {
        listRooms: async () => ({ rooms: rich.rooms.slice() }),
        readMessages: async () => ({ messages: [] }),
        listChannels: async () => ({ channels: [] }),
      },
      federation: {
        listProposals: async () => ({ proposals: [], myCardIds: {} }),
        listDelegations: async () => ({ delegations: [] }),
      },
      stream: {
        tailScope: async function* () {},
      },
    } as never,
    v1alpha1: {
      agentLifecycle: { listProfiles: async () => ({ profiles: [] }) },
      federationAdmin: { listPeers: async () => ({ peers: [] }) },
      homePlacement: { listSwarmHomes: async () => ({ homes: rich.swarmHomes.slice() }) },
      preference: { getUserPreferenceDoc: async () => ({}) },
    } as never,
  });
  assert.ok(app);
  await app.ctx.refreshAll();
  await flushMicrotasks();

  // 左侧导航包含「蜂群图谱」入口
  const mapNavBtn = root.findAll((n) => n.attrs["data-rail-section"] === "map");
  assert.equal(mapNavBtn.length, 1);

  // g m 快捷键跳转 /map 渲染蜂群星图
  env.dispatchWindowKeydown({ key: "g" });
  env.dispatchWindowKeydown({ key: "m" });
  await flushMicrotasks();
  assert.equal(root.findAll((n) => n.attrs["data-map-view"] === "inter-swarm").length, 1);

  // 下钻 /map/sw-1 面包屑展示人类可读项目名（不裸露 sw-1）
  app.ctx.navigate("/map/sw-1");
  await flushMicrotasks();
  const crumb = root.findAll((n) => n.attrs["data-topbar-crumb-param"] === "true");
  assert.equal(crumb.length, 1);
  assert.equal(crumb[0].textAll(), "核心引擎");

  app.destroy();
});

test("SwarmGraph SVG 渲染器：纯 viewBox 缩放、零内联 style、悬停邻域高亮与脉冲呼吸标记", () => {
  installFakeEnv("/map/sw-1");
  const state = makeRichConsoleState();
  const nowMs = 1_750_000_000_000;
  const msg = create(BoardMessageSchema, {
    ref: create(EventRefSchema, { seq: 11n }),
    channel: "main",
    from: "ag-coord",
    resolvedMentions: ["ag-w1"],
    body: "实时推送协作任务",
    createdAt: create(TimestampSchema, { seconds: BigInt(Math.floor(nowMs / 1000)), nanos: 0 }),
  });

  const graph = buildSwarmAgentGraph(state, "sw-1", [msg], { nowMs });
  const host = new FakeNode("div");
  let clickedEdgeId = "";
  const handle = mountSwarmGraph(host as unknown as HTMLElement, graph, {
    onSelectEdge: (e) => {
      clickedEdgeId = e?.id ?? "";
    },
  });

  // 全树零内联 style 属性
  const withStyle = host.findAll((n) => n.attrs.style !== undefined);
  assert.equal(withStyle.length, 0, "SVG 图谱 DOM 树严禁出现任何内联 style 属性");

  const svg = host.findAll((n) => n.attrs["data-graph-svg"] === "swarm-agents")[0];
  assert.ok(svg);
  const vb0 = handle.getViewBox();
  assert.ok(svg.attrs.viewBox.includes(String(vb0.width)));

  // 放大 / 缩小 / 适配全览 均纯修改 SVG viewBox
  const zoomInBtn = host.findAll((n) => n.attrs["data-graph-zoom"] === "in")[0];
  const zoomOutBtn = host.findAll((n) => n.attrs["data-graph-zoom"] === "out")[0];
  const zoomFitBtn = host.findAll((n) => n.attrs["data-graph-zoom"] === "fit")[0];
  zoomInBtn.trigger("click");
  assert.ok(handle.getViewBox().width < vb0.width);
  zoomOutBtn.trigger("click");
  zoomFitBtn.trigger("click");
  assert.equal(handle.getViewBox().width, vb0.width);

  // WORKING 节点具备脉冲环，recentActive 边具备脉冲流动路径
  assert.ok(host.findAll((n) => (n.attrs.class || "").includes("sg-pulse-ring")).length >= 1);
  assert.ok(host.findAll((n) => (n.attrs.class || "").includes("sg-edge-pulse")).length >= 1);

  // 悬停某节点触发 sg-has-focus，并高亮自身与相邻节点/连线
  const workerNode = host.findAll((n) => n.attrs["data-graph-node-id"] === "ag-w1")[0];
  assert.ok(workerNode);
  workerNode.trigger("mouseenter");
  assert.equal(svg.classList.contains("sg-has-focus"), true);
  assert.equal(workerNode.classList.contains("sg-active"), true);
  workerNode.trigger("mouseleave");
  assert.equal(svg.classList.contains("sg-has-focus"), false);

  // 点击真实互动边触发回调
  const mentionEdge = host.findAll((n) => n.attrs["data-graph-edge-kind"] === "mention")[0];
  assert.ok(mentionEdge);
  mentionEdge.trigger("click");
  assert.ok(clickedEdgeId.startsWith("mention:"));

  handle.destroy();
});

test("蜂群图谱主视图：/map 星图图层开关、双击下钻与 /map/:swarmId 实时 TailScope 增量刷新", async () => {
  installFakeEnv("/map");
  const state = makeRichConsoleState();
  const { ctx, navigated, openedDrawers } = makeMockContext(state);

  // 1. /map 蜂群间全局星图
  const host = new FakeNode("div");
  const starHandle = mountSwarmMapView(host as unknown as HTMLElement, ctx);

  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "swarm").length, 2);
  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "node").length, 2);
  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "room").length, 1);
  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "peer").length, 1);

  // 关闭「物理节点」图层开关后立即移除节点
  const nodesToggle = host.findAll((n) => n.attrs["data-map-toggle"] === "nodes")[0];
  nodesToggle.checked = false;
  nodesToggle.trigger("change");
  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "node").length, 0);

  // 关闭「显示已停止」后隐藏已急停的 sw-2
  const stoppedToggle = host.findAll((n) => n.attrs["data-map-toggle"] === "stopped")[0];
  stoppedToggle.checked = false;
  stoppedToggle.trigger("change");
  assert.equal(host.findAll((n) => n.attrs["data-graph-node-type"] === "swarm").length, 1);

  // 单击 Swarm 卡片弹出右侧详情面板与直达按钮，双击直接下钻 /map/sw-1
  const sw1Node = host.findAll((n) => n.attrs["data-graph-node-id"] === "swarm:sw-1")[0];
  sw1Node.trigger("click");
  const inspector = host.findAll((n) => n.attrs["data-map-inspector"] === "true")[0];
  assert.ok(inspector.textAll().includes("查看内部 Agent 图谱"));
  assert.ok(inspector.textAll().includes("进入主对话"));

  sw1Node.trigger("dblclick");
  assert.equal(navigated.at(-1), "/map/sw-1");
  starHandle.destroy();

  // 2. /map/sw-1 蜂群内 Agent 协作图 + TailScope 实时消息/状态更新
  let pushLiveFrame!: (f: unknown) => void;
  const tailFrames: unknown[] = [];
  let waitResolver: (() => void) | null = null;
  const dmChan = encodeDmChannel("user-alice", "ag-w1");

  const { ctx: swarmCtx, navigated: swarmNav, openedDrawers: swarmDrawers } = makeMockContext(state, {
    readMessages: async () => ({
      messages: [
        create(BoardMessageSchema, {
          ref: create(EventRefSchema, { seq: 1n }),
          channel: dmChan,
          from: "user-alice",
          body: "初始私信",
        }),
      ],
    }),
    tailScope: async function* (_req, callOpts) {
      pushLiveFrame = (f: unknown) => {
        tailFrames.push(f);
        waitResolver?.();
        waitResolver = null;
      };
      while (!callOpts?.signal?.aborted) {
        if (tailFrames.length === 0) {
          await new Promise<void>((resolve) => {
            waitResolver = resolve;
            callOpts?.signal?.addEventListener("abort", () => resolve());
          });
        }
        while (tailFrames.length > 0 && !callOpts?.signal?.aborted) {
          yield tailFrames.shift();
        }
      }
    },
  });

  const agentHost = new FakeNode("div");
  const agentHandle = mountSwarmMapView(agentHost as unknown as HTMLElement, swarmCtx, "sw-1");
  await flushMicrotasks();

  // 历史 DM 边应渲染
  assert.equal(agentHost.findAll((n) => n.attrs["data-graph-edge-kind"] === "dm").length, 1);

  // 通过 TailScope 推送一条实时 @mention 消息和一条 agentPresence 状态变更
  pushLiveFrame(
    create(TailScopeResponseSchema, {
      frame: {
        case: "message",
        value: create(BoardMessageSchema, {
          ref: create(EventRefSchema, { seq: 2n }),
          channel: "arch",
          from: "ag-coord",
          resolvedMentions: ["ag-w1"],
          body: "请验收实时流边更新",
        }),
      },
    }),
  );
  pushLiveFrame(
    create(TailScopeResponseSchema, {
      frame: {
        case: "agentPresence",
        value: create(AgentPresenceSchema, {
          agentId: "ag-w1",
          runtimeState: RuntimeState.WORKING,
          turnOpen: true,
        }),
      },
    }),
  );
  await flushMicrotasks();

  const liveEdge = agentHost.findAll((n) => n.attrs["data-graph-edge-kind"] === "mention")[0];
  assert.ok(liveEdge, "TailScope 推送的实时消息应立即生成协作边");

  // 点击该连线应在检查器显示真实消息摘要与频道
  liveEdge.trigger("click");
  const edgeInsp = agentHost.findAll((n) => n.attrs["data-map-edge-inspector"] === "true")[0];
  assert.ok(edgeInsp.textAll().includes("请验收实时流边更新"));
  assert.ok(edgeInsp.textAll().includes("#arch"));

  // 切换「按物理节点分组」生成物理节点容器框
  const byNodeBtn = agentHost.findAll((n) => n.attrs["data-map-layout"] === "by_node")[0];
  byNodeBtn.trigger("click");
  assert.equal(agentHost.findAll((n) => n.attrs["data-graph-cluster-kind"] === "node").length, 2);

  // 点击 Agent 节点直接打开 Agent 诊断抽屉（Explain / L2 / Steer / Kill）
  const agCoordNode = agentHost.findAll((n) => n.attrs["data-graph-node-id"] === "ag-coord")[0];
  agCoordNode.trigger("click");
  assert.equal(swarmDrawers.length, 1);
  assert.equal(swarmDrawers[0].mode, "l2");

  // 面包屑「← 蜂群星图」回退 /map
  const backBtn = agentHost.findAll((n) => n.attrs["data-map-action"] === "back-star-map")[0];
  backBtn.trigger("click");
  assert.equal(swarmNav.at(-1), "/map");

  void openedDrawers;
  agentHandle.destroy();
});

test("对话页 4 正交标签中「Agent 图谱」（复用数据不重拉流 + ?tab=graph）与总览页全部入口打通", async () => {
  installFakeEnv("/chat/sw-1");
  const state = makeRichConsoleState();
  let tailCalls = 0;
  let readCalls = 0;

  const { ctx, navigated } = makeMockContext(state, {
    readMessages: async () => {
      readCalls += 1;
      return {
        messages: [
          create(BoardMessageSchema, {
            ref: create(EventRefSchema, { seq: 5n }),
            channel: "main",
            from: "ag-coord",
            resolvedMentions: ["ag-w1"],
            body: "对话已有消息",
          }),
        ],
      };
    },
    tailScope: async function* (_req, callOpts) {
      tailCalls += 1;
      await new Promise<void>((resolve) => {
        callOpts?.signal?.addEventListener("abort", () => resolve());
      });
    },
  });

  // 1. 常规进入对话页，加载 1 次消息与 1 次 TailScope，切到「Agent 图谱」不得重复拉流
  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(chatHost as unknown as HTMLElement, ctx, { swarmId: "sw-1" });
  try {
    await flushMicrotasks();
    assert.equal(readCalls, 1);
    assert.equal(tailCalls, 1);

    const tabs = chatHost.findAll((n) => n.attrs["data-chat-tab"] !== undefined);
    assert.deepEqual(
      tabs.map((t) => t.attrs["data-chat-tab"]),
      ["chat", "tasks", "dm", "graph"],
    );
    const graphTab = tabs.find((t) => t.attrs["data-chat-tab"] === "graph")!;
    assert.equal(graphTab.textAll(), "Agent 图谱");

    graphTab.trigger("click");
    await flushMicrotasks();
    assert.equal(readCalls, 1, "切换到 Agent 图谱标签应复用已加载消息，不得重复调用 readMessages");
    assert.equal(tailCalls, 1, "切换到 Agent 图谱标签应复用当前 TailScope，不得重复建流");
    assert.equal(chatHost.findAll((n) => n.attrs["data-graph-svg"] === "swarm-agents").length, 1);
    assert.equal(chatHost.findAll((n) => n.attrs["data-graph-edge-kind"] === "mention").length, 1);

    // 右侧成员区「全屏图谱」跳转 /map/sw-1
    const fullMapBtn = chatHost.findAll((n) => n.attrs["data-chat-context-action"] === "open-swarm-map")[0];
    assert.ok(fullMapBtn);
    fullMapBtn.trigger("click");
    assert.equal(navigated.at(-1), "/map/sw-1");
  } finally {
    chatHandle.destroy();
  }

  // 2. 支持 ?tab=graph 直达 Agent 图谱标签
  const directHost = new FakeNode("div");
  const directHandle = mountChatView(directHost as unknown as HTMLElement, ctx, {
    swarmId: "sw-1",
    initialTab: "graph",
  });
  try {
    await flushMicrotasks();
    const graphPanel = directHost.findAll((n) => n.attrs["data-chat-graph-panel"] === "true")[0];
    assert.equal(graphPanel.classList.contains("hidden"), false);
    assert.equal(directHost.findAll((n) => n.attrs["data-graph-svg"] === "swarm-agents").length, 1);
  } finally {
    directHandle.destroy();
  }

  // 3. Overview 总览页入口：「蜂群星图 →」跳转 /map，每行「图谱」跳转 /map/:swarmId
  const ovHost = new FakeNode("div");
  renderOverviewView(ovHost as unknown as HTMLElement, ctx);
  const ovStarBtn = ovHost.findAll((n) => n.attrs["data-overview-action"] === "open-star-map")[0];
  assert.ok(ovStarBtn);
  ovStarBtn.trigger("click");
  assert.equal(navigated.at(-1), "/map");

  const ovRowMapBtn = ovHost.findAll((n) => n.attrs["data-swarm-map-btn"] === "sw-1")[0];
  assert.ok(ovRowMapBtn);
  ovRowMapBtn.trigger("click");
  assert.equal(navigated.at(-1), "/map/sw-1");
});
