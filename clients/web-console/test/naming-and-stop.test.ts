// 全站项目名优先展示、详情次级技术 ID、急停锁双横幅/一键恢复与 0 存活 Agent 阻断引导单测。

import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  AgentSchema,
  GetCapabilitiesResponseSchema,
  GetMeshOverviewResponseSchema,
  ListInboxResponseSchema,
  MeshSummaryEventSchema,
  OpResultSchema,
  OutcomeStatus,
  PrincipalSchema,
  ProjectSchema,
  RuntimeState,
  ScopeKind,
  StopPhase,
  StreamKeySchema,
  SwarmBriefSchema,
  SwarmSchema,
  SwarmSummarySchema,
} from "@nerv/sdk-ts";
import {
  applyConsoleStopSignal,
  applySummaryEvent,
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
  parseStopStateSummaryBadge,
  resolveSwarmStopLock,
} from "@nerv/ui-core";
import { mountConsoleApp } from "../src/console-app";
import type { AppContext } from "../src/context";
import { mountAgentsView, openSpawnAgentDrawer } from "../src/views/agents";
import { mountChatView } from "../src/views/chat";
import { renderOverviewView } from "../src/views/overview";
import { buildBoardGraduationOptions, buildForumGraduationOptions } from "../src/views/rooms";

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

  querySelectorAll(): FakeNode[] {
    return [];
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

function installFakeDom(initialPath = "/overview"): void {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  htmlRoot.appendChild(body);
  const loc = { origin: "https://console.example", pathname: initialPath, search: "" };
  (globalThis as unknown as { document: unknown; window: unknown }).document = {
    documentElement: htmlRoot,
    body,
    title: "",
    activeElement: null,
    querySelector: () => null,
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeNode("#fragment"),
  };
  (globalThis as unknown as { window: unknown }).window = {
    location: loc,
    history: {
      pushState: (_s: unknown, _t: string, url: string) => {
        loc.pathname = url;
      },
      replaceState: (_s: unknown, _t: string, url: string) => {
        loc.pathname = url;
      },
    },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
}

function tick(ms = 15): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function makeCtx(params: {
  statePatch?: Partial<ReturnType<typeof createInitialConsoleState>>;
  clients?: Record<string, unknown>;
  v1alpha1?: Record<string, unknown>;
  onOpenDrawer?: (title: string, body: FakeNode) => void;
}): {
  ctx: AppContext;
  store: ReturnType<typeof createStore<ReturnType<typeof createInitialConsoleState>>>;
  toasts: string[];
} {
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, { ownerId: "owner-ccwang", subjectId: "owner_ccwang" }),
    tcbOrigin: "https://tcb.example",
    ...(params.statePatch ?? {}),
  });
  const toasts: string[] = [];

  const ctx = {
    origin: "https://console.example",
    clientId: "test-naming-stop",
    clients: (params.clients ?? {}) as unknown as AppContext["clients"],
    v1alpha1: (params.v1alpha1 ?? {}) as unknown as AppContext["v1alpha1"],
    store,
    ledger: new OpLedger(50),
    navigate: () => {},
    openDrawer: (req: { title: string; render: (b: HTMLElement) => void | (() => void) }) => {
      const body = new FakeNode("div");
      req.render(body as unknown as HTMLElement);
      params.onOpenDrawer?.(req.title, body);
    },
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: (t: { title: string }) => {
      toasts.push(t.title);
    },
    makeOpKey: (scope: string, opId?: string) =>
      createOpKey({ issuer: "hub-alpha", subjectId: "owner_ccwang", targetScope: scope, opId }),
    executeOp: async <T,>(_label: string, _opKey: unknown, call: () => Promise<T>) => call(),
    lookupOp: async () => undefined,
    resolveRefCached: async () => ({}) as never,
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {},
    dispose: () => {},
  } as unknown as AppContext;

  return { ctx, store, toasts };
}

test("全站项目名优先展示（列表/卡片/侧栏/下拉/面包屑不裸露 swarm_xxx）与点开详情后次级可复制 ID 展示", async () => {
  installFakeDom("/chat/swarm_ebef8c6a");

  const project = create(ProjectSchema, { projectId: "proj_3ed28aea", name: "GDM-R" });
  const swarm = create(SwarmSchema, {
    swarmId: "swarm_ebef8c6a",
    projectId: "proj_3ed28aea",
    homeStream: create(StreamKeySchema, {
      authorityId: "hub-alpha",
      scopeKind: ScopeKind.SWARM,
      scopeId: "swarm_ebef8c6a",
      homeEpoch: 1n,
    }),
    brief: create(SwarmBriefSchema, { title: "集群回归联调", body: "验证命名与急停态" }),
  });
  const deadAgent = create(AgentSchema, {
    agentId: "agent_5ae81d0d",
    swarmId: "swarm_ebef8c6a",
    name: "worker-1d0d",
    role: "worker",
    ownerId: "owner-ccwang",
    runtimeState: RuntimeState.DEAD,
  });

  const baseDashboard = applySummaryEvent(
    {
      ...createInitialConsoleState("dark").dashboard,
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "swarm_ebef8c6a",
          projectId: "proj_3ed28aea",
          statusBadge: "idle",
          workingAgents: 0,
          waitingAgents: 0,
          blockedAgents: 0,
        }),
      ],
    },
    create(MeshSummaryEventSchema, {
      swarmId: "swarm_ebef8c6a",
      statusBadge: "stop_state:STOPPED:swarm:swarm_ebef8c6a:3",
    }),
  );

  let drawerBody: FakeNode | null = null;
  const { ctx, store } = makeCtx({
    statePatch: {
      projects: [project],
      swarms: [swarm],
      agents: [deadAgent],
      dashboard: baseDashboard,
    },
    onOpenDrawer: (_title, body) => {
      drawerBody = body;
    },
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({ swarm, agents: [deadAgent] }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* () {},
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {
      agentLifecycle: { listNodeHarnessModels: async () => ({ harnesses: [] }) },
    },
  });

  // 1. Overview：Swarm 列表行显示项目名 GDM-R、不裸露 swarm_ebef8c6a，并明确展示 STOPPED 与 DEAD 徽标
  const ovHost = new FakeNode("div");
  renderOverviewView(ovHost as unknown as HTMLElement, ctx);
  const swarmRow = ovHost.findAll((n) => n.attrs["data-swarm-row"] === "swarm_ebef8c6a")[0];
  assert.ok(swarmRow, "应渲染目标 Swarm 行");
  assert.ok(swarmRow.textAll().includes("GDM-R"), "总览行主标题应展示项目名 GDM-R");
  assert.equal(swarmRow.textAll().includes("swarm_ebef8c6a"), false, "总览列表严禁裸露 swarm_ebef8c6a");
  assert.equal(swarmRow.textAll().includes("proj_3ed28aea"), false, "总览列表严禁裸露 proj_3ed28aea");
  const stopBadge = swarmRow.findAll((n) => n.attrs["data-swarm-stop-badge"] === "swarm_ebef8c6a")[0];
  assert.ok(stopBadge?.textAll().includes("STOPPED"), "总览 Swarm 行必须显式展示 STOPPED 徽标");
  assert.ok(stopBadge?.textAll().includes("e#3"), "STOPPED 徽标应携带 stop_epoch");
  const deadBadge = swarmRow.findAll((n) => n.attrs["data-swarm-dead-badge"] === "swarm_ebef8c6a")[0];
  assert.ok(deadBadge?.textAll().includes("1 DEAD"), "总览 Swarm 行必须显式展示 DEAD Agent 数量");
  assert.equal(ovHost.findAll((n) => n.attrs["data-vital-tile"] === "spend").length, 1);

  // 2. Chat：左侧列表仅显项目名 GDM-R；点开后的头部与右侧详情栏展示项目名 + 可复制技术 ID 芯片
  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(chatHost as unknown as HTMLElement, ctx, { swarmId: "swarm_ebef8c6a" });
  try {
    await tick(20);
    const sidebarItem = chatHost.findAll((n) => n.attrs["data-chat-swarm-item"] === "swarm_ebef8c6a")[0];
    assert.ok(sidebarItem?.textAll().includes("GDM-R"), "聊天左侧列表应展示项目名 GDM-R");
    assert.equal(sidebarItem?.textAll().includes("swarm_ebef8c6a"), false, "聊天左侧列表严禁裸露 swarm_ebef8c6a");

    const headerTitle = chatHost.findAll((n) => n.attrs["data-chat-header-title"] === "true")[0];
    assert.equal(headerTitle?.textAll(), "GDM-R", "聊天头部主标题应为项目名");
    const headerIdChip = chatHost.findAll((n) => n.attrs["data-chat-swarm-id-chip"] === "swarm_ebef8c6a")[0];
    assert.ok(headerIdChip?.textAll().includes("swarm_ebef8c6a"), "点开具体 Swarm 后头部次级芯片应展示可复制技术 ID");

    const detailPanel = chatHost.findAll((n) => n.attrs["data-chat-swarm-detail"] === "true")[0];
    assert.ok(detailPanel?.textAll().includes("GDM-R"));
    assert.ok(detailPanel?.textAll().includes("集群回归联调"));
    assert.ok(detailPanel?.textAll().includes("swarm_ebef8c6a"), "右侧详情栏应展示次级可复制技术 ID");
  } finally {
    chatHandle.destroy();
  }

  // 3. Agents：分组头、归属列与拉起抽屉 Swarm 下拉均显示项目名 GDM-R（不裸露 swarm_ebef8c6a）
  const agentsHost = new FakeNode("div");
  mountAgentsView(agentsHost as unknown as HTMLElement, ctx);
  const groupTitle = agentsHost.findAll((n) => n.attrs["data-agent-group-title"] === "swarm_ebef8c6a")[0];
  assert.ok(groupTitle?.textAll().includes("GDM-R"));
  assert.equal(groupTitle?.textAll().includes("swarm_ebef8c6a"), false);
  const agentSwarmCell = agentsHost.findAll((n) => n.attrs["data-agent-swarm-label"] === "swarm_ebef8c6a")[0];
  assert.equal(agentSwarmCell?.textAll(), "GDM-R");

  openSpawnAgentDrawer(ctx, "swarm_ebef8c6a");
  assert.ok(drawerBody);
  const spawnSwarmSel = (drawerBody as FakeNode).findAll((n) => n.attrs["data-spawn-field"] === "swarmId")[0];
  assert.equal(spawnSwarmSel.value, "swarm_ebef8c6a");
  assert.ok(spawnSwarmSel.textAll().includes("GDM-R"));
  assert.equal(spawnSwarmSel.textAll().includes("swarm_ebef8c6a"), false);

  // 4. Rooms：毕业看板与论坛下拉选项按项目名展示
  const boardOpts = buildBoardGraduationOptions(ctx);
  assert.equal(boardOpts[0]?.value, "board://hub-alpha/swarm_ebef8c6a/1");
  assert.equal(boardOpts[0]?.label, "GDM-R · 集群回归联调");
  assert.equal(boardOpts[0]?.label.includes("swarm_ebef8c6a"), false);
  const forumOpts = buildForumGraduationOptions(ctx);
  assert.equal(forumOpts[0]?.label, "Project: GDM-R");
  assert.equal(forumOpts[0]?.label.includes("proj_3ed28aea"), false);

  // 5. ConsoleApp 顶栏面包屑：/chat/swarm_ebef8c6a 显示项目名 GDM-R 而非裸 ID
  const appRoot = new FakeNode("div");
  const mounted = mountConsoleApp(appRoot as unknown as HTMLElement, {
    disableStreams: true,
    useMemoryRouter: true,
    initialPath: "/chat/swarm_ebef8c6a",
    clients: {
      diagnostic: {
        getCapabilities: async () => create(GetCapabilitiesResponseSchema, { authorityId: "hub-alpha" }),
        listCapabilityEvidence: async () => ({ items: [] }),
        listOperations: async () => ({ results: [] }),
        getCacheMetrics: async () => ({ metrics: [] }),
      },
      swarm: {
        getMeshOverview: async () => create(GetMeshOverviewResponseSchema, { swarms: [] }),
        getSwarmSnapshot: async () => ({ swarm, agents: [deadAgent] }),
        listSwarms: async () => ({ swarms: [swarm] }),
        listAgents: async () => ({ agents: [deadAgent] }),
        listProjects: async () => ({ projects: [project] }),
      },
      inbox: { listInbox: async () => create(ListInboxResponseSchema, { items: [] }) },
      mesh: { listNodes: async () => ({ nodes: [] }), getTopology: async () => ({ edges: [] }) },
      collab: {
        listRooms: async () => ({ rooms: [] }),
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
      },
      federation: {
        listProposals: async () => ({ proposals: [], myCardIds: {} }),
        listDelegations: async () => ({ delegations: [] }),
      },
      stream: { tailScope: async function* () {}, updateDraft: async () => ({}) },
    } as never,
    v1alpha1: {
      agentLifecycle: { listProfiles: async () => ({ profiles: [] }) },
      federationAdmin: { listPeers: async () => ({ peers: [] }) },
      homePlacement: { listSwarmHomes: async () => ({ homes: [] }) },
      preference: { getUserPreferenceDoc: async () => ({}) },
    } as never,
  });
  assert.ok(mounted);
  mounted.ctx.store.update((prev) => ({
    ...prev,
    projects: [project],
    swarms: [swarm],
    agents: [deadAgent],
  }));
  const crumbParam = appRoot.findAll((n) => n.attrs["data-topbar-crumb-param"] === "true")[0];
  assert.equal(crumbParam?.textAll(), "GDM-R", "顶栏面包屑应展示项目名 GDM-R 而非 swarm_ebef8c6a");
  mounted.destroy();
  void store;
});

test("对话区 STOP 急停锁双横幅、禁发禁拉起与一键 ResumeAfterStop 恢复闭环（含 TCB 待签卡路径）", async () => {
  installFakeDom("/chat/swarm_ebef8c6a");

  const project = create(ProjectSchema, { projectId: "proj_3ed28aea", name: "GDM-R" });
  const swarm = create(SwarmSchema, { swarmId: "swarm_ebef8c6a", projectId: "proj_3ed28aea" });
  const aliveAgent = create(AgentSchema, {
    agentId: "agent_live",
    swarmId: "swarm_ebef8c6a",
    name: "lead",
    role: "coordinator",
    runtimeState: RuntimeState.WAITING,
  });

  let postCalls = 0;
  const resumeReqs: Array<{ swarmId: string; expectedStopEpoch: bigint; nodeId: string; agentId: string }> = [];
  let resumeMode: "running" | "card" = "card";

  const initialStoppedState = applyConsoleStopSignal(
    {
      ...createInitialConsoleState("dark"),
      authorityId: "hub-alpha",
      principal: create(PrincipalSchema, { ownerId: "owner-ccwang", subjectId: "owner_ccwang" }),
      tcbOrigin: "https://tcb.example",
      projects: [project],
      swarms: [swarm],
      agents: [aliveAgent],
    },
    parseStopStateSummaryBadge("stop_state:STOPPED:swarm:swarm_ebef8c6a:3")!,
  );

  const { ctx, store } = makeCtx({
    statePatch: initialStoppedState,
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({ swarm, agents: [aliveAgent] }),
        resumeAfterStop: async (req: {
          swarmId: string;
          expectedStopEpoch: bigint;
          nodeId: string;
          agentId: string;
        }) => {
          resumeReqs.push({
            swarmId: req.swarmId,
            expectedStopEpoch: req.expectedStopEpoch,
            nodeId: req.nodeId,
            agentId: req.agentId,
          });
          if (resumeMode === "card") {
            return {
              overallPhase: StopPhase.STOPPED,
              pendingCardId: "card-resume-1",
              result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            };
          }
          return {
            overallPhase: StopPhase.RUNNING,
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
          };
        },
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
        postMessage: async () => {
          postCalls += 1;
          return {};
        },
      },
      stream: { tailScope: async function* () {}, updateDraft: async () => ({}) },
    },
  });

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, { swarmId: "swarm_ebef8c6a" });
  try {
    await tick(20);

    // 顶部与输入框上方均应出现急停锁定横幅，且输入框、发送与拉起按钮全部禁用
    const topBanner = host.findAll((n) => n.attrs["data-chat-stop-banner"] === "top")[0];
    const composerBanner = host.findAll((n) => n.attrs["data-chat-stop-banner"] === "composer")[0];
    assert.ok(topBanner, "聊天区顶部必须展示急停锁定横幅");
    assert.ok(composerBanner, "输入框上方必须展示急停锁定横幅");
    const expectedText = "当前项目已急停锁定（epoch #3），需先恢复运行才能发消息或拉起 Agent";
    assert.ok(topBanner.textAll().includes(expectedText));
    assert.ok(composerBanner.textAll().includes(expectedText));

    const ta = host.findAll((n) => n.tagName === "textarea")[0];
    const sendBtn = host.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
    const spawnHeaderBtn = host.findAll((n) => n.attrs["data-chat-action"] === "spawn-agent")[0];
    assert.equal(ta.disabled, true, "急停锁定期间必须禁用输入框");
    assert.equal(sendBtn.disabled, true, "急停锁定期间必须禁用发送按钮");
    assert.equal(spawnHeaderBtn.disabled, true, "急停锁定期间必须禁用拉起 Agent 按钮");

    // 即使强行触发发送也必须被硬守卫拦截，绝不调用 PostMessage
    ta.value = "你好";
    sendBtn.trigger("click");
    await tick();
    assert.equal(postCalls, 0);

    // 场景 A：点击「申请恢复运行」返回 pendingCardId 时展示 TCB 签字链接
    host.findAll((n) => n.attrs["data-chat-action"] === "resume-stop")[0].trigger("click");
    await tick(20);
    assert.equal(resumeReqs.length, 1);
    assert.deepEqual(resumeReqs[0], {
      swarmId: "swarm_ebef8c6a",
      expectedStopEpoch: 3n,
      nodeId: "",
      agentId: "",
    });
    assert.ok(
      host.findAll((n) => n.tagName === "a" && (n.attrs.href || "").includes("card_id=card-resume-1")).length >= 1,
      "恢复需签字时应在横幅展示 TCB 签字链接",
    );

    // 场景 B：ResumeAfterStop 返回 RUNNING 后自动清除 activeStops 并解锁对话输入
    resumeMode = "running";
    host.findAll((n) => n.attrs["data-chat-action"] === "resume-stop")[0].trigger("click");
    await tick(20);
    assert.equal(resolveSwarmStopLock("swarm_ebef8c6a", store.get()), undefined);
    assert.equal(store.get().stopPhase, StopPhase.RUNNING);
    assert.equal(host.findAll((n) => n.attrs["data-chat-stop-banner"] !== undefined).length, 0);
    assert.equal(ta.disabled, false);
    assert.equal(sendBtn.disabled, false);
    const spawnHeaderBtnAfter = host.findAll((n) => n.attrs["data-chat-action"] === "spawn-agent")[0];
    assert.equal(spawnHeaderBtnAfter.disabled, false);

    // 解锁后可正常发消息
    ta.value = "恢复后首条消息";
    sendBtn.trigger("click");
    await tick();
    assert.equal(postCalls, 1);
  } finally {
    handle.destroy();
  }
});

test("0 存活 Agent（全 DEAD 与空群）引导横幅、阻断静默发空消息与一键拉起 Agent（私信模式不受误伤）", async () => {
  installFakeDom("/chat/swarm_ebef8c6a");

  const project = create(ProjectSchema, { projectId: "proj_3ed28aea", name: "GDM-R" });
  const swarm = create(SwarmSchema, { swarmId: "swarm_ebef8c6a", projectId: "proj_3ed28aea" });
  const deadAgents = [
    create(AgentSchema, {
      agentId: "agent_dead_1",
      swarmId: "swarm_ebef8c6a",
      name: "worker-1",
      role: "worker",
      runtimeState: RuntimeState.DEAD,
    }),
    create(AgentSchema, {
      agentId: "agent_dead_2",
      swarmId: "swarm_ebef8c6a",
      name: "worker-2",
      role: "worker",
      runtimeState: RuntimeState.DEAD,
    }),
  ];

  let snapshotAgents = deadAgents;
  let postCalls = 0;
  let openedDrawerTitle = "";

  const { ctx } = makeCtx({
    statePatch: {
      projects: [project],
      swarms: [swarm],
      agents: deadAgents,
    },
    onOpenDrawer: (title) => {
      openedDrawerTitle = title;
    },
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({ swarm, agents: snapshotAgents }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
        postMessage: async () => {
          postCalls += 1;
          return {};
        },
        sendDirectMessage: async () => ({}),
      },
      stream: { tailScope: async function* () {}, updateDraft: async () => ({}) },
    },
    v1alpha1: {
      agentLifecycle: { listNodeHarnessModels: async () => ({ harnesses: [] }) },
    },
  });

  // 1. 全 DEAD 群（2 个已终止）：展示引导横幅、禁用发送并阻断 postMessage、点击一键打开拉起抽屉
  const host1 = new FakeNode("div");
  const h1 = mountChatView(host1 as unknown as HTMLElement, ctx, { swarmId: "swarm_ebef8c6a" });
  try {
    await tick(20);
    const banner = host1.findAll((n) => n.attrs["data-chat-no-alive-banner"] === "true")[0];
    assert.ok(banner, "全 DEAD 群必须显示 0 存活 Agent 引导横幅");
    assert.ok(banner.textAll().includes("当前项目暂无存活 Agent（已有 2 个已终止）"));

    const ta = host1.findAll((n) => n.tagName === "textarea")[0];
    const sendBtn = host1.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
    assert.equal(sendBtn.disabled, true, "0 存活 Agent 时必须禁用发送按钮");

    ta.value = "你好";
    sendBtn.trigger("click");
    await tick();
    assert.equal(postCalls, 0, "0 存活 Agent 时严禁向后端静默发空 mention 消息");

    // 点击横幅「+ 拉起 Agent」直接打开 openSpawnAgentDrawer
    const spawnBannerBtn = host1.findAll((n) => n.attrs["data-chat-action"] === "banner-spawn-agent")[0];
    assert.ok(spawnBannerBtn?.textAll().includes("+ 拉起 Agent"));
    spawnBannerBtn.trigger("click");
    assert.equal(openedDrawerTitle, "拉起 Agent");

    // 切到私信模式（mode === "dm"）时不展示公开群无存活 Agent 引导横幅
    host1.findAll((n) => n.tagName === "button" && n.textAll() === "私信")[0].trigger("click");
    await tick();
    assert.equal(host1.findAll((n) => n.attrs["data-chat-no-alive-banner"] === "true").length, 0);
  } finally {
    h1.destroy();
  }

  // 2. 完全空群（0 个成员）：同样阻断静默发空消息并展示引导横幅
  snapshotAgents = [];
  ctx.store.update((prev) => ({ ...prev, agents: [] }));
  const host2 = new FakeNode("div");
  const h2 = mountChatView(host2 as unknown as HTMLElement, ctx, { swarmId: "swarm_ebef8c6a" });
  try {
    await tick(20);
    const banner = host2.findAll((n) => n.attrs["data-chat-no-alive-banner"] === "true")[0];
    assert.ok(banner, "空群必须显示 0 存活 Agent 引导横幅");
    assert.ok(banner.textAll().includes("当前项目暂无存活 Agent（已有 0 个已终止）"));
    const ta = host2.findAll((n) => n.tagName === "textarea")[0];
    const sendBtn = host2.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
    assert.equal(sendBtn.disabled, true);
    ta.value = "发向空群的消息";
    sendBtn.trigger("click");
    await tick();
    assert.equal(postCalls, 0);
  } finally {
    h2.destroy();
  }
});
