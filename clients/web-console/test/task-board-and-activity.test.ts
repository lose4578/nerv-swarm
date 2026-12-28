// 4 正交对话标签、WorkerFold 修复、AGY 风格任务看板、Store 成员同步、就地抽屉、
// pendingFocusAgentId 异步补开、活动时间线历史+实时合并与 L2 reasoning/pty 追加模式单测。

import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  AgentExplanationSchema,
  AgentPresenceSchema,
  AgentSchema,
  BoardMessageSchema,
  ChannelInfoSchema,
  ChannelKind,
  EventRefSchema,
  GovernedResourceKind,
  IntentKind,
  OpResultSchema,
  OutcomeStatus,
  PrincipalSchema,
  ProjectSchema,
  RuntimeState,
  ScopeKind,
  StreamKeySchema,
  SwarmBriefSchema,
  SwarmSchema,
  TailScopeResponseSchema,
  type TailScopeResponse,
} from "@nerv/sdk-ts";
import {
  AgentActivityItemSchema,
  AgentActivityKind,
  ListAgentActivityResponseSchema,
  SurfaceChunkKind,
  SurfaceDetailChunkSchema,
  SwarmTaskPriority,
  SwarmTaskSchema,
  SwarmTaskStatus,
  WatchSurfaceDetailResponseSchema,
  type SwarmTask,
  type WatchSurfaceDetailResponse,
} from "@nerv/sdk-ts/v1alpha1";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  mergeSwarmAgentsIntoState,
  OpLedger,
} from "@nerv/ui-core";
import {
  decodeSurfaceChunkText,
  formatActivitySourceLabel,
  groupActivityItemsByTurn,
  normalizeSurfaceChunkKind,
} from "../src/components/agent-activity";
import { buildChatRoutePath } from "../src/console-app";
import type { AppContext, DrawerRequest } from "../src/context";
import { mountAgentsView, openAgentDetailDrawer } from "../src/views/agents";
import {
  classifyMessageSemantics,
  mountChatView,
  resolveInitialChatViewState,
  shouldFoldWorkerMessage,
} from "../src/views/chat";
import { isGoalBodyCollapsible, mountTaskBoardPanel } from "../src/views/task-board";

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  parentNode: FakeNode | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  disabled = false;
  value = "";
  checked = false;
  focused = false;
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

  focus() {
    this.focused = true;
    (globalThis as unknown as { document: { activeElement: FakeNode } }).document.activeElement = this;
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

function installFakeDom(): { body: FakeNode } {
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
    location: { origin: "https://console.example", pathname: "/chat/sw-1", search: "" },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
  return { body };
}

function tick(ms = 20): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function makeTestContext(opts: {
  statePatch?: Partial<ReturnType<typeof createInitialConsoleState>>;
  clients?: Record<string, unknown>;
  v1alpha1?: Record<string, unknown>;
  onRefreshAll?: () => Promise<void>;
}) {
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, { ownerId: "owner-alice", subjectId: "human:alice" }),
    tcbOrigin: "https://tcb.example",
    ...(opts.statePatch ?? {}),
  });
  const navigated: string[] = [];
  const toasts: string[] = [];
  const drawers: Array<{ req: DrawerRequest; body: FakeNode; cleanup?: () => void }> = [];

  const ctx = {
    origin: "https://console.example",
    clientId: "test-agy-fe",
    clients: (opts.clients ?? {}) as unknown as AppContext["clients"],
    v1alpha1: (opts.v1alpha1 ?? {}) as unknown as AppContext["v1alpha1"],
    store,
    ledger: new OpLedger(50),
    navigate: (p: string) => {
      navigated.push(p);
    },
    openDrawer: (req: DrawerRequest) => {
      const body = new FakeNode("div");
      const ret = req.render(body as unknown as HTMLElement);
      drawers.push({ req, body, cleanup: typeof ret === "function" ? ret : undefined });
    },
    closeDrawer: () => {
      const last = drawers[drawers.length - 1];
      last?.cleanup?.();
    },
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: (t: { title: string }) => {
      toasts.push(t.title);
    },
    makeOpKey: (scope: string, opId?: string) =>
      createOpKey({ issuer: "hub-alpha", subjectId: "human:alice", targetScope: scope, opId }),
    executeOp: async <T,>(_label: string, _opKey: unknown, call: () => Promise<T>) => call(),
    lookupOp: async () => undefined,
    resolveRefCached: async () => ({}) as never,
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {
      await opts.onRefreshAll?.();
    },
    dispose: () => {
      for (const d of drawers) d.cleanup?.();
    },
  } as unknown as AppContext;

  return { ctx, store, navigated, toasts, drawers };
}

test("4 正交标签、旧 URL 参数兼容、WorkerFold 折叠子代理 DONE 汇报与真实 LivePreview", async () => {
  installFakeDom();

  // 1. URL 路由构造与旧参数兼容映射
  assert.equal(buildChatRoutePath("sw-1", "", "tasks"), "/chat/sw-1?tab=tasks");
  assert.equal(buildChatRoutePath("sw-1", "", "graph"), "/chat/sw-1?tab=graph");
  assert.deepEqual(resolveInitialChatViewState({ initialTab: "board" }), {
    tab: "chat",
    feedViewMode: "all",
    focusChannelSelect: false,
  });
  assert.deepEqual(resolveInitialChatViewState({ initialTab: "channel" }), {
    tab: "chat",
    feedViewMode: "all",
    focusChannelSelect: true,
  });
  assert.deepEqual(resolveInitialChatViewState({ initialTab: "tasks" }), {
    tab: "tasks",
    feedViewMode: "compact",
    focusChannelSelect: false,
  });

  const project = create(ProjectSchema, { projectId: "proj-1", name: "Nerv UI" });
  const swarm = create(SwarmSchema, {
    swarmId: "sw-1",
    projectId: "proj-1",
    homeStream: create(StreamKeySchema, {
      authorityId: "hub-alpha",
      scopeKind: ScopeKind.SWARM,
      scopeId: "sw-1",
      homeEpoch: 1n,
    }),
    brief: create(SwarmBriefSchema, { title: "AGY 体验重构", body: "消除重复标签并补齐活动时间线", rev: 2n }),
  });
  const coord = create(AgentSchema, {
    agentId: "ag-coord",
    swarmId: "sw-1",
    name: "coordinator",
    role: "coordinator",
    ownerId: "owner-alice",
    nodeId: "node-a",
    runtimeState: RuntimeState.WORKING,
  });
  const worker1 = create(AgentSchema, {
    agentId: "ag-w1",
    swarmId: "sw-1",
    name: "worker-fe",
    role: "worker",
    ownerId: "owner-alice",
    nodeId: "node-b",
    runtimeState: RuntimeState.WAITING,
  });
  const worker2 = create(AgentSchema, {
    agentId: "ag-w2",
    swarmId: "sw-1",
    name: "worker-be",
    role: "worker",
    ownerId: "owner-alice",
    nodeId: "node-b",
    runtimeState: RuntimeState.WAITING,
  });

  const msgs = [
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 1n }),
      eventUri: "board://hub-alpha/sw-1/1#1",
      channel: "main",
      from: "human:alice",
      intent: IntentKind.MESSAGE,
      body: "[任务发布] 请完成任务看板与活动抽屉重构",
    }),
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 2n }),
      eventUri: "board://hub-alpha/sw-1/1#2",
      channel: "main",
      from: "ag-coord",
      intent: IntentKind.MESSAGE,
      body: "收到，拆解给两位 Worker 并行执行。",
    }),
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 3n }),
      eventUri: "board://hub-alpha/sw-1/1#3",
      channel: "main",
      from: "ag-w1",
      intent: IntentKind.DONE,
      body: "前端模块已完成，单测全绿。",
    }),
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 4n }),
      eventUri: "board://hub-alpha/sw-1/1#4",
      channel: "main",
      from: "ag-w2",
      intent: IntentKind.DONE,
      body: "[执行异常] 后端编译遇到临时端口冲突已重试恢复。",
    }),
  ];

  // 纯函数校验 WorkerFold 必须折叠子代理 DONE 消息，但不折叠人类/Coordinator/任务发布
  assert.equal(
    shouldFoldWorkerMessage({
      message: msgs[2],
      tab: "chat",
      feedViewMode: "compact",
      activeChannel: "main",
      members: [coord, worker1, worker2],
      coordinator: coord,
      isHuman: false,
    }),
    true,
    "主控精简模式下子 Worker 的 DONE 消息必须被折叠",
  );
  assert.equal(classifyMessageSemantics(msgs[0]).isTaskPublish, true);
  assert.equal(classifyMessageSemantics(msgs[2]).isDone, true);
  assert.equal(classifyMessageSemantics(msgs[3]).isError, true);

  let surfaceWatchCalls = 0;
  const { ctx } = makeTestContext({
    statePatch: { projects: [project], swarms: [swarm], agents: [coord, worker1, worker2] },
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [coord, worker1, worker2] }) },
      collab: {
        listChannels: async () => ({
          channels: [
            create(ChannelInfoSchema, { channel: "main", kind: ChannelKind.MAIN }),
            create(ChannelInfoSchema, { channel: "arch", kind: ChannelKind.TOPIC }),
          ],
        }),
        readMessages: async () => ({ messages: msgs }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          await new Promise<void>((resolve) => {
            callOpts?.signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {
      surfaceDetail: {
        watchSurfaceDetail: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          surfaceWatchCalls += 1;
          yield create(WatchSurfaceDetailResponseSchema, {
            frame: {
              case: "chunk",
              value: create(SurfaceDetailChunkSchema, {
                agentId: "ag-coord",
                chunkSeq: 1n,
                kind: SurfaceChunkKind.REASONING_DELTA,
                chunkKind: "reasoning_delta",
                payload: new TextEncoder().encode("正在汇总两位 Worker 的交付检查项"),
              }),
            },
          });
          await new Promise<void>((resolve) => {
            callOpts?.signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
      },
      taskBoard: { listTasks: async () => ({ tasks: [] }) },
    },
  });

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, { swarmId: "sw-1" });
  try {
    await tick(30);

    // 顶栏严格仅 4 个正交标签：对话 / 任务看板 / 私信 / Agent 图谱
    const tabBtns = host.findAll((n) => n.attrs["data-chat-tab"] !== undefined);
    assert.deepEqual(
      tabBtns.map((b) => [b.attrs["data-chat-tab"], b.textAll()]),
      [
        ["chat", "对话"],
        ["tasks", "任务看板"],
        ["dm", "私信"],
        ["graph", "Agent 图谱"],
      ],
    );

    // 默认在 #main 处于「主控精简」模式：2 条 Worker DONE 汇报被折叠为 1 张摘要卡片
    const viewModeBox = host.findAll((n) => n.attrs["data-chat-view-mode"] !== undefined)[0];
    assert.equal(viewModeBox.attrs["data-chat-view-mode"], "compact");
    const folds = host.findAll((n) => n.attrs["data-worker-fold"] === "true");
    assert.equal(folds.length, 1, "两位 Worker 的 DONE 交付消息应折叠为 1 张 WorkerFold 摘要卡");
    assert.equal(folds[0].attrs["data-worker-fold-count"], "2");
    assert.equal(folds[0].attrs["data-worker-fold-done"], "2");
    assert.ok(folds[0].textAll().includes("worker-fe"));
    assert.ok(folds[0].textAll().includes("2 DONE ✓"));
    assert.ok(folds[0].textAll().includes("执行异常"));

    // 语义徽标渲染：任务发布消息显示「任务发布」徽标
    assert.equal(host.findAll((n) => n.attrs["data-msg-kind"] === "task-publish").length, 1);

    // LivePreview 接通 WatchSurfaceDetail 展示真实实时思考摘要而非死板占位
    assert.equal(surfaceWatchCalls, 1);
    const liveRow = host.findAll((n) => n.attrs["data-live-preview-agent"] === "ag-coord")[0];
    assert.ok(liveRow, "WORKING Coordinator 应渲染真实 LivePreview 行");
    assert.ok(liveRow.textAll().includes("思考中"));
    assert.ok(liveRow.textAll().includes("正在汇总两位 Worker 的交付检查项"));

    // 切换至「全部消息」模式：取消折叠，全部消息平铺展示
    host.findAll((n) => n.attrs["data-chat-view-mode-btn"] === "all")[0].trigger("click");
    assert.equal(host.findAll((n) => n.attrs["data-worker-fold"] === "true").length, 0);
    assert.equal(host.findAll((n) => n.attrs["data-msg-seq"] !== undefined).length, 4);
  } finally {
    handle.destroy();
  }

  // 验证 ?tab=channel 落到「对话」并聚焦频道选择器
  const chanHost = new FakeNode("div");
  const chanHandle = mountChatView(chanHost as unknown as HTMLElement, ctx, {
    swarmId: "sw-1",
    initialTab: "channel",
  });
  try {
    await tick(20);
    const chanSel = chanHost.findAll((n) => n.attrs["data-chat-channel-select"] === "true")[0];
    assert.ok(chanSel, "?tab=channel 应落到对话页并展示频道选择器");
    assert.equal(chanSel.focused, true, "?tab=channel 应自动聚焦频道选择器");
  } finally {
    chanHandle.destroy();
  }
});

test("AGY 风格任务看板：编辑目标、发布结构化任务、状态流转/改派与跳转关联消息及就地打开成员抽屉", async () => {
  const { body } = installFakeDom();
  const swarm = create(SwarmSchema, {
    swarmId: "sw-tb",
    brief: create(SwarmBriefSchema, { title: "原目标", body: "旧目标说明", rev: 4n }),
  });
  const coord = create(AgentSchema, {
    agentId: "ag-c",
    swarmId: "sw-tb",
    name: "lead",
    role: "coordinator",
    ownerId: "owner-alice",
    nodeId: "node-1",
    runtimeState: RuntimeState.WAITING,
  });
  const worker = create(AgentSchema, {
    agentId: "ag-w",
    swarmId: "sw-tb",
    name: "worker-ui",
    role: "worker",
    ownerId: "owner-alice",
    nodeId: "node-2",
    runtimeState: RuntimeState.WORKING,
  });

  let taskList: SwarmTask[] = [
    create(SwarmTaskSchema, {
      taskId: "task-1",
      swarmId: "sw-tb",
      title: "梳理活动时间线",
      body: "补齐历史与实时合并",
      status: SwarmTaskStatus.OPEN,
      priority: SwarmTaskPriority.HIGH,
      workstream: "frontend",
      assigneeAgentId: "ag-w",
      channel: "main",
      sourceEventUri: "board://hub-alpha/sw-tb/1#11",
    }),
  ];

  const publishedReqs: Array<Record<string, unknown>> = [];
  const updatedReqs: Array<Record<string, unknown>> = [];
  const proposeReqs: Array<Record<string, unknown>> = [];

  const { ctx, drawers, navigated } = makeTestContext({
    statePatch: { swarms: [swarm], agents: [coord, worker] },
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [coord, worker] }) },
      collab: {
        listChannels: async () => ({
          channels: [
            create(ChannelInfoSchema, { channel: "main", kind: ChannelKind.MAIN }),
            create(ChannelInfoSchema, { channel: "fe", kind: ChannelKind.TOPIC }),
          ],
        }),
        readMessages: async () => ({
          messages: [
            create(BoardMessageSchema, {
              ref: create(EventRefSchema, { seq: 11n }),
              eventUri: "board://hub-alpha/sw-tb/1#11",
              channel: "main",
              from: "human:alice",
              body: "[任务发布] 梳理活动时间线",
            }),
          ],
        }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      federation: {
        propose: async (req: Record<string, unknown>) => {
          proposeReqs.push(req);
          return { myCardId: "card-brief-1" };
        },
      },
      stream: {
        tailScope: async function* () {},
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {
      taskBoard: {
        listTasks: async () => ({ tasks: taskList }),
        publishTask: async (req: Record<string, unknown>) => {
          publishedReqs.push(req);
          const created = create(SwarmTaskSchema, {
            taskId: "task-2",
            swarmId: "sw-tb",
            title: String(req.title),
            body: String(req.body),
            status: SwarmTaskStatus.OPEN,
            priority: req.priority as SwarmTaskPriority,
            workstream: String(req.workstream),
            assigneeAgentId: String(req.assigneeAgentId),
            channel: String(req.channel || "main"),
            sourceEventUri: "board://hub-alpha/sw-tb/1#20",
          });
          taskList = [...taskList, created];
          return {
            task: created,
            boardSeq: 20n,
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
          };
        },
        updateTask: async (req: Record<string, unknown>) => {
          updatedReqs.push(req);
          taskList = taskList.map((t) =>
            t.taskId === req.taskId
              ? create(SwarmTaskSchema, {
                  ...t,
                  status:
                    (req.status as SwarmTaskStatus) !== SwarmTaskStatus.UNSPECIFIED
                      ? (req.status as SwarmTaskStatus)
                      : t.status,
                  assigneeAgentId: req.clearAssignee
                    ? ""
                    : req.assigneeAgentId
                      ? String(req.assigneeAgentId)
                      : t.assigneeAgentId,
                })
              : t,
          );
          const updated = taskList.find((t) => t.taskId === req.taskId);
          return { task: updated, result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }) };
        },
      },
      agentActivity: {
        listAgentActivity: async () => create(ListAgentActivityResponseSchema, { items: [], source: "node_store" }),
      },
      surfaceDetail: {
        watchSurfaceDetail: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          await new Promise<void>((resolve) => {
            callOpts?.signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
      },
    },
  });

  const host = new FakeNode("div");
  const handle = mountChatView(host as unknown as HTMLElement, ctx, {
    swarmId: "sw-tb",
    initialTab: "tasks",
  });
  try {
    await tick(25);

    // 1. Goal 卡片展示原目标，点「编辑目标」发起 SWARM_BRIEF 提案
    const goalCard = host.findAll((n) => n.attrs["data-task-board-goal"] === "true")[0];
    assert.ok(goalCard.textAll().includes("原目标"));
    host.findAll((n) => n.attrs["data-task-action"] === "edit-brief")[0].trigger("click");
    body.findAll((n) => n.attrs["data-modal-field"] === "title")[0].value = "新版 AGY 目标";
    body.findAll((n) => n.attrs["data-modal-field"] === "body")[0].value = "交付完整任务流转";
    body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0].trigger("click");
    await tick(20);
    assert.equal(proposeReqs.length, 1);
    assert.equal(proposeReqs[0].resourceKind, GovernedResourceKind.SWARM_BRIEF);

    // 2. 展开内联发布任务表单并提交 PublishTask
    host.findAll((n) => n.attrs["data-task-action"] === "toggle-publish")[0].trigger("click");
    const pubForm = host.findAll((n) => n.attrs["data-task-publish-form"] === "true")[0];
    assert.ok(pubForm, "应展示 data-task-publish-form 发布任务面板");
    pubForm.findAll((n) => n.attrs["data-task-field"] === "title")[0].value = "验收新任务卡";
    pubForm.findAll((n) => n.attrs["data-task-field"] === "body")[0].value = "覆盖发布与状态更新";
    pubForm.findAll((n) => n.attrs["data-task-field"] === "priority")[0].value = String(SwarmTaskPriority.URGENT);
    pubForm.findAll((n) => n.attrs["data-task-field"] === "workstream")[0].value = "qa";
    pubForm.findAll((n) => n.attrs["data-task-field"] === "assigneeAgentId")[0].value = "ag-w";
    pubForm.findAll((n) => n.attrs["data-task-field"] === "channel")[0].value = "fe";
    pubForm.trigger("submit", { preventDefault() {} });
    await tick(25);

    assert.equal(publishedReqs.length, 1);
    assert.equal(publishedReqs[0].title, "验收新任务卡");
    assert.equal(publishedReqs[0].priority, SwarmTaskPriority.URGENT);
    assert.equal(publishedReqs[0].workstream, "qa");
    assert.equal(publishedReqs[0].assigneeAgentId, "ag-w");
    assert.equal(publishedReqs[0].channel, "fe");
    assert.equal(publishedReqs[0].wakeAssignee, true);
    assert.equal(host.findAll((n) => n.attrs["data-task-card"] === "task-2").length, 1);
    assert.equal(host.findAll((n) => n.attrs["data-task-jump-latest"] === "true").length, 1);

    // 2.5 默认渲染全部卡片均为折叠态（正文、链接与流转按钮隐藏），点击 @assignee 阻断冒泡且不触发展开
    const card1Collapsed = host.findAll((n) => n.attrs["data-task-card"] === "task-1")[0];
    const card2Collapsed = host.findAll((n) => n.attrs["data-task-card"] === "task-2")[0];
    assert.equal(card1Collapsed.attrs["data-task-expanded"], "false");
    assert.equal(card2Collapsed.attrs["data-task-expanded"], "false");
    assert.equal(card1Collapsed.findAll((n) => n.attrs["data-task-body"] !== undefined).length, 0);
    assert.equal(card1Collapsed.findAll((n) => n.attrs["data-task-transition"] !== undefined).length, 0);
    assert.equal(card1Collapsed.findAll((n) => n.attrs["data-task-jump-source"] !== undefined).length, 0);

    let assigneeStopped = false;
    card1Collapsed
      .findAll((n) => n.attrs["data-task-assignee-btn"] === "ag-w")[0]
      .trigger("click", {
        preventDefault() {},
        stopPropagation() {
          assigneeStopped = true;
        },
      });
    assert.equal(assigneeStopped, true, "点击负责人徽章必须 stopPropagation 避免误触折叠");
    assert.equal(drawers.length, 1);
    assert.equal(navigated.length, 0);
    assert.equal(
      host.findAll((n) => n.attrs["data-task-card"] === "task-1")[0].attrs["data-task-expanded"],
      "false",
      "点击负责人徽章打开抽屉后卡片必须保持折叠态",
    );

    // 3. 点击卡片头部展开后可见正文、关联消息链接与状态流转按钮，完成 OPEN -> IN_PROGRESS 以及清空负责人
    host.findAll((n) => n.attrs["data-task-toggle"] === "task-1")[0].trigger("click");
    const card1Expanded = host.findAll((n) => n.attrs["data-task-card"] === "task-1")[0];
    assert.equal(card1Expanded.attrs["data-task-expanded"], "true");
    assert.equal(card1Expanded.findAll((n) => n.attrs["data-task-body"] === "task-1").length, 1);
    assert.equal(card1Expanded.findAll((n) => n.attrs["data-task-jump-source"] === "task-1").length, 1);

    host.findAll((n) => n.attrs["data-task-transition"] === "task-1:IN_PROGRESS")[0].trigger("click");
    await tick(20);
    assert.equal(updatedReqs[0]?.status, SwarmTaskStatus.IN_PROGRESS);
    const inProgCol = host.findAll((n) => n.attrs["data-task-column"] === "IN_PROGRESS")[0];
    const movedCard1 = inProgCol.findAll((n) => n.attrs["data-task-card"] === "task-1")[0];
    assert.ok(movedCard1);
    assert.equal(movedCard1.attrs["data-task-expanded"], "true", "状态流转后卡片应保留展开态");

    host.findAll((n) => n.attrs["data-task-toggle"] === "task-2")[0].trigger("click");
    const reassignSel = host.findAll((n) => n.attrs["data-task-reassign"] === "task-2")[0];
    reassignSel.value = "";
    reassignSel.trigger("change");
    await tick(20);
    assert.equal(updatedReqs[1]?.clearAssignee, true);

    // 4. 点击实时成员条就地打开 Agent 抽屉（不跳转路由）
    host.findAll((n) => n.attrs["data-task-member-card"] === "ag-c")[0].trigger("click");
    assert.equal(drawers.length, 2);
    assert.equal(navigated.length, 0);

    // 5. 点击展开态卡片上的「来源消息 ↗」切回「对话」全部消息模式并高亮关联消息
    host.findAll((n) => n.attrs["data-task-jump-source"] === "task-1")[0].trigger("click");
    await tick(20);
    const highlighted = host.findAll((n) => (n.attrs.class || "").includes("msg-row-highlight"));
    assert.equal(highlighted.length, 1);
    assert.equal(highlighted[0].attrs["data-msg-uri"], "board://hub-alpha/sw-tb/1#11");
  } finally {
    handle.destroy();
    for (const d of drawers) d.cleanup?.();
  }
});

test("任务看板默认折叠、一键全部展开/折叠、列头折叠、长目标正文折叠与后台刷新不丢展开态", async () => {
  installFakeDom();

  // 纯函数校验 SWARM GOAL 正文折叠判定（>140 字或含换行即折叠）
  assert.equal(isGoalBodyCollapsible("简短单行目标说明"), false);
  assert.equal(isGoalBodyCollapsible("第一行目标\n第二行补充说明"), true);
  assert.equal(isGoalBodyCollapsible("一".repeat(141)), true);

  const longGoalBody = "核心目标：改造任务看板默认折叠交互。\n第二行：避免几十行任务正文挤爆四栏。\n第三行：保障后台心跳刷新绝不丢失展开态。";
  const swarm = create(SwarmSchema, {
    swarmId: "sw-collapse",
    brief: create(SwarmBriefSchema, { title: "默认折叠验收", body: longGoalBody, rev: 3n }),
  });
  let members = [
    create(AgentSchema, {
      agentId: "ag-w1",
      swarmId: "sw-collapse",
      name: "worker-alpha",
      role: "worker",
      ownerId: "owner-alice",
      runtimeState: RuntimeState.WORKING,
    }),
  ];
  let currentTasks: SwarmTask[] = [
    create(SwarmTaskSchema, {
      taskId: "t-open",
      swarmId: "sw-collapse",
      title: "排查前端渲染卡顿",
      body: "第1行详细排查记录\n第2行详细排查记录\n第3行详细排查记录",
      status: SwarmTaskStatus.OPEN,
      priority: SwarmTaskPriority.URGENT,
      workstream: "perf",
      assigneeAgentId: "ag-w1",
      channel: "main",
      sourceEventUri: "board://hub-alpha/sw-collapse/1#1",
    }),
    create(SwarmTaskSchema, {
      taskId: "t-prog",
      swarmId: "sw-collapse",
      title: "补齐默认折叠单测与 E2E",
      body: "需要验证全部展开/折叠与列头折叠",
      status: SwarmTaskStatus.IN_PROGRESS,
      priority: SwarmTaskPriority.NORMAL,
      workstream: "qa",
      assigneeAgentId: "ag-w1",
      channel: "main",
    }),
    create(SwarmTaskSchema, {
      taskId: "t-done",
      swarmId: "sw-collapse",
      title: "历史已完成交付任务",
      body: "已完成交付报告正文内容",
      status: SwarmTaskStatus.DONE,
      priority: SwarmTaskPriority.LOW,
      workstream: "docs",
      assigneeAgentId: "ag-w1",
      channel: "main",
      resultEventUri: "board://hub-alpha/sw-collapse/1#9",
    }),
  ];

  const openedAgents: string[] = [];
  const { ctx } = makeTestContext({
    statePatch: { swarms: [swarm], agents: members },
    v1alpha1: {
      taskBoard: {
        listTasks: async () => ({ tasks: currentTasks }),
      },
    },
  });

  const host = new FakeNode("div");
  const handle = mountTaskBoardPanel(host as unknown as HTMLElement, ctx, {
    swarmId: "sw-collapse",
    getMembers: () => members,
    getChannels: () => [create(ChannelInfoSchema, { channel: "main", kind: ChannelKind.MAIN })],
    isStopLocked: () => false,
    onJumpToMessage: () => {},
    onOpenAgent: (ag) => openedAgents.push(ag.agentId),
  });
  try {
    await tick(25);

    // 1. 顶部 SWARM GOAL 长正文默认折叠为 2 行预览，点击「展开目标 / 收起目标」可切换
    const goalBody = host.findAll((n) => n.attrs["data-task-goal-body"] === "true")[0];
    assert.equal(goalBody.attrs["data-task-goal-collapsed"], "true");
    const goalToggle = host.findAll((n) => n.attrs["data-task-action"] === "toggle-goal-body")[0];
    assert.equal(goalToggle.attrs["aria-expanded"], "false");
    assert.equal(goalToggle.textAll(), "展开目标");

    goalToggle.trigger("click");
    assert.equal(
      host.findAll((n) => n.attrs["data-task-goal-body"] === "true")[0].attrs["data-task-goal-collapsed"],
      "false",
    );
    assert.equal(
      host.findAll((n) => n.attrs["data-task-action"] === "toggle-goal-body")[0].textAll(),
      "收起目标",
    );

    // 2. 默认 4 列全部展开，且全部 3 张任务卡均为折叠态（正文/跳转链接/流转按钮均隐藏）
    for (const colKey of ["OPEN", "IN_PROGRESS", "BLOCKED", "DONE"]) {
      const colToggle = host.findAll((n) => n.attrs["data-task-col-toggle"] === colKey)[0];
      assert.equal(colToggle.attrs["aria-expanded"], "true");
    }
    const allCards = host.findAll((n) => n.attrs["data-task-card"] !== undefined);
    assert.equal(allCards.length, 3);
    for (const card of allCards) {
      assert.equal(card.attrs["data-task-expanded"], "false");
      assert.equal(card.findAll((n) => n.attrs["data-task-body"] !== undefined).length, 0);
      assert.equal(card.findAll((n) => n.attrs["data-task-transition"] !== undefined).length, 0);
    }

    // 3. 单卡点击头部展开，且仅该卡展开，其他卡仍折叠
    const openToggle = host.findAll((n) => n.attrs["data-task-toggle"] === "t-open")[0];
    assert.equal(openToggle.attrs["aria-expanded"], "false");
    assert.ok(openToggle.textAll().includes("▸"));
    openToggle.trigger("click");

    const openCardAfter = host.findAll((n) => n.attrs["data-task-card"] === "t-open")[0];
    const progCardAfter = host.findAll((n) => n.attrs["data-task-card"] === "t-prog")[0];
    assert.equal(openCardAfter.attrs["data-task-expanded"], "true");
    assert.ok(openCardAfter.findAll((n) => n.attrs["data-task-toggle"] === "t-open")[0].textAll().includes("▾"));
    assert.equal(openCardAfter.findAll((n) => n.attrs["data-task-body"] === "t-open").length, 1);
    assert.equal(openCardAfter.findAll((n) => n.attrs["data-task-jump-source"] === "t-open").length, 1);
    assert.equal(openCardAfter.findAll((n) => n.attrs["data-task-transition"] !== undefined).length, 2);
    assert.equal(progCardAfter.attrs["data-task-expanded"], "false");

    // 4. 点击折叠卡上的 @assignee 直接开抽屉且不触发展开
    let stopped = false;
    progCardAfter
      .findAll((n) => n.attrs["data-task-assignee-btn"] === "ag-w1")[0]
      .trigger("click", {
        preventDefault() {},
        stopPropagation() {
          stopped = true;
        },
      });
    assert.equal(stopped, true);
    assert.deepEqual(openedAgents, ["ag-w1"]);
    assert.equal(
      host.findAll((n) => n.attrs["data-task-card"] === "t-prog")[0].attrs["data-task-expanded"],
      "false",
    );

    // 5. 后台状态变更心跳（handle.update）与异步刷新（handle.refresh）绝不重置已展开集合与目标展开态
    members = [
      create(AgentSchema, {
        ...members[0],
        runtimeState: RuntimeState.WAITING,
      }),
    ];
    handle.update();
    assert.equal(
      host.findAll((n) => n.attrs["data-task-card"] === "t-open")[0].attrs["data-task-expanded"],
      "true",
      "后台 update 后已展开任务卡不得被重置折叠",
    );
    assert.equal(
      host.findAll((n) => n.attrs["data-task-card"] === "t-prog")[0].attrs["data-task-expanded"],
      "false",
    );
    assert.equal(
      host.findAll((n) => n.attrs["data-task-goal-body"] === "true")[0].attrs["data-task-goal-collapsed"],
      "false",
      "后台 update 后已展开的目标正文不得被重置折叠",
    );

    currentTasks = currentTasks.map((t) =>
      t.taskId === "t-open" ? create(SwarmTaskSchema, { ...t, body: `${t.body}\n新增后台刷新行` }) : t,
    );
    await handle.refresh();
    const openCardRefreshed = host.findAll((n) => n.attrs["data-task-card"] === "t-open")[0];
    assert.equal(openCardRefreshed.attrs["data-task-expanded"], "true", "后台 refresh 不得丢失已展开态");
    assert.ok(openCardRefreshed.textAll().includes("新增后台刷新行"));

    // 6. 顶部「全部展开 / 全部折叠」一键切换
    const expandAllBtn = host.findAll((n) => n.attrs["data-task-action"] === "toggle-expand-all")[0];
    assert.equal(expandAllBtn.textAll(), "全部展开");
    expandAllBtn.trigger("click");
    assert.equal(expandAllBtn.textAll(), "全部折叠");
    for (const card of host.findAll((n) => n.attrs["data-task-card"] !== undefined)) {
      assert.equal(card.attrs["data-task-expanded"], "true");
    }
    expandAllBtn.trigger("click");
    assert.equal(expandAllBtn.textAll(), "全部展开");
    for (const card of host.findAll((n) => n.attrs["data-task-card"] !== undefined)) {
      assert.equal(card.attrs["data-task-expanded"], "false");
    }

    // 7. 点击列头折叠「已完成 DONE」整列，且后台刷新保持该列折叠，再次点击可恢复展开
    const doneColToggle = host.findAll((n) => n.attrs["data-task-col-toggle"] === "DONE")[0];
    doneColToggle.trigger("click");
    const doneColCollapsed = host.findAll((n) => n.attrs["data-task-column"] === "DONE")[0];
    assert.equal(doneColCollapsed.attrs["data-task-col-collapsed"], "true");
    assert.equal(
      doneColCollapsed.findAll((n) => n.attrs["data-task-col-toggle"] === "DONE")[0].attrs["aria-expanded"],
      "false",
    );
    assert.equal(doneColCollapsed.findAll((n) => n.attrs["data-task-card"] !== undefined).length, 0);

    await handle.refresh();
    assert.equal(
      host.findAll((n) => n.attrs["data-task-column"] === "DONE")[0].attrs["data-task-col-collapsed"],
      "true",
      "后台 refresh 不得重置已折叠的列",
    );

    host.findAll((n) => n.attrs["data-task-col-toggle"] === "DONE")[0].trigger("click");
    const doneColRestored = host.findAll((n) => n.attrs["data-task-column"] === "DONE")[0];
    assert.equal(doneColRestored.attrs["data-task-col-collapsed"], "false");
    assert.equal(doneColRestored.findAll((n) => n.attrs["data-task-card"] === "t-done").length, 1);
  } finally {
    handle.destroy();
  }
});

test("根治 2A：Store 成员实时合并、右栏 MEMBERS 就地展开抽屉与 pendingFocusAgentId 异步补开", async () => {
  installFakeDom();

  // 1. mergeSwarmAgentsIntoState 纯状态归约：保留其他 Swarm，追加新子 Worker 并更新状态
  const otherAgent = create(AgentSchema, { agentId: "ag-other", swarmId: "sw-other", name: "other" });
  const lead = create(AgentSchema, {
    agentId: "ag-lead",
    swarmId: "sw-sync",
    name: "lead",
    role: "coordinator",
    ownerId: "owner-alice",
    runtimeState: RuntimeState.WAITING,
  });
  const spawnedWorker = create(AgentSchema, {
    agentId: "ag-sub-9",
    swarmId: "sw-sync",
    name: "sub-worker-9",
    role: "worker",
    ownerId: "owner-alice",
    runtimeState: RuntimeState.WORKING,
  });

  const s0 = { ...createInitialConsoleState("dark"), agents: [otherAgent, lead] };
  const s1 = mergeSwarmAgentsIntoState(s0, "sw-sync", [lead, spawnedWorker]);
  assert.deepEqual(
    s1.agents.map((a) => a.agentId),
    ["ag-other", "ag-lead", "ag-sub-9"],
  );
  // 字段未变返回原引用
  assert.equal(mergeSwarmAgentsIntoState(s1, "sw-sync", [lead, spawnedWorker]), s1);

  // 2. chat.ts 收到 GetSwarmSnapshot + agentPresence 同步合并进 store.agents，且点击右栏成员就地打开抽屉
  let pushTail!: (frame: TailScopeResponse) => void;
  const swarm = create(SwarmSchema, { swarmId: "sw-sync" });
  const { ctx, store, drawers, navigated } = makeTestContext({
    statePatch: { swarms: [swarm], agents: [otherAgent, lead] },
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({ swarm, agents: [lead, spawnedWorker] }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          await new Promise<void>((resolve) => {
            pushTail = () => {};
            callOpts?.signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
        updateDraft: async () => ({}),
      },
    },
    v1alpha1: {
      agentActivity: {
        listAgentActivity: async () => create(ListAgentActivityResponseSchema, { items: [], source: "node_store" }),
      },
      surfaceDetail: {
        watchSurfaceDetail: async function* (_req: unknown, callOpts?: { signal?: AbortSignal }) {
          await new Promise<void>((resolve) => {
            callOpts?.signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        },
      },
    },
  });
  void pushTail;

  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(chatHost as unknown as HTMLElement, ctx, { swarmId: "sw-sync" });
  try {
    await tick(25);
    assert.ok(
      store.get().agents.some((a) => a.agentId === "ag-sub-9"),
      "GetSwarmSnapshot 返回的子 Worker 必须同步合并回 ctx.store.agents",
    );

    const memberBtn = chatHost.findAll((n) => n.attrs["data-chat-member-btn"] === "ag-sub-9")[0];
    assert.ok(memberBtn, "右侧 MEMBERS 列表应展示动态拉起的子 Worker");
    memberBtn.trigger("click");
    assert.equal(drawers.length, 1, "点击右栏成员必须就地打开 Agent 活动抽屉");
    assert.equal(navigated.length, 0, "点击右栏成员不应导航离开当前对话页");

    // 抽屉顶栏「前往 Agents 页 ↗」可显式导航至 /agents/<id>
    const gotoBtn = drawers[0].body.findAll((n) => n.attrs["data-agent-drawer-action"] === "goto-agents")[0];
    assert.ok(gotoBtn);
    gotoBtn.trigger("click");
    assert.equal(navigated[0], "/agents/ag-sub-9");
  } finally {
    chatHandle.destroy();
    for (const d of drawers) d.cleanup?.();
  }

  // 3. agentPresence 动态出现新 Worker 同样合并进 store.agents
  const liveFrames: TailScopeResponse[] = [
    create(TailScopeResponseSchema, {
      frame: {
        case: "agentPresence",
        value: create(AgentPresenceSchema, {
          agentId: "ag-dyn-presence",
          runtimeState: RuntimeState.WORKING,
          turnOpen: true,
        }),
      },
    }),
  ];
  const { ctx: presCtx, store: presStore } = makeTestContext({
    statePatch: { swarms: [swarm], agents: [lead] },
    clients: {
      swarm: { getSwarmSnapshot: async () => ({ swarm, agents: [lead] }) },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
      },
      stream: {
        tailScope: async function* () {
          await tick(10);
          for (const f of liveFrames) yield f;
        },
        updateDraft: async () => ({}),
      },
    },
  });
  const pHost = new FakeNode("div");
  const pHandle = mountChatView(pHost as unknown as HTMLElement, presCtx, { swarmId: "sw-sync" });
  try {
    await tick(30);
    assert.ok(presStore.get().agents.some((a) => a.agentId === "ag-dyn-presence"));
  } finally {
    pHandle.destroy();
  }

  // 4. mountAgentsView 冷启动未命中 focusedAgentId 时自动 refreshAll 并在首次命中后补开抽屉（且不重复弹）
  let refreshCount = 0;
  const lateWorker = create(AgentSchema, {
    agentId: "ag-late-42",
    swarmId: "sw-sync",
    name: "late-worker",
    role: "worker",
    ownerId: "owner-alice",
    runtimeState: RuntimeState.WAITING,
  });
  const agEnv = makeTestContext({
    statePatch: { agents: [lead] },
    onRefreshAll: async () => {
      refreshCount += 1;
    },
    v1alpha1: {
      agentActivity: {
        listAgentActivity: async () => create(ListAgentActivityResponseSchema, { items: [], source: "node_store" }),
      },
      surfaceDetail: {
        watchSurfaceDetail: async function* () {},
      },
    },
  });

  const agentsHost = new FakeNode("div");
  const agentsHandle = mountAgentsView(agentsHost as unknown as HTMLElement, agEnv.ctx, "ag-late-42");
  assert.equal(refreshCount, 1, "首次挂载未命中 focusedAgentId 时必须自动触发一次 refreshAll");
  assert.equal(agEnv.drawers.length, 0);

  // refreshAll 返回后 store.agents 写入 lateWorker，update() 自动补开抽屉一次
  agEnv.store.update((prev) => ({ ...prev, agents: [...prev.agents, lateWorker] }));
  agentsHandle.update();
  assert.equal(agEnv.drawers.length, 1, "数据到达后首次 update() 必须自动补开目标 Agent 抽屉");

  // 再次 update()（例如用户关闭抽屉后刷新）绝不再重复弹出
  agentsHandle.update();
  assert.equal(agEnv.drawers.length, 1, "已补开过一次后绝不得反复重弹抽屉");
  for (const d of agEnv.drawers) d.cleanup?.();
});

test("AGY 风格活动时间线抽屉：WAITING 历史回放 + 实时流合并、L2 reasoning_delta 与 pty_viewport 追加解码、跨 Owner 隔离", async () => {
  installFakeDom();

  // 纯函数校验：pty_viewport JSON 解码、chunk kind 归一化、来源徽章、按 Turn 分组
  const enc = new TextEncoder();
  assert.equal(
    decodeSurfaceChunkText({
      kind: SurfaceChunkKind.PTY_VIEWPORT,
      chunkKind: "pty_viewport",
      payload: enc.encode(JSON.stringify({ itemId: "cmd-1", delta: "$ pnpm test\n" })),
    }),
    "$ pnpm test\n",
  );
  assert.equal(
    normalizeSurfaceChunkKind({ kind: SurfaceChunkKind.UNSPECIFIED, chunkKind: "reasoning_delta" }),
    SurfaceChunkKind.REASONING_DELTA,
  );
  assert.equal(formatActivitySourceLabel("node_store"), "节点活动库");
  assert.equal(formatActivitySourceLabel("holder_ring"), "Holder 历史回捞");
  assert.equal(formatActivitySourceLabel("hub_fallback"), "Hub 消息回落");

  const waitingWorker = create(AgentSchema, {
    agentId: "ag-worker-wait",
    swarmId: "sw-1",
    name: "worker-audit",
    role: "worker",
    ownerId: "owner-alice",
    nodeId: "cs8000d",
    harness: "codex",
    model: "gpt-5",
    runtimeState: RuntimeState.WAITING,
  });

  const histItems = [
    create(AgentActivityItemSchema, {
      activitySeq: 1n,
      agentId: "ag-worker-wait",
      turnId: "turn-1",
      kind: AgentActivityKind.TASK_RECEIVED,
      title: "收到子任务",
      summary: "请审计前端路由与抽屉空白问题",
      status: "ok",
      createdAtUnixNs: 1_700_000_000_000_000_000n,
    }),
    create(AgentActivityItemSchema, {
      activitySeq: 2n,
      agentId: "ag-worker-wait",
      turnId: "turn-1",
      kind: AgentActivityKind.REASONING,
      title: "分析根因",
      summary: "检查 store.agents 同步链路",
      detail: "完整思考步骤：chat.ts 未回写 store.agents",
      status: "ok",
      createdAtUnixNs: 1_700_000_001_000_000_000n,
    }),
    create(AgentActivityItemSchema, {
      activitySeq: 3n,
      agentId: "ag-worker-wait",
      turnId: "turn-1",
      kind: AgentActivityKind.COMMAND,
      title: "pnpm test",
      summary: "exit_code=0",
      detail: "PASS 31/31",
      status: "ok",
      createdAtUnixNs: 1_700_000_002_000_000_000n,
    }),
    create(AgentActivityItemSchema, {
      activitySeq: 4n,
      agentId: "ag-worker-wait",
      turnId: "turn-1",
      kind: AgentActivityKind.BOARD_POST,
      title: "汇报完成",
      summary: "已提交审计报告",
      sourceRef: "board://hub-alpha/sw-1/1#15",
      status: "ok",
      createdAtUnixNs: 1_700_000_003_000_000_000n,
    }),
  ];
  assert.equal(groupActivityItemsByTurn(histItems).length, 1);

  const watchReqs: Array<Record<string, unknown>> = [];
  let updateInterestCalls = 0;
  let streamAborted = false;

  const { ctx, drawers } = makeTestContext({
    statePatch: { agents: [waitingWorker] },
    clients: {
      diagnostic: {
        explainAgent: async () => ({
          explanation: create(AgentExplanationSchema, {
            holderVersion: "holder-v1.2",
            processGroupId: 4242,
            liveChildPids: [4243],
            mcpEndpointPath: "/mcp/v1/worker",
          }),
        }),
      },
    },
    v1alpha1: {
      agentActivity: {
        listAgentActivity: async () =>
          create(ListAgentActivityResponseSchema, {
            items: histItems,
            latestSeq: 4n,
            hasMore: false,
            source: "holder_ring",
          }),
      },
      surfaceDetail: {
        watchSurfaceDetail: async function* (req: Record<string, unknown>, callOpts?: { signal?: AbortSignal }) {
          watchReqs.push(req);
          const frames: WatchSurfaceDetailResponse[] = [
            create(WatchSurfaceDetailResponseSchema, {
              frame: { case: "initialBarriers", value: { barriers: [] } },
            }),
            create(WatchSurfaceDetailResponseSchema, {
              frame: {
                case: "chunk",
                value: create(SurfaceDetailChunkSchema, {
                  agentId: "ag-worker-wait",
                  chunkSeq: 10n,
                  turnId: "turn-2",
                  kind: SurfaceChunkKind.REASONING_DELTA,
                  chunkKind: "reasoning_delta",
                  payload: enc.encode("实时思考：补充边界校验"),
                }),
              },
            }),
            create(WatchSurfaceDetailResponseSchema, {
              frame: {
                case: "chunk",
                value: create(SurfaceDetailChunkSchema, {
                  agentId: "ag-worker-wait",
                  chunkSeq: 11n,
                  turnId: "turn-2",
                  kind: SurfaceChunkKind.PTY_VIEWPORT,
                  chunkKind: "pty_viewport",
                  payload: enc.encode(JSON.stringify({ delta: "line-1\n" })),
                }),
              },
            }),
            create(WatchSurfaceDetailResponseSchema, {
              frame: {
                case: "chunk",
                value: create(SurfaceDetailChunkSchema, {
                  agentId: "ag-worker-wait",
                  chunkSeq: 12n,
                  turnId: "turn-2",
                  kind: SurfaceChunkKind.PTY_VIEWPORT,
                  chunkKind: "pty_viewport",
                  payload: enc.encode(JSON.stringify({ delta: "line-2\n" })),
                }),
              },
            }),
            create(WatchSurfaceDetailResponseSchema, {
              frame: {
                case: "chunk",
                value: create(SurfaceDetailChunkSchema, {
                  agentId: "ag-worker-wait",
                  chunkSeq: 13n,
                  turnId: "turn-2",
                  kind: SurfaceChunkKind.TOKEN_DELTA,
                  chunkKind: "token_delta",
                  payload: enc.encode("已确认修复生效。"),
                }),
              },
            }),
          ];
          for (const f of frames) yield f;
          await new Promise<void>((resolve) => {
            callOpts?.signal?.addEventListener(
              "abort",
              () => {
                streamAborted = true;
                resolve();
              },
              { once: true },
            );
          });
        },
        updateSurfaceInterest: async () => {
          updateInterestCalls += 1;
          return {};
        },
      },
    },
  });

  openAgentDetailDrawer(ctx, waitingWorker);
  await tick(30);

  assert.equal(drawers.length, 1);
  const body = drawers[0].body;

  // 1. 默认选中「活动时间线」并携带 replayRecent=true
  assert.equal(watchReqs.length, 1);
  assert.equal(watchReqs[0].replayRecent, true);
  assert.equal(watchReqs[0].afterSeq, 0n);

  const timelineTabBtn = body.findAll((n) => n.attrs["data-agent-tab"] === "timeline")[0];
  assert.ok((timelineTabBtn.attrs.class || "").includes("active"));
  assert.equal(body.findAll((n) => n.attrs["data-activity-source"] === "holder_ring")[0]?.textAll(), "Holder 历史回捞");
  assert.equal(body.findAll((n) => n.attrs["data-activity-seq"] !== undefined).length, 4);
  assert.ok(body.textAll().includes("请审计前端路由与抽屉空白问题"));
  assert.ok(body.textAll().includes("pnpm test"));

  // 实时流块无缝合并至底部「LIVE · 实时进行中」卡片
  const liveCard = body.findAll((n) => n.attrs["data-activity-live"] === "true")[0];
  assert.ok(liveCard, "实时流块应追加展示于时间线底部实时卡片");
  assert.ok(liveCard.textAll().includes("实时思考：补充边界校验"));
  assert.ok(liveCard.textAll().includes("已确认修复生效。"));

  // 2. 切换至「原始 L2 流」：验证 reasoning_delta 渲染 & pty_viewport 追加纯文本（零裸 JSON，无覆写）
  body.findAll((n) => n.attrs["data-agent-tab"] === "l2")[0].trigger("click");
  const reasoningSec = body.findAll((n) => n.attrs["data-l2-section"] === "reasoning")[0];
  assert.ok(reasoningSec?.textAll().includes("实时思考：补充边界校验"));
  const ptySec = body.findAll((n) => n.attrs["data-l2-section"] === "pty")[0];
  assert.ok(ptySec?.textAll().includes("line-1\nline-2\n"), "pty_viewport 必须按追加模式保留全部两行纯文本");
  assert.equal(ptySec?.textAll().includes('{"delta"'), false, "pty_viewport 严禁输出未解码裸 JSON");

  // 3. 切换至「诊断 Explain」：保留 5 段白盒与 holderVersion / PGID
  body.findAll((n) => n.attrs["data-agent-tab"] === "explain")[0].trigger("click");
  assert.ok(body.textAll().includes("holder-v1.2"));
  assert.ok(body.textAll().includes("4242"));

  // 4. 关闭抽屉仅中止 L2 流，绝不追发 UpdateSurfaceInterest
  drawers[0].cleanup?.();
  await tick(15);
  assert.equal(streamAborted, true);
  assert.equal(updateInterestCalls, 0);

  // 5. 跨 Owner 隔离：严禁调用 listAgentActivity 或 watchSurfaceDetail
  let crossActivityCalls = 0;
  let crossWatchCalls = 0;
  const foreignAgent = create(AgentSchema, {
    agentId: "ag-bob",
    ownerId: "owner-bob",
    redacted: true,
    name: "bob-worker",
    role: "worker",
  });
  const foreignEnv = makeTestContext({
    statePatch: { agents: [foreignAgent] },
    v1alpha1: {
      agentActivity: {
        listAgentActivity: async () => {
          crossActivityCalls += 1;
          return create(ListAgentActivityResponseSchema, {});
        },
      },
      surfaceDetail: {
        watchSurfaceDetail: async function* () {
          crossWatchCalls += 1;
        },
      },
    },
  });
  openAgentDetailDrawer(foreignEnv.ctx, foreignAgent);
  await tick(20);
  assert.equal(crossActivityCalls, 0);
  assert.equal(crossWatchCalls, 0);
  assert.ok(foreignEnv.drawers[0].body.textAll().includes("ISOLATED"));
  foreignEnv.drawers[0].cleanup?.();
});
