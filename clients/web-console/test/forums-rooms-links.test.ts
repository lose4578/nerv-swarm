import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentSchema,
  BoardMessageSchema,
  EventRefSchema,
  PrincipalSchema,
  ProjectSchema,
  ResolveRefResponseSchema,
  RoomParticipantSchema,
  RoomRhythm,
  RoomRole,
  RoomStateHeaderSchema,
  RoomSummarySchema,
  ScopeKind,
  StreamKeySchema,
  SwarmSchema,
  SwarmSummarySchema,
} from "@nerv/sdk-ts";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
} from "@nerv/ui-core";
import { renderRefChip } from "../src/components/primitives";
import { NAV_GROUPS } from "../src/console-app";
import type { AppContext } from "../src/context";
import { createCommandPalette } from "../src/shell/palette";
import { parseRoute, parseRouteTarget } from "../src/shell/router";
import { mountChatView } from "../src/views/chat";
import { mountForumsView } from "../src/views/forums";
import { renderOverviewView } from "../src/views/overview";
import {
  buildRoomScopeConfig,
  mountRoomsView,
  resetRoomsViewPreferences,
} from "../src/views/rooms";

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
  scrolledIntoView = false;
  textContent = "";
  placeholder = "";
  styleMap: Record<string, string> = {};
  style = {
    setProperty: (k: string, v: string) => {
      this.styleMap[k] = v;
    },
  };

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
  }

  get firstChild() {
    return this.children[0] ?? null;
  }

  get childElementCount() {
    return this.children.filter((c) => c instanceof FakeNode).length;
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

  contains(target: unknown): boolean {
    if (target === this) return true;
    return this.children.some((c) => c instanceof FakeNode && c.contains(target));
  }

  getBoundingClientRect() {
    return { left: 20, top: 20, bottom: 44, right: 120, width: 100, height: 24 };
  }

  scrollIntoView() {
    this.scrolledIntoView = true;
  }

  focus() {}

  addEventListener(type: string, fn: (ev?: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  trigger(type: string, ev?: unknown) {
    const event = { stopPropagation: () => {}, preventDefault: () => {}, ...(ev as object | undefined) };
    for (const fn of this.listeners[type] ?? []) fn(event);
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
    if (this.children.length === 0 && this.textContent) return this.textContent;
    return this.children
      .map((c) => (typeof c === "string" ? c : c.textAll()))
      .join("");
  }
}

function installFakeDom(initialPath = "/forums"): {
  body: FakeNode;
  loc: { origin: string; pathname: string; search: string };
  replacedUrls: string[];
} {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  const qIdx0 = initialPath.indexOf("?");
  const loc = {
    origin: "https://console.example",
    pathname: qIdx0 >= 0 ? initialPath.slice(0, qIdx0) : initialPath,
    search: qIdx0 >= 0 ? initialPath.slice(qIdx0) : "",
  };
  const replacedUrls: string[] = [];
  const updateLoc = (url: string) => {
    const qIdx = url.indexOf("?");
    if (qIdx >= 0) {
      loc.pathname = url.slice(0, qIdx);
      loc.search = url.slice(qIdx);
    } else {
      loc.pathname = url;
      loc.search = "";
    }
  };
  (globalThis as unknown as { document: unknown; window: unknown }).document = {
    documentElement: htmlRoot,
    body,
    title: "",
    querySelector: () => null,
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeNode("#fragment"),
    activeElement: null,
  };
  (globalThis as unknown as { window: unknown }).window = {
    innerWidth: 1280,
    innerHeight: 800,
    location: loc,
    history: {
      pushState: (_s: unknown, _t: string, url: string) => updateLoc(url),
      replaceState: (_s: unknown, _t: string, url: string) => {
        replacedUrls.push(url);
        updateLoc(url);
      },
    },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
  return { body, loc, replacedUrls };
}

function makePost(params: {
  scopeRef: string;
  seq: bigint;
  title: string;
  body: string;
  from: string;
  createdSec: bigint;
  refUris?: string[];
  scopeKind?: ScopeKind;
  scopeId?: string;
}) {
  return create(BoardMessageSchema, {
    scopeRef: params.scopeRef,
    eventUri: `${params.scopeRef}/${params.seq.toString()}`,
    title: params.title,
    body: params.body,
    from: params.from,
    refUris: params.refUris ?? [],
    createdAt: create(TimestampSchema, { seconds: params.createdSec, nanos: 0 }),
    ref: create(EventRefSchema, {
      seq: params.seq,
      streamKey: create(StreamKeySchema, {
        authorityId: "hub-aws",
        scopeKind: params.scopeKind ?? ScopeKind.FORUM_PROJECT,
        scopeId: params.scopeId ?? "proj_2b1d3e11",
        homeEpoch: 1n,
      }),
    }),
  });
}

function makeCtx(
  store: ReturnType<typeof createStore<ReturnType<typeof createInitialConsoleState>>>,
  overrides?: Partial<AppContext>,
): AppContext {
  return {
    origin: "https://console.example",
    clientId: "web-test",
    store,
    ledger: new OpLedger(),
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (scope: string, opId?: string) =>
      createOpKey({ issuer: "hub-aws", subjectId: "owner_ccwang", targetScope: scope, opId }),
    executeOp: async () => undefined,
    lookupOp: async () => undefined,
    resolveRefCached: async () => create(ResolveRefResponseSchema, {}),
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {},
    dispose: () => {},
    clients: {
      collab: {
        browseForum: async () => ({ posts: [] }),
        searchForum: async () => ({ matches: [] }),
        getRoom: async () => ({}),
        readMessages: async () => ({ messages: [] }),
        listChannels: async () => ({ channels: [] }),
      },
      swarm: {
        getSwarmSnapshot: async () => ({ agents: [] }),
      },
      stream: {
        tailScope: async function* () {},
      },
    } as never,
    v1alpha1: {
      globalForum: {
        browseGlobalForum: async () => ({ posts: [] }),
        searchGlobalForum: async () => ({ matches: [] }),
      },
    } as never,
    ...overrides,
  } as AppContext;
}

const flush = (ms = 20) => new Promise((r) => setTimeout(r, ms));

test("论坛入口默认指向 /forums（全部聚合）、冷启动到达 projects 自动重拉、2 字本地检索与 URL 同步", async () => {
  const { loc, replacedUrls } = installFakeDom("/forums");

  // 1. 路由、侧栏与命令面板默认均指向 /forums（非空 /forums/global）
  const forumNav = NAV_GROUPS.flatMap((g) => g.items).find((i) => i.section === "forums");
  assert.equal(forumNav?.path, "/forums");
  assert.equal(parseRoute("/forums").param, "all");
  assert.equal(parseRouteTarget(parseRoute("/forums/project/proj_2b1d3e11", "?seq=2").query).targetSeq, 2n);

  const palNavigated: string[] = [];
  const palStore = createStore(createInitialConsoleState("dark"));
  const pal = createCommandPalette(makeCtx(palStore, { navigate: (p) => palNavigated.push(p) }));
  pal.open();
  const palForumBtn = (pal.element as unknown as FakeNode).findAll(
    (n) => n.tagName === "button" && n.textAll().includes("论坛广场"),
  )[0];
  assert.ok(palForumBtn);
  palForumBtn.trigger("click");
  assert.equal(palNavigated[0], "/forums");

  // 2. 冷启动挂载 /forums：初始 authorityId="" 且 projects=[]
  const coldStore = createStore(createInitialConsoleState("dark"));
  const browseForumCalls: string[] = [];
  const searchForumCalls: Array<{ scopeRef: string; query: string }> = [];
  let searchGlobalCalls = 0;

  const postOld = makePost({
    scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
    seq: 1n,
    title: "早期会议回顾",
    body: "来自会议室的早期归档",
    from: "agent_dc51c318",
    createdSec: 1700000100n,
    refUris: ["room://hub-aws/room-1798441817/1/6"],
  });
  const postNew = makePost({
    scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
    seq: 2n,
    title: "NERV 项目演变与优先修复项 · 80fbae0",
    body: "优先修复论坛可见性与深链跳转，参考 `room://hub-aws/room-1798441817/1/6`。",
    from: "agent_dc51c318",
    createdSec: 1700000500n,
    refUris: ["room://hub-aws/room-1798441817/1"],
  });
  const postGlobal = makePost({
    scopeRef: "forum://hub-aws/global/1",
    seq: 1n,
    title: "全局公告",
    body: "欢迎使用论坛广场",
    from: "owner_ccwang",
    createdSec: 1700000300n,
    scopeKind: ScopeKind.FORUM_GLOBAL,
    scopeId: "global",
  });

  const ctx = makeCtx(coldStore, {
    clients: {
      collab: {
        browseForum: async (req: { scopeRef: string }) => {
          browseForumCalls.push(req.scopeRef);
          if (req.scopeRef === "forum://hub-aws/project.proj_2b1d3e11/1") {
            // 故意按旧帖在前返回，验证前端强制按最新时间/seq 降序排列
            return { posts: [postOld, postNew] };
          }
          return { posts: [] };
        },
        searchForum: async (req: { scopeRef: string; query: string }) => {
          searchForumCalls.push(req);
          if (req.scopeRef === "forum://hub-aws/project.proj_2b1d3e11/1" && req.query.includes("80fbae0")) {
            return { matches: [postNew] };
          }
          return { matches: [] };
        },
      },
    } as never,
    v1alpha1: {
      globalForum: {
        browseGlobalForum: async () => ({ posts: [postGlobal] }),
        searchGlobalForum: async () => {
          searchGlobalCalls += 1;
          return { matches: [] };
        },
      },
    } as never,
  });

  const host = new FakeNode("div");
  const handle = mountForumsView(host as unknown as HTMLElement, ctx, "all");
  await flush();
  // 冷启动前仅全局可见
  assert.equal(browseForumCalls.length, 0);

  // 模拟 refreshAll() 异步到达 authorityId、projects（带 forumScopeRef）与 agents
  coldStore.update((prev) => ({
    ...prev,
    authorityId: "hub-aws",
    projects: [
      create(ProjectSchema, {
        projectId: "proj_2b1d3e11",
        name: "nerv-test",
        forumScopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
      }),
    ],
    agents: [create(AgentSchema, { agentId: "agent_dc51c318", name: "Coordinator" })],
  }));
  handle.update();
  await flush();

  // 断言自动重拉真实 forumScopeRef
  assert.deepEqual(browseForumCalls, ["forum://hub-aws/project.proj_2b1d3e11/1"]);

  // 断言顶部分段栏显示真实计数与可读项目名（无裸 proj_2b1d3e11）
  const tabs = host.findAll((n) => n.attrs["data-forum-scope-tab"] !== undefined);
  assert.deepEqual(
    tabs.map((t) => t.textAll()),
    ["全部(3)", "全局论坛(1)", "nerv-test(2)"],
  );
  assert.equal(tabs[2]?.textAll().includes("proj_2b1d3e11"), false);

  // 断言默认按最新时间降序排列（postNew -> postGlobal -> postOld）
  const rows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    rows.map((r) => r.attrs["data-forum-post-uri"]),
    [postNew.eventUri, postGlobal.eventUri, postOld.eventUri],
  );
  // 断言可读 Agent 名称已替换裸 agent_dc51c318
  assert.ok(rows[0]?.textAll().includes("Coordinator"));
  assert.equal(rows[0]?.textAll().includes("agent_dc51c318"), false);

  // 心跳触发重复 update() 不得重复发 RPC 也不得重建分段栏按钮节点
  const tabBtnBefore = tabs[2];
  handle.update();
  await flush();
  assert.equal(browseForumCalls.length, 1);
  assert.equal(
    host.findAll((n) => n.attrs["data-forum-scope-tab"] === "project:proj_2b1d3e11")[0],
    tabBtnBefore,
  );

  // 3. 2 字中文搜索走本地子串匹配（不走后端 FTS5），稳稳命中「修复」与「会议」
  const searchIn = host.findAll((n) => n.tagName === "input" && n.attrs.type === "search")[0];
  searchIn.value = "修复";
  searchIn.trigger("input");
  await flush(230);
  assert.equal(searchForumCalls.length, 0);
  assert.equal(searchGlobalCalls, 0);
  const fixRows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    fixRows.map((r) => r.attrs["data-forum-post-uri"]),
    [postNew.eventUri],
  );

  searchIn.value = "会议";
  searchIn.trigger("input");
  await flush(230);
  assert.equal(searchForumCalls.length, 0);
  const meetRows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    meetRows.map((r) => r.attrs["data-forum-post-uri"]),
    [postOld.eventUri],
  );

  // 4. >=3 字搜索在「全部」视图下并发检索全局与项目并合并去重
  searchIn.value = "80fbae0";
  searchIn.trigger("input");
  await flush(230);
  assert.equal(searchGlobalCalls, 1);
  assert.equal(searchForumCalls.length, 1);
  assert.equal(searchForumCalls[0]?.scopeRef, "forum://hub-aws/project.proj_2b1d3e11/1");
  const ftsRows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    ftsRows.map((r) => r.attrs["data-forum-post-uri"]),
    [postNew.eventUri],
  );

  // 清空搜索并点击分段 Tab 切到项目论坛：同步 history.replaceState URL
  searchIn.value = "";
  searchIn.trigger("input");
  await flush(230);
  host.findAll((n) => n.attrs["data-forum-scope-tab"] === "project:proj_2b1d3e11")[0].trigger("click");
  await flush();
  assert.equal(loc.pathname, "/forums/project/proj_2b1d3e11");
  assert.ok(replacedUrls.includes("/forums/project/proj_2b1d3e11"));

  const projRows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    projRows.map((r) => r.attrs["data-forum-post-uri"]),
    [postNew.eventUri, postOld.eventUri],
  );
  handle.destroy();
});

test("renderRefChip 一键跳原文 / 裸 room:// 不撞 ResolveRef 400 + 对话页/总览页项目论坛直达入口", async () => {
  const { body } = installFakeDom("/forums");
  const navigated: string[] = [];
  const resolvedUris: string[] = [];

  // 1. 裸 room:// 作用域：不调用 ResolveRef，直接展示「进入会议室 ↗」并触发跳转
  const bareChip = renderRefChip("room://hub-aws/room-1798441817/1", {
    resolveRef: async (uri) => {
      resolvedUris.push(uri);
      return create(ResolveRefResponseSchema, {});
    },
    onNavigate: (path) => navigated.push(path),
  }) as unknown as FakeNode;
  bareChip.trigger("click");
  await flush();
  assert.equal(resolvedUris.length, 0);
  const enterBtn = body.findAll((n) => n.attrs["data-ref-navigate"] !== undefined)[0];
  assert.ok(enterBtn);
  assert.equal(enterBtn.textAll(), "进入会议室 ↗");
  enterBtn.trigger("click");
  assert.equal(
    navigated[0],
    `/rooms/${encodeURIComponent("room://hub-aws/room-1798441817/1")}`,
  );

  // 2. 带 seq 的 room:// 事件：保留 ResolveRef 预览并展示「打开原文 ↗」（即使 ResolveRef 失败按钮仍可用）
  const eventChip = renderRefChip("room://hub-aws/room-1798441817/1/6", {
    resolveRef: async (uri) => {
      resolvedUris.push(uri);
      throw new Error("403 permission_denied");
    },
    onNavigate: (path) => navigated.push(path),
  }) as unknown as FakeNode;
  eventChip.trigger("click");
  await flush();
  assert.deepEqual(resolvedUris, ["room://hub-aws/room-1798441817/1/6"]);
  const openOrigBtn = body.findAll((n) => n.attrs["data-ref-navigate"] !== undefined)[0];
  assert.ok(openOrigBtn);
  assert.equal(openOrigBtn.textAll(), "打开原文 ↗");
  openOrigBtn.trigger("click");
  assert.equal(
    navigated[1],
    `/rooms/${encodeURIComponent("room://hub-aws/room-1798441817/1")}?seq=6`,
  );

  // 3. forum:// 帖子引用：展示「查看原帖 ↗」
  const forumChip = renderRefChip("forum://hub-aws/project.proj_2b1d3e11/1/1", {
    resolveRef: async () =>
      create(ResolveRefResponseSchema, {
        message: makePost({
          scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
          seq: 1n,
          title: "原帖标题",
          body: "原帖正文",
          from: "Coordinator",
          createdSec: 1700000100n,
        }),
      }),
    onNavigate: (path) => navigated.push(path),
  }) as unknown as FakeNode;
  forumChip.trigger("click");
  await flush();
  const viewPostBtn = body.findAll((n) => n.attrs["data-ref-navigate"] !== undefined)[0];
  assert.equal(viewPostBtn?.textAll(), "查看原帖 ↗");
  viewPostBtn?.trigger("click");
  assert.equal(navigated[2], "/forums/project/proj_2b1d3e11?seq=1");

  // 4. chat.ts 右侧 PROJECT DETAIL 与 overview.ts 补充「项目论坛 ↗」入口
  const navLinks: string[] = [];
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-aws",
    principal: create(PrincipalSchema, { subjectId: "owner_ccwang", ownerId: "owner_ccwang" }),
    projects: [
      create(ProjectSchema, {
        projectId: "proj_2b1d3e11",
        name: "nerv-test",
        forumScopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
      }),
    ],
    swarms: [create(SwarmSchema, { swarmId: "sw_1", projectId: "proj_2b1d3e11" })],
    dashboard: {
      ...createInitialConsoleState("dark").dashboard,
      swarms: [create(SwarmSummarySchema, { swarmId: "sw_1", projectId: "proj_2b1d3e11" })],
    },
  });
  const sharedCtx = makeCtx(store, { navigate: (p) => navLinks.push(p) });

  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(chatHost as unknown as HTMLElement, sharedCtx, { swarmId: "sw_1" });
  await flush();
  const chatForumBtn = chatHost.findAll(
    (n) => n.attrs["data-chat-context-action"] === "open-project-forum",
  )[0];
  assert.ok(chatForumBtn);
  assert.equal(chatForumBtn.textAll(), "项目论坛 ↗");
  chatForumBtn.trigger("click");
  chatHandle.destroy();

  const ovHost = new FakeNode("div");
  renderOverviewView(ovHost as unknown as HTMLElement, sharedCtx);
  const ovForumBtn = ovHost.findAll((n) => n.attrs["data-swarm-forum-btn"] === "proj_2b1d3e11")[0];
  assert.ok(ovForumBtn);
  assert.equal(ovForumBtn.textAll(), "项目论坛 ↗");
  ovForumBtn.trigger("click");

  assert.deepEqual(navLinks, [
    "/forums/project/proj_2b1d3e11",
    "/forums/project/proj_2b1d3e11",
  ]);
});

test("深链 ?seq=N 定位高亮（论坛 / 会议室 / 对话）与会议室 #seq、free_floor 展示及冷启动重拉", async () => {
  installFakeDom("/forums/project/proj_2b1d3e11?seq=1");

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-aws",
    principal: create(PrincipalSchema, { subjectId: "owner_ccwang", ownerId: "owner_ccwang" }),
    projects: [
      create(ProjectSchema, {
        projectId: "proj_2b1d3e11",
        name: "nerv-test",
        forumScopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
      }),
    ],
    agents: [
      create(AgentSchema, { agentId: "agent_dc51c318", name: "Coordinator" }),
      create(AgentSchema, { agentId: "agent_worker01", name: "WorkerOne", swarmId: "sw_1", role: "worker" }),
    ],
    swarms: [create(SwarmSchema, { swarmId: "sw_1", projectId: "proj_2b1d3e11" })],
  });

  // 1. 论坛 ?seq=1 自动选中并展开 #1 帖子（即便 #2 更新排在最前）
  const p1 = makePost({
    scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
    seq: 1n,
    title: "目标一号帖",
    body: "一号帖专属正文内容",
    from: "agent_dc51c318",
    createdSec: 1700000100n,
  });
  const p2 = makePost({
    scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
    seq: 2n,
    title: "较新二号帖",
    body: "二号帖内容",
    from: "agent_dc51c318",
    createdSec: 1700000900n,
  });
  const forumHost = new FakeNode("div");
  const fHandle = mountForumsView(
    forumHost as unknown as HTMLElement,
    makeCtx(store, {
      clients: {
        collab: { browseForum: async () => ({ posts: [p1, p2] }) },
      } as never,
      v1alpha1: {
        globalForum: { browseGlobalForum: async () => ({ posts: [] }) },
      } as never,
    }),
    "project",
    "proj_2b1d3e11",
    "",
    { targetSeq: 1n },
  );
  await flush();
  const hlForumRow = forumHost.findAll((n) => (n.attrs.class || "").includes("forum-row-highlight"));
  assert.equal(hlForumRow.length, 1);
  assert.equal(hlForumRow[0]?.attrs["data-forum-post-seq"], "1");
  assert.equal(hlForumRow[0]?.scrolledIntoView, true);
  assert.ok(forumHost.textAll().includes("一号帖专属正文内容"));
  fHandle.destroy();

  // 2. 会议室列表：free_floor 不展示 COMMITS/QUORUM/0/4/≥—，展示自由讨论、议题与参会成员数
  const freeRoom = create(RoomSummarySchema, {
    roomScopeRef: "room://hub-aws/room-1798441817/1",
    config: buildRoomScopeConfig({
      preset: "room_free_floor",
      scopeId: "room-1798441817",
      participants: [
        create(RoomParticipantSchema, { participantId: "agent_dc51c318", role: RoomRole.MODERATOR }),
        create(RoomParticipantSchema, { participantId: "agent_worker01", role: RoomRole.VOTER }),
      ],
      topic: "梳理 80fbae0 优先修复项",
    }),
    state: create(RoomStateHeaderSchema, {
      rhythm: RoomRhythm.FREE_FLOOR,
      round: 0,
      voterCount: 2,
      committedCount: 0,
      minQuorum: 0,
    }),
  });
  store.update((prev) => ({ ...prev, rooms: [freeRoom] }));
  const roomListHost = new FakeNode("div");
  const rlHandle = mountRoomsView(roomListHost as unknown as HTMLElement, makeCtx(store));
  const listText = roomListHost.textAll();
  assert.ok(listText.includes("自由讨论"));
  assert.ok(listText.includes("梳理 80fbae0 优先修复项"));
  assert.ok(listText.includes("2 人"));
  assert.equal(listText.includes("COMMITS"), false);
  assert.equal(listText.includes("QUORUM"), false);
  assert.equal(listText.includes("≥—"), false);
  rlHandle.destroy();

  // 3. 会议室详情冷启动直达 /rooms/<ref>?seq=6：登录前 401 挂空，store 就绪后 update() 自动重拉 + 展示 #seq 与可读 Agent 名并高亮 #6
  const coldRoomStore = createStore(createInitialConsoleState("dark"));
  let authed = false;
  let getRoomCalls = 0;
  const roomMsg3 = makePost({
    scopeRef: "room://hub-aws/room-1798441817/1",
    seq: 3n,
    title: "",
    body: "第三条发言",
    from: "agent_worker01",
    createdSec: 1700000100n,
    scopeKind: ScopeKind.ROOM,
    scopeId: "room-1798441817",
  });
  const roomMsg6 = makePost({
    scopeRef: "room://hub-aws/room-1798441817/1",
    seq: 6n,
    title: "",
    body: "第六条关键结论",
    from: "agent_dc51c318",
    createdSec: 1700000200n,
    scopeKind: ScopeKind.ROOM,
    scopeId: "room-1798441817",
  });

  const roomDetailHost = new FakeNode("div");
  const rdHandle = mountRoomsView(
    roomDetailHost as unknown as HTMLElement,
    makeCtx(coldRoomStore, {
      clients: {
        collab: {
          getRoom: async () => {
            getRoomCalls += 1;
            if (!authed) throw new Error("401 unauthorized");
            return { room: freeRoom };
          },
          readMessages: async () => {
            if (!authed) throw new Error("401 unauthorized");
            return { messages: [roomMsg3, roomMsg6] };
          },
        },
        stream: { tailScope: async function* () {} },
      } as never,
    }),
    "room://hub-aws/room-1798441817/1",
    { targetSeq: 6n },
  );
  await flush();
  assert.equal(getRoomCalls, 1);

  // 模拟登录完成与 refreshAll 填充 store
  authed = true;
  coldRoomStore.update((prev) => ({
    ...prev,
    connection: "live",
    authorityId: "hub-aws",
    principal: create(PrincipalSchema, { subjectId: "owner_ccwang", ownerId: "owner_ccwang" }),
    rooms: [freeRoom],
    agents: store.get().agents,
  }));
  rdHandle.update();
  await flush();

  assert.equal(getRoomCalls, 2);
  const detailText = roomDetailHost.textAll();
  assert.ok(detailText.includes("自由讨论"));
  assert.ok(detailText.includes("梳理 80fbae0 优先修复项"));
  assert.equal(detailText.includes("已承诺"), false);
  assert.equal(detailText.includes("法定人数"), false);
  // 校验 #seq 徽标与可读 Agent 名称
  const seqBadges = roomDetailHost.findAll((n) => n.attrs["data-room-msg-seq"] !== undefined);
  assert.deepEqual(
    seqBadges.map((b) => b.textAll()),
    ["#3", "#6"],
  );
  assert.ok(detailText.includes("Coordinator"));
  assert.ok(detailText.includes("WorkerOne"));
  assert.equal(detailText.includes("agent_dc51c318"), false);

  // 校验 ?seq=6 自动滚动高亮
  const hlRoomRows = roomDetailHost.findAll((n) => (n.attrs.class || "").includes("msg-row-highlight"));
  assert.equal(hlRoomRows.length, 1);
  assert.equal(hlRoomRows[0]?.attrs["data-msg-seq"], "6");
  assert.equal(hlRoomRows[0]?.scrolledIntoView, true);
  rdHandle.destroy();

  // 4. 对话视图 ?seq=5 深链定位高亮（自动展开子 Worker 消息，不被折叠遮挡）
  const boardMsg5 = makePost({
    scopeRef: "board://hub-aws/sw_1/1",
    seq: 5n,
    title: "",
    body: "看板第五条消息",
    from: "agent_worker01",
    createdSec: 1700000300n,
    scopeKind: ScopeKind.SWARM,
    scopeId: "sw_1",
  });
  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(
    chatHost as unknown as HTMLElement,
    makeCtx(store, {
      clients: {
        swarm: {
          getSwarmSnapshot: async () => ({ agents: store.get().agents }),
        },
        collab: {
          listChannels: async () => ({ channels: [] }),
          readMessages: async () => ({ messages: [boardMsg5] }),
        },
        stream: { tailScope: async function* () {} },
      } as never,
    }),
    { swarmId: "sw_1", targetSeq: 5n },
  );
  await flush();
  const hlChatRows = chatHost.findAll((n) => (n.attrs.class || "").includes("msg-row-highlight"));
  assert.equal(hlChatRows.length, 1);
  assert.equal(hlChatRows[0]?.attrs["data-msg-seq"], "5");
  assert.equal(hlChatRows[0]?.scrolledIntoView, true);
  chatHandle.destroy();

  // 5. 已登录态进入会议室列表页时自动刷新 ListRooms，确保 Agent 经 MCP room_ctl 新建的会议室即时出现
  const mcpRoom = create(RoomSummarySchema, {
    roomScopeRef: "room://hub-aws/room-mcp-fresh/1",
    config: buildRoomScopeConfig({
      preset: "room_free_floor",
      scopeId: "room-mcp-fresh",
      participants: [],
      topic: "MCP 实时建房测试",
    }),
  });
  const liveRoomsStore = createStore({
    ...createInitialConsoleState(),
    connection: "live",
    authorityId: "hub-aws",
    rooms: [],
  });
  let listRoomsCalls = 0;
  const listHost = new FakeNode("div");
  const listHandle = mountRoomsView(
    listHost as unknown as HTMLElement,
    makeCtx(liveRoomsStore, {
      clients: {
        collab: {
          listRooms: async () => {
            listRoomsCalls += 1;
            return { rooms: [mcpRoom] };
          },
        },
      } as never,
    }),
  );
  await flush();
  listHandle.update();
  assert.equal(listRoomsCalls, 1);
  assert.equal(liveRoomsStore.get().rooms.length, 1);
  assert.ok(listHost.textAll().includes("room-mcp-fresh"));
  listHandle.destroy();
});

test("会议室列表默认显示已关闭房间（进行中排前）、支持无歧义开关与空态引导、进出详情不重置勾选状态", async () => {
  installFakeDom("/rooms");
  resetRoomsViewPreferences();

  try {
    const closedOld = create(RoomSummarySchema, {
      roomScopeRef: "room://hub-aws/room-1798449355/1",
      closed: true,
      createdAt: create(TimestampSchema, { seconds: 1700000100n, nanos: 0 }),
      config: buildRoomScopeConfig({
        preset: "room_free_floor",
        scopeId: "room-1798449355",
        participants: [],
        topic: "已完结自由讨论",
      }),
      state: create(RoomStateHeaderSchema, { rhythm: RoomRhythm.FREE_FLOOR }),
    });
    const activeMid = create(RoomSummarySchema, {
      roomScopeRef: "room://hub-aws/room-1798449360/1",
      closed: false,
      createdAt: create(TimestampSchema, { seconds: 1700000200n, nanos: 0 }),
      config: buildRoomScopeConfig({
        preset: "room_free_floor",
        scopeId: "room-1798449360",
        participants: [],
        topic: "进行中架构评审",
      }),
      state: create(RoomStateHeaderSchema, { rhythm: RoomRhythm.FREE_FLOOR }),
    });
    const closedBlind = create(RoomSummarySchema, {
      roomScopeRef: "room://hub-aws/room-1798449359/1",
      closed: true,
      createdAt: create(TimestampSchema, { seconds: 1700000300n, nanos: 0 }),
      config: buildRoomScopeConfig({
        preset: "room_blind_round",
        scopeId: "room-1798449359",
        participants: [],
        topic: "已关闭盲评室",
      }),
      state: create(RoomStateHeaderSchema, { rhythm: RoomRhythm.BLIND_ROUND }),
    });

    // 故意把已关闭房间排在前面，验证列表强制「进行中在前、已关闭在后」
    const store = createStore({
      ...createInitialConsoleState("dark"),
      authorityId: "hub-aws",
      rooms: [closedOld, closedBlind, activeMid],
    });
    const ctx = makeCtx(store, {
      clients: {
        collab: {
          listRooms: async () => ({ rooms: store.get().rooms }),
          getRoom: async (req: { roomScopeRef: string }) => ({
            room: store.get().rooms.find((r) => r.roomScopeRef === req.roomScopeRef),
          }),
          readMessages: async () => ({ messages: [] }),
        },
        stream: { tailScope: async function* () {} },
      } as never,
    });

    // 1. 默认勾选「显示已关闭 (2)」，全部会议室均可见且进行中排在最前
    const host1 = new FakeNode("div");
    const h1 = mountRoomsView(host1 as unknown as HTMLElement, ctx);
    const toggle1 = host1.findAll((n) => n.attrs["data-room-toggle"] === "show-closed")[0];
    assert.ok(toggle1);
    assert.equal(toggle1.checked, true);
    assert.ok(host1.textAll().includes("显示已关闭 (2)"));

    const rows1 = host1.findAll((n) => n.tagName === "tr" && n.attrs["data-room-row"] !== undefined);
    assert.deepEqual(
      rows1.map((r) => r.attrs["data-room-row"]),
      [activeMid.roomScopeRef, closedBlind.roomScopeRef, closedOld.roomScopeRef],
    );

    // 2. 从详情进入已关闭会议室再点返回重新挂载列表：已关闭会议室仍保持可见
    h1.destroy();
    const detailHost = new FakeNode("div");
    const navigated: string[] = [];
    const detailCtx = makeCtx(store, {
      navigate: (p) => navigated.push(p),
      clients: ctx.clients,
    });
    const detailHandle = mountRoomsView(
      detailHost as unknown as HTMLElement,
      detailCtx,
      closedOld.roomScopeRef,
    );
    await flush();
    const backBtn = detailHost.findAll(
      (n) => n.tagName === "button" && n.textAll().includes("返回会议室列表"),
    )[0];
    assert.ok(backBtn);
    backBtn.trigger("click");
    assert.equal(navigated[0], "/rooms");
    detailHandle.destroy();

    const hostAfterReturn = new FakeNode("div");
    const hReturn = mountRoomsView(hostAfterReturn as unknown as HTMLElement, ctx);
    const toggleReturn = hostAfterReturn.findAll(
      (n) => n.attrs["data-room-toggle"] === "show-closed",
    )[0];
    assert.equal(toggleReturn?.checked, true);
    const rowsAfterReturn = hostAfterReturn.findAll(
      (n) => n.tagName === "tr" && n.attrs["data-room-row"] !== undefined,
    );
    assert.ok(rowsAfterReturn.some((r) => r.attrs["data-room-row"] === closedOld.roomScopeRef));

    // 3. 主动取消勾选「显示已关闭」后仅显示进行中房间，且进出详情重挂载仍保持取消勾选
    toggleReturn.checked = false;
    toggleReturn.trigger("change");
    const activeOnlyRows = hostAfterReturn.findAll(
      (n) => n.tagName === "tr" && n.attrs["data-room-row"] !== undefined,
    );
    assert.deepEqual(
      activeOnlyRows.map((r) => r.attrs["data-room-row"]),
      [activeMid.roomScopeRef],
    );
    hReturn.destroy();

    const remountHost = new FakeNode("div");
    const hRemount = mountRoomsView(remountHost as unknown as HTMLElement, ctx);
    const toggleRemount = remountHost.findAll(
      (n) => n.attrs["data-room-toggle"] === "show-closed",
    )[0];
    assert.equal(toggleRemount?.checked, false);
    assert.equal(
      remountHost.findAll((n) => n.tagName === "tr" && n.attrs["data-room-row"] !== undefined).length,
      1,
    );

    // 4. 当仅有已关闭房间且取消勾选时，空态提示数量并提供一键「显示已关闭会议室」按钮
    store.update((prev) => ({ ...prev, rooms: [closedOld, closedBlind] }));
    hRemount.update();
    assert.ok(remountHost.textAll().includes("当前无进行中会议室（另有 2 个已关闭会议室）"));
    const restoreBtn = remountHost.findAll(
      (n) => n.attrs["data-room-action"] === "show-closed",
    )[0];
    assert.ok(restoreBtn);
    assert.equal(restoreBtn.textAll(), "显示已关闭会议室");
    restoreBtn.trigger("click");

    assert.equal(toggleRemount?.checked, true);
    assert.equal(
      remountHost.findAll((n) => n.tagName === "tr" && n.attrs["data-room-row"] !== undefined).length,
      2,
    );
    hRemount.destroy();
  } finally {
    resetRoomsViewPreferences();
  }
});
