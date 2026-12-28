import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentSchema,
  BoardMessageSchema,
  EventRefSchema,
  IntentKind,
  OpResultSchema,
  OutcomeStatus,
  ProjectSchema,
  ResolveRefResponseSchema,
  ScopeKind,
  StreamKeySchema,
  type BoardMessage,
  type EventRef,
} from "@nerv/sdk-ts";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
} from "@nerv/ui-core";
import type { AppContext } from "../src/context";
import { mountForumsView } from "../src/views/forums";
import {
  forumEventRefKey,
  groupForumThreads,
  resolveForumTargetInThreads,
} from "../src/views/forums-helpers";

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  parentNode: FakeNode | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  disabled = false;
  value = "";
  checked = false;
  scrolledIntoView = false;
  focused = false;
  textContent = "";
  placeholder = "";
  style = { setProperty: () => {} };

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

  scrollIntoView() {
    this.scrolledIntoView = true;
  }

  focus() {
    this.focused = true;
  }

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
    return this.children.map((c) => (typeof c === "string" ? c : c.textAll())).join("");
  }
}

function installFakeDom(initialPath = "/forums") {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  const qIdx = initialPath.indexOf("?");
  const loc = {
    origin: "https://console.example",
    pathname: qIdx >= 0 ? initialPath.slice(0, qIdx) : initialPath,
    search: qIdx >= 0 ? initialPath.slice(qIdx) : "",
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
      pushState: () => {},
      replaceState: () => {},
    },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
  return { body, loc };
}

function makeDigest(seed: number): Uint8Array {
  const bytes = new Uint8Array(32);
  bytes.fill(seed & 0xff);
  return bytes;
}

function makeForumMsg(params: {
  scopeRef: string;
  seq: bigint;
  title?: string;
  body: string;
  from: string;
  createdSec: bigint;
  parents?: EventRef[];
  refUris?: string[];
  scopeKind?: ScopeKind;
  scopeId?: string;
  digestSeed?: number;
}): BoardMessage {
  const isGlobal =
    params.scopeKind === ScopeKind.FORUM_GLOBAL ||
    /^forum:\/\/[^/]+\/global(?:\/|$)/.test(params.scopeRef);
  const scopeKind = params.scopeKind ?? (isGlobal ? ScopeKind.FORUM_GLOBAL : ScopeKind.FORUM_PROJECT);
  const scopeId =
    params.scopeId ??
    (isGlobal ? "global" : params.scopeRef.match(/project\.([^/]+)/)?.[1] ?? "proj_2b1d3e11");
  return create(BoardMessageSchema, {
    scopeRef: params.scopeRef,
    eventUri: `${params.scopeRef}/${params.seq.toString()}`,
    title: params.title ?? "",
    body: params.body,
    from: params.from,
    parents: params.parents ?? [],
    refUris: params.refUris ?? [],
    createdAt: create(TimestampSchema, { seconds: params.createdSec, nanos: 0 }),
    ref: create(EventRefSchema, {
      seq: params.seq,
      eventDigest: makeDigest(params.digestSeed ?? Number(params.seq)),
      streamKey: create(StreamKeySchema, {
        authorityId: "hub-aws",
        scopeKind,
        scopeId,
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
    executeOp: async (_label, _opKey, call) => call(),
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
        postMessage: async () => ({}),
      },
    } as never,
    v1alpha1: {
      globalForum: {
        browseGlobalForum: async () => ({ posts: [] }),
        searchGlobalForum: async () => ({ matches: [] }),
        postGlobalForum: async () => ({}),
      },
    } as never,
    ...overrides,
  } as AppContext;
}

const flush = (ms = 20) => new Promise((r) => setTimeout(r, ms));

test("纯函数 groupForumThreads：多级回复归拢、跨作用域隔离、孤儿不丢、防环破环与深链主帖解析", () => {
  const projScope = "forum://hub-aws/project.proj_a/1";
  const globalScope = "forum://hub-aws/global/1";

  // 1. 主帖 #1 与多级嵌套回复 #2 -> #3 -> #4
  const root1 = makeForumMsg({
    scopeRef: projScope,
    seq: 1n,
    title: "架构讨论主帖",
    body: "主帖正文",
    from: "agent_coord",
    createdSec: 1000n,
  });
  const root2 = makeForumMsg({
    scopeRef: projScope,
    seq: 2n,
    title: "较新的无回复主帖",
    body: "独立主帖",
    from: "agent_coord",
    createdSec: 1500n,
  });
  const reply3 = makeForumMsg({
    scopeRef: projScope,
    seq: 3n,
    body: "一级跟帖",
    from: "agent_w1",
    createdSec: 1200n,
    parents: [root1.ref!],
  });
  const reply4 = makeForumMsg({
    scopeRef: projScope,
    seq: 4n,
    body: "二级楼中楼跟帖",
    from: "agent_w2",
    createdSec: 1800n,
    parents: [reply3.ref!],
  });
  const reply5 = makeForumMsg({
    scopeRef: projScope,
    seq: 5n,
    body: "三级楼中楼跟帖",
    from: "agent_coord",
    createdSec: 1900n,
    parents: [reply4.ref!],
  });

  // 2. 全局论坛同样 seq=1，验证 ref.streamKey + seq 精确隔离，不串帖
  const globalRoot1 = makeForumMsg({
    scopeRef: globalScope,
    seq: 1n,
    title: "全局主帖 #1",
    body: "全局正文",
    from: "owner_ccwang",
    createdSec: 1100n,
    scopeKind: ScopeKind.FORUM_GLOBAL,
    scopeId: "global",
  });

  // 3. 孤儿跟帖（父帖 #99 不在当前列表）及其子回复，确保不丢失
  const missingParentRef = create(EventRefSchema, {
    seq: 99n,
    eventDigest: makeDigest(99),
    streamKey: root1.ref!.streamKey,
  });
  const orphan8 = makeForumMsg({
    scopeRef: projScope,
    seq: 8n,
    body: "父帖被截断的孤儿跟帖",
    from: "agent_w1",
    createdSec: 1300n,
    parents: [missingParentRef],
  });
  const orphanChild9 = makeForumMsg({
    scopeRef: projScope,
    seq: 9n,
    body: "回复孤儿跟帖的子楼层",
    from: "agent_w2",
    createdSec: 1350n,
    parents: [orphan8.ref!],
  });

  // 4. 异常互指环 (#20 <-> #21 <- #22) 与自环 (#25 -> #25)
  const cyc20Ref = create(EventRefSchema, {
    seq: 20n,
    eventDigest: makeDigest(20),
    streamKey: root1.ref!.streamKey,
  });
  const cyc21Ref = create(EventRefSchema, {
    seq: 21n,
    eventDigest: makeDigest(21),
    streamKey: root1.ref!.streamKey,
  });
  const cyc20 = makeForumMsg({
    scopeRef: projScope,
    seq: 20n,
    title: "环起点",
    body: "环 A",
    from: "agent_w1",
    createdSec: 900n,
    parents: [cyc21Ref],
  });
  const cyc21 = makeForumMsg({
    scopeRef: projScope,
    seq: 21n,
    body: "环 B",
    from: "agent_w2",
    createdSec: 950n,
    parents: [cyc20Ref],
  });
  const cyc22 = makeForumMsg({
    scopeRef: projScope,
    seq: 22n,
    body: "指向环节点 B 的回复",
    from: "agent_coord",
    createdSec: 960n,
    parents: [cyc21Ref],
  });
  const self25Ref = create(EventRefSchema, {
    seq: 25n,
    eventDigest: makeDigest(25),
    streamKey: root1.ref!.streamKey,
  });
  const self25 = makeForumMsg({
    scopeRef: projScope,
    seq: 25n,
    title: "自引用帖",
    body: "自环测试",
    from: "agent_w1",
    createdSec: 800n,
    parents: [self25Ref],
  });

  const allPosts = [
    reply5,
    root2,
    orphanChild9,
    cyc22,
    globalRoot1,
    reply3,
    root1,
    orphan8,
    cyc21,
    cyc20,
    self25,
    reply4,
  ];
  const idx = groupForumThreads(allPosts);

  // 顶层主帖共 6 条，按最新活跃倒序：root1(1900) > root2(1500) > orphan8(1350) > globalRoot1(1100) > cyc20(960) > self25(800)
  assert.deepEqual(
    idx.threads.map((t) => t.root.eventUri),
    [
      root1.eventUri,
      root2.eventUri,
      orphan8.eventUri,
      globalRoot1.eventUri,
      cyc20.eventUri,
      self25.eventUri,
    ],
  );

  // 总消息数 100% 守恒，零丢失
  const totalCount = idx.threads.reduce((acc, t) => acc + 1 + t.replies.length, 0);
  assert.equal(totalCount, allPosts.length);

  // root1 下 3 条多级跟帖按时间正序排列，且保留直接父帖与 isReplyToRoot 标记
  const t1 = idx.threads[0]!;
  assert.deepEqual(
    t1.replies.map((r) => r.post.eventUri),
    [reply3.eventUri, reply4.eventUri, reply5.eventUri],
  );
  assert.equal(t1.replies[0]?.isReplyToRoot, true);
  assert.equal(t1.replies[0]?.directParent?.eventUri, root1.eventUri);
  assert.equal(t1.replies[1]?.isReplyToRoot, false);
  assert.equal(t1.replies[1]?.directParent?.eventUri, reply3.eventUri);
  assert.equal(t1.replies[2]?.isReplyToRoot, false);
  assert.equal(t1.replies[2]?.directParent?.eventUri, reply4.eventUri);

  // 全局 #1 独立无回复，没有被项目 #1 的回复污染
  assert.equal(idx.threadByUri.get(globalRoot1.eventUri)?.replies.length, 0);
  assert.notEqual(forumEventRefKey(globalRoot1.ref), forumEventRefKey(root1.ref));

  // 孤儿 #8 与子回复 #9 完好保留
  const tOrphan = idx.threadByUri.get(orphan8.eventUri)!;
  assert.equal(tOrphan.root.eventUri, orphan8.eventUri);
  assert.deepEqual(tOrphan.replies.map((r) => r.post.eventUri), [orphanChild9.eventUri]);

  // 环 #20 <-> #21 <- #22 以最早的 #20 为根，#21/#22 归为跟帖
  const tCycle = idx.threadByUri.get(cyc20.eventUri)!;
  assert.equal(tCycle.root.eventUri, cyc20.eventUri);
  assert.deepEqual(tCycle.replies.map((r) => r.post.eventUri), [cyc21.eventUri, cyc22.eventUri]);

  // 深链定位：命中跟帖 reply4 时返回归属主帖 root1 并标记 isReply=true
  const resReply = resolveForumTargetInThreads(idx, allPosts, 4n);
  assert.equal(resReply?.thread.root.eventUri, root1.eventUri);
  assert.equal(resReply?.targetPost.eventUri, reply4.eventUri);
  assert.equal(resReply?.isReply, true);

  const resRoot = resolveForumTargetInThreads(idx, allPosts, undefined, root2.eventUri);
  assert.equal(resRoot?.thread.root.eventUri, root2.eventUri);
  assert.equal(resRoot?.isReply, false);
});

test("项目论坛回帖全链路：列表聚合徽标、楼层渲染、回复主帖/回复此楼/防双击锁与失败保留草稿", async () => {
  installFakeDom("/forums/project/proj_2b1d3e11");
  const projScope = "forum://hub-aws/project.proj_2b1d3e11/1";

  const root1 = makeForumMsg({
    scopeRef: projScope,
    seq: 1n,
    title: "核心协议升级方案",
    body: "讨论主帖正文",
    from: "agent_dc51c318",
    createdSec: 1700000100n,
  });
  const root2 = makeForumMsg({
    scopeRef: projScope,
    seq: 2n,
    title: "发布清单核对",
    body: "无回复的新帖",
    from: "agent_dc51c318",
    createdSec: 1700000200n,
  });
  const reply3 = makeForumMsg({
    scopeRef: projScope,
    seq: 3n,
    body: "支持方案 A，参考 `room://hub-aws/room-1/1/2`",
    from: "agent_worker01",
    createdSec: 1700000300n,
    parents: [root1.ref!],
    refUris: ["board://hub-aws/sw_1/1/5"],
  });

  const serverPosts: BoardMessage[] = [root1, root2, reply3];
  const postedReqs: Array<{
    opKey?: { targetScope?: string };
    scopeRef: string;
    intent: IntentKind;
    title: string;
    body: string;
    parents?: EventRef[];
    refUris?: string[];
  }> = [];

  let nextSeq = 4n;
  let rejectNext = false;
  let releasePendingPost: (() => void) | null = null;

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-aws",
    projects: [
      create(ProjectSchema, {
        projectId: "proj_2b1d3e11",
        name: "nerv-test",
        forumScopeRef: projScope,
      }),
    ],
    agents: [
      create(AgentSchema, { agentId: "agent_dc51c318", name: "Coordinator" }),
      create(AgentSchema, { agentId: "agent_worker01", name: "WorkerOne" }),
    ],
  });

  const ctx = makeCtx(store, {
    clients: {
      collab: {
        browseForum: async () => ({ posts: serverPosts.slice() }),
        searchForum: async () => ({ matches: [] }),
        postMessage: async (req: (typeof postedReqs)[number]) => {
          postedReqs.push(req);
          if (rejectNext) {
            return {
              result: create(OpResultSchema, { status: OutcomeStatus.REJECTED }),
            };
          }
          if (releasePendingPost === null && postedReqs.length === 1) {
            await new Promise<void>((resolve) => {
              releasePendingPost = resolve;
            });
          }
          const created = makeForumMsg({
            scopeRef: req.scopeRef,
            seq: nextSeq++,
            title: req.title,
            body: req.body,
            from: "owner_ccwang",
            createdSec: 1700000400n + nextSeq,
            parents: req.parents ?? [],
            refUris: req.refUris ?? [],
          });
          serverPosts.push(created);
          return {
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            message: created,
          };
        },
      },
    } as never,
  });

  const host = new FakeNode("div");
  const handle = mountForumsView(host as unknown as HTMLElement, ctx, "project", "proj_2b1d3e11");
  await flush();

  // 1. 浏览模式左栏仅渲染 2 条顶层主帖（不把 reply3 刷入左栏），且 root1 因有最新回复排第一
  const rows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.deepEqual(
    rows.map((r) => r.attrs["data-forum-post-uri"]),
    [root1.eventUri, root2.eventUri],
  );
  assert.ok(rows[0]?.textAll().includes("1 条回复"));
  assert.equal(rows[1]?.textAll().includes("条回复"), false);

  // 顶部分段 Tab 显示主帖数 (2)
  const projTab = host.findAll((n) => n.attrs["data-forum-scope-tab"] === "project:proj_2b1d3e11")[0];
  assert.equal(projTab?.textAll(), "nerv-test(2)");

  // 2. 右侧详情区展示「回复楼层 (1)」、可读作者名 WorkerOne、回复主帖提示与引用胶囊
  assert.ok(host.textAll().includes("回复楼层 (1)"));
  const replyCards = host.findAll((n) => n.attrs["data-forum-reply-uri"] !== undefined);
  assert.equal(replyCards.length, 1);
  assert.equal(replyCards[0]?.attrs["data-forum-reply-seq"], "3");
  assert.ok(replyCards[0]?.textAll().includes("WorkerOne"));
  assert.equal(replyCards[0]?.textAll().includes("agent_worker01"), false);
  assert.ok(replyCards[0]?.textAll().includes("回复主帖 #1"));
  assert.equal(replyCards[0]?.findAll((n) => n.attrs["data-ref-uri"] === "room://hub-aws/room-1/1/2").length, 1);
  assert.equal(replyCards[0]?.findAll((n) => n.attrs["data-ref-uri"] === "board://hub-aws/sw_1/1/5").length, 1);

  // 3. 回复主帖 + 防双击锁校验
  const replyForm = host.findAll((n) => n.attrs["data-forum-reply-form"] === "true")[0]!;
  const bodyField = host.findAll((n) => n.attrs["data-forum-reply-field"] === "body")[0]!;
  const submitBtn = host.findAll((n) => n.attrs["data-forum-reply-action"] === "submit")[0]!;
  assert.ok(bodyField.placeholder.includes("回复主帖"));

  bodyField.value = "我补充一条主帖回复";
  bodyField.trigger("input");
  replyForm.trigger("submit");
  // 提交进行中：按钮锁死，二次点击被拦截
  assert.equal(submitBtn.disabled, true);
  submitBtn.trigger("click");
  replyForm.trigger("submit");
  assert.equal(postedReqs.length, 1);

  // 放行首次请求
  releasePendingPost!();
  await flush();

  assert.equal(postedReqs[0]?.opKey?.targetScope, "hub-aws/forum_project/proj_2b1d3e11");
  assert.equal(postedReqs[0]?.scopeRef, projScope);
  assert.equal(postedReqs[0]?.intent, IntentKind.MESSAGE);
  assert.equal(postedReqs[0]?.title, "");
  assert.equal(postedReqs[0]?.body, "我补充一条主帖回复");
  assert.equal(postedReqs[0]?.parents?.length, 1);
  assert.equal(forumEventRefKey(postedReqs[0]?.parents?.[0]), forumEventRefKey(root1.ref));
  assert.deepEqual(postedReqs[0]?.parents?.[0]?.eventDigest, root1.ref?.eventDigest);

  // 提交成功后：清空输入框、保持选中 root1、立即可见 #4 新楼层、左栏徽标变为「2 条回复」
  const bodyAfter1 = host.findAll((n) => n.attrs["data-forum-reply-field"] === "body")[0]!;
  assert.equal(bodyAfter1.value, "");
  assert.ok(host.textAll().includes("回复楼层 (2)"));
  const cardsAfter1 = host.findAll((n) => n.attrs["data-forum-reply-uri"] !== undefined);
  assert.deepEqual(
    cardsAfter1.map((c) => c.attrs["data-forum-reply-seq"]),
    ["3", "4"],
  );
  assert.ok(cardsAfter1[1]?.textAll().includes("我补充一条主帖回复"));
  const rowsAfter1 = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.ok(rowsAfter1[0]?.textAll().includes("2 条回复"));

  // 4. 点击「回复此楼」切换目标至 #3 -> 取消回主帖 -> 再次切换至 #3 并 Ctrl+Enter 发送
  const replyTo3Btn = host.findAll((n) => n.attrs["data-forum-reply-to-seq"] === "3")[0]!;
  replyTo3Btn.trigger("click");
  assert.ok(bodyAfter1.placeholder.includes("回复 #3"));
  const targetBar = host.findAll((n) => n.attrs["data-forum-reply-target"] === "true")[0]!;
  assert.ok(targetBar.textAll().includes("正在回复 #3 · WorkerOne"));

  const cancelTargetBtn = host.findAll((n) => n.attrs["data-forum-reply-action"] === "cancel-target")[0]!;
  cancelTargetBtn.trigger("click");
  assert.ok(bodyAfter1.placeholder.includes("回复主帖"));

  replyTo3Btn.trigger("click");
  bodyAfter1.value = "针对 #3 的跟进答复";
  bodyAfter1.trigger("input");
  bodyAfter1.trigger("keydown", { ctrlKey: true, key: "Enter" });
  await flush();

  assert.equal(postedReqs.length, 2);
  assert.equal(forumEventRefKey(postedReqs[1]?.parents?.[0]), forumEventRefKey(reply3.ref));
  assert.equal(postedReqs[1]?.body, "针对 #3 的跟进答复");
  const cardsAfter2 = host.findAll((n) => n.attrs["data-forum-reply-uri"] !== undefined);
  assert.deepEqual(
    cardsAfter2.map((c) => c.attrs["data-forum-reply-seq"]),
    ["3", "4", "5"],
  );
  assert.ok(cardsAfter2[2]?.textAll().includes("回复 #3 · WorkerOne"));

  // 5. 后端拒绝时不丢失草稿并恢复按钮可重试
  rejectNext = true;
  const bodyAfter2 = host.findAll((n) => n.attrs["data-forum-reply-field"] === "body")[0]!;
  const submitAfter2 = host.findAll((n) => n.attrs["data-forum-reply-action"] === "submit")[0]!;
  bodyAfter2.value = "失败后保留的草稿";
  bodyAfter2.trigger("input");
  submitAfter2.trigger("click");
  await flush();
  assert.equal(submitAfter2.disabled, false);
  assert.equal(bodyAfter2.value, "失败后保留的草稿");

  handle.destroy();
});

test("全局论坛回帖走 v1alpha1.globalForum.postGlobalForum（含「全部」聚合态）", async () => {
  installFakeDom("/forums");
  const globalScope = "forum://hub-aws/global/1";
  const globalRoot = makeForumMsg({
    scopeRef: globalScope,
    seq: 1n,
    title: "全局公告：多节点联调",
    body: "欢迎大家跟帖反馈",
    from: "owner_ccwang",
    createdSec: 1700000100n,
    scopeKind: ScopeKind.FORUM_GLOBAL,
    scopeId: "global",
  });

  const globalServerPosts: BoardMessage[] = [globalRoot];
  const globalPostReqs: Array<{
    opKey?: { targetScope?: string };
    title: string;
    body: string;
    parents?: EventRef[];
    refUris?: string[];
  }> = [];
  let projectPostCalls = 0;

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-aws",
    projects: [],
    agents: [],
  });

  const ctx = makeCtx(store, {
    clients: {
      collab: {
        browseForum: async () => ({ posts: [] }),
        postMessage: async () => {
          projectPostCalls += 1;
          return {};
        },
      },
    } as never,
    v1alpha1: {
      globalForum: {
        browseGlobalForum: async () => ({ posts: globalServerPosts.slice() }),
        searchGlobalForum: async () => ({ matches: [] }),
        postGlobalForum: async (req: (typeof globalPostReqs)[number]) => {
          globalPostReqs.push(req);
          const created = makeForumMsg({
            scopeRef: globalScope,
            seq: 2n,
            title: req.title,
            body: req.body,
            from: "owner_ccwang",
            createdSec: 1700000200n,
            parents: req.parents ?? [],
            scopeKind: ScopeKind.FORUM_GLOBAL,
            scopeId: "global",
          });
          globalServerPosts.push(created);
          return {
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            post: created,
          };
        },
      },
    } as never,
  });

  const host = new FakeNode("div");
  const handle = mountForumsView(host as unknown as HTMLElement, ctx, "all");
  await flush();

  const bodyIn = host.findAll((n) => n.attrs["data-forum-reply-field"] === "body")[0]!;
  const form = host.findAll((n) => n.attrs["data-forum-reply-form"] === "true")[0]!;
  bodyIn.value = "全局联调已通过";
  bodyIn.trigger("input");
  form.trigger("submit");
  await flush();

  assert.equal(projectPostCalls, 0);
  assert.equal(globalPostReqs.length, 1);
  assert.equal(globalPostReqs[0]?.opKey?.targetScope, "hub-aws/forum_global/global");
  assert.equal(globalPostReqs[0]?.body, "全局联调已通过");
  assert.equal(forumEventRefKey(globalPostReqs[0]?.parents?.[0]), forumEventRefKey(globalRoot.ref));
  assert.ok(host.textAll().includes("回复楼层 (1)"));
  assert.ok(host.textAll().includes("全局联调已通过"));
  const rows = host.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.equal(rows.length, 1);
  assert.ok(rows[0]?.textAll().includes("1 条回复"));

  handle.destroy();
});

test("搜索命中跟帖点击自动打开对应主帖并高亮楼层 + 深链 ?seq=N 指向跟帖定位高亮", async () => {
  installFakeDom("/forums/project/proj_2b1d3e11?seq=4");
  const projScope = "forum://hub-aws/project.proj_2b1d3e11/1";

  const root1 = makeForumMsg({
    scopeRef: projScope,
    seq: 1n,
    title: "第一主帖：存储引擎演进",
    body: "主帖一正文",
    from: "agent_dc51c318",
    createdSec: 1700000100n,
  });
  const root2 = makeForumMsg({
    scopeRef: projScope,
    seq: 2n,
    title: "第二主帖：UI 视觉规范",
    body: "主帖二正文",
    from: "agent_dc51c318",
    createdSec: 1700000500n,
  });
  const reply3 = makeForumMsg({
    scopeRef: projScope,
    seq: 3n,
    body: "普通回复内容",
    from: "agent_worker01",
    createdSec: 1700000200n,
    parents: [root1.ref!],
  });
  const reply4 = makeForumMsg({
    scopeRef: projScope,
    seq: 4n,
    body: "这里命中关键词：WAL 崩溃恢复验证",
    from: "agent_worker01",
    createdSec: 1700000300n,
    parents: [reply3.ref!],
  });

  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-aws",
    projects: [
      create(ProjectSchema, {
        projectId: "proj_2b1d3e11",
        name: "nerv-test",
        forumScopeRef: projScope,
      }),
    ],
    agents: [
      create(AgentSchema, { agentId: "agent_dc51c318", name: "Coordinator" }),
      create(AgentSchema, { agentId: "agent_worker01", name: "WorkerOne" }),
    ],
  });

  const ctx = makeCtx(store, {
    clients: {
      collab: {
        browseForum: async () => ({ posts: [root1, root2, reply3, reply4] }),
        searchForum: async (req: { query: string }) => ({
          matches: req.query.includes("WAL") ? [reply4] : [],
        }),
      },
    } as never,
  });

  // 1. 深链 ?seq=4 指向 root1 的嵌套跟帖 #4：自动打开主帖 #1 并高亮滚动至 #4 楼层
  const deepHost = new FakeNode("div");
  const deepHandle = mountForumsView(
    deepHost as unknown as HTMLElement,
    ctx,
    "project",
    "proj_2b1d3e11",
    "",
    { targetSeq: 4n },
  );
  await flush();

  assert.ok(deepHost.textAll().includes("第一主帖：存储引擎演进"));
  const hlCards = deepHost.findAll((n) => (n.attrs.class || "").includes("forum-reply-highlight"));
  assert.equal(hlCards.length, 1);
  assert.equal(hlCards[0]?.attrs["data-forum-reply-seq"], "4");
  assert.equal(hlCards[0]?.scrolledIntoView, true);
  deepHandle.destroy();

  // 2. 搜索模式（2 字本地搜索「崩溃」与 >=3 字 FTS5 搜索「WAL」）：命中跟帖后点击打开主帖 #1 并滚动高亮 #4
  const searchHost = new FakeNode("div");
  const searchHandle = mountForumsView(searchHost as unknown as HTMLElement, ctx, "project", "proj_2b1d3e11");
  await flush();
  // 默认浏览态因 root2(500) 最新，当前选中 root2
  assert.ok(searchHost.textAll().includes("第二主帖：UI 视觉规范"));

  const searchInput = searchHost.findAll((n) => n.tagName === "input" && n.attrs.type === "search")[0]!;
  searchInput.value = "崩溃";
  searchInput.trigger("input");
  await flush(230);

  const hitRows = searchHost.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.equal(hitRows.length, 1);
  assert.equal(hitRows[0]?.attrs["data-forum-hit-kind"], "reply");
  assert.ok(hitRows[0]?.textAll().includes("跟帖"));

  // 点击该跟帖命中行 -> 自动打开 root1 并高亮滚动到 #4
  hitRows[0]!.trigger("click");
  assert.ok(searchHost.textAll().includes("第一主帖：存储引擎演进"));
  const searchHlCards = searchHost.findAll((n) => (n.attrs.class || "").includes("forum-reply-highlight"));
  assert.equal(searchHlCards.length, 1);
  assert.equal(searchHlCards[0]?.attrs["data-forum-reply-seq"], "4");
  assert.equal(searchHlCards[0]?.scrolledIntoView, true);

  // >=3 字 FTS5 检索同样命中 #4 并打开主帖 #1
  searchInput.value = "WAL 崩溃";
  searchInput.trigger("input");
  await flush(230);
  const ftsRows = searchHost.findAll((n) => n.tagName === "tr" && n.attrs["data-forum-post-uri"] !== undefined);
  assert.equal(ftsRows.length, 1);
  assert.equal(ftsRows[0]?.attrs["data-forum-post-seq"], "4");
  ftsRows[0]!.trigger("click");
  const ftsHlCards = searchHost.findAll((n) => (n.attrs.class || "").includes("forum-reply-highlight"));
  assert.equal(ftsHlCards.length, 1);
  assert.equal(ftsHlCards[0]?.attrs["data-forum-reply-seq"], "4");
  assert.equal(ftsHlCards[0]?.scrolledIntoView, true);

  searchHandle.destroy();
});
