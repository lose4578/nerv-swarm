import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import {
  AgentSchema,
  BoardMessageSchema,
  GetCapabilitiesResponseSchema,
  GetMeshOverviewResponseSchema,
  IntentKind,
  ListInboxResponseSchema,
  NodeBeaconSchema,
  NodeLifecycleState,
  NodeSchema,
  NodeTrack,
  OpResultSchema,
  OutcomeStatus,
  PrincipalSchema,
  ProjectSchema,
  RuntimeState,
  SwarmSchema,
} from "@nerv/sdk-ts";
import {
  BrowseNodeDirectoriesResponseSchema,
  CreateNodeDirectoryResponseSchema,
  DirectoryEntrySchema,
  HarnessModelCatalogSchema,
  ListNodeHarnessModelsResponseSchema,
  ModelOptionSchema,
  PermissionMode,
  StartAgentResponseSchema,
} from "@nerv/sdk-ts/v1alpha1";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
  TCB_FORBIDDEN_SYMBOLS,
} from "@nerv/ui-core";
import {
  buildFallbackCatalogsFromNode,
  createAgentLaunchFields,
  CUSTOM_MODEL_VALUE,
  resolveEffortSelection,
  resolveModelSelection,
  selectEligibleNodes,
  sortAndPickDefaultHarness,
} from "../src/components/agent-launch-fields";
import {
  openDirBrowserModal,
  splitPathBreadcrumbs,
  validateNewFolderName,
} from "../src/components/dir-browser";
import { hasOpenModal } from "../src/components/modal";
import { mountConsoleApp, NAV_GROUPS } from "../src/console-app";
import type { AppContext } from "../src/context";
import { openSpawnAgentDrawer } from "../src/views/agents";
import { mountChatView, resolveDefaultTargetAgent } from "../src/views/chat";
import { renderOverviewView } from "../src/views/overview";
import { deriveProjectNameFromWorkDir, openQuickStartDrawer } from "../src/views/quick-start";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

// 轻量级 Node DOM 桩，完整支持模态框、级联下拉、单选卡片、表单提交与焦点回退验证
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
  focused = false;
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

function installFakeEnv(initialPath = "/overview"): {
  body: FakeNode;
  dispatchWindowKeydown: (ev: { key: string; isComposing?: boolean }) => void;
} {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  htmlRoot.appendChild(body);
  const winListeners = new Map<string, Set<(ev: unknown) => void>>();
  const loc = { origin: "https://console.example", pathname: initialPath, search: "" };

  (globalThis as unknown as { document: unknown }).document = {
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
    addEventListener: (type: string, fn: (ev: unknown) => void) => {
      if (!winListeners.has(type)) winListeners.set(type, new Set());
      winListeners.get(type)!.add(fn);
    },
    removeEventListener: (type: string, fn: (ev: unknown) => void) => {
      winListeners.get(type)?.delete(fn);
    },
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };

  return {
    body,
    dispatchWindowKeydown: (ev) => {
      const fullEv = {
        key: ev.key,
        isComposing: Boolean(ev.isComposing),
        preventDefault() {},
        stopPropagation() {},
      };
      for (const fn of Array.from(winListeners.get("keydown") ?? [])) {
        fn(fullEv);
      }
    },
  };
}

function makeStubCtx(overrides: {
  statePatch?: Partial<ReturnType<typeof createInitialConsoleState>>;
  clients?: Record<string, unknown>;
  v1alpha1?: Record<string, unknown>;
}): {
  ctx: AppContext;
  drawerBody: FakeNode;
  navigatedPaths: string[];
  drawerClosedCount: () => number;
  cleanupDrawer: () => void;
} {
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, { ownerId: "owner-alice", subjectId: "human:alice" }),
    tcbOrigin: "https://tcb.example",
    ...(overrides.statePatch ?? {}),
  });
  const drawerBody = new FakeNode("div");
  const navigatedPaths: string[] = [];
  let closedCount = 0;
  let cleanup: (() => void) | undefined;

  const ctx = {
    origin: "https://console.example",
    clientId: "test-qs",
    clients: (overrides.clients ?? {}) as unknown as AppContext["clients"],
    v1alpha1: (overrides.v1alpha1 ?? {}) as unknown as AppContext["v1alpha1"],
    store,
    ledger: new OpLedger(50),
    navigate: (p: string) => {
      navigatedPaths.push(p);
    },
    openDrawer: (req: { render: (b: HTMLElement) => void | (() => void) }) => {
      cleanup?.();
      drawerBody.children = [];
      const ret = req.render(drawerBody as unknown as HTMLElement);
      cleanup = typeof ret === "function" ? ret : undefined;
    },
    closeDrawer: () => {
      closedCount += 1;
      cleanup?.();
      cleanup = undefined;
    },
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (scope: string, opId?: string) =>
      createOpKey({ issuer: "hub-alpha", subjectId: "human:alice", targetScope: scope, opId }),
    executeOp: async <T,>(_label: string, _opKey: unknown, call: () => Promise<T>) => call(),
    lookupOp: async () => undefined,
    resolveRefCached: async () => ({}) as never,
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {},
    dispose: () => {
      cleanup?.();
    },
  } as unknown as AppContext;

  return {
    ctx,
    drawerBody,
    navigatedPaths,
    drawerClosedCount: () => closedCount,
    cleanupDrawer: () => {
      cleanup?.();
      cleanup = undefined;
    },
  };
}

function tick(ms = 15): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

test("远端目录浏览器：面包屑拆分、快捷推荐、git 徽标、返回上级、隐藏目录开关与选择确认", async () => {
  assert.deepEqual(splitPathBreadcrumbs("/home/alice/dev/nerv"), [
    { label: "/", path: "/" },
    { label: "home", path: "/home" },
    { label: "alice", path: "/home/alice" },
    { label: "dev", path: "/home/alice/dev" },
    { label: "nerv", path: "/home/alice/dev/nerv" },
  ]);
  assert.deepEqual(splitPathBreadcrumbs("/"), [{ label: "/", path: "/" }]);
  assert.deepEqual(splitPathBreadcrumbs("C:\\Users\\alice\\app"), [
    { label: "C:\\", path: "C:\\" },
    { label: "Users", path: "C:\\Users" },
    { label: "alice", path: "C:\\Users\\alice" },
    { label: "app", path: "C:\\Users\\alice\\app" },
  ]);

  const { body, dispatchWindowKeydown } = installFakeEnv();
  const calls: Array<{ nodeId: string; path: string; showHidden: boolean }> = [];

  const { ctx } = makeStubCtx({
    v1alpha1: {
      agentLifecycle: {
        browseNodeDirectories: async (req: {
          nodeId: string;
          path: string;
          showHidden: boolean;
        }) => {
          calls.push({ ...req });
          if (req.path === "/home/alice/nerv") {
            return create(BrowseNodeDirectoriesResponseSchema, {
              nodeId: req.nodeId,
              homeDir: "/home/alice",
              resolvedPath: "/home/alice/nerv",
              parentPath: "/home/alice",
              recommended: [
                create(DirectoryEntrySchema, {
                  name: "nerv",
                  path: "/home/alice/nerv",
                  isGitRepo: true,
                }),
              ],
              entries: req.showHidden
                ? [
                    create(DirectoryEntrySchema, {
                      name: ".git",
                      path: "/home/alice/nerv/.git",
                      isGitRepo: false,
                    }),
                    create(DirectoryEntrySchema, {
                      name: "clients",
                      path: "/home/alice/nerv/clients",
                      isGitRepo: false,
                    }),
                  ]
                : [
                    create(DirectoryEntrySchema, {
                      name: "clients",
                      path: "/home/alice/nerv/clients",
                      isGitRepo: false,
                    }),
                  ],
              truncated: false,
            });
          }
          return create(BrowseNodeDirectoriesResponseSchema, {
            nodeId: req.nodeId,
            homeDir: "/home/alice",
            resolvedPath: "/home/alice",
            parentPath: "/home",
            recommended: [
              create(DirectoryEntrySchema, {
                name: "nerv",
                path: "/home/alice/nerv",
                isGitRepo: true,
              }),
            ],
            entries: [
              create(DirectoryEntrySchema, {
                name: "nerv",
                path: "/home/alice/nerv",
                isGitRepo: true,
              }),
            ],
            truncated: false,
          });
        },
      },
    },
  });

  const pickP = openDirBrowserModal({ ctx, nodeId: "node-gpu-1" });
  assert.equal(hasOpenModal(), true);
  await tick();

  assert.equal(calls.length, 1);
  assert.equal(calls[0].nodeId, "node-gpu-1");
  assert.equal(calls[0].showHidden, false);
  // 推荐目录与子目录均应带 git 徽标
  assert.ok(body.findAll((n) => n.attrs["data-dir-git"] === "true").length >= 2);
  assert.equal(body.findAll((n) => n.attrs["data-dir-entry"] === "..").length, 1);
  assert.equal(body.findAll((n) => n.attrs["data-dir-crumb"] === "/home/alice").length, 1);

  // 点击子目录进入 /home/alice/nerv
  body.findAll((n) => n.attrs["data-dir-entry"] === "/home/alice/nerv")[0].trigger("click");
  await tick();
  assert.equal(calls[1].path, "/home/alice/nerv");
  assert.equal(body.findAll((n) => n.attrs["data-dir-entry"] === "/home/alice/nerv/.git").length, 0);

  // 开启「显示隐藏目录」开关
  const hiddenCheck = body.findAll((n) => n.attrs["data-dir-field"] === "showHidden")[0];
  hiddenCheck.checked = true;
  hiddenCheck.trigger("change");
  await tick();
  assert.equal(calls[2].showHidden, true);
  assert.equal(body.findAll((n) => n.attrs["data-dir-entry"] === "/home/alice/nerv/.git").length, 1);

  // 点击「选择当前目录」返回 /home/alice/nerv
  body.findAll((n) => n.attrs["data-dir-action"] === "confirm")[0].trigger("click");
  assert.equal(await pickP, "/home/alice/nerv");
  assert.equal(hasOpenModal(), false);

  // 验证 ESC 取消返回 null
  const cancelP = openDirBrowserModal({ ctx, nodeId: "node-gpu-1" });
  await tick();
  dispatchWindowKeydown({ key: "Escape", isComposing: false });
  assert.equal(await cancelP, null);
  assert.equal(hasOpenModal(), false);
});

test("远端目录浏览器：+ 新建文件夹、非法名与服务端报错、Esc 仅收起创建栏、成功后自动进入新目录", async () => {
  // 纯函数非法名校验
  assert.equal(validateNewFolderName("demo-app"), null);
  assert.ok(validateNewFolderName(""));
  assert.ok(validateNewFolderName("   "));
  assert.ok(validateNewFolderName("."));
  assert.ok(validateNewFolderName(".."));
  assert.ok(validateNewFolderName("../a"));
  assert.ok(validateNewFolderName("a/b"));
  assert.ok(validateNewFolderName("a\\b"));
  assert.ok(validateNewFolderName("bad\0name"));

  const { body, dispatchWindowKeydown } = installFakeEnv();
  const browseCalls: Array<{ nodeId: string; path: string; showHidden: boolean }> = [];
  const mkdirCalls: Array<{ nodeId: string; parentPath: string; name: string }> = [];

  const { ctx } = makeStubCtx({
    v1alpha1: {
      agentLifecycle: {
        browseNodeDirectories: async (req: {
          nodeId: string;
          path: string;
          showHidden: boolean;
        }) => {
          browseCalls.push({ ...req });
          if (req.path === "/home/alice/new-project") {
            return create(BrowseNodeDirectoriesResponseSchema, {
              nodeId: req.nodeId,
              homeDir: "/home/alice",
              resolvedPath: "/home/alice/new-project",
              parentPath: "/home/alice",
              recommended: [],
              entries: [],
              truncated: false,
            });
          }
          return create(BrowseNodeDirectoriesResponseSchema, {
            nodeId: req.nodeId,
            homeDir: "/home/alice",
            resolvedPath: "/home/alice",
            parentPath: "/home",
            recommended: [],
            entries: [
              create(DirectoryEntrySchema, {
                name: "existing-dir",
                path: "/home/alice/existing-dir",
                isGitRepo: false,
              }),
            ],
            truncated: false,
          });
        },
        createNodeDirectory: async (req: {
          nodeId: string;
          parentPath: string;
          name: string;
        }) => {
          mkdirCalls.push({ ...req });
          if (req.name === "existing-dir") {
            throw new Error("同名目录或文件已存在: /home/alice/existing-dir");
          }
          const createdPath = `${req.parentPath}/${req.name}`;
          return create(CreateNodeDirectoryResponseSchema, {
            createdPath,
            entry: create(DirectoryEntrySchema, {
              name: req.name,
              path: createdPath,
              isGitRepo: false,
            }),
          });
        },
      },
    },
  });

  const pickP = openDirBrowserModal({ ctx, nodeId: "cs8000d" });
  await tick();

  const newFolderBtn = body.findAll((n) => n.attrs["data-dir-action"] === "new-folder")[0];
  const mkdirForm = body.findAll((n) => n.attrs["data-dir-mkdir-form"] === "true")[0];
  const newFolderInput = body.findAll((n) => n.attrs["data-dir-field"] === "newFolderName")[0];
  const mkdirSubmitBtn = body.findAll((n) => n.attrs["data-dir-action"] === "mkdir-submit")[0];
  const mkdirCancelBtn = body.findAll((n) => n.attrs["data-dir-action"] === "mkdir-cancel")[0];
  const errorSlot = body.findAll((n) => n.attrs["data-dir-error"] === "true")[0];

  assert.ok(newFolderBtn && mkdirForm && newFolderInput && mkdirSubmitBtn && mkdirCancelBtn);
  assert.equal(mkdirForm.classList.contains("hidden"), true);

  // 1. 点击「+ 新建文件夹」展开内联创建栏，按 Esc 仅收起创建栏、不关整个目录弹窗
  newFolderBtn.trigger("click");
  assert.equal(mkdirForm.classList.contains("hidden"), false);
  assert.equal(newFolderInput.focused, true);

  newFolderInput.value = "temp-draft";
  dispatchWindowKeydown({ key: "Escape", isComposing: false });
  assert.equal(mkdirForm.classList.contains("hidden"), true);
  assert.equal(newFolderInput.value, "");
  assert.equal(hasOpenModal(), true);

  // 再次展开并通过输入框自身 Esc / 取消按钮均只收起创建栏
  newFolderBtn.trigger("click");
  assert.equal(mkdirForm.classList.contains("hidden"), false);
  newFolderInput.trigger("keydown", {
    key: "Escape",
    isComposing: false,
    preventDefault() {},
    stopPropagation() {},
  });
  assert.equal(mkdirForm.classList.contains("hidden"), true);
  assert.equal(hasOpenModal(), true);

  newFolderBtn.trigger("click");
  mkdirCancelBtn.trigger("click");
  assert.equal(mkdirForm.classList.contains("hidden"), true);
  assert.equal(hasOpenModal(), true);

  // 2. 非法路径穿越名 ../a 在前端立即拦截并在 errorSlot 提示，不发 RPC
  newFolderBtn.trigger("click");
  newFolderInput.value = "../a";
  mkdirSubmitBtn.trigger("click");
  await tick();
  assert.equal(mkdirCalls.length, 0);
  assert.equal(errorSlot.classList.contains("hidden"), false);
  assert.ok(errorSlot.textAll().includes("路径分隔符"));
  assert.equal(mkdirForm.classList.contains("hidden"), false);

  // 3. 服务端重名报错在 errorSlot 显示清晰中文原因并保留创建栏方便修改
  newFolderInput.value = "existing-dir";
  newFolderInput.trigger("keydown", {
    key: "Enter",
    isComposing: false,
    preventDefault() {},
    stopPropagation() {},
  });
  await tick();
  assert.equal(mkdirCalls.length, 1);
  assert.deepEqual(mkdirCalls[0], {
    nodeId: "cs8000d",
    parentPath: "/home/alice",
    name: "existing-dir",
  });
  assert.equal(errorSlot.classList.contains("hidden"), false);
  assert.ok(errorSlot.textAll().includes("新建文件夹失败"));
  assert.ok(errorSlot.textAll().includes("同名目录或文件已存在"));
  assert.equal(mkdirForm.classList.contains("hidden"), false);

  // 4. 创建成功后自动收起创建栏并直接进入新建目录，点击确认即返回新目录路径
  newFolderInput.value = "  new-project  ";
  mkdirSubmitBtn.trigger("click");
  await tick();
  assert.equal(mkdirCalls.length, 2);
  assert.deepEqual(mkdirCalls[1], {
    nodeId: "cs8000d",
    parentPath: "/home/alice",
    name: "new-project",
  });
  assert.equal(mkdirForm.classList.contains("hidden"), true);
  assert.equal(errorSlot.classList.contains("hidden"), true);
  assert.equal(browseCalls[browseCalls.length - 1]?.path, "/home/alice/new-project");
  const currentPreview = body.findAll((n) => n.attrs["data-dir-current"] === "true")[0];
  assert.equal(currentPreview.textAll(), "/home/alice/new-project");

  body.findAll((n) => n.attrs["data-dir-action"] === "confirm")[0].trigger("click");
  assert.equal(await pickP, "/home/alice/new-project");
  assert.equal(hasOpenModal(), false);
});

test("复用级联选择器：节点筛选、驱动/模型/Effort 联动、自定义模型兜底、心跳回退与 4 档人话权限", async () => {
  const { body } = installFakeEnv();

  const nodeA = create(NodeSchema, {
    nodeId: "node-a",
    state: NodeLifecycleState.ACTIVE,
    track: NodeTrack.USER_OWNED,
    online: true,
    directLatencyMs: 8,
    beacon: create(NodeBeaconSchema, { harnesses: ["claude", "codex"] }),
  });
  const nodeB = create(NodeSchema, {
    nodeId: "node-b",
    state: NodeLifecycleState.ACTIVE,
    track: NodeTrack.USER_OWNED,
    online: true,
    beacon: create(NodeBeaconSchema, { harnesses: ["opencode", "claude"] }),
  });
  const nodeOffline = create(NodeSchema, {
    nodeId: "node-offline",
    state: NodeLifecycleState.ACTIVE,
    online: false,
  });
  const nodePending = create(NodeSchema, {
    nodeId: "node-pending",
    state: NodeLifecycleState.PENDING,
    online: true,
  });

  assert.deepEqual(
    selectEligibleNodes([nodeOffline, nodePending, nodeA, nodeB]).map((n) => n.nodeId),
    ["node-a", "node-b"],
  );
  assert.deepEqual(
    buildFallbackCatalogsFromNode(nodeB).map((c) => c.harness),
    ["opencode", "claude"],
  );

  // 纯函数排序与模型/Effort 解析断言
  const codexCat = create(HarnessModelCatalogSchema, {
    harness: "codex",
    installed: true,
    version: "0.180.0",
    defaultModel: "gpt-6.3-astra",
    defaultEffort: "high",
    models: [
      create(ModelOptionSchema, {
        id: "gpt-6.3-astra",
        displayName: "GPT-6.3 Astra",
        effortLevels: ["low", "medium", "high", "xhigh"],
        defaultEffort: "high",
      }),
      create(ModelOptionSchema, {
        id: "gpt-fast-no-effort",
        displayName: "GPT Fast",
        effortLevels: [],
        defaultEffort: "",
      }),
    ],
  });
  const agyCat = create(HarnessModelCatalogSchema, {
    harness: "antigravity",
    installed: true,
    version: "1.6.4",
    defaultModel: "gemini-4-neon",
    models: [
      create(ModelOptionSchema, {
        id: "gemini-4-neon",
        displayName: "Gemini 4 Neon",
        effortLevels: ["low", "medium", "high"],
        defaultEffort: "medium",
      }),
      create(ModelOptionSchema, {
        id: "gemini-pro-orchestrator",
        displayName: "Gemini Pro Orchestrator",
        effortLevels: [],
      }),
    ],
  });

  const sorted = sortAndPickDefaultHarness([agyCat, codexCat]);
  assert.equal(sorted.selected, "codex");
  assert.equal(resolveModelSelection(codexCat).selectedOption, "gpt-6.3-astra");
  assert.deepEqual(resolveEffortSelection(codexCat, "gpt-6.3-astra"), {
    levels: ["low", "medium", "high", "xhigh"],
    defaultEffort: "high",
    hasEffort: true,
  });
  assert.equal(resolveEffortSelection(agyCat, "gemini-pro-orchestrator").hasEffort, false);

  const probeCalls: Array<{ nodeId: string; refresh: boolean }> = [];
  const { ctx } = makeStubCtx({
    statePatch: { nodes: [nodeOffline, nodePending, nodeA, nodeB] },
    v1alpha1: {
      agentLifecycle: {
        listNodeHarnessModels: async (req: { nodeId: string; refresh: boolean }) => {
          probeCalls.push({ ...req });
          if (req.nodeId === "node-b") {
            throw new Error("rpc unavailable on node-b");
          }
          return create(ListNodeHarnessModelsResponseSchema, {
            nodeId: req.nodeId,
            harnesses: [agyCat, codexCat],
          });
        },
        browseNodeDirectories: async (req: { nodeId: string }) =>
          create(BrowseNodeDirectoriesResponseSchema, {
            nodeId: req.nodeId,
            resolvedPath: "/workspace/nerv",
            parentPath: "/workspace",
          }),
      },
    },
  });

  const handle = createAgentLaunchFields(ctx, { idPrefix: "unit" });
  const elRoot = handle.element as unknown as FakeNode;
  await tick();

  // 1. 默认自动选中首个 ACTIVE && online 节点 node-a，并按优先级选 codex + gpt-6.3-astra + high + AUTO_WORKSPACE
  assert.deepEqual(probeCalls[0], { nodeId: "node-a", refresh: false });
  assert.deepEqual(handle.getValues(), {
    nodeId: "node-a",
    workDir: "",
    harness: "codex",
    model: "gpt-6.3-astra",
    effort: "high",
    permissionMode: PermissionMode.AUTO_WORKSPACE,
  });
  // 非在线 / PENDING 节点处于禁用态
  const nodeSel = elRoot.findAll((n) => n.attrs["data-launch-field"] === "nodeId")[0];
  const disabledNodeOpts = nodeSel.children.filter((c) => c instanceof FakeNode && c.disabled);
  assert.equal(disabledNodeOpts.length, 2);

  // 2. 点击「刷新探测」触发 refresh: true
  elRoot.findAll((n) => n.attrs["data-launch-action"] === "refresh-models")[0].trigger("click");
  await tick();
  assert.deepEqual(probeCalls[1], { nodeId: "node-a", refresh: true });

  // 3. 切到无 effort 模型：隐藏 effort 下拉并展示「该模型使用默认推理强度」
  const modelSel = elRoot.findAll((n) => n.attrs["data-launch-field"] === "model")[0];
  const effortSel = elRoot.findAll((n) => n.attrs["data-launch-field"] === "effort")[0];
  const effortHint = elRoot.findAll((n) => n.attrs["data-launch-effort-hint"] === "true")[0];
  modelSel.value = "gpt-fast-no-effort";
  modelSel.trigger("change");
  assert.equal(effortSel.classList.contains("hidden"), true);
  assert.equal(effortHint.classList.contains("hidden"), false);
  assert.ok(effortHint.textAll().includes("该模型使用默认推理强度"));
  assert.equal(handle.getValues().effort, "");

  // 4. 选择「自定义模型…」展开手填框
  const customWrap = elRoot.findAll((n) => n.attrs["data-launch-custom-model-wrap"] === "true")[0];
  const customInput = elRoot.findAll((n) => n.attrs["data-launch-field"] === "customModel")[0];
  modelSel.value = CUSTOM_MODEL_VALUE;
  modelSel.trigger("change");
  assert.equal(customWrap.classList.contains("hidden"), false);
  customInput.value = "my-custom-reasoning-model";
  customInput.trigger("input");
  assert.equal(handle.getValues().model, "my-custom-reasoning-model");
  assert.equal(handle.getValues().effort, "");

  // 5. 点击「浏览节点目录…」回填远端路径
  elRoot.findAll((n) => n.attrs["data-launch-action"] === "browse-dir")[0].trigger("click");
  await tick();
  body.findAll((n) => n.attrs["data-dir-action"] === "confirm")[0].trigger("click");
  await tick();
  assert.equal(handle.getValues().workDir, "/workspace/nerv");

  // 6. 4 档人话权限切换
  for (const [code, expectedMode] of [
    ["READ_ONLY", PermissionMode.READ_ONLY],
    ["ASK", PermissionMode.ASK],
    ["FULL_AUTO", PermissionMode.FULL_AUTO],
    ["AUTO_WORKSPACE", PermissionMode.AUTO_WORKSPACE],
  ] as const) {
    const card = elRoot.findAll((n) => n.attrs["data-permission-mode"] === code)[0];
    card.trigger("click");
    assert.equal(handle.getValues().permissionMode, expectedMode);
    assert.equal(card.classList.contains("selected"), true);
  }

  // 7. 切到 node-b（探测 RPC 报错）时回退 node.beacon.harnesses，按优先级选中 claude（优于 opencode）
  nodeSel.value = "node-b";
  nodeSel.trigger("change");
  await tick();
  assert.equal(handle.getValues().nodeId, "node-b");
  assert.equal(handle.getValues().harness, "claude");
  assert.equal(handle.getValues().model, "");

  handle.destroy();
});

test("一键开干自动创建流程、必填项目名与目录自动预填、CreateProject 非 ACCEPTED 拦截与手动拉起复用级联字段", async () => {
  const { body } = installFakeEnv();
  assert.equal(deriveProjectNameFromWorkDir("/home/alice/dev/my-repo/"), "my-repo");
  assert.equal(deriveProjectNameFromWorkDir("~"), "quick-start");

  const activeNode = create(NodeSchema, {
    nodeId: "cs8000d",
    state: NodeLifecycleState.ACTIVE,
    online: true,
    beacon: create(NodeBeaconSchema, { harnesses: ["codex", "claude"] }),
  });

  const capturedStartAgents: Array<Record<string, unknown>> = [];
  const capturedCreateProjects: Array<{ name: string }> = [];
  const capturedStartSwarms: Array<{ projectId: string; initialBriefTitle: string; initialBriefBody: string }> = [];
  let createProjectCalls = 0;
  let startSwarmCalls = 0;
  let projectStatusToReturn = OutcomeStatus.ACCEPTED;

  const { ctx, drawerBody, navigatedPaths, drawerClosedCount, cleanupDrawer } = makeStubCtx({
    statePatch: {
      nodes: [activeNode],
      projects: [create(ProjectSchema, { projectId: "proj-existing", name: "Existing Alpha" })],
      swarms: [create(SwarmSchema, { swarmId: "sw-existing", projectId: "proj-existing" })],
    },
    clients: {
      swarm: {
        createProject: async (req: { name: string }) => {
          createProjectCalls += 1;
          capturedCreateProjects.push({ name: req.name });
          return {
            result: create(OpResultSchema, { status: projectStatusToReturn }),
            project:
              projectStatusToReturn === OutcomeStatus.ACCEPTED
                ? create(ProjectSchema, { projectId: "proj-auto-1", name: req.name })
                : undefined,
          };
        },
        startSwarm: async (req: {
          projectId: string;
          initialBriefTitle: string;
          initialBriefBody: string;
        }) => {
          startSwarmCalls += 1;
          capturedStartSwarms.push({
            projectId: req.projectId,
            initialBriefTitle: req.initialBriefTitle,
            initialBriefBody: req.initialBriefBody,
          });
          return {
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            swarm: create(SwarmSchema, { swarmId: "sw-auto-1", projectId: req.projectId }),
          };
        },
      },
    },
    v1alpha1: {
      agentLifecycle: {
        browseNodeDirectories: async (req: { nodeId: string }) =>
          create(BrowseNodeDirectoriesResponseSchema, {
            nodeId: req.nodeId,
            resolvedPath: "/home/ccwang/code/nerv",
            parentPath: "/home/ccwang/code",
          }),
        listNodeHarnessModels: async () =>
          create(ListNodeHarnessModelsResponseSchema, {
            nodeId: "cs8000d",
            harnesses: [
              create(HarnessModelCatalogSchema, {
                harness: "codex",
                installed: true,
                defaultModel: "gpt-6.3-astra",
                models: [
                  create(ModelOptionSchema, {
                    id: "gpt-6.3-astra",
                    effortLevels: ["low", "medium", "high"],
                    defaultEffort: "high",
                  }),
                ],
              }),
            ],
          }),
        startAgent: async (req: Record<string, unknown>) => {
          capturedStartAgents.push(req);
          return create(StartAgentResponseSchema, {
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            agent: create(AgentSchema, {
              agentId: "ag-lead-1",
              swarmId: String(req.swarmId),
              role: String(req.role),
            }),
          });
        },
      },
    },
  });

  // 1. Overview 顶部保留「新建 Swarm」并新增最显眼主按钮「一键开干」，spend 遥测块零破坏
  const ovHost = new FakeNode("div");
  renderOverviewView(ovHost as unknown as HTMLElement, ctx);
  assert.equal(ovHost.findAll((n) => n.attrs["data-overview-action"] === "quick-start").length, 1);
  assert.ok(ovHost.findAll((n) => n.tagName === "button" && n.textAll().includes("新建 Swarm")).length >= 1);
  assert.equal(ovHost.findAll((n) => n.attrs["data-vital-tile"] === "spend").length, 1);

  // 2. 项目名称置于表单最前面作为显式必填项，空提交必须阻断；远端目录浏览器选定目录后自动预填且可被手动覆盖
  openQuickStartDrawer(ctx);
  await tick();
  const qsForm = drawerBody.findAll((n) => n.attrs["data-qs-form"] === "true")[0];
  const advancedDetails = drawerBody.findAll((n) => n.tagName === "details" && n.attrs["data-qs-advanced"] === "true")[0];
  assert.ok(advancedDetails, "高级设置折叠块必须存在");
  const projectNameWrap = drawerBody.findAll((n) => n.attrs["data-qs-project-name-wrap"] === "true")[0];
  const launchFieldsNode = drawerBody.findAll((n) => n.attrs["data-agent-launch-fields"] === "true")[0];
  assert.ok(
    qsForm.children.indexOf(projectNameWrap) < qsForm.children.indexOf(launchFieldsNode),
    "项目名称必须置于一键开干表单最前面（在节点/目录字段之前）",
  );
  assert.equal(
    advancedDetails.findAll((n) => n.attrs["data-qs-field"] === "projectName").length,
    0,
    "项目名称不得藏在高级设置折叠区内",
  );
  // 已有 Swarm 下拉显示人类可读项目名而非裸 ID
  const targetSwarmSel = drawerBody.findAll((n) => n.attrs["data-qs-field"] === "targetSwarm")[0];
  assert.ok(targetSwarmSel.textAll().includes("Existing Alpha"));
  assert.equal(targetSwarmSel.textAll().includes("sw-existing"), false);

  // 2a. 项目名称留空提交必须被阻断
  qsForm.trigger("submit");
  await tick(15);
  assert.equal(createProjectCalls, 0, "未填项目名称时严禁发起 createProject");
  assert.ok(drawerBody.findAll((n) => n.attrs["data-qs-error"] === "true")[0].textAll().includes("项目名称"));

  // 2b. 通过远端目录浏览器选定 /home/ccwang/code/nerv，未手动改过项目名时自动预填 nerv
  drawerBody.findAll((n) => n.attrs["data-launch-action"] === "browse-dir")[0].trigger("click");
  await tick();
  body.findAll((n) => n.attrs["data-dir-action"] === "confirm")[0].trigger("click");
  await tick();
  const projectNameInput = drawerBody.findAll((n) => n.attrs["data-qs-field"] === "projectName")[0];
  assert.equal(projectNameInput.value, "nerv", "选择 /home/ccwang/code/nerv 后应自动用目录名 nerv 预填项目名");

  drawerBody.findAll((n) => n.attrs["data-qs-field"] === "initialTask")[0].value = "梳理并实现新需求";
  drawerBody.findAll((n) => n.attrs["data-permission-mode"] === "ASK")[0].trigger("click");
  qsForm.trigger("submit");
  await tick(25);

  assert.equal(createProjectCalls, 1);
  assert.equal(capturedCreateProjects[0]?.name, "nerv");
  assert.equal(startSwarmCalls, 1);
  assert.equal(capturedStartSwarms[0]?.initialBriefTitle, "nerv");
  assert.equal(capturedStartAgents.length, 1);
  assert.equal(capturedStartAgents[0].swarmId, "sw-auto-1");
  assert.equal(capturedStartAgents[0].nodeId, "cs8000d");
  assert.equal(capturedStartAgents[0].workDir, "/home/ccwang/code/nerv");
  assert.equal(capturedStartAgents[0].harness, "codex");
  assert.equal(capturedStartAgents[0].model, "gpt-6.3-astra");
  assert.equal(capturedStartAgents[0].effort, "high");
  assert.equal(capturedStartAgents[0].permissionMode, PermissionMode.ASK);
  assert.equal(capturedStartAgents[0].role, "coordinator");
  assert.equal(capturedStartAgents[0].initialTaskBody, "梳理并实现新需求");
  assert.equal(drawerClosedCount(), 1);
  assert.deepEqual(navigatedPaths, ["/chat/sw-auto-1"]);

  // 2c. 手动输入项目名后再浏览目录不得覆盖用户自定义项目名，且 CreateProject 非 ACCEPTED 严格中止下游 startSwarm 与 startAgent
  projectStatusToReturn = OutcomeStatus.REJECTED;
  openQuickStartDrawer(ctx);
  await tick();
  const projInput2 = drawerBody.findAll((n) => n.attrs["data-qs-field"] === "projectName")[0];
  projInput2.value = "GDM-R";
  projInput2.trigger("input");
  drawerBody.findAll((n) => n.attrs["data-launch-action"] === "browse-dir")[0].trigger("click");
  await tick();
  body.findAll((n) => n.attrs["data-dir-action"] === "confirm")[0].trigger("click");
  await tick();
  assert.equal(projInput2.value, "GDM-R", "用户手动改过项目名后选目录不得覆盖项目名");
  drawerBody.findAll((n) => n.attrs["data-qs-form"] === "true")[0].trigger("submit");
  await tick(25);
  assert.equal(createProjectCalls, 2);
  assert.equal(capturedCreateProjects[1]?.name, "GDM-R");
  assert.equal(startSwarmCalls, 1, "CreateProject 被拒后严禁调用 startSwarm");
  assert.equal(capturedStartAgents.length, 1, "CreateProject 被拒后严禁调用 startAgent");
  assert.ok(drawerBody.textAll().includes("ACCEPTED"));

  // 4. 手动拉起 Agent 抽屉（views/agents.ts）复用级联字段并完整透传 workDir / permissionMode / effort，Swarm 下拉显示项目名
  openSpawnAgentDrawer(ctx, "sw-existing");
  await tick();
  const spawnSwarmSel = drawerBody.findAll((n) => n.attrs["data-spawn-field"] === "swarmId")[0];
  assert.ok(spawnSwarmSel.textAll().includes("Existing Alpha"));
  assert.equal(spawnSwarmSel.textAll().includes("sw-existing"), false);
  drawerBody.findAll((n) => n.attrs["data-launch-field"] === "workDir")[0].value = "/srv/repo";
  drawerBody.findAll((n) => n.attrs["data-permission-mode"] === "READ_ONLY")[0].trigger("click");
  drawerBody.findAll((n) => n.attrs["data-spawn-form"] === "true")[0].trigger("submit");
  await tick(25);
  assert.equal(capturedStartAgents.length, 2);
  assert.equal(capturedStartAgents[1].swarmId, "sw-existing");
  assert.equal(capturedStartAgents[1].workDir, "/srv/repo");
  assert.equal(capturedStartAgents[1].permissionMode, PermissionMode.READ_ONLY);
  assert.equal(capturedStartAgents[1].effort, "high");
  assert.equal(capturedStartAgents[1].role, "worker");

  cleanupDrawer();
});

test("侧栏导航分组、单 Agent 自动 @mention、worker-fold 修复与 DM 守卫", async () => {
  installFakeEnv("/overview");

  // 1. 侧栏分组校验：工作台（5 项，含蜂群图谱）+ 集群与治理（4 项）= 9 条路由完整保留
  assert.deepEqual(
    NAV_GROUPS.map((g) => ({ title: g.title, sections: g.items.map((i) => i.section) })),
    [
      { title: "工作台", sections: ["overview", "map", "chat", "agents", "inbox"] },
      { title: "集群与治理", sections: ["nodes", "rooms", "forums", "governance"] },
    ],
  );

  const root = new FakeNode("div");
  const app = mountConsoleApp(root as unknown as HTMLElement, {
    disableStreams: true,
    useMemoryRouter: true,
    initialPath: "/overview",
    clients: {
      diagnostic: {
        getCapabilities: async () => create(GetCapabilitiesResponseSchema, { authorityId: "hub-a" }),
        listCapabilityEvidence: async () => ({ items: [] }),
        listOperations: async () => ({ results: [] }),
        getCacheMetrics: async () => ({ metrics: [] }),
      },
      swarm: {
        getMeshOverview: async () => create(GetMeshOverviewResponseSchema, { swarms: [] }),
        listSwarms: async () => ({ swarms: [] }),
        listAgents: async () => ({ agents: [] }),
        listProjects: async () => ({ projects: [] }),
      },
      inbox: { listInbox: async () => create(ListInboxResponseSchema, { items: [] }) },
      mesh: { listNodes: async () => ({ nodes: [] }), getTopology: async () => ({ edges: [] }) },
      collab: { listRooms: async () => ({ rooms: [] }) },
      federation: {
        listProposals: async () => ({ proposals: [], myCardIds: {} }),
        listDelegations: async () => ({ delegations: [] }),
      },
      stream: {},
    } as never,
    v1alpha1: {
      agentLifecycle: { listProfiles: async () => ({ profiles: [] }) },
      federationAdmin: { listPeers: async () => ({ peers: [] }) },
      homePlacement: { listSwarmHomes: async () => ({ homes: [] }) },
      preference: { getUserPreferenceDoc: async () => ({}) },
    } as never,
  });
  assert.ok(app);
  assert.equal(root.findAll((n) => n.attrs["data-rail-group"] === "workspace").length, 1);
  assert.equal(root.findAll((n) => n.attrs["data-rail-group"] === "cluster").length, 1);
  assert.equal(root.findAll((n) => n.attrs["data-rail-section"] !== undefined).length, 9);
  assert.equal(root.findAll((n) => n.attrs["data-topbar-action"] === "quick-start").length, 1);
  app.destroy();

  // 2. resolveDefaultTargetAgent 纯函数矩阵验证
  const soloWorker = create(AgentSchema, {
    agentId: "ag-solo",
    name: "solo-dev",
    role: "worker",
    runtimeState: RuntimeState.WAITING,
  });
  const deadWorker = create(AgentSchema, {
    agentId: "ag-dead",
    name: "dead-worker",
    role: "worker",
    runtimeState: RuntimeState.DEAD,
  });
  const coordAgent = create(AgentSchema, {
    agentId: "ag-coord",
    name: "lead",
    role: "coordinator",
    runtimeState: RuntimeState.WAITING,
  });

  // DM 恒返 undefined
  assert.equal(resolveDefaultTargetAgent([soloWorker], "dm"), undefined);
  assert.equal(resolveDefaultTargetAgent([coordAgent, soloWorker], "dm"), undefined);
  // 存活唯一成员（即使还有 DEAD 成员）在 main / board / channel 均自动选中该唯一成员
  for (const mode of ["main", "board", "channel"] as const) {
    assert.equal(resolveDefaultTargetAgent([soloWorker, deadWorker], mode)?.agentId, "ag-solo");
  }
  // 多存活成员仅 main 选 coordinator，board / channel 不自动唤醒
  assert.equal(resolveDefaultTargetAgent([coordAgent, soloWorker], "main")?.agentId, "ag-coord");
  assert.equal(resolveDefaultTargetAgent([coordAgent, soloWorker], "board"), undefined);
  assert.equal(resolveDefaultTargetAgent([coordAgent, soloWorker], "channel"), undefined);
  assert.equal(resolveDefaultTargetAgent([deadWorker], "main"), undefined);

  // 3. 单 Agent 对话 DOM 实测：自动 @、不折叠进 worker-fold、醒目提示与手动拉起按钮、DM 严守不回落
  const postedReqs: Array<{ channel: string; explicitMentions: string[] }> = [];
  let tailCalls = 0;
  const { ctx } = makeStubCtx({
    statePatch: { swarms: [create(SwarmSchema, { swarmId: "sw-solo" })] },
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({ agents: [soloWorker] }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({
          messages: [
            create(BoardMessageSchema, {
              from: "ag-solo",
              body: "我是唯一存活 Agent，我的回复绝不能被折叠",
              intent: IntentKind.MESSAGE,
            }),
          ],
        }),
        readDirectMessages: async () => ({ messages: [] }),
        postMessage: async (req: { channel: string; explicitMentions: string[] }) => {
          postedReqs.push({ channel: req.channel, explicitMentions: req.explicitMentions });
          return {};
        },
        sendDirectMessage: async () => ({}),
      },
      stream: {
        tailScope: async function* () {
          tailCalls += 1;
        },
        updateDraft: async () => ({}),
      },
    },
  });

  const chatHost = new FakeNode("div");
  const handle = mountChatView(chatHost as unknown as HTMLElement, ctx, { swarmId: "sw-solo" });
  try {
    await tick(20);

    // 单 Agent 回复绝不被折叠进 worker-fold
    assert.equal(chatHost.findAll((n) => (n.attrs.class || "").includes("worker-fold")).length, 0);
    assert.ok(chatHost.textAll().includes("我是唯一存活 Agent"));
    // 自动唤醒提示与顶部/右侧手动拉起按钮
    const wakeHint = chatHost.findAll((n) => n.attrs["data-chat-wake-hint"] === "true")[0];
    assert.ok(
      wakeHint.textAll().includes("当前消息将发给 @solo-dev · 可直接让它代劳跨节点拉 Worker，或点右侧手动管理"),
    );
    assert.equal(chatHost.findAll((n) => n.attrs["data-chat-action"] === "spawn-agent").length, 1);
    assert.equal(chatHost.findAll((n) => n.attrs["data-chat-context-action"] === "spawn-agent").length, 1);

    // 主控精简与全部消息模式下，单 Agent 均自动 @ ag-solo
    const ta = chatHost.findAll((n) => n.tagName === "textarea")[0];
    const sendBtn = chatHost.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
    ta.value = "主控精简模式直发";
    sendBtn.trigger("click");
    await tick();
    assert.deepEqual(postedReqs[0]?.explicitMentions, ["ag-solo"]);

    chatHost.findAll((n) => n.attrs["data-chat-view-mode-btn"] === "all")[0].trigger("click");
    await tick();
    ta.value = "全部消息模式直发";
    sendBtn.trigger("click");
    await tick();
    assert.deepEqual(postedReqs[1]?.explicitMentions, ["ag-solo"]);

    // 切 DM 且未选收件人时必须禁用输入与发送、不触发 tailScope
    const prevTail = tailCalls;
    chatHost.findAll((n) => n.tagName === "button" && n.textAll() === "私信")[0].trigger("click");
    await tick();
    assert.equal(tailCalls, prevTail);
    assert.equal(ta.disabled, true);
    assert.equal(sendBtn.disabled, true);
  } finally {
    handle.destroy();
  }
});

test("静态与构建安全红线扫描：零 innerHTML / 零内联 style / 零 window.prompt / TCB 与 Console 零越权符号", () => {
  const stripComments = (src: string) =>
    src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");

  const collectTs = (dir: string): string[] => {
    const out: string[] = [];
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...collectTs(full));
      else if (entry.name.endsWith(".ts")) out.push(full);
    }
    return out;
  };

  const srcFiles = collectTs(path.join(rootDir, "src"));
  assert.ok(srcFiles.some((f) => f.endsWith("dir-browser.ts")));
  assert.ok(srcFiles.some((f) => f.endsWith("agent-launch-fields.ts")));
  assert.ok(srcFiles.some((f) => f.endsWith("quick-start.ts")));

  for (const file of srcFiles) {
    const rel = path.relative(rootDir, file);
    const code = stripComments(fs.readFileSync(file, "utf8"));
    for (const forbiddenDom of [
      "innerHTML",
      "outerHTML",
      "insertAdjacentHTML",
      "dangerouslySetInnerHTML",
    ]) {
      assert.equal(code.includes(forbiddenDom), false, `${rel} 严禁包含 ${forbiddenDom}`);
    }
    assert.equal(
      /\bstyle\s*:\s*["'`]/.test(code) || /setAttribute\(\s*["']style["']/.test(code),
      false,
      `${rel} 严禁包含内联 style 属性`,
    );
    assert.equal(
      /\bwindow\.(?:prompt|confirm|alert)\b/.test(code),
      false,
      `${rel} 严禁使用 window.prompt/confirm/alert`,
    );
    assert.equal(
      /(?:^|[^.\w])(?:prompt|confirm|alert)\s*\(/.test(code),
      false,
      `${rel} 严禁调用原生弹窗函数`,
    );
  }

  // 若已构建 dist/，校验构建产物零 TCB_FORBIDDEN 与 CONSOLE_FORBIDDEN 违规
  const tcbBundlePath = path.join(rootDir, "dist/tcb/assets/tcb.js");
  const appBundlePath = path.join(rootDir, "dist/console/assets/app.js");
  if (fs.existsSync(tcbBundlePath) && fs.existsSync(appBundlePath)) {
    const tcbBundle = fs.readFileSync(tcbBundlePath, "utf8");
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(tcbBundle.includes(sym), false, `dist/tcb/assets/tcb.js 严禁包含 ${sym}`);
    }
    const appBundle = fs.readFileSync(appBundlePath, "utf8");
    for (const sym of [
      "innerHTML",
      "outerHTML",
      "insertAdjacentHTML",
      "dangerouslySetInnerHTML",
      "navigator.credentials",
      "userVerification",
      ".decideCard(",
      ".signProposal(",
      ".getNativePayload(",
    ]) {
      assert.equal(appBundle.includes(sym), false, `dist/console/assets/app.js 严禁包含 ${sym}`);
    }
  }
});
