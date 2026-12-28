import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  BlockedKind,
  CardState,
  InboxItemSchema,
  OpResultSchema,
  OutcomeStatus,
  PayloadDeliveryMode,
  PendingConfirmationCardSchema,
  PermissionOptionSchema,
  PermissionOptionScope,
  PrincipalSchema,
  RenderedParamLineSchema,
  SovereignActionClass,
} from "@nerv/sdk-ts";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
} from "@nerv/ui-core";
import type { AppContext, DrawerRequest, ToastNotice } from "../src/context";

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  listeners = new Map<string, Array<(ev: unknown) => void>>();
  disabled = false;
  value = "";
  checked = false;
  classList = {
    add: (...cls: string[]) => {
      const cur = new Set((this.attrs.class ?? "").split(/\s+/).filter(Boolean));
      for (const c of cls) cur.add(c);
      this.attrs.class = Array.from(cur).join(" ");
    },
    remove: (...cls: string[]) => {
      const cur = new Set((this.attrs.class ?? "").split(/\s+/).filter(Boolean));
      for (const c of cls) cur.delete(c);
      this.attrs.class = Array.from(cur).join(" ");
    },
    toggle: (cls: string, force?: boolean) => {
      const cur = new Set((this.attrs.class ?? "").split(/\s+/).filter(Boolean));
      const next = force ?? !cur.has(cls);
      if (next) cur.add(cls);
      else cur.delete(cls);
      this.attrs.class = Array.from(cur).join(" ");
      return next;
    },
    contains: (cls: string) =>
      (this.attrs.class ?? "").split(/\s+/).filter(Boolean).includes(cls),
  };

  constructor(tag: string) {
    this.tagName = tag;
  }

  get textContent(): string {
    return this.children
      .map((c) => (typeof c === "string" ? c : c.textContent))
      .join("");
  }

  set textContent(v: string) {
    this.children = v ? [v] : [];
  }

  get firstChild(): FakeNode | string | null {
    return this.children[0] ?? null;
  }

  setAttribute(k: string, v: string): void {
    this.attrs[k] = v;
    if (k === "disabled") this.disabled = true;
  }

  getAttribute(k: string): string | null {
    return k in this.attrs ? this.attrs[k] : null;
  }

  appendChild(c: FakeNode | string): FakeNode | string {
    this.children.push(c);
    return c;
  }

  append(...items: Array<FakeNode | string>): void {
    for (const item of items) this.appendChild(item);
  }

  removeChild(c: FakeNode | string): void {
    const idx = this.children.indexOf(c);
    if (idx >= 0) this.children.splice(idx, 1);
  }

  addEventListener(type: string, fn: (ev: unknown) => void): void {
    const list = this.listeners.get(type) ?? [];
    list.push(fn);
    this.listeners.set(type, list);
  }

  trigger(type: string, ev: unknown = { preventDefault: () => {}, stopPropagation: () => {} }): void {
    for (const fn of this.listeners.get(type) ?? []) {
      fn(ev);
    }
  }

  findAll(pred: (n: FakeNode) => boolean): FakeNode[] {
    const out: FakeNode[] = [];
    if (pred(this)) out.push(this);
    for (const c of this.children) {
      if (c instanceof FakeNode) out.push(...c.findAll(pred));
    }
    return out;
  }

  focus(): void {}
}

function installFakeDom(): void {
  const g = globalThis as unknown as Record<string, unknown>;
  g.Node = FakeNode;
  g.document = {
    documentElement: { setAttribute: () => {} },
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (t: string) => t,
    createDocumentFragment: () => new FakeNode("#fragment"),
  };
  g.window = {
    location: { origin: "https://console.example", pathname: "/inbox", search: "" },
    localStorage: { getItem: () => null, setItem: () => {} },
    setTimeout,
    clearTimeout,
  };
}

function makeTestCtx(params: {
  supportedFeatures: string[];
  tcbOrigin?: string;
  inboxItems?: ReturnType<typeof create<typeof InboxItemSchema>>[];
  onSubmitDecision?: (req: Record<string, unknown>) => Promise<unknown>;
  onRefresh?: () => void;
  onCloseDrawer?: () => void;
  onOpenDrawer?: (req: DrawerRequest) => void;
}): AppContext {
  const base = createInitialConsoleState("dark");
  const store = createStore({
    ...base,
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, { ownerId: "owner-alice", subjectId: "human:alice" }),
    tcbOrigin: params.tcbOrigin ?? "https://tcb.example",
    supportedFeatures: params.supportedFeatures,
    dashboard: {
      ...base.dashboard,
      pendingCardsTotal: params.inboxItems?.length ?? 0,
      inboxItems: params.inboxItems ?? [],
    },
  });
  const ledger = new OpLedger(50);

  return {
    origin: "https://console.example",
    clientId: "web-test",
    clients: {} as AppContext["clients"],
    v1alpha1: {
      consoleApproval: {
        submitCardDecision: async (req: Record<string, unknown>) => {
          if (params.onSubmitDecision) return params.onSubmitDecision(req);
          return {
            cardState: CardState.APPLIED,
            newCardRev: 2n,
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
          };
        },
      },
    } as unknown as AppContext["v1alpha1"],
    store,
    ledger,
    navigate: () => {},
    openDrawer: (req) => params.onOpenDrawer?.(req),
    closeDrawer: () => params.onCloseDrawer?.(),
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
    refreshAll: async () => {
      params.onRefresh?.();
    },
    dispose: () => {},
  };
}

test("直批模式（含 console_direct_approval）：收件箱行内与抽屉直接提交 submitCardDecision，LOCAL_ONLY 仅留拒绝、ACCEPT_FEDERATION 回落 TCB", async () => {
  installFakeDom();
  const { mountInboxView } = await import("../src/views/inbox");

  const submitted: Array<Record<string, unknown>> = [];
  let refreshCalls = 0;
  let closeCalls = 0;
  let drawerBody: FakeNode | null = null;

  const permItem = create(InboxItemSchema, {
    itemId: "it-perm-1",
    kind: BlockedKind.PERMISSION,
    swarmId: "sw-1",
    agentId: "ag-1",
    card: create(PendingConfirmationCardSchema, {
      cardId: "card-perm-1",
      cardRev: 3n,
      actionType: "native_permission",
      actionDigest: new Uint8Array([1, 2, 3, 4]),
      authorityId: "hub-alpha",
      authorityName: "Alpha Hub",
      shortCode: "PERM-1111",
      payloadDeliveryMode: PayloadDeliveryMode.PERSONAL_HUB_TTL_RELAY,
      renderedParams: [
        create(RenderedParamLineSchema, {
          label: "command",
          oldValue: "",
          newValue: "go test ./...",
          critical: true,
        }),
      ],
      operatorSummaryUnsigned: "由 Agent 请求执行单测",
      options: [
        create(PermissionOptionSchema, {
          optionId: "allow_once",
          label: "仅允许本次",
          scope: PermissionOptionScope.ONCE,
        }),
        create(PermissionOptionSchema, {
          optionId: "allow_always",
          label: "始终允许",
          scope: PermissionOptionScope.PERSISTENT_WORKSPACE,
          requiresSovereignSignoff: true,
        }),
        create(PermissionOptionSchema, {
          optionId: "deny",
          label: "拒绝",
          scope: PermissionOptionScope.DENY,
        }),
      ],
    }),
  });

  const localOnlyItem = create(InboxItemSchema, {
    itemId: "it-local-only",
    kind: BlockedKind.PERMISSION,
    card: create(PendingConfirmationCardSchema, {
      cardId: "card-local-1",
      cardRev: 1n,
      actionType: "native_permission",
      shortCode: "LOCL-2222",
      payloadDeliveryMode: PayloadDeliveryMode.LOCAL_ONLY,
      options: [
        create(PermissionOptionSchema, {
          optionId: "allow_once",
          label: "仅允许本次",
          scope: PermissionOptionScope.ONCE,
        }),
        create(PermissionOptionSchema, {
          optionId: "deny",
          label: "拒绝",
          scope: PermissionOptionScope.DENY,
        }),
      ],
    }),
  });

  const fedItem = create(InboxItemSchema, {
    itemId: "it-fed-1",
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    card: create(PendingConfirmationCardSchema, {
      cardId: "card-fed-1",
      cardRev: 1n,
      actionType: "accept_federation",
      sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
      shortCode: "FEDE-3333",
    }),
  });

  const ctx = makeTestCtx({
    supportedFeatures: ["console_direct_approval"],
    inboxItems: [permItem, localOnlyItem, fedItem],
    onSubmitDecision: async (req) => {
      submitted.push(req);
      return {
        cardState: CardState.DECIDED,
        newCardRev: 4n,
        result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
      };
    },
    onRefresh: () => {
      refreshCalls++;
    },
    onCloseDrawer: () => {
      closeCalls++;
    },
    onOpenDrawer: (req) => {
      drawerBody = new FakeNode("div");
      req.render(drawerBody as unknown as HTMLElement);
    },
  });

  const host = new FakeNode("div");
  mountInboxView(host as unknown as HTMLElement, ctx);

  // 1. 原生权限卡行内渲染 3 个直批选项按钮，拒绝按钮含 btn-danger
  const permBtns = host.findAll(
    (n) => n.tagName === "button" && n.attrs["data-card-decision-card"] === "card-perm-1",
  );
  assert.equal(permBtns.length, 3);
  assert.deepEqual(
    permBtns.map((b) => b.attrs["data-card-decision-option"]),
    ["allow_once", "allow_always", "deny"],
  );
  assert.ok((permBtns[2].attrs.class ?? "").includes("btn-danger"));

  // 点击行内「仅允许本次」直调 submitCardDecision 并刷新
  let stopped = false;
  permBtns[0].trigger("click", {
    preventDefault: () => {},
    stopPropagation: () => {
      stopped = true;
    },
  });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(stopped, true);
  assert.equal(submitted.length, 1);
  assert.equal(submitted[0].cardId, "card-perm-1");
  assert.equal(submitted[0].expectedCardRev, 3n);
  assert.equal(submitted[0].decisionOptionId, "allow_once");
  assert.equal(refreshCalls, 1);

  // 2. LOCAL_ONLY 卡片仅保留 CLI 提示与「拒绝」按钮，绝不渲染批准按钮
  const localBtns = host.findAll(
    (n) => n.tagName === "button" && n.attrs["data-card-decision-card"] === "card-local-1",
  );
  assert.equal(localBtns.length, 1);
  assert.equal(localBtns[0].attrs["data-card-decision-option"], "deny");

  // 3. ACCEPT_FEDERATION 卡片回退为独立 TCB 链接，绝不渲染直批按钮
  const fedBtns = host.findAll(
    (n) => n.tagName === "button" && n.attrs["data-card-decision-card"] === "card-fed-1",
  );
  assert.equal(fedBtns.length, 0);
  const fedLinks = host.findAll(
    (n) => n.tagName === "a" && n.attrs["data-tcb-card-id"] === "card-fed-1",
  );
  assert.equal(fedLinks.length, 1);

  // 4. 点开卡片预览抽屉：展示 renderedParams 参数表、折叠未签名附注与直批按钮，点击「始终允许」后提交并关抽屉
  const permRow = host.findAll(
    (n) => n.tagName === "tr" && (n.attrs.class ?? "").includes("cursor-pointer"),
  )[0];
  permRow.trigger("click");
  assert.ok(drawerBody);
  const bodyNode = drawerBody as FakeNode;
  assert.ok(bodyNode.textContent.includes("go test ./..."));
  assert.equal(
    bodyNode.findAll((n) => n.attrs["data-card-unsigned-operator"] === "true").length,
    1,
  );
  const drawerAlwaysBtn = bodyNode.findAll(
    (n) =>
      n.tagName === "button" &&
      n.attrs["data-card-decision-card"] === "card-perm-1" &&
      n.attrs["data-card-decision-option"] === "allow_always",
  )[0];
  assert.ok(drawerAlwaysBtn);
  drawerAlwaysBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(submitted.length, 2);
  assert.equal(submitted[1].decisionOptionId, "allow_always");
  assert.equal(refreshCalls, 2);
  assert.equal(closeCalls, 1);
});

test("严格模式（不含 console_direct_approval）：收件箱、全站组件与 Toast 自动回退 renderTcbSignLink；直批模式下快捷组件支持默认同意/拒绝", async () => {
  installFakeDom();
  const { mountInboxView } = await import("../src/views/inbox");
  const { renderCardApprovalAction } = await import("../src/components/card-approval");
  const { createToastHost } = await import("../src/shell/toasts");

  const nodeItem = create(InboxItemSchema, {
    itemId: "it-node-1",
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    card: create(PendingConfirmationCardSchema, {
      cardId: "card-node-1",
      cardRev: 1n,
      actionType: "approve_node",
      authorityId: "hub-alpha",
      authorityName: "Alpha Hub",
      shortCode: "NODE-4444",
    }),
  });

  // 1. 严格模式：零直批按钮，渲染 TCB 链接
  let strictDrawerBody: FakeNode | null = null;
  const strictCtx = makeTestCtx({
    supportedFeatures: [],
    tcbOrigin: "https://tcb.example",
    inboxItems: [nodeItem],
    onOpenDrawer: (req) => {
      strictDrawerBody = new FakeNode("div");
      req.render(strictDrawerBody as unknown as HTMLElement);
    },
  });
  const strictHost = new FakeNode("div");
  mountInboxView(strictHost as unknown as HTMLElement, strictCtx);
  assert.equal(
    strictHost.findAll((n) => n.attrs["data-card-decision-card"] === "card-node-1").length,
    0,
  );
  assert.equal(
    strictHost.findAll((n) => n.tagName === "a" && n.attrs["data-tcb-card-id"] === "card-node-1")
      .length,
    1,
  );

  // 严格模式打开抽屉同样保持 TCB 链接
  strictHost
    .findAll((n) => n.tagName === "tr" && (n.attrs.class ?? "").includes("cursor-pointer"))[0]
    .trigger("click");
  assert.ok(strictDrawerBody);
  assert.equal(
    (strictDrawerBody as FakeNode).findAll((n) => n.tagName === "a").length,
    1,
  );

  // 2. 直批模式下，即使 inboxItems 暂未包含该卡片，Toast / 全站待签条仍渲染默认「同意/拒绝」并按 expectedCardRev=0n 提交
  const quickCalls: Array<Record<string, unknown>> = [];
  const directCtx = makeTestCtx({
    supportedFeatures: ["console_direct_approval"],
    inboxItems: [],
    onSubmitDecision: async (req) => {
      quickCalls.push(req);
      return {
        cardState: CardState.APPLIED,
        newCardRev: 2n,
        result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
      };
    },
  });
  const toastCtrl = createToastHost({
    getTcbOrigin: () => directCtx.store.get().tcbOrigin,
    getEvidenceLevel: () => undefined,
    onLookupOp: () => {},
    renderCardAction: (cardId, onDone) =>
      renderCardApprovalAction(directCtx, { cardId, label: "前往签字", compact: true, onDone }),
  });
  const notice: ToastNotice = {
    id: "t-1",
    title: "批准接入 · 待批复",
    detail: "卡片 card-quick-1 已创建，可直接点击同意/拒绝批复。",
    tone: "signal",
    cardId: "card-quick-1",
  };
  toastCtrl.push(notice);
  const toastRoot = toastCtrl.element as unknown as FakeNode;
  const quickApproveBtn = toastRoot.findAll(
    (n) =>
      n.tagName === "button" &&
      n.attrs["data-card-decision-card"] === "card-quick-1" &&
      n.attrs["data-card-decision-option"] === "approve",
  )[0];
  assert.ok(quickApproveBtn);
  quickApproveBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(quickCalls.length, 1);
  assert.equal(quickCalls[0].cardId, "card-quick-1");
  assert.equal(quickCalls[0].expectedCardRev, 0n);
  assert.equal(quickCalls[0].decisionOptionId, "approve");
});
