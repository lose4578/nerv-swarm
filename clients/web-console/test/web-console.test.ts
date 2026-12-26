import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentSchema,
  BlindRoundPhase,
  BlockedKind,
  computeActionDigest,
  EmergencyStopResponseSchema,
  GetCapabilitiesResponseSchema,
  GetMeshOverviewResponseSchema,
  GovernedResourceKind,
  InboxItemSchema,
  ListInboxResponseSchema,
  MeshSummaryEventSchema,
  NodeLifecycleState,
  NodeSchema,
  OpResultSchema,
  OutcomeStatus,
  PendingConfirmationCardSchema,
  PermissionOptionSchema,
  PresenceTier,
  PrincipalSchema,
  ProjectSchema,
  ProposalChangeSchema,
  ProposalState,
  RenderedParamLineSchema,
  RoomParticipantSchema,
  RoomRhythm,
  RoomRole,
  RoomStateHeaderSchema,
  RoomSummarySchema,
  SovereignActionClass,
  StopPhase,
  StopTargetOutcomeSchema,
  SwarmSchema,
  SwarmSummarySchema,
  WakePolicy,
  WatchMeshSummaryResponseSchema,
  type WatchMeshSummaryResponse,
} from "@nerv/sdk-ts";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
  TCB_FORBIDDEN_SYMBOLS,
  validateStableTargetScope,
} from "@nerv/ui-core";
import { buildTcbConfirmHref } from "../src/components/primitives";
import { computeReflexArcSpec } from "../src/components/reflex-arc";
import { buildChatRoutePath, mountConsoleApp, resolveTopbarStopScope } from "../src/console-app";
import type { AppContext } from "../src/context";
import { parseRoute } from "../src/shell/router";
import {
  createStopGateModal,
  extractConcreteResumeTargets,
  summarizeStopResponses,
} from "../src/shell/stop-gate";
import { readTcbCardIdFromSearch, renderTcbCardSection } from "../src/tcb-app";
import { mountChatView, resolveChatTarget, resolvePublicChannel } from "../src/views/chat";
import { mountGovernanceView, resolveMyProposalCardId } from "../src/views/governance";
import { openCreateSwarmDrawer } from "../src/views/overview";
import {
  buildBlindRoundOpenSpec,
  buildRoomScopeConfig,
  mountRoomsView,
  openCreateRoomDrawer,
  parseRoomAllowedActions,
} from "../src/views/rooms";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

// 轻量级 Node DOM 桩，验证控制台与 TCB 渲染器零 innerHTML 且严格遵守安全红线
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
  textContent = "";
  placeholder = "";
  style = { setProperty: () => {} };

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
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

  replaceWith(replacement: FakeNode | string) {
    if (!this.parentNode) return;
    const idx = this.parentNode.children.indexOf(this);
    if (idx >= 0) {
      if (replacement instanceof FakeNode) replacement.parentNode = this.parentNode;
      this.parentNode.children[idx] = replacement;
      this.parentNode = null;
    }
  }

  querySelectorAll(selector: string): FakeNode[] {
    if (selector === "[data-tcb-card-id]") {
      return this.findAll((n) => Object.prototype.hasOwnProperty.call(n.attrs, "data-tcb-card-id"));
    }
    return [];
  }

  addEventListener(type: string, fn: (ev?: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  trigger(type: string, ev?: unknown) {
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
    if (this.children.length === 0 && this.textContent) return this.textContent;
    return this.children
      .map((c) => (typeof c === "string" ? c : c.textAll()))
      .join("");
  }
}

function installFakeDocument(initialPath = "/overview"): void {
  const htmlRoot = new FakeNode("html");
  const loc = { origin: "https://console.example", pathname: initialPath, search: "" };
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
    title: "",
    querySelector: () => null,
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeNode("#fragment"),
    activeElement: null,
  };
  (globalThis as unknown as { window: unknown }).window = {
    location: loc,
    history: {
      pushState: (_s: unknown, _t: string, url: string) => updateLoc(url),
      replaceState: (_s: unknown, _t: string, url: string) => updateLoc(url),
    },
    addEventListener: () => {},
    removeEventListener: () => {},
    prompt: () => null,
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };
}

test("TCB 静态源码与构建产物零偏好/零展示元数据/零内联 style / 物理同级隔离断言", () => {
  const stripComments = (src: string) =>
    src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");

  for (const rel of ["src/tcb-app.ts", "src/dom.ts", "static/tcb-confirm.html"]) {
    const raw = fs.readFileSync(path.join(rootDir, rel), "utf8");
    const code = rel.endsWith(".html") ? raw : stripComments(raw);
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(code.includes(sym), false, `${rel} 严禁出现 ${sym}`);
    }
  }

  // tcb-app.ts 必须仅从 @nerv/ui-core/tcb 独立子路径导入
  const tcbSrc = stripComments(fs.readFileSync(path.join(rootDir, "src/tcb-app.ts"), "utf8"));
  assert.ok(tcbSrc.includes('"@nerv/ui-core/tcb"'), "src/tcb-app.ts 必须导入 @nerv/ui-core/tcb");
  assert.equal(tcbSrc.includes('"@nerv/ui-core"'), false, "src/tcb-app.ts 严禁导入主控台 @nerv/ui-core 入口");

  // 严格 CSP 与零内联脚本
  for (const htmlRel of ["static/tcb-confirm.html", "static/index.html"]) {
    const html = fs.readFileSync(path.join(rootDir, htmlRel), "utf8");
    assert.ok(html.includes("default-src 'self'"), `${htmlRel} 必须声明 default-src 'self'`);
    assert.ok(html.includes("script-src 'self'"), `${htmlRel} 必须声明 script-src 'self'`);
    assert.ok(html.includes("style-src 'self'"), `${htmlRel} 必须声明 style-src 'self'`);
    assert.ok(!html.includes("unsafe-inline"), `${htmlRel} 严禁 unsafe-inline`);
    assert.ok(!html.includes("unsafe-eval"), `${htmlRel} 严禁 unsafe-eval`);
    assert.ok(!/<script(?![^>]*\bsrc=)[^>]*>/i.test(html), `${htmlRel} 严禁内联 <script>`);
  }
  const tcbStaticHtml = fs.readFileSync(path.join(rootDir, "static/tcb-confirm.html"), "utf8");
  assert.ok(tcbStaticHtml.includes('src="/tcb/assets/tcb.js"'), "TCB 页必须引用 /tcb/assets/tcb.js");
  assert.ok(tcbStaticHtml.includes('href="/tcb/assets/tcb.css"'), "TCB 页必须引用 /tcb/assets/tcb.css");
  assert.equal(
    /(?:src|href)=["']\/assets\//.test(tcbStaticHtml),
    false,
    "TCB 页严禁回落引用普通 /assets/ 路径",
  );

  // 对 dist/console（WebDistDir）与 dist/tcb（TCBDistDir）物理同级产物进行完整校验
  const distDir = path.join(rootDir, "dist");
  if (fs.existsSync(distDir)) {
    const expectedFiles = [
      "console/index.html",
      "console/assets/app.js",
      "console/assets/tokens.css",
      "console/assets/styles.css",
      "console/assets/favicon/idle.svg",
      "console/assets/favicon/waiting.svg",
      "console/assets/favicon/stop.svg",
      "console/assets/favicon/stale.svg",
      "tcb/confirm/index.html",
      "tcb/assets/tcb.js",
      "tcb/assets/tcb.css",
    ];
    for (const rel of expectedFiles) {
      const full = path.join(distDir, rel);
      assert.ok(fs.existsSync(full), `构建产物缺失：${rel}`);
      assert.ok(fs.statSync(full).size > 0, `构建产物为空：${rel}`);
    }
    assert.equal(
      fs.existsSync(path.join(distDir, "console/assets/tcb.js")),
      false,
      "主控制台 dist/console/assets/ 严禁残留 tcb.js",
    );
    const tcbBundle = fs.readFileSync(path.join(distDir, "tcb/assets/tcb.js"), "utf8");
    const tcbCss = fs.readFileSync(path.join(distDir, "tcb/assets/tcb.css"), "utf8");
    for (const sym of [...TCB_FORBIDDEN_SYMBOLS, "tokens.css", "data-theme", "localStorage"]) {
      assert.equal(tcbBundle.includes(sym), false, `dist/tcb/assets/tcb.js 严禁包含 ${sym}`);
      assert.equal(tcbCss.includes(sym), false, `dist/tcb/assets/tcb.css 严禁包含 ${sym}`);
    }
    // 主控制台反向安全扫描（严禁 DOM 注入与签字/认证器 API）
    const appBundle = fs.readFileSync(path.join(distDir, "console/assets/app.js"), "utf8");
    for (const forbidden of [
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
      assert.equal(appBundle.includes(forbidden), false, `主控制台 app.js 严禁包含 ${forbidden}`);
    }
    const builtTokens = fs.readFileSync(path.join(distDir, "console/assets/tokens.css"), "utf8");
    assert.ok(
      builtTokens.includes("@media (prefers-color-scheme: light)"),
      "构建后的 tokens.css 必须自动展开系统浅色媒体查询",
    );
  }
});

test("TCB 运行时渲染：跨 Owner 禁 SESSION_ONLY、展示原十六进制 digest、多选项不预选、本地标红 LOCAL_TRUST_ONLY", async () => {
  installFakeDocument();
  const encoder = new TextEncoder();
  const nonce = encoder.encode("nonce-tcb-1");
  const expiresSec = 1700000000n;
  const digest = await computeActionDigest(
    "accept_federation",
    encoder.encode("peer=owner-bob"),
    1n,
    3n,
    nonce,
    expiresSec * 1_000_000_000n,
  );

  // 场景 1：跨 Owner 动作（即使后端误传 SESSION_ONLY 也严禁出现降级按钮）
  const crossCard = create(PendingConfirmationCardSchema, {
    cardId: "card-fed-1",
    cardRev: 2n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
    ownerId: "owner-alice",
    authorityId: "hub-alice",
    authorityName: "Alice Hub",
    actionType: "accept_federation",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 3n,
    nonce,
    requiredPresence: PresenceTier.SESSION_ONLY,
    renderedParams: [
      create(RenderedParamLineSchema, {
        label: "对端指纹",
        oldValue: "无",
        newValue: "sha256:abcd",
        critical: true,
      }),
    ],
    operatorSummaryUnsigned: "未签名总管附注：请核对指纹",
    requiredSigners: ["owner-alice", "owner-bob"],
    expiresAt: create(TimestampSchema, { seconds: expiresSec, nanos: 0 }),
  });

  const host1 = new FakeNode("div");
  const view1 = renderTcbCardSection(
    host1 as unknown as HTMLElement,
    crossCard,
    "https://hub.example.ts.net",
    {
      onSignVerified: async () => {},
      onSignSessionOnly: async () => {},
    },
  );
  assert.equal(view1.crossOwner, true);
  assert.equal(view1.allowSessionOnly, false);
  assert.equal(host1.findAll((n) => n.attrs["data-tcb-action"] === "session-only").length, 0);
  assert.equal(host1.findAll((n) => n.attrs["data-tcb-banner"] === "LOCAL_TRUST_ONLY").length, 0);
  assert.equal(
    host1.findAll((n) => n.attrs["data-tcb-field"] === "action-digest")[0]?.textAll(),
    view1.actionDigestHex,
  );
  const details = host1.findAll((n) => n.tagName === "details");
  assert.equal(details.length, 1);
  assert.ok(details[0].textAll().includes("未参与签名"));

  // 场景 2：多选项原生权限卡绝不预选首项，未显式选择前签字按钮必须保持 disabled
  const multiOptCard = create(PendingConfirmationCardSchema, {
    ...crossCard,
    cardId: "card-perm-1",
    sovereignClass: SovereignActionClass.PERSISTENT_NATIVE_PERMISSION,
    requiredSigners: ["owner-alice"],
    requiredPresence: PresenceTier.VERIFIED,
    options: [
      create(PermissionOptionSchema, {
        optionId: "allow_always",
        label: "永久允许",
        requiresSovereignSignoff: true,
      }),
      create(PermissionOptionSchema, {
        optionId: "deny",
        label: "拒绝",
        requiresSovereignSignoff: false,
      }),
    ],
  });
  const hostOpt = new FakeNode("div");
  renderTcbCardSection(
    hostOpt as unknown as HTMLElement,
    multiOptCard,
    "https://hub.example.ts.net",
    {
      onSignVerified: async () => {},
      onSignSessionOnly: async () => {},
    },
  );
  const sel = hostOpt.findAll((n) => n.attrs["data-tcb-option-select"] === "true")[0];
  const verifyBtn = hostOpt.findAll((n) => n.attrs["data-tcb-action"] === "verified-webauthn")[0];
  assert.ok(sel, "必须渲染选项下拉框");
  assert.equal(verifyBtn.disabled, true, "未显式选择决策选项前必须禁用签字按钮");
  const firstOpt = sel.children[0] as FakeNode;
  assert.equal(firstOpt.attrs.value, "");
  assert.equal(firstOpt.disabled, true);
  sel.value = "deny";
  sel.trigger("change");
  assert.equal(verifyBtn.disabled, false, "显式选择决策选项后应解锁签字按钮");

  // 场景 3：本机 http://localhost 同主权 SESSION_ONLY 必须挂出 LOCAL_TRUST_ONLY 红标
  const localCard = create(PendingConfirmationCardSchema, {
    ...crossCard,
    cardId: "card-local-1",
    sovereignClass: SovereignActionClass.APPROVE_NODE,
    requiredSigners: ["owner-alice"],
    localTrustOnly: true,
  });
  const host2 = new FakeNode("div");
  const view2 = renderTcbCardSection(
    host2 as unknown as HTMLElement,
    localCard,
    "http://localhost:8080",
    {
      onSignVerified: async () => {},
      onSignSessionOnly: async () => {},
    },
  );
  assert.equal(view2.localTrustOnly, true);
  assert.equal(view2.allowSessionOnly, true);
  assert.equal(host2.findAll((n) => n.attrs["data-tcb-banner"] === "LOCAL_TRUST_ONLY").length, 1);
  assert.equal(host2.findAll((n) => n.attrs["data-tcb-action"] === "session-only").length, 1);
});

test("反射弧 9 态优先级与 G-28 TCB 独立 Origin 链接构造", () => {
  const base = { ...createInitialConsoleState("dark"), connection: "live" as const };
  assert.equal(base.stopPhase, StopPhase.RUNNING);
  assert.equal(computeReflexArcSpec(base).mode, "idle");
  assert.equal(computeReflexArcSpec(base).favicon, "idle");

  const wait1 = { ...base, dashboard: { ...base.dashboard, pendingCardsTotal: 1 } };
  assert.equal(computeReflexArcSpec(wait1).mode, "waiting_one");
  assert.equal(computeReflexArcSpec(wait1).dashArray, "300 60");
  assert.equal(computeReflexArcSpec(wait1).dashOffset, 0);

  const wait3 = { ...base, dashboard: { ...base.dashboard, pendingCardsTotal: 3 } };
  assert.equal(computeReflexArcSpec(wait3).mode, "waiting_multi");
  assert.equal(computeReflexArcSpec(wait3).favicon, "waiting");

  const stale = { ...wait3, connection: "disconnected" as const };
  assert.equal(computeReflexArcSpec(stale).mode, "stale");
  assert.equal(computeReflexArcSpec(stale).favicon, "stale");

  // 急停优先级最高，压过断流与等待
  const stopped = { ...stale, stopPhase: StopPhase.STOPPED, stopEpoch: 4n };
  assert.equal(computeReflexArcSpec(stopped).mode, "stopped");
  assert.equal(computeReflexArcSpec(stopped).favicon, "stop");
  assert.equal(computeReflexArcSpec(stopped).showStopSquare, true);

  // G-28 独立 Origin 构造（仅放行 http/https；为空或非法时 fail-closed 返回 null）
  assert.equal(
    buildTcbConfirmHref("card-1", "http://127.0.0.1:7421/"),
    "http://127.0.0.1:7421/tcb/confirm?card_id=card-1",
  );
  assert.equal(buildTcbConfirmHref("card-1", "javascript:alert(1)"), null);
  assert.equal(buildTcbConfirmHref("card-1", ""), null);
  assert.equal(buildTcbConfirmHref("card-1", undefined), null);
});

test("SPA 路由解析与顶栏作用域解析覆盖全部 7 大工作区", () => {
  assert.equal(parseRoute("/").section, "overview");
  assert.equal(parseRoute("/chat/sw_alpha").param, "sw_alpha");
  const dm = parseRoute("/chat/sw_alpha/dm/architect");
  assert.equal(dm.section, "chat");
  assert.equal(dm.param, "sw_alpha");
  assert.equal(dm.subParam, "architect");
  assert.equal(parseRoute("/agents/ag-1").param, "ag-1");
  assert.equal(parseRoute("/rooms/room%3A%2F%2Fhub-a%2Frm-1%2F1").param, "room://hub-a/rm-1/1");
  assert.equal(parseRoute("/forums/project/proj-nerv", "?q=检索").subParam, "proj-nerv");
  assert.equal(parseRoute("/forums/project/proj-nerv", "?q=检索").query.get("q"), "检索");
  assert.equal(parseRoute("/forums/global").param, "global");
  assert.equal(parseRoute("/nodes/cs8000d", "?view=matrix").param, "cs8000d");
  assert.equal(parseRoute("/inbox").section, "inbox");
  assert.equal(parseRoute("/governance/peers").param, "peers");

  assert.equal(buildChatRoutePath("sw-2"), "/chat/sw-2");
  assert.equal(buildChatRoutePath("sw-2", "bob"), "/chat/sw-2/dm/bob");
  assert.deepEqual(resolveTopbarStopScope(parseRoute("/chat/sw-1"), "sw-2"), {
    kind: "swarm",
    targetId: "sw-2",
  });
  assert.equal(resolvePublicChannel("dm.v2.aaa_bbb"), "main");
  assert.equal(resolvePublicChannel("arch"), "arch");
});

test("核心行为契约：急停诚实统计、私信禁回退公开、提案卡精确匹配、TCB URL 白名单与会议室规则", () => {
  // 1. 急停诚实统计：UNKNOWN 与空目标绝不误报 STOPPED；绝不生成空目标 Resume
  const unknownResp = create(EmergencyStopResponseSchema, {
    overallPhase: StopPhase.UNKNOWN,
    stopEpoch: 7n,
  });
  const s1 = summarizeStopResponses(1, [unknownResp]);
  assert.equal(s1.unknown, 1);
  assert.equal(s1.confirmed, 0);
  assert.equal(s1.overallPhase, StopPhase.UNKNOWN);
  assert.deepEqual(extractConcreteResumeTargets("global", "", [unknownResp]), []);

  const emptyStopped = create(EmergencyStopResponseSchema, {
    overallPhase: StopPhase.STOPPED,
    stopEpoch: 3n,
    targets: [],
  });
  const s2 = summarizeStopResponses(1, [emptyStopped]);
  assert.equal(s2.emptyTargets, true);
  assert.equal(s2.unknown, 1);
  assert.equal(s2.overallPhase, StopPhase.UNKNOWN);

  const multiEpochResp = create(EmergencyStopResponseSchema, {
    overallPhase: StopPhase.STOPPED,
    stopEpoch: 7n,
    targets: [
      create(StopTargetOutcomeSchema, {
        targetId: "node-a",
        phase: StopPhase.STOPPED,
        stopEpoch: 7n,
        targetKind: "node",
      }),
      create(StopTargetOutcomeSchema, {
        targetId: "node-b",
        phase: StopPhase.STOPPED,
        stopEpoch: 2n,
        targetKind: "node",
      }),
      create(StopTargetOutcomeSchema, {
        targetId: "agent_s1",
        phase: StopPhase.STOPPED,
        stopEpoch: 1n,
        targetKind: "agent",
      }),
    ],
  });
  const s3 = summarizeStopResponses(1, [multiEpochResp]);
  assert.equal(s3.confirmed, 3);
  assert.equal(s3.unknown, 0);
  assert.equal(s3.overallPhase, StopPhase.STOPPED);
  assert.deepEqual(extractConcreteResumeTargets("global", "", [multiEpochResp]), [
    { kind: "node", targetId: "node-a", stopEpoch: 7n },
    { kind: "node", targetId: "node-b", stopEpoch: 2n },
    { kind: "agent", targetId: "agent_s1", stopEpoch: 1n },
  ]);

  // 2. 私信未选收件人严禁回落 "main"，已选收件人编码为 dm.v2.<hex1>_<hex2>
  const dmBlocked = resolveChatTarget({
    mode: "dm",
    activeChannel: "main",
    dmPeer: "",
    mySubjectId: "human:alice_1",
  });
  assert.equal(dmBlocked.blocked, true);
  assert.equal(dmBlocked.tailChannel, "");

  const dmOk = resolveChatTarget({
    mode: "dm",
    activeChannel: "main",
    dmPeer: "human:bob",
    mySubjectId: "human:alice_1",
  });
  assert.equal(dmOk.blocked, false);
  assert.equal(dmOk.tailChannel, "dm.v2.68756d616e3a616c6963655f31_68756d616e3a626f62");

  // 3. 提案签署入口严格仅匹配当前 changeId
  const map = { chg_A: "card_A" };
  assert.equal(resolveMyProposalCardId("chg_A", map), "card_A");
  assert.equal(resolveMyProposalCardId("chg_B", map), undefined);
  assert.equal(resolveMyProposalCardId("toString", map), undefined);

  // 4. TCB URL 严格仅读 card_id，忽略 short_code
  assert.equal(readTcbCardIdFromSearch("?short_code=ABCD-1234"), "");
  assert.equal(readTcbCardIdFromSearch("?card_id=card-42&short_code=ABCD-1234"), "card-42");

  // 5. 会议室默认盲评建房 ALL_MEMBERS、开轮带真实 voters 与后端 allowed_actions 匹配
  const participants = [
    create(RoomParticipantSchema, { participantId: "alice", role: RoomRole.MODERATOR }),
    create(RoomParticipantSchema, { participantId: "bob", role: RoomRole.VOTER }),
    create(RoomParticipantSchema, { participantId: "carol", role: RoomRole.OBSERVER }),
  ];
  const blindCfg = buildRoomScopeConfig({
    preset: "room_blind_round",
    scopeId: "rm-1",
    participants,
    topic: "t",
  });
  assert.equal(blindCfg.wakePolicy, WakePolicy.ALL_MEMBERS);
  assert.equal(blindCfg.escrowEnabled, true);

  const openSpec = buildBlindRoundOpenSpec({ round: 2, participants, minQuorum: 2, nowSec: 1000 });
  assert.deepEqual(openSpec.voters, ["alice", "bob"]);
  assert.equal(openSpec.minQuorum, 2);

  const blindPerms = parseRoomAllowedActions(["commit_entry", "reveal", "void_round"], true, false);
  assert.equal(blindPerms.commitEntry, true);
  assert.equal(blindPerms.reveal, true);
  assert.equal(blindPerms.voidRound, true);

  const freePerms = parseRoomAllowedActions(["post_message"], false, false);
  assert.equal(freePerms.postMessage, true);

  const observerPerms = parseRoomAllowedActions([], true, false);
  assert.equal(observerPerms.commitEntry, false);
  assert.equal(observerPerms.reveal, false);
  assert.equal(observerPerms.postMessage, false);
});

test("核心工作区 DOM 实测：治理提案、会议室、对话/私信、论坛稳定 OpKey 与 TCB 链接热更新", async () => {
  installFakeDocument();

  const store = createStore({
    ...createInitialConsoleState("dark"),
    tcbOrigin: "https://tcb.example",
    proposals: [
      create(ProposalChangeSchema, {
        changeId: "chg_A",
        resourceKind: GovernedResourceKind.SWARM_BRIEF,
        resourceKey: "sw-1",
        state: ProposalState.PROPOSED,
        requiredSigners: ["alice"],
      }),
      create(ProposalChangeSchema, {
        changeId: "chg_B",
        resourceKind: GovernedResourceKind.SWARM_BRIEF,
        resourceKey: "sw-2",
        state: ProposalState.PROPOSED,
        requiredSigners: ["alice", "bob"],
      }),
    ],
    proposalCardIds: { chg_A: "card_A" },
    dashboard: {
      ...createInitialConsoleState("dark").dashboard,
      inboxItems: [
        create(InboxItemSchema, {
          itemId: "it-a",
          kind: BlockedKind.SOVEREIGN_SIGNOFF,
          card: create(PendingConfirmationCardSchema, {
            cardId: "card_A",
            actionType: "sign_proposal",
          }),
        }),
      ],
    },
  });

  const makeMockCtx = (overrides?: Partial<AppContext>): AppContext =>
    ({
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
        createOpKey({ issuer: "hub-a", subjectId: "alice", targetScope: scope, opId }),
      executeOp: async () => undefined,
      lookupOp: async () => undefined,
      resolveRefCached: async () => ({}) as never,
      setTheme: async () => {},
      toggleRail: async () => {},
      setDrawerWidth: () => {},
      refreshAll: async () => {},
      dispose: () => {},
      clients: {
        collab: {
          getRoom: async () => ({}),
          readMessages: async () => ({ messages: [] }),
        },
        stream: {
          tailScope: async function* () {},
        },
      } as never,
      v1alpha1: {} as never,
      ...overrides,
    }) as AppContext;

  // 1. 提案表不串卡，无本人卡行严格只读
  const govHost = new FakeNode("div");
  mountGovernanceView(govHost as unknown as HTMLElement, makeMockCtx(), "proposals");
  const signLinks = govHost.findAll((n) => n.tagName === "a" && (n.attrs.href || "").includes("/tcb/confirm"));
  assert.equal(signLinks.length, 1);
  assert.equal(signLinks[0]?.attrs.href, "https://tcb.example/tcb/confirm?card_id=card_A");
  assert.equal(govHost.findAll((n) => n.attrs["data-proposal-readonly"] === "true").length, 1);
  assert.equal(govHost.findAll((n) => n.tagName === "button" && n.textAll() === "撤回").length, 1);

  // 2. 新建提案严格使用服务端 myCardId（不取 openedCardIds[0]）
  let propDrawerHost: FakeNode | null = null;
  const propCtx = makeMockCtx({
    openDrawer: (req) => {
      propDrawerHost = new FakeNode("div");
      req.render(propDrawerHost as unknown as HTMLElement);
    },
    executeOp: async (_l, _k, call) => call(),
    clients: {
      federation: {
        propose: async () => ({
          openedCardIds: ["card_prop_chg1_0", "card_prop_chg1_1"],
          myCardId: "card_prop_chg1_1",
        }),
      },
    } as never,
  });
  const govHost2 = new FakeNode("div");
  mountGovernanceView(govHost2 as unknown as HTMLElement, propCtx, "proposals");
  govHost2.findAll((n) => n.tagName === "button" && n.textAll().includes("发起多签提案"))[0].trigger("click");
  assert.ok(propDrawerHost);
  (propDrawerHost as FakeNode).findAll((n) => n.tagName === "form")[0].trigger("submit", { preventDefault: () => {} });
  await new Promise((r) => setTimeout(r, 10));
  const drawerLinks = (propDrawerHost as FakeNode).findAll(
    (n) => n.tagName === "a" && (n.attrs.href || "").includes("/tcb/confirm"),
  );
  assert.equal(drawerLinks.length, 1);
  assert.equal(drawerLinks[0]?.attrs.href, "https://tcb.example/tcb/confirm?card_id=card_prop_chg1_1");

  // 3. 会议室（盲评与自由发言）按后端 allowed_actions 渲染
  const blindRoom = create(RoomSummarySchema, {
    roomScopeRef: "room://hub/rm-blind/1",
    config: buildRoomScopeConfig({
      preset: "room_blind_round",
      scopeId: "rm-blind",
      participants: [
        create(RoomParticipantSchema, { participantId: "alice", role: RoomRole.MODERATOR }),
        create(RoomParticipantSchema, { participantId: "bob", role: RoomRole.VOTER }),
      ],
      topic: "盲评议题",
    }),
    state: create(RoomStateHeaderSchema, {
      rhythm: RoomRhythm.BLIND_ROUND,
      round: 1,
      phase: BlindRoundPhase.COMMITTING,
      voterCount: 2,
      minQuorum: 2,
      myRole: RoomRole.MODERATOR,
      allowedActions: ["commit_entry", "reveal", "void_round"],
    }),
  });
  const roomHost1 = new FakeNode("div");
  const h1 = mountRoomsView(
    roomHost1 as unknown as HTMLElement,
    makeMockCtx({
      clients: {
        collab: { getRoom: async () => ({ room: blindRoom }), readMessages: async () => ({ messages: [] }) },
        stream: { tailScope: async function* () {} },
      } as never,
    }),
    "room://hub/rm-blind/1",
  );
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(roomHost1.findAll((n) => n.attrs["data-room-composer"] === "commit_entry").length, 1);
  assert.equal(roomHost1.findAll((n) => n.attrs["data-room-action"] === "reveal").length, 1);
  assert.equal(roomHost1.findAll((n) => n.attrs["data-room-action"] === "void_round").length, 1);
  h1.destroy();

  // 4. 对话视图：稳定 OpKey 发信 + DM 页签不预选 members[0] 且禁止发往公开频道
  const chatStore = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-a",
    principal: create(PrincipalSchema, { subjectId: "human:alice_1", ownerId: "owner-alice" }),
    swarms: [create(SwarmSchema, { swarmId: "sw-cold-1" })],
  });
  let tailCalls: string[] = [];
  let postScopes: string[] = [];
  let dmSendCalls = 0;
  const chatCtx = makeMockCtx({
    store: chatStore,
    executeOp: async (_label, _opKey, call) => call(),
    clients: {
      swarm: {
        getSwarmSnapshot: async () => ({
          agents: [create(AgentSchema, { agentId: "agent-first", name: "first", role: "worker" })],
        }),
      },
      collab: {
        listChannels: async () => ({ channels: [] }),
        readMessages: async () => ({ messages: [] }),
        readDirectMessages: async () => ({ messages: [] }),
        sendDirectMessage: async () => {
          dmSendCalls += 1;
          return {};
        },
        postMessage: async (req: { opKey?: { targetScope?: string } }) => {
          postScopes.push(req.opKey?.targetScope ?? "");
          return {};
        },
      },
      stream: {
        tailScope: async function* (req: { channel: string }) {
          tailCalls.push(req.channel);
        },
        updateDraft: async () => ({}),
      },
    } as never,
  });
  const chatHost = new FakeNode("div");
  const chatHandle = mountChatView(chatHost as unknown as HTMLElement, chatCtx);
  await new Promise((r) => setTimeout(r, 10));

  const taMain = chatHost.findAll((n) => n.tagName === "textarea")[0];
  const sendBtnMain = chatHost.findAll((n) => n.tagName === "button" && n.textAll().includes("发送"))[0];
  taMain.value = "hello stable opkey";
  sendBtnMain.trigger("click");
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(postScopes, ["hub-a/swarm/sw-cold-1"]);
  validateStableTargetScope(postScopes[0]);

  tailCalls = [];
  postScopes = [];
  chatHost.findAll((n) => n.tagName === "button" && n.textAll() === "私信")[0].trigger("click");
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(tailCalls, []);
  assert.equal(taMain.disabled, true);
  assert.equal(sendBtnMain.disabled, true);
  taMain.value = "secret";
  sendBtnMain.trigger("click");
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(postScopes.length, 0);
  assert.equal(dmSendCalls, 0);
  chatHandle.destroy();

  // 5. 建房 quorum 传递 + ControlRoom 稳定 OpKey
  let roomDrawerHost: FakeNode | null = null;
  let capturedOpenRoundQuorum = 0;
  let capturedControlScope = "";
  const createdRoomRef = "room://hub-a/rm-q3/1";
  const roomQ3Ctx = makeMockCtx({
    store: createStore({
      ...createInitialConsoleState("dark"),
      principal: create(PrincipalSchema, { subjectId: "alice", ownerId: "owner-alice" }),
    }),
    openDrawer: (req) => {
      roomDrawerHost = new FakeNode("div");
      req.render(roomDrawerHost as unknown as HTMLElement);
    },
    executeOp: async (_l, _k, call) => call(),
    clients: {
      collab: {
        createRoom: async () => ({ roomScopeRef: createdRoomRef }),
        getRoom: async () => ({
          room: create(RoomSummarySchema, {
            roomScopeRef: createdRoomRef,
            config: buildRoomScopeConfig({
              preset: "room_blind_round",
              scopeId: "rm-q3",
              participants: [
                create(RoomParticipantSchema, { participantId: "alice", role: RoomRole.MODERATOR }),
                create(RoomParticipantSchema, { participantId: "bob", role: RoomRole.VOTER }),
                create(RoomParticipantSchema, { participantId: "carol", role: RoomRole.VOTER }),
              ],
              topic: "quorum-3",
            }),
            state: create(RoomStateHeaderSchema, {
              rhythm: RoomRhythm.BLIND_ROUND,
              round: 0,
              phase: BlindRoundPhase.OPEN,
              myRole: RoomRole.MODERATOR,
              allowedActions: ["open_round"],
            }),
          }),
        }),
        readMessages: async () => ({ messages: [] }),
        controlRoom: async (req: { opKey?: { targetScope?: string }; roundSpec?: { minQuorum?: number } }) => {
          capturedControlScope = req.opKey?.targetScope ?? "";
          capturedOpenRoundQuorum = req.roundSpec?.minQuorum ?? 0;
          return {};
        },
      },
      stream: { tailScope: async function* () {} },
    } as never,
  });
  openCreateRoomDrawer(roomQ3Ctx);
  assert.ok(roomDrawerHost);
  (roomDrawerHost as FakeNode).findAll((n) => n.attrs.type === "number")[0].value = "3";
  (roomDrawerHost as FakeNode).findAll((n) => n.tagName === "form")[0].trigger("submit", { preventDefault: () => {} });
  await new Promise((r) => setTimeout(r, 10));
  const roomQ3Host = new FakeNode("div");
  const hQ3 = mountRoomsView(roomQ3Host as unknown as HTMLElement, roomQ3Ctx, createdRoomRef);
  await new Promise((r) => setTimeout(r, 10));
  roomQ3Host.findAll((n) => n.attrs["data-room-action"] === "open_round")[0].trigger("click");
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(capturedOpenRoundQuorum, 3);
  assert.equal(capturedControlScope, "hub-a/room/rm-q3");
  hQ3.destroy();

  // 6. CreateProject 被拒时中止下游 StartSwarm
  let startSwarmCalls = 0;
  let drawerFormHost: FakeNode | null = null;
  const ovCtx = makeMockCtx({
    store: createStore(createInitialConsoleState("dark")),
    openDrawer: (req) => {
      drawerFormHost = new FakeNode("div");
      req.render(drawerFormHost as unknown as HTMLElement);
    },
    executeOp: async (_label, _opKey, call) => call(),
    clients: {
      swarm: {
        createProject: async () => ({
          result: create(OpResultSchema, { status: OutcomeStatus.REJECTED, reason: "quota exceeded" }),
        }),
        startSwarm: async () => {
          startSwarmCalls += 1;
          return {};
        },
      },
    } as never,
  });
  openCreateSwarmDrawer(ovCtx);
  assert.ok(drawerFormHost);
  (drawerFormHost as FakeNode).findAll((n) => n.tagName === "form")[0].trigger("submit", { preventDefault: () => {} });
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(startSwarmCalls, 0);

  // 7. 已打开收件箱卡片抽屉在 tcb_origin 清空时移除旧 TCB 链接并回落 CLI
  const { mountInboxView } = await import("../src/views/inbox");
  const inboxStore = createStore({
    ...createInitialConsoleState("dark"),
    tcbOrigin: "https://tcb.example",
    dashboard: {
      ...createInitialConsoleState("dark").dashboard,
      pendingCardsTotal: 1,
      inboxItems: [
        create(InboxItemSchema, {
          itemId: "it-card-open",
          kind: BlockedKind.SOVEREIGN_SIGNOFF,
          card: create(PendingConfirmationCardSchema, {
            cardId: "card-open-1",
            actionType: "approve_node",
            authorityId: "hub-a",
            authorityName: "Hub A",
            shortCode: "ABCD-1234",
          }),
        }),
      ],
    },
  });
  let openDrawerBody: FakeNode | null = null;
  let openDrawerRefresh: ((b: HTMLElement) => void) | undefined;
  const inboxHost = new FakeNode("div");
  mountInboxView(
    inboxHost as unknown as HTMLElement,
    makeMockCtx({
      store: inboxStore,
      openDrawer: (req) => {
        openDrawerBody = new FakeNode("div");
        req.render(openDrawerBody as unknown as HTMLElement);
        openDrawerRefresh = req.onStoreUpdate;
      },
    }),
  );
  inboxHost.findAll((n) => n.tagName === "tr" && (n.attrs.class || "").includes("cursor-pointer"))[0].trigger("click");
  assert.ok(openDrawerBody && openDrawerRefresh);
  assert.equal((openDrawerBody as FakeNode).findAll((n) => n.tagName === "a").length, 1);
  inboxStore.update((prev) => ({ ...prev, tcbOrigin: "" }));
  openDrawerRefresh!(openDrawerBody as unknown as HTMLElement);
  assert.equal((openDrawerBody as FakeNode).findAll((n) => n.tagName === "a").length, 0);
  assert.equal((openDrawerBody as FakeNode).findAll((n) => n.attrs["data-tcb-fallback"] === "cli").length, 1);

  // 8. 全局与项目论坛发帖使用稳定 target_scope
  const { mountForumsView } = await import("../src/views/forums");
  const forumScopes: string[] = [];
  let forumDrawerHost: FakeNode | null = null;
  const forumStore = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-a",
    projects: [create(ProjectSchema, { projectId: "proj-core", name: "Core" })],
  });
  for (const mode of ["global", "project"] as const) {
    const fHost = new FakeNode("div");
    mountForumsView(
      fHost as unknown as HTMLElement,
      makeMockCtx({
        store: forumStore,
        openDrawer: (req) => {
          forumDrawerHost = new FakeNode("div");
          req.render(forumDrawerHost as unknown as HTMLElement);
        },
        executeOp: async (_l, _k, call) => call(),
        clients: {
          collab: {
            browseForum: async () => ({ posts: [] }),
            postMessage: async (req: { opKey?: { targetScope?: string } }) => {
              forumScopes.push(req.opKey?.targetScope ?? "");
              return {};
            },
          },
        } as never,
        v1alpha1: {
          globalForum: {
            browseGlobalForum: async () => ({ posts: [] }),
            postGlobalForum: async (req: { opKey?: { targetScope?: string } }) => {
              forumScopes.push(req.opKey?.targetScope ?? "");
              return {};
            },
          },
        } as never,
      }),
      mode,
      "proj-core",
    );
    fHost.findAll((n) => n.tagName === "button" && n.textAll().includes("发帖"))[0].trigger("click");
    assert.ok(forumDrawerHost);
    (forumDrawerHost as FakeNode).findAll((n) => n.tagName === "form")[0].trigger("submit", { preventDefault: () => {} });
    await new Promise((r) => setTimeout(r, 10));
  }
  assert.deepEqual(forumScopes, ["hub-a/forum_global/global", "hub-a/forum_project/proj-core"]);
  for (const sc of forumScopes) validateStableTargetScope(sc);
});

test("急停门核心交互：STOP / Resume 闭环、出错可重试、L1 stop_state:* 实时同步与断流重连刷新", async () => {
  installFakeDocument("/overview");

  // 1. 急停门 STOP → Resume 完整闭环（含出错后可直接重试）
  const stopStore = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-a",
    supportedFeatures: ["emergency_stop_all_owned"],
    principal: create(PrincipalSchema, { subjectId: "alice", ownerId: "owner-alice" }),
    nodes: [create(NodeSchema, { nodeId: "node-a", ownerId: "owner-alice", state: NodeLifecycleState.ACTIVE })],
  });
  const stopOpIds: string[] = [];
  const resumeReqs: Array<{ nodeId?: string; expectedStopEpoch?: bigint }> = [];
  let resumeAttempts = 0;

  const stopCtx = {
    origin: "https://console.example",
    clientId: "web-stop-test",
    store: stopStore,
    ledger: new OpLedger(),
    navigate: () => {},
    openDrawer: () => {},
    closeDrawer: () => {},
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: () => {},
    makeOpKey: (scope: string, opId?: string) =>
      createOpKey({ issuer: "hub-a", subjectId: "alice", targetScope: scope, opId }),
    executeOp: async <T extends { result?: unknown; pendingCardId?: string }>(
      _label: string,
      opKey: { opId: string },
      call: () => Promise<T>,
    ): Promise<T | undefined> => {
      try {
        return await call();
      } catch {
        return undefined;
      }
    },
    lookupOp: async () => undefined,
    resolveRefCached: async () => ({}) as never,
    setTheme: async () => {},
    toggleRail: async () => {},
    setDrawerWidth: () => {},
    refreshAll: async () => {},
    dispose: () => {},
    clients: {
      swarm: {
        emergencyStop: async (req: { opKey?: { opId?: string } }) => {
          stopOpIds.push(req.opKey?.opId ?? "");
          return create(EmergencyStopResponseSchema, {
            overallPhase: StopPhase.STOPPED,
            stopEpoch: 2n,
            targets: [
              create(StopTargetOutcomeSchema, {
                targetId: "node-a",
                targetKind: "node",
                phase: StopPhase.STOPPED,
                stopEpoch: 2n,
              }),
            ],
          });
        },
        resumeAfterStop: async (req: { nodeId?: string; expectedStopEpoch?: bigint }) => {
          resumeAttempts += 1;
          resumeReqs.push({ nodeId: req.nodeId, expectedStopEpoch: req.expectedStopEpoch });
          if (resumeAttempts === 1) {
            return {
              overallPhase: StopPhase.UNKNOWN,
              result: create(OpResultSchema, { status: OutcomeStatus.UNKNOWN, reason: "temporary timeout" }),
            };
          }
          return {
            overallPhase: StopPhase.RUNNING,
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
          };
        },
      },
    } as never,
    v1alpha1: {} as never,
  } as unknown as AppContext;

  const modal = createStopGateModal(stopCtx);
  const modalEl = modal.element as unknown as FakeNode;
  modal.open({ kind: "global" });

  // 通过无障碍“输入 STOP 确认”触发急停
  const typeInput = modalEl.findAll((n) => n.tagName === "input" && n.placeholder.includes("STOP"))[0];
  const confirmBtn = modalEl.findAll((n) => n.tagName === "button" && n.textAll() === "输入确认")[0];
  typeInput.value = "STOP";
  confirmBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));

  assert.equal(stopOpIds.length, 1);
  assert.equal(stopStore.get().stopPhase, StopPhase.STOPPED);
  assert.equal(stopStore.get().stopEpoch, 2n);

  // 第 1 次点击恢复返回 UNKNOWN → 明确展示失败并保持按钮可重试
  const resumeBtn = modalEl.findAll((n) => n.tagName === "button" && n.textAll().includes("申请显式恢复运行"))[0];
  assert.ok(resumeBtn, "确认停止后必须渲染具体目标恢复按钮");
  resumeBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(resumeBtn.disabled, false, "恢复失败后必须保持可重试");
  assert.ok(modalEl.textAll().includes("恢复失败"), "恢复失败应明确展示错误");

  // 第 2 次重试恢复成功 → 携带精确 node-a@2 并收敛为 RUNNING
  resumeBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(resumeReqs.length, 2);
  assert.equal(resumeReqs[1].nodeId, "node-a");
  assert.equal(resumeReqs[1].expectedStopEpoch, 2n);
  assert.equal(stopStore.get().stopPhase, StopPhase.RUNNING);
  assert.equal(stopStore.get().stopEpoch, 0n);

  // 再次 STOP 必须使用全新 op_id
  typeInput.value = "STOP";
  confirmBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(stopOpIds.length, 2);
  assert.notEqual(stopOpIds[0], stopOpIds[1], "再次急停必须轮换全新 op_id");
  modal.destroy();

  // 2. 完整挂载外壳：L1 stop_state:* 实时控制信号 + 断流切 disconnected + 重连后按 SYNC_COMPLETE 收敛
  let streamAttempt = 0;
  let releaseSecondStream!: () => void;
  const secondStreamReady = new Promise<void>((r) => {
    releaseSecondStream = r;
  });
  const root = new FakeNode("div");
  const mounted = mountConsoleApp(root as unknown as HTMLElement, {
    clients: {
      diagnostic: {
        getCapabilities: async () =>
          create(GetCapabilitiesResponseSchema, { authorityId: "hub-a", authorityName: "Hub A" }),
        listCapabilityEvidence: async () => ({ items: [] }),
        listOperations: async () => ({ results: [] }),
        getCacheMetrics: async () => ({ metrics: [] }),
      },
      swarm: {
        getMeshOverview: async () =>
          create(GetMeshOverviewResponseSchema, {
            swarms: [create(SwarmSummarySchema, { swarmId: "sw-1", statusBadge: "working" })],
          }),
        listSwarms: async () => ({ swarms: [] }),
        listAgents: async () => ({ agents: [] }),
        listProjects: async () => ({ projects: [] }),
      },
      inbox: { listInbox: async () => create(ListInboxResponseSchema, { items: [] }) },
      mesh: {
        listNodes: async () => ({ nodes: [] }),
        getTopology: async () => ({ edges: [] }),
        watchNodeBeacons: async function* () {},
      },
      collab: { listRooms: async () => ({ rooms: [] }) },
      federation: {
        listProposals: async () => ({ proposals: [], myCardIds: {} }),
        listDelegations: async () => ({ delegations: [] }),
      },
      stream: {
        watchMeshSummary: (_req: unknown, opts?: { signal?: AbortSignal }) => {
          streamAttempt += 1;
          const myAttempt = streamAttempt;
          return {
            async *[Symbol.asyncIterator](): AsyncGenerator<WatchMeshSummaryResponse> {
              yield create(WatchMeshSummaryResponseSchema, {
                frame: { case: "initialBarriers", value: { barriers: [] } },
              });
              if (myAttempt === 1) {
                yield create(WatchMeshSummaryResponseSchema, {
                  frame: {
                    case: "summary",
                    value: create(MeshSummaryEventSchema, {
                      swarmId: "sw-1",
                      statusBadge: "stop_state:STOPPED:node:node-a:3",
                    }),
                  },
                });
                yield create(WatchMeshSummaryResponseSchema, {
                  frame: {
                    case: "summary",
                    value: create(MeshSummaryEventSchema, {
                      swarmId: "sw-1",
                      statusBadge: "stop_state:SYNC_COMPLETE:global:1",
                    }),
                  },
                });
                await new Promise((r) => setTimeout(r, 20));
                throw new Error("stream dropped");
              }
              // 第 2 次重连：服务端回放空停机 + SYNC_COMPLETE，收敛为 RUNNING
              yield create(WatchMeshSummaryResponseSchema, {
                frame: {
                  case: "summary",
                  value: create(MeshSummaryEventSchema, {
                    swarmId: "sw-1",
                    statusBadge: "stop_state:SYNC_COMPLETE:global:2",
                  }),
                },
              });
              releaseSecondStream();
              await new Promise<void>((resolve) => {
                opts?.signal?.addEventListener("abort", () => resolve(), { once: true });
              });
            },
          };
        },
      },
    } as never,
    v1alpha1: {
      agentLifecycle: { listProfiles: async () => ({ profiles: [] }) },
      federationAdmin: { listPeers: async () => ({ peers: [] }) },
      homePlacement: { listSwarmHomes: async () => ({ homes: [] }) },
      preference: { getUserPreferenceDoc: async () => ({}) },
    } as never,
  });
  assert.ok(mounted);
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(mounted.ctx.store.get().stopPhase, StopPhase.STOPPED);
  assert.equal(mounted.ctx.store.get().stopEpoch, 3n);
  assert.equal(
    mounted.ctx.store.get().dashboard.swarms[0]?.statusBadge,
    "working",
    "stop_state:* 绝不污染 Swarm 常规徽标",
  );

  // 等待断流切 disconnected，再重连按 SYNC_COMPLETE 收敛为 RUNNING
  await new Promise((r) => setTimeout(r, 35));
  assert.equal(mounted.ctx.store.get().connection, "disconnected");

  await secondStreamReady;
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(mounted.ctx.store.get().connection, "live");
  assert.equal(mounted.ctx.store.get().stopPhase, StopPhase.RUNNING);
  assert.equal(mounted.ctx.store.get().stopEpoch, 0n);
  mounted.destroy();
});
