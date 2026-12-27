import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlindRoundPhase,
  BucketedCacheMetricsSchema,
  CapabilityEntrySchema,
  CapabilityEvidenceSchema,
  CapabilityStatus,
  NodeBeaconSchema,
  NodeCapabilityEvidenceSchema,
  NodeLifecycleState,
  NodeSchema,
  NodeTrack,
  OpResultSchema,
  OutcomeStatus,
  PrincipalSchema,
  ProjectSchema,
  RoomRhythm,
  RoomStateHeaderSchema,
  RoomSummarySchema,
  ScopeKind,
  StreamKeySchema,
  SwarmSchema,
  SwarmSummarySchema,
  TopologyEdgeSchema,
  WatchNodeBeaconsResponseSchema,
} from "@nerv/sdk-ts";
import {
  BeginWebAuthnRegisterResponseSchema,
  CreateJoinTokenResponseSchema,
  EnrolledDeviceRecordSchema,
  FinishWebAuthnRegisterResponseSchema,
  JoinTokenRecordSchema,
  JoinTokenState,
  WebAuthnCredentialRecordSchema,
  type TcbWebAuthnClient,
} from "@nerv/sdk-ts/v1alpha1";
import {
  createInitialConsoleState,
  createOpKey,
  createStore,
  OpLedger,
} from "@nerv/ui-core";
import {
  hasOpenModal,
  openConfirmModal,
  openDangerTypeConfirmModal,
  openFormModal,
} from "../src/components/modal";
import type { AppContext } from "../src/context";
import { checkAuthAndPromptIfNeeded } from "../src/shell/auth-gate";
import {
  readTcbModeFromSearch,
  registerPasskeyInTcb,
  renderTcbPasskeyRegisterSection,
} from "../src/tcb-app";
import {
  buildTcbPasskeyRegisterHref,
  decodeEd25519PublicKey,
} from "../src/views/devices";
import { mountGovernanceView } from "../src/views/governance";
import {
  buildJoinCommandFallback,
  formatCountdownSeconds,
  openNodeJoinWizardDrawer,
} from "../src/views/node-join-wizard";
import { mountNodesView } from "../src/views/nodes";
import { renderOverviewView } from "../src/views/overview";
import {
  buildBoardGraduationOptions,
  buildForumGraduationOptions,
  mountRoomsView,
} from "../src/views/rooms";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  parentNode: FakeNode | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  disabled = false;
  value = "";
  checked = false;
  textContent = "";
  focused = false;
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

function installFakeEnv(): {
  body: FakeNode;
  dispatchWindowKeydown: (ev: { key: string; isComposing?: boolean }) => void;
} {
  const htmlRoot = new FakeNode("html");
  const body = new FakeNode("body");
  htmlRoot.appendChild(body);
  const winListeners = new Map<string, Set<(ev: unknown) => void>>();

  (globalThis as unknown as { document: unknown }).document = {
    documentElement: htmlRoot,
    body,
    activeElement: null,
    createElement: (tag: string) => new FakeNode(tag),
    createElementNS: (_ns: string, tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new FakeNode("#fragment"),
  };

  (globalThis as unknown as { window: unknown }).window = {
    location: { origin: "https://console.example", pathname: "/", search: "" },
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
  origin?: string;
  statePatch?: Partial<ReturnType<typeof createInitialConsoleState>>;
  clients?: Record<string, unknown>;
  v1alpha1?: Record<string, unknown>;
  onOpenDrawer?: (body: FakeNode) => void;
}): {
  ctx: AppContext;
  drawerBody: FakeNode;
  closeDrawerCleanup: () => void;
  toasts: string[];
} {
  const store = createStore({
    ...createInitialConsoleState("dark"),
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, { ownerId: "owner-alice", subjectId: "human:alice" }),
    tcbOrigin: "https://tcb.example",
    ...(overrides.statePatch ?? {}),
  });
  const ledger = new OpLedger(50);
  const drawerBody = new FakeNode("div");
  const toasts: string[] = [];
  let cleanupDrawer: (() => void) | undefined;

  const ctx = {
    origin: overrides.origin ?? "https://console.example",
    clientId: "test-client",
    clients: (overrides.clients ?? {}) as unknown as AppContext["clients"],
    v1alpha1: (overrides.v1alpha1 ?? {}) as unknown as AppContext["v1alpha1"],
    store,
    ledger,
    navigate: () => {},
    openDrawer: (req: { render: (b: HTMLElement) => void | (() => void) }) => {
      cleanupDrawer?.();
      drawerBody.children = [];
      const ret = req.render(drawerBody as unknown as HTMLElement);
      cleanupDrawer = typeof ret === "function" ? ret : undefined;
      overrides.onOpenDrawer?.(drawerBody);
    },
    closeDrawer: () => {
      cleanupDrawer?.();
      cleanupDrawer = undefined;
    },
    openStopGate: () => {},
    openPalette: () => {},
    openQuickOperator: () => {},
    pushToast: (n: { title: string }) => {
      toasts.push(n.title);
    },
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
      cleanupDrawer?.();
    },
  } as unknown as AppContext;

  return {
    ctx,
    drawerBody,
    closeDrawerCleanup: () => {
      cleanupDrawer?.();
      cleanupDrawer = undefined;
    },
    toasts,
  };
}

function collectTsFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...collectTsFiles(full));
    else if (entry.name.endsWith(".ts")) out.push(full);
  }
  return out;
}

test("静态安全门禁：src/ 零 window.prompt/confirm、主控台零认证器调用、TCB 零 v1alpha1 导入", () => {
  const stripComments = (src: string) =>
    src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");

  const files = collectTsFiles(path.join(rootDir, "src"));
  assert.ok(files.length >= 10, "应扫描到全部主控台源码文件");

  for (const file of files) {
    const rel = path.relative(rootDir, file);
    const code = stripComments(fs.readFileSync(file, "utf8"));
    assert.equal(
      /\bwindow\.(?:prompt|confirm|alert)\b/.test(code),
      false,
      `${rel} 严禁使用原生 window.prompt / confirm / alert`,
    );
    assert.equal(
      /(?:^|[^.\w])(?:prompt|confirm|alert)\s*\(/.test(code),
      false,
      `${rel} 严禁调用原生弹窗函数`,
    );
  }

  // devices.ts 严禁出现主控台禁用签字/认证器标识
  const devicesCode = stripComments(
    fs.readFileSync(path.join(rootDir, "src/views/devices.ts"), "utf8"),
  );
  for (const sym of [
    "navigator.credentials",
    "userVerification",
    ".decideCard(",
    ".signProposal(",
    ".getNativePayload(",
    "innerHTML",
  ]) {
    assert.equal(devicesCode.includes(sym), false, `views/devices.ts 严禁出现 ${sym}`);
  }

  // tcb-app.ts 仅可导入 @nerv/sdk-ts/tcb-webauthn，严禁导入 @nerv/sdk-ts/v1alpha1
  const tcbCode = stripComments(
    fs.readFileSync(path.join(rootDir, "src/tcb-app.ts"), "utf8"),
  );
  assert.ok(tcbCode.includes('"@nerv/sdk-ts/tcb-webauthn"'));
  assert.equal(tcbCode.includes('"@nerv/sdk-ts/v1alpha1"'), false);
});

test("统一模态组件：确认、表单校验、危险键入匹配、IME 守卫与焦点回退", async () => {
  const { body, dispatchWindowKeydown } = installFakeEnv();
  const triggerBtn = new FakeNode("button");
  triggerBtn.focus();

  // 1. Confirm modal + IME ESC 守卫 + ESC 关闭焦点回退
  const confirmP = openConfirmModal({
    title: "确认操作",
    message: "是否继续？",
    confirmLabel: "确定",
  });
  assert.equal(hasOpenModal(), true);
  // 组字期间按 Escape 不得关闭
  dispatchWindowKeydown({ key: "Escape", isComposing: true });
  assert.equal(hasOpenModal(), true);
  // 正常 Escape 关闭并回退焦点
  dispatchWindowKeydown({ key: "Escape", isComposing: false });
  assert.equal(await confirmP, false);
  assert.equal(hasOpenModal(), false);
  assert.equal(triggerBtn.focused, true);

  // 2. Form modal 校验拦截与成功提交
  const formP = openFormModal({
    title: "新建频道",
    fields: [
      { name: "channel", label: "频道名", required: true },
      {
        name: "scope",
        label: "目标",
        type: "select",
        value: "sw-1",
        options: [
          { value: "sw-1", label: "Swarm 1" },
          { value: "sw-2", label: "Swarm 2" },
        ],
      },
    ],
    validate: (v) => (v.channel.startsWith("dm.") ? "禁止 dm. 前缀" : null),
  });
  const confirmBtn = body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0];
  const chanInput = body.findAll((n) => n.attrs["data-modal-field"] === "channel")[0];
  // 空值提交被拦截
  confirmBtn.trigger("click");
  assert.equal(hasOpenModal(), true);
  assert.ok(body.textAll().includes("请填写必填项"));
  // 非法前缀被自定义 validate 拦截
  chanInput.value = "dm.bad";
  confirmBtn.trigger("click");
  assert.ok(body.textAll().includes("禁止 dm. 前缀"));
  // 合法输入提交成功
  chanInput.value = "arch";
  confirmBtn.trigger("click");
  assert.deepEqual(await formP, { channel: "arch", scope: "sw-1" });
  assert.equal(hasOpenModal(), false);

  // 3. Danger type-confirm modal：不匹配禁用，匹配后启用并确认
  const dangerP = openDangerTypeConfirmModal({
    title: "吊销节点",
    message: "永久吊销",
    expectedText: "node-gpu-1",
  });
  const dInput = body.findAll((n) => n.attrs["data-modal-field"] === "confirmText")[0];
  const dBtn = body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0];
  assert.equal(dBtn.disabled, true);
  dInput.value = "wrong";
  dInput.trigger("input");
  assert.equal(dBtn.disabled, true);
  dInput.value = "node-gpu-1";
  dInput.trigger("input");
  assert.equal(dBtn.disabled, false);
  dBtn.trigger("click");
  assert.equal(await dangerP, true);
});

test("会议室毕业目标改为已有 Swarm / Project 下拉选择（零手抄 URI）", async () => {
  const { body } = installFakeEnv();
  let capturedControlReq: Record<string, unknown> | null = null;

  const { ctx } = makeStubCtx({
    statePatch: {
      swarms: [
        create(SwarmSchema, {
          swarmId: "sw-core",
          homeStream: create(StreamKeySchema, {
            authorityId: "hub-alpha",
            scopeKind: ScopeKind.SWARM,
            scopeId: "sw-core",
            homeEpoch: 3n,
          }),
        }),
      ],
      projects: [create(ProjectSchema, { projectId: "proj-nerv", name: "Nerv Core" })],
    },
    clients: {
      collab: {
        getRoom: async () => ({
          room: create(RoomSummarySchema, {
            roomScopeRef: "room://hub-alpha/rm-1/1",
            state: create(RoomStateHeaderSchema, {
              rhythm: RoomRhythm.BLIND_ROUND,
              phase: BlindRoundPhase.REVEALED,
              allowedActions: ["promote_to_board", "promote_to_forum"],
            }),
          }),
        }),
        readMessages: async () => ({ messages: [] }),
        controlRoom: async (req: Record<string, unknown>) => {
          capturedControlReq = req;
          return { result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }) };
        },
      },
      stream: {
        tailScope: () => ({
          async *[Symbol.asyncIterator]() {},
        }),
      },
    },
  });

  const boardOpts = buildBoardGraduationOptions(ctx);
  assert.equal(boardOpts.length, 1);
  assert.equal(boardOpts[0].value, "board://hub-alpha/sw-core/3");

  const forumOpts = buildForumGraduationOptions(ctx);
  assert.equal(forumOpts.length, 2);
  assert.equal(forumOpts[0].value, "forum://hub-alpha/project.proj-nerv/1");
  assert.equal(forumOpts[1].value, "forum://hub-alpha/global/1");

  const host = new FakeNode("div");
  const handle = mountRoomsView(host as unknown as HTMLElement, ctx, "room://hub-alpha/rm-1/1");
  await new Promise((r) => setTimeout(r, 15));

  const promoteForumBtn = host.findAll((n) => n.attrs["data-room-action"] === "promote_to_forum")[0];
  assert.ok(promoteForumBtn, "应渲染毕业至论坛按钮");
  promoteForumBtn.trigger("click");

  const selectEl = body.findAll((n) => n.attrs["data-modal-field"] === "targetScopeRef")[0];
  assert.equal(selectEl?.tagName, "select", "毕业目标必须为下拉选择框而非手写文本输入");
  const confirmBtn = body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0];
  confirmBtn.trigger("click");
  await new Promise((r) => setTimeout(r, 15));

  assert.equal(capturedControlReq?.targetScopeRef, "forum://hub-alpha/project.proj-nerv/1");
  handle.destroy();
});

test("添加节点向导：签发 Join Token、生成一键命令、实时 Beacon 上线直达审批与令牌吊销", async () => {
  const { body } = installFakeEnv();
  assert.equal(
    buildJoinCommandFallback("http://100.64.0.10:7420", "njt_abc"),
    "nervctl node join --hub http://100.64.0.10:7420 --token njt_abc",
  );
  assert.equal(formatCountdownSeconds(BigInt(Math.floor(Date.now() / 1000) - 5)), "已过期");
  assert.ok(formatCountdownSeconds(BigInt(Math.floor(Date.now() / 1000) + 125)).includes(":"));

  let createdReq: Record<string, unknown> | null = null;
  let revokedTokenId = "";
  let approvedNodeId = "";
  let pushBeacon!: (nodeId: string) => void;

  const { ctx, drawerBody, closeDrawerCleanup } = makeStubCtx({
    clients: {
      mesh: {
        watchNodeBeacons: (_req: unknown, opts?: { signal?: AbortSignal }) => ({
          async *[Symbol.asyncIterator]() {
            const arrivedId = await new Promise<string | null>((resolve) => {
              pushBeacon = (id) => resolve(id);
              opts?.signal?.addEventListener("abort", () => resolve(null), { once: true });
            });
            if (arrivedId) {
              yield create(WatchNodeBeaconsResponseSchema, {
                node: create(NodeSchema, {
                  nodeId: arrivedId,
                  state: NodeLifecycleState.PENDING,
                  track: NodeTrack.USER_OWNED,
                  online: true,
                  beacon: create(NodeBeaconSchema, {
                    os: "linux",
                    arch: "amd64",
                    harnesses: ["codex", "claude"],
                  }),
                }),
              });
            }
          },
        }),
      },
    },
    v1alpha1: {
      nodeJoin: {
        createJoinToken: async (req: Record<string, unknown>) => {
          createdReq = req;
          return create(CreateJoinTokenResponseSchema, {
            result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
            tokenId: "tok-001",
            joinToken: "njt_secret_once_token",
            joinCommand: "nervctl node join --hub https://console.example --token njt_secret_once_token",
            expiresAt: create(TimestampSchema, {
              seconds: BigInt(Math.floor(Date.now() / 1000) + 1800),
              nanos: 0,
            }),
          });
        },
        listJoinTokens: async () => ({
          tokens: [
            create(JoinTokenRecordSchema, {
              tokenId: "tok-001",
              suggestedNodeId: "gpu-worker-1",
              suggestedTrack: NodeTrack.USER_OWNED,
              state: JoinTokenState.ACTIVE,
              expiresAt: create(TimestampSchema, {
                seconds: BigInt(Math.floor(Date.now() / 1000) + 1800),
                nanos: 0,
              }),
            }),
          ],
        }),
        revokeJoinToken: async (req: { tokenId: string }) => {
          revokedTokenId = req.tokenId;
          return { result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }) };
        },
      },
    },
  });

  openNodeJoinWizardDrawer(ctx, {
    onApproveNode: (node) => {
      approvedNodeId = node.nodeId;
    },
  });

  const nodeIdIn = drawerBody.findAll((n) => n.attrs["data-wizard-field"] === "suggestedNodeId")[0];
  nodeIdIn.value = "gpu-worker-1";
  const form = drawerBody.findAll((n) => n.tagName === "form")[0];
  form.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 20));

  assert.equal(createdReq?.suggestedNodeId, "gpu-worker-1");
  const cmdBox = drawerBody.findAll((n) => n.attrs["data-wizard-command"] === "true")[0];
  assert.ok(cmdBox?.textAll().includes("nervctl node join --hub https://console.example --token njt_secret_once_token"));

  // 推送新节点实时 Beacon，验证即时反馈与一键直达审批
  pushBeacon("gpu-worker-1");
  await new Promise((r) => setTimeout(r, 20));
  const approveBtn = drawerBody.findAll((n) => n.attrs["data-wizard-action"] === "approve-arrived-node")[0];
  assert.ok(approveBtn, "收到新节点 Beacon 后必须显示一键直达审批按钮");
  approveBtn.trigger("click");
  assert.equal(approvedNodeId, "gpu-worker-1");

  // 吊销活跃令牌走结构化确认模态框
  const revokeBtn = drawerBody.findAll((n) => n.attrs["data-revoke-token"] === "tok-001")[0];
  assert.ok(revokeBtn);
  revokeBtn.trigger("click");
  const modalConfirm = body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0];
  modalConfirm.trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(revokedTokenId, "tok-001");

  closeDrawerCleanup();
});

test("设备与安全密钥治理视图 + TCB 独立 Passkey 注册仪式 (begin → create → SPKI DER → finish)", async () => {
  const { body } = installFakeEnv();

  // 公钥解码与 fail-closed 链接构造测试
  const hexKey = "ab".repeat(32);
  assert.equal(decodeEd25519PublicKey(hexKey).length, 32);
  assert.throws(() => decodeEd25519PublicKey("short"));
  assert.equal(buildTcbPasskeyRegisterHref(""), null);
  assert.equal(
    buildTcbPasskeyRegisterHref("https://tcb.example:7421/ignored"),
    "https://tcb.example:7421/tcb/confirm?mode=register_passkey",
  );

  let enrolledDeviceId = "";
  let enrolledPubLen = 0;
  let revokedCredId = "";

  const { ctx } = makeStubCtx({
    v1alpha1: {
      deviceAuth: {
        listDevices: async () => ({
          devices: [
            create(EnrolledDeviceRecordSchema, {
              deviceId: "dev-keychain-1",
              label: "主力工作站",
              publicKeyFingerprint: "fp1234567890abcdef",
              revoked: false,
            }),
          ],
        }),
        listWebAuthnCredentials: async () => ({
          credentials: [
            create(WebAuthnCredentialRecordSchema, {
              credentialId: "cred-yubikey-1",
              rpId: "tcb.example",
              algorithm: "ES256",
              publicKeyFingerprint: "pkfp9876543210",
              label: "YubiKey 5C",
              revoked: false,
            }),
          ],
        }),
        enrollDevice: async (req: { deviceId: string; publicKey: Uint8Array }) => {
          enrolledDeviceId = req.deviceId;
          enrolledPubLen = req.publicKey.length;
          return { result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }) };
        },
        revokeWebAuthnCredential: async (req: { credentialId: string }) => {
          revokedCredId = req.credentialId;
          return { result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }) };
        },
      },
    },
  });

  const govHost = new FakeNode("div");
  mountGovernanceView(govHost as unknown as HTMLElement, ctx, "devices");
  await new Promise((r) => setTimeout(r, 20));

  assert.ok(govHost.textAll().includes("dev-keychain-1"));
  assert.ok(govHost.textAll().includes("YubiKey 5C"));
  const tcbPasskeyLink = govHost.findAll((n) => n.attrs["data-devices-action"] === "open-tcb-passkey-register")[0];
  assert.equal(tcbPasskeyLink?.attrs.href, "https://tcb.example/tcb/confirm?mode=register_passkey");

  // 在线登记 Ed25519 公钥
  const enrollBtn = govHost.findAll((n) => n.attrs["data-devices-action"] === "enroll-device")[0];
  enrollBtn.trigger("click");
  body.findAll((n) => n.attrs["data-modal-field"] === "deviceId")[0].value = "dev-new-2";
  body.findAll((n) => n.attrs["data-modal-field"] === "publicKey")[0].value = hexKey;
  body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0].trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(enrolledDeviceId, "dev-new-2");
  assert.equal(enrolledPubLen, 32);

  // 吊销 Passkey 凭证
  govHost.findAll((n) => n.attrs["data-revoke-credential"] === "cred-yubikey-1")[0].trigger("click");
  body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0].trigger("click");
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(revokedCredId, "cred-yubikey-1");

  // TCB Passkey 注册模式验证
  assert.equal(readTcbModeFromSearch("?mode=register_passkey"), "register_passkey");
  assert.equal(readTcbModeFromSearch("?card_id=c1"), "confirm");

  let finishPayload: Record<string, unknown> | null = null;
  const mockWebAuthn: TcbWebAuthnClient = {
    beginWebAuthnRegister: async () =>
      create(BeginWebAuthnRegisterResponseSchema, {
        challengeId: "chg-1",
        challenge: new Uint8Array(32).fill(7),
        rpId: "tcb.example",
        rpName: "Nerv Authority",
        userId: new TextEncoder().encode("owner-alice"),
        userName: "alice",
        origin: "https://tcb.example",
        pubKeyCredParams: [-7, -8],
      }),
    finishWebAuthnRegister: async (req) => {
      finishPayload = req as unknown as Record<string, unknown>;
      return create(FinishWebAuthnRegisterResponseSchema, {
        result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
        credential: create(WebAuthnCredentialRecordSchema, {
          credentialId: "cred-created-1",
          algorithm: "ES256",
          rpId: "tcb.example",
          publicKeyFingerprint: "fp-passkey-1",
          label: "My Passkey",
        }),
      });
    },
  };

  // 非公信源严禁注册 Passkey
  await assert.rejects(() =>
    registerPasskeyInTcb({
      webauthn: mockWebAuthn,
      origin: "http://127.0.0.1:7421",
    }),
  );

  // 公信 HTTPS TCB 源完整走通 begin -> create -> getPublicKey() SPKI DER -> finish
  const spkiBytes = new Uint8Array([0x30, 0x59, 0x01, 0x02]);
  const clientDataBytes = new TextEncoder().encode('{"type":"webauthn.create"}');
  const tcbHost = new FakeNode("div");
  renderTcbPasskeyRegisterSection(
    tcbHost as unknown as HTMLElement,
    "https://tcb.example",
    mockWebAuthn,
    {
      credentials: {
        create: async () =>
          ({
            id: "cred-created-1",
            response: {
              clientDataJSON: clientDataBytes.buffer,
              getPublicKey: () => spkiBytes.buffer,
            },
          }) as unknown as Credential,
      },
    },
  );
  tcbHost.findAll((n) => n.attrs["data-tcb-passkey-label"] === "true")[0].value = "My Passkey";
  tcbHost.findAll((n) => n.tagName === "form")[0].trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 20));

  assert.equal(finishPayload?.challengeId, "chg-1");
  assert.equal(finishPayload?.credentialId, "cred-created-1");
  assert.deepEqual(Array.from(finishPayload?.publicKeySpkiDer as Uint8Array), Array.from(spkiBytes));
  assert.ok(tcbHost.textAll().includes("fp-passkey-1"));
});

test("拓扑图 Hub/边/图例、真实能力矩阵、Overview 诚实遥测与 /auth/me 认证门控", async () => {
  const { body } = installFakeEnv();

  const { ctx } = makeStubCtx({
    statePatch: {
      nodes: [
        create(NodeSchema, {
          nodeId: "worker-a",
          state: NodeLifecycleState.ACTIVE,
          track: NodeTrack.USER_OWNED,
          online: true,
        }),
        create(NodeSchema, {
          nodeId: "worker-b",
          state: NodeLifecycleState.PENDING,
          track: NodeTrack.TAGGED,
          online: true,
        }),
      ],
      topologyEdges: [
        create(TopologyEdgeSchema, {
          fromNodeId: "hub-alpha",
          toNodeId: "worker-a",
          direct: true,
          latencyMs: 12,
        }),
        create(TopologyEdgeSchema, {
          fromNodeId: "hub-alpha",
          toNodeId: "worker-b",
          direct: false,
          relayRegion: "ap-east",
          latencyMs: 48,
        }),
      ],
      capabilities: [
        create(NodeCapabilityEvidenceSchema, {
          nodeId: "worker-a",
          evidence: create(CapabilityEvidenceSchema, {
            binary: "codex",
            version: "0.42.0",
            mode: "native-rpc",
            securityProfile: "sandboxed",
            entries: [
              create(CapabilityEntrySchema, { capability: "steer", status: CapabilityStatus.VERIFIED }),
              create(CapabilityEntrySchema, { capability: "pty", status: CapabilityStatus.UNSUPPORTED }),
            ],
          }),
        }),
      ],
    },
  });

  // 1. 拓扑图必须自动渲染未在 worker 列表中的 Hub 节点、全部直连/中继边及图例
  const topoHost = new FakeNode("div");
  mountNodesView(topoHost as unknown as HTMLElement, ctx, undefined, "topology");
  assert.equal(topoHost.findAll((n) => n.attrs["data-topo-hub"] === "hub-alpha").length, 1);
  assert.equal(topoHost.findAll((n) => n.attrs["data-topo-edge"] !== undefined).length, 2);
  assert.equal(topoHost.findAll((n) => n.attrs["data-topo-legend"] === "true").length, 1);
  assert.ok(topoHost.textAll().includes("relay:ap-east 48ms"));
  assert.equal(topoHost.findAll((n) => n.attrs["data-nodes-action"] === "open-join-wizard").length, 1);

  // 2. 能力矩阵必须渲染真实探测行与符号
  const matrixHost = new FakeNode("div");
  mountNodesView(matrixHost as unknown as HTMLElement, ctx, undefined, "matrix");
  assert.equal(matrixHost.findAll((n) => n.attrs["data-matrix-row"] === "worker-a:codex").length, 1);
  assert.ok(matrixHost.textAll().includes("✓"));
  assert.ok(matrixHost.textAll().includes("✕"));

  // 3. Overview 无计费遥测时隐藏假平线 Sparkline 并诚实提示「未接入计费遥测」
  const overviewHost = new FakeNode("div");
  renderOverviewView(overviewHost as unknown as HTMLElement, ctx);
  const spendTile = overviewHost.findAll((n) => n.attrs["data-vital-tile"] === "spend")[0];
  assert.ok(spendTile);
  assert.equal(spendTile.findAll((n) => n.tagName === "svg").length, 0, "无计费遥测时严禁画假平线 Sparkline");
  assert.ok(spendTile.textAll().includes("未接入计费遥测"));

  // 接入真实计费遥测后恢复展示 Sparkline
  ctx.store.update((prev) => ({
    ...prev,
    dashboard: {
      ...prev.dashboard,
      swarms: [create(SwarmSummarySchema, { swarmId: "sw-1", estimatedUsdMicros: 2_500_000n })],
    },
    cacheMetrics: [
      create(BucketedCacheMetricsSchema, { estimatedUsdMicros: 1_000_000n }),
      create(BucketedCacheMetricsSchema, { estimatedUsdMicros: 2_500_000n }),
    ],
  }));
  renderOverviewView(overviewHost as unknown as HTMLElement, ctx);
  const spendTileLive = overviewHost.findAll((n) => n.attrs["data-vital-tile"] === "spend")[0];
  assert.equal(spendTileLive.findAll((n) => n.tagName === "svg").length, 1);
  assert.ok(spendTileLive.textAll().includes("已接入计费遥测"));

  // 4. /auth/me：本地信任免打扰；非本地信任且返回 401 时触发令牌登录弹窗
  const noPromptLocal = await checkAuthAndPromptIfNeeded(ctx, {
    fetch: async () =>
      new Response(JSON.stringify({ authenticated: false, localTrustOnly: true }), {
        status: 401,
        headers: { "content-type": "application/json" },
      }),
  });
  assert.equal(noPromptLocal, true);
  assert.equal(hasOpenModal(), false);

  let postedToken = "";
  const loginP = checkAuthAndPromptIfNeeded(ctx, {
    fetch: async (input, init) => {
      const url = String(input);
      if (url.endsWith("/auth/me")) {
        return new Response(JSON.stringify({ authenticated: false, localTrustOnly: false }), {
          status: 401,
          headers: { "content-type": "application/json" },
        });
      }
      if (url.endsWith("/auth/login")) {
        postedToken = JSON.parse(String(init?.body || "{}")).token;
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      }
      return new Response("not found", { status: 404 });
    },
  });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(hasOpenModal(), true);
  body.findAll((n) => n.attrs["data-modal-field"] === "token")[0].value = "nbt_bootstrap_123";
  body.findAll((n) => n.attrs["data-modal-action"] === "confirm")[0].trigger("click");
  assert.equal(await loginP, true);
  assert.equal(postedToken, "nbt_bootstrap_123");
});
