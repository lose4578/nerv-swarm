import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlockedKind,
  bytesToHex,
  CardState,
  computeActionDigest,
  EventRefSchema,
  GetMeshOverviewResponseSchema,
  ListInboxResponseSchema,
  MeshSummaryEventSchema,
  PendingConfirmationCardSchema,
  PermissionOptionSchema,
  PresenceTier,
  RenderedParamLineSchema,
  ScopeKind,
  SovereignActionClass,
  StopPhase,
  StreamKeySchema,
  SwarmSummarySchema,
  WatchMeshSummaryResponseSchema,
  type NervClients,
  type WatchMeshSummaryResponse,
} from "@nerv/sdk-ts";
import { TCB_FORBIDDEN_SYMBOLS, type StopStateSignal } from "@nerv/ui-core";
import {
  base64ToBytes,
  buildEmergencyStopRequest,
  bytesToBase64,
  DesktopSessionController,
  DeviceBoundKeyManager,
  renderDesktopTcbCard,
  resolveTrayStopTarget,
  TauriConsoleBridge,
  TauriTcbWindowController,
} from "../src/index";
import "../src/main-app";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const encoder = new TextEncoder();

// 与 Go pkg/spi/digest.go、TS sdk/ts 与 Rust src-tauri/src/keychain.rs 逐字节一致的黄金向量
const GOLDEN_ACTION_DIGEST =
  "7da13061f18a2a1561743e857628e3b8f133f9beb22c6de91be0b9869e84ec74";

class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  listeners: Record<string, Array<(ev: unknown) => void>> = {};
  value = "";
  disabled = false;

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
  }

  get firstChild() {
    return this.children[0] ?? null;
  }

  get textContent(): string {
    return this.textAll();
  }

  set textContent(v: string) {
    this.children = [v];
  }

  setAttribute(k: string, v: string) {
    this.attrs[k] = v;
    if (k === "value") this.value = v;
    if (k === "disabled") this.disabled = true;
  }

  removeAttribute(k: string) {
    delete this.attrs[k];
    if (k === "disabled") this.disabled = false;
  }

  appendChild(child: FakeNode | string) {
    this.children.push(child);
    return child;
  }

  removeChild(child: FakeNode | string) {
    const idx = this.children.indexOf(child);
    if (idx >= 0) this.children.splice(idx, 1);
    return child;
  }

  addEventListener(type: string, fn: (ev: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  trigger(type: string, ev: unknown = { preventDefault() {} }) {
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
    return this.children
      .map((c) => (typeof c === "string" ? c : c.textAll()))
      .join("");
  }
}

function installFakeDocument(): void {
  (globalThis as unknown as { document: unknown }).document = {
    createElement: (tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
  };
}

test("Tauri DEVICE_BOUND Ed25519 签字、验签与独立 TCB 窗口提交流程", async () => {
  const keyManager = new DeviceBoundKeyManager();
  const device = await keyManager.enrollNewDevice("macbook-pro-1");
  assert.equal(device.publicKeyRaw.length, 32);

  const nonce = encoder.encode("nonce-tauri-1");
  const expiresSec = 1700000000n;
  const digest = await computeActionDigest(
    "accept_federation",
    encoder.encode("peer=bob"),
    1n,
    2n,
    nonce,
    expiresSec * 1_000_000_000n,
  );

  const card = create(PendingConfirmationCardSchema, {
    cardId: "card-tauri-1",
    cardRev: 1n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
    ownerId: "owner-alice",
    authorityId: "hub-alice",
    authorityName: "Alice Hub",
    actionType: "accept_federation",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 2n,
    nonce,
    requiredPresence: PresenceTier.DEVICE_BOUND,
    requiredSigners: ["owner-alice", "owner-bob"],
    expiresAt: create(TimestampSchema, { seconds: expiresSec, nanos: 0 }),
  });

  const proof = await keyManager.signCard("macbook-pro-1", card);
  assert.equal(proof.tier, PresenceTier.DEVICE_BOUND);
  assert.equal(proof.deviceSignature.length, 64);
  assert.equal(await keyManager.verifyProof("macbook-pro-1", card, proof), true);

  let calledUrl = "";
  const mockFetch: typeof globalThis.fetch = async (input) => {
    calledUrl = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    return new Response(
      JSON.stringify({ cardState: CardState.DECIDED, newCardRev: "2" }),
      { status: 200, headers: { "content-type": "application/json" } },
    );
  };

  const tcbWin = new TauriTcbWindowController(
    { baseUrl: "https://hub.example.ts.net", fetch: mockFetch },
    keyManager,
  );
  const view = tcbWin.inspectCard(card);
  assert.equal(view.crossOwner, true);
  assert.equal(view.allowSessionOnly, false);

  const res = await tcbWin.approveWithDeviceKey({
    deviceId: "macbook-pro-1",
    card,
    optionId: "approve",
    opId: "op-tauri-1",
  });
  assert.equal(calledUrl, "https://hub.example.ts.net/nerv.v1.InboxService/DecideCard");
  assert.equal(res.cardState, CardState.DECIDED);
  assert.equal(res.newCardRev, 2n);

  const bridge = new TauriConsoleBridge({
    baseUrl: "https://hub.example.ts.net",
    fetch: async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "content-type": "application/json" },
      }),
  });
  const l1 = await bridge.refreshL1("tauri-main-1");
  assert.equal(l1.swarms.length, 0);
});

test("Go↔TS↔Rust action_digest 黄金向量一致与 Tauri 原生 Keychain IPC 桥接", async () => {
  const digest = await computeActionDigest(
    "approve_node",
    encoder.encode("node=gpu1"),
    1n,
    2n,
    encoder.encode("nonce-1"),
    1700000000n,
  );
  assert.equal(bytesToHex(digest), GOLDEN_ACTION_DIGEST);

  const keyManager = new DeviceBoundKeyManager();
  await keyManager.enrollNewDevice("tr-mac-ipc");
  const card = create(PendingConfirmationCardSchema, {
    cardId: "card-ipc-1",
    cardRev: 3n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: SovereignActionClass.APPROVE_NODE,
    ownerId: "owner-alice",
    authorityId: "hub-example",
    authorityName: "Example Hub",
    actionType: "approve_node",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 2n,
    nonce: encoder.encode("nonce-1"),
    requiredPresence: PresenceTier.DEVICE_BOUND,
    requiredSigners: ["owner-alice"],
    expiresAt: create(TimestampSchema, { seconds: 1700000000n, nanos: 0 }),
  });

  const realProof = await keyManager.signCard("tr-mac-ipc", card);
  let invokedCmd = "";
  const g = globalThis as unknown as { __TAURI__?: unknown };
  const prevTauri = g.__TAURI__;
  g.__TAURI__ = {
    core: {
      invoke: async (cmd: string) => {
        invokedCmd = cmd;
        return {
          tier: "PRESENCE_TIER_DEVICE_BOUND",
          tierCode: 2,
          challengeNonce: bytesToBase64(card.nonce),
          actionDigest: bytesToBase64(card.actionDigest),
          deviceId: "tr-mac-ipc",
          deviceSignature: bytesToBase64(realProof.deviceSignature),
          deviceSignatureHex: bytesToHex(realProof.deviceSignature),
          signedAtSeconds: 1700000000,
          signedAtNanos: 0,
        };
      },
    },
  };

  try {
    const tcbWin = new TauriTcbWindowController(
      {
        baseUrl: "http://100.64.0.10:7420",
        fetch: async () =>
          new Response(JSON.stringify({ cardState: CardState.DECIDED, newCardRev: "4" }), {
            status: 200,
            headers: { "content-type": "application/json" },
          }),
      },
      keyManager,
    );
    const res = await tcbWin.approveWithDeviceKey({
      deviceId: "tr-mac-ipc",
      card,
      optionId: "approve",
      opId: "op-ipc-1",
      useNativeKeychain: true,
    });
    assert.equal(invokedCmd, "sign_card_device_bound");
    assert.equal(res.cardState, CardState.DECIDED);
    assert.equal(res.newCardRev, 4n);
    assert.deepEqual(base64ToBytes(bytesToBase64(card.nonce)), card.nonce);
  } finally {
    g.__TAURI__ = prevTauri;
  }
});

test("Emergency STOP 统一目标契约（四选一互斥、拒绝空目标与托盘全局锁定）", () => {
  const reqAll = buildEmergencyStopRequest({
    target: { kind: "all_owned_nodes" },
    subjectId: "desktop-1",
    opId: "op-stop-all",
  });
  assert.equal(reqAll.allOwnedNodes, true);
  assert.equal(reqAll.nodeId, "");
  assert.equal(reqAll.swarmId, "");
  assert.equal(reqAll.agentId, "");
  assert.equal(reqAll.opKey?.targetScope, "all_owned_nodes");

  const reqNode = buildEmergencyStopRequest({
    target: { kind: "node", id: "node-tr-mac" },
    subjectId: "desktop-1",
    opId: "op-stop-node",
  });
  assert.equal(reqNode.allOwnedNodes, false);
  assert.equal(reqNode.nodeId, "node-tr-mac");
  assert.equal(reqNode.opKey?.targetScope, "node/node-tr-mac");

  const reqSwarm = buildEmergencyStopRequest({
    target: { kind: "swarm", id: "sw-core" },
    subjectId: "desktop-1",
    opId: "op-stop-swarm",
  });
  assert.equal(reqSwarm.swarmId, "sw-core");
  assert.equal(reqSwarm.opKey?.targetScope, "swarm/sw-core");

  const reqAgent = buildEmergencyStopRequest({
    target: { kind: "agent", id: "ag-worker-1" },
    subjectId: "desktop-1",
    opId: "op-stop-agent",
  });
  assert.equal(reqAgent.agentId, "ag-worker-1");
  assert.equal(reqAgent.opKey?.targetScope, "agent/ag-worker-1");

  assert.throws(() =>
    buildEmergencyStopRequest({
      target: { kind: "node", id: "   " },
      subjectId: "desktop-1",
      opId: "op-bad",
    }),
  );

  // 托盘菜单“停止全部自有节点”永久锁定 all_owned_nodes
  assert.deepEqual(resolveTrayStopTarget("emergency-stop-all-owned"), { kind: "all_owned_nodes" });
  assert.deepEqual(resolveTrayStopTarget("emergency-stop"), { kind: "all_owned_nodes" });
  assert.equal(resolveTrayStopTarget("focus-inbox"), null);
});

test("切换端点立即中止旧流、清空状态屏障、丢弃旧端点事件且新切换抢占旧切换", async () => {
  const subscribedEndpoints: string[] = [];
  const abortSignals: Record<string, AbortSignal | undefined> = {};
  const pushers: Record<string, (frame: WatchMeshSummaryResponse) => void> = {};

  const fakeFactory = ({ baseUrl }: { baseUrl: string }): NervClients => {
    const tag = baseUrl.includes("hub-a") ? "A" : baseUrl.includes("hub-b") ? "B" : "C";
    const sk = create(StreamKeySchema, {
      authorityId: `auth-${tag}`,
      scopeKind: ScopeKind.SWARM,
      scopeId: `sw-${tag}`,
      homeEpoch: 1n,
    });
    const barrier = create(EventRefSchema, {
      streamKey: sk,
      seq: 10n,
      eventDigest: new Uint8Array(32).fill(tag === "A" ? 0xaa : 0xbb),
    });

    return {
      swarm: {
        getMeshOverview: async () =>
          create(GetMeshOverviewResponseSchema, {
            swarms: [
              create(SwarmSummarySchema, {
                swarmId: `sw-${tag}`,
                projectId: `proj-${tag}`,
                statusBadge: `initial-${tag}`,
              }),
            ],
            appliedThrough: [barrier],
          }),
      },
      inbox: {
        listInbox: async () => create(ListInboxResponseSchema, { items: [], appliedThrough: [barrier] }),
      },
      stream: {
        watchMeshSummary: (_req: unknown, opts?: { signal?: AbortSignal }) => {
          subscribedEndpoints.push(tag);
          abortSignals[tag] = opts?.signal;
          const queue: WatchMeshSummaryResponse[] = [];
          let resolveWaiter: (() => void) | null = null;
          pushers[tag] = (frame) => {
            queue.push(frame);
            resolveWaiter?.();
            resolveWaiter = null;
          };
          return {
            async *[Symbol.asyncIterator]() {
              while (true) {
                while (queue.length > 0) yield queue.shift()!;
                if (opts?.signal?.aborted) break;
                await new Promise<void>((resolve) => {
                  resolveWaiter = resolve;
                  opts?.signal?.addEventListener("abort", () => resolve(), { once: true });
                });
              }
            },
          };
        },
      },
    } as unknown as NervClients;
  };

  const controller = new DesktopSessionController({
    initialEndpoint: "http://hub-a.local:7420",
    clientId: "desktop-test",
    createClients: fakeFactory,
  });

  // 1. 连接端点 A → 切换端点 B：中止 A 流、清空 A 屏障并丢弃 A 迟到帧
  await controller.switchEndpoint("http://hub-a.local:7420");
  await new Promise((r) => setTimeout(r, 10));
  assert.deepEqual(subscribedEndpoints, ["A"]);
  assert.equal(abortSignals["A"]?.aborted, false);

  await controller.switchEndpoint("http://hub-b.local:7420");
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(abortSignals["A"]?.aborted, true);
  assert.equal(controller.getState().swarms[0]?.swarmId, "sw-B");
  assert.equal(Object.keys(controller.getState().scopeBarriers).some((k) => k.includes("auth-A")), false);

  pushers["A"](
    create(WatchMeshSummaryResponseSchema, {
      frame: {
        case: "summary",
        value: create(MeshSummaryEventSchema, { swarmId: "sw-B", statusBadge: "POISONED-FROM-A" }),
      },
    }),
  );
  pushers["B"](
    create(WatchMeshSummaryResponseSchema, {
      frame: {
        case: "summary",
        value: create(MeshSummaryEventSchema, { swarmId: "sw-B", statusBadge: "healthy-from-B" }),
      },
    }),
  );
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(controller.getState().swarms[0]?.statusBadge, "healthy-from-B");

  // 2. 并发切换：慢切换 B 被新切换 C 抢占，迟到 B 必须返回 false 且不覆盖 C
  let releaseSlowB!: () => void;
  const slowB = new Promise<void>((r) => {
    releaseSlowB = r;
  });
  const pB = controller.switchEndpoint("http://hub-b.local:7420", {
    beforeConnect: async () => {
      await slowB;
    },
  });
  const okC = await controller.switchEndpoint("http://hub-c.local:7420");
  assert.equal(okC, true);
  assert.equal(controller.getEndpoint(), "http://hub-c.local:7420");
  releaseSlowB();
  assert.equal(await pB, false);
  assert.equal(controller.getEndpoint(), "http://hub-c.local:7420");

  controller.dispose();
});

test("L1 流订阅：stop_state:* 零 Swarm 徽标污染、实时控制回调与断线自动重连刷新权威态", async () => {
  let overviewCalls = 0;
  let streamCalls = 0;
  const controlSignals: StopStateSignal[] = [];
  const interruptions: string[] = [];
  let reconnected!: () => void;
  const reconnectedPromise = new Promise<void>((r) => {
    reconnected = r;
  });

  const controller = new DesktopSessionController({
    initialEndpoint: "http://hub-live.local:7420",
    clientId: "desktop-l1-test",
    callbacks: {
      onStopControlSignal: (sig) => controlSignals.push(sig),
      onStreamInterrupted: (reason) => interruptions.push(reason),
    },
    createClients: () =>
      ({
        swarm: {
          getMeshOverview: async () => {
            overviewCalls += 1;
            return create(GetMeshOverviewResponseSchema, {
              swarms: [
                create(SwarmSummarySchema, {
                  swarmId: "sw-1",
                  statusBadge: overviewCalls === 1 ? "working" : "refreshed-after-reconnect",
                }),
              ],
            });
          },
        },
        inbox: {
          listInbox: async () => create(ListInboxResponseSchema, { items: [] }),
        },
        stream: {
          watchMeshSummary: (_req: unknown, opts?: { signal?: AbortSignal }) => {
            streamCalls += 1;
            const attempt = streamCalls;
            return {
              async *[Symbol.asyncIterator](): AsyncGenerator<WatchMeshSummaryResponse> {
                yield create(WatchMeshSummaryResponseSchema, {
                  frame: { case: "initialBarriers", value: { barriers: [] } },
                });
                if (attempt === 1) {
                  yield create(WatchMeshSummaryResponseSchema, {
                    frame: {
                      case: "summary",
                      value: create(MeshSummaryEventSchema, {
                        swarmId: "sw-1",
                        statusBadge: "stop_state:STOPPED:node:node-1:2",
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
                  throw new Error("simulated drop");
                }
                reconnected();
                await new Promise<void>((resolve) => {
                  opts?.signal?.addEventListener("abort", () => resolve(), { once: true });
                });
              },
            };
          },
        },
      }) as unknown as NervClients,
  });

  await controller.refreshSnapshot();
  await reconnectedPromise;
  await new Promise((r) => setTimeout(r, 15));

  assert.equal(controlSignals.length, 1);
  assert.equal(controlSignals[0].phase, StopPhase.STOPPED);
  assert.equal(controlSignals[0].targetId, "node-1");
  assert.equal(interruptions.length, 1);
  assert.ok(overviewCalls >= 2, "断流自动重连后必须重新拉取权威快照");
  assert.equal(
    controller.getState().swarms[0]?.statusBadge,
    "refreshed-after-reconnect",
    "stop_state:* 不得污染 Swarm 卡片徽标，且重连后应刷新为最新权威态",
  );
  controller.dispose();
});

test("Keychain 锁定或首屏快照挂起期间，托盘 Emergency STOP 监听器仍立即可用", async () => {
  const appRoot = new FakeNode("div");
  const prevDoc = (globalThis as unknown as { document?: unknown }).document;
  const prevTauri = (globalThis as unknown as { __TAURI__?: unknown }).__TAURI__;
  const prevFetch = globalThis.fetch;

  (globalThis as unknown as { document: unknown }).document = {
    readyState: "complete",
    getElementById: (id: string) => (id === "app-root" ? appRoot : null),
    createElement: (tag: string) => new FakeNode(tag),
    createTextNode: (text: string) => text,
    addEventListener: () => {},
  };

  let trayHandler: ((ev: { payload: string }) => void) | null = null;
  const stopInvocations: Array<Record<string, unknown>> = [];

  (globalThis as unknown as { __TAURI__: unknown }).__TAURI__ = {
    core: {
      invoke: async (cmd: string, args?: Record<string, unknown>) => {
        if (cmd === "get_desktop_status") {
          throw new Error("Keychain locked");
        }
        if (cmd === "trigger_emergency_stop") {
          stopInvocations.push(args ?? {});
          return {
            endpointUrl: "http://127.0.0.1:7420",
            targetScope: "all_owned_nodes",
            outcomeStatus: "ACCEPTED",
            outcomeReason: "",
            overallPhase: "STOP_PHASE_STOPPED",
            stopEpoch: "1",
            confirmedStopped: true,
            partialOrUnknown: false,
            emptyTargets: false,
            targetsCount: 1,
            targets: [],
          };
        }
        throw new Error(`unexpected cmd: ${cmd}`);
      },
    },
    event: {
      listen: async (event: string, handler: (ev: { payload: string }) => void) => {
        if (event === "nerv://tray-action") trayHandler = handler;
        return () => {};
      },
    },
  };

  globalThis.fetch = (() => new Promise<Response>(() => {})) as unknown as typeof globalThis.fetch;

  try {
    const { mountDesktopMainApp } = await import("../src/main-app");
    await mountDesktopMainApp();
    assert.ok(trayHandler, "即使 Keychain 锁定且首屏挂起，也必须已注册托盘监听器");

    (trayHandler as (ev: { payload: string }) => void)({ payload: "emergency-stop-all-owned" });
    await new Promise((r) => setTimeout(r, 15));

    assert.equal(stopInvocations.length, 1);
    assert.deepEqual(stopInvocations[0].target, { kind: "all_owned_nodes" });
  } finally {
    (globalThis as unknown as { document?: unknown }).document = prevDoc;
    (globalThis as unknown as { __TAURI__?: unknown }).__TAURI__ = prevTauri;
    globalThis.fetch = prevFetch;
  }
});

test("桌面端 TCB 窗口静态源码与构建产物红线审计（零偏好、零元数据、零非安全 DOM、严格 CSP）", () => {
  const stripComments = (src: string) =>
    src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");

  for (const rel of ["src/tcb-app.ts", "src/dom.ts", "tcb.html"]) {
    const raw = fs.readFileSync(path.join(rootDir, rel), "utf8");
    const code = rel.endsWith(".html") ? raw : stripComments(raw);
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(code.includes(sym), false, `${rel} 严禁出现禁止符号 ${sym}`);
    }
  }

  const tcbAppSrc = fs.readFileSync(path.join(rootDir, "src/tcb-app.ts"), "utf8");
  assert.equal(/from\s+["']@nerv\/ui-core["']/.test(tcbAppSrc), false, "src/tcb-app.ts 严禁导入主 @nerv/ui-core");
  assert.equal(/from\s+["']@nerv\/ui-core\/tcb["']/.test(tcbAppSrc), true, "src/tcb-app.ts 必须从 @nerv/ui-core/tcb 导入");

  for (const htmlRel of ["index.html", "tcb.html"]) {
    const html = fs.readFileSync(path.join(rootDir, htmlRel), "utf8");
    assert.ok(html.includes("default-src 'self'"), `${htmlRel} 必须声明 default-src 'self'`);
    assert.ok(html.includes("script-src 'self'"), `${htmlRel} 必须声明 script-src 'self'`);
    assert.ok(!html.includes("unsafe-inline"), `${htmlRel} 严禁 unsafe-inline`);
    assert.ok(!html.includes("unsafe-eval"), `${htmlRel} 严禁 unsafe-eval`);
    assert.ok(!html.includes("100.*"), `${htmlRel} 不得使用非标准 CSP IP 通配符`);
    assert.ok(!/<script(?![^>]*\bsrc=)[^>]*>/i.test(html), `${htmlRel} 严禁内联脚本`);
  }

  const distDir = path.join(rootDir, "dist");
  if (fs.existsSync(distDir)) {
    for (const rel of [
      "index.html",
      "assets/app.js",
      "assets/tokens.css",
      "assets/styles.css",
      "assets/favicon/idle.svg",
      "tcb.html",
      "tcb/confirm/index.html",
      "tcb/assets/tcb.js",
      "tcb/assets/tcb.css",
    ]) {
      const full = path.join(distDir, rel);
      assert.ok(fs.existsSync(full), `缺失桌面构建产物：${rel}`);
      assert.ok(fs.statSync(full).size > 0, `桌面构建产物为空：${rel}`);
    }
    const tcbBundle = fs.readFileSync(path.join(distDir, "tcb/assets/tcb.js"), "utf8");
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(tcbBundle.includes(sym), false, `dist/tcb/assets/tcb.js 严禁包含 ${sym}`);
    }
  }
});

test("桌面端 TCB 窗口运行时渲染：跨 Owner 永久禁 SESSION_ONLY、支持 Keychain DEVICE_BOUND、标红 LOCAL_TRUST_ONLY", async () => {
  installFakeDocument();
  const nonce = encoder.encode("nonce-desktop-tcb");
  const expiresSec = 1700000000n;
  const digest = await computeActionDigest(
    "accept_federation",
    encoder.encode("peer=owner-bob"),
    1n,
    4n,
    nonce,
    expiresSec * 1_000_000_000n,
  );

  const crossCard = create(PendingConfirmationCardSchema, {
    cardId: "card-desktop-fed",
    cardRev: 2n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
    ownerId: "owner-alice",
    authorityId: "hub-example",
    authorityName: "Example Hub",
    actionType: "accept_federation",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 4n,
    nonce,
    requiredPresence: PresenceTier.SESSION_ONLY,
    renderedParams: [
      create(RenderedParamLineSchema, {
        label: "对端节点指纹",
        oldValue: "无",
        newValue: "sha256:1234",
        critical: true,
      }),
    ],
    operatorSummaryUnsigned: "未签名 Operator 附注",
    options: [
      create(PermissionOptionSchema, {
        optionId: "approve",
        label: "批准联邦握手",
        requiresSovereignSignoff: true,
      }),
      create(PermissionOptionSchema, {
        optionId: "deny",
        label: "拒绝联邦握手",
      }),
    ],
    requiredSigners: ["owner-alice", "owner-bob"],
    expiresAt: create(TimestampSchema, { seconds: expiresSec, nanos: 0 }),
  });

  const host = new FakeNode("div");
  const view = renderDesktopTcbCard(
    host as unknown as HTMLElement,
    crossCard,
    "http://100.64.0.10:7420",
    {
      enrolledDevices: [
        {
          deviceId: "device-laptop-1",
          publicKeyHex: "ab".repeat(32),
          publicKeyBase64: "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqo=",
          backend: "macos-keychain",
        },
      ],
      onSignDeviceBound: async () => {},
      onSignVerified: async () => {},
      onSignSessionOnly: async () => {},
    },
  );

  assert.equal(view.crossOwner, true);
  assert.equal(view.allowSessionOnly, false);
  assert.equal(view.localTrustOnly, true);
  assert.equal(host.findAll((n) => n.attrs["data-tcb-action"] === "session-only").length, 0);
  const deviceBtns = host.findAll((n) => n.attrs["data-tcb-action"] === "device-bound-keychain");
  assert.equal(deviceBtns.length, 1);
  assert.equal("disabled" in deviceBtns[0].attrs, true, "未显式选择选项前必须禁用 Keychain 签字按钮");
  const selectNode = host.findAll((n) => n.attrs["data-tcb-option-select"] === "true")[0];
  assert.ok(selectNode, "多选项卡片必须渲染选项下拉框");
  const firstOption = selectNode.findAll((n) => n.tagName === "option")[0];
  assert.equal(firstOption?.attrs["value"], "", "多选项首项必须为空占位，绝不预选第一个决策");
  assert.equal(host.findAll((n) => n.attrs["data-tcb-banner"] === "LOCAL_TRUST_ONLY").length, 1);
});


test("Tauri 桌面端零开发者私网硬编码审计（src/ 与 src-tauri/src/）", () => {
  const forbidden = ["100.126.211.29", "cs8000d", "macbook-air-tr"];
  const scanDirs = [path.join(rootDir, "src"), path.join(rootDir, "src-tauri", "src")];
  for (const dir of scanDirs) {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (!entry.isFile()) continue;
      if (!entry.name.endsWith(".ts") && !entry.name.endsWith(".rs")) continue;
      const full = path.join(dir, entry.name);
      const text = fs.readFileSync(full, "utf8");
      for (const bad of forbidden) {
        assert.equal(
          text.includes(bad),
          false,
          `${path.relative(rootDir, full)} 不得包含开发者私网硬编码 ${bad}`,
        );
      }
    }
  }
});

test("DesktopShell 复用 @nerv/web-console 并在切换端点时原子销毁重建与联动原生 configure_endpoint", async () => {
  const prevDoc = (globalThis as unknown as { document?: unknown }).document;
  const prevWin = (globalThis as unknown as { window?: unknown }).window;
  const prevTauri = (globalThis as unknown as { __TAURI__?: unknown }).__TAURI__;

  class RichNode extends FakeNode {
    style = { setProperty: () => {} };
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
    append(...nodes: Array<FakeNode | string>) {
      for (const n of nodes) this.appendChild(n);
    }
    getAttribute(k: string): string | null {
      return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
    }
    querySelectorAll() {
      return [];
    }
  }

  const htmlRoot = new RichNode("html");
  const appRoot = new RichNode("div");
  appRoot.setAttribute("data-desktop-shell", "true");

  (globalThis as unknown as { document: unknown }).document = {
    readyState: "complete",
    documentElement: htmlRoot,
    title: "",
    activeElement: null,
    getElementById: (id: string) => (id === "app-root" ? appRoot : null),
    querySelector: () => null,
    createElement: (tag: string) => new RichNode(tag),
    createElementNS: (_ns: string, tag: string) => new RichNode(tag),
    createTextNode: (text: string) => text,
    createDocumentFragment: () => new RichNode("#fragment"),
    addEventListener: () => {},
  };
  (globalThis as unknown as { window: unknown }).window = {
    location: { origin: "http://tauri.localhost", pathname: "/", search: "" },
    history: { pushState: () => {}, replaceState: () => {} },
    addEventListener: () => {},
    removeEventListener: () => {},
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
  };

  const configuredUrls: string[] = [];
  (globalThis as unknown as { __TAURI__: unknown }).__TAURI__ = {
    core: {
      invoke: async (cmd: string, args?: Record<string, unknown>) => {
        if (cmd === "get_desktop_status") {
          return {
            os: "macos",
            arch: "aarch64",
            keychainBackend: "macos-keychain",
            keychainError: null,
            endpoint: {
              endpointUrl: "http://127.0.0.1:7420",
              endpointEpoch: 1,
              committedSeq: 1,
              mode: "local-nervd",
              isHttps: false,
              isTailscaleIp: false,
              localTrustOnly: true,
              recommendedPresenceTier: "LOCAL_TRUST_ONLY",
              presenceReason: "local",
            },
            remoteHubHint: "",
            enrolledDevices: [],
          };
        }
        if (cmd === "configure_endpoint") {
          const url = String(args?.endpointUrl || "");
          configuredUrls.push(url);
          return {
            endpointUrl: url,
            endpointEpoch: Number(args?.switchEpoch || 2),
            committedSeq: 2,
            mode: "remote-tailscale-hub",
            isHttps: false,
            isTailscaleIp: true,
            localTrustOnly: true,
            recommendedPresenceTier: "DEVICE_BOUND",
            presenceReason: "tailscale",
          };
        }
        if (cmd === "probe_daemon") {
          return {
            endpointUrl: String(args?.endpointUrl || ""),
            reachable: true,
            latencyMs: 9,
            swarmsCount: 2,
            pendingCardsTotal: 0,
            serverLocalTrustOnly: false,
            error: null,
          };
        }
        throw new Error(`unexpected cmd: ${cmd}`);
      },
    },
    event: {
      listen: async () => () => {},
    },
  };

  try {
    const { mountDesktopShell } = await import("../src/desktop-shell");
    const createdEndpoints: string[] = [];
    const shell = await mountDesktopShell({
      root: appRoot as unknown as HTMLElement,
      disableStreams: true,
      createClients: (baseUrl) => {
        createdEndpoints.push(baseUrl);
        return { transport: {} } as unknown as NervClients;
      },
      createV1Alpha1: () => ({}) as never,
    });
    assert.ok(shell, "应成功挂载 DesktopShell");
    const firstConsole = shell.getConsoleHandle();
    assert.ok(firstConsole, "应挂载 @nerv/web-console 实例");
    assert.equal(firstConsole.ctx.origin, "http://127.0.0.1:7420");

    const ok = await shell.switchEndpoint("http://100.64.0.10:7420");
    assert.equal(ok, true);
    assert.deepEqual(configuredUrls, ["http://100.64.0.10:7420"]);
    assert.deepEqual(createdEndpoints, ["http://127.0.0.1:7420", "http://100.64.0.10:7420"]);
    const secondConsole = shell.getConsoleHandle();
    assert.ok(secondConsole && secondConsole !== firstConsole, "切换端点后必须原子销毁并重建新控制台实例");
    assert.equal(secondConsole.ctx.origin, "http://100.64.0.10:7420");

    shell.destroy();
  } finally {
    (globalThis as unknown as { document?: unknown }).document = prevDoc;
    (globalThis as unknown as { window?: unknown }).window = prevWin;
    (globalThis as unknown as { __TAURI__?: unknown }).__TAURI__ = prevTauri;
  }
});
