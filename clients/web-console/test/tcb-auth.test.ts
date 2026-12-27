import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlockedKind,
  computeActionDigest,
  OpResultSchema,
  OutcomeStatus,
  PendingConfirmationCardSchema,
  PresenceTier,
  SovereignActionClass,
} from "@nerv/sdk-ts";
import {
  BeginWebAuthnRegisterResponseSchema,
  FinishWebAuthnRegisterResponseSchema,
  WebAuthnCredentialRecordSchema,
  type TcbWebAuthnClient,
} from "@nerv/sdk-ts/tcb-webauthn";
import {
  isTcbAuthError,
  mountTcbApp,
  probeTcbAuth,
  type TcbMountOptions,
} from "../src/tcb-app";

class FakeDomNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeDomNode | string> = [];
  parentNode: FakeDomNode | null = null;
  listeners: Record<string, Array<(ev?: unknown) => void>> = {};
  disabled = false;
  value = "";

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

  setAttribute(k: string, v: string) {
    this.attrs[k] = v;
    if (k === "disabled") this.disabled = true;
    if (k === "value") this.value = v;
  }

  getAttribute(k: string): string | null {
    return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
  }

  appendChild(child: FakeDomNode | string) {
    if (child instanceof FakeDomNode) child.parentNode = this;
    this.children.push(child);
    return child;
  }

  removeChild(child: FakeDomNode | string) {
    const idx = this.children.indexOf(child);
    if (idx >= 0) {
      this.children.splice(idx, 1);
      if (child instanceof FakeDomNode) child.parentNode = null;
    }
    return child;
  }

  addEventListener(type: string, fn: (ev?: unknown) => void) {
    (this.listeners[type] ??= []).push(fn);
  }

  trigger(type: string, ev?: unknown) {
    for (const fn of this.listeners[type] ?? []) fn(ev);
  }

  findAll(predicate: (n: FakeDomNode) => boolean): FakeDomNode[] {
    const out: FakeDomNode[] = [];
    if (predicate(this)) out.push(this);
    for (const c of this.children) {
      if (c instanceof FakeDomNode) out.push(...c.findAll(predicate));
    }
    return out;
  }

  textAll(): string {
    return this.children.map((c) => (typeof c === "string" ? c : c.textAll())).join("");
  }
}

function installTcbFakeDom(): void {
  (globalThis as unknown as { document: unknown; window: unknown }).document = {
    readyState: "complete",
    getElementById: () => null,
    createElement: (tag: string) => new FakeDomNode(tag),
    createTextNode: (text: string) => text,
    addEventListener: () => {},
  };
  (globalThis as unknown as { window: unknown }).window = {
    location: { origin: "https://nerv-tcb.traly.org", search: "" },
  };
}

test("TCB 独立域认证探活与错误识别（401/403 触发登录，200/local_trust_only 静默放行）", async () => {
  const unauth = await probeTcbAuth(
    "https://nerv-tcb.traly.org",
    async () =>
      new Response(JSON.stringify({ code: "ERROR_CODE_AUTH_DENIED", message: "未认证会话" }), {
        status: 401,
        headers: { "content-type": "application/json" },
      }),
  );
  assert.equal(unauth.authenticated, false);

  const stale = await probeTcbAuth(
    "https://nerv-tcb.traly.org",
    async () =>
      new Response(JSON.stringify({ code: "permission_denied", message: "认证凭据已过期或已吊销" }), {
        status: 403,
        headers: { "content-type": "application/json" },
      }),
  );
  assert.equal(stale.authenticated, false);

  const ok = await probeTcbAuth(
    "https://nerv-tcb.traly.org",
    async () =>
      new Response(JSON.stringify({ authenticated: true, local_trust_only: false }), {
        status: 200,
        headers: { "content-type": "application/json" },
      }),
  );
  assert.equal(ok.authenticated, true);

  assert.equal(isTcbAuthError({ code: 16, message: "unauthenticated" }), true);
  assert.equal(isTcbAuthError(new Error("仅已认证人类主体可管理在线设备与 WebAuthn 认证器")), true);
  assert.equal(isTcbAuthError(new Error("未认证调用方严禁审批确认卡")), true);
  assert.equal(isTcbAuthError(new Error("确认卡已过期，拒绝审批")), false);
});

test("双独立 Origin 签字页认证闭环：/auth/me 401 → 纯 DOM 令牌登录 → 自动加载 card_id 待签卡", async () => {
  installTcbFakeDom();
  const root = new FakeDomNode("div");
  const encoder = new TextEncoder();
  const nonce = encoder.encode("nonce-dual-origin");
  const expiresSec = 1790000000n;
  const digest = await computeActionDigest(
    "approve_node",
    encoder.encode("node=worker-1"),
    1n,
    1n,
    nonce,
    expiresSec * 1_000_000_000n,
  );

  let authenticated = false;
  let loginUrl = "";
  let loginCreds = "";
  let loginToken = "";
  let getCardCalls = 0;

  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.endsWith("/auth/me")) {
      return new Response(
        JSON.stringify(authenticated ? { authenticated: true } : { code: "ERROR_CODE_AUTH_DENIED" }),
        { status: authenticated ? 200 : 401, headers: { "content-type": "application/json" } },
      );
    }
    if (url.endsWith("/auth/login")) {
      loginUrl = url;
      loginCreds = String(init?.credentials ?? "");
      loginToken = JSON.parse(String(init?.body ?? "{}")).token;
      authenticated = true;
      return new Response(JSON.stringify({ authenticated: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return new Response("not found", { status: 404 });
  };

  const mockInbox = {
    getCard: async (req: { cardId?: string }) => {
      getCardCalls++;
      assert.equal(authenticated, true, "未在 TCB 域完成登录前不应提前调用 GetCard");
      assert.equal(req.cardId, "card_dual_1");
      return {
        card: create(PendingConfirmationCardSchema, {
          cardId: "card_dual_1",
          cardRev: 1n,
          kind: BlockedKind.SOVEREIGN_SIGNOFF,
          sovereignClass: SovereignActionClass.APPROVE_NODE,
          ownerId: "owner-alice",
          authorityId: "hub-prod",
          authorityName: "Prod Hub",
          actionType: "approve_node",
          actionDigest: digest,
          resourceRev: 1n,
          policyRev: 1n,
          nonce,
          requiredPresence: PresenceTier.VERIFIED,
          expiresAt: create(TimestampSchema, { seconds: expiresSec, nanos: 0 }),
        }),
      };
    },
  } as unknown as TcbMountOptions["inbox"];

  await mountTcbApp({
    root: root as unknown as HTMLElement,
    origin: "https://nerv-tcb.traly.org",
    search: "?card_id=card_dual_1",
    fetch: mockFetch,
    inbox: mockInbox,
  });

  // 未登录前应呈现纯 DOM 令牌登录框，且尚未加载待签卡
  assert.equal(getCardCalls, 0);
  const authForm = root.findAll((n) => n.attrs["data-tcb-auth-form"] === "true")[0];
  const tokenIn = root.findAll((n) => n.attrs["data-tcb-auth-token"] === "true")[0];
  assert.ok(authForm && tokenIn, "401 时必须渲染独立 TCB 域令牌登录表单");
  assert.equal(tokenIn.attrs.type, "password", "令牌输入框必须为 password 掩码类型");

  // 提交令牌后调用同源 POST /auth/login，清空令牌输入框并自动加载 card_dual_1
  tokenIn.value = "nbt_dual_origin_secret";
  authForm.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 20));

  assert.equal(loginUrl, "https://nerv-tcb.traly.org/auth/login");
  assert.equal(loginCreds, "same-origin");
  assert.equal(loginToken, "nbt_dual_origin_secret");
  assert.equal(tokenIn.value, "", "登录成功后必须立即清空内存中的令牌输入值");
  assert.equal(getCardCalls, 1);
  assert.equal(root.findAll((n) => n.attrs["data-tcb-auth-section"] === "true").length, 0);
  assert.equal(root.findAll((n) => n.attrs["data-tcb-card-id"] === "card_dual_1").length, 1);
});

test("双独立 Origin Passkey 注册认证闭环：/auth/me 401 → 登录 → 自动进入注册并支持会话失效重试", async () => {
  installTcbFakeDom();
  const root = new FakeDomNode("div");

  let authenticated = false;
  let beginAttempts = 0;
  let finishCredId = "";
  const spkiBytes = new Uint8Array([0x30, 0x59, 0x03, 0x04]);
  const clientDataBytes = new TextEncoder().encode('{"type":"webauthn.create"}');

  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = String(input);
    if (url.endsWith("/auth/me")) {
      return new Response(JSON.stringify({ authenticated }), {
        status: authenticated ? 200 : 401,
        headers: { "content-type": "application/json" },
      });
    }
    if (url.endsWith("/auth/login")) {
      const tok = JSON.parse(String(init?.body ?? "{}")).token;
      if (tok !== "npt_passkey_valid") {
        return new Response(JSON.stringify({ message: "认证凭据无效" }), {
          status: 401,
          headers: { "content-type": "application/json" },
        });
      }
      authenticated = true;
      return new Response(JSON.stringify({ authenticated: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return new Response("not found", { status: 404 });
  };

  const mockWebAuthn: TcbWebAuthnClient = {
    beginWebAuthnRegister: async () => {
      beginAttempts++;
      if (!authenticated) {
        throw new Error("仅已认证人类主体可管理在线设备与 WebAuthn 认证器");
      }
      return create(BeginWebAuthnRegisterResponseSchema, {
        challengeId: "chg-dual-1",
        challenge: new Uint8Array(32).fill(9),
        rpId: "nerv-tcb.traly.org",
        rpName: "Nerv Prod",
        userId: new TextEncoder().encode("owner-alice"),
        userName: "alice",
        origin: "https://nerv-tcb.traly.org",
        pubKeyCredParams: [-7],
      });
    },
    finishWebAuthnRegister: async (req) => {
      finishCredId = req.credentialId;
      return create(FinishWebAuthnRegisterResponseSchema, {
        result: create(OpResultSchema, { status: OutcomeStatus.ACCEPTED }),
        credential: create(WebAuthnCredentialRecordSchema, {
          credentialId: req.credentialId,
          algorithm: "ES256",
          rpId: "nerv-tcb.traly.org",
          publicKeyFingerprint: "fp-dual-passkey",
          label: "YubiKey Prod",
        }),
      });
    },
  };

  await mountTcbApp({
    root: root as unknown as HTMLElement,
    origin: "https://nerv-tcb.traly.org",
    search: "?mode=register_passkey",
    fetch: mockFetch,
    webauthn: mockWebAuthn,
    credentials: {
      create: async () =>
        ({
          id: "cred-dual-1",
          response: {
            clientDataJSON: clientDataBytes.buffer,
            getPublicKey: () => spkiBytes.buffer,
          },
        }) as unknown as Credential,
    },
  });

  // 1. 首次打开未认证：先提示错误令牌可重试，输入正确令牌后自动展示 Passkey 注册区
  const authForm = root.findAll((n) => n.attrs["data-tcb-auth-form"] === "true")[0];
  const tokenIn = root.findAll((n) => n.attrs["data-tcb-auth-token"] === "true")[0];
  assert.ok(authForm && tokenIn);

  tokenIn.value = "npt_bad";
  authForm.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 15));
  assert.ok(root.textAll().includes("认证凭据无效"), "错误令牌应明确反馈失败原因");

  tokenIn.value = "npt_passkey_valid";
  authForm.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(root.findAll((n) => n.attrs["data-tcb-passkey-section"] === "true").length, 1);

  // 2. 模拟会话中途失效：点击注册触发 auth 错误 → 自动重出登录框 → 登录后自动继续注册并完成
  authenticated = false;
  const labelIn = root.findAll((n) => n.attrs["data-tcb-passkey-label"] === "true")[0];
  labelIn.value = "YubiKey Prod";
  const passkeyForm = root.findAll((n) => n.attrs["data-tcb-passkey-section"] === "true")[0].findAll((n) => n.tagName === "form")[0];
  passkeyForm.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(beginAttempts, 1);

  const retryAuthForm = root.findAll((n) => n.attrs["data-tcb-auth-form"] === "true")[0];
  const retryTokenIn = root.findAll((n) => n.attrs["data-tcb-auth-token"] === "true")[0];
  assert.ok(retryAuthForm && retryTokenIn, "BeginWebAuthnRegister 返回未认证时必须重新展示令牌登录框");

  retryTokenIn.value = "npt_passkey_valid";
  retryAuthForm.trigger("submit", { preventDefault() {} });
  await new Promise((r) => setTimeout(r, 25));

  assert.equal(beginAttempts, 2);
  assert.equal(finishCredId, "cred-dual-1");
  assert.ok(root.textAll().includes("fp-dual-passkey"));
});
