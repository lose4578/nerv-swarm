import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlockedKind,
  computeActionDigest,
  PendingConfirmationCardSchema,
  PresenceTier,
  RenderedParamLineSchema,
  SovereignActionClass,
} from "@nerv/sdk-ts";
import { TCB_FORBIDDEN_SYMBOLS } from "@nerv/ui-core";
import { renderTcbCardSection } from "../src/tcb-app";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

// 轻量级 Node DOM 桩，验证 TCB 渲染器零 innerHTML 且严格遵守跨 Owner / LOCAL_TRUST_ONLY 红线
class FakeNode {
  tagName: string;
  attrs: Record<string, string> = {};
  children: Array<FakeNode | string> = [];
  listeners: Record<string, Array<() => void>> = {};

  constructor(tagName: string) {
    this.tagName = tagName.toLowerCase();
  }

  get firstChild() {
    return this.children[0] ?? null;
  }

  setAttribute(k: string, v: string) {
    this.attrs[k] = v;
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

  addEventListener(type: string, fn: () => void) {
    (this.listeners[type] ??= []).push(fn);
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

test("TCB 静态源码与构建产物零偏好/零展示元数据/零非安全 HTML 断言", () => {
  // 1. 源码静态扫描（剥离注释后再校验，避免注释中的红线说明误报）
  const stripComments = (src: string) =>
    src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");

  for (const rel of ["src/tcb-app.ts", "src/dom.ts", "static/tcb-confirm.html"]) {
    const raw = fs.readFileSync(path.join(rootDir, rel), "utf8");
    const code = rel.endsWith(".html") ? raw : stripComments(raw);
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(code.includes(sym), false, `${rel} 严禁出现 ${sym}`);
    }
  }

  // 2. 校验 static/tcb-confirm.html 与 static/index.html 严格 CSP、零内联脚本，且 TCB 全部资源锁定 /tcb/assets/
  for (const htmlRel of ["static/tcb-confirm.html", "static/index.html"]) {
    const html = fs.readFileSync(path.join(rootDir, htmlRel), "utf8");
    assert.ok(html.includes("default-src 'self'"), `${htmlRel} 必须声明 default-src 'self'`);
    assert.ok(html.includes("script-src 'self'"), `${htmlRel} 必须声明 script-src 'self'`);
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

  // 3. 若已执行构建，对 dist/（WebDistDir）与 dist/tcb/（TCBDistDir）物理隔离产物进行完整校验
  const distDir = path.join(rootDir, "dist");
  if (fs.existsSync(distDir)) {
    const expectedFiles = [
      "index.html",
      "assets/app.js",
      "assets/styles.css",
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
      fs.existsSync(path.join(distDir, "assets/tcb.js")),
      false,
      "普通 dist/assets/ 严禁残留 tcb.js",
    );
    const tcbBundle = fs.readFileSync(path.join(distDir, "tcb/assets/tcb.js"), "utf8");
    for (const sym of TCB_FORBIDDEN_SYMBOLS) {
      assert.equal(tcbBundle.includes(sym), false, `dist/tcb/assets/tcb.js 严禁包含 ${sym}`);
    }
  }
});

test("TCB 运行时渲染：跨 Owner 禁 SESSION_ONLY、展示规范 digest、隔离未签名 Operator 附注、本地标红 LOCAL_TRUST_ONLY", async () => {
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

  // 场景 2：本机 http://localhost 同主权 SESSION_ONLY 必须挂出 LOCAL_TRUST_ONLY 红标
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
