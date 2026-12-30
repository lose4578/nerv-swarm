// 安全门禁单测：静态零 HTML 注入 / 零内联 style / 零旧协议残留 + 运行时 Markdown XSS 消毒验证。

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { renderMarkdown } from "../src/components/primitives";
import { installFakeDom, type FakeElement } from "./mock-dom";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");

const FORBIDDEN = [
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "insertAdjacentHTML",
  "document.write",
  "@nerv/sdk-ts",
  "@bufbuild/protobuf",
  "navigator.credentials",
];

function walkTsFiles(dir: string): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...walkTsFiles(full));
    else if (entry.name.endsWith(".ts")) out.push(full);
  }
  return out;
}

function stripComments(src: string): string {
  return src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
}

test("全量 src/**/*.ts 与 static/index.html 满足零 HTML 注入、零 inline style 与零旧协议残留", () => {
  const files = walkTsFiles(path.join(rootDir, "src"));
  assert.ok(files.length >= 15, "src 目录文件数量异常偏少");

  for (const full of files) {
    const rel = path.relative(rootDir, full);
    const code = stripComments(fs.readFileSync(full, "utf8"));
    assert.equal(
      /\bstyle\s*:\s*["'`]/.test(code) || /setAttribute\(\s*["']style["']/.test(code),
      false,
      `${rel} 严禁写入内联 style 属性`,
    );
    for (const sym of FORBIDDEN) {
      assert.equal(code.includes(sym), false, `${rel} 严禁包含禁止符号 ${sym}`);
    }
  }

  const indexHtml = fs.readFileSync(path.join(rootDir, "static", "index.html"), "utf8");
  assert.equal(/\sstyle\s*=\s*["']/.test(indexHtml), false, "index.html 严禁内联 style");
  assert.equal(indexHtml.includes("tcb"), false, "index.html 不应残留旧 TCB 引用");
  assert.ok(indexHtml.includes("Content-Security-Policy"), "index.html 必须包含严格 CSP");
});

test("renderMarkdown 严格拦截 XSS 标签与 javascript: 协议链接", () => {
  installFakeDom("/board");
  const node = renderMarkdown(
    '测试 <img src=x onerror=alert(1)> 与 [恶意链接](javascript:alert(1)) 以及 [安全链接](https://example.com)',
  ) as unknown as FakeElement;

  const imgs = node.findAll((n) => n.tagName === "img");
  assert.equal(imgs.length, 0, "原始 HTML 标签绝不可解析为真实 DOM 节点");

  const links = node.findAll((n) => n.tagName === "a");
  assert.equal(links.length, 1, "仅放行 https:// 白名单链接");
  assert.equal(links[0].getAttribute("href"), "https://example.com");
  assert.ok(node.textAll().includes("恶意链接"), "被拒绝协议的链接应降级为纯文本");
});
