// WCAG 2.1 令牌对比度硬门禁（RFC-0003 §2.1 & §9）：自动核验暗色暖石墨与亮色骨白全部文本与语义色对比度 >= 4.5:1。

import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const tokensPath = path.resolve(__dirname, "..", "static", "tokens.css");
const css = fs.readFileSync(tokensPath, "utf8");

function hexToRgb(hex) {
  const clean = hex.replace("#", "");
  return [
    parseInt(clean.slice(0, 2), 16) / 255,
    parseInt(clean.slice(2, 4), 16) / 255,
    parseInt(clean.slice(4, 6), 16) / 255,
  ];
}

function luminance(hex) {
  const [r, g, b] = hexToRgb(hex).map((c) =>
    c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4,
  );
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(a, b) {
  const la = luminance(a);
  const lb = luminance(b);
  return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
}

function extractVars(block) {
  const vars = {};
  for (const m of block.matchAll(/--([a-z0-9-]+)\s*:\s*(#[0-9a-fA-F]{6})/g)) {
    vars[m[1]] = m[2];
  }
  return vars;
}

const darkBlock = css.match(/:root,\s*:root\[data-theme="dark"\]\s*\{([\s\S]*?)\}/)?.[1];
const lightBlock = css.match(/:root\[data-theme="light"\]\s*\{([\s\S]*?)\}/)?.[1];
assert.ok(darkBlock && lightBlock, "tokens.css 必须包含 dark 与 light 双主题块");

const dark = extractVars(darkBlock);
const light = extractVars(lightBlock);

for (const [name, theme] of [
  ["dark", dark],
  ["light", light],
]) {
  const bg = theme["bg-2"];
  for (const key of ["fg-1", "fg-2", "fg-3", "signal", "ok", "warn", "danger", "info"]) {
    const ratio = contrast(theme[key], bg);
    assert.ok(
      ratio >= 4.5,
      `${name} 主题 --${key} (${theme[key]}) 在 --bg-2 (${bg}) 上对比度为 ${ratio.toFixed(2)}，低于 WCAG AA 4.5:1`,
    );
  }
  const inkRatio = contrast(theme["ink-fg"], theme["ink"]);
  assert.ok(inkRatio >= 10, `${name} 主题 --ink-fg/--ink 对比度不足：${inkRatio.toFixed(2)}`);
  const sigBtnRatio = contrast(theme["signal-fg"], theme["signal"]);
  assert.ok(sigBtnRatio >= 4.5, `${name} 主题 --signal-fg/--signal 对比度不足：${sigBtnRatio.toFixed(2)}`);
}

console.log("contrast-check PASS: dark & light 暖石墨/骨白全部令牌满足 WCAG AA (>=4.5:1)");
