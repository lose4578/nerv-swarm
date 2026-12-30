// @nerv/web-console 单包构建与静态安全门禁（esbuild-wasm，零 innerHTML / 零 inline style）。

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild-wasm";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const rootDir = path.resolve(__dirname, "..");
const srcDir = path.join(rootDir, "src");
const staticDir = path.join(rootDir, "static");
const distDir = path.join(rootDir, "dist");
const assetsDir = path.join(distDir, "assets");
const faviconDir = path.join(assetsDir, "favicon");

// 安全红线禁止符号：零 DOM HTML 注入、零旧 ConnectRPC/Protobuf/TCB 依赖泄漏
const FORBIDDEN_SYMBOLS = [
  "dangerouslySetInnerHTML",
  "innerHTML",
  "outerHTML",
  "insertAdjacentHTML",
  "document.write",
  "@nerv/sdk-ts",
  "@bufbuild/protobuf",
  "navigator.credentials",
];

// 自动展开 prefers-color-scheme: light（单源生成，避免手抄漂移）
function buildTokensWithSystemMedia(rawTokensCss) {
  const lightMatch = rawTokensCss.match(/:root\[data-theme="light"\]\s*\{([\s\S]*?)\}/);
  if (!lightMatch) return rawTokensCss;
  return `${rawTokensCss}\n@media (prefers-color-scheme: light) {\n  :root:not([data-theme]) {${lightMatch[1]}}\n}\n`;
}

function stripComments(code) {
  return code.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
}

// 静态扫描 src/ 禁止 inline style 属性与 DOM HTML 注入 API
function scanSourceSecurityGates(dirRoot) {
  const stack = [dirRoot];
  while (stack.length > 0) {
    const dir = stack.pop();
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        stack.push(full);
      } else if (entry.name.endsWith(".ts")) {
        const raw = fs.readFileSync(full, "utf8");
        const rel = path.relative(rootDir, full);
        const code = stripComments(raw);
        if (/\bstyle\s*:\s*["'`]/.test(code) || /setAttribute\(\s*["']style["']/.test(code)) {
          throw new Error(
            `CSP 红线违规：${rel} 包含内联 style 属性（会被 style-src 'self' 拦截）`,
          );
        }
        for (const sym of FORBIDDEN_SYMBOLS) {
          if (code.includes(sym)) {
            throw new Error(`安全红线违规：${rel} 包含禁止符号 ${sym}`);
          }
        }
      }
    }
  }
}

scanSourceSecurityGates(srcDir);

fs.rmSync(distDir, { recursive: true, force: true });
fs.mkdirSync(faviconDir, { recursive: true });

await build({
  entryPoints: [path.join(srcDir, "console-app.ts")],
  outfile: path.join(assetsDir, "app.js"),
  bundle: true,
  format: "esm",
  platform: "browser",
  target: ["es2022"],
  minify: true,
  sourcemap: false,
  legalComments: "none",
});

const tokensExpanded = buildTokensWithSystemMedia(
  fs.readFileSync(path.join(staticDir, "tokens.css"), "utf8"),
);
const stylesRaw = fs.readFileSync(path.join(staticDir, "styles.css"), "utf8");
const indexRaw = fs.readFileSync(path.join(staticDir, "index.html"), "utf8");

if (/\sstyle\s*=\s*["']/.test(indexRaw)) {
  throw new Error("CSP 红线违规：static/index.html 禁止包含内联 style 属性");
}

fs.writeFileSync(path.join(assetsDir, "tokens.css"), tokensExpanded, "utf8");
fs.writeFileSync(path.join(assetsDir, "styles.css"), stylesRaw, "utf8");
fs.writeFileSync(path.join(distDir, "index.html"), indexRaw, "utf8");

for (const fav of ["idle.svg", "waiting.svg", "stop.svg", "stale.svg"]) {
  fs.copyFileSync(path.join(staticDir, "favicon", fav), path.join(faviconDir, fav));
}

// 构建后全量扫描产物，杜绝第三方/边界路径引入禁止 API
for (const outFile of [path.join(assetsDir, "app.js"), path.join(distDir, "index.html")]) {
  const content = fs.readFileSync(outFile, "utf8");
  for (const sym of FORBIDDEN_SYMBOLS) {
    if (content.includes(sym)) {
      throw new Error(`安全红线违规：构建产物 ${path.relative(rootDir, outFile)} 包含禁止符号 ${sym}`);
    }
  }
}

const appBytes = fs.statSync(path.join(assetsDir, "app.js")).size;
const cssBytes =
  fs.statSync(path.join(assetsDir, "tokens.css")).size +
  fs.statSync(path.join(assetsDir, "styles.css")).size;

console.log(
  `web-console 构建完成：dist=${distDir} · app.js=${(appBytes / 1024).toFixed(1)} KB · css=${(cssBytes / 1024).toFixed(1)} KB`,
);
